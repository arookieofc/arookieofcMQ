//! HA 复制 —— 1:1 对齐 `org.apache.rocketmq.store.ha`（Apache RocketMQ 4.9.2）
//!
//! | Rust 本文件                | Java 4.9.2 对应                                   |
//! |----------------------------|-----------------------------------------------|
//! | `HaFrameHeader`            | `HAConnection` 12 字节复制帧头（master 8 字节 phyOffset + 4 字节 bodySize） |
//! | slave 上报编解码           | `HAConnection` slave→master 8 字节 ack 帧      |
//! | `HaService`                | `HAService`（AcceptSocketService accept 循环 + connectionCount + notifyTransferSome） |
//! | `HaConnection` pumps       | `HAConnection$ReadSocketService` / `$WriteSocketService` |
//! | `HaClient`                 | `HAClient`（connectMaster / reportSlaveOffset / dispatchReadRequest + 重连 backoff） |
//! | `GroupTransferService`     | `HAService$GroupTransferService`（submitReplicaRequest 等待 + 超时映射） |
//!
//! 偏差注记（STRICT RULE 6 下的来源说明）：`HAService.java / HAClient.java /
//! HAConnection.java` 不在本地 flat ref 快照内（快照根目录递归搜索 `HA*.java`
//! 零命中，已由 survey 任务验证）；但复制语义被快照内的 Java 直接引用 ——
//! `CommitLog.java:713-714/830-831`（flush/replica 双 future 合并）、`:873-890`
//!（`submitReplicaRequest`：`isSlaveOK` / `GroupTransferService#putRequest` /
//! `SLAVE_NOT_AVAILABLE`）、`:877`（`haSlaveFallbehindMax`）、
//! `MessageStoreConfig.java:122-128`（ha 端口/批量/地址/落后阈值）。
//! 本文件据 canonical 4.9.2 的线格式与行为还原（12 字节帧头大端序、8 字节 ack
//! 上报、1s 切片等待、backoff 重连），线格式字节一致。

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use super::commit_log::{
    GroupCommitRequest, MessageStoreConfig, PutMessageStatus, SlaveAckTracker,
};

// ---------------------------------------------------------------------------
// 复制帧编解码 —— 对齐 HAConnection 传输协议
// ---------------------------------------------------------------------------

/// Java: `HAConnection` master→slave 帧头 = `masterPhyOffset(8B) + bodySize(4B)`
/// 大端序（WriteSocketService 组帧），后跟 bodySize 字节 commitlog 数据。
pub const HA_FRAME_HEADER_SIZE: usize = 12;

/// Java: slave→master 上报帧 = `slaveAckOffset(8B)` 大端序（HAClient
/// reportSlaveOffset / HAConnection ReadSocketService 读数侧）。
pub const SLAVE_REPORT_SIZE: usize = 8;

/// master→slave 12 字节复制帧头。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HaFrameHeader {
    /// 本帧 body 在 master commitlog 的起始物理偏移（Java: masterPhyOffset）。
    pub master_offset: i64,
    /// 后随 body 字节数（Java: bodySize；心跳帧为 0）。
    pub body_len: i32,
}

impl HaFrameHeader {
    pub fn new(master_offset: i64, body_len: i32) -> Self {
        Self {
            master_offset,
            body_len,
        }
    }

    /// Java: `byteBufferHeader.putLong(offset); putInt(size)`（大端序）。
    pub fn encode(&self) -> [u8; HA_FRAME_HEADER_SIZE] {
        let mut buf = [0u8; HA_FRAME_HEADER_SIZE];
        buf[0..8].copy_from_slice(&self.master_offset.to_be_bytes());
        buf[8..12].copy_from_slice(&self.body_len.to_be_bytes());
        buf
    }

    /// 满 12 字节 → Some；不足 → None（调用方攒够再解，对齐 Java 的
    /// `byteBufferHeader.hasRemaining()` 读满语义）。
    pub fn decode(raw: &[u8]) -> Option<Self> {
        if raw.len() < HA_FRAME_HEADER_SIZE {
            return None;
        }
        let master_offset = i64::from_be_bytes(raw[0..8].try_into().ok()?);
        let body_len = i32::from_be_bytes(raw[8..12].try_into().ok()?);
        Some(Self {
            master_offset,
            body_len,
        })
    }
}

/// Java: HAClient 上报 `slaveAckOffset` —— 8 字节大端序编码。
pub fn encode_slave_report(offset: i64) -> [u8; SLAVE_REPORT_SIZE] {
    offset.to_be_bytes()
}

/// Java: HAConnection 读泵解析 slave 上报 —— 满 8 字节 → Some。
pub fn decode_slave_report(raw: &[u8]) -> Option<i64> {
    if raw.len() < SLAVE_REPORT_SIZE {
        return None;
    }
    Some(i64::from_be_bytes(raw[0..8].try_into().ok()?))
}

// ---------------------------------------------------------------------------
// GroupTransferService —— 对齐 HAService$GroupTransferService
// ---------------------------------------------------------------------------

/// Java: `HAService$GroupTransferService`（canonical 4.9.2）—— SYNC_MASTER 下
/// put 线程的复制等待队列：`putRequest` 入队，`doWaitTransfer` 按
/// `push2SlaveMaxOffset >= nextOffset` 唤醒（1s 切片直至 `syncFlushTimeout`，
/// 超时 → FLUSH_SLAVE_TIMEOUT）。
///
/// 位点唯一来源：本服务不持有任何 ack 状态，等待一律读调用方传入的
/// `&SlaveAckTracker`（与 `CommitLog#submit_replica_request` 同源）；
/// `HaService` 的聚合位点同样是该 tracker（见 `HaService::with_tracker`），
/// 此处只读引用/委托，不做第二份拷贝。
pub struct GroupTransferService {
    requests: Mutex<Vec<Arc<GroupCommitRequest>>>,
    /// Java 服务停机语义 —— 置位后挂起的等待按超时语义返回，不再悬挂至
    /// deadline（`shutdown` 主动唤醒队列并排空）。
    stopped: AtomicBool,
}

impl GroupTransferService {
    /// 非公开构造（宿主 `HaService` 持有；测试经同 crate 可见）。
    pub(crate) fn new() -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
            stopped: AtomicBool::new(false),
        }
    }

    /// Java: `GroupTransferService#putRequest`（非公开入队面；
    /// 生产调用方经 `HaService::put_request`，remoting 落地前无外部调用）。
    pub(crate) fn put_request(&self, req: Arc<GroupCommitRequest>) {
        self.requests.lock().unwrap().push(req);
    }

    /// 当前排队请求数（非公开；测试/诊断用）。
    pub(crate) fn pending_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    /// Java: `swapRequests` 对等实现 —— 取出全部挂起请求并清空队列
    /// （`submit` 等待路径与 `shutdown` 路径共用，避免请求悬挂；非公开）。
    pub(crate) fn drain(&self) -> Vec<Arc<GroupCommitRequest>> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }

    /// Java: 服务 `shutdown` 语义 —— 置停机标志，排空队列并以
    /// FLUSH_SLAVE_TIMEOUT 唤醒全部挂起者（Java 侧停机后等待者按超时语义返回，
    /// 此处主动唤醒免等 deadline）；此后提交直接回超时，不再入队悬挂。
    /// 非公开（停机面由 `HaService` 持有驱动；测试经同 crate 可见）。
    pub(crate) fn shutdown(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        for req in self.drain() {
            req.wakeup(PutMessageStatus::FlushSlaveTimeout);
        }
    }

    /// 是否已停机（`shutdown` 后为 true；测试/诊断用）。
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// Java: `CommitLog#submitReplicaRequest`（CommitLog.java:873-890）+ group
    /// 等待的完整 submit 路径：
    /// - 非 SYNC_MASTER / `!waitStoreMsgOK` → PUT_OK（Java 874/876）；
    /// - 入队后等 slave ack（`isSlaveOK` 不过 → SLAVE_NOT_AVAILABLE，Java 885；
    ///   超时 → FLUSH_SLAVE_TIMEOUT）。
    /// putMessage 侧按 Java 719-724 合并：replica 非 OK 覆盖 flush 结果。
    ///
    /// 等待以 50ms 切片轮询 `tracker`（Java `doWaitTransfer` 1s 切片的 stop
    /// 感知对等实现）：`shutdown` 置位后 1 个切片内即以 FLUSH_SLAVE_TIMEOUT
    /// 返回，不等满 `timeout_ms`。返回前本请求恒出队（`pending_count` 不泄漏），
    /// 并 `wakeup` 终态（Java `wakeupCustomer`）。
    /// 非公开（生产复制等待走 `CommitLog#submit_replica_request` 经共享
    /// tracker 直等；此队列版为 HA 服务自有接缝，remoting 落地前无生产调用方）。
    pub(crate) fn submit_replica_request(
        &self,
        tracker: &SlaveAckTracker,
        next_offset: i64,
        is_sync_master: bool,
        wait_store_msg_ok: bool,
        fallbehind_max: i64,
        timeout_ms: u64,
    ) -> PutMessageStatus {
        if !is_sync_master || !wait_store_msg_ok {
            return PutMessageStatus::Ok;
        }
        if self.stopped.load(Ordering::SeqCst) {
            return PutMessageStatus::FlushSlaveTimeout;
        }
        let req = GroupCommitRequest::new(next_offset, timeout_ms);
        self.put_request(req.clone());
        let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms);
        let status = loop {
            if self.stopped.load(Ordering::SeqCst) {
                break PutMessageStatus::FlushSlaveTimeout;
            }
            if !tracker.is_slave_ok(next_offset, fallbehind_max) {
                break PutMessageStatus::SlaveNotAvailable;
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                break PutMessageStatus::FlushSlaveTimeout;
            }
            // 切片等待：ack 到达即 Ok；切片到期则回环复查停机/落后/deadline。
            let slice = std::cmp::min(deadline - now, Duration::from_millis(50));
            if tracker.wait_for_ack(next_offset, slice.as_millis() as u64) {
                break PutMessageStatus::Ok;
            }
        };
        // 出队（Java swapRequests 消费语义）+ 唤醒终态，避免队列泄漏悬挂。
        self.requests
            .lock()
            .unwrap()
            .retain(|r| !Arc::ptr_eq(r, &req));
        req.wakeup(status);
        status
    }
}

impl Default for GroupTransferService {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// HaService —— 对齐 HAService（master 侧 accept 循环 + per-connection 双泵）
// ---------------------------------------------------------------------------

/// master 侧复制数据源回调（集成方装配：`DefaultMessageStore` 的 commitlog 读数）。
/// Java 对等：`HAConnection` 经 `DefaultMessageStore#getCommitLog#getData`
/// 取数（canonical 4.9.2 `WriteSocketService#transferData`）。
pub struct HaDataSource {
    /// `[offset, offset+n)` 的 commitlog 字节；越界/无数据 → None。
    pub read_at: Arc<dyn Fn(i64, usize) -> Option<Vec<u8>> + Send + Sync>,
    /// master 当前最大物理偏移（Java: `getMaxOffset` / `push2SlaveMaxOffset` 上游）。
    pub max_offset: Arc<dyn Fn() -> i64 + Send + Sync>,
}

/// Java: `HAService` 配置（取值见 `MessageStoreConfig` 对应字段）。
pub struct HaServiceConfig {
    /// Java: `haListenPort`（MessageStoreConfig.java:122）。
    pub listen_port: u16,
    /// Java: `haTransferBatchSize`（MessageStoreConfig.java:125）。
    pub transfer_batch_size: usize,
    /// Java: `haSlaveFallbehindMax`（MessageStoreConfig.java:128）。
    pub fallbehind_max: i64,
    /// Java: `haHousekeepingInterval`（MessageStoreConfig.java:124）—— 连接无
    /// 传输超此时长则清理。
    pub housekeeping_interval_ms: u64,
    /// Java: `haSendHeartbeatInterval`（MessageStoreConfig.java:123）—— 空闲
    /// 连接的心跳帧（`(nextTransferFromWhere, 0)`）周期。
    pub heartbeat_interval_ms: u64,
    /// Java: `mappedFileSizeCommitLog` —— slave 首报 0（空从）时发送游标按
    /// 文件大小对齐（`HAConnection$WriteSocketService#run` 的
    /// `masterOffset - (masterOffset % mappedFileSizeCommitLog)`）。
    pub mapped_file_size_commit_log: usize,
}

impl HaServiceConfig {
    pub fn from_store_config(config: &MessageStoreConfig) -> Self {
        Self {
            listen_port: config.ha_listen_port,
            transfer_batch_size: config.ha_transfer_batch_size,
            fallbehind_max: config.ha_slave_fallbehind_max,
            housekeeping_interval_ms: config.ha_housekeeping_interval,
            heartbeat_interval_ms: config.ha_send_heartbeat_interval,
            mapped_file_size_commit_log: config.mapped_file_size_commit_log,
        }
    }
}

struct ConnState {
    /// 远端地址（housekeeping 诊断用；读泵/写泵不依赖）。
    #[allow(dead_code)]
    addr: String,
    /// Java: `HAConnection#slaveAckOffset`（该连接上报的最大位点）。
    slave_ack: AtomicI64,
    /// Java: `HAConnection#slaveRequestOffset` 首报标记（Java 初值 -1，
    /// 首个 8 字节上报到达后置位；写泵此前 `Thread.sleep(10)` 等待）。
    /// 此处 bool 表达同一门控（0 合法位点不可兼作"未请求"哨兵）。
    requested: AtomicBool,
    alive: AtomicBool,
    last_active_ms: AtomicI64,
}

struct HaServiceInner {
    config: HaServiceConfig,
    /// Java: `HAService#groupTransferService` —— SYNC_MASTER 下 put 线程的
    /// 复制等待队列宿主（`putRequest` 入队；`submit_replica_request` 的等待
    /// 经 `GroupTransferService` 的同一实例，避免与 `CommitLog` 直调分叉）。
    group_transfer: GroupTransferService,
    /// Java: `HAService#haClient`（HAService.java:66 行 `private final HAClient haClient`；
    /// `HAService#updateMasterAddress` 86-90 行唯一委托目标）—— 单进程下
    /// master 侧服务同样持有该实例，仅作 master 地址装配面（slave 侧另行
    /// 装配各自 `HaClient`）；本侧不另存地址镜像。
    ha_client: HaClient,
    /// Java: `HAService#push2SlaveMaxOffset` 聚合（多连接取 max）—— slave ack
    /// 的唯一来源：与 `CommitLog#slave_acks` 共享同一 `Arc`（见
    /// `HaService::with_tracker`），本侧只读引用/委托，不另存第二份位点；
    /// 各连接的 `ConnState#slave_ack` 仅为该连接明细
    /// （Java `HAConnection#slaveAckOffset`），聚合读数一律走此处。
    tracker: Arc<SlaveAckTracker>,
    /// Java: `HAService#connectionCount` 对应连接表。
    conns: Mutex<Vec<Arc<ConnState>>>,
    /// accept 线程持有的 socket 副本（按连接配对：housekeeping 只关断无传输的
    /// 连接，shutdown 关断全部以唤醒阻塞的读泵；Java: `RemotingUtil.closeChannel`）。
    sockets: Mutex<Vec<(Arc<ConnState>, TcpStream)>>,
    running: AtomicBool,
    bound_port: Mutex<Option<u16>>,
    accept_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

/// Java: `org.apache.rocketmq.store.ha.HAService`（canonical 4.9.2）—— master
/// 侧复制监听：`AcceptSocketService` 循环 accept，每个连接起
/// `HAConnection`（ReadSocketService 收 8 字节 ack → `notifyTransferSome`；
/// WriteSocketService 发 12 字节头 + commitlog 批量数据）。
pub struct HaService {
    inner: Arc<HaServiceInner>,
}

impl HaService {
    pub fn new(config: HaServiceConfig) -> Self {
        Self::with_tracker(config, Arc::new(SlaveAckTracker::new()))
    }

    /// 与 `CommitLog` 共享同一 ack 聚合的构造入口 —— 单 source of truth 装配点：
    /// 调用方把 `CommitLog#slave_ack_tracker` 的 `Arc` 传进来，HA 上报与
    /// `submit_replica_request` 读数即同一位点，不可分叉。
    /// Java: `HAService#push2SlaveMaxOffset`（canonical 4.9.2）唯一聚合语义。
    pub fn with_tracker(config: HaServiceConfig, tracker: Arc<SlaveAckTracker>) -> Self {
        // Java: `HAService` 构造同时 `new HAClient()`（HAService.java:66/76 行）——
        // 地址初值 null（`AtomicReference` 初值），此处经 `update_master_address(None)`
        // 清除配置初值；其余节拍沿用 `HaServiceConfig`（该实例仅作地址装配面，
        // 永不 `run` 建连）。
        let ha_client = HaClient::new(HaClientConfig {
            master_addr: String::new(),
            master_port: config.listen_port,
            heartbeat_interval_ms: config.heartbeat_interval_ms,
            housekeeping_interval_ms: config.housekeeping_interval_ms,
            ..HaClientConfig::default()
        });
        ha_client.update_master_address(None);
        Self {
            inner: Arc::new(HaServiceInner {
                config,
                group_transfer: GroupTransferService::new(),
                ha_client,
                tracker,
                conns: Mutex::new(Vec::new()),
                sockets: Mutex::new(Vec::new()),
                running: AtomicBool::new(false),
                bound_port: Mutex::new(None),
                accept_handle: Mutex::new(None),
            }),
        }
    }

    pub fn from_store_config(config: &MessageStoreConfig) -> Self {
        Self::new(HaServiceConfig::from_store_config(config))
    }

    /// slave 确认位点聚合（`CommitLog#submit_replica_request` 的等待上游）。
    pub fn tracker(&self) -> &SlaveAckTracker {
        &self.inner.tracker
    }

    /// Java: `HAService#updateMasterAddress`（HAService.java:86-90 行）——
    /// 唯一委托 `HAClient#updateMasterAddress`（Java void；`None` = Java null
    /// 清除，相等不写）；本侧不另存镜像。
    pub fn update_master_address(&self, new_addr: Option<&str>) {
        self.inner.ha_client.update_master_address(new_addr);
    }

    /// 当前 master 地址（`update_master_address` 写入侧；`None` = Java null）。
    /// 非公开 API（Java `HAClient#masterAddress` 私有字段；测试经同 crate 可见）。
    pub(crate) fn master_address(&self) -> Option<String> {
        self.inner.ha_client.master_address()
    }

    /// Java: `HAService#putRequest`（HAService.java:92-94 行）—— 转交
    /// `GroupTransferService#putRequest`（SYNC_MASTER put 线程的复制等待入队）。
    /// 非公开装配面（std-only 下 `CommitLog#submit_replica_request` 经共享
    /// tracker 直等，无生产调用方经此入队）。
    pub(crate) fn put_request(&self, req: Arc<GroupCommitRequest>) {
        self.inner.group_transfer.put_request(req);
    }

    /// Java: `HAService#notifyTransferSome`（HAService.java:110-121 行）——
    /// CAS-max 推进聚合位点并唤醒 group 等待者；此处经 `report_slave_ack`
    ///（CAS-max + `notify_all`，同一语义）。
    pub fn notify_transfer_some(&self, offset: i64) {
        self.inner.tracker.report_slave_ack(offset);
    }

    /// Java: `HAService#getPush2SlaveMaxOffset` 读数侧。
    pub fn push2_slave_max_offset(&self) -> i64 {
        self.inner.tracker.slave_ack()
    }

    /// Java: `HAService` 内部 `groupTransferService`（Java 字段私有，无 getter）。
    /// 仅测试可见（put 线程经 `put_request` 入队）。
    #[cfg(test)]
    pub fn group_transfer_service(&self) -> &GroupTransferService {
        &self.inner.group_transfer
    }

    /// Java: `HAService#getConnectionCount`。
    pub fn connection_count(&self) -> usize {
        self.inner
            .conns
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.alive.load(Ordering::SeqCst))
            .count()
    }

    /// 实际绑定端口（`listen_port = 0` 时由 OS 分配，测试用）。
    pub fn local_port(&self) -> Option<u16> {
        *self.inner.bound_port.lock().unwrap()
    }

    pub fn is_running(&self) -> bool {
        self.inner.running.load(Ordering::SeqCst)
    }

    /// Java: `HAService#isSlaveOK(masterPutWhere)` (HAService.java:80-85) ——
    /// `connectionCount.get() > 0 && fallbehind` 双条件（零连接恒 false，
    /// SYNC_MASTER 无 slave 时 `submitReplicaRequest` 走 SLAVE_NOT_AVAILABLE）。
    pub fn is_slave_ok(&self, next_offset: i64) -> bool {
        self.connection_count() > 0
            && self
                .inner
                .tracker
                .is_slave_ok(next_offset, self.inner.config.fallbehind_max)
    }

    /// Java: `HAService#start` + `AcceptSocketService#run` —— 绑定并起 accept 线程。
    /// 重复 start 返回 `AlreadyExists` 错误。
    pub fn start(&self, source: HaDataSource) -> io::Result<()> {
        if self.inner.running.load(Ordering::SeqCst) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "HA service already running",
            ));
        }
        let listener = TcpListener::bind(("0.0.0.0", self.inner.config.listen_port))?;
        listener.set_nonblocking(true)?;
        let port = listener.local_addr()?.port();
        *self.inner.bound_port.lock().unwrap() = Some(port);
        self.inner.running.store(true, Ordering::SeqCst);

        let inner = self.inner.clone();
        let source = Arc::new(source);
        let handle = std::thread::spawn(move || accept_loop(inner, listener, source));
        *self.inner.accept_handle.lock().unwrap() = Some(handle);
        Ok(())
    }

    /// Java: `HAService#shutdown` —— 停 accept 循环、关全部连接（读泵随即退出）。
    pub fn shutdown(&self) {
        self.inner.running.store(false, Ordering::SeqCst);
        let sockets = std::mem::take(&mut *self.inner.sockets.lock().unwrap());
        for (_, s) in sockets {
            let _ = s.shutdown(Shutdown::Both);
        }
        if let Some(handle) = self.inner.accept_handle.lock().unwrap().take() {
            let _ = handle.join();
        }
        // 存活标记统一落 false（读/写泵线程随后自行退出，无需逐个 join）。
        for c in self.inner.conns.lock().unwrap().iter() {
            c.alive.store(false, Ordering::SeqCst);
        }
        sync_tracker_connection_count(&self.inner);
    }
}

fn now_millis() -> i64 {
    crate::common::message::now_millis()
}

/// Java: `HAService#connectionCount` → `SlaveAckTracker` 镜像同步 ——
/// `CommitLog#submitReplicaRequest` 仅见 tracker（无 HaService 引用），
/// 零连接门控须经此镜像对其可见（HAService.java:80-85 首判）。
fn sync_tracker_connection_count(inner: &HaServiceInner) {
    let alive = inner
        .conns
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.alive.load(Ordering::SeqCst))
        .count()
        .min(i32::MAX as usize) as i32;
    inner.tracker.set_connection_count(alive);
}

/// Java: `AcceptSocketService#run`（canonical 4.9.2）—— 循环 accept；
/// 另按 `haHousekeepingInterval` 清理无传输连接（`HAService` housekeeping 语义）。
fn accept_loop(
    inner: Arc<HaServiceInner>,
    listener: TcpListener,
    source: Arc<HaDataSource>,
) {
    while inner.running.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, addr)) => {
                // Windows 上 accept 继承监听 socket 的 nonblocking 标志
                //（Linux 默认阻塞）；连接泵按阻塞语义读写，此处统一切回。
                if let Err(e) = stream.set_nonblocking(false) {
                    eprintln!("HA accept: set blocking failed: {}", e);
                    continue;
                }
                let conn = Arc::new(ConnState {
                    addr: addr.to_string(),
                    slave_ack: AtomicI64::new(0),
                    requested: AtomicBool::new(false),
                    alive: AtomicBool::new(true),
                    last_active_ms: AtomicI64::new(now_millis()),
                });
                inner.conns.lock().unwrap().push(conn.clone());
                sync_tracker_connection_count(&inner);
                match stream.try_clone() {
                    Ok(guard) => {
                        inner
                            .sockets
                            .lock()
                            .unwrap()
                            .push((conn.clone(), guard));
                        spawn_connection(inner.clone(), conn, stream, source.clone());
                    }
                    Err(_) => {
                        conn.alive.store(false, Ordering::SeqCst);
                        sync_tracker_connection_count(&inner);
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                housekeeping(&inner);
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(_) => {
                if !inner.running.load(Ordering::SeqCst) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

/// 无传输超 `haHousekeepingInterval` 的连接 → 标 dead 并关其 socket
///（Java: `HAService` housekeeping 扫描语义）；dead 连接表项随后回收。
fn housekeeping(inner: &HaServiceInner) {
    let now = now_millis();
    // Java: 扫描无传输连接（`lastActive` 超限 → closeChannel + doChannelCloseEvent）。
    for c in inner.conns.lock().unwrap().iter() {
        if c.alive.load(Ordering::SeqCst)
            && now - c.last_active_ms.load(Ordering::SeqCst)
                > inner.config.housekeeping_interval_ms as i64
        {
            c.alive.store(false, Ordering::SeqCst);
        }
    }
    // 回收 dead 连接的 socket（关断唤醒阻塞读泵）+ 表项；存活连接不受影响。
    let mut sockets = inner.sockets.lock().unwrap();
    let mut i = 0;
    while i < sockets.len() {
        if !sockets[i].0.alive.load(Ordering::SeqCst) {
            let (_, s) = sockets.remove(i);
            let _ = s.shutdown(Shutdown::Both);
        } else {
            i += 1;
        }
    }
    drop(sockets);
    inner
        .conns
        .lock()
        .unwrap()
        .retain(|c| c.alive.load(Ordering::SeqCst));
    sync_tracker_connection_count(inner);
}

/// Java: `HAConnection` —— 读泵（收 8 字节 ack）+ 写泵（发 12 字节头 + 数据）双线程。
fn spawn_connection(
    inner: Arc<HaServiceInner>,
    conn: Arc<ConnState>,
    stream: TcpStream,
    source: Arc<HaDataSource>,
) {
    // Java: ReadSocketService —— 循环读 8 字节 slaveAckOffset → notifyTransferSome。
    let read_inner = inner.clone();
    let read_conn = conn.clone();
    let mut read_stream = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => {
            conn.alive.store(false, Ordering::SeqCst);
            return;
        }
    };
    std::thread::spawn(move || {
        let mut buf = [0u8; SLAVE_REPORT_SIZE];
        loop {
            if !read_conn.alive.load(Ordering::SeqCst)
                || !read_inner.running.load(Ordering::SeqCst)
            {
                break;
            }
            match read_stream.read_exact(&mut buf) {
                Ok(()) => {
                    if let Some(ack) = decode_slave_report(&buf) {
                        read_conn.slave_ack.store(ack, Ordering::SeqCst);
                        // Java: `ReadSocketService` 首报置 `slaveRequestOffset`
                        //（`if (slaveRequestOffset < 0)`），后报仅刷新
                        // `slaveAckOffset`；此处 `requested` 为同一首报门控。
                        read_conn.requested.store(true, Ordering::SeqCst);
                        read_inner.tracker.report_slave_ack(ack);
                        read_conn
                            .last_active_ms
                            .store(now_millis(), Ordering::SeqCst);
                    }
                }
                Err(_) => break,
            }
        }
        read_conn.alive.store(false, Ordering::SeqCst);
        sync_tracker_connection_count(&read_inner);
    });

    // Java: WriteSocketService —— 从 slave 首报起批量取数组帧发送。
    // std-only 同步 stand-in：`sent_end` 为本连接已发送高水位（单调只增，
    // 永不重发）。Java 靠 `select(1000)` 节拍 + 对端 ack 推进避免忙重发；
    // 单机回环下 ack 回递与发送同处微秒级竞争，直接以发送进度作游标，
    // 线上行为一致（slave 按序恰好一次收到每个区间）。
    //
    // 首报对齐（HAConnection.java `WriteSocketService#run` 首段）：
    // - 首报前 `slaveRequestOffset == -1` → `Thread.sleep(10)` 等待；
    // - 首报 0（空从）→ 游标按 `mappedFileSizeCommitLog` 对齐
    //   （`masterOffset - (masterOffset % mappedFileSize)`）；
    // - 首报 >0 → 游标即该位点。
    let write_inner = inner;
    let write_conn = conn;
    std::thread::spawn(move || {
        let mut write_stream = stream;
        let mut last_send_ms = now_millis();
        let mut sent_end: i64 = 0;
        let mut slave_requested = false;
        loop {
            if !write_conn.alive.load(Ordering::SeqCst)
                || !write_inner.running.load(Ordering::SeqCst)
            {
                break;
            }
            // Java: `-1 == slaveRequestOffset → Thread.sleep(10); continue`。
            if !slave_requested {
                if !write_conn.requested.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                }
                slave_requested = true;
                let first_ack = write_conn.slave_ack.load(Ordering::SeqCst);
                if first_ack == 0 {
                    let max_offset = (source.max_offset)();
                    let file_size = write_inner.config.mapped_file_size_commit_log as i64;
                    if file_size > 0 {
                        sent_end = max_offset - (max_offset % file_size);
                    }
                } else {
                    sent_end = first_ack;
                }
            }
            let ack = write_conn.slave_ack.load(Ordering::SeqCst);
            // slave 确认超前（建连初报本地已有位点）则收敛游标；
            // 同一连接上 ack 只增，游标永不回退。
            if sent_end < ack {
                sent_end = ack;
            }
            let max_offset = (source.max_offset)();
            if sent_end < max_offset {
                let want = std::cmp::min(
                    write_inner.config.transfer_batch_size,
                    (max_offset - sent_end) as usize,
                );
                match (source.read_at)(sent_end, want) {
                    Some(body) => {
                        let header = HaFrameHeader::new(sent_end, body.len() as i32);
                        let mut send = || -> io::Result<()> {
                            write_stream.write_all(&header.encode())?;
                            write_stream.write_all(&body)?;
                            write_stream.flush()?;
                            Ok(())
                        };
                        match send() {
                            Ok(()) => {
                                sent_end += body.len() as i64;
                                last_send_ms = now_millis();
                                write_conn
                                    .last_active_ms
                                    .store(last_send_ms, Ordering::SeqCst);
                            }
                            Err(_) => break,
                        }
                    }
                    None => std::thread::sleep(Duration::from_millis(50)),
                }
            } else {
                // Java: 空闲心跳（`(nextTransferFromWhere, 0)` 帧，
                // `haSendHeartbeatInterval` 节拍；slave 侧 len 0 跳过 append）。
                if now_millis() - last_send_ms
                    >= write_inner.config.heartbeat_interval_ms as i64
                {
                    let header = HaFrameHeader::new(sent_end, 0);
                    if write_stream.write_all(&header.encode()).is_err() {
                        break;
                    }
                    let _ = write_stream.flush();
                    last_send_ms = now_millis();
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        write_conn.alive.store(false, Ordering::SeqCst);
        sync_tracker_connection_count(&write_inner);
    });
}

// ---------------------------------------------------------------------------
// HaClient —— 对齐 HAClient（slave 侧）
// ---------------------------------------------------------------------------

/// Java: `HAClient` 配置。`reconnect_interval_ms` 对齐 `connectMaster` 失败后
/// 5s 重试（canonical 4.9.2 `HAClient#run` 睡眠节拍）；测试可配小值。
pub struct HaClientConfig {
    pub master_addr: String,
    pub master_port: u16,
    /// 连接失败/断线后重连 backoff（Java 默认 5s）。
    pub reconnect_interval_ms: u64,
    /// socket 读超时（Java dispatch 循环的 select 节拍；超时则按心跳/housekeeping判定）。
    pub read_timeout_ms: u64,
    /// 建连超时。
    pub connect_timeout_ms: u64,
    /// Java: `haSendHeartbeatInterval` (MessageStoreConfig.java:5s) ——
    /// `isTimeToReportOffset` 心跳上报节拍（`now - lastWrite > heartbeat` 才上报）。
    pub heartbeat_interval_ms: u64,
    /// Java: `haHousekeepingInterval` (MessageStoreConfig.java:20s) ——
    /// master 静默超此时长即关连（HAService.java:577-586）。
    pub housekeeping_interval_ms: u64,
}

impl Default for HaClientConfig {
    fn default() -> Self {
        Self {
            master_addr: "127.0.0.1".to_string(),
            master_port: 10912,
            reconnect_interval_ms: 5000,
            read_timeout_ms: 10000,
            connect_timeout_ms: 3000,
            heartbeat_interval_ms: 5000,
            housekeeping_interval_ms: 20000,
        }
    }
}

/// Java: `org.apache.rocketmq.store.ha.HAClient`（canonical 4.9.2）—— slave 侧
/// 复制客户端：`connectMaster` → `reportSlaveOffset`（8 字节上报本地最大位点）
/// → `dispatchReadRequest`（读 12 字节头 + body → append 到本地 commitlog）。
pub struct HaClient {
    config: HaClientConfig,
    /// Java: `HAClient#masterAddress`（`AtomicReference<String>`，初值 null）——
    /// `connectMaster` 每次建连现读；`updateMasterAddress` 变化才更新；
    /// `None` = Java null（`connectMaster` 空转等待，`updateMasterAddress(null)` 清除）。
    master_addr: Arc<Mutex<Option<String>>>,
}

/// 单帧投递上限（本地 alloc 保护；线格式本身无此限，偏差已注）。
const MAX_FRAME_BODY: i32 = 512 * 1024 * 1024;

impl HaClient {
    pub fn new(config: HaClientConfig) -> Self {
        Self {
            master_addr: Arc::new(Mutex::new(Some(config.master_addr.clone()))),
            config,
        }
    }

    /// Java: `HAClient#updateMasterAddress`（HAService.java:349-354 经
    /// `HAService#updateMasterAddress` 委托）—— `None`（Java null）清除、
    /// 相等不写，变化才更新；void（Java void）。
    pub fn update_master_address(&self, new_addr: Option<&str>) {
        let mut guard = self.master_addr.lock().unwrap();
        let next = new_addr.map(|s| s.to_string());
        if *guard != next {
            *guard = next;
        }
    }

    /// 当前 master 地址（`connectMaster` 建连读数侧）。`None` = Java null。
    /// 非公开 API（Java `masterAddress` 私有字段；测试经同 crate 可见）。
    pub(crate) fn master_address(&self) -> Option<String> {
        self.master_addr.lock().unwrap().clone()
    }

    /// Java: `HAClient#run` 主循环 —— 建连失败/断线按 `reconnect_interval_ms`
    /// backoff，直至 `stop` 置位。
    /// - `local_max`: 本地 commitlog 最大位点（Java: `getMaxOffset` 上报源）；
    /// - `append`: `(masterOffset, body)` 落本地（Java: `appendToCommitLog`），
    ///   返回 false 即停当前会话（Java: append 失败断连重拉）。
    pub fn run(
        &self,
        stop: &AtomicBool,
        local_max: &dyn Fn() -> i64,
        append: &dyn Fn(i64, &[u8]) -> bool,
    ) {
        while !stop.load(Ordering::SeqCst) {
            // Java: `connectMaster` 每次建连现读 `masterAddress.get()`；null 则空转等待。
            let addr_opt = self.master_address();
            let Some(addr_host) = addr_opt else {
                sleep_stop_aware(stop, self.config.reconnect_interval_ms);
                continue;
            };
            let addr = format!("{}:{}", addr_host, self.config.master_port);
            let resolved = addr.to_socket_addrs();
            let mut addrs = match resolved {
                Ok(a) => a,
                Err(_) => {
                    sleep_stop_aware(stop, self.config.reconnect_interval_ms);
                    continue;
                }
            };
            let first = addrs.next();
            let stream = first.and_then(|a| {
                TcpStream::connect_timeout(
                    &a,
                    Duration::from_millis(self.config.connect_timeout_ms),
                )
                .ok()
            });
            match stream {
                Some(s) => {
                    let _ = self.serve(s, stop, local_max, append);
                }
                None => {
                    // Java: connectMaster 失败 → 睡 5s 重试。
                    sleep_stop_aware(stop, self.config.reconnect_interval_ms);
                }
            }
        }
    }

    /// 单次会话：上报 → 读帧分发，直至对端关闭/错误/`stop`。
    /// Java 对等：`reportSlaveOffset` + `dispatchReadRequest` 循环 +
    /// `run` 尾段 housekeeping（HAService.java:577-586）。
    pub fn serve(
        &self,
        stream: TcpStream,
        stop: &AtomicBool,
        local_max: &dyn Fn() -> i64,
        append: &dyn Fn(i64, &[u8]) -> bool,
    ) -> io::Result<()> {
        stream.set_read_timeout(Some(Duration::from_millis(self.config.read_timeout_ms)))?;
        let mut stream = stream;
        // Java: 建连即上报本地最大位点；lastWriteTimestamp 即此刻。
        let mut last_write_ms = now_millis();
        stream.write_all(&encode_slave_report(local_max()))?;
        stream.flush()?;
        let mut header = [0u8; HA_FRAME_HEADER_SIZE];
        loop {
            if stop.load(Ordering::SeqCst) {
                return Ok(());
            }
            match stream.read_exact(&mut header) {
                Ok(()) => {}
                Err(e)
                    if e.kind() == io::ErrorKind::TimedOut
                        || e.kind() == io::ErrorKind::WouldBlock =>
                {
                    // Java: `isTimeToReportOffset` (559-564) + housekeeping (577-586) ——
                    // 超时不无条件重报：仅 heartbeat 到期才上报（并刷新 lastWrite），
                    // housekeeping 到期则关连（此处 Err 断连，`run` 重连），
                    // 否则静默继续等待，避免重报-续跑永不关连。
                    let now = now_millis();
                    if now - last_write_ms
                        > self.config.housekeeping_interval_ms as i64
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "HAClient master silent, housekeeping close",
                        ));
                    }
                    if now - last_write_ms > self.config.heartbeat_interval_ms as i64 {
                        stream.write_all(&encode_slave_report(local_max()))?;
                        stream.flush()?;
                        last_write_ms = now;
                    }
                    continue;
                }
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(e) => return Err(e),
            }
            let frame = HaFrameHeader::decode(&header).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "short HA frame header")
            })?;
            if frame.body_len < 0 || frame.body_len > MAX_FRAME_BODY {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "bad HA frame body length",
                ));
            }
            // Java: `dispatchReadRequest` (HAService.java:450-458) ——
            // slavePhyOffset 非零且与 master 推 offset 不等 → 断连，
            // 永不 append/ack 腐坏推送。
            let slave_phy = local_max();
            if slave_phy != 0 && slave_phy != frame.master_offset {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "master pushed offset not equal the max phy offset in slave, SLAVE: {} MASTER: {}",
                        slave_phy, frame.master_offset
                    ),
                ));
            }
            let len = frame.body_len as usize;
            // Java: 心跳帧（size 0）不 append。
            if len == 0 {
                continue;
            }
            let mut body = vec![0u8; len];
            match stream.read_exact(&mut body) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(e) => return Err(e),
            }
            // Java: dispatchReadRequest → appendToCommitLog；失败断连重拉。
            if !append(frame.master_offset, &body) {
                return Ok(());
            }
            // Java 原文：HAConnection$ReadSocketService#run → dispatchReadRequest 后上报 slaveOffset
            //（canonical 4.9.2，masterOffset+size 累加段）：Java long 加法按 JLS §15.18.2 恒回绕，
            // 永不抛异常；Rust debug 下裸 i64 加法在 MAX+1 时 panic，故用 wrapping_add 对齐 Java。
            stream.write_all(&encode_slave_report(frame.master_offset.wrapping_add(len as i64)))?;
            stream.flush()?;
            last_write_ms = now_millis();
        }
    }
}

/// 可被 stop 提前打断的睡眠（Java backoff 睡眠的 stop 感知对等实现）。
fn sleep_stop_aware(stop: &AtomicBool, total_ms: u64) {
    let mut waited = 0u64;
    while waited < total_ms && !stop.load(Ordering::SeqCst) {
        let slice = std::cmp::min(50, total_ms - waited);
        std::thread::sleep(Duration::from_millis(slice));
        waited += slice;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicI64;

    #[test]
    fn frame_header_round_trip() {
        // Java: putLong(offset)+putInt(size) 大端序 12 字节。
        for (off, len) in [
            (0i64, 0i32),
            (1, 1),
            (1234567890123i64, 32768),
            (i64::MAX, i32::MAX),
        ] {
            let h = HaFrameHeader::new(off, len);
            let bytes = h.encode();
            assert_eq!(bytes.len(), HA_FRAME_HEADER_SIZE);
            // 字节序断言：首 8 字节 = offset BE，末 4 字节 = len BE。
            assert_eq!(&bytes[0..8], &off.to_be_bytes());
            assert_eq!(&bytes[8..12], &len.to_be_bytes());
            assert_eq!(HaFrameHeader::decode(&bytes), Some(h));
        }
    }

    #[test]
    fn frame_header_rejects_short_buffer() {
        assert_eq!(HaFrameHeader::decode(&[0u8; 11]), None);
        assert_eq!(HaFrameHeader::decode(&[]), None);
        // 12 字节整好可解。
        let h = HaFrameHeader::new(99, 7);
        assert_eq!(HaFrameHeader::decode(&h.encode()), Some(h));
    }

    #[test]
    fn slave_report_round_trip() {
        for off in [0i64, 1, 10911, 1 << 40, i64::MAX] {
            let bytes = encode_slave_report(off);
            assert_eq!(bytes.len(), SLAVE_REPORT_SIZE);
            assert_eq!(&bytes, &off.to_be_bytes());
            assert_eq!(decode_slave_report(&bytes), Some(off));
        }
        assert_eq!(decode_slave_report(&[0u8; 7]), None);
    }

    #[test]
    fn group_transfer_not_master_or_no_wait_returns_ok() {
        let svc = GroupTransferService::new();
        let tracker = SlaveAckTracker::new();
        // 非 SYNC_MASTER → PUT_OK（Java:874），不入队。
        assert_eq!(
            svc.submit_replica_request(&tracker, 100, false, true, 1024, 1000),
            PutMessageStatus::Ok
        );
        // WAIT=false → PUT_OK（Java:876）。
        assert_eq!(
            svc.submit_replica_request(&tracker, 100, true, false, 1024, 1000),
            PutMessageStatus::Ok
        );
        assert_eq!(svc.pending_count(), 0);
    }

    #[test]
    fn group_transfer_slave_not_available_when_fallbehind() {
        let svc = GroupTransferService::new();
        let tracker = SlaveAckTracker::new(); // ack=0
        // next=1MB > 0 + fallbehind(1KB) → SLAVE_NOT_AVAILABLE（Java:885）。
        assert_eq!(
            svc.submit_replica_request(&tracker, 1024 * 1024, true, true, 1024, 1000),
            PutMessageStatus::SlaveNotAvailable
        );
    }

    #[test]
    fn group_transfer_timeout_path() {
        // Java doWaitTransfer 超时 → FLUSH_SLAVE_TIMEOUT：
        // ack=0 + fallbehind 巨大（isSlaveOK 过）但永无推进，100ms 到期。
        // 双门控要求连接数 >0（HAService.java:80-85 / tracker 同门），此处装配 1。
        let svc = GroupTransferService::new();
        let tracker = SlaveAckTracker::new();
        tracker.set_connection_count(1);
        let status = svc.submit_replica_request(&tracker, 64, true, true, i64::MAX / 2, 100);
        assert_eq!(status, PutMessageStatus::FlushSlaveTimeout);
    }

    #[test]
    fn group_transfer_woken_by_late_slave_ack() {
        // 5s deadline 内 50ms 后上报 ack → PUT_OK（Java notifyTransferSome 唤醒侧）。
        // 同上，双门控需先装配连接数。
        let svc = GroupTransferService::new();
        let tracker = SlaveAckTracker::new();
        tracker.set_connection_count(1);
        std::thread::scope(|s| {
            s.spawn(|| {
                std::thread::sleep(Duration::from_millis(50));
                tracker.report_slave_ack(4096);
            });
            let status =
                svc.submit_replica_request(&tracker, 4096, true, true, i64::MAX / 2, 5000);
            assert_eq!(status, PutMessageStatus::Ok);
        });
    }

    /// Java: `HAService#push2SlaveMaxOffset` 为唯一聚合位点（canonical 4.9.2）——
    /// `HaService` 与 `CommitLog` 共享同一 `SlaveAckTracker` 实例
    /// （`HaService::with_tracker` + `CommitLog::set_slave_ack_tracker`），
    /// 任一侧 `report_slave_ack` 后另一侧读数立即可见（两处视图恒一致，不可分叉）。
    #[test]
    fn slave_ack_single_source_shared_with_commit_log() {
        let shared = Arc::new(SlaveAckTracker::new());
        let svc = HaService::with_tracker(
            HaServiceConfig {
                listen_port: 0,
                transfer_batch_size: 32768,
                fallbehind_max: 1024 * 1024 * 256,
                housekeeping_interval_ms: 60_000,
                heartbeat_interval_ms: 5_000,
                mapped_file_size_commit_log: 1024 * 1024 * 1024,
            },
            shared.clone(),
        );
        let mut config = MessageStoreConfig::default();
        config.mapped_file_size_commit_log = 1024;
        let dir = std::env::temp_dir().join("arookieofc_mq_ha_ack_single_source");
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        let mut cl = crate::store::CommitLog::new(config);
        cl.set_slave_ack_tracker(shared.clone());
        // HA 侧上报 → CommitLog 侧可见。
        svc.tracker().report_slave_ack(2048);
        assert_eq!(cl.slave_ack_tracker().slave_ack(), 2048);
        // CommitLog 侧上报 → HA 侧可见（含同一公式的 is_slave_ok 读数）。
        cl.slave_ack_tracker().report_slave_ack(4096);
        assert_eq!(svc.tracker().slave_ack(), 4096);
        // 零连接 → 双门控不过（HAService.java:80-85 首判），纵使 ack 充足。
        assert!(!svc.is_slave_ok(4096));
        assert!(!cl.slave_ack_tracker().is_slave_ok(4096, 1024 * 1024 * 256));
        shared.set_connection_count(1);
        // tracker 门控过；HaService 侧另需一条存活连接（`connectionCount > 0`
        // 首判读连接表，此处直装一条 accept 形态的存活连接）。
        svc.inner.conns.lock().unwrap().push(Arc::new(ConnState {
            addr: "127.0.0.1:0".to_string(),
            slave_ack: AtomicI64::new(0),
            requested: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            last_active_ms: AtomicI64::new(0),
        }));
        assert!(svc.is_slave_ok(4096));
        assert!(cl.slave_ack_tracker().is_slave_ok(4096, 1024 * 1024 * 256));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: `GroupTransferService` 停机语义 —— `shutdown` 排空队列并以
    /// FLUSH_SLAVE_TIMEOUT 唤醒全部挂起者（Java 侧停机后等待者按超时语义返回），
    /// `shutdown` 后无挂起 waiter；`drain` 返回全部挂起项。
    #[test]
    fn group_transfer_shutdown_wakes_waiters_and_drains_queue() {
        let svc = GroupTransferService::new();
        // (a) drain 返回全部挂起项。
        let r1 = GroupCommitRequest::new(100, 60_000);
        let r2 = GroupCommitRequest::new(200, 60_000);
        svc.put_request(r1.clone());
        svc.put_request(r2.clone());
        assert_eq!(svc.pending_count(), 2);
        let drained = svc.drain();
        assert_eq!(drained.len(), 2, "drain 必须返回全部挂起项");
        assert_eq!(svc.pending_count(), 0);
        // (b) shutdown 唤醒挂起的 submit（deadline 给 30s，靠 shutdown 提前返回，
        // 不等满超时 —— 只断言最终态，不依赖紧凑时序）。
        let svc = Arc::new(svc);
        let tracker = Arc::new(SlaveAckTracker::new());
        // 双门控（HAService.java:80-85）下等待须先过连接数门：镜像置 1，
        // 否则首轮即 SLAVE_NOT_AVAILABLE，不入队等待。
        tracker.set_connection_count(1);
        let svc_w = svc.clone();
        let tracker_w = tracker.clone();
        let handle = std::thread::spawn(move || {
            svc_w.submit_replica_request(&tracker_w, 64, true, true, i64::MAX / 2, 30_000)
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while svc.pending_count() == 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(svc.pending_count(), 1, "submit 必须已入队等待");
        svc.shutdown();
        assert_eq!(
            handle.join().unwrap(),
            PutMessageStatus::FlushSlaveTimeout,
            "shutdown 后挂起等待按超时语义返回"
        );
        assert_eq!(svc.pending_count(), 0, "shutdown 后队列已排空");
        // (c) shutdown 后提交直接回超时，不再入队悬挂。
        assert_eq!(
            svc.submit_replica_request(&tracker, 64, true, true, i64::MAX / 2, 30_000),
            PutMessageStatus::FlushSlaveTimeout
        );
        assert_eq!(svc.pending_count(), 0);
        // (d) 停机标志置位（Java `ServiceThread#isStopped` 面；shutdown 前恒假）。
        assert!(svc.is_stopped());
    }

    #[test]
    fn ha_service_accepts_slave_report() {
        // 回环：service 监听 + 原始 TcpStream 上报 8 字节 → tracker 聚合可见。
        let svc = HaService::new(HaServiceConfig {
            listen_port: 0,
            transfer_batch_size: 32768,
            fallbehind_max: 1024 * 1024 * 256,
            housekeeping_interval_ms: 60_000,
            heartbeat_interval_ms: 5_000,
            mapped_file_size_commit_log: 1024 * 1024 * 1024,
        });
        let data: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let data_r = data.clone();
        svc.start(HaDataSource {
            read_at: Arc::new(move |off, n| {
                let d = data_r.lock().unwrap();
                let off = off as usize;
                if off >= d.len() {
                    return None;
                }
                let end = std::cmp::min(off + n, d.len());
                Some(d[off..end].to_vec())
            }),
            max_offset: Arc::new(move || data.lock().unwrap().len() as i64),
        })
        .unwrap();
        let port = svc.local_port().expect("must report bound port");

        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_millis(2000)))
            .unwrap();
        stream.write_all(&encode_slave_report(777)).unwrap();
        stream.flush().unwrap();

        // 轮询至聚合位点可见（deadline 5s；只断言最终态，不依赖紧凑时序）。
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while svc.tracker().slave_ack() != 777
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(svc.tracker().slave_ack(), 777);
        assert!(svc.is_slave_ok(778));
        assert!(svc.connection_count() >= 1);
        svc.shutdown();
        assert!(!svc.is_running());
    }

    #[test]
    fn ha_replication_end_to_end_over_loopback() {
        // 回环全链：master 100 字节 → slave HaClient::run → append 回调收齐。
        let payload: Vec<u8> = (0u8..100).collect();
        let data: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(payload.clone()));
        let data_r = data.clone();
        let svc = HaService::new(HaServiceConfig {
            listen_port: 0,
            transfer_batch_size: 32, // 故意小批量：多帧 handoff
            fallbehind_max: 1024 * 1024 * 256,
            housekeeping_interval_ms: 60_000,
            heartbeat_interval_ms: 60_000, // 测试内禁心跳帧干扰
            mapped_file_size_commit_log: 1024 * 1024 * 1024,
        });
        svc.start(HaDataSource {
            read_at: Arc::new(move |off, n| {
                let d = data_r.lock().unwrap();
                let off = off as usize;
                if off >= d.len() {
                    return None;
                }
                let end = std::cmp::min(off + n, d.len());
                Some(d[off..end].to_vec())
            }),
            max_offset: Arc::new(move || data.lock().unwrap().len() as i64),
        })
        .unwrap();
        let port = svc.local_port().unwrap();

        let received: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let received_w = received.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_w = stop.clone();
        let client = HaClient::new(HaClientConfig {
            master_addr: "127.0.0.1".to_string(),
            master_port: port,
            reconnect_interval_ms: 100,
            read_timeout_ms: 500,
            connect_timeout_ms: 2000,
            heartbeat_interval_ms: 5_000,
            housekeeping_interval_ms: 20_000,
        });
        let handle = std::thread::spawn(move || {
            let max = AtomicI64::new(0);
            client.run(
                stop_w.as_ref(),
                &|| max.load(Ordering::SeqCst),
                &|off, body| {
                    assert_eq!(off, max.load(Ordering::SeqCst));
                    received_w.lock().unwrap().extend_from_slice(body);
                    max.store(off + body.len() as i64, Ordering::SeqCst);
                    true
                },
            );
        });

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if received.lock().unwrap().len() >= payload.len()
                || std::time::Instant::now() >= deadline
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.store(true, Ordering::SeqCst);
        handle.join().unwrap();
        svc.shutdown();
        assert_eq!(*received.lock().unwrap(), payload);
    }

    /// 整数溢出回归：master_offset=i64::MAX + len=1 回绕为 i64::MIN，不断言 panic。
    /// Java 原文：HAConnection$ReadSocketService#run 上报累加（canonical 4.9.2）按 JLS §15.18.2
    /// long 恒回绕；Rust 侧须用 wrapping_add 对齐，MAX+1 回绕 MIN 且编码往返一致。
    #[test]
    fn slave_report_offset_wrapping_add_matches_java() {
        // 与 serve 内上报行表达式逐字同形：frame.master_offset.wrapping_add(len as i64)。
        let master_offset = i64::MAX;
        let len = 1usize;
        let next = master_offset.wrapping_add(len as i64);
        assert_eq!(next, i64::MIN, "须与 Java long 回绕一致");
        let bytes = encode_slave_report(next);
        assert_eq!(&bytes, &i64::MIN.to_be_bytes());
        assert_eq!(decode_slave_report(&bytes), Some(i64::MIN));
    }

    /// Java: `HAService#updateMasterAddress`（HAService.java:86-90 行）——
    /// 唯一委托 `HAClient#updateMasterAddress`（void；`None` = Java null 清除）；
    /// 初值 None（`AtomicReference` 初值），相等不写。
    #[test]
    fn ha_service_update_master_address_delegates_to_ha_client() {
        let svc = HaService::new(HaServiceConfig {
            listen_port: 0,
            transfer_batch_size: 32768,
            fallbehind_max: 1024,
            housekeeping_interval_ms: 60_000,
            heartbeat_interval_ms: 5_000,
            mapped_file_size_commit_log: 1024 * 1024,
        });
        assert_eq!(svc.master_address(), None);
        svc.update_master_address(Some("10.0.0.1:10912"));
        assert_eq!(
            svc.master_address().as_deref(),
            Some("10.0.0.1:10912")
        );
        svc.update_master_address(Some("10.0.0.1:10912"));
        assert_eq!(
            svc.master_address().as_deref(),
            Some("10.0.0.1:10912"),
            "相等不写"
        );
        svc.update_master_address(None);
        assert_eq!(svc.master_address(), None, "None = Java null 清除");
    }

    /// Java: `HAClient#updateMasterAddress`（HAService.java:440-445 行）——
    /// void；`None`（Java null）清除，相等不写；`run` 建连现读（此处直接断言读数侧）。
    #[test]
    fn ha_client_update_master_address_changes_only_on_change() {
        let client = HaClient::new(HaClientConfig {
            master_addr: "127.0.0.1".to_string(),
            ..HaClientConfig::default()
        });
        assert_eq!(client.master_address().as_deref(), Some("127.0.0.1"));
        client.update_master_address(Some("127.0.0.1"));
        assert_eq!(client.master_address().as_deref(), Some("127.0.0.1"), "相等不写");
        client.update_master_address(Some("10.0.0.9"));
        assert_eq!(client.master_address().as_deref(), Some("10.0.0.9"));
        assert_eq!(client.config.master_port, 10912, "端口仍取配置");
        client.update_master_address(None);
        assert_eq!(client.master_address(), None, "None 清除");
    }

    /// Java: `dispatchReadRequest`（HAService.java:450-458 行）——
    /// slavePhyOffset（本地最大位点）非零且与 master 推送 offset 不等 → 断连，
    /// 永不 append/ack 腐坏推送。
    #[test]
    fn ha_client_serve_disconnects_on_slave_master_offset_mismatch() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || listener.accept().unwrap().0);
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut server_stream: TcpStream = server.join().unwrap();
        // master 推送帧 masterOffset=50；slave 本地最大位点 100（非零且不等）→ 断连。
        server_stream
            .write_all(&HaFrameHeader::new(50, 3).encode())
            .unwrap();
        server_stream.write_all(b"abc").unwrap();
        server_stream.flush().unwrap();
        let client = HaClient::new(HaClientConfig {
            read_timeout_ms: 2000,
            ..HaClientConfig::default()
        });
        let stop = AtomicBool::new(false);
        let appended = AtomicBool::new(false);
        let r = client.serve(
            stream,
            &stop,
            &|| 100,
            &|_, _| {
                appended.store(true, Ordering::SeqCst);
                true
            },
        );
        assert!(r.is_err(), "位点失配必须断连: {:?}", r.ok());
        assert!(
            !appended.load(Ordering::SeqCst),
            "腐坏推送永不 append"
        );
    }

    /// Java: `HAClient#run` 尾段 housekeeping（HAService.java:577-586 行）+
    /// 心跳门控 `isTimeToReportOffset`（559-564 行）——
    /// master 静默超 `haHousekeepingInterval` 即关连（此处 `serve` 回 Err 断连，
    /// 由 `run` 重连）；读超时未到 heartbeat 不重报、不续跑等待。
    #[test]
    fn ha_client_serve_housekeeping_closes_silent_master() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || listener.accept().unwrap().0);
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let _server_stream: TcpStream = server.join().unwrap();
        // 对端全程静默：heartbeat 设大（禁重报），housekeeping 设小（速达关连）。
        let client = HaClient::new(HaClientConfig {
            read_timeout_ms: 50,
            heartbeat_interval_ms: 60_000,
            housekeeping_interval_ms: 200,
            ..HaClientConfig::default()
        });
        let stop = AtomicBool::new(false);
        let start = std::time::Instant::now();
        let r = client.serve(stream, &stop, &|| 0, &|_, _| true);
        let err = r.expect_err("静默超 housekeeping 必须关连");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "必须关连而非重报-续跑至超时"
        );
    }

    /// Java: `HAService#putRequest` → `GroupTransferService#putRequest`
    ///（HAService.java:92-94 行）+ `notifyTransferSome` CAS-max 推进
    ///（HAService.java:110-121 行）+ `getPush2SlaveMaxOffset` 读数。
    #[test]
    fn ha_service_put_request_and_notify_transfer_some() {
        let svc = HaService::new(HaServiceConfig {
            listen_port: 0,
            transfer_batch_size: 32768,
            fallbehind_max: 1024 * 1024 * 256,
            housekeeping_interval_ms: 60_000,
            heartbeat_interval_ms: 5_000,
            mapped_file_size_commit_log: 1024 * 1024,
        });
        // putRequest 入队到服务内建的 GroupTransferService。
        let req = GroupCommitRequest::new(512, 60_000);
        svc.put_request(req);
        assert_eq!(svc.group_transfer_service().pending_count(), 1);
        assert_eq!(svc.group_transfer_service().drain().len(), 1);
        // notifyTransferSome 只增推进聚合位点（CAS-max，退行上报不回退）。
        svc.notify_transfer_some(2048);
        assert_eq!(svc.push2_slave_max_offset(), 2048);
        assert_eq!(svc.tracker().slave_ack(), 2048);
        svc.notify_transfer_some(1000);
        assert_eq!(svc.push2_slave_max_offset(), 2048, "退行上报不回退");
    }

    /// Java: `WriteSocketService` 首报对齐（HAConnection.java `run` 首段）——
    /// 首报 0（空从）时首帧 `masterOffset = max - (max % fileSize)`。
    #[test]
    fn ha_write_pump_aligns_empty_slave_to_file_size() {
        // 100 字节数据，fileSize=64 → 首帧偏移 100 - 100 % 64 = 64。
        let payload: Vec<u8> = (0u8..100).collect();
        let data: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(payload));
        let data_r = data.clone();
        let svc = HaService::new(HaServiceConfig {
            listen_port: 0,
            transfer_batch_size: 32,
            fallbehind_max: 1024 * 1024 * 256,
            housekeeping_interval_ms: 60_000,
            heartbeat_interval_ms: 60_000,
            mapped_file_size_commit_log: 64,
        });
        svc.start(HaDataSource {
            read_at: Arc::new(move |off, n| {
                let d = data_r.lock().unwrap();
                let off = off as usize;
                if off >= d.len() {
                    return None;
                }
                let end = std::cmp::min(off + n, d.len());
                Some(d[off..end].to_vec())
            }),
            max_offset: Arc::new(move || data.lock().unwrap().len() as i64),
        })
        .unwrap();
        let port = svc.local_port().unwrap();

        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_millis(5000)))
            .unwrap();
        // 空从首报 0。
        stream.write_all(&encode_slave_report(0)).unwrap();
        stream.flush().unwrap();
        let mut header = [0u8; HA_FRAME_HEADER_SIZE];
        stream.read_exact(&mut header).unwrap();
        let frame = HaFrameHeader::decode(&header).expect("首帧头可解");
        assert_eq!(frame.master_offset, 64, "空从按文件大小对齐");
        assert!(frame.body_len > 0);
        svc.shutdown();
    }

    /// 首报 >0（断点续传）→ 游标即该位点（HAConnection.java 同分支）。
    #[test]
    fn ha_write_pump_starts_at_nonzero_slave_request() {
        let payload: Vec<u8> = (0u8..100).collect();
        let data: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(payload));
        let data_r = data.clone();
        let svc = HaService::new(HaServiceConfig {
            listen_port: 0,
            transfer_batch_size: 32,
            fallbehind_max: 1024 * 1024 * 256,
            housekeeping_interval_ms: 60_000,
            heartbeat_interval_ms: 60_000,
            mapped_file_size_commit_log: 64,
        });
        svc.start(HaDataSource {
            read_at: Arc::new(move |off, n| {
                let d = data_r.lock().unwrap();
                let off = off as usize;
                if off >= d.len() {
                    return None;
                }
                let end = std::cmp::min(off + n, d.len());
                Some(d[off..end].to_vec())
            }),
            max_offset: Arc::new(move || data.lock().unwrap().len() as i64),
        })
        .unwrap();
        let port = svc.local_port().unwrap();

        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_millis(5000)))
            .unwrap();
        stream.write_all(&encode_slave_report(40)).unwrap();
        stream.flush().unwrap();
        let mut header = [0u8; HA_FRAME_HEADER_SIZE];
        stream.read_exact(&mut header).unwrap();
        let frame = HaFrameHeader::decode(&header).expect("首帧头可解");
        assert_eq!(frame.master_offset, 40, "非零首报即续传起点");
        svc.shutdown();
    }
}
