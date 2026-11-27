//! CommitLog —— 1:1 对齐 `org.apache.rocketmq.store.CommitLog`
//!
//! RocketMQ 的核心设计：**所有 Topic 的消息都顺序追加到同一个 CommitLog**，
//! 再由 ReputMessageService 异步分发到各 Topic 的 ConsumeQueue 索引。
//! 这保证磁盘 100% 顺序写 —— 这是 RocketMQ 高吞吐的根基。

use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    Arc, Condvar, Mutex,
};
use std::time::{Duration, Instant};

use crate::common::message::{
    message_const, message_sys_flag, MessageDecoder, MessageExt, MessageExtBrokerInner,
};
use super::mapped_file::{AppendMessageStatus, MappedFile};
use super::mapped_file_queue::MappedFileQueue;

// ---------------------------------------------------------------------------
// FlushDiskType / BrokerRole —— 对齐 `org.apache.rocketmq.store.config` 同名枚举
// ---------------------------------------------------------------------------
//
// 偏差注记：枚举定义文件（FlushDiskType.java / BrokerRole.java）不在本地 flat
// ref 快照内，但其常量被快照内的 Java 直接引用 ——
// MessageStoreConfig.java:130 `brokerRole = BrokerRole.ASYNC_MASTER`、
// :132 `flushDiskType = FlushDiskType.ASYNC_FLUSH`、CommitLog.java:850
// `FlushDiskType.SYNC_FLUSH`、:874 `BrokerRole.SYNC_MASTER` —— 故此处为引用
// 还原而非凭空发明（STRICT RULE 6 下允许）。

/// Java: `org.apache.rocketmq.store.config.FlushDiskType`
/// （`SYNC_FLUSH / ASYNC_FLUSH`；MessageStoreConfig.java:132 默认 ASYNC_FLUSH）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FlushDiskType {
    /// Java: `SYNC_FLUSH` —— put 经 GroupCommitService 等待刷盘（超时 →
    /// FLUSH_DISK_TIMEOUT，CommitLog.java:848-871/1207）。
    SyncFlush,
    /// Java: `ASYNC_FLUSH`（Java 默认）—— 后台 FlushRealTimeService 刷盘。
    #[default]
    AsyncFlush,
}

/// Java: `org.apache.rocketmq.store.config.BrokerRole`
/// （`ASYNC_MASTER / SYNC_MASTER / SLAVE`；MessageStoreConfig.java:130 默认
/// ASYNC_MASTER）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BrokerRole {
    /// Java: `ASYNC_MASTER`（Java 默认）—— 无复制等待。
    #[default]
    AsyncMaster,
    /// Java: `SYNC_MASTER` —— put 经 GroupTransferService 等 slave ack
    /// （不可用 → SLAVE_NOT_AVAILABLE，超时 → FLUSH_SLAVE_TIMEOUT，
    /// CommitLog.java:873-890）。
    SyncMaster,
    /// Java: `SLAVE`。
    Slave,
}

// ---------------------------------------------------------------------------
// MessageStoreConfig —— 对齐 org.apache.rocketmq.store.config.MessageStoreConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct MessageStoreConfig {
    /// CommitLog 单文件大小（Java 默认 1024*1024*1024 = 1G）
    pub mapped_file_size_commit_log: usize,
    /// ConsumeQueue 单文件条数（Java 默认 300000，每条 20 字节 → 6MB/文件）
    pub mapped_file_size_consume_queue: usize,
    /// Java: maxMessageSize = 1024 * 1024 * 4（MessageStoreConfig 原文默认 4MB）
    pub max_message_size: usize,
    /// Java: `fileReservedTime = 72`（小时）—— 回查 `needSkip` 用
    /// （`born 距今 > fileReservedTime*3600*1000ms` 的半消息直接跳过）
    pub file_reserved_time: i64,
    // --- 以下为 flush/HA/brokerRole 旋钮（Java: MessageStoreConfig.java 对应行号见各字段） ---
    /// Java: `flushDiskType = FlushDiskType.ASYNC_FLUSH`（MessageStoreConfig.java:132）。
    /// SYNC_FLUSH 可达（接通同步刷盘）：`put_message` 经 `submit_flush_request` →
    /// `GroupCommitService` 同步等待刷盘结果后才返回（CommitLog.java:848-871/1196-1207），
    /// 超时 → FLUSH_DISK_TIMEOUT；ASYNC_FLUSH 下直接 Ok（Java 唤醒后台
    /// `FlushRealTimeService`，此处内联刷盘已持久化）。见 `submit_flush_request` 注释。
    pub flush_disk_type: FlushDiskType,
    /// Java: `syncFlushTimeout = 1000 * 5`（毫秒，MessageStoreConfig.java:133）——
    /// SYNC_FLUSH GroupCommit 与 SYNC_MASTER GroupTransfer 共用超时。
    pub sync_flush_timeout: u64,
    /// Java: `brokerRole = BrokerRole.ASYNC_MASTER`（MessageStoreConfig.java:130）。
    pub broker_role: BrokerRole,
    /// Java: `haListenPort = 10912`（MessageStoreConfig.java:122）—— master 复制监听端口。
    pub ha_listen_port: u16,
    /// Java: `haSendHeartbeatInterval = 1000 * 5`（毫秒，MessageStoreConfig.java:123）。
    pub ha_send_heartbeat_interval: u64,
    /// Java: `haHousekeepingInterval = 1000 * 20`（毫秒，MessageStoreConfig.java:124）。
    pub ha_housekeeping_interval: u64,
    /// Java: `haTransferBatchSize = 1024 * 32`（字节，MessageStoreConfig.java:125）——
    /// master 单次复制帧最大 body。
    pub ha_transfer_batch_size: usize,
    /// Java: `haMasterAddress = null`（MessageStoreConfig.java:127）—— slave 侧 master 地址。
    pub ha_master_address: Option<String>,
    /// Java: `haSlaveFallbehindMax = 1024 * 1024 * 256`（字节，MessageStoreConfig.java:128）——
    /// slave 落后超过此值判 SLAVE_NOT_AVAILABLE。
    pub ha_slave_fallbehind_max: i64,
    /// Java: `flushIntervalCommitLog = 500`（毫秒，MessageStoreConfig.java:54）。
    pub flush_interval_commit_log: u64,
    /// Java: `commitIntervalCommitLog = 200`（毫秒，MessageStoreConfig.java:59）。
    pub commit_interval_commit_log: u64,
    /// Java: `flushCommitLogLeastPages = 4`（MessageStoreConfig.java:95）。
    pub flush_commit_log_least_pages: usize,
    /// Java: `commitCommitLogLeastPages = 4`（MessageStoreConfig.java:97）。
    pub commit_commit_log_least_pages: usize,
    /// Java: `flushCommitLogTimed = true`（MessageStoreConfig.java:68）。
    pub flush_commit_log_timed: bool,
    /// Java: `flushCommitLogThoroughInterval = 1000 * 10`（毫秒，MessageStoreConfig.java:102）。
    pub flush_commit_log_thorough_interval: u64,
    /// Java: `commitCommitLogThoroughInterval = 200`（毫秒，MessageStoreConfig.java:103）。
    pub commit_commit_log_thorough_interval: u64,
    /// Java: `flushIntervalConsumeQueue = 1000`（毫秒，MessageStoreConfig.java:70）。
    pub flush_interval_consume_queue: u64,
    /// Java: `flushConsumeQueueLeastPages = 2`（MessageStoreConfig.java:101）。
    pub flush_consume_queue_least_pages: usize,
    /// Java: `offsetCheckInSlave = false`（MessageStoreConfig.java:139）。
    pub offset_check_in_slave: bool,
    /// 存储根目录
    pub store_path_root_dir: PathBuf,
}

impl Default for MessageStoreConfig {
    fn default() -> Self {
        Self {
            mapped_file_size_commit_log: 1024 * 1024 * 1024,
            mapped_file_size_consume_queue: 300_000,
            max_message_size: 1024 * 1024 * 4,
            file_reserved_time: 72,
            flush_disk_type: FlushDiskType::AsyncFlush,
            sync_flush_timeout: 1000 * 5,
            broker_role: BrokerRole::AsyncMaster,
            ha_listen_port: 10912,
            ha_send_heartbeat_interval: 1000 * 5,
            ha_housekeeping_interval: 1000 * 20,
            ha_transfer_batch_size: 1024 * 32,
            ha_master_address: None,
            ha_slave_fallbehind_max: 1024 * 1024 * 256,
            flush_interval_commit_log: 500,
            commit_interval_commit_log: 200,
            flush_commit_log_least_pages: 4,
            commit_commit_log_least_pages: 4,
            flush_commit_log_timed: true,
            flush_commit_log_thorough_interval: 1000 * 10,
            commit_commit_log_thorough_interval: 200,
            flush_interval_consume_queue: 1000,
            flush_consume_queue_least_pages: 2,
            offset_check_in_slave: false,
            store_path_root_dir: PathBuf::from("store"),
        }
    }
}

impl MessageStoreConfig {
    pub fn commit_log_store_path(&self) -> PathBuf {
        self.store_path_root_dir.join("commitlog")
    }
    pub fn consume_queue_store_path(&self) -> PathBuf {
        self.store_path_root_dir.join("consumequeue")
    }
}

// ---------------------------------------------------------------------------
// PutMessageStatus / PutMessageResult —— 对齐 store 包同名枚举
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutMessageStatus {
    /// Java: PUT_OK（PutMessageStatus.java:20）
    Ok,
    /// Java: FLUSH_DISK_TIMEOUT（:21）—— SYNC_FLUSH 下 GroupCommit 超时
    /// （CommitLog.java:1207 `wakeupCustomer`）。`submit_flush_request` 在
    /// `flush_disk_type == SyncFlush` 且 waitStoreMsgOK 时等待并可能返回。
    FlushDiskTimeout,
    /// Java: FLUSH_SLAVE_TIMEOUT（:22）—— SYNC_MASTER 同步复制超时
    /// （CommitLog.java:721/838）。`submit_replica_request` 在
    /// `broker_role == SyncMaster` 且 waitStoreMsgOK 时等待并可能返回。
    FlushSlaveTimeout,
    /// Java: SLAVE_NOT_AVAILABLE（:23）—— SYNC_MASTER 下 slave 不可用
    /// （CommitLog.java:885 `isSlaveOK` 不过）。同上条件返回。
    SlaveNotAvailable,
    /// Java: SERVICE_NOT_AVAILABLE（:24）—— DefaultMessageStore#checkStoreStatus
    /// （DefaultMessageStore.java:391-414：已关闭/slave/不可写）。store 门面层状态，
    /// CommitLog 本体恒不返回。
    ServiceNotAvailable,
    /// Java: CREATE_MAPEDFILE_FAILED（:25）—— MappedFile 创建失败
    /// （CommitLog.java:662/677/781/796）。put_message 无文件可用时返回。
    CreateMappedFileFailed,
    /// std-only 内部信号（Java PutMessageStatus 无此项，偏差见下）：
    /// MappedFile 写满滚动。put_message 内部消化（建新文件重试），恒不对外返回；
    /// 保留该变体是为兼容既有调用方（broker/in_process.rs、processor.rs 穷举匹配）。
    EndOfFile,
    /// std-only 内部信号（Java PutMessageStatus 无此项，偏差见下）：
    /// 对应 AppendMessageStatus 的尺寸超限。Java 侧（CommitLog.java:681-684）
    /// MESSAGE_SIZE_EXCEEDED/PROPERTIES_SIZE_EXCEEDED 统一映射为 MESSAGE_ILLEGAL，
    /// 此处 put_message 同样映射为 MessageIllegal（该变体恒不对外返回，保留仅为兼容匹配）。
    MessageSizeExceeded,
    /// Java: MESSAGE_ILLEGAL（:26）
    MessageIllegal,
    /// Java: PROPERTIES_SIZE_EXCEEDED（:28）
    PropertiesSizeExceeded,
    /// Java: OS_PAGECACHE_BUSY（:29）—— DefaultMessageStore#isOSPageCacheBusy
    /// （DefaultMessageStore.java:501-507）。store 门面层状态，CommitLog 本体恒不返回。
    OsPageCacheBusy,
    /// Java: UNKNOWN_ERROR（:30）
    UnknownError,
}

#[derive(Debug, Clone)]
pub struct PutMessageResult {
    pub status: PutMessageStatus,
    pub wrote_offset: i64,
    /// Java: `AppendMessageResult#logicsOffset` —— 本条消息的队列逻辑偏移
    /// （send 响应头 `queueOffset` / 事务 `tranStateTableOffset` 即此值；
    /// 失败路径为 -1；PREPARED/ROLLBACK 直写按 doAppend 恒 0）。
    pub queue_offset: i64,
}

// ---------------------------------------------------------------------------
// GroupCommitRequest / GroupCommitService —— 对齐 CommitLog 内部分别对应
// `submitFlushRequest`（GroupCommit）与后台刷盘的等待/推进机制
// ---------------------------------------------------------------------------

/// Java: `CommitLog$GroupCommitRequest`（CommitLog.java:1137-1165）——
/// SYNC_FLUSH / SYNC_MASTER 下 put 线程的等待句柄：`nextOffset` 为本条消息尾
/// （`wroteOffset + wroteBytes`），超时取 `syncFlushTimeout`；
/// `wakeupCustomer(status)` 唤醒等待者（Java 版为 CompletableFuture，此处为
/// Condvar 对等实现）。
pub struct GroupCommitRequest {
    next_offset: i64,
    deadline: Instant,
    state: Mutex<Option<PutMessageStatus>>,
    woken: Condvar,
}

impl GroupCommitRequest {
    /// Java: `new GroupCommitRequest(nextOffset, timeoutMillis)`
    /// （CommitLog.java:1143-1146）。
    pub fn new(next_offset: i64, timeout_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            next_offset,
            deadline: Instant::now() + Duration::from_millis(timeout_ms),
            state: Mutex::new(None),
            woken: Condvar::new(),
        })
    }

    /// Java: `getNextOffset()`（CommitLog.java:1153-1155）。
    pub fn next_offset(&self) -> i64 {
        self.next_offset
    }

    /// Java: `wakeupCustomer(PutMessageStatus)`（CommitLog.java:1157-1159）。
    /// 先到先得：超时侧已取值后此处的唤醒不再覆盖（对齐 future 只能完成一次）。
    pub fn wakeup(&self, status: PutMessageStatus) {
        let mut guard = self.state.lock().unwrap();
        if guard.is_none() {
            *guard = Some(status);
            self.woken.notify_all();
        }
    }

    /// 阻塞至被 `wakeup` 或 `timeoutMillis` 到期；到期返回调用方传入的
    /// `on_timeout`（flush 侧传 FLUSH_DISK_TIMEOUT，CommitLog.java:1207）。
    pub fn wait_for_wakeup(&self, on_timeout: PutMessageStatus) -> PutMessageStatus {
        let mut guard = self.state.lock().unwrap();
        loop {
            if let Some(status) = *guard {
                return status;
            }
            let now = Instant::now();
            if now >= self.deadline {
                return on_timeout;
            }
            let (g, res) = self
                .woken
                .wait_timeout(guard, self.deadline - now)
                .unwrap();
            guard = g;
            if res.timed_out() && guard.is_none() {
                return on_timeout;
            }
        }
    }
}

/// Java: `CommitLog$GroupCommitService`（CommitLog.java:1170-1266）—— SYNC_FLUSH
/// 的刷盘等待服务：`putRequest` 入队（requestsWrite），服务侧 `swapRequests` 后
/// `doCommit`：`flushedWhere >= nextOffset` 即 PUT_OK，否则最多再 `flush(0)` 两次，
/// 仍不足 → FLUSH_DISK_TIMEOUT（CommitLog.java:1196-1207）；队列为空时 `flush(0)`
/// 一次（1216-1220，非同步消息的刷盘）。
///
/// 单进程 std-only 实现：队列 + `process` 单步（put 线程同步推进，或后台线程循环
/// 调用；`waitForRunning(10)` 的 10ms 节拍由调用方线程模型决定，此处不隐式起线程，
/// 以免改变既有单进程行为）。
pub struct GroupCommitService {
    requests: Mutex<Vec<Arc<GroupCommitRequest>>>,
}

impl GroupCommitService {
    pub fn new() -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
        }
    }

    /// Java: `putRequest(GroupCommitRequest)`（CommitLog.java:1175-1183，
    /// 含 `wakeup()` 服务唤醒 —— 此处 process 由调用方同步驱动，见 `process`）。
    pub fn put_request(&self, req: Arc<GroupCommitRequest>) {
        self.requests.lock().unwrap().push(req);
    }

    /// 当前排队请求数（服务线程可观察项；Java 为 requestsWrite/requestsRead 双队列）。
    pub fn pending_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    /// Java: `doCommit`（CommitLog.java:1196-1221）单步。`flushed_where` 为调用方
    /// 维护的已刷盘位（对齐 `MappedFileQueue#flushedWhere`）；`flush` 为
    /// `MappedFileQueue#flush(0)` 对等回调（此处按单文件 `MappedFile#flush(0)` 拼装）。
    pub fn process(&self, flushed_where: &AtomicI64, flush: &mut dyn FnMut()) {
        let mut reqs = std::mem::take(&mut *self.requests.lock().unwrap());
        if reqs.is_empty() {
            // Java 1216-1220：无请求时仍 flush(0) 一次。
            flush();
            return;
        }
        for req in reqs.drain(..) {
            // Java 1201-1205：先读一次 flushedWhere，不足则最多再 flush 两次。
            let mut ok = flushed_where.load(Ordering::SeqCst) >= req.next_offset();
            for _ in 0..2 {
                if ok {
                    break;
                }
                flush();
                ok = flushed_where.load(Ordering::SeqCst) >= req.next_offset();
            }
            // Java 1207：wakeupCustomer(flushOK ? PUT_OK : FLUSH_DISK_TIMEOUT)。
            req.wakeup(if ok {
                PutMessageStatus::Ok
            } else {
                PutMessageStatus::FlushDiskTimeout
            });
        }
    }
}

impl Default for GroupCommitService {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// SlaveAckTracker —— slave 复制确认位点（Java 侧分散在 HAService#push2SlaveMaxOffset
// 与 HAConnection#slaveAckOffset；单进程 std-only 合并为一个 max 位点）
// ---------------------------------------------------------------------------

/// HA 复制确认位点。`HAConnection` 读泵（见 `super::ha`）收到 slave 8 字节 ack
/// 上报即 `report_slave_ack`；`submit_replica_request` / ha.rs
/// `GroupTransferService` 在此等待（Java: `notifyTransferSome` /
/// `WaitNotifyObject#wakeupAll` 的 Condvar 对等实现）。
///
/// 单 source of truth：本位点是 slave ack 的唯一来源 —— `CommitLog` 与
/// `HaService` 经 `set_slave_ack_tracker` / `HaService::with_tracker` 共享同一
/// `Arc`，`GroupTransferService` 只读引用/委托，不另存第二份位点。
pub struct SlaveAckTracker {
    ack: AtomicI64,
    mu: Mutex<()>,
    changed: Condvar,
}

impl SlaveAckTracker {
    pub fn new() -> Self {
        Self {
            ack: AtomicI64::new(0),
            mu: Mutex::new(()),
            changed: Condvar::new(),
        }
    }

    /// slave 上报 `slaveAckOffset` → 只增推进 max 并唤醒等待者。
    /// Java 对等：HAConnection 读泵更新 slaveAckOffset 后
    /// `HAService#notifyTransferSome`。
    pub fn report_slave_ack(&self, offset: i64) {
        let mut cur = self.ack.load(Ordering::SeqCst);
        while offset > cur {
            match self.ack.compare_exchange(
                cur,
                offset,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
        let _guard = self.mu.lock().unwrap();
        self.changed.notify_all();
    }

    /// 当前 slave 已确认的最大位点（Java: `push2SlaveMaxOffset#get` 读数侧）。
    pub fn slave_ack(&self) -> i64 {
        self.ack.load(Ordering::SeqCst)
    }

    /// Java: `HAConnection#isSlaveOK(masterPutWhere)` ——
    /// `slaveAckOffset + haSlaveFallbehindMax > masterPutWhere`。
    pub fn is_slave_ok(&self, next_offset: i64, fallbehind_max: i64) -> bool {
        self.slave_ack() + fallbehind_max > next_offset
    }

    /// Java: `GroupTransferService#doWaitTransfer` 切片等待（1s 粒度直至 deadline）。
    /// 到期仍不足返回 false（调用方映射 FLUSH_SLAVE_TIMEOUT）。
    pub fn wait_for_ack(&self, next_offset: i64, timeout_ms: u64) -> bool {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        let mut guard = self.mu.lock().unwrap();
        loop {
            if self.ack.load(Ordering::SeqCst) >= next_offset {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let slice = std::cmp::min(deadline - now, Duration::from_millis(1000));
            guard = self.changed.wait_timeout(guard, slice).unwrap().0;
        }
    }
}

impl Default for SlaveAckTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// SYNC_MASTER 复制等待的终态映射（CommitLog.java:877-886 语义），供
/// `CommitLog#submit_replica_request` 用；ha.rs `GroupTransferService`
/// 用同一 `SlaveAckTracker` + 切片轮询实现等价语义（另带 stop 感知），
/// 两处等待读的是同一 tracker，不各存位点。
/// 前置条件（role == SYNC_MASTER 且 waitStoreMsgOK）由调用方判定传入；
/// 此处只做：`isSlaveOK` 不过 → SLAVE_NOT_AVAILABLE（Java:885），等待超时 →
/// FLUSH_SLAVE_TIMEOUT（Java doWaitTransfer 超时分支）。
pub fn wait_for_replica(
    tracker: &SlaveAckTracker,
    next_offset: i64,
    fallbehind_max: i64,
    timeout_ms: u64,
) -> PutMessageStatus {
    if !tracker.is_slave_ok(next_offset, fallbehind_max) {
        return PutMessageStatus::SlaveNotAvailable;
    }
    if tracker.wait_for_ack(next_offset, timeout_ms) {
        PutMessageStatus::Ok
    } else {
        PutMessageStatus::FlushSlaveTimeout
    }
}

// ---------------------------------------------------------------------------
// AsyncFlushService —— 对齐 `CommitLog$FlushRealTimeService`
// ---------------------------------------------------------------------------

/// Java: `CommitLog$FlushRealTimeService`（CommitLog.java:1056-~1130）——
/// ASYNC_FLUSH 的后台刷盘：每 `flushIntervalCommitLog` 跑一次，
/// `flushCommitLogLeastPages` 门限；每 `flushCommitLogThoroughInterval` 强制全刷
/// （leastPages=0）并打印进度（CommitLog.java:1066-1080）。
///
/// 单进程行为注记：`put_message` 在 ASYNC_FLUSH 下仍保留逐条 `mf.flush(0)`
/// （与既有单进程行为一致）；本服务供多文件周期兜底，由集成方按需 `spawn` 启动，
/// `CommitLog::new` 不自启（不对齐 Java DefaultMessageStore#start 自启，偏差已注）。
pub struct AsyncFlushService {
    interval_ms: u64,
    least_pages: usize,
    thorough_interval_ms: u64,
    timed: bool,
    last_thorough_ms: Mutex<i64>,
}

impl AsyncFlushService {
    /// Java: 取自 `MessageStoreConfig#getFlushIntervalCommitLog /
    /// getFlushCommitLogLeastPages / getFlushCommitLogThoroughInterval /
    /// isFlushCommitLogTimed`（CommitLog.java:1064-1069）。
    pub fn from_config(config: &MessageStoreConfig) -> Self {
        Self {
            interval_ms: config.flush_interval_commit_log,
            least_pages: config.flush_commit_log_least_pages,
            thorough_interval_ms: config.flush_commit_log_thorough_interval,
            timed: config.flush_commit_log_timed,
            last_thorough_ms: Mutex::new(0),
        }
    }

    pub fn new(
        interval_ms: u64,
        least_pages: usize,
        thorough_interval_ms: u64,
        timed: bool,
    ) -> Self {
        Self {
            interval_ms,
            least_pages,
            thorough_interval_ms,
            timed,
            last_thorough_ms: Mutex::new(0),
        }
    }

    /// Java run 循环单步（CommitLog.java:1076-1100）：thorough 到期则
    /// leastPages=0 全刷；返回本次刷盘字节数。`timed` 为 false 时 Java 走
    /// `waitForRunning(interval)` 被动唤醒 —— 此处单步恒执行刷盘并返回，
    /// 节拍由调用方（`spawn` 或集成方）控制。
    pub fn step(&self, files: &[Arc<MappedFile>], now_ms: i64) -> usize {
        let mut least = self.least_pages;
        {
            let mut last = self.last_thorough_ms.lock().unwrap();
            if now_ms - *last >= self.thorough_interval_ms as i64 {
                *last = now_ms;
                least = 0;
            }
        }
        let _ = self.timed;
        files.iter().map(|f| f.flush(least)).sum()
    }

    /// 后台线程（Java: `FlushRealTimeService#run` 节拍循环）：每 `interval_ms`
    /// 取快照刷盘一次，直至 `stop` 置位。
    pub fn spawn(
        files: Arc<dyn Fn() -> Vec<Arc<MappedFile>> + Send + Sync>,
        service: Arc<Self>,
        stop: Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(service.interval_ms));
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let snapshot = files();
                let now = crate::common::message::now_millis();
                service.step(&snapshot, now);
            }
        })
    }
}

// ---------------------------------------------------------------------------
// calMsgLength / checkMessageAndReturnSize —— 对齐 CommitLog.java:415-437 / 269-413
// ---------------------------------------------------------------------------

/// Java: `CommitLog#calMsgLength`（CommitLog.java:415-437）——
/// 按 sysFlag 的 V6 位决定 bornHost/storeHost 字节数（8/20），其余固定。
/// 与 `MessageDecoder::encode` 的 total 计算同源（V4 下恒为
/// `PHY_MSG_HEADER_SIZE + 4 + body + 1 + topic + 2 + props`）。
pub fn cal_msg_length(sys_flag: i32, body_len: usize, topic_len: usize, props_len: usize) -> usize {
    // Java: MessageSysFlag.BORNHOST_V6_FLAG / STOREHOSTADDRESS_V6_FLAG（MessageSysFlag.java:26-27）
    let bornhost_length = if sys_flag & message_sys_flag::BORNHOST_V6_FLAG == 0 {
        8
    } else {
        20
    };
    let storehost_address_length =
        if sys_flag & message_sys_flag::STOREHOSTADDRESS_V6_FLAG == 0 {
            8
        } else {
            20
        };
    4 //TOTALSIZE
        + 4 //MAGICCODE
        + 4 //BODYCRC
        + 4 //QUEUEID
        + 4 //FLAG
        + 8 //QUEUEOFFSET
        + 8 //PHYSICALOFFSET
        + 4 //SYSFLAG
        + 8 //BORNTIMESTAMP
        + bornhost_length //BORNHOST
        + 8 //STORETIMESTAMP
        + storehost_address_length //STOREHOSTADDRESS
        + 4 //RECONSUMETIMES
        + 8 //Prepared Transaction Offset
        + 4 + body_len //BODY
        + 1 + topic_len //TOPIC
        + 2 + props_len //propertiesLength
}

/// Java: `CommitLog#checkMessageAndReturnSize`（CommitLog.java:269-413）——
/// 校验单条消息原始字节（含 TOTALSIZE 头），返回 `(size, success)`：
/// - `(0, true)` —— BLANK_MAGIC_CODE，文件正常写满的结束标记
///   （Java 280-281 行 `case BLANK_MAGIC_CODE: return new DispatchRequest(0, true)`），
///   recover 遇此切下一文件（Java 214-226 行），而非按坏条截断；
/// - `(totalSize, false)` —— 未知魔数（Java 282-284 行）/ 越界 / 解码异常
///   （Java 409-412 行 catch）/ `totalSize != calMsgLength`（Java 382-393 行）；
/// - `(totalSize, true)` —— 合法整条。
///
/// 偏差说明（线格式无偏差，仅校验面收窄，与既有 `MessageDecoder::decode` 一致）：
/// Java 按 `readBody` 决定是否跳过 body、按 `checkCRCOnRecover` 校验 bodyCRC、
/// 并回填 tagsCode/延迟投递时间戳进 DispatchRequest；本函数恒跳过 CRC，
/// 不回填 tags（tagsCode 改写仍由 DefaultMessageStore#dispatch 侧按既有逻辑处理）。
pub fn check_message_and_return_size(raw: &[u8]) -> (i64, bool) {
    use crate::common::message::{BLANK_MAGIC_CODE, MESSAGE_MAGIC_CODE};
    fn be_i32(b: &[u8], pos: usize) -> Option<i32> {
        b.get(pos..pos + 4)
            .and_then(|s| s.try_into().ok())
            .map(i32::from_be_bytes)
    }
    // 游标推进：任一步超出 total 范围即 None（对齐 Java 的 catch → (-1, false)）
    fn adv(pos: usize, total: usize, n: usize) -> Option<usize> {
        let next = pos.checked_add(n)?;
        if next > total {
            return None;
        }
        Some(next)
    }
    // Java 272-276 行：至少读出 TOTALSIZE + MAGICCODE
    if raw.len() < 8 {
        return (-1, false);
    }
    let total_size = be_i32(raw, 0).unwrap_or(-1);
    let magic = be_i32(raw, 4).unwrap_or(0);
    // Java 277-285 行：BLANK → 文件正常结束；未知魔数 → 失败
    if magic == BLANK_MAGIC_CODE {
        return (0, true);
    }
    if magic != MESSAGE_MAGIC_CODE {
        return (-1, false);
    }
    if total_size <= 0 {
        return (total_size as i64, false);
    }
    let total = total_size as usize;
    if raw.len() < total {
        return (-1, false);
    }
    // 以下按 Java 289-380 行顺序游标解析
    let mut pos = 8usize;
    pos = match adv(pos, total, 4 + 4 + 4 + 8 + 8) {
        Some(p) => p,
        None => return (-1, false),
    }; // BODYCRC + QUEUEID + FLAG + QUEUEOFFSET + PHYSICOFFSET
    let sys_flag = match be_i32(raw, pos) {
        Some(v) => v,
        None => return (-1, false),
    };
    pos = match adv(pos, total, 4 + 8) {
        Some(p) => p,
        None => return (-1, false),
    }; // SYSFLAG + BORNTIMESTAMP
    let bornhost_len = if sys_flag & message_sys_flag::BORNHOST_V6_FLAG == 0 {
        8
    } else {
        20
    };
    let storehost_len = if sys_flag & message_sys_flag::STOREHOSTADDRESS_V6_FLAG == 0 {
        8
    } else {
        20
    };
    pos = match adv(pos, total, bornhost_len + 8 + storehost_len + 4 + 8 + 4) {
        Some(p) => p,
        None => return (-1, false),
    }; // BORNHOST + STORETIMESTAMP + STOREHOST + RECONSUMETIMES + PREPARED_OFFSET + BODYLEN
    let body_len_raw = match be_i32(raw, pos - 4) {
        Some(v) => v,
        None => return (-1, false),
    };
    // Java 323/432 行：bodyLen <= 0 不读 body；calMsgLength 按 0 计
    let body_len = body_len_raw.max(0) as usize;
    pos = match adv(pos, total, body_len) {
        Some(p) => p,
        None => return (-1, false),
    }; // BODY
    if pos + 1 > total {
        return (-1, false);
    }
    let topic_len = raw[pos] as usize;
    pos = match adv(pos, total, 1 + topic_len + 2) {
        Some(p) => p,
        None => return (-1, false),
    }; // TOPICLEN + TOPIC + PROPSLEN
    let props_len = match raw.get(pos - 2..pos) {
        Some(s) => i16::from_be_bytes(s.try_into().unwrap()).max(0) as usize,
        None => return (-1, false),
    };
    if adv(pos, total, props_len).is_none() {
        return (-1, false);
    }
    // Java 382-393 行：totalSize 必须等于复算长度，否则 (totalSize, false)
    let read_length = cal_msg_length(sys_flag, body_len, topic_len, props_len);
    if total != read_length {
        return (total_size as i64, false);
    }
    (total_size as i64, true)
}

// ---------------------------------------------------------------------------
// CommitLog
// ---------------------------------------------------------------------------

pub struct CommitLog {
    pub config: MessageStoreConfig,
    mapped_file_queue: MappedFileQueue,
    /// Java: TopicQueueTable —— 每个 topic+queue 的下一个逻辑偏移
    /// (topic => vec![queue_offset per queue])
    topic_queue_table: Mutex<std::collections::HashMap<String, Vec<i64>>>,
    /// Java: `defaultMessageStore.getScheduleMessageService()`（CommitLog.java:370
    /// `computeDeliverTimestamp` 与 608 行 Delay 改写钳位经其查询）——
    /// 统一由 DefaultMessageStore 持有，此处仅为只读引用（A6a 消除双实例分裂：
    /// `DefaultMessageStore::new` 装配时注入同一 `Arc`；直接 `CommitLog::new`
    /// 时为按同一默认级别构造的独立实例）。
    schedule_service: Arc<Mutex<super::schedule::ScheduleMessageService>>,
    /// Java: SYNC_FLUSH 等待服务（`CommitLog$GroupCommitService`）。
    group_commit: GroupCommitService,
    /// 已刷盘位（Java: `MappedFileQueue#flushedWhere`），GroupCommit 判定用；
    /// put 内联 `flush(0)` 后即推进。
    flushed_where: AtomicI64,
    /// slave 复制确认位点（Java: `HAService#push2SlaveMaxOffset` 聚合）；
    /// `super::ha::HaService` 的连接读泵经 `slave_ack_tracker()` 上报。
    /// 单 source of truth：HA 联调时由 `set_slave_ack_tracker` 注入与
    /// `HaService::with_tracker` 同一 `Arc`，两处视图恒一致。
    slave_acks: Arc<SlaveAckTracker>,
}

impl CommitLog {
    pub fn new(config: MessageStoreConfig) -> Self {
        let mapped_file_queue = MappedFileQueue::new(
            config.commit_log_store_path(),
            config.mapped_file_size_commit_log,
        );
        let mut schedule_service = super::schedule::ScheduleMessageService::new(
            super::schedule::DEFAULT_MESSAGE_DELAY_LEVEL,
        );
        schedule_service.set_store_root_dir(config.store_path_root_dir.clone());
        Self {
            config,
            mapped_file_queue,
            topic_queue_table: Mutex::new(std::collections::HashMap::new()),
            schedule_service: Arc::new(Mutex::new(schedule_service)),
            group_commit: GroupCommitService::new(),
            flushed_where: AtomicI64::new(0),
            slave_acks: Arc::new(SlaveAckTracker::new()),
        }
    }

    /// A6a 统一实例注入：DefaultMessageStore 持有唯一的 ScheduleMessageService，
    /// CommitLog 只保留只读引用（Java: CommitLog 经 defaultMessageStore
    /// 间接持有同一服务，无自有实例）。
    pub fn set_schedule_service(
        &mut self,
        svc: Arc<Mutex<super::schedule::ScheduleMessageService>>,
    ) {
        self.schedule_service = svc;
    }

    /// Java: CommitLog#load() → recover() —— 启动时加载文件并恢复游标
    pub fn load(&self) -> std::io::Result<usize> {
        let count = self.mapped_file_queue.load()?;
        self.recover();
        // Java: DefaultMessageStore#load → scheduleMessageService.load()
        // （DefaultMessageStore.java:208-210）：offsetTable 落盘恢复（delayOffset.json）
        // + parseDelayLevel；correctDelayOffset 钳位需 ConsumeQueue 边界，
        // 由 DefaultMessageStore::load 在 CQ 就绪后补调（见该处 A6a 注释）。
        // 缺文件（首启）→ 空表 true（ConfigManager.loadBak 语义），不影响启动。
        let _ = self.schedule_service.lock().unwrap().load();
        Ok(count)
    }

    /// Java: CommitLog#recoverNormally（CommitLog.java:191-252）——
    /// 启动恢复：从倒数第 3 个文件开始，用 `checkMessageAndReturnSize` 逐条校验：
    /// 1. `(size>0, true)` 正常消息 → 推进；
    /// 2. `(0, true)` BLANK 结束标记 → 切下一文件（Java 214-226 行），
    ///    不计入 truncate（"return 0 代表 last hole，不能计入 truncate offset"）；
    /// 3. `(_, false)` 非法/不完整 → 认定其后为崩溃残留 → truncateDirtyFiles 截断。
    /// topicQueueTable 不在此重建（Java 同：重启后由 reput 分发幂等保证一致，
    /// 此处由 put_message 的运行时表承担）。
    fn recover(&self) {
        let files = self.mapped_file_queue.get_files();
        if files.is_empty() {
            // Java 245-251 行：commitlog 被删 → destroyLogics（DefaultMessageStore 侧职责）
            return;
        }
        // Java 195-198 行：从倒数第 3 个文件开始扫（更早的按顺序写视为完整）
        let mut index = files.len().saturating_sub(3);
        let mut valid_global: i64 = files[index].file_from_offset;
        'files: while index < files.len() {
            let f = &files[index];
            let mut pos = 0usize;
            loop {
                // 预分配空洞：读不出 4 字节 TOTALSIZE 即文件尾（Java 侧 slice 越界 → catch → false）
                let len_bytes = match f.read_bytes(pos, 4) {
                    Ok(b) => b,
                    Err(_) => break,
                };
                let len =
                    i32::from_be_bytes(len_bytes[0..4].try_into().unwrap());
                if len <= 0 || pos + len as usize > f.file_size() {
                    break; // 空洞或半条消息 → 崩溃残留
                }
                let raw = match f.read_bytes(pos, len as usize) {
                    Ok(b) => b,
                    Err(_) => break,
                };
                // Java 205/278-284 行：魔数分支 + 长度复算
                let (size, ok) = check_message_and_return_size(&raw);
                if ok && size > 0 {
                    pos += size as usize;
                } else if ok && size == 0 {
                    // BLANK_MAGIC：文件正常写满结束 → 切下一文件（不计入 truncate）
                    valid_global = f.file_from_offset + pos as i64;
                    index += 1;
                    if index >= files.len() {
                        // Java 217-220 行：最后一文件的 BLANK（正常退出不会到此，防御性收尾）
                        break 'files;
                    }
                    continue 'files;
                } else {
                    // 未知魔数 / totalSize != calMsgLength / 解码失败 → 按损坏截断
                    break;
                }
            }
            valid_global = f.file_from_offset + pos as i64;
            break;
        }
        // 截断崩溃残留 + 恢复末文件游标（Java: truncateDirtyFiles → setWrotePosition）
        self.mapped_file_queue.truncate_dirty_files(valid_global);
        if let Some(last) = self.mapped_file_queue.get_last_mapped_file() {
            let expected = (valid_global - last.file_from_offset).max(0) as usize;
            if expected <= last.file_size() && last.wrote_position() < expected {
                // 读出合法前缀原位写回，推进 wrotePosition（内容不变）
                if let Ok(bytes) = last.read_bytes(0, expected) {
                    last.append(&bytes);
                }
            }
        }
    }

    /// Java: `CommitLog#submitFlushRequest`（CommitLog.java:848-871）。
    /// - ASYNC_FLUSH → PUT_OK（Java 唤醒后台 FlushRealTimeService；此处内联
    ///   刷盘已由调用方完成，直接返回）。
    /// - SYNC_FLUSH + `!waitStoreMsgOK` → PUT_OK（Java 857-859 wakeup 即返）。
    /// - SYNC_FLUSH + wait → GroupCommit 等待（超时 → FLUSH_DISK_TIMEOUT，
    ///   Java 1207 `wakeupCustomer`）。
    /// `flush` 为 `MappedFileQueue#flush(0)` 对等回调（doCommit 侧至多再刷两次）。
    ///
    /// 可达性注记（SYNC_FLUSH 接通，非短路/恒异步）：单进程 `put_message`
    /// 先内联 `mf.flush(0)` 并推进 `flushed_where`，再进 GroupCommit 确认，
    /// 故成功路径同步返回时位点已被覆盖（`flushed_where >= nextOffset`）；
    /// 等待/超时语义完整保留 —— `flush` 空转且位点未覆盖时回
    /// FLUSH_DISK_TIMEOUT（Java 1207），由
    /// `sync_flush_submit_reaches_group_commit_wait` 回归覆盖。
    pub fn submit_flush_request(
        &self,
        next_offset: i64,
        wait_store_msg_ok: bool,
        flush: &mut dyn FnMut(),
    ) -> PutMessageStatus {
        if self.config.flush_disk_type != FlushDiskType::SyncFlush {
            return PutMessageStatus::Ok;
        }
        if !wait_store_msg_ok {
            return PutMessageStatus::Ok;
        }
        let req =
            GroupCommitRequest::new(next_offset, self.config.sync_flush_timeout);
        self.group_commit.put_request(req.clone());
        self.group_commit.process(&self.flushed_where, flush);
        req.wait_for_wakeup(PutMessageStatus::FlushDiskTimeout)
    }

    /// Java: `CommitLog#submitReplicaRequest`（CommitLog.java:873-890）。
    /// - 非 SYNC_MASTER → PUT_OK（Java 874）。
    /// - `!waitStoreMsgOK` → PUT_OK（Java 876）。
    /// - `isSlaveOK` 不过 → SLAVE_NOT_AVAILABLE（Java 885）。
    /// - 等待 slave ack 至 `syncFlushTimeout` → 超时 FLUSH_SLAVE_TIMEOUT。
    pub fn submit_replica_request(
        &self,
        next_offset: i64,
        wait_store_msg_ok: bool,
    ) -> PutMessageStatus {
        if self.config.broker_role != BrokerRole::SyncMaster {
            return PutMessageStatus::Ok;
        }
        if !wait_store_msg_ok {
            return PutMessageStatus::Ok;
        }
        wait_for_replica(
            &self.slave_acks,
            next_offset,
            self.config.ha_slave_fallbehind_max,
            self.config.sync_flush_timeout,
        )
    }

    /// slave 复制确认位点（`super::ha::HaService` 连接读泵上报入口）。
    pub fn slave_ack_tracker(&self) -> &Arc<SlaveAckTracker> {
        &self.slave_acks
    }

    /// ack 聚合实例装配点：与 `super::ha::HaService` 共享同一 `Arc`
    /// （见 `HaService::with_tracker`），使两处读数恒为同一位点
    /// （Java: `HAService#push2SlaveMaxOffset` 唯一聚合语义）。
    /// 默认 `CommitLog::new` 自建独立实例；SYNC_MASTER + HA 联调时由集成方
    /// 注入共享实例，消除分叉。
    pub fn set_slave_ack_tracker(&mut self, tracker: Arc<SlaveAckTracker>) {
        self.slave_acks = tracker;
    }

    /// 当前已刷盘位（Java: `MappedFileQueue#flushedWhere` 读数侧）。
    pub fn flushed_where(&self) -> i64 {
        self.flushed_where.load(Ordering::SeqCst)
    }

    /// Java: CommitLog#putMessage(MessageExtBrokerInner)
    pub fn put_message(&self, inner: &mut MessageExtBrokerInner) -> PutMessageResult {
        // Java: asyncPutMessage 的 tranType 判定（原文 603 行）—— 本函数内
        // 延迟改写与 doAppend 的 queueOffset 分支共用此前缀 sysFlag。
        let tran_type =
            message_sys_flag::get_transaction_value(inner.message_ext.sys_flag);
        // Java: 事务半消息改写。Java 原生链路是 SendMessageProcessor 按
        // `TRAN_MSG` 属性路由 → `prepareMessage` → bridge 内显式
        // `parseHalfMessageInner`；CommitLog 本体不做改写。此处为直接
        // `put_message` 的事务消息保留同一语义：`TRAN_MSG=true` 且尚未进
        // half topic 即改写（half-topic 守卫保证 bridge 已改写过的幂等，
        // 不会覆盖 REAL_TOPIC/REAL_QID）。
        // 不变量：commit 终态消息由调用方清除 TRAN_MSG（EndTransaction
        // 136 行），故此处不会误伤 COMMIT 消息。
        let is_trans_half = inner
            .message_ext
            .message
            .properties
            .get(message_const::PROPERTY_TRANSACTION_PREPARED)
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
            && inner.message_ext.message.topic
                != super::transaction::build_half_topic();
        if is_trans_half {
            super::transaction::TransactionalMessageBridge::parse_half_message_inner(inner);
        }
        // Java: asyncPutMessage 的 Delay Delivery 改写（4.9.2 原文 603-623 行）：
        // 包在 `tranType == NOT || tranType == COMMIT` 内（PREPARED 半消息
        // 不再走延迟改写）：
        //   if (msg.getDelayTimeLevel() > 0) {
        //     if (level > maxDelayLevel) level = maxDelayLevel;   // 钳位
        //     topic = RMQ_SYS_SCHEDULE_TOPIC; queueId = level - 1;
        //     putProperty(REAL_TOPIC, 原 topic);
        //     putProperty(REAL_QID, 原 queueId);
        //     setPropertiesString(...);   // 属性串须重新预编码
        //   }
        if inner.message_ext.message.get_delay_time_level() > 0
            && (tran_type == message_sys_flag::TRANSACTION_NOT_TYPE
                || tran_type == message_sys_flag::TRANSACTION_COMMIT_TYPE)
        {
            let mut level = inner.message_ext.message.get_delay_time_level();
            let max_level = self.schedule_service.lock().unwrap().max_delay_level();
            if level > max_level {
                level = max_level;
                inner.message_ext.message.set_delay_time_level(level);
            }
            // Backup real topic, queueId
            inner.message_ext.message.set_property(
                message_const::PROPERTY_REAL_TOPIC,
                &inner.message_ext.message.topic.clone(),
            );
            inner.message_ext.message.set_property(
                message_const::PROPERTY_REAL_QUEUE_ID,
                &inner.message_ext.queue_id.to_string(),
            );
            // Java: setPropertiesString —— 属性变更后重编码属性串
            inner.bytes_props =
                crate::common::message::encode_properties(&inner.message_ext.message.properties);
            // 改写 topic / queueId 走 SCHEDULE topic
            inner.message_ext.message.topic =
                crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC.to_string();
            inner.message_ext.queue_id =
                super::schedule::delay_level_to_queue_id(level);
        }

        // Java: CommitLog#putMessage 在 encode 前置 bodyCRC（CommitLog.java:594）：
        //   msg.setBodyCRC(UtilAll.crc32(msg.getBody()))，UtilAll.java:241-253 掩码 0x7FFFFFFF；
        // encode 侧仅透传 getBodyCRC（MessageDecoder.java:203-204），故须在此预设。
        // 位置须在 tran/delay 改写之后、encode 之前；body_crc 为独立帧字段，不受 bytes_props 冻结影响。
        inner.message_ext.body_crc =
            crate::common::message::crc32(&inner.message_ext.message.body);

        let topic = inner.message_ext.message.topic.clone();
        let queue_id = inner.message_ext.queue_id;

        // Java: encode() 前置校验（checkMessageConfig 语义）：
        // 1> propertiesLength > Short.MAX_VALUE → PROPERTIES_SIZE_EXCEEDED
        // 2> msgLen > maxMessageSize(4MB) → MESSAGE_ILLEGAL
        // 3> topic UTF-8 字节数 > 255 → MESSAGE_ILLEGAL（1 字节装不下）
        {
            // Java: encode() 的 propertiesData = getPropertiesString().getBytes(UTF8)
            // —— MessageExtBrokerInner#init 预编码的 bytes_props 即该串
            let properties_len = inner.bytes_props.len();
            if properties_len > i16::MAX as usize {
                return PutMessageResult {
                    status: PutMessageStatus::PropertiesSizeExceeded,
                    wrote_offset: -1,
                    queue_offset: -1,
                };
            }
            if topic.as_bytes().len() > 255 {
                return PutMessageResult {
                    status: PutMessageStatus::MessageIllegal,
                    wrote_offset: -1,
                    queue_offset: -1,
                };
            }
        }
        let encoded_probe = MessageDecoder::encode(inner);
        if encoded_probe.len() > self.config.max_message_size {
            return PutMessageResult {
                status: PutMessageStatus::MessageIllegal,
                wrote_offset: -1,
                queue_offset: -1,
            };
        }

        // Java: topicQueueTable 取下一个逻辑偏移，写入消息头 QUEUEOFFSET。
        // 注意自增时机：Java 的 doAppend 只在**字节成功落盘后**才
        // `topicQueueTable.put(key, ++queueOffset)`；失败路径（尺寸超限、
        // 写入异常）不消耗编号 → ConsumeQueue 的 queueOffset 不会出现空洞。
        // 此处对齐：尺寸检查先行，自增挪到 Ok 分支。
        // Java: doAppend 1310-1323 行 —— PREPARED/ROLLBACK 消息不进消费
        // 队列（"will not enter the consumer queue"），消息内 QUEUEOFFSET
        // 写 0（此处即 `inner.queue_offset = 0`，随 encode 落盘）。
        let mut queue_offset = {
            let mut table = self.topic_queue_table.lock().unwrap();
            let offsets = table.entry(topic.clone()).or_default();
            while offsets.len() <= queue_id as usize {
                offsets.push(0);
            }
            offsets[queue_id as usize]
        };
        if tran_type == message_sys_flag::TRANSACTION_PREPARED_TYPE
            || tran_type == message_sys_flag::TRANSACTION_ROLLBACK_TYPE
        {
            queue_offset = 0;
        }
        inner.message_ext.queue_offset = queue_offset;

        // 定位写入文件（Java: putMessage 的 do-while）。
        // Java 原文：END_OF_FILE 时 `getLastMappedFile(0)` 创建新文件后
        // `break` 回循环体**重试一次**；第二次仍 END_OF_FILE（消息大于
        // 整个空文件，前置尺寸检查已排除）即异常路径。对齐为 2 次尝试。
        for _ in 0..2 {
            let max_offset = self.mapped_file_queue.get_max_offset();
            let mf = match self
                .mapped_file_queue
                .get_last_mapped_file_by_offset(max_offset, true)
            {
                Some(f) => f,
                None => {
                    // Java: create mapped file1/2 error → CREATE_MAPEDFILE_FAILED
                    // （CommitLog.java:662/677/781/796）
                    return PutMessageResult {
                        status: PutMessageStatus::CreateMappedFileFailed,
                        wrote_offset: -1,
                        queue_offset: -1,
                    };
                }
            };

            // 填充物理偏移（文件起始 + 文件内位置）→ encode
            inner.message_ext.commit_log_offset =
                mf.file_from_offset + mf.wrote_position() as i64;
            inner.message_ext.store_timestamp = crate::common::message::now_millis();
            let encoded = MessageDecoder::encode(inner);

            let result = mf.append_message(&encoded);
            match result.status {
                AppendMessageStatus::Ok => {
                    // Java: 字节落盘成功后才自增 topicQueueTable（doAppend 的
                    // `topicQueueTable.put(key, ++queueOffset)` 位于成功路径）
                    // Java: doAppend 1365-1376 行 —— 仅 NOT/COMMIT 推进，
                    // PREPARED/ROLLBACK 不推进（与上方 queueOffset=0 配对）。
                    if tran_type == message_sys_flag::TRANSACTION_NOT_TYPE
                        || tran_type == message_sys_flag::TRANSACTION_COMMIT_TYPE
                    {
                        let mut table = self.topic_queue_table.lock().unwrap();
                        table
                            .get_mut(&topic)
                            .and_then(|offsets| offsets.get_mut(queue_id as usize))
                            .map(|v| *v += 1);
                    }
                    // 刷盘 + 等待（Java: handlePutMessageResult 的
                    // submitFlushRequest/submitReplicaRequest 合并，
                    // CommitLog.java:713-727）：
                    // - ASYNC_FLUSH：内联 `mf.flush(0)` 即持久化（单进程行为
                    //   与既有实现一致），submit 侧直接 PUT_OK；
                    // - SYNC_FLUSH：GroupCommit 等待（超时 → FLUSH_DISK_TIMEOUT）；
                    // - SYNC_MASTER + waitStoreMsgOK：等 slave ack（不可用 →
                    //   SLAVE_NOT_AVAILABLE，超时 → FLUSH_SLAVE_TIMEOUT）。
                    // Java 715-727 合并规则：flush 失败先记，replica 失败覆盖。
                    mf.flush(0);
                    self.flushed_where.store(
                        mf.file_from_offset + mf.committed_position() as i64,
                        Ordering::SeqCst,
                    );
                    let next_offset = result.wrote_offset + result.wrote_bytes as i64;
                    let mut do_flush = || {
                        mf.flush(0);
                    };
                    let flush_status = self.submit_flush_request(
                        next_offset,
                        inner.wait_store_msg_ok,
                        &mut do_flush,
                    );
                    let replica_status =
                        self.submit_replica_request(next_offset, inner.wait_store_msg_ok);
                    let mut status = PutMessageStatus::Ok;
                    if flush_status != PutMessageStatus::Ok {
                        status = flush_status;
                    }
                    if replica_status != PutMessageStatus::Ok {
                        status = replica_status;
                    }
                    return PutMessageResult {
                        status,
                        wrote_offset: result.wrote_offset,
                        queue_offset,
                    };
                }
                AppendMessageStatus::EndOfFile => {
                    // Java: unlockMappedFile → getLastMappedFile(0) 创建新文件
                    // → 重试。上一文件已由 append_message 写入 8 字节 BLANK
                    // 记录并把 wrotePosition 推满（is_full=true）→
                    // get_last_mapped_file_by_offset 依据 max_offset 定位到新文件
                    continue;
                }
                other => {
                    // Java: asyncPutMessage 666-691 行 —— MESSAGE_SIZE_EXCEEDED /
                    // PROPERTIES_SIZE_EXCEEDED 统一映射为 MESSAGE_ILLEGAL
                    // （仅 UNKNOWN_ERROR 走 UNKNOWN_ERROR）。
                    return PutMessageResult {
                        status: match other {
                            AppendMessageStatus::MessageSizeExceeded => {
                                PutMessageStatus::MessageIllegal
                            }
                            _ => PutMessageStatus::UnknownError,
                        },
                        wrote_offset: result.wrote_offset,
                        queue_offset,
                    }
                }
            }
        }
        PutMessageResult {
            status: PutMessageStatus::UnknownError,
            wrote_offset: -1,
            queue_offset: -1,
        }
    }

    /// Java: CommitLog#getMessage(offset, size)（CommitLog.java:926-934）——
    /// 经 `mappedFileQueue.findMappedFileByOffset(offset, offset == 0)` 定位文件
    /// 后 `selectMappedBuffer(pos, size)` 回读（此处用带长度复算的 read_message）。
    pub fn get_message(&self, offset: i64) -> Option<MessageExt> {
        let f = self
            .mapped_file_queue
            .find_mapped_file_by_offset(offset, offset == 0)?;
        let pos = (offset - f.file_from_offset) as usize;
        let decoded = f.read_message(pos)?;
        {
            let mut ext = MessageExt::new(&decoded.topic, decoded.body, decoded.born_host);
            ext.queue_id = decoded.queue_id;
            ext.queue_offset = decoded.queue_offset;
            ext.commit_log_offset = decoded.physical_offset;
            ext.sys_flag = decoded.sys_flag;
            ext.born_timestamp = decoded.born_timestamp;
            ext.store_timestamp = decoded.store_timestamp;
            ext.store_host = decoded.store_host;
            ext.reconsume_times = decoded.reconsume_times;
            ext.prepared_transaction_offset = decoded.prepared_transaction_offset;
            // Java: MessageDecoder#decode 回填 bodyCRC（MessageDecoder.java:290-291）；
            // encode 透传 getBodyCRC（MessageDecoder.java:203-204），读回须还原否则内存态恒 0。
            ext.body_crc = decoded.body_crc;
            ext.message.properties = decoded.properties;
            return Some(ext);
        }
    }

    pub fn get_max_offset(&self) -> i64 {
        self.mapped_file_queue.get_max_offset()
    }

    /// Java: ReputMessageService 扫描用的文件列表入口
    /// （Java 版经 commitLog.getMappedFileQueue() 暴露，此处对齐该访问器）
    pub fn get_mapped_files(&self) -> Vec<std::sync::Arc<super::mapped_file::MappedFile>> {
        self.mapped_file_queue.get_files()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddrV4};

    fn commit_log(dir: &str) -> (CommitLog, PathBuf) {
        let mut config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            ..Default::default()
        };
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_cl_{}", dir));
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        (CommitLog::new(config), dir)
    }

    fn inner_msg(topic: &str, queue_id: i32, body: &[u8]) -> MessageExtBrokerInner {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(topic, body.to_vec(), host);
        ext.queue_id = queue_id;
        MessageExtBrokerInner::from_ext(ext)
    }

    #[test]
    fn put_then_get_message() {
        let (cl, dir) = commit_log("put_get");
        let mut m = inner_msg("TopicA", 0, b"payload-1");
        let result = cl.put_message(&mut m);
        assert_eq!(result.status, PutMessageStatus::Ok);
        assert_eq!(result.wrote_offset, 0);

        let ext = cl.get_message(0).expect("message must exist");
        assert_eq!(ext.message.body, b"payload-1");
        assert_eq!(ext.queue_offset, 0);
        assert_eq!(ext.message.topic, "TopicA");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: `CommitLog#putMessage` 在 encode 前 `msg.setBodyCRC(UtilAll.crc32(body))`
    ///（CommitLog.java:594；`UtilAll#crc32` 241-253 行，掩码 `0x7FFFFFFF`），`MessageDecoder#encode`
    /// 仅透传 `getBodyCRC`（MessageDecoder.java:203-204），`#decode` 回填（290-291 行）。
    /// 落盘帧 bodyCRC 在 8..12 字节（TOTALSIZE 0..4 + MAGIC 4..8 之后）；读回须还原，
    /// 否则内存态恒 0，下游 `checkCRCOnRecover` 语义断裂。
    #[test]
    fn put_message_presets_body_crc_and_get_message_restores_it() {
        let (cl, dir) = commit_log("body_crc");
        let mut m = inner_msg("TopicA", 0, b"hello");
        let result = cl.put_message(&mut m);
        assert_eq!(result.status, PutMessageStatus::Ok);

        let expect = crate::common::message::crc32(b"hello");
        assert_ne!(expect, 0, "回归前提：crc32(b\"hello\") 非 0");
        // 落盘帧 8..12 字节即 bodyCRC（BE），须已预置而非 0。
        let files = cl.get_mapped_files();
        let crc_bytes = files[0].read_bytes(8, 4).expect("帧头必须可读");
        assert_eq!(
            i32::from_be_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]),
            expect,
            "落盘帧 bodyCRC 须为 crc32(body)"
        );
        // 读回还原（decode 回填语义）。
        let ext = cl.get_message(0).expect("message must exist");
        assert_eq!(ext.body_crc, expect, "读回 body_crc 须还原落盘值");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: asyncPutMessage 的 Delay Delivery 改写 ——
    /// delayTimeLevel>0 的消息落盘后 topic=SCHEDULE_TOPIC_XXXX、
    /// queueId=level-1，REAL_TOPIC/REAL_QID 备份在属性里。
    /// 级别越界钳位到 maxDelayLevel(18)。
    #[test]
    fn delayed_message_rewritten_to_schedule_topic() {
        let (cl, dir) = commit_log("delay_rewrite");
        let mut m = inner_msg("RealTopic", 3, b"delayed");
        m.message_ext.message.set_delay_time_level(2); // 5s 级
        let result = cl.put_message(&mut m);
        assert_eq!(result.status, PutMessageStatus::Ok);

        let ext = cl.get_message(0).expect("消息必须落盘");
        assert_eq!(
            ext.message.topic,
            crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC,
            "topic 改写为 SCHEDULE_TOPIC_XXXX"
        );
        assert_eq!(ext.queue_id, 1, "queueId = delayLevel2QueueId(2) = 1");
        // 备份属性
        assert_eq!(
            ext.message
                .properties
                .get(message_const::PROPERTY_REAL_TOPIC),
            Some(&"RealTopic".to_string())
        );
        assert_eq!(
            ext.message
                .properties
                .get(message_const::PROPERTY_REAL_QUEUE_ID),
            Some(&"3".to_string())
        );
        assert_eq!(
            ext.message
                .properties
                .get(message_const::PROPERTY_DELAY_TIME_LEVEL),
            Some(&"2".to_string()),
            "DELAY 属性保留（投递侧据此识别）"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: `if (msg.getDelayTimeLevel() > maxDelayLevel) 钳位`
    #[test]
    fn delayed_message_level_clamped_to_max() {
        let (cl, dir) = commit_log("delay_clamp");
        let mut m = inner_msg("RealTopic", 0, b"x");
        m.message_ext.message.set_delay_time_level(99); // 越界
        assert_eq!(cl.put_message(&mut m).status, PutMessageStatus::Ok);
        let ext = cl.get_message(0).expect("消息必须落盘");
        assert_eq!(
            ext.queue_id, 17,
            "钳位到 maxDelayLevel=18 → queueId=17"
        );
        assert_eq!(
            ext.message
                .properties
                .get(message_const::PROPERTY_DELAY_TIME_LEVEL),
            Some(&"18".to_string()),
            "钳位后 DELAY 属性同步更新"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// delayTimeLevel=0（普通消息）不走改写路径
    #[test]
    fn normal_message_not_rewritten() {
        let (cl, dir) = commit_log("no_delay");
        let mut m = inner_msg("TopicA", 0, b"plain");
        assert_eq!(cl.put_message(&mut m).status, PutMessageStatus::Ok);
        let ext = cl.get_message(0).expect("消息必须落盘");
        assert_eq!(ext.message.topic, "TopicA");
        assert!(!ext
            .message
            .properties
            .contains_key(message_const::PROPERTY_REAL_TOPIC));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn queue_offsets_increment_per_queue() {
        let (cl, dir) = commit_log("q_offsets");
        for i in 0..3 {
            let mut m = inner_msg("TopicA", 0, format!("m{}", i).as_bytes());
            assert_eq!(cl.put_message(&mut m).status, PutMessageStatus::Ok);
        }
        // 消息应分别落位 0, 1, 2 的 queue_offset
        for (i, off) in [0i64, 1, 2].iter().enumerate() {
            // 每条消息实际字节数不同，但物理偏移递增；通过 queue_offset 字段验证
            let bytes = std::fs::read(
                cl.config.commit_log_store_path().join(format!("{:020}", 0)),
            )
            .unwrap();
            // 找到第 i 条消息的物理起始 —— 简化：顺序扫描
            let mut pos = 0usize;
            for j in 0..=i {
                let len =
                    i32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                if j < i {
                    pos += len;
                }
            }
            let msg = MessageDecoder::decode(&bytes[pos..pos + 200]).unwrap();
            assert_eq!(msg.queue_offset, *off);
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rolls_over_to_second_file() {
        let (cl, dir) = commit_log("rollover");
        // 1KB 文件、每条 ~145 字节 → 7 条必然写满第一个文件并滚动。
        // Java 语义:putMessage 内部遇 EndOfFile 自动滚动,调用方总是拿到 Ok,
        // 因此这里用固定条数而非"直到非 Ok"终止。
        let mut offsets = Vec::new();
        for i in 0..7 {
            let mut m = inner_msg("T", 0, &[0u8; 64]);
            let r = cl.put_message(&mut m);
            assert_eq!(r.status, PutMessageStatus::Ok, "第 {} 条写入失败", i);
            offsets.push(r.wrote_offset);
        }
        assert!(
            offsets.iter().any(|&o| o >= 1024),
            "必须有消息落在第二个文件, offsets={:?}",
            offsets
        );
        assert!(cl.mapped_file_queue.get_files().len() >= 2);
        // 第二个文件中的消息必须可整条读回
        let second = cl.get_message(offsets[6]).expect("跨文件消息丢失");
        assert_eq!(second.message.body.len(), 64);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: 失败路径不消耗 topicQueueTable 编号 → queueOffset 无空洞。
    /// 旧版在尺寸检查前自增，被拒消息会留下编号空洞 → ConsumeQueue 索引错位。
    #[test]
    fn rejected_message_does_not_consume_queue_offset() {
        // 单独建仓：max_message_size 压小到 512 → 2KB 消息触发 Java encode
        // 校验分支（msgLen > maxMessageSize → MESSAGE_ILLEGAL）
        let mut config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            ..Default::default()
        };
        config.max_message_size = 512;
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_no_consume");
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        let cl = CommitLog::new(config);

        // (a) 超限消息被拒
        let mut too_big = inner_msg("T", 0, &[0u8; 2048]);
        let r = cl.put_message(&mut too_big);
        assert_eq!(
            r.status,
            PutMessageStatus::MessageIllegal,
            "超过 maxMessageSize 的消息须按 Java encode 校验拒绝"
        );
        // (b) 后续正常消息必须拿到 queueOffset=0，而不是 1
        let mut m = inner_msg("T", 0, b"ok");
        let r2 = cl.put_message(&mut m);
        assert_eq!(r2.status, PutMessageStatus::Ok);
        assert_eq!(m.message_ext.queue_offset, 0, "被拒消息不得消耗编号");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: propertiesLength > Short.MAX_VALUE → PROPERTIES_SIZE_EXCEEDED
    /// （CommitLog.encode 原文第一个校验）
    #[test]
    fn properties_over_short_max_rejected() {
        let (cl, dir) = commit_log("props_limit");
        // 属性串以 32KB 填充 → bytes_props 超 32767 字节
        let mut m = inner_msg("T", 0, b"x");
        m.message_ext
            .message
            .properties
            .insert("k".to_string(), "v".repeat(33000));
        m.bytes_props = crate::common::message::encode_properties(
            &m.message_ext.message.properties,
        );
        let r = cl.put_message(&mut m);
        assert_eq!(r.status, PutMessageStatus::PropertiesSizeExceeded);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: topic UTF-8 字节数须 <= 255（1 字节 topicLen 装不下 →
    /// encode 侧拒绝；Java 在 TopicValidator/长度截断处保证）
    #[test]
    fn topic_over_255_bytes_rejected() {
        let (cl, dir) = commit_log("topic_limit");
        let long_topic = "t".repeat(256);
        let mut m = inner_msg(&long_topic, 0, b"x");
        let r = cl.put_message(&mut m);
        assert_eq!(r.status, PutMessageStatus::MessageIllegal);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: `calMsgLength`（CommitLog.java:415-437）—— V4 下
    /// `84 + 4 + body + 1 + topic + 2 + props`；V6 两端各 +12。
    #[test]
    fn cal_msg_length_matches_java_formula() {
        use crate::common::message::message_sys_flag;
        // V4：与 encode 产出字节数一致
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let ext = MessageExt::new("T", b"abc".to_vec(), host);
        let inner = MessageExtBrokerInner::from_ext(ext);
        let encoded = MessageDecoder::encode(&inner);
        let props_len = inner.bytes_props.len();
        assert_eq!(
            cal_msg_length(inner.message_ext.sys_flag, 3, 1, props_len),
            encoded.len(),
            "calMsgLength 必须等于 encode 字节数"
        );
        // V6：bornHost/storeHost 各 8→20（+24）
        let v6 = message_sys_flag::BORNHOST_V6_FLAG
            | message_sys_flag::STOREHOSTADDRESS_V6_FLAG;
        assert_eq!(
            cal_msg_length(v6, 3, 1, props_len),
            encoded.len() + 24
        );
    }

    /// Java: `checkMessageAndReturnSize` 277-284 行 —— BLANK_MAGIC →
    /// `(0, true)` 文件正常结束；未知魔数 → `(-1, false)`。
    #[test]
    fn check_blank_magic_is_clean_file_end() {
        use crate::common::message::{BLANK_MAGIC_CODE, MESSAGE_MAGIC_CODE};
        let mut blank = Vec::new();
        blank.extend_from_slice(&14i32.to_be_bytes());
        blank.extend_from_slice(&BLANK_MAGIC_CODE.to_be_bytes());
        assert_eq!(check_message_and_return_size(&blank), (0, true));
        // 未知魔数 → 失败
        let mut bad = Vec::new();
        bad.extend_from_slice(&100i32.to_be_bytes());
        bad.extend_from_slice(&0x12345678i32.to_be_bytes());
        bad.extend_from_slice(&vec![0u8; 92]);
        assert_eq!(check_message_and_return_size(&bad).1, false);
        // 长度不足 8 字节 → 失败
        assert_eq!(check_message_and_return_size(&[0u8; 4]).1, false);
        let _ = MESSAGE_MAGIC_CODE;
    }

    /// Java: 382-393 行 —— `totalSize != calMsgLength` → `(totalSize, false)`。
    #[test]
    fn check_total_size_mismatch_fails() {
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let ext = MessageExt::new("T", b"abc".to_vec(), host);
        let inner = MessageExtBrokerInner::from_ext(ext);
        let mut encoded = MessageDecoder::encode(&inner);
        assert_eq!(
            check_message_and_return_size(&encoded),
            (encoded.len() as i64, true)
        );
        // 篡改 TOTALSIZE（声明长于实际内容：尾部补 16 零字节后声明 total = 真长 + 5）。
        // 注：声明短于实际（-1 方向）按 Java 走 BufferUnderflow → (-1, false)，
        // 与本实现 `adv` 越界分支一致；此处测声明长于复算长度的 (total, false)
        // （Java 382-393 行 `totalSize != calMsgLength`）。
        encoded.extend_from_slice(&[0u8; 16]);
        let true_len = encoded.len() - 16;
        let declared = (true_len + 5) as i32;
        encoded[0..4].copy_from_slice(&declared.to_be_bytes());
        let (size, ok) = check_message_and_return_size(&encoded);
        assert!(!ok, "totalSize != calMsgLength 必须失败");
        assert_eq!(size, declared as i64);
    }

    /// Java: recoverNormally 214-226 行 —— 末文件 BLANK 视为正常结束，
    /// 恢复后数据完整且游标正确（而非按坏条截断）。
    #[test]
    fn recover_crosses_blank_into_next_file() {
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_recover_blank");
        let _ = std::fs::remove_dir_all(&dir);
        let mk = || {
            let mut config = MessageStoreConfig {
                mapped_file_size_commit_log: 1024,
                ..Default::default()
            };
            config.store_path_root_dir = dir.clone();
            CommitLog::new(config)
        };
        let cl = mk();
        cl.load().unwrap();
        // 1KB 文件、每条 ~145 字节 → 写满滚动，file1 尾为 8 字节 BLANK 记录
        let mut offsets = Vec::new();
        for _ in 0..7 {
            let mut m = inner_msg("T", 0, &[0u8; 64]);
            let r = cl.put_message(&mut m);
            assert_eq!(r.status, PutMessageStatus::Ok);
            offsets.push(r.wrote_offset);
        }
        assert!(
            offsets.iter().any(|&o| o >= 1024),
            "必须滚动到第二文件，offsets={:?}",
            offsets
        );
        let max_before = cl.get_max_offset();
        drop(cl); // 模拟崩溃（put_message 内已逐条 flush，盘上数据完整）
        let cl2 = mk();
        cl2.load().unwrap();
        assert_eq!(
            cl2.get_max_offset(),
            max_before,
            "BLANK 后的第二文件数据必须保留"
        );
        let second_first = *offsets.iter().find(|&&o| o >= 1024).unwrap();
        let ext = cl2.get_message(second_first).expect("跨文件消息丢失");
        assert_eq!(ext.message.body.len(), 64);
        let ext0 = cl2.get_message(0).expect("首条丢失");
        assert_eq!(ext0.message.body.len(), 64);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// recover 遇坏条截断：合法消息后的垃圾残留必须被截掉，
    /// 游标回到最后一条合法消息尾。
    #[test]
    fn recover_truncates_trailing_garbage() {        let dir = std::env::temp_dir().join("arookieofc_mq_cl_recover_gc");
        let _ = std::fs::remove_dir_all(&dir);
        let mk = || {
            let mut config = MessageStoreConfig {
                mapped_file_size_commit_log: 1024,
                ..Default::default()
            };
            config.store_path_root_dir = dir.clone();
            CommitLog::new(config)
        };
        let cl = mk();
        cl.load().unwrap();
        for i in 0..3 {
            let mut m = inner_msg("T", 0, format!("m{}", i).as_bytes());
            assert_eq!(cl.put_message(&mut m).status, PutMessageStatus::Ok);
        }
        let max_before = cl.get_max_offset();
        // 模拟崩溃残留：合法消息后追加魔数非法的垃圾
        {
            let files = cl.get_mapped_files();
            assert!(files[0].append(b"garbage-trailing-bytes"));
        }
        drop(cl);
        let cl2 = mk();
        cl2.load().unwrap();
        assert_eq!(cl2.get_max_offset(), max_before, "垃圾残留必须被截断");
        let ext0 = cl2.get_message(0).expect("合法首条必须保留");
        assert_eq!(ext0.message.body, b"m0");
        let _ = std::fs::remove_dir_all(dir);
    }

    // ================= flush/HA 旋钮与等待路径 =================

    /// Java: MessageStoreConfig.java 各 flush/HA 默认值（行号见字段注释）。
    #[test]
    fn config_defaults_match_java_message_store_config() {
        let c = MessageStoreConfig::default();
        assert_eq!(c.flush_disk_type, FlushDiskType::AsyncFlush);
        assert_eq!(c.sync_flush_timeout, 5000);
        assert_eq!(c.broker_role, BrokerRole::AsyncMaster);
        assert_eq!(c.ha_listen_port, 10912);
        assert_eq!(c.ha_send_heartbeat_interval, 5000);
        assert_eq!(c.ha_housekeeping_interval, 20000);
        assert_eq!(c.ha_transfer_batch_size, 1024 * 32);
        assert_eq!(c.ha_master_address, None);
        assert_eq!(c.ha_slave_fallbehind_max, 1024 * 1024 * 256);
        assert_eq!(c.flush_interval_commit_log, 500);
        assert_eq!(c.commit_interval_commit_log, 200);
        assert_eq!(c.flush_commit_log_least_pages, 4);
        assert_eq!(c.commit_commit_log_least_pages, 4);
        assert!(c.flush_commit_log_timed);
        assert_eq!(c.flush_commit_log_thorough_interval, 10000);
        assert_eq!(c.commit_commit_log_thorough_interval, 200);
        assert_eq!(c.flush_interval_consume_queue, 1000);
        assert_eq!(c.flush_consume_queue_least_pages, 2);
        assert!(!c.offset_check_in_slave);
    }

    /// Java: GroupCommit doCommit 超时 → FLUSH_DISK_TIMEOUT（CommitLog.java:1207）：
    /// 请求位点永不被刷盘覆盖（flushed_where 恒 0），100ms 到期。
    #[test]
    fn group_commit_times_out_to_flush_disk_timeout() {
        let svc = GroupCommitService::new();
        let flushed = AtomicI64::new(0);
        let req = GroupCommitRequest::new(4096, 100);
        svc.put_request(req.clone());
        assert_eq!(svc.pending_count(), 1);
        // process：flushed(0) < next(4096)，flush 回调空转 → 仍不足 → 超时态。
        svc.process(&flushed, &mut || {});
        assert_eq!(svc.pending_count(), 0);
        assert_eq!(
            req.wait_for_wakeup(PutMessageStatus::FlushDiskTimeout),
            PutMessageStatus::FlushDiskTimeout
        );
    }

    /// GroupCommit 唤醒侧：flushed_where 已覆盖 next → PUT_OK（Java:1207 flushOK 分支）。
    #[test]
    fn group_commit_ok_when_flushed() {
        let svc = GroupCommitService::new();
        let flushed = AtomicI64::new(8192);
        let req = GroupCommitRequest::new(4096, 5000);
        svc.put_request(req.clone());
        svc.process(&flushed, &mut || {});
        assert_eq!(
            req.wait_for_wakeup(PutMessageStatus::FlushDiskTimeout),
            PutMessageStatus::Ok
        );
    }

    /// 空队列 process 仍 flush(0) 一次（Java:1216-1220）。
    #[test]
    fn group_commit_empty_queue_still_flushes_once() {
        let svc = GroupCommitService::new();
        let flushed = AtomicI64::new(0);
        let mut calls = 0;
        svc.process(&flushed, &mut || {
            calls += 1;
        });
        assert_eq!(calls, 1);
    }

    /// 非 SYNC_MASTER → submit_replica_request 恒 PUT_OK（Java:874）。
    #[test]
    fn replica_not_master_returns_ok() {
        let (cl, dir) = commit_log("replica_async");
        assert_eq!(
            cl.submit_replica_request(1 << 40, true),
            PutMessageStatus::Ok
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SYNC_MASTER + 无 slave ack → SLAVE_NOT_AVAILABLE（Java:885）。
    #[test]
    fn replica_sync_master_without_slave() {
        // fallbehind 压至 10 字节：next=100 > ack(0)+10 → isSlaveOK 不过，
        // 直接 SLAVE_NOT_AVAILABLE（不等超时）。
        let mut config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            ..Default::default()
        };
        config.broker_role = BrokerRole::SyncMaster;
        config.ha_slave_fallbehind_max = 10;
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_replica_noslave");
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        let cl = CommitLog::new(config);
        assert_eq!(
            cl.submit_replica_request(100, true),
            PutMessageStatus::SlaveNotAvailable
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SYNC_MASTER + slave 已确认 → PUT_OK（Java doWaitTransfer 唤醒侧）。
    #[test]
    fn replica_sync_master_with_slave_ack() {
        let mut config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            ..Default::default()
        };
        config.broker_role = BrokerRole::SyncMaster;
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_replica_ok");
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        let cl = CommitLog::new(config);
        cl.slave_ack_tracker().report_slave_ack(1 << 30);
        assert_eq!(cl.submit_replica_request(1024, true), PutMessageStatus::Ok);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SYNC_MASTER + isSlaveOK 过但 ack 永不推进 → FLUSH_SLAVE_TIMEOUT。
    /// （Java doWaitTransfer 超时分支；syncFlushTimeout 压至 100ms，deadline
    /// 内必到期 —— 不依赖紧凑时序，只依赖"到期仍不足"。）
    #[test]
    fn replica_sync_master_timeout() {
        let mut config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            ..Default::default()
        };
        config.broker_role = BrokerRole::SyncMaster;
        config.sync_flush_timeout = 100;
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_replica_to");
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        let cl = CommitLog::new(config);
        // ack=0 + fallbehind 默认 256MB > next=1024 → isSlaveOK 过，等待 100ms 到期。
        assert_eq!(
            cl.submit_replica_request(1024, true),
            PutMessageStatus::FlushSlaveTimeout
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SYNC_MASTER 端到端：put_message 无 slave → SLAVE_NOT_AVAILABLE（Java:885）。
    #[test]
    fn put_message_sync_master_no_slave_maps_status() {
        let mut config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            ..Default::default()
        };
        config.broker_role = BrokerRole::SyncMaster;
        // fallbehind 压至 10 字节：首条消息尾（>100 字节）恒越过 → 直接
        // SLAVE_NOT_AVAILABLE（不等 syncFlushTimeout 超时）。
        config.ha_slave_fallbehind_max = 10;
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_put_slave");
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        let cl = CommitLog::new(config);
        let mut m = inner_msg("T", 0, b"x");
        let r = cl.put_message(&mut m);
        assert_eq!(r.status, PutMessageStatus::SlaveNotAvailable);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SYNC_FLUSH 端到端：put_message 等待成功 → PUT_OK（内联 flush 已覆盖位点）。
    #[test]
    fn put_message_sync_flush_ok() {
        let mut config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            ..Default::default()
        };
        config.flush_disk_type = FlushDiskType::SyncFlush;
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_put_sync");
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        let cl = CommitLog::new(config);
        let mut m = inner_msg("T", 0, b"x");
        let r = cl.put_message(&mut m);
        assert_eq!(r.status, PutMessageStatus::Ok);
        assert!(cl.flushed_where() >= r.wrote_offset);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: `CommitLog#submitFlushRequest`（CommitLog.java:848-871）SYNC_FLUSH
    /// 可达性：SYNC_FLUSH + wait 时走 GroupCommit 同步等待，而非恒返 Ok ——
    /// `flush` 空转且位点未覆盖 → FLUSH_DISK_TIMEOUT（Java 1207）；
    /// `!wait` 即返 Ok（Java 857-859）；ASYNC 配置恒 Ok（Java 唤醒后台
    /// `FlushRealTimeService`，此处内联刷盘已持久化）。
    /// 单进程 SYNC_FLUSH 成功路径由 `put_message_sync_flush_ok` 覆盖
    /// （内联 flush 后 GroupCommit 确认同步返回）。
    #[test]
    fn sync_flush_submit_reaches_group_commit_wait() {
        let mut config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            ..Default::default()
        };
        config.flush_disk_type = FlushDiskType::SyncFlush;
        config.sync_flush_timeout = 100;
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_sync_reach");
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        let cl = CommitLog::new(config);
        // flushed_where=0 且 flush 回调空转：next=1MB 永不被覆盖 → 同步等待到期。
        let mut no_flush = || {};
        assert_eq!(
            cl.submit_flush_request(1024 * 1024, true, &mut no_flush),
            PutMessageStatus::FlushDiskTimeout,
            "SYNC_FLUSH + wait 必须走 GroupCommit 等待并超时，而非恒返 Ok"
        );
        assert_eq!(
            cl.submit_flush_request(1024 * 1024, false, &mut no_flush),
            PutMessageStatus::Ok
        );
        let _ = std::fs::remove_dir_all(dir);
        // ASYNC 配置：同条件下恒 Ok（不进 GroupCommit 等待）。
        let (acl, adir) = commit_log("sync_reach_async");
        assert_eq!(
            acl.submit_flush_request(1024 * 1024, true, &mut no_flush),
            PutMessageStatus::Ok
        );
        let _ = std::fs::remove_dir_all(adir);
    }

    /// AsyncFlushService 单步：least_pages 门限拦截 vs thorough 到期全刷
    ///（Java FlushRealTimeService 1066-1080：thorough 到期 leastPages=0）。
    #[test]
    fn async_flush_step_least_pages_and_thorough() {
        use crate::store::mapped_file::MappedFile;
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_asyncflush");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mf = Arc::new(
            MappedFile::create(dir.join(format!("{:020}", 0)), 4096).unwrap(),
        );
        assert!(mf.append(&[7u8; 100])); // 100 字节 < 1 页
        let files = vec![mf];
        let svc = AsyncFlushService::new(500, 4, 10_000, true);
        // 门限 4 页：100 字节不足 1 页 → 0。
        assert_eq!(svc.step(&files, 1000), 0);
        // thorough 到期（now - 0 >= 10000）→ least=0 全刷 → 100。
        assert_eq!(svc.step(&files, 20_000), 100);
        let _ = std::fs::remove_dir_all(dir);
    }
}
