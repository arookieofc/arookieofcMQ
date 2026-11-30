//! CommitLog —— 1:1 对齐 `org.apache.rocketmq.store.CommitLog`
//!
//! RocketMQ 的核心设计：**所有 Topic 的消息都顺序追加到同一个 CommitLog**，
//! 再由 ReputMessageService 异步分发到各 Topic 的 ConsumeQueue 索引。
//! 这保证磁盘 100% 顺序写 —— 这是 RocketMQ 高吞吐的根基。

use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering},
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
    /// Java: `checkCRCOnRecover = true`（MessageStoreConfig.java:93）——
    /// `recoverNormally/recoverAbnormally` 调 `checkMessageAndReturnSize` 时
    /// 是否校验 bodyCRC（CommitLog.java:192/450 传参）。
    pub check_crc_on_recover: bool,
    /// Java: `messageIndexEnable = true`（MessageStoreConfig.java:116）——
    /// `CommitLogDispatcherBuildIndex#dispatch` 是否 feeding IndexService。
    pub message_index_enable: bool,
    /// Java: `messageIndexSafe = false`（MessageStoreConfig.java:121）——
    /// `isMappedFileMatchedRecover` 的时间戳比较水位选择。
    pub message_index_safe: bool,
    /// Java: `osPageCacheBusyTimeOutMills = 1000`（MessageStoreConfig.java:143）——
    /// `DefaultMessageStore#isOSPageCacheBusy` 的忙阈值。
    pub os_page_cache_busy_timeout_mills: i64,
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
            check_crc_on_recover: true,
            message_index_enable: true,
            message_index_safe: false,
            os_page_cache_busy_timeout_mills: 1000,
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
    /// Java: `AppendMessageResult#wroteBytes` —— 落盘字节数。
    pub wrote_bytes: i32,
    /// Java: `AppendMessageResult#storeTimestamp` —— in-lock 刷新的存储时间戳。
    pub store_timestamp: i64,
    /// Java: `AppendMessageResult#msgId` —— `storeHost + wroteOffset` 的 hex
    ///（`DefaultAppendMessageCallback#doAppend` 的 `msgIdSupplier`，
    ///CommitLog.java:1286-1294；批量为逗号拼接，CommitLog.java:1440-1455）。
    pub msg_id: String,
    /// Java: `AppendMessageResult#pagecacheRT` —— doAppend 内落盘耗时。
    pub pagecache_rt: i64,
    /// Java: `AppendMessageResult#msgNum`（单条恒 1；批量为条数）。
    pub msg_num: i32,
}

impl PutMessageResult {
    /// Java: `new PutMessageResult(status, null)` —— 失败路径（无 append 结果）。
    pub fn failed(status: PutMessageStatus) -> Self {
        Self {
            status,
            wrote_offset: -1,
            queue_offset: -1,
            wrote_bytes: 0,
            store_timestamp: 0,
            msg_id: String::new(),
            pagecache_rt: 0,
            msg_num: 0,
        }
    }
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
    /// Java: `HAService#connectionCount` (HAService.java:80-85 `isSlaveOK`
    /// 首判 `connectionCount.get() > 0`) —— 同一 `Arc` 共享给 `HaService`
    /// 后，连接数由此字段镜像，`is_slave_ok` 双条件与 Java 一致。
    connections: AtomicI32,
}

impl SlaveAckTracker {
    pub fn new() -> Self {
        Self {
            ack: AtomicI64::new(0),
            mu: Mutex::new(()),
            changed: Condvar::new(),
            connections: AtomicI32::new(0),
        }
    }

    /// Java: `HAService#connectionCount` 写侧（accept/housekeeping 同步）。
    pub fn set_connection_count(&self, n: i32) {
        self.connections.store(n.max(0), Ordering::SeqCst);
    }

    /// Java: `HAService#getConnectionCount` 读数侧。
    pub fn connection_count(&self) -> i32 {
        self.connections.load(Ordering::SeqCst)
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

    /// Java: `HAService#isSlaveOK(masterPutWhere)` (HAService.java:80-85) ——
    /// `connectionCount.get() > 0 && masterPutWhere - push2SlaveMaxOffset < fallbehind`.
    /// 等价形 `ack + fallbehind > next` 且连接数 > 0；零连接恒 false
    /// （SYNC_MASTER 无 slave 时 `submitReplicaRequest` 走 SLAVE_NOT_AVAILABLE）。
    pub fn is_slave_ok(&self, next_offset: i64, fallbehind_max: i64) -> bool {
        self.connection_count() > 0 && self.slave_ack() + fallbehind_max > next_offset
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
///   （Java 409-412 行 catch）/ `totalSize != calMsgLength`（Java 382-393 行）/
///   CRC 校验失败（`checkCRC && readBody && bodyLen > 0` 时，Java 333-339 行）；
/// - `(totalSize, true)` —— 合法整条。
///
/// Java 有两个重载：`checkMessageAndReturnSize(byteBuffer, checkCRC)` 调
/// `checkMessageAndReturnSize(byteBuffer, checkCRC, true)`（CommitLog.java:266-268）——
/// `readBody=false` 时跳过 body（`position += bodyLen`，Java 335-336 行）且不校验 CRC。
/// recover 两处调用点（`recoverNormally` Java:205、`recoverAbnormally` Java:464）
/// 均传 `MessageStoreConfig#isCheckCRCOnRecover`（默认 true，MessageStoreConfig.java:93）。
/// 回填 tagsCode/延迟投递时间戳进 DispatchRequest 由调用方（dispatch 侧）按既有逻辑处理。
pub fn check_message_and_return_size(raw: &[u8]) -> (i64, bool) {
    check_message_and_return_size_with_flags(raw, false, true)
}

/// Java: `CommitLog#checkMessageAndReturnSize(byteBuffer, checkCRC, readBody)`
/// （CommitLog.java:270-413）全参形态。
pub fn check_message_and_return_size_with_flags(
    raw: &[u8],
    check_crc: bool,
    read_body: bool,
) -> (i64, bool) {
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
    // Java 289 行：BODYCRC（`readBody && checkCRC` 时与复算值比对，Java 333-339 行）
    let body_crc = match be_i32(raw, pos) {
        Some(v) => v,
        None => return (-1, false),
    };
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
    // Java 331-341 行：`readBody` 为 false 时 `position += bodyLen` 跳过
    // （不校验 CRC）；为 true 且 `checkCRC` 时比对 bodyCRC，不等 → (totalSize, false)。
    if read_body && check_crc && body_len_raw > 0 {
        if adv(pos, total, body_len).is_none() {
            return (-1, false);
        }
        let current = crate::common::message::crc32(&raw[pos..pos + body_len]);
        if current != body_crc {
            return (total_size as i64, false);
        }
    }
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
// MessageExtBatch —— 对齐 common org.apache.rocketmq.common.message.MessageExtBatch
// ---------------------------------------------------------------------------
// Java: `MessageExtBatch`（common `MessageExtBatch.java`：extends `MessageExt`，
// `body` 为各子消息编码的拼接、`wrap()` 切出视图）+ `asyncPutMessages`
//（CommitLog.java:735-846）的批量落盘。
//
// std-only 形态：子消息体以 `Vec<Vec<u8>>` 显式持有（替代 Java 对 body
// 缓冲的二次切分），其余头字段即 `MessageExtBatch` 的共享头
//（topic/queueId/sysFlag/bornHost/storeHost/属性）。
// Java 约束同抄（CommitLog.java:741-750）：
// - `tranType != TRANSACTION_NOT_TYPE` → MESSAGE_ILLEGAL；
// - `delayTimeLevel > 0` → MESSAGE_ILLEGAL（延迟与批量互斥）。
// 落盘为单条拼接写（Java: `appendMessages` 一次 `byteBuffer.put`，
// CommitLog.java:1478-1481），`logicsOffset = beginQueueOffset`、
// `msgNum = 条数`、`msgId` 为逗号拼接（CommitLog.java:1440-1455）。
// 单条超 `maxMessageSize` → MESSAGE_ILLEGAL（Java 1462-1468，
// `MESSAGE_SIZE_EXCEEDED → MESSAGE_ILLEGAL`，CommitLog.java:818-823）。
#[derive(Debug, Clone)]
pub struct MessageExtBatch {
    pub topic: String,
    pub queue_id: i32,
    pub flag: i32,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub born_host: std::net::SocketAddrV4,
    pub store_host: std::net::SocketAddrV4,
    pub born_host_v6: Option<std::net::SocketAddrV6>,
    pub store_host_v6: Option<std::net::SocketAddrV6>,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
    pub delay_time_level: i32,
    pub wait_store_msg_ok: bool,
    /// 各子消息体（Java: `wrap()` 视图切出的子消息）。
    pub bodies: Vec<Vec<u8>>,
    /// 逐条 FLAG（Java `MessageExtEncoder#encode(batch)` 1608-1609 行自客户端
    /// 批体逐条读出、1648-1649 行逐条写盘；与批量共享头 `flag` 不同）——
    /// `Some` 且长度与 `bodies` 一致时逐条取用，否则回落共享头 `flag`
    ///（无内层 flag 槽旧形态的兼容）。
    pub item_flags: Option<Vec<i32>>,
    /// 逐条属性（Java 1615-1618 行逐条读出、1679-1681 行先于批属性写盘）——
    /// `Some` 且长度与 `bodies` 一致时与批共享属性合并（逐条在先、批属性在后，
    /// Java 1678-1684 行字节顺序；同名键批属性覆盖），否则仅批属性。
    pub item_properties: Option<Vec<std::collections::HashMap<String, String>>>,
    /// 批共享属性（Java: 批 encode 时 `messageProperties2String` 一次编码，
    /// 拼接到各子消息，CommitLog.java:1608-1611）。
    pub properties: std::collections::HashMap<String, String>,
    pub store_timestamp: i64,
}

// ---------------------------------------------------------------------------
// CommitLog
// ---------------------------------------------------------------------------

/// RAII 守卫：`put_message/put_messages` 进入写临界区时置
/// `begin_time_in_lock = now`，成功路径在持锁耗时结算后显式 drop
///（对齐 Java `beginTimeInLock = 0` 置零点：`putMessage` 693-694 行、
/// `putMessages` 810-811 行，均在锁内、flush/replica 等待之前；
/// 守卫析构在 fn 尾，成功路径若不清零会把 flush 等待计入
/// `isOSPageCacheBusy`），其余早退 return/panic 路径仍由 Drop 兜底清零
///（对齐 Java 各早退分支的置零：661/676/683/686/689 与 780/795/802/806 行）。
/// `DefaultMessageStore#is_os_page_cache_busy` 读数侧。
struct BeginTimeGuard<'a> {
    log: &'a CommitLog,
}

impl Drop for BeginTimeGuard<'_> {
    fn drop(&mut self) {
        self.log
            .begin_time_in_lock
            .store(0, Ordering::SeqCst);
    }
}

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
    /// Java: `CommitLog#beginTimeInLock`（CommitLog.java:121/1178）——
    /// `putMessage` 持锁（此处为写临界区）开始时刻，供
    /// `DefaultMessageStore#isOSPageCacheBusy` 计算持锁时长
    /// （`diff = now - beginTimeInLock`，DefaultMessageStore.java:501-507）。
    /// 非临界区恒 0。
    begin_time_in_lock: AtomicI64,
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
            begin_time_in_lock: AtomicI64::new(0),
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
        // 默认按正常退出恢复（`lastExitOK = true`）；异常路径由
        // `DefaultMessageStore#load` 按 abort 文件选 `load_with_last_exit_ok`。
        // Java: `DefaultMessageStore#load` 189 行 + `recover` 1401-1408 行。
        self.load_with_last_exit_ok(true)
    }

    /// Java: `DefaultMessageStore#load`（189-204 行）→ `recover(lastExitOK)`
    ///（1401-1408 行）：`lastExitOK` 时 `recoverNormally`（191-252 行），
    /// 否则 `recoverAbnormally`（440-534 行，首启回退 `index = 0`）。
    /// `lastExitOK` 由调用方按 abort 文件存在性判定
    /// （`!isTempFileExist()`，DefaultMessageStore.java:189/1358-1362）。
    pub fn load_with_last_exit_ok(&self, last_exit_ok: bool) -> std::io::Result<usize> {
        let count = self.mapped_file_queue.load()?;
        if last_exit_ok {
            self.recover();
        } else {
            self.recover_abnormally();
        }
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
    /// 返回恢复后的全局有效位点（Java 的 `processOffset`，供
    /// `DefaultMessageStore#truncateDirtyLogicFiles` 判定 CQ 截断用）。
    /// CRC 开关取 `MessageStoreConfig#check_crc_on_recover`
    ///（Java: `recoverNormally` 192 行 `isCheckCRCOnRecover`）。
    fn recover(&self) -> i64 {
        let files = self.mapped_file_queue.get_files();
        if files.is_empty() {
            // Java 245-251 行：commitlog 被删 → destroyLogics（DefaultMessageStore 侧职责）
            return 0;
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
                // Java 205/278-284 行：魔数分支 + 长度复算（CRC 开关随 recover 配置）
                let (size, ok) = check_message_and_return_size_with_flags(
                    &raw,
                    self.config.check_crc_on_recover,
                    true,
                );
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
        self.truncate_and_restore(valid_global)
    }

    /// recover 公共尾段：`truncateDirtyFiles(processOffset)` + 末文件游标恢复，
    /// 返回 `processOffset`。`recoverNormally`（Java 231-236 行）与
    /// `recoverAbnormally`（Java 512-517 行）同款。
    fn truncate_and_restore(&self, valid_global: i64) -> i64 {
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
        valid_global
    }

    /// Java: CommitLog#recoverAbnormally（CommitLog.java:440-534，已废弃但仍是
    /// 异常退出的恢复路径）——从首个时间戳匹配的文件（`isMappedFileMatchedRecover`，
    /// CommitLog.java:537-570）起逐条 `checkMessageAndReturnSize(checkCRCOnRecover)`：
    /// 合法条目经 `doDispatch` 重建 ConsumeQueue（Java 474-490 行），BLANK 切文件，
    /// 非法即截断；尾段同 `recoverNormally`（`truncateDirtyFiles` + CQ 脏截断）。
    ///
    /// std-only 映射：
    /// - 起扫文件：Java 按 `StoreCheckpoint` 时间戳水位二分（`messageIndexEnable &&
    ///   messageIndexSafe` 时按 `minTimestampIndex`，否则按 `minTimestamp`）；
    ///   本移植 checkpoint 为内存态（无落盘水位），恒从第 0 个文件起扫
    ///   （`index < 0 → index = 0` 的 Java 回退分支，CommitLog.java:461-464）。
    /// - `doDispatch`：Java 同步重建 CQ；此处重建 `topicQueueTable`
    ///   （`queueOffset + 1` 水位），CQ 文件本身由重启后的 `dispatch_commit_log`
    ///   全量重扫幂等重建（`reputFromOffset` 从 0 起，见 DMS 注释）。
    /// - CQ 脏截断：返回 `processOffset`，由调用方
    ///   `DefaultMessageStore#truncate_dirty_logic_files` 执行
    ///   （Java 519-523 行 `maxPhyOffsetOfConsumeQueue >= processOffset` 分支）。
    /// CRC 开关取 `MessageStoreConfig#check_crc_on_recover`（Java 450 行）。
    pub fn recover_abnormally(&self) -> i64 {
        let files = self.mapped_file_queue.get_files();
        if files.is_empty() {
            // Java 526-532 行：commitlog 被删 → destroyLogics（DMS 侧职责）
            return 0;
        }
        let check_crc = self.config.check_crc_on_recover;
        let mut index = 0usize;
        let mut valid_global: i64 = files[0].file_from_offset;
        let mut table = std::collections::HashMap::<String, Vec<i64>>::new();
        'files: while index < files.len() {
            let f = &files[index];
            let mut pos = 0usize;
            loop {
                let len_bytes = match f.read_bytes(pos, 4) {
                    Ok(b) => b,
                    Err(_) => break,
                };
                let len = i32::from_be_bytes(len_bytes[0..4].try_into().unwrap());
                if len <= 0 || pos + len as usize > f.file_size() {
                    break; // 空洞或半条消息 → 崩溃残留
                }
                let raw = match f.read_bytes(pos, len as usize) {
                    Ok(b) => b,
                    Err(_) => break,
                };
                let (size, ok) =
                    check_message_and_return_size_with_flags(&raw, check_crc, true);
                if ok && size > 0 {
                    // Java 474-490 行：doDispatch（duplication 关时无条件）。
                    // 此处重建 topicQueueTable 水位（CQ 文件由 dispatch 重扫重建）。
                    if let Some(msg) = crate::common::message::MessageDecoder::decode(&raw)
                    {
                        let offsets = table
                            .entry(msg.topic.clone())
                            .or_default();
                        while offsets.len() <= msg.queue_id as usize {
                            offsets.push(0);
                        }
                        let slot = &mut offsets[msg.queue_id as usize];
                        // Java doAppend 语义：NOT/COMMIT 才进消费队列；
                        // PREPARED/ROLLBACK 不推进（与 put_message 配对）。
                        let tran = crate::common::message::message_sys_flag::get_transaction_value(
                            msg.sys_flag,
                        );
                        if tran
                            == crate::common::message::message_sys_flag::TRANSACTION_NOT_TYPE
                            || tran
                                == crate::common::message::message_sys_flag::TRANSACTION_COMMIT_TYPE
                        {
                            *slot = (*slot).max(msg.queue_offset + 1);
                        }
                    }
                    pos += size as usize;
                } else if ok && size == 0 {
                    // BLANK_MAGIC：文件正常写满结束 → 切下一文件（不计入 truncate）
                    valid_global = f.file_from_offset + pos as i64;
                    index += 1;
                    if index >= files.len() {
                        break 'files;
                    }
                    continue 'files;
                } else {
                    break;
                }
            }
            valid_global = f.file_from_offset + pos as i64;
            break;
        }
        *self.topic_queue_table.lock().unwrap() = table;
        self.truncate_and_restore(valid_global)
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

    /// Java: `CommitLog#getBeginTimeInLock`（CommitLog.java:121x）——
    /// 写临界区开始时刻（毫秒）；非临界区为 0。
    /// `DefaultMessageStore#isOSPageCacheBusy` 读数侧。
    pub fn begin_time_in_lock(&self) -> i64 {
        self.begin_time_in_lock.load(Ordering::SeqCst)
    }

    /// Java: `CommitLog#lockTimeMills`（`CommitLog.java:985-997` 行）——
    /// `beginTimeInLock == 0 → 0`（非临界区）；`diff = now - begin < 0 → 0`；
    /// 否则 `diff`。28 getBrokerRuntimeInfo 的 `pageCacheLockTimeMills`
    /// 取数侧（`DefaultMessageStore#lockTimeMills` 转发面）。
    pub fn lock_time_mills(&self) -> i64 {
        let begin = self.begin_time_in_lock.load(Ordering::SeqCst);
        if begin == 0 {
            return 0;
        }
        let diff = crate::common::message::now_millis() - begin;
        if diff < 0 {
            return 0;
        }
        diff
    }

    /// 测试钩子：置写临界区开始时刻（`is_os_page_cache_busy` 忙路径测试用；
    /// Java 无对应入口，std-only 测试支架；生产路径仅由写临界区置位/清零）。
    #[cfg(test)]
    pub fn set_begin_time_for_test(&self, t: i64) {
        self.begin_time_in_lock.store(t, Ordering::SeqCst);
    }

    /// Java: CommitLog#putMessage(MessageExtBrokerInner)
    pub fn put_message(&self, inner: &mut MessageExtBrokerInner) -> PutMessageResult {
        // Java: put 主路径走 `CommitLog$MessageExtEncoder#encode`
        //（CommitLog.java:1528 行 `calMsgLength` 现算 msgLen，:1540 行
        // `putInt(msgLen)` 写 TOTALSIZE）——从不读 `getStoreSize()`；且 Java
        // 侧全部 inner 构造点（messageTimeup ScheduleMessageService.java:431-432、
        // renewHalfMessageInner :257-273 等）都是全新对象，storeSize 恒 0。
        // 本移植 put 复用 `MessageDecoder::encode`（其 storeSize>0 复用面是
        // Java MessageDecoder.encode:171-175 的 1:1 面，保留给 wire 编码），
        // 回读改写链路（延迟投递 messageTimeup / 事务 renew / admin 重放）
        // 经 from_ext 携带 get_message 回填的结转 storeSize 时会写陈旧
        // TOTALSIZE → 落盘记录自校验 `totalSize != readLength`
        //（Java checkMessage :382-386）→ 回读 None → MESSAGE_WAS_REMOVING。
        // 故 put 入口清零，对齐 Java put 链"TOTALSIZE 恒现算"语义。
        inner.message_ext.store_size = 0;
        // Java: `putMessageLock.lock()` 临界区开始（CommitLog.java:646-650 行
        // `putMessageLock.lock()` + `beginLockTimestamp`/`beginTimeInLock` 置位）——
        // 此处单进程同步写即临界区，置位供 isOSPageCacheBusy 读数。
        let begin_lock_timestamp = crate::common::message::now_millis();
        self.begin_time_in_lock
            .store(begin_lock_timestamp, Ordering::SeqCst);
        let _guard = BeginTimeGuard { log: self };
        // Java: asyncPutMessage 的 tranType 判定（原文 603 行）—— 本函数内
        // 延迟改写与 doAppend 的 queueOffset 分支共用此前缀 sysFlag。
        let tran_type =
            message_sys_flag::get_transaction_value(inner.message_ext.sys_flag);
        // Java: 事务半消息改写。Java 原生链路是 SendMessageProcessor 按
        // `TRAN_MSG` 属性路由 → `prepareMessage` → bridge 内显式
        // `parseHalfMessageInner`；CommitLog 本体不做改写（CommitLog.java:590-623，
        // tag 42df791 仅 delay 改写，无 TRAN_MSG 属性检查）。此处为直接
        // `put_message` 的事务消息保留同一语义：`TRAN_MSG=true` + sysFlag
        // PREPARED 位且尚未进 half topic 即改写（half-topic 守卫保证 bridge
        // 已改写过的幂等，不会覆盖 REAL_TOPIC/REAL_QID）。
        // REPLY-01（ReplyMessageProcessor.java:133-150，tag 42df791 直接
        // putMessage、无 TRAN_MSG 分支）：324/325 带 TRAN_MSG 属性但 sysFlag
        // 干净时须普通存储，故此处须同时校验 PREPARED 位（属性单触发不改写，
        // 与 Java CommitLog 无属性改写一致）。
        // 不变量：commit 终态消息由调用方清除 TRAN_MSG（EndTransaction
        // 136 行），故此处不会误伤 COMMIT 消息。
        let is_trans_half = inner
            .message_ext
            .message
            .properties
            .get(message_const::PROPERTY_TRANSACTION_PREPARED)
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
            && tran_type == message_sys_flag::TRANSACTION_PREPARED_TYPE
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

        // Java: CommitLog.java:625-633 —— born/storeHost V6 标志按实际地址类型置位
        //（`instanceof Inet6Address`），encode（1589-1590 行 8/20 变长）与 msgId
        //（V6 形态）两侧同以该位为准。此处地址恒 V4 构造（broker 侧
        // `store_host_v4()`），仅调用方传入 V6 地址（`born_host_v6` /
        // `store_host_v6` 置值）时置位；V4 时无变化，无活分叉。
        if inner.message_ext.born_host_v6.is_some() {
            inner.message_ext.sys_flag |= message_sys_flag::BORNHOST_V6_FLAG;
        }
        if inner.message_ext.store_host_v6.is_some() {
            inner.message_ext.sys_flag |= message_sys_flag::STOREHOSTADDRESS_V6_FLAG;
        }

        // Java: CommitLog#putMessage 在 encode 前置 bodyCRC（CommitLog.java:594）：
        //   msg.setBodyCRC(UtilAll.crc32(msg.getBody()))，UtilAll.java:241-253 掩码 0x7FFFFFFF；
        // encode 侧仅透传 getBodyCRC（MessageDecoder.java:203-204），故须在此预设。
        // 位置须在 tran/delay 改写之后、encode 之前；body_crc 为独立帧字段，不受 bytes_props 冻结影响。
        inner.message_ext.body_crc =
            crate::common::message::crc32(&inner.message_ext.message.body);

        let topic = inner.message_ext.message.topic.clone();
        let queue_id = inner.message_ext.queue_id;

        // Java: `DefaultMessageStore#checkMessage`（DefaultMessageStore.java:364-375）——
        // `msg.getTopic().length() > Byte.MAX_VALUE`（127）→ MESSAGE_ILLEGAL、
        // `getPropertiesString().length() > Short.MAX_VALUE`（32767）→ MESSAGE_ILLEGAL。
        // Java `String#length` 按 UTF-16 code unit 计（astral 字符计 2）；
        // 此处按 `encode_utf16().count()` 对齐（BMP 内与 `chars()` 一致，
        // astral 字符多计一位，旧 `chars()` 判定会放行超限后在
        // `putShort(propertiesLength)` 处截断回绕，损坏帧）。
        // Java `asyncPutMessage` 681-684 行：MESSAGE_SIZE_EXCEEDED /
        // PROPERTIES_SIZE_EXCEEDED（含本预检）统一映射 MESSAGE_ILLEGAL。
        {
            // Java: encode() 的 propertiesData = getPropertiesString().getBytes(UTF8)
            // —— MessageExtBrokerInner#init 预编码的 bytes_props 即该串
            let properties_units =
                String::from_utf8_lossy(&inner.bytes_props).encode_utf16().count();
            if properties_units > i16::MAX as usize {
                return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
            }
            if topic.encode_utf16().count() > i8::MAX as usize {
                return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
            }
            // Java: `MessageExtEncoder#encode`（CommitLog.java:1513-1521）第二道门
            // —— propertiesData **UTF-8 字节数** > Short.MAX_VALUE →
            // PROPERTIES_SIZE_EXCEEDED，`asyncPutMessage` :636-639 直接返回
            //（**不经** 681-684 行 MESSAGE_ILLEGAL 映射——该映射仅作用于
            // appendMessage 结果）。UTF-16 门放行而字节门超限（如 11000 个
            // CJK = 11000 单元 / 33003 字节）时 Java 回本码；缺此门会在
            // `putShort(propertiesLength)` 处截断回绕损坏帧。
            if inner.bytes_props.len() > i16::MAX as usize {
                return PutMessageResult::failed(PutMessageStatus::PropertiesSizeExceeded);
            }
        }
        let encoded_probe = MessageDecoder::encode(inner);
        if encoded_probe.len() > self.config.max_message_size {
            return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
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
                    return PutMessageResult::failed(
                        PutMessageStatus::CreateMappedFileFailed,
                    );
                }
            };

            // 填充物理偏移（文件起始 + 文件内位置）→ encode
            inner.message_ext.commit_log_offset =
                mf.file_from_offset + mf.wrote_position() as i64;
            // Java: doAppend 在锁内刷新 storeTimestamp（CommitLog.java:1358-1360
            // `preEncodeBuffer.putLong(pos, msgInner.getStoreTimestamp())` 前
            // `msg.setStoreTimestamp(beginLockTimestamp)`，CommitLog.java:663）。
            // 此处单进程写即锁内，逐次重试前刷新等价（outcome-equivalent），保持。
            inner.message_ext.store_timestamp = crate::common::message::now_millis();
            let encoded = MessageDecoder::encode(inner);

            let mut result = mf.append_message(&encoded);
            // Java: doAppend 置 `logicsOffset = queueOffset`
            //（NOT/COMMIT 推进后的值、PREPARED/ROLLBACK 的 0，
            //CommitLog.java:1310-1339/1391-1394）—— MappedFile 层不识队列，
            //此处由 CommitLog 回填（`queue_offset` 变量已按 tranType 取定）。
            result.logics_offset = queue_offset;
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
                    // Java: CommitLog.java:693-694 —— `elapsedTimeInLock` 在锁内结算后
                    // 即置 `beginTimeInLock = 0`（`finally` 解锁/flush 等待之前），
                    // `> 500ms` 告警（699-701 行）。RAII 守卫析构在 fn 尾，此处显式
                    // drop，使 flush/replica 等待不计入 `isOSPageCacheBusy`。
                    let elapsed_time_in_lock =
                        crate::common::message::now_millis() - begin_lock_timestamp;
                    drop(_guard);
                    if elapsed_time_in_lock > 500 {
                        eprintln!(
                            "[NOTIFYME]putMessage in lock cost time(ms)={}, bodyLength={} wroteBytes={}",
                            elapsed_time_in_lock,
                            inner.message_ext.message.body.len(),
                            result.wrote_bytes,
                        );
                    }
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
                    // Java: `new PutMessageResult(PUT_OK, result)`（CommitLog.java:733）——
                    // 回包层取 `wroteOffset/logicsOffset/storeTimestamp/msgId/
                    // pagecacheRT/wroteBytes/msgNum`（send 响应头即此）。
                    // msgId 与 Java `msgIdSupplier` 同值：
                    // `storeHost + wroteOffset` 大写 hex
                    //（`MessageDecoder#createMessageId`，MessageDecoder.java:73-82）。
                    // V6 消息用 V6 storeHost（Java: `socketAddress2ByteBuffer`
                    // 按 `STOREHOSTADDRESS_V6_FLAG` 选 16+4 形态，CommitLog.java:1288）。
                    let store_addr = if inner.message_ext.sys_flag
                        & message_sys_flag::STOREHOSTADDRESS_V6_FLAG
                        != 0
                    {
                        inner
                            .message_ext
                            .store_host_v6
                            .map(std::net::SocketAddr::V6)
                            .unwrap_or(std::net::SocketAddr::V4(
                                inner.message_ext.store_host,
                            ))
                    } else {
                        std::net::SocketAddr::V4(inner.message_ext.store_host)
                    };
                    let msg_id = MessageDecoder::create_message_id(
                        &store_addr,
                        result.wrote_offset,
                    );
                    return PutMessageResult {
                        status,
                        wrote_offset: result.wrote_offset,
                        queue_offset,
                        wrote_bytes: result.wrote_bytes,
                        store_timestamp: result.store_timestamp,
                        msg_id,
                        pagecache_rt: result.pagecache_rt,
                        msg_num: 1,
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
                    let mut failed = PutMessageResult::failed(match other {
                        AppendMessageStatus::MessageSizeExceeded
                        | AppendMessageStatus::PropertiesSizeExceeded => {
                            PutMessageStatus::MessageIllegal
                        }
                        _ => PutMessageStatus::UnknownError,
                    });
                    failed.wrote_offset = result.wrote_offset;
                    return failed;
                }
            }
        }
        PutMessageResult::failed(PutMessageStatus::UnknownError)
    }

    /// Java: `MessageExtBatch`（common `MessageExtBatch.java`：extends `MessageExt`，
    /// `body` 为各子消息编码的拼接、`wrap()` 切出视图）+ `asyncPutMessages`
    ///（CommitLog.java:735-846）的批量落盘。
    ///
    /// std-only 形态：子消息体以 `Vec<Vec<u8>>` 显式持有（替代 Java 对 body
    /// 缓冲的二次切分），其余头字段即 `MessageExtBatch` 的共享头
    ///（topic/queueId/sysFlag/bornHost/storeHost/属性）。
    /// Java 约束同抄（CommitLog.java:741-750）：
    /// - `tranType != TRANSACTION_NOT_TYPE` → MESSAGE_ILLEGAL；
    /// - `delayTimeLevel > 0` → MESSAGE_ILLEGAL（延迟与批量互斥）。
    /// Java: CommitLog#asyncPutMessages(MessageExtBatch)（CommitLog.java:735-846）
    /// 的同步 std-only 等价。（`MessageExtBatch` 定义见模块级。）
    pub fn put_messages(&self, batch: &mut MessageExtBatch) -> PutMessageResult {
        // Java: `putMessageLock.lock()` 临界区开始（CommitLog.java:766-769 行
        // `putMessageLock.lock()` + `beginLockTimestamp`/`beginTimeInLock` 置位）——
        // 此处单进程同步写即临界区，置位供 isOSPageCacheBusy 读数。
        let begin_lock_timestamp = crate::common::message::now_millis();
        self.begin_time_in_lock
            .store(begin_lock_timestamp, Ordering::SeqCst);
        let _guard = BeginTimeGuard { log: self };
        // Java 741-750 行：事务类型与延迟的前置拒绝。
        let tran_type = message_sys_flag::get_transaction_value(batch.sys_flag);
        if tran_type != message_sys_flag::TRANSACTION_NOT_TYPE {
            return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
        }
        if batch.delay_time_level > 0 {
            return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
        }
        if batch.bodies.is_empty() {
            return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
        }
        // Java 752-760 行：V6 地址按 born/storeHost 类型置位。
        if batch.born_host_v6.is_some() {
            batch.sys_flag |= message_sys_flag::BORNHOST_V6_FLAG;
        }
        if batch.store_host_v6.is_some() {
            batch.sys_flag |= message_sys_flag::STOREHOSTADDRESS_V6_FLAG;
        }
        let topic = batch.topic.clone();
        let queue_id = batch.queue_id;
        // Java 766-770 行：锁内刷新 batch 存储时间戳（单进程写即锁内，保持）。
        batch.store_timestamp = crate::common::message::now_millis();

        let mut queue_offset = {
            let mut table = self.topic_queue_table.lock().unwrap();
            let offsets = table.entry(topic.clone()).or_default();
            while offsets.len() <= queue_id as usize {
                offsets.push(0);
            }
            offsets[queue_id as usize]
        };
        let begin_queue_offset = queue_offset;

        // 逐条编码（Java: MessageExtEncoder#encode(batch, ctx) 逐条拼，
        // CommitLog.java:1605-1670）：queueOffset 逐条递增、PHYSICALOFFSET
        // 按拼接内相对位置回填、storeTimestamp 统一为锁内刷新值。
        let bytes_props =
            crate::common::message::encode_properties(&batch.properties);
        // Java: `asyncPutMessages` 800-803 行 —— MESSAGE_SIZE_EXCEEDED /
        // PROPERTIES_SIZE_EXCEEDED（含批属性超限预检）统一映射 MESSAGE_ILLEGAL；
        // 此处 CommitLog 层直接返回 MESSAGE_ILLEGAL（DMS 层保留同款收口双保险）。
        if bytes_props.len() > i16::MAX as usize {
            return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
        }
        // Java 375-377 行同款 topic 校验（`DefaultMessageStore#checkMessages`，
        // DefaultMessageStore.java:377-384：`topic.length() > Byte.MAX_VALUE`，
        // `String#length` 为 UTF-16 单元数，此处 `encode_utf16().count()` 对齐）。
        if topic.encode_utf16().count() > i8::MAX as usize {
            return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
        }
        let mut concat = Vec::new();
        // 先占位：wroteOffset 待落盘文件确定后再回填 PHYSICALOFFSET。
        // Java 在 doAppend 内 `wroteOffset + totalMsgLen - msgLen` 回填
        //（CommitLog.java:1473-1475）；此处分两遍：先按相对偏移编码，
        //落盘文件确定后整体平移（见下 `base_shift`）。
        let mut rel_offsets: Vec<usize> = Vec::with_capacity(batch.bodies.len());
        // Java `MessageExtEncoder#encode(batch)` 1600-1685 行：逐条解帧
        //（FLAG 1608-1609 行、属性 1615-1618 行）→ 逐条重编码
        //（FLAG 1648-1649 行、属性先逐条 1679-1681 再拼批属性 1682-1684）。
        // `item_flags`/`item_properties` 长度与条数一致时逐条取用，
        // 否则回落共享头（`flag`/批属性）。
        let use_item_flags = batch
            .item_flags
            .as_ref()
            .map(|f| f.len() == batch.bodies.len())
            .unwrap_or(false);
        let use_item_props = batch
            .item_properties
            .as_ref()
            .map(|p| p.len() == batch.bodies.len())
            .unwrap_or(false);
        for (i, body) in batch.bodies.iter().enumerate() {
            if body.len() > self.config.max_message_size {
                return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
            }
            let mut ext = MessageExt::new(&topic, body.clone(), batch.born_host);
            // Java: 批量共享头（MessageExtBatch extends MessageExt；
            // asyncPutMessages 744-751 行按 born/storeHost 实际地址类型置 V6 位，
            // encode 1589-1590/1603-1604 行按头 sysFlag 取 8/20 字节形态写盘）。
            // 逐条 FLAG 经 `item_flags` 透传（Java 内层 buffer 逐条 flag，
            // 1608-1609 行读、1648-1649 行写）；缺省取批共享头 `flag`。
            ext.message.flag = if use_item_flags {
                batch.item_flags.as_ref().unwrap()[i]
            } else {
                batch.flag
            };
            ext.queue_id = queue_id;
            ext.queue_offset = queue_offset;
            ext.sys_flag = batch.sys_flag;
            // V6 形态须随 sysFlag V6 位同步透传（MessageExt.java:71-82
            // `socketAddress2ByteBuffer` 按地址类型写 16 字节）：只置位不给
            // 地址会使 encode 回落到 IPv4-mapped 20 字节（`put_born_host` /
            // `put_store_host` 兼容分支），与 msgId 用的真实 V6 地址不一致，
            // 造成落盘字节与 msgId 分叉。
            ext.born_host_v6 = batch.born_host_v6;
            ext.store_host_v6 = batch.store_host_v6;
            ext.born_timestamp = batch.born_timestamp;
            ext.store_timestamp = batch.store_timestamp;
            ext.store_host = batch.store_host;
            ext.reconsume_times = batch.reconsume_times;
            ext.prepared_transaction_offset = batch.prepared_transaction_offset;
            // 逐条属性与批共享属性合并（逐条在先、批属性在后，同名键批属性覆盖；
            // 对齐 Java 1678-1684 行先写逐条属性字节再拼批属性字节）。
            let mut props = if use_item_props {
                batch.item_properties.as_ref().unwrap()[i].clone()
            } else {
                std::collections::HashMap::new()
            };
            for (k, v) in &batch.properties {
                props.insert(k.clone(), v.clone());
            }
            let item_bytes_props = if use_item_props {
                let encoded = crate::common::message::encode_properties(&props);
                // 合并后超限 → MESSAGE_ILLEGAL（单条
                // `PROPERTIES_SIZE_EXCEEDED → MESSAGE_ILLEGAL` 同款映射，
                // CommitLog.java:681-684 行）。
                if encoded.len() > i16::MAX as usize {
                    return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
                }
                encoded
            } else {
                bytes_props.clone()
            };
            ext.message.properties = props;
            let mut inner = MessageExtBrokerInner::from_ext(ext);
            inner.bytes_props = item_bytes_props;
            inner.wait_store_msg_ok = batch.wait_store_msg_ok;
            inner.message_ext.body_crc = crate::common::message::crc32(body);
            rel_offsets.push(concat.len());
            let encoded = MessageDecoder::encode(&inner);
            concat.extend_from_slice(&encoded);
            queue_offset += 1;
        }
        let total_msg_len = concat.len();
        let msg_num = batch.bodies.len() as i32;

        for _ in 0..2 {
            let max_offset = self.mapped_file_queue.get_max_offset();
            let mf = match self
                .mapped_file_queue
                .get_last_mapped_file_by_offset(max_offset, true)
            {
                Some(f) => f,
                None => {
                    return PutMessageResult::failed(
                        PutMessageStatus::CreateMappedFileFailed,
                    );
                }
            };
            const END_FILE_MIN_BLANK_LENGTH: usize = 8;
            let max_blank = mf.file_size() - mf.wrote_position();
            if total_msg_len + END_FILE_MIN_BLANK_LENGTH > max_blank {
                // Java 批量 doAppend 1469-1485 行：空间不足写 BLANK 记录、
                // 丢弃本轮拼接 → END_OF_FILE → 外层建新文件重试
                //（asyncPutMessages 786 行 `for (i < 2 && result == null)`）。
                // `append_message` 内含同款阈值与空白语义，直接复用后 `continue`。
                let _ = mf.append_message(&concat);
                continue;
            }
            let wrote_offset = mf.file_from_offset + mf.wrote_position() as i64;
            // 回填每条 PHYSICALOFFSET = wroteOffset + 相对偏移
            //（Java 1473-1475 行 `wroteOffset + totalMsgLen - msgLen`）。
            // 版式：TOTALSIZE(4) + MAGICCODE(4) + BODYCRC(4) + QUEUEID(4)
            // + FLAG(4) = 20，QUEUEOFFSET(8) 在 +20，PHYSICALOFFSET(8) 在 +28
            //（CommitLog.java:1471-1475 行 `pos = msgPos + 20; ...; pos += 8`）。
            // QUEUEOFFSET 逐条已在编码时写入（begin + i），此处只回填物理偏移。
            for rel in &rel_offsets {
                let abs = wrote_offset + *rel as i64;
                let at = rel + 28;
                concat[at..at + 8].copy_from_slice(&abs.to_be_bytes());
            }
            let mut result = mf.append_message(&concat);
            result.logics_offset = begin_queue_offset;
            result.msg_num = msg_num;
            match result.status {
                AppendMessageStatus::Ok => {
                    // Java 1484 行：`topicQueueTable.put(key, queueOffset)`（终值）。
                    if let Some(slot) = self
                        .topic_queue_table
                        .lock()
                        .unwrap()
                        .get_mut(&topic)
                        .and_then(|v| v.get_mut(queue_id as usize))
                    {
                        *slot = begin_queue_offset + msg_num as i64;
                    }
                    // Java: CommitLog.java:810-811 —— `elapsedTimeInLock` 在锁内结算后
                    // 即置 `beginTimeInLock = 0`（`finally` 解锁/flush 等待之前），
                    // `> 500ms` 告警（816-818 行）。RAII 守卫析构在 fn 尾，此处显式
                    // drop，使 flush/replica 等待不计入 `isOSPageCacheBusy`。
                    let elapsed_time_in_lock =
                        crate::common::message::now_millis() - begin_lock_timestamp;
                    drop(_guard);
                    if elapsed_time_in_lock > 500 {
                        eprintln!(
                            "[NOTIFYME]putMessages in lock cost time(ms)={}, bodyLength={} wroteBytes={}",
                            elapsed_time_in_lock,
                            total_msg_len,
                            result.wrote_bytes,
                        );
                    }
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
                        batch.wait_store_msg_ok,
                        &mut do_flush,
                    );
                    let replica_status =
                        self.submit_replica_request(next_offset, batch.wait_store_msg_ok);
                    let mut status = PutMessageStatus::Ok;
                    if flush_status != PutMessageStatus::Ok {
                        status = flush_status;
                    }
                    if replica_status != PutMessageStatus::Ok {
                        status = replica_status;
                    }
                    // Java 1440-1455 行：msgId 逗号拼接（storeHost + 各条 phys）。
                    let store_addr = if batch.sys_flag
                        & message_sys_flag::STOREHOSTADDRESS_V6_FLAG
                        != 0
                    {
                        batch
                            .store_host_v6
                            .map(std::net::SocketAddr::V6)
                            .unwrap_or(std::net::SocketAddr::V4(batch.store_host))
                    } else {
                        std::net::SocketAddr::V4(batch.store_host)
                    };
                    let mut ids = Vec::with_capacity(rel_offsets.len());
                    for rel in &rel_offsets {
                        ids.push(MessageDecoder::create_message_id(
                            &store_addr,
                            wrote_offset + *rel as i64,
                        ));
                    }
                    return PutMessageResult {
                        status,
                        wrote_offset: result.wrote_offset,
                        queue_offset: begin_queue_offset,
                        wrote_bytes: result.wrote_bytes,
                        store_timestamp: batch.store_timestamp,
                        msg_id: ids.join(","),
                        pagecache_rt: result.pagecache_rt,
                        msg_num,
                    };
                }
                AppendMessageStatus::EndOfFile => continue,
                AppendMessageStatus::MessageSizeExceeded
                | AppendMessageStatus::PropertiesSizeExceeded => {
                    return PutMessageResult::failed(PutMessageStatus::MessageIllegal);
                }
                AppendMessageStatus::UnknownError => {
                    return PutMessageResult::failed(PutMessageStatus::UnknownError);
                }
            }
        }
        PutMessageResult::failed(PutMessageStatus::UnknownError)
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
            // Java: MessageDecoder#decode 284 行 `msgExt.setStoreSize(storeSize)`
            // —— TOTALSIZE 回填（from_decoded 同源 message.rs:865）。消费面：
            // 记录物理尺寸读取（如 323 测试以首条 store_size 定位第二条起点）、
            // trace bodyLength 透出；put 链路不受其影响（put_message 入口清零，
            // TOTALSIZE 恒现算，对齐 Java MessageExtEncoder 语义）。
            ext.store_size = decoded.total_size as i32;
            ext.queue_id = decoded.queue_id;
            ext.queue_offset = decoded.queue_offset;
            ext.commit_log_offset = decoded.physical_offset;
            ext.sys_flag = decoded.sys_flag;
            // Java: MessageDecoder#decode 297-299 行 `msgExt.setFlag(flag)`——
            // 读回须还原 FLAG（批量逐条 flag 透传的可观测侧；此前缺失恒 0）。
            ext.message.flag = decoded.flag;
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

    /// Java: `CommitLog#getMinOffset`（经 `mappedFileQueue.getMinOffset`）——
    /// 首文件 `fileFromOffset`，空队列得 0。CQ 过期 janitor
    ///（`DefaultMessageStore#clean_expired_consume_queue_files`，对齐
    /// `CleanConsumeQueueService`）的 `minOffset` 取数侧。
    pub fn get_min_offset(&self) -> i64 {
        self.mapped_file_queue.get_min_offset()
    }

    /// Java: `CommitLog#remainHowManyDataToFlush`
    ///（`CommitLog.java` → `MappedFileQueue#remainHowManyDataToFlush`
    /// `MappedFileQueue.java:336-338` 行）—— `getMaxOffset - flushedWhere`。
    /// 28 getBrokerRuntimeInfo 的 `remainHowManyDataToFlush`
    ///（`MixAll.humanReadableByteCount(..., false)` 字节量）取数侧。
    pub fn remain_how_many_data_to_flush(&self) -> i64 {
        self.get_max_offset() - self.flushed_where()
    }

    /// Java: `CommitLog#removeQueueFromTopicQueueTable(topic, queueId)`
    ///（:972-979 行）—— `topicQueueTable.remove("topic-queueId")`。
    /// Java 键是逐队列字符串 `topic-queueId`；Rust 表形为
    /// `topic → Vec<i64>`（Map 选型冻结，见 D2 波教训），**槽位清零**等价
    /// 键删除：cleanUnusedTopic/cleanExpiredConsumerQueue（316/306）销毁
    /// 队列后调用，后续同队列再写时 entry 槽位从 0 重新起算（Java 同态：
    /// 键被删后 put 重建默认 0）。
    pub fn remove_queue_from_topic_queue_table(&self, topic: &str, queue_id: i32) {
        let mut table = self.topic_queue_table.lock().unwrap();
        if let Some(offsets) = table.get_mut(topic) {
            if let Some(slot) = offsets.get_mut(queue_id.max(0) as usize) {
                *slot = 0;
            }
        }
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

    /// Java: put 主路径 `CommitLog$MessageExtEncoder#encode`（CommitLog.java:1528
    /// `calMsgLength` 现算 msgLen、:1540 `putInt(msgLen)` 写 TOTALSIZE）从不读
    /// `getStoreSize()`，且 Java 侧 inner 构造点（messageTimeup
    /// ScheduleMessageService.java:431-432 / renewHalfMessageInner :257-273）
    /// 均为全新对象 storeSize=0。回读改写链路（延迟投递还原删 DELAY_LEVEL 属性
    /// 使记录变短、事务 renew、admin 重放）经 from_ext 携带 get_message 回填的
    /// 结转 storeSize 时，若 encode 复用该值作 TOTALSIZE 会让落盘记录自校验
    /// `totalSize != readLength`（Java checkMessage :382-386）→ 回读 None →
    /// MESSAGE_WAS_REMOVING（本波门禁两测试挂点）。put 入口清零，此测试锁死：
    /// 结转 store_size 的 inner 落盘后，读回的 store_size 必须等于**新记录**
    /// 现算尺寸而非结转值。
    #[test]
    fn put_message_ignores_carried_over_store_size() {
        let (cl, dir) = commit_log("carry_store_size");
        let mut m = inner_msg("TopicA", 0, b"payload-carry");
        // 回归前提：先落一版记录拿到 store_size，再结转回 inner
        let once = cl.put_message(&mut m);
        assert_eq!(once.status, PutMessageStatus::Ok);
        let first = cl.get_message(0).expect("首条必须可读");
        assert!(first.store_size > 0, "get_message 须回填 store_size");
        let carried = first.store_size;
        let mut m2 = MessageExtBrokerInner::from_ext(first);
        assert_eq!(m2.message_ext.store_size, carried, "from_ext 须结转 store_size");
        // 属性变更使现算尺寸≠结转值（延迟投递 messageTimeup 删属性同款构面：
        // 改属性后重编码 bytes_props，schedule.rs message_timeup 同源）
        m2.message_ext
            .message
            .set_property(crate::common::message::message_const::PROPERTY_KEYS, "extra-key");
        m2.bytes_props = crate::common::message::encode_properties(
            &m2.message_ext.message.properties,
        );
        let second = cl.put_message(&mut m2);
        assert_eq!(second.status, PutMessageStatus::Ok);
        assert_eq!(second.wrote_offset, carried as i64, "第二条起点=首条尺寸");
        let tail = cl
            .get_message(second.wrote_offset)
            .expect("第二条必须可读");
        assert_eq!(tail.message.body, b"payload-carry", "内容须还原");
        // 新记录物理尺寸 = 末尾偏移 − 第二条起点；属性加了 KEYS 后现算
        // 尺寸必然大于结转值（若 encode 复用结转 storeSize，此断言即翻红）。
        let tail_size = cl.get_max_offset() - carried as i64;
        assert!(
            tail_size > carried as i64,
            "构面前提：属性加键后现算尺寸须大于结转值，实得 {}",
            tail_size
        );
        assert_eq!(
            tail.store_size as i64, tail_size,
            "读回 store_size 须为新记录现算尺寸而非结转值"
        );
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

    /// Java: `getPropertiesString().length() > Short.MAX_VALUE` → MESSAGE_ILLEGAL
    ///（DefaultMessageStore#checkMessage 370-371 行；CommitLog asyncPutMessage
    /// 681-684 行 MESSAGE_SIZE/PROPERTIES_SIZE_EXCEEDED → MESSAGE_ILLEGAL 映射。
    /// `String#length` 为 UTF-16 单元数，此处 `encode_utf16().count()` 对齐。）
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
        assert_eq!(r.status, PutMessageStatus::MessageIllegal);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java `String#length` 按 UTF-16 单元计：astral 字符（代理对）计 2。
    /// 64 个 emoji topic = 128 单元 > 127 → MESSAGE_ILLEGAL；
    /// 旧 `chars().count()` 得 64 会放行，随后 `put((byte) topicLength)` 截断损坏帧。
    ///（DefaultMessageStore.java:365 `msg.getTopic().length() > Byte.MAX_VALUE`）
    #[test]
    fn astral_topic_counts_as_two_utf16_units() {
        let (cl, dir) = commit_log("astral_topic");
        let astral_topic = "\u{1F600}".repeat(64);
        assert_eq!(astral_topic.chars().count(), 64);
        assert_eq!(astral_topic.encode_utf16().count(), 128);
        let mut m = inner_msg(&astral_topic, 0, b"x");
        assert_eq!(
            cl.put_message(&mut m).status,
            PutMessageStatus::MessageIllegal
        );
        // 63 个 emoji = 126 单元 → 合法通过门限（后继落盘成功）
        let ok_topic = "\u{1F600}".repeat(63);
        let mut ok = inner_msg(&ok_topic, 0, b"x");
        assert_eq!(cl.put_message(&mut ok).status, PutMessageStatus::Ok);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// astral 属性串：16384 个 emoji = 32768 UTF-16 单元（+键/分隔符开销）
    /// → MESSAGE_ILLEGAL；旧 `chars().count()` 得 16387 会放行，
    /// 随后 `putShort(propertiesLength)` 截断回绕损坏帧。
    ///（DefaultMessageStore.java:370 `getPropertiesString().length() > Short.MAX_VALUE`）
    #[test]
    fn astral_props_count_as_two_utf16_units() {
        let (cl, dir) = commit_log("astral_props");
        let mut m = inner_msg("T", 0, b"x");
        m.message_ext
            .message
            .properties
            .insert("k".to_string(), "\u{1F600}".repeat(16384));
        m.bytes_props = crate::common::message::encode_properties(
            &m.message_ext.message.properties,
        );
        assert_eq!(
            cl.put_message(&mut m).status,
            PutMessageStatus::MessageIllegal
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java `MessageExtEncoder#encode`（CommitLog.java:1513-1521）第二道门按
    /// **UTF-8 字节**判（`propertiesData.length > Short.MAX_VALUE` →
    /// PROPERTIES_SIZE_EXCEEDED，`asyncPutMessage` :636-639 直接返回、不经
    /// 681-684 行 MESSAGE_ILLEGAL 映射）。UTF-16 门放行而字节门超限的
    /// 分界样本：11000 个 CJK 字符 = 11000 UTF-16 单元（≤32767 放行）
    /// = 33000 UTF-8 字节（>32767 → 本码 PROPERTIES_SIZE_EXCEEDED）。
    /// 缺此门时 `putShort(propertiesLength)` 截断回绕损坏帧。
    #[test]
    fn cjk_props_over_byte_limit_return_properties_size_exceeded() {
        let (cl, dir) = commit_log("props_byte_gate");
        let mut m = inner_msg("T", 0, b"x");
        m.message_ext
            .message
            .properties
            .insert("k".to_string(), "中".repeat(11000));
        m.bytes_props =
            crate::common::message::encode_properties(&m.message_ext.message.properties);
        assert_eq!(
            m.bytes_props.len() > i16::MAX as usize,
            true,
            "样本须超字节门"
        );
        assert_eq!(
            cl.put_message(&mut m).status,
            PutMessageStatus::PropertiesSizeExceeded
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 字节门内（32767 B 下限样本：10900 个 CJK = 10900 单元 / 32700 字节）
    /// → 正常落盘 Ok（两道门均放行）。映射文件给足 64K 装下 ~33K 消息。
    #[test]
    fn cjk_props_within_byte_limit_put_ok() {
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_props_byte_ok");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let cl = CommitLog::new(config);
        let mut m = inner_msg("T", 0, b"x");
        m.message_ext
            .message
            .properties
            .insert("k".to_string(), "中".repeat(10900));
        m.bytes_props =
            crate::common::message::encode_properties(&m.message_ext.message.properties);
        assert_eq!(
            cl.put_message(&mut m).status,
            PutMessageStatus::Ok
        );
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
    /// 注：`is_slave_ok` 双门控（HAService.java:80-85）要求连接数 > 0，
    /// 此处经 tracker 镜像置 1（HA accept/housekeeping 在生产中同步该值）。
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
        cl.slave_ack_tracker().set_connection_count(1);
        cl.slave_ack_tracker().report_slave_ack(1 << 30);
        assert_eq!(cl.submit_replica_request(1024, true), PutMessageStatus::Ok);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SYNC_MASTER + 零连接但 ack 充足 → 仍 SLAVE_NOT_AVAILABLE
    ///（HAService.java:80-85 首判 `connectionCount.get() > 0`；零 slave 不得 PUT_OK）。
    #[test]
    fn replica_sync_master_zero_connections_not_available() {
        let mut config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            ..Default::default()
        };
        config.broker_role = BrokerRole::SyncMaster;
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_replica_zero");
        let _ = std::fs::remove_dir_all(&dir);
        config.store_path_root_dir = dir.clone();
        let cl = CommitLog::new(config);
        // ack 远超 next（单门控下本可 PUT_OK），但连接数为 0 → 仍不可用。
        cl.slave_ack_tracker().report_slave_ack(1 << 40);
        assert_eq!(cl.slave_ack_tracker().connection_count(), 0);
        assert_eq!(
            cl.submit_replica_request(1024, true),
            PutMessageStatus::SlaveNotAvailable
        );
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
        // ack=0 + fallbehind 默认 256MB > next=1024 → isSlaveOK 过（连接数镜像置 1），
        // 等待 100ms 到期。
        cl.slave_ack_tracker().set_connection_count(1);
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

    // ================= Wave C4: 批量路径 / CRC 开关 / 异常恢复 =================

    fn batch_msg(topic: &str, bodies: &[&[u8]]) -> MessageExtBatch {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        MessageExtBatch {
            topic: topic.to_string(),
            queue_id: 0,
            flag: 0,
            sys_flag: 0,
            born_timestamp: 0,
            born_host: host,
            store_host: host,
            born_host_v6: None,
            store_host_v6: None,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
            delay_time_level: 0,
            wait_store_msg_ok: true,
            bodies: bodies.iter().map(|b| b.to_vec()).collect(),
            item_flags: None,
            item_properties: None,
            properties: std::collections::HashMap::new(),
            store_timestamp: 0,
        }
    }

    /// 批量落盘往返：拼接近 `msgNum` 条、物理偏移连续回填、
    /// 逻辑偏移逐条递增、msgId 逗号拼接 3 段。
    /// Java: `doAppend(MessageExtBatch)` 1471-1484 + msgId 1440-1455。
    #[test]
    fn put_messages_roundtrip() {
        let (cl, dir) = commit_log("batch_ok");
        let bodies: &[&[u8]] = &[b"batch-0", b"batch-1", b"batch-2-longer"];
        let r = cl.put_messages(&mut batch_msg("BatchTopic", bodies));
        assert_eq!(r.status, PutMessageStatus::Ok);
        assert_eq!(r.msg_num, 3, "Java 1483: msgNum = 条数");
        assert_eq!(r.queue_offset, 0, "Java 1484: logicsOffset = beginQueueOffset");
        assert_eq!(
            r.msg_id.split(',').count(),
            3,
            "Java 1440-1455: msgId 逗号拼接"
        );
        // 逐条解码：逻辑偏移 0/1/2、物理偏移 = wrote + 相对位移、内容一致。
        let files = cl.get_mapped_files();
        let file_bytes = files[0]
            .read_bytes(0, r.wrote_bytes as usize)
            .expect("批量拼接必须可读");
        let mut pos = 0usize;
        for (i, want) in bodies.iter().enumerate() {
            let raw = &file_bytes[pos..];
            let total = i32::from_be_bytes(raw[0..4].try_into().unwrap()) as usize;
            let (size, ok) =
                check_message_and_return_size_with_flags(raw, true, true);
            assert!(ok && size as usize == total);
            let msg = MessageDecoder::decode(&raw[..total]).expect("批量条目可解码");
            assert_eq!(msg.queue_offset, i as i64);
            assert_eq!(msg.body, *want);
            assert_eq!(
                msg.physical_offset,
                r.wrote_offset + pos as i64,
                "PHYSICALOFFSET 回填（Java 1473-1475）"
            );
            pos += total;
        }
        assert_eq!(pos, r.wrote_bytes as usize);
        // 后续单条续写逻辑偏移 3（Java 1484 topicQueueTable 终值）。
        let mut m = inner_msg("BatchTopic", 0, b"after");
        let r2 = cl.put_message(&mut m);
        assert_eq!(r2.queue_offset, 3);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量共享头透传（Java: MessageExtBatch extends MessageExt，
    /// asyncPutMessages 744-751 行按 born/storeHost 实际类型置 V6 位；
    /// encode 1589-1590/1603-1604 行按头 sysFlag 取 8/20 字节形态写盘）：
    /// - `batch.flag` 落各条 FLAG 槽（std-only `bodies` 无内层 flag 槽，
    ///   取批共享头；Java 内层逐条 flag 见 encode 1613 行）；
    /// - V6 地址随 sysFlag 透传各条，落盘字节与 msgId 同源（旧实现只置位
    ///   不传地址 → encode 回落 IPv4-mapped 20 字节，与 msgId 的真实 V6 分叉）。
    #[test]
    fn put_messages_propagates_flag_and_v6_hosts() {
        use std::net::{Ipv6Addr, SocketAddrV6};
        let (cl, dir) = commit_log("batch_flag_v6");
        let mut batch = batch_msg("BatchV6", &[b"v6-0", b"v6-1"]);
        batch.flag = 7;
        let v6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 10911, 0, 0);
        batch.born_host_v6 = Some(v6);
        batch.store_host_v6 = Some(v6);
        let r = cl.put_messages(&mut batch);
        assert_eq!(r.status, PutMessageStatus::Ok);
        assert_eq!(r.msg_num, 2);
        // msgId 用真实 V6 地址：V6 为 16+4+8=28 字节 → 56 hex 字符；
        // V4 为 4+4+8=16 字节 → 32 hex 字符。
        for id in r.msg_id.split(',') {
            assert_eq!(id.len(), 56, "V6 msgId 应为 28 字节 hex，id={}", id);
        }
        // 落盘解码：各条 FLAG=7、born/store 为 V6 回环（与 msgId 同源）。
        let files = cl.get_mapped_files();
        let file_bytes = files[0]
            .read_bytes(0, r.wrote_bytes as usize)
            .expect("批量拼接必须可读");
        let mut pos = 0usize;
        for want in [b"v6-0".as_slice(), b"v6-1".as_slice()] {
            let raw = &file_bytes[pos..];
            let total = i32::from_be_bytes(raw[0..4].try_into().unwrap()) as usize;
            let msg = MessageDecoder::decode(&raw[..total]).expect("批量条目可解码");
            assert_eq!(msg.flag, 7, "FLAG 槽须为批共享头 flag");
            assert_eq!(msg.born_host_v6, Some(v6));
            assert_eq!(msg.store_host_v6, Some(v6));
            assert_eq!(msg.body, want);
            pos += total;
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批属性超限 → MESSAGE_ILLEGAL（CommitLog 层直接映射，不经
    /// PROPERTIES_SIZE_EXCEEDED 中转；Java: `asyncPutMessages` 800-803 行
    /// MESSAGE_SIZE/PROPERTIES_SIZE_EXCEEDED → MESSAGE_ILLEGAL）。
    #[test]
    fn put_messages_props_overflow_is_message_illegal_at_commit_log() {
        let (cl, dir) = commit_log("batch_props_illegal");
        let mut batch = batch_msg("BatchProps", &[b"x"]);
        batch
            .properties
            .insert("k".to_string(), "v".repeat(33000));
        assert_eq!(
            cl.put_messages(&mut batch).status,
            PutMessageStatus::MessageIllegal,
            "批属性超限须在 CommitLog 层直接映射 MESSAGE_ILLEGAL（Java 800-803）"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 逐条 FLAG/属性透传（Java `MessageExtEncoder#encode(batch)`：
    /// FLAG 1608-1609 行读、1648-1649 行写；属性 1615-1618 行读、
    /// 1679-1681 行先写逐条再 1682-1684 行拼批属性）：
    /// `item_flags`/`item_properties` 与条数一致时逐条落盘，
    /// 否则（None/长度不一致）回落共享头。
    #[test]
    fn put_messages_per_item_flags_and_props() {
        let (cl, dir) = commit_log("batch_item_flag_props");
        let mut batch = batch_msg("BatchIF", &[b"a", b"b"]);
        batch.flag = 1;
        batch.item_flags = Some(vec![5, 9]);
        batch.item_properties = Some(vec![
            [("K1".to_string(), "V1".to_string())]
                .into_iter()
                .collect(),
            [("K2".to_string(), "V2".to_string())]
                .into_iter()
                .collect(),
        ]);
        batch
            .properties
            .insert("BK".to_string(), "BV".to_string());
        let r = cl.put_messages(&mut batch);
        assert_eq!(r.status, PutMessageStatus::Ok);
        let files = cl.get_mapped_files();
        let file_bytes = files[0]
            .read_bytes(0, r.wrote_bytes as usize)
            .expect("批量拼接必须可读");
        let mut pos = 0usize;
        for (want_flag, want_k, want_v) in [(5, "K1", "V1"), (9, "K2", "V2")] {
            let raw = &file_bytes[pos..];
            let total = i32::from_be_bytes(raw[0..4].try_into().unwrap()) as usize;
            let msg = MessageDecoder::decode(&raw[..total]).expect("批量条目可解码");
            assert_eq!(msg.flag, want_flag, "逐条 FLAG 须透传（Java 1648-1649）");
            assert_eq!(
                msg.properties.get(want_k),
                Some(&want_v.to_string()),
                "逐条属性须保留（Java 1679-1681）"
            );
            assert_eq!(
                msg.properties.get("BK"),
                Some(&"BV".to_string()),
                "批属性须拼接到各条（Java 1682-1684）"
            );
            pos += total;
        }
        // 长度不一致 → 回落共享头 flag + 仅批属性。
        let mut batch2 = batch_msg("BatchIF2", &[b"a", b"b"]);
        batch2.flag = 3;
        batch2.item_flags = Some(vec![7]);
        batch2.item_properties = Some(vec![std::collections::HashMap::new()]);
        let r2 = cl.put_messages(&mut batch2);
        assert_eq!(r2.status, PutMessageStatus::Ok);
        let files = cl.get_mapped_files();
        let file_bytes = files[0]
            .read_bytes(
                r.wrote_bytes as usize,
                r2.wrote_bytes as usize,
            )
            .expect("第二批拼接必须可读");
        let mut pos = 0usize;
        for _ in 0..2 {
            let raw = &file_bytes[pos..];
            let total = i32::from_be_bytes(raw[0..4].try_into().unwrap()) as usize;
            let msg = MessageDecoder::decode(&raw[..total]).expect("批量条目可解码");
            assert_eq!(msg.flag, 3, "长度不一致须回落共享头 flag");
            pos += total;
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量前置拒绝：PREPARED 事务 / delay>0 → MESSAGE_ILLEGAL，
    /// 且不消耗逻辑偏移（Java 741-750）。
    #[test]
    fn put_messages_rejects_transaction_and_delay() {
        let (cl, dir) = commit_log("batch_reject");
        let mut tran = batch_msg("T", &[b"x"]);
        tran.sys_flag = message_sys_flag::TRANSACTION_PREPARED_TYPE;
        assert_eq!(
            cl.put_messages(&mut tran).status,
            PutMessageStatus::MessageIllegal
        );
        let mut delayed = batch_msg("T", &[b"x"]);
        delayed.delay_time_level = 3;
        assert_eq!(
            cl.put_messages(&mut delayed).status,
            PutMessageStatus::MessageIllegal
        );
        let mut m = inner_msg("T", 0, b"ok");
        assert_eq!(cl.put_message(&mut m).queue_offset, 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// CRC 开关语义（Java 450 `checkCRCOnRecover`）：
    /// 开 → 体损坏在 recover 被截掉；关 → 同款损坏被保留。
    #[test]
    fn recover_crc_flag_controls_truncation() {
        for (tag, check_crc, expect_kept) in
            [("on", true, false), ("off", false, true)]
        {
            let mut config = MessageStoreConfig {
                mapped_file_size_commit_log: 1024,
                check_crc_on_recover: check_crc,
                ..Default::default()
            };
            let dir = std::env::temp_dir()
                .join(format!("arookieofc_mq_cl_crc_{}", tag));
            let _ = std::fs::remove_dir_all(&dir);
            config.store_path_root_dir = dir.clone();
            let cl = CommitLog::new(config);
            cl.load().unwrap();
            let mut m = inner_msg("T", 0, b"crc-body-payload");
            assert_eq!(cl.put_message(&mut m).status, PutMessageStatus::Ok);
            let max_before = cl.get_max_offset();
            // 定位体字节并翻转一位（盘上单字节损坏模型）。
            let files = cl.get_mapped_files();
            let raw = files[0]
                .read_bytes(0, max_before as usize)
                .expect("落盘字节可读");
            let needle = b"crc-body-payload";
            let at = raw
                .windows(needle.len())
                .position(|w| w == needle)
                .expect("体字节必须在落盘帧内");
            drop(files);
            drop(cl);
            let path = dir.join("commitlog").join(format!("{:020}", 0));
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[at] ^= 0xFF;
            std::fs::write(&path, &bytes).unwrap();
            // 重载触发 recover（Java: load → recoverNormally 413-437）。
            let mut config2 = MessageStoreConfig {
                mapped_file_size_commit_log: 1024,
                check_crc_on_recover: check_crc,
                ..Default::default()
            };
            config2.store_path_root_dir = dir.clone();
            let cl2 = CommitLog::new(config2);
            cl2.load().unwrap();
            if expect_kept {
                assert_eq!(
                    cl2.get_max_offset(),
                    max_before,
                    "check_crc=关：损坏体必须保留"
                );
            } else {
                assert_eq!(
                    cl2.get_max_offset(),
                    0,
                    "check_crc=开：损坏体必须截断（首条即坏）"
                );
            }
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// `recover_abnormally`：坏条截断 + topicQueueTable 重建
    ///（Java 440-534：第二调用点 450/473，doDispatch 重建水位）。
    /// 后续 put 的 queueOffset 从重建水位续写。
    #[test]
    fn recover_abnormally_truncates_and_rebuilds_table() {
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_abnormal");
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
        for i in 0..2 {
            let mut m = inner_msg("T", 0, format!("a{}", i).as_bytes());
            assert_eq!(cl.put_message(&mut m).status, PutMessageStatus::Ok);
        }
        let max_before = cl.get_max_offset();
        {
            let files = cl.get_mapped_files();
            assert!(files[0].append(b"crash-garbage-zzz"));
        }
        let valid = cl.recover_abnormally();
        assert_eq!(valid, max_before, "坏条前水位必须返回");
        assert_eq!(cl.get_max_offset(), max_before, "垃圾残留必须截断");
        // 重建水位：续写 queueOffset == 2（NOT 类型两条 → 水位 2）。
        let mut m = inner_msg("T", 0, b"a2");
        assert_eq!(cl.put_message(&mut m).queue_offset, 2);
        drop(cl);
        let _ = std::fs::remove_dir_all(dir);
    }
}
