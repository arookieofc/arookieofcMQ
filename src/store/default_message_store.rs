//! DefaultMessageStore —— 1:1 对齐 `org.apache.rocketmq.store.DefaultMessageStore`
//!
//! 存储引擎门面：CommitLog（消息本体，全 Topic 共享顺序写）+
//! consume_queue_table（topic → queueId → ConsumeQueue 索引）+ 分发。
//!
//! ```text
//! Java 读写路径（本项目同构）：
//! putMessage ──→ CommitLog（消息落盘）
//!                 │ reput（Java: ReputMessageService 异步线程；此处 dispatch_commit_log 同步 stand-in）
//!                 ▼
//!              ConsumeQueue（20 字节索引单元）
//!
//! getMessage(topic, queueId, queueOffset) ──→ 按索引回 CommitLog 取消息
//! ```

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use super::commit_log::{
    BrokerRole, CommitLog, MessageExtBatch, MessageStoreConfig, PutMessageStatus,
};
use super::consume_queue::ConsumeQueue;
use super::index_file::IndexService;
use super::schedule::{
    delay_level_to_queue_id, DeliverOnceOutcome, ScheduleMessageService,
};
use super::stats::StoreStatsService;
use crate::common::message::{message_sys_flag, MessageDecoder, MessageExt, MessageExtBrokerInner};

// ---------------------------------------------------------------------------
// GetMessageStatus —— 对齐 org.apache.rocketmq.store.GetMessageStatus
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GetMessageStatus {
    /// Java: FOUND
    Found,
    /// Java: NO_MATCHED_MESSAGE（有消息但过滤后为空）
    NoMatchedMessage,
    /// Java: NO_MESSAGE_IN_QUEUE（max == 0 空队列；Java 552-554 行）
    NoMessageInQueue,
    /// Java: OFFSET_OVERFLOW_BADLY
    OffsetOverflowBadly,
    /// Java: OFFSET_OVERFLOW_ONE
    OffsetOverflowOne,
    /// Java: OFFSET_TOO_SMALL
    OffsetTooSmall,
    /// Java: OFFSET_FOUND_NULL（索引越界：getIndexBuffer 返回 null；667 行）
    OffsetFoundNull,
    /// Java: NO_MATCHED_LOGIC_QUEUE（consumeQueue 为空；674 行）
    NoMatchedLogicQueue,
    /// Java: MESSAGE_WAS_REMOVING（索引在、CommitLog 消息已删；628 行）
    MessageWasRemoving,
}

/// 对齐 org.apache.rocketmq.store.GetMessageResult
/// （Java: status/nextBeginOffset/minOffset/maxOffset/suggestPullingFromSlave
/// + bufferTotalSize/messageCount 计数器）
#[derive(Debug, Clone)]
pub struct GetMessageResult {
    pub status: GetMessageStatus,
    pub msg_found_list: Vec<MessageExt>,
    /// Java: nextBeginOffset —— 下次拉取起点
    pub next_begin_offset: i64,
    /// Java: minOffset
    pub min_offset: i64,
    /// Java: maxOffset
    pub max_offset: i64,
    /// Java: suggestPullingFromSlave —— 落后太多建议从 slave 拉
    /// （Java 658-661 行：maxOffsetPy - maxPhyOffsetPulling > memory）
    pub suggest_pulling_from_slave: bool,
    /// Java: bufferTotalSize —— 已收消息字节总数（isTheBatchFull 限流用）
    pub buffer_total_size: i32,
}

// ---------------------------------------------------------------------------
// MessageFilter —— 对齐 org.apache.rocketmq.store.MessageFilter
// （ExpressionMessageFilter 的 TAG 分支；SQL92 仅占位）
// ---------------------------------------------------------------------------

/// 拉取过滤器（对齐 Java `MessageFilter` / `ExpressionMessageFilter`）。
///
/// - TAG：`sub_string == "*"` 全过；否则按 `code_set`（Java:
///   `SubscriptionData#getCodeSet`，tag 字符串 hashCode 集合）
///   比对索引 tagsCode（`codeSet.contains(tagsCode.intValue())`）。
/// - SQL92：Java 经 ConsumeQueueExt 位图（CalcBitMapList）+ commitlog
///   属性二次过滤；std-only 版无扩展文件与表达式引擎，
///   `calc_bitmap_list_match` 先占位返回全过（偏差见该函数注释）。
#[derive(Debug, Clone, Default)]
pub struct MessageFilter {
    /// Java: SubscriptionData#getExpressionType（"TAG" / "SQL92"）
    pub expression_type: String,
    /// Java: SubscriptionData#getSubString（"*" 全订阅）
    pub sub_string: Option<String>,
    /// Java: SubscriptionData#getCodeSet（TAG 允许的 tagsCode 集合）
    pub code_set: HashSet<i32>,
}

impl MessageFilter {
    /// TAG 订阅构造（sub == "*" 全过；否则只过 tags 集合）
    pub fn tag(sub: &str, tags: &[&str]) -> Self {
        Self {
            expression_type: "TAG".to_string(),
            sub_string: Some(sub.to_string()),
            code_set: tags
                .iter()
                .map(|t| crate::common::message::tags_string_to_tags_code(t) as i32)
                .collect(),
        }
    }

    /// SQL92 订阅构造（表达式引擎未移植，占位全过）
    pub fn sql92(sub: &str) -> Self {
        Self {
            expression_type: "SQL92".to_string(),
            sub_string: Some(sub.to_string()),
            code_set: HashSet::new(),
        }
    }

    /// Java: ExpressionMessageFilter#isMatchedByConsumeQueue
    /// （consumequeue 层的 tagsCode / 位图初筛）。
    pub fn is_matched_by_consume_queue(&self, tags_code: Option<i64>) -> bool {
        if self.expression_type == "TAG" || self.expression_type.is_empty() {
            // Java TAG 分支：sub == "*" → true；否则 codeSet.contains(tagsCode)
            if self.sub_string.as_deref() == Some("*") {
                return true;
            }
            if self.sub_string.as_deref().is_none_or(|s| s.is_empty()) {
                return true;
            }
            match tags_code {
                Some(code) => self.code_set.contains(&(code as i32)),
                None => true, // Java: tagsCode 为 null（ext 缺失）时放行由上层判
            }
        } else {
            // SQL92：位图初筛占位全过（偏差见 calc_bitmap_list_match）
            Self::calc_bitmap_list_match()
        }
    }

    /// Java: ExpressionMessageFilter#isMatchedByCommitLog
    /// （commitlog 消息属性的 SQL92 二次过滤；TAG 类型恒 true）。
    pub fn is_matched_by_commit_log(&self, _msg: &MessageExt) -> bool {
        if self.expression_type == "TAG" || self.expression_type.is_empty() {
            return true;
        }
        // SQL92：表达式引擎未移植，占位全过（偏差见 calc_bitmap_list_match）
        Self::calc_bitmap_list_match()
    }

    /// Java: ConsumeQueueExt#CalcBitMapList 位图匹配的占位实现。
    ///
    /// 偏差（上报 deviations）：Java SQL92 在 consumequeue 层经扩展文件
    /// 位图（`isMatchedByConsumeQueue(tagsCode, cqExtUnit)` 查 CalcBitMapList）
    /// 初筛、commitlog 层再按消息属性求值表达式；std-only 版既无
    /// ConsumeQueueExt 文件也无 SQL92 表达式引擎，故恒返回 true
    /// （全过），SQL92 订阅退化为无过滤。
    fn calc_bitmap_list_match() -> bool {
        true
    }
}

// ---------------------------------------------------------------------------
// RunningFlags —— 对齐 org.apache.rocketmq.store.RunningFlags
// ---------------------------------------------------------------------------

/// Java `RunningFlags`（RunningFlags.java 全文件：位段 NOT_READABLE=1、
/// NOT_WRITEABLE=1<<1、WRITE_LOGICS_QUEUE_ERROR=1<<2、
/// WRITE_INDEX_FILE_ERROR=1<<3、DISK_FULL=1<<4）的 std-only 等价。
/// Java `volatile int flagBits` → `AtomicI32`（SeqCst，对齐 volatile 可见性）。
#[derive(Debug, Default)]
pub struct RunningFlags {
    flag_bits: std::sync::atomic::AtomicI32,
}

impl RunningFlags {
    /// Java: RunningFlags.java:21（NOT_READABLE_BIT = 1）
    pub const NOT_READABLE_BIT: i32 = 1;
    /// Java: RunningFlags.java:23（NOT_WRITEABLE_BIT = 1 << 1）
    pub const NOT_WRITEABLE_BIT: i32 = 1 << 1;
    /// Java: RunningFlags.java:25（WRITE_LOGICS_QUEUE_ERROR_BIT = 1 << 2）
    pub const WRITE_LOGICS_QUEUE_ERROR_BIT: i32 = 1 << 2;
    /// Java: RunningFlags.java:27（WRITE_INDEX_FILE_ERROR_BIT = 1 << 3）
    pub const WRITE_INDEX_FILE_ERROR_BIT: i32 = 1 << 3;
    /// Java: RunningFlags.java:29（DISK_FULL_BIT = 1 << 4）
    pub const DISK_FULL_BIT: i32 = 1 << 4;

    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_flag_bits(&self) -> i32 {
        self.flag_bits.load(Ordering::SeqCst)
    }

    /// Java: getAndMakeReadable（41-46 行）
    pub fn get_and_make_readable(&self) -> bool {
        let result = self.is_readable();
        if !result {
            self.flag_bits.fetch_and(!Self::NOT_READABLE_BIT, Ordering::SeqCst);
        }
        result
    }

    /// Java: isReadable（48-54 行）
    pub fn is_readable(&self) -> bool {
        (self.get_flag_bits() & Self::NOT_READABLE_BIT) == 0
    }

    /// Java: getAndMakeNotReadable（56-62 行）
    pub fn get_and_make_not_readable(&self) -> bool {
        let result = self.is_readable();
        if result {
            self.flag_bits.fetch_or(Self::NOT_READABLE_BIT, Ordering::SeqCst);
        }
        result
    }

    /// Java: getAndMakeWriteable（64-70 行）
    pub fn get_and_make_writeable(&self) -> bool {
        let result = self.is_writeable();
        if !result {
            self.flag_bits.fetch_and(!Self::NOT_WRITEABLE_BIT, Ordering::SeqCst);
        }
        result
    }

    /// Java: isWriteable（72-78 行）
    pub fn is_writeable(&self) -> bool {
        (self.get_flag_bits()
            & (Self::NOT_WRITEABLE_BIT
                | Self::WRITE_LOGICS_QUEUE_ERROR_BIT
                | Self::DISK_FULL_BIT
                | Self::WRITE_INDEX_FILE_ERROR_BIT))
            == 0
    }

    /// Java: isCQWriteable（81-87 行）—— 仅忽略 DISK_FULL（CQ 照写）。
    pub fn is_cq_writeable(&self) -> bool {
        (self.get_flag_bits()
            & (Self::NOT_WRITEABLE_BIT
                | Self::WRITE_LOGICS_QUEUE_ERROR_BIT
                | Self::WRITE_INDEX_FILE_ERROR_BIT))
            == 0
    }

    /// Java: getAndMakeNotWriteable（89-95 行）
    pub fn get_and_make_not_writeable(&self) -> bool {
        let result = self.is_writeable();
        if result {
            self.flag_bits.fetch_or(Self::NOT_WRITEABLE_BIT, Ordering::SeqCst);
        }
        result
    }

    /// Java: makeLogicsQueueError（97-99 行）
    pub fn make_logics_queue_error(&self) {
        self.flag_bits.fetch_or(Self::WRITE_LOGICS_QUEUE_ERROR_BIT, Ordering::SeqCst);
    }

    /// Java: makeIndexFileError（对应 makeLogicsQueueError 的 index 版）
    pub fn make_index_file_error(&self) {
        self.flag_bits.fetch_or(Self::WRITE_INDEX_FILE_ERROR_BIT, Ordering::SeqCst);
    }

    /// Java: getAndMakeDiskFull（109-113 行）
    pub fn get_and_make_disk_full(&self) -> bool {
        let result = (self.get_flag_bits() & Self::DISK_FULL_BIT) != Self::DISK_FULL_BIT;
        self.flag_bits.fetch_or(Self::DISK_FULL_BIT, Ordering::SeqCst);
        result
    }

    /// Java: getAndMakeDiskOK（115-119 行）
    pub fn get_and_make_disk_ok(&self) -> bool {
        let result = (self.get_flag_bits() & Self::DISK_FULL_BIT) != Self::DISK_FULL_BIT;
        self.flag_bits.fetch_and(!Self::DISK_FULL_BIT, Ordering::SeqCst);
        result
    }
}

// ---------------------------------------------------------------------------
// StoreCheckpoint —— 对齐 org.apache.rocketmq.store.StoreCheckpoint
// ---------------------------------------------------------------------------

/// Java `StoreCheckpoint`（StoreCheckpoint.java：physic/logics/index 三时间戳，
/// 文件 24 字节 BE 长整，偏移 0/8/16，`shutdown()` 时 flush 落盘）的等价。
/// Java mmap 整页映射 → 此处同文件同布局、仅读写 24 字节（`flush()` 全量写回）。
#[derive(Debug)]
pub struct StoreCheckpoint {
    path: std::path::PathBuf,
    physic_msg_timestamp: AtomicI64,
    logics_msg_timestamp: AtomicI64,
    index_msg_timestamp: AtomicI64,
}

impl StoreCheckpoint {
    /// Java: StoreCheckpoint(scpPath)（48-76 行）—— 文件存在则读回三水位。
    pub fn new(store_path_root_dir: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        let path = store_path_root_dir.as_ref().join("checkpoint");
        let (physic, logics, index) = match std::fs::read(&path) {
            Ok(b) if b.len() >= 24 => (
                i64::from_be_bytes(b[0..8].try_into().map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "checkpoint corrupt")
                })?),
                i64::from_be_bytes(b[8..16].try_into().map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "checkpoint corrupt")
                })?),
                i64::from_be_bytes(b[16..24].try_into().map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "checkpoint corrupt")
                })?),
            ),
            _ => (0, 0, 0),
        };
        Ok(Self {
            path,
            physic_msg_timestamp: AtomicI64::new(physic),
            logics_msg_timestamp: AtomicI64::new(logics),
            index_msg_timestamp: AtomicI64::new(index),
        })
    }

    /// Java: flush()（92-96 行）—— 三水位写回 0/8/16 并 force。
    pub fn flush(&self) {
        let mut buf = [0u8; 24];
        buf[0..8].copy_from_slice(&self.physic_msg_timestamp.load(Ordering::SeqCst).to_be_bytes());
        buf[8..16].copy_from_slice(&self.logics_msg_timestamp.load(Ordering::SeqCst).to_be_bytes());
        buf[16..24].copy_from_slice(&self.index_msg_timestamp.load(Ordering::SeqCst).to_be_bytes());
        if let Some(dir) = self.path.parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        if let Ok(mut f) = std::fs::File::create(&self.path) {
            use std::io::Write;
            let _ = f.write_all(&buf);
            let _ = f.sync_all();
        }
    }

    /// Java: getPhysicMsgTimestamp / setPhysicMsgTimestamp（98-106 行）
    pub fn get_physic_msg_timestamp(&self) -> i64 {
        self.physic_msg_timestamp.load(Ordering::SeqCst)
    }

    pub fn set_physic_msg_timestamp(&self, ts: i64) {
        self.physic_msg_timestamp.store(ts, Ordering::SeqCst);
    }

    /// Java: getLogicsMsgTimestamp / setLogicsMsgTimestamp（108-116 行）
    pub fn get_logics_msg_timestamp(&self) -> i64 {
        self.logics_msg_timestamp.load(Ordering::SeqCst)
    }

    pub fn set_logics_msg_timestamp(&self, ts: i64) {
        self.logics_msg_timestamp.store(ts, Ordering::SeqCst);
    }

    /// Java: getIndexMsgTimestamp / setIndexMsgTimestamp（134-142 行）
    pub fn get_index_msg_timestamp(&self) -> i64 {
        self.index_msg_timestamp.load(Ordering::SeqCst)
    }

    pub fn set_index_msg_timestamp(&self, ts: i64) {
        self.index_msg_timestamp.store(ts, Ordering::SeqCst);
    }

    /// Java: getMinTimestamp（118-127 行）—— `min(physic, logics) - 3000`，钳 ≥0。
    pub fn get_min_timestamp(&self) -> i64 {
        let min = self
            .get_physic_msg_timestamp()
            .min(self.get_logics_msg_timestamp())
            - 1000 * 3;
        min.max(0)
    }

    /// Java: getMinTimestampIndex（128-130 行）
    pub fn get_min_timestamp_index(&self) -> i64 {
        self.get_min_timestamp().min(self.get_index_msg_timestamp())
    }
}

// ---------------------------------------------------------------------------
// DispatchRequest / CommitLogDispatcher ——
// 对齐 DefaultMessageStore#doDispatch 的分发器链
// ---------------------------------------------------------------------------

/// Java `DispatchRequest`（store/DispatchRequest.java 全字段）：reput 扫描
/// 解码出的单条可分发视图。`bitMap`（SQL92 过滤位图）由
/// `CommitLogDispatcherCalcBitMap` 写入（`request.setBitMap(bytes)`）；
/// CQExt 写回未移植前无下游消费（见 `ConsumeQueue::put_message_position_info_wrapper` 注记）。
#[derive(Debug, Clone)]
pub struct DispatchRequest {
    pub topic: String,
    pub queue_id: i32,
    pub commit_log_offset: i64,
    pub msg_size: i32,
    pub tags_code: i64,
    pub store_timestamp: i64,
    pub consume_queue_offset: i64,
    pub keys: String,
    pub uniq_key: Option<String>,
    pub sys_flag: i32,
    pub prepared_transaction_offset: i64,
    /// Java: `DispatchRequest#bitMap`（`setBitMap(bytes)`；SQL92 过滤位图）。
    pub bit_map: Vec<u8>,
    /// Java: `propertiesMap`（KEYS/UNIQ_KEY/TAGS 在此取；SQL92 求值用）。
    /// SQL92 引擎未移植，仅透传保留（`buildIndex` 的 keys/uniq 由专用字段取，
    /// 与 Java `getKeys()/getUniqKey()` 同源）。
    pub properties_map: HashMap<String, String>,
}

/// Java `CommitLogDispatcher`（DefaultMessageStore.java:1544-1550，
/// `dispatch(DispatchRequest)`）—— dispatcherList 双分发器。
/// `request` 取 `&mut`（Java `dispatch` 内可 `setBitMap`，见 `CalcBitMap`）。
pub trait CommitLogDispatcher: Send + Sync {
    fn dispatch(&self, store: &DefaultMessageStore, request: &mut DispatchRequest);
}

/// Java `CommitLogDispatcherBuildConsumeQueue`（1552-1567 行）：
/// NOT/COMMIT → `putMessagePositionInfo`；PREPARED/ROLLBACK → 跳过。
pub struct CommitLogDispatcherBuildConsumeQueue;

impl CommitLogDispatcher for CommitLogDispatcherBuildConsumeQueue {
    fn dispatch(&self, store: &DefaultMessageStore, request: &mut DispatchRequest) {
        let tran_type = message_sys_flag::get_transaction_value(request.sys_flag);
        match tran_type {
            message_sys_flag::TRANSACTION_NOT_TYPE
            | message_sys_flag::TRANSACTION_COMMIT_TYPE => {
                store.put_message_position_info(request)
            }
            _ => {}
        }
    }
}

/// Java `CommitLogDispatcherBuildIndex`（1569-1576 行）：
/// `messageIndexEnable` 开时 `indexService.buildIndex(request)`。
pub struct CommitLogDispatcherBuildIndex;

impl CommitLogDispatcher for CommitLogDispatcherBuildIndex {
    fn dispatch(&self, store: &DefaultMessageStore, request: &mut DispatchRequest) {
        if store.config.message_index_enable {
            store.index_service.lock().unwrap().build_index(
                &request.topic,
                if request.keys.is_empty() {
                    None
                } else {
                    Some(request.keys.as_str())
                },
                request.uniq_key.as_deref(),
                request.commit_log_offset,
                request.store_timestamp,
            );
            store
                .store_checkpoint
                .lock()
                .unwrap()
                .set_index_msg_timestamp(request.store_timestamp);
        }
    }
}

// ---------------------------------------------------------------------------
// CommitLogDispatcherCalcBitMap —— 对齐 broker/filter/CommitLogDispatcherCalcBitMap.java
// ---------------------------------------------------------------------------

/// Java `ConsumerFilterData` 在位图计算侧的最小视图（`getTopic` 命中后的单条：
/// 编译表达式 + bloom 数据）。
/// 调用方（`ConsumerFilterManager` 对等物）按 topic 提供本表。
#[derive(Debug, Clone)]
pub struct BitmapFilterEntry {
    /// `SubscriptionData#getExpressionType`（`"TAG"` / `"SQL92"`）。
    pub expression_type: String,
    /// 表达式原文（SQL92；TAG 下 `"*"` 全过）。
    pub expression: String,
    /// Java: `filterData.getBloomFilterData()`（`bloomFilter.hashTo` 的位源；
    /// 调用方预哈希为全宽字节，见 [`CommitLogDispatcherCalcBitMap`] 偏差注记）。
    pub bloom_bytes: Vec<u8>,
}

/// Java `ConsumerFilterManager#get(topic)` 的调用方驱动对等物
/// （`ConsumerFilterManager` 本体未移植；SQL92 求值复用 `common::filter` 真引擎）。
pub trait BitmapFilterSource: Send + Sync {
    /// Java: `consumerFilterManager.get(request.getTopic())`（空/缺 → 空表）。
    fn bitmap_filters_for(&self, topic: &str) -> Vec<BitmapFilterEntry>;
}

/// Java `org.apache.rocketmq.broker.filter.CommitLogDispatcherCalcBitMap`
/// （`dispatch(DispatchRequest)`：`enableCalcFilterBitMap` 关即返；
/// 无过滤数据即返；逐条 `compiledExpression.evaluate(MessageEvaluationContext(props))`，
/// 命中则 `bloomFilter.hashTo(bloomData, filterBitMap)`；`request.setBitMap(bytes)`；
/// 单条耗时 ≥1ms 记 warn，全程异常记 error 继续）。
///
/// DEVIATIONS:
/// - 位图宽 `m`（Java `bloomFilter.getM()`）取各条目 `bloom_bytes` 最大长（调用方
///   预哈希为等宽字节时与 Java 等价；`hashTo` 只置位，逐条 OR ≡ 顺序 hashTo）。
/// - 求值异常（编译/求值失败）记 `eprintln!` 后继续（Java `log.error` + continue）。
/// - TAG 非 `"*"` 表达式：TAG 编译语义未移植，按 SQL 编译尝试，失败即跳过
///   （`"*"`/空恒 true，与 `SUB_ALL` 语义一致）。
/// - 未挂载到 `do_dispatch` 的默认链（`dispatcherList` 在 Java 由 broker 组装时追加；
///   `do_dispatch` 保留双分发器，调用方显式挂载本分发器，见测试）。
pub struct CommitLogDispatcherCalcBitMap<S: BitmapFilterSource> {
    /// Java: `brokerConfig.isEnableCalcFilterBitMap()`。
    pub enable_calc_filter_bitmap: bool,
    /// Java: `consumerFilterManager`（`get` + bloom `hashTo` 的调用方实现）。
    pub filter_source: std::sync::Arc<S>,
}

impl<S: BitmapFilterSource> CommitLogDispatcherCalcBitMap<S> {
    /// 构造（Java: `CommitLogDispatcherCalcBitMap(brokerConfig, consumerFilterManager)`）。
    pub fn new(enable_calc_filter_bitmap: bool, filter_source: std::sync::Arc<S>) -> Self {
        Self {
            enable_calc_filter_bitmap,
            filter_source,
        }
    }

    /// 单条目求值（Java: `filterData.getCompiledExpression().evaluate(context)`）。
    fn entry_matched(entry: &BitmapFilterEntry, properties: &HashMap<String, String>) -> bool {
        if entry.expression_type == "TAG" || entry.expression_type.is_empty() {
            if entry.expression == "*" || entry.expression.is_empty() {
                return true;
            }
        }
        match crate::common::filter::compile(&entry.expression) {
            Ok(filter) => match crate::common::filter::evaluate(&filter, properties) {
                Ok(matched) => matched,
                Err(e) => {
                    eprintln!("Calc filter bit map error! {}", e);
                    false
                }
            },
            Err(e) => {
                eprintln!("Calc filter bit map error! {}", e);
                false
            }
        }
    }
}

impl<S: BitmapFilterSource> CommitLogDispatcher for CommitLogDispatcherCalcBitMap<S> {
    fn dispatch(&self, _store: &DefaultMessageStore, request: &mut DispatchRequest) {
        if !self.enable_calc_filter_bitmap {
            return;
        }
        let entries = self.filter_source.bitmap_filters_for(&request.topic);
        if entries.is_empty() {
            return;
        }
        let width = entries.iter().map(|e| e.bloom_bytes.len()).max().unwrap_or(0);
        let mut bitmap = vec![0u8; width];
        for entry in &entries {
            if entry.bloom_bytes.is_empty() {
                eprintln!("[BUG] Consumer in filter manager has no bloom data!");
                continue;
            }
            if Self::entry_matched(entry, &request.properties_map) {
                for (i, byte) in entry.bloom_bytes.iter().enumerate() {
                    bitmap[i] |= byte;
                }
            }
        }
        request.bit_map = bitmap;
    }
}

// ---------------------------------------------------------------------------
// DefaultMessageStore
// ---------------------------------------------------------------------------

pub struct DefaultMessageStore {
    pub config: MessageStoreConfig,
    /// Java: DefaultMessageStore#commitLog
    pub commit_log: CommitLog,
    /// Java: consumeQueueTable: ConcurrentHashMap<topic, ConcurrentMap<queueId, ConsumeQueue>>
    consume_queue_table: Mutex<HashMap<String, HashMap<i32, Arc<Mutex<ConsumeQueue>>>>>,
    /// 分发游标（Java: ReputMessageService#reputFromOffset）
    reput_from_offset: Mutex<i64>,
    /// Java: scheduleMessageService —— dispatch 的延迟消息 tagsCode
    /// 改写与投递线程共用同一延迟级别表；Mutex 对应 Java 的
    /// ConcurrentHashMap 内部并发（投递线程与请求线程共享）。
    /// A6a 单实例装配：DefaultMessageStore 持有唯一的
    /// `ScheduleMessageService`，`CommitLog` 仅保留只读引用
    /// （`set_schedule_service` 注入同一 `Arc`；Java: CommitLog 经
    /// defaultMessageStore 间接持有同一服务，无自有实例）。
    /// 内部 `.lock()` 调用形状不变（`Arc` 解引用到 `Mutex`）。
    pub schedule_message_service: Arc<Mutex<ScheduleMessageService>>,
    /// Java: DefaultMessageStore#shutdown（volatile boolean，初始 true；
    /// `start()` 置 false，`shutdown()` 置 true。门控 put/get，
    /// DefaultMessageStore.java:109/397-400/526-534 行）。
    /// std-only 无后台线程，恒可写；`load()` 尾置 false（对齐 `start()` 语义），
    /// `shutdown()` 置 true。
    shutdown: AtomicBool,
    /// Java: DefaultMessageStore#runningFlags（113 行）—— 读写门控位段。
    running_flags: RunningFlags,
    /// Java: DefaultMessageStore#storeCheckpoint（111 行）—— 宕机恢复水位。
    store_checkpoint: Mutex<StoreCheckpoint>,
    /// Java: DefaultMessageStore#indexService（`new IndexService(this)`）——
    /// `CommitLogDispatcherBuildIndex` 的 feeding 目标
    ///（DefaultMessageStore.java:1569-1576 行）。
    index_service: Mutex<IndexService>,
    /// Java: DefaultMessageStore#recoverTopicQueueTable 1446-1458 行的
    /// `table`（topic-queueId → maxOffsetInQueue），启动恢复时重建。
    /// 偏差：Java 把它 `setTopicQueueTable` 进 CommitLog 供 reput 续写
    /// queueOffset；本移植 dispatch 按 ConsumeQueue 长度推导 queueOffset，
    /// 该表仅保留作恢复观测量（解决"重启 offset 从 0 重编"的断言依据）。
    topic_queue_table: Mutex<HashMap<String, i64>>,
    /// Java: `CleanConsumeQueueService#lastPhysicalMinOffset`（1796 行）——
    /// CQ 过期 janitor 的推进水位：`commitLog.getMinOffset()` 未推进时跳过
    /// 全量扫描（DefaultMessageStore.java:1807-1829）。
    last_physical_min_offset: AtomicI64,
    /// Java: DefaultMessageStore#storeStatsService（93 行
    /// `this.storeStatsService = new StoreStatsService()`）—— put/get 计数
    /// 与 28 getBrokerRuntimeInfo 的 base 13 键源。
    pub store_stats_service: Arc<StoreStatsService>,
}

// ---------------------------------------------------------------------------
// 批量限流 / 在盘判定常量
// （MessageStoreConfig 在 commit_log.rs 内、按任务分工不可动，
// 故 Java MessageStoreConfig 默认值在此以关联常量固化，偏差已注）
// ---------------------------------------------------------------------------

/// Java: MessageStoreConfig#getMaxTransferBytesOnMessageInMemory 默认 1024*256
const MAX_TRANSFER_BYTES_ON_MESSAGE_IN_MEMORY: i32 = 1024 * 256;
/// Java: MessageStoreConfig#getMaxTransferCountOnMessageInMemory 默认 32
const MAX_TRANSFER_COUNT_ON_MESSAGE_IN_MEMORY: usize = 32;
/// Java: MessageStoreConfig#getMaxTransferBytesOnMessageInDisk 默认 1024*64
const MAX_TRANSFER_BYTES_ON_MESSAGE_IN_DISK: i32 = 1024 * 64;
/// Java: MessageStoreConfig#getMaxTransferCountOnMessageInDisk 默认 8
const MAX_TRANSFER_COUNT_ON_MESSAGE_IN_DISK: usize = 8;
/// Java: MessageStoreConfig#getAccessMessageInMemoryMaxRatio 默认 40（%）
const ACCESS_MESSAGE_IN_MEMORY_MAX_RATIO: f64 = 40.0;
/// Java: StoreUtil#TOTAL_PHYSICAL_MEMORY_SIZE（本机物理内存）。
/// 偏差：std-only 无可移植物理内存查询，按 8 GiB 固定估算；
/// 仅影响"在盘/在内存"限流阈值二选一，不影响线格式。
const TOTAL_PHYSICAL_MEMORY_SIZE: i64 = 8 * 1024 * 1024 * 1024;

impl DefaultMessageStore {
    /// Java: new DefaultMessageStore(config, ...)
    pub fn new(config: MessageStoreConfig) -> Self {
        let mut commit_log = CommitLog::new(config.clone());
        // A6a 单实例装配：唯一的 ScheduleMessageService 归 DMS 持有，
        // CommitLog 只读引用注入同一 Arc（消除双实例分裂）。
        let mut schedule_message_service = ScheduleMessageService::new(
            crate::store::schedule::DEFAULT_MESSAGE_DELAY_LEVEL,
        );
        schedule_message_service.set_store_root_dir(config.store_path_root_dir.clone());
        let schedule_message_service = Arc::new(Mutex::new(schedule_message_service));
        commit_log.set_schedule_service(schedule_message_service.clone());
        // Java: StorePathConfigHelper.getStorePathIndex(root) = <root>/index。
        let index_service = Mutex::new(IndexService::with_defaults(
            &config
                .store_path_root_dir
                .join("index")
                .to_string_lossy(),
        ));
        // Java: new StoreCheckpoint(getStoreCheckpoint(root)) —— 文件缺失得全 0。
        let store_checkpoint = Mutex::new(
            StoreCheckpoint::new(&config.store_path_root_dir).unwrap_or_else(|_| {
                StoreCheckpoint {
                    path: config.store_path_root_dir.join("checkpoint"),
                    physic_msg_timestamp: AtomicI64::new(0),
                    logics_msg_timestamp: AtomicI64::new(0),
                    index_msg_timestamp: AtomicI64::new(0),
                }
            }),
        );
        Self {
            config,
            commit_log,
            consume_queue_table: Mutex::new(HashMap::new()),
            reput_from_offset: Mutex::new(0),
            schedule_message_service,
            topic_queue_table: Mutex::new(HashMap::new()),
            last_physical_min_offset: AtomicI64::new(0),
            shutdown: AtomicBool::new(true),
            running_flags: RunningFlags::new(),
            store_checkpoint,
            index_service,
            // Java: DefaultMessageStore.java:93 行 new StoreStatsService()。
            store_stats_service: Arc::new(StoreStatsService::new()),
        }
    }

    /// Java: DefaultMessageStore#getRunningFlags（门控位段只读入口）。
    pub fn running_flags(&self) -> &RunningFlags {
        &self.running_flags
    }

    /// Java: DefaultMessageStore#getStoreCheckpoint（恢复水位读写入口）。
    pub fn store_checkpoint(&self) -> &Mutex<StoreCheckpoint> {
        &self.store_checkpoint
    }

    /// Java: DefaultMessageStore#getIndexService。
    pub fn index_service(&self) -> &Mutex<IndexService> {
        &self.index_service
    }

    /// Java: DefaultMessageStore#getStoreStatsService
    ///（DefaultMessageStore.java:353-355 行）—— 28 getBrokerRuntimeInfo 的
    /// brokerStats 构造源（BrokerStats.java:37-39）。
    pub fn store_stats_service(&self) -> &Arc<StoreStatsService> {
        &self.store_stats_service
    }

    /// Java: `StorePathConfigHelper#getAbortFile(root)`（StorePathConfigHelper.java:39-40）
    /// —— `<root>/abort`。`start()` 尾创建（DefaultMessageStore.java:295），
    /// 正常 `shutdown()` 删（330 行）；异常退出残留，`load()` 以
    /// `!isTempFileExist()` 判定 `lastExitOK`（189/1358-1362 行）。
    /// std-only `load()` 兼 `start()` 职责（尾置 `shutdown = false`），
    /// abort 创建点随 load 落盘。
    pub fn abort_file_path(&self) -> std::path::PathBuf {
        self.config.store_path_root_dir.join("abort")
    }

    /// Java: load() —— 恢复 CommitLog；按磁盘目录重建 consume_queue_table
    /// （对齐 Java recoverConsumeQueue：扫描 consumequeue/<topic>/<queueId>）
    /// Java: `load()` 189-204 行 —— `lastExitOK = !isTempFileExist()` 后
    /// `commitLog.load()`、`loadConsumeQueue()`、`indexService.load(lastExitOK)`、
    /// `recover(lastExitOK)`（正常 `recoverNormally` / 异常 `recoverAbnormally`，
    /// 1401-1408 行）。
    pub fn load(&mut self) -> std::io::Result<()> {
        let last_exit_ok = !self.abort_file_path().exists();
        self.commit_log.load_with_last_exit_ok(last_exit_ok)?;
        let cq_root = self.config.consume_queue_store_path();
        if cq_root.exists() {
            for topic_entry in std::fs::read_dir(&cq_root)? {
                let topic_dir = topic_entry?.path();
                if !topic_dir.is_dir() {
                    continue;
                }
                let topic = topic_dir
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default()
                    .to_string();
                for q_entry in std::fs::read_dir(&topic_dir)? {
                    let q_dir = q_entry?.path();
                    if !q_dir.is_dir() {
                        continue;
                    }
                    let queue_id: i32 = q_dir
                        .file_name()
                        .and_then(|n| n.to_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    let cq = ConsumeQueue::new(
                        &topic,
                        queue_id,
                        &self.config.store_path_root_dir,
                        self.config.clone(),
                    );
                    cq.load()?;
                    cq.recover();
                    self.consume_queue_table
                        .lock()
                        .unwrap()
                        .entry(topic.clone())
                        .or_default()
                        .insert(queue_id, Arc::new(Mutex::new(cq)));
                }
            }
        }
        // Java: DefaultMessageStore#recover 1410 行 → recoverTopicQueueTable()：
        // 从各 ConsumeQueue 的 max 恢复 topic_queue_table，并按 commitlog
        // 最小物理偏移 correctMinOffset（解决重启 offset 从 0 重编）。
        self.recover_topic_queue_table();
        // A6a: Java `ScheduleMessageService#load` 尾段 `correctDelayOffset()`
        // （ScheduleMessageService.java:177-207）——落盘 offsetTable 按各 level
        // SCHEDULE CQ 的 [minOffset, maxOffset] 钳位。CQ 就绪点在此（load 尾），
        // 故在此补调（`CommitLog::load` 调的 `schedule.load()` 只做文件+解析，
        // 见该处注释；CQ 边界需 consume_queue_table，此处才具备）。
        {
            let svc = self.schedule_message_service.clone();
            let mut svc = svc.lock().unwrap();
            svc.correct_delay_offset(|queue_id| {
                use crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC;
                let cq = self.find_consume_queue(RMQ_SYS_SCHEDULE_TOPIC, queue_id);
                let g = cq.lock().unwrap();
                Some((g.min_offset_in_queue(), g.max_offset_in_queue()))
            });
        }
        // Java: CommitLog#recoverNormally/recoverAbnormally 尾段
        //（CommitLog.java:240-244/518-522 行）：
        // `if (maxPhyOffsetOfConsumeQueue >= processOffset)
        //  truncateDirtyLogicFiles(processOffset)` —— CQ 落后于被截断的
        // CommitLog 时清掉越界索引单元。本移植 recover 在 CommitLog::load 内
        // 完成（无 DMS 回调），此处 load 尾补调（CQ 此时已就绪）。
        let process_offset = self.commit_log.get_max_offset();
        let mut max_phy_offset_of_cq = 0i64;
        {
            let table = self.consume_queue_table.lock().unwrap();
            for queues in table.values() {
                for cq in queues.values() {
                    max_phy_offset_of_cq = max_phy_offset_of_cq
                        .max(cq.lock().unwrap().max_physic_offset());
                }
            }
        }
        if max_phy_offset_of_cq >= process_offset {
            self.truncate_dirty_logic_files(process_offset);
        }
        // Java: DefaultMessageStore#start() 尾 `this.shutdown = false`
        //（DefaultMessageStore.java:284-286 行）。std-only 无后台线程，
        // load 成功即上线（门控 put/get 放行）。
        self.shutdown.store(false, Ordering::SeqCst);
        // Java: `DefaultMessageStore#start` 尾 `createTempFile()`（295 行）——
        // 上线即落 abort 文件；正常 `shutdown()` 再删（330 行），异常退出
        // 残留供下次 `load()` 选异常恢复。缺文件（首启）外的落盘失败不阻断
        // 上线（Java `createTempFile` 抛 IOException 会中断 start；此处
        // load 已成功，降级忽略并继续，偏差已注）。
        let _ = std::fs::create_dir_all(&self.config.store_path_root_dir);
        let _ = std::fs::write(self.abort_file_path(), b"");
        Ok(())
    }

    /// Java: DefaultMessageStore#truncateDirtyLogicFiles(long phyOffset)
    ///（172-179 行）—— 逐队列 `logic.truncateDirtyLogicFiles(phyOffset)`。
    pub fn truncate_dirty_logic_files(&self, phy_offset: i64) {
        let table = self.consume_queue_table.lock().unwrap();
        for queues in table.values() {
            for logic in queues.values() {
                logic.lock().unwrap().truncate_dirty(phy_offset);
            }
        }
    }

    /// Java: `CleanConsumeQueueService#deleteExpiredFiles`
    ///（DefaultMessageStore.java:1807-1829 行）—— `minOffset =
    /// commitLog.getMinOffset()` 推进（`> lastPhysicalMinOffset`）时逐队列
    /// `logic.deleteExpiredFile(minOffset)`（底层即
    /// `MappedFileQueue#deleteExpiredFileByOffset`），返回删除文件总数。
    /// std-only 无后台 ServiceThread：宿主按需调用本 janitor（Java 服务线程
    /// 按 `deleteConsumeQueueFilesInterval` 调度的同步等价）。
    /// 偏差：`indexService.deleteExpiredFile(minOffset)`（1828 行）无对等实现
    /// （IndexService 为内存占位，无文件链表可删），此处省略；
    /// `deleteLogicsFilesInterval` 睡眠（1818-1824 行）为线程让步，
    /// 同步调用无意义，省略；`cleanExpiredConsumerQueue`（1043-1091 行，
    /// 整 topic 销毁）与 commitlog 时间/空间保留删除（`CleanCommitLogService`
    /// 1599-1655 行，需文件时间戳与磁盘水位策略）一并延期：std-only 无
    /// commitlog 文件删除入口，`getMinOffset()` 恒为首文件起点，
    /// 误删风险高于收益，见 deviations。
    pub fn clean_expired_consume_queue_files(&self) -> i32 {
        let min_offset = self.commit_log.get_min_offset();
        if min_offset <= self.last_physical_min_offset.load(Ordering::SeqCst) {
            return 0;
        }
        self.last_physical_min_offset
            .store(min_offset, Ordering::SeqCst);
        let table = self.consume_queue_table.lock().unwrap();
        let mut total = 0i32;
        for queues in table.values() {
            for cq in queues.values() {
                total += cq.lock().unwrap().delete_expired_file(min_offset);
            }
        }
        total
    }

    /// Java: DefaultMessageStore#recoverTopicQueueTable()（1446-1458 行）
    ///
    /// 遍历 consumeQueueTable：`table.put(topic-queueId, maxOffsetInQueue)`，
    /// `logic.correctMinOffset(commitLog.getMinOffset())`。
    /// 偏差：commitLog.setTopicQueueTable 无 Rust 对应入口
    /// （CommitLog 归属其它任务文件），表存在本 store 内。
    pub fn recover_topic_queue_table(&self) {
        let min_phy_offset = self
            .commit_log
            .get_mapped_files()
            .first()
            .map(|f| f.file_from_offset)
            .unwrap_or(0);
        let table = self.consume_queue_table.lock().unwrap();
        let mut rebuilt = HashMap::new();
        for queues in table.values() {
            for cq in queues.values() {
                let g = cq.lock().unwrap();
                rebuilt.insert(format!("{}-{}", g.topic(), g.queue_id()), g.max_offset_in_queue());
                g.correct_min_offset(min_phy_offset);
            }
        }
        *self.topic_queue_table.lock().unwrap() = rebuilt;
    }

    /// recoverTopicQueueTable 重建的 topic-queueId → maxOffset 快照
    /// （重启恢复观测；Java 版存在 CommitLog#topicQueueTable 内）。
    pub fn topic_queue_table(&self) -> HashMap<String, i64> {
        self.topic_queue_table.lock().unwrap().clone()
    }

    /// Java: findConsumeQueue(topic, queueId) —— get-or-create
    fn find_consume_queue(&self, topic: &str, queue_id: i32) -> Arc<Mutex<ConsumeQueue>> {
        self.consume_queue_table
            .lock()
            .unwrap()
            .entry(topic.to_string())
            .or_default()
            .entry(queue_id)
            .or_insert_with(|| {
                let cq = ConsumeQueue::new(
                    topic,
                    queue_id,
                    &self.config.store_path_root_dir,
                    self.config.clone(),
                );
                let _ = cq.load();
                Arc::new(Mutex::new(cq))
            })
            .clone()
    }

    /// Java: DefaultMessageStore#checkStoreStatus（397-424 行）——
    /// shutdown → SERVICE_NOT_AVAILABLE；SLAVE → SERVICE_NOT_AVAILABLE；
    /// !isWriteable → SERVICE_NOT_AVAILABLE；OSPageCacheBusy → OS_PAGECACHE_BUSY。
    fn check_store_status(&self) -> PutMessageStatus {
        if self.shutdown.load(Ordering::SeqCst) {
            return PutMessageStatus::ServiceNotAvailable;
        }
        if self.config.broker_role == BrokerRole::Slave {
            return PutMessageStatus::ServiceNotAvailable;
        }
        if !self.running_flags.is_writeable() {
            return PutMessageStatus::ServiceNotAvailable;
        }
        if self.is_os_page_cache_busy() {
            return PutMessageStatus::OsPageCacheBusy;
        }
        PutMessageStatus::Ok
    }

    /// Java: DefaultMessageStore#checkMessage（364-375 行）——
    /// `topic.length() > Byte.MAX_VALUE`(127) 或
    /// `propertiesString.length() > Short.MAX_VALUE`(32767) → MESSAGE_ILLEGAL。
    /// `String.length()` 为 UTF-16 单元数；此处 `encode_utf16().count()` 对齐
    ///（BMP 内与 `chars()` 等值，astral 字符多计一位；旧 `chars()` 计数会
    /// 放行超限 topic/属性串，后续 `put((byte) topicLength)` / `putShort`
    /// 截断回绕损坏帧）。
    /// 属性串取 `bytes_props`（`messageProperties2String` 编码态）解码计数。
    fn check_message(&self, inner: &MessageExtBrokerInner) -> PutMessageStatus {
        if inner.message_ext.message.topic.encode_utf16().count() > i8::MAX as usize {
            return PutMessageStatus::MessageIllegal;
        }
        let props_len = String::from_utf8_lossy(&inner.bytes_props).encode_utf16().count();
        if props_len > i16::MAX as usize {
            return PutMessageStatus::MessageIllegal;
        }
        PutMessageStatus::Ok
    }

    /// Java: DefaultMessageStore#checkMessages（377-390 行）—— 批量前置校验：
    /// topic 超限 → MESSAGE_ILLEGAL；拼接体总长 > maxMessageSize → MESSAGE_ILLEGAL。
    /// topic 计数同为 UTF-16 单元（`String#length`），`encode_utf16()` 对齐。
    fn check_messages(&self, batch: &MessageExtBatch) -> PutMessageStatus {
        if batch.topic.encode_utf16().count() > i8::MAX as usize {
            return PutMessageStatus::MessageIllegal;
        }
        let total: usize = batch.bodies.iter().map(|b| b.len()).sum();
        if total > self.config.max_message_size {
            return PutMessageStatus::MessageIllegal;
        }
        PutMessageStatus::Ok
    }

    /// Java: DefaultMessageStore#isOSPageCacheBusy（522-528 行）——
    /// `diff = now - beginTimeInLock; diff < 10_000_000 && diff > timeoutMills`。
    /// 非临界区 begin 恒 0 → diff 巨大 → false（与 Java 同值）。
    pub fn is_os_page_cache_busy(&self) -> bool {
        let begin = self.commit_log.begin_time_in_lock();
        let diff = crate::common::message::now_millis() - begin;
        diff < 10_000_000 && diff > self.config.os_page_cache_busy_timeout_mills
    }

    /// Java: putMessage(MessageExtBrokerInner)（440-458 行，经 asyncPutMessage
    /// 425-438 行门控）：checkStoreStatus → checkMessage → commitLog 落盘。
    /// std-only 同步形态（`async` 层无运行时，直接返回结果）。
    pub fn put_message(
        &self,
        inner: &mut MessageExtBrokerInner,
    ) -> super::commit_log::PutMessageResult {
        let store_status = self.check_store_status();
        if store_status != PutMessageStatus::Ok {
            return super::commit_log::PutMessageResult::failed(store_status);
        }
        if self.check_message(inner) == PutMessageStatus::MessageIllegal {
            return super::commit_log::PutMessageResult::failed(PutMessageStatus::MessageIllegal);
        }
        // Java: DefaultMessageStore.java:430-448 行 asyncPutMessage 计时形态
        //（`System.nanoTime` → elapsedTime；此处 us 静态测得，分桶 <10/<50/...
        // 阈值同源）。Java :442 行 ok 分支 `setPutMessageEntireTimeMax` +
        // topic 统计（StoreStatsService#recordPutMessage 收敛面，stats.rs:131）。
        let begin_time_us = crate::common::message::now_micros();
        let result = self.commit_log.put_message(inner);
        let elapsed_time_us = crate::common::message::now_micros() - begin_time_us;
        // Java: DefaultMessageStore.java:442-445 行
        // `putOK ? setPutMessageEntireTimeMax : getPutMessageFailedTimes().increment()`。
        if result.status == PutMessageStatus::Ok {
            self.store_stats_service.record_put_message(
                &inner.message_ext.message.topic,
                inner.message_ext.message.body.len() as u64,
                elapsed_time_us,
            );
        } else {
            self.store_stats_service.add_put_failed(1);
        }
        // Java flush 路径（CommitLog.java:1097/1212 行，
        // GroupCommit/FlushRealTime 取 `mappedFileQueue.getStoreTimestamp()`
        // 置 `physicMsgTimestamp`）：std-only 无后台刷盘线程，put 内联
        // flush(0) 已持久化，此处成功即推进 physic 水位（同值语义）。
        if result.status == PutMessageStatus::Ok {
            self.store_checkpoint
                .lock()
                .unwrap()
                .set_physic_msg_timestamp(result.store_timestamp);
        }
        result
    }

    /// Java: putMessages(MessageExtBatch)（经 asyncPutMessages 460-477 行门控）：
    /// checkStoreStatus → checkMessages → commitLog 批量落盘。
    /// Java: `CommitLog#asyncPutMessages` 800-803 行 —— MESSAGE_SIZE_EXCEEDED /
    /// PROPERTIES_SIZE_EXCEEDED（含批属性超限预检）统一映射 MESSAGE_ILLEGAL。
    pub fn put_messages(
        &self,
        batch: &mut MessageExtBatch,
    ) -> super::commit_log::PutMessageResult {
        let store_status = self.check_store_status();
        if store_status != PutMessageStatus::Ok {
            return super::commit_log::PutMessageResult::failed(store_status);
        }
        if self.check_messages(batch) == PutMessageStatus::MessageIllegal {
            return super::commit_log::PutMessageResult::failed(PutMessageStatus::MessageIllegal);
        }
        let result = self.commit_log.put_messages(batch);
        // Java: DefaultMessageStore.java:472 行 asyncPutMessages 同款统计
        //（批路径成功面 `putMessageExecutedTimesTotal` 收敛同一 topic 累加表，
        // 失败面 :482 行 `putMessageFailedTimes` 累加；批整体成败为判别面）。
        if result.status == PutMessageStatus::Ok {
            self.store_stats_service
                .record_put_message(&batch.topic, 0, 0);
        } else {
            self.store_stats_service.add_put_failed(1);
        }
        // Java 800-803 行映射在 DMS 层的收口：批属性超限预检回
        // PROPERTIES_SIZE_EXCEEDED 时折为 MESSAGE_ILLEGAL（单路径同款映射
        // 已在 `CommitLog#put_message` 预检内完成，此处仅收批量口）。
        if result.status == PutMessageStatus::PropertiesSizeExceeded {
            return super::commit_log::PutMessageResult::failed(PutMessageStatus::MessageIllegal);
        }
        if result.status == PutMessageStatus::Ok {
            self.store_checkpoint
                .lock()
                .unwrap()
                .set_physic_msg_timestamp(result.store_timestamp);
        }
        result
    }

    /// Java: DefaultMessageStore#doDispatch(DispatchRequest)（1493-1497 行）——
    /// 顺序跑 `dispatcherList`（BuildConsumeQueue + BuildIndex + CalcBitMap 挂载位）。
    pub fn do_dispatch(&self, req: &mut DispatchRequest) {
        CommitLogDispatcherBuildConsumeQueue.dispatch(self, req);
        CommitLogDispatcherBuildIndex.dispatch(self, req);
    }

    /// Java: DefaultMessageStore#putMessagePositionInfo(DispatchRequest)
    ///（1499-1502 行）+ `ConsumeQueue#putMessagePositionInfoWrapper` 的落盘段
    ///（ConsumeQueue.java:379-397 行）：CQ 单元写 + `logicsMsgTimestamp` 推进；
    /// SLAVE 时同步推进 `physicMsgTimestamp`（ConsumeQueue.java:399-402 行）。
    /// 总失败（CQ 不可写/30 次写满）→ `runningFlags.makeLogicsQueueError()`
    ///（ConsumeQueue.java:421 行）。
    pub fn put_message_position_info(&self, request: &DispatchRequest) {
        let cq = self.find_consume_queue(&request.topic, request.queue_id);
        // Java: putMessagePositionInfoWrapper 前的重复分发幂等：queueOffset <
        // 已有单元数的消息已在盘上（重启 reput 全量重扫依赖此去重）。
        let already = {
            let g = cq.lock().unwrap();
            request.consume_queue_offset < g.max_offset_in_queue()
        };
        if already {
            return;
        }
        let ok = cq.lock().unwrap().put_message_position_info_wrapper(
            request.tags_code,
            request.commit_log_offset,
            request.msg_size,
            self.running_flags.is_cq_writeable(),
        );
        if ok {
            let ckpt = self.store_checkpoint.lock().unwrap();
            if self.config.broker_role == BrokerRole::Slave {
                ckpt.set_physic_msg_timestamp(request.store_timestamp);
            }
            ckpt.set_logics_msg_timestamp(request.store_timestamp);
        } else {
            self.running_flags.make_logics_queue_error();
        }
    }

    /// Java: ReputMessageService#doReput 的同步 stand-in。
    ///
    /// 从 reputFromOffset 扫描 CommitLog，解码每条消息，为它的
    /// (topic, queueId) ConsumeQueue 追加索引单元（DispatchRequest 的
    /// tagsCode / commitLogOffset / size 三元组）。推进游标，天然不重复分发。
    pub fn dispatch_commit_log(&self) {
        let max = self.commit_log.get_max_offset();
        let mut reput = self.reput_from_offset.lock().unwrap();
        let mut pos = *reput;

        // 逐文件逐消息扫描（Java: reput 线程按 maxOffset 增量扫描 CommitLog）
        let files = self.commit_log.get_mapped_files();
        for f in files {
            if f.file_from_offset + f.file_size() as i64 <= pos {
                continue; // 整文件已分发过
            }
            let mut in_file = if pos > f.file_from_offset {
                (pos - f.file_from_offset) as usize
            } else {
                0
            };
            while in_file + 4 <= f.file_size() && (f.file_from_offset + in_file as i64) < max {
                let len_bytes = match f.read_bytes(in_file, 4) {
                    Ok(b) => b,
                    Err(_) => break,
                };
                let len = i32::from_be_bytes(len_bytes[0..4].try_into().unwrap()) as usize;
                if len == 0 {
                    break; // 文件预分配的未写区（空洞）
                }
                if in_file + len > f.file_size() {
                    break; // 半条消息
                }
                let raw: Vec<u8> = match f.read_bytes(in_file, len) {
                    Ok(b) => b,
                    Err(_) => break,
                };
                if let Some(msg) = MessageDecoder::decode(&raw) {
                    // Java: ReputMessageService#doReput 构造 DispatchRequest
                    //（DefaultMessageStore 1482-1491 行），再 doDispatch 跑双分发器
                    //（NOT/COMMIT 建 CQ，PREPARED/ROLLBACK 跳过，1552-1567 行；
                    // 半/op 消息落盘时 sysFlag 已为 NOT（bridge 改写），不受影响）。
                    // （与 MessageExtBrokerInner#tagsCode 同源；无 TAGS 属性时为 0）。
                    // 索引单元第 3 个字段是 TAGSCODE_HASH，不是 queueOffset。
                    let mut tags_code = msg
                        .properties
                        .get(crate::common::message::message_const::PROPERTY_TAGS)
                        .map(|t| crate::common::message::tags_string_to_tags_code(t))
                        .unwrap_or(0);

                    // Java: Timing message processing（CommitLog 4.9.2
                    // checkMessageAndReturnSize 内，构造 DispatchRequest 前）：
                    //   if (RMQ_SYS_SCHEDULE_TOPIC.equals(topic) && t != null) {
                    //     int delayLevel = Integer.parseInt(t);
                    //     if (delayLevel > maxDelayLevel) delayLevel = maxDelayLevel;
                    //     if (delayLevel > 0)
                    //       tagsCode = computeDeliverTimestamp(delayLevel, storeTimestamp);
                    //   }
                    // —— SCHEDULE topic 的 ConsumeQueue 单元第 3 槽写的不是
                    //    tag 哈希而是投递时间戳，ScheduleMessageService 依此判断到期。
                    if msg.topic == crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC {
                        if let Some(t) = msg
                            .properties
                            .get(crate::common::message::message_const::PROPERTY_DELAY_TIME_LEVEL)
                        {
                            if let Ok(mut level) = t.parse::<i32>() {
                                let svc = self.schedule_message_service.lock().unwrap();
                                let max_level = svc.max_delay_level();
                                if level > max_level {
                                    level = max_level;
                                }
                                if level > 0 {
                                    tags_code =
                                        svc.compute_deliver_timestamp(level, msg.store_timestamp);
                                }
                            }
                        }
                    }
                    let mut req = DispatchRequest {
                        topic: msg.topic.clone(),
                        queue_id: msg.queue_id,
                        commit_log_offset: msg.physical_offset,
                        msg_size: msg.total_size as i32,
                        tags_code,
                        store_timestamp: msg.store_timestamp,
                        consume_queue_offset: msg.queue_offset,
                        keys: msg
                            .properties
                            .get(crate::common::message::message_const::PROPERTY_KEYS)
                            .cloned()
                            .unwrap_or_default(),
                        uniq_key: msg
                            .properties
                            .get(crate::common::message::message_const::PROPERTY_UNIQ_KEY)
                            .cloned(),
                        sys_flag: msg.sys_flag,
                        prepared_transaction_offset: msg.prepared_transaction_offset,
                        properties_map: msg.properties.clone(),
                        bit_map: Vec::new(),
                    };
                    self.do_dispatch(&mut req);
                }
                in_file += len;
            }
            pos = f.file_from_offset + in_file as i64;
            if pos >= max {
                break;
            }
        }
        *reput = (*reput).max(pos).min(max);
    }

    /// Java: DefaultMessageStore#handleScheduleMessageService(BrokerRole)
    ///（DefaultMessageStore.java load/start 路径 + BrokerController
    /// `changeToSlave`/`changeToMaster` 调用点）—— SLAVE 关停延迟投递门控，
    /// 其余角色开启（Java `start()`/`shutdown()` 的线程装配由
    /// `load()`/`start_delivery_thread` 另行承担，此处为启停门控）。
    pub fn handle_schedule_message_service(&self, role: BrokerRole) {
        let svc = self.schedule_message_service.lock().unwrap();
        if role == BrokerRole::Slave {
            svc.shutdown();
        } else {
            svc.start();
        }
    }

    /// Java: DefaultMessageStore#schedule_message_service 读数侧。
    pub fn schedule_message_service(&self) -> &Arc<Mutex<ScheduleMessageService>> {
        &self.schedule_message_service
    }

    /// Java: `ScheduleMessageService#buildRunningStats`
    /// （ScheduleMessageService.java:92-102 行）—— 逐 level 写
    /// `scheduleMessageOffset_<level> = "<delayOffset>,<maxOffset>"`
    /// （key 形如 `RunningStats.scheduleMessageOffset.name() + "_" + level`，
    /// value 为 `offsetTable` 进度与该 level SCHEDULE 队列最大位点）。
    ///
    /// Java 方法挂在 `ScheduleMessageService` 上经其持有的
    /// `defaultMessageStore.getMaxOffsetInQueue` 读数；此处收敛至 store 侧，
    /// 进度与最大位点均内部读取，无回调接缝（`delayLevel2QueueId` 换算内聚）。
    /// 条目按键升序写出（Java 迭代 `offsetTable.entrySet` 无序，此处确定性）。
    pub fn build_schedule_running_stats(&self, stats: &mut HashMap<String, String>) {
        use crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC;
        let svc = self.schedule_message_service.lock().unwrap();
        for (level, delay_offset) in svc.progress_snapshot() {
            let queue_id = delay_level_to_queue_id(level);
            let max_offset = self.get_max_offset_in_queue(RMQ_SYS_SCHEDULE_TOPIC, queue_id);
            stats.insert(
                format!("scheduleMessageOffset_{}", level),
                format!("{},{}", delay_offset, max_offset),
            );
        }
    }

    /// Java: `DeliverDelayedMessageTimerTask#executeOnTimeup` 的真实 store 驱动。
    ///
    /// 对应 Java 调用链（ScheduleMessageService 302-355 行）：
    /// `defaultMessageStore.findConsumeQueue(RMQ_SYS_SCHEDULE_TOPIC,
    /// delayLevel2QueueId(delayLevel))` 取索引 → `getIndexBuffer(offset)`
    /// 读 (commitLogOffset, size, tagsCode) → `lookMessageByOffset` 回读
    /// 消息 → 到期 `messageTimeup` + `writeMessageStore.putMessage`。
    ///
    /// 由投递线程调用（Java: 每个 level 一个 `DeliverDelayedMessageTimerTask`；
    /// 返回的 `next_delay_millis` 即 `timer.schedule(task, delay)` 的参数）。
    /// 写闭包只做 `commit_log.put_message`；投递出的 RealTopic 消息在
    /// `deliver_once` 返回、锁释放后由一次 `dispatch_commit_log` 统一分发
    /// （Java: reput 线程随后分发；std-only 同步 stand-in。分开两步是为避免
    /// `dispatch` 内部再次锁延迟表导致的自锁）。
    pub fn deliver_delayed_for_level(
        &self,
        delay_level: i32,
        now_millis: i64,
    ) -> DeliverOnceOutcome {
        use crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC;

        let queue_id = delay_level_to_queue_id(delay_level);
        let cq = self.find_consume_queue(RMQ_SYS_SCHEDULE_TOPIC, queue_id);
        // Java: `executeOnTimeup` 起步的 CQ 空检查（302 行）+ buffer 空钳位
        //（411-422 行）：`[cqMinOffset, cqMaxOffset]` 随本次调用现取，
        // 首读落空即钳位重排（`deliver_once` 的 `cq_bounds` 参数）。
        let bounds = {
            let g = cq.lock().unwrap();
            (g.min_offset_in_queue(), g.max_offset_in_queue())
        };
        let outcome = {
            let mut svc = self.schedule_message_service.lock().unwrap();
            svc.deliver_once(
                delay_level,
                now_millis,
                Some(bounds),
                |queue_offset| {
                    let (phys_offset, _size, tags_code) =
                        cq.lock().unwrap().get_index_buffer(queue_offset)?;
                    let msg = self.commit_log.get_message(phys_offset);
                    Some((phys_offset, tags_code, msg))
                },
                |inner| {
                    let mut restored = inner.clone();
                    self.commit_log.put_message(&mut restored).status
                        == PutMessageStatus::Ok
                },
            )
        };
        // Java: reput 线程随后分发；幂等、无新消息时是空转。
        self.dispatch_commit_log();
        outcome
    }

    /// Java: DefaultMessageStore#checkInDiskByCommitOffset（1236-1239 行）
    ///
    /// `(maxOffsetPy - offsetPy) > TOTAL_PHYSICAL_MEMORY_SIZE * ratio/100`。
    fn check_in_disk_by_commit_offset(&self, offset_py: i64) -> bool {
        let max_offset_py = self.commit_log.get_max_offset();
        let memory =
            (TOTAL_PHYSICAL_MEMORY_SIZE as f64 * (ACCESS_MESSAGE_IN_MEMORY_MAX_RATIO / 100.0)) as i64;
        max_offset_py - offset_py > memory
    }

    /// Java: DefaultMessageStore#isTheBatchFull（1241-1270 行）
    ///
    /// 首条恒 false；之后按条数（maxMsgNums）与字节数（在盘/在内存两套阈值）截断。
    /// 阈值取 Java MessageStoreConfig 默认值（本文件顶部常量；偏差已注）。
    fn is_the_batch_full(
        &self,
        size_py: i32,
        max_msg_nums: u32,
        buffer_total: i32,
        message_total: usize,
        is_in_disk: bool,
    ) -> bool {
        if buffer_total == 0 || message_total == 0 {
            return false;
        }
        if max_msg_nums as usize <= message_total {
            return true;
        }
        if is_in_disk {
            if buffer_total.saturating_add(size_py) > MAX_TRANSFER_BYTES_ON_MESSAGE_IN_DISK {
                return true;
            }
            if message_total > MAX_TRANSFER_COUNT_ON_MESSAGE_IN_DISK - 1 {
                return true;
            }
        } else {
            if buffer_total.saturating_add(size_py) > MAX_TRANSFER_BYTES_ON_MESSAGE_IN_MEMORY {
                return true;
            }
            if message_total > MAX_TRANSFER_COUNT_ON_MESSAGE_IN_MEMORY - 1 {
                return true;
            }
        }
        false
    }

    /// Java: DefaultMessageStore#nextOffsetCorrection（1228-1234 行）
    ///
    /// 偏差：Java 在 SLAVE + offsetCheckInSlave 时返回 oldOffset；
    /// 本移植无 brokerRole/slave 读（MessageStoreConfig 无该字段），恒返回 newOffset。
    fn next_offset_correction(&self, _old_offset: i64, new_offset: i64) -> i64 {
        new_offset
    }

    /// Java: getMessage(group, topic, queueId, offset, maxMsgNums) → GetMessageResult
    /// （无过滤器旧入口；保留供已有调用方，语义 = 无过滤的全量拉取）。
    /// 关停/不可读时 None（见 `get_message_with_filter`）。
    pub fn get_message(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max_msg_nums: u32,
    ) -> Option<GetMessageResult> {
        self.get_message_with_filter("", topic, queue_id, offset, max_msg_nums, None)
    }

    /// Java: getMessage(group, topic, queueId, offset, maxMsgNums, messageFilter)
    /// （522-696 行）—— group 用于统计（本移植无 stats 服务，仅透传占位），
    /// messageFilter 为空表示不过滤。
    /// Java 526-534 行：`shutdown` 或 `!runningFlags.isReadable()` 时直接
    /// 返回 null（此处 `None`）；调用方按"存储不可用"处理
    ///（Java: PullMessageProcessor 回 SYSTEM_ERROR）。
    pub fn get_message_with_filter(
        &self,
        _group: &str,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max_msg_nums: u32,
        message_filter: Option<&MessageFilter>,
    ) -> Option<GetMessageResult> {
        if self.shutdown.load(Ordering::SeqCst) {
            return None;
        }
        if !self.running_flags.is_readable() {
            return None;
        }
        let cq = self.find_consume_queue(topic, queue_id);
        let min = cq.lock().unwrap().min_offset_in_queue();
        let max = cq.lock().unwrap().max_offset_in_queue();

        // Java 552-567 行的 offset 判定序（注意：仅 max == 0 为
        // NO_MESSAGE_IN_QUEUE；offset == max（max > 0）是 OVERFLOW_ONE；
        // offset == max + 1 已落入 `offset > max` → OVERFLOW_BADLY）。
        let (status, next_begin_offset) = if max == 0 {
            (
                GetMessageStatus::NoMessageInQueue,
                self.next_offset_correction(offset, 0),
            )
        } else if offset < min {
            (
                GetMessageStatus::OffsetTooSmall,
                self.next_offset_correction(offset, min),
            )
        } else if offset == max {
            (
                GetMessageStatus::OffsetOverflowOne,
                self.next_offset_correction(offset, offset),
            )
        } else if offset > max {
            let corrected = if min == 0 { min } else { max };
            (
                GetMessageStatus::OffsetOverflowBadly,
                self.next_offset_correction(offset, corrected),
            )
        } else {
            // Java 568-672 行：索引命中 → 逐单元过滤回查。
            // find_consume_queue 永不返回空（get-or-create），故
            // NO_MATCHED_LOGIC_QUEUE（Java 673-676 行）在本移植不可达，
            // 变体保留以对齐 Java 状态集。
            if cq.lock().unwrap().get_index_buffer(offset).is_none() {
                // Java 666-671 行：getIndexBuffer == null → OFFSET_FOUND_NULL，
                // next 跳到下个索引文件头（rollNextFile）。
                (
                    GetMessageStatus::OffsetFoundNull,
                    self.next_offset_correction(
                        offset,
                        cq.lock().unwrap().roll_next_file(offset),
                    ),
                )
            } else {
                // Java 578 行：maxFilterMessageCount = max(16000, maxMsgNums * 20)
                let max_filter_count =
                    (16000usize).max(max_msg_nums as usize * super::consume_queue::UNIT_SIZE);
                let mut result = GetMessageResult {
                    status: GetMessageStatus::NoMatchedMessage,
                    msg_found_list: Vec::new(),
                    next_begin_offset: offset,
                    min_offset: min,
                    max_offset: max,
                    suggest_pulling_from_slave: false,
                    buffer_total_size: 0,
                };
                let mut scanned: i64 = 0;
                let mut max_phy_offset_pulling: i64 = 0;
                // 偏差（rollNextFile 跳过省略）：Java 在 commitlog 缺失时
                // `rollNextFile(offsetPy)` 跳过整文件剩余单元；CommitLog 未暴露
                // 文件边界查询（归属其它任务文件），此处缺失单元仅跳过自身、
                // 继续下一单元，不影响线格式。
                while (scanned as usize) < max_filter_count {
                    let queue_offset = offset + scanned;
                    if queue_offset >= max {
                        break;
                    }
                    let Some((offset_py, size_py, tags_code)) =
                        cq.lock().unwrap().get_index_buffer(queue_offset)
                    else {
                        break; // 写边界内出现空洞（本移植不会产生）→ 止于此
                    };
                    max_phy_offset_pulling = offset_py;
                    let is_in_disk = self.check_in_disk_by_commit_offset(offset_py);
                    if self.is_the_batch_full(
                        size_py,
                        max_msg_nums,
                        result.buffer_total_size,
                        result.msg_found_list.len(),
                        is_in_disk,
                    ) {
                        break;
                    }
                    // Java 616-623 行：consumequeue 层初筛（TAG 比对 / SQL92 位图）
                    if let Some(f) = message_filter {
                        if !f.is_matched_by_consume_queue(Some(tags_code)) {
                            scanned += 1;
                            continue;
                        }
                    }
                    match self.commit_log.get_message(offset_py) {
                        None => {
                            // Java 625-632 行：索引在、消息没了 → 首条即缺才置
                            // MESSAGE_WAS_REMOVING，否则保持之前状态。
                            if result.buffer_total_size == 0 {
                                result.status = GetMessageStatus::MessageWasRemoving;
                            }
                            scanned += 1;
                            continue;
                        }
                        Some(ext) => {
                            // Java 635-643 行：commitlog 层二次过滤（SQL92）。
                            if let Some(f) = message_filter {
                                if !f.is_matched_by_commit_log(&ext) {
                                    scanned += 1;
                                    continue;
                                }
                            }
                            result.buffer_total_size =
                                result.buffer_total_size.saturating_add(size_py);
                            result.msg_found_list.push(ext);
                            result.status = GetMessageStatus::Found;
                            scanned += 1;
                        }
                    }
                }
                // Java 651-661 行：落后量 + suggestPullingFromSlave。
                let diff = self.commit_log.get_max_offset() - max_phy_offset_pulling;
                let memory = (TOTAL_PHYSICAL_MEMORY_SIZE as f64
                    * (ACCESS_MESSAGE_IN_MEMORY_MAX_RATIO / 100.0))
                    as i64;
                result.suggest_pulling_from_slave = diff > memory;
                // Java 656 行：nextBeginOffset = offset + i / UNIT_SIZE
                // （i 为已扫描单元数；batch-full 截断的单元不计入）。
                result.next_begin_offset = offset + scanned;
                return Some(result);
            }
        };
        // 空结果通路（Java 686-689 行 lazy init：new GetMessageResult(0)）。
        Some(GetMessageResult {
            status,
            msg_found_list: Vec::new(),
            next_begin_offset,
            min_offset: min,
            max_offset: max,
            suggest_pulling_from_slave: false,
            buffer_total_size: 0,
        })
    }

    /// Java: DefaultMessageStore#getOffsetInQueueByTime（735-739 行）
    pub fn get_offset_in_queue_by_time(&self, topic: &str, queue_id: i32, timestamp: i64) -> i64 {
        let cq = self.find_consume_queue(topic, queue_id);
        cq.lock().unwrap().get_offset_in_queue_by_time(timestamp, |phy, _size| {
            self.commit_log.get_message(phy).map(|m| m.store_timestamp)
        })
    }

    /// Java: DefaultMessageStore#getEarliestMessageTime(topic, queueId)
    ///（843-854 行）—— `findConsumeQueue` → `minLogicOffset /
    /// CQ_STORE_UNIT_SIZE` 取首单元索引 → `getIndexBuffer` → 单元物理偏移
    /// 回读 CommitLog 的 `storeTimestamp`（Java 经 `getStoreTime`（:856-867 行）
    /// → `pickupStoreTimestamp`；仓内等价路径 `get_message(phy).store_timestamp`，
    /// 同 `get_message_store_timestamp` 的闭包约定）；null/异常 → `-1`。
    /// 空队列（无索引文件）`getIndexBuffer` null 同 `-1`。
    pub fn get_earliest_message_time(&self, topic: &str, queue_id: i32) -> i64 {
        let cq = self.find_consume_queue(topic, queue_id);
        // Java :847 行 minLogicOffset / CQ_STORE_UNIT_SIZE —— 仓内等价
        // `min_offset_in_queue()`（字节→单元换算同式）。两段顺序加锁
        //（321 教训：同对象不嵌套持锁）。
        let start_index = cq.lock().unwrap().min_offset_in_queue();
        cq.lock()
            .unwrap()
            .get_index_buffer(start_index)
            .and_then(|(phy, _size, _tags)| self.commit_log.get_message(phy))
            .map(|m| m.store_timestamp)
            .unwrap_or(-1)
    }

    /// Java: DefaultMessageStore#getMessageStoreTimeStamp(topic, queueId,
    /// consumeQueueOffset)（878-885 行）—— `findConsumeQueue` → `getIndexBuffer`
    /// → 单元物理偏移回读 CommitLog 的 `storeTimestamp`（Java 经
    /// `ConsumeQueue#getStoreTime` → `CommitLog#pickupStoreTimestamp`；
    /// 仓内既有等价路径 `get_message(phy).store_timestamp`，同
    /// `get_offset_in_queue_by_time` 的闭包约定）；null/异常 → `-1`
    ///（Java getStoreTime 的 fallback）。
    pub fn get_message_store_timestamp(
        &self,
        topic: &str,
        queue_id: i32,
        consume_queue_offset: i64,
    ) -> i64 {
        let cq = self.find_consume_queue(topic, queue_id);
        cq.lock()
            .unwrap()
            .get_index_buffer(consume_queue_offset)
            .and_then(|(phy, _size, _tags)| self.commit_log.get_message(phy))
            .map(|m| m.store_timestamp)
            .unwrap_or(-1)
    }

    /// Java: getMaxOffsetInQueue(topic, queueId)
    pub fn get_max_offset_in_queue(&self, topic: &str, queue_id: i32) -> i64 {
        let cq = self.find_consume_queue(topic, queue_id);
        cq.lock().unwrap().max_offset_in_queue()
    }

    /// Java: `DefaultMessageStore#cleanUnusedTopic(Set<String> topics)`
    ///（:1012-1041 行，316 处理器直调）—— 遍历 consumeQueueTable：
    /// 不在 `topics` 且非 `RMQ_SYS_SCHEDULE_TOPIC` 且非
    /// `RMQ_SYS_TRANS_OP_HALF_TOPIC` 的 topic 整体销毁（逐队列
    /// `cq.destroy()` + `commitLog.removeQueueFromTopicQueueTable`）→
    /// 表项移除；`brokerConfig.isAutoDeleteUnusedStats()` 时
    /// `brokerStatsManager.onTopicDeleted(topic)`（Java 默认 false）。
    /// 返回 0（Java 同款恒 0）。
    ///
    /// 偏差：std-only 无 BrokerConfig 可变开关，`autoDeleteUnusedStats`
    /// 按 Java 默认 **false** 固化 —— onTopicDeleted 不挂接（分支形态
    /// 以注释保留）；`cq.destroy()` 内 `consumeQueueExt.destroy()`
    /// 无对等实现（ext 未移植，C3 波）。
    pub fn clean_unused_topic(&self, topics: &std::collections::HashSet<String>) -> i32 {
        let mut table = self.consume_queue_table.lock().unwrap();
        let destroyed: Vec<(String, Vec<i32>)> = table
            .iter()
            .filter(|(topic, _)| {
                !topics.contains(*topic)
                    && topic.as_str() != crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC
                    && topic.as_str() != crate::common::topic_validator::RMQ_SYS_TRANS_OP_HALF_TOPIC
            })
            .map(|(topic, queues)| (topic.clone(), queues.keys().copied().collect()))
            .collect();
        for (topic, queue_ids) in destroyed {
            for queue_id in queue_ids {
                let cq = table
                    .get(&topic)
                    .and_then(|queues| queues.get(&queue_id))
                    .cloned();
                if let Some(cq) = cq {
                    // Java :1021 行 destroy；:1027 行 commitlog 表键移除。
                    cq.lock().unwrap().destroy();
                    self.commit_log
                        .remove_queue_from_topic_queue_table(&topic, queue_id);
                }
            }
            // Java :1035-1038 行 autoDeleteUnusedStats（默认 false）→
            // brokerStatsManager.onTopicDeleted(topic)；std-only 开关
            // 固化 false，分支不执行（形态保留注释）。
            table.remove(&topic);
        }
        0
    }

    /// Java: `DefaultMessageStore#cleanExpiredConsumerQueue()`
    ///（:1043-1091 行，306 处理器直调）——
    /// `minCommitLogOffset = commitLog.getMinOffset()` → 遍历
    /// consumeQueueTable（跳过 `RMQ_SYS_SCHEDULE_TOPIC` 整 topic）：
    /// 逐队列 `getLastOffset()` —— -1（CQ 刚建/无合法单元）→ warn 保留；
    /// `< minCommitLogOffset` → `commitLog.removeQueueFromTopicQueueTable`
    /// + `cq.destroy()` + 队列项移除；队列表空 → 整 topic 表项移除。
    ///
    /// 偏差：`log.warn/info` 观测行 eprintln 形态保留关键三条
    ///（"maybe ConsumeQueue was created just now" / 队列销毁 / topic 销毁）；
    /// std-only 无 commitlog 文件删除入口，`getMinOffset()` 恒为首文件
    /// 起点 —— 该路径在既有存储形态下通常不动任何队列（同
    /// `clean_expired_consume_queue_files` 的延期注释），但 Java 形态
    /// 本身以 CQ 记录的 commitlog 尾（getLastOffset）为判据独立成立。
    pub fn clean_expired_consumer_queue(&self) {
        let min_commit_log_offset = self.commit_log.get_min_offset();
        let mut table = self.consume_queue_table.lock().unwrap();
        let empty_topics: Vec<String> = {
            let mut out = Vec::new();
            for (topic, queues) in table.iter_mut() {
                if topic.as_str() == crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC {
                    continue;
                }
                let mut destroyed: Vec<i32> = Vec::new();
                for (queue_id, cq) in queues.iter() {
                    let max_cl_offset_in_consume_queue = cq.lock().unwrap().get_last_offset();
                    if max_cl_offset_in_consume_queue == -1 {
                        eprintln!(
                            "maybe ConsumeQueue was created just now. topic={} queueId={} maxPhysicOffset={} minLogicOffset={}.",
                            topic,
                            queue_id,
                            cq.lock().unwrap().max_physic_offset(),
                            cq.lock().unwrap().min_offset_in_queue()
                        );
                    } else if max_cl_offset_in_consume_queue < min_commit_log_offset {
                        eprintln!(
                            "cleanExpiredConsumerQueue: {} {} consumer queue destroyed, minCommitLogOffset: {} maxCLOffsetInConsumeQueue: {}",
                            topic, queue_id, min_commit_log_offset, max_cl_offset_in_consume_queue
                        );
                        self.commit_log
                            .remove_queue_from_topic_queue_table(topic, *queue_id);
                        cq.lock().unwrap().destroy();
                        destroyed.push(*queue_id);
                    }
                }
                for queue_id in destroyed {
                    queues.remove(&queue_id);
                }
                if queues.is_empty() {
                    eprintln!("cleanExpiredConsumerQueue: {},topic destroyed", topic);
                    out.push(topic.clone());
                }
            }
            out
        };
        for topic in empty_topics {
            table.remove(&topic);
        }
    }

    /// Java: `DefaultMessageStore#getConsumeQueue(topic, queueId)`
    ///（`DefaultMessageStore.java:1535-1541` 行）—— **纯查不建**：
    /// `consumeQueueTable.get(topic)` 为 null（该 topic 从未有队列）→ null，
    /// 否则 `map.get(queueId)`（缺该队列 → null）。与
    /// [`Self::find_consume_queue`]（get-or-create，dispatch/写路径用）不同，
    /// 321 `queryConsumeQueue` 依赖本面做 "not exist" 判定。
    pub fn get_consume_queue(
        &self,
        topic: &str,
        queue_id: i32,
    ) -> Option<std::sync::Arc<std::sync::Mutex<crate::store::consume_queue::ConsumeQueue>>>
    {
        self.consume_queue_table
            .lock()
            .unwrap()
            .get(topic)
            .and_then(|map| map.get(&queue_id).cloned())
    }

    /// Java: getMinOffsetInQueue(topic, queueId) —— ConsumerManageProcessor
    /// 的 queryConsumerOffset 分支依赖（首启 offset=0 判定）
    pub fn get_min_offset_in_queue(&self, topic: &str, queue_id: i32) -> i64 {
        let cq = self.find_consume_queue(topic, queue_id);
        cq.lock().unwrap().min_offset_in_queue()
    }

    /// Java: `DefaultMessageStore#getMaxPhyOffset`
    ///（`DefaultMessageStore.java:833-835` 行）—— `commitLog.getMaxOffset()`。
    /// 28 getBrokerRuntimeInfo 的 `commitLogMaxOffset` 取数侧。
    pub fn get_max_phy_offset(&self) -> i64 {
        self.commit_log.get_max_offset()
    }

    /// Java: `DefaultMessageStore#getMinPhyOffset`
    ///（`DefaultMessageStore.java:838-840` 行）—— `commitLog.getMinOffset()`。
    /// 28 getBrokerRuntimeInfo 的 `commitLogMinOffset` 取数侧。
    pub fn get_min_phy_offset(&self) -> i64 {
        self.commit_log.get_min_offset()
    }

    /// Java: `DefaultMessageStore#dispatchBehindBytes`
    ///（`DefaultMessageStore.java:1936-1938` 行 `behind()`）——
    /// `commitLog.getMaxOffset() - reputFromOffset`。std-only reput 同步
    /// 分发（dispatch 即刻完成），常态为 0；游标本体读数（同 Java 语义：
    /// 读 reputFromOffset 当前值）。
    /// 28 getBrokerRuntimeInfo 的 `dispatchBehindBytes` 取数侧。
    pub fn dispatch_behind_bytes(&self) -> i64 {
        self.commit_log.get_max_offset() - *self.reput_from_offset.lock().unwrap()
    }

    /// Java: `DefaultMessageStore#lockTimeMills`
    ///（`DefaultMessageStore.java` → `CommitLog#lockTimeMills`
    /// `CommitLog.java:985-997` 行）—— `beginTimeInLock == 0 → 0`，
    /// 否则 `now - begin`（diff<0 → 0）。写临界区外的常态为 0。
    /// 28 getBrokerRuntimeInfo 的 `pageCacheLockTimeMills` 取数侧。
    pub fn lock_time_mills(&self) -> i64 {
        let begin = self.commit_log.begin_time_in_lock();
        if begin == 0 {
            return 0;
        }
        let diff = crate::common::message::now_millis() - begin;
        if diff < 0 {
            return 0;
        }
        diff
    }

    /// Java: `DefaultMessageStore#remainTransientStoreBufferNumbs`
    ///（`DefaultMessageStore.java` → `CommitLog#remainTransientStoreBufferNumbs`
    /// `CommitLog.java:1003-1014` 行）—— transientStorePool 池余量。
    /// std-only 无 TransientStorePool（默认 `transientStorePoolEnable=false`
    /// 池不建），恒 0（偏差已注；Java 默认配置下同样为 0 读数）。
    pub fn remain_transient_store_buffer_numbs(&self) -> i32 {
        0
    }

    /// Java: `DefaultMessageStore#getEarliestMessageTime()`
    ///（`DefaultMessageStore.java:871-877` 行）—— `pickupStoreTimestamp(
    /// getMinPhyOffset, maxMessageSize * 2)`（`CommitLog.java:895-907` 行）：
    /// 首文件读 maxMessageSize 窗内首条消息回 storeTimestamp；取不到 → -1。
    /// std-only 以 commitlog 首物理位直查等价（无 size 窗口截断差异面）。
    /// 28 getBrokerRuntimeInfo 的 `earliestMessageTimeStamp` 取数侧。
    pub fn get_earliest_message_time_no_arg(&self) -> i64 {
        self.commit_log
            .get_message(self.commit_log.get_min_offset())
            .map(|m| m.store_timestamp)
            .unwrap_or(-1)
    }

    /// Java: `DefaultMessageStore#getRuntimeInfo()`
    ///（`DefaultMessageStore.java:799-830` 行）—— base =
    /// `storeStatsService.getRuntimeInfo()`（13 键，stats.rs:306）+
    /// `scheduleMessageService.buildRunningStats`（:813-817）+
    /// `commitLogMinOffset`/`commitLogMaxOffset`（:819-821）。
    /// 偏差：Java :803-811/:814-816 行 disk-ratio 键（`commitLogDiskRatio_*` /
    /// `commitLogDiskRatio` / `consumeQueueDiskRatio`）std-only 无磁盘分区
    /// 占比查询，不落键（28 handler 输出键集面同步收敛，无 wire 面引用）。
    pub fn runtime_info(&self) -> HashMap<String, String> {
        let mut result = self.store_stats_service.runtime_info();
        // Java :813-817 行 scheduleMessageService.buildRunningStats(result)。
        self.build_schedule_running_stats(&mut result);
        // Java :819-821 行 commitLogMinOffset / commitLogMaxOffset。
        result.insert(
            "commitLogMinOffset".to_string(),
            self.get_min_phy_offset().to_string(),
        );
        result.insert(
            "commitLogMaxOffset".to_string(),
            self.get_max_phy_offset().to_string(),
        );
        result
    }

    /// Java: DefaultMessageStore#shutdown（299-353 行）—— 停各后台服务后
    /// `storeCheckpoint.flush()` 落盘水位。std-only 无后台线程/分配服务，
    /// 此处：checkpoint 落盘 + `shutdown = true`（put/get 门控关闭）。
    /// CQ 单元写为内联 flush（`put_message_position_index`），无需补刷。
    /// Java 329-333 行：`runningFlags.isWriteable() && dispatchBehindBytes() == 0`
    /// 时删 abort 文件（否则保留并 warn"shutdown abnormally"）；std-only
    /// reput 同步分发（dispatch 恒 0 落后），条件收敛为 `isWriteable()`。
    /// CQ 写失败（`makeLogicsQueueError` 置 `WRITE_LOGICS_QUEUE_ERROR_BIT`，
    /// `isWriteable` 为假）后 shutdown 须保留 abort，下次 `load()` 走异常恢复。
    pub fn shutdown(&self) {
        if !self.shutdown.swap(true, Ordering::SeqCst) {
            self.store_checkpoint.lock().unwrap().flush();
            if self.running_flags.is_writeable() {
                let _ = std::fs::remove_file(self.abort_file_path());
            } else {
                eprintln!("the store may be wrong, so shutdown abnormally, and keep abort file.");
            }
        }
    }

    /// Java: destroy() —— destroyLogics()（逐队列 ConsumeQueue#destroy()）
    /// + commitLog.destroy()。从 consume_queue_table 取已建队列；
    /// CommitLog 未暴露 destroy()（不改动既有文件），
    /// 等价操作为删除 commitlog 目录。
    pub fn destroy(&self) {
        let table = self.consume_queue_table.lock().unwrap();
        for queues in table.values() {
            for cq in queues.values() {
                cq.lock().unwrap().destroy();
            }
        }
        drop(table);
        let _ = std::fs::remove_dir_all(self.config.commit_log_store_path());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddrV4};
    use std::path::PathBuf;

    fn store(name: &str) -> (DefaultMessageStore, PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_dms_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        (store, dir)
    }

    fn inner_msg(topic: &str, queue_id: i32, body: &[u8]) -> MessageExtBrokerInner {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(topic, body.to_vec(), host);
        ext.queue_id = queue_id;
        ext.message.set_property("TAGS", "TagA");
        MessageExtBrokerInner::from_ext(ext)
    }

    /// buildRunningStats（ScheduleMessageService.java:92-102 行）收敛至 store 侧：
    /// `scheduleMessageOffset_<level> = "<delayOffset>,<maxOffset>"`，maxOffset
    /// 经 delayLevel2QueueId（queueId = level - 1）换算后内部读数，无回调接缝；
    /// 无进度级别不出条目（Java 迭代 offsetTable）。
    #[test]
    fn build_schedule_running_stats_reads_offsets_internally() {
        let (store, dir) = store("schedstats");
        {
            let mut svc = store.schedule_message_service.lock().unwrap();
            svc.update_offset(1, 50);
            svc.update_offset(3, 70);
        }
        let mut stats = HashMap::new();
        store.build_schedule_running_stats(&mut stats);
        // 空 SCHEDULE CQ → max 均为 0；level1→queue0，level3→queue2。
        assert_eq!(
            stats.get("scheduleMessageOffset_1").map(String::as_str),
            Some("50,0")
        );
        assert_eq!(
            stats.get("scheduleMessageOffset_3").map(String::as_str),
            Some("70,0")
        );
        assert!(
            !stats.contains_key("scheduleMessageOffset_2"),
            "无进度级别不出条目"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// (a) 写 3 条 → dispatch → 按 queueOffset 拉取全量
    #[test]
    fn put_dispatch_then_get_all() {
        let (store, dir) = store("all");
        for i in 0..3 {
            let mut m = inner_msg("TopicA", 0, format!("body-{}", i).as_bytes());
            store.put_message(&mut m);
        }
        store.dispatch_commit_log();

        let result = store.get_message("TopicA", 0, 0, 10).expect("store readable in test");
        assert_eq!(result.status, GetMessageStatus::Found);
        assert_eq!(result.msg_found_list.len(), 3);
        assert_eq!(result.next_begin_offset, 3);
        assert_eq!(result.max_offset, 3);
        for (i, m) in result.msg_found_list.iter().enumerate() {
            assert_eq!(m.message.body, format!("body-{}", i).as_bytes());
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 延迟消息全链路（Java: 写侧改写 + dispatch tagsCode 改写 +
    /// ScheduleMessageService 投递）：
    /// 1. delayTimeLevel=1 的 RealTopic 消息 → put_message 改写进
    ///    SCHEDULE_TOPIC_XXXX/queueId=0；
    /// 2. dispatch 后 SCHEDULE ConsumeQueue 单元的 tagsCode 槽 =
    ///    storeTimestamp + 1s（投递时间戳，非 tag 哈希）；
    /// 3. deliver_once 以"到期"时刻驱动 → messageTimeup 还原 RealTopic/3
    ///    写回 store → dispatch 后 RealTopic 的 ConsumeQueue 可拉取。
    #[test]
    fn delayed_message_full_lifecycle() {
        let (store, dir) = store("delay_e2e");
        // 1> 写入：改写进 SCHEDULE topic
        let mut m = inner_msg("RealTopic", 3, b"delayed-body");
        m.message_ext.message.set_delay_time_level(1); // 1s 级
        let put = store.put_message(&mut m);
        assert_eq!(put.status, crate::store::commit_log::PutMessageStatus::Ok);

        // 2> dispatch：SCHEDULE ConsumeQueue 的 tagsCode 槽 = 投递时间戳
        store.dispatch_commit_log();
        let schedule_cq = store.find_consume_queue(
            crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC,
            0,
        );
        let (unit_offset, _unit_size, unit_tags_code) = {
            let g = schedule_cq.lock().unwrap();
            g.get_index_buffer(0).expect("SCHEDULE 索引必须存在")
        };
        assert_eq!(unit_offset, 0, "SCHEDULE 队列首个索引指向 CommitLog 0");
        // 投递时间戳 = storeTimestamp + 1000（level 1）；storeTimestamp
        // 非零且时间戳量级（> 1.7e12，毫秒纪元）
        assert!(
            unit_tags_code > 1_700_000_000_000,
            "tagsCode 槽须为投递时间戳（毫秒纪元），实得 {}",
            unit_tags_code
        );
        let deliver_ts = unit_tags_code;

        // 3> 投递：以 deliver_ts 时刻驱动 deliver_once（countdown<=0）
        let msg_ext = store
            .commit_log
            .get_message(0)
            .expect("SCHEDULE 消息必须可从 CommitLog 读回");
        let mut svc = crate::store::schedule::ScheduleMessageService::new(
            crate::store::schedule::DEFAULT_MESSAGE_DELAY_LEVEL,
        );
        let entries = vec![Some((0i64, deliver_ts, Some(msg_ext.clone()))), None];
        let mut it = entries.into_iter();
        let mut written = Vec::new();
        let outcome = svc.deliver_once(
            1,
            deliver_ts, // now = deliverTimestamp → countdown = 0 到期
            None,
            |_off| it.next().flatten(),
            |inner| {
                written.push((
                    inner.message_ext.message.topic.clone(),
                    inner.message_ext.queue_id,
                ));
                // Java: writeMessageStore.putMessage(msgInner) —— 投递回真 store
                let mut restored = inner.clone();
                store.put_message(&mut restored).status
                    == crate::store::commit_log::PutMessageStatus::Ok
            },
        );
        assert_eq!(outcome.next_offset, 1, "投递一条推进 offset");
        assert_eq!(written.len(), 1);
        assert_eq!(written[0], ("RealTopic".to_string(), 3), "还原真实 topic/queueId");

        // 4> dispatch 后真实 topic 可拉取（且 SCHEDULE 单元的消息不再重复投递）
        store.dispatch_commit_log();
        let result = store.get_message("RealTopic", 3, 0, 10).expect("store readable in test");
        assert_eq!(result.status, GetMessageStatus::Found);
        assert_eq!(result.msg_found_list.len(), 1, "投递回写的一条");
        assert_eq!(result.msg_found_list[0].message.body, b"delayed-body");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// `deliver_delayed_for_level` 真实驱动：写延迟消息 → dispatch →
    /// 未到期时 outcome 要求等待 → 到期时刻再调一次 → RealTopic 可拉取。
    /// （Java: DeliverDelayedMessageTimerTask countdown>0 重排 / 到期投递）
    #[test]
    fn deliver_delayed_for_level_drives_real_store() {
        use crate::common::message::now_millis;

        let (store, dir) = store("delay_drive");
        let mut m = inner_msg("RealTopic", 3, b"driven-body");
        m.message_ext.message.set_delay_time_level(1); // 1s 级
        store.put_message(&mut m);
        store.dispatch_commit_log();

        // 未到期：刚写入即扫，countdown≈1000 → 不投递
        let early = store.deliver_delayed_for_level(1, now_millis());
        assert_eq!(early.next_offset, 0, "未到期停在 offset 0");
        assert!(
            early.next_delay_millis > 0 && early.next_delay_millis <= 1000,
            "重排等待 countdown，实得 {}",
            early.next_delay_millis
        );
        let not_yet = store.get_message("RealTopic", 3, 0, 10).expect("store readable in test");
        assert_eq!(
            not_yet.status,
            GetMessageStatus::NoMessageInQueue,
            "未到期真实 topic 仍为空"
        );

        // 到期：投递时间戳取自 SCHEDULE 索引 tagsCode 槽
        let sched_cq = store.find_consume_queue(
            crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC,
            0,
        );
        let deliver_ts = sched_cq
            .lock()
            .unwrap()
            .get_index_buffer(0)
            .expect("SCHEDULE 索引必须存在")
            .2;
        let due = store.deliver_delayed_for_level(1, deliver_ts);
        assert_eq!(due.next_offset, 1, "到期投递推进");
        assert_eq!(due.next_delay_millis, 100, "扫尽 → DELAY_FOR_A_WHILE");

        let result = store.get_message("RealTopic", 3, 0, 10).expect("store readable in test");
        assert_eq!(result.status, GetMessageStatus::Found);
        assert_eq!(result.msg_found_list.len(), 1);
        assert_eq!(result.msg_found_list[0].message.body, b"driven-body");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// (b) 从中间 offset 拉取剩余消息
    #[test]
    fn get_from_middle_offset() {
        let (store, dir) = store("middle");
        for i in 0..3 {
            let mut m = inner_msg("TopicB", 0, format!("m{}", i).as_bytes());
            store.put_message(&mut m);
        }
        store.dispatch_commit_log();

        let result = store.get_message("TopicB", 0, 1, 10).expect("store readable in test");
        assert_eq!(result.status, GetMessageStatus::Found);
        assert_eq!(result.msg_found_list.len(), 2);
        assert_eq!(result.msg_found_list[0].message.body, b"m1");
        assert_eq!(result.next_begin_offset, 3);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java 552-567 行 offset 判定序：
    /// 空队列（max == 0）任何 offset → NO_MESSAGE_IN_QUEUE；
    /// offset == max（max > 0）→ OFFSET_OVERFLOW_ONE；
    /// offset == max + 1（即 offset > max）→ OFFSET_OVERFLOW_BADLY。
    #[test]
    fn offset_boundaries() {
        let (s, dir) = store("bounds");
        let mut m = inner_msg("TopicC", 0, b"x");
        s.put_message(&mut m);
        s.dispatch_commit_log();

        let hit_max = s.get_message("TopicC", 0, 1, 10).expect("store readable in test");
        assert_eq!(hit_max.status, GetMessageStatus::OffsetOverflowOne);
        assert_eq!(hit_max.next_begin_offset, 1);
        let over_one = s.get_message("TopicC", 0, 2, 10).expect("store readable in test");
        assert_eq!(over_one.status, GetMessageStatus::OffsetOverflowBadly);
        let over_badly = s.get_message("TopicC", 0, 100, 10).expect("store readable in test");
        assert_eq!(over_badly.status, GetMessageStatus::OffsetOverflowBadly);
        let _ = std::fs::remove_dir_all(dir);

        // 空队列：offset 0 与越界 offset 一律 NO_MESSAGE_IN_QUEUE（Java 552-554 行）
        let (empty, dir2) = store("bounds_empty");
        for off in [0, 1, 99] {
            let r = empty.get_message("NoSuchTopic", 0, off, 10).expect("store readable in test");
            assert_eq!(r.status, GetMessageStatus::NoMessageInQueue, "offset {}", off);
            assert_eq!(r.next_begin_offset, 0);
        }
        let _ = std::fs::remove_dir_all(dir2);
    }

    /// (d) 重复 dispatch 不产生重复索引（reput 游标推进）
    #[test]
    fn dispatch_is_idempotent() {
        let (store, dir) = store("idem");
        for i in 0..2 {
            let mut m = inner_msg("TopicD", 0, format!("d{}", i).as_bytes());
            store.put_message(&mut m);
        }
        store.dispatch_commit_log();
        store.dispatch_commit_log(); // 再跑一遍

        assert_eq!(store.get_max_offset_in_queue("TopicD", 0), 2);
        let result = store.get_message("TopicD", 0, 0, 10).expect("store readable in test");
        assert_eq!(result.msg_found_list.len(), 2, "不允许重复分发");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// (e) 多队列隔离：queue 0 与 queue 1 的索引互不串扰
    #[test]
    fn queues_are_isolated() {
        let (store, dir) = store("iso");
        for q in [0, 1] {
            for i in 0..2 {
                let mut m = inner_msg("TopicE", q, format!("q{}-{}", q, i).as_bytes());
                store.put_message(&mut m);
            }
        }
        store.dispatch_commit_log();

        let r0 = store.get_message("TopicE", 0, 0, 10).expect("store readable in test");
        assert_eq!(r0.msg_found_list.len(), 2);
        assert_eq!(r0.msg_found_list[0].message.body, b"q0-0");
        let r1 = store.get_message("TopicE", 1, 0, 10).expect("store readable in test");
        assert_eq!(r1.msg_found_list.len(), 2);
        assert_eq!(r1.msg_found_list[0].message.body, b"q1-0");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// (f) 重启恢复：磁盘上的索引在 load() 后可用
    #[test]
    fn reload_restores_queues() {
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_reload");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        {
            let mut store = DefaultMessageStore::new(config.clone());
            store.load().unwrap();
            let mut m = inner_msg("TopicF", 0, b"persist");
            store.put_message(&mut m);
            store.dispatch_commit_log();
        } // drop 模拟停机

        let mut store2 = DefaultMessageStore::new(config);
        store2.load().unwrap();
        // dispatch 幂等：queueOffset < 已有单元数的消息不再写索引（Java: reput 游标恢复）
        store2.dispatch_commit_log();
        let result = store2.get_message("TopicF", 0, 0, 10).expect("store readable in test");
        assert_eq!(result.status, GetMessageStatus::Found);
        assert_eq!(result.msg_found_list.len(), 1);
        assert_eq!(result.msg_found_list[0].message.body, b"persist");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// (g) 索引单元的 TAGSCODE_HASH 字段必须是 tag 字符串哈希
    /// （Java: DispatchRequest#tagsCode → ConsumeQueue 单元第 3 字段），
    /// 不得误写入 queueOffset。
    #[test]
    fn dispatch_writes_tag_hash_into_index_unit() {
        let (store, dir) = store("tagscode");
        for i in 0..2 {
            let mut m = inner_msg("TopicG", 0, format!("tagged-{}", i).as_bytes());
            store.put_message(&mut m);
        }
        store.dispatch_commit_log();

        let cq = store.find_consume_queue("TopicG", 0);
        let cq = cq.lock().unwrap();
        let unit0 = cq.get_index_buffer(0).expect("索引单元 0 必须存在");
        let unit1 = cq.get_index_buffer(1).expect("索引单元 1 必须存在");
        // COMMITLOG_OFFSET 递增；SIZE 为消息字节数
        assert_eq!(unit0.0, 0, "首条消息物理偏移为 0");
        assert!(unit1.0 > unit0.0, "物理偏移必须递增");
        assert!(unit0.1 > 0 && unit1.1 > 0, "SIZE 应为消息字节数");
        // TAGSCODE_HASH：必须等于 "TagA" 的哈希，而非 queueOffset
        // （回归：曾把 queueOffset 误写进 TAGSCODE 槽位）
        let expected = crate::common::message::tags_string_to_tags_code("TagA");
        assert_eq!(unit0.2, expected, "unit0 TAGSCODE_HASH 应为 tag 哈希");
        assert_eq!(unit1.2, expected, "unit1 TAGSCODE_HASH 应为 tag 哈希");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// (h) destroy() 删除索引文件与 commitlog 目录（Java: destroyLogics + commitLog.destroy）
    #[test]
    fn destroy_removes_store_files() {
        let (store, dir) = store("destroy");
        let mut m = inner_msg("TopicH", 0, b"gone");
        store.put_message(&mut m);
        store.dispatch_commit_log();

        let unit_file = dir
            .join("consumequeue")
            .join("TopicH")
            .join("0")
            .join("00000000000000000000");
        assert!(unit_file.exists());
        assert!(dir.join("commitlog").exists());

        store.destroy();
        assert!(!unit_file.exists(), "索引文件应被删除");
        assert!(!dir.join("commitlog").exists(), "commitlog 目录应被删除");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java 555-557 行：offset < min → OFFSET_TOO_SMALL，next = min
    #[test]
    fn offset_too_small_after_correct_min() {
        let (store, dir) = store("toosmall");
        for i in 0..3 {
            let mut m = inner_msg("TopicS", 0, format!("s{}", i).as_bytes());
            store.put_message(&mut m);
        }
        store.dispatch_commit_log();
        // 推进 min 到 1（模拟过期删除；Java: deleteExpiredFile → correctMinOffset）：
        // 取第二条的物理偏移为下界，首个 >= 下界的单元即新 min。
        let phys1 = {
            let table = store.consume_queue_table.lock().unwrap();
            let cq = table.get("TopicS").unwrap().get(&0).unwrap().clone();
            drop(table);
            cq.lock().unwrap().get_index_buffer(1).unwrap().0
        };
        {
            let table = store.consume_queue_table.lock().unwrap();
            let cq = table.get("TopicS").unwrap().get(&0).unwrap().clone();
            drop(table);
            cq.lock().unwrap().correct_min_offset(phys1);
        }
        assert_eq!(store.get_min_offset_in_queue("TopicS", 0), 1);
        let r = store.get_message("TopicS", 0, 0, 10).expect("store readable in test");
        assert_eq!(r.status, GetMessageStatus::OffsetTooSmall);
        assert_eq!(r.next_begin_offset, 1);
        assert_eq!(r.min_offset, 1);
        // min 之后仍可拉
        let ok = store.get_message("TopicS", 0, 1, 10).expect("store readable in test");
        assert_eq!(ok.status, GetMessageStatus::Found);
        assert_eq!(ok.msg_found_list.len(), 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// TAG 过滤：sub "*" 全过；指定 tag 只过命中；全不命中 → NO_MATCHED_MESSAGE
    #[test]
    fn tag_filter_entry() {
        let (store, dir) = store("tagfilter");
        for tag in ["TagA", "TagB", "TagA"] {
            let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
            let mut ext = MessageExt::new("TopicT", format!("body-{}", tag).as_bytes().to_vec(), host);
            ext.message.set_property("TAGS", tag);
            let mut inner = MessageExtBrokerInner::from_ext(ext);
            store.put_message(&mut inner);
        }
        store.dispatch_commit_log();

        let all = MessageFilter::tag("*", &[]);
        let r = store.get_message_with_filter("g", "TopicT", 0, 0, 10, Some(&all)).expect("store readable in test");
        assert_eq!(r.status, GetMessageStatus::Found);
        assert_eq!(r.msg_found_list.len(), 3);
        assert!(r.buffer_total_size > 0, "bufferTotalSize 须累计");
        assert_eq!(r.next_begin_offset, 3);

        let only_b = MessageFilter::tag("TagB", &["TagB"]);
        let rb = store.get_message_with_filter("g", "TopicT", 0, 0, 10, Some(&only_b)).expect("store readable in test");
        assert_eq!(rb.status, GetMessageStatus::Found);
        assert_eq!(rb.msg_found_list.len(), 1);
        assert_eq!(rb.msg_found_list[0].message.body, b"body-TagB");
        // nextBeginOffset 计入被过滤跳过的单元（Java: offset + i / 20）
        assert_eq!(rb.next_begin_offset, 3);

        let none = MessageFilter::tag("Nope", &["Nope"]);
        let rn = store.get_message_with_filter("g", "TopicT", 0, 0, 10, Some(&none)).expect("store readable in test");
        assert_eq!(rn.status, GetMessageStatus::NoMatchedMessage);
        assert!(rn.msg_found_list.is_empty());
        assert_eq!(rn.next_begin_offset, 3);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SQL92 占位：表达式引擎未移植，CalcBitMapList 恒全过
    #[test]
    fn sql92_filter_placeholder_passes_all() {
        let (store, dir) = store("sql92");
        let mut m = inner_msg("TopicQ", 0, b"q");
        store.put_message(&mut m);
        store.dispatch_commit_log();
        let f = MessageFilter::sql92("a > 1");
        let r = store.get_message_with_filter("g", "TopicQ", 0, 0, 10, Some(&f)).expect("store readable in test");
        assert_eq!(r.status, GetMessageStatus::Found);
        assert_eq!(r.msg_found_list.len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java isTheBatchFull：首条恒收；maxMsgNums 截断后续
    #[test]
    fn batch_full_by_count() {
        let (store, dir) = store("batchcount");
        for i in 0..5 {
            let mut m = inner_msg("TopicN", 0, format!("n{}", i).as_bytes());
            store.put_message(&mut m);
        }
        store.dispatch_commit_log();
        let r = store.get_message("TopicN", 0, 0, 2).expect("store readable in test");
        assert_eq!(r.status, GetMessageStatus::Found);
        assert_eq!(r.msg_found_list.len(), 2);
        assert_eq!(r.next_begin_offset, 2, "截断单元不计入 next");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java isTheBatchFull：在盘阈值分支（isInDisk 恒 true 时小包即截断）
    /// —— 直接单测私有判定经由 get 路径不可控，此处断言阈值常量即 Java 默认
    #[test]
    fn batch_thresholds_match_java_defaults() {
        assert_eq!(MAX_TRANSFER_BYTES_ON_MESSAGE_IN_MEMORY, 1024 * 256);
        assert_eq!(MAX_TRANSFER_COUNT_ON_MESSAGE_IN_MEMORY, 32);
        assert_eq!(MAX_TRANSFER_BYTES_ON_MESSAGE_IN_DISK, 1024 * 64);
        assert_eq!(MAX_TRANSFER_COUNT_ON_MESSAGE_IN_DISK, 8);
    }

    /// recoverTopicQueueTable：load 后表内即 max；重启不从 0 重编
    #[test]
    fn recover_topic_queue_table_after_reload() {
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_tqtable");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        {
            let mut store = DefaultMessageStore::new(config.clone());
            store.load().unwrap();
            for i in 0..3 {
                let mut m = inner_msg("TopicZ", 0, format!("z{}", i).as_bytes());
                store.put_message(&mut m);
            }
            store.dispatch_commit_log();
            store.recover_topic_queue_table();
            assert_eq!(store.topic_queue_table().get("TopicZ-0"), Some(&3));
        }
        let mut store2 = DefaultMessageStore::new(config);
        store2.load().unwrap(); // load 内已调 recover_topic_queue_table
        assert_eq!(store2.topic_queue_table().get("TopicZ-0"), Some(&3));
        assert_eq!(store2.get_max_offset_in_queue("TopicZ", 0), 3);
        let r = store2.get_message("TopicZ", 0, 0, 10).expect("store readable in test");
        assert_eq!(r.status, GetMessageStatus::Found);
        assert_eq!(r.msg_found_list.len(), 3);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// getOffsetInQueueByTime：空队列 0；早于首条回 0；晚于末条回末偏移
    #[test]
    fn offset_in_queue_by_time_edges() {
        let (store, dir) = store("bytime_store");
        assert_eq!(store.get_offset_in_queue_by_time("TopicY", 0, 12345), 0);
        for i in 0..3 {
            let mut m = inner_msg("TopicY", 0, format!("y{}", i).as_bytes());
            store.put_message(&mut m);
        }
        store.dispatch_commit_log();
        // store_timestamp 均为写入时刻（now 附近）：远古时间戳 → 0
        assert_eq!(store.get_offset_in_queue_by_time("TopicY", 0, 1), 0);
        // 远未来时间戳 → 末偏移 max - 1
        assert_eq!(
            store.get_offset_in_queue_by_time("TopicY", 0, i64::MAX / 2),
            2
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java DefaultMessageStore#checkStoreStatus 397-424 行：
    /// shutdown → put 返回 SERVICE_NOT_AVAILABLE，get 返回 None。
    #[test]
    fn put_rejected_and_get_none_when_shutdown() {
        let (store, dir) = store("shutdown_gate");
        store.shutdown();
        let mut m = inner_msg("TopicG", 0, b"g");
        let r = store.put_message(&mut m);
        assert_eq!(r.status, PutMessageStatus::ServiceNotAvailable);
        assert!(store.get_message("TopicG", 0, 0, 10).is_none());
        assert!(store
            .get_message_with_filter("g", "TopicG", 0, 0, 10, None)
            .is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java checkStoreStatus：!isWriteable → SERVICE_NOT_AVAILABLE；
    /// Java getMessage 526-534 行：!isReadable → None。
    #[test]
    fn gates_not_writeable_not_readable() {
        let (store, dir) = store("gates");
        store.running_flags().get_and_make_not_writeable();
        let mut m = inner_msg("TopicG", 0, b"g");
        assert_eq!(
            store.put_message(&mut m).status,
            PutMessageStatus::ServiceNotAvailable
        );
        store.running_flags().get_and_make_writeable();
        let mut m2 = inner_msg("TopicG", 0, b"g");
        assert_eq!(store.put_message(&mut m2).status, PutMessageStatus::Ok);

        store.running_flags().get_and_make_not_readable();
        assert!(store.get_message("TopicG", 0, 0, 10).is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java checkStoreStatus：SLAVE → SERVICE_NOT_AVAILABLE。
    #[test]
    fn put_rejected_on_slave() {
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_slave");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            broker_role: BrokerRole::Slave,
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        let mut m = inner_msg("TopicG", 0, b"g");
        assert_eq!(
            store.put_message(&mut m).status,
            PutMessageStatus::ServiceNotAvailable
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java DefaultMessageStore#checkMessage 365-375 行：
    /// topic 超 Byte.MAX_VALUE(127) 或属性串超 Short.MAX_VALUE(32767)
    /// → MESSAGE_ILLEGAL。
    #[test]
    fn put_rejected_on_oversized_topic_and_props() {
        let (store, dir) = store("oversize");
        let long_topic = "T".repeat(128);
        let mut m = inner_msg(&long_topic, 0, b"g");
        assert_eq!(
            store.put_message(&mut m).status,
            PutMessageStatus::MessageIllegal
        );
        let mut p = inner_msg("TopicG", 0, b"g");
        p.bytes_props = vec![b'x'; 32768];
        assert_eq!(
            store.put_message(&mut p).status,
            PutMessageStatus::MessageIllegal
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java DefaultMessageStore#checkMessages 377-390 行：
    /// 拼接体总长超 maxMessageSize → MESSAGE_ILLEGAL。
    #[test]
    fn put_messages_rejected_on_oversized_batch() {
        use std::net::{Ipv4Addr, SocketAddrV4};
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_bigbatch");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            max_message_size: 16,
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut batch = MessageExtBatch {
            topic: "TopicB".to_string(),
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
            bodies: vec![vec![0u8; 8], vec![0u8; 9]],
            item_flags: None,
            item_properties: None,
            properties: std::collections::HashMap::new(),
            store_timestamp: 0,
        };
        assert_eq!(
            store.put_messages(&mut batch).status,
            PutMessageStatus::MessageIllegal
        );
        let mut bad_topic = batch.clone();
        bad_topic.topic = "T".repeat(128);
        bad_topic.bodies = vec![vec![0u8; 1]];
        assert_eq!(
            store.put_messages(&mut bad_topic).status,
            PutMessageStatus::MessageIllegal
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量成功面（Java: `doAppend(MessageExtBatch)` 1483-1484 + msgId 1440-1455）：
    /// checkpoint physic 水位随 `storeTimestamp` 推进、dispatch 后 CQ 可见、
    /// msgId 为逗号拼接（条数段）。
    #[test]
    fn put_messages_success_checkpoint_and_cq_visibility() {
        use std::net::{Ipv4Addr, SocketAddrV4};
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_batch_ok");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut batch = MessageExtBatch {
            topic: "TopicBatch".to_string(),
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
            bodies: vec![b"b-0".to_vec(), b"b-1".to_vec(), b"b-2-longer".to_vec()],
            item_flags: None,
            item_properties: None,
            properties: std::collections::HashMap::new(),
            store_timestamp: 0,
        };
        let r = store.put_messages(&mut batch);
        assert_eq!(r.status, PutMessageStatus::Ok);
        assert_eq!(r.msg_num, 3, "Java 1483: msgNum = 条数");
        assert_eq!(
            r.msg_id.split(',').count(),
            3,
            "Java 1440-1455: msgId 逗号拼接"
        );
        // checkpoint physic 水位随 storeTimestamp 推进（put 内联 flush 后置数）。
        assert!(r.store_timestamp > 0);
        assert_eq!(
            store
                .store_checkpoint()
                .lock()
                .unwrap()
                .get_physic_msg_timestamp(),
            r.store_timestamp
        );
        // dispatch 后 CQ 可见三条（Java: reput 分发幂等）。
        store.dispatch_commit_log();
        let got = store
            .get_message("TopicBatch", 0, 0, 10)
            .expect("store readable in test");
        assert_eq!(got.status, GetMessageStatus::Found);
        assert_eq!(got.msg_found_list.len(), 3);
        assert_eq!(got.msg_found_list[0].message.body, b"b-0");
        assert_eq!(got.msg_found_list[2].message.body, b"b-2-longer");
        store.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量属性超限 → MESSAGE_ILLEGAL（Java: `CommitLog#asyncPutMessages`
    /// 800-803 行 MESSAGE_SIZE/PROPERTIES_SIZE_EXCEEDED → MESSAGE_ILLEGAL；
    /// DMS 层收口，见 `put_messages` 注释）。
    #[test]
    fn put_messages_batch_props_mapped_to_message_illegal() {
        use std::net::{Ipv4Addr, SocketAddrV4};
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_batch_props");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut props = std::collections::HashMap::new();
        props.insert("k".to_string(), "v".repeat(33000));
        let mut batch = MessageExtBatch {
            topic: "TopicBP".to_string(),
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
            bodies: vec![b"x".to_vec()],
            item_flags: None,
            item_properties: None,
            properties: props,
            store_timestamp: 0,
        };
        assert_eq!(
            store.put_messages(&mut batch).status,
            PutMessageStatus::MessageIllegal
        );
        store.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量 topic 按 UTF-16 单元计：64 个 astral 字符 = 128 单元 > 127
    /// → MESSAGE_ILLEGAL（Java: `checkMessages` 378 行
    /// `messageExtBatch.getTopic().length() > Byte.MAX_VALUE`）。
    #[test]
    fn put_messages_astral_topic_rejected() {
        use std::net::{Ipv4Addr, SocketAddrV4};
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_batch_astral");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut batch = MessageExtBatch {
            topic: "\u{1F600}".repeat(64),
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
            bodies: vec![b"x".to_vec()],
            item_flags: None,
            item_properties: None,
            properties: std::collections::HashMap::new(),
            store_timestamp: 0,
        };
        assert_eq!(
            store.put_messages(&mut batch).status,
            PutMessageStatus::MessageIllegal
        );
        store.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    /// shutdown 落 checkpoint + 删 abort；reload 恢复水位与消息
    ///（Java: `shutdown` 299-353 行 `storeCheckpoint.flush()` + 330 行删 abort；
    /// `load` 189-204 行重建）。
    #[test]
    fn shutdown_flushes_checkpoint_and_reload_restores() {
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_ckpt_reload");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let (physic_ts, logics_ts);
        {
            let mut store = DefaultMessageStore::new(config.clone());
            store.load().unwrap();
            assert!(
                store.abort_file_path().exists(),
                "load（兼 start）须落 abort 文件（Java start 295 行）"
            );
            let mut m = inner_msg("TopicCkpt", 0, b"ckpt-0");
            assert_eq!(store.put_message(&mut m).status, PutMessageStatus::Ok);
            store.dispatch_commit_log();
            physic_ts = store
                .store_checkpoint()
                .lock()
                .unwrap()
                .get_physic_msg_timestamp();
            logics_ts = store
                .store_checkpoint()
                .lock()
                .unwrap()
                .get_logics_msg_timestamp();
            assert!(physic_ts > 0 && logics_ts > 0);
            store.shutdown();
            assert!(
                !store.abort_file_path().exists(),
                "正常 shutdown 须删 abort（Java shutdown 330 行）"
            );
        }
        // checkpoint 文件已 flush：新实例 load 读回同一水位（StoreCheckpoint 24 字节 BE）。
        let mut store2 = DefaultMessageStore::new(config);
        store2.load().unwrap();
        assert_eq!(
            store2
                .store_checkpoint()
                .lock()
                .unwrap()
                .get_physic_msg_timestamp(),
            physic_ts,
            "physic 水位须经 shutdown→reload 存活"
        );
        assert_eq!(
            store2
                .store_checkpoint()
                .lock()
                .unwrap()
                .get_logics_msg_timestamp(),
            logics_ts,
            "logics 水位须经 shutdown→reload 存活"
        );
        store2.dispatch_commit_log();
        let got = store2
            .get_message("TopicCkpt", 0, 0, 10)
            .expect("store readable in test");
        assert_eq!(got.status, GetMessageStatus::Found);
        assert_eq!(got.msg_found_list.len(), 1);
        assert_eq!(got.msg_found_list[0].message.body, b"ckpt-0");
        store2.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    /// abort 残留 → 异常恢复：未 shutdown 即 drop（模拟崩溃）后 reload，
    /// `load_with_last_exit_ok(false)` 重建 topicQueueTable，
    /// 后续 put 的 queueOffset 续编（正常路径新实例表空会从 0 重编）。
    ///（Java: `load` 189 行 `lastExitOK = !isTempFileExist()` +
    /// `recover` 1401-1408 行选 `recoverAbnormally` 440-534 行。）
    #[test]
    fn abort_present_selects_abnormal_recovery() {
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_abort");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        {
            let mut store = DefaultMessageStore::new(config.clone());
            store.load().unwrap();
            for i in 0..2 {
                let mut m = inner_msg("TopicCrash", 0, format!("c-{}", i).as_bytes());
                assert_eq!(store.put_message(&mut m).status, PutMessageStatus::Ok);
            }
            store.dispatch_commit_log();
            // 不 shutdown 直接 drop → abort 残留（Java 异常退出同款）。
        }
        assert!(
            dir.join("abort").exists(),
            "崩溃后 abort 文件须残留"
        );
        let mut store2 = DefaultMessageStore::new(config);
        store2.load().unwrap();
        let got = store2
            .get_message("TopicCrash", 0, 0, 10)
            .expect("store readable in test");
        assert_eq!(got.status, GetMessageStatus::Found);
        assert_eq!(got.msg_found_list.len(), 2);
        // 异常恢复重建了 CommitLog topicQueueTable：续写 queueOffset=2。
        let mut m = inner_msg("TopicCrash", 0, b"c-2");
        let r = store2.put_message(&mut m);
        assert_eq!(r.status, PutMessageStatus::Ok);
        assert_eq!(
            r.queue_offset, 2,
            "abnormal 恢复须续编 queueOffset（normal 新表从 0 重编）"
        );
        store2.dispatch_commit_log();
        let got = store2
            .get_message("TopicCrash", 0, 0, 10)
            .expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 3);
        assert_eq!(got.msg_found_list[2].message.body, b"c-2");
        store2.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    /// CQ 写失败后 shutdown 须保留 abort，下次 load 走异常恢复
    ///（Java: `shutdown` 329-333 行 `isWriteable() && dispatchBehindBytes() == 0`
    /// 才删 abort；std-only dispatch 同步恒 0 落后，条件收敛为 `isWriteable()`）。
    /// `make_logics_queue_error` 置 `WRITE_LOGICS_QUEUE_ERROR_BIT` 使
    /// `isWriteable()` 为假（Java: reput CQ 写失败 → `makeLogicsQueueError`）。
    #[test]
    fn cq_write_failure_shutdown_keeps_abort_and_recovers_abnormally() {
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_abort_cqerr");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        {
            let mut store = DefaultMessageStore::new(config.clone());
            store.load().unwrap();
            for i in 0..2 {
                let mut m = inner_msg("TopicCQErr", 0, format!("e-{}", i).as_bytes());
                assert_eq!(store.put_message(&mut m).status, PutMessageStatus::Ok);
            }
            store.dispatch_commit_log();
            // 强制 CQ 写失败（Java: reput 落 CQ 失败 → makeLogicsQueueError）。
            store.running_flags().make_logics_queue_error();
            assert!(
                !store.running_flags().is_writeable(),
                "CQ 写失败后 isWriteable 须为假"
            );
            store.shutdown();
            assert!(
                dir.join("abort").exists(),
                "CQ 写失败后 shutdown 须保留 abort（Java shutdown 329-333 行）"
            );
        }
        // abort 残留 → 下次 load 走异常恢复（lastExitOK=false →
        // recoverAbnormally 重建 topicQueueTable，续写 queueOffset=2）。
        let mut store2 = DefaultMessageStore::new(config);
        store2.load().unwrap();
        let got = store2
            .get_message("TopicCQErr", 0, 0, 10)
            .expect("store readable in test");
        assert_eq!(got.status, GetMessageStatus::Found);
        assert_eq!(got.msg_found_list.len(), 2);
        let mut m = inner_msg("TopicCQErr", 0, b"e-2");
        let r = store2.put_message(&mut m);
        assert_eq!(r.status, PutMessageStatus::Ok);
        assert_eq!(
            r.queue_offset, 2,
            "abnormal 恢复须续编 queueOffset（写失败 shutdown 后仍走异常恢复）"
        );
        store2.dispatch_commit_log();
        let got = store2
            .get_message("TopicCQErr", 0, 0, 10)
            .expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 3);
        // 新实例 flags 干净（可写）→ shutdown 删 abort（正常路径不受影响）。
        store2.shutdown();
        assert!(
            !dir.join("abort").exists(),
            "可写态 shutdown 仍须删 abort"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// CQ 过期 janitor（Java: `CleanConsumeQueueService#deleteExpiredFiles`
    /// 1807-1829 行）：`commitLog.getMinOffset()` 未推进时跳过（返 0）；
    /// 首 commitlog 文件被保留删除后 minOffset 推进，janitor 删掉整文件
    /// 过期的 CQ 文件（返 1），过期位点不可读、后续位点仍可读。
    #[test]
    fn clean_expired_consume_queue_files_evicts_whole_old_files() {
        let dir = std::env::temp_dir().join("arookieofc_mq_dms_janitor");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 128,
            // 注意：consume_queue 的该配置项以"单元数"计（ConsumeQueue 68/81 行，
            // 单文件字节数 = units * UNIT_SIZE=20）；1 即每消息独占一索引文件。
            mapped_file_size_consume_queue: 1,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        {
            let mut store = DefaultMessageStore::new(config.clone());
            store.load().unwrap();
            for i in 0..6 {
                let mut m = inner_msg("JTopic", 0, format!("jan-{}", i).as_bytes());
                assert_eq!(store.put_message(&mut m).status, PutMessageStatus::Ok);
            }
            store.dispatch_commit_log();
            // minOffset 仍为首文件起点 → janitor 跳过（lastPhysicalMinOffset 守卫）。
            assert_eq!(store.clean_expired_consume_queue_files(), 0);
            let got = store
                .get_message("JTopic", 0, 0, 10)
                .expect("store readable in test");
            assert_eq!(got.msg_found_list.len(), 6);
            store.shutdown();
        }
        // 模拟 commitlog 保留删除：删首文件（000…0）→ reload 后 minOffset 推进。
        let first = config
            .commit_log_store_path()
            .join("00000000000000000000");
        assert!(first.exists(), "首 commitlog 文件须存在");
        std::fs::remove_file(&first).unwrap();
        let mut store2 = DefaultMessageStore::new(config);
        store2.load().unwrap();
        assert_eq!(
            store2.clean_expired_consume_queue_files(),
            1,
            "尾物理位点 0 的 CQ 首文件须被删（minOffset=128 前进）"
        );
        // 守卫：minOffset 未再推进 → 返 0。
        assert_eq!(store2.clean_expired_consume_queue_files(), 0);
        // 过期位点不可读（索引文件已删），后续位点仍可读。
        let gone = store2
            .get_message("JTopic", 0, 0, 10)
            .expect("store readable in test");
        assert_ne!(gone.status, GetMessageStatus::Found);
        assert!(gone.msg_found_list.is_empty());
        let kept = store2
            .get_message("JTopic", 0, 1, 10)
            .expect("store readable in test");
        assert_eq!(kept.status, GetMessageStatus::Found);
        assert_eq!(kept.msg_found_list[0].message.body, b"jan-1");
        store2.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java DefaultMessageStore#isOSPageCacheBusy 522-528 行：
    /// 默认非临界区 begin=0 → false；begin 置为近期 → true，
    /// 此时 put 门控返回 OS_PAGECACHE_BUSY。
    #[test]
    fn os_page_cache_busy_gate() {
        let (store, dir) = store("ospage");
        assert!(!store.is_os_page_cache_busy());
        let now = crate::common::message::now_millis();
        store.commit_log.set_begin_time_for_test(now - 2000);
        assert!(store.is_os_page_cache_busy());
        let mut m = inner_msg("TopicG", 0, b"g");
        assert_eq!(
            store.put_message(&mut m).status,
            PutMessageStatus::OsPageCacheBusy
        );
        store.commit_log.set_begin_time_for_test(0);
        assert!(!store.is_os_page_cache_busy());
        let mut m2 = inner_msg("TopicG", 0, b"g");
        assert_eq!(store.put_message(&mut m2).status, PutMessageStatus::Ok);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java CommitLogDispatcherBuildConsumeQueue 1552-1567 行：
    /// NOT/COMMIT 建 CQ；PREPARED/ROLLBACK 跳过。
    #[test]
    fn dispatcher_skips_prepared_and_rollback() {
        use crate::common::message::message_sys_flag;
        let (store, dir) = store("dispatch_gate");
        let mk = |sys_flag: i32, cq_offset: i64| DispatchRequest {
            topic: "TopicX".to_string(),
            queue_id: 0,
            commit_log_offset: cq_offset * 100,
            msg_size: 100,
            tags_code: 0,
            store_timestamp: 12345,
            consume_queue_offset: cq_offset,
            keys: String::new(),
            uniq_key: None,
            sys_flag,
            prepared_transaction_offset: 0,
            properties_map: std::collections::HashMap::new(),
            bit_map: Vec::new(),
        };
        store.do_dispatch(&mut mk(message_sys_flag::TRANSACTION_PREPARED_TYPE, 0));
        assert_eq!(store.get_max_offset_in_queue("TopicX", 0), 0);
        store.do_dispatch(&mut mk(message_sys_flag::TRANSACTION_ROLLBACK_TYPE, 0));
        assert_eq!(store.get_max_offset_in_queue("TopicX", 0), 0);
        store.do_dispatch(&mut mk(message_sys_flag::TRANSACTION_NOT_TYPE, 0));
        assert_eq!(store.get_max_offset_in_queue("TopicX", 0), 1);
        store.do_dispatch(&mut mk(message_sys_flag::TRANSACTION_COMMIT_TYPE, 1));
        assert_eq!(store.get_max_offset_in_queue("TopicX", 0), 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java CommitLogDispatcherBuildIndex 1569-1576 行 + logics/index 水位：
    /// keys/uniq feeding 建索引文件；logics 与 index 水位推进到 storeTimestamp。
    #[test]
    fn dispatch_feeds_index_and_checkpoints() {
        use crate::common::message::message_sys_flag;
        let (store, dir) = store("indexfeed");
        let ts = crate::common::message::now_millis();
        let mut req = DispatchRequest {
            topic: "TopicI".to_string(),
            queue_id: 0,
            commit_log_offset: 0,
            msg_size: 100,
            tags_code: 0,
            store_timestamp: ts,
            consume_queue_offset: 0,
            keys: "k1 k2".to_string(),
            uniq_key: Some("U1".to_string()),
            sys_flag: message_sys_flag::TRANSACTION_NOT_TYPE,
            prepared_transaction_offset: 0,
            properties_map: std::collections::HashMap::new(),
            bit_map: Vec::new(),
        };
        store.do_dispatch(&mut req);
        assert_eq!(store.get_max_offset_in_queue("TopicI", 0), 1);
        assert!(
            store.index_service().lock().unwrap().file_count() > 0,
            "index feeding 须落索引文件"
        );
        assert_eq!(store.store_checkpoint().lock().unwrap().get_logics_msg_timestamp(), ts);
        assert_eq!(store.store_checkpoint().lock().unwrap().get_index_msg_timestamp(), ts);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// put 成功即推进 physic 水位（GroupCommit/FlushRealTime 取值侧的
    /// 同值 stand-in，无后台刷盘线程）。
    #[test]
    fn put_advances_physic_checkpoint() {
        let (store, dir) = store("physckpt");
        let mut m = inner_msg("TopicP", 0, b"p");
        let r = store.put_message(&mut m);
        assert_eq!(r.status, PutMessageStatus::Ok);
        assert!(r.store_timestamp > 0);
        assert_eq!(
            store.store_checkpoint().lock().unwrap().get_physic_msg_timestamp(),
            r.store_timestamp
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java CommitLog 截断尾段 240-244/518-522 行 + load 尾补调：
    /// truncate_dirty_logic_files 截掉物理越界的索引单元。
    #[test]
    fn truncate_dirty_logic_files_drops_overflow_units() {
        let (store, dir) = store("truncfiles");
        let mut offs = Vec::new();
        for i in 0..3 {
            let mut m = inner_msg("TopicW", 0, format!("w{}", i).as_bytes());
            let r = store.put_message(&mut m);
            assert_eq!(r.status, PutMessageStatus::Ok);
            offs.push(r.wrote_offset);
        }
        store.dispatch_commit_log();
        assert_eq!(store.get_max_offset_in_queue("TopicW", 0), 3);
        store.truncate_dirty_logic_files(offs[1]);
        assert_eq!(store.get_max_offset_in_queue("TopicW", 0), 1);
        let r = store.get_message("TopicW", 0, 0, 10).expect("store readable in test");
        assert_eq!(r.status, GetMessageStatus::Found);
        assert_eq!(r.msg_found_list.len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[cfg(test)]
mod calc_bitmap_tests {
    use super::*;
    use std::sync::Arc;

    struct StaticSource {
        entries: Vec<BitmapFilterEntry>,
    }

    impl BitmapFilterSource for StaticSource {
        fn bitmap_filters_for(&self, _topic: &str) -> Vec<BitmapFilterEntry> {
            self.entries.clone()
        }
    }

    fn source(entries: Vec<BitmapFilterEntry>) -> Arc<StaticSource> {
        Arc::new(StaticSource { entries })
    }

    fn calc_store(name: &str) -> (DefaultMessageStore, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_dms_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        (store, dir)
    }

    fn req(topic: &str, props: HashMap<String, String>) -> DispatchRequest {
        DispatchRequest {
            topic: topic.to_string(),
            queue_id: 0,
            commit_log_offset: 0,
            msg_size: 100,
            tags_code: 0,
            store_timestamp: 1,
            consume_queue_offset: 0,
            keys: String::new(),
            uniq_key: None,
            sys_flag: 0,
            prepared_transaction_offset: 0,
            properties_map: props,
            bit_map: Vec::new(),
        }
    }

    // Java CommitLogDispatcherCalcBitMap#dispatch：开关关闭/无过滤数据即返（bitMap 不动）。
    #[test]
    fn calc_bitmap_disabled_or_empty_leaves_bitmap() {
        let (store, dir) = calc_store("calc_gate");
        let d = CommitLogDispatcherCalcBitMap::new(false, source(vec![BitmapFilterEntry {
            expression_type: "TAG".to_string(),
            expression: "*".to_string(),
            bloom_bytes: vec![0xFF],
        }]));
        let mut r = req("T", HashMap::new());
        d.dispatch(&store, &mut r);
        assert!(r.bit_map.is_empty());
        let d = CommitLogDispatcherCalcBitMap::new(true, source(vec![]));
        d.dispatch(&store, &mut r);
        assert!(r.bit_map.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    // Java dispatch：命中条目 OR 进位图（TAG "*" 全过 + SQL92 求值命中）；
    // 未命中条目不置位；setBitMap 落 request.bit_map。
    #[test]
    fn calc_bitmap_or_matched_entries() {
        let (store, dir) = calc_store("calc_or");
        let d = CommitLogDispatcherCalcBitMap::new(
            true,
            source(vec![
                BitmapFilterEntry {
                    expression_type: "TAG".to_string(),
                    expression: "*".to_string(),
                    bloom_bytes: vec![0x0F, 0x00],
                },
                BitmapFilterEntry {
                    expression_type: "SQL92".to_string(),
                    expression: "a > 1".to_string(),
                    bloom_bytes: vec![0xF0, 0x00],
                },
                BitmapFilterEntry {
                    expression_type: "SQL92".to_string(),
                    expression: "a < 1".to_string(),
                    bloom_bytes: vec![0x00, 0xFF],
                },
            ]),
        );
        let mut props = HashMap::new();
        props.insert("a".to_string(), "5".to_string());
        let mut r = req("T", props);
        d.dispatch(&store, &mut r);
        assert_eq!(r.bit_map, vec![0xFF, 0x00]);
        let _ = std::fs::remove_dir_all(dir);
    }
}
