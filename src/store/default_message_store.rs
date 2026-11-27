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
use std::sync::{Arc, Mutex};

use super::commit_log::{CommitLog, MessageStoreConfig, PutMessageStatus};
use super::consume_queue::ConsumeQueue;
use super::schedule::{
    delay_level_to_queue_id, DeliverOnceOutcome, ScheduleMessageService,
};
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
    /// Java: DefaultMessageStore#recoverTopicQueueTable 1446-1458 行的
    /// `table`（topic-queueId → maxOffsetInQueue），启动恢复时重建。
    /// 偏差：Java 把它 `setTopicQueueTable` 进 CommitLog 供 reput 续写
    /// queueOffset；本移植 dispatch 按 ConsumeQueue 长度推导 queueOffset，
    /// 该表仅保留作恢复观测量（解决"重启 offset 从 0 重编"的断言依据）。
    topic_queue_table: Mutex<HashMap<String, i64>>,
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
        Self {
            config,
            commit_log,
            consume_queue_table: Mutex::new(HashMap::new()),
            reput_from_offset: Mutex::new(0),
            schedule_message_service,
            topic_queue_table: Mutex::new(HashMap::new()),
        }
    }

    /// Java: load() —— 恢复 CommitLog；按磁盘目录重建 consume_queue_table
    /// （对齐 Java recoverConsumeQueue：扫描 consumequeue/<topic>/<queueId>）
    pub fn load(&mut self) -> std::io::Result<()> {
        self.commit_log.load()?;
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
        Ok(())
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

    /// Java: putMessage(MessageExtBrokerInner) → PutMessageResult
    pub fn put_message(&self, inner: &mut MessageExtBrokerInner) -> super::commit_log::PutMessageResult {
        self.commit_log.put_message(inner)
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
                    // Java: CommitLogDispatcherBuildConsumeQueue#dispatch
                    // （DefaultMessageStore 1552-1567 行）：
                    //   switch (getTransactionValue(sysFlag)) {
                    //     case NOT/COMMIT: buildConsumeQueue(request); break;
                    //     case PREPARED/ROLLBACK: break;  // 不建消费队列
                    //   }
                    // 半/op 消息落盘时 sysFlag 已为 NOT（bridge 改写），不受影响。
                    let tran_type = message_sys_flag::get_transaction_value(msg.sys_flag);
                    if tran_type == message_sys_flag::TRANSACTION_PREPARED_TYPE
                        || tran_type == message_sys_flag::TRANSACTION_ROLLBACK_TYPE
                    {
                        in_file += len;
                        continue;
                    }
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
                    let cq = self.find_consume_queue(&msg.topic, msg.queue_id);
                    // Java: 重启后 reputFromOffset 恢复为 maxOffset，不重复分发；
                    // 等效检查——queueOffset < 已有单元数的消息已在盘上，跳过。
                    let already = {
                        let g = cq.lock().unwrap();
                        msg.queue_offset < g.max_offset_in_queue()
                    };
                    if !already {
                        cq.lock()
                            .unwrap()
                            .put_message_position_index(tags_code, msg.physical_offset, msg.total_size as i32);
                    }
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
        let outcome = {
            let mut svc = self.schedule_message_service.lock().unwrap();
            svc.deliver_once(
                delay_level,
                now_millis,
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
    pub fn get_message(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max_msg_nums: u32,
    ) -> GetMessageResult {
        self.get_message_with_filter("", topic, queue_id, offset, max_msg_nums, None)
    }

    /// Java: getMessage(group, topic, queueId, offset, maxMsgNums, messageFilter)
    /// （522-696 行）—— group 用于统计（本移植无 stats 服务，仅透传占位），
    /// messageFilter 为空表示不过滤。
    pub fn get_message_with_filter(
        &self,
        _group: &str,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max_msg_nums: u32,
        message_filter: Option<&MessageFilter>,
    ) -> GetMessageResult {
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
                return result;
            }
        };
        // 空结果通路（Java 686-689 行 lazy init：new GetMessageResult(0)）。
        GetMessageResult {
            status,
            msg_found_list: Vec::new(),
            next_begin_offset,
            min_offset: min,
            max_offset: max,
            suggest_pulling_from_slave: false,
            buffer_total_size: 0,
        }
    }

    /// Java: DefaultMessageStore#getOffsetInQueueByTime（735-739 行）
    pub fn get_offset_in_queue_by_time(&self, topic: &str, queue_id: i32, timestamp: i64) -> i64 {
        let cq = self.find_consume_queue(topic, queue_id);
        cq.lock().unwrap().get_offset_in_queue_by_time(timestamp, |phy, _size| {
            self.commit_log.get_message(phy).map(|m| m.store_timestamp)
        })
    }

    /// Java: getMaxOffsetInQueue(topic, queueId)
    pub fn get_max_offset_in_queue(&self, topic: &str, queue_id: i32) -> i64 {
        let cq = self.find_consume_queue(topic, queue_id);
        cq.lock().unwrap().max_offset_in_queue()
    }

    /// Java: getMinOffsetInQueue(topic, queueId) —— ConsumerManageProcessor
    /// 的 queryConsumerOffset 分支依赖（首启 offset=0 判定）
    pub fn get_min_offset_in_queue(&self, topic: &str, queue_id: i32) -> i64 {
        let cq = self.find_consume_queue(topic, queue_id);
        cq.lock().unwrap().min_offset_in_queue()
    }

    /// Java: shutdown()（Java 版还会 flush + 通知清磁盘；std-only 版暂空）
    pub fn shutdown(&self) {}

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

    /// (a) 写 3 条 → dispatch → 按 queueOffset 拉取全量
    #[test]
    fn put_dispatch_then_get_all() {
        let (store, dir) = store("all");
        for i in 0..3 {
            let mut m = inner_msg("TopicA", 0, format!("body-{}", i).as_bytes());
            store.put_message(&mut m);
        }
        store.dispatch_commit_log();

        let result = store.get_message("TopicA", 0, 0, 10);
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
        let result = store.get_message("RealTopic", 3, 0, 10);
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
        let not_yet = store.get_message("RealTopic", 3, 0, 10);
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

        let result = store.get_message("RealTopic", 3, 0, 10);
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

        let result = store.get_message("TopicB", 0, 1, 10);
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

        let hit_max = s.get_message("TopicC", 0, 1, 10);
        assert_eq!(hit_max.status, GetMessageStatus::OffsetOverflowOne);
        assert_eq!(hit_max.next_begin_offset, 1);
        let over_one = s.get_message("TopicC", 0, 2, 10);
        assert_eq!(over_one.status, GetMessageStatus::OffsetOverflowBadly);
        let over_badly = s.get_message("TopicC", 0, 100, 10);
        assert_eq!(over_badly.status, GetMessageStatus::OffsetOverflowBadly);
        let _ = std::fs::remove_dir_all(dir);

        // 空队列：offset 0 与越界 offset 一律 NO_MESSAGE_IN_QUEUE（Java 552-554 行）
        let (empty, dir2) = store("bounds_empty");
        for off in [0, 1, 99] {
            let r = empty.get_message("NoSuchTopic", 0, off, 10);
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
        let result = store.get_message("TopicD", 0, 0, 10);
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

        let r0 = store.get_message("TopicE", 0, 0, 10);
        assert_eq!(r0.msg_found_list.len(), 2);
        assert_eq!(r0.msg_found_list[0].message.body, b"q0-0");
        let r1 = store.get_message("TopicE", 1, 0, 10);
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
        let result = store2.get_message("TopicF", 0, 0, 10);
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
        let r = store.get_message("TopicS", 0, 0, 10);
        assert_eq!(r.status, GetMessageStatus::OffsetTooSmall);
        assert_eq!(r.next_begin_offset, 1);
        assert_eq!(r.min_offset, 1);
        // min 之后仍可拉
        let ok = store.get_message("TopicS", 0, 1, 10);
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
        let r = store.get_message_with_filter("g", "TopicT", 0, 0, 10, Some(&all));
        assert_eq!(r.status, GetMessageStatus::Found);
        assert_eq!(r.msg_found_list.len(), 3);
        assert!(r.buffer_total_size > 0, "bufferTotalSize 须累计");
        assert_eq!(r.next_begin_offset, 3);

        let only_b = MessageFilter::tag("TagB", &["TagB"]);
        let rb = store.get_message_with_filter("g", "TopicT", 0, 0, 10, Some(&only_b));
        assert_eq!(rb.status, GetMessageStatus::Found);
        assert_eq!(rb.msg_found_list.len(), 1);
        assert_eq!(rb.msg_found_list[0].message.body, b"body-TagB");
        // nextBeginOffset 计入被过滤跳过的单元（Java: offset + i / 20）
        assert_eq!(rb.next_begin_offset, 3);

        let none = MessageFilter::tag("Nope", &["Nope"]);
        let rn = store.get_message_with_filter("g", "TopicT", 0, 0, 10, Some(&none));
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
        let r = store.get_message_with_filter("g", "TopicQ", 0, 0, 10, Some(&f));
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
        let r = store.get_message("TopicN", 0, 0, 2);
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
        let r = store2.get_message("TopicZ", 0, 0, 10);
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
}
