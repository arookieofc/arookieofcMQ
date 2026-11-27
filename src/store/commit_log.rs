//! CommitLog —— 1:1 对齐 `org.apache.rocketmq.store.CommitLog`
//!
//! RocketMQ 的核心设计：**所有 Topic 的消息都顺序追加到同一个 CommitLog**，
//! 再由 ReputMessageService 异步分发到各 Topic 的 ConsumeQueue 索引。
//! 这保证磁盘 100% 顺序写 —— 这是 RocketMQ 高吞吐的根基。

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::common::message::{
    message_const, message_sys_flag, MessageDecoder, MessageExt, MessageExtBrokerInner,
};
use super::mapped_file::AppendMessageStatus;
use super::mapped_file_queue::MappedFileQueue;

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
    /// （CommitLog.java:1207 `wakeupCustomer`）。std-only 同步刷盘无等待模型，
    /// 此处仅为线语义兼容保留，put_message 恒不返回。
    FlushDiskTimeout,
    /// Java: FLUSH_SLAVE_TIMEOUT（:22）—— SYNC_MASTER 同步复制超时
    /// （CommitLog.java:721/838）。单机版恒不返回，见 put_message 注释。
    FlushSlaveTimeout,
    /// Java: SLAVE_NOT_AVAILABLE（:23）—— SYNC_MASTER 下 slave 不可用
    /// （CommitLog.java:885）。单机版恒不返回。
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
                    // 简化版同步 flush（Java 版由 FlushCommitLogService 异步刷盘）。
                    // Java: submitFlushRequest/submitReplicaRequest（CommitLog.java:848-890）——
                    // SYNC_FLUSH 且 waitStoreMsgOK=true 时 GroupCommit 等待（超时 →
                    // FLUSH_DISK_TIMEOUT，见 1207 行）；waitStoreMsgOK=false 时仅
                    // wakeup 即返 PUT_OK；SYNC_MASTER 且 waitStoreMsgOK 时等 slave
                    // （不可用 → SLAVE_NOT_AVAILABLE，超时 → FLUSH_SLAVE_TIMEOUT）。
                    // std-only 单机同步落盘：WAIT_STORE_MSG_OK=false 跳过等待语义
                    // （此处先用注释占位；FLUSH_*/SLAVE_* 变体为线语义兼容保留，
                    // 单机路径恒不返回）。
                    mf.flush(0);
                    return PutMessageResult {
                        status: PutMessageStatus::Ok,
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
    fn recover_truncates_trailing_garbage() {
        let dir = std::env::temp_dir().join("arookieofc_mq_cl_recover_gc");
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
}
