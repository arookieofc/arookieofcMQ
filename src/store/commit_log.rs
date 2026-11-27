//! CommitLog —— 1:1 对齐 `org.apache.rocketmq.store.CommitLog`
//!
//! RocketMQ 的核心设计：**所有 Topic 的消息都顺序追加到同一个 CommitLog**，
//! 再由 ReputMessageService 异步分发到各 Topic 的 ConsumeQueue 索引。
//! 这保证磁盘 100% 顺序写 —— 这是 RocketMQ 高吞吐的根基。

use std::path::PathBuf;
use std::sync::Mutex;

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
    Ok,
    EndOfFile,
    /// Java: MESSAGE_SIZE_EXCEEDED（doAppend 的 END_OF_FILE 写满分支）
    MessageSizeExceeded,
    /// Java: MESSAGE_ILLEGAL —— checkMessageConfig 校验失败
    /// （属性超长 / 消息总长超 maxMessageSize / topic 非法）
    MessageIllegal,
    /// Java: PROPERTIES_SIZE_EXCEEDED —— propertiesLength > Short.MAX_VALUE
    PropertiesSizeExceeded,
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
// CommitLog
// ---------------------------------------------------------------------------

pub struct CommitLog {
    pub config: MessageStoreConfig,
    mapped_file_queue: MappedFileQueue,
    /// Java: TopicQueueTable —— 每个 topic+queue 的下一个逻辑偏移
    /// (topic => vec![queue_offset per queue])
    topic_queue_table: Mutex<std::collections::HashMap<String, Vec<i64>>>,
    /// Java: defaultMessageStore.getScheduleMessageService() ——
    /// putMessage 的延迟改写需查 maxDelayLevel（钳位）。Java 版由
    /// DefaultMessageStore 注入；此处持有同一配置的实例。
    schedule_service: super::schedule::ScheduleMessageService,
}

impl CommitLog {
    pub fn new(config: MessageStoreConfig) -> Self {
        let mapped_file_queue = MappedFileQueue::new(
            config.commit_log_store_path(),
            config.mapped_file_size_commit_log,
        );
        let schedule_service = super::schedule::ScheduleMessageService::new(
            super::schedule::DEFAULT_MESSAGE_DELAY_LEVEL,
        );
        Self {
            config,
            mapped_file_queue,
            topic_queue_table: Mutex::new(std::collections::HashMap::new()),
            schedule_service,
        }
    }

    /// Java: CommitLog#load() → recover() —— 启动时加载文件并恢复游标
    pub fn load(&self) -> std::io::Result<usize> {
        let count = self.mapped_file_queue.load()?;
        self.recover();
        Ok(count)
    }

    /// Java: CommitLog#recover() —— 启动恢复：逐文件逐条解码消息，重建 wrotePosition。
    ///
    /// Java 版流程（recoverNormall​y）：
    /// 1. 从倒数第 3 个文件开始扫（更早的按顺序写视为完整）；
    /// 2. 校验 TOTALSIZE > 0 且魔数为 MESSAGE_MAGIC_CODE，CRC 匹配；
    /// 3. 遇到首个非法/不完整消息即认定其后为崩溃残留 → truncateDirtyFiles 截断；
    /// 4. topicQueueTable 按 STORETIMESTAMP/QUEUEOFFSET 重建（此处由
    ///    put_message 的运行时表承担，重启后由 dispatch 幂等性保证一致）。
    fn recover(&self) {
        let files = self.mapped_file_queue.get_files();
        let from = files.len().saturating_sub(3); // Java 同款：只扫末 3 文件
        let mut valid_global: i64 = if files.is_empty() {
            0
        } else {
            files
                .first()
                .map(|f| f.file_from_offset)
                .unwrap_or(0)
        };
        // 更早文件整体视为有效
        if from > 0 {
            valid_global = files[from].file_from_offset;
        }
        for f in &files[from.min(files.len())..] {
            let mut pos = 0usize;
            let mut stopped = false;
            while pos + 4 <= f.file_size() {
                let len_bytes = match f.read_bytes(pos, 4) {
                    Ok(b) => b,
                    Err(_) => {
                        stopped = true;
                        break;
                    }
                };
                let len = i32::from_be_bytes(len_bytes[0..4].try_into().unwrap()) as usize;
                if len <= 0 || pos + len > f.file_size() {
                    stopped = true; // 空洞或半条消息 → 崩溃残留
                    break;
                }
                let raw = match f.read_bytes(pos, len) {
                    Ok(b) => b,
                    Err(_) => {
                        stopped = true;
                        break;
                    }
                };
                // Java: magic 校验（BLANK/未知魔数 → 停）
                match MessageDecoder::decode(&raw) {
                    Some(_) => pos += len,
                    None => {
                        stopped = true;
                        break;
                    }
                }
            }
            valid_global = f.file_from_offset + pos as i64;
            if stopped {
                break;
            }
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
            if level > self.schedule_service.max_delay_level() {
                level = self.schedule_service.max_delay_level();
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
                    return PutMessageResult {
                        status: PutMessageStatus::UnknownError,
                        wrote_offset: -1,
                        queue_offset: -1,
                    }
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
                    // 简化版同步 flush（Java 版由 FlushCommitLogService 异步刷盘）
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
                    return PutMessageResult {
                        status: match other {
                            AppendMessageStatus::MessageSizeExceeded => {
                                PutMessageStatus::MessageSizeExceeded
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

    /// Java: CommitLog#getMessage(offset, size)
    pub fn get_message(&self, offset: i64) -> Option<MessageExt> {
        let files = self.mapped_file_queue.get_files();
        for f in files {
            if offset >= f.file_from_offset
                && offset < f.file_from_offset + f.file_size() as i64
            {
                let pos = (offset - f.file_from_offset) as usize;
                let decoded = f.read_message(pos)?;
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
        None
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
}
