//! CommitLog —— 1:1 对齐 `org.apache.rocketmq.store.CommitLog`
//!
//! RocketMQ 的核心设计：**所有 Topic 的消息都顺序追加到同一个 CommitLog**，
//! 再由 ReputMessageService 异步分发到各 Topic 的 ConsumeQueue 索引。
//! 这保证磁盘 100% 顺序写 —— 这是 RocketMQ 高吞吐的根基。

use std::path::PathBuf;
use std::sync::Mutex;

use crate::common::message::{MessageDecoder, MessageExt, MessageExtBrokerInner};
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
    /// 存储根目录
    pub store_path_root_dir: PathBuf,
}

impl Default for MessageStoreConfig {
    fn default() -> Self {
        Self {
            mapped_file_size_commit_log: 1024 * 1024 * 1024,
            mapped_file_size_consume_queue: 300_000,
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
    MessageSizeExceeded,
    UnknownError,
}

#[derive(Debug, Clone)]
pub struct PutMessageResult {
    pub status: PutMessageStatus,
    pub wrote_offset: i64,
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
}

impl CommitLog {
    pub fn new(config: MessageStoreConfig) -> Self {
        let mapped_file_queue = MappedFileQueue::new(
            config.commit_log_store_path(),
            config.mapped_file_size_commit_log,
        );
        Self {
            config,
            mapped_file_queue,
            topic_queue_table: Mutex::new(std::collections::HashMap::new()),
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
        let topic = inner.message_ext.message.topic.clone();
        let queue_id = inner.message_ext.queue_id;

        // Java: checkMessageAndReturnSize —— 消息超过单文件上限直接拒绝。
        // （Java 版对比 maxMessageSize 配置；此处用单文件大小作等价上限）
        let encoded_probe = MessageDecoder::encode(inner);
        if encoded_probe.len() > self.config.mapped_file_size_commit_log {
            return PutMessageResult {
                status: PutMessageStatus::MessageSizeExceeded,
                wrote_offset: -1,
            };
        }

        // Java: topicQueueTable 取下一个逻辑偏移，写入消息头 QUEUEOFFSET。
        // 注意自增时机：Java 的 doAppend 只在**字节成功落盘后**才
        // `topicQueueTable.put(key, ++queueOffset)`；失败路径（尺寸超限、
        // 写入异常）不消耗编号 → ConsumeQueue 的 queueOffset 不会出现空洞。
        // 此处对齐：尺寸检查先行，自增挪到 Ok 分支。
        let queue_offset = {
            let mut table = self.topic_queue_table.lock().unwrap();
            let offsets = table.entry(topic.clone()).or_default();
            while offsets.len() <= queue_id as usize {
                offsets.push(0);
            }
            offsets[queue_id as usize]
        };
        inner.message_ext.queue_offset = queue_offset;

        // 定位写入文件（Java: checkMessageAndReturnSize + getLastMappedFile）。
        // EndOfFile 时 Java 版回到 doAppend 外层循环 → 创建新文件重试一次。
        // Java: putMessage 的 do-while —— EndOfFile 在同一次调用内滚动新文件重试，
        // 因此对调用方而言结果几乎总是 Ok（无限循环由磁盘空间耗尽兜底）。
        for _ in 0..100 {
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
                    };
                }
                AppendMessageStatus::EndOfFile => {
                    // Java: 返回 END_OF_FILE 后由外层循环创建新文件。
                    // 此时末文件未满，max_offset 仍在旧文件内 → 必须按
                    // "末文件起始 + 单文件大小" 定位下一个文件
                    let next = match self.mapped_file_queue.get_last_mapped_file() {
                        Some(f) => f.file_from_offset + f.file_size() as i64,
                        None => max_offset + 1,
                    };
                    self.mapped_file_queue
                        .get_last_mapped_file_by_offset(next, true);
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
                    }
                }
            }
        }
        PutMessageResult {
            status: PutMessageStatus::UnknownError,
            wrote_offset: -1,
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
        let (cl, dir) = commit_log("no_consume");
        // (a) 一条超限消息被拒
        let mut too_big = inner_msg("T", 0, &[0u8; 2048]); // 2KB > 1KB 单文件
        let r = cl.put_message(&mut too_big);
        assert_eq!(r.status, PutMessageStatus::MessageSizeExceeded);
        // (b) 后续正常消息必须拿到 queueOffset=0，而不是 1
        let mut m = inner_msg("T", 0, b"ok");
        let r2 = cl.put_message(&mut m);
        assert_eq!(r2.status, PutMessageStatus::Ok);
        assert_eq!(m.message_ext.queue_offset, 0, "被拒消息不得消耗编号");
        let _ = std::fs::remove_dir_all(dir);
    }
}
