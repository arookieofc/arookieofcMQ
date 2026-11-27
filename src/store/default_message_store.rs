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

use std::collections::HashMap;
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
    /// Java: NO_MESSAGE_IN_QUEUE（offset == max，追平消费进度）
    NoMessageInQueue,
    /// Java: OFFSET_OVERFLOW_BADLY
    OffsetOverflowBadly,
    /// Java: OFFSET_OVERFLOW_ONE
    OffsetOverflowOne,
    /// Java: OFFSET_TOO_SMALL
    OffsetTooSmall,
}

/// 对齐 org.apache.rocketmq.store.GetMessageResult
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
    pub schedule_message_service: Mutex<ScheduleMessageService>,
}

impl DefaultMessageStore {
    /// Java: new DefaultMessageStore(config, ...)
    pub fn new(config: MessageStoreConfig) -> Self {
        let commit_log = CommitLog::new(config.clone());
        let schedule_message_service = Mutex::new(ScheduleMessageService::new(
            crate::store::schedule::DEFAULT_MESSAGE_DELAY_LEVEL,
        ));
        Self {
            config,
            commit_log,
            consume_queue_table: Mutex::new(HashMap::new()),
            reput_from_offset: Mutex::new(0),
            schedule_message_service,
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
        Ok(())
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

    /// Java: getMessage(group, topic, queueId, offset, maxMsgNums) → GetMessageResult
    pub fn get_message(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max_msg_nums: u32,
    ) -> GetMessageResult {
        let cq = self.find_consume_queue(topic, queue_id);
        let (max, cq_guard) = {
            let g = cq.lock().unwrap();
            (g.max_offset_in_queue(), ())
        };
        let _ = cq_guard;
        let min = 0i64; // 简化：未实现已删除区间（Java: minOffsetByTime）

        // Java getMessage 的 offset 判定序
        let status = if offset == max {
            GetMessageStatus::NoMessageInQueue
        } else if offset == max + 1 {
            GetMessageStatus::OffsetOverflowOne
        } else if offset > max {
            GetMessageStatus::OffsetOverflowBadly
        } else if offset < min {
            GetMessageStatus::OffsetTooSmall
        } else {
            GetMessageStatus::Found
        };
        if status != GetMessageStatus::Found {
            return GetMessageResult {
                status,
                msg_found_list: vec![],
                next_begin_offset: offset,
                min_offset: min,
                max_offset: max,
            };
        }

        let mut list = Vec::new();
        let mut next = offset;
        while next < max && list.len() < max_msg_nums as usize {
            let unit = { cq.lock().unwrap().get_index_buffer(next) };
            match unit {
                Some((phys_offset, _size, _tags)) => {
                    if let Some(ext) = self.commit_log.get_message(phys_offset) {
                        list.push(ext);
                    }
                    next += 1;
                }
                None => break,
            }
        }
        GetMessageResult {
            status: GetMessageStatus::Found,
            msg_found_list: list,
            next_begin_offset: next,
            min_offset: min,
            max_offset: max,
        }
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

    /// (c) offset == max → NO_MESSAGE_IN_QUEUE；offset > max → 溢出状态
    #[test]
    fn offset_boundaries() {
        let (store, dir) = store("bounds");
        let mut m = inner_msg("TopicC", 0, b"x");
        store.put_message(&mut m);
        store.dispatch_commit_log();

        let hit_max = store.get_message("TopicC", 0, 1, 10);
        assert_eq!(hit_max.status, GetMessageStatus::NoMessageInQueue);
        let over_one = store.get_message("TopicC", 0, 2, 10);
        assert_eq!(over_one.status, GetMessageStatus::OffsetOverflowOne);
        let over_badly = store.get_message("TopicC", 0, 100, 10);
        assert_eq!(over_badly.status, GetMessageStatus::OffsetOverflowBadly);
        let _ = std::fs::remove_dir_all(dir);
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
}
