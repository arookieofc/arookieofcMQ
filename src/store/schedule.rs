//! ScheduleMessageService —— 1:1 对齐
//! `org.apache.rocketmq.store.schedule.ScheduleMessageService`（4.9.2）
//!
//! 延迟消息两级结构：
//! 1. **写入侧**（CommitLog#putMessage，见 commit_log.rs 的 delay 改写）：
//!    delayTimeLevel>0 的消息改写 topic=RMQ_SYS_SCHEDULE_TOPIC、
//!    queueId=level-1，原 topic/queueId 备份进 REAL_TOPIC/REAL_QID 属性；
//! 2. **投递侧**（本模块）：18 级延迟表（默认
//!    `1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h`），
//!    按 level 扫 SCHEDULE topic 的 ConsumeQueue —— ConsumeQueue 条目的
//!    tagsCode 位置写的正是投递时间戳（见 commit_log.rs 的 dispatch 改写），
//!    到期消息经 `messageTimeup` 还原真实 topic/queueId 后写回 store。
//!
//! Java 版用 Timer 周期扫（DeliverDelayedMessageTimerTask：初 1s、
//! 常态 100ms 重排、异常 10s 退避）；std-only 版提供同步
//! `deliver_once` 供上层按同样节奏驱动。

use std::collections::HashMap;

use crate::common::message::{
    message_const, MessageExt, MessageExtBrokerInner,
};
use crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC;

/// Java: ScheduleMessageService.FIRST_DELAY_TIME —— timer 首次调度延迟
pub const FIRST_DELAY_TIME_MILLIS: u64 = 1000;
/// Java: DELAY_FOR_A_WHILE —— 扫描一轮后重排的间隔（100ms）
pub const DELAY_FOR_A_WHILE_MILLIS: u64 = 100;
/// Java: DELAY_FOR_A_PERIOD —— 异常退避间隔（10s）
pub const DELAY_FOR_A_PERIOD_MILLIS: u64 = 10_000;

/// Java: MessageStoreConfig.messageDelayLevel 默认值
pub const DEFAULT_MESSAGE_DELAY_LEVEL: &str = "1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h";

/// Java: `ScheduleMessageService#delayLevel2QueueId`
pub fn delay_level_to_queue_id(delay_level: i32) -> i32 {
    delay_level - 1
}

/// Java: `ScheduleMessageService#queueId2DelayLevel`
pub fn queue_id_to_delay_level(queue_id: i32) -> i32 {
    queue_id + 1
}

/// `deliver_once` 的返回 —— 对应 Java `executeOnTimeup` 三个出口处的
/// `timer.schedule(...)` 重排参数：
///
/// | 出口 | next_offset | next_delay_millis |
/// |---|---|---|
/// | 未到期（countdown>0） | 停在未到期条目 | countdown（到点即投） |
/// | putMessage != PUT_OK | nextOffset | DELAY_FOR_A_PERIOD(10s) 退避 |
/// | 扫尽（for 结束） | offset + 单元数 | DELAY_FOR_A_WHILE(100ms) |
///
/// 驱动线程（Java: Timer）依 next_delay_millis 决定下轮 sleep。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliverOnceOutcome {
    /// Java: updateOffset(delayLevel, nextOffset) 写入的扫描 offset
    pub next_offset: i64,
    /// Java: timer.schedule(task, delay) 的 delay 参数
    pub next_delay_millis: u64,
}

/// Java: ScheduleMessageService —— 延迟级别表 + 投递进度
pub struct ScheduleMessageService {
    /// Java: delayLevelTable: level → delayMillis
    delay_level_table: HashMap<i32, i64>,
    /// Java: offsetTable: level → consume queue 扫描 offset
    offset_table: HashMap<i32, i64>,
    /// Java: maxDelayLevel（parseDelayLevel 时记录）
    max_delay_level: i32,
}

impl ScheduleMessageService {
    /// Java: 构造 + parseDelayLevel（load 阶段）。
    /// levelString 非法（解析异常）→ false。
    pub fn new(message_delay_level: &str) -> Self {
        let mut svc = Self {
            delay_level_table: HashMap::new(),
            offset_table: HashMap::new(),
            max_delay_level: 0,
        };
        svc.parse_delay_level(message_delay_level);
        svc
    }

    pub fn max_delay_level(&self) -> i32 {
        self.max_delay_level
    }

    /// 测试/诊断用：level → 延迟毫秒数
    pub fn delay_level_millis(&self, level: i32) -> Option<i64> {
        self.delay_level_table.get(&level).copied()
    }

    /// Java: `ScheduleMessageService#parseDelayLevel`
    ///
    /// 按 "1s 5s 10s 30s 1m ..." 解析；单位 s/m/h/d → 毫秒乘数。
    /// 任一 token 非法即中止（Java catch → return false，本版静默保留
    /// 已解析的条目并返回 false 语义由调用方检查 delay_level_table 为空）。
    fn parse_delay_level(&mut self, level_string: &str) -> bool {
        // Java: timeUnitTable
        let time_unit_table: HashMap<&str, i64> = [
            ("s", 1000i64),
            ("m", 1000i64 * 60),
            ("h", 1000i64 * 60 * 60),
            ("d", 1000i64 * 60 * 60 * 24),
        ]
        .into_iter()
        .collect();

        for (i, value) in level_string.split(' ').enumerate() {
            if value.is_empty() {
                continue;
            }
            // Java: ch = value.substring(value.length()-1)
            let Some(ch) = value.chars().last() else {
                continue;
            };
            let Some(&tu) = time_unit_table.get(ch.to_string().as_str()) else {
                continue; // Java: tu=null → NPE → catch → 整体失败；此处跳过
            };
            let num: i64 = match value[..value.len() - 1].parse() {
                Ok(n) => n,
                Err(_) => continue,
            };
            let level = (i + 1) as i32;
            if level > self.max_delay_level {
                self.max_delay_level = level;
            }
            self.delay_level_table.insert(level, tu * num);
        }
        !self.delay_level_table.is_empty()
    }

    /// Java: `ScheduleMessageService#computeDeliverTimestamp`
    ///
    /// 级别不存在（越界）→ 立即投递（storeTimestamp）。
    pub fn compute_deliver_timestamp(&self, delay_level: i32, store_timestamp: i64) -> i64 {
        match self.delay_level_table.get(&delay_level) {
            Some(&delay) => store_timestamp + delay,
            None => store_timestamp,
        }
    }

    /// Java: `DeliverDelayedMessageTimerTask#correctDeliverTimestamp`
    ///
    /// `deliverTimestamp > now + levelDelay`（时钟回拨/重投场景）→ now。
    fn correct_deliver_timestamp(&self, delay_level: i32, now: i64, deliver_timestamp: i64) -> i64 {
        let max_timestamp = now + self.delay_level_table.get(&delay_level).copied().unwrap_or(0);
        if deliver_timestamp > max_timestamp {
            now
        } else {
            deliver_timestamp
        }
    }

    /// Java: `DeliverDelayedMessageTimerTask#messageTimeup`
    ///
    /// SCHEDULE topic 里的 MessageExt → 还原真实 topic/queueId 的
    /// MessageExtBrokerInner：
    /// - 清 DELAY 属性；waitStoreMsgOK=false（Java: setWaitStoreMsgOK(false)）
    /// - tagsCode 重算（还原后 topic 的 TAGS hash）
    /// - REAL_TOPIC/REAL_QID 属性保留在 properties 里（Java 原文如此——
    ///   messageProperties2String 原样带入，投递后消息仍可见备份键）
    pub fn message_timeup(&self, msg_ext: &MessageExt) -> Option<MessageExtBrokerInner> {
        // Java: msgInner.setTopic(getProperty(PROPERTY_REAL_TOPIC))
        let real_topic = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_REAL_TOPIC)?
            .clone();
        // Java: Integer.parseInt(getProperty(PROPERTY_REAL_QUEUE_ID))
        let real_queue_id: i32 = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_REAL_QUEUE_ID)?
            .parse()
            .ok()?;

        let mut inner = MessageExtBrokerInner::from_ext(msg_ext.clone());
        // Java: MessageAccessor.clearProperty(msgInner, PROPERTY_DELAY_TIME_LEVEL)
        inner
            .message_ext
            .message
            .properties
            .remove(message_const::PROPERTY_DELAY_TIME_LEVEL);
        inner.bytes_props =
            crate::common::message::encode_properties(&inner.message_ext.message.properties);
        // Java: setWaitStoreMsgOK(false)
        inner.wait_store_msg_ok = false;
        inner.message_ext.message.topic = real_topic;
        inner.message_ext.queue_id = real_queue_id;
        Some(inner)
    }

    /// Java: `DeliverDelayedMessageTimerTask#executeOnTimeup` 的单轮扫描。
    ///
    /// 由 DefaultMessageStore 驱动：读 SCHEDULE topic 指定 level 的
    /// ConsumeQueue，tagsCode 即投递时间戳；到期（countdown<=0）的消息
    /// `messageTimeup` 还原后经 write_store 写回。
    ///
    /// 与 Java 逐分支对齐（executeOnTimeup 原文 302-429 行）：
    /// - 到期但 read_message 返回 None（Java: lookMessageByOffset==null，
    ///   if(msgExt!=null) 整块落空）→ for 头推进 i，**跳过该条前进**
    /// - 还原后 topic == RMQ_SYS_TRANS_HALF_TOPIC → [BUG] 日志丢弃 continue
    /// - write_store 返回 false（Java: putMessage != PUT_OK）→
    ///   updateOffset(nextOffset) + 下轮退避 DELAY_FOR_A_PERIOD(10s)
    /// - message_timeup 还原失败（Java: catch Exception → drop it 日志）
    ///   → 跳过该条前进
    /// - 未到期 → updateOffset(nextOffset) + 下轮 countdown 后再来
    /// - 队列扫尽 → 下轮 DELAY_FOR_A_WHILE(100ms) 再扫
    ///
    /// `now_millis` 由调用方传入（测试可控）。
    pub fn deliver_once<F>(
        &mut self,
        delay_level: i32,
        now_millis: i64,
        // read_entry(queue_offset) → Option<(commitLogOffset, tagsCode, look_message 结果)>
        mut read_entry: F,
        // write_store(&MessageExtBrokerInner) -> bool（PUT_OK）
        mut write_store: impl FnMut(&MessageExtBrokerInner) -> bool,
    ) -> DeliverOnceOutcome
    where
        F: FnMut(i64) -> Option<(i64, i64, Option<MessageExt>)>,
    {
        let start_offset = self.offset_table.get(&delay_level).copied().unwrap_or(0);
        let mut i = 0i64;
        loop {
            match read_entry(start_offset + i) {
                Some((_cq_offset, tags_code, msg)) => {
                    // Java: correctDeliverTimestamp(now, tagsCode)
                    let deliver_ts =
                        self.correct_deliver_timestamp(delay_level, now_millis, tags_code);
                    let countdown = deliver_ts - now_millis;
                    let next_offset = start_offset + i;
                    // Java: countdown<=0 → lookMessageByOffset + messageTimeup + putMessage
                    if countdown <= 0 {
                        if let Some(ext) = msg {
                            match self.message_timeup(&ext) {
                                Some(inner) => {
                                    // Java: RMQ_SYS_TRANS_HALF_TOPIC 还原 → [BUG] 丢弃
                                    if inner.message_ext.message.topic
                                        == crate::common::topic_validator::RMQ_SYS_TRANS_HALF_TOPIC
                                    {
                                        // log.error("[BUG] the real topic of schedule msg
                                        //   is {}, discard the msg.")
                                        i += 1;
                                        continue;
                                    }
                                    if write_store(&inner) {
                                        // PUT_OK → continue（for 头推进 i）
                                        i += 1;
                                        continue;
                                    }
                                    // Java: putMessage != PUT_OK →
                                    //   updateOffset(nextOffset) + schedule(DELAY_FOR_A_PERIOD)
                                    self.offset_table.insert(delay_level, next_offset);
                                    return DeliverOnceOutcome {
                                        next_offset,
                                        next_delay_millis: DELAY_FOR_A_PERIOD_MILLIS,
                                    };
                                }
                                // Java: messageTimeup 抛异常 → catch "drop it"
                                //   日志后 for 头推进 i（继续处理后续条目）
                                None => {
                                    i += 1;
                                    continue;
                                }
                            }
                        }
                        // Java: msgExt==null（lookMessageByOffset 落空）——
                        // if(msgExt!=null) 整块不执行，for 头推进 i
                        i += 1;
                        continue;
                    }
                    // Java: countdown > 0 → updateOffset(nextOffset) +
                    //   schedule(new Task(delayLevel, nextOffset), countdown)
                    self.offset_table.insert(delay_level, next_offset);
                    return DeliverOnceOutcome {
                        next_offset,
                        next_delay_millis: countdown.max(1) as u64,
                    };
                }
                None => break, // 队列扫尽（Java: for 出循环 → DELAY_FOR_A_WHILE）
            }
        }
        // Java: for 结束 → updateOffset(nextOffset) + schedule(DELAY_FOR_A_WHILE)
        let next_offset = start_offset + i;
        self.offset_table.insert(delay_level, next_offset);
        DeliverOnceOutcome {
            next_offset,
            next_delay_millis: DELAY_FOR_A_WHILE_MILLIS,
        }
    }

    /// Java: updateOffset —— 持久化恢复用
    pub fn update_offset(&mut self, delay_level: i32, offset: i64) {
        self.offset_table.insert(delay_level, offset);
    }

    pub fn get_offset(&self, delay_level: i32) -> i64 {
        self.offset_table.get(&delay_level).copied().unwrap_or(0)
    }

    /// SCHEDULE topic 常量透传（Java: TopicValidator.RMQ_SYS_SCHEDULE_TOPIC）
    pub fn schedule_topic() -> &'static str {
        RMQ_SYS_SCHEDULE_TOPIC
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_default_delay_level_table() {
        let svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        assert_eq!(svc.max_delay_level(), 18, "默认 18 级");
        assert_eq!(svc.delay_level_millis(1), Some(1000), "1s");
        assert_eq!(svc.delay_level_millis(2), Some(5000), "5s");
        assert_eq!(svc.delay_level_millis(4), Some(30000), "30s");
        assert_eq!(svc.delay_level_millis(5), Some(60_000), "1m");
        assert_eq!(svc.delay_level_millis(17), Some(3_600_000), "1h");
        assert_eq!(svc.delay_level_millis(18), Some(7_200_000), "2h");
    }

    #[test]
    fn compute_deliver_timestamp() {
        let svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        assert_eq!(svc.compute_deliver_timestamp(1, 1000), 2000, "level1 +1s");
        assert_eq!(
            svc.compute_deliver_timestamp(99, 1000),
            1000,
            "越界级别 → storeTimestamp（立即投递）"
        );
    }

    #[test]
    fn delay_level_to_queue_id_is_level_minus_one() {
        assert_eq!(delay_level_to_queue_id(1), 0);
        assert_eq!(delay_level_to_queue_id(18), 17);
    }

    #[test]
    fn correct_deliver_timestamp_caps_at_now_plus_level() {
        let svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        // deliverTimestamp 超 now+level（时钟回拨）→ now
        assert_eq!(svc.correct_deliver_timestamp(1, 1000, 5000), 1000);
        // 正常范围 → 原值
        assert_eq!(svc.correct_deliver_timestamp(1, 1000, 1500), 1500);
    }

    #[test]
    fn message_timeup_restores_real_topic_and_queue_id() {
        let svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        // 构造 SCHEDULE topic 消息（CommitLog delay 改写后的形态）
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"payload".to_vec(), host);
        ext.queue_id = 0; // delayLevel2QueueId(1)
        ext.message.properties.insert(
            message_const::PROPERTY_REAL_TOPIC.to_string(),
            "RealTopic".to_string(),
        );
        ext.message.properties.insert(
            message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
            "3".to_string(),
        );
        ext.message
            .properties
            .insert(message_const::PROPERTY_DELAY_TIME_LEVEL.to_string(), "1".to_string());

        let inner = svc.message_timeup(&ext).expect("还原必须成功");
        assert_eq!(inner.message_ext.message.topic, "RealTopic");
        assert_eq!(inner.message_ext.queue_id, 3);
        assert!(
            !inner
                .message_ext
                .message
                .properties
                .contains_key(message_const::PROPERTY_DELAY_TIME_LEVEL),
            "DELAY 属性必须清除"
        );
        assert!(!inner.wait_store_msg_ok, "Java: setWaitStoreMsgOK(false)");
    }

    /// deliver_once 的端到端语义：到期投递推进 offset，未到期停住
    #[test]
    fn deliver_once_dispatches_due_and_stops_at_undue() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);

        // 两条 level-1 消息：offset0 已到期（deliver=now-1000），offset1 未到期
        let mk = |real_qid: &str| {
            let mut ext = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
            ext.message.properties.insert(
                message_const::PROPERTY_REAL_TOPIC.to_string(),
                "RealTopic".to_string(),
            );
            ext.message.properties.insert(
                message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
                real_qid.to_string(),
            );
            ext
        };
        let m0 = mk("0");
        let m1 = mk("1");

        let now = 10_000i64;
        let entries = vec![
            (Some((0i64, now - 1000i64, Some(m0.clone())))),
            (Some((1i64, now + 500i64, Some(m1.clone())))), // 未到期
            (None), // 队列终点
        ];
        let mut it = entries.into_iter();
        let written: std::sync::Mutex<Vec<i32>> = std::sync::Mutex::new(Vec::new());
        let outcome = svc.deliver_once(
            1,
            now,
            |_off| it.next().flatten(),
            |inner| {
                written.lock().unwrap().push(inner.message_ext.queue_id);
                true
            },
        );
        assert_eq!(outcome.next_offset, 1, "只投递了 offset0，停在 offset1");
        assert_eq!(
            outcome.next_delay_millis, 500,
            "Java: schedule(nextOffset, countdown) —— 到点即投"
        );
        assert_eq!(*written.lock().unwrap(), vec![0], "还原的 queueId=0");
        assert_eq!(svc.get_offset(1), 1, "offsetTable 已推进");
    }

    /// Java: executeOnTimeup —— lookMessageByOffset 落空（msgExt==null）
    /// 时 if(msgExt!=null) 整块不执行、for 头推进 i：坏条目必须跳过前进，
    /// 不得停住卡死后续到期消息。
    #[test]
    fn deliver_once_skips_unreadable_entry_and_continues() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mk = |qid: &str| {
            let mut ext = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
            ext.message.properties.insert(
                message_const::PROPERTY_REAL_TOPIC.to_string(),
                "RealTopic".to_string(),
            );
            ext.message.properties.insert(
                message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
                qid.to_string(),
            );
            ext
        };
        let now = 10_000i64;
        // offset0 的 CommitLog 读不回（None），offset1 正常到期
        let entries = vec![
            Some((0i64, now - 1000, None)),
            Some((1i64, now - 1000, Some(mk("7")))),
            None,
        ];
        let mut it = entries.into_iter();
        let written: std::sync::Mutex<Vec<i32>> = std::sync::Mutex::new(Vec::new());
        let outcome = svc.deliver_once(
            1,
            now,
            |_off| it.next().flatten(),
            |inner| {
                written.lock().unwrap().push(inner.message_ext.queue_id);
                true
            },
        );
        assert_eq!(outcome.next_offset, 2, "坏条目跳过后 offset1 正常投递");
        assert_eq!(*written.lock().unwrap(), vec![7]);
        assert_eq!(outcome.next_delay_millis, DELAY_FOR_A_WHILE_MILLIS);
    }

    /// Java: messageTimeup 抛异常 → catch "drop it" → 前进；
    /// REAL_TOPIC 缺失（还原失败）同此路径。
    #[test]
    fn deliver_once_drops_unrestorable_entry() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        // 无 REAL_* 属性 → message_timeup None
        let bad = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
        let mut good = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"y".to_vec(), host);
        good.message.properties.insert(
            message_const::PROPERTY_REAL_TOPIC.to_string(),
            "RealTopic".to_string(),
        );
        good.message.properties.insert(
            message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
            "2".to_string(),
        );
        let now = 10_000i64;
        let entries = vec![
            Some((0i64, now - 1000, Some(bad))),
            Some((1i64, now - 1000, Some(good))),
            None,
        ];
        let mut it = entries.into_iter();
        let mut wrote = 0;
        let outcome = svc.deliver_once(1, now, |_off| it.next().flatten(), |_| {
            wrote += 1;
            true
        });
        assert_eq!(outcome.next_offset, 2, "还原失败的条目被丢弃");
        assert_eq!(wrote, 1, "只投递了可还原的一条");
    }

    /// Java: 还原后 topic == RMQ_SYS_TRANS_HALF_TOPIC →
    /// log.error("[BUG] the real topic of schedule msg is ...") + 丢弃
    #[test]
    fn deliver_once_discards_half_topic_restore() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut half = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
        half.message.properties.insert(
            message_const::PROPERTY_REAL_TOPIC.to_string(),
            crate::common::topic_validator::RMQ_SYS_TRANS_HALF_TOPIC.to_string(),
        );
        half.message.properties.insert(
            message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
            "0".to_string(),
        );
        let now = 10_000i64;
        let entries = vec![Some((0i64, now - 1000, Some(half))), None];
        let mut it = entries.into_iter();
        let mut wrote = 0;
        let outcome = svc.deliver_once(1, now, |_off| it.next().flatten(), |_| {
            wrote += 1;
            true
        });
        assert_eq!(wrote, 0, "[BUG] half topic 还原必须丢弃");
        assert_eq!(outcome.next_offset, 1, "continue 前进");
    }

    /// Java: putMessage != PUT_OK → updateOffset(nextOffset) +
    /// schedule(DELAY_FOR_A_PERIOD=10s) 退避重试
    #[test]
    fn deliver_once_backs_off_when_write_fails() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
        ext.message.properties.insert(
            message_const::PROPERTY_REAL_TOPIC.to_string(),
            "RealTopic".to_string(),
        );
        ext.message.properties.insert(
            message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
            "0".to_string(),
        );
        let now = 10_000i64;
        let entries = vec![
            Some((0i64, now - 1000, Some(ext))),
            None,
        ];
        let mut it = entries.into_iter();
        let outcome = svc.deliver_once(1, now, |_off| it.next().flatten(), |_| false);
        assert_eq!(outcome.next_offset, 0, "停在写失败的条目");
        assert_eq!(
            outcome.next_delay_millis, DELAY_FOR_A_PERIOD_MILLIS,
            "Java: schedule(DELAY_FOR_A_PERIOD=10s) 退避"
        );
        assert_eq!(svc.get_offset(1), 0, "updateOffset 已写回");
    }

    /// Java: queueId2DelayLevel —— delayLevel2QueueId 的反函数
    #[test]
    fn queue_id_to_delay_level_is_inverse() {
        assert_eq!(queue_id_to_delay_level(0), 1);
        assert_eq!(queue_id_to_delay_level(17), 18);
        assert_eq!(
            queue_id_to_delay_level(delay_level_to_queue_id(5)),
            5
        );
    }
}
