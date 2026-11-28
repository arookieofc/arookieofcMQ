//! ProcessQueue —— 1:1 对齐 `org.apache.rocketmq.client.impl.consumer.ProcessQueue`
//! （rocketmq-all-4.9.2 tag，`client/.../impl/consumer/ProcessQueue.java`）
//!
//! Java 行号锚点（tag 实测）：字段区见 Java:41-64；`cleanExpiredMsg` 见 Java:77-125；
//! `putMessage` 见 Java:127-165；`getMaxSpan` 见 Java:168-183；`removeMessage` 见
//! Java:185-216；orderly 三件套（`rollback` Java:246-258、`commit` Java:260-281、
//! `makeMessageToConsumeAgain` Java:283-297、`takeMessages` Java:299-329、
//! `hasTempMessage` Java:331-335）与 `clear`（Java:345-360）；锁/废弃/时间戳见 Java:41-64 访问器。
//!
//! 单进程形态：`ReadWriteLock` 收敛为 `std::sync::Mutex<Inner>`，
//! `AtomicLong` 计数收敛为 `Inner` 内的 `i64`（同锁保护），
//! 时间戳用 `SystemTime::now` 毫秒（仅用于过期/锁超时判断，不入单测断言）。

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::common::message::{MessageExt, message_const};

// ---------------------------------------------------------------------------
// 常量 —— 对齐 ProcessQueue.java:41-64 静态量 + 调用方约定
// ---------------------------------------------------------------------------

/// Java: `ProcessQueue#REBALANCE_LOCK_MAX_LIVE_TIME`（ProcessQueue.java:42-43，
/// 默认 30000ms；`isLockExpired` 判定阈值）。
pub const REBALANCE_LOCK_MAX_LIVE_TIME_MILLIS: i64 = 30_000;

/// Java: `ProcessQueue#REBALANCE_LOCK_INTERVAL`（ProcessQueue.java:44，
/// 默认 20000ms；`lockMQPeriodically` 周期）。
pub const REBALANCE_LOCK_INTERVAL_MILLIS: i64 = 20_000;

/// Java: `ProcessQueue#PULL_MAX_IDLE_TIME`（ProcessQueue.java:45，默认 120000ms；
/// `isPullExpired` 判定阈值，见 Java:70-72）。
/// 偏差：Java 为 `private`；此处收敛为模块内私有，调用方经 `is_pull_expired()` 判定。
const PULL_MAX_IDLE_TIME_MILLIS: i64 = 120_000;

/// Java: `ConsumeMessageConcurrentlyService#cleanExpiredMsg` 单次扫描上限 16 条。
pub const CLEAN_EXPIRED_MSG_MAX_SCAN: usize = 16;

/// 当前毫秒墙钟（仅用于 idle/expire/lock 判断）。
pub fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Default)]
struct Inner {
    /// Java: `msgTreeMap`（ProcessQueue.java:48，`TreeMap<Long, MessageExt>`，key = queueOffset）
    tree: BTreeMap<i64, MessageExt>,
    /// Java: `msgCount`（ProcessQueue.java:49）
    count: i64,
    /// Java: `msgSize`（ProcessQueue.java:50，body 字节累加）
    size_bytes: i64,
    /// Java: `consumingMsgOrderlyTreeMap`（ProcessQueue.java:55，orderly 取出待提交区）
    consuming_orderly: BTreeMap<i64, MessageExt>,
    /// Java: `consuming`（ProcessQueue.java:63，一次分发标记：put 置 true，take 取空复位）
    consuming: bool,
    /// Java: `msgAccCnt`（ProcessQueue.java:64，累计消费计数）
    msg_acc_cnt: i64,
    /// Java: `tryUnlockTimes`（ProcessQueue.java:56）
    try_unlock_times: i64,
    /// Java: `queueOffsetMax`（ProcessQueue.java:57）
    queue_offset_max: i64,
    /// Java: `locked`
    locked: bool,
    /// Java: `lastLockTimestamp`
    last_lock_timestamp: i64,
    /// Java: `dropped`
    dropped: bool,
    /// Java: `lastPullTimestamp`
    last_pull_timestamp: i64,
    /// Java: `lastConsumeTimestamp`
    last_consume_timestamp: i64,
}

/// Java: `ProcessQueue`（`ProcessQueue.java:41-64`）。
#[derive(Debug)]
pub struct ProcessQueue {
    inner: Mutex<Inner>,
}

impl Default for ProcessQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl ProcessQueue {
    /// Java: 隐式无参构造（各时间戳初值 `System.currentTimeMillis()`）。
    pub fn new() -> Self {
        let now = now_millis();
        Self {
            inner: Mutex::new(Inner {
                last_lock_timestamp: now,
                last_pull_timestamp: now,
                last_consume_timestamp: now,
                ..Default::default()
            }),
        }
    }

    // -- 写入 ----------------------------------------------------------

    /// Java: `putMessage(List<MessageExt>)`（ProcessQueue.java:127-165）。
    ///
    /// 返回 `dispatchToConsume`：树非空且此前未分发（`consuming == false`）时为 true
    /// （Java:143-146；调用方据此决定是否提交消费请求，置位后 `takeMessages` 取空才复位）。
    pub fn put_message(&self, msgs: Vec<MessageExt>) -> bool {
        let mut inner = self.inner.lock().unwrap();
        // Java:132-140 —— 同 key 覆写（`TreeMap#put`）不计 valid、不推 `queueOffsetMax`、
        // 不累 `msgSize`；仅新 key 累加（注意 Java 直接赋值 `queueOffsetMax = offset`，
        // 非取大，见 Java:137）。
        let mut valid_msg_cnt: i64 = 0;
        for msg in &msgs {
            if inner.tree.insert(msg.queue_offset, msg.clone()).is_none() {
                valid_msg_cnt += 1;
                inner.queue_offset_max = msg.queue_offset;
                inner.size_bytes += msg.message.body.len() as i64;
            }
        }
        inner.count += valid_msg_cnt;
        // Java:143-146 —— 树非空且未分发时置位并返回 true。
        let mut dispatch_to_consume = false;
        if !inner.tree.is_empty() && !inner.consuming {
            dispatch_to_consume = true;
            inner.consuming = true;
        }
        // Java:148-157 —— 仅取最后一条的 `PROPERTY_MAX_OFFSET` 换算后赋值（>0 才覆写，
        // 非累加；commit 侧无 acc 语句）。
        if let Some(last) = msgs.last() {
            if let Some(property) = last
                .message
                .get_property(message_const::PROPERTY_MAX_OFFSET)
            {
                // 偏差：Java `Long.parseLong` 失败抛 `NumberFormatException`（读锁内未捕获，
                // 上浮调用方）；此处解析失败视为无该属性（不覆写、不抛错）。
                if let Ok(total) = property.parse::<i64>() {
                    let acc_total = total - last.queue_offset;
                    if acc_total > 0 {
                        inner.msg_acc_cnt = acc_total;
                    }
                }
            }
        }
        dispatch_to_consume
    }

    // -- 读取 ----------------------------------------------------------

    /// Java: `getMaxSpan`（ProcessQueue.java:168-183）。
    ///
    /// 非空树返回 `lastKey - firstKey`（Java:172-174）；空树返回 0。
    pub fn get_max_span(&self) -> i64 {
        let inner = self.inner.lock().unwrap();
        if inner.tree.len() < 2 {
            return 0;
        }
        let first = inner.tree.keys().next().copied().unwrap_or(0);
        let last = inner.tree.keys().next_back().copied().unwrap_or(0);
        last - first
    }

    /// Java: `removeMessage(List<MessageExt>)`（ProcessQueue.java:185-216）。
    ///
    /// 入锁即刷新 `lastConsumeTimestamp`（Java:187-190）；按 `queueOffset` 摘除并
    /// 扣减计数/字节（Java:195-202）；返回下一待消费位点：树曾非空 → 先取
    /// `queueOffsetMax + 1`（Java:193），摘除后仍非空则改取 `firstKey`（Java:204-206）；
    /// 树本为空 → -1（Java `result = -1` 初值，Java:186）。
    pub fn remove_message(&self, msgs: &[MessageExt]) -> i64 {
        let mut inner = self.inner.lock().unwrap();
        // Java:187-190 —— 入写锁即刷新（无论树空否）。
        inner.last_consume_timestamp = now_millis();
        let mut result = -1;
        if !inner.tree.is_empty() {
            // Java:193 —— 先取最大位点 + 1（注意 `queueOffsetMax` 为最后一次新 key
            // 插入的 offset 直接赋值，见 putMessage Java:137）。
            result = inner.queue_offset_max + 1;
            let mut removed_cnt: i64 = 0;
            for msg in msgs {
                if let Some(old) = inner.tree.remove(&msg.queue_offset) {
                    removed_cnt -= 1;
                    inner.size_bytes -= old.message.body.len() as i64;
                }
            }
            inner.count += removed_cnt;
            if !inner.tree.is_empty() {
                result = inner.tree.keys().next().copied().unwrap_or(result);
            }
        }
        result
    }

    /// Java: `getMsgCount` / `getMsgSize`（`ProcessQueue.java:41-64` 访问器）。
    pub fn msg_count(&self) -> i64 {
        self.inner.lock().unwrap().count
    }

    /// Java: `getMsgSize`。
    pub fn msg_size_bytes(&self) -> i64 {
        self.inner.lock().unwrap().size_bytes
    }

    /// Java: `getMsgAccCnt`。
    pub fn msg_acc_cnt(&self) -> i64 {
        self.inner.lock().unwrap().msg_acc_cnt
    }

    /// Java: `getQueueOffsetMax`（orderly 位点推进用）。
    pub fn queue_offset_max(&self) -> i64 {
        self.inner.lock().unwrap().queue_offset_max
    }

    // -- orderly 取/提交/回滚 ------------------------------------------

    /// Java: `takeMessages(int batchSize)`（ProcessQueue.java:299-329）。
    ///
    /// 从树头取出至多 `batch_size` 条移入 `consumingMsgOrderlyTreeMap` 并返回；
    /// 计数/字节不动（Java:306-316 内无 count/size 语句，扣减只在 `commit`）；
    /// 入锁即刷新 `lastConsumeTimestamp`（Java:304）；结果为空（树本空或
    /// `batchSize == 0`）时复位分发标记 `consuming = false`（Java:318-320，
    /// 下一次 `putMessage` 可再次分发）。
    /// 调用方持有顺序消费互斥时调用。
    pub fn take_messages(&self, batch_size: usize) -> Vec<MessageExt> {
        let mut inner = self.inner.lock().unwrap();
        // Java:301-304 —— 入写锁即刷新。
        inner.last_consume_timestamp = now_millis();
        let mut out = Vec::new();
        let keys: Vec<i64> = inner.tree.keys().take(batch_size).copied().collect();
        for k in keys {
            if let Some(msg) = inner.tree.remove(&k) {
                inner.consuming_orderly.insert(k, msg.clone());
                out.push(msg);
            }
        }
        if out.is_empty() {
            inner.consuming = false;
        }
        out
    }

    /// Java: `commit()`（ProcessQueue.java:260-281）。
    ///
    /// 按暂存区规模扣减计数、逐条扣减字节（Java:265-268），清空暂存区；
    /// 返回 `lastOffset + 1`（Java:270-272），暂存区为空时返回 -1；
    /// 不碰时间戳（Java commit 内无 timestamp 语句；`lastConsumeTimestamp`
    /// 只在 `takeMessages`/`removeMessage` 侧刷新）。
    pub fn commit(&self) -> i64 {
        let mut inner = self.inner.lock().unwrap();
        if inner.consuming_orderly.is_empty() {
            return -1;
        }
        let last = inner
            .consuming_orderly
            .keys()
            .next_back()
            .copied()
            .unwrap_or(-1);
        // 先按不可变借用汇总，再可变扣减（同锁内分两步，避免借用冲突）。
        let body_total: i64 = inner
            .consuming_orderly
            .values()
            .map(|m| m.message.body.len() as i64)
            .sum();
        let staged = inner.consuming_orderly.len() as i64;
        inner.count -= staged;
        inner.size_bytes -= body_total;
        inner.consuming_orderly.clear();
        last + 1
    }

    /// Java: `rollback()`（ProcessQueue.java:246-258）。
    ///
    /// 将暂存区消息搬回 `msgTreeMap`（`putAll` 覆写语义，Java:250）后清空暂存区；
    /// 计数/字节不动（take 时未扣、此处不加，与 commit 侧对称）。
    pub fn rollback(&self) {
        let mut inner = self.inner.lock().unwrap();
        let back: Vec<(i64, MessageExt)> = inner
            .consuming_orderly
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        for (k, msg) in back {
            inner.tree.insert(k, msg);
        }
        inner.consuming_orderly.clear();
    }

    /// Java: `clear()`（ProcessQueue.java:345-360）。
    ///
    /// 清空消息树 + 顺序暂存区，计数/字节/最大位点归零（`msgAccCnt` 不动，
    /// Java 原文亦不重置；`consuming` 分发标记不动，Java 原文亦不碰）。
    /// LitePull `seek` 前清缓存用（`clearMessageQueueInCache`）。
    pub fn clear(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.tree.clear();
        inner.consuming_orderly.clear();
        inner.count = 0;
        inner.size_bytes = 0;
        inner.queue_offset_max = 0;
    }

    /// Java: `makeMessageToConsumeAgain(List<MessageExt>)`（ProcessQueue.java:283-297）。
    ///
    /// 逐条先从顺序暂存区摘除、再按原 queueOffset 回填消息树（Java:288-289，
    /// `TreeMap#put` 覆写语义）；计数/字节不动（Java 内无 count/size 语句；
    /// take 时未扣，此处不加）。
    /// 并发消费失败的消息插回树头部（按原 queueOffset 回填）。
    pub fn make_message_to_consume_again(&self, msgs: Vec<MessageExt>) {
        let mut inner = self.inner.lock().unwrap();
        for msg in msgs {
            let offset = msg.queue_offset;
            inner.consuming_orderly.remove(&offset);
            inner.tree.insert(offset, msg);
        }
    }

    /// Java: `hasTempMessage`（ProcessQueue.java:331-335）。
    ///
    /// 注意：检查的是消息树 `msgTreeMap` 是否非空（`return !msgTreeMap.isEmpty()`，
    /// Java:335），而非顺序暂存区；树空（或锁中断）时 Java 分别返回 false/true，
    /// 此处锁不可中断，树空即 false。
    pub fn has_temp_message(&self) -> bool {
        !self.inner.lock().unwrap().tree.is_empty()
    }

    // -- 过期清理 --------------------------------------------------------

    /// Java: `cleanExpiredMsg(DefaultMQPushConsumer)`（ProcessQueue.java:77-125）。
    ///
    /// - 顺序消费时直接返回（Java:78-80；调用方传 `is_consume_orderly`）；
    /// - 逐轮窥视树头，以 `CONSUME_START_TIME` 戳
    ///  （`MessageAccessor#getConsumeStartTimeStamp`）判定
    ///   `now - consumeStart > consumeTimeout 分钟`（Java:88，注意基线是消费开始戳，
    ///   不是 `storeTimestamp`）；首条未过期即停（Java:90-92 `break`），
    ///   轮数上限定为入场树规模与 16 的较小者（Java:82）；
    /// - 过期条目经 `send_back` 回送（调用方传 `sendMessageBack(msg, 3)`，
    ///   Java:103；此处以返回 bool 表达回送成败，替代 Java 的抛错面）；
    ///   回送成功且该条仍为树头（`firstKey` 重检，Java:108）时才经摘除
    ///   （等价 `removeMessage(singleton)`，Java:110，刷新 `lastConsumeTimestamp`
    ///   并扣减计数/字节）。
    ///
    /// 返回成功回送并摘除的过期条目（Java 原文返回 void；此处返回明细以便调用方
    /// 计数/测试断言）。
    /// 偏差：`CONSUME_START_TIME` 缺失或非数字时按未过期处理并停轮（Java 读锁内
    /// `Long.parseLong` 未捕获 `NumberFormatException`，会上浮中断本轮；此处不抛，
    /// 调用方应在投递前落戳，见 `MessageExt#set_consume_start_timestamp`）。
    pub fn clean_expired_msg(
        &self,
        is_consume_orderly: bool,
        consume_timeout_minutes: u64,
        send_back: impl Fn(&MessageExt) -> bool,
    ) -> Vec<MessageExt> {
        if is_consume_orderly {
            return Vec::new();
        }
        let mut expired = Vec::new();
        // Java:82 —— 轮数上限入场即定（`loop = min(size, 16)`）。
        let rounds = self
            .inner
            .lock()
            .unwrap()
            .tree
            .len()
            .min(CLEAN_EXPIRED_MSG_MAX_SCAN);
        for _ in 0..rounds {
            // Java:86-96 —— 读锁下窥视树头（`firstEntry`）。
            let head: Option<(i64, MessageExt)> = {
                let inner = self.inner.lock().unwrap();
                inner.tree.first_key_value().map(|(k, v)| (*k, v.clone()))
            };
            let Some((head_key, head_msg)) = head else {
                break;
            };
            // Java:88 —— 消费开始戳基线（分钟 → 毫秒：`consumeTimeout * 60 * 1000`）。
            let due = head_msg
                .get_consume_start_timestamp()
                .and_then(|s| s.parse::<i64>().ok())
                .map(|start| now_millis() - start > consume_timeout_minutes as i64 * 60 * 1000)
                .unwrap_or(false);
            if !due {
                break;
            }
            // Java:101-123 —— 回送（Java:103）；失败则记日志后继续下一轮，
            // 此处以 `continue` 对应（不摘除、不计入返回）。
            if !send_back(&head_msg) {
                continue;
            }
            // Java:105-117 —— 写锁下重检树头仍是该条（Java:108）才摘除。
            let mut inner = self.inner.lock().unwrap();
            let still_head = !inner.tree.is_empty()
                && inner.tree.first_key_value().map(|(k, _)| *k) == Some(head_key);
            if still_head {
                // 等价 `removeMessage(singleton)`（Java:110 经 Java:185-216）。
                inner.last_consume_timestamp = now_millis();
                if let Some(msg) = inner.tree.remove(&head_key) {
                    inner.count -= 1;
                    inner.size_bytes -= msg.message.body.len() as i64;
                    expired.push(msg);
                }
            }
        }
        expired
    }

    // -- 锁 / 废弃 / 时间戳 ----------------------------------------------

    /// Java: `setLocked/setLastLockTimestamp/isLocked`
    pub fn set_locked(&self, locked: bool) {
        let mut inner = self.inner.lock().unwrap();
        inner.locked = locked;
        if locked {
            inner.last_lock_timestamp = now_millis();
        }
    }

    /// 测试/单机形态：直接设定锁时间戳（Java 无此 API，仅测试用）。
    pub fn set_last_lock_timestamp_for_test(&self, ts: i64) {
        self.inner.lock().unwrap().last_lock_timestamp = ts;
    }

    /// Java: `isLocked`
    pub fn is_locked(&self) -> bool {
        self.inner.lock().unwrap().locked
    }

    /// Java: `isLockExpired`（`now - lastLockTimestamp > REBALANCE_LOCK_MAX_LIVE_TIME`）。
    pub fn is_lock_expired(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        now_millis() - inner.last_lock_timestamp > REBALANCE_LOCK_MAX_LIVE_TIME_MILLIS
    }

    /// Java: `setDropped/isDropped`
    pub fn set_dropped(&self, dropped: bool) {
        self.inner.lock().unwrap().dropped = dropped;
    }

    /// Java: `isDropped`
    pub fn is_dropped(&self) -> bool {
        self.inner.lock().unwrap().dropped
    }

    /// Java: `getLastPullTimestamp/setLastPullTimestamp`
    pub fn last_pull_timestamp(&self) -> i64 {
        self.inner.lock().unwrap().last_pull_timestamp
    }

    /// Java: `setLastPullTimestamp(System.currentTimeMillis())` 拉取后刷新。
    pub fn update_last_pull_timestamp(&self) {
        self.inner.lock().unwrap().last_pull_timestamp = now_millis();
    }

    /// Java: `getLastConsumeTimestamp`
    pub fn last_consume_timestamp(&self) -> i64 {
        self.inner.lock().unwrap().last_consume_timestamp
    }

    /// Java: `incTryUnlockTimes/decTryUnlockTimes/getTryUnlockTimes`
    pub fn inc_try_unlock_times(&self) {
        self.inner.lock().unwrap().try_unlock_times += 1;
    }

    /// Java: `getTryUnlockTimes`
    pub fn try_unlock_times(&self) -> i64 {
        self.inner.lock().unwrap().try_unlock_times
    }

    /// 拉取空闲是否超时（`now - lastPull > PULL_MAX_IDLE_TIME`，Java 拉取链判定）。
    pub fn is_pull_expired(&self) -> bool {
        now_millis() - self.last_pull_timestamp() > PULL_MAX_IDLE_TIME_MILLIS
    }

    /// 快照树内全部 queueOffset（升序；测试与位点核对用，Java 无此 API）。
    pub fn snapshot_offsets(&self) -> Vec<i64> {
        self.inner.lock().unwrap().tree.keys().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddrV4};

    fn msg_at(offset: i64, store_ts: i64) -> MessageExt {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut m = MessageExt::new("TopicTest", vec![1, 2, 3], host);
        m.queue_offset = offset;
        m.store_timestamp = store_ts;
        m
    }

    fn msg_with_consume_start(offset: i64, consume_start_ms: i64) -> MessageExt {
        let mut m = msg_at(offset, 0);
        m.set_consume_start_timestamp(&consume_start_ms.to_string());
        m
    }

    #[test]
    fn put_remove_and_span() {
        // Java putMessage Java:127-165 / removeMessage Java:185-216 / getMaxSpan Java:168-183。
        let pq = ProcessQueue::new();
        // 首次分发 true（consuming false→true，Java:143-146），再次分发 false。
        assert!(pq.put_message(vec![msg_at(10, now_millis()), msg_at(11, now_millis())]));
        assert!(!pq.put_message(vec![msg_at(12, now_millis())]));
        assert_eq!(pq.msg_count(), 3);
        assert_eq!(pq.msg_size_bytes(), 9);
        assert_eq!(pq.get_max_span(), 2);
        assert_eq!(pq.queue_offset_max(), 12);
        // 覆写旧 key：不计 valid、不推 queueOffsetMax、不累字节（Java:134-139）。
        let mut overwrite = msg_at(11, now_millis());
        overwrite.message.body = vec![9; 10];
        pq.put_message(vec![overwrite]);
        assert_eq!(pq.msg_count(), 3);
        assert_eq!(pq.msg_size_bytes(), 9);
        assert_eq!(pq.queue_offset_max(), 12);
        // 摘除头部两条 → 树仍非空 → 下一位点为树头 12（Java:204-206）。
        let next = pq.remove_message(&[msg_at(10, 0), msg_at(11, 0)]);
        assert_eq!(next, 12);
        assert_eq!(pq.msg_count(), 1);
        // 摘除最后一条 → 树空 → queueOffsetMax + 1（Java:193）。
        let next = pq.remove_message(&[msg_at(12, 0)]);
        assert_eq!(next, 13);
        assert_eq!(pq.msg_count(), 0);
        // 空树 span 为 0；空树摘除返回 -1（Java:186 初值）。
        assert_eq!(pq.get_max_span(), 0);
        assert_eq!(pq.remove_message(&[msg_at(99, 0)]), -1);
    }

    #[test]
    fn put_assigns_msg_acc_cnt_from_max_offset() {
        // Java putMessage Java:148-157：仅最后一条的 PROPERTY_MAX_OFFSET 换算后赋值（非累加）。
        let pq = ProcessQueue::new();
        let mut a = msg_at(10, now_millis());
        a.message
            .put_property(message_const::PROPERTY_MAX_OFFSET, "100");
        pq.put_message(vec![msg_at(9, now_millis()), a]);
        assert_eq!(pq.msg_acc_cnt(), 90);
        // 再次 put 赋值覆盖而非累加。
        let mut b = msg_at(10, now_millis());
        b.message
            .put_property(message_const::PROPERTY_MAX_OFFSET, "50");
        pq.put_message(vec![b]);
        assert_eq!(pq.msg_acc_cnt(), 40);
        // 无该属性时保持原值。
        pq.put_message(vec![msg_at(11, now_millis())]);
        assert_eq!(pq.msg_acc_cnt(), 40);
    }

    #[test]
    fn dispatch_flag_resets_only_on_empty_take() {
        // Java putMessage Java:143-146 + takeMessages Java:318-320。
        let pq = ProcessQueue::new();
        assert!(pq.put_message(vec![msg_at(0, now_millis())]));
        // 非空取出不复位：再次 put 不分发。
        let batch = pq.take_messages(10);
        assert_eq!(batch.len(), 1);
        assert!(!pq.put_message(vec![msg_at(1, now_millis())]));
        // 排空后再空取一次 → 复位 → 下一次 put 重新分发。
        let drained = pq.take_messages(10);
        assert_eq!(drained.len(), 1);
        assert!(pq.take_messages(10).is_empty());
        assert!(pq.put_message(vec![msg_at(2, now_millis())]));
    }

    #[test]
    fn take_keeps_counters_commit_deducts_and_leaves_timestamp() {
        // Java takeMessages Java:299-329（计数不动+刷新戳）
        // / commit Java:260-281（按暂存区扣减+不碰戳）/ rollback Java:246-258。
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at(0, now_millis()), msg_at(1, now_millis()), msg_at(2, now_millis())]);
        assert!(pq.has_temp_message());
        let t0 = pq.last_consume_timestamp();
        std::thread::sleep(std::time::Duration::from_millis(20));
        // take：移入暂存区但计数/字节不动。
        let batch = pq.take_messages(2);
        assert_eq!(batch.len(), 2);
        assert_eq!(pq.msg_count(), 3);
        assert_eq!(pq.msg_size_bytes(), 9);
        assert_eq!(pq.snapshot_offsets(), vec![2]);
        assert!(pq.has_temp_message());
        assert!(pq.last_consume_timestamp() > t0);
        // 回滚：搬回树，计数/字节不动。
        pq.rollback();
        assert_eq!(pq.msg_count(), 3);
        assert_eq!(pq.snapshot_offsets(), vec![0, 1, 2]);
        // 再次取出全部并提交 → 返回 last + 1，计数/字节按暂存区扣减。
        let batch = pq.take_messages(10);
        assert_eq!(batch.len(), 3);
        assert!(pq.snapshot_offsets().is_empty());
        assert!(!pq.has_temp_message());
        let t1 = pq.last_consume_timestamp();
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(pq.commit(), 3);
        assert_eq!(pq.msg_count(), 0);
        assert_eq!(pq.msg_size_bytes(), 0);
        assert_eq!(pq.last_consume_timestamp(), t1);
        // 空提交返回 -1
        assert_eq!(pq.commit(), -1);
    }

    #[test]
    fn reconsume_again_requeues_without_double_count() {
        // Java makeMessageToConsumeAgain Java:283-297：回填不碰计数；暂存区同步摘除。
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at(5, now_millis()), msg_at(6, now_millis())]);
        let batch = pq.take_messages(2);
        assert_eq!(pq.msg_count(), 2);
        pq.make_message_to_consume_again(vec![batch[0].clone()]);
        assert_eq!(pq.snapshot_offsets(), vec![5]);
        assert_eq!(pq.msg_count(), 2);
        assert_eq!(pq.msg_size_bytes(), 6);
        // 暂存区仅剩 offset=6：commit 返回 6 + 1 并扣减一条。
        assert_eq!(pq.commit(), 7);
        assert_eq!(pq.msg_count(), 1);
    }

    #[test]
    fn clean_expired_msg_uses_consume_start_basis() {
        // Java cleanExpiredMsg Java:77-125：CONSUME_START_TIME 基线 + 首条未过期即停。
        let pq = ProcessQueue::new();
        let now = now_millis();
        // timeout 15 分钟：start 在 16 分钟前 → 过期；start 为 now → 未过期；无戳 → 未过期。
        pq.put_message(vec![
            msg_with_consume_start(0, now - 16 * 60 * 1000),
            msg_with_consume_start(1, now),
            msg_at(2, now),
        ]);
        // 顺序消费直接返回（Java:78-80），树不动且不得回送。
        let none = pq.clean_expired_msg(true, 15, |_| panic!("orderly 不得回送"));
        assert!(none.is_empty());
        assert_eq!(pq.snapshot_offsets(), vec![0, 1, 2]);
        let sent_back = std::cell::RefCell::new(Vec::new());
        let expired = pq.clean_expired_msg(false, 15, |m| {
            sent_back.borrow_mut().push(m.queue_offset);
            true
        });
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].queue_offset, 0);
        assert_eq!(*sent_back.borrow(), vec![0]);
        assert_eq!(pq.snapshot_offsets(), vec![1, 2]);
        // 树头未过期即停：后继不再扫描（Java:90-92）。
        assert!(pq.clean_expired_msg(false, 15, |_| panic!("未过期不得回送")).is_empty());
        // 回送失败不摘除（Java:121-123 catch 后继续；此处失败即跳过该条）。
        let kept = pq.clean_expired_msg(false, 15, |_| false);
        assert!(kept.is_empty());
        assert_eq!(pq.snapshot_offsets(), vec![1, 2]);
    }

    #[test]
    fn clean_expired_msg_caps_sixteen_per_round() {
        // Java:82 —— 单轮至多 16 条。
        let pq = ProcessQueue::new();
        let now = now_millis();
        let stale: Vec<MessageExt> = (0..20)
            .map(|o| msg_with_consume_start(o, now - 60 * 60 * 1000))
            .collect();
        pq.put_message(stale);
        let first = pq.clean_expired_msg(false, 15, |_| true);
        assert_eq!(first.len(), 16);
        assert_eq!(pq.snapshot_offsets().len(), 4);
        let second = pq.clean_expired_msg(false, 15, |_| true);
        assert_eq!(second.len(), 4);
        assert!(pq.snapshot_offsets().is_empty());
    }

    #[test]
    fn lock_expiry_and_drop_flags() {        // Java isLockExpired：now - lastLock > 30000；dropped 标记读写。
        let pq = ProcessQueue::new();
        assert!(!pq.is_dropped());
        pq.set_dropped(true);
        assert!(pq.is_dropped());
        pq.set_locked(true);
        assert!(pq.is_locked());
        assert!(!pq.is_lock_expired());
        pq.set_last_lock_timestamp_for_test(now_millis() - REBALANCE_LOCK_MAX_LIVE_TIME_MILLIS - 1_000);
        assert!(pq.is_lock_expired());
        assert!(!pq.is_pull_expired());
        pq.update_last_pull_timestamp();
        assert!(!pq.is_pull_expired());
    }

    #[test]
    fn clear_resets_tree_and_counters() {
        // Java ProcessQueue.java:345-360：树/暂存区/计数/字节/最大位点归零。
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at(7, now_millis()), msg_at(8, now_millis())]);
        let _ = pq.take_messages(1);
        assert!(pq.has_temp_message());
        pq.clear();
        assert_eq!(pq.msg_count(), 0);
        assert_eq!(pq.msg_size_bytes(), 0);
        assert_eq!(pq.queue_offset_max(), 0);
        assert!(!pq.has_temp_message());
        assert!(pq.snapshot_offsets().is_empty());
    }
}
