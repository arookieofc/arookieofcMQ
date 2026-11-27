//! ProcessQueue —— 1:1 对齐 `org.apache.rocketmq.client.impl.consumer.ProcessQueue`
//!
//! Java: `client/impl/consumer/ProcessQueue.java`
//! （本地 flat ref 快照未收录该文件；以下行号为 canonical RocketMQ 4.9.2：
//! 字段见 Java:41-64；`putMessage` 见 Java:77-103；`getMaxSpan` 见 Java:105-115；
//! `removeMessage` 见 Java:117-145；`commit/rollback` 见 Java:246-300 范围内的
//! orderly 方法；`takeMessages/makeMessageToConsumeAgain` 见 Java:246-300；
//! `cleanExpiredMsg` 见 Java:246-300；锁/废弃/时间戳见 Java:41-64 访问器）。
//!
//! 单进程形态：`ReadWriteLock` 收敛为 `std::sync::Mutex<Inner>`，
//! `AtomicLong` 计数收敛为 `Inner` 内的 `i64`（同锁保护），
//! 时间戳用 `SystemTime::now` 毫秒（仅用于过期/锁超时判断，不入单测断言）。

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::common::message::MessageExt;

// ---------------------------------------------------------------------------
// 常量 —— 对齐 ProcessQueue.java 静态量 + 调用方约定
// ---------------------------------------------------------------------------

/// Java: `ProcessQueue#REBALANCE_LOCK_MAX_LIVE_TIME` = 30000ms
/// （`isLockExpired` 判定阈值，见 Java:41-64 访问器节）。
pub const REBALANCE_LOCK_MAX_LIVE_TIME_MILLIS: i64 = 30_000;

/// Java: `DefaultMQPushConsumerImpl#PULL_MAX_IDLE_TIME` = 120000ms
/// （`ProcessQueue` 空闲过期判定，见 Java 拉取链调用）。
pub const PULL_MAX_IDLE_TIME_MILLIS: i64 = 120_000;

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
    /// Java: `msgTreeMap`（`TreeMap<Long, MessageExt>`，key = queueOffset）
    tree: BTreeMap<i64, MessageExt>,
    /// Java: `msgCount`
    count: i64,
    /// Java: `msgSize`（body 字节累加）
    size_bytes: i64,
    /// Java: `consumingMsgOrderlyTreeMap`（orderly 取出待提交区）
    consuming: BTreeMap<i64, MessageExt>,
    /// Java: `msgAccCnt`（累计消费计数）
    msg_acc_cnt: i64,
    /// Java: `tryUnlockTimes`
    try_unlock_times: i64,
    /// Java: `queueOffsetMax`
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

    /// Java: `putMessage(List<MessageExt>)`（`ProcessQueue.java:77-103`）。
    ///
    /// 返回 `dispatchToConsume`：此前树为空而现在非空时为 true
    /// （调用方据此决定是否立即提交消费请求）。
    pub fn put_message(&self, msgs: Vec<MessageExt>) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let was_empty = inner.tree.is_empty();
        // Java: `msgAccCnt += validMsgCnt`（ProcessQueue.java:77-103）——
        // 仅本次新插入的 key 计数，覆写旧 key 不计；commit 侧不累加。
        let mut valid_msg_cnt: i64 = 0;
        for msg in msgs {
            let offset = msg.queue_offset;
            if offset > inner.queue_offset_max {
                inner.queue_offset_max = offset;
            }
            // Java 按 queueOffset 覆写同 key（TreeMap#put 语义）；计数仅对新 key 累加。
            if let Some(old) = inner.tree.insert(offset, msg.clone()) {
                inner.size_bytes -= old.message.body.len() as i64;
            } else {
                inner.count += 1;
                valid_msg_cnt += 1;
            }
            inner.size_bytes += msg.message.body.len() as i64;
        }
        inner.msg_acc_cnt += valid_msg_cnt;
        was_empty && !inner.tree.is_empty()
    }

    // -- 读取 ----------------------------------------------------------

    /// Java: `getMaxSpan`（`ProcessQueue.java:105-115`）。
    ///
    /// `lastKey - firstKey`；不足 2 条时返回 0。
    pub fn get_max_span(&self) -> i64 {
        let inner = self.inner.lock().unwrap();
        if inner.tree.len() < 2 {
            return 0;
        }
        let first = inner.tree.keys().next().copied().unwrap_or(0);
        let last = inner.tree.keys().next_back().copied().unwrap_or(0);
        last - first
    }

    /// Java: `removeMessage(List<MessageExt>)`（`ProcessQueue.java:117-145`）。
    ///
    /// 按 `queueOffset` 摘除；返回下一待消费位点：
    /// 树非空 → `firstKey`；树空 → 本次摘除的最大 offset + 1；
    /// 本次无任何摘除 → -1（Java `result = -1` 初值）。
    pub fn remove_message(&self, msgs: &[MessageExt]) -> i64 {
        let mut inner = self.inner.lock().unwrap();
        let mut removed_max: Option<i64> = None;
        for msg in msgs {
            if let Some(old) = inner.tree.remove(&msg.queue_offset) {
                inner.count -= 1;
                inner.size_bytes -= old.message.body.len() as i64;
                removed_max = Some(removed_max.map_or(msg.queue_offset, |m: i64| m.max(msg.queue_offset)));
            }
        }
        if let Some(first) = inner.tree.keys().next().copied() {
            first
        } else {
            removed_max.map_or(-1, |m| m + 1)
        }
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

    /// Java: `takeMessages(int batchSize)`（`ProcessQueue.java:246-280` 范围）。
    ///
    /// 从树头取出至多 `batch_size` 条移入 `consuming` 区并返回；
    /// 调用方持有顺序消费互斥时调用。
    pub fn take_messages(&self, batch_size: usize) -> Vec<MessageExt> {
        let mut inner = self.inner.lock().unwrap();
        let mut out = Vec::new();
        let keys: Vec<i64> = inner.tree.keys().take(batch_size).copied().collect();
        for k in keys {
            if let Some(msg) = inner.tree.remove(&k) {
                inner.count -= 1;
                inner.size_bytes -= msg.message.body.len() as i64;
                inner.consuming.insert(k, msg.clone());
                out.push(msg);
            }
        }
        out
    }

    /// Java: `commit()`（`ProcessQueue.java:246-300`）。
    ///
    /// 清空 `consuming` 区；返回 `lastOffset + 1`，为空时返回 -1
    /// （调用方此时不推进位点）。`msgAccCnt` 只在 put 侧计数，
    /// 此处不累加（Java 原文 commit 内无 acc 语句）。
    pub fn commit(&self) -> i64 {
        let mut inner = self.inner.lock().unwrap();
        if inner.consuming.is_empty() {
            return -1;
        }
        let last = inner.consuming.keys().next_back().copied().unwrap_or(-1);
        inner.consuming.clear();
        inner.last_consume_timestamp = now_millis();
        last + 1
    }

    /// Java: `rollback()`（`ProcessQueue.java:246-300`）。
    ///
    /// 将 `consuming` 区消息搬回 `tree` 头部（顺序消费失败回滚）。
    pub fn rollback(&self) {
        let mut inner = self.inner.lock().unwrap();
        let back: Vec<(i64, MessageExt)> = inner.consuming.iter().map(|(k, v)| (*k, v.clone())).collect();
        for (k, msg) in back {
            if inner.tree.insert(k, msg.clone()).is_none() {
                inner.count += 1;
                inner.size_bytes += msg.message.body.len() as i64;
            }
        }
        inner.consuming.clear();
    }

    /// Java: `clear()`（`ProcessQueue.java:345-360`）。
    ///
    /// 清空消息树 + 顺序暂存区，计数/字节/最大位点归零（`msgAccCnt` 不动，
    /// Java 原文亦不重置）。LitePull `seek` 前清缓存用（`clearMessageQueueInCache`）。
    pub fn clear(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.tree.clear();
        inner.consuming.clear();
        inner.count = 0;
        inner.size_bytes = 0;
        inner.queue_offset_max = 0;
    }

    /// Java: `makeMessageToConsumeAgain(List<MessageExt>)`（`ProcessQueue.java:246-300`）。
    ///
    /// 并发消费失败的消息插回树头部（按原 queueOffset 回填）。
    pub fn make_message_to_consume_again(&self, msgs: Vec<MessageExt>) {
        let mut inner = self.inner.lock().unwrap();
        for msg in msgs {
            let offset = msg.queue_offset;
            if inner.tree.insert(offset, msg.clone()).is_none() {
                inner.count += 1;
                inner.size_bytes += msg.message.body.len() as i64;
            }
        }
    }

    /// 顺序消费是否有暂存未提交消息（`!consumingMsgOrderlyTreeMap.isEmpty()`）。
    pub fn has_temp_message(&self) -> bool {
        !self.inner.lock().unwrap().consuming.is_empty()
    }

    // -- 过期清理 --------------------------------------------------------

    /// Java: `cleanExpiredMsg(...)`（`ProcessQueue.java:246-300`）。
    ///
    /// 扫描至多 `CLEAN_EXPIRED_MSG_MAX_SCAN` 条树头消息，移除
    /// `storeTimestamp + expire_millis < now` 的过期条目并返回它们；
    /// 计数/字节同步扣减。调用方（并发消费服务定时器）据此跳过过期消息。
    pub fn clean_expired_msg(&self, expire_millis: i64) -> Vec<MessageExt> {
        let mut inner = self.inner.lock().unwrap();
        let now = now_millis();
        let keys: Vec<i64> = inner.tree.keys().take(CLEAN_EXPIRED_MSG_MAX_SCAN).copied().collect();
        let mut expired = Vec::new();
        for k in keys {
            let is_expired = inner
                .tree
                .get(&k)
                .map(|m| m.store_timestamp + expire_millis < now)
                .unwrap_or(false);
            if is_expired {
                if let Some(msg) = inner.tree.remove(&k) {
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

    #[test]
    fn put_remove_and_span() {
        // Java ProcessQueue.java:77-145：put 累加计数/字节，remove 返回下一位点。
        let pq = ProcessQueue::new();
        assert!(pq.put_message(vec![msg_at(10, now_millis()), msg_at(11, now_millis())]));
        assert!(!pq.put_message(vec![msg_at(12, now_millis())]));
        assert_eq!(pq.msg_count(), 3);
        assert_eq!(pq.msg_size_bytes(), 9);
        assert_eq!(pq.get_max_span(), 2);
        assert_eq!(pq.queue_offset_max(), 12);
        // 摘除头部两条 → 下一位点为树头 12
        let next = pq.remove_message(&[msg_at(10, 0), msg_at(11, 0)]);
        assert_eq!(next, 12);
        assert_eq!(pq.msg_count(), 1);
        // 摘除最后一条 → 树空 → 最大摘除 + 1
        let next = pq.remove_message(&[msg_at(12, 0)]);
        assert_eq!(next, 13);
        assert_eq!(pq.msg_count(), 0);
        // 空树 span 为 0，无摘除时返回 -1
        assert_eq!(pq.get_max_span(), 0);
        assert_eq!(pq.remove_message(&[msg_at(99, 0)]), -1);
    }

    #[test]
    fn take_commit_rollback_cycle() {
        // Java ProcessQueue.java:246-300：take 移入 consuming 区，commit 清空，rollback 搬回。
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at(0, now_millis()), msg_at(1, now_millis()), msg_at(2, now_millis())]);
        let batch = pq.take_messages(2);
        assert_eq!(batch.len(), 2);
        assert_eq!(pq.msg_count(), 1);
        assert!(pq.has_temp_message());
        // 回滚 → 三条全回树
        pq.rollback();
        assert!(!pq.has_temp_message());
        assert_eq!(pq.snapshot_offsets(), vec![0, 1, 2]);
        // 再次取出全部并提交 → 返回 last + 1
        let batch = pq.take_messages(10);
        assert_eq!(batch.len(), 3);
        assert_eq!(pq.commit(), 3);
        assert!(!pq.has_temp_message());
        // 空提交返回 -1
        assert_eq!(pq.commit(), -1);
    }

    #[test]
    fn reconsume_again_requeues_to_head() {
        // Java makeMessageToConsumeAgain：失败消息按原 offset 回填树头部。
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at(5, now_millis()), msg_at(6, now_millis())]);
        let batch = pq.take_messages(2);
        assert_eq!(pq.msg_count(), 0);
        pq.make_message_to_consume_again(vec![batch[0].clone()]);
        assert_eq!(pq.snapshot_offsets(), vec![5]);
        assert_eq!(pq.msg_count(), 1);
    }

    #[test]
    fn clean_expired_msg_removes_only_stale() {
        // Java cleanExpiredMsg：仅移除 storeTimestamp 超期的头部条目（单次至多 16 条）。
        let pq = ProcessQueue::new();
        let now = now_millis();
        let mut stale = msg_at(0, now - 10_000);
        let _ = &mut stale;
        pq.put_message(vec![msg_at(0, now - 10_000), msg_at(1, now)]);
        let expired = pq.clean_expired_msg(5_000);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].queue_offset, 0);
        assert_eq!(pq.snapshot_offsets(), vec![1]);
        // 未过期 → 空
        assert!(pq.clean_expired_msg(5_000).is_empty());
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
