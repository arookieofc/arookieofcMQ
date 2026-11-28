#![forbid(unsafe_code)]

//! 随机异步提交位点表 —— 对齐 `org.apache.rocketmq.example.simple.RandomAsyncCommit`
//! （`rocketmq-all-4.9.2`，`RandomAsyncCommit.java:25-55`）。
//!
//! Java 要点：`ConcurrentHashMap<MessageQueue, CachedQueue> mqCachedTable`
//! （:26-27）+ `putMessages`（:29-39）+ `removeMessage`（:40-46）+
//! `commitableOffset`（:47-54，缺席/空表返回 `-1`）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `ConcurrentHashMap` → `BTreeMap`：`MessageQueue` 只具 `Ord`
//!   （`rebalance.rs:27`，无 `Hash`），单线程演示无并发，`BTreeMap` 同序；
//! - `commitableOffset` 缺席返回 `-1`（Java :53），`firstKey` 空表不抛
//!   （Java 空表调 `firstKey` 抛 `NoSuchElementException`，此处守卫前置）。

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::rebalance::MessageQueue;
use crate::common::message::MessageExt;

use super::simple_cached_queue::CachedQueue;

/// Java `RandomAsyncCommit`（`RandomAsyncCommit.java:25`）。
#[derive(Debug, Default)]
pub struct RandomAsyncCommit {
    mq_cached_table: BTreeMap<MessageQueue, CachedQueue>,
}

impl RandomAsyncCommit {
    /// 空位点表（Java 隐式构造同形）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java `putMessages(mq, msgs)`（`RandomAsyncCommit.java:29-39`）：
    /// 缺席建 `CachedQueue` 后逐条按 `queueOffset` 挂表。
    pub fn put_messages(&mut self, mq: &MessageQueue, msgs: &[MessageExt]) {
        let cached = self
            .mq_cached_table
            .entry(mq.clone())
            .or_insert_with(CachedQueue::new);
        for msg in msgs {
            cached.put(msg.queue_offset, msg.clone());
        }
    }

    /// Java `removeMessage(mq, offset)`（`RandomAsyncCommit.java:40-46`）：
    /// 缺席队列空操作。
    pub fn remove_message(&mut self, mq: &MessageQueue, queue_offset: i64) {
        if let Some(cached) = self.mq_cached_table.get_mut(mq) {
            cached.remove(queue_offset);
        }
    }

    /// Java `commitableOffset(mq)`（`RandomAsyncCommit.java:47-54`）：
    /// 缺席队列返回 `-1`。
    pub fn commitable_offset(&self, mq: &MessageQueue) -> i64 {
        self.mq_cached_table
            .get(mq)
            .and_then(|cached| cached.first_key())
            .unwrap_or(-1)
    }

    /// 已挂载队列表（观测口；Java 无，测试用）。
    pub fn queue_count(&self) -> usize {
        self.mq_cached_table.len()
    }
}

/// 演示：向 `topic/queue 0` 写 3 条 → 拉回挂表 → 摘除 `offset 0`，
/// 返回 `(摘除前可提交位点, 摘除后可提交位点)`。
pub fn run(broker: &Arc<InProcessBroker>, topic: &str) -> (i64, i64) {
    for i in 0..3 {
        let mut msg = crate::common::message::Message::new(
            topic,
            None,
            None,
            format!("async-{}", i).into_bytes(),
        );
        broker.put_message(&mut msg, 0).unwrap();
    }
    let mq = MessageQueue {
        topic: topic.to_string(),
        broker_name: "broker-a".to_string(),
        queue_id: 0,
    };
    let pulled = broker.get_message(topic, 0, 0, 32);
    let mut table = RandomAsyncCommit::new();
    // 缺席队列按 Java :52-53 返回 -1。
    assert_eq!(table.commitable_offset(&mq), -1);
    table.put_messages(&mq, &pulled.msg_found_list);
    let before = table.commitable_offset(&mq);
    table.remove_message(&mq, 0);
    let after = table.commitable_offset(&mq);
    (before, after)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn random_async_commit_offsets_advance() {
        let (broker, dir) = crate::example::test_broker("simple-async-commit", 4);
        let (before, after) = run(&broker, "TopicTest");
        assert_eq!(before, 0, "挂表后最小位点为 0（Java :51 firstKey）");
        assert_eq!(after, 1, "摘除 offset 0 后可提交位点前移到 1");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
