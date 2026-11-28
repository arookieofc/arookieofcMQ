#![forbid(unsafe_code)]

//! 消费位点缓存 —— 对齐 `org.apache.rocketmq.example.simple.CachedQueue`
//! （`rocketmq-all-4.9.2`，`CachedQueue.java:23-30`）。
//!
//! Java 要点：`TreeMap<Long, MessageExt> msgCachedTable`（:24）+
//! `getMsgCachedTable()`（:26-28）—— `RandomAsyncCommit` 的按队列挂表底座
//! （本组 `simple_random_async_commit` 复用本类型）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `TreeMap` → `BTreeMap<i64, MessageExt>`（有序整数键同构，`firstKey`
//!   经 `iter().next()` 投影）。

use std::collections::BTreeMap;

use crate::broker::in_process::InProcessBroker;
use crate::common::message::MessageExt;

/// Java `CachedQueue`（`CachedQueue.java:23`）。
#[derive(Debug, Default)]
pub struct CachedQueue {
    msg_cached_table: BTreeMap<i64, MessageExt>,
}

impl CachedQueue {
    /// 空缓存（Java 隐式构造同形）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java `getMsgCachedTable()`（`CachedQueue.java:26-28`）。
    pub fn get_msg_cached_table(&self) -> &BTreeMap<i64, MessageExt> {
        &self.msg_cached_table
    }

    /// 按 `queueOffset` 挂一条（`RandomAsyncCommit.putMessages :29-39` 的落点）。
    pub fn put(&mut self, queue_offset: i64, msg: MessageExt) {
        self.msg_cached_table.insert(queue_offset, msg);
    }

    /// 摘除已提交位点（`RandomAsyncCommit.removeMessage :40-46` 的落点）。
    pub fn remove(&mut self, queue_offset: i64) -> Option<MessageExt> {
        self.msg_cached_table.remove(&queue_offset)
    }

    /// 最小缓存位点（`RandomAsyncCommit.commitableOffset :47-54` 的
    /// `firstKey()`；空表 `None`，Java `-1` 由调用方收敛）。
    pub fn first_key(&self) -> Option<i64> {
        self.msg_cached_table.keys().next().copied()
    }

    /// 缓存条数。
    pub fn len(&self) -> usize {
        self.msg_cached_table.len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.msg_cached_table.is_empty()
    }
}

/// 拉取 `topic/queue_id` 全量消息并按键 `queue_offset` 装入 `CachedQueue`，
/// 返回 `(缓存, 消息体)`（装配演示；`RandomAsyncCommit` 的调用方形态）。
pub fn run(
    broker: &std::sync::Arc<InProcessBroker>,
    topic: &str,
    queue_id: i32,
    max_nums: i32,
) -> (CachedQueue, Vec<String>) {
    let mut cached = CachedQueue::new();
    let mut bodies = Vec::new();
    let mut offset = 0i64;
    loop {
        let pulled = broker.get_message(topic, queue_id, offset, max_nums);
        if pulled.msg_found_list.is_empty() {
            break;
        }
        for m in &pulled.msg_found_list {
            cached.put(m.queue_offset, m.clone());
            bodies.push(String::from_utf8_lossy(&m.message.body).into_owned());
        }
        offset = pulled.next_begin_offset;
    }
    (cached, bodies)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_queue_round_trip() {
        let (broker, dir) = crate::example::test_broker("simple-cached", 4);
        for i in 0..3 {
            let mut msg = crate::common::message::Message::new(
                "TopicTest",
                None,
                None,
                format!("cached-{}", i).into_bytes(),
            );
            broker.put_message(&mut msg, 0).unwrap();
        }
        let (cached, bodies) = run(&broker, "TopicTest", 0, 32);
        assert_eq!(cached.len(), 3);
        // Java firstKey() 口径：最小位点为 0（`RandomAsyncCommit.java:51`）。
        assert_eq!(cached.first_key(), Some(0));
        assert_eq!(cached.get_msg_cached_table().len(), 3);
        assert_eq!(bodies, vec!["cached-0", "cached-1", "cached-2"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
