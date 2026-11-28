#![forbid(unsafe_code)]

//! 顺序消息发送 —— 对齐 `org.apache.rocketmq.example.ordermessage.Producer`
//! （`rocketmq-all-4.9.2`，`Producer.java:33-59`）。
//!
//! Java 要点：100 次循环（:39），`orderId = i % 10`（:40），
//! `tags[i % tags.length]`（:41-43，`{"TagA".."TagE"}`），
//! `producer.send(msg, selector, orderId)`（:44-50），其中
//! `select` 取 `mqs.get(id % mqs.size())`（:46-49）；成功打印（:53），
//! `shutdown()`（:56）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - Java `arg` 为 `Object`（装箱 `Integer`）；本树 `MessageQueueSelector`
//!   取 `&str`（`producer.rs:2990-2999`），orderId 以十进制串传递，
//!   解析失败回落 `0`（演示内恒为合法数字）。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, MessageQueueSelector, SendError, SendResult};
use crate::client::rebalance::MessageQueue;
use crate::common::message::Message;

/// 订单号选择器 —— 对齐匿名 `MessageQueueSelector`（`Producer.java:44-50`）：
/// `mqs.get(id % mqs.size())`，同 orderId 恒落同一队列。
pub struct OrderIdSelector;

impl MessageQueueSelector for OrderIdSelector {
    fn select(&self, mqs: &[MessageQueue], _msg: &Message, arg: &str) -> Option<MessageQueue> {
        if mqs.is_empty() {
            return None;
        }
        let id: usize = arg.parse().unwrap_or(0);
        Some(mqs[id % mqs.len()].clone())
    }
}

/// 发送 `count` 条顺序消息（Java 默认 100 条 `:39`；`count` 显式入参）。
///
/// Java 默认（`Producer.java:39-43`）：`topic = "TopicTestjjj"`、
/// `tags = {"TagA","TagB","TagC","TagD","TagE"}`、`orderId = i % 10`、
/// keys = `"KEY{i}"`、body UTF-8 `"Hello RocketMQ {i}"`。
/// 返回每条的 `SendResult`（Java `:53` 逐条打印同形）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    tags: &[&str],
    count: usize,
) -> Result<Vec<SendResult>, SendError> {
    let producer = DefaultMQProducer::new("please_rename_unique_group_name", Arc::clone(broker));
    producer.start();
    let mut results = Vec::with_capacity(count);
    for i in 0..count {
        let order_id = i % 10;
        let mut msg = Message::new(
            topic,
            Some(tags[i % tags.len()]),
            Some(&format!("KEY{}", i)),
            format!("Hello RocketMQ {}", i).into_bytes(),
        );
        let result =
            producer.send_with_selector(&mut msg, &OrderIdSelector, &order_id.to_string())?;
        results.push(result);
    }
    producer.shutdown();
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    const TAGS: [&str; 5] = ["TagA", "TagB", "TagC", "TagD", "TagE"];

    #[test]
    fn same_order_id_same_queue() {
        let (broker, dir) = crate::example::test_broker("order-producer", 4);
        let results = run(&broker, "TopicTestjjj", &TAGS, 20).expect("顺序发送应成功");
        assert_eq!(results.len(), 20);
        // 同 orderId 恒落同一队列（id % 4），不同 orderId 按模散列。
        for (i, r) in results.iter().enumerate() {
            assert_eq!(
                r.message_queue_id,
                (i % 10) as i32 % broker.read_queue_num() as i32,
                "orderId 恒落位（Producer.java:46-49）"
            );
        }
        // 消息可达：跨队列拉回 20 条。
        let mut total = 0usize;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("TopicTestjjj", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                total += pulled.msg_found_list.len();
            }
        }
        assert_eq!(total, 20);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
