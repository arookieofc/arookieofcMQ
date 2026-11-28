#![forbid(unsafe_code)]

//! 标签消费 —— 对齐 `org.apache.rocketmq.example.filter.TagFilterConsumer`
//! （`rocketmq-all-4.9.2`，`TagFilterConsumer.java:30-49`）。
//!
//! Java 要点：`new DefaultMQPushConsumer("please_rename_unique_group_name")`
//! （:32）→ `subscribe("TagFilterTest", "TagA || TagC")`（:34）→
//! 注册 `MessageListenerConcurrently`（:36-44，打印 + `CONSUME_SUCCESS`）→
//! `start()`（:46）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - 常驻推送收敛为“订阅 + 过滤拉取一遍全队列”的单轮 `run`
//!   `MessageFilter::tag` 表达，与 Java broker 侧
//!   `ExpressionMessageFilter` 同形；`MessageListenerConcurrently`
//!   的打印收敛为返回值）；
//! - `TAG` 按 `||` 切分（`consumer.rs:3611-3620` `message_filter_for` 同形），
//!   本文件内联该切分（该函数非 `pub`）。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, PullStatus, ServiceState};
use crate::client::rebalance::ConsumeFromWhere;
use crate::common::message::MessageExt;
use crate::store::default_message_store::MessageFilter;

/// 订阅 `sub_expression` 并拉回 `topic` 全队列的过滤后消息
/// （Java `:34` 订阅 + `:41` 打印行收敛为返回值）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    group: &str,
    topic: &str,
    sub_expression: &str,
    max_nums: i32,
) -> Vec<MessageExt> {
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.subscribe(topic, sub_expression);
    consumer.update_topic_subscribe_info_when_subscription_changed(
        topic,
        crate::example::example_queues(broker, topic),
    );
    consumer.start();
    assert_eq!(consumer.service_state(), ServiceState::Running);
    let filter = tag_filter(sub_expression);
    let mut out = Vec::new();
    for queue_id in 0..broker.read_queue_num() as i32 {
        let mut offset = 0;
        loop {
            let pulled = broker.get_message_filtered(
                &consumer.consumer_group,
                topic,
                queue_id,
                offset,
                max_nums,
                filter.as_ref(),
            );
            if pulled.pull_status != PullStatus::Found || pulled.msg_found_list.is_empty() {
                break;
            }
            offset = pulled.next_begin_offset;
            out.extend(pulled.msg_found_list);
        }
    }
    consumer.shutdown();
    out
}

/// `TAG` 订阅切分（`None` = 全订阅；`consumer.rs:3608-3620` 口径内联）。
fn tag_filter(sub_expression: &str) -> Option<MessageFilter> {
    let trimmed = sub_expression.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return None;
    }
    let tags: Vec<&str> = trimmed
        .split("||")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if tags.is_empty() {
        return None;
    }
    Some(MessageFilter::tag(sub_expression, &tags))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::filter::tag_producer;

    #[test]
    fn tag_consumer_only_receives_subscribed_tags() {
        let (broker, dir) = crate::example::test_broker("filter-tag-consumer", 4);
        // TagA/B/C 各 2 条（轮转 6 次）。
        tag_producer::run(&broker, "TagFilterTest", 6).expect("发送应成功");
        // Java TagFilterConsumer.java:34 订阅。
        let msgs = run(
            &broker,
            "please_rename_unique_group_name",
            "TagFilterTest",
            "TagA || TagC",
            32,
        );
        assert_eq!(msgs.len(), 4, "只应拉回 TagA/TagC（各 2 条）");
        for m in &msgs {
            let tag = m.message.get_tags().expect("应有 tag");
            assert!(tag == "TagA" || tag == "TagC", "过滤外 tag: {}", tag);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
