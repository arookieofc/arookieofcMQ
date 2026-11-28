#![forbid(unsafe_code)]

//! SQL 消费 —— 对齐 `org.apache.rocketmq.example.filter.SqlFilterConsumer`
//! （`rocketmq-all-4.9.2`，`SqlFilterConsumer.java:30-51`）。
//!
//! Java 要点：`new DefaultMQPushConsumer("please_rename_unique_group_name")`
//! （:32）→ `subscribe("SqlFilterTest", MessageSelector.bySql(...))`
//! （:35-37；`enablePropertyFilter=true` 前提见 :34 注释）→
//! 注册 `MessageListenerConcurrently`（:39-47）→ `start()`（:49）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `MessageSelector.bySql` 构造保留（`expression_type == "SQL92"` 断言），
//!   订阅经 `subscribe_with_type(topic, sql, "SQL92")`（`consumer.rs:1620`）表达；
//! - 常驻推送收敛为单轮过滤拉取（与 `tag_consumer::run` 同形）；
//! - SQL92 服务端求值占位全过（`MessageFilter::sql92`），测试只断言可达/可拉回，
//!   不断言行级过滤（见 `example/mod.rs` 增补注记）。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, MessageSelector, PullStatus, ServiceState};
use crate::client::rebalance::ConsumeFromWhere;
use crate::common::message::MessageExt;
use crate::store::default_message_store::MessageFilter;

/// SQL92 订阅拉回 `topic` 全队列消息
/// （Java `:35-37` 订阅 + `:44` 打印行收敛为返回值）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    group: &str,
    topic: &str,
    sql: &str,
    max_nums: i32,
) -> Vec<MessageExt> {
    // Java SqlFilterConsumer.java:35-37 的选择器构造（parity，不断言之外另建过滤器）。
    let selector = MessageSelector::by_sql(sql);
    assert_eq!(selector.expression_type(), "SQL92");
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.subscribe_with_type(topic, selector.expression(), "SQL92");
    consumer.update_topic_subscribe_info_when_subscription_changed(
        topic,
        crate::example::example_queues(broker, topic),
    );
    consumer.start();
    assert_eq!(consumer.service_state(), ServiceState::Running);
    let filter = MessageFilter::sql92(sql);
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
                Some(&filter),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::filter::sql_producer;

    #[test]
    fn sql_consumer_receives_tagged_messages_with_property() {
        let (broker, dir) = crate::example::test_broker("filter-sql-consumer", 4);
        sql_producer::run(&broker, "SqlFilterTest", 4).expect("发送应成功");
        // Java SqlFilterConsumer.java:36-37 原串（SQL92 占位全过，只断言可达）。
        let msgs = run(
            &broker,
            "please_rename_unique_group_name",
            "SqlFilterTest",
            "(TAGS is not null and TAGS in ('TagA', 'TagB'))and (a is not null and a between 0 and 3)",
            32,
        );
        assert_eq!(msgs.len(), 4);
        let mut attrs: Vec<String> = msgs
            .iter()
            .map(|m| m.message.get_property("a").expect("应有 a").clone())
            .collect();
        attrs.sort();
        assert_eq!(attrs, vec!["0", "1", "2", "3"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
