#![forbid(unsafe_code)]

//! 命名空间推消费 —— 对齐
//! `org.apache.rocketmq.example.namespace.PushConsumerWithNamespace`
//! （`rocketmq-all-4.9.2`，`PushConsumerWithNamespace.java:24-36`）。
//!
//! Java 要点：`new DefaultMQPushConsumer("InstanceTest", "cidTest")`（:25）→
//! `setNamesrvAddr`（:26）→ `subscribe("topicTest", "*")`（:27）→
//! 注册监听器（:28-32，打印 topic/msgId/reconsumeTimes + 恒返
//! `RECONSUME_LATER`）→ `start()`（:35）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - 常驻推送收敛为单轮扫全队列 `run`（quickstart/broadcast 同惯例）；
//! - Rust push 监听器无状态返回（成功收敛；panic 视为 `RECONSUME_LATER`，
//!   见 `consumer.rs:467-469`），Java `:32` 的恒返 `RECONSUME_LATER`
//!   在本形态下表达为“收到即记录”，状态返回型语义见
//!   `operation::consumer::run` 的 `ConsumeConcurrentlyStatus` 决策。

use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, PullStatus, ServiceState};
use crate::client::rebalance::ConsumeFromWhere;

/// 订阅消费一遍 `topic` 全队列，返回监听器收到的 `topic:body` 记录
/// （Java `:30` 打印行收敛为返回值）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    group: &str,
    topic: &str,
    sub_expression: &str,
) -> Vec<String> {
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.subscribe(topic, sub_expression);
    consumer.update_topic_subscribe_info_when_subscription_changed(
        topic,
        crate::example::example_queues(broker, topic),
    );
    let collected: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let writer = Arc::clone(&collected);
    consumer.register_message_listener(Box::new(move |msgs| {
        let mut guard = writer.lock().unwrap();
        for m in msgs {
            guard.push(format!(
                "{}:{}",
                m.message.topic,
                String::from_utf8_lossy(&m.message.body)
            ));
        }
    }));
    consumer.start();
    assert_eq!(consumer.service_state(), ServiceState::Running);
    for queue_id in 0..broker.read_queue_num() as i32 {
        loop {
            let pulled = consumer.pull_and_consume(topic, queue_id, 32);
            if pulled.pull_status != PullStatus::Found || pulled.msg_found_list.is_empty() {
                break;
            }
        }
    }
    consumer.shutdown();
    // 监听器 Arc 仍由 consumer 持有（`shutdown` 不摘除）：此处克隆快照返回。
    collected.lock().unwrap().clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::namespace::producer;

    #[test]
    fn push_consumer_with_namespace_receives_all() {
        let (broker, dir) = crate::example::test_broker("namespace-push", 4);
        producer::run(&broker, "InstanceTest", "pidTest", "topicTest", "tagTest", 2)
            .expect("发送应成功");
        let mut records = run(&broker, "cidTest", "topicTest", "*");
        records.sort();
        assert_eq!(
            records,
            vec!["topicTest:Hello world", "topicTest:Hello world"]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
