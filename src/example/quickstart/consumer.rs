#![forbid(unsafe_code)]

//! 入门消费 —— 对齐 `org.apache.rocketmq.example.quickstart.Consumer`
//! （`rocketmq-all-4.9.2`，`Consumer.java:33-81`）。
//!
//! Java 要点：`new DefaultMQPushConsumer("please_rename_unique_group_name_4")`
//! （:38）→ `setConsumeFromWhere(FIRST)`（:55）→
//! `subscribe("TopicTest", "*")`（:60）→ 注册 `MessageListenerConcurrently`
//! （:65-72，打印 + `CONSUME_SUCCESS`）→ `start()`（:78）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - Java 消费是常驻回调（:78 后进程不退出）；演示收敛为“拉取-回调-返回”
//!   单轮 `run`（经 `pull_and_consume`，`consumer.rs:476`），
//!   由调用方决定是否循环。

use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, PullStatus, ServiceState};
use crate::client::rebalance::ConsumeFromWhere;

/// 订阅消费一遍 `topic` 全队列，返回监听器收到的消息体
/// （Java `:70` 打印行收敛为返回值）。
pub fn run(broker: &Arc<InProcessBroker>, group: &str, topic: &str) -> Vec<String> {
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.subscribe(topic, "*");
    consumer.update_topic_subscribe_info_when_subscription_changed(
        topic,
        crate::example::example_queues(broker, topic),
    );
    let collected: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let writer = Arc::clone(&collected);
    consumer.register_message_listener(Box::new(move |msgs| {
        let mut guard = writer.lock().unwrap();
        for m in msgs {
            guard.push(String::from_utf8_lossy(&m.message.body).into_owned());
        }
    }));
    consumer.start();
    assert_eq!(consumer.service_state(), ServiceState::Running);
    // 单轮扫全队列并回调（Java 常驻推送的调用方驱动收敛）。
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
    use crate::example::quickstart::producer::{self as quick_producer};

    #[test]
    fn quickstart_consume_receives_all() {
        let (broker, dir) = crate::example::test_broker("quickstart-consumer", 4);
        quick_producer::run(&broker, "TopicTest", "TagA", 3).expect("发送应成功");
        let mut bodies = run(&broker, "please_rename_unique_group_name_4", "TopicTest");
        bodies.sort();
        assert_eq!(
            bodies,
            vec!["Hello RocketMQ 0", "Hello RocketMQ 1", "Hello RocketMQ 2"]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
