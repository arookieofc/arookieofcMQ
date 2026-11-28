#![forbid(unsafe_code)]

//! push 消费 —— 对齐 `org.apache.rocketmq.example.simple.PushConsumer`
//! （`rocketmq-all-4.9.2`，`PushConsumer.java:30-46`）。
//!
//! Java 要点：`new DefaultMQPushConsumer("CID_JODIE_1")`（:31）→
//! `subscribe("TopicTest", "*")`（:32）→ `setConsumeFromWhere(FIRST)`（:33）→
//! `setConsumeTimestamp("20181109221800")`（:35，上邻注释 :34 写明 wrong time
//! format 仅 TIMESTAMP 模式消费时生效）→ 注册 `MessageListenerConcurrently`
//! （:36-43，打印 + `CONSUME_SUCCESS`）→ `start()`（:44）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - Java 消费是常驻回调（:44 start 后进程驻留）；演示收敛为“拉取-回调-返回”
//!   单轮 `run`（经 `pull_and_consume`，`consumer.rs:476`），
//!   由调用方决定是否循环（与 `quickstart::consumer` 同例）。

use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, PullStatus, ServiceState};
use crate::client::rebalance::ConsumeFromWhere;

/// 订阅消费一遍 `topic` 全队列，返回监听器收到的消息体
/// （Java `:41` 打印行收敛为返回值）。
pub fn run(broker: &Arc<InProcessBroker>, group: &str, topic: &str) -> Vec<String> {
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    consumer.subscribe(topic, "*");
    // Java :35 / :37（timestamp 仅 TIMESTAMP 模式生效，此处照录字面量）。
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.set_consume_timestamp("20181109221800");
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
    collected.lock().unwrap().clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::simple::producer::{self as simple_producer};

    #[test]
    fn push_consumer_receives_all() {
        let (broker, dir) = crate::example::test_broker("simple-push-consumer", 4);
        simple_producer::run(&broker, "TopicTest", "TagA", "OrderID188", 3).expect("发送应成功");
        let mut bodies = run(&broker, "CID_JODIE_1", "TopicTest");
        bodies.sort();
        assert_eq!(bodies, vec!["Hello world", "Hello world", "Hello world"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
