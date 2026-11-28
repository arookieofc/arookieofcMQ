#![forbid(unsafe_code)]

//! 轨迹推送消费 —— 对齐
//! `org.apache.rocketmq.example.tracemessage.TracePushConsumer`
//! （`rocketmq-all-4.9.2`，`TracePushConsumer.java:30-47`）。
//!
//! Java 要点：`new DefaultMQPushConsumer("CID_JODIE_1", true)`（:32，
//! `enableMsgTrace=true`）→ `subscribe("TopicTest", "*")`（:33）→
//! `setConsumeFromWhere(FIRST)`（:34）→
//! `setConsumeTimestamp("20181109221800")`（:36，注释写明 wrong format 仅
//! TIMESTAMP 模式生效，照抄）→ 注册 `MessageListenerConcurrently`
//! （:37-44，打印 + `CONSUME_SUCCESS`）→ `start()`（:45）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另
//! `new(group, true)` 收敛为 `new(group, broker)` + `enable_msg_trace(None)`
//! （`consumer.rs:424`）；常驻推送收敛为单轮 `run`（经 `pull_and_consume`，
//! `consumer.rs:476`），由调用方决定是否循环。

use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, PullStatus, ServiceState};
use crate::client::rebalance::ConsumeFromWhere;

/// 订阅消费一遍 `topic` 全队列，返回监听器收到的消息体
/// （Java `:42` 打印行收敛为返回值）。
pub fn run(broker: &Arc<InProcessBroker>, group: &str, topic: &str) -> Vec<String> {
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    // Java `:32`（`enableMsgTrace=true`）。
    consumer.enable_msg_trace(None);
    consumer.subscribe(topic, "*");
    // Java `:34/:36`（timestamp 仅 TIMESTAMP 模式生效，此处照录字面量）。
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.set_consume_timestamp("20181109221800");
    consumer.update_topic_subscribe_info_when_subscription_changed(
        topic,
        crate::example::example_queues(broker, topic),
    );
    let collected: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let writer = Arc::clone(&collected);
    consumer.register_message_listener(Box::new(move |msgs| {
        let mut guard = writer.lock().unwrap_or_else(|e| e.into_inner());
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
    collected.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::producer::DefaultMQProducer;
    use crate::common::message::Message;

    #[test]
    fn trace_push_consumer_receives_all() {
        let (broker, dir) = crate::example::test_broker("trace-push-consumer", 4);
        let producer = DefaultMQProducer::new("ProducerGroupName", Arc::clone(&broker));
        producer.start();
        for _ in 0..2 {
            let mut msg = Message::new(
                "TopicTest",
                Some("TagA"),
                Some("OrderID188"),
                b"Hello world".to_vec(),
            );
            producer.send(&mut msg).expect("发送应成功");
        }
        producer.shutdown();
        let mut bodies = run(&broker, "CID_JODIE_1", "TopicTest");
        bodies.sort();
        // 只断言可达/可拉回，不断言耗时。
        assert_eq!(bodies, vec!["Hello world", "Hello world"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
