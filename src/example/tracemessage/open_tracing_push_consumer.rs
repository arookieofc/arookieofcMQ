#![forbid(unsafe_code)]

//! OpenTracing 推送消费 —— 对齐
//! `org.apache.rocketmq.example.tracemessage.OpenTracingPushConsumer`
//! （`rocketmq-all-4.9.2`，`OpenTracingPushConsumer.java:36-56`）。
//!
//! Java 要点：`initTracer()`（:37，同 producer 面 `:58-68`）→
//! `new DefaultMQPushConsumer("CID_JODIE_1")`（:39）→
//! `registerConsumeMessageHook(ConsumeMessageOpenTracingHookImpl(tracer))`
//! （:40）→ `subscribe("TopicTest", "*")`（:42）→ `FIRST`（:43）→
//! `setConsumeTimestamp("20181109221800")`（:45，脏时间戳照抄）→
//! 注册 `MessageListenerConcurrently`（:46-53，打印 + `CONSUME_SUCCESS`）→
//! `start()`（:54）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另 Jaeger 投影
//! 同 producer 面：`RecordingConsumeHook` 在 `ConsumeMessageHook` 上记串，
//! 经 `register_consume_message_hook` 装配（Java `:40` 同形）；常驻推送收敛为
//! 单轮 `pull_and_consume`（调用方驱动），自举先发一条以供分发。

use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, PullStatus, ServiceState};
use crate::client::hook::{ConsumeMessageContext, ConsumeMessageHook};
use crate::client::producer::DefaultMQProducer;
use crate::client::rebalance::ConsumeFromWhere;
use crate::common::message::Message;

/// 最小 span 投影（Jaeger 收敛：hook 名 + 组 + 条数/状态记串）。
#[derive(Debug, Clone)]
pub struct RecordingConsumeHook {
    spans: Arc<Mutex<Vec<String>>>,
}

impl RecordingConsumeHook {
    /// 共享 span 表。
    pub fn new(spans: Arc<Mutex<Vec<String>>>) -> Self {
        Self { spans }
    }
}

impl ConsumeMessageHook for RecordingConsumeHook {
    fn hook_name(&self) -> &str {
        "ConsumeMessageOpenTracingHookImpl"
    }

    fn consume_message_before(&self, ctx: &mut ConsumeMessageContext) {
        self.spans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(format!(
                "consume-before:{}:{}",
                ctx.consumer_group,
                ctx.msg_list.len()
            ));
    }

    fn consume_message_after(&self, ctx: &mut ConsumeMessageContext) {
        self.spans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(format!(
                "consume-after:{}:{}:{}",
                ctx.consumer_group,
                ctx.status.as_deref().unwrap_or(""),
                ctx.success
            ));
    }
}

/// 自举发送一条后单轮消费，返回记录的 spans（只断言非空，不断言耗时）。
pub fn run(broker: &Arc<InProcessBroker>, group: &str, topic: &str) -> Vec<String> {
    // 自举：先发一条待消费消息。
    let producer = DefaultMQProducer::new("ProducerGroupName", Arc::clone(broker));
    producer.start();
    let mut msg = Message::new(
        topic,
        Some("TagA"),
        Some("OrderID188"),
        b"Hello world".to_vec(),
    );
    let _ = producer.send(&mut msg);
    producer.shutdown();
    // Java `:37 initTracer` 收敛为空投影。
    let spans: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    // Java `:40` hook 注册。
    consumer.register_consume_message_hook(Arc::new(RecordingConsumeHook::new(Arc::clone(
        &spans,
    ))));
    consumer.subscribe(topic, "*");
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    // Java `:45` 脏时间戳照抄（仅 TIMESTAMP 模式生效）。
    consumer.set_consume_timestamp("20181109221800");
    consumer.update_topic_subscribe_info_when_subscription_changed(
        topic,
        crate::example::example_queues(broker, topic),
    );
    consumer.register_message_listener(Box::new(|_| {}));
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
    spans.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_tracing_push_consumer_records_spans() {
        let (broker, dir) = crate::example::test_broker("open-tracing-push", 4);
        let spans = run(&broker, "CID_JODIE_1", "TopicTest");
        // 只断言 span 非空（before + after），不断言耗时。
        assert!(spans.iter().any(|s| s.starts_with("consume-before:")));
        assert!(spans.iter().any(|s| s.starts_with("consume-after:")));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
