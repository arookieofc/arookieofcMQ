#![forbid(unsafe_code)]

//! OpenTracing 发送 —— 对齐
//! `org.apache.rocketmq.example.tracemessage.OpenTracingProducer`
//! （`rocketmq-all-4.9.2`，`OpenTracingProducer.java:32-53`）。
//!
//! Java 要点：`initTracer()`（:34，经 `ConstSampler(1)/reporter(logSpans)` +
//! `Configuration("rocketmq") + GlobalTracer.registerIfAbsent` `:55-65`）→
//! `new DefaultMQProducer("ProducerGroupName")`（:36）→
//! `registerSendMessageHook(SendMessageOpenTracingHookImpl(tracer))`（:37）→
//! `start()`（:38）→ 单发 `Message("TopicTest","TagA","OrderID188")`（:41-43）→
//! `send`（:45）→ 异常栈（:48-50）→ `shutdown()`（:52）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另
//! Jaeger/`GlobalTracer`/`ConstSampler`/reporter 外部依赖不移植，收敛为
//! in-tree 最小投影：`RecordingSendHook` 在 `SendMessageHook` 上按
//! `span_name + context` 记 `Vec<String>`（`hook.rs:232`），经
//! `register_send_message_hook` 装配（Java `:37` 同形）。

use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::hook::{SendMessageContext, SendMessageHook};
use crate::client::producer::DefaultMQProducer;
use crate::common::message::Message;

/// 最小 span 投影（Jaeger `Configuration/ConstSampler/reporter/GlobalTracer`
/// 收敛：span 名 + 上下文记串，不建外部 tracer）。
#[derive(Debug, Clone)]
pub struct RecordingSendHook {
    spans: Arc<Mutex<Vec<String>>>,
}

impl RecordingSendHook {
    /// 共享 span 表（调用方持有同表以断言）。
    pub fn new(spans: Arc<Mutex<Vec<String>>>) -> Self {
        Self { spans }
    }
}

impl SendMessageHook for RecordingSendHook {
    fn hook_name(&self) -> &str {
        "SendMessageOpenTracingHookImpl"
    }

    fn send_message_before(&self, ctx: &mut SendMessageContext) {
        self.spans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(format!("send-before:{}:{}", ctx.producer_group, ctx.message.topic));
    }

    fn send_message_after(&self, ctx: &mut SendMessageContext) {
        let ok = ctx.send_result.is_some();
        self.spans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(format!(
                "send-after:{}:{}:{}",
                ctx.producer_group, ctx.message.topic, ok
            ));
    }
}

/// 单发 `TopicTest/TagA/OrderID188`（Java `:41-45`），返回记录的 spans
/// （before + after；只断言非空，不断言耗时）。
pub fn run(broker: &Arc<InProcessBroker>, topic: &str, group: &str) -> Vec<String> {
    // Java `:55-65 initTracer` 收敛为空投影（span 表即 tracer）。
    let spans: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let producer = DefaultMQProducer::new(group, Arc::clone(broker));
    // Java `:37` hook 注册。
    producer.register_send_message_hook(Arc::new(RecordingSendHook::new(Arc::clone(&spans))));
    producer.start();
    let mut msg = Message::new(
        topic,
        Some("TagA"),
        Some("OrderID188"),
        b"Hello world".to_vec(),
    );
    let _ = producer.send(&mut msg);
    producer.shutdown();
    spans.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_tracing_producer_records_spans() {
        let (broker, dir) = crate::example::test_broker("open-tracing-producer", 4);
        let spans = run(&broker, "TopicTest", "ProducerGroupName");
        // 只断言 span 非空（before + after），不断言耗时。
        assert!(spans.iter().any(|s| s.starts_with("send-before:")));
        assert!(spans.iter().any(|s| s.starts_with("send-after:")));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
