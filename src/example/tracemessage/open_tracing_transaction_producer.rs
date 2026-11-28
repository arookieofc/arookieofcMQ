#![forbid(unsafe_code)]

//! OpenTracing 事务发送 —— 对齐
//! `org.apache.rocketmq.example.tracemessage.OpenTracingTransactionProducer`
//! （`rocketmq-all-4.9.2`，`OpenTracingTransactionProducer.java:38-71`）。
//!
//! Java 要点：`initTracer()`（:39，同组 `:73-83`）→
//! `new TransactionMQProducer("please_rename_unique_group_name")`（:41）→
//! `registerSendMessageHook`（:42）+ `registerEndTransactionHook`（:43）→
//! `setTransactionListener` 恒 `COMMIT_MESSAGE`（:45-54，双方法）→
//! `start()`（:55）→ 单发 `Message("TopicTest","Tag","KEY","Hello RocketMQ")`
//! 经 `sendMessageInTransaction(msg, null)`（:58-61）→ 异常栈（:62-64）→
//! `100000×1s` 保活（:66-69）→ `shutdown()`（:70）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `TransactionMQProducer` 在本树是回查面类型（`transaction.rs:167-175`），
//!   发送走 `DefaultMQProducer::send_message_in_transaction`（`producer.rs:2612`），
//!   listener 传参（Java `:1286-1289` executer 优先、新版兜底同形，此处 executer
//!   传 `None`）；
//! - 保活循环（:66-69）删除：`run` 单发即返，由调用方决定是否循环；
//! - Jaeger 投影同组：双 hook 记串；`endTransaction` 发射口装进程内丢弃 sender
//!   （UNKNOW 半消息 pending 等回查，`example/mod.rs` 事务注记同形）。

use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::hook::{
    EndTransactionContext, EndTransactionHook, SendMessageContext, SendMessageHook,
};
use crate::client::mq_client_api::EndTransactionSender;
use crate::client::producer::DefaultMQProducer;
use crate::client::transaction::TransactionListener;
use crate::common::message::{Message, MessageExt};
use crate::store::transaction::EndTransactionRequestHeader;

/// 发送面 span 投影（`SendMessageOpenTracingHookImpl` 最小形状）。
#[derive(Debug, Clone)]
pub struct RecordingSendHook {
    spans: Arc<Mutex<Vec<String>>>,
}

impl RecordingSendHook {
    /// 共享 span 表。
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
        self.spans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(format!(
                "send-after:{}:{}",
                ctx.producer_group, ctx.message.topic
            ));
    }
}

/// 结束事务 span 投影（`EndTransactionOpenTracingHookImpl` 最小形状）。
#[derive(Debug, Clone)]
pub struct RecordingEndHook {
    spans: Arc<Mutex<Vec<String>>>,
}

impl RecordingEndHook {
    /// 共享 span 表。
    pub fn new(spans: Arc<Mutex<Vec<String>>>) -> Self {
        Self { spans }
    }
}

impl EndTransactionHook for RecordingEndHook {
    fn hook_name(&self) -> &str {
        "EndTransactionOpenTracingHookImpl"
    }

    fn end_transaction(&self, ctx: &EndTransactionContext) {
        self.spans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(format!(
                "end-tx:{}:{:?}:{}",
                ctx.producer_group, ctx.transaction_state, ctx.from_transaction_check
            ));
    }
}

/// 恒提交监听器（Java `:48/:53` 双 `COMMIT_MESSAGE` 同形）。
#[derive(Debug, Clone, Copy, Default)]
pub struct CommitListener;

impl TransactionListener for CommitListener {
    fn execute_local_transaction(
        &self,
        _msg: &Message,
        _arg: Option<&str>,
    ) -> crate::client::transaction::LocalTransactionState {
        crate::client::transaction::LocalTransactionState::CommitMessage
    }

    fn check_local_transaction(
        &self,
        _msg: &MessageExt,
    ) -> crate::client::transaction::LocalTransactionState {
        crate::client::transaction::LocalTransactionState::CommitMessage
    }
}

/// 进程内丢弃发射口（`TransactionProducer` 演示同形；COMMIT 路径无回查等待）。
struct DiscardEndTransactionSender;

impl EndTransactionSender for DiscardEndTransactionSender {
    fn end_transaction_oneway(
        &self,
        _broker_addr: &str,
        _header: &EndTransactionRequestHeader,
        _remark: Option<&str>,
    ) -> Result<(), String> {
        Ok(())
    }
}

/// 单发事务消息（Java `:58-61` 形状），返回双 hook 记录的 spans
/// （只断言非空，不断言耗时）。
pub fn run(broker: &Arc<InProcessBroker>, topic: &str, group: &str) -> Vec<String> {
    // Java `:73-83 initTracer` 收敛为空投影。
    let spans: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let producer = DefaultMQProducer::new(group, Arc::clone(broker));
    // Java `:42-43` 双 hook 注册。
    producer.register_send_message_hook(Arc::new(RecordingSendHook::new(Arc::clone(&spans))));
    producer.register_end_transaction_hook(Arc::new(RecordingEndHook::new(Arc::clone(&spans))));
    producer.set_end_transaction_sender(Arc::new(DiscardEndTransactionSender));
    producer.start();
    // Java `:58-61`（`Tag/KEY/Hello RocketMQ` 字面量照录）。
    let mut msg = Message::new(
        topic,
        Some("Tag"),
        Some("KEY"),
        b"Hello RocketMQ".to_vec(),
    );
    let listener = CommitListener;
    let _ = producer.send_message_in_transaction(&mut msg, None, Some(&listener), None);
    producer.shutdown();
    spans.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_tracing_transaction_records_both_hooks() {
        let (broker, dir) = crate::example::test_broker("open-tracing-tx", 4);
        let spans = run(&broker, "TopicTest", "please_rename_unique_group_name");
        // 只断言双 hook 均有记录，不断言耗时。
        assert!(spans.iter().any(|s| s.starts_with("send-before:")));
        assert!(spans.iter().any(|s| s.starts_with("end-tx:")));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
