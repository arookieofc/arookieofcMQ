#![forbid(unsafe_code)]

//! 事务发送 —— 对齐 `org.apache.rocketmq.example.transaction.TransactionProducer`
//! （`rocketmq-all-4.9.2`，`TransactionProducer.java:34-70`）。
//!
//! Java 要点：`TransactionListenerImpl`（:35）→ `new TransactionMQProducer(group)`
//! （:36）→ 线程池 `2/5/100s/2000`（:37-44，`checkThreadPool` 定制；
//! `initTransactionEnv` 缺省 `1/1/60s/2000` 见 `transaction.rs:137-142`）→
//! `setExecutorService/setTransactionListener`（:46-47）→ `start()`（:48）→
//! 10 次 `sendMessageInTransaction(msg, null)`（:52-62，tag 轮转 `:50`，
//! `KEY{i}`/body `:55-56`）→ 10ms pacing（:60）→ 100000×1s 保活（:64-67，日文
//! 志原文照录）→ `shutdown()`（:69）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `TransactionMQProducer` 在本树是回查面类型（`transaction.rs:167-175`，
//!   无发送入口）；发送走 `DefaultMQProducer::send_message_in_transaction`
//!   （`producer.rs:2612`），listener 直传（Java `:1286-1289` executer 优先、
//!   新版 listener 兜底同形，此处 executer 传 `None`）。
//! - 线程池定制（:37-44）无 std 线程池可装：本树回查池是调用方驱动的
//!   `CallerRunsThreadPool`（`transaction.rs:155`），此处不建池。
//! - `Thread.sleep(10)` pacing 与 100000×1s 保活不移植：演示层不隐式休眠，
//!   `count` 形参保留发送循环形状（Java `:52`），测试只传最小轮数。
//! - `endTransaction` 发射口：默认 `TcpEndTransactionSender` 需 remoting 通道；
//!   此处装 `DiscardEndTransactionSender`（UNKNOW 半消息 pending 等回查，
//!   见 `example/mod.rs`），`send_message_in_transaction` 的 warn 口径不变。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::mq_client_api::EndTransactionSender;
use crate::client::producer::{DefaultMQProducer, SendError};
use crate::client::transaction::TransactionSendResult;
use crate::common::message::Message;
use crate::store::transaction::EndTransactionRequestHeader;

use super::transaction_listener_impl::TransactionListenerImpl;

/// 37 发射口的演示 stand-in：直接丢弃（UNKNOW 半消息本就 pending 等回查）。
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

/// 发送 `count` 条事务半消息（Java `:52-62` 循环形状），返回逐条结果。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    group: &str,
    count: usize,
) -> Result<Vec<TransactionSendResult>, SendError> {
    let producer = DefaultMQProducer::new(group, Arc::clone(broker));
    producer.set_end_transaction_sender(Arc::new(DiscardEndTransactionSender));
    let listener = TransactionListenerImpl::new();
    producer.start();
    // Java `:50` tag 轮转。
    let tags = ["TagA", "TagB", "TagC", "TagD", "TagE"];
    let mut results = Vec::with_capacity(count);
    for i in 0..count {
        // Java `:54-56`（`KEY{i}` / `"Hello RocketMQ {i}"`）。
        let mut msg = Message::new(
            topic,
            Some(tags[i % tags.len()]),
            Some(&format!("KEY{}", i)),
            format!("Hello RocketMQ {}", i).into_bytes(),
        );
        // Java `:57`（`sendMessageInTransaction(msg, null)`：executer 空、arg 空）。
        results.push(producer.send_message_in_transaction(&mut msg, None, Some(&listener), None)?);
    }
    producer.shutdown();
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;
    use crate::client::transaction::LocalTransactionState;

    /// 真仓跑通：3 条半消息全部 `SEND_OK + UNKNOW`（Java listener 一律 UNKNOW，
    /// `:39`），半消息对业务 topic 不可见（PREPARED 分发跳过），只断言可达性。
    #[test]
    fn transaction_halves_stay_invisible_until_commit() {
        let (broker, dir) = crate::example::test_broker("tx-producer", 4);
        let results =
            run(&broker, "TopicTest1234", "please_rename_unique_group_name", 3)
                .expect("事务发送应成功");
        assert_eq!(results.len(), 3);
        for r in &results {
            assert_eq!(r.send_status, crate::client::producer::SendStatus::SendOk);
            // Java `TransactionListenerImpl.java:39` 一律 UNKNOW。
            assert_eq!(r.local_transaction_state, LocalTransactionState::Unknow);
            assert!(r.transaction_id.is_some());
            assert_eq!(r.remark, None);
        }
        // 半消息 pending：业务 topic 全队列无可见消息。
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("TopicTest1234", queue_id, 0, 32);
            assert_ne!(
                pulled.pull_status,
                PullStatus::Found,
                "半消息提交前业务队列应不可见"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
