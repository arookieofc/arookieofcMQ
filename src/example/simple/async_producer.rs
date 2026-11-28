#![forbid(unsafe_code)]

//! 异步发送 —— 对齐 `org.apache.rocketmq.example.simple.AsyncProducer`
//! （`rocketmq-all-4.9.2`，`AsyncProducer.java:30-64`）。
//!
//! Java 要点：`new DefaultMQProducer("Jodie_Daily_test")`（:36）→ `start()`
//! （:37）→ `setRetryTimesWhenSendAsyncFailed(0)`（:38）→ 100 条循环（:40）
//! 构造 `Message("Jodie_topic_1023", "TagA", "OrderID188", "Hello world")`
//! （:44-47）→ `send(msg, SendCallback)`（:48-59：`onSuccess` 计数+打印 msgId
//! （:49-52），`onException` 计数+记错（:54-58））→
//! `countDownLatch.await(5, SECONDS)`（:62）→ `shutdown()`（:63）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `CountDownLatch`（:33/62）是调用方等待手段：`run` 只负责发出（Java
//!   `:38` 零重试 + `:62` 5s 等待收敛为调用方按回调计数等待，见单测），
//!   返回发出条数；回调透传调用方（`SendCallback`，`mq_client_api.rs:1449`）。
//! - `shutdown` 在发出后即调（Java `:63` 在 latch 之后；`shutdown` 只停扫描
//!   线程，在途异步线程持有快照继续回调，不丢数）。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::mq_client_api::SendCallback;
use crate::client::producer::{DefaultMQProducer, SendError};
use crate::common::message::Message;

/// 发出 `count` 条异步发送（Java 默认 100 条 `:40`；循环形状保留，
/// 测试只传最小轮数），返回发出条数。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    tag: &str,
    key: &str,
    group: &str,
    count: usize,
    callback: Arc<dyn SendCallback>,
) -> Result<usize, SendError> {
    let mut producer = DefaultMQProducer::new(group, Arc::clone(broker));
    producer.start();
    // Java :38（异步零重试；字段 `pub`，`producer.rs:547`）。
    producer.retry_times_when_send_async_failed = 0;
    for _ in 0..count {
        // Java :44-47。
        let msg = Message::new(topic, Some(tag), Some(key), b"Hello world".to_vec());
        producer.send_async(&msg, Arc::clone(&callback))?;
    }
    producer.shutdown();
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::producer::SendResult;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct CountingCallback {
        ok: AtomicUsize,
        err: AtomicUsize,
    }

    impl SendCallback for CountingCallback {
        fn on_success(&self, _send_result: SendResult) {
            self.ok.fetch_add(1, Ordering::SeqCst);
        }

        fn on_exception(&self, _err: String) {
            self.err.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// 最小轮数发出 5 条，调用方按回调计数等待（Java `:62` latch 的调用方投影）；
    /// 只断言全部成功，不断言耗时。
    #[test]
    fn async_sends_all_succeed() {
        let (broker, dir) = crate::example::test_broker("simple-async", 4);
        let cb = Arc::new(CountingCallback {
            ok: AtomicUsize::new(0),
            err: AtomicUsize::new(0),
        });
        let sent = run(
            &broker,
            "Jodie_topic_1023",
            "TagA",
            "OrderID188",
            "Jodie_Daily_test",
            5,
            cb.clone(),
        )
        .expect("异步发出应成功");
        assert_eq!(sent, 5);
        // Java `:62` 5s 等待的调用方投影（测试只等回调齐）。
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while cb.ok.load(Ordering::SeqCst) + cb.err.load(Ordering::SeqCst) < 5
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(cb.ok.load(Ordering::SeqCst), 5);
        assert_eq!(cb.err.load(Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
