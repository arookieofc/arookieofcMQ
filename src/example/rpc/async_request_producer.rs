#![forbid(unsafe_code)]

//! 异步请求 —— 对齐 `org.apache.rocketmq.example.rpc.AsyncRequestProducer`
//! （`rocketmq-all-4.9.2`，`AsyncRequestProducer.java:31-64`）。
//!
//! Java 要点：`new DefaultMQProducer(producerGroup)`（:40）→ `start()`（:41）→
//! 构造 `Message("RequestTopic", "", "Hello world")`（:45-47）→
//! `producer.request(msg, RequestCallback, ttl)`（:50-59，
//! `DefaultMQProducerImpl-tx.java:1425-1447` 的 direct 异步 request：
//! `onSuccess` 打印耗时与回执（:51-54），`onException` 记错（:56-58））→
//! 结尾 `shutdown` 被注释掉（:61-63，“等回调完成后再关”）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - Java 关停注释（:61-63）此处收敛为：`run` 只负责发出，不隐式 `shutdown`
//!   （`producer.start()` 的扫描线程随进程结束；调用方决定是否关停）。
//! - 回执到达仍走 `response_consumer::run` + `wake_with_reply` 的 326 stand-in。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, RequestCallback};
use crate::common::message::Message;

/// 发出一条异步 request（Java `:50-59`），回调透传调用方。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    group: &str,
    ttl_ms: u64,
    callback: Arc<dyn RequestCallback>,
) {
    let producer = DefaultMQProducer::new(group, Arc::clone(broker));
    producer.start();
    // Java :45-47（tag 空串；DEFAULT_CHARSET 即 UTF-8）。
    let mut msg = Message::new(topic, Some(""), None, b"Hello world".to_vec());
    // 演示侧预置 `CLUSTER`（同 `request_producer::run`，`SendMessageProcessor.java:301`
    // 注入的进程内等价，回执门控 `MessageUtil.java:31-46` 要求请求携带）。
    msg.put_property(
        crate::common::message::message_const::PROPERTY_CLUSTER,
        "TestCluster",
    );
    producer.request_async(&msg, callback, ttl_ms);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    struct CountingCallback {
        done: AtomicBool,
        failed: AtomicBool,
        bodies: Mutex<Vec<Vec<u8>>>,
    }

    impl RequestCallback for CountingCallback {
        fn on_success(&self, msg: Message) {
            self.bodies.lock().unwrap().push(msg.body.clone());
            self.done.store(true, Ordering::SeqCst);
        }

        fn on_exception(&self, _err: String) {
            self.failed.store(true, Ordering::SeqCst);
            self.done.store(true, Ordering::SeqCst);
        }
    }

    /// 异步往返：应答线程跑 `response_consumer::run`，回调收到回执即置位；
    /// 只断言回执可达，不断言耗时。
    #[test]
    fn async_request_callback_fires() {
        let (broker, dir) = crate::example::test_broker("rpc-async-request", 4);
        let responder = Arc::clone(&broker);
        let handle = std::thread::spawn(move || {
            super::super::response_consumer::run(
                &responder,
                "RequestTopic",
                "please_rename_unique_group_name",
                "please_rename_unique_group_name",
                b"reply message contents.",
                2000,
            )
        });
        let cb = Arc::new(CountingCallback {
            done: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            bodies: Mutex::new(Vec::new()),
        });
        run(
            &broker,
            "RequestTopic",
            "please_rename_unique_group_name",
            15_000,
            cb.clone(),
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !cb.done.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(cb.done.load(Ordering::SeqCst), "回调应在 ttl 内触发");
        assert!(!cb.failed.load(Ordering::SeqCst), "不应进 onException");
        assert_eq!(
            *cb.bodies.lock().unwrap(),
            vec![b"reply message contents.".to_vec()]
        );
        assert_eq!(handle.join().expect("应答线程应正常结束"), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
