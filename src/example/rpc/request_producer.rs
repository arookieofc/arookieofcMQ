#![forbid(unsafe_code)]

//! 请求-应答的生产侧 —— 对齐 `org.apache.rocketmq.example.rpc.RequestProducer`
//! （`rocketmq-all-4.9.2`，`RequestProducer.java:26-50`）。
//!
//! Java 要点：`new DefaultMQProducer(producerGroup)`（:31）→ `start()`（:32）→
//! 构造 `Message("RequestTopic", "", "Hello world")`（:37-39）→
//! `producer.request(msg, ttl)`（:42，`DefaultMQProducerImpl-tx.java:1394-1423`
//! 同步 request）→ 打印耗时与回执（:43）→ `shutdown()`（:48）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `ttl`（Java 字面量 `3000`, :29）收敛为 `run` 形参，测试传小值只断言
//!   可达/可拉回（超时类 `RequestTimeoutException` 口径见 `RequestError::Timeout`）。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, RequestError};
use crate::common::message::Message;

/// 同步 request 一条并返回回执（Java `:42-43` 的打印收敛为返回值）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    group: &str,
    ttl_ms: u64,
) -> Result<Message, RequestError> {
    let producer = DefaultMQProducer::new(group, Arc::clone(broker));
    producer.start();
    // Java :37-39（tag 空串；`RemotingHelper.DEFAULT_CHARSET` 即 UTF-8）。
    let mut msg = Message::new(topic, Some(""), None, b"Hello world".to_vec());
    // 演示侧预置 `CLUSTER`：Java 由 broker 落库时注入
    // （`SendMessageProcessor.java:301`），进程内直发无此段，回执组装
    // （`MessageUtil.java:31-46` 门控）要求请求携带。
    msg.put_property(
        crate::common::message::message_const::PROPERTY_CLUSTER,
        "TestCluster",
    );
    let reply = producer.request(&mut msg, ttl_ms);
    producer.shutdown();
    reply
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    /// request→reply 往返：应答线程跑 `response_consumer::run`，
    /// 本线程同步 `request`，不断言耗时，只断言回执可达且体一致。
    #[test]
    fn request_reply_round_trip() {
        let (broker, dir) = crate::example::test_broker("rpc-request", 4);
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
        let reply = run(&broker, "RequestTopic", "please_rename_unique_group_name", 15_000)
            .expect("同步 request 应收到回执");
        assert_eq!(reply.body, b"reply message contents.");
        assert!(reply
            .get_property(crate::common::message::message_const::PROPERTY_CORRELATION_ID)
            .is_some_and(|v| !v.is_empty()));
        assert_eq!(handle.join().expect("应答线程应正常结束"), 1);
        // 请求消息本身落仓可拉回。
        let mut found = false;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("RequestTopic", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found && !pulled.msg_found_list.is_empty() {
                found = true;
            }
        }
        assert!(found, "请求消息应落仓可拉回");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
