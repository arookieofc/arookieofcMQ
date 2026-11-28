#![forbid(unsafe_code)]

//! 命名空间发送 —— 对齐 `org.apache.rocketmq.example.namespace.ProducerWithNamespace`
//! （`rocketmq-all-4.9.2`，`ProducerWithNamespace.java:24-38`）。
//!
//! Java 要点：`new DefaultMQProducer("InstanceTest", "pidTest")`
//! （:26，首参为命名空间）→ `setNamesrvAddr("127.0.0.1:9876")`（:27）→
//! `start()`（:28）→ 100 次循环（:29）构造
//! `Message("topicTest", "tagTest", "Hello world")`（:30）→
//! `send`（:32）→ 打印 topic/msgId（:33）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `("InstanceTest", "pidTest")` 双参构造 →
//!   `DefaultMQProducer::new(group)` + `set_namespace(namespace)`
//!   （`producer.rs:926-933`）；
//! - 进程内直写保持用户态 topic（远端形态由请求层 `wrapNamespace` 重挂，
//!   见 `producer.rs:3087-3146` 注记），`NS%T` 往返另行断言。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendResult};
use crate::common::message::Message;

/// 发送 `count` 条命名空间消息（Java 默认 100 条 `:29`；
/// 吞吐循环保留形状，测试只传最小轮数）。
///
/// `namespace` 对应 Java 构造首参（`:26`）；返回每条的 `SendResult`
/// （Java `:33` 打印行同形）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    namespace: &str,
    group: &str,
    topic: &str,
    tag: &str,
    count: usize,
) -> Result<Vec<SendResult>, SendError> {
    let producer = DefaultMQProducer::new(group, Arc::clone(broker));
    producer.set_namespace(namespace);
    producer.start();
    let mut results = Vec::with_capacity(count);
    for _ in 0..count {
        let mut msg = Message::new(topic, Some(tag), None, "Hello world".as_bytes().to_vec());
        results.push(producer.send(&mut msg)?);
    }
    producer.shutdown();
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;
    use crate::client::producer::{SendStatus, with_namespace, without_namespace};

    #[test]
    fn namespace_producer_reachable_and_wrap_roundtrip() {
        let (broker, dir) = crate::example::test_broker("namespace-producer", 4);
        let results = run(&broker, "InstanceTest", "pidTest", "topicTest", "tagTest", 3)
            .expect("发送应成功");
        assert_eq!(results.len(), 3);
        for r in &results {
            assert_eq!(r.send_status, SendStatus::SendOk);
        }
        // 线格式断言（Java NamespaceUtil.java:84-104 / :76-89；行号见 producer.rs 注记）。
        assert_eq!(with_namespace("topicTest", "InstanceTest"), "InstanceTest%topicTest");
        assert_eq!(
            without_namespace("InstanceTest%topicTest", "InstanceTest"),
            "topicTest"
        );
        // 不断言耗时，只断言用户态 topic 可达/可拉回（进程内存储形态，见模块注记）。
        let mut found = 0;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("topicTest", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                found += pulled.msg_found_list.len();
            }
        }
        assert_eq!(found, 3);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
