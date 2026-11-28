#![forbid(unsafe_code)]

//! 同步发送 —— 对齐 `org.apache.rocketmq.example.simple.Producer`
//! （`rocketmq-all-4.9.2`，`Producer.java:25-47`）。
//!
//! Java 要点：`new DefaultMQProducer("ProducerGroupName")`（:28）→ `start()`
//! （:29）→ 128 次循环（:31）构造 `Message("TopicTest", "TagA", "OrderID188",
//! "Hello world")`（:34-37）→ `producer.send(msg)`（:38）→ 打印结果（:39）→
//! 异常栈（:42-44）→ `shutdown()`（:46）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另 body 编码：
//! Java `getBytes(RemotingHelper.DEFAULT_CHARSET)` 即 UTF-8（:37），
//! Rust `str::as_bytes().to_vec()` 同字节。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendResult};
use crate::common::message::Message;

/// 发送 `count` 条（Java 默认 128 条 `:31`；吞吐循环保留形状，
/// 测试只传最小轮数），返回逐条 `SendResult`（Java `:39` 打印同形）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    tag: &str,
    key: &str,
    count: usize,
) -> Result<Vec<SendResult>, SendError> {
    let producer = DefaultMQProducer::new("ProducerGroupName", Arc::clone(broker));
    producer.start();
    let mut results = Vec::with_capacity(count);
    for _ in 0..count {
        let mut msg = Message::new(topic, Some(tag), Some(key), b"Hello world".to_vec());
        results.push(producer.send(&mut msg)?);
    }
    producer.shutdown();
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    #[test]
    fn simple_messages_reachable() {
        let (broker, dir) = crate::example::test_broker("simple-producer", 4);
        // 最小轮数（Java 128 次循环形状保留，见模块注记）。
        let results = run(&broker, "TopicTest", "TagA", "OrderID188", 2).expect("发送应成功");
        assert_eq!(results.len(), 2);
        for r in &results {
            assert_eq!(r.send_status, crate::client::producer::SendStatus::SendOk);
        }
        // 不断言耗时，只断言可达/可拉回。
        let mut total = 0;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("TopicTest", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                total += pulled.msg_found_list.len();
            }
        }
        assert_eq!(total, 2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
