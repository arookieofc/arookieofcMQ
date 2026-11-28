#![forbid(unsafe_code)]

//! 入门发送 —— 对齐 `org.apache.rocketmq.example.quickstart.Producer`
//! （`rocketmq-all-4.9.2`，`Producer.java:29-113`）。
//!
//! Java 要点：`new DefaultMQProducer("please_rename_unique_group_name")`（:34）→
//! `start()`（:51）→ 1000 次循环（:59）构造 `Message("TopicTest", "TagA", body)`
//! （:59-61）→ `producer.send(msg)`（:67，同步；oneway/async 见 :69-100 注释
//! 备选）→ 逐条打印结果（:102）→ `shutdown()`（:112）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另 body 编码：
//! Java `getBytes(RemotingHelper.DEFAULT_CHARSET)` 即 UTF-8（:61），
//! Rust `String::into_bytes` 同字节。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendResult};
use crate::common::message::Message;

/// 发送 `count` 条 `"Hello RocketMQ {i}"`（Java 默认 1000 条 `:59`；
/// 吞吐循环保留形状，测试只传最小轮数，见 `example/mod.rs` 注记）。
///
/// 返回每条的 `SendResult`（Java `:102` 逐条打印同形）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    tag: &str,
    count: usize,
) -> Result<Vec<SendResult>, SendError> {
    let producer = DefaultMQProducer::new("please_rename_unique_group_name", Arc::clone(broker));
    producer.start();
    let mut results = Vec::with_capacity(count);
    for i in 0..count {
        let mut msg = Message::new(
            topic,
            Some(tag),
            None,
            format!("Hello RocketMQ {}", i).into_bytes(),
        );
        let result = producer.send(&mut msg)?;
        results.push(result);
    }
    producer.shutdown();
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    #[test]
    fn quickstart_messages_reachable() {
        let (broker, dir) = crate::example::test_broker("quickstart-producer", 4);
        // 最小轮数（Java 1000 次循环形状保留，见模块注记）。
        let results = run(&broker, "TopicTest", "TagA", 3).expect("发送应成功");
        assert_eq!(results.len(), 3);
        for r in &results {
            assert_eq!(r.send_status, crate::client::producer::SendStatus::SendOk);
        }
        // 不断言耗时，只断言可达/可拉回。
        let mut bodies: Vec<String> = Vec::new();
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("TopicTest", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                for m in &pulled.msg_found_list {
                    bodies.push(String::from_utf8(m.message.body.clone()).unwrap());
                }
            }
        }
        bodies.sort();
        assert_eq!(
            bodies,
            vec!["Hello RocketMQ 0", "Hello RocketMQ 1", "Hello RocketMQ 2"]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
