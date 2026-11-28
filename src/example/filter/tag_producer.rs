#![forbid(unsafe_code)]

//! 标签发送 —— 对齐 `org.apache.rocketmq.example.filter.TagFilterProducer`
//! （`rocketmq-all-4.9.2`，`TagFilterProducer.java:26-43`）。
//!
//! Java 要点：`new DefaultMQProducer("please_rename_unique_group_name")`（:28）→
//! `start()`（:29）→ `{"TagA", "TagB", "TagC"}` 轮转 60 次（:31-33）→
//! `new Message("TagFilterTest", tags[i % 3], "Hello world")`（:34-36）→
//! `producer.send(msg)`（:38，同步）→ 打印（:39）→ `shutdown()`（:42）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另 body 编码：
//! Java `getBytes(RemotingHelper.DEFAULT_CHARSET)` 即 UTF-8（:36），
//! Rust `"Hello world".as_bytes()` 同字节。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendResult};
use crate::common::message::Message;

/// Java `:31` 的标签轮转表（`run` 按 `i % TAGS.len()` 取用，同 `:33` 形状）。
pub const TAGS: [&str; 3] = ["TagA", "TagB", "TagC"];

/// 发送 `count` 条标签轮转消息（Java 默认 60 条 `:33`；
/// 吞吐循环保留形状，测试只传最小轮数）。
///
/// 返回每条的 `SendResult`（Java `:39` 逐条打印同形）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    count: usize,
) -> Result<Vec<SendResult>, SendError> {
    let producer = DefaultMQProducer::new("please_rename_unique_group_name", Arc::clone(broker));
    producer.start();
    let mut results = Vec::with_capacity(count);
    for i in 0..count {
        let mut msg = Message::new(
            topic,
            Some(TAGS[i % TAGS.len()]),
            None,
            "Hello world".as_bytes().to_vec(),
        );
        results.push(producer.send(&mut msg)?);
    }
    producer.shutdown();
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;
    use crate::client::producer::SendStatus;

    #[test]
    fn tag_producer_sends_all_ok_and_reachable() {
        let (broker, dir) = crate::example::test_broker("filter-tag-producer", 4);
        // 最小轮数（Java 60 次循环形状保留）。
        let results = run(&broker, "TagFilterTest", 6).expect("发送应成功");
        assert_eq!(results.len(), 6);
        for r in &results {
            assert_eq!(r.send_status, SendStatus::SendOk);
        }
        // 不断言耗时，只断言可达/可拉回（全队列聚合；发送按队列轮转）。
        let mut found = 0;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("TagFilterTest", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                found += pulled.msg_found_list.len();
            }
        }
        assert_eq!(found, 6);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
