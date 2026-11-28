#![forbid(unsafe_code)]

//! 按键查询发送 —— 对齐 `org.apache.rocketmq.example.simple.TestProducer`
//! （`rocketmq-all-4.9.2`，`TestProducer.java:28-51`）。
//!
//! Java 要点：`new DefaultMQProducer("ProducerGroupName")`（:29）→
//! `start()`（:30）→ 1 次循环（:32）构造
//! `Message("TopicTest1", "TagA", "key113", "Hello world")`（:34-37）→
//! `send`（:38）→ 打印结果（:39）→
//! `queryMessage("TopicTest1", "key113", 10, 0, now)`（:42）→ 逐条打印
//! （:43-46）→ `shutdown()`（:49）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `queryMessage` 需 broker 索引服务（`queryMessageByKey` 网络口）：
//!   进程内投影为扫全队列按键过滤（`Message.get_keys` 比对），
//!   返回命中消息体。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::PullStatus;
use crate::client::producer::{DefaultMQProducer, SendError, SendStatus};
use crate::common::message::Message;

/// 按键查询演示参数（Java `main` 字面量为默认值）。
pub struct TestProducerOptions {
    /// Java `:29` 生产者组。
    pub group: String,
    /// Java `:34` topic。
    pub topic: String,
    /// Java `:35` tag。
    pub tag: String,
    /// Java `:36` key。
    pub key: String,
    /// Java `:37` body。
    pub body: Vec<u8>,
}

impl Default for TestProducerOptions {
    fn default() -> Self {
        Self {
            group: "ProducerGroupName".to_string(),
            topic: "TopicTest1".to_string(),
            tag: "TagA".to_string(),
            key: "key113".to_string(),
            body: b"Hello world".to_vec(),
        }
    }
}

/// 单次演示汇总（Java `:39` 发送打印 + `:43-46` 查询打印收敛）。
#[derive(Debug)]
pub struct TestProducerSummary {
    /// 发送状态。
    pub send_status: SendStatus,
    /// 按键命中条数（Java `QueryResult.getMessageList().size()` 同形）。
    pub queried: usize,
    /// 命中消息体。
    pub queried_bodies: Vec<String>,
}

/// 按键查询演示（Java `main :28-51` 同序）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    opts: &TestProducerOptions,
) -> Result<TestProducerSummary, SendError> {
    // Java TestProducer.java:29-30。
    let producer = DefaultMQProducer::new(&opts.group, Arc::clone(broker));
    producer.start();
    // Java :34-38。
    let mut msg = Message::new(
        &opts.topic,
        Some(&opts.tag),
        Some(&opts.key),
        opts.body.clone(),
    );
    let send_result = producer.send(&mut msg)?;
    producer.shutdown();
    // Java :42（`queryMessage` 的进程内投影：扫全队列按键过滤）。
    let mut queried_bodies = Vec::new();
    for queue_id in 0..broker.read_queue_num() as i32 {
        let mut offset = 0i64;
        loop {
            let pulled = broker.get_message(&opts.topic, queue_id, offset, 32);
            if pulled.pull_status != PullStatus::Found || pulled.msg_found_list.is_empty() {
                break;
            }
            for m in &pulled.msg_found_list {
                if m.message.get_keys().map(String::as_str) == Some(opts.key.as_str()) {
                    queried_bodies.push(String::from_utf8_lossy(&m.message.body).into_owned());
                }
            }
            offset = pulled.next_begin_offset;
        }
    }
    Ok(TestProducerSummary {
        send_status: send_result.send_status,
        queried: queried_bodies.len(),
        queried_bodies,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keyed_message_queryable() {
        let (broker, dir) = crate::example::test_broker("simple-test-producer", 4);
        let opts = TestProducerOptions::default();
        let summary = run(&broker, &opts).expect("按键发送应成功");
        assert_eq!(summary.send_status, SendStatus::SendOk);
        // 1 条按键消息可拉回（Java :42 queryMessage 同形，不断言耗时）。
        assert_eq!(summary.queried, 1);
        assert_eq!(summary.queried_bodies, vec!["Hello world".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
