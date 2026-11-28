#![forbid(unsafe_code)]

//! 简单批量发送 —— 对齐 `org.apache.rocketmq.example.batch.SimpleBatchProducer`
//! （`rocketmq-all-4.9.2`，`SimpleBatchProducer.java:27-40`）。
//!
//! Java 要点：`new DefaultMQProducer("BatchProducerGroupName")`（:28）→
//! `start()`（:29）→ 同 topic/同 tag 的 3 条消息装 `List`（:33-37）→
//! `producer.send(messages)`（:39，一次调用批量发送）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - Java 批量要求“同 topic、同 `waitStoreMsgOK`、无定时”（:31-32 注释）；
//!   本树 `send_batch` 逐条经 `send_default_impl` 发送（`producer.rs:2006`），
//!   无 `waitStoreMsgOK`/定时面，调用方保证同 topic 即可。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendResult};
use crate::common::message::Message;

/// 发送 3 条 `"Hello world {i}"`（Java `:35-37` 字面量），返回末条发送结果
/// （Java `send(Collection)` 返回单 `SendResult` 同形）。
///
/// Java 默认（`SimpleBatchProducer.java:33-39`）：
///
/// ```text
/// topic = "BatchTest", tag = "Tag", keys = "OrderID001..003"
/// ```
pub fn run(broker: &Arc<InProcessBroker>, topic: &str) -> Result<SendResult, SendError> {
    let producer = DefaultMQProducer::new("BatchProducerGroupName", Arc::clone(broker));
    producer.start();
    let messages = vec![
        Message::new(topic, Some("Tag"), Some("OrderID001"), b"Hello world 0".to_vec()),
        Message::new(topic, Some("Tag"), Some("OrderID002"), b"Hello world 1".to_vec()),
        Message::new(topic, Some("Tag"), Some("OrderID003"), b"Hello world 2".to_vec()),
    ];
    let result = producer.send_batch(messages);
    producer.shutdown();
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    #[test]
    fn batch_messages_all_reachable() {
        let (broker, dir) = crate::example::test_broker("batch-simple", 4);
        let result = run(&broker, "BatchTest").expect("批量发送应成功");
        assert_eq!(
            result.send_status,
            crate::client::producer::SendStatus::SendOk
        );
        // 3 条全可在仓内拉回（跨队列收集：批量逐条走默认路由，落点按轮询散列）。
        let mut bodies: Vec<String> = Vec::new();
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("BatchTest", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                for m in &pulled.msg_found_list {
                    assert_eq!(
                        m.message.get_tags().map(String::as_str),
                        Some("Tag"),
                        "tag 应透传（Java Message(topic, tag, key, body) :35-37）"
                    );
                    bodies.push(String::from_utf8(m.message.body.clone()).unwrap());
                }
            }
        }
        bodies.sort();
        assert_eq!(bodies, vec!["Hello world 0", "Hello world 1", "Hello world 2"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
