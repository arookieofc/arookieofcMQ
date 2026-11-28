#![forbid(unsafe_code)]

//! SQL 发送 —— 对齐 `org.apache.rocketmq.example.filter.SqlFilterProducer`
//! （`rocketmq-all-4.9.2`，`SqlFilterProducer.java:27-47`）。
//!
//! Java 要点：`new DefaultMQProducer("please_rename_unique_group_name")`（:29）→
//! `start()`（:31）→ 10 次循环（:35）构造
//! `Message("SqlFilterTest", tags[i % 3], "Hello RocketMQ " + i)`（:36-39）→
//! `putUserProperty("a", String.valueOf(i))`（:40）→ `send`（:42）→
//! 打印（:43）→ `shutdown()`（:46）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendResult};
use crate::common::message::Message;

use super::tag_producer::TAGS;

/// 发送 `count` 条带用户属性 `a = i` 的消息（Java 默认 10 条 `:35`；
/// 吞吐循环保留形状，测试只传最小轮数）。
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
            format!("Hello RocketMQ {}", i).into_bytes(),
        );
        // Java SqlFilterProducer.java:40。
        msg.put_user_property("a", &i.to_string())
            .expect("属性名 a/整数值恒合法");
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
    fn sql_producer_marks_user_property_and_reachable() {
        let (broker, dir) = crate::example::test_broker("filter-sql-producer", 4);
        let results = run(&broker, "SqlFilterTest", 4).expect("发送应成功");
        assert_eq!(results.len(), 4);
        for r in &results {
            assert_eq!(r.send_status, SendStatus::SendOk);
        }
        // 不断言耗时，只断言可达/可拉回 + 属性透传。
        let mut seen: Vec<String> = Vec::new();
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("SqlFilterTest", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                for m in &pulled.msg_found_list {
                    seen.push(
                        m.message
                            .get_property("a")
                            .expect("应有用户属性 a")
                            .clone(),
                    );
                }
            }
        }
        seen.sort();
        assert_eq!(seen, vec!["0", "1", "2", "3"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
