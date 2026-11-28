#![forbid(unsafe_code)]

//! lite pull 订阅 —— 对齐 `org.apache.rocketmq.example.simple.LitePullConsumerSubscribe`
//! （`rocketmq-all-4.9.2`，`LitePullConsumerSubscribe.java:28-45`）。
//!
//! Java 要点：`new DefaultLitePullConsumer("lite_pull_consumer_test")`（:29）→
//! `setConsumeFromWhere(FIRST)`（:30）→ `subscribe("TopicTest", "*")`（:31）→
//! `start()`（:32）→ `while(running)` 中 `poll`+打印（:34-37）→
//! `finally shutdown`（:39-41）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `while(running)`（`public static volatile boolean running`，:26）收敛为
//!   `poll_rounds` 轮调用方驱动循环；`poll` 超时形参同 assign 演示。

use std::collections::HashMap;
use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultLitePullConsumer, LitePullConsumer};
use crate::client::rebalance::ConsumeFromWhere;

/// 订阅 `topic` 并拉 `poll_rounds` 轮，返回消息体。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    group: &str,
    poll_rounds: usize,
    poll_timeout_ms: i64,
) -> Result<Vec<String>, String> {
    let consumer = DefaultLitePullConsumer::new(group, Arc::clone(broker));
    // Java :30。
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset)?;
    consumer.set_poll_timeout_millis(poll_timeout_ms);
    let out = run_inner(&consumer, broker, topic, group, poll_rounds);
    // Java :39-41 `finally shutdown`。
    consumer.shutdown();
    out
}

fn run_inner(
    consumer: &DefaultLitePullConsumer,
    broker: &Arc<InProcessBroker>,
    topic: &str,
    group: &str,
    poll_rounds: usize,
) -> Result<Vec<String>, String> {
    // Java :31（订阅表登记；路由随即喂入，`update_topic_subscribe_info`
    // 要求订阅表已有该 topic，`consumer.rs:7955`）。
    consumer.subscribe(topic, "*")?;
    consumer.update_topic_subscribe_info(topic, crate::example::example_queues(broker, topic));
    // Java :32。
    consumer.start()?;
    // 单实例 rebalance：`do_rebalance` 显式触发（`consumer.rs:8508`），
    // `current_cid` 取组名（无实例概念，调用方驱动口径）。
    let cid = group.to_string();
    consumer.do_rebalance(&cid, &HashMap::from([(topic.to_string(), vec![cid.clone()])]));
    let mut bodies = Vec::new();
    for _ in 0..poll_rounds {
        // Java :35-37（打印收敛为收集）。
        for m in consumer.poll() {
            bodies.push(String::from_utf8_lossy(&m.message.body).into_owned());
        }
    }
    Ok(bodies)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::simple::producer::{self as simple_producer};

    #[test]
    fn subscribe_pulls_all_queues() {
        let (broker, dir) = crate::example::test_broker("lite-subscribe", 4);
        simple_producer::run(&broker, "TopicTest", "TagA", "OrderID188", 5).expect("发送应成功");
        let mut bodies = run(&broker, "TopicTest", "lite_pull_consumer_test", 6, 200)
            .expect("订阅拉取应成功");
        bodies.sort();
        assert_eq!(
            bodies,
            vec![
                "Hello world",
                "Hello world",
                "Hello world",
                "Hello world",
                "Hello world"
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
