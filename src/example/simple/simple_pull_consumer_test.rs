#![forbid(unsafe_code)]

//! 单队列阻塞拉取 —— 对齐 `org.apache.rocketmq.example.simple.PullConsumerTest`
//! （`rocketmq-all-4.9.2`，`PullConsumerTest.java:25-42`）。
//!
//! Java 要点：`new DefaultMQPullConsumer("please_rename_unique_group_name_5")`
//! （:26）→ `setNamesrvAddr`（:27）→ `start()`（:28）→ 手工装配
//! `MessageQueue{queueId=0, topic="TopicTest3", brokerName=...}`（:31-34）→
//! `offset = 26`（:36）→ 计时 `pullBlockIfNotFound(mq, null, 26, 32)`
//! （:39）→ 打印耗时/结果（:40-41）→ `shutdown()`（:44）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `pullBlockIfNotFound` 的 `null` subExpression → `"*"`（TAG 全量，
//!   无 `null` 重载）；计时收敛为 `PullTestSummary.elapsed_ms` 返回值。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPullConsumer, PullResult, PullStatus};
use crate::client::rebalance::MessageQueue;

/// 单队列拉取参数（Java `main` 字面量为默认值）。
pub struct PullTestOptions {
    /// Java `:26` 消费者组。
    pub group: String,
    /// Java `:33` topic。
    pub topic: String,
    /// Java `:34` broker 名（手工装配口径，`setBrokerName("vivedeMacBook-Pro.local")`）。
    pub broker_name: String,
    /// Java `:32` 队列号。
    pub queue_id: i32,
    /// Java `:36` 起始位点。
    pub offset: i64,
    /// Java `:39` 单次最大条数。
    pub max_nums: i32,
}

impl Default for PullTestOptions {
    fn default() -> Self {
        Self {
            group: "please_rename_unique_group_name_5".to_string(),
            topic: "TopicTest3".to_string(),
            broker_name: "vivedeMacBook-Pro.local".to_string(),
            queue_id: 0,
            offset: 26,
            max_nums: 32,
        }
    }
}

/// 单次拉取汇总（Java `:40-41` 两次打印收敛）。
#[derive(Debug)]
pub struct PullTestSummary {
    /// 拉取耗时毫秒（Java `:40` 打印）。
    pub elapsed_ms: i64,
    /// 拉取状态（Java `:41` 打印的 `PullResult` 要点）。
    pub status: PullStatus,
    /// 拉回条数。
    pub found: usize,
    /// 下一起始位点。
    pub next_begin_offset: i64,
}

/// 单队列阻塞拉取演示（Java `main :25-42` 同序）。
pub fn run(broker: &Arc<InProcessBroker>, opts: &PullTestOptions) -> Result<PullTestSummary, String> {
    // Java PullConsumerTest.java:26-28。
    let consumer = DefaultMQPullConsumer::new(&opts.group, Arc::clone(broker));
    consumer.register_message_queue_listener(&opts.topic, Arc::new(|_, _, _| {}));
    consumer.start();
    consumer.update_topic_subscribe_info(
        &opts.topic,
        vec![MessageQueue {
            topic: opts.topic.clone(),
            broker_name: opts.broker_name.clone(),
            queue_id: opts.queue_id,
        }],
    );
    // Java :31-34（手工装配 MessageQueue）。
    let mq = MessageQueue {
        topic: opts.topic.clone(),
        broker_name: opts.broker_name.clone(),
        queue_id: opts.queue_id,
    };
    // Java :39-41（计时 + 结果）。
    let begin = crate::client::process_queue::now_millis();
    let result: PullResult =
        consumer.pull_block_if_not_found(&mq, "*", opts.offset, opts.max_nums)?;
    let elapsed_ms = crate::client::process_queue::now_millis() - begin;
    let summary = PullTestSummary {
        elapsed_ms,
        status: result.pull_status,
        found: result.msg_found_list.len(),
        next_begin_offset: result.next_begin_offset,
    };
    // Java :44。
    consumer.shutdown();
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pull_single_queue_round_trip() {
        let (broker, dir) = crate::example::test_broker("simple-pull-test", 4);
        for i in 0..2 {
            let mut msg = crate::common::message::Message::new(
                "TopicTest3",
                None,
                None,
                format!("pt-{}", i).into_bytes(),
            );
            broker.put_message(&mut msg, 0).unwrap();
        }
        let opts = PullTestOptions {
            offset: 0,
            ..PullTestOptions::default()
        };
        let summary = run(&broker, &opts).expect("单队列拉取应成功");
        // 2 条可拉回（不断言耗时，只记录 `elapsed_ms`）。
        assert_eq!(summary.status, PullStatus::Found);
        assert_eq!(summary.found, 2);
        assert_eq!(summary.next_begin_offset, 2);
        assert!(summary.elapsed_ms >= 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
