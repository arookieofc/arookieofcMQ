#![forbid(unsafe_code)]

//! pull 消费 —— 对齐 `org.apache.rocketmq.example.simple.PullConsumer`
//! （`rocketmq-all-4.9.2`，`PullConsumer.java:38-149`）。
//!
//! Java 要点：`new DefaultMQPullConsumer(group)`（:40）→ `setNamesrvAddr`（:41）→
//! `setRegisterTopics({"TopicTest"})`（:42-46）→ `start()`（:47）→ 每 topic 起
//! 线程（:49-64）→ `fetchMessageQueuesInBalance(topic)`（:71）→ 逐队列
//! `consumeFromOffset`（:120-137：memory→store→`maxOffset`→0 四级回落）→
//! `pull(mq, "*", offset, 32)`（:76）→ 四分支处理（:77-95：FOUND 收货+
//! `updateConsumeOffset`+`incPullTPS`；OFFSET_ILLEGAL/NO_NEW_MSG/NO_MATCHED_MSG
//! 均推进位点）→ `shutdown` 被注释掉（:146-147）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `fetchMessageQueuesInBalance` 在本树只落在 push 面（`consumer.rs:2417`）；
//!   pull 面用 `fetch_subscribe_message_queues`（`consumer.rs:4266`，内存路由
//!   命中语义与 Java `:142-151` 的 `MQAdminImpl` 回退前半段一致，路由仍由
//!   `update_topic_subscribe_info` 调用方喂入）。
//! - 单 topic 单线程轮询收敛 Java 的每 topic 线程 + `while(true)`（:64-116）：
//!   `run` 扫一遍即返，由调用方决定是否循环；`executors.shutdown` 注释（:146）
//!   同形。
//! - `incPullTPS`（:138-141，经 `ConsumerStatsManager`）无进程内对端，省略。
//! - `Thread.sleep(1)`（NO_NEW_MSG `:87`）不隐式休眠：空队列直接推进位点返回。
//! - 有界单轮纠偏：`consume_from_offset` 无记录时按 Java `:132` 从队尾（`maxOffset`）
//!   起拉；预置消息全部位于起点之前时首拉即 `OFFSET_ILLEGAL`
//!   （`offset == max` → `OffsetOverflowOne`，`store/default_message_store.rs`
//!   判定序；`broker/in_process.rs:map_get_message_status` 映 `OffsetIllegal`，
//!   且 `next_begin_offset` 不前移），此时回绕到 `min_offset` 重拉一轮
//!   （每队列至多一次，空队列 `min` 起拉即 `NoNewMsg` 不触发），使单轮可排空；
//!   Java 无限循环（:64-116）靠后继新消息推进，无此分支。

use std::collections::HashSet;
use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPullConsumer, PullStatus};
use crate::client::rebalance::MessageQueue;

/// 拉取 `topic` 全队列一遍，返回消息体（Java `:58 doSomething` 收敛为收集返回）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    group: &str,
    topic: &str,
    max_nums: i32,
) -> Result<Vec<String>, String> {
    let consumer = DefaultMQPullConsumer::new(group, Arc::clone(broker));
    // Java :44-46（`registerTopics` + rebalance 用）。
    consumer.set_register_topics(HashSet::from([topic.to_string()]));
    consumer.start();
    // 路由调用方喂入（`update_topic_subscribe_info` 要求订阅表已有该 topic，
    // `start` 的 `copy_subscription` 已复制，`consumer.rs:4231`）。
    consumer.update_topic_subscribe_info(topic, crate::example::example_queues(broker, topic));
    let mut bodies = Vec::new();
    for mq in consumer.fetch_subscribe_message_queues(topic)? {
        let min = consumer.min_offset(&mq).unwrap_or(0).max(0);
        let mut offset = consume_from_offset(&consumer, &mq)?;
        let mut corrected = false;
        loop {
            let result = consumer.pull(&mq, "*", offset, max_nums)?;
            match result.pull_status {
                PullStatus::Found => {
                    if result.msg_found_list.is_empty() {
                        break;
                    }
                    for m in &result.msg_found_list {
                        bodies.push(String::from_utf8_lossy(&m.message.body).into_owned());
                    }
                    offset = result.next_begin_offset;
                    consumer.update_consume_offset(&mq, offset)?;
                }
                // Java :83-93：三分支均推进位点后继续/返回，此处单轮收敛。
                // 首拉 OFFSET_ILLEGAL 且位点高于 min 时回绕重拉一次（模块注记）。
                PullStatus::OffsetIllegal if !corrected && offset != min => {
                    corrected = true;
                    offset = min;
                    consumer.update_consume_offset(&mq, offset)?;
                }
                _ => {
                    offset = result.next_begin_offset;
                    consumer.update_consume_offset(&mq, offset)?;
                    break;
                }
            }
        }
    }
    consumer.shutdown();
    Ok(bodies)
}

/// Java `:120-137 consumeFromOffset`（memory→store→max→0 四级回落）。
fn consume_from_offset(
    consumer: &DefaultMQPullConsumer,
    mq: &MessageQueue,
) -> Result<i64, String> {
    // 本树无 broker 进度通道：`fetch_consume_offset(mq, false)` 即 memory，
    // 未命中回 `-1`（`consumer.rs:4649`），对应 Java `:125-129` 两段。
    let mut offset = consumer.fetch_consume_offset(mq, false).unwrap_or(-1);
    if offset < 0 {
        // Java `:132` 首启落 last（`maxOffset`）。
        offset = consumer.max_offset(mq).unwrap_or(0).max(0);
    }
    Ok(offset.max(0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::simple::producer::{self as simple_producer};

    #[test]
    fn pull_consumer_drains_all_queues() {
        let (broker, dir) = crate::example::test_broker("simple-pull-consumer", 4);
        simple_producer::run(&broker, "TopicTest", "TagA", "OrderID188", 5).expect("发送应成功");
        let mut bodies = run(
            &broker,
            "please_rename_unique_group_name_5",
            "TopicTest",
            32,
        )
        .expect("拉取应成功");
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
