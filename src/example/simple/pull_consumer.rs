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
//! - 单轮收敛与 Java `while(true)` 的关系：`consume_from_offset` 无记录时按
//!   Java `:129` 从队尾（`maxOffset`）起拉，全新消费者对预置消息首拉即
//!   `NO_NEW_MSG`（`offset == max` → `OFFSET_OVERFLOW_ONE → PULL_NOT_FOUND`，
//!   `PullMessageProcessor.java:315-316`；位点四级回落属 Java 语义，非偏差）。
//!   Java 靠单实例常驻 `while(true)` + 生产者续发推进（:64-116），位点存于
//!   实例 `offsetStore`；本树 `OffsetStore` 亦随实例存活（`consumer.rs:331`，
//!   `shutdown` 不落盘），故 `scan_once`（单圈投影）+ 复用同一实例多轮扫描
//!   即 Java 形态的有界投影——不回绕位点（Java `OFFSET_ILLEGAL` 分支
//!   `:89-91` 只推位点不回绕）。

use std::collections::HashSet;
use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPullConsumer, PullStatus};
use crate::client::rebalance::MessageQueue;

/// Java `main`（`PullConsumer.java:38-149`）的单轮投影：建消费者（Java `:40-47`）
/// → 路由喂入 → 扫一圈（`scan_once`）→ `shutdown`。Java 原文 `shutdown` 被注释
/// （:146-147）、常驻循环；此处单轮收敛由调用方决定是否再扫（多轮请走
/// `scan_once` + 同一 `DefaultMQPullConsumer`，位点在实例内存存活，同 Java）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    group: &str,
    topic: &str,
    max_nums: i32,
) -> Result<Vec<String>, String> {
    let consumer = DefaultMQPullConsumer::new(group, Arc::clone(broker));
    consumer.set_register_topics(HashSet::from([topic.to_string()]));
    consumer.start();
    let bodies = scan_once(&consumer, broker, topic, max_nums)?;
    consumer.shutdown();
    Ok(bodies)
}

/// 单圈扫描（Java `:58 doSomething` 收敛为收集返回）：路由喂入（Java 经
/// rebalance，本树由调用方喂入，`update_topic_subscribe_info` 要求订阅表已有
/// 该 topic，`start` 的 `copy_subscription` 已复制，`consumer.rs:4240`）→
/// 逐队列 `consumeFromOffset`（:120-137）→ `pull`（:76）→ 四分支
/// （:77-95）。
///
/// 与 `run` 的差异仅在消费者生命周期：`run` 每调用新建实例（位点随实例
/// 存活，`consumer.rs:331`），`scan_once` 接收现成实例——多轮扫描间位点
/// 延续，即 Java 单实例 `while(true)` 的有界投影。
pub fn scan_once(
    consumer: &DefaultMQPullConsumer,
    broker: &Arc<InProcessBroker>,
    topic: &str,
    max_nums: i32,
) -> Result<Vec<String>, String> {
    consumer.update_topic_subscribe_info(topic, crate::example::example_queues(broker, topic));
    let mut bodies = Vec::new();
    for mq in consumer.fetch_subscribe_message_queues(topic)? {
        let mut offset = consume_from_offset(consumer, &mq)?;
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
                // Java :89-98：三分支均推进位点后继续/返回，此处单圈收敛。
                // OFFSET_ILLEGAL 只接受校正位点（nextBeginOffset），不回绕。
                _ => {
                    offset = result.next_begin_offset;
                    consumer.update_consume_offset(&mq, offset)?;
                    break;
                }
            }
        }
    }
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

    /// Java `while(true)`（:64-116）的有界投影：单实例常驻（位点在实例
    /// `offsetStore` 存活，同 Java 单 JVM），两圈之间生产者续发——
    /// 第一圈全新消费者四级回落落 `maxOffset`（:129），拉空建水位；
    /// 第二圈 `consumeFromOffset` 命中 memory 位点自然排空。
    #[test]
    fn pull_consumer_drains_all_queues() {
        let (broker, dir) = crate::example::test_broker("simple-pull-consumer", 4);
        let consumer = DefaultMQPullConsumer::new(
            "please_rename_unique_group_name_5",
            Arc::clone(&broker),
        );
        consumer.set_register_topics(HashSet::from(["TopicTest".to_string()]));
        consumer.start();
        // 第一圈：建水位（offsetStore 未记录 → consumeFromOffset 落
        // maxOffset=0，消息未发，NO_NEW_MSG）。
        let first = scan_once(&consumer, &broker, "TopicTest", 32).expect("首轮拉取应成功");
        assert!(first.is_empty());
        // 生产者续发（Java 主线程 `while(true)` 期间生产端持续写入）。
        simple_producer::run(&broker, "TopicTest", "TagA", "OrderID188", 5).expect("发送应成功");
        // 第二圈：memory 位点 0 起，拉回全部 5 条。
        let mut bodies = scan_once(&consumer, &broker, "TopicTest", 32).expect("拉取应成功");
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
        consumer.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
