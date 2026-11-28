#![forbid(unsafe_code)]

//! 广播消费 —— 对齐 `org.apache.rocketmq.example.broadcast.PushConsumer`
//! （`rocketmq-all-4.9.2`，`PushConsumer.java:31-52`）。
//!
//! Java 要点：`new DefaultMQPushConsumer("please_rename_unique_group_name_1")`
//! （:32）→ `setConsumeFromWhere(FIRST)`（:34）→
//! `setMessageModel(BROADCASTING)`（:36）→
//! `subscribe("TopicTest", "TagA || TagC || TagD")`（:38）→
//! 注册并发监听器（:40-47）→ `start()`（:50）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `MessageModel.BROADCASTING` → `set_message_model_clustering(false)`
//!   （`consumer.rs:1692`）；进程内各 group 独立内存位点，天然互不干扰；
//! - 同 quickstart 消费：常驻推送收敛为单轮扫全队列 `run`。

use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, PullStatus, ServiceState};
use crate::client::rebalance::ConsumeFromWhere;

/// 每个广播组各消费一遍 `topic` 全队列，返回每组收到的消息体
/// （与传入 `groups` 同序；Java `:45` 打印行收敛为返回值）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    groups: &[&str],
    topic: &str,
    sub_expression: &str,
) -> Vec<Vec<String>> {
    let mut all = Vec::with_capacity(groups.len());
    for group in groups {
        let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
        consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
        // Java PushConsumer.java:36（BROADCASTING）。
        consumer.set_message_model_clustering(false);
        consumer.subscribe(topic, sub_expression);
        consumer.update_topic_subscribe_info_when_subscription_changed(
            topic,
            crate::example::example_queues(broker, topic),
        );
        let collected: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&collected);
        consumer.register_message_listener(Box::new(move |msgs| {
            let mut guard = writer.lock().unwrap();
            for m in msgs {
                guard.push(String::from_utf8_lossy(&m.message.body).into_owned());
            }
        }));
        consumer.start();
        assert_eq!(consumer.service_state(), ServiceState::Running);
        for queue_id in 0..broker.read_queue_num() as i32 {
            loop {
                let pulled = consumer.pull_and_consume(topic, queue_id, 32);
                if pulled.pull_status != PullStatus::Found || pulled.msg_found_list.is_empty() {
                    break;
                }
            }
        }
        consumer.shutdown();
        // 监听器 Arc 仍由 consumer 持有（`shutdown` 不摘除）：此处克隆快照返回。
        all.push(collected.lock().unwrap().clone());
    }
    all
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::quickstart::producer::{self as quick_producer};

    #[test]
    fn broadcast_groups_each_receive_all() {
        let (broker, dir) = crate::example::test_broker("broadcast", 4);
        quick_producer::run(&broker, "TopicTest", "TagA", 4).expect("发送应成功");
        // 不断言耗时，只断言两广播组各自全量可达（广播语义）。
        let mut all = run(
            &broker,
            &[
                "please_rename_unique_group_name_1",
                "please_rename_unique_group_name_2",
            ],
            "TopicTest",
            "TagA || TagC || TagD",
        );
        assert_eq!(all.len(), 2);
        for bodies in all.iter_mut() {
            bodies.sort();
            assert_eq!(
                *bodies,
                vec![
                    "Hello RocketMQ 0",
                    "Hello RocketMQ 1",
                    "Hello RocketMQ 2",
                    "Hello RocketMQ 3"
                ]
            );
        }
        assert_eq!(all[0], all[1], "广播组应收到相同全集");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
