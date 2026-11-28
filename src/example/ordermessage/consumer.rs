#![forbid(unsafe_code)]

//! 顺序消息消费 —— 对齐 `org.apache.rocketmq.example.ordermessage.Consumer`
//! （`rocketmq-all-4.9.2`，`Consumer.java:31-63`）。
//!
//! Java 要点：`setConsumeFromWhere(FIRST)`（:34）→
//! `subscribe("TopicTest", "TagA || TagC || TagD")`（:36）→
//! 注册 `MessageListenerOrderly`（:38-59，计数器 `%2/%3/%4/%5` 状态矩阵：
//! `:47 SUCCESS`、`:49 ROLLBACK`、`:51 COMMIT`、`:53-54 SUSPEND`、
//! 默认 `:57 SUCCESS`，`context.setAutoCommit(true)`（:43））→
//! `start()`（:61）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `ConsumeOrderlyContext`（`setAutoCommit/setSuspendCurrentQueueTimeMillis`）
//!   在本树顺序监听器签名中无对应形参（`consumer.rs:770`）：驱动默认自动提交
//!   （成功即推进位点 ≈ `autoCommit=true`），SUSPEND 的 3000ms 挂起收敛为
//!   同位点立即重投（`max_redeliveries` 有界），超限后推进以防演示停转；
//! - Java 的 ROLLBACK/SUSPEND 由 broker 侧重投（`sendMessageBack`/延迟），
//!   进程内演示由驱动循环同位点重拉等价，不经过 `%RETRY%`。

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{
    ConsumeOrderlyStatus, DefaultMQPushConsumer, PullStatus, ServiceState,
};
use crate::client::rebalance::ConsumeFromWhere;

/// 顺序消费统计（`run` 返回值；替代 Java 的控制台打印 `:44/:62`）。
#[derive(Debug, Default)]
pub struct OrderedConsumeStats {
    /// 按“队列内偏移序”成功消费的消息体。
    pub bodies: Vec<String>,
    /// 监听器返回各状态的次数。
    pub success: u64,
    pub commits: u64,
    pub rollbacks: u64,
    pub suspends: u64,
}

/// 顺序消费一遍 `topic` 的全部队列（Java `:38-59` 监听器形状 +
/// `:61 start()`；拉取由调用方驱动，见模块偏差注记）。
///
/// - `group`：Java 默认 `"please_rename_unique_group_name_3"`（:32）；
/// - `sub_expression`：Java 默认 `"TagA || TagC || TagD"`（:36），仅做订阅
///   登记（TAG 过滤见 `example/mod.rs` 偏差注记）；
/// - `max_redeliveries`：同位点重投上限（Java 无界重投的演示收敛）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    group: &str,
    topic: &str,
    sub_expression: &str,
    max_redeliveries: u32,
) -> OrderedConsumeStats {
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.subscribe(topic, sub_expression);
    consumer.update_topic_subscribe_info_when_subscription_changed(
        topic,
        crate::example::example_queues(broker, topic),
    );
    let consume_times = Arc::new(AtomicU64::new(0));
    let times_listener = Arc::clone(&consume_times);
    // Java Consumer.java:38-59 监听器矩阵逐原样移植（计数先自增再取模）。
    consumer.register_message_listener_orderly(Arc::new(move |msgs| {
        let _ = msgs;
        let n = times_listener.fetch_add(1, Ordering::SeqCst) + 1;
        if n % 2 == 0 {
            ConsumeOrderlyStatus::Success // :46-47
        } else if n % 3 == 0 {
            ConsumeOrderlyStatus::Rollback // :48-49
        } else if n % 4 == 0 {
            ConsumeOrderlyStatus::Commit // :50-51
        } else if n % 5 == 0 {
            // :52-54（`setSuspendCurrentQueueTimeMillis(3000)` 见模块偏差）
            ConsumeOrderlyStatus::SuspendCurrentQueueAMoment
        } else {
            ConsumeOrderlyStatus::Success // :57
        }
    }));
    consumer.start();
    assert_eq!(consumer.service_state(), ServiceState::Running);

    let mut out = OrderedConsumeStats::default();
    let queue_num = broker.read_queue_num() as i32;
    for queue_id in 0..queue_num {
        let mut offset = 0i64;
        let mut redeliveries = 0u32;
        loop {
            let pulled = broker.get_message(topic, queue_id, offset, 32);
            if pulled.pull_status != PullStatus::Found || pulled.msg_found_list.is_empty() {
                break;
            }
            let listener = consumer
                .message_listener_orderly()
                .expect("顺序监听器已注册");
            let status = listener(&pulled.msg_found_list);
            match status {
                ConsumeOrderlyStatus::Success => {
                    out.success += 1;
                    for m in &pulled.msg_found_list {
                        out.bodies
                            .push(String::from_utf8_lossy(&m.message.body).into_owned());
                    }
                    offset = pulled.next_begin_offset;
                    redeliveries = 0;
                }
                ConsumeOrderlyStatus::Commit => {
                    out.commits += 1;
                    for m in &pulled.msg_found_list {
                        out.bodies
                            .push(String::from_utf8_lossy(&m.message.body).into_owned());
                    }
                    offset = pulled.next_begin_offset;
                    redeliveries = 0;
                }
                ConsumeOrderlyStatus::Rollback => {
                    out.rollbacks += 1;
                    redeliveries += 1;
                    if redeliveries > max_redeliveries {
                        offset = pulled.next_begin_offset;
                        redeliveries = 0;
                    }
                }
                ConsumeOrderlyStatus::SuspendCurrentQueueAMoment => {
                    out.suspends += 1;
                    redeliveries += 1;
                    if redeliveries > max_redeliveries {
                        offset = pulled.next_begin_offset;
                        redeliveries = 0;
                    }
                }
            }
        }
    }
    consumer.shutdown();
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::ordermessage::producer::{self as order_producer};

    const TAGS: [&str; 5] = ["TagA", "TagB", "TagC", "TagD", "TagE"];

    #[test]
    fn ordered_consume_reaches_all_with_matrix_statuses() {
        let (broker, dir) = crate::example::test_broker("order-consumer", 4);
        // 先发送 20 条（producer 演示复用，保证同 orderId 同队列）。
        let sent = order_producer::run(&broker, "TopicTest", &TAGS, 20).expect("发送应成功");
        assert_eq!(sent.len(), 20);
        let stats = run(
            &broker,
            "please_rename_unique_group_name_3",
            "TopicTest",
            "TagA || TagC || TagD",
            3,
        );
        // 状态矩阵必命中非 SUCCESS 分支（计数器从 1 起：n=3→ROLLBACK…）。
        assert!(stats.rollbacks > 0, "应触发 ROLLBACK（Consumer.java:48-49）");
        assert!(stats.suspends > 0, "应触发 SUSPEND（Consumer.java:52-54）");
        // 全部 20 条恰好消费一次（重投不重复计数）。
        let mut got = stats.bodies.clone();
        got.sort();
        let mut expected: Vec<String> =
            (0..20).map(|i| format!("Hello RocketMQ {}", i)).collect();
        expected.sort();
        assert_eq!(got, expected);
        assert_eq!(stats.bodies.len(), 20);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
