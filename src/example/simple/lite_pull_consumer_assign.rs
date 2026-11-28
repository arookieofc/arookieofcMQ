#![forbid(unsafe_code)]

//! lite pull 指定队列 —— 对齐 `org.apache.rocketmq.example.simple.LitePullConsumerAssign`
//! （`rocketmq-all-4.9.2`，`LitePullConsumerAssign.java:30-54`）。
//!
//! Java 要点：`new DefaultLitePullConsumer(group)`（:32）→
//! `setAutoCommit(false)`（:33）→ `start()`（:34）→
//! `fetchMessageQueues("TopicTest")`（:35）→ 取前半队列 `assign`（:36-41）→
//! `seek(assignList.get(0), 10)`（:43）→ `while(running)` 中 `poll`+打印
//! （:45-48）→ `commitSync`（:48）→ `finally shutdown`（:50-52）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：seek 逐队列注记见 `run_inner`。
//! - `fetchMessageQueues` 的 namesrv 路由由 `example_queues`（按 broker 实际
//!   写队列数展开）替代；`seek` 的 Java 字面量 `10` 收敛为 `seek_offset` 形参
//!   （位点越界即 `Err`，`consumer.rs:8771-8796` 口径）。
//! - `while(running)`（`public static volatile boolean running`，:28）收敛为
//!   `poll_rounds` 轮调用方驱动循环，测试只跑最小轮数。
//! - `poll` 超时（`getPollTimeoutMillis` 缺省 5000）：`poll_timeout_ms` 形参
//!   收敛，测试传小值；空轮不隐式久等。

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultLitePullConsumer, LitePullConsumer};

/// 指定前半队列、从 `seek_offset` 起拉 `poll_rounds` 轮，返回消息体。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    group: &str,
    seek_offset: i64,
    poll_rounds: usize,
    poll_timeout_ms: i64,
) -> Result<Vec<String>, String> {
    let consumer = DefaultLitePullConsumer::new(group, Arc::clone(broker));
    // Java :33（手动提交）。
    consumer.set_auto_commit(false);
    consumer.set_poll_timeout_millis(poll_timeout_ms);
    let out = run_inner(&consumer, broker, topic, seek_offset, poll_rounds);
    // Java :50-52 `finally shutdown`。
    consumer.shutdown();
    out
}

fn run_inner(
    consumer: &DefaultLitePullConsumer,
    broker: &Arc<InProcessBroker>,
    topic: &str,
    seek_offset: i64,
    poll_rounds: usize,
) -> Result<Vec<String>, String> {
    // Java :34（路由见模块注记）。
    consumer.start()?;
    let list: Vec<_> = crate::example::example_queues(broker, topic)
        .into_iter()
        .collect();
    // Java :36-41（前半队列；`list.size() / 2` 整除同形）。
    let half = list.len() / 2;
    let assign_list: Vec<_> = list.into_iter().take(half).collect();
    let assign_set: BTreeSet<_> = assign_list.iter().cloned().collect();
    consumer.assign(&assign_set)?;
    // Java :43（首队列 seek）；有界轮数收敛：逐个 seek 全部已分配队列，
    // 使每队列都从 seek_offset 起拉（否则未 seek 队列按 LAST 从队尾起拉，
    // 首拉即 OFFSET_ILLEGAL，预置消息在轮数内不可见）。
    if assign_list.is_empty() {
        return Err("no assignable queue".to_string());
    }
    for mq in &assign_list {
        consumer.seek(mq, seek_offset)?;
    }
    let mut bodies = Vec::new();
    for _ in 0..poll_rounds {
        // Java :46-48（打印收敛为收集 + 手动提交）。
        for m in consumer.poll() {
            bodies.push(String::from_utf8_lossy(&m.message.body).into_owned());
        }
        consumer.commit_sync();
    }
    Ok(bodies)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::simple::producer::{self as simple_producer};

    #[test]
    fn assign_pulls_first_half_queues() {
        let (broker, dir) = crate::example::test_broker("lite-assign", 4);
        // 8 条轮询落满 4 队列，前半（q0,q1）恰 4 条。
        simple_producer::run(&broker, "TopicTest", "TagA", "OrderID188", 8).expect("发送应成功");
        let mut bodies = run(
            &broker,
            "TopicTest",
            "please_rename_unique_group_name",
            0,
            3,
            200,
        )
        .expect("assign 拉取应成功");
        bodies.sort();
        assert_eq!(
            bodies,
            vec!["Hello world", "Hello world", "Hello world", "Hello world"]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
