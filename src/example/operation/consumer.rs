#![forbid(unsafe_code)]

//! 压测消费 —— 对齐 `org.apache.rocketmq.example.operation.Consumer`
//! （`rocketmq-all-4.9.2`，`Consumer.java:36-111`）。
//!
//! Java 要点：`buildCommandline(args)`（:72-110，旗标 `-g/-t/-s/-f`，
//! `-s` 可选、`-f` 必填）→ 取参（:39-42）→
//! `new DefaultMQPushConsumer(group)`（:44）→ `setInstanceName(now)`（:45）→
//! `subscribe(topic, subscription)`（:47）→ 注册 `MessageListenerConcurrently`
//! （:49-64）：计数器自增（:55）、打印（:56）、
//! `returnFailedHalf` 为真且偶次时返 `RECONSUME_LATER`（:57-61），
//! 否则 `CONSUME_SUCCESS`（:62）→ `start()`（:66）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `commons-cli` → `parse_args` 同名旗标解析（`-s` 缺省 `"*"`，
//!   对应 Java `FilterAPI` 空订阅归一；`-f` 按 `Boolean.parseBoolean` 口径，
//!   仅 `"true"`（大小写不敏感）为真）；
//! - 常驻推送收敛为“按批拉取 + 逐批判定”的单轮 `run`；偶次
//!   `RECONSUME_LATER` 经 `ConsumeConcurrentlyStatus` 决策函数表达
//!   （push 监听器无状态返回，见 `consumer.rs:467-469`）；
//! - `AtomicLong` 计数器（:50）在单线程 `run` 中收敛为普通计数。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{
    ConsumeConcurrentlyStatus, DefaultMQPushConsumer, PullStatus, ServiceState,
};
use crate::client::rebalance::ConsumeFromWhere;
use crate::store::default_message_store::MessageFilter;

/// 消费参数（Java `:39-42` 取参同形）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerOptions {
    /// Java `-g` / `--consumerGroup`（必填）。
    pub group: String,
    /// Java `-t` / `--topic`（必填）。
    pub topic: String,
    /// Java `-s` / `--subscription`（可选，缺省 `"*"`）。
    pub subscription: String,
    /// Java `-f` / `--returnFailedHalf`（必填；`"true"` 为真）。
    pub return_failed_half: bool,
}

/// 解析 `-g/-t/-s/-f`（`Consumer.java:72-110` 口径的 std-only 投影）。
pub fn parse_args(args: &[String]) -> Result<ConsumerOptions, String> {
    let mut group: Option<String> = None;
    let mut topic: Option<String> = None;
    let mut subscription: Option<String> = None;
    let mut failed_half: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        if flag == "-h" || flag == "--help" {
            return Err("help".to_string());
        }
        let slot = match flag {
            "-g" | "--consumerGroup" => &mut group,
            "-t" | "--topic" => &mut topic,
            "-s" | "--subscription" => &mut subscription,
            "-f" | "--returnFailedHalf" => &mut failed_half,
            other => return Err(format!("未知参数: {}", other)),
        };
        i += 1;
        *slot = Some(args.get(i).cloned().ok_or_else(|| format!("{} 缺少取值", flag))?);
        i += 1;
    }
    Ok(ConsumerOptions {
        group: group.ok_or_else(|| "缺少 -g/--consumerGroup".to_string())?,
        topic: topic.ok_or_else(|| "缺少 -t/--topic".to_string())?,
        subscription: subscription.unwrap_or_else(|| "*".to_string()),
        return_failed_half: failed_half
            .ok_or_else(|| "缺少 -f/--returnFailedHalf".to_string())?
            .eq_ignore_ascii_case("true"),
    })
}

/// Java `consumeMessage` 决策（`Consumer.java:53-63`）：计数自增后，
/// `return_failed_half` 为真且偶次 → `ReconsumeLater`，否则 `ConsumeSuccess`。
fn decide(consume_times: u64, return_failed_half: bool) -> ConsumeConcurrentlyStatus {
    if return_failed_half && consume_times % 2 == 0 {
        ConsumeConcurrentlyStatus::ReconsumeLater
    } else {
        ConsumeConcurrentlyStatus::ConsumeSuccess
    }
}

/// 按 `batch` 条分批拉取 `topic` 全队列，每批做一次 `decide` 判定，
/// 返回逐批状态（Java `:55-62` 逐次调用同形）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    opts: &ConsumerOptions,
    batch: i32,
) -> Vec<ConsumeConcurrentlyStatus> {
    let sub = if opts.subscription.trim().is_empty() {
        "*"
    } else {
        opts.subscription.trim()
    };
    let consumer = DefaultMQPushConsumer::new(&opts.group, Arc::clone(broker));
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.subscribe(&opts.topic, sub);
    consumer.update_topic_subscribe_info_when_subscription_changed(
        &opts.topic,
        crate::example::example_queues(broker, &opts.topic),
    );
    consumer.start();
    assert_eq!(consumer.service_state(), ServiceState::Running);
    let filter = if sub == "*" {
        None
    } else {
        let tags: Vec<&str> = sub
            .split("||")
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if tags.is_empty() {
            None
        } else {
            Some(MessageFilter::tag(sub, &tags))
        }
    };
    let mut statuses = Vec::new();
    let mut consume_times: u64 = 0;
    for queue_id in 0..broker.read_queue_num() as i32 {
        let mut offset = 0;
        loop {
            let pulled = broker.get_message_filtered(
                &consumer.consumer_group,
                &opts.topic,
                queue_id,
                offset,
                batch,
                filter.as_ref(),
            );
            if pulled.pull_status != PullStatus::Found || pulled.msg_found_list.is_empty() {
                break;
            }
            offset = pulled.next_begin_offset;
            consume_times += 1;
            statuses.push(decide(consume_times, opts.return_failed_half));
        }
    }
    consumer.shutdown();
    statuses
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::operation::producer::{self as op_producer, ProducerOptions};

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn seed(broker: &Arc<InProcessBroker>) {
        let opts = ProducerOptions {
            group: "operationGroup".to_string(),
            topic: "OperationTopic".to_string(),
            tags: "TagA".to_string(),
            keys: "KeyA".to_string(),
            // 4 条 → 4 队列各 1 条（batch=1 时一批一条，判定序列确定）。
            count: 4,
        };
        op_producer::run(broker, &opts).expect("发送应成功");
    }

    fn consumer_opts(failed_half: &str) -> ConsumerOptions {
        parse_args(&args(&[
            "-g", "operationConsumer", "-t", "OperationTopic", "-s", "TagA", "-f", failed_half,
        ]))
        .expect("参数应解析成功")
    }

    #[test]
    fn consumer_args_require_group_topic_and_flag() {
        assert!(parse_args(&args(&["-h"])).is_err());
        assert!(parse_args(&args(&["-g", "G", "-t", "T"])).is_err());
        // -s 可选，缺省 "*"（Java FilterAPI 空归一口径）。
        let opts = parse_args(&args(&["-g", "G", "-t", "T", "-f", "TrUe"])).expect("应成功");
        assert_eq!(opts.subscription, "*");
        assert!(opts.return_failed_half);
    }

    #[test]
    fn consumer_alternates_reconsume_later_when_flag_on() {
        let (broker, dir) = crate::example::test_broker("operation-consumer-half", 4);
        seed(&broker);
        // Java Consumer.java:57-60：偶次 RECONSUME_LATER。
        let statuses = run(&broker, &consumer_opts("true"), 1);
        assert_eq!(
            statuses,
            vec![
                ConsumeConcurrentlyStatus::ConsumeSuccess,
                ConsumeConcurrentlyStatus::ReconsumeLater,
                ConsumeConcurrentlyStatus::ConsumeSuccess,
                ConsumeConcurrentlyStatus::ReconsumeLater,
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn consumer_all_success_when_flag_off() {
        let (broker, dir) = crate::example::test_broker("operation-consumer-full", 4);
        seed(&broker);
        let statuses = run(&broker, &consumer_opts("false"), 1);
        assert_eq!(statuses.len(), 4, "只断言可达批数，不计时");
        assert!(
            statuses
                .iter()
                .all(|s| *s == ConsumeConcurrentlyStatus::ConsumeSuccess)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
