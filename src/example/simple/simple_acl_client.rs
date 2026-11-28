#![forbid(unsafe_code)]

//! ACL 三件套 —— 对齐 `org.apache.rocketmq.example.simple.AclClient`
//! （`rocketmq-all-4.9.2`，`AclClient.java:52-168`）。
//!
//! Java 要点：`main` 依次调 `producer()` / `pushConsumer()` / `pullConsumer()`
//! （:52-56）；`producer`（:58-79）：128 次循环发送
//! `Message("TopicTest", "TagA", "OrderID188", "Hello world")`；
//! `pushConsumer`（:81-100）：组 `please_rename_unique_group_name_5` +
//! `AllocateMessageQueueAveragely` + `FIRST` + `consumeTimestamp`
//! `"20180422221800"`（原文错格式注释照录）+ 并发监听器；
//! `pullConsumer`（:102-133）：组 `..._6`，逐队列 `pullBlockIfNotFound` 配
//! `OFFSE_TABLE`（:46）推进，`NO_NEW_MSG` 换队；`getAclRPCHook`（:165-167）
//! 由 `SessionCredentials("RocketMQ", "1234567")`（:46-48）装配。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `AclClientRpcHook` 只做身份装配：remoting 未落地，`run_*` 构造 hook
//!   后走进程内直连（签名/校验无远端对端，不触发）；
//! - `printBody`（:136-151）打印收敛为返回值（消息体 `Vec<String>`）。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::acl::acl_client_rpc_hook::AclClientRpcHook;
use crate::acl::session_credentials::SessionCredentials;
use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{
    DefaultMQPullConsumer, DefaultMQPushConsumer, PullStatus, ServiceState,
};
use crate::client::producer::{DefaultMQProducer, SendError, SendResult};
use crate::client::rebalance::{AllocateAveragely, ConsumeFromWhere, MessageQueue};
use crate::common::message::Message;

/// Java `ACL_ACCESS_KEY` / `ACL_SECRET_KEY`（`AclClient.java:46-48`）。
pub const ACL_ACCESS_KEY: &str = "RocketMQ";
/// Java `AclClient.java:48`。
pub const ACL_SECRET_KEY: &str = "1234567";

/// Java `getAclRPCHook()`（`AclClient.java:165-167`）。
pub fn acl_rpc_hook() -> AclClientRpcHook {
    AclClientRpcHook::new(SessionCredentials::new(ACL_ACCESS_KEY, ACL_SECRET_KEY))
}

/// 发送参数（Java `producer :58-79` 字面量为默认值）。
pub struct AclProducerOptions {
    pub group: String,
    pub topic: String,
    pub tag: String,
    pub key: String,
    pub count: usize,
}

impl Default for AclProducerOptions {
    fn default() -> Self {
        Self {
            group: "ProducerGroupName".to_string(),
            topic: "TopicTest".to_string(),
            tag: "TagA".to_string(),
            key: "OrderID188".to_string(),
            count: 128,
        }
    }
}

/// Java `producer()`（`AclClient.java:58-79`）：循环发送，返回逐条结果。
pub fn run_producer(
    broker: &Arc<InProcessBroker>,
    opts: &AclProducerOptions,
) -> Result<Vec<SendResult>, SendError> {
    let _hook = acl_rpc_hook();
    let producer = DefaultMQProducer::new(&opts.group, Arc::clone(broker));
    producer.start();
    let mut results = Vec::with_capacity(opts.count);
    for _ in 0..opts.count {
        // Java :61-66。
        let mut msg = Message::new(
            &opts.topic,
            Some(&opts.tag),
            Some(&opts.key),
            b"Hello world".to_vec(),
        );
        results.push(producer.send(&mut msg)?);
    }
    producer.shutdown();
    Ok(results)
}

/// Java `pushConsumer()`（`AclClient.java:81-100`）：订阅 + 常驻推送收敛为
/// 单轮扫全队列，返回监听器收到的消息体。
pub fn run_push(broker: &Arc<InProcessBroker>, group: &str, topic: &str) -> Vec<String> {
    let _hook = acl_rpc_hook();
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    // Java :81（显式 Averagely；内建缺省同策略，此处显式装配以对齐原文）。
    consumer.set_allocate_message_queue_strategy(Arc::new(AllocateAveragely));
    consumer.subscribe(topic, "*");
    // Java :83-85（错格式字面量照录；本树仅寄存，无格式门）。
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.set_consume_timestamp("20180422221800");
    consumer.update_topic_subscribe_info_when_subscription_changed(
        topic,
        crate::example::example_queues(broker, topic),
    );
    let collected: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let writer = Arc::clone(&collected);
    // Java :87-96（并发监听器；打印收敛为收集）。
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
    collected.lock().unwrap().clone()
}

/// 拉取汇总（Java `pullConsumer :102-133` 的逐队循环收敛）。
#[derive(Debug, Default)]
pub struct AclPullSummary {
    /// 逐队列拉回条数（`mq -> 条数`）。
    pub per_queue: Vec<(MessageQueue, usize)>,
    /// 累计拉回条数。
    pub total: usize,
}

/// Java `pullConsumer()`（`AclClient.java:102-133`）：逐队列
/// `pullBlockIfNotFound` 配内存位点表推进，`NO_NEW_MSG` 换队。
pub fn run_pull(
    broker: &Arc<InProcessBroker>,
    group: &str,
    topic: &str,
) -> Result<AclPullSummary, String> {
    let _hook = acl_rpc_hook();
    let consumer = DefaultMQPullConsumer::new(group, Arc::clone(broker));
    consumer.register_message_queue_listener(topic, Arc::new(|_, _, _| {}));
    consumer.start();
    let mqs = crate::example::example_queues(broker, topic);
    consumer.update_topic_subscribe_info(topic, mqs.clone());
    let mut summary = AclPullSummary::default();
    // Java OFFSE_TABLE（:46）+ SINGLE_MQ 标签循环（:111-131）。
    let mut offsets: BTreeMap<MessageQueue, i64> = BTreeMap::new();
    for mq in &mqs {
        let mut count = 0usize;
        loop {
            let offset = offsets.get(mq).copied().unwrap_or(0);
            let pulled = consumer.pull_block_if_not_found(mq, "*", offset, 32)?;
            offsets.insert(mq.clone(), pulled.next_begin_offset);
            count += pulled.msg_found_list.len();
            match pulled.pull_status {
                PullStatus::Found | PullStatus::NoMatchedMsg => {}
                // Java :118-129 `switch` 语义：`FOUND/NO_MATCHED_MSG/OFFSET_ILLEGAL`
                // 仅 `break` 出 switch（留在 `while` 内，用已前推的位点重拉）；
                // 唯 `NO_NEW_MSG`（:123-124 `break SINGLE_MQ`）换队。
                // Rust `match` 的空臂 = switch 的 `break`（留循环），`break` = 换队。
                // 位点在 `:116`（Java 同位）先写表后判态，OffsetIllegal 时用已前推
                // 位点重拉——与 Java 死磕同形；本演示位点表只前推不回退，正常路径
                // 首拉即 Found/NoNewMsg，不会触达持续 Illegal 的死转。
                PullStatus::OffsetIllegal => {}
                PullStatus::NoNewMsg => break,
            }
        }
        summary.per_queue.push((mq.clone(), count));
        summary.total += count;
    }
    consumer.shutdown();
    Ok(summary)
}

/// Java `main`（`AclClient.java:52-56`）：三件套依次执行。
#[derive(Debug)]
pub struct AclDemoSummary {
    pub sent: usize,
    pub push_received: usize,
    pub pull_total: usize,
}

pub fn run(broker: &Arc<InProcessBroker>, count: usize) -> Result<AclDemoSummary, String> {
    let opts = AclProducerOptions {
        count,
        ..AclProducerOptions::default()
    };
    let sent = run_producer(broker, &opts).map_err(|e| e.to_string())?.len();
    let push_received = run_push(broker, "please_rename_unique_group_name_5", &opts.topic).len();
    let pull_total = run_pull(broker, "please_rename_unique_group_name_6", &opts.topic)?.total;
    Ok(AclDemoSummary {
        sent,
        push_received,
        pull_total,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::producer::SendStatus;

    #[test]
    fn acl_three_roles_round_trip() {
        let (broker, dir) = crate::example::test_broker("simple-acl", 4);
        // 最小轮数（Java 128 次循环形状保留，见 `AclProducerOptions.count`）。
        let summary = run(&broker, 4).expect("ACL 三件套应成功");
        assert_eq!(summary.sent, 4);
        // push 与 pull 各自全量可达（不断言耗时）。
        assert_eq!(summary.push_received, 4);
        assert_eq!(summary.pull_total, 4);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn acl_hook_credentials_match_java() {
        let _hook = acl_rpc_hook();
        assert_eq!(ACL_ACCESS_KEY, "RocketMQ");
        assert_eq!(ACL_SECRET_KEY, "1234567");
        let creds = SessionCredentials::new(ACL_ACCESS_KEY, ACL_SECRET_KEY);
        assert_eq!(creds.access_key.as_deref(), Some(ACL_ACCESS_KEY));
        assert_eq!(creds.secret_key.as_deref(), Some(ACL_SECRET_KEY));
        let _ = SendStatus::SendOk;
    }
}
