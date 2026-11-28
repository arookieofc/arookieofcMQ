#![forbid(unsafe_code)]

//! 命名空间拉消费 —— 对齐
//! `org.apache.rocketmq.example.namespace.PullConsumerWithNamespace`
//! （`rocketmq-all-4.9.2`，`PullConsumerWithNamespace.java:30-88`）。
//!
//! Java 要点：`new DefaultMQPullConsumer("InstanceTest", "cidTest")`（:31）→
//! `setNamesrvAddr`（:32）→ `start()`（:33）→
//! `fetchSubscribeMessageQueues("topicTest")`（:35）→ 逐队列 `SINGLE_MQ`
//! 循环（:38-62）：`pullBlockIfNotFound(mq, null, offset, 32)`（:41-42）→
//! 记位点（:45）→ `FOUND` 处理（:47-48）/ `NO_NEW_MSG` 跳出（:52-53）→
//! `shutdown()`（:65）。位点表 `OFFSE_TABLE`（:28）+
//! `getMessageQueueOffset`（:68-75）/ `dealWithPullResult`（:77-83）/
//! `putMessageQueueOffset`（:85-87）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - 拉取消费者的命名空间只在构造首参出现（:31），Rust 侧
//!   `DefaultMQPullConsumer` 无命名空间字段（命名空间装配仅 producer
//!   selector 面，见 `producer.rs:580-582` 注记），此处 `group` 直传；
//! - `fetchSubscribeMessageQueues` 读内存路由（`consumer.rs:4262-4278` 注记），
//!   调用方（本 `run`）先经 `subscription_automatically` +
//!   `update_topic_subscribe_info` 登记路由；
//! - 长轮询 `pullBlockIfNotFound` 收敛为非阻塞 `pull` 到 `NoNewMsg` 即停
//!   （单轮可测形状；阻塞等待不断言）。

use std::collections::HashMap;
use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPullConsumer, PullResult, PullStatus};
use crate::common::message::MessageExt;

/// 拉取 `topic` 全队列一遍，返回全部 `FOUND` 消息
/// （Java `:77-83` 打印行收敛为返回值；位点表为局部 `HashMap`，
/// 对应 Java `:28` `OFFSE_TABLE` + `:68-75/:85-87` 读写）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    group: &str,
    topic: &str,
    max_nums: i32,
) -> Vec<MessageExt> {
    let consumer = DefaultMQPullConsumer::new(group, Arc::clone(broker));
    consumer.start();
    // 路由登记（`fetchSubscribeMessageQueues` 内存表约定）。
    consumer.subscription_automatically(topic);
    consumer.update_topic_subscribe_info(topic, crate::example::example_queues(broker, topic));
    let mqs = consumer
        .fetch_subscribe_message_queues(topic)
        .expect("路由已登记，应命中");
    // Java PullConsumerWithNamespace.java:28 位点表。
    let mut offsets: HashMap<(String, i32), i64> = HashMap::new();
    let mut out = Vec::new();
    for mq in &mqs {
        loop {
            let offset = *offsets.get(&(mq.topic.clone(), mq.queue_id)).unwrap_or(&0);
            let pulled: PullResult = consumer
                .pull(mq, "*", offset, max_nums)
                .expect("进程内拉取应成功");
            // Java :45（putMessageQueueOffset :85-87）。
            offsets.insert((mq.topic.clone(), mq.queue_id), pulled.next_begin_offset);
            match pulled.pull_status {
                PullStatus::Found => out.extend(deal_with_pull_result(&pulled)),
                PullStatus::NoMatchedMsg => {}
                // Java :52-53（NO_NEW_MSG 跳出 SINGLE_MQ）；其余回码同样结束本队列。
                _ => break,
            }
        }
    }
    consumer.shutdown();
    out
}

/// Java `dealWithPullResult`（:77-83）：空表直接返回，否则逐条处理；
/// 此处收敛为返回列表（打印收敛为返回值）。
fn deal_with_pull_result(pulled: &PullResult) -> Vec<MessageExt> {
    pulled.msg_found_list.clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::namespace::producer;

    #[test]
    fn pull_consumer_with_namespace_drains_all_queues() {
        let (broker, dir) = crate::example::test_broker("namespace-pull", 4);
        producer::run(&broker, "InstanceTest", "pidTest", "topicTest", "tagTest", 3)
            .expect("发送应成功");
        let msgs = run(&broker, "cidTest", "topicTest", 32);
        // 不断言耗时，只断言全队列可达/可拉回。
        assert_eq!(msgs.len(), 3);
        for m in &msgs {
            assert_eq!(m.message.topic, "topicTest");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
