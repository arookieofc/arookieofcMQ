#![forbid(unsafe_code)]

//! 拉取消费 —— 对齐
//! `org.apache.rocketmq.example.openmessaging.SimplePullConsumer`
//! （`rocketmq-all-4.9.2`，`SimplePullConsumer.java:28-75`）。
//!
//! Java 要点：`getMessagingAccessPoint`（:30-31）→ 双 `startup()`（:32/:39）→
//! `createProducer/createPullConsumer(CONSUMER_ID="OMS_CONSUMER")`（:34/:36-37）→
//! 生产者 `startup/send/shutdown` 先发一条（:44-48）→
//! `attachQueue(queueName)`（:50）→ 消费者 `startup()`（:52）→
//! `while(!stop)` 内 `receive()`（:58）→ 非空取 `MESSAGE_ID`（:61）→
//! `ack(msgId)`（:62）→ 与发送结果比对命中即停（:64-67），空即打印后继续
//! （:69-71）→ 双 `shutdown()`（:73-74）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - 硬编码 URL（`:31`）删除，改为 `url` 形参注入（broker 显式入参）；
//! - `Runtime shutdownHook` 本演示无（Java 本文件亦无；push 面照抄删除）；
//! - 后台拉取调度（`MQPullConsumerScheduleService`）收敛为调用方驱动
//!   `pull_once` 扫全队列（`consumer.rs:500`），`while(!stop)` 收敛为
//!   有界扫一遍（不断言耗时）；
//! - 比对键：`MESSAGE_ID` 系头为空时取 `UNIQ_KEY` 用户头
//!   （`example/mod.rs` openmessaging 注记；`ack` 仍用原始系头值）。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::common::message::message_const::PROPERTY_UNIQ_KEY;
use crate::openmessaging::access_point::get_messaging_access_point;
use crate::openmessaging::api::{
    BuiltinKeys, KeyValue, MessageFactory, OMSBuiltinKeys, OmsError, OmsMessagingAccessPoint,
    OmsPullConsumer, OmsProducer, ServiceLifecycle,
};

/// 先发一条再挂载拉取，返回命中的 `MESSAGE_ID`
/// （Java `:64-67` 比对即停形状；未命中即 `Err`）。
pub fn run(broker: &Arc<InProcessBroker>, url: &str, queue: &str) -> Result<String, OmsError> {
    let access_point = get_messaging_access_point(url, Arc::clone(broker))?;
    access_point.startup();
    let mut producer = access_point.create_producer()?;
    let mut consumer_kv = KeyValue::new();
    consumer_kv.put(OMSBuiltinKeys::CONSUMER_ID, "OMS_CONSUMER");
    let mut consumer = access_point.create_pull_consumer_with(&consumer_kv)?;
    // Java `:39` 第二次 `startup()`（空实现，同形保留）。
    access_point.startup();
    // Java `:44-48` 先发一条。
    producer.startup()?;
    let mut msg = producer.create_bytes_message(queue, b"Hello Open Messaging".to_vec());
    let send_result = producer.send(&mut msg)?;
    producer.shutdown();
    let target_id = send_result.message_id().to_string();
    // Java `:50/:52` 挂载 + 启动。
    consumer.attach_queue(queue);
    consumer.startup()?;
    // 调用方驱动拉取（后台调度收敛，见文件注记）。
    for queue_id in 0..broker.read_queue_num() as i32 {
        consumer.pull_once(queue, queue_id);
    }
    // Java `:57-71` 有界版 `while(!stop)`：扫光缓存即返。
    let mut matched: Option<String> = None;
    loop {
        match consumer.receive() {
            Some(message) => {
                let raw_id = message
                    .sys_headers()
                    .get_string(BuiltinKeys::MESSAGE_ID)
                    .unwrap_or_default();
                consumer.ack(&raw_id);
                // 本树 `MessageExt` 无 msgId 内存字段，拉回 `msg_id` 为空
                // （`broker2client.rs:765-777 msg_uniq_id`）；唯一标识取
                // `UNIQ_KEY` 用户头（send 侧 `SendResult.msg_id` 即此串，
                // `in_process.rs:142-148`；转换透传见 `oms_util.rs:100-106`）。
                let cmp_id = if raw_id.is_empty() {
                    message
                        .user_headers()
                        .get_string(PROPERTY_UNIQ_KEY)
                        .unwrap_or_default()
                } else {
                    raw_id
                };
                if cmp_id.eq_ignore_ascii_case(&target_id) {
                    matched = Some(cmp_id);
                    break;
                }
            }
            None => break,
        }
    }
    consumer.shutdown();
    access_point.shutdown();
    matched.ok_or_else(|| OmsError::runtime("pull consumer did not receive the sent message"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simple_pull_consumer_receives_sent_message() {
        let (broker, dir) = crate::example::test_broker("oms-simple-pull", 4);
        let msg_id = run(
            &broker,
            "oms:rocketmq://localhost:9876/default:default",
            "TopicTest",
        )
        .expect("OMS 拉取应成功");
        // 只断言可达/可拉回（命中发送 ID 即比对成功），不断言耗时。
        assert!(!msg_id.is_empty());
        let mut total = 0;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("TopicTest", queue_id, 0, 32);
            if pulled.pull_status == crate::client::consumer::PullStatus::Found {
                total += pulled.msg_found_list.len();
            }
        }
        assert_eq!(total, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
