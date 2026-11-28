#![forbid(unsafe_code)]

//! 推送消费 —— 对齐
//! `org.apache.rocketmq.example.openmessaging.SimplePushConsumer`
//! （`rocketmq-all-4.9.2`，`SimplePushConsumer.java:27-55`）。
//!
//! Java 要点：`createPushConsumer(KV CONSUMER_ID="OMS_CONSUMER")`（:31-32）→
//! 接入点 `startup()`（:34）→ `Runtime.addShutdownHook`（:37-43，内
//! `consumer.shutdown + messagingAccessPoint.shutdown`）→
//! `attachQueue("OMS_HELLO_TOPIC", MessageListener)`（:45，内
//! `MESSAGE_ID` 打印 + `context.ack()` `:48-49`）→ `startup()`（:53）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - 硬编码 URL（`:29-30`）删除，改为 `url` 形参注入（broker 显式入参）；
//! - `addShutdownHook`（:37-43）删除：演示由调用方显式 `shutdown`
//!  （常驻进程假设不移植）；
//! - 常驻推送收敛为“发一条 → 挂载 → 读回分发”单轮 `run`（`consume_single`
///!   经 `MessageListener` 当场执行，`consumer.rs:709`），由调用方决定是否循环。

use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::PullStatus;
use crate::openmessaging::access_point::get_messaging_access_point;
use crate::openmessaging::api::{
    KeyValue, ListenerContext, MessageFactory, MessageListener, OMSBuiltinKeys, OmsError,
    OmsMessagingAccessPoint, OmsProducer, OmsPushConsumer, ServiceLifecycle,
};
use crate::openmessaging::domain::BytesMessageImpl;

/// 记录 + 确认的监听器（Java `:47-49` 打印 + `ack` 形状）。
struct AckRecorder {
    seen: Mutex<Vec<Vec<u8>>>,
}

impl MessageListener for AckRecorder {
    fn on_received(&self, message: BytesMessageImpl, context: &mut ListenerContext) {
        self.seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(message.body().to_vec());
        context.ack();
    }
}

/// 发一条再经 push 面分发，返回分发状态
/// （Java `:48-49` 的 `ack` 收敛为 `"CONSUME_SUCCESS"`，`consumer.rs:709`）。
pub fn run(broker: &Arc<InProcessBroker>, url: &str, queue: &str) -> Result<String, OmsError> {
    let access_point = get_messaging_access_point(url, Arc::clone(broker))?;
    access_point.startup();
    // 先发一条（push 演示自举；Java 本文件无发送，测试自给形状收敛于此）。
    let mut producer = access_point.create_producer()?;
    producer.startup()?;
    let mut msg = producer.create_bytes_message(queue, b"OMS_HELLO_BODY".to_vec());
    producer.send(&mut msg)?;
    producer.shutdown();
    // Java `:31-32/:45/:53` 建消费者 + 挂载 + 启动。
    let mut consumer_kv = KeyValue::new();
    consumer_kv.put(OMSBuiltinKeys::CONSUMER_ID, "OMS_CONSUMER");
    let mut consumer = access_point.create_push_consumer_with(&consumer_kv)?;
    let listener = Arc::new(AckRecorder {
        seen: Mutex::new(Vec::new()),
    });
    consumer.attach_queue(queue, listener);
    // 进程内路由调用方喂入（`start_checked` 的路由门，`consumer.rs:1795-1800`）。
    consumer
        .inner_consumer()
        .update_topic_subscribe_info_when_subscription_changed(
            queue,
            crate::example::example_queues(broker, queue),
        );
    consumer.startup()?;
    // 单轮读回并分发（常驻推送的调用方驱动收敛）。
    let mut status: Option<String> = None;
    for queue_id in 0..broker.read_queue_num() as i32 {
        let pulled = broker.get_message(queue, queue_id, 0, 32);
        if pulled.pull_status == PullStatus::Found && !pulled.msg_found_list.is_empty() {
            status = Some(consumer.consume_single(&pulled.msg_found_list[0])?);
            break;
        }
    }
    consumer.shutdown();
    access_point.shutdown();
    status.ok_or_else(|| OmsError::runtime("push consumer found no message to dispatch"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simple_push_consumer_dispatches_with_ack() {
        let (broker, dir) = crate::example::test_broker("oms-simple-push", 4);
        let status = run(
            &broker,
            "oms:rocketmq://localhost:9876/default:default",
            "OMS_HELLO_TOPIC",
        )
        .expect("OMS 推送应成功");
        // 只断言可达/ack 状态（`ack` → SUCCESS），不断言耗时。
        assert_eq!(status, "CONSUME_SUCCESS");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
