#![forbid(unsafe_code)]

//! 请求-应答的消费侧 —— 对齐 `org.apache.rocketmq.example.rpc.ResponseConsumer`
//! （`rocketmq-all-4.9.2`，`ResponseConsumer.java:36-73`）。
//!
//! Java 要点：建回执 producer 并 `start()`（:42-43）→ 建 push consumer（:46）→
//! `setConsumeFromWhere(LAST)`（:47）→ `setPullTimeDelayMillsWhenException(0)`
//! （:50）→ 注册 `MessageListenerConcurrently`（:52-72：取 `REPLY_TO`（:59）、
//! `MessageUtil.createReplyMessage` 组回执（:61）、`replyProducer.send(reply, 3000)`
//! （:64））→ `subscribe("RequestTopic", "*")`（:70）→ `start()`（:71）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `MessageUtil.createReplyMessage`（`client/utils/MessageUtil.java:23-47`）要求
//!   请求带 `PROPERTY_CLUSTER`（否则抛 `CREATE_REPLY_MESSAGE_EXCEPTION`）；进程内
//!   无 cluster 概念，`create_reply_message` 直接取 `reply_topic` 形参组装，
//!   仍复制 `CORRELATION_ID / REPLY_TO_CLIENT / TTL` 三属性（`:32-35` 同形）。
//! - `setPullTimeDelayMillsWhenException(0L)`（:50）是拉取异常退避调参，
//!   进程内直拉无退避语义，此处省略（注记备查）。
//! - Java 常驻监听（:71 后不返回）收敛为调用方驱动的 `max_rounds` 轮询 `run`，
//!   返回发出回执数；测试只跑最小轮数。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::PullStatus;
use crate::client::producer::{DefaultMQProducer, RequestFutureTable};
use crate::common::message::{Message, MessageExt, message_const};

/// `MessageUtil.createReplyMessage` 的进程内投影（见模块注记的 cluster 偏差）。
pub fn create_reply_message(
    request: &MessageExt,
    reply_topic: &str,
    body: &[u8],
) -> Message {
    let mut reply = Message::new(reply_topic, None, None, body.to_vec());
    // Java `MessageUtil.java:32-35`（`cluster` 分支缺失即抛，此处由调用方给 topic）。
    for key in [
        message_const::PROPERTY_CORRELATION_ID,
        message_const::PROPERTY_MESSAGE_REPLY_TO_CLIENT,
        message_const::PROPERTY_MESSAGE_TTL,
    ] {
        if let Some(v) = request.message.get_property(key).cloned() {
            reply.put_property(key, &v);
        }
    }
    reply
}

/// 轮询 `request_topic` 全队列并逐条回执，返回发出回执数。
///
/// 每条请求：组回执（`create_reply_message`）→ `send(reply, 3000)`（Java `:64`）→
/// 经 `RequestFutureTable::wake_with_reply` 唤醒 request 侧 future
/// （326 `receiveReplyMessage` 的进程内 stand-in，见 `example/mod.rs`）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    request_topic: &str,
    reply_topic: &str,
    consumer_group: &str,
    producer_group: &str,
    reply_body: &[u8],
    max_rounds: usize,
) -> usize {
    let _ = consumer_group;
    let reply_producer = DefaultMQProducer::new(producer_group, Arc::clone(broker));
    reply_producer.start();
    let mut offsets: HashMap<i32, i64> = HashMap::new();
    let mut sent = 0usize;
    for _ in 0..max_rounds {
        let mut progress = false;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let offset = offsets.get(&queue_id).copied().unwrap_or(0);
            let pulled = broker.get_message(request_topic, queue_id, offset, 32);
            if pulled.pull_status == PullStatus::Found && !pulled.msg_found_list.is_empty() {
                progress = true;
                for msg in &pulled.msg_found_list {
                    let mut reply = create_reply_message(msg, reply_topic, reply_body);
                    if reply_producer.send_with_timeout(&mut reply, 3000).is_ok() {
                        sent += 1;
                        // 326 投递的进程内等价：按 CORRELATION_ID 唤醒等待中的 request。
                        if let Some(cid) =
                            msg.message.get_property(message_const::PROPERTY_CORRELATION_ID)
                        {
                            let _ =
                                RequestFutureTable::wake_with_reply(cid, reply.clone());
                        }
                    }
                }
                offsets.insert(queue_id, pulled.next_begin_offset);
            }
        }
        if sent > 0 {
            break;
        }
        if !progress {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    reply_producer.shutdown();
    sent
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 回执可达：预置一条带 CORRELATION_ID 的请求，单轮 `run` 后回执
    /// 落到 reply topic 且三属性透传。
    #[test]
    fn reply_lands_on_reply_topic() {
        let (broker, dir) = crate::example::test_broker("rpc-response", 4);
        let seeder = DefaultMQProducer::new("seed-group", Arc::clone(&broker));
        seeder.start();
        let mut req = Message::new("RequestTopic", Some(""), None, b"Hello world".to_vec());
        seeder.prepare_send_request(&mut req, 3000);
        let cid = req
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .cloned()
            .expect("prepare 应注入 CORRELATION_ID");
        seeder.send(&mut req).expect("请求应发送成功");
        seeder.shutdown();

        let sent = run(
            &broker,
            "RequestTopic",
            "REPLY_TOPIC_IN_PROCESS",
            "please_rename_unique_group_name",
            "please_rename_unique_group_name",
            b"reply message contents.",
            50,
        );
        assert_eq!(sent, 1);

        let mut bodies: Vec<(String, String)> = Vec::new();
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("REPLY_TOPIC_IN_PROCESS", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                for m in &pulled.msg_found_list {
                    bodies.push((
                        String::from_utf8(m.message.body.clone()).unwrap(),
                        m.message
                            .get_property(message_const::PROPERTY_CORRELATION_ID)
                            .cloned()
                            .unwrap_or_default(),
                    ));
                }
            }
        }
        assert_eq!(bodies, vec![("reply message contents.".to_string(), cid)]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
