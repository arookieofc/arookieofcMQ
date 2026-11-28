#![forbid(unsafe_code)]

//! 请求-应答的消费侧 —— 对齐 `org.apache.rocketmq.example.rpc.ResponseConsumer`
//! （`rocketmq-all-4.9.2`，`ResponseConsumer.java:36-73`）。
//!
//! Java 要点：建回执 producer 并 `start()`（:42-43）→ 建 push consumer（:46）→
//! `setConsumeFromWhere(LAST)`（:47）→ `setPullTimeDelayMillsWhenException(0)`
//! （:50）→ 注册 `MessageListenerConcurrently`（:52-72：取 `REPLY_TO`（:59）、
//! `MessageUtil.createReplyMessage` 组回执（:62）、`replyProducer.send(reply, 3000)`
//! （:65））→ `subscribe("RequestTopic", "*")`（:75）→ `start()`（:76）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `MessageUtil.createReplyMessage`（`client/utils/MessageUtil.java:28-50`）要求
//!   请求带 `PROPERTY_CLUSTER`（缺失即抛 `MQClientException`，`:46`；`null` 请求
//!   抛 `:49`）；进程内 broker 不注 `CLUSTER`（Java 由 broker 侧
//!   `SendMessageProcessor.java:301` 注入），演示调用方在请求上预置该属性
//!   （见测试），`create_reply_message` 保留门控/抛错原文 + `getReplyTopic`
//!   推导（`MixAll.java:102-104`）+ `MSG_TYPE=reply` 标记（`:39`）；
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
use crate::common::mix_all;

/// `MessageUtil.createReplyMessage` 的进程内投影。
///
/// Java（`client/utils/MessageUtil.java:28-50`）：`null` 请求抛 `:49`
/// （Rust 以 `&` 引用排除空指针，保留缺 `CLUSTER` 分支）；取
/// `PROPERTY_CLUSTER`（`:31`）→ 缺失抛 `MQClientException`，错误原文
/// `:46`（此处以 `Err(String)` 承载同文）；成功分支 topic 取
/// `MixAll.getReplyTopic(cluster)`（`MixAll.java:102-104`），并置
/// `MSG_TYPE=reply`（`:39`）+ 透传 `CORRELATION_ID / REPLY_TO_CLIENT / TTL`
///（`:40-42`）。
pub fn create_reply_message(request: &MessageExt, body: &[u8]) -> Result<Message, String> {
    let cluster = request
        .message
        .get_property(message_const::PROPERTY_CLUSTER)
        .cloned()
        .ok_or_else(|| {
            format!(
                "create reply message fail, requestMessage error, property[{}] is null.",
                message_const::PROPERTY_CLUSTER
            )
        })?;
    let mut reply = Message::new(&mix_all::get_reply_topic(&cluster), None, None, body.to_vec());
    reply.put_property(
        message_const::PROPERTY_MESSAGE_TYPE,
        mix_all::REPLY_MESSAGE_FLAG,
    );
    for key in [
        message_const::PROPERTY_CORRELATION_ID,
        message_const::PROPERTY_MESSAGE_REPLY_TO_CLIENT,
        message_const::PROPERTY_MESSAGE_TTL,
    ] {
        if let Some(v) = request.message.get_property(key).cloned() {
            reply.put_property(key, &v);
        }
    }
    Ok(reply)
}

/// 轮询 `request_topic` 全队列并逐条回执，返回发出回执数。
///
/// 每条请求：组回执（`create_reply_message`，`Java :62`）→ `send(reply, 3000)`
///（Java `:65`）→ 经 `RequestFutureTable::wake_with_reply` 唤醒 request 侧 future
///（326 `receiveReplyMessage` 的进程内 stand-in，见 `example/mod.rs`）。
/// 缺 `CLUSTER` 的请求按 Java `:67-69`（catch 后继续下一条）跳过。
pub fn run(
    broker: &Arc<InProcessBroker>,
    request_topic: &str,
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
                    // Java `ResponseConsumer.java:67-69`：单条回执异常只打印栈后继续。
                    let mut reply = match create_reply_message(msg, reply_body) {
                        Ok(reply) => reply,
                        Err(_) => continue,
                    };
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

    /// 回执可达：预置一条带 `CORRELATION_ID` + `CLUSTER` 的请求（`CLUSTER` 为
    /// broker 侧 `SendMessageProcessor.java:301` 注入的演示侧预置），单轮 `run`
    /// 后回执落到推导 topic（`MixAll.java:102-104`）且三属性透传、`MSG_TYPE=reply`。
    #[test]
    fn reply_lands_on_reply_topic() {
        let (broker, dir) = crate::example::test_broker("rpc-response", 4);
        let seeder = DefaultMQProducer::new("seed-group", Arc::clone(&broker));
        seeder.start();
        let mut req = Message::new("RequestTopic", Some(""), None, b"Hello world".to_vec());
        seeder.prepare_send_request(&mut req, 3000);
        // 演示侧预置 `CLUSTER`（Java 由 broker 注入，`SendMessageProcessor.java:301`）。
        req.put_property(message_const::PROPERTY_CLUSTER, "TestCluster");
        let cid = req
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .cloned()
            .expect("prepare 应注入 CORRELATION_ID");
        seeder.send(&mut req).expect("请求应发送成功");
        seeder.shutdown();

        let sent = run(
            &broker,
            "RequestTopic",
            "please_rename_unique_group_name",
            "please_rename_unique_group_name",
            b"reply message contents.",
            50,
        );
        assert_eq!(sent, 1);

        // 回执 topic 由 `CLUSTER` 推导（Java `MixAll.java:102-104`）。
        let derived = mix_all::get_reply_topic("TestCluster");
        assert_eq!(derived, "TestCluster_REPLY_TOPIC");
        let mut bodies: Vec<(String, String, String)> = Vec::new();
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message(&derived, queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                for m in &pulled.msg_found_list {
                    bodies.push((
                        String::from_utf8(m.message.body.clone()).unwrap(),
                        m.message
                            .get_property(message_const::PROPERTY_CORRELATION_ID)
                            .cloned()
                            .unwrap_or_default(),
                        m.message
                            .get_property(message_const::PROPERTY_MESSAGE_TYPE)
                            .cloned()
                            .unwrap_or_default(),
                    ));
                }
            }
        }
        assert_eq!(
            bodies,
            vec![(
                "reply message contents.".to_string(),
                cid,
                mix_all::REPLY_MESSAGE_FLAG.to_string()
            )]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 缺 `CLUSTER` 的请求：`create_reply_message` 返回 Java `:46` 原文错误。
    #[test]
    fn reply_without_cluster_returns_java_error_text() {
        let mut req = MessageExt::new(
            "RequestTopic",
            b"Hello world".to_vec(),
            std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 0),
        );
        req.message
            .put_property(message_const::PROPERTY_CORRELATION_ID, "cid-1");
        let err = create_reply_message(&req, b"reply").expect_err("缺 CLUSTER 应失败");
        assert_eq!(
            err,
            "create reply message fail, requestMessage error, property[CLUSTER] is null."
        );
    }
}
