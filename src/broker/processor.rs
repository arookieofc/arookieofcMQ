//! processor 包 —— 1:1 对齐 `org.apache.rocketmq.broker.processor`
//!
//! - `SendMessageProcessor` ↔ `SendMessageProcessor#sendMessage`
//! - `PullMessageProcessor` ↔ `PullMessageProcessor#processRequest`
//!
//! extFields 协议（Java 版 SEND_MESSAGE / PULL_MESSAGE 请求头字段，节选）：
//! SEND_MESSAGE: producerGroup / topic / queueId / sysFlag / bornTimestamp /
//!               flag / properties / reconsumeTimes / body(CRC)
//! PULL_MESSAGE: consumerGroup / topic / queueId / queueOffset / maxMsgNums /
//!               sysFlag / commitOffset / suspendTimeoutMillis / subExpression

use std::sync::Arc;

use crate::common::message::{MessageExt, MessageExtBrokerInner};
use crate::remoting::command::{RemotingCommand, ResponseCode};
use crate::store::commit_log::PutMessageStatus;
use crate::store::default_message_store::{DefaultMessageStore, GetMessageStatus};

/// broker 的处理器集合持有的共享存储（Java: BrokerController 字段注入 processor）
pub struct BrokerRequestContext {
    pub message_store: Arc<DefaultMessageStore>,
}

// ---------------------------------------------------------------------------
// SendMessageProcessor —— 对齐 org.apache.rocketmq.broker.processor.SendMessageProcessor
// ---------------------------------------------------------------------------

pub fn send_message_processor(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java: SendMessageRequestHeader 解码 extFields
    let topic = request.get_ext_field("topic").unwrap_or("").to_string();
    let queue_id: i32 = request
        .get_ext_field("queueId")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let producer_group = request.get_ext_field("producerGroup").unwrap_or("");
    let properties = request.get_ext_field("properties").unwrap_or("");
    let body = request.body.clone().unwrap_or_default();

    if topic.is_empty() || body.is_empty() {
        // Java: MESSAGE_ILLEGAL
        return RemotingCommand::create_response(ResponseCode::MessageIllegal, request.opaque);
    }

    // Java: msgCheck —— TopicValidator.validateTopic / isNotAllowedSendTopic
    // （SendMessageProcessor#msgCheck 原文顺序：validateTopic 先于系统 topic 判定）
    {
        let mut check = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        if !crate::common::topic_validator::validate_topic(&topic, &mut check)
            || crate::common::topic_validator::is_not_allowed_send_topic_with_response(
                &topic, &mut check,
            )
        {
            check.opaque = request.opaque;
            return check;
        }
    }

    // Java: 构造 MessageExtBrokerInner 交 store
    let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
    let mut ext = MessageExt::new(&topic, body, host);
    ext.queue_id = queue_id;
    // Java: MessageExt#setPropertiesString → 解析属性串
    for (k, v) in parse_property_string(properties) {
        ext.message.set_property(&k, &v);
    }
    let _ = producer_group;
    let mut inner = MessageExtBrokerInner::from_ext(ext);

    // Java: sendMessage → msgCheck → store.putMessage → handlePutMessageResult
    let result = ctx.message_store.put_message(&mut inner);
    // reput 分发（Java: ReputMessageService 异步；std-only 同步 stand-in）
    ctx.message_store.dispatch_commit_log();

    match result.status {
        PutMessageStatus::Ok => {
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            // Java: SendMessageResponseHeader: msgId / queueId / queueOffset /
            //       transactionId / msgRegionId
            resp.set_ext_field("queueId", &queue_id.to_string());
            resp.set_ext_field(
                "queueOffset",
                &inner.message_ext.queue_offset.to_string(),
            );
            resp.set_ext_field(
                "msgId",
                inner
                    .message_ext
                    .message
                    .properties
                    .get(crate::common::message::message_const::PROPERTY_UNIQ_KEY)
                    .map(|s| s.as_str())
                    .unwrap_or(""),
            );
            resp
        }
        PutMessageStatus::MessageSizeExceeded => {
            RemotingCommand::create_response(ResponseCode::MessageIllegal, request.opaque)
        }
        _ => RemotingCommand::create_response(ResponseCode::SystemError, request.opaque),
    }
}

// ---------------------------------------------------------------------------
// PullMessageProcessor —— 对齐 org.apache.rocketmq.broker.processor.PullMessageProcessor
// ---------------------------------------------------------------------------

pub fn pull_message_processor(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java: PullMessageRequestHeader
    let topic = request.get_ext_field("topic").unwrap_or("");
    let queue_id: i32 = request
        .get_ext_field("queueId")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let queue_offset: i64 = request
        .get_ext_field("queueOffset")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let max_msg_nums: u32 = request
        .get_ext_field("maxMsgNums")
        .and_then(|s| s.parse().ok())
        .unwrap_or(32);

    let result = ctx
        .message_store
        .get_message(topic, queue_id, queue_offset, max_msg_nums);

    // Java: PullMessageProcessor#processRequest 的响应码映射
    let code = match result.status {
        GetMessageStatus::Found => ResponseCode::Success,
        GetMessageStatus::NoMatchedMessage => ResponseCode::SubscriptionNotExist, // Java: NO_MATCHED_MSG
        GetMessageStatus::NoMessageInQueue => ResponseCode::NoMessage,           // Java: NO_NEW_MSG 语义
        GetMessageStatus::OffsetOverflowBadly
        | GetMessageStatus::OffsetOverflowOne => ResponseCode::SystemError, // Java: OFFSET_OVERFLOW_*
        GetMessageStatus::OffsetTooSmall => ResponseCode::SystemError,      // Java: OFFSET_TOO_SMALL
    };
    let mut resp = RemotingCommand::create_response(code, request.opaque);
    // Java: PullMessageResponseHeader: suggestWhichBrokerId / nextBeginOffset /
    //       minOffset / maxOffset / msgCount
    resp.set_ext_field("nextBeginOffset", &result.next_begin_offset.to_string());
    resp.set_ext_field("minOffset", &result.min_offset.to_string());
    resp.set_ext_field("maxOffset", &result.max_offset.to_string());
    resp.set_ext_field("msgCount", &result.msg_found_list.len().to_string());

    // Java: 消息体编码 —— 逐条 MessageDecoder.encode 后串接
    if !result.msg_found_list.is_empty() {
        let mut body = Vec::new();
        for ext in &result.msg_found_list {
            let inner = MessageExtBrokerInner {
                message_ext: ext.clone(),
                bytes_props: crate::common::message::encode_properties(&ext.message.properties),
                tags_code: 0,
                wait_store_msg_ok: true,
            };
            body.extend_from_slice(&crate::common::message::MessageDecoder::encode(&inner));
        }
        resp.body = Some(body);
    }
    resp
}

/// Java: MessageExt#properties 解析 —— "k1\u0001v1\u0002k2\u0001v2" → pairs
fn parse_property_string(s: &str) -> Vec<(String, String)> {
    s.split('\u{0002}')
        .filter(|e| !e.is_empty())
        .filter_map(|e| {
            let mut parts = e.splitn(2, '\u{0001}');
            match (parts.next(), parts.next()) {
                (Some(k), Some(v)) if !k.is_empty() => Some((k.to_string(), v.to_string())),
                _ => None,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remoting::command::RequestCode;
    use crate::store::commit_log::MessageStoreConfig;
    use std::path::PathBuf;

    fn ctx(name: &str) -> (Arc<BrokerRequestContext>, PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_proc_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            max_message_size: 1024 * 1024 * 4,
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        (Arc::new(BrokerRequestContext { message_store: Arc::new(store) }), dir)
    }

    fn send_request(topic: &str, queue_id: i32, body: &[u8]) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::SendMessage);
        req.set_ext_field("topic", topic);
        req.set_ext_field("queueId", &queue_id.to_string());
        req.set_ext_field("producerGroup", "PG_TEST");
        req.body = Some(body.to_vec());
        req
    }

    #[test]
    fn send_then_pull_over_protocol() {
        let (ctx, dir) = ctx("e2e");
        // 生产 2 条
        for i in 0..2 {
            let req = send_request("TopicP", 0, format!("hello-{}", i).as_bytes());
            let resp = send_message_processor(&ctx, &req);
            assert_eq!(resp.code, ResponseCode::Success as i32);
        }
        // 拉取
        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("topic", "TopicP");
        pull.set_ext_field("queueId", "0");
        pull.set_ext_field("queueOffset", "0");
        pull.set_ext_field("maxMsgNums", "10");
        let resp = pull_message_processor(&ctx, &pull);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.get_ext_field("msgCount"), Some("2"));
        assert_eq!(resp.get_ext_field("nextBeginOffset"), Some("2"));
        let body = resp.body.expect("拉取必须带消息体");
        // 首条消息 body 验证：TOTALSIZE 头 + 解码
        let first_len =
            i32::from_be_bytes(body[0..4].try_into().unwrap()) as usize;
        let first = crate::common::message::MessageDecoder::decode(&body[..first_len]).unwrap();
        assert_eq!(first.body, b"hello-0");
        assert_eq!(first.topic, "TopicP");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn send_illegal_message_rejected() {
        let (ctx, dir) = ctx("illegal");
        let req = send_request("", 0, b"x"); // 空 topic
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::MessageIllegal as i32);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: msgCheck —— TopicValidator 校验拒绝（非法字符 SYSTEM_ERROR /
    /// SCHEDULE_TOPIC_XXXX NO_PERMISSION）
    #[test]
    fn send_message_rejects_invalid_topic() {
        let (ctx, dir) = ctx("topic_reject");
        let req = send_request("bad$topic", 0, b"x");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert!(resp.remark.unwrap().contains("illegal characters"));

        let sched = send_request("SCHEDULE_TOPIC_XXXX", 0, b"x");
        let resp2 = send_message_processor(&ctx, &sched);
        assert_eq!(resp2.code, ResponseCode::NoPermission as i32);
        assert!(resp2.remark.unwrap().contains("is forbidden"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn pull_empty_queue_returns_no_message() {
        let (ctx, dir) = ctx("empty");
        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("topic", "NoMsgTopic");
        pull.set_ext_field("queueId", "0");
        pull.set_ext_field("queueOffset", "0");
        let resp = pull_message_processor(&ctx, &pull);
        assert_eq!(resp.code, ResponseCode::NoMessage as i32);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: SendMessageProcessor#sendMessage —— producer 在 properties 串里带
    /// DELAY=n（MessageClientExt.setDelayTimeLevel），broker 解析进消息属性，
    /// CommitLog putMessage 的 Delay Delivery 改写接管：
    /// 消息落盘进 SCHEDULE_TOPIC_XXXX/queueId=n-1，而非原 topic。
    #[test]
    fn send_delayed_message_lands_in_schedule_topic() {
        let (ctx, dir) = ctx("delay");
        let mut req = send_request("RealTopic", 3, b"delayed-via-network");
        // Java: properties 串格式 "DELAY\u00013\u0002"（messageProperties2String）
        req.set_ext_field("properties", "DELAY\u{0001}2");

        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);

        // 原 topic 不可拉（消息在 SCHEDULE topic 里）
        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("topic", "RealTopic");
        pull.set_ext_field("queueId", "3");
        pull.set_ext_field("queueOffset", "0");
        let resp2 = pull_message_processor(&ctx, &pull);
        assert_eq!(resp2.code, ResponseCode::NoMessage as i32, "原 topic 空");

        // SCHEDULE topic 对应 level 队列可拉（delayLevel2QueueId(2)=1）
        let mut spull = RemotingCommand::create_request(RequestCode::PullMessage);
        spull.set_ext_field("topic", "SCHEDULE_TOPIC_XXXX");
        spull.set_ext_field("queueId", "1");
        spull.set_ext_field("queueOffset", "0");
        let sresp = pull_message_processor(&ctx, &spull);
        assert_eq!(sresp.code, ResponseCode::Success as i32);
        let body = sresp.body.expect("SCHEDULE 消息体必须存在");
        let len = i32::from_be_bytes(body[0..4].try_into().unwrap()) as usize;
        let dm = crate::common::message::MessageDecoder::decode(&body[..len]).unwrap();
        assert_eq!(dm.topic, "SCHEDULE_TOPIC_XXXX");
        assert_eq!(dm.queue_id, 1);
        // REAL_TOPIC/REAL_QID 备份属性随消息落盘
        assert_eq!(
            dm.properties.get(crate::common::message::message_const::PROPERTY_REAL_TOPIC),
            Some(&"RealTopic".to_string())
        );
        assert_eq!(
            dm.properties.get(crate::common::message::message_const::PROPERTY_REAL_QUEUE_ID),
            Some(&"3".to_string())
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
