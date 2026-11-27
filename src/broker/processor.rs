//! processor 包 —— 1:1 对齐 `org.apache.rocketmq.broker.processor`
//!
//! - `SendMessageProcessor` ↔ `SendMessageProcessor#sendMessage`
//! - `PullMessageProcessor` ↔ `PullMessageProcessor#processRequest`
//! - `EndTransactionProcessor` ↔ `EndTransactionProcessor#processRequest`
//!   （`RequestCode#END_TRANSACTION`=37，producer 一最大 oneway；
//!   `send_message_processor` 透传 `sysFlag`，PREPARED 半消息经
//!   `CommitLog#putMessage` 改写进 half topic）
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
use crate::store::transaction::{EndTransactionRequestHeader, TransactionalMessageService};

/// broker 的处理器集合持有的共享存储（Java: BrokerController 字段注入 processor）
pub struct BrokerRequestContext {
    pub message_store: Arc<DefaultMessageStore>,
    /// Java: `BrokerConfig#rejectTransactionMessage`（默认 false）——
    /// send 侧 `TRAN_MSG` 消息的 `isRejectTransactionMessage()` 判定开关
    /// （SendMessageProcessor 316-322 行 → `NO_PERMISSION`）。
    pub reject_transaction_message: bool,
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
    // Java: SendMessageRequestHeader#sysFlag → MessageExt#sysFlag
    // （事务 PREPARED 位经此透传，CommitLog prologue 改写进 half topic；
    //  此前恒 0 导致 TRAN_MSG 半消息无法入库）
    ext.sys_flag = request
        .get_ext_field("sysFlag")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    // Java: MessageExt#setPropertiesString → 解析属性串
    for (k, v) in parse_property_string(properties) {
        ext.message.set_property(&k, &v);
    }
    // Java: SendMessageProcessor 侧把 producerGroup 注入 PGROUP 属性
    // （EndTransaction 的 checkPrepareMessage 按此校验生产者归属）
    if !producer_group.is_empty() {
        ext.message.set_property(
            crate::common::message::message_const::PROPERTY_PRODUCER_GROUP,
            producer_group,
        );
    }
    let mut inner = MessageExtBrokerInner::from_ext(ext);
    // 响应头 msgId 取 UNIQ_KEY（Java: SendMessageResponseHeader.msgId ←
    // AppendMessageResult.msgId；本项目无 msgId 字段，UNIQ_KEY 在属性串内
    // 随消息落盘，此处预读以便 prepare 分支（inner 被消费）同样可回填）。
    let uniq_key = inner
        .message_ext
        .message
        .properties
        .get(crate::common::message::message_const::PROPERTY_UNIQ_KEY)
        .cloned()
        .unwrap_or_default();

    // Java: SendMessageProcessor 314-326 行 —— `TRAN_MSG` 属性（`transFlag`）
    // 为 true 即事务半消息：reject 开关开 → NO_PERMISSION，否则走
    // `getTransactionalMessageService().asyncPrepareMessage`（半队列写）。
    // Java 两分支共用 `handlePutMessageResult`，此处同样共用下方的响应构造。
    let is_transaction = inner
        .message_ext
        .message
        .properties
        .get(crate::common::message::message_const::PROPERTY_TRANSACTION_PREPARED)
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if is_transaction {
        if ctx.reject_transaction_message {
            // Java 316-322 行原文 remark（含 broker 名占位；本项目 broker 名
            // 固定 "broker-a"，见 end_transaction_processor 同值）。
            let mut resp = RemotingCommand::create_response(ResponseCode::NoPermission, request.opaque);
            resp.remark = Some(
                "the broker[broker-a] sending transaction message is forbidden".to_string(),
            );
            return resp;
        }
        let svc = TransactionalMessageService::new(ctx.message_store.clone(), "broker-a");
        let r = svc.async_prepare_message(inner);
        // prepare 消费了 inner：响应所需的 queueOffset 取自回码
        //（`PutMessageResult.queue_offset` ↔ `AppendMessageResult.logicsOffset`）。
        return send_response(request, queue_id, &uniq_key, &r);
    } else {
        // Java: sendMessage → msgCheck → store.putMessage → handlePutMessageResult
        let r = ctx.message_store.put_message(&mut inner);
        // reput 分发（Java: ReputMessageService 异步；std-only 同步 stand-in）
        ctx.message_store.dispatch_commit_log();
        send_response(request, queue_id, &uniq_key, &r)
    }
}

/// send 响应构造（Java: `handlePutMessageResult` 的成功/失败映射；
/// 事务 prepare 与普通 put 共用）。
fn send_response(
    request: &RemotingCommand,
    queue_id: i32,
    uniq_key: &str,
    result: &crate::store::commit_log::PutMessageResult,
) -> RemotingCommand {
    match result.status {
        PutMessageStatus::Ok => {
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            // Java: SendMessageResponseHeader: msgId / queueId / queueOffset /
            //       transactionId / msgRegionId
            resp.set_ext_field("queueId", &queue_id.to_string());
            resp.set_ext_field(
                "queueOffset",
                &result.queue_offset.to_string(),
            );
            resp.set_ext_field("msgId", uniq_key);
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

// ---------------------------------------------------------------------------
// EndTransactionProcessor —— 对齐
// `org.apache.rocketmq.broker.processor.EndTransactionProcessor#processRequest`
// ---------------------------------------------------------------------------

/// Java: `EndTransactionProcessor#processRequest`（`END_TRANSACTION`=37）。
///
/// 分支矩阵（`fromTransactionCheck × commitOrRollback`，slave 守卫除外——
/// std-only 单机无 slave 角色；Java 原文第一占位为 channel 远端地址，
/// std-only 无 channel，以 `producerGroup` 代入，`RequestHeader` 用 Debug 格式，
/// `remark` 取 `request.remark`（None 记 `"null"`））：
/// - `fromCheck=true × NOT_TYPE`（未知值经 `checkFields` 已拒收，不可达，
///   兜底同 NOT 处理）→ warn `Check producer[group] transaction state, but it's`
///   `pending status.RequestHeader: hdr Remark: remark` 后返回 `null`
///   （broker 不动作，等下次回查；此处 oneway 下无响应帧，测试路径返回
///   `SUCCESS + remark` 表达“无动作”）；
/// - `fromCheck=true × COMMIT` → warn `Check producer[group] transaction state,`
///   `the producer commit the message.RequestHeader: hdr Remark: remark` 后继续
///   走 COMMIT 管道（`commitMessage` → `checkPrepareMessage` →
///   `endMessageTransaction` → `sendFinalMessage(putMessage)`；仅发送 `SUCCESS`
///   才 `deletePrepareMessage`（op REMOVETAG））；
/// - `fromCheck=true × ROLLBACK` → warn `Check producer[group] transaction state,`
///   `the producer rollback the message.RequestHeader: hdr Remark: remark` 后继续
///   走 ROLLBACK 管道（`rollbackMessage` → 通过校验才 `deletePrepareMessage`；
///   永不写新消息）；
/// - `fromCheck=false × NOT_TYPE`（未知值兜底同 NOT 处理）→ warn
///   `The producer[group] end transaction in sending message,  and it's pending`
///   `status.RequestHeader: hdr Remark: remark`（`sending message,` 后为两个空格，
///   与 Java 原文一致）后返回 `null`（同上映射为 `SUCCESS + remark`）；
/// - `fromCheck=false × COMMIT/ROLLBACK` → 静默走各自管道（无 warn）；
/// - 未知值 → `null`（同 NOT_TYPE 处理，`checkFields` 后实际不可达）。
///
/// `sendFinalMessage` 的 putMessage 状态映射（195-266 行）：
/// `PUT_OK/FLUSH_DISK_TIMEOUT/FLUSH_SLAVE_TIMEOUT/SLAVE_NOT_AVAILABLE` →
/// `SUCCESS`；`MESSAGE_ILLEGAL/PROPERTIES_SIZE_EXCEEDED` → `MESSAGE_ILLEGAL`；
/// `SERVICE_NOT_AVAILABLE` → 同名；其余 → `SYSTEM_ERROR`。
pub fn end_transaction_processor(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    use crate::common::message::message_sys_flag as flag;
    use crate::store::transaction::OperationResultCode;

    // Java: EndTransactionRequestHeader 解码（`decodeCommandCustomHeader` +
    // `checkFields()`；`@CFNotNull` 缺失/数值非法/`commitOrRollback field wrong`
    // 均抛 `RemotingCommandException` → Netty 层映射 SYSTEM_ERROR）。
    let header = match EndTransactionRequestHeader::from_ext_fields(&request.ext_fields) {
        Ok(h) => h,
        Err(remark) => {
            let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(remark);
            return resp;
        }
    };
    let tran_value = flag::get_transaction_value(header.commit_or_rollback);

    // Java 66-124 行：fromTransactionCheck × commitOrRollback 分支。
    // NOT_TYPE / 未知值 → null（无动作）。Java 的 `null` 在 oneway（END_TRANSACTION
    // 恒 oneway，见 `oneway_request_gets_no_response_frame`）下本就无回包；
    // 此处返回 SUCCESS + remark 以便调用方可观测，线上传输由 net.rs
    // `cmd.is_oneway()` 抑制（与 Java 线上行为一致）。
    // Java 的 `log.warn` 一律映射为 `eprintln!`（字符串逐字一致；第一占位
    // `parseChannelRemoteAddr` 在 std-only 无 channel，以 producerGroup 代入）。
    let remark_str = request.remark.as_deref().unwrap_or("null");
    if header.from_transaction_check {
        if tran_value == flag::TRANSACTION_COMMIT_TYPE {
            eprintln!("Check producer[{}] transaction state, the producer commit the message.RequestHeader: {:?} Remark: {}", header.producer_group, header, remark_str);
        } else if tran_value == flag::TRANSACTION_ROLLBACK_TYPE {
            eprintln!("Check producer[{}] transaction state, the producer rollback the message.RequestHeader: {:?} Remark: {}", header.producer_group, header, remark_str);
        } else {
            eprintln!("Check producer[{}] transaction state, but it's pending status.RequestHeader: {:?} Remark: {}", header.producer_group, header, remark_str);
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.remark = Some("pending status, broker takes no action".to_string());
            return resp;
        }
    } else if tran_value == flag::TRANSACTION_NOT_TYPE {
        // Java 99-107 行：非 check + NOT → warn（双空格逐字）+ null。
        eprintln!("The producer[{}] end transaction in sending message,  and it's pending status.RequestHeader: {:?} Remark: {}", header.producer_group, header, remark_str);
        let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        resp.remark = Some("pending status, broker takes no action".to_string());
        return resp;
    } else if tran_value == flag::TRANSACTION_ROLLBACK_TYPE {
        // Java 113-120 行：非 check + ROLLBACK → warn（逗号后单空格，
        // 无 pending 文案）后落穿走 ROLLBACK 管道；COMMIT（109-111 行）静默落穿。
        // 未知值 checkFields 已拒收（SYSTEM_ERROR），此处只有三值。
        eprintln!("The producer[{}] end transaction in sending message, rollback the message.RequestHeader: {:?} Remark: {}", header.producer_group, header, remark_str);
    }

    // Java: transactionalMessageService.commitMessage/rollbackMessage(header)
    // → OperationResult（仅做 getHalfMessageByOffset 定位）
    let svc = TransactionalMessageService::new(ctx.message_store.clone(), "broker-a");
    let op_result = if tran_value == flag::TRANSACTION_COMMIT_TYPE {
        svc.commit_message(&header)
    } else {
        svc.rollback_message(&header)
    };
    if op_result.code != OperationResultCode::Success {
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = op_result.remark.or(Some(
            "Find prepared transaction message failed".to_string(),
        ));
        return resp;
    }
    let prepare = op_result.prepare_message.clone();

    // Java 129 行：checkPrepareMessage（producerGroup / tranStateTableOffset /
    // commitLogOffset 三项 + 非空），失败直接返回 SYSTEM_ERROR。
    if let Some(remark) =
        TransactionalMessageService::check_prepare_message(prepare.as_ref(), &header)
    {
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some(remark);
        return resp;
    }
    let half_msg = prepare.expect("check passed implies prepare_message present");

    if tran_value == flag::TRANSACTION_COMMIT_TYPE {
        // Java 126-144 行 COMMIT 管道：endMessageTransaction → 调用方五步
        // （sysFlag 重置/offset 回填/TRAN_MSG 清除已内聚于
        // `end_message_transaction`）→ sendFinalMessage。
        let restored =
            TransactionalMessageService::end_message_transaction(&half_msg, &header);
        let send_result = svc.bridge.put_message_return_result(restored);
        let code = match send_result.status {
            PutMessageStatus::Ok => ResponseCode::Success,
            PutMessageStatus::MessageIllegal | PutMessageStatus::PropertiesSizeExceeded => {
                ResponseCode::MessageIllegal
            }
            PutMessageStatus::UnknownError => ResponseCode::SystemError,
            // Java: FLUSH_DISK_TIMEOUT/FLUSH_SLAVE_TIMEOUT/SLAVE_NOT_AVAILABLE → SUCCESS；
            // std-only 无刷盘超时模型，EndOfFile/MessageSizeExceeded 归 SYSTEM_ERROR。
            PutMessageStatus::EndOfFile | PutMessageStatus::MessageSizeExceeded => {
                ResponseCode::SystemError
            }
        };
        let mut resp = RemotingCommand::create_response(code, request.opaque);
        if code == ResponseCode::Success {
            // Java 139 行：仅发送 SUCCESS 才 deletePrepareMessage（写 op 墓碑）
            if !svc.delete_prepare_message(&half_msg) {
                resp.remark = Some("Transaction op message write failed".to_string());
            }
        }
        return resp;
    }

    // Java 145-153 行 ROLLBACK 管道：通过校验即 deletePrepareMessage，不写新消息。
    if svc.delete_prepare_message(&half_msg) {
        RemotingCommand::create_response(ResponseCode::Success, request.opaque)
    } else {
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("Transaction op message write failed".to_string());
        resp
    }
}

/// Java: `rejectRequest()` 恒 false（`AsyncNettyRequestProcessor`，跑在
/// `endTransactionExecutor` 上；std-only 同步直调同样永不拒绝）。
pub fn end_transaction_reject_request() -> bool {
    false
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
            file_reserved_time: 72, // Java: MessageStoreConfig.fileReservedTime 默认 72 小时
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        (Arc::new(BrokerRequestContext { message_store: Arc::new(store), reject_transaction_message: false }), dir)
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

    /// Java: PREPARED 半消息经网络发送进 half topic（sysFlag=4 透传 +
    /// CommitLog parseHalfMessageInner 改写），原 topic 不可见。
    #[test]
    fn send_prepared_message_lands_in_half_topic() {
        use crate::common::message::message_sys_flag;
        let (ctx, dir) = ctx("txn_half");
        let mut req = send_request("RealTopic", 3, b"txn-via-network");
        req.set_ext_field("sysFlag", &message_sys_flag::TRANSACTION_PREPARED_TYPE.to_string());
        // Java 生产者半消息形态：sysFlag PREPARED 位 + TRAN_MSG=true 属性
        //（send 侧按属性路由；属性串 "k\u{1}v" 见 parse_property_string）
        req.set_ext_field("properties", "TRAN_MSG\u{1}true");

        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);

        // 原 topic 不可拉（半消息在 half topic 里）
        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("topic", "RealTopic");
        pull.set_ext_field("queueId", "3");
        pull.set_ext_field("queueOffset", "0");
        assert_eq!(
            pull_message_processor(&ctx, &pull).code,
            ResponseCode::NoMessage as i32
        );

        // half topic queue 0 可拉，且备份属性完整
        let mut hpull = RemotingCommand::create_request(RequestCode::PullMessage);
        hpull.set_ext_field("topic", "RMQ_SYS_TRANS_HALF_TOPIC");
        hpull.set_ext_field("queueId", "0");
        hpull.set_ext_field("queueOffset", "0");
        let hresp = pull_message_processor(&ctx, &hpull);
        assert_eq!(hresp.code, ResponseCode::Success as i32);
        let body = hresp.body.expect("half 消息体必须存在");
        let len = i32::from_be_bytes(body[0..4].try_into().unwrap()) as usize;
        let dm = crate::common::message::MessageDecoder::decode(&body[..len]).unwrap();
        assert_eq!(dm.topic, "RMQ_SYS_TRANS_HALF_TOPIC");
        assert_eq!(dm.queue_id, 0);
        assert_eq!(
            dm.sys_flag,
            message_sys_flag::TRANSACTION_NOT_TYPE,
            "half 消息 sysFlag 事务位清零（普通消费者不可见）"
        );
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

    /// Java: SendMessageProcessor 316-322 行 —— rejectTransactionMessage 开时
    /// `TRAN_MSG` 消息拒收（NO_PERMISSION + 原文 remark），且不落盘。
    #[test]
    fn send_transaction_message_rejected_when_configured() {
        use crate::common::message::message_sys_flag;
        let (ctx, dir) = ctx("txn_reject");
        let ctx = Arc::new(BrokerRequestContext {
            message_store: ctx.message_store.clone(),
            reject_transaction_message: true,
        });
        let mut req = send_request("RealTopic", 0, b"txn");
        req.set_ext_field("sysFlag", &message_sys_flag::TRANSACTION_PREPARED_TYPE.to_string());
        req.set_ext_field("properties", "TRAN_MSG\u{1}true");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::NoPermission as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("the broker[broker-a] sending transaction message is forbidden")
        );
        // 拒收不落盘：half topic 为空
        let half = ctx.message_store.get_message("RMQ_SYS_TRANS_HALF_TOPIC", 0, 0, 10);
        assert_eq!(half.status, GetMessageStatus::NoMessageInQueue);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: EndTransaction COMMIT 全链路（prepare → END_TRANSACTION →
    /// 真实 topic 可拉 + op 墓碑）。
    #[test]
    fn end_transaction_commit_restores_and_marks_op() {
        use crate::common::message::message_sys_flag;
        use crate::common::message::MessageDecoder;
        let (ctx, dir) = ctx("txn_commit");

        // 1> PREPARE：半消息（PGROUP=PG_TX 随包注入属性）
        let mut req = send_request("OrderTopic", 2, b"txn-commit");
        req.set_ext_field("producerGroup", "PG_TX");
        req.set_ext_field("sysFlag", &message_sys_flag::TRANSACTION_PREPARED_TYPE.to_string());
        req.set_ext_field("properties", "TRAN_MSG\u{1}true");
        assert_eq!(send_message_processor(&ctx, &req).code, ResponseCode::Success as i32);

        // half queueOffset=0；commitLogOffset 从 half 索引回查物理偏移
        let half = ctx.message_store.get_message("RMQ_SYS_TRANS_HALF_TOPIC", 0, 0, 10);
        assert_eq!(half.msg_found_list.len(), 1);
        let half_msg = &half.msg_found_list[0];

        // 2> END_TRANSACTION + COMMIT
        let mut end = RemotingCommand::create_request(RequestCode::EndTransaction);
        end.set_ext_field("producerGroup", "PG_TX");
        end.set_ext_field("tranStateTableOffset", "0");
        end.set_ext_field("commitLogOffset", &half_msg.commit_log_offset.to_string());
        end.set_ext_field("commitOrRollback", &message_sys_flag::TRANSACTION_COMMIT_TYPE.to_string());
        end.set_ext_field("fromTransactionCheck", "false");
        end.set_ext_field("transactionId", "tx-1");
        end.set_ext_field("msgId", "m-1");
        let eresp = end_transaction_processor(&ctx, &end);
        assert_eq!(eresp.code, ResponseCode::Success as i32, "remark={:?}", eresp.remark);

        // 3> 真实 topic 可拉
        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("topic", "OrderTopic");
        pull.set_ext_field("queueId", "2");
        pull.set_ext_field("queueOffset", "0");
        let presp = pull_message_processor(&ctx, &pull);
        assert_eq!(presp.code, ResponseCode::Success as i32);
        let body = presp.body.unwrap();
        let len = i32::from_be_bytes(body[0..4].try_into().unwrap()) as usize;
        let dm = MessageDecoder::decode(&body[..len]).unwrap();
        assert_eq!(dm.body, b"txn-commit");

        // 4> op 墓碑在 op topic 可见（Java: opQueue 镜像 half 队列恒 queueId=0）
        let ops = ctx.message_store.get_message("RMQ_SYS_TRANS_OP_HALF_TOPIC", 0, 0, 10);
        assert_eq!(ops.msg_found_list.len(), 1);
        assert_eq!(ops.msg_found_list[0].message.body, b"0");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: EndTransaction ROLLBACK 只写 op 墓碑，不写新消息。
    #[test]
    fn end_transaction_rollback_marks_op_without_new_message() {
        use crate::common::message::message_sys_flag;
        let (ctx, dir) = ctx("txn_rollback");
        let mut req = send_request("PayTopic", 1, b"txn-rb");
        req.set_ext_field("producerGroup", "PG_RB");
        req.set_ext_field("sysFlag", &message_sys_flag::TRANSACTION_PREPARED_TYPE.to_string());
        req.set_ext_field("properties", "TRAN_MSG\u{1}true");
        assert_eq!(send_message_processor(&ctx, &req).code, ResponseCode::Success as i32);
        let half = ctx.message_store.get_message("RMQ_SYS_TRANS_HALF_TOPIC", 0, 0, 10);
        let half_msg = &half.msg_found_list[0];

        let mut end = RemotingCommand::create_request(RequestCode::EndTransaction);
        end.set_ext_field("producerGroup", "PG_RB");
        end.set_ext_field("tranStateTableOffset", "0");
        end.set_ext_field("commitLogOffset", &half_msg.commit_log_offset.to_string());
        end.set_ext_field("commitOrRollback", &message_sys_flag::TRANSACTION_ROLLBACK_TYPE.to_string());
        end.set_ext_field("fromTransactionCheck", "false");
        end.set_ext_field("msgId", "m-rb");
        let eresp = end_transaction_processor(&ctx, &end);
        assert_eq!(eresp.code, ResponseCode::Success as i32);

        let real = ctx.message_store.get_message("PayTopic", 1, 0, 10);
        assert_eq!(real.status, GetMessageStatus::NoMessageInQueue);
        // Java: opQueue 镜像 half 队列（恒 queueId=0），与原业务 queueId 无关
        let ops = ctx.message_store.get_message("RMQ_SYS_TRANS_OP_HALF_TOPIC", 0, 0, 10);
        assert_eq!(ops.msg_found_list.len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java: NOT_TYPE（pending）/ 未知值 → 无动作（SUCCESS + pending remark）；
    /// 错 group / 错 offset → SYSTEM_ERROR 原文 remark。
    #[test]
    fn end_transaction_pending_and_check_errors() {
        use crate::common::message::message_sys_flag;
        let (ctx, dir) = ctx("txn_branches");
        let mut req = send_request("T", 0, b"x");
        req.set_ext_field("producerGroup", "PG_X");
        req.set_ext_field("sysFlag", &message_sys_flag::TRANSACTION_PREPARED_TYPE.to_string());
        req.set_ext_field("properties", "TRAN_MSG\u{1}true");
        assert_eq!(send_message_processor(&ctx, &req).code, ResponseCode::Success as i32);
        let half = ctx.message_store.get_message("RMQ_SYS_TRANS_HALF_TOPIC", 0, 0, 10);
        let off = half.msg_found_list[0].commit_log_offset.to_string();

        // NOT_TYPE → pending
        let mut pending = RemotingCommand::create_request(RequestCode::EndTransaction);
        pending.set_ext_field("producerGroup", "PG_X");
        pending.set_ext_field("tranStateTableOffset", "0");
        pending.set_ext_field("commitLogOffset", &off);
        pending.set_ext_field("commitOrRollback", "0");
        pending.set_ext_field("msgId", "m-x");
        let pr = end_transaction_processor(&ctx, &pending);
        assert_eq!(pr.code, ResponseCode::Success as i32);
        assert!(pr.remark.unwrap().contains("pending"));

        // checkFields：commitOrRollback=99（合法字段齐全）→ SYSTEM_ERROR 原文
        //（Java `checkFields` 47-61 行：仅 NOT/COMMIT/ROLLBACK 通过）。
        // 旧断言"99 → pending"是掩码读取的偏差：Java 解码缺字段即抛，
        // 非法值更到不了 switch。
        let mut unknown = RemotingCommand::create_request(RequestCode::EndTransaction);
        unknown.set_ext_field("producerGroup", "PG_X");
        unknown.set_ext_field("tranStateTableOffset", "0");
        unknown.set_ext_field("commitLogOffset", &off);
        unknown.set_ext_field("commitOrRollback", "99");
        unknown.set_ext_field("msgId", "m-x");
        let ur = end_transaction_processor(&ctx, &unknown);
        assert_eq!(ur.code, ResponseCode::SystemError as i32);
        assert_eq!(ur.remark.as_deref(), Some("commitOrRollback field wrong"));

        // @CFNotNull 缺字段（仅 commitOrRollback）→ SYSTEM_ERROR
        //（Java `decodeCommandCustomHeader` 反射缺字段抛 RemotingCommandException）
        let mut thin = RemotingCommand::create_request(RequestCode::EndTransaction);
        thin.set_ext_field(
            "commitOrRollback",
            &message_sys_flag::TRANSACTION_COMMIT_TYPE.to_string(),
        );
        let tr = end_transaction_processor(&ctx, &thin);
        assert_eq!(tr.code, ResponseCode::SystemError as i32);

        // 错 producerGroup → SYSTEM_ERROR 原文
        let mut bad = RemotingCommand::create_request(RequestCode::EndTransaction);
        bad.set_ext_field("producerGroup", "WRONG");
        bad.set_ext_field("tranStateTableOffset", "0");
        bad.set_ext_field("commitLogOffset", &off);
        bad.set_ext_field(
            "commitOrRollback",
            &message_sys_flag::TRANSACTION_COMMIT_TYPE.to_string(),
        );
        bad.set_ext_field("msgId", "m-x");
        let br = end_transaction_processor(&ctx, &bad);
        assert_eq!(br.code, ResponseCode::SystemError as i32);
        assert_eq!(br.remark.as_deref(), Some("The producer group wrong"));

        // 错 tranStateTableOffset
        let mut bad2 = RemotingCommand::create_request(RequestCode::EndTransaction);
        bad2.set_ext_field("producerGroup", "PG_X");
        bad2.set_ext_field("tranStateTableOffset", "9");
        bad2.set_ext_field("commitLogOffset", &off);
        bad2.set_ext_field(
            "commitOrRollback",
            &message_sys_flag::TRANSACTION_COMMIT_TYPE.to_string(),
        );
        bad2.set_ext_field("msgId", "m-x");
        let br2 = end_transaction_processor(&ctx, &bad2);
        assert_eq!(br2.code, ResponseCode::SystemError as i32);
        assert_eq!(br2.remark.as_deref(), Some("The transaction state table offset wrong"));

        // 不存在的 commitLogOffset
        let mut missing = RemotingCommand::create_request(RequestCode::EndTransaction);
        missing.set_ext_field("producerGroup", "PG_X");
        missing.set_ext_field("tranStateTableOffset", "0");
        missing.set_ext_field("commitLogOffset", "999999999");
        missing.set_ext_field(
            "commitOrRollback",
            &message_sys_flag::TRANSACTION_ROLLBACK_TYPE.to_string(),
        );
        missing.set_ext_field("msgId", "m-miss");
        let mr = end_transaction_processor(&ctx, &missing);
        assert_eq!(mr.code, ResponseCode::SystemError as i32);
        assert_eq!(
            mr.remark.as_deref(),
            Some("Find prepared transaction message failed")
        );

        assert!(!end_transaction_reject_request(), "rejectRequest 恒 false");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// RequestCode 数值与 Java 4.9.2 原文一致（END_TRANSACTION=37，
    /// CHECK_TRANSACTION_STATE=39）。
    #[test]
    fn transaction_request_codes_match_java() {
        assert_eq!(RequestCode::EndTransaction as i32, 37);
        assert_eq!(RequestCode::CheckTransactionState as i32, 39);
        assert_eq!(RequestCode::from_i32(37), Some(RequestCode::EndTransaction));
        assert_eq!(RequestCode::from_i32(39), Some(RequestCode::CheckTransactionState));
    }
}
