//! Broker2Client —— 1:1 对齐
//! `org.apache.rocketmq.broker.client.net.Broker2Client`
//!
//! 本文件只移植事务回查分支 `checkProducerTransactionState`
//!（`CHECK_TRANSACTION_STATE`=39，broker → producer 方向）；
//! `notifyConsumerIdsChanged` / `resetOffset` / `getConsumeStatus`
//! 随消费侧子系统另行移植。
//!
//! | Rust 项 | Java 对应 |
//! |---|----|
//! | `CheckSender` / `TcpCheckSender` | `remotingServer.invokeOneway(channel, request, 10)`（channel 发射口） |
//! | `Broker2Client::check_producer_transaction_state` | `Broker2Client#checkProducerTransactionState`（62-76 行） |
//! | `create_message_id` | `MessageDecoder#createMessageId(storeHost, commitLogOffset)`（`offsetMsgId` 装配用） |
//!
//! 通道形态：Java 的 `Channel` 是 broker → producer 的常驻 Netty 连接；
//! std-only 无常驻连接——`ProducerManager` 以 clientId 字符串承载 producer
//! 监听地址（`ClientRemotingProcessor` 所在），回查时现建 TCP 短连
//! `invokeOneway`，用完即关（`RemotingClient::connect` + `invoke_oneway`）。

use crate::common::message::{MessageDecoder, MessageExt, MessageExtBrokerInner};
use crate::remoting::command::{RemotingCommand, RequestCode};
use crate::remoting::net::RemotingClient;
use crate::store::transaction::CheckTransactionStateRequestHeader;

// ---------------------------------------------------------------------------
// 发送口 —— 对齐 `remotingServer.invokeOneway(channel, request, 10)`
// ---------------------------------------------------------------------------

/// 回查帧的发射口（Java: `NettyRemotingServer#invokeOneway(channel, request, 10)`）。
/// 生产实现走 TCP 短连；单测注入 `FakeCheckSender`。
pub trait CheckSender: Send + Sync {
    fn invoke_check_oneway(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<(), String>;
}

/// 生产发送口：`RemotingClient::connect(channel_addr)?.invoke_oneway(request)`。
/// Java 的 `timeoutMillis = 10` 在 std-only 无对应（`invoke_oneway` 无超时参数），
/// 此处为阻塞建连 + 写出（见偏差说明）。
pub struct TcpCheckSender;

impl CheckSender for TcpCheckSender {
    fn invoke_check_oneway(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<(), String> {
        let client = RemotingClient::connect(channel_addr).map_err(|e| e.to_string())?;
        client.invoke_oneway(request).map_err(|e| e.to_string())
    }
}

/// `Arc` 转发（测试与生产监听器共享 `FakeCheckSender` 记录）。
impl<T: CheckSender + ?Sized> CheckSender for std::sync::Arc<T> {
    fn invoke_check_oneway(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<(), String> {
        (**self).invoke_check_oneway(channel_addr, request)
    }
}

// ---------------------------------------------------------------------------
// Broker2Client —— 对齐 `org.apache.rocketmq.broker.client.net.Broker2Client`
// ---------------------------------------------------------------------------

/// Java: `Broker2Client(brokerController)` —— 本项目无 BrokerController，
/// 回查所需的 `producerManager`（通道选择）由调用方
/// （`TransactionalMessageCheckListener`）持有，此处只保留发送口。
pub struct Broker2Client<S: CheckSender = TcpCheckSender> {
    sender: S,
}

impl Broker2Client<TcpCheckSender> {
    /// Java: `new Broker2Client(brokerController)`（生产构造）
    pub fn new() -> Self {
        Self {
            sender: TcpCheckSender,
        }
    }
}

impl Default for Broker2Client<TcpCheckSender> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: CheckSender> Broker2Client<S> {
    /// 测试构造（注入 `FakeCheckSender`）。
    pub fn with_sender(sender: S) -> Self {
        Self { sender }
    }

    /// Java: `checkProducerTransactionState(group, channel, requestHeader, messageExt)`
    /// （62-76 行）—— `CHECK_TRANSACTION_STATE` 请求头 + body
    /// `MessageDecoder.encode(messageExt, false)`，`invokeOneway(channel, request, 10)`；
    /// 发送异常吞掉记 error（73-75 行），从不向外抛（方法签名 `throws Exception`
    /// 实际无外抛路径）。
    pub fn check_producer_transaction_state(
        &self,
        group: &str,
        channel_addr: &str,
        header: &CheckTransactionStateRequestHeader,
        msg: &MessageExt,
    ) {
        // Java 67-68 行：createRequestCommand(CHECK_TRANSACTION_STATE, requestHeader)
        let mut request = RemotingCommand::create_request(RequestCode::CheckTransactionState);
        for (k, v) in header.to_ext_fields() {
            request.set_ext_field(&k, &v);
        }
        // Java 69 行：request.setBody(MessageDecoder.encode(messageExt, false))
        // （`storeSize` 已在 listener 侧置 0；`MessageExt` 无该字段，编码天然不含）
        let inner = MessageExtBrokerInner::from_ext(msg.clone());
        request.body = Some(MessageDecoder::encode(&inner));
        // Java 70-75 行：try invokeOneway … catch (Exception e) log.error
        if let Err(e) = self.sender.invoke_check_oneway(channel_addr, request) {
            eprintln!(
                "Check transaction failed because invoke producer exception. group={}, msgId={}, error={}",
                group,
                msg_uniq_id(msg),
                e,
            );
        }
    }
}

/// 回查日志的 msgId（Java: `messageExt.getMsgId()`，线上为 `createMessageId`
/// 串；本项目 `MessageExt` 无 msgId 内存字段——取 `UNIQ_KEY` 属性，
/// 缺失回落 `create_message_id` 合成串）。
pub fn msg_uniq_id(msg: &MessageExt) -> String {
    if let Some(u) = msg
        .message
        .properties
        .get(crate::common::message::message_const::PROPERTY_UNIQ_KEY)
    {
        return u.clone();
    }
    create_message_id(&msg.born_host, msg.commit_log_offset)
}

/// Java: `MessageDecoder#createMessageId(SocketAddress storeHost, long offset)` ——
/// `InetSocketAddress` 的 IP 4B + port 4B + offset 8B 大端拼接后转大写 hex
/// （`UtilAll#bytes2string`，`HEX_ARRAY="0123456789ABCDEF"`）。
/// 即 `sendCheckMessage` 62 行 `setOffsetMsgId(msgExt.getMsgId())` 的取值来源
/// （`getMsgId` 线上即此串；本项目按同一字节拼法合成）。
pub fn create_message_id(host: &std::net::SocketAddrV4, offset: i64) -> String {
    let mut s = String::with_capacity(28);
    for b in host.ip().octets() {
        s.push_str(&format!("{:02X}", b));
    }
    s.push_str(&format!("{:08X}", host.port() as u32));
    s.push_str(&format!("{:016X}", offset as u64));
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddrV4};
    use std::sync::Mutex;

    /// 测试发送口：记录请求，可注错。
    pub struct FakeCheckSender {
        pub sent: Mutex<Vec<(String, RemotingCommand)>>,
        pub fail_with: Mutex<Option<String>>,
    }

    impl FakeCheckSender {
        pub fn new() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                fail_with: Mutex::new(None),
            }
        }
    }

    impl CheckSender for FakeCheckSender {
        fn invoke_check_oneway(
            &self,
            channel_addr: &str,
            request: RemotingCommand,
        ) -> Result<(), String> {
            self.sent
                .lock()
                .unwrap()
                .push((channel_addr.to_string(), request));
            if let Some(e) = self.fail_with.lock().unwrap().clone() {
                return Err(e);
            }
            Ok(())
        }
    }

    fn test_msg() -> MessageExt {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut msg = MessageExt::new("TopicTest", b"hello".to_vec(), host);
        msg.commit_log_offset = 12345;
        msg.queue_offset = 7;
        msg.message.properties.insert(
            crate::common::message::message_const::PROPERTY_UNIQ_KEY.to_string(),
            "TX-UNIQ-1".to_string(),
        );
        msg
    }

    /// 线格式：code=39 + 5 头字段 + body 可解回（topic/queueId 一致）。
    #[test]
    fn check_request_wire_format() {
        let sender = std::sync::Arc::new(FakeCheckSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let header = CheckTransactionStateRequestHeader::new(7, 12345, "TX-UNIQ-1", "TX-UNIQ-1", "OFF-1");
        client.check_producer_transaction_state("PID_TXN", "127.0.0.1:0", &header, &test_msg());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let (addr, req) = &sent[0];
        assert_eq!(addr, "127.0.0.1:0");
        assert_eq!(req.code, RequestCode::CheckTransactionState as i32);
        assert_eq!(req.get_ext_field("tranStateTableOffset"), Some("7"));
        assert_eq!(req.get_ext_field("commitLogOffset"), Some("12345"));
        assert_eq!(req.get_ext_field("msgId"), Some("TX-UNIQ-1"));
        assert_eq!(req.get_ext_field("transactionId"), Some("TX-UNIQ-1"));
        assert_eq!(req.get_ext_field("offsetMsgId"), Some("OFF-1"));
        // body = MessageDecoder.encode：可解回
        let dm = MessageDecoder::decode(req.body.as_ref().unwrap()).expect("body 须可解");
        assert_eq!(dm.topic, "TopicTest");
        assert_eq!(dm.queue_id, 0);
    }

    /// 发送失败被吞掉（Java 73-75 行 catch + log.error）：不抛、不炸。
    #[test]
    fn send_failure_is_swallowed() {
        let sender = FakeCheckSender::new();
        *sender.fail_with.lock().unwrap() = Some("connection refused".to_string());
        let client = Broker2Client::with_sender(sender);
        let header = CheckTransactionStateRequestHeader::new(7, 12345, "m", "m", "o");
        client.check_producer_transaction_state("PID_TXN", "127.0.0.1:9", &header, &test_msg());
    }

    /// `create_message_id` 字节拼法：127.0.0.1:10911 + offset 12345。
    #[test]
    fn message_id_bytes_match_java() {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        assert_eq!(
            create_message_id(&host, 12345),
            "7F00000100002A9F0000000000003039"
        );
    }

    /// 缺 UNIQ_KEY 时回落合成串（IP4B+port4B+offset8B 大写 hex，共 32 字符）。
    #[test]
    fn uniq_id_falls_back_to_created() {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let msg = MessageExt::new("T", b"b".to_vec(), host);
        let id = msg_uniq_id(&msg);
        assert_eq!(id.len(), 32);
        assert!(id.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_lowercase()));
    }
}
