//! client 侧 39 入口 —— 1:1 对齐
//! org.apache.rocketmq.client.impl.ClientRemotingProcessor#checkTransactionState
//! + MQClientInstance#selectProducer 的注册表部分。
//!（其余 requestCode 分支随消费侧另行移植。）
//!
//! 调用链（承接 broker 39 → 回到 broker 37）：
//! Java:  NettyRemotingClient 注册 ClientRemotingProcessor
//!        → checkTransactionState(ctx, request)：header 解码 → body 解码
//!        → transactionId 缺省回填 → PGROUP 选 producer →
//!        producer.checkTransactionState(addr 取自 ctx.channel, msg, header)
//!        → 恒返回 null
//! 本项目: RemotingServer 注册 39 → 同构（addr 为构造时配置的 broker 地址；
//!        Java 从 channel 上下文取 broker 地址，std-only ProcessorFn
//!        无 channel 上下文——偏差已注）；返回 SUCCESS 空响应，
//!        39 恒 oneway，net 层抑制写出（与 Java 的 return null 线上等价）。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::client::transaction::TransactionMQProducer;
use crate::common::message::{message_const, MessageDecoder, MessageExt};
use crate::remoting::command::{RemotingCommand, ResponseCode};
use crate::remoting::net::ProcessorFn;
use crate::store::transaction::CheckTransactionStateRequestHeader;

/// Java: ClientRemotingProcessor（仅 checkTransactionState 分支；
/// producer 注册表对齐 MQClientInstance#producerTable / selectProducer）。
pub struct ClientRemotingProcessor {
    /// Java: MQClientInstance#producerTable（group → MQProducerInner）；
    /// 此处只收录事务 producer（TransactionMQProducer 即其事务内核）。
    producers: Mutex<HashMap<String, Arc<TransactionMQProducer>>>,
    /// 回 37 的 broker 地址。偏差：Java 用 RemotingHelper.parseChannelRemoteAddr(ctx.channel())
    /// 从入站 channel 取；ProcessorFn 无 channel 上下文，构造时配置
    /// （client 从路由/配置已知其 broker，与 MQClientAPIImpl.addr 同源）。
    broker_addr: String,
}

impl ClientRemotingProcessor {
    /// 生产构造（broker_addr 即回 37 的目标，如 127.0.0.1:10911）。
    pub fn new(broker_addr: &str) -> Self {
        Self {
            producers: Mutex::new(HashMap::new()),
            broker_addr: broker_addr.to_string(),
        }
    }

    /// Java: MQClientInstance#registerProducer（producerTable.put；此处键为 producer_group()）。
    pub fn register_producer(&self, producer: Arc<TransactionMQProducer>) {
        self.producers
            .lock()
            .unwrap()
            .insert(producer.producer_group(), producer);
    }

    /// Java: checkTransactionState —— 成功/失败路径恒返回 null
    /// （此处为 SUCCESS 空响应；39 恒 oneway，net 层抑制写出，线上等价）。
    /// - header 解码失败 → eprintln + null 等价返回（Java 侧抛 RemotingCommandException 到 netty 层；此处无异常通道，记日志吞掉）。
    /// - body 解码失败 → warn decode message failed + 返回。
    /// - 无 PGROUP 属性 → warn pick producer group failed + 返回。
    /// - 按 group 找不到 producer → debug pick producer by group 失败 + 返回。
    /// - 命中 → producer.check_transaction_state(broker_addr, msg, header)（异步，立即返回）。
    pub fn check_transaction_state(&self, request: &RemotingCommand) -> RemotingCommand {
        let null_equiv = || RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        // Java: (CheckTransactionStateRequestHeader) request.decodeCommandCustomHeader(...)
        let header = match CheckTransactionStateRequestHeader::from_ext_fields(&request.ext_fields) {
            Ok(h) => h,
            Err(e) => {
                eprintln!("checkTransactionState, decode request header failed: {}", e);
                return null_equiv();
            }
        };
        // Java: MessageDecoder.decode(Unpooled.wrappedBuffer(request.getBody()))
        let body = request.body.as_deref().unwrap_or(&[]);
        let decoded = match MessageDecoder::decode(body) {
            Some(d) => d,
            None => {
                eprintln!("checkTransactionState, decode message failed");
                return null_equiv();
            }
        };
        let mut msg = MessageExt::from_decoded(&decoded);
        // Java: if (StringUtils.isEmpty(messageExt.getTransactionId())) messageExt.setTransactionId(requestHeader.getTransactionId())
        if msg.transaction_id.as_deref().map(|s| s.is_empty()).unwrap_or(true) {
            msg.transaction_id = Some(header.transaction_id.clone());
        }
        // Java: String group = messageExt.getProperty(MessageConst.PROPERTY_PRODUCER_GROUP)
        let group = match msg.message.properties.get(message_const::PROPERTY_PRODUCER_GROUP) {
            Some(g) => g.clone(),
            None => {
                eprintln!("checkTransactionState, pick producer group failed");
                return null_equiv();
            }
        };
        // Java: MQProducerInner producer = this.mqClientFactory.selectProducer(group)
        match self.producers.lock().unwrap().get(&group).cloned() {
            Some(p) => p.check_transaction_state(&self.broker_addr, &msg, &header),
            None => eprintln!("checkTransactionState, pick producer by group[{}] failed", group),
        }
        null_equiv()
    }

    /// 注册为 RemotingServer 39 处理器的闭包工厂
    /// （Java: NettyRemotingClient#registerProcessor(CHECK_TRANSACTION_STATE, processor, executor)）。
    pub fn as_processor(self: &Arc<Self>) -> ProcessorFn {
        let this = Arc::clone(self);
        Arc::new(move |req: &RemotingCommand| this.check_transaction_state(req))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddrV4};
    use std::time::Duration;

    use crate::broker::broker2client::Broker2Client;
    use crate::client::mq_client_api::EndTransactionSender;
    use crate::client::transaction::{LocalTransactionState, TransactionListener};
    use crate::common::message::{Message, MessageExtBrokerInner};
    use crate::remoting::command::RequestCode;
    use crate::remoting::net::RemotingServer;
    use crate::store::transaction::{CheckTransactionStateRequestHeader, EndTransactionRequestHeader};

    /// 测试 37 发射口（transaction.rs 的同名 Fake 为私有，此处重写一份）。
    struct FakeEndSender {
        sent: Mutex<Vec<(String, RemotingCommand)>>,
    }

    impl EndTransactionSender for FakeEndSender {
        fn end_transaction_oneway(
            &self,
            broker_addr: &str,
            header: &EndTransactionRequestHeader,
            remark: Option<&str>,
        ) -> Result<(), String> {
            let mut request = RemotingCommand::create_request(RequestCode::EndTransaction);
            for (k, v) in header.to_ext_fields() {
                request.set_ext_field(&k, &v);
            }
            request.remark = remark.map(|s| s.to_string());
            self.sent
                .lock()
                .unwrap()
                .push((broker_addr.to_string(), request));
            Ok(())
        }
    }

    struct CommitListener;

    impl TransactionListener for CommitListener {
        fn execute_local_transaction(
            &self,
            _msg: &Message,
            _arg: Option<&str>,
        ) -> LocalTransactionState {
            LocalTransactionState::CommitMessage
        }
        fn check_local_transaction(&self, _msg: &MessageExt) -> LocalTransactionState {
            LocalTransactionState::CommitMessage
        }
    }

    fn half_msg(group: &str) -> MessageExt {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut msg = MessageExt::new("RMQ_SYS_TRANS_HALF_TOPIC", b"half".to_vec(), host);
        msg.queue_offset = 3;
        msg.commit_log_offset = 7788;
        msg.message
            .set_property(message_const::PROPERTY_PRODUCER_GROUP, group);
        msg.message
            .set_property(message_const::PROPERTY_UNIQ_KEY, "TX-U-9");
        msg
    }

    fn check_request(msg: &MessageExt) -> RemotingCommand {
        let header =
            CheckTransactionStateRequestHeader::new(3, 7788, "TX-U-9", "TX-U-9", "OFF-9");
        let inner = MessageExtBrokerInner::from_ext(msg.clone());
        let body = MessageDecoder::encode(&inner);
        let mut req = RemotingCommand::create_request(RequestCode::CheckTransactionState);
        for (k, v) in header.to_ext_fields() {
            req.set_ext_field(&k, &v);
        }
        req.body = Some(body);
        req.mark_oneway();
        req
    }

    fn wait_for(cond: impl Fn() -> bool) {
        let start = std::time::Instant::now();
        while !cond() {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "等待回查任务执行超时"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// 坏 body → 解码失败 → SUCCESS 空响应（Java return null 等价）。
    #[test]
    fn bad_body_returns_null_equiv() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let header =
            CheckTransactionStateRequestHeader::new(3, 7788, "TX-U-9", "TX-U-9", "OFF-9");
        let mut req = RemotingCommand::create_request(RequestCode::CheckTransactionState);
        for (k, v) in header.to_ext_fields() {
            req.set_ext_field(&k, &v);
        }
        req.body = Some(b"bad".to_vec());
        req.mark_oneway();
        let resp = proc.check_transaction_state(&req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
    }

    /// 空 ext → header 解码失败 → SUCCESS 空响应。
    #[test]
    fn bad_header_returns_null_equiv() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let req = RemotingCommand::create_request(RequestCode::CheckTransactionState);
        let resp = proc.check_transaction_state(&req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
    }

    /// 无 PGROUP 属性 → SUCCESS 空响应。
    #[test]
    fn missing_group_returns_null_equiv() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut msg = MessageExt::new("RMQ_SYS_TRANS_HALF_TOPIC", b"half".to_vec(), host);
        msg.queue_offset = 3;
        msg.commit_log_offset = 7788;
        msg.message
            .set_property(message_const::PROPERTY_UNIQ_KEY, "TX-U-9");
        let req = check_request(&msg);
        let resp = proc.check_transaction_state(&req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
    }

    /// 未知 group → SUCCESS 且无 37 发射。
    #[test]
    fn unknown_group_sends_nothing() {
        let sender = Arc::new(FakeEndSender {
            sent: Mutex::new(Vec::new()),
        });
        let prod = Arc::new(TransactionMQProducer::with_sender("PID_TXN", sender.clone()));
        prod.set_transaction_listener(Arc::new(CommitListener));
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        proc.register_producer(Arc::clone(&prod));
        let req = check_request(&half_msg("PID_OTHER"));
        let resp = proc.check_transaction_state(&req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        std::thread::sleep(Duration::from_millis(200));
        assert!(sender.sent.lock().unwrap().is_empty());
    }

    /// 正常路径：注册 producer → 39 → 异步回查 → 捕获 1 条 37。
    #[test]
    fn happy_path_emits_end_transaction() {
        let sender = Arc::new(FakeEndSender {
            sent: Mutex::new(Vec::new()),
        });
        let prod = Arc::new(TransactionMQProducer::with_sender("PID_TXN", sender.clone()));
        prod.set_transaction_listener(Arc::new(CommitListener));
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        proc.register_producer(Arc::clone(&prod));
        let req = check_request(&half_msg("PID_TXN"));
        let resp = proc.check_transaction_state(&req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        wait_for(|| !sender.sent.lock().unwrap().is_empty());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let req37 = &sent[0].1;
        assert_eq!(req37.code, RequestCode::EndTransaction as i32);
        assert_eq!(req37.get_ext_field("commitOrRollback"), Some("8"));
        assert_eq!(req37.get_ext_field("fromTransactionCheck"), Some("true"));
        assert_eq!(req37.get_ext_field("transactionId"), Some("TX-U-9"));
        assert_eq!(req37.get_ext_field("producerGroup"), Some("PID_TXN"));
    }

    /// TCP 回环：broker 侧生产发送口 → client 侧真实 RemotingServer(39) →
    /// ClientRemotingProcessor → 异步回查 → FakeEndSender 捕获 1 条 37。
    /// Java: Broker2Client#checkProducerTransactionState 经 Netty channel 下发
    /// CHECK_TRANSACTION_STATE，client 侧 ClientRemotingProcessor#checkTransactionState 接住。
    #[test]
    fn tcp_loopback_broker_check_to_client_listener() {
        // client 侧：真实 TCP 监听 + 39 处理器（37 目标用闭端口——FakeEndSender
        // 不实际拨号，地址仅占位）。
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let client_addr = server.local_addr().unwrap().to_string();
        let sender = Arc::new(FakeEndSender {
            sent: Mutex::new(Vec::new()),
        });
        let prod = Arc::new(TransactionMQProducer::with_sender("PID_TXN", sender.clone()));
        prod.set_transaction_listener(Arc::new(CommitListener));
        let proc = Arc::new(ClientRemotingProcessor::new("127.0.0.1:9"));
        proc.register_producer(Arc::clone(&prod));
        server.register_processor(RequestCode::CheckTransactionState, proc.as_processor());
        let srv = Arc::clone(&server);
        std::thread::spawn(move || {
            srv.run();
        });

        // broker 侧：生产 TCP 发送方式下发 39（Java: Broker2Client#checkProducerTransactionState）。
        let broker = Broker2Client::new();
        let header =
            CheckTransactionStateRequestHeader::new(3, 7788, "TX-U-9", "TX-U-9", "OFF-9");
        broker.check_producer_transaction_state("PID_TXN", &client_addr, &header, &half_msg("PID_TXN"));

        // 39 oneway + 回查线程异步：轮询等 37 落袋（10s 超时）。
        wait_for(|| !sender.sent.lock().unwrap().is_empty());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let req37 = &sent[0].1;
        assert_eq!(req37.code, RequestCode::EndTransaction as i32);
        assert_eq!(req37.get_ext_field("commitOrRollback"), Some("8"));
        assert_eq!(req37.get_ext_field("transactionId"), Some("TX-U-9"));
        assert_eq!(req37.get_ext_field("producerGroup"), Some("PID_TXN"));

        // 休眠规避连接关闭竞态（Windows 下立即 drop 有几率 RST 未送达）。
        std::thread::sleep(Duration::from_millis(10));
    }
}
