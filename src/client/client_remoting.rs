//! client 侧 39/40/220/221/307/309/326 入口 —— 1:1 对齐
//! org.apache.rocketmq.client.impl.ClientRemotingProcessor
//! + MQClientInstance#selectProducer 的注册表部分。
//!（其余 requestCode 分支随消费侧另行移植。）
//!
//! 已移植分支（对齐 `ClientRemotingProcessor#processRequest` 70-92 行 switch）：
//! - 39 CHECK_TRANSACTION_STATE → checkTransactionState（回查）
//! - 40 NOTIFY_CONSUMER_IDS_CHANGED → notifyConsumerIdsChanged（立即 rebalance）
//! - 220 RESET_CONSUMER_CLIENT_OFFSET → resetOffset（按表重置消费位点）
//! - 221 GET_CONSUMER_STATUS_FROM_CLIENT → getConsumeStatus（已废弃，回 GetConsumerStatusBody）
//! - 307 GET_CONSUMER_RUNNING_INFO → getConsumerRunningInfo（含 jstack 开关）
//! - 309 CONSUME_MESSAGE_DIRECTLY → consumeMessageDirectly（回 ConsumeMessageDirectlyResult）
//! - 326 PUSH_REPLY_MESSAGE_TO_CLIENT → receiveReplyMessage（回执落位 + future 表唤醒）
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
//!
//! Wire 码正误（以 Java `RequestCode.java` 原文为准，已用 curl 逐一核实）：
//! 40 = NOTIFY_CONSUMER_IDS_CHANGED（109 行）；
//! 220 = RESET_CONSUMER_CLIENT_OFFSET（122 行），client 侧 resetOffset 分支码；
//! 27 = TRIGGER_DELETE_FILES（broker 本地删文件码，与 client reset 无关）；
//! 221 = GET_CONSUMER_STATUS_FROM_CLIENT（124 行，已废弃 getConsumeStatus 分支，
//! 本文件已移植）；38 = GET_CONSUMER_LIST_BY_GROUP（与 221 无关）；
//! 307 = GET_CONSUMER_RUNNING_INFO（144 行）；309 = CONSUME_MESSAGE_DIRECTLY（147 行）；
//! 326 = PUSH_REPLY_MESSAGE_TO_CLIENT（190 行）。

use std::collections::{BTreeMap, HashMap};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use super::rebalance::MessageQueue;
use crate::client::transaction::TransactionMQProducer;
use crate::common::message::{
    message_const, message_sys_flag, MessageDecoder, MessageExt,
};
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::remoting::net::ProcessorFn;
use crate::store::transaction::CheckTransactionStateRequestHeader;

/// Java: `org.apache.rocketmq.common.protocol.header.ReplyMessageRequestHeader`
///（`ReplyMessageRequestHeader.java`）——类型本体见 [`crate::common::mix_all`]，
///此处重导出供 326 收/发两端共用（client 解析 + broker 推送装配）。
pub use crate::common::mix_all::ReplyMessageRequestHeader;

/// Java: ClientRemotingProcessor（checkTransactionState / notifyConsumerIdsChanged /
/// resetOffset / getConsumeStatus / getConsumerRunningInfo / consumeMessageDirectly /
/// receiveReplyMessage 七分支；
/// producer 注册表对齐 MQClientInstance#producerTable / selectProducer）。
pub struct ClientRemotingProcessor {
    /// Java: MQClientInstance#producerTable（group → MQProducerInner）；
    /// 此处只收录事务 producer（TransactionMQProducer 即其事务内核）。
    producers: Mutex<HashMap<String, Arc<TransactionMQProducer>>>,
    /// 回 37 的 broker 地址。偏差：Java 用 RemotingHelper.parseChannelRemoteAddr(ctx.channel())
    /// 从入站 channel 取；ProcessorFn 无 channel 上下文，构造时配置
    /// （client 从路由/配置已知其 broker，与 MQClientAPIImpl.addr 同源）。
    broker_addr: String,
    /// Java: MQClientInstance#rebalanceImmediately() 的 executor-free 等价物。
    ///
    /// 偏差：Java 40 分支直接调用 `this.mqClientFactory.rebalanceImmediately()`
    ///（ClientRemotingProcessor.java 141 行），同步触发全组重平衡；本项目无
    /// MQClientInstance/rebalance 线程，改为注册回调，由宿主（如 consumer 侧）
    /// 接入自己的重平衡实现。未注册时 40 分支仅记日志 + 返回 SUCCESS 空响应。
    on_rebalance: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Java: MQClientInstance#resetOffset(topic, group, offsetTable) 的 executor-free 等价物。
    ///
    /// 偏差：Java 220 分支把全表交给 factory 按 group 路由到 consumer
    ///（ClientRemotingProcessor.java 160 行）；本项目无 consumer 注册表，
    ///改为按表条目逐个回调，宿主自行落位点。签名按条目投影为
    /// (topic, queueId, offset)（topic 取条目 MQ 自身 topic，实践中与 header
    /// topic 一致；group/timestamp/isForce 头字段 Java 侧仅记日志，本项目同）。
    /// 未注册或表为空时 220 分支无回调 + 返回 SUCCESS 空响应。
    on_reset_offset: Mutex<Option<Arc<dyn Fn(&str, i32, i64) + Send + Sync>>>,
    /// Java: MQClientInstance#getConsumerStatus(topic, group) 的 executor-free 等价物
    ///（ClientRemotingProcessor.java 171 行；221 分支，已废弃 unprecedented 仍需回包）。
    ///
    /// 偏差：Java 经 consumerTable 按 group 路由到 consumer 取位点表
    ///（无 consumer 时回空 map）；本项目无 consumer 注册表，改为回调取表
    ///（topic, group）→ offset 条目。未注册回调 → 空表 SUCCESS
    ///（对齐 Java 无 consumer 时的空表形态）。
    on_get_consume_status: Mutex<Option<Arc<dyn Fn(&str, &str) -> Vec<(MessageQueue, i64)> + Send + Sync>>>,
    /// Java: MQClientInstance#consumerRunningInfo(group) 的 executor-free 等价物
    ///（ClientRemotingProcessor.java 185 行；307 分支）。
    ///
    /// 偏差：Java 按 group 查 consumerTable，未命中回 SYSTEM_ERROR；
    /// 本项目无 consumer 注册表，改为回调（group → Option<ConsumerRunningInfo>）；
    /// 未注册或回 None → SYSTEM_ERROR + 同文 remark（沿用 on_rebalance/on_reset_offset 回调模式）。
    on_consumer_running_info:
        Mutex<Option<Arc<dyn Fn(&str) -> Option<ConsumerRunningInfo> + Send + Sync>>>,
    /// Java: MQClientInstance#consumeMessageDirectly(msg, group, brokerName) 的
    /// executor-free 等价物（ClientRemotingProcessor.java 212-214 行；309 分支）。
    ///
    /// 偏差：Java 按 group 路由到 consumer 直接消费（无 consumer 时回 null →
    /// SYSTEM_ERROR）；本项目无 consumer 注册表，改为回调
    ///（msg, group, brokerName）→ Option<ConsumeMessageDirectlyResult>；
    /// 未注册或回 None → SYSTEM_ERROR + 同文 remark（沿用既有回调模式）。
    on_consume_message_directly: Mutex<
        Option<Arc<dyn Fn(&MessageExt, &str, Option<&str>) -> Option<ConsumeMessageDirectlyResult> + Send + Sync>>,
    >,
    /// Java: processReplyMessage（ClientRemotingProcessor.java 275-291 行，
    /// RequestFutureTable 唤醒链）的宿主回调。
    ///
    /// 唤醒顺序：CORRELATION_ID 先查 producer::RequestFutureTable（命中即唤醒
    /// request() 的 waitResponse 并触发 RequestCallback.onSuccess）；未命中再走
    /// 本回调。未注册 → 记 warn（对齐 Java 未命中分支的 warn），仍回 SUCCESS。
    on_reply_message: Mutex<Option<Arc<dyn Fn(&MessageExt) + Send + Sync>>>,
}

impl ClientRemotingProcessor {
    /// 生产构造（broker_addr 即回 37 的目标，如 127.0.0.1:10911）。
    pub fn new(broker_addr: &str) -> Self {
        Self {
            producers: Mutex::new(HashMap::new()),
            broker_addr: broker_addr.to_string(),
            on_rebalance: Mutex::new(None),
            on_reset_offset: Mutex::new(None),
            on_get_consume_status: Mutex::new(None),
            on_consumer_running_info: Mutex::new(None),
            on_consume_message_directly: Mutex::new(None),
            on_reply_message: Mutex::new(None),
        }
    }

    /// 注册 40 分支的重平衡回调（对齐 rebalanceImmediately 的调用点）。
    pub fn set_on_rebalance(&self, cb: Arc<dyn Fn() + Send + Sync>) {
        *self.on_rebalance.lock().unwrap() = Some(cb);
    }

    /// 注册 220 分支的逐条目重置回调（topic, queueId, offset）。
    pub fn set_on_reset_offset(&self, cb: Arc<dyn Fn(&str, i32, i64) + Send + Sync>) {
        *self.on_reset_offset.lock().unwrap() = Some(cb);
    }

    /// 注册 221 分支的位点表回调（topic, group）→ offset 条目（对齐 getConsumerStatus 取表点）。
    pub fn set_on_get_consume_status(
        &self,
        cb: Arc<dyn Fn(&str, &str) -> Vec<(MessageQueue, i64)> + Send + Sync>,
    ) {
        *self.on_get_consume_status.lock().unwrap() = Some(cb);
    }

    /// 注册 307 分支的运行信息回调（group → 运行信息；None 表无该 group）。
    pub fn set_on_consumer_running_info(
        &self,
        cb: Arc<dyn Fn(&str) -> Option<ConsumerRunningInfo> + Send + Sync>,
    ) {
        *self.on_consumer_running_info.lock().unwrap() = Some(cb);
    }

    /// 注册 309 分支的直接消费回调（msg, group, brokerName）→ 结果；None 表无该 group。
    pub fn set_on_consume_message_directly(
        &self,
        cb: Arc<dyn Fn(&MessageExt, &str, Option<&str>) -> Option<ConsumeMessageDirectlyResult> + Send + Sync>,
    ) {
        *self.on_consume_message_directly.lock().unwrap() = Some(cb);
    }

    /// 注册 326 分支的回执到达回调（CORRELATION_ID 未命中 RequestFutureTable 时的
    /// 宿主兜底；命中 future 表时不调用本回调）。
    pub fn set_on_reply_message(&self, cb: Arc<dyn Fn(&MessageExt) + Send + Sync>) {
        *self.on_reply_message.lock().unwrap() = Some(cb);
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

    /// Java: notifyConsumerIdsChanged（ClientRemotingProcessor.java 133-146 行）——
    /// header 解码（NotifyConsumerIdsChangedRequestHeader，checkFields 为空，
    /// 缺字段不抛错）→ log.info → mqClientFactory.rebalanceImmediately()；
    /// try/catch 包全，恒返回 null。
    /// 此处：consumerGroup 取自 ext（缺失记 "null"，对齐 Java 字符串拼接 null 语义）；
    /// rebalance 经 on_rebalance 回调（executor-free 等价，偏差见字段注释）；
    /// 无异常通道，恒返回 SUCCESS 空响应（40 broker 侧恒 oneway 发送，
    /// net 层抑制写出，与 Java return null 线上等价）。
    pub fn notify_consumer_ids_changed(&self, request: &RemotingCommand) -> RemotingCommand {
        // Java: requestHeader.getConsumerGroup()（@CFNotNull 但 checkFields() 为空 → 不校验）
        let group = request.get_ext_field("consumerGroup").unwrap_or("null");
        // Java: log.info("receive broker's notification[{}], the consumer group: {} changed, ...")
        //（首个 {} 为 channel 远端地址，此处无 channel，记 broker_addr 占位——偏差已注）。
        eprintln!(
            "receive broker's notification[{}], the consumer group: {} changed, rebalance immediately",
            self.broker_addr, group
        );
        // Java: this.mqClientFactory.rebalanceImmediately()
        if let Some(cb) = self.on_rebalance.lock().unwrap().clone() {
            cb();
        }
        RemotingCommand::create_response(ResponseCode::Success, request.opaque)
    }

    /// Java: resetOffset（ClientRemotingProcessor.java 148-162 行）——
    /// header 解码（ResetOffsetRequestHeader，checkFields 为空）→ log.info
    ///（brokerAddr/topic/group/timestamp）→ body 非空则
    /// ResetOffsetBody.decode → mqClientFactory.resetOffset(topic, group, offsetTable)；
    /// 恒返回 null。
    /// 此处：
    /// - 无 body（None）→ 空表（Java: `if (request.getBody() != null)` 跳过解码，
    ///   仍调 resetOffset(空表)；此处无回调可触发，结果同为空操作）。
    /// - body 解码失败 → eprintln warn + SUCCESS 空响应（Java 侧 JSONException
    ///   上浮到 netty 层记日志；此处无异常通道，记日志吞掉——与 39 分支同例）。
    /// - 解码成功 → 按条目触发 on_reset_offset(topic, queueId, offset)；
    ///   恒返回 SUCCESS 空响应（220 broker 侧恒 oneway 发送，net 层抑制写出，
    ///   与 Java return null 线上等价）。
    pub fn reset_offset(&self, request: &RemotingCommand) -> RemotingCommand {
        let null_equiv = || RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        // Java: ResetOffsetRequestHeader 解码 + log.info（header 字段仅记日志用）
        let topic = request.get_ext_field("topic").unwrap_or("null");
        let group = request.get_ext_field("group").unwrap_or("null");
        let timestamp = request.get_ext_field("timestamp").unwrap_or("null");
        eprintln!(
            "invoke reset offset operation from broker. brokerAddr={}, topic={}, group={}, timestamp={}",
            self.broker_addr, topic, group, timestamp
        );
        // Java: Map<MessageQueue, Long> offsetTable = new HashMap<>(); if (body != null) decode
        let table = match request.body.as_deref() {
            None => Vec::new(),
            Some(bytes) => match decode_reset_offset_body(bytes) {
                Ok(body) => body.offset_table,
                Err(e) => {
                    eprintln!("resetOffset, decode ResetOffsetBody failed: {}", e);
                    return null_equiv();
                }
            },
        };
        if let Some(cb) = self.on_reset_offset.lock().unwrap().clone() {
            for (mq, offset) in &table {
                cb(&mq.topic, mq.queue_id, *offset);
            }
        }
        null_equiv()
    }

    /// Java: getConsumeStatus（ClientRemotingProcessor.java 164-177 行，@Deprecated）——
    /// header 解码（GetConsumerStatusRequestHeader：topic/group @CFNotNull）→
    /// mqClientFactory.getConsumerStatus(topic, group) → GetConsumerStatusBody{messageQueueTable} →
    /// SUCCESS + body；header 异常上浮到 netty 层（此处无异常通道，缺字段记 SYSTEM_ERROR）。
    /// 此处：offset 表经 on_get_consume_status 回调（executor-free 等价）；
    /// 未注册回调 → 空表 SUCCESS（对齐 Java consumerTable 无该 group 时回空 map 的形态）。
    /// 缺 topic/group（@CFNotNull，含空串）→ SYSTEM_ERROR + remark（对齐 Java checkFields
    /// 抛 RemotingCommandException → netty 映射 SYSTEM_ERROR；remark 取精简文，偏差已注）。
    pub fn get_consume_status(&self, request: &RemotingCommand) -> RemotingCommand {
        let (topic, group) = match (
            request.get_ext_field("topic"),
            request.get_ext_field("group"),
        ) {
            (Some(t), Some(g)) if !t.is_empty() && !g.is_empty() => (t.to_string(), g.to_string()),
            _ => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("topic or group is null".to_string());
                return resp;
            }
        };
        let table = match self.on_get_consume_status.lock().unwrap().clone() {
            Some(cb) => cb(&topic, &group),
            None => Vec::new(),
        };
        let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        resp.body = Some(encode_get_consumer_status_body(&GetConsumerStatusBody {
            message_queue_table: table,
        }));
        resp
    }

    /// Java: getConsumerRunningInfo（ClientRemotingProcessor.java 179-201 行）——
    /// header（GetConsumerRunningInfoRequestHeader：consumerGroup @CFNotNull，
    /// jstackEnable 布尔缺省 false）→ mqClientFactory.consumerRunningInfo(group)；
    /// 命中 → jstack 开关置栈串 → SUCCESS + body；未命中 → SYSTEM_ERROR +
    /// remark "The Consumer Group <...> not exist in this consumer"。
    /// 此处：经 on_consumer_running_info 回调；未注册或回 None → SYSTEM_ERROR 同文 remark；
    /// group 缺失时记 `<null>`（对齐 Java 字符串拼接 null 语义）。
    /// 偏差：jstack 为 std-only 占位串（Java 取全线程栈 Thread.getAllStackTraces +
    /// UtilAll.jstack；Rust std-only 无栈采集能力——偏差已注并上报 deviations）。
    pub fn get_consumer_running_info(&self, request: &RemotingCommand) -> RemotingCommand {
        let group = request.get_ext_field("consumerGroup").unwrap_or("null");
        // Java: Boolean.parseBoolean 语义（大小写不敏感的 "true"；缺省 false）。
        let jstack_enable = request
            .get_ext_field("jstackEnable")
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let info = self
            .on_consumer_running_info
            .lock()
            .unwrap()
            .clone()
            .and_then(|cb| cb(group));
        match info {
            Some(mut info) => {
                if jstack_enable {
                    info.jstack = Some(format!(
                        "std-only jstack placeholder(group={}, threads=n/a)",
                        group
                    ));
                }
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::Success, request.opaque);
                resp.body = Some(encode_consumer_running_info(&info));
                resp
            }
            None => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(format!(
                    "The Consumer Group <{}> not exist in this consumer",
                    group
                ));
                resp
            }
        }
    }

    /// Java: consumeMessageDirectly（ClientRemotingProcessor.java 203-224 行）——
    /// header（ConsumeMessageDirectlyResultRequestHeader：consumerGroup @CFNotNull，
    /// brokerName 可空）+ body 解码 MessageExt →
    /// mqClientFactory.consumeMessageDirectly(msg, group, brokerName)；
    /// 非空 → SUCCESS + result.encode()；空 → SYSTEM_ERROR + 同文 remark。
    /// 此处：经 on_consume_message_directly 回调；未注册或回 None → SYSTEM_ERROR 同文 remark
    ///（沿用既有回调模式）；group 缺失/空串 → 同文 remark 且 group 记 `<null>`
    ///（Java 侧为 checkFields 抛错 → SYSTEM_ERROR；码一致、remark 取 not-exist 形，偏差已注）。
    /// body 缺失或解码失败 → SYSTEM_ERROR + "decode message failed"（Java 侧 NPE/解码异常
    /// 上浮到 netty 层；此处无异常通道，显式 SYSTEM_ERROR——偏差已注）。
    pub fn consume_message_directly(&self, request: &RemotingCommand) -> RemotingCommand {
        let not_exist = |group: &str| {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(format!(
                "The Consumer Group <{}> not exist in this consumer",
                group
            ));
            resp
        };
        let group = match request.get_ext_field("consumerGroup") {
            Some(g) if !g.is_empty() => g.to_string(),
            _ => return not_exist("null"),
        };
        let broker_name = request.get_ext_field("brokerName");
        let decoded = match request.body.as_deref() {
            Some(bytes) => MessageDecoder::decode(bytes),
            None => None,
        };
        let msg = match decoded {
            Some(dm) => MessageExt::from_decoded(&dm),
            None => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("decode message failed".to_string());
                return resp;
            }
        };
        let result = self
            .on_consume_message_directly
            .lock()
            .unwrap()
            .clone()
            .and_then(|cb| cb(&msg, &group, broker_name));
        match result {
            Some(r) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::Success, request.opaque);
                resp.body = Some(encode_consume_message_directly_result(&r));
                resp
            }
            None => not_exist(&group),
        }
    }

    /// Java: receiveReplyMessage（ClientRemotingProcessor.java 226-273 行）——
    /// 入口即记 receiveTime；header（ReplyMessageRequestHeader）→ 组装 MessageExt
    ///（topic/queueId/storeTimestamp/bornHost/storeHost/sysFlag/flag/properties/
    /// bornTimestamp/reconsumeTimes）→ COMPRESSED_FLAG 置位则 UtilAll.uncompress
    ///（失败仅 warn、沿用原 body）→ body/flag/属性落位 →
    /// ARRIVE_TIME（MessageConst.PROPERTY_REPLY_MESSAGE_ARRIVE_TIME）回填 receiveTime →
    /// bornTimestamp/reconsumeTimes 落位 → processReplyMessage（按 CORRELATION_ID 查
    /// RequestFutureTable：命中则 putResponse/remove/回调 onSuccess；未命中 warn）→
    /// SUCCESS + remark null；catch 全异常 → SYSTEM_ERROR + "process reply message fail"。
    /// 此处：
    /// - COMPRESSED_FLAG 置位 → SYSTEM_ERROR + "std-only 无 zip..." remark（Java 为 warn 后
    ///   沿用原 body；std-only 无解压能力，静默透传压缩体会污染下游，故显式报错——偏差已注并上报）。
    /// - 先按 CORRELATION_ID 唤醒 `producer::RequestFutureTable`（命中即唤醒
    ///   request() 的 waitResponse 并触发其 RequestCallback.onSuccess），未命中
    ///   再走 on_reply_message 宿主回调；未注册 → 记 warn（对齐 Java 未命中分支的
    ///   warn），仍回 SUCCESS。
    /// - bornHost/storeHost 仅支持字面 IP:port 解析（Java RemotingUtil 可解主机名；
    ///   std-only 无 DNS——偏差已注）；缺失地址取 0.0.0.0:0 占位（Java 为 null——偏差已注）。
    /// - 数值字段缺失取 0 默认（Java 侧为 null 对象，基本路径等价，偏差已注）；
    ///   present-but-garbage 或地址非法 → SYSTEM_ERROR + "process reply message fail"
    ///  （对齐 Java catch 全异常分支）。
    pub fn receive_reply_message(&self, request: &RemotingCommand) -> RemotingCommand {
        let fail = || {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some("process reply message fail".to_string());
            resp
        };
        // Java: long receiveTime = System.currentTimeMillis()（226-230 行，入口即记）。
        let receive_time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        // Java 232-244 行：decodeCommandCustomHeader(ReplyMessageRequestHeader.class)
        // + checkFields（反射填充同名字段 + 校验）；字段级缺失/非法宽容口径见
        // ReplyMessageRequestHeader::from_ext_fields。
        let header = match ReplyMessageRequestHeader::from_ext_fields(&request.ext_fields) {
            Ok(h) => h,
            Err(_) => return fail(),
        };
        let topic = header.topic.clone();
        let (queue_id, store_timestamp, sys_flag, flag, born_timestamp, reconsume_times) = (
            header.queue_id,
            header.store_timestamp,
            header.sys_flag,
            header.flag,
            header.born_timestamp,
            header.reconsume_times,
        );
        // Java 248-254 行：COMPRESSED_FLAG 置位则解压，失败 warn 后沿用原 body；
        // 此处 std-only 无 zip，显式 SYSTEM_ERROR（见方法注释）。
        if (sys_flag & message_sys_flag::COMPRESSED_FLAG) == message_sys_flag::COMPRESSED_FLAG {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(
                "std-only 无 zip：遇到 COMPRESSED_FLAG 置位，无法解压（对齐 MessageDecoder.java:351-353），请上层处理压缩体"
                    .to_string(),
            );
            return resp;
        }
        let body = request.body.clone().unwrap_or_default();
        // 地址缺失（header.born_host/store_host 为 None）取 0.0.0.0:0 占位
        //（Java 为 null——偏差已注）；非法地址已在 from_ext_fields 判错。
        let placeholder = SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), 0);
        let born_host = header
            .born_host
            .unwrap_or(SocketAddr::V4(placeholder));
        let store_host = header
            .store_host
            .unwrap_or(SocketAddr::V4(placeholder));
        // Java: MessageDecoder.string2messageProperties(header.getProperties())（257 行）。
        let mut properties = header.properties.clone();
        let mut msg = MessageExt::new(&topic, body, placeholder);
        msg.queue_id = queue_id;
        msg.store_timestamp = store_timestamp;
        msg.set_born_socket_addr(born_host);
        msg.set_store_socket_addr(store_host);
        msg.message.flag = flag;
        msg.message.properties = properties.drain().collect();
        // Java 258 行：ARRIVE_TIME 回填 receiveTime。
        msg.message.properties.insert(
            message_const::PROPERTY_REPLY_MESSAGE_ARRIVE_TIME.to_string(),
            receive_time.to_string(),
        );
        msg.born_timestamp = born_timestamp;
        msg.reconsume_times = reconsume_times;
        // Java: processReplyMessage（275-291 行）——先按 CORRELATION_ID 查
        // RequestFutureTable：命中则 putResponse/remove/onSuccess（唤醒 request()
        // 的 waitResponse）；未命中（或 correlation 为空）再走 on_reply_message
        // 宿主回调，其缺省 warn 对齐 Java 未命中分支的 warn。
        let correlation = msg
            .message
            .properties
            .get(message_const::PROPERTY_CORRELATION_ID)
            .cloned()
            .unwrap_or_default();
        if crate::client::producer::RequestFutureTable::wake_with_reply(
            &correlation,
            msg.message.clone(),
        ) {
            return RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        }
        match self.on_reply_message.lock().unwrap().clone() {
            Some(cb) => cb(&msg),
            None => eprintln!(
                "receive reply message, but not matched any request, CorrelationId: {} , reply from host: {}",
                correlation,
                msg.born_socket_addr()
            ),
        }
        RemotingCommand::create_response(ResponseCode::Success, request.opaque)
    }

    /// Java: processRequest（ClientRemotingProcessor.java 67-92 行 switch）的已移植部分。
    ///
    /// 39 → checkTransactionState；40 → notifyConsumerIdsChanged；
    /// 220 → resetOffset；221 → getConsumeStatus；307 → getConsumerRunningInfo；
    /// 309 → consumeMessageDirectly；326 → receiveReplyMessage；
    /// 其余未知码按 Java default 分支返回 null 等价（SUCCESS 空响应）。
    /// 注意：220/221 等是否 oneway 由发送方决定；oneway 时 net 层抑制写出，
    /// 与 Java 恒 return null 线上等价。
    pub fn process_request(&self, request: &RemotingCommand) -> RemotingCommand {
        match request.code {
            c if c == RequestCode::CheckTransactionState as i32 => {
                self.check_transaction_state(request)
            }
            c if c == RequestCode::NotifyConsumerIdsChanged as i32 => {
                self.notify_consumer_ids_changed(request)
            }
            c if c == RequestCode::ResetConsumerClientOffset as i32 => self.reset_offset(request),
            c if c == RequestCode::GetConsumerStatusFromClient as i32 => {
                self.get_consume_status(request)
            }
            c if c == RequestCode::GetConsumerRunningInfo as i32 => {
                self.get_consumer_running_info(request)
            }
            c if c == RequestCode::ConsumeMessageDirectly as i32 => {
                self.consume_message_directly(request)
            }
            c if c == RequestCode::PushReplyMessageToClient as i32 => {
                self.receive_reply_message(request)
            }
            _ => RemotingCommand::create_response(ResponseCode::Success, request.opaque),
        }
    }

    /// 注册为 RemotingServer client 侧处理器的闭包工厂
    /// （Java: NettyRemotingClient#registerProcessor(..., processor, executor)；
    /// 同一闭包分别注册到 39/40/220/221/307/309/326 码下，内部分发对齐 processRequest switch）。
    pub fn as_processor(self: &Arc<Self>) -> ProcessorFn {
        let this = Arc::clone(self);
        Arc::new(move |req: &RemotingCommand| this.process_request(req))
    }
}

// ---------------------------------------------------------------------------
// ResetOffsetBody 编解码 —— 1:1 对齐
// org.apache.rocketmq.common.protocol.body.ResetOffsetBody
// （RemotingSerializable → fastjson）+ org.apache.rocketmq.common.message.MessageQueue
// ---------------------------------------------------------------------------

/// Java: `ResetOffsetBody{offsetTable: Map<MessageQueue, Long>}`。
///
/// 线字节形态（fastjson 1.2.76 实测，非记忆；探针见报告）：
/// `{"offsetTable":{<mq-json>:<offset>,...}}`，其中 `<mq-json>` 是 MessageQueue
/// bean 的 JSON `{"brokerName":"..","queueId":N,"topic":".."}`（字段为
/// fastjson 默认字母序 brokerName/queueId/topic），**以裸对象字面量直接充当
/// 外层 map 的键**（key 未加引号，属 fastjson 私有形态，严格 JSON 解析器会拒收；
/// 本解码器按此形态手写解析）。空表 → `{"offsetTable":{}}`；body 类的 table
/// 字段为 null 时 fastjson 输出 `{}`（无键），解码侧视同空表。
///
/// Map 键选择（显式记录）：fastjson 序列化 `Map<MessageQueue, Long>` 时对非
/// String 键调用“键 JSON 化”（bean → JSON 紧凑串）后**不加引号**直接拼为 key；
/// 反序列化时把该 key 串再按 MessageQueue 解析回键。Rust 侧无反射，改为手写
/// 同构编解码；键字段固定三元 (topic, brokerName, queueId)，offset 为 JSON 整数。
/// 回调投影丢弃 brokerName（签名固定为 topic/queueId/offset），解码本身保留全字段。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResetOffsetBody {
    /// 对齐 Java `offsetTable`（Java 为 HashMap，序未定义；此处 Vec 保持线序，
    /// 解码遇重复键按 Java HashMap 语义“后写覆盖先写”合并）。
    pub offset_table: Vec<(MessageQueue, i64)>,
}

impl ResetOffsetBody {
    /// 空表（对齐 Java `new HashMap<>()` 初值及 body 为 null 时的形态）。
    pub fn empty() -> Self {
        Self {
            offset_table: Vec::new(),
        }
    }
}

/// Java: `ResetOffsetBody.encode()`（`RemotingSerializable.encode` → fastjson 紧凑串）。
/// HashMap 迭代序（Java 未排序）；此处按切片序写出，线序由调用方决定。
pub fn encode_reset_offset_body(body: &ResetOffsetBody) -> Vec<u8> {
    let mut s = String::from("{\"offsetTable\":{");
    let mut first = true;
    for (mq, offset) in body.offset_table.iter() {
        if !first {
            s.push(',');
        }
        first = false;
        // fastjson bean 键形态：字段字母序 brokerName/queueId/topic，裸对象作 key。
        s.push_str("{\"brokerName\":\"");
        s.push_str(&escape_json_string(&mq.broker_name));
        s.push_str("\",\"queueId\":");
        s.push_str(&mq.queue_id.to_string());
        s.push_str(",\"topic\":\"");
        s.push_str(&escape_json_string(&mq.topic));
        s.push_str("\"}:");
        s.push_str(&offset.to_string());
    }
    s.push_str("}}");
    s.into_bytes()
}

/// Java: `ResetOffsetBody.decode(bytes, ResetOffsetBody.class)`（fastjson parseObject）。
///
/// 接受：紧凑/带空白、`{}`（null 表）、`{"offsetTable":null}`（视同空表——
/// Java 此时 getOffsetTable() 为 null 后续 NPE，此处按空表无操作处理，偏差已注）、
/// 裸对象键（Java 原生形态）及加引号的键串（容错：键串内容再按 MQ 解析；
/// Java 不产生此形态，仅为跨实现宽容）。
/// 拒绝（Err → 调用方 warn + SUCCESS 空响应）：截断/错字 JSON、缺字段的 MQ 键、
/// 非整数 offset、顶层尾随垃圾。未知字段（顶层/MQ 内）按 fastjson 惯例忽略；
/// 重复 MQ 键后值覆盖先值（对齐 HashMap）。
/// `\uXXXX` 大小写均接受（写出侧用小写，见 escape）。
pub fn decode_reset_offset_body(bytes: &[u8]) -> Result<ResetOffsetBody, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("body is not utf-8: {}", e))?;
    let mut c = JsonCursor::new(text);
    c.ws();
    c.expect('{')?;
    let mut table = Vec::new();
    c.ws();
    if c.eat('}') {
        c.ws();
        c.expect_end()?;
        return Ok(ResetOffsetBody { offset_table: table });
    }
    loop {
        let key = c.parse_string()?;
        c.ws();
        c.expect(':')?;
        c.ws();
        if key == "offsetTable" {
            if c.eat_literal("null") {
                // 显式 null 表 → 空表（偏差见函数注释）。
            } else {
                c.expect('{')?;
                c.ws();
                if !c.eat('}') {
                    loop {
                        c.ws();
                        let mq = if c.peek_is('{') {
                            let raw = c.capture_object()?;
                            parse_mq_object(&raw)?
                        } else if c.peek_is('"') {
                            let inner = c.parse_string()?;
                            parse_mq_object(&inner)?
                        } else {
                            return Err("offsetTable key must be a MessageQueue object".to_string());
                        };
                        c.ws();
                        c.expect(':')?;
                        c.ws();
                        let offset = c.parse_long()?;
                        match table.iter_mut().find(|(m, _)| *m == mq) {
                            Some(slot) => slot.1 = offset,
                            None => table.push((mq, offset)),
                        }
                        c.ws();
                        if c.eat(',') {
                            continue;
                        }
                        c.expect('}')?;
                        break;
                    }
                }
            }
        } else {
            c.skip_value()?;
        }
        c.ws();
        if c.eat(',') {
            c.ws();
            // fastjson 拒收尾随逗号，此处同。
            if c.peek_is('}') {
                return Err("trailing comma in ResetOffsetBody".to_string());
            }
            continue;
        }
        c.expect('}')?;
        break;
    }
    c.ws();
    c.expect_end()?;
    Ok(ResetOffsetBody { offset_table: table })
}

/// 解析裸 MQ 键对象 `{"brokerName":..,"queueId":N,"topic":..}`（字段任意序，
/// 未知字段忽略；三字段缺一不可，类型须为 string/int）。
fn parse_mq_object(raw: &str) -> Result<MessageQueue, String> {
    let mut c = JsonCursor::new(raw);
    c.ws();
    c.expect('{')?;
    let mut topic: Option<String> = None;
    let mut broker_name: Option<String> = None;
    let mut queue_id: Option<i32> = None;
    c.ws();
    if c.eat('}') {
        return Err("empty MessageQueue object".to_string());
    }
    loop {
        let key = c.parse_string()?;
        c.ws();
        c.expect(':')?;
        c.ws();
        match key.as_str() {
            "topic" => topic = Some(c.parse_string()?),
            "brokerName" => broker_name = Some(c.parse_string()?),
            "queueId" => {
                let v = c.parse_long()?;
                if v < i32::MIN as i64 || v > i32::MAX as i64 {
                    return Err(format!("queueId out of i32 range: {}", v));
                }
                queue_id = Some(v as i32);
            }
            _ => c.skip_value()?,
        }
        c.ws();
        if c.eat(',') {
            c.ws();
            if c.peek_is('}') {
                return Err("trailing comma in MessageQueue".to_string());
            }
            continue;
        }
        c.expect('}')?;
        break;
    }
    c.ws();
    c.expect_end()?;
    match (topic, broker_name, queue_id) {
        (Some(topic), Some(broker_name), Some(queue_id)) => Ok(MessageQueue {
            topic,
            broker_name,
            queue_id,
        }),
        _ => Err("MessageQueue missing topic/brokerName/queueId".to_string()),
    }
}

/// fastjson 兼容的字符串转义（`"`、`\`、控制字符短形，其余 <0x20 → `\u00xx` 小写；
/// `/` 与非 ASCII 原字节写出——与 namesrv/kvconfig 落盘形态同）。
fn escape_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// 极简 JSON 游标（对象 + 字符串 + 整数 + 字面量 + 未知值跳过；ResetOffsetBody 专用）。
struct JsonCursor {
    chars: Vec<char>,
    pos: usize,
}

impl JsonCursor {
    fn new(s: &str) -> Self {
        Self {
            chars: s.chars().collect(),
            pos: 0,
        }
    }

    fn ws(&mut self) {
        while self.pos < self.chars.len() && self.chars[self.pos].is_whitespace() {
            self.pos += 1;
        }
    }

    fn peek_is(&mut self, c: char) -> bool {
        self.ws();
        self.chars.get(self.pos).copied() == Some(c)
    }

    fn eat(&mut self, c: char) -> bool {
        self.ws();
        if self.chars.get(self.pos).copied() == Some(c) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, c: char) -> Result<(), String> {
        self.ws();
        match self.chars.get(self.pos).copied() {
            Some(got) if got == c => {
                self.pos += 1;
                Ok(())
            }
            other => Err(format!("expected '{}', got {:?}", c, other)),
        }
    }

    fn expect_end(&mut self) -> Result<(), String> {
        self.ws();
        if self.pos == self.chars.len() {
            Ok(())
        } else {
            Err(format!("trailing bytes at {}", self.pos))
        }
    }

    fn eat_literal(&mut self, lit: &str) -> bool {
        self.ws();
        let cs: Vec<char> = lit.chars().collect();
        if self.chars.len() - self.pos >= cs.len() && self.chars[self.pos..self.pos + cs.len()] == cs[..] {
            self.pos += cs.len();
            true
        } else {
            false
        }
    }

    /// 解析 `"..."`（`\" \\ \/ \b \f \n \r \t \uXXXX`，大小写 hex；
    /// 高低代理对组合，孤立代理拒绝——fastjson 非 ASCII 原字节写出，正常线上无代理转义）。
    fn parse_string(&mut self) -> Result<String, String> {
        self.expect('"')?;
        let mut out = String::new();
        loop {
            let ch = self.chars.get(self.pos).copied().ok_or("unterminated string")?;
            self.pos += 1;
            match ch {
                '"' => return Ok(out),
                '\\' => {
                    let e = self.chars.get(self.pos).copied().ok_or("unterminated escape")?;
                    self.pos += 1;
                    match e {
                        '"' => out.push('"'),
                        '\\' => out.push('\\'),
                        '/' => out.push('/'),
                        'b' => out.push('\u{0008}'),
                        'f' => out.push('\u{000C}'),
                        'n' => out.push('\n'),
                        'r' => out.push('\r'),
                        't' => out.push('\t'),
                        'u' => {
                            let hi = self.parse_hex4()?;
                            if (0xD800..0xDC00).contains(&hi) {
                                // 高代理须紧跟 \uDC00-\uDFFF 低代理
                                if self.chars.get(self.pos).copied() == Some('\\')
                                    && self.chars.get(self.pos + 1).copied() == Some('u')
                                {
                                    self.pos += 2;
                                    let lo = self.parse_hex4()?;
                                    if !(0xDC00..0xE000).contains(&lo) {
                                        return Err("lone high surrogate".to_string());
                                    }
                                    let cp = 0x10000
                                        + ((hi - 0xD800) << 10)
                                        + (lo - 0xDC00);
                                    out.push(
                                        char::from_u32(cp).ok_or("bad surrogate pair")?,
                                    );
                                } else {
                                    return Err("lone high surrogate".to_string());
                                }
                            } else if (0xDC00..0xE000).contains(&hi) {
                                return Err("lone low surrogate".to_string());
                            } else {
                                out.push(char::from_u32(hi).ok_or("bad \\u escape")?);
                            }
                        }
                        _ => return Err(format!("bad escape '\\{}'", e)),
                    }
                }
                c if (c as u32) < 0x20 => return Err("unescaped control in string".to_string()),
                c => out.push(c),
            }
        }
    }

    fn parse_hex4(&mut self) -> Result<u32, String> {
        if self.pos + 4 > self.chars.len() {
            return Err("truncated \\u escape".to_string());
        }
        let mut v: u32 = 0;
        for i in 0..4 {
            let d = self.chars[self.pos + i]
                .to_digit(16)
                .ok_or("bad hex in \\u escape")?;
            v = v * 16 + d;
        }
        self.pos += 4;
        Ok(v)
    }

    /// 解析 JSON 整数 → i64（fastjson 写 offset 为纯整数；溢出/小数均拒绝）。
    fn parse_long(&mut self) -> Result<i64, String> {
        self.ws();
        let mut neg = false;
        if self.chars.get(self.pos).copied() == Some('-') {
            neg = true;
            self.pos += 1;
        }
        let start = self.pos;
        while matches!(self.chars.get(self.pos).copied(), Some('0'..='9')) {
            self.pos += 1;
        }
        if start == self.pos {
            return Err("expected integer".to_string());
        }
        let mut v: i64 = 0;
        for ch in &self.chars[start..self.pos] {
            let d = (*ch as i64) - ('0' as i64);
            v = v
                .checked_mul(10)
                .and_then(|x| x.checked_add(d))
                .ok_or("integer overflow")?;
        }
        if neg {
            // i64::MIN 的绝对值溢出问题：-9223372036854775808 的逐位累加恰为 MAX+1；
            // checked_neg 在 MIN 处返回 None → 拒绝，属可接受的严格性
            //（线上 offset 恒 ≥0，从无此边界）。
            v = v.checked_neg().ok_or("integer overflow")?;
        }
        Ok(v)
    }

    /// 截取从当前 `{` 起配平的对象子串（含起止括号；串内转义/嵌套已处理）。
    fn capture_object(&mut self) -> Result<String, String> {
        self.ws();
        if self.chars.get(self.pos).copied() != Some('{') {
            return Err("expected '{' for object key".to_string());
        }
        let start = self.pos;
        let mut depth: usize = 0;
        let mut in_str = false;
        let mut i = start;
        while i < self.chars.len() {
            let ch = self.chars[i];
            if in_str {
                if ch == '\\' {
                    i += 2;
                    continue;
                } else if ch == '"' {
                    in_str = false;
                }
                i += 1;
                continue;
            }
            match ch {
                '"' => in_str = true,
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        let s: String = self.chars[start..=i].iter().collect();
                        self.pos = i + 1;
                        return Ok(s);
                    }
                }
                _ => {}
            }
            i += 1;
        }
        Err("unterminated object".to_string())
    }

    /// 跳过任意 JSON 值（未知字段用；对象/数组配平，字符串/数/字面量直跳）。
    fn skip_value(&mut self) -> Result<(), String> {
        self.ws();
        match self.chars.get(self.pos).copied() {
            Some('"') => {
                self.parse_string()?;
                Ok(())
            }
            Some('{') => {
                self.capture_object()?;
                Ok(())
            }
            Some('[') => {
                self.pos += 1;
                let mut depth: usize = 1;
                let mut in_str = false;
                while self.pos < self.chars.len() {
                    let ch = self.chars[self.pos];
                    if in_str {
                        if ch == '\\' {
                            self.pos += 2;
                            continue;
                        } else if ch == '"' {
                            in_str = false;
                        }
                        self.pos += 1;
                        continue;
                    }
                    match ch {
                        '"' => in_str = true,
                        '[' => depth += 1,
                        ']' => {
                            depth -= 1;
                            if depth == 0 {
                                self.pos += 1;
                                return Ok(());
                            }
                        }
                        _ => {}
                    }
                    self.pos += 1;
                }
                Err("unterminated array".to_string())
            }
            Some(c) if c == '-' || c.is_ascii_digit() => {
                self.parse_long()?;
                // 小数/指数不是 offset 合法形态，但未知字段应宽容跳过：
                // 若紧跟 .eE 则吞掉相应尾巴。
                while matches!(self.chars.get(self.pos).copied(), Some('0'..='9' | '.' | 'e' | 'E' | '+' | '-')) {
                    self.pos += 1;
                }
                Ok(())
            }
            _ => {
                for lit in ["true", "false", "null"] {
                    if self.eat_literal(lit) {
                        return Ok(());
                    }
                }
                Err("bad value".to_string())
            }
        }
    }
}

// ---------------------------------------------------------------------------
// GetConsumerStatusBody 编解码 —— 1:1 对齐
// org.apache.rocketmq.common.protocol.body.GetConsumerStatusBody
// （221 getConsumeStatus 回包体，已废弃但仍需回包）
// ---------------------------------------------------------------------------

/// Java: `GetConsumerStatusBody{messageQueueTable: Map<MessageQueue, Long>}`。
///
/// 线字节形态与 ResetOffsetBody 同构（fastjson 私有形态）：
/// `{"messageQueueTable":{<mq-json>:<offset>,...}}`，`<mq-json>` 字段字母序
/// brokerName/queueId/topic，裸对象作键；空表 → `{"messageQueueTable":{}}`。
/// 解码宽容度与 ResetOffsetBody 同（裸键/加引号键串、未知字段忽略、重复键后写覆盖）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetConsumerStatusBody {
    /// 对齐 Java `messageQueueTable`（Java 为 HashMap，序未定义；此处 Vec 保线序，
    /// 解码遇重复键按 HashMap 语义“后写覆盖先写”合并）。
    pub message_queue_table: Vec<(MessageQueue, i64)>,
}

/// Java: `GetConsumerStatusBody.encode()`（`RemotingSerializable.encode` → fastjson 紧凑串）。
/// HashMap 迭代序（Java 未排序）；此处按切片序写出，线序由调用方决定。
pub fn encode_get_consumer_status_body(body: &GetConsumerStatusBody) -> Vec<u8> {
    let mut s = String::from("{\"messageQueueTable\":{");
    let mut first = true;
    for (mq, offset) in body.message_queue_table.iter() {
        if !first {
            s.push(',');
        }
        first = false;
        s.push_str("{\"brokerName\":\"");
        s.push_str(&escape_json_string(&mq.broker_name));
        s.push_str("\",\"queueId\":");
        s.push_str(&mq.queue_id.to_string());
        s.push_str(",\"topic\":\"");
        s.push_str(&escape_json_string(&mq.topic));
        s.push_str("\"}:");
        s.push_str(&offset.to_string());
    }
    s.push_str("}}");
    s.into_bytes()
}

/// Java: `GetConsumerStatusBody.decode(bytes, GetConsumerStatusBody.class)`。
/// 接受/拒绝规则与 [`decode_reset_offset_body`] 同（外层键名换为 `messageQueueTable`）。
pub fn decode_get_consumer_status_body(bytes: &[u8]) -> Result<GetConsumerStatusBody, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("body is not utf-8: {}", e))?;
    let mut c = JsonCursor::new(text);
    c.ws();
    c.expect('{')?;
    let mut table = Vec::new();
    c.ws();
    if c.eat('}') {
        c.ws();
        c.expect_end()?;
        return Ok(GetConsumerStatusBody {
            message_queue_table: table,
        });
    }
    loop {
        let key = c.parse_string()?;
        c.ws();
        c.expect(':')?;
        c.ws();
        if key == "messageQueueTable" {
            if c.eat_literal("null") {
                // 显式 null 表 → 空表（与 220 ResetOffsetBody 同例，偏差见该函数注释）。
            } else {
                c.expect('{')?;
                c.ws();
                if !c.eat('}') {
                    loop {
                        c.ws();
                        let mq = if c.peek_is('{') {
                            let raw = c.capture_object()?;
                            parse_mq_object(&raw)?
                        } else if c.peek_is('"') {
                            let inner = c.parse_string()?;
                            parse_mq_object(&inner)?
                        } else {
                            return Err("messageQueueTable key must be a MessageQueue object".to_string());
                        };
                        c.ws();
                        c.expect(':')?;
                        c.ws();
                        let offset = c.parse_long()?;
                        match table.iter_mut().find(|(m, _)| *m == mq) {
                            Some(slot) => slot.1 = offset,
                            None => table.push((mq, offset)),
                        }
                        c.ws();
                        if c.eat(',') {
                            continue;
                        }
                        c.expect('}')?;
                        break;
                    }
                }
            }
        } else {
            c.skip_value()?;
        }
        c.ws();
        if c.eat(',') {
            c.ws();
            if c.peek_is('}') {
                return Err("trailing comma in GetConsumerStatusBody".to_string());
            }
            continue;
        }
        c.expect('}')?;
        break;
    }
    c.ws();
    c.expect_end()?;
    Ok(GetConsumerStatusBody {
        message_queue_table: table,
    })
}

// ---------------------------------------------------------------------------
// ConsumerRunningInfo 编解码 —— 精简版 1:1（子集）
// org.apache.rocketmq.common.protocol.body.ConsumerRunningInfo
// （307 getConsumerRunningInfo 回包体）
// ---------------------------------------------------------------------------

/// Java: `ConsumerRunningInfo` 的 std-only 精简版。
///
/// Java 全量字段（ConsumerRunningInfo.java）：`properties`（Properties）、
/// `subscriptionSet`（Set\<SubscriptionData\>）、`statusTable`
///（TreeMap\<String, ConsumeStatus\>）、`jstack`（String）。
/// 此处仅建模 `properties` + `jstack`；`subscriptionSet` 恒写 `[]`、
/// `statusTable` 恒写 `{}`（解码侧忽略），ConsumeStatus/SubscriptionData 明细不建模——
/// 偏差已注并上报 deviations。
///
/// 线字节（字母序写出；Java fastjson 为声明序 properties/subscriptionSet/statusTable/jstack——
/// 顺序偏差已注）：
/// `{"jstack":"...","properties":{"k":"v"},"statusTable":{},"subscriptionSet":[]}`；
/// `jstack` 为 None 时省略该键（对齐 fastjson 默认忽略 null：WriteMapNullValue 关闭）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerRunningInfo {
    /// 对齐 Java `properties`（BTreeMap 保写出序确定；解码接受任意序）。
    pub properties: BTreeMap<String, String>,
    /// 对齐 Java `jstack`（307 分支 jstackEnable=true 时由调用方回填；None 表无栈串）。
    pub jstack: Option<String>,
}

impl ConsumerRunningInfo {
    /// 空运行信息（properties 空、jstack 无；对齐 Java new 出的空壳，再由回调填充）。
    pub fn empty() -> Self {
        Self {
            properties: BTreeMap::new(),
            jstack: None,
        }
    }
}

/// Java: `ConsumerRunningInfo.encode()` 的精简版（`RemotingSerializable.encode` → fastjson）。
pub fn encode_consumer_running_info(info: &ConsumerRunningInfo) -> Vec<u8> {
    let mut s = String::from("{");
    let mut first = true;
    if let Some(jstack) = info.jstack.as_deref() {
        s.push_str("\"jstack\":\"");
        s.push_str(&escape_json_string(jstack));
        s.push('"');
        first = false;
    }
    if !first {
        s.push(',');
    }
    s.push_str("\"properties\":{");
    let mut pfirst = true;
    for (k, v) in info.properties.iter() {
        if !pfirst {
            s.push(',');
        }
        pfirst = false;
        s.push('"');
        s.push_str(&escape_json_string(k));
        s.push_str("\":\"");
        s.push_str(&escape_json_string(v));
        s.push('"');
    }
    // 精简版占位：恒空（见结构体注释的偏差说明）。
    s.push_str("},\"statusTable\":{},\"subscriptionSet\":[]}");
    s.into_bytes()
}

/// Java: `ConsumerRunningInfo.decode(bytes, ConsumerRunningInfo.class)` 的精简版。
/// 接受：缺 `properties`（视为空）、缺/`null` 的 `jstack`（视为 None）、
/// `statusTable`/`subscriptionSet` 任意形态（跳过）；未知顶层字段忽略。
/// 拒绝：截断/错字 JSON、非字符串的 properties 值、非字符串的 jstack、顶层尾随垃圾。
pub fn decode_consumer_running_info(bytes: &[u8]) -> Result<ConsumerRunningInfo, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("body is not utf-8: {}", e))?;
    let mut c = JsonCursor::new(text);
    c.ws();
    c.expect('{')?;
    let mut properties = BTreeMap::new();
    let mut jstack: Option<String> = None;
    c.ws();
    if c.eat('}') {
        c.ws();
        c.expect_end()?;
        return Ok(ConsumerRunningInfo { properties, jstack });
    }
    loop {
        let key = c.parse_string()?;
        c.ws();
        c.expect(':')?;
        c.ws();
        match key.as_str() {
            "properties" => {
                if c.eat_literal("null") {
                    // null properties → 空（fastjson 语义宽容；Java 侧为 null，此处空表等价）。
                } else {
                    c.expect('{')?;
                    c.ws();
                    if !c.eat('}') {
                        loop {
                            let k = c.parse_string()?;
                            c.ws();
                            c.expect(':')?;
                            c.ws();
                            let v = c.parse_string()?;
                            properties.insert(k, v);
                            c.ws();
                            if c.eat(',') {
                                c.ws();
                                if c.peek_is('}') {
                                    return Err("trailing comma in properties".to_string());
                                }
                                continue;
                            }
                            c.expect('}')?;
                            break;
                        }
                    }
                }
            }
            "jstack" => {
                if c.eat_literal("null") {
                    jstack = None;
                } else {
                    jstack = Some(c.parse_string()?);
                }
            }
            _ => c.skip_value()?,
        }
        c.ws();
        if c.eat(',') {
            c.ws();
            if c.peek_is('}') {
                return Err("trailing comma in ConsumerRunningInfo".to_string());
            }
            continue;
        }
        c.expect('}')?;
        break;
    }
    c.ws();
    c.expect_end()?;
    Ok(ConsumerRunningInfo { properties, jstack })
}

// ---------------------------------------------------------------------------
// ConsumeMessageDirectlyResult 编解码 —— 精简版 1:1（子集）
// org.apache.rocketmq.common.protocol.body.ConsumeMessageDirectlyResult
// （309 consumeMessageDirectly 回包体）
// ---------------------------------------------------------------------------

/// Java: `ConsumeMessageDirectlyResult`（ConsumeMessageDirectlyResult.java）。
///
/// Java 字段：`order`（boolean，默认 false）、`autoCommit`（boolean，默认 true）、
/// `consumeResult`（ConsumeConcurrentlyStatus 枚举：CONSUME_SUCCESS/RECONSUME_LATER）、
/// `remark`（String）。`consumeResult` 此处按字符串透传（未知枚举不断言，由调用方约定，
/// 回调侧只产生 Java 枚举名）。
///
/// 线字节（字母序写出；Java fastjson 为声明序 order/autoCommit/consumeResult/remark——
/// 顺序偏差已注）：
/// `{"autoCommit":true,"consumeResult":"CONSUME_SUCCESS","order":false,"remark":"..."}`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumeMessageDirectlyResult {
    /// 对齐 Java `order`。
    pub order: bool,
    /// 对齐 Java `autoCommit`。
    pub auto_commit: bool,
    /// 对齐 Java `consumeResult`（枚举名透传，如 "CONSUME_SUCCESS"）。
    pub consume_result: String,
    /// 对齐 Java `remark`。
    pub remark: String,
}

impl std::fmt::Display for ConsumeMessageDirectlyResult {
    /// Java: `ConsumeMessageDirectlyResult#toString`（`toString.java` 行内拼接）：
    /// `"ConsumeMessageDirectlyResult [order=" + … + ", spentTimeMills=" + … + "]"`。
    /// 偏差：本子集无 `spentTimeMills` 字段（编解码同为四键子集，见结构体注），
    /// 展示面止于 `remark`（`queryMsgById/queryMsgByUniqueKey` 的 `printf("%s", result)` 面）。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ConsumeMessageDirectlyResult [order={}, autoCommit={}, consumeResult={}, remark={}]",
            self.order, self.auto_commit, self.consume_result, self.remark
        )
    }
}

/// Java: `ConsumeMessageDirectlyResult.encode()`（`RemotingSerializable.encode` → fastjson）。
pub fn encode_consume_message_directly_result(r: &ConsumeMessageDirectlyResult) -> Vec<u8> {
    let mut s = String::from("{\"autoCommit\":");
    s.push_str(if r.auto_commit { "true" } else { "false" });
    s.push_str(",\"consumeResult\":\"");
    s.push_str(&escape_json_string(&r.consume_result));
    s.push_str("\",\"order\":");
    s.push_str(if r.order { "true" } else { "false" });
    s.push_str(",\"remark\":\"");
    s.push_str(&escape_json_string(&r.remark));
    s.push_str("\"}");
    s.into_bytes()
}

/// Java: `ConsumeMessageDirectlyResult.decode(bytes, ConsumeMessageDirectlyResult.class)`。
/// 四键缺一不可（`order`/`autoCommit` 须为 true/false 字面量）；未知字段忽略；
/// 截断/错字/类型不符/尾随垃圾均拒绝（调用方记 warn + SYSTEM_ERROR）。
pub fn decode_consume_message_directly_result(
    bytes: &[u8],
) -> Result<ConsumeMessageDirectlyResult, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("body is not utf-8: {}", e))?;
    let mut c = JsonCursor::new(text);
    c.ws();
    c.expect('{')?;
    let mut order: Option<bool> = None;
    let mut auto_commit: Option<bool> = None;
    let mut consume_result: Option<String> = None;
    let mut remark: Option<String> = None;
    c.ws();
    if c.eat('}') {
        return Err("empty ConsumeMessageDirectlyResult".to_string());
    }
    loop {
        let key = c.parse_string()?;
        c.ws();
        c.expect(':')?;
        c.ws();
        match key.as_str() {
            "order" | "autoCommit" => {
                let v = if c.eat_literal("true") {
                    true
                } else if c.eat_literal("false") {
                    false
                } else {
                    return Err(format!("{} must be true/false", key));
                };
                if key == "order" {
                    order = Some(v);
                } else {
                    auto_commit = Some(v);
                }
            }
            "consumeResult" => consume_result = Some(c.parse_string()?),
            "remark" => remark = Some(c.parse_string()?),
            _ => c.skip_value()?,
        }
        c.ws();
        if c.eat(',') {
            c.ws();
            if c.peek_is('}') {
                return Err("trailing comma in ConsumeMessageDirectlyResult".to_string());
            }
            continue;
        }
        c.expect('}')?;
        break;
    }
    c.ws();
    c.expect_end()?;
    match (order, auto_commit, consume_result, remark) {
        (Some(order), Some(auto_commit), Some(consume_result), Some(remark)) => {
            Ok(ConsumeMessageDirectlyResult {
                order,
                auto_commit,
                consume_result,
                remark,
            })
        }
        _ => Err("ConsumeMessageDirectlyResult missing order/autoCommit/consumeResult/remark"
            .to_string()),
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

    // ------------------------------------------------------------------
    // 40 / 220 分支测试 —— 对齐 ClientRemotingProcessor 133-162 行
    // ------------------------------------------------------------------

    use std::sync::atomic::{AtomicUsize, Ordering};

    fn notify_request() -> RemotingCommand {
        // Java: NotifyConsumerIdsChangedRequestHeader{consumerGroup}（checkFields 为空）
        let mut req = RemotingCommand::create_request(RequestCode::NotifyConsumerIdsChanged);
        req.set_ext_field("consumerGroup", "CID_TEST");
        req.mark_oneway();
        req
    }

    fn reset_request(body: Option<Vec<u8>>) -> RemotingCommand {
        // Java: ResetOffsetRequestHeader{topic,group,timestamp,isForce}（checkFields 为空）
        let mut req = RemotingCommand::create_request(RequestCode::ResetConsumerClientOffset);
        req.set_ext_field("topic", "TopicA");
        req.set_ext_field("group", "CID_TEST");
        req.set_ext_field("timestamp", "1720000000000");
        req.set_ext_field("isForce", "true");
        req.body = body;
        req.mark_oneway();
        req
    }

    fn mq(topic: &str, broker: &str, qid: i32) -> MessageQueue {
        MessageQueue {
            topic: topic.to_string(),
            broker_name: broker.to_string(),
            queue_id: qid,
        }
    }

    /// 40 分支：回调恰触发一次 + SUCCESS 空响应（oneway 抑制写出）。
    /// Java: notifyConsumerIdsChanged → rebalanceImmediately()（141 行）。
    #[test]
    fn notify_fires_rebalance_once() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let hits = Arc::new(AtomicUsize::new(0));
        let h = Arc::clone(&hits);
        proc.set_on_rebalance(Arc::new(move || {
            h.fetch_add(1, Ordering::SeqCst);
        }));
        let resp = proc.notify_consumer_ids_changed(&notify_request());
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    /// 编解码黄金字节：fastjson 探针实测形态（裸对象键 + 字母序字段）。
    #[test]
    fn reset_body_golden_bytes() {
        let body = ResetOffsetBody {
            offset_table: vec![(mq("TopicA", "broker-a", 0), 123)],
        };
        let bytes = encode_reset_offset_body(&body);
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            "{\"offsetTable\":{{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"TopicA\"}:123}}"
        );
        // 空表 → {"offsetTable":{}}（探针 EMPTY 形态）
        let empty = encode_reset_offset_body(&ResetOffsetBody::empty());
        assert_eq!(String::from_utf8(empty).unwrap(), "{\"offsetTable\":{}}");
    }

    /// 220 分支：解码自家编码体 → 逐条目回调（topic, queueId, offset）。
    /// Java: resetOffset → ResetOffsetBody.decode → resetOffset(topic, group, table)（157-160 行）。
    #[test]
    fn reset_decodes_own_body_and_fires_per_entry() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let got: Arc<Mutex<Vec<(String, i32, i64)>>> = Arc::new(Mutex::new(Vec::new()));
        let g = Arc::clone(&got);
        proc.set_on_reset_offset(Arc::new(move |t: &str, q: i32, o: i64| {
            g.lock().unwrap().push((t.to_string(), q, o));
        }));
        let body = ResetOffsetBody {
            offset_table: vec![
                (mq("TopicA", "broker-a", 0), 123),
                (mq("TopicA", "broker-a", 1), 456),
                (mq("T\"\\中", "b", -7), -3),
            ],
        };
        let req = reset_request(Some(encode_reset_offset_body(&body)));
        let resp = proc.reset_offset(&req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let mut fired = got.lock().unwrap().clone();
        fired.sort();
        assert_eq!(
            fired,
            vec![
                ("T\"\\中".to_string(), -7, -3),
                ("TopicA".to_string(), 0, 123),
                ("TopicA".to_string(), 1, 456),
            ]
        );
    }

    /// 220 分支：坏 body → SUCCESS 空响应 + 无回调。
    /// Java: ResetOffsetBody.decode 抛 JSONException（探针 BAD 形态）；此处 warn 吞掉。
    #[test]
    fn reset_bad_body_returns_success_without_callback() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let hits = Arc::new(AtomicUsize::new(0));
        let h = Arc::clone(&hits);
        proc.set_on_reset_offset(Arc::new(move |_: &str, _: i32, _: i64| {
            h.fetch_add(1, Ordering::SeqCst);
        }));
        let req = reset_request(Some(b"not json{{".to_vec()));
        let resp = proc.reset_offset(&req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        // 截断的裸键对象同样拒绝
        let cut = reset_request(Some(
            "{\"offsetTable\":{{\"brokerName\":\"b\",\"queueId\":0,\"topic\":\"t\"}:12".as_bytes().to_vec(),
        ));
        let resp2 = proc.reset_offset(&cut);
        assert_eq!(resp2.code, ResponseCode::Success as i32);
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    /// 未注册回调（unknown-group 同例）：40/220 均 SUCCESS + 静默（无 panic、无回调）。
    /// 220 含 None body（Java 跳过解码、空表）与合法 body 两路。
    #[test]
    fn no_callbacks_registered_returns_success_silently() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let r40 = proc.notify_consumer_ids_changed(&notify_request());
        assert_eq!(r40.code, ResponseCode::Success as i32);
        let r220_none = proc.reset_offset(&reset_request(None));
        assert_eq!(r220_none.code, ResponseCode::Success as i32);
        let body = ResetOffsetBody {
            offset_table: vec![(mq("TopicA", "broker-a", 0), 9)],
        };
        let r220 = proc.reset_offset(&reset_request(Some(encode_reset_offset_body(&body))));
        assert_eq!(r220.code, ResponseCode::Success as i32);
    }

    /// 分发器：40/220 经 process_request 与直调一致；未知码走 default null 等价。
    /// Java: processRequest switch（67-92 行）+ default return null。
    #[test]
    fn process_request_dispatches_40_and_220() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let hits = Arc::new(AtomicUsize::new(0));
        let h = Arc::clone(&hits);
        proc.set_on_rebalance(Arc::new(move || {
            h.fetch_add(1, Ordering::SeqCst);
        }));
        let r = proc.process_request(&notify_request());
        assert_eq!(r.code, ResponseCode::Success as i32);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        let offs: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
        let o = Arc::clone(&offs);
        proc.set_on_reset_offset(Arc::new(move |_: &str, _: i32, v: i64| {
            o.lock().unwrap().push(v);
        }));
        let body = ResetOffsetBody {
            offset_table: vec![(mq("TopicA", "broker-a", 2), 77)],
        };
        let r2 = proc.process_request(&reset_request(Some(encode_reset_offset_body(&body))));
        assert_eq!(r2.code, ResponseCode::Success as i32);
        assert_eq!(*offs.lock().unwrap(), vec![77]);
        // 未移植码 → default null 等价
        let mut unknown = RemotingCommand::create_request(RequestCode::HeartBeat);
        unknown.code = 9999;
        let r3 = proc.process_request(&unknown);
        assert_eq!(r3.code, ResponseCode::Success as i32);
    }

    // ------------------------------------------------------------------
    // 221 / 307 / 309 / 326 分支测试 —— 对齐 ClientRemotingProcessor 164-258 行
    // ------------------------------------------------------------------

    fn status_request(topic: Option<&str>, group: Option<&str>) -> RemotingCommand {
        // Java: GetConsumerStatusRequestHeader{topic, group}（@CFNotNull）
        let mut req = RemotingCommand::create_request(RequestCode::GetConsumerStatusFromClient);
        if let Some(t) = topic {
            req.set_ext_field("topic", t);
        }
        if let Some(g) = group {
            req.set_ext_field("group", g);
        }
        req
    }

    fn running_request(group: Option<&str>, jstack: Option<&str>) -> RemotingCommand {
        // Java: GetConsumerRunningInfoRequestHeader{consumerGroup, jstackEnable}
        let mut req = RemotingCommand::create_request(RequestCode::GetConsumerRunningInfo);
        if let Some(g) = group {
            req.set_ext_field("consumerGroup", g);
        }
        if let Some(j) = jstack {
            req.set_ext_field("jstackEnable", j);
        }
        req
    }

    fn direct_request(
        group: Option<&str>,
        broker: Option<&str>,
        body: Option<Vec<u8>>,
    ) -> RemotingCommand {
        // Java: ConsumeMessageDirectlyResultRequestHeader{consumerGroup, brokerName} + 消息体
        let mut req = RemotingCommand::create_request(RequestCode::ConsumeMessageDirectly);
        if let Some(g) = group {
            req.set_ext_field("consumerGroup", g);
        }
        if let Some(b) = broker {
            req.set_ext_field("brokerName", b);
        }
        req.body = body;
        req
    }

    fn reply_request(sys_flag: &str, with_addrs: bool) -> RemotingCommand {
        // Java: ReplyMessageRequestHeader 全字段（键名与 Java 字段名一致）
        use crate::common::message::encode_properties;
        let mut req = RemotingCommand::create_request(RequestCode::PushReplyMessageToClient);
        req.set_ext_field("topic", "ReplyTopic");
        req.set_ext_field("queueId", "7");
        req.set_ext_field("storeTimestamp", "1720000000001");
        if with_addrs {
            req.set_ext_field("bornHost", "127.0.0.1:10911");
            req.set_ext_field("storeHost", "127.0.0.1:10911");
        }
        req.set_ext_field("sysFlag", sys_flag);
        req.set_ext_field("flag", "5");
        let mut props = HashMap::new();
        props.insert(
            message_const::PROPERTY_CORRELATION_ID.to_string(),
            "corr-1".to_string(),
        );
        props.insert("K".to_string(), "V".to_string());
        req.set_ext_field(
            "properties",
            &String::from_utf8(encode_properties(&props)).unwrap(),
        );
        req.set_ext_field("bornTimestamp", "1720000000000");
        req.set_ext_field("reconsumeTimes", "2");
        req.body = Some(b"reply-body".to_vec());
        req
    }

    fn direct_body(group: &str) -> Vec<u8> {
        let mut m = half_msg(group);
        m.queue_id = 4;
        MessageDecoder::encode(&MessageExtBrokerInner::from_ext(m))
    }

    /// 221 金字节：外层键 messageQueueTable，MQ 键形态与 220 同（裸对象 + 字母序）。
    #[test]
    fn status_body_golden_bytes() {
        let body = GetConsumerStatusBody {
            message_queue_table: vec![(mq("TopicA", "broker-a", 0), 123)],
        };
        assert_eq!(
            String::from_utf8(encode_get_consumer_status_body(&body)).unwrap(),
            "{\"messageQueueTable\":{{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"TopicA\"}:123}}"
        );
        let empty = encode_get_consumer_status_body(&GetConsumerStatusBody {
            message_queue_table: Vec::new(),
        });
        assert_eq!(String::from_utf8(empty).unwrap(), "{\"messageQueueTable\":{}}");
    }

    /// 221：无回调 → 空表 SUCCESS（对齐 Java 无 consumer 时的空 map）。
    #[test]
    fn status_no_callback_returns_empty_success() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let resp = proc.get_consume_status(&status_request(Some("TopicA"), Some("CID_TEST")));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let body = decode_get_consumer_status_body(&resp.body.unwrap()).unwrap();
        assert!(body.message_queue_table.is_empty());
    }

    /// 221：回调表 → SUCCESS + 自家编码往返；缺 group → SYSTEM_ERROR。
    /// Java: getConsumeStatus（164-177 行，已废弃）。
    #[test]
    fn status_callback_table_roundtrip() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        proc.set_on_get_consume_status(Arc::new(|t: &str, g: &str| {
            assert_eq!(t, "TopicA");
            assert_eq!(g, "CID_TEST");
            vec![(mq("TopicA", "broker-a", 0), 11), (mq("TopicA", "broker-a", 1), 22)]
        }));
        let resp = proc.get_consume_status(&status_request(Some("TopicA"), Some("CID_TEST")));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let body = decode_get_consumer_status_body(&resp.body.unwrap()).unwrap();
        assert_eq!(
            body.message_queue_table,
            vec![(mq("TopicA", "broker-a", 0), 11), (mq("TopicA", "broker-a", 1), 22)]
        );
        // 缺 group（@CFNotNull）→ SYSTEM_ERROR
        let bad = proc.get_consume_status(&status_request(Some("TopicA"), None));
        assert_eq!(bad.code, ResponseCode::SystemError as i32);
        let bad2 = proc.get_consume_status(&status_request(None, Some("CID_TEST")));
        assert_eq!(bad2.code, ResponseCode::SystemError as i32);
    }

    /// 307：无 group/未注册 → SYSTEM_ERROR + 原文 remark。
    /// Java: getConsumerRunningInfo 未命中分支（195-198 行）。
    #[test]
    fn running_no_group_returns_system_error() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let resp = proc.get_consumer_running_info(&running_request(Some("CID_MISS"), None));
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The Consumer Group <CID_MISS> not exist in this consumer")
        );
        // 缺 consumerGroup → <null>（对齐 Java 字符串拼接 null 语义）
        let resp2 = proc.get_consumer_running_info(&running_request(None, None));
        assert_eq!(resp2.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp2.remark.as_deref(),
            Some("The Consumer Group <null> not exist in this consumer")
        );
    }

    /// 307：jstack 开关 → 开则回填占位串，关则无 jstack 键；往返解码一致。
    /// Java: getConsumerRunningInfo jstack 分支（187-191 行）。
    #[test]
    fn running_jstack_switch() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        proc.set_on_consumer_running_info(Arc::new(|g: &str| {
            assert_eq!(g, "CID_TEST");
            let mut info = ConsumerRunningInfo::empty();
            info.properties
                .insert("consumerGroup".to_string(), "CID_TEST".to_string());
            Some(info)
        }));
        let on = proc.get_consumer_running_info(&running_request(Some("CID_TEST"), Some("true")));
        assert_eq!(on.code, ResponseCode::Success as i32);
        let info_on = decode_consumer_running_info(&on.body.unwrap()).unwrap();
        assert!(info_on.jstack.unwrap().contains("CID_TEST"));
        assert_eq!(
            info_on.properties.get("consumerGroup").map(String::as_str),
            Some("CID_TEST")
        );
        let off = proc.get_consumer_running_info(&running_request(Some("CID_TEST"), None));
        assert_eq!(off.code, ResponseCode::Success as i32);
        let raw = String::from_utf8(off.body.unwrap()).unwrap();
        assert!(!raw.contains("jstack"), "jstack 关闭时不得出现 jstack 键，得: {}", raw);
        let info_off = decode_consumer_running_info(raw.as_bytes()).unwrap();
        assert_eq!(info_off.jstack, None);
    }

    /// 309 金字节：字母序四键（顺序与 Java 声明序的偏差见注释）。
    #[test]
    fn direct_result_golden_bytes() {
        let r = ConsumeMessageDirectlyResult {
            order: false,
            auto_commit: true,
            consume_result: "CONSUME_SUCCESS".to_string(),
            remark: "ok".to_string(),
        };
        assert_eq!(
            String::from_utf8(encode_consume_message_directly_result(&r)).unwrap(),
            "{\"autoCommit\":true,\"consumeResult\":\"CONSUME_SUCCESS\",\"order\":false,\"remark\":\"ok\"}"
        );
        let back =
            decode_consume_message_directly_result(br#"{"autoCommit":true,"consumeResult":"CONSUME_SUCCESS","order":false,"remark":"ok"}"#)
                .unwrap();
        assert_eq!(back, r);
    }

    /// 309：命中回调 → SUCCESS + 结果往返；回调可见 msg/group/brokerName。
    /// Java: consumeMessageDirectly 命中分支（215-217 行）。
    #[test]
    fn direct_happy_path() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        proc.set_on_consume_message_directly(Arc::new(
            |msg: &MessageExt, group: &str, broker: Option<&str>| {
                assert_eq!(group, "CID_TEST");
                assert_eq!(broker, Some("broker-a"));
                assert_eq!(msg.queue_id, 4);
                Some(ConsumeMessageDirectlyResult {
                    order: false,
                    auto_commit: true,
                    consume_result: "CONSUME_SUCCESS".to_string(),
                    remark: "ok".to_string(),
                })
            },
        ));
        let req = direct_request(Some("CID_TEST"), Some("broker-a"), Some(direct_body("PID_X")));
        let resp = proc.consume_message_directly(&req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let r = decode_consume_message_directly_result(&resp.body.unwrap()).unwrap();
        assert_eq!(r.consume_result, "CONSUME_SUCCESS");
        assert_eq!(r.remark, "ok");
    }

    /// 309：未注册/坏体/缺 group → SYSTEM_ERROR（Java 空结果 218-221 行 + 解码异常分支）。
    #[test]
    fn direct_missing_group_and_bad_body() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        // 未注册回调 → SYSTEM_ERROR 同文 remark
        let req = direct_request(Some("CID_MISS"), Some("broker-a"), Some(direct_body("PID_X")));
        let resp = proc.consume_message_directly(&req);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The Consumer Group <CID_MISS> not exist in this consumer")
        );
        // 缺 group → <null> 同文
        let req2 = direct_request(None, None, Some(direct_body("PID_X")));
        let resp2 = proc.consume_message_directly(&req2);
        assert_eq!(resp2.code, ResponseCode::SystemError as i32);
        assert!(resp2.remark.unwrap().contains("<null>"));
        // 坏体 → decode message failed
        let req3 = direct_request(Some("CID_TEST"), None, Some(b"bad".to_vec()));
        let resp3 = proc.consume_message_directly(&req3);
        assert_eq!(resp3.code, ResponseCode::SystemError as i32);
        assert_eq!(resp3.remark.as_deref(), Some("decode message failed"));
        // 无体 → decode message failed
        let req4 = direct_request(Some("CID_TEST"), None, None);
        let resp4 = proc.consume_message_directly(&req4);
        assert_eq!(resp4.code, ResponseCode::SystemError as i32);
    }

    /// 326：正常回执 → SUCCESS + ARRIVE_TIME 回填 + 属性/关联号透传 + 回调恰一次。
    /// Java: receiveReplyMessage 成功路径（247-266 行）+ processReplyMessage（275-291 行）。
    #[test]
    fn reply_happy_path_backfills_arrive_time() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let got: Arc<Mutex<Vec<MessageExt>>> = Arc::new(Mutex::new(Vec::new()));
        let g = Arc::clone(&got);
        proc.set_on_reply_message(Arc::new(move |m: &MessageExt| {
            g.lock().unwrap().push(m.clone());
        }));
        let before = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap();
        let resp = proc.receive_reply_message(&reply_request("0", true));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.remark, None);
        let msgs = got.lock().unwrap();
        assert_eq!(msgs.len(), 1);
        let m = &msgs[0];
        assert_eq!(m.message.topic, "ReplyTopic");
        assert_eq!(m.queue_id, 7);
        assert_eq!(m.store_timestamp, 1720000000001);
        assert_eq!(m.message.flag, 5);
        assert_eq!(m.born_timestamp, 1720000000000);
        assert_eq!(m.reconsume_times, 2);
        assert_eq!(
            m.message.properties.get(message_const::PROPERTY_CORRELATION_ID).map(String::as_str),
            Some("corr-1")
        );
        let arrive: i64 = m
            .message
            .properties
            .get(message_const::PROPERTY_REPLY_MESSAGE_ARRIVE_TIME)
            .unwrap()
            .parse()
            .unwrap();
        assert!(arrive >= before, "ARRIVE_TIME 须回填入口 receiveTime");
        assert_eq!(m.message.body, b"reply-body".to_vec());
    }

    /// 326：COMPRESSED_FLAG 置位 → SYSTEM_ERROR + "std-only 无 zip"（Java 为 warn 沿用原体，
    /// 此处显式报错，偏差已注）；垃圾数字段 → "process reply message fail"。
    #[test]
    fn reply_compressed_flag_is_explicit_error() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let hits = Arc::new(AtomicUsize::new(0));
        let h = Arc::clone(&hits);
        proc.set_on_reply_message(Arc::new(move |_: &MessageExt| {
            h.fetch_add(1, Ordering::SeqCst);
        }));
        let resp = proc.receive_reply_message(&reply_request("1", true));
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert!(
            resp.remark.unwrap().contains("std-only 无 zip"),
            "COMPRESSED_FLAG 须报明确的 std-only 无 zip 错误"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        // 垃圾 queueId → catch 全异常等价
        let mut bad = reply_request("0", true);
        bad.set_ext_field("queueId", "not-a-number");
        let resp2 = proc.receive_reply_message(&bad);
        assert_eq!(resp2.code, ResponseCode::SystemError as i32);
        assert_eq!(resp2.remark.as_deref(), Some("process reply message fail"));
    }

    /// 326：未注册回调 → 仍 SUCCESS（对齐 Java 未命中 warn 后 SUCCESS）；缺地址取占位。
    #[test]
    fn reply_no_callback_still_success() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let resp = proc.receive_reply_message(&reply_request("0", false));
        assert_eq!(resp.code, ResponseCode::Success as i32);
    }

    /// 326：ReplyMessageRequestHeader 十字段 ext 往返（to/from_ext_fields）。
    /// Java: ReplyMessageRequestHeader（release-4.9.2 原文）字段集 + string2SocketAddress /
    /// string2messageProperties 口径。
    #[test]
    fn reply_header_ext_fields_roundtrip() {
        let header = ReplyMessageRequestHeader {
            topic: "ReplyTopic".to_string(),
            queue_id: 7,
            store_timestamp: 1720000000001,
            born_host: Some("127.0.0.1:10911".parse().unwrap()),
            store_host: Some("127.0.0.1:10912".parse().unwrap()),
            sys_flag: 0,
            flag: 5,
            properties: HashMap::from([("K".to_string(), "V".to_string())]),
            born_timestamp: 1720000000000,
            reconsume_times: 2,
        };
        let back =
            ReplyMessageRequestHeader::from_ext_fields(&header.to_ext_fields()).unwrap();
        assert_eq!(back.topic, "ReplyTopic");
        assert_eq!(back.queue_id, 7);
        assert_eq!(back.store_timestamp, 1720000000001);
        assert_eq!(
            back.born_host,
            Some("127.0.0.1:10911".parse().unwrap())
        );
        assert_eq!(
            back.store_host,
            Some("127.0.0.1:10912".parse().unwrap())
        );
        assert_eq!(back.sys_flag, 0);
        assert_eq!(back.flag, 5);
        assert_eq!(back.properties.get("K").map(String::as_str), Some("V"));
        assert_eq!(back.born_timestamp, 1720000000000);
        assert_eq!(back.reconsume_times, 2);
        // 缺失键宽容默认（数值 0 / 空串 / 空表 / 地址 None）
        let back2 = ReplyMessageRequestHeader::from_ext_fields(&HashMap::new()).unwrap();
        assert!(back2.born_host.is_none());
        assert!(back2.store_host.is_none());
        assert_eq!(back2.queue_id, 0);
        assert!(back2.properties.is_empty());
        // present-but-garbage → Err（对齐 Java catch 全异常分支）
        for (k, v) in [
            ("queueId", "xx"),
            ("bornHost", "not-an-addr"),
            ("storeTimestamp", "1.5"),
        ] {
            let mut bad = HashMap::new();
            bad.insert(k.to_string(), v.to_string());
            assert!(
                ReplyMessageRequestHeader::from_ext_fields(&bad).is_err(),
                "{} 非法须判错",
                k
            );
        }
    }

    /// 326：命中 RequestFutureTable 时唤醒等待线程并触发 onSuccess，宿主回调不调用。
    /// Java: processReplyMessage 命中分支（275-291 行：putResponse/remove/onSuccess）。
    #[test]
    fn reply_wakes_pending_future_first() {
        use crate::client::producer::{RequestCallback, RequestFutureTable, RequestResponseFuture};
        crate::client::producer::RequestFutureTable::remove("corr-1");
        struct Cb(Arc<AtomicUsize>);
        impl RequestCallback for Cb {
            fn on_success(&self, _: crate::common::message::Message) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            fn on_exception(&self, _: String) {}
        }
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let fallback = Arc::new(AtomicUsize::new(0));
        let f = Arc::clone(&fallback);
        proc.set_on_reply_message(Arc::new(move |_: &MessageExt| {
            f.fetch_add(1, Ordering::SeqCst);
        }));
        let fired = Arc::new(AtomicUsize::new(0));
        let future = Arc::new(RequestResponseFuture::new(
            "corr-1",
            3000,
            Some(Arc::new(Cb(Arc::clone(&fired))) as Arc<dyn RequestCallback>),
        ));
        RequestFutureTable::put("corr-1", Arc::clone(&future));
        let resp = proc.receive_reply_message(&reply_request("0", true));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        // future 已被唤醒并从表中摘除，onSuccess 恰一次，宿主兜底回调零次。
        let got = future.wait_response_message(0);
        assert!(got.is_some());
        assert_eq!(got.unwrap().body, b"reply-body".to_vec());
        assert!(RequestFutureTable::get("corr-1").is_none());
        assert_eq!(fired.load(Ordering::SeqCst), 1);
        assert_eq!(fallback.load(Ordering::SeqCst), 0);
    }

    /// 分发器：221/307/309/326 经 process_request 与直调一致；未知码仍 SUCCESS 空响应。
    /// Java: processRequest switch（67-92 行）+ default return null。
    #[test]
    fn process_request_dispatches_new_branches() {
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        proc.set_on_get_consume_status(Arc::new(|_: &str, _: &str| {
            vec![(mq("TopicA", "broker-a", 0), 5)]
        }));
        let r = proc.process_request(&status_request(Some("TopicA"), Some("G")));
        assert_eq!(r.code, ResponseCode::Success as i32);
        assert!(r.body.is_some());

        proc.set_on_consumer_running_info(Arc::new(|_: &str| {
            Some(ConsumerRunningInfo::empty())
        }));
        let r2 = proc.process_request(&running_request(Some("G"), None));
        assert_eq!(r2.code, ResponseCode::Success as i32);

        proc.set_on_consume_message_directly(Arc::new(
            |_: &MessageExt, _: &str, _: Option<&str>| {
                Some(ConsumeMessageDirectlyResult {
                    order: true,
                    auto_commit: false,
                    consume_result: "RECONSUME_LATER".to_string(),
                    remark: "retry".to_string(),
                })
            },
        ));
        let r3 = proc.process_request(&direct_request(
            Some("G"),
            None,
            Some(direct_body("PID_X")),
        ));
        assert_eq!(r3.code, ResponseCode::Success as i32);
        let back = decode_consume_message_directly_result(&r3.body.unwrap()).unwrap();
        assert_eq!(back.consume_result, "RECONSUME_LATER");

        let got: Arc<Mutex<Vec<MessageExt>>> = Arc::new(Mutex::new(Vec::new()));
        let g = Arc::clone(&got);
        proc.set_on_reply_message(Arc::new(move |m: &MessageExt| {
            g.lock().unwrap().push(m.clone());
        }));
        let r4 = proc.process_request(&reply_request("0", true));
        assert_eq!(r4.code, ResponseCode::Success as i32);
        assert_eq!(got.lock().unwrap().len(), 1);

        // default 未知码保持 SUCCESS 空响应
        let mut unknown = RemotingCommand::create_request(RequestCode::HeartBeat);
        unknown.code = 61234;
        let r5 = proc.process_request(&unknown);
        assert_eq!(r5.code, ResponseCode::Success as i32);
        assert!(r5.body.is_none());
    }
}
