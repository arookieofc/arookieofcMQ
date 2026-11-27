//! client 侧 39/40/220 入口 —— 1:1 对齐
//! org.apache.rocketmq.client.impl.ClientRemotingProcessor
//! + MQClientInstance#selectProducer 的注册表部分。
//!（其余 requestCode 分支随消费侧另行移植。）
//!
//! 已移植分支（对齐 `ClientRemotingProcessor#processRequest` 70-92 行 switch）：
//! - 39 CHECK_TRANSACTION_STATE → checkTransactionState（回查）
//! - 40 NOTIFY_CONSUMER_IDS_CHANGED → notifyConsumerIdsChanged（立即 rebalance）
//! - 220 RESET_CONSUMER_CLIENT_OFFSET → resetOffset（按表重置消费位点）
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
//! 本轮仅加码、分支未移植）；38 = GET_CONSUMER_LIST_BY_GROUP（与 221 无关）。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use super::rebalance::MessageQueue;
use crate::client::transaction::TransactionMQProducer;
use crate::common::message::{message_const, MessageDecoder, MessageExt};
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::remoting::net::ProcessorFn;
use crate::store::transaction::CheckTransactionStateRequestHeader;

/// Java: ClientRemotingProcessor（checkTransactionState / notifyConsumerIdsChanged /
/// resetOffset 三分支；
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
}

impl ClientRemotingProcessor {
    /// 生产构造（broker_addr 即回 37 的目标，如 127.0.0.1:10911）。
    pub fn new(broker_addr: &str) -> Self {
        Self {
            producers: Mutex::new(HashMap::new()),
            broker_addr: broker_addr.to_string(),
            on_rebalance: Mutex::new(None),
            on_reset_offset: Mutex::new(None),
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

    /// Java: processRequest（ClientRemotingProcessor.java 67-92 行 switch）的已移植部分。
    ///
    /// 39 → checkTransactionState；40 → notifyConsumerIdsChanged；
    /// 220 → resetOffset；其余（含 221 getConsumeStatus 等）尚未移植，
    /// 暂按 Java default 分支返回 null 等价（SUCCESS 空响应）。
    /// 注意：220 是否 oneway 由发送方决定；oneway 时 net 层抑制写出，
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
            _ => RemotingCommand::create_response(ResponseCode::Success, request.opaque),
        }
    }

    /// 注册为 RemotingServer client 侧处理器的闭包工厂
    /// （Java: NettyRemotingClient#registerProcessor(..., processor, executor)；
    /// 同一闭包分别注册到 39/40/220 码下，内部分发对齐 processRequest switch）。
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
}
