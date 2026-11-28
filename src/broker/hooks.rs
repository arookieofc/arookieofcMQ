//! mqtrace 钩子 —— 1:1 对齐 `org.apache.rocketmq.broker.mqtrace` 包
//! （`SendMessageHook.java:19-25` / `ConsumeMessageHook.java` /
//! `SendMessageContext.java` / `ConsumeMessageContext.java`）
//! 及三处 processor 的 hook 装配与执行点：
//! - `AbstractSendMessageProcessor.java:74-102`（`buildMsgContext`，
//!   仅钩子存在时构造 + `MSG_REGION`/`TRACE_SWITCH` 回注请求头属性 +
//!   `requestHeader` 字段快照）
//! - `AbstractSendMessageProcessor.java:254-278`（`executeSendMessageHookBefore`：
//!   按请求头刷新 `producerGroup/topic/bodyLength/msgProps/bornHost/brokerAddr/`
//!   `queueId`，逐钩子 `sendMessageBefore`，吞错（`catch Throwable // Ignore`），
//!   回写 `msgProps → requestHeader.properties`）
//! - `AbstractSendMessageProcessor.java:380-398`（`executeSendMessageHookAfter`：
//!   按响应头回填 `msgId/queueId/queueOffset/code/errorMsg` 后逐钩子
//!   `sendMessageAfter`，吞错）
//! - `SendMessageProcessor.java:121-123`（`asyncConsumerSendMsgBack` 的
//!   consume-after：`originMsgId` 非空 + 有钩子时组装上下文并分发）
//! - `SendMessageProcessor.java:464-573`（`handlePutMessageResult` 的 commercial
//!   统计：`COMMERCIAL_OWNER` 取主、`SEND_SUCCESS`/`SEND_FAILURE` 及
//!   `ceil(wrote/SIZE_PER_COUNT)` 配额，`commercialBaseCount` 默认 1）
//! - `PullMessageProcessor.java:329-368`（`hasConsumeMessageHook` 时组装上下文 +
//!   `executeConsumeMessageHookBefore`；注意 Java 此处命名为 Before 但位于
//!   getMessage 之后，属 tag 原文 quirk，本实现同名同位）
//!
//! QUIRK（tag 原文行为，本实现逐字保留）：
//! - 普通 send 路径的 `executeSendMessageHookAfter` 在 4.9.2 中**从未被调用**
//!   （全 tag 唯一调用点是 `ReplyMessageProcessor.java:71`，
//!   即 324/325 回执路径）；`handlePutMessageResult` 只把 commercial 字段填进
//!   上下文而不分发。因此本实现仅在回执路径分发 After，普通路径填充后丢弃。
//! - `SendMessageResponseHeader.java:58-70` 声明 `transactionId` 字段，但
//!   `SendMessageProcessor` 全文件唯一三处 `responseHeader.set*`
//!   （`SendMessageProcessor.java:540-542`：`msgId/queueId/queueOffset`）
//!   从不设置它；`grep setTransactionId` 在 send 路径无命中。
//!   故响应 `transactionId` 恒为空，本实现不回填（见 `apply_put_message_result`
//!   处的注记）。
//!
//! DEVIATIONS（std-only，无线格式影响）：
//! - `bornHost`（Java: `RemotingHelper.parseChannelRemoteAddr(ctx.channel())`）
//!   无 channel，调用方以请求 `bornHost` ext 或空串供给；`brokerAddr`（Java:
//!   `brokerController.getBrokerAddr()`）由调用方（controller 侧）供给。
//! - 钩子异常：Java `catch (Throwable) { // Ignore }`；此处以
//!   `std::panic::catch_unwind` 对等（panic 外的 `Err` 由钩子签名自行处理）。
//! - `BrokerStatsManager` 的计数器本体已建模于 `store::broker_stats`
//!   （`BrokerStatsManager` + `BrokerStats`，25 常量与 inc 系列逐字对齐
//!   4.9.2）；本模块只建模随 hook 上下文走的 commercial 四件套
//!   （`commercialSendStats/Times/Size/Owner`），常量 `COMMERCIAL_OWNER`/
//!   `SIZE_PER_COUNT` 与管理器正源（`BrokerStatsManager.java:55/:57`）一致，
//!   broker 侧把 hook 统计接入 inc 系列时可直接引用。

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, OnceLock};

use crate::common::message::message_const;

/// 属性串 → 表（`MessageDecoder#string2messageProperties`，449-472 行语义：
/// 条目 UTF-16 <3 / key 空 / value 空丢弃；`decode_properties` 即该实现）。
fn props_to_map(props_str: &str) -> HashMap<String, String> {
    crate::common::message::decode_properties(props_str.as_bytes())
}

/// 属性表 → 串（`MessageDecoder#messageProperties2String`，411-447 行；
/// `encode_properties` 的字节即该串的 UTF-8，输入源自 &str 故恒可转回）。
fn props_to_string(props: &HashMap<String, String>) -> String {
    String::from_utf8(crate::common::message::encode_properties(props)).unwrap_or_default()
}

// ---------------------------------------------------------------------------
// 常量 —— 对齐 `store/.../stats/BrokerStatsManager.java`
// ---------------------------------------------------------------------------

/// Java: `BrokerStatsManager.java:55` `COMMERCIAL_OWNER = "Owner"` ——
/// commercial 归属取自主请求 ext 的该键。
pub const COMMERCIAL_OWNER: &str = "Owner";

/// Java: `BrokerStatsManager.java:57` `SIZE_PER_COUNT = 64 * 1024` ——
/// commercial 配额粒度（字节）。
pub const SIZE_PER_COUNT: f64 = 64.0 * 1024.0;

/// Java: `BrokerStatsManager.java:267-277` `StatsType` 中 broker processor
/// 路径实际使用的子集（`SEND_TIMER/SEND_TRANSACTION/PERM_FAILURE` 为其它路径用，
/// 此处不建模）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommercialSendStats {
    /// `BrokerStatsManager.StatsType.SEND_SUCCESS`
    SendSuccess,
    /// `BrokerStatsManager.StatsType.SEND_FAILURE`
    SendFailure,
}

/// Java: `BrokerStatsManager.java:267-277` `StatsType` 中消费路径实际使用的子集。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommercialRcvStats {
    /// `BrokerStatsManager.StatsType.RCV_SUCCESS`
    RcvSuccess,
    /// `BrokerStatsManager.StatsType.RCV_EPOLLS`
    RcvEpolls,
    /// `BrokerStatsManager.StatsType.SEND_BACK`（sendBack 上下文用，
    /// `SendMessageProcessor.java:674-676`）
    SendBack,
}

// ---------------------------------------------------------------------------
// 上下文 —— 对齐 SendMessageContext.java / ConsumeMessageContext.java 全字段
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.broker.mqtrace.SendMessageContext`
///（`SendMessageContext.java` 全字段；`namespace` 默认空串，`msgType` 默认
/// `Trans_msg_Commit`，`isSuccess` 默认 false —— 此处以 Rust 类型默认值表达）。
#[derive(Debug, Clone, Default)]
pub struct SendMessageContext {
    /// `producerGroup`
    pub producer_group: String,
    /// `topic`
    pub topic: String,
    /// `msgId`（After 时按响应头回填）
    pub msg_id: String,
    /// `originMsgId`
    pub origin_msg_id: String,
    /// `queueId`（nullable → Option）
    pub queue_id: Option<i32>,
    /// `queueOffset`（nullable → Option）
    pub queue_offset: Option<i64>,
    /// `brokerAddr`（`brokerController.getBrokerAddr()`）
    pub broker_addr: String,
    /// `bornHost`（`parseChannelRemoteAddr`；无 channel 时由调用方供给）
    pub born_host: String,
    /// `bodyLength`（`request.getBody().length`）
    pub body_length: i32,
    /// `code`（After 时按响应回填）
    pub code: i32,
    /// `errorMsg`（After 时按响应 remark 回填）
    pub error_msg: String,
    /// `msgProps`（`requestHeader.getProperties()`；钩子可改写后回写请求头）
    pub msg_props: String,
    /// `brokerRegionId`（`brokerConfig.getRegionId()`）
    pub broker_region_id: String,
    /// `msgUniqueKey`（`PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX`）
    pub msg_unique_key: String,
    /// `bornTimeStamp`（`requestHeader.getBornTimestamp()`）
    pub born_timestamp: i64,
    /// `isSuccess`
    pub is_success: bool,
    /// `commercialOwner`
    pub commercial_owner: String,
    /// `commercialSendStats`
    pub commercial_send_stats: Option<CommercialSendStats>,
    /// `commercialSendTimes`
    pub commercial_send_times: i32,
    /// `commercialSendSize`
    pub commercial_send_size: i32,
    /// `namespace`（`NamespaceUtil.getNamespaceFromResource(topic)`）
    pub namespace: String,
}

/// Java: `org.apache.rocketmq.broker.mqtrace.ConsumeMessageContext`
///（`ConsumeMessageContext.java` 全字段）。
#[derive(Debug, Clone, Default)]
pub struct ConsumeMessageContext {
    /// `consumerGroup`
    pub consumer_group: String,
    /// `topic`
    pub topic: String,
    /// `queueId`（nullable → Option）
    pub queue_id: Option<i32>,
    /// `clientHost`
    pub client_host: String,
    /// `storeHost`
    pub store_host: String,
    /// `messageIds`
    pub message_ids: HashMap<String, i64>,
    /// `bodyLength`
    pub body_length: i32,
    /// `success`
    pub success: bool,
    /// `status`
    pub status: String,
    /// `commercialOwner`
    pub commercial_owner: String,
    /// `commercialRcvStats`
    pub commercial_rcv_stats: Option<CommercialRcvStats>,
    /// `commercialRcvTimes`
    pub commercial_rcv_times: i32,
    /// `commercialRcvSize`
    pub commercial_rcv_size: i32,
    /// `namespace`
    pub namespace: String,
}

// ---------------------------------------------------------------------------
// Hook 接口 —— 对齐 SendMessageHook.java:19-25 / ConsumeMessageHook.java
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.broker.mqtrace.SendMessageHook`
///（`hookName / sendMessageBefore / sendMessageAfter`）。
pub trait SendMessageHook: Send + Sync {
    /// Java: `hookName()`
    fn hook_name(&self) -> &str;
    /// Java: `sendMessageBefore(context)`（上下文按引用可变传递，
    /// 对应 Java 的引用语义）。
    fn send_message_before(&self, context: &mut SendMessageContext);
    /// Java: `sendMessageAfter(context)`
    fn send_message_after(&self, context: &mut SendMessageContext);
}

/// Java: `org.apache.rocketmq.broker.mqtrace.ConsumeMessageHook`
///（`hookName / consumeMessageBefore / consumeMessageAfter`）。
pub trait ConsumeMessageHook: Send + Sync {
    /// Java: `hookName()`
    fn hook_name(&self) -> &str;
    /// Java: `consumeMessageBefore(context)`
    fn consume_message_before(&self, context: &mut ConsumeMessageContext);
    /// Java: `consumeMessageAfter(context)`
    fn consume_message_after(&self, context: &mut ConsumeMessageContext);
}

// ---------------------------------------------------------------------------
// 注册表 —— 对齐 BrokerController.java:1047-1061 + registerProcessor 装配
// ---------------------------------------------------------------------------

fn send_hooks() -> &'static Mutex<Vec<Arc<dyn SendMessageHook>>> {
    static TABLE: OnceLock<Mutex<Vec<Arc<dyn SendMessageHook>>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(Vec::new()))
}

fn consume_hooks() -> &'static Mutex<Vec<Arc<dyn ConsumeMessageHook>>> {
    static TABLE: OnceLock<Mutex<Vec<Arc<dyn ConsumeMessageHook>>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(Vec::new()))
}

/// Java: `BrokerController#registerSendMessageHook`（1047-1051 行；
/// `registerProcessor` 549-552/566-567 行把同一列表同时装给
/// sendProcessor 与 replyMessageProcessor —— 此处全局注册等价）。
pub fn register_send_message_hook(hook: Arc<dyn SendMessageHook>) {
    send_hooks().lock().unwrap().push(hook);
}

/// Java: `BrokerController#registerConsumeMessageHook`（1056-1060 行；
/// `registerProcessor` 553/562/572-573 行把同一列表装给 send/pull/reply
/// 三处 processor —— 此处全局注册等价）。
pub fn register_consume_message_hook(hook: Arc<dyn ConsumeMessageHook>) {
    consume_hooks().lock().unwrap().push(hook);
}

/// Java: `AbstractSendMessageProcessor#hasSendMessageHook`（104-106 行）。
pub fn has_send_message_hooks() -> bool {
    !send_hooks().lock().unwrap().is_empty()
}

/// Java: `PullMessageProcessor#hasConsumeMessageHook`（475-477 行）/
/// `SendMessageProcessor#hasConsumeMessageHook`（624-626 行）。
pub fn has_consume_message_hooks() -> bool {
    !consume_hooks().lock().unwrap().is_empty()
}

/// 测试接缝（`pub(crate)`；对照 C5 教训：测试缝不进公开面）。
/// 清空两类 hook 注册（`reset_send_state_for_test` 随其它发送态一并调）。
#[cfg(test)]
pub(crate) fn clear_hooks_for_test() {
    send_hooks().lock().unwrap().clear();
    consume_hooks().lock().unwrap().clear();
}

// ---------------------------------------------------------------------------
// 构造与执行 —— 对齐 AbstractSendMessageProcessor / Send / Pull 调用点
// ---------------------------------------------------------------------------

/// Java: `NamespaceUtil#getNamespaceFromResource`
///（`NamespaceUtil.java:128-137`：空/系统资源 → 空串；先剥 `%RETRY%`/`%DLQ%`
/// 前缀，再按首个 `%` 切分取前段，无 `%` → 空串）。
/// 偏差：`isSystemResource` 判空分支省略——系统资源名（`TBW102`/`SCHEDULE_*`…）
/// 本就不含 `%`，输出同为空串。
pub fn get_namespace_from_resource(resource: &str) -> String {
    if resource.is_empty() {
        return String::new();
    }
    let stripped = resource
        .strip_prefix(crate::common::mix_all::RETRY_GROUP_TOPIC_PREFIX)
        .or_else(|| resource.strip_prefix(crate::common::mix_all::DLQ_GROUP_TOPIC_PREFIX))
        .unwrap_or(resource);
    match stripped.find('%') {
        Some(idx) if idx > 0 => stripped[..idx].to_string(),
        _ => String::new(),
    }
}

/// Java: `AbstractSendMessageProcessor#buildMsgContext` 的属性回注半段
///（80-93 行）：`string2messageProperties` → 置 `MSG_REGION`/`TRACE_SWITCH` →
/// `messageProperties2String` 写回请求头。此处为纯函数，返回改写后的属性串。
pub fn inject_trace_region(props_str: &str, region_id: &str, trace_on: bool) -> String {
    let mut props: HashMap<String, String> = props_to_map(props_str);
    props.insert(
        message_const::PROPERTY_MSG_REGION.to_string(),
        region_id.to_string(),
    );
    props.insert(
        message_const::PROPERTY_TRACE_SWITCH.to_string(),
        trace_on.to_string(),
    );
    props_to_string(&props)
}

/// Java: `AbstractSendMessageProcessor.java:74-102 buildMsgContext` ——
/// 仅钩子存在时由调用方构造（`hasSendMessageHook` 为空时 Java 返回 null；
/// 此处调用方以 `has_send_message_hooks()` 门控，`None` 即 null）。
/// `unique_key` 取 `PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX`，缺省为空串（85-94 行）。
#[allow(clippy::too_many_arguments)]
pub fn build_send_message_context(
    producer_group: &str,
    topic: &str,
    msg_props: &str,
    born_timestamp: i64,
    broker_addr: &str,
    born_host: &str,
    broker_region_id: &str,
) -> SendMessageContext {
    let props: HashMap<String, String> = props_to_map(msg_props);
    let unique_key = props
        .get(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        .cloned()
        .unwrap_or_default();
    SendMessageContext {
        producer_group: producer_group.to_string(),
        namespace: get_namespace_from_resource(topic),
        topic: topic.to_string(),
        msg_props: msg_props.to_string(),
        born_host: born_host.to_string(),
        broker_addr: broker_addr.to_string(),
        broker_region_id: broker_region_id.to_string(),
        born_timestamp,
        msg_unique_key: unique_key,
        ..Default::default()
    }
}

/// Java: `AbstractSendMessageProcessor.java:254-278 executeSendMessageHookBefore` ——
/// 按请求头刷新上下文（`namespace/producerGroup/topic/bodyLength/msgProps/`
/// `bornHost/brokerAddr/queueId`），逐钩子 `sendMessageBefore`（逐个吞错），
/// 返回钩子改写后的 `msgProps`（Java: `requestHeader.setProperties(...)` 回写）。
pub fn execute_send_message_hook_before(
    context: &mut SendMessageContext,
    producer_group: &str,
    topic: &str,
    queue_id: i32,
    body_len: usize,
    msg_props: &str,
    born_host: &str,
    broker_addr: &str,
) -> String {
    context.namespace = get_namespace_from_resource(topic);
    context.producer_group = producer_group.to_string();
    context.topic = topic.to_string();
    context.body_length = body_len as i32;
    context.msg_props = msg_props.to_string();
    context.born_host = born_host.to_string();
    context.broker_addr = broker_addr.to_string();
    context.queue_id = Some(queue_id);
    for hook in send_hooks().lock().unwrap().iter() {
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            hook.send_message_before(context);
        }));
    }
    context.msg_props.clone()
}

/// Java: `AbstractSendMessageProcessor.java:380-398 executeSendMessageHookAfter` ——
/// 按响应回填 `msgId/queueId/queueOffset/code/errorMsg` 后逐钩子
/// `sendMessageAfter`（逐个吞错）。调用点限定见模块注记 QUIRK
/// （4.9.2 唯一调用 `ReplyMessageProcessor.java:71`）。
pub fn execute_send_message_hook_after(
    context: &mut SendMessageContext,
    msg_id: Option<&str>,
    queue_id: Option<i32>,
    queue_offset: Option<i64>,
    code: i32,
    error_msg: Option<&str>,
) {
    if let Some(id) = msg_id {
        context.msg_id = id.to_string();
    }
    if let Some(qid) = queue_id {
        context.queue_id = Some(qid);
    }
    if let Some(off) = queue_offset {
        context.queue_offset = Some(off);
    }
    context.code = code;
    context.error_msg = error_msg.unwrap_or("").to_string();
    for hook in send_hooks().lock().unwrap().iter() {
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            hook.send_message_after(context);
        }));
    }
}

/// Java: `SendMessageProcessor.java:551-556` 成功 commercial ——
/// `ceil(wroteSize / SIZE_PER_COUNT) * commercialBaseCount`，
/// `SEND_SUCCESS` + `Owner` 归属（`BrokerConfig#commercialBaseCount` 默认 1，
/// `BrokerConfig.java:109-112`）。
pub fn fill_send_success_commercial(
    context: &mut SendMessageContext,
    wrote_size: i32,
    commercial_base_count: i32,
    owner: Option<&str>,
) {
    context.commercial_send_stats = Some(CommercialSendStats::SendSuccess);
    context.commercial_send_times =
        ((wrote_size as f64 / SIZE_PER_COUNT).ceil() as i32) * commercial_base_count;
    context.commercial_send_size = wrote_size;
    context.commercial_owner = owner.unwrap_or("").to_string();
}

/// Java: `SendMessageProcessor.java:563-568` 失败 commercial ——
/// `ceil(requestBody.length / SIZE_PER_COUNT)`（注意无 `* commercialBaseCount`），
/// `SEND_FAILURE` + `Owner` 归属。
pub fn fill_send_failure_commercial(
    context: &mut SendMessageContext,
    request_body_len: usize,
    owner: Option<&str>,
) {
    context.commercial_send_stats = Some(CommercialSendStats::SendFailure);
    context.commercial_send_times = (request_body_len as f64 / SIZE_PER_COUNT).ceil() as i32;
    context.commercial_send_size = request_body_len as i32;
    context.commercial_owner = owner.unwrap_or("").to_string();
}

/// Java: `SendMessageProcessor.java:668-679 buildConsumeMessageContext` ——
/// sendBack 上下文（`namespace/group/originTopic` + `SEND_BACK × 1` + `Owner`）。
pub fn build_sendback_consume_context(
    namespace: &str,
    group: &str,
    origin_topic: &str,
    owner: Option<&str>,
) -> ConsumeMessageContext {
    ConsumeMessageContext {
        namespace: namespace.to_string(),
        consumer_group: group.to_string(),
        topic: origin_topic.to_string(),
        commercial_rcv_stats: Some(CommercialRcvStats::SendBack),
        commercial_rcv_times: 1,
        commercial_owner: owner.unwrap_or("").to_string(),
        ..Default::default()
    }
}

/// Java: `SendMessageProcessor.java:628-636 executeConsumeMessageHookAfter`。
pub fn execute_consume_message_hook_after(context: &mut ConsumeMessageContext) {
    for hook in consume_hooks().lock().unwrap().iter() {
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            hook.consume_message_after(context);
        }));
    }
}

/// Java: `GetMessageResult.java:95-97 addMessage` 的 commercial 配额 ——
/// 每条 `ceil(size / SIZE_PER_COUNT)` 累加；拉取侧整批即总量一次 ceil
/// （`PullMessageProcessor.java:340` `getMsgCount4Commercial() * base`；
/// `getMsgCount4Commercial` 即该累加和，`GetMessageResult.java:95`）。
pub fn msg_count_for_commercial(buffer_total_size: i32) -> i32 {
    (buffer_total_size as f64 / SIZE_PER_COUNT).ceil() as i32
}

/// Java: `PullMessageProcessor.java:329-366` 拉取 consume 上下文组装 ——
/// `group/topic/queueId` + `Owner` + 按响应码的 commercial：
/// `SUCCESS → RCV_SUCCESS(inc = msgCount4Commercial × base, size = bufferTotal)`；
/// `PULL_NOT_FOUND → RCV_EPOLLS × 1` 仅非挂起重查时（`!brokerAllowSuspend`，
/// 337-347 行）；`PULL_RETRY_IMMEDIATELY / PULL_OFFSET_MOVED → RCV_EPOLLS × 1`
///（349-361 行）。其它码（tag `default: assert false`，断言关时上下文 stats
/// 留空仍分发）→ stats 留空仍返回 `Some` 由调用方分发。
#[allow(clippy::too_many_arguments)]
pub fn build_pull_consume_context(
    consumer_group: &str,
    topic: &str,
    queue_id: i32,
    owner: Option<&str>,
    response_code: i32,
    buffer_total_size: i32,
    commercial_base_count: i32,
    broker_allow_suspend: bool,
) -> Option<ConsumeMessageContext> {
    use crate::remoting::command::ResponseCode;
    let mut context = ConsumeMessageContext {
        consumer_group: consumer_group.to_string(),
        topic: topic.to_string(),
        queue_id: Some(queue_id),
        commercial_owner: owner.unwrap_or("").to_string(),
        ..Default::default()
    };
    if response_code == ResponseCode::Success as i32 {
        context.commercial_rcv_stats = Some(CommercialRcvStats::RcvSuccess);
        context.commercial_rcv_times =
            msg_count_for_commercial(buffer_total_size) * commercial_base_count;
        context.commercial_rcv_size = buffer_total_size;
    } else if response_code == ResponseCode::PullNotFound as i32 {
        if !broker_allow_suspend {
            context.commercial_rcv_stats = Some(CommercialRcvStats::RcvEpolls);
            context.commercial_rcv_times = 1;
        }
    } else if response_code == ResponseCode::PullRetryImmediately as i32
        || response_code == ResponseCode::PullOffsetMoved as i32
    {
        context.commercial_rcv_stats = Some(CommercialRcvStats::RcvEpolls);
        context.commercial_rcv_times = 1;
    }
    Some(context)
}

/// Java: `PullMessageProcessor.java:479-487 executeConsumeMessageHookBefore`
///（逐钩子 `consumeMessageBefore`，逐个吞错）。
pub fn execute_consume_message_hook_before(context: &mut ConsumeMessageContext) {
    for hook in consume_hooks().lock().unwrap().iter() {
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            hook.consume_message_before(context);
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static SERIAL: OnceLock<Mutex<()>> = OnceLock::new();
    fn serial() -> std::sync::MutexGuard<'static, ()> {
        SERIAL.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    struct RecordingSendHook {
        before: Arc<AtomicUsize>,
        after: Arc<AtomicUsize>,
        rewrite_props_to: Option<String>,
    }
    impl SendMessageHook for RecordingSendHook {
        fn hook_name(&self) -> &str {
            "RecordingSendHook"
        }
        fn send_message_before(&self, context: &mut SendMessageContext) {
            self.before.fetch_add(1, Ordering::SeqCst);
            if let Some(p) = &self.rewrite_props_to {
                context.msg_props = p.clone();
            }
        }
        fn send_message_after(&self, context: &mut SendMessageContext) {
            self.after.fetch_add(1, Ordering::SeqCst);
            context.is_success = true;
        }
    }

    struct RecordingConsumeHook {
        before: Arc<AtomicUsize>,
        after: Arc<AtomicUsize>,
    }
    impl ConsumeMessageHook for RecordingConsumeHook {
        fn hook_name(&self) -> &str {
            "RecordingConsumeHook"
        }
        fn consume_message_before(&self, _context: &mut ConsumeMessageContext) {
            self.before.fetch_add(1, Ordering::SeqCst);
        }
        fn consume_message_after(&self, _context: &mut ConsumeMessageContext) {
            self.after.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// buildMsgContext（AbstractSendMessageProcessor.java:74-102）：
    /// uniq 键提取 + 命名空间剥离 + 空缺省。
    #[test]
    fn build_context_extracts_unique_key_and_namespace() {
        let _s = serial();
        clear_hooks_for_test();
        let props = format!(
            "UNIQ_KEY\u{0001}ABC-123\u{0002}OTHER\u{0001}v"
        );
        let ctx = build_send_message_context(
            "PID",
            "NS%Topic",
            &props,
            1700000000000,
            "127.0.0.1:10911",
            "127.0.0.1:1",
            "DefaultRegion",
        );
        assert_eq!(ctx.msg_unique_key, "ABC-123");
        assert_eq!(ctx.namespace, "NS");
        assert_eq!(ctx.producer_group, "PID");
        assert_eq!(ctx.born_timestamp, 1700000000000);
        // 无 uniq 键 → 空串（85-94 行 `uniqueKey == null → ""`）。
        let ctx2 = build_send_message_context("P", "T", "", 0, "", "", "");
        assert_eq!(ctx2.msg_unique_key, "");
        assert_eq!(ctx2.namespace, "");
        clear_hooks_for_test();
    }

    /// executeSendMessageHookBefore（254-278 行）：字段刷新 + msgProps 回写。
    #[test]
    fn before_hook_refreshes_fields_and_writes_back_props() {
        let _s = serial();
        clear_hooks_for_test();
        let before = Arc::new(AtomicUsize::new(0));
        register_send_message_hook(Arc::new(RecordingSendHook {
            before: before.clone(),
            after: Arc::new(AtomicUsize::new(0)),
            rewrite_props_to: Some("K\u{0001}hooked".to_string()),
        }));
        assert!(has_send_message_hooks());
        let mut ctx = build_send_message_context("P", "T", "K\u{0001}v", 7, "b:1", "h:1", "R");
        let back = execute_send_message_hook_before(&mut ctx, "PID2", "NS%T2", 3, 100, "K\u{0001}v", "h:2", "b:2");
        assert_eq!(before.load(Ordering::SeqCst), 1);
        assert_eq!(ctx.producer_group, "PID2");
        assert_eq!(ctx.namespace, "NS");
        assert_eq!(ctx.queue_id, Some(3));
        assert_eq!(ctx.body_length, 100);
        // 钩子改写 msgProps → 返回值即回写请求头的内容。
        assert_eq!(back, "K\u{0001}hooked");
        clear_hooks_for_test();
        assert!(!has_send_message_hooks());
    }

    /// executeSendMessageHookAfter（380-398 行）：响应回填 + 分发。
    #[test]
    fn after_hook_fills_from_response_and_dispatches() {
        let _s = serial();
        clear_hooks_for_test();
        let after = Arc::new(AtomicUsize::new(0));
        register_send_message_hook(Arc::new(RecordingSendHook {
            before: Arc::new(AtomicUsize::new(0)),
            after: after.clone(),
            rewrite_props_to: None,
        }));
        let mut ctx = SendMessageContext::default();
        execute_send_message_hook_after(&mut ctx, Some("ID-1"), Some(2), Some(9), 0, Some("ok"));
        assert_eq!(after.load(Ordering::SeqCst), 1);
        assert_eq!(ctx.msg_id, "ID-1");
        assert_eq!(ctx.queue_id, Some(2));
        assert_eq!(ctx.queue_offset, Some(9));
        assert_eq!(ctx.code, 0);
        assert_eq!(ctx.error_msg, "ok");
        assert!(ctx.is_success);
        clear_hooks_for_test();
    }

    /// handlePutMessageResult commercial（SendMessageProcessor.java:546-568）：
    /// 成功 `ceil × base` / 失败无 base；Owner 归属。
    #[test]
    fn commercial_math_matches_java() {
        let _s = serial();
        let mut ctx = SendMessageContext::default();
        fill_send_success_commercial(&mut ctx, 65536, 1, Some("alice"));
        assert_eq!(ctx.commercial_send_stats, Some(CommercialSendStats::SendSuccess));
        assert_eq!(ctx.commercial_send_times, 1);
        assert_eq!(ctx.commercial_send_size, 65536);
        assert_eq!(ctx.commercial_owner, "alice");
        // 65537 字节 → ceil = 2。
        fill_send_success_commercial(&mut ctx, 65537, 3, None);
        assert_eq!(ctx.commercial_send_times, 6);
        assert_eq!(ctx.commercial_owner, "");
        fill_send_failure_commercial(&mut ctx, 70000, Some("bob"));
        assert_eq!(ctx.commercial_send_stats, Some(CommercialSendStats::SendFailure));
        // 70000/65536 = 1.068 → ceil 2（无 base 相乘）。
        assert_eq!(ctx.commercial_send_times, 2);
        assert_eq!(ctx.commercial_send_size, 70000);
        assert_eq!(ctx.commercial_owner, "bob");
    }

    /// sendBack 上下文（SendMessageProcessor.java:668-679）+ After 分发（628-636）。
    #[test]
    fn sendback_context_and_after_dispatch() {
        let _s = serial();
        clear_hooks_for_test();
        let after = Arc::new(AtomicUsize::new(0));
        register_consume_message_hook(Arc::new(RecordingConsumeHook {
            before: Arc::new(AtomicUsize::new(0)),
            after: after.clone(),
        }));
        assert!(has_consume_message_hooks());
        let mut ctx = build_sendback_consume_context("NS", "G", "OriginT", Some("o"));
        assert_eq!(ctx.consumer_group, "G");
        assert_eq!(ctx.topic, "OriginT");
        assert_eq!(ctx.namespace, "NS");
        assert_eq!(ctx.commercial_rcv_stats, Some(CommercialRcvStats::SendBack));
        assert_eq!(ctx.commercial_rcv_times, 1);
        execute_consume_message_hook_after(&mut ctx);
        assert_eq!(after.load(Ordering::SeqCst), 1);
        clear_hooks_for_test();
    }

    /// 拉取上下文按码映射（PullMessageProcessor.java:329-366）。
    #[test]
    fn pull_context_commercial_by_code() {
        use crate::remoting::command::ResponseCode;
        let _s = serial();
        // SUCCESS → RCV_SUCCESS，inc = ceil(size/64K) × base。
        let c = build_pull_consume_context("G", "T", 0, Some("o"), ResponseCode::Success as i32, 70000, 2, true)
            .unwrap();
        assert_eq!(c.commercial_rcv_stats, Some(CommercialRcvStats::RcvSuccess));
        assert_eq!(c.commercial_rcv_times, 4);
        assert_eq!(c.commercial_rcv_size, 70000);
        // PULL_NOT_FOUND + 挂起允许 → 无 stats（337-347 行 `if (!brokerAllowSuspend)`）。
        let c2 = build_pull_consume_context("G", "T", 0, None, ResponseCode::PullNotFound as i32, 0, 1, true).unwrap();
        assert_eq!(c2.commercial_rcv_stats, None);
        // PULL_NOT_FOUND + 唤醒重查（brokerAllowSuspend=false）→ EPOLLS。
        let c3 = build_pull_consume_context("G", "T", 0, None, ResponseCode::PullNotFound as i32, 0, 1, false).unwrap();
        assert_eq!(c3.commercial_rcv_stats, Some(CommercialRcvStats::RcvEpolls));
        assert_eq!(c3.commercial_rcv_times, 1);
        // RETRY / MOVED → EPOLLS。
        let c4 = build_pull_consume_context("G", "T", 0, None, ResponseCode::PullOffsetMoved as i32, 0, 1, true).unwrap();
        assert_eq!(c4.commercial_rcv_stats, Some(CommercialRcvStats::RcvEpolls));
    }

    /// 命名空间剥离（NamespaceUtil.java:128-137）+ 属性回注。
    #[test]
    fn namespace_and_trace_injection() {
        assert_eq!(get_namespace_from_resource("MQ_INST%Topic"), "MQ_INST");
        assert_eq!(get_namespace_from_resource("%RETRY%NS%GID"), "NS");
        assert_eq!(get_namespace_from_resource("%DLQ%NS%GID"), "NS");
        assert_eq!(get_namespace_from_resource("PlainTopic"), "");
        assert_eq!(get_namespace_from_resource(""), "");
        let out = inject_trace_region("A\u{0001}1", "R1", true);
        let map: HashMap<String, String> = props_to_map(&out);
        assert_eq!(map.get("MSG_REGION").map(String::as_str), Some("R1"));
        assert_eq!(map.get("TRACE_ON").map(String::as_str), Some("true"));
        assert_eq!(map.get("A").map(String::as_str), Some("1"));
    }

    /// 钩子 panic 被吞掉（Java `catch (Throwable) // Ignore` 对等）。
    #[test]
    fn panicking_hook_is_swallowed() {
        struct Panic;
        impl SendMessageHook for Panic {
            fn hook_name(&self) -> &str {
                "Panic"
            }
            fn send_message_before(&self, _c: &mut SendMessageContext) {
                panic!("boom");
            }
            fn send_message_after(&self, _c: &mut SendMessageContext) {
                panic!("boom");
            }
        }
        let _s = serial();
        clear_hooks_for_test();
        register_send_message_hook(Arc::new(Panic));
        let mut ctx = SendMessageContext::default();
        let _ = execute_send_message_hook_before(&mut ctx, "P", "T", 0, 1, "", "", "");
        execute_send_message_hook_after(&mut ctx, None, None, None, 0, None);
        clear_hooks_for_test();
    }
}
