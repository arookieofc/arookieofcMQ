//! processor 包 —— 1:1 对齐 `org.apache.rocketmq.broker.processor`
//!
//! - `SendMessageProcessor` ↔ `SendMessageProcessor#sendMessage`
//! - 324 SEND_REPLY_MESSAGE / 325 SEND_REPLY_MESSAGE_V2 → 复用 send 路径落盘，
//!   成功后经 326 PUSH_REPLY_MESSAGE_TO_CLIENT 推回（`ReplyMessageProcessor#
//!   requestReplyMessage` 的 channel-less 等价，见 `push_reply_message` /
//!   `set_reply_push_hook`）
//! - `PullMessageProcessor` ↔ `PullMessageProcessor#processRequest`
//! - `QueryMessageProcessor` ↔ `QueryMessageProcessor#processRequest`
//!   （`QUERY_MESSAGE`=12→queryMessage，`VIEW_MESSAGE_BY_ID`=33→viewMessageById）
//! - `EndTransactionProcessor` ↔ `EndTransactionProcessor#processRequest`
//!   （`RequestCode#END_TRANSACTION`=37，producer 一最大 oneway；
//!   `send_message_processor` 透传 `sysFlag`，PREPARED 半消息经
//!   `CommitLog#putMessage` 改写进 half topic）
//!
//! extFields 协议（Java 版 SEND_MESSAGE / PULL_MESSAGE 请求头字段，节选）：
//! SEND_MESSAGE: producerGroup / topic / defaultTopic / defaultTopicQueueNums /
//!               queueId / sysFlag / bornTimestamp / flag / properties /
//!               reconsumeTimes / unitMode / batch / maxReconsumeTimes / body
//!               （V2 短字段见 SendMessageRequestHeaderV2.createSendMessageRequestHeaderV1
//!               57-72 行：a→producerGroup … m→batch）
//! CONSUMER_SEND_MSG_BACK: group / originTopic / originMsgId / offset /
//!               delayLevel / unitMode / maxReconsumeTimes
//! PULL_MESSAGE: consumerGroup / topic / queueId / queueOffset / maxMsgNums /
//!               sysFlag / commitOffset / suspendTimeoutMillis / subVersion /
//!               subscription / expressionType
//! QUERY_MESSAGE: topic / key / maxNum / beginTimestamp / endTimestamp
//!               （+ ext `_UNIQUE_KEY_QUERY=true` 时 maxNum 改写为默认 32）
//! VIEW_MESSAGE_BY_ID: offset（CommitLog 物理偏移）

use std::collections::HashMap;
use std::net::{SocketAddr, SocketAddrV4};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::broker::hooks;
use crate::common::message::{
    message_const, message_sys_flag, MessageDecoder, MessageExt, MessageExtBrokerInner,
};
use crate::common::{filter as sql_filter, mix_all, perm_name, topic_validator};
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::store::commit_log::{MessageExtBatch, PutMessageResult, PutMessageStatus};
use crate::store::default_message_store::{DefaultMessageStore, GetMessageStatus, MessageFilter};
use crate::store::transaction::{EndTransactionRequestHeader, TransactionalMessageService};
use crate::store::BrokerStatsManager;

/// broker 的处理器集合持有的共享存储（Java: BrokerController 字段注入 processor）
pub struct BrokerRequestContext {
    pub message_store: Arc<DefaultMessageStore>,
    /// Java: `BrokerConfig#rejectTransactionMessage`（默认 false）——
    /// send 侧 `TRAN_MSG` 消息的 `isRejectTransactionMessage()` 判定开关
    /// （SendMessageProcessor 316-322 行 → `NO_PERMISSION`）。
    pub reject_transaction_message: bool,
}

// ---------------------------------------------------------------------------
// SendMessageProcessor —— 对齐
// org.apache.rocketmq.broker.processor.SendMessageProcessor
// （asyncProcessRequest 88-107 / asyncConsumerSendMsgBack 115-262 /
//  asyncSendMessage 265-328 / handleRetryAndDLQ 343-386 /
//  handlePutMessageResult 464-573 / asyncSendBatchMessage 575-620 /
//  randomQueueId 681-683 / preSend 685-711；
//  msgCheck 见 AbstractSendMessageProcessor 167-235）
// ---------------------------------------------------------------------------

/// 文件内 Topic 配置快照 —— 对齐 TopicConfig.java:26-31 行字段
/// （`readQueueNums / writeQueueNums / perm / topicFilterType / topicSysFlag / order`；
/// decode 62-79 行；类 21-181 行）。
#[derive(Debug, Clone, PartialEq, Eq)]
struct TopicConfig {
    topic_name: String,
    read_queue_nums: i32,
    write_queue_nums: i32,
    perm: i32,
    filter_type: TopicFilterType,
    sys_flag: i32,
    order: bool,
}

/// 对齐 TopicFilterType.java：`SINGLE_TAG / MULTI_TAG`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TopicFilterType {
    SingleTag,
    MultiTag,
}

/// 对齐 TopicConfig.java:175-180 行 `toString()`：
/// `"TopicConfig [topicName=..., readQueueNums=..., writeQueueNums=..., perm=" +
/// PermName.perm2String(perm) + ", topicFilterType=..., topicSysFlag=..., order=...]"`
/// —— queueId 越界 remark 原样引用该格式。
impl std::fmt::Display for TopicConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let filter = match self.filter_type {
            TopicFilterType::SingleTag => "SINGLE_TAG",
            TopicFilterType::MultiTag => "MULTI_TAG",
        };
        write!(
            f,
            "TopicConfig [topicName={}, readQueueNums={}, writeQueueNums={}, perm={}, topicFilterType={}, topicSysFlag={}, order={}]",
            self.topic_name,
            self.read_queue_nums,
            self.write_queue_nums,
            perm_name::perm2string(self.perm),
            filter,
            self.sys_flag,
            self.order
        )
    }
}

/// 文件内订阅组配置快照 —— 对齐 SubscriptionGroupConfig.java 默认值
/// （`retryQueueNums = 1` / `retryMaxTimes = 16` / `consumeEnable = true` /
/// `whichBrokerWhenConsumeSlowly = 1` / `brokerId = MASTER_ID`）。
#[derive(Debug, Clone)]
struct SubscriptionGroupConfigSnapshot {
    #[allow(dead_code)]
    group_name: String,
    retry_queue_nums: i32,
    retry_max_times: i32,
    /// 对齐 `SubscriptionGroupConfig#consumeEnable`（默认 true；
    /// PullMessageProcessor.java:117-121 行 `!isConsumeEnable()` → NO_PERMISSION）。
    consume_enable: bool,
    /// 对齐 `SubscriptionGroupConfig#whichBrokerWhenConsumeSlowly`（默认 1；
    /// PullMessageProcessor.java:248-277 行 suggestWhichBrokerId 回填）。
    which_broker_when_consume_slowly: i64,
    /// 对齐 `SubscriptionGroupConfig#brokerId`（默认 `MixAll.MASTER_ID = 0`；
    /// PullMessageProcessor.java:270-274 行消费正常时回填）。
    broker_id: i64,
    /// 对齐 `SubscriptionGroupConfig#consumeBroadcastEnable`
    ///（PullMessageProcessor.java:183-188 行广播管制输入；默认允许广播消费）。
    consume_broadcast_enable: bool,
}

impl SubscriptionGroupConfigSnapshot {
    fn new(group_name: &str) -> Self {
        Self {
            group_name: group_name.to_string(),
            retry_queue_nums: 1,
            retry_max_times: 16,
            consume_enable: true,
            which_broker_when_consume_slowly: 1,
            broker_id: mix_all::MASTER_ID,
            consume_broadcast_enable: true,
        }
    }
}

/// Java BrokerConfig 默认值快照（BrokerConfig.java:37-57 行）：读写权限、
/// 默认队列数 8、自动创建开关开、`startAcceptSendRequestTimeStamp = 0`。
/// 本文件 statics 即这些字段的单机 stand-in（对照 risks：无跨文件 BrokerController）。
static BROKER_PERMISSION: AtomicI32 = AtomicI32::new(perm_name::PERM_READ | perm_name::PERM_WRITE);
static AUTO_CREATE_TOPIC_ENABLE: AtomicBool = AtomicBool::new(true);
static AUTO_CREATE_SUBSCRIPTION_GROUP: AtomicBool = AtomicBool::new(true);
static START_ACCEPT_SEND_REQUEST_TIMESTAMP: AtomicI64 = AtomicI64::new(0);
/// `randomQueueId` 的随机源（SendMessageProcessor.java:681-683 行
/// `this.random.nextInt(writeQueueNums)`；std-only 用 xorshift64* 自举，
/// 值域分布等价、字节序列不必与 JDK Random 一致，见 deviations）。
static SEND_RANDOM_STATE: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
/// 对齐 `BrokerConfig#commercialBaseCount`（BrokerConfig.java:109-112 行，
/// 默认 1）—— send（SendMessageProcessor.java:551、563 行）/ pull
///（PullMessageProcessor.java:339 行）commercial 配额的 `* base` 乘子。
static COMMERCIAL_BASE_COUNT: AtomicI32 = AtomicI32::new(1);
/// 对齐 `BrokerConfig#traceOn`（默认 true）—— `preSend`
///（SendMessageProcessor.java:688-689 行）`PROPERTY_TRACE_SWITCH` 置位源。
static TRACE_ON: AtomicBool = AtomicBool::new(true);

/// `getBrokerAddr()`（BrokerController.java:848-850 行
/// `brokerIP1 + ":" + listenPort`）的发送侧 stand-in：本文件无
/// BrokerController，按 `store_host_v4` 同源取值（127.0.0.1:10911）。
fn broker_addr() -> String {
    store_host_v4().to_string()
}

/// 回执推送钩子 —— Java `ReplyMessageProcessor#requestReplyMessage` 落盘成功后，
/// 按 `PROPERTY_REPLY_TO_CLIENT` 找 producer channel、经 326
///（`PUSH_REPLY_MESSAGE_TO_CLIENT` + `ReplyMessageRequestHeader`）推回请求方 client
///（`ReplyMessageProcessor.java`，GitHub release-4.9.2 原文，本地无该文件）。
/// 本项目 channel-less in-process：324/325 落盘成功后若已注册钩子，以 326
/// `RemotingCommand` 交付钩子（宿主转交 `ClientRemotingProcessor#
/// receive_reply_message` 即完成 future 唤醒）；未注册 → 仅落盘（偏差已注）。
static REPLY_PUSH_HOOK: Mutex<Option<Arc<dyn Fn(RemotingCommand) + Send + Sync>>> =
    Mutex::new(None);

/// 注册/注销 326 回执推送钩子（`None` = 注销；`reset_send_state_for_test` 随
/// 其它全局发送态一并清零）。测试串行（`--test-threads=1`），非测试宿主应在
/// 进程启动时注册一次常驻钩子。
pub fn set_reply_push_hook(hook: Option<Arc<dyn Fn(RemotingCommand) + Send + Sync>>) {
    *REPLY_PUSH_HOOK.lock().unwrap() = hook;
}

/// broker 统计管理器 —— Java `BrokerController` 持有的
/// `brokerStatsManager`（BrokerController.java:663-666 行
/// `new BrokerStatsManager(brokerConfig.getBrokerClusterName())`，
/// 注入 SendMessageProcessor / PullMessageProcessor / AdminBrokerProcessor
/// 的 send/pull/view 统计面）。本文件无 BrokerController（见 deviations），
/// 按仓内 REPLY_PUSH_HOOK 同款 file-level static stand-in：
/// `Mutex<Option<BrokerStatsManager>>`（None = 未初始化，`with_broker_stats_manager`
/// 惰性建 `BrokerStatsManager::new(BROKER_CLUSTER_NAME)`；Java 构造即武装）。
/// 315 `viewBrokerStatsData` 处理器（admin_processor）经 pub 取用器读。
static BROKER_STATS_MANAGER: Mutex<Option<BrokerStatsManager>> = Mutex::new(None);

/// 取用全局统计管理器（Java `brokerController.getBrokerStatsManager()` 对位）：
/// `None` 惰性建（Java 构造即武装，首次取用等价时刻）；闭包内完成 inc/读。
/// pub 供 admin_processor 315 读面（`getStatsItem`）。
pub fn with_broker_stats_manager<R>(f: impl FnOnce(&mut BrokerStatsManager) -> R) -> R {
    let mut mgr = BROKER_STATS_MANAGER.lock().unwrap();
    f(mgr.get_or_insert_with(|| BrokerStatsManager::new(BROKER_CLUSTER_NAME)))
}

/// broker 角色 —— 对齐 `MessageStoreConfig#brokerRole`
/// （MessageStoreConfig.java:130 行，默认 `ASYNC_MASTER`）。
/// 用 i32 存档：0 = ASYNC_MASTER，1 = SYNC_MASTER，2 = SLAVE。
static BROKER_ROLE: AtomicI32 = AtomicI32::new(0);
/// 对齐 `BrokerConfig#slaveReadEnable`（BrokerConfig.java:117 行，默认 false）。
static SLAVE_READ_ENABLE: AtomicBool = AtomicBool::new(false);
/// 对齐 `MessageStoreConfig#offsetCheckInSlave`（MessageStoreConfig.java:139 行，
/// 默认 false；PullMessageProcessor.java:430-431 行 OffsetMoved 纠偏门控）。
static OFFSET_CHECK_IN_SLAVE: AtomicBool = AtomicBool::new(false);
/// 对齐 `BrokerConfig#enablePropertyFilter`（`BrokerConfig.java:149` 默认
/// **false**，getter :664；PullMessageProcessor.java:223-228 行 SQL92 门控开关，
/// ClientManageProcessor.java:185 行 CHECK_CLIENT_CONFIG 同开关）。
static ENABLE_PROPERTY_FILTER: AtomicBool = AtomicBool::new(false);

/// 生产读面（Java `brokerController.getBrokerConfig().isEnablePropertyFilter()`，
/// `ClientManageProcessor.java:185` 调用点）：client_manager 的
/// CHECK_CLIENT_CONFIG 门控跨文件取该开关。
pub(crate) fn enable_property_filter() -> bool {
    ENABLE_PROPERTY_FILTER.load(Ordering::Relaxed)
}
/// 对齐 `BrokerConfig#filterSupportRetry`（默认 false；
/// `broker/filter/ExpressionForRetryMessageFilter#isMatchedByCommitLog`，
/// canonical 4.9.2；`%RETRY%` 主题且关时不做过滤直接匹配）。
static FILTER_SUPPORT_RETRY: AtomicBool = AtomicBool::new(false);
/// 对齐 `BrokerConfig#longPollingEnable`（默认 true；
/// PullMessageProcessor.java:413-415 行长/短轮询分支）。
static LONG_POLLING_ENABLE: AtomicBool = AtomicBool::new(true);
/// 对齐 `BrokerConfig#shortPollingTimeMills`（默认 1000ms；同上）。
static SHORT_POLLING_TIME_MILLS: AtomicI64 = AtomicI64::new(1000);
/// 长轮询定时线程使能（std-only 驱动 `check_hold_timeout` 的后台线程开关；
/// 单测可关以保证确定性，默认开，见 deviations）。
static HOLD_TIMER_ENABLED: AtomicBool = AtomicBool::new(true);

/// 文件内 consumer 位点表 —— 对齐
/// `ConsumerOffsetManager#offsetTable`（`(group, topic, queueId) → offset`；
/// `commitOffset(clientHost, group, topic, queueId, offset)`）。
/// 偏差：Java 版由 BrokerController 持有的 ConsumerOffsetManager 跨处理器共享并
/// 落盘（`consumerOffset.json`）；本文件无跨文件 BrokerController（见 deviations），
/// 此处为拉取守卫任务的最小内存 stand-in（随拉取捎带提交写入，不落盘）。
fn consumer_offset_table() -> &'static Mutex<HashMap<(String, String, i32), i64>> {
    static TABLE: OnceLock<Mutex<HashMap<(String, String, i32), i64>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 对齐 `BrokerRole.java`（`ASYNC_MASTER / SYNC_MASTER / SLAVE`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BrokerRole {
    AsyncMaster = 0,
    SyncMaster = 1,
    Slave = 2,
}

fn broker_role() -> BrokerRole {
    match BROKER_ROLE.load(Ordering::Relaxed) {
        1 => BrokerRole::SyncMaster,
        2 => BrokerRole::Slave,
        _ => BrokerRole::AsyncMaster,
    }
}

/// 对齐 `PullSysFlag.java`：
/// `FLAG_COMMIT_OFFSET = 0x1 / FLAG_SUSPEND = 0x2 / FLAG_SUBSCRIPTION = 0x4 /
/// FLAG_CLASS_FILTER = 0x8`（`buildSysFlag(commit, suspend, sub, classFilter)`
/// 按位或；`hasXxxFlag(sysFlag)` 按位与判）。
mod pull_sys_flag {
    pub const FLAG_COMMIT_OFFSET: i32 = 0x1;
    pub const FLAG_SUSPEND: i32 = 0x1 << 1;
    #[allow(dead_code)]
    pub const FLAG_SUBSCRIPTION: i32 = 0x1 << 2;
    #[allow(dead_code)]
    pub const FLAG_CLASS_FILTER: i32 = 0x1 << 3;

    pub fn has_commit_offset_flag(sys_flag: i32) -> bool {
        (sys_flag & FLAG_COMMIT_OFFSET) == FLAG_COMMIT_OFFSET
    }

    pub fn has_suspend_flag(sys_flag: i32) -> bool {
        (sys_flag & FLAG_SUSPEND) == FLAG_SUSPEND
    }

    #[allow(dead_code)]
    pub fn has_subscription_flag(sys_flag: i32) -> bool {
        (sys_flag & FLAG_SUBSCRIPTION) == FLAG_SUBSCRIPTION
    }
}

/// 文件内 Topic 表 —— 对齐 TopicConfigManager#topicConfigTable（TopicConfigManager.java）。
fn topic_table() -> &'static Mutex<HashMap<String, TopicConfig>> {
    static TABLE: OnceLock<Mutex<HashMap<String, TopicConfig>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 文件内订阅组表 —— 对齐 SubscriptionGroupManager#subscriptionGroupTable
/// （SubscriptionGroupManager.java:37-38、121-136 行查找/自动创建语义）。
fn subscription_table() -> &'static Mutex<HashMap<String, SubscriptionGroupConfigSnapshot>> {
    static TABLE: OnceLock<Mutex<HashMap<String, SubscriptionGroupConfigSnapshot>>> =
        OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

// ---------------------------------------------------------------------------
// B1c 订阅过滤支撑 —— 对齐 PullMessageProcessor.java:152-241 行
// ---------------------------------------------------------------------------

/// 对齐 `ExpressionType.java:59/52 行`（`TAG = "TAG" / SQL92 = "SQL92"`）。
const EXPRESSION_TYPE_TAG: &str = "TAG";
/// 对齐 `ExpressionType.java:52 行`（`SQL92 = "SQL92"`）。
const EXPRESSION_TYPE_SQL92: &str = "SQL92";

/// 对齐 `ExpressionType#isTagType`（`type == null || TAG.equals(type)`）。
fn is_tag_type(expression_type: Option<&str>) -> bool {
    match expression_type {
        None => true,
        Some(t) if t.is_empty() => true,
        Some(t) => t == EXPRESSION_TYPE_TAG,
    }
}

/// 文件内消费订阅明细表 —— 对齐 `ConsumerManager#consumerTable` 中
/// `ConsumerGroupInfo#subscriptionTable`（无订阅标志路径 174-204 行的服务端快照）。
/// 偏差：Java 由心跳注册驱动；本文件无跨文件 BrokerController（见 deviations），
/// 此处为最小内存 stand-in：无记录时退化为无过滤全量拉取（B1b 兼容行为）。
#[derive(Debug, Clone)]
struct StoredConsumerSubscription {
    sub_string: String,
    expression_type: String,
    sub_version: i64,
    /// 对齐 `ConsumerGroupInfo#messageModel` 是否 BROADCASTING（183-188 行管制输入）。
    message_model_broadcast: bool,
}

fn consumer_subscription_table(
) -> &'static Mutex<HashMap<(String, String), StoredConsumerSubscription>> {
    static TABLE: OnceLock<Mutex<HashMap<(String, String), StoredConsumerSubscription>>> =
        OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 文件内消费过滤数据表 —— 对齐 `ConsumerFilterManager#filterDataByTopic`
///（无订阅标志 SQL92 路径 205-219 行的服务端快照；值 = `ConsumerFilterData#clientVersion`）。
/// 偏差：同上，无心跳/FilterServer 注册链路，仅内存占位（见 deviations）。
fn consumer_filter_table() -> &'static Mutex<HashMap<(String, String), i64>> {
    static TABLE: OnceLock<Mutex<HashMap<(String, String), i64>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 对齐 `FilterAPI#build(topic, subscription, expressionType)`（TAG 分支全实现；
/// SQL92 仅做存在性校验，真表达式编译由 `resolve_pull_subscription`
/// 经 `filter.rs#compile`（`FilterFactory#compile` → `SelectorParser#parse`）完成）。
/// 返回 `(subString, expressionType, tags)`；TAG 按 `"||"` 切分去空白；
/// `"*"`/空归一为全订阅（`MessageFilter` 侧 `sub == "*"` 全过）。
fn filter_api_build(
    _topic: &str,
    subscription: &str,
    expression_type: &str,
) -> Result<(String, String, Vec<String>), String> {
    if is_tag_type(Some(expression_type)) {
        let trimmed = subscription.trim();
        if trimmed == "*" || trimmed.is_empty() {
            return Ok(("*".to_string(), EXPRESSION_TYPE_TAG.to_string(), Vec::new()));
        }
        let tags: Vec<String> = subscription
            .split("||")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        return Ok((subscription.to_string(), EXPRESSION_TYPE_TAG.to_string(), tags));
    }
    if expression_type == EXPRESSION_TYPE_SQL92 {
        if subscription.trim().is_empty() {
            return Err("parse the consumer's subscription failed".to_string());
        }
        return Ok((
            subscription.to_string(),
            EXPRESSION_TYPE_SQL92.to_string(),
            Vec::new(),
        ));
    }
    Err("parse the consumer's subscription failed".to_string())
}

/// 拉取订阅解析结果（`MessageFilter` 即 Java 230-237 行装配的过滤器；
/// `compiled` 为同表达式经 `filter.rs#compile`（`FilterFactory#compile` →
/// `SelectorParser#parse`，canonical 4.9.2）的编译产物，供拉取二次过滤求值；
/// TAG 时为 `None`；`filterSupportRetry` 包裹见拉取处的 `RetryMessageFilter`）。
struct ResolvedSubscription {
    filter: MessageFilter,
    compiled: Option<sql_filter::Filter>,
}

/// FAQ 地址常量已在文件头定义（`APPLY_TOPIC_URL` /
/// `SUBSCRIPTION_GROUP_NOT_EXIST_URL`，FAQUrl.java:31-40 行）；
/// 无订阅标志路径的 `SAME_GROUP_DIFFERENT_TOPIC` remark 随 ConsumerManager
/// 心跳态缺失而退化（见 deviations），此处不重复定义。

/// 对齐 152-228 行：有订阅标志走 `FilterAPI.build`（155-172 行）；
/// 无标志走服务端快照（174-220 行）。`Err(RemotingCommand)` 为已装好码/remark 的早退响应。
fn resolve_pull_subscription(
    request: &RemotingCommand,
    consumer_group: &str,
    topic: &str,
    has_subscription_flag: bool,
) -> Result<ResolvedSubscription, RemotingCommand> {
    let err = |code: ResponseCode, remark: String| {
        let mut r = RemotingCommand::create_response(code, request.opaque);
        r.remark = Some(remark);
        r
    };
    if has_subscription_flag {
        let subscription = request.get_ext_field("subscription").unwrap_or("");
        let expression_type = request
            .get_ext_field("expressionType")
            .unwrap_or(EXPRESSION_TYPE_TAG);
        let sub_version: i64 = request
            .get_ext_field("subVersion")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let (sub_string, expr, tags) =
            filter_api_build(topic, subscription, expression_type)
                .map_err(|remark| err(ResponseCode::SubscriptionParseFailed, remark))?;
        // Java 159-165 行：非 TAG 即走 `ConsumerFilterManager.build`
        //（`FilterFactory#compile` → `SelectorParser#parse`，canonical 4.9.2；
        // 此处同步编译并登记 `clientVersion = subVersion`）。
        let (filter, compiled) = if is_tag_type(Some(expr.as_str())) {
            let refs: Vec<&str> = tags.iter().map(|s| s.as_str()).collect();
            (MessageFilter::tag(&sub_string, &refs), None)
        } else {
            consumer_filter_table().lock().unwrap().insert(
                (topic.to_string(), consumer_group.to_string()),
                sub_version,
            );
            // Java: `ConsumerFilterManager#build` 编译失败即抛异常，
            // 上层映射为 `SUBSCRIPTION_PARSE_FAILED`（`PullMessageProcessor`
            // 155-172 行 try/catch → 166-172 行早退）。
            let compiled = sql_filter::compile(&sub_string)
                .map_err(|e| err(ResponseCode::SubscriptionParseFailed, e))?;
            (MessageFilter::sql92(&sub_string), Some(compiled))
        };
        return Ok(ResolvedSubscription { filter, compiled });
    }
    // 无订阅标志：服务端快照路径（174-220 行）。
    let entry = consumer_subscription_table()
        .lock()
        .unwrap()
        .get(&(consumer_group.to_string(), topic.to_string()))
        .cloned();
    let Some(entry) = entry else {
        // 偏差：无 ConsumerManager 心跳态时退化为无过滤全量拉取（B1b 兼容）。
        return Ok(ResolvedSubscription {
            filter: MessageFilter::tag("*", &[]),
            compiled: None,
        });
    };
    // Java 183-188 行：广播管制（组开关默认开，见 SubscriptionGroupConfigSnapshot）。
    let broadcast_denied = !subscription_table()
        .lock()
        .unwrap()
        .get(consumer_group)
        .map(|g| g.consume_broadcast_enable)
        .unwrap_or(true)
        && entry.message_model_broadcast;
    if broadcast_denied {
        return Err(err(
            ResponseCode::NoPermission,
            format!(
                "the consumer group[{}] can not consume by broadcast way",
                consumer_group
            ),
        ));
    }
    let req_sub_version: i64 = request
        .get_ext_field("subVersion")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if entry.sub_version < req_sub_version {
        // Java 198-204 行。
        return Err(err(
            ResponseCode::SubscriptionNotLatest,
            "the consumer's subscription not latest".to_string(),
        ));
    }
    if !is_tag_type(Some(entry.expression_type.as_str())) {
        // Java 205-219 行。
        let stored = consumer_filter_table()
            .lock()
            .unwrap()
            .get(&(topic.to_string(), consumer_group.to_string()))
            .copied();
        let Some(client_version) = stored else {
            return Err(err(
                ResponseCode::FilterDataNotExist,
                "The broker's consumer filter data is not exist!Your expression may be wrong!"
                    .to_string(),
            ));
        };
        if client_version < req_sub_version {
            return Err(err(
                ResponseCode::FilterDataNotLatest,
                "the consumer's consumer filter data not latest".to_string(),
            ));
        }
        // Java: 服务端快照的表达式已在注册（`checkClientConfig`）时编译，
        // 此处同步复编译供二次过滤求值；损坏即按订阅解析失败早退。
        let compiled = sql_filter::compile(&entry.sub_string)
            .map_err(|e| err(ResponseCode::SubscriptionParseFailed, e))?;
        return Ok(ResolvedSubscription {
            filter: MessageFilter::sql92(&entry.sub_string),
            compiled: Some(compiled),
        });
    }
    let trimmed = entry.sub_string.trim();
    let tags: Vec<String> = if trimmed == "*" || trimmed.is_empty() {
        Vec::new()
    } else {
        entry
            .sub_string
            .split("||")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    };
    let refs: Vec<&str> = tags.iter().map(|s| s.as_str()).collect();
    Ok(ResolvedSubscription {
        filter: MessageFilter::tag(&entry.sub_string, &refs),
        compiled: None,
    })
}

/// 对齐 TopicSysFlag.java:25-33 行：
/// `buildSysFlag(unit, hasUnitSub) = (unit ? 1 : 0) | (hasUnitSub ? 2 : 0)`。
fn build_topic_sys_flag(unit: bool, has_unit_sub: bool) -> i32 {
    (i32::from(unit)) | (i32::from(has_unit_sub) << 1)
}

/// 对齐 FAQUrl.java:26-28/41-57 行：
/// `suggestTodo(url) = "\nSee {url} for further details."`。
fn faq_suggest_todo(url: &str) -> String {
    format!("\nSee {} for further details.", url)
}

/// FAQ 地址常量（FAQUrl.java:31-40 行）。
const APPLY_TOPIC_URL: &str = "http://rocketmq.apache.org/docs/faq/";
const SUBSCRIPTION_GROUP_NOT_EXIST_URL: &str = "http://rocketmq.apache.org/docs/faq/";

/// 对齐 BrokerConfig.java:45 行 `defaultTopicQueueNums = 8`。
const DEFAULT_TOPIC_QUEUE_NUMS: i32 = 8;
/// 对齐 BrokerConfig.java:41 行 `brokerClusterName = "DefaultCluster"`。
/// 本项目无 BrokerController，取默认值注入 CLUSTER 属性（见 deviations）。
const BROKER_CLUSTER_NAME: &str = "DefaultCluster";
// MSG_REGION 默认值引用 `mix_all::DEFAULT_TRACE_REGION_ID`
//（MixAll.java:81 行 `"DefaultRegion"`）。
/// 对齐 AbstractSendMessageProcessor.java:62 行 `DLQ_NUMS_PER_GROUP = 1`。
const DLQ_NUMS_PER_GROUP: i32 = 1;
/// 批量 topic 长度上限 —— 对齐 asyncSendBatchMessage 581-585 行
/// `topic.length() > Byte.MAX_VALUE`（127）。
const MAX_BATCH_TOPIC_LEN: usize = i8::MAX as usize;
/// storeHost 固定回环 —— 对齐 SendMessageProcessor.java:285/294 行
/// `getStoreHost()`（本项目无网络监听地址，取 127.0.0.1:10911，见 deviations）。
fn store_host_v4() -> SocketAddrV4 {
    SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911)
}

/// 对齐 SendMessageProcessor.java:681-683 行 randomQueueId。
fn random_queue_id(write_queue_nums: i32) -> i32 {
    if write_queue_nums <= 1 {
        return 0;
    }
    let mut x = SEND_RANDOM_STATE.load(Ordering::Relaxed);
    if x == 0 {
        x = 0x9E37_79B9_7F4A_7C15;
    }
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    SEND_RANDOM_STATE.store(x, Ordering::Relaxed);
    ((x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % write_queue_nums as u64) as i32
}

/// 归一化后的发送请求头 —— 对齐 SendMessageRequestHeader.java:29-56 行字段；
/// V2 短字段按 createSendMessageRequestHeaderV1（57-72 行）先翻译为 V1 长名：
/// a→producerGroup b→topic c→defaultTopic d→defaultTopicQueueNums e→queueId
/// f→sysFlag g→bornTimestamp h→flag i→properties j→reconsumeTimes k→unitMode
/// l→maxReconsumeTimes（字段注释写作 consumeRetryTimes，以工厂方法映射为准）
/// m→batch。
#[derive(Debug, Clone, Default)]
struct SendMessageHeader {
    producer_group: String,
    topic: String,
    default_topic: String,
    default_topic_queue_nums: i32,
    queue_id: i32,
    sys_flag: i32,
    born_timestamp: i64,
    flag: i32,
    properties: String,
    reconsume_times: i32,
    unit_mode: bool,
    is_batch: bool,
    max_reconsume_times: Option<i32>,
}

fn header_field<'a>(request: &'a RemotingCommand, long: &str, short: &str) -> Option<&'a str> {
    request
        .get_ext_field(long)
        .or_else(|| request.get_ext_field(short))
}

fn parse_i32_field(request: &RemotingCommand, long: &str, short: &str, default: i32) -> i32 {
    header_field(request, long, short)
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn parse_bool_field(request: &RemotingCommand, long: &str, short: &str) -> bool {
    header_field(request, long, short)
        .map(|s| s.eq_ignore_ascii_case("true") || s == "1")
        .unwrap_or(false)
}

fn parse_send_header(request: &RemotingCommand) -> SendMessageHeader {
    let default_topic = header_field(request, "defaultTopic", "c")
        .unwrap_or(mix_all::DEFAULT_TOPIC)
        .to_string();
    SendMessageHeader {
        producer_group: header_field(request, "producerGroup", "a")
            .unwrap_or("")
            .to_string(),
        topic: header_field(request, "topic", "b").unwrap_or("").to_string(),
        default_topic_queue_nums: parse_i32_field(
            request,
            "defaultTopicQueueNums",
            "d",
            DEFAULT_TOPIC_QUEUE_NUMS,
        ),
        default_topic,
        queue_id: parse_i32_field(request, "queueId", "e", 0),
        sys_flag: parse_i32_field(request, "sysFlag", "f", 0),
        born_timestamp: header_field(request, "bornTimestamp", "g")
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(crate::common::message::now_millis),
        flag: parse_i32_field(request, "flag", "h", 0),
        properties: header_field(request, "properties", "i")
            .unwrap_or("")
            .to_string(),
        reconsume_times: parse_i32_field(request, "reconsumeTimes", "j", 0),
        unit_mode: parse_bool_field(request, "unitMode", "k"),
        is_batch: parse_bool_field(request, "batch", "m"),
        // Java: `request.getVersion() > MQVersion.Version.V3_4_9.ordinal()`
        // 才采信该头；本机协议 version 恒 0（见 deviations），此处以“字段出现”
        // 作为等价的存在性判定。
        max_reconsume_times: header_field(request, "maxReconsumeTimes", "l")
            .and_then(|s| s.parse().ok()),
    }
}

/// 对齐 TopicConfigManager.java:110-275 行 selectTopicConfig / createTopic：
/// 默认 topic（TBW102）仅在自动创建开启时兜底；新建 topic 继承默认队列数
/// （`min(clientDefaultTopicQueueNums, defaultWriteQueueNums)`）、清除
/// `PERM_INHERIT`、继承 filterType、带上调用方 topicSysFlag；TBW102 且关闭
/// 自动创建时把默认配置 perm 重置为读写（Java:235-253 行）。
fn create_topic_in_send_message_method(
    topic: &str,
    default_topic: &str,
    remote_address: &str,
    client_default_topic_queue_nums: i32,
    topic_sys_flag: i32,
) -> Option<TopicConfig> {
    if let Some(config) = topic_table().lock().unwrap().get(topic) {
        return Some(config.clone());
    }
    if AUTO_CREATE_TOPIC_ENABLE.load(Ordering::Relaxed) {
        let mut table = topic_table().lock().unwrap();
        table.entry(mix_all::DEFAULT_TOPIC.to_string()).or_insert(TopicConfig {
            topic_name: mix_all::DEFAULT_TOPIC.to_string(),
            read_queue_nums: DEFAULT_TOPIC_QUEUE_NUMS,
            write_queue_nums: DEFAULT_TOPIC_QUEUE_NUMS,
            perm: perm_name::PERM_INHERIT | perm_name::PERM_READ | perm_name::PERM_WRITE,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: false,
        });
    }
    let mut table = topic_table().lock().unwrap();
    if let Some(config) = table.get(topic) {
        return Some(config.clone());
    }
    let mut default_config = table.get(default_topic).cloned()?;
    let queue_nums = client_default_topic_queue_nums.min(default_config.write_queue_nums);
    if default_topic == mix_all::DEFAULT_TOPIC && !AUTO_CREATE_TOPIC_ENABLE.load(Ordering::Relaxed)
    {
        default_config.perm = perm_name::PERM_READ | perm_name::PERM_WRITE;
        if let Some(stored) = table.get_mut(default_topic) {
            stored.perm = default_config.perm;
        }
    }
    if !perm_name::is_inherited(default_config.perm) {
        return None;
    }
    let queue_nums = queue_nums.max(0);
    let perm = default_config.perm & (!perm_name::PERM_INHERIT);
    let config = TopicConfig {
        topic_name: topic.to_string(),
        read_queue_nums: queue_nums,
        write_queue_nums: queue_nums,
        perm,
        filter_type: default_config.filter_type,
        sys_flag: topic_sys_flag,
        order: false,
    };
    eprintln!(
        "create new topic by default topic:[{}] {} producer:[{}]",
        default_topic, config, remote_address
    );
    table.insert(topic.to_string(), config.clone());
    Some(config)
}

/// 对齐 AbstractSendMessageProcessor.java:82-105 行
/// createTopicInSendMessageBackMethod（get-or-create，filter 固定 SINGLE_TAG）。
fn create_topic_in_send_message_back_method(
    topic: &str,
    queue_nums: i32,
    perm: i32,
    topic_sys_flag: i32,
) -> TopicConfig {
    let mut table = topic_table().lock().unwrap();
    table
        .entry(topic.to_string())
        .or_insert_with(|| TopicConfig {
            topic_name: topic.to_string(),
            read_queue_nums: queue_nums,
            write_queue_nums: queue_nums,
            perm,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: topic_sys_flag,
            order: false,
        })
        .clone()
}

/// 对齐 TopicConfigManager.java:361-371 行 isOrderTopic（查表 order 标志）。
fn is_order_topic(topic: &str) -> bool {
    topic_table()
        .lock()
        .unwrap()
        .get(topic)
        .map(|c| c.order)
        .unwrap_or(false)
}

/// 对齐 SubscriptionGroupManager.java:121-136 行 findSubscriptionGroupConfig：
/// 缺失时若自动创建开或为系统组则新建默认配置，否则返回 None。
fn find_or_create_subscription_group(group: &str) -> Option<SubscriptionGroupConfigSnapshot> {
    let mut table = subscription_table().lock().unwrap();
    if let Some(config) = table.get(group) {
        return Some(config.clone());
    }
    if AUTO_CREATE_SUBSCRIPTION_GROUP.load(Ordering::Relaxed)
        || mix_all::is_sys_consumer_group(group)
    {
        let config = SubscriptionGroupConfigSnapshot::new(group);
        table.insert(group.to_string(), config.clone());
        return Some(config);
    }
    None
}

/// 对齐 AbstractSendMessageProcessor.java:167-235 行 msgCheck 全流程：
/// broker 写权限守卫（仅 order topic，:171-176）→ validateTopic（:177-179）→
/// isNotAllowedSendTopic（:180-182）→ select/create（:184-195，unitMode 下
/// retry topic sysFlag=2 / 非 retry sysFlag=1，:186-192）→ retry 前缀兜底
/// （:196-201）→ TOPIC_NOT_EXIST（:202-209）→ queueId 越界（:210-231）。
/// 返回 None 时 response 已按原文填好 code/remark。
fn msg_check(
    header: &SendMessageHeader,
    response: &mut RemotingCommand,
) -> Option<TopicConfig> {
    let broker_permission = BROKER_PERMISSION.load(Ordering::Relaxed);
    if !perm_name::is_writable(broker_permission) && is_order_topic(&header.topic) {
        response.code = ResponseCode::NoPermission as i32;
        response.remark = Some(format!(
            "the broker[{}] sending message is forbidden",
            broker_name()
        ));
        return None;
    }
    if !topic_validator::validate_topic(&header.topic, response) {
        return None;
    }
    if topic_validator::is_not_allowed_send_topic_with_response(&header.topic, response) {
        return None;
    }
    let mut topic_sys_flag = 0;
    if header.unit_mode {
        if header.topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
            topic_sys_flag = build_topic_sys_flag(false, true);
        } else {
            topic_sys_flag = build_topic_sys_flag(true, false);
        }
    }
    eprintln!(
        "the topic {} not exist, producer: {}",
        header.topic, header.producer_group
    );
    let mut topic_config = create_topic_in_send_message_method(
        &header.topic,
        &header.default_topic,
        &header.producer_group,
        header.default_topic_queue_nums,
        topic_sys_flag,
    );
    if topic_config.is_none() && header.topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
        topic_config = Some(create_topic_in_send_message_back_method(
            &header.topic,
            1,
            perm_name::PERM_WRITE | perm_name::PERM_READ,
            topic_sys_flag,
        ));
    }
    let Some(topic_config) = topic_config else {
        response.code = ResponseCode::TopicNotExist as i32;
        response.remark = Some(format!(
            "topic[{}] not exist, apply first please!{}",
            header.topic,
            faq_suggest_todo(APPLY_TOPIC_URL)
        ));
        return None;
    };
    let id_valid = topic_config
        .write_queue_nums
        .max(topic_config.read_queue_nums);
    if header.queue_id >= id_valid {
        let error_info = format!(
            "request queueId[{}] is illegal, {} Producer: {}",
            header.queue_id, topic_config, header.producer_group
        );
        eprintln!("{}", error_info);
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some(error_info);
        return None;
    }
    Some(topic_config)
}

/// broker 名占位 —— 对齐事务/回退 remark 中 `brokerConfig.getBrokerName()`；
/// 本文件无 BrokerController，固定 "broker-a"（见 deviations）。
fn broker_name() -> &'static str {
    "broker-a"
}

/// 对齐 preSend（SendMessageProcessor.java:685-711 行）：先置 MSG_REGION /
/// TRACE_ON（:688-689），拒绝窗口校验（:690-697），再 code=-1 哨兵 + msgCheck。
/// 返回的 response code 为 -1 表示预检通过（调用方继续走发送/批量分支）。
fn pre_send(
    request: &RemotingCommand,
    header: &SendMessageHeader,
) -> (RemotingCommand, Option<TopicConfig>) {
    let mut response = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    response.set_ext_field(
        message_const::PROPERTY_MSG_REGION,
        mix_all::DEFAULT_TRACE_REGION_ID,
    );
    response.set_ext_field(
        message_const::PROPERTY_TRACE_SWITCH,
        if TRACE_ON.load(Ordering::Relaxed) {
            "true"
        } else {
            "false"
        },
    );
    let start_timestamp = START_ACCEPT_SEND_REQUEST_TIMESTAMP.load(Ordering::Relaxed);
    if crate::common::message::now_millis() < start_timestamp {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some(format!(
            "broker unable to service, until {}",
            time_millis_to_human_string_2(start_timestamp)
        ));
        return (response, None);
    }
    // Java: `response.setCode(-1)`（:699）—— 哨兵：-1 = 预检通过。
    response.code = -1;
    let topic_config = msg_check(header, &mut response);
    if response.code != -1 {
        return (response, None);
    }
    (response, topic_config)
}

/// 对齐 UtilAll#timeMillisToHumanString2（`yyyy-MM-dd HH:mm:ss,SSS`）。
/// 偏差：Java 用 broker 本地时区，本机 std-only 取 UTC。
fn time_millis_to_human_string_2(millis: i64) -> String {
    let secs = millis.div_euclid(1000);
    let ms = millis.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02},{:03}",
        y,
        m,
        d,
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60,
        ms
    )
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// handleRetryAndDLQ 解析结果 —— 对齐 SendMessageProcessor.java:343-386 行：
/// 非重试 topic 原样；重试 topic 在重消费次数达上限（`reconsumeTimes >=
/// maxReconsumeTimes`，:369-379）时转 DLQ（queueId 重随机、delay 置 0）。
struct RetryDlqTarget {
    topic: String,
    queue_id: i32,
    delay_level: Option<i32>,
    sys_flag: i32,
}

/// 对齐 handleRetryAndDLQ（SendMessageProcessor.java:343-386 行）。
/// `maxReconsumeTimes` 版本门（:364-366）因本机 version 恒 0，改判字段出现与否。
fn handle_retry_and_dlq(
    header: &SendMessageHeader,
    response: &mut RemotingCommand,
    topic_config: TopicConfig,
    queue_id: i32,
) -> Option<RetryDlqTarget> {
    if !header.topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
        let mut sys_flag = header.sys_flag;
        if topic_config.filter_type == TopicFilterType::MultiTag {
            sys_flag |= message_sys_flag::MULTI_TAGS_FLAG;
        }
        return Some(RetryDlqTarget {
            topic: header.topic.clone(),
            queue_id,
            delay_level: None,
            sys_flag,
        });
    }
    let group = header.topic[mix_all::RETRY_GROUP_TOPIC_PREFIX.len()..].to_string();
    let Some(subscription) = find_or_create_subscription_group(&group) else {
        response.code = ResponseCode::SubscriptionGroupNotExist as i32;
        response.remark = Some(format!(
            "subscription group not exist, {} {}",
            group,
            faq_suggest_todo(SUBSCRIPTION_GROUP_NOT_EXIST_URL)
        ));
        return None;
    };
    let mut max_reconsume_times = subscription.retry_max_times;
    if let Some(v) = header.max_reconsume_times {
        max_reconsume_times = v;
    }
    if header.reconsume_times >= max_reconsume_times {
        let dlq_topic = mix_all::get_dlq_topic(&group);
        let dlq_config = create_topic_in_send_message_back_method(
            &dlq_topic,
            DLQ_NUMS_PER_GROUP,
            perm_name::PERM_WRITE | perm_name::PERM_READ,
            0,
        );
        let mut sys_flag = header.sys_flag;
        if dlq_config.filter_type == TopicFilterType::MultiTag {
            sys_flag |= message_sys_flag::MULTI_TAGS_FLAG;
        }
        return Some(RetryDlqTarget {
            topic: dlq_topic,
            queue_id: random_queue_id(DLQ_NUMS_PER_GROUP),
            delay_level: Some(0),
            sys_flag,
        });
    }
    let mut sys_flag = header.sys_flag;
    if topic_config.filter_type == TopicFilterType::MultiTag {
        sys_flag |= message_sys_flag::MULTI_TAGS_FLAG;
    }
    Some(RetryDlqTarget {
        topic: header.topic.clone(),
        queue_id,
        delay_level: None,
        sys_flag,
    })
}

pub fn send_message_processor(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java: asyncProcessRequest 91-106 行按 code 分发：
    // 36 → asyncConsumerSendMsgBack；320/批量标志 → asyncSendBatchMessage；
    // 其余（含 310，短字段先归一为 V1）→ asyncSendMessage。
    // 324 SEND_REPLY_MESSAGE / 325 SEND_REPLY_MESSAGE_V2（Java 侧由
    // ReplyMessageProcessor#requestReplyMessage 接管）同样复用 send 路径落盘。
    if request.code == RequestCode::ConsumerSendMsgBack as i32 {
        return consumer_send_msg_back(ctx, request);
    }
    let mut header = parse_send_header(request);
    // Java: asyncProcessRequest 99-100 行 —— `buildMsgContext` +
    // `executeSendMessageHookBefore` 在 preSend/队列分配之前（单/批共享同一
    // context；无钩子时 build 返回 null，此处 `None` 等价）。回写后的属性串
    // 即后续落盘解析源（`requestHeader.setProperties(...)`）。
    let mqtrace = if hooks::has_send_message_hooks() {
        let injected = hooks::inject_trace_region(
            &header.properties,
            mix_all::DEFAULT_TRACE_REGION_ID,
            TRACE_ON.load(Ordering::Relaxed),
        );
        let body_len = request.body.as_ref().map(Vec::len).unwrap_or(0);
        let addr = broker_addr();
        let mut context = hooks::build_send_message_context(
            &header.producer_group,
            &header.topic,
            &injected,
            header.born_timestamp,
            &addr,
            "",
            mix_all::DEFAULT_TRACE_REGION_ID,
        );
        header.properties = hooks::execute_send_message_hook_before(
            &mut context,
            &header.producer_group,
            &header.topic,
            header.queue_id,
            body_len,
            &injected,
            "",
            &addr,
        );
        Some(context)
    } else {
        None
    };
    let (response, topic_config) = pre_send(request, &header);
    let Some(topic_config) = topic_config else {
        return response;
    };
    if header.is_batch || request.code == RequestCode::SendBatchMessage as i32 {
        let (resp, _) = send_batch_message(ctx, request, &header, response, topic_config, mqtrace);
        return resp;
    }
    let (response, mqtrace) =
        send_single_message(ctx, request, &header, response, topic_config, mqtrace);
    // 324/325 落盘成功后经 326 推回请求方（Java: ReplyMessageProcessor#
    // requestReplyMessage 的后半段；此处 channel-less，经钩子交付）。
    if (request.code == RequestCode::SendReplyMessage as i32
        || request.code == RequestCode::SendReplyMessageV2 as i32)
        && response.code == ResponseCode::Success as i32
    {
        push_reply_message(request, &header, &response);
        // QUIRK（4.9.2 唯一 After 分发点：ReplyMessageProcessor.java:71）——
        // 普通发送只填充 commercial（`handlePutMessageResultFuture`），After
        // 仅 reply 路径分发。
        if let Some(mut context) = mqtrace {
            let queue_id = response
                .get_ext_field("queueId")
                .and_then(|s| s.parse::<i32>().ok());
            let queue_offset = response
                .get_ext_field("queueOffset")
                .and_then(|s| s.parse::<i64>().ok());
            hooks::execute_send_message_hook_after(
                &mut context,
                response.get_ext_field("msgId"),
                queue_id,
                queue_offset,
                response.code,
                response.remark.as_deref(),
            );
        }
    }
    response
}

/// Java: `ReplyMessageProcessor#requestReplyMessage` 的推回半段 —— 324/325 落盘
/// 成功后，用落盘结果组装 326（body 原样 + `ReplyMessageRequestHeader` 十字段：
/// topic/queueId 取落盘位点，storeTimestamp 取当前毫秒，storeHost 取本机 store
/// 地址，bornHost 缺省（in-process 无请求方地址——偏差已注），其余取请求头，
/// properties 透传原文、含 `CORRELATION_ID` / `REPLY_TO_CLIENT`），
/// 经 `REPLY_PUSH_HOOK` 交付（Java 为 channel 推回；未注册钩子则仅落盘）。
fn push_reply_message(
    request: &RemotingCommand,
    header: &SendMessageHeader,
    response: &RemotingCommand,
) {
    let hook = REPLY_PUSH_HOOK.lock().unwrap().clone();
    let Some(hook) = hook else { return };
    let queue_id = response
        .get_ext_field("queueId")
        .and_then(|s| s.parse::<i32>().ok())
        .unwrap_or(header.queue_id);
    let reply_header = mix_all::ReplyMessageRequestHeader {
        topic: header.topic.clone(),
        queue_id,
        store_timestamp: crate::common::message::now_millis(),
        born_host: None,
        store_host: Some(SocketAddr::V4(store_host_v4())),
        sys_flag: header.sys_flag,
        flag: header.flag,
        properties: parse_property_string(&header.properties)
            .into_iter()
            .collect(),
        born_timestamp: header.born_timestamp,
        reconsume_times: header.reconsume_times,
    };
    let mut push = RemotingCommand::create_request(RequestCode::PushReplyMessageToClient);
    for (k, v) in reply_header.to_ext_fields() {
        push.set_ext_field(&k, &v);
    }
    push.body = request.body.clone();
    hook(push);
}

/// commercial 填充（SendMessageProcessor.java:545-571 行
/// `handlePutMessageResultFuture` 的 `hasSendMessageHook` 两分支）——成功
/// `ceil(wroteBytes/64K)*base` SEND_SUCCESS（:551-556），失败
/// `ceil(body/64K)` SEND_FAILURE（:563-568，无 `* base`）；owner 取请求
/// `Owner` 扩展字段（:525）。单/批（含事务 prepare）共享同一填充，
/// 与 Java 共用 `handlePutMessageResultFuture` 同构。
fn fill_mqtrace_commercial(
    request: &RemotingCommand,
    response: &RemotingCommand,
    wrote_bytes: Option<i32>,
    mqtrace: &mut Option<hooks::SendMessageContext>,
) {
    let Some(context) = mqtrace else {
        return;
    };
    let owner = request.get_ext_field(hooks::COMMERCIAL_OWNER);
    if response.code == ResponseCode::Success as i32 {
        hooks::fill_send_success_commercial(
            context,
            wrote_bytes.unwrap_or(0),
            COMMERCIAL_BASE_COUNT.load(Ordering::Relaxed),
            owner,
        );
    } else {
        hooks::fill_send_failure_commercial(
            context,
            request.body.as_ref().map(Vec::len).unwrap_or(0),
            owner,
        );
    }
}

/// 对齐 asyncSendMessage（SendMessageProcessor.java:265-328 行，tag 42df791）：
/// queueId<0 随机分配（:277-283）→ handleRetryAndDLQ（:290）→ WAIT 剔除
/// （:292-300，省 ~9 字节落盘）→ TRAN_MSG 走事务 prepare（:312-324）→
/// putMessage + handlePutMessageResult。
/// REPLY-01 例外（ReplyMessageProcessor.java:124-153 processReplyMessageRequest，
/// tag 42df791）：324/325 直接 build + push + 条件存储（:133-150），全程无
/// handleRetryAndDLQ、无 TRAN_MSG 事务分支（对比 SendMessageProcessor.java:290 / :312-324）。
/// 故 324/325 在此跳过重试/DLQ 改写与事务 prepare，直存原 topic。
/// `mqtrace` 为分发层 Before 产物（`None` = 无钩子时 Java null）；落盘后就地
/// commercial 填充并随响应返回（reply 路径由分发层取走做 After 分发）。
fn send_single_message(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
    header: &SendMessageHeader,
    mut response: RemotingCommand,
    topic_config: TopicConfig,
    mut mqtrace: Option<hooks::SendMessageContext>,
) -> (RemotingCommand, Option<hooks::SendMessageContext>) {
    let mut queue_id = header.queue_id;
    if queue_id < 0 {
        // Java: `queueId = randomQueueId(topicConfig.getWriteQueueNums())`（:281）。
        // 偏差：writeQueueNums=0 时 Java 抛 ArithmeticException，此处落 0 队列。
        queue_id = random_queue_id(topic_config.write_queue_nums.max(1));
    }
    // REPLY-01（ReplyMessageProcessor.java:133-150，tag 42df791 无
    // handleRetryAndDLQ、无 TRAN_MSG 分支）：324/325 跳过重试/DLQ 改写，
    // 直存原 topic（sysFlag 仅 MultiTag OR，与 :133-150 的直接 build 同构）。
    let is_reply = request.code == RequestCode::SendReplyMessage as i32
        || request.code == RequestCode::SendReplyMessageV2 as i32;
    let Some(target) = (if is_reply {
        let mut sys_flag = header.sys_flag;
        if topic_config.filter_type == TopicFilterType::MultiTag {
            sys_flag |= message_sys_flag::MULTI_TAGS_FLAG;
        }
        Some(RetryDlqTarget {
            topic: header.topic.clone(),
            queue_id,
            delay_level: None,
            sys_flag,
        })
    } else {
        handle_retry_and_dlq(header, &mut response, topic_config, queue_id)
    }) else {
        return (response, mqtrace);
    };

    // Java: origProps 解析（MessageDecoder.string2messageProperties）+ CLUSTER
    // 注入（:292-296）；WAIT 属性剔除出落盘字节、写完加回（:298-300）。
    let mut props_map: HashMap<String, String> =
        parse_property_string(&header.properties).into_iter().collect();
    let wait_value = props_map.remove(message_const::PROPERTY_WAIT_STORE_MSG_OK);
    props_map.insert(
        message_const::PROPERTY_CLUSTER.to_string(),
        BROKER_CLUSTER_NAME.to_string(),
    );

    let mut ext = MessageExt::new(&target.topic, request.body.clone().unwrap_or_default(), store_host_v4());
    ext.queue_id = target.queue_id;
    ext.sys_flag = target.sys_flag;
    ext.born_timestamp = header.born_timestamp;
    ext.store_host = store_host_v4();
    ext.reconsume_times = header.reconsume_times;
    ext.message.flag = header.flag;
    ext.message.properties = props_map;
    if let Some(delay) = target.delay_level {
        ext.message.set_delay_time_level(delay);
    }
    // Java: SendMessageProcessor 侧把 producerGroup 注入 PGROUP 属性
    // （EndTransaction 的 checkPrepareMessage 按此校验生产者归属）。
    if !header.producer_group.is_empty() {
        ext.message.set_property(
            message_const::PROPERTY_PRODUCER_GROUP,
            &header.producer_group,
        );
    }
    let mut inner = MessageExtBrokerInner::from_ext(ext);
    if let Some(wait) = wait_value {
        inner.wait_store_msg_ok = !wait.eq_ignore_ascii_case("false");
        inner
            .message_ext
            .message
            .properties
            .insert(message_const::PROPERTY_WAIT_STORE_MSG_OK.to_string(), wait);
    }

    let is_transaction = inner
        .message_ext
        .message
        .properties
        .get(message_const::PROPERTY_TRANSACTION_PREPARED)
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    // REPLY-01：324/325 无 TRAN_MSG 分支（ReplyMessageProcessor.java:133-150
    // 直接 putMessage），TRAN_MSG 属性 + 干净 sysFlag 也按普通消息直存。
    if is_transaction && !is_reply {
        if ctx.reject_transaction_message {
            // Java 316-322 行原文 remark。
            response.code = ResponseCode::NoPermission as i32;
            response.remark = Some(format!(
                "the broker[{}] sending transaction message is forbidden",
                broker_name()
            ));
            return (response, mqtrace);
        }
        // Java: `getTransactionalMessageService().asyncPrepareMessage`（:324）。
        let svc = TransactionalMessageService::new(ctx.message_store.clone(), broker_name());
        let result = svc.async_prepare_message(inner);
        let msg_id =
            MessageDecoder::create_message_id(&SocketAddr::V4(store_host_v4()), result.wrote_offset);
        apply_put_message_result(&mut response, &result, target.queue_id, &msg_id, result.queue_offset);
        // Java: handlePutMessageResult sendOK 块统计（:528-536 行）。prepare 路径
        // `msg` 即改写后 msgInner（topic = RMQ_SYS_TRANS_HALF_TOPIC、queueId = 0，
        // TransactionalMessageBridge.parseHalfMessageInner 209-210 行），SCHEDULE
        // 守卫恒 false，恒等块三 inc 落在 half topic 上。此处以 half topic 常量
        // 建键（Rust `async_prepare_message` 消费 inner，无法回读）。
        if matches!(
            result.status,
            PutMessageStatus::Ok
                | PutMessageStatus::FlushDiskTimeout
                | PutMessageStatus::FlushSlaveTimeout
                | PutMessageStatus::SlaveNotAvailable
        ) {
            let half_topic = crate::store::transaction::build_half_topic();
            let (msg_num, wrote_bytes) = (result.msg_num as i64, result.wrote_bytes as i64);
            with_broker_stats_manager(|m| {
                m.inc_topic_put_nums_n(half_topic, msg_num, 1);
                m.inc_topic_put_size(half_topic, wrote_bytes);
                m.inc_broker_put_nums_n(msg_num);
            });
        }
        fill_mqtrace_commercial(request, &response, Some(result.wrote_bytes), &mut mqtrace);
        return (response, mqtrace);
    }
    // Java: `this.brokerController.getMessageStore().putMessage(msgInner)`（:326）。
    let result = ctx.message_store.put_message(&mut inner);
    // reput 分发（Java: ReputMessageService 异步；std-only 同步 stand-in）
    ctx.message_store.dispatch_commit_log();
    if result.status == PutMessageStatus::Ok {
        // B1c：新消息到达唤醒长轮询（PullRequestHoldService#notifyMessageArriving）。
        notify_message_arriving(ctx, &target.topic, target.queue_id);
    }
    let msg_id =
        MessageDecoder::create_message_id(&SocketAddr::V4(store_host_v4()), result.wrote_offset);
    apply_put_message_result(&mut response, &result, target.queue_id, &msg_id, result.queue_offset);
    // Java: handlePutMessageResult sendOK 块统计（:527-536 行）。`msg` 即落盘后
    // 的 msgInner：delay 改写后 topic = SCHEDULE_TOPIC_XXXX（CommitLog 897-901 行）
    // 时 SCHEDULE 守卫块生效，且恒等块三 inc 以改写后 topic 建键。Rust 侧
    // `put_message(&mut inner)` 同样就地改写（见 deviations），此处读回 post-put
    // topic/queueId 与 Java `msg.getTopic()/getQueueId()` 语义一致。
    if matches!(
        result.status,
        PutMessageStatus::Ok
            | PutMessageStatus::FlushDiskTimeout
            | PutMessageStatus::FlushSlaveTimeout
            | PutMessageStatus::SlaveNotAvailable
    ) {
        let put_topic = inner.message_ext.message.topic.clone();
        let put_queue_id = inner.message_ext.queue_id;
        let (msg_num, wrote_bytes) = (result.msg_num as i64, result.wrote_bytes as i64);
        with_broker_stats_manager(|m| {
            if put_topic == topic_validator::RMQ_SYS_SCHEDULE_TOPIC {
                m.inc_queue_put_nums_n(&put_topic, put_queue_id, msg_num, 1);
                m.inc_queue_put_size(&put_topic, put_queue_id, wrote_bytes);
            }
            m.inc_topic_put_nums_n(&put_topic, msg_num, 1);
            m.inc_topic_put_size(&put_topic, wrote_bytes);
            m.inc_broker_put_nums_n(msg_num);
        });
    }
    fill_mqtrace_commercial(request, &response, Some(result.wrote_bytes), &mut mqtrace);
    (response, mqtrace)
}

/// 对齐 asyncConsumerSendMsgBack（SendMessageProcessor.java:115-262 行）：
/// 订阅组查找/自动创建（:124-135）→ broker 写权限（:137-142）→
/// retryQueueNums<=0 直接成功（:144-148）→ 重试 topic 创建（:149-155）→
/// topic 写权限（:156-163）→ 按 offset 回查原消息（:164-171）→
/// RETRY_TOPIC 回填（:174-176）→ maxReconsume/负 delay 判 DLQ（:178-196）→
/// delayLevel==0 时 `3 + reconsumeTimes`（:197-199）→ 组装回写入库（:201-245）
/// → sendBack 专用响应映射（:247-257）。
fn consumer_send_msg_back(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let mut response = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    let group = request.get_ext_field("group").unwrap_or("").to_string();
    // Java: SendMessageProcessor.java:121-123 —— sendBack consume-after 位于
    // 订阅组查找之前：`hasConsumeMessageHook() && !isBlank(originMsgId)` 时按
    // `originTopic` 组装 `SEND_BACK × 1` 上下文（668-679 行）并分发 After。
    // 偏差：本机此前未解析 `originTopic` 扩展字段，此处补齐（缺省 ""）。
    let origin_topic = request
        .get_ext_field("originTopic")
        .unwrap_or("")
        .to_string();
    if hooks::has_consume_message_hooks()
        && !request
            .get_ext_field("originMsgId")
            .unwrap_or("")
            .trim()
            .is_empty()
    {
        let mut back_context = hooks::build_sendback_consume_context(
            &hooks::get_namespace_from_resource(&group),
            &group,
            &origin_topic,
            request.get_ext_field(hooks::COMMERCIAL_OWNER),
        );
        hooks::execute_consume_message_hook_after(&mut back_context);
    }
    let offset: i64 = request
        .get_ext_field("offset")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let mut delay_level: i32 = request
        .get_ext_field("delayLevel")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let origin_msg_id = request.get_ext_field("originMsgId").unwrap_or("");
    let unit_mode = request
        .get_ext_field("unitMode")
        .map(|s| s.eq_ignore_ascii_case("true") || s == "1")
        .unwrap_or(false);
    // Java 183-185 行：`request.getVersion() > V3_4_9` 才用头上 maxReconsumeTimes；
    // 本机 version 恒 0（见 deviations），以字段出现与否等价判定。
    let max_reconsume_ext: Option<i32> = request
        .get_ext_field("maxReconsumeTimes")
        .and_then(|s| s.parse().ok());

    let Some(subscription) = find_or_create_subscription_group(&group) else {
        response.code = ResponseCode::SubscriptionGroupNotExist as i32;
        response.remark = Some(format!(
            "subscription group not exist, {} {}",
            group,
            faq_suggest_todo(SUBSCRIPTION_GROUP_NOT_EXIST_URL)
        ));
        return response;
    };
    if !perm_name::is_writable(BROKER_PERMISSION.load(Ordering::Relaxed)) {
        response.code = ResponseCode::NoPermission as i32;
        response.remark = Some(format!(
            "the broker[{}] sending message is forbidden",
            broker_name()
        ));
        return response;
    }
    if subscription.retry_queue_nums <= 0 {
        response.code = ResponseCode::Success as i32;
        response.remark = None;
        return response;
    }
    let mut new_topic = mix_all::get_retry_topic(&group);
    let mut queue_id = random_queue_id(subscription.retry_queue_nums);
    let mut topic_sys_flag = 0;
    if unit_mode {
        topic_sys_flag = build_topic_sys_flag(false, true);
    }
    let mut topic_config = create_topic_in_send_message_back_method(
        &new_topic,
        subscription.retry_queue_nums,
        perm_name::PERM_WRITE | perm_name::PERM_READ,
        topic_sys_flag,
    );
    if !perm_name::is_writable(topic_config.perm) {
        response.code = ResponseCode::NoPermission as i32;
        response.remark = Some(format!(
            "the topic[{}] sending message is forbidden",
            new_topic
        ));
        return response;
    }
    let Some(mut msg_ext) = ctx.message_store.commit_log.get_message(offset) else {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some(format!("look message by offset failed, {}", offset));
        return response;
    };
    if !msg_ext
        .message
        .properties
        .contains_key(message_const::PROPERTY_RETRY_TOPIC)
    {
        let origin_topic = msg_ext.message.topic.clone();
        msg_ext
            .message
            .properties
            .insert(message_const::PROPERTY_RETRY_TOPIC.to_string(), origin_topic);
    }
    let mut max_reconsume_times = subscription.retry_max_times;
    if let Some(v) = max_reconsume_ext {
        max_reconsume_times = v;
    }
    if msg_ext.reconsume_times >= max_reconsume_times || delay_level < 0 {
        new_topic = mix_all::get_dlq_topic(&group);
        topic_config = create_topic_in_send_message_back_method(
            &new_topic,
            DLQ_NUMS_PER_GROUP,
            perm_name::PERM_WRITE | perm_name::PERM_READ,
            0,
        );
        queue_id = random_queue_id(DLQ_NUMS_PER_GROUP);
        delay_level = 0;
    } else if delay_level == 0 {
        delay_level = 3 + msg_ext.reconsume_times;
    }

    let mut props_map = msg_ext.message.properties.clone();
    props_map.insert(
        message_const::PROPERTY_DELAY_TIME_LEVEL.to_string(),
        delay_level.to_string(),
    );
    let origin = if origin_msg_id.trim().is_empty() {
        msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_UNIQ_KEY)
            .cloned()
            .unwrap_or_default()
    } else {
        origin_msg_id.to_string()
    };
    props_map.insert(
        message_const::PROPERTY_ORIGIN_MESSAGE_ID.to_string(),
        origin,
    );
    let mut inner_ext = MessageExt::new(&new_topic, msg_ext.message.body.clone(), store_host_v4());
    inner_ext.queue_id = queue_id;
    inner_ext.sys_flag = msg_ext.sys_flag;
    inner_ext.born_timestamp = msg_ext.born_timestamp;
    inner_ext.born_host = msg_ext.born_host;
    inner_ext.born_host_v6 = msg_ext.born_host_v6;
    inner_ext.store_host = store_host_v4();
    inner_ext.store_host_v6 = msg_ext.store_host_v6;
    inner_ext.reconsume_times = msg_ext.reconsume_times + 1;
    inner_ext.message.flag = msg_ext.message.flag;
    inner_ext.message.properties = props_map;
    let mut inner = MessageExtBrokerInner::from_ext(inner_ext);
    // Java: `msgInner.setWaitStoreMsgOK(false)`（:240）。
    inner.wait_store_msg_ok = false;
    let result = ctx.message_store.put_message(&mut inner);
    ctx.message_store.dispatch_commit_log();
    if result.status == PutMessageStatus::Ok {
        // B1c：新消息到达唤醒长轮询（PullRequestHoldService#notifyMessageArriving）。
        notify_message_arriving(ctx, &new_topic, queue_id);
    }
    if result.status == PutMessageStatus::Ok {
        // Java: PUT_OK 分支统计（SendMessageProcessor.java:231-241 行）。
        // backTopic = RETRY_TOPIC 属性（null 时回填已是原 topic，:193-196 行）
        // 优先，否则 msgExt 当前 topic；SCHEDULE 守卫四 inc 以改写后
        // msgInner 的 topic/queueId 建键（delay 改写后 = SCHEDULE_TOPIC_XXXX）。
        let back_topic = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_RETRY_TOPIC)
            .cloned()
            .unwrap_or_else(|| msg_ext.message.topic.clone());
        with_broker_stats_manager(|m| {
            if inner.message_ext.message.topic == topic_validator::RMQ_SYS_SCHEDULE_TOPIC {
                m.inc_topic_put_nums(&inner.message_ext.message.topic);
                m.inc_topic_put_size(
                    &inner.message_ext.message.topic,
                    result.wrote_bytes as i64,
                );
                m.inc_queue_put_nums(
                    &inner.message_ext.message.topic,
                    inner.message_ext.queue_id,
                );
                m.inc_queue_put_size(
                    &inner.message_ext.message.topic,
                    inner.message_ext.queue_id,
                    result.wrote_bytes as i64,
                );
            }
            m.inc_send_back_nums(&group, &back_topic);
        });
        response.code = ResponseCode::Success as i32;
        response.remark = None;
    } else {
        // Java: 非 PUT_OK 一律 SYSTEM_ERROR + 状态名原文（:254-257）。
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some(put_message_status_name(&result.status).to_string());
    }
    let _ = topic_config;
    response
}

/// 批量单条的客户端帧 —— 对齐 MessageDecoder#encodeMessage（客户端拼 batch body
/// 用的帧格式：TOTALSIZE / MAGICCODE / BODYCRC / FLAG / BODY / PROPERTIES，
/// 与 CommitLog 落盘帧不同；服务端 asyncSendBatchMessage 解帧后经 asyncPutMessages
/// 原子落盘（575-620 行经 730-846 行），见 asyncPutMessages）。
struct ClientBatchItem {
    flag: i32,
    body: Vec<u8>,
    properties: HashMap<String, String>,
}

/// 按客户端 `encodeMessage` 帧切分 batch body。帧损坏（长度越界/截断）返回 Err。
fn split_batch_body(body: &[u8]) -> Result<Vec<ClientBatchItem>, ()> {
    let mut items = Vec::new();
    let mut pos = 0usize;
    while pos < body.len() {
        let rest = &body[pos..];
        if rest.len() < 16 {
            return Err(());
        }
        let total_size = i32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
        if total_size < 16 || total_size > rest.len() {
            return Err(());
        }
        let frame = &rest[..total_size];
        let flag = i32::from_be_bytes([frame[12], frame[13], frame[14], frame[15]]);
        if frame.len() < 20 {
            return Err(());
        }
        let body_len = i32::from_be_bytes([frame[16], frame[17], frame[18], frame[19]]) as usize;
        if 20 + body_len + 2 > frame.len() {
            return Err(());
        }
        let msg_body = frame[20..20 + body_len].to_vec();
        let props_len =
            i16::from_be_bytes([frame[20 + body_len], frame[20 + body_len + 1]]) as usize;
        if 20 + body_len + 2 + props_len != frame.len() {
            return Err(());
        }
        let props_bytes = &frame[20 + body_len + 2..];
        let props_str = std::str::from_utf8(props_bytes).map_err(|_| ())?;
        items.push(ClientBatchItem {
            flag,
            body: msg_body,
            properties: parse_property_string(props_str).into_iter().collect(),
        });
        pos += total_size;
    }
    Ok(items)
}

/// 对齐 asyncSendBatchMessage（SendMessageProcessor.java:575-620 行，tag
/// 42df791）：仅 topic 超长拒收（:593-596）；Java 批量路径无任何基于属性的
/// 事务/delay 拒绝，拒绝只在 store 层 CommitLog.java:736-742（tranType !=
/// NOT_TYPE → MESSAGE_ILLEGAL :738-739；delayTimeLevel FIELD > 0 →
/// MESSAGE_ILLEGAL :741-742）。broker 自建批 delayTimeLevel 恒 0，故
/// sysFlag=0 批即使带 DELAY/TRAN_MSG 头属性也照常存储 —— 此处不做处理器层
/// 预检，完全交由 `put_messages`（CommitLog 对齐层）判定。
/// 解帧经 `put_messages` 原子落盘（Java 同批一次 put，失败整批丢弃；
/// CommitLog.java:730-846）→ handlePutMessageResult。
/// 逐条 FLAG/属性由客户端批体透传（`item_flags`/`item_properties`；
/// 对齐 `MessageExtEncoder#encode(batch)` 1608-1609/1615-1618 行读、
/// 1648-1649/1678-1684 行写），共享头字段取请求头（批量头语义）。
fn send_batch_message(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
    header: &SendMessageHeader,
    mut response: RemotingCommand,
    topic_config: TopicConfig,
    mut mqtrace: Option<hooks::SendMessageContext>,
) -> (RemotingCommand, Option<hooks::SendMessageContext>) {
    let mut queue_id = header.queue_id;
    if queue_id < 0 {
        queue_id = random_queue_id(topic_config.write_queue_nums.max(1));
    }
    if header.topic.encode_utf16().count() > MAX_BATCH_TOPIC_LEN {
        response.code = ResponseCode::MessageIllegal as i32;
        response.remark = Some(format!(
            "message topic length too long {}",
            header.topic.encode_utf16().count()
        ));
        return (response, mqtrace);
    }
    let batch_props: HashMap<String, String> =
        parse_property_string(&header.properties).into_iter().collect();
    // BATCH-01（tag 42df791）：Java asyncSendBatchMessage 无处理器层
    // 事务/delay 预检（仅 :593-596 topic 超长分支），拒绝语义归
    // CommitLog.asyncPutMessages :736-742（sysFlag tranType + FIELD
    // delayTimeLevel；本机 `put_messages` 已同构实现）。故此处不按头属性
    // DELAY/TRAN_MSG 拒收；sysFlag 非 NOT_TYPE 批仍由 store 层判 MESSAGE_ILLEGAL。
    let body = request.body.clone().unwrap_or_default();
    let items = match split_batch_body(&body) {
        Ok(items) if !items.is_empty() => items,
        _ => {
            response.code = ResponseCode::MessageIllegal as i32;
            response.remark = Some("batch message body is illegal".to_string());
            return (response, mqtrace);
        }
    };
    let mut sys_flag = header.sys_flag;
    if topic_config.filter_type == TopicFilterType::MultiTag {
        sys_flag |= message_sys_flag::MULTI_TAGS_FLAG;
    }
    // Java: 批属性（header 级）拼接到各子消息（`encode(batch)` 1682-1684 行）；
    // 此处先进 batch.properties（逐条帧属性经 `item_properties` 另行透传，
    // 合并时批属性覆盖同名键），CLUSTER 同单条路径注入。
    let mut shared_props = batch_props;
    shared_props.insert(
        message_const::PROPERTY_CLUSTER.to_string(),
        BROKER_CLUSTER_NAME.to_string(),
    );
    let mut batch = MessageExtBatch {
        topic: header.topic.clone(),
        queue_id,
        flag: header.flag,
        sys_flag,
        born_timestamp: header.born_timestamp,
        born_host: store_host_v4(),
        store_host: store_host_v4(),
        born_host_v6: None,
        store_host_v6: None,
        reconsume_times: header.reconsume_times,
        prepared_transaction_offset: 0,
        delay_time_level: 0,
        wait_store_msg_ok: true,
        bodies: items.iter().map(|it| it.body.clone()).collect(),
        item_flags: Some(items.iter().map(|it| it.flag).collect()),
        item_properties: Some(items.iter().map(|it| it.properties.clone()).collect()),
        properties: shared_props,
        store_timestamp: 0,
    };
    let result = ctx.message_store.put_messages(&mut batch);
    ctx.message_store.dispatch_commit_log();
    // Java: 批路径同样经 `handlePutMessageResultFuture`（575-620 行尾）——
    // commercial 填充与单条同分支，After 永不分发（批无 reply 形态）。
    if result.status != PutMessageStatus::Ok {
        let queue_offset = result.queue_offset;
        let wrote = result.wrote_bytes;
        apply_put_message_result(&mut response, &result, queue_id, "", queue_offset);
        fill_mqtrace_commercial(request, &response, Some(wrote), &mut mqtrace);
        return (response, mqtrace);
    }
    let msg_id = result.msg_id.clone();
    let queue_offset = result.queue_offset;
    let wrote = result.wrote_bytes;
    apply_put_message_result(&mut response, &result, queue_id, &msg_id, queue_offset);
    // Java: 批路径同经 handlePutMessageResult（handlePutMessageResultFuture
    // :348-356 → sendOK 块 :527-536 行）；`msg` 为 MessageExtBatch，topic 恒
    // 原样（无 delay/事务改写），SCHEDULE 守卫恒 false。send_ok 判定与
    // apply_put_message_result 内部一致（Ok/两 FLUSH/SLAVE_NOT_AVAILABLE）。
    if matches!(
        result.status,
        PutMessageStatus::Ok
            | PutMessageStatus::FlushDiskTimeout
            | PutMessageStatus::FlushSlaveTimeout
            | PutMessageStatus::SlaveNotAvailable
    ) {
        let (msg_num, wrote_bytes) = (result.msg_num as i64, wrote as i64);
        with_broker_stats_manager(|m| {
            m.inc_topic_put_nums_n(&header.topic, msg_num, 1);
            m.inc_topic_put_size(&header.topic, wrote_bytes);
            m.inc_broker_put_nums_n(msg_num);
        });
    }
    fill_mqtrace_commercial(request, &response, Some(wrote), &mut mqtrace);
    // B1c：新消息到达唤醒长轮询（PullRequestHoldService#notifyMessageArriving）。
    notify_message_arriving(ctx, &header.topic, queue_id);
    (response, mqtrace)
}

/// handlePutMessageResult 的 MESSAGE_ILLEGAL 通用 remark
/// （SendMessageProcessor.java:518、524、527、530、533 行原文）。
const PUT_MESSAGE_ILLEGAL_REMARK: &str = "the message is illegal, maybe msg body or properties length not matched. msg body length limit 128k, msg properties length limit 32k.";

/// PutMessageStatus → Java 状态名（sendBack 响应 remark 原样引用：
/// SendMessageProcessor.java:254-257 行 `result.getPutMessageStatus().name()`）。
fn put_message_status_name(status: &PutMessageStatus) -> &'static str {
    match status {
        PutMessageStatus::Ok => "PUT_OK",
        PutMessageStatus::FlushDiskTimeout => "FLUSH_DISK_TIMEOUT",
        PutMessageStatus::FlushSlaveTimeout => "FLUSH_SLAVE_TIMEOUT",
        PutMessageStatus::SlaveNotAvailable => "SLAVE_NOT_AVAILABLE",
        PutMessageStatus::ServiceNotAvailable => "SERVICE_NOT_AVAILABLE",
        PutMessageStatus::CreateMappedFileFailed => "CREATE_MAPEDFILE_FAILED",
        PutMessageStatus::MessageIllegal => "MESSAGE_ILLEGAL",
        PutMessageStatus::PropertiesSizeExceeded => "PROPERTIES_SIZE_EXCEEDED",
        PutMessageStatus::OsPageCacheBusy => "OS_PAGECACHE_BUSY",
        PutMessageStatus::UnknownError => "UNKNOWN_ERROR",
        // std-only 内部信号（Java 无此两项）：尺寸超限按 CommitLog.java:681-684 行
        // 归 MESSAGE_ILLEGAL；EndOfFile 按 handlePutMessageResult 默认分支归
        // SYSTEM_ERROR + "UNKNOWN_ERROR"。
        PutMessageStatus::MessageSizeExceeded => "MESSAGE_ILLEGAL",
        PutMessageStatus::EndOfFile => "UNKNOWN_ERROR",
    }
}

/// 对齐 handlePutMessageResult（SendMessageProcessor.java:464-573 行）全映射：
/// PUT_OK（:466-478，msgId/queueId/queueOffset/transactionId 回填）→
/// FLUSH_DISK_TIMEOUT（:485-490，sendOK）→ FLUSH_SLAVE_TIMEOUT（:491-496，
/// sendOK）→ SLAVE_NOT_AVAILABLE（:497-502，sendOK）→
/// CREATE_MAPEDFILE_FAILED（:503-512，SYSTEM_ERROR + "create mapped file failed,
/// server is busy or broken."）→ MESSAGE_ILLEGAL / PROPERTIES_SIZE_EXCEEDED
/// （:513-534，MESSAGE_ILLEGAL + 通用 remark）→ SERVICE_NOT_AVAILABLE
/// （:535-552，SERVICE_NOT_AVAILABLE + "service not available now, maybe disk
/// full, ... diskUtil ..."）→ OS_PAGECACHE_BUSY（:553-562，SYSTEM_ERROR +
/// "[PC_SYNCHRONIZED]broker busy, start flow control for a while"）→
/// UNKNOWN_ERROR（:563-572，SYSTEM_ERROR + "UNKNOWN_ERROR"）。
/// 响应头字段核对（含 `transactionId` 验证）：`SendMessageResponseHeader`
/// 声明 `transactionId`（`SendMessageResponseHeader.java:34`，getter/setter
/// 64-69 行），但 4.9.2 发送路径仅回填三字段（SendMessageProcessor.java:540-542
/// `setMsgId/setQueueId/setQueueOffset`；reply 路径 289-291 行同）；全仓唯一
/// `setTransactionId` 在 broker 侧是 `EndTransactionProcessor.java:206`
///（回查/结束事务，与发送响应无关）。故此处不写 `transactionId` 扩展字段，
/// 与 tag 行为一致（客户端 `MQClientAPIImpl.java:694` 读到 null 即 4.9.2 原貌）。
fn apply_put_message_result(
    response: &mut RemotingCommand,
    result: &PutMessageResult,
    queue_id: i32,
    msg_id: &str,
    queue_offset: i64,
) {
    let mut send_ok = false;
    match result.status {
        PutMessageStatus::Ok => {
            response.code = ResponseCode::Success as i32;
            send_ok = true;
        }
        PutMessageStatus::FlushDiskTimeout => {
            response.code = ResponseCode::FlushDiskTimeout as i32;
            send_ok = true;
        }
        PutMessageStatus::FlushSlaveTimeout => {
            response.code = ResponseCode::FlushSlaveTimeout as i32;
            send_ok = true;
        }
        PutMessageStatus::SlaveNotAvailable => {
            response.code = ResponseCode::SlaveNotAvailable as i32;
            send_ok = true;
        }
        PutMessageStatus::CreateMappedFileFailed => {
            response.code = ResponseCode::SystemError as i32;
            response.remark =
                Some("create mapped file failed, server is busy or broken.".to_string());
        }
        PutMessageStatus::MessageIllegal | PutMessageStatus::PropertiesSizeExceeded => {
            response.code = ResponseCode::MessageIllegal as i32;
            response.remark = Some(PUT_MESSAGE_ILLEGAL_REMARK.to_string());
        }
        PutMessageStatus::ServiceNotAvailable => {
            response.code = ResponseCode::ServiceNotAvailable as i32;
            // Java: `"service not available now, maybe disk full, " +
            // StoreUtil.getDiskPartition(...) + ", ... diskUtil ..."`（:542-551）。
            // 偏差：单机版无磁盘分区快照，此处固定占位并上报 deviations。
            response.remark = Some(
                "service not available now, maybe disk full, writeable, diskUtil: 0.0"
                    .to_string(),
            );
        }
        PutMessageStatus::OsPageCacheBusy => {
            response.code = ResponseCode::SystemError as i32;
            response.remark = Some(
                "[PC_SYNCHRONIZED]broker busy, start flow control for a while".to_string(),
            );
        }
        PutMessageStatus::MessageSizeExceeded => {
            response.code = ResponseCode::MessageIllegal as i32;
            response.remark = Some(PUT_MESSAGE_ILLEGAL_REMARK.to_string());
        }
        _ => {
            response.code = ResponseCode::SystemError as i32;
            response.remark = Some("UNKNOWN_ERROR".to_string());
        }
    }
    if send_ok {
        // Java: `response.setRemark(null)`（:578-585）+ 响应头回填。
        response.remark = None;
        response.set_ext_field("msgId", msg_id);
        response.set_ext_field("queueId", &queue_id.to_string());
        response.set_ext_field("queueOffset", &queue_offset.to_string());
    }
}

/// 测试隔离：文件内全局发送态复位（单测 `-- --test-threads=1` 下串行调用）。
#[cfg(test)]
fn reset_send_state_for_test() {
    topic_table().lock().unwrap().clear();
    subscription_table().lock().unwrap().clear();
    consumer_offset_table().lock().unwrap().clear();
    BROKER_PERMISSION.store(perm_name::PERM_READ | perm_name::PERM_WRITE, Ordering::Relaxed);
    AUTO_CREATE_TOPIC_ENABLE.store(true, Ordering::Relaxed);
    AUTO_CREATE_SUBSCRIPTION_GROUP.store(true, Ordering::Relaxed);
    START_ACCEPT_SEND_REQUEST_TIMESTAMP.store(0, Ordering::Relaxed);
    SEND_RANDOM_STATE.store(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    COMMERCIAL_BASE_COUNT.store(1, Ordering::Relaxed);
    TRACE_ON.store(true, Ordering::Relaxed);
    hooks::clear_hooks_for_test();
    *REPLY_PUSH_HOOK.lock().unwrap() = None;
    // 统计管理器整体换新（Java BrokerController 构造即建；测试间互不串数）。
    *BROKER_STATS_MANAGER.lock().unwrap() = Some(BrokerStatsManager::new(BROKER_CLUSTER_NAME));
    // 拉取守卫任务新增态（BrokerRole / slave 读开关 / slave 纠偏检查开关）。
    BROKER_ROLE.store(BrokerRole::AsyncMaster as i32, Ordering::Relaxed);
    SLAVE_READ_ENABLE.store(false, Ordering::Relaxed);
    OFFSET_CHECK_IN_SLAVE.store(false, Ordering::Relaxed);
    // B1c 新增态（过滤门控 / 长轮询开关与超时 / hold 表与 outbox / 订阅与过滤快照）。
    // 默认值翻正：Java BrokerConfig.java:149 = false（此前误标 true）。
    ENABLE_PROPERTY_FILTER.store(false, Ordering::Relaxed);
    FILTER_SUPPORT_RETRY.store(false, Ordering::Relaxed);
    LONG_POLLING_ENABLE.store(true, Ordering::Relaxed);
    SHORT_POLLING_TIME_MILLS.store(1000, Ordering::Relaxed);
    HOLD_TIMER_ENABLED.store(true, Ordering::Relaxed);
    pull_hold_table().lock().unwrap().clear();
    pull_hold_outbox().lock().unwrap().clear();
    consumer_subscription_table().lock().unwrap().clear();
    consumer_filter_table().lock().unwrap().clear();
}

#[cfg(test)]
fn set_broker_permission_for_test(perm: i32) {
    BROKER_PERMISSION.store(perm, Ordering::Relaxed);
}

#[cfg(test)]
fn set_auto_create_subscription_group_for_test(v: bool) {
    AUTO_CREATE_SUBSCRIPTION_GROUP.store(v, Ordering::Relaxed);
}

#[cfg(test)]
fn set_start_accept_ts_for_test(ts: i64) {
    START_ACCEPT_SEND_REQUEST_TIMESTAMP.store(ts, Ordering::Relaxed);
}

#[cfg(test)]
fn register_subscription_group_for_test(group: &str, retry_queue_nums: i32, retry_max_times: i32) {
    subscription_table().lock().unwrap().insert(
        group.to_string(),
        SubscriptionGroupConfigSnapshot {
            group_name: group.to_string(),
            retry_queue_nums,
            retry_max_times,
            consume_enable: true,
            which_broker_when_consume_slowly: 1,
            broker_id: mix_all::MASTER_ID,
            consume_broadcast_enable: true,
        },
    );
}

#[cfg(test)]
fn set_consume_enable_for_test(group: &str, v: bool) {
    let mut table = subscription_table().lock().unwrap();
    table
        .entry(group.to_string())
        .or_insert_with(|| SubscriptionGroupConfigSnapshot::new(group))
        .consume_enable = v;
}

#[cfg(test)]
fn set_broker_role_for_test(role: BrokerRole) {
    BROKER_ROLE.store(role as i32, Ordering::Relaxed);
}

#[cfg(test)]
fn set_slave_read_enable_for_test(v: bool) {
    SLAVE_READ_ENABLE.store(v, Ordering::Relaxed);
}

#[cfg(test)]
fn set_offset_check_in_slave_for_test(v: bool) {
    OFFSET_CHECK_IN_SLAVE.store(v, Ordering::Relaxed);
}

/// CHECK_CLIENT_CONFIG wire 测试跨文件用（client_manager.rs 侧拨开关）。
#[cfg(test)]
pub(crate) fn set_enable_property_filter_for_test(v: bool) {
    ENABLE_PROPERTY_FILTER.store(v, Ordering::Relaxed);
}

#[cfg(test)]
fn set_filter_support_retry_for_test(v: bool) {
    FILTER_SUPPORT_RETRY.store(v, Ordering::Relaxed);
}

#[cfg(test)]
fn set_long_polling_enable_for_test(v: bool) {
    LONG_POLLING_ENABLE.store(v, Ordering::Relaxed);
}

#[cfg(test)]
fn set_short_polling_for_test(v: i64) {
    SHORT_POLLING_TIME_MILLS.store(v, Ordering::Relaxed);
}

#[cfg(test)]
fn set_hold_timer_enabled_for_test(v: bool) {
    HOLD_TIMER_ENABLED.store(v, Ordering::Relaxed);
}

/// C6：commercial 配额乘子覆写（`BrokerConfig#commercialBaseCount` stand-in）。
#[cfg(test)]
fn set_commercial_base_count_for_test(v: i32) {
    COMMERCIAL_BASE_COUNT.store(v, Ordering::Relaxed);
}

/// B1c：注册服务端消费订阅快照（无订阅标志路径 174-220 行的
/// `ConsumerGroupInfo#findSubscriptionData` stand-in）。
#[cfg(test)]
fn register_consumer_subscription_for_test(
    group: &str,
    topic: &str,
    sub_string: &str,
    expression_type: &str,
    sub_version: i64,
) {
    consumer_subscription_table().lock().unwrap().insert(
        (group.to_string(), topic.to_string()),
        StoredConsumerSubscription {
            sub_string: sub_string.to_string(),
            expression_type: expression_type.to_string(),
            sub_version,
            message_model_broadcast: false,
        },
    );
}

/// B1c：注册服务端消费过滤快照（`ConsumerFilterManager#get` 的
/// `clientVersion` stand-in）。
#[cfg(test)]
fn register_consumer_filter_for_test(topic: &str, group: &str, client_version: i64) {
    consumer_filter_table()
        .lock()
        .unwrap()
        .insert((topic.to_string(), group.to_string()), client_version);
}

/// B1c：当前 hold 条目总数（跨 topic@queueId 汇总）。
#[cfg(test)]
fn hold_table_len_for_test() -> usize {
    pull_hold_table().lock().unwrap().values().map(|v| v.len()).sum()
}

/// B1c：取走唤醒响应暂存（`executeRequestWhenWakeup` 重查响应；单测可观测性）。
#[cfg(test)]
fn drain_hold_outbox_for_test() -> Vec<RemotingCommand> {
    std::mem::take(&mut *pull_hold_outbox().lock().unwrap())
}

/// 测试观察：拉取捎带提交写入的位点（无记录返回 `None`；
/// 对齐 `ConsumerOffsetManager#queryOffset` 无记录 `-1` 语义，此处用 Option 表达）。
#[cfg(test)]
fn query_committed_offset_for_test(group: &str, topic: &str, queue_id: i32) -> Option<i64> {
    consumer_offset_table()
        .lock()
        .unwrap()
        .get(&(group.to_string(), topic.to_string(), queue_id))
        .copied()
}

#[cfg(test)]
fn register_topic_for_test(config: TopicConfig) {
    topic_table()
        .lock()
        .unwrap()
        .insert(config.topic_name.clone(), config);
}

// ---------------------------------------------------------------------------
// PullMessageProcessor —— 对齐 org.apache.rocketmq.broker.processor.PullMessageProcessor
// ---------------------------------------------------------------------------

/// 对齐 TopicConfigManager.java:46 行 `SCHEDULE_TOPIC_QUEUE_NUM = 18`
///（构造预置 SCHEDULE_TOPIC_XXXX 18 读/写队列，:124-131 行）。
const SCHEDULE_TOPIC_QUEUE_NUMS: i32 = 18;

/// broker 启动预置系统 topic（TopicConfigManager.java:55-150 行构造器）中与拉取
/// 相关的两项：`RMQ_SYS_OFFSET_MOVED_EVENT` 1/1（:116-123 行）、
/// `SCHEDULE_TOPIC_XXXX` 18/18（:124-131 行），默认读写权限。
/// 拉取守卫按 `selectTopicConfig` 只查表（:152-154 行），此处补齐 Java
/// 构造器预置，保证生产路径与 Java 同样“表里有”。
/// 偏差：其余预置（SELF_TEST/BENCHMARK/cluster/broker/trace/reply）与拉取无关，
/// 本文件不建（表里没有 → 拉取同样 TOPIC_NOT_EXIST，与 Java 一致，无行为差）。
fn ensure_pull_system_topics() {
    let mut table = topic_table().lock().unwrap();
    table
        .entry(topic_validator::RMQ_SYS_OFFSET_MOVED_EVENT.to_string())
        .or_insert(TopicConfig {
            topic_name: topic_validator::RMQ_SYS_OFFSET_MOVED_EVENT.to_string(),
            read_queue_nums: 1,
            write_queue_nums: 1,
            perm: perm_name::PERM_READ | perm_name::PERM_WRITE,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: false,
        });
    table
        .entry(topic_validator::RMQ_SYS_SCHEDULE_TOPIC.to_string())
        .or_insert(TopicConfig {
            topic_name: topic_validator::RMQ_SYS_SCHEDULE_TOPIC.to_string(),
            read_queue_nums: SCHEDULE_TOPIC_QUEUE_NUMS,
            write_queue_nums: SCHEDULE_TOPIC_QUEUE_NUMS,
            perm: perm_name::PERM_READ | perm_name::PERM_WRITE,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: false,
        });
}

/// channel 远端地址的日志占位 —— Java 各 warn/info 用
/// `RemotingHelper.parseChannelRemoteAddr(channel)` / `channel.remoteAddress()`；
/// std-only 无 channel，取请求 ext `clientHost`，缺省 `"unknown"`（见 deviations）。
fn pull_remote_addr_for_log(request: &RemotingCommand) -> &str {
    request.get_ext_field("clientHost").unwrap_or("unknown")
}

/// `GetMessageResult#getStatus().name()` —— Java 243 行
/// `response.setRemark(getMessageResult.getStatus().name())` 原文。
fn get_message_status_name(status: GetMessageStatus) -> &'static str {
    match status {
        GetMessageStatus::Found => "FOUND",
        GetMessageStatus::NoMatchedMessage => "NO_MATCHED_MESSAGE",
        GetMessageStatus::NoMessageInQueue => "NO_MESSAGE_IN_QUEUE",
        GetMessageStatus::OffsetOverflowBadly => "OFFSET_OVERFLOW_BADLY",
        GetMessageStatus::OffsetOverflowOne => "OFFSET_OVERFLOW_ONE",
        GetMessageStatus::OffsetTooSmall => "OFFSET_TOO_SMALL",
        GetMessageStatus::OffsetFoundNull => "OFFSET_FOUND_NULL",
        GetMessageStatus::NoMatchedLogicQueue => "NO_MATCHED_LOGIC_QUEUE",
        GetMessageStatus::MessageWasRemoving => "MESSAGE_WAS_REMOVING",
    }
}

/// 对齐 `OffsetMovedEvent.java`
/// （`consumerGroup / messageQueue{topic,brokerName,queueId} / offsetRequest /
/// offsetNew`；`encode()` = fastjson 序列化）。
/// 偏差：本机按同名字段手写 JSON（键顺序固定，字符串做 `"` `\` 转义）；
/// 与 Java fastjson 输出逐字节一致性未经逐字节校验，见上报 deviations。
struct OffsetMovedEvent {
    consumer_group: String,
    topic: String,
    broker_name: String,
    queue_id: i32,
    offset_request: i64,
    offset_new: i64,
}

fn escape_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

impl OffsetMovedEvent {
    fn encode(&self) -> Vec<u8> {
        format!(
            "{{\"consumerGroup\":\"{}\",\"messageQueue\":{{\"brokerName\":\"{}\",\"queueId\":{},\"topic\":\"{}\"}},\"offsetNew\":{},\"offsetRequest\":{}}}",
            escape_json_string(&self.consumer_group),
            escape_json_string(&self.broker_name),
            self.queue_id,
            escape_json_string(&self.topic),
            self.offset_new,
            self.offset_request,
        )
        .into_bytes()
    }
}

/// 对齐 `generateOffsetMovedEvent`（PullMessageProcessor.java:524-548 行）：
/// 组装 `RMQ_SYS_OFFSET_MOVED_EVENT` 消息（tags/keys = 消费组，body = event
/// 编码，queueId/sysFlag/reconsumeTimes = 0，born/storeHost = broker 地址，
/// tagsCode 按 SINGLE_TAG 换算）后 `putMessage`。
/// 偏差：bornHost 取 send 路径同款 `store_host_v4()` 回环占位（Java 用
/// `RemotingUtil.string2SocketAddress(getBrokerAddr())`）；落盘后同步
/// `dispatch_commit_log`（Java 靠 Reput 异步，std-only 同步 stand-in）。
fn generate_offset_moved_event(ctx: &BrokerRequestContext, event: &OffsetMovedEvent) {
    let mut ext = MessageExt::new(
        topic_validator::RMQ_SYS_OFFSET_MOVED_EVENT,
        event.encode(),
        store_host_v4(),
    );
    ext.queue_id = 0;
    ext.sys_flag = 0;
    ext.born_timestamp = crate::common::message::now_millis();
    ext.born_host = store_host_v4();
    ext.store_host = store_host_v4();
    ext.reconsume_times = 0;
    ext.message.properties.insert(
        message_const::PROPERTY_TAGS.to_string(),
        event.consumer_group.clone(),
    );
    ext.message.properties.insert(
        message_const::PROPERTY_KEYS.to_string(),
        event.consumer_group.clone(),
    );
    let mut inner = MessageExtBrokerInner::from_ext(ext);
    inner.bytes_props =
        crate::common::message::encode_properties(&inner.message_ext.message.properties);
    inner.tags_code =
        crate::common::message::tags_string_to_tags_code(&event.consumer_group);
    let _ = ctx.message_store.put_message(&mut inner);
    ctx.message_store.dispatch_commit_log();
}

/// 拉取捎带提交 —— 对齐 PullMessageProcessor.java:464-471 行
/// `ConsumerOffsetManager#commitOffset(parseChannelRemoteAddr, group, topic,
/// queueId, commitOffset)`。clientHost 取日志同款占位。
fn commit_pull_offset(group: &str, topic: &str, queue_id: i32, offset: i64) {
    consumer_offset_table().lock().unwrap().insert(
        (group.to_string(), topic.to_string(), queue_id),
        offset,
    );
}

/// 对齐 `PullMessageProcessor#processRequest`（PullMessageProcessor.java:92-473 行）。
///
/// 本任务（B1c）范围：前置守卫 103-150 行 → 订阅解析与过滤链 152-241 行 →
/// 位点映射 248-327 行 → 长轮询挂起 409-425 行（`suspendPullRequest` 入表 +
/// 新消息到达 `executeRequestWhenWakeup` 唤醒重查 + 定时线程）→ OffsetMoved
/// 纠偏事件 429-456 行 → 捎带提交 464-471 行。
/// 范围外（后续任务，不在此实现，见 deviations）：
/// 消费统计钩子 329-407 行（`ConsumeMessageHook`/`BrokerStatsManager`），
/// ConsumeQueueExt 位图索引初筛（`ConsumerFilterManager` 全功能 CalcBitMapList，
/// 本机 store 侧恒全过、broker 拉取处按编译产物二次求值补齐语义），
/// 页缓存零拷贝（`ManyMessageTransfer`，本机恒堆内编码）。
///
/// 同步直调入口（`brokerAllowSuspend = true`；对齐 Java 82-85 行
/// `processRequest(channel, request)` 透传 true）。
/// 对齐 Java 409-425 行：挂起时 Java 返回 null（不断开、不回包）；std-only 同步直调
/// 无 channel 可挂，挂起后仍即时返回本次 `PULL_NOT_FOUND`，同时登记 hold 条目供
/// 新消息到达/超时唤醒重查（偏差，见 deviations；真机 net 层应在挂起时不断开连接、不回包）。
pub fn pull_message_processor(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    register_hold_store(ctx);
    pull_message_processor_with_suspend(ctx, request, true)
}

/// 对齐 `PullMessageProcessor#processRequest(channel, request, brokerAllowSuspend)`
///（PullMessageProcessor.java:92-473 行）；`executeRequestWhenWakeup`
///（550-585 行）经此以 `brokerAllowSuspend = false` 单次重查、不再挂起。
fn pull_message_processor_with_suspend(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
    broker_allow_suspend: bool,
) -> RemotingCommand {
    // Java 60-79 行 TopicConfigManager 构造预置（本机无 BrokerController 构造
    // 器，拉取入口幂等补齐；只 `or_insert`，不覆盖已有配置）。
    ensure_pull_system_topics();

    // Java: PullMessageRequestHeader（`decodeCommandCustomHeader`；缺字段抛
    // RemotingCommandException → SYSTEM_ERROR。本机沿用 B1a 的缺省值宽容解析，
    // 见 deviations）。
    let consumer_group = request.get_ext_field("consumerGroup").unwrap_or("");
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
    let sys_flag: i32 = request
        .get_ext_field("sysFlag")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let commit_offset: i64 = request
        .get_ext_field("commitOffset")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    // 对齐 PullMessageProcessor.java:123-127 行：三位 sysFlag 全解析。
    let has_suspend_flag = pull_sys_flag::has_suspend_flag(sys_flag);
    let has_commit_offset_flag = pull_sys_flag::has_commit_offset_flag(sys_flag);
    let has_subscription_flag = pull_sys_flag::has_subscription_flag(sys_flag);
    let suspend_timeout_millis: i64 = request
        .get_ext_field("suspendTimeoutMillis")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    // Java 103-107 行：broker 读权限守卫。
    if !perm_name::is_readable(BROKER_PERMISSION.load(Ordering::Relaxed)) {
        let mut resp = RemotingCommand::create_response(ResponseCode::NoPermission, request.opaque);
        resp.remark = Some(format!(
            "the broker[{}] pulling message is forbidden",
            broker_name()
        ));
        return resp;
    }

    // Java 109-115 行：订阅组存在性（find 语义见 SubscriptionGroupManager
    // 120-136 行：自动创建开或系统组则新建；本文件内存组表最小实现）。
    let subscription = find_or_create_subscription_group(consumer_group);
    let Some(subscription) = subscription else {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SubscriptionGroupNotExist, request.opaque);
        resp.remark = Some(format!(
            "subscription group [{}] does not exist, {}",
            consumer_group,
            faq_suggest_todo(SUBSCRIPTION_GROUP_NOT_EXIST_URL)
        ));
        return resp;
    };

    // Java 117-121 行：订阅组消费开关。
    if !subscription.consume_enable {
        let mut resp = RemotingCommand::create_response(ResponseCode::NoPermission, request.opaque);
        resp.remark = Some(format!(
            "subscription group no permission, {}",
            consumer_group
        ));
        return resp;
    }

    // Java 129-135 行：topic 存在性（`selectTopicConfig` 只查表，不创建；
    // 与发送侧 msgCheck 的自动创建不同）。
    let topic_config = topic_table().lock().unwrap().get(topic).cloned();
    let Some(topic_config) = topic_config else {
        eprintln!(
            "the topic {} not exist, consumer: {}",
            topic,
            pull_remote_addr_for_log(request)
        );
        let mut resp = RemotingCommand::create_response(ResponseCode::TopicNotExist, request.opaque);
        resp.remark = Some(format!(
            "topic[{}] not exist, apply first please! {}",
            topic,
            faq_suggest_todo(APPLY_TOPIC_URL)
        ));
        return resp;
    };

    // Java 137-140 行：topic 读权限。
    if !perm_name::is_readable(topic_config.perm) {
        let mut resp = RemotingCommand::create_response(ResponseCode::NoPermission, request.opaque);
        resp.remark = Some(format!(
            "the topic[{}] pulling message is forbidden",
            topic
        ));
        return resp;
    }

    // Java 143-150 行：queueId 越界（`readQueueNums` 为界）。
    if queue_id < 0 || queue_id >= topic_config.read_queue_nums {
        let error_info = format!(
            "queueId[{}] is illegal, topic:[{}] topicConfig.readQueueNums:[{}] consumer:[{}]",
            queue_id,
            topic,
            topic_config.read_queue_nums,
            pull_remote_addr_for_log(request)
        );
        eprintln!("{}", error_info);
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some(error_info);
        return resp;
    }

    // Java 152-241 行：订阅解析 + 过滤器装配（B1c；见 `resolve_pull_subscription`）。
    let resolved = match resolve_pull_subscription(request, consumer_group, topic, has_subscription_flag) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    // Java 223-228 行：SQL92 门控（`enablePropertyFilter`）。
    if !is_tag_type(Some(resolved.filter.expression_type.as_str()))
        && !ENABLE_PROPERTY_FILTER.load(Ordering::Relaxed)
    {
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some(format!(
            "The broker does not support consumer to filter message by {}",
            resolved.filter.expression_type
        ));
        return resp;
    }
    // Java 239-241 行：getMessage（group + messageFilter）。
    // Java 230-237 行：`ExpressionMessageFilter#isMatchedByCommitLog`
    // 二次过滤（`filter.rs#evaluate`，`SelectorParser` 三值语义；
    // store 侧 SQL92 位图初筛占位全过，此处按编译产物对消息属性求值；
    // `%RETRY%` 且 `!filterSupportRetry` 时直通，见 `RetryMessageFilter`）。
    let Some(mut result) = ctx.message_store.get_message_with_filter(
        consumer_group,
        topic,
        queue_id,
        queue_offset,
        max_msg_nums,
        Some(&resolved.filter),
    ) else {
        // Java: PullMessageProcessor.java:459-471 —— `getMessage` null 时
        // 459-462 行先置 SYSTEM_ERROR + remark，464-471 行捎带提交照常
        // fall-through（`storeOffsetEnable` 与成功路径同条件），再返回。
        let mut store_offset_enable = broker_allow_suspend;
        store_offset_enable = store_offset_enable && has_commit_offset_flag;
        store_offset_enable = store_offset_enable && broker_role() != BrokerRole::Slave;
        if store_offset_enable {
            commit_pull_offset(consumer_group, topic, queue_id, commit_offset);
        }
        // Java: PullMessageProcessor#getMessage null（shutdown/不可读）→
        // SYSTEM_ERROR + remark（PullMessageProcessor.java:461
        // `response.setRemark("store getMessage return null")` 原文）。
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("store getMessage return null".to_string());
        return resp;
    };
    if let Some(compiled) = resolved.compiled.as_ref() {
        let retry = sql_filter::RetryMessageFilter::new(
            compiled.clone(),
            FILTER_SUPPORT_RETRY.load(Ordering::Relaxed),
        );
        let mut kept = Vec::new();
        for m in result.msg_found_list.drain(..) {
            // Java 求值期异常视为不匹配（此处 `Err` 同 `Ok(false)` 跳过）。
            if retry.is_matched(topic, &m.message.properties).unwrap_or(false) {
                kept.push(m);
            }
        }
        if kept.is_empty() && result.status == GetMessageStatus::Found {
            result.status = GetMessageStatus::NoMatchedMessage;
        }
        result.msg_found_list = kept;
    }

    // Java 242-252 行：remark 取状态名 + 响应头回填 + suggest 初值。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.remark = Some(get_message_status_name(result.status).to_string());
    resp.set_ext_field("nextBeginOffset", &result.next_begin_offset.to_string());
    resp.set_ext_field("minOffset", &result.min_offset.to_string());
    resp.set_ext_field("maxOffset", &result.max_offset.to_string());
    // `msgCount` 非 Java 响应头字段（B1a 为单测可观测性附加，线外字段，保留兼容）。
    resp.set_ext_field("msgCount", &result.msg_found_list.len().to_string());
    let mut suggest_which_broker_id = if result.suggest_pulling_from_slave {
        subscription.which_broker_when_consume_slowly
    } else {
        mix_all::MASTER_ID
    };

    // Java 254-264 行：slave 且未开 slave 读 → 重试 + 指回 master。
    let role = broker_role();
    let slave_read_enable = SLAVE_READ_ENABLE.load(Ordering::Relaxed);
    if role == BrokerRole::Slave && !slave_read_enable {
        resp.code = ResponseCode::PullRetryImmediately as i32;
        suggest_which_broker_id = mix_all::MASTER_ID;
    }

    // Java 266-277 行：slave 读开关决定 suggest 最终值。
    if slave_read_enable {
        // 消费太慢则重定向到慢消费指定机，否则回订阅组归属机。
        if result.suggest_pulling_from_slave {
            suggest_which_broker_id = subscription.which_broker_when_consume_slowly;
        } else {
            suggest_which_broker_id = subscription.broker_id;
        }
    } else {
        suggest_which_broker_id = mix_all::MASTER_ID;
    }

    // Java 279-327 行：位点响应码映射。
    match result.status {
        GetMessageStatus::Found => {
            resp.code = ResponseCode::Success as i32;
        }
        GetMessageStatus::MessageWasRemoving => {
            resp.code = ResponseCode::PullRetryImmediately as i32;
        }
        GetMessageStatus::NoMatchedLogicQueue | GetMessageStatus::NoMessageInQueue => {
            if queue_offset != 0 {
                resp.code = ResponseCode::PullOffsetMoved as i32;
                eprintln!(
                    "the broker store no queue data, fix the request offset {} to {}, Topic: {} QueueId: {} Consumer Group: {}",
                    queue_offset,
                    result.next_begin_offset,
                    topic,
                    queue_id,
                    consumer_group
                );
            } else {
                resp.code = ResponseCode::PullNotFound as i32;
            }
        }
        GetMessageStatus::NoMatchedMessage => {
            resp.code = ResponseCode::PullRetryImmediately as i32;
        }
        GetMessageStatus::OffsetFoundNull => {
            resp.code = ResponseCode::PullNotFound as i32;
        }
        GetMessageStatus::OffsetOverflowBadly => {
            resp.code = ResponseCode::PullOffsetMoved as i32;
            eprintln!(
                "the request offset: {} over flow badly, broker max offset: {}, consumer: {}",
                queue_offset,
                result.max_offset,
                pull_remote_addr_for_log(request)
            );
        }
        GetMessageStatus::OffsetOverflowOne => {
            resp.code = ResponseCode::PullNotFound as i32;
        }
        GetMessageStatus::OffsetTooSmall => {
            resp.code = ResponseCode::PullOffsetMoved as i32;
            eprintln!(
                "the request offset too small. group={}, topic={}, requestOffset={}, brokerMinOffset={}, clientIp={}",
                consumer_group,
                topic,
                queue_offset,
                result.min_offset,
                pull_remote_addr_for_log(request)
            );
        }
    }

    // Java 329-368 行：拉取 consume-hook（方法虽名 Before，实位于 getMessage
    // 之后、code 映射之后：`hasConsumeMessageHook` → 按响应码填 commercial
    //（335-361 行：SUCCESS→RCV_SUCCESS，NOT_FOUND 非挂起重查→RCV_EPOLLS，
    // RETRY_IMMEDIATELY/OFFSET_MOVED→RCV_EPOLLS）→ 分发 Before）。
    if hooks::has_consume_message_hooks() {
        if let Some(mut pull_context) = hooks::build_pull_consume_context(
            consumer_group,
            topic,
            queue_id,
            request.get_ext_field(hooks::COMMERCIAL_OWNER),
            resp.code,
            result.buffer_total_size,
            COMMERCIAL_BASE_COUNT.load(Ordering::Relaxed),
            broker_allow_suspend,
        ) {
            hooks::execute_consume_message_hook_before(&mut pull_context);
        }
    }

    // Java 429-456 行：OffsetMoved 纠偏事件。
    if resp.code == ResponseCode::PullOffsetMoved as i32 {
        if role != BrokerRole::Slave
            || OFFSET_CHECK_IN_SLAVE.load(Ordering::Relaxed)
        {
            let event = OffsetMovedEvent {
                consumer_group: consumer_group.to_string(),
                topic: topic.to_string(),
                broker_name: broker_name().to_string(),
                queue_id,
                offset_request: queue_offset,
                offset_new: result.next_begin_offset,
            };
            generate_offset_moved_event(ctx, &event);
            eprintln!(
                "PULL_OFFSET_MOVED:correction offset. topic={}, groupId={}, requestOffset={}, newOffset={}, suggestBrokerId={}",
                topic,
                consumer_group,
                event.offset_request,
                event.offset_new,
                suggest_which_broker_id
            );
        } else {
            suggest_which_broker_id = subscription.broker_id;
            resp.code = ResponseCode::PullRetryImmediately as i32;
            eprintln!(
                "PULL_OFFSET_MOVED:none correction. topic={}, groupId={}, requestOffset={}, suggestBrokerId={}",
                topic, consumer_group, queue_offset, suggest_which_broker_id
            );
        }
    }
    resp.set_ext_field(
        "suggestWhichBrokerId",
        &suggest_which_broker_id.to_string(),
    );

    // Java 371-407 行：SUCCESS + 堆内传输时 response 体为编码后消息；
    // 页缓存零拷贝（FileRegion）std-only 无实现，恒走堆内编码。
    // Java 373-385 行：SUCCESS 统计（三 inc 无空列表守卫，FOUND 即计数）；
    // 堆内传输 beginTimeMills → readGetMessageResult（fall-behind 在其内记录）
    // → incGroupGetLatency（Java `(int)` 截断语义）。
    if resp.code == ResponseCode::Success as i32 {
        let store_timestamp = result
            .msg_found_list
            .last()
            .map(|e| e.store_timestamp)
            .unwrap_or(0);
        with_broker_stats_manager(|m| {
            m.inc_group_get_nums(consumer_group, topic, result.msg_found_list.len() as i64);
            m.inc_group_get_size(consumer_group, topic, result.buffer_total_size as i64);
            m.inc_broker_get_nums(result.msg_found_list.len() as i64);
        });
        // Java: 堆内传输分支内 `beginTimeMills = now()`（体编码前）。
        let begin_time_millis = crate::common::message::now_millis();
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
        // Java readGetMessageResult（:492-520 行）：storeTimestamp 逐 buffer 覆盖
        //（最后一条为准；空列表保持 0）→ recordDiskFallBehindTime 在函数内、
        // 返回前记录（:517 行）。
        with_broker_stats_manager(|m| {
            m.record_disk_fall_behind_time(
                consumer_group,
                topic,
                queue_id,
                crate::common::message::now_millis() - store_timestamp,
            );
            // Java: `(int)(now() - beginTimeMills)` → i32 截断后回 i64。
            m.inc_group_get_latency(
                consumer_group,
                topic,
                queue_id,
                ((crate::common::message::now_millis() - begin_time_millis) as i32) as i64,
            );
        });
    }

    // Java 409-425 行：长轮询挂起（`brokerAllowSuspend && hasSuspendFlag` 且
    // `PULL_NOT_FOUND` 时 `suspendPullRequest`；411-415 行长/短轮询超时分支）。
    // 偏差：同步直调无 channel，挂起后仍即时返回本次 PULL_NOT_FOUND，同时登记
    // hold 条目供新消息到达/超时唤醒重查（见 deviations）。
    if resp.code == ResponseCode::PullNotFound as i32 && broker_allow_suspend && has_suspend_flag
    {
        let polling_timeout_millis = if LONG_POLLING_ENABLE.load(Ordering::Relaxed) {
            suspend_timeout_millis
        } else {
            SHORT_POLLING_TIME_MILLS.load(Ordering::Relaxed)
        };
        suspend_pull_request(topic, queue_id, request, polling_timeout_millis);
    }

    // Java 464-471 行：捎带提交（`brokerAllowSuspend` 长轮询唤醒路径传 false，
    // 故唤醒重查不重复提交；且须有提交位标志、且非 slave）。
    let mut store_offset_enable = broker_allow_suspend;
    store_offset_enable = store_offset_enable && has_commit_offset_flag;
    store_offset_enable = store_offset_enable && role != BrokerRole::Slave;
    if store_offset_enable {
        commit_pull_offset(consumer_group, topic, queue_id, commit_offset);
    }
    resp
}

// ---------------------------------------------------------------------------
// PullRequestHoldService —— 对齐
// org.apache.rocketmq.broker.longpolling.PullRequestHoldService
// ---------------------------------------------------------------------------

/// hold 条目 —— 对齐 `PullRequest`（request/channel/pollingTimeMillis/
/// suspendTimestamp/offset/subscriptionData/messageFilter；std-only 无 channel，
/// 订阅与过滤器由请求 ext 在唤醒重查时重建，不另存）。
#[derive(Debug, Clone)]
struct HeldPullRequest {
    request: RemotingCommand,
    expire_at_millis: i64,
}

/// 对齐 `PullRequestHoldService#pullRequestTable`（key 形如 `topic@queueId`）。
fn pull_hold_table() -> &'static Mutex<HashMap<String, Vec<HeldPullRequest>>> {
    static TABLE: OnceLock<Mutex<HashMap<String, Vec<HeldPullRequest>>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 唤醒响应暂存 —— std-only 无 channel 可写回，`executeRequestWhenWakeup` 的
/// 重查响应暂存于此（真机 net 层应直写 channel，见 deviations）。
fn pull_hold_outbox() -> &'static Mutex<Vec<RemotingCommand>> {
    static OUTBOX: OnceLock<Mutex<Vec<RemotingCommand>>> = OnceLock::new();
    OUTBOX.get_or_init(|| Mutex::new(Vec::new()))
}

/// 定时线程用的 store 注册槽（`ServiceThread#run` 单步重查需要 store）。
fn hold_store_slot() -> &'static Mutex<Option<Arc<DefaultMessageStore>>> {
    static SLOT: OnceLock<Mutex<Option<Arc<DefaultMessageStore>>>> = OnceLock::new();
    SLOT.get_or_init(|| Mutex::new(None))
}

/// 拉取入口登记 store（供长轮询定时线程超时重查用）。
fn register_hold_store(ctx: &BrokerRequestContext) {
    *hold_store_slot().lock().unwrap() = Some(ctx.message_store.clone());
}

fn pull_hold_key(topic: &str, queue_id: i32) -> String {
    format!("{}@{}", topic, queue_id)
}

/// 对齐 `suspendPullRequest`（PullMessageProcessor.java:420-422 行经由
/// `PullRequestHoldService#suspendPullRequest` 入表；本机同时拉起定时线程）。
fn suspend_pull_request(
    topic: &str,
    queue_id: i32,
    request: &RemotingCommand,
    timeout_millis: i64,
) {
    ensure_pull_hold_timer();
    let expire = crate::common::message::now_millis().saturating_add(timeout_millis.max(0));
    pull_hold_table()
        .lock()
        .unwrap()
        .entry(pull_hold_key(topic, queue_id))
        .or_default()
        .push(HeldPullRequest {
            request: request.clone(),
            expire_at_millis: expire,
        });
}

/// 对齐 `PullRequestHoldService#notifyMessageArriving`：新消息到达时唤醒重查
///（PullMessageProcessor.java:550-585 行 `executeRequestWhenWakeup`，
/// `brokerAllowSuspend = false` 单次重查，不再挂起）。
/// 偏差：Java 按 tagsCode 位图预匹配再唤醒；本机全量重查（过滤在重查内生效）。
pub fn notify_message_arriving(
    ctx: &BrokerRequestContext,
    topic: &str,
    queue_id: i32,
) -> Vec<RemotingCommand> {
    let held: Vec<HeldPullRequest> = pull_hold_table()
        .lock()
        .unwrap()
        .remove(&pull_hold_key(topic, queue_id))
        .unwrap_or_default();
    wake_held_requests(ctx, held)
}

/// 定时线程单步 —— 对齐 `PullRequestHoldService#run` 轮询 `checkHoldRequest`
///（超时条目唤醒重查；线程见 `ensure_pull_hold_timer`）。
pub fn check_hold_timeout(ctx: &BrokerRequestContext) -> Vec<RemotingCommand> {
    let now = crate::common::message::now_millis();
    let expired: Vec<HeldPullRequest> = {
        let mut table = pull_hold_table().lock().unwrap();
        let mut out = Vec::new();
        for list in table.values_mut() {
            let mut i = 0;
            while i < list.len() {
                if list[i].expire_at_millis <= now {
                    out.push(list.remove(i));
                } else {
                    i += 1;
                }
            }
        }
        table.retain(|_, v| !v.is_empty());
        out
    };
    wake_held_requests(ctx, expired)
}

fn wake_held_requests(
    ctx: &BrokerRequestContext,
    held: Vec<HeldPullRequest>,
) -> Vec<RemotingCommand> {
    let mut responses = Vec::new();
    for h in held {
        // 对齐 `executeRequestWhenWakeup`（550-585 行）：`processRequest` 重查 +
        // 写回 channel；std-only 无 channel，重查响应进 outbox。
        let resp = pull_message_processor_with_suspend(ctx, &h.request, false);
        responses.push(resp);
    }
    if !responses.is_empty() {
        pull_hold_outbox()
            .lock()
            .unwrap()
            .extend(responses.iter().cloned());
    }
    responses
}

/// 定时线程 —— 对齐 `PullRequestHoldService`（`ServiceThread`，
/// `getServiceName = "PullRequestHoldService"`；1s 步长轮询超时）。
/// 偏差：唤醒响应进 outbox（无 channel），见 `pull_hold_outbox`。
fn ensure_pull_hold_timer() {
    static STARTED: OnceLock<()> = OnceLock::new();
    STARTED.get_or_init(|| {
        let _ = std::thread::Builder::new()
            .name("PullRequestHoldService".to_string())
            .spawn(|| loop {
                std::thread::sleep(std::time::Duration::from_millis(1000));
                if !HOLD_TIMER_ENABLED.load(Ordering::Relaxed) {
                    continue;
                }
                let store = hold_store_slot().lock().unwrap().clone();
                if let Some(store) = store {
                    let ctx = BrokerRequestContext {
                        message_store: store,
                        reject_transaction_message: false,
                    };
                    let _ = check_hold_timeout(&ctx);
                }
            });
    });
}

// ---------------------------------------------------------------------------
// QueryMessageProcessor —— 对齐
// org.apache.rocketmq.broker.processor.QueryMessageProcessor
// ---------------------------------------------------------------------------

// 中文注释：线键与默认值正源均在 `crate::broker::query_processor`
//（`UNIQUE_MSG_QUERY_FLAG = "_UNIQUE_KEY_QUERY"`，`org.apache.rocketmq.common.MixAll`
// MixAll.java:80；`DEFAULT_QUERY_MAX_NUM = 32`，`MessageStoreConfig#getDefaultQueryMaxNum`；
// 本桩不再自立本地常量，调用处直引正源，避免把常量名 `"UNIQUE_MSG_QUERY_FLAG"` 误作线键值）。

/// 对齐 `QueryMessageProcessor#processRequest`（52-64 行）：
/// 12 → queryMessage；33 → viewMessageById；其它 → REQUEST_CODE_NOT_SUPPORTED
///（Java 返回 null；同步直调映射，见 deviations）。
pub fn query_message_processor(
    ctx: &BrokerRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    if request.code == RequestCode::QueryMessage as i32 {
        return query_message(ctx, request);
    }
    if request.code == RequestCode::ViewMessageById as i32 {
        return view_message_by_id(ctx, request);
    }
    RemotingCommand::create_response(ResponseCode::RequestCodeNotSupported, request.opaque)
}

/// Java: `QueryMessageProcessor#rejectRequest()` 恒 false（67-69 行）。
pub fn query_reject_request() -> bool {
    false
}

/// 对齐 queryMessage（71-125 行）：uniq 改写 maxNum（83-86 行）→
/// `queryMessage`（88-91 行）→ 响应头回填（94-95 行）→ 命中 SUCCESS / 落空
/// QUERY_NOT_FOUND（122-124 行）。
/// 偏差：本机无 IndexFile（Round2），按 key 查询恒落空回 QUERY_NOT_FOUND；
/// `indexLastUpdatePhyoffset/Timestamp` 回填 0（Java 取 IndexService 最大值）。
fn query_message(ctx: &BrokerRequestContext, request: &RemotingCommand) -> RemotingCommand {
    let _ = ctx;
    let mut response = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    let mut max_num: i32 = request
        .get_ext_field("maxNum")
        .and_then(|s| s.parse().ok())
        .unwrap_or(crate::broker::query_processor::DEFAULT_QUERY_MAX_NUM);
    // 中文注释：uniq 判定复用正源单源 `crate::broker::query_processor::is_unique_key_query`
    //（`org.apache.rocketmq.broker.processor.QueryMessageProcessor#queryMessage` Java 83-86 行
    // `"true".equals(ext.get("_UNIQUE_KEY_QUERY"))` 大小写敏感；线键为 `MixAll#UNIQUE_MSG_QUERY_FLAG`
    // `org.apache.rocketmq.common.MixAll` MixAll.java:80 值 `"_UNIQUE_KEY_QUERY"`；
    // 值语义 `store::index_file::is_unique_key_query_flag`；本桩不再用 `eq_ignore_ascii_case`，
    // `True`/`TRUE` 须被拒，见 `query_message_no_index_not_found`）。
    let is_unique = crate::broker::query_processor::is_unique_key_query(request);
    if is_unique {
        // 中文注释：Java 83-86 行 uniq 分支 `if (isUniqueKey) maxNum = defaultQueryMaxNum;` 落实改写
        //（本仓正源 `broker::query_processor` `decode_query_request` + `handle_query_message` 同语义；
        // Round2 本桩无 IndexFile 恒落空回 QUERY_NOT_FOUND，有效值经下述 cfg(test) 钩观测，
        // 待索引接入后直传 `queryMessage`）。
        max_num = crate::broker::query_processor::DEFAULT_QUERY_MAX_NUM;
    }
    // 中文注释：生产 wire 与 Java 一致（`QueryMessageResponseHeader` 仅回填两个 0 字段，不新增线上 ext）；
    // `effectiveMaxNum` 仅 cfg(test) 下设置，供单测断言改写是否落实。
    #[cfg(not(test))]
    let _ = max_num;
    #[cfg(test)]
    response.set_ext_field("effectiveMaxNum", &max_num.to_string());
    // Java 94-95 行：响应头回填（无索引恒 0，见 deviations）。
    response.set_ext_field("indexLastUpdatePhyoffset", "0");
    response.set_ext_field("indexLastUpdateTimestamp", "0");
    // Java 122-124 行：无 IndexFile 恒落空。
    response.code = ResponseCode::QueryNotFound as i32;
    response.remark = Some("can not find message, maybe time range not correct".to_string());
    response
}

/// 对齐 viewMessageById（127-166 行）：按 CommitLog 物理 offset 取单条；
/// 命中 SUCCESS + 堆内编码体 / 落空 SYSTEM_ERROR + 原文 remark。
/// 偏差：Java 走页缓存零拷贝（OneMessageTransfer）；std-only 恒堆内编码（见 deviations）。
fn view_message_by_id(ctx: &BrokerRequestContext, request: &RemotingCommand) -> RemotingCommand {
    let mut response = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    let offset: i64 = request
        .get_ext_field("offset")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    match ctx.message_store.commit_log.get_message(offset) {
        Some(ext) => {
            response.code = ResponseCode::Success as i32;
            response.remark = None;
            let bytes_props =
                crate::common::message::encode_properties(&ext.message.properties);
            let inner = MessageExtBrokerInner {
                message_ext: ext.clone(),
                bytes_props,
                tags_code: 0,
                wait_store_msg_ok: true,
            };
            response.body = Some(crate::common::message::MessageDecoder::encode(&inner));
        }
        None => {
            response.code = ResponseCode::SystemError as i32;
            response.remark = Some(format!("can not find message by the offset, {}", offset));
        }
    }
    response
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
            // A6a 新增回码占位（B1a 细化全映射；Java 464-573 同名直转）
            PutMessageStatus::FlushDiskTimeout => ResponseCode::FlushDiskTimeout,
            PutMessageStatus::FlushSlaveTimeout => ResponseCode::FlushSlaveTimeout,
            PutMessageStatus::SlaveNotAvailable => ResponseCode::SlaveNotAvailable,
            PutMessageStatus::ServiceNotAvailable => ResponseCode::ServiceNotAvailable,
            PutMessageStatus::CreateMappedFileFailed => ResponseCode::SystemError,
            PutMessageStatus::OsPageCacheBusy => ResponseCode::SystemError,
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

/// 跨模块测试入口（`mod tests` 内私有项的文件级转发）：admin_processor 315
/// 测试共用全局统计管理器与串行锁 —— `BROKER_STATS_MANAGER` 为进程级静态，
/// 跨模块写必须持同一把锁（`TEST_SERIAL`）。
#[cfg(test)]
pub(crate) use tests::{reset_state_for_cross_module_test, test_serial_guard_for_test};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remoting::command::RequestCode;
    use crate::store::broker_stats::{
        BROKER_GET_NUMS, BROKER_PUT_NUMS, GROUP_GET_LATENCY, GROUP_GET_NUMS, GROUP_GET_SIZE,
        QUEUE_PUT_NUMS, SNDBCK_PUT_NUMS, TOPIC_PUT_NUMS,
    };
    use crate::store::commit_log::MessageStoreConfig;
    use std::path::PathBuf;

    // 中文注释：进程级全局态串行锁 —— hold 表/outbox（`OnceLock` 静态，经
    // `pull_hold_table`/`pull_hold_outbox`）、`ENABLE_PROPERTY_FILTER` 等开关与
    // `reset_send_state_for_test` 复位均为进程共享；`pull_long_polling_suspend_and_wakeup`
    //（`PullMessageProcessor` 长轮询挂起/唤醒）等对 hold 表/outbox 做精确计数，
    // 与兄弟测试及开关翻转测试并行时互扰；此前仅靠注释要求 `--test-threads=1`，无强制。
    // 受影响测试（`pull_sql92_gate_disabled` / `pull_sql92_evaluates_hit_and_miss` /
    // `pull_long_polling_suspend_and_wakeup` / `pull_hold_timeout_wakeup` /
    // `pull_short_polling_timeout_branch`）首行以 `let _serial = test_serial_guard();`
    // 持有串行化（`MutexGuard` 存活期即临界区）。
    static TEST_SERIAL: OnceLock<Mutex<()>> = OnceLock::new();

    // 中文注释：取测试串行锁（容忍毒化：持锁测试 panic 后后续测试仍可继续，由各自断言判定成败）。
    fn test_serial_guard() -> std::sync::MutexGuard<'static, ()> {
        TEST_SERIAL
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// 跨模块测试入口：admin_processor 315 测试共用全局统计管理器与串行锁
    ///（`BROKER_STATS_MANAGER` 为进程级静态，跨模块写必须持同一把锁）。
    #[cfg(test)]
    pub(crate) fn test_serial_guard_for_test() -> std::sync::MutexGuard<'static, ()> {
        test_serial_guard()
    }

    /// SQL92 门控测试夹具：Drop 即恢复 `enablePropertyFilter` 旧值
    ///（断言失败 panic/早返亦恢复，串行锁保护下拨动不泄漏兄弟测试）。
    struct RestorePropertyFilter(bool);
    impl Drop for RestorePropertyFilter {
        fn drop(&mut self) {
            set_enable_property_filter_for_test(self.0);
        }
    }

    /// 跨模块测试入口：复位文件级全局发送态（含统计管理器整体换新），
    /// 语义同 `ctx()` 首行，供无 store 需求的兄弟模块测试复用。
    #[cfg(test)]
    pub(crate) fn reset_state_for_cross_module_test() {
        reset_send_state_for_test();
    }

    fn ctx(name: &str) -> (Arc<BrokerRequestContext>, PathBuf) {
        // 文件内全局发送态按测试隔离（串行锁保护的单测内串行调用，见 TEST_SERIAL）。
        reset_send_state_for_test();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_proc_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            max_message_size: 1024 * 1024 * 4,
            file_reserved_time: 72, // Java: MessageStoreConfig.fileReservedTime 默认 72 小时
            ..Default::default()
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

    /// producer 视角的发送：按 `MessageClientIDSetter#setUniqID` 语义预置
    /// UNIQ_KEY（真实发送方 `sendKernelImpl` 首行注入，broker 侧不合成）。
    fn send_request_with_uniq(topic: &str, queue_id: i32, body: &[u8], uniq: &str) -> RemotingCommand {
        let mut req = send_request(topic, queue_id, body);
        req.set_ext_field(
            "properties",
            &format!("{}\u{1}{}", message_const::PROPERTY_UNIQ_KEY, uniq),
        );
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

    /// store 关停后 `getMessage` 回 null（Java: `DefaultMessageStore#getMessage`
    /// 526-534 行 shutdown/不可读回 null）→ `PullMessageProcessor` 461 行
    /// SYSTEM_ERROR + remark `store getMessage return null`。
    #[test]
    fn pull_returns_system_error_when_store_shutdown() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("pulldown");
        // 先生产一条（建 topic 配置），再关停 store。
        let req = send_request("TopicDown", 0, b"down-0");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        ctx.message_store.shutdown();
        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("topic", "TopicDown");
        pull.set_ext_field("queueId", "0");
        pull.set_ext_field("queueOffset", "0");
        pull.set_ext_field("maxMsgNums", "10");
        let resp = pull_message_processor(&ctx, &pull);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("store getMessage return null")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn send_illegal_message_rejected() {
        let (ctx, dir) = ctx("illegal");
        // Java msgCheck 语义：空 topic 由 validateTopic 拒收
        //（SYSTEM_ERROR + "The specified topic is blank."，非 MESSAGE_ILLEGAL）。
        let req = send_request("", 0, b"x"); // 空 topic
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("The specified topic is blank."));
        // Java 语义：空 body 合法（bodyLen=0 落盘），不再拒收。
        let empty = send_request("EmptyT", 0, b"");
        assert_eq!(
            send_message_processor(&ctx, &empty).code,
            ResponseCode::Success as i32
        );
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
        // B1b 守卫：topic 须先存在（只查表不创建），空队列 offset=0 → PULL_NOT_FOUND。
        register_topic_for_test(TopicConfig {
            topic_name: "NoMsgTopic".to_string(),
            read_queue_nums: 1,
            write_queue_nums: 1,
            perm: perm_name::PERM_READ | perm_name::PERM_WRITE,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: false,
        });
        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("topic", "NoMsgTopic");
        pull.set_ext_field("queueId", "0");
        pull.set_ext_field("queueOffset", "0");
        let resp = pull_message_processor(&ctx, &pull);
        assert_eq!(resp.code, ResponseCode::PullNotFound as i32);
        assert_eq!(resp.remark.as_deref(), Some("NO_MESSAGE_IN_QUEUE"));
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
        assert_eq!(resp2.code, ResponseCode::PullNotFound as i32, "原 topic 空");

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
            ResponseCode::PullNotFound as i32
        );

        // half topic queue 0 可拉，且备份属性完整
        // （Java 从不预置 half topic 配置：单测显式建档模拟“表里有”）。
        register_topic_for_test(TopicConfig {
            topic_name: "RMQ_SYS_TRANS_HALF_TOPIC".to_string(),
            read_queue_nums: 1,
            write_queue_nums: 1,
            perm: perm_name::PERM_READ | perm_name::PERM_WRITE,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: false,
        });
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
        let half = ctx.message_store.get_message("RMQ_SYS_TRANS_HALF_TOPIC", 0, 0, 10).expect("store readable in test");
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
        let half = ctx.message_store.get_message("RMQ_SYS_TRANS_HALF_TOPIC", 0, 0, 10).expect("store readable in test");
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
        let ops = ctx.message_store.get_message("RMQ_SYS_TRANS_OP_HALF_TOPIC", 0, 0, 10).expect("store readable in test");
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
        let half = ctx.message_store.get_message("RMQ_SYS_TRANS_HALF_TOPIC", 0, 0, 10).expect("store readable in test");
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

        let real = ctx.message_store.get_message("PayTopic", 1, 0, 10).expect("store readable in test");
        assert_eq!(real.status, GetMessageStatus::NoMessageInQueue);
        // Java: opQueue 镜像 half 队列（恒 queueId=0），与原业务 queueId 无关
        let ops = ctx.message_store.get_message("RMQ_SYS_TRANS_OP_HALF_TOPIC", 0, 0, 10).expect("store readable in test");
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
        let half = ctx.message_store.get_message("RMQ_SYS_TRANS_HALF_TOPIC", 0, 0, 10).expect("store readable in test");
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

    /// 发送链新增用例的请求构造器（code 可选 10/310/320）。
    fn send_request_with_code(
        code: RequestCode,
        topic: &str,
        queue_id: i32,
        body: &[u8],
    ) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(code);
        req.set_ext_field("topic", topic);
        req.set_ext_field("queueId", &queue_id.to_string());
        req.set_ext_field("producerGroup", "PG_TEST");
        req.body = Some(body.to_vec());
        req
    }

    /// 客户端 batch 帧编码器 —— 对齐 MessageDecoder#encodeMessage
    ///（TOTALSIZE / MAGICCODE / BODYCRC / FLAG / BODY / PROPERTIES）。
    fn encode_client_batch_item(flag: i32, body: &[u8], props: &str) -> Vec<u8> {
        let mut f = Vec::new();
        let total = (4 + 4 + 4 + 4 + 4 + body.len() + 2 + props.len()) as i32;
        f.extend_from_slice(&total.to_be_bytes());
        f.extend_from_slice(&0i32.to_be_bytes());
        f.extend_from_slice(&0i32.to_be_bytes());
        f.extend_from_slice(&flag.to_be_bytes());
        f.extend_from_slice(&(body.len() as i32).to_be_bytes());
        f.extend_from_slice(body);
        f.extend_from_slice(&(props.len() as i16).to_be_bytes());
        f.extend_from_slice(props.as_bytes());
        f
    }

    fn send_back_request(group: &str, offset: i64, delay_level: i32) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::ConsumerSendMsgBack);
        req.set_ext_field("group", group);
        req.set_ext_field("offset", &offset.to_string());
        req.set_ext_field("delayLevel", &delay_level.to_string());
        req.set_ext_field("originMsgId", "");
        req.set_ext_field("originTopic", "BackT");
        req
    }

    /// msgCheck broker 权限守卫只拦 order topic（AbstractSendMessageProcessor 167-176 行）。
    #[test]
    fn msg_check_broker_permission_order_topic_guard() {
        let (ctx, dir) = ctx("perm_guard");
        register_topic_for_test(TopicConfig {
            topic_name: "OrderT".to_string(),
            read_queue_nums: 8,
            write_queue_nums: 8,
            perm: perm_name::PERM_READ | perm_name::PERM_WRITE,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: true,
        });
        set_broker_permission_for_test(perm_name::PERM_READ);
        let resp = send_message_processor(&ctx, &send_request("OrderT", 0, b"x"));
        assert_eq!(resp.code, ResponseCode::NoPermission as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("the broker[broker-a] sending message is forbidden")
        );
        // 非 order topic 不受该守卫影响（同权限下可写）。
        let resp2 = send_message_processor(&ctx, &send_request("PlainT", 0, b"x"));
        assert_eq!(resp2.code, ResponseCode::Success as i32);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// preSend 拒绝窗口（SendMessageProcessor.java:690-697 行）。
    #[test]
    fn msg_check_reject_window_until_timestamp() {
        let (ctx, dir) = ctx("reject_window");
        set_start_accept_ts_for_test(crate::common::message::now_millis() + 60_000);
        let resp = send_message_processor(&ctx, &send_request("T", 0, b"x"));
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        let remark = resp.remark.unwrap();
        assert!(
            remark.starts_with("broker unable to service, until "),
            "remark={}",
            remark
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// msgCheck：自动创建 + 越界 queueId（AbstractSendMessageProcessor 184-231 行）。
    #[test]
    fn msg_check_auto_create_topic_and_queue_bounds() {
        let (ctx, dir) = ctx("autocreate");
        let ok = send_message_processor(&ctx, &send_request("AutoT", 0, b"x"));
        assert_eq!(ok.code, ResponseCode::Success as i32);
        let bad = send_message_processor(&ctx, &send_request("AutoT", 8, b"x"));
        assert_eq!(bad.code, ResponseCode::SystemError as i32);
        let remark = bad.remark.unwrap();
        assert!(remark.contains("request queueId[8] is illegal"), "{}", remark);
        assert!(remark.contains("TopicConfig [topicName=AutoT"), "{}", remark);

        // defaultTopic 缺失 → TOPIC_NOT_EXIST（:202-209 行原文 remark）。
        let mut req = send_request("MissT", 0, b"x");
        req.set_ext_field("defaultTopic", "NoSuchDefault");
        let missing = send_message_processor(&ctx, &req);
        assert_eq!(missing.code, ResponseCode::TopicNotExist as i32);
        let remark = missing.remark.unwrap();
        assert!(remark.contains("topic[MissT] not exist, apply first please!"), "{}", remark);
        assert!(remark.contains("for further details."), "{}", remark);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// queueId<0 随机分配（SendMessageProcessor.java:277-283 行）。
    #[test]
    fn send_negative_queue_id_random_allocated() {
        let (ctx, dir) = ctx("neg_qid");
        let resp = send_message_processor(&ctx, &send_request("RandT", -1, b"x"));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let qid: i32 = resp.get_ext_field("queueId").unwrap().parse().unwrap();
        assert!((0..8).contains(&qid), "qid={}", qid);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 324 未注册推送钩子 → 仅落盘、仍 SUCCESS（channel-less 偏差口径；
    /// `ctx` 经 `reset_send_state_for_test` 已清钩子）。
    #[test]
    fn reply_message_without_hook_persists_only() {
        let (ctx, dir) = ctx("reply_nohook");
        let req = send_request_with_code(RequestCode::SendReplyMessage, "ReplyNH", 0, b"nh");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        let got = ctx.message_store.get_message("ReplyNH", 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);
        assert_eq!(got.msg_found_list[0].message.body, b"nh".to_vec());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 324：复用 send 路径落盘成功 + 经钩子推出 326（`ReplyMessageRequestHeader`
    /// 十字段 + body 原样）；326 直转 `ClientRemotingProcessor` 唤醒等待 future，
    /// 端到端 in-process 回环。Java: `ReplyMessageProcessor#requestReplyMessage`
    ///（落盘 + 326 推回）。
    #[test]
    fn reply_message_persist_and_push_roundtrip() {
        use crate::client::client_remoting::ClientRemotingProcessor;
        use crate::client::producer::{RequestFutureTable, RequestResponseFuture};
        use crate::common::message::message_const;
        let (ctx, dir) = ctx("reply_push");
        RequestFutureTable::remove("corr-reply-1");
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let pushed: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let p = Arc::clone(&pushed);
        // 钩子：断言 326 形态后直转 client 326 入口（宿主接线 stand-in）。
        set_reply_push_hook(Some(Arc::new(move |push: RemotingCommand| {
            assert_eq!(push.code, RequestCode::PushReplyMessageToClient as i32);
            p.lock().unwrap().push(push.clone());
            let resp = proc.receive_reply_message(&push);
            assert_eq!(resp.code, ResponseCode::Success as i32);
        })));
        let future = Arc::new(RequestResponseFuture::new("corr-reply-1", 3000, None));
        RequestFutureTable::put("corr-reply-1", Arc::clone(&future));
        let mut req =
            send_request_with_code(RequestCode::SendReplyMessage, "ReplyT", 0, b"reply-payload");
        req.set_ext_field(
            "properties",
            &format!(
                "{}\u{1}corr-reply-1\u{2}{}\u{1}client-1",
                message_const::PROPERTY_CORRELATION_ID,
                message_const::PROPERTY_MESSAGE_REPLY_TO_CLIENT
            ),
        );
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        // 落盘
        let got = ctx.message_store.get_message("ReplyT", 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);
        assert_eq!(
            got.msg_found_list[0].message.body,
            b"reply-payload".to_vec()
        );
        // 326 已推出：十字段齐 + body 原样 + 回执属性透传
        let pushes = pushed.lock().unwrap();
        assert_eq!(pushes.len(), 1);
        let ext = &pushes[0].ext_fields;
        assert_eq!(ext.get("topic").map(String::as_str), Some("ReplyT"));
        assert_eq!(ext.get("queueId").map(String::as_str), Some("0"));
        for k in [
            "storeTimestamp",
            "storeHost",
            "sysFlag",
            "flag",
            "properties",
            "bornTimestamp",
            "reconsumeTimes",
        ] {
            assert!(ext.contains_key(k), "326 缺键 {}", k);
        }
        assert_eq!(
            pushes[0].body.as_deref(),
            Some(b"reply-payload".as_slice())
        );
        drop(pushes);
        // 等待线程已被钩子内的 326 唤醒，future 已摘除
        let reply = future.wait_response_message(0);
        assert!(reply.is_some());
        assert_eq!(reply.unwrap().body, b"reply-payload".to_vec());
        assert!(RequestFutureTable::get("corr-reply-1").is_none());
        RequestFutureTable::remove("corr-reply-1");
        set_reply_push_hook(None);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 325：V2 短字段回执同样落盘 + 推出 326（短头归一复用）。
    #[test]
    fn reply_message_v2_short_fields_persist_and_push() {
        use crate::common::message::message_const;
        let (ctx, dir) = ctx("reply_v2");
        let pushed: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let p = Arc::clone(&pushed);
        set_reply_push_hook(Some(Arc::new(move |push: RemotingCommand| {
            p.lock().unwrap().push(push);
        })));
        let mut req = RemotingCommand::create_request(RequestCode::SendReplyMessageV2);
        req.set_ext_field("a", "PG_TEST");
        req.set_ext_field("b", "V2ReplyT");
        req.set_ext_field("c", "TBW102");
        req.set_ext_field("d", "8");
        req.set_ext_field("e", "1");
        req.set_ext_field("f", "0");
        req.set_ext_field("g", &crate::common::message::now_millis().to_string());
        req.set_ext_field("h", "0");
        req.set_ext_field(
            "i",
            &format!(
                "{}\u{1}corr-reply-2",
                message_const::PROPERTY_CORRELATION_ID
            ),
        );
        req.body = Some(b"v2-reply".to_vec());
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert_eq!(resp.get_ext_field("queueId"), Some("1"));
        let got = ctx.message_store.get_message("V2ReplyT", 1, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);
        let pushes = pushed.lock().unwrap();
        assert_eq!(pushes.len(), 1);
        assert_eq!(
            pushes[0].code,
            RequestCode::PushReplyMessageToClient as i32
        );
        assert_eq!(
            pushes[0].ext_fields.get("topic").map(String::as_str),
            Some("V2ReplyT")
        );
        assert_eq!(
            pushes[0].ext_fields.get("queueId").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            pushes[0].body.as_deref(),
            Some(b"v2-reply".as_slice())
        );
        drop(pushes);
        set_reply_push_hook(None);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// REPLY-01 回归（ReplyMessageProcessor.java:124-153 无 handleRetryAndDLQ，
    /// tag 42df791）：324 + %RETRY% topic + reconsumeTimes>=max → 原样存回
    /// retry topic，不转 DLQ（对比 SendMessageProcessor.java:343-386）。
    #[test]
    fn reply_retry_topic_skips_dlq_reroute() {
        let (ctx, dir) = ctx("reply_retry_nodlq");
        let mut req = send_request_with_code(RequestCode::SendReplyMessage, "%RETRY%RG", 0, b"retry-reply");
        req.set_ext_field("reconsumeTimes", "16");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        let got = ctx.message_store.get_message("%RETRY%RG", 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);
        assert_eq!(got.msg_found_list[0].message.body, b"retry-reply");
        let dlq = ctx.message_store.get_message("%DLQ%RG", 0, 0, 10).expect("store readable in test");
        assert_eq!(dlq.msg_found_list.len(), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// REPLY-01 回归（ReplyMessageProcessor.java:133-150 直接 putMessage，
    /// tag 42df791 无 TRAN_MSG 事务分支）：324 + TRAN_MSG 属性 + 干净 sysFlag →
    /// 普通存储（原 topic），不进 half topic / 不走事务 prepare。
    #[test]
    fn reply_trans_prop_with_clean_sysflag_stores_ordinary() {
        let (ctx, dir) = ctx("reply_txn_plain");
        let mut req = send_request_with_code(RequestCode::SendReplyMessage, "ReplyTxnT", 0, b"reply-txn");
        req.set_ext_field("properties", "TRAN_MSG\u{1}true");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        let got = ctx.message_store.get_message("ReplyTxnT", 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);
        assert_eq!(got.msg_found_list[0].message.body, b"reply-txn");
        let half = ctx.message_store.get_message("RMQ_SYS_TRANS_HALF_TOPIC", 0, 0, 10).expect("store readable in test");
        assert_eq!(half.msg_found_list.len(), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// V2 短字段头归一化（SendMessageRequestHeaderV2 57-72 行 a→…→m）。
    #[test]
    fn send_v2_short_fields_normalized() {
        let (ctx, dir) = ctx("v2");
        let mut req = RemotingCommand::create_request(RequestCode::SendMessageV2);
        req.set_ext_field("a", "PG_TEST");
        req.set_ext_field("b", "V2T");
        req.set_ext_field("c", "TBW102");
        req.set_ext_field("d", "8");
        req.set_ext_field("e", "2");
        req.set_ext_field("f", "0");
        req.set_ext_field("g", &crate::common::message::now_millis().to_string());
        req.set_ext_field("h", "0");
        req.body = Some(b"v2".to_vec());
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert_eq!(resp.get_ext_field("queueId"), Some("2"));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// handleRetryAndDLQ：重试 topic 原样 + 头部 maxReconsumeTimes=0 触发 DLQ
    ///（SendMessageProcessor.java:343-386 行）。
    #[test]
    fn retry_topic_send_and_dlq_override() {
        use crate::common::message::message_const;
        let (ctx, dir) = ctx("retry_dlq");
        let ok = send_message_processor(&ctx, &send_request("%RETRY%G1", 0, b"r"));
        assert_eq!(ok.code, ResponseCode::Success as i32, "{:?}", ok.remark);
        let got = ctx.message_store.get_message("%RETRY%G1", 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);

        let mut dlq = send_request("%RETRY%G1", 0, b"r2");
        dlq.set_ext_field("maxReconsumeTimes", "0");
        assert_eq!(
            send_message_processor(&ctx, &dlq).code,
            ResponseCode::Success as i32
        );
        let got_dlq = ctx.message_store.get_message("%DLQ%G1", 0, 0, 10).expect("store readable in test");
        assert_eq!(got_dlq.msg_found_list.len(), 1);
        assert_eq!(
            got_dlq.msg_found_list[0]
                .message
                .properties
                .get(message_const::PROPERTY_DELAY_TIME_LEVEL),
            Some(&"0".to_string())
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// CONSUMER_SEND_MSG_BACK 主路径（115-262 行）：delay=1 →
    /// SCHEDULE 备份，RETRY_TOPIC / ORIGIN_MESSAGE_ID / reconsume +1。
    #[test]
    fn send_back_happy_path_schedule_backup() {
        use crate::common::message::message_const;
        let (ctx, dir) = ctx("sendback_ok");
        assert_eq!(
            send_message_processor(&ctx, &send_request_with_uniq("BackT", 0, b"orig", "ORIG-1")).code,
            ResponseCode::Success as i32
        );
        let stored = ctx.message_store.get_message("BackT", 0, 0, 10).expect("store readable in test");
        let offset = stored.msg_found_list[0].commit_log_offset;

        let resp = send_message_processor(&ctx, &send_back_request("GB", offset, 1));
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert!(resp.remark.is_none());

        let mut spull = RemotingCommand::create_request(RequestCode::PullMessage);
        spull.set_ext_field("topic", "SCHEDULE_TOPIC_XXXX");
        spull.set_ext_field("queueId", "0");
        spull.set_ext_field("queueOffset", "0");
        let sresp = pull_message_processor(&ctx, &spull);
        assert_eq!(sresp.code, ResponseCode::Success as i32);
        let body = sresp.body.unwrap();
        let len = i32::from_be_bytes(body[0..4].try_into().unwrap()) as usize;
        let dm = crate::common::message::MessageDecoder::decode(&body[..len]).unwrap();
        assert_eq!(dm.body, b"orig");
        assert_eq!(dm.reconsume_times, 1);
        assert_eq!(
            dm.properties.get(message_const::PROPERTY_REAL_TOPIC),
            Some(&"%RETRY%GB".to_string())
        );
        assert_eq!(
            dm.properties.get(message_const::PROPERTY_RETRY_TOPIC),
            Some(&"BackT".to_string())
        );
        assert!(!dm
            .properties
            .get(message_const::PROPERTY_ORIGIN_MESSAGE_ID)
            .unwrap()
            .is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// retryQueueNums<=0 直接成功、不落盘（144-148 行）。
    #[test]
    fn send_back_zero_retry_queues_short_circuit() {
        let (ctx, dir) = ctx("sendback_zero");
        register_subscription_group_for_test("G0", 0, 16);
        let resp = send_message_processor(&ctx, &send_back_request("G0", 0, 1));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none());
        assert!(!topic_table().lock().unwrap().contains_key("%RETRY%G0"));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 未知订阅组 + 关闭自动创建 → SUBSCRIPTION_GROUP_NOT_EXIST（128-135 行）。
    #[test]
    fn send_back_unknown_group_without_autocreate() {
        let (ctx, dir) = ctx("sendback_nogroup");
        set_auto_create_subscription_group_for_test(false);
        let resp = send_message_processor(&ctx, &send_back_request("GX", 0, 1));
        assert_eq!(resp.code, ResponseCode::SubscriptionGroupNotExist as i32);
        let remark = resp.remark.unwrap();
        assert!(remark.contains("subscription group not exist, GX"), "{}", remark);
        assert!(remark.contains("for further details."), "{}", remark);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// offset 查不到 → SYSTEM_ERROR（164-171 行）。
    #[test]
    fn send_back_unknown_offset() {
        let (ctx, dir) = ctx("sendback_badoff");
        let resp = send_message_processor(&ctx, &send_back_request("G9", 999_999_999, 1));
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("look message by offset failed, 999999999")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// reconsume >= max → DLQ（178-196 行），delay 强制 0。
    #[test]
    fn send_back_max_reconsume_goes_dlq() {
        use crate::common::message::message_const;
        let (ctx, dir) = ctx("sendback_dlq");
        register_subscription_group_for_test("GD", 1, 0);
        assert_eq!(
            send_message_processor(&ctx, &send_request("BackT", 0, b"dlq-me")).code,
            ResponseCode::Success as i32
        );
        let stored = ctx.message_store.get_message("BackT", 0, 0, 10).expect("store readable in test");
        let offset = stored.msg_found_list[0].commit_log_offset;
        let resp = send_message_processor(&ctx, &send_back_request("GD", offset, 5));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let got = ctx.message_store.get_message("%DLQ%GD", 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);
        assert_eq!(got.msg_found_list[0].message.body, b"dlq-me");
        assert_eq!(
            got.msg_found_list[0]
                .message
                .properties
                .get(message_const::PROPERTY_DELAY_TIME_LEVEL),
            Some(&"0".to_string())
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// sendBack 权限守卫：broker 不可写（137-142 行）/ topic 不可写（156-163 行）。
    #[test]
    fn send_back_permission_guards() {
        let (ctx, dir) = ctx("sendback_perm");
        set_broker_permission_for_test(perm_name::PERM_READ);
        let resp = send_message_processor(&ctx, &send_back_request("GP", 0, 1));
        assert_eq!(resp.code, ResponseCode::NoPermission as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("the broker[broker-a] sending message is forbidden")
        );
        set_broker_permission_for_test(perm_name::PERM_READ | perm_name::PERM_WRITE);
        register_topic_for_test(TopicConfig {
            topic_name: "%RETRY%GT".to_string(),
            read_queue_nums: 1,
            write_queue_nums: 1,
            perm: perm_name::PERM_READ,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: false,
        });
        let resp2 = send_message_processor(&ctx, &send_back_request("GT", 0, 1));
        assert_eq!(resp2.code, ResponseCode::NoPermission as i32);
        assert_eq!(
            resp2.remark.as_deref(),
            Some("the topic[%RETRY%GT] sending message is forbidden")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 统计读取口（wave-stats 教训：先驱动采样，再读快照；sum = 播种 (0,0)
    /// 基线后的累计值）。
    fn stats_data(
        _stats_name: &str,
        _stats_key: &str,
        bucket: impl FnOnce(&BrokerStatsManager) -> crate::common::stats::StatsSnapshot,
    ) -> crate::common::stats::StatsSnapshot {
        with_broker_stats_manager(|m| {
            m.sampling_tick_all_for_test();
            bucket(m)
        })
    }

    /// Java: handlePutMessageResult sendOK 块（:527-536 行）—— 普通 send
    /// 三 inc 以落盘 topic 建键；delay 改写后落 SCHEDULE topic/queueId=n-1
    ///（delayLevel2QueueId），queue 守卫块生效。
    #[test]
    fn stats_send_plain_and_delayed_lands() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("stats_send");
        // 普通 send：TopicPutNums("StatsT")=1、TopicPutSize=写字节、BrokerPutNums=1。
        assert_eq!(
            send_message_processor(&ctx, &send_request("StatsT", 0, b"plain")).code,
            ResponseCode::Success as i32
        );
        let plain = stats_data(TOPIC_PUT_NUMS, "StatsT", |m| {
            m.get_stats_data_in_minute(TOPIC_PUT_NUMS, "StatsT")
        });
        assert_eq!(plain.sum, 1);
        assert!(plain.tps > 0.0);
        assert!((plain.avgpt - 1.0).abs() < 0.001, "avgpt={}", plain.avgpt);

        // delay send：post-put topic = SCHEDULE_TOPIC_XXXX、queueId=1（level 2）。
        let mut req = send_request("StatsDelayT", 3, b"delayed");
        req.set_ext_field("properties", "DELAY\u{0001}2");
        assert_eq!(
            send_message_processor(&ctx, &req).code,
            ResponseCode::Success as i32
        );
        let sched = stats_data(TOPIC_PUT_NUMS, "SCHEDULE_TOPIC_XXXX", |m| {
            m.get_stats_data_in_minute(TOPIC_PUT_NUMS, "SCHEDULE_TOPIC_XXXX")
        });
        assert_eq!(sched.sum, 1);
        let q = stats_data(QUEUE_PUT_NUMS, "SCHEDULE_TOPIC_XXXX@1", |m| {
            m.get_stats_data_in_minute(QUEUE_PUT_NUMS, "SCHEDULE_TOPIC_XXXX@1")
        });
        assert_eq!(q.sum, 1);
        // 原 topic 不计（改写后建键）。
        let orig = stats_data(TOPIC_PUT_NUMS, "StatsDelayT", |m| {
            m.get_stats_data_in_minute(TOPIC_PUT_NUMS, "StatsDelayT")
        });
        assert_eq!(orig.sum, 0);
        // BrokerPutNums：普通 1 + delay 1 = 2。
        let broker_put = stats_data(BROKER_PUT_NUMS, "DefaultCluster", |m| {
            m.get_stats_data_in_minute(BROKER_PUT_NUMS, "DefaultCluster")
        });
        assert_eq!(broker_put.sum, 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// prepare 落 half topic（parseHalfMessageInner 先改写再落盘，Java :195-213）：
    /// 统计以 RMQ_SYS_TRANS_HALF_TOPIC 建键（SCHEDULE 守卫静态 false，恒等块三 inc）。
    #[test]
    fn stats_prepare_lands_on_half_topic() {
        let _serial = test_serial_guard();
        use crate::common::message::message_sys_flag;
        let (ctx, dir) = ctx("stats_half");
        let mut req = send_request("StatsHalfT", 3, b"half");
        req.set_ext_field("sysFlag", &message_sys_flag::TRANSACTION_PREPARED_TYPE.to_string());
        req.set_ext_field("properties", "TRAN_MSG\u{1}true");
        assert_eq!(
            send_message_processor(&ctx, &req).code,
            ResponseCode::Success as i32
        );
        let t = stats_data(TOPIC_PUT_NUMS, "RMQ_SYS_TRANS_HALF_TOPIC", |m| {
            m.get_stats_data_in_minute(TOPIC_PUT_NUMS, "RMQ_SYS_TRANS_HALF_TOPIC")
        });
        assert_eq!(t.sum, 1);
        // SCHEDULE 表项未被误计。
        let sched = stats_data(TOPIC_PUT_NUMS, "SCHEDULE_TOPIC_XXXX", |m| {
            m.get_stats_data_in_minute(TOPIC_PUT_NUMS, "SCHEDULE_TOPIC_XXXX")
        });
        assert_eq!(sched.sum, 0);
        let broker_put = stats_data(BROKER_PUT_NUMS, "DefaultCluster", |m| {
            m.get_stats_data_in_minute(BROKER_PUT_NUMS, "DefaultCluster")
        });
        assert_eq!(broker_put.sum, 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量 send 统计（handlePutMessageResultFuture :330-358 同 sendOK 块；
    /// `msg` 为 MessageExtBatch，topic 恒原样）：topic 键 `header.topic`、
    /// msgNum=条数。
    #[test]
    fn stats_batch_counts_msg_num() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("stats_batch");
        let mut body = encode_client_batch_item(0, b"s1", "");
        body.extend_from_slice(&encode_client_batch_item(0, b"s2", ""));
        body.extend_from_slice(&encode_client_batch_item(0, b"s3", ""));
        let req = send_request_with_code(RequestCode::SendBatchMessage, "StatsBatchT", 0, &body);
        assert_eq!(
            send_message_processor(&ctx, &req).code,
            ResponseCode::Success as i32
        );
        let t = stats_data(TOPIC_PUT_NUMS, "StatsBatchT", |m| {
            m.get_stats_data_in_minute(TOPIC_PUT_NUMS, "StatsBatchT")
        });
        assert_eq!(t.sum, 3);
        // avgpt = sum/times：3 条 / 1 次 put 调用 = 3.0（Java msgNum/times 语义）。
        assert!((t.avgpt - 3.0).abs() < 0.001, "avgpt={}", t.avgpt);
        let broker_put = stats_data(BROKER_PUT_NUMS, "DefaultCluster", |m| {
            m.get_stats_data_in_minute(BROKER_PUT_NUMS, "DefaultCluster")
        });
        assert_eq!(broker_put.sum, 3);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// sendBack 统计（asyncConsumerSendMsgBack :227-241 行）：PUT_OK + delay 改写
    /// → SCHEDULE 四 inc（单参）+ `incSendBackNums(group, backTopic)` 键
    /// `topic@group`（backTopic = RETRY_TOPIC 回填原 topic）。
    #[test]
    fn stats_send_back_counts_schedule_and_sndbck() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("stats_back");
        assert_eq!(
            send_message_processor(&ctx, &send_request_with_uniq("BackStatsT", 0, b"orig", "ORIG-S1"))
                .code,
            ResponseCode::Success as i32
        );
        let stored = ctx.message_store.get_message("BackStatsT", 0, 0, 10).expect("store readable in test");
        let offset = stored.msg_found_list[0].commit_log_offset;
        assert_eq!(
            send_message_processor(&ctx, &send_back_request("GB2", offset, 1)).code,
            ResponseCode::Success as i32
        );
        // SCHEDULE 四 inc：改写后 inner topic/queueId 建键。
        let sched = stats_data(TOPIC_PUT_NUMS, "SCHEDULE_TOPIC_XXXX", |m| {
            m.get_stats_data_in_minute(TOPIC_PUT_NUMS, "SCHEDULE_TOPIC_XXXX")
        });
        assert_eq!(sched.sum, 1);
        let q = stats_data(QUEUE_PUT_NUMS, "SCHEDULE_TOPIC_XXXX@0", |m| {
            m.get_stats_data_in_minute(QUEUE_PUT_NUMS, "SCHEDULE_TOPIC_XXXX@0")
        });
        assert_eq!(q.sum, 1);
        // SNDBCK_PUT_NUMS 键 `topic@group`（RETRY_TOPIC 属性回填 backTopic = BackStatsT）。
        let sndbck = stats_data(SNDBCK_PUT_NUMS, "BackStatsT@GB2", |m| {
            m.get_stats_data_in_minute(SNDBCK_PUT_NUMS, "BackStatsT@GB2")
        });
        assert_eq!(sndbck.sum, 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// pull 统计（PullMessageProcessor :371-407 行）：SUCCESS 三 inc 无空列表
    /// 守卫；latency `(int)` 截断；fall-behind 落 moment set（键 `%d@%s@%s`，
    /// 经 `moment_stats_item_set_fall_time` 直读）。
    #[test]
    fn stats_pull_gets_latency_and_fall_behind() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("stats_pull");
        assert_eq!(
            send_message_processor(&ctx, &send_request("PullStatsT", 0, b"p1")).code,
            ResponseCode::Success as i32
        );
        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("consumerGroup", "PG_TEST");
        pull.set_ext_field("topic", "PullStatsT");
        pull.set_ext_field("queueId", "0");
        pull.set_ext_field("queueOffset", "0");
        pull.set_ext_field("maxMsgNums", "10");
        let resp = pull_message_processor(&ctx, &pull);
        assert_eq!(resp.code, ResponseCode::Success as i32);

        let g = stats_data(GROUP_GET_NUMS, "PullStatsT@PG_TEST", |m| {
            m.get_stats_data_in_minute(GROUP_GET_NUMS, "PullStatsT@PG_TEST")
        });
        assert_eq!(g.sum, 1);
        let gs = stats_data(GROUP_GET_SIZE, "PullStatsT@PG_TEST", |m| {
            m.get_stats_data_in_minute(GROUP_GET_SIZE, "PullStatsT@PG_TEST")
        });
        assert!(gs.sum > 0, "buffer_total_size 必须已计");
        let broker_get = stats_data(BROKER_GET_NUMS, "DefaultCluster", |m| {
            m.get_stats_data_in_minute(BROKER_GET_NUMS, "DefaultCluster")
        });
        assert_eq!(broker_get.sum, 1);
        // latency：rt 表项 sum = (int) 截断毫秒（同毫秒内两次取时 ≈ 0，容差 5ms）。
        let lat = stats_data(GROUP_GET_LATENCY, "0@PullStatsT@PG_TEST", |m| {
            m.get_stats_data_in_minute(GROUP_GET_LATENCY, "0@PullStatsT@PG_TEST")
        });
        assert!(lat.sum <= 5, "latency={}", lat.sum);
        // fall-behind：moment set 直读（record 立即覆盖 set_value，无需采样）。
        with_broker_stats_manager(|m| {
            let snap = m
                .moment_stats_item_set_fall_time()
                .stats_item_table_snapshot();
            let v = snap
                .get("0@PullStatsT@PG_TEST")
                .expect("fall-behind 项必须存在")
                .value();
            // 同毫秒采样 → fall_behind ≈ 0（时间戳微差容差 50ms）。
            assert!(v <= 50, "fall_behind={}", v);
        });
        let _ = std::fs::remove_dir_all(dir);
    }

    /// pull 空队列（PULL_NOT_FOUND）：三 inc 不触发（Java :371 行 SUCCESS 域内）。
    #[test]
    fn stats_pull_not_found_skips_incs() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("stats_pull_empty");
        register_topic_for_test(TopicConfig {
            topic_name: "PullEmptyT".to_string(),
            read_queue_nums: 1,
            write_queue_nums: 1,
            perm: perm_name::PERM_READ | perm_name::PERM_WRITE,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: false,
        });
        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("consumerGroup", "PG_TEST");
        pull.set_ext_field("topic", "PullEmptyT");
        pull.set_ext_field("queueId", "0");
        pull.set_ext_field("queueOffset", "0");
        assert_eq!(
            pull_message_processor(&ctx, &pull).code,
            ResponseCode::PullNotFound as i32
        );
        // 先驱动采样再断言（wave-stats 教训：不 tick 快照 sum 恒 0，属重言式
        // ——必须让误计的 inc 能把断言推失败）。PULL_NOT_FOUND 不在 SUCCESS
        // 域内，三 inc 不触发 → 采样后 sum 仍 0；若误计则 sum ≥ 1 必失败。
        with_broker_stats_manager(|m| {
            m.sampling_tick_all_for_test();
            let g = m.get_stats_data_in_minute(GROUP_GET_NUMS, "PullEmptyT@PG_TEST");
            assert_eq!(g.sum, 0);
            let b = m.get_stats_data_in_minute(BROKER_GET_NUMS, "DefaultCluster");
            assert_eq!(b.sum, 0);
        });
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量主路径（575-620 行）：两条客户端帧 → 逐条落盘，msgId 逗号拼接。
    #[test]
    fn batch_happy_path_two_messages() {
        let (ctx, dir) = ctx("batch_ok");
        let mut body = encode_client_batch_item(0, b"b1", "TAGS\u{1}TagA");
        body.extend_from_slice(&encode_client_batch_item(0, b"b2", "TAGS\u{1}TagA"));
        let mut req = send_request_with_code(RequestCode::SendBatchMessage, "BatchT", -1, &body);
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        let qid: i32 = resp.get_ext_field("queueId").unwrap().parse().unwrap();
        assert!((0..8).contains(&qid), "qid={}", qid);
        assert!(resp.get_ext_field("msgId").unwrap().contains(','));
        assert!(resp.get_ext_field("queueOffset").is_some());

        let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
        pull.set_ext_field("topic", "BatchT");
        pull.set_ext_field("queueId", &qid.to_string());
        pull.set_ext_field("queueOffset", "0");
        pull.set_ext_field("maxMsgNums", "10");
        let presp = pull_message_processor(&ctx, &pull);
        assert_eq!(presp.code, ResponseCode::Success as i32);
        assert_eq!(presp.get_ext_field("msgCount"), Some("2"));
        req.body = None;
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量逐条 FLAG/属性透传（575-620 行经 `put_messages` 原子落盘；
    /// 对齐 `MessageExtEncoder#encode(batch)` 1608-1609/1615-1618 行读、
    /// 1648-1649/1678-1684 行写）：两条客户端帧 flag/属性各异 → 落盘逐条保留。
    #[test]
    fn batch_per_item_flags_and_props_preserved() {
        let (ctx, dir) = ctx("batch_flags");
        let mut body = encode_client_batch_item(5, b"f1", "K1\u{1}V1");
        body.extend_from_slice(&encode_client_batch_item(9, b"f2", "K2\u{1}V2"));
        let req = send_request_with_code(RequestCode::SendBatchMessage, "BatchFlagT", 0, &body);
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert_eq!(resp.get_ext_field("msgId").unwrap().split(',').count(), 2);
        let got = ctx
            .message_store
            .get_message("BatchFlagT", 0, 0, 10)
            .expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 2);
        assert_eq!(got.msg_found_list[0].message.flag, 5);
        assert_eq!(got.msg_found_list[1].message.flag, 9);
        assert_eq!(got.msg_found_list[0].message.body, b"f1");
        assert_eq!(got.msg_found_list[1].message.body, b"f2");
        assert_eq!(
            got.msg_found_list[0].message.properties.get("K1"),
            Some(&"V1".to_string())
        );
        assert_eq!(
            got.msg_found_list[1].message.properties.get("K2"),
            Some(&"V2".to_string())
        );
        for m in &got.msg_found_list {
            assert!(
                m.message.properties.contains_key(
                    crate::common::message::message_const::PROPERTY_CLUSTER
                ),
                "批属性 CLUSTER 须拼接到各条"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量 topic 超长：Java 同样先经 preSend→msgCheck→validateTopic
    ///（TOPIC_MAX_LENGTH=127）拒收，批量内 581-585 行检查是防御性兜底。
    #[test]
    fn batch_topic_too_long_rejected() {
        let (ctx, dir) = ctx("batch_long");
        let long = "T".repeat(128);
        let body = encode_client_batch_item(0, b"x", "");
        let resp = send_message_processor(
            &ctx,
            &send_request_with_code(RequestCode::SendBatchMessage, &long, 0, &body),
        );
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert!(resp.remark.unwrap().contains("longer than topic max length"));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量空 body 非法（解帧无条目）。
    #[test]
    fn batch_empty_body_rejected() {
        let (ctx, dir) = ctx("batch_empty");
        let resp = send_message_processor(
            &ctx,
            &send_request_with_code(RequestCode::SendBatchMessage, "BatchT", 0, b""),
        );
        assert_eq!(resp.code, ResponseCode::MessageIllegal as i32);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量拒绝语义（CommitLog.asyncPutMessages :736-742，tag 42df791）：
    /// 仅 sysFlag tranType（FIELD）由 store 层判 MESSAGE_ILLEGAL；头属性
    /// DELAY/TRAN_MSG 在 sysFlag=0 时不拒收（Java asyncSendBatchMessage
    /// :575-620 无处理器层预检，broker 自建批 delayTimeLevel 恒 0）。
    #[test]
    fn batch_transaction_and_delay_rejected() {
        use crate::common::message::message_sys_flag;
        let (ctx, dir) = ctx("batch_reject");
        let illegal = "the message is illegal, maybe msg body or properties length not matched. msg body length limit 128k, msg properties length limit 32k.";
        // sysFlag PREPARED 位 → store 层 :738-739 拒收（即使无 TRAN_MSG 属性）。
        let mut trans = send_request_with_code(RequestCode::SendBatchMessage, "BatchT", 0, &encode_client_batch_item(0, b"x", ""));
        trans.set_ext_field(
            "sysFlag",
            &message_sys_flag::TRANSACTION_PREPARED_TYPE.to_string(),
        );
        let r1 = send_message_processor(&ctx, &trans);
        assert_eq!(r1.code, ResponseCode::MessageIllegal as i32);
        assert_eq!(r1.remark.as_deref(), Some(illegal));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// BATCH-01 回归（SendMessageProcessor.java:575-620 + CommitLog.java:736-742，
    /// tag 42df791）：sysFlag=0 批带 DELAY 头属性 + 合法体 → SUCCESS 且落盘
    /// （处理器层不按属性预检；批 delayTimeLevel FIELD 恒 0，store 不拒收）。
    #[test]
    fn batch_delay_property_with_clean_sysflag_accepted() {
        let (ctx, dir) = ctx("batch_delay_ok");
        let mut body = encode_client_batch_item(0, b"b1", "");
        body.extend_from_slice(&encode_client_batch_item(0, b"b2", ""));
        let mut req = send_request_with_code(RequestCode::SendBatchMessage, "BatchT", 0, &body);
        req.set_ext_field("properties", "DELAY\u{1}3");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        let got = ctx.message_store.get_message("BatchT", 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 2);
        assert_eq!(got.msg_found_list[0].message.body, b"b1");
        assert_eq!(got.msg_found_list[1].message.body, b"b2");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// BATCH-01 回归：sysFlag=0 批带 TRAN_MSG 头属性 → 同样 SUCCESS 且落盘
    /// （Java 批量路径无 TRAN_MSG 事务分支；store 只看 sysFlag tranType）。
    #[test]
    fn batch_trans_prop_with_clean_sysflag_accepted() {
        let (ctx, dir) = ctx("batch_trans_ok");
        let body = encode_client_batch_item(0, b"tx", "");
        let mut req = send_request_with_code(RequestCode::SendBatchMessage, "BatchT", 0, &body);
        req.set_ext_field("properties", "TRAN_MSG\u{1}true");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        let got = ctx.message_store.get_message("BatchT", 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);
        assert_eq!(got.msg_found_list[0].message.body, b"tx");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// handlePutMessageResult 全映射直测（464-573 行）。
    #[test]
    fn put_result_mapping_full_coverage() {
        use crate::store::commit_log::{PutMessageResult, PutMessageStatus};
        fn map(status: PutMessageStatus) -> RemotingCommand {
            let mut r = RemotingCommand::create_response(ResponseCode::Success, 7);
            apply_put_message_result(
                &mut r,
                &PutMessageResult {
                    status,
                    wrote_offset: 100,
                    queue_offset: 7,
                    wrote_bytes: 0,
                    store_timestamp: 0,
                    msg_id: String::new(),
                    pagecache_rt: 0,
                    msg_num: 1,
                },
                3,
                "MID",
                7,
            );
            r
        }
        let ok = map(PutMessageStatus::Ok);
        assert_eq!(ok.code, ResponseCode::Success as i32);
        assert!(ok.remark.is_none());
        assert_eq!(ok.get_ext_field("msgId"), Some("MID"));
        assert_eq!(ok.get_ext_field("queueId"), Some("3"));
        assert_eq!(ok.get_ext_field("queueOffset"), Some("7"));

        for (status, code) in [
            (PutMessageStatus::FlushDiskTimeout, ResponseCode::FlushDiskTimeout),
            (PutMessageStatus::FlushSlaveTimeout, ResponseCode::FlushSlaveTimeout),
            (PutMessageStatus::SlaveNotAvailable, ResponseCode::SlaveNotAvailable),
        ] {
            let r = map(status);
            assert_eq!(r.code, code as i32);
            assert!(r.remark.is_none());
            assert_eq!(r.get_ext_field("queueOffset"), Some("7"));
        }

        let r = map(PutMessageStatus::CreateMappedFileFailed);
        assert_eq!(r.code, ResponseCode::SystemError as i32);
        assert_eq!(
            r.remark.as_deref(),
            Some("create mapped file failed, server is busy or broken.")
        );
        for status in [PutMessageStatus::MessageIllegal, PutMessageStatus::PropertiesSizeExceeded, PutMessageStatus::MessageSizeExceeded] {
            let r = map(status);
            assert_eq!(r.code, ResponseCode::MessageIllegal as i32);
            assert!(r.remark.unwrap().contains("msg body length limit 128k"));
        }
        let r = map(PutMessageStatus::ServiceNotAvailable);
        assert_eq!(r.code, ResponseCode::ServiceNotAvailable as i32);
        assert!(r.remark.unwrap().contains("diskUtil"));
        let r = map(PutMessageStatus::OsPageCacheBusy);
        assert_eq!(r.code, ResponseCode::SystemError as i32);
        assert_eq!(
            r.remark.as_deref(),
            Some("[PC_SYNCHRONIZED]broker busy, start flow control for a while")
        );
        for status in [PutMessageStatus::UnknownError, PutMessageStatus::EndOfFile] {
            let r = map(status);
            assert_eq!(r.code, ResponseCode::SystemError as i32);
            assert_eq!(r.remark.as_deref(), Some("UNKNOWN_ERROR"));
        }
    }

    /// unitMode + 缺省 defaultTopic 时 retry 兜底 sysFlag=2（186-201 行）。
    #[test]
    fn unit_mode_retry_autocreate_sysflag() {
        let (ctx, dir) = ctx("unit_retry");
        let mut req = send_request("%RETRY%GU", 0, b"u");
        req.set_ext_field("unitMode", "true");
        req.set_ext_field("defaultTopic", "No Such Default");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        let cfg = topic_table().lock().unwrap().get("%RETRY%GU").cloned().unwrap();
        assert_eq!(cfg.sys_flag, 2);
        let got = ctx.message_store.get_message("%RETRY%GU", 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 发送链 RequestCode 数值（SendMessageProcessor.java:91-104 行）。
    #[test]
    fn send_request_codes_match_java() {
        assert_eq!(RequestCode::SendMessage as i32, 10);
        assert_eq!(RequestCode::ConsumerSendMsgBack as i32, 36);
        assert_eq!(RequestCode::SendMessageV2 as i32, 310);
        assert_eq!(RequestCode::SendBatchMessage as i32, 320);
        assert_eq!(RequestCode::from_i32(36), Some(RequestCode::ConsumerSendMsgBack));
        assert_eq!(RequestCode::from_i32(310), Some(RequestCode::SendMessageV2));
        assert_eq!(RequestCode::from_i32(320), Some(RequestCode::SendBatchMessage));
    }

    // ------------------------------------------------------------------
    // B1b 拉取守卫与位点用例（PullMessageProcessor.java:103-150 / 248-327 /
    // 429-456 / 464-471 行）
    // ------------------------------------------------------------------

    /// B1b 拉取请求构造器（ext 字段名对齐 PullMessageRequestHeader.java）。
    fn pull_request(group: &str, topic: &str, queue_id: i32, queue_offset: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::PullMessage);
        req.set_ext_field("consumerGroup", group);
        req.set_ext_field("topic", topic);
        req.set_ext_field("queueId", &queue_id.to_string());
        req.set_ext_field("queueOffset", &queue_offset.to_string());
        req.set_ext_field("maxMsgNums", "32");
        req
    }

    /// B1b 读写 topic 建档（perm 读写，read/write 队列数可配）。
    fn register_rw_topic_for_test(topic: &str, read_queues: i32) {
        register_topic_for_test(TopicConfig {
            topic_name: topic.to_string(),
            read_queue_nums: read_queues,
            write_queue_nums: read_queues,
            perm: perm_name::PERM_READ | perm_name::PERM_WRITE,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: false,
        });
    }

    /// 前置守卫：broker 无读权限 → NO_PERMISSION（103-107 行）。
    #[test]
    fn pull_guard_broker_not_readable() {
        let (ctx, dir) = ctx("pull_perm");
        register_rw_topic_for_test("PT", 1);
        set_broker_permission_for_test(perm_name::PERM_WRITE);
        let resp = pull_message_processor(&ctx, &pull_request("G", "PT", 0, 0));
        assert_eq!(resp.code, ResponseCode::NoPermission as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("the broker[broker-a] pulling message is forbidden")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 前置守卫：关闭自动创建时未知订阅组 → SUBSCRIPTION_GROUP_NOT_EXIST
    ///（109-115 行；内存组表最小实现，见 deviations）。
    #[test]
    fn pull_guard_subscription_group_not_exist() {
        let (ctx, dir) = ctx("pull_nogroup");
        register_rw_topic_for_test("PT", 1);
        set_auto_create_subscription_group_for_test(false);
        let resp = pull_message_processor(&ctx, &pull_request("GX2", "PT", 0, 0));
        assert_eq!(resp.code, ResponseCode::SubscriptionGroupNotExist as i32);
        let remark = resp.remark.unwrap();
        assert!(remark.contains("subscription group [GX2] does not exist"), "{}", remark);
        assert!(remark.contains("for further details."), "{}", remark);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 前置守卫：订阅组禁用消费 → NO_PERMISSION（117-121 行）。
    #[test]
    fn pull_guard_consume_disabled() {
        let (ctx, dir) = ctx("pull_disabled");
        register_rw_topic_for_test("PT", 1);
        register_subscription_group_for_test("GD", 1, 16);
        set_consume_enable_for_test("GD", false);
        let resp = pull_message_processor(&ctx, &pull_request("GD", "PT", 0, 0));
        assert_eq!(resp.code, ResponseCode::NoPermission as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("subscription group no permission, GD")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 前置守卫：topic 不存在 → TOPIC_NOT_EXIST（129-135 行，只查表不创建）。
    #[test]
    fn pull_guard_topic_not_exist() {
        let (ctx, dir) = ctx("pull_notopic");
        let resp = pull_message_processor(&ctx, &pull_request("G", "NoSuchT", 0, 0));
        assert_eq!(resp.code, ResponseCode::TopicNotExist as i32);
        let remark = resp.remark.unwrap();
        assert!(remark.contains("topic[NoSuchT] not exist, apply first please!"), "{}", remark);
        assert!(remark.contains("for further details."), "{}", remark);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 前置守卫：topic 无读权限 → NO_PERMISSION（137-140 行）。
    #[test]
    fn pull_guard_topic_not_readable() {
        let (ctx, dir) = ctx("pull_topicperm");
        register_topic_for_test(TopicConfig {
            topic_name: "PT".to_string(),
            read_queue_nums: 1,
            write_queue_nums: 1,
            perm: perm_name::PERM_WRITE,
            filter_type: TopicFilterType::SingleTag,
            sys_flag: 0,
            order: false,
        });
        let resp = pull_message_processor(&ctx, &pull_request("G", "PT", 0, 0));
        assert_eq!(resp.code, ResponseCode::NoPermission as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("the topic[PT] pulling message is forbidden")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 前置守卫：queueId 越界 → SYSTEM_ERROR（143-150 行，`readQueueNums` 为界）。
    #[test]
    fn pull_guard_queue_id_out_of_range() {
        let (ctx, dir) = ctx("pull_qid");
        register_rw_topic_for_test("PT", 2);
        for bad in [2, 99, -1] {
            let resp = pull_message_processor(&ctx, &pull_request("G", "PT", bad, 0));
            assert_eq!(resp.code, ResponseCode::SystemError as i32, "qid={}", bad);
            let remark = resp.remark.unwrap();
            assert!(remark.contains(&format!("queueId[{}] is illegal", bad)), "{}", remark);
            assert!(remark.contains("topic:[PT] topicConfig.readQueueNums:[2]"), "{}", remark);
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 位点映射：offset == max → PULL_NOT_FOUND（OFFSET_OVERFLOW_ONE，315-316 行）；
    /// offset > max → PULL_OFFSET_MOVED（OFFSET_OVERFLOW_BADLY，309-314 行）+ 事件落盘。
    #[test]
    fn pull_offset_overflow_mapping_and_event() {
        let (ctx, dir) = ctx("pull_overflow");
        for i in 0..2 {
            assert_eq!(
                send_message_processor(&ctx, &send_request("MoveT", 0, format!("m{}", i).as_bytes())).code,
                ResponseCode::Success as i32
            );
        }
        // offset == max(2) → PULL_NOT_FOUND，无纠偏事件。
        let one = pull_message_processor(&ctx, &pull_request("G", "MoveT", 0, 2));
        assert_eq!(one.code, ResponseCode::PullNotFound as i32);
        assert_eq!(one.remark.as_deref(), Some("OFFSET_OVERFLOW_ONE"));
        assert_eq!(one.get_ext_field("nextBeginOffset"), Some("2"));
        assert_eq!(one.get_ext_field("suggestWhichBrokerId"), Some("0"));

        // offset > max → PULL_OFFSET_MOVED，RMQ_SYS_OFFSET_MOVED_EVENT 落盘一条。
        let bad = pull_message_processor(&ctx, &pull_request("G", "MoveT", 0, 9));
        assert_eq!(bad.code, ResponseCode::PullOffsetMoved as i32);
        assert_eq!(bad.remark.as_deref(), Some("OFFSET_OVERFLOW_BADLY"));

        let mut ev = RemotingCommand::create_request(RequestCode::PullMessage);
        ev.set_ext_field("consumerGroup", "G");
        ev.set_ext_field("topic", "OFFSET_MOVED_EVENT");
        ev.set_ext_field("queueId", "0");
        ev.set_ext_field("queueOffset", "0");
        let ere = pull_message_processor(&ctx, &ev);
        assert_eq!(ere.code, ResponseCode::Success as i32, "{:?}", ere.remark);
        let body = ere.body.expect("纠偏事件必须落盘");
        let len = i32::from_be_bytes(body[0..4].try_into().unwrap()) as usize;
        let dm = crate::common::message::MessageDecoder::decode(&body[..len]).unwrap();
        let payload = String::from_utf8(dm.body.clone()).unwrap();
        assert!(payload.contains("\"consumerGroup\":\"G\""), "{}", payload);
        assert!(payload.contains("\"offsetRequest\":9"), "{}", payload);
        assert_eq!(
            dm.properties.get(crate::common::message::message_const::PROPERTY_KEYS),
            Some(&"G".to_string())
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 位点映射：空队列 offset != 0 → PULL_OFFSET_MOVED（286-301 行）。
    #[test]
    fn pull_empty_queue_nonzero_offset_moves() {
        let (ctx, dir) = ctx("pull_moved");
        register_rw_topic_for_test("EmptyT", 1);
        let resp = pull_message_processor(&ctx, &pull_request("G2", "EmptyT", 0, 3));
        assert_eq!(resp.code, ResponseCode::PullOffsetMoved as i32);
        assert_eq!(resp.remark.as_deref(), Some("NO_MESSAGE_IN_QUEUE"));
        assert_eq!(resp.get_ext_field("nextBeginOffset"), Some("0"));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 捎带提交：有 COMMIT 位随拉取提交（464-471 行）；无位不提交；slave 不提交。
    #[test]
    fn pull_commit_offset_piggyback() {
        let (ctx, dir) = ctx("pull_commit");
        register_rw_topic_for_test("CT", 1);
        // 有位 → 提交 commitOffset。
        let mut flagged = pull_request("GC", "CT", 0, 0);
        flagged.set_ext_field("sysFlag", "1");
        flagged.set_ext_field("commitOffset", "7");
        let r = pull_message_processor(&ctx, &flagged);
        assert_eq!(r.code, ResponseCode::PullNotFound as i32);
        assert_eq!(query_committed_offset_for_test("GC", "CT", 0), Some(7));

        // 无位 → 不提交。
        let mut plain = pull_request("GP", "CT", 0, 0);
        plain.set_ext_field("commitOffset", "9");
        pull_message_processor(&ctx, &plain);
        assert_eq!(query_committed_offset_for_test("GP", "CT", 0), None);

        // slave → 不提交（464-467 行角色守卫）。
        set_broker_role_for_test(BrokerRole::Slave);
        let mut on_slave = pull_request("GS", "CT", 0, 0);
        on_slave.set_ext_field("sysFlag", "1");
        on_slave.set_ext_field("commitOffset", "3");
        pull_message_processor(&ctx, &on_slave);
        assert_eq!(query_committed_offset_for_test("GS", "CT", 0), None);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// null 捎带提交：`getMessage` null（shutdown/不可读）时仍先落
    /// commitOffset 再回 SYSTEM_ERROR（PullMessageProcessor.java:459-471 行
    /// fall-through：459-462 行置错码，464-471 行捎带提交照常执行）。
    #[test]
    fn pull_null_get_message_still_commits_offset() {
        let (ctx, dir) = ctx("pull_nullcommit");
        register_rw_topic_for_test("NCT", 1);
        // 关停 store → `get_message_with_filter` 返回 None（null 路径）。
        ctx.message_store.shutdown();
        let mut flagged = pull_request("GN", "NCT", 0, 0);
        flagged.set_ext_field("sysFlag", "1");
        flagged.set_ext_field("commitOffset", "7");
        let r = pull_message_processor(&ctx, &flagged);
        assert_eq!(r.code, ResponseCode::SystemError as i32);
        assert_eq!(r.remark.as_deref(), Some("store getMessage return null"));
        assert_eq!(
            query_committed_offset_for_test("GN", "NCT", 0),
            Some(7),
            "null 路径仍须落捎带提交（Java 464-471 行）"
        );
        // 无提交位 → 不提交（同条件守卫）。
        let mut plain = pull_request("GP", "NCT", 0, 0);
        plain.set_ext_field("commitOffset", "9");
        let r2 = pull_message_processor(&ctx, &plain);
        assert_eq!(r2.code, ResponseCode::SystemError as i32);
        assert_eq!(query_committed_offset_for_test("GP", "NCT", 0), None);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// slave 纠偏降级：slave + 未开 offsetCheckInSlave → PULL_RETRY_IMMEDIATELY
    ///（447-453 行）；打开开关 → 正常纠偏 + 事件（430-446 行）。
    #[test]
    fn pull_slave_offset_moved_downgrade() {
        let (ctx, dir) = ctx("pull_slavedown");
        register_rw_topic_for_test("ST", 1);
        set_broker_role_for_test(BrokerRole::Slave);
        let down = pull_message_processor(&ctx, &pull_request("G", "ST", 0, 5));
        assert_eq!(down.code, ResponseCode::PullRetryImmediately as i32);
        assert_eq!(down.get_ext_field("suggestWhichBrokerId"), Some("0"));

        set_offset_check_in_slave_for_test(true);
        let moved = pull_message_processor(&ctx, &pull_request("G", "ST", 0, 5));
        assert_eq!(moved.code, ResponseCode::PullOffsetMoved as i32);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// slave 读开关：slave + slaveReadEnable 开 + 命中 → SUCCESS，
    /// suggest 回订阅组归属机（266-274 行）。
    #[test]
    fn pull_slave_read_enable_suggest() {
        let (ctx, dir) = ctx("pull_slaveread");
        assert_eq!(
            send_message_processor(&ctx, &send_request("SRT", 0, b"x")).code,
            ResponseCode::Success as i32
        );
        set_broker_role_for_test(BrokerRole::Slave);
        set_slave_read_enable_for_test(true);
        let resp = pull_message_processor(&ctx, &pull_request("G", "SRT", 0, 0));
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert_eq!(resp.get_ext_field("suggestWhichBrokerId"), Some("0"));
        let _ = std::fs::remove_dir_all(dir);
    }

    // ------------------------------------------------------------------
    // B1c 订阅过滤 / 长轮询 / 查询用例
    //（PullMessageProcessor.java:152-241/409-425/550-585 行；
    // QueryMessageProcessor.java:52-166 行）
    // ------------------------------------------------------------------

    /// B1c 拉取请求构造器（订阅标志位 + 订阅表达式头，
    /// 对齐 PullMessageRequestHeader.java）。
    fn pull_with_sub(
        group: &str,
        topic: &str,
        queue_id: i32,
        queue_offset: i64,
        sys_flag: i32,
        sub: &str,
        expr: &str,
    ) -> RemotingCommand {
        let mut req = pull_request(group, topic, queue_id, queue_offset);
        req.set_ext_field("sysFlag", &sys_flag.to_string());
        req.set_ext_field("subscription", sub);
        req.set_ext_field("expressionType", expr);
        req.set_ext_field(
            "subVersion",
            &crate::common::message::now_millis().to_string(),
        );
        req
    }

    /// B1c 发送构造器（TAGS 属性随包，对齐客户端 properties 串格式）。
    fn send_with_tags(topic: &str, queue_id: i32, body: &[u8], tags: &str) -> RemotingCommand {
        let mut req = send_request(topic, queue_id, body);
        req.set_ext_field("properties", &format!("TAGS\u{1}{}", tags));
        req
    }

    /// TAG 精确过滤（152-172/239-241 行）：单 tag 只命中对应消息，
    /// `*` 全过，`A||C` 多值命中两条。
    #[test]
    fn pull_tag_filter_exact() {
        let (ctx, dir) = ctx("tagfilter");
        for (i, tag) in ["TagA", "TagB", "TagC"].iter().enumerate() {
            let r = send_message_processor(
                &ctx,
                &send_with_tags("FT", 0, format!("m{}", i).as_bytes(), tag),
            );
            assert_eq!(r.code, ResponseCode::Success as i32, "{:?}", r.remark);
        }
        // 单 tag
        let one = pull_message_processor(&ctx, &pull_with_sub("G", "FT", 0, 0, 4, "TagA", "TAG"));
        assert_eq!(one.code, ResponseCode::Success as i32, "{:?}", one.remark);
        assert_eq!(one.get_ext_field("msgCount"), Some("1"));
        assert_eq!(one.get_ext_field("nextBeginOffset"), Some("3"));
        let body = one.body.expect("过滤命中必须带体");
        let len = i32::from_be_bytes(body[0..4].try_into().unwrap()) as usize;
        let dm = crate::common::message::MessageDecoder::decode(&body[..len]).unwrap();
        assert_eq!(dm.body, b"m0");
        // 全订阅
        let all = pull_message_processor(&ctx, &pull_with_sub("G", "FT", 0, 0, 4, "*", "TAG"));
        assert_eq!(all.code, ResponseCode::Success as i32);
        assert_eq!(all.get_ext_field("msgCount"), Some("3"));
        // 多值
        let multi =
            pull_message_processor(&ctx, &pull_with_sub("G", "FT", 0, 0, 4, "TagA||TagC", "TAG"));
        assert_eq!(multi.code, ResponseCode::Success as i32);
        assert_eq!(multi.get_ext_field("msgCount"), Some("2"));
        // 无命中 → PULL_RETRY_IMMEDIATELY（NO_MATCHED_MESSAGE，304 行）
        let none =
            pull_message_processor(&ctx, &pull_with_sub("G", "FT", 0, 0, 4, "TagZ", "TAG"));
        assert_eq!(none.code, ResponseCode::PullRetryImmediately as i32);
        assert_eq!(none.remark.as_deref(), Some("NO_MATCHED_MESSAGE"));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 订阅解析失败（166-172 行）：未知表达式类型 → SUBSCRIPTION_PARSE_FAILED。
    #[test]
    fn pull_subscription_parse_failed() {
        let (ctx, dir) = ctx("subparse");
        register_rw_topic_for_test("PT", 1);
        let resp = pull_message_processor(&ctx, &pull_with_sub("G", "PT", 0, 0, 4, "x", "WAT"));
        assert_eq!(resp.code, ResponseCode::SubscriptionParseFailed as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("parse the consumer's subscription failed")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SQL92 门控（223-228 行）：关闭 `enablePropertyFilter` →
    /// SYSTEM_ERROR + 原文 remark。
    #[test]
    fn pull_sql92_gate_disabled() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("sql92gate");
        register_rw_topic_for_test("PT", 1);
        // 中文注释：`Drop` 即恢复旧值，断言失败 panic/早返亦恢复；
        // `PullMessageProcessor` 223-228 行门控读 `enablePropertyFilter`，
        // 入口 `ctx()` 复位为 Java 默认 false（BrokerConfig.java:149），此处为出口 hygiene。
        let _restore = RestorePropertyFilter(ENABLE_PROPERTY_FILTER.load(Ordering::Relaxed));
        set_enable_property_filter_for_test(false);
        let resp = pull_message_processor(&ctx, &pull_with_sub("G", "PT", 0, 0, 4, "a > 1", "SQL92"));
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The broker does not support consumer to filter message by SQL92")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SQL92 求值（230-237 行 `ExpressionMessageFilter#isMatchedByCommitLog` +
    /// `filter.rs#compile/evaluate`，canonical 4.9.2）：命中各一例。
    /// 命中 `a > 5`（a=10）→ SUCCESS 且仅一条；不命中（a=1）→ NO_MATCHED_MESSAGE。
    #[test]
    fn pull_sql92_evaluates_hit_and_miss() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("sql92eval");
        // 中文注释：SQL92 求值走 223-228 行门控之后的路径，
        // 显式开 `enablePropertyFilter`（Java 默认 false，BrokerConfig.java:149）。
        let _restore = RestorePropertyFilter(ENABLE_PROPERTY_FILTER.load(Ordering::Relaxed));
        set_enable_property_filter_for_test(true);
        // 属性串格式 `k\u{1}v`（见 parse_property_string）。
        let mut r1 = send_request("QT", 0, b"hit");
        r1.set_ext_field("properties", "a\u{1}10");
        assert_eq!(send_message_processor(&ctx, &r1).code, ResponseCode::Success as i32);
        let mut r2 = send_request("QT", 0, b"miss");
        r2.set_ext_field("properties", "a\u{1}1");
        assert_eq!(send_message_processor(&ctx, &r2).code, ResponseCode::Success as i32);
        // 命中：仅 a=10 一条。
        let hit = pull_message_processor(&ctx, &pull_with_sub("G", "QT", 0, 0, 4, "a > 5", "SQL92"));
        assert_eq!(hit.code, ResponseCode::Success as i32, "{:?}", hit.remark);
        assert_eq!(hit.get_ext_field("msgCount"), Some("1"));
        let body = hit.body.expect("命中必须带体");
        let len = i32::from_be_bytes(body[0..4].try_into().unwrap()) as usize;
        let dm = crate::common::message::MessageDecoder::decode(&body[..len]).unwrap();
        assert_eq!(dm.body, b"hit");
        // 不命中：阈值抬高后全滤掉 → PULL_RETRY_IMMEDIATELY。
        let miss = pull_message_processor(&ctx, &pull_with_sub("G", "QT", 0, 0, 4, "a > 100", "SQL92"));
        assert_eq!(miss.code, ResponseCode::PullRetryImmediately as i32);
        assert_eq!(miss.remark.as_deref(), Some("NO_MATCHED_MESSAGE"));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// SQL92 非法表达式（159-165 行 `ConsumerFilterManager#build` 编译失败）→
    /// SUBSCRIPTION_PARSE_FAILED（`PullMessageProcessor` 155-172 行 try/catch）。
    #[test]
    fn pull_sql92_invalid_expression_parse_failed() {
        let (ctx, dir) = ctx("sql92bad");
        register_rw_topic_for_test("PT", 1);
        let resp = pull_message_processor(&ctx, &pull_with_sub("G", "PT", 0, 0, 4, "a =", "SQL92"));
        assert_eq!(resp.code, ResponseCode::SubscriptionParseFailed as i32);
        assert!(resp.remark.is_some());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// `%RETRY%` 重试直通（`ExpressionForRetryMessageFilter#isMatchedByCommitLog`，
    /// canonical 4.9.2 + `BrokerConfig#filterSupportRetry` 默认 false）：
    /// 关时重试主题不做过滤直接匹配；开时按同一表达式求值。
    #[test]
    fn pull_sql92_retry_topic_respects_filter_support_retry() {
        let (ctx, dir) = ctx("sql92retry");
        // 中文注释：SQL92 直通/求值两条均过 223-228 行门控，
        // 显式开 `enablePropertyFilter`（Java 默认 false，BrokerConfig.java:149）。
        let _restore = RestorePropertyFilter(ENABLE_PROPERTY_FILTER.load(Ordering::Relaxed));
        set_enable_property_filter_for_test(true);
        let mut req = send_request("%RETRY%G", 0, b"retry-msg");
        req.set_ext_field("properties", "a\u{1}1");
        assert_eq!(send_message_processor(&ctx, &req).code, ResponseCode::Success as i32);
        let pull = || pull_with_sub("G", "%RETRY%G", 0, 0, 4, "a > 5", "SQL92");
        // 默认关：a=1 本不命中，但重试直通 → SUCCESS。
        let bypass = pull_message_processor(&ctx, &pull());
        assert_eq!(bypass.code, ResponseCode::Success as i32, "{:?}", bypass.remark);
        assert_eq!(bypass.get_ext_field("msgCount"), Some("1"));
        // 开：同一表达式正常求值 → 全滤掉。
        set_filter_support_retry_for_test(true);
        let filtered = pull_message_processor(&ctx, &pull());
        assert_eq!(filtered.code, ResponseCode::PullRetryImmediately as i32);
        assert_eq!(filtered.remark.as_deref(), Some("NO_MATCHED_MESSAGE"));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 无订阅标志 SQL92 快照校验（205-219 行）：无数据 → FILTER_DATA_NOT_EXIST；
    /// 陈旧 → FILTER_DATA_NOT_LATEST；最新 → 编译求值（空队列仍 PULL_NOT_FOUND）。
    #[test]
    fn pull_sql92_filter_data_version_checks() {
        let (ctx, dir) = ctx("sql92ver");
        // 中文注释：r3 腿（最新版本 → 编译求值）走 223-228 行门控，
        // 显式开 `enablePropertyFilter`（Java 默认 false，BrokerConfig.java:149）。
        let _restore = RestorePropertyFilter(ENABLE_PROPERTY_FILTER.load(Ordering::Relaxed));
        set_enable_property_filter_for_test(true);
        register_rw_topic_for_test("QT", 1);
        register_consumer_subscription_for_test("GQ", "QT", "a > 1", "SQL92", 100);
        let mut req = pull_request("GQ", "QT", 0, 0);
        req.set_ext_field("subVersion", "100");
        let r = pull_message_processor(&ctx, &req);
        assert_eq!(r.code, ResponseCode::FilterDataNotExist as i32);
        assert_eq!(
            r.remark.as_deref(),
            Some("The broker's consumer filter data is not exist!Your expression may be wrong!")
        );
        register_consumer_filter_for_test("QT", "GQ", 50);
        let mut req2 = pull_request("GQ", "QT", 0, 0);
        req2.set_ext_field("subVersion", "100");
        let r2 = pull_message_processor(&ctx, &req2);
        assert_eq!(r2.code, ResponseCode::FilterDataNotLatest as i32);
        assert_eq!(
            r2.remark.as_deref(),
            Some("the consumer's consumer filter data not latest")
        );
        register_consumer_filter_for_test("QT", "GQ", 100);
        let mut req3 = pull_request("GQ", "QT", 0, 0);
        req3.set_ext_field("subVersion", "100");
        let r3 = pull_message_processor(&ctx, &req3);
        assert_eq!(r3.code, ResponseCode::PullNotFound as i32);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 无订阅标志服务端订阅版本校验（198-204 行）：
    /// 服务端版本落后于请求 → SUBSCRIPTION_NOT_LATEST。
    #[test]
    fn pull_subscription_not_latest() {
        let (ctx, dir) = ctx("sublatest");
        register_rw_topic_for_test("QT", 1);
        register_consumer_subscription_for_test("GN", "QT", "*", "TAG", 100);
        let mut req = pull_request("GN", "QT", 0, 0);
        req.set_ext_field("subVersion", "200");
        let r = pull_message_processor(&ctx, &req);
        assert_eq!(r.code, ResponseCode::SubscriptionNotLatest as i32);
        assert_eq!(
            r.remark.as_deref(),
            Some("the consumer's subscription not latest")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 长轮询挂起 + 新消息到达唤醒（409-425/550-585 行）：
    /// 空队列挂起 → 即时 PULL_NOT_FOUND + hold 登记 → 发送新消息自动
    /// notify → outbox 收到 SUCCESS 唤醒响应。
    #[test]
    fn pull_long_polling_suspend_and_wakeup() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("hold_wakeup");
        register_rw_topic_for_test("HT", 1);
        let mut req = pull_with_sub("G", "HT", 0, 0, 6, "*", "TAG");
        req.set_ext_field("suspendTimeoutMillis", "15000");
        let resp = pull_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::PullNotFound as i32);
        assert_eq!(hold_table_len_for_test(), 1);
        assert_eq!(
            send_message_processor(&ctx, &send_request("HT", 0, b"wake-me")).code,
            ResponseCode::Success as i32
        );
        let woken = drain_hold_outbox_for_test();
        assert_eq!(woken.len(), 1);
        assert_eq!(woken[0].code, ResponseCode::Success as i32);
        assert_eq!(woken[0].get_ext_field("msgCount"), Some("1"));
        assert_eq!(hold_table_len_for_test(), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 长轮询超时唤醒（定时线程单步 `checkHoldRequest`）：
    /// 超时条目重查（仍空 → PULL_NOT_FOUND 进 outbox）。
    #[test]
    fn pull_hold_timeout_wakeup() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("hold_timeout");
        // 定时线程关断以保证确定性（显式单步覆盖超时逻辑）。
        set_hold_timer_enabled_for_test(false);
        register_rw_topic_for_test("HO", 1);
        let mut req = pull_with_sub("G", "HO", 0, 0, 6, "*", "TAG");
        req.set_ext_field("suspendTimeoutMillis", "0");
        let resp = pull_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::PullNotFound as i32);
        assert_eq!(hold_table_len_for_test(), 1);
        let expired = check_hold_timeout(&ctx);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].code, ResponseCode::PullNotFound as i32);
        assert_eq!(hold_table_len_for_test(), 0);
        let out = drain_hold_outbox_for_test();
        assert_eq!(out.len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 短轮询分支（411-415 行）：关闭 `longPollingEnable` 时挂起超时取
    /// `shortPollingTimeMills`，与 `suspendTimeoutMillis` 无关。
    #[test]
    fn pull_short_polling_timeout_branch() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("shortpoll");
        set_hold_timer_enabled_for_test(false);
        set_long_polling_enable_for_test(false);
        set_short_polling_for_test(0);
        register_rw_topic_for_test("SP", 1);
        let mut req = pull_with_sub("G", "SP", 0, 0, 6, "*", "TAG");
        req.set_ext_field("suspendTimeoutMillis", "15000");
        let resp = pull_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::PullNotFound as i32);
        assert_eq!(hold_table_len_for_test(), 1);
        // 短轮询 0ms → 立即可超时唤醒。
        let expired = check_hold_timeout(&ctx);
        assert_eq!(expired.len(), 1);
        assert_eq!(hold_table_len_for_test(), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// `executeRequestWhenWakeup` 唤醒重查直测（550-585 行，有消息 → SUCCESS）。
    #[test]
    fn execute_request_when_wakeup_returns_found() {
        let (ctx, dir) = ctx("wakeup_direct");
        assert_eq!(
            send_message_processor(&ctx, &send_request("WT", 0, b"v")).code,
            ResponseCode::Success as i32
        );
        let req = pull_with_sub("G", "WT", 0, 0, 6, "*", "TAG");
        let resp = pull_message_processor_with_suspend(&ctx, &req, false);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.get_ext_field("msgCount"), Some("1"));
        // 唤醒路径（brokerAllowSuspend=false）不重复挂起。
        assert_eq!(hold_table_len_for_test(), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// QUERY_MESSAGE 无索引回 QUERY_NOT_FOUND（`QueryMessageProcessor#queryMessage` 122-124 行）+ 响应头回填 0；
    /// uniq 改写 maxNum（`QueryMessageProcessor#queryMessage` 83-86 行 `if (isUniqueKey) maxNum = defaultQueryMaxNum;`，
    /// 线键 `MixAll#UNIQUE_MSG_QUERY_FLAG` MixAll.java:80 值 `"_UNIQUE_KEY_QUERY"`，
    /// `"true".equals(...)` 大小写敏感；改写经 `effectiveMaxNum`（cfg(test) 观测钩）断言）。
    #[test]
    fn query_message_no_index_not_found() {
        let (ctx, dir) = ctx("query_noidx");
        let end = crate::common::message::now_millis().to_string();
        let make_req = |key: &str, flag: Option<&str>| {
            let mut r = RemotingCommand::create_request(RequestCode::QueryMessage);
            r.set_ext_field("topic", "QT");
            r.set_ext_field("key", key);
            r.set_ext_field("maxNum", "64");
            r.set_ext_field("beginTimestamp", "0");
            r.set_ext_field("endTimestamp", &end);
            if let Some(v) = flag {
                r.set_ext_field("_UNIQUE_KEY_QUERY", v);
            }
            r
        };
        // 中文注释：基线无 uniq 标志 → 有效值保持请求值 64，落空回 QUERY_NOT_FOUND + 响应头 0。
        let resp = query_message_processor(&ctx, &make_req("some-key", None));
        assert_eq!(resp.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("can not find message, maybe time range not correct")
        );
        assert_eq!(resp.get_ext_field("indexLastUpdatePhyoffset"), Some("0"));
        assert_eq!(resp.get_ext_field("indexLastUpdateTimestamp"), Some("0"));
        assert_eq!(resp.get_ext_field("effectiveMaxNum"), Some("64"));

        // 中文注释：真键 + 小写 "true"（大小写敏感命中）→ 改写为默认 32（Java 83-86 行）。
        let uresp = query_message_processor(&ctx, &make_req("uniq-1", Some("true")));
        assert_eq!(uresp.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(uresp.get_ext_field("effectiveMaxNum"), Some("32"));

        // 中文注释：大小写敏感：`True`/`TRUE` 被拒（Java `"true".equals` 语义）→ 保持 64。
        for rejected in ["True", "TRUE"] {
            let r = query_message_processor(&ctx, &make_req("uniq-1", Some(rejected)));
            assert_eq!(r.code, ResponseCode::QueryNotFound as i32, "flag={}", rejected);
            assert_eq!(r.get_ext_field("effectiveMaxNum"), Some("64"), "flag={}", rejected);
        }
        // 中文注释：错键（历史桩误用的常量名）不触发改写 → 保持 64（防回归）。
        let mut wrong = make_req("uniq-1", None);
        wrong.set_ext_field("UNIQUE_MSG_QUERY_FLAG", "true");
        let wresp = query_message_processor(&ctx, &wrong);
        assert_eq!(wresp.get_ext_field("effectiveMaxNum"), Some("64"));
        assert!(!query_reject_request(), "rejectRequest 恒 false");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// VIEW_MESSAGE_BY_ID 全链路（127-166 行）：命中 SUCCESS + 可解码体；
    /// 落空 SYSTEM_ERROR + 原文 remark。
    #[test]
    fn view_message_by_id_found_and_missing() {
        let (ctx, dir) = ctx("viewbyid");
        assert_eq!(
            send_message_processor(&ctx, &send_request("VT", 0, b"view-me")).code,
            ResponseCode::Success as i32
        );
        let stored = ctx.message_store.get_message("VT", 0, 0, 10).expect("store readable in test");
        let offset = stored.msg_found_list[0].commit_log_offset;
        let mut req = RemotingCommand::create_request(RequestCode::ViewMessageById);
        req.set_ext_field("offset", &offset.to_string());
        let resp = query_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert!(resp.remark.is_none());
        let body = resp.body.expect("命中必须带消息体");
        let len = i32::from_be_bytes(body[0..4].try_into().unwrap()) as usize;
        let dm = crate::common::message::MessageDecoder::decode(&body[..len]).unwrap();
        assert_eq!(dm.body, b"view-me");

        let mut miss = RemotingCommand::create_request(RequestCode::ViewMessageById);
        miss.set_ext_field("offset", "999999999");
        let mresp = query_message_processor(&ctx, &miss);
        assert_eq!(mresp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            mresp.remark.as_deref(),
            Some("can not find message by the offset, 999999999")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 查询分发码（QueryMessageProcessor.java:52-64 行）与未知码映射。
    #[test]
    fn query_dispatch_codes_match_java() {
        assert_eq!(RequestCode::QueryMessage as i32, 12);
        assert_eq!(RequestCode::ViewMessageById as i32, 33);
        let (ctx, dir) = ctx("query_codes");
        let other = RemotingCommand::create_request(RequestCode::SendMessage);
        let resp = query_message_processor(&ctx, &other);
        assert_eq!(resp.code, ResponseCode::RequestCodeNotSupported as i32);
        let _ = std::fs::remove_dir_all(dir);
    }

    // ---- C6：hook 接线（send Before/After + sendback/pull consume + commercial）----

    struct C6SendHook {
        before: Arc<Mutex<Vec<hooks::SendMessageContext>>>,
        after: Arc<Mutex<Vec<hooks::SendMessageContext>>>,
        rewrite_props: Option<String>,
    }

    impl hooks::SendMessageHook for C6SendHook {
        fn hook_name(&self) -> &str {
            "c6-recording-send"
        }
        fn send_message_before(&self, context: &mut hooks::SendMessageContext) {
            if self.rewrite_props.is_some() {
                // 钩子改写即回写源（Java `requestHeader.setProperties(...)`）：
                // 此处追加而非覆盖，保留 build 阶段注入的 MSG_REGION/TRACE_SWITCH。
                context.msg_props = format!("{}\u{0002}HOOKED\u{0001}1", context.msg_props);
            }
            self.before.lock().unwrap().push(context.clone());
        }
        fn send_message_after(&self, context: &mut hooks::SendMessageContext) {
            self.after.lock().unwrap().push(context.clone());
        }
    }

    struct C6ConsumeHook {
        before: Arc<Mutex<Vec<hooks::ConsumeMessageContext>>>,
        after: Arc<Mutex<Vec<hooks::ConsumeMessageContext>>>,
    }

    impl hooks::ConsumeMessageHook for C6ConsumeHook {
        fn hook_name(&self) -> &str {
            "c6-recording-consume"
        }
        fn consume_message_before(&self, context: &mut hooks::ConsumeMessageContext) {
            self.before.lock().unwrap().push(context.clone());
        }
        fn consume_message_after(&self, context: &mut hooks::ConsumeMessageContext) {
            self.after.lock().unwrap().push(context.clone());
        }
    }

    /// 单条 Before（asyncProcessRequest 99-100 行）：字段刷新 + 属性回写落盘；
    /// 普通路径 After 永不分发（ReplyMessageProcessor:71 唯一调用点 quirk）。
    #[test]
    fn send_before_hook_fires_and_rewrites_props_no_after_on_plain_path() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("c6_before");
        let before = Arc::new(Mutex::new(Vec::new()));
        let after = Arc::new(Mutex::new(Vec::new()));
        hooks::register_send_message_hook(Arc::new(C6SendHook {
            before: Arc::clone(&before),
            after: Arc::clone(&after),
            rewrite_props: Some(format!("HOOKED\u{0001}1")),
        }));
        let resp = send_message_processor(&ctx, &send_request("HookT", 0, b"hook-body"));
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        let seen = before.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].producer_group, "PG_TEST");
        assert_eq!(seen[0].topic, "HookT");
        assert_eq!(seen[0].queue_id, Some(0));
        assert_eq!(seen[0].body_length, "hook-body".len() as i32);
        assert!(seen[0].msg_props.contains("MSG_REGION"));
        // 回写属性随落盘（requestHeader.setProperties 等价）。
        let got = ctx
            .message_store
            .get_message("HookT", 0, 0, 10)
            .expect("store readable in test");
        assert_eq!(
            got.msg_found_list[0].message.properties.get("HOOKED"),
            Some(&"1".to_string())
        );
        // 普通路径无 After。
        assert!(after.lock().unwrap().is_empty());
        // 响应无 transactionId（SendMessageProcessor 全文件仅三处 set*，
        // 540-542 行 msgId/queueId/queueOffset；header 声明 64-69 行 getter
        // 仅供客户端侧读取，broker 发送路径永不回填）。
        assert!(resp.get_ext_field("transactionId").is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 324 回执路径 After 分发（ReplyMessageProcessor.java:71）+ 成功 commercial
    ///（SendMessageProcessor.java:551-556：ceil(wrote/64K)*base，SEND_SUCCESS）。
    #[test]
    fn send_reply_path_dispatches_after_with_success_commercial() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("c6_after");
        set_commercial_base_count_for_test(2);
        let before = Arc::new(Mutex::new(Vec::new()));
        let after = Arc::new(Mutex::new(Vec::new()));
        hooks::register_send_message_hook(Arc::new(C6SendHook {
            before: Arc::clone(&before),
            after: Arc::clone(&after),
            rewrite_props: None,
        }));
        let req = send_request_with_code(RequestCode::SendReplyMessage, "ReplyHookT", 0, b"rh");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert_eq!(before.lock().unwrap().len(), 1);
        let done = after.lock().unwrap();
        assert_eq!(done.len(), 1);
        let msg_id = resp.get_ext_field("msgId").expect("msgId 回填");
        assert_eq!(done[0].msg_id, msg_id);
        assert_eq!(done[0].code, ResponseCode::Success as i32);
        assert_eq!(
            done[0].commercial_send_stats,
            Some(hooks::CommercialSendStats::SendSuccess)
        );
        // 小消息 wrote<64K → ceil=1 × base 2。
        assert_eq!(done[0].commercial_send_times, 2);
        assert!(done[0].commercial_send_size > 0);
        assert_eq!(done[0].commercial_owner, "");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 批量 Before 与单条同位（asyncProcessRequest 99-100 行共享 context；
    /// 批经 handlePutMessageResultFuture 同分支填充，After 永不分发）。
    #[test]
    fn send_batch_before_hook_parity_no_after() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("c6_batch_hook");
        let before = Arc::new(Mutex::new(Vec::new()));
        let after = Arc::new(Mutex::new(Vec::new()));
        hooks::register_send_message_hook(Arc::new(C6SendHook {
            before: Arc::clone(&before),
            after: Arc::clone(&after),
            rewrite_props: None,
        }));
        let mut body = encode_client_batch_item(0, b"cb1", "TAGS\u{1}TagA");
        body.extend_from_slice(&encode_client_batch_item(0, b"cb2", "TAGS\u{1}TagA"));
        let req = send_request_with_code(RequestCode::SendBatchMessage, "BatchHookT", 0, &body);
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert_eq!(before.lock().unwrap().len(), 1);
        assert_eq!(before.lock().unwrap()[0].topic, "BatchHookT");
        assert!(after.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// sendBack consume-after（SendMessageProcessor.java:121-123 + 668-679：
    /// originMsgId 非空 + 有钩子 → SEND_BACK × 1 上下文，分发 After）。
    #[test]
    fn sendback_consume_after_fires_with_origin_msg_id() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("c6_sendback_hook");
        register_subscription_group_for_test("GH", 1, 16);
        assert_eq!(
            send_message_processor(&ctx, &send_request("BackHookT", 0, b"sb")).code,
            ResponseCode::Success as i32
        );
        let stored = ctx
            .message_store
            .get_message("BackHookT", 0, 0, 10)
            .expect("store readable in test");
        let offset = stored.msg_found_list[0].commit_log_offset;
        let before = Arc::new(Mutex::new(Vec::new()));
        let after = Arc::new(Mutex::new(Vec::new()));
        hooks::register_consume_message_hook(Arc::new(C6ConsumeHook {
            before: Arc::clone(&before),
            after: Arc::clone(&after),
        }));
        let mut req = RemotingCommand::create_request(RequestCode::ConsumerSendMsgBack);
        req.set_ext_field("group", "GH");
        req.set_ext_field("offset", &offset.to_string());
        req.set_ext_field("delayLevel", "0");
        req.set_ext_field("originMsgId", "orig-1");
        req.set_ext_field("originTopic", "BackHookT");
        let resp = send_message_processor(&ctx, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert!(before.lock().unwrap().is_empty());
        let done = after.lock().unwrap();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].consumer_group, "GH");
        assert_eq!(done[0].topic, "BackHookT");
        assert_eq!(
            done[0].commercial_rcv_stats,
            Some(hooks::CommercialRcvStats::SendBack)
        );
        assert_eq!(done[0].commercial_rcv_times, 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// originMsgId 为空 → sendBack consume-after 不分发（121-122 行门控）。
    #[test]
    fn sendback_consume_after_skipped_without_origin_msg_id() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("c6_sendback_nohook");
        register_subscription_group_for_test("GN", 1, 16);
        assert_eq!(
            send_message_processor(&ctx, &send_request("BackNoHookT", 0, b"sb")).code,
            ResponseCode::Success as i32
        );
        let stored = ctx
            .message_store
            .get_message("BackNoHookT", 0, 0, 10)
            .expect("store readable in test");
        let offset = stored.msg_found_list[0].commit_log_offset;
        let after = Arc::new(Mutex::new(Vec::new()));
        hooks::register_consume_message_hook(Arc::new(C6ConsumeHook {
            before: Arc::new(Mutex::new(Vec::new())),
            after: Arc::clone(&after),
        }));
        let resp = send_message_processor(&ctx, &send_back_request("GN", offset, 0));
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        assert!(after.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 拉取 consume-before（PullMessageProcessor.java:329-368：取数后/code
    /// 映射后分发；SUCCESS → RCV_SUCCESS × msgCount4Commercial）。
    #[test]
    fn pull_consume_before_fires_with_rcv_success() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("c6_pull_hook");
        assert_eq!(
            send_message_processor(&ctx, &send_request("PullHookT", 0, b"ph")).code,
            ResponseCode::Success as i32
        );
        let before = Arc::new(Mutex::new(Vec::new()));
        hooks::register_consume_message_hook(Arc::new(C6ConsumeHook {
            before: Arc::clone(&before),
            after: Arc::new(Mutex::new(Vec::new())),
        }));
        let resp = pull_message_processor(&ctx, &pull_request("GPH", "PullHookT", 0, 0));
        assert_eq!(resp.code, ResponseCode::Success as i32, "{:?}", resp.remark);
        let seen = before.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].consumer_group, "GPH");
        assert_eq!(seen[0].topic, "PullHookT");
        assert_eq!(seen[0].queue_id, Some(0));
        assert_eq!(
            seen[0].commercial_rcv_stats,
            Some(hooks::CommercialRcvStats::RcvSuccess)
        );
        assert_eq!(seen[0].commercial_rcv_times, 1);
        assert!(seen[0].commercial_rcv_size > 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 拉取 NOT_FOUND + 首查（brokerAllowSuspend=true）→ commercial 留空仍分发
    ///（PullMessageProcessor.java:344-348：`!brokerAllowSuspend` 门控跳过）；
    /// 唤醒重查（allow=false）→ RCV_EPOLLS × 1。
    #[test]
    fn pull_consume_before_not_found_commercial_guard() {
        let _serial = test_serial_guard();
        let (ctx, dir) = ctx("c6_pull_epolls");
        // 空队列：delay 消息落 SCHEDULE，原 topic 存在但空（沿既有口径）。
        let mut dreq = send_request("EmptyHookT", 0, b"delayed");
        dreq.set_ext_field("properties", "DELAY\u{0001}2");
        assert_eq!(send_message_processor(&ctx, &dreq).code, ResponseCode::Success as i32);
        let before = Arc::new(Mutex::new(Vec::new()));
        hooks::register_consume_message_hook(Arc::new(C6ConsumeHook {
            before: Arc::clone(&before),
            after: Arc::new(Mutex::new(Vec::new())),
        }));
        let resp = pull_message_processor(&ctx, &pull_request("GPE", "EmptyHookT", 0, 0));
        assert_eq!(resp.code, ResponseCode::PullNotFound as i32);
        {
            let seen = before.lock().unwrap();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].commercial_rcv_stats, None);
            assert_eq!(seen[0].commercial_rcv_times, 0);
        }
        // 唤醒重查路径（executeRequestWhenWakeup 经 with_suspend(..., false)）。
        let resp2 = pull_message_processor_with_suspend(
            &ctx,
            &pull_request("GPE", "EmptyHookT", 0, 0),
            false,
        );
        assert_eq!(resp2.code, ResponseCode::PullNotFound as i32);
        let seen = before.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(
            seen[1].commercial_rcv_stats,
            Some(hooks::CommercialRcvStats::RcvEpolls)
        );
        assert_eq!(seen[1].commercial_rcv_times, 1);
        let _ = std::fs::remove_dir_all(dir);
    }
}
