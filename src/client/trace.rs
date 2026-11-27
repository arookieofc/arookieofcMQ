//! client trace 家族 —— 1:1 对齐 `org.apache.rocketmq.client.trace` 包
//! （tag 42df791）。
//!
//! | Rust 项 | Java 原型（`client/.../client/trace/<X>.java`） |
//! |---|---|
//! | `TraceType` | `TraceType.java:22-27`（Pub/SubBefore/SubAfter/EndTransaction） |
//! | 常量（`GROUP_NAME_PREFIX` 等） | `TraceConstants.java:23-42` |
//! | `TraceBean` | `TraceBean.java:27-...` |
//! | `TraceContext` | `TraceContext.java:28-...` |
//! | `TraceTransferBean` | `TraceTransferBean.java:21-40` |
//! | `TraceDataEncoder` | `TraceDataEncoder.java:33-...`（编 + 解码一体） |
//! | `TraceDispatcher` / `Type` | `TraceDispatcher.java:26-57` |
//! | `TraceDispatcherType` | `TraceDispatcherType.java:19-21`（tag 内无引用，形状保留） |
//! | `AsyncTraceDispatcher` | `AsyncTraceDispatcher.java:55-...` |
//! | `TraceView` | `TraceView.java:35-...`（tools 查询命令消费侧） |
//! | `SendMessageTraceHookImpl` 等 | `trace/hook/SendMessageTraceHookImpl.java` 等 |
//!
//! 未移植（tag 42df791 实测缺失或 std-only 不可达，逐项有据）：
//! - `TraceEncoder.java` / `TraceDecoder.java` / `TraceUtil.java`——
//!   tag 内 `client/...` 无此三文件（`ls-tree` + 全仓 `grep TraceUtil` 零命中），
//!   4.9.2 的编解码即 `TraceDataEncoder`（编 + 解一体），无需另设；
//! - `CheckForbiddenException.java` / `FilterMessageListener.java`——tag 内无此文件
//!   （见 `client::hook`）；
//! - `trace/hook/*OpenTracingHookImpl.java`（3 个）——依赖 `io.opentracing` API
//!   （`Tracer/buildSpan/scope`），std-only 零依赖不可达，不移植。
//!
//! AsyncTraceDispatcher 的 std-only 适配（C5 `SlaveSynchronize` /
//! D2 `run_pull_tasks` 调用方驱动先例）：Java 侧 `traceExecutor`
//! （`ThreadPoolExecutor 10/20/60s`）+ `worker` 线程（`AsyncRunnable`，5ms poll、
//! 100 条成批 `AsyncAppenderRequest`）+ `flush()` 睡眠等待排空——
//! 此处收敛为**调用方驱动**：`traceContextQueue`（`ArrayBlockingQueue 1024`）
//! 收敛为 `Mutex<VecDeque>`（同容量背压：满则 `discardCount++` + 返 false）；
//! `flush()` 同步执行“成批 → 分 topic/region 组装 → 按 `maxMessageSize` 切包 →
//! 投递记录”全链路（`sendTraceDataByMQ` 的网络发送收敛为 `dispatched` 投递记录，
//! 由 remoting 落地后接管，线格式即 `TraceTransferBean.transData` 本体）；
//! `shutdown()` 置停 + 排空（`flush` 语义与 Java `:flush` 一致）。
//!
//! DEVIATIONS（std-only，无线格式影响）：
//! - `TraceBean` 缺省 host（Java `UtilAll.ipToIPv4Str(getIP())` 本机 IP）收敛为
//!   `"127.0.0.1"`；`TraceContext.requestId`（Java `MessageClientIDSetter.createUniqID()`）
//!   复用 `message::create_uniq_id`（同源算法）；
//! - `TraceDataEncoder`：Java `String.split` 按正则切分并丢弃末尾空串——此处
//!   `java_split` 逐字复刻（仅丢末尾空串）；Java 解码越界/`NumberFormatException`/
//!   `valueOf` 非法即抛，Rust 侧跳过该记录（`decoder` 永不抛）；Java `StringBuilder`
//!   拼 null 字段得 `"null"` 字面量，Rust 空串（`bean` 字段恒有值，无 null）；
//! - `flushData` 切包阈值：Java `StringBuilder.length()`（UTF-16 码元数），
//!   Rust `String::len()`（字节数；纯 ASCII 等价，见单测）；
//! - `dispatcherId`（Java `UUID.randomUUID`）收敛为 `pid-counter` 十六进制串；
//! - `TraceDataEncoder` Pub 编码不含 `clientHost`（Java 原文同样不写，解码 `>=15`
//!   分支为前向兼容读）；SubAfter 解码 `len==8`（末尾空键被 `split` 丢弃的形状）
//!   按 Java 会 `line[7]` 越界抛错，Rust 侧守卫跳过（见单测）；
//! - `sendMessageAfter` 的 `regionId == null || !traceOn` 双门（
//!   `SendMessageTraceHookImpl.java:76-80`）逐字保留——进程内 `SendResult.region_id`
//!   缺省 `None` 即跳过，故 trace 默认零记录（与 `enableMsgTrace=false` 缺省 OFF 同果）；
//! - `ConsumeMessageTraceHookImpl#consumeMessageAfter` 的 `mqTraceContext == null`
//!   在 Java 为 NPE，Rust 侧提前返回（见偏差注记）；未知 `CONSUME_CONTEXT_TYPE`
//!   名（Java `valueOf` 抛错）收敛为 `contextCode = 0`。

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::client::hook::{
    ConsumeMessageContext, ConsumeMessageHook, EndTransactionContext, EndTransactionHook,
    SendMessageContext, SendMessageHook, CONSUME_CONTEXT_TYPE,
};
use crate::client::transaction::LocalTransactionState;
use crate::common::message::MessageType;

// ---------------------------------------------------------------------------
// TraceType —— 对齐 client/trace/TraceType.java:22-27
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.trace.TraceType`
/// （`TraceType.java:22-27`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceType {
    /// Java: `Pub`（`:23`）
    Pub,
    /// Java: `SubBefore`（`:24`）
    SubBefore,
    /// Java: `SubAfter`（`:25`）
    SubAfter,
    /// Java: `EndTransaction`（`:26`）
    EndTransaction,
}

impl TraceType {
    /// Java: `TraceType.X.name()`（编码首字段）。
    pub fn name(self) -> &'static str {
        match self {
            TraceType::Pub => "Pub",
            TraceType::SubBefore => "SubBefore",
            TraceType::SubAfter => "SubAfter",
            TraceType::EndTransaction => "EndTransaction",
        }
    }

    /// Java: 解码侧 `line[0].equals(TraceType.X.name())` 四分支。
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "Pub" => Some(TraceType::Pub),
            "SubBefore" => Some(TraceType::SubBefore),
            "SubAfter" => Some(TraceType::SubAfter),
            "EndTransaction" => Some(TraceType::EndTransaction),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// TraceConstants —— 对齐 client/trace/TraceConstants.java:23-42
// ---------------------------------------------------------------------------

/// Java: `TraceConstants.GROUP_NAME_PREFIX = "_INNER_TRACE_PRODUCER"`（`:25`）
pub const GROUP_NAME_PREFIX: &str = "_INNER_TRACE_PRODUCER";
/// Java: `TraceConstants.CONTENT_SPLITOR = (char) 1`（`:26`）
pub const CONTENT_SPLITOR: char = '\u{1}';
/// Java: `TraceConstants.FIELD_SPLITOR = (char) 2`（`:27`）
pub const FIELD_SPLITOR: char = '\u{2}';
/// Java: `TraceConstants.TRACE_INSTANCE_NAME = "PID_CLIENT_INNER_TRACE_PRODUCER"`（`:28`）
pub const TRACE_INSTANCE_NAME: &str = "PID_CLIENT_INNER_TRACE_PRODUCER";
/// Java: `TraceConstants.TRACE_TOPIC_PREFIX = SYSTEM_TOPIC_PREFIX + "TRACE_DATA_"`（`:29`）
///（`topic_validator::SYSTEM_TOPIC_PREFIX = "rmq_sys_"`，故 `"rmq_sys_TRACE_DATA_"`）
pub const TRACE_TOPIC_PREFIX: &str = "rmq_sys_TRACE_DATA_";
/// Java: `TraceConstants.TO_PREFIX = "To_"`（`:30`，opentracing 侧用，形状保留）
pub const TO_PREFIX: &str = "To_";
/// Java: `TraceConstants.FROM_PREFIX = "From_"`（`:31`，同上）
pub const FROM_PREFIX: &str = "From_";
/// Java: `TraceConstants.END_TRANSACTION = "EndTransaction"`（`:32`）
pub const END_TRANSACTION: &str = "EndTransaction";
/// Java: `ROCKETMQ_SERVICE = "rocketmq"`（`:33`，opentracing span 键，形状保留）
pub const ROCKETMQ_SERVICE: &str = "rocketmq";
/// Java: `ROCKETMQ_SUCCESS = "rocketmq.success"`（`:34`）
pub const ROCKETMQ_SUCCESS: &str = "rocketmq.success";
/// Java: `ROCKETMQ_TAGS = "rocketmq.tags"`（`:35`）
pub const ROCKETMQ_TAGS: &str = "rocketmq.tags";
/// Java: `ROCKETMQ_KEYS = "rocketmq.keys"`（`:36`）
pub const ROCKETMQ_KEYS: &str = "rocketmq.keys";
/// Java: `ROCKETMQ_SOTRE_HOST = "rocketmq.store_host"`（`:37`，原文 `SOTRE` 拼写沿用）
pub const ROCKETMQ_SOTRE_HOST: &str = "rocketmq.store_host";
/// Java: `ROCKETMQ_BODY_LENGTH = "rocketmq.body_length"`（`:38`）
pub const ROCKETMQ_BODY_LENGTH: &str = "rocketmq.body_length";
/// Java: `ROCKETMQ_MSG_ID = "rocketmq.mgs_id"`（`:39`，原文 `mgs` 拼写沿用）
pub const ROCKETMQ_MSG_ID: &str = "rocketmq.mgs_id";
/// Java: `ROCKETMQ_MSG_TYPE = "rocketmq.mgs_type"`（`:40`）
pub const ROCKETMQ_MSG_TYPE: &str = "rocketmq.mgs_type";
/// Java: `ROCKETMQ_REGION_ID = "rocketmq.region_id"`（`:41`）
pub const ROCKETMQ_REGION_ID: &str = "rocketmq.region_id";
/// Java: `ROCKETMQ_TRANSACTION_ID = "rocketmq.transaction_id"`（`:42`，文件末）
pub const ROCKETMQ_TRANSACTION_ID: &str = "rocketmq.transaction_id";
/// Java: `ROCKETMQ_TRANSACTION_STATE = "rocketmq.transaction_state"`（同上续行）
pub const ROCKETMQ_TRANSACTION_STATE: &str = "rocketmq.transaction_state";
/// Java: `ROCKETMQ_IS_FROM_TRANSACTION_CHECK = "rocketmq.is_from_transaction_check"`
pub const ROCKETMQ_IS_FROM_TRANSACTION_CHECK: &str = "rocketmq.is_from_transaction_check";
/// Java: `ROCKETMQ_RETRY_TIMERS = "rocketmq.retry_times"`（原文 `TIMERS` 拼写沿用）
pub const ROCKETMQ_RETRY_TIMERS: &str = "rocketmq.retry_times";

/// Java: 缺省 trace topic（`AsyncTraceDispatcher.java:92-96`：
/// `traceTopicName` 为空则 `TopicValidator.RMQ_SYS_TRACE_TOPIC`）。
pub const DEFAULT_TRACE_TOPIC: &str = crate::common::topic_validator::RMQ_SYS_TRACE_TOPIC;

// ---------------------------------------------------------------------------
// TraceBean —— 对齐 client/trace/TraceBean.java:27-...
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.trace.TraceBean`（`TraceBean.java:27-...`）。
#[derive(Debug, Clone, PartialEq)]
pub struct TraceBean {
    /// Java: `topic`（`:30`，缺省 `""`）
    pub topic: String,
    /// Java: `msgId`（`:31`）
    pub msg_id: String,
    /// Java: `offsetMsgId`（`:32`）
    pub offset_msg_id: String,
    /// Java: `tags`（`:33`）
    pub tags: String,
    /// Java: `keys`（`:34`）
    pub keys: String,
    /// Java: `storeHost`（`:35`，缺省本机 IP；此处 `"127.0.0.1"`，见模块头偏差）
    pub store_host: String,
    /// Java: `clientHost`（`:36`，同上）
    pub client_host: String,
    /// Java: `storeTime`（`:37`）
    pub store_time: i64,
    /// Java: `retryTimes`（`:38`）
    pub retry_times: i32,
    /// Java: `bodyLength`（`:39`）
    pub body_length: i32,
    /// Java: `msgType`（`:40`；Java 可 null，此处缺省 `NormalMsg`，见偏差注记）
    pub msg_type: MessageType,
    /// Java: `transactionState`（`:41`；Java 可 null，此处缺省 `Unknow`）
    pub transaction_state: LocalTransactionState,
    /// Java: `transactionId`（`:42`）
    pub transaction_id: String,
    /// Java: `fromTransactionCheck`（`:43`）
    pub from_transaction_check: bool,
}

impl Default for TraceBean {
    fn default() -> Self {
        Self {
            topic: String::new(),
            msg_id: String::new(),
            offset_msg_id: String::new(),
            tags: String::new(),
            keys: String::new(),
            // Java: `LOCAL_ADDRESS = UtilAll.ipToIPv4Str(UtilAll.getIP())`（`:29`）
            store_host: "127.0.0.1".to_string(),
            client_host: "127.0.0.1".to_string(),
            store_time: 0,
            retry_times: 0,
            body_length: 0,
            msg_type: MessageType::NormalMsg,
            transaction_state: LocalTransactionState::Unknow,
            transaction_id: String::new(),
            from_transaction_check: false,
        }
    }
}

// ---------------------------------------------------------------------------
// TraceContext —— 对齐 client/trace/TraceContext.java:28-...
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.trace.TraceContext`
/// （`TraceContext.java:28-...`，`Comparable` 按 `timeStamp` 差比较）。
#[derive(Debug, Clone, PartialEq)]
pub struct TraceContext {
    /// Java: `traceType`（`:30`）
    pub trace_type: TraceType,
    /// Java: `timeStamp`（`:31`，缺省 `currentTimeMillis()`）
    pub time_stamp: i64,
    /// Java: `regionId`（`:32`，缺省 `""`）
    pub region_id: String,
    /// Java: `regionName`（`:33`，缺省 `""`）
    pub region_name: String,
    /// Java: `groupName`（`:34`，缺省 `""`）
    pub group_name: String,
    /// Java: `costTime`（`:35`，缺省 0）
    pub cost_time: i32,
    /// Java: `isSuccess`（`:36`，缺省 true）
    pub success: bool,
    /// Java: `requestId`（`:37`，缺省 `createUniqID()`；此处 `create_uniq_id`）
    pub request_id: String,
    /// Java: `contextCode`（`:38`，缺省 0）
    pub context_code: i32,
    /// Java: `traceBeans`（`:39`；Java 可 null，此处空 Vec）
    pub trace_beans: Vec<TraceBean>,
}

impl TraceContext {
    /// 缺省装配（Java 各字段初值口径，见上行注）。
    pub fn new(trace_type: TraceType) -> Self {
        Self {
            trace_type,
            time_stamp: now_millis(),
            region_id: String::new(),
            region_name: String::new(),
            group_name: String::new(),
            cost_time: 0,
            success: true,
            request_id: crate::common::message::create_uniq_id(),
            context_code: 0,
            trace_beans: Vec::new(),
        }
    }

    /// Java: `compareTo`（`TraceContext.java:compareTo`，`(int)(timeStamp - o.timeStamp)`，
    /// 差值截断为 int 的回绕 quirk 此处不复刻——`Ord` 按全精度比较并文档至此）。
    pub fn compare_to(&self, other: &TraceContext) -> std::cmp::Ordering {
        self.time_stamp.cmp(&other.time_stamp)
    }
}

fn now_millis() -> i64 {
    crate::client::process_queue::now_millis()
}

// ---------------------------------------------------------------------------
// TraceTransferBean —— 对齐 client/trace/TraceTransferBean.java:21-40
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.trace.TraceTransferBean`
/// （`TraceTransferBean.java:21-40`：`transData` + `transKey`）。
#[derive(Debug, Clone, Default)]
pub struct TraceTransferBean {
    /// Java: `transData`（`:27`）
    pub trans_data: String,
    /// Java: `transKey`（`:28`，`HashSet`）
    pub trans_key: HashSet<String>,
}

// ---------------------------------------------------------------------------
// AccessChannel —— 对齐 org.apache.rocketmq.client.AccessChannel
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.AccessChannel`
/// （`AccessChannel.java:21-33`）：`LOCAL` / `CLOUD`。
/// CLOUD 形态下 trace topic 按 `TRACE_TOPIC_PREFIX + regionId` 改写
/// （`AsyncTraceDispatcher.java:sendTraceDataByMQ`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessChannel {
    /// Java: `LOCAL`（`:26`）
    Local,
    /// Java: `CLOUD`（`:30`）
    Cloud,
}

// ---------------------------------------------------------------------------
// TraceDataEncoder —— 对齐 client/trace/TraceDataEncoder.java:33-...
// ---------------------------------------------------------------------------

/// Java: `String.split` 语义（正则切分 + 丢弃末尾空串）：trace 编码以分隔符结尾，
/// 末尾空段恒被丢弃；Rust 侧逐字复刻（中间空串保留）。
fn java_split(s: &str, sep: char) -> Vec<&str> {
    let mut parts: Vec<&str> = s.split(sep).collect();
    while parts.last().map(|p| p.is_empty()).unwrap_or(false) {
        parts.pop();
    }
    parts
}

fn parse_i64(s: &str) -> Option<i64> {
    s.parse::<i64>().ok()
}

fn parse_i32(s: &str) -> Option<i32> {
    s.parse::<i32>().ok()
}

fn parse_bool(s: &str) -> bool {
    // Java: `Boolean.parseBoolean`（仅 "true" 大小写不敏感为 true）。
    s.eq_ignore_ascii_case("true")
}

fn parse_transaction_state(s: &str) -> Option<LocalTransactionState> {
    // Java: `LocalTransactionState.valueOf(line[11])`（`EndTransaction` 分支）。
    match s {
        "COMMIT_MESSAGE" => Some(LocalTransactionState::CommitMessage),
        "ROLLBACK_MESSAGE" => Some(LocalTransactionState::RollbackMessage),
        "UNKNOW" => Some(LocalTransactionState::Unknow),
        _ => None,
    }
}

/// Java: `org.apache.rocketmq.client.trace.TraceDataEncoder`
/// （`TraceDataEncoder.java:33-...`）：`decoderFromTraceDataString` +
/// `encoderFromContextBean` 一体（4.9.2 无独立 `TraceEncoder/TraceDecoder`，
/// 见模块头）。
pub struct TraceDataEncoder;

impl TraceDataEncoder {
    /// Java: `decoderFromTraceDataString(traceData)`（约 `:43-158`）——四分支
    /// 逐字对齐（含 Pub 13/14/15+ 字段三档兼容、`SubAfter` 6/7/9 档兼容）。
    /// 空输入返空表（Java `:45-48`）；任一记录缺字段/数字非法/枚举未知即跳过
    /// （Java 抛错，Rust 跳过，见模块头偏差）。
    pub fn decoder_from_trace_data_string(trace_data: &str) -> Vec<TraceContext> {
        let mut out = Vec::new();
        if trace_data.is_empty() {
            return out;
        }
        for context in java_split(trace_data, FIELD_SPLITOR) {
            if let Some(ctx) = Self::decode_one(java_split(context, CONTENT_SPLITOR)) {
                out.push(ctx);
            }
        }
        out
    }

    fn decode_one(line: Vec<&str>) -> Option<TraceContext> {
        match line.first().copied() {
            Some("Pub") => {
                // Java Pub 分支：line[0..11] 固定 + 13/14/15+ 三档。
                if line.len() < 13 {
                    return None;
                }
                let mut ctx = TraceContext::new(TraceType::Pub);
                ctx.time_stamp = parse_i64(line[1])?;
                ctx.region_id = line[2].to_string();
                ctx.group_name = line[3].to_string();
                let mut bean = TraceBean::default();
                bean.topic = line[4].to_string();
                bean.msg_id = line[5].to_string();
                bean.tags = line[6].to_string();
                bean.keys = line[7].to_string();
                bean.store_host = line[8].to_string();
                bean.body_length = parse_i32(line[9])?;
                ctx.cost_time = parse_i32(line[10])?;
                bean.msg_type = MessageType::from_ordinal(line[11].parse::<usize>().ok()?)?;
                if line.len() == 13 {
                    // Java: 旧版（无 offsetMsgId）。
                    ctx.success = parse_bool(line[12]);
                } else if line.len() == 14 {
                    bean.offset_msg_id = line[12].to_string();
                    ctx.success = parse_bool(line[13]);
                } else {
                    // Java: `line.length >= 15`（offset + success + clientHost）。
                    bean.offset_msg_id = line[12].to_string();
                    ctx.success = parse_bool(line[13]);
                    bean.client_host = line[14].to_string();
                }
                ctx.trace_beans.push(bean);
                Some(ctx)
            }
            Some("SubBefore") => {
                if line.len() < 8 {
                    return None;
                }
                let mut ctx = TraceContext::new(TraceType::SubBefore);
                ctx.time_stamp = parse_i64(line[1])?;
                ctx.region_id = line[2].to_string();
                ctx.group_name = line[3].to_string();
                ctx.request_id = line[4].to_string();
                let mut bean = TraceBean::default();
                bean.msg_id = line[5].to_string();
                bean.retry_times = parse_i32(line[6])?;
                bean.keys = line[7].to_string();
                ctx.trace_beans.push(bean);
                Some(ctx)
            }
            Some("SubAfter") => {
                // Java SubAfter 分支：6 档基础 + 7 档 contextCode + 9 档 ts/group。
                if line.len() < 6 {
                    return None;
                }
                let mut ctx = TraceContext::new(TraceType::SubAfter);
                ctx.request_id = line[1].to_string();
                let mut bean = TraceBean::default();
                bean.msg_id = line[2].to_string();
                bean.keys = line[5].to_string();
                ctx.trace_beans.push(bean);
                ctx.cost_time = parse_i32(line[3])?;
                ctx.success = parse_bool(line[4]);
                if line.len() >= 7 {
                    ctx.context_code = parse_i32(line[6])?;
                }
                if line.len() >= 9 {
                    ctx.time_stamp = parse_i64(line[7])?;
                    ctx.group_name = line[8].to_string();
                }
                Some(ctx)
            }
            Some("EndTransaction") => {
                if line.len() < 13 {
                    return None;
                }
                let mut ctx = TraceContext::new(TraceType::EndTransaction);
                ctx.time_stamp = parse_i64(line[1])?;
                ctx.region_id = line[2].to_string();
                ctx.group_name = line[3].to_string();
                let mut bean = TraceBean::default();
                bean.topic = line[4].to_string();
                bean.msg_id = line[5].to_string();
                bean.tags = line[6].to_string();
                bean.keys = line[7].to_string();
                bean.store_host = line[8].to_string();
                bean.msg_type = MessageType::from_ordinal(line[9].parse::<usize>().ok()?)?;
                bean.transaction_id = line[10].to_string();
                bean.transaction_state = parse_transaction_state(line[11])?;
                bean.from_transaction_check = parse_bool(line[12]);
                ctx.trace_beans.push(bean);
                Some(ctx)
            }
            _ => None,
        }
    }

    /// Java: `encoderFromContextBean(ctx)`（约 `:166-...`）——四分支字段序逐字对齐，
    /// 每条记录以 `FIELD_SPLITOR` 结尾；`transKey` 取各 bean `msgId` +
    /// 非空 `keys`（Java `:transKey` 组装段）。
    /// `ctx == null` 返 null（Java）→ 此处 `None`。
    pub fn encoder_from_context_bean(ctx: &TraceContext) -> Option<TraceTransferBean> {
        let mut transfer = TraceTransferBean::default();
        let mut sb = String::with_capacity(256);
        let c = CONTENT_SPLITOR;
        let f = FIELD_SPLITOR;
        match ctx.trace_type {
            TraceType::Pub => {
                let bean = ctx.trace_beans.first()?;
                sb.push_str(&format!(
                    "{c1}{c}{c2}{c}{c3}{c}{c4}{c}{c5}{c}{c6}{c}{c7}{c}{c8}{c}{c9}{c}{c10}{c}{c11}{c}{c12}{c}{c13}{c}{c14}{f}",
                    c1 = ctx.trace_type.name(),
                    c2 = ctx.time_stamp,
                    c3 = ctx.region_id,
                    c4 = ctx.group_name,
                    c5 = bean.topic,
                    c6 = bean.msg_id,
                    c7 = bean.tags,
                    c8 = bean.keys,
                    c9 = bean.store_host,
                    c10 = bean.body_length,
                    c11 = ctx.cost_time,
                    c12 = bean.msg_type.ordinal(),
                    c13 = bean.offset_msg_id,
                    c14 = ctx.success,
                    c = c,
                    f = f,
                ));
            }
            TraceType::SubBefore => {
                for bean in &ctx.trace_beans {
                    sb.push_str(&format!(
                        "{c1}{c}{c2}{c}{c3}{c}{c4}{c}{c5}{c}{c6}{c}{c7}{c}{c8}{f}",
                        c1 = ctx.trace_type.name(),
                        c2 = ctx.time_stamp,
                        c3 = ctx.region_id,
                        c4 = ctx.group_name,
                        c5 = ctx.request_id,
                        c6 = bean.msg_id,
                        c7 = bean.retry_times,
                        c8 = bean.keys,
                        c = c,
                        f = f,
                    ));
                }
            }
            TraceType::SubAfter => {
                for bean in &ctx.trace_beans {
                    sb.push_str(&format!(
                        "{c1}{c}{c2}{c}{c3}{c}{c4}{c}{c5}{c}{c6}{c}{c7}{c}{c8}{c}{c9}{f}",
                        c1 = ctx.trace_type.name(),
                        c2 = ctx.request_id,
                        c3 = bean.msg_id,
                        c4 = ctx.cost_time,
                        c5 = ctx.success,
                        c6 = bean.keys,
                        c7 = ctx.context_code,
                        c8 = ctx.time_stamp,
                        c9 = ctx.group_name,
                        c = c,
                        f = f,
                    ));
                }
            }
            TraceType::EndTransaction => {
                let bean = ctx.trace_beans.first()?;
                sb.push_str(&format!(
                    "{c1}{c}{c2}{c}{c3}{c}{c4}{c}{c5}{c}{c6}{c}{c7}{c}{c8}{c}{c9}{c}{c10}{c}{c11}{c}{c12}{c}{c13}{f}",
                    c1 = ctx.trace_type.name(),
                    c2 = ctx.time_stamp,
                    c3 = ctx.region_id,
                    c4 = ctx.group_name,
                    c5 = bean.topic,
                    c6 = bean.msg_id,
                    c7 = bean.tags,
                    c8 = bean.keys,
                    c9 = bean.store_host,
                    c10 = bean.msg_type.ordinal(),
                    c11 = bean.transaction_id,
                    c12 = match bean.transaction_state {
                        LocalTransactionState::CommitMessage => "COMMIT_MESSAGE",
                        LocalTransactionState::RollbackMessage => "ROLLBACK_MESSAGE",
                        LocalTransactionState::Unknow => "UNKNOW",
                    },
                    c13 = bean.from_transaction_check,
                    c = c,
                    f = f,
                ));
            }
        }
        transfer.trans_data = sb;
        for bean in &ctx.trace_beans {
            transfer.trans_key.insert(bean.msg_id.clone());
            if !bean.keys.is_empty() {
                transfer.trans_key.insert(bean.keys.clone());
            }
        }
        Some(transfer)
    }
}

// ---------------------------------------------------------------------------
// TraceDispatcher —— 对齐 client/trace/TraceDispatcher.java:26-57
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.trace.TraceDispatcher.Type`
/// （`TraceDispatcher.java:29-32`）：`PRODUCE` / `CONSUME`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatcherType {
    /// Java: `PRODUCE`（`:30`）
    Produce,
    /// Java: `CONSUME`（`:31`）
    Consume,
}

impl DispatcherType {
    /// Java: 枚举 `name()`（`genGroupNameForTrace` 拼 trace 生产者组名用）。
    pub fn name(self) -> &'static str {
        match self {
            DispatcherType::Produce => "PRODUCE",
            DispatcherType::Consume => "CONSUME",
        }
    }
}

/// Java: `org.apache.rocketmq.client.trace.TraceDispatcher`
/// （`TraceDispatcher.java:26-57`）：`start` / `append` / `flush` / `shutdown`。
/// `start` 抛 `MQClientException` → `Result<(), String>`；
/// `flush` 抛 `IOException` → `Result<(), String>`。
pub trait TraceDispatcher: Send + Sync {
    /// Java: `start(nameSrvAddr, accessChannel)`（`:37`）
    fn start(&self, name_srv_addr: &str, access_channel: AccessChannel) -> Result<(), String>;
    /// Java: `append(ctx)`（`:43`）
    fn append(&self, ctx: TraceContext) -> bool;
    /// Java: `flush()`（`:48`）
    fn flush(&self) -> Result<(), String>;
    /// Java: `shutdown()`（`:53`）
    fn shutdown(&self);
}

/// Java: `org.apache.rocketmq.client.trace.TraceDispatcherType`
/// （`TraceDispatcherType.java:19-21`）：`PRODUCER` / `CONSUMER`
/// （tag 内无引用，形状保留）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceDispatcherType {
    /// Java: `PRODUCER`（`:20`）
    Producer,
    /// Java: `CONSUMER`（`:21`）
    Consumer,
}

// ---------------------------------------------------------------------------
// AsyncTraceDispatcher —— 对齐 client/trace/AsyncTraceDispatcher.java:55-...
// ---------------------------------------------------------------------------

/// Java: `AsyncTraceDispatcher` 队列/批量常量（`:queueSize=2048` 为 appender 侧；
/// `traceContextQueue` 容量 1024（`:91`）；`batchSize=100`（`:batchSize`）；
/// `maxMsgSize=128000`（`:85`，`getMaxMessageSize() - 10*1000` 下发口）。
pub const TRACE_QUEUE_CAPACITY: usize = 1024;
/// Java: `batchSize = 100`（`AsyncTraceDispatcher.java:83`）
pub const TRACE_BATCH_SIZE: usize = 100;
/// Java: `maxMsgSize = 128000`（`:85`）
pub const TRACE_MAX_MSG_SIZE: usize = 128_000;
/// Java: `traceProducer.setMaxMessageSize(maxMsgSize - 10 * 1000)`（`:164`），
/// 即 `128000 - 10000 = 118000`；`flushData :341` 按
/// `buffer.length() >= traceProducer.getMaxMessageSize()` 切包，故切包阈值为此值。
pub const TRACE_FLUSH_MAX_MSG_SIZE: usize = TRACE_MAX_MSG_SIZE - 10 * 1000;

/// `flush()` 投递记录（`sendTraceDataByMQ` 的 std-only stand-in：
/// 线格式即 `TraceTransferBean.transData` 本体，`topic/region/data/keys`
/// 四件套与 Java `new Message(traceTopic, data.getBytes()) + setKeys(keySet)`
/// 对应，网络发送由 remoting 落地后接管）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchedBatch {
    /// Java: `sendTraceDataByMQ(..., dataTopic, regionId)` 的 topic
    /// （LOCAL 形态 `traceTopicName`，CLOUD 形态 `TRACE_TOPIC_PREFIX + region`）。
    pub topic: String,
    /// Java: `regionId`（LOCAL 形态为空串）。
    pub region: String,
    /// Java: `data`（`buffer.toString()` 切包结果）。
    pub data: String,
    /// Java: `keySet`（`msgId + keys` 并集；此处排序去重后有序）。
    pub keys: Vec<String>,
}

static DISPATCHER_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Java: `org.apache.rocketmq.client.trace.AsyncTraceDispatcher`
/// （`AsyncTraceDispatcher.java:55-...`），调用方驱动适配见模块头。
pub struct AsyncTraceDispatcher {
    /// Java: `group`（`:95`，`genGroupNameForTrace` 组名源）
    group: String,
    /// Java: `type`（`:96`）
    dispatcher_type: DispatcherType,
    /// Java: `traceTopicName`（`:98`，缺省 `RMQ_SYS_TRACE_TOPIC`）
    trace_topic_name: Mutex<String>,
    /// Java: `accessChannel`（`:99`，缺省 `LOCAL`）
    access_channel: Mutex<AccessChannel>,
    /// Java: `traceContextQueue`（`:91`，`ArrayBlockingQueue 1024`）→ `VecDeque`
    trace_context_queue: Mutex<VecDeque<TraceContext>>,
    /// Java: `discardCount`（`:89`）
    discard_count: AtomicU64,
    /// Java: `stopped`（`:93`）
    stopped: AtomicBool,
    /// Java: `isStarted`（`:97`）
    started: AtomicBool,
    /// Java: `dispatcherId = UUID.randomUUID()`（`:96`；此处 pid-counter，见偏差）
    dispatcher_id: String,
    /// Java: `hostProducer/hostConsumer`（`:94-95`）——回指收敛为 clientId 串
    /// （`EndTransactionTraceHookImpl:66` 仅取 `getClientId()`，见该钩子注记）。
    host_client_id: Mutex<String>,
    /// Java: `start(nameSrvAddr, ...)` 寄存（traceProducer 侧 namesrv 地址）。
    name_srv_addr: Mutex<String>,
    /// `sendTraceDataByMQ` 投递记录（网络发送 stand-in）。
    dispatched: Mutex<Vec<DispatchedBatch>>,
}

impl AsyncTraceDispatcher {
    /// Java: `AsyncTraceDispatcher(group, type, traceTopicName, rpcHook)`
    /// （`:81-99`；`rpcHook` 为网络形态，std-only 无此参）。
    /// 空白 topic 收敛为 `RMQ_SYS_TRACE_TOPIC`（`:92-96` `isBlank` 口径）。
    pub fn new(
        group: &str,
        dispatcher_type: DispatcherType,
        trace_topic_name: Option<&str>,
    ) -> Self {
        let topic = match trace_topic_name {
            Some(t) if !t.trim().is_empty() => t.to_string(),
            _ => DEFAULT_TRACE_TOPIC.to_string(),
        };
        let id = DISPATCHER_COUNTER.fetch_add(1, Ordering::SeqCst) + 1;
        Self {
            group: group.to_string(),
            dispatcher_type,
            trace_topic_name: Mutex::new(topic),
            access_channel: Mutex::new(AccessChannel::Local),
            trace_context_queue: Mutex::new(VecDeque::with_capacity(TRACE_QUEUE_CAPACITY)),
            discard_count: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            started: AtomicBool::new(false),
            dispatcher_id: format!("{:x}-{}", std::process::id(), id),
            host_client_id: Mutex::new(String::new()),
            name_srv_addr: Mutex::new(String::new()),
            dispatched: Mutex::new(Vec::new()),
        }
    }

    /// Java: `genGroupNameForTrace()`（`:171-173`）：
    /// `GROUP_NAME_PREFIX + "-" + group + "-" + type + "-" + COUNTER.incrementAndGet()`
    /// （1 基，首组后缀 `-1`）。
    pub fn trace_group_name(&self) -> String {
        format!(
            "{}-{}-{}-{}",
            GROUP_NAME_PREFIX,
            self.group,
            self.dispatcher_type.name(),
            // Java 全局 COUNTER.incrementAndGet（1 基）；此处 dispatcherId 取值
            // `fetch_add + 1` 等价（单测 pin 格式前缀与连续 +1）。
            self.dispatcher_id
                .rsplit('-')
                .next()
                .unwrap_or("0"),
        )
    }

    /// Java: `getTraceTopicName()`（`:109-111`）
    pub fn trace_topic_name(&self) -> String {
        self.trace_topic_name.lock().unwrap().clone()
    }

    /// Java: `setTraceTopicName(...)`（`:113-115`）
    pub fn set_trace_topic_name(&self, topic: &str) {
        *self.trace_topic_name.lock().unwrap() = topic.to_string();
    }

    /// Java: `getAccessChannel()`（`:101-103`）
    pub fn access_channel(&self) -> AccessChannel {
        *self.access_channel.lock().unwrap()
    }

    /// Java: `setAccessChannel(...)`（`:105-107`）
    pub fn set_access_channel(&self, channel: AccessChannel) {
        *self.access_channel.lock().unwrap() = channel;
    }

    /// Java: `getHostProducer/getHostConsumer` 回指的 clientId 投影
    /// （`EndTransactionTraceHookImpl:66` 唯一用途）。
    pub fn host_client_id(&self) -> String {
        self.host_client_id.lock().unwrap().clone()
    }

    /// 见上（`DefaultMQProducer::enable_msg_trace` 注入 `getClientId()`）。
    pub fn set_host_client_id(&self, client_id: &str) {
        *self.host_client_id.lock().unwrap() = client_id.to_string();
    }

    /// Java: `COUNTER` 自增源（单测 pin 用）。
    pub fn dispatcher_id(&self) -> String {
        self.dispatcher_id.clone()
    }

    /// Java: `start(nameSrvAddr, accessChannel)`（`:141-157`）——`traceProducer.start`
    /// + `worker` 线程 + `registerShutDownHook` 收敛为：置位 + 寄存地址 +
    /// `accessChannel` 回写（线程/网络 deferred，见模块头）。
    pub fn start(
        &self,
        name_srv_addr: &str,
        access_channel: AccessChannel,
    ) -> Result<(), String> {
        *self.name_srv_addr.lock().unwrap() = name_srv_addr.to_string();
        *self.access_channel.lock().unwrap() = access_channel;
        self.started.store(true, Ordering::SeqCst);
        self.stopped.store(false, Ordering::SeqCst);
        Ok(())
    }

    /// Java: `isStarted` 投影（测试门用）。
    pub fn is_started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }

    /// Java: `start` 寄存的 namesrv 地址投影（测试门用）。
    pub fn name_srv_addr(&self) -> String {
        self.name_srv_addr.lock().unwrap().clone()
    }

    /// Java: `append(ctx)`（`:184-191`）：`offer` 满则 `discardCount++` + false。
    pub fn append(&self, ctx: TraceContext) -> bool {
        let mut q = self.trace_context_queue.lock().unwrap();
        if q.len() >= TRACE_QUEUE_CAPACITY {
            self.discard_count.fetch_add(1, Ordering::SeqCst);
            return false;
        }
        q.push_back(ctx);
        true
    }

    /// Java: `discardCount` 投影。
    pub fn discard_count(&self) -> u64 {
        self.discard_count.load(Ordering::SeqCst)
    }

    /// 排队深度（`flush` 收敛判据用）。
    pub fn pending_len(&self) -> usize {
        self.trace_context_queue.lock().unwrap().len()
    }

    /// Java: `flush()`（`:193-206`）——等待排空收敛为**同步排空**：
    /// 按 `batchSize` 取批 → `sendTraceData`（分组 + 切包 + 投递记录），
    /// 至队列空即返（`stopped` 形态同 `AsyncRunnable:264` 的停机排空）。
    pub fn flush(&self) -> Result<(), String> {
        loop {
            let batch = {
                let mut q = self.trace_context_queue.lock().unwrap();
                if q.is_empty() {
                    break;
                }
                let mut batch = Vec::with_capacity(TRACE_BATCH_SIZE);
                for _ in 0..TRACE_BATCH_SIZE {
                    match q.pop_front() {
                        Some(ctx) => batch.push(ctx),
                        None => break,
                    }
                }
                batch
            };
            if batch.is_empty() {
                break;
            }
            self.send_trace_data(batch);
        }
        Ok(())
    }

    /// Java: `AsyncAppenderRequest#sendTraceData`（`:279-306`）——按
    /// `topic [+ SPLITOR + region]` 分组（空 beans 跳过，Java `:283-285`）。
    fn send_trace_data(&self, contexts: Vec<TraceContext>) {
        let mut groups: HashMap<String, Vec<TraceTransferBean>> = HashMap::new();
        for ctx in &contexts {
            if ctx.trace_beans.is_empty() {
                continue;
            }
            let topic = ctx.trace_beans[0].topic.clone();
            let mut key = topic;
            if !ctx.region_id.trim().is_empty() {
                key.push(CONTENT_SPLITOR);
                key.push_str(&ctx.region_id);
            }
            let bean = match TraceDataEncoder::encoder_from_context_bean(ctx) {
                Some(b) => b,
                None => continue,
            };
            groups.entry(key).or_default().push(bean);
        }
        for (key, beans) in groups {
            // Java `:307-313`：key 按 SPLITOR 切回 dataTopic + region。
            let mut parts = key.split(CONTENT_SPLITOR);
            let data_topic = parts.next().unwrap_or("").to_string();
            let region = parts.next().unwrap_or("").to_string();
            self.flush_data(beans, &data_topic, &region);
        }
    }

    /// Java: `AsyncAppenderRequest#flushData`（`:318-343`）——`buffer` 累积，
    /// `>= traceProducer.getMaxMessageSize()`（即 `maxMsgSize - 10*1000 = 118000`，
    /// `:164/:341`）即发（`sendTraceDataByMQ`），尾批补发。
    fn flush_data(&self, beans: Vec<TraceTransferBean>, data_topic: &str, region: &str) {
        if beans.is_empty() {
            return;
        }
        let mut buffer = String::with_capacity(1024);
        let mut key_set: HashSet<String> = HashSet::new();
        let mut count = 0usize;
        let mut sealed = false;
        for bean in &beans {
            key_set.extend(bean.trans_key.iter().cloned());
            buffer.push_str(&bean.trans_data);
            count += 1;
            if buffer.len() >= TRACE_FLUSH_MAX_MSG_SIZE {
                self.send_trace_data_by_mq(&key_set, &buffer, data_topic, region);
                buffer.clear();
                key_set.clear();
                count = 0;
                sealed = true;
            }
        }
        if count > 0 || !sealed && !beans.is_empty() && buffer.is_empty() {
            // Java `:341-343`：`count > 0` 补发（空 data 的纯键批不发，见单测）。
            if !buffer.is_empty() {
                self.send_trace_data_by_mq(&key_set, &buffer, data_topic, region);
            }
        }
    }

    /// Java: `AsyncAppenderRequest#sendTraceDataByMQ`（`:350-...`）——trace topic
    /// 选用（CLOUD 形态 `TRACE_TOPIC_PREFIX + region`）+ `Message(traceTopic, data)` +
    /// `setKeys(keySet)` + 按 broker 集合选队列发送；此处收敛为投递记录。
    fn send_trace_data_by_mq(
        &self,
        key_set: &HashSet<String>,
        data: &str,
        data_topic: &str,
        region: &str,
    ) {
        let trace_topic = if self.access_channel() == AccessChannel::Cloud {
            format!("{}{}", TRACE_TOPIC_PREFIX, region)
        } else {
            self.trace_topic_name()
        };
        let mut keys: Vec<String> = key_set.iter().cloned().collect();
        keys.sort();
        self.dispatched.lock().unwrap().push(DispatchedBatch {
            topic: if trace_topic.is_empty() {
                data_topic.to_string()
            } else {
                trace_topic
            },
            region: region.to_string(),
            data: data.to_string(),
            keys,
        });
    }

    /// 投递记录 drains（测试/未来 remoting 接管点）。
    pub fn take_dispatched(&self) -> Vec<DispatchedBatch> {
        std::mem::take(&mut *self.dispatched.lock().unwrap())
    }

    /// Java: `shutdown()`（`:208-216`）——`stopped=true` + `flush()` +
    /// `traceExecutor.shutdown` + `traceProducer.shutdown` + 摘 shutdown hook；
    /// 线程/生产者 deferred，此处置停 + 排空 + 复位 `started`。
    pub fn shutdown(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        let _ = self.flush();
        self.started.store(false, Ordering::SeqCst);
    }
}

impl TraceDispatcher for AsyncTraceDispatcher {
    fn start(&self, name_srv_addr: &str, access_channel: AccessChannel) -> Result<(), String> {
        AsyncTraceDispatcher::start(self, name_srv_addr, access_channel)
    }
    fn append(&self, ctx: TraceContext) -> bool {
        AsyncTraceDispatcher::append(self, ctx)
    }
    fn flush(&self) -> Result<(), String> {
        AsyncTraceDispatcher::flush(self)
    }
    fn shutdown(&self) {
        AsyncTraceDispatcher::shutdown(self)
    }
}

// ---------------------------------------------------------------------------
// TraceView —— 对齐 client/trace/TraceView.java:35-...
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.trace.TraceView`
/// （`TraceView.java:35-...`）：trace 查询回显视图。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TraceView {
    /// Java: `msgId`（`:36`）
    pub msg_id: String,
    /// Java: `tags`（`:37`）
    pub tags: String,
    /// Java: `keys`（`:38`）
    pub keys: String,
    /// Java: `storeHost`（`:39`）
    pub store_host: String,
    /// Java: `clientHost`（`:40`）
    pub client_host: String,
    /// Java: `costTime`（`:41`）
    pub cost_time: i32,
    /// Java: `msgType`（`:42`；`TraceType#name` 口径）
    pub msg_type: String,
    /// Java: `offSetMsgId`（`:43`）
    pub offset_msg_id: String,
    /// Java: `timeStamp`（`:44`）
    pub time_stamp: i64,
    /// Java: `bornTime`（`:45`）
    pub born_time: i64,
    /// Java: `topic`（`:46`）
    pub topic: String,
    /// Java: `groupName`（`:47`）
    pub group_name: String,
    /// Java: `status`（`:48`；`"success"` / `"failed"`）
    pub status: String,
}

impl TraceView {
    /// Java: `decodeFromTraceTransData(key, messageExt)`（`:50-83`）——
    /// `messageExt.getBody` UTF-8 解码 → `decoderFromTraceDataString` →
    /// 首 bean `msgId == key` 的留下（`status` 按 `isSuccess` 置 success/failed，
    /// `clientHost` 取 `getBornHostString`）。
    /// Rust 侧 body 与 bornHost 分参（`MessageExt` 在 `common::message`，
    /// 此处不反向依赖调用方类型）。
    pub fn decode_from_trace_trans_data(
        key: &str,
        body: &[u8],
        born_host: &str,
    ) -> Vec<TraceView> {
        let mut out = Vec::new();
        let text = match std::str::from_utf8(body) {
            Ok(t) => t,
            Err(_) => return out,
        };
        if text.is_empty() {
            return out;
        }
        for ctx in TraceDataEncoder::decoder_from_trace_data_string(text) {
            let bean = match ctx.trace_beans.first() {
                Some(b) => b,
                None => continue,
            };
            if bean.msg_id != key {
                continue;
            }
            out.push(TraceView {
                cost_time: ctx.cost_time,
                group_name: ctx.group_name.clone(),
                status: if ctx.success {
                    "success".to_string()
                } else {
                    "failed".to_string()
                },
                keys: bean.keys.clone(),
                msg_id: bean.msg_id.clone(),
                tags: bean.tags.clone(),
                topic: bean.topic.clone(),
                msg_type: ctx.trace_type.name().to_string(),
                offset_msg_id: bean.offset_msg_id.clone(),
                time_stamp: ctx.time_stamp,
                store_host: bean.store_host.clone(),
                client_host: born_host.to_string(),
                ..Default::default()
            });
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Trace hook impls —— 对齐 client/trace/hook/*.java
// ---------------------------------------------------------------------------

/// 三个 trace 钩子统一用**单参** `NamespaceUtil.withoutNamespace(resource)`
/// （`SendMessageTraceHookImpl:56,59` / `ConsumeMessageTraceHookImpl:56,68,100` /
/// `EndTransactionTraceHookImpl:61,64` 均为单参调用，无视已装配的 namespace；
/// 双参 `without_namespace` 仅发送核选路/回执用，此处不用）。
fn without_ns(resource: &str) -> String {
    super::producer::without_namespace_single(resource)
}

/// Java: `org.apache.rocketmq.client.trace.hook.SendMessageTraceHookImpl`
/// （`SendMessageTraceHookImpl.java:30-...`）.
/// - `sendMessageBefore:44-64`：trace topic 自排除 + `mqTraceContext` 装配
///   （`Pub/group/tags/keys/storeHost=brokerAddr/bodyLength/msgType`）；
/// - `sendMessageAfter:68-...`：三门（null 上下文 / null 结果 /
///   `regionId == null || !traceOn`）+ `costTime=(now-ts)/beans` +
///   `SEND_OK` 判定 + `regionId/msgId/offsetMsgId/storeTime=ts+cost/2` + append。
pub struct SendMessageTraceHookImpl {
    dispatcher: Arc<AsyncTraceDispatcher>,
}

impl SendMessageTraceHookImpl {
    /// Java: `SendMessageTraceHookImpl(localDispatcher)`（`:34-36`）
    pub fn new(dispatcher: Arc<AsyncTraceDispatcher>) -> Self {
        Self { dispatcher }
    }
}

impl SendMessageHook for SendMessageTraceHookImpl {
    fn hook_name(&self) -> &str {
        "SendMessageTraceHook"
    }

    fn send_message_before(&self, ctx: &mut SendMessageContext) {
        if ctx.message.topic.starts_with(&self.dispatcher.trace_topic_name()) {
            return;
        }
        let mut trace = TraceContext::new(TraceType::Pub);
        trace.group_name = without_ns(&ctx.producer_group);
        let mut bean = TraceBean::default();
        bean.topic = without_ns(&ctx.message.topic);
        bean.tags = ctx.message.get_tags().cloned().unwrap_or_default();
        bean.keys = ctx.message.get_keys().cloned().unwrap_or_default();
        bean.store_host = ctx.broker_addr.clone();
        bean.body_length = ctx.message.body.len() as i32;
        bean.msg_type = ctx.msg_type;
        trace.trace_beans.push(bean);
        ctx.mq_trace_context = Some(trace);
    }

    fn send_message_after(&self, ctx: &mut SendMessageContext) {
        if ctx.message.topic.starts_with(&self.dispatcher.trace_topic_name()) {
            return;
        }
        let result = match ctx.send_result.as_ref() {
            Some(r) if ctx.mq_trace_context.is_some() => r,
            _ => return,
        };
        let region = match result.region_id.as_ref() {
            Some(r) if result.trace_on => r.clone(),
            _ => return,
        };
        let mut trace = ctx.mq_trace_context.clone().unwrap();
        let n = trace.trace_beans.len().max(1) as i64;
        let cost = ((now_millis() - trace.time_stamp) / n) as i32;
        trace.cost_time = cost;
        trace.success = result.send_status == crate::client::producer::SendStatus::SendOk;
        trace.region_id = region;
        if let Some(bean) = trace.trace_beans.first_mut() {
            bean.msg_id = result.msg_id.clone();
            bean.offset_msg_id = result.offset_msg_id.clone();
            bean.store_time = trace.time_stamp + cost as i64 / 2;
        }
        self.dispatcher.append(trace);
    }
}

/// Java: `org.apache.rocketmq.client.trace.hook.ConsumeMessageTraceHookImpl`
/// （`ConsumeMessageTraceHookImpl.java:37-...`）.
/// - `consumeMessageBefore`：空表直返；逐条跳过 `TRACE_ON=false`；
///   `SubBefore/region(group)/requestId/beans(msgId/retry/keys/storeTime/bodyLength)`；
///   非空才 `ts=now + append`；
/// - `consumeMessageAfter`：无 before 上下文/空 beans 跳过；`SubAfter`
///   继承 region/group/requestId/beans + success + `cost=(now-ts)/msgs` +
///   `props[CONSUME_CONTEXT_TYPE]` → `contextCode` + append。
pub struct ConsumeMessageTraceHookImpl {
    dispatcher: Arc<AsyncTraceDispatcher>,
}

impl ConsumeMessageTraceHookImpl {
    /// Java: `ConsumeMessageTraceHookImpl(localDispatcher)`（`:39-41`）
    pub fn new(dispatcher: Arc<AsyncTraceDispatcher>) -> Self {
        Self { dispatcher }
    }
}

impl ConsumeMessageHook for ConsumeMessageTraceHookImpl {
    fn hook_name(&self) -> &str {
        "ConsumeMessageTraceHook"
    }

    fn consume_message_before(&self, ctx: &mut ConsumeMessageContext) {
        if ctx.msg_list.is_empty() {
            return;
        }
        let mut trace = TraceContext::new(TraceType::SubBefore);
        trace.group_name = without_ns(&ctx.consumer_group);
        let mut beans = Vec::new();
        for msg in &ctx.msg_list {
            // Java `:60-65`：`TRACE_SWITCH == "false"` 跳过。
            if msg
                .message
                .get_property(crate::common::message::message_const::PROPERTY_TRACE_SWITCH)
                .map(|v| v == "false")
                .unwrap_or(false)
            {
                continue;
            }
            let mut bean = TraceBean::default();
            bean.topic = without_ns(&msg.message.topic);
            bean.msg_id = msg.msg_id.clone();
            bean.tags = msg.message.get_tags().cloned().unwrap_or_default();
            bean.keys = msg.message.get_keys().cloned().unwrap_or_default();
            bean.store_time = msg.store_timestamp;
            bean.body_length = msg.store_size;
            bean.retry_times = msg.reconsume_times;
            // Java `:72`：循环内逐条覆盖（末条胜出）。
            trace.region_id = msg
                .message
                .get_property(crate::common::message::message_const::PROPERTY_MSG_REGION)
                .cloned()
                .unwrap_or_default();
            beans.push(bean);
        }
        if !beans.is_empty() {
            trace.trace_beans = beans;
            trace.time_stamp = now_millis();
            self.dispatcher.append(trace.clone());
            ctx.mq_trace_context = Some(trace);
        }
    }

    fn consume_message_after(&self, ctx: &mut ConsumeMessageContext) {
        if ctx.msg_list.is_empty() {
            return;
        }
        // Java 此处直接解引用（null 即 NPE）；Rust 侧守卫返回，见模块头偏差。
        let before = match ctx.mq_trace_context.as_ref() {
            Some(b) if !b.trace_beans.is_empty() => b.clone(),
            _ => return,
        };
        let mut after = TraceContext::new(TraceType::SubAfter);
        after.region_id = before.region_id.clone();
        after.group_name = without_ns(&before.group_name);
        after.request_id = before.request_id.clone();
        after.success = ctx.success;
        let n = ctx.msg_list.len().max(1) as i64;
        after.cost_time = ((now_millis() - before.time_stamp) / n) as i32;
        after.trace_beans = before.trace_beans.clone();
        if let Some(props) = ctx.props.as_ref() {
            if let Some(kind) = props.get(CONSUME_CONTEXT_TYPE) {
                // Java: `ConsumeReturnType.valueOf(type).ordinal()`（抛错口径收敛为 0）。
                after.context_code = crate::client::hook::ConsumeReturnType::parse(kind)
                    .map(|r| r.ordinal())
                    .unwrap_or(0);
            }
        }
        // Java `:after` 末仅 `append`，不回写 `mqTraceContext`（此处同）。
        self.dispatcher.append(after);
    }
}

/// Java: `org.apache.rocketmq.client.trace.hook.EndTransactionTraceHookImpl`
/// （`EndTransactionTraceHookImpl.java:36-...`）：
/// trace topic 自排除 + `EndTransaction` 上下文（`topic/tags/keys/storeHost=brokerAddr` +
/// `msgType=Trans_msg_Commit` + `clientHost=hostProducer.clientId` + msgId/state/
/// transactionId/fromCheck + region[`MSG_REGION` 缺省 `DefaultRegion`] + `ts=now`）+ append。
pub struct EndTransactionTraceHookImpl {
    dispatcher: Arc<AsyncTraceDispatcher>,
}

impl EndTransactionTraceHookImpl {
    /// Java: `EndTransactionTraceHookImpl(localDispatcher)`（`:38-40`）
    pub fn new(dispatcher: Arc<AsyncTraceDispatcher>) -> Self {
        Self { dispatcher }
    }
}

impl EndTransactionHook for EndTransactionTraceHookImpl {
    fn hook_name(&self) -> &str {
        "EndTransactionTraceHook"
    }

    fn end_transaction(&self, ctx: &EndTransactionContext) {
        if ctx.message.topic.starts_with(&self.dispatcher.trace_topic_name()) {
            return;
        }
        let mut trace = TraceContext::new(TraceType::EndTransaction);
        // Java `:61/:64` 均为单参 `withoutNamespace`（见 `without_ns` 注记）。
        trace.group_name = without_ns(&ctx.producer_group);
        let mut bean = TraceBean::default();
        bean.topic = without_ns(&ctx.message.topic);
        bean.tags = ctx.message.get_tags().cloned().unwrap_or_default();
        bean.keys = ctx.message.get_keys().cloned().unwrap_or_default();
        bean.store_host = ctx.broker_addr.clone();
        bean.msg_type = MessageType::TransMsgCommit;
        bean.client_host = self.dispatcher.host_client_id();
        bean.msg_id = ctx.msg_id.clone();
        bean.transaction_state = ctx.transaction_state;
        bean.transaction_id = ctx.transaction_id.clone();
        bean.from_transaction_check = ctx.from_transaction_check;
        trace.region_id = ctx
            .message
            .get_property(crate::common::message::message_const::PROPERTY_MSG_REGION)
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| crate::common::mix_all::DEFAULT_TRACE_REGION_ID.to_string());
        trace.trace_beans.push(bean);
        trace.time_stamp = now_millis();
        self.dispatcher.append(trace);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::message::{Message, MessageExt};

    fn bean(topic: &str, msg_id: &str) -> TraceBean {
        let mut b = TraceBean::default();
        b.topic = topic.to_string();
        b.msg_id = msg_id.to_string();
        b
    }

    #[test]
    fn trace_type_names_match_java() {
        assert_eq!(TraceType::Pub.name(), "Pub");
        assert_eq!(TraceType::SubBefore.name(), "SubBefore");
        assert_eq!(TraceType::SubAfter.name(), "SubAfter");
        assert_eq!(TraceType::EndTransaction.name(), "EndTransaction");
        assert_eq!(TraceType::parse("Pub"), Some(TraceType::Pub));
        assert_eq!(TraceType::parse("Bogus"), None);
    }

    #[test]
    fn trace_constants_match_java_values() {
        assert_eq!(GROUP_NAME_PREFIX, "_INNER_TRACE_PRODUCER");
        assert_eq!(CONTENT_SPLITOR, '\u{1}');
        assert_eq!(FIELD_SPLITOR, '\u{2}');
        assert_eq!(TRACE_INSTANCE_NAME, "PID_CLIENT_INNER_TRACE_PRODUCER");
        assert_eq!(TRACE_TOPIC_PREFIX, "rmq_sys_TRACE_DATA_");
        assert_eq!(DEFAULT_TRACE_TOPIC, "RMQ_SYS_TRACE_TOPIC");
    }

    #[test]
    fn pub_encode_decode_round_trip() {
        let mut ctx = TraceContext::new(TraceType::Pub);
        ctx.time_stamp = 1_700_000_000_000;
        ctx.region_id = "DefaultRegion".to_string();
        ctx.group_name = "G".to_string();
        ctx.cost_time = 12;
        ctx.success = true;
        let mut b = bean("T", "MSG1");
        b.tags = "tag".to_string();
        b.keys = "k".to_string();
        b.store_host = "127.0.0.1:10911".to_string();
        b.body_length = 5;
        b.msg_type = MessageType::NormalMsg;
        b.offset_msg_id = "OFFSET1".to_string();
        b.client_host = "10.0.0.1".to_string();
        ctx.trace_beans.push(b);
        let transfer = TraceDataEncoder::encoder_from_context_bean(&ctx).unwrap();
        assert!(transfer.trans_key.contains("MSG1"));
        assert!(transfer.trans_key.contains("k"));
        let back = TraceDataEncoder::decoder_from_trace_data_string(&transfer.trans_data);
        assert_eq!(back.len(), 1);
        let r = &back[0];
        assert_eq!(r.trace_type, TraceType::Pub);
        assert_eq!(r.time_stamp, 1_700_000_000_000);
        assert_eq!(r.region_id, "DefaultRegion");
        assert_eq!(r.group_name, "G");
        assert_eq!(r.cost_time, 12);
        assert!(r.success);
        let rb = &r.trace_beans[0];
        assert_eq!(rb.topic, "T");
        assert_eq!(rb.msg_id, "MSG1");
        assert_eq!(rb.tags, "tag");
        assert_eq!(rb.keys, "k");
        assert_eq!(rb.store_host, "127.0.0.1:10911");
        assert_eq!(rb.body_length, 5);
        assert_eq!(rb.msg_type, MessageType::NormalMsg);
        assert_eq!(rb.offset_msg_id, "OFFSET1");
        // Java 编码不写 clientHost：15+ 档读回缺省（模块头偏差有记）。
        assert_eq!(rb.client_host, "127.0.0.1");
    }

    #[test]
    fn pub_decode_legacy_field_widths() {
        // 13 档（无 offsetMsgId）与 14 档（无 clientHost）兼容分支。
        let c = CONTENT_SPLITOR;
        let f = FIELD_SPLITOR;
        let legacy13 = format!(
            "Pub{c}100{c}R{c}G{c}T{c}M{c}tg{c}k{c}H{c}5{c}7{c}0{c}true{f}",
            c = c,
            f = f
        );
        let r13 = TraceDataEncoder::decoder_from_trace_data_string(&legacy13);
        assert_eq!(r13.len(), 1);
        assert!(r13[0].success);
        assert_eq!(r13[0].trace_beans[0].offset_msg_id, "");
        assert_eq!(r13[0].trace_beans[0].msg_type, MessageType::NormalMsg);
        let legacy14 = format!(
            "Pub{c}100{c}R{c}G{c}T{c}M{c}tg{c}k{c}H{c}5{c}7{c}0{c}OFF{c}false{f}",
            c = c,
            f = f
        );
        let r14 = TraceDataEncoder::decoder_from_trace_data_string(&legacy14);
        assert_eq!(r14.len(), 1);
        assert!(!r14[0].success);
        assert_eq!(r14[0].trace_beans[0].offset_msg_id, "OFF");
    }

    #[test]
    fn sub_before_after_round_trip_with_context_code() {
        let mut before = TraceContext::new(TraceType::SubBefore);
        before.time_stamp = 200;
        before.region_id = "R".to_string();
        before.group_name = "CG".to_string();
        before.request_id = "REQ".to_string();
        let mut b = bean("", "M9");
        b.retry_times = 2;
        b.keys = "kk".to_string();
        before.trace_beans.push(b);
        let enc = TraceDataEncoder::encoder_from_context_bean(&before).unwrap();
        let back = TraceDataEncoder::decoder_from_trace_data_string(&enc.trans_data);
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].trace_beans[0].msg_id, "M9");
        assert_eq!(back[0].trace_beans[0].retry_times, 2);
        assert_eq!(back[0].request_id, "REQ");

        let mut after = TraceContext::new(TraceType::SubAfter);
        after.request_id = "REQ".to_string();
        after.cost_time = 33;
        after.success = false;
        after.context_code = 4;
        after.time_stamp = 300;
        after.group_name = "CG".to_string();
        let mut ab = bean("", "M9");
        ab.keys = "kk".to_string();
        after.trace_beans.push(ab);
        let enc2 = TraceDataEncoder::encoder_from_context_bean(&after).unwrap();
        let back2 = TraceDataEncoder::decoder_from_trace_data_string(&enc2.trans_data);
        assert_eq!(back2.len(), 1);
        assert_eq!(back2[0].context_code, 4);
        assert_eq!(back2[0].time_stamp, 300);
        assert_eq!(back2[0].group_name, "CG");
        assert!(!back2[0].success);
    }

    #[test]
    fn end_transaction_round_trip() {
        let mut ctx = TraceContext::new(TraceType::EndTransaction);
        ctx.time_stamp = 400;
        ctx.region_id = "DefaultRegion".to_string();
        ctx.group_name = "TG".to_string();
        let mut b = bean("TT", "MID");
        b.tags = "t".to_string();
        b.keys = "k".to_string();
        b.store_host = "H".to_string();
        b.msg_type = MessageType::TransMsgCommit;
        b.transaction_id = "TID".to_string();
        b.transaction_state = LocalTransactionState::CommitMessage;
        b.from_transaction_check = true;
        ctx.trace_beans.push(b);
        let enc = TraceDataEncoder::encoder_from_context_bean(&ctx).unwrap();
        let back = TraceDataEncoder::decoder_from_trace_data_string(&enc.trans_data);
        assert_eq!(back.len(), 1);
        let rb = &back[0].trace_beans[0];
        assert_eq!(rb.transaction_id, "TID");
        assert_eq!(rb.transaction_state, LocalTransactionState::CommitMessage);
        assert!(rb.from_transaction_check);
        assert_eq!(rb.msg_type, MessageType::TransMsgCommit);
    }

    #[test]
    fn decoder_skips_malformed_records_and_empty_input() {
        assert!(TraceDataEncoder::decoder_from_trace_data_string("").is_empty());
        // 未知类型 + 字段不足 + 非法数字：整批跳过，不抛错。
        let c = CONTENT_SPLITOR;
        let f = FIELD_SPLITOR;
        let bad = format!("Bogus{c}1{f}Pub{c}notnum{f}Pub{c}1{c}R{f}", c = c, f = f);
        assert!(TraceDataEncoder::decoder_from_trace_data_string(&bad).is_empty());
    }

    #[test]
    fn trace_view_decodes_matching_key_only() {
        let mut ctx = TraceContext::new(TraceType::Pub);
        ctx.time_stamp = 500;
        ctx.group_name = "G".to_string();
        ctx.success = false;
        let mut b = bean("T", "HIT");
        b.keys = "k".to_string();
        b.tags = "tg".to_string();
        ctx.trace_beans.push(b);
        let enc = TraceDataEncoder::encoder_from_context_bean(&ctx).unwrap();
        let views = TraceView::decode_from_trace_trans_data(
            "HIT",
            enc.trans_data.as_bytes(),
            "10.1.1.1",
        );
        assert_eq!(views.len(), 1);
        assert_eq!(views[0].status, "failed");
        assert_eq!(views[0].msg_type, "Pub");
        assert_eq!(views[0].client_host, "10.1.1.1");
        assert!(TraceView::decode_from_trace_trans_data(
            "MISS",
            enc.trans_data.as_bytes(),
            "10.1.1.1"
        )
        .is_empty());
    }

    #[test]
    fn dispatcher_defaults_and_group_name_shape() {
        let d = AsyncTraceDispatcher::new("G", DispatcherType::Produce, None);
        assert_eq!(d.trace_topic_name(), "RMQ_SYS_TRACE_TOPIC");
        assert!(d.trace_group_name().starts_with("_INNER_TRACE_PRODUCER-G-PRODUCE-"));
        let d2 = AsyncTraceDispatcher::new("G", DispatcherType::Consume, Some("  "));
        assert_eq!(d2.trace_topic_name(), "RMQ_SYS_TRACE_TOPIC");
        let d3 = AsyncTraceDispatcher::new("G", DispatcherType::Consume, Some("CUSTOM"));
        assert_eq!(d3.trace_topic_name(), "CUSTOM");
        assert_eq!(d.access_channel(), AccessChannel::Local);
    }

    #[test]
    fn flush_data_cuts_at_trace_producer_max_message_size() {
        // Java `AsyncTraceDispatcher:164/:341`：切包阈值是
        // `traceProducer.getMaxMessageSize() = maxMsgSize - 10*1000 = 118000`
        // （非 `maxMsgSize = 128000` 本体）。
        assert_eq!(TRACE_MAX_MSG_SIZE, 128_000);
        assert_eq!(TRACE_FLUSH_MAX_MSG_SIZE, 118_000);
        let d = AsyncTraceDispatcher::new("G", DispatcherType::Produce, None);
        let mut key_set = HashSet::new();
        key_set.insert("K".to_string());
        // 首 bean 独占 118000 字符即触发切包（Java `:341 >=` 口径），
        // 次 bean 落入第二批 → 共 2 批；旧阈值 128000 下两者并包只剩 1 批。
        let beans = vec![
            TraceTransferBean {
                trans_data: "x".repeat(TRACE_FLUSH_MAX_MSG_SIZE),
                trans_key: key_set.clone(),
            },
            TraceTransferBean {
                trans_data: "y".repeat(1000),
                trans_key: key_set.clone(),
            },
        ];
        d.flush_data(beans, "T", "R");
        let batches = d.take_dispatched();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].data.len(), TRACE_FLUSH_MAX_MSG_SIZE);
        assert_eq!(batches[1].data.len(), 1000);
    }

    #[test]
    fn trace_group_name_counter_is_one_based_and_sequential() {
        // Java `COUNTER.incrementAndGet()`（`:58/:170`）：先增后用，1 基。
        let prev = DISPATCHER_COUNTER.load(Ordering::SeqCst);
        let d1 = AsyncTraceDispatcher::new("G", DispatcherType::Produce, None);
        let d2 = AsyncTraceDispatcher::new("G", DispatcherType::Produce, None);
        let s1: u64 = d1
            .trace_group_name()
            .rsplit('-')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let s2: u64 = d2
            .trace_group_name()
            .rsplit('-')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(s1, prev + 1);
        assert_eq!(s2, prev + 2);
        assert!(s1 >= 1);
        assert!(d1
            .trace_group_name()
            .starts_with("_INNER_TRACE_PRODUCER-G-PRODUCE-"));
    }

    #[test]
    fn dispatcher_append_backpressure_and_flush_grouping() {
        let d = AsyncTraceDispatcher::new("G", DispatcherType::Produce, None);
        // 背压：容量 1024，超量丢弃计数。
        for i in 0..(TRACE_QUEUE_CAPACITY + 5) {
            let mut ctx = TraceContext::new(TraceType::Pub);
            let mut b = bean("T", &format!("M{}", i));
            b.store_host = "H".to_string();
            ctx.trace_beans.push(b);
            ctx.region_id = "R".to_string();
            let ok = d.append(ctx);
            assert_eq!(ok, i < TRACE_QUEUE_CAPACITY);
        }
        assert_eq!(d.discard_count(), 5);
        assert!(d.flush().is_ok());
        assert_eq!(d.pending_len(), 0);
        // 调用方驱动 flush 按 `TRACE_BATCH_SIZE=100` 分批取队（Java `AsyncRunnable`
        // `:batchSize` 同形，一批一 `AsyncAppenderRequest → sendTraceData`）：
        // 1024 上下文 → 10×100 + 24 → 11 次 `sendTraceDataByMQ`（Java 同数消息）。
        // 同 topic+region 在各批内并包（远小于 maxMsgSize，每批一批）。
        let batches = d.take_dispatched();
        assert_eq!(batches.len(), 11);
        for b in &batches {
            assert_eq!(b.topic, "RMQ_SYS_TRACE_TOPIC");
            assert_eq!(b.region, "R");
        }
        let total_keys: usize = batches.iter().map(|b| b.keys.len()).sum();
        assert_eq!(total_keys, TRACE_QUEUE_CAPACITY);
        assert!(batches[0].keys.contains(&"M0".to_string()));
        // 空 flush 无投递。
        assert!(d.flush().is_ok());
        assert!(d.take_dispatched().is_empty());
    }

    #[test]
    fn dispatcher_start_shutdown_lifecycle_and_cloud_topic() {
        let d = AsyncTraceDispatcher::new("G", DispatcherType::Produce, Some("TT"));
        assert!(!d.is_started());
        assert!(TraceDispatcher::start(&d, "ns:9876", AccessChannel::Cloud).is_ok());
        assert!(d.is_started());
        assert_eq!(d.name_srv_addr(), "ns:9876");
        let mut ctx = TraceContext::new(TraceType::Pub);
        let mut b = bean("ORIG", "M1");
        ctx.trace_beans.push(b);
        ctx.region_id = "R9".to_string();
        // 空 beans 跳过（Java sendTraceData :283-285）。
        let mut empty = TraceContext::new(TraceType::Pub);
        empty.region_id = "R9".to_string();
        assert!(d.append(empty));
        assert!(d.append(ctx));
        assert!(TraceDispatcher::flush(&d).is_ok());
        let batches = d.take_dispatched();
        assert_eq!(batches.len(), 1);
        // CLOUD 形态：TRACE_TOPIC_PREFIX + region。
        assert_eq!(batches[0].topic, "rmq_sys_TRACE_DATA_R9");
        TraceDispatcher::shutdown(&d);
        assert!(!d.is_started());
    }

    #[test]
    fn send_trace_hooks_skip_trace_topic_and_gate_on_region() {
        use crate::client::hook::SendMessageContext;
        use crate::client::producer::{SendResult, SendStatus};
        let d = Arc::new(AsyncTraceDispatcher::new("G", DispatcherType::Produce, None));
        let hook = SendMessageTraceHookImpl::new(Arc::clone(&d));
        // trace 自身 topic 不记录。
        let mut trace_msg = Message::new("RMQ_SYS_TRACE_TOPIC", None, None, b"x".to_vec());
        let mut ctx = SendMessageContext {
            producer_group: "G".to_string(),
            message: trace_msg,
            mq: crate::client::rebalance::MessageQueue {
                topic: "T".to_string(),
                broker_name: "B".to_string(),
                queue_id: 0,
            },
            broker_addr: "B".to_string(),
            born_host: "h".to_string(),
            communication_mode: crate::client::hook::CommunicationMode::Sync,
            send_result: None,
            exception: None,
            mq_trace_context: None,
            props: None,
            producer: None,
            msg_type: MessageType::NormalMsg,
            namespace: String::new(),
        };
        hook.send_message_before(&mut ctx);
        assert!(ctx.mq_trace_context.is_none());

        // 正常消息 before 装配，after 无 region 即跳过（Java 76-80 双门）。
        ctx.message = Message::new("T", Some("tg"), Some("k"), b"body".to_vec());
        hook.send_message_before(&mut ctx);
        assert!(ctx.mq_trace_context.is_some());
        ctx.send_result = Some(SendResult {
            send_status: SendStatus::SendOk,
            msg_id: "MID".to_string(),
            message_queue_topic: "T".to_string(),
            message_queue_broker_name: "B".to_string(),
            message_queue_id: 0,
            queue_offset: 1,
            queue_commit_log_offset: 100,
            region_id: None,
            trace_on: true,
            offset_msg_id: "OFF".to_string(),
        });
        hook.send_message_after(&mut ctx);
        assert_eq!(d.pending_len(), 0);
        // region 就绪 + traceOn 即记录。
        ctx.send_result.as_mut().unwrap().region_id = Some("R".to_string());
        hook.send_message_after(&mut ctx);
        assert_eq!(d.pending_len(), 1);
        // traceOn=false 即跳过。
        ctx.send_result.as_mut().unwrap().trace_on = false;
        hook.send_message_after(&mut ctx);
        assert_eq!(d.pending_len(), 1);
    }

    #[test]
    fn consume_trace_hooks_before_after_flow() {
        use crate::client::hook::ConsumeMessageContext;
        let d = Arc::new(AsyncTraceDispatcher::new("CG", DispatcherType::Consume, None));
        let hook = ConsumeMessageTraceHookImpl::new(Arc::clone(&d));
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("T", b"b".to_vec(), host);
        ext.msg_id = "CM1".to_string();
        ext.store_timestamp = 700;
        ext.store_size = 9;
        ext.reconsume_times = 1;
        ext.message.put_property(
            crate::common::message::message_const::PROPERTY_MSG_REGION,
            "RG",
        );
        // SubBefore 线格式以 keys 收尾：空 keys 经 split 语义丢段后不足 8 字段
        // （Java 当面抛错、Rust 跳过，见解码器注记），此处置 keys 使记录可解码。
        ext.message.put_property(
            crate::common::message::message_const::PROPERTY_KEYS,
            "k1",
        );
        let mut off = MessageExt::new("T", b"b".to_vec(), host);
        off.msg_id = "CM2".to_string();
        off.message.put_property(
            crate::common::message::message_const::PROPERTY_TRACE_SWITCH,
            "false",
        );
        let mut ctx = ConsumeMessageContext {
            consumer_group: "CG".to_string(),
            msg_list: vec![ext, off],
            mq: crate::client::rebalance::MessageQueue {
                topic: "T".to_string(),
                broker_name: "B".to_string(),
                queue_id: 0,
            },
            success: false,
            status: None,
            mq_trace_context: None,
            props: Some(
                [(CONSUME_CONTEXT_TYPE.to_string(), "SUCCESS".to_string())]
                    .into_iter()
                    .collect(),
            ),
            namespace: String::new(),
        };
        hook.consume_message_before(&mut ctx);
        // TRACE_ON=false 的 CM2 被跳过，仅 CM1 记录。
        assert_eq!(ctx.mq_trace_context.as_ref().unwrap().trace_beans.len(), 1);
        assert_eq!(d.pending_len(), 1);
        ctx.success = true;
        hook.consume_message_after(&mut ctx);
        assert_eq!(d.pending_len(), 2);
        d.flush().unwrap();
        let batches = d.take_dispatched();
        // Java `sendTraceData` 按 topic+region 分组：before/after 同键（`T`+`RG`）
        // 并包 → 单批一次 `sendTraceDataByMQ`（Java 同形，见该函数注记）。
        assert_eq!(batches.len(), 1);
        let kinds: Vec<String> = batches
            .iter()
            .flat_map(|b| {
                TraceDataEncoder::decoder_from_trace_data_string(&b.data)
                    .into_iter()
                    .map(|c| c.trace_type.name().to_string())
            })
            .collect();
        assert!(kinds.contains(&"SubBefore".to_string()));
        assert!(kinds.contains(&"SubAfter".to_string()));
    }

    #[test]
    fn end_transaction_trace_hook_fills_region_default() {
        use crate::client::hook::EndTransactionContext;
        let d = Arc::new(AsyncTraceDispatcher::new("PG", DispatcherType::Produce, None));
        d.set_host_client_id("client-1");
        let hook = EndTransactionTraceHookImpl::new(Arc::clone(&d));
        let ctx = EndTransactionContext {
            producer_group: "PG".to_string(),
            message: Message::new("TT", Some("tg"), Some("k"), b"b".to_vec()),
            broker_addr: "B".to_string(),
            msg_id: "M".to_string(),
            transaction_id: "TID".to_string(),
            transaction_state: LocalTransactionState::RollbackMessage,
            from_transaction_check: false,
        };
        hook.end_transaction(&ctx);
        assert_eq!(d.pending_len(), 1);
        d.flush().unwrap();
        let batches = d.take_dispatched();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].region, "DefaultRegion");
        let decoded = TraceDataEncoder::decoder_from_trace_data_string(&batches[0].data);
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].trace_beans[0].transaction_state, LocalTransactionState::RollbackMessage);
        // Java 线格式无 clientHost（`TraceDataEncoder:EndTransaction` 13 字段）：
        // hook 置入的 `host_client_id` 按 Java 口径不进线（此处解码回填默认值）。
        assert_eq!(
            decoded[0].trace_beans[0].client_host,
            TraceBean::default().client_host
        );
    }
}
