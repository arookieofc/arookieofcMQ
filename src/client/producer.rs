//! producer 包 —— 1:1 对齐 `org.apache.rocketmq.client.producer`
//!
//! - `DefaultMQProducer` ↔ Java 同名类（API: start / send / shutdown，对应
//!   `DefaultMQProducerImpl#sendDefaultImpl/sendKernelImpl`，见同目录 Java 参考
//!   `DefaultMQProducerImpl-tx.java:567-703/722-860`）
//! - `SendResult` / `SendStatus` ↔ `org.apache.rocketmq.client.producer.SendResult`
//! - `MqFaultStrategy` ↔ `org.apache.rocketmq.client.latency.MQFaultStrategy`
//! - `SendError` ↔ `MQClientException / RemotingTooMuchRequestException`（结构化错误，耗尽不再 panic）
//! - 事务发送面（`sendMessageInTransaction` / `endTransaction`）↔
//!   `DefaultMQProducerImpl-tx.java:1248-1328/:1338-1375`（类型见 `client::transaction`）
//!
//! 进程内形态说明：Java 版经 NettyRemotingClient 按 broker 地址发送；此处直连进程内
//! Broker 桥（`InProcessBroker`），多 broker 路由/地址查找以逻辑 broker 名建模。

use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Condvar, Mutex, OnceLock,
    atomic::{AtomicBool, AtomicUsize, AtomicU64, Ordering},
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::hook::{
    CheckForbiddenContext, CheckForbiddenHook, CommunicationMode, EndTransactionContext,
    EndTransactionHook, SendMessageContext, SendMessageHook,
};
use super::mq_client_api::{EndTransactionSender, MQClientAPIImpl};
use super::rebalance::MessageQueue;
use super::trace::{AsyncTraceDispatcher, DispatcherType, EndTransactionTraceHookImpl,
    SendMessageTraceHookImpl};
use super::transaction::{
    LocalTransactionExecuter, LocalTransactionState, TransactionListener, TransactionSendResult,
};
use crate::common::message::{Message, MessageDecoder, MessageExt, message_const, message_sys_flag};
use crate::store::transaction::EndTransactionRequestHeader;

// ResponseCode / ClientErrorCode 常量 —— 对齐 Java 常量值
//
// Java 出处：`org.apache.rocketmq.common.protocol.ResponseCode`
// （`SYSTEM_ERROR` 取自其父类 `RemotingSysResponseCode`）与
// `org.apache.rocketmq.client.common.ClientErrorCode`。

/// Java: `RemotingSysResponseCode.SYSTEM_ERROR = 1`（经 `ResponseCode` 继承）
pub const RESPONSE_SYSTEM_ERROR: i32 = 1;
/// Java: `ResponseCode.MESSAGE_ILLEGAL = 13`
pub const RESPONSE_MESSAGE_ILLEGAL: i32 = 13;
/// Java: `ResponseCode.SERVICE_NOT_AVAILABLE = 14`
pub const RESPONSE_SERVICE_NOT_AVAILABLE: i32 = 14;
/// Java: `ResponseCode.NO_PERMISSION = 16`
pub const RESPONSE_NO_PERMISSION: i32 = 16;
/// Java: `ResponseCode.TOPIC_NOT_EXIST = 17`
pub const RESPONSE_TOPIC_NOT_EXIST: i32 = 17;
/// Java: `ResponseCode.NO_BUYER_ID = 204`
pub const RESPONSE_NO_BUYER_ID: i32 = 204;
/// Java: `ResponseCode.NOT_IN_CURRENT_UNIT = 205`
pub const RESPONSE_NOT_IN_CURRENT_UNIT: i32 = 205;

/// Java: `org.apache.rocketmq.client.common.ClientErrorCode`（耗尽时按异常类型映射）。
pub mod client_error_code {
    /// Java: `ClientErrorCode.CONNECT_BROKER_EXCEPTION`
    pub const CONNECT_BROKER_EXCEPTION: i32 = 10001;
    /// Java: `ClientErrorCode.ACCESS_BROKER_TIMEOUT`
    pub const ACCESS_BROKER_TIMEOUT: i32 = 10002;
    /// Java: `ClientErrorCode.BROKER_NOT_EXIST_EXCEPTION`
    pub const BROKER_NOT_EXIST_EXCEPTION: i32 = 10003;
    /// Java: `ClientErrorCode.NOT_FOUND_TOPIC_EXCEPTION`
    pub const NOT_FOUND_TOPIC_EXCEPTION: i32 = 10005;
    /// Java: `ClientErrorCode.REQUEST_TIMEOUT_EXCEPTION = 10006`
    ///（GitHub release-4.9.2 `ClientErrorCode.java`；本地无该文件，
    /// `waitResponse` 超时分支的回码，见 `RequestTimeoutException`）。
    pub const REQUEST_TIMEOUT_EXCEPTION: i32 = 10006;
}

/// Java: `DefaultMQProducer#retryResponseCodes` 默认值
/// （`Arrays.asList(TOPIC_NOT_EXIST, SERVICE_NOT_AVAILABLE, SYSTEM_ERROR,`
/// `NO_PERMISSION, NO_BUYER_ID, NOT_IN_CURRENT_UNIT)`）。
pub fn default_retry_response_codes() -> HashSet<i32> {
    HashSet::from([
        RESPONSE_TOPIC_NOT_EXIST,
        RESPONSE_SERVICE_NOT_AVAILABLE,
        RESPONSE_SYSTEM_ERROR,
        RESPONSE_NO_PERMISSION,
        RESPONSE_NO_BUYER_ID,
        RESPONSE_NOT_IN_CURRENT_UNIT,
    ])
}

// ---------------------------------------------------------------------------
// SendStatus —— 对齐 org.apache.rocketmq.client.producer.SendStatus
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendStatus {
    /// 发送成功
    SendOk,
    /// 刷盘失败（Java: FLUSH_DISK_TIMEOUT）
    FlushDiskTimeout,
    /// 主从同步失败（Java: FLUSH_SLAVE_TIMEOUT）
    FlushSlaveTimeout,
    /// 主备 Broker 均不可用（Java: SLAVE_NOT_AVAILABLE）
    SlaveNotAvailable,

    // 注：Java SendStatus 枚举即上述四个，无更多变体
}

/// 对齐 SendResult
#[derive(Debug, Clone)]
pub struct SendResult {
    pub send_status: SendStatus,
    /// 消息唯一 ID（Java: msgId，由 broker 端 offset 编码）
    pub msg_id: String,
    /// 消息写入的队列（Java: messageQueue = topic + broker + queueId）
    pub message_queue_topic: String,
    /// Java: `MessageQueue#brokerName`（`processSendResponse:681` 装配口径；
    /// 旧字面量缺此字段，`kernel_send_once` 按实际选中队列回填）。
    pub message_queue_broker_name: String,
    pub message_queue_id: i32,
    /// 队列内逻辑偏移
    pub queue_offset: i64,
    /// CommitLog 全局物理偏移
    pub queue_commit_log_offset: i64,
    /// Java: `SendResult#regionId`（`SendMessageTraceHookImpl:76-80`
    /// 双门之一；`None` = 未回填即跳过 trace，缺省 OFF 语义）。
    pub region_id: Option<String>,
    /// Java: `SendResult#traceOn`（`MessageClientIDSetter#getTraceOn` 解析口径；
    /// `trace.rs::SendMessageTraceHookImpl` 双门之二）。
    pub trace_on: bool,
    /// Java: `SendResult#offsetMsgId`（`processSendResponse:684` 回填；
    /// trace Pub 编码 `offset_msg_id` 槽位）。
    pub offset_msg_id: String,
}

// SendKernelError —— sendKernelImpl 层异常分类
//
// 对齐 `DefaultMQProducerImpl#sendDefaultImpl` 的 catch 分支
// （`DefaultMQProducerImpl-tx.java:625-663`）：
// - `Broker` ↔ `MQBrokerException`（按 `retryResponseCodes` 白名单决定重试/直抛）
// - `Remoting` ↔ `RemotingException`（重试 + 隔离标记）
// - `Interrupted` ↔ `InterruptedException`（不重试，直接抛出）

/// Java: `RemotingException` 子类区分（耗尽时映射 `ClientErrorCode`，见 L686-694）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemotingKind {
    /// Java: `RemotingConnectException` → `CONNECT_BROKER_EXCEPTION`
    Connect,
    /// Java: `RemotingTimeoutException` → `ACCESS_BROKER_TIMEOUT`
    Timeout,
    /// 其他远程异常 → `BROKER_NOT_EXIST_EXCEPTION`（对应 `MQClientException` 分支口径）
    Other,
}

/// `sendKernelImpl` 单次尝试的失败原因（Java catch 三分支的 Rust 载体）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendKernelError {
    /// Java: `MQBrokerException`（携带 broker 回包 `responseCode`）
    Broker { code: i32, reason: String },
    /// Java: `RemotingException`（含 `sendKernelImpl call timeout`，见 L866-869）
    Remoting { kind: RemotingKind, reason: String },
    /// Java: `InterruptedException`（见 L654-662，直接抛出不重试）
    Interrupted { reason: String },
}

impl std::fmt::Display for SendKernelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SendKernelError::Broker { code, reason } => {
                write!(f, "broker 异常 code={}: {}", code, reason)
            }
            SendKernelError::Remoting { kind, reason } => {
                write!(f, "远程异常 {:?}: {}", kind, reason)
            }
            SendKernelError::Interrupted { reason } => write!(f, "发送被中断: {}", reason),
        }
    }
}

// SendError —— sendDefaultImpl 层结构化错误（耗尽不再 panic）
//
// 对齐 Java 的抛出语义（`DefaultMQProducerImpl-tx.java:669-702`）：
// - 循环内 `timeout < costTime` → `RemotingTooMuchRequestException("sendDefaultImpl call timeout")`
// - 无路由 → `MQClientException(NOT_FOUND_TOPIC_EXCEPTION)`
// - 耗尽 → `MQClientException(info, exception)` + 按 cause 设置 responseCode

/// 发送失败的结构化错误（Java: `MQClientException / RemotingTooMuchRequestException`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendError {
    /// Java: `throw new RemotingTooMuchRequestException("sendDefaultImpl call timeout")`（L682-684）
    CallTimeout { cost_ms: u64, timeout_ms: u64 },
    /// Java: `throw new MQClientException("No route info...").setResponseCode(NOT_FOUND_TOPIC_EXCEPTION)`（L699-702）
    NoRoute { topic: String },
    /// Java: 非白名单 `MQBrokerException` 且无历史结果时直接抛出（L648-653）
    Broker { code: i32, reason: String },
    /// Java: `InterruptedException` 直接抛出（L654-662）
    Interrupted { reason: String },
    /// Java: `throw new MQClientException(info, exception)`（L669-696），info 形如
    /// `Send [N] times, still failed, cost [M]ms, Topic: T, BrokersSent: [...]`
    Exhausted {
        attempts: u32,
        brokers_sent: Vec<String>,
        cost_ms: u64,
        reason: String,
        response_code: Option<i32>,
    },
    /// Java: selector 抛错（L1163-1165 `catch (Throwable)` → `MQClientException`
    /// `"select message queue threw exception."`）/ 返回 null（L1171-1175 →
    /// `"select message queue return null."`）。`sendSelectImpl` 面专用；
    /// `sendDefaultImpl` 面不可达。
    Selector { reason: String },
    /// Java: `throw new MQClientException("tranExecutor is null", null)`
    ///（`DefaultMQProducerImpl-tx.java:1251-1254`：executer 与新版 listener
    /// 双空时）。事务发送面专用；Java 该抛错无回码，此处 `responseCode` 为空。
    Transaction { reason: String },
    /// Java: `RemotingConnectException`（连接层异常，在 OMS 面
    /// `AbstractOMSProducer.java:108-114` 以 cause 身份映射为
    /// `"Network connection experiences failures. Topic=..., msgId=..., ..."`）。
    /// 进程内发送无真实连接建连，此变体为 OMS 异常映射的完整落点。
    Connect { reason: String },
}

impl SendError {
    /// Java: `MQClientException#getResponseCode`
    pub fn response_code(&self) -> Option<i32> {
        match self {
            SendError::CallTimeout { .. } => None,
            SendError::NoRoute { .. } => Some(client_error_code::NOT_FOUND_TOPIC_EXCEPTION),
            SendError::Broker { code, .. } => Some(*code),
            SendError::Interrupted { .. } => None,
            SendError::Exhausted { response_code, .. } => *response_code,
            // Java: selector 侧抛的是无 responseCode 的 MQClientException（L1163-1175）。
            SendError::Selector { .. } => None,
            // Java: tranExecutor 双空抛错同样无 responseCode
            // （`DefaultMQProducerImpl-tx.java:1251-1254`）。
            SendError::Transaction { .. } => None,
            // Java: `RemotingConnectException` 作 cause 时走 OMS 专用文本分支
            // （`AbstractOMSProducer.java:108-114`），不参与回码判定。
            SendError::Connect { .. } => None,
        }
    }
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SendError::CallTimeout { cost_ms, timeout_ms } => write!(
                f,
                "发送调用超时（Java: sendDefaultImpl call timeout），已耗 {}ms/限 {}ms",
                cost_ms, timeout_ms
            ),
            SendError::NoRoute { topic } => write!(f, "该 topic 无路由信息: {}", topic),
            SendError::Broker { code, reason } => {
                write!(f, "broker 拒绝且不在重试白名单 code={}: {}", code, reason)
            }
            SendError::Interrupted { reason } => write!(f, "发送被中断: {}", reason),
            // Java 原文即英文句点结尾（"...return null." / "...threw exception."），此处原样透出。
            SendError::Selector { reason } => write!(f, "选择队列失败: {}", reason),
            SendError::Transaction { reason } => write!(f, "事务执行器为空: {}", reason),
            SendError::Connect { reason } => write!(f, "连接异常: {}", reason),
            SendError::Exhausted {
                attempts,
                brokers_sent,
                cost_ms,
                reason,
                response_code,
            } => write!(
                f,
                "Send [{}] times, still failed, cost [{}]ms, BrokersSent: {:?}, responseCode: {:?}, cause: {}",
                attempts, cost_ms, brokers_sent, response_code, reason
            ),
        }
    }
}

impl std::error::Error for SendError {}

// MqFaultStrategy —— 对齐 org.apache.rocketmq.client.latency.MQFaultStrategy
// （rocketmq-all-4.9.2 tag，client/.../latency/MQFaultStrategy.java:25-32）
//
// 延迟容错路由：按单次发送耗时（或隔离标记）把故障 broker 摘除一段时间，
// 选队列时优先可用且非上次的 broker（`selectOneMessageQueue`，Java:58-91），
// 实在没有可用时退化为“最不坏”的 broker（`pickOneAtLeast`，
// LatencyFaultToleranceImpl.java:66-89，排序口径为 `FaultItem.compareTo`
// LatencyFaultToleranceImpl.java:109-131）。
//
// 偏差：
// - `LatencyFaultToleranceImpl` 未单列类型，直接并入本策略的 `fault_table`
//  （`HashMap` + `Mutex`，Java 为 `ConcurrentHashMap`，LatencyFaultToleranceImpl.java:28）；
// - `pickOneAtLeast` 省略 `Collections.shuffle`（LatencyFaultToleranceImpl.java:75，
//   `HashMap` 遍历顺序本就非确定），直接按 `compareTo` 口径排序后取前半段轮询。

/// 故障项（Java: `LatencyFaultToleranceImpl.FaultItem`）。
#[derive(Debug, Clone)]
struct FaultItem {
    broker_name: String,
    current_latency_ms: u64,
    /// 该 broker 恢复可用的起始毫秒时间戳（Java: `startTimestamp`）
    start_timestamp_ms: u64,
}

/// 对齐 `org.apache.rocketmq.client.latency.MQFaultStrategy`。
pub struct MqFaultStrategy {
    /// Java: `sendLatencyFaultEnable`（默认 false）
    enabled: Mutex<bool>,
    /// Java: `latencyMax`（MQFaultStrategy.java:31 = `{50,100,550,1000,2000,3000,15000}`）
    latency_max: Mutex<[u64; 7]>,
    /// Java: `notAvailableDuration`（MQFaultStrategy.java:32 = `{0,0,30000,60000,120000,180000,600000}`）
    not_available_duration: Mutex<[u64; 7]>,
    /// Java: `LatencyFaultToleranceImpl.faultItemTable`
    fault_table: Mutex<HashMap<String, FaultItem>>,
    /// Java: `LatencyFaultToleranceImpl.whichItemWorst`
    which_item_worst: AtomicUsize,
}

impl MqFaultStrategy {
    /// Java: `new MQFaultStrategy()` 默认值（MQFaultStrategy.java:31-32）。
    pub fn new() -> Self {
        Self {
            enabled: Mutex::new(false),
            latency_max: Mutex::new([50, 100, 550, 1000, 2000, 3000, 15000]),
            not_available_duration: Mutex::new([0, 0, 30_000, 60_000, 120_000, 180_000, 600_000]),
            fault_table: Mutex::new(HashMap::new()),
            which_item_worst: AtomicUsize::new(0),
        }
    }

    /// Java: `isSendLatencyFaultEnable()`（`DefaultMQProducerImpl:1643` 透出）。
    pub fn is_send_latency_fault_enable(&self) -> bool {
        *self.enabled.lock().unwrap()
    }

    /// Java: `setSendLatencyFaultEnable(boolean)`（`DefaultMQProducerImpl:1647` 透出）。
    pub fn set_send_latency_fault_enable(&self, enabled: bool) {
        *self.enabled.lock().unwrap() = enabled;
    }

    /// Java: `getLatencyMax()`（`DefaultMQProducerImpl:1635` 透出）。
    pub fn latency_max(&self) -> [u64; 7] {
        *self.latency_max.lock().unwrap()
    }

    /// Java: `setLatencyMax(long[])`（`DefaultMQProducerImpl:1639` 透出）。
    pub fn set_latency_max(&self, values: [u64; 7]) {
        *self.latency_max.lock().unwrap() = values;
    }

    /// Java: `getNotAvailableDuration()`（`DefaultMQProducerImpl:1627` 透出）。
    pub fn not_available_duration(&self) -> [u64; 7] {
        *self.not_available_duration.lock().unwrap()
    }

    /// Java: `setNotAvailableDuration(long[])`（`DefaultMQProducerImpl:1631` 透出）。
    pub fn set_not_available_duration(&self, values: [u64; 7]) {
        *self.not_available_duration.lock().unwrap() = values;
    }

    /// Java: `updateFaultItem(brokerName, currentLatency, isolation)`（`DefaultMQProducerImpl:554` 透出）。
    /// 未启用延迟容错时为 no-op（与 Java 一致）。
    pub fn update_fault_item(&self, broker_name: &str, current_latency_ms: u64, isolation: bool) {
        if !self.is_send_latency_fault_enable() {
            return;
        }
        // Java: `computeNotAvailableDuration(isolation ? 30000 : currentLatency)`
        let latency = if isolation {
            ISOLATION_LATENCY_MS
        } else {
            current_latency_ms
        };
        let duration = self.compute_not_available_duration(latency);
        let mut table = self.fault_table.lock().unwrap();
        table.insert(
            broker_name.to_string(),
            FaultItem {
                broker_name: broker_name.to_string(),
                current_latency_ms,
                start_timestamp_ms: now_ms().saturating_add(duration),
            },
        );
    }

    /// Java: `LatencyFaultTolerance#isAvailable(brokerName)`。
    pub fn is_available(&self, broker_name: &str) -> bool {
        let table = self.fault_table.lock().unwrap();
        match table.get(broker_name) {
            None => true,
            Some(item) => now_ms() >= item.start_timestamp_ms,
        }
    }

    /// Java: `LatencyFaultTolerance#remove(brokerName)`。
    pub fn remove(&self, broker_name: &str) {
        self.fault_table.lock().unwrap().remove(broker_name);
    }

    /// Java: `computeNotAvailableDuration(currentLatency)` —— 自高档向下命中第一档。
    fn compute_not_available_duration(&self, current_latency_ms: u64) -> u64 {
        let latency_max = self.latency_max.lock().unwrap();
        let not_available = self.not_available_duration.lock().unwrap();
        for i in (0..latency_max.len()).rev() {
            if current_latency_ms >= latency_max[i] {
                return not_available[i];
            }
        }
        0
    }

    /// Java: `LatencyFaultToleranceImpl#pickOneAtLeast` —— 故障表非空时挑“最不坏”的 broker
    /// （LatencyFaultToleranceImpl.java:66-89；排序口径见 `FaultItem.compareTo` Java:109-131）。
    /// 偏差：省略 shuffle（见本节文档）。
    pub fn pick_one_at_least(&self) -> Option<String> {
        let table = self.fault_table.lock().unwrap();
        if table.is_empty() {
            return None;
        }
        let mut items: Vec<&FaultItem> = table.values().collect();
        // Java FaultItem.compareTo（LatencyFaultToleranceImpl.java:109-131）：
        // 可用（now >= startTimestamp，见 isAvailable Java:133-135）优先，
        // 其次 currentLatency 升序，再次 startTimestamp 升序。
        let now = now_ms();
        items.sort_by(|a, b| {
            let available_a = now >= a.start_timestamp_ms;
            let available_b = now >= b.start_timestamp_ms;
            available_b
                .cmp(&available_a)
                .then(a.current_latency_ms.cmp(&b.current_latency_ms))
                .then(a.start_timestamp_ms.cmp(&b.start_timestamp_ms))
        });
        let half = items.len() / 2;
        if half == 0 {
            return Some(items[0].broker_name.clone());
        }
        let i = self.which_item_worst.fetch_add(1, Ordering::SeqCst) % half;
        Some(items[i].broker_name.clone())
    }

    /// Java: `MQFaultStrategy#selectOneMessageQueue(tpInfo, lastBrokerName)`。
    /// - 启用容错：先找“可用且非上次”的队列，否则退化为 `pickOneAtLeast` 的 broker，
    ///   再否则纯轮询；
    /// - 未启用：退化为 `TopicPublishInfo#selectOneMessageQueue(lastBrokerName)`（轮询 + 避让上次）。
    pub fn select_one_message_queue(
        &self,
        queues: &[MessageQueue],
        last_broker_name: Option<&str>,
        round_robin: &AtomicUsize,
    ) -> Option<MessageQueue> {
        if queues.is_empty() {
            return None;
        }
        if self.is_send_latency_fault_enable() {
            let index = round_robin.fetch_add(1, Ordering::SeqCst);
            for i in 0..queues.len() {
                let pos = index.wrapping_add(i) % queues.len();
                let mq = &queues[pos];
                if self.is_available(&mq.broker_name)
                    && last_broker_name.map(|l| l != mq.broker_name).unwrap_or(true)
                {
                    return Some(mq.clone());
                }
            }
            if let Some(not_best) = self.pick_one_at_least() {
                let write_nums = queues.iter().filter(|q| q.broker_name == not_best).count();
                if write_nums > 0 {
                    if let Some(mut mq) = plain_select(queues, round_robin) {
                        mq.broker_name = not_best;
                        mq.queue_id =
                            (round_robin.fetch_add(1, Ordering::SeqCst) % write_nums) as i32;
                        return Some(mq);
                    }
                } else {
                    self.remove(&not_best);
                }
            }
            return plain_select(queues, round_robin);
        }
        plain_select_avoid(queues, last_broker_name, round_robin)
    }
}

impl Default for MqFaultStrategy {
    fn default() -> Self {
        Self::new()
    }
}

/// Java: `TopicPublishInfo#selectOneMessageQueue()` —— 递增取模纯轮询。
fn plain_select(queues: &[MessageQueue], round_robin: &AtomicUsize) -> Option<MessageQueue> {
    if queues.is_empty() {
        return None;
    }
    let pos = round_robin.fetch_add(1, Ordering::SeqCst) % queues.len();
    Some(queues[pos].clone())
}

/// Java: `TopicPublishInfo#selectOneMessageQueue(lastBrokerName)` —— 轮询并避开上次 broker，
/// 全命中则退化为纯轮询。
fn plain_select_avoid(
    queues: &[MessageQueue],
    last_broker_name: Option<&str>,
    round_robin: &AtomicUsize,
) -> Option<MessageQueue> {
    match last_broker_name {
        None => plain_select(queues, round_robin),
        Some(last) => {
            let index = round_robin.fetch_add(1, Ordering::SeqCst);
            for i in 0..queues.len() {
                let pos = index.wrapping_add(i) % queues.len();
                if queues[pos].broker_name != last {
                    return Some(queues[pos].clone());
                }
            }
            plain_select(queues, round_robin)
        }
    }
}

/// 当前毫秒时间戳（Java: `System.currentTimeMillis()`）。
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// 隔离标记换算的延迟（Java: `updateFaultItem` 中 `isolation ? 30000 : currentLatency`）。
const ISOLATION_LATENCY_MS: u64 = 30_000;

/// 进程内单 broker 的逻辑名（`MessageQueue.broker_name` 取值；Java 对应各 broker 的 `brokerName`）。
pub const IN_PROCESS_BROKER_NAME: &str = "InProcessBroker";

/// 进程内 broker 错误串 → `ResponseCode` 映射。
/// 偏差：Java 以 broker 回包 `responseCode` 为准；进程内形态无回包，按
/// `PutMessageStatus` 字符串映射（非法类 → `MESSAGE_ILLEGAL=13`，其余 → `SYSTEM_ERROR=1`）。
fn broker_reason_code(reason: &str) -> i32 {
    match reason {
        "MESSAGE_ILLEGAL" | "MESSAGE_SIZE_EXCEEDED" | "PROPERTIES_SIZE_EXCEEDED" => {
            RESPONSE_MESSAGE_ILLEGAL
        }
        _ => RESPONSE_SYSTEM_ERROR,
    }
}

// ---------------------------------------------------------------------------
// DefaultMQProducer —— 对齐 org.apache.rocketmq.client.producer.DefaultMQProducer
// ---------------------------------------------------------------------------

/// 发送内核可替换点（测试/传输替换 seam；Java 对应 `MQClientAPIImpl#sendMessage`）。
/// 参数：消息、可写队列、本次尝试剩余超时（毫秒）。
pub type SendKernel =
    Arc<dyn Fn(&mut Message, &MessageQueue, u64) -> Result<SendResult, SendKernelError> + Send + Sync>;

/// 生产者。Java 版经 NettyRemotingClient 发送；此处直连进程内 Broker 桥。
///
/// 对齐的关键行为（Java `DefaultMQProducerImpl#sendDefaultImpl/sendKernelImpl`）：
/// - 超时熔断：每次尝试前 `timeout < costTime` 即错（L600-604），`sendKernelImpl` 内同样检查
///   （L866-869）；重试之间无固定 sleep（旧代码的 `sleep(1000ms)` 为偏差，已删除）
/// - 按 broker 选队列：`selectOneMessageQueue(tpInfo, lastBrokerName)` 重试避开上次 broker（L550）
/// - 延迟容错：`updateFaultItem` 按 RT/隔离标记摘除故障 broker（L554；`MQFaultStrategy`）
/// - 非 `SEND_OK` 时按 `retryAnotherBrokerWhenNotStoreOK` 决定换 broker 重试（L615-619）
/// - `MQBrokerException` 命中 `retryResponseCodes` 白名单才重试（L645-653）
/// - 重试耗尽返回结构化 `SendError`（L669-696），不再 panic
pub struct DefaultMQProducer {
    /// Java: producerGroup
    pub producer_group: String,
    /// Java: createTopicKey —— 自动建 Topic 的 Key
    pub create_topic_key: String,
    /// Java: retryTimesWhenSendFailed（默认 2）
    pub retry_times_when_send_failed: u32,
    /// Java: `retryTimesWhenSendAsyncFailed` (default 2, DefaultMQProducer.java).
    pub retry_times_when_send_async_failed: u32,
    /// Java: `compressMsgBodyOverHowmuch` (default 4K, DefaultMQProducer.java).
    /// Deviation: retained as config only; see `compress_msg_body_over_howmuch` docs on D1 send path.
    pub compress_msg_body_over_howmuch: usize,
    /// Java: `maxMessageSize` (default 4M, DefaultMQProducer.java); `check_message` limit.
    pub max_message_size: usize,
    /// Java: `defaultTopicQueueNums` (default 4, DefaultMQProducer.java).
    pub default_topic_queue_nums: u32,
    /// Java: `ClientConfig#vipChannelEnabled` (default false, ClientConfig.java).
    vip_channel_enabled: AtomicBool,
    /// Java: `MQClientFactory#getMQClientAPIImpl()` (D1; None = in-process only).
    client_api: Mutex<Option<Arc<MQClientAPIImpl>>>,
    /// Java: sendMsgTimeout（默认 3000ms）
    pub send_msg_timeout_ms: u64,
    /// Java: retryAnotherBrokerWhenNotStoreOK（默认 false）
    pub retry_another_broker_when_not_store_ok: bool,
    /// Java: retryResponseCodes 白名单（默认 6 项，见 `default_retry_response_codes`）
    pub retry_response_codes: HashSet<i32>,
    /// Java: `MQFaultStrategy mqFaultStrategy`（`DefaultMQProducerImpl:121`）
    fault_strategy: MqFaultStrategy,
    /// Java: `TopicPublishInfo.sendWhichQueue`（`ThreadLocalIndex`，进程内共享一个即可）
    round_robin: AtomicUsize,
    /// 路由用逻辑 broker 名表（默认单元素；`set_routing_broker_names` 可配多名以演练避让）。
    /// 偏差：进程内单 broker 形态下多逻辑名共用同一传输（`InProcessBroker`），仅路由层区分。
    routing_broker_names: Mutex<Vec<String>>,
    /// 发送内核替换点（默认 `None` → 走 `InProcessBroker::put_message`）。
    send_kernel_override: Mutex<Option<SendKernel>>,
    /// Java: `MQClientFactory#getMQClientAPIImpl()` 的 37 发射口（`endTransactionOneway`
    /// 经此发出；`TransactionMQProducer` 的 `end_sender` 同例，见
    /// `DefaultMQProducerImpl-tx.java:1373-1374`，超时取 `sendMsgTimeout`）。
    /// 默认 `TcpEndTransactionSender`；`set_end_transaction_sender` 可注入
    /// Fake（`send_kernel_override` 同构）。
    end_sender: Mutex<Arc<dyn EndTransactionSender>>,
    /// Java: `DefaultMQProducer#namespace`（selector 面剥离/重挂用；
    /// `sendDefaultImpl` 面经 `mq_client_api` 层命名空间处理，此处仅 select 面使用）。
    namespace: Mutex<String>,
    /// Java: `MQClientFactory#clientId`（`ip@instanceName` 形；`prepareSendRequest`
    /// 注入 `REPLY_TO_CLIENT` 用）。进程内无实例名概念，默认
    /// `<group>@in-process-<pid>`，`set_client_id` 可覆盖。
    client_id: Mutex<String>,
    /// Java: `ServiceState#serviceState`（`start/shutdown` 幂等门禁）。
    /// 偏差：仅 `CREATE_JUST/RUNNING/SHUTDOWN_ALREADY` 三态中的布尔投影，
    /// 防止重复 `start` 多计 `producerNum`。
    started: AtomicBool,
    /// Java: `DefaultMQProducerImpl#getCheckListener()`（新版 `TransactionListener`
    /// 存量；`:1251` 双空检查与 `:1286-1289` executer 为空回落均取自此处）。
    /// `TransactionMQProducer` 存量 listener 经此注入发送入口（见 `set_check_listener`）。
    check_listener: Mutex<Option<Arc<dyn TransactionListener>>>,
    /// Java: `DefaultMQProducerImpl#checkForbiddenHookList`。
    check_forbidden_hooks: Mutex<Vec<Arc<dyn CheckForbiddenHook>>>,
    /// Java: `DefaultMQProducerImpl#sendMessageHookList`。
    send_message_hooks: Mutex<Vec<Arc<dyn SendMessageHook>>>,
    /// Java: `DefaultMQProducerImpl#endTransactionHookList`。
    end_transaction_hooks: Mutex<Vec<Arc<dyn EndTransactionHook>>>,
    /// Java: `DefaultMQProducer#traceDispatcher`（`enableMsgTrace=true` 时装配；
    /// 缺省 `None` = trace OFF，`SendMessageTraceHookImpl` 未注册即零记录）。
    trace_dispatcher: Mutex<Option<Arc<AsyncTraceDispatcher>>>,
    /// 进程内 broker 桥（remoting 层落地前的过渡形态）
    broker: Arc<crate::broker::in_process::InProcessBroker>,
}

impl DefaultMQProducer {
    /// Java: DefaultMQProducer(String producerGroup)
    pub fn new(
        producer_group: &str,
        broker: Arc<crate::broker::in_process::InProcessBroker>,
    ) -> Self {
        Self {
            producer_group: producer_group.to_string(),
            create_topic_key: crate::common::mix_all::DEFAULT_TOPIC.to_string(),
            retry_times_when_send_failed: 2,
            retry_times_when_send_async_failed: 2,
            compress_msg_body_over_howmuch: 4 * 1024,
            max_message_size: 1024 * 1024 * 4,
            default_topic_queue_nums: 4,
            vip_channel_enabled: AtomicBool::new(false),
            client_api: Mutex::new(None),
            send_msg_timeout_ms: 3000,
            retry_another_broker_when_not_store_ok: false,
            retry_response_codes: default_retry_response_codes(),
            fault_strategy: MqFaultStrategy::new(),
            round_robin: AtomicUsize::new(0),
            routing_broker_names: Mutex::new(vec![IN_PROCESS_BROKER_NAME.to_string()]),
            send_kernel_override: Mutex::new(None),
            end_sender: Mutex::new(Arc::new(super::mq_client_api::TcpEndTransactionSender)),
            namespace: Mutex::new(String::new()),
            client_id: Mutex::new(format!(
                "{}@in-process-{}",
                producer_group,
                std::process::id()
            )),
            started: AtomicBool::new(false),
            check_listener: Mutex::new(None),
            check_forbidden_hooks: Mutex::new(Vec::new()),
            send_message_hooks: Mutex::new(Vec::new()),
            end_transaction_hooks: Mutex::new(Vec::new()),
            trace_dispatcher: Mutex::new(None),
            broker,
        }
    }

    /// Java: start() —— `DefaultMQProducerImpl#start` 经 `startScheduledTask`
    ///（`DefaultMQProducerImpl-tx.java:238-251`）做两件事：上报 producerGroup
    /// 心跳 + `producerNum.incrementAndGet() == 1` 时起 `scanExpiredRequest`
    /// 定时器（`scheduleAtFixedRate(scan, 3s, 1s)`）。
    /// 进程内直连形态：心跳无（无 MQClientInstance），仅保留调度语义——
    /// `started` 门禁保证幂等，首个 producer 起后台扫描线程（3s 后每 1s 一次）。
    pub fn start(&self) {
        if self.started.swap(true, Ordering::SeqCst) {
            return;
        }
        if RequestFutureTable::inc_producer_num() == 1 {
            start_request_scan_thread();
        }
    }

    /// Java: shutdown() —— `DefaultMQProducerImpl#shutdown(true)`
    ///（`DefaultMQProducerImpl-tx.java:266-291`）：注销 producer、停 async
    /// 发送器、`producerNum.decrementAndGet() == 0` 时停扫描线程。
    /// 此处为计数归零即停后台线程（`started` 门禁保证只计一次）。
    pub fn shutdown(&self) {
        if !self.started.swap(false, Ordering::SeqCst) {
            return;
        }
        if RequestFutureTable::dec_producer_num() == 0 {
            stop_request_scan_thread();
        }
    }

    /// Java: `MQClientFactory#getClientId` 对应位（`prepareSendRequest` 取用）。
    pub fn get_client_id(&self) -> String {
        self.client_id.lock().unwrap().clone()
    }

    /// 覆盖默认 clientId（单测/宿主注入确定性 ID 用）。
    pub fn set_client_id(&self, client_id: &str) {
        *self.client_id.lock().unwrap() = client_id.to_string();
    }

    /// Java: `selectOneMessageQueue(tpInfo, lastBrokerName)`（`DefaultMQProducerImpl:550`）。
    /// 返回 `None` 仅当路由表为空。
    pub fn select_one_message_queue(
        &self,
        topic: &str,
        last_broker_name: Option<&str>,
    ) -> Option<MessageQueue> {
        let routing = self.routing_table(topic);
        self.fault_strategy.select_one_message_queue(
            &routing,
            last_broker_name,
            &self.round_robin,
        )
    }

    /// Java: `updateFaultItem(brokerName, currentLatency, isolation)`（`DefaultMQProducerImpl:554`）。
    pub fn update_fault_item(&self, broker_name: &str, current_latency_ms: u64, isolation: bool) {
        self.fault_strategy
            .update_fault_item(broker_name, current_latency_ms, isolation);
    }

    /// Java: `isSendLatencyFaultEnable()`（`DefaultMQProducerImpl:1643`）。
    pub fn is_send_latency_fault_enable(&self) -> bool {
        self.fault_strategy.is_send_latency_fault_enable()
    }

    /// Java: `setSendLatencyFaultEnable(boolean)`（`DefaultMQProducerImpl:1647`）。
    pub fn set_send_latency_fault_enable(&self, enabled: bool) {
        self.fault_strategy.set_send_latency_fault_enable(enabled);
    }

    /// Java: `getLatencyMax()`（`DefaultMQProducerImpl:1635`）。
    pub fn latency_max(&self) -> [u64; 7] {
        self.fault_strategy.latency_max()
    }

    /// Java: `setLatencyMax(long[])`（`DefaultMQProducerImpl:1639`）。
    pub fn set_latency_max(&self, values: [u64; 7]) {
        self.fault_strategy.set_latency_max(values);
    }

    /// Java: `getNotAvailableDuration()`（`DefaultMQProducerImpl:1627`）。
    pub fn not_available_duration(&self) -> [u64; 7] {
        self.fault_strategy.not_available_duration()
    }

    /// Java: `setNotAvailableDuration(long[])`（`DefaultMQProducerImpl:1631`）。
    pub fn set_not_available_duration(&self, values: [u64; 7]) {
        self.fault_strategy.set_not_available_duration(values);
    }

    /// 设置路由用逻辑 broker 名表（默认 `[IN_PROCESS_BROKER_NAME]`）。
    /// 偏差：见 `routing_broker_names` 字段注释。
    pub fn set_routing_broker_names(&self, names: Vec<String>) {
        *self.routing_broker_names.lock().unwrap() = names;
    }

    /// 设置发送内核替换点（Java 对应 `MQClientAPIImpl#sendMessage` 的可替换传输）。
    /// 主要用于单测编排 `Remoting/Broker/Interrupted` 故障；`None` 恢复直连。
    pub fn set_send_kernel(&self, kernel: Option<SendKernel>) {
        *self.send_kernel_override.lock().unwrap() = kernel;
    }

    /// 设置 37 发射口（`endTransactionOneway` 的可替换传输；默认
    /// `TcpEndTransactionSender`）。单测注入 Fake 以断言
    /// `EndTransactionRequestHeader` 的装配（`set_send_kernel` 同构）。
    pub fn set_end_transaction_sender(&self, sender: Arc<dyn EndTransactionSender>) {
        *self.end_sender.lock().unwrap() = sender;
    }

    /// Java: `TransactionMQProducer#setTransactionListener` 存量语义
    /// （`DefaultMQProducerImpl#getCheckListener` 取数口）。
    /// 设置后 `send_message_in_transaction` 在 executer 为空时回落此 listener
    ///（`:1286-1289`），且双空检查（`:1251`）把它计入。
    pub fn set_check_listener(&self, listener: Arc<dyn TransactionListener>) {
        *self.check_listener.lock().unwrap() = Some(listener);
    }

    // Wave D3 —— hook 注册与分发 + trace 门面
    //
    // 对齐 `DefaultMQProducerImpl#registerCheckForbiddenHook / hasCheckForbiddenHook /
    // executeCheckForbiddenHook(:950-956)`、`registerSendMessageHook / hasSendMessageHook /
    // executeSendMessageHookBefore(:962-972) / executeSendMessageHookAfter(:974-984)`、
    // `registerEndTransactionHook / hasEndTransactionHook / executeEndTransactionHook(:990-1000) /
    // doExecuteEndTransactionHook(:1002-1015)`（行号均为 tag 42df791
    // `DefaultMQProducerImpl.java` 原文）。
    //
    // - checkForbidden 无 try/catch（首错直抛，调用方按 `MQClientException` 口径
    //   进隔离重试，见 `send_kernel_impl` 注记）；send/end 逐钩子
    //   `catch (Throwable)` 后继续（此处 `catch_unwind` 等价）；
    // - `enableMsgTrace` 对齐 `DefaultMQProducer.java:243-261` 构造块
    //   （`enableMsgTrace=true` 才建 dispatcher + 注册两个 trace 钩子，
    //   初始化失败吞错；缺省 OFF）。

    /// Java: `registerCheckForbiddenHook`（`DefaultMQProducerImpl.java:registerCheckForbiddenHook`）
    pub fn register_check_forbidden_hook(&self, hook: Arc<dyn CheckForbiddenHook>) {
        self.check_forbidden_hooks.lock().unwrap().push(hook);
    }

    /// Java: `hasCheckForbiddenHook`（`:946-948`）
    pub fn has_check_forbidden_hook(&self) -> bool {
        !self.check_forbidden_hooks.lock().unwrap().is_empty()
    }

    /// Java: `executeCheckForbiddenHook`（`:950-956`；无 try/catch，首 `Err` 直返）。
    pub fn execute_check_forbidden_hook(&self, ctx: &CheckForbiddenContext) -> Result<(), String> {
        for hook in self.check_forbidden_hooks.lock().unwrap().iter() {
            hook.check_forbidden(ctx)?;
        }
        Ok(())
    }

    /// Java: `registerSendMessageHook`
    pub fn register_send_message_hook(&self, hook: Arc<dyn SendMessageHook>) {
        self.send_message_hooks.lock().unwrap().push(hook);
    }

    /// Java: `hasSendMessageHook`
    pub fn has_send_message_hook(&self) -> bool {
        !self.send_message_hooks.lock().unwrap().is_empty()
    }

    /// Java: `executeSendMessageHookBefore`（`:962-972`；逐钩子吞错继续）。
    pub fn execute_send_message_hook_before(&self, ctx: &mut SendMessageContext) {
        for hook in self.send_message_hooks.lock().unwrap().iter() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook.send_message_before(ctx);
            }));
        }
    }

    /// Java: `executeSendMessageHookAfter`（`:974-984`；逐钩子吞错继续）。
    pub fn execute_send_message_hook_after(&self, ctx: &mut SendMessageContext) {
        for hook in self.send_message_hooks.lock().unwrap().iter() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook.send_message_after(ctx);
            }));
        }
    }

    /// Java: `registerEndTransactionHook`
    pub fn register_end_transaction_hook(&self, hook: Arc<dyn EndTransactionHook>) {
        self.end_transaction_hooks.lock().unwrap().push(hook);
    }

    /// Java: `hasEndTransactionHook`
    pub fn has_end_transaction_hook(&self) -> bool {
        !self.end_transaction_hooks.lock().unwrap().is_empty()
    }

    /// Java: `executeEndTransactionHook`（`:990-1000`；逐钩子吞错继续）。
    pub fn execute_end_transaction_hook(&self, ctx: &EndTransactionContext) {
        for hook in self.end_transaction_hooks.lock().unwrap().iter() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook.end_transaction(ctx);
            }));
        }
    }

    /// Java: `doExecuteEndTransactionHook(msg, msgId, brokerAddr, state, fromCheck)`
    /// （`:1002-1015`；`hasEndTransactionHook` 为空跳过）。
    /// 偏差：`brokerAddr`（Java 为 `findBrokerAddressInPublish` 查到的地址）
    /// 进程内无地址表，传逻辑 broker 名（`send_result.message_queue_broker_name`）。
    pub fn do_execute_end_transaction_hook(
        &self,
        msg: &Message,
        msg_id: &str,
        broker_name: &str,
        state: LocalTransactionState,
        from_transaction_check: bool,
    ) {
        if !self.has_end_transaction_hook() {
            return;
        }
        let ctx = EndTransactionContext {
            producer_group: self.producer_group.clone(),
            message: msg.clone(),
            broker_addr: broker_name.to_string(),
            msg_id: msg_id.to_string(),
            transaction_id: msg
                .get_property(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
                .cloned()
                .filter(|s| !s.is_empty())
                .unwrap_or_default(),
            transaction_state: state,
            from_transaction_check,
        };
        self.execute_end_transaction_hook(&ctx);
    }

    /// Java: `DefaultMQProducer(namespace, group, rpcHook, enableMsgTrace,
    /// customizedTraceTopic)` 构造块（`DefaultMQProducer.java:243-261`）的
    /// trace 半段：建 `AsyncTraceDispatcher(PRODUCE)` + 注册
    /// `SendMessageTraceHookImpl` / `EndTransactionTraceHookImpl`。
    /// `setHostProducer(clientId)` 收敛为 `set_host_client_id(get_client_id())`
    /// （`EndTransactionTraceHookImpl` 唯一用途，见该钩子注记）。
    /// Java 外层 `try/catch (Throwable)` + error 日志：此处装配无 fallible 点，
    /// 直接完成（`traceDispatcher` 即本字段）。
    pub fn enable_msg_trace(&self, customized_trace_topic: Option<&str>) {
        let dispatcher = Arc::new(AsyncTraceDispatcher::new(
            &self.producer_group,
            DispatcherType::Produce,
            customized_trace_topic,
        ));
        dispatcher.set_host_client_id(&self.get_client_id());
        self.register_send_message_hook(Arc::new(SendMessageTraceHookImpl::new(
            Arc::clone(&dispatcher),
        )));
        self.register_end_transaction_hook(Arc::new(EndTransactionTraceHookImpl::new(
            Arc::clone(&dispatcher),
        )));
        *self.trace_dispatcher.lock().unwrap() = Some(dispatcher);
    }

    /// trace dispatcher 投影（`flush`/`shutdown`/断言门用；`None` = OFF）。
    pub fn trace_dispatcher(&self) -> Option<Arc<AsyncTraceDispatcher>> {
        self.trace_dispatcher.lock().unwrap().clone()
    }

    /// trace 上报排空（`AsyncTraceDispatcher#flush` 调用方驱动口径；OFF 时 no-op）。
    pub fn flush_trace(&self) -> Result<(), String> {
        if let Some(d) = self.trace_dispatcher() {
            return d.flush();
        }
        Ok(())
    }

    /// 当前线程可跨线程快照（async/batch 线程用；`Vec<Arc<..>>` 克隆廉价）。
    /// 偏差：快照时复制列表（Java 持 live `ArrayList` 引用；发送中途注册的钩子
    /// 对已快照发送不可见，文档至此）。
    fn hook_snapshot(&self) -> SendHookSnapshot {
        SendHookSnapshot {
            producer_group: self.producer_group.clone(),
            born_host: self.get_client_id(),
            namespace: self.get_namespace(),
            check_forbidden: self.check_forbidden_hooks.lock().unwrap().clone(),
            send_hooks: self.send_message_hooks.lock().unwrap().clone(),
        }
    }

    /// Java: `DefaultMQProducer#setNamespace`（selector 面剥离/重挂用）。
    pub fn set_namespace(&self, namespace: &str) {
        *self.namespace.lock().unwrap() = namespace.to_string();
    }

    /// Java: `DefaultMQProducer#getNamespace`。
    pub fn get_namespace(&self) -> String {
        self.namespace.lock().unwrap().clone()
    }

    /// Java: `send(Message msg)` → `sendDefaultImpl(msg, SYNC, null, sendMsgTimeout)`
    /// （`DefaultMQProducerImpl:1333-1336`）。失败返回结构化 `SendError`，不再 panic。
    pub fn send(&self, msg: &mut Message) -> Result<SendResult, SendError> {
        self.send_with_timeout(msg, self.send_msg_timeout_ms)
    }

    /// Java: `send(Message msg, long timeout)` → `sendDefaultImpl(msg, SYNC, null, timeout)`
    /// （`DefaultMQProducerImpl:1389-1392`）。
    pub fn send_with_timeout(
        &self,
        msg: &mut Message,
        timeout_ms: u64,
    ) -> Result<SendResult, SendError> {
        self.send_default_impl(msg, timeout_ms)
    }

    /// 兼容垫片（偏差）：旧签名 `send(&mut Message)->SendResult` 在耗尽时 panic。
    /// Java 原文抛 `MQClientException`；请迁移到 `send / send_with_timeout`
    ///（返回 `Result<SendResult, SendError>`）。失败时仍 panic，仅供过渡。
    #[deprecated(
        note = "旧 send 签名耗尽时 panic；请改用返回 Result 的 send / send_with_timeout（对齐 Java MQClientException）"
    )]
    pub fn send_or_panic(&self, msg: &mut Message) -> SendResult {
        match self.send(msg) {
            Ok(result) => result,
            Err(e) => panic!("发送失败: {}", e),
        }
    }

    /// Java: `send(Message msg, MessageQueueSelector selector, Object arg)`
    /// → `send(msg, selector, arg, sendMsgTimeout)`（`DefaultMQProducerImpl-tx.java:1131-1134`）。
    pub fn send_with_selector(
        &self,
        msg: &mut Message,
        selector: &dyn MessageQueueSelector,
        arg: &str,
    ) -> Result<SendResult, SendError> {
        self.send_with_selector_timeout(msg, selector, arg, self.send_msg_timeout_ms)
    }

    /// Java: `send(Message msg, MessageQueueSelector selector, Object arg, long timeout)`
    /// → `sendSelectImpl(msg, selector, arg, SYNC, null, timeout)` 同步分支
    /// （`DefaultMQProducerImpl-tx.java:1136-1139/1152-1184`）：选择阶段走
    /// `select_route`，命中后单次 `send_kernel_impl`（无 `sendDefaultImpl` 式重试循环）。
    pub fn send_with_selector_timeout(
        &self,
        msg: &mut Message,
        selector: &dyn MessageQueueSelector,
        arg: &str,
        timeout_ms: u64,
    ) -> Result<SendResult, SendError> {
        // Java `sendSelectImpl:1148`（SYNC 入口 :574 同理）：路由查找前先
        // `Validators.checkMessage(msg, defaultMQProducer)`；非法消息直接
        // `MQClientException(MESSAGE_ILLEGAL)`，不触路由/选择器。口径与
        // `send_default_impl_with_retries` 同构（`Broker{MESSAGE_ILLEGAL}`）。
        if let Err(reason) = check_message(msg, self.max_message_size) {
            return Err(SendError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason,
            });
        }
        let begin = now_ms();
        let namespace = self.get_namespace();
        let user_topic = without_namespace(&msg.topic, &namespace);
        let routing = self.routing_table(&user_topic);
        let (user_topic, namespaced_mq, remain) =
            select_route(&routing, msg, selector, arg, &namespace, begin, timeout_ms)?;
        // Java L743: uniq 注入在选择之后、进内核之前——选择器永远看不到 UNIQ_KEY。
        crate::common::message::set_uniq_id(msg);
        // Java: 内核期间 msg 保持用户态 topic，仅 mq 重挂命名空间
        // （L1162 `queueWithNamespace`；msg 前缀重挂从未发生，
        // finally L909-912 只做 `setTopic(withoutNamespace(...))` 剥离还原）。
        msg.topic = user_topic.clone();
        let result = self.send_kernel_impl(msg, &namespaced_mq, remain, CommunicationMode::Sync);
        msg.topic = user_topic;
        // 偏差：Java `sendSelectImpl` 成功/失败后均不碰 `MQFaultStrategy`
        // （队列由用户选择器指定，不走故障规避）；此处同样不更新 fault 表。
        result.map_err(|e| Self::select_kernel_error(e, &namespaced_mq, begin))
    }

    /// Java: `sendOneway(Message msg, MessageQueueSelector selector, Object arg)`
    /// → `sendSelectImpl(msg, selector, arg, ONEWAY, null, sendMsgTimeout)`
    /// （`DefaultMQProducerImpl-tx.java:1239-1246`）。
    ///
    /// 进程内形态：经 `send_kernel_impl` 单次发送后丢弃结果（无回包等待，
    /// 对齐 `sendKernelImpl` ONEWAY 分支 `invokeOneway` 后直接返回 null）。
    ///
    /// Java select-oneway L1241-1246 把 `MQBrokerException` 包成
    /// `MQClientException("unknown exception")` 再抛；见 `wrap_broker_unknown`。
    pub fn send_oneway_with_selector(
        &self,
        msg: &mut Message,
        selector: &dyn MessageQueueSelector,
        arg: &str,
    ) -> Result<(), SendError> {
        self.send_with_selector_timeout(msg, selector, arg, self.send_msg_timeout_ms)
            .map(|_| ())
            .map_err(|e| Self::wrap_broker_unknown(e, false))
    }

    /// Java: `send(Message msg, MessageQueueSelector selector, Object arg, SendCallback sendCallback)`
    /// （L1185-1189）经 `getAsyncSenderExecutor().submit(...)`（L1204-1234）：
    /// 线程内 `sendSelectImpl(..., ASYNC, sendCallback, timeout - cost)`，异常进
    /// `sendCallback.onException`，超时直接进 `onException("call timeout")`。
    ///
    /// std-only 形态：`std::thread` 代替执行器（B1 `send_message_async` 同构）；
    /// 回调复用 `super::mq_client_api::SendCallback`（与 B1 同一 trait，不另造）。
    /// 选择/发送失败一律进 `callback.on_exception`，仅线程创建失败同步返回 `Err`。
    pub fn send_async_with_selector(
        &self,
        msg: &Message,
        selector: Arc<dyn MessageQueueSelector>,
        arg: &str,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
    ) -> Result<(), SendError> {
        self.send_async_with_selector_timeout(
            msg,
            selector,
            arg,
            callback,
            self.send_msg_timeout_ms,
        )
    }

    /// `send_async_with_selector` 的 timeout 变体（超时扣减语义，Java L1204-1234 口径）。
    pub fn send_async_with_selector_timeout(
        &self,
        msg: &Message,
        selector: Arc<dyn MessageQueueSelector>,
        arg: &str,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
        timeout_ms: u64,
    ) -> Result<(), SendError> {
        let begin = now_ms();
        let namespace = self.get_namespace();
        let user_topic = without_namespace(&msg.topic, &namespace);
        let routing = self.routing_table(&user_topic);
        let mut owned = msg.clone();
        let arg_owned = arg.to_string();
        // Java select-async L1213-1214: `if (timeout > costTime)` 才 submit，
        // 否则直接 `onException(call timeout)`（`timeout <= cost` 即超时，
        // 与 `select_route` 内的 `timeout < cost` 熔断是两道不同的门）。
        let submit_cost = now_ms().saturating_sub(begin);
        if timeout_ms <= submit_cost {
            let e = SendError::CallTimeout {
                cost_ms: submit_cost,
                timeout_ms,
            };
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                callback.on_exception(e.to_string())
            }));
            return Ok(());
        }
        // 线程只带快照（替换内核 + 桥引用 + 消息克隆），不借用 `self`
        //（Java `getAsyncSenderExecutor().submit(...)` 同为快照语义，L1204-1234）。
        // Wave D3：钩子快照同行，线程内跑 `kernel_with_hooks`（ASYNC 口径）。
        let kernel_override = self.send_kernel_override.lock().unwrap().clone();
        let hooks = self.hook_snapshot();
        let broker = self.broker.clone();
        std::thread::Builder::new()
            .name("rmq-select-async".to_string())
            .spawn(move || {
                let (user_topic, namespaced_mq, remain) = match select_route(
                    &routing,
                    &owned,
                    &*selector,
                    &arg_owned,
                    &namespace,
                    begin,
                    timeout_ms,
                ) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            callback.on_exception(
                                Self::wrap_broker_unknown(e, true).to_string(),
                            )
                        }));
                        return;
                    }
                };
                // Java L743 口径：uniq 注入在选择之后；msg 保持用户态 topic，
                // 仅 mq 重挂（L1162）。选择器看到的永远是无 UNIQ 的用户态消息。
                crate::common::message::set_uniq_id(&mut owned);
                owned.topic = user_topic;
                let result = Self::kernel_with_hooks(
                    &hooks,
                    &kernel_override,
                    &broker,
                    &mut owned,
                    &namespaced_mq,
                    remain,
                    CommunicationMode::Async,
                );
                let mapped = result
                    .map_err(|e| Self::select_kernel_error(e, &namespaced_mq, begin))
                    .map_err(|e| Self::wrap_broker_unknown(e, true));
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match mapped {
                    Ok(r) => callback.on_success(r),
                    Err(e) => callback.on_exception(e.to_string()),
                }));
            })
            .map(|_| ())
            .map_err(|e| SendError::Selector {
                reason: format!("async sender executor rejected: {}", e),
            })
    }

    /// `sendSelectImpl` 内核错误 → `SendError` 映射（单次发送，无重试循环）。
    ///
    /// Java: `sendSelectImpl` 内 kernel 异常直接抛出（`throws MQClientException,`
    /// `RemotingException, MQBrokerException, InterruptedException`，L1141-1146）；
    /// Rust 侧 `SendError` 无 `Remoting` 变体，故 `Remoting` 按本文件耗尽分支同构口径
    /// 折为单次 `Exhausted`（`attempts = 1`，`responseCode` 按 kind 映射，
    /// 见 `send_default_impl` 耗尽段）。
    ///
    /// 偏差：纯函数，不更新 fault 表（见 `send_with_selector_timeout` 注记）。
    ///
    /// Java select-async L1216-1221 `catch (MQBrokerException e)`
    /// → `throw new MQClientException("unknownn exception", e)`（原文双 n 拼写）
    /// 再进 `onException`；select-oneway L1241-1246 同理单 n `"unknown exception"`。
    /// SYNC 面直抛 `MQBrokerException`，不包装。Rust 侧折为改写 `reason` 前缀
    /// （`SendError::Broker` 保留 code 可断言）。
    fn wrap_broker_unknown(e: SendError, async_mode: bool) -> SendError {
        match e {
            SendError::Broker { code, reason } => SendError::Broker {
                code,
                reason: if async_mode {
                    format!("unknownn exception: {}", reason)
                } else {
                    format!("unknown exception: {}", reason)
                },
            },
            other => other,
        }
    }
    fn select_kernel_error(e: SendKernelError, mq: &MessageQueue, begin_ms: u64) -> SendError {        match e {
            SendKernelError::Broker { code, reason } => SendError::Broker { code, reason },
            SendKernelError::Interrupted { reason } => SendError::Interrupted { reason },
            SendKernelError::Remoting { kind, reason } => {
                let cost = now_ms().saturating_sub(begin_ms);
                let response_code = match kind {
                    RemotingKind::Connect => client_error_code::CONNECT_BROKER_EXCEPTION,
                    RemotingKind::Timeout => client_error_code::ACCESS_BROKER_TIMEOUT,
                    RemotingKind::Other => client_error_code::BROKER_NOT_EXIST_EXCEPTION,
                };
                SendError::Exhausted {
                    attempts: 1,
                    brokers_sent: vec![mq.broker_name.clone()],
                    cost_ms: cost,
                    reason,
                    response_code: Some(response_code),
                }
            }
        }
    }

    /// 当前 topic 的路由表（`MessageQueue` 列表；Java: `TopicPublishInfo.messageQueueList`）。
    /// 偏差：进程内无 NameServer 路由发现，队列由 `read_queue_num × 逻辑 broker 名` 展开；
    /// 空表对应 Java “无路由”错误（`NoRoute`）。
    fn routing_table(&self, topic: &str) -> Vec<MessageQueue> {
        let names = self.routing_broker_names.lock().unwrap().clone();
        let mut out = Vec::new();
        for name in &names {
            for q in 0..self.broker.read_queue_num() as i32 {
                out.push(MessageQueue {
                    topic: topic.to_string(),
                    broker_name: name.clone(),
                    queue_id: q,
                });
            }
        }
        out
    }

    /// Java: `sendDefaultImpl(msg, SYNC, null, timeout)`（`DefaultMQProducerImpl:567-703` 同步分支）。
    /// - `timesTotal = 1 + retryTimesWhenSendFailed`（L585），`brokersSent` 逐次记录（L593）；
    /// - 每次先算 `costTime`，`timeout < costTime` 即熔断（L600-604），重试间无 sleep；
    /// - 成功先 `updateFaultItem(broker, RT, false)`（L608），再按 `retryAnotherBrokerWhenNotStoreOK`
    ///   处理非 `SEND_OK`（L615-619）；
    /// - `RemotingException → 隔离重试`（L625-631），`MQClientException → 隔离重试`（L632-638，
    ///   进程内无此类错误，由替换内核产生时同样处理），`MQBrokerException → 隔离后按白名单重试`（L639-653），
    ///   `InterruptedException → 更新容错（不隔离）后直接抛出`（L654-663）；
    /// - 耗尽量先返回历史非 `SEND_OK` 结果（Java `sendResult != null` 分支，L669-671），
    ///   否则抛 `MQClientException(info, exception)` 并按 cause 设 responseCode（L673-696）。
    fn send_default_impl(
        &self,
        msg: &mut Message,
        timeout_ms: u64,
    ) -> Result<SendResult, SendError> {
        self.send_default_impl_with_retries(msg, timeout_ms, self.retry_times_when_send_failed)
    }

    /// Retry-count-parameterized core of `send_default_impl`.
    ///
    /// Java: `sendDefaultImpl(msg, SYNC, null, timeout)` uses
    /// `timesTotal = 1 + retryTimesWhenSendFailed`; the ASYNC path
    /// (`DefaultMQProducerImpl:522`, `sendDefaultImpl(msg, ASYNC, sendCallback, ...)`)
    /// uses `1 + retryTimesWhenSendAsyncFailed`. Plain `send_async` runs this
    /// core on a snapshot thread; SYNC keeps fault-table updates inline.
    fn send_default_impl_with_retries(
        &self,
        msg: &mut Message,
        timeout_ms: u64,
        retry_times: u32,
    ) -> Result<SendResult, SendError> {
        // D1: Java `sendDefaultImpl:578-582` runs
        // `Validators.checkMessage(msg, defaultMQProducer)` before routing.
        // Deviation: Java topic/group-side failures carry no response code;
        // here all validation failures map to `Broker{MESSAGE_ILLEGAL}`
        // so `SendError` keeps a single code-carrying variant.
        if let Err(reason) = check_message(msg, self.max_message_size) {
            return Err(SendError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason,
            });
        }
        // Java: `DefaultMQProducerImpl#sendKernelImpl` 首行 `MessageClientIDSetter.setUniqID(msg)`
        //（事务半消息经同一发送口，见 `DefaultMQProducerImpl-tx.java:743`）——
        // 仅缺失时注入，重试不覆盖；属性随请求头 properties 串进 broker（见 processor 侧解析）。
        crate::common::message::set_uniq_id(msg);
        let begin_first = now_ms();
        let routing = self.routing_table(&msg.topic.clone());
        if routing.is_empty() {
            // Java: validateNameServerSetting + "No route info of this topic"（L699-702）
            return Err(SendError::NoRoute {
                topic: msg.topic.clone(),
            });
        }
        // 偏差：Java `int timesTotal`；此处 saturating 防极端配置溢出 panic。
        let times_total = 1u32.saturating_add(retry_times);
        let mut brokers_sent: Vec<String> = Vec::new();
        let mut last_error: Option<SendKernelError> = None;
        let mut last_not_store_ok: Option<SendResult> = None;
        let mut selected: Option<MessageQueue> = None;
        for _ in 0..times_total {
            let last_broker = selected.as_ref().map(|m| m.broker_name.as_str());
            let mq = match self.fault_strategy.select_one_message_queue(
                &routing,
                last_broker,
                &self.round_robin,
            ) {
                Some(mq) => mq,
                None => break,
            };
            brokers_sent.push(mq.broker_name.clone());
            // Java: long costTime = beginTimestampPrev - beginTimestampFirst; if (timeout < costTime) { callTimeout = true; break; }
            let cost = now_ms().saturating_sub(begin_first);
            if timeout_ms < cost {
                return Err(SendError::CallTimeout {
                    cost_ms: cost,
                    timeout_ms,
                });
            }
            let remain = timeout_ms.saturating_sub(cost);
            let attempt_begin = now_ms();
            match self.send_kernel_impl(msg, &mq, remain, CommunicationMode::Sync) {
                Ok(result) => {
                    let rt = now_ms().saturating_sub(attempt_begin);
                    self.update_fault_item(&mq.broker_name, rt, false);
                    if result.send_status != SendStatus::SendOk
                        && self.retry_another_broker_when_not_store_ok
                    {
                        last_not_store_ok = Some(result);
                        selected = Some(mq);
                        continue;
                    }
                    return Ok(result);
                }
                Err(SendKernelError::Broker { code, reason }) => {
                    let rt = now_ms().saturating_sub(attempt_begin);
                    self.update_fault_item(&mq.broker_name, rt, true);
                    if self.retry_response_codes.contains(&code) {
                        last_error = Some(SendKernelError::Broker { code, reason });
                        selected = Some(mq);
                        continue;
                    }
                    // Java: if (sendResult != null) return sendResult; throw e;
                    if let Some(prev) = last_not_store_ok {
                        return Ok(prev);
                    }
                    return Err(SendError::Broker { code, reason });
                }
                Err(e @ SendKernelError::Remoting { .. }) => {
                    let rt = now_ms().saturating_sub(attempt_begin);
                    self.update_fault_item(&mq.broker_name, rt, true);
                    last_error = Some(e);
                    selected = Some(mq);
                    continue;
                }
                Err(SendKernelError::Interrupted { reason }) => {
                    let rt = now_ms().saturating_sub(attempt_begin);
                    self.update_fault_item(&mq.broker_name, rt, false);
                    return Err(SendError::Interrupted { reason });
                }
            }
        }
        // 耗尽：Java 先 `if (sendResult != null) return sendResult;`
        if let Some(prev) = last_not_store_ok {
            return Ok(prev);
        }
        let cost = now_ms().saturating_sub(begin_first);
        let response_code = match &last_error {
            Some(SendKernelError::Broker { code, .. }) => Some(*code),
            Some(SendKernelError::Remoting {
                kind: RemotingKind::Connect,
                ..
            }) => Some(client_error_code::CONNECT_BROKER_EXCEPTION),
            Some(SendKernelError::Remoting {
                kind: RemotingKind::Timeout,
                ..
            }) => Some(client_error_code::ACCESS_BROKER_TIMEOUT),
            Some(SendKernelError::Remoting {
                kind: RemotingKind::Other,
                ..
            }) => Some(client_error_code::BROKER_NOT_EXIST_EXCEPTION),
            Some(SendKernelError::Interrupted { .. }) => None,
            None => None,
        };
        let reason = match last_error {
            Some(e) => e.to_string(),
            None => "无可用队列（路由被抽空）".to_string(),
        };
        Err(SendError::Exhausted {
            attempts: brokers_sent.len() as u32,
            brokers_sent,
            cost_ms: cost,
            reason,
            response_code,
        })
    }

    /// Java: `sendKernelImpl(msg, mq, SYNC, null, null, timeout)` 同步分支
    /// （`DefaultMQProducerImpl:864-878`）。
    /// - `timeout < costTimeSync` 即抛 `RemotingTooMuchRequestException("sendKernelImpl call timeout")`（L866-869）；
    /// - 偏差：进程内直连无 broker 地址表查找，`The broker[...] not exist` 分支（L914-916）不可达；
    ///   无压缩逻辑（remoting 落地后补齐），超时仅做前置熔断（无网络等待可掐）。
    /// - Wave D3：`mode` 区分 SYNC/ASYNC/ONEWAY（Java `communicationMode` 参数）；
    ///   入口跑 `executeCheckForbiddenHook(:764-774)` + `executeSendMessageHookBefore(:776-794)`，
    ///   出口（成功 + 三类异常各一处，`:885-907`）跑 `executeSendMessageHookAfter`。
    ///   checkForbidden 否决（Java 抛 `MQClientException` 进 `sendDefaultImpl` 隔离重试，
    ///   见 L625-630）收敛为 `SendKernelError::Remoting{kind: Other}`（同为隔离重试 +
    ///   继续下一队列；`kind` 映射 `BROKER_NOT_EXIST_EXCEPTION`，与 `MQClientException`
    ///   分支的 `check Forbidden / BROKER_NOT_EXIST` 口径同构）。
    fn send_kernel_impl(
        &self,
        msg: &mut Message,
        mq: &MessageQueue,
        timeout_remain_ms: u64,
        mode: CommunicationMode,
    ) -> Result<SendResult, SendKernelError> {
        let snapshot = self.hook_snapshot();
        let kernel = self.send_kernel_override.lock().unwrap().clone();
        Self::kernel_with_hooks(
            &snapshot,
            &kernel,
            &self.broker,
            msg,
            mq,
            timeout_remain_ms,
            mode,
        )
    }

    /// hook 包裹的单次内核发送（`send_kernel_impl` 的线程无关部；
    /// async/batch 线程经 `SendHookSnapshot` 调用同一入口）。
    ///
    /// Java: `sendKernelImpl:764-774`（check，无吞错）/ `:776-794`（before）/
    /// `:885-907`（after，成功 + 三类异常各一处）——此处三段一次装配。
    fn kernel_with_hooks(
        snapshot: &SendHookSnapshot,
        kernel_override: &Option<SendKernel>,
        broker: &Arc<crate::broker::in_process::InProcessBroker>,
        msg: &mut Message,
        mq: &MessageQueue,
        timeout_remain_ms: u64,
        mode: CommunicationMode,
    ) -> Result<SendResult, SendKernelError> {
        if snapshot.has_check_forbidden() {
            let ctx = snapshot.check_context(msg, mq, mode);
            if let Err(reason) = snapshot.execute_check_forbidden(&ctx) {
                return Err(SendKernelError::Remoting {
                    kind: RemotingKind::Other,
                    reason,
                });
            }
        }
        let mut ctx_opt = snapshot
            .has_send_hooks()
            .then(|| snapshot.send_context(msg, mq, mode));
        if let Some(ctx) = ctx_opt.as_mut() {
            snapshot.execute_send_before(ctx);
        }
        let result = Self::kernel_send_once(
            kernel_override,
            broker,
            msg,
            mq,
            timeout_remain_ms,
        );
        if let Some(ctx) = ctx_opt.as_mut() {
            match &result {
                Ok(send_result) => ctx.send_result = Some(send_result.clone()),
                Err(e) => ctx.exception = Some(e.to_string()),
            }
            snapshot.execute_send_after(ctx);
        }
        result
    }

    /// 单次内核发送（`send_kernel_impl` 的 `&self` 无关部 + select-async 线程共享部）。
    ///
    /// Java: `sendKernelImpl` 本体（`DefaultMQProducerImpl-tx.java:830-915` 的同步落盘段）。
    /// `&self` 方法只是转发（取替换内核 + 桥引用），线程内直接调此关联函数，
    /// 避免 `&self` 借用逃逸进 `std::thread::spawn`（Java 口径 async 线程本就只带
    /// 快照：`msg` 克隆 + `selector` + `arg` + 剩余超时）。
    fn kernel_send_once(
        kernel_override: &Option<SendKernel>,
        broker: &Arc<crate::broker::in_process::InProcessBroker>,
        msg: &mut Message,
        mq: &MessageQueue,
        timeout_remain_ms: u64,
    ) -> Result<SendResult, SendKernelError> {
        let begin = now_ms();
        let cost = now_ms().saturating_sub(begin);
        if timeout_remain_ms < cost {
            return Err(SendKernelError::Remoting {
                kind: RemotingKind::Timeout,
                reason: "sendKernelImpl call timeout".to_string(),
            });
        }
        if let Some(kernel) = kernel_override.clone() {
            // Java: `processSendResponse:681 new MessageQueue(topic, brokerName, queueId)`
            // —— 回执队列恒为本次选中的 `mq`；注入内核字面量的 broker 名同样按
            // 实际选中队列归一（远端形态由请求上下文 `brokerName` 决定，同理）。
            return kernel(msg, mq, timeout_remain_ms.saturating_sub(cost)).map(|mut r| {
                r.message_queue_broker_name = mq.broker_name.clone();
                r
            });
        }
        match broker.put_message(msg, mq.queue_id) {
            // InProcess 形态此处回填（真实远端形态由 `decode_send_response`
            // 按请求上下文填；此处保持一致）。
            Ok(mut result) => {
                result.message_queue_broker_name = mq.broker_name.clone();
                Ok(result)
            }
            Err(reason) => Err(SendKernelError::Broker {
                code: broker_reason_code(&reason),
                reason,
            }),
        }
    }

    /// Shared single-queue kernel path behind `send_to_queue_with_timeout` and
    /// the batch-async thread (which cannot borrow `&self`; same snapshot rule
    /// as the select-async thread).
    fn single_queue_send_once(
        kernel_override: &Option<SendKernel>,
        broker: &Arc<crate::broker::in_process::InProcessBroker>,
        msg: &mut Message,
        mq: &MessageQueue,
        namespace: &str,
        max_message_size: usize,
        timeout_ms: u64,
        begin_ms: u64,
        snapshot: &SendHookSnapshot,
        mode: CommunicationMode,
    ) -> Result<SendResult, SendError> {
        if let Err(reason) = check_message(msg, max_message_size) {
            return Err(SendError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason,
            });
        }
        // Java: facade prefixes the message topic, kernel works on
        // `queueWithNamespace(mq)`; equality is checked post-prefix
        // (`DefaultMQProducer.java:1010-1013`, `DefaultMQProducerImpl:1033-1037`).
        let mut namespaced_mq = mq.clone();
        namespaced_mq.topic = with_namespace(&mq.topic, namespace);
        let effective_topic = with_namespace(&msg.topic, namespace);
        if effective_topic != namespaced_mq.topic {
            // Java: `throw new MQClientException("message's topic not equal mq's topic", null)`
            // (no response code; Broker{13} mapping per deviation note).
            return Err(SendError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason: "message's topic not equal mq's topic".to_string(),
            });
        }
        let cost = now_ms().saturating_sub(begin_ms);
        if timeout_ms < cost {
            return Err(SendError::CallTimeout {
                cost_ms: cost,
                timeout_ms,
            });
        }
        crate::common::message::set_uniq_id(msg);
        // Java mutates the caller's topic to the namespaced form on this path
        // (no restore); keep the mutation so stored topic == result queue topic.
        msg.topic = effective_topic;
        // Wave D3：单队列面同样走 `sendKernelImpl` 钩子三段（Java `:1046-1053` 单次 SYNC/ASYNC/ONEWAY）。
        Self::kernel_with_hooks(
            snapshot,
            kernel_override,
            broker,
            msg,
            &namespaced_mq,
            timeout_ms.saturating_sub(cost),
            mode,
        )
        .map_err(|e| Self::select_kernel_error(e, &namespaced_mq, begin_ms))
    }
}

// ---------------------------------------------------------------------------
// Wave D1 —— Validators / 发送旋钮 / 单队列 / plain async+oneway（port items 1, 2, 9）
// ---------------------------------------------------------------------------

/// Java: `Validators#CHARACTER_MAX_LENGTH = 255`（`Validators.java:36`）。
pub const VALIDATOR_CHARACTER_MAX_LENGTH: usize = 255;
/// Java: `Validators#TOPIC_MAX_LENGTH = 127`（`Validators.java:37`）。
pub const VALIDATOR_TOPIC_MAX_LENGTH: usize = 127;

/// Java: `Validators#VALID_PATTERN_STR = "^[%|a-zA-Z0-9_-]+$"`（`Validators.java:34`）
/// 的无正则等价判定（std-only；与 broker 侧 `topic_validator` 共用同一字符集谓词）。
fn validator_pattern_ok(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c == '%' || c == '|' || c == '-' || c == '_' || c.is_ascii_alphanumeric())
}

/// Java: `Validators#checkGroup`（`Validators.java:53-68`）。
///
/// 偏差：Java 抛无回码 `MQClientException`；此处收敛为 `Err(String)`，
/// 发送面再包成 `Broker{MESSAGE_ILLEGAL}`（见 `send_default_impl_with_retries` 注记）。
pub fn check_group(group: &str) -> Result<(), String> {
    if group.trim().is_empty() {
        return Err("the specified group is blank".to_string());
    }
    if group.len() > VALIDATOR_CHARACTER_MAX_LENGTH {
        return Err("the specified group is longer than group max length 255.".to_string());
    }
    if !validator_pattern_ok(group) {
        return Err(format!(
            "the specified group[{}] contains illegal characters, allowing only ^[%|a-zA-Z0-9_-]+$",
            group
        ));
    }
    Ok(())
}

/// Java: `Validators#checkTopic`（`Validators.java:105-119`；回码注记同 `check_group`）。
pub fn check_topic(topic: &str) -> Result<(), String> {
    if topic.trim().is_empty() {
        return Err("The specified topic is blank".to_string());
    }
    if !validator_pattern_ok(topic) {
        return Err(format!(
            "The specified topic[{}] contains illegal characters, allowing only ^[%|a-zA-Z0-9_-]+$",
            topic
        ));
    }
    if topic.len() > VALIDATOR_TOPIC_MAX_LENGTH {
        return Err(format!(
            "The specified topic is longer than topic max length {}.",
            VALIDATOR_TOPIC_MAX_LENGTH
        ));
    }
    Ok(())
}

/// Java: `Validators#checkMessage(msg, defaultMQProducer)`（`Validators.java:81-104`）。
///
/// - Rust 无 null `Message`，null 分支不可达；
/// - `isNotAllowedSendTopic` 复用 `topic_validator::is_not_allowed_send_topic`
///  （`SCHEDULE_TOPIC_XXXX` 禁发）；
/// - Java body 侧失败带 `MESSAGE_ILLEGAL` 回码，topic 侧无回码——统一收敛见上。
pub fn check_message(msg: &Message, max_message_size: usize) -> Result<(), String> {
    check_topic(&msg.topic)?;
    if crate::common::topic_validator::is_not_allowed_send_topic(&msg.topic) {
        return Err(format!(
            "Sending message to topic[{}] is forbidden.",
            msg.topic
        ));
    }
    if msg.body.is_empty() {
        return Err("the message body length is zero".to_string());
    }
    if msg.body.len() > max_message_size {
        return Err(format!(
            "the message body size over max value, MAX: {}",
            max_message_size
        ));
    }
    Ok(())
}

impl DefaultMQProducer {
    /// Java: `DefaultMQProducer#setSendMessageWithVIPChannel`
    /// → `ClientConfig#setVipChannelEnabled`（`DefaultMQProducer.java:1073-1074`）。
    ///
    /// 偏差：单通道进程内传输无 VIP 端口；flag 仅保留做线兼容记录。
    pub fn set_send_message_with_vip_channel(&self, vip_channel_enabled: bool) {
        self.vip_channel_enabled
            .store(vip_channel_enabled, Ordering::SeqCst);
    }

    /// Java: `ClientConfig#isVipChannelEnabled`（`ClientConfig.java:255`）。
    pub fn is_vip_channel_enabled(&self) -> bool {
        self.vip_channel_enabled.load(Ordering::SeqCst)
    }

    /// 绑定网络 Admin/发送口（D1 MQAdmin 双路径；pull 侧 `bind_broker_api` 同构）。
    pub fn bind_client_api(&self, api: Arc<MQClientAPIImpl>) {
        *self.client_api.lock().unwrap() = Some(api);
    }

    fn bound_client_api(&self) -> Option<Arc<MQClientAPIImpl>> {
        self.client_api.lock().unwrap().clone()
    }

    /// Java: `DefaultMQProducer#send(Message, MessageQueue)`
    ///（`DefaultMQProducer.java:1005-1013`，facade 做 `withNamespace` 前缀重挂）→
    /// `DefaultMQProducerImpl#send(Message, MessageQueue)`（1030-1054）：
    /// topic 相等判定（1033-1037）+ `Validators.checkMessage`（1039）+
    /// `timeout < costTime` 熔断（1042-1044）+ 单次 SYNC `sendKernelImpl`
    ///（1046-1053，异常直接抛，不包装）。
    pub fn send_to_queue(
        &self,
        msg: &mut Message,
        mq: &MessageQueue,
    ) -> Result<SendResult, SendError> {
        self.send_to_queue_with_timeout(msg, mq, self.send_msg_timeout_ms)
    }

    /// `send_to_queue` 的 timeout 变体（Java facade 无此重载，Rust 侧扩展；
    /// 超时口径与 `send_with_selector_timeout` 一致）。
    pub fn send_to_queue_with_timeout(
        &self,
        msg: &mut Message,
        mq: &MessageQueue,
        timeout_ms: u64,
    ) -> Result<SendResult, SendError> {
        let kernel = self.send_kernel_override.lock().unwrap().clone();
        Self::single_queue_send_once(
            &kernel,
            &self.broker,
            msg,
            mq,
            &self.get_namespace(),
            self.max_message_size,
            timeout_ms,
            now_ms(),
            &self.hook_snapshot(),
            CommunicationMode::Sync,
        )
    }

    /// Java: `DefaultMQProducer#sendOneway(Message, MessageQueue)`
    /// → KERNEL ONEWAY `DefaultMQProducerImpl:1116-1130`
    ///（与 SYNC 单队列同校验，`MQBrokerException` → `MQClientException("unknown exception")`）。
    pub fn send_to_queue_oneway(
        &self,
        msg: &mut Message,
        mq: &MessageQueue,
    ) -> Result<(), SendError> {
        self.send_to_queue_with_timeout(msg, mq, self.send_msg_timeout_ms)
            .map(|_| ())
            .map_err(|e| Self::wrap_broker_unknown(e, false))
    }

    /// Java: `DefaultMQProducerImpl#sendOneway(Message)`（1016-1028）→
    /// `sendDefaultImpl(msg, ONEWAY, null, sendMsgTimeout)`（`timesTotal = 1`，
    /// 无重试）+ `MQBrokerException` → `"unknown exception"` 包装。
    ///
    /// 进程内形态：经故障策略选首队列后单次内核发送（无回包等待）。
    /// Remoting 侧按本仓惯例折为单次 `Exhausted`（`attempts = 1`），再做 Broker 包装。
    pub fn send_oneway(&self, msg: &mut Message) -> Result<(), SendError> {
        if let Err(reason) = check_message(msg, self.max_message_size) {
            return Err(SendError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason,
            });
        }
        crate::common::message::set_uniq_id(msg);
        let routing = self.routing_table(&msg.topic.clone());
        if routing.is_empty() {
            return Err(SendError::NoRoute {
                topic: msg.topic.clone(),
            });
        }
        let begin = now_ms();
        let timeout_ms = self.send_msg_timeout_ms;
        let mq = match self
            .fault_strategy
            .select_one_message_queue(&routing, None, &self.round_robin)
        {
            Some(mq) => mq,
            None => {
                return Err(SendError::Exhausted {
                    attempts: 0,
                    brokers_sent: Vec::new(),
                    cost_ms: now_ms().saturating_sub(begin),
                    reason: "no available queue".to_string(),
                    response_code: None,
                });
            }
        };
        let cost = now_ms().saturating_sub(begin);
        if timeout_ms < cost {
            return Err(SendError::CallTimeout {
                cost_ms: cost,
                timeout_ms,
            });
        }
        self.send_kernel_impl(
            msg,
            &mq,
            timeout_ms.saturating_sub(cost),
            CommunicationMode::Oneway,
        )
        .map(|_| ())
        .map_err(|e| {
            Self::wrap_broker_unknown(Self::select_kernel_error(e, &mq, begin), false)
        })
    }

    /// Java: `DefaultMQProducerImpl#send(Message, SendCallback)`
    ///（DEFAULT ASYNC，505-548）：提交前 `timeout > costTime` 门控（531-545，
    /// 否则 `onException("DEFAULT ASYNC send call timeout")`），线程内跑
    /// `sendDefaultImpl(msg, ASYNC, sendCallback, timeout - costTime)`，
    /// 重试次数取 `retryTimesWhenSendAsyncFailed`（ASYNC 分支 `timesTotal`
    /// 口径，见 `sendDefaultImpl` L585 注释），异常进 `onException`。
    /// 线程创建失败同步返回 `Err`（Java `RejectedExecutionException`
    /// → `MQClientException("executor rejected ")`）。
    ///
    /// 偏差：提交前超时此处同步返回 `Err(CallTimeout)`（无 ambient executor
    /// 可投递）；线程内为快照循环，不读写共享容错表（select-async 同构，
    /// 见 `default_async_send`）。
    pub fn send_async(
        &self,
        msg: &Message,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
    ) -> Result<(), SendError> {
        self.send_async_with_timeout(msg, callback, self.send_msg_timeout_ms)
    }

    /// `send_async` 的 timeout 变体（Java `@Deprecated send(msg, sendCallback, timeout)` 口径）。
    pub fn send_async_with_timeout(
        &self,
        msg: &Message,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
        timeout_ms: u64,
    ) -> Result<(), SendError> {
        let begin = now_ms();
        let submit_cost = now_ms().saturating_sub(begin);
        if timeout_ms <= submit_cost {
            return Err(SendError::CallTimeout {
                cost_ms: submit_cost,
                timeout_ms,
            });
        }
        let remain = timeout_ms.saturating_sub(submit_cost);
        let mut owned = msg.clone();
        let routing = self.routing_table(&owned.topic.clone());
        let kernel_override = self.send_kernel_override.lock().unwrap().clone();
        let broker = self.broker.clone();
        let retry_async = self.retry_times_when_send_async_failed;
        let retry_codes = self.retry_response_codes.clone();
        let max_size = self.max_message_size;
        let hooks = self.hook_snapshot();
        std::thread::Builder::new()
            .name("rmq-default-async".to_string())
            .spawn(move || {
                let mapped = Self::default_async_send(
                    &kernel_override,
                    &broker,
                    &mut owned,
                    &routing,
                    retry_async,
                    &retry_codes,
                    max_size,
                    remain,
                    begin,
                    &hooks,
                    CommunicationMode::Async,
                );
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match mapped {
                    Ok(r) => callback.on_success(r),
                    Err(e) => callback.on_exception(e.to_string()),
                }));
            })
            .map(|_| ())
            .map_err(|e| SendError::Selector {
                reason: format!("async sender executor rejected: {}", e),
            })
    }

    /// 线程内 plain-async 核心：本地轮询重试循环（`1 + retry_async` 次），
    /// 白名单 Broker 码与 Remoting 错误重试后耗尽；非白名单 Broker /
    /// Interrupted 直接返回。超时熔断进 `CallTimeout`（Java ASYNC
    /// `sendDefaultImpl` L600-604 熔断后抛 `RemotingTooMuchRequestException`
    /// 再进 `onException` 的等价落点）。
    fn default_async_send(
        kernel_override: &Option<SendKernel>,
        broker: &Arc<crate::broker::in_process::InProcessBroker>,
        msg: &mut Message,
        routing: &[MessageQueue],
        retry_times: u32,
        retry_codes: &HashSet<i32>,
        max_message_size: usize,
        timeout_ms: u64,
        begin_ms: u64,
        snapshot: &SendHookSnapshot,
        mode: CommunicationMode,
    ) -> Result<SendResult, SendError> {
        if let Err(reason) = check_message(msg, max_message_size) {
            return Err(SendError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason,
            });
        }
        crate::common::message::set_uniq_id(msg);
        if routing.is_empty() {
            return Err(SendError::NoRoute {
                topic: msg.topic.clone(),
            });
        }
        let mut brokers_sent: Vec<String> = Vec::new();
        let mut last_error: Option<SendKernelError> = None;
        let times_total = 1u32.saturating_add(retry_times);
        for attempt in 0..times_total {
            let mq = &routing[(attempt as usize) % routing.len()];
            brokers_sent.push(mq.broker_name.clone());
            let cost = now_ms().saturating_sub(begin_ms);
            if timeout_ms < cost {
                return Err(SendError::CallTimeout {
                    cost_ms: cost,
                    timeout_ms,
                });
            }
            match Self::kernel_with_hooks(
                snapshot,
                kernel_override,
                broker,
                msg,
                mq,
                timeout_ms.saturating_sub(cost),
                mode,
            ) {
                Ok(result) => return Ok(result),
                Err(SendKernelError::Broker { code, reason }) => {
                    if retry_codes.contains(&code) {
                        last_error = Some(SendKernelError::Broker { code, reason });
                        continue;
                    }
                    return Err(SendError::Broker { code, reason });
                }
                Err(e @ SendKernelError::Remoting { .. }) => {
                    last_error = Some(e);
                    continue;
                }
                Err(SendKernelError::Interrupted { reason }) => {
                    return Err(SendError::Interrupted { reason });
                }
            }
        }
        let cost = now_ms().saturating_sub(begin_ms);
        let response_code = match &last_error {
            Some(SendKernelError::Broker { code, .. }) => Some(*code),
            Some(SendKernelError::Remoting {
                kind: RemotingKind::Connect,
                ..
            }) => Some(client_error_code::CONNECT_BROKER_EXCEPTION),
            Some(SendKernelError::Remoting {
                kind: RemotingKind::Timeout,
                ..
            }) => Some(client_error_code::ACCESS_BROKER_TIMEOUT),
            Some(SendKernelError::Remoting {
                kind: RemotingKind::Other,
                ..
            }) => Some(client_error_code::BROKER_NOT_EXIST_EXCEPTION),
            Some(SendKernelError::Interrupted { .. }) | None => None,
        };
        Err(SendError::Exhausted {
            attempts: brokers_sent.len() as u32,
            brokers_sent,
            cost_ms: cost,
            reason: match last_error {
                Some(e) => e.to_string(),
                None => "no available queue".to_string(),
            },
            response_code,
        })
    }

    /// Java: `DefaultMQProducerImpl#send(Message, MessageQueue, SendCallback)`
    ///（KERNEL ASYNC，1074-1112）：校验 + topic 相等判定后单次 ASYNC
    /// `sendKernelImpl`（无 `sendDefaultImpl` 式重试），异常进 `onException`
    ///（Broker 侧按 select-async 口径包 `"unknownn exception"` 双 n 拼写，
    /// 见 `wrap_broker_unknown`）。
    pub fn send_to_queue_async(
        &self,
        msg: &Message,
        mq: &MessageQueue,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
    ) -> Result<(), SendError> {
        self.send_to_queue_async_with_timeout(msg, mq, callback, self.send_msg_timeout_ms)
    }

    /// `send_to_queue_async` 的 timeout 变体（超时扣减口径同 select-async）。
    pub fn send_to_queue_async_with_timeout(
        &self,
        msg: &Message,
        mq: &MessageQueue,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
        timeout_ms: u64,
    ) -> Result<(), SendError> {
        let begin = now_ms();
        let submit_cost = now_ms().saturating_sub(begin);
        if timeout_ms <= submit_cost {
            return Err(SendError::CallTimeout {
                cost_ms: submit_cost,
                timeout_ms,
            });
        }
        let remain = timeout_ms.saturating_sub(submit_cost);
        let mut owned = msg.clone();
        let mq_owned = mq.clone();
        let namespace = self.get_namespace();
        let kernel_override = self.send_kernel_override.lock().unwrap().clone();
        let broker = self.broker.clone();
        let max_size = self.max_message_size;
        let hooks = self.hook_snapshot();
        std::thread::Builder::new()
            .name("rmq-single-async".to_string())
            .spawn(move || {
                let mapped = Self::single_queue_send_once(
                    &kernel_override,
                    &broker,
                    &mut owned,
                    &mq_owned,
                    &namespace,
                    max_size,
                    remain,
                    begin,
                    &hooks,
                    CommunicationMode::Async,
                )
                .map_err(|e| Self::wrap_broker_unknown(e, true));
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match mapped {
                    Ok(r) => callback.on_success(r),
                    Err(e) => callback.on_exception(e.to_string()),
                }));
            })
            .map(|_| ())
            .map_err(|e| SendError::Selector {
                reason: format!("async sender executor rejected: {}", e),
            })
    }

    /// Shared batch core: sequential single sends over one timeout budget,
    /// returning the LAST `SendResult`; first failure aborts (fail-fast).
    ///
    /// Java: `DefaultMQProducer#send(Collection)`（908-949）+ private
    /// `batch()`——非空判定、逐条 `checkMessage` + `setUniqID` +
    /// `withNamespace`（`MessageBatch.generateFromList`），单次 MessageBatch
    /// encode + 单次内核发送。
    /// 偏差：进程内无 MessageBatch 线格式（`put_message` 逐条落盘），batch
    /// 退化为顺序单发（默认路由或指定队列），返回末条结果。
    fn send_batch_inner(
        &self,
        msgs: Vec<Message>,
        mq: Option<&MessageQueue>,
        timeout_ms: u64,
    ) -> Result<SendResult, SendError> {
        if msgs.is_empty() {
            return Err(SendError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason: "the messages is empty".to_string(),
            });
        }
        let begin = now_ms();
        let mut last: Option<SendResult> = None;
        for mut m in msgs {
            let cost = now_ms().saturating_sub(begin);
            if timeout_ms < cost {
                return Err(SendError::CallTimeout {
                    cost_ms: cost,
                    timeout_ms,
                });
            }
            let remain = timeout_ms.saturating_sub(cost);
            let r = match mq {
                Some(q) => self.send_to_queue_with_timeout(&mut m, q, remain),
                None => self.send_default_impl_with_retries(
                    &mut m,
                    remain,
                    self.retry_times_when_send_failed,
                ),
            }?;
            last = Some(r);
        }
        last.ok_or_else(|| SendError::Exhausted {
            attempts: 0,
            brokers_sent: Vec::new(),
            cost_ms: now_ms().saturating_sub(begin),
            reason: "the messages is empty".to_string(),
            response_code: None,
        })
    }

    /// Java: `DefaultMQProducer#send(Collection<Message>)`（`DefaultMQProducer.java:908-913`）。
    pub fn send_batch(&self, msgs: Vec<Message>) -> Result<SendResult, SendError> {
        self.send_batch_with_timeout(msgs, self.send_msg_timeout_ms)
    }

    /// `send_batch` 的 timeout 变体（Java facade 无此重载，Rust 侧扩展）。
    pub fn send_batch_with_timeout(
        &self,
        msgs: Vec<Message>,
        timeout_ms: u64,
    ) -> Result<SendResult, SendError> {
        self.send_batch_inner(msgs, None, timeout_ms)
    }

    /// Java: `DefaultMQProducer#send(Collection<Message>, MessageQueue)`（914-919）。
    pub fn send_batch_to_queue(
        &self,
        msgs: Vec<Message>,
        mq: &MessageQueue,
    ) -> Result<SendResult, SendError> {
        self.send_batch_to_queue_with_timeout(msgs, mq, self.send_msg_timeout_ms)
    }

    /// `send_batch_to_queue` 的 timeout 变体（Java facade 无此重载，Rust 侧扩展）。
    pub fn send_batch_to_queue_with_timeout(
        &self,
        msgs: Vec<Message>,
        mq: &MessageQueue,
        timeout_ms: u64,
    ) -> Result<SendResult, SendError> {
        self.send_batch_inner(msgs, Some(mq), timeout_ms)
    }

    /// Batch-async thread core (snapshot-only; `&self` never crosses the thread
    /// boundary). Default path reuses `default_async_send` per message (async
    /// retry knob honored); queue path reuses `single_queue_send_once` once per
    /// message (KERNEL ASYNC single-shot, no retry).
    fn batch_async_send(
        kernel_override: &Option<SendKernel>,
        broker: &Arc<crate::broker::in_process::InProcessBroker>,
        msgs: Vec<Message>,
        mq: Option<MessageQueue>,
        namespace: &str,
        routing: &[MessageQueue],
        retry_async: u32,
        retry_codes: &HashSet<i32>,
        max_size: usize,
        timeout_ms: u64,
        begin_ms: u64,
        snapshot: &SendHookSnapshot,
    ) -> Result<SendResult, SendError> {
        if msgs.is_empty() {
            return Err(SendError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason: "the messages is empty".to_string(),
            });
        }
        let mut last: Option<SendResult> = None;
        for mut m in msgs {
            let cost = now_ms().saturating_sub(begin_ms);
            if timeout_ms < cost {
                return Err(SendError::CallTimeout {
                    cost_ms: cost,
                    timeout_ms,
                });
            }
            let remain = timeout_ms.saturating_sub(cost);
            let r = match &mq {
                Some(q) => Self::single_queue_send_once(
                    kernel_override,
                    broker,
                    &mut m,
                    q,
                    namespace,
                    max_size,
                    remain,
                    begin_ms,
                    snapshot,
                    CommunicationMode::Async,
                ),
                None => Self::default_async_send(
                    kernel_override,
                    broker,
                    &mut m,
                    routing,
                    retry_async,
                    retry_codes,
                    max_size,
                    remain,
                    begin_ms,
                    snapshot,
                    CommunicationMode::Async,
                ),
            }?;
            // SYNC-path `retryAnotherBrokerWhenNotStoreOK` has no async
            // counterpart in Java (`sendDefaultImpl` ASYNC L615-619 still
            // applies it; non-SEND_OK results flow to `onSuccess` as-is here,
            // matching the wire result Java would deliver).
            last = Some(r);
        }
        last.ok_or_else(|| SendError::Exhausted {
            attempts: 0,
            brokers_sent: Vec::new(),
            cost_ms: now_ms().saturating_sub(begin_ms),
            reason: "the messages is empty".to_string(),
            response_code: None,
        })
    }

    /// Spawn helper for the four batch-async variants.
    fn spawn_batch_async(
        &self,
        msgs: Vec<Message>,
        mq: Option<MessageQueue>,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
        timeout_ms: u64,
    ) -> Result<(), SendError> {
        let begin = now_ms();
        let submit_cost = now_ms().saturating_sub(begin);
        if timeout_ms <= submit_cost {
            return Err(SendError::CallTimeout {
                cost_ms: submit_cost,
                timeout_ms,
            });
        }
        let remain = timeout_ms.saturating_sub(submit_cost);
        let namespace = self.get_namespace();
        let routing = match &mq {
            Some(_) => Vec::new(),
            None => self.routing_table(
                &msgs
                    .first()
                    .map(|m| m.topic.clone())
                    .unwrap_or_default(),
            ),
        };
        let kernel_override = self.send_kernel_override.lock().unwrap().clone();
        let broker = self.broker.clone();
        let retry_async = self.retry_times_when_send_async_failed;
        let retry_codes = self.retry_response_codes.clone();
        let max_size = self.max_message_size;
        let hooks = self.hook_snapshot();
        std::thread::Builder::new()
            .name("rmq-batch-async".to_string())
            .spawn(move || {
                let mapped = Self::batch_async_send(
                    &kernel_override,
                    &broker,
                    msgs,
                    mq,
                    &namespace,
                    &routing,
                    retry_async,
                    &retry_codes,
                    max_size,
                    remain,
                    begin,
                    &hooks,
                );
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match mapped {
                    Ok(r) => callback.on_success(r),
                    Err(e) => callback.on_exception(e.to_string()),
                }));
            })
            .map(|_| ())
            .map_err(|e| SendError::Selector {
                reason: format!("async sender executor rejected: {}", e),
            })
    }

    /// Java: `DefaultMQProducer#send(Collection, SendCallback)`（920-925）。
    pub fn send_batch_async(
        &self,
        msgs: Vec<Message>,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
    ) -> Result<(), SendError> {
        self.spawn_batch_async(msgs, None, callback, self.send_msg_timeout_ms)
    }

    /// `send_batch_async` 的 timeout 变体（Java facade 无此重载，Rust 侧扩展）。
    pub fn send_batch_async_with_timeout(
        &self,
        msgs: Vec<Message>,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
        timeout_ms: u64,
    ) -> Result<(), SendError> {
        self.spawn_batch_async(msgs, None, callback, timeout_ms)
    }

    /// Java: `DefaultMQProducer#send(Collection, MessageQueue, SendCallback)`（926-931）。
    pub fn send_batch_to_queue_async(
        &self,
        msgs: Vec<Message>,
        mq: &MessageQueue,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
    ) -> Result<(), SendError> {
        self.spawn_batch_async(msgs, Some(mq.clone()), callback, self.send_msg_timeout_ms)
    }

    /// `send_batch_to_queue_async` 的 timeout 变体（Java facade 无此重载，Rust 侧扩展）。
    pub fn send_batch_to_queue_async_with_timeout(
        &self,
        msgs: Vec<Message>,
        mq: &MessageQueue,
        callback: Arc<dyn super::mq_client_api::SendCallback>,
        timeout_ms: u64,
    ) -> Result<(), SendError> {
        self.spawn_batch_async(msgs, Some(mq.clone()), callback, timeout_ms)
    }

    // ------------------------------------------------------------------
    // D1 MQAdmin facade（port item 4）：绑定 api 时走网络传输，否则进程内回退。
    // ------------------------------------------------------------------

    /// Java: `DefaultMQProducerImpl#fetchPublishMessageQueues`（460-462）→
    /// `MQAdminImpl#fetchPublishMessageQueues`（138-162）→
    /// `MQClientInstance#topicRouteData2TopicPublishInfo`（160-204）+
    /// `parsePublishMessageQueues`（150-162）。
    /// 路由转换：`orderTopicConf` 非空走 order 分支（`broker:nums;` 展开）；
    /// 否则 `QueueData` 需 `PermName.isWriteable`（:179）+ 对应 `BrokerData`
    /// 存在且含 `MASTER_ID`（:192）才按 `writeQueueNums`（:196）展开；
    /// 最后 `parsePublishMessageQueues` 对每队列做
    /// `withoutNamespace(topic, namespace)` 剥离。绑定 api 时查 NameServer；
    /// 否则返回本地路由表（空表 → `Err`，无路由口径）。
    pub fn fetch_publish_message_queues(
        &self,
        topic: &str,
    ) -> Result<Vec<MessageQueue>, String> {
        if let Some(api) = self.bound_client_api() {
            let route = api
                .get_topic_route_info_from_name_server(topic, false)?
                .ok_or_else(|| format!("no route info of topic: {}", topic))?;
            let out = Self::topic_route_to_publish(&route, topic, &self.get_namespace());
            if out.is_empty() {
                return Err(format!("no route info of topic: {}", topic));
            }
            return Ok(out);
        }
        let routing = self.routing_table(topic);
        if routing.is_empty() {
            return Err(format!("no route info of topic: {}", topic));
        }
        Ok(routing)
    }

    /// Java: `MQClientInstance#topicRouteData2TopicPublishInfo(topic, route)`
    /// （160-204）+ `MQAdminImpl#parsePublishMessageQueues`（150-162）的
    /// 纯函数形态：路由 → 可发布队列（topic 已做命名空间剥离）。
    fn topic_route_to_publish(
        route: &crate::namesrv::route::TopicRouteData,
        topic: &str,
        namespace: &str,
    ) -> Vec<MessageQueue> {
        // Java :163 order 分支：orderTopicConf 非空（`length() > 0`）时
        // 按 `broker:nums;` 展开，不看 QueueData/BrokerData。
        if let Some(conf) = route.order_topic_conf.as_ref() {
            if !conf.is_empty() {
                let mut out = Vec::new();
                for broker in conf.split(';') {
                    if broker.is_empty() {
                        continue;
                    }
                    let mut item = broker.splitn(2, ':');
                    let (name, nums) = match (item.next(), item.next()) {
                        (Some(n), Some(q)) => (n, q),
                        _ => continue,
                    };
                    let nums: i32 = nums.parse().unwrap_or(0);
                    for i in 0..nums {
                        out.push(MessageQueue {
                            topic: without_namespace(topic, namespace),
                            broker_name: name.to_string(),
                            queue_id: i,
                        });
                    }
                }
                return out;
            }
        }
        // Java :176-202 非 order 分支：QueueData 按 brokerName 排序
        //（`Collections.sort(qds)`），`PermName.isWriteable`（:179），
        // 对应 BrokerData 存在（:184-189）且含 MASTER_ID（:192），
        // 按 writeQueueNums 展开（:196）。
        let mut qds = route.queue_datas.clone();
        qds.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));
        let mut out = Vec::new();
        for qd in &qds {
            if !crate::common::perm_name::is_writable(qd.perm) {
                continue;
            }
            let broker = route
                .broker_datas
                .iter()
                .find(|bd| bd.broker_name == qd.broker_name);
            let broker = match broker {
                Some(b) => b,
                None => continue,
            };
            if !broker
                .broker_addrs
                .contains_key(&crate::common::mix_all::MASTER_ID)
            {
                continue;
            }
            for i in 0..qd.write_queue_nums {
                // Java `parsePublishMessageQueues:150-162`：每队列
                // `withoutNamespace(queue.getTopic(), namespace)`。
                out.push(MessageQueue {
                    topic: without_namespace(topic, namespace),
                    broker_name: qd.broker_name.clone(),
                    queue_id: i,
                });
            }
        }
        out
    }

    /// Java: `DefaultMQProducerImpl#createTopic`（439-448）→
    /// `MQAdminImpl#createTopic`（78-136）：`checkTopic` 校验后
    /// `createTopic(key, newTopic, queueNum, queueNum, PERM_READ|PERM_WRITE,
    /// SINGLE_TAG, topicSysFlag, order=false)`。
    /// 未绑定 api 时仅做校验（进程内 broker 建 topic 是 put 侧自发的）。
    pub fn create_topic(
        &self,
        key: &str,
        new_topic: &str,
        queue_num: i32,
    ) -> Result<(), String> {
        self.create_topic_with_sys_flag(key, new_topic, queue_num, 0)
    }

    /// `create_topic` 的 topicSysFlag 变体（Java:444-448 同名重载）。
    /// Java:444-446 先 `Validators.checkTopic` 再 `Validators.isSystemTopic`
    ///（`Validators.java:122-127` → `TopicValidator.isSystemTopic`：
    /// TBW102 / SCHEDULE_TOPIC_XXXX / BenchmarkTest / RMQ_SYS_TRANS_HALF_TOPIC /
    /// RMQ_SYS_TRACE_TOPIC / RMQ_SYS_TRANS_OP_HALF_TOPIC /
    /// TRANS_CHECK_MAX_TIME_TOPIC / SELF_TEST_TOPIC / OFFSET_MOVED_EVENT +
    /// `rmq_sys_` 前缀）；系统 topic 直接 `Err`，不发网络请求。
    pub fn create_topic_with_sys_flag(
        &self,
        key: &str,
        new_topic: &str,
        queue_num: i32,
        topic_sys_flag: i32,
    ) -> Result<(), String> {
        check_topic(new_topic)?;
        if crate::common::topic_validator::is_system_topic(new_topic) {
            return Err(format!(
                "The topic[{}] is conflict with system topic.",
                new_topic
            ));
        }
        if let Some(api) = self.bound_client_api() {
            // Java: `TopicConfig(queueNum, queueNum, PERM_READ|PERM_WRITE=6)` +
            // `TopicFilterType.SINGLE_TAG` + `order=false`.
            return api.create_topic(
                new_topic,
                key,
                queue_num,
                queue_num,
                6,
                "SINGLE_TAG",
                topic_sys_flag,
                false,
            );
        }
        Ok(())
    }

    /// Java: `DefaultMQProducerImpl#searchOffset`（465-467）→
    /// `MQAdminImpl#searchOffset`（184-201）。未绑定时回退为 max offset
    ///（进程内 store 无时间戳索引；见偏差注记）。
    pub fn search_offset(&self, mq: &MessageQueue, timestamp: i64) -> Result<i64, String> {
        if let Some(api) = self.bound_client_api() {
            return api.search_offset_by_timestamp(&mq.topic, mq.queue_id, timestamp);
        }
        Ok(self
            .broker
            .message_store
            .get_max_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `DefaultMQProducerImpl#maxOffset`（470-472）→
    /// `MQAdminImpl#maxOffset`（203-219）。未绑定时读进程内 store。
    pub fn max_offset(&self, mq: &MessageQueue) -> Result<i64, String> {
        if let Some(api) = self.bound_client_api() {
            return api.get_max_offset(&mq.topic, mq.queue_id);
        }
        Ok(self
            .broker
            .message_store
            .get_max_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `DefaultMQProducerImpl#minOffset`（475-477）→
    /// `MQAdminImpl#minOffset`（221-237）。未绑定时读进程内 store。
    pub fn min_offset(&self, mq: &MessageQueue) -> Result<i64, String> {
        if let Some(api) = self.bound_client_api() {
            return api.get_min_offset(&mq.topic, mq.queue_id);
        }
        Ok(self
            .broker
            .message_store
            .get_min_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `DefaultMQProducerImpl#earliestMsgStoreTime`（480-482）→
    /// `MQAdminImpl#earliestMsgStoreTime`（239-256）。
    /// 未绑定时 `Err`（进程内 store 无 store-time 索引，无回退口径）。
    pub fn earliest_msg_store_time(&self, mq: &MessageQueue) -> Result<i64, String> {
        match self.bound_client_api() {
            Some(api) => api.get_earliest_msg_storetime(&mq.topic, mq.queue_id),
            None => Err("no client api bound: earliest message store time needs a broker query".to_string()),
        }
    }

    /// Java: `DefaultMQProducerImpl#viewMessage`（485-489）→
    /// `MQAdminImpl#viewMessage`（258-269）：`MessageDecoder.decodeMessageId`
    /// 取物理偏移再 `viewMessage(offset)`。未绑定时 `Err`。
    pub fn view_message(&self, msg_id: &str) -> Result<MessageExt, String> {
        let api = self.bound_client_api().ok_or_else(|| {
            "no client api bound: view message needs a broker query".to_string()
        })?;
        let decoded = MessageDecoder::decode_message_id(msg_id)?;
        api.view_message(decoded.offset)
    }

    /// Java: `DefaultMQProducerImpl#queryMessage`（492-495）→
    /// `MQAdminImpl#queryMessage`（271-283+）：`isUniqueKey=false`。
    /// 未绑定时 `Err`；绑定时返回 `QueryMessageResponseBody` 原始 JSON 体。
    pub fn query_message(
        &self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin_timestamp: i64,
        end_timestamp: i64,
    ) -> Result<Vec<u8>, String> {
        match self.bound_client_api() {
            Some(api) => api.query_message_by_key(
                topic,
                key,
                max_num,
                begin_timestamp,
                end_timestamp,
                false,
            ),
            None => Err("no client api bound: query message needs a broker query".to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// Wave D1 —— machine-room / random selectors（port item 10）
// ---------------------------------------------------------------------------

/// Java: `SelectMessageQueueByMachineRoom`
///（`selector/SelectMessageQueueByMachineRoom.java:25-42`）。
///
/// 原文 `select` 直接 `return null`（机房亲和在该 tag 未实现，外层转
/// `MQClientException("select message queue return null.")`）；此处等价返回 `None`。
pub struct SelectMessageQueueByMachineRoom {
    consumer_idcs: HashSet<String>,
}

impl SelectMessageQueueByMachineRoom {
    pub fn new(consumer_idcs: HashSet<String>) -> Self {
        Self { consumer_idcs }
    }

    /// Java: `getConsumeridcs`。
    pub fn get_consumer_idcs(&self) -> &HashSet<String> {
        &self.consumer_idcs
    }

    /// Java: `setConsumeridcs`。
    pub fn set_consumer_idcs(&mut self, consumer_idcs: HashSet<String>) {
        self.consumer_idcs = consumer_idcs;
    }
}

impl MessageQueueSelector for SelectMessageQueueByMachineRoom {
    fn select(&self, _mqs: &[MessageQueue], _msg: &Message, _arg: &str) -> Option<MessageQueue> {
        None
    }
}

/// Java: `SelectMessageQueueByRandom`
///（`selector/SelectMessageQueueByRandom.java:25-33`）：
/// 实例 PRNG 按 `System.currentTimeMillis()` 做种，
/// `select` 取 `random.nextInt(mqs.size())`。
///
/// 此处以 `AtomicU64` 做种 + LCG 推进（std-only 无 `Random`）；
/// 空表返回 `None`（Java 侧 `nextInt(0)` 抛错，外层统一转 `MQClientException`）。
pub struct SelectMessageQueueByRandom {
    seed: AtomicU64,
}

impl SelectMessageQueueByRandom {
    pub fn new() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9E37_79B9_7F4A_7C15);
        Self {
            seed: AtomicU64::new(nanos | 1),
        }
    }

    fn next_u64(&self) -> u64 {
        // LCG（`PCG` 常数系；`&self` 可重入，`AtomicU64` CAS 推进）。
        let mut current = self.seed.load(Ordering::Relaxed);
        loop {
            let next = current
                .wrapping_mul(0x5851_F42D_4C95_7F2D)
                .wrapping_add(0x1405_7B7E_F767_814F);
            match self.seed.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return next,
                Err(actual) => current = actual,
            }
        }
    }
}

impl Default for SelectMessageQueueByRandom {
    fn default() -> Self {
        Self::new()
    }
}

impl MessageQueueSelector for SelectMessageQueueByRandom {
    fn select(&self, mqs: &[MessageQueue], _msg: &Message, _arg: &str) -> Option<MessageQueue> {
        if mqs.is_empty() {
            return None;
        }
        Some(mqs[(self.next_u64() % mqs.len() as u64) as usize].clone())
    }
}
// ---------------------------------------------------------------------------
impl DefaultMQProducer {

// 事务发送 —— 对齐 `DefaultMQProducerImpl#sendMessageInTransaction` / `endTransaction`
// （`DefaultMQProducerImpl-tx.java:1248-1328 / :1338-1375`）
// ---------------------------------------------------------------------------

/// Java: `sendMessageInTransaction(Message, LocalTransactionExecuter, Object)`
///（`DefaultMQProducerImpl-tx.java:1248-1251`）—— `TransactionMQProducer` 场景下的
/// 调用主体（`TransactionMQProducer#sendMessageInTransaction:80-98`
/// 直转 `DefaultMQProducerImpl#sendMessageInTransaction`）。
///
/// 流程（行号均为 `DefaultMQProducerImpl-tx.java`）：
/// - `:1251-1254` executer 与新版 listener 双空即抛（Rust 侧见
///   `SendError::Transaction`，Java 为 `MQClientException("tranExecutor is null")`）；
/// - `:1256-1259` 事务与延迟互斥，delay 直接清（半消息不走延迟改写）；
/// - `:1263-1265` 双属性预置（`TRAN_MSG=true` + `PGROUP`；`sendKernelImpl:759-762`
///   按 TRAN_MSG 挂 `TRANSACTION_PREPARED_TYPE` 位）；
/// - `:1266-1270` `this.send(msg)`（SYNC/`sendMsgTimeout`）；失败直返
///   （Java 包一层 `"send message Exception"`，Rust 侧 `SendError` 已含全上下文）；
/// - `:1272-1328` 见 `finish_transaction`。
pub fn send_message_in_transaction(
    &self,
    msg: &mut Message,
    executer: Option<&dyn LocalTransactionExecuter>,
    listener: Option<&dyn TransactionListener>,
    arg: Option<&str>,
) -> Result<TransactionSendResult, SendError> {
    // Java :1251-1254 —— 双空即抛（Rust 侧结构化错误，见 SendError::Transaction）。
    // listener 取参传入与存量 `check_listener` 的并（`:1286-1289` 的回落语义，
    // `TransactionMQProducer` 存量经 `set_check_listener` 注入）。
    let stored = self.check_listener.lock().unwrap().clone();
    let listener = listener.or(stored.as_deref());
    if executer.is_none() && listener.is_none() {
        return Err(SendError::Transaction {
            reason: "tranExecutor is null".to_string(),
        });
    }
    // Java :1256-1259 —— 事务消息禁延迟（有则清）。
    if msg.get_delay_time_level() != 0 {
        msg.clear_property(message_const::PROPERTY_DELAY_TIME_LEVEL);
    }
    // Java :1261 checkMessage —— 进程内形态省略（与 send_default_impl 同口径）。
    // Java :1264-1265 —— 半标记 + 生产者组预置。
    msg.put_property(message_const::PROPERTY_TRANSACTION_PREPARED, "true");
    msg.put_property(
        message_const::PROPERTY_PRODUCER_GROUP,
        &self.producer_group,
    );
    // Java :1266-1270 —— `this.send(msg)` + 包装抛错（Rust 侧 SendError 直返）。
    let send_result = self.send(msg)?;
    self.finish_transaction(msg, &send_result, executer, listener, arg)
}

/// 事务发送的 selector 版（`sendMessageInTransaction` + B2 selector 路由）。
///
/// Java 4.9.2 没有事务+selector 的组合重载（`DefaultMQProducer` 仅
/// `send(Message, MessageQueueSelector, Object)` 非事务版）；此处为本项目扩展：
/// 选择阶段复用 B2 `send_with_selector_timeout`（内含 `select_route` +
/// 单次内核，无 `sendDefaultImpl` 重试循环），命中队列后的本地分支/end 语义
/// 与 `send_message_in_transaction`（`:1248-1328`）完全一致。
pub fn send_message_in_transaction_with_selector(
    &self,
    msg: &mut Message,
    selector: &dyn MessageQueueSelector,
    executer: Option<&dyn LocalTransactionExecuter>,
    listener: Option<&dyn TransactionListener>,
    arg: Option<&str>,
) -> Result<TransactionSendResult, SendError> {
    // 存量 `check_listener` 回落（与 `send_message_in_transaction` 同 `:1286-1289` 口径）。
    let stored = self.check_listener.lock().unwrap().clone();
    let listener = listener.or(stored.as_deref());
    if executer.is_none() && listener.is_none() {
        return Err(SendError::Transaction {
            reason: "tranExecutor is null".to_string(),
        });
    }
    if msg.get_delay_time_level() != 0 {
        msg.clear_property(message_const::PROPERTY_DELAY_TIME_LEVEL);
    }
    msg.put_property(message_const::PROPERTY_TRANSACTION_PREPARED, "true");
    msg.put_property(
        message_const::PROPERTY_PRODUCER_GROUP,
        &self.producer_group,
    );
    // 选择阶段复用 B2（Java 无此组合重载，本项目扩展）；
    // `arg` 的 `&str` 形态与 B2 selector 面一致（Java `Object` 取 `&str`）。
    let send_result = self.send_with_selector_timeout(
        msg,
        selector,
        arg.unwrap_or(""),
        self.send_msg_timeout_ms,
    )?;
    self.finish_transaction(msg, &send_result, executer, listener, arg)
}

/// `send_message_in_transaction` 与 selector 事务版的公共后半段
///（`DefaultMQProducerImpl-tx.java:1272-1328`；抽取为私有 helper，
/// 行为与原文内联一致，无语义差）。
fn finish_transaction(
    &self,
    msg: &mut Message,
    send_result: &SendResult,
    executer: Option<&dyn LocalTransactionExecuter>,
    listener: Option<&dyn TransactionListener>,
    arg: Option<&str>,
) -> Result<TransactionSendResult, SendError> {
    // Java :1272-1273 —— 缺省 UNKNOW。
    let mut local_state = LocalTransactionState::Unknow;
    let mut local_exception: Option<String> = None;
    match send_result.send_status {
        // Java :1274-1304 —— SEND_OK 分支。
        SendStatus::SendOk => {
            // Java :1277-1283 —— `__transactionId__` 回写 + UNIQ → setTransactionId
            //（UNIQ 缺失时 Java 为 null 透传；Rust 侧恒有 UNIQ，`filter` 守卫等价）。
            if let Some(tid) = msg
                .get_property(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
                .cloned()
                .filter(|s| !s.is_empty())
            {
                // `__transactionId__` 非系统保留键（STRING_HASH_SET 无此项），
                // 此处恒成功（Java 同理不抛）；`let _` 接住 Result 表明确。
                let _ = msg.put_user_property("__transactionId__", &tid);
                msg.set_transaction_id(tid);
            }
            // Java :1284-1289 —— executer 优先、新版 listener 兜底；
            // `:1290-1292` 的 null→UNKNOW 在 Rust 类型系统下不可达（枚举恒有值）。
            // Java :1298-1302 —— `catch (Throwable)`：记异常、状态保持 UNKNOW
            //（关键：**不是** ROLLBACK；ROLLBACK 仅 :1305-1309 三种刷盘回码）。
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let Some(ex) = executer {
                    ex.execute_local_transaction_branch(msg, arg)
                } else if let Some(l) = listener {
                    l.execute_local_transaction(msg, arg)
                } else {
                    // 上游双空已拦；此臂不可达（Java 结构上等价不可能）。
                    LocalTransactionState::Unknow
                }
            })) {
                Ok(state) => {
                    local_state = state;
                    // Java :1294-1297 —— 非 COMMIT 打两行 info（此处 eprintln 同例）。
                    if local_state != LocalTransactionState::CommitMessage {
                        eprintln!("executeLocalTransactionBranch return {:?}", local_state);
                        eprintln!("{:?}", msg);
                    }
                }
                Err(payload) => {
                    // Java :1299-1301。
                    eprintln!("executeLocalTransactionBranch exception");
                    eprintln!("{:?}", msg);
                    local_exception = Some(panic_payload_string(&payload));
                }
            }
        }
        // Java :1305-1309 —— 三种刷盘回码置 ROLLBACK（`:1310-1312` 空 default
        // 保持 UNKNOW）。
        SendStatus::FlushDiskTimeout
        | SendStatus::FlushSlaveTimeout
        | SendStatus::SlaveNotAvailable => {
            local_state = LocalTransactionState::RollbackMessage;
        }
    }
    // Java :1314-1318 —— endTransaction 必调（UNKNOW → NOT_TYPE，broker 侧
    // pending 无动作等回查，见 `EndTransactionProcessor.java:99-107`）；
    // 异常 warn 吞掉后照常组装返回（Java :catch → log.warn）。
    if let Err(e) =
        self.end_transaction(msg, send_result, local_state, local_exception.as_deref())
    {
        eprintln!(
            "local transaction execute {:?}, but end broker transaction failed {}",
            local_state, e
        );
    }
    // Java :1320-1327 —— 结果组装只调六 setter，从不 setRemark（remark 恒 null；
    // `:1372` 的 "executeLocalTransactionBranch exception: ..." 只属于 end 请求的
    // remark，见 `end_transaction`，此处不得回写结果对象）。
    let transaction_id = msg
        .get_property(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        .cloned()
        .filter(|s| !s.is_empty());
    Ok(TransactionSendResult {
        send_status: send_result.send_status,
        msg_id: send_result.msg_id.clone(),
        message_queue: MessageQueue {
            topic: send_result.message_queue_topic.clone(),
            broker_name: send_result.message_queue_broker_name.clone(),
            queue_id: send_result.message_queue_id,
        },
        queue_offset: send_result.queue_offset,
        transaction_id,
        local_transaction_state: local_state,
        remark: None,
    })
}

/// Java: `endTransaction(Message, SendResult, LocalTransactionState, Throwable)`
///（`DefaultMQProducerImpl-tx.java:1338-1375`）。
///
/// - `:1341-1348` `offsetMsgId` 有则解码取 commitLogOffset
///   （`MessageDecoder.decodeMessageId`），无则 `sendResult.getMsgId()`；
///   本项目无 offset 编码串，按 `SendResult.queue_commit_log_offset` 直取
///   （`InProcessBroker` 由 `wrote_offset` 回填；注入内核由字面量给定）。
/// - `:1349` `transactionId = sendResult.getTransactionId()` —— 本项目
///   `SendResult` 无此字段，按 `__transactionId__`/UNIQ 回填值取用
///   （`finish_transaction:1277-1283` 口径的同源值）。
/// - `:1350` `brokerAddr = findBrokerAddressInPublish...` —— 进程内无地址表，
///   按 `SendResult.message_queue_broker_name`（逻辑 broker 名即发射目标，
///   `TransactionMQProducer` 回查面同理）。
/// - `:1354-1366` COMMIT→8 / ROLLBACK→12 / UNKNOW→NOT（`MessageSysFlag`）；
/// - `:1367-1371` header 装配（`fromTransactionCheck=false` +
///   `msg.getTransactionId()` + `msgId = sendResult.getMsgId()`）；
/// - `:1372` remark 口径；`:1373-1374` `endTransactionOneway(...,
///   this.getSendMsgTimeout())` 经 `end_sender` 发出（TCP 形态的 3000ms
///   超时在 std-only 无对应，偏差见 `TcpEndTransactionSender`）。
fn end_transaction(
    &self,
    msg: &Message,
    send_result: &SendResult,
    local_state: LocalTransactionState,
    exception: Option<&str>,
) -> Result<(), String> {
    let mut header = EndTransactionRequestHeader {
        producer_group: self.producer_group.clone(),
        tran_state_table_offset: send_result.queue_offset,
        commit_log_offset: send_result.queue_commit_log_offset,
        commit_or_rollback: message_sys_flag::TRANSACTION_NOT_TYPE,
        from_transaction_check: false,
        transaction_id: msg
            .get_property(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_default(),
        msg_id: send_result.msg_id.clone(),
    };
    // Java :1354-1358（COMMIT）、:1359-1361（ROLLBACK）、:1363-1366（UNKNOW→NOT）。
    match local_state {
        LocalTransactionState::CommitMessage => {
            header.commit_or_rollback = message_sys_flag::TRANSACTION_COMMIT_TYPE;
        }
        LocalTransactionState::RollbackMessage => {
            header.commit_or_rollback = message_sys_flag::TRANSACTION_ROLLBACK_TYPE;
        }
        LocalTransactionState::Unknow => {
            header.commit_or_rollback = message_sys_flag::TRANSACTION_NOT_TYPE;
        }
    }
    // Java :1372。
    let remark = exception.map(|e| format!("executeLocalTransactionBranch exception: {}", e));
    // Java :1368（`doExecuteEndTransactionHook(msg, sendResult.getMsgId(), brokerAddr,
    // localTransactionState, false)`），此处经 `do_execute_end_transaction_hook`
    //（`hasEndTransactionHook` 空跳过；trace `EndTransactionTraceHookImpl` 即注册于此）。
    self.do_execute_end_transaction_hook(
        msg,
        &send_result.msg_id,
        &send_result.message_queue_broker_name,
        local_state,
        false,
    );
    // Java :1373-1374（无 hook 基础设施，doExecuteEndTransactionHook 略去——
    // 与回查面 process_transaction_state 同口径）。
    self.end_sender.lock().unwrap().end_transaction_oneway(
        &send_result.message_queue_broker_name,
        &header,
        remark.as_deref(),
    )
}
}

/// 发送核钩子快照（`send_kernel_impl` 的 `&self` 无关部 + async/batch
/// 线程共享部；`Clone` 后跨线程，Java 口径 async 线程本就只带快照，
/// 见 `kernel_send_once` 注记）。
#[derive(Clone, Default)]
pub struct SendHookSnapshot {
    /// Java: `defaultMQProducer.getProducerGroup()`（before/after 上下文装配用）
    pub producer_group: String,
    /// Java: `defaultMQProducer.getClientIP()`（`bornHost` 槽位；进程内取 clientId，见装配点注）
    pub born_host: String,
    /// Java: `defaultMQProducer.getNamespace()`（上下文 `namespace` 槽位）
    pub namespace: String,
    /// `checkForbiddenHookList` 快照
    pub check_forbidden: Vec<Arc<dyn CheckForbiddenHook>>,
    /// `sendMessageHookList` 快照
    pub send_hooks: Vec<Arc<dyn SendMessageHook>>,
}

impl SendHookSnapshot {
    /// 空快照（钩子恒空；单测默认口径）。
    pub fn empty(group: &str) -> Self {
        Self {
            producer_group: group.to_string(),
            ..Default::default()
        }
    }

    /// Java: `hasCheckForbiddenHook` 快照口径
    pub fn has_check_forbidden(&self) -> bool {
        !self.check_forbidden.is_empty()
    }

    /// Java: `hasSendMessageHook` 快照口径
    pub fn has_send_hooks(&self) -> bool {
        !self.send_hooks.is_empty()
    }

    /// Java: `executeCheckForbiddenHook(:950-956)` 快照口径（无吞错，首 `Err` 直返）。
    pub fn execute_check_forbidden(&self, ctx: &CheckForbiddenContext) -> Result<(), String> {
        for hook in &self.check_forbidden {
            hook.check_forbidden(ctx)?;
        }
        Ok(())
    }

    /// Java: `executeSendMessageHookBefore(:962-972)` 快照口径（逐钩子吞错）。
    pub fn execute_send_before(&self, ctx: &mut SendMessageContext) {
        for hook in &self.send_hooks {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook.send_message_before(ctx);
            }));
        }
    }

    /// Java: `executeSendMessageHookAfter(:974-984)` 快照口径（逐钩子吞错）。
    pub fn execute_send_after(&self, ctx: &mut SendMessageContext) {
        for hook in &self.send_hooks {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook.send_message_after(ctx);
            }));
        }
    }

    /// `sendKernelImpl:764-794` 上下文装配（check + before 共用；`sendResult/exception`
    /// 由 after 前回填）。`msg` 克隆入上下文（Java 持 live 引用，
    /// 钩子对消息本体的改动此处不可见，偏差见模块头）。
    pub fn send_context(
        &self,
        msg: &Message,
        mq: &MessageQueue,
        mode: CommunicationMode,
    ) -> SendMessageContext {
        SendMessageContext {
            producer_group: self.producer_group.clone(),
            message: msg.clone(),
            mq: mq.clone(),
            broker_addr: mq.broker_name.clone(),
            born_host: self.born_host.clone(),
            communication_mode: mode,
            send_result: None,
            exception: None,
            mq_trace_context: None,
            props: None,
            producer: Some(self.producer_group.clone()),
            msg_type: SendMessageContext::classify_msg_type(msg),
            namespace: self.namespace.clone(),
        }
    }

    /// `CheckForbiddenContext` 装配（`sendKernelImpl:764-774`）。
    /// 偏差：`nameSrvAddr`（Java `getNamesrvAddr()`）进程内无注册中心，置空；
    /// `brokerAddr` 取逻辑 broker 名（无地址表）；`unitMode` 无此模式，恒 false。
    pub fn check_context(
        &self,
        msg: &Message,
        mq: &MessageQueue,
        mode: CommunicationMode,
    ) -> CheckForbiddenContext {
        CheckForbiddenContext {
            name_srv_addr: String::new(),
            group: self.producer_group.clone(),
            message: msg.clone(),
            mq: mq.clone(),
            broker_addr: mq.broker_name.clone(),
            communication_mode: mode,
            send_result: None,
            exception: None,
            arg: None,
            unit_mode: false,
        }
    }
}

/// `catch_unwind` 载荷可读化（Java 侧 `e.toString()`；透传 panic 消息，
/// 非字符串载荷记类型占位）。
fn panic_payload_string(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

// ---------------------------------------------------------------------------
// MessageQueueSelector —— 对齐 `org.apache.rocketmq.client.producer`
// ---------------------------------------------------------------------------

/// Java: `MessageQueueSelector#select(List<MessageQueue> mqs, Message msg, Object arg)`。
///
/// - `mqs`：该 topic 的全部可写队列（`TopicPublishInfo.messageQueueList` 等价；
///   `select_route` 已提前做命名空间剥离，选择器看到的永远是用户态 topic）；
/// - `msg`：克隆后的用户消息（`MessageAccessor.cloneMessage` 口径，见 `select_route`）；
/// - `arg`：路由参数（Java `Object`；std-only 取 `&str`，整型 key 传十进制串）。
///
/// 返回 `None` 对应 Java 返回 `null` → `MQClientException("select message queue return null.")`；
/// 方法内 panic 会被捕获并同样转 `SendError::Selector`（Java catch `Throwable` 口径）。
pub trait MessageQueueSelector: Send + Sync {
    fn select(&self, mqs: &[MessageQueue], msg: &Message, arg: &str) -> Option<MessageQueue>;
}

/// Java: `org.apache.rocketmq.client.producer.selector.SelectMessageQueueByHash`。
///
/// `arg.hashCode()` 取模（负数先 `Math.abs`）。`arg: &str` 按 Java
/// `String.hashCode()`（`h = 31 * h + c`，`c` 为 UTF-16 码元）计算以 1:1 对齐；
/// 空表返回 `None`（Java 侧 `x % 0` 抛错，外层统一转 `MQClientException`）。
///
/// 偏差：`Math.abs(Integer.MIN_VALUE)` 仍为负（Java 原样透出负下标越界）；
/// 此处按 `i64` 取绝对值，恒落到合法下标（fail-open，见单测）。
pub struct SelectMessageQueueByHash;

impl SelectMessageQueueByHash {
    /// Java `String.hashCode()`（`String.java`）：`h = 31 * h + c`，`c` 为 UTF-16 码元，
    /// `int` 溢出回绕（此处 `wrapping_*` 等价）。
    pub fn java_string_hash(s: &str) -> i32 {
        let mut h: i32 = 0;
        for c in s.encode_utf16() {
            h = h.wrapping_mul(31).wrapping_add(c as i32);
        }
        h
    }
}

impl MessageQueueSelector for SelectMessageQueueByHash {
    fn select(&self, mqs: &[MessageQueue], _msg: &Message, arg: &str) -> Option<MessageQueue> {
        if mqs.is_empty() {
            return None;
        }
        let v = Self::java_string_hash(arg) as i64;
        Some(mqs[v.abs() as usize % mqs.len()].clone())
    }
}

// ---------------------------------------------------------------------------
// 命名空间 —— `NamespaceUtil#wrapNamespace / withoutNamespace` 口径
// （`NamespaceUtil.java:43-104`；`isSystemResource` 见同文件 :122-130）
// ---------------------------------------------------------------------------

/// Java: `NamespaceUtil#isRetryTopic`（:133-135）。
fn is_retry_topic(resource: &str) -> bool {
    !resource.is_empty()
        && resource.starts_with(crate::common::mix_all::RETRY_GROUP_TOPIC_PREFIX)
}

/// Java: `NamespaceUtil#isDLQTopic`（:137-139）。
fn is_dlq_topic(resource: &str) -> bool {
    !resource.is_empty()
        && resource.starts_with(crate::common::mix_all::DLQ_GROUP_TOPIC_PREFIX)
}

/// Java: `NamespaceUtil#withOutRetryAndDLQ`（:143-156）。
fn without_retry_and_dlq(original: &str) -> &str {
    if original.is_empty() {
        return "";
    }
    if is_retry_topic(original) {
        return &original[crate::common::mix_all::RETRY_GROUP_TOPIC_PREFIX.len()..];
    }
    if is_dlq_topic(original) {
        return &original[crate::common::mix_all::DLQ_GROUP_TOPIC_PREFIX.len()..];
    }
    original
}

/// Java: `NamespaceUtil#isSystemResource`（:122-130）——
/// `TopicValidator.isSystemTopic(resource) || MixAll.isSysConsumerGroup(resource)`。
fn is_system_resource(resource: &str) -> bool {
    if resource.is_empty() {
        return false;
    }
    crate::common::topic_validator::is_system_topic(resource)
        || crate::common::mix_all::is_sys_consumer_group(resource)
}

/// Java: `NamespaceUtil#isAlreadyWithNamespace`（:106-114）。
pub fn is_already_with_namespace(resource: &str, namespace: &str) -> bool {
    if namespace.is_empty() || resource.is_empty() || is_system_resource(resource) {
        return false;
    }
    let stripped = without_retry_and_dlq(resource);
    stripped.starts_with(&format!("{}%", namespace))
}

/// Java: `NamespaceUtil#wrapNamespace(namespace, resource)`（:84-104）——
/// 任一为空 → 原样；系统资源或已带命名空间 → 原样（:89）；
/// 否则 RETRY/DLQ 前缀（:93-104：`withOutRetryAndDLQ` 后重挂，
/// `%RETRY%g` → `%RETRY%ns%g` 而非 `ns%%RETRY%g`）。
pub fn with_namespace(topic: &str, namespace: &str) -> String {
    if namespace.is_empty() || topic.is_empty() {
        return topic.to_string();
    }
    if is_system_resource(topic) || is_already_with_namespace(topic, namespace) {
        return topic.to_string();
    }
    let stripped = without_retry_and_dlq(topic);
    let mut out = String::new();
    if is_retry_topic(topic) {
        out.push_str(crate::common::mix_all::RETRY_GROUP_TOPIC_PREFIX);
    }
    if is_dlq_topic(topic) {
        out.push_str(crate::common::mix_all::DLQ_GROUP_TOPIC_PREFIX);
    }
    out.push_str(namespace);
    out.push('%');
    out.push_str(stripped);
    out
}

/// Java: `NamespaceUtil#withoutNamespace(resource)`（:43-66）——
/// 空或系统资源 → 原样（:45）；否则 RETRY/DLQ 前缀保留后剥离首个 `%` 前段。
pub fn without_namespace_single(resource: &str) -> String {
    if resource.is_empty() || is_system_resource(resource) {
        return resource.to_string();
    }
    let mut out = String::new();
    if is_retry_topic(resource) {
        out.push_str(crate::common::mix_all::RETRY_GROUP_TOPIC_PREFIX);
    }
    if is_dlq_topic(resource) {
        out.push_str(crate::common::mix_all::DLQ_GROUP_TOPIC_PREFIX);
    }
    let stripped = without_retry_and_dlq(resource);
    match stripped.find('%') {
        Some(idx) if idx > 0 => {
            out.push_str(&stripped[idx + 1..]);
            out
        }
        _ => resource.to_string(),
    }
}

/// Java: `NamespaceUtil#withoutNamespace(resource, namespace)`（:76-89）——
/// 任一为空 → 原样；`withOutRetryAndDLQ` 后以 `namespace%` 开头才剥离
///（否则原样，即命名空间不匹配不碰）；剥离走单参口径。
pub fn without_namespace(topic: &str, namespace: &str) -> String {
    if topic.is_empty() || namespace.is_empty() {
        return topic.to_string();
    }
    let stripped = without_retry_and_dlq(topic);
    if stripped.starts_with(&format!("{}%", namespace)) {
        return without_namespace_single(topic);
    }
    topic.to_string()
}

/// 选择阶段（SYNC / ASYNC / ONEWAY 共用；Java `sendSelectImpl` 的 L1152-1175 段）。
///
/// - 空路由 → `NoRoute`（Java L1177-1180 `validateNameServerSetting + "No route info..."`）；
/// - 选择器抛错/panic → `Selector("select message queue threw exception.")`（L1163-1165）；
/// - 选择耗时耗尽 `timeout` → `CallTimeout("sendSelectImpl call timeout")`（L1167-1170，
///   先于 null 判定，超时与 null 并发时 Java 抛超时）；
/// - 选择器返回 `None` → `Selector("select message queue return null.")`（L1171-1175）；
/// - 成功返回 `(用户态 topic, 命名空间重挂后的目标队列, 剩余超时)`
///   （L1162 `queueWithNamespace` + L1172 `timeout - costTime`）；
/// - 偏差：`makeSureStateOK` 在本仓无对应（无启停门禁）；
///   `Validators.checkMessage` 由 `send_with_selector_timeout` 在路由前执行
///  （Java `sendSelectImpl:1148` 口径），`select_route` 本体不再重复校验。
fn select_route(
    routing: &[MessageQueue],
    msg: &Message,
    selector: &dyn MessageQueueSelector,
    arg: &str,
    namespace: &str,
    begin_ms: u64,
    timeout_ms: u64,
) -> Result<(String, MessageQueue, u64), SendError> {
    if routing.is_empty() {
        return Err(SendError::NoRoute {
            topic: msg.topic.clone(),
        });
    }
    // Java: `Message userMessage = MessageAccessor.cloneMessage(msg)` + `setTopic(userTopic)`（L1158-1160）
    let mut user_msg = msg.clone();
    user_msg.topic = without_namespace(&msg.topic, namespace);
    let user_topic = user_msg.topic.clone();
    // Java 执行顺序：L1163-1165 selector 先执行（抛错即抛）→ L1167-1170 `timeout < costTime`
    // 熔断 → L1171-1175 `mq == null → return null`。超时与 null 并发时 Java 抛超时，
    // 故此处同样先熔断后判 null（4 票 verify must_fix #3）。
    let selected = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        selector.select(routing, &user_msg, arg)
    })) {
        Ok(v) => v,
        Err(_) => {
            return Err(SendError::Selector {
                reason: "select message queue threw exception.".to_string(),
            });
        }
    };
    let cost = now_ms().saturating_sub(begin_ms);
    if timeout_ms < cost {
        return Err(SendError::CallTimeout {
            cost_ms: cost,
            timeout_ms,
        });
    }
    let selected = match selected {
        Some(mq) => mq,
        None => {
            return Err(SendError::Selector {
                reason: "select message queue return null.".to_string(),
            });
        }
    };
    // Java: `mq = queueWithNamespace(selector.select(...))`（L1162）
    let mut namespaced = selected.clone();
    namespaced.topic = with_namespace(&selected.topic, &namespace);
    Ok((user_topic, namespaced, timeout_ms.saturating_sub(cost)))
}

// ---------------------------------------------------------------------------
// Request-Reply —— 对齐 `org.apache.rocketmq.client.impl.producer.*`
// （`DefaultMQProducerImpl#request` 六重载 + `waitResponse/requestFail/`
// `prepareSendRequest`，见同目录 Java 参考
// `DefaultMQProducerImpl-tx.java:1394-1605`；`CorrelationIdUtil/
// RequestResponseFuture/RequestFutureTable/RequestCallback/
// RequestTimeoutException.java` 4.9.2 原文见各类型注释，GitHub
// release-4.9.2 取值，行号为该 tag 下行号，本地无这些文件）
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.exception.RequestTimeoutException`
///（`RequestTimeoutException.java:1-~30`，`extends MQClientException`，
/// `waitResponse` 超时分支抛出，`getResponseCode() == REQUEST_TIMEOUT_EXCEPTION`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestTimeoutException {
    /// Java: `ClientErrorCode.REQUEST_TIMEOUT_EXCEPTION`（= 10006）
    pub code: i32,
    /// Java: `"send request message to <topic> OK, but wait reply message timeout, X ms."`
    pub reason: String,
}

impl RequestTimeoutException {
    /// Java: `new RequestTimeoutException(ClientErrorCode.REQUEST_TIMEOUT_EXCEPTION, msg)`
    ///（`DefaultMQProducerImpl-tx.java:1542-1543`）。
    pub fn new(topic: &str, timeout_ms: u64) -> Self {
        Self {
            code: client_error_code::REQUEST_TIMEOUT_EXCEPTION,
            reason: format!(
                "send request message to <{}> OK, but wait reply message timeout, {} ms.",
                topic, timeout_ms
            ),
        }
    }
}

impl std::fmt::Display for RequestTimeoutException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RequestTimeoutException({}): {}", self.code, self.reason)
    }
}

impl std::error::Error for RequestTimeoutException {}

/// `request` 同步重载的错误（Java: `waitResponse` 的双分支，
/// `DefaultMQProducerImpl-tx.java:1538-1549`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestError {
    /// Java: `sendRequestOk == true + response == null → throw RequestTimeoutException`
    Timeout(RequestTimeoutException),
    /// Java: `sendRequestOk == false + response == null → throw MQClientException(fail, cause)`；
    /// Rust 侧 cause 为文本（`SendError`/`String` 的 Display），无异常链。
    SendFailed {
        topic: String,
        cause: Option<String>,
    },
}

impl std::fmt::Display for RequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RequestError::Timeout(e) => write!(f, "{}", e),
            RequestError::SendFailed { topic, cause } => write!(
                f,
                "send request message to <{}> fail, cause: {}",
                topic,
                cause.as_deref().unwrap_or("unknown")
            ),
        }
    }
}

impl std::error::Error for RequestError {}

/// Java: `org.apache.rocketmq.client.RequestCallback`
///（`RequestCallback.java:1-~40`：`onSuccess(Message)` / `onException(Throwable)`）。
/// Rust 侧异常为文本（本仓 `SendCallback` 同例，不建异常体系）。
pub trait RequestCallback: Send + Sync {
    /// Java: `onSuccess(Message responseMessage)`
    fn on_success(&self, msg: Message);
    /// Java: `onException(Throwable e)`
    fn on_exception(&self, err: String);
}

/// Java: `org.apache.rocketmq.client.impl.producer.CorrelationIdUtil`
///（`CorrelationIdUtil.java:1-~40`）：
/// `createCorrelationId() = UtilAll.getPid() + "#" + currentTimeMillis + "#" + counter`。
pub struct CorrelationIdUtil;

/// Java: `AtomicInteger` 自增种子（`CorrelationIdUtil.java` 静态计数器；
/// 初值偏差：Java 原文初值未在本地留档，此处取 0，`getAndIncrement` 语义一致，
/// 唯一性由 `pid#时间#自增` 三段保证）。
static CORRELATION_ID_COUNTER: AtomicU64 = AtomicU64::new(0);

impl CorrelationIdUtil {
    /// Java: `CorrelationIdUtil#createCorrelationId`（见本类型注释）。
    pub fn create_correlation_id() -> String {
        format!(
            "{}#{}#{}",
            std::process::id(),
            now_ms(),
            CORRELATION_ID_COUNTER.fetch_add(1, Ordering::SeqCst)
        )
    }
}

/// Java: `org.apache.rocketmq.client.impl.producer.RequestResponseFuture`
///（`RequestResponseFuture.java:1-~150`）：`CountDownLatch(1)` 语义此处用
/// `Mutex + Condvar` 等价实现（`putResponseMessage` → `countDown + notify`，
/// `waitResponseMessage(timeout)` → `await(timeout)` 后取值）。
pub struct RequestResponseFuture {
    /// Java: `correlationId`
    correlation_id: String,
    /// Java: `timeoutMillis`
    timeout_ms: u64,
    /// Java: `beginTimestamp = System.currentTimeMillis()`（构造时）
    begin_timestamp_ms: u64,
    /// Java: `requestCallback`（可空；同步 request 传 null）
    callback: Mutex<Option<Arc<dyn RequestCallback>>>,
    /// `CountDownLatch` 位 + `responseMessage/sendRequestOk/cause` 三态
    inner: Mutex<FutureInner>,
    /// Java: `CountDownLatch#countDown` 的唤醒等价物
    notify: Condvar,
}

struct FutureInner {
    /// Java: `responseMessage`（`putResponseMessage` 写入，null 表超时/失败）
    response_message: Option<Message>,
    /// Java: `sendRequestOk`（初值 true；发送失败置 false）
    send_request_ok: bool,
    /// Java: `cause`（发送异常）
    cause: Option<String>,
}

impl RequestResponseFuture {
    /// Java: `new RequestResponseFuture(correlationId, timeoutMillis, requestCallback)`。
    pub fn new(
        correlation_id: &str,
        timeout_ms: u64,
        callback: Option<Arc<dyn RequestCallback>>,
    ) -> Self {
        Self::new_at(
            correlation_id,
            timeout_ms,
            callback,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
        )
    }

    fn new_at(
        correlation_id: &str,
        timeout_ms: u64,
        callback: Option<Arc<dyn RequestCallback>>,
        begin_timestamp_ms: u64,
    ) -> Self {
        Self {
            correlation_id: correlation_id.to_string(),
            timeout_ms,
            begin_timestamp_ms,
            callback: Mutex::new(callback),
            inner: Mutex::new(FutureInner {
                response_message: None,
                send_request_ok: true,
                cause: None,
            }),
            notify: Condvar::new(),
        }
    }

    /// Java: `getCorrelationId()`
    pub fn correlation_id(&self) -> &str {
        &self.correlation_id
    }

    /// Java: `getBeginTimestamp()`
    pub fn begin_timestamp_ms(&self) -> u64 {
        self.begin_timestamp_ms
    }

    /// Java: `getTimeoutMillis()`
    pub fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }

    /// Java: `isSendRequestOk()`
    pub fn is_send_request_ok(&self) -> bool {
        self.inner.lock().unwrap().send_request_ok
    }

    /// Java: `setSendRequestOk(boolean)`
    pub fn set_send_request_ok(&self, ok: bool) {
        self.inner.lock().unwrap().send_request_ok = ok;
    }

    /// Java: `getCause()`
    pub fn cause(&self) -> Option<String> {
        self.inner.lock().unwrap().cause.clone()
    }

    /// Java: `setCause(Throwable)`
    pub fn set_cause(&self, cause: String) {
        self.inner.lock().unwrap().cause = Some(cause);
    }

    /// Java: `putResponseMessage(Message)`（含 `countDown()`；`requestFail/`
    /// 超时扫描传 null，此处为 `None`）。
    pub fn put_response_message(&self, msg: Option<Message>) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.response_message = msg;
        }
        self.notify.notify_all();
    }

    /// Java: `waitResponseMessage(long timeout)`（`RequestResponseFuture.java:~
    /// 60-80`）：`await(timeout)` 后返回 `responseMessage`（可空；
    /// 空与否的语义由 `waitResponse` 双分支判定，此处只透传）。
    pub fn wait_response_message(&self, timeout_ms: u64) -> Option<Message> {
        let guard = self.inner.lock().unwrap();
        if let Some(m) = guard.response_message.clone() {
            return Some(m);
        }
        let (guard, _) = self
            .notify
            .wait_timeout(guard, Duration::from_millis(timeout_ms))
            .unwrap();
        guard.response_message.clone()
    }

    /// Java: `isTimeout()`（`RequestResponseFuture.java:~90-100`）：
    /// `now - beginTimestamp >= timeoutMillis`。
    ///（扫描线程另有 +1000ms 宽限，见 `scan_expired_request`。）
    pub fn is_timeout(&self) -> bool {
        now_ms().saturating_sub(self.begin_timestamp_ms) >= self.timeout_ms
    }

    /// Java: `executeRequestCallback()`（`RequestResponseFuture.java:~100-130`）：
    /// 有响应 → `onSuccess(response)`，否则 → `onException(cause)`。
    pub fn execute_request_callback(&self) {
        let (cb, response, cause) = {
            let inner = self.inner.lock().unwrap();
            (
                self.callback.lock().unwrap().clone(),
                inner.response_message.clone(),
                inner.cause.clone(),
            )
        };
        if let Some(cb) = cb {
            match response {
                Some(m) => {
                    let _ = std::panic::catch_unwind(
                        std::panic::AssertUnwindSafe(|| cb.on_success(m)),
                    );
                }
                None => {
                    let err = cause.unwrap_or_else(|| "wait reply message timeout".to_string());
                    let _ = std::panic::catch_unwind(
                        std::panic::AssertUnwindSafe(|| cb.on_exception(err)),
                    );
                }
            }
        }
    }
}

/// Java: `org.apache.rocketmq.client.impl.producer.RequestFutureTable`
///（`RequestFutureTable.java:1-~110`）：全局 `ConcurrentHashMap<String,
/// RequestResponseFuture>` + `AtomicInteger producerNum` 引用计数。
/// Rust 侧：`OnceLock<Mutex<HashMap>>`（`ConcurrentHashMap` 等价）+
/// `AtomicUsize producerNum`。
pub struct RequestFutureTable;

static REQUEST_FUTURE_MAP: OnceLock<Mutex<HashMap<String, Arc<RequestResponseFuture>>>> =
    OnceLock::new();
static PRODUCER_NUM: AtomicUsize = AtomicUsize::new(0);
/// 扫描线程停机位（`shutdown` 归零时置 true；`start` 首个 producer 置 false 后起线程）。
/// 偏差：Java 为 `ScheduledExecutorService#shutdown`（任务级取消）；
/// 此处为进程内协作式停机（见 `start_request_scan_thread` 注释）。
static REQUEST_SCAN_STOP: AtomicBool = AtomicBool::new(false);

fn request_future_map() -> &'static Mutex<HashMap<String, Arc<RequestResponseFuture>>> {
    REQUEST_FUTURE_MAP.get_or_init(|| Mutex::new(HashMap::new()))
}

impl RequestFutureTable {
    /// Java: `getRequestFutureTable().put(correlationId, future)`
    pub fn put(correlation_id: &str, future: Arc<RequestResponseFuture>) {
        request_future_map()
            .lock()
            .unwrap()
            .insert(correlation_id.to_string(), future);
    }

    /// Java: `getRequestFutureTable().get(correlationId)`（326 唤醒链用）
    pub fn get(correlation_id: &str) -> Option<Arc<RequestResponseFuture>> {
        request_future_map()
            .lock()
            .unwrap()
            .get(correlation_id)
            .cloned()
    }

    /// Java: `getRequestFutureTable().remove(correlationId)`
    pub fn remove(correlation_id: &str) -> Option<Arc<RequestResponseFuture>> {
        request_future_map().lock().unwrap().remove(correlation_id)
    }

    /// 326 唤醒链（`ClientRemotingProcessor#processReplyMessage`，
    /// `ClientRemotingProcessor.java:275-291`）：命中则 `putResponse`
    /// + `remove` + `onSuccess` 回调，返回 true；未命中返回 false
    ///（调用方保留 warn 口径，见 `client_remoting`）。
    pub fn wake_with_reply(correlation_id: &str, reply: Message) -> bool {
        let future = match Self::remove(correlation_id) {
            Some(f) => f,
            None => return false,
        };
        future.put_response_message(Some(reply));
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            future.execute_request_callback()
        }));
        true
    }

    /// Java: `getProducerNum()`（`AtomicInteger`；`startScheduledTask/shutdown` 用）
    pub fn producer_num() -> usize {
        PRODUCER_NUM.load(Ordering::SeqCst)
    }

    /// Java: `getProducerNum().incrementAndGet()`
    pub fn inc_producer_num() -> usize {
        PRODUCER_NUM.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Java: `getProducerNum().decrementAndGet()`
    pub fn dec_producer_num() -> usize {
        PRODUCER_NUM.fetch_sub(1, Ordering::SeqCst).saturating_sub(1)
    }

    /// Java: `scanExpiredRequest()`（`RequestFutureTable.java:~60-90`）：
    /// `(beginTimestamp + timeoutMillis + 1000) <= now` 则移除 +
    /// `putResponseMessage(null)` + `executeRequestCallback()`（异常 warn 吞掉）。
    pub fn scan_expired_request() {
        let expired: Vec<Arc<RequestResponseFuture>> = {
            let now = now_ms();
            let mut map = request_future_map().lock().unwrap();
            let mut out = Vec::new();
            map.retain(|_, future| {
                if future.begin_timestamp_ms.saturating_add(future.timeout_ms).saturating_add(1000)
                    <= now
                {
                    out.push(future.clone());
                    false
                } else {
                    true
                }
            });
            out
        };
        for future in expired {
            future.put_response_message(None);
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                future.execute_request_callback()
            }));
        }
    }
}

/// Java: `startScheduledTask` 的调度体（`DefaultMQProducerImpl-tx.java:238-250`）：
/// `scheduleAtFixedRate(scanExpiredRequest, initialDelay=3s, period=1s)`。
/// std-only 形态：`std::thread` 后台循环等价（执行器替换，B2 select-async 同构）；
/// `REQUEST_SCAN_STOP` 协作式停机（见该静态注释）。
/// 偏差：归零后重起会 spawn 新线程而旧线程至多再跑一轮（sleep 粒度），
/// 扫描幂等故无害。
fn start_request_scan_thread() {
    REQUEST_SCAN_STOP.store(false, Ordering::SeqCst);
    let _ = std::thread::Builder::new()
        .name("rmq-request-scan".to_string())
        .spawn(|| {
            std::thread::sleep(Duration::from_secs(3));
            while !REQUEST_SCAN_STOP.load(Ordering::SeqCst) {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    RequestFutureTable::scan_expired_request()
                }));
                std::thread::sleep(Duration::from_secs(1));
            }
        });
}

/// Java: `shutdown` 归零分支的 `scheduledExecutorService.shutdown()` 等价位。
fn stop_request_scan_thread() {
    REQUEST_SCAN_STOP.store(true, Ordering::SeqCst);
}

/// `SendCallback`（B1，`mq_client_api`）到 request future 的桥接：
/// 成功置 `sendRequestOk=true`；异常记 cause 后走 `requestFail`
///（`DefaultMQProducerImpl-tx.java:1441-1445/1498-1502/1567-1570` 的匿名类）。
struct RequestSendCallback {
    correlation_id: String,
    future: Arc<RequestResponseFuture>,
}

impl super::mq_client_api::SendCallback for RequestSendCallback {
    fn on_success(&self, _r: SendResult) {
        self.future.set_send_request_ok(true);
    }

    fn on_exception(&self, err: String) {
        self.future.set_cause(err);
        DefaultMQProducer::request_fail(&self.correlation_id);
    }
}

impl DefaultMQProducer {
    /// Java: `prepareSendRequest(msg, timeout)`（`DefaultMQProducerImpl-tx.java:1588-1605`）：
    /// 注入 `CORRELATION_ID / REPLY_TO_CLIENT / TTL` 三属性。
    /// 路由预热段（L1595-1604：`tryToFindTopicPublishInfo + sendHeartbeatToAllBrokerWithLock`，
    /// cost>500 warn）：进程内无 NameServer 发现，此处路由表为空时记 warn 后直接返回
    ///（发送阶段同样报 `NoRoute`，行为闭环）。
    pub fn prepare_send_request(&self, msg: &mut Message, timeout_ms: u64) {
        let correlation_id = CorrelationIdUtil::create_correlation_id();
        let request_client_id = self.get_client_id();
        msg.put_property(message_const::PROPERTY_CORRELATION_ID, &correlation_id);
        msg.put_property(
            message_const::PROPERTY_MESSAGE_REPLY_TO_CLIENT,
            &request_client_id,
        );
        msg.put_property(
            message_const::PROPERTY_MESSAGE_TTL,
            &timeout_ms.to_string(),
        );
        if self.routing_table(&msg.topic).is_empty() {
            eprintln!(
                "prepare send request for <{}>: no route info (in-process, skip discovery)",
                msg.topic
            );
        }
    }

    /// Java: `request(Message, long)`（`DefaultMQProducerImpl-tx.java:1394-1423`）：
    /// direct 同步 request（`sendDefaultImpl` 口径）。
    /// 偏差：Java 经 `sendDefaultImpl(ASYNC, SendCallback)` 发送（网络异步）；
    /// 进程内发送同步无阻塞，此处直接走 `send_default_impl` 后置位，语义等价。
    pub fn request(
        &self,
        msg: &mut Message,
        timeout_ms: u64,
    ) -> Result<Message, RequestError> {
        let begin = now_ms();
        self.prepare_send_request(msg, timeout_ms);
        let correlation_id = msg
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .cloned()
            .unwrap_or_default();
        let future = Arc::new(RequestResponseFuture::new(&correlation_id, timeout_ms, None));
        RequestFutureTable::put(&correlation_id, future.clone());
        let cost = now_ms().saturating_sub(begin);
        match self.send_default_impl(msg, timeout_ms.saturating_sub(cost)) {
            Ok(_) => future.set_send_request_ok(true),
            Err(e) => {
                future.set_send_request_ok(false);
                future.put_response_message(None);
                future.set_cause(e.to_string());
            }
        }
        let result = Self::wait_response(&msg.topic.clone(), timeout_ms, &future, cost);
        RequestFutureTable::remove(&correlation_id);
        result
    }

    /// Java: `request(Message, RequestCallback, long)`（`DefaultMQProducerImpl-tx.java:1425-1447`）：
    /// direct 异步 request。偏差：发送段见 `request`（调用方线程直接发送，
    /// 回调仍经 future/326 异步触发，见本类型注释）。
    pub fn request_async(
        &self,
        msg: &Message,
        callback: Arc<dyn RequestCallback>,
        timeout_ms: u64,
    ) {
        let mut owned = msg.clone();
        let begin = now_ms();
        self.prepare_send_request(&mut owned, timeout_ms);
        let correlation_id = owned
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .cloned()
            .unwrap_or_default();
        let future =
            Arc::new(RequestResponseFuture::new(&correlation_id, timeout_ms, Some(callback)));
        RequestFutureTable::put(&correlation_id, future.clone());
        let cost = now_ms().saturating_sub(begin);
        match self.send_default_impl(&mut owned, timeout_ms.saturating_sub(cost)) {
            Ok(_) => future.set_send_request_ok(true),
            Err(e) => {
                future.set_cause(e.to_string());
                Self::request_fail(&correlation_id);
            }
        }
    }

    /// Java: `request(Message, MessageQueueSelector, Object, long)`
    ///（`DefaultMQProducerImpl-tx.java:1449-1479`）：selector 同步 request
    ///（`sendSelectImpl` 口径，复用 B2 `send_with_selector_timeout`，B2 逻辑不动）。
    pub fn request_with_selector(
        &self,
        msg: &mut Message,
        selector: &dyn MessageQueueSelector,
        arg: &str,
        timeout_ms: u64,
    ) -> Result<Message, RequestError> {
        let begin = now_ms();
        self.prepare_send_request(msg, timeout_ms);
        let correlation_id = msg
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .cloned()
            .unwrap_or_default();
        let future = Arc::new(RequestResponseFuture::new(&correlation_id, timeout_ms, None));
        RequestFutureTable::put(&correlation_id, future.clone());
        let cost = now_ms().saturating_sub(begin);
        match self.send_with_selector_timeout(msg, selector, arg, timeout_ms.saturating_sub(cost)) {
            Ok(_) => future.set_send_request_ok(true),
            Err(e) => {
                future.set_send_request_ok(false);
                future.put_response_message(None);
                future.set_cause(e.to_string());
            }
        }
        let result = Self::wait_response(&msg.topic.clone(), timeout_ms, &future, cost);
        RequestFutureTable::remove(&correlation_id);
        result
    }

    /// Java: `request(Message, MessageQueueSelector, Object, RequestCallback, long)`
    ///（`DefaultMQProducerImpl-tx.java:1481-1505`）：selector 异步 request，
    ///复用 B2 `send_async_with_selector`（线程 + `SendCallback` 桥接，B2 逻辑不动）。
    pub fn request_async_with_selector(
        &self,
        msg: &Message,
        selector: Arc<dyn MessageQueueSelector>,
        arg: &str,
        callback: Arc<dyn RequestCallback>,
        timeout_ms: u64,
    ) -> Result<(), RequestError> {
        let mut owned = msg.clone();
        let begin = now_ms();
        self.prepare_send_request(&mut owned, timeout_ms);
        let correlation_id = owned
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .cloned()
            .unwrap_or_default();
        let future =
            Arc::new(RequestResponseFuture::new(&correlation_id, timeout_ms, Some(callback)));
        RequestFutureTable::put(&correlation_id, future.clone());
        let bridge = Arc::new(RequestSendCallback {
            correlation_id: correlation_id.clone(),
            future,
        });
        let cost = now_ms().saturating_sub(begin);
        if let Err(e) = self.send_async_with_selector_timeout(
            &owned,
            selector,
            arg,
            bridge,
            timeout_ms.saturating_sub(cost),
        ) {
            Self::request_fail(&correlation_id);
            return Err(RequestError::SendFailed {
                topic: owned.topic.clone(),
                cause: Some(e.to_string()),
            });
        }
        Ok(())
    }

    /// Java: `request(Message, MessageQueue, long)`（`DefaultMQProducerImpl-tx.java:1507-1536`）：
    /// 单队列同步 request（`sendKernelImpl` 口径）。
    pub fn request_with_queue(
        &self,
        msg: &mut Message,
        mq: &MessageQueue,
        timeout_ms: u64,
    ) -> Result<Message, RequestError> {
        let begin = now_ms();
        self.prepare_send_request(msg, timeout_ms);
        let correlation_id = msg
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .cloned()
            .unwrap_or_default();
        let future = Arc::new(RequestResponseFuture::new(&correlation_id, timeout_ms, None));
        RequestFutureTable::put(&correlation_id, future.clone());
        let cost = now_ms().saturating_sub(begin);
        match self.send_kernel_impl(
            msg,
            mq,
            timeout_ms.saturating_sub(cost),
            CommunicationMode::Sync,
        ) {
            Ok(_) => future.set_send_request_ok(true),
            Err(e) => {
                future.set_send_request_ok(false);
                future.put_response_message(None);
                future.set_cause(e.to_string());
            }
        }
        let result = Self::wait_response(&msg.topic.clone(), timeout_ms, &future, cost);
        RequestFutureTable::remove(&correlation_id);
        result
    }

    /// Java: `request(Message, MessageQueue, RequestCallback, long)`
    ///（`DefaultMQProducerImpl-tx.java:1551-1573`）：单队列异步 request。
    ///偏差：发送段见 `request_async`（调用方线程直接走 `send_kernel_impl`）。
    pub fn request_async_with_queue(
        &self,
        msg: &Message,
        mq: &MessageQueue,
        callback: Arc<dyn RequestCallback>,
        timeout_ms: u64,
    ) {
        let mut owned = msg.clone();
        let begin = now_ms();
        self.prepare_send_request(&mut owned, timeout_ms);
        let correlation_id = owned
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .cloned()
            .unwrap_or_default();
        let future =
            Arc::new(RequestResponseFuture::new(&correlation_id, timeout_ms, Some(callback)));
        RequestFutureTable::put(&correlation_id, future.clone());
        let cost = now_ms().saturating_sub(begin);
        match self.send_kernel_impl(
            &mut owned,
            mq,
            timeout_ms.saturating_sub(cost),
            CommunicationMode::Async,
        ) {
            Ok(_) => future.set_send_request_ok(true),
            Err(e) => {
                future.set_cause(e.to_string());
                Self::request_fail(&correlation_id);
            }
        }
    }

    /// Java: `waitResponse(msg, timeout, future, cost)`（`DefaultMQProducerImpl-tx.java:1538-1549`）
    /// 双分支：`null + sendOk → RequestTimeoutException` / `null + !sendOk → MQClientException(cause)`。
    fn wait_response(
        topic: &str,
        timeout_ms: u64,
        future: &RequestResponseFuture,
        cost_ms: u64,
    ) -> Result<Message, RequestError> {
        match future.wait_response_message(timeout_ms.saturating_sub(cost_ms)) {
            Some(m) => Ok(m),
            None if future.is_send_request_ok() => {
                Err(RequestError::Timeout(RequestTimeoutException::new(topic, timeout_ms)))
            }
            None => Err(RequestError::SendFailed {
                topic: topic.to_string(),
                cause: future.cause(),
            }),
        }
    }

    /// Java: `requestFail(correlationId)`（`DefaultMQProducerImpl-tx.java:1575-1586`）：
    /// `remove → setSendRequestOk(false) → putResponseMessage(null) → executeRequestCallback`
    ///（回调异常 warn 吞掉，此处 `catch_unwind` 等价）。
    fn request_fail(correlation_id: &str) {
        if let Some(future) = RequestFutureTable::remove(correlation_id) {
            future.set_send_request_ok(false);
            future.put_response_message(None);
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                future.execute_request_callback()
            }));
        }
    }
}

// ---------------------------------------------------------------------------
// 单测 —— 覆盖发送重试/超时熔断/延迟容错/白名单/结构化错误
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::in_process::InProcessBroker;
    use crate::store::commit_log::MessageStoreConfig;

    /// 建测试仓：临时目录 + 小文件（沿用仓储既有单测图案）。
    fn test_producer(name: &str, queues: usize) -> (DefaultMQProducer, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_producer_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let broker = Arc::new(InProcessBroker::new(config, queues));
        (
            DefaultMQProducer::new("PG_TEST_A4", broker),
            dir,
        )
    }

    fn test_msg() -> Message {
        Message::new("tp-a4", None, None, b"hello-a4".to_vec())
    }

    fn ok_result(mq: &MessageQueue) -> SendResult {
        SendResult {
            send_status: SendStatus::SendOk,
            msg_id: "ID-A4".to_string(),
            message_queue_topic: mq.topic.clone(),
            message_queue_broker_name: mq.broker_name.clone(),
            message_queue_id: mq.queue_id,
            queue_offset: 0,
            queue_commit_log_offset: 0,
            // 测试内核：trace 门恒关（见上批量替换注记）。
            region_id: None,
            trace_on: false,
            offset_msg_id: String::new(),
        }
    }

    /// 真仓成功路径：默认 3000ms 超时内返回 SEND_OK（原 panic 路径已消除）。
    #[test]
    fn send_ok_returns_send_ok_without_panic() {
        let (p, dir) = test_producer("ok", 4);
        let mut msg = test_msg();
        let r = p.send(&mut msg).expect("正常消息应发送成功");
        assert_eq!(r.send_status, SendStatus::SendOk);
        assert!((0..4).contains(&r.message_queue_id));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// sendDefaultImpl 同步发送成功后，消息已带 UNIQ_KEY
    ///（`MessageClientIDSetter#setUniqID`，producer 侧注入；broker 侧永不合成）。
    #[test]
    fn send_stamps_uniq_key_when_absent() {
        let (p, dir) = test_producer("uniq", 4);
        let mut msg = test_msg();
        assert!(msg.get_property("UNIQ_KEY").is_none());
        p.send(&mut msg).expect("发送成功");
        let id = msg.get_property("UNIQ_KEY").cloned().unwrap();
        assert_eq!(id.len(), 32);
        // 预置的不覆盖（Java setUniqID null-only 语义）。
        let mut msg2 = test_msg();
        msg2.put_property("UNIQ_KEY", "KEEP");
        p.send(&mut msg2).expect("发送成功");
        assert_eq!(msg2.get_property("UNIQ_KEY").unwrap(), "KEEP");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 空路由 → 结构化 NoRoute（Java: NOT_FOUND_TOPIC_EXCEPTION），不 panic。
    #[test]
    fn empty_routing_returns_no_route_error() {
        let (p, dir) = test_producer("noroute", 0);
        let mut msg = test_msg();
        let err = p.send(&mut msg).expect_err("空路由必须失败");
        assert!(matches!(err, SendError::NoRoute { .. }));
        assert_eq!(
            err.response_code(),
            Some(client_error_code::NOT_FOUND_TOPIC_EXCEPTION)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 超时熔断：第一次尝试耗尽剩余超时后，第二次尝试前 `timeout < costTime` 即错；
    /// 内核只被调用 1 次，且全程无固定 sleep（远小于旧 1000ms）。
    #[test]
    fn timeout_fuses_before_next_attempt_without_sleep() {
        let (p, dir) = test_producer("timeout", 4);
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        p.set_send_kernel(Some(Arc::new(move |_m, _mq, _remain| {
            c.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(20));
            Err(SendKernelError::Remoting {
                kind: RemotingKind::Timeout,
                reason: "t".to_string(),
            })
        })));
        let t0 = now_ms();
        let mut msg = test_msg();
        let err = p.send_with_timeout(&mut msg, 10).expect_err("应超时熔断");
        let elapsed = now_ms().saturating_sub(t0);
        assert!(
            matches!(err, SendError::CallTimeout { .. }),
            "期望 CallTimeout，实际: {}",
            err
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1, "熔断后不得再尝试");
        assert!(elapsed < 1000, "不得有固定 sleep，实际 {}ms", elapsed);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// lastBrokerName 避让：b0 失败后重试换到 b1（双逻辑 broker 路由）。
    #[test]
    fn last_broker_name_avoidance_switches_broker() {
        let (p, dir) = test_producer("avoid", 2);
        p.set_routing_broker_names(vec!["b0".to_string(), "b1".to_string()]);
        let seen = Arc::new(Mutex::new(Vec::<(String, i32)>::new()));
        let s = seen.clone();
        p.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            s.lock().unwrap().push((mq.broker_name.clone(), mq.queue_id));
            if mq.broker_name == "b0" {
                Err(SendKernelError::Remoting {
                    kind: RemotingKind::Connect,
                    reason: "b0 down".to_string(),
                })
            } else {
                Ok(ok_result(mq))
            }
        })));
        let mut msg = test_msg();
        let r = p.send(&mut msg).expect("b1 应成功");
        assert_eq!(r.send_status, SendStatus::SendOk);
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].0, "b0");
        assert_eq!(seen[1].0, "b1", "重试必须避开上次 broker，实际 {:?}", seen);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 延迟容错：Remoting 失败打隔离标记后，同 broker 30s 内不可用，后续发送首选 b1。
    #[test]
    fn fault_strategy_isolates_failed_broker() {
        let (p, dir) = test_producer("fault", 2);
        p.set_send_latency_fault_enable(true);
        p.set_routing_broker_names(vec!["b0".to_string(), "b1".to_string()]);
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let s = seen.clone();
        p.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            s.lock().unwrap().push(mq.broker_name.clone());
            if mq.broker_name == "b0" {
                Err(SendKernelError::Remoting {
                    kind: RemotingKind::Connect,
                    reason: "b0 down".to_string(),
                })
            } else {
                Ok(ok_result(mq))
            }
        })));
        // 第一次：b0 失败被隔离 → 重试落到 b1 成功
        let mut msg = test_msg();
        p.send(&mut msg).expect("b1 兜底应成功");
        assert!(!p.fault_strategy.is_available("b0"), "b0 应被隔离");
        assert!(p.fault_strategy.is_available("b1"));
        // 第二次：首选即 b1（b0 仍在隔离期）
        seen.lock().unwrap().clear();
        let mut msg2 = test_msg();
        p.send(&mut msg2).expect("应成功");
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen, vec!["b1".to_string()], "隔离期内首选应为 b1，实际 {:?}", seen);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 延迟档位表：小 RT 不摘除、大 RT 摘除、隔离标记摘除；空表 pick 返回 None。
    /// 默认档位对齐 Java（MQFaultStrategy.java:31-32）。
    #[test]
    fn fault_latency_table_unit() {
        let s = MqFaultStrategy::new();
        // Java MQFaultStrategy.java:31-32 默认档位。
        assert_eq!(s.latency_max(), [50, 100, 550, 1000, 2000, 3000, 15000]);
        assert_eq!(
            s.not_available_duration(),
            [0, 0, 30_000, 60_000, 120_000, 180_000, 600_000]
        );
        assert_eq!(s.pick_one_at_least(), None);
        s.set_send_latency_fault_enable(true);
        // 10ms < latencyMax[0]=50 → duration 0 → 仍可用
        s.update_fault_item("b", 10, false);
        assert!(s.is_available("b"));
        // 6000ms ≥ latencyMax[5]=3000 → duration 180000 → 不可用
        s.update_fault_item("b", 6000, false);
        assert!(!s.is_available("b"));
        // 未知 broker 恒可用
        assert!(s.is_available("fresh"));
        // pickOneAtLeast 唯一故障即返回它
        assert_eq!(s.pick_one_at_least(), Some("b".to_string()));
        // 未启用时 update 为 no-op
        let s2 = MqFaultStrategy::new();
        s2.update_fault_item("x", 6000, false);
        assert!(s2.is_available("x"));
    }

    /// pickOneAtLeast 按可用性分层排序（Java `FaultItem.compareTo`，
    /// LatencyFaultToleranceImpl.java:109-131）：同为不可用时耗时小者优先，
    /// 而非恢复时间早者优先。
    #[test]
    fn pick_one_at_least_sorts_available_then_latency_then_start() {
        let s = MqFaultStrategy::new();
        s.set_send_latency_fault_enable(true);
        // 两个不可用故障：先插高耗时（恢复时间早），后插低耗时（恢复时间晚）。
        // 新档位下 14000/4000 均命中 duration 180000（均 ≥ latencyMax[5]=3000）。
        s.update_fault_item("high", 14_000, false);
        s.update_fault_item("low", 4_000, false);
        assert!(!s.is_available("high"));
        assert!(!s.is_available("low"));
        // 双故障 → half=1 → 取排序首位：按耗时 `low` 在前（旧“恢复时间优先”口径则为 `high`）。
        assert_eq!(s.pick_one_at_least(), Some("low".to_string()));
        // 可用故障恒排不可用之前：`ok` 的 duration 为 0（10ms < latencyMax[0]）。
        s.update_fault_item("ok", 10, false);
        assert!(s.is_available("ok"));
        // 三故障 → half=1 → 首位为唯一的可用者。
        assert_eq!(s.pick_one_at_least(), Some("ok".to_string()));
    }

    /// retryAnotherBrokerWhenNotStoreOK：非 SEND_OK 是否换 broker 重试。
    #[test]
    fn retry_another_broker_when_not_store_ok() {
        // 关闭：直接返回非 SEND_OK 结果
        let (p, dir) = test_producer("notstoreok_off", 2);
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        p.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            c.fetch_add(1, Ordering::SeqCst);
            let mut r = ok_result(mq);
            r.send_status = SendStatus::FlushDiskTimeout;
            Ok(r)
        })));
        let mut msg = test_msg();
        let r = p.send(&mut msg).expect("关闭时应直接返回");
        assert_eq!(r.send_status, SendStatus::FlushDiskTimeout);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let _ = std::fs::remove_dir_all(&dir);

        // 开启：换 broker 重试后成功
        let (mut p2, dir2) = test_producer("notstoreok_on", 2);
        p2.retry_another_broker_when_not_store_ok = true;
        let calls2 = Arc::new(AtomicUsize::new(0));
        let c2 = calls2.clone();
        p2.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            let n = c2.fetch_add(1, Ordering::SeqCst);
            let mut r = ok_result(mq);
            if n == 0 {
                r.send_status = SendStatus::FlushSlaveTimeout;
            }
            Ok(r)
        })));
        let mut msg2 = test_msg();
        let r2 = p2.send(&mut msg2).expect("开启后重试应成功");
        assert_eq!(r2.send_status, SendStatus::SendOk);
        assert_eq!(calls2.load(Ordering::SeqCst), 2);
        let _ = std::fs::remove_dir_all(&dir2);
    }

    /// RetryResponseCodes 白名单：14 重试、13 直抛。
    #[test]
    fn retry_response_codes_whitelist() {
        // 白名单内（SERVICE_NOT_AVAILABLE=14）：重试后成功
        let (p, dir) = test_producer("whitelist_hit", 2);
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        p.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            let n = c.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                Err(SendKernelError::Broker {
                    code: RESPONSE_SERVICE_NOT_AVAILABLE,
                    reason: "busy".to_string(),
                })
            } else {
                Ok(ok_result(mq))
            }
        })));
        let mut msg = test_msg();
        let r = p.send(&mut msg).expect("白名单应重试成功");
        assert_eq!(r.send_status, SendStatus::SendOk);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let _ = std::fs::remove_dir_all(&dir);

        // 白名单外（MESSAGE_ILLEGAL=13）：立即直抛，不重试
        let (p2, dir2) = test_producer("whitelist_miss", 2);
        let calls2 = Arc::new(AtomicUsize::new(0));
        let c2 = calls2.clone();
        p2.set_send_kernel(Some(Arc::new(move |_m, _mq, _remain| {
            c2.fetch_add(1, Ordering::SeqCst);
            Err(SendKernelError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason: "illegal".to_string(),
            })
        })));
        let mut msg2 = test_msg();
        let err = p2.send(&mut msg2).expect_err("非白名单应直抛");
        assert!(matches!(err, SendError::Broker { code: 13, .. }), "实际: {}", err);
        assert_eq!(calls2.load(Ordering::SeqCst), 1, "非白名单不得重试");
        let _ = std::fs::remove_dir_all(&dir2);
    }

    /// 耗尽返回结构化 Exhausted（attempts/brokers_sent/responseCode），不 panic。
    #[test]
    fn exhaustion_returns_structured_error() {
        let (mut p, dir) = test_producer("exhaust", 4);
        p.retry_times_when_send_failed = 2;
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        p.set_send_kernel(Some(Arc::new(move |_m, _mq, _remain| {
            c.fetch_add(1, Ordering::SeqCst);
            Err(SendKernelError::Broker {
                code: RESPONSE_SYSTEM_ERROR,
                reason: "UNKNOWN".to_string(),
            })
        })));
        let mut msg = test_msg();
        let err = p.send(&mut msg).expect_err("应耗尽失败");
        match &err {
            SendError::Exhausted {
                attempts,
                brokers_sent,
                response_code,
                ..
            } => {
                assert_eq!(*attempts, 3, "1 + retry(2) = 3 次");
                assert_eq!(brokers_sent.len(), 3);
                assert_eq!(*response_code, Some(RESPONSE_SYSTEM_ERROR));
            }
            other => panic!("期望 Exhausted，实际: {}", other),
        }
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(err.to_string().contains("Send [3] times"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 旧签名垫片形状：成功时返回 SendResult（失败仍 panic，仅过渡用）。
    #[test]
    fn deprecated_shim_shape() {
        let (p, dir) = test_producer("shim", 2);
        let mut msg = test_msg();
        #[allow(deprecated)]
        let r = p.send_or_panic(&mut msg);
        assert_eq!(r.send_status, SendStatus::SendOk);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ------------------------------------------------------------------
    // select 面单测 —— 对齐 `sendSelectImpl`（L1152-1184）与 B2 旧基线 8 项
    // ------------------------------------------------------------------

    /// 固定下标选择器（测试桩）：返回第 `index` 个队列；越界返回 `None`
    ///（模拟 Java 返回 null）。
    struct FixedSelector(Option<usize>);

    impl MessageQueueSelector for FixedSelector {
        fn select(&self, mqs: &[MessageQueue], _msg: &Message, _arg: &str) -> Option<MessageQueue> {
            self.0.and_then(|i| mqs.get(i).cloned())
        }
    }

    /// 抛错选择器（模拟 Java selector 抛异常，L1163-1165）。
    struct PanicSelector;

    impl MessageQueueSelector for PanicSelector {
        fn select(&self, _mqs: &[MessageQueue], _msg: &Message, _arg: &str) -> Option<MessageQueue> {
            panic!("boom");
        }
    }

    fn select_producer(name: &str, queues: usize) -> (DefaultMQProducer, std::path::PathBuf) {
        test_producer(name, queues)
    }

    fn select_msg(topic: &str) -> Message {
        Message::new(topic, None, None, b"select-body".to_vec())
    }

    /// hash 分布：外部已知向量 `java("hello") == 99162322`（非循环论证），
    /// 4 队列下落到 `99162322 % 4 == 2`，且同一 arg 多次选择稳定。
    #[test]
    fn select_by_hash_distribution() {
        assert_eq!(SelectMessageQueueByHash::java_string_hash("hello"), 99_162_322);
        let sel = SelectMessageQueueByHash;
        let mqs: Vec<MessageQueue> = (0..4)
            .map(|i| MessageQueue {
                topic: "tp-select".to_string(),
                broker_name: "b0".to_string(),
                queue_id: i,
            })
            .collect();
        let msg = select_msg("tp-select");
        let a = sel.select(&mqs, &msg, "hello").expect("应选中");
        let b = sel.select(&mqs, &msg, "hello").expect("应选中");
        assert_eq!(a.queue_id, 2, "99162322 % 4 == 2");
        assert_eq!(b.queue_id, a.queue_id, "同一 arg 应稳定");
    }

    /// select 路由到预期队列：桩选第 1 个，直发成功且落到 queue 1。
    #[test]
    fn select_routes_to_expected_queue() {
        let (p, dir) = select_producer("sel_route", 4);
        let mut msg = select_msg("tp-a4");
        let r = p
            .send_with_selector(&mut msg, &FixedSelector(Some(1)), "k")
            .expect("应发送成功");
        assert_eq!(r.send_status, SendStatus::SendOk);
        assert_eq!(r.message_queue_id, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 空路由 → NoRoute（Java L1177-1180）。
    #[test]
    fn select_empty_routing_maps_to_no_route() {
        let (p, dir) = select_producer("sel_noroute", 2);
        p.set_routing_broker_names(vec![]);
        let mut msg = select_msg("tp-a4");
        let err = p
            .send_with_selector(&mut msg, &FixedSelector(Some(0)), "k")
            .expect_err("空路由应失败");
        assert!(matches!(err, SendError::NoRoute { .. }), "实际: {}", err);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 选择器返回 None → Selector("...return null.")（Java L1171-1175）；
    /// 选择器 panic → Selector("...threw exception.")（Java L1163-1165）。
    #[test]
    fn select_null_maps_to_selector_error() {
        let (p, dir) = select_producer("sel_null", 2);
        let mut msg = select_msg("tp-a4");
        let err = p
            .send_with_selector(&mut msg, &FixedSelector(Some(99)), "k")
            .expect_err("越界应视同 null");
        match &err {
            SendError::Selector { reason } => {
                assert_eq!(reason, "select message queue return null.")
            }
            other => panic!("期望 Selector，实际: {}", other),
        }
        let mut msg2 = select_msg("tp-a4");
        let err2 = p
            .send_with_selector(&mut msg2, &PanicSelector, "k")
            .expect_err("panic 应被捕获");
        match &err2 {
            SendError::Selector { reason } => {
                assert_eq!(reason, "select message queue threw exception.")
            }
            other => panic!("期望 Selector，实际: {}", other),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 选择耗时耗尽 timeout → CallTimeout，且内核未被调用（Java L1167-1170 熔断在发送前）。
    #[test]
    fn select_timeout_fuses_before_kernel() {
        let (p, dir) = select_producer("sel_timeout", 2);
        struct SlowSelector;
        impl MessageQueueSelector for SlowSelector {
            fn select(
                &self,
                mqs: &[MessageQueue],
                _msg: &Message,
                _arg: &str,
            ) -> Option<MessageQueue> {
                std::thread::sleep(std::time::Duration::from_millis(15));
                mqs.first().cloned()
            }
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        p.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(SendResult {
                send_status: SendStatus::SendOk,
                msg_id: "ID-SEL".to_string(),
                message_queue_topic: mq.topic.clone(),
                message_queue_broker_name: mq.broker_name.clone(),
                message_queue_id: mq.queue_id,
                queue_offset: 0,
                queue_commit_log_offset: 0,
                // 测试内核：trace 门恒关（`region_id: None` 即跳过；
                // 见 `trace::SendMessageTraceHookImpl` 双门注记）。
                region_id: None,
                trace_on: false,
                offset_msg_id: String::new(),
            })
        })));
        let mut msg = select_msg("tp-a4");
        let err = p
            .send_with_selector_timeout(&mut msg, &SlowSelector, "k", 0)
            .expect_err("timeout=0 且选择耗时 15ms 应熔断");
        assert!(
            matches!(err, SendError::CallTimeout { .. }),
            "实际: {}",
            err
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0, "熔断后不得进内核");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 命名空间剥离与重挂：`set_namespace("NS1")` 后选择器看到用户态 topic，
    /// 内核收到的队列 topic 为 `NS1%tp-a4`，返回后消息 topic 还原。
    #[test]
    fn select_namespace_strip_and_rehang() {
        let (p, dir) = select_producer("sel_ns", 2);
        p.set_namespace("NS1");
        let seen_topic = Arc::new(Mutex::new(String::new()));
        let seen_mq_topic = Arc::new(Mutex::new(String::new()));
        let st = seen_topic.clone();
        let sm = seen_mq_topic.clone();
        struct TopicPeekSelector {
            seen: Arc<Mutex<String>>,
        }
        impl MessageQueueSelector for TopicPeekSelector {
            fn select(
                &self,
                mqs: &[MessageQueue],
                msg: &Message,
                _arg: &str,
            ) -> Option<MessageQueue> {
                *self.seen.lock().unwrap() = msg.topic.clone();
                mqs.first().cloned()
            }
        }
        let c = sm.clone();
        p.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            *c.lock().unwrap() = mq.topic.clone();
            Ok(SendResult {
                send_status: SendStatus::SendOk,
                msg_id: "ID-NS".to_string(),
                message_queue_topic: mq.topic.clone(),
                message_queue_broker_name: mq.broker_name.clone(),
                message_queue_id: mq.queue_id,
                queue_offset: 0,
                queue_commit_log_offset: 0,
                // 测试内核：trace 门恒关（`region_id: None` 即跳过；
                // 见 `trace::SendMessageTraceHookImpl` 双门注记）。
                region_id: None,
                trace_on: false,
                offset_msg_id: String::new(),
            })
        })));
        let mut msg = select_msg("tp-a4");
        p.send_with_selector(&mut msg, &TopicPeekSelector { seen: st }, "k")
            .expect("应发送成功");
        assert_eq!(*seen_topic.lock().unwrap(), "tp-a4", "选择器应看到用户态 topic");
        assert_eq!(
            *seen_mq_topic.lock().unwrap(),
            "NS1%tp-a4",
            "内核应收到重挂后的队列"
        );
        assert_eq!(msg.topic, "tp-a4", "返回后消息 topic 应还原");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// oneway 走选中队列：成功不返回值，内核恰调一次且队列正确。
    #[test]
    fn select_oneway_uses_selected_queue() {
        let (p, dir) = select_producer("sel_oneway", 4);
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let got_qid = Arc::new(AtomicUsize::new(usize::MAX));
        let g = got_qid.clone();
        p.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            c.fetch_add(1, Ordering::SeqCst);
            g.store(mq.queue_id as usize, Ordering::SeqCst);
            Ok(SendResult {
                send_status: SendStatus::SendOk,
                msg_id: "ID-OW".to_string(),
                message_queue_topic: mq.topic.clone(),
                message_queue_broker_name: mq.broker_name.clone(),
                message_queue_id: mq.queue_id,
                queue_offset: 0,
                queue_commit_log_offset: 0,
                // 测试内核：trace 门恒关（`region_id: None` 即跳过；
                // 见 `trace::SendMessageTraceHookImpl` 双门注记）。
                region_id: None,
                trace_on: false,
                offset_msg_id: String::new(),
            })
        })));
        let mut msg = select_msg("tp-a4");
        p.send_oneway_with_selector(&mut msg, &FixedSelector(Some(3)), "k")
            .expect("oneway 应成功");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(got_qid.load(Ordering::SeqCst), 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// async 前置超时：`timeout <= cost` 直接进 on_exception（Java L1213-1214），
    /// 不 submit 线程（`timeout=0` 时主线程 cost 必为 0，`0 <= 0` 即超时）。
    #[test]
    fn select_async_presubmit_timeout_short_circuits() {
        use std::sync::mpsc::channel;
        use std::time::Duration;
        let (p, dir) = select_producer("sel_async_pre", 2);
        struct ChanCallback {
            tx: Mutex<Option<std::sync::mpsc::Sender<String>>>,
        }
        impl super::super::mq_client_api::SendCallback for ChanCallback {
            fn on_success(&self, r: SendResult) {
                if let Some(tx) = self.tx.lock().unwrap().take() {
                    let _ = tx.send(format!("ok:{}", r.message_queue_id));
                }
            }
            fn on_exception(&self, err: String) {
                if let Some(tx) = self.tx.lock().unwrap().take() {
                    let _ = tx.send(format!("err:{}", err));
                }
            }
        }
        let (tx, rx) = channel();
        let cb = Arc::new(ChanCallback {
            tx: Mutex::new(Some(tx)),
        });
        let msg = select_msg("tp-a4");
        // PanicSelector 证明线程根本没跑（跑了会 panic，回调收到的只能是前置熔断）。
        p.send_async_with_selector_timeout(&msg, Arc::new(PanicSelector), "k", cb, 0)
            .expect("前置熔断仍返回 Ok（错误走回调）");
        let got = rx.recv_timeout(Duration::from_secs(5)).expect("回调应触发");
        assert!(got.contains("call timeout"), "实际: {}", got);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Broker 包装：oneway 面 `Broker` 折为 `"unknown exception: ..."`
    ///（Java L1241-1246 单 n）；async 面折为 `"unknownn exception: ..."`
    ///（Java L1216-1221 原文双 n）；SYNC 面直透（见 `select_routes_to_expected_queue` 反例）。
    #[test]
    fn select_broker_error_wrapped_per_mode() {
        use std::sync::mpsc::channel;
        use std::time::Duration;
        fn broker_kernel() -> SendKernel {
            Arc::new(move |_m: &mut Message, _mq: &MessageQueue, _remain: u64| {
                Err(SendKernelError::Broker {
                    code: RESPONSE_MESSAGE_ILLEGAL,
                    reason: "illegal".to_string(),
                })
            })
        }
        // oneway：同步 Err 文案带包装前缀。
        let (p, dir) = select_producer("sel_wrap_ow", 2);
        p.set_send_kernel(Some(broker_kernel()));
        let mut msg = select_msg("tp-a4");
        let err = p
            .send_oneway_with_selector(&mut msg, &FixedSelector(Some(0)), "k")
            .expect_err("应失败");
        match &err {
            SendError::Broker { code, reason } => {
                assert_eq!(*code, RESPONSE_MESSAGE_ILLEGAL);
                assert!(reason.starts_with("unknown exception: "), "实际: {}", reason);
            }
            other => panic!("期望 Broker，实际: {}", other),
        }
        // SYNC 面直透无包装。
        let mut msg2 = select_msg("tp-a4");
        let err2 = p
            .send_with_selector(&mut msg2, &FixedSelector(Some(0)), "k")
            .expect_err("应失败");
        match &err2 {
            SendError::Broker { reason, .. } => {
                assert_eq!(reason, "illegal");
            }
            other => panic!("期望直透 Broker，实际: {}", other),
        }
        // async：回调文案带双 n 包装前缀。
        struct ChanCallback {
            tx: Mutex<Option<std::sync::mpsc::Sender<String>>>,
        }
        impl super::super::mq_client_api::SendCallback for ChanCallback {
            fn on_success(&self, r: SendResult) {
                if let Some(tx) = self.tx.lock().unwrap().take() {
                    let _ = tx.send(format!("ok:{}", r.message_queue_id));
                }
            }
            fn on_exception(&self, err: String) {
                if let Some(tx) = self.tx.lock().unwrap().take() {
                    let _ = tx.send(format!("err:{}", err));
                }
            }
        }
        let (tx, rx) = channel();
        let cb = Arc::new(ChanCallback {
            tx: Mutex::new(Some(tx)),
        });
        let msg3 = select_msg("tp-a4");
        p.send_async_with_selector(&msg3, Arc::new(FixedSelector(Some(0))), "k", cb)
            .expect("线程应创建成功");
        let got = rx.recv_timeout(Duration::from_secs(5)).expect("回调应触发");
        assert!(got.contains("unknownn exception: "), "实际: {}", got);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// async 回调：成功进 on_success（mpsc 等待，最长 5s）。
    #[test]
    fn select_async_invokes_callback() {
        use std::sync::mpsc::channel;
        use std::time::Duration;
        let (p, dir) = select_producer("sel_async", 4);
        struct ChanCallback {
            tx: Mutex<Option<std::sync::mpsc::Sender<String>>>,
        }
        impl super::super::mq_client_api::SendCallback for ChanCallback {
            fn on_success(&self, r: SendResult) {
                if let Some(tx) = self.tx.lock().unwrap().take() {
                    let _ = tx.send(format!("ok:{}", r.message_queue_id));
                }
            }
            fn on_exception(&self, err: String) {
                if let Some(tx) = self.tx.lock().unwrap().take() {
                    let _ = tx.send(format!("err:{}", err));
                }
            }
        }
        let (tx, rx) = channel();
        let cb = Arc::new(ChanCallback {
            tx: Mutex::new(Some(tx)),
        });
        let msg = select_msg("tp-a4");
        p.send_async_with_selector(&msg, Arc::new(FixedSelector(Some(2))), "k", cb)
            .expect("线程应创建成功");
        let got = rx.recv_timeout(Duration::from_secs(5)).expect("回调应触发");
        assert_eq!(got, "ok:2");
        let _ = std::fs::remove_dir_all(&dir);
    }

    // 事务发送面单测 —— 对齐 `sendMessageInTransaction`（L1248-1328）/
    // `endTransaction`（L1338-1375）
    // ------------------------------------------------------------------

    /// 37 发射口 Fake（记录 broker 名 + header + remark）。
    struct FakeTxnSender {
        sent: Mutex<
            Vec<(
                String,
                EndTransactionRequestHeader,
                Option<String>,
            )>,
        >,
    }

    impl EndTransactionSender for FakeTxnSender {
        fn end_transaction_oneway(
            &self,
            broker_addr: &str,
            header: &EndTransactionRequestHeader,
            remark: Option<&str>,
        ) -> Result<(), String> {
            self.sent.lock().unwrap().push((
                broker_addr.to_string(),
                header.clone(),
                remark.map(|s| s.to_string()),
            ));
            Ok(())
        }
    }

    fn txn_producer(
        name: &str,
        queues: usize,
    ) -> (
        DefaultMQProducer,
        std::path::PathBuf,
        Arc<FakeTxnSender>,
    ) {
        let (p, dir) = test_producer(name, queues);
        let sender = Arc::new(FakeTxnSender {
            sent: Mutex::new(Vec::new()),
        });
        let dyn_sender: Arc<dyn EndTransactionSender> = sender.clone();
        p.set_end_transaction_sender(dyn_sender);
        (p, dir, sender)
    }

    /// 本地分支桩：COMMIT / ROLLBACK / UNKNOW / panic 各一。
    struct CommitExecuter;
    impl LocalTransactionExecuter for CommitExecuter {
        fn execute_local_transaction_branch(
            &self,
            _msg: &Message,
            _arg: Option<&str>,
        ) -> LocalTransactionState {
            LocalTransactionState::CommitMessage
        }
    }

    struct RollbackExecuter;
    impl LocalTransactionExecuter for RollbackExecuter {
        fn execute_local_transaction_branch(
            &self,
            _msg: &Message,
            _arg: Option<&str>,
        ) -> LocalTransactionState {
            LocalTransactionState::RollbackMessage
        }
    }

    struct UnknowExecuter;
    impl LocalTransactionExecuter for UnknowExecuter {
        fn execute_local_transaction_branch(
            &self,
            _msg: &Message,
            _arg: Option<&str>,
        ) -> LocalTransactionState {
            LocalTransactionState::Unknow
        }
    }

    struct PanicExecuter;
    impl LocalTransactionExecuter for PanicExecuter {
        fn execute_local_transaction_branch(
            &self,
            _msg: &Message,
            _arg: Option<&str>,
        ) -> LocalTransactionState {
            panic!("boom-txn");
        }
    }

    /// 新版 listener 兜底桩（记录收到的 arg；回查面恒 UNKNOW）。
    struct CommitListenerWithArg {
        seen_arg: Mutex<Option<String>>,
    }
    impl TransactionListener for CommitListenerWithArg {
        fn execute_local_transaction(
            &self,
            _msg: &Message,
            arg: Option<&str>,
        ) -> LocalTransactionState {
            *self.seen_arg.lock().unwrap() = arg.map(|s| s.to_string());
            LocalTransactionState::CommitMessage
        }
        fn check_local_transaction(
            &self,
            _msg: &crate::common::message::MessageExt,
        ) -> LocalTransactionState {
            LocalTransactionState::Unknow
        }
    }

    /// COMMIT 全链：半标记/PGROUP 预置（L1264-1265）+ delay 清除（L1256-1259）+
    /// `__transactionId__` 回写（L1277-1283）+ 37 COMMIT 头（L1338-1375）+
    /// 半消息确落 half topic。
    #[test]
    fn txn_commit_sends_commit_header() {
        let (p, dir, sender) = txn_producer("txn_commit", 4);
        let mut msg = test_msg();
        msg.set_delay_time_level(3);
        let r = p
            .send_message_in_transaction(
                &mut msg,
                Some(&CommitExecuter as &dyn LocalTransactionExecuter),
                None,
                None,
            )
            .expect("COMMIT 应成功");
        assert_eq!(r.send_status, SendStatus::SendOk);
        assert_eq!(
            r.local_transaction_state,
            LocalTransactionState::CommitMessage
        );
        assert!(r.remark.is_none());
        let uniq = msg
            .get_property("UNIQ_KEY")
            .cloned()
            .expect("UNIQ 应已注入");
        assert_eq!(r.transaction_id.as_deref(), Some(uniq.as_str()));
        assert_eq!(r.message_queue.broker_name, IN_PROCESS_BROKER_NAME);
        assert_eq!(
            msg.get_property("TRAN_MSG").map(|s| s.as_str()),
            Some("true")
        );
        assert_eq!(
            msg.get_property("PGROUP").map(|s| s.as_str()),
            Some("PG_TEST_A4")
        );
        assert_eq!(msg.get_delay_time_level(), 0, "delay 应被清除");
        assert_eq!(
            msg.get_property("__transactionId__").map(|s| s.as_str()),
            Some(uniq.as_str())
        );
        assert_eq!(
            msg.get_transaction_id().map(|s| s.as_str()),
            Some(uniq.as_str())
        );
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let (addr, header, remark) = &sent[0];
        assert_eq!(addr, IN_PROCESS_BROKER_NAME);
        assert_eq!(header.producer_group, "PG_TEST_A4");
        assert_eq!(
            header.commit_or_rollback, 8,
            "COMMIT_MESSAGE → TRANSACTION_COMMIT_TYPE"
        );
        assert!(!header.from_transaction_check);
        assert_eq!(header.tran_state_table_offset, r.queue_offset);
        assert!(header.commit_log_offset >= 0);
        assert_eq!(header.transaction_id, uniq);
        assert_eq!(header.msg_id, r.msg_id);
        assert!(remark.is_none());
        // 半消息确已落 half topic（`TRAN_MSG=true` 的发送语义，Java :759-762）。
        let half = p.broker.get_message(
            crate::store::transaction::build_half_topic(),
            0,
            0,
            10,
        );
        assert_eq!(half.msg_found_list.len(), 1);
        assert_eq!(half.msg_found_list[0].message.body, b"hello-a4".to_vec());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 存量 listener 回落：executer 传空 + `set_check_listener` 已设置 →
    /// 走存量 listener（Java :1286-1289），双空检查同样计入存量（:1251）。
    #[test]
    fn txn_stored_listener_fallback_when_executer_none() {
        let (p, dir, sender) = txn_producer("txn_stored", 4);
        let listener = Arc::new(CommitListenerWithArg {
            seen_arg: Mutex::new(None),
        });
        p.set_check_listener(listener.clone());
        let mut msg = test_msg();
        let r = p
            .send_message_in_transaction(&mut msg, None, None, Some("hello-arg"))
            .expect("存量 listener 应兜底");
        assert_eq!(
            r.local_transaction_state,
            LocalTransactionState::CommitMessage
        );
        assert_eq!(
            listener.seen_arg.lock().unwrap().as_deref(),
            Some("hello-arg")
        );
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.commit_or_rollback, 8);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// ROLLBACK：本地分支回滚 → 37 头 12（L1359-1361），remark 为空。
    #[test]
    fn txn_rollback_sends_rollback_header() {        let (p, dir, sender) = txn_producer("txn_rollback", 4);
        let mut msg = test_msg();
        let r = p
            .send_message_in_transaction(
                &mut msg,
                Some(&RollbackExecuter as &dyn LocalTransactionExecuter),
                None,
                None,
            )
            .expect("ROLLBACK 应组装返回");
        assert_eq!(
            r.local_transaction_state,
            LocalTransactionState::RollbackMessage
        );
        assert!(r.remark.is_none());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.commit_or_rollback, 12);
        assert!(!sent[0].1.from_transaction_check);
        assert!(sent[0].2.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// UNKNOW：本地分支不决断 → end 仍发射 NOT_TYPE（L1314-1318），
    /// broker 侧 pending 无动作等回查（`EndTransactionProcessor.java:99-107`）。
    #[test]
    fn txn_unknow_sends_not_type_and_waits_check() {
        let (p, dir, sender) = txn_producer("txn_unknow", 4);
        let mut msg = test_msg();
        let r = p
            .send_message_in_transaction(
                &mut msg,
                Some(&UnknowExecuter as &dyn LocalTransactionExecuter),
                None,
                None,
            )
            .expect("UNKNOW 应组装返回");
        assert_eq!(r.local_transaction_state, LocalTransactionState::Unknow);
        assert!(r.remark.is_none());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1, "UNKNOW 也必调 endTransaction");
        assert_eq!(sent[0].1.commit_or_rollback, 0, "NOT_TYPE  pending 等回查");
        assert!(!sent[0].1.from_transaction_check);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 本地分支 panic → 状态保持 UNKNOW（**不是** ROLLBACK，Java L1298-1302）；
    /// 结果 remark 恒 null（:1320-1327 从不 setRemark），
    /// `executeLocalTransactionBranch exception: ...` 只进 end 请求 remark（:1372）。
    #[test]
    fn txn_executer_panic_keeps_unknow_result_remark_none() {
        let (p, dir, sender) = txn_producer("txn_panic", 4);
        let mut msg = test_msg();
        let r = p
            .send_message_in_transaction(
                &mut msg,
                Some(&PanicExecuter as &dyn LocalTransactionExecuter),
                None,
                None,
            )
            .expect("panic 应被捕获并组装返回");
        assert_eq!(r.local_transaction_state, LocalTransactionState::Unknow);
        // Java :1320-1327 结果组装从不 setRemark：panic 时结果 remark 恒 null；
        // "executeLocalTransactionBranch exception: ..." 只进 end 请求的 remark（:1372）。
        assert!(r.remark.is_none());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.commit_or_rollback, 0);
        let req_remark = sent[0].2.as_deref().expect("end 请求应带 remark");
        assert!(
            req_remark.starts_with("executeLocalTransactionBranch exception: "),
            "实际: {}",
            req_remark
        );
        assert!(req_remark.contains("boom-txn"), "实际: {}", req_remark);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 刷盘回码 → ROLLBACK（Java L1305-1309；此处以 FLUSH_DISK_TIMEOUT 为代表，
    /// 本地分支不再执行，37 头按回执位点装配）。
    #[test]
    fn txn_flush_timeout_maps_to_rollback() {
        let (p, dir) = test_producer("txn_flush", 2);
        let sender = Arc::new(FakeTxnSender {
            sent: Mutex::new(Vec::new()),
        });
        let dyn_sender: Arc<dyn EndTransactionSender> = sender.clone();
        p.set_end_transaction_sender(dyn_sender);
        p.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            Ok(SendResult {
                send_status: SendStatus::FlushDiskTimeout,
                msg_id: "ID-FLUSH".to_string(),
                message_queue_topic: mq.topic.clone(),
                message_queue_broker_name: mq.broker_name.clone(),
                message_queue_id: mq.queue_id,
                queue_offset: 7,
                queue_commit_log_offset: 71,
                // 测试内核：trace 门恒关（见批量替换注记）。
                region_id: None,
                trace_on: false,
                offset_msg_id: String::new(),
            })
        })));
        let mut msg = test_msg();
        let r = p
            .send_message_in_transaction(
                &mut msg,
                Some(&CommitExecuter as &dyn LocalTransactionExecuter),
                None,
                None,
            )
            .expect("回码级失败仍组装返回");
        assert_eq!(
            r.local_transaction_state,
            LocalTransactionState::RollbackMessage
        );
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.commit_or_rollback, 12);
        assert_eq!(sent[0].1.tran_state_table_offset, 7);
        assert_eq!(sent[0].1.commit_log_offset, 71);
        assert_eq!(sent[0].1.msg_id, "ID-FLUSH");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 半发送失败 → 错误直返（Java L1274 前置 `sendResult == null` 守卫的等价面：
    /// 无回执即无 end、无组装）。
    #[test]
    fn txn_half_send_failure_returns_error_and_skips_end() {
        let (p, dir, sender) = txn_producer("txn_sendfail", 2);
        p.set_send_kernel(Some(Arc::new(move |_m, _mq, _remain| {
            Err(SendKernelError::Remoting {
                kind: RemotingKind::Timeout,
                reason: "t".to_string(),
            })
        })));
        let mut msg = test_msg();
        let err = p
            .send_message_in_transaction(
                &mut msg,
                Some(&CommitExecuter as &dyn LocalTransactionExecuter),
                None,
                None,
            )
            .expect_err("半发送失败应透出");
        assert!(matches!(err, SendError::Exhausted { .. }), "实际: {}", err);
        assert!(sender.sent.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// executer 与 listener 双空 → `SendError::Transaction`（Java L1251-1254
    /// `throw new MQClientException("tranExecutor is null", null)`），
    /// 且消息不被半标记污染、37 零发射。
    #[test]
    fn txn_null_executer_and_listener_errors() {
        let (p, dir, sender) = txn_producer("txn_nullex", 2);
        let mut msg = test_msg();
        let err = p
            .send_message_in_transaction(&mut msg, None, None, None)
            .expect_err("双空应抛错");
        match &err {
            SendError::Transaction { reason } => assert_eq!(reason, "tranExecutor is null"),
            other => panic!("期望 Transaction，实际: {}", other),
        }
        assert_eq!(err.response_code(), None, "Java 该抛错无回码");
        assert!(msg.get_property("TRAN_MSG").is_none());
        assert!(sender.sent.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// listener 兜底：executer 空 + 新版 listener 非空 → 走
    /// `executeLocalTransaction`（Java L1288-1289），arg 透传。
    #[test]
    fn txn_listener_fallback_used_without_executer() {
        let (p, dir, sender) = txn_producer("txn_fallback", 2);
        let listener = Arc::new(CommitListenerWithArg {
            seen_arg: Mutex::new(None),
        });
        let mut msg = test_msg();
        let r = p
            .send_message_in_transaction(
                &mut msg,
                None,
                Some(&*listener as &dyn TransactionListener),
                Some("a1"),
            )
            .expect("listener 兜底应成功");
        assert_eq!(
            r.local_transaction_state,
            LocalTransactionState::CommitMessage
        );
        assert_eq!(
            *listener.seen_arg.lock().unwrap(),
            Some("a1".to_string())
        );
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.commit_or_rollback, 8);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// selector 事务版：落到选中队列（qid 2）+ COMMIT 头（本项目扩展，
    /// 选择阶段复用 B2，本地分支/end 语义与非 selector 版一致）。
    #[test]
    fn txn_selector_variant_commits_on_selected_queue() {
        let (p, dir, sender) = txn_producer("txn_sel", 4);
        let mut msg = test_msg();
        let r = p
            .send_message_in_transaction_with_selector(
                &mut msg,
                &FixedSelector(Some(2)),
                Some(&CommitExecuter as &dyn LocalTransactionExecuter),
                None,
                Some("k"),
            )
            .expect("selector 事务版应成功");
        assert_eq!(r.send_status, SendStatus::SendOk);
        assert_eq!(r.message_queue.queue_id, 2);
        assert_eq!(
            r.local_transaction_state,
            LocalTransactionState::CommitMessage
        );
        assert!(
            r.transaction_id
                .as_ref()
                .map(|s| !s.is_empty())
                .unwrap_or(false)
        );
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, IN_PROCESS_BROKER_NAME);
        assert_eq!(sent[0].1.commit_or_rollback, 8);
        assert_eq!(sent[0].1.producer_group, "PG_TEST_A4");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---------------------------------------------------------------------------
// Request-Reply 单测 —— 对齐 `DefaultMQProducerImpl-tx.java:1394-1605`
// （future 存取/超时/prepare 三属性/isReply 切码在 mq_client_api 侧/326 唤醒在
// client_remoting 侧；此处覆盖 future 表、超时语义、prepare、三路 request）
// ---------------------------------------------------------------------------

#[cfg(test)]
mod request_reply_tests {
    use super::*;
    use crate::broker::in_process::InProcessBroker;
    use crate::store::commit_log::MessageStoreConfig;

    fn test_producer(name: &str, queues: usize) -> (DefaultMQProducer, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_req_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let broker = Arc::new(InProcessBroker::new(config, queues));
        let p = DefaultMQProducer::new("PG_REQ", broker);
        p.set_client_id("127.0.0.1@req-test");
        (p, dir)
    }

    fn req_msg() -> Message {
        Message::new("tp-req", None, None, b"request-body".to_vec())
    }

    struct ChanCallback {
        tx: Mutex<Option<std::sync::mpsc::Sender<String>>>,
    }

    impl RequestCallback for ChanCallback {
        fn on_success(&self, msg: Message) {
            if let Some(tx) = self.tx.lock().unwrap().take() {
                let _ = tx.send(format!("ok:{}", String::from_utf8_lossy(&msg.body)));
            }
        }
        fn on_exception(&self, err: String) {
            if let Some(tx) = self.tx.lock().unwrap().take() {
                let _ = tx.send(format!("err:{}", err));
            }
        }
    }

    fn chan() -> (Arc<ChanCallback>, std::sync::mpsc::Receiver<String>) {
        let (tx, rx) = std::sync::mpsc::channel();
        (
            Arc::new(ChanCallback {
                tx: Mutex::new(Some(tx)),
            }),
            rx,
        )
    }

    /// `CorrelationIdUtil#createCorrelationId` 形态：`pid#时间#自增` 三段，
    /// 相邻两次递增且互异（`CorrelationIdUtil.java`）。
    #[test]
    fn correlation_id_shape_and_uniqueness() {
        let a = CorrelationIdUtil::create_correlation_id();
        let b = CorrelationIdUtil::create_correlation_id();
        assert_ne!(a, b);
        for id in [&a, &b] {
            let parts: Vec<&str> = id.split('#').collect();
            assert_eq!(parts.len(), 3, "应为 pid#时间#自增，实际: {}", id);
            assert_eq!(parts[0], std::process::id().to_string());
            parts[1].parse::<u64>().expect("时间段应为数字");
            parts[2].parse::<u64>().expect("自增段应为数字");
        }
        let na: u64 = a.split('#').nth(2).unwrap().parse().unwrap();
        let nb: u64 = b.split('#').nth(2).unwrap().parse().unwrap();
        assert_eq!(nb, na + 1, "自增段应逐一递增");
    }

    /// `prepareSendRequest` 三属性注入（L1588-1605：CORRELATION_ID /
    /// REPLY_TO_CLIENT / TTL）。
    #[test]
    fn prepare_send_request_injects_three_properties() {
        let (p, dir) = test_producer("prep", 2);
        let mut msg = req_msg();
        p.prepare_send_request(&mut msg, 3210);
        let corr = msg
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .expect("CORRELATION_ID 应注入");
        assert_eq!(corr.split('#').count(), 3);
        assert_eq!(
            msg.get_property(message_const::PROPERTY_MESSAGE_REPLY_TO_CLIENT)
                .map(String::as_str),
            Some("127.0.0.1@req-test")
        );
        assert_eq!(
            msg.get_property(message_const::PROPERTY_MESSAGE_TTL)
                .map(String::as_str),
            Some("3210")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// future 表存取：put → get 命中 → remove 取出 → 再次 get 未命中。
    #[test]
    fn future_table_put_get_remove() {
        let id = format!("rr-table-{}-{}", std::process::id(), now_ms());
        let future = Arc::new(RequestResponseFuture::new(&id, 60_000, None));
        RequestFutureTable::put(&id, future.clone());
        assert!(RequestFutureTable::get(&id).is_some());
        let taken = RequestFutureTable::remove(&id).expect("应取出");
        assert_eq!(taken.correlation_id(), id);
        assert!(RequestFutureTable::get(&id).is_none());
        assert!(RequestFutureTable::remove(&id).is_none());
    }

    /// `waitResponseMessage` 超时语义：无响应时按超时返回 None；
    /// 先 put 后 wait 立得响应（`RequestResponseFuture.java`）。
    #[test]
    fn wait_response_message_timeout_and_hit() {
        let f = RequestResponseFuture::new("rr-wait-miss", 20, None);
        assert!(f.wait_response_message(20).is_none());
        let g = RequestResponseFuture::new("rr-wait-hit", 5000, None);
        let mut reply = req_msg();
        reply.put_property(message_const::PROPERTY_CORRELATION_ID, "rr-wait-hit");
        g.put_response_message(Some(reply));
        let got = g.wait_response_message(100).expect("应立得响应");
        assert_eq!(
            got.get_property(message_const::PROPERTY_CORRELATION_ID)
                .map(String::as_str),
            Some("rr-wait-hit")
        );
    }

    /// `isTimeout`：回拨 begin 即超时；新建未超时（`RequestResponseFuture.java`）。
    #[test]
    fn future_is_timeout() {
        let old = RequestResponseFuture::new_at("rr-old", 10, None, 0);
        assert!(old.is_timeout());
        let fresh = RequestResponseFuture::new("rr-fresh", 60_000, None);
        assert!(!fresh.is_timeout());
    }

    /// 同步 direct：无回执方时发送 OK 但等不到响应 → `RequestTimeoutException`
    ///（`waitResponse` L1540-1543 分支），且表项已清除（finally remove 口径）。
    #[test]
    fn request_sync_times_out_without_replier() {
        let (p, dir) = test_producer("req_timeout", 2);
        let mut msg = req_msg();
        let err = p.request(&mut msg, 120).expect_err("无回执应超时");
        match &err {
            RequestError::Timeout(t) => {
                assert_eq!(t.code, client_error_code::REQUEST_TIMEOUT_EXCEPTION);
                assert!(t.reason.contains("tp-req"), "实际: {}", t.reason);
                assert!(t.reason.contains("120 ms"), "实际: {}", t.reason);
            }
            other => panic!("期望 Timeout，实际: {}", other),
        }
        let corr = msg
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .unwrap()
            .clone();
        assert!(RequestFutureTable::get(&corr).is_none(), "finally 应清除表项");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 同步 direct：发送失败（空路由）→ `SendFailed(cause)`（`waitResponse`
    /// L1544-1546 分支），且表项已清除。
    #[test]
    fn request_sync_send_failed_maps_cause() {
        let (p, dir) = test_producer("req_fail", 0);
        let mut msg = req_msg();
        let err = p.request(&mut msg, 500).expect_err("空路由应失败");
        match &err {
            RequestError::SendFailed { topic, cause } => {
                assert_eq!(topic, "tp-req");
                assert!(cause.is_some(), "cause 应携带 SendError 文案");
            }
            other => panic!("期望 SendFailed，实际: {}", other),
        }
        let corr = msg
            .get_property(message_const::PROPERTY_CORRELATION_ID)
            .unwrap()
            .clone();
        assert!(RequestFutureTable::get(&corr).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 异步 direct：发送失败 → `requestFail` → 回调 `on_exception`
    ///（`request(Message, RequestCallback, long)` L1441-1445 口径），表项清除。
    #[test]
    fn request_async_send_failed_fires_callback() {
        use std::time::Duration;
        let (p, dir) = test_producer("req_async_fail", 0);
        let (cb, rx) = chan();
        p.request_async(&req_msg(), cb, 500);
        let got = rx.recv_timeout(Duration::from_secs(5)).expect("回调应触发");
        assert!(got.starts_with("err:"), "实际: {}", got);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// selector 同步 request：发送 OK + 无回执 → Timeout（L1451-1479 口径）。
    #[test]
    fn request_with_selector_sync_times_out() {
        let (p, dir) = test_producer("req_sel", 4);
        struct First;
        impl MessageQueueSelector for First {
            fn select(
                &self,
                mqs: &[MessageQueue],
                _msg: &Message,
                _arg: &str,
            ) -> Option<MessageQueue> {
                mqs.first().cloned()
            }
        }
        let mut msg = req_msg();
        let err = p
            .request_with_selector(&mut msg, &First, "k", 120)
            .expect_err("无回执应超时");
        assert!(matches!(err, RequestError::Timeout(_)), "实际: {}", err);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 单队列同步 request：发送 OK + 无回执 → Timeout（L1507-1536 口径）。
    #[test]
    fn request_with_queue_sync_times_out() {
        let (p, dir) = test_producer("req_mq", 2);
        let mq = MessageQueue {
            topic: "tp-req".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 1,
        };
        let mut msg = req_msg();
        let err = p
            .request_with_queue(&mut msg, &mq, 120)
            .expect_err("无回执应超时");
        assert!(matches!(err, RequestError::Timeout(_)), "实际: {}", err);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 单队列异步 request：发送失败（内核故障）→ 回调 `on_exception`。
    ///
    /// 注：进程内直写 store 不做 queueId 越界校验（`InProcessBroker::put_message`
    /// 直落盘），原先“queue_id=99 越界落盘失败”的编排前提不成立（发送恒成功、
    /// 无回执、无扫描线程 → 回调永不触发）；此处改经发送内核替换点
    /// （`set_send_kernel` 的设计用途）编排故障，覆盖同一失败分支。
    #[test]
    fn request_async_with_queue_failed_fires_callback() {
        use std::time::Duration;
        let (p, dir) = test_producer("req_mq_async", 2);
        p.set_send_kernel(Some(Arc::new(|_m, _mq, _remain| {
            Err(SendKernelError::Broker {
                code: RESPONSE_SYSTEM_ERROR,
                reason: "injected queue failure".to_string(),
            })
        })));
        let mq = MessageQueue {
            topic: "tp-req".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let (cb, rx) = chan();
        p.request_async_with_queue(&req_msg(), &mq, cb, 500);
        let got = rx.recv_timeout(Duration::from_secs(5)).expect("回调应触发");
        assert!(got.starts_with("err:"), "实际: {}", got);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 扫描过期：超时 future 被移除 + 回调 `on_exception`
    ///（`scanExpiredRequest`：begin+timeout+1000 <= now 口径）。
    #[test]
    fn scan_expired_request_fires_callback_and_removes() {
        use std::time::Duration;
        let id = format!("rr-scan-{}-{}", std::process::id(), now_ms());
        let (cb, rx) = chan();
        let begin = now_ms().saturating_sub(5000);
        let future = Arc::new(RequestResponseFuture::new_at(&id, 10, Some(cb), begin));
        RequestFutureTable::put(&id, future);
        RequestFutureTable::scan_expired_request();
        let got = rx.recv_timeout(Duration::from_secs(5)).expect("回调应触发");
        assert!(got.starts_with("err:"), "实际: {}", got);
        assert!(RequestFutureTable::get(&id).is_none());
        // 未过期项不受影响
        let keep_id = format!("rr-keep-{}-{}", std::process::id(), now_ms());
        let keep = Arc::new(RequestResponseFuture::new(&keep_id, 60_000, None));
        RequestFutureTable::put(&keep_id, keep);
        RequestFutureTable::scan_expired_request();
        assert!(RequestFutureTable::get(&keep_id).is_some());
        RequestFutureTable::remove(&keep_id);
    }

    /// `wake_with_reply`：命中 put 响应 + 移除 + `on_success`（326 唤醒链，
    /// `processReplyMessage` L275-291 口径）；二次唤醒返回 false。
    #[test]
    fn wake_with_reply_delivers_and_removes() {
        use std::time::Duration;
        let id = format!("rr-wake-{}-{}", std::process::id(), now_ms());
        let (cb, rx) = chan();
        let future = Arc::new(RequestResponseFuture::new(&id, 60_000, Some(cb)));
        RequestFutureTable::put(&id, future);
        let mut reply = req_msg();
        reply.put_property(message_const::PROPERTY_CORRELATION_ID, &id);
        assert!(RequestFutureTable::wake_with_reply(&id, reply));
        let got = rx.recv_timeout(Duration::from_secs(5)).expect("回调应触发");
        assert!(got.starts_with("ok:request-body"), "实际: {}", got);
        assert!(RequestFutureTable::get(&id).is_none());
        assert!(!RequestFutureTable::wake_with_reply(&id, req_msg()));
    }

    /// `start/shutdown` 引用计数：start +1、重复 start 不多计、shutdown 归零
    ///（`startScheduledTask` L238-250 / `shutdown` L280-282 口径）。
    #[test]
    fn start_shutdown_producer_num_roundtrip() {
        let (p, dir) = test_producer("req_life", 1);
        let base = RequestFutureTable::producer_num();
        p.start();
        assert_eq!(RequestFutureTable::producer_num(), base + 1);
        p.start();
        assert_eq!(RequestFutureTable::producer_num(), base + 1, "重复 start 不得多计");
        p.shutdown();
        assert_eq!(RequestFutureTable::producer_num(), base);
        p.shutdown();
        assert_eq!(RequestFutureTable::producer_num(), base, "重复 shutdown 不得倒扣");
        let _ = std::fs::remove_dir_all(&dir);
    }

    // 事务发送面单测 —— 见 `mod tests` 尾部（与发送面同模块；
    // `request_reply_tests` 仅覆盖 request-reply）。
    // ================= Wave D1 facade tests =================

    use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
    use crate::remoting::net::{ProcessorFn, RemotingServer};

    struct CapCallback {
        ok: Mutex<Vec<SendResult>>,
        err: Mutex<Vec<String>>,
    }

    impl crate::client::mq_client_api::SendCallback for CapCallback {
        fn on_success(&self, r: SendResult) {
            self.ok.lock().unwrap().push(r);
        }
        fn on_exception(&self, e: String) {
            self.err.lock().unwrap().push(e);
        }
    }

    impl CapCallback {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                ok: Mutex::new(Vec::new()),
                err: Mutex::new(Vec::new()),
            })
        }
    }

    fn wait_until(desc: &str, mut cond: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !cond() {
            if std::time::Instant::now() > deadline {
                panic!("timeout waiting: {}", desc);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// fake TCP server: per-code handlers + captured request frames.
    fn spawn_admin_fake(
        handlers: Vec<(RequestCode, ProcessorFn)>,
    ) -> (String, Arc<Mutex<Vec<RemotingCommand>>>) {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        for (code, h) in handlers {
            let cloned = Arc::clone(&captured);
            server.register_processor(
                code,
                Arc::new(move |cmd: &RemotingCommand| {
                    cloned.lock().unwrap().push(cmd.clone());
                    h(cmd)
                }),
            );
        }
        std::thread::spawn(move || {
            server.run();
        });
        (addr, captured)
    }

    fn ok_resp(cmd: &RemotingCommand) -> RemotingCommand {
        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
    }

    /// D1 validators: group/topic/message checks mirror Validators.java messages.
    #[test]
    fn d1_validators_group_topic_message() {
        assert!(check_group("PG").is_ok());
        assert!(check_group("  ").is_err());
        assert!(check_group(&"g".repeat(256)).is_err());
        assert!(check_group("bad topic!").is_err());
        assert!(check_topic("T_%|aZ-09").is_ok());
        assert!(check_topic("").is_err());
        assert!(check_topic("has space").is_err());
        assert!(check_topic(&"t".repeat(128)).is_err());
        let mut m = Message::new("tp", None, None, b"x".to_vec());
        assert!(check_message(&m, 1024 * 1024 * 4).is_ok());
        m.body.clear();
        assert!(check_message(&m, 1024 * 1024 * 4).is_err());
        m.body = vec![0u8; 5];
        assert!(check_message(&m, 4).is_err());
        let forbidden = Message::new("SCHEDULE_TOPIC_XXXX", None, None, b"x".to_vec());
        assert!(check_message(&forbidden, 1024 * 1024 * 4).is_err());
        let blank = Message::new("", None, None, b"x".to_vec());
        assert!(check_message(&blank, 1024 * 1024 * 4).is_err());
    }

    /// D1 knobs: defaults match DefaultMQProducer.java + ClientConfig.java:59.
    #[test]
    fn d1_producer_knob_defaults() {
        let (p, dir) = test_producer("d1_knob", 1);
        assert_eq!(p.retry_times_when_send_async_failed, 2);
        assert_eq!(p.compress_msg_body_over_howmuch, 4 * 1024);
        assert_eq!(p.max_message_size, 1024 * 1024 * 4);
        assert_eq!(p.default_topic_queue_nums, 4);
        assert!(!p.is_vip_channel_enabled());
        p.set_send_message_with_vip_channel(true);
        assert!(p.is_vip_channel_enabled());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 single-queue sync: routes to the given queue; topic mismatch errors.
    #[test]
    fn d1_send_to_queue_sync_and_mismatch() {
        let (p, dir) = test_producer("d1_single", 2);
        let mq = MessageQueue {
            topic: "tp-d1".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 1,
        };
        let mut m = Message::new("tp-d1", None, None, b"q1".to_vec());
        let r = p.send_to_queue(&mut m, &mq).expect("single-queue send");
        assert_eq!(r.message_queue_id, 1);
        assert_eq!(r.message_queue_topic, "tp-d1");
        let mut bad = Message::new("other", None, None, b"x".to_vec());
        let e = p.send_to_queue(&mut bad, &mq).unwrap_err();
        assert!(
            matches!(e, SendError::Broker { code: 13, .. }),
            "actual: {}",
            e
        );
        let mut empty = Message::new("tp-d1", None, None, Vec::new());
        assert!(matches!(
            p.send_to_queue(&mut empty, &mq).unwrap_err(),
            SendError::Broker { code: 13, .. }
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 single-queue oneway ok + Broker-error "unknown exception" wrap.
    #[test]
    fn d1_single_queue_oneway_wrap() {
        let (p, dir) = test_producer("d1_1way", 1);
        let mq = MessageQueue {
            topic: "tp-1w".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let mut m = Message::new("tp-1w", None, None, b"1w".to_vec());
        p.send_to_queue_oneway(&mut m, &mq).expect("oneway ok");
        p.set_send_kernel(Some(Arc::new(|_, _, _| {
            Err(SendKernelError::Broker {
                code: 1,
                reason: "boom".to_string(),
            })
        })));
        let mut m2 = Message::new("tp-1w", None, None, b"1w".to_vec());
        let e = p.send_to_queue_oneway(&mut m2, &mq).unwrap_err();
        match e {
            SendError::Broker { code, reason } => {
                assert_eq!(code, 1);
                assert!(reason.starts_with("unknown exception"), "actual: {}", reason);
            }
            other => panic!("unexpected: {}", other),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 plain oneway: ok path persists; Broker error wraps "unknown exception".
    #[test]
    fn d1_plain_oneway_ok_and_wrap() {
        let (p, dir) = test_producer("d1_ow", 1);
        let mut m = Message::new("tp-ow", None, None, b"ow".to_vec());
        p.send_oneway(&mut m).expect("oneway ok");
        p.set_send_kernel(Some(Arc::new(|_, _, _| {
            Err(SendKernelError::Broker {
                code: 16,
                reason: "denied".to_string(),
            })
        })));
        let mut m2 = Message::new("tp-ow", None, None, b"ow".to_vec());
        let e = p.send_oneway(&mut m2).unwrap_err();
        match e {
            SendError::Broker { code, reason } => {
                assert_eq!(code, 16);
                assert!(reason.starts_with("unknown exception"), "actual: {}", reason);
            }
            other => panic!("unexpected: {}", other),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 plain async: success callback + pre-submit timeout sync error.
    #[test]
    fn d1_plain_async_success_and_pretimeout() {
        let (p, dir) = test_producer("d1_async", 2);
        let cb = CapCallback::new();
        let m = Message::new("tp-asy", None, None, b"a".to_vec());
        p.send_async(&m, cb.clone()).expect("submit ok");
        wait_until("async success", || !cb.ok.lock().unwrap().is_empty());
        assert_eq!(cb.ok.lock().unwrap()[0].message_queue_topic, "tp-asy");
        let cb2 = CapCallback::new();
        let m2 = Message::new("tp-asy", None, None, b"a".to_vec());
        let e = p.send_async_with_timeout(&m2, cb2, 0).unwrap_err();
        assert!(matches!(e, SendError::CallTimeout { .. }), "actual: {}", e);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 async retry knob: Remoting-failing kernel is attempted 1+retry_async times.
    #[test]
    fn d1_plain_async_retry_counts() {
        let (mut p, dir) = test_producer("d1_aretry", 2);
        p.retry_times_when_send_async_failed = 2;
        let attempts = Arc::new(AtomicUsize::new(0));
        let cloned = Arc::clone(&attempts);
        p.set_send_kernel(Some(Arc::new(move |_, _, _| {
            cloned.fetch_add(1, Ordering::SeqCst);
            Err(SendKernelError::Remoting {
                kind: RemotingKind::Connect,
                reason: "down".to_string(),
            })
        })));
        let cb = CapCallback::new();
        let m = Message::new("tp-ar", None, None, b"a".to_vec());
        p.send_async(&m, cb.clone()).expect("submit ok");
        wait_until("async exhausted", || !cb.err.lock().unwrap().is_empty());
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        let first = cb.err.lock().unwrap()[0].clone();
        assert!(first.contains("Send [3] times"), "actual: {}", first);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 single-queue async: success + topic-mismatch on_exception.
    #[test]
    fn d1_single_queue_async_paths() {
        let (p, dir) = test_producer("d1_sasy", 1);
        let mq = MessageQueue {
            topic: "tp-sa".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let cb = CapCallback::new();
        let m = Message::new("tp-sa", None, None, b"sa".to_vec());
        p.send_to_queue_async(&m, &mq, cb.clone()).expect("submit ok");
        wait_until("single async ok", || !cb.ok.lock().unwrap().is_empty());
        let cb2 = CapCallback::new();
        let bad = Message::new("nope", None, None, b"x".to_vec());
        p.send_to_queue_async(&bad, &mq, cb2.clone()).expect("submit ok");
        wait_until("single async mismatch", || !cb2.err.lock().unwrap().is_empty());
        let first = cb2.err.lock().unwrap()[0].clone();
        assert!(first.contains("not equal"), "actual: {}", first);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 batch: sequential sends share one budget; last result returned.
    #[test]
    fn d1_batch_sync_paths() {
        let (p, dir) = test_producer("d1_batch", 1);
        let msgs = vec![
            Message::new("tp-b", None, None, b"b0".to_vec()),
            Message::new("tp-b", None, None, b"b1".to_vec()),
            Message::new("tp-b", None, None, b"b2".to_vec()),
        ];
        let r = p.send_batch(msgs).expect("batch ok");
        assert_eq!(r.queue_offset, 2);
        assert!(p.send_batch(Vec::new()).is_err());
        let mq = MessageQueue {
            topic: "tp-bq".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let r2 = p
            .send_batch_to_queue(
                vec![
                    Message::new("tp-bq", None, None, b"q0".to_vec()),
                    Message::new("tp-bq", None, None, b"q1".to_vec()),
                ],
                &mq,
            )
            .expect("queue batch ok");
        assert_eq!(r2.queue_offset, 1);
        assert_eq!(r2.message_queue_id, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 batch async: callback receives the last result; queue variant works.
    #[test]
    fn d1_batch_async_paths() {
        let (p, dir) = test_producer("d1_basy", 1);
        let cb = CapCallback::new();
        p.send_batch_async(
            vec![
                Message::new("tp-ba", None, None, b"a0".to_vec()),
                Message::new("tp-ba", None, None, b"a1".to_vec()),
            ],
            cb.clone(),
        )
        .expect("submit ok");
        wait_until("batch async ok", || !cb.ok.lock().unwrap().is_empty());
        assert_eq!(cb.ok.lock().unwrap()[0].queue_offset, 1);
        let cb2 = CapCallback::new();
        p.send_batch_async(Vec::new(), cb2.clone()).expect("submit ok");
        wait_until("batch async empty", || !cb2.err.lock().unwrap().is_empty());
        let mq = MessageQueue {
            topic: "tp-baq".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let cb3 = CapCallback::new();
        p.send_batch_to_queue_async(
            vec![Message::new("tp-baq", None, None, b"x".to_vec())],
            &mq,
            cb3.clone(),
        )
        .expect("submit ok");
        wait_until("queue batch async ok", || !cb3.ok.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 admin in-process fallbacks: publish routes, topic create validation,
    /// search/max/min against the store, and no-api errors.
    #[test]
    fn d1_admin_inprocess_fallbacks() {
        let (p, dir) = test_producer("d1_admin", 2);
        let mqs = p.fetch_publish_message_queues("tp-ad").expect("routes");
        assert_eq!(mqs.len(), 2);
        assert!(mqs.iter().all(|m| m.topic == "tp-ad"));
        p.create_topic("TBW102", "tp-new", 4).expect("create ok");
        assert!(p.create_topic("TBW102", "bad topic!", 4).is_err());
        let mut m = Message::new("tp-ad", None, None, b"0".to_vec());
        p.send(&mut m).expect("put 0");
        let mut m2 = Message::new("tp-ad", None, None, b"1".to_vec());
        p.send(&mut m2).expect("put 1");
        let probe = MessageQueue {
            topic: "tp-ad".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let max = p.max_offset(&probe).expect("max");
        let search = p.search_offset(&probe, 0).expect("search");
        assert_eq!(search, max, "no timestamp index in-process: search falls back to max");
        let min = p.min_offset(&probe).expect("min");
        assert_eq!(min, 0);
        assert!(p.earliest_msg_store_time(&probe).is_err());
        assert!(p.view_message("ABC").is_err());
        assert!(p.query_message("tp-ad", "k", 1, 0, 1).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 admin via bound api: argument mapping + error propagation.
    #[test]
    fn d1_admin_bound_api_mapping() {
        let (p, dir) = test_producer("d1_bind", 1);
        let (addr, captured) = spawn_admin_fake(vec![
            (
                RequestCode::GetTopicRouteInfo,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.body = Some(
                        br#"{"queueDatas":[{"brokerName":"b1","readQueueNums":4,"writeQueueNums":2,"perm":6,"topicSysFlag":0}],"brokerDatas":[{"cluster":"c","brokerName":"b1","brokerAddrs":{"0":"127.0.0.1:10911"}}],"filterServerTable":{}}"#.to_vec(),
                    );
                    r
                }),
            ),
            (
                RequestCode::UpdateAndCreateTopic,
                Arc::new(|cmd: &RemotingCommand| ok_resp(cmd)),
            ),
            (
                RequestCode::GetMaxOffset,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.set_ext_field("offset", "77");
                    r
                }),
            ),
            (
                RequestCode::GetMinOffset,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.set_ext_field("offset", "7");
                    r
                }),
            ),
            (
                RequestCode::SearchOffsetByTimestamp,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.set_ext_field("offset", "42");
                    r
                }),
            ),
            (
                RequestCode::GetEarliestMsgStoretime,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.set_ext_field("timestamp", "123456");
                    r
                }),
            ),
            (
                RequestCode::ViewMessageById,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.body = Some(b"junk-not-a-message".to_vec());
                    r
                }),
            ),
            (
                RequestCode::QueryMessage,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r =
                        RemotingCommand::create_response(ResponseCode::TopicNotExist, cmd.opaque);
                    r.remark = Some("no such topic".to_string());
                    r
                }),
            ),
        ]);
        let api = Arc::new(MQClientAPIImpl::new(&addr).expect("connect"));
        p.bind_client_api(api);
        let mqs = p.fetch_publish_message_queues("T").expect("fetch");
        assert_eq!(mqs.len(), 2, "writeQueueNums=2 expands to 2 queues");
        assert!(mqs.iter().all(|m| m.broker_name == "b1" && m.topic == "T"));
        p.create_topic("TBW102", "tp-ok", 4).expect("create ok");
        let probe = MessageQueue {
            topic: "T".to_string(),
            broker_name: "b1".to_string(),
            queue_id: 3,
        };
        assert_eq!(p.max_offset(&probe).expect("max"), 77);
        assert_eq!(p.min_offset(&probe).expect("min"), 7);
        assert_eq!(p.search_offset(&probe, 999).expect("search"), 42);
        assert_eq!(p.earliest_msg_store_time(&probe).expect("earliest"), 123456);
        assert!(p.view_message("ZZ").is_err());
        let frames_before = captured.lock().unwrap().len();
        let good_id = crate::common::message::MessageDecoder::create_message_id(
            &"127.0.0.1:10911".parse().unwrap(),
            9,
        );
        assert!(p.view_message(&good_id).is_err(), "junk body must not decode");
        assert_eq!(captured.lock().unwrap().len(), frames_before + 1);
        let view_req = captured.lock().unwrap()[frames_before].clone();
        assert_eq!(view_req.get_ext_field("offset"), Some("9"));
        let qe = p.query_message("T", "k", 10, 0, 1).unwrap_err();
        assert!(qe.contains("no such topic"), "actual: {}", qe);
        let got = captured.lock().unwrap();
        let create = got
            .iter()
            .find(|c| c.code == RequestCode::UpdateAndCreateTopic as i32)
            .expect("create frame");
        assert_eq!(create.get_ext_field("topic"), Some("tp-ok"));
        assert_eq!(create.get_ext_field("defaultTopic"), Some("TBW102"));
        assert_eq!(create.get_ext_field("readQueueNums"), Some("4"));
        assert_eq!(create.get_ext_field("perm"), Some("6"));
        assert_eq!(create.get_ext_field("topicFilterType"), Some("SINGLE_TAG"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D1 selectors: MachineRoom is a null stub; Random stays in range.
    #[test]
    fn d1_selectors_machine_room_and_random() {
        let (p, dir) = test_producer("d1_sel", 1);
        let routing = p.fetch_publish_message_queues("tp-s").expect("routes");
        assert!(!routing.is_empty());
        let stub = SelectMessageQueueByMachineRoom::new(HashSet::new());
        assert!(stub.get_consumer_idcs().is_empty());
        let probe_msg = Message::new("tp-s", None, None, b"x".to_vec());
        assert!(stub.select(&routing, &probe_msg, "").is_none());
        let mut m = Message::new("tp-s", None, None, b"x".to_vec());
        let e = p.send_with_selector(&mut m, &stub, "").unwrap_err();
        assert!(matches!(e, SendError::Selector { .. }), "actual: {}", e);
        let rnd = SelectMessageQueueByRandom::default();
        for _ in 0..50 {
            let picked = rnd.select(&routing, &m, "").expect("random must pick");
            assert!(routing.contains(&picked));
        }
        assert!(rnd.select(&[], &m, "").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// must_fix #1: `create_topic` 拒绝系统 topic
    ///（`DefaultMQProducerImpl.java:443-446` + `Validators.isSystemTopic` →
    /// `TopicValidator` 系统集与 `rmq_sys_` 前缀）。
    #[test]
    fn d1_create_topic_rejects_system_topic() {
        let (p, dir) = test_producer("d1_sys_topic", 1);
        for sys in [
            "TBW102",
            "SCHEDULE_TOPIC_XXXX",
            "BenchmarkTest",
            "RMQ_SYS_TRANS_HALF_TOPIC",
            "RMQ_SYS_TRACE_TOPIC",
            "RMQ_SYS_TRANS_OP_HALF_TOPIC",
            "TRANS_CHECK_MAX_TIME_TOPIC",
            "SELF_TEST_TOPIC",
            "OFFSET_MOVED_EVENT",
            "rmq_sys_custom",
        ] {
            let e = p
                .create_topic("TBW102", sys, 4)
                .expect_err("system topic must fail");
            assert!(
                e.contains("conflict with system topic"),
                "actual: {}",
                e
            );
            let e2 = p
                .create_topic_with_sys_flag("TBW102", sys, 4, 0)
                .expect_err("sysflag variant must fail");
            assert!(
                e2.contains("conflict with system topic"),
                "actual: {}",
                e2
            );
        }
        p.create_topic("TBW102", "tp-user-d1", 4)
            .expect("normal topic ok");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// must_fix #2: `fetch_publish_message_queues` 路由过滤 + 命名空间剥离
    ///（`MQClientInstance.java:160-204` + `MQAdminImpl.java:138-162`）。
    #[test]
    fn d1_fetch_publish_filters_and_strips() {
        fn bound_with_route(
            name: &str,
            route_json: &'static str,
            namespace: &str,
        ) -> (DefaultMQProducer, std::path::PathBuf) {
            let (p, dir) = test_producer(name, 1);
            let body = route_json.as_bytes().to_vec();
            let (addr, _cap) = spawn_admin_fake(vec![(
                RequestCode::GetTopicRouteInfo,
                Arc::new(move |cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.body = Some(body.clone());
                    r
                }),
            )]);
            let api = Arc::new(MQClientAPIImpl::new(&addr).expect("connect"));
            p.bind_client_api(api);
            p.set_namespace(namespace);
            (p, dir)
        }
        // 只读 perm（4，无写位）→ 空 → Err。
        let (pr, dr) = bound_with_route(
            "d1_pub_readonly",
            r#"{"queueDatas":[{"brokerName":"b1","readQueueNums":4,"writeQueueNums":2,"perm":4,"topicSysFlag":0}],"brokerDatas":[{"cluster":"c","brokerName":"b1","brokerAddrs":{"0":"127.0.0.1:10911"}}],"filterServerTable":{}}"#,
            "",
        );
        assert!(pr.fetch_publish_message_queues("T").is_err());
        let _ = std::fs::remove_dir_all(&dr);
        // 无 master（brokerAddrs 缺 0）→ 空 → Err。
        let (pm, dm) = bound_with_route(
            "d1_pub_nomaster",
            r#"{"queueDatas":[{"brokerName":"b1","readQueueNums":4,"writeQueueNums":2,"perm":6,"topicSysFlag":0}],"brokerDatas":[{"cluster":"c","brokerName":"b1","brokerAddrs":{"1":"127.0.0.1:10911"}}],"filterServerTable":{}}"#,
            "",
        );
        assert!(pm.fetch_publish_message_queues("T").is_err());
        let _ = std::fs::remove_dir_all(&dm);
        // orderTopicConf 分支：不看 QueueData，按 `broker:nums;` 展开。
        let (po, do_) = bound_with_route(
            "d1_pub_order",
            r#"{"queueDatas":[],"brokerDatas":[],"filterServerTable":{},"orderTopicConf":"b1:2;b0:1"}"#,
            "",
        );
        let mqs = po.fetch_publish_message_queues("T").expect("order route");
        assert_eq!(mqs.len(), 3);
        assert_eq!(mqs[0].broker_name, "b1");
        assert_eq!(mqs[0].queue_id, 0);
        assert_eq!(mqs[1].queue_id, 1);
        assert_eq!(mqs[2].broker_name, "b0");
        assert!(mqs.iter().all(|m| m.topic == "T"));
        let _ = std::fs::remove_dir_all(&do_);
        // 命名空间剥离：`NS%T` → `T`（parsePublishMessageQueues 口径）。
        let (pn, dn) = bound_with_route(
            "d1_pub_ns",
            r#"{"queueDatas":[{"brokerName":"b1","readQueueNums":4,"writeQueueNums":1,"perm":6,"topicSysFlag":0}],"brokerDatas":[{"cluster":"c","brokerName":"b1","brokerAddrs":{"0":"127.0.0.1:10911"}}],"filterServerTable":{}}"#,
            "NS",
        );
        let mqs = pn.fetch_publish_message_queues("NS%T").expect("ns route");
        assert_eq!(mqs.len(), 1);
        assert_eq!(mqs[0].topic, "T");
        let _ = std::fs::remove_dir_all(&dn);
    }

    /// must_fix #3: selector 发送面在路由前跑 `checkMessage`
    ///（`DefaultMQProducerImpl.java:1145-1150`，SYNC 入口 :574 同理）。
    #[test]
    fn d1_selector_validates_message_before_routing() {
        struct FirstQueue;
        impl MessageQueueSelector for FirstQueue {
            fn select(
                &self,
                mqs: &[MessageQueue],
                _msg: &Message,
                _arg: &str,
            ) -> Option<MessageQueue> {
                mqs.first().cloned()
            }
        }
        // 空路由 + 空 body：无校验会是 NoRoute，有校验必须是 MESSAGE_ILLEGAL。
        let (p, dir) = test_producer("sel_check", 0);
        let mut empty = Message::new("tp-a4", None, None, Vec::new());
        let err = p
            .send_with_selector_timeout(&mut empty, &FirstQueue, "k", 3000)
            .expect_err("empty body must fail");
        assert_eq!(err.response_code(), Some(RESPONSE_MESSAGE_ILLEGAL));
        assert!(
            err.to_string().contains("body length is zero"),
            "actual: {}",
            err
        );
        let _ = std::fs::remove_dir_all(&dir);
        // 超大 body：路由存在也必须先拦（MESSAGE_ILLEGAL），且内核未被调用。
        let (mut p2, dir2) = test_producer("sel_check2", 2);
        p2.max_message_size = 4;
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        p2.set_send_kernel(Some(Arc::new(move |_m, mq, _remain| {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(SendResult {
                send_status: SendStatus::SendOk,
                msg_id: "ID-SEL".to_string(),
                message_queue_topic: mq.topic.clone(),
                message_queue_broker_name: mq.broker_name.clone(),
                message_queue_id: mq.queue_id,
                queue_offset: 0,
                queue_commit_log_offset: 0,
                // 测试内核：trace 门恒关（`region_id: None` 即跳过；
                // 见 `trace::SendMessageTraceHookImpl` 双门注记）。
                region_id: None,
                trace_on: false,
                offset_msg_id: String::new(),
            })
        })));
        let mut big = Message::new("tp-a4", None, None, vec![0u8; 8]);
        let err2 = p2
            .send_with_selector(&mut big, &FirstQueue, "k")
            .expect_err("oversize must fail");
        assert_eq!(err2.response_code(), Some(RESPONSE_MESSAGE_ILLEGAL));
        assert!(
            err2.to_string().contains("over max value"),
            "actual: {}",
            err2
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0, "checked before kernel");
        let _ = std::fs::remove_dir_all(&dir2);
    }

    /// must_fix #4: `wrapNamespace` 系统/已带/RETRY-DLQ 守卫
    ///（`NamespaceUtil.java:84-104`）与双参 `withoutNamespace`（:76-89）。
    #[test]
    fn d1_wrap_namespace_system_and_retry_guards() {
        // 系统资源原样返回（:89 isSystemResource 早退）。
        assert_eq!(with_namespace("SCHEDULE_TOPIC_XXXX", "NS"), "SCHEDULE_TOPIC_XXXX");
        assert_eq!(with_namespace("TBW102", "NS"), "TBW102");
        assert_eq!(with_namespace("rmq_sys_custom", "NS"), "rmq_sys_custom");
        // RETRY/DLQ 前缀重挂（:93-104），不是 `NS%%RETRY%`。
        assert_eq!(with_namespace("%RETRY%g", "NS"), "%RETRY%NS%g");
        assert_eq!(with_namespace("%DLQ%g", "NS"), "%DLQ%NS%g");
        // 普通 topic 加前缀；已带不重复；空入参原样。
        assert_eq!(with_namespace("T", "NS"), "NS%T");
        assert_eq!(with_namespace("NS%T", "NS"), "NS%T");
        assert_eq!(with_namespace("T", ""), "T");
        assert_eq!(with_namespace("", "NS"), "");
        // 双参剥离：命名空间匹配才剥，不匹配原样。
        assert_eq!(without_namespace("NS%T", "NS"), "T");
        assert_eq!(without_namespace("%RETRY%NS%G", "NS"), "%RETRY%G");
        assert_eq!(without_namespace("%DLQ%NS%G", "NS"), "%DLQ%G");
        assert_eq!(without_namespace("OTHER%T", "NS"), "OTHER%T");
        assert_eq!(without_namespace("T", "NS"), "T");
        assert_eq!(without_namespace("SCHEDULE_TOPIC_XXXX", "NS"), "SCHEDULE_TOPIC_XXXX");
        // 单参剥离（:43-66）。
        assert_eq!(without_namespace_single("NS%T"), "T");
        assert_eq!(without_namespace_single("%RETRY%NS%G"), "%RETRY%G");
        assert_eq!(without_namespace_single("T"), "T");
    }

}