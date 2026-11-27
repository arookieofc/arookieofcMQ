//! producer 包 —— 1:1 对齐 `org.apache.rocketmq.client.producer`
//!
//! - `DefaultMQProducer` ↔ Java 同名类（API: start / send / shutdown，对应
//!   `DefaultMQProducerImpl#sendDefaultImpl/sendKernelImpl`，见同目录 Java 参考
//!   `DefaultMQProducerImpl-tx.java:567-703/722-860`）
//! - `SendResult` / `SendStatus` ↔ `org.apache.rocketmq.client.producer.SendResult`
//! - `MqFaultStrategy` ↔ `org.apache.rocketmq.client.latency.MQFaultStrategy`
//! - `SendError` ↔ `MQClientException / RemotingTooMuchRequestException`（结构化错误，耗尽不再 panic）
//!
//! 进程内形态说明：Java 版经 NettyRemotingClient 按 broker 地址发送；此处直连进程内
//! Broker 桥（`InProcessBroker`），多 broker 路由/地址查找以逻辑 broker 名建模。

use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{SystemTime, UNIX_EPOCH};

use super::rebalance::MessageQueue;
use crate::common::message::Message;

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
    pub message_queue_id: i32,
    /// 队列内逻辑偏移
    pub queue_offset: i64,
    /// CommitLog 全局物理偏移
    pub queue_commit_log_offset: i64,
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
//
// 延迟容错路由：按单次发送耗时（或隔离标记）把故障 broker 摘除一段时间，
// 选队列时优先可用且非上次的 broker（`selectOneMessageQueue`），实在没有可用时
// 退化为“最不坏”的 broker（`pickOneAtLeast`）。
//
// 偏差：
// - `LatencyFaultToleranceImpl` 未单列类型，直接并入本策略的 `fault_table`
//  （`HashMap` + `Mutex`，Java 为 `ConcurrentHashMap`）；
// - `pickOneAtLeast` 省略 `Collections.shuffle`（`HashMap` 遍历顺序本就非确定），
//   直接按 `(恢复时间, 耗时)` 排序后取前半段轮询。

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
    /// Java: `latencyMax = {50,100,550,1800,3000,5000,15000}`
    latency_max: Mutex<[u64; 7]>,
    /// Java: `notAvailableDuration = {0,0,2000,5000,6000,30000,60000}`
    not_available_duration: Mutex<[u64; 7]>,
    /// Java: `LatencyFaultToleranceImpl.faultItemTable`
    fault_table: Mutex<HashMap<String, FaultItem>>,
    /// Java: `LatencyFaultToleranceImpl.whichItemWorst`
    which_item_worst: AtomicUsize,
}

impl MqFaultStrategy {
    /// Java: `new MQFaultStrategy()` 默认值。
    pub fn new() -> Self {
        Self {
            enabled: Mutex::new(false),
            latency_max: Mutex::new([50, 100, 550, 1800, 3000, 5000, 15000]),
            not_available_duration: Mutex::new([0, 0, 2000, 5000, 6000, 30000, 60000]),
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

    /// Java: `LatencyFaultToleranceImpl#pickOneAtLeast()` —— 故障表非空时挑“最不坏”的 broker。
    /// 偏差：省略 shuffle（见本节文档）。
    pub fn pick_one_at_least(&self) -> Option<String> {
        let table = self.fault_table.lock().unwrap();
        if table.is_empty() {
            return None;
        }
        let mut items: Vec<&FaultItem> = table.values().collect();
        // Java: FaultItem 按 (startTimestamp, currentLatency) 升序
        items.sort_by(|a, b| {
            a.start_timestamp_ms
                .cmp(&b.start_timestamp_ms)
                .then(a.current_latency_ms.cmp(&b.current_latency_ms))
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
            send_msg_timeout_ms: 3000,
            retry_another_broker_when_not_store_ok: false,
            retry_response_codes: default_retry_response_codes(),
            fault_strategy: MqFaultStrategy::new(),
            round_robin: AtomicUsize::new(0),
            routing_broker_names: Mutex::new(vec![IN_PROCESS_BROKER_NAME.to_string()]),
            send_kernel_override: Mutex::new(None),
            broker,
        }
    }

    /// Java: start() —— 真实版会向 Broker 上报 producerGroup 心跳。
    /// 进程内直连形态下为 no-op，保留 API 形状。
    pub fn start(&self) {}

    /// Java: shutdown()
    pub fn shutdown(&self) {}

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
        let times_total = 1u32.saturating_add(self.retry_times_when_send_failed);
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
            match self.send_kernel_impl(msg, &mq, remain) {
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
    ///   无压缩/钩子/命名空间逻辑（remoting 落地后补齐），超时仅做前置熔断（无网络等待可掐）。
    fn send_kernel_impl(
        &self,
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
        if let Some(kernel) = self.send_kernel_override.lock().unwrap().clone() {
            return kernel(msg, mq, timeout_remain_ms.saturating_sub(cost));
        }
        match self.broker.put_message(msg, mq.queue_id) {
            Ok(result) => Ok(result),
            Err(reason) => Err(SendKernelError::Broker {
                code: broker_reason_code(&reason),
                reason,
            }),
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
            message_queue_id: mq.queue_id,
            queue_offset: 0,
            queue_commit_log_offset: 0,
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
    #[test]
    fn fault_latency_table_unit() {
        let s = MqFaultStrategy::new();
        assert_eq!(s.pick_one_at_least(), None);
        s.set_send_latency_fault_enable(true);
        // 10ms < latencyMax[0]=50 → duration 0 → 仍可用
        s.update_fault_item("b", 10, false);
        assert!(s.is_available("b"));
        // 6000ms ≥ latencyMax[5]=5000 → duration 30000 → 不可用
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
}
