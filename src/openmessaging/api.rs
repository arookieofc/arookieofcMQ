//! Java: `io.openmessaging` 外部 API（`openmessaging-api`；本仓 `openmessaging/pom.xml`
//! 声明该依赖，tag `rocketmq-all-4.9.2`）的 in-tree 最小投影。
//!
//! 覆盖本移植实际触达的形状：`KeyValue`（`getString/getInt/getLong/getDouble/
//! containsKey/keySet/put` 多重载）、`Message.BuiltinKeys` 九键、`OMSBuiltinKeys`
//! 七键、`BytesMessage/Message`（`sysHeaders/userHeaders/getBody/setBody/put系`）、
//! `OMS`（`newKeyValue/getMessagingAccessPoint`）、`SendResult`（`messageId`）、
//! `Future/Promise/FutureListener`、`ServiceLifecycle/MessageFactory`、
//! producer/consumer 接口（`attributes/startup/shutdown/send/sendAsync/sendOneway/
//! attachQueue/detachQueue/receive/ack/resume/suspend/isSuspended/create系`）、
//! `MessageListener(+Context)`、拦截器与事务/流式/资源管理桩。
//!
//! OUR DEVIATIONS：键字符串取归一化等价值（包注记 §1；如
//! `ACCESS_POINTS="access.points"` 经切分→`AccessPoints`，与上游键经同一
//! 归一化到达同一 setter）；`null` 工厂返回（流式消费者、事务发送、批量发送器）
//! → `Option::None`；`Producer.send(Message)` 的 `BytesMessage` 类型检查
//! （`checkMessageType`）由 Rust 类型系统静态承担；重载（`put`/`get`/`send` 各形）
//! → 同名 + `_with_*` 后缀方法（语义一一对应）。

use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use super::domain::{BytesMessageImpl, SendResultImpl};
use super::promise::DefaultPromise;

// ---------------------------------------------------------------------------
// KeyValue
// ---------------------------------------------------------------------------

/// Java: `KeyValue` 值槽（`put(String,int/long/double/String)` 四形 + 布尔扩展）。
#[derive(Debug, Clone, PartialEq)]
pub enum KvValue {
    /// 字符串值。
    Str(String),
    /// 整型值。
    I32(i32),
    /// 长整型值。
    I64(i64),
    /// 双精度值。
    F64(f64),
    /// 布尔值（扩展；Java 以字符串透传）。
    Bool(bool),
}

impl KvValue {
    /// 渲染为字符串（`getString` 口径；浮点按 `to_string`）。
    pub fn render(&self) -> String {
        match self {
            KvValue::Str(s) => s.clone(),
            KvValue::I32(v) => v.to_string(),
            KvValue::I64(v) => v.to_string(),
            KvValue::F64(v) => v.to_string(),
            KvValue::Bool(v) => v.to_string(),
        }
    }
}

impl From<&str> for KvValue {
    fn from(v: &str) -> Self {
        KvValue::Str(v.to_string())
    }
}

impl From<String> for KvValue {
    fn from(v: String) -> Self {
        KvValue::Str(v)
    }
}

impl From<i32> for KvValue {
    fn from(v: i32) -> Self {
        KvValue::I32(v)
    }
}

impl From<i64> for KvValue {
    fn from(v: i64) -> Self {
        KvValue::I64(v)
    }
}

impl From<f64> for KvValue {
    fn from(v: f64) -> Self {
        KvValue::F64(v)
    }
}

impl From<bool> for KvValue {
    fn from(v: bool) -> Self {
        KvValue::Bool(v)
    }
}

/// Java: `io.openmessaging.KeyValue`（`DefaultKeyValue` 实现面）。
#[derive(Debug, Clone, Default)]
pub struct KeyValue {
    map: BTreeMap<String, KvValue>,
}

impl KeyValue {
    /// 新空表（`OMS.newKeyValue()`）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `put(String, int/long/double/String)`（返回 `this` 链式 → 此处 `&mut Self`）。
    pub fn put(&mut self, key: &str, value: impl Into<KvValue>) -> &mut Self {
        self.map.insert(key.to_string(), value.into());
        self
    }

    /// Java: `containsKey(String)`。
    pub fn contains_key(&self, key: &str) -> bool {
        self.map.contains_key(key)
    }

    /// Java: `keySet()`。
    pub fn key_set(&self) -> Vec<String> {
        self.map.keys().cloned().collect()
    }

    /// Java: `getString(String)`（缺失 → `None`；Java 为 `null`）。
    pub fn get_string(&self, key: &str) -> Option<String> {
        self.map.get(key).map(|v| v.render())
    }

    /// Java: `getString(String, String defaultValue)` 形（`OMSUtil` 用）。
    pub fn get_string_or(&self, key: &str, default: &str) -> String {
        self.get_string(key).unwrap_or_else(|| default.to_string())
    }

    /// Java: `getInt(String)`（缺失/非法 → `None`）。
    pub fn get_int(&self, key: &str) -> Option<i32> {
        match self.map.get(key)? {
            KvValue::I32(v) => Some(*v),
            KvValue::I64(v) => i32::try_from(*v).ok(),
            KvValue::F64(v) => Some(*v as i32),
            KvValue::Bool(v) => Some(i32::from(*v)),
            KvValue::Str(s) => s.parse::<i32>().ok(),
        }
    }

    /// Java: `getInt(String, int defaultValue)` 形。
    pub fn get_int_or(&self, key: &str, default: i32) -> i32 {
        self.get_int(key).unwrap_or(default)
    }

    /// Java: `getLong(String)`（`OMSUtil` 用双参形）。
    pub fn get_long(&self, key: &str) -> Option<i64> {
        match self.map.get(key)? {
            KvValue::I64(v) => Some(*v),
            KvValue::I32(v) => Some(*v as i64),
            KvValue::F64(v) => Some(*v as i64),
            KvValue::Bool(v) => Some(i64::from(*v)),
            KvValue::Str(s) => s.parse::<i64>().ok(),
        }
    }

    /// Java: `getLong(String, long defaultValue)` 形。
    pub fn get_long_or(&self, key: &str, default: i64) -> i64 {
        self.get_long(key).unwrap_or(default)
    }

    /// Java: `getDouble(String)`（`BeanUtils` 扩展用）。
    pub fn get_double(&self, key: &str) -> Option<f64> {
        match self.map.get(key)? {
            KvValue::F64(v) => Some(*v),
            KvValue::I32(v) => Some(*v as f64),
            KvValue::I64(v) => Some(*v as f64),
            KvValue::Bool(v) => Some(if *v { 1.0 } else { 0.0 }),
            KvValue::Str(s) => s.parse::<f64>().ok(),
        }
    }
}

// ---------------------------------------------------------------------------
// 键常量
// ---------------------------------------------------------------------------

/// Java: `io.openmessaging.OMSBuiltinKeys`（取值取归一化等价形——见文件注记）。
pub struct OMSBuiltinKeys;

impl OMSBuiltinKeys {
    /// 驱动实现。
    pub const DRIVER_IMPL: &'static str = "driver.impl";
    /// 接入点。
    pub const ACCESS_POINTS: &'static str = "access.points";
    /// 命名空间。
    pub const NAMESPACE: &'static str = "namespace";
    /// 生产者 ID。
    pub const PRODUCER_ID: &'static str = "producer.id";
    /// 消费者 ID。
    pub const CONSUMER_ID: &'static str = "consumer.id";
    /// 操作超时。
    pub const OPERATION_TIMEOUT: &'static str = "operation.timeout";
    /// 地域。
    pub const REGION: &'static str = "region";
}

/// Java: `io.openmessaging.Message.BuiltinKeys`（九键全集；取值取字段名本身，
/// `isOMSHeader` 反射比对在同一树内自洽——见 `oms_util.rs` 注记）。
pub struct BuiltinKeys;

impl BuiltinKeys {
    /// 目标队列/主题。
    pub const DESTINATION: &'static str = "DESTINATION";
    /// 消息 ID。
    pub const MESSAGE_ID: &'static str = "MESSAGE_ID";
    /// 定时开始投递时间戳。
    pub const START_TIME: &'static str = "START_TIME";
    /// 操作超时毫秒。
    pub const TIMEOUT: &'static str = "TIMEOUT";
    /// 检索键（`KEYS`）。
    pub const SEARCH_KEYS: &'static str = "SEARCH_KEYS";
    /// 生产者主机。
    pub const BORN_HOST: &'static str = "BORN_HOST";
    /// 生产时间戳。
    pub const BORN_TIMESTAMP: &'static str = "BORN_TIMESTAMP";
    /// 存储主机。
    pub const STORE_HOST: &'static str = "STORE_HOST";
    /// 存储时间戳。
    pub const STORE_TIMESTAMP: &'static str = "STORE_TIMESTAMP";
}

// ---------------------------------------------------------------------------
// 异常
// ---------------------------------------------------------------------------

/// Java: `io.openmessaging.exception.OMSRuntimeException` 族（`code + message` 对；
/// 子类 `OMSTimeOutException/OMSMessageFormatException/OMSNotSupportedException`
/// → `kind` 区分，`Display` 透出 message，`getMessage` 断言同形）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OmsError {
    /// 通用运行时异常。
    Runtime {
        /// 错误码（Java 恒 `"-1"`）。
        code: String,
        /// 错误消息。
        message: String,
    },
    /// 超时异常（`OMSTimeOutException`）。
    Timeout {
        /// 错误码。
        code: String,
        /// 错误消息。
        message: String,
    },
    /// 消息格式异常（`OMSMessageFormatException`）。
    MessageFormat {
        /// 错误码。
        code: String,
        /// 错误消息。
        message: String,
    },
    /// 不支持异常（`OMSNotSupportedException`）。
    NotSupported {
        /// 错误码。
        code: String,
        /// 错误消息。
        message: String,
    },
}

impl OmsError {
    /// 通用构造（`new("-1", msg)`）。
    pub fn runtime(message: impl Into<String>) -> Self {
        Self::Runtime {
            code: "-1".to_string(),
            message: message.into(),
        }
    }

    /// 超时构造。
    pub fn timeout(message: impl Into<String>) -> Self {
        Self::Timeout {
            code: "-1".to_string(),
            message: message.into(),
        }
    }

    /// 消息格式构造。
    pub fn message_format(message: impl Into<String>) -> Self {
        Self::MessageFormat {
            code: "-1".to_string(),
            message: message.into(),
        }
    }

    /// 不支持构造。
    pub fn not_supported(message: impl Into<String>) -> Self {
        Self::NotSupported {
            code: "-1".to_string(),
            message: message.into(),
        }
    }

    /// Java: `getMessage()`。
    pub fn message(&self) -> &str {
        match self {
            Self::Runtime { message, .. }
            | Self::Timeout { message, .. }
            | Self::MessageFormat { message, .. }
            | Self::NotSupported { message, .. } => message,
        }
    }

    /// Java: 构造码（恒 `"-1"`）。
    pub fn code(&self) -> &str {
        match self {
            Self::Runtime { code, .. }
            | Self::Timeout { code, .. }
            | Self::MessageFormat { code, .. }
            | Self::NotSupported { code, .. } => code,
        }
    }
}

impl std::fmt::Display for OmsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for OmsError {}

// ---------------------------------------------------------------------------
// 监听器 / 生命周期 / 工厂
// ---------------------------------------------------------------------------

/// Java: `io.openmessaging.ServiceLifecycle`（`startup/shutdown`）。
pub trait ServiceLifecycle {
    /// 启动。
    fn startup(&mut self) -> Result<(), OmsError>;
    /// 停止。
    fn shutdown(&mut self);
}

/// Java: `io.openmessaging.MessageFactory`（`createBytesMessage(queue, body)`）。
pub trait MessageFactory {
    /// 建字节消息并置 `DESTINATION`。
    fn create_bytes_message(&self, queue: &str, body: Vec<u8>) -> BytesMessageImpl;
}

/// Java: `io.openmessaging.FutureListener`（`operationComplete(Future)`）。
pub trait FutureListener<V: Clone + Send>: Send + Sync {
    /// 完成回调。
    fn operation_complete(&self, future: &DefaultPromise<V>);
}

/// Java: `io.openmessaging.consumer.MessageListener`（`onReceived(Message, Context)`）。
pub trait MessageListener: Send + Sync {
    /// 收到消息。
    fn on_received(&self, message: BytesMessageImpl, context: &mut ListenerContext);
}

/// Java: `MessageListener.Context`（`attributes()` + `ack()`）。
///
/// `ack()` 的跨线程语义（`PushConsumerImpl.java:184-206`）：监听器可在另一线程
/// `ack`，`consumeMessage` 经 `CountDownLatch.await(max(0, timeout-costs))`
/// （`:199-204`）等待；此处以 [`ListenerAckHandle`]（`Condvar` 定时等待）同形。
#[derive(Debug, Clone)]
pub struct ListenerContext {
    /// 上下文属性（含 `MESSAGE_CONSUME_STATUS`）。
    pub properties: KeyValue,
    /// 是否已确认。
    pub acked: bool,
    /// 跨线程确认句柄（`CountDownLatch` 同形，可克隆后在它线程 `ack`）。
    ack_handle: ListenerAckHandle,
}

/// Java `CountDownLatch(1)`（`PushConsumerImpl.java:180`）的进程内同形：
/// `ack()` 置位 + 唤醒等待者；`wait_for_ack` 定时等待（`await` 同形），
/// 中断/超时按 Java `:202-204`（`catch InterruptedException` 忽略）直接返回。
#[derive(Debug, Clone)]
pub struct ListenerAckHandle {
    inner: Arc<(Mutex<bool>, Condvar)>,
}

impl ListenerAckHandle {
    /// 新闭锁（未确认态）。
    pub fn new() -> Self {
        Self {
            inner: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    /// Java `CountDownLatch.countDown()`（`PushConsumerImpl.java:192`）。
    pub fn ack(&self) {
        let (flag, cond) = &*self.inner;
        *flag.lock().unwrap_or_else(|e| e.into_inner()) = true;
        cond.notify_all();
    }

    /// Java `sync.await(max(0, timeout-costs), MILLISECONDS)`（`:202`）：
    /// 等待确认至多 `budget_ms` 毫秒；返回是否已确认（超时/中断按 `:202-204`
    /// 忽略，调用方随后按现状读 `MESSAGE_CONSUME_STATUS`）。
    pub fn wait_for_ack(&self, budget_ms: u64) -> bool {
        let (flag, cond) = &*self.inner;
        let mut acked = flag.lock().unwrap_or_else(|e| e.into_inner());
        if *acked {
            return true;
        }
        if budget_ms == 0 {
            return false;
        }
        let deadline = std::time::Instant::now() + Duration::from_millis(budget_ms);
        while !*acked {
            let now = std::time::Instant::now();
            if now >= deadline {
                break;
            }
            let (guard, result) = cond
                .wait_timeout(acked, deadline - now)
                .unwrap_or_else(|e| e.into_inner());
            acked = guard;
            if result.timed_out() {
                break;
            }
        }
        *acked
    }
}

impl Default for ListenerAckHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl ListenerContext {
    /// 新上下文（状态初值 `RECONSUME_LATER`，`PushConsumerImpl.java:182` 逐字）。
    pub fn new() -> Self {
        let mut properties = KeyValue::new();
        properties.put(
            super::domain::NonStandardKeys::MESSAGE_CONSUME_STATUS,
            "RECONSUME_LATER",
        );
        Self {
            properties,
            acked: false,
            ack_handle: ListenerAckHandle::new(),
        }
    }

    /// Java: `attributes()`。
    pub fn attributes(&self) -> &KeyValue {
        &self.properties
    }

    /// Java: `ack()`（`PushConsumerImpl.java:190-195`：置 `CONSUME_SUCCESS` +
    /// 释放等待）。
    pub fn ack(&mut self) {
        self.properties.put(
            super::domain::NonStandardKeys::MESSAGE_CONSUME_STATUS,
            "CONSUME_SUCCESS",
        );
        self.acked = true;
        self.ack_handle.ack();
    }

    /// 跨线程确认句柄（`CountDownLatch` 同形；监听器可克隆后在它线程确认）。
    pub fn ack_handle(&self) -> ListenerAckHandle {
        self.ack_handle.clone()
    }
}

impl Default for ListenerContext {
    fn default() -> Self {
        Self::new()
    }
}

/// Java: `io.openmessaging.interceptor.ProducerInterceptor`（桩；`add/remove` 为 no-op）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerInterceptor {
    /// 拦截器名（测试/调用方标识）。
    pub name: String,
}

/// Java: `io.openmessaging.interceptor.ConsumerInterceptor`（桩）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerInterceptor {
    /// 拦截器名。
    pub name: String,
}

/// Java: `io.openmessaging.producer.LocalTransactionExecutor`（桩；事务发送恒 `None`）。
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalTransactionExecutor;

/// Java: `io.openmessaging.producer.BatchMessageSender`（桩；恒 `None`）。
#[derive(Debug, Clone, Copy, Default)]
pub struct BatchMessageSender;

/// Java: `io.openmessaging.ResourceManager`（桩；`resourceManager()` 恒抛不支持）。
#[derive(Debug, Clone, Copy, Default)]
pub struct ResourceManager;

/// Java: `io.openmessaging.consumer.StreamingConsumer`（桩；工厂恒 `None`）。
#[derive(Debug, Clone, Copy, Default)]
pub struct StreamingConsumer;

// ---------------------------------------------------------------------------
// 生产者 / 消费者接口
// ---------------------------------------------------------------------------

/// Java: `io.openmessaging.producer.Producer`（`ServiceLifecycle + MessageFactory`）。
pub trait OmsProducer: ServiceLifecycle + MessageFactory {
    /// Java: `attributes()`。
    fn attributes(&self) -> KeyValue;
    /// Java: `send(Message)`。
    fn send(&self, message: &mut BytesMessageImpl) -> Result<SendResultImpl, OmsError>;
    /// Java: `send(Message, KeyValue)`。
    fn send_with_properties(
        &self,
        message: &mut BytesMessageImpl,
        properties: &KeyValue,
    ) -> Result<SendResultImpl, OmsError>;
    /// Java: `send(Message, LocalTransactionExecutor, KeyValue)`（恒 `None`）。
    fn send_transactional(
        &self,
        message: &mut BytesMessageImpl,
        executor: &LocalTransactionExecutor,
        attributes: &KeyValue,
    ) -> Option<SendResultImpl>;
    /// Java: `sendAsync(Message)`。
    fn send_async(&self, message: &mut BytesMessageImpl) -> std::sync::Arc<DefaultPromise<SendResultImpl>>;
    /// Java: `sendAsync(Message, KeyValue)`。
    fn send_async_with_properties(
        &self,
        message: &mut BytesMessageImpl,
        properties: &KeyValue,
    ) -> std::sync::Arc<DefaultPromise<SendResultImpl>>;
    /// Java: `sendOneway(Message)`。
    fn send_oneway(&self, message: &BytesMessageImpl);
    /// Java: `sendOneway(Message, KeyValue)`。
    fn send_oneway_with_properties(&self, message: &BytesMessageImpl, properties: &KeyValue);
    /// Java: `createBatchMessageSender()`（恒 `None`）。
    fn create_batch_message_sender(&self) -> Option<BatchMessageSender>;
    /// Java: `addInterceptor`（no-op）。
    fn add_interceptor(&mut self, interceptor: ProducerInterceptor);
    /// Java: `removeInterceptor`（no-op）。
    fn remove_interceptor(&mut self, interceptor: &ProducerInterceptor);
}

/// Java: `io.openmessaging.consumer.PullConsumer`。
pub trait OmsPullConsumer: ServiceLifecycle {
    /// Java: `attributes()`。
    fn attributes(&self) -> KeyValue;
    /// Java: `attachQueue(String)`。
    fn attach_queue(&mut self, queue_name: &str);
    /// Java: `attachQueue(String, KeyValue)`。
    fn attach_queue_with_attributes(&mut self, queue_name: &str, attributes: &KeyValue);
    /// Java: `detachQueue(String)`。
    fn detach_queue(&mut self, queue_name: &str);
    /// Java: `receive()`（空 → `None`；Java 为 `null`）。
    fn receive(&self) -> Option<BytesMessageImpl>;
    /// Java: `receive(KeyValue)`。
    fn receive_with_properties(&self, properties: &KeyValue) -> Option<BytesMessageImpl>;
    /// Java: `ack(String)`。
    fn ack(&self, message_id: &str);
    /// Java: `ack(String, KeyValue)`。
    fn ack_with_properties(&self, message_id: &str, properties: &KeyValue);
}

/// Java: `io.openmessaging.consumer.PushConsumer`。
pub trait OmsPushConsumer: ServiceLifecycle {
    /// Java: `attributes()`。
    fn attributes(&self) -> KeyValue;
    /// Java: `resume()`。
    fn resume(&self);
    /// Java: `suspend()`。
    fn suspend(&self);
    /// Java: `suspend(long)`（空实现逐字 → no-op）。
    fn suspend_with_timeout(&self, timeout_ms: u64);
    /// Java: `isSuspended()`。
    fn is_suspended(&self) -> bool;
    /// Java: `attachQueue(String, MessageListener)`。
    fn attach_queue(&mut self, queue_name: &str, listener: std::sync::Arc<dyn MessageListener>);
    /// Java: `attachQueue(String, MessageListener, KeyValue)`。
    fn attach_queue_with_attributes(
        &mut self,
        queue_name: &str,
        listener: std::sync::Arc<dyn MessageListener>,
        attributes: &KeyValue,
    );
    /// Java: `detachQueue(String)`（`return null` 笔误 → `()`，已注）。
    fn detach_queue(&mut self, queue_name: &str);
    /// Java: `addInterceptor`（no-op）。
    fn add_interceptor(&mut self, interceptor: ConsumerInterceptor);
    /// Java: `removeInterceptor`（no-op）。
    fn remove_interceptor(&mut self, interceptor: &ConsumerInterceptor);
}

/// Java: `io.openmessaging.MessagingAccessPoint`。
pub trait OmsMessagingAccessPoint {
    /// Java: `attributes()`。
    fn attributes(&self) -> KeyValue;
    /// Java: `implVersion()`（逐字 `"0.3.0"`）。
    fn impl_version(&self) -> &'static str;
    /// Java: `startup/shutdown`（空实现逐字）。
    fn startup(&self);
    /// Java: `shutdown`（空实现逐字）。
    fn shutdown(&self);
}

/// `Future` 的极简可调用面（`FutureListener` 回调内 `future.get()` 形）。
pub use super::promise::OmsFuture as Future;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_key_value_typed_round_trip() {
        // `put/get` 四形 + 缺省。
        let mut kv = KeyValue::new();
        kv.put("s", "v");
        kv.put("i", 120);
        kv.put("l", 1234567890i64);
        kv.put("d", 10.234f64);
        assert_eq!(kv.get_string("s").as_deref(), Some("v"));
        assert_eq!(kv.get_int("i"), Some(120));
        assert_eq!(kv.get_long("l"), Some(1234567890));
        assert!((kv.get_double("d").unwrap() - 10.234).abs() < 1e-9);
        assert!(kv.contains_key("s"));
        assert!(!kv.contains_key("missing"));
        assert_eq!(kv.get_string_or("missing", "dflt"), "dflt");
        assert_eq!(kv.get_long_or(BuiltinKeys::TIMEOUT, 7), 7);
    }

    #[test]
    fn d6_listener_ack_handle_cross_thread_release() {
        // Java `CountDownLatch(1)` 同形（`PushConsumerImpl.java:180-204`）：
        // 初值未确认（`RECONSUME_LATER`，`:182`），它线程 `ack` 后等待释放，
        // 零预算不等（`await(max(0, …))`，`:202`）。
        let ctx = ListenerContext::new();
        assert!(!ctx.acked);
        assert_eq!(
            ctx.attributes()
                .get_string(crate::openmessaging::domain::NonStandardKeys::MESSAGE_CONSUME_STATUS)
                .as_deref(),
            Some("RECONSUME_LATER")
        );
        let handle = ctx.ack_handle();
        assert!(!handle.wait_for_ack(0));
        let releaser = handle.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            releaser.ack();
        });
        assert!(handle.wait_for_ack(5_000));
    }
}
