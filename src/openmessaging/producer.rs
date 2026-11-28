//! Java: `openmessaging/.../producer/` 二文件（tag `rocketmq-all-4.9.2`）：
//! - `AbstractOMSProducer.java` 全文（144 行）：字段（`:45-49`）、构造
//!   （`:51-73`）、`startup`（`:75-86`）、`shutdown`（`:87-93`）、
//!   `checkProducerException`（`:95-130`）、`checkMessageType`（`:132-136`）、
//!   `createBytesMessage`（`:138-144`）。
//! - `ProducerImpl.java` 全文（144 行）：构造（`:38-40`）、`attributes`
//!   （`:42-45`）、`send×2 + send(tx)`（`:47-62`）、私有 `send`
//!   （`:64-79`）、`sendAsync×2 + 私有`（`:81-114`）、`sendOneway×2`
//!   （`:116-129`）、`createBatchMessageSender`（`:131-134`）、拦截器桩
//!   （`:136-144`）。
//!
//! OUR DEVIATIONS（见 `super::mod` 注记 §5-6）：构造显式接
//! `Arc<InProcessBroker>`（本树 `DefaultMQProducer::new(group, broker)` 无
//! namesrv 形态）；`OMS_RMQ_DIRECT_NAME_SRV` 的 access-points 空检查保留
//! （抛错 parity），地址落盘为 no-op（无 namesrv 字段）；`send(tx)` /
//! `createBatchMessageSender` 的 `null` → `Option::None`；`Throwable` 异常槽 →
//! [`OmsError`]；`sendAsync` 的执行器回调 → `std::thread` 直投递（调用方无需
//! executor）；`checkMessageType` 的 `instanceof` 门由 Rust 类型系统静态承担
//! （恒通过，已注）；`getSendMsgTimeout` 计时口径为 `u64` 毫秒。

#![forbid(unsafe_code)]

use std::sync::Arc;

use super::api::{
    BatchMessageSender, BuiltinKeys, KeyValue, LocalTransactionExecutor, OmsError, OmsProducer,
    ProducerInterceptor,
};
use super::bean_utils::populate_new;
use super::config::ClientConfig;
use super::domain::{BytesMessageImpl, SendResultImpl};
use super::oms_util::{
    build_instance_name, check_direct_namesrv_access_points, msg_convert_to_rmq,
    send_result_convert,
};
use super::promise::DefaultPromise;
use crate::client::producer::{DefaultMQProducer, SendError, SendStatus, RESPONSE_MESSAGE_ILLEGAL};
use crate::common::message::Message;

// ---------------------------------------------------------------------------
// AbstractOMSProducer
// ---------------------------------------------------------------------------

/// Java: `AbstractOMSProducer`（`AbstractOMSProducer.java:44-49`，包内抽象类 →
/// 此处具象基座，被 [`ProducerImpl`] 组合).
pub struct AbstractOmsProducer {
    properties: KeyValue,
    producer: Arc<DefaultMQProducer>,
    started: bool,
    client_config: ClientConfig,
}

/// Java: `send(tx, branchExecutor, attributes)` 恒 `null`
/// （`ProducerImpl.java:59-62`）→ `None` 的命名哨兵（供测试断言形状）。
pub const TX_NOT_SUPPORTED: &str = "transactional send is not supported";

impl AbstractOmsProducer {
    /// Java: 构造（`AbstractOMSProducer.java:51-73`）。
    ///
    /// - `BeanUtils.populate`（`:54`）→ [`populate_new`]；
    /// - `OMS_RMQ_DIRECT_NAME_SRV=true`（大小写不敏感）时 access-points 空
    ///   检查逐字（`:56-62`，消息 `"OMS AccessPoints is null or empty."`）；
    /// - `setProducerGroup/setSendMsgTimeout/setMaxMessageSize(4MiB)` 逐字
    ///   （`:65-70`）；`setInstanceName(buildInstanceName())`（`:67`）→
    ///   `set_client_id`（本树无实例名槽，已注）；
    /// - `properties.put(PRODUCER_ID, producerId)`（`:72`，本地表内）。
    pub fn new(
        properties: KeyValue,
        broker: Arc<crate::broker::in_process::InProcessBroker>,
    ) -> Result<Self, OmsError> {
        let client_config: ClientConfig = populate_new(&properties);
        check_direct_namesrv_access_points(
            client_config.access_points(),
            std::env::var("OMS_RMQ_DIRECT_NAME_SRV")
                .map(|v| v.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
        )?;
        // `DefaultMQProducer::new` 已置 `max_message_size = 4MiB`（`:620`）与
        // `send_msg_timeout_ms = 3000`（`:624`）；此处具名构造后改超时，
        // 再 `Arc::new`（`Arc` 后不可变写入，已注）。
        let mut inner = DefaultMQProducer::new(
            client_config.rmq_producer_group(),
            Arc::clone(&broker),
        );
        inner.send_msg_timeout_ms = client_config.operation_timeout().max(0) as u64;
        inner.max_message_size = 1024 * 1024 * 4;
        let producer = Arc::new(inner);
        let producer_id = build_instance_name();
        producer.set_client_id(&producer_id);
        let mut properties = properties;
        properties.put(super::api::OMSBuiltinKeys::PRODUCER_ID, producer_id);
        Ok(Self {
            properties,
            producer,
            started: false,
            client_config,
        })
    }

    /// 共享属性表（`attributes()` 面）。
    pub fn properties(&self) -> &KeyValue {
        &self.properties
    }

    /// 填充后配置（观测口）。
    pub fn client_config(&self) -> &ClientConfig {
        &self.client_config
    }

    /// 底层生产者（观测/装配口）。
    pub fn inner_producer(&self) -> &Arc<DefaultMQProducer> {
        &self.producer
    }

    /// Java: `startup()`（`AbstractOMSProducer.java:75-86`，`synchronized` →
    /// `&mut self` 独占；`MQClientException` 包裹逐字——本树 `start` 不 fallible，
    /// 故无错误分支，已注）。
    pub fn startup_base(&mut self) -> Result<(), OmsError> {
        if !self.started {
            self.producer.start();
        }
        self.started = true;
        Ok(())
    }

    /// Java: `shutdown()`（`AbstractOMSProducer.java:87-93`）。
    pub fn shutdown_base(&mut self) {
        if self.started {
            self.producer.shutdown();
        }
        self.started = false;
    }

    /// 是否已启动（测试观测口）。
    pub fn is_started(&self) -> bool {
        self.started
    }

    /// Java: `checkProducerException`（`AbstractOMSProducer.java:95-130`）。
    ///
    /// 逐项 if 顺序与 Java 的 `cause` 类型链同序（超时 → broker 异常 →
    /// 本地回码 → 兜底；顺序 if，非早返）：
    /// - `RemotingTimeoutException`（`:98-100`）→ `Timeout`
    ///   `"Send message to broker timeout, {timeout}ms, Topic={topic}, msgId={msgId}"`
    ///   （Java 取配置 `getSendMsgTimeout()`，此处同取 `send_msg_timeout_ms`）；
    /// - `MQBrokerException`（`:102-106`，`getErrorMessage`）→ `Runtime`
    ///   `"Received a broker exception, Topic={topic}, msgId={msgId}, {reason}"`；
    /// - `RemotingConnectException`（`:108-114`）→ `Runtime`
    ///   `"Network connection experiences failures. Topic={topic}, msgId={msgId}, {reason}"`
    ///   （落点 `SendError::Connect`，顺序同 Java 先 broker 后 connect）；
    /// - 本地 `responseCode == -1` 即无路由（`:120-122`）→ `Runtime`
    ///   `"Topic does not exist, Topic={topic}, msgId={topic}"` 形；
    /// - `MESSAGE_ILLEGAL`（`:123-126`）→ `MessageFormat`
    ///   `"A illegal message for RocketMQ, Topic={topic}, msgId={msgId}"`
    ///   （`"A illegal"` 逐字）；
    /// - 兜底（`:129`）→ `Runtime`
    ///   `"Send message to RocketMQ broker failed."`。
    ///
    /// `msgId` 缺席时 Java `%s` 渲染 `null` → 此处同取 `"null"`（字节一致）。
    pub fn check_producer_exception(
        &self,
        topic: &str,
        msg_id: &str,
        err: &SendError,
    ) -> OmsError {
        check_producer_exception_with_timeout(
            self.producer.send_msg_timeout_ms,
            topic,
            msg_id,
            err,
        )
    }

    /// Java: `checkMessageType`（`AbstractOMSProducer.java:132-136`）。
    ///
    /// Rust 类型系统静态承担（唯一消息类型即 `BytesMessageImpl`），恒通过。
    pub fn check_message_type(&self, _message: &BytesMessageImpl) {}

    /// Java: `createBytesMessage`（`AbstractOMSProducer.java:138-144`）：
    /// 空消息置 body + `DESTINATION`。
    pub fn create_bytes_message(&self, queue: &str, body: Vec<u8>) -> BytesMessageImpl {
        let mut message = BytesMessageImpl::new();
        message.set_body(body);
        message
            .sys_headers_mut()
            .put(BuiltinKeys::DESTINATION, queue);
        message
    }
}

/// Java: `checkProducerException` 的超时参数化核（线程/方法共享；见上注记）。
pub fn check_producer_exception_with_timeout(
    send_timeout_ms: u64,
    topic: &str,
    msg_id: &str,
    err: &SendError,
) -> OmsError {
    let mut out = OmsError::runtime("Send message to RocketMQ broker failed.");
    if matches!(err, SendError::CallTimeout { .. }) {
        out = OmsError::timeout(format!(
            "Send message to broker timeout, {}ms, Topic={}, msgId={}",
            send_timeout_ms, topic, msg_id
        ));
    }
    if let SendError::Broker { reason, .. } = err {
        out = OmsError::runtime(format!(
            "Received a broker exception, Topic={}, msgId={}, {}",
            topic, msg_id, reason
        ));
    }
    // Java `AbstractOMSProducer.java:108-114`（顺序同 Java：broker 后 connect）。
    if let SendError::Connect { reason } = err {
        out = OmsError::runtime(format!(
            "Network connection experiences failures. Topic={}, msgId={}, {}",
            topic, msg_id, reason
        ));
    }
    if matches!(err, SendError::NoRoute { .. }) {
        out = OmsError::runtime(format!("Topic does not exist, Topic={}, msgId={}", topic, msg_id));
    }
    if err.response_code() == Some(RESPONSE_MESSAGE_ILLEGAL) {
        out = OmsError::message_format(format!(
            "A illegal message for RocketMQ, Topic={}, msgId={}",
            topic, msg_id
        ));
    }
    out
}

/// Java: `send(Message, KeyValue)` 的超时解析（`ProducerImpl.java:53-57`）：
/// 含 `TIMEOUT` 则 `getInt`，否则走生产者配置超时.
pub fn resolve_send_timeout(properties: &KeyValue, fallback_ms: u64) -> u64 {
    if properties.contains_key(BuiltinKeys::TIMEOUT) {
        let fallback = fallback_ms.min(i32::MAX as u64) as i32;
        properties.get_int_or(BuiltinKeys::TIMEOUT, fallback).max(0) as u64
    } else {
        fallback_ms
    }
}

/// Java `SendCallback#onSuccess`（`ProducerImpl.java:100-103`）：无条件置
/// `MESSAGE_ID` + `promise.set(convert)`（`SEND_OK` 门只在同步 `send` `:69-72`；
/// 异步 `onSuccess` 即 resolve，与状态无关）。
fn resolve_async_success(
    promise: &Arc<DefaultPromise<SendResultImpl>>,
    message: &mut BytesMessageImpl,
    rmq_result: &crate::client::producer::SendResult,
) {
    message
        .sys_headers_mut()
        .put(BuiltinKeys::MESSAGE_ID, rmq_result.msg_id.clone());
    promise.set(send_result_convert(rmq_result));
}

// ---------------------------------------------------------------------------
// ProducerImpl
// ---------------------------------------------------------------------------

/// Java: `ProducerImpl`（`ProducerImpl.java:36-40`）。
pub struct ProducerImpl {
    base: AbstractOmsProducer,
}

impl ProducerImpl {
    /// Java: 构造（`ProducerImpl.java:38-40`，转调基座）。
    pub fn new(
        properties: KeyValue,
        broker: Arc<crate::broker::in_process::InProcessBroker>,
    ) -> Result<Self, OmsError> {
        Ok(Self {
            base: AbstractOmsProducer::new(properties, broker)?,
        })
    }

    /// 基座（测试/装配观测口）。
    pub fn base(&self) -> &AbstractOmsProducer {
        &self.base
    }

    /// Java: 私有 `send(Message, long)`（`ProducerImpl.java:64-79`）：
    /// 类型检查 → `msgConvert` → `send(rmq, timeout)` → `SEND_OK` 断言
    /// （`:69`，`log.error + throw`）→ 置 `MESSAGE_ID`（`:73`）→
    /// `sendResultConvert`（`:74`）；异常进 `checkProducerException`
    ///（`:77`，`getTopic/getMESSAGE_ID`）。
    fn send_with_timeout(
        &self,
        message: &mut BytesMessageImpl,
        timeout_ms: u64,
    ) -> Result<SendResultImpl, OmsError> {
        self.base.check_message_type(message);
        let mut rmq_message: Message = msg_convert_to_rmq(message);
        let topic = rmq_message.topic.clone();
        let msg_id = message
            .sys_headers()
            .get_string(BuiltinKeys::MESSAGE_ID)
            .unwrap_or_else(|| "null".to_string());
        match self.base.producer.send_with_timeout(&mut rmq_message, timeout_ms) {
            Ok(rmq_result) => {
                if !matches!(rmq_result.send_status, SendStatus::SendOk) {
                    return Err(OmsError::runtime(
                        "Send message to RocketMQ broker failed.",
                    ));
                }
                message
                    .sys_headers_mut()
                    .put(BuiltinKeys::MESSAGE_ID, rmq_result.msg_id.clone());
                Ok(send_result_convert(&rmq_result))
            }
            Err(e) => Err(self.base.check_producer_exception(&topic, &msg_id, &e)),
        }
    }

    /// Java: 私有 `sendAsync(Message, long)`（`ProducerImpl.java:93-114`）：
    /// 类型检查 → `msgConvert` → `send(rmq, callback, timeout)` →
    /// `onSuccess` 置 `MESSAGE_ID + promise.set(convert)`（`:100-103`，无
    /// `SEND_OK` 门：门控只在同步 `send`（`:69-72`）；`onSuccess` 即 resolve）/
    /// `onException` 进 `promise.setFailure`（`:106-108`）；外层 `catch`
    /// 进 `setFailure`（`:110-112`)。
    ///
    /// `SendCallback` 执行器 → `std::thread` 直投递（调用方无 executor，
    /// 结果经 [`DefaultPromise`] 传递；线程创建失败即 `setFailure`，与外层
    /// `catch` 同落点）。
    fn send_async_with_timeout(
        &self,
        message: &mut BytesMessageImpl,
        timeout_ms: u64,
    ) -> Arc<DefaultPromise<SendResultImpl>> {
        self.base.check_message_type(message);
        let promise: Arc<DefaultPromise<SendResultImpl>> = Arc::new(DefaultPromise::new());
        let mut rmq_message: Message = msg_convert_to_rmq(message);
        let topic = rmq_message.topic.clone();
        let msg_id = message
            .sys_headers()
            .get_string(BuiltinKeys::MESSAGE_ID)
            .unwrap_or_else(|| "null".to_string());
        let producer = Arc::clone(&self.base.producer);
        let send_timeout = self.base.producer.send_msg_timeout_ms;
        let mut oms_copy = message.clone();
        let promise_in = Arc::clone(&promise);
        let spawn = std::thread::Builder::new()
            .name("oms-send-async".to_string())
            .spawn(move || {
                match producer.send_with_timeout(&mut rmq_message, timeout_ms) {
                    Ok(rmq_result) => {
                        resolve_async_success(&promise_in, &mut oms_copy, &rmq_result);
                    }
                    Err(e) => {
                        promise_in.set_failure(Some(check_producer_exception_with_timeout(
                            send_timeout,
                            &topic,
                            &msg_id,
                            &e,
                        )));
                    }
                }
            });
        if let Err(e) = spawn {
            promise.set_failure(Some(OmsError::runtime(format!(
                "Send message to RocketMQ broker failed: {}",
                e
            ))));
        }
        promise
    }
}

impl super::api::ServiceLifecycle for ProducerImpl {
    /// Java: `startup()`（经基座 `AbstractOMSProducer.java:75-86`）。
    fn startup(&mut self) -> Result<(), OmsError> {
        self.base.startup_base()
    }

    /// Java: `shutdown()`（经基座 `AbstractOMSProducer.java:87-93`）。
    fn shutdown(&mut self) {
        self.base.shutdown_base();
    }
}

impl super::api::MessageFactory for ProducerImpl {
    /// Java: `createBytesMessage`（经基座 `AbstractOMSProducer.java:138-144`）。
    fn create_bytes_message(&self, queue: &str, body: Vec<u8>) -> BytesMessageImpl {
        self.base.create_bytes_message(queue, body)
    }
}

impl OmsProducer for ProducerImpl {
    /// Java: `attributes()`（`ProducerImpl.java:42-45`）。
    fn attributes(&self) -> KeyValue {
        self.base.properties.clone()
    }

    /// Java: `send(Message)`（`ProducerImpl.java:47-50`）。
    fn send(&self, message: &mut BytesMessageImpl) -> Result<SendResultImpl, OmsError> {
        let timeout = self.base.producer.send_msg_timeout_ms;
        self.send_with_timeout(message, timeout)
    }

    /// Java: `send(Message, KeyValue)`（`ProducerImpl.java:52-57`）。
    fn send_with_properties(
        &self,
        message: &mut BytesMessageImpl,
        properties: &KeyValue,
    ) -> Result<SendResultImpl, OmsError> {
        let timeout = resolve_send_timeout(properties, self.base.producer.send_msg_timeout_ms);
        self.send_with_timeout(message, timeout)
    }

    /// Java: `send(Message, LocalTransactionExecutor, KeyValue)` 恒 `null`
    /// （`ProducerImpl.java:59-62`）→ `None`.
    fn send_transactional(
        &self,
        _message: &mut BytesMessageImpl,
        _executor: &LocalTransactionExecutor,
        _attributes: &KeyValue,
    ) -> Option<SendResultImpl> {
        None
    }

    /// Java: `sendAsync(Message)`（`ProducerImpl.java:81-84`）。
    fn send_async(&self, message: &mut BytesMessageImpl) -> Arc<DefaultPromise<SendResultImpl>> {
        let timeout = self.base.producer.send_msg_timeout_ms;
        self.send_async_with_timeout(message, timeout)
    }

    /// Java: `sendAsync(Message, KeyValue)`（`ProducerImpl.java:86-91`）。
    fn send_async_with_properties(
        &self,
        message: &mut BytesMessageImpl,
        properties: &KeyValue,
    ) -> Arc<DefaultPromise<SendResultImpl>> {
        let timeout = resolve_send_timeout(properties, self.base.producer.send_msg_timeout_ms);
        self.send_async_with_timeout(message, timeout)
    }

    /// Java: `sendOneway(Message)`（`ProducerImpl.java:116-124`，异常吞掉逐字
    /// `:122`）。
    fn send_oneway(&self, message: &BytesMessageImpl) {
        self.base.check_message_type(message);
        let mut rmq_message: Message = msg_convert_to_rmq(message);
        let _ = self.base.producer.send_oneway(&mut rmq_message);
    }

    /// Java: `sendOneway(Message, KeyValue)`（`ProducerImpl.java:127-129`，转调）。
    fn send_oneway_with_properties(&self, message: &BytesMessageImpl, _properties: &KeyValue) {
        self.send_oneway(message);
    }

    /// Java: `createBatchMessageSender()` 恒 `null`
    /// （`ProducerImpl.java:131-134`）→ `None`.
    fn create_batch_message_sender(&self) -> Option<BatchMessageSender> {
        None
    }

    /// Java: `addInterceptor` 空实现（`ProducerImpl.java:136-139`）。
    fn add_interceptor(&mut self, _interceptor: ProducerInterceptor) {}

    /// Java: `removeInterceptor` 空实现（`ProducerImpl.java:141-144`）。
    fn remove_interceptor(&mut self, _interceptor: &ProducerInterceptor) {}
}

#[cfg(test)]
mod tests {
    use super::super::api::{MessageFactory, OmsProducer, OMSBuiltinKeys, ServiceLifecycle};
    use super::*;
    use crate::store::commit_log::MessageStoreConfig;

    fn test_broker(queues: usize) -> Arc<crate::broker::in_process::InProcessBroker> {
        let dir = std::env::temp_dir().join(format!(
            "oms-producer-{}-{}-{}",
            std::process::id(),
            crate::common::message::now_millis(),
            queues
        ));
        let mut config = MessageStoreConfig::default();
        config.store_path_root_dir = dir;
        Arc::new(crate::broker::in_process::InProcessBroker::new(config, queues))
    }

    fn minimal_properties() -> KeyValue {
        KeyValue::new()
    }

    #[test]
    fn d6_producer_new_sets_group_timeout_and_producer_id() {
        // `AbstractOMSProducer.java:51-73`：group/超时/4MiB/PRODUCER_ID。
        let broker = test_broker(1);
        let p = ProducerImpl::new(minimal_properties(), Arc::clone(&broker)).unwrap();
        assert_eq!(
            p.base().client_config().rmq_producer_group(),
            "__OMS_PRODUCER_DEFAULT_GROUP"
        );
        assert_eq!(p.base().inner_producer().send_msg_timeout_ms, 5000);
        assert_eq!(p.base().inner_producer().max_message_size, 4 * 1024 * 1024);
        let id = p
            .attributes()
            .get_string(OMSBuiltinKeys::PRODUCER_ID)
            .unwrap();
        assert!(id.starts_with(&format!("{}%OpenMessaging%", std::process::id())));
        assert!(!p.base().is_started());
    }

    #[test]
    fn d6_producer_direct_namesrv_empty_access_points_rejected() {
        // `AbstractOMSProducer.java:56-62`（经 `check_direct_namesrv_access_points`）：
        // direct 开 + 空 access-points 抛错逐字；有关闭短路；有值放行。
        // env 判定外置为纯参数（`forbid(unsafe_code)` 下不碰进程 env，已注）。
        let err = check_direct_namesrv_access_points(None, true).unwrap_err();
        assert_eq!(err.message(), "OMS AccessPoints is null or empty.");
        let err = check_direct_namesrv_access_points(Some(""), true).unwrap_err();
        assert_eq!(err.message(), "OMS AccessPoints is null or empty.");
        assert!(check_direct_namesrv_access_points(None, false).is_ok());
        assert!(check_direct_namesrv_access_points(Some("IP1:9876"), true).is_ok());
        // 构造面：env 未置（守卫默认关闭）时空 access-points 放行。
        let broker = test_broker(1);
        assert!(ProducerImpl::new(minimal_properties(), broker).is_ok());
    }

    #[test]
    fn d6_producer_send_round_trip_sets_message_id() {
        // `ProducerImpl.java:64-79`：同步发送 + MESSAGE_ID 回写 + 落盘可读。
        let broker = test_broker(1);
        let p = ProducerImpl::new(minimal_properties(), Arc::clone(&broker)).unwrap();
        let mut msg = p.create_bytes_message("T_OMS_PROD", b"hello-oms".to_vec());
        assert_eq!(
            msg.sys_headers()
                .get_string(BuiltinKeys::DESTINATION)
                .as_deref(),
            Some("T_OMS_PROD")
        );
        let result = p.send(&mut msg).unwrap();
        assert!(!result.message_id().is_empty());
        assert_eq!(
            msg.sys_headers()
                .get_string(BuiltinKeys::MESSAGE_ID)
                .as_deref(),
            Some(result.message_id())
        );
        let got = broker.get_message("T_OMS_PROD", 0, 0, 32);
        assert_eq!(got.pull_status, crate::client::consumer::PullStatus::Found);
        assert_eq!(got.msg_found_list.len(), 1);
        assert_eq!(got.msg_found_list[0].message.body, b"hello-oms");
    }

    #[test]
    fn d6_producer_send_with_timeout_property() {
        // `ProducerImpl.java:52-57`：TIMEOUT 属性覆盖。
        let broker = test_broker(1);
        let p = ProducerImpl::new(minimal_properties(), Arc::clone(&broker)).unwrap();
        let mut kv = KeyValue::new();
        kv.put(BuiltinKeys::TIMEOUT, 4000);
        let mut msg = p.create_bytes_message("T_OMS_PROD_T", b"x".to_vec());
        assert!(p.send_with_properties(&mut msg, &kv).is_ok());
        assert_eq!(resolve_send_timeout(&kv, 5000), 4000);
        assert_eq!(resolve_send_timeout(&KeyValue::new(), 5000), 5000);
    }

    #[test]
    fn d6_producer_tx_and_batch_sender_are_none() {
        // `ProducerImpl.java:59-62/131-134`：恒 None。
        let broker = test_broker(1);
        let p = ProducerImpl::new(minimal_properties(), broker).unwrap();
        let mut msg = p.create_bytes_message("T", b"b".to_vec());
        assert!(p
            .send_transactional(&mut msg, &LocalTransactionExecutor, &KeyValue::new())
            .is_none());
        assert!(p.create_batch_message_sender().is_none());
    }

    #[test]
    fn d6_producer_send_async_resolves_promise() {
        // `ProducerImpl.java:93-114`：异步成功进 `set(convert)`。
        let broker = test_broker(1);
        let p = ProducerImpl::new(minimal_properties(), Arc::clone(&broker)).unwrap();
        let mut msg = p.create_bytes_message("T_OMS_ASYNC", b"a".to_vec());
        let promise = p.send_async(&mut msg);
        let result = promise
            .get_with_timeout(10_000)
            .expect("async send resolves");
        assert!(!result.message_id().is_empty());
    }

    #[test]
    fn d6_producer_async_success_ignores_non_send_ok() {
        // `ProducerImpl.java:100-103`：`onSuccess` 无 `SEND_OK` 门（门控只在
        // 同步 `send` `:69-72`）；非 `SEND_OK` 回码同样 resolve 而非 failure。
        use crate::client::producer::SendResult;
        let promise: Arc<DefaultPromise<SendResultImpl>> = Arc::new(DefaultPromise::new());
        let mut msg = BytesMessageImpl::new();
        let rmq = SendResult {
            send_status: SendStatus::FlushDiskTimeout,
            msg_id: "mid-flush-timeout".to_string(),
            message_queue_topic: "T".to_string(),
            message_queue_broker_name: "b".to_string(),
            message_queue_id: 0,
            queue_offset: 0,
            queue_commit_log_offset: 0,
            region_id: None,
            trace_on: false,
            offset_msg_id: String::new(),
        };
        resolve_async_success(&promise, &mut msg, &rmq);
        let got = promise
            .get_with_timeout(1000)
            .expect("非 SEND_OK 仍应 resolve");
        assert_eq!(got.message_id(), "mid-flush-timeout");
        assert_eq!(
            msg.sys_headers()
                .get_string(BuiltinKeys::MESSAGE_ID)
                .as_deref(),
            Some("mid-flush-timeout")
        );
    }

    #[test]
    fn d6_producer_send_oneway_ignores_errors() {
        // `ProducerImpl.java:116-129`：oneway 无返回值、不抛错。
        let broker = test_broker(1);
        let p = ProducerImpl::new(minimal_properties(), Arc::clone(&broker)).unwrap();
        let msg = p.create_bytes_message("T_OMS_ONEWAY", b"o".to_vec());
        p.send_oneway(&msg);
        p.send_oneway_with_properties(&msg, &KeyValue::new());
        let got = broker.get_message("T_OMS_ONEWAY", 0, 0, 32);
        assert_eq!(got.pull_status, crate::client::consumer::PullStatus::Found);
    }

    #[test]
    fn d6_producer_check_exception_mapping() {
        // `AbstractOMSProducer.java:95-130`：分支消息逐字。
        let broker = test_broker(1);
        let p = ProducerImpl::new(minimal_properties(), broker).unwrap();
        let timeout = p
            .send(&mut p.create_bytes_message("T", b"b".to_vec()))
            .ok()
            .map(|_| 5000)
            .unwrap_or(5000);
        let e = p.base().check_producer_exception(
            "T",
            "M1",
            &SendError::CallTimeout {
                cost_ms: 1,
                timeout_ms: 2,
            },
        );
        assert!(matches!(e, OmsError::Timeout { .. }));
        assert_eq!(
            e.message(),
            format!(
                "Send message to broker timeout, {}ms, Topic=T, msgId=M1",
                timeout
            )
        );
        let e = p.base().check_producer_exception(
            "T",
            "M1",
            &SendError::Broker {
                code: 1,
                reason: "boom".to_string(),
            },
        );
        assert_eq!(
            e.message(),
            "Received a broker exception, Topic=T, msgId=M1, boom"
        );
        let e = p.base().check_producer_exception(
            "T",
            "M1",
            &SendError::NoRoute {
                topic: "T".to_string(),
            },
        );
        assert_eq!(e.message(), "Topic does not exist, Topic=T, msgId=M1");
        let e = p.base().check_producer_exception(
            "T",
            "M1",
            &SendError::Broker {
                code: RESPONSE_MESSAGE_ILLEGAL,
                reason: "illegal".to_string(),
            },
        );
        assert!(matches!(e, OmsError::MessageFormat { .. }));
        assert_eq!(e.message(), "A illegal message for RocketMQ, Topic=T, msgId=M1");
        let e = p.base().check_producer_exception(
            "T",
            "M1",
            &SendError::Interrupted {
                reason: "x".to_string(),
            },
        );
        assert_eq!(e.message(), "Send message to RocketMQ broker failed.");
        // `AbstractOMSProducer.java:108-114`：连接异常走专用文本分支。
        let e = p.base().check_producer_exception(
            "T",
            "M1",
            &SendError::Connect {
                reason: "refused".to_string(),
            },
        );
        assert_eq!(
            e.message(),
            "Network connection experiences failures. Topic=T, msgId=M1, refused"
        );
    }

    #[test]
    fn d6_producer_lifecycle_and_interceptors_noop() {
        // `AbstractOMSProducer.java:75-93` + `ProducerImpl.java:136-144`。
        let broker = test_broker(1);
        let mut p = ProducerImpl::new(minimal_properties(), broker).unwrap();
        p.startup().unwrap();
        assert!(p.base().is_started());
        p.startup().unwrap();
        p.add_interceptor(ProducerInterceptor {
            name: "i".to_string(),
        });
        p.remove_interceptor(&ProducerInterceptor {
            name: "i".to_string(),
        });
        p.shutdown();
        assert!(!p.base().is_started());
        p.shutdown();
    }
}
