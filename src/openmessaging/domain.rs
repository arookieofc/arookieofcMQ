//! Java: `openmessaging/.../domain/` 五文件（tag `rocketmq-all-4.9.2`）：
//! - `BytesMessageImpl.java` 全文（`sysHeaders/userHeaders/body` + `put系` + `getBody`）。
//! - `SendResultImpl.java` 全文（`messageId/properties`）。
//! - `NonStandardKeys.java` 全文（10 常量）。
//! - `RocketMQConstants.java` 全文（`START_DELIVER_TIME`）。
//! - `ConsumeRequest.java` 全文（`messageExt/messageQueue/processQueue/
//!   startConsumeTimeMillis`）。
//!
//! OUR DEVIATIONS：`getBody(Class<T>)` 的 `byte[].class` 分支检查（
//! `BytesMessageImpl.java:36-43`，非法类型抛 `OMSMessageFormatException`）→
//! Rust 类型系统静态承担（`body()` 直返字节切片；无非法类型可表达，已注）；
//! `ToStringBuilder.reflectionToString`（`BytesMessageImpl.java:110-112`）→ 手写
//! 字段拼接；`ConsumeRequest` 的 `ProcessQueue` 以 `Arc` 持有（多回调共享）；
//! `MessageExt/MessageQueue` 复用本树 `common`/`client` 类型（同对象，无转换层）。
//! `ConsumeRequest::message_ext_mut` 显式建模 Java `getMessageExt`
//! 返回引用天然可写（`LocalMessageCache.poll` 置消费起始戳需写穿透）。

use std::sync::Arc;

use super::api::KeyValue;
use crate::client::process_queue::ProcessQueue;
use crate::client::rebalance::MessageQueue;
use crate::common::message::MessageExt;

// ---------------------------------------------------------------------------
// NonStandardKeys / RocketMQConstants
// ---------------------------------------------------------------------------

/// Java: `NonStandardKeys`（`NonStandardKeys.java:19-30`，10 常量逐字）。
pub struct NonStandardKeys;

impl NonStandardKeys {
    /// `rmq.consumer.group`。
    pub const CONSUMER_GROUP: &'static str = "rmq.consumer.group";
    /// `rmq.producer.group`。
    pub const PRODUCER_GROUP: &'static str = "rmq.producer.group";
    /// `rmq.max.redelivery.times`。
    pub const MAX_REDELIVERY_TIMES: &'static str = "rmq.max.redelivery.times";
    /// `rmq.message.consume.timeout`。
    pub const MESSAGE_CONSUME_TIMEOUT: &'static str = "rmq.message.consume.timeout";
    /// `rmq.max.consume.thread.nums`。
    pub const MAX_CONSUME_THREAD_NUMS: &'static str = "rmq.max.consume.thread.nums";
    /// `rmq.min.consume.thread.nums`。
    pub const MIN_CONSUME_THREAD_NUMS: &'static str = "rmq.min.consume.thread.nums";
    /// `rmq.message.consume.status`。
    pub const MESSAGE_CONSUME_STATUS: &'static str = "rmq.message.consume.status";
    /// `rmq.message.destination`。
    pub const MESSAGE_DESTINATION: &'static str = "rmq.message.destination";
    /// `rmq.pull.message.batch.nums`。
    pub const PULL_MESSAGE_BATCH_NUMS: &'static str = "rmq.pull.message.batch.nums";
    /// `rmq.pull.message.cache.capacity`。
    pub const PULL_MESSAGE_CACHE_CAPACITY: &'static str = "rmq.pull.message.cache.capacity";
}

/// Java: `RocketMQConstants`（`RocketMQConstants.java:19-26`）。
pub struct RocketMQConstants;

impl RocketMQConstants {
    /// 定时投递键（逐字 `"__STARTDELIVERTIME"`）。
    pub const START_DELIVER_TIME: &'static str = "__STARTDELIVERTIME";
}

// ---------------------------------------------------------------------------
// SendResultImpl
// ---------------------------------------------------------------------------

/// Java: `SendResultImpl`（`SendResultImpl.java:22-39`）。
#[derive(Debug, Clone)]
pub struct SendResultImpl {
    message_id: String,
    properties: KeyValue,
}

impl SendResultImpl {
    /// Java: `SendResultImpl(String, KeyValue)`。
    pub fn new(message_id: impl Into<String>, properties: KeyValue) -> Self {
        Self {
            message_id: message_id.into(),
            properties,
        }
    }

    /// Java: `messageId()`。
    pub fn message_id(&self) -> &str {
        &self.message_id
    }

    /// 仍保留 `properties()`（Java 公开方法，`SendResultImpl.java:37-39`）。
    pub fn properties(&self) -> &KeyValue {
        &self.properties
    }
}

// ---------------------------------------------------------------------------
// BytesMessageImpl
// ---------------------------------------------------------------------------

/// Java: `BytesMessageImpl`（`BytesMessageImpl.java:26-113`；字段 27-29、
/// 构造 31-34、`getBody` 36-43、`setBody` 45-49、headers 51-59、`put` 系
/// 61-107、`toString` 110-112）。
#[derive(Debug, Clone, Default)]
pub struct BytesMessageImpl {
    sys_headers: KeyValue,
    user_headers: KeyValue,
    body: Vec<u8>,
}

impl BytesMessageImpl {
    /// Java: `BytesMessageImpl()`（`sysHeaders/userHeaders` 置 `OMS.newKeyValue()`）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `getBody(byte[].class)`（类型检查静态化——见文件注记）。
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// Java: `setBody(byte[])`（返回 `this` 链式 → `&mut Self`）。
    pub fn set_body(&mut self, body: Vec<u8>) -> &mut Self {
        self.body = body;
        self
    }

    /// Java: `sysHeaders()`。
    pub fn sys_headers(&self) -> &KeyValue {
        &self.sys_headers
    }

    /// Java: `userHeaders()`。
    pub fn user_headers(&self) -> &KeyValue {
        &self.user_headers
    }

    /// Java: `sysHeaders()` 可变面（`put` 需可变借用）。
    pub fn sys_headers_mut(&mut self) -> &mut KeyValue {
        &mut self.sys_headers
    }

    /// Java: `userHeaders()` 可变面。
    pub fn user_headers_mut(&mut self) -> &mut KeyValue {
        &mut self.user_headers
    }

    /// Java: `putSysHeaders(String, int)`。
    pub fn put_sys_headers(&mut self, key: &str, value: impl Into<super::api::KvValue>) -> &mut Self {
        self.sys_headers.put(key, value);
        self
    }

    /// Java: `putUserHeaders(String, int)`。
    pub fn put_user_headers(&mut self, key: &str, value: impl Into<super::api::KvValue>) -> &mut Self {
        self.user_headers.put(key, value);
        self
    }
}

impl std::fmt::Display for BytesMessageImpl {
    /// `toString` 手写字段拼接（反射形已注）。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "BytesMessageImpl{{sysHeaders={:?}, userHeaders={:?}, bodyLen={}}}",
            self.sys_headers,
            self.user_headers,
            self.body.len()
        )
    }
}

// ---------------------------------------------------------------------------
// ConsumeRequest
// ---------------------------------------------------------------------------

/// Java: `ConsumeRequest`（`ConsumeRequest.java:23-55`；字段 24-27、
/// 构造 29-34、getter/setter 36-54）。
#[derive(Debug, Clone)]
pub struct ConsumeRequest {
    message_ext: MessageExt,
    message_queue: MessageQueue,
    process_queue: Arc<ProcessQueue>,
    start_consume_time_millis: i64,
}

impl ConsumeRequest {
    /// Java: `ConsumeRequest(MessageExt, MessageQueue, ProcessQueue)`。
    pub fn new(
        message_ext: MessageExt,
        message_queue: MessageQueue,
        process_queue: Arc<ProcessQueue>,
    ) -> Self {
        Self {
            message_ext,
            message_queue,
            process_queue,
            start_consume_time_millis: 0,
        }
    }

    /// Java: `getMessageExt`。
    pub fn message_ext(&self) -> &MessageExt {
        &self.message_ext
    }

    /// Java `getMessageExt` 返回引用天然可写 → 此处显式建模可变面
    /// （`LocalMessageCache.poll:110-111` 置消费起始戳用）。
    pub fn message_ext_mut(&mut self) -> &mut MessageExt {
        &mut self.message_ext
    }

    /// Java: `getMessageQueue`。
    pub fn message_queue(&self) -> &MessageQueue {
        &self.message_queue
    }

    /// Java: `getProcessQueue`。
    pub fn process_queue(&self) -> &Arc<ProcessQueue> {
        &self.process_queue
    }

    /// Java: `getStartConsumeTimeMillis`。
    pub fn start_consume_time_millis(&self) -> i64 {
        self.start_consume_time_millis
    }

    /// Java: `setStartConsumeTimeMillis`。
    pub fn set_start_consume_time_millis(&mut self, v: i64) {
        self.start_consume_time_millis = v;
    }
}

#[cfg(test)]
mod tests {
    use super::super::api::{BuiltinKeys, KeyValue};
    use super::*;

    #[test]
    fn d6_bytes_message_headers_and_body() {
        // `BytesMessageImpl` put/get + body 同形。
        let mut m = BytesMessageImpl::new();
        m.set_body(vec![b'a', b'b']);
        m.put_sys_headers(BuiltinKeys::DESTINATION, "HELLO_QUEUE");
        m.put_user_headers("k", "v");
        assert_eq!(m.body(), &[b'a', b'b']);
        assert_eq!(
            m.sys_headers().get_string(BuiltinKeys::DESTINATION).as_deref(),
            Some("HELLO_QUEUE")
        );
        assert_eq!(m.user_headers().get_string("k").as_deref(), Some("v"));
        let _ = KeyValue::new();
    }

    #[test]
    fn d6_send_result_and_constants() {
        // `SendResultImpl` + 常量逐字。
        let r = SendResultImpl::new("TestMsgID", KeyValue::new());
        assert_eq!(r.message_id(), "TestMsgID");
        assert_eq!(RocketMQConstants::START_DELIVER_TIME, "__STARTDELIVERTIME");
        assert_eq!(NonStandardKeys::MESSAGE_DESTINATION, "rmq.message.destination");
    }
}
