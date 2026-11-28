//! Java: `openmessaging/.../MessagingAccessPointImpl.java` 全文（tag
//! `rocketmq-all-4.9.2`，`MessagingAccessPointImpl.java:32-104`）。
//!
//! 覆盖：`attributes/implVersion`（`:40-48`）、`createProducer/createProducer(KV)`
//! （`:50-58`）、`createPushConsumer×2`（`:60-68`）、`createPullConsumer×2`
//! （`:70-78`）、`createStreamingConsumer×2 → null`（`:80-88`）、
//! `resourceManager → OMSNotSupportedException`（`:90-93`）、
//! `startup/shutdown` 空实现（`:95-103`）；附 `OMS.getMessagingAccessPoint(url)`
//! 的 URL 解析（上游 `openmessaging-api` 面，本树最小实现）。
//!
#![forbid(unsafe_code)]
//! OUR DEVIATIONS：构造需显式 `Arc<InProcessBroker>`（本树
//! `DefaultMQProducer::new(group, broker)` 等无 namesrv 形态，见 `mod.rs`
//! 注记 §5）；`create系` 返回具体类型（静态分发；Java 返回接口）；
//! `null` 工厂 → `Option::None`（见注记 §6）；`OMS.getMessagingAccessPoint`
//! 的驱动注册表 → 仅解析 `oms:rocketmq://hosts[/namespace]` 形（非法 →
//! `OmsError::runtime`，驱动名忽略，已注）。

use std::sync::Arc;

use super::api::{KeyValue, OMSBuiltinKeys, OmsError, OmsMessagingAccessPoint};
use super::consumer::{PullConsumerImpl, PushConsumerImpl};
use super::oms_util::build_key_value;
use super::producer::ProducerImpl;

/// Java: `MessagingAccessPointImpl`（`MessagingAccessPointImpl.java:32-38`）。
pub struct MessagingAccessPointImpl {
    properties: KeyValue,
    broker: Arc<crate::broker::in_process::InProcessBroker>,
}

impl MessagingAccessPointImpl {
    /// 新接入点（`properties` 即 `accessPointProperties`，`:34-38`）。
    pub fn new(
        properties: KeyValue,
        broker: Arc<crate::broker::in_process::InProcessBroker>,
    ) -> Self {
        Self { properties, broker }
    }

    /// Java: `createProducer()`（`:51-53`）。
    pub fn create_producer(&self) -> Result<ProducerImpl, OmsError> {
        ProducerImpl::new(self.properties.clone(), Arc::clone(&self.broker))
    }

    /// Java: `createProducer(KeyValue)`（`:55-58`，后表覆盖）。
    pub fn create_producer_with(&self, properties: &KeyValue) -> Result<ProducerImpl, OmsError> {
        let merged = build_key_value(&[&self.properties, properties]);
        ProducerImpl::new(merged, Arc::clone(&self.broker))
    }

    /// Java: `createPushConsumer()`（`:61-63`）。
    pub fn create_push_consumer(&self) -> Result<PushConsumerImpl, OmsError> {
        PushConsumerImpl::new(self.properties.clone(), Arc::clone(&self.broker))
    }

    /// Java: `createPushConsumer(KeyValue)`（`:65-68`）。
    pub fn create_push_consumer_with(
        &self,
        properties: &KeyValue,
    ) -> Result<PushConsumerImpl, OmsError> {
        let merged = build_key_value(&[&self.properties, properties]);
        PushConsumerImpl::new(merged, Arc::clone(&self.broker))
    }

    /// Java: `createPullConsumer()`（`:71-73`）。
    pub fn create_pull_consumer(&self) -> Result<PullConsumerImpl, OmsError> {
        PullConsumerImpl::new(self.properties.clone(), Arc::clone(&self.broker))
    }

    /// Java: `createPullConsumer(KeyValue)`（`:75-78`）。
    pub fn create_pull_consumer_with(
        &self,
        properties: &KeyValue,
    ) -> Result<PullConsumerImpl, OmsError> {
        let merged = build_key_value(&[&self.properties, properties]);
        PullConsumerImpl::new(merged, Arc::clone(&self.broker))
    }

    /// Java: `createStreamingConsumer()/createStreamingConsumer(KV)`（`:81-88`，
    /// 恒 `null` → `None`）。
    pub fn create_streaming_consumer(&self) -> Option<super::api::StreamingConsumer> {
        None
    }

    /// Java: 同上双参形。
    pub fn create_streaming_consumer_with(
        &self,
        _properties: &KeyValue,
    ) -> Option<super::api::StreamingConsumer> {
        None
    }

    /// Java: `resourceManager()`（`:91-93`，消息逐字）。
    pub fn resource_manager(&self) -> Result<super::api::ResourceManager, OmsError> {
        Err(OmsError::not_supported(
            "ResourceManager is not supported in current version.",
        ))
    }

    /// 共享 broker（调用方装配用观测口）。
    pub fn broker(&self) -> &Arc<crate::broker::in_process::InProcessBroker> {
        &self.broker
    }
}

impl OmsMessagingAccessPoint for MessagingAccessPointImpl {
    /// Java: `attributes()`（`:41-43`）。
    fn attributes(&self) -> KeyValue {
        self.properties.clone()
    }

    /// Java: `implVersion()`（`:46-48`，逐字 `"0.3.0"`）。
    fn impl_version(&self) -> &'static str {
        "0.3.0"
    }

    /// Java: `startup()`（`:96-98`，空实现逐字）。
    fn startup(&self) {}

    /// Java: `shutdown()`（`:101-103`，空实现逐字）。
    fn shutdown(&self) {}
}

/// Java: `OMS.getMessagingAccessPoint("oms:rocketmq://hosts[/namespace]")`
/// （上游 `openmessaging-api` 面；驱动名前缀校验 + 主机/命名空间切分）。
pub fn get_messaging_access_point(
    url: &str,
    broker: Arc<crate::broker::in_process::InProcessBroker>,
) -> Result<MessagingAccessPointImpl, OmsError> {
    let rest = url.strip_prefix("oms:rocketmq://").ok_or_else(|| {
        OmsError::runtime(format!(
            "Unsupported OMS access point url (expect oms:rocketmq://hosts[/namespace]): {}",
            url
        ))
    })?;
    let (hosts, namespace) = match rest.find('/') {
        Some(at) => (&rest[..at], Some(rest[at + 1..].to_string())),
        None => (rest, None),
    };
    if hosts.trim().is_empty() {
        return Err(OmsError::runtime(format!(
            "OMS AccessPoints is null or empty in url: {}",
            url
        )));
    }
    let mut properties = KeyValue::new();
    properties.put(OMSBuiltinKeys::ACCESS_POINTS, hosts);
    if let Some(namespace) = namespace {
        if !namespace.is_empty() {
            properties.put(OMSBuiltinKeys::NAMESPACE, namespace);
        }
    }
    Ok(MessagingAccessPointImpl::new(properties, broker))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::in_process::InProcessBroker;
    use crate::store::commit_log::MessageStoreConfig;

    fn test_broker() -> Arc<InProcessBroker> {
        let dir = std::env::temp_dir().join(format!(
            "oms-ap-{}-{}",
            std::process::id(),
            crate::common::message::now_millis()
        ));
        let mut config = MessageStoreConfig::default();
        config.store_path_root_dir = dir;
        Arc::new(InProcessBroker::new(config, 1))
    }

    #[test]
    fn d6_access_point_url_parse_and_version() {
        // `OMS.getMessagingAccessPoint` 解析 + `implVersion`（`:46-48`）。
        let ap = get_messaging_access_point(
            "oms:rocketmq://IP1:9876,IP2:9876/namespace",
            test_broker(),
        )
        .unwrap();
        assert_eq!(OmsMessagingAccessPoint::impl_version(&ap), "0.3.0");
        let attrs = OmsMessagingAccessPoint::attributes(&ap);
        assert_eq!(
            attrs.get_string(OMSBuiltinKeys::ACCESS_POINTS).as_deref(),
            Some("IP1:9876,IP2:9876")
        );
        assert_eq!(
            attrs.get_string(OMSBuiltinKeys::NAMESPACE).as_deref(),
            Some("namespace")
        );
        assert!(get_messaging_access_point("http://x/y", test_broker()).is_err());
    }

    #[test]
    fn d6_access_point_streaming_none_and_resource_manager() {
        // `createStreamingConsumer → null`（`:81-88`）+
        // `resourceManager` 抛错（`:91-93`，消息逐字）。
        let ap = get_messaging_access_point("oms:rocketmq://IP1:9876", test_broker()).unwrap();
        assert!(ap.create_streaming_consumer().is_none());
        assert!(ap
            .create_streaming_consumer_with(&KeyValue::new())
            .is_none());
        let e = ap.resource_manager().unwrap_err();
        assert!(e
            .message()
            .contains("ResourceManager is not supported in current version."));
    }
}
