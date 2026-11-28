//! Java: `openmessaging/.../config/ClientConfig.java` 全文（tag `rocketmq-all-4.9.2`）。
//!
//! 字段与初值逐字：`operationTimeout=5000`、`rmqProducerGroup=
//! "__OMS_PRODUCER_DEFAULT_GROUP"`、`rmqMaxRedeliveryTimes=16`、
//! `rmqMessageConsumeTimeout=15`（分钟）、`rmqMaxConsumeThreadNums=64`、
//! `rmqMinConsumeThreadNums=20`、`rmqPullMessageBatchNums=32`、
//! `rmqPullMessageCacheCapacity=1000`；其余 `None`。
//!
//! OUR DEVIATIONS：`implements OMSBuiltinKeys, NonStandardKeys`（Java 接口常量
//! 继承）→ 无字段影响，文档关联（见 `api.rs`/`domain.rs`）；getter/setter
//! 逐一对应（`getRegion/setRegion` 等四键同形）；`BeanUtils.populate` 支持经
//! [`BeanSetter`](super::bean_utils::BeanSetter) 实现（显式映射，见该文件注记）。

use super::bean_utils::BeanSetter;

/// Java: `ClientConfig`（`ClientConfig.java:22-194`；字段 23-41）。
#[derive(Debug, Clone)]
pub struct ClientConfig {
    driver_impl: Option<String>,
    access_points: Option<String>,
    namespace: Option<String>,
    producer_id: Option<String>,
    consumer_id: Option<String>,
    operation_timeout: i32,
    region: Option<String>,
    routing_source: Option<String>,
    routing_destination: Option<String>,
    routing_expression: Option<String>,
    rmq_consumer_group: Option<String>,
    rmq_producer_group: String,
    rmq_max_redelivery_times: i32,
    rmq_message_consume_timeout: i32,
    rmq_max_consume_thread_nums: i32,
    rmq_min_consume_thread_nums: i32,
    rmq_message_destination: Option<String>,
    rmq_pull_message_batch_nums: i32,
    rmq_pull_message_cache_capacity: i32,
}

impl Default for ClientConfig {
    /// Java: 字段初值（`ClientConfig.java:23-41`）。
    fn default() -> Self {
        Self {
            driver_impl: None,
            access_points: None,
            namespace: None,
            producer_id: None,
            consumer_id: None,
            operation_timeout: 5000,
            region: None,
            routing_source: None,
            routing_destination: None,
            routing_expression: None,
            rmq_consumer_group: None,
            rmq_producer_group: "__OMS_PRODUCER_DEFAULT_GROUP".to_string(),
            rmq_max_redelivery_times: 16,
            rmq_message_consume_timeout: 15,
            rmq_max_consume_thread_nums: 64,
            rmq_min_consume_thread_nums: 20,
            rmq_message_destination: None,
            rmq_pull_message_batch_nums: 32,
            rmq_pull_message_cache_capacity: 1000,
        }
    }
}

impl ClientConfig {
    /// 新实例（初值同 `Default`）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `getDriverImpl/setDriverImpl`。
    pub fn driver_impl(&self) -> Option<&str> {
        self.driver_impl.as_deref()
    }
    /// Java: `setDriverImpl`。
    pub fn set_driver_impl(&mut self, v: impl Into<String>) {
        self.driver_impl = Some(v.into());
    }

    /// Java: `getAccessPoints/setAccessPoints`。
    pub fn access_points(&self) -> Option<&str> {
        self.access_points.as_deref()
    }
    /// Java: `setAccessPoints`。
    pub fn set_access_points(&mut self, v: impl Into<String>) {
        self.access_points = Some(v.into());
    }

    /// Java: `getNamespace/setNamespace`。
    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }
    /// Java: `setNamespace`。
    pub fn set_namespace(&mut self, v: impl Into<String>) {
        self.namespace = Some(v.into());
    }

    /// Java: `getProducerId/setProducerId`。
    pub fn producer_id(&self) -> Option<&str> {
        self.producer_id.as_deref()
    }
    /// Java: `setProducerId`。
    pub fn set_producer_id(&mut self, v: impl Into<String>) {
        self.producer_id = Some(v.into());
    }

    /// Java: `getConsumerId/setConsumerId`。
    pub fn consumer_id(&self) -> Option<&str> {
        self.consumer_id.as_deref()
    }
    /// Java: `setConsumerId`。
    pub fn set_consumer_id(&mut self, v: impl Into<String>) {
        self.consumer_id = Some(v.into());
    }

    /// Java: `getOperationTimeout/setOperationTimeout`。
    pub fn operation_timeout(&self) -> i32 {
        self.operation_timeout
    }
    /// Java: `setOperationTimeout`。
    pub fn set_operation_timeout(&mut self, v: i32) {
        self.operation_timeout = v;
    }

    /// Java: `getRegion/setRegion`。
    pub fn region(&self) -> Option<&str> {
        self.region.as_deref()
    }
    /// Java: `setRegion`。
    pub fn set_region(&mut self, v: impl Into<String>) {
        self.region = Some(v.into());
    }

    /// Java: `getRoutingSource/setRoutingSource`。
    pub fn routing_source(&self) -> Option<&str> {
        self.routing_source.as_deref()
    }
    /// Java: `setRoutingSource`。
    pub fn set_routing_source(&mut self, v: impl Into<String>) {
        self.routing_source = Some(v.into());
    }

    /// Java: `getRoutingDestination/setRoutingDestination`。
    pub fn routing_destination(&self) -> Option<&str> {
        self.routing_destination.as_deref()
    }
    /// Java: `setRoutingDestination`。
    pub fn set_routing_destination(&mut self, v: impl Into<String>) {
        self.routing_destination = Some(v.into());
    }

    /// Java: `getRoutingExpression/setRoutingExpression`。
    pub fn routing_expression(&self) -> Option<&str> {
        self.routing_expression.as_deref()
    }
    /// Java: `setRoutingExpression`。
    pub fn set_routing_expression(&mut self, v: impl Into<String>) {
        self.routing_expression = Some(v.into());
    }

    /// Java: `getRmqConsumerGroup/setRmqConsumerGroup`。
    pub fn rmq_consumer_group(&self) -> Option<&str> {
        self.rmq_consumer_group.as_deref()
    }
    /// Java: `setRmqConsumerGroup`。
    pub fn set_rmq_consumer_group(&mut self, v: impl Into<String>) {
        self.rmq_consumer_group = Some(v.into());
    }

    /// Java: `getRmqProducerGroup/setRmqProducerGroup`。
    pub fn rmq_producer_group(&self) -> &str {
        &self.rmq_producer_group
    }
    /// Java: `setRmqProducerGroup`。
    pub fn set_rmq_producer_group(&mut self, v: impl Into<String>) {
        self.rmq_producer_group = v.into();
    }

    /// Java: `getRmqMaxRedeliveryTimes/setRmqMaxRedeliveryTimes`。
    pub fn rmq_max_redelivery_times(&self) -> i32 {
        self.rmq_max_redelivery_times
    }
    /// Java: `setRmqMaxRedeliveryTimes`。
    pub fn set_rmq_max_redelivery_times(&mut self, v: i32) {
        self.rmq_max_redelivery_times = v;
    }

    /// Java: `getRmqMessageConsumeTimeout/setRmqMessageConsumeTimeout`。
    pub fn rmq_message_consume_timeout(&self) -> i32 {
        self.rmq_message_consume_timeout
    }
    /// Java: `setRmqMessageConsumeTimeout`。
    pub fn set_rmq_message_consume_timeout(&mut self, v: i32) {
        self.rmq_message_consume_timeout = v;
    }

    /// Java: `getRmqMaxConsumeThreadNums/setRmqMaxConsumeThreadNums`。
    pub fn rmq_max_consume_thread_nums(&self) -> i32 {
        self.rmq_max_consume_thread_nums
    }
    /// Java: `setRmqMaxConsumeThreadNums`。
    pub fn set_rmq_max_consume_thread_nums(&mut self, v: i32) {
        self.rmq_max_consume_thread_nums = v;
    }

    /// Java: `getRmqMinConsumeThreadNums/setRmqMinConsumeThreadNums`。
    pub fn rmq_min_consume_thread_nums(&self) -> i32 {
        self.rmq_min_consume_thread_nums
    }
    /// Java: `setRmqMinConsumeThreadNums`。
    pub fn set_rmq_min_consume_thread_nums(&mut self, v: i32) {
        self.rmq_min_consume_thread_nums = v;
    }

    /// Java: `getRmqMessageDestination/setRmqMessageDestination`。
    pub fn rmq_message_destination(&self) -> Option<&str> {
        self.rmq_message_destination.as_deref()
    }
    /// Java: `setRmqMessageDestination`。
    pub fn set_rmq_message_destination(&mut self, v: impl Into<String>) {
        self.rmq_message_destination = Some(v.into());
    }

    /// Java: `getRmqPullMessageBatchNums/setRmqPullMessageBatchNums`。
    pub fn rmq_pull_message_batch_nums(&self) -> i32 {
        self.rmq_pull_message_batch_nums
    }
    /// Java: `setRmqPullMessageBatchNums`。
    pub fn set_rmq_pull_message_batch_nums(&mut self, v: i32) {
        self.rmq_pull_message_batch_nums = v;
    }

    /// Java: `getRmqPullMessageCacheCapacity/setRmqPullMessageCacheCapacity`。
    pub fn rmq_pull_message_cache_capacity(&self) -> i32 {
        self.rmq_pull_message_cache_capacity
    }
    /// Java: `setRmqPullMessageCacheCapacity`。
    pub fn set_rmq_pull_message_cache_capacity(&mut self, v: i32) {
        self.rmq_pull_message_cache_capacity = v;
    }
}

impl BeanSetter for ClientConfig {
    /// 归一化名 → setter 显式映射（`BeanUtils.populate(KeyValue, T)` 面；
    /// 未知键返回 `false` = 忽略，对齐 `catch (NoSuchMethodException)`）。
    fn set_bean_property(&mut self, normalized: &str, value: &str) -> bool {
        match normalized {
            "DriverImpl" => {
                self.set_driver_impl(value);
                true
            }
            "AccessPoints" => {
                self.set_access_points(value);
                true
            }
            "Namespace" => {
                self.set_namespace(value);
                true
            }
            "ProducerId" => {
                self.set_producer_id(value);
                true
            }
            "ConsumerId" => {
                self.set_consumer_id(value);
                true
            }
            "OperationTimeout" => match value.parse::<i32>() {
                Ok(v) => {
                    self.set_operation_timeout(v);
                    true
                }
                Err(_) => false,
            },
            "Region" => {
                self.set_region(value);
                true
            }
            "RoutingSource" => {
                self.set_routing_source(value);
                true
            }
            "RoutingDestination" => {
                self.set_routing_destination(value);
                true
            }
            "RoutingExpression" => {
                self.set_routing_expression(value);
                true
            }
            "RmqConsumerGroup" => {
                self.set_rmq_consumer_group(value);
                true
            }
            "RmqProducerGroup" => {
                self.set_rmq_producer_group(value);
                true
            }
            "RmqMaxRedeliveryTimes" => match value.parse::<i32>() {
                Ok(v) => {
                    self.set_rmq_max_redelivery_times(v);
                    true
                }
                Err(_) => false,
            },
            "RmqMessageConsumeTimeout" => match value.parse::<i32>() {
                Ok(v) => {
                    self.set_rmq_message_consume_timeout(v);
                    true
                }
                Err(_) => false,
            },
            "RmqMaxConsumeThreadNums" => match value.parse::<i32>() {
                Ok(v) => {
                    self.set_rmq_max_consume_thread_nums(v);
                    true
                }
                Err(_) => false,
            },
            "RmqMinConsumeThreadNums" => match value.parse::<i32>() {
                Ok(v) => {
                    self.set_rmq_min_consume_thread_nums(v);
                    true
                }
                Err(_) => false,
            },
            "RmqMessageDestination" => {
                self.set_rmq_message_destination(value);
                true
            }
            "RmqPullMessageBatchNums" => match value.parse::<i32>() {
                Ok(v) => {
                    self.set_rmq_pull_message_batch_nums(v);
                    true
                }
                Err(_) => false,
            },
            "RmqPullMessageCacheCapacity" => match value.parse::<i32>() {
                Ok(v) => {
                    self.set_rmq_pull_message_cache_capacity(v);
                    true
                }
                Err(_) => false,
            },
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_client_config_defaults() {
        // `ClientConfig.java:23-41` 初值。
        let c = ClientConfig::new();
        assert_eq!(c.operation_timeout(), 5000);
        assert_eq!(c.rmq_producer_group(), "__OMS_PRODUCER_DEFAULT_GROUP");
        assert_eq!(c.rmq_max_redelivery_times(), 16);
        assert_eq!(c.rmq_message_consume_timeout(), 15);
        assert_eq!(c.rmq_max_consume_thread_nums(), 64);
        assert_eq!(c.rmq_min_consume_thread_nums(), 20);
        assert_eq!(c.rmq_pull_message_batch_nums(), 32);
        assert_eq!(c.rmq_pull_message_cache_capacity(), 1000);
        assert!(c.consumer_id().is_none());
    }
}
