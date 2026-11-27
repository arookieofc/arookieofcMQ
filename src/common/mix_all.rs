//! MixAll —— 对齐 `org.apache.rocketmq.common.MixAll`
//!
//! 全局常量与工具函数（命名空间默认值、日志/系统 Topic 等）。

/// 默认生产者组
pub const DEFAULT_PRODUCER_GROUP: &str = "DEFAULT_PRODUCER";
/// 默认消费者组
pub const DEFAULT_CONSUMER_GROUP: &str = "DEFAULT_CONSUMER";
/// Java: MixAll.DEFAULT_TOPIC —— 自动创建 Topic 的默认 Key
pub const DEFAULT_TOPIC: &str = "TBW102";
/// RocketMQ 系统 Namespace
pub const RK_SYS_TOPIC_PREFIX: &str = "RMQ_SYS_";
/// Java: MixAll.MASTER_ID —— brokerId 0 即 master（registerBroker / 选举）
pub const MASTER_ID: i64 = 0;
/// Java: `MixAll#CID_SYS_RMQ_TRANS` —— 事务回查/半消息转发系统消费组
pub const CID_SYS_RMQ_TRANS: &str = "CID_RMQ_SYS_TRANS";
/// 全局消费者空闲超时（毫秒）
pub const DEFAULT_CONSUMER_TIMEOUT_MILLIS: i64 = 15 * 60 * 1000;
