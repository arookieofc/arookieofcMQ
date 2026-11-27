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
/// Java: MixAll.CID_RMQ_SYS_PREFIX（MixAll.java:71）—— 系统消费组前缀，
/// `isSysConsumerGroup` 的判定依据
pub const CID_RMQ_SYS_PREFIX: &str = "CID_RMQ_SYS_";
/// 全局消费者空闲超时（毫秒）
pub const DEFAULT_CONSUMER_TIMEOUT_MILLIS: i64 = 15 * 60 * 1000;
/// Java: MixAll.NAMESRV_ADDR_ENV（MixAll.java:50）
pub const NAMESRV_ADDR_ENV: &str = "NAMESRV_ADDR";
/// Java: MixAll.NAMESRV_ADDR_PROPERTY（MixAll.java:51）
pub const NAMESRV_ADDR_PROPERTY: &str = "rocketmq.namesrv.addr";
/// Java: MixAll.DEFAULT_NAMESRV_ADDR_LOOKUP（MixAll.java:53）
pub const DEFAULT_NAMESRV_ADDR_LOOKUP: &str = "jmenv.tbsite.net";
/// Java: MixAll.WS_DOMAIN_NAME（MixAll.java:54）
/// 偏差上报：Java 在类加载时读系统属性
/// `System.getProperty("rocketmq.namesrv.domain", DEFAULT_NAMESRV_ADDR_LOOKUP)`；
/// Rust 无 JVM 系统属性，此处取默认值，需要覆盖请走 [`get_ws_addr_with`] 显式传参。
pub const WS_DOMAIN_NAME: &str = DEFAULT_NAMESRV_ADDR_LOOKUP;
/// Java: MixAll.WS_DOMAIN_SUBGROUP（MixAll.java:55，同上取默认 `"nsaddr"`）
pub const WS_DOMAIN_SUBGROUP: &str = "nsaddr";
/// Java: MixAll.RETRY_GROUP_TOPIC_PREFIX（MixAll.java:77）
pub const RETRY_GROUP_TOPIC_PREFIX: &str = "%RETRY%";
/// Java: MixAll.DLQ_GROUP_TOPIC_PREFIX（MixAll.java:78）
pub const DLQ_GROUP_TOPIC_PREFIX: &str = "%DLQ%";
/// Java: MixAll.DEFAULT_TRACE_REGION_ID（MixAll.java:81）
pub const DEFAULT_TRACE_REGION_ID: &str = "DefaultRegion";

/// Java: MixAll#getRetryTopic（MixAll.java:98-100）
pub fn get_retry_topic(consumer_group: &str) -> String {
    format!("{}{}", RETRY_GROUP_TOPIC_PREFIX, consumer_group)
}

/// Java: MixAll#getDLQTopic（MixAll.java:110-112）
pub fn get_dlq_topic(consumer_group: &str) -> String {
    format!("{}{}", DLQ_GROUP_TOPIC_PREFIX, consumer_group)
}

/// Java: MixAll#isSysConsumerGroup（MixAll.java:106-108）
pub fn is_sys_consumer_group(consumer_group: &str) -> bool {
    consumer_group.starts_with(CID_RMQ_SYS_PREFIX)
}

/// Java: MixAll#getWSAddr（MixAll.java:88-96）
/// 按默认域名/子组拼 `http://{domain}[:8080]/rocketmq/{subgroup}`。
pub fn get_ws_addr() -> String {
    get_ws_addr_with(WS_DOMAIN_NAME, WS_DOMAIN_SUBGROUP)
}

/// Java: MixAll#getWSAddr(domain, subgroup) 的纯函数形态（便于单测），
/// 分支与原文一致：域名含 `:`（`indexOf(":") > 0`，即非首字符冒号，
/// 如 `host:port` 自定义域名）时不拼 `:8080`。
pub fn get_ws_addr_with(domain: &str, subgroup: &str) -> String {
    if domain.find(':').is_some_and(|i| i > 0) {
        format!("http://{}/rocketmq/{}", domain, subgroup)
    } else {
        format!("http://{}:8080/rocketmq/{}", domain, subgroup)
    }
}

/// Java: MixAll#brokerVIPChannel（MixAll.java:114-124）
/// `is_change` 为真时把 `ip:port` 的端口减 2（VIP 通道默认 10911-2=10909）；
/// 为假时原样返回。
/// 偏差上报：Java 对非法端口抛 `NumberFormatException`；Rust 侧解析失败
/// 或缺冒号时原样返回原地址（broker 链路不因工具函数 panic）。
pub fn broker_vip_channel(is_change: bool, broker_addr: &str) -> String {
    if !is_change {
        return broker_addr.to_string();
    }
    match broker_addr.rfind(':') {
        Some(idx) => match broker_addr[idx + 1..].parse::<i32>() {
            Ok(port) => format!("{}:{}", &broker_addr[..idx], port - 2),
            Err(_) => broker_addr.to_string(),
        },
        None => broker_addr.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Java: 重试/死信 topic 前缀与拼接（MixAll.java:77-78, 98-100, 110-112）
    #[test]
    fn retry_and_dlq_topic_prefix() {
        assert_eq!(RETRY_GROUP_TOPIC_PREFIX, "%RETRY%");
        assert_eq!(DLQ_GROUP_TOPIC_PREFIX, "%DLQ%");
        assert_eq!(get_retry_topic("my-group"), "%RETRY%my-group");
        assert_eq!(get_dlq_topic("my-group"), "%DLQ%my-group");
    }

    /// Java: isSysConsumerGroup 前缀判定（MixAll.java:71, 106-108）
    /// 偏差上报：`isSysConsumerGroupForNoColdRead` 在 4.9.2 参考源码
    /// MixAll.java:51-114 中不存在（系后续版本新增），此处不补，
    /// 需要时另起任务按新版原文对齐。
    #[test]
    fn sys_consumer_group_detection() {
        assert!(is_sys_consumer_group("CID_RMQ_SYS_TRANS"));
        assert!(is_sys_consumer_group("CID_RMQ_SYS_ANYTHING"));
        assert!(!is_sys_consumer_group("DEFAULT_CONSUMER"));
        assert!(!is_sys_consumer_group(""));
    }

    /// Java: brokerVIPChannel 端口换算（MixAll.java:114-124）
    #[test]
    fn vip_channel_port_minus_two() {
        assert_eq!(
            broker_vip_channel(true, "192.168.1.1:10911"),
            "192.168.1.1:10909"
        );
        assert_eq!(
            broker_vip_channel(false, "192.168.1.1:10911"),
            "192.168.1.1:10911"
        );
        // 非法输入不 panic、原样返回（偏差：Java 抛异常）
        assert_eq!(broker_vip_channel(true, "no-port"), "no-port");
        assert_eq!(broker_vip_channel(true, "127.0.0.1:abc"), "127.0.0.1:abc");
    }

    /// Java: namesrv 地址与 WS 域名常量（MixAll.java:50-55）
    #[test]
    fn namesrv_and_ws_constants() {
        assert_eq!(NAMESRV_ADDR_ENV, "NAMESRV_ADDR");
        assert_eq!(NAMESRV_ADDR_PROPERTY, "rocketmq.namesrv.addr");
        assert_eq!(DEFAULT_NAMESRV_ADDR_LOOKUP, "jmenv.tbsite.net");
        assert_eq!(WS_DOMAIN_NAME, "jmenv.tbsite.net");
        assert_eq!(WS_DOMAIN_SUBGROUP, "nsaddr");
    }

    /// Java: getWSAddr 拼串分支（MixAll.java:88-96）
    #[test]
    fn ws_addr_branches_match_java() {
        assert_eq!(
            get_ws_addr_with("jmenv.tbsite.net", "nsaddr"),
            "http://jmenv.tbsite.net:8080/rocketmq/nsaddr"
        );
        // 域名自带端口（indexOf(":") > 0）时不拼 :8080
        assert_eq!(
            get_ws_addr_with("example.com:8080", "nsaddr"),
            "http://example.com:8080/rocketmq/nsaddr"
        );
        assert_eq!(
            get_ws_addr(),
            "http://jmenv.tbsite.net:8080/rocketmq/nsaddr"
        );
    }
}
