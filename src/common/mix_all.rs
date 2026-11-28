//! MixAll —— 对齐 `org.apache.rocketmq.common.MixAll`
//!
//! 全局常量与工具函数（命名空间默认值、日志/系统 Topic 等）。

use std::collections::HashMap;
use std::net::SocketAddr;

use crate::common::message::{decode_properties, encode_properties};
use crate::remoting::command::CommandCustomHeader;

/// 默认生产者组
pub const DEFAULT_PRODUCER_GROUP: &str = "DEFAULT_PRODUCER";
/// 默认消费者组
pub const DEFAULT_CONSUMER_GROUP: &str = "DEFAULT_CONSUMER";
/// Java: TopicValidator.AUTO_CREATE_TOPIC_KEY_TOPIC（TopicValidator.java:30）——
/// 自动创建 Topic 的默认 Key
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
/// Java: MixAll.ROCKETMQ_HOME_ENV（MixAll.java:48）—— `BrokerStartup:145-148`
/// rocketmqHome 检查的环境变量源
pub const ROCKETMQ_HOME_ENV: &str = "ROCKETMQ_HOME";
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
/// Java: MixAll.REPLY_TOPIC_POSTFIX（MixAll.java:79）—— `<cluster>_REPLY_TOPIC`
/// 的后缀；原先在 `broker::client_manager` 本地定义，现收敛至此
/// （`TopicConfigManager.java:143-148` 预置回执 topic 用）。
pub const REPLY_TOPIC_POSTFIX: &str = "REPLY_TOPIC";
/// Java: MixAll.REPLY_MESSAGE_FLAG（MixAll.java:85）—— `MSG_TYPE` 属性取此值
/// 时为回执消息（`MQClientAPIImpl#sendMessage` L440-475 的 isReply 分支依据）。
/// GitHub release-4.9.2 `MixAll.java` 取值（本地无该文件，值经 wire 行为核实）。
pub const REPLY_MESSAGE_FLAG: &str = "reply";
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

/// Java: MixAll#getReplyTopic（MixAll.java:102-104，GitHub release-4.9.2 原文，
/// 本地无该文件）：`clusterName + "_" + REPLY_TOPIC_POSTFIX`。
/// broker 预置回执 topic（`TopicConfigManager`）、`sendMessage` 回执落盘共用。
pub fn get_reply_topic(cluster_name: &str) -> String {
    format!("{}_{}", cluster_name, REPLY_TOPIC_POSTFIX)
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

/// Java: MixAll#brokerVIPChannel（MixAll.java:114-124，rocketmq-all-4.9.2 tag）
/// `is_change` 为真时把 `ip:port` 的端口减 2（VIP 通道默认 10911-2=10909）；
/// 为假时原样返回。
/// 对齐 Java：无冒号时 `substring(0, split=-1)` 抛 StringIndexOutOfBoundsException，
/// 端口非法时 `Integer.parseInt` 抛 NumberFormatException；Rust 侧均以 panic 上浮
///（端口 panic 措辞 `For input string: "..."` 与 Java 同）。
pub fn broker_vip_channel(is_change: bool, broker_addr: &str) -> String {
    if !is_change {
        return broker_addr.to_string();
    }
    let split = broker_addr.rfind(':').unwrap_or_else(|| {
        panic!(
            "String index out of range: -1 (brokerAddr has no ':': {:?})",
            broker_addr
        )
    });
    let port: i32 = broker_addr[split + 1..]
        .parse()
        .unwrap_or_else(|_| panic!("For input string: \"{}\"", &broker_addr[split + 1..]));
    format!("{}:{}", &broker_addr[..split], port - 2)
}

/// Java: `org.apache.rocketmq.common.protocol.header.ReplyMessageRequestHeader`
///（`ReplyMessageRequestHeader.java`，GitHub release-4.9.2 原文，本地无该文件）：
/// topic / queueId / storeTimestamp / bornHost / storeHost / sysFlag / flag /
/// properties / bornTimestamp / reconsumeTimes 十字段——正是
/// `ClientRemotingProcessor#receiveReplyMessage`（L226-273 行）逐一读取的 ext 键。
/// client 侧 326 解析（`client::client_remoting`）与 broker 侧 326 推回装配
/// （`broker::processor`）共用此类型，线字节与 Java `makeCustomHeaderToNet` 的
/// 同名键一致。
#[derive(Debug, Clone, Default)]
pub struct ReplyMessageRequestHeader {
    /// Java: `topic`
    pub topic: String,
    /// Java: `queueId`
    pub queue_id: i32,
    /// Java: `storeTimestamp`
    pub store_timestamp: i64,
    /// Java: `bornHost`（`RemotingUtil#string2SocketAddress` 口径；
    /// 缺失时以 `None` 承载，client 接收侧填 `0.0.0.0:0` 占位，
    /// broker 推送侧缺省不写键——见 `receive_reply_message` / `push_reply_message`）。
    pub born_host: Option<SocketAddr>,
    /// Java: `storeHost`（同上）
    pub store_host: Option<SocketAddr>,
    /// Java: `sysFlag`
    pub sys_flag: i32,
    /// Java: `flag`
    pub flag: i32,
    /// Java: `properties`（`MessageDecoder#string2messageProperties` 口径）
    pub properties: HashMap<String, String>,
    /// Java: `bornTimestamp`
    pub born_timestamp: i64,
    /// Java: `reconsumeTimes`
    pub reconsume_times: i32,
}

impl ReplyMessageRequestHeader {
    /// 从 326 请求 extFields 解码（Java: `decodeCommandCustomHeader` 反射填充
    /// 同名字段 + `checkFields()`）。
    /// 宽容度（沿 `receive_reply_message` 既有行为，非 Java `@CFNotNull` 严格口径）：
    /// 数值缺失取 0、topic 缺失取空串、properties 缺失取空表、地址缺失取 `None`；
    /// 出现但非法（数值/地址解析失败）→ `Err`（对齐 Java catch 全异常分支）。
    ///
    /// 偏差注记（C1 普查）：4.9.2 tag 的 `ReplyMessageRequestHeader.java` 另有
    /// `producerGroup/defaultTopic/defaultTopicQueueNums/unitMode` 四字段
    /// （`@CFNotNull`，broker `SEND_REPLY_MESSAGE[V2]` 发送侧装配用），326 推送
    /// （broker→client）只带本结构十字段；client `receiveReplyMessage` 只读这
    /// 十字段。缺失四字段在 Java 解码侧同样留初值（try 内 throw 被 catch 吞），
    /// `checkFields()` 为空 —— 本结构即按"推送子集"建模，既有测试
    /// （空表解码 `Ok`）已 pin 住该宽容口径，不收紧。
    pub fn from_ext_fields(fields: &HashMap<String, String>) -> Result<Self, String> {
        let parse_i32 = |key: &str| -> Result<i32, String> {
            match fields.get(key) {
                None => Ok(0),
                Some(v) => v
                    .parse::<i32>()
                    .map_err(|_| format!("{} format wrong", key)),
            }
        };
        let parse_i64 = |key: &str| -> Result<i64, String> {
            match fields.get(key) {
                None => Ok(0),
                Some(v) => v
                    .parse::<i64>()
                    .map_err(|_| format!("{} format wrong", key)),
            }
        };
        let parse_addr = |key: &str| -> Result<Option<SocketAddr>, String> {
            match fields.get(key) {
                None => Ok(None),
                Some(s) => s
                    .parse::<SocketAddr>()
                    .map(Some)
                    .map_err(|_| format!("{} format wrong", key)),
            }
        };
        let header = Self {
            topic: fields.get("topic").cloned().unwrap_or_default(),
            queue_id: parse_i32("queueId")?,
            store_timestamp: parse_i64("storeTimestamp")?,
            born_host: parse_addr("bornHost")?,
            store_host: parse_addr("storeHost")?,
            sys_flag: parse_i32("sysFlag")?,
            flag: parse_i32("flag")?,
            properties: match fields.get("properties") {
                None => HashMap::new(),
                Some(s) => decode_properties(s.as_bytes()),
            },
            born_timestamp: parse_i64("bornTimestamp")?,
            reconsume_times: parse_i32("reconsumeTimes")?,
        };
        // Java: decodeCommandCustomHeader 末尾 objectHeader.checkFields()
        // （ReplyMessageRequestHeader.java 空实现）。
        header.check_fields()?;
        Ok(header)
    }

    /// 装配 326 请求 extFields（Java: `createRequestCommand(PUSH_REPLY_MESSAGE_TO_CLIENT,
    /// header)` 的 `makeCustomHeaderToNet`——同名键字符串化；地址缺失不写键，
    /// properties 按 `messageProperties2String` 编码）。
    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields.insert(
            "storeTimestamp".to_string(),
            self.store_timestamp.to_string(),
        );
        if let Some(addr) = self.born_host {
            fields.insert("bornHost".to_string(), addr.to_string());
        }
        if let Some(addr) = self.store_host {
            fields.insert("storeHost".to_string(), addr.to_string());
        }
        fields.insert("sysFlag".to_string(), self.sys_flag.to_string());
        fields.insert("flag".to_string(), self.flag.to_string());
        fields.insert(
            "properties".to_string(),
            String::from_utf8(encode_properties(&self.properties)).unwrap_or_default(),
        );
        fields.insert(
            "bornTimestamp".to_string(),
            self.born_timestamp.to_string(),
        );
        fields.insert(
            "reconsumeTimes".to_string(),
            self.reconsume_times.to_string(),
        );
        fields
    }
}

impl CommandCustomHeader for ReplyMessageRequestHeader {
    /// Java: `checkFields()` 为空实现（`ReplyMessageRequestHeader.java` 原文）
    /// —— 推送子集宽容口径见 `from_ext_fields` 偏差注记。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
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

    /// Java: brokerVIPChannel 端口换算（MixAll.java:114-124，rocketmq-all-4.9.2 tag）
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
    }

    /// Java: brokerVIPChannel 无冒号时 `substring(0, -1)` 抛
    /// StringIndexOutOfBoundsException（MixAll.java:116-117）——此处 panic 上浮。
    #[test]
    #[should_panic]
    fn vip_channel_no_colon_panics() {
        let _ = broker_vip_channel(true, "no-port");
    }

    /// Java: brokerVIPChannel 非法端口时 `Integer.parseInt` 抛
    /// NumberFormatException（MixAll.java:119）——此处 panic 上浮，
    /// 措辞 `For input string: "abc"` 与 Java 同。
    #[test]
    #[should_panic(expected = "For input string")]
    fn vip_channel_bad_port_panics() {
        let _ = broker_vip_channel(true, "127.0.0.1:abc");
    }

    /// Java: MixAll#getReplyTopic（MixAll.java:102-104）+ REPLY 常量（:79-80）
    #[test]
    fn reply_topic_helpers() {
        assert_eq!(REPLY_TOPIC_POSTFIX, "REPLY_TOPIC");
        assert_eq!(REPLY_MESSAGE_FLAG, "reply");
        assert_eq!(get_reply_topic("TestCluster"), "TestCluster_REPLY_TOPIC");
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
