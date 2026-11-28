//! admin 包 —— 1:1 对齐 `org.apache.rocketmq.tools.admin`（tag 42df791，5 文件）
//!
//! | Rust 项 | Java 源（行号 = tag 内行） |
//! |---|---|
//! | `TrackType` | `admin/api/TrackType.java:20-27`（6 变体原文序） |
//! | `MessageTrack` | `admin/api/MessageTrack.java:20-54`（3 字段 + toString 格式） |
//! | `MQAdminExt` trait | `admin/MQAdminExt.java:60-298`（方法逐项对齐，见各方法注） |
//! | `DefaultMQAdminExt` | `admin/DefaultMQAdminExt.java:55-64`（默认 `adminExtGroup="admin_ext_group"`，`timeoutMillis=5000`，`createTopicKey=AUTO_CREATE_TOPIC_KEY_TOPIC`） |
//! | `DefaultMQAdminExtImpl` | `admin/DefaultMQAdminExtImpl.java:92-182`（start/shutdown 状态机；`SYSTEM_GROUP_SET` 13 系统组；其余方法 remoting 调用退化为内存表） |
//!
//! OUR DEVIATIONS（本文件内各处另有行内注）：
//! - 通道：Java 版每个方法经 `MQClientInstance.invokeSync` 发 remoting 请求；std-only
//!   无网络层，`DefaultMQAdminExtImpl` 为调用方驱动的内存实现（表由调用方/测试装配）。
//! - 异常：Java 的 `RemotingException/MQBrokerException/MQClientException` 收敛为
//!   `AdminError`（`kind` 保留分类，`message` 保留原文案）。
//! - `RPCHook`：Java 构造器参数；std-only 无 hook 链，构造器不取 hook（见 `DefaultMQAdminExt::new`）。
//! - `createTopic(key, newTopic, queueNum[, topicSysFlag])` 来自 `MQAdmin` 父接口
//!   （client 包），此处一并建模；`searchOffset/maxOffset/minOffset/earliestMsgStoreTime/`
//!   `viewMessage/queryMessage/queryMessageByUniqKey` 同理。
//! - `Properties`（Java）→ `Vec<(String, String)>`（保序键值对；`getBrokerConfig`
//!   返回 `BTreeMap<String, String>` 以保写出序确定）。
//! - `Map<MessageQueue, Long>` → `BTreeMap<MessageQueue, i64>`（`MessageQueue: Ord`，见 D2 约定）。

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::sync::Mutex;

use crate::broker::client_manager::{SubscriptionGroupConfig, TopicConfig};
use crate::client::client_remoting::{ConsumeMessageDirectlyResult, ConsumerRunningInfo};
use crate::client::rebalance::MessageQueue;
use crate::common::group_list::GroupList;
use crate::common::message::MessageExt;
use crate::common::mix_all;
use crate::common::rollback_stats::RollbackStats;
use crate::namesrv::route::{BrokerData, TopicList, TopicRouteData};

// ---------------------------------------------------------------------------
// AdminError
// ---------------------------------------------------------------------------

/// Java 异常家族的 std-only 收敛：`RemotingException`（含 Connect/Send/Timeout 子类）、
/// `MQBrokerException`、`MQClientException`、`RemotingCommandException`。
///
/// `kind` 取 Java 简单类名（如 `"MQClientException"`），`message` 取原文案；
/// 展示形为 `"{kind}: {message}"`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminError {
    /// Java 异常简单类名。
    pub kind: String,
    /// Java 异常 message。
    pub message: String,
}

impl AdminError {
    /// Java: `new MQClientException(msg, null)`。
    pub fn client(message: impl Into<String>) -> Self {
        Self { kind: "MQClientException".to_string(), message: message.into() }
    }

    /// Java: `new MQBrokerException(...)`。
    pub fn broker(message: impl Into<String>) -> Self {
        Self { kind: "MQBrokerException".to_string(), message: message.into() }
    }

    /// Java: `RemotingException` 系（含 Connect/Send/Timeout）。
    pub fn remoting(message: impl Into<String>) -> Self {
        Self { kind: "RemotingException".to_string(), message: message.into() }
    }

    /// Java: `new SubCommandException` 语义在 admin 层的等价（命令执行失败）。
    pub fn command(message: impl Into<String>) -> Self {
        Self { kind: "SubCommandException".to_string(), message: message.into() }
    }
}

impl fmt::Display for AdminError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.kind, self.message)
    }
}

impl std::error::Error for AdminError {}

/// Java 各 admin 方法的 `throws ...` 收敛。
pub type AdminResult<T> = Result<T, AdminError>;

// ---------------------------------------------------------------------------
// admin.api —— TrackType / MessageTrack
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.tools.admin.api.TrackType`
///（`admin/api/TrackType.java:20-27`，6 变体原文序）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrackType {
    /// Java: `CONSUMED`。
    Consumed,
    /// Java: `CONSUMED_BUT_FILTERED`。
    ConsumedButFiltered,
    /// Java: `PULL`。
    Pull,
    /// Java: `NOT_CONSUME_YET`。
    NotConsumeYet,
    /// Java: `NOT_ONLINE`。
    NotOnline,
    /// Java: `UNKNOWN`。
    Unknown,
}

impl TrackType {
    /// Java 枚举名串（`name()`），用于展示与行文本。
    pub fn name(self) -> &'static str {
        match self {
            TrackType::Consumed => "CONSUMED",
            TrackType::ConsumedButFiltered => "CONSUMED_BUT_FILTERED",
            TrackType::Pull => "PULL",
            TrackType::NotConsumeYet => "NOT_CONSUME_YET",
            TrackType::NotOnline => "NOT_ONLINE",
            TrackType::Unknown => "UNKNOWN",
        }
    }
}

impl fmt::Display for TrackType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Java: `org.apache.rocketmq.tools.admin.api.MessageTrack`
///（`admin/api/MessageTrack.java:21-23`：`consumerGroup/trackType/exceptionDesc` 三字段）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageTrack {
    /// Java: `consumerGroup`。
    pub consumer_group: String,
    /// Java: `trackType`。
    pub track_type: TrackType,
    /// Java: `exceptionDesc`。
    pub exception_desc: String,
}

impl MessageTrack {
    /// Java: 空构造 + setter 序列的 Rust 等价。
    pub fn new(
        consumer_group: impl Into<String>,
        track_type: TrackType,
        exception_desc: impl Into<String>,
    ) -> Self {
        Self {
            consumer_group: consumer_group.into(),
            track_type,
            exception_desc: exception_desc.into(),
        }
    }
}

impl fmt::Display for MessageTrack {
    /// Java: `MessageTrack.java:50-53` 的 `toString`：
    /// `"MessageTrack [consumerGroup=" + ... + ", trackType=" + ... + ", exceptionDesc=" + ... + "]"`。
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MessageTrack [consumerGroup={}, trackType={}, exceptionDesc={}]",
            self.consumer_group, self.track_type, self.exception_desc
        )
    }
}

// ---------------------------------------------------------------------------
// admin 回包体（Java 在 common 包；此处建模 tools 视角所需的最小字段集）
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.common.admin.OffsetWrapper`
///（`brokerOffset/consumerOffset/lastTimestamp`；`ConsumeStats` 值类型）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OffsetWrapper {
    /// Java: `brokerOffset`。
    pub broker_offset: i64,
    /// Java: `consumerOffset`。
    pub consumer_offset: i64,
    /// Java: `lastTimestamp`。
    pub last_timestamp: i64,
}

/// Java: `org.apache.rocketmq.common.admin.ConsumeStats`
///（`offsetTable: Map<MessageQueue, OffsetWrapper>` + `consumeTps`）。
#[derive(Debug, Clone, Default)]
pub struct ConsumeStats {
    /// Java: `offsetTable`（BTreeMap：`MessageQueue: Ord`，D2 约定）。
    pub offset_table: BTreeMap<MessageQueue, OffsetWrapper>,
    /// Java: `consumeTps`。
    pub consume_tps: f64,
}

impl ConsumeStats {
    /// Java: `ConsumeStats#computeTotalDiff` —— 逐项 `brokerOffset - consumerOffset`
    /// 求和（含负项；调用方 `< 0 → 0` 箝位，见 `StatsAllSubCommand`）。
    pub fn compute_total_diff(&self) -> i64 {
        let mut diff_total: i64 = 0;
        // 空集合守卫优先（D2/D4 经验）：空表直接回 0。
        if self.offset_table.is_empty() {
            return 0;
        }
        for ow in self.offset_table.values() {
            // Java 长回绕语义（D3 经验）：wrapping 加减。
            diff_total = diff_total.wrapping_add(ow.broker_offset.wrapping_sub(ow.consumer_offset));
        }
        diff_total
    }
}

/// Java: `org.apache.rocketmq.common.admin.TopicOffset`
///（`TopicStatsTable` 值类型：`minOffset/maxOffset/lastUpdateTimestamp`）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TopicOffset {
    /// Java: `minOffset`。
    pub min_offset: i64,
    /// Java: `maxOffset`。
    pub max_offset: i64,
    /// Java: `lastUpdateTimestamp`。
    pub last_update_timestamp: i64,
}

/// Java: `org.apache.rocketmq.common.admin.TopicStatsTable`
///（`offsetTable: Map<MessageQueue, TopicOffset>`）。
#[derive(Debug, Clone, Default)]
pub struct TopicStatsTable {
    /// Java: `offsetTable`（BTreeMap：`MessageQueue: Ord`）。
    pub offset_table: BTreeMap<MessageQueue, TopicOffset>,
}

/// Java: `org.apache.rocketmq.common.protocol.body.ClusterInfo`
///（`brokerAddrTable: brokerName → BrokerData`，`clusterAddrTable: cluster → brokerNames`）。
#[derive(Debug, Clone, Default)]
pub struct ClusterInfo {
    /// Java: `brokerAddrTable`。
    pub broker_addr_table: BTreeMap<String, BrokerData>,
    /// Java: `clusterAddrTable`。
    pub cluster_addr_table: BTreeMap<String, BTreeSet<String>>,
}

/// Java: `org.apache.rocketmq.common.protocol.body.KVTable`
///（`table: Map<String, String>`）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KVTable {
    /// Java: `table`。
    pub table: BTreeMap<String, String>,
}

/// Java: `org.apache.rocketmq.common.protocol.body.Connection`
///（`ConsumerConnection.connectionSet` 元素：`clientId/clientAddr/version/...` 最小集）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Connection {
    /// Java: `clientId`。
    pub client_id: String,
    /// Java: `clientAddr`。
    pub client_addr: String,
    /// Java: `version`（`MQVersion.Version` 序数；`MonitorService` 以 `< V3_1_8_SNAPSHOT` 跳过）。
    pub version: i32,
}

/// Java: `org.apache.rocketmq.common.protocol.body.ConsumerConnection`
///（`connectionSet` + `consumeType/messageModel/consumeFromWhere` 最小集）。
#[derive(Debug, Clone, Default)]
pub struct ConsumerConnection {
    /// Java: `connectionSet`。
    pub connection_set: Vec<Connection>,
    /// Java: `consumeType` 名串。
    pub consume_type: String,
    /// Java: `messageModel` 名串。
    pub message_model: String,
}

/// Java: `org.apache.rocketmq.common.protocol.body.ProducerConnection`
///（`connectionSet` 最小集）。
#[derive(Debug, Clone, Default)]
pub struct ProducerConnection {
    /// Java: `connectionSet`。
    pub connection_set: Vec<Connection>,
}

/// Java: `org.apache.rocketmq.common.protocol.body.BrokerStatsItem`
///（`BrokerStatsItem.java:20-48`：`sum/tps/avgpt`，无 times）。
///
/// 与 `common::stats::StatsSnapshot`（`common/stats/StatsSnapshot.java`：
/// `sum/tps/avgpt/times`，stats 计算面内部类型）同名不同体，故分开建模；
/// Java 侧 `BrokerStatsData` 三成员即本类型。
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct BrokerStatsItem {
    /// Java: `sum`。
    pub sum: i64,
    /// Java: `tps`。
    pub tps: f64,
    /// Java: `avgpt`。
    pub avgpt: f64,
}

/// Java: `org.apache.rocketmq.common.protocol.body.BrokerStatsData`
///（`statsMinute/statsHour/statsDay`）。
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct BrokerStatsData {
    /// Java: `statsMinute`。
    pub stats_minute: BrokerStatsItem,
    /// Java: `statsHour`。
    pub stats_hour: BrokerStatsItem,
    /// Java: `statsDay`。
    pub stats_day: BrokerStatsItem,
}

/// Java: `org.apache.rocketmq.common.protocol.body.ConsumeStatsList`
///（broker 侧 `fetchConsumeStatsInBroker` 回包：`brokerAddr + consumeStatsList`）。
#[derive(Debug, Clone, Default)]
pub struct ConsumeStatsList {
    /// Java: `brokerAddr`。
    pub broker_addr: String,
    /// Java: `consumeStatsList`。
    pub consume_stats_list: Vec<ConsumeStats>,
}

/// Java: `org.apache.rocketmq.common.protocol.body.QueueTimeSpan`
///（`minTimeStamp/maxTimeStamp/consumeTimeSpan` + `messageQueue`）。
#[derive(Debug, Clone, Default)]
pub struct QueueTimeSpan {
    /// Java: `messageQueue`。
    pub message_queue: Option<MessageQueue>,
    /// Java: `minTimeStamp`。
    pub min_time_stamp: i64,
    /// Java: `maxTimeStamp`。
    pub max_time_stamp: i64,
    /// Java: `consumeTimeSpan`。
    pub consume_time_span: i64,
}

/// Java: `org.apache.rocketmq.common.protocol.body.SubscriptionGroupWrapper`
///（`subscriptionGroupTable + dataVersion` 最小集）。
#[derive(Debug, Clone, Default)]
pub struct SubscriptionGroupWrapper {
    /// Java: `subscriptionGroupTable`。
    pub subscription_group_table: BTreeMap<String, SubscriptionGroupConfig>,
}

/// Java: `org.apache.rocketmq.common.protocol.body.TopicConfigSerializeWrapper`
///（`topicConfigTable + dataVersion` 最小集）。
#[derive(Debug, Clone, Default)]
pub struct TopicConfigSerializeWrapper {
    /// Java: `topicConfigTable`。
    pub topic_config_table: BTreeMap<String, TopicConfig>,
}

/// Java: `org.apache.rocketmq.common.protocol.body.QueryConsumeQueueResponseBody`
///（`minOffset/maxOffset + messageIds` 最小集）。
#[derive(Debug, Clone, Default)]
pub struct QueryConsumeQueueResponseBody {
    /// Java: `minOffset`。
    pub min_offset: i64,
    /// Java: `maxOffset`。
    pub max_offset: i64,
    /// Java: `messageIds` 列表（`queryCq` 展示用）。
    pub message_ids: Vec<String>,
}

/// Java: `org.apache.rocketmq.common.protocol.body.ClusterAclVersionInfo`
///（`brokerAddr → aclConfigDataVersion` 最小集；`clusterAclConfigVersion` 命令展示用）。
#[derive(Debug, Clone, Default)]
pub struct ClusterAclVersionInfo {
    /// Java: `clusterAclVersionInfo: Map<String, String>`（broker → 版本串）。
    pub versions: BTreeMap<String, String>,
}

/// Java: `org.apache.rocketmq.common.AclConfig`（`getAccessConfig` 回包最小集）。
#[derive(Debug, Clone, Default)]
pub struct AclConfig {
    /// Java: `globalWhiteRemoteAddresses`。
    pub global_white_remote_addresses: Vec<String>,
    /// Java: `plainAccessConfigs`（每项 accessKey → 明细行的最小键值形态）。
    pub plain_access_configs: BTreeMap<String, BTreeMap<String, String>>,
}

/// Java: `org.apache.rocketmq.common.PlainAccessConfig`
///（`updateAclConfig` 上行参数最小集）。
#[derive(Debug, Clone, Default)]
pub struct PlainAccessConfig {
    /// Java: `accessKey`。
    pub access_key: String,
    /// Java: `secretKey`。
    pub secret_key: String,
    /// Java: `whiteRemoteAddress`。
    pub white_remote_address: String,
    /// Java: `admin`。
    pub admin: bool,
    /// Java: `defaultTopicPerm`。
    pub default_topic_perm: i32,
    /// Java: `defaultGroupPerm`。
    pub default_group_perm: i32,
    /// Java: `topicPerms`。
    pub topic_perms: Vec<String>,
    /// Java: `groupPerms`。
    pub group_perms: Vec<String>,
}

/// Java: `org.apache.rocketmq.client.QueryResult`
///（`indexLastUpdateTimestamp + messageMap: MessageQueue → List<MessageExt>` 最小集）。
#[derive(Debug, Clone, Default)]
pub struct QueryResult {
    /// Java: `indexLastUpdateTimestamp`。
    pub index_last_update_timestamp: i64,
    /// Java: `messageMap`（BTreeMap：`MessageQueue: Ord`）。
    pub message_map: BTreeMap<MessageQueue, Vec<MessageExt>>,
}

/// Java: `org.apache.rocketmq.common.protocol.topic.OffsetMovedEvent`
///（`OffsetMovedEvent.java:23-30`：`consumerGroup: String / messageQueue:
/// MessageQueue / offsetRequest: long / offsetNew: long`；`extends
/// RemotingSerializable` → JSON 序列化投影见包注）。
/// `toString`（:44-48）形如
/// `OffsetMovedEvent [consumerGroup=..., messageQueue=..., offsetRequest=..., offsetNew=...]`
///（`MessageQueue.toString` 为 `topic@brokerName` 前缀队列簇）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OffsetMovedEvent {
    /// Java: `consumerGroup`。
    pub consumer_group: String,
    /// Java: `messageQueue`（`MessageQueue`：topic/brokerName/queueId 三元组）。
    pub message_queue: MessageQueue,
    /// Java: `offsetRequest`。
    pub offset_request: i64,
    /// Java: `offsetNew`。
    pub offset_new: i64,
}

// ---------------------------------------------------------------------------
// MQAdminExt trait —— 对齐 admin/MQAdminExt.java:60-298
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.tools.admin.MQAdminExt`
///（`admin/MQAdminExt.java:60-298`；含 `MQAdmin` 父接口的 8 个管理查询方法）。
///
/// 逐方法行号（tag 内）：见各方法文档。
pub trait MQAdminExt {
    // -- MQAdmin 父接口（client 包）--

    /// `DefaultMQAdminExt.java` 委托 `createTopic(key, newTopic, queueNum)`。
    fn create_topic(&self, key: &str, new_topic: &str, queue_num: i32) -> AdminResult<()>;

    /// `DefaultMQAdminExt.java` 委托 `createTopic(key, newTopic, queueNum, topicSysFlag)`。
    fn create_topic_with_sys_flag(
        &self,
        key: &str,
        new_topic: &str,
        queue_num: i32,
        topic_sys_flag: i32,
    ) -> AdminResult<()>;

    /// `DefaultMQAdminExt.java` 委托 `searchOffset(mq, timestamp)`。
    fn search_offset(&self, mq: &MessageQueue, timestamp: i64) -> AdminResult<i64>;

    /// `DefaultMQAdminExt.java` 委托 `maxOffset(mq)`。
    fn max_offset(&self, mq: &MessageQueue) -> AdminResult<i64>;

    /// `DefaultMQAdminExt.java` 委托 `minOffset(mq)`。
    fn min_offset(&self, mq: &MessageQueue) -> AdminResult<i64>;

    /// `DefaultMQAdminExt.java` 委托 `earliestMsgStoreTime(mq)`。
    fn earliest_msg_store_time(&self, mq: &MessageQueue) -> AdminResult<i64>;

    /// `DefaultMQAdminExt.java` 委托 `viewMessage(offsetMsgId)`。
    fn view_message(&self, offset_msg_id: &str) -> AdminResult<MessageExt>;

    /// `DefaultMQAdminExt.java` 委托 `queryMessage(topic, key, maxNum, begin, end)`。
    fn query_message(
        &self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin: i64,
        end: i64,
    ) -> AdminResult<QueryResult>;

    /// `DefaultMQAdminExt.java` 委托 `queryMessageByUniqKey(topic, key, maxNum, begin, end)`。
    fn query_message_by_uniq_key(
        &self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin: i64,
        end: i64,
    ) -> AdminResult<QueryResult>;

    // -- MQAdminExt.java:60-298 --

    /// Java: `MQAdminExt.java:60` `start()`。
    fn start(&mut self) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:62` `shutdown()`。
    fn shutdown(&mut self);

    /// Java: `MQAdminExt.java:64` `updateBrokerConfig(brokerAddr, properties)`。
    fn update_broker_config(
        &self,
        broker_addr: &str,
        properties: &[(String, String)],
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:67` `getBrokerConfig(brokerAddr)`。
    fn get_broker_config(&self, broker_addr: &str) -> AdminResult<BTreeMap<String, String>>;

    /// Java: `MQAdminExt.java:70` `createAndUpdateTopicConfig(addr, config)`。
    fn create_and_update_topic_config(
        &self,
        addr: &str,
        config: &TopicConfig,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:74` `createAndUpdatePlainAccessConfig(addr, plainAccessConfig)`。
    fn create_and_update_plain_access_config(
        &self,
        addr: &str,
        config: &PlainAccessConfig,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:77` `deletePlainAccessConfig(addr, accessKey)`。
    fn delete_plain_access_config(&self, addr: &str, access_key: &str) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:80` `updateGlobalWhiteAddrConfig(addr, globalWhiteAddrs)`。
    fn update_global_white_addr_config(
        &self,
        addr: &str,
        global_white_addrs: &str,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:83` `examineBrokerClusterAclVersionInfo(addr)`。
    fn examine_broker_cluster_acl_version_info(
        &self,
        addr: &str,
    ) -> AdminResult<ClusterAclVersionInfo>;

    /// Java: `MQAdminExt.java:86` `examineBrokerClusterAclConfig(addr)`。
    fn examine_broker_cluster_acl_config(&self, addr: &str) -> AdminResult<AclConfig>;

    /// Java: `MQAdminExt.java:89` `createAndUpdateSubscriptionGroupConfig(addr, config)`。
    fn create_and_update_subscription_group_config(
        &self,
        addr: &str,
        config: &SubscriptionGroupConfig,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:93` `examineSubscriptionGroupConfig(addr, group)`。
    fn examine_subscription_group_config(
        &self,
        addr: &str,
        group: &str,
    ) -> AdminResult<SubscriptionGroupConfig>;

    /// Java: `MQAdminExt.java:95` `examineTopicConfig(addr, topic)`。
    fn examine_topic_config(&self, addr: &str, topic: &str) -> AdminResult<TopicConfig>;

    /// Java: `MQAdminExt.java:97` `examineTopicStats(topic)`。
    fn examine_topic_stats(&self, topic: &str) -> AdminResult<TopicStatsTable>;

    /// Java: `MQAdminExt.java:101` `fetchAllTopicList()`。
    fn fetch_all_topic_list(&self) -> AdminResult<TopicList>;

    /// Java: `MQAdminExt.java:103` `fetchTopicsByCLuster(clusterName)`。
    fn fetch_topics_by_cluster(&self, cluster_name: &str) -> AdminResult<TopicList>;

    /// Java: `MQAdminExt.java:106` `fetchBrokerRuntimeStats(brokerAddr)`。
    fn fetch_broker_runtime_stats(&self, broker_addr: &str) -> AdminResult<KVTable>;

    /// Java: `MQAdminExt.java:110` `examineConsumeStats(consumerGroup)`。
    fn examine_consume_stats(&self, consumer_group: &str) -> AdminResult<ConsumeStats>;

    /// Java: `MQAdminExt.java:114` `examineConsumeStats(consumerGroup, topic)`。
    fn examine_consume_stats_by_topic(
        &self,
        consumer_group: &str,
        topic: &str,
    ) -> AdminResult<ConsumeStats>;

    /// Java: `MQAdminExt.java:118` `examineBrokerClusterInfo()`。
    fn examine_broker_cluster_info(&self) -> AdminResult<ClusterInfo>;

    /// Java: `MQAdminExt.java:121` `examineTopicRouteInfo(topic)`。
    fn examine_topic_route_info(&self, topic: &str) -> AdminResult<TopicRouteData>;

    /// Java: `MQAdminExt.java:124` `examineConsumerConnectionInfo(consumerGroup)`。
    fn examine_consumer_connection_info(
        &self,
        consumer_group: &str,
    ) -> AdminResult<ConsumerConnection>;

    /// Java: `MQAdminExt.java:128` `examineProducerConnectionInfo(producerGroup, topic)`。
    fn examine_producer_connection_info(
        &self,
        producer_group: &str,
        topic: &str,
    ) -> AdminResult<ProducerConnection>;

    /// Java: `MQAdminExt.java:132` `getNameServerAddressList()`。
    fn get_name_server_address_list(&self) -> Vec<String>;

    /// Java: `MQAdminExt.java:134` `wipeWritePermOfBroker(namesrvAddr, brokerName)`。
    fn wipe_write_perm_of_broker(
        &self,
        namesrv_addr: &str,
        broker_name: &str,
    ) -> AdminResult<i32>;

    /// Java: `MQAdminExt.java:137` `addWritePermOfBroker(namesrvAddr, brokerName)`。
    fn add_write_perm_of_broker(
        &self,
        namesrv_addr: &str,
        broker_name: &str,
    ) -> AdminResult<i32>;

    /// Java: `MQAdminExt.java:140` `putKVConfig(namespace, key, value)`。
    fn put_kv_config(&self, namespace: &str, key: &str, value: &str);

    /// Java: `MQAdminExt.java:142` `getKVConfig(namespace, key)`。
    fn get_kv_config(&self, namespace: &str, key: &str) -> AdminResult<String>;

    /// Java: `MQAdminExt.java:145` `getKVListByNamespace(namespace)`。
    fn get_kv_list_by_namespace(&self, namespace: &str) -> AdminResult<KVTable>;

    /// Java: `MQAdminExt.java:148` `deleteTopicInBroker(addrs, topic)`。
    fn delete_topic_in_broker(&self, addrs: &HashSet<String>, topic: &str) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:151` `deleteTopicInNameServer(addrs, topic)`。
    fn delete_topic_in_name_server(
        &self,
        addrs: &HashSet<String>,
        topic: &str,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:155` `deleteSubscriptionGroup(addr, groupName)`。
    fn delete_subscription_group(&self, addr: &str, group_name: &str) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:158` `deleteSubscriptionGroup(addr, groupName, removeOffset)`。
    fn delete_subscription_group_with_offset(
        &self,
        addr: &str,
        group_name: &str,
        remove_offset: bool,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:161` `createAndUpdateKvConfig(namespace, key, value)`。
    fn create_and_update_kv_config(
        &self,
        namespace: &str,
        key: &str,
        value: &str,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:165` `deleteKvConfig(namespace, key)`。
    fn delete_kv_config(&self, namespace: &str, key: &str) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:168` `resetOffsetByTimestampOld(consumerGroup, topic, timestamp, force)`。
    fn reset_offset_by_timestamp_old(
        &self,
        consumer_group: &str,
        topic: &str,
        timestamp: i64,
        force: bool,
    ) -> AdminResult<Vec<RollbackStats>>;

    /// Java: `MQAdminExt.java:171` `resetOffsetByTimestamp(topic, group, timestamp, isForce)`。
    fn reset_offset_by_timestamp(
        &self,
        topic: &str,
        group: &str,
        timestamp: i64,
        is_force: bool,
    ) -> AdminResult<BTreeMap<MessageQueue, i64>>;

    /// Java: `MQAdminExt.java:174` `resetOffsetNew(consumerGroup, topic, timestamp)`。
    fn reset_offset_new(
        &self,
        consumer_group: &str,
        topic: &str,
        timestamp: i64,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:177` `getConsumeStatus(topic, group, clientAddr)`。
    fn get_consume_status(
        &self,
        topic: &str,
        group: &str,
        client_addr: &str,
    ) -> AdminResult<BTreeMap<String, BTreeMap<MessageQueue, i64>>>;

    /// Java: `MQAdminExt.java:181` `createOrUpdateOrderConf(key, value, isCluster)`。
    fn create_or_update_order_conf(
        &self,
        key: &str,
        value: &str,
        is_cluster: bool,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:185` `queryTopicConsumeByWho(topic)`。
    fn query_topic_consume_by_who(&self, topic: &str) -> AdminResult<GroupList>;

    /// Java: `MQAdminExt.java:188` `queryConsumeTimeSpan(topic, group)`。
    fn query_consume_time_span(
        &self,
        topic: &str,
        group: &str,
    ) -> AdminResult<Vec<QueueTimeSpan>>;

    /// Java: `MQAdminExt.java:192` `cleanExpiredConsumerQueue(cluster)`。
    fn clean_expired_consumer_queue(&self, cluster: &str) -> AdminResult<bool>;

    /// Java: `MQAdminExt.java:195` `cleanExpiredConsumerQueueByAddr(addr)`。
    fn clean_expired_consumer_queue_by_addr(&self, addr: &str) -> AdminResult<bool>;

    /// Java: `MQAdminExt.java:198` `cleanUnusedTopic(cluster)`。
    fn clean_unused_topic(&self, cluster: &str) -> AdminResult<bool>;

    /// Java: `MQAdminExt.java:201` `cleanUnusedTopicByAddr(addr)`。
    fn clean_unused_topic_by_addr(&self, addr: &str) -> AdminResult<bool>;

    /// Java: `MQAdminExt.java:204` `getConsumerRunningInfo(consumerGroup, clientId, jstack)`。
    fn get_consumer_running_info(
        &self,
        consumer_group: &str,
        client_id: &str,
        jstack: bool,
    ) -> AdminResult<ConsumerRunningInfo>;

    /// Java: `MQAdminExt.java:207` `consumeMessageDirectly(consumerGroup, clientId, msgId)`。
    fn consume_message_directly(
        &self,
        consumer_group: &str,
        client_id: &str,
        msg_id: &str,
    ) -> AdminResult<ConsumeMessageDirectlyResult>;

    /// Java: `MQAdminExt.java:211` `consumeMessageDirectly(consumerGroup, clientId, topic, msgId)`。
    fn consume_message_directly_by_topic(
        &self,
        consumer_group: &str,
        client_id: &str,
        topic: &str,
        msg_id: &str,
    ) -> AdminResult<ConsumeMessageDirectlyResult>;

    /// Java: `MQAdminExt.java:216` `messageTrackDetail(msg)`。
    fn message_track_detail(&self, msg: &MessageExt) -> AdminResult<Vec<MessageTrack>>;

    /// Java: `MQAdminExt.java:220` `cloneGroupOffset(srcGroup, destGroup, topic, isOffline)`。
    fn clone_group_offset(
        &self,
        src_group: &str,
        dest_group: &str,
        topic: &str,
        is_offline: bool,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:223` `viewBrokerStatsData(brokerAddr, statsName, statsKey)`。
    fn view_broker_stats_data(
        &self,
        broker_addr: &str,
        stats_name: &str,
        stats_key: &str,
    ) -> AdminResult<BrokerStatsData>;

    /// Java: `MQAdminExt.java:227` `getClusterList(topic)`。
    fn get_cluster_list(&self, topic: &str) -> AdminResult<HashSet<String>>;

    /// Java: `MQAdminExt.java:230` `fetchConsumeStatsInBroker(brokerAddr, isOrder, timeoutMillis)`。
    fn fetch_consume_stats_in_broker(
        &self,
        broker_addr: &str,
        is_order: bool,
        timeout_millis: i64,
    ) -> AdminResult<ConsumeStatsList>;

    /// Java: `MQAdminExt.java:234` `getTopicClusterList(topic)`。
    fn get_topic_cluster_list(&self, topic: &str) -> AdminResult<HashSet<String>>;

    /// Java: `MQAdminExt.java:237` `getAllSubscriptionGroup(brokerAddr, timeoutMillis)`。
    fn get_all_subscription_group(
        &self,
        broker_addr: &str,
        timeout_millis: i64,
    ) -> AdminResult<SubscriptionGroupWrapper>;

    /// Java: `MQAdminExt.java:241` `getUserSubscriptionGroup(brokerAddr, timeoutMillis)`。
    fn get_user_subscription_group(
        &self,
        broker_addr: &str,
        timeout_millis: i64,
    ) -> AdminResult<SubscriptionGroupWrapper>;

    /// Java: `MQAdminExt.java:245` `getAllTopicConfig(brokerAddr, timeoutMillis)`。
    fn get_all_topic_config(
        &self,
        broker_addr: &str,
        timeout_millis: i64,
    ) -> AdminResult<TopicConfigSerializeWrapper>;

    /// Java: `MQAdminExt.java:249` `getUserTopicConfig(brokerAddr, specialTopic, timeoutMillis)`。
    fn get_user_topic_config(
        &self,
        broker_addr: &str,
        special_topic: bool,
        timeout_millis: i64,
    ) -> AdminResult<TopicConfigSerializeWrapper>;

    /// Java: `MQAdminExt.java:253` `updateConsumeOffset(brokerAddr, consumeGroup, mq, offset)`。
    fn update_consume_offset(
        &self,
        broker_addr: &str,
        consume_group: &str,
        mq: &MessageQueue,
        offset: i64,
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:263` `updateNameServerConfig(properties, nameServers)`。
    fn update_name_server_config(
        &self,
        properties: &[(String, String)],
        name_servers: &[String],
    ) -> AdminResult<()>;

    /// Java: `MQAdminExt.java:276` `getNameServerConfig(nameServers)`。
    fn get_name_server_config(
        &self,
        name_servers: &[String],
    ) -> AdminResult<BTreeMap<String, BTreeMap<String, String>>>;

    /// Java: `MQAdminExt.java:290` `queryConsumeQueue(brokerAddr, topic, queueId, index, count, consumerGroup)`。
    fn query_consume_queue(
        &self,
        broker_addr: &str,
        topic: &str,
        queue_id: i32,
        index: i64,
        count: i32,
        consumer_group: &str,
    ) -> AdminResult<QueryConsumeQueueResponseBody>;

    /// Java: `MQAdminExt.java:295` `resumeCheckHalfMessage(msgId)`。
    fn resume_check_half_message(&self, msg_id: &str) -> AdminResult<bool>;

    /// Java: `MQAdminExt.java:298` `resumeCheckHalfMessage(topic, msgId)`。
    fn resume_check_half_message_by_topic(
        &self,
        topic: &str,
        msg_id: &str,
    ) -> AdminResult<bool>;
}

// ---------------------------------------------------------------------------
// DefaultMQAdminExtImpl —— 调用方驱动的内存实现
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.tools.admin.DefaultMQAdminExtImpl`
///（`admin/DefaultMQAdminExtImpl.java:92-182`：`ServiceState` 状态机 +
/// `SYSTEM_GROUP_SET` 13 系统组 + `timeoutMillis` 默认 20000）。
///
/// 通道偏差：Java 版每个方法经 `MQClientInstance.invokeSync` 发 remoting 请求；
/// 此处为内存表实现（键=地址/组/主题），由调用方装配；`start()` 仅翻转服务状态
/// （`CREATE_JUST → RUNNING`，重复 start 报 `MQClientException`，对齐 131-163 行），
/// `shutdown()` 仅翻转状态（对齐 166-182 行）。
#[derive(Debug, Default)]
pub struct DefaultMQAdminExtImpl {
    /// Java: `ServiceState serviceState`（`CREATE_JUST → RUNNING → SHUTDOWN_ALREADY`）。
    started: Mutex<bool>,
    /// Java: `timeoutMillis`（Impl 侧默认 20000，`DefaultMQAdminExtImpl.java:99`）。
    pub timeout_millis: i64,
    /// namesrv 地址表（`getNameServerAddressList` 数据源）。
    pub namesrv_addrs: Mutex<Vec<String>>,
    /// broker 配置表：addr → (key → value)。
    pub broker_configs: Mutex<BTreeMap<String, BTreeMap<String, String>>>,
    /// topic 配置表：topic → config（`createAndUpdateTopicConfig/examineTopicConfig` 数据源）。
    pub topic_configs: Mutex<BTreeMap<String, TopicConfig>>,
    /// 订阅组表：group → config。
    pub subscription_groups: Mutex<BTreeMap<String, SubscriptionGroupConfig>>,
    /// KV 表：namespace → (key → value)。
    pub kv_table: Mutex<BTreeMap<String, BTreeMap<String, String>>>,
    /// 消费位点表：(group, topic) → (mq → offset)。
    pub consume_offsets: Mutex<BTreeMap<(String, String), BTreeMap<MessageQueue, i64>>>,
    /// 集群信息快照（调用方装配；`examineBrokerClusterInfo/CommandUtil` 数据源）。
    pub cluster_info: Mutex<ClusterInfo>,
    /// ACL 明细表：addr → config。
    pub acl_configs: Mutex<BTreeMap<String, AclConfig>>,
    /// 全局白名单表：addr → addrs。
    pub global_white_addrs: Mutex<BTreeMap<String, String>>,
    /// namesrv 配置表（`updateNameServerConfig/getNameServerConfig` 数据源）。
    pub namesrv_configs: Mutex<BTreeMap<String, String>>,
    /// orderConf 表（`createOrUpdateOrderConf` 数据源）。
    pub order_confs: Mutex<BTreeMap<String, String>>,
}

impl DefaultMQAdminExtImpl {
    /// Java: `new DefaultMQAdminExtImpl(defaultMQAdminExt, rpcHook, timeoutMillis)`
    ///（`DefaultMQAdminExtImpl.java:124-128`；双参重载 :120-122）。
    pub fn new(timeout_millis: i64) -> Self {
        Self { timeout_millis, ..Self::default() }
    }

    /// Java `SYSTEM_GROUP_SET`（`DefaultMQAdminExtImpl.java:102-118`，13 系统组）。
    ///
    /// 派生链：`MixAll` 13 常量（MONITOR_CONSUMER_GROUP=`__MONITOR_CONSUMER` MixAll.java:63、
    /// SELF_TEST_P/C_GROUP MixAll.java:65-66、ONS_HTTP_PROXY_GROUP=`CID_ONS-HTTP-PROXY`
    /// MixAll.java:67）；此处取字面（`mix_all` 未建模全部），逐项与 Java static 块一致。
    pub fn is_system_group(group: &str) -> bool {
        matches!(
            group,
            "DEFAULT_CONSUMER"
                | "DEFAULT_PRODUCER"
                | "TOOLS_CONSUMER"
                | "FILTERSRV_CONSUMER"
                | "__MONITOR_CONSUMER"
                | "CLIENT_INNER_PRODUCER"
                | "SELF_TEST_P_GROUP"
                | "SELF_TEST_C_GROUP"
                | "CID_ONS-HTTP-PROXY"
                | "CID_ONSAPI_PERMISSION"
                | "CID_ONSAPI_OWNER"
                | "CID_ONSAPI_PULL"
                | "CID_RMQ_SYS_TRANS"
        )
    }

    /// 守卫：未 `start()` 的调用报 `MQClientException`（对齐 Impl 侧各方法的实例隐含前置）。
    fn require_started(&self) -> AdminResult<()> {
        if *self.started.lock().unwrap() {
            Ok(())
        } else {
            Err(AdminError::client(
                "The AdminExt service state not OK, maybe not started",
            ))
        }
    }
}

impl MQAdminExt for DefaultMQAdminExtImpl {
    fn create_topic(&self, key: &str, new_topic: &str, queue_num: i32) -> AdminResult<()> {
        self.create_topic_with_sys_flag(key, new_topic, queue_num, 0)
    }

    fn create_topic_with_sys_flag(
        &self,
        _key: &str,
        new_topic: &str,
        queue_num: i32,
        topic_sys_flag: i32,
    ) -> AdminResult<()> {
        self.require_started()?;
        let mut table = self.topic_configs.lock().unwrap();
        // 空集合守卫优先：queueNum 非正 → 默认 4（Java 侧由 broker 侧校验；此处保底）。
        let qn = if queue_num <= 0 { 4 } else { queue_num };
        table
            .entry(new_topic.to_string())
            .or_insert_with(|| TopicConfig::new(new_topic))
            .read_queue_nums = qn;
        if let Some(cfg) = table.get_mut(new_topic) {
            cfg.write_queue_nums = qn;
            cfg.topic_sys_flag = topic_sys_flag;
        }
        Ok(())
    }

    fn search_offset(&self, _mq: &MessageQueue, timestamp: i64) -> AdminResult<i64> {
        self.require_started()?;
        // 内存实现无 commitlog 时间索引：回传时间戳本身（调用方覆盖）。
        Ok(timestamp)
    }

    fn max_offset(&self, _mq: &MessageQueue) -> AdminResult<i64> {
        self.require_started()?;
        Ok(0)
    }

    fn min_offset(&self, _mq: &MessageQueue) -> AdminResult<i64> {
        self.require_started()?;
        Ok(0)
    }

    fn earliest_msg_store_time(&self, _mq: &MessageQueue) -> AdminResult<i64> {
        self.require_started()?;
        Ok(0)
    }

    fn view_message(&self, offset_msg_id: &str) -> AdminResult<MessageExt> {
        self.require_started()?;
        if offset_msg_id.is_empty() {
            return Err(AdminError::client("offsetMsgId is blank"));
        }
        Err(AdminError::remoting("no message store attached"))
    }

    fn query_message(
        &self,
        _topic: &str,
        _key: &str,
        _max_num: i32,
        _begin: i64,
        _end: i64,
    ) -> AdminResult<QueryResult> {
        self.require_started()?;
        Ok(QueryResult::default())
    }

    fn query_message_by_uniq_key(
        &self,
        _topic: &str,
        _key: &str,
        _max_num: i32,
        _begin: i64,
        _end: i64,
    ) -> AdminResult<QueryResult> {
        self.require_started()?;
        Ok(QueryResult::default())
    }

    fn start(&mut self) -> AdminResult<()> {
        // 对齐 DefaultMQAdminExtImpl.java:131-163：CREATE_JUST → RUNNING；
        // 重复 start 报 MQClientException。
        let mut started = self.started.lock().unwrap();
        if *started {
            return Err(AdminError::client(
                "The AdminExt service state not OK, maybe started once, RUNNING",
            ));
        }
        *started = true;
        Ok(())
    }

    fn shutdown(&mut self) {
        // 对齐 DefaultMQAdminExtImpl.java:166-182：RUNNING → SHUTDOWN_ALREADY；
        // CREATE_JUST 下空操作（此处统一置 false，幂等）。
        *self.started.lock().unwrap() = false;
    }

    fn update_broker_config(
        &self,
        broker_addr: &str,
        properties: &[(String, String)],
    ) -> AdminResult<()> {
        self.require_started()?;
        let mut table = self.broker_configs.lock().unwrap();
        let entry = table.entry(broker_addr.to_string()).or_default();
        for (k, v) in properties {
            entry.insert(k.clone(), v.clone());
        }
        Ok(())
    }

    fn get_broker_config(&self, broker_addr: &str) -> AdminResult<BTreeMap<String, String>> {
        self.require_started()?;
        Ok(self.broker_configs.lock().unwrap().get(broker_addr).cloned().unwrap_or_default())
    }

    fn create_and_update_topic_config(
        &self,
        _addr: &str,
        config: &TopicConfig,
    ) -> AdminResult<()> {
        self.require_started()?;
        self.topic_configs
            .lock()
            .unwrap()
            .insert(config.topic_name.clone(), config.clone());
        Ok(())
    }

    fn create_and_update_plain_access_config(
        &self,
        addr: &str,
        config: &PlainAccessConfig,
    ) -> AdminResult<()> {
        self.require_started()?;
        let mut table = self.acl_configs.lock().unwrap();
        let entry = table.entry(addr.to_string()).or_default();
        let mut row = BTreeMap::new();
        row.insert("secretKey".to_string(), config.secret_key.clone());
        row.insert("whiteRemoteAddress".to_string(), config.white_remote_address.clone());
        row.insert("admin".to_string(), config.admin.to_string());
        row.insert("defaultTopicPerm".to_string(), config.default_topic_perm.to_string());
        row.insert("defaultGroupPerm".to_string(), config.default_group_perm.to_string());
        entry.plain_access_configs.insert(config.access_key.clone(), row);
        Ok(())
    }

    fn delete_plain_access_config(&self, addr: &str, access_key: &str) -> AdminResult<()> {
        self.require_started()?;
        if let Some(cfg) = self.acl_configs.lock().unwrap().get_mut(addr) {
            cfg.plain_access_configs.remove(access_key);
        }
        Ok(())
    }

    fn update_global_white_addr_config(
        &self,
        addr: &str,
        global_white_addrs: &str,
    ) -> AdminResult<()> {
        self.require_started()?;
        self.global_white_addrs
            .lock()
            .unwrap()
            .insert(addr.to_string(), global_white_addrs.to_string());
        Ok(())
    }

    fn examine_broker_cluster_acl_version_info(
        &self,
        addr: &str,
    ) -> AdminResult<ClusterAclVersionInfo> {
        self.require_started()?;
        let mut info = ClusterAclVersionInfo::default();
        // 无版本推进器：恒回写 1（调用方可覆盖装配）。
        info.versions.insert(addr.to_string(), "1".to_string());
        Ok(info)
    }

    fn examine_broker_cluster_acl_config(&self, addr: &str) -> AdminResult<AclConfig> {
        self.require_started()?;
        Ok(self.acl_configs.lock().unwrap().get(addr).cloned().unwrap_or_default())
    }

    fn create_and_update_subscription_group_config(
        &self,
        _addr: &str,
        config: &SubscriptionGroupConfig,
    ) -> AdminResult<()> {
        self.require_started()?;
        self.subscription_groups
            .lock()
            .unwrap()
            .insert(config.group_name.clone(), config.clone());
        Ok(())
    }

    fn examine_subscription_group_config(
        &self,
        _addr: &str,
        group: &str,
    ) -> AdminResult<SubscriptionGroupConfig> {
        self.require_started()?;
        self.subscription_groups
            .lock()
            .unwrap()
            .get(group)
            .cloned()
            .ok_or_else(|| AdminError::client(format!("subscription group [{}] not exist", group)))
    }

    fn examine_topic_config(&self, _addr: &str, topic: &str) -> AdminResult<TopicConfig> {
        self.require_started()?;
        self.topic_configs
            .lock()
            .unwrap()
            .get(topic)
            .cloned()
            .ok_or_else(|| AdminError::client(format!("topic [{}] not exist", topic)))
    }

    fn examine_topic_stats(&self, _topic: &str) -> AdminResult<TopicStatsTable> {
        self.require_started()?;
        Ok(TopicStatsTable::default())
    }

    fn fetch_all_topic_list(&self) -> AdminResult<TopicList> {
        self.require_started()?;
        let topics: Vec<String> =
            self.topic_configs.lock().unwrap().keys().cloned().collect();
        Ok(TopicList { topic_list: topics, broker_addr: String::new() })
    }

    fn fetch_topics_by_cluster(&self, cluster_name: &str) -> AdminResult<TopicList> {
        self.require_started()?;
        let info = self.cluster_info.lock().unwrap();
        // 空集合守卫优先：未知集群回空表（Java 侧抛异常；内存版回空，调用方判别）。
        if !info.cluster_addr_table.contains_key(cluster_name) {
            return Ok(TopicList { topic_list: Vec::new(), broker_addr: String::new() });
        }
        self.fetch_all_topic_list()
    }

    fn fetch_broker_runtime_stats(&self, _broker_addr: &str) -> AdminResult<KVTable> {
        self.require_started()?;
        Ok(KVTable::default())
    }

    fn examine_consume_stats(&self, consumer_group: &str) -> AdminResult<ConsumeStats> {
        self.require_started()?;
        let mut stats = ConsumeStats::default();
        let offsets = self.consume_offsets.lock().unwrap();
        for ((group, _), table) in offsets.iter() {
            if group == consumer_group {
                for (mq, offset) in table {
                    stats.offset_table.insert(
                        mq.clone(),
                        OffsetWrapper {
                            broker_offset: *offset,
                            consumer_offset: *offset,
                            last_timestamp: 0,
                        },
                    );
                }
            }
        }
        Ok(stats)
    }

    fn examine_consume_stats_by_topic(
        &self,
        consumer_group: &str,
        topic: &str,
    ) -> AdminResult<ConsumeStats> {
        self.require_started()?;
        let mut stats = ConsumeStats::default();
        if let Some(table) =
            self.consume_offsets.lock().unwrap().get(&(consumer_group.to_string(), topic.to_string()))
        {
            for (mq, offset) in table {
                stats.offset_table.insert(
                    mq.clone(),
                    OffsetWrapper {
                        broker_offset: *offset,
                        consumer_offset: *offset,
                        last_timestamp: 0,
                    },
                );
            }
        }
        Ok(stats)
    }

    fn examine_broker_cluster_info(&self) -> AdminResult<ClusterInfo> {
        self.require_started()?;
        Ok(self.cluster_info.lock().unwrap().clone())
    }

    fn examine_topic_route_info(&self, _topic: &str) -> AdminResult<TopicRouteData> {
        self.require_started()?;
        Err(AdminError::remoting("no route info in memory admin"))
    }

    fn examine_consumer_connection_info(
        &self,
        _consumer_group: &str,
    ) -> AdminResult<ConsumerConnection> {
        self.require_started()?;
        Ok(ConsumerConnection::default())
    }

    fn examine_producer_connection_info(
        &self,
        _producer_group: &str,
        _topic: &str,
    ) -> AdminResult<ProducerConnection> {
        self.require_started()?;
        Ok(ProducerConnection::default())
    }

    fn get_name_server_address_list(&self) -> Vec<String> {
        self.namesrv_addrs.lock().unwrap().clone()
    }

    fn wipe_write_perm_of_broker(
        &self,
        _namesrv_addr: &str,
        _broker_name: &str,
    ) -> AdminResult<i32> {
        self.require_started()?;
        // Java 回 `wipeTopicCount`；内存版无 namesrv 路由，恒 0。
        Ok(0)
    }

    fn add_write_perm_of_broker(
        &self,
        _namesrv_addr: &str,
        _broker_name: &str,
    ) -> AdminResult<i32> {
        self.require_started()?;
        Ok(0)
    }

    fn put_kv_config(&self, namespace: &str, key: &str, value: &str) {
        // Java putKVConfig 无 throws（内存直写；此处同样不经 started 守卫）。
        self.kv_table
            .lock()
            .unwrap()
            .entry(namespace.to_string())
            .or_default()
            .insert(key.to_string(), value.to_string());
    }

    fn get_kv_config(&self, namespace: &str, key: &str) -> AdminResult<String> {
        self.require_started()?;
        self.kv_table
            .lock()
            .unwrap()
            .get(namespace)
            .and_then(|m| m.get(key))
            .cloned()
            .ok_or_else(|| AdminError::client(format!("kv [{}/{}] not exist", namespace, key)))
    }

    fn get_kv_list_by_namespace(&self, namespace: &str) -> AdminResult<KVTable> {
        self.require_started()?;
        let mut kv = KVTable::default();
        if let Some(m) = self.kv_table.lock().unwrap().get(namespace) {
            kv.table = m.clone();
        }
        Ok(kv)
    }

    fn delete_topic_in_broker(&self, _addrs: &HashSet<String>, topic: &str) -> AdminResult<()> {
        self.require_started()?;
        self.topic_configs.lock().unwrap().remove(topic);
        Ok(())
    }

    fn delete_topic_in_name_server(
        &self,
        _addrs: &HashSet<String>,
        topic: &str,
    ) -> AdminResult<()> {
        self.require_started()?;
        self.topic_configs.lock().unwrap().remove(topic);
        Ok(())
    }

    fn delete_subscription_group(&self, _addr: &str, group_name: &str) -> AdminResult<()> {
        self.require_started()?;
        self.subscription_groups.lock().unwrap().remove(group_name);
        Ok(())
    }

    fn delete_subscription_group_with_offset(
        &self,
        addr: &str,
        group_name: &str,
        _remove_offset: bool,
    ) -> AdminResult<()> {
        // Java: removeOffset 透传 broker；内存版同删组（位点随组键摘除见 clone/reset 路径）。
        self.delete_subscription_group(addr, group_name)
    }

    fn create_and_update_kv_config(
        &self,
        namespace: &str,
        key: &str,
        value: &str,
    ) -> AdminResult<()> {
        self.require_started()?;
        self.put_kv_config(namespace, key, value);
        Ok(())
    }

    fn delete_kv_config(&self, namespace: &str, key: &str) -> AdminResult<()> {
        self.require_started()?;
        if let Some(m) = self.kv_table.lock().unwrap().get_mut(namespace) {
            m.remove(key);
        }
        Ok(())
    }

    fn reset_offset_by_timestamp_old(
        &self,
        _consumer_group: &str,
        _topic: &str,
        _timestamp: i64,
        _force: bool,
    ) -> AdminResult<Vec<RollbackStats>> {
        self.require_started()?;
        Ok(Vec::new())
    }

    fn reset_offset_by_timestamp(
        &self,
        topic: &str,
        group: &str,
        _timestamp: i64,
        _is_force: bool,
    ) -> AdminResult<BTreeMap<MessageQueue, i64>> {
        self.require_started()?;
        Ok(self
            .consume_offsets
            .lock()
            .unwrap()
            .get(&(group.to_string(), topic.to_string()))
            .cloned()
            .unwrap_or_default())
    }

    fn reset_offset_new(
        &self,
        _consumer_group: &str,
        _topic: &str,
        _timestamp: i64,
    ) -> AdminResult<()> {
        self.require_started()?;
        Ok(())
    }

    fn get_consume_status(
        &self,
        _topic: &str,
        _group: &str,
        _client_addr: &str,
    ) -> AdminResult<BTreeMap<String, BTreeMap<MessageQueue, i64>>> {
        self.require_started()?;
        Ok(BTreeMap::new())
    }

    fn create_or_update_order_conf(
        &self,
        key: &str,
        value: &str,
        _is_cluster: bool,
    ) -> AdminResult<()> {
        self.require_started()?;
        if value.is_empty() {
            // Java UpdateOrderConfCommand: 空 value 走 delete；此处 delete 语义。
            self.order_confs.lock().unwrap().remove(key);
        } else {
            self.order_confs.lock().unwrap().insert(key.to_string(), value.to_string());
        }
        Ok(())
    }

    fn query_topic_consume_by_who(&self, _topic: &str) -> AdminResult<GroupList> {
        self.require_started()?;
        Ok(GroupList::new())
    }

    fn query_consume_time_span(
        &self,
        _topic: &str,
        _group: &str,
    ) -> AdminResult<Vec<QueueTimeSpan>> {
        self.require_started()?;
        Ok(Vec::new())
    }

    fn clean_expired_consumer_queue(&self, _cluster: &str) -> AdminResult<bool> {
        self.require_started()?;
        Ok(false)
    }

    fn clean_expired_consumer_queue_by_addr(&self, _addr: &str) -> AdminResult<bool> {
        self.require_started()?;
        Ok(false)
    }

    fn clean_unused_topic(&self, _cluster: &str) -> AdminResult<bool> {
        self.require_started()?;
        Ok(false)
    }

    fn clean_unused_topic_by_addr(&self, _addr: &str) -> AdminResult<bool> {
        self.require_started()?;
        Ok(false)
    }

    fn get_consumer_running_info(
        &self,
        _consumer_group: &str,
        _client_id: &str,
        _jstack: bool,
    ) -> AdminResult<ConsumerRunningInfo> {
        self.require_started()?;
        Ok(ConsumerRunningInfo::empty())
    }

    fn consume_message_directly(
        &self,
        _consumer_group: &str,
        _client_id: &str,
        _msg_id: &str,
    ) -> AdminResult<ConsumeMessageDirectlyResult> {
        self.require_started()?;
        Ok(ConsumeMessageDirectlyResult {
            order: false,
            auto_commit: true,
            consume_result: "CONSUME_SUCCESS".to_string(),
            remark: String::new(),
        })
    }

    fn consume_message_directly_by_topic(
        &self,
        consumer_group: &str,
        client_id: &str,
        _topic: &str,
        msg_id: &str,
    ) -> AdminResult<ConsumeMessageDirectlyResult> {
        self.consume_message_directly(consumer_group, client_id, msg_id)
    }

    fn message_track_detail(&self, msg: &MessageExt) -> AdminResult<Vec<MessageTrack>> {
        self.require_started()?;
        // 内存版无 group/connection 快照：回单条 UNKNOWN（调用方据 tags/keys 细化）。
        let groups: Vec<String> = msg
            .message
            .get_keys()
            .map(|k| vec![k.clone()])
            .unwrap_or_default();
        if groups.is_empty() {
            return Ok(vec![MessageTrack::new("", TrackType::Unknown, "")]);
        }
        Ok(groups
            .into_iter()
            .map(|g| MessageTrack::new(g, TrackType::Unknown, ""))
            .collect())
    }

    fn clone_group_offset(
        &self,
        src_group: &str,
        dest_group: &str,
        topic: &str,
        _is_offline: bool,
    ) -> AdminResult<()> {
        self.require_started()?;
        let src = self
            .consume_offsets
            .lock()
            .unwrap()
            .get(&(src_group.to_string(), topic.to_string()))
            .cloned()
            .unwrap_or_default();
        self.consume_offsets
            .lock()
            .unwrap()
            .insert((dest_group.to_string(), topic.to_string()), src);
        Ok(())
    }

    fn view_broker_stats_data(
        &self,
        _broker_addr: &str,
        _stats_name: &str,
        _stats_key: &str,
    ) -> AdminResult<BrokerStatsData> {
        self.require_started()?;
        Ok(BrokerStatsData::default())
    }

    fn get_cluster_list(&self, _topic: &str) -> AdminResult<HashSet<String>> {
        self.require_started()?;
        Ok(self
            .cluster_info
            .lock()
            .unwrap()
            .cluster_addr_table
            .keys()
            .cloned()
            .collect())
    }

    fn fetch_consume_stats_in_broker(
        &self,
        broker_addr: &str,
        _is_order: bool,
        _timeout_millis: i64,
    ) -> AdminResult<ConsumeStatsList> {
        self.require_started()?;
        Ok(ConsumeStatsList {
            broker_addr: broker_addr.to_string(),
            consume_stats_list: Vec::new(),
        })
    }

    fn get_topic_cluster_list(&self, _topic: &str) -> AdminResult<HashSet<String>> {
        self.require_started()?;
        Ok(self
            .cluster_info
            .lock()
            .unwrap()
            .cluster_addr_table
            .keys()
            .cloned()
            .collect())
    }

    fn get_all_subscription_group(
        &self,
        _broker_addr: &str,
        _timeout_millis: i64,
    ) -> AdminResult<SubscriptionGroupWrapper> {
        self.require_started()?;
        Ok(SubscriptionGroupWrapper {
            subscription_group_table: self.subscription_groups.lock().unwrap().clone(),
        })
    }

    fn get_user_subscription_group(
        &self,
        broker_addr: &str,
        timeout_millis: i64,
    ) -> AdminResult<SubscriptionGroupWrapper> {
        // Java getUserTopicConfig 系按 SYSTEM_GROUP_SET 过滤；此处同口径过滤系统组。
        let all = self.get_all_subscription_group(broker_addr, timeout_millis)?;
        Ok(SubscriptionGroupWrapper {
            subscription_group_table: all
                .subscription_group_table
                .into_iter()
                .filter(|(g, _)| !Self::is_system_group(g))
                .collect(),
        })
    }

    fn get_all_topic_config(
        &self,
        _broker_addr: &str,
        _timeout_millis: i64,
    ) -> AdminResult<TopicConfigSerializeWrapper> {
        self.require_started()?;
        Ok(TopicConfigSerializeWrapper {
            topic_config_table: self.topic_configs.lock().unwrap().clone(),
        })
    }

    fn get_user_topic_config(
        &self,
        broker_addr: &str,
        special_topic: bool,
        timeout_millis: i64,
    ) -> AdminResult<TopicConfigSerializeWrapper> {
        let all = self.get_all_topic_config(broker_addr, timeout_millis)?;
        if special_topic {
            return Ok(all);
        }
        // 非 special：剔除系统主题（`%RETRY%/%DLQ%` 前缀 + TBW102 等，见 mix_all）。
        Ok(TopicConfigSerializeWrapper {
            topic_config_table: all
                .topic_config_table
                .into_iter()
                .filter(|(t, _)| {
                    !t.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX)
                        && !t.starts_with(mix_all::DLQ_GROUP_TOPIC_PREFIX)
                })
                .collect(),
        })
    }

    fn update_consume_offset(
        &self,
        _broker_addr: &str,
        consume_group: &str,
        mq: &MessageQueue,
        offset: i64,
    ) -> AdminResult<()> {
        self.require_started()?;
        self.consume_offsets
            .lock()
            .unwrap()
            .entry((consume_group.to_string(), mq.topic.clone()))
            .or_default()
            .insert(mq.clone(), offset);
        Ok(())
    }

    fn update_name_server_config(
        &self,
        properties: &[(String, String)],
        _name_servers: &[String],
    ) -> AdminResult<()> {
        self.require_started()?;
        let mut table = self.namesrv_configs.lock().unwrap();
        for (k, v) in properties {
            table.insert(k.clone(), v.clone());
        }
        Ok(())
    }

    fn get_name_server_config(
        &self,
        _name_servers: &[String],
    ) -> AdminResult<BTreeMap<String, BTreeMap<String, String>>> {
        self.require_started()?;
        let mut out = BTreeMap::new();
        out.insert("DEFAULT".to_string(), self.namesrv_configs.lock().unwrap().clone());
        Ok(out)
    }

    fn query_consume_queue(
        &self,
        _broker_addr: &str,
        _topic: &str,
        _queue_id: i32,
        _index: i64,
        _count: i32,
        _consumer_group: &str,
    ) -> AdminResult<QueryConsumeQueueResponseBody> {
        self.require_started()?;
        Ok(QueryConsumeQueueResponseBody::default())
    }

    fn resume_check_half_message(&self, _msg_id: &str) -> AdminResult<bool> {
        self.require_started()?;
        Ok(false)
    }

    fn resume_check_half_message_by_topic(
        &self,
        _topic: &str,
        _msg_id: &str,
    ) -> AdminResult<bool> {
        self.require_started()?;
        Ok(false)
    }
}

// ---------------------------------------------------------------------------
// DefaultMQAdminExt —— 门面
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.tools.admin.DefaultMQAdminExt`
///（`admin/DefaultMQAdminExt.java:62-87`：`adminExtGroup` 默认 `"admin_ext_group"`（:64）、
/// `createTopicKey = TopicValidator.AUTO_CREATE_TOPIC_KEY_TOPIC`（:65）、`timeoutMillis = 5000`（:66）；
/// 全部方法委托 `defaultMQAdminExtImpl`）。
///
/// RPCHook 偏差：Java 4 构造器均可带 hook；std-only 无 hook 链，构造器以
/// `adminExtGroup/timeoutMillis` 正交组合（4 式）。
#[derive(Debug)]
pub struct DefaultMQAdminExt {
    /// Java: `adminExtGroup`（默认 `"admin_ext_group"`）。
    pub admin_ext_group: String,
    /// Java: `createTopicKey`（默认 `TopicValidator.AUTO_CREATE_TOPIC_KEY_TOPIC = "TBW102"`）。
    pub create_topic_key: String,
    /// Java: `timeoutMillis`（默认 5000）。
    pub timeout_millis: i64,
    /// Java: `ClientConfig.namesrvAddr`（`setNamesrvAddr` 装配）。
    pub namesrv_addr: Option<String>,
    /// Java: `defaultMQAdminExtImpl`。
    pub inner: DefaultMQAdminExtImpl,
}

/// Java: `TopicValidator.AUTO_CREATE_TOPIC_KEY_TOPIC`（`DefaultMQAdminExt.java:55` 引）。
pub const AUTO_CREATE_TOPIC_KEY_TOPIC: &str = "TBW102";

/// Java: `DefaultMQAdminExt` 默认 admin 组（`DefaultMQAdminExt.java:54`）。
pub const DEFAULT_ADMIN_EXT_GROUP: &str = "admin_ext_group";

/// Java: `DefaultMQAdminExt` 默认超时（`DefaultMQAdminExt.java:56`，5000ms）。
pub const DEFAULT_ADMIN_TIMEOUT_MILLIS: i64 = 5000;

impl DefaultMQAdminExt {
    /// Java: `new DefaultMQAdminExt()`。
    pub fn new() -> Self {
        Self {
            admin_ext_group: DEFAULT_ADMIN_EXT_GROUP.to_string(),
            create_topic_key: AUTO_CREATE_TOPIC_KEY_TOPIC.to_string(),
            timeout_millis: DEFAULT_ADMIN_TIMEOUT_MILLIS,
            namesrv_addr: None,
            inner: DefaultMQAdminExtImpl::new(DEFAULT_ADMIN_TIMEOUT_MILLIS),
        }
    }

    /// Java: `new DefaultMQAdminExt(timeoutMillis)`。
    pub fn with_timeout(timeout_millis: i64) -> Self {
        let mut s = Self::new();
        s.timeout_millis = timeout_millis;
        s.inner.timeout_millis = timeout_millis;
        s
    }

    /// Java: `new DefaultMQAdminExt(adminExtGroup)`。
    pub fn with_group(admin_ext_group: impl Into<String>) -> Self {
        let mut s = Self::new();
        s.admin_ext_group = admin_ext_group.into();
        s
    }

    /// Java: `new DefaultMQAdminExt(adminExtGroup, timeoutMillis)`。
    pub fn with_group_timeout(admin_ext_group: impl Into<String>, timeout_millis: i64) -> Self {
        let mut s = Self::with_group(admin_ext_group);
        s.timeout_millis = timeout_millis;
        s.inner.timeout_millis = timeout_millis;
        s
    }

    /// Java: `setNamesrvAddr(addr)`（`ClientConfig`）。
    pub fn set_namesrv_addr(&mut self, addr: impl Into<String>) {
        let addr = addr.into();
        self.namesrv_addr = Some(addr.clone());
        *self.inner.namesrv_addrs.lock().unwrap() = vec![addr];
    }

    /// Java: `setInstanceName(name)` 的最小占位（实例名不入 std 模型；接受并丢弃）。
    pub fn set_instance_name(&mut self, _name: impl Into<String>) {}
}

impl Default for DefaultMQAdminExt {
    fn default() -> Self {
        Self::new()
    }
}

macro_rules! delegate {
    ($fn:ident ( $( $arg:ident : $ty:ty ),* ) -> $ret:ty) => {
        fn $fn(&self, $( $arg : $ty ),*) -> $ret {
            self.inner.$fn($( $arg ),*)
        }
    };
}

impl MQAdminExt for DefaultMQAdminExt {
    delegate!(create_topic(key: &str, new_topic: &str, queue_num: i32) -> AdminResult<()>);
    delegate!(create_topic_with_sys_flag(key: &str, new_topic: &str, queue_num: i32, topic_sys_flag: i32) -> AdminResult<()>);
    delegate!(search_offset(mq: &MessageQueue, timestamp: i64) -> AdminResult<i64>);
    delegate!(max_offset(mq: &MessageQueue) -> AdminResult<i64>);
    delegate!(min_offset(mq: &MessageQueue) -> AdminResult<i64>);
    delegate!(earliest_msg_store_time(mq: &MessageQueue) -> AdminResult<i64>);
    delegate!(view_message(offset_msg_id: &str) -> AdminResult<MessageExt>);
    delegate!(query_message(topic: &str, key: &str, max_num: i32, begin: i64, end: i64) -> AdminResult<QueryResult>);
    delegate!(query_message_by_uniq_key(topic: &str, key: &str, max_num: i32, begin: i64, end: i64) -> AdminResult<QueryResult>);
    delegate!(update_broker_config(broker_addr: &str, properties: &[(String, String)]) -> AdminResult<()>);
    delegate!(get_broker_config(broker_addr: &str) -> AdminResult<BTreeMap<String, String>>);
    delegate!(create_and_update_topic_config(addr: &str, config: &TopicConfig) -> AdminResult<()>);
    delegate!(create_and_update_plain_access_config(addr: &str, config: &PlainAccessConfig) -> AdminResult<()>);
    delegate!(delete_plain_access_config(addr: &str, access_key: &str) -> AdminResult<()>);
    delegate!(update_global_white_addr_config(addr: &str, global_white_addrs: &str) -> AdminResult<()>);
    delegate!(examine_broker_cluster_acl_version_info(addr: &str) -> AdminResult<ClusterAclVersionInfo>);
    delegate!(examine_broker_cluster_acl_config(addr: &str) -> AdminResult<AclConfig>);
    delegate!(create_and_update_subscription_group_config(addr: &str, config: &SubscriptionGroupConfig) -> AdminResult<()>);
    delegate!(examine_subscription_group_config(addr: &str, group: &str) -> AdminResult<SubscriptionGroupConfig>);
    delegate!(examine_topic_config(addr: &str, topic: &str) -> AdminResult<TopicConfig>);
    delegate!(examine_topic_stats(topic: &str) -> AdminResult<TopicStatsTable>);
    delegate!(fetch_all_topic_list() -> AdminResult<TopicList>);
    delegate!(fetch_topics_by_cluster(cluster_name: &str) -> AdminResult<TopicList>);
    delegate!(fetch_broker_runtime_stats(broker_addr: &str) -> AdminResult<KVTable>);
    delegate!(examine_consume_stats(consumer_group: &str) -> AdminResult<ConsumeStats>);
    delegate!(examine_consume_stats_by_topic(consumer_group: &str, topic: &str) -> AdminResult<ConsumeStats>);
    delegate!(examine_broker_cluster_info() -> AdminResult<ClusterInfo>);
    delegate!(examine_topic_route_info(topic: &str) -> AdminResult<TopicRouteData>);
    delegate!(examine_consumer_connection_info(consumer_group: &str) -> AdminResult<ConsumerConnection>);
    delegate!(examine_producer_connection_info(producer_group: &str, topic: &str) -> AdminResult<ProducerConnection>);
    delegate!(wipe_write_perm_of_broker(namesrv_addr: &str, broker_name: &str) -> AdminResult<i32>);
    delegate!(add_write_perm_of_broker(namesrv_addr: &str, broker_name: &str) -> AdminResult<i32>);
    delegate!(get_kv_config(namespace: &str, key: &str) -> AdminResult<String>);
    delegate!(get_kv_list_by_namespace(namespace: &str) -> AdminResult<KVTable>);
    delegate!(delete_topic_in_broker(addrs: &HashSet<String>, topic: &str) -> AdminResult<()>);
    delegate!(delete_topic_in_name_server(addrs: &HashSet<String>, topic: &str) -> AdminResult<()>);
    delegate!(delete_subscription_group(addr: &str, group_name: &str) -> AdminResult<()>);
    delegate!(delete_subscription_group_with_offset(addr: &str, group_name: &str, remove_offset: bool) -> AdminResult<()>);
    delegate!(create_and_update_kv_config(namespace: &str, key: &str, value: &str) -> AdminResult<()>);
    delegate!(delete_kv_config(namespace: &str, key: &str) -> AdminResult<()>);
    delegate!(reset_offset_by_timestamp_old(consumer_group: &str, topic: &str, timestamp: i64, force: bool) -> AdminResult<Vec<RollbackStats>>);
    delegate!(reset_offset_by_timestamp(topic: &str, group: &str, timestamp: i64, is_force: bool) -> AdminResult<BTreeMap<MessageQueue, i64>>);
    delegate!(reset_offset_new(consumer_group: &str, topic: &str, timestamp: i64) -> AdminResult<()>);
    delegate!(get_consume_status(topic: &str, group: &str, client_addr: &str) -> AdminResult<BTreeMap<String, BTreeMap<MessageQueue, i64>>>);
    delegate!(create_or_update_order_conf(key: &str, value: &str, is_cluster: bool) -> AdminResult<()>);
    delegate!(query_topic_consume_by_who(topic: &str) -> AdminResult<GroupList>);
    delegate!(query_consume_time_span(topic: &str, group: &str) -> AdminResult<Vec<QueueTimeSpan>>);
    delegate!(clean_expired_consumer_queue(cluster: &str) -> AdminResult<bool>);
    delegate!(clean_expired_consumer_queue_by_addr(addr: &str) -> AdminResult<bool>);
    delegate!(clean_unused_topic(cluster: &str) -> AdminResult<bool>);
    delegate!(clean_unused_topic_by_addr(addr: &str) -> AdminResult<bool>);
    delegate!(get_consumer_running_info(consumer_group: &str, client_id: &str, jstack: bool) -> AdminResult<ConsumerRunningInfo>);
    delegate!(consume_message_directly(consumer_group: &str, client_id: &str, msg_id: &str) -> AdminResult<ConsumeMessageDirectlyResult>);
    delegate!(consume_message_directly_by_topic(consumer_group: &str, client_id: &str, topic: &str, msg_id: &str) -> AdminResult<ConsumeMessageDirectlyResult>);
    delegate!(message_track_detail(msg: &MessageExt) -> AdminResult<Vec<MessageTrack>>);
    delegate!(clone_group_offset(src_group: &str, dest_group: &str, topic: &str, is_offline: bool) -> AdminResult<()>);
    delegate!(view_broker_stats_data(broker_addr: &str, stats_name: &str, stats_key: &str) -> AdminResult<BrokerStatsData>);
    delegate!(get_cluster_list(topic: &str) -> AdminResult<HashSet<String>>);
    delegate!(fetch_consume_stats_in_broker(broker_addr: &str, is_order: bool, timeout_millis: i64) -> AdminResult<ConsumeStatsList>);
    delegate!(get_topic_cluster_list(topic: &str) -> AdminResult<HashSet<String>>);
    delegate!(get_all_subscription_group(broker_addr: &str, timeout_millis: i64) -> AdminResult<SubscriptionGroupWrapper>);
    delegate!(get_user_subscription_group(broker_addr: &str, timeout_millis: i64) -> AdminResult<SubscriptionGroupWrapper>);
    delegate!(get_all_topic_config(broker_addr: &str, timeout_millis: i64) -> AdminResult<TopicConfigSerializeWrapper>);
    delegate!(get_user_topic_config(broker_addr: &str, special_topic: bool, timeout_millis: i64) -> AdminResult<TopicConfigSerializeWrapper>);
    delegate!(update_consume_offset(broker_addr: &str, consume_group: &str, mq: &MessageQueue, offset: i64) -> AdminResult<()>);
    delegate!(update_name_server_config(properties: &[(String, String)], name_servers: &[String]) -> AdminResult<()>);
    delegate!(get_name_server_config(name_servers: &[String]) -> AdminResult<BTreeMap<String, BTreeMap<String, String>>>);
    delegate!(query_consume_queue(broker_addr: &str, topic: &str, queue_id: i32, index: i64, count: i32, consumer_group: &str) -> AdminResult<QueryConsumeQueueResponseBody>);
    delegate!(resume_check_half_message(msg_id: &str) -> AdminResult<bool>);
    delegate!(resume_check_half_message_by_topic(topic: &str, msg_id: &str) -> AdminResult<bool>);

    fn get_name_server_address_list(&self) -> Vec<String> {
        self.inner.get_name_server_address_list()
    }

    fn put_kv_config(&self, namespace: &str, key: &str, value: &str) {
        self.inner.put_kv_config(namespace, key, value)
    }

    fn start(&mut self) -> AdminResult<()> {
        self.inner.start()
    }

    fn shutdown(&mut self) {
        self.inner.shutdown()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // TrackType：6 变体原文序（admin/api/TrackType.java:20-27）。
    #[test]
    fn track_type_names_in_java_order() {
        let names: Vec<&str> = [
            TrackType::Consumed,
            TrackType::ConsumedButFiltered,
            TrackType::Pull,
            TrackType::NotConsumeYet,
            TrackType::NotOnline,
            TrackType::Unknown,
        ]
        .iter()
        .map(|t| t.name())
        .collect();
        assert_eq!(
            names,
            vec![
                "CONSUMED",
                "CONSUMED_BUT_FILTERED",
                "PULL",
                "NOT_CONSUME_YET",
                "NOT_ONLINE",
                "UNKNOWN"
            ]
        );
    }

    // MessageTrack toString（admin/api/MessageTrack.java:50-53）。
    #[test]
    fn message_track_display_matches_java() {
        let m = MessageTrack::new("g", TrackType::Pull, "boom");
        assert_eq!(
            m.to_string(),
            "MessageTrack [consumerGroup=g, trackType=PULL, exceptionDesc=boom]"
        );
    }

    // DefaultMQAdminExt 默认值（DefaultMQAdminExt.java:64-66）。
    #[test]
    fn default_admin_ext_values() {
        let a = DefaultMQAdminExt::new();
        assert_eq!(a.admin_ext_group, "admin_ext_group");
        assert_eq!(a.create_topic_key, "TBW102");
        assert_eq!(a.timeout_millis, 5000);
    }

    // start/shutdown 状态机（DefaultMQAdminExtImpl.java:131-163）：重复 start 报错，shutdown 幂等。
    #[test]
    fn start_shutdown_state_machine() {
        let mut a = DefaultMQAdminExt::new();
        assert!(a.start().is_ok());
        assert!(a.start().is_err());
        a.shutdown();
        a.shutdown();
        assert!(a.start().is_ok());
    }

    // 未 start 调用被拒（Impl 侧实例前置）。
    #[test]
    fn require_started_guard() {
        let a = DefaultMQAdminExt::new();
        let err = a.fetch_all_topic_list().unwrap_err();
        assert_eq!(err.kind, "MQClientException");
    }

    // topic 建删往返 + fetchAllTopicList。
    #[test]
    fn topic_config_round_trip() {
        let mut a = DefaultMQAdminExt::new();
        a.start().unwrap();
        a.create_topic("TBW102", "T", 4).unwrap();
        let names: Vec<String> =
            a.fetch_all_topic_list().unwrap().topic_list;
        assert_eq!(names, vec!["T".to_string()]);
        let cfg = a.examine_topic_config("addr", "T").unwrap();
        assert_eq!(cfg.read_queue_nums, 4);
        assert_eq!(cfg.write_queue_nums, 4);
        let mut addrs = HashSet::new();
        addrs.insert("addr".to_string());
        a.delete_topic_in_broker(&addrs, "T").unwrap();
        assert!(a.fetch_all_topic_list().unwrap().topic_list.is_empty());
    }

    // KV 建读删往返（MQAdminExt.java:140-165）。
    #[test]
    fn kv_round_trip() {
        let mut a = DefaultMQAdminExt::new();
        a.start().unwrap();
        a.create_and_update_kv_config("NS", "k", "v").unwrap();
        assert_eq!(a.get_kv_config("NS", "k").unwrap(), "v");
        assert_eq!(a.get_kv_list_by_namespace("NS").unwrap().table.len(), 1);
        a.delete_kv_config("NS", "k").unwrap();
        assert!(a.get_kv_config("NS", "k").is_err());
    }

    // cloneGroupOffset 拷贝位点（MQAdminExt.java:220）。
    #[test]
    fn clone_group_offset_copies() {
        let mut a = DefaultMQAdminExt::new();
        a.start().unwrap();
        let mq = MessageQueue { topic: "T".to_string(), broker_name: "b".to_string(), queue_id: 0 };
        a.update_consume_offset("addr", "src", &mq, 42).unwrap();
        a.clone_group_offset("src", "dst", "T", false).unwrap();
        let back = a.reset_offset_by_timestamp("T", "dst", 0, false).unwrap();
        assert_eq!(back.get(&mq), Some(&42));
    }

    // computeTotalDiff 求和语义（含负项；调用方箝位）。
    #[test]
    fn compute_total_diff_sums_signed() {
        let mut s = ConsumeStats::default();
        assert_eq!(s.compute_total_diff(), 0);
        let mq = MessageQueue { topic: "T".to_string(), broker_name: "b".to_string(), queue_id: 0 };
        s.offset_table.insert(mq, OffsetWrapper { broker_offset: 10, consumer_offset: 4, last_timestamp: 0 });
        assert_eq!(s.compute_total_diff(), 6);
    }

    // SYSTEM_GROUP_SET 13 系统组（DefaultMQAdminExtImpl.java:102-118；
    // 字面量取 MixAll.java:60-83 同名常量值）。
    #[test]
    fn system_group_set_members() {
        for g in [
            "TOOLS_CONSUMER",
            "__MONITOR_CONSUMER",
            "CID_RMQ_SYS_TRANS",
            "SELF_TEST_P_GROUP",
            "CID_ONS-HTTP-PROXY",
        ] {
            assert!(DefaultMQAdminExtImpl::is_system_group(g), "{}", g);
        }
        assert!(!DefaultMQAdminExtImpl::is_system_group("my-group"));
        // Java 原字面（无前缀/无 _GROUP 后缀）不属系统组。
        assert!(!DefaultMQAdminExtImpl::is_system_group("MONITOR_CONSUMER"));
        assert!(!DefaultMQAdminExtImpl::is_system_group("SELF_TEST_P"));
    }

    // getUserSubscriptionGroup 过滤系统组。
    #[test]
    fn user_subscription_group_filters_system() {
        let mut a = DefaultMQAdminExt::new();
        a.start().unwrap();
        a.create_and_update_subscription_group_config(
            "addr",
            &SubscriptionGroupConfig::new("TOOLS_CONSUMER"),
        )
        .unwrap();
        a.create_and_update_subscription_group_config(
            "addr",
            &SubscriptionGroupConfig::new("biz"),
        )
        .unwrap();
        let all = a.get_all_subscription_group("addr", 3000).unwrap();
        assert_eq!(all.subscription_group_table.len(), 2);
        let user = a.get_user_subscription_group("addr", 3000).unwrap();
        assert_eq!(user.subscription_group_table.len(), 1);
        assert!(user.subscription_group_table.contains_key("biz"));
    }
}
