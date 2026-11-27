//! Broker2Client —— 1:1 对齐
//! `org.apache.rocketmq.broker.client.net.Broker2Client`
//!
//! 已移植分支（Java 行号均为 `Broker2Client.java` 原文）：
//! - `checkProducerTransactionState`（62-76 行）：`CHECK_TRANSACTION_STATE`=39
//!   + body `MessageDecoder.encode(messageExt, false)` + `invokeOneway(channel, request, 10)`，
//!   异常吞掉记 error；
//! - `callClient`（78-82 行）：`invokeSync(channel, request, 10000)` 通用同步调用口；
//! - `notifyConsumerIdsChanged`（84-102 行）：`NOTIFY_CONSUMER_IDS_CHANGED`=40，
//!   null 守卫 + 全程无 body + `invokeOneway(channel, request, 10)`，异常吞掉记 error；
//! - `resetOffset`（104-217 行）：`RESET_CONSUMER_CLIENT_OFFSET`=220（`RequestCode.java:122`；
//!   任务简报所写“39”为误——39 系 `CHECK_TRANSACTION_STATE`=`RequestCode.java:60`，
//!   reset 线上走 220，与 client 侧 220 `resetOffset` 落位分支闭环）；
//! - `getConsumeStatus`（230-298 行）：`GET_CONSUMER_STATUS_FROM_CLIENT`=221
//!  （`RequestCode.java:124`）按 group fan-out 逐 client `callClient` 取位点后聚合；
//! - `convertOffsetTable2OffsetList`（219-228 行）：ForC（C++ client）形态
//!   `ResetOffsetBodyForC{offsetTable: List<MessageQueueForC>}` 编码（`isC=true` 分支）。
//!
//! | Rust 项 | Java 对应 |
//! |---|----|
//! | `CheckSender` / `TcpCheckSender` | `remotingServer.invokeOneway/invokeSync(channel, request, …)`（发射口） |
//! | `Broker2Client::check_producer_transaction_state` | `Broker2Client#checkProducerTransactionState`（62-76 行） |
//! | `Broker2Client::call_client` | `Broker2Client#callClient`（78-82 行） |
//! | `Broker2Client::notify_consumer_ids_changed` | `Broker2Client#notifyConsumerIdsChanged`（84-102 行） |
//! | `Broker2Client::reset_offset[_ex]` | `Broker2Client#resetOffset`（104-217 行，5 参重载→6 参本体） |
//! | `Broker2Client::get_consume_status` | `Broker2Client#getConsumeStatus`（230-298 行） |
//! | `encode_reset_offset_body_for_c` | `ResetOffsetBodyForC.encode()`（`isC=true` 分支，162-167 行） |
//! | `encode_consumer_status_agg` | `GetConsumerStatusBody{consumerTable}.encode()`（293-296 行聚合回包体） |
//! | `create_message_id` | `MessageDecoder#createMessageId(storeHost, commitLogOffset)`（`offsetMsgId` 装配用） |
//!
//! 通道形态：Java 的 `Channel` 是 broker → client 的常驻 Netty 连接；
//! std-only 无常驻连接——`ConsumerManager` 以 clientId 字符串承载 consumer
//! 监听地址（`ClientRemotingProcessor` 所在），回连时现建 TCP 短连，用完即关
//!（`RemotingClient::connect` + `invoke_oneway`/`invoke_sync`，见各发送口偏差注）。
//!
//! 版本门（reset 183 行 / getStatus 253 行 `version >= V3_0_7_SNAPSHOT.ordinal()`）：
//! std-only `ClientChannelInfo` 不记录 client 版本（`client_manager.rs` 既有形状，
//! 不动）——`BrokerClientStore` 统一填门限值（恒过门，偏差已注）；外部自带版本表
//! 的 `BrokerClientDeps` 实现可按真实版本回调，门逻辑本身 1:1。
//!
//! `MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL` 推导：`namesrv::processor` 已收敛
//! `V3_0_11` 序数 28（4.9.2 枚举 SNAPSHOT/FINAL 成对排列）；V3_0_7_SNAPSHOT
//! 距其 4 个版本对（7/8/9/10）即 8 档 → 28-8=20。参考快照缺 `MQVersion.java`
//! 原文，待复核（见剩余缺口注）。

use crate::broker::client_manager::{
    ConsumerManager, ConsumerOffsetManager, NotifySender, SubscriptionGroupManager,
    TopicConfigManager,
};
use crate::client::client_remoting::{
    decode_get_consumer_status_body, encode_reset_offset_body, ResetOffsetBody,
};
use crate::client::rebalance::MessageQueue;
use crate::common::message::{MessageDecoder, MessageExt, MessageExtBrokerInner};
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::remoting::net::RemotingClient;
use crate::store::commit_log::BrokerRole;
use crate::store::default_message_store::DefaultMessageStore;
use crate::store::transaction::CheckTransactionStateRequestHeader;

// ---------------------------------------------------------------------------
// 发送口 —— 对齐 `remotingServer.invokeOneway(channel, request, 10)`
// ---------------------------------------------------------------------------

/// 回查/通知帧的发射口（Java: `NettyRemotingServer#invokeOneway(channel, request, …)`
/// 与 `NettyRemotingServer#invokeSync(channel, request, 10000)`）。
/// 生产实现走 TCP 短连；单测注入 `FakeCheckSender`/`FakeSyncSender`。
pub trait CheckSender: Send + Sync {
    fn invoke_check_oneway(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<(), String>;

    /// Java: `callClient`（78-82 行）底层的 `invokeSync(channel, request, 10000)`。
    /// 默认实现返回未实现错误——只发 oneway 的旧 `FakeCheckSender` 无需改动
    ///（B1-B4 已落地逻辑不动；`TcpCheckSender` 与同步单测 sender 覆盖本方法）。
    fn invoke_call_sync(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<RemotingCommand, String> {
        let _ = (channel_addr, request);
        Err("invoke_call_sync not implemented for this sender".to_string())
    }
}

/// 生产发送口：`RemotingClient::connect(channel_addr)?.invoke_oneway(request)`。
/// Java 的 `timeoutMillis = 10` 在 std-only 无对应（`invoke_oneway` 无超时参数），
/// 此处为阻塞建连 + 写出（见偏差说明）。
pub struct TcpCheckSender;

impl CheckSender for TcpCheckSender {
    fn invoke_check_oneway(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<(), String> {
        let client = RemotingClient::connect(channel_addr).map_err(|e| e.to_string())?;
        client.invoke_oneway(request).map_err(|e| e.to_string())
    }

    /// Java: `callClient`（78-82 行）的 `invokeSync(channel, request, 10000)`。
    /// 偏差：`RemotingClient::invoke_sync` 为阻塞读、无 10000ms 超时参数
    ///（与 oneway 口吞掉 10ms 超时的同类偏差；超时语义待 remoting 层补齐）。
    fn invoke_call_sync(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<RemotingCommand, String> {
        let client = RemotingClient::connect(channel_addr).map_err(|e| e.to_string())?;
        client.invoke_sync(request).map_err(|e| e.to_string())
    }
}

/// `Arc` 转发（测试与生产监听器共享 `FakeCheckSender` 记录）。
impl<T: CheckSender + ?Sized> CheckSender for std::sync::Arc<T> {
    fn invoke_check_oneway(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<(), String> {
        (**self).invoke_check_oneway(channel_addr, request)
    }

    fn invoke_call_sync(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<RemotingCommand, String> {
        (**self).invoke_call_sync(channel_addr, request)
    }
}

// ---------------------------------------------------------------------------
// Broker2Client —— 对齐 `org.apache.rocketmq.broker.client.net.Broker2Client`
// ---------------------------------------------------------------------------

/// Java: `Broker2Client(brokerController)` —— 本项目无 BrokerController，
/// 回查所需的 `producerManager`（通道选择）由调用方
/// （`TransactionalMessageCheckListener`）持有，此处只保留发送口。
pub struct Broker2Client<S: CheckSender = TcpCheckSender> {
    sender: S,
}

impl Broker2Client<TcpCheckSender> {
    /// Java: `new Broker2Client(brokerController)`（生产构造）
    pub fn new() -> Self {
        Self {
            sender: TcpCheckSender,
        }
    }
}

impl Default for Broker2Client<TcpCheckSender> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: CheckSender> Broker2Client<S> {
    /// 测试构造（注入 `FakeCheckSender`）。
    pub fn with_sender(sender: S) -> Self {
        Self { sender }
    }

    /// Java: `checkProducerTransactionState(group, channel, requestHeader, messageExt)`
    /// （62-76 行）—— `CHECK_TRANSACTION_STATE` 请求头 + body
    /// `MessageDecoder.encode(messageExt, false)`，`invokeOneway(channel, request, 10)`；
    /// 发送异常吞掉记 error（73-75 行），从不向外抛（方法签名 `throws Exception`
    /// 实际无外抛路径）。
    pub fn check_producer_transaction_state(
        &self,
        group: &str,
        channel_addr: &str,
        header: &CheckTransactionStateRequestHeader,
        msg: &MessageExt,
    ) {
        // Java 67-68 行：createRequestCommand(CHECK_TRANSACTION_STATE, requestHeader)
        let mut request = RemotingCommand::create_request(RequestCode::CheckTransactionState);
        for (k, v) in header.to_ext_fields() {
            request.set_ext_field(&k, &v);
        }
        // Java 69 行：request.setBody(MessageDecoder.encode(messageExt, false))
        // （`storeSize` 已在 listener 侧置 0；`MessageExt` 无该字段，编码天然不含）
        let inner = MessageExtBrokerInner::from_ext(msg.clone());
        request.body = Some(MessageDecoder::encode(&inner));
        // Java 70-75 行：try invokeOneway … catch (Exception e) log.error
        if let Err(e) = self.sender.invoke_check_oneway(channel_addr, request) {
            eprintln!(
                "Check transaction failed because invoke producer exception. group={}, msgId={}, error={}",
                group,
                msg_uniq_id(msg),
                e,
            );
        }
    }

    /// Java: `Broker2Client#notifyConsumerIdsChanged(Channel channel, String consumerGroup)`
    /// （84-102 行）—— membership 变更后逐 channel 下推，消费端收到即刻 rebalance：
    /// - 85-88 行：`consumerGroup == null` → `log.error("... consumerGroup is null")` 直接返回；
    /// - 90-93 行：`NotifyConsumerIdsChangedRequestHeader{consumerGroup}` +
    ///   `createRequestCommand(NOTIFY_CONSUMER_IDS_CHANGED = 40, header)`；
    /// - 95-100 行：`invokeOneway(channel, request, 10)`，异常吞掉记 error。
    ///
    /// 线格式结论（逐行核对原文所得）：**该请求无 body**——方法全程未调用 `setBody`，
    /// 头仅 `consumerGroup` 一个 ext 字段；本移植 `body=None`、ext `consumerGroup=group`。
    ///
    /// Rust 偏差注：`&str` 无 null，空串 group 视为 null 等价物（记 error 后返回，
    /// 不发包；Java 对空串会照发——此处把空串判为调用方 bug，见上）。
    pub fn notify_consumer_ids_changed(&self, group: &str, channel_addr: &str) {
        if group.is_empty() {
            eprintln!("notifyConsumerIdsChanged consumerGroup is null");
            return;
        }
        // Java 90-93 行：header{consumerGroup} + code 40，无 body
        let mut request = RemotingCommand::create_request(RequestCode::NotifyConsumerIdsChanged);
        request.set_ext_field("consumerGroup", group);
        // Java 95-100 行：try invokeOneway … catch (Exception e) log.error
        if let Err(e) = self.sender.invoke_check_oneway(channel_addr, request) {
            eprintln!(
                "notifyConsumerIdsChanged exception. group={}, error={}",
                group, e,
            );
        }
    }
}

/// Java: `ConsumerIdsChangeListener#handle(CHANGE, …)` → `DefaultConsumerIdsChangeListener`
/// 逐 channel `broker2Client.notifyConsumerIdsChanged(chl, group)`——`Broker2Client`
/// 对该 `NotifySender`（client_manager.rs 定义）钩子的生产实现，
/// 把 trait 调用转给上面的 inherent 方法（`Self::…` 路径优先解析 inherent，
/// 此处写全路径以避免 trait/方法同名递归歧义）。
impl<S: CheckSender> NotifySender for Broker2Client<S> {
    fn notify_consumer_ids_changed(&self, group: &str, channel_addr: &str) {
        Broker2Client::<S>::notify_consumer_ids_changed(self, group, channel_addr)
    }
}

// ---------------------------------------------------------------------------
// callClient / resetOffset / getConsumeStatus —— 对齐 `Broker2Client` 78-298 行
// ---------------------------------------------------------------------------

/// Java: `MQVersion.Version.V3_0_7_SNAPSHOT.ordinal()`（reset 183 行 / getStatus
/// 253 行版本门）。推导见文件头注（28-8=20；`MQVersion.java` 原文待复核）。
pub const MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL: i32 = 20;

/// broker 回连 consumer 的通道快照（Java: `Channel + ClientChannelInfo{clientId, version}`）。
/// `version` 对齐 `ClientChannelInfo#getVersion()`（`RemotingCommand` 协议版本号，
/// 即 `MQVersion` 序数）；`channel_addr` 为 std-only 回连地址（见文件头通道形态注）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerConsumerChannel {
    /// Java: `ClientChannelInfo#getClientId()`
    pub client_id: String,
    /// std-only 回连地址（`ConsumerManager#group_notify_targets` 的地址部分）
    pub channel_addr: String,
    /// Java: `ClientChannelInfo#getVersion()`
    pub version: i32,
}

/// `resetOffset`（104-217 行）/ `getConsumeStatus`（230-298 行）所需的
/// broker 侧状态（`BrokerController` 的 std-only 投影）。
/// 生产实现见 [`BrokerClientStore`]（复用既有 `TopicConfigManager` /
/// `ConsumerOffsetManager` / `ConsumerManager` / `DefaultMessageStore`，不改其逻辑）；
/// 单测注入 fake。
pub trait BrokerClientDeps {
    /// Java: `brokerController.getBrokerConfig().getBrokerName()`（124 行 mq 装配用）
    fn broker_name(&self) -> &str;
    /// Java: `topicConfigManager.selectTopicConfig(topic)`（112 行）——
    /// 命中时取 `getWriteQueueNums`；`None` 表无此 topic（113-118 行分支）。
    fn write_queue_nums(&self, topic: &str) -> Option<i32>;
    /// Java: `consumerOffsetManager.queryOffset(group, topic, queueId)`（128 行；
    /// 无记录 -1 → 130-134 行 `SYSTEM_ERROR "THe consumer group <…> not exist"`）。
    fn query_consumer_offset(&self, group: &str, topic: &str, queue_id: i32) -> i64;
    /// Java: `messageStore.getMaxOffsetInQueue(topic, queueId)`（139 行，`timeStamp == -1` 分支）
    fn max_offset_in_queue(&self, topic: &str, queue_id: i32) -> i64;
    /// Java: `messageStore.getOffsetInQueueByTime(topic, queueId, timeStamp)`（141 行）
    fn offset_in_queue_by_time(&self, topic: &str, queue_id: i32, timestamp: i64) -> i64;
    /// Java: `consumerManager.getConsumerGroupInfo(group)`（175-178 行）+
    /// `getChannelInfoTable()`（179-181 行）——组快照；空表（含组未知）调用方按
    /// Java 201-210 行 `CONSUMER_NOT_ONLINE` / 242-248 行 `SYSTEM_ERROR` 处理。
    fn consumer_channels(&self, group: &str) -> Vec<BrokerConsumerChannel>;
    // --- Wave B6：服务端重置分支（`AdminBrokerProcessor#resetOffsetInner`，上游
    // master `AdminBrokerProcessor.java:2031-2114`；4.9.2 tag 无此分支）所需状态 ---
    /// Java: `brokerController.getBrokerConfig().isUseServerSideResetOffset()`
    ///（上游 master `BrokerConfig.java:331`，默认 true）——222 分支选择器。
    fn use_server_side_reset_offset(&self) -> bool;
    /// Java: `brokerController.getMessageStoreConfig().getBrokerRole() == SLAVE`
    ///（`resetOffsetInner` 2034 行门）——slave 拒绝重置。
    fn is_slave(&self) -> bool;
    /// Java: `topicConfigManager.selectTopicConfig(topic)` 命中时取
    /// `getReadQueueNums`（`resetOffsetInner` 2074 行全队列扇出用）；
    /// `None` 表无此 topic。
    fn read_queue_nums(&self, topic: &str) -> Option<i32>;
    /// Java: `subscriptionGroupManager.containsSubscriptionGroup(group)`
    ///（上游 master `SubscriptionGroupManager.java:375-381`，空串回 false）——
    /// `resetOffsetInner` 2051 行组存在门。
    fn subscription_group_exists(&self, group: &str) -> bool;
    /// Java: `messageStore.getMinOffsetInQueue(topic, queueId)`
    ///（`resetOffsetInner` 2061 行直接位点模式下限用）。
    fn min_offset_in_queue(&self, topic: &str, queue_id: i32) -> i64;
    /// Java: `consumerOffsetManager.assignResetOffset(topic, group, queueId, offset)`
    ///（上游 master `ConsumerOffsetManager.java:428-444`；`resetOffsetInner`
    /// 2092-2095 行逐条目落位）。
    fn assign_reset_offset(&self, topic: &str, group: &str, queue_id: i32, offset: i64);
}

/// [`BrokerClientDeps`] 的生产实现：由既有管理器装配（只读复用，不改其逻辑）。
///
/// 偏差（`ClientChannelInfo` 无版本字段，见文件头注）：`version` 统一填
/// [`MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL`]（版本门恒过）；`channel_addr` 缺失成员
/// （`group_notify_targets` 回 `None`，无 `clientAddr` 心跳）在此处过滤，
/// 调用方行为与 `notify_group_changed` 的跳过语义一致。
pub struct BrokerClientStore {
    /// Java: `BrokerConfig#getBrokerName`
    pub broker_name: String,
    /// Java: `BrokerController#getTopicConfigManager`
    pub topic_configs: std::sync::Arc<TopicConfigManager>,
    /// Java: `BrokerController#getConsumerOffsetManager`
    pub consumer_offsets: std::sync::Arc<ConsumerOffsetManager>,
    /// Java: `BrokerController#getConsumerManager`
    pub consumers: std::sync::Arc<ConsumerManager>,
    /// Java: `BrokerController#getMessageStore`
    pub message_store: std::sync::Arc<DefaultMessageStore>,
    /// Java: `BrokerController#getSubscriptionGroupManager`（Wave B6 新增，
    /// 服务端重置 2051 行组存在门用；既有构造点无（本树内零构造），故直接加字段）
    pub subscription_groups: std::sync::Arc<SubscriptionGroupManager>,
    /// Java: `BrokerConfig#isUseServerSideResetOffset`（上游 master 默认 true；
    /// 本树无 BrokerConfig 结构体，以字段承载，默认装配应填 true）
    pub use_server_side_reset_offset: bool,
}

impl BrokerClientDeps for BrokerClientStore {
    fn broker_name(&self) -> &str {
        &self.broker_name
    }

    fn write_queue_nums(&self, topic: &str) -> Option<i32> {
        self.topic_configs
            .select_topic_config(topic)
            .map(|c| c.write_queue_nums)
    }

    fn query_consumer_offset(&self, group: &str, topic: &str, queue_id: i32) -> i64 {
        self.consumer_offsets
            .query_offset(group, topic, queue_id)
    }

    fn max_offset_in_queue(&self, topic: &str, queue_id: i32) -> i64 {
        self.message_store.get_max_offset_in_queue(topic, queue_id)
    }

    fn offset_in_queue_by_time(&self, topic: &str, queue_id: i32, timestamp: i64) -> i64 {
        self.message_store
            .get_offset_in_queue_by_time(topic, queue_id, timestamp)
    }

    fn consumer_channels(&self, group: &str) -> Vec<BrokerConsumerChannel> {
        self.consumers
            .group_notify_targets(group)
            .into_iter()
            .filter_map(|(client_id, addr)| {
                addr.filter(|a| !a.is_empty()).map(|channel_addr| BrokerConsumerChannel {
                    client_id,
                    channel_addr,
                    version: MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL,
                })
            })
            .collect()
    }

    fn use_server_side_reset_offset(&self) -> bool {
        self.use_server_side_reset_offset
    }

    fn is_slave(&self) -> bool {
        self.message_store.config.broker_role == BrokerRole::Slave
    }

    fn read_queue_nums(&self, topic: &str) -> Option<i32> {
        self.topic_configs
            .select_topic_config(topic)
            .map(|c| c.read_queue_nums)
    }

    fn subscription_group_exists(&self, group: &str) -> bool {
        // Java `containsSubscriptionGroup`（空串回 false）此处经既有查找拼出同语义，
        // 不为单行 mirror 另开管理器方法（`client_manager.rs` 零改动，见偏差注）。
        !group.is_empty()
            && self
                .subscription_groups
                .find_subscription_group_config(group)
                .is_some()
    }

    fn min_offset_in_queue(&self, topic: &str, queue_id: i32) -> i64 {
        self.message_store.get_min_offset_in_queue(topic, queue_id)
    }

    fn assign_reset_offset(&self, topic: &str, group: &str, queue_id: i32, offset: i64) {
        self.consumer_offsets
            .assign_reset_offset(topic, group, queue_id, offset)
    }
}

/// Java: `UtilAll.isBlank`（getStatus 260/287 行 `originClientId` 判空用）
/// ——null/空串/全空白均判空；Rust 无 null，`None` 视为 blank（见方法注）。
fn is_blank(s: &str) -> bool {
    s.trim().is_empty()
}

/// Java: `MQVersion.getVersionDesc(version)`（reset 195 行 / getStatus 254 行 remark 用）。
/// std-only 无 `MQVersion` 枚举表（`MQVersion.java` 不在参考快照内）——此处回退为
/// 序数字串（`"the client does not support this feature. version=" + version`），
/// 待枚举表落地后替换（偏差已注）。
fn version_desc(version: i32) -> String {
    version.to_string()
}

/// fastjson 兼容字符串转义（`"`、`\`、控制字符短形；与
/// `client_remoting` 内同名函数同语义，此处独立实现以避免跨模块私有用）.
fn escape_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// Java: `MessageQueue` bean 的 fastjson 键形态（`client_remoting` 220/221 编码同构）：
/// `{"brokerName":"..","queueId":N,"topic":".."}`（字段字母序，裸对象作外层 map 键）。
fn encode_mq_key(mq: &MessageQueue) -> String {
    format!(
        "{{\"brokerName\":\"{}\",\"queueId\":{},\"topic\":\"{}\"}}",
        escape_json_string(&mq.broker_name),
        mq.queue_id,
        escape_json_string(&mq.topic),
    )
}

/// Java: `ResetOffsetBodyForC.encode()`（162-167 行 `isC=true` 分支）
/// ——`ResetOffsetBodyForC{offsetTable: List<MessageQueueForC>}`。
///
/// 线字节假设（`ResetOffsetBodyForC.java` / `MessageQueueForC.java` 不在参考快照内，
/// 按 `ResetOffsetBody` 探针形态类比，待 fastjson 实测复核——见剩余缺口）：
/// `{"offsetTable":[{"brokerName":"..","offset":N,"queueId":N,"topic":".."}]}`，
/// 字段字母序；空表 → `{"offsetTable":[]}`（Java `ArrayList` 空集合 fastjson 写 `[]`，
/// 与 `ResetOffsetBody` 的 `{}`（map 空形态）不同——此处按集合语义）。
/// 构造映射对齐 `convertOffsetTable2OffsetList`（219-228 行）：
/// `(topic, brokerName, queueId, offset)` 四元直转（`entry.getValue()` 即 offset）。
pub fn encode_reset_offset_body_for_c(table: &[(MessageQueue, i64)]) -> Vec<u8> {
    let mut s = String::from("{\"offsetTable\":[");
    let mut first = true;
    for (mq, offset) in table {
        if !first {
            s.push(',');
        }
        first = false;
        s.push_str(&format!(
            "{{\"brokerName\":\"{}\",\"offset\":{},\"queueId\":{},\"topic\":\"{}\"}}",
            escape_json_string(&mq.broker_name),
            offset,
            mq.queue_id,
            escape_json_string(&mq.topic),
        ));
    }
    s.push_str("]}");
    s.into_bytes()
}

/// Java: `getConsumeStatus` 聚合回包（293-296 行）——
/// `GetConsumerStatusBody resBody; resBody.setConsumerTable(consumerStatusTable);
/// response.setBody(resBody.encode())`。
/// 线字节（`GetConsumerStatusBody.java` 不在参考快照内，按 client 侧 221
/// `messageQueueTable` 探针形态类比——裸对象键 map 嵌套，待复核见剩余缺口）：
/// `{"consumerTable":{"<clientId>":{<mq-json>:<offset>,...},...}}`；
/// 空表 → `{"consumerTable":{}}`。
pub fn encode_consumer_status_agg(
    consumer_table: &[(String, Vec<(MessageQueue, i64)>)],
) -> Vec<u8> {
    let mut s = String::from("{\"consumerTable\":{");
    let mut first_client = true;
    for (client_id, table) in consumer_table {
        if !first_client {
            s.push(',');
        }
        first_client = false;
        s.push('"');
        s.push_str(&escape_json_string(client_id));
        s.push_str("\":{");
        let mut first = true;
        for (mq, offset) in table {
            if !first {
                s.push(',');
            }
            first = false;
            s.push_str(&encode_mq_key(mq));
            s.push(':');
            s.push_str(&offset.to_string());
        }
        s.push('}');
    }
    s.push_str("}}");
    s.into_bytes()
}

impl<S: CheckSender> Broker2Client<S> {
    /// Java: `callClient(Channel channel, RemotingCommand request)`（78-82 行）
    /// ——`return getRemotingServer().invokeSync(channel, request, 10000)`。
    /// Java 侧抛 `RemotingSendRequestException/RemotingTimeoutException/
    /// InterruptedException`；Rust 以 `Err(String)` 承载三类发送异常。
    pub fn call_client(
        &self,
        channel_addr: &str,
        request: RemotingCommand,
    ) -> Result<RemotingCommand, String> {
        self.sender.invoke_call_sync(channel_addr, request)
    }

    /// Java: `resetOffset(topic, group, timeStamp, isForce)`（104-106 行）——
    /// 5 参重载直转 6 参本体（`isC=false`，107 行）。
    /// `opaque` 为触发本次编排的 admin 请求标识（回包配对用；Java 侧响应体
    /// `createResponseCommand(null)` 后续由 netty 层回填 opaque，此处显式入参）。
    pub fn reset_offset(
        &self,
        deps: &impl BrokerClientDeps,
        topic: &str,
        group: &str,
        timestamp: i64,
        is_force: bool,
        opaque: i64,
    ) -> RemotingCommand {
        self.reset_offset_ex(deps, topic, group, timestamp, is_force, false, opaque)
    }

    /// Java: `resetOffset(topic, group, timeStamp, isForce, isC)`（108-217 行）全量编排。
    ///
    /// - 112-118 行：`selectTopicConfig == null` → `SYSTEM_ERROR` +
    ///   `"[reset-offset] reset offset failed, no topic in this broker. topic=" + topic`；
    /// - 122-154 行：逐 `writeQueueNums` 建 `offsetTable`（`consumerOffset==-1` →
    ///   `SYSTEM_ERROR "THe consumer group <…> not exist"`，原文 `"THe"` 拼写逐字保留；
    ///   `timeStamp==-1` 取 `getMaxOffsetInQueue` 否则 `getOffsetInQueueByTime`；
    ///   负位点记 warn 后钳 0；`isForce || timeStampOffset < consumerOffset`
    ///   取时间位点否则维持消费位点）；
    /// - 156-173 行：`ResetOffsetRequestHeader{topic,group,timestamp}`（注意：Broker2Client
    ///   从不 `setForce`，`isForce` 取默认值 `false`；但 `RemotingCommand:430-456`
    ///   `makeCustomHeaderToNet` 对 primitive boolean 反射装箱永不 null，故线上恒带
    ///   `isForce=false`，此处逐字复刻）+ `createRequestCommand(RESET_CONSUMER_CLIENT_OFFSET=220)`；
    ///   `isC` 走 `ResetOffsetBodyForC` 否则 `ResetOffsetBody`（body 全程有值——
    ///   与 `notifyConsumerIdsChanged` 的无 body 形态不同，见 168/172 行 `setBody`）；
    /// - 178-211 行：组无 channel → `CONSUMER_NOT_ONLINE(206)` +
    ///   `"Consumer not online, so can not reset offset, Group: %s Topic: %s Timestamp: %d"`；
    ///   逐 channel 版本门（`>= V3_0_7_SNAPSHOT` 才 `invokeOneway(channel, request, 5000)`，
    ///   异常记 error 继续；低版本 → `SYSTEM_ERROR "the client does not support
    ///   this feature. version=" + desc` 并直接返回）；
    /// - 212-216 行：`SUCCESS` + `ResetOffsetBody{offsetTable}` 回包体。
    pub fn reset_offset_ex(
        &self,
        deps: &impl BrokerClientDeps,
        topic: &str,
        group: &str,
        timestamp: i64,
        is_force: bool,
        is_c: bool,
        opaque: i64,
    ) -> RemotingCommand {
        // Java 110 行：createResponseCommand(null)（code 后续各分支置）
        let mut response = RemotingCommand::create_response(ResponseCode::Success, opaque);

        // Java 112-118 行：topic 未在本 broker 建档
        let write_queue_nums = match deps.write_queue_nums(topic) {
            Some(n) => n,
            None => {
                eprintln!(
                    "[reset-offset] reset offset failed, no topic in this broker. topic={}",
                    topic
                );
                response.code = ResponseCode::SystemError as i32;
                response.remark = Some(format!(
                    "[reset-offset] reset offset failed, no topic in this broker. topic={}",
                    topic
                ));
                return response;
            }
        };
        let broker_name = deps.broker_name().to_string();

        // Java 120-154 行：offsetTable 装配
        let mut offset_table: Vec<(MessageQueue, i64)> = Vec::new();
        for i in 0..write_queue_nums {
            let mq = MessageQueue {
                topic: topic.to_string(),
                broker_name: broker_name.clone(),
                queue_id: i,
            };
            // Java 128-134 行
            let consumer_offset = deps.query_consumer_offset(group, topic, i);
            if consumer_offset == -1 {
                response.code = ResponseCode::SystemError as i32;
                response.remark = Some(format!("THe consumer group <{}> not exist", group));
                return response;
            }
            // Java 136-142 行
            let mut time_stamp_offset = if timestamp == -1 {
                deps.max_offset_in_queue(topic, i)
            } else {
                deps.offset_in_queue_by_time(topic, i, timestamp)
            };
            // Java 144-147 行
            if time_stamp_offset < 0 {
                eprintln!(
                    "reset offset is invalid. topic={}, queueId={}, timeStampOffset={}",
                    topic, i, time_stamp_offset
                );
                time_stamp_offset = 0;
            }
            // Java 149-153 行
            offset_table.push((
                mq,
                if is_force || time_stamp_offset < consumer_offset {
                    time_stamp_offset
                } else {
                    consumer_offset
                },
            ));
        }

        // Java 156-161 行：ResetOffsetRequestHeader{topic,group,timestamp} + code 220
        let mut request =
            RemotingCommand::create_request(RequestCode::ResetConsumerClientOffset);
        request.set_ext_field("topic", topic);
        request.set_ext_field("group", group);
        request.set_ext_field("timestamp", &timestamp.to_string());
        // Java RemotingCommand:430-456 `makeCustomHeaderToNet`：primitive `boolean
        // isForce` 反射 `field.get` 装箱永不 null → `extFields.put("isForce", "false")`；
        // Broker2Client:171-174 从不 `setForce`，故 Java 线上恒 `isForce=false`，此处逐字复刻。
        request.set_ext_field("isForce", "false");
        // Java 162-173 行：isC 分支（body 全程有值）
        request.body = Some(if is_c {
            encode_reset_offset_body_for_c(&offset_table)
        } else {
            encode_reset_offset_body(&ResetOffsetBody {
                offset_table: offset_table.clone(),
            })
        });

        // Java 178-211 行：组 channel 扇出
        let channels = deps.consumer_channels(group);
        if channels.is_empty() {
            // Java 202-210 行
            let error_info = format!(
                "Consumer not online, so can not reset offset, Group: {} Topic: {} Timestamp: {}",
                group, topic, timestamp
            );
            eprintln!("{}", error_info);
            response.code = ResponseCode::ConsumerNotOnline as i32;
            response.remark = Some(error_info);
            return response;
        }
        for ch in &channels {
            // Java 183 行版本门
            if ch.version >= MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL {
                // Java 184-191 行：invokeOneway(…, 5000)，异常记 error 继续
                if let Err(e) = self
                    .sender
                    .invoke_check_oneway(&ch.channel_addr, request.clone())
                {
                    eprintln!(
                        "[reset-offset] reset offset exception. topic={}, group={} ,error={}",
                        topic, group, e,
                    );
                } else {
                    eprintln!(
                        "[reset-offset] reset offset success. topic={}, group={}, clientId={}",
                        topic, group, ch.client_id,
                    );
                }
            } else {
                // Java 192-199 行：低版本直接返回
                response.code = ResponseCode::SystemError as i32;
                response.remark = Some(format!(
                    "the client does not support this feature. version={}",
                    version_desc(ch.version),
                ));
                eprintln!(
                    "[reset-offset] the client does not support this feature. channel={}, version={}",
                    ch.channel_addr,
                    version_desc(ch.version),
                );
                return response;
            }
        }

        // Java 212-216 行：SUCCESS + ResetOffsetBody 回包体
        response.code = ResponseCode::Success as i32;
        response.body = Some(encode_reset_offset_body(&ResetOffsetBody {
            offset_table,
        }));
        response
    }

    /// Java: `getConsumeStatus(topic, group, originClientId)`（230-298 行）——
    /// 按 group 查全 consumer channel 表 → 逐个 `callClient`（`invokeSync 5000`）
    /// 取位点 → 聚合为 `GetConsumerStatusBody{consumerTable}` 返回。
    ///
    /// - 233-238 行：`GetConsumerStatusRequestHeader{topic,group}` +
    ///   `createRequestCommand(GET_CONSUMER_STATUS_FROM_CLIENT=221)`；
    /// - 242-248 行：channel 表 null/空 → `SYSTEM_ERROR` +
    ///   `"No Any Consumer online in the consumer group: [%s]"`；
    /// - 250-291 行：逐 channel 版本门（低版本 → `SYSTEM_ERROR "the client does
    ///   not support this feature. version=" + desc` 并直接返回）；
    ///   `originClientId` blank 或等于该 `clientId` 才发包
    ///   （`UtilAll.isBlank`，`None` 视为 blank）；
    ///   `invokeSync(entry.getKey(), request, 5000)`（即 [`Self::call_client`]），
    ///   异常记 error 继续；回包 `SUCCESS` 且 body 非空才
    ///   `GetConsumerStatusBody.decode` 落表（`default:` 分支忽略）；
    ///   指定 `originClientId` 命中后 `break`（287-289 行）；
    /// - 293-297 行：`SUCCESS` + 聚合体回包。
    /// `opaque` 语义同 [`Self::reset_offset`]。
    pub fn get_consume_status(
        &self,
        deps: &impl BrokerClientDeps,
        topic: &str,
        group: &str,
        origin_client_id: Option<&str>,
        opaque: i64,
    ) -> RemotingCommand {
        // Java 231 行
        let mut result = RemotingCommand::create_response(ResponseCode::Success, opaque);

        // Java 233-238 行
        let mut request =
            RemotingCommand::create_request(RequestCode::GetConsumerStatusFromClient);
        request.set_ext_field("topic", topic);
        request.set_ext_field("group", group);

        // Java 242-248 行
        let channels = deps.consumer_channels(group);
        if channels.is_empty() {
            result.code = ResponseCode::SystemError as i32;
            result.remark = Some(format!(
                "No Any Consumer online in the consumer group: [{}]",
                group
            ));
            return result;
        }

        // Java 240-241 行：consumerStatusTable
        let mut consumer_status_table: Vec<(String, Vec<(MessageQueue, i64)>)> = Vec::new();
        // Java 250 行：逐 channel
        for ch in &channels {
            // Java 253-259 行版本门
            if ch.version < MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL {
                result.code = ResponseCode::SystemError as i32;
                result.remark = Some(format!(
                    "the client does not support this feature. version={}",
                    version_desc(ch.version),
                ));
                eprintln!(
                    "[get-consumer-status] the client does not support this feature. channel={}, version={}",
                    ch.channel_addr,
                    version_desc(ch.version),
                );
                return result;
            }
            // Java 260 行：blank(originClientId) || originClientId.equals(clientId)
            let origin_blank = origin_client_id.map(is_blank).unwrap_or(true);
            if origin_blank || origin_client_id == Some(ch.client_id.as_str()) {
                // Java 261-285 行：invokeSync(5000)（经 callClient），异常记 error
                match self.call_client(&ch.channel_addr, request.clone()) {
                    Ok(response) => {
                        // Java 265-280 行 switch：SUCCESS + body 非空才 decode 落表
                        if response.code == ResponseCode::Success as i32 {
                            if let Some(body) = response.body.as_deref() {
                                match decode_get_consumer_status_body(body) {
                                    Ok(status) => {
                                        eprintln!(
                                            "[get-consumer-status] get consumer status success. topic={}, group={}, channelRemoteAddr={}",
                                            topic, group, ch.client_id,
                                        );
                                        consumer_status_table.push((
                                            ch.client_id.clone(),
                                            status.message_queue_table,
                                        ));
                                    }
                                    Err(e) => {
                                        eprintln!(
                                            "[get-consumer-status] get consumer status exception. topic={}, group={}, error={}",
                                            topic, group, e,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "[get-consumer-status] get consumer status exception. topic={}, group={}, error={}",
                            topic, group, e,
                        );
                    }
                }
                // Java 287-289 行：指定来源命中后 break
                if !origin_blank && origin_client_id == Some(ch.client_id.as_str()) {
                    break;
                }
            }
        }

        // Java 293-296 行
        result.code = ResponseCode::Success as i32;
        result.body = Some(encode_consumer_status_agg(&consumer_status_table));
        result
    }
}

/// 回查日志的 msgId（Java: `messageExt.getMsgId()`，线上为 `createMessageId`
/// 串；本项目 `MessageExt` 无 msgId 内存字段——取 `UNIQ_KEY` 属性，
/// 缺失回落 `create_message_id` 合成串）。
pub fn msg_uniq_id(msg: &MessageExt) -> String {
    if let Some(u) = msg
        .message
        .properties
        .get(crate::common::message::message_const::PROPERTY_UNIQ_KEY)
    {
        return u.clone();
    }
    create_message_id(&msg.born_host, msg.commit_log_offset)
}

/// Java: `MessageDecoder#createMessageId(SocketAddress storeHost, long offset)` ——
/// `InetSocketAddress` 的 IP 4B + port 4B + offset 8B 大端拼接后转大写 hex
/// （`UtilAll#bytes2string`，`HEX_ARRAY="0123456789ABCDEF"`）。
/// 即 `sendCheckMessage` 62 行 `setOffsetMsgId(msgExt.getMsgId())` 的取值来源
/// （`getMsgId` 线上即此串；本项目按同一字节拼法合成）。
pub fn create_message_id(host: &std::net::SocketAddrV4, offset: i64) -> String {
    let mut s = String::with_capacity(28);
    for b in host.ip().octets() {
        s.push_str(&format!("{:02X}", b));
    }
    s.push_str(&format!("{:08X}", host.port() as u32));
    s.push_str(&format!("{:016X}", offset as u64));
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddrV4};
    use std::sync::{Arc, Mutex};

    /// 测试发送口：记录请求，可注错。
    pub struct FakeCheckSender {
        pub sent: Mutex<Vec<(String, RemotingCommand)>>,
        pub fail_with: Mutex<Option<String>>,
    }

    impl FakeCheckSender {
        pub fn new() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                fail_with: Mutex::new(None),
            }
        }
    }

    impl CheckSender for FakeCheckSender {
        fn invoke_check_oneway(
            &self,
            channel_addr: &str,
            request: RemotingCommand,
        ) -> Result<(), String> {
            self.sent
                .lock()
                .unwrap()
                .push((channel_addr.to_string(), request));
            if let Some(e) = self.fail_with.lock().unwrap().clone() {
                return Err(e);
            }
            Ok(())
        }
    }

    fn test_msg() -> MessageExt {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut msg = MessageExt::new("TopicTest", b"hello".to_vec(), host);
        msg.commit_log_offset = 12345;
        msg.queue_offset = 7;
        msg.message.properties.insert(
            crate::common::message::message_const::PROPERTY_UNIQ_KEY.to_string(),
            "TX-UNIQ-1".to_string(),
        );
        msg
    }

    /// 线格式：code=39 + 5 头字段 + body 可解回（topic/queueId 一致）。
    #[test]
    fn check_request_wire_format() {
        let sender = std::sync::Arc::new(FakeCheckSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let header = CheckTransactionStateRequestHeader::new(7, 12345, "TX-UNIQ-1", "TX-UNIQ-1", "OFF-1");
        client.check_producer_transaction_state("PID_TXN", "127.0.0.1:0", &header, &test_msg());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let (addr, req) = &sent[0];
        assert_eq!(addr, "127.0.0.1:0");
        assert_eq!(req.code, RequestCode::CheckTransactionState as i32);
        assert_eq!(req.get_ext_field("tranStateTableOffset"), Some("7"));
        assert_eq!(req.get_ext_field("commitLogOffset"), Some("12345"));
        assert_eq!(req.get_ext_field("msgId"), Some("TX-UNIQ-1"));
        assert_eq!(req.get_ext_field("transactionId"), Some("TX-UNIQ-1"));
        assert_eq!(req.get_ext_field("offsetMsgId"), Some("OFF-1"));
        // body = MessageDecoder.encode：可解回
        let dm = MessageDecoder::decode(req.body.as_ref().unwrap()).expect("body 须可解");
        assert_eq!(dm.topic, "TopicTest");
        assert_eq!(dm.queue_id, 0);
    }

    /// 发送失败被吞掉（Java 73-75 行 catch + log.error）：不抛、不炸。
    #[test]
    fn send_failure_is_swallowed() {
        let sender = FakeCheckSender::new();
        *sender.fail_with.lock().unwrap() = Some("connection refused".to_string());
        let client = Broker2Client::with_sender(sender);
        let header = CheckTransactionStateRequestHeader::new(7, 12345, "m", "m", "o");
        client.check_producer_transaction_state("PID_TXN", "127.0.0.1:9", &header, &test_msg());
    }

    /// Java: `notifyConsumerIdsChanged`（84-102 行）线格式：code=40 +
    /// ext `consumerGroup` + **无 body**（原文全程无 setBody）。
    #[test]
    fn notify_request_wire_format_no_body() {
        let sender = std::sync::Arc::new(FakeCheckSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        client.notify_consumer_ids_changed("group-a", "127.0.0.1:20111");
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let (addr, req) = &sent[0];
        assert_eq!(addr, "127.0.0.1:20111");
        assert_eq!(req.code, RequestCode::NotifyConsumerIdsChanged as i32);
        assert_eq!(req.code, 40);
        assert_eq!(req.get_ext_field("consumerGroup"), Some("group-a"));
        assert!(req.body.is_none(), "notify 请求无 body（Java 原文无 setBody）");
    }

    /// Java 85-88 行 null-group 守卫：空串（Rust 的 null 等价物）记 error 后直接返回，不发包。
    #[test]
    fn notify_empty_group_guarded() {
        let sender = std::sync::Arc::new(FakeCheckSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        client.notify_consumer_ids_changed("", "127.0.0.1:20111");
        assert!(sender.sent.lock().unwrap().is_empty());
    }

    /// notify 发送失败同样吞掉（Java 98-100 行 catch + log.error）。
    #[test]
    fn notify_send_failure_is_swallowed() {
        let sender = FakeCheckSender::new();
        *sender.fail_with.lock().unwrap() = Some("connection refused".to_string());
        let client = Broker2Client::with_sender(sender);
        client.notify_consumer_ids_changed("group-a", "127.0.0.1:9");
    }

    /// `create_message_id` 字节拼法：127.0.0.1:10911 + offset 12345。
    #[test]
    fn message_id_bytes_match_java() {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        assert_eq!(
            create_message_id(&host, 12345),
            "7F00000100002A9F0000000000003039"
        );
    }

    /// 缺 UNIQ_KEY 时回落合成串（IP4B+port4B+offset8B 大写 hex，共 32 字符）。
    #[test]
    fn uniq_id_falls_back_to_created() {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let msg = MessageExt::new("T", b"b".to_vec(), host);
        let id = msg_uniq_id(&msg);
        assert_eq!(id.len(), 32);
        assert!(id.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_lowercase()));
    }

    // ------------------------------------------------------------------
    // callClient / resetOffset / getConsumeStatus 测试 —— 对齐 78-298 行
    // ------------------------------------------------------------------

    use super::{
        encode_consumer_status_agg, encode_reset_offset_body_for_c, BrokerClientDeps,
        BrokerConsumerChannel, MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL,
    };
    use crate::client::client_remoting::{
        decode_reset_offset_body, encode_get_consumer_status_body, ClientRemotingProcessor,
        GetConsumerStatusBody,
    };
    use crate::client::rebalance::MessageQueue as RebalanceMQ;
    use crate::remoting::command::ResponseCode as RC;
    use std::collections::HashMap;

    /// 同步发送口 fake：oneway 记录 + 可注错；sync 按注册回调应答。
    pub struct FakeSyncSender {
        pub sent_oneway: Mutex<Vec<(String, RemotingCommand)>>,
        pub fail_oneway_with: Mutex<Option<String>>,
        pub sync_handler:
            Mutex<Option<Arc<dyn Fn(&str, &RemotingCommand) -> Result<RemotingCommand, String> + Send + Sync>>>,
    }

    impl FakeSyncSender {
        pub fn new() -> Self {
            Self {
                sent_oneway: Mutex::new(Vec::new()),
                fail_oneway_with: Mutex::new(None),
                sync_handler: Mutex::new(None),
            }
        }
    }

    impl CheckSender for FakeSyncSender {
        fn invoke_check_oneway(
            &self,
            channel_addr: &str,
            request: RemotingCommand,
        ) -> Result<(), String> {
            self.sent_oneway
                .lock()
                .unwrap()
                .push((channel_addr.to_string(), request));
            if let Some(e) = self.fail_oneway_with.lock().unwrap().clone() {
                return Err(e);
            }
            Ok(())
        }

        fn invoke_call_sync(
            &self,
            channel_addr: &str,
            request: RemotingCommand,
        ) -> Result<RemotingCommand, String> {
            match self.sync_handler.lock().unwrap().clone() {
                Some(h) => h(channel_addr, &request),
                None => Err("no sync handler".to_string()),
            }
        }
    }

    /// `BrokerClientDeps` fake：队列数/位点/通道表全可配。
    struct FakeDeps {
        broker_name: String,
        write_queues: Option<i32>,
        consumer_offsets: HashMap<i32, i64>,
        max_offsets: HashMap<i32, i64>,
        by_time_offsets: HashMap<i32, i64>,
        channels: Vec<BrokerConsumerChannel>,
    }

    impl FakeDeps {
        fn new(broker_name: &str, write_queues: i32) -> Self {
            Self {
                broker_name: broker_name.to_string(),
                write_queues: Some(write_queues),
                consumer_offsets: HashMap::new(),
                max_offsets: HashMap::new(),
                by_time_offsets: HashMap::new(),
                channels: Vec::new(),
            }
        }

        fn ch(addr: &str, client_id: &str) -> BrokerConsumerChannel {
            BrokerConsumerChannel {
                client_id: client_id.to_string(),
                channel_addr: addr.to_string(),
                version: MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL,
            }
        }
    }

    impl BrokerClientDeps for FakeDeps {
        fn broker_name(&self) -> &str {
            &self.broker_name
        }
        fn write_queue_nums(&self, _topic: &str) -> Option<i32> {
            self.write_queues
        }
        fn query_consumer_offset(&self, _group: &str, _topic: &str, queue_id: i32) -> i64 {
            self.consumer_offsets.get(&queue_id).copied().unwrap_or(-1)
        }
        fn max_offset_in_queue(&self, _topic: &str, queue_id: i32) -> i64 {
            self.max_offsets.get(&queue_id).copied().unwrap_or(0)
        }
        fn offset_in_queue_by_time(&self, _topic: &str, queue_id: i32, _ts: i64) -> i64 {
            self.by_time_offsets.get(&queue_id).copied().unwrap_or(0)
        }
        fn consumer_channels(&self, _group: &str) -> Vec<BrokerConsumerChannel> {
            self.channels.clone()
        }
        // Wave B6 新增口：本 fake 只走客户端扇出分支（`reset_offset_ex` /
        // `get_consume_status`），服务端分支由 `admin_processor` 自带 fake 覆盖；
        // 此处给不干扰旧断言的默认值。
        fn use_server_side_reset_offset(&self) -> bool {
            false
        }
        fn is_slave(&self) -> bool {
            false
        }
        fn read_queue_nums(&self, _topic: &str) -> Option<i32> {
            self.write_queues
        }
        fn subscription_group_exists(&self, _group: &str) -> bool {
            true
        }
        fn min_offset_in_queue(&self, _topic: &str, _queue_id: i32) -> i64 {
            0
        }
        fn assign_reset_offset(&self, _topic: &str, _group: &str, _queue_id: i32, _offset: i64) {
        }
    }

    fn reset_deps_two_queues() -> FakeDeps {
        let mut d = FakeDeps::new("broker-a", 2);
        d.consumer_offsets.insert(0, 10);
        d.consumer_offsets.insert(1, 20);
        d.max_offsets.insert(0, 100);
        d.max_offsets.insert(1, 5);
        d.by_time_offsets.insert(0, 50);
        d.by_time_offsets.insert(1, -3);
        d.channels = vec![
            FakeDeps::ch("127.0.0.1:20111", "cid-1"),
            FakeDeps::ch("127.0.0.1:20112", "cid-2"),
        ];
        d
    }

    /// Java 78-82 行：callClient 往返——请求原样下发、回包原样返回。
    #[test]
    fn call_client_round_trip() {
        let sender = FakeSyncSender::new();
        *sender.sync_handler.lock().unwrap() = Some(Arc::new(|addr: &str, req: &RemotingCommand| {
            assert_eq!(addr, "127.0.0.1:20111");
            assert_eq!(req.code, RequestCode::GetConsumerStatusFromClient as i32);
            let mut resp = RemotingCommand::create_response(RC::Success, req.opaque);
            resp.body = Some(b"pong".to_vec());
            Ok(resp)
        }));
        let client = Broker2Client::with_sender(sender);
        let mut req = RemotingCommand::create_request(RequestCode::GetConsumerStatusFromClient);
        req.set_ext_field("topic", "T");
        req.set_ext_field("group", "G");
        let resp = client.call_client("127.0.0.1:20111", req).expect("须回包");
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.body, Some(b"pong".to_vec()));
    }

    /// callClient 发送异常向上传（Java 80 行 throws 三异常；Rust 以 Err 承载）。
    #[test]
    fn call_client_error_propagates() {
        let sender = FakeSyncSender::new();
        *sender.sync_handler.lock().unwrap() = Some(Arc::new(|_, _: &RemotingCommand| {
            Err("connection refused".to_string())
        }));
        let client = Broker2Client::with_sender(sender);
        let req = RemotingCommand::create_request(RequestCode::GetConsumerStatusFromClient);
        assert!(client.call_client("127.0.0.1:9", req).is_err());
    }

    /// Java 104-217 行主路径：`timeStamp == -1` 取 max；`isForce=false` 时取
    /// `min(timeStampOffset, consumerOffset)`；请求码 220 + 头三字段 + body 可解；
    /// 双 channel 各收一条 oneway；回包 SUCCESS + 同表 body。
    #[test]
    fn reset_offset_main_path_min_semantics() {
        let sender = Arc::new(FakeSyncSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let deps = reset_deps_two_queues();
        let resp = client.reset_offset(&deps, "TopicA", "G", -1, false, 7);
        assert_eq!(resp.code, RC::Success as i32);
        // 回包体 = offsetTable（q0: min(100,10)=10；q1: min(5,20)=5）
        let body = decode_reset_offset_body(resp.body.as_ref().unwrap()).unwrap();
        assert_eq!(body.offset_table.len(), 2);
        assert!(body.offset_table.contains(&(
            RebalanceMQ { topic: "TopicA".to_string(), broker_name: "broker-a".to_string(), queue_id: 0 },
            10
        )));
        assert!(body.offset_table.contains(&(
            RebalanceMQ { topic: "TopicA".to_string(), broker_name: "broker-a".to_string(), queue_id: 1 },
            5
        )));
        // 发射：双 channel 各一条 oneway，码 220，头 topic/group/timestamp
        let sent = sender.sent_oneway.lock().unwrap();
        assert_eq!(sent.len(), 2);
        for (addr, req) in sent.iter() {
            assert!(addr == "127.0.0.1:20111" || addr == "127.0.0.1:20112");
            assert_eq!(req.code, RequestCode::ResetConsumerClientOffset as i32);
            assert_eq!(req.code, 220);
            assert_eq!(req.get_ext_field("topic"), Some("TopicA"));
            assert_eq!(req.get_ext_field("group"), Some("G"));
            assert_eq!(req.get_ext_field("timestamp"), Some("-1"));
            // Java 168-173 行：reset 请求带 body（与 notify 的无 body 不同）
            let wire = decode_reset_offset_body(req.body.as_ref().unwrap()).unwrap();
            assert_eq!(wire.offset_table, body.offset_table);
        }
    }

    /// `isForce=true` 取时间位点；负时间位点钳 0（Java 144-147 行 warn 分支）。
    #[test]
    fn reset_offset_force_and_negative_clamp() {
        let sender = Arc::new(FakeSyncSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let deps = reset_deps_two_queues();
        let resp = client.reset_offset_ex(&deps, "TopicA", "G", 1720000000000, true, false, 8);
        assert_eq!(resp.code, RC::Success as i32);
        let body = decode_reset_offset_body(resp.body.as_ref().unwrap()).unwrap();
        // q0: by_time 50（force）；q1: by_time -3 → 钳 0（force 下仍 0）
        assert!(body.offset_table.contains(&(
            RebalanceMQ { topic: "TopicA".to_string(), broker_name: "broker-a".to_string(), queue_id: 0 },
            50
        )));
        assert!(body.offset_table.contains(&(
            RebalanceMQ { topic: "TopicA".to_string(), broker_name: "broker-a".to_string(), queue_id: 1 },
            0
        )));
        // 请求头 timestamp 落请求（Java 159 行 setTimestamp）
        let sent = sender.sent_oneway.lock().unwrap();
        assert_eq!(sent[0].1.get_ext_field("timestamp"), Some("1720000000000"));
    }

    /// Java 112-118 行：topic 未建档 → SYSTEM_ERROR + 同文 remark。
    #[test]
    fn reset_offset_missing_topic() {
        let sender = FakeSyncSender::new();
        let client = Broker2Client::with_sender(sender);
        let mut deps = reset_deps_two_queues();
        deps.write_queues = None;
        let resp = client.reset_offset(&deps, "NoTopic", "G", -1, false, 1);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("[reset-offset] reset offset failed, no topic in this broker. topic=NoTopic")
        );
    }

    /// Java 130-134 行：`queryOffset == -1` → SYSTEM_ERROR（`"THe"` 拼写逐字保留）。
    #[test]
    fn reset_offset_unknown_group_minus_one() {
        let sender = FakeSyncSender::new();
        let client = Broker2Client::with_sender(sender);
        let mut deps = reset_deps_two_queues();
        deps.consumer_offsets.clear();
        let resp = client.reset_offset(&deps, "TopicA", "G", -1, false, 1);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("THe consumer group <G> not exist"));
    }

    /// Java 201-210 行：组无在线 channel → CONSUMER_NOT_ONLINE(206) + 同文 remark。
    #[test]
    fn reset_offset_consumer_not_online() {
        let sender = FakeSyncSender::new();
        let client = Broker2Client::with_sender(sender);
        let mut deps = reset_deps_two_queues();
        deps.channels.clear();
        let resp = client.reset_offset(&deps, "TopicA", "G", -1, false, 1);
        assert_eq!(resp.code, RC::ConsumerNotOnline as i32);
        assert_eq!(resp.code, 206);
        assert_eq!(
            resp.remark.as_deref(),
            Some("Consumer not online, so can not reset offset, Group: G Topic: TopicA Timestamp: -1")
        );
    }

    /// Java 192-199 行：低版本 channel → SYSTEM_ERROR + 版本 remark，直接返回。
    #[test]
    fn reset_offset_old_version_rejected() {
        let sender = Arc::new(FakeSyncSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let mut deps = reset_deps_two_queues();
        deps.channels[0].version = MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL - 1;
        let resp = client.reset_offset(&deps, "TopicA", "G", -1, false, 1);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert!(resp
            .remark
            .as_deref()
            .unwrap()
            .starts_with("the client does not support this feature. version="));
        // 低版本直接返回：该 channel 之前/之后均无 oneway 发射
        assert!(sender.sent_oneway.lock().unwrap().is_empty());
    }

    /// Java 188-190 行：单 channel 发送异常吞掉记 error——整体仍 SUCCESS，且不影响后续 channel。
    #[test]
    fn reset_offset_oneway_error_swallowed() {
        let sender = Arc::new(FakeSyncSender::new());
        *sender.fail_oneway_with.lock().unwrap() = Some("broken pipe".to_string());
        let client = Broker2Client::with_sender(sender.clone());
        let deps = reset_deps_two_queues();
        let resp = client.reset_offset(&deps, "TopicA", "G", -1, false, 1);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(sender.sent_oneway.lock().unwrap().len(), 2);
    }

    /// `isC=true` 分支（Java 162-167 行）：裸表编码走 `ResetOffsetBodyForC` 集合形态。
    #[test]
    fn reset_offset_for_c_wire_shape() {
        let sender = Arc::new(FakeSyncSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let deps = reset_deps_two_queues();
        let resp = client.reset_offset_ex(&deps, "TopicA", "G", -1, false, true, 9);
        assert_eq!(resp.code, RC::Success as i32);
        // 请求 body 为 ForC 集合形态（含 offset 键）；回包体仍为 ResetOffsetBody（Java 213-215 行）
        let sent = sender.sent_oneway.lock().unwrap();
        let wire = String::from_utf8(sent[0].1.body.clone().unwrap()).unwrap();
        assert!(wire.starts_with("{\"offsetTable\":["));
        assert!(wire.contains("\"offset\":10"));
        let back = decode_reset_offset_body(resp.body.as_ref().unwrap()).unwrap();
        assert_eq!(back.offset_table.len(), 2);
    }

    /// ForC 编码黄金字节（`MessageQueueForC.java` 原文待复核，见函数注）。
    #[test]
    fn for_c_golden_bytes() {
        let table = vec![(
            RebalanceMQ { topic: "TopicA".to_string(), broker_name: "broker-a".to_string(), queue_id: 0 },
            123,
        )];
        let bytes = encode_reset_offset_body_for_c(&table);
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            "{\"offsetTable\":[{\"brokerName\":\"broker-a\",\"offset\":123,\"queueId\":0,\"topic\":\"TopicA\"}]}"
        );
        assert_eq!(
            String::from_utf8(encode_reset_offset_body_for_c(&[])).unwrap(),
            "{\"offsetTable\":[]}"
        );
    }

    /// 聚合体编码黄金字节（`GetConsumerStatusBody{consumerTable}` broker 侧形态）。
    #[test]
    fn consume_status_agg_golden_bytes() {
        let table = vec![(
            "cid-1".to_string(),
            vec![(
                RebalanceMQ { topic: "T".to_string(), broker_name: "b".to_string(), queue_id: 0 },
                9,
            )],
        )];
        assert_eq!(
            String::from_utf8(encode_consumer_status_agg(&table)).unwrap(),
            "{\"consumerTable\":{\"cid-1\":{{\"brokerName\":\"b\",\"queueId\":0,\"topic\":\"T\"}:9}}}"
        );
        assert_eq!(
            String::from_utf8(encode_consumer_status_agg(&[])).unwrap(),
            "{\"consumerTable\":{}}"
        );
    }

    fn status_reply(
        opaque: i64,
        table: Vec<(RebalanceMQ, i64)>,
    ) -> RemotingCommand {
        let mut resp = RemotingCommand::create_response(RC::Success, opaque);
        resp.body = Some(encode_get_consumer_status_body(&GetConsumerStatusBody {
            message_queue_table: table,
        }));
        resp
    }

    fn mq(topic: &str, broker: &str, qid: i32) -> RebalanceMQ {
        RebalanceMQ { topic: topic.to_string(), broker_name: broker.to_string(), queue_id: qid }
    }

    /// Java 230-298 行主路径：双 client fan-out → 聚合回包；请求码 221 + 头二字段。
    #[test]
    fn get_consume_status_fan_out_aggregate() {
        let sender = Arc::new(FakeSyncSender::new());
        *sender.sync_handler.lock().unwrap() = Some(Arc::new(|addr: &str, req: &RemotingCommand| {
            assert_eq!(req.code, RequestCode::GetConsumerStatusFromClient as i32);
            assert_eq!(req.code, 221);
            assert_eq!(req.get_ext_field("topic"), Some("TopicA"));
            assert_eq!(req.get_ext_field("group"), Some("G"));
            let table = if addr == "127.0.0.1:20111" {
                vec![(mq("TopicA", "broker-a", 0), 11)]
            } else {
                vec![(mq("TopicA", "broker-a", 1), 22)]
            };
            Ok(status_reply(req.opaque, table))
        }));
        let client = Broker2Client::with_sender(sender.clone());
        let deps = reset_deps_two_queues();
        let resp = client.get_consume_status(&deps, "TopicA", "G", None, 3);
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 双 client 聚合（Java 272 行 put(clientId, table)）
        assert!(wire.contains("\"cid-1\""));
        assert!(wire.contains("\"cid-2\""));
        assert!(wire.contains(":11"));
        assert!(wire.contains(":22"));
        // sync 经 callClient 下发到双地址
        assert_eq!(sender.sent_oneway.lock().unwrap().len(), 0);
    }

    /// Java 287-289 行：`originClientId` 指定 → 命中后 break（仅发一条）。
    #[test]
    fn get_consume_status_origin_filter_breaks() {
        let sender = Arc::new(FakeSyncSender::new());
        let hits = Arc::new(Mutex::new(Vec::new()));
        let h = hits.clone();
        *sender.sync_handler.lock().unwrap() = Some(Arc::new(move |addr: &str, req: &RemotingCommand| {
            h.lock().unwrap().push(addr.to_string());
            Ok(status_reply(req.opaque, vec![(mq("TopicA", "broker-a", 0), 1)]))
        }));
        let client = Broker2Client::with_sender(sender);
        let deps = reset_deps_two_queues();
        let resp = client.get_consume_status(&deps, "TopicA", "G", Some("cid-2"), 3);
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("\"cid-2\""));
        assert!(!wire.contains("\"cid-1\""));
        assert_eq!(*hits.lock().unwrap(), vec!["127.0.0.1:20112".to_string()]);
    }

    /// Java 242-248 行：空表 → SYSTEM_ERROR + 同文 remark。
    #[test]
    fn get_consume_status_no_consumer_online() {
        let sender = FakeSyncSender::new();
        let client = Broker2Client::with_sender(sender);
        let mut deps = reset_deps_two_queues();
        deps.channels.clear();
        let resp = client.get_consume_status(&deps, "TopicA", "G", None, 3);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("No Any Consumer online in the consumer group: [G]")
        );
    }

    /// Java 253-259 行：低版本 → SYSTEM_ERROR，直接返回。
    #[test]
    fn get_consume_status_old_version_rejected() {
        let sender = FakeSyncSender::new();
        let client = Broker2Client::with_sender(sender);
        let mut deps = reset_deps_two_queues();
        deps.channels[0].version = MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL - 1;
        let resp = client.get_consume_status(&deps, "TopicA", "G", None, 3);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert!(resp
            .remark
            .as_deref()
            .unwrap()
            .starts_with("the client does not support this feature. version="));
    }

    /// Java 281-285 行：单 client 同步异常吞掉记 error——另一 client 结果仍聚合，整体 SUCCESS。
    #[test]
    fn get_consume_status_sync_error_swallowed() {
        let sender = FakeSyncSender::new();
        *sender.sync_handler.lock().unwrap() = Some(Arc::new(|addr: &str, req: &RemotingCommand| {
            if addr == "127.0.0.1:20111" {
                return Err("timeout".to_string());
            }
            Ok(status_reply(req.opaque, vec![(mq("TopicA", "broker-a", 1), 22)]))
        }));
        let client = Broker2Client::with_sender(sender);
        let deps = reset_deps_two_queues();
        let resp = client.get_consume_status(&deps, "TopicA", "G", None, 3);
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(!wire.contains("\"cid-1\""));
        assert!(wire.contains("\"cid-2\""));
    }

    /// 闭环：reset 下发的 220 请求体 → client 侧 `ClientRemotingProcessor::reset_offset`
    /// 落位验证（Java `ClientRemotingProcessor.java` 148-162 行分支；读 client_remoting
    /// 220 分支现状复用其 `on_reset_offset` 回调与 `ResetOffsetBody` 编解码）。
    #[test]
    fn reset_request_body_lands_on_client_processor() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let sender = Arc::new(FakeSyncSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let deps = reset_deps_two_queues();
        client.reset_offset(&deps, "TopicA", "G", -1, false, 1);
        let sent = sender.sent_oneway.lock().unwrap();
        assert!(!sent.is_empty());
        // Java `RemotingCommand:430-456 makeCustomHeaderToNet`：primitive `isForce`
        // 反射装箱永不 null → 线上恒 `isForce=false`（Broker2Client 从不 setForce）。
        let ext = &sent[0].1.ext_fields;
        assert_eq!(ext.get("topic").map(String::as_str), Some("TopicA"));
        assert_eq!(ext.get("group").map(String::as_str), Some("G"));
        assert!(ext.contains_key("timestamp"));
        assert_eq!(ext.get("isForce").map(String::as_str), Some("false"));
        let proc = ClientRemotingProcessor::new("127.0.0.1:10911");
        let hits = Arc::new(AtomicUsize::new(0));
        let landed: Arc<Mutex<Vec<(String, i32, i64)>>> = Arc::new(Mutex::new(Vec::new()));
        let (h, l) = (hits.clone(), landed.clone());
        proc.set_on_reset_offset(Arc::new(move |t: &str, q: i32, o: i64| {
            h.fetch_add(1, Ordering::SeqCst);
            l.lock().unwrap().push((t.to_string(), q, o));
        }));
        // 双 channel 请求体一致，任取一条在 client 侧落位
        let resp = proc.reset_offset(&sent[0].1);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        let mut got = landed.lock().unwrap().clone();
        got.sort();
        assert_eq!(
            got,
            vec![
                ("TopicA".to_string(), 0, 10),
                ("TopicA".to_string(), 1, 5),
            ]
        );
    }
}
