//! broker 客户端会话管理 —— 1:1 对齐：
//! - `org.apache.rocketmq.broker.client.ConsumerManager` / `ProducerManager`
//!   / `ConsumerGroupInfo` / `ClientChannelInfo`
//! - `org.apache.rocketmq.broker.processor.ClientManageProcessor`
//!   （HEART_BEAT / UNREGISTER_CLIENT / CHECK_CLIENT_CONFIG）
//! - `org.apache.rocketmq.broker.processor.ConsumerManageProcessor`
//!   （GET_CONSUMER_LIST_BY_GROUP / UPDATE_CONSUMER_OFFSET / QUERY_CONSUMER_OFFSET）
//! - `org.apache.rocketmq.broker.offset.ConsumerOffsetManager`
//!
//! Java 版会话与 Channel 生命周期绑定（channelInactive 摘除）；std-only 版
//! `RemotingServer` 的 dispatch 不透传 channel → 以 clientId 为会话键，
//! 心跳时间戳超时摘除（对齐 scanNotActiveChannel 的兜底语义）。

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::common::heartbeat_data::HeartbeatData;
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};

// ---------------------------------------------------------------------------
// 会话数据 —— 对齐 org.apache.rocketmq.broker.client.*
// ---------------------------------------------------------------------------

/// Java: ClientChannelInfo（channel 简化为 clientId + 最近心跳）
#[derive(Debug, Clone)]
pub struct ClientChannelInfo {
    /// Java: clientId（IP@instanceName@randomUUID 的生产端格式）
    pub client_id: String,
    /// Java: channel 最近活跃时间（System.currentTimeMillis）
    pub last_update_timestamp: i64,
}

/// Java: ConsumerGroupInfo —— group → 在线消费者集合
#[derive(Debug, Default)]
pub struct ConsumerGroupInfo {
    /// Java: clientChannelInfoTable: channelId → ClientChannelInfo
    pub channel_info_table: Mutex<HashMap<String, ClientChannelInfo>>,
}

impl ConsumerGroupInfo {
    /// Java: getAllClientId —— 无序通道表的全量 clientId
    pub fn get_all_client_id(&self) -> Vec<String> {
        let table = self.channel_info_table.lock().unwrap();
        table.keys().cloned().collect()
    }
}

/// Java: ConsumerManager（consumerTable: group → ConsumerGroupInfo）
/// + `consumerIdsChangeListener` 的 changed 计算输入（`registerConsumer` 返回 r1||r2）。
pub struct ConsumerManager {
    /// Java: consumerTable
    consumer_table: Mutex<HashMap<String, ConsumerGroupInfo>>,
    /// OUR DEVIATION（Java 无此表）：Java 的连接即 `ClientChannelInfo.channel`
    ///（Netty 常驻通道，notify 直发）；std-only `dispatch` 不透传 channel，
    /// 心跳 `HeartbeatData` body 亦无地址字段——本项目客户端心跳发送端须额外
    /// 供应 `clientAddr` ext 字段（其 `ClientRemotingProcessor` 监听地址，
    /// 即 broker 回连目标），此处按 clientId 记录；缺失记 ""，
    /// changed-notify 下发时跳过该成员（注册不受影响）。
    channel_addrs: Mutex<HashMap<String, String>>,
    /// Java: `ConsumerGroupInfo.subscriptionTable`（topic → SubscriptionData），按组持有。
    /// 此处存精简形态 topic → (subString, subVersion)，仅用于 changed（r2）计算，
    /// 过滤语义（`ConsumerFilterManager`）不在本文件范围。
    subscriptions: Mutex<HashMap<String, HashMap<String, (String, i64)>>>,
}

impl ConsumerManager {
    pub fn new() -> Self {
        Self {
            consumer_table: Mutex::new(HashMap::new()),
            channel_addrs: Mutex::new(HashMap::new()),
            subscriptions: Mutex::new(HashMap::new()),
        }
    }

    /// Java: registerConsumer —— 心跳注册；返回 changed（r1：新 channel）。
    /// 无 body 的 ext 回落路径专用：订阅表不动（无订阅信息，不可清空现存订阅），
    /// 地址表不动（无 `clientAddr`，不可清除已知地址）。
    pub fn register_consumer(&self, group: &str, client_id: &str) -> bool {
        let mut table = self.consumer_table.lock().unwrap();
        let info = table.entry(group.to_string()).or_default();
        let is_new = {
            let mut channels = info.channel_info_table.lock().unwrap();
            let is_new = !channels.contains_key(client_id);
            channels.insert(client_id.to_string(), ClientChannelInfo {
                client_id: client_id.to_string(),
                last_update_timestamp: now_millis(),
            });
            is_new
        };
        is_new
    }

    /// Java: `ConsumerManager#registerConsumer(group, clientChannelInfo, consumeType,
    /// messageModel, consumeFromWhere, subList, isNotifyConsumerIdsChangedEnable)`
    /// 的 changed 计算（r1||r2），`consumeType/messageModel/consumeFromWhere` 的
    /// 分组存储在本文件范围外（仅 rebalance 消费模式相关），只取 changed 语义：
    /// - r1：`ConsumerGroupInfo#updateChannel` —— 新 channel（本表无此 clientId）→ true，
    ///   存量 channel 仅刷新 `lastUpdateTimestamp` → false；
    /// - r2：`ConsumerGroupInfo#updateSubscription` —— 新增 topic → true；
    ///   存量 topic 被本次心跳遗漏 → 删除 + true；
    ///   同 topic 且 `subVersion` 更大 → 仅替换，**不算 changed**（4.9.2 原文
    ///   该分支未置 `updated`，此处逐行对齐该“静默替换”行为）；
    ///   同 topic 且版本不更大 → 保留旧值。
    ///
    /// `channel_addr` 为 "" 时保留地址表旧值（见字段注）；`sub_table` 为
    /// topic → (subString, subVersion)。
    pub fn register_consumer_with_subscription(
        &self,
        group: &str,
        client_id: &str,
        channel_addr: &str,
        sub_table: &HashMap<String, (String, i64)>,
    ) -> bool {
        // r1 —— 对齐 updateChannel：新 client → true，存量仅刷新时间戳
        let r1 = {
            let mut table = self.consumer_table.lock().unwrap();
            let info = table.entry(group.to_string()).or_default();
            let mut channels = info.channel_info_table.lock().unwrap();
            let is_new = !channels.contains_key(client_id);
            channels.insert(client_id.to_string(), ClientChannelInfo {
                client_id: client_id.to_string(),
                last_update_timestamp: now_millis(),
            });
            is_new
        };
        if !channel_addr.is_empty() {
            self.channel_addrs
                .lock()
                .unwrap()
                .insert(client_id.to_string(), channel_addr.to_string());
        }
        // r2 —— 对齐 updateSubscription（组级订阅表，本次心跳 last-writer-wins）
        let mut subs = self.subscriptions.lock().unwrap();
        let group_subs = subs.entry(group.to_string()).or_default();
        let mut r2 = false;
        for (topic, (sub_string, sub_version)) in sub_table {
            match group_subs.get(topic) {
                None => {
                    group_subs.insert(topic.clone(), (sub_string.clone(), *sub_version));
                    r2 = true;
                }
                Some((_, old_version)) if *sub_version > *old_version => {
                    group_subs.insert(topic.clone(), (sub_string.clone(), *sub_version));
                    // Java 原文该分支只替换、不置 updated（静默替换）
                }
                _ => {}
            }
        }
        let mut removed = Vec::new();
        for topic in group_subs.keys() {
            if !sub_table.contains_key(topic) {
                removed.push(topic.clone());
            }
        }
        for topic in removed {
            group_subs.remove(&topic);
            r2 = true;
        }
        r1 || r2
    }

    /// changed-notify 下发快照：组内成员 (clientId, channelAddr?)。
    /// Java: `ConsumerGroupInfo#getAllChannel`（notify 逐 channel 下发目标）。
    /// 地址缺失（无 `clientAddr` 心跳）时 `None`，调用方跳过该成员。
    pub fn group_notify_targets(&self, group: &str) -> Vec<(String, Option<String>)> {
        let ids: Vec<String> = {
            let table = self.consumer_table.lock().unwrap();
            match table.get(group) {
                Some(info) => info.get_all_client_id(),
                None => return Vec::new(),
            }
        };
        let addrs = self.channel_addrs.lock().unwrap();
        ids.into_iter()
            .map(|id| {
                let addr = addrs.get(&id).cloned();
                (id, addr)
            })
            .collect()
    }

    /// Java: unregisterConsumer —— 按 clientId 摘除；空组一并删除
    pub fn unregister_consumer(&self, group: &str, client_id: &str) {
        let mut table = self.consumer_table.lock().unwrap();
        if let Some(info) = table.get(group) {
            info.channel_info_table
                .lock()
                .unwrap()
                .remove(client_id);
            if info
                .channel_info_table
                .lock()
                .unwrap()
                .is_empty()
            {
                table.remove(group);
            }
        }
    }

    /// Java: getConsumerGroupInfo
    pub fn get_consumer_group_info(&self, group: &str) -> Option<ConsumerGroupInfoSnapshot> {
        let table = self.consumer_table.lock().unwrap();
        table.get(group).map(|info| ConsumerGroupInfoSnapshot {
            client_ids: info.get_all_client_id(),
        })
    }
}

/// ConsumerGroupInfo 的只读快照（避免跨锁借用）
pub struct ConsumerGroupInfoSnapshot {
    pub client_ids: Vec<String>,
}

/// Java: ProducerManager（producerTable: group → channel 表）
#[derive(Default)]
pub struct ProducerManager {
    /// Java: `groupChannelTable: group → (Channel → ClientChannelInfo)`。
    /// std-only 无 Netty Channel：回查是 broker 另起 TCP 连回 producer 的
    /// 监听地址（`ClientRemotingProcessor` 所在），此处以 clientId 字符串
    /// 承载该地址（注册时 `clientId = producer 监听 addr`，
    /// 见 `get_available_channel` 注释）。
    producer_table: Mutex<HashMap<String, Vec<String>>>,
    /// Java: `PositiveAtomicCounter positiveAtomicCounter` ——
    /// `getAvailableChannel` 的轮询游标（`incrementAndGet() % size`）。
    round_robin: AtomicUsize,
}

impl ProducerManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: registerProducer —— 会话表幂等（同 clientId 重复注册只刷新）
    pub fn register_producer(&self, group: &str, client_id: &str) {
        let mut table = self.producer_table.lock().unwrap();
        let channels = table.entry(group.to_string()).or_default();
        if !channels.iter().any(|c| c == client_id) {
            channels.push(client_id.to_string());
        }
    }

    /// Java: unregisterProducer
    pub fn unregister_producer(&self, group: &str, client_id: &str) {
        let mut table = self.producer_table.lock().unwrap();
        if let Some(channels) = table.get_mut(group) {
            channels.retain(|c| c != client_id);
            if channels.is_empty() {
                table.remove(group);
            }
        }
    }

    /// Java: `ProducerManager#getAvailableChannel(groupId)`（134-172 行）。
    ///
    /// - `groupId == null` → `None`（Rust 无 null：空串走“查无此组”分支，
    ///   同样 warn + `None`，见下）；
    /// - 组不存在 → warn `Check transaction failed, channel table is empty. groupId={}`
    ///   + `None`；组内无通道 → warn `Channel list is empty. groupId={}` + `None`；
    /// - 否则轮询起点连探 `GET_AVAILABLE_CHANNEL_RETRY_COUNT = 3` 次。
    ///
    /// 通道存活判定（`channel.isActive() && channel.isWritable()`）：
    /// Netty 状态在 std-only 无对应物——回查连接是“用时现建、用完即关”
    /// 的 TCP 短连（见 `Broker2Client`），无常驻 channel 可探活；
    /// 此处通道恒视为可用，首探即中（`lastActiveChannel` 回退位恒为末探通道，
    /// 形状与原文一致）。
    pub fn get_available_channel(&self, group_id: &str) -> Option<String> {
        const GET_AVAILABLE_CHANNEL_RETRY_COUNT: usize = 3;
        let table = self.producer_table.lock().unwrap();
        let channels = match table.get(group_id) {
            Some(c) => c,
            None => {
                eprintln!(
                    "Check transaction failed, channel table is empty. groupId={}",
                    group_id
                );
                return None;
            }
        };
        let size = channels.len();
        if size == 0 {
            eprintln!("Channel list is empty. groupId={}", group_id);
            return None;
        }
        // Java: index = positiveAtomicCounter.incrementAndGet() % size
        // （PositiveAtomicCounter 从 0 起 incrementAndGet 首值为 1；
        // 此处 fetch_add 返回旧值，等价于首值为 0 的轮询——相对偏移恒定，
        // 多通道轮转语义一致）
        let mut index = self.round_robin.fetch_add(1, Ordering::SeqCst) % size;
        let mut last_active: Option<String> = None;
        let mut count = 0;
        while count < GET_AVAILABLE_CHANNEL_RETRY_COUNT {
            let channel = &channels[index];
            // Java: isOk = channel.isActive() && channel.isWritable() ——
            // 恒 true（见上），首探即返回
            let is_ok = true;
            if is_ok {
                return Some(channel.clone());
            }
            last_active = Some(channel.clone());
            index = (index + 1) % size;
            count += 1;
        }
        last_active
    }
}

// ---------------------------------------------------------------------------
// ConsumerOffsetManager —— 对齐 org.apache.rocketmq.broker.offset.ConsumerOffsetManager
// ---------------------------------------------------------------------------

/// Java: ConsumerOffsetManager（offsetTable: "group@topic@queueId" → offset）
pub struct ConsumerOffsetManager {
    /// Java: offsetTable（复合键拆为元组）
    offset_table: Mutex<HashMap<(String, String, i32), i64>>,
}

impl ConsumerOffsetManager {
    pub fn new() -> Self {
        Self {
            offset_table: Mutex::new(HashMap::new()),
        }
    }

    /// Java: commitOffset(clientHost, group, topic, queueId, offset) —— put 后 persist
    pub fn commit_offset(&self, group: &str, topic: &str, queue_id: i32, offset: i64) {
        self.offset_table
            .lock()
            .unwrap()
            .insert((group.to_string(), topic.to_string(), queue_id), offset);
    }

    /// Java: queryOffset —— 无记录返回 -1
    pub fn query_offset(&self, group: &str, topic: &str, queue_id: i32) -> i64 {
        self.offset_table
            .lock()
            .unwrap()
            .get(&(group.to_string(), topic.to_string(), queue_id))
            .copied()
            .unwrap_or(-1)
    }
}

// ---------------------------------------------------------------------------
// 处理器上下文与入口 —— 对齐 BrokerController 持有的三个 manager
// ---------------------------------------------------------------------------

/// Java: `ConsumerIdsChangeListener#handle(ConsumerGroupEvent.CHANGE, group, channels)`
/// + `DefaultConsumerIdsChangeListener`（CHANGE 事件逐 channel
/// `broker2Client.notifyConsumerIdsChanged(chl, group)`；受
/// `brokerConfig.isNotifyConsumerIdsChangedEnable` 门控，默认 true）。
///
/// 本 trait 即该监听链的 std-only 钩子：`ClientManageContext` 持有它，
/// 心跳 computed-changed 后逐成员调用；生产实现为 `Broker2Client`
///（见 broker2client.rs 的 `impl NotifySender`），单测注入 fake
///（同 check_service.rs 的 FakeSender 模式）。
pub trait NotifySender: Send + Sync {
    /// Java: `Broker2Client#notifyConsumerIdsChanged(channel, consumerGroup)`（84-102 行）
    fn notify_consumer_ids_changed(&self, group: &str, channel_addr: &str);
}

/// broker 会话层上下文（Java: brokerController 的 consumerManager /
/// producerManager / consumerOffsetManager + consumerIdsChangeListener）
pub struct ClientManageContext {
    pub consumer_manager: ConsumerManager,
    pub producer_manager: ProducerManager,
    pub consumer_offset_manager: ConsumerOffsetManager,
    /// Java: `consumerIdsChangeListener`（CHANGE 事件出口）。
    /// `None` = 未装配（旧 ext 路径/无需 notify 的单测）；`Some` = 使能 changed-notify。
    /// Java 侧门控 `brokerConfig.isNotifyConsumerIdsChangedEnable`（默认 true）
    /// 在本 ctx 无 BrokerConfig——hook 置入即视为使能。
    notify_sender: Mutex<Option<Arc<dyn NotifySender>>>,
}

impl ClientManageContext {
    pub fn new() -> Self {
        Self {
            consumer_manager: ConsumerManager::new(),
            producer_manager: ProducerManager::new(),
            consumer_offset_manager: ConsumerOffsetManager::new(),
            notify_sender: Mutex::new(None),
        }
    }

    /// 装配 changed-notify 出口（Java: BrokerController 装配
    /// `DefaultConsumerIdsChangeListener` + `Broker2Client`）。
    pub fn set_notify_sender(&self, sender: Arc<dyn NotifySender>) {
        *self.notify_sender.lock().unwrap() = Some(sender);
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Java: ClientManageProcessor#processRequest（HEART_BEAT / UNREGISTER_CLIENT）
pub fn client_manage_processor(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
    match RequestCode::from_i32(request.code) {
        Some(RequestCode::HeartBeat) => heart_beat(ctx, request),
        Some(RequestCode::UnregisterClient) => unregister_client(ctx, request),
        _ => {
            // Java: return null → 协议层 SYSTEM_ERROR
            let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(format!("request type {} not supported", request.code));
            resp
        }
    }
}

/// Java: ClientManageProcessor#heartBeat（75-128 行）
/// - `HeartbeatData.decode(request.getBody(), …)` 取 clientID +
///   consumerDataSet/producerDataSet；
/// - 逐 consumer：`findSubscriptionGroupConfig`（重试 topic 建档——需
///   `TopicConfigManager`，本 ctx 无该依赖，**暂略**，偏差见下）→
///   `consumerManager.registerConsumer(…, subList, …)` 取 changed；
/// - 逐 producer：`producerManager.registerProducer`；
/// - `response.setCode(SUCCESS)`。
///
/// 本移植两条路径：
/// 1. body 路径（Java 原生）：body 非空时以 LOCAL 最小解码器解析
///    `HeartbeatData` JSON，逐组注册并在 changed 时经 `notify_sender` 下发；
/// 2. ext 回落路径（历史兼容）：body 缺失/空/非法时沿用旧 extFields
///    （clientId / consumerGroup,producerGroup 逗号分隔）仅注册、
///    不触发 notify——Java 无此路径，此为保活优先的兼容分支；
///    body 非法仍回落（Java 会抛错；此处记 warn 保活，偏差注）。
///
/// OUR DEVIATION（通道地址）：Java 心跳无地址（`ctx.channel()` 即连接）；
/// std-only 无 channel，客户端心跳发送端须另供 `clientAddr` ext 字段；
/// 缺失则该成员可注册、但 notify 下发时跳过。
fn heart_beat(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
    let has_body = request.body.as_ref().is_some_and(|b| !b.is_empty());
    if has_body {
        match HeartbeatData::from_json_bytes(request.body.as_ref().unwrap()) {
            Ok(hb) => return heart_beat_with_body(ctx, request, &hb),
            Err(e) => {
                eprintln!("heartBeat body 解码失败，回落 ext 路径: {}", e);
            }
        }
    }
    // ext 回落路径：仅注册，不 notify（无订阅/地址信息，无法计算 r2 与回连目标）
    let client_id = request.get_ext_field("clientId").unwrap_or("");
    if client_id.is_empty() {
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("clientId is empty".into());
        return resp;
    }
    // Java: consumerDataSet 逐个 registerConsumer（含重试 topic 建档）
    if let Some(groups) = request.get_ext_field("consumerGroup") {
        for group in groups.split(',').filter(|g| !g.is_empty()) {
            ctx.consumer_manager.register_consumer(group, client_id);
        }
    }
    // Java: producerDataSet 逐个 registerProducer
    if let Some(groups) = request.get_ext_field("producerGroup") {
        for group in groups.split(',').filter(|g| !g.is_empty()) {
            ctx.producer_manager.register_producer(group, client_id);
        }
    }
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// body 路径心跳：注册 + changed-notify（Java heartBeat 主干）。
/// 解码器已收敛到 `crate::common::heartbeat_data::HeartbeatData`
///（对齐 `org.apache.rocketmq.common.protocol.heartbeat.HeartbeatData`）；
/// 字段过滤语义与 LOCAL 旧解码器一致：group/topic 缺键跳过、空串保留、
/// subString 缺省 `"*"`（`SubscriptionData.SUB_ALL`）。唯一偏差：
/// subVersion 缺键旧值为 0，现为解码时刻 now millis（B 产物对齐 fastjson
/// 构造默认值语义；Java 真机恒带该键）。
fn heart_beat_with_body(
    ctx: &ClientManageContext,
    request: &RemotingCommand,
    hb: &HeartbeatData,
) -> RemotingCommand {
    let client_id = hb.client_id.as_deref().unwrap_or("");
    if client_id.is_empty() {
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("clientId is empty".into());
        return resp;
    }
    // Java 心跳无地址字段（channel 隐含）；std-only 由 clientAddr ext 供应
    let channel_addr = request.get_ext_field("clientAddr").unwrap_or("");
    // Java: consumerDataSet 逐个 registerConsumer（含重试 topic 建档——本 ctx 无
    // TopicConfigManager，该建档步暂略；changed 计算与 notify 完整保留）
    for consumer in &hb.consumer_data_set {
        let Some(group) = consumer.group_name.as_deref() else {
            continue;
        };
        let mut subscriptions = HashMap::new();
        for s in &consumer.subscription_data_set {
            let Some(topic) = s.topic.as_deref() else {
                continue;
            };
            // Java: `SubscriptionData.SUB_ALL = "*"`
            let sub_string = s.sub_string.as_deref().unwrap_or("*").to_string();
            subscriptions.insert(topic.to_string(), (sub_string, s.sub_version));
        }
        let changed = ctx.consumer_manager.register_consumer_with_subscription(
            group,
            client_id,
            channel_addr,
            &subscriptions,
        );
        if changed {
            notify_group_changed(ctx, group);
        }
    }
    // Java: producerDataSet 逐个 registerProducer
    for producer in &hb.producer_data_set {
        let Some(producer_group) = producer.group_name.as_deref() else {
            continue;
        };
        // 生产端回查地址沿用“clientId 承载地址”旧偏差：clientAddr 优先，缺失回落 clientID
        let addr = if channel_addr.is_empty() {
            client_id
        } else {
            channel_addr
        };
        ctx.producer_manager.register_producer(producer_group, addr);
    }
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// Java: `registerConsumer` 内 `consumerIdsChangeListener.handle(CHANGE, group, getAllChannel())`
/// → `DefaultConsumerIdsChangeListener` 逐 channel
/// `broker2Client.notifyConsumerIdsChanged(chl, group)`。
/// 本移植：组内全成员逐个 `notify_sender` 下发；未装配 hook 则静默跳过；
/// 地址未知成员跳过（记 warn，注册不受影响）。
fn notify_group_changed(ctx: &ClientManageContext, group: &str) {
    let sender = ctx.notify_sender.lock().unwrap().clone();
    let Some(sender) = sender else {
        return;
    };
    for (client_id, addr) in ctx.consumer_manager.group_notify_targets(group) {
        match addr {
            Some(a) if !a.is_empty() => {
                sender.notify_consumer_ids_changed(group, &a);
            }
            _ => {
                eprintln!(
                    "notifyConsumerIdsChanged 跳过无地址成员. group={}, clientId={}",
                    group, client_id,
                );
            }
        }
    }
}

// HeartbeatData 解码器见 `crate::common::heartbeat_data`（已收敛，LOCAL 最小解码器删除）.

/// Java: ClientManageProcessor#unregisterClient
fn unregister_client(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
    let client_id = request.get_ext_field("clientId").unwrap_or("");
    if let Some(group) = request.get_ext_field("producerGroup") {
        if !group.is_empty() {
            ctx.producer_manager.unregister_producer(group, client_id);
        }
    }
    if let Some(group) = request.get_ext_field("consumerGroup") {
        if !group.is_empty() {
            ctx.consumer_manager.unregister_consumer(group, client_id);
        }
    }
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// Java: ConsumerManageProcessor#processRequest
/// （GET_CONSUMER_LIST_BY_GROUP / UPDATE_CONSUMER_OFFSET / QUERY_CONSUMER_OFFSET）
pub fn consumer_manage_processor(
    ctx: &ClientManageContext,
    request: &RemotingCommand,
    min_offset_in_queue: impl Fn(&str, i32) -> i64,
) -> RemotingCommand {
    match RequestCode::from_i32(request.code) {
        Some(RequestCode::GetConsumerListByGroup) => get_consumer_list_by_group(ctx, request),
        Some(RequestCode::UpdateConsumerOffset) => update_consumer_offset(ctx, request),
        Some(RequestCode::QueryConsumerOffset) => {
            query_consumer_offset(ctx, request, min_offset_in_queue)
        }
        _ => {
            let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(format!("request type {} not supported", request.code));
            resp
        }
    }
}

/// Java: ConsumerManageProcessor#getConsumerListByGroup
///
/// 有在线成员 → SUCCESS + body（Java: GetConsumerListByGroupResponseBody
/// JSON {consumerIdList}；std-only 版每行一个 clientId 的行格式）；
/// 无成员 → SYSTEM_ERROR + "no consumer for this group, {group}"
fn get_consumer_list_by_group(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
    let group = request.get_ext_field("consumerGroup").unwrap_or("");
    match ctx.consumer_manager.get_consumer_group_info(group) {
        Some(info) if !info.client_ids.is_empty() => {
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.body = Some(info.client_ids.join("\n").into_bytes());
            resp
        }
        _ => {
            // Java: log.warn + SYSTEM_ERROR "no consumer for this group"
            let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(format!("no consumer for this group, {}", group));
            resp
        }
    }
}

/// Java: ConsumerManageProcessor#updateConsumerOffset —— commitOffset 后 SUCCESS
fn update_consumer_offset(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
    let group = request.get_ext_field("consumerGroup").unwrap_or("");
    let topic = request.get_ext_field("topic").unwrap_or("");
    let queue_id: i32 = request
        .get_ext_field("queueId")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let commit_offset: i64 = request
        .get_ext_field("commitOffset")
        .and_then(|s| s.parse().ok())
        .unwrap_or(-1);
    ctx.consumer_offset_manager
        .commit_offset(group, topic, queue_id, commit_offset);
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// Java: ConsumerManageProcessor#queryConsumerOffset
///
/// - 有记录(>=0) → SUCCESS + offset
/// - 无记录且队列 minOffset<=0 → SUCCESS + 0（Java 视为首启，从 0 消费）
/// - 否则 → QUERY_NOT_FOUND + remark
fn query_consumer_offset(
    ctx: &ClientManageContext,
    request: &RemotingCommand,
    min_offset_in_queue: impl Fn(&str, i32) -> i64,
) -> RemotingCommand {
    let group = request.get_ext_field("consumerGroup").unwrap_or("");
    let topic = request.get_ext_field("topic").unwrap_or("");
    let queue_id: i32 = request
        .get_ext_field("queueId")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    let offset = ctx
        .consumer_offset_manager
        .query_offset(group, topic, queue_id);
    if offset >= 0 {
        let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        resp.set_ext_field("offset", &offset.to_string());
        return resp;
    }
    // Java: minOffset <= 0 且首条在内存 → offset=0 SUCCESS（首启语义）
    if min_offset_in_queue(topic, queue_id) <= 0 {
        let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        resp.set_ext_field("offset", "0");
        return resp;
    }
    let mut resp = RemotingCommand::create_response(ResponseCode::QueryNotFound, request.opaque);
    resp.remark = Some("Not found, V3_0_6_SNAPSHOT maybe this group consumer boot first".into());
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx() -> ClientManageContext {
        ClientManageContext::new()
    }

    /// Java: HEART_BEAT 注册 → GET_CONSUMER_LIST_BY_GROUP 返回成员列表；
    /// UNREGISTER_CLIENT 后无成员
    #[test]
    fn heartbeat_register_then_query_consumer_list() {
        let c = ctx();
        let mut hb = RemotingCommand::create_request(RequestCode::HeartBeat);
        hb.set_ext_field("clientId", "192.168.1.1@1000@abc");
        hb.set_ext_field("consumerGroup", "group-a");
        hb.set_ext_field("producerGroup", "PID_ONE");
        assert_eq!(
            client_manage_processor(&c, &hb).code,
            ResponseCode::Success as i32
        );

        let mut q = RemotingCommand::create_request(RequestCode::GetConsumerListByGroup);
        q.set_ext_field("consumerGroup", "group-a");
        let resp = consumer_manage_processor(&c, &q, |_, _| 0);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let body = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(body, "192.168.1.1@1000@abc");

        // 第二个消费者加入后列表含两个成员
        let mut hb2 = RemotingCommand::create_request(RequestCode::HeartBeat);
        hb2.set_ext_field("clientId", "192.168.1.2@1000@def");
        hb2.set_ext_field("consumerGroup", "group-a");
        client_manage_processor(&c, &hb2);
        let resp2 = consumer_manage_processor(&c, &q, |_, _| 0);
        let body2 = String::from_utf8(resp2.body.unwrap()).unwrap();
        assert_eq!(body2.lines().count(), 2, "两个在线成员: {}", body2);

        // 摘除后单成员
        let mut un = RemotingCommand::create_request(RequestCode::UnregisterClient);
        un.set_ext_field("clientId", "192.168.1.1@1000@abc");
        un.set_ext_field("consumerGroup", "group-a");
        assert_eq!(
            client_manage_processor(&c, &un).code,
            ResponseCode::Success as i32
        );
        let resp3 = consumer_manage_processor(&c, &q, |_, _| 0);
        let body3 = String::from_utf8(resp3.body.unwrap()).unwrap();
        assert_eq!(body3, "192.168.1.2@1000@def");

        // 全摘除 → SYSTEM_ERROR "no consumer for this group"
        let mut un2 = RemotingCommand::create_request(RequestCode::UnregisterClient);
        un2.set_ext_field("clientId", "192.168.1.2@1000@def");
        un2.set_ext_field("consumerGroup", "group-a");
        client_manage_processor(&c, &un2);
        let resp4 = consumer_manage_processor(&c, &q, |_, _| 0);
        assert_eq!(resp4.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp4.remark.as_deref(),
            Some("no consumer for this group, group-a")
        );
    }

    /// Java: UPDATE_CONSUMER_OFFSET 提交后 QUERY_CONSUMER_OFFSET 读回
    #[test]
    fn update_then_query_consumer_offset() {
        let c = ctx();
        let mut up = RemotingCommand::create_request(RequestCode::UpdateConsumerOffset);
        up.set_ext_field("consumerGroup", "group-a");
        up.set_ext_field("topic", "TopicTest");
        up.set_ext_field("queueId", "0");
        up.set_ext_field("commitOffset", "100");
        assert_eq!(
            consumer_manage_processor(&c, &up, |_, _| 0).code,
            ResponseCode::Success as i32
        );

        let mut q = RemotingCommand::create_request(RequestCode::QueryConsumerOffset);
        q.set_ext_field("consumerGroup", "group-a");
        q.set_ext_field("topic", "TopicTest");
        q.set_ext_field("queueId", "0");
        let resp = consumer_manage_processor(&c, &q, |_, _| 0);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.get_ext_field("offset"), Some("100"));

        // 其他队列无记录 + 队列 minOffset>0 → QUERY_NOT_FOUND
        let mut q2 = RemotingCommand::create_request(RequestCode::QueryConsumerOffset);
        q2.set_ext_field("consumerGroup", "group-a");
        q2.set_ext_field("topic", "TopicTest");
        q2.set_ext_field("queueId", "1");
        let resp2 = consumer_manage_processor(&c, &q2, |_, _| 500);
        assert_eq!(resp2.code, ResponseCode::QueryNotFound as i32);
        assert!(resp2.remark.unwrap().contains("V3_0_6_SNAPSHOT"));

        // 队列空(minOffset=0) → 首启语义 SUCCESS offset=0
        let mut q3 = RemotingCommand::create_request(RequestCode::QueryConsumerOffset);
        q3.set_ext_field("consumerGroup", "group-b");
        q3.set_ext_field("topic", "TopicTest");
        q3.set_ext_field("queueId", "0");
        let resp3 = consumer_manage_processor(&c, &q3, |_, _| 0);
        assert_eq!(resp3.code, ResponseCode::Success as i32);
        assert_eq!(resp3.get_ext_field("offset"), Some("0"));
    }

    /// Java: 不支持的 code → SYSTEM_ERROR + "not supported"（return null 语义）
    #[test]
    fn unsupported_code_rejected() {
        let c = ctx();
        let mut req = RemotingCommand::create_request(RequestCode::SendMessage);
        req.code = 999;
        assert_eq!(
            client_manage_processor(&c, &req).code,
            ResponseCode::SystemError as i32
        );
        assert_eq!(
            consumer_manage_processor(&c, &req, |_, _| 0).code,
            ResponseCode::SystemError as i32
        );
    }

    // -- body 心跳 + changed-notify（本任务新增） ---------------------------

    /// 测试发送口（同 check_service.rs / broker2client.rs 的 FakeSender 模式）
    struct FakeNotifySender {
        /// (group, channel_addr) 按发送顺序记录
        sent: Mutex<Vec<(String, String)>>,
    }

    impl FakeNotifySender {
        fn new() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
            }
        }
    }

    impl NotifySender for FakeNotifySender {
        fn notify_consumer_ids_changed(&self, group: &str, channel_addr: &str) {
            self.sent
                .lock()
                .unwrap()
                .push((group.to_string(), channel_addr.to_string()));
        }
    }

    fn ctx_with_notify() -> (ClientManageContext, Arc<FakeNotifySender>) {
        let c = ClientManageContext::new();
        let fake = Arc::new(FakeNotifySender::new());
        c.set_notify_sender(fake.clone());
        (c, fake)
    }

    /// 组装 HeartbeatData JSON body（fastjson 形态）：
    /// consumers = [(group, [(topic, subString, subVersion)])]
    fn hb_body(
        client_id: &str,
        consumers: &[(&str, &[(&str, &str, i64)])],
        producers: &[&str],
    ) -> Vec<u8> {
        let mut s = format!("{{\"clientID\":\"{}\",\"consumerDataSet\":[", client_id);
        for (i, (group, subs)) in consumers.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&format!("{{\"groupName\":\"{}\",\"subscriptionDataSet\":[", group));
            for (j, (topic, sub_string, ver)) in subs.iter().enumerate() {
                if j > 0 {
                    s.push(',');
                }
                s.push_str(&format!(
                    "{{\"topic\":\"{}\",\"subString\":\"{}\",\"subVersion\":{}}}",
                    topic, sub_string, ver
                ));
            }
            s.push_str("]}");
        }
        s.push_str("],\"producerDataSet\":[");
        for (i, p) in producers.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&format!("{{\"groupName\":\"{}\"}}", p));
        }
        s.push_str("]}");
        s.into_bytes()
    }

    fn hb_request(channel_addr: &str, body: Vec<u8>) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::HeartBeat);
        req.set_ext_field("clientAddr", channel_addr);
        req.body = Some(body);
        req
    }

    /// Java heartBeat 主干：body 心跳注册 group + 订阅 + producer；
    /// 首跳 changed → 1 次 notify（code 40 由 broker2client 侧保障，此处断言目标）。
    #[test]
    fn heartbeat_body_registers_group_and_subscription() {
        let (c, fake) = ctx_with_notify();
        let body = hb_body("cid-a", &[("group-a", &[("TopicTest", "*", 100)])], &["PID_ONE"]);
        let req = hb_request("10.0.0.1:20111", body);
        assert_eq!(
            client_manage_processor(&c, &req).code,
            ResponseCode::Success as i32
        );

        // consumer 落组
        let mut q = RemotingCommand::create_request(RequestCode::GetConsumerListByGroup);
        q.set_ext_field("consumerGroup", "group-a");
        let resp = consumer_manage_processor(&c, &q, |_, _| 0);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(String::from_utf8(resp.body.unwrap()).unwrap(), "cid-a");

        // producer 落组（回查地址取 clientAddr）
        assert_eq!(
            c.producer_manager.get_available_channel("PID_ONE"),
            Some("10.0.0.1:20111".to_string())
        );

        // 首跳：新 client → changed → 1 次 notify 到回连地址
        let sent = fake.sent.lock().unwrap();
        assert_eq!(sent.len(), 1, "首跳 changed 应下发 {:?}", *sent);
        assert_eq!(sent[0], ("group-a".to_string(), "10.0.0.1:20111".to_string()));
    }

    /// 相同 body 重复心跳 → r1=r2=false → 无新 notify。
    #[test]
    fn identical_heartbeat_emits_no_notify() {
        let (c, fake) = ctx_with_notify();
        let mk = || {
            hb_request(
                "10.0.0.1:20111",
                hb_body("cid-a", &[("group-a", &[("TopicTest", "*", 100)])], &[]),
            )
        };
        assert_eq!(client_manage_processor(&c, &mk()).code, ResponseCode::Success as i32);
        assert_eq!(fake.sent.lock().unwrap().len(), 1);
        // 第二跳完全相同 → 无 notify
        assert_eq!(client_manage_processor(&c, &mk()).code, ResponseCode::Success as i32);
        assert_eq!(
            fake.sent.lock().unwrap().len(),
            1,
            "相同订阅重发不应下发 notify"
        );
    }

    /// 订阅变更（新增/删除 topic）→ changed → 向正确的 channel 地址下发；
    /// 新成员加入（r1）→ 全组扇出。
    #[test]
    fn changed_subscription_notifies_right_addr() {
        let (c, fake) = ctx_with_notify();
        let mk_a = |subs: &[(&str, &str, i64)]| {
            hb_request("10.0.0.1:20111", hb_body("cid-a", &[("group-a", subs)], &[]))
        };
        client_manage_processor(&c, &mk_a(&[("TopicTest", "*", 100)]));
        assert_eq!(fake.sent.lock().unwrap().len(), 1);

        // 新增 topic → 1 次 notify，目标为该成员回连地址
        client_manage_processor(&c, &mk_a(&[("TopicTest", "*", 100), ("TopicB", "*", 101)]));
        {
            let sent = fake.sent.lock().unwrap();
            assert_eq!(sent.len(), 2, "新增 topic 应下发 {:?}", *sent);
            assert_eq!(sent[1], ("group-a".to_string(), "10.0.0.1:20111".to_string()));
        }

        // 删除 topic → 同样 changed → 1 次 notify
        client_manage_processor(&c, &mk_a(&[("TopicB", "*", 101)]));
        assert_eq!(fake.sent.lock().unwrap().len(), 3);

        // 第二成员加入（r1 changed）→ Java 扇出语义：组内全成员各 1 次
        let req_b = hb_request(
            "10.0.0.2:20111",
            hb_body("cid-b", &[("group-a", &[("TopicB", "*", 101)])], &[]),
        );
        client_manage_processor(&c, &req_b);
        let sent = fake.sent.lock().unwrap();
        assert_eq!(sent.len(), 5, "新成员加入应向全组扇出 {:?}", *sent);
        let mut addrs: Vec<&str> = sent[3..].iter().map(|(_, a)| a.as_str()).collect();
        addrs.sort_unstable();
        assert_eq!(addrs, ["10.0.0.1:20111", "10.0.0.2:20111"]);
    }

    /// body 缺失的 ext 回落路径仍注册成功（历史行为），且不触发 notify；
    /// body 非法同样回落（保活优先的偏差分支）。
    #[test]
    fn body_absent_ext_fallback_still_registers() {
        let (c, fake) = ctx_with_notify();
        let mut hb = RemotingCommand::create_request(RequestCode::HeartBeat);
        hb.set_ext_field("clientId", "192.168.1.9@1000@x");
        hb.set_ext_field("consumerGroup", "group-x");
        hb.set_ext_field("producerGroup", "PID_X");
        assert_eq!(
            client_manage_processor(&c, &hb).code,
            ResponseCode::Success as i32
        );

        let mut q = RemotingCommand::create_request(RequestCode::GetConsumerListByGroup);
        q.set_ext_field("consumerGroup", "group-x");
        let resp = consumer_manage_processor(&c, &q, |_, _| 0);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(
            String::from_utf8(resp.body.unwrap()).unwrap(),
            "192.168.1.9@1000@x"
        );
        assert_eq!(
            c.producer_manager.get_available_channel("PID_X"),
            Some("192.168.1.9@1000@x".to_string())
        );
        // ext 路径无地址/订阅信息 → 不 notify
        assert!(fake.sent.lock().unwrap().is_empty());

        // body 非法 → 回落 ext，同样注册成功
        let mut bad = RemotingCommand::create_request(RequestCode::HeartBeat);
        bad.set_ext_field("clientId", "192.168.1.10@1000@y");
        bad.set_ext_field("consumerGroup", "group-x");
        bad.body = Some(b"{not-json".to_vec());
        assert_eq!(
            client_manage_processor(&c, &bad).code,
            ResponseCode::Success as i32
        );
        let resp2 = consumer_manage_processor(&c, &q, |_, _| 0);
        let body2 = String::from_utf8(resp2.body.unwrap()).unwrap();
        assert_eq!(body2.lines().count(), 2, "非法 body 回落后仍注册: {}", body2);
    }
}
