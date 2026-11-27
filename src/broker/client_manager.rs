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
use std::sync::Mutex;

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
pub struct ConsumerManager {
    /// Java: consumerTable
    consumer_table: Mutex<HashMap<String, ConsumerGroupInfo>>,
}

impl ConsumerManager {
    pub fn new() -> Self {
        Self {
            consumer_table: Mutex::new(HashMap::new()),
        }
    }

    /// Java: registerConsumer —— 心跳注册（changed 语义省略：会话表幂等）
    pub fn register_consumer(&self, group: &str, client_id: &str) {
        let mut table = self.consumer_table.lock().unwrap();
        let info = table.entry(group.to_string()).or_default();
        info.channel_info_table
            .lock()
            .unwrap()
            .insert(client_id.to_string(), ClientChannelInfo {
                client_id: client_id.to_string(),
                last_update_timestamp: now_millis(),
            });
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

/// broker 会话层上下文（Java: brokerController 的 consumerManager /
/// producerManager / consumerOffsetManager）
pub struct ClientManageContext {
    pub consumer_manager: ConsumerManager,
    pub producer_manager: ProducerManager,
    pub consumer_offset_manager: ConsumerOffsetManager,
}

impl ClientManageContext {
    pub fn new() -> Self {
        Self {
            consumer_manager: ConsumerManager::new(),
            producer_manager: ProducerManager::new(),
            consumer_offset_manager: ConsumerOffsetManager::new(),
        }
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

/// Java: ClientManageProcessor#heartBeat
///
/// HeartbeatData 的 ConsumerData/ProducerData（Java JSON body）在 std-only
/// 版简化为 extFields：clientId / consumerGroup(逗号分隔) /
/// producerGroup(逗号分隔)。
fn heart_beat(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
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
}
