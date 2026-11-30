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

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::common::data_version::DataVersion;
use crate::common::heartbeat_data::{
    CheckClientRequestBody, ConsumeFromWhere, ConsumeType, HeartbeatData, MessageModel,
};
use crate::common::{mix_all, perm_name, topic_validator};
use crate::remoting::command::{LanguageCode, RemotingCommand, RequestCode, ResponseCode};

// ---------------------------------------------------------------------------
// MixAll 系统组本地定义 —— 对齐 `org.apache.rocketmq.common.MixAll`
// （MixAll.java:60-70 行组名 / :79 行 REPLY_TOPIC_POSTFIX；
// `mix_all.rs` 未收录这些常量，此处按 Java 字面值定义）
// ---------------------------------------------------------------------------

/// Java: `MixAll.TOOLS_CONSUMER_GROUP`（MixAll.java:60）
const TOOLS_CONSUMER_GROUP: &str = "TOOLS_CONSUMER";
/// Java: `MixAll.FILTERSRV_CONSUMER_GROUP`（MixAll.java:62）
const FILTERSRV_CONSUMER_GROUP: &str = "FILTERSRV_CONSUMER";
/// Java: `MixAll.SELF_TEST_CONSUMER_GROUP`（MixAll.java:66）
const SELF_TEST_CONSUMER_GROUP: &str = "SELF_TEST_C_GROUP";
/// Java: `MixAll.ONS_HTTP_PROXY_GROUP`（MixAll.java:67）
const ONS_HTTP_PROXY_GROUP: &str = "CID_ONS-HTTP-PROXY";
/// Java: `MixAll.CID_ONSAPI_PERMISSION_GROUP`（MixAll.java:68）
const CID_ONSAPI_PERMISSION_GROUP: &str = "CID_ONSAPI_PERMISSION";
/// Java: `MixAll.CID_ONSAPI_OWNER_GROUP`（MixAll.java:69）
const CID_ONSAPI_OWNER_GROUP: &str = "CID_ONSAPI_OWNER";
/// Java: `MixAll.CID_ONSAPI_PULL_GROUP`（MixAll.java:70）
const CID_ONSAPI_PULL_GROUP: &str = "CID_ONSAPI_PULL";
/// Java: `MixAll.REPLY_TOPIC_POSTFIX` 已收敛至 `crate::common::mix_all`
///（`mix_all.rs`），此处不再重复定义，直接引用（request-reply 收敛）。
pub(crate) use crate::common::mix_all::REPLY_TOPIC_POSTFIX;

/// Java: `TopicSysFlag.FLAG_UNIT_SUB`（`org.apache.rocketmq.common.sysflag.TopicSysFlag`）。
/// `TopicSysFlag.java` 不在参考快照内；取值 `0x1 << 1` 与
/// `namesrv::route::TOPIC_SYS_FLAG_UNIT_SUB` 一致（同类同值，见该处引用）。
/// 用途：`ClientManageProcessor.java:92-94` 心跳 `unitMode` 时
/// `buildSysFlag(false, true)` 即仅置该位。
const TOPIC_SYS_FLAG_UNIT_SUB: i32 = 0x1 << 1;

/// Java: `ConsumerManager#CHANNEL_EXPIRED_TIMEOUT`（FETCHED-ConsumerManager.java:38）
/// = `1000 * 120`
pub const CONSUMER_CHANNEL_EXPIRED_TIMEOUT_MILLIS: i64 = 1000 * 120;
/// Java: `ProducerManager#CHANNEL_EXPIRED_TIMEOUT`（ProducerManager.java:35）
/// = `1000 * 120`
pub const PRODUCER_CHANNEL_EXPIRED_TIMEOUT_MILLIS: i64 = 1000 * 120;

// ---------------------------------------------------------------------------
// 会话数据 —— 对齐 org.apache.rocketmq.broker.client.*
// ---------------------------------------------------------------------------

/// Java: ClientChannelInfo（channel 简化为 clientId + 最近心跳）。
/// `language/version` 对齐 Java 4-arg 构造器（`ClientChannelInfo.java:17-22`）：
/// 心跳注册链路自 `RemotingCommand` 协议头取 `request.getLanguage()/
/// request.getVersion()`（`ClientManageProcessor.java:78-82 行`）。
/// Java `ClientChannelInfo(Channel)` 单参构造 → `(channel, null, null, 0)`；
/// Rust 无该构造调用面，language 以 `None` 起（= Java null）。
#[derive(Debug, Clone)]
pub struct ClientChannelInfo {
    /// Java: clientId（IP@instanceName@randomUUID 的生产端格式）
    pub client_id: String,
    /// Java: language（心跳 RemotingCommand 协议头；Java 可 null）
    pub language: Option<LanguageCode>,
    /// Java: version（心跳 RemotingCommand 协议版本号；Java int）
    pub version: i32,
    /// Java: channel 最近活跃时间（System.currentTimeMillis）
    pub last_update_timestamp: i64,
}

/// Java: ConsumerGroupInfo —— group → 在线消费者集合。
/// 组级三元 `consume_type/message_model/consume_from_where` 对齐
/// `ConsumerGroupInfo.java:26-28` 的三个 volatile 字段：`updateChannel`
/// （:100-134 行）**无条件覆写**（`this.consumeType = consumeType; …` 先于
/// channel 判定）；subscriptionTable 本体存于 `ConsumerManager.subscriptions`
///（见字段注），此处不重复持有。
#[derive(Debug, Default)]
pub struct ConsumerGroupInfo {
    /// Java: clientChannelInfoTable: channelId → ClientChannelInfo
    pub channel_info_table: Mutex<HashMap<String, ClientChannelInfo>>,
    /// Java: consumeType（volatile，updateChannel 无条件覆写）；None = Java null
    pub consume_type: Option<ConsumeType>,
    /// Java: messageModel（volatile，同上）；None = Java null
    pub message_model: Option<MessageModel>,
    /// Java: consumeFromWhere（volatile，同上）；None = Java null
    pub consume_from_where: Option<ConsumeFromWhere>,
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
                language: None,
                version: 0,
                last_update_timestamp: now_millis(),
            });
            is_new
        };
        is_new
    }

    /// Java: `ConsumerManager#registerConsumer(group, clientChannelInfo, consumeType,
    /// messageModel, consumeFromWhere, subList, isNotifyConsumerIdsChangedEnable)`
    /// 的 changed 计算（r1||r2）：
    /// - r1：`ConsumerGroupInfo#updateChannel`（`ConsumerGroupInfo.java:100-134`）——
    ///   组级三元 `consumeType/messageModel/consumeFromWhere` **无条件覆写**
    ///   （:101-103，先于 channel 判定）；新 channel（本表无此 clientId）→ true，
    ///   存量 channel 仅刷新 `lastUpdateTimestamp` → false；
    /// - r2：`ConsumerGroupInfo#updateSubscription` —— 新增 topic → true；
    ///   存量 topic 被本次心跳遗漏 → 删除 + true；
    ///   同 topic 且 `subVersion` 更大 → 仅替换，**不算 changed**（4.9.2 原文
    ///   该分支未置 `updated`，此处逐行对齐该“静默替换”行为）；
    ///   同 topic 且版本不更大 → 保留旧值。
    ///
    /// `channel_addr` 为 "" 时保留地址表旧值（见字段注）；`sub_table` 为
    /// topic → (subString, subVersion)；`language/version` 取心跳 RemotingCommand
    /// 协议头（`ClientManageProcessor.java:78-82`：`new ClientChannelInfo(channel,
    /// clientId, request.getLanguage(), request.getVersion())`），存量通道同样刷新
    /// （Java `updateChannel` 对 infoOld 也刷 lastUpdateTimestamp，language/version
    /// 随重构造更新——Netty 通道复用，协议头随最新心跳）。
    #[allow(clippy::too_many_arguments)]
    pub fn register_consumer_with_subscription(
        &self,
        group: &str,
        client_id: &str,
        channel_addr: &str,
        language: Option<LanguageCode>,
        version: i32,
        consume_type: Option<ConsumeType>,
        message_model: Option<MessageModel>,
        consume_from_where: Option<ConsumeFromWhere>,
        sub_table: &HashMap<String, (String, i64)>,
    ) -> bool {
        // r1 —— 对齐 updateChannel：三元无条件覆写 + 新 client → true，
        // 存量仅刷新时间戳（与 language/version 一并随最新心跳刷新）
        let r1 = {
            let mut table = self.consumer_table.lock().unwrap();
            let info = table.entry(group.to_string()).or_default();
            info.consume_type = consume_type;
            info.message_model = message_model;
            info.consume_from_where = consume_from_where;
            let mut channels = info.channel_info_table.lock().unwrap();
            let is_new = !channels.contains_key(client_id);
            channels.insert(client_id.to_string(), ClientChannelInfo {
                client_id: client_id.to_string(),
                language,
                version,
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

    /// Java: `ConsumerManager#findChannel(consumerGroup, clientId)`
    ///（`ConsumerManager.java:47-53`：consumerTable.get(group) → null 返回 null
    /// → `consumerGroupInfo.findChannel(clientId)`；`ConsumerGroupInfo.java:55-63`
    /// 遍历 channelInfoTable 按 clientId 匹配）→ `callConsumer`（AdminBrokerProcessor
    /// :1458 行）反向调用前的通道寻址。
    /// 返回 (回连地址, version)：version 取 channel 表项（心跳协议头透传）；
    /// 地址取 `channel_addrs`（OUR DEVIATION 地址表，缺失记 `""` —— Java 侧
    /// channel 对象本就恒在，std-only 以空串承"无已知地址"，调用方发包即失败）。
    /// 组或通道缺失 → `None`（Java null 对位）。
    pub fn find_channel(&self, group: &str, client_id: &str) -> Option<(String, i32)> {
        let version = {
            let table = self.consumer_table.lock().unwrap();
            let info = table.get(group)?;
            info.channel_info_table
                .lock()
                .unwrap()
                .get(client_id)
                .map(|c| c.version)?
        };
        let addr = self
            .channel_addrs
            .lock()
            .unwrap()
            .get(client_id)
            .cloned()
            .unwrap_or_default();
        Some((addr, version))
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
        let addrs = self.channel_addrs.lock().unwrap();
        table.get(group).map(|info| {
            let connections = info
                .channel_info_table
                .lock()
                .unwrap()
                .values()
                .map(|c| ConsumerConnectionSnapshot {
                    client_id: c.client_id.clone(),
                    language: c.language,
                    version: c.version,
                    client_addr: addrs.get(&c.client_id).cloned(),
                })
                .collect();
            ConsumerGroupInfoSnapshot {
                client_ids: info.get_all_client_id(),
                consume_type: info.consume_type,
                message_model: info.message_model,
                consume_from_where: info.consume_from_where,
                connections,
            }
        })
    }

    /// Java: `ConsumerManager#scanNotActiveChannel`（FETCHED-ConsumerManager.java:144-174）——
    /// 摘除 `now - lastUpdateTimestamp > CHANNEL_EXPIRED_TIMEOUT(120s)` 的过期通道；
    /// 通道清空的组一并删除（167-172 行）。
    ///
    /// OUR DEVIATION（Java 161 行 `RemotingUtil.closeChannel`）：std-only 无 Netty
    /// Channel 建模，只做内存摘除（同 `namesrv::route` 的 scan 偏差）。
    /// 返回被摘除的 (group, clientId) 列表（Java 侧记 warn 日志；此处供调用方记日志）。
    pub fn scan_not_active_channel(&self) -> Vec<(String, String)> {
        let now = now_millis();
        let mut removed = Vec::new();
        let mut empty_groups = Vec::new();
        {
            let table = self.consumer_table.lock().unwrap();
            for (group, info) in table.iter() {
                let mut channels = info.channel_info_table.lock().unwrap();
                let expired: Vec<String> = channels
                    .iter()
                    .filter(|(_, c)| now - c.last_update_timestamp > CONSUMER_CHANNEL_EXPIRED_TIMEOUT_MILLIS)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in expired {
                    channels.remove(&id);
                    removed.push((group.clone(), id));
                }
                if channels.is_empty() {
                    empty_groups.push(group.clone());
                }
            }
        }
        if !empty_groups.is_empty() {
            let mut table = self.consumer_table.lock().unwrap();
            for group in &empty_groups {
                // Java 168-171 行：二次确认空才删（与注册并发时可能已有新成员）
                let empty = table
                    .get(group)
                    .map(|info| info.channel_info_table.lock().unwrap().is_empty())
                    .unwrap_or(false);
                if empty {
                    table.remove(group);
                }
            }
            // 地址表同步清理无组引用的 clientId（Java 无此表，std-only 护栏）
            let live: HashSet<String> = table
                .values()
                .flat_map(|info| info.get_all_client_id())
                .collect();
            self.channel_addrs
                .lock()
                .unwrap()
                .retain(|id, _| live.contains(id));
        }
        for (group, id) in &removed {
            eprintln!(
                "SCAN: remove expired channel from ConsumerManager consumerTable. channel={}, consumerGroup={}",
                id, group
            );
        }
        removed
    }

    /// Java: `ConsumerManager#doChannelCloseEvent(remoteAddr, channel)`
    /// （FETCHED-ConsumerManager.java:77-96）—— 遍历**全组**摘除该通道；
    /// 通道清空的组一并删除；每受影响组触发一次 CHANGE（调用方经返回值 notify）。
    ///
    /// std-only 以绑定地址匹配（`channel_addrs` 反查 clientId），**全量摘除**
    /// （同地址可对应多 clientId/多组；与 namesrv `onChannelDestroy` 的首匹配不同，
    /// 该处是 broker 地址归属唯一，此处是客户端连接多路——逐层原文即如此）。
    /// 返回受影响的组名（去重；Java 侧 `handle(CHANGE, group, channels)`）。
    ///
    /// OUR DEVIATION（Java 89 行 `handle(UNREGISTER, group)`）：本 ctx 的
    /// `NotifySender` 只承载 CHANGE 下发（见 trait 注），UNREGISTER 事件无出口，
    /// 此处不触发（整组删除仅记 warn）。
    pub fn do_channel_close_event(&self, channel_addr: &str) -> Vec<String> {
        let ids: Vec<String> = {
            let addrs = self.channel_addrs.lock().unwrap();
            addrs
                .iter()
                .filter(|(_, a)| a.as_str() == channel_addr)
                .map(|(id, _)| id.clone())
                .collect()
        };
        if ids.is_empty() {
            return Vec::new();
        }
        let mut affected = Vec::new();
        {
            let mut table = self.consumer_table.lock().unwrap();
            // Java 78-95 行：逐组摘除 + 空组删除
            let groups: Vec<String> = table.keys().cloned().collect();
            for group in groups {
                let mut group_removed_any = false;
                let mut emptied = false;
                if let Some(info) = table.get(&group) {
                    let mut channels = info.channel_info_table.lock().unwrap();
                    for id in &ids {
                        // Java `ConsumerGroupInfo#doChannelCloseEvent` 返回 removed：
                        // 仅实际摘除通道的组才触发后续 CHANGE/UNREGISTER
                        if channels.remove(id).is_some() {
                            group_removed_any = true;
                        }
                    }
                    emptied = channels.is_empty();
                }
                if emptied {
                    if table.remove(&group).is_some() {
                        eprintln!(
                            "unregister consumer ok, no any connection, and remove consumer group, {}",
                            group
                        );
                    }
                    // Java 84-91 行：空组删除（UNREGISTER 出口此处无，见方法注）
                    // 也属“受影响”（CHANGE 照发，93 行在 removed 分支内）
                    if group_removed_any {
                        affected.push(group);
                    }
                } else if group_removed_any {
                    // Java 93 行：摘除发生 → CHANGE
                    affected.push(group);
                }
            }
        }
        // 订阅表是组级（`subscriptionDataSet` 缓存），Java `ConsumerGroupInfo`
        // 随组删除而丢弃；此处组级表同样随组删除清理
        if !affected.is_empty() {
            let table = self.consumer_table.lock().unwrap();
            let mut subs = self.subscriptions.lock().unwrap();
            subs.retain(|group, _| table.contains_key(group));
            let mut addrs = self.channel_addrs.lock().unwrap();
            for id in &ids {
                addrs.remove(id);
            }
        }
        affected.sort();
        affected.dedup();
        affected
    }

    /// Java: `ConsumerManager#queryTopicConsumeByWho(topic)`
    /// （FETCHED-ConsumerManager.java:176-188）—— 订阅表命中该 topic 的组集合。
    pub fn query_topic_consume_by_who(&self, topic: &str) -> HashSet<String> {
        let subs = self.subscriptions.lock().unwrap();
        subs.iter()
            .filter(|(_, topics)| topics.contains_key(topic))
            .map(|(group, _)| group.clone())
            .collect()
    }

    /// Java: `ConsumerManager#findSubscriptionData(group, topic)`（55-62 行）——
    /// 组订阅表命中该 topic 即“有订阅”（`SubscriptionData` 本体是过滤语义；
    /// 此处仅存续判定，供 `ConsumerOffsetManager#scanUnsubscribedTopic`）。
    pub fn has_subscription(&self, group: &str, topic: &str) -> bool {
        self.find_subscription_data(group, topic).is_some()
    }

    /// Java: `ConsumerManager#findSubscriptionData(group, topic)`
    ///（ConsumerManager.java:55-62 行）—— `consumerTable` 命中组 → 组的
    /// `subscriptionTable` 取该 topic；组缺席或 topic 未订阅 → `None`
    ///（Java 返回 null）。`SubscriptionData` 本体是过滤语义载体，此处存
    /// `(subString, subVersion)` 精简形态（见字段注），返回该二元组。
    pub fn find_subscription_data(
        &self,
        group: &str,
        topic: &str,
    ) -> Option<(String, i64)> {
        self.subscriptions
            .lock()
            .unwrap()
            .get(group)
            .and_then(|topics| topics.get(topic).cloned())
    }

    /// Java: `ConsumerManager#findSubscriptionDataCount(group)`
    ///（ConsumerManager.java:68-75 行）—— 组的 `subscriptionTable.size()`；
    /// 组缺席 → `0`（Java `consumerTable.get(group)` 为 null 不取 size）。
    pub fn find_subscription_data_count(&self, group: &str) -> usize {
        self.subscriptions
            .lock()
            .unwrap()
            .get(group)
            .map(|topics| topics.len())
            .unwrap_or(0)
    }

    /// Java: `ConsumerGroupInfo#getSubscriptionTable()`（`ConsumerGroupInfo.java:54-56`）
    /// —— 组订阅表全量（322 `getConsumerConnectionList` 的
    /// `bodydata.getSubscriptionTable().putAll(...)` 整表拷贝源）。
    /// 组缺席 → 空表（Java 该路径仅在 `consumerGroupInfo != null` 后取，
    /// 存量组的表可空；组缺席时 322 已先行 offline 直返，不可达）。
    pub fn find_subscription_table(&self, group: &str) -> HashMap<String, (String, i64)> {
        self.subscriptions
            .lock()
            .unwrap()
            .get(group)
            .cloned()
            .unwrap_or_default()
    }
}

/// ConsumerGroupInfo 的只读快照（避免跨锁借用）。
/// `client_ids` 供 getConsumerListByGroup（Java getAllClientId）；
/// 其余字段供 322 getConsumerConnectionList（Java 直接读 ConsumerGroupInfo）。
pub struct ConsumerGroupInfoSnapshot {
    pub client_ids: Vec<String>,
    /// Java: getConsumeType（组级三元，updateChannel 无条件覆写；None = Java null）
    pub consume_type: Option<ConsumeType>,
    pub message_model: Option<MessageModel>,
    pub consume_from_where: Option<ConsumeFromWhere>,
    /// Java: channelInfoTable 逐通道 + `RemotingHelper.parseChannelRemoteAddr`
    /// （322 Connection 投影；HashMap 值序无序）。language None = Java null。
    pub connections: Vec<ConsumerConnectionSnapshot>,
}

/// Java: 322 `Connection` 投影条目（`ClientChannelInfo` 的 clientId/language/
/// version + `parseChannelRemoteAddr(channel)` 的 clientAddr）。
pub struct ConsumerConnectionSnapshot {
    pub client_id: String,
    /// Java: `ClientChannelInfo.language`（心跳协议头；None = Java null）
    pub language: Option<LanguageCode>,
    /// Java: `ClientChannelInfo.version`（int）
    pub version: i32,
    /// channel_addrs 命中 → Some(addr)；缺失 → None（编码器按 "" 上线 ——
    /// Java `parseChannelRemoteAddr` null channel 回落 ""，恒非 null 恒写线）。
    pub client_addr: Option<String>,
}

/// Java: 204 `Connection` 投影条目（同 322 `Connection` POJO 形态：
/// Connection.java:22-26 的 clientId/language/version/clientAddr）。
/// 数据源为 `ProducerManager` 通道条目：`client_id` 承载回连地址串
///（注册偏差见 `ProducerChannelEntry` 注），`client_addr` 与之同值 ——
/// Java 侧两者来源不同（clientId vs `parseChannelRemoteAddr`），std-only
/// 心跳注册时以 clientAddr 优先、缺失回落 clientId 一并填入。
pub struct ProducerConnectionSnapshot {
    pub client_id: String,
    /// Java: `ClientChannelInfo.language`（心跳协议头；None = Java null）
    pub language: Option<LanguageCode>,
    /// Java: `ClientChannelInfo.version`（int）
    pub version: i32,
    /// Java: `parseChannelRemoteAddr(channel)`
    pub client_addr: String,
}

/// Java: `ProducerManager` 的通道条目（`ClientChannelInfo` 的 std-only 形态）。
/// Java 侧以 Netty `Channel` 为键另有 `clientChannelTable: clientId → Channel`
/// 回查表；此处值为回连地址串（注册时 `clientAddr` 优先、缺失回落 clientId，
/// 见 `heart_beat_with_body`），`last_update_timestamp` 对齐
/// `ClientChannelInfo#getLastUpdateTimestamp`（scan/refresh 用）。
///
/// `language`/`version` 对齐 `ClientChannelInfo` 同名字段——Java 心跳构造
/// **单个** `ClientChannelInfo` 供 consumer/producer 两侧注册
///（ClientManageProcessor.java:78-82），204 连接列表从条目回读三元。
#[derive(Debug, Clone)]
struct ProducerChannelEntry {
    addr: String,
    /// Java: `ClientChannelInfo.language`（心跳协议头；None = Java null）
    language: Option<LanguageCode>,
    /// Java: `ClientChannelInfo.version`（int）
    version: i32,
    last_update_timestamp: i64,
}

/// Java: ProducerManager（producerTable: group → channel 表）
#[derive(Default)]
pub struct ProducerManager {
    /// Java: `groupChannelTable: group → (Channel → ClientChannelInfo)`。
    /// std-only 无 Netty Channel：回查是 broker 另起 TCP 连回 producer 的
    /// 监听地址（`ClientRemotingProcessor` 所在），此处以 clientId 字符串
    /// 承载该地址（注册时 `clientId = producer 监听 addr`，
    /// 见 `get_available_channel` 注释），逐条目记最近心跳。
    producer_table: Mutex<HashMap<String, Vec<ProducerChannelEntry>>>,
    /// Java: `PositiveAtomicCounter positiveAtomicCounter` ——
    /// `getAvailableChannel` 的轮询游标（`incrementAndGet() % size`）。
    round_robin: AtomicUsize,
}

impl ProducerManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: registerProducer（ProducerManager.java:94-114）—— 会话表幂等：
    /// 命中（同通道）**只**刷新 `lastUpdateTimestamp`（112-114 行，不回写
    /// language/version 等）；未命中 put + log "new producer connected"。
    pub fn register_producer(
        &self,
        group: &str,
        client_id: &str,
        language: Option<LanguageCode>,
        version: i32,
    ) {
        let mut table = self.producer_table.lock().unwrap();
        let channels = table.entry(group.to_string()).or_default();
        match channels.iter_mut().find(|e| e.addr == client_id) {
            Some(found) => {
                found.last_update_timestamp = now_millis();
            }
            None => {
                channels.push(ProducerChannelEntry {
                    addr: client_id.to_string(),
                    language,
                    version,
                    last_update_timestamp: now_millis(),
                });
            }
        }
    }

    /// Java: unregisterProducer
    pub fn unregister_producer(&self, group: &str, client_id: &str) {
        let mut table = self.producer_table.lock().unwrap();
        if let Some(channels) = table.get_mut(group) {
            channels.retain(|e| e.addr != client_id);
            if channels.is_empty() {
                table.remove(group);
            }
        }
    }

    /// Java: 204 `getProducerConnectionList` 数据源 ——
    /// `groupChannelTable.get(producerGroup)`（AdminBrokerProcessor.java:832）。
    /// `None` = 组键不存在（Java null，上层回 SYSTEM_ERROR）；
    /// `Some(vec)` 含空表（Java 命中但 channelTable 空 → SUCCESS + `[]`）。
    /// 条目三元对齐 `ClientChannelInfo`；`client_addr` 即注册地址
    ///（`parseChannelRemoteAddr` 投影，见条目注）。
    pub fn get_producer_connections(&self, group: &str) -> Option<Vec<ProducerConnectionSnapshot>> {
        let table = self.producer_table.lock().unwrap();
        table.get(group).map(|channels| {
            channels
                .iter()
                .map(|e| ProducerConnectionSnapshot {
                    client_id: e.addr.clone(),
                    language: e.language,
                    version: e.version,
                    client_addr: e.addr.clone(),
                })
                .collect()
        })
    }

    /// 测试辅助：置旧通道时间戳（供 scan_not_active_channel 摘除路径构造 ——
    /// 组键保留、条目摘除，对齐 Java 外层空组不删语义）。
    #[cfg(test)]
    pub fn age_producer_channels_for_test(&self, group: &str, addr: &str, age_millis: i64) {
        let mut table = self.producer_table.lock().unwrap();
        if let Some(channels) = table.get_mut(group) {
            for e in channels.iter_mut() {
                if e.addr == addr {
                    e.last_update_timestamp = now_millis() - age_millis;
                }
            }
        }
    }

    /// Java: `ProducerManager#scanNotActiveChannel`（ProducerManager.java:49-72）——
    /// 摘除 `now - lastUpdateTimestamp > CHANNEL_EXPIRED_TIMEOUT(120s)` 的过期通道
    /// （并从 `clientChannelTable` 摘 clientId）。
    ///
    /// OUR DEVIATION（Java 64 行 `clientChannelTable`）：该表是
    /// `clientId → Channel` 回查表；std-only 值本身即回连地址（clientId 承载），
    /// 无独立回查表可摘，此处只做组表摘除。Java 外层空组不删（无 `it.remove()`），
    /// 此处同样保留空组。
    /// 返回被摘除的 (group, addr) 列表（Java 侧记 warn；此处供调用方记日志）。
    pub fn scan_not_active_channel(&self) -> Vec<(String, String)> {
        let now = now_millis();
        let mut removed = Vec::new();
        let mut table = self.producer_table.lock().unwrap();
        for (group, channels) in table.iter_mut() {
            let mut kept = Vec::with_capacity(channels.len());
            for e in channels.drain(..) {
                if now - e.last_update_timestamp > PRODUCER_CHANNEL_EXPIRED_TIMEOUT_MILLIS {
                    eprintln!(
                        "SCAN: remove expired channel[{}] from ProducerManager groupChannelTable, producer group name: {}",
                        e.addr, group
                    );
                    removed.push((group.clone(), e.addr));
                } else {
                    kept.push(e);
                }
            }
            *channels = kept;
        }
        removed
    }

    /// Java: `ProducerManager#doChannelCloseEvent(remoteAddr, channel)`
    /// （ProducerManager.java:74-92）—— 遍历**全组**摘除该通道。
    /// std-only 以绑定地址匹配，全量摘除（见 `ConsumerManager#do_channel_close_event`
    /// 的同层说明）。返回受影响的组名（去重）。
    pub fn do_channel_close_event(&self, channel_addr: &str) -> Vec<String> {
        let mut table = self.producer_table.lock().unwrap();
        let mut affected = Vec::new();
        // Java 76-91 行：逐组 `remove(channel)`，命中记 "NETTY EVENT" 日志
        let groups: Vec<String> = table.keys().cloned().collect();
        for group in groups {
            let mut hit = false;
            if let Some(channels) = table.get_mut(&group) {
                let before = channels.len();
                channels.retain(|e| e.addr != channel_addr);
                hit = channels.len() != before;
            }
            if hit {
                eprintln!(
                    "NETTY EVENT: remove channel[{}] from ProducerManager groupChannelTable, producer group: {}",
                    channel_addr, group
                );
                affected.push(group);
            }
        }
        affected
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
        let mut table = self.producer_table.lock().unwrap();
        let channels = match table.get_mut(group_id) {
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
                return Some(channel.addr.clone());
            }
            last_active = Some(channel.addr.clone());
            index = (index + 1) % size;
            count += 1;
        }
        last_active
    }
}

// ---------------------------------------------------------------------------
// TopicConfig / TopicConfigManager —— 对齐
// `org.apache.rocketmq.broker.topic.TopicConfigManager`
// （FETCHED-TopicConfigManager.java）+ `TopicConfigSerializeWrapper`
// ---------------------------------------------------------------------------

/// Java: `TopicFilterType` 取值（`TopicConfig#getTopicFilterType` 的 fastjson
/// 形态为枚举名串）。`TopicFilterType.java` 不在参考快照内；候选值
/// `SINGLE_TAG / MULTI_TAG` 与本仓库 `broker::processor::TopicFilterType`
///（引 `TopicFilterType.java`）一致，此处以字符串承载以便 JSON 直写。
pub const TOPIC_FILTER_TYPE_SINGLE_TAG: &str = "SINGLE_TAG";
/// Java: `TopicFilterType#MULTI_TAG`（见上注）
pub const TOPIC_FILTER_TYPE_MULTI_TAG: &str = "MULTI_TAG";

/// Java: `org.apache.rocketmq.common.TopicConfig`（字段见本仓库
/// `broker::processor::TopicConfig` 引 `TopicConfig.java:37-79`：
/// `topicName / readQueueNums / writeQueueNums / perm / topicFilterType / topicSysFlag / order`）。
/// `TopicConfig.java` 本体不在参考快照内；字段集取自上述两处证据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicConfig {
    /// Java: `topicName`
    pub topic_name: String,
    /// Java: `readQueueNums`
    pub read_queue_nums: i32,
    /// Java: `writeQueueNums`
    pub write_queue_nums: i32,
    /// Java: `perm`（`PermName` 位：INHERIT=1/WRITE=2/READ=4/PRIORITY=8）
    pub perm: i32,
    /// Java: `topicFilterType`（fastjson 枚举名串）
    pub filter_type: String,
    /// Java: `topicSysFlag`（`TopicSysFlag` 位）
    pub topic_sys_flag: i32,
    /// Java: `order`
    pub order: bool,
}

impl TopicConfig {
    /// Java: `new TopicConfig(topic)` —— 显式字段由各调用方置；
    /// 默认 `filterType=SINGLE_TAG / order=false`。
    ///
    /// OUR DEVIATION（`TopicConfig.java` 不在参考快照内）：Java 构造默认
    /// `read/writeQueueNums` 值无证据，此处取 0（各建档入口恒显式置数，
    /// 见 `create_*` 方法，不依赖该默认值）。
    pub fn new(topic: &str) -> Self {
        Self {
            topic_name: topic.to_string(),
            read_queue_nums: 0,
            write_queue_nums: 0,
            perm: perm_name::PERM_READ | perm_name::PERM_WRITE,
            filter_type: TOPIC_FILTER_TYPE_SINGLE_TAG.to_string(),
            topic_sys_flag: 0,
            order: false,
        }
    }

    /// Java: `TopicConfigSerializeWrapper` 的单条目 fastjson 形态
    /// （字段名与 Java getter 名一致：`topicName/readQueueNums/writeQueueNums/
    /// perm/topicFilterType/topicSysFlag/order`；`filterType` 为枚举名串、
    /// `order` 为小写 `true/false`）。
    pub fn encode_json(&self) -> String {
        format!(
            "{{\"topicName\":\"{}\",\"readQueueNums\":{},\"writeQueueNums\":{},\"perm\":{},\"topicFilterType\":\"{}\",\"topicSysFlag\":{},\"order\":{}}}",
            json_escape(&self.topic_name),
            self.read_queue_nums,
            self.write_queue_nums,
            self.perm,
            json_escape(&self.filter_type),
            self.topic_sys_flag,
            if self.order { "true" } else { "false" },
        )
    }

    /// [`TopicConfig::encode_json`] 的对称解码（未知键忽略，fastjson 宽容语义）。
    pub fn decode_json(obj: &str) -> Result<Self, String> {
        let inner = json_strip_object(obj).ok_or("TopicConfig 非 JSON 对象")?;
        let mut topic_name: Option<String> = None;
        let mut read_queue_nums = 0i32;
        let mut write_queue_nums = 0i32;
        let mut perm = perm_name::PERM_READ | perm_name::PERM_WRITE;
        let mut filter_type = TOPIC_FILTER_TYPE_SINGLE_TAG.to_string();
        let mut topic_sys_flag = 0i32;
        let mut order = false;
        for pair in json_split_top_level(inner) {
            let (k, v) = json_split_kv_pair(pair).ok_or("TopicConfig 条目非法")?;
            match k {
                "topicName" => topic_name = Some(json_unescape(v)?),
                "readQueueNums" => read_queue_nums = json_parse_i32(v)?,
                "writeQueueNums" => write_queue_nums = json_parse_i32(v)?,
                "perm" => perm = json_parse_i32(v)?,
                "topicFilterType" => filter_type = json_unescape(v)?,
                "topicSysFlag" => topic_sys_flag = json_parse_i32(v)?,
                "order" => {
                    order = match v.trim() {
                        "true" => true,
                        "false" => false,
                        _ => return Err("TopicConfig.order 非布尔".to_string()),
                    }
                }
                _ => {} // fastjson 忽略未知字段
            }
        }
        Ok(Self {
            topic_name: topic_name.ok_or("TopicConfig 缺 topicName")?,
            read_queue_nums,
            write_queue_nums,
            perm,
            filter_type,
            topic_sys_flag,
            order,
        })
    }
}

/// Java: `SlaveSynchronize#syncTopicConfig / #syncSubscriptionGroupConfig`
///（SlaveSynchronize.java:61-62 / 127-128 行版本比对 + 64-69 / 131-136 行
/// assignNewOne + clear + putAll + persist）的从机同步判决 ——
/// 调用方（`broker::slave_sync::SlaveSynchronize::sync_all`）据此生成分项回码。
/// 非公开类型（应用逻辑收敛至 `slave_sync`；Java 原文同样无此类型，
/// 同步写表直接发生在各 Manager 表上）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConfigSyncOutcome {
    /// 版本不同 → assignNewOne + clear + putAll + persist 已执行
    Updated,
    /// 版本相等 → 跳过（Java `equals` 分支不进）
    Unchanged,
    /// 主机载荷解析失败（Java 对应 `catch (Exception e)` 走 error 日志分支）
    Invalid,
}

/// Java: `TopicConfigManager`（FETCHED-TopicConfigManager.java:43-53）。
pub struct TopicConfigManager {
    /// Java: `topicConfigTable`
    topic_config_table: Mutex<HashMap<String, TopicConfig>>,
    /// Java: `dataVersion`（每次变更 `nextVersion`）
    data_version: DataVersion,
    /// Java: `BrokerPathConfigHelper#getTopicConfigPath(storePathRootDir)` 的 root 部分。
    /// `BrokerPathConfigHelper.java` 不在参考快照内；文件名 `topicConfig.json`
    /// 依任务简报约定（`<root>/config/topicConfig.json`），见 [`TopicConfigManager::topic_config_path`]。
    store_path_root_dir: Mutex<PathBuf>,
    /// Java: `brokerController.registerBrokerAll(false, true, true)`（各建档/
    /// 变更入口 221/265/305/331/351/365 行）—— 本层无 BrokerController，
    /// 由持有方经此 hook 装配（单测计数可观测）；未装配则跳过。
    register_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl TopicConfigManager {
    /// Java: `new TopicConfigManager()`（FETCHED-TopicConfigManager.java:55-56）——
    /// 空表（系统 topic 种子在 `seed_system_topics`，对应有参构造 58-150 行）。
    pub fn new() -> Self {
        Self {
            topic_config_table: Mutex::new(HashMap::new()),
            data_version: DataVersion::new(),
            store_path_root_dir: Mutex::new(PathBuf::new()),
            register_hook: Mutex::new(None),
        }
    }

    /// Java: 有参构造的系统 topic 种子（FETCHED-TopicConfigManager.java:60-149）。
    /// `BrokerController` 在本层无对应物，所需配置项显式入参
    /// （`autoCreateTopicEnable / defaultTopicQueueNums / brokerClusterName /
    /// clusterTopicEnable / brokerName / brokerTopicEnable /
    /// traceTopicEnable + traceTopicName`）。
    pub fn seed_system_topics(
        &self,
        auto_create_topic_enable: bool,
        default_topic_queue_nums: i32,
        broker_cluster_name: &str,
        cluster_topic_enable: bool,
        broker_name: &str,
        broker_topic_enable: bool,
        trace_topic_enable: bool,
        trace_topic_name: &str,
    ) {
        // Java 61-67 行：SELF_TEST_TOPIC（read/write=1）
        let mut self_test = TopicConfig::new(topic_validator::RMQ_SYS_SELF_TEST_TOPIC);
        self_test.read_queue_nums = 1;
        self_test.write_queue_nums = 1;
        self.topic_config_table
            .lock()
            .unwrap()
            .insert(self_test.topic_name.clone(), self_test);
        // Java 69-80 行：AUTO_CREATE（TBW102，仅 autoCreateTopicEnable 时；
        // perm = INHERIT|READ|WRITE）
        if auto_create_topic_enable {
            let mut auto = TopicConfig::new(topic_validator::AUTO_CREATE_TOPIC_KEY_TOPIC);
            auto.read_queue_nums = default_topic_queue_nums;
            auto.write_queue_nums = default_topic_queue_nums;
            auto.perm =
                perm_name::PERM_INHERIT | perm_name::PERM_READ | perm_name::PERM_WRITE;
            self.topic_config_table
                .lock()
                .unwrap()
                .insert(auto.topic_name.clone(), auto);
        }
        // Java 83-88 行：BENCHMARK（1024 队列）
        let mut bench = TopicConfig::new(topic_validator::RMQ_SYS_BENCHMARK_TOPIC);
        bench.read_queue_nums = 1024;
        bench.write_queue_nums = 1024;
        self.topic_config_table
            .lock()
            .unwrap()
            .insert(bench.topic_name.clone(), bench);
        // Java 92-100 行：cluster 名 topic（perm=INHERIT [+READ|WRITE]）
        let mut cluster = TopicConfig::new(broker_cluster_name);
        let mut cluster_perm = perm_name::PERM_INHERIT;
        if cluster_topic_enable {
            cluster_perm |= perm_name::PERM_READ | perm_name::PERM_WRITE;
        }
        cluster.perm = cluster_perm;
        self.topic_config_table
            .lock()
            .unwrap()
            .insert(cluster.topic_name.clone(), cluster);
        // Java 104-114 行：broker 名 topic（read/write=1，perm 同上模式）
        let mut broker = TopicConfig::new(broker_name);
        let mut broker_perm = perm_name::PERM_INHERIT;
        if broker_topic_enable {
            broker_perm |= perm_name::PERM_READ | perm_name::PERM_WRITE;
        }
        broker.read_queue_nums = 1;
        broker.write_queue_nums = 1;
        broker.perm = broker_perm;
        self.topic_config_table
            .lock()
            .unwrap()
            .insert(broker.topic_name.clone(), broker);
        // Java 117-122 行：OFFSET_MOVED_EVENT（read/write=1）
        let mut moved = TopicConfig::new(topic_validator::RMQ_SYS_OFFSET_MOVED_EVENT);
        moved.read_queue_nums = 1;
        moved.write_queue_nums = 1;
        self.topic_config_table
            .lock()
            .unwrap()
            .insert(moved.topic_name.clone(), moved);
        // Java 125-130 行：SCHEDULE（18 队列；SCHEDULE_TOPIC_QUEUE_NUM=18）
        let mut sched = TopicConfig::new(topic_validator::RMQ_SYS_SCHEDULE_TOPIC);
        sched.read_queue_nums = 18;
        sched.write_queue_nums = 18;
        self.topic_config_table
            .lock()
            .unwrap()
            .insert(sched.topic_name.clone(), sched);
        // Java 133-140 行：trace topic（仅 traceTopicEnable 时；read/write=1）
        if trace_topic_enable {
            let mut trace = TopicConfig::new(trace_topic_name);
            trace.read_queue_nums = 1;
            trace.write_queue_nums = 1;
            self.topic_config_table
                .lock()
                .unwrap()
                .insert(trace.topic_name.clone(), trace);
        }
        // Java 143-148 行：`<cluster>_REPLY_TOPIC`（read/write=1）
        let reply_name = format!("{}_{}", broker_cluster_name, REPLY_TOPIC_POSTFIX);
        let mut reply = TopicConfig::new(&reply_name);
        reply.read_queue_nums = 1;
        reply.write_queue_nums = 1;
        self.topic_config_table
            .lock()
            .unwrap()
            .insert(reply.topic_name.clone(), reply);
    }

    /// 装配 `registerBrokerAll` 对等 hook（见字段注）
    pub fn set_register_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.register_hook.lock().unwrap() = Some(hook);
    }

    /// 由持有方装配 store root（`CommitLog::new / DefaultMessageStore::new`
    /// 经此处装配后 persist/load 落盘；空即未装配，persist 跳过）。
    pub fn set_store_root_dir(&self, root: PathBuf) {
        *self.store_path_root_dir.lock().unwrap() = root;
    }

    /// Java: `selectTopicConfig(topic)`（152-154 行）
    pub fn select_topic_config(&self, topic: &str) -> Option<TopicConfig> {
        self.topic_config_table
            .lock()
            .unwrap()
            .get(topic)
            .cloned()
    }

    fn fire_register_hook(&self) {
        if let Some(hook) = self.register_hook.lock().unwrap().clone() {
            hook();
        }
    }

    /// Java: `createTopicInSendMessageMethod`（157-226 行）——
    /// 已存在直返；否则按默认 topic 派生（`queueNums=min(client, default.write)`；
    /// `perm = default.perm & ~INHERIT`；`topicSysFlag/filterType` 继承），
    /// 建档后 `nextVersion + persist + registerBrokerAll`。
    ///
    /// OUR DEVIATION（Java 161/240 行 `topicConfigTableLock.tryLock(3s)` +
    /// `InterruptedException`）：std-only 以 Mutex 临界区等价串行化，无锁超时/
    /// 中断语义。`remoteAddress` 仅日志用（此处 `eprintln`）。
    /// 返回 `None`（Java 返回 null）当：默认 topic 不存在 / 默认 topic 无
    /// INHERIT 权（Java 171-173 行把 TBW102 默认 topic 的 perm 重置为 READ|WRITE
    /// 后仍继续走 INHERIT 检查——此处逐行对齐该顺序）。
    pub fn create_topic_in_send_message_method(
        &self,
        topic: &str,
        default_topic: &str,
        remote_address: &str,
        client_default_topic_queue_nums: i32,
        topic_sys_flag: i32,
        auto_create_topic_enable: bool,
    ) -> Option<TopicConfig> {
        // Java 164-166 行：已存在直返
        if let Some(cfg) = self.select_topic_config(topic) {
            return Some(cfg);
        }
        let mut table = self.topic_config_table.lock().unwrap();
        if table.contains_key(topic) {
            return table.get(topic).cloned();
        }
        let mut created: Option<TopicConfig> = None;
        if let Some(default_config) = table.get(default_topic).cloned() {
            // Java 170-174 行：默认 topic 即 TBW102 且自动创建关 → 重置其 perm
            let mut default_perm = default_config.perm;
            if default_topic == topic_validator::AUTO_CREATE_TOPIC_KEY_TOPIC
                && !auto_create_topic_enable
            {
                default_perm = perm_name::PERM_READ | perm_name::PERM_WRITE;
                if let Some(d) = table.get_mut(default_topic) {
                    d.perm = default_perm;
                }
            }
            // Java 176 行：INHERIT 检查
            if perm_name::is_inherited(default_perm) {
                let mut cfg = TopicConfig::new(topic);
                let mut queue_nums =
                    client_default_topic_queue_nums.min(default_config.write_queue_nums);
                if queue_nums < 0 {
                    queue_nums = 0;
                }
                cfg.read_queue_nums = queue_nums;
                cfg.write_queue_nums = queue_nums;
                cfg.perm = default_perm & (!perm_name::PERM_INHERIT);
                cfg.topic_sys_flag = topic_sys_flag;
                cfg.filter_type = default_config.filter_type.clone();
                eprintln!(
                    "Create new topic by default topic:[{}] config:[{:?}] producer:[{}]",
                    default_topic, cfg, remote_address
                );
                table.insert(topic.to_string(), cfg.clone());
                created = Some(cfg);
            } else {
                eprintln!(
                    "Create new topic failed, because the default topic[{}] has no perm [{}] producer:[{}]",
                    default_topic, default_perm, remote_address
                );
            }
        } else {
            eprintln!(
                "Create new topic failed, because the default topic[{}] not exist. producer:[{}]",
                default_topic, remote_address
            );
        }
        drop(table);
        if created.is_some() {
            self.data_version.next_version();
            self.persist();
            self.fire_register_hook();
        }
        created
    }

    /// Java: `createTopicInSendMessageBackMethod`（228-270 行）——
    /// 心跳重试 topic 建档（`%RETRY%group`）：已存在直返；否则
    /// `read/write=clientDefaultTopicQueueNums` 建档 + `nextVersion + persist
    /// + registerBrokerAll`。
    pub fn create_topic_in_send_message_back_method(
        &self,
        topic: &str,
        client_default_topic_queue_nums: i32,
        perm: i32,
        topic_sys_flag: i32,
    ) -> TopicConfig {
        if let Some(cfg) = self.select_topic_config(topic) {
            return cfg;
        }
        let mut table = self.topic_config_table.lock().unwrap();
        if let Some(cfg) = table.get(topic).cloned() {
            return cfg;
        }
        let mut cfg = TopicConfig::new(topic);
        cfg.read_queue_nums = client_default_topic_queue_nums;
        cfg.write_queue_nums = client_default_topic_queue_nums;
        cfg.perm = perm;
        cfg.topic_sys_flag = topic_sys_flag;
        eprintln!("create new topic {:?}", cfg);
        table.insert(topic.to_string(), cfg.clone());
        drop(table);
        self.data_version.next_version();
        self.persist();
        self.fire_register_hook();
        cfg
    }

    /// Java: `createTopicOfTranCheckMaxTime`（272-310 行）——
    /// `TRANS_CHECK_MAX_TIME_TOPIC` 建档（`sysFlag=0`；其余同上）。
    pub fn create_topic_of_tran_check_max_time(
        &self,
        client_default_topic_queue_nums: i32,
        perm: i32,
    ) -> TopicConfig {
        self.create_topic_in_send_message_back_method(
            topic_validator::RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC,
            client_default_topic_queue_nums,
            perm,
            0,
        )
    }

    /// Java: `updateTopicUnitFlag`（312-333 行）—— 置/清 UNIT 位 +
    /// `nextVersion + persist + registerBrokerAll`（topic 不存在则无操作）。
    ///
    /// OUR DEVIATION（`TopicSysFlag.java` 不在参考快照内）：
    /// `setUnitFlag/clearUnitFlag` 即 `flag | 0x1` / `flag & !0x1`
    ///（位值与 `namesrv::route::TOPIC_SYS_FLAG_UNIT` 一致）。
    pub fn update_topic_unit_flag(&self, topic: &str, unit: bool) {
        {
            let mut table = self.topic_config_table.lock().unwrap();
            match table.get_mut(topic) {
                Some(cfg) => {
                    let old = cfg.topic_sys_flag;
                    if unit {
                        cfg.topic_sys_flag |= 0x1;
                    } else {
                        cfg.topic_sys_flag &= !0x1;
                    }
                    eprintln!(
                        "update topic sys flag. oldTopicSysFlag={}, newTopicSysFlag={}",
                        old, cfg.topic_sys_flag
                    );
                }
                None => return,
            }
        }
        self.data_version.next_version();
        self.persist();
        self.fire_register_hook();
    }

    /// Java: `updateTopicUnitSubFlag`（335-353 行）—— 仅置位方向
    /// （`hasUnitSub=true` 才改表；`false` 无操作，原文无 clear 分支）。
    ///
    /// OUR DEVIATION（同上）：`setUnitSubFlag` 即 `flag | 0x2`。
    pub fn update_topic_unit_sub_flag(&self, topic: &str, has_unit_sub: bool) {
        if !has_unit_sub {
            return;
        }
        {
            let mut table = self.topic_config_table.lock().unwrap();
            match table.get_mut(topic) {
                Some(cfg) => {
                    let old = cfg.topic_sys_flag;
                    cfg.topic_sys_flag |= 0x2;
                    eprintln!(
                        "update topic sys flag. oldTopicSysFlag={}, newTopicSysFlag={}",
                        old, cfg.topic_sys_flag
                    );
                }
                None => return,
            }
        }
        self.data_version.next_version();
        self.persist();
        self.fire_register_hook();
    }

    /// Java: `updateTopicConfig`（355-366 行）—— put + `nextVersion + persist`
    ///（`registerBrokerAll` 不调，原文无）。
    pub fn update_topic_config(&self, topic_config: TopicConfig) {
        let old = self
            .topic_config_table
            .lock()
            .unwrap()
            .insert(topic_config.topic_name.clone(), topic_config.clone());
        match old {
            Some(o) => eprintln!("update topic config, old:[{:?}] new:[{:?}]", o, topic_config),
            None => eprintln!("create new topic [{:?}]", topic_config),
        }
        self.data_version.next_version();
        self.persist();
    }

    /// Java: `updateOrderTopicConfig`（368-399 行）—— 名单内非 order 置 true；
    /// 名单外是 order 清 false；有变更才 `nextVersion + persist`。
    ///
    /// OUR DEVIATION（Java 371 行 `orderKVTableFromNs != null` 门控——namesrv 下发）：
    /// std-only 单层移植以参数空集表"未下发"；空集 → 清全部 order 位（原文 null 门控
    /// 下空集同样会清全表，语义一致），有变更才 bump/persist。
    pub fn update_order_topic_config(&self, order_topics: &HashSet<String>) {
        let mut table = self.topic_config_table.lock().unwrap();
        let mut changed = false;
        for topic in order_topics {
            if let Some(cfg) = table.get_mut(topic) {
                if !cfg.order {
                    cfg.order = true;
                    changed = true;
                    eprintln!("update order topic config, topic={}, order={}", topic, true);
                }
            }
        }
        for (topic, cfg) in table.iter_mut() {
            if !order_topics.contains(topic) && cfg.order {
                cfg.order = false;
                changed = true;
                eprintln!("update order topic config, topic={}, order={}", topic, false);
            }
        }
        drop(table);
        if changed {
            self.data_version.next_version();
            self.persist();
        }
    }

    /// Java: `isOrderTopic`（401-408 行）
    pub fn is_order_topic(&self, topic: &str) -> bool {
        self.select_topic_config(topic).is_some_and(|c| c.order)
    }

    /// Java: `deleteTopicConfig`（410-419 行）—— 命中才
    /// `nextVersion + persist`；未命中记 warn。
    pub fn delete_topic_config(&self, topic: &str) {
        let old = self.topic_config_table.lock().unwrap().remove(topic);
        match old {
            Some(o) => {
                eprintln!("delete topic config OK, topic: {:?}", o);
                self.data_version.next_version();
                self.persist();
            }
            None => {
                eprintln!("delete topic config failed, topic: {} not exists", topic);
            }
        }
    }

    /// Java: `getDataVersion`（467-469 行）
    pub fn data_version(&self) -> &DataVersion {
        &self.data_version
    }

    /// Java: `getTopicConfigTable`（471-473 行）的快照
    pub fn topic_config_table_snapshot(&self) -> HashMap<String, TopicConfig> {
        self.topic_config_table.lock().unwrap().clone()
    }

    /// Java: `TopicConfigSerializeWrapper` 的 fastjson 形态 ——
    /// `{"topicConfigTable":{...},"dataVersion":{"counter":N,"timestamp":T}}`
    ///（字段名取自 FETCHED getter 名 `getTopicConfigTable/getDataVersion`；
    /// 条目按 topic 名升序写出，确定性）。
    pub fn encode(&self) -> String {
        let table = self.topic_config_table.lock().unwrap();
        let mut names: Vec<&String> = table.keys().collect();
        names.sort();
        let body = names
            .iter()
            .map(|n| format!("\"{}\":{}", json_escape(n), table[*n].encode_json()))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{{\"topicConfigTable\":{{{}}},\"dataVersion\":{}}}",
            body,
            String::from_utf8_lossy(&self.data_version.encode())
        )
    }

    /// Java: `decode`（440-450 行）—— fromJson 后 `putAll`（合并）+
    /// `assignNewOne(dataVersion)` + 首启日志（此处 `eprintln`）。
    /// 空白串 → true 无操作；结构非法 → false（Java 抛异常 → `ConfigManager.load`
    /// 走 loadBak）。
    pub fn decode(&self, json_string: &str) -> bool {
        if json_string.trim().is_empty() {
            return true;
        }
        match parse_topic_config_wrapper(json_string) {
            Some((entries, data_version)) => {
                let mut table = self.topic_config_table.lock().unwrap();
                for (name, cfg) in &entries {
                    eprintln!("load exist local topic, {:?}", cfg);
                    table.insert(name.clone(), cfg.clone());
                }
                if let Some(dv) = data_version {
                    self.data_version.assign_new_one(&dv);
                }
                true
            }
            None => false,
        }
    }

    /// Java: `SlaveSynchronize#syncTopicConfig`（SlaveSynchronize.java:55-77 行）——
    /// 版本相等（61-62 行）→ [`ConfigSyncOutcome::Unchanged`]；
    /// 否则 assignNewOne（64-65）+ clear（66）+ putAll（67-68）+ persist（69）
    /// → [`ConfigSyncOutcome::Updated`]；载荷非法 → [`ConfigSyncOutcome::Invalid`]。
    /// 空白串视为非法（`decode` 的空串 true 无操作是 load 语义，非同步语义）。
    /// 日志由 `sync_all` 按项记一次（Java 各 sync 方法内的 info/error），
    /// 此处逐条目不记（Java `putAll` 前无逐条日志）。
    pub(crate) fn sync_from_master(&self, master_json: &str) -> ConfigSyncOutcome {
        match parse_topic_config_wrapper(master_json) {
            None => ConfigSyncOutcome::Invalid,
            Some((entries, data_version)) => {
                if let Some(dv) = &data_version {
                    if self.data_version.version_equal(dv) {
                        return ConfigSyncOutcome::Unchanged;
                    }
                }
                if let Some(dv) = data_version {
                    self.data_version.assign_new_one(&dv);
                }
                let mut table = self.topic_config_table.lock().unwrap();
                table.clear();
                for (name, cfg) in &entries {
                    table.insert(name.clone(), cfg.clone());
                }
                drop(table);
                self.persist();
                ConfigSyncOutcome::Updated
            }
        }
    }

    /// Java: `configFilePath`（434-437 行）——
    /// `BrokerPathConfigHelper#getTopicConfigPath(root)`。
    /// 该 helper 不在参考快照内；`<root>/config/topicConfig.json` 依任务简报约定。
    pub fn topic_config_path(&self) -> PathBuf {
        self.store_path_root_dir
            .lock()
            .unwrap()
            .join("config")
            .join("topicConfig.json")
    }

    /// Java: `ConfigManager#persist`（ConfigManager.java:68-77 行）——
    /// `encode(true)` 写主文件（只写主文件，不写 `.bak`）。
    /// root 未装配（单测直构）→ 跳过，返回 false（Java 无此分支，std-only 护栏）。
    pub fn persist(&self) -> bool {
        if self.store_path_root_dir.lock().unwrap().as_os_str().is_empty() {
            return false;
        }
        let path = self.topic_config_path();
        if let Some(dir) = path.parent() {
            if std::fs::create_dir_all(dir).is_err() {
                return false;
            }
        }
        std::fs::write(&path, self.encode()).is_ok()
    }

    /// Java: `ConfigManager#load/loadBak`（ConfigManager.java:38-65 行）——
    /// 缺文件 → 空表 true（首启）；主文件损坏 → `.bak` 回退；
    /// `.bak` 缺失 → true，`.bak` 也坏 → false。成功后打印首启日志（decode 内）。
    pub fn load(&self) -> bool {
        if self.store_path_root_dir.lock().unwrap().as_os_str().is_empty() {
            return true; // 未装配：空表 true（首启语义）
        }
        let path = self.topic_config_path();
        match std::fs::read_to_string(&path) {
            Ok(s) if !s.is_empty() => {
                if self.decode(&s) {
                    return true;
                }
            }
            _ => {}
        }
        // Java loadBak：.bak 存在且非空才 decode；缺失 → 空表 true，损坏 → false
        match std::fs::read_to_string(path.with_extension("json.bak")) {
            Ok(s) if !s.is_empty() => self.decode(&s),
            _ => true,
        }
    }
}

// ---------------------------------------------------------------------------
// SubscriptionGroupConfig / SubscriptionGroupManager —— 对齐
// `org.apache.rocketmq.broker.subscription.SubscriptionGroupManager`
// （FETCHED-SubscriptionGroupManager.java）
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.common.subscription.SubscriptionGroupConfig`
///（字段集 = FETCHED-SubscriptionGroupManager.java 调用点
/// `setGroupName/setConsumeBroadcastEnable/setConsumeEnable/
/// isNotifyConsumerIdsChangedEnable/getRetryQueueNums` ∪ 本仓库
/// `broker::processor::SubscriptionGroupConfigSnapshot` 引
/// `SubscriptionGroupConfig.java` 默认值：
/// `groupName / consumeEnable / consumeBroadcastEnable / retryQueueNums /
/// retryMaxTimes / whichBrokerWhenConsumeSlowly / brokerId /
/// notifyConsumerIdsChangedEnable`）。
/// `SubscriptionGroupConfig.java` 本体不在参考快照内；此处 8 字段为上述证据并集
/// （未知键 decode 忽略，见 [`SubscriptionGroupConfig::decode_json`]）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionGroupConfig {
    /// Java: `groupName`
    pub group_name: String,
    /// Java: `consumeEnable`（默认 true，见 processor.rs 快照引 SubscriptionGroupConfig.java）
    pub consume_enable: bool,
    /// Java: `consumeBroadcastEnable`
    ///
    /// OUR DEVIATION（`SubscriptionGroupConfig.java` 不在参考快照内）：
    /// 默认值无证据；取 false（FETCHED `init()` 对 7 组中 4 组显式
    /// `setConsumeBroadcastEnable(true)`——若默认 true 则该调用无意义）。
    pub consume_broadcast_enable: bool,
    /// Java: `retryQueueNums`（默认 1，见 processor.rs 快照）
    pub retry_queue_nums: i32,
    /// Java: `retryMaxTimes`（默认 16，见 processor.rs 快照）
    pub retry_max_times: i32,
    /// Java: `whichBrokerWhenConsumeSlowly`（默认 1，见 processor.rs 快照）
    pub which_broker_when_consume_slowly: i64,
    /// Java: `brokerId`（默认 `MixAll.MASTER_ID = 0`，见 processor.rs 快照）
    pub broker_id: i64,
    /// Java: `notifyConsumerIdsChangedEnable`
    ///
    /// OUR DEVIATION（`SubscriptionGroupConfig.java` 不在参考快照内）：
    /// 默认值无直接证据；取 true（`ClientManageProcessor.java:89` 在配置为 null
    /// 时本地默认 `isNotifyConsumerIdsChangedEnable = true`，且 FETCHED `init()`
    /// 从未将其置 false）。
    pub notify_consumer_ids_changed_enable: bool,
}

impl SubscriptionGroupConfig {
    /// Java: `new SubscriptionGroupConfig()` + `setGroupName(group)`（各 init 块形态）
    pub fn new(group_name: &str) -> Self {
        Self {
            group_name: group_name.to_string(),
            consume_enable: true,
            consume_broadcast_enable: false,
            retry_queue_nums: 1,
            retry_max_times: 16,
            which_broker_when_consume_slowly: 1,
            broker_id: mix_all::MASTER_ID,
            notify_consumer_ids_changed_enable: true,
        }
    }

    /// fastjson 单条目形态（字段名与 Java getter 名一致；bool 小写）。
    pub fn encode_json(&self) -> String {
        format!(
            "{{\"groupName\":\"{}\",\"consumeEnable\":{},\"consumeBroadcastEnable\":{},\"retryQueueNums\":{},\"retryMaxTimes\":{},\"whichBrokerWhenConsumeSlowly\":{},\"brokerId\":{},\"notifyConsumerIdsChangedEnable\":{}}}",
            json_escape(&self.group_name),
            bool_str(self.consume_enable),
            bool_str(self.consume_broadcast_enable),
            self.retry_queue_nums,
            self.retry_max_times,
            self.which_broker_when_consume_slowly,
            self.broker_id,
            bool_str(self.notify_consumer_ids_changed_enable),
        )
    }

    /// [`SubscriptionGroupConfig::encode_json`] 的对称解码（缺键取 `new()` 默认；
    /// 未知键忽略，fastjson 宽容语义）。
    pub fn decode_json(obj: &str) -> Result<Self, String> {
        let inner = json_strip_object(obj).ok_or("SubscriptionGroupConfig 非 JSON 对象")?;
        let mut cfg = Self::new("");
        let mut has_group = false;
        for pair in json_split_top_level(inner) {
            let (k, v) = json_split_kv_pair(pair).ok_or("SubscriptionGroupConfig 条目非法")?;
            match k {
                "groupName" => {
                    cfg.group_name = json_unescape(v)?;
                    has_group = true;
                }
                "consumeEnable" => cfg.consume_enable = json_parse_bool(v)?,
                "consumeBroadcastEnable" => cfg.consume_broadcast_enable = json_parse_bool(v)?,
                "retryQueueNums" => cfg.retry_queue_nums = json_parse_i32(v)?,
                "retryMaxTimes" => cfg.retry_max_times = json_parse_i32(v)?,
                "whichBrokerWhenConsumeSlowly" => {
                    cfg.which_broker_when_consume_slowly = json_parse_i64(v)?
                }
                "brokerId" => cfg.broker_id = json_parse_i64(v)?,
                "notifyConsumerIdsChangedEnable" => {
                    cfg.notify_consumer_ids_changed_enable = json_parse_bool(v)?
                }
                _ => {} // fastjson 忽略未知字段
            }
        }
        if !has_group {
            return Err("SubscriptionGroupConfig 缺 groupName".to_string());
        }
        Ok(cfg)
    }
}

/// Java: `SubscriptionGroupManager`（FETCHED-SubscriptionGroupManager.java:34-40）
pub struct SubscriptionGroupManager {
    /// Java: `subscriptionGroupTable`
    subscription_group_table: Mutex<HashMap<String, SubscriptionGroupConfig>>,
    /// Java: `dataVersion`（变更 `nextVersion`；`find` 自动创建分支同样
    /// `nextVersion + persist`，120-132 行）
    data_version: DataVersion,
    /// Java: `BrokerPathConfigHelper#getSubscriptionGroupPath(root)` 的 root 部分
    ///（helper 不在参考快照内；`<root>/config/subscriptionGroup.json` 依任务简报约定）。
    store_path_root_dir: Mutex<PathBuf>,
    /// Java: `brokerController.getBrokerConfig().isAutoCreateSubscriptionGroup()`
    ///（BrokerConfig.java:53 默认 true；本层无 BrokerController，显式字段承载，
    /// 默认 true 与 Java 一致）。
    auto_create_subscription_group: AtomicBool,
}

impl SubscriptionGroupManager {
    /// Java: `new SubscriptionGroupManager()`（42-44 行）—— `init()` 种子 7 系统组。
    pub fn new() -> Self {
        let mgr = Self {
            subscription_group_table: Mutex::new(HashMap::new()),
            data_version: DataVersion::new(),
            store_path_root_dir: Mutex::new(PathBuf::new()),
            auto_create_subscription_group: AtomicBool::new(true),
        };
        mgr.init();
        mgr
    }

    /// Java: `init()`（51-97 行）—— 7 系统组种子（其中 4 组 `consumeBroadcastEnable=true`）。
    fn init(&self) {
        let mut table = self.subscription_group_table.lock().unwrap();
        for group in [
            TOOLS_CONSUMER_GROUP,
            FILTERSRV_CONSUMER_GROUP,
            SELF_TEST_CONSUMER_GROUP,
        ] {
            table.insert(group.to_string(), SubscriptionGroupConfig::new(group));
        }
        for group in [
            ONS_HTTP_PROXY_GROUP,
            CID_ONSAPI_PULL_GROUP,
            CID_ONSAPI_PERMISSION_GROUP,
            CID_ONSAPI_OWNER_GROUP,
        ] {
            let mut cfg = SubscriptionGroupConfig::new(group);
            cfg.consume_broadcast_enable = true;
            table.insert(group.to_string(), cfg);
        }
    }

    /// 装配 store root（语义同 `TopicConfigManager::set_store_root_dir`）
    pub fn set_store_root_dir(&self, root: PathBuf) {
        *self.store_path_root_dir.lock().unwrap() = root;
    }

    /// 覆盖自动创建订阅组开关（Java 侧读 `BrokerConfig` 实时值）
    pub fn set_auto_create_subscription_group(&self, enable: bool) {
        self.auto_create_subscription_group.store(enable, Ordering::SeqCst);
    }

    /// Java: `updateSubscriptionGroupConfig`（99-110 行）—— put +
    /// `nextVersion + persist`（`registerBrokerAll` 不调，原文无）。
    pub fn update_subscription_group_config(&self, config: SubscriptionGroupConfig) {
        let old = self
            .subscription_group_table
            .lock()
            .unwrap()
            .insert(config.group_name.clone(), config.clone());
        match old {
            Some(o) => eprintln!(
                "update subscription group config, old: {:?} new: {:?}",
                o, config
            ),
            None => eprintln!("create new subscription group, {:?}", config),
        }
        self.data_version.next_version();
        self.persist();
    }

    /// Java: `disableConsume`（112-118 行）—— 命中才 `consumeEnable=false +
    /// nextVersion`（persist 不调，原文无）。
    pub fn disable_consume(&self, group_name: &str) {
        if let Some(cfg) = self.subscription_group_table.lock().unwrap().get_mut(group_name) {
            cfg.consume_enable = false;
            self.data_version.next_version();
        }
    }

    /// Java: `findSubscriptionGroupConfig`（120-136 行）—— 缺失且
    /// `autoCreateSubscriptionGroup || isSysConsumerGroup(group)` 时自动创建
    /// （`putIfAbsent`；进入该分支即 `nextVersion + persist`，无论是否实际插入，
    /// 130-131 行无条件执行）。
    pub fn find_subscription_group_config(&self, group: &str) -> Option<SubscriptionGroupConfig> {
        if let Some(cfg) = self.subscription_group_table.lock().unwrap().get(group).cloned() {
            return Some(cfg);
        }
        let auto = self.auto_create_subscription_group.load(Ordering::SeqCst);
        if auto || mix_all::is_sys_consumer_group(group) {
            let cfg = SubscriptionGroupConfig::new(group);
            let prev = self
                .subscription_group_table
                .lock()
                .unwrap()
                .insert(group.to_string(), cfg.clone());
            if prev.is_none() {
                eprintln!("auto create a subscription group, {:?}", cfg);
            }
            self.data_version.next_version();
            self.persist();
            return Some(cfg);
        }
        None
    }

    /// Java: `getDataVersion`（177-179 行）
    pub fn data_version(&self) -> &DataVersion {
        &self.data_version
    }

    /// Java: `getSubscriptionGroupTable`（173-175 行）的快照
    pub fn subscription_group_table_snapshot(&self) -> HashMap<String, SubscriptionGroupConfig> {
        self.subscription_group_table.lock().unwrap().clone()
    }

    /// Java: `deleteSubscriptionGroupConfig`（181-190 行）—— 命中才
    /// `nextVersion + persist`；未命中记 warn。
    pub fn delete_subscription_group_config(&self, group_name: &str) {
        let old = self.subscription_group_table.lock().unwrap().remove(group_name);
        match old {
            Some(o) => {
                eprintln!("delete subscription group OK, subscription group:{:?}", o);
                self.data_version.next_version();
                self.persist();
            }
            None => {
                eprintln!(
                    "delete subscription group failed, subscription groupName: {} not exist",
                    group_name
                );
            }
        }
    }

    /// Java: `encode(prettyFormat)`（161-163 行）的紧凑形态 ——
    /// `{"subscriptionGroupTable":{...},"dataVersion":{...}}`
    ///（字段名取自 FETCHED getter；条目按组名升序写出，确定性）。
    pub fn encode(&self) -> String {
        let table = self.subscription_group_table.lock().unwrap();
        let mut names: Vec<&String> = table.keys().collect();
        names.sort();
        let body = names
            .iter()
            .map(|n| format!("\"{}\":{}", json_escape(n), table[*n].encode_json()))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{{\"subscriptionGroupTable\":{{{}}},\"dataVersion\":{}}}",
            body,
            String::from_utf8_lossy(&self.data_version.encode())
        )
    }

    /// Java: `decode`（165-172 行）—— `putAll`（合并）+ `assignNewOne` +
    /// 首启日志。空白串 → true；结构非法 → false（走 loadBak）。
    pub fn decode(&self, json_string: &str) -> bool {
        if json_string.trim().is_empty() {
            return true;
        }
        match parse_subscription_group_wrapper(json_string) {
            Some((entries, data_version)) => {
                let mut table = self.subscription_group_table.lock().unwrap();
                for (name, cfg) in &entries {
                    eprintln!("load exist subscription group, {:?}", cfg);
                    table.insert(name.clone(), cfg.clone());
                }
                if let Some(dv) = data_version {
                    self.data_version.assign_new_one(&dv);
                }
                true
            }
            None => false,
        }
    }

    /// Java: `SlaveSynchronize#syncSubscriptionGroupConfig`
    ///（SlaveSynchronize.java:119-143 行）—— 版本相等（127-128 行）→
    /// [`ConfigSyncOutcome::Unchanged`]；否则 assignNewOne（131-132）+ clear（133）
    /// + putAll（134-135）+ persist（136）→ [`ConfigSyncOutcome::Updated`]；
    /// 载荷非法 → [`ConfigSyncOutcome::Invalid`]。
    /// 日志由 `sync_all` 按项记一次（见 topic 侧同形注记），此处逐条目不记。
    pub(crate) fn sync_from_master(&self, master_json: &str) -> ConfigSyncOutcome {
        match parse_subscription_group_wrapper(master_json) {
            None => ConfigSyncOutcome::Invalid,
            Some((entries, data_version)) => {
                if let Some(dv) = &data_version {
                    if self.data_version.version_equal(dv) {
                        return ConfigSyncOutcome::Unchanged;
                    }
                }
                if let Some(dv) = data_version {
                    self.data_version.assign_new_one(&dv);
                }
                let mut table = self.subscription_group_table.lock().unwrap();
                table.clear();
                for (name, cfg) in &entries {
                    table.insert(name.clone(), cfg.clone());
                }
                drop(table);
                self.persist();
                ConfigSyncOutcome::Updated
            }
        }
    }

    /// Java: `configFilePath`（144-147 行）—— helper 不在参考快照内；
    /// `<root>/config/subscriptionGroup.json` 依任务简报约定。
    pub fn subscription_group_path(&self) -> PathBuf {
        self.store_path_root_dir
            .lock()
            .unwrap()
            .join("config")
            .join("subscriptionGroup.json")
    }

    /// Java: `ConfigManager#persist` —— 只写主文件；root 未装配 → false。
    pub fn persist(&self) -> bool {
        if self.store_path_root_dir.lock().unwrap().as_os_str().is_empty() {
            return false;
        }
        let path = self.subscription_group_path();
        if let Some(dir) = path.parent() {
            if std::fs::create_dir_all(dir).is_err() {
                return false;
            }
        }
        std::fs::write(&path, self.encode()).is_ok()
    }

    /// Java: `ConfigManager#load/loadBak` —— 缺文件 → true；主坏 → `.bak` 回退；
    /// `.bak` 缺失 → true，`.bak` 也坏 → false。
    pub fn load(&self) -> bool {
        if self.store_path_root_dir.lock().unwrap().as_os_str().is_empty() {
            return true;
        }
        let path = self.subscription_group_path();
        match std::fs::read_to_string(&path) {
            Ok(s) if !s.is_empty() => {
                if self.decode(&s) {
                    return true;
                }
            }
            _ => {}
        }
        match std::fs::read_to_string(path.with_extension("json.bak")) {
            Ok(s) if !s.is_empty() => self.decode(&s),
            _ => true,
        }
    }
}

// ---------------------------------------------------------------------------
// 小 JSON 工具（std-only，无 serde/fastjson；`namesrv::route` 内同类函数的
// broker 侧对等实现——跨层导入 namesrv 会倒置依赖方向，此处独立实现）
// ---------------------------------------------------------------------------

/// fastjson 字符串转义（与 `escape_consumer_id_into` 同语义，见其注）
fn json_escape(s: &str) -> String {
    let mut buf = Vec::with_capacity(s.len() + 2);
    escape_consumer_id_into(&mut buf, s);
    String::from_utf8(buf).unwrap_or_default()
}

fn bool_str(v: bool) -> &'static str {
    if v { "true" } else { "false" }
}

/// 去对象外层 `{...}`（配平校验；失配 → None）
fn json_strip_object(raw: &str) -> Option<&str> {
    let t = raw.trim();
    if t.starts_with('{') && t.ends_with('}') && t.len() >= 2 {
        Some(t[1..t.len() - 1].trim())
    } else {
        None
    }
}

/// 顶层逗号切分（跳过嵌套与引号内逗号）
fn json_split_top_level(src: &str) -> Vec<&str> {
    let b = src.as_bytes();
    let mut parts = Vec::new();
    let mut depth_curly: i32 = 0;
    let mut depth_sq: i32 = 0;
    let mut in_str = false;
    let mut start = 0;
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if in_str {
            if c == b'\\' {
                i += 1;
            } else if c == b'"' {
                in_str = false;
            }
        } else {
            match c {
                b'"' => in_str = true,
                b'{' => depth_curly += 1,
                b'[' => depth_sq += 1,
                b'}' => depth_curly -= 1,
                b']' => depth_sq -= 1,
                b',' if depth_curly == 0 && depth_sq == 0 => {
                    parts.push(src[start..i].trim());
                    start = i + 1;
                }
                _ => {}
            }
        }
        i += 1;
    }
    let last = src[start..].trim();
    if !last.is_empty() {
        parts.push(last);
    }
    parts
}

/// 切分 `"key": value` 对（key 为无转义引号串；Java topic/组名不含引号）
fn json_split_kv_pair(pair: &str) -> Option<(&str, &str)> {
    let p = pair.trim();
    let body = p.strip_prefix('"')?;
    let end = body.find('"')?;
    let key = &body[..end];
    let rest = body[end + 1..].trim_start();
    let val = rest.strip_prefix(':')?;
    Some((key, val.trim()))
}

/// 解析 JSON 整数
fn json_parse_i32(raw: &str) -> Result<i32, String> {
    raw.trim()
        .parse()
        .map_err(|_| format!("非整数: {}", raw.trim()))
}

/// 解析 JSON 长整数
fn json_parse_i64(raw: &str) -> Result<i64, String> {
    raw.trim()
        .parse()
        .map_err(|_| format!("非整数: {}", raw.trim()))
}

/// 解析 JSON 布尔（`true/false` 小写，fastjson 形态）
fn json_parse_bool(raw: &str) -> Result<bool, String> {
    match raw.trim() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(format!("非布尔: {}", raw.trim())),
    }
}

/// 解析 JSON 字符串（`"..."` + 转义还原）
fn json_unescape(raw: &str) -> Result<String, String> {
    let t = raw.trim();
    if !(t.starts_with('"') && t.ends_with('"') && t.len() >= 2) {
        return Err(format!("非 JSON 字符串: {}", t));
    }
    let inner = &t[1..t.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('"') => out.push('"'),
            Some('\\') => out.push('\\'),
            Some('/') => out.push('/'),
            Some('b') => out.push('\u{08}'),
            Some('f') => out.push('\u{0C}'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                if hex.len() != 4 {
                    return Err("JSON \\u 转义截断".to_string());
                }
                let code = u32::from_str_radix(&hex, 16)
                    .map_err(|_| "JSON \\u 非十六进制".to_string())?;
                out.push(char::from_u32(code).ok_or("JSON \\u 非法码点")?);
            }
            _ => return Err("JSON 非法转义".to_string()),
        }
    }
    Ok(out)
}

/// 在对象体内定位 `"key"` 后的值（对象/值均可；返回配平后的值切片）
fn json_find_value<'a>(src: &'a str, key: &str) -> Option<&'a str> {
    let quoted = format!("\"{}\"", key);
    let mut search = src;
    loop {
        let pos = search.find(quoted.as_str())?;
        let after = search[pos + quoted.len()..].trim_start();
        if !after.starts_with(':') {
            search = &search[pos + quoted.len()..];
            continue;
        }
        let val = after[1..].trim_start();
        return Some(json_value_span(val));
    }
}

/// 取 JSON 值的完整跨度（对象/数组配平；标量截至 `,`/`}`/`]`）
fn json_value_span(src: &str) -> &str {
    let b = src.as_bytes();
    if b.is_empty() {
        return src;
    }
    match b[0] {
        b'"' => {
            let mut i = 1;
            while i < b.len() {
                if b[i] == b'\\' {
                    i += 1;
                } else if b[i] == b'"' {
                    return &src[..=i];
                }
                i += 1;
            }
            src
        }
        b'{' => {
            let mut depth = 0;
            let mut in_str = false;
            let mut i = 0;
            while i < b.len() {
                let c = b[i];
                if in_str {
                    if c == b'\\' {
                        i += 1;
                    } else if c == b'"' {
                        in_str = false;
                    }
                } else {
                    match c {
                        b'"' => in_str = true,
                        b'{' => depth += 1,
                        b'}' => {
                            depth -= 1;
                            if depth == 0 {
                                return &src[..=i];
                            }
                        }
                        _ => {}
                    }
                }
                i += 1;
            }
            src
        }
        _ => {
            let mut i = 0;
            while i < b.len() && !matches!(b[i], b',' | b'}' | b']') {
                i += 1;
            }
            src[..i].trim_end()
        }
    }
}

/// 解析 `TopicConfigSerializeWrapper` JSON → (条目表, dataVersion?)。
/// `dataVersion` 缺失 → None（调用方保留当前版本；Java 原文必带）。
fn parse_topic_config_wrapper(
    json: &str,
) -> Option<(HashMap<String, TopicConfig>, Option<DataVersion>)> {
    let t = json.trim();
    if !(t.starts_with('{') && t.ends_with('}')) {
        return None;
    }
    let mut entries = HashMap::new();
    if let Some(raw) = json_find_value(t, "topicConfigTable") {
        let inner = json_strip_object(raw)?;
        for pair in json_split_top_level(inner) {
            let (k, v) = json_split_kv_pair(pair)?;
            let cfg = TopicConfig::decode_json(v).ok()?;
            entries.insert(k.to_string(), cfg);
        }
    } else {
        return None;
    }
    let dv =
        json_find_value(t, "dataVersion").and_then(|raw| DataVersion::decode(raw.as_bytes()).ok());
    Some((entries, dv))
}

/// 解析订阅组 wrapper JSON → (条目表, dataVersion?)（结构同上）
fn parse_subscription_group_wrapper(
    json: &str,
) -> Option<(HashMap<String, SubscriptionGroupConfig>, Option<DataVersion>)> {
    let t = json.trim();
    if !(t.starts_with('{') && t.ends_with('}')) {
        return None;
    }
    let mut entries = HashMap::new();
    if let Some(raw) = json_find_value(t, "subscriptionGroupTable") {
        let inner = json_strip_object(raw)?;
        for pair in json_split_top_level(inner) {
            let (k, v) = json_split_kv_pair(pair)?;
            let cfg = SubscriptionGroupConfig::decode_json(v).ok()?;
            entries.insert(k.to_string(), cfg);
        }
    } else {
        return None;
    }
    let dv =
        json_find_value(t, "dataVersion").and_then(|raw| DataVersion::decode(raw.as_bytes()).ok());
    Some((entries, dv))
}

/// Java: `ConsumerOffsetManager`（FETCHED-ConsumerOffsetManager.java:36-43）——
/// `offsetTable: "topic@group" → (queueId → offset)`。
pub struct ConsumerOffsetManager {
    /// Java: `offsetTable`（复合键 `"topic@group"`，`TOPIC_GROUP_SEPARATOR = "@"`，38 行）
    offset_table: Mutex<HashMap<String, HashMap<i32, i64>>>,
    /// Java: `BrokerPathConfigHelper#getConsumerOffsetPath(root)` 的 root 部分
    ///（helper 不在参考快照内；`<root>/config/consumerOffset.json`，与
    /// `store::transaction` 同形，见 [`ConsumerOffsetManager::consumer_offset_path`]）。
    store_path_root_dir: Mutex<PathBuf>,
}

impl ConsumerOffsetManager {
    pub fn new() -> Self {
        Self {
            offset_table: Mutex::new(HashMap::new()),
            store_path_root_dir: Mutex::new(PathBuf::new()),
        }
    }

    /// 装配 store root（语义同 `TopicConfigManager::set_store_root_dir`）
    pub fn set_store_root_dir(&self, root: PathBuf) {
        *self.store_path_root_dir.lock().unwrap() = root;
    }

    /// Java: `"topic@group"` 复合键（121-124 行注释形态）
    fn offset_key(topic: &str, group: &str) -> String {
        format!("{}@{}", topic, group)
    }

    /// Java: `topicAtGroup.split(TOPIC_GROUP_SEPARATOR)` + `arrays.length == 2`
    ///（52-67/85-119 行各遍历形态）——恰两段才 `(topic, group)`，含 `@` 的 key 跳过。
    fn split_topic_group(key: &str) -> Option<(&str, &str)> {
        let mut parts = key.split('@');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(topic), Some(group), None) => Some((topic, group)),
            _ => None,
        }
    }

    /// Java: `commitOffset(clientHost, group, topic, queueId, offset)`（121-126 行）
    /// + 私有重载（128-140 行）—— 缺表建表（初始容量 32 的 HashMap ；
    /// std-only 不预分配，语义等价）；存量更大（`offset < storeOffset`）记 warn
    ///（136-137 行 `[NOTIFYME]` 形态，此处 `eprintln`）。
    /// persist 不调（原文无该调用；落盘由定时 flush 承担）。
    pub fn commit_offset(
        &self,
        client_host: &str,
        group: &str,
        topic: &str,
        queue_id: i32,
        offset: i64,
    ) {
        let key = Self::offset_key(topic, group);
        let mut table = self.offset_table.lock().unwrap();
        match table.get_mut(&key) {
            None => {
                let mut queues = HashMap::new();
                queues.insert(queue_id, offset);
                table.insert(key, queues);
            }
            Some(queues) => {
                let prev = queues.insert(queue_id, offset);
                if prev.is_some_and(|s| offset < s) {
                    eprintln!(
                        "[NOTIFYME]update consumer offset less than store. clientHost={}, key={}, queueId={}, requestOffset={}, storeOffset={}",
                        client_host,
                        key,
                        queue_id,
                        offset,
                        prev.unwrap_or(0)
                    );
                }
            }
        }
    }

    /// Java: `queryOffset(group, topic, queueId)`（142-153 行）—— 无记录 -1。
    pub fn query_offset(&self, group: &str, topic: &str, queue_id: i32) -> i64 {
        let key = Self::offset_key(topic, group);
        self.offset_table
            .lock()
            .unwrap()
            .get(&key)
            .and_then(|queues| queues.get(&queue_id))
            .copied()
            .unwrap_or(-1)
    }

    /// Java: `queryOffset(group, topic)`（222-226 行）—— 整组 queue→offset 克隆；
    /// 无记录 `None`（Java 返回 null）。
    pub fn query_offset_map(&self, group: &str, topic: &str) -> Option<HashMap<i32, i64>> {
        let key = Self::offset_key(topic, group);
        self.offset_table.lock().unwrap().get(&key).cloned()
    }

    /// Java: `whichTopicByConsumer(group)`（85-101 行）
    pub fn which_topic_by_consumer(&self, group: &str) -> HashSet<String> {
        self.offset_table
            .lock()
            .unwrap()
            .keys()
            .filter_map(|key| {
                let (topic, g) = Self::split_topic_group(key)?;
                (g == group).then(|| topic.to_string())
            })
            .collect()
    }

    /// Java: `whichGroupByTopic(topic)`（103-119 行）
    pub fn which_group_by_topic(&self, topic: &str) -> HashSet<String> {
        self.offset_table
            .lock()
            .unwrap()
            .keys()
            .filter_map(|key| {
                let (t, group) = Self::split_topic_group(key)?;
                (t == topic).then(|| group.to_string())
            })
            .collect()
    }

    /// Java: `queryMinOffsetInAllGroup(topic, filterGroups)`（186-220 行）——
    /// `min_offset_in_queue` 即 `MessageStore#getMinOffsetInQueue`（206 行）；
    /// `filterGroups` 逗号分隔（`UtilAll.isBlank` 判空 → `is_empty()` 等价，
    /// 空串不过滤）；`entry.value >= minOffset` 才纳入（207 行）；
    /// 首值 `Math.min(MAX_VALUE, v)`（210 行）。
    pub fn query_min_offset_in_all_group(
        &self,
        topic: &str,
        filter_groups: &str,
        min_offset_in_queue: impl Fn(&str, i32) -> i64,
    ) -> HashMap<i32, i64> {
        let mut filtered_out: HashSet<String> = HashSet::new();
        if !filter_groups.is_empty() {
            for group in filter_groups.split(',') {
                filtered_out.insert(group.to_string());
            }
        }
        let mut queue_min_offset: HashMap<i32, i64> = HashMap::new();
        let table = self.offset_table.lock().unwrap();
        for (key, queues) in table.iter() {
            let Some((t, group)) = Self::split_topic_group(key) else {
                continue;
            };
            if t != topic || filtered_out.contains(group) {
                continue;
            }
            for (queue_id, persisted) in queues {
                let min_offset = min_offset_in_queue(topic, *queue_id);
                if *persisted >= min_offset {
                    queue_min_offset
                        .entry(*queue_id)
                        .and_modify(|m| {
                            if *persisted < *m {
                                *m = *persisted;
                            }
                        })
                        .or_insert((*persisted).min(i64::MAX));
                }
            }
        }
        queue_min_offset
    }

    /// Java: `cloneOffset(srcGroup, destGroup, topic)`（228-233 行）——
    /// 源存在才整表克隆覆盖目标。
    pub fn clone_offset(&self, src_group: &str, dest_group: &str, topic: &str) {
        let src_key = Self::offset_key(topic, src_group);
        let cloned = self.offset_table.lock().unwrap().get(&src_key).cloned();
        if let Some(queues) = cloned {
            let dest_key = Self::offset_key(topic, dest_group);
            self.offset_table.lock().unwrap().insert(dest_key, queues);
        }
    }

    /// Java: `removeOffset(group)`（235-249 行）—— `contains(group)` 预筛 +
    /// `split==2 && arrays[1]==group` 精确删；命中记 warn（244 行）。
    pub fn remove_offset(&self, group: &str) {
        let mut table = self.offset_table.lock().unwrap();
        let victims: Vec<String> = table
            .keys()
            .filter(|key| {
                key.contains(group)
                    && Self::split_topic_group(key).is_some_and(|(_, g)| g == group)
            })
            .cloned()
            .collect();
        for key in victims {
            table.remove(&key);
            eprintln!("clean group offset {}", key);
        }
    }

    /// Java: `scanUnsubscribedTopic`（52-69 行）—— key 拆分恰两段；
    /// `findSubscriptionData(group, topic) == null`
    /// 且 `offsetBehindMuchThanData` 时整 key 删除（warn）。
    ///
    /// `has_subscription(group, topic)` 即
    /// `ConsumerManager#findSubscriptionData(group, topic) != null`；
    /// `min_offset_in_queue` 即 `MessageStore#getMinOffsetInQueue`（77 行）。
    pub fn scan_unsubscribed_topic(
        &self,
        has_subscription: impl Fn(&str, &str) -> bool,
        min_offset_in_queue: impl Fn(&str, i32) -> i64,
    ) {
        let victims: Vec<String> = {
            let table = self.offset_table.lock().unwrap();
            table
                .iter()
                .filter(|(key, queues)| {
                    let Some((topic, group)) = Self::split_topic_group(key) else {
                        return false;
                    };
                    !has_subscription(group, topic)
                        && Self::offset_behind_much_than_data(topic, queues, &min_offset_in_queue)
                })
                .map(|(key, _)| key.clone())
                .collect()
        };
        if !victims.is_empty() {
            let mut table = self.offset_table.lock().unwrap();
            for key in victims {
                table.remove(&key);
                eprintln!("remove topic offset, {}", key);
            }
        }
    }

    /// Java: `offsetBehindMuchThanData(topic, table)`（71-83 行）——
    /// 空表 false；**全条目** `persisted <= minStore` 才 true（一票否决）。
    fn offset_behind_much_than_data(
        topic: &str,
        queue_offsets: &HashMap<i32, i64>,
        min_offset_in_queue: &impl Fn(&str, i32) -> i64,
    ) -> bool {
        if queue_offsets.is_empty() {
            return false;
        }
        queue_offsets
            .iter()
            .all(|(queue_id, persisted)| *persisted <= min_offset_in_queue(topic, *queue_id))
    }

    /// Java: `encode()/encode(prettyFormat)`（155-157/174-176 行）——
    /// `RemotingSerializable.toJson(this)` 紧凑形态：
    /// `{"offsetTable":{"topic@group":{"0":1,...}}}`（整数键 fastjson 写出
    /// 引号串形态；条目按 key 升序，确定性）。
    pub fn encode(&self) -> String {
        let table = self.offset_table.lock().unwrap();
        let mut keys: Vec<&String> = table.keys().collect();
        keys.sort();
        let body = keys
            .iter()
            .map(|k| {
                let queues = &table[*k];
                let mut qids: Vec<&i32> = queues.keys().collect();
                qids.sort();
                let inner = qids
                    .iter()
                    .map(|q| format!("\"{}\":{}", q, queues[*q]))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("\"{}\":{{{}}}", json_escape(k), inner)
            })
            .collect::<Vec<_>>()
            .join(",");
        format!("{{\"offsetTable\":{{{}}}}}", body)
    }

    /// Java: `decode`（164-172 行）—— fromJson 后**整体替换**
    /// （169 行直接赋值，非 `putAll`，与 topic/sub 管理器不同）；
    /// 空白串 → true 无操作（Java `fromJson("")` 得 null → `obj != null` 跳过）；
    /// 结构非法 → false（Java 抛异常 → `ConfigManager.load` 走 loadBak）。
    pub fn decode(&self, json_string: &str) -> bool {
        if json_string.trim().is_empty() {
            return true;
        }
        match parse_consumer_offset_table(json_string) {
            Some(next) => {
                *self.offset_table.lock().unwrap() = next;
                true
            }
            None => false,
        }
    }

    /// Java: `SlaveSynchronize#syncConsumerOffset`（SlaveSynchronize.java:79-93 行）——
    /// 无版本比对：`offsetTable.putAll`（85-86 行）合并 + persist（87 行）。
    /// 与 `decode` 的整体替换不同，此处是合并（存量 key 保留，主机值覆盖）。
    /// 解析失败 → false（Java 对应 `catch (Exception e)` 分支）。
    /// 非公开（应用逻辑收敛至 `slave_sync::SlaveSynchronize::sync_all`）。
    pub(crate) fn merge_from_master(&self, master_json: &str) -> bool {
        match parse_consumer_offset_table(master_json) {
            None => false,
            Some(next) => {
                let mut table = self.offset_table.lock().unwrap();
                for (key, queues) in next {
                    table.insert(key, queues);
                }
                drop(table);
                self.persist();
                true
            }
        }
    }

    /// Java: `configFilePath`（160-162 行）——
    /// `BrokerPathConfigHelper#getConsumerOffsetPath(root)`。
    /// 该 helper 不在参考快照内；`<root>/config/consumerOffset.json`
    ///（`store::transaction` 同形，见该处引证）。
    pub fn consumer_offset_path(&self) -> PathBuf {
        self.store_path_root_dir
            .lock()
            .unwrap()
            .join("config")
            .join("consumerOffset.json")
    }

    /// Java: `ConfigManager#persist` —— 只写主文件；root 未装配 → false。
    pub fn persist(&self) -> bool {
        if self.store_path_root_dir.lock().unwrap().as_os_str().is_empty() {
            return false;
        }
        let path = self.consumer_offset_path();
        if let Some(dir) = path.parent() {
            if std::fs::create_dir_all(dir).is_err() {
                return false;
            }
        }
        std::fs::write(&path, self.encode()).is_ok()
    }

    /// Java: `ConfigManager#load/loadBak` —— 缺文件 → true；主坏 → `.bak` 回退；
    /// `.bak` 缺失 → true，`.bak` 也坏 → false。
    pub fn load(&self) -> bool {
        if self.store_path_root_dir.lock().unwrap().as_os_str().is_empty() {
            return true;
        }
        let path = self.consumer_offset_path();
        match std::fs::read_to_string(&path) {
            Ok(s) if !s.is_empty() => {
                if self.decode(&s) {
                    return true;
                }
            }
            _ => {}
        }
        match std::fs::read_to_string(path.with_extension("json.bak")) {
            Ok(s) if !s.is_empty() => self.decode(&s),
            _ => true,
        }
    }
}

/// 解析 `ConsumerOffsetManager` wrapper JSON → `offsetTable`
///（`{"offsetTable":{"topic@group":{"qid":off}}}`；内层键为引号整数）。
/// 顶层缺 `offsetTable` → None；`offsetTable` 非对象 → None（Java 抛异常等价 false）。
fn parse_consumer_offset_table(json: &str) -> Option<HashMap<String, HashMap<i32, i64>>> {
    let t = json.trim();
    if !(t.starts_with('{') && t.ends_with('}')) {
        return None;
    }
    let raw = json_find_value(t, "offsetTable")?;
    let inner = json_strip_object(raw)?;
    let mut out = HashMap::new();
    for pair in json_split_top_level(inner) {
        let (k, v) = json_split_kv_pair(pair)?;
        let queues_raw = json_strip_object(v)?;
        let mut queues = HashMap::new();
        for qp in json_split_top_level(queues_raw) {
            let (qk, qv) = json_split_kv_pair(qp)?;
            queues.insert(json_parse_i32(qk).ok()?, json_parse_i64(qv).ok()?);
        }
        out.insert(k.to_string(), queues);
    }
    Some(out)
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
/// producerManager / consumerOffsetManager / topicConfigManager /
/// subscriptionGroupManager + consumerIdsChangeListener）
pub struct ClientManageContext {
    pub consumer_manager: ConsumerManager,
    pub producer_manager: ProducerManager,
    pub consumer_offset_manager: ConsumerOffsetManager,
    /// Java: `BrokerController#getSubscriptionGroupManager` —— 心跳 86-91 行
    /// `findSubscriptionGroupConfig`（重试 topic 建档参数 + notify 门控）的归属层。
    pub subscription_group_manager: SubscriptionGroupManager,
    /// Java: `BrokerController#getTopicConfigManager` —— 心跳 97-100 行
    /// `createTopicInSendMessageBackMethod` 的归属层。
    pub topic_config_manager: TopicConfigManager,
    /// Java: `consumerIdsChangeListener`（CHANGE 事件出口）。
    /// `None` = 未装配（旧 ext 路径/无需 notify 的单测）；`Some` = 使能 changed-notify。
    /// Java 侧门控 `brokerConfig.isNotifyConsumerIdsChangedEnable`（默认 true）
    /// 在本 ctx 无 BrokerConfig——hook 置入即视为使能。
    notify_sender: Mutex<Option<Arc<dyn NotifySender>>>,
    /// Java: `DefaultMessageStore#checkInDiskByConsumeOffset(topic, queueId, 0)`
    ///（`ConsumerManageProcessor.java:138-143` 引用的落盘判定）的 std-only 钩子：
    /// 有则以其结果为准（store 层按 consumeOffset 取索引、比对 commitLog 最大偏移）；
    /// 无则回落 `minOffsetInQueue > 0`（旧启发式，行为保持，见 `query_consumer_offset`）。
    check_in_disk: Mutex<Option<Arc<dyn Fn(&str, i32) -> bool + Send + Sync>>>,
}

impl ClientManageContext {
    pub fn new() -> Self {
        Self {
            consumer_manager: ConsumerManager::new(),
            producer_manager: ProducerManager::new(),
            consumer_offset_manager: ConsumerOffsetManager::new(),
            subscription_group_manager: SubscriptionGroupManager::new(),
            topic_config_manager: TopicConfigManager::new(),
            notify_sender: Mutex::new(None),
            check_in_disk: Mutex::new(None),
        }
    }

    /// 装配 changed-notify 出口（Java: BrokerController 装配
    /// `DefaultConsumerIdsChangeListener` + `Broker2Client`）。
    pub fn set_notify_sender(&self, sender: Arc<dyn NotifySender>) {
        *self.notify_sender.lock().unwrap() = Some(sender);
    }

    /// 装配落盘判定钩子（Java: `DefaultMessageStore#checkInDiskByConsumeOffset`；
    /// store 层持有 `DefaultMessageStore` 的接入方装配）。
    pub fn set_check_in_disk_hook(&self, hook: Arc<dyn Fn(&str, i32) -> bool + Send + Sync>) {
        *self.check_in_disk.lock().unwrap() = Some(hook);
    }

    /// 会话超时摘除扇出 —— consumer + producer 双表 scan。
    /// Java 侧 BrokerController 定时分别调度两表 scan（BrokerController 本体
    /// 不在本移植范围）；此处提供同语义扇出入口，返回两表摘除条目之并。
    pub fn scan_not_active_channel(&self) -> Vec<(String, String)> {
        let mut removed = self.consumer_manager.scan_not_active_channel();
        removed.extend(self.producer_manager.scan_not_active_channel());
        removed
    }

    /// 通道销毁全量清理扇出 —— consumer + producer 双表 `doChannelCloseEvent`。
    /// Java 侧 Netty `channelInactive` 逐 manager 调用；此处扇出并对受影响组
    /// 经 `notify_sender` 下发 CHANGE（`notify_group_changed` 对无成员组静默跳过，
    /// 与 Java 空 channel 列表扇出等价）。返回受影响组（去重排序）。
    pub fn do_channel_close_event(&self, channel_addr: &str) -> Vec<String> {
        let mut affected = self.consumer_manager.do_channel_close_event(channel_addr);
        affected.extend(self.producer_manager.do_channel_close_event(channel_addr));
        affected.sort();
        affected.dedup();
        for group in &affected {
            notify_group_changed(self, group);
        }
        affected
    }

    /// `ConsumerOffsetManager#scanUnsubscribedTopic` 的 ctx 扇出 ——
    /// `has_subscription` 取 `ConsumerManager#findSubscriptionData` 存续判定；
    /// `min_offset_in_queue` 即 `MessageStore#getMinOffsetInQueue`（调用方注入）。
    pub fn scan_unsubscribed_topic(&self, min_offset_in_queue: impl Fn(&str, i32) -> i64) {
        self.consumer_offset_manager.scan_unsubscribed_topic(
            |group, topic| self.consumer_manager.has_subscription(group, topic),
            min_offset_in_queue,
        );
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Java: ClientManageProcessor#processRequest（HEART_BEAT / UNREGISTER_CLIENT /
/// CHECK_CLIENT_CONFIG）
pub fn client_manage_processor(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
    match RequestCode::from_i32(request.code) {
        Some(RequestCode::HeartBeat) => heart_beat(ctx, request),
        Some(RequestCode::UnregisterClient) => unregister_client(ctx, request),
        Some(RequestCode::CheckClientConfig) => check_client_config(ctx, request),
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
/// - 逐 consumer：`findSubscriptionGroupConfig`（重试 topic 建档，经 ctx 的
///   `subscriptionGroupManager`/`topicConfigManager`）→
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
    // Java: producerDataSet 逐个 registerProducer（ext 回落路径无协议头
    // language/version 可取 —— ClientChannelInfo 未知三元，None/0）
    if let Some(groups) = request.get_ext_field("producerGroup") {
        for group in groups.split(',').filter(|g| !g.is_empty()) {
            ctx.producer_manager
                .register_producer(group, client_id, None, 0);
        }
    }
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// body 路径心跳：重试 topic 建档 + 注册 + changed-notify（Java heartBeat 主干）。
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
    // Java: consumerDataSet 逐个 registerConsumer（85-119 行）：
    // findSubscriptionGroupConfig → 重试 topic 建档 → register 取 changed
    for consumer in &hb.consumer_data_set {
        let Some(group) = consumer.group_name.as_deref() else {
            continue;
        };
        // Java 86-101 行：配置缺失 → `isNotify=true` 默认（89 行）且无建档；
        // 命中 → 建档 `%RETRY%group` + 取门控值
        let mut is_notify_consumer_ids_changed_enable = true;
        if let Some(cfg) = ctx.subscription_group_manager.find_subscription_group_config(group) {
            is_notify_consumer_ids_changed_enable = cfg.notify_consumer_ids_changed_enable;
            // Java 92-100 行：`topicSysFlag = unitMode ? buildSysFlag(false, true) : 0`
            //（`TopicSysFlag.java` 不在参考快照内；`buildSysFlag(false, true)`
            // 即仅置 `UNIT_SUB` 位，此处 `TOPIC_SYS_FLAG_UNIT_SUB`，见其注）；
            // `perm = PERM_WRITE | PERM_READ`（100 行字面顺序）。
            let topic_sys_flag = if consumer.unit_mode {
                TOPIC_SYS_FLAG_UNIT_SUB
            } else {
                0
            };
            ctx.topic_config_manager
                .create_topic_in_send_message_back_method(
                    &mix_all::get_retry_topic(group),
                    cfg.retry_queue_nums,
                    perm_name::PERM_WRITE | perm_name::PERM_READ,
                    topic_sys_flag,
                );
        }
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
            Some(request.language),
            request.version as i32,
            consumer.consume_type,
            consumer.message_model,
            consumer.consume_from_where,
            &subscriptions,
        );
        // Java 114-118 行：changed 才 `handle(CHANGE)`（且受门控）；
        // `handle(REGISTER)`（120 行）是 rebalance 监听语义，本移植无对应出口
        if changed && is_notify_consumer_ids_changed_enable {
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
        // Java 心跳构造单个 ClientChannelInfo（ClientManageProcessor.java:78-82，
        // language/version 取自协议头）供 consumer/producer 两侧注册
        ctx.producer_manager.register_producer(
            producer_group,
            addr,
            Some(request.language),
            request.version as i32,
        );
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

/// Java: ClientManageProcessor#unregisterClient（130-166 行）——
/// producer 组直摘；consumer 组摘除前 `findSubscriptionGroupConfig` 取
/// `isNotifyConsumerIdsChangedEnable`（153-158 行），摘除后门控内下发 CHANGE
///（125-141 行 `unregisterConsumer`：空组删除 + `handle(CHANGE)`）。
/// 本移植：`notify_group_changed` 对已删空组静默跳过（无成员可下发），
/// 与 Java 空 channel 列表扇出等价。
fn unregister_client(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
    let client_id = request.get_ext_field("clientId").unwrap_or("");
    if let Some(group) = request.get_ext_field("producerGroup") {
        if !group.is_empty() {
            ctx.producer_manager.unregister_producer(group, client_id);
        }
    }
    if let Some(group) = request.get_ext_field("consumerGroup") {
        if !group.is_empty() {
            let is_notify = ctx
                .subscription_group_manager
                .find_subscription_group_config(group)
                .map(|cfg| cfg.notify_consumer_ids_changed_enable)
                .unwrap_or(true);
            ctx.consumer_manager.unregister_consumer(group, client_id);
            if is_notify {
                notify_group_changed(ctx, group);
            }
        }
    }
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// Java: `ClientManageProcessor#checkClientConfig`
///（`ClientManageProcessor.java:168-210`，4.9.2 tag；分发 :62 行 case，
/// BrokerController.java:595/599 行 remoting + fast 双服务器注册）。
///
/// 判定主干复用 [`crate::common::filter::check_client_config`]（TAG 快答 →
/// `enablePropertyFilter` 门 → `FilterFactory.compile`；顺序与 Java 一致），
/// wire 链额外承载 body 解码两 NPE 面：
/// - body 缺失（`byte[] null`）：Java `RemotingSerializable.decode` 首行
///   `new String(null)` NPE → **外层** netty catch →
///   SYSTEM_ERROR + `exceptionSimpleDesc`（"java.lang.NullPointerException"，
///   `NettyRemotingAbstract.java:232-238`）；41/42+329 四兄弟同惯例；
/// - 坏 JSON：Java fastjson 抛 `JSONException` → 同一外层 catch →
///   SYSTEM_ERROR + 异常串；此处 remark = 解码错误原文（确定性投影）。
///
/// 判定面 remark 承重差异（`MQFilterException` 构造器 `super(cause)`，
/// `MQFilterException.java:28-32`）：`setRemark(e.getMessage())` 实发
/// **cause.toString()** = `"org.apache.rocketmq.filter.parser.{类名}: {详情}"`；
/// 未知类型 / SQL92+null subString 两种 NPE message 为 null → remark null
///（未知类型）/ `"java.lang.NullPointerException"`（SQL92+null）。已全部
/// 收敛在 filter 侧枚举 `ParseFailed { message: Option<String> }`。
///
/// 偏差注记：`ENABLE_PROPERTY_FILTER` 现随静态翻正为 Java 默认
/// `false`（`BrokerConfig.java:149`，此前 Rust 误标 true）。
fn check_client_config(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
    let _ = ctx; // Java handler 只用 brokerConfig（开关为进程级静态）+ request。
    // Java :169 行 createResponseCommand(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    // Java :171-172 行 CheckClientRequestBody.decode（body None → 外层 NPE 面）。
    let Some(body) = request.body.as_deref() else {
        resp.code = ResponseCode::SystemError as i32;
        resp.remark = Some("java.lang.NullPointerException".to_string());
        return resp;
    };
    let request_body = match CheckClientRequestBody::decode(body) {
        Ok(v) => v,
        Err(e) => {
            // Java: fastjson 抛错 → 外层 catch → SYSTEM_ERROR + 异常串
            //（确定性投影：解码错误原文）。
            resp.code = ResponseCode::SystemError as i32;
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :174 行 `requestBody != null && getSubscriptionData() != null` ——
    // 空串（fastjson → null）或缺 subscriptionData 键直接落到尾部 SUCCESS。
    let Some(sub) = request_body.and_then(|b| b.subscription_data) else {
        return resp;
    };
    // Java :178-203 行判定主干（TAG → 门 → 编译；classFilterMode 不在 wire 链）。
    let result = crate::common::filter::check_client_config(
        sub.expression_type.as_deref(),
        sub.sub_string.as_deref(),
        crate::broker::processor::enable_property_filter(),
    );
    resp.code = result.code();
    resp.remark = result.remark();
    resp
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

/// Java: ConsumerManageProcessor#getConsumerListByGroup（ConsumerManageProcessor.java:71-103，
/// 本体 85-88 行）——有在线成员时 `new GetConsumerListByGroupResponseBody()`
/// + `setConsumerIdList(clientIds)` + `response.setBody(body.encode())`。
///
/// 线字节 = `RemotingSerializable#encode`（RemotingSerializable.java:45-52：
/// `JSON.toJSONString(this, false)` + UTF-8，fastjson 紧凑串），即
/// `{"consumerIdList":["id1","id2",...]}`；键名固定 `consumerIdList`，
/// 数组顺序沿 `getAllClientId()` 的表迭代序（Java HashMap 序，未排序，
/// 此处沿 `get_all_client_id()` 同样不排序）。
/// 无成员/无组 → SYSTEM_ERROR + "no consumer for this group, {group}"。
fn get_consumer_list_by_group(ctx: &ClientManageContext, request: &RemotingCommand) -> RemotingCommand {
    let group = request.get_ext_field("consumerGroup").unwrap_or("");
    match ctx.consumer_manager.get_consumer_group_info(group) {
        Some(info) if !info.client_ids.is_empty() => {
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.body = Some(encode_get_consumer_list_by_group(&info.client_ids));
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

/// Java: `GetConsumerListByGroupResponseBody#encode`（ConsumerManageProcessor.java:85-88
/// 调用的 `body.encode()`；类本体为 `RemotingSerializable` 子类，单字段
/// `consumerIdList: List<String>`，`encode()` = `JSON.toJSONString(this, false)`
/// UTF-8 紧凑串，即 `{"consumerIdList":[...]}`）。
///
/// 转义与 `crate::remoting::protocol::json_header_encode` 同源（fastjson 实证：
/// `"`→`\"`、`\\`→`\\`、`0x08/09/0A/0C/0D`→`\b \t \n \f \r` 短形式，
/// 其余 `<0x20` 与 `0x7F`→`\u00xx` 小写，`/` 与非 ASCII 原字节输出）；
/// 空数组不会走到此处（空组走 SYSTEM_ERROR 分支，见上）。
fn encode_get_consumer_list_by_group(client_ids: &[String]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(24 + client_ids.len() * 32);
    buf.extend_from_slice(b"{\"consumerIdList\":[");
    for (i, id) in client_ids.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        buf.push(b'"');
        escape_consumer_id_into(&mut buf, id);
        buf.push(b'"');
    }
    buf.extend_from_slice(b"]}");
    buf
}

/// 上函数的 fastjson 字符串转义（语义见上；与 protocol.rs 的 `json_escape_into` 一致）。
fn escape_consumer_id_into(buf: &mut Vec<u8>, s: &str) {
    for c in s.chars() {
        match c {
            '"' => buf.extend_from_slice(b"\\\""),
            '\\' => buf.extend_from_slice(b"\\\\"),
            '\u{08}' => buf.extend_from_slice(b"\\b"),
            '\u{09}' => buf.extend_from_slice(b"\\t"),
            '\u{0A}' => buf.extend_from_slice(b"\\n"),
            '\u{0C}' => buf.extend_from_slice(b"\\f"),
            '\u{0D}' => buf.extend_from_slice(b"\\r"),
            c if (c as u32) < 0x20 || (c as u32) == 0x7F => {
                buf.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes())
            }
            _ => {
                let mut tmp = [0u8; 4];
                buf.extend_from_slice(c.encode_utf8(&mut tmp).as_bytes());
            }
        }
    }
}

/// Java: ConsumerManageProcessor#updateConsumerOffset —— commitOffset 后 SUCCESS。
/// `clientHost` 取 ext `clientHost`（Java `commitOffset` 首参；缺失记 ""）。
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
    let client_host = request.get_ext_field("clientHost").unwrap_or("");
    ctx.consumer_offset_manager.commit_offset(
        client_host,
        group,
        topic,
        queue_id,
        commit_offset,
    );
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// Java: ConsumerManageProcessor#queryConsumerOffset（ConsumerManageProcessor.java:119-154，
/// 首启条件 138-146 行：`minOffset <= 0 && !checkInDiskByConsumeOffset(topic, queueId, 0)`
/// → SUCCESS + offset=0；否则 QUERY_NOT_FOUND + remark）。
///
/// - 有记录（>=0）→ SUCCESS + offset（129-136 行）；
/// - 无记录且 `minOffset <= 0 && !checkInDisk(..., 0)` → SUCCESS + offset=0（首启，从 0 消费）；
/// - 否则 → QUERY_NOT_FOUND + remark（148-149 行）。
///
/// `min_offset_in_queue` 即 `DefaultMessageStore#getMinOffsetInQueue`；
/// `checkInDiskByConsumeOffset`（`DefaultMessageStore.java:1134-1157`：按 consumeOffset
/// 取索引项得 commitLog 物理偏移，再与 `commitLog.getMaxOffset()` 比对判内存/磁盘）
/// 经 ctx 的 `check_in_disk` 钩子注入（store 层装配）。
///
/// OUR DEVIATION（std-only 无页缓存/磁盘区分 + 本层无 MessageStore）：
/// 钩子未装配时回落 `min > 0` 即落盘（位点 0 已过期删除、consumequeue 无删则恒 0
/// 视为首启可读）。显式保留 Java 合取形状 `min <= 0 && !check_in_disk`。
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
    // Java: `minOffset <= 0 && !checkInDiskByConsumeOffset(topic, queueId, 0)`（138-143 行）
    let min_offset = min_offset_in_queue(topic, queue_id);
    let check_in_disk_by_consume_offset = ctx
        .check_in_disk
        .lock()
        .unwrap()
        .clone()
        .map(|hook| hook(topic, queue_id))
        .unwrap_or(min_offset > 0);
    if min_offset <= 0 && !check_in_disk_by_consume_offset {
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
    use crate::broker::processor;

    fn ctx() -> ClientManageContext {
        ClientManageContext::new()
    }

    /// 单测专用：解码 `GetConsumerListByGroupResponseBody` 线字节
    /// `{"consumerIdList":[...]}`（Java: `RemotingSerializable#decode` 的 fastjson 形态；
    /// 此处最小解析：容忍紧凑串内外空白，字符串按 JSON 转义还原）。
    fn decode_consumer_list_body(body: &[u8]) -> Vec<String> {
        let text = std::str::from_utf8(body).expect("消费者列表 body 非 UTF-8");
        let chars: Vec<char> = text.chars().collect();
        let mut pos = 0usize;
        let ws = |pos: &mut usize| {
            while *pos < chars.len() && chars[*pos].is_whitespace() {
                *pos += 1;
            }
        };
        let expect = |pos: &mut usize, c: char| {
            ws(pos);
            assert_eq!(chars.get(*pos), Some(&c), "消费者列表 JSON 形态非法: {}", text);
            *pos += 1;
        };
        let parse_string = |pos: &mut usize| -> String {
            ws(pos);
            assert_eq!(chars.get(*pos), Some(&'"'), "期望字符串: {}", text);
            *pos += 1;
            let mut out = String::new();
            loop {
                let c = *chars.get(*pos).expect("字符串未闭合");
                *pos += 1;
                match c {
                    '"' => return out,
                    '\\' => {
                        let e = *chars.get(*pos).expect("转义截断");
                        *pos += 1;
                        match e {
                            '"' => out.push('"'),
                            '\\' => out.push('\\'),
                            '/' => out.push('/'),
                            'b' => out.push('\u{08}'),
                            'f' => out.push('\u{0C}'),
                            'n' => out.push('\n'),
                            'r' => out.push('\r'),
                            't' => out.push('\t'),
                            'u' => {
                                let hex: String = chars[*pos..(*pos + 4).min(chars.len())]
                                    .iter()
                                    .collect();
                                assert_eq!(hex.len(), 4, "\\u 转义截断: {}", text);
                                let code = u32::from_str_radix(&hex, 16).expect("\\u 非法");
                                *pos += 4;
                                out.push(char::from_u32(code).expect("\\u 非法码点"));
                            }
                            other => panic!("未知转义 \\{}: {}", other, text),
                        }
                    }
                    other => out.push(other),
                }
            }
        };
        expect(&mut pos, '{');
        let key = parse_string(&mut pos);
        assert_eq!(key, "consumerIdList", "键名须为 consumerIdList: {}", text);
        expect(&mut pos, ':');
        expect(&mut pos, '[');
        let mut ids = Vec::new();
        ws(&mut pos);
        if chars.get(pos) == Some(&']') {
            pos += 1;
        } else {
            loop {
                ids.push(parse_string(&mut pos));
                ws(&mut pos);
                match chars.get(pos) {
                    Some(',') => {
                        pos += 1;
                    }
                    Some(']') => {
                        pos += 1;
                        break;
                    }
                    other => panic!("数组分隔非法 {:?}: {}", other, text),
                }
            }
        }
        expect(&mut pos, '}');
        ws(&mut pos);
        assert_eq!(pos, chars.len(), "尾部多余字节: {}", text);
        ids
    }

    /// 单测专用：断言消费者列表 body 的集合语义（Java HashMap 迭代序不定，此处排序后比较）。
    fn assert_consumer_list_eq(body: &[u8], mut expected: Vec<&str>) {
        let mut got = decode_consumer_list_body(body);
        got.sort();
        expected.sort();
        assert_eq!(got, expected, "消费者列表不符: {}", String::from_utf8_lossy(body));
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
        let body = resp.body.unwrap();
        // Java: GetConsumerListByGroupResponseBody.encode() 紧凑串（ConsumerManageProcessor.java:85-87）
        assert_eq!(
            String::from_utf8(body.clone()).unwrap(),
            "{\"consumerIdList\":[\"192.168.1.1@1000@abc\"]}"
        );
        assert_consumer_list_eq(&body, vec!["192.168.1.1@1000@abc"]);

        // 第二个消费者加入后列表含两个成员（HashMap 序不定，按集合断言）
        let mut hb2 = RemotingCommand::create_request(RequestCode::HeartBeat);
        hb2.set_ext_field("clientId", "192.168.1.2@1000@def");
        hb2.set_ext_field("consumerGroup", "group-a");
        client_manage_processor(&c, &hb2);
        let resp2 = consumer_manage_processor(&c, &q, |_, _| 0);
        let body2 = resp2.body.unwrap();
        assert_consumer_list_eq(
            &body2,
            vec!["192.168.1.1@1000@abc", "192.168.1.2@1000@def"],
        );

        // 摘除后单成员
        let mut un = RemotingCommand::create_request(RequestCode::UnregisterClient);
        un.set_ext_field("clientId", "192.168.1.1@1000@abc");
        un.set_ext_field("consumerGroup", "group-a");
        assert_eq!(
            client_manage_processor(&c, &un).code,
            ResponseCode::Success as i32
        );
        let resp3 = consumer_manage_processor(&c, &q, |_, _| 0);
        let body3 = resp3.body.unwrap();
        assert_eq!(
            String::from_utf8(body3.clone()).unwrap(),
            "{\"consumerIdList\":[\"192.168.1.2@1000@def\"]}"
        );
        assert_consumer_list_eq(&body3, vec!["192.168.1.2@1000@def"]);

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

        // Java 138-146 行：无记录 + minOffset>0（位点 0 已过期，等价落盘）→ QUERY_NOT_FOUND
        let mut q2 = RemotingCommand::create_request(RequestCode::QueryConsumerOffset);
        q2.set_ext_field("consumerGroup", "group-a");
        q2.set_ext_field("topic", "TopicTest");
        q2.set_ext_field("queueId", "1");
        let resp2 = consumer_manage_processor(&c, &q2, |_, _| 500);
        assert_eq!(resp2.code, ResponseCode::QueryNotFound as i32);
        assert!(resp2.remark.unwrap().contains("V3_0_6_SNAPSHOT"));

        // Java 141-146 行：无记录 + minOffset<=0 且位点 0 不在磁盘 → 首启 SUCCESS offset=0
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

        // consumer 落组（Java: GetConsumerListByGroupResponseBody JSON，85-88 行）
        let mut q = RemotingCommand::create_request(RequestCode::GetConsumerListByGroup);
        q.set_ext_field("consumerGroup", "group-a");
        let resp = consumer_manage_processor(&c, &q, |_, _| 0);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let list_body = resp.body.unwrap();
        assert_eq!(
            String::from_utf8(list_body.clone()).unwrap(),
            "{\"consumerIdList\":[\"cid-a\"]}"
        );
        assert_consumer_list_eq(&list_body, vec!["cid-a"]);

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
        let list_body = resp.body.unwrap();
        assert_eq!(
            String::from_utf8(list_body.clone()).unwrap(),
            "{\"consumerIdList\":[\"192.168.1.9@1000@x\"]}"
        );
        assert_consumer_list_eq(&list_body, vec!["192.168.1.9@1000@x"]);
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
        let body2 = resp2.body.unwrap();
        assert_consumer_list_eq(
            &body2,
            vec!["192.168.1.9@1000@x", "192.168.1.10@1000@y"],
        );
    }

    // -- TopicConfigManager（本任务新增） -------------------------------------

    fn unique_temp_root(tag: &str) -> PathBuf {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let n = SEQ.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("rmq_client_mgr_ut_{}_{}_{}", std::process::id(), tag, n))
    }

    fn seeded_topic_mgr() -> TopicConfigManager {
        let m = TopicConfigManager::new();
        m.seed_system_topics(true, 8, "TestCluster", true, "broker-a", true, false, "");
        m
    }

    /// Java 有参构造种子（60-149 行）：TBW102/基准/cluster/broker/位点/定时/
    /// 回复 topic 齐备；trace 关闭时无 trace topic
    #[test]
    fn topic_seeds_match_java_constructor() {
        let m = seeded_topic_mgr();
        let auto = m.select_topic_config("TBW102").expect("TBW102 种子");
        assert_eq!((auto.read_queue_nums, auto.write_queue_nums), (8, 8));
        assert_eq!(
            auto.perm,
            perm_name::PERM_INHERIT | perm_name::PERM_READ | perm_name::PERM_WRITE
        );
        assert_eq!(
            m.select_topic_config("BenchmarkTest").unwrap().read_queue_nums,
            1024
        );
        assert_eq!(
            m.select_topic_config("TestCluster").unwrap().perm,
            perm_name::PERM_INHERIT | perm_name::PERM_READ | perm_name::PERM_WRITE
        );
        assert_eq!(
            m.select_topic_config("SCHEDULE_TOPIC_XXXX").unwrap().write_queue_nums,
            18
        );
        assert!(m.select_topic_config("TestCluster_REPLY_TOPIC").is_some());
        assert!(m.select_topic_config("").is_none(), "trace 关闭时无 trace topic");
    }

    /// Java `createTopicInSendMessageMethod`（157-226 行）：派生数/权/继承；
    /// 已存在直返不 bump；hook（registerBrokerAll 对等）触发一次
    #[test]
    fn topic_create_method_derives_from_default() {
        let m = seeded_topic_mgr();
        let hook_hits = Arc::new(AtomicUsize::new(0));
        let h = hook_hits.clone();
        m.set_register_hook(Arc::new(move || {
            h.fetch_add(1, Ordering::SeqCst);
        }));
        let before = m.data_version().counter();
        let cfg = m
            .create_topic_in_send_message_method("TopicTest", "TBW102", "10.0.0.1", 4, 0, true)
            .expect("应派生建档");
        assert_eq!((cfg.read_queue_nums, cfg.write_queue_nums), (4, 4));
        assert_eq!(cfg.perm, perm_name::PERM_READ | perm_name::PERM_WRITE);
        assert_eq!(cfg.topic_sys_flag, 0);
        assert_eq!(cfg.filter_type, TOPIC_FILTER_TYPE_SINGLE_TAG);
        assert_eq!(m.data_version().counter(), before + 1);
        assert_eq!(hook_hits.load(Ordering::SeqCst), 1);
        // 已存在直返，不 bump、不二次 hook
        let again = m
            .create_topic_in_send_message_method("TopicTest", "TBW102", "10.0.0.1", 4, 0, true)
            .unwrap();
        assert_eq!(again.read_queue_nums, 4);
        assert_eq!(m.data_version().counter(), before + 1);
        assert_eq!(hook_hits.load(Ordering::SeqCst), 1);
    }

    /// Java 170-176 行：自动创建关时 TBW102 perm 重置为 READ|WRITE，
    /// INHERIT 检查失败 → 返回 None（Java null）
    #[test]
    fn topic_create_method_auto_create_disabled_resets_default_perm() {
        let m = seeded_topic_mgr();
        let got = m.create_topic_in_send_message_method("TopicX", "TBW102", "addr", 4, 0, false);
        assert!(got.is_none(), "默认 topic 无 INHERIT 权应建档失败");
        assert_eq!(
            m.select_topic_config("TBW102").unwrap().perm,
            perm_name::PERM_READ | perm_name::PERM_WRITE
        );
        assert!(m.select_topic_config("TopicX").is_none());
    }

    /// 默认 topic 不存在 → None（Java 181-185 行 warn + null）
    #[test]
    fn topic_create_method_missing_default_returns_none() {
        let m = seeded_topic_mgr();
        let before = m.data_version().counter();
        assert!(
            m.create_topic_in_send_message_method("T", "NO_SUCH", "addr", 4, 0, true)
                .is_none()
        );
        assert_eq!(m.data_version().counter(), before);
    }

    /// Java BackMethod（228-270 行）+ TranCheckMaxTime（272-310 行，sysFlag=0）
    #[test]
    fn topic_back_method_and_tran_check_max_time() {
        let m = TopicConfigManager::new();
        let cfg = m.create_topic_in_send_message_back_method(
            "T-back",
            4,
            perm_name::PERM_READ | perm_name::PERM_WRITE,
            0,
        );
        assert_eq!((cfg.read_queue_nums, cfg.write_queue_nums), (4, 4));
        // 已存在直返同值
        let again =
            m.create_topic_in_send_message_back_method("T-back", 9, perm_name::PERM_READ, 0);
        assert_eq!((again.read_queue_nums, again.perm), (4, 6));
        let tran = m.create_topic_of_tran_check_max_time(
            1,
            perm_name::PERM_READ | perm_name::PERM_WRITE,
        );
        assert_eq!(
            tran.topic_name,
            topic_validator::RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC
        );
        assert_eq!(tran.topic_sys_flag, 0);
        assert_eq!((tran.read_queue_nums, tran.write_queue_nums), (1, 1));
    }

    /// Java updateTopicUnitFlag（312-333）置/清 + updateTopicUnitSubFlag
    ///（335-353，仅置位；false 无操作）；不存在 topic 无操作无 bump
    #[test]
    fn topic_unit_flags_set_clear_semantics() {
        let m = TopicConfigManager::new();
        m.create_topic_in_send_message_back_method("T", 4, 6, 0);
        m.update_topic_unit_flag("T", true);
        assert_eq!(m.select_topic_config("T").unwrap().topic_sys_flag & 0x1, 0x1);
        m.update_topic_unit_flag("T", false);
        assert_eq!(m.select_topic_config("T").unwrap().topic_sys_flag & 0x1, 0);
        let c = m.data_version().counter();
        m.update_topic_unit_flag("NOPE", true);
        assert_eq!(m.data_version().counter(), c);
        m.update_topic_unit_sub_flag("T", true);
        assert_eq!(m.select_topic_config("T").unwrap().topic_sys_flag & 0x2, 0x2);
        let c2 = m.data_version().counter();
        m.update_topic_unit_sub_flag("T", false);
        assert_eq!(m.data_version().counter(), c2);
        assert_eq!(m.select_topic_config("T").unwrap().topic_sys_flag & 0x2, 0x2);
    }

    /// Java updateTopicConfig（355-366）/ updateOrderTopicConfig（368-399，
    /// 空集清全表）/ isOrderTopic / deleteTopicConfig（410-419，未命中不 bump）
    #[test]
    fn topic_update_order_delete_bump_version() {
        let m = TopicConfigManager::new();
        let mut cfg = TopicConfig::new("T1");
        cfg.read_queue_nums = 4;
        cfg.write_queue_nums = 4;
        m.update_topic_config(cfg);
        assert!(m.data_version().counter() > 0);
        let mut set = HashSet::new();
        set.insert("T1".to_string());
        m.update_order_topic_config(&set);
        assert!(m.is_order_topic("T1"));
        assert!(!m.is_order_topic("NOPE"));
        m.update_order_topic_config(&HashSet::<String>::new());
        assert!(!m.is_order_topic("T1"));
        m.delete_topic_config("T1");
        assert!(m.select_topic_config("T1").is_none());
        let c2 = m.data_version().counter();
        m.delete_topic_config("T1");
        assert_eq!(m.data_version().counter(), c2);
    }

    /// encode/decode 往返（含 dataVersion）；非法串 false；空白串 true 无操作
    #[test]
    fn topic_encode_decode_roundtrip() {
        let m = seeded_topic_mgr();
        m.create_topic_in_send_message_back_method("T-rt", 4, 6, 0);
        let s = m.encode();
        assert!(s.contains("\"topicConfigTable\""));
        assert!(s.contains("\"dataVersion\""));
        assert!(s.contains("\"T-rt\""));
        let m2 = TopicConfigManager::new();
        assert!(m2.decode(&s));
        assert_eq!(
            m2.topic_config_table_snapshot(),
            m.topic_config_table_snapshot()
        );
        assert_eq!(m2.data_version().counter(), m.data_version().counter());
        assert!(!m2.decode("{oops"));
        assert!(m2.decode("   "));
        // decode 合并语义（putAll）：既有条目保留
        let m3 = TopicConfigManager::new();
        m3.create_topic_in_send_message_back_method("T-keep", 2, 6, 0);
        assert!(m3.decode(&s));
        assert!(m3.select_topic_config("T-keep").is_some());
        assert!(m3.select_topic_config("T-rt").is_some());
    }

    /// persist 落盘 + load 回读；主坏走 .bak；双坏 false；未装配 root 护栏
    #[test]
    fn topic_persist_load_and_bak_fallback() {
        let bare = TopicConfigManager::new();
        assert!(!bare.persist());
        assert!(bare.load());
        let root = unique_temp_root("topic");
        let m = TopicConfigManager::new();
        m.set_store_root_dir(root.clone());
        let mut cfg = TopicConfig::new("T-p");
        cfg.read_queue_nums = 4;
        cfg.write_queue_nums = 4;
        m.update_topic_config(cfg);
        assert!(root.join("config").join("topicConfig.json").exists());
        let m2 = TopicConfigManager::new();
        m2.set_store_root_dir(root.clone());
        assert!(m2.load());
        assert!(m2.select_topic_config("T-p").is_some());
        std::fs::write(root.join("config").join("topicConfig.json"), b"{corrupt").unwrap();
        std::fs::write(root.join("config").join("topicConfig.json.bak"), m.encode()).unwrap();
        let m3 = TopicConfigManager::new();
        m3.set_store_root_dir(root.clone());
        assert!(m3.load(), "主坏应回退 .bak");
        assert!(m3.select_topic_config("T-p").is_some());
        std::fs::write(root.join("config").join("topicConfig.json.bak"), b"{bad").unwrap();
        let m4 = TopicConfigManager::new();
        m4.set_store_root_dir(root.clone());
        assert!(!m4.load(), "双坏应 false");
        let _ = std::fs::remove_dir_all(&root);
    }

    // -- SubscriptionGroupManager（本任务新增） -------------------------------

    /// Java init（51-97 行）：7 系统组；4 组 broadcast=true
    #[test]
    fn sub_init_seeds_and_broadcast_flags() {
        let m = SubscriptionGroupManager::new();
        let t = m.subscription_group_table_snapshot();
        assert_eq!(t.len(), 7);
        assert!(!t[TOOLS_CONSUMER_GROUP].consume_broadcast_enable);
        assert!(!t[FILTERSRV_CONSUMER_GROUP].consume_broadcast_enable);
        assert!(!t[SELF_TEST_CONSUMER_GROUP].consume_broadcast_enable);
        assert!(t[ONS_HTTP_PROXY_GROUP].consume_broadcast_enable);
        assert!(t[CID_ONSAPI_PULL_GROUP].consume_broadcast_enable);
        assert!(t[CID_ONSAPI_PERMISSION_GROUP].consume_broadcast_enable);
        assert!(t[CID_ONSAPI_OWNER_GROUP].consume_broadcast_enable);
    }

    /// Java find（120-136 行）：自动创建 + bump；开关关时普通组 None、
    /// 系统组（CID_RMQ_SYS_ 前缀）仍创建
    #[test]
    fn sub_find_autocreate_and_sys_group() {
        let m = SubscriptionGroupManager::new();
        let c0 = m.data_version().counter();
        let g = m.find_subscription_group_config("g-new").unwrap();
        assert_eq!(g.group_name, "g-new");
        assert!(g.consume_enable);
        assert!(g.notify_consumer_ids_changed_enable);
        assert!(m.data_version().counter() > c0);
        m.set_auto_create_subscription_group(false);
        assert!(m.find_subscription_group_config("g-no").is_none());
        assert!(m.find_subscription_group_config("CID_RMQ_SYS_FOO").is_some());
    }

    /// Java disableConsume（112-118，未命中无 bump）/ update / delete
    ///（181-190，未命中不 bump）
    #[test]
    fn sub_disable_delete_version_semantics() {
        let m = SubscriptionGroupManager::new();
        m.find_subscription_group_config("g-d");
        m.disable_consume("g-d");
        assert!(!m.find_subscription_group_config("g-d").unwrap().consume_enable);
        let c = m.data_version().counter();
        m.disable_consume("NOPE");
        assert_eq!(m.data_version().counter(), c);
        let mut cfg = SubscriptionGroupConfig::new("g-u");
        cfg.retry_queue_nums = 8;
        m.update_subscription_group_config(cfg);
        assert_eq!(
            m.find_subscription_group_config("g-u").unwrap().retry_queue_nums,
            8
        );
        m.delete_subscription_group_config("g-d");
        assert!(!m.subscription_group_table_snapshot().contains_key("g-d"));
        let c2 = m.data_version().counter();
        m.delete_subscription_group_config("g-d");
        assert_eq!(m.data_version().counter(), c2);
    }

    /// encode/decode 往返（含 dataVersion）；persist/load 回读
    #[test]
    fn sub_encode_decode_roundtrip_and_persist_load() {
        let m = SubscriptionGroupManager::new();
        let mut cfg = SubscriptionGroupConfig::new("g-rt");
        cfg.retry_queue_nums = 8;
        cfg.notify_consumer_ids_changed_enable = false;
        m.update_subscription_group_config(cfg);
        let s = m.encode();
        assert!(s.contains("\"subscriptionGroupTable\""));
        assert!(s.contains("\"g-rt\""));
        let m2 = SubscriptionGroupManager::new();
        assert!(m2.decode(&s));
        let got = m2.find_subscription_group_config("g-rt").unwrap();
        assert_eq!(got.retry_queue_nums, 8);
        assert!(!got.notify_consumer_ids_changed_enable);
        assert_eq!(m2.data_version().counter(), m.data_version().counter());
        assert!(!m2.decode("{oops"));
        let root = unique_temp_root("sub");
        m.set_store_root_dir(root.clone());
        assert!(m.persist());
        assert!(root.join("config").join("subscriptionGroup.json").exists());
        let m3 = SubscriptionGroupManager::new();
        m3.set_store_root_dir(root.clone());
        assert!(m3.load());
        assert!(m3.find_subscription_group_config("g-rt").is_some());
        let _ = std::fs::remove_dir_all(&root);
    }

    // -- ConsumerOffsetManager（本任务新增） ----------------------------------

    /// Java 键形 `"topic@group"`（121-124）；无记录 -1（142-153）；
    /// 回退提交记 warn 但仍落值；clientHost 仅日志用
    #[test]
    fn offset_key_shape_and_query_missing() {
        let m = ConsumerOffsetManager::new();
        assert_eq!(m.query_offset("g", "T", 0), -1);
        m.commit_offset("h", "g", "T", 0, 100);
        assert_eq!(m.query_offset("g", "T", 0), 100);
        m.commit_offset("h", "g", "T", 0, 50);
        assert_eq!(m.query_offset("g", "T", 0), 50);
        assert_eq!(
            m.encode(),
            "{\"offsetTable\":{\"T@g\":{\"0\":50}}}"
        );
    }

    /// Java whichTopicByConsumer（85-101）/ whichGroupByTopic（103-119）；
    /// cloneOffset（228-233，源缺失无操作）/ removeOffset（235-249，
    /// `contains` 预筛 + 精确删，`g10` 不被 `g1` 误删）
    #[test]
    fn offset_which_clone_remove() {
        let m = ConsumerOffsetManager::new();
        m.commit_offset("h", "g1", "T1", 0, 10);
        m.commit_offset("h", "g1", "T2", 1, 11);
        m.commit_offset("h", "g2", "T1", 0, 12);
        m.commit_offset("h", "g10", "T9", 0, 13);
        let mut topics: Vec<_> = m.which_topic_by_consumer("g1").into_iter().collect();
        topics.sort();
        assert_eq!(topics, vec!["T1".to_string(), "T2".to_string()]);
        let mut groups: Vec<_> = m.which_group_by_topic("T1").into_iter().collect();
        groups.sort();
        assert_eq!(groups, vec!["g1".to_string(), "g2".to_string()]);
        assert!(m.which_topic_by_consumer("NOPE").is_empty());
        // 整组 map 快照（Java 222-226 行 null → None）
        assert_eq!(m.query_offset_map("g1", "T1").unwrap().get(&0), Some(&10));
        assert!(m.query_offset_map("g1", "NOPE").is_none());
        // clone
        m.clone_offset("g1", "g3", "T1");
        assert_eq!(m.query_offset("g3", "T1", 0), 10);
        m.clone_offset("NOPE", "g4", "T1");
        assert!(m.query_offset_map("g4", "T1").is_none());
        // remove 精确删
        m.remove_offset("g1");
        assert_eq!(m.query_offset("g1", "T1", 0), -1);
        assert_eq!(m.query_offset("g10", "T9", 0), 13);
    }

    /// Java queryMinOffsetInAllGroup（186-220）：`>= minStore` 才纳入；
    /// filterGroups 逗号分隔排除
    #[test]
    fn offset_min_in_all_group_with_filter() {
        let m = ConsumerOffsetManager::new();
        m.commit_offset("h", "g1", "T", 0, 100);
        m.commit_offset("h", "g2", "T", 0, 200);
        let got = m.query_min_offset_in_all_group("T", "", |_, _| 150);
        assert_eq!(got.len(), 1);
        assert_eq!(got.get(&0), Some(&200));
        let filtered = m.query_min_offset_in_all_group("T", "g2", |_, _| 150);
        assert!(filtered.is_empty(), "g2 被过滤后 100 < 150 不纳入");
        let all_low = m.query_min_offset_in_all_group("T", "", |_, _| 50);
        assert_eq!(all_low.get(&0), Some(&100), "多组取最小");
    }

    /// Java scanUnsubscribedTopic（52-69）+ offsetBehindMuchThanData（71-83，
    /// 全条目 `persisted <= minStore` 才删）：有订阅保留、落后无订阅删除、
    /// 领先无订阅保留、含 `@` 的 topic key（3 段）跳过
    #[test]
    fn offset_scan_unsubscribed_topic() {
        let m = ConsumerOffsetManager::new();
        m.commit_offset("h", "g-sub", "T1", 0, 5);
        m.commit_offset("h", "g-nosub", "T2", 0, 5);
        m.commit_offset("h", "g-ahead", "T3", 0, 50);
        m.commit_offset("h", "g", "a@b", 0, 1);
        m.scan_unsubscribed_topic(|g, t| g == "g-sub" && t == "T1", |_, _| 10);
        assert_eq!(m.query_offset("g-sub", "T1", 0), 5);
        assert_eq!(m.query_offset("g-nosub", "T2", 0), -1);
        assert_eq!(m.query_offset("g-ahead", "T3", 0), 50);
        assert_eq!(m.query_offset("g", "a@b", 0), 1);
    }

    /// decode 整体替换（Java 169 行赋值，非 putAll）；空白 true；非法 false；
    /// persist/load 回读；主坏走 .bak
    #[test]
    fn offset_decode_replace_and_persist_load() {
        let m = ConsumerOffsetManager::new();
        m.commit_offset("h", "gA", "TA", 0, 1);
        assert!(m.decode("{\"offsetTable\":{\"TB@gB\":{\"1\":7}}}"));
        assert_eq!(m.query_offset("gA", "TA", 0), -1, "decode 应替换非合并");
        assert_eq!(m.query_offset("gB", "TB", 1), 7);
        assert!(m.decode("   "));
        assert!(!m.decode("{\"offsetTable\":{\"K\":{\"x\":1}}}"));
        assert!(!m.decode("{oops"));
        let root = unique_temp_root("offset");
        m.set_store_root_dir(root.clone());
        assert!(m.persist());
        assert!(root.join("config").join("consumerOffset.json").exists());
        let m2 = ConsumerOffsetManager::new();
        m2.set_store_root_dir(root.clone());
        assert!(m2.load());
        assert_eq!(m2.query_offset("gB", "TB", 1), 7);
        std::fs::write(root.join("config").join("consumerOffset.json"), b"xxx").unwrap();
        std::fs::write(
            root.join("config").join("consumerOffset.json.bak"),
            m.encode(),
        )
        .unwrap();
        let m3 = ConsumerOffsetManager::new();
        m3.set_store_root_dir(root.clone());
        assert!(m3.load());
        assert_eq!(m3.query_offset("gB", "TB", 1), 7);
        let _ = std::fs::remove_dir_all(&root);
    }

    // -- 心跳建档/门控 + 会话扇出（本任务新增） -------------------------------

    /// Java heartBeat 86-101 行：心跳为消费组自动建档 `%RETRY%group`
    ///（`retryQueueNums` 取订阅组配置，perm READ|WRITE，非 unitMode 时 sysFlag=0）
    #[test]
    fn heartbeat_body_creates_retry_topic() {
        let (c, _fake) = ctx_with_notify();
        let body = hb_body("cid-a", &[("group-a", &[("TopicTest", "*", 100)])], &[]);
        let req = hb_request("10.0.0.1:20111", body);
        assert_eq!(
            client_manage_processor(&c, &req).code,
            ResponseCode::Success as i32
        );
        let cfg = c
            .topic_config_manager
            .select_topic_config("%RETRY%group-a")
            .expect("重试 topic 应建档");
        assert_eq!((cfg.read_queue_nums, cfg.write_queue_nums), (1, 1));
        assert_eq!(cfg.perm, perm_name::PERM_READ | perm_name::PERM_WRITE);
        assert_eq!(cfg.topic_sys_flag, 0);
        let sub = c
            .subscription_group_manager
            .find_subscription_group_config("group-a")
            .unwrap();
        assert_eq!(sub.retry_queue_nums, 1);
    }

    /// Java heartBeat 92-94 行：`unitMode` → `buildSysFlag(false, true)` 即
    /// `UNIT_SUB` 位（`TopicSysFlag.java` 不在快照内，见 `TOPIC_SYS_FLAG_UNIT_SUB` 注）
    #[test]
    fn heartbeat_unit_mode_sets_unit_sub_flag() {
        let c = ctx();
        let body = "{\"clientID\":\"cid-u\",\"consumerDataSet\":[{\"groupName\":\"group-u\",\"unitMode\":true,\"subscriptionDataSet\":[{\"topic\":\"TopicTest\",\"subString\":\"*\",\"subVersion\":100}]}],\"producerDataSet\":[]}".as_bytes().to_vec();
        let req = hb_request("10.0.0.9:20111", body);
        assert_eq!(
            client_manage_processor(&c, &req).code,
            ResponseCode::Success as i32
        );
        let cfg = c
            .topic_config_manager
            .select_topic_config("%RETRY%group-u")
            .unwrap();
        assert_eq!(cfg.topic_sys_flag, TOPIC_SYS_FLAG_UNIT_SUB);
    }

    /// Java heartBeat 114-118 行门控：`notifyConsumerIdsChangedEnable=false`
    /// 时 changed 不下发；建档不受影响
    #[test]
    fn heartbeat_respects_notify_disabled() {
        let (c, fake) = ctx_with_notify();
        let mut cfg = SubscriptionGroupConfig::new("group-n");
        cfg.notify_consumer_ids_changed_enable = false;
        c.subscription_group_manager.update_subscription_group_config(cfg);
        let body = hb_body("cid-n", &[("group-n", &[("TopicTest", "*", 100)])], &[]);
        let req = hb_request("10.0.0.3:20111", body);
        assert_eq!(
            client_manage_processor(&c, &req).code,
            ResponseCode::Success as i32
        );
        assert!(fake.sent.lock().unwrap().is_empty());
        assert!(
            c.topic_config_manager
                .select_topic_config("%RETRY%group-n")
                .is_some()
        );
    }

    /// Java unregisterClient 153-159 + unregisterConsumer 138-140：
    /// 摘除后门控内下发 CHANGE（剩余成员收到）
    #[test]
    fn unregister_consumer_notifies_remaining_members() {
        let (c, fake) = ctx_with_notify();
        let mk = |cid: &str, addr: &str| {
            hb_request(addr, hb_body(cid, &[("group-u2", &[("TopicTest", "*", 100)])], &[]))
        };
        client_manage_processor(&c, &mk("cid-a", "10.0.0.1:20111"));
        client_manage_processor(&c, &mk("cid-b", "10.0.0.2:20111"));
        fake.sent.lock().unwrap().clear();
        let mut un = RemotingCommand::create_request(RequestCode::UnregisterClient);
        un.set_ext_field("clientId", "cid-a");
        un.set_ext_field("consumerGroup", "group-u2");
        assert_eq!(
            client_manage_processor(&c, &un).code,
            ResponseCode::Success as i32
        );
        let sent = fake.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(
            sent[0],
            ("group-u2".to_string(), "10.0.0.2:20111".to_string())
        );
    }

    /// `check_in_disk` 钩子覆盖 `min > 0` 回落（Java `checkInDiskByConsumeOffset` 注入点）
    #[test]
    fn check_in_disk_hook_overrides_min_fallback() {
        let c = ctx();
        let mut q = RemotingCommand::create_request(RequestCode::QueryConsumerOffset);
        q.set_ext_field("consumerGroup", "group-h");
        q.set_ext_field("topic", "TopicTest");
        q.set_ext_field("queueId", "0");
        c.set_check_in_disk_hook(Arc::new(|_, _| true));
        let resp = consumer_manage_processor(&c, &q, |_, _| 0);
        assert_eq!(resp.code, ResponseCode::QueryNotFound as i32);
        c.set_check_in_disk_hook(Arc::new(|_, _| false));
        let resp2 = consumer_manage_processor(&c, &q, |_, _| 0);
        assert_eq!(resp2.code, ResponseCode::Success as i32);
        assert_eq!(resp2.get_ext_field("offset"), Some("0"));
    }

    /// ctx `scan_unsubscribed_topic`：订阅存续判定接 `ConsumerManager`，
    /// 无订阅且落后删除、有订阅保留
    #[test]
    fn context_scan_unsubscribed_topic_wires_subscription_lookup() {
        let c = ctx();
        let body = hb_body("cid-a", &[("group-a", &[("TopicTest", "*", 100)])], &[]);
        client_manage_processor(&c, &hb_request("10.0.0.1:20111", body));
        c.consumer_offset_manager.commit_offset("h", "group-a", "TopicTest", 0, 0);
        c.consumer_offset_manager.commit_offset("h", "group-x", "Other", 0, 0);
        c.scan_unsubscribed_topic(|_, _| 0);
        assert_eq!(
            c.consumer_offset_manager.query_offset("group-a", "TopicTest", 0),
            0
        );
        assert_eq!(c.consumer_offset_manager.query_offset("group-x", "Other", 0), -1);
    }

    /// ctx 通道销毁扇出：consumer + producer 双表清理；受影响组排序去重；
    /// 空组成员无 notify（Java 空 channel 列表扇出等价）
    #[test]
    fn channel_close_event_cleans_consumer_and_producer() {
        let (c, fake) = ctx_with_notify();
        let body = hb_body("cid-a", &[("group-a", &[("TopicTest", "*", 100)])], &["PID_ONE"]);
        client_manage_processor(&c, &hb_request("10.0.0.1:20111", body));
        fake.sent.lock().unwrap().clear();
        let affected = c.do_channel_close_event("10.0.0.1:20111");
        assert_eq!(affected, vec!["PID_ONE".to_string(), "group-a".to_string()]);
        let mut q = RemotingCommand::create_request(RequestCode::GetConsumerListByGroup);
        q.set_ext_field("consumerGroup", "group-a");
        assert_eq!(
            consumer_manage_processor(&c, &q, |_, _| 0).code,
            ResponseCode::SystemError as i32
        );
        assert_eq!(c.producer_manager.get_available_channel("PID_ONE"), None);
        assert!(fake.sent.lock().unwrap().is_empty());
    }

    /// ctx 会话超时扇出：刚心跳无过期（120s 超时不可睡眠构造，此处仅覆盖扇出通路）
    #[test]
    fn context_scan_not_active_channel_reports_both_tables() {
        let c = ctx();
        let body = hb_body("cid-a", &[("group-a", &[("TopicTest", "*", 100)])], &["PID_ONE"]);
        client_manage_processor(&c, &hb_request("10.0.0.1:20111", body));
        assert!(c.scan_not_active_channel().is_empty());
    }

    // -- SlaveSynchronize 从机同步（本轮 Wave C5 新增） ---------------------------

    /// topic `sync_from_master`（SlaveSynchronize.java:55-77）：
    /// 首轮应用（clear + putAll + assignNewOne，经 `encode` 取主机载荷），
    /// 本地独有条目被 clear（66 行），次轮版本相等 → Unchanged（61-62 行），
    /// 非法/空白载荷 → Invalid。
    #[test]
    fn topic_sync_from_master_replaces_and_version_gates() {
        let master = seeded_topic_mgr();
        let mut extra = TopicConfig::new("T-master-only");
        extra.read_queue_nums = 3;
        extra.write_queue_nums = 3;
        master.update_topic_config(extra); // bump ×2：与从机版本拉开（确定性，
        let mut extra2 = TopicConfig::new("T-master-2"); // 同毫秒构造时 counter
        extra2.read_queue_nums = 2; // 仍不同 → 首轮必 Updated）
        extra2.write_queue_nums = 2;
        master.update_topic_config(extra2);
        let payload = master.encode();

        let slave = TopicConfigManager::new();
        let mut local = TopicConfig::new("T-local-only");
        local.read_queue_nums = 1;
        local.write_queue_nums = 1;
        slave.update_topic_config(local);
        assert_eq!(slave.sync_from_master(&payload), ConfigSyncOutcome::Updated);
        assert_eq!(
            slave.topic_config_table_snapshot(),
            master.topic_config_table_snapshot(),
            "clear + putAll 后与主机一致（含本地独有条目被清）"
        );
        assert_eq!(slave.data_version().counter(), master.data_version().counter());
        assert_eq!(slave.sync_from_master(&payload), ConfigSyncOutcome::Unchanged);
        assert_eq!(slave.sync_from_master("{oops"), ConfigSyncOutcome::Invalid);
        assert_eq!(slave.sync_from_master("   "), ConfigSyncOutcome::Invalid);
    }

    /// sub `sync_from_master`（119-143 行）：种子 7 系统组被主机态整体替换
    ///（clear，133 行）；版本对齐后次轮 Unchanged（127-128 行）。
    #[test]
    fn sub_sync_from_master_replaces_seeded_system_groups() {
        let master = SubscriptionGroupManager::new();
        master.find_subscription_group_config("g-master-only"); // bump ×2 + 新组
        master.find_subscription_group_config("g-master-2"); //（同毫秒 counter
                                                             // 仍不同 → 首轮必 Updated）
        let payload = master.encode();

        let slave = SubscriptionGroupManager::new();
        slave.update_subscription_group_config(SubscriptionGroupConfig::new("g-local-only"));
        assert_eq!(slave.sync_from_master(&payload), ConfigSyncOutcome::Updated);
        let snap = slave.subscription_group_table_snapshot();
        assert_eq!(snap, master.subscription_group_table_snapshot());
        assert!(snap.contains_key("g-master-only"), "主机组同步过来");
        assert!(!snap.contains_key("g-local-only"), "clear 语义清掉本地独有组");
        assert_eq!(slave.sync_from_master(&payload), ConfigSyncOutcome::Unchanged);
        assert_eq!(slave.sync_from_master("not-json"), ConfigSyncOutcome::Invalid);
    }

    /// offset `merge_from_master`（79-93 行 putAll 口径）：存量 key 保留、
    /// 主机值覆盖、新 key 加入；非法/空白载荷 → false（catch 分支）。
    #[test]
    fn offset_merge_from_master_putall_semantics() {
        let m = ConsumerOffsetManager::new();
        m.commit_offset("c", "g", "Local", 0, 11);
        m.commit_offset("c", "g", "Shared", 0, 1);
        assert!(m.merge_from_master("{\"offsetTable\":{\"Shared@g\":{\"0\":9},\"New@g\":{\"1\":5}}}"));
        assert_eq!(m.query_offset("g", "Local", 0), 11, "存量保留");
        assert_eq!(m.query_offset("g", "Shared", 0), 9, "主机覆盖");
        assert_eq!(m.query_offset("g", "New", 1), 5, "新 key 加入");
        assert!(!m.merge_from_master("{bad"));
        assert!(!m.merge_from_master("   "));
    }

    // -- CHECK_CLIENT_CONFIG(46)（ClientManageProcessor.java:168-210，Wave 46）----

    /// 组装 CheckClientRequestBody JSON body（fastjson 紧凑形态；
    /// Java `MQClientAPIImpl.checkClientInBroker` 组装后 `encode()`）。
    fn check_body(subscription_data_json: Option<&str>) -> Vec<u8> {
        let mut s = String::from("{\"clientId\":\"cid-46\",\"group\":\"group-46\"");
        if let Some(sub) = subscription_data_json {
            s.push_str(",\"subscriptionData\":");
            s.push_str(sub);
        }
        s.push('}');
        s.into_bytes()
    }

    /// SQL92 订阅 fastjson 片段（SubscriptionData 字母序）。
    fn sql92_sub_json(sub_string: &str) -> String {
        format!(
            "{{\"classFilterMode\":false,\"codeSet\":[],\"expressionType\":\"SQL92\",\"subString\":\"{}\",\"subVersion\":100,\"tagsSet\":[],\"topic\":\"Topic46\"}}",
            sub_string
        )
    }

    fn check_request(body: Vec<u8>) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::CheckClientConfig);
        req.body = Some(body);
        req
    }

    /// 开关夹具：入口复位为 Java 默认 false（processor 侧
    /// `reset_send_state_for_test` 属发送面全局态，此处直接拨静态 + Drop 恢复）。
    /// 持 processor 侧串行锁（`test_serial_guard_for_test`）防并行互扰。
    struct RestorePropertyFilter46 {
        old: bool,
        // 中文注释：字段名下划线前缀 = 仅存活期语义（guard 在 Drop 里先拨回旧值）。
        _guard: std::sync::MutexGuard<'static, ()>,
    }
    impl Drop for RestorePropertyFilter46 {
        fn drop(&mut self) {
            processor::set_enable_property_filter_for_test(self.old);
        }
    }
    fn with_property_filter(v: bool) -> RestorePropertyFilter46 {
        // 中文注释：拨的是 processor 进程级静态（与兄弟模块共用），必须持
        // 同一把串行锁（test_serial_guard_for_test）防并行互扰。
        let guard = processor::test_serial_guard_for_test();
        let old = processor::enable_property_filter();
        processor::set_enable_property_filter_for_test(v);
        // 与 Drop 夹具串接：先拨回旧值再放锁（restore 先于 unlock 的栈序）。
        RestorePropertyFilter46 { old, _guard: guard }
    }

    /// TAG 订阅 → SUCCESS + remark null（Java :179-180 行 `isTagType` 直通）。
    #[test]
    fn check_client_config_tag_success() {
        let _restore = with_property_filter(false);
        let c = ctx();
        let resp = client_manage_processor(
            &c,
            &check_request(check_body(Some(&sql92_sub_json("a = 1").replace(
                "\"expressionType\":\"SQL92\"",
                "\"expressionType\":\"TAG\"",
            )))),
        );
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.remark, None);
    }

    /// SQL92 + 开关关（Java 默认）→ SYSTEM_ERROR + 原文 remark
    ///（Java :182-185 行 `!isEnablePropertyFilter`）。
    #[test]
    fn check_client_config_sql92_gate_disabled() {
        let _restore = with_property_filter(false);
        let c = ctx();
        let resp = client_manage_processor(
            &c,
            &check_request(check_body(Some(&sql92_sub_json("a = 1")))),
        );
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The broker does not support consumer to filter message by SQL92")
        );
    }

    /// SQL92 + 开关开 + 合法表达式 → SUCCESS + remark null
    ///（Java :187-197 行 try compile fall-through）。
    #[test]
    fn check_client_config_sql92_enabled_good_expression() {
        let _restore = with_property_filter(true);
        let c = ctx();
        let resp = client_manage_processor(
            &c,
            &check_request(check_body(Some(&sql92_sub_json("a = 1")))),
        );
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.remark, None);
    }

    /// SQL92 + 开关开 + 非法表达式 → SUBSCRIPTION_PARSE_FAILED(23) +
    /// `setRemark(e.getMessage())`（Java :198-201 行 catch；MQFilterException
    /// `super(cause)` → message = cause.toString() → parser 异常类名前缀）。
    #[test]
    fn check_client_config_sql92_enabled_bad_expression() {
        let _restore = with_property_filter(true);
        let c = ctx();
        let resp = client_manage_processor(
            &c,
            &check_request(check_body(Some(&sql92_sub_json("a =")))),
        );
        assert_eq!(resp.code, ResponseCode::SubscriptionParseFailed as i32);
        let remark = resp.remark.expect("catch 分支必置 remark");
        assert!(
            remark.starts_with("org.apache.rocketmq.filter.parser."),
            "remark 须为 parser 异常 toString 形态: {remark}"
        );
        assert!(remark.contains("Encountered"));
    }

    /// 未知表达式类型 + 开关开 → `FilterFactory.get` 返回 null →
    /// `.compile()` NPE → catch → 23 + remark **null**（Java 8 NPE message null）。
    #[test]
    fn check_client_config_unknown_type_parse_failed_null_remark() {
        let _restore = with_property_filter(true);
        let c = ctx();
        let resp = client_manage_processor(
            &c,
            &check_request(check_body(Some(&sql92_sub_json("a = 1").replace(
                "\"expressionType\":\"SQL92\"",
                "\"expressionType\":\"FOO\"",
            )))),
        );
        assert_eq!(resp.code, ResponseCode::SubscriptionParseFailed as i32);
        assert_eq!(resp.remark, None, "NPE message 为 null → remark 不置");
    }

    /// body 缺失 → `new String(null)` NPE → 外层 catch → SYSTEM_ERROR +
    /// `exceptionSimpleDesc`（NettyRemotingAbstract.java:232-238）。
    #[test]
    fn check_client_config_body_none_system_error() {
        let _restore = with_property_filter(false);
        let c = ctx();
        let mut req = RemotingCommand::create_request(RequestCode::CheckClientConfig);
        req.body = None;
        let resp = client_manage_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("java.lang.NullPointerException"));
    }

    /// 空 body 串 → fastjson `parseObject("")` → null（实测）→
    /// handler `requestBody != null` 门旁路 → SUCCESS（Java :174 行）。
    #[test]
    fn check_client_config_empty_body_fastjson_null_face() {
        let _restore = with_property_filter(false);
        let c = ctx();
        let resp = client_manage_processor(&c, &check_request(b"".to_vec()));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.remark, None);
    }

    /// body 无 subscriptionData 键 → `getSubscriptionData()` null →
    /// 直接落尾部 SUCCESS（Java :174 行 `&&` 短路）。
    #[test]
    fn check_client_config_missing_subscription_data_falls_through() {
        let _restore = with_property_filter(false);
        let c = ctx();
        let resp = client_manage_processor(&c, &check_request(check_body(None)));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.remark, None);
    }

    /// 坏 JSON body → fastjson 抛 `JSONException` → 外层 catch →
    /// SYSTEM_ERROR + 异常串（确定性投影：解码错误原文）。
    #[test]
    fn check_client_config_garbage_body_system_error() {
        let _restore = with_property_filter(false);
        let c = ctx();
        let resp = client_manage_processor(&c, &check_request(b"{oops".to_vec()));
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert!(resp.remark.is_some(), "外层 catch 必置 remark");
    }

    /// dispatch 接线：`client_manage_processor` 对 code 46 分派到
    /// `check_client_config`（Java :62 行 + BrokerController :595/:599 注册）。
    #[test]
    fn check_client_config_dispatch_wired() {
        let _restore = with_property_filter(false);
        let c = ctx();
        // body None 面（SYSTEM_ERROR + NPE remark）只能出自 check_client_config，
        // 其余 dispatch 未知码路径 remark 为 "request type … not supported"。
        let mut req = RemotingCommand::create_request(RequestCode::CheckClientConfig);
        req.body = None;
        let resp = client_manage_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("java.lang.NullPointerException"),
            "code 46 须分派到 check_client_config 而非 not-supported 兜底"
        );
    }
}
