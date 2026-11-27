//! MQClientAPIImpl —— 1:1 对齐
//! `org.apache.rocketmq.client.impl.MQClientAPIImpl`
//!
//! 客户端与 NameServer/Broker 的全部网络交互（Java 版唯一出口）：
//! - `getTopicRouteInfoFromNameServer`：GET_ROUTEINFO_BY_TOPIC → TopicRouteData
//! - `sendMessage`：SEND_MESSAGE → SendResult
//! - `pullMessage`：PULL_MESSAGE → PullResult
//! - `updateConsumerOffset`：UPDATE_CONSUMER_OFFSET
//! - `heartbeat` / `unregisterClient`：会话管理
//!
//! Java 版 header 均为带 @CFNotNull 注解的 RequestHeader 类，经
//! `decodeCommandCustomHeader` 反射填充 extFields；std-only 版按同名字段
//! 直写 extFields（与 broker/namesrv 处理器的解析侧对称）。

use crate::client::consumer::PullResult;
use crate::client::producer::SendResult;
use crate::client::rebalance::MessageQueue;
use crate::common::message::MessageExt;
use crate::namesrv::route::{TopicList, TopicRouteData};
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::remoting::net::RemotingClient;
use crate::store::transaction::EndTransactionRequestHeader;

/// Java: MQClientAPIImpl —— 顶层唯一的 remoting 封装器。
///
/// Java 版持有 `NettyRemotingClient`（带 channel 表，按 addr 复用连接）；
/// std-only 版 `RemotingClient` 是单连接对象，故按 addr 现建
/// （Java `getAndCreateChannel(addr)` 的每地址语义不变）。
pub struct MQClientAPIImpl {
    /// Java: this.remotingClient
    client: RemotingClient,
    /// Java: topAddressList —— RPC 层无需感知，仅用于日志
    pub addr: String,
}

impl MQClientAPIImpl {
    /// Java: MQClientAPIImpl 构造（remotingClient 随地址惰性建立）
    pub fn new(addr: &str) -> Result<Self, String> {
        Ok(Self {
            client: RemotingClient::connect(addr).map_err(|e| e.to_string())?,
            addr: addr.to_string(),
        })
    }

    /// Java: `MQClientAPIImpl#getTopicRouteInfoFromNameServer(topic, timeout, allowTopicNotExist)`
    ///
    /// - SUCCESS → TopicRouteData.decode(body)（Java JSON；此处为
    ///   namesrv::processor 的行格式，见 `TopicRouteData::decode_body`）
    /// - TOPIC_NOT_EXIST → allowTopicNotExist=true 时 None（Java 仅 warn）；
    ///   否则 Err（Java throw MQClientException）
    /// - 其他码 → Err(MQClientException(code, remark))
    pub fn get_topic_route_info_from_name_server(
        &self,
        topic: &str,
        allow_topic_not_exist: bool,
    ) -> Result<Option<TopicRouteData>, String> {
        // Java: GetRouteInfoRequestHeader{topic}
        let mut request = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        request.set_ext_field("topic", topic);

        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        match response.code {
            c if c == ResponseCode::TopicNotExist as i32 => {
                if allow_topic_not_exist {
                    Ok(None) // Java: log.warn 后 break → throw MQClientException
                } else {
                    Err(format!(
                        "route for topic [{}] not exist, remark: {:?}",
                        topic, response.remark
                    ))
                }
            }
            c if c == ResponseCode::Success as i32 => match response.body {
                Some(body) => Ok(Some(TopicRouteData::decode_body(&body)?)),
                None => Err(format!(
                    "response for topic [{}] has no body",
                    topic
                )),
            },
            c => Err(format!(
                "namesrv returned {}, remark: {:?}",
                c, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#sendMessage`（同步形态）
    ///
    /// SendMessageRequestHeader: producerGroup/topic/defaultTopic/
    /// queueId/sysFlag/bornTimestamp/flag/properties/body
    pub fn send_message(
        &self,
        topic: &str,
        queue_id: i32,
        body: &[u8],
        properties: &str,
        flag: i32,
    ) -> Result<SendResult, String> {
        let mut request = RemotingCommand::create_request(RequestCode::SendMessage);
        request.set_ext_field("producerGroup", "default-producer");
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("sysFlag", "0");
        request.set_ext_field("bornTimestamp", "0");
        request.set_ext_field("flag", &flag.to_string());
        request.set_ext_field("properties", properties);
        request.body = Some(body.to_vec());

        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "send message failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        // Java: SendResult 从 SendMessageResponseHeader 反射装配
        Ok(SendResult {
            send_status: crate::client::producer::SendStatus::SendOk,
            msg_id: response
                .get_ext_field("msgId")
                .unwrap_or("")
                .to_string(),
            message_queue_topic: topic.to_string(),
            message_queue_id: queue_id,
            queue_offset: response
                .get_ext_field("queueOffset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
            queue_commit_log_offset: response
                .get_ext_field("msgLogOffset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
        })
    }

    /// Java: `MQClientAPIImpl#pullMessage`（同步形态）
    ///
    /// PullMessageRequestHeader: consumerGroup/topic/queueId/queueOffset/
    /// maxMsgNums/sysFlag/commitLogOffset/subVersion/suspendTimeoutMillis
    pub fn pull_message(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        queue_offset: i64,
        max_msg_nums: i32,
    ) -> Result<PullResult, String> {
        let mut request = RemotingCommand::create_request(RequestCode::PullMessage);
        request.set_ext_field("consumerGroup", group);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("queueOffset", &queue_offset.to_string());
        request.set_ext_field("maxMsgNums", &max_msg_nums.to_string());
        request.set_ext_field("sysFlag", "0");
        request.set_ext_field("commitLogOffset", "0");
        request.set_ext_field("subVersion", "0");
        request.set_ext_field("suspendTimeoutMillis", "0");

        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        // Java: processPullResponse —— SUCCESS→FOUND / PULL_NOT_FOUND→NO_NEW_MSG /
        // PULL_RETRY_IMMEDIATELY→NO_MATCHED_MSG / PULL_OFFSET_MOVED→OFFSET_ILLEGAL；
        // 其他码 throw MQBrokerException
        let pull_status = match response.code {
            c if c == ResponseCode::Success as i32 => crate::client::consumer::PullStatus::Found,
            c if c == ResponseCode::PullNotFound as i32 => {
                crate::client::consumer::PullStatus::NoNewMsg
            }
            c if c == ResponseCode::PullRetryImmediately as i32 => {
                crate::client::consumer::PullStatus::NoMatchedMsg
            }
            c if c == ResponseCode::PullOffsetMoved as i32 => {
                crate::client::consumer::PullStatus::OffsetIllegal
            }
            c => {
                return Err(format!(
                    "pull message failed, code={}, remark={:?}",
                    c, response.remark
                ))
            }
        };
        let (next, min, max) = (
            response
                .get_ext_field("nextBeginOffset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
            response
                .get_ext_field("minOffset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
            response
                .get_ext_field("maxOffset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
        );
        // Java: processPullResponse —— new PullResultExt(..., response.getBody())；
        // body 是逐条 MessageDecoder.encode 串接的消息流（broker 侧
        // PullMessageProcessor 的编码约定，与本项目一致）
        let msg_found_list = match response.body {
            Some(body) if !body.is_empty() => {
                let mut msgs = Vec::new();
                let mut pos = 0usize;
                while pos + 4 <= body.len() {
                    let len =
                        i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
                    if len == 0 || pos + len > body.len() {
                        break; // 截断防御
                    }
                    if let Some(dm) =
                        crate::common::message::MessageDecoder::decode(&body[pos..pos + len])
                    {
                        // DecodedMessage → MessageExt（Java: PullResult 的
                        // List<MessageExt> 携带的正是这些解码字段；收敛至
                        // MessageExt::from_decoded，见 common::message）
                        msgs.push(crate::common::message::MessageExt::from_decoded(&dm));
                    }
                    pos += len;
                }
                msgs
            }
            _ => Vec::new(),
        };
        Ok(PullResult {
            pull_status,
            next_begin_offset: next,
            min_offset: min,
            max_offset: max,
            msg_found_list,
        })
    }

    /// Java: `MQClientAPIImpl#updateConsumerOffset`
    ///
    /// UpdateConsumerOffsetRequestHeader: consumerGroup/topic/queueId/commitOffset
    pub fn update_consumer_offset(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        commit_offset: i64,
    ) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::UpdateConsumerOffset);
        request.set_ext_field("consumerGroup", group);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("commitOffset", &commit_offset.to_string());

        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "update consumer offset failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#queryConsumerOffset(addr, QueryConsumerOffsetRequestHeader, timeout)`
    /// （957-979 行）
    ///
    /// QueryConsumerOffsetRequestHeader: consumerGroup/topic/queueId（@CFNotNull，
    /// 见 `common/protocol/header/QueryConsumerOffsetRequestHeader.java`）。
    /// - SUCCESS → QueryConsumerOffsetResponseHeader{offset}（broker 经 extFields
    ///   "offset" 回传，见 `ConsumerManageProcessor#queryConsumerOffset`）→ Some(offset)
    /// - QUERY_NOT_FOUND → None（Java throw MQBrokerException，broker remark
    ///   `"Not found, V3_0_6_SNAPSHOT maybe this group consumer boot first"`，
    ///   见 `src/broker/client_manager.rs consumer_manage_processor` 首启语义）
    /// - 其他码 → Err（Java throw MQBrokerException(code, remark)）
    pub fn query_consumer_offset(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
    ) -> Result<Option<i64>, String> {
        // Java: createRequestCommand(QUERY_CONSUMER_OFFSET, requestHeader)
        let mut request = RemotingCommand::create_request(RequestCode::QueryConsumerOffset);
        request.set_ext_field("consumerGroup", group);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());

        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        // Java: switch (response.getCode()) { case SUCCESS → decode offset; default → throw }
        match response.code {
            c if c == ResponseCode::Success as i32 => {
                match response
                    .get_ext_field("offset")
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(offset) => Ok(Some(offset)),
                    None => Err(format!(
                        "query consumer offset succeeded but offset missing/invalid, remark: {:?}",
                        response.remark
                    )),
                }
            }
            c if c == ResponseCode::QueryNotFound as i32 => Ok(None),
            c => Err(format!(
                "query consumer offset failed, code={}, remark={:?}",
                c, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#sendHearbeat(addr, HeartbeatData, timeout)`（1015-1033 行）
    ///
    /// Java 以 null 自定义头建帧（HEART_BEAT 无 header 类），
    /// `HeartbeatData.encode()` 的字节为 body（`request.setBody(heartbeatData.encode())`）。
    /// std-only 版 broker 心跳处理器（`ClientManageProcessor#heartBeat`）读 extFields
    /// clientId/consumerGroup/producerGroup（不解析 body JSON，Task C 偏差），故此处
    /// 在发送 body 字节的同时保留 clientId + clientAddr ext（clientAddr 取值即 clientId：
    /// std-only 无 Netty 常驻 channel，以 clientId 为会话键，见 broker::client_manager）。
    pub fn heartbeat(&self, client_id: &str, heartbeat_body_json: &str) -> Result<(), String> {
        // Java: createRequestCommand(HEART_BEAT, null) + setBody(heartbeatData.encode())
        let mut request = RemotingCommand::create_request(RequestCode::HeartBeat);
        request.set_ext_field("clientId", client_id);
        request.set_ext_field("clientAddr", client_id);
        request.body = Some(heartbeat_body_json.as_bytes().to_vec());
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!("heartbeat failed, code={}", response.code));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#unregisterClient`
    pub fn unregister_client(&self, client_id: &str) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::UnregisterClient);
        request.set_ext_field("clientId", client_id);
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!("unregister failed, code={}", response.code));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#getTopicListFromNameServer`（1390-1408 行）
    ///
    /// GET_ALL_TOPIC_LIST_FROM_NAMESERVER → TopicList.decode(body)。
    /// Java body 为 JSON `{"topicList":[...]}`；此处经
    /// `namesrv::route::TopicList::decode` 对称还原（与 namesrv::processor
    /// 的 `TopicList{...}.encode()` 配对）。
    /// 非 SUCCESS（含 body=null 的 default 分支）→ MQClientException。
    pub fn get_topic_list_from_name_server(&self) -> Result<Vec<String>, String> {
        let request = RemotingCommand::create_request(RequestCode::GetAllTopicList);
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        // Java: case SUCCESS → body != null 才 decode，否则落 default → throw
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get topic list failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) => Ok(TopicList::decode(&body)
                .map_err(|e| e.to_string())?
                .topic_list),
            None => Err(format!(
                "get topic list failed, code={}, remark={:?}",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#getTopicsByCluster`（1727-1745 行）
    ///
    /// GET_TOPICS_BY_CLUSTER + GetTopicsByClusterRequestHeader{cluster} → TopicList。
    pub fn get_topics_by_cluster(&self, cluster: &str) -> Result<Vec<String>, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetTopicsByCluster);
        request.set_ext_field("cluster", cluster);
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get topics by cluster failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) => Ok(TopicList::decode(&body)
                .map_err(|e| e.to_string())?
                .topic_list),
            None => Err(format!(
                "get topics by cluster failed, code={}, remark={:?}",
                response.code, response.remark
            )),
        }
    }

    // ------------------------------------------------------------------
    // B8 管理查询口 —— 对齐 MQClientAPIImpl.java 管理面方法
    //
    // 全局偏差（本节所有方法共有，不再逐项重复）：
    // 1. Java 方法首参 `addr` + `timeoutMillis`：std-only 版 `RemotingClient`
    //    建连时已绑定地址（`new(addr)`），`invoke_sync` 为阻塞语义、无超时
    //    参数（同 `EndTransactionSender` 注释的既有偏差）；
    // 2. Java 经 `MixAll.brokerVIPChannel(vipEnable, addr)` 选 VIP 端口；
    //    std-only 无 VIP 通道概念，直连构造地址；
    // 3. JSON 体均手写编解码（无 serde/fastjson 依赖），转义规则与
    //    `broker::client_manager::escape_consumer_id_into` 同源（fastjson
    //    实证：`"`→`\"`、`\\`→`\\`、0x08/09/0A/0C/0D 短形式、其余 <0x20 与
    //    0x7F→`\u00xx` 小写，`/` 与非 ASCII 原字节输出）。
    // ------------------------------------------------------------------

    /// Java: `MQClientAPIImpl#getConsumerIdListByGroup`（881-906 行）
    ///
    /// GET_CONSUMER_LIST_BY_GROUP + GetConsumerListByGroupRequestHeader{consumerGroup} →
    /// GetConsumerListByGroupResponseBody.decode(body)（body JSON
    /// `{"consumerIdList":[...]}`；服务端编码见
    /// `broker::client_manager::encode_get_consumer_list_by_group`，A3 已切 JSON）。
    /// - SUCCESS + 非空 body → 消费者 ID 列表（rebalance 取 cidAll 的源头）；
    /// - SUCCESS + 空 body / 其他码 → Err（Java body=null 落 default → MQBrokerException）。
    pub fn get_consumer_id_list_by_group(&self, group: &str) -> Result<Vec<String>, String> {
        // Java: GetConsumerListByGroupRequestHeader{consumerGroup}
        let mut request = RemotingCommand::create_request(RequestCode::GetConsumerListByGroup);
        request.set_ext_field("consumerGroup", group);
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get consumer id list failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => {
                parse_json_string_array(&body, "consumerIdList").map_err(|e| {
                    format!("decode consumerIdList body failed: {}", e)
                })
            }
            _ => Err(format!(
                "get consumer id list failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#consumerSendMessageBack`（1094-1124 行）
    ///
    /// CONSUMER_SEND_MSG_BACK + ConsumerSendMsgBackRequestHeader{group, originTopic,
    /// offset, delayLevel, originMsgId, maxReconsumeTimes}。Java 首参取
    /// `MessageExt msg` 的 topic/commitLogOffset/msgId；此处拆为标量
    /// （调用方从 `MessageExt` 取值传入，线字节一致）。
    /// 回退落点 `%RETRY%<group>` 由 broker 侧按 group 组装（见 MixAll
    /// `RETRY_GROUP_TOPIC_PREFIX`），客户端只传 `originTopic` 原 topic。
    /// - SUCCESS → Ok；其他码 → Err（Java throw MQBrokerException）。
    pub fn consumer_send_message_back(
        &self,
        consumer_group: &str,
        origin_topic: &str,
        commit_log_offset: i64,
        delay_level: i32,
        origin_msg_id: &str,
        max_reconsume_times: i32,
    ) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::ConsumerSendMsgBack);
        request.set_ext_field("group", consumer_group);
        request.set_ext_field("originTopic", origin_topic);
        request.set_ext_field("offset", &commit_log_offset.to_string());
        request.set_ext_field("delayLevel", &delay_level.to_string());
        request.set_ext_field("originMsgId", origin_msg_id);
        request.set_ext_field("maxReconsumeTimes", &max_reconsume_times.to_string());
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "consumer send message back failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#lockBatchMQ`（1126-1146 行）
    ///
    /// LOCK_BATCH_MQ + 空 header + LockBatchRequestBody.encode() 体
    /// （`{"consumerGroup","clientId","mqSet":[{"topic","brokerName","queueId"}]}`，
    /// 键序按 Java 字段声明序；`MessageQueue` 键名 `topic/brokerName/queueId`
    /// 对齐 `RemotingSerializable` fastjson 写出）。
    /// - SUCCESS → LockBatchResponseBody.decode(body).getLockOKMQSet()
    ///  （`{"lockOKMQSet":[...]}`，顺序消费抢锁成功集）；
    /// - 其他码 → Err（Java throw MQBrokerException）。
    pub fn lock_batch_mq(
        &self,
        consumer_group: &str,
        client_id: &str,
        mqs: &[MessageQueue],
    ) -> Result<Vec<MessageQueue>, String> {
        // Java: createRequestCommand(LOCK_BATCH_MQ, null) + setBody(requestBody.encode())
        let mut request = RemotingCommand::create_request(RequestCode::LockBatchMq);
        request.body = Some(encode_lock_batch_body(consumer_group, client_id, mqs));
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "lock batch mq failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => {
                parse_mq_array(&body, "lockOKMQSet")
                    .map_err(|e| format!("decode lockOKMQSet body failed: {}", e))
            }
            _ => Err(format!(
                "lock batch mq failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#unlockBatchMQ`（1148-1173 行）
    ///
    /// UNLOCK_BATCH_MQ + 空 header + UnlockBatchRequestBody.encode() 体
    /// （与加锁同形 `{"consumerGroup","clientId","mqSet":[...]}`）。
    /// `oneway=true` 时 `invokeOneway` 发后即返（无码检查，Java 1158-1159 行）；
    /// 同步形态 SUCCESS → Ok，其他码 → Err。
    pub fn unlock_batch_mq(
        &self,
        consumer_group: &str,
        client_id: &str,
        mqs: &[MessageQueue],
        oneway: bool,
    ) -> Result<(), String> {
        // Java: createRequestCommand(UNLOCK_BATCH_MQ, null) + setBody(requestBody.encode())
        let mut request = RemotingCommand::create_request(RequestCode::UnlockBatchMq);
        request.body = Some(encode_lock_batch_body(consumer_group, client_id, mqs));
        if oneway {
            // Java: remotingClient.invokeOneway(addr, request, timeoutMillis)
            self.client.invoke_oneway(request).map_err(|e| e.to_string())?;
            return Ok(());
        }
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "unlock batch mq failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#updateConsumerOffsetOneway`（1002-1011 行）
    ///
    /// UPDATE_CONSUMER_OFFSET + UpdateConsumerOffsetRequestHeader{consumerGroup,
    /// topic, queueId, commitOffset}，`invokeOneway` 发后即返（无响应码检查）。
    pub fn update_consumer_offset_oneway(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        commit_offset: i64,
    ) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::UpdateConsumerOffset);
        request.set_ext_field("consumerGroup", group);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("commitOffset", &commit_offset.to_string());
        self.client.invoke_oneway(request).map_err(|e| e.to_string())
    }

    /// Java: `MQClientAPIImpl#getMaxOffset`（857-879 行）
    ///
    /// GET_MAX_OFFSET + GetMaxOffsetRequestHeader{topic, queueId} →
    /// GetMaxOffsetResponseHeader{offset}（broker 经 extFields `"offset"` 回传）。
    /// - SUCCESS → offset；`offset` 缺失/非法 → Err；其他码 → Err。
    pub fn get_max_offset(&self, topic: &str, queue_id: i32) -> Result<i64, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetMaxOffset);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get max offset failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        response
            .get_ext_field("offset")
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| {
                format!(
                    "get max offset succeeded but offset missing/invalid, remark: {:?}",
                    response.remark
                )
            })
    }

    /// Java: `MQClientAPIImpl#getMinOffset`（908-930 行）
    ///
    /// GET_MIN_OFFSET + GetMinOffsetRequestHeader{topic, queueId} →
    /// GetMinOffsetResponseHeader{offset}（extFields `"offset"`）。语义同上。
    pub fn get_min_offset(&self, topic: &str, queue_id: i32) -> Result<i64, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetMinOffset);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get min offset failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        response
            .get_ext_field("offset")
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| {
                format!(
                    "get min offset succeeded but offset missing/invalid, remark: {:?}",
                    response.remark
                )
            })
    }

    /// Java: `MQClientAPIImpl#searchOffset`（832-855 行，任务名 searchOffsetByTimestamp）
    ///
    /// SEARCH_OFFSET_BY_TIMESTAMP + SearchOffsetRequestHeader{topic, queueId, timestamp} →
    /// SearchOffsetResponseHeader{offset}（extFields `"offset"`）。语义同上。
    pub fn search_offset_by_timestamp(
        &self,
        topic: &str,
        queue_id: i32,
        timestamp: i64,
    ) -> Result<i64, String> {
        let mut request = RemotingCommand::create_request(RequestCode::SearchOffsetByTimestamp);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("timestamp", &timestamp.to_string());
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "search offset failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        response
            .get_ext_field("offset")
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| {
                format!(
                    "search offset succeeded but offset missing/invalid, remark: {:?}",
                    response.remark
                )
            })
    }

    /// Java: `MQClientAPIImpl#viewMessage`（806-830 行）
    ///
    /// VIEW_MESSAGE_BY_ID + ViewMessageRequestHeader{offset}（物理位点）→
    /// body 为单条 `MessageDecoder.encode` 字节；Java
    /// `MessageDecoder.clientDecode(byteBuffer, true)` 还原，此处经既有
    /// `MessageDecoder::decode` + `MessageExt::from_decoded` 还原
    /// （与 `pull_message` 的逐条还原同构）。
    /// - SUCCESS + 可解码 body → MessageExt；空 body/解码失败/其他码 → Err。
    pub fn view_message(&self, phy_offset: i64) -> Result<MessageExt, String> {
        let mut request = RemotingCommand::create_request(RequestCode::ViewMessageById);
        request.set_ext_field("offset", &phy_offset.to_string());
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "view message failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(ref body) if !body.is_empty() => {
                match crate::common::message::MessageDecoder::decode(body) {
                    Some(dm) => Ok(MessageExt::from_decoded(&dm)),
                    None => Err(format!(
                        "view message body decode failed, code={}, remark={:?}",
                        response.code, response.remark
                    )),
                }
            }
            _ => Err(format!(
                "view message failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#queryMessage`（1072-1083 行，任务名 queryMessageByKey）
    ///
    /// QUERY_MESSAGE + QueryMessageRequestHeader{topic, key, maxNum,
    /// beginTimestamp, endTimestamp} + 附加 ext（键为 `MixAll` 常量
    /// `UNIQUE_MSG_QUERY_FLAG` 的**值** `"_UNIQUE_KEY_QUERY"`，MixAll.java:80，
    /// 服务端 `QueryMessageProcessor` 以同值读取；值为
    /// `isUnqiueKey.toString()` 即 `"true"/"false"`，拼写沿 Java 原文）。
    /// 偏差：Java 为 `invokeAsync + InvokeCallback` 异步形态；std-only 无回调
    /// 机制，此处同步返回 `QueryMessageResponseBody` 原始 JSON 体（调用方自行解析）。
    /// - SUCCESS → 原始体字节；其他码 → Err。
    pub fn query_message_by_key(
        &self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin_timestamp: i64,
        end_timestamp: i64,
        unique_key: bool,
    ) -> Result<Vec<u8>, String> {
        let mut request = RemotingCommand::create_request(RequestCode::QueryMessage);
        request.set_ext_field("topic", topic);
        request.set_ext_field("key", key);
        request.set_ext_field("maxNum", &max_num.to_string());
        request.set_ext_field("beginTimestamp", &begin_timestamp.to_string());
        request.set_ext_field("endTimestamp", &end_timestamp.to_string());
        request.set_ext_field("_UNIQUE_KEY_QUERY", &unique_key.to_string());
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "query message failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => Ok(body),
            _ => Err(format!(
                "query message failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#getTopicStatsInfo`（1175-1195 行）
    ///
    /// GET_TOPIC_STATS_INFO + GetTopicStatsInfoRequestHeader{topic} →
    /// `TopicStatsTable.decode(body)`。偏差：`TopicStatsTable`（offsetTable:
    /// MessageQueue→TopicOffset 嵌套结构）尚未移植，此处同步返回原始 JSON 体
    /// 字节（Java 的 decode 只是 fastjson 反序列化，线字节即所得）。
    /// - SUCCESS → 原始体字节；其他码 → Err。
    pub fn get_topic_stats_info(&self, topic: &str) -> Result<Vec<u8>, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetTopicStatsInfo);
        request.set_ext_field("topic", topic);
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get topic stats info failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => Ok(body),
            _ => Err(format!(
                "get topic stats info failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#getConsumeStats`（1197-1225 行，双重载合一）
    ///
    /// GET_CONSUME_STATS + GetConsumeStatsRequestHeader{consumerGroup, topic} →
    /// `ConsumeStats.decode(body)`。`topic=None` 对应 Java 单参重载
    /// （`getConsumeStats(addr, group, timeout)` 转调双参 `topic=null`；
    /// Java 自定义头 null 字段不进 extFields，此处同样省略 `topic` 键）。
    /// 偏差：`ConsumeStats`（offsetTable: MessageQueue→OffsetWrapper）尚未移植，
    /// 同步返回原始 JSON 体字节。
    /// - SUCCESS → 原始体字节；其他码 → Err。
    pub fn get_consume_stats(
        &self,
        consumer_group: &str,
        topic: Option<&str>,
    ) -> Result<Vec<u8>, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetConsumeStats);
        request.set_ext_field("consumerGroup", consumer_group);
        if let Some(t) = topic {
            request.set_ext_field("topic", t);
        }
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get consume stats failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => Ok(body),
            _ => Err(format!(
                "get consume stats failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#createTopic`（271-298 行）
    ///
    /// UPDATE_AND_CREATE_TOPIC + CreateTopicRequestHeader{topic, defaultTopic,
    /// readQueueNums, writeQueueNums, perm, topicFilterType, topicSysFlag, order}
    /// （`order` 布尔按 Java `isOrder()` 的 ext 写出惯例为 `"true"/"false"`）。
    /// - SUCCESS → Ok；其他码 → Err（Java throw MQClientException）。
    pub fn create_topic(
        &self,
        topic: &str,
        default_topic: &str,
        read_queue_nums: i32,
        write_queue_nums: i32,
        perm: i32,
        topic_filter_type: &str,
        topic_sys_flag: i32,
        order: bool,
    ) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::UpdateAndCreateTopic);
        request.set_ext_field("topic", topic);
        request.set_ext_field("defaultTopic", default_topic);
        request.set_ext_field("readQueueNums", &read_queue_nums.to_string());
        request.set_ext_field("writeQueueNums", &write_queue_nums.to_string());
        request.set_ext_field("perm", &perm.to_string());
        request.set_ext_field("topicFilterType", topic_filter_type);
        request.set_ext_field("topicSysFlag", &topic_sys_flag.to_string());
        request.set_ext_field("order", &order.to_string());
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "create topic failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#createSubscriptionGroup`（248-269 行）
    ///
    /// UPDATE_AND_CREATE_SUBSCRIPTIONGROUP + 空 header +
    /// `RemotingSerializable.encode(subscriptionGroupConfig)` 体。
    /// 偏差：`SubscriptionGroupConfig` 结构体尚未移植，此处取调用方预编码的
    /// JSON 体（`config_json`，即 Java `encode()` 产出的 fastjson 字节的文本形态），
    /// 线字节由调用方保证与 Java 一致。
    /// - SUCCESS → Ok；其他码 → Err（Java throw MQClientException）。
    pub fn create_subscription_group(&self, config_json: &str) -> Result<(), String> {
        // Java: createRequestCommand(UPDATE_AND_CREATE_SUBSCRIPTIONGROUP, null) + setBody(encode(config))
        let mut request =
            RemotingCommand::create_request(RequestCode::UpdateAndCreateSubscriptionGroup);
        request.body = Some(config_json.as_bytes().to_vec());
        let response = self.client.invoke_sync(request).map_err(|e| e.to_string())?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "create subscription group failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// B8 JSON 小件 —— LockBatch 体编解码 + 响应侧最小解析（无 serde 依赖）
// ---------------------------------------------------------------------------

/// fastjson 字符串转义（与 `broker::client_manager` 同源，见 B8 全局偏差 3）。
fn json_escape_into(buf: &mut Vec<u8>, s: &str) {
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

/// Java: `LockBatchRequestBody#encode` / `UnlockBatchRequestBody#encode`
/// （`{"consumerGroup","clientId","mqSet":[{"topic","brokerName","queueId"}]}`）。
fn encode_lock_batch_body(
    consumer_group: &str,
    client_id: &str,
    mqs: &[MessageQueue],
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64 + mqs.len() * 64);
    buf.extend_from_slice(b"{\"consumerGroup\":\"");
    json_escape_into(&mut buf, consumer_group);
    buf.extend_from_slice(b"\",\"clientId\":\"");
    json_escape_into(&mut buf, client_id);
    buf.extend_from_slice(b"\",\"mqSet\":[");
    for (i, mq) in mqs.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        buf.extend_from_slice(b"{\"topic\":\"");
        json_escape_into(&mut buf, &mq.topic);
        buf.extend_from_slice(b"\",\"brokerName\":\"");
        json_escape_into(&mut buf, &mq.broker_name);
        buf.extend_from_slice(b"\",\"queueId\":");
        buf.extend_from_slice(mq.queue_id.to_string().as_bytes());
        buf.extend_from_slice(b"}");
    }
    buf.extend_from_slice(b"]}");
    buf
}

/// 最小 JSON 游标：对象键查找 + 字符串数组 / MQ 数组解析（容忍紧凑串内外空白、
/// 键序任意、未知字段跳过；转义还原与编码侧对称）。
struct JsonCursor<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> JsonCursor<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, pos: 0 }
    }

    fn err(&self, msg: &str) -> String {
        format!("{} (at byte {})", msg, self.pos)
    }

    fn skip_ws(&mut self) {
        while self.pos < self.b.len() && (self.b[self.pos] as char).is_whitespace() {
            self.pos += 1;
        }
    }

    fn expect(&mut self, c: u8) -> Result<(), String> {
        self.skip_ws();
        if self.b.get(self.pos) == Some(&c) {
            self.pos += 1;
            Ok(())
        } else {
            Err(self.err(&format!("expect '{}'", c as char)))
        }
    }

    fn parse_string(&mut self) -> Result<String, String> {
        self.skip_ws();
        if self.b.get(self.pos) != Some(&b'"') {
            return Err(self.err("expect string"));
        }
        self.pos += 1;
        let mut out = String::new();
        loop {
            let c = *self.b.get(self.pos).ok_or_else(|| self.err("string truncated"))?;
            self.pos += 1;
            match c {
                b'"' => return Ok(out),
                b'\\' => {
                    let e = *self.b.get(self.pos).ok_or_else(|| self.err("escape truncated"))?;
                    self.pos += 1;
                    match e {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{08}'),
                        b'f' => out.push('\u{0C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            if self.pos + 4 > self.b.len() {
                                return Err(self.err("\\u truncated"));
                            }
                            let hex = std::str::from_utf8(&self.b[self.pos..self.pos + 4])
                                .map_err(|_| self.err("\\u not utf8"))?;
                            let code = u32::from_str_radix(hex, 16)
                                .map_err(|_| self.err("\\u illegal"))?;
                            self.pos += 4;
                            out.push(char::from_u32(code).ok_or_else(|| self.err("\\u bad code"))?);
                        }
                        _ => return Err(self.err("unknown escape")),
                    }
                }
                _ => {
                    // UTF-8 多字节按首字节长度整体推进
                    let width = if c < 0x80 {
                        1
                    } else if c >> 5 == 0b110 {
                        2
                    } else if c >> 4 == 0b1110 {
                        3
                    } else if c >> 3 == 0b11110 {
                        4
                    } else {
                        return Err(self.err("bad utf8"));
                    };
                    let start = self.pos - 1;
                    if start + width > self.b.len() {
                        return Err(self.err("string truncated"));
                    }
                    let s = std::str::from_utf8(&self.b[start..start + width])
                        .map_err(|_| self.err("bad utf8"))?;
                    // 多字节字符一次消费全部字节（否则后续延续字节被误判）
                    self.pos = start + width;
                    out.push_str(s);
                }
            }
        }
    }

    fn parse_i64(&mut self) -> Result<i64, String> {
        self.skip_ws();
        let start = self.pos;
        if self.b.get(self.pos) == Some(&b'-') {
            self.pos += 1;
        }
        let digits = self.pos;
        while self.pos < self.b.len() && self.b[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        if self.pos == digits {
            return Err(self.err("expect number"));
        }
        std::str::from_utf8(&self.b[start..self.pos])
            .map_err(|_| self.err("number not utf8"))?
            .parse::<i64>()
            .map_err(|_| self.err("number overflow"))
    }

    /// 跳过任意 JSON 值（对象/数组/字符串/数字/字面量），用于未知字段。
    fn skip_value(&mut self) -> Result<(), String> {
        self.skip_ws();
        match self.b.get(self.pos) {
            Some(b'"') => {
                self.parse_string()?;
                Ok(())
            }
            Some(b'{') => {
                self.pos += 1;
                self.skip_ws();
                if self.b.get(self.pos) == Some(&b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.parse_string()?;
                    self.expect(b':')?;
                    self.skip_value()?;
                    self.skip_ws();
                    match self.b.get(self.pos) {
                        Some(b',') => {
                            self.pos += 1;
                        }
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(self.err("object separator")),
                    }
                }
            }
            Some(b'[') => {
                self.pos += 1;
                self.skip_ws();
                if self.b.get(self.pos) == Some(&b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_value()?;
                    self.skip_ws();
                    match self.b.get(self.pos) {
                        Some(b',') => {
                            self.pos += 1;
                        }
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(self.err("array separator")),
                    }
                }
            }
            Some(c) if *c == b'-' || c.is_ascii_digit() => {
                self.parse_i64()?;
                // 小数/指数形态不在本协议出现，遇到即报错（线格式偏差可感知）
                self.skip_ws();
                if matches!(self.b.get(self.pos), Some(b'.') | Some(b'e') | Some(b'E')) {
                    return Err(self.err("float not supported"));
                }
                Ok(())
            }
            _ => {
                // true/false/null
                for lit in ["true", "false", "null"] {
                    if self.b.len() >= self.pos + lit.len()
                        && &self.b[self.pos..self.pos + lit.len()] == lit.as_bytes()
                    {
                        self.pos += lit.len();
                        return Ok(());
                    }
                }
                Err(self.err("unknown value"))
            }
        }
    }

    /// 顶层 `{"<key>":[...]}` 中定位数组值起点（键缺失 → Err）。
    fn seek_array_key(&mut self, key: &str) -> Result<(), String> {
        self.expect(b'{')?;
        loop {
            self.skip_ws();
            if self.b.get(self.pos) == Some(&b'}') {
                return Err(format!("key '{}' not found", key));
            }
            let k = self.parse_string()?;
            self.expect(b':')?;
            if k == key {
                self.skip_ws();
                if self.b.get(self.pos) != Some(&b'[') {
                    return Err(self.err("key value not array"));
                }
                self.pos += 1; // 消费 '['，调用方逐元素解析
                return Ok(());
            }
            self.skip_value()?;
            self.skip_ws();
            match self.b.get(self.pos) {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => return Err(format!("key '{}' not found", key)),
                _ => return Err(self.err("object separator")),
            }
        }
    }
}

/// 解析 `{"<key>":["s",...]}`（Java `GetConsumerListByGroupResponseBody` 形态）。
fn parse_json_string_array(body: &[u8], key: &str) -> Result<Vec<String>, String> {
    let mut cur = JsonCursor::new(body);
    cur.seek_array_key(key)?;
    let mut out = Vec::new();
    cur.skip_ws();
    if cur.b.get(cur.pos) == Some(&b']') {
        cur.pos += 1;
        return Ok(out);
    }
    loop {
        out.push(cur.parse_string()?);
        cur.skip_ws();
        match cur.b.get(cur.pos) {
            Some(b',') => {
                cur.pos += 1;
            }
            Some(b']') => {
                cur.pos += 1;
                return Ok(out);
            }
            _ => return Err(cur.err("array separator")),
        }
    }
}

/// 解析 `{"<key>":[{"topic","brokerName","queueId"}]}`（Java
/// `LockBatchResponseBody{lockOKMQSet}` 形态；未知字段跳过，缺键/类型错 → Err）。
fn parse_mq_array(body: &[u8], key: &str) -> Result<Vec<MessageQueue>, String> {
    let mut cur = JsonCursor::new(body);
    cur.seek_array_key(key)?;
    let mut out = Vec::new();
    cur.skip_ws();
    if cur.b.get(cur.pos) == Some(&b']') {
        cur.pos += 1;
        return Ok(out);
    }
    loop {
        cur.expect(b'{')?;
        let (mut topic, mut broker_name, mut queue_id) = (None, None, None);
        cur.skip_ws();
        if cur.b.get(cur.pos) != Some(&b'}') {
            loop {
                let k = cur.parse_string()?;
                cur.expect(b':')?;
                match k.as_str() {
                    "topic" => topic = Some(cur.parse_string()?),
                    "brokerName" => broker_name = Some(cur.parse_string()?),
                    "queueId" => queue_id = Some(cur.parse_i64()?),
                    _ => cur.skip_value()?,
                }
                cur.skip_ws();
                match cur.b.get(cur.pos) {
                    Some(b',') => {
                        cur.pos += 1;
                    }
                    Some(b'}') => break,
                    _ => return Err(cur.err("object separator")),
                }
            }
        }
        cur.expect(b'}')?;
        let topic = topic.ok_or_else(|| cur.err("mq missing topic"))?;
        let broker_name = broker_name.ok_or_else(|| cur.err("mq missing brokerName"))?;
        let qid = queue_id.ok_or_else(|| cur.err("mq missing queueId"))?;
        let queue_id = i32::try_from(qid).map_err(|_| cur.err("queueId overflow"))?;
        out.push(MessageQueue {
            topic,
            broker_name,
            queue_id,
        });
        cur.skip_ws();
        match cur.b.get(cur.pos) {
            Some(b',') => {
                cur.pos += 1;
            }
            Some(b']') => {
                cur.pos += 1;
                return Ok(out);
            }
            _ => return Err(cur.err("array separator")),
        }
    }
}

// ---------------------------------------------------------------------------
// EndTransactionSender —— 对齐 MQClientAPIImpl#endTransactionOneway
// ---------------------------------------------------------------------------

/// 37 发射口（Java: MQClientAPIImpl#endTransactionOneway 经 remotingClient.invokeOneway(addr, request, 3000) 发出）。
/// 生产走 TCP 短连；单测注入 Fake（见 client::transaction 测试）。
pub trait EndTransactionSender: Send + Sync {
    fn end_transaction_oneway(
        &self,
        broker_addr: &str,
        header: &EndTransactionRequestHeader,
        remark: Option<&str>,
    ) -> Result<(), String>;
}

/// 生产发送口：RemotingClient::connect(broker_addr) 再 invoke_oneway(request)。
/// Java 的 timeoutMillis=3000 在 std-only 无对应（invoke_oneway 阻塞建连 + 写出，无超时参数），此处为阻塞语义——偏差已注。
pub struct TcpEndTransactionSender;

impl EndTransactionSender for TcpEndTransactionSender {
    fn end_transaction_oneway(
        &self,
        broker_addr: &str,
        header: &EndTransactionRequestHeader,
        remark: Option<&str>,
    ) -> Result<(), String> {
        // Java: createRequestCommand(END_TRANSACTION, header) + setRemark(remark)
        let mut request = RemotingCommand::create_request(RequestCode::EndTransaction);
        for (k, v) in header.to_ext_fields() {
            request.set_ext_field(&k, &v);
        }
        request.remark = remark.map(|s| s.to_string());
        // Java: remotingClient.invokeOneway(addr, request, 3000)
        // （invoke_oneway 内部 mark_oneway，见 net.rs）
        let client = RemotingClient::connect(broker_addr).map_err(|e| e.to_string())?;
        client.invoke_oneway(request).map_err(|e| e.to_string())
    }
}

/// Arc 转发（TransactionMQProducer 以 Arc<dyn EndTransactionSender> 持有；与 broker2client.rs 的 CheckSender 转发同构）。
impl<T: EndTransactionSender + ?Sized> EndTransactionSender for std::sync::Arc<T> {
    fn end_transaction_oneway(
        &self,
        broker_addr: &str,
        header: &EndTransactionRequestHeader,
        remark: Option<&str>,
    ) -> Result<(), String> {
        (**self).end_transaction_oneway(broker_addr, header, remark)
    }
}

#[cfg(test)]
mod tests {    use super::*;
    use crate::namesrv::kvconfig::KVConfigManager;
    use crate::namesrv::processor::{namesrv_request_processor, NamesrvRequestContext};
    use crate::namesrv::route::RouteInfoManager;
    use crate::remoting::net::{ProcessorFn, RemotingServer};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// 测试 ctx（kv 落盘走独占 temp 文件，互不干扰）。
    fn test_ctx() -> NamesrvRequestContext {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut p = std::env::temp_dir();
        p.push(format!(
            "arookieofcMQ-kvctx-client-{}-{}.json",
            std::process::id(),
            n
        ));
        let _ = std::fs::remove_file(&p);
        NamesrvRequestContext {
            route_info_manager: Arc::new(RouteInfoManager::new()),
            kv_config_manager: Arc::new(KVConfigManager::new(
                p.to_string_lossy().into_owned(),
            )),
        }
    }

    /// 协议契约联测：namesrv 处理器编码的路由 body 能被
    /// MQClientAPIImpl 侧的 TopicRouteData::decode_body 完整还原。
    /// （TCP 双进程链路见 main.rs 三进程演示。）
    #[test]
    fn route_body_encode_decode_contract() {
        let ctx = test_ctx();
        let mut reg = RemotingCommand::create_request(RequestCode::RegisterBroker);
        reg.set_ext_field("clusterName", "DefaultCluster");
        reg.set_ext_field("brokerName", "broker-a");
        reg.set_ext_field("brokerAddr", "127.0.0.1:10911");
        reg.set_ext_field("brokerId", "0");
        reg.set_ext_field("topicConfigList", "TopicTest:4:4");
        assert_eq!(
            namesrv_request_processor(&ctx, &reg).code,
            ResponseCode::Success as i32
        );

        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        let resp = namesrv_request_processor(&ctx, &q);
        let body = resp.body.expect("route body must exist");

        let route = TopicRouteData::decode_body(&body).expect("decode must succeed");
        assert_eq!(route.queue_datas.len(), 1);
        assert_eq!(route.queue_datas[0].broker_name, "broker-a");
        assert_eq!(route.queue_datas[0].read_queue_nums, 4);
        assert_eq!(route.queue_datas[0].write_queue_nums, 4);
        assert_eq!(route.queue_datas[0].perm, 6);
        assert_eq!(route.broker_datas.len(), 1);
        assert_eq!(route.broker_datas[0].cluster, "DefaultCluster");
        assert_eq!(
            route.broker_datas[0].broker_addrs.get(&0).unwrap(),
            "127.0.0.1:10911"
        );
    }

    /// 行格式解错的防御：非 Q/B 行首 → Err
    #[test]
    fn decode_body_rejects_garbage() {
        assert!(TopicRouteData::decode_body(b"X\x01garbage\n").is_err());
        // Q 行字段不足 → 忽略该行（不炸），解析结果为空
        let ok = TopicRouteData::decode_body(b"Q\x01only-two").unwrap();
        assert!(ok.queue_datas.is_empty());
    }

    /// 协议契约联测：namesrv 的 GET_ALL_TOPIC_LIST / GET_TOPICS_BY_CLUSTER
    /// 处理器编码的 TopicList JSON body 可被客户端侧对称还原（Java: TopicList.decode）。
    #[test]
    fn topic_list_body_contract() {
        let ctx = test_ctx();
        let mut reg = RemotingCommand::create_request(RequestCode::RegisterBroker);
        reg.set_ext_field("clusterName", "DefaultCluster");
        reg.set_ext_field("brokerName", "broker-a");
        reg.set_ext_field("brokerAddr", "127.0.0.1:10911");
        reg.set_ext_field("brokerId", "0");
        reg.set_ext_field("topicConfigList", "TopicTest:4:4,OrderTopic:2:2");
        assert_eq!(
            namesrv_request_processor(&ctx, &reg).code,
            ResponseCode::Success as i32
        );

        // 全量列表
        let all = RemotingCommand::create_request(RequestCode::GetAllTopicList);
        let resp = namesrv_request_processor(&ctx, &all);
        let body = resp.body.unwrap();
        let topics = parse_topic_list_body(&body);
        assert_eq!(
            topics,
            vec!["OrderTopic".to_string(), "TopicTest".to_string()]
        );

        // 按集群
        let mut by = RemotingCommand::create_request(RequestCode::GetTopicsByCluster);
        by.set_ext_field("cluster", "DefaultCluster");
        let resp2 = namesrv_request_processor(&ctx, &by);
        let topics2 = parse_topic_list_body(&resp2.body.unwrap());
        assert_eq!(topics2, vec!["OrderTopic".to_string(), "TopicTest".to_string()]);

        // 未知集群 → 空列表（Java: clusterAddrTable.get(null cluster) NPE 被 catch）
        let mut none = RemotingCommand::create_request(RequestCode::GetTopicsByCluster);
        none.set_ext_field("cluster", "NoCluster");
        let resp3 = namesrv_request_processor(&ctx, &none);
        assert!(parse_topic_list_body(&resp3.body.unwrap()).is_empty());
    }

    /// 与 MQClientAPIImpl#get_topic_list_from_name_server 同构
    /// （Java: TopicList.decode；namesrv 侧 TopicList.encode JSON）。
    fn parse_topic_list_body(body: &[u8]) -> Vec<String> {
        TopicList::decode(body).map(|l| l.topic_list).unwrap_or_default()
    }

    /// 37 回环：TcpEndTransactionSender 发出的 oneway 帧 code/extFields/remark
    /// 与 Java endTransactionOneway（END_TRANSACTION + header 反射装配 +
    /// setRemark + invokeOneway）一致。
    #[test]
    fn end_transaction_oneway_wire_properties() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        server.register_processor(
            RequestCode::EndTransaction,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        );
        std::thread::spawn(move || {
            server.run();
        });

        // Java: endTransaction(producerGroup, tranStateTableOffset, commitLogOffset,
        // commitOrRollback, fromTransactionCheck=false, transactionId, msgId)
        let header = EndTransactionRequestHeader::new(
            "PG_TX",
            5,
            100,
            crate::common::message::message_sys_flag::TRANSACTION_COMMIT_TYPE,
            false,
            "tx-1",
            "msg-1",
        );
        TcpEndTransactionSender
            .end_transaction_oneway(&addr, &header, Some("r"))
            .expect("oneway send must succeed");

        // oneway 无回包：轮询捕获（10s 超时）。
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if !captured.lock().unwrap().is_empty() || std::time::Instant::now() > deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1, "server must capture exactly one END_TRANSACTION frame");
        let cmd = &got[0];
        // Java: RequestCode.END_TRANSACTION = 37
        assert_eq!(cmd.code, RequestCode::EndTransaction as i32);
        assert_eq!(cmd.code, 37);
        assert_eq!(cmd.get_ext_field("producerGroup"), Some("PG_TX"));
        assert_eq!(cmd.get_ext_field("tranStateTableOffset"), Some("5"));
        assert_eq!(cmd.get_ext_field("commitLogOffset"), Some("100"));
        assert_eq!(cmd.get_ext_field("commitOrRollback"), Some("8"));
        assert_eq!(cmd.get_ext_field("fromTransactionCheck"), Some("false"));
        assert_eq!(cmd.get_ext_field("transactionId"), Some("tx-1"));
        assert_eq!(cmd.get_ext_field("msgId"), Some("msg-1"));
        assert_eq!(cmd.remark.as_deref(), Some("r"));
    }

    /// Task D: query_consumer_offset 对 fake broker 的往返 ——
    /// Java `MQClientAPIImpl#queryConsumerOffset`（957-979 行）+ broker
    /// `ConsumerManageProcessor#queryConsumerOffset`（offset 经 extFields "offset"，
    /// 无记录 QUERY_NOT_FOUND + "V3_0_6_SNAPSHOT" remark，见 client_manager.rs）。
    #[test]
    fn query_consumer_offset_round_trip() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        server.register_processor(
            RequestCode::QueryConsumerOffset,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                // queueId=0 有进度 → SUCCESS + offset；其余 → QUERY_NOT_FOUND
                if cmd.get_ext_field("queueId") == Some("0") {
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    resp.set_ext_field("offset", "12345");
                    resp
                } else {
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::QueryNotFound, cmd.opaque);
                    resp.remark = Some(
                        "Not found, V3_0_6_SNAPSHOT maybe this group consumer boot first".into(),
                    );
                    resp
                }
            }),
        );
        std::thread::spawn(move || {
            server.run();
        });

        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        // Java: QueryConsumerOffsetRequestHeader{consumerGroup, topic, queueId}
        assert_eq!(
            api.query_consumer_offset("group-a", "TopicTest", 0)
                .expect("query must succeed"),
            Some(12345)
        );
        assert_eq!(
            api.query_consumer_offset("group-a", "TopicTest", 7)
                .expect("not-found must map to None"),
            None
        );
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 2, "two QUERY_CONSUMER_OFFSET frames expected");
        for cmd in got.iter() {
            assert_eq!(cmd.code, RequestCode::QueryConsumerOffset as i32);
            assert_eq!(cmd.code, 14);
            assert_eq!(cmd.get_ext_field("consumerGroup"), Some("group-a"));
            assert_eq!(cmd.get_ext_field("topic"), Some("TopicTest"));
        }
    }

    /// Task D: heartbeat 以 body 字节发送 HeartbeatData JSON
    /// （Java `sendHearbeat` 1015-1033 行：null header + setBody(encode)），
    /// 同时保留 clientId + clientAddr ext（broker Task C 偏差：heartBeat 读 extFields）。
    #[test]
    fn heartbeat_sends_body_bytes() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        server.register_processor(
            RequestCode::HeartBeat,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        );
        std::thread::spawn(move || {
            server.run();
        });

        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let body = r#"{"clientId":"c1","producerData":[],"consumerData":[]}"#;
        api.heartbeat("c1", body).expect("heartbeat must succeed");

        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1, "server must capture exactly one HEART_BEAT frame");
        let cmd = &got[0];
        // Java: RequestCode.HEART_BEAT = 34
        assert_eq!(cmd.code, RequestCode::HeartBeat as i32);
        assert_eq!(cmd.code, 34);
        assert_eq!(cmd.get_ext_field("clientId"), Some("c1"));
        assert_eq!(cmd.get_ext_field("clientAddr"), Some("c1"));
        assert_eq!(cmd.body.as_deref(), Some(body.as_bytes()));
    }

    // ---------------- B8 管理查询口 fake-server 往返 ----------------

    /// 起 fake broker：按码注册处理器，后台 accept，返回地址。
    fn spawn_fake(processors: Vec<(RequestCode, ProcessorFn)>) -> String {
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        for (code, f) in processors {
            server.register_processor(code, f);
        }
        std::thread::spawn(move || {
            server.run();
        });
        addr
    }

    /// oneway 捕获轮询（server 不回包，客户端发完即返，服务端处理有延迟）。
    fn wait_captured(captured: &Mutex<Vec<RemotingCommand>>, want: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if captured.lock().unwrap().len() >= want
                || std::time::Instant::now() > deadline
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// B8: getConsumerIdListByGroup —— fake 回 JSON 体（含转义 id），
    /// 客户端按 JSON 还原；SYSTEM_ERROR → Err。
    /// （Java `MQClientAPIImpl#getConsumerIdListByGroup` 881-906 行；
    /// 体 `{"consumerIdList":[...]}`，A3 服务端已切 JSON。）
    #[test]
    fn b8_consumer_id_list_round_trip() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::GetConsumerListByGroup,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                if cmd.get_ext_field("consumerGroup") == Some("missing") {
                    return RemotingCommand::create_response(
                        ResponseCode::SystemError,
                        cmd.opaque,
                    );
                }
                let mut resp = RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                // 含转义字符，覆盖 fastjson 转义还原路径
                resp.body = Some(
                    "{\"consumerIdList\":[\"192.168.0.1@1#a\\\"b\",\"c2\"]}"
                        .as_bytes()
                        .to_vec(),
                );
                resp
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let ids = api
            .get_consumer_id_list_by_group("group-a")
            .expect("list must succeed");
        assert_eq!(ids, vec!["192.168.0.1@1#a\"b".to_string(), "c2".to_string()]);
        assert!(api.get_consumer_id_list_by_group("missing").is_err());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 2);
        for cmd in got.iter() {
            assert_eq!(cmd.code, RequestCode::GetConsumerListByGroup as i32);
            assert_eq!(cmd.code, 38);
        }
        assert_eq!(got[0].get_ext_field("consumerGroup"), Some("group-a"));
    }

    /// B8: consumerSendMessageBack —— 6 头字段线格式；非 SUCCESS → Err。
    /// （Java `MQClientAPIImpl#consumerSendMessageBack` 1094-1124 行；
    /// 回退落点 `%RETRY%<group>` 由 broker 侧组装。）
    #[test]
    fn b8_send_message_back_round_trip() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::ConsumerSendMsgBack,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                if cmd.get_ext_field("originMsgId") == Some("bad") {
                    let mut e =
                        RemotingCommand::create_response(ResponseCode::ServiceNotAvailable, cmd.opaque);
                    e.remark = Some("no retry".into());
                    return e;
                }
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        api.consumer_send_message_back("group-a", "TopicTest", 777, 3, "msg-1", 16)
            .expect("send back must succeed");
        assert!(api
            .consumer_send_message_back("group-a", "TopicTest", 777, 3, "bad", 16)
            .is_err());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 2);
        let cmd = &got[0];
        assert_eq!(cmd.code, RequestCode::ConsumerSendMsgBack as i32);
        assert_eq!(cmd.code, 36);
        assert_eq!(cmd.get_ext_field("group"), Some("group-a"));
        assert_eq!(cmd.get_ext_field("originTopic"), Some("TopicTest"));
        assert_eq!(cmd.get_ext_field("offset"), Some("777"));
        assert_eq!(cmd.get_ext_field("delayLevel"), Some("3"));
        assert_eq!(cmd.get_ext_field("originMsgId"), Some("msg-1"));
        assert_eq!(cmd.get_ext_field("maxReconsumeTimes"), Some("16"));
    }

    /// B8: lockBatchMQ / unlockBatchMQ —— 体 JSON 编解码 + oneway 分支。
    /// （Java `MQClientAPIImpl#lockBatchMQ` 1126-1146 行 /
    /// `unlockBatchMQ` 1148-1173 行；顺序消费抢锁。）
    #[test]
    fn b8_lock_unlock_round_trip() {
        let locked: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let unlocked: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let l2 = Arc::clone(&locked);
        let u2 = Arc::clone(&unlocked);
        let addr = spawn_fake(vec![
            (
                RequestCode::LockBatchMq,
                Arc::new(move |cmd: &RemotingCommand| {
                    l2.lock().unwrap().push(cmd.clone());
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    // 只授出第 1 个队列（抢锁部分成功语义）
                    resp.body = Some(
                        "{\"lockOKMQSet\":[{\"topic\":\"T\",\"brokerName\":\"b-a\",\"queueId\":1}]}"
                            .as_bytes()
                            .to_vec(),
                    );
                    resp
                }),
            ),
            (
                RequestCode::UnlockBatchMq,
                Arc::new(move |cmd: &RemotingCommand| {
                    u2.lock().unwrap().push(cmd.clone());
                    RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
                }),
            ),
        ]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let mqs = vec![
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "b-a".to_string(),
                queue_id: 0,
            },
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "b-a".to_string(),
                queue_id: 1,
            },
        ];
        let ok = api
            .lock_batch_mq("group-a", "cid-a", &mqs)
            .expect("lock must succeed");
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0].queue_id, 1);
        assert_eq!(ok[0].broker_name, "b-a");
        // 请求体验出 LockBatchRequestBody 三键
        let body = String::from_utf8(locked.lock().unwrap()[0].body.clone().unwrap()).unwrap();
        assert!(body.contains("\"consumerGroup\":\"group-a\""), "{}", body);
        assert!(body.contains("\"clientId\":\"cid-a\""), "{}", body);
        assert!(body.contains("\"mqSet\":[{"), "{}", body);
        assert_eq!(locked.lock().unwrap()[0].code, 41);

        api.unlock_batch_mq("group-a", "cid-a", &mqs, false)
            .expect("sync unlock must succeed");
        api.unlock_batch_mq("group-a", "cid-a", &mqs, true)
            .expect("oneway unlock must succeed");
        wait_captured(&unlocked, 2);
        let got = unlocked.lock().unwrap();
        assert_eq!(got.len(), 2, "sync + oneway 各一帧");
        for cmd in got.iter() {
            assert_eq!(cmd.code, 42);
        }
    }

    /// B8: updateConsumerOffsetOneway —— oneway 无回包，服务端收到 4 头字段。
    /// （Java `MQClientAPIImpl#updateConsumerOffsetOneway` 1002-1011 行。）
    #[test]
    fn b8_update_offset_oneway() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::UpdateConsumerOffset,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        api.update_consumer_offset_oneway("g", "T", 2, 900)
            .expect("oneway must succeed");
        wait_captured(&captured, 1);
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].code, 15);
        assert_eq!(got[0].get_ext_field("consumerGroup"), Some("g"));
        assert_eq!(got[0].get_ext_field("topic"), Some("T"));
        assert_eq!(got[0].get_ext_field("queueId"), Some("2"));
        assert_eq!(got[0].get_ext_field("commitOffset"), Some("900"));
    }

    /// B8: getMaxOffset / getMinOffset / searchOffsetByTimestamp —— ext `offset`
    /// 回传；缺失 offset → Err；非 SUCCESS → Err。
    /// （Java 857-879 / 908-930 / 832-855 行。）
    #[test]
    fn b8_max_min_search_offsets() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let mk = |offset: Option<&'static str>| {
            let c = Arc::clone(&cloned);
            Arc::new(move |cmd: &RemotingCommand| {
                c.lock().unwrap().push(cmd.clone());
                let mut resp = RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                if let Some(o) = offset {
                    resp.set_ext_field("offset", o);
                }
                resp
            }) as ProcessorFn
        };
        let addr = spawn_fake(vec![
            (RequestCode::GetMaxOffset, mk(Some("1000"))),
            (RequestCode::GetMinOffset, mk(Some("0"))),
            (RequestCode::SearchOffsetByTimestamp, mk(None)),
        ]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        assert_eq!(api.get_max_offset("T", 0).expect("max"), 1000);
        assert_eq!(api.get_min_offset("T", 0).expect("min"), 0);
        assert!(api.search_offset_by_timestamp("T", 0, 1700000000000).is_err());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].code, 30);
        assert_eq!(got[0].get_ext_field("topic"), Some("T"));
        assert_eq!(got[0].get_ext_field("queueId"), Some("0"));
        assert_eq!(got[1].code, 31);
        assert_eq!(got[2].code, 29);
        assert_eq!(
            got[2].get_ext_field("timestamp"),
            Some("1700000000000")
        );
    }

    /// B8: viewMessage —— fake 回单条 encode 体，客户端还原 MessageExt。
    /// （Java `MQClientAPIImpl#viewMessage` 806-830 行；空体/坏体 → Err。）
    #[test]
    fn b8_view_message_round_trip() {
        use std::net::SocketAddrV4;
        let born: SocketAddrV4 = "127.0.0.1:10911".parse().unwrap();
        let ext = MessageExt::new("TopicTest", b"hello-view".to_vec(), born);
        let body = crate::common::message::MessageDecoder::encode(
            &crate::common::message::MessageExtBrokerInner::from_ext(ext),
        );
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::ViewMessageById,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                if cmd.get_ext_field("offset") == Some("-1") {
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    resp.body = Some(b"not-a-message".to_vec());
                    return resp;
                }
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                resp.body = Some(body.clone());
                resp
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let msg = api.view_message(12345).expect("view must succeed");
        assert_eq!(msg.message.topic, "TopicTest");
        assert_eq!(msg.message.body, b"hello-view");
        assert!(api.view_message(-1).is_err(), "坏体须解码失败");
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].code, 33);
        assert_eq!(got[0].get_ext_field("offset"), Some("12345"));
    }

    /// B8: queryMessageByKey —— 头 5 字段 + `_UNIQUE_KEY_QUERY` 附加 ext；
    /// 体透传（Java `queryMessage` 1072-1083 行为异步回调，此处同步返原始体，
    /// 见方法偏差注）。
    #[test]
    fn b8_query_message_round_trip() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::QueryMessage,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                let mut resp = RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                resp.body = Some("{\"indexLastUpdatePhyoffset\":0}".as_bytes().to_vec());
                resp
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let raw = api
            .query_message_by_key("T", "k1", 32, 1000, 2000, true)
            .expect("query must succeed");
        assert_eq!(raw, "{\"indexLastUpdatePhyoffset\":0}".as_bytes());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1);
        let cmd = &got[0];
        assert_eq!(cmd.code, 12);
        assert_eq!(cmd.get_ext_field("topic"), Some("T"));
        assert_eq!(cmd.get_ext_field("key"), Some("k1"));
        assert_eq!(cmd.get_ext_field("maxNum"), Some("32"));
        assert_eq!(cmd.get_ext_field("beginTimestamp"), Some("1000"));
        assert_eq!(cmd.get_ext_field("endTimestamp"), Some("2000"));
        // Java: ext 键为 MixAll.UNIQUE_MSG_QUERY_FLAG 的值 "_UNIQUE_KEY_QUERY"
        // （MixAll.java:80；QueryMessageProcessor 以同值读取）
        assert_eq!(cmd.get_ext_field("_UNIQUE_KEY_QUERY"), Some("true"));
    }

    /// B8: getTopicStatsInfo / getConsumeStats —— 原始 JSON 体透传
    /// （`TopicStatsTable`/`ConsumeStats` 结构体未移植，见方法偏差注）；
    /// consumeStats 无 topic 重载省略 `topic` 键（Java null 字段不进 ext）。
    /// （Java 1175-1195 / 1197-1225 行。）
    #[test]
    fn b8_stats_passthrough() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let c1 = Arc::clone(&captured);
        let c2 = Arc::clone(&captured);
        let addr = spawn_fake(vec![
            (
                RequestCode::GetTopicStatsInfo,
                Arc::new(move |cmd: &RemotingCommand| {
                    c1.lock().unwrap().push(cmd.clone());
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    resp.body = Some("{\"offsetTable\":{}}".as_bytes().to_vec());
                    resp
                }),
            ),
            (
                RequestCode::GetConsumeStats,
                Arc::new(move |cmd: &RemotingCommand| {
                    c2.lock().unwrap().push(cmd.clone());
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    if cmd.get_ext_field("topic").is_some() {
                        resp.body = Some("{\"offsetTable\":{},\"topic\":\"T\"}".as_bytes().to_vec());
                    } else {
                        resp.body = Some("{\"offsetTable\":{}}".as_bytes().to_vec());
                    }
                    resp
                }),
            ),
        ]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let stats = api.get_topic_stats_info("T").expect("stats must succeed");
        assert_eq!(stats, "{\"offsetTable\":{}}".as_bytes());
        let all = api.get_consume_stats("g", None).expect("all must succeed");
        assert_eq!(all, "{\"offsetTable\":{}}".as_bytes());
        let one = api.get_consume_stats("g", Some("T")).expect("one must succeed");
        assert_eq!(one, "{\"offsetTable\":{},\"topic\":\"T\"}".as_bytes());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].code, 202);
        assert_eq!(got[0].get_ext_field("topic"), Some("T"));
        assert_eq!(got[1].code, 208);
        assert_eq!(got[1].get_ext_field("consumerGroup"), Some("g"));
        assert_eq!(got[1].get_ext_field("topic"), None);
        assert_eq!(got[2].get_ext_field("topic"), Some("T"));
    }

    /// B8: createTopic / createSubscriptionGroup —— 8 头字段 + JSON 体；
    /// 非 SUCCESS → Err。
    /// （Java `createTopic` 271-298 行 / `createSubscriptionGroup` 248-269 行。）
    #[test]
    fn b8_create_topic_and_group() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let c1 = Arc::clone(&captured);
        let c2 = Arc::clone(&captured);
        let addr = spawn_fake(vec![
            (
                RequestCode::UpdateAndCreateTopic,
                Arc::new(move |cmd: &RemotingCommand| {
                    c1.lock().unwrap().push(cmd.clone());
                    if cmd.get_ext_field("topic") == Some("BadTopic") {
                        return RemotingCommand::create_response(
                            ResponseCode::NoPermission,
                            cmd.opaque,
                        );
                    }
                    RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
                }),
            ),
            (
                RequestCode::UpdateAndCreateSubscriptionGroup,
                Arc::new(move |cmd: &RemotingCommand| {
                    c2.lock().unwrap().push(cmd.clone());
                    RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
                }),
            ),
        ]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        api.create_topic("TopicTest", "TBW102", 4, 4, 6, "SINGLE_TAG", 0, false)
            .expect("create topic must succeed");
        assert!(api
            .create_topic("BadTopic", "TBW102", 4, 4, 6, "SINGLE_TAG", 0, false)
            .is_err());
        let cfg = "{\"groupName\":\"group-a\",\"consumeEnable\":true}";
        api.create_subscription_group(cfg)
            .expect("create group must succeed");
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 3);
        let create = &got[0];
        assert_eq!(create.code, 17);
        assert_eq!(create.get_ext_field("topic"), Some("TopicTest"));
        assert_eq!(create.get_ext_field("defaultTopic"), Some("TBW102"));
        assert_eq!(create.get_ext_field("readQueueNums"), Some("4"));
        assert_eq!(create.get_ext_field("writeQueueNums"), Some("4"));
        assert_eq!(create.get_ext_field("perm"), Some("6"));
        assert_eq!(create.get_ext_field("topicFilterType"), Some("SINGLE_TAG"));
        assert_eq!(create.get_ext_field("topicSysFlag"), Some("0"));
        assert_eq!(create.get_ext_field("order"), Some("false"));
        let group = &got[2];
        assert_eq!(group.code, 200);
        assert!(group.ext_fields.get("topic").is_none(), "建订阅组无自定义头");
        assert_eq!(group.body.as_deref(), Some(cfg.as_bytes()));
    }

    /// B8 JSON 小件边角：转义对称、未知字段跳过、缺键/非法 → Err。
    #[test]
    fn b8_json_helpers_edge() {
        // 转义往返（含引号/反斜杠/控制符/分隔符原文输出）
        let mqs = vec![MessageQueue {
            topic: "T\"\\\n".to_string(),
            broker_name: "b/é".to_string(),
            queue_id: -1,
        }];
        let body = encode_lock_batch_body("g", "c", &mqs);
        let back = parse_mq_array(&body, "mqSet").expect("round trip must succeed");
        assert_eq!(back, mqs);
        // 未知字段跳过 + 空白/键序容忍
        let with_extra =
            " { \"other\" : [1,{\"a\":null}], \"lockOKMQSet\" : [ { \"queueId\" : 7 , \"extra\" : true , \"topic\" : \"T\" , \"brokerName\" : \"b\" } ] } ";
        let got = parse_mq_array(with_extra.as_bytes(), "lockOKMQSet").expect("tolerant parse");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].queue_id, 7);
        // 缺键 → Err
        assert!(parse_json_string_array(b"{\"other\":[]}", "consumerIdList").is_err());
        assert!(parse_mq_array(b"{\"mqSet\":[]}", "lockOKMQSet").is_err());
        // 非法 JSON → Err
        assert!(parse_json_string_array(b"{oops", "consumerIdList").is_err());
        assert!(parse_mq_array(b"{\"mqSet\":[{\"topic\":1}]}", "mqSet").is_err());
    }
}
