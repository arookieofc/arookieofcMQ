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
use crate::namesrv::route::TopicRouteData;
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
    /// Java body 为 JSON `{"topicList":[...]}`；std-only 版解
    /// namesrv::processor 的行格式（每行一个 topic）。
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
            Some(body) => {
                let text = String::from_utf8_lossy(&body);
                Ok(text
                    .lines()
                    .map(|l| l.trim())
                    .filter(|l| !l.is_empty())
                    .map(|l| l.to_string())
                    .collect())
            }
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
            Some(body) => {
                let text = String::from_utf8_lossy(&body);
                Ok(text
                    .lines()
                    .map(|l| l.trim())
                    .filter(|l| !l.is_empty())
                    .map(|l| l.to_string())
                    .collect())
            }
            None => Err(format!(
                "get topics by cluster failed, code={}, remark={:?}",
                response.code, response.remark
            )),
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
    use crate::remoting::net::RemotingServer;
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
    /// 处理器编码的行格式 body 可被客户端侧对称还原（Java: TopicList.decode）。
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

    /// 与 MQClientAPIImpl#get_topic_list_from_name_server 的行解析同构
    fn parse_topic_list_body(body: &[u8]) -> Vec<String> {
        String::from_utf8_lossy(body)
            .lines()
            .map(|l| l.trim())
            .filter(|l| !l.is_empty())
            .map(|l| l.to_string())
            .collect()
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
}
