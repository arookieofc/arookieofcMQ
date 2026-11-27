//! namesrv 处理器 —— 1:1 对齐
//! `org.apache.rocketmq.namesrv.processor.DefaultRequestProcessor`
//!
//! 处理两个核心请求：
//! - REGISTER_BROKER(103)：Broker 心跳注册 → RouteInfoManager#registerBroker
//! - GET_ROUTEINFO_BY_TOPIC(105)：Client 拉取 topic 路由 → pickupTopicRouteData
//!
//! Java 版 extFields 经 `decodeCommandCustomHeader` 反射进 RequestHeader 类；
//! std-only 版按同名字段从 extFields 解析。

use std::sync::Arc;

use super::route::{RegisterBrokerResult, RouteInfoManager};
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};

/// 对齐 org.apache.rocketmq.namesrv.processor.DefaultRequestProcessor
/// 持有的 namesrvController.routeInfoManager
pub struct NamesrvRequestContext {
    pub route_info_manager: Arc<RouteInfoManager>,
}

/// Java: DefaultRequestProcessor#processRequest 的分发（节选两分支）
pub fn namesrv_request_processor(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    match RequestCode::from_i32(request.code) {
        Some(RequestCode::RegisterBroker) => register_broker(ctx, request),
        Some(RequestCode::GetTopicRouteInfo) => get_route_info_by_topic(ctx, request),
        Some(RequestCode::UnregisterBroker) => {
            // Java: UNREGISTER_BROKER 分支 —— 本版复用 scan 摘除路径
            let addr = request.get_ext_field("brokerAddr").unwrap_or("");
            if addr.is_empty() {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("brokerAddr is empty".into());
                return resp;
            }
            ctx.route_info_manager.unregister_broker_by_addr(addr);
            RemotingCommand::create_response(ResponseCode::Success, request.opaque)
        }
        Some(RequestCode::GetAllTopicList) => {
            // Java: getAllTopicListFromNameserver ——
            //   body = routeInfoManager.getAllTopicList(); SUCCESS + remark=null
            // Java: TopicList.encode()（JSON {"topicList":[...]}）；
            // std-only 版行格式（每行一个 topic），客户端对称解码
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            let body = ctx.route_info_manager.get_all_topic_list().join("\n");
            resp.body = Some(body.into_bytes());
            resp
        }
        Some(RequestCode::GetTopicsByCluster) => {
            // Java: getTopicsByCluster —— GetTopicsByClusterRequestHeader{cluster}
            let cluster = request.get_ext_field("cluster").unwrap_or("");
            // Java: @CFNotNull 缺 cluster → RemotingCommandException → SYSTEM_ERROR
            if cluster.is_empty() {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("cluster is null".into());
                return resp;
            }
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            let body = ctx.route_info_manager.get_topics_by_cluster(cluster).join("\n");
            resp.body = Some(body.into_bytes());
            resp
        }
        Some(RequestCode::DeleteTopicInNamesrv) => {
            // Java: deleteTopicInNamesrv —— DeleteTopicInNamesrvRequestHeader{topic}
            let topic = request.get_ext_field("topic").unwrap_or("");
            if topic.is_empty() {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("topic is null".into());
                return resp;
            }
            ctx.route_info_manager.delete_topic(topic);
            RemotingCommand::create_response(ResponseCode::Success, request.opaque)
        }
        Some(RequestCode::QueryDataVersion) => query_broker_topic_config(ctx, request),
        _ => {
            // Java 原文 default 分支 return null（协议层转 SYSTEM_ERROR）。
            // 对齐：SystemError + remark 指明不支持的码。
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(format!("request type {} not supported", request.code));
            resp
        }
    }
}

/// Java: `DefaultRequestProcessor#registerBroker`（不带 filterServer 的分支）。
///
/// RegisterBrokerRequestHeader（Java camelCase 字段名）：
/// brokerName / brokerAddr / clusterName / haServerAddr / brokerId / compressed
/// body：topic 配置表（Java JSON 序列化 TopicConfigSerializeWrapper；
/// std-only 版简化为 extFields 内联的 topic 列表，格式 "topic:readNums:writeNums"）
fn register_broker(ctx: &NamesrvRequestContext, request: &RemotingCommand) -> RemotingCommand {
    // Java: @CFNotNull 字段缺失 → SYSTEM_ERROR
    let cluster_name = request.get_ext_field("clusterName").unwrap_or("");
    let broker_addr = request.get_ext_field("brokerAddr").unwrap_or("");
    let broker_name = request.get_ext_field("brokerName").unwrap_or("");
    let ha_server_addr = request.get_ext_field("haServerAddr").unwrap_or("");
    let broker_id: i64 = request
        .get_ext_field("brokerId")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    if cluster_name.is_empty() || broker_addr.is_empty() || broker_name.is_empty() {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("clusterName/brokerAddr/brokerName is null".into());
        return resp;
    }

    // topic 配置：body 为可选的内联列表（Java: TopicConfigSerializeWrapper JSON）
    let mut queues = Vec::new();
    if let Some(topics_csv) = request.get_ext_field("topicConfigList") {
        for entry in topics_csv.split(',') {
            let mut it = entry.split(':');
            if let (Some(topic), Some(read), Some(write)) =
                (it.next(), it.next().and_then(|s| s.parse().ok()), it.next().and_then(|s| s.parse().ok()))
            {
                if !topic.is_empty() {
                    queues.push((topic.to_string(), read, write));
                }
            }
        }
    }

    // Java: request.getBody() != null → TopicConfigSerializeWrapper.decode，
    // 否则空 wrapper（dataVersion counter=0/timestamp=0）
    let data_version = match &request.body {
        Some(body) => match crate::common::data_version::DataVersion::decode(body) {
            Ok(dv) => dv,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(format!("decode topic config version failed: {}", e));
                return resp;
            }
        },
        None => crate::common::data_version::DataVersion::empty(),
    };

    let (_, result): (i64, RegisterBrokerResult) = ctx.route_info_manager.register_broker_with_id(
        cluster_name,
        broker_name,
        broker_id,
        broker_addr,
        ha_server_addr,
        queues,
        data_version,
    );

    // Java: RegisterBrokerResponseHeader —— haServerAddr / masterAddr
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.set_ext_field("haServerAddr", &result.ha_server_addr);
    resp.set_ext_field("masterAddr", &result.master_addr);
    resp
}

/// Java: `DefaultRequestProcessor#queryBrokerTopicConfig`
/// （RequestCode.QUERY_DATA_VERSION=322；BrokerOuterAPI#needRegister 探询）。
///
/// QueryDataVersionRequestHeader（@CFNotNull 全校验）：
/// brokerName / brokerAddr / clusterName / brokerId。
/// body：broker 侧 DataVersion 编码。
///
/// 语义（Java 263-285 行）：
/// changed = isBrokerTopicConfigChanged(brokerAddr, dataVersion)；
/// !changed → updateBrokerInfoUpdateTimestamp（只续心跳）；
/// SUCCESS + body=namesrv 侧版本编码（无记录则无 body）+
/// QueryDataVersionResponseHeader{changed}（extField `changed`）。
fn query_broker_topic_config(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java: decodeCommandCustomHeader(@CFNotNull) —— 缺字段 → SYSTEM_ERROR
    let broker_name = request.get_ext_field("brokerName").unwrap_or("");
    let broker_addr = request.get_ext_field("brokerAddr").unwrap_or("");
    let cluster_name = request.get_ext_field("clusterName").unwrap_or("");
    let broker_id: Option<i64> = request
        .get_ext_field("brokerId")
        .and_then(|s| s.parse().ok());
    if broker_name.is_empty()
        || broker_addr.is_empty()
        || cluster_name.is_empty()
        || broker_id.is_none()
    {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("brokerName/brokerAddr/clusterName/brokerId is null".into());
        return resp;
    }

    // Java: DataVersion.decode(request.getBody())
    let data_version = match &request.body {
        Some(body) => match crate::common::data_version::DataVersion::decode(body) {
            Ok(dv) => dv,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(format!("decode data version failed: {}", e));
                return resp;
            }
        },
        None => crate::common::data_version::DataVersion::empty(),
    };

    let changed = ctx
        .route_info_manager
        .is_broker_topic_config_changed(broker_addr, &data_version);
    if !changed {
        // Java: 版本一致只续心跳，不重建路由
        ctx.route_info_manager
            .update_broker_info_update_timestamp(broker_addr);
    }

    // Java: setRemark(null) + body=namesrv 侧版本（无记录则无 body）
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    if let Some(stored) = ctx.route_info_manager.query_broker_topic_config(broker_addr) {
        resp.body = Some(stored.encode());
    }
    // Java: QueryDataVersionResponseHeader{changed: Boolean @CFNotNull}
    resp.set_ext_field("changed", &changed.to_string());
    resp
}

/// Java: `DefaultRequestProcessor#getRouteInfoByTopic`
///
/// GetRouteInfoRequestHeader: topic。
/// 响应 body 为 TopicRouteData 编码（Java JSON；std-only 版用
/// "\u{1}" 分隔的行格式，字段序对齐 Java encode 顺序）。
fn get_route_info_by_topic(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let topic = request.get_ext_field("topic").unwrap_or("");
    if topic.is_empty() {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("topic is null".into());
        return resp;
    }

    match ctx.route_info_manager.get_route_info(topic) {
        Some(route) => {
            let mut body = String::new();
            // Java: TopicRouteData.encode —— queueDatas 先、brokerDatas 后
            for q in &route.queue_datas {
                body.push_str(&format!(
                    "Q\u{1}{}\u{1}{}\u{1}{}\u{1}{}\u{1}{}\u{1}{}\n",
                    q.broker_name,
                    q.read_queue_nums,
                    q.write_queue_nums,
                    q.perm,
                    q.topic_sys_flag,
                    q.queue_id,
                ));
            }
            for b in &route.broker_datas {
                let addrs: Vec<String> = b
                    .broker_addrs
                    .iter()
                    .map(|(id, a)| format!("{}={}", id, a))
                    .collect();
                body.push_str(&format!(
                    "B\u{1}{}\u{1}{}\u{1}{}\n",
                    b.cluster,
                    b.broker_name,
                    addrs.join(","),
                ));
            }
            let mut resp =
                RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.body = Some(body.into_bytes());
            resp
        }
        None => {
            // Java: TOPIC_NOT_EXIST + "No topic route info in name server..."
            let mut resp =
                RemotingCommand::create_response(ResponseCode::TopicNotExist, request.opaque);
            resp.remark = Some(format!(
                "No topic route info in name server for the topic: {}",
                topic
            ));
            resp
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx() -> NamesrvRequestContext {
        NamesrvRequestContext {
            route_info_manager: Arc::new(RouteInfoManager::new()),
        }
    }

    fn register_request(broker_addr: &str, broker_id: i64, topics: &str) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::RegisterBroker);
        req.set_ext_field("clusterName", "DefaultCluster");
        req.set_ext_field("brokerName", "broker-a");
        req.set_ext_field("brokerAddr", broker_addr);
        req.set_ext_field("haServerAddr", "127.0.0.1:10912");
        req.set_ext_field("brokerId", &broker_id.to_string());
        req.set_ext_field("topicConfigList", topics);
        req
    }

    /// Java: master 注册 → SUCCESS + 空 haServerAddr/masterAddr；
/// slave 后续注册 → 回填 master 地址（RegisterBrokerResponseHeader）
    #[test]
    fn register_master_then_slave_over_network() {
        let c = ctx();
        let req = register_request("127.0.0.1:10911", 0, "TopicTest:4:4,OrderTopic:2:2");
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.get_ext_field("haServerAddr"), Some(""));
        assert_eq!(resp.get_ext_field("masterAddr"), Some(""));

        let slave = register_request("127.0.0.1:10921", 1, "");
        let resp2 = namesrv_request_processor(&c, &slave);
        assert_eq!(resp2.code, ResponseCode::Success as i32);
        assert_eq!(resp2.get_ext_field("masterAddr"), Some("127.0.0.1:10911"));
        assert_eq!(resp2.get_ext_field("haServerAddr"), Some("127.0.0.1:10912"));
    }

    /// Java: GET_ROUTEINFO_BY_TOPIC —— 已注册 topic 返回路由体，
/// 未注册返回 TOPIC_NOT_EXIST + remark
    #[test]
    fn get_route_info_over_network() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:8:8"));

        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        let resp = namesrv_request_processor(&c, &q);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let body = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(body.contains("Q\u{1}broker-a\u{1}8\u{1}8"), "QueueData 行: {}", body);
        assert!(body.contains("B\u{1}DefaultCluster\u{1}broker-a"), "BrokerData 行: {}", body);

        let mut q2 = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q2.set_ext_field("topic", "NoSuchTopic");
        let resp2 = namesrv_request_processor(&c, &q2);
        assert_eq!(resp2.code, ResponseCode::TopicNotExist as i32);
        assert!(resp2.remark.unwrap().contains("No topic route info"));
    }

    /// Java: @CFNotNull 校验 —— 缺 brokerName → SYSTEM_ERROR
    #[test]
    fn register_missing_required_field_rejected() {
        let c = ctx();
        let mut req = RemotingCommand::create_request(RequestCode::RegisterBroker);
        req.set_ext_field("clusterName", "DefaultCluster");
        // brokerName / brokerAddr 缺失
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
    }

    /// Java: default 分支 return null → SYSTEM_ERROR + "not supported"
    #[test]
    fn unsupported_code_rejected() {
        let c = ctx();
        let mut req = RemotingCommand::create_request(RequestCode::HeartBeat);
        req.code = 999; // 未定义码
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert!(resp.remark.unwrap().contains("not supported"));
    }

    /// Java: GET_ALL_TOPIC_LIST_FROM_NAMESERVER ——
    /// body=TopicList 编码（此处行格式），恒 SUCCESS + remark=null
    #[test]
    fn get_all_topic_list_over_network() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4,OrderTopic:2:2"));

        let req = RemotingCommand::create_request(RequestCode::GetAllTopicList);
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none(), "Java 原文 setRemark(null)");
        let body = String::from_utf8(resp.body.expect("topic 列表必须带 body")).unwrap();
        let topics: Vec<&str> = body.lines().collect();
        assert_eq!(topics, vec!["OrderTopic", "TopicTest"], "全部 topic: {}", body);
    }

    /// Java: GET_TOPICS_BY_CLUSTER —— cluster 为 @CFNotNull；
    /// 命中返回该集群 broker 注册的 topic 列表
    #[test]
    fn get_topics_by_cluster_over_network() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));
        // 另一集群的 broker
        let mut other = RemotingCommand::create_request(RequestCode::RegisterBroker);
        other.set_ext_field("clusterName", "OtherCluster");
        other.set_ext_field("brokerName", "broker-b");
        other.set_ext_field("brokerAddr", "127.0.0.1:10921");
        other.set_ext_field("brokerId", "0");
        other.set_ext_field("topicConfigList", "BatchTopic:2:2");
        namesrv_request_processor(&c, &other);

        let mut req = RemotingCommand::create_request(RequestCode::GetTopicsByCluster);
        req.set_ext_field("cluster", "DefaultCluster");
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let body = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(body, "TopicTest", "只含 DefaultCluster broker 的 topic: {}", body);

        // 缺 cluster（@CFNotNull）→ SYSTEM_ERROR
        let missing = RemotingCommand::create_request(RequestCode::GetTopicsByCluster);
        let resp2 = namesrv_request_processor(&c, &missing);
        assert_eq!(resp2.code, ResponseCode::SystemError as i32);
    }

    /// Java: QUERY_DATA_VERSION —— 版本一致 changed=false 且续心跳；
    /// 版本推进/未知 broker → changed=true
    #[test]
    fn query_data_version_probe() {
        use crate::common::data_version::DataVersion;

        let c = ctx();
        // 注册时带上版本 body（Java: TopicConfigSerializeWrapper.dataVersion）
        let dv = DataVersion::decode(br#"{"counter":0,"timestamp":100}"#).unwrap();
        let mut reg = register_request("127.0.0.1:10911", 0, "TopicTest:4:4");
        reg.body = Some(dv.encode());
        let r = namesrv_request_processor(&c, &reg);
        assert_eq!(r.code, ResponseCode::Success as i32);

        // 相同版本探询 → changed=false，body 带 namesrv 侧版本
        let mut q = RemotingCommand::create_request(RequestCode::QueryDataVersion);
        q.set_ext_field("clusterName", "DefaultCluster");
        q.set_ext_field("brokerName", "broker-a");
        q.set_ext_field("brokerAddr", "127.0.0.1:10911");
        q.set_ext_field("brokerId", "0");
        q.body = Some(dv.encode());
        let resp = namesrv_request_processor(&c, &q);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.get_ext_field("changed"), Some("false"));
        let stored = DataVersion::decode(&resp.body.expect("须回传 namesrv 侧版本")).unwrap();
        assert_eq!(stored, dv);

        // 推进版本 → changed=true
        dv.next_version();
        let mut q2 = RemotingCommand::create_request(RequestCode::QueryDataVersion);
        q2.set_ext_field("clusterName", "DefaultCluster");
        q2.set_ext_field("brokerName", "broker-a");
        q2.set_ext_field("brokerAddr", "127.0.0.1:10911");
        q2.set_ext_field("brokerId", "0");
        q2.body = Some(dv.encode());
        let resp2 = namesrv_request_processor(&c, &q2);
        assert_eq!(resp2.get_ext_field("changed"), Some("true"));

        // 未知 broker → changed=true 且无 body（Java: prev==null）
        let mut q3 = RemotingCommand::create_request(RequestCode::QueryDataVersion);
        q3.set_ext_field("clusterName", "DefaultCluster");
        q3.set_ext_field("brokerName", "ghost");
        q3.set_ext_field("brokerAddr", "10.9.9.9:10911");
        q3.set_ext_field("brokerId", "0");
        q3.body = Some(dv.encode());
        let resp3 = namesrv_request_processor(&c, &q3);
        assert_eq!(resp3.code, ResponseCode::Success as i32);
        assert_eq!(resp3.get_ext_field("changed"), Some("true"));
        assert!(resp3.body.is_none(), "无记录则无 body");

        // 缺 @CFNotNull 字段 → SYSTEM_ERROR
        let missing = RemotingCommand::create_request(RequestCode::QueryDataVersion);
        let resp4 = namesrv_request_processor(&c, &missing);
        assert_eq!(resp4.code, ResponseCode::SystemError as i32);
    }

    /// Java: DELETE_TOPIC_IN_NAMESRV —— 删路由后 GET_ROUTEINFO_BY_TOPIC
    /// 返回 TOPIC_NOT_EXIST；删除恒 SUCCESS
    #[test]
    fn delete_topic_in_namesrv_over_network() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));

        let mut req = RemotingCommand::create_request(RequestCode::DeleteTopicInNamesrv);
        req.set_ext_field("topic", "TopicTest");
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);

        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        let resp2 = namesrv_request_processor(&c, &q);
        assert_eq!(resp2.code, ResponseCode::TopicNotExist as i32);

        // 缺 topic（@CFNotNull）→ SYSTEM_ERROR
        let missing = RemotingCommand::create_request(RequestCode::DeleteTopicInNamesrv);
        let resp3 = namesrv_request_processor(&c, &missing);
        assert_eq!(resp3.code, ResponseCode::SystemError as i32);
    }
}
