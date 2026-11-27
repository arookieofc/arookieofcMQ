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

use super::kvconfig::KVConfigManager;
use super::route::{RegisterBrokerResult, RouteInfoManager};
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};

/// 对齐 org.apache.rocketmq.namesrv.processor.DefaultRequestProcessor
/// 持有的 namesrvController.routeInfoManager + kvConfigManager
pub struct NamesrvRequestContext {
    pub route_info_manager: Arc<RouteInfoManager>,
    /// Java: namesrvController.getKvConfigManager()
    pub kv_config_manager: Arc<KVConfigManager>,
}

/// Java: DefaultRequestProcessor#processRequest 的分发（节选两分支）
pub fn namesrv_request_processor(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    match RequestCode::from_i32(request.code) {
        Some(RequestCode::PutKvConfig) => put_kv_config(ctx, request),
        Some(RequestCode::GetKvConfig) => get_kv_config(ctx, request),
        Some(RequestCode::DeleteKvConfig) => delete_kv_config(ctx, request),
        Some(RequestCode::GetKvListByNamespace) => get_kv_list_by_namespace(ctx, request),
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

/// Java: `DefaultRequestProcessor#putKVConfig`（141-161 行）。
///
/// PutKVConfigRequestHeader 三字段均为 @CFNotNull（namespace/key/value）；
/// 方法体内仅校验 namespace/key（147-151 行）→
/// SYSTEM_ERROR + remark "namespace or key is null"。
/// value 缺失时 Java 侧经 RemotingCommand decode 留 null（throw 在 try 内、
/// catch 吞掉，RemotingCommand.java 253-256/281-283），`kvTable.put(key,null)`
/// 直存；ext 缺字段 = None（Java null），与显式空串严格区分。
fn put_kv_config(ctx: &NamesrvRequestContext, request: &RemotingCommand) -> RemotingCommand {
    // Java 147 行：`requestHeader.getNamespace() == null || requestHeader.getKey() == null`
    // （判 null 而非判空；ext 缺失 = null → 拒绝，显式空串 = 合法值 → 放行）
    let namespace = request.get_ext_field("namespace");
    let key = request.get_ext_field("key");
    if namespace.is_none() || key.is_none() {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("namespace or key is null".into());
        return resp;
    }
    // Java 152-156 行：value 不校验，None 即 null 直存
    let value = request.get_ext_field("value");
    ctx.kv_config_manager
        .put_kv_config(namespace.unwrap(), key.unwrap(), value);
    // Java 158-159 行：SUCCESS + remark null（remark 保持 None）
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// Java: `DefaultRequestProcessor#getKVConfig`（163-185 行）。
///
/// GetKVConfigRequestHeader{namespace, key}（@CFNotNull 由框架层
/// decodeCommandCustomHeader 校验，方法体内无空检查，直查 manager）。
/// 缺 ext = Java null（decode 留 null，见 put 注释）：`configTable.get(null)`
/// 缺失 → QUERY_NOT_FOUND；remark 按 Java null 拼接还原为 "null"。
/// 命中 → GetKVConfigResponseHeader.value（ext 名 "value"，@CFNullable）
/// + SUCCESS + remark null（175-180 行）；
/// 未命中（含存值 null）→ QUERY_NOT_FOUND(22) + remark
/// "No config item, Namespace: {ns} Key: {key}"（182-184 行）。
fn get_kv_config(ctx: &NamesrvRequestContext, request: &RemotingCommand) -> RemotingCommand {
    let namespace = request.get_ext_field("namespace");
    let key = request.get_ext_field("key");
    match ctx.kv_config_manager.get_kv_config(namespace, key) {
        Some(value) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.set_ext_field("value", &value);
            resp
        }
        None => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::QueryNotFound, request.opaque);
            resp.remark = Some(format!(
                "No config item, Namespace: {} Key: {}",
                namespace.unwrap_or("null"),
                key.unwrap_or("null")
            ));
            resp
        }
    }
}

/// Java: `DefaultRequestProcessor#deleteKVConfig`（187-201 行）——
/// DeleteKVConfigRequestHeader{namespace, key}（@CFNotNull 框架层校验，
/// 方法体内无空检查，直传 manager，null 照传）；恒 SUCCESS + remark null
/// （198-199 行；manager 内 persist 照跑，131 行）。
fn delete_kv_config(ctx: &NamesrvRequestContext, request: &RemotingCommand) -> RemotingCommand {
    let namespace = request.get_ext_field("namespace");
    let key = request.get_ext_field("key");
    ctx.kv_config_manager.delete_kv_config(namespace, key);
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// Java: `DefaultRequestProcessor#getKVListByNamespace`（451-469 行）——
/// GetKVListByNamespaceRequestHeader{namespace}；缺 ext = null 直传，
/// 命中 → body=KVTable.encode() 原始字节（460 行，变量名 jsonValue）+
/// SUCCESS + remark null；未命中 → QUERY_NOT_FOUND +
/// remark "No config item, Namespace: {ns}"（466-468 行，null 拼为 "null"）。
fn get_kv_list_by_namespace(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let namespace = request.get_ext_field("namespace");
    match ctx.kv_config_manager.get_kv_list_by_namespace(namespace) {
        Some(json_value) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.body = Some(json_value);
            resp
        }
        None => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::QueryNotFound, request.opaque);
            resp.remark = Some(format!(
                "No config item, Namespace: {}",
                namespace.unwrap_or("null")
            ));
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
        // 每个 ctx 独占落盘文件（put/delete 写后落盘；temp 目录，互不干扰）
        static CTX_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = CTX_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut p = std::env::temp_dir();
        p.push(format!(
            "arookieofcMQ-kvctx-{}-{}.json",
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

    /// Java: PUT_KV_CONFIG —— 命中 SUCCESS + remark null；
    /// 缺 namespace/key（@CFNotNull）→ SYSTEM_ERROR + "namespace or key is null"；
    /// 缺 value 即 null 直存（put 本体仍 SUCCESS）。
    /// 显式空串 namespace/key 合法（判 null 而非判空）。
    #[test]
    fn put_kv_config_over_network() {
        let c = ctx();
        let mut req = RemotingCommand::create_request(RequestCode::PutKvConfig);
        req.set_ext_field("namespace", "NS_ORDER");
        req.set_ext_field("key", "TopicTest");
        req.set_ext_field("value", "broker-a:1");
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none(), "Java 原文 setRemark(null)");

        // 缺 namespace → SYSTEM_ERROR
        let mut bad = RemotingCommand::create_request(RequestCode::PutKvConfig);
        bad.set_ext_field("key", "k");
        bad.set_ext_field("value", "v");
        let resp2 = namesrv_request_processor(&c, &bad);
        assert_eq!(resp2.code, ResponseCode::SystemError as i32);
        assert_eq!(resp2.remark.as_deref(), Some("namespace or key is null"));

        // 缺 key → SYSTEM_ERROR
        let mut bad2 = RemotingCommand::create_request(RequestCode::PutKvConfig);
        bad2.set_ext_field("namespace", "NS");
        bad2.set_ext_field("value", "v");
        let resp3 = namesrv_request_processor(&c, &bad2);
        assert_eq!(resp3.code, ResponseCode::SystemError as i32);
        assert_eq!(resp3.remark.as_deref(), Some("namespace or key is null"));

        // 缺 value → null 直存，本体仍 SUCCESS；后续 GET 取到 null → QUERY_NOT_FOUND
        let mut noval = RemotingCommand::create_request(RequestCode::PutKvConfig);
        noval.set_ext_field("namespace", "NS_NULL");
        noval.set_ext_field("key", "k");
        let resp4 = namesrv_request_processor(&c, &noval);
        assert_eq!(resp4.code, ResponseCode::Success as i32);
        assert!(resp4.remark.is_none());
        let mut getnull = RemotingCommand::create_request(RequestCode::GetKvConfig);
        getnull.set_ext_field("namespace", "NS_NULL");
        getnull.set_ext_field("key", "k");
        let resp5 = namesrv_request_processor(&c, &getnull);
        assert_eq!(resp5.code, ResponseCode::QueryNotFound as i32);

        // 显式空串 namespace 合法 → SUCCESS（与缺字段 null 严格区分）
        let mut empty_ns = RemotingCommand::create_request(RequestCode::PutKvConfig);
        empty_ns.set_ext_field("namespace", "");
        empty_ns.set_ext_field("key", "k");
        empty_ns.set_ext_field("value", "v");
        assert_eq!(
            namesrv_request_processor(&c, &empty_ns).code,
            ResponseCode::Success as i32
        );
    }

    /// Java: GET_KV_CONFIG —— 命中经 ext `value` 回传 + SUCCESS；
    /// 未命中 → QUERY_NOT_FOUND(22) + "No config item, Namespace: {ns} Key: {key}"；
    /// 缺 ext = null，remark 按 Java null 拼接还原为 "null"。
    #[test]
    fn get_kv_config_over_network() {
        let c = ctx();
        let mut put = RemotingCommand::create_request(RequestCode::PutKvConfig);
        put.set_ext_field("namespace", "NS_ORDER");
        put.set_ext_field("key", "TopicTest");
        put.set_ext_field("value", "broker-a:1");
        assert_eq!(namesrv_request_processor(&c, &put).code, ResponseCode::Success as i32);

        let mut get = RemotingCommand::create_request(RequestCode::GetKvConfig);
        get.set_ext_field("namespace", "NS_ORDER");
        get.set_ext_field("key", "TopicTest");
        let resp = namesrv_request_processor(&c, &get);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none(), "Java 原文 setRemark(null)");
        assert_eq!(resp.get_ext_field("value"), Some("broker-a:1"));

        // 未命中 → QUERY_NOT_FOUND
        let mut miss = RemotingCommand::create_request(RequestCode::GetKvConfig);
        miss.set_ext_field("namespace", "NS_ORDER");
        miss.set_ext_field("key", "NoSuchKey");
        let resp2 = namesrv_request_processor(&c, &miss);
        assert_eq!(resp2.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp2.remark.as_deref(),
            Some("No config item, Namespace: NS_ORDER Key: NoSuchKey")
        );
        assert!(resp2.body.is_none());

        // 缺 namespace/key → null 查不到 → QUERY_NOT_FOUND，remark 拼 "null"
        let miss2 = RemotingCommand::create_request(RequestCode::GetKvConfig);
        let resp3 = namesrv_request_processor(&c, &miss2);
        assert_eq!(resp3.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp3.remark.as_deref(),
            Some("No config item, Namespace: null Key: null")
        );
    }

    /// Java: DELETE_KV_CONFIG —— 无空检查，恒 SUCCESS + remark null；
    /// 删后 GET 转 QUERY_NOT_FOUND；删不存在的 key 同样 SUCCESS
    #[test]
    fn delete_kv_config_over_network() {
        let c = ctx();
        let mut put = RemotingCommand::create_request(RequestCode::PutKvConfig);
        put.set_ext_field("namespace", "NS");
        put.set_ext_field("key", "k");
        put.set_ext_field("value", "v");
        namesrv_request_processor(&c, &put);

        let mut del = RemotingCommand::create_request(RequestCode::DeleteKvConfig);
        del.set_ext_field("namespace", "NS");
        del.set_ext_field("key", "k");
        let resp = namesrv_request_processor(&c, &del);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none(), "Java 原文 setRemark(null)");

        // 删后读 → QUERY_NOT_FOUND
        let mut get = RemotingCommand::create_request(RequestCode::GetKvConfig);
        get.set_ext_field("namespace", "NS");
        get.set_ext_field("key", "k");
        assert_eq!(
            namesrv_request_processor(&c, &get).code,
            ResponseCode::QueryNotFound as i32
        );

        // 删不存在的 key → 仍 SUCCESS（Java 无检查直落 persist）
        let mut del2 = RemotingCommand::create_request(RequestCode::DeleteKvConfig);
        del2.set_ext_field("namespace", "NoNS");
        del2.set_ext_field("key", "nokey");
        let resp2 = namesrv_request_processor(&c, &del2);
        assert_eq!(resp2.code, ResponseCode::Success as i32);
        assert!(resp2.remark.is_none());

        // 缺字段 null 照传 → 恒 SUCCESS + remark null
        let del3 = RemotingCommand::create_request(RequestCode::DeleteKvConfig);
        let resp3 = namesrv_request_processor(&c, &del3);
        assert_eq!(resp3.code, ResponseCode::Success as i32);
        assert!(resp3.remark.is_none());
    }

    /// Java: GET_KVLIST_BY_NAMESPACE —— 命中 body=KVTable.encode() + SUCCESS；
    /// 未命中 → QUERY_NOT_FOUND + "No config item, Namespace: {ns}"；
    /// 缺 namespace = null → "No config item, Namespace: null"。
    #[test]
    fn get_kv_list_by_namespace_over_network() {
        use crate::namesrv::kvconfig::decode_kv_table;

        let c = ctx();
        for (k, v) in [("k1", "v1"), ("k2", "v2")] {
            let mut put = RemotingCommand::create_request(RequestCode::PutKvConfig);
            put.set_ext_field("namespace", "NS");
            put.set_ext_field("key", k);
            put.set_ext_field("value", v);
            namesrv_request_processor(&c, &put);
        }

        let mut list = RemotingCommand::create_request(RequestCode::GetKvListByNamespace);
        list.set_ext_field("namespace", "NS");
        let resp = namesrv_request_processor(&c, &list);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none(), "Java 原文 setRemark(null)");
        let table = decode_kv_table(&resp.body.expect("命中必须带 body")).unwrap();
        assert_eq!(table.len(), 2);
        assert_eq!(table.get("k1").and_then(|v| v.as_deref()), Some("v1"));
        assert_eq!(table.get("k2").and_then(|v| v.as_deref()), Some("v2"));

        // 未命中 → QUERY_NOT_FOUND
        let mut miss = RemotingCommand::create_request(RequestCode::GetKvListByNamespace);
        miss.set_ext_field("namespace", "NoNS");
        let resp2 = namesrv_request_processor(&c, &miss);
        assert_eq!(resp2.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp2.remark.as_deref(),
            Some("No config item, Namespace: NoNS")
        );
        assert!(resp2.body.is_none());

        // 缺 namespace = null → QUERY_NOT_FOUND + "Namespace: null"
        let miss2 = RemotingCommand::create_request(RequestCode::GetKvListByNamespace);
        let resp3 = namesrv_request_processor(&c, &miss2);
        assert_eq!(resp3.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp3.remark.as_deref(),
            Some("No config item, Namespace: null")
        );
    }
}
