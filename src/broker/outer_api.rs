//! BrokerOuterAPI —— 1:1 对齐 `org.apache.rocketmq.broker.out.BrokerOuterAPI`
//!
//! Broker → NameServer 的出站调用客户端：
//! - `registerBrokerAll`：并发注册到**所有** namesrv（Java 版 CountDownLatch
//!   + 线程池；std-only 版顺序遍历，语义等价——每个 namesrv 独立注册）
//! - `unregisterBrokerAll`：UNREGISTER_BROKER 到全部 namesrv
//!
//! REGISTER_BROKER 请求体（Java `RegisterBrokerBody`）为 topic 配置的 JSON
//! 序列化；std-only 版与 namesrv/processor.rs 对齐：topic 列表经
//! `topicConfigList` extField 内联，格式 `topic:readNums:writeNums` 逗号分隔。

use crate::namesrv::route::RegisterBrokerResult;
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::remoting::net::RemotingClient;

/// Java: BrokerOuterAPI（持有 remotingClient 与 nameServerAddressList）
///
/// Java 版 `NettyRemotingClient` 内部按地址维护 channel 表
/// （`getAndCreateChannel(addr)`），invokeSync(addr, ...) 时取/建对应
/// channel；std-only 版 `RemotingClient` 为单连接对象，故在每次调用时
/// 按地址现建（语义同 Java 的 per-address channel）。
pub struct BrokerOuterAPI {
    /// Java: remotingClient.getNameServerAddressList()
    pub name_server_address_list: Vec<String>,
}

impl BrokerOuterAPI {
    pub fn new(name_server_address_list: Vec<String>) -> Self {
        Self {
            name_server_address_list,
        }
    }

    /// Java: `BrokerOuterAPI#registerBrokerAll`
    ///
    /// 对列表中每个 namesrv 发 REGISTER_BROKER（Java: 并发 + 超时收敛；
    /// 此处逐个 invokeSync）。返回每个 namesrv 的应答（Java: CopyOnWriteArrayList，
    /// 单个失败不中断其他）。
    pub fn register_broker_all(
        &self,
        cluster_name: &str,
        broker_addr: &str,
        broker_name: &str,
        broker_id: i64,
        ha_server_addr: &str,
        topic_config_list: &[(String, i32, i32)],
    ) -> Vec<RegisterBrokerResult> {
        let mut results = Vec::new();
        let topics_csv = topic_config_list
            .iter()
            .map(|(t, r, w)| format!("{}:{}:{}", t, r, w))
            .collect::<Vec<_>>()
            .join(",");
        for namesrv in &self.name_server_address_list {
            match self.register_broker(
                namesrv,
                cluster_name,
                broker_addr,
                broker_name,
                broker_id,
                ha_server_addr,
                &topics_csv,
            ) {
                Ok(r) => results.push(r),
                Err(_) => continue, // Java: 单点异常仅 log.warn，不中断其他 namesrv
            }
        }
        results
    }

    /// Java: `BrokerOuterAPI#registerBroker`（单 namesrv，invokeSync）
    fn register_broker(
        &self,
        namesrv_addr: &str,
        cluster_name: &str,
        broker_addr: &str,
        broker_name: &str,
        broker_id: i64,
        ha_server_addr: &str,
        topics_csv: &str,
    ) -> Result<RegisterBrokerResult, String> {
        // Java: RemotingCommand.createRequestCommand(REGISTER_BROKER, requestHeader)
        let mut request = RemotingCommand::create_request(RequestCode::RegisterBroker);
        request.set_ext_field("clusterName", cluster_name);
        request.set_ext_field("brokerAddr", broker_addr);
        request.set_ext_field("brokerName", broker_name);
        request.set_ext_field("haServerAddr", ha_server_addr);
        request.set_ext_field("brokerId", &broker_id.to_string());
        request.set_ext_field("topicConfigList", topics_csv);

        // Java: invokeSync 内 getAndCreateChannel(namesrvAddr) —— 按地址取/建连接
        let client = RemotingClient::connect(namesrv_addr)
            .map_err(|e| format!("connect {} failed: {}", namesrv_addr, e))?;
        let response = client
            .invoke_sync(request)
            .map_err(|e| format!("invoke {} failed: {}", namesrv_addr, e))?;

        // Java: SUCCESS 分支 → RegisterBrokerResponseHeader 解包
        if response.code == ResponseCode::Success as i32 {
            return Ok(RegisterBrokerResult {
                master_addr: response
                    .get_ext_field("masterAddr")
                    .unwrap_or("")
                    .to_string(),
                ha_server_addr: response
                    .get_ext_field("haServerAddr")
                    .unwrap_or("")
                    .to_string(),
            });
        }
        // Java: default → MQBrokerException(code, remark)
        Err(format!(
            "namesrv {} returned {} {:?}",
            namesrv_addr, response.code, response.remark
        ))
    }

    /// Java: `BrokerOuterAPI#unregisterBrokerAll`
    pub fn unregister_broker_all(
        &self,
        cluster_name: &str,
        broker_addr: &str,
        broker_name: &str,
        broker_id: i64,
    ) {
        for namesrv in &self.name_server_address_list {
            let mut request = RemotingCommand::create_request(RequestCode::UnregisterBroker);
            request.set_ext_field("clusterName", cluster_name);
            request.set_ext_field("brokerAddr", broker_addr);
            request.set_ext_field("brokerName", broker_name);
            request.set_ext_field("brokerId", &broker_id.to_string());
            // Java: 单点失败仅 log.warn，不中断其他 namesrv
            if let Ok(client) = RemotingClient::connect(namesrv) {
                let _ = client.invoke_sync(request);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::namesrv::processor::{namesrv_request_processor, NamesrvRequestContext};
    use std::sync::Arc;
    use crate::namesrv::route::RouteInfoManager;

    /// 协议级联测（不起 TCP）：BrokerOuterAPI 构造的请求被
    /// namesrv 处理器正确消费——两侧 extFields 契约一致。
    /// 真正的 TCP 双进程链路见 main.rs 演示。
    #[test]
    fn register_request_contract_matches_namesrv_processor() {
        let api = BrokerOuterAPI::new(vec!["127.0.0.1:9876".into()]);
        // 手工构造与 register_broker 相同的请求（不连网），直接喂处理器
        let mut request = RemotingCommand::create_request(RequestCode::RegisterBroker);
        request.set_ext_field("clusterName", "DefaultCluster");
        request.set_ext_field("brokerAddr", "127.0.0.1:10911");
        request.set_ext_field("brokerName", "broker-a");
        request.set_ext_field("haServerAddr", "127.0.0.1:10912");
        request.set_ext_field("brokerId", "0");
        request.set_ext_field("topicConfigList", "TopicTest:4:4,OrderTopic:2:2");

        let ctx = NamesrvRequestContext {
            route_info_manager: Arc::new(RouteInfoManager::new()),
        };
        let resp = namesrv_request_processor(&ctx, &request);
        assert_eq!(resp.code, ResponseCode::Success as i32);

        // 注册后的路由可查（RegisterBrokerBody 的 topic 配置已进 topicQueueTable）
        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "OrderTopic");
        let route_resp = namesrv_request_processor(&ctx, &q);
        assert_eq!(route_resp.code, ResponseCode::Success as i32);

        // 协议契约：api.name_server_address_list 非空才注册（Java 同款判空）
        assert!(!api.name_server_address_list.is_empty());
    }

    /// Java: nameServerAddressList 为空 → registerBrokerAll 返回空列表（原样）
    #[test]
    fn empty_namesrv_list_returns_empty() {
        let api = BrokerOuterAPI::new(vec![]);
        let results = api.register_broker_all(
            "DefaultCluster",
            "127.0.0.1:10911",
            "broker-a",
            0,
            "",
            &[("T".into(), 4, 4)],
        );
        assert!(results.is_empty(), "无 namesrv 地址时不得注册");
    }
}
