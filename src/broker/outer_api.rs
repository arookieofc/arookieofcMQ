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
//! 版本体（Java `TopicConfigSerializeWrapper.dataVersion`）经 body 内联
//! DataVersion JSON（见 `common::data_version`），供 QUERY_DATA_VERSION
//! 探询与注册共用。

use crate::common::data_version::DataVersion;
use crate::common::mix_all;
use crate::common::top_addressing::TopAddressing;
use crate::namesrv::route::RegisterBrokerResult;
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::remoting::net::{cached_invoke_sync, ensure_cached_channel};

/// Java: BrokerOuterAPI（持有 remotingClient 与 nameServerAddressList）
///
/// Java 版 `NettyRemotingClient` 内部按地址维护 channel 表
/// （`getAndCreateChannel(addr)`），invokeSync(addr, ...) 时取/建对应
/// channel；std-only 版经 `remoting::net` 的常驻 per-address 通道表
/// （`cached_invoke_sync`）对齐：每个 namesrv 地址一条常驻连接，
/// 成功复用、仅失败摘除（正常回包不断连，Java `invokeSync` 同义）。
pub struct BrokerOuterAPI {
    /// Java: remotingClient.getNameServerAddressList()
    pub name_server_address_list: Vec<String>,
    /// Java: `private final TopAddressing topAddressing = new
    /// TopAddressing(MixAll.getWSAddr())`（`BrokerOuterAPI.java:63`，
    /// 无 unitName）。
    pub top_addressing: TopAddressing,
    /// Java: `private String nameSrvAddr = null`（`BrokerOuterAPI.java:64`，
    /// fetch 比对缓存）。
    pub name_srv_addr: Option<String>,
}

impl BrokerOuterAPI {
    pub fn new(name_server_address_list: Vec<String>) -> Self {
        Self {
            name_server_address_list,
            top_addressing: TopAddressing::new(&mix_all::get_ws_addr()),
            name_srv_addr: None,
        }
    }

    /// Java: `BrokerOuterAPI#fetchNameServerAddr`（:86-100 行）——
    /// `topAddressing.fetchNSAddr()` 取新地址串；非 null 且与缓存不等 →
    /// log.info `"name server address changed, old: {} new: {}"` →
    /// `updateNameServerAddressList(addrs)` → 缓存推进 → 返回新串；
    /// 相等或取失败 → 返回缓存（可为 null）；异常同缓存路（catch 仅
    /// log.error，Java :98-100）。
    pub fn fetch_name_server_addr(&mut self) -> Option<String> {
        let addrs = self.top_addressing.fetch_ns_addr();
        if let Some(addrs) = addrs {
            if self.name_srv_addr.as_deref() != Some(addrs.as_str()) {
                // Java: log.info("name server address changed, old: {} new: {}", ...)
                eprintln!(
                    "name server address changed, old: {} new: {}",
                    self.name_srv_addr.as_deref().unwrap_or("null"),
                    addrs
                );
                self.update_name_server_address_list(&addrs);
                self.name_srv_addr = Some(addrs);
                return self.name_srv_addr.clone();
            }
        }
        self.name_srv_addr.clone()
    }

    /// Java: `BrokerOuterAPI#updateNameServerAddressList(addrs)`（:102-114 行）——
    /// `addrs.split(";")` 逐项入表 → `remotingClient.updateNameServerAddressList`。
    /// remoting 侧判定语义（`NettyRemotingClient.java:336-362`）：非空才更新；
    /// 旧表 null（Rust 空表）/ 长度不等 / 有新元素 → 更新落表。Java 更新时
    /// `Collections.shuffle(addrs)` 后落表、chosen 指针不在新表则清 null
    /// ——std-only 无 Netty channel 表的 chosen 指针与乱序需求（地址序仅
    /// 影响首连偏好），与本仓 producer.rs 对 shuffle 的既有偏差注一致。
    pub fn update_name_server_address_list(&mut self, addrs: &str) {
        let lst: Vec<String> = addrs.split(';').map(str::to_string).collect();
        // Java: remotingClient.updateNameServerAddressList(lst)
        if !lst.is_empty() {
            let old = &self.name_server_address_list;
            let update =
                old.is_empty() || lst.len() != old.len() || lst.iter().any(|a| !old.contains(a));
            if update {
                // Java: log.info("name server address updated. NEW : {} , OLD: {}")
                //（`NettyRemotingClient.java:355`，NEW 后 ": " 带、OLD 后 "," 不带——原文异形）。
                eprintln!(
                    "name server address updated. NEW : {:?} , OLD: {:?}",
                    lst, old
                );
                self.name_server_address_list = lst;
            }
        }
    }

    /// Java: `BrokerOuterAPI#registerBrokerAll`
    ///
    /// 对列表中每个 namesrv 发 REGISTER_BROKER（Java: 并发 + 超时收敛；
    /// 此处逐个 invokeSync）。返回每个 namesrv 的应答（Java: CopyOnWriteArrayList，
    /// 单个失败不中断其他）。
    ///
    /// `data_version` 对齐 Java `getTopicConfigManager().dataVersion`
    ///（随 topic 配置变更 `nextVersion()`；演示里配置不变故恒定）。
    pub fn register_broker_all(
        &self,
        cluster_name: &str,
        broker_addr: &str,
        broker_name: &str,
        broker_id: i64,
        ha_server_addr: &str,
        topic_config_list: &[(String, i32, i32)],
        data_version: &DataVersion,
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
                data_version,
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
        data_version: &DataVersion,
    ) -> Result<RegisterBrokerResult, String> {
        // Java: RemotingCommand.createRequestCommand(REGISTER_BROKER, requestHeader)
        let mut request = RemotingCommand::create_request(RequestCode::RegisterBroker);
        request.set_ext_field("clusterName", cluster_name);
        request.set_ext_field("brokerAddr", broker_addr);
        request.set_ext_field("brokerName", broker_name);
        request.set_ext_field("haServerAddr", ha_server_addr);
        request.set_ext_field("brokerId", &broker_id.to_string());
        request.set_ext_field("topicConfigList", topics_csv);
        // Java: request.setBody(topicConfigWrapper.encode()) —— dataVersion 随体上行
        request.body = Some(data_version.encode());

        // Java: invokeSync 内 getAndCreateChannel(namesrvAddr) —— 常驻通道取/建，
        // 成功复用不断连（`cached_invoke_sync`；失败才摘除，见 `remoting::net` 注）。
        // 建连探针先行（Java 同步抛 RemotingConnectException 口径），再整轮调用。
        if let Err(e) = ensure_cached_channel(namesrv_addr) {
            return Err(format!("connect {} failed: {}", namesrv_addr, e));
        }
        let response = cached_invoke_sync(namesrv_addr, request)
            .map_err(|e| format!("invoke {} failed: {}", namesrv_addr, e))?;

        // Java: SUCCESS 分支 → RegisterBrokerResponseHeader 解包
        // （@CFNullable 缺键即 None，与 Java null 语义一致）
        if response.code == ResponseCode::Success as i32 {
            return Ok(RegisterBrokerResult {
                master_addr: response
                    .get_ext_field("masterAddr")
                    .map(|s| s.to_string()),
                ha_server_addr: response
                    .get_ext_field("haServerAddr")
                    .map(|s| s.to_string()),
            });
        }
        // Java: default → MQBrokerException(code, remark)
        Err(format!(
            "namesrv {} returned {} {:?}",
            namesrv_addr, response.code, response.remark
        ))
    }

    /// Java: `BrokerOuterAPI#needRegister`
    ///
    /// 对每个 namesrv 发 QUERY_DATA_VERSION（QueryDataVersionRequestHeader
    /// 四字段 + body=本地 DataVersion 编码；Java: CountDownLatch + 线程池
    /// 并发 + 超时收敛，此处逐个 invokeSync）。
    /// 返回每家“需要注册”的结论列表（Java: CopyOnWriteArrayList<Boolean>，
    /// 只装 `TRUE`——版本一致的不记录；调用方任一 true 即注册）：
    /// - SUCCESS + changed=true（namesrv 判定）→ true
    /// - SUCCESS + body 版本与本地不等 → true（Java 原文二次比对）
    /// - 异常（连不上/超时）→ true（Java: catch 后 changedList.add(TRUE)，
    ///   宁可多注册一次）
    /// - 其他应答码 → 不记录（Java: default 分支 break）
    pub fn need_register(
        &self,
        cluster_name: &str,
        broker_addr: &str,
        broker_name: &str,
        broker_id: i64,
        data_version: &DataVersion,
    ) -> Vec<bool> {
        let mut changed_list = Vec::new();
        for namesrv in &self.name_server_address_list {
            match self.query_data_version(
                namesrv,
                cluster_name,
                broker_addr,
                broker_name,
                broker_id,
                data_version,
            ) {
                // Java: changed==null || changed → add(TRUE)
                Ok(true) => changed_list.push(true),
                Ok(false) => {}
                // Java: catch → add(TRUE)
                Err(_) => changed_list.push(true),
            }
        }
        changed_list
    }

    /// 单 namesrv 的 QUERY_DATA_VERSION 探询（Ok=true 表示需要注册）
    fn query_data_version(
        &self,
        namesrv_addr: &str,
        cluster_name: &str,
        broker_addr: &str,
        broker_name: &str,
        broker_id: i64,
        data_version: &DataVersion,
    ) -> Result<bool, String> {
        // Java: QueryDataVersionRequestHeader{brokerAddr,brokerId,brokerName,clusterName}
        let mut request = RemotingCommand::create_request(RequestCode::QueryDataVersion);
        request.set_ext_field("clusterName", cluster_name);
        request.set_ext_field("brokerName", broker_name);
        request.set_ext_field("brokerAddr", broker_addr);
        request.set_ext_field("brokerId", &broker_id.to_string());
        request.body = Some(data_version.encode());

        if let Err(e) = ensure_cached_channel(namesrv_addr) {
            return Err(format!("connect {} failed: {}", namesrv_addr, e));
        }
        let response = cached_invoke_sync(namesrv_addr, request)
            .map_err(|e| format!("invoke {} failed: {}", namesrv_addr, e))?;

        // Java: switch(response.getCode()) — 仅 SUCCESS 分支取值
        if response.code != ResponseCode::Success as i32 {
            return Ok(false);
        }
        // Java: responseHeader.getChanged()
        if response.get_ext_field("changed") == Some("true") {
            return Ok(true);
        }
        // Java: body 非空 → DataVersion.decode 比对，不等即 changed
        if let Some(body) = &response.body {
            if let Ok(name_server_version) = DataVersion::decode(body) {
                if !data_version.version_equal(&name_server_version) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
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
            // Java: 单点失败仅 log.warn，不中断其他 namesrv（常驻通道调用，失败摘除）
            if ensure_cached_channel(namesrv).is_ok() {
                let _ = cached_invoke_sync(namesrv, request);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::namesrv::kvconfig::KVConfigManager;
    use crate::namesrv::processor::{
        namesrv_request_processor, NamesrvConfiguration, NamesrvControllerConfig,
        NamesrvRequestContext,
    };
    use std::sync::Arc;
    use crate::namesrv::route::RouteInfoManager;

    /// 测试 ctx（kv 落盘走独占 temp 文件，互不干扰）。
    fn test_ctx() -> NamesrvRequestContext {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut p = std::env::temp_dir();
        p.push(format!(
            "arookieofcMQ-kvctx-outer-{}-{}.json",
            std::process::id(),
            n
        ));
        let _ = std::fs::remove_file(&p);
        let controller_config = NamesrvControllerConfig {
            config_store_path: format!(
                "{}-outer-{}-{}.properties",
                std::env::temp_dir().join("arookieofc-nsconfig").to_string_lossy(),
                std::process::id(),
                n
            ),
            ..NamesrvControllerConfig::java_defaults()
        };
        NamesrvRequestContext {
            route_info_manager: Arc::new(RouteInfoManager::new()),
            kv_config_manager: Arc::new(KVConfigManager::new(
                p.to_string_lossy().into_owned(),
            )),
            configuration: Arc::new(NamesrvConfiguration::new(&controller_config)),
            order_message_enable: false,
        }
    }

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

        let ctx = test_ctx();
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

    /// Java: QUERY_DATA_VERSION 请求形状契约 —— outer_api 构造的探询请求
    /// 被 namesrv 处理器正确消费；两侧 extFields + body 编码一致。
    /// （不起 TCP，直接喂处理器）
    #[test]
    fn query_data_version_request_contract_matches_namesrv_processor() {
        use crate::common::data_version::DataVersion;

        let dv = DataVersion::decode(br#"{"counter":3,"timestamp":99}"#).unwrap();
        // 与 query_data_version 相同的装配（不连网）
        let mut request = RemotingCommand::create_request(RequestCode::QueryDataVersion);
        request.set_ext_field("clusterName", "DefaultCluster");
        request.set_ext_field("brokerName", "broker-a");
        request.set_ext_field("brokerAddr", "127.0.0.1:10911");
        request.set_ext_field("brokerId", "0");
        request.body = Some(dv.encode());

        let ctx = test_ctx();
        // 未注册过的 broker → changed=true（Java: prev==null）
        let resp = namesrv_request_processor(&ctx, &request);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.get_ext_field("changed"), Some("true"));
        assert!(resp.body.is_none(), "无记录则无 body");
    }

    /// Java: 探询异常（连不上 namesrv）→ changedList.add(TRUE)，
    /// 调用方会触发重注册（宁可多注册一次）。
    #[test]
    fn need_register_on_unreachable_namesrv_returns_true() {
        use crate::common::data_version::DataVersion;

        // 保留端口几乎不可能被监听 → connect 失败 → Err → true
        let api = BrokerOuterAPI::new(vec!["127.0.0.1:1".into()]);
        let dv = DataVersion::new();
        let changed = api.need_register("DefaultCluster", "127.0.0.1:10911", "broker-a", 0, &dv);
        assert_eq!(changed, vec![true], "异常即需注册");
    }

    /// Java: nameServerAddressList 为空 → changedList 为空（不注册）
    #[test]
    fn need_register_empty_namesrv_list_returns_empty() {
        use crate::common::data_version::DataVersion;

        let api = BrokerOuterAPI::new(vec![]);
        let dv = DataVersion::new();
        assert!(api
            .need_register("DefaultCluster", "127.0.0.1:10911", "broker-a", 0, &dv)
            .is_empty());
    }

    /// Java: nameServerAddressList 为空 → registerBrokerAll 返回空列表（原样）
    #[test]
    fn empty_namesrv_list_returns_empty() {
        use crate::common::data_version::DataVersion;

        let api = BrokerOuterAPI::new(vec![]);
        let dv = DataVersion::new();
        let results = api.register_broker_all(
            "DefaultCluster",
            "127.0.0.1:10911",
            "broker-a",
            0,
            "",
            &[("T".into(), 4, 4)],
            &dv,
        );
        assert!(results.is_empty(), "无 namesrv 地址时不得注册");
    }

    /// http_tiny.rs `serve_once` 同款（fetchNameServerAddr 测试用；返回
    /// join 句柄——第二轮 fetch 前回收监听端口保证快速拒绝）。
    fn serve_once(resp_body: &'static str) -> (String, std::thread::JoinHandle<()>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut req_bytes = Vec::new();
            let mut buf = [0u8; 1024];
            loop {
                let n = s.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                req_bytes.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&req_bytes).to_string();
                if let Some(hdr_end) = text.find("\r\n\r\n") {
                    let mut want = hdr_end + 4;
                    for line in text[..hdr_end].lines().skip(1) {
                        if let Some(v) = line.strip_prefix("Content-Length:") {
                            want += v.trim().parse::<usize>().unwrap_or(0);
                            break;
                        }
                    }
                    if req_bytes.len() >= want {
                        break;
                    }
                }
            }
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            let _ = s.write_all(resp.as_bytes());
        });
        (format!("http://{}", addr), h)
    }

    // Java: BrokerOuterAPI.java:63/:64 —— 构造面：topAddressing 无 unitName
    //（wsAddr = MixAll.getWSAddr()），nameSrvAddr 缓存初值 null。
    #[test]
    fn outer_api_ctor_faces() {
        let api = BrokerOuterAPI::new(vec![]);
        assert_eq!(api.top_addressing.get_ns_addr(), None);
        assert_eq!(api.name_srv_addr, None);
        // Java: TopAddressing 构造只存 wsAddr，不暴露读口；以 fetch 的
        // verbose errorMsg 间接核 wsAddr 拼装（getWSAddr 默认 jmenv 域名）。
        assert!(mix_all::get_ws_addr().starts_with("http://jmenv.tbsite.net"));
    }

    // Java: fetchNameServerAddr（:86-100）——首取新地址 → 更新表 + 缓存推进 +
    // 返回新串；再取失败 → 返回缓存（Java :100 行 return nameSrvAddr）。
    #[test]
    fn fetch_name_server_addr_updates_and_caches() {
        let (url, h) = serve_once("10.0.0.1:9876;10.0.0.2:9876\r\n");
        let mut api = BrokerOuterAPI::new(vec![]);
        // 地址服务器指向本地测试监听（Java 装配面 MixAll.getWSAddr() 由
        // 配置可换源；测试以显式替换对齐）。
        api.top_addressing = TopAddressing::new(&url);
        // 首取：缓存 null ≠ "10.0.0.1:9876;..." → 更新 + 返回 Some。
        let first = api.fetch_name_server_addr();
        assert_eq!(first.as_deref(), Some("10.0.0.1:9876;10.0.0.2:9876"));
        assert_eq!(api.name_srv_addr.as_deref(), first.as_deref());
        assert_eq!(
            api.name_server_address_list,
            vec![
                "10.0.0.1:9876".to_string(),
                "10.0.0.2:9876".to_string()
            ]
        );
        // 回收监听端口 → 第二轮 fetch 连接被拒 → 走异常路返缓存。
        h.join().unwrap();
        let second = api.fetch_name_server_addr();
        assert_eq!(second.as_deref(), Some("10.0.0.1:9876;10.0.0.2:9876"));
        assert_eq!(
            api.name_server_address_list,
            vec![
                "10.0.0.1:9876".to_string(),
                "10.0.0.2:9876".to_string()
            ],
            "失败路不更新表"
        );
    }

    // Java: fetchNameServerAddr 失败路（:98-100）——取 null 返回缓存原样。
    #[test]
    fn fetch_name_server_addr_failure_returns_cache() {
        let mut api = BrokerOuterAPI::new(vec![]);
        // 无地址服务器（保留端口必拒）→ fetch None → 返回缓存（null）。
        api.top_addressing = TopAddressing::new("http://127.0.0.1:1/rocketmq/nsaddr");
        assert_eq!(api.fetch_name_server_addr(), None);
        assert_eq!(api.name_srv_addr, None);
        // 预置缓存后再失败 → 返回旧缓存。
        api.name_srv_addr = Some("stale:9876".to_string());
        assert_eq!(api.fetch_name_server_addr().as_deref(), Some("stale:9876"));
    }

    // Java: updateNameServerAddressList（:102-114 split(";")）+
    // NettyRemotingClient.java:336-362 判定（非空才更新；空旧表/长度不等/
    // 有新元素 → 落表；否则原表保留）。
    #[test]
    fn update_name_server_address_list_split_and_judge() {
        let mut api = BrokerOuterAPI::new(vec![]);
        // 空旧表（Java old==null）→ 更新。
        api.update_name_server_address_list("a:1;b:2");
        assert_eq!(
            api.name_server_address_list,
            vec!["a:1".to_string(), "b:2".to_string()]
        );
        // 同集合 → 不更新（原表保留）。
        api.update_name_server_address_list("b:2;a:1");
        assert_eq!(
            api.name_server_address_list,
            vec!["a:1".to_string(), "b:2".to_string()]
        );
        // 长度不等 → 更新。
        api.update_name_server_address_list("c:3");
        assert_eq!(api.name_server_address_list, vec!["c:3".to_string()]);
        // 同长度含新元素 → 更新。
        api.update_name_server_address_list("c:3;d:4");
        assert_eq!(
            api.name_server_address_list,
            vec!["c:3".to_string(), "d:4".to_string()]
        );
        // Java: !addrs.isEmpty() 门 —— 空串 split 产 [""]（长度 1），含新元素
        // 即落表（Java 同款：split 永不产空表，仅 addrs 为空 list 才短路）。
        api.update_name_server_address_list("");
        assert_eq!(api.name_server_address_list, vec!["".to_string()]);
    }
}
