//! namesrv 处理器 —— 1:1 对齐
//! `org.apache.rocketmq.namesrv.processor.DefaultRequestProcessor`
//!
//! 处理请求（Java 84-133 行分发）：
//! - REGISTER_BROKER(103)：版本分叉（`MQVersion.V3_0_11`）→
//!   新版 `registerBrokerWithFilterServer` / 旧版 `registerBroker`
//! - GET_ROUTEINFO_BY_TOPIC(105)：`pickupTopicRouteData` → TopicRouteData JSON
//! - GET_BROKER_CLUSTER_INFO(106)：ClusterInfo JSON
//! - WIPE/ADD_WRITE_PERM_OF_BROKER(205/327)：摘/加写权限 + 计数回执
//! - SYSTEM_TOPIC_LIST(304)/UNIT_TOPIC_LIST(311)/HAS_UNIT_SUB(312)/HAS_UNIT_SUB_UNUNIT(313)
//! - KV 三件套(100/101/102/219)与集群/全量/删 topic、QUERY_DATA_VERSION(322)
//!
//! Java 版 extFields 经 `decodeCommandCustomHeader` 反射进 RequestHeader 类；
//! std-only 版按同名字段从 extFields 解析。

use std::sync::Arc;

use super::kvconfig::KVConfigManager;
use super::route::{
    RouteInfoManager, TopicConfigEntry, TopicList, TopicRouteData, json_decode_string_array,
    json_find_value, json_parse_i32, json_split_kv_pair, json_split_top_level,
    json_strip_object, json_unescape,
};
use crate::namesrv::route::RegisterBrokerResult;
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};

/// Java: `NamesrvUtil.NAMESPACE_ORDER_TOPIC_CONFIG`（`"ORDER_TOPIC_CONFIG"`）——
/// 注册应答 body（`getKVListByNamespace`）与路由 orderTopicConf 回填的命名空间。
const ORDER_TOPIC_CONFIG_NAMESPACE: &str = "ORDER_TOPIC_CONFIG";

/// Java: `MQVersion.Version.V3_0_11` 的序数（`DefaultRequestProcessor#processRequest`
/// 93-99 行：`value2Version(version).ordinal() >= V3_0_11.ordinal()` 即走
/// `registerBrokerWithFilterServer`，否则走旧版 `registerBroker`）。
/// std-only 无 MQVersion 枚举表：4.9.2 枚举按 SNAPSHOT+正式成对排列，
/// V3_0_11 序数为 28（偏差见 deviations：若上游枚举增删条目需同步此阈值）。
const MQ_VERSION_V3_0_11_ORDINAL: i32 = 28;

/// Java: `NamesrvController#initialize` 87-93 行 ——
/// `scanNotActiveBroker` 调度：首跑延迟 5s、周期 10s（TimeUnit.SECONDS）。
pub const NAMESRV_SCAN_NOT_ACTIVE_INITIAL_DELAY_MILLIS: u64 = 5_000;
/// Java: `NamesrvController#initialize` 87-93 行 —— 扫描周期 10s。
pub const NAMESRV_SCAN_NOT_ACTIVE_INTERVAL_MILLIS: u64 = 10_000;
/// Java: `NamesrvController#initialize` 95-101 行 ——
/// `kvConfigManager.printAllPeriodically` 调度：首跑延迟 1min（TimeUnit.MINUTES）。
pub const NAMESRV_PRINT_KV_INITIAL_DELAY_MILLIS: u64 = 60_000;
/// Java: `NamesrvController#initialize` 95-101 行 —— KV 全量打印周期 10min。
pub const NAMESRV_PRINT_KV_INTERVAL_MILLIS: u64 = 600_000;

/// 后台调度参数（Java `ScheduledExecutorService.scheduleAtFixedRate` 的
/// initialDelay + period；单测用短周期构造，线上取 `java_defaults`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamesrvSchedulerConfig {
    pub scan_initial_delay_millis: u64,
    pub scan_interval_millis: u64,
    pub print_kv_initial_delay_millis: u64,
    pub print_kv_interval_millis: u64,
}

impl NamesrvSchedulerConfig {
    /// Java `NamesrvController#initialize` 默认值（87-101 行）。
    pub fn java_defaults() -> Self {
        Self {
            scan_initial_delay_millis: NAMESRV_SCAN_NOT_ACTIVE_INITIAL_DELAY_MILLIS,
            scan_interval_millis: NAMESRV_SCAN_NOT_ACTIVE_INTERVAL_MILLIS,
            print_kv_initial_delay_millis: NAMESRV_PRINT_KV_INITIAL_DELAY_MILLIS,
            print_kv_interval_millis: NAMESRV_PRINT_KV_INTERVAL_MILLIS,
        }
    }
}

/// Java: `NamesrvController#scheduledExecutorService`（+ `shutdown` 时
/// `scheduledExecutorService.shutdown()`）的 std-only 对等句柄 ——
/// 两条后台线程（路由过期扫描 / KV 全量打印）的启停。
pub struct NamesrvSchedulersHandle {
    stopped: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handles: std::sync::Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl NamesrvSchedulersHandle {
    /// Java: `NamesrvController#shutdown`（`scheduledExecutorService.shutdown()`
    /// + `kvConfigManager.persist()` 在别处）对等 —— 置停并 join 全部线程
    ///（幂等：重复调用直接返回）。
    pub fn shutdown(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Ok(mut guard) = self.handles.lock() {
            for handle in guard.drain(..) {
                let _ = handle.join();
            }
        }
    }

    /// 调度线程是否仍在运行（未 shutdown）
    pub fn is_running(&self) -> bool {
        !self.stopped.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// 切片睡眠（100ms 一片，片间检查 stopped；保证 shutdown 及时生效）。
fn namesrv_sleep_sliced(stopped: &std::sync::atomic::AtomicBool, total_millis: u64) {
    const SLICE_MILLIS: u64 = 100;
    let mut remaining = total_millis;
    while remaining > 0 && !stopped.load(std::sync::atomic::Ordering::SeqCst) {
        let slice = remaining.min(SLICE_MILLIS);
        std::thread::sleep(std::time::Duration::from_millis(slice));
        remaining -= slice;
    }
}

/// 按 fixed-rate 语义起一条后台线程：首跑延迟 `initial` 后执行，
/// 之后每 `interval` 执行一次（Java `scheduleAtFixedRate` 对等；
/// 睡眠切片化，shutdown 及时生效）。
fn spawn_namesrv_periodic_task(
    stopped: std::sync::Arc<std::sync::atomic::AtomicBool>,
    name: &str,
    initial_delay_millis: u64,
    interval_millis: u64,
    mut task: impl FnMut() + Send + 'static,
) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name(name.to_string())
        .spawn(move || {
            namesrv_sleep_sliced(&stopped, initial_delay_millis);
            while !stopped.load(std::sync::atomic::Ordering::SeqCst) {
                task();
                namesrv_sleep_sliced(&stopped, interval_millis);
            }
        })
        .expect("namesrv scheduler thread spawn")
}

/// Java: `NamesrvController#initialize` 87-101 行的后台调度 ——
/// 路由过期扫描（首跑 5s、周期 10s）+ KV 全量打印（首跑 1min、周期 10min）。
///
/// `ctx` 的两个 manager 须为外部持有的共享实例（Arc clone 进线程）；
/// 线程内串行调用 `scan_not_active_broker` / `print_all_periodically`。
/// 返回句柄以 `shutdown` 停止（Java `scheduledExecutorService.shutdown()` 对等）。
pub fn start_namesrv_schedulers(ctx: &NamesrvRequestContext) -> NamesrvSchedulersHandle {
    start_namesrv_schedulers_with_config(
        std::sync::Arc::clone(&ctx.route_info_manager),
        std::sync::Arc::clone(&ctx.kv_config_manager),
        NamesrvSchedulerConfig::java_defaults(),
    )
}

/// `start_namesrv_schedulers` 的可配周期版（单测用短周期驱动；
/// 行为与 Java 默认值版一致，仅 initial/interval 不同）。
pub fn start_namesrv_schedulers_with_config(
    route_info_manager: Arc<RouteInfoManager>,
    kv_config_manager: Arc<KVConfigManager>,
    config: NamesrvSchedulerConfig,
) -> NamesrvSchedulersHandle {
    let stopped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut handles = Vec::with_capacity(2);
    // Java 87-93 行：scanNotActiveBroker
    handles.push(spawn_namesrv_periodic_task(
        std::sync::Arc::clone(&stopped),
        "NamesrvScanNotActiveBroker",
        config.scan_initial_delay_millis,
        config.scan_interval_millis,
        move || {
            route_info_manager.scan_not_active_broker();
        },
    ));
    // Java 95-101 行：kvConfigManager.printAllPeriodically
    handles.push(spawn_namesrv_periodic_task(
        std::sync::Arc::clone(&stopped),
        "NamesrvPrintAllPeriodically",
        config.print_kv_initial_delay_millis,
        config.print_kv_interval_millis,
        move || {
            kv_config_manager.print_all_periodically();
        },
    ));
    NamesrvSchedulersHandle {
        stopped,
        handles: std::sync::Mutex::new(handles),
    }
}

/// 对齐 org.apache.rocketmq.namesrv.processor.DefaultRequestProcessor
/// 持有的 namesrvController.routeInfoManager + kvConfigManager
pub struct NamesrvRequestContext {
    pub route_info_manager: Arc<RouteInfoManager>,
    /// Java: namesrvController.getKvConfigManager()
    pub kv_config_manager: Arc<KVConfigManager>,
}

/// Java: DefaultRequestProcessor#processRequest 的分发（84-133 行）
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
        Some(RequestCode::GetBrokerClusterInfo) => get_broker_cluster_info(ctx, request),
        Some(RequestCode::WipeWritePermOfBroker) => wipe_write_perm_of_broker(ctx, request),
        Some(RequestCode::AddWritePermOfBroker) => add_write_perm_of_broker(ctx, request),
        Some(RequestCode::GetSystemTopicListFromNs) => get_system_topic_list(ctx, request),
        Some(RequestCode::GetUnitTopicList) => get_unit_topic_list(ctx, request),
        Some(RequestCode::GetHasUnitSubTopicList) => get_has_unit_sub_topic_list(ctx, request),
        Some(RequestCode::GetHasUnitSubUnunitTopicList) => {
            get_has_unit_sub_ununit_topic_list(ctx, request)
        }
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
            // Java: getAllTopicListFromNameserver（427-436 行）——
            //   body = routeInfoManager.getAllTopicList()（TopicList.encode JSON）；
            //   SUCCESS + remark=null
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.body = Some(
                TopicList {
                    topic_list: ctx.route_info_manager.get_all_topic_list(),
                    broker_addr: String::new(),
                }
                .encode(),
            );
            resp
        }
        Some(RequestCode::GetTopicsByCluster) => {
            // Java: getTopicsByCluster（471-483 行）——
            // GetTopicsByClusterRequestHeader{cluster}；body=TopicList.encode JSON
            let cluster = request.get_ext_field("cluster").unwrap_or("");
            // Java: @CFNotNull 缺 cluster → RemotingCommandException → SYSTEM_ERROR
            if cluster.is_empty() {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("cluster is null".into());
                return resp;
            }
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.body = Some(
                TopicList {
                    topic_list: ctx.route_info_manager.get_topics_by_cluster(cluster),
                    broker_addr: String::new(),
                }
                .encode(),
            );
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

/// Java: `DefaultRequestProcessor#processRequest` 93-99 行版本分叉 ——
/// `MQVersion.value2Version(version).ordinal() >= V3_0_11.ordinal()` 走
/// `registerBrokerWithFilterServer`（203-248 行），否则走旧版
/// `registerBroker`（287-328 行）。两分支请求头相同
/// （`RegisterBrokerRequestHeader` camelCase 字段：brokerName / brokerAddr /
/// clusterName / haServerAddr / brokerId / compressed / bodyCrc32）。
fn register_broker(ctx: &NamesrvRequestContext, request: &RemotingCommand) -> RemotingCommand {
    if (request.version as i32) >= MQ_VERSION_V3_0_11_ORDINAL {
        register_broker_with_filter_server(ctx, request)
    } else {
        register_broker_legacy(ctx, request)
    }
}

/// Java: `DefaultRequestProcessor#registerBrokerWithFilterServer`（203-248 行）。
///
/// body 为 `RegisterBrokerBody` JSON（`topicConfigSerializeWrapper` +
/// `filterServerList`），`filterServerList` 经 RouteInfoManager 记入
/// filterServerTable（空表删键）；旧版 body 无该键则不更新（Java 传 null）。
fn register_broker_with_filter_server(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    do_register_broker(ctx, request, true)
}

/// Java: `DefaultRequestProcessor#registerBroker`（287-328 行，不带 filterServer）。
///
/// body 为 `TopicConfigSerializeWrapper` JSON；`filterServerTable` 不更新
///（Java 传 null，170-176 行 `filterServerList != null` 门控跳过）。
fn register_broker_legacy(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    do_register_broker(ctx, request, false)
}

/// 注册公共流程（两分支仅 `with_filter` 不同）：
/// 1. @CFNotNull 缺字段 → SYSTEM_ERROR；2. checksum（bodyCrc32 != 0 才校验，
/// Java 250-261 行）；3. compressed 拒绝（std-only 无 inflate，见偏差）；
/// 4. body 解析（wrapper / 裸 DataVersion / 空）；5. 注册；
/// 6. `RegisterBrokerResponseHeader`（haServerAddr / masterAddr）+
/// body=`getKVListByNamespace(ORDER_TOPIC_CONFIG)`（Java 242/323 行，
/// 无表则无 body）+ SUCCESS + remark null。
fn do_register_broker(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    with_filter: bool,
) -> RemotingCommand {
    // Java: @CFNotNull 字段缺失 → decodeCommandCustomHeader 抛 → SYSTEM_ERROR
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

    // Java: checksum(ctx, request, requestHeader) —— bodyCrc32 == 0 跳过，
    // 否则比对 UtilAll.crc32(body)，失配 → SYSTEM_ERROR + "crc32 not match"
    let body_crc32: i32 = request
        .get_ext_field("bodyCrc32")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if body_crc32 != 0 {
        let actual = request
            .body
            .as_deref()
            .map(crate::common::message::crc32)
            .unwrap_or(-1);
        if actual != body_crc32 {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some("crc32 not match".into());
            return resp;
        }
    }

    // Java: RegisterBrokerRequestHeader.compressed —— true 时 body 为
    // RegisterBrokerBody 压缩二进制（deflater 自定义格式）；
    // std-only 无 inflate 实现，拒绝并报错（偏差见 deviations）。
    let compressed = request.get_ext_field("compressed").unwrap_or("") == "true";
    if compressed {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("compressed register body not supported".into());
        return resp;
    }

    // topic 配置 + 版本 + filter 列表：std-only 内联 ext 优先（兼容旧调用链），
    // 否则按版本分支解析 body（Java 218-227/300-307 行：body 缺失 → 空 wrapper）
    let (topics, data_version, filter_server_list) =
        match parse_register_broker_body(request, with_filter) {
            Ok(v) => v,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(e);
                return resp;
            }
        };

    let (_, result): (i64, RegisterBrokerResult) = ctx
        .route_info_manager
        .register_broker_with_topic_configs(
            cluster_name,
            broker_name,
            broker_id,
            broker_addr,
            ha_server_addr,
            topics,
            data_version,
            filter_server_list,
        );

    // Java: RegisterBrokerResponseHeader —— haServerAddr / masterAddr
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.set_ext_field("haServerAddr", &result.ha_server_addr);
    resp.set_ext_field("masterAddr", &result.master_addr);
    // Java 242/323 行：body=ORDER_TOPIC_CONFIG 命名空间 KV 表（无表则无 body）
    if let Some(json_value) = ctx
        .kv_config_manager
        .get_kv_list_by_namespace(Some(ORDER_TOPIC_CONFIG_NAMESPACE))
    {
        resp.body = Some(json_value);
    }
    resp
}

/// 注册 body 解析（三形态，按出现顺序判定）：
/// 1. ext `topicConfigList` 内联（std-only 旧形态 `topic:read:write,...`，
/// perm=6/topicSysFlag=0，dataVersion 取 body 裸 JSON 或空；filter 不更新）；
/// 2. body 含 `topicConfigSerializeWrapper` → `RegisterBrokerBody` JSON：
/// 取 wrapper 内 dataVersion + topicConfigTable，并按 `with_filter`
/// 取 `filterServerList`（新分支；旧分支忽略，Java 传 null 语义）；
/// 3. body 含 `topicConfigTable` → `TopicConfigSerializeWrapper` JSON；
/// 4. body 含 `counter` → 裸 DataVersion（std-only 兼容形态，无 topic 表）；
/// body 缺失 → 空 wrapper（counter=0/timestamp=0，Java 224-227/303-306 行）。
///
/// topic 表项字段（`TopicConfig` JSON）：topicName（缺省用表键名）、
/// readQueueNums / writeQueueNums / perm / topicSysFlag（缺任一 → 报错，
/// 对应 Java fastjson 解码失败上浮）。
#[allow(clippy::type_complexity)]
fn parse_register_broker_body(
    request: &RemotingCommand,
    with_filter: bool,
) -> Result<
    (
        Vec<TopicConfigEntry>,
        crate::common::data_version::DataVersion,
        Option<Vec<String>>,
    ),
    String,
> {
    // 形态 1：std-only 内联 ext（outer_api 与旧单测形态）
    if let Some(topics_csv) = request.get_ext_field("topicConfigList") {
        let mut queues = Vec::new();
        for entry in topics_csv.split(',') {
            let mut it = entry.split(':');
            if let (Some(topic), Some(read), Some(write)) =
                (it.next(), it.next().and_then(|s| s.parse().ok()), it.next().and_then(|s| s.parse().ok()))
            {
                if !topic.is_empty() {
                    queues.push(TopicConfigEntry::new(topic, read, write, crate::common::PERM_READ | crate::common::PERM_WRITE, 0));
                }
            }
        }
        let data_version = match &request.body {
            Some(body) => match crate::common::data_version::DataVersion::decode(body) {
                Ok(dv) => dv,
                Err(e) => return Err(format!("decode topic config version failed: {}", e)),
            },
            None => crate::common::data_version::DataVersion::empty(),
        };
        return Ok((queues, data_version, None));
    }

    // 形态 2-4：body JSON（Java 真实形态）；body 缺失 → 空 wrapper
    let body_text = match &request.body {
        Some(body) => String::from_utf8_lossy(body).into_owned(),
        None => {
            return Ok((
                Vec::new(),
                crate::common::data_version::DataVersion::empty(),
                None,
            ))
        }
    };
    let body_text = body_text.trim();
    if !(body_text.starts_with('{') && body_text.ends_with('}')) {
        return Err("register body 非 JSON 对象".to_string());
    }

    // 形态 2：RegisterBrokerBody（含 topicConfigSerializeWrapper 键）
    if let Some(wrapper_raw) = json_find_value(body_text, "topicConfigSerializeWrapper") {
        let wrapper = wrapper_raw.trim();
        if !(wrapper.starts_with('{') && wrapper.ends_with('}')) {
            return Err("topicConfigSerializeWrapper 非 JSON 对象".to_string());
        }
        let (data_version, topics) = parse_topic_config_wrapper(wrapper)?;
        let filter_server_list = if with_filter {
            match json_find_value(body_text, "filterServerList") {
                // Java: RegisterBrokerBody.filterServerList 缺省空表（41/45 行）；
                // 缺键 → 空表（Java 173 行 remove 语义，即删键）
                None => Some(Vec::new()),
                Some(raw) => {
                    let raw = raw.trim();
                    if raw.eq_ignore_ascii_case("null") {
                        Some(Vec::new())
                    } else {
                        Some(json_decode_string_array(raw).map_err(|e| {
                            format!("decode filterServerList failed: {}", e)
                        })?)
                    }
                }
            }
        } else {
            // 旧分支：Java 传 null → filterServerTable 不动
            None
        };
        return Ok((topics, data_version, filter_server_list));
    }

    // 形态 3：TopicConfigSerializeWrapper（含 topicConfigTable 键）
    if json_find_value(body_text, "topicConfigTable").is_some() {
        let (data_version, topics) = parse_topic_config_wrapper(body_text)?;
        return Ok((topics, data_version, None));
    }

    // 形态 4：裸 DataVersion（std-only 兼容：outer_api/旧单测 body 形态）
    match crate::common::data_version::DataVersion::decode(body_text.as_bytes()) {
        Ok(dv) => Ok((Vec::new(), dv, None)),
        Err(e) => Err(format!("decode topic config version failed: {}", e)),
    }
}

/// 解析 `TopicConfigSerializeWrapper` JSON（`dataVersion` + `topicConfigTable`；
/// 供形态 2/3 共用；Java `TopicConfigSerializeWrapper.decode` 对应）。
fn parse_topic_config_wrapper(
    wrapper: &str,
) -> Result<(crate::common::data_version::DataVersion, Vec<TopicConfigEntry>), String> {
    let dv_raw = json_find_value(wrapper, "dataVersion").ok_or("缺 dataVersion".to_string())?;
    let data_version = crate::common::data_version::DataVersion::decode(dv_raw.trim().as_bytes())
        .map_err(|e| format!("decode dataVersion failed: {}", e))?;
    let table_raw =
        json_find_value(wrapper, "topicConfigTable").ok_or("缺 topicConfigTable".to_string())?;
    // Java: ConcurrentMap 可为 null（空 wrapper 时）；此处缺键已报错，
    // null 值视为空表（与 Java 空 wrapper 等价）
    let mut topics = Vec::new();
    let table_raw = table_raw.trim();
    if !table_raw.eq_ignore_ascii_case("null") {
        let inner = json_strip_object(table_raw).ok_or("topicConfigTable 非对象".to_string())?;
        for pair in json_split_top_level(inner) {
            let (key, val) = json_split_kv_pair(pair).ok_or("topicConfig 条目非法".to_string())?;
            let cfg = val.trim();
            if !(cfg.starts_with('{') && cfg.ends_with('}')) {
                return Err(format!("topic {} 配置非对象", key));
            }
            let get = |k: &str| {
                json_find_value(cfg, k)
                    .map(|v| v.trim().to_string())
                    .ok_or_else(|| format!("topic {} 缺 {}", key, k))
            };
            // topicName 缺省用表键名（Java 以 TopicConfig.topicName 为准，
            // 与表键正常一致；此处键优先保证建表）
            let topic = match json_find_value(cfg, "topicName") {
                Some(raw) => json_unescape(raw.trim())
                    .map_err(|e| format!("topicName 解码失败: {}", e))?,
                None => key.to_string(),
            };
            topics.push(TopicConfigEntry::new(
                &topic,
                json_parse_i32(&get("readQueueNums")?)
                    .map_err(|e| format!("topic {}: {}", key, e))?,
                json_parse_i32(&get("writeQueueNums")?)
                    .map_err(|e| format!("topic {}: {}", key, e))?,
                json_parse_i32(&get("perm")?).map_err(|e| format!("topic {}: {}", key, e))?,
                json_parse_i32(&get("topicSysFlag")?)
                    .map_err(|e| format!("topic {}: {}", key, e))?,
            ));
        }
    }
    Ok((data_version, topics))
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

/// Java: `DefaultRequestProcessor#getRouteInfoByTopic`（347-374 行）。
///
/// GetRouteInfoRequestHeader{topic}（@CFNotNull，缺 → SYSTEM_ERROR）。
/// 命中 → body=`pickupTopicRouteData` 的 `TopicRouteData.encode()` JSON
/// （`RemotingSerializable` fastjson 形态：queueDatas / brokerDatas /
/// filterServerTable / orderTopicConf，字段名与 Java 一致），并按 355-361 行
/// 回填 orderTopicConf：`kvConfigManager.getKVConfigByNamespace(ORDER_TOPIC_CONFIG,
/// topic)` 非空才填；SUCCESS + remark null。未命中（Java 364-365 行
/// foundQueueData&&foundBrokerData 不成立 → topicRouteData null）→
/// TOPIC_NOT_EXIST + remark（370-372 行 FAQ 文案）。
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
        Some(mut route) => {
            // Java 355-361 行：orderTopicConf 回填（KV 缺失则不填）
            if let Some(conf) = ctx
                .kv_config_manager
                .get_kv_config(Some(ORDER_TOPIC_CONFIG_NAMESPACE), Some(topic))
            {
                route.order_topic_conf = Some(conf);
            }
            let mut resp =
                RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.body = Some(route.encode_json().into_bytes());
            resp
        }
        None => {
            // Java 370-372 行（含 FAQ 链接的长 remark，此处取首句对齐）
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

/// Java: `DefaultRequestProcessor#getBrokerClusterInfo`（376-380 行）——
/// 无请求头；body=`routeInfoManager.getAllClusterInfo()`
/// （`RouteInfoManager` 67-72 行：`ClusterInfo.encode()` JSON：
/// brokerAddrTable / clusterAddrTable）；SUCCESS + remark null。
fn get_broker_cluster_info(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(ctx.route_info_manager.get_all_cluster_info());
    resp
}

/// Java: `DefaultRequestProcessor#wipeWritePermOfBroker`（382-395 行）——
/// WipeWritePermOfBrokerRequestHeader{brokerName}（@CFNotNull，
/// 缺 → SYSTEM_ERROR）；`wipeWritePermOfBrokerByLock` 返回摘写权限的
/// QueueData 条数（`operateWritePermOfBroker` 279-302 行逐条累加），
/// 经 WipeWritePermOfBrokerResponseHeader{wipeTopicCount}（ext 名
/// "wipeTopicCount"）回执；SUCCESS + remark null。
fn wipe_write_perm_of_broker(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let broker_name = request.get_ext_field("brokerName").unwrap_or("");
    if broker_name.is_empty() {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("brokerName is null".into());
        return resp;
    }
    let count = ctx
        .route_info_manager
        .wipe_write_perm_of_broker_by_lock(broker_name);
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.set_ext_field("wipeTopicCount", &count.to_string());
    resp
}

/// Java: `DefaultRequestProcessor#addWritePermOfBroker`（397-410 行）——
/// AddWritePermOfBrokerRequestHeader{brokerName}（@CFNotNull，
/// 缺 → SYSTEM_ERROR）；`addWritePermOfBrokerByLock` 返回加写权限的
/// QueueData 条数（wipe 的逆操作：`perm = PERM_READ | PERM_WRITE`），
/// 经 AddWritePermOfBrokerResponseHeader{addTopicCount}（ext 名
/// "addTopicCount"）回执；SUCCESS + remark null。
fn add_write_perm_of_broker(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let broker_name = request.get_ext_field("brokerName").unwrap_or("");
    if broker_name.is_empty() {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("brokerName is null".into());
        return resp;
    }
    let count = ctx
        .route_info_manager
        .add_write_perm_of_broker_by_lock(broker_name);
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.set_ext_field("addTopicCount", &count.to_string());
    resp
}

/// Java: `DefaultRequestProcessor#getSystemTopicListFromNameserver` ——
/// 无请求头；body=`routeInfoManager.getSystemTopicList()`
/// （`RouteInfoManager` 625-655 行：`TopicList{topicList=[cluster 名...,
/// broker 名...], brokerAddr=首个地址}.encode()` JSON）；SUCCESS + remark null。
fn get_system_topic_list(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(ctx.route_info_manager.get_system_topic_list());
    resp
}

/// Java: `DefaultRequestProcessor#getUnitTopicList` ——无请求头；
/// body=`routeInfoManager.getUnitTopics()`（688-712 行：首个 QueueData 含
/// unit 标记的 topic，`TopicList` JSON）；SUCCESS + remark null。
fn get_unit_topic_list(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(ctx.route_info_manager.get_unit_topics());
    resp
}

/// Java: `DefaultRequestProcessor#getHasUnitSubTopicList` ——
/// 无请求头；body=`routeInfoManager.getHasUnitSubTopicList()`（714-738 行：
/// 首个 QueueData 含 unit-sub 标记的 topic，`TopicList` JSON）；
/// SUCCESS + remark null。
fn get_has_unit_sub_topic_list(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(ctx.route_info_manager.get_has_unit_sub_topic_list());
    resp
}

/// Java: `DefaultRequestProcessor#getHasUnitSubUnUnitTopicList` ——
/// 无请求头；body=`routeInfoManager.getHasUnitSubUnUnitTopicList()`
/// （740-765 行：含 unit-sub 但不含 unit 标记的 topic，`TopicList` JSON）；
/// SUCCESS + remark null。
fn get_has_unit_sub_ununit_topic_list(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(
        ctx.route_info_manager
            .get_has_unit_sub_ununit_topic_list(),
    );
    resp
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
    /// Java: GET_ROUTEINFO_BY_TOPIC —— 已注册 topic 返回 TopicRouteData JSON
    /// （queueDatas / brokerDatas / filterServerTable 字段名与 Java 一致），
    /// 未注册返回 TOPIC_NOT_EXIST + remark
    #[test]
    fn get_route_info_over_network() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:8:8"));

        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        let resp = namesrv_request_processor(&c, &q);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none(), "Java 原文 setRemark(null)");
        let body = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(body.contains("\"queueDatas\""), "JSON 字段名对齐 Java: {}", body);
        assert!(body.contains("\"brokerDatas\""), "JSON 字段名对齐 Java: {}", body);
        assert!(body.contains("\"filterServerTable\""), "含 filter 表: {}", body);
        // 与 route.rs 自洽：processor 发出的 JSON 须能解回
        let route = TopicRouteData::decode_body(body.as_bytes()).unwrap();
        assert_eq!(route.queue_datas.len(), 1);
        assert_eq!(route.queue_datas[0].broker_name, "broker-a");
        assert_eq!(route.queue_datas[0].read_queue_nums, 8);
        assert_eq!(route.broker_datas.len(), 1);
        assert_eq!(route.broker_datas[0].cluster, "DefaultCluster");
        // 无 filterServer 注册 → 地址对应空数组（Java 记 null 的偏差，见 deviations）
        assert!(route.filter_server_table.get("127.0.0.1:10911").unwrap().is_empty());

        let mut q2 = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q2.set_ext_field("topic", "NoSuchTopic");
        let resp2 = namesrv_request_processor(&c, &q2);
        assert_eq!(resp2.code, ResponseCode::TopicNotExist as i32);
        assert!(resp2.remark.unwrap().contains("No topic route info"));

        // 缺 topic（@CFNotNull）→ SYSTEM_ERROR
        let q3 = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        let resp3 = namesrv_request_processor(&c, &q3);
        assert_eq!(resp3.code, ResponseCode::SystemError as i32);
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
    /// body=TopicList.encode JSON（topicList / brokerAddr），恒 SUCCESS + remark=null
    #[test]
    fn get_all_topic_list_over_network() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4,OrderTopic:2:2"));

        let req = RemotingCommand::create_request(RequestCode::GetAllTopicList);
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none(), "Java 原文 setRemark(null)");
        let list = TopicList::decode(&resp.body.expect("topic 列表必须带 body")).unwrap();
        assert_eq!(list.topic_list, vec!["OrderTopic", "TopicTest"]);
        assert!(list.broker_addr.is_empty());
    }

    /// Java: GET_TOPICS_BY_CLUSTER —— cluster 为 @CFNotNull；
    /// 命中返回该集群 broker 注册的 topic 列表（TopicList JSON）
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
        let list = TopicList::decode(&resp.body.unwrap()).unwrap();
        assert_eq!(list.topic_list, vec!["TopicTest"], "只含 DefaultCluster broker 的 topic");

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
    /// Java: GET_BROKER_CLUSTER_INFO —— body=ClusterInfo JSON
    /// （brokerAddrTable / clusterAddrTable），SUCCESS + remark null
    #[test]
    fn cluster_info_json_shape() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));
        let mut other = RemotingCommand::create_request(RequestCode::RegisterBroker);
        other.set_ext_field("clusterName", "OtherCluster");
        other.set_ext_field("brokerName", "broker-b");
        other.set_ext_field("brokerAddr", "127.0.0.1:10921");
        other.set_ext_field("brokerId", "0");
        other.set_ext_field("topicConfigList", "BatchTopic:2:2");
        namesrv_request_processor(&c, &other);

        let req = RemotingCommand::create_request(RequestCode::GetBrokerClusterInfo);
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none());
        let body = String::from_utf8(resp.body.expect("集群信息必须带 body")).unwrap();
        assert!(body.contains("\"brokerAddrTable\""), "字段名对齐 Java: {}", body);
        assert!(body.contains("\"clusterAddrTable\""), "字段名对齐 Java: {}", body);
        for want in ["DefaultCluster", "OtherCluster", "broker-a", "broker-b", "127.0.0.1:10911", "127.0.0.1:10921"] {
            assert!(body.contains(want), "缺 {}: {}", want, body);
        }
    }

    /// Java: WIPE/ADD_WRITE_PERM_OF_BROKER —— 摘写后 perm 去 WRITE 位并
    /// 回执 wipeTopicCount；加写后 perm=READ|WRITE 并回执 addTopicCount；
    /// 缺 brokerName → SYSTEM_ERROR；未知 broker → SUCCESS + 计 0
    #[test]
    fn wipe_and_add_write_perm_roundtrip() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));

        let mut wipe = RemotingCommand::create_request(RequestCode::WipeWritePermOfBroker);
        wipe.set_ext_field("brokerName", "broker-a");
        let resp = namesrv_request_processor(&c, &wipe);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.get_ext_field("wipeTopicCount"), Some("1"));
        let route = c.route_info_manager.get_route_info("TopicTest").unwrap();
        assert_eq!(route.queue_datas[0].perm, crate::common::PERM_READ, "摘写后只剩读位");

        let mut add = RemotingCommand::create_request(RequestCode::AddWritePermOfBroker);
        add.set_ext_field("brokerName", "broker-a");
        let resp2 = namesrv_request_processor(&c, &add);
        assert_eq!(resp2.code, ResponseCode::Success as i32);
        assert_eq!(resp2.get_ext_field("addTopicCount"), Some("1"));
        let route2 = c.route_info_manager.get_route_info("TopicTest").unwrap();
        assert_eq!(
            route2.queue_datas[0].perm,
            crate::common::PERM_READ | crate::common::PERM_WRITE,
            "加写后 perm=6"
        );

        // 缺 brokerName（@CFNotNull）→ SYSTEM_ERROR
        let bad = RemotingCommand::create_request(RequestCode::WipeWritePermOfBroker);
        assert_eq!(
            namesrv_request_processor(&c, &bad).code,
            ResponseCode::SystemError as i32
        );
        let bad2 = RemotingCommand::create_request(RequestCode::AddWritePermOfBroker);
        assert_eq!(
            namesrv_request_processor(&c, &bad2).code,
            ResponseCode::SystemError as i32
        );

        // 未知 broker → SUCCESS + 计 0（Java 逐条累加，无命中即 0）
        let mut ghost = RemotingCommand::create_request(RequestCode::WipeWritePermOfBroker);
        ghost.set_ext_field("brokerName", "ghost");
        let resp3 = namesrv_request_processor(&c, &ghost);
        assert_eq!(resp3.code, ResponseCode::Success as i32);
        assert_eq!(resp3.get_ext_field("wipeTopicCount"), Some("0"));
    }

    /// Java: GET_SYSTEM_TOPIC_LIST_FROM_NAMESERVER ——
    /// body=TopicList JSON（cluster 名 + broker 名，brokerAddr=首个地址）
    #[test]
    fn system_topic_list_shape() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));

        let req = RemotingCommand::create_request(RequestCode::GetSystemTopicListFromNs);
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none());
        let list = TopicList::decode(&resp.body.expect("系统列表必须带 body")).unwrap();
        assert!(list.topic_list.contains(&"DefaultCluster".to_string()), "{:?}", list.topic_list);
        assert!(list.topic_list.contains(&"broker-a".to_string()), "{:?}", list.topic_list);
        assert_eq!(list.broker_addr, "127.0.0.1:10911", "回填首个 broker 地址");
    }

    /// Java: UNIT_TOPIC_LIST / HAS_UNIT_SUB(UNUNIT) —— 按首个 QueueData 的
    /// unit（0x1）/ unit-sub（0x2）标记过滤（TopicList JSON）
    #[test]
    fn unit_topic_lists_filter_by_sys_flag() {
        use crate::common::data_version::DataVersion;

        let c = ctx();
        let entry = |t: &str, f: i32| {
            format!(
                "\"{}\":{{\"topicName\":\"{}\",\"readQueueNums\":4,\"writeQueueNums\":4,\"perm\":6,\"topicSysFlag\":{}}}",
                t, t, f
            )
        };
        let entries = [
            entry("UnitTopic", 1),
            entry("UnitSubTopic", 2),
            entry("BothTopic", 3),
            entry("NormalTopic", 0),
        ]
        .join(",");
        let wrapper = format!(
            "{{\"topicConfigSerializeWrapper\":{{\"dataVersion\":{},\"topicConfigTable\":{{{}}}}}}}",
            String::from_utf8(DataVersion::decode(br#"{"counter":1,"timestamp":1}"#).unwrap().encode()).unwrap(),
            entries
        );
        let mut reg = RemotingCommand::create_request(RequestCode::RegisterBroker);
        reg.set_ext_field("clusterName", "DefaultCluster");
        reg.set_ext_field("brokerName", "broker-a");
        reg.set_ext_field("brokerAddr", "127.0.0.1:10911");
        reg.set_ext_field("haServerAddr", "127.0.0.1:10912");
        reg.set_ext_field("brokerId", "0");
        reg.body = Some(wrapper.into_bytes());
        assert_eq!(namesrv_request_processor(&c, &reg).code, ResponseCode::Success as i32);

        let decode = |code: RequestCode| {
            let req = RemotingCommand::create_request(code);
            let resp = namesrv_request_processor(&c, &req);
            assert_eq!(resp.code, ResponseCode::Success as i32);
            TopicList::decode(&resp.body.expect("单元列表必须带 body")).unwrap().topic_list
        };
        assert_eq!(decode(RequestCode::GetUnitTopicList), vec!["BothTopic", "UnitTopic"]);
        assert_eq!(decode(RequestCode::GetHasUnitSubTopicList), vec!["BothTopic", "UnitSubTopic"]);
        assert_eq!(decode(RequestCode::GetHasUnitSubUnunitTopicList), vec!["UnitSubTopic"]);
    }

    /// Java: REGISTER_BROKER 版本分叉 —— version>=V3_0_11 走
    /// registerBrokerWithFilterServer（filterServerList 落 filterServerTable），
    /// 旧版走 registerBroker（filter 不动，Java 传 null 语义）
    #[test]
    fn register_version_fork_filter_server_list() {
        let c = ctx();
        let wrapper = "{\"dataVersion\":{\"counter\":1,\"timestamp\":2},\"topicConfigTable\":{\"TopicTest\":{\"topicName\":\"TopicTest\",\"readQueueNums\":4,\"writeQueueNums\":4,\"perm\":6,\"topicSysFlag\":0}}}";
        let body_with = |addr: &str| {
            format!(
                "{{\"topicConfigSerializeWrapper\":{},\"filterServerList\":[\"{}\"]}}",
                wrapper, addr
            )
            .into_bytes()
        };
        let mut new_req = RemotingCommand::create_request(RequestCode::RegisterBroker);
        new_req.set_ext_field("clusterName", "DefaultCluster");
        new_req.set_ext_field("brokerName", "broker-a");
        new_req.set_ext_field("brokerAddr", "127.0.0.1:10911");
        new_req.set_ext_field("haServerAddr", "127.0.0.1:10912");
        new_req.set_ext_field("brokerId", "0");
        new_req.version = 30; // >= V3_0_11 阈值 → 新分支
        new_req.body = Some(body_with("10.0.0.2:8080"));
        assert_eq!(namesrv_request_processor(&c, &new_req).code, ResponseCode::Success as i32);
        let route = c.route_info_manager.get_route_info("TopicTest").unwrap();
        assert_eq!(
            route.filter_server_table.get("127.0.0.1:10911"),
            Some(&vec!["10.0.0.2:8080".to_string()]),
            "新分支落 filterServerTable"
        );

        // 旧分支同 body（不同 filter）→ filter 不动
        let mut old_req = RemotingCommand::create_request(RequestCode::RegisterBroker);
        old_req.set_ext_field("clusterName", "DefaultCluster");
        old_req.set_ext_field("brokerName", "broker-a");
        old_req.set_ext_field("brokerAddr", "127.0.0.1:10911");
        old_req.set_ext_field("haServerAddr", "127.0.0.1:10912");
        old_req.set_ext_field("brokerId", "0");
        old_req.body = Some(body_with("9.9.9.9:1"));
        assert_eq!(namesrv_request_processor(&c, &old_req).code, ResponseCode::Success as i32);
        let route2 = c.route_info_manager.get_route_info("TopicTest").unwrap();
        assert_eq!(
            route2.filter_server_table.get("127.0.0.1:10911"),
            Some(&vec!["10.0.0.2:8080".to_string()]),
            "旧分支不更新 filterServerTable"
        );
    }

    /// Java: checksum（`DefaultRequestProcessor#checksum` 250-261 行）——
    /// bodyCrc32 != 0 才校验，失配 → SYSTEM_ERROR + "crc32 not match"；
    /// 一致或缺省 0 → 放行
    #[test]
    fn register_checksum_mismatch_rejected() {
        use crate::common::data_version::DataVersion;

        let c = ctx();
        let body = DataVersion::decode(br#"{"counter":0,"timestamp":100}"#).unwrap().encode();
        let crc = crate::common::message::crc32(&body);
        let fill = |crc_text: Option<String>| {
            let mut req = RemotingCommand::create_request(RequestCode::RegisterBroker);
            req.set_ext_field("clusterName", "DefaultCluster");
            req.set_ext_field("brokerName", "broker-a");
            req.set_ext_field("brokerAddr", "127.0.0.1:10911");
            req.set_ext_field("haServerAddr", "127.0.0.1:10912");
            req.set_ext_field("brokerId", "0");
            req.body = Some(body.clone());
            if let Some(v) = crc_text {
                req.set_ext_field("bodyCrc32", &v);
            }
            req
        };

        let resp = namesrv_request_processor(&c, &fill(Some((crc + 1).to_string())));
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("crc32 not match"));

        let ok = namesrv_request_processor(&c, &fill(Some(crc.to_string())));
        assert_eq!(ok.code, ResponseCode::Success as i32);

        // 缺省 bodyCrc32（=0）→ 跳过校验，兼容旧调用
        let legacy = namesrv_request_processor(&c, &fill(None));
        assert_eq!(legacy.code, ResponseCode::Success as i32);
    }

    /// 偏差：compressed=true 的注册体为 deflater 自定义二进制，
    /// std-only 无 inflate 实现 → SYSTEM_ERROR 明确拒绝（见 deviations）
    #[test]
    fn register_compressed_rejected() {
        let c = ctx();
        let mut req = RemotingCommand::create_request(RequestCode::RegisterBroker);
        req.set_ext_field("clusterName", "DefaultCluster");
        req.set_ext_field("brokerName", "broker-a");
        req.set_ext_field("brokerAddr", "127.0.0.1:10911");
        req.set_ext_field("haServerAddr", "127.0.0.1:10912");
        req.set_ext_field("brokerId", "0");
        req.set_ext_field("compressed", "true");
        req.body = Some(vec![0x78, 0x9c, 0x03, 0x00]);
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert!(resp.remark.unwrap().contains("compressed"));
    }

    /// Java: 注册应答 body=`getKVListByNamespace(ORDER_TOPIC_CONFIG)`
    /// （203-248/287-328 行）；无表则无 body
    #[test]
    fn register_response_carries_order_kv_body() {
        let c = ctx();
        let mut put = RemotingCommand::create_request(RequestCode::PutKvConfig);
        put.set_ext_field("namespace", "ORDER_TOPIC_CONFIG");
        put.set_ext_field("key", "TopicTest");
        put.set_ext_field("value", "broker-a:2");
        assert_eq!(namesrv_request_processor(&c, &put).code, ResponseCode::Success as i32);

        let resp = namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        let expected = c
            .kv_config_manager
            .get_kv_list_by_namespace(Some("ORDER_TOPIC_CONFIG"))
            .expect("ORDER 表须存在");
        assert_eq!(resp.body.unwrap(), expected);

        // 无 ORDER 表的 ctx → 无 body
        let c2 = ctx();
        let resp2 = namesrv_request_processor(&c2, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));
        assert_eq!(resp2.code, ResponseCode::Success as i32);
        assert!(resp2.body.is_none());
    }

    /// Java: getRouteInfoByTopic 355-361 行 —— ORDER_TOPIC_CONFIG 有该 topic
    /// 才回填 orderTopicConf，否则 body 无该键
    #[test]
    fn route_order_topic_conf_fill() {
        let c = ctx();
        let mut put = RemotingCommand::create_request(RequestCode::PutKvConfig);
        put.set_ext_field("namespace", "ORDER_TOPIC_CONFIG");
        put.set_ext_field("key", "TopicTest");
        put.set_ext_field("value", "broker-a:8");
        namesrv_request_processor(&c, &put);
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4,NoKVTopic:2:2"));

        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        let route = TopicRouteData::decode_body(
            &namesrv_request_processor(&c, &q).body.expect("路由必须带 body"),
        )
        .unwrap();
        assert_eq!(route.order_topic_conf.as_deref(), Some("broker-a:8"));

        let mut q2 = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q2.set_ext_field("topic", "NoKVTopic");
        let route2 = TopicRouteData::decode_body(
            &namesrv_request_processor(&c, &q2).body.expect("路由必须带 body"),
        )
        .unwrap();
        assert!(route2.order_topic_conf.is_none(), "无 KV 则不填");
    }

    /// Java `NamesrvController#initialize` 87-101 行 —— 调度常量即 Java 值：
    /// 扫描首跑 5s / 周期 10s（SECONDS）；KV 打印首跑 1min / 周期 10min（MINUTES）。
    #[test]
    fn scheduler_java_default_intervals() {
        assert_eq!(NAMESRV_SCAN_NOT_ACTIVE_INITIAL_DELAY_MILLIS, 5_000);
        assert_eq!(NAMESRV_SCAN_NOT_ACTIVE_INTERVAL_MILLIS, 10_000);
        assert_eq!(NAMESRV_PRINT_KV_INITIAL_DELAY_MILLIS, 60_000);
        assert_eq!(NAMESRV_PRINT_KV_INTERVAL_MILLIS, 600_000);
        let cfg = NamesrvSchedulerConfig::java_defaults();
        assert_eq!(cfg.scan_initial_delay_millis, 5_000);
        assert_eq!(cfg.scan_interval_millis, 10_000);
        assert_eq!(cfg.print_kv_initial_delay_millis, 60_000);
        assert_eq!(cfg.print_kv_interval_millis, 600_000);
    }

    /// 调度启停（Java `scheduledExecutorService.shutdown()` 对等）：
    /// start 后运行中；shutdown 置停并 join（幂等）。
    /// 默认周期首跑远在测试结束之后 —— 不依赖任何睡眠/时序。
    #[test]
    fn schedulers_start_and_immediate_shutdown() {
        let c = ctx();
        let handle = start_namesrv_schedulers(&c);
        assert!(handle.is_running());
        handle.shutdown();
        assert!(!handle.is_running(), "shutdown 后 join 已返回");
        handle.shutdown(); // 幂等：重复调用直接返回
        assert!(!handle.is_running());
    }

    /// 可配周期版 + 同步函数直调（不睡眠、不依赖时序）：
    /// 新鲜 broker 经直调 `scan_not_active_broker` 保留（摘除语义见 route.rs
    /// `scan_only_evicts_expired`）；KV 打印直调不 panic；
    /// 短周期 handle 同样启停正常。
    #[test]
    fn schedulers_with_config_lifecycle_and_direct_scan() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));
        // 同步直调（Java 函数本体）：新鲜心跳不摘除
        c.route_info_manager.scan_not_active_broker();
        assert!(
            c.route_info_manager.get_route_info("TopicTest").is_some(),
            "新鲜 broker 不得摘除"
        );
        // KV 打印直调（调度线程的调用目标）
        c.kv_config_manager.print_all_periodically();

        let handle = start_namesrv_schedulers_with_config(
            Arc::clone(&c.route_info_manager),
            Arc::clone(&c.kv_config_manager),
            NamesrvSchedulerConfig {
                scan_initial_delay_millis: 50,
                scan_interval_millis: 50,
                print_kv_initial_delay_millis: 50,
                print_kv_interval_millis: 50,
            },
        );
        assert!(handle.is_running());
        handle.shutdown();
        assert!(!handle.is_running());
    }
}
