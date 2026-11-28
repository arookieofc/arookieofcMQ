//! namesrv 处理器 —— 1:1 对齐
//! `org.apache.rocketmq.namesrv.processor.DefaultRequestProcessor`
//!
//! 处理请求（Java 73-133 行分发）：
//! - REGISTER_BROKER(103)：版本分叉（`MQVersion.V3_0_11` 序数 37）→
//!   新版 `registerBrokerWithFilterServer` / 旧版 `registerBroker`
//! - UNREGISTER_BROKER(104)：四字段精确摘除（`unregisterBroker`）
//! - UPDATE_NAMESRV_CONFIG(318) / GET_NAMESRV_CONFIG(319)：`Configuration` 后端
//! - GET_ROUTEINFO_BY_TOPIC(105)：`pickupTopicRouteData` → TopicRouteData JSON
//!  （orderTopicConf 回填受 `orderMessageEnable` 门控；cluster-test 版恒填）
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
/// std-only 无 MQVersion 枚举表：4.9.2 枚举按声明顺序排列，
/// V3_0_0 系 16 项（序数 0-15）+ V3_0_1～V3_0_10 各 SNAPSHOT/正式成对 20 项
///（序数 16-35），故 V3_0_11_SNAPSHOT=36、V3_0_11=37；
/// `value2Version(int)` 返回 `values()[value]`（越界钳制到末项），
/// 故线格式 version 整数即序数，直接比较。
const MQ_VERSION_V3_0_11_ORDINAL: i32 = 37;

/// Java: `FAQUrl.suggestTodo(FAQUrl.APPLY_TOPIC_URL)`（`common/.../help/FAQUrl.java`）——
/// `"\nSee " + "http://rocketmq.apache.org/docs/faq/" + " for further details."`；
/// `getRouteInfoByTopic` 370-372 行 TOPIC_NOT_EXIST remark 后缀（cluster-test
/// 覆盖分支同样携带）。
const FAQ_SUGGEST_TODO_APPLY_TOPIC: &str =
    "\nSee http://rocketmq.apache.org/docs/faq/ for further details.";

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
/// 偏差：Java `NamesrvController#initialize` 为单线程 `ScheduledThreadPoolExecutor(1)` 的 `scheduleAtFixedRate`
/// （两任务串行同线程）；此处为两条 OS 线程、各 `sleep-after-task`（fixed-delay 近似）。任务互不碰对方锁，
/// 稳态语义等价；shutdown 时切片睡眠保证及时退出。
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

// ---------------------------------------------------------------------------
// NamesrvControllerConfig / NamesrvConfiguration —— 对齐
// `org.apache.rocketmq.common.namesrv.NamesrvConfig` 与
// `org.apache.rocketmq.common.Configuration`
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.common.namesrv.NamesrvConfig`（4.9.2 全文约 90 行）
/// 的 std-only 子集 —— 仅本 scope 触达的字段（其余如 rocketmqHome/kvConfigPath
/// 由调用方直接持有，不经此处）。
#[derive(Debug, Clone)]
pub struct NamesrvControllerConfig {
    /// Java: `clusterTest`（默认 false；`registerProcessor` 分支开关）
    pub cluster_test: bool,
    /// Java: `productEnvName`（默认 `"center"`；cluster-test 下 product 环境名）
    pub product_env_name: String,
    /// Java: `orderMessageEnable`（默认 false；`getRouteInfoByTopic` 355-361 行
    /// orderTopicConf 回填门控）
    pub order_message_enable: bool,
    /// Java: `configStorePath`（默认 `<user.home>/namesrv/namesrv.properties`；
    /// `Configuration#setStorePathFromConfig(namesrvConfig, "configStorePath")`
    /// 的落盘目标，update 写透 + get 全量读回）
    pub config_store_path: String,
}

impl NamesrvControllerConfig {
    /// Java `NamesrvConfig` 字段默认值（见上各字段注）。
    pub fn java_defaults() -> Self {
        let home = std::env::var("HOME")
            .or_else(|_| std::env::var("USERPROFILE"))
            .unwrap_or_else(|_| ".".to_string());
        Self {
            cluster_test: false,
            product_env_name: "center".to_string(),
            order_message_enable: false,
            config_store_path: format!("{}/namesrv/namesrv.properties", home),
        }
    }

    /// Java: `MixAll#object2Properties`（common MixAll.java 289-313 行）——
    /// 反射全部非 static 字段（非 null 才入表）；此处四字段恒非空，全入表。
    pub fn object2properties(&self) -> std::collections::HashMap<String, String> {
        let mut m = std::collections::HashMap::new();
        m.insert("clusterTest".to_string(), self.cluster_test.to_string());
        m.insert("productEnvName".to_string(), self.product_env_name.clone());
        m.insert(
            "orderMessageEnable".to_string(),
            self.order_message_enable.to_string(),
        );
        m.insert(
            "configStorePath".to_string(),
            self.config_store_path.clone(),
        );
        m
    }

    /// Java: `MixAll#properties2Object`（common MixAll.java 315-352 行）——
    /// 按 setter 名找键（`setXxx` → 首字母小写 `xxx`），有键才设值；
    /// 类型转换失败逐 setter 吞掉（`catch (Throwable ignored)`，旧值保留）。
    /// 此处仅处理传入表内已存在的本对象键（调用方 `mergeIfExist` 已过滤未知键）：
    /// boolean 按 `Boolean.parseBoolean`（仅 "true" 大小写无关为 true），
    /// String 直接覆盖。
    pub fn apply_properties(&mut self, props: &std::collections::HashMap<String, String>) {
        if let Some(v) = props.get("clusterTest") {
            self.cluster_test = v.eq_ignore_ascii_case("true");
        }
        if let Some(v) = props.get("orderMessageEnable") {
            self.order_message_enable = v.eq_ignore_ascii_case("true");
        }
        if let Some(v) = props.get("productEnvName") {
            self.product_env_name = v.clone();
        }
        if let Some(v) = props.get("configStorePath") {
            self.config_store_path = v.clone();
        }
    }
}

/// Java: `org.apache.rocketmq.remoting.netty.NettyServerConfig`
/// （4.9.2 tag 全文约 130 行）的 std-only 配置键子集 —— `Configuration`
/// `object2Properties` 可见的全部非 static 字段（11 个）：
/// listenPort / serverWorkerThreads / serverCallbackExecutorThreads /
/// serverSelectorThreads / serverOnewaySemaphoreValue / serverAsyncSemaphoreValue /
/// serverChannelMaxIdleTimeSeconds / serverSocketSndBufSize / serverSocketRcvBufSize
/// / serverPooledByteBufAllocatorEnable / useEpollNativeSelector。
/// 默认值即 Java 字段初值（socket 缓冲取 `NettySystemConfig` 默认 65535，
/// 见 `NettySystemConfig.java`：sndbuf/rcvbuf 均为 65535）。
/// TLS 不在此类中（4.9.2 `NettyServerConfig` 无 TLS 字段），无需建模。
#[derive(Debug, Clone)]
pub struct NettyServerConfig {
    pub listen_port: i32,
    pub server_worker_threads: i32,
    pub server_callback_executor_threads: i32,
    pub server_selector_threads: i32,
    pub server_oneway_semaphore_value: i32,
    pub server_async_semaphore_value: i32,
    pub server_channel_max_idle_time_seconds: i32,
    pub server_socket_snd_buf_size: i32,
    pub server_socket_rcv_buf_size: i32,
    pub server_pooled_byte_buf_allocator_enable: bool,
    pub use_epoll_native_selector: bool,
}

impl NettyServerConfig {
    /// Java `NettyServerConfig` 字段初值（见上各字段注）。
    pub fn java_defaults() -> Self {
        Self {
            listen_port: 8888,
            server_worker_threads: 8,
            server_callback_executor_threads: 0,
            server_selector_threads: 3,
            server_oneway_semaphore_value: 256,
            server_async_semaphore_value: 64,
            server_channel_max_idle_time_seconds: 120,
            server_socket_snd_buf_size: 65535,
            server_socket_rcv_buf_size: 65535,
            server_pooled_byte_buf_allocator_enable: true,
            use_epoll_native_selector: false,
        }
    }

    /// Java: `MixAll#object2Properties` —— 11 字段全入表（int/boolean 恒非空）。
    pub fn object2properties(&self) -> std::collections::HashMap<String, String> {
        let mut m = std::collections::HashMap::new();
        m.insert("listenPort".to_string(), self.listen_port.to_string());
        m.insert(
            "serverWorkerThreads".to_string(),
            self.server_worker_threads.to_string(),
        );
        m.insert(
            "serverCallbackExecutorThreads".to_string(),
            self.server_callback_executor_threads.to_string(),
        );
        m.insert(
            "serverSelectorThreads".to_string(),
            self.server_selector_threads.to_string(),
        );
        m.insert(
            "serverOnewaySemaphoreValue".to_string(),
            self.server_oneway_semaphore_value.to_string(),
        );
        m.insert(
            "serverAsyncSemaphoreValue".to_string(),
            self.server_async_semaphore_value.to_string(),
        );
        m.insert(
            "serverChannelMaxIdleTimeSeconds".to_string(),
            self.server_channel_max_idle_time_seconds.to_string(),
        );
        m.insert(
            "serverSocketSndBufSize".to_string(),
            self.server_socket_snd_buf_size.to_string(),
        );
        m.insert(
            "serverSocketRcvBufSize".to_string(),
            self.server_socket_rcv_buf_size.to_string(),
        );
        m.insert(
            "serverPooledByteBufAllocatorEnable".to_string(),
            self.server_pooled_byte_buf_allocator_enable.to_string(),
        );
        m.insert(
            "useEpollNativeSelector".to_string(),
            self.use_epoll_native_selector.to_string(),
        );
        m
    }

    /// Java: `MixAll#properties2Object` —— 有键才设值；int 解析失败吞掉
    /// （旧值保留），boolean 按 `Boolean.parseBoolean`。
    pub fn apply_properties(&mut self, props: &std::collections::HashMap<String, String>) {
        if let Some(v) = props.get("listenPort") {
            if let Ok(n) = v.parse() {
                self.listen_port = n;
            }
        }
        if let Some(v) = props.get("serverWorkerThreads") {
            if let Ok(n) = v.parse() {
                self.server_worker_threads = n;
            }
        }
        if let Some(v) = props.get("serverCallbackExecutorThreads") {
            if let Ok(n) = v.parse() {
                self.server_callback_executor_threads = n;
            }
        }
        if let Some(v) = props.get("serverSelectorThreads") {
            if let Ok(n) = v.parse() {
                self.server_selector_threads = n;
            }
        }
        if let Some(v) = props.get("serverOnewaySemaphoreValue") {
            if let Ok(n) = v.parse() {
                self.server_oneway_semaphore_value = n;
            }
        }
        if let Some(v) = props.get("serverAsyncSemaphoreValue") {
            if let Ok(n) = v.parse() {
                self.server_async_semaphore_value = n;
            }
        }
        if let Some(v) = props.get("serverChannelMaxIdleTimeSeconds") {
            if let Ok(n) = v.parse() {
                self.server_channel_max_idle_time_seconds = n;
            }
        }
        if let Some(v) = props.get("serverSocketSndBufSize") {
            if let Ok(n) = v.parse() {
                self.server_socket_snd_buf_size = n;
            }
        }
        if let Some(v) = props.get("serverSocketRcvBufSize") {
            if let Ok(n) = v.parse() {
                self.server_socket_rcv_buf_size = n;
            }
        }
        if let Some(v) = props.get("serverPooledByteBufAllocatorEnable") {
            self.server_pooled_byte_buf_allocator_enable = v.eq_ignore_ascii_case("true");
        }
        if let Some(v) = props.get("useEpollNativeSelector") {
            self.use_epoll_native_selector = v.eq_ignore_ascii_case("true");
        }
    }
}

/// Java: `org.apache.rocketmq.common.Configuration`（4.9.2 全文 302 行）的
/// namesrv 侧 std-only 对等物 —— `NamesrvController` 持有的 `configuration`
///（构造 `new Configuration(log, namesrvConfig, nettyServerConfig)` +
/// `setStorePathFromConfig(namesrvConfig, "configStorePath")`）。
///
/// 建模范围：
/// - `registerConfig` 期：`object2Properties` 快照**两个**被管对象全部非空字段
///   → `merge` 入 `allConfigs`（namesrv 四字段 + netty 十一字段，共十五键；
///   `registerConfig(extProperties)` 重载无调用方，不建模）。
/// - `update`（174-198 行）：`mergeIfExist`（仅已存在键可被覆盖，未知键丢弃）
///   + 对**每个**被管对象 `properties2Object`（本对象 `apply_properties`：
///   有键才设值，转换失败该字段吞掉旧值保留）+ `dataVersion.nextVersion()`
///   + `persist()` 写透落盘（落盘路径每次读 live `configStorePath`，
///   对齐 `setStorePathFromConfig` + `getStorePath` 读字段语义）。
/// - `getAllConfigsFormatString`（经 `getAllConfigsInternal`）：重读两个被管对象
///   当前值合并后 `properties2String`（`"k=v\n"` 逐行）。
///
/// 偏差：Java `properties2String` 遍历 `Hashtable`（顺序未定义）；
/// 此处按 key 排序输出（确定性；线格式为整体字符串，键序不影响解析）。
/// Java `persist` 失败记日志；此处忽略落盘错误（`let _ =`），语义同为尽力写透。
/// Java 用读写锁；此处 Mutex（读多写少，临界区极短，等价）。
/// `order_message_enable` 门控读 live 值（`NamesrvConfiguration` 内
/// `live_namesrv`，`UPDATE` 翻转即时生效）；`NamesrvRequestContext.order_message_enable`
/// 快照位仅直接构造兼容保留，不再参与门控（Java 356 行只读
/// `namesrvController.getNamesrvConfig()` live 值）。
pub struct NamesrvConfiguration {
    all_configs: std::sync::Mutex<std::collections::HashMap<String, String>>,
    /// Java `configObjectList` 中的 namesrvConfig —— live 对象，
    /// `update` 经 `properties2Object` 就地推进（本对象 `apply_properties`）。
    live_namesrv: std::sync::Mutex<NamesrvControllerConfig>,
    /// Java `configObjectList` 中的 nettyServerConfig —— live 对象（同上）。
    live_netty: std::sync::Mutex<NettyServerConfig>,
    /// Java `getStorePath()`（`setStorePathFromConfig` 后读 live
    /// `configStorePath` 字段）：`update` 改该键后后续落盘跟随新路径。
    store_path: std::sync::Mutex<String>,
    data_version: std::sync::Mutex<crate::common::data_version::DataVersion>,
}

impl NamesrvConfiguration {
    /// Java: `new Configuration(log, namesrvConfig, nettyServerConfig)` +
    /// `setStorePathFromConfig(namesrvConfig, "configStorePath")` ——
    /// 两被管对象快照入表（netty 取 `java_defaults`），落盘路径取
    /// `config_store_path`。另见 `new_with_netty`（显式 netty 版）。
    pub fn new(config: &NamesrvControllerConfig) -> Self {
        Self::new_with_netty(config, &NettyServerConfig::java_defaults())
    }

    /// Java 同上，netty 对象由调用方显式给出（`NamesrvController` 构造语义）。
    pub fn new_with_netty(
        namesrv: &NamesrvControllerConfig,
        netty: &NettyServerConfig,
    ) -> Self {
        let mut all_configs = std::collections::HashMap::new();
        for (k, v) in namesrv.object2properties() {
            all_configs.insert(k, v);
        }
        for (k, v) in netty.object2properties() {
            all_configs.insert(k, v);
        }
        Self {
            all_configs: std::sync::Mutex::new(all_configs),
            live_namesrv: std::sync::Mutex::new(namesrv.clone()),
            live_netty: std::sync::Mutex::new(netty.clone()),
            store_path: std::sync::Mutex::new(namesrv.config_store_path.clone()),
            data_version: std::sync::Mutex::new(crate::common::data_version::DataVersion::new()),
        }
    }

    /// Java: `Configuration#update`（174-198 行）——`mergeIfExist` 后对每个被管
    /// 对象 `properties2Object`、版本推进并落盘。
    /// 仅已存在键可被覆盖（未知键丢弃，与 Java `!to.containsKey(key) → continue` 一致）；
    /// live 对象逐字段设值（转换失败该字段吞掉旧值保留，见 `apply_properties`）。
    pub fn update(&self, props: &std::collections::HashMap<String, String>) {
        {
            let mut all = self.all_configs.lock().unwrap();
            for (k, v) in props {
                if all.contains_key(k) {
                    all.insert(k.clone(), v.clone());
                }
            }
        }
        // Java：for (configObject : configObjectList) properties2Object(...)
        self.live_namesrv.lock().unwrap().apply_properties(props);
        self.live_netty.lock().unwrap().apply_properties(props);
        // Java getStorePath() 读 live configStorePath 字段：跟随新路径
        *self.store_path.lock().unwrap() =
            self.live_namesrv.lock().unwrap().config_store_path.clone();
        self.data_version
            .lock()
            .unwrap()
            .next_version();
        self.persist();
    }

    /// Java: `getAllConfigsFormatString`（经 `getAllConfigsInternal`：
    /// 重读被管对象 + `properties2String`）。`"k=v\n"` 逐行，
    /// key 排序（偏差见本结构体注）。
    pub fn get_all_configs_format_string(&self) -> String {
        // Java getAllConfigsInternal：reload from config object（merge 进 allConfigs）
        let live_ns = self.live_namesrv.lock().unwrap().clone();
        let live_netty = self.live_netty.lock().unwrap().clone();
        let mut all = self.all_configs.lock().unwrap();
        for (k, v) in live_ns.object2properties() {
            all.insert(k, v);
        }
        for (k, v) in live_netty.object2properties() {
            all.insert(k, v);
        }
        let mut keys: Vec<&String> = all.keys().collect();
        keys.sort();
        let mut out = String::new();
        for k in keys {
            out.push_str(k);
            out.push('=');
            out.push_str(&all[k]);
            out.push('\n');
        }
        out
    }

    /// Java `namesrvController.getNamesrvConfig().isOrderMessageEnable()`
    /// 的 live 读数 —— `getRouteInfoByTopic` 355-361 行门控以此为准
    ///（`update` 翻转后即时生效）。
    pub fn is_order_message_enable(&self) -> bool {
        self.live_namesrv.lock().unwrap().order_message_enable
    }

    /// live namesrv 对象快照（单测断言 `properties2Object` 落位用）。
    pub fn namesrv_config_snapshot(&self) -> NamesrvControllerConfig {
        self.live_namesrv.lock().unwrap().clone()
    }

    /// live netty 对象快照（单测断言 `properties2Object` 落位用）。
    pub fn netty_config_snapshot(&self) -> NettyServerConfig {
        self.live_netty.lock().unwrap().clone()
    }

    /// Java: `Configuration#persist` —— 全量串写当前落盘路径（尽力，忽略 IO 错）。
    pub fn persist(&self) {
        let content = self.get_all_configs_format_string();
        let store_path = self.store_path.lock().unwrap().clone();
        if let Some(parent) = std::path::Path::new(&store_path).parent() {
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
            }
        }
        let _ = std::fs::write(&store_path, content);
    }

    /// 落盘目标（`setStorePathFromConfig` 所指，随 live `configStorePath` 跟动；
    /// 单测校验写透用）。
    pub fn store_path(&self) -> String {
        self.store_path.lock().unwrap().clone()
    }

    /// 当前配置版本（`update` 每次推进；单测断言写透发生用）。
    pub fn data_version_counter(&self) -> i64 {
        self.data_version.lock().unwrap().counter()
    }
}

/// Java: `MixAll#string2Properties`(`common/.../MixAll.java` 276-287 行) ——
/// `Properties.load(InputStream)` 语义：逐行；空行与 `#`/`!` 首字注释跳过；
/// 分隔符为首个未转义 `=`/`:`/空白（空格/`\t`/`\f`，空白分隔后可跟一个 `=`/`:`）；
/// 无则整行作 key、值空串；key/value 不预 trim（转义空格属本体）；
/// 续行（行尾 `\` 拼下行）与 `\\ \t \n \r \f \uXXXX` 转义；
/// 行尾孤 `\` 丢弃；`\uD800`-`\uDFFF` 按 Java `char` 接受（代理对拼合/孤项 U+FFFD）。
///
/// 返回 `None` 仅对 Java 同样返回 null 的情形：UTF-8 失配由调用方转 `SYSTEM_ERROR`
/// （对齐 Java `UnsupportedEncodingException`）；此处 `None` 对应 `Properties.load`
/// 抛 `IllegalArgumentException` 的残缺 `\uXXXX`（对齐 `updateConfig` 533-566 行分支）。
pub fn string2properties(text: &str) -> Option<std::collections::HashMap<String, String>> {
    // logical lines: trailing odd backslashes continue
    let mut logical = Vec::new();
    let mut pending = String::new();
    for raw in text.split('\n') {
        let line = raw.strip_suffix('\r').unwrap_or(raw);
        let mut backslashes = 0;
        for b in line.bytes().rev() {
            if b == b'\\' {
                backslashes += 1;
            } else {
                break;
            }
        }
        if backslashes % 2 == 1 {
            pending.push_str(&line[..line.len() - 1]);
        } else {
            pending.push_str(line);
            logical.push(std::mem::take(&mut pending));
        }
    }
    if !pending.is_empty() {
        logical.push(pending);
    }
    fn is_ws(c: char) -> bool {
        c == ' ' || c == '\t' || c == '\x0C'
    }
    let mut map = std::collections::HashMap::new();
    for line in &logical {
        let chars: Vec<char> = line.chars().collect();
        let mut s = 0;
        while s < chars.len() && is_ws(chars[s]) {
            s += 1;
        }
        if s >= chars.len() {
            continue;
        }
        if chars[s] == '#' || chars[s] == '!' {
            continue;
        }
        let mut sep: Option<usize> = None;
        let mut i = s;
        while i < chars.len() {
            let c = chars[i];
            if c == '\\' {
                i += 2;
                continue;
            }
            if c == '=' || c == ':' || is_ws(c) {
                sep = Some(i);
                break;
            }
            i += 1;
        }
        let (raw_key, raw_val) = match sep {
            None => (chars[s..].iter().collect::<String>(), String::new()),
            Some(q) => {
                let key: String = chars[s..q].iter().collect();
                let mut v = q;
                if is_ws(chars[v]) {
                    while v < chars.len() && is_ws(chars[v]) {
                        v += 1;
                    }
                    if v < chars.len() && (chars[v] == '=' || chars[v] == ':') {
                        v += 1;
                    }
                } else {
                    v += 1;
                }
                while v < chars.len() && is_ws(chars[v]) {
                    v += 1;
                }
                let val: String = if v < chars.len() {
                    chars[v..].iter().collect()
                } else {
                    String::new()
                };
                (key, val)
            }
        };
        let key = unescape_property(&raw_key)?;
        let value = unescape_property(&raw_val)?;
        map.insert(key, value);
    }
    Some(map)
}

fn unescape_property(s: &str) -> Option<String> {
    let mut out = String::new();
    let chars: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c != '\\' {
            out.push(c);
            i += 1;
            continue;
        }
        if i + 1 >= chars.len() {
            break;
        }
        let e = chars[i + 1];
        match e {
            't' => {
                out.push('\t');
                i += 2;
            }
            'n' => {
                out.push('\n');
                i += 2;
            }
            'r' => {
                out.push('\r');
                i += 2;
            }
            'f' => {
                out.push('\x0C');
                i += 2;
            }
            'u' => {
                if i + 5 >= chars.len() {
                    return None;
                }
                let mut code: u32 = 0;
                for k in 0..4 {
                    code = code * 16 + chars[i + 2 + k].to_digit(16)?;
                }
                i += 6;
                if (0xD800..0xDC00).contains(&code)
                    && i + 1 < chars.len()
                    && chars[i] == '\\'
                    && chars[i + 1] == 'u'
                    && i + 5 < chars.len()
                {
                    let mut low: u32 = 0;
                    let mut ok = true;
                    for k in 0..4 {
                        match chars[i + 2 + k].to_digit(16) {
                            Some(d) => low = low * 16 + d,
                            None => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    if ok && (0xDC00..0xE000).contains(&low) {
                        let n = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                        match char::from_u32(n) {
                            Some(ch) => out.push(ch),
                            None => out.push('\u{FFFD}'),
                        }
                        i += 6;
                        continue;
                    }
                }
                match char::from_u32(code) {
                    Some(ch) => out.push(ch),
                    None => out.push('\u{FFFD}'),
                }
            }
            other => {
                out.push(other);
                i += 2;
            }
        }
    }
    Some(out)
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
/// 之后每 `interval` 执行一次（Java `scheduleAtFixedRate` 近似；
/// 睡眠切片化，shutdown 及时生效）。
/// 偏差：Java 单线程串行两任务，此处每任务一线程且为 sleep-after-task
///（fixed-delay 近似）；任务互不碰对方锁，稳态语义等价。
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
/// + configuration + namesrvConfig（orderMessageEnable 门控用）
pub struct NamesrvRequestContext {
    pub route_info_manager: Arc<RouteInfoManager>,
    /// Java: namesrvController.getKvConfigManager()
    pub kv_config_manager: Arc<KVConfigManager>,
    /// Java: namesrvController.getConfiguration()（UPDATE/GET_NAMESRV_CONFIG 后端）
    pub configuration: Arc<NamesrvConfiguration>,
    /// Java: namesrvController.getNamesrvConfig().isOrderMessageEnable()
    ///（`getRouteInfoByTopic` 355-361 行 orderTopicConf 回填门控，默认 false；
    /// 只读 live 值，`NamesrvRequestContext.order_message_enable` 快照位不参与）
    pub order_message_enable: bool,
}

/// Java: `NamesrvController#registerProcessor` ——
///
/// ```text
/// if (namesrvConfig.isClusterTest())
///     registerDefaultProcessor(new ClusterTestRequestProcessor(...));
/// else
///     registerDefaultProcessor(new DefaultRequestProcessor(...));
/// ```
///
/// `cluster_test=false`（Java 默认）→ `namesrv_request_processor`；
/// `=true` → `cluster_test_request_processor`（仅路由查询分支不同）。
pub fn dispatch_namesrv_request(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    cluster_test: bool,
) -> RemotingCommand {
    dispatch_namesrv_request_with_channel(ctx, request, cluster_test, None)
}

/// `dispatch_namesrv_request` 的通道记名版 —— 生产路径经
/// `RemotingServer` 传入本次连接的通道身份（见 `register_default_processor_with_channel`），
/// `do_register_broker` 据此记名 `BrokerLiveInfo.channel_id`（Java
/// `new BrokerLiveInfo(..., channel, ...)`），供断连时 `==` 身份定位；
/// `None` = 无通道语境（直调单测/进程内调用），按地址回退（Java 479-484 行）。
pub fn dispatch_namesrv_request_with_channel(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    cluster_test: bool,
    channel_id: Option<u64>,
) -> RemotingCommand {
    if cluster_test {
        cluster_test_request_processor_with_channel(ctx, request, channel_id)
    } else {
        namesrv_request_processor_with_channel(ctx, request, channel_id)
    }
}

/// Java: `DefaultRequestProcessor#processRequest` 的分发（84-133 行）
pub fn namesrv_request_processor(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    namesrv_request_processor_with_channel(ctx, request, None)
}

/// `namesrv_request_processor` 的通道记名版（见 `dispatch_namesrv_request_with_channel`）。
pub fn namesrv_request_processor_with_channel(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    channel_id: Option<u64>,
) -> RemotingCommand {
    dispatch_inner(ctx, request, false, channel_id)
}

/// Java: `ClusterTestRequestProcessor extends DefaultRequestProcessor`
///（`namesrv/.../processor/ClusterTestRequestProcessor.java` 34-86 行）——
/// 仅 `getRouteInfoByTopic` 被覆盖（52-85 行）：本地命中同样回填 orderTopicConf
///（注意：覆盖版**不受** `orderMessageEnable` 门控，恒回填，61-64 行）；
/// 本地未命中 → 经 `adminExt.examineTopicRouteInfo`（65-71 行；
/// `DefaultMQAdminExt`，`instanceName="CLUSTER_TEST_NS_INS_"+productEnvName`
/// 39-44 行，`unitName=productEnvName`）向 product 环境拉路由，
/// 异常吞掉记日志后仍返回 TOPIC_NOT_EXIST（68-70 行）。
///
/// 偏差：std-only 无 client/admin 栈，`adminExt` product-env 拉取不建模
///（恒视为拉取失败 → TOPIC_NOT_EXIST + FAQ 后缀，与 Java 68-70 行拉取异常
/// 路径一致；拉取成功分支因无建模对象不可达）；
/// `productEnvName` 保留在 `NamesrvControllerConfig` 内作配置键，
/// 未装配实际拉取语义。
pub fn cluster_test_request_processor(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    cluster_test_request_processor_with_channel(ctx, request, None)
}

/// `cluster_test_request_processor` 的通道记名版（见 `dispatch_namesrv_request_with_channel`）。
pub fn cluster_test_request_processor_with_channel(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    channel_id: Option<u64>,
) -> RemotingCommand {
    dispatch_inner(ctx, request, true, channel_id)
}

fn dispatch_inner(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    cluster_test: bool,
    channel_id: Option<u64>,
) -> RemotingCommand {
    match RequestCode::from_i32(request.code) {
        Some(RequestCode::PutKvConfig) => put_kv_config(ctx, request),
        Some(RequestCode::GetKvConfig) => get_kv_config(ctx, request),
        Some(RequestCode::DeleteKvConfig) => delete_kv_config(ctx, request),
        Some(RequestCode::GetKvListByNamespace) => get_kv_list_by_namespace(ctx, request),
        Some(RequestCode::RegisterBroker) => register_broker(ctx, request, channel_id),
        Some(RequestCode::GetTopicRouteInfo) => get_route_info_by_topic(ctx, request, cluster_test),
        Some(RequestCode::GetBrokerClusterInfo) => get_broker_cluster_info(ctx, request),
        Some(RequestCode::WipeWritePermOfBroker) => wipe_write_perm_of_broker(ctx, request),
        Some(RequestCode::AddWritePermOfBroker) => add_write_perm_of_broker(ctx, request),
        Some(RequestCode::GetSystemTopicListFromNs) => get_system_topic_list(ctx, request),
        Some(RequestCode::GetUnitTopicList) => get_unit_topic_list(ctx, request),
        Some(RequestCode::GetHasUnitSubTopicList) => get_has_unit_sub_topic_list(ctx, request),
        Some(RequestCode::GetHasUnitSubUnunitTopicList) => {
            get_has_unit_sub_ununit_topic_list(ctx, request)
        }
        Some(RequestCode::UnregisterBroker) => unregister_broker(ctx, request),
        Some(RequestCode::UpdateNamesrvConfig) => update_config(ctx, request),
        Some(RequestCode::GetNamesrvConfig) => get_config(ctx, request),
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
fn register_broker(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    channel_id: Option<u64>,
) -> RemotingCommand {
    if (request.version as i32) >= MQ_VERSION_V3_0_11_ORDINAL {
        register_broker_with_filter_server(ctx, request, channel_id)
    } else {
        register_broker_legacy(ctx, request, channel_id)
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
    channel_id: Option<u64>,
) -> RemotingCommand {
    do_register_broker(ctx, request, true, channel_id)
}

/// Java: `DefaultRequestProcessor#registerBroker`（287-328 行，不带 filterServer）。
///
/// body 为 `TopicConfigSerializeWrapper` JSON；`filterServerTable` 不更新
///（Java 传 null，170-176 行 `filterServerList != null` 门控跳过）。
fn register_broker_legacy(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    channel_id: Option<u64>,
) -> RemotingCommand {
    do_register_broker(ctx, request, false, channel_id)
}

/// 注册公共流程（两分支仅 `with_filter` 不同）：
/// 1. @CFNotNull 缺字段 → SYSTEM_ERROR；2. checksum（bodyCrc32 != 0 才校验，
/// Java 250-261 行）；3. compressed（新分支 inflate 二进制，
/// 旧分支忽略标志恒走 JSON，与 Java 一致）；4. body 解析（wrapper /
/// 裸 DataVersion / 空）；5. 注册；
/// 6. `RegisterBrokerResponseHeader`（haServerAddr / masterAddr）+
/// body=`getKVListByNamespace(ORDER_TOPIC_CONFIG)`（Java 242/323 行，
/// 无表则无 body）+ SUCCESS + remark null。
fn do_register_broker(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    with_filter: bool,
    channel_id: Option<u64>,
) -> RemotingCommand {
    // Java: RegisterBrokerRequestHeader（common/.../protocol/header/namesrv/RegisterBrokerRequestHeader.java）：
    // brokerName/brokerAddr/clusterName/haServerAddr/brokerId 均为 @CFNotNull，
    // bodyCrc32 无注解初值 0（`Integer bodyCrc32 = 0`），checkFields() 为空。
    // decodeCommandCustomHeader（remoting RemotingCommand.java 234-292 行）逐字段
    // try/catch 吞错（缺字段抛 + parse 失败都只记日志，字段留 Java 默认：Long null、
    // Integer 0），故非数字 bodyCrc32 解码失败 → 字段保持默认 0（此处 fail-open 吞掉，
    // 与 Java 同值）；checksum（DefaultRequestProcessor 250-261 行）仅当
    // getBodyCrc32() != 0 才比对，0 直接跳过。此处 fail-closed 仅针对 brokerId：
    // 缺 brokerId 或非数字 → SYSTEM_ERROR（Java 侧后续拆箱 NPE，此处显式拒绝防
    // master 提升，re-vote 接受）；ha 缺 → None（Java null 透传，不以 "" 代替）。
    let cluster_name = request.get_ext_field("clusterName").unwrap_or("");
    let broker_addr = request.get_ext_field("brokerAddr").unwrap_or("");
    let broker_name = request.get_ext_field("brokerName").unwrap_or("");
    let ha_server_addr: Option<&str> = request.get_ext_field("haServerAddr");
    let broker_id: i64 = match request.get_ext_field("brokerId") {
        Some(s) => match s.parse() {
            Ok(v) => v,
            Err(_) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("brokerId format error".into());
                return resp;
            }
        },
        None => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some("brokerId is null".into());
            return resp;
        }
    };

    if cluster_name.is_empty() || broker_addr.is_empty() || broker_name.is_empty() {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("clusterName/brokerAddr/brokerName is null".into());
        return resp;
    }

    // Java: checksum(ctx, request, requestHeader)（250-261 行）——
    // bodyCrc32 == 0（含缺省与非数字解码失败留默认 0）跳过，
    // 否则比对 UtilAll.crc32(body)，失配 → SYSTEM_ERROR + "crc32 not match"
    let body_crc32: i32 = match request.get_ext_field("bodyCrc32") {
        None => 0,
        // decodeCommandCustomHeader 234-292 行逐字段吞错：Integer.parseInt 失败
        // 记日志后字段保持默认 0，此处 unwrap_or(0) 同值（checksum 随即跳过）。
        Some(s) => s.parse().unwrap_or(0),
    };
    if body_crc32 != 0 {
        let actual = request
            .body
            .as_deref()
            // Java: UtilAll.crc32(null)==0（UtilAll.java:241-247 行）——
            // 空 body 按 0 比对，非零 bodyCrc32 即失配拒绝（旧 -1 哨兵误放行已修正）。
            .map(crate::common::message::crc32)
            .unwrap_or(0);
        if actual != body_crc32 {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some("crc32 not match".into());
            return resp;
        }
    }

    // Java: RegisterBrokerRequestHeader.compressed —— 新分支（203-248 行）经
    // RegisterBrokerBody.decode(body, isCompressed) 分流（218-220 行）：
    // true → zlib inflate + 自定义二进制解析（见 decode_compressed_register_body）；
    // body 为空时 Java 同样走空 wrapper（224-227 行），与标志无关。
    // 旧分支（287-328 行）忽略该标志恒走 JSON（此处同样忽略：压缩字节落入
    // JSON 路径即报错，对齐旧分支 fastjson 解码失败上浮）。
    let compressed = request.get_ext_field("compressed").unwrap_or("") == "true";
    let pre_decoded: Option<(
        Vec<TopicConfigEntry>,
        crate::common::data_version::DataVersion,
        Option<Vec<String>>,
    )> = if compressed && with_filter {
        match &request.body {
            Some(body) => match decode_compressed_register_body(body) {
                Ok((topics, data_version, filter_server_list)) => {
                    Some((topics, data_version, Some(filter_server_list)))
                }
                Err(e) => {
                    let mut resp = RemotingCommand::create_response(
                        ResponseCode::SystemError,
                        request.opaque,
                    );
                    resp.remark = Some(e);
                    return resp;
                }
            },
            // Java 224-227 行：body 空 → 空 wrapper（与下述正常路径一致）
            None => None,
        }
    } else {
        None
    };

    // topic 配置 + 版本 + filter 列表：std-only 内联 ext 优先（兼容旧调用链），
    // 否则按版本分支解析 body（Java 218-227/300-307 行：body 缺失 → 空 wrapper）
    let (topics, data_version, filter_server_list) = match pre_decoded {
        Some(v) => v,
        None => match parse_register_broker_body(request, with_filter) {
            Ok(v) => v,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(e);
                return resp;
            }
        },
    };

    let (_, result): (i64, RegisterBrokerResult) = ctx
        .route_info_manager
        .register_broker_with_topic_configs_and_channel(
            cluster_name,
            broker_name,
            broker_id,
            broker_addr,
            ha_server_addr,
            topics,
            data_version,
            filter_server_list,
            channel_id,
        );

    // Java: RegisterBrokerResponseHeader —— haServerAddr / masterAddr
    // （@CFNullable；null 字段不进 ext，与 Java set 语义一致）
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    if let Some(ha) = result.ha_server_addr.as_deref() {
        resp.set_ext_field("haServerAddr", ha);
    }
    if let Some(master) = result.master_addr.as_deref() {
        resp.set_ext_field("masterAddr", master);
    }
    // Java 242/323 行：body=ORDER_TOPIC_CONFIG 命名空间 KV 表（无表则无 body）
    if let Some(json_value) = ctx
        .kv_config_manager
        .get_kv_list_by_namespace(Some(ORDER_TOPIC_CONFIG_NAMESPACE))
    {
        resp.body = Some(json_value);
    }
    resp
}

/// Java: `RegisterBrokerBody.decode(byte[], boolean)` 压缩分支
/// （`common/.../protocol/body/RegisterBrokerBody.java` 98-142 行）——
/// 新分支 `registerBrokerWithFilterServer`（203-248 行）`compressed=true` 时 body
/// 为 zlib 包裹的自定义二进制（`encode(compress=true)` 47-96 行，
/// `Deflater(BEST_COMPRESSION)` 写出）：BE-int 长度 + `DataVersion` JSON、
/// topic 个数 + 每项（BE-int 长度 + `TopicConfig.encode()` 空格串）、
/// BE-int 长度 + filterServer `List` JSON。
///
/// 解码逐段对齐 98-142 行：`InflaterInputStream` 读数（`readInt/readBytes`
/// 144-168 行大端；此处 `zip::uncompress` 先 inflate 整流，再按段切分，
/// 语义等价）→ `DataVersion.decode`（JSON）→ 每项 `new TopicConfig()` +
/// `decode`（见 `parse_compressed_topic_config`）→ filter `parseArray`
/// （130-134 行失败只记日志留空表，此处失败 → 空表，不报错）。
/// 整体失败 → `Err("Failed to decode RegisterBrokerBody: ...")`
///（对齐 Java 218-227 行 `catch (Exception e) throw new
/// RemotingCommandException("Failed to decode RegisterBrokerBody", e)`；
/// 线侧 SYSTEM_ERROR）。
fn decode_compressed_register_body(
    body: &[u8],
) -> Result<
    (
        Vec<TopicConfigEntry>,
        crate::common::data_version::DataVersion,
        Vec<String>,
    ),
    String,
> {
    let fail = |e: String| format!("Failed to decode RegisterBrokerBody: {}", e);
    // Java 103 行：InflaterInputStream 包裹解压（zlib 包裹流校验见 zip::uncompress，
    // 对齐 `Inflater` 的 header/data-check 语义）
    let raw = crate::common::zip::uncompress(body).map_err(|e| fail(e))?;
    let mut pos = 0usize;
    // Java 150-168 行 readBytes/readInt：定长切分，不足即 EOF 失败
    let take = |raw: &[u8], pos: &mut usize, n: usize, what: &str| -> Result<Vec<u8>, String> {
        if *pos + n > raw.len() {
            return Err(fail(format!("{}截断（需 {} 字节，余 {}）", what, n, raw.len() - *pos)));
        }
        let out = raw[*pos..*pos + n].to_vec();
        *pos += n;
        Ok(out)
    };
    let mut take_int = |raw: &[u8], pos: &mut usize, what: &str| -> Result<i32, String> {
        let b = take(raw, pos, 4, what)?;
        // Java 144-148/164-168 行：ByteBuffer 大端
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    };
    // Java 104-106 行：dataVersion 段
    let dv_len = take_int(&raw, &mut pos, "dataVersion 长度")?;
    if dv_len < 0 {
        return Err(fail(format!("dataVersion 长度非法：{}", dv_len)));
    }
    let dv_bytes = take(&raw, &mut pos, dv_len as usize, "dataVersion")?;
    let data_version =
        crate::common::data_version::DataVersion::decode(&dv_bytes).map_err(|e| fail(e))?;
    // Java 112-123 行：topicConfig 个数 + 逐项
    let topic_n = take_int(&raw, &mut pos, "topic 个数")?;
    if topic_n < 0 {
        return Err(fail(format!("topic 个数非法：{}", topic_n)));
    }
    let mut topics = Vec::new();
    for _ in 0..topic_n {
        let len = take_int(&raw, &mut pos, "topic 配置长度")?;
        if len < 0 {
            return Err(fail(format!("topic 配置长度非法：{}", len)));
        }
        let buf = take(&raw, &mut pos, len as usize, "topic 配置")?;
        topics.push(parse_compressed_topic_config(&buf).map_err(|e| fail(e))?);
    }
    // Java 125-136 行：filterServerList JSON 段
    let f_len = take_int(&raw, &mut pos, "filterServerList 长度")?;
    if f_len < 0 {
        return Err(fail(format!("filterServerList 长度非法：{}", f_len)));
    }
    let f_bytes = take(&raw, &mut pos, f_len as usize, "filterServerList")?;
    let f_json =
        String::from_utf8(f_bytes).map_err(|_| fail("filterServerList 非 UTF-8".to_string()))?;
    // Java 130-134 行：parseArray 失败只记日志，留空表（不整体失败）
    let filter_server_list = json_decode_string_array(f_json.trim()).unwrap_or_default();
    Ok((topics, data_version, filter_server_list))
}

/// Java: `TopicConfig#decode`（`common/.../TopicConfig.java` 62-79 行）——
/// `encode()`（47-60 行）空格串 `"topicName readQueueNums writeQueueNums perm
/// topicFilterType"`（`SEPARATOR=" "` 22 行）；`split` 段数非 5 → false
///（此处 `Err`，上浮整包失败）；`topicSysFlag`/`order` 不在串内，
/// 恒默认 0/false（此处 `topic_sys_flag=0`，见 `TopicConfigEntry` 注）。
///
/// `String.split(" ")` 语义：尾部空串丢弃（此处同样处理：
/// `"a "` → 5 段可解，与 Java 一致）；`valueOf` 非法即抛
///（`TopicFilterType.java` 19-22 行仅 `SINGLE_TAG`/`MULTI_TAG`，
/// 此处非法 → `Err` 上浮整包失败）。
fn parse_compressed_topic_config(buf: &[u8]) -> Result<TopicConfigEntry, String> {
    let text = std::str::from_utf8(buf).map_err(|_| "topic 配置非 UTF-8".to_string())?;
    // Java split(SEPARATOR) 尾部空串丢弃语义
    let mut parts: Vec<&str> = text.split(' ').collect();
    while parts.last() == Some(&"") {
        parts.pop();
    }
    if parts.len() != 5 {
        return Err(format!("topic 配置段数非法：{:?}", text));
    }
    let parse = |s: &str, what: &str| {
        s.parse::<i32>()
            .map_err(|_| format!("topic {} 非整数：{}", what, s))
    };
    let read = parse(parts[1], "readQueueNums")?;
    let write = parse(parts[2], "writeQueueNums")?;
    let perm = parse(parts[3], "perm")?;
    if parts[4] != "SINGLE_TAG" && parts[4] != "MULTI_TAG" {
        return Err(format!("topic topicFilterType 非法：{}", parts[4]));
    }
    Ok(TopicConfigEntry::new(parts[0], read, write, perm, 0))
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

/// Java: `DefaultRequestProcessor#unregisterBroker`（330-345 行）——
/// `UnRegisterBrokerRequestHeader` 四字段（@CFNotNull 全校验：
/// brokerName / brokerAddr / clusterName / brokerId）→
/// `routeInfoManager.unregisterBroker(clusterName, brokerAddr, brokerName, brokerId)`
/// 精确摘除（Java 304-362 行）；SUCCESS + remark null。
///
/// 偏差：Java `checkFields()` 为空实现（缺字段只在 `Long brokerId` 拆箱时 NPE；
/// 字符串缺失一路 null 透传进 map 操作）；此处缺任一字段 / brokerId 非数字
/// → SYSTEM_ERROR（与本文件其他 @CFNotNull 分支一致的显式拒绝）。
fn unregister_broker(ctx: &NamesrvRequestContext, request: &RemotingCommand) -> RemotingCommand {
    let cluster_name = request.get_ext_field("clusterName").unwrap_or("");
    let broker_name = request.get_ext_field("brokerName").unwrap_or("");
    let broker_addr = request.get_ext_field("brokerAddr").unwrap_or("");
    let broker_id: Option<i64> = request
        .get_ext_field("brokerId")
        .and_then(|s| s.parse().ok());
    if cluster_name.is_empty()
        || broker_name.is_empty()
        || broker_addr.is_empty()
        || broker_id.is_none()
    {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("clusterName/brokerName/brokerAddr/brokerId is null".into());
        return resp;
    }
    ctx.route_info_manager.unregister_broker(
        cluster_name,
        broker_addr,
        broker_name,
        broker_id.unwrap(),
    );
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// Java: `DefaultRequestProcessor#updateConfig`（533-566 行）——
/// body（`MixAll.DEFAULT_CHARSET`=UTF-8）→ `string2Properties` →
/// `configuration.update`（mergeIfExist 写透）；body 缺失 → 直接 SUCCESS；
/// 转码失败 → SYSTEM_ERROR + "UnsupportedEncodingException …"；
/// 解析失败 → SYSTEM_ERROR + "string2Properties error"；成功恒 remark null。
fn update_config(ctx: &NamesrvRequestContext, request: &RemotingCommand) -> RemotingCommand {
    if let Some(body) = &request.body {
        let text = match String::from_utf8(body.clone()) {
            Ok(t) => t,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(format!("UnsupportedEncodingException {}", e));
                return resp;
            }
        };
        match string2properties(&text) {
            Some(props) => ctx.configuration.update(&props),
            None => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("string2Properties error".into());
                return resp;
            }
        }
    }
    RemotingCommand::create_response(ResponseCode::Success, request.opaque)
}

/// Java: `DefaultRequestProcessor#getConfig`（568-586 行）——
/// body=`configuration.getAllConfigsFormatString()`（非空才带 body；
/// 空/缺 → 无 body）；恒 SUCCESS + remark null。
/// 转码失败分支（Java `UnsupportedEncodingException` catch）std-only 不可达
///（内存 String 即 UTF-8），不建模。
fn get_config(ctx: &NamesrvRequestContext, request: &RemotingCommand) -> RemotingCommand {
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    let content = ctx.configuration.get_all_configs_format_string();
    if !content.is_empty() {
        resp.body = Some(content.into_bytes());
    }
    resp
}

/// Java: `DefaultRequestProcessor#queryBrokerTopicConfig`
/// （RequestCode.QUERY_DATA_VERSION=322；BrokerOuterAPI#needRegister 探询）。
///
/// QueryDataVersionRequestHeader（Java 类四字段均为 @CFNotNull，但
/// `RemotingCommand#decodeCommandCustomHeader` 逐字段吞错、checkFields 为空，
/// 功能路径仅用 brokerAddr）：此处只要求 brokerAddr（Java
/// `queryBrokerTopicConfig`/`isBrokerTopicConfigChanged` 263-285/198-202 行
/// 均只读 brokerAddr；其余缺失或非数字不拒绝）。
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
    // Java 功能语义只用 brokerAddr（RouteInfoManager 198-207 行）；
    // 其余 header 字段缺失/非数字不拒绝。
    let broker_addr = request.get_ext_field("brokerAddr").unwrap_or("");
    if broker_addr.is_empty() {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("brokerAddr is null".into());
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
/// 回填 orderTopicConf —— **仅当 `orderMessageEnable` 时**
///（`namesrvConfig.isOrderMessageEnable()` 门控；默认 false 即不填）；
/// SUCCESS + remark null。未命中（Java 364-365 行
/// foundQueueData&&foundBrokerData 不成立 → topicRouteData null）→
/// TOPIC_NOT_EXIST + remark（370-372 行 FAQ 后缀，见 `FAQ_…` 常量）。
///
/// `cluster_test=true`（`ClusterTestRequestProcessor` 覆盖版）：本地命中同样回填，
/// 但**不受** `orderMessageEnable` 门控（覆盖版无此判断，恒 `setOrderTopicConf`）；
/// 本地未命中 → product-env 拉取（std-only 无 admin 栈，恒视为失败，
/// 见 `cluster_test_request_processor` 偏差注）→ 同样 TOPIC_NOT_EXIST + FAQ 后缀。
fn get_route_info_by_topic(
    ctx: &NamesrvRequestContext,
    request: &RemotingCommand,
    cluster_test: bool,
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
            // Java 355-361 行：orderTopicConf 回填（KV 缺失则不填）；
            // 默认分支门控只读 live `namesrvConfig.isOrderMessageEnable()`
            //（Java 356 行；`ctx.configuration` 为其 std-only 对等物，
            // UPDATE 翻转即时生效）；`NamesrvRequestContext.order_message_enable`
            // 快照位不参与（生产 UPDATE 路径只翻 live 位），
            // cluster-test 覆盖版恒填（覆盖版无此判断）。
            if cluster_test || ctx.configuration.is_order_message_enable() {
                if let Some(conf) = ctx
                    .kv_config_manager
                    .get_kv_config(Some(ORDER_TOPIC_CONFIG_NAMESPACE), Some(topic))
                {
                    route.order_topic_conf = Some(conf);
                }
            }
            let mut resp =
                RemotingCommand::create_response(ResponseCode::Success, request.opaque);
            resp.body = Some(route.encode_json().into_bytes());
            resp
        }
        None => {
            // Java 370-372 行（含 FAQ 后缀的长 remark；cluster-test 拉取失败同文案）
            let mut resp =
                RemotingCommand::create_response(ResponseCode::TopicNotExist, request.opaque);
            resp.remark = Some(format!(
                "No topic route info in name server for the topic: {}{}",
                topic, FAQ_SUGGEST_TODO_APPLY_TOPIC
            ));
            resp
        }
    }
}

/// Java: `DefaultRequestProcessor#getBrokerClusterInfo`（376-385 行）——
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

/// Java: `DefaultRequestProcessor#wipeWritePermOfBroker`（387-407 行）——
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

/// Java: `DefaultRequestProcessor#addWritePermOfBroker`（409-425 行）——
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
        // configuration 落盘同样走独占 temp 路径（update 写透不污染他处）
        let mut sp = std::env::temp_dir();
        sp.push(format!(
            "arookieofc-namesrv-config-{}-{}.properties",
            std::process::id(),
            n
        ));
        let _ = std::fs::remove_file(&sp);
        let controller_config = NamesrvControllerConfig {
            config_store_path: sp.to_string_lossy().into_owned(),
            ..NamesrvControllerConfig::java_defaults()
        };
        NamesrvRequestContext {
            route_info_manager: Arc::new(RouteInfoManager::new()),
            kv_config_manager: Arc::new(KVConfigManager::new(
                p.to_string_lossy().into_owned(),
            )),
            configuration: Arc::new(NamesrvConfiguration::new(&controller_config)),
            // Java 默认 orderMessageEnable=false；需回填的单测显式置 true
            order_message_enable: false,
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

    /// Java: master 注册 → SUCCESS + 无 haServerAddr/masterAddr（@CFNullable null 省略）；
/// slave 后续注册 → 回填 master 地址（RegisterBrokerResponseHeader）
    #[test]
    fn register_master_then_slave_over_network() {
        let c = ctx();
        let req = register_request("127.0.0.1:10911", 0, "TopicTest:4:4,OrderTopic:2:2");
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.get_ext_field("haServerAddr"), None);
        assert_eq!(resp.get_ext_field("masterAddr"), None);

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

        // 缺 brokerAddr → SYSTEM_ERROR；仅 brokerAddr 即可（其余缺失/非数字不拒绝）
        let missing = RemotingCommand::create_request(RequestCode::QueryDataVersion);
        let resp4 = namesrv_request_processor(&c, &missing);
        assert_eq!(resp4.code, ResponseCode::SystemError as i32);
        let mut addr_only = RemotingCommand::create_request(RequestCode::QueryDataVersion);
        addr_only.set_ext_field("brokerAddr", "127.0.0.1:10911");
        addr_only.set_ext_field("brokerId", "not-a-number");
        addr_only.body = Some(dv.encode());
        let resp5 = namesrv_request_processor(&c, &addr_only);
        assert_eq!(resp5.code, ResponseCode::Success as i32);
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

    /// Java: REGISTER_BROKER 版本分叉 —— version>=V3_0_11（序数 37，
    /// 见 `MQ_VERSION_V3_0_11_ORDINAL` 注）走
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
        new_req.version = 40; // >= 37（V3_0_11）→ 新分支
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
        old_req.version = 36; // V3_0_11_SNAPSHOT → 旧分支
        old_req.body = Some(body_with("9.9.9.9:1"));
        assert_eq!(namesrv_request_processor(&c, &old_req).code, ResponseCode::Success as i32);
        let route2 = c.route_info_manager.get_route_info("TopicTest").unwrap();
        assert_eq!(
            route2.filter_server_table.get("127.0.0.1:10911"),
            Some(&vec!["10.0.0.2:8080".to_string()]),
            "旧分支不更新 filterServerTable"
        );
    }

    /// Java: `MQVersion.value2Version(v).ordinal() >= V3_0_11.ordinal()` ——
    /// 边界钉住：36（V3_0_11_SNAPSHOT）走旧分支（filter 不动），
    /// 37（V3_0_11）走新分支（filter 落表）。
    #[test]
    fn register_version_fork_boundary_36_37() {
        let wrapper = "{\"dataVersion\":{\"counter\":1,\"timestamp\":2},\"topicConfigTable\":{\"TopicTest\":{\"topicName\":\"TopicTest\",\"readQueueNums\":4,\"writeQueueNums\":4,\"perm\":6,\"topicSysFlag\":0}}}";
        let body_with = |addr: &str| {
            format!(
                "{{\"topicConfigSerializeWrapper\":{},\"filterServerList\":[\"{}\"]}}",
                wrapper, addr
            )
            .into_bytes()
        };
        let reg = |version: i16, addr: &str| {
            let mut req = RemotingCommand::create_request(RequestCode::RegisterBroker);
            req.set_ext_field("clusterName", "DefaultCluster");
            req.set_ext_field("brokerName", "broker-a");
            req.set_ext_field("brokerAddr", "127.0.0.1:10911");
            req.set_ext_field("haServerAddr", "127.0.0.1:10912");
            req.set_ext_field("brokerId", "0");
            req.version = version;
            req.body = Some(body_with(addr));
            req
        };
        // 36 → 旧分支：filterServerList 被忽略（Java 传 null）
        let c36 = ctx();
        assert_eq!(
            namesrv_request_processor(&c36, &reg(36, "10.0.0.36:1")).code,
            ResponseCode::Success as i32
        );
        let route36 = c36.route_info_manager.get_route_info("TopicTest").unwrap();
        assert!(
            route36
                .filter_server_table
                .get("127.0.0.1:10911")
                .map(|v| v.is_empty())
                .unwrap_or(true),
            "36 走旧分支，filter 不得落表"
        );
        // 37 → 新分支：filterServerList 落表
        let c37 = ctx();
        assert_eq!(
            namesrv_request_processor(&c37, &reg(37, "10.0.0.37:1")).code,
            ResponseCode::Success as i32
        );
        let route37 = c37.route_info_manager.get_route_info("TopicTest").unwrap();
        assert_eq!(
            route37.filter_server_table.get("127.0.0.1:10911"),
            Some(&vec!["10.0.0.37:1".to_string()]),
            "37 走新分支，filter 落表"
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

    /// Java: `UtilAll#crc32(null)==0`（`UtilAll.java:241-247` 行）+
    /// checksum（`DefaultRequestProcessor#checksum` 250-261 行）——
    /// 空 body 按 0 比对：非零 bodyCrc32（含旧 -1 哨兵）即失配拒绝，
    /// 仅 bodyCrc32 缺省/0 跳过校验。
    #[test]
    fn register_checksum_null_body_nonzero_rejected() {
        let c = ctx();
        let fill_null = |crc_text: Option<String>| {
            let mut req = RemotingCommand::create_request(RequestCode::RegisterBroker);
            req.set_ext_field("clusterName", "DefaultCluster");
            req.set_ext_field("brokerName", "broker-a");
            req.set_ext_field("brokerAddr", "127.0.0.1:10911");
            req.set_ext_field("haServerAddr", "127.0.0.1:10912");
            req.set_ext_field("brokerId", "0");
            req.body = None;
            if let Some(v) = crc_text {
                req.set_ext_field("bodyCrc32", &v);
            }
            req
        };

        // 空 body + 非零 bodyCrc32 → 失配拒绝
        let resp = namesrv_request_processor(&c, &fill_null(Some("12345".to_string())));
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("crc32 not match"));

        // 空 body + 旧 -1 哨兵 → 同样拒绝（Java crc32(null)==0，-1 非法）
        let resp = namesrv_request_processor(&c, &fill_null(Some("-1".to_string())));
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("crc32 not match"));

        // 空 body + 缺省 bodyCrc32（=0）→ 跳过校验放行
        let ok = namesrv_request_processor(&c, &fill_null(None));
        assert_eq!(ok.code, ResponseCode::Success as i32);
    }

    /// Java `RegisterBrokerBody.encode(true)`（47-96 行）压缩体构造：
    /// 各段 BE-int 长度前缀（`convertIntToByteArray` 144-148 行大端），
    /// 整体再经 zlib 包裹（Java `Deflater(BEST_COMPRESSION)`；
    /// 此处 `zip::compress_level(_, 9)` 同为合法 RFC1950 流，线格式互通）。
    fn compressed_register_body(
        counter: i64,
        timestamp: i64,
        topics: &[(&str, i32, i32, i32, &str)],
        filter_json: &str,
    ) -> Vec<u8> {
        let mut raw = Vec::new();
        let dv = format!("{{\"counter\":{},\"timestamp\":{}}}", counter, timestamp);
        raw.extend_from_slice(&(dv.len() as i32).to_be_bytes());
        raw.extend_from_slice(dv.as_bytes());
        raw.extend_from_slice(&(topics.len() as i32).to_be_bytes());
        for (name, r, w, perm, ftype) in topics {
            // Java `TopicConfig.encode()` 47-60 行空格串
            let s = format!("{} {} {} {} {}", name, r, w, perm, ftype);
            raw.extend_from_slice(&(s.len() as i32).to_be_bytes());
            raw.extend_from_slice(s.as_bytes());
        }
        raw.extend_from_slice(&(filter_json.len() as i32).to_be_bytes());
        raw.extend_from_slice(filter_json.as_bytes());
        crate::common::zip::compress_level(&raw, 9).expect("测试压缩体须合法")
    }

    fn compressed_register_request(body: Vec<u8>, version: i16) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::RegisterBroker);
        req.set_ext_field("clusterName", "DefaultCluster");
        req.set_ext_field("brokerName", "broker-a");
        req.set_ext_field("brokerAddr", "127.0.0.1:10911");
        req.set_ext_field("haServerAddr", "127.0.0.1:10912");
        req.set_ext_field("brokerId", "0");
        req.set_ext_field("compressed", "true");
        req.version = version;
        req.body = Some(body);
        req
    }

    /// Java `registerBrokerWithFilterServer` 203-248 行 +
    /// `RegisterBrokerBody.decode(body, true)` 98-142 行：
    /// compressed=true 的 body 经 inflate 后注册，topic/版本/filter 落表。
    #[test]
    fn register_compressed_body_inflates_and_registers() {
        let c = ctx();
        let req = compressed_register_request(
            compressed_register_body(
                7,
                123456,
                &[
                    ("TopicTest", 4, 4, 6, "SINGLE_TAG"),
                    ("OrderTopic", 2, 2, 4, "MULTI_TAG"),
                ],
                "[\"10.0.0.2:8080\"]",
            ),
            40, // >= 37（V3_0_11）→ 新分支
        );
        assert_eq!(
            namesrv_request_processor(&c, &req).code,
            ResponseCode::Success as i32
        );
        let route = c
            .route_info_manager
            .get_route_info("TopicTest")
            .expect("压缩注册须建路由");
        assert_eq!(route.queue_datas[0].read_queue_nums, 4);
        assert_eq!(route.queue_datas[0].write_queue_nums, 4);
        assert_eq!(route.queue_datas[0].perm, 6);
        assert_eq!(
            route.filter_server_table.get("127.0.0.1:10911"),
            Some(&vec!["10.0.0.2:8080".to_string()]),
            "压缩体 filter 落表"
        );
        // 版本落 live 表（QUERY_DATA_VERSION 探询可见；DataVersion 104-109 行回填）
        let stored = c
            .route_info_manager
            .query_broker_topic_config("127.0.0.1:10911")
            .expect("版本须入库");
        assert_eq!(stored.counter(), 7);
        assert_eq!(stored.timestamp(), 123456);
        assert!(
            c.route_info_manager.get_route_info("OrderTopic").is_some(),
            "压缩体多 topic 均建路由"
        );
    }

    /// 压缩分支失败面：zlib 损坏 / 内容截断 / 非法 topic 串 → SYSTEM_ERROR +
    /// "Failed to decode RegisterBrokerBody"（对齐 Java 218-220 行
    /// `RemotingCommandException("Failed to decode RegisterBrokerBody", e)`）；
    /// filter 段非法 JSON 只留空表不整体失败（Java 130-134 行记日志语义）；
    /// compressed=true 但 body 为空 → 空 wrapper 注册成功（Java 224-227 行）。
    #[test]
    fn register_compressed_body_failures_and_tolerances() {
        // zlib 头损坏 → inflate 失败
        let c = ctx();
        let bad = compressed_register_request(vec![0x00, 0x01, 0x02, 0x03], 40);
        let resp = namesrv_request_processor(&c, &bad);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert!(
            resp.remark.unwrap().contains("Failed to decode RegisterBrokerBody"),
            "须为整包解码失败文案"
        );
        // 合法 zlib 但内容截断（非二进制格式）→ 段切分失败
        let cut = compressed_register_request(
            crate::common::zip::compress_level(b"abc", 9).unwrap(),
            40,
        );
        let resp2 = namesrv_request_processor(&c, &cut);
        assert_eq!(resp2.code, ResponseCode::SystemError as i32);
        assert!(resp2.remark.unwrap().contains("Failed to decode RegisterBrokerBody"));
        // 非法 topic 串（段数非 5）→ 整包失败（Java decode 返回 false 上浮）
        let bad_topic = compressed_register_request(
            compressed_register_body(1, 2, &[("broken entry", 0, 0, 0, "x")], "[]"),
            40,
        );
        // "broken entry" 含空格 → 切分为 ["broken","entry"] 非 5 段 → 失败
        let resp3 = namesrv_request_processor(&c, &bad_topic);
        assert_eq!(resp3.code, ResponseCode::SystemError as i32);
        assert!(resp3.remark.unwrap().contains("Failed to decode RegisterBrokerBody"));

        // filter 段非法 JSON → 空表容忍，注册成功（Java 130-134 行）
        let c2 = ctx();
        let toler = compressed_register_request(
            compressed_register_body(1, 2, &[("TopicTest", 4, 4, 6, "SINGLE_TAG")], "not json"),
            40,
        );
        assert_eq!(
            namesrv_request_processor(&c2, &toler).code,
            ResponseCode::Success as i32
        );
        let route = c2.route_info_manager.get_route_info("TopicTest").unwrap();
        assert!(
            route.filter_server_table.get("127.0.0.1:10911").unwrap().is_empty(),
            "filter 非法则留空表"
        );

        // compressed=true 但 body 为空 → 空 wrapper，注册成功无路由
        let c3 = ctx();
        let mut empty = compressed_register_request(vec![], 40);
        empty.body = None;
        assert_eq!(
            namesrv_request_processor(&c3, &empty).code,
            ResponseCode::Success as i32
        );
        assert!(c3.route_info_manager.get_route_info("TopicTest").is_none());
    }

    /// 旧分支（287-328 行）忽略 compressed 标志恒走 JSON：
    /// JSON 体 + compressed=true 同样成功（Java 不读标志）；
    /// 压缩字节落入 JSON 路径即报错（对齐旧分支 fastjson 解码失败上浮）。
    #[test]
    fn register_legacy_branch_ignores_compressed_flag() {
        // JSON 体 + compressed=true → 成功
        let c = ctx();
        let wrapper = "{\"dataVersion\":{\"counter\":1,\"timestamp\":2},\"topicConfigTable\":{\"TopicTest\":{\"topicName\":\"TopicTest\",\"readQueueNums\":4,\"writeQueueNums\":4,\"perm\":6,\"topicSysFlag\":0}}}";
        let mut req = RemotingCommand::create_request(RequestCode::RegisterBroker);
        req.set_ext_field("clusterName", "DefaultCluster");
        req.set_ext_field("brokerName", "broker-a");
        req.set_ext_field("brokerAddr", "127.0.0.1:10911");
        req.set_ext_field("haServerAddr", "127.0.0.1:10912");
        req.set_ext_field("brokerId", "0");
        req.set_ext_field("compressed", "true");
        req.body = Some(wrapper.as_bytes().to_vec());
        // version 默认 0 → 旧分支
        assert_eq!(
            namesrv_request_processor(&c, &req).code,
            ResponseCode::Success as i32
        );
        assert!(c.route_info_manager.get_route_info("TopicTest").is_some());
        // 压缩字节 + 旧分支 → SYSTEM_ERROR（JSON 路径解码失败）
        let c2 = ctx();
        let mut req2 = RemotingCommand::create_request(RequestCode::RegisterBroker);
        req2.set_ext_field("clusterName", "DefaultCluster");
        req2.set_ext_field("brokerName", "broker-a");
        req2.set_ext_field("brokerAddr", "127.0.0.1:10911");
        req2.set_ext_field("haServerAddr", "127.0.0.1:10912");
        req2.set_ext_field("brokerId", "0");
        req2.set_ext_field("compressed", "true");
        req2.body = Some(compressed_register_body(
            1,
            2,
            &[("TopicTest", 4, 4, 6, "SINGLE_TAG")],
            "[]",
        ));
        assert_eq!(
            namesrv_request_processor(&c2, &req2).code,
            ResponseCode::SystemError as i32
        );
    }

    /// Java decodeCommandCustomHeader（remoting RemotingCommand.java 234-292 行）
    /// 逐字段吞错 + checksum（DefaultRequestProcessor 250-261 行）仅非 0 比对 ——
    /// 非数字 bodyCrc32 解码失败留默认 0 → checksum 跳过 → 注册 SUCCESS；
    /// brokerId 仍 fail-closed（缺/非数字 → SYSTEM_ERROR，re-vote 接受）。
    #[test]
    fn register_strict_broker_id_and_body_crc32() {
        let c = ctx();
        let mut bad_id = register_request("127.0.0.1:10911", 0, "TopicTest:4:4");
        bad_id.set_ext_field("brokerId", "abc");
        let resp = namesrv_request_processor(&c, &bad_id);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        let mut missing_id = register_request("127.0.0.1:10911", 0, "TopicTest:4:4");
        missing_id.ext_fields.remove("brokerId");
        assert_eq!(
            namesrv_request_processor(&c, &missing_id).code,
            ResponseCode::SystemError as i32
        );
        let mut bad_crc = register_request("127.0.0.1:10911", 0, "TopicTest:4:4");
        bad_crc.set_ext_field("bodyCrc32", "xyz");
        // 非数字 bodyCrc32 → Java 解码吞错留 0 → checksum 跳过 → SUCCESS
        //（checksum 旁路不成立：0 即“无校验”，与缺省一致）
        assert_eq!(
            namesrv_request_processor(&c, &bad_crc).code,
            ResponseCode::Success as i32
        );
        // 缺 haServerAddr 即 Java null 透传：注册成功，live 表记 None
        let mut no_ha = register_request("127.0.0.1:10911", 0, "TopicTest:4:4");
        no_ha.ext_fields.remove("haServerAddr");
        assert_eq!(
            namesrv_request_processor(&c, &no_ha).code,
            ResponseCode::Success as i32
        );
    }

    #[test]
    fn update_config_rejects_non_utf8_body() {
        let c = ctx();
        let mut req = RemotingCommand::create_request(RequestCode::UpdateNamesrvConfig);
        req.body = Some(vec![0xFF, 0xFE, 0x00]);
        let resp = namesrv_request_processor(&c, &req);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert!(resp.remark.unwrap().contains("UnsupportedEncodingException"));
    }

    #[test]
    fn production_register_without_channel_reaped_via_addr_fallback() {
        let c = ctx();
        let req = register_request("127.0.0.1:10911", 0, "TopicTest:4:4");
        assert_eq!(
            namesrv_request_processor(&c, &req).code,
            ResponseCode::Success as i32
        );
        // 生产路径无 channel token（None）：on_channel_destroy 按地址回退摘除
        c.route_info_manager
            .on_channel_destroy("127.0.0.1:10911", None);
        assert!(c.route_info_manager.get_route_info("TopicTest").is_none());
    }

    /// 生产路径记名注册 → 按身份摘除（Java `RouteInfoManager#onChannelDestroy`
    /// 462-476 行 `channel ==` 定位；上报的对端地址错位为临时端口亦不影响，
    /// 身份命中即摘真实条目）。
    #[test]
    fn production_register_with_token_then_destroy_by_token_removes() {
        let c = ctx();
        let req = register_request("127.0.0.1:10911", 0, "TopicTest:4:4");
        assert_eq!(
            dispatch_namesrv_request_with_channel(&c, &req, false, Some(7)).code,
            ResponseCode::Success as i32
        );
        assert!(c.route_info_manager.get_route_info("TopicTest").is_some());
        c.route_info_manager.on_channel_destroy("10.9.9.9:9999", Some(7));
        assert!(c.route_info_manager.get_route_info("TopicTest").is_none());
    }

    /// 陈旧 close 不得误删重注册 broker：同一地址新连接重注册（新身份覆盖 live），
    /// 旧连接迟到 close 按旧身份定位落空 → 回退键为临时对端地址 → 不命中 →
    /// 路由保留（Java 479-484 行回退语义）；新身份 close 才摘除。
    #[test]
    fn stale_close_after_reregister_does_not_reap() {
        let c = ctx();
        let req = register_request("127.0.0.1:10911", 0, "TopicTest:4:4");
        assert_eq!(
            dispatch_namesrv_request_with_channel(&c, &req, false, Some(7)).code,
            ResponseCode::Success as i32
        );
        assert_eq!(
            dispatch_namesrv_request_with_channel(&c, &req, false, Some(8)).code,
            ResponseCode::Success as i32
        );
        // 旧连接迟到 close：旧身份已不在 live 表 → 回退临时地址 → 不命中 → 保留
        c.route_info_manager.on_channel_destroy("10.9.9.9:9999", Some(7));
        assert!(
            c.route_info_manager.get_route_info("TopicTest").is_some(),
            "陈旧 close 不得误删重注册 broker"
        );
        // 新身份 close：命中 → 摘除
        c.route_info_manager.on_channel_destroy("10.9.9.9:9999", Some(8));
        assert!(c.route_info_manager.get_route_info("TopicTest").is_none());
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
    /// 才回填 orderTopicConf，否则 body 无该键；**门控**：只读 live
    /// `orderMessageEnable`（`UPDATE` 翻转后回填；快照位不参与）；
    /// cluster-test 覆盖版恒填。
    #[test]
    fn route_order_topic_conf_fill() {
        // 门控开（经 UPDATE 翻 live 位）：回填发生
        let c = ctx();
        let mut upd = RemotingCommand::create_request(RequestCode::UpdateNamesrvConfig);
        upd.body = Some("orderMessageEnable=true\n".into());
        assert_eq!(
            namesrv_request_processor(&c, &upd).code,
            ResponseCode::Success as i32
        );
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

    /// Java 356 行门控只读 live 值：快照位为 true 但 live 为 false 时
    /// 不得回填（OR 门收窄回归钉；生产 UPDATE 路径只翻 live 位）。
    #[test]
    fn route_order_fill_ignores_snapshot_bit() {
        let mut c = ctx();
        c.order_message_enable = true; // 快照位（UPDATE 不翻此位，不参与门控）
        let mut put = RemotingCommand::create_request(RequestCode::PutKvConfig);
        put.set_ext_field("namespace", "ORDER_TOPIC_CONFIG");
        put.set_ext_field("key", "TopicTest");
        put.set_ext_field("value", "broker-a:8");
        namesrv_request_processor(&c, &put);
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));

        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        let route = TopicRouteData::decode_body(
            &namesrv_request_processor(&c, &q).body.expect("路由必须带 body"),
        )
        .unwrap();
        assert!(
            route.order_topic_conf.is_none(),
            "快照位 true 但 live 关：不得回填"
        );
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

    /// Java 355-361 行门控：默认 orderMessageEnable=false → 即使 KV 有值也不回填；
    /// 缺 topic（@CFNotNull）→ SYSTEM_ERROR；未命中 → TOPIC_NOT_EXIST + FAQ 后缀。
    #[test]
    fn route_order_fill_gated_off_by_default() {
        let c = ctx(); // 默认 false
        let mut put = RemotingCommand::create_request(RequestCode::PutKvConfig);
        put.set_ext_field("namespace", "ORDER_TOPIC_CONFIG");
        put.set_ext_field("key", "TopicTest");
        put.set_ext_field("value", "broker-a:8");
        namesrv_request_processor(&c, &put);
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));

        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        let route = TopicRouteData::decode_body(
            &namesrv_request_processor(&c, &q).body.expect("路由必须带 body"),
        )
        .unwrap();
        assert!(
            route.order_topic_conf.is_none(),
            "默认门控关闭，不得回填 orderTopicConf"
        );

        // 未命中 remark 含 FAQ 后缀（Java 370-372 行 suggestTodo 文案）
        let mut miss = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        miss.set_ext_field("topic", "NoSuchTopic");
        let resp = namesrv_request_processor(&c, &miss);
        assert_eq!(resp.code, ResponseCode::TopicNotExist as i32);
        let remark = resp.remark.expect("TOPIC_NOT_EXIST 必须带 remark");
        assert!(remark.contains("No topic route info in name server for the topic: NoSuchTopic"));
        assert!(
            remark.contains("http://rocketmq.apache.org/docs/faq/"),
            "FAQ 后缀缺失：{}",
            remark
        );
    }

    /// Java `ClusterTestRequestProcessor#getRouteInfoByTopic` —— 覆盖版恒回填
    ///（不受 orderMessageEnable 门控）；本地未命中 → TOPIC_NOT_EXIST + FAQ 后缀
    ///（product-env 拉取无 admin 栈，恒视为失败）。
    /// `dispatch_namesrv_request` 按 cluster_test 分流。
    #[test]
    fn cluster_test_request_processor_overrides_route_fill() {
        let c = ctx(); // 门控默认关；cluster-test 版仍须填
        let mut put = RemotingCommand::create_request(RequestCode::PutKvConfig);
        put.set_ext_field("namespace", "ORDER_TOPIC_CONFIG");
        put.set_ext_field("key", "TopicTest");
        put.set_ext_field("value", "broker-a:8");
        namesrv_request_processor(&c, &put);
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));

        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        // dispatch 分流：false → 默认版（不填），true → cluster-test 版（填）
        let plain = TopicRouteData::decode_body(
            &dispatch_namesrv_request(&c, &q, false).body.expect("路由必须带 body"),
        )
        .unwrap();
        assert!(plain.order_topic_conf.is_none(), "默认版门控关闭不填");
        let routed = TopicRouteData::decode_body(
            &dispatch_namesrv_request(&c, &q, true).body.expect("路由必须带 body"),
        )
        .unwrap();
        assert_eq!(
            routed.order_topic_conf.as_deref(),
            Some("broker-a:8"),
            "cluster-test 版恒回填"
        );

        // 未命中同样 TOPIC_NOT_EXIST + FAQ 后缀
        let mut miss = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        miss.set_ext_field("topic", "NoSuchTopic");
        let resp = cluster_test_request_processor(&c, &miss);
        assert_eq!(resp.code, ResponseCode::TopicNotExist as i32);
        assert!(
            resp.remark.unwrap().contains("http://rocketmq.apache.org/docs/faq/"),
            "cluster-test 未命中同样带 FAQ 后缀"
        );
    }

    /// Java `unregisterBroker` 330-345 行 —— 四字段精确摘除：
    /// 摘 slave 不影响 master；缺任一字段 / brokerId 非数字 → SYSTEM_ERROR。
    #[test]
    fn unregister_broker_precise_four_fields() {
        let c = ctx();
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));
        let mut slave = RemotingCommand::create_request(RequestCode::RegisterBroker);
        slave.set_ext_field("clusterName", "DefaultCluster");
        slave.set_ext_field("brokerName", "broker-a");
        slave.set_ext_field("brokerAddr", "127.0.0.1:10921");
        slave.set_ext_field("brokerId", "1");
        slave.set_ext_field("topicConfigList", "");
        namesrv_request_processor(&c, &slave);

        let mut unreg = RemotingCommand::create_request(RequestCode::UnregisterBroker);
        unreg.set_ext_field("clusterName", "DefaultCluster");
        unreg.set_ext_field("brokerName", "broker-a");
        unreg.set_ext_field("brokerAddr", "127.0.0.1:10921");
        unreg.set_ext_field("brokerId", "1");
        let resp = namesrv_request_processor(&c, &unreg);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none(), "Java 原文 setRemark(null)");
        let route = c.route_info_manager.get_route_info("TopicTest").expect("master 路由保留");
        assert_eq!(route.broker_datas[0].broker_addrs.len(), 1);
        assert!(route.broker_datas[0].broker_addrs.contains_key(&0));

        // 精确性：同地址不同 Id 不得误伤 —— 仍在的 master 按错 Id 摘 → 无操作
        let mut wrong_id = RemotingCommand::create_request(RequestCode::UnregisterBroker);
        wrong_id.set_ext_field("clusterName", "DefaultCluster");
        wrong_id.set_ext_field("brokerName", "broker-a");
        wrong_id.set_ext_field("brokerAddr", "127.0.0.1:10911");
        wrong_id.set_ext_field("brokerId", "1"); // master 实际 Id=0
        assert_eq!(
            namesrv_request_processor(&c, &wrong_id).code,
            ResponseCode::Success as i32
        );
        assert!(
            c.route_info_manager.get_route_info("TopicTest").is_some(),
            "Id 不符不得摘除该地址条目"
        );

        // 缺字段 → SYSTEM_ERROR
        for missing in ["clusterName", "brokerName", "brokerAddr", "brokerId"] {
            let mut bad = RemotingCommand::create_request(RequestCode::UnregisterBroker);
            bad.set_ext_field("clusterName", "DefaultCluster");
            bad.set_ext_field("brokerName", "broker-a");
            bad.set_ext_field("brokerAddr", "127.0.0.1:10911");
            bad.set_ext_field("brokerId", "0");
            bad.ext_fields.remove(missing);
            assert_eq!(
                namesrv_request_processor(&c, &bad).code,
                ResponseCode::SystemError as i32,
                "缺 {} 须 SYSTEM_ERROR",
                missing
            );
        }
        // brokerId 非数字 → SYSTEM_ERROR
        let mut nan = RemotingCommand::create_request(RequestCode::UnregisterBroker);
        nan.set_ext_field("clusterName", "DefaultCluster");
        nan.set_ext_field("brokerName", "broker-a");
        nan.set_ext_field("brokerAddr", "127.0.0.1:10911");
        nan.set_ext_field("brokerId", "abc");
        assert_eq!(
            namesrv_request_processor(&c, &nan).code,
            ResponseCode::SystemError as i32
        );
    }

    /// Java `updateConfig` / `getConfig`（533-586 行）——
    /// update 已有键生效 + 版本推进 + 写透落盘；未知键丢弃；
    /// 空 body 更新直接 SUCCESS；get 回读全量 `k=v` 行。
    #[test]
    fn update_and_get_namesrv_config_roundtrip() {
        let c = ctx();
        let before = c.configuration.data_version_counter();
        let mut upd = RemotingCommand::create_request(RequestCode::UpdateNamesrvConfig);
        upd.body = Some("orderMessageEnable=true\nproductEnvName=test-center\n".into());
        let resp = namesrv_request_processor(&c, &upd);
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert!(resp.remark.is_none(), "Java 原文 setRemark(null)");
        assert_eq!(
            c.configuration.data_version_counter(),
            before + 1,
            "update 推进版本"
        );

        let get = RemotingCommand::create_request(RequestCode::GetNamesrvConfig);
        let resp2 = namesrv_request_processor(&c, &get);
        assert_eq!(resp2.code, ResponseCode::Success as i32);
        assert!(resp2.remark.is_none());
        let text = String::from_utf8(resp2.body.expect("get 必须带 body")).unwrap();
        assert!(text.contains("orderMessageEnable=true"), "更新生效：{}", text);
        assert!(text.contains("productEnvName=test-center"), "更新生效：{}", text);
        assert!(text.contains("clusterTest=false"), "未动键保留：{}", text);
    }

    /// update 未知键丢弃（Java `mergeIfExist` 语义）；空 body 直接 SUCCESS；
    /// 残缺 `\u` 转义 → "string2Properties error"。
    #[test]
    fn update_config_drops_unknown_keys_and_empty_body() {
        let c = ctx();
        let before = c.configuration.data_version_counter();
        // 未知键：丢弃但整体仍 SUCCESS（Java 无报错路径）
        let mut upd = RemotingCommand::create_request(RequestCode::UpdateNamesrvConfig);
        upd.body = Some("noSuchKey=1\norderMessageEnable=true\n".into());
        assert_eq!(
            namesrv_request_processor(&c, &upd).code,
            ResponseCode::Success as i32
        );
        let text = String::from_utf8(
            namesrv_request_processor(
                &c,
                &RemotingCommand::create_request(RequestCode::GetNamesrvConfig),
            )
            .body
            .unwrap(),
        )
        .unwrap();
        assert!(!text.contains("noSuchKey"), "未知键不得入库：{}", text);
        assert!(text.contains("orderMessageEnable=true"));
        assert_eq!(c.configuration.data_version_counter(), before + 1);

        // 空 body → 直接 SUCCESS（Java body null 路径）
        let empty = RemotingCommand::create_request(RequestCode::UpdateNamesrvConfig);
        assert_eq!(
            namesrv_request_processor(&c, &empty).code,
            ResponseCode::Success as i32
        );

        // 残缺 \u 转义 → SYSTEM_ERROR + "string2Properties error"
        let mut bad = RemotingCommand::create_request(RequestCode::UpdateNamesrvConfig);
        bad.body = Some("orderMessageEnable=\\u12\n".into());
        let resp = namesrv_request_processor(&c, &bad);
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("string2Properties error"));
    }

    /// update 写透落盘：落盘文件内容与 get 回读一致（Java `persist` 语义）。
    #[test]
    fn update_config_persists_to_store_path() {
        let c = ctx();
        let mut upd = RemotingCommand::create_request(RequestCode::UpdateNamesrvConfig);
        upd.body = Some("productEnvName=persist-check\n".into());
        assert_eq!(
            namesrv_request_processor(&c, &upd).code,
            ResponseCode::Success as i32
        );
        let via_get = String::from_utf8(
            namesrv_request_processor(
                &c,
                &RemotingCommand::create_request(RequestCode::GetNamesrvConfig),
            )
            .body
            .unwrap(),
        )
        .unwrap();
        // store_path 即 ctx 内 configuration 的落盘目标：找 namesrv 目录下最新文件太间接，
        // 此处断言 get 回读含更新值（persist 与 get 同源 `getAllConfigsInternal`）
        assert!(via_get.contains("productEnvName=persist-check"));
        // 落盘文件与回读一致（Java `persist` 写 `getAllConfigsInternal` 串）
        let on_disk =
            std::fs::read_to_string(c.configuration.store_path()).expect("update 须写透落盘");
        assert_eq!(on_disk, via_get, "落盘内容与 get 回读一致");
    }

    /// Java `NamesrvController` 构造 + `Configuration#update`（174-198 行）——
    /// UPDATE 已知名 namesrv 键经 `properties2Object` 落 live 对象，
    /// `getRouteInfoByTopic` 355-361 行门控即时翻转（只读 live，快照位不参与）。
    #[test]
    fn update_order_message_enable_flips_route_gating() {
        let c = ctx(); // 快照位与 live 位默认皆 false
        let mut put = RemotingCommand::create_request(RequestCode::PutKvConfig);
        put.set_ext_field("namespace", "ORDER_TOPIC_CONFIG");
        put.set_ext_field("key", "TopicTest");
        put.set_ext_field("value", "broker-a:8");
        namesrv_request_processor(&c, &put);
        namesrv_request_processor(&c, &register_request("127.0.0.1:10911", 0, "TopicTest:4:4"));
        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        let before = TopicRouteData::decode_body(
            &namesrv_request_processor(&c, &q).body.expect("路由必须带 body"),
        )
        .unwrap();
        assert!(before.order_topic_conf.is_none(), "UPDATE 前门控关，不回填");
        // UPDATE 翻转 live 位
        let mut upd = RemotingCommand::create_request(RequestCode::UpdateNamesrvConfig);
        upd.body = Some("orderMessageEnable=true\n".into());
        assert_eq!(
            namesrv_request_processor(&c, &upd).code,
            ResponseCode::Success as i32
        );
        assert!(!c.order_message_enable, "快照位不受 UPDATE 影响（且不参与门控）");
        assert!(c.configuration.is_order_message_enable(), "live 位须翻转");
        let after = TopicRouteData::decode_body(
            &namesrv_request_processor(&c, &q).body.expect("路由必须带 body"),
        )
        .unwrap();
        assert_eq!(
            after.order_topic_conf.as_deref(),
            Some("broker-a:8"),
            "UPDATE 后门控开，回填"
        );
    }

    /// Java `NettyServerConfig` 被管键 —— UPDATE 生效且 GET 往返
    ///（`mergeIfExist` + `getAllConfigsInternal` 重读两 live 对象）；未知键仍丢弃；
    /// 非法 int 吞错旧值保留（`properties2Object` 逐 setter 吞 Throwable）。
    #[test]
    fn netty_keys_update_get_roundtrip() {
        let c = ctx();
        // 默认值建模（Java `NettyServerConfig` 字段初值 / `NettySystemConfig` 65535）
        let via_get = String::from_utf8(
            namesrv_request_processor(
                &c,
                &RemotingCommand::create_request(RequestCode::GetNamesrvConfig),
            )
            .body
            .expect("get 必须带 body"),
        )
        .unwrap();
        for want in [
            "listenPort=8888",
            "serverWorkerThreads=8",
            "serverCallbackExecutorThreads=0",
            "serverSelectorThreads=3",
            "serverOnewaySemaphoreValue=256",
            "serverAsyncSemaphoreValue=64",
            "serverChannelMaxIdleTimeSeconds=120",
            "serverSocketSndBufSize=65535",
            "serverSocketRcvBufSize=65535",
            "serverPooledByteBufAllocatorEnable=true",
            "useEpollNativeSelector=false",
        ] {
            assert!(via_get.contains(want), "缺 netty 默认键 {want}");
        }
        // UPDATE netty 键 + 混合未知键（未知键进表但 GET 重读 live 时丢弃）
        let mut upd = RemotingCommand::create_request(RequestCode::UpdateNamesrvConfig);
        upd.body = Some(
            "listenPort=19999\nserverWorkerThreads=16\nserverAsyncSemaphoreValue=oops\nnoSuchKey=1\n"
                .into(),
        );
        assert_eq!(
            namesrv_request_processor(&c, &upd).code,
            ResponseCode::Success as i32
        );
        assert_eq!(c.configuration.netty_config_snapshot().listen_port, 19999);
        assert_eq!(
            c.configuration.netty_config_snapshot().server_worker_threads,
            16
        );
        assert_eq!(
            c.configuration.netty_config_snapshot().server_async_semaphore_value,
            64,
            "非法 int 吞错，旧值保留"
        );
        let after = String::from_utf8(
            namesrv_request_processor(
                &c,
                &RemotingCommand::create_request(RequestCode::GetNamesrvConfig),
            )
            .body
            .unwrap(),
        )
        .unwrap();
        assert!(after.contains("listenPort=19999"));
        assert!(after.contains("serverWorkerThreads=16"));
        assert!(after.contains("serverAsyncSemaphoreValue=64"));
        assert!(!after.contains("noSuchKey"), "未知键 GET 不回显");
    }

    /// `string2Properties`（`MixAll` 276-287 行子集）—— 注释/空行跳过，
    /// `:` 分隔与无分隔符（空值）兼容，转义与续行展开。
    #[test]
    fn string2properties_parses_java_flavor() {
        let m = string2properties(
            "# comment\n! bang\norderMessageEnable = true\nproductEnvName:test-center\nbareKey\n",
        )
        .expect("合法输入须解析成功");
        assert_eq!(m.get("orderMessageEnable").map(|s| s.as_str()), Some("true"));
        assert_eq!(m.get("productEnvName").map(|s| s.as_str()), Some("test-center"));
        assert_eq!(m.get("bareKey").map(|s| s.as_str()), Some(""));
        // 转义 + 续行
        let m2 = string2properties("k=a\\tb\\\\c\\u0041\ncont=first\\\nsecond\n").unwrap();
        assert_eq!(m2.get("k").map(|s| s.as_str()), Some("a\tb\\cA"));
        assert_eq!(m2.get("cont").map(|s| s.as_str()), Some("firstsecond"));
        // 残缺 \u → None（Java Properties.load 抛 → string2Properties 返回 null）
        assert!(string2properties("k=\\u12xy").is_none());
        assert!(string2properties("k=\\uZZZZ").is_none());
        // 空白分隔（JDK Properties.load 接受空格/\t/\f 作分隔符）
        let m3 = string2properties("k1 v1\nk2\tv2\nk3\x0C v3\n").unwrap();
        assert_eq!(m3.get("k1").map(|s| s.as_str()), Some("v1"));
        assert_eq!(m3.get("k2").map(|s| s.as_str()), Some("v2"));
        assert_eq!(m3.get("k3").map(|s| s.as_str()), Some("v3"));
        // 转义尾空格不被 trim（属键值本体）
        let m4 = string2properties("k\\ =v\\ \n").unwrap();
        assert_eq!(m4.get("k ").map(|s| s.as_str()), Some("v "));
        // 行尾孤反斜杠丢弃（Java 静默吞掉）
        let m5 = string2properties("a=1\\\n").unwrap();
        assert_eq!(m5.get("a").map(|s| s.as_str()), Some("1"));
        // 代理项接受：拼合为增补字符，孤项以 U+FFFD 代入（Java char 语义）
        let m6 = string2properties("e=\\uD83D\\uDE00\n").unwrap();
        assert_eq!(m6.get("e").map(|s| s.as_str()), Some("\u{1F600}"));
        let m7 = string2properties("s=\\uD800\n").unwrap();
        assert_eq!(m7.get("s").map(|s| s.as_str()), Some("\u{FFFD}"));
    }

    /// `NamesrvControllerConfig::java_defaults` —— clusterTest=false、
    /// productEnvName="center"、orderMessageEnable=false（Java `NamesrvConfig`
    /// 字段初值；configStorePath 指向默认 namesrv.properties）。
    #[test]
    fn controller_config_java_defaults() {
        let cfg = NamesrvControllerConfig::java_defaults();
        assert!(!cfg.cluster_test);
        assert_eq!(cfg.product_env_name, "center");
        assert!(!cfg.order_message_enable);
        assert!(
            cfg.config_store_path.ends_with("namesrv/namesrv.properties"),
            "默认落盘路径：{}",
            cfg.config_store_path
        );
        let conf = NamesrvConfiguration::new(&cfg);
        let text = conf.get_all_configs_format_string();
        for want in [
            "clusterTest=false",
            "productEnvName=center",
            "orderMessageEnable=false",
        ] {
            assert!(text.contains(want), "缺 {}：{}", want, text);
        }
    }
}
