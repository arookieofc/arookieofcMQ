//! BrokerController 装配 —— 1:1 对齐 `org.apache.rocketmq.broker.BrokerController`
//!（`BrokerController.java:1247 行`，tag `rocketmq-all-4.9.2`）
//!
//! 覆盖：构造装配（`BrokerController.java:173-232` 字段 + 构造器）、
//! `initialize`（234-488 行：四管理器 load → store 构造/load → remoting 双服
//! 务 + 八线程池 → `registerProcessor` → 定时任务群 → `initialTransaction`）、
//! `registerProcessor`（546-625 行处理器/线程池挂载表）、
//! `start`（851-911 行：store/remoting/outerAPI/hold/housekeeping/filter
//! 启动 + `startProcessorByHa` + `handleSlaveSynchronize` +
//! `registerBrokerAll(true,false,true)` + 10s/30s 定期注册）、
//! `shutdown`（744-837 行逆序停机）、
//! `registerBrokerAll/doRegister/needRegister`（931-1003 行）、
//! `handleSlaveSynchronize`（1134-1158 行：slave 下 3s 初延/10s 周期
//! `slaveSynchronize.syncAll()`，master 下取消并 `setMasterAddr(null)`）、
//! `startProcessorByHa/shutdownProcessorByHa`（1229-1241 行）、
//! hook 注册（1047-1061 行）、
//! `RebalanceLockManager`（`client/rebalance/RebalanceLockManager.java` 全文件）、
//! `FilterServerManager`（`filtersrv/FilterServerManager.java` 30s 空闲扫描 + 按需拉起）、
//! `Configuration`（`common/Configuration.java` broker 3 参构造形态：
//! `BrokerController.java:211-216` 四被管对象折叠为单一
//! [`BrokerControllerConfig`]，storePath 直落不跟动，见 [`BrokerConfiguration`]）。
//!
//! DEVIATIONS（std-only，无线格式影响）：
//! - remoting 双服务（`NettyRemotingServer` + fast 端口-2）、八线程池、
//!   `FileWatchService`（TLS 热载）、ACL/RPC hooks、DLeger、
//!   `BrokerStats/record` 日调度：无 executor/channel，全部 deferred；
//!   `BrokerFastFailure` 见 `broker::fast_failure`（阈值 + 队列清扫已落地，
//!   fast/普通线程池接线随 executor 扩展）；
//!   `MessageStorePluginContext` 见 `broker::plugin`；
//!   `CommitLogDispatcherCalcBitMap` 见 `default_message_store::CommitLogDispatcherCalcBitMap`；
//!   定时任务群（`initialize` 330-440 行 + `start` 891-900 行）收敛为调用方驱动的
//!   [`BrokerController::register_due`] / [`BrokerController::slave_sync_due`]
//!   判定 + [`BrokerController::mark_registered`] / `mark_slave_synced`
//!   锚点（周期常量与 Java 一致，见各方法注记）。
//! - `MessageStore` 本体（`DefaultMessageStore` 构造/load/start/shutdown、
//!   `handleScheduleMessageService`）由 store 层 + `InProcessBroker` 持有，
//!   不在此重复持有；`changeToSlave/changeToMaster`（1160-1227 行）已在
//!   `in_process.rs` 落地，此处不重复持有（register + sync 两远端动作在原地
//!   同样 deferred，见该文件注记）。
//! - `doRegisterBrokerAll` 的 `checkOrderConfig/oneway/compressed`：`oneway`
//!   在 std-only TCP 上恒走同步（语义等价：注册必达），`compressed` 无 zip 实现
//!   按明文发送（线格式见 `outer_api` 注记）；order-config 分支（`registerIncrementBrokerData`
//!   913-929 行）未建模（顺序消息控制器 4.9.2 默认关闭）。
//! - `FilterServerManager#createFilterServer` 的 shell 拉起
//!  （`FilterServerUtil.callShell`）不可移植，收敛为纯函数
//!   [`FilterServerManager::build_start_command`]（命令拼装可测）+ 调用方执行。

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use crate::broker::client_manager::{
    ConsumerOffsetManager, SubscriptionGroupManager, TopicConfigManager,
};
use crate::broker::hooks;
use crate::broker::outer_api::BrokerOuterAPI;
use crate::broker::slave_sync::SlaveSynchronize;
use crate::client::rebalance::MessageQueue;
use crate::common::data_version::DataVersion;
use crate::common::message::now_millis;
use crate::common::perm_name;
use crate::common::mix_all;
use crate::namesrv::route::RegisterBrokerResult;

// ---------------------------------------------------------------------------
// RebalanceLockManager —— 对齐 client/rebalance/RebalanceLockManager.java 全文件
// ---------------------------------------------------------------------------

/// Java: `RebalanceLockManager.java:32-33`
/// `REBALANCE_LOCK_MAX_LIVE_TIME = 60000`（`rocketmq.broker.rebalance.lockMaxLiveTime`
/// 系统属性覆盖；std-only 无系统属性源，取常量，见 deviations）。
pub const REBALANCE_LOCK_MAX_LIVE_TIME_MILLIS: i64 = 60_000;

/// Java: `LockEntry`（`clientId` + `lastUpdateTimestamp`；
/// `isLocked(clientId)` = 归属一致 **且未过期**（RebalanceLockManager.java:254-257
/// 行 `eq && !isExpired()`）；`isExpired()` = 超过 maxLiveTime）。
#[derive(Debug, Clone)]
struct LockEntry {
    client_id: String,
    last_update_millis: i64,
}

impl LockEntry {
    /// Java: `isLocked(clientId)`（:254-257 行）—— 归属一致 && 未过期。
    /// 41/42 波保真修正：此前缺 `!isExpired` 与 Java 不齐（过期同归属在
    /// manager `is_locked`/`try_lock` 的持有快路径上误判 true）。
    fn is_locked(&self, client_id: &str, now_millis: i64) -> bool {
        self.client_id == client_id && !self.is_expired(now_millis)
    }

    fn is_expired(&self, now_millis: i64) -> bool {
        now_millis - self.last_update_millis > REBALANCE_LOCK_MAX_LIVE_TIME_MILLIS
    }
}

/// Java: `org.apache.rocketmq.broker.client.rebalance.RebalanceLockManager`
///（`mqLockTable: group → (MessageQueue → LockEntry)`；`lock` 全局互斥）。
/// 有序消费的队列锁服务（`AdminBrokerProcessor#lockBatchMQ/unlockBatchMQ` 后端）。
#[derive(Debug, Default)]
pub struct RebalanceLockManager {
    table: Mutex<BTreeMap<(String, MessageQueue), LockEntry>>,
}

impl RebalanceLockManager {
    /// 空锁表构造（Java: 字段初始化器 new，35-36 行 mqLockTable）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `tryLock(group, mq, clientId)`（32-96 行）——已持有（归属一致，
    /// 刷新时间）→ true；空槽 → 建项归属 → true；过期 → 夺取 → true；
    /// 被他人持有 → false。
    pub fn try_lock(&self, group: &str, mq: &MessageQueue, client_id: &str) -> bool {
        let now = now_millis();
        let mut table = self.table.lock().unwrap();
        let key = (group.to_string(), mq.clone());
        let entry = table.entry(key).or_insert_with(|| LockEntry {
            client_id: client_id.to_string(),
            last_update_millis: now,
        });
        if entry.is_locked(client_id, now) {
            entry.last_update_millis = now;
            return true;
        }
        if entry.is_expired(now) {
            entry.client_id = client_id.to_string();
            entry.last_update_millis = now;
            return true;
        }
        false
    }

    /// Java: `isLocked(group, mq, clientId)`（98-110 行；命中刷新时间）。
    pub fn is_locked(&self, group: &str, mq: &MessageQueue, client_id: &str) -> bool {
        let now = now_millis();
        let mut table = self.table.lock().unwrap();
        let key = (group.to_string(), mq.clone());
        if let Some(entry) = table.get_mut(&key) {
            if entry.is_locked(client_id, now) {
                entry.last_update_millis = now;
                return true;
            }
        }
        false
    }

    /// Java: `tryLockBatch(group, mqs, clientId)`（112-... 行）——先收已持有，
    /// 余下逐项按 `tryLock` 语义处理，返回成功子集（`lockedMqs`）。
    pub fn try_lock_batch(
        &self,
        group: &str,
        mqs: &[MessageQueue],
        client_id: &str,
    ) -> Vec<MessageQueue> {
        let mut locked = Vec::new();
        let mut pending = Vec::new();
        for mq in mqs {
            if self.is_locked(group, mq, client_id) {
                locked.push(mq.clone());
            } else {
                pending.push(mq.clone());
            }
        }
        if pending.is_empty() {
            return locked;
        }
        let now = now_millis();
        let mut table = self.table.lock().unwrap();
        for mq in pending {
            let key = (group.to_string(), mq.clone());
            let entry = table.entry(key).or_insert_with(|| LockEntry {
                client_id: client_id.to_string(),
                last_update_millis: now,
            });
            if entry.is_locked(client_id, now) {
                entry.last_update_millis = now;
                locked.push(mq);
                continue;
            }
            if entry.is_expired(now) {
                entry.client_id = client_id.to_string();
                entry.last_update_millis = now;
                locked.push(mq);
                continue;
            }
            // 被他人持有 → 不入成功集（115-... 行 warn 分支）。
        }
        locked
    }

    /// Java: `unlockBatch(group, mqs, clientId)`（192-232 行）—— 仅摘除
    /// 归属一致的条目。保真面（41/42 波修正）：Java 判定是
    /// `lockEntry.getClientId().equals(clientId)`（:201 行）**纯归属相等，
    /// 不查过期** —— 过期条目同样被摘除（对偶 254 行 isLocked 的
    /// `&& !isExpired()` 只作用于 tryLock/isLocked 持有面）。此前复用
    /// `is_locked` 会在补上过期判定后错摘语义，故此处独立判 clientId。
    pub fn unlock_batch(&self, group: &str, mqs: &[MessageQueue], client_id: &str) {
        let mut table = self.table.lock().unwrap();
        for mq in mqs {
            let key = (group.to_string(), mq.clone());
            let owned = table
                .get(&key)
                .map(|e| e.client_id == client_id)
                .unwrap_or(false);
            if owned {
                table.remove(&key);
            }
        }
    }

    /// 测试播种面（仅 cfg(test) 可见；wave-17 惯例"播种面 = 断言面"）：
    /// 直插指定时间戳的表项，模拟过期条目 —— Java 无对应面。
    #[cfg(test)]
    pub fn test_only_seed(
        &self,
        group: &str,
        mq: &MessageQueue,
        client_id: &str,
        last_update_millis: i64,
    ) {
        self.table.lock().unwrap().insert(
            (group.to_string(), mq.clone()),
            LockEntry {
                client_id: client_id.to_string(),
                last_update_millis,
            },
        );
    }

    /// 测试清点面（仅 cfg(test) 可见）：锁表是否为空（失败路径零副作用断言）。
    #[cfg(test)]
    pub fn test_only_is_empty(&self) -> bool {
        self.table.lock().unwrap().is_empty()
    }
}

// ---------------------------------------------------------------------------
// FilterServerManager —— 对齐 filtersrv/FilterServerManager.java
// ---------------------------------------------------------------------------

/// Java: `FilterServerManager.java:40`
/// `FILTER_SERVER_MAX_IDLE_TIME_MILLS = 30000`。
pub const FILTER_SERVER_MAX_IDLE_TIME_MILLIS: i64 = 30_000;

/// Java: `FilterServerInfo`（`filterServerAddr` + `lastUpdateTimestamp`）。
#[derive(Debug, Clone)]
pub struct FilterServerInfo {
    /// `filterServerAddr`
    pub addr: String,
    /// `lastUpdateTimestamp`
    pub last_update_millis: i64,
}

/// Java: `org.apache.rocketmq.broker.filtersrv.FilterServerManager`
///（`filterServerTable` + `start` 的 5s 初延/30s 周期 `createFilterServer` +
/// `registerFilterServer` + `scanNotActiveFilterServer`）。
/// 偏差：Java 以 `Channel` 为表键；channel-less 此处以 addr 字符串为键。
#[derive(Debug, Default)]
pub struct FilterServerManager {
    table: Mutex<HashMap<String, FilterServerInfo>>,
    started: AtomicBool,
}

impl FilterServerManager {
    /// 空表构造（Java: 构造器只存 controller，43-45 行）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `start()`（53-64 行：5s 初延 / 30s 周期 `createFilterServer`）。
    /// std-only 无调度器：置启动位，周期驱动由调用方按 5s/30s 调用
    /// [`FilterServerManager::creation_shortfall`]，见 deviations。
    pub fn start(&self) {
        self.started.store(true, Ordering::SeqCst);
    }

    /// Java: `shutdown()`（fileWatch 同级 744-837 行停机序列一环）。
    pub fn shutdown(&self) {
        self.started.store(false, Ordering::SeqCst);
    }

    /// 启动位读数（`start/shutdown` 配对）。
    pub fn is_started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }

    /// Java: `registerFilterServer(channel, filterServerAddr)`
    ///（FilterServerManager.java:101-112 行）：命中 → **只续时戳**不覆写
    ///（:104 行 setLastUpdateTimestamp）；缺失 → 新建 + put（:106-109 行）
    /// + 打 `Receive a New Filter Server` 日志（:110 行）—— channel-less
    /// 以 addr 为表键；日志行 → 返回 `bool`（true = miss/新建）供调用方
    /// 记录，见 deviations。
    pub fn register_filter_server(&self, addr: &str) -> bool {
        let mut table = self.table.lock().unwrap();
        match table.get_mut(addr) {
            Some(info) => {
                info.last_update_millis = now_millis();
                false
            }
            None => {
                table.insert(
                    addr.to_string(),
                    FilterServerInfo {
                        addr: addr.to_string(),
                        last_update_millis: now_millis(),
                    },
                );
                true
            }
        }
    }

    /// Java: `scanNotActiveChannel()`（114-127 行：`FILTER_SERVER_MAX_IDLE_TIME_MILLS`
    /// 未上报即摘除 + channel 关闭）——返回被摘除地址（channel 关闭动作 deferred，
    /// 见 deviations）。
    pub fn scan_not_active(&self) -> Vec<String> {
        let now = now_millis();
        let mut table = self.table.lock().unwrap();
        let expired: Vec<String> = table
            .iter()
            .filter(|(_, info)| now - info.last_update_millis > FILTER_SERVER_MAX_IDLE_TIME_MILLIS)
            .map(|(addr, _)| addr.clone())
            .collect();
        for addr in &expired {
            table.remove(addr);
        }
        expired
    }

    /// Java: `createFilterServer()`（67-74 行）——
    /// `more = filterServerNums - table.size()`；`more > 0` 时逐个 shell 拉起。
    /// 此处返回待拉起个数（shell 拉起 deferred，命令拼装见
    /// [`FilterServerManager::build_start_command`]）。
    pub fn creation_shortfall(&self, filter_server_nums: i32) -> usize {
        let live = self.table.lock().unwrap().len() as i32;
        (filter_server_nums - live).max(0) as usize
    }

    /// 测试清点面（仅 cfg(test) 可见）：全部表键 addr（条目数/键名断言）。
    #[cfg(test)]
    pub fn test_only_scan_all(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.table.lock().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }

    /// Java: `buildStartCommand()`（76-95 行）纯拼装半段 ——
    /// `-c configFile`（`BrokerStartup.configFile` 非空时）+
    /// `-n namesrvAddr`（非空时）；Windows `start /b ...mqfiltersrv.exe` /
    /// 其它 `sh .../startfsrv.sh`。`windows` 入参即
    /// `RemotingUtil.isWindowsPlatform()`。
    pub fn build_start_command(
        rocketmq_home: &str,
        namesrv_addr: Option<&str>,
        config_file: Option<&str>,
        windows: bool,
    ) -> String {
        let mut config = String::new();
        if let Some(file) = config_file {
            if !file.is_empty() {
                config = format!("-c {}", file);
            }
        }
        if let Some(namesrv) = namesrv_addr {
            if !namesrv.is_empty() {
                config += &format!(" -n {}", namesrv);
            }
        }
        if windows {
            format!(
                "start /b {}\\bin\\mqfiltersrv.exe {}",
                rocketmq_home, config
            )
        } else {
            format!("sh {}/bin/startfsrv.sh {}", rocketmq_home, config)
        }
    }
}

// ---------------------------------------------------------------------------
// BrokerController —— 对齐 BrokerController.java
// ---------------------------------------------------------------------------

/// Java: `BrokerConfig.java`（`brokerName = localHostName()` 36 行；
/// `brokerClusterName = "DefaultCluster"` 38 行；`brokerId = MASTER_ID`
/// 40 行；`brokerIP1/IP2 = getLocalAddress()` 33-34 行；
/// `commercialBaseCount = 1` 109-112 行；`rejectTransactionMessage = false`
/// 85 行；`forceRegister = true`；`registerNameServerPeriod = 1000*30`；
/// `filterServerNums = 0`；`traceOn = true`；`regionId = DefaultRegion`；
/// `registerBrokerTimeoutMills = 6000`）+ `BrokerStartup.java:116`
///（`listenPort = 10911`）+ `MessageStoreConfig#haListenPort`
///（`BrokerStartup.java:185` `haListenPort = listenPort + 1`）的装配快照。
/// 偏差：`localHostName/getLocalAddress` 取本机主机名/IP；std-only 无跨平台
/// 取法，默认 `HOSTNAME`/`COMPUTERNAME` 环境变量，回落 `"DefaultBroker"` /
/// 回环 `"127.0.0.1"`（见 `default_broker_name/default_ip`）。
#[derive(Debug, Clone)]
pub struct BrokerControllerConfig {
    /// `brokerName`
    pub broker_name: String,
    /// `brokerClusterName`
    pub broker_cluster_name: String,
    /// `brokerId`（`MixAll.MASTER_ID = 0`）
    pub broker_id: i64,
    /// `brokerIP1`
    pub broker_ip1: String,
    /// `brokerIP2`（HA 地址段）
    pub broker_ip2: String,
    /// `nettyServerConfig.listenPort`（`BrokerStartup.java:116` 10911）
    pub listen_port: u16,
    /// `messageStoreConfig.haListenPort`（`BrokerStartup.java:185` listen+1）
    pub ha_listen_port: u16,
    /// `brokerConfig.namesrvAddr`（`;` 分隔，可空）
    pub namesrv_addr: Option<String>,
    /// `brokerConfig.fetchNamesrvAddrByAddressServer`（默认 false，
    /// `BrokerConfig.java:84-85`，@ImportantField）——true 且未显式指定
    /// namesrvAddr 时，`BrokerController.java:403-420` 以 10s 初延/2min 周期
    /// 调 `brokerOuterAPI.fetchNameServerAddr()` 向地址服务器寻址。
    pub fetch_namesrv_addr_by_address_server: bool,
    /// `brokerConfig.regionId`（`MixAll.DEFAULT_TRACE_REGION_ID`）
    pub region_id: String,
    /// `brokerConfig.traceOn`（默认 true）
    pub trace_on: bool,
    /// `brokerConfig.commercialBaseCount`（默认 1）
    pub commercial_base_count: i32,
    /// `brokerConfig.rejectTransactionMessage`（默认 false）
    pub reject_transaction_message: bool,
    /// `brokerConfig.forceRegister`（默认 true）
    pub force_register: bool,
    /// `brokerConfig.registerNameServerPeriod`（默认 30000ms）
    pub register_name_server_period_ms: u64,
    /// `brokerConfig.registerBrokerTimeoutMills`（默认 6000ms）
    pub register_broker_timeout_ms: u64,
    /// `brokerConfig.filterServerNums`（默认 0）
    pub filter_server_nums: i32,
    /// `brokerConfig.brokerPermission`（默认 `PERM_READ | PERM_WRITE = 6`，
    /// `BrokerConfig.java:44`）
    pub broker_permission: i32,
    /// `brokerConfig.sendThreadPoolQueueCapacity`（默认 10000，
    /// `BrokerConfig.java:86`）—— 28 getBrokerRuntimeInfo 的
    /// `sendThreadPoolQueueCapacity` 取数侧。
    pub send_thread_pool_queue_capacity: i32,
    /// `brokerConfig.pullThreadPoolQueueCapacity`（默认 100000，
    /// `BrokerConfig.java:87`）—— `pullThreadPoolQueueCapacity` 取数侧。
    pub pull_thread_pool_queue_capacity: i32,
    /// `brokerConfig.queryThreadPoolQueueCapacity`（默认 20000，
    /// `BrokerConfig.java:89`）—— `queryThreadPoolQueueCapacity` 取数侧。
    pub query_thread_pool_queue_capacity: i32,
    /// `brokerConfig.endTransactionPoolQueueCapacity`（默认 100000，
    /// `BrokerConfig.java:93`）—— `EndTransactionThreadPoolQueueCapacity`
    /// 取数侧（Java getter `getEndTransactionPoolQueueCapacity` → 属性键
    /// `endTransactionPoolQueueCapacity`，28 wire 键带 ThreadPool 前缀）。
    pub end_transaction_pool_queue_capacity: i32,
    /// `brokerConfig.startAcceptSendRequestTimeStamp`（默认 0L，
    /// `BrokerConfig.java:128`）—— `startAcceptSendRequestTimeStamp` 取数侧。
    pub start_accept_send_request_timestamp: i64,
    /// `messageStoreConfig.storePathRootDir`（slave-sync delay 文件根）
    pub store_path_root_dir: PathBuf,
    /// `brokerConfig.rocketmqHome`（filterServer 拉起命令用）
    pub rocketmq_home: String,
}

/// `localHostName()`（`BrokerConfig.java:36`）的 std-only stand-in。
pub fn default_broker_name() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "DefaultBroker".to_string())
}

/// `RemotingUtil.getLocalAddress()`（`BrokerConfig.java:33-34`）的 stand-in。
pub fn default_broker_ip() -> String {
    "127.0.0.1".to_string()
}

impl Default for BrokerControllerConfig {
    fn default() -> Self {
        Self {
            broker_name: default_broker_name(),
            broker_cluster_name: "DefaultCluster".to_string(),
            broker_id: mix_all::MASTER_ID,
            broker_ip1: default_broker_ip(),
            broker_ip2: default_broker_ip(),
            listen_port: 10911,
            ha_listen_port: 10912,
            namesrv_addr: None,
            fetch_namesrv_addr_by_address_server: false,
            region_id: mix_all::DEFAULT_TRACE_REGION_ID.to_string(),
            trace_on: true,
            commercial_base_count: 1,
            reject_transaction_message: false,
            force_register: true,
            register_name_server_period_ms: 30_000,
            register_broker_timeout_ms: 6_000,
            filter_server_nums: 0,
            broker_permission: perm_name::PERM_READ | perm_name::PERM_WRITE,
            send_thread_pool_queue_capacity: 10000,
            pull_thread_pool_queue_capacity: 100000,
            query_thread_pool_queue_capacity: 20000,
            end_transaction_pool_queue_capacity: 100000,
            start_accept_send_request_timestamp: 0,
            store_path_root_dir: PathBuf::from("broker-store"),
            rocketmq_home: String::new(),
        }
    }
}

impl BrokerControllerConfig {
    /// Java: `BrokerController#getBrokerAddr`
    ///（848-850 行：`brokerIP1 + ":" + listenPort`）。
    pub fn broker_addr(&self) -> String {
        format!("{}:{}", self.broker_ip1, self.listen_port)
    }

    /// Java: `BrokerController#getHAServerAddr`
    ///（`brokerIP2 + ":" + haListenPort`）。
    pub fn ha_server_addr(&self) -> String {
        format!("{}:{}", self.broker_ip2, self.ha_listen_port)
    }

    /// Java: `BrokerStartup.java:185`
    /// `messageStoreConfig.setHaListenPort(listenPort + 1)`。
    pub fn refresh_ha_listen_port(&mut self) {
        self.ha_listen_port = self.listen_port.wrapping_add(1);
    }

    /// `namesrvAddr` 的 `;` 切分（`BrokerStartup.java:151-163`
    /// `split(";")` + 逐个校验；空 → 空表）。
    pub fn namesrv_list(&self) -> Vec<String> {
        match &self.namesrv_addr {
            Some(addrs) => addrs
                .split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect(),
            None => Vec::new(),
        }
    }

    /// Java: `MixAll#object2Properties`（common MixAll.java 289-313 行）——
    /// 反射全部非 static 字段（名字不以 "this" 开头且非 null 才入表）；
    /// 此处按 Java 字段名（camelCase）逐项铺开：`namesrvAddr` 为 null
    /// （Rust `None`）跳过该键，其余恒非空全入表。
    pub fn object2properties(&self) -> HashMap<String, String> {
        let mut m = HashMap::new();
        m.insert("brokerName".to_string(), self.broker_name.clone());
        m.insert(
            "brokerClusterName".to_string(),
            self.broker_cluster_name.clone(),
        );
        m.insert("brokerId".to_string(), self.broker_id.to_string());
        m.insert("brokerIP1".to_string(), self.broker_ip1.clone());
        m.insert("brokerIP2".to_string(), self.broker_ip2.clone());
        m.insert("listenPort".to_string(), self.listen_port.to_string());
        m.insert("haListenPort".to_string(), self.ha_listen_port.to_string());
        if let Some(addrs) = &self.namesrv_addr {
            m.insert("namesrvAddr".to_string(), addrs.clone());
        }
        m.insert(
            // Java: BrokerConfig.java:84-85 @ImportantField 字段（getter
            // isFetchNamesrvAddrByAddressServer → Introspector.decapitalize
            // 属性键 `fetchNamesrvAddrByAddressServer`）。
            "fetchNamesrvAddrByAddressServer".to_string(),
            self.fetch_namesrv_addr_by_address_server.to_string(),
        );
        m.insert("regionId".to_string(), self.region_id.clone());
        m.insert("traceOn".to_string(), self.trace_on.to_string());
        m.insert(
            "commercialBaseCount".to_string(),
            self.commercial_base_count.to_string(),
        );
        m.insert(
            "rejectTransactionMessage".to_string(),
            self.reject_transaction_message.to_string(),
        );
        m.insert("forceRegister".to_string(), self.force_register.to_string());
        m.insert(
            "registerNameServerPeriod".to_string(),
            self.register_name_server_period_ms.to_string(),
        );
        m.insert(
            "registerBrokerTimeoutMills".to_string(),
            self.register_broker_timeout_ms.to_string(),
        );
        m.insert(
            "filterServerNums".to_string(),
            self.filter_server_nums.to_string(),
        );
        m.insert(
            "brokerPermission".to_string(),
            self.broker_permission.to_string(),
        );
        // Java: BrokerConfig.java:86/87/89/93/128 —— 线程池队列容量与
        // startAcceptSendRequestTimeStamp 默认值面（28 prepareRuntimeInfo 的
        // Capacity 键源）。
        m.insert(
            "sendThreadPoolQueueCapacity".to_string(),
            self.send_thread_pool_queue_capacity.to_string(),
        );
        m.insert(
            "pullThreadPoolQueueCapacity".to_string(),
            self.pull_thread_pool_queue_capacity.to_string(),
        );
        m.insert(
            "queryThreadPoolQueueCapacity".to_string(),
            self.query_thread_pool_queue_capacity.to_string(),
        );
        m.insert(
            // Java: Introspector.decapitalize(getEndTransactionPoolQueueCapacity)
            // → 属性键小写开头 `endTransactionPoolQueueCapacity`（28 wire 键
            // 才是 `EndTransactionThreadPoolQueueCapacity`，AdminBrokerProcessor
            // :1425 行手工字符串 —— 两面异形）。
            "endTransactionPoolQueueCapacity".to_string(),
            self.end_transaction_pool_queue_capacity.to_string(),
        );
        m.insert(
            "startAcceptSendRequestTimeStamp".to_string(),
            self.start_accept_send_request_timestamp.to_string(),
        );
        m.insert(
            "storePathRootDir".to_string(),
            self.store_path_root_dir.to_string_lossy().to_string(),
        );
        m.insert("rocketmqHome".to_string(), self.rocketmq_home.clone());
        m
    }

    /// Java: `MixAll#properties2Object`（common MixAll.java 315-352 行）——
    /// 按 setter 名找键（`setXxx` → 首字母小写 `xxx`），有键才设值；
    /// 类型转换失败逐 setter 吞掉（`catch (Throwable ignored)`，旧值保留）。
    /// boolean 按 `Boolean.parseBoolean`（仅 "true" 大小写无关为 true），
    /// 数值按 `Integer.parseInt`/`Long.parseLong`（失败吞掉），String 直接覆盖。
    pub fn apply_properties(&mut self, props: &HashMap<String, String>) {
        if let Some(v) = props.get("brokerName") {
            self.broker_name = v.clone();
        }
        if let Some(v) = props.get("brokerClusterName") {
            self.broker_cluster_name = v.clone();
        }
        if let Some(v) = props.get("brokerId") {
            if let Ok(n) = v.parse::<i64>() {
                self.broker_id = n;
            }
        }
        if let Some(v) = props.get("brokerIP1") {
            self.broker_ip1 = v.clone();
        }
        if let Some(v) = props.get("brokerIP2") {
            self.broker_ip2 = v.clone();
        }
        if let Some(v) = props.get("listenPort") {
            if let Ok(n) = v.parse::<u16>() {
                self.listen_port = n;
            }
        }
        if let Some(v) = props.get("haListenPort") {
            if let Ok(n) = v.parse::<u16>() {
                self.ha_listen_port = n;
            }
        }
        if let Some(v) = props.get("namesrvAddr") {
            let trimmed = v.trim().to_string();
            if trimmed.is_empty() {
                self.namesrv_addr = None;
            } else {
                self.namesrv_addr = Some(trimmed);
            }
        }
        if let Some(v) = props.get("fetchNamesrvAddrByAddressServer") {
            self.fetch_namesrv_addr_by_address_server = v.eq_ignore_ascii_case("true");
        }
        if let Some(v) = props.get("regionId") {
            self.region_id = v.clone();
        }
        if let Some(v) = props.get("traceOn") {
            self.trace_on = v.eq_ignore_ascii_case("true");
        }
        if let Some(v) = props.get("commercialBaseCount") {
            if let Ok(n) = v.parse::<i32>() {
                self.commercial_base_count = n;
            }
        }
        if let Some(v) = props.get("rejectTransactionMessage") {
            self.reject_transaction_message = v.eq_ignore_ascii_case("true");
        }
        if let Some(v) = props.get("forceRegister") {
            self.force_register = v.eq_ignore_ascii_case("true");
        }
        if let Some(v) = props.get("registerNameServerPeriod") {
            if let Ok(n) = v.parse::<u64>() {
                self.register_name_server_period_ms = n;
            }
        }
        if let Some(v) = props.get("registerBrokerTimeoutMills") {
            if let Ok(n) = v.parse::<u64>() {
                self.register_broker_timeout_ms = n;
            }
        }
        if let Some(v) = props.get("filterServerNums") {
            if let Ok(n) = v.parse::<i32>() {
                self.filter_server_nums = n;
            }
        }
        if let Some(v) = props.get("brokerPermission") {
            if let Ok(n) = v.parse::<i32>() {
                self.broker_permission = n;
            }
        }
        if let Some(v) = props.get("sendThreadPoolQueueCapacity") {
            if let Ok(n) = v.parse::<i32>() {
                self.send_thread_pool_queue_capacity = n;
            }
        }
        if let Some(v) = props.get("pullThreadPoolQueueCapacity") {
            if let Ok(n) = v.parse::<i32>() {
                self.pull_thread_pool_queue_capacity = n;
            }
        }
        if let Some(v) = props.get("queryThreadPoolQueueCapacity") {
            if let Ok(n) = v.parse::<i32>() {
                self.query_thread_pool_queue_capacity = n;
            }
        }
        if let Some(v) = props.get("endTransactionPoolQueueCapacity") {
            if let Ok(n) = v.parse::<i32>() {
                self.end_transaction_pool_queue_capacity = n;
            }
        }
        if let Some(v) = props.get("startAcceptSendRequestTimeStamp") {
            if let Ok(n) = v.parse::<i64>() {
                self.start_accept_send_request_timestamp = n;
            }
        }
        if let Some(v) = props.get("storePathRootDir") {
            self.store_path_root_dir = PathBuf::from(v);
        }
        if let Some(v) = props.get("rocketmqHome") {
            self.rocketmq_home = v.clone();
        }
    }
}

/// Java: `org.apache.rocketmq.common.Configuration`（4.9.2 tag 全文约 290 行）
/// 的 broker 实例化形态 —— `BrokerController.java:211-216`
/// `new Configuration(log, BrokerPathConfigHelper.getBrokerConfigPath(),
/// brokerConfig, nettyServerConfig, nettyClientConfig, messageStoreConfig)`
/// 四被管对象。本仓四个 Netty/messageStore 配置体未独立建模（键由
/// [`BrokerControllerConfig`] 折叠承载），故被管对象收敛为单个 live
/// [`BrokerControllerConfig`]（与 Java 四对象逐个 `properties2Object`
/// 的效果等价：键集相同、逐 setter 落位）。
/// 3 参构造 `storePath` 直落（不走 `setStorePathFromConfig`，与 Java
/// broker 用法一致）：落盘路径固定，不随 live 字段跟动（区别于 namesrv
/// `configStorePath` 跟动语义，见 `NamesrvConfiguration`）。
/// Java 用读写锁；此处 Mutex（读多写少，临界区极短，等价）。
/// `persist` 失败记日志：此处忽略落盘错误（`let _ =`），语义同为尽力写透。
pub struct BrokerConfiguration {
    all_configs: Mutex<HashMap<String, String>>,
    /// Java `configObjectList`（broker 形态四对象）折叠后的 live 配置体 ——
    /// `update` 经 `properties2Object` 就地推进（本对象 `apply_properties`）。
    live_config: Mutex<BrokerControllerConfig>,
    /// Java `Configuration#storePath`（3 参构造直落，固定不跟动）。
    store_path: Mutex<String>,
    data_version: Mutex<DataVersion>,
}

impl BrokerConfiguration {
    /// Java: 3 参构造 `new Configuration(log, storePath, configObjects...)` +
    /// 构造尾 `persist()` 前的装配快照 —— `allConfigs` 以被管对象
    /// `object2Properties` 全量铺开为初值。
    pub fn new(config: &BrokerControllerConfig, store_path: String) -> Self {
        Self {
            all_configs: Mutex::new(config.object2properties()),
            live_config: Mutex::new(config.clone()),
            store_path: Mutex::new(store_path),
            data_version: Mutex::new(DataVersion::new()),
        }
    }

    /// Java: `Configuration#update`（174-198 行）——写锁内 `mergeIfExist`
    /// + 逐被管对象 `properties2Object` + `dataVersion.nextVersion()`，
    /// 出锁后 `persist()`。
    /// 仅已存在键可被覆盖（未知键丢弃，与 Java `!to.containsKey(key) →
    /// continue` 一致）；live 对象逐字段设值（转换失败该字段吞掉旧值
    /// 保留，见 `apply_properties`）。未知键本身留在 Java 侧不入
    /// `allConfigs`，但 `updateBrokerConfig`（AdminBrokerProcessor.java:519-523）
    /// 的 `containsKey("brokerPermission")` 判的是请求解析表而非
    /// `allConfigs` —— 未知键也可能触发注册回调，见 handler。
    pub fn update(&self, props: &HashMap<String, String>) {
        {
            let mut all = self.all_configs.lock().unwrap();
            for (k, v) in props {
                if all.contains_key(k) {
                    all.insert(k.clone(), v.clone());
                }
            }
        }
        // Java：for (configObject : configObjectList) properties2Object(...)
        self.live_config.lock().unwrap().apply_properties(props);
        self.data_version
            .lock()
            .unwrap()
            .next_version();
        self.persist();
    }

    /// Java: `getAllConfigsFormatString`（`readLock` → `getAllConfigsInternal`）
    /// —— `getAllConfigsInternal` 先重读被管对象（`object2Properties` 后
    /// `merge` 进 allConfigs）再 `properties2String`；`"k=v\n"` 逐行，
    /// key 排序（Java Hashtable 无序，排序为本仓偏差，见结构体注）。
    pub fn get_all_configs_format_string(&self) -> String {
        let live = self.live_config.lock().unwrap().clone();
        let mut all = self.all_configs.lock().unwrap();
        for (k, v) in live.object2properties() {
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

    /// Java: `getDataVersionJson`（`this.dataVersion.toJson()`）——
    /// `DataVersion#toJson` 序列化为 `{"counter":N,"timestamp":T}`；
    /// 本仓走 encode 字节回 UTF-8（client_manager.rs:1370 同法）。
    pub fn get_data_version_json(&self) -> String {
        String::from_utf8_lossy(&self.data_version.lock().unwrap().encode()).to_string()
    }

    /// Java: `Configuration#persist`（258-272 行）—— 全量串写当前
    /// `storePath`（尽力，IOException 记日志吞掉）。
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

    /// 落盘目标（`BrokerPathConfigHelper.getBrokerConfigPath()` 所指；
    /// 单测校验写透用）。
    pub fn store_path(&self) -> String {
        self.store_path.lock().unwrap().clone()
    }

    /// 当前配置版本（`update` 每次推进；单测断言写透发生用）。
    pub fn data_version_counter(&self) -> i64 {
        self.data_version.lock().unwrap().counter()
    }

    /// live 配置体快照（单测断言 `properties2Object` 落位用）。
    pub fn config_snapshot(&self) -> BrokerControllerConfig {
        self.live_config.lock().unwrap().clone()
    }
}

/// Java: `org.apache.rocketmq.broker.BrokerController` 的 std-only 装配体 ——
/// 持有四管理器（`consumerOffsetManager/topicConfigManager/`
/// `subscriptionGroupManager/consumerManager` 对应构造器 181-196 行；
/// `consumerFilterManager` 由 processor 侧 statics 承担，见 deviations）、
/// `BrokerOuterAPI`（199 行）、`SlaveSynchronize`（201 行）、
/// `RebalanceLockManager`（192 行字段初始化）、`FilterServerManager`（200 行）、
/// hook 注册（1047-1061 行经 [`hooks`] 全局表）、事务回查服务装配
///（`initialTransaction` 487-500 行：`setBrokerController` + checkService 构造）。
pub struct BrokerController {
    config: BrokerControllerConfig,
    /// Java: `consumerOffsetManager`（181 行）
    pub consumer_offset_manager: ConsumerOffsetManager,
    /// Java: `topicConfigManager`（182 行）
    pub topic_config_manager: TopicConfigManager,
    /// Java: `subscriptionGroupManager`（198 行）
    pub subscription_group_manager: SubscriptionGroupManager,
    /// Java: `brokerOuterAPI`（199 行）
    pub broker_outer_api: BrokerOuterAPI,
    /// Java: `slaveSynchronize`（201 行；`brokerAddr` 判定输入装配）
    pub slave_synchronize: SlaveSynchronize,
    /// Java: `rebalanceLockManager`（192 行）
    pub rebalance_lock_manager: RebalanceLockManager,
    /// Java: `filterServerManager`（200 行）
    pub filter_server_manager: FilterServerManager,
    /// Java: `transactionalMessageCheckService`（`initialTransaction` 499 行；
    /// `startProcessorByHa/shutdownProcessorByHa` 1229-1241 行启停）
    pub check_service: Option<Arc<crate::broker::check_service::TransactionalMessageCheckService>>,
    /// Java: `topicConfigManager.dataVersion`
    ///（`registerBrokerAll` 探针/`needRegister` 比对源）
    pub data_version: DataVersion,
    started: AtomicBool,
    started_at_millis: AtomicI64,
    last_register_millis: AtomicI64,
    last_slave_sync_millis: AtomicI64,
    /// Java: namesrv 寻址调度锚点（`BrokerController.java:409-418`
    /// `scheduleAtFixedRate(fetchNameServerAddr, 10s, 2min)` 的调用方驱动
    /// 基准；仅 `fetchNamesrvAddrByAddressServer=true` 且未显式指定
    /// namesrvAddr 时有效）。
    last_fetch_namesrv_millis: AtomicI64,
}

impl BrokerController {
    /// Java: `new BrokerController(brokerConfig, nettyServerConfig,
    /// nettyClientConfig, messageStoreConfig)`（173-232 行）——四配置折叠为
    /// [`BrokerControllerConfig`] + namesrv 表；store/Netty 对象 deferred
    ///（见模块注记）。
    pub fn new(config: BrokerControllerConfig) -> Self {
        let broker_addr = config.broker_addr();
        let namesrv_list = config.namesrv_list();
        let root = config.store_path_root_dir.clone();
        Self {
            config,
            consumer_offset_manager: ConsumerOffsetManager::new(),
            topic_config_manager: TopicConfigManager::new(),
            subscription_group_manager: SubscriptionGroupManager::new(),
            broker_outer_api: BrokerOuterAPI::new(namesrv_list),
            slave_synchronize: SlaveSynchronize::new(&broker_addr, root),
            rebalance_lock_manager: RebalanceLockManager::new(),
            filter_server_manager: FilterServerManager::new(),
            check_service: None,
            data_version: DataVersion::new(),
            started: AtomicBool::new(false),
            started_at_millis: AtomicI64::new(0),
            last_register_millis: AtomicI64::new(0),
            last_slave_sync_millis: AtomicI64::new(0),
            last_fetch_namesrv_millis: AtomicI64::new(0),
        }
    }

    /// 配置读数（Java: `getBrokerConfig/getNettyServerConfig/...` 组）。
    pub fn config(&self) -> &BrokerControllerConfig {
        &self.config
    }

    /// Java: `getBrokerAddr`（848-850 行）。
    pub fn broker_addr(&self) -> String {
        self.config.broker_addr()
    }

    /// Java: `getHAServerAddr`。
    pub fn ha_server_addr(&self) -> String {
        self.config.ha_server_addr()
    }

    /// 事务回查服务装配（Java: `initialTransaction` 487-500 行
    /// `transactionalMessageCheckListener.setBrokerController(this)` +
    /// `new TransactionalMessageCheckService(this)`；listener 本体在
    /// `check_service.rs` 已落地，此处装配可启停的 service 句柄）。
    pub fn attach_check_service(
        &mut self,
        service: Arc<crate::broker::check_service::TransactionalMessageCheckService>,
    ) {
        self.check_service = Some(service);
    }

    /// Java: `initialize()`（234-488 行）的可落地子集 —— 四管理器
    /// `load()`（236-239 行；`consumerFilterManager.load` 由 processor 侧承担，
    /// 见 deviations）。`false` 任一失败即整体失败（`result &&` 链）。
    pub fn initialize(&self) -> bool {
        let mut result = self.topic_config_manager.load();
        result = result && self.consumer_offset_manager.load();
        result = result && self.subscription_group_manager.load();
        result
    }

    /// Java: `start()`（851-911 行）的可落地子集 —— 置启动位并记时
    /// （`messageStore/outerAPI/hold/filter` 的真实启动由持有方执行，
    /// 见 deviations）；`registerBrokerAll(true, false, true)`（887 行
    /// `forceRegister=true` 首注册）由调用方紧随其后经
    /// [`BrokerController::register_broker_all`] 执行，此处只返回首注册
    /// 是否到期（恒 true，`started_at` 锚定保证 `register_due` 首判命中）。
    pub fn start(&self) {
        let now = now_millis();
        self.started_at_millis.store(now, Ordering::SeqCst);
        // 首注册立即到期（`start` 887 行同步首注册；10s/30s 周期见 `register_due`）。
        self.last_register_millis.store(now - 30_001, Ordering::SeqCst);
        self.last_slave_sync_millis.store(now, Ordering::SeqCst);
        self.started.store(true, Ordering::SeqCst);
        self.filter_server_manager.start();
    }

    /// 启动位读数。
    pub fn is_started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }

    /// Java: `shutdown()`（744-837 行）的可落地子集 ——
    /// `unregisterBrokerAll`（798 行）+ `consumerOffsetManager.persist()`
    ///（820 行）+ `consumerFilterManager.persist()`（830 行，processor 侧无持久
    /// 化noop见 deviations）+ checkService 停（833-835 行）+ 启动位清零。
    /// 其余（remoting/executor/store/scheduler）deferred，见模块注记。
    pub fn shutdown(&self) {
        self.filter_server_manager.shutdown();
        if let Some(service) = &self.check_service {
            service.stop();
        }
        self.broker_outer_api.unregister_broker_all(
            &self.config.broker_cluster_name,
            &self.broker_addr(),
            &self.config.broker_name,
            self.config.broker_id,
        );
        self.consumer_offset_manager.persist();
        self.started.store(false, Ordering::SeqCst);
    }

    /// Java: `registerBrokerAll(checkOrderConfig, oneway, forceRegister)`
    ///（931-953 行）—— `forceRegister || needRegister(...)` 时
    /// `doRegisterBrokerAll`。`checkOrderConfig/oneway` 见模块注记 deviations。
    /// 返回各 namesrv 应答（Java: `List<RegisterBrokerResult>`，955-983 行）。
    pub fn register_broker_all(&self, force_register: bool) -> Vec<RegisterBrokerResult> {
        let topics: Vec<(String, i32, i32)> = self
            .topic_config_manager
            .topic_config_table_snapshot()
            .values()
            .map(|t| (t.topic_name.clone(), t.read_queue_nums, t.write_queue_nums))
            .collect();
        let need = force_register
            || self
                .broker_outer_api
                .need_register(
                    &self.config.broker_cluster_name,
                    &self.broker_addr(),
                    &self.config.broker_name,
                    self.config.broker_id,
                    &self.data_version,
                )
                .iter()
                .any(|c| *c);
        if need {
            self.broker_outer_api.register_broker_all(
                &self.config.broker_cluster_name,
                &self.broker_addr(),
                &self.config.broker_name,
                self.config.broker_id,
                &self.ha_server_addr(),
                &topics,
                &self.data_version,
            )
        } else {
            Vec::new()
        }
    }

    /// Java: `start()` 891-900 行定期注册 ——
    /// `scheduleAtFixedRate(registerBrokerAll(true,false,forceRegister),
    /// 10s, max(10000, min(registerNameServerPeriod, 60000)))`。
    /// 调用方每轮询一次，到期即注册并 [`BrokerController::mark_registered`]。
    pub fn register_due(&self, now_millis: i64) -> bool {
        if !self.is_started() {
            return false;
        }
        let period = self
            .config
            .register_name_server_period_ms
            .clamp(10_000, 60_000) as i64;
        let last = self.last_register_millis.load(Ordering::SeqCst);
        // 首轮 initialDelay 10s：`start` 已把锚点前移保证首判命中。
        now_millis - last >= period
    }

    /// 定期注册锚点推进。
    pub fn mark_registered(&self, now_millis: i64) {
        self.last_register_millis.store(now_millis, Ordering::SeqCst);
    }

    /// Java: `handleSlaveSynchronize`（1134-1158 行）—— slave 下
    /// `setMasterAddr(null)` 后 `scheduleAtFixedRate(syncAll, 3s, 10s)`；
    /// 非 slave 取消并 `setMasterAddr(null)`。此处为调用方驱动判定：
    /// slave 且距上次 ≥10s（初次 ≥3s）→ true。
    pub fn slave_sync_due(&self, now_millis: i64, is_slave: bool) -> bool {
        if !self.is_started() || !is_slave {
            return false;
        }
        let last = self.last_slave_sync_millis.load(Ordering::SeqCst);
        let started_at = self.started_at_millis.load(Ordering::SeqCst);
        if last == started_at {
            // 初次：3s 初延（1140-1150 行 `scheduleAtFixedRate(..., 3s, 10s)`）。
            now_millis - started_at >= 3_000
        } else {
            now_millis - last >= 10_000
        }
    }

    /// 从机同步锚点推进。
    pub fn mark_slave_synced(&self, now_millis: i64) {
        self.last_slave_sync_millis.store(now_millis, Ordering::SeqCst);
    }

    /// Java: `start()`（403-420 行）namesrv 寻址分支 ——
    /// `namesrvAddr != null` → `updateNameServerAddressList(namesrvAddr)` +
    /// log.info `"Set user specified name server address: {}"`；否则
    /// `isFetchNamesrvAddrByAddressServer()` →
    /// `scheduleAtFixedRate(fetchNameServerAddr, 1000*10, 1000*60*2)`。
    /// std-only 无调度器：显式地址面由调用方在启动后立即调用一次
    /// [`BrokerController::apply_user_specified_namesrv`]；寻址面为调用方
    /// 驱动判定（已启动 + 开关 + 距上次 ≥2min，初次 ≥10s）→ 调
    /// `broker_outer_api.fetch_name_server_addr()` 后 [`BrokerController::mark_fetched`]。
    pub fn apply_user_specified_namesrv(&mut self) {
        if let Some(addrs) = &self.config.namesrv_addr.clone() {
            // Java: log.info("Set user specified name server address: {}")
            eprintln!("Set user specified name server address: {}", addrs);
            self.broker_outer_api.update_name_server_address_list(addrs);
        }
    }

    /// 寻址调度到期判定（Java :409-418 初延 10s / 周期 2min）。
    /// 未启动 / 未开开关 / 已显式指定 namesrvAddr → 永不到期（Java 走
    /// else-if 另一分支，不装调度）。
    pub fn fetch_namesrv_due(&self, now_millis: i64) -> bool {
        if !self.is_started()
            || !self.config.fetch_namesrv_addr_by_address_server
            || self.config.namesrv_addr.is_some()
        {
            return false;
        }
        let last = self.last_fetch_namesrv_millis.load(Ordering::SeqCst);
        let started_at = self.started_at_millis.load(Ordering::SeqCst);
        if last == 0 {
            // 初次：10s 初延（:414 行 `1000 * 10`）。
            now_millis - started_at >= 10_000
        } else {
            // 周期：2min（:414 行 `1000 * 60 * 2`）。
            now_millis - last >= 120_000
        }
    }

    /// 寻址锚点推进。
    pub fn mark_fetched(&self, now_millis: i64) {
        self.last_fetch_namesrv_millis.store(now_millis, Ordering::SeqCst);
    }

    /// Java: `startProcessorByHa`（1229-1235 行）——非 slave 启动
    /// `transactionalMessageCheckService`。
    pub fn start_processor_by_ha(&self, is_slave: bool) {
        if !is_slave {
            // Java 逐 service start；service 句柄由调用方持有时钟线程，
            // 此处为装配点（service.start() 由持有线程调用，见 check_service 注）。
            let _ = &self.check_service;
        }
    }

    /// Java: `shutdownProcessorByHa`（1237-1241 行）——停 checkService。
    pub fn shutdown_processor_by_ha(&self) {
        if let Some(service) = &self.check_service {
            service.stop();
        }
    }

    /// Java: `registerSendMessageHook`（1047-1051 行）。
    pub fn register_send_message_hook(&self, hook: Arc<dyn hooks::SendMessageHook>) {
        hooks::register_send_message_hook(hook);
    }

    /// Java: `registerConsumeMessageHook`（1056-1060 行）。
    pub fn register_consume_message_hook(&self, hook: Arc<dyn hooks::ConsumeMessageHook>) {
        hooks::register_consume_message_hook(hook);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{MutexGuard, OnceLock};

    static SERIAL: OnceLock<Mutex<()>> = OnceLock::new();
    fn serial() -> MutexGuard<'static, ()> {
        SERIAL.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    fn mq(topic: &str, id: i32) -> MessageQueue {
        MessageQueue {
            topic: topic.to_string(),
            broker_name: "broker-a".to_string(),
            queue_id: id,
        }
    }

    fn controller() -> BrokerController {
        BrokerController::new(BrokerControllerConfig {
            broker_name: "broker-a".to_string(),
            namesrv_addr: None,
            ..Default::default()
        })
    }

    /// RebalanceLockManager（RebalanceLockManager.java:32-96）：持有/夺取/拒绝。
    #[test]
    fn rebalance_lock_lifecycle() {
        let _s = serial();
        let m = RebalanceLockManager::new();
        let q = mq("T", 0);
        assert!(m.try_lock("G", &q, "c1"));
        assert!(m.is_locked("G", &q, "c1"));
        // 他人持有 → 拒绝（未过期）。
        assert!(!m.try_lock("G", &q, "c2"));
        assert!(!m.is_locked("G", &q, "c2"));
        // 批量：已持有直收，未持有逐项争。
        let got = m.try_lock_batch("G", &[q.clone(), mq("T", 1)], "c1");
        assert_eq!(got.len(), 2);
        // 非归属解锁不摘除。
        m.unlock_batch("G", &[q.clone()], "c2");
        assert!(m.is_locked("G", &q, "c1"));
        // 归属解锁摘除。
        m.unlock_batch("G", &[q.clone()], "c1");
        assert!(!m.is_locked("G", &q, "c1"));
        // 空槽他人可取。
        assert!(m.try_lock("G", &q, "c2"));
    }

    /// 过期夺取（isExpired 60s；以构造超旧时间戳的表项模拟）。
    #[test]
    fn rebalance_lock_expired_is_seizable() {
        let _s = serial();
        let m = RebalanceLockManager::new();
        let q = mq("T", 0);
        m.test_only_seed(
            "G",
            &q,
            "old",
            now_millis() - REBALANCE_LOCK_MAX_LIVE_TIME_MILLIS - 1,
        );
        assert!(m.try_lock("G", &q, "new"));
        assert!(m.is_locked("G", &q, "new"));
    }

    /// 41/42 保真面：unlockBatch 判定是纯归属相等（:201 行
    /// `lockEntry.getClientId().equals(clientId)`），**不查过期** —— 过期
    /// 条目同样被摘除（对偶 isLocked :254-257 行的 `&& !isExpired()` 只
    /// 作用于持有面）。此对称点此前缺测。
    #[test]
    fn rebalance_unlock_batch_removes_expired_owned_entry() {
        let _s = serial();
        let m = RebalanceLockManager::new();
        let q = mq("T", 3);
        m.test_only_seed(
            "G",
            &q,
            "stale",
            now_millis() - REBALANCE_LOCK_MAX_LIVE_TIME_MILLIS - 1,
        );
        // 过期条目在持有面上不可 isLocked（:254-257 行 && !isExpired）。
        assert!(!m.is_locked("G", &q, "stale"));
        // 但 unlockBatch :201 行纯 clientId 相等 → 仍摘除。
        m.unlock_batch("G", &[q.clone()], "stale");
        assert!(m.test_only_is_empty(), "过期条目 unlockBatch 仍被摘除");
        // 空槽他人可立即取。
        assert!(m.try_lock("G", &q, "fresh"));
    }

    /// FilterServerManager（FilterServerManager.java:38-166）：注册/过期/缺口/拼命令。
    #[test]
    fn filter_server_register_scan_and_command() {
        let _s = serial();
        let f = FilterServerManager::new();
        assert!(!f.is_started());
        f.start();
        assert!(f.is_started());
        assert!(f.register_filter_server("10.0.0.1:5678"), "miss → true（新建）");
        assert!(!f.register_filter_server("10.0.0.1:5678"), "hit → false（只续时戳）");
        assert_eq!(f.creation_shortfall(2), 1);
        assert_eq!(f.creation_shortfall(0), 0);
        // 新注册未过期 → 不摘除。
        assert!(f.scan_not_active().is_empty());
        // 注入超旧条目 → 摘除。
        f.table.lock().unwrap().insert(
            "10.0.0.2:5678".to_string(),
            FilterServerInfo {
                addr: "10.0.0.2:5678".to_string(),
                last_update_millis: now_millis() - FILTER_SERVER_MAX_IDLE_TIME_MILLIS - 1,
            },
        );
        assert_eq!(f.scan_not_active(), vec!["10.0.0.2:5678".to_string()]);
        assert_eq!(f.creation_shortfall(2), 1);
        f.shutdown();
        assert!(!f.is_started());
        // buildStartCommand（76-95 行）：-c/-n 拼接 + 双平台形态。
        let cmd = FilterServerManager::build_start_command("/home/rocketmq", Some("127.0.0.1:9876"), Some("/f/broker.conf"), false);
        assert_eq!(cmd, "sh /home/rocketmq/bin/startfsrv.sh -c /f/broker.conf -n 127.0.0.1:9876");
        let win = FilterServerManager::build_start_command("C:\\rocketmq", None, None, true);
        assert_eq!(win, "start /b C:\\rocketmq\\bin\\mqfiltersrv.exe ");
    }

    /// BrokerController 构造装配（BrokerController.java:173-232）+ 地址拼装。
    #[test]
    fn controller_assembly_and_addrs() {
        let _s = serial();
        let c = controller();
        assert_eq!(c.broker_addr(), "127.0.0.1:10911");
        assert_eq!(c.ha_server_addr(), "127.0.0.1:10912");
        assert_eq!(c.config.broker_cluster_name, "DefaultCluster");
        assert_eq!(c.config.broker_id, mix_all::MASTER_ID);
        assert!(!c.is_started());
        // initialize：三管理器 load（空目录恒 true）。
        assert!(c.initialize());
    }

    /// start → register_due 首判命中（BrokerController.java:851-900：首注册 +
    /// 10s/max(10s,min(period,60s)) 周期）；mark 后按周期到期。
    #[test]
    fn register_tick_matches_java_period() {
        let _s = serial();
        let c = controller();
        assert!(!c.register_due(1_000_000));
        c.start();
        assert!(c.is_started());
        // 首判恒命中（start 锚点前移 30s+，period 上限 60s）。
        let now = now_millis();
        assert!(c.register_due(now));
        c.mark_registered(now);
        assert!(!c.register_due(now));
        // period 钳制：配置 5s → 按下限 10s。
        let mut cfg = BrokerControllerConfig::default();
        cfg.register_name_server_period_ms = 5_000;
        let c2 = BrokerController::new(cfg);
        c2.start();
        let n2 = now_millis();
        c2.mark_registered(n2);
        assert!(!c2.register_due(n2 + 9_999));
        assert!(c2.register_due(n2 + 10_000));
    }

    /// handleSlaveSynchronize（1134-1158 行）：非 slave 永不到期；
    /// slave 初次 3s、之后 10s。
    #[test]
    fn slave_sync_tick_matches_java_schedule() {
        let _s = serial();
        let c = controller();
        c.start();
        let started = c.started_at_millis.load(Ordering::SeqCst);
        assert!(!c.slave_sync_due(started + 1_000, false));
        assert!(!c.slave_sync_due(started + 100_000, false));
        assert!(!c.slave_sync_due(started + 2_999, true));
        assert!(c.slave_sync_due(started + 3_000, true));
        c.mark_slave_synced(started + 3_000);
        assert!(!c.slave_sync_due(started + 12_999, true));
        assert!(c.slave_sync_due(started + 13_000, true));
    }

    /// ha 端口派生（BrokerStartup.java:185 `haListenPort = listenPort + 1`）。
    #[test]
    fn ha_port_derives_from_listen_port() {
        let mut cfg = BrokerControllerConfig::default();
        cfg.listen_port = 10911;
        cfg.ha_listen_port = 0;
        cfg.refresh_ha_listen_port();
        assert_eq!(cfg.ha_listen_port, 10912);
        // namesrv 切分（BrokerStartup.java:153 `split(";")`）。
        cfg.namesrv_addr = Some("127.0.0.1:9876; 192.168.0.1:9876 ;".to_string());
        assert_eq!(cfg.namesrv_list(), vec!["127.0.0.1:9876", "192.168.0.1:9876"]);
        cfg.namesrv_addr = None;
        assert!(cfg.namesrv_list().is_empty());
    }

    /// start() namesrv 分支（BrokerController.java:403-420）：
    /// 显式地址 → updateNameServerAddressList + 日志；开关 → 10s 初延/2min
    /// 周期寻址判定；两分支互斥（else-if）。
    #[test]
    fn namesrv_fetch_schedule_matches_java() {
        let _s = serial();
        // 显式 namesrvAddr 面：apply_user_specified_namesrv 落表。
        let mut cfg = BrokerControllerConfig::default();
        cfg.namesrv_addr = Some("10.0.0.1:9876;10.0.0.2:9876".to_string());
        let mut c = BrokerController::new(cfg);
        c.start();
        c.apply_user_specified_namesrv();
        assert_eq!(
            c.broker_outer_api.name_server_address_list,
            vec!["10.0.0.1:9876".to_string(), "10.0.0.2:9876".to_string()]
        );
        // else-if：显式指定时寻址调度不装（开关开着也不到期）。
        let started = c.started_at_millis.load(Ordering::SeqCst);
        c.config.fetch_namesrv_addr_by_address_server = true;
        assert!(!c.fetch_namesrv_due(started + 120_000));

        // 寻址面：未开开关永不到期。
        let mut c2 = controller();
        c2.start();
        assert!(!c2.fetch_namesrv_due(now_millis()));
        // 开关开 → 初延 10s。
        c2.config.fetch_namesrv_addr_by_address_server = true;
        let started2 = c2.started_at_millis.load(Ordering::SeqCst);
        assert!(!c2.fetch_namesrv_due(started2 + 9_999));
        assert!(c2.fetch_namesrv_due(started2 + 10_000));
        // mark 后按 2min 周期。
        c2.mark_fetched(started2 + 10_000);
        assert!(!c2.fetch_namesrv_due(started2 + 10_000 + 119_999));
        assert!(c2.fetch_namesrv_due(started2 + 10_000 + 120_000));
        // 未启动永不到期。
        let mut c3 = controller();
        c3.config.fetch_namesrv_addr_by_address_server = true;
        assert!(!c3.fetch_namesrv_due(now_millis()));
    }

    /// `fetchNamesrvAddrByAddressServer` round-trip（BrokerConfig.java:84-85
    /// @ImportantField，默认 false）——默认面 + object2properties 键形 +
    /// apply_properties 回读。
    #[test]
    fn fetch_namesrv_addr_by_address_server_roundtrip() {
        let cfg = BrokerControllerConfig::default();
        assert!(!cfg.fetch_namesrv_addr_by_address_server);
        let props = cfg.object2properties();
        assert_eq!(
            props.get("fetchNamesrvAddrByAddressServer").map(String::as_str),
            Some("false")
        );

        let mut cfg2 = BrokerControllerConfig::default();
        let mut props = std::collections::HashMap::new();
        props.insert(
            "fetchNamesrvAddrByAddressServer".to_string(),
            "true".to_string(),
        );
        cfg2.apply_properties(&props);
        assert!(cfg2.fetch_namesrv_addr_by_address_server);
        // 回写保持 true（printObjectProperties -p / -m 两面）。
        assert_eq!(
            cfg2.object2properties()
                .get("fetchNamesrvAddrByAddressServer")
                .map(String::as_str),
            Some("true")
        );
    }
}
