//! SlaveSynchronize —— Java
//! `org.apache.rocketmq.broker.slave.SlaveSynchronize`
//! （SlaveSynchronize.java:1-144 行）的 std-only 对等实现。
//!
//! 职责：slave 侧四路同步 —— topic 配置、consumer offset、delay offset 文件、
//! 订阅组配置（`syncAll`，48-53 行），逐项以 master 地址守卫
//! （57 / 81 / 97 / 121 行）并独立吞错继续（73-75 / 89-91 / 113-115 / 139-141 行）。
//!
//! OUR DEVIATION（remoting 未落地）：
//! - 四路抓取（`BrokerOuterAPI#getAllTopicConfig / #getAllConsumerOffset /
//!   #getAllDelayOffset / #getAllSubscriptionGroupConfig`，59-60 / 83-84 /
//!   99-100 / 123-125 行）抽象为 [`MasterSyncClient`] trait（远端形态待实现）；
//! - 定时装配（`BrokerController#handleSlaveSynchronize` 的 scheduleAtFixedRate
//!   3s 初延 / 10s 周期，BrokerController.java:1140-1150）无 executor，
//!   调用方按需调 [`SlaveSynchronize::sync_all`]（进程内由
//!   `InProcessBroker::change_to_slave` 在角色切换时触发单次同步语义的装配点预留）。

use std::path::PathBuf;
use std::sync::Mutex;

use crate::broker::client_manager::{
    ConfigSyncOutcome, ConsumerOffsetManager, SubscriptionGroupManager, TopicConfigManager,
};

/// Java: `brokerController.getBrokerOuterAPI()` 四路抓取面
///（SlaveSynchronize.java:59-60 / 83-84 / 99-100 / 123-125 行）——
/// remoting 未落地，抓取抽象为 trait：`Ok(payload)` = 远端返回体，
/// `Err(_)` = Java 各 `catch (Exception e)` 分支（73-75 / 89-91 / 113-115 /
/// 139-141 行）。payload 即原文字符串（config wrapper JSON / delayOffset 文件体），
/// 不在此层二次编码。
///
/// 非公开测试接缝（remoting 未落地，无生产实现；`sync_all` 的调用方按需注入）。
pub(crate) trait MasterSyncClient {
    /// Java: `getAllTopicConfig(masterAddrBak)`（59-60 行）。
    fn fetch_topic_config(&self, master_addr: &str) -> Result<String, String>;
    /// Java: `getAllConsumerOffset(masterAddrBak)`（83-84 行）。
    fn fetch_consumer_offset(&self, master_addr: &str) -> Result<String, String>;
    /// Java: `getAllDelayOffset(masterAddrBak)`（99-100 行）。
    fn fetch_delay_offset(&self, master_addr: &str) -> Result<String, String>;
    /// Java: `getAllSubscriptionGroupConfig(masterAddrBak)`（123-125 行）。
    fn fetch_subscription_group(&self, master_addr: &str) -> Result<String, String>;
}

/// Java: `SlaveSynchronize`（37-46 行字段 + 构造）。
pub struct SlaveSynchronize {
    /// Java: `masterAddr` volatile（37 行；get/set 见 40-46 行），`None` = Java null。
    master_addr: Mutex<Option<String>>,
    /// Java: `brokerController.getBrokerAddr()` 的判定输入
    ///（57 / 81 / 97 / 121 行 `!masterAddrBak.equals(brokerAddr)`）——
    /// remoting 未落地，由持有方在构造时装配。
    broker_addr: String,
    /// Java: `messageStoreConfig.getStorePathRootDir()`（103-105 行经
    /// `StorePathConfigHelper#getDelayOffsetStorePath` 取 delay 文件名）——
    /// `<root>/config/delayOffset.json`（StorePathConfigHelper.java:47-49）。
    store_root_dir: PathBuf,
}

impl SlaveSynchronize {
    /// Java: `new SlaveSynchronize(brokerController)` —— controller 的三样输入
    ///（brokerAddr / storeRootDir / 外部抓取客户端）显式入参
    ///（抓取客户端改为 `sync_all` 入参，见本模块注记）。
    pub fn new(broker_addr: &str, store_root_dir: PathBuf) -> Self {
        Self {
            master_addr: Mutex::new(None),
            broker_addr: broker_addr.to_string(),
            store_root_dir,
        }
    }

    /// Java: `getMasterAddr`（40-42 行；非公开，调用方经 `sync_all` 间接使用）。
    pub(crate) fn get_master_addr(&self) -> Option<String> {
        self.master_addr.lock().unwrap().clone()
    }

    /// Java: `setMasterAddr`（44-46 行）；`None` = Java null
    ///（`handleSlaveSynchronize` 两分支均 `setMasterAddr(null)`，
    /// BrokerController.java:1139 / 1156 行；非公开装配面）。
    pub(crate) fn set_master_addr(&self, addr: Option<String>) {
        *self.master_addr.lock().unwrap() = addr;
    }

    /// Java: `StorePathConfigHelper#getDelayOffsetStorePath(root)`
    ///（StorePathConfigHelper.java:47-49）—— `<root>/config/delayOffset.json`
    ///（私有 helper；测试经同模块可见）。
    fn delay_offset_path(&self) -> PathBuf {
        self.store_root_dir.join("config").join("delayOffset.json")
    }

    /// Java: `syncAll`（48-53 行，void）—— 四项顺序执行，各守卫 + 独立吞错。
    /// master 未装配（null）或等于本机 → 直接返回，不抓取
    ///（57 / 81 / 97 / 121 行守卫的聚合形态）。
    ///
    /// 各成功分支记一条 info（`Update slave ... from master, {master}`，
    /// 70 / 88 / 107 / 132 行）、失败分支记一条 error（73-75 / 89-91 /
    /// 108-110 / 139-141 行），此处以 `eprintln!` 对等（无日志框架）。
    ///
    /// 非公开（remoting 未落地，无生产抓取客户端，
    /// 调用方按需注入 [`MasterSyncClient`]，见本模块注记）。
    pub(crate) fn sync_all(
        &self,
        topic_manager: &TopicConfigManager,
        offset_manager: &ConsumerOffsetManager,
        subscription_manager: &SubscriptionGroupManager,
        client: &dyn MasterSyncClient,
    ) {
        let Some(master) = self.get_master_addr() else {
            return;
        };
        if master == self.broker_addr {
            return;
        }
        match client.fetch_topic_config(&master) {
            Err(_) => {
                eprintln!("SyncTopicConfig Exception, {}", master);
            }
            Ok(payload) => match topic_manager.sync_from_master(&payload) {
                ConfigSyncOutcome::Updated => {
                    eprintln!("Update slave topic config from master, {}", master);
                }
                ConfigSyncOutcome::Unchanged => {}
                ConfigSyncOutcome::Invalid => {
                    eprintln!("SyncTopicConfig Exception, {}", master);
                }
            },
        };
        match client.fetch_consumer_offset(&master) {
            Err(_) => {
                eprintln!("SyncConsumerOffset Exception, {}", master);
            }
            Ok(payload) => {
                if offset_manager.merge_from_master(&payload) {
                    eprintln!("Update slave consumer offset from master, {}", master);
                } else {
                    eprintln!("SyncConsumerOffset Exception, {}", master);
                }
            }
        };
        match client.fetch_delay_offset(&master) {
            Err(_) => {
                eprintln!("SyncDelayOffset Exception, {}", master);
            }
            Ok(payload) => {
                // Java `SlaveSynchronize.java:99-112`：99-100 行抓取；101 行
                // `if (delayOffset != null)` 守卫仅包裹 103-110 行落盘，
                // 112 行 `log.info("Update slave delay offset ...")` 在守卫之外、
                // 内层 108-110 行 `catch (IOException)` 之外——null 跳过落盘照打
                // Update，落盘 IOException 记 Persist 后仍打 Update。
                // Rust `fetch_delay_offset: Ok(String)` 无 null 对应物
                // （Ok 即非 null 路径；null 路径无载荷可写，仅 Update——此处
                // 无条件 Update 已覆盖）；`saved=false` 仅加记 Persist，不吞 Update。
                let path = self.delay_offset_path();
                let saved = path
                    .parent()
                    .map(|dir| std::fs::create_dir_all(dir).is_ok())
                    .unwrap_or(false)
                    && std::fs::write(&path, payload).is_ok();
                if !saved {
                    eprintln!("Persist file Exception, {}", path.display());
                }
                eprintln!("Update slave delay offset from master, {}", master);
            }
        };
        match client.fetch_subscription_group(&master) {
            Err(_) => {
                eprintln!("SyncSubscriptionGroup Exception, {}", master);
            }
            Ok(payload) => match subscription_manager.sync_from_master(&payload) {
                ConfigSyncOutcome::Updated => {
                    eprintln!("Update slave Subscription Group from master, {}", master);
                }
                ConfigSyncOutcome::Unchanged => {}
                ConfigSyncOutcome::Invalid => {
                    eprintln!("SyncSubscriptionGroup Exception, {}", master);
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::client_manager::TopicConfig;

    /// 四路桩：按项给 `Ok` / `Err`（`Err` 模拟 Java 各 catch 分支）。
    struct StubClient {
        topic: Result<String, String>,
        offset: Result<String, String>,
        delay: Result<String, String>,
        sub: Result<String, String>,
    }

    impl MasterSyncClient for StubClient {
        fn fetch_topic_config(&self, _master_addr: &str) -> Result<String, String> {
            self.topic.clone()
        }
        fn fetch_consumer_offset(&self, _master_addr: &str) -> Result<String, String> {
            self.offset.clone()
        }
        fn fetch_delay_offset(&self, _master_addr: &str) -> Result<String, String> {
            self.delay.clone()
        }
        fn fetch_subscription_group(&self, _master_addr: &str) -> Result<String, String> {
            self.sub.clone()
        }
    }

    fn managers() -> (TopicConfigManager, ConsumerOffsetManager, SubscriptionGroupManager) {
        (
            TopicConfigManager::new(),
            ConsumerOffsetManager::new(),
            SubscriptionGroupManager::new(),
        )
    }

    fn err_client() -> StubClient {
        StubClient {
            topic: Err("no master".to_string()),
            offset: Err("no master".to_string()),
            delay: Err("no master".to_string()),
            sub: Err("no master".to_string()),
        }
    }

    /// 任一抓取被调用即 panic —— 守卫命中时 `sync_all` 不得触网。
    struct NoFetchClient;

    impl MasterSyncClient for NoFetchClient {
        fn fetch_topic_config(&self, _master_addr: &str) -> Result<String, String> {
            panic!("守卫命中时不得抓取 topic");
        }
        fn fetch_consumer_offset(&self, _master_addr: &str) -> Result<String, String> {
            panic!("守卫命中时不得抓取 offset");
        }
        fn fetch_delay_offset(&self, _master_addr: &str) -> Result<String, String> {
            panic!("守卫命中时不得抓取 delay");
        }
        fn fetch_subscription_group(&self, _master_addr: &str) -> Result<String, String> {
            panic!("守卫命中时不得抓取 subscription");
        }
    }

    /// master 未装配（null）→ 直接返回（57 / 81 / 97 / 121 行守卫聚合）：
    /// 无抓取（panic 桩未触发）、管理器状态不变、无 delay 落盘。
    #[test]
    fn sync_all_without_master_skips_everything() {
        let dir = std::env::temp_dir().join("arookieofc_mq_slave_sync_nomaster");
        let _ = std::fs::remove_dir_all(&dir);
        let sync = SlaveSynchronize::new("10.0.0.1:10911", dir.clone());
        let (topics, offsets, subs) = managers();
        offsets.commit_offset("c", "g", "Local", 0, 11);
        let subs_before = subs.subscription_group_table_snapshot();
        sync.sync_all(&topics, &offsets, &subs, &NoFetchClient);
        assert!(topics.select_topic_config("T").is_none());
        assert_eq!(offsets.query_offset("g", "Local", 0), 11);
        assert_eq!(
            subs.subscription_group_table_snapshot(),
            subs_before,
            "无订阅组变更"
        );
        assert!(
            !dir.join("config").join("delayOffset.json").exists(),
            "守卫命中时不得落盘"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// master == brokerAddr → 直接返回（同上守卫）：断言口径同上。
    #[test]
    fn sync_all_with_self_master_skips_everything() {
        let dir = std::env::temp_dir().join("arookieofc_mq_slave_sync_selfmaster");
        let _ = std::fs::remove_dir_all(&dir);
        let sync = SlaveSynchronize::new("10.0.0.1:10911", dir.clone());
        sync.set_master_addr(Some("10.0.0.1:10911".to_string()));
        let (topics, offsets, subs) = managers();
        offsets.commit_offset("c", "g", "Local", 0, 11);
        let subs_before = subs.subscription_group_table_snapshot();
        sync.sync_all(&topics, &offsets, &subs, &NoFetchClient);
        assert!(topics.select_topic_config("T").is_none());
        assert_eq!(offsets.query_offset("g", "Local", 0), 11);
        assert_eq!(
            subs.subscription_group_table_snapshot(),
            subs_before,
            "无订阅组变更"
        );
        assert!(
            !dir.join("config").join("delayOffset.json").exists(),
            "守卫命中时不得落盘"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 抓取抛异常 → 各表/文件保持原状（73-75 / 89-91 / 113-115 / 139-141 行
    /// catch 独立吞错继续，副作用仅日志）。
    #[test]
    fn sync_all_fetch_error_leaves_state_untouched() {
        let dir = std::env::temp_dir().join("arookieofc_mq_slave_sync_fetcherr");
        let _ = std::fs::remove_dir_all(&dir);
        let sync = SlaveSynchronize::new("me:10911", dir.clone());
        sync.set_master_addr(Some("master:10911".to_string()));
        let (topics, offsets, subs) = managers();
        offsets.commit_offset("c", "g", "Local", 0, 11);
        let subs_before = subs.subscription_group_table_snapshot();
        sync.sync_all(&topics, &offsets, &subs, &err_client());
        assert!(topics.select_topic_config("T").is_none());
        assert_eq!(offsets.query_offset("g", "Local", 0), 11);
        assert_eq!(offsets.query_offset("g", "Shared", 0), -1);
        assert_eq!(
            subs.subscription_group_table_snapshot(),
            subs_before,
            "无订阅组变更"
        );
        assert!(
            !dir.join("config").join("delayOffset.json").exists(),
            "抓取失败不得落盘"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// payload 版本固定 `(counter=1, timestamp=1)` —— 从机空管理器版本为
    /// `(0, now)`，首轮必不等（确定性；同毫秒构造的 `DataVersion::new()`
    /// 时间戳碰撞会导致首轮误判 Unchanged），次轮经 assignNewOne 对齐后相等。
    fn topic_wrapper_json(topic: &str, queues: i32) -> String {
        let mut cfg = TopicConfig::new(topic);
        cfg.read_queue_nums = queues;
        cfg.write_queue_nums = queues;
        format!(
            "{{\"topicConfigTable\":{{\"{}\":{}}},\"dataVersion\":{{\"counter\":1,\"timestamp\":1}}}}",
            topic,
            cfg.encode_json()
        )
    }

    /// topic 全链路：首轮应用（clear + putAll + assignNewOne + persist 口径经
    /// `sync_from_master`），次轮版本相等 → 表内容不变（61-62 行分支）。
    #[test]
    fn sync_all_topic_applies_then_stays_put() {
        let sync = SlaveSynchronize::new("me:10911", PathBuf::new());
        sync.set_master_addr(Some("master:10911".to_string()));
        let (topics, offsets, subs) = managers();
        let payload = topic_wrapper_json("T", 4);
        let client = StubClient {
            topic: Ok(payload.clone()),
            offset: Err("x".to_string()),
            delay: Err("x".to_string()),
            sub: Err("x".to_string()),
        };
        sync.sync_all(&topics, &offsets, &subs, &client);
        assert_eq!(
            topics
                .select_topic_config("T")
                .map(|c| c.write_queue_nums),
            Some(4)
        );
        sync.sync_all(&topics, &offsets, &subs, &client);
        assert_eq!(
            topics
                .select_topic_config("T")
                .map(|c| c.write_queue_nums),
            Some(4),
            "次轮版本相等，表内容不变"
        );
    }

    /// 非法载荷 → 各表保持原状（`sync_from_master` Invalid / `merge_from_master`
    /// false 映射的 error 日志分支，无表变更）。
    #[test]
    fn sync_all_invalid_payload_leaves_state_untouched() {
        let sync = SlaveSynchronize::new("me:10911", PathBuf::new());
        sync.set_master_addr(Some("master:10911".to_string()));
        let (topics, offsets, subs) = managers();
        offsets.commit_offset("c", "g", "Local", 0, 11);
        let subs_before = subs.subscription_group_table_snapshot();
        let client = StubClient {
            topic: Ok("not-json".to_string()),
            offset: Ok("not-json".to_string()),
            delay: Err("x".to_string()),
            sub: Ok("not-json".to_string()),
        };
        sync.sync_all(&topics, &offsets, &subs, &client);
        assert!(topics.select_topic_config("T").is_none());
        assert_eq!(offsets.query_offset("g", "Local", 0), 11);
        assert_eq!(
            subs.subscription_group_table_snapshot(),
            subs_before,
            "无订阅组变更"
        );
    }

    /// offset 合并语义：存量 key 保留、主机值覆盖（85-86 行 putAll，非替换）。
    #[test]
    fn sync_all_consumer_offset_merges_not_replaces() {
        let sync = SlaveSynchronize::new("me:10911", PathBuf::new());
        sync.set_master_addr(Some("master:10911".to_string()));
        let (topics, offsets, subs) = managers();
        offsets.commit_offset("c", "g", "Local", 0, 11);
        offsets.commit_offset("c", "g", "Shared", 0, 1);
        let client = StubClient {
            topic: Err("x".to_string()),
            offset: Ok("{\"offsetTable\":{\"Shared@g\":{\"0\":9}}}".to_string()),
            delay: Err("x".to_string()),
            sub: Err("x".to_string()),
        };
        sync.sync_all(&topics, &offsets, &subs, &client);
        assert_eq!(offsets.query_offset("g", "Local", 0), 11, "存量保留");
        assert_eq!(offsets.query_offset("g", "Shared", 0), 9, "主机覆盖");
    }

    /// delay 落盘：原文写 `<root>/config/delayOffset.json`
    ///（103-105 行 + StorePathConfigHelper.java:47-49）。
    #[test]
    fn sync_all_delay_offset_writes_file_verbatim() {
        let dir = std::env::temp_dir().join("arookieofc_mq_slave_sync");
        let _ = std::fs::remove_dir_all(&dir);
        let sync = SlaveSynchronize::new("me:10911", dir.clone());
        assert_eq!(
            sync.delay_offset_path(),
            dir.join("config").join("delayOffset.json")
        );
        sync.set_master_addr(Some("master:10911".to_string()));
        let (topics, offsets, subs) = managers();
        let body = "{\"offsetTable\":{\"1\":77}}";
        let client = StubClient {
            topic: Err("x".to_string()),
            offset: Err("x".to_string()),
            delay: Ok(body.to_string()),
            sub: Err("x".to_string()),
        };
        sync.sync_all(&topics, &offsets, &subs, &client);
        let raw = std::fs::read_to_string(dir.join("config").join("delayOffset.json")).unwrap();
        assert_eq!(raw, body, "原文落盘");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Java `SlaveSynchronize.java:106-112`：内层落盘 `IOException`（108-110 行）
    /// 仅记 Persist，不抛——112 行 Update 照打且后续订阅组分支继续。
    /// `eprintln!` 日志不断言；断言无 panic、文件未落盘、后续分支仍执行。
    #[test]
    fn sync_all_delay_write_failure_still_syncs_subscription() {
        // 以已存在文件充当 store_root_dir：`<file>/config/...` 建目录必败 → saved=false。
        let marker = std::env::temp_dir().join("arookieofc_mq_slave_sync_delayfail");
        let _ = std::fs::remove_dir_all(&marker);
        let _ = std::fs::remove_file(&marker);
        std::fs::write(&marker, b"blocking").unwrap();
        let sync = SlaveSynchronize::new("me:10911", marker.clone());
        sync.set_master_addr(Some("master:10911".to_string()));
        let (topics, offsets, subs) = managers();
        let master_subs = SubscriptionGroupManager::new();
        master_subs.find_subscription_group_config("g-master-only");
        master_subs.find_subscription_group_config("g-master-2");
        let client = StubClient {
            topic: Err("x".to_string()),
            offset: Err("x".to_string()),
            delay: Ok("{\"offsetTable\":{\"1\":77}}".to_string()),
            sub: Ok(master_subs.encode()),
        };
        sync.sync_all(&topics, &offsets, &subs, &client);
        assert!(
            !marker.join("config").join("delayOffset.json").exists(),
            "落盘失败时不得有文件"
        );
        assert_eq!(
            subs.subscription_group_table_snapshot(),
            master_subs.subscription_group_table_snapshot(),
            "delay IOException 后订阅组分支仍执行（108-110 行吞错继续）"
        );
        let _ = std::fs::remove_file(&marker);
    }

    /// set/get master 地址往返（40-46 行）。
    #[test]
    fn master_addr_round_trip() {
        let sync = SlaveSynchronize::new("me:10911", PathBuf::new());
        assert_eq!(sync.get_master_addr(), None);
        sync.set_master_addr(Some("master:10911".to_string()));
        assert_eq!(sync.get_master_addr(), Some("master:10911".to_string()));
        sync.set_master_addr(None);
        assert_eq!(sync.get_master_addr(), None);
    }
}
