#![forbid(unsafe_code)]

//! broker 统计管理 —— 对齐 `org.apache.rocketmq.store.stats.BrokerStatsManager`
//!（`rocketmq-all-4.9.2`，`BrokerStatsManager.java:30-277`）与
//! `org.apache.rocketmq.store.stats.BrokerStats`（`BrokerStats.java:24-93`）。
//!
//! Java 要点（逐行证据）：
//! - 25 个常量（`BrokerStatsManager.java:32-62`）：16 个主统计名、7 个
//!   commercial 统计名、`COMMERCIAL_OWNER`/`SIZE_PER_COUNT`、
//!   `GROUP_GET_FALL_SIZE/FALL_TIME`、`GROUP_GET_LATENCY`。
//! - 双 executor：`BrokerStatsThread`/`CommercialStatsThread`（:69-72）→
//!   无 executor 约定下不建线程；`statsTable` HashMap（:73）16 主 +
//!   7 commercial `StatsItemSet`（:81-104）；两个 moment set
//!   FallSize/FallTime（:75-76）。
//! - `getStatsItem`（:123-130）try-catch 整体包住（表缺名或键缺项都吞）→
//!   null；Rust 以 `and_then` 收敛 `Option`。
//! - `onTopicDeleted`（:132-145）：TOPIC_PUT_* `delValue`；QUEUE_PUT_*、
//!   GROUP_GET_*、QUEUE_GET_*、SNDBCK `delValueByPrefixKey(topic,"@")`；
//!   GROUP_GET_LATENCY 与两个 moment set `delValueByInfixKey(topic,"@")`。
//! - `onGroupDeleted`（:147-156）：GROUP_GET_*、QUEUE_GET_*、SNDBCK、
//!   GROUP_GET_LATENCY 与两个 moment set 全 `delValueBySuffixKey(group,"@")`。
//! - inc 系列键格式：`incQueuePutNums/PutSize`（:158-168）键
//!   `topic@queueId`；`incQueueGetNums/Size`（:170-178）键
//!   `topic@queueId@group`（`buildStatsKey(buildStatsKey(topic,queueId),group)`，
//!   :171/:176）；`incGroupGetNums/Size`（:192-195/:205-208）键
//!   `topic@group`；`incGroupGetLatency`（:210-213）键
//!   `String.format("%d@%s@%s", queueId, topic, group)`；
//!   `incBrokerPutNums/GetNums`（:215-225）键 `clusterName`，直接
//!   `getAndCreateStatsItem(...).getValue().add(...)`（不走 addValue）。
//! - `buildStatsKey`（:197-203）`prefix+"@"+suffix`；
//!   `buildCommercialStatsKey`（:255-265）`owner@topic@group@type`。
//! - `tpsGroupGetNums`（:232-235）= `GROUP_GET_NUMS` 分钟
//!   `StatsSnapshot.getTps()`。
//! - `recordDiskFallBehindTime/Size`（:237-247）：moment set 键
//!   `%d@%s@%s`，`getValue().set(fallBehind)`。
//! - `incCommercialValue`（:249-253）：统计名由入参 `key` 给定，键
//!   `buildCommercialStatsKey`，`addValue(statsKey, incValue, 1)`。
//! - `StatsType`（:267-276）8 值全建模。
//! - `BrokerStats.java:24-93`：4 个 volatile 晨间水位（:29-35）；
//!   `record()`（:41-52）两段位移后取 `getStoreStatsService()` 计数并落
//!   两行日志；`getMsgPut/GetTotalTodayNow`（:86-92）直读计数。
//!
//! 偏差（std-only，无线格式影响）：
//! - `BrokerStats` 不持 `DefaultMessageStore`（Java `:27/:37-39`），改持
//!   `Arc<StoreStatsService>`（Java `:46/:48/:87/:91` 唯一取用面）。
//! - `record()`（Java `:50-51` 落 BROKER logger）偏差为返回两行
//!   `Vec<String>`（对齐 `StoreStatsService::store_tps_line` 先例）。
//! - volatile 4 字段 → `AtomicI64`（`record()` 双写非原子，Java volatile
//!   亦非跨字段原子，语义对齐）。
//! - 无 executor 线程：`start()/shutdown()`（Java `:115-121`）为空实现
//!   保留签名；`StatsItemSet` 级定时器由调用方经
//!   `sampling_tick_*`/`print_tick_*` 驱动（见 `common/stats.rs` 注记）。

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use crate::common::stats::{
    MomentStatsItemSet, StatsItem, StatsItemSet, StatsSnapshot,
};
use crate::store::stats::StoreStatsService;

// ---------------------------------------------------------------------------
// 常量 —— Java `BrokerStatsManager.java:32-62`（逐字字符串）
// ---------------------------------------------------------------------------

/// Java: `:32`。
pub const QUEUE_PUT_NUMS: &str = "QUEUE_PUT_NUMS";
/// Java: `:33`。
pub const QUEUE_PUT_SIZE: &str = "QUEUE_PUT_SIZE";
/// Java: `:34`。
pub const QUEUE_GET_NUMS: &str = "QUEUE_GET_NUMS";
/// Java: `:35`。
pub const QUEUE_GET_SIZE: &str = "QUEUE_GET_SIZE";
/// Java: `:36`。
pub const TOPIC_PUT_NUMS: &str = "TOPIC_PUT_NUMS";
/// Java: `:37`。
pub const TOPIC_PUT_SIZE: &str = "TOPIC_PUT_SIZE";
/// Java: `:38`。
pub const GROUP_GET_NUMS: &str = "GROUP_GET_NUMS";
/// Java: `:39`。
pub const GROUP_GET_SIZE: &str = "GROUP_GET_SIZE";
/// Java: `:40`。
pub const SNDBCK_PUT_NUMS: &str = "SNDBCK_PUT_NUMS";
/// Java: `:41`。
pub const BROKER_PUT_NUMS: &str = "BROKER_PUT_NUMS";
/// Java: `:42`。
pub const BROKER_GET_NUMS: &str = "BROKER_GET_NUMS";
/// Java: `:43`。
pub const GROUP_GET_FROM_DISK_NUMS: &str = "GROUP_GET_FROM_DISK_NUMS";
/// Java: `:44`。
pub const GROUP_GET_FROM_DISK_SIZE: &str = "GROUP_GET_FROM_DISK_SIZE";
/// Java: `:45`。
pub const BROKER_GET_FROM_DISK_NUMS: &str = "BROKER_GET_FROM_DISK_NUMS";
/// Java: `:46`。
pub const BROKER_GET_FROM_DISK_SIZE: &str = "BROKER_GET_FROM_DISK_SIZE";
// For commercial
/// Java: `:48`。
pub const COMMERCIAL_SEND_TIMES: &str = "COMMERCIAL_SEND_TIMES";
/// Java: `:49`。
pub const COMMERCIAL_SNDBCK_TIMES: &str = "COMMERCIAL_SNDBCK_TIMES";
/// Java: `:50`。
pub const COMMERCIAL_RCV_TIMES: &str = "COMMERCIAL_RCV_TIMES";
/// Java: `:51`。
pub const COMMERCIAL_RCV_EPOLLS: &str = "COMMERCIAL_RCV_EPOLLS";
/// Java: `:52`。
pub const COMMERCIAL_SEND_SIZE: &str = "COMMERCIAL_SEND_SIZE";
/// Java: `:53`。
pub const COMMERCIAL_RCV_SIZE: &str = "COMMERCIAL_RCV_SIZE";
/// Java: `:54`。
pub const COMMERCIAL_PERM_FAILURES: &str = "COMMERCIAL_PERM_FAILURES";
/// Java: `:55`。`broker/hooks.rs` 已有同值常量（commercial 路径先行落地），
/// 此处为正源；hooks 侧维持 re-export 语义不变。
pub const COMMERCIAL_OWNER: &str = "Owner";
// Message Size limit for one api-calling count.
/// Java: `:57`。
pub const SIZE_PER_COUNT: f64 = 64.0 * 1024.0;
/// Java: `:59`。
pub const GROUP_GET_FALL_SIZE: &str = "GROUP_GET_FALL_SIZE";
/// Java: `:60`。
pub const GROUP_GET_FALL_TIME: &str = "GROUP_GET_FALL_TIME";
// Pull Message Latency
/// Java: `:62`。
pub const GROUP_GET_LATENCY: &str = "GROUP_GET_LATENCY";

/// Java: `LoggerName.java:32` `ROCKETMQ_STATS_LOGGER_NAME`（logger 名常量，
/// 打印行前缀域；Rust 侧打印行返回不落 logger，保留常量对位）。
pub const ROCKETMQ_STATS_LOGGER_NAME: &str = "RocketmqStats";
/// Java: `LoggerName.java:33` `COMMERCIAL_LOGGER_NAME`。
pub const COMMERCIAL_LOGGER_NAME: &str = "RocketmqCommercial";

/// Java: `BrokerStatsManager.java:267-276` `StatsType`（8 值全建模）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatsType {
    /// Java: `SEND_SUCCESS`。
    SendSuccess,
    /// Java: `SEND_FAILURE`。
    SendFailure,
    /// Java: `SEND_BACK`。
    SendBack,
    /// Java: `SEND_TIMER`。
    SendTimer,
    /// Java: `SEND_TRANSACTION`。
    SendTransaction,
    /// Java: `RCV_SUCCESS`。
    RcvSuccess,
    /// Java: `RCV_EPOLLS`。
    RcvEpolls,
    /// Java: `PERM_FAILURE`。
    PermFailure,
}

impl StatsType {
    /// Java 调用面 `statsTable.get(key)` 的统计名（`AdminBrokerProcessor`/
    /// `SendMessageProcessor` 以 `BrokerStatsManager.StatsType.*` 传名）。
    pub fn as_str(&self) -> &'static str {
        match self {
            StatsType::SendSuccess => COMMERCIAL_SEND_TIMES,
            StatsType::SendFailure => COMMERCIAL_SEND_TIMES,
            StatsType::SendBack => COMMERCIAL_SNDBCK_TIMES,
            StatsType::SendTimer => COMMERCIAL_SEND_TIMES,
            StatsType::SendTransaction => COMMERCIAL_SEND_TIMES,
            StatsType::RcvSuccess => COMMERCIAL_RCV_TIMES,
            StatsType::RcvEpolls => COMMERCIAL_RCV_EPOLLS,
            StatsType::PermFailure => COMMERCIAL_PERM_FAILURES,
        }
    }
}

/// Java: `org.apache.rocketmq.store.stats.BrokerStatsManager`
///（`BrokerStatsManager.java:30-277`）。
pub struct BrokerStatsManager {
    /// Java: `:74` `clusterName`（`incBrokerPutNums/GetNums` 键）。
    cluster_name: String,
    /// Java: `:73` `statsTable` HashMap → Mutex<HashMap>（16 主 + 7 commercial）。
    stats_table: Mutex<HashMap<String, Arc<StatsItemSet>>>,
    /// Java: `:75` `momentStatsItemSetFallSize`。
    moment_stats_item_set_fall_size: MomentStatsItemSet,
    /// Java: `:76` `momentStatsItemSetFallTime`。
    moment_stats_item_set_fall_time: MomentStatsItemSet,
}

impl BrokerStatsManager {
    /// Java: `:78-105` 构造器（16 主 + 7 commercial 表项；moment 两 set
    /// 字段初始化）。
    pub fn new(cluster_name: &str) -> Self {
        let mut table = HashMap::new();
        // Java `:81-96`（主统计，BrokerStatsThread executor + log）。
        table.insert(
            QUEUE_PUT_NUMS.to_string(),
            Arc::new(StatsItemSet::new(QUEUE_PUT_NUMS)),
        );
        table.insert(
            QUEUE_PUT_SIZE.to_string(),
            Arc::new(StatsItemSet::new(QUEUE_PUT_SIZE)),
        );
        table.insert(
            QUEUE_GET_NUMS.to_string(),
            Arc::new(StatsItemSet::new(QUEUE_GET_NUMS)),
        );
        table.insert(
            QUEUE_GET_SIZE.to_string(),
            Arc::new(StatsItemSet::new(QUEUE_GET_SIZE)),
        );
        table.insert(
            TOPIC_PUT_NUMS.to_string(),
            Arc::new(StatsItemSet::new(TOPIC_PUT_NUMS)),
        );
        table.insert(
            TOPIC_PUT_SIZE.to_string(),
            Arc::new(StatsItemSet::new(TOPIC_PUT_SIZE)),
        );
        table.insert(
            GROUP_GET_NUMS.to_string(),
            Arc::new(StatsItemSet::new(GROUP_GET_NUMS)),
        );
        table.insert(
            GROUP_GET_SIZE.to_string(),
            Arc::new(StatsItemSet::new(GROUP_GET_SIZE)),
        );
        table.insert(
            GROUP_GET_LATENCY.to_string(),
            Arc::new(StatsItemSet::new(GROUP_GET_LATENCY)),
        );
        table.insert(
            SNDBCK_PUT_NUMS.to_string(),
            Arc::new(StatsItemSet::new(SNDBCK_PUT_NUMS)),
        );
        table.insert(
            BROKER_PUT_NUMS.to_string(),
            Arc::new(StatsItemSet::new(BROKER_PUT_NUMS)),
        );
        table.insert(
            BROKER_GET_NUMS.to_string(),
            Arc::new(StatsItemSet::new(BROKER_GET_NUMS)),
        );
        table.insert(
            GROUP_GET_FROM_DISK_NUMS.to_string(),
            Arc::new(StatsItemSet::new(GROUP_GET_FROM_DISK_NUMS)),
        );
        table.insert(
            GROUP_GET_FROM_DISK_SIZE.to_string(),
            Arc::new(StatsItemSet::new(GROUP_GET_FROM_DISK_SIZE)),
        );
        table.insert(
            BROKER_GET_FROM_DISK_NUMS.to_string(),
            Arc::new(StatsItemSet::new(BROKER_GET_FROM_DISK_NUMS)),
        );
        table.insert(
            BROKER_GET_FROM_DISK_SIZE.to_string(),
            Arc::new(StatsItemSet::new(BROKER_GET_FROM_DISK_SIZE)),
        );
        // Java `:98-104`（commercial，CommercialStatsThread executor +
        // COMMERCIAL_LOG）。
        table.insert(
            COMMERCIAL_SEND_TIMES.to_string(),
            Arc::new(StatsItemSet::new(COMMERCIAL_SEND_TIMES)),
        );
        table.insert(
            COMMERCIAL_RCV_TIMES.to_string(),
            Arc::new(StatsItemSet::new(COMMERCIAL_RCV_TIMES)),
        );
        table.insert(
            COMMERCIAL_SEND_SIZE.to_string(),
            Arc::new(StatsItemSet::new(COMMERCIAL_SEND_SIZE)),
        );
        table.insert(
            COMMERCIAL_RCV_SIZE.to_string(),
            Arc::new(StatsItemSet::new(COMMERCIAL_RCV_SIZE)),
        );
        table.insert(
            COMMERCIAL_RCV_EPOLLS.to_string(),
            Arc::new(StatsItemSet::new(COMMERCIAL_RCV_EPOLLS)),
        );
        table.insert(
            COMMERCIAL_SNDBCK_TIMES.to_string(),
            Arc::new(StatsItemSet::new(COMMERCIAL_SNDBCK_TIMES)),
        );
        table.insert(
            COMMERCIAL_PERM_FAILURES.to_string(),
            Arc::new(StatsItemSet::new(COMMERCIAL_PERM_FAILURES)),
        );
        Self {
            cluster_name: cluster_name.to_string(),
            stats_table: Mutex::new(table),
            // Java `:75-76`（两 moment set 构造即武装定时器，调用方驱动）。
            moment_stats_item_set_fall_size: MomentStatsItemSet::new(GROUP_GET_FALL_SIZE),
            moment_stats_item_set_fall_time: MomentStatsItemSet::new(GROUP_GET_FALL_TIME),
        }
    }

    /// Java: `:107-109` `getMomentStatsItemSetFallSize`。
    pub fn moment_stats_item_set_fall_size(&self) -> &MomentStatsItemSet {
        &self.moment_stats_item_set_fall_size
    }

    /// Java: `:111-113` `getMomentStatsItemSetFallTime`。
    pub fn moment_stats_item_set_fall_time(&self) -> &MomentStatsItemSet {
        &self.moment_stats_item_set_fall_time
    }

    /// Java: `:115-116` `start()`（executor 空转，保留签名）。
    pub fn start(&self) {}

    /// Java: `:118-121` `shutdown()`（无线程可停，保留签名）。
    pub fn shutdown(&self) {}

    /// Java: `:123-130` `getStatsItem`（try-catch 吞一切 → null）。
    pub fn get_stats_item(&self, stats_name: &str, stats_key: &str) -> Option<Arc<StatsItem>> {
        self.stats_table
            .lock()
            .unwrap()
            .get(stats_name)
            .and_then(|set| set.get_stats_item(stats_key))
    }

    /// Java: `:132-145` `onTopicDeleted`。
    pub fn on_topic_deleted(&self, topic: &str) {
        let table = self.stats_table.lock().unwrap();
        table.get(TOPIC_PUT_NUMS).unwrap().del_value(topic);
        table.get(TOPIC_PUT_SIZE).unwrap().del_value(topic);
        table
            .get(QUEUE_PUT_NUMS)
            .unwrap()
            .del_value_by_prefix_key(topic, "@");
        table
            .get(QUEUE_PUT_SIZE)
            .unwrap()
            .del_value_by_prefix_key(topic, "@");
        table
            .get(GROUP_GET_NUMS)
            .unwrap()
            .del_value_by_prefix_key(topic, "@");
        table
            .get(GROUP_GET_SIZE)
            .unwrap()
            .del_value_by_prefix_key(topic, "@");
        table
            .get(QUEUE_GET_NUMS)
            .unwrap()
            .del_value_by_prefix_key(topic, "@");
        table
            .get(QUEUE_GET_SIZE)
            .unwrap()
            .del_value_by_prefix_key(topic, "@");
        table
            .get(SNDBCK_PUT_NUMS)
            .unwrap()
            .del_value_by_prefix_key(topic, "@");
        table
            .get(GROUP_GET_LATENCY)
            .unwrap()
            .del_value_by_infix_key(topic, "@");
        drop(table);
        // Java `:143-144`（moment 两 set）。
        self.moment_stats_item_set_fall_size
            .del_value_by_infix_key(topic, "@");
        self.moment_stats_item_set_fall_time
            .del_value_by_infix_key(topic, "@");
    }

    /// Java: `:147-156` `onGroupDeleted`。
    pub fn on_group_deleted(&self, group: &str) {
        let table = self.stats_table.lock().unwrap();
        table
            .get(GROUP_GET_NUMS)
            .unwrap()
            .del_value_by_suffix_key(group, "@");
        table
            .get(GROUP_GET_SIZE)
            .unwrap()
            .del_value_by_suffix_key(group, "@");
        table
            .get(QUEUE_GET_NUMS)
            .unwrap()
            .del_value_by_suffix_key(group, "@");
        table
            .get(QUEUE_GET_SIZE)
            .unwrap()
            .del_value_by_suffix_key(group, "@");
        table
            .get(SNDBCK_PUT_NUMS)
            .unwrap()
            .del_value_by_suffix_key(group, "@");
        table
            .get(GROUP_GET_LATENCY)
            .unwrap()
            .del_value_by_suffix_key(group, "@");
        drop(table);
        // Java `:154-155`（moment 两 set）。
        self.moment_stats_item_set_fall_size
            .del_value_by_suffix_key(group, "@");
        self.moment_stats_item_set_fall_time
            .del_value_by_suffix_key(group, "@");
    }

    /// Java: `:158-160` `incQueuePutNums(topic, queueId)`。
    pub fn inc_queue_put_nums(&self, topic: &str, queue_id: i32) {
        self.stats_table
            .lock()
            .unwrap()
            .get(QUEUE_PUT_NUMS)
            .unwrap()
            .add_value(&build_stats_key(topic, &queue_id.to_string()), 1, 1);
    }

    /// Java: `:162-164` `incQueuePutNums(topic, queueId, num, times)` 重载
    /// → `inc_queue_put_nums_n`。
    pub fn inc_queue_put_nums_n(&self, topic: &str, queue_id: i32, num: i64, times: i64) {
        self.stats_table
            .lock()
            .unwrap()
            .get(QUEUE_PUT_NUMS)
            .unwrap()
            .add_value(&build_stats_key(topic, &queue_id.to_string()), num, times);
    }

    /// Java: `:166-168` `incQueuePutSize`。
    pub fn inc_queue_put_size(&self, topic: &str, queue_id: i32, size: i64) {
        self.stats_table
            .lock()
            .unwrap()
            .get(QUEUE_PUT_SIZE)
            .unwrap()
            .add_value(&build_stats_key(topic, &queue_id.to_string()), size, 1);
    }

    /// Java: `:170-173` `incQueueGetNums`（键 `topic@queueId@group`）。
    pub fn inc_queue_get_nums(&self, group: &str, topic: &str, queue_id: i32, inc_value: i64) {
        let stats_key = build_stats_key(&build_stats_key(topic, &queue_id.to_string()), group);
        self.stats_table
            .lock()
            .unwrap()
            .get(QUEUE_GET_NUMS)
            .unwrap()
            .add_value(&stats_key, inc_value, 1);
    }

    /// Java: `:175-178` `incQueueGetSize`（键 `topic@queueId@group`）。
    pub fn inc_queue_get_size(&self, group: &str, topic: &str, queue_id: i32, inc_value: i64) {
        let stats_key = build_stats_key(&build_stats_key(topic, &queue_id.to_string()), group);
        self.stats_table
            .lock()
            .unwrap()
            .get(QUEUE_GET_SIZE)
            .unwrap()
            .add_value(&stats_key, inc_value, 1);
    }

    /// Java: `:180-182` `incTopicPutNums(topic)`。
    pub fn inc_topic_put_nums(&self, topic: &str) {
        self.stats_table
            .lock()
            .unwrap()
            .get(TOPIC_PUT_NUMS)
            .unwrap()
            .add_value(topic, 1, 1);
    }

    /// Java: `:184-186` `incTopicPutNums(topic, num, times)` 重载
    /// → `inc_topic_put_nums_n`。
    pub fn inc_topic_put_nums_n(&self, topic: &str, num: i64, times: i64) {
        self.stats_table
            .lock()
            .unwrap()
            .get(TOPIC_PUT_NUMS)
            .unwrap()
            .add_value(topic, num, times);
    }

    /// Java: `:188-190` `incTopicPutSize`。
    pub fn inc_topic_put_size(&self, topic: &str, size: i64) {
        self.stats_table
            .lock()
            .unwrap()
            .get(TOPIC_PUT_SIZE)
            .unwrap()
            .add_value(topic, size, 1);
    }

    /// Java: `:192-195` `incGroupGetNums`（键 `topic@group`）。
    pub fn inc_group_get_nums(&self, group: &str, topic: &str, inc_value: i64) {
        let stats_key = build_stats_key(topic, group);
        self.stats_table
            .lock()
            .unwrap()
            .get(GROUP_GET_NUMS)
            .unwrap()
            .add_value(&stats_key, inc_value, 1);
    }

    /// Java: `:205-208` `incGroupGetSize`（键 `topic@group`）。
    pub fn inc_group_get_size(&self, group: &str, topic: &str, inc_value: i64) {
        let stats_key = build_stats_key(topic, group);
        self.stats_table
            .lock()
            .unwrap()
            .get(GROUP_GET_SIZE)
            .unwrap()
            .add_value(&stats_key, inc_value, 1);
    }

    /// Java: `:210-213` `incGroupGetLatency`（键 `%d@%s@%s`）。
    pub fn inc_group_get_latency(&self, group: &str, topic: &str, queue_id: i32, inc_value: i64) {
        let stats_key = format!("{}@{}@{}", queue_id, topic, group);
        self.stats_table
            .lock()
            .unwrap()
            .get(GROUP_GET_LATENCY)
            .unwrap()
            .add_value(&stats_key, inc_value, 1);
    }

    /// Java: `:215-217` `incBrokerPutNums()`（键 `clusterName`）。
    pub fn inc_broker_put_nums(&self) {
        self.stats_table
            .lock()
            .unwrap()
            .get(BROKER_PUT_NUMS)
            .unwrap()
            .get_and_create_stats_item(&self.cluster_name)
            .add_value(1);
    }

    /// Java: `:219-221` `incBrokerPutNums(incValue)` 重载 → `inc_broker_put_nums_n`。
    pub fn inc_broker_put_nums_n(&self, inc_value: i64) {
        self.stats_table
            .lock()
            .unwrap()
            .get(BROKER_PUT_NUMS)
            .unwrap()
            .get_and_create_stats_item(&self.cluster_name)
            .add_value(inc_value);
    }

    /// Java: `:223-225` `incBrokerGetNums(incValue)`（键 `clusterName`）。
    pub fn inc_broker_get_nums(&self, inc_value: i64) {
        self.stats_table
            .lock()
            .unwrap()
            .get(BROKER_GET_NUMS)
            .unwrap()
            .get_and_create_stats_item(&self.cluster_name)
            .add_value(inc_value);
    }

    /// Java: `:227-230` `incSendBackNums`（键 `topic@group`）。
    pub fn inc_send_back_nums(&self, group: &str, topic: &str) {
        let stats_key = build_stats_key(topic, group);
        self.stats_table
            .lock()
            .unwrap()
            .get(SNDBCK_PUT_NUMS)
            .unwrap()
            .add_value(&stats_key, 1, 1);
    }

    /// Java: `:232-235` `tpsGroupGetNums`（GROUP_GET_NUMS 分钟 tps）。
    pub fn tps_group_get_nums(&self, group: &str, topic: &str) -> f64 {
        let stats_key = build_stats_key(topic, group);
        self.stats_table
            .lock()
            .unwrap()
            .get(GROUP_GET_NUMS)
            .unwrap()
            .get_stats_data_in_minute(&stats_key)
            .tps
    }

    /// Java: `:237-241` `recordDiskFallBehindTime`（键 `%d@%s@%s`）。
    pub fn record_disk_fall_behind_time(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        fall_behind: i64,
    ) {
        let stats_key = format!("{}@{}@{}", queue_id, topic, group);
        self.moment_stats_item_set_fall_time
            .get_and_create_stats_item(&stats_key)
            .set_value(fall_behind as u64);
    }

    /// Java: `:243-247` `recordDiskFallBehindSize`（键 `%d@%s@%s`）。
    pub fn record_disk_fall_behind_size(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        fall_behind: i64,
    ) {
        let stats_key = format!("{}@{}@{}", queue_id, topic, group);
        self.moment_stats_item_set_fall_size
            .get_and_create_stats_item(&stats_key)
            .set_value(fall_behind as u64);
    }

    /// Java: `:249-253` `incCommercialValue`（统计名入参，键
    /// `owner@topic@group@type`）。
    pub fn inc_commercial_value(
        &self,
        key: &str,
        owner: &str,
        group: &str,
        topic: &str,
        type_: &str,
        inc_value: i64,
    ) {
        let stats_key = build_commercial_stats_key(owner, topic, group, type_);
        self.stats_table
            .lock()
            .unwrap()
            .get(key)
            .unwrap()
            .add_value(&stats_key, inc_value, 1);
    }

    /// Java: `:255-265` `buildCommercialStatsKey`。
    pub fn build_commercial_stats_key(
        &self,
        owner: &str,
        topic: &str,
        group: &str,
        type_: &str,
    ) -> String {
        build_commercial_stats_key(owner, topic, group, type_)
    }

    /// Java: `:197-203` `buildStatsKey`（实例方法对位）。
    pub fn build_stats_key(&self, prefix: &str, suffix: &str) -> String {
        build_stats_key(prefix, suffix)
    }

    /// 分钟/小时/日快照读取（`viewBrokerStatsData` 的 manager 对面；
    /// `StatsItemSet.java:231-253` 缺项回空快照）。
    pub fn get_stats_data_in_minute(&self, stats_name: &str, stats_key: &str) -> StatsSnapshot {
        self.stats_table
            .lock()
            .unwrap()
            .get(stats_name)
            .map(|set| set.get_stats_data_in_minute(stats_key))
            .unwrap_or_default()
    }

    /// 小时快照读取（同上）。
    pub fn get_stats_data_in_hour(&self, stats_name: &str, stats_key: &str) -> StatsSnapshot {
        self.stats_table
            .lock()
            .unwrap()
            .get(stats_name)
            .map(|set| set.get_stats_data_in_hour(stats_key))
            .unwrap_or_default()
    }

    /// 日快照读取（同上）。
    pub fn get_stats_data_in_day(&self, stats_name: &str, stats_key: &str) -> StatsSnapshot {
        self.stats_table
            .lock()
            .unwrap()
            .get(stats_name)
            .map(|set| set.get_stats_data_in_day(stats_key))
            .unwrap_or_default()
    }

    /// 测试专用：对全部表项驱动一轮采样 tick（`stats_table` 私有，
    /// 跨模块测试无法直读；无 executor 约定下快照断言必须先驱动采样，
    /// 见仓内 `common/stats.rs` 调用方驱动约定）。
    #[cfg(test)]
    pub fn sampling_tick_all_for_test(&self) {
        for set in self.stats_table.lock().unwrap().values() {
            set.sampling_tick_seconds();
            set.sampling_tick_minutes();
            set.sampling_tick_hour();
        }
    }
}

/// Java: `BrokerStatsManager.java:197-203` `buildStatsKey`（自由函数，供
/// 实例方法与测试复用；StringBuffer 拼接语义 = `prefix@suffix`）。
pub fn build_stats_key(prefix: &str, suffix: &str) -> String {
    let mut s = String::with_capacity(prefix.len() + suffix.len() + 1);
    s.push_str(prefix);
    s.push('@');
    s.push_str(suffix);
    s
}

/// Java: `BrokerStatsManager.java:255-265` `buildCommercialStatsKey`
///（`owner@topic@group@type`）。
pub fn build_commercial_stats_key(owner: &str, topic: &str, group: &str, type_: &str) -> String {
    let mut s = String::with_capacity(
        owner.len() + topic.len() + group.len() + type_.len() + 3,
    );
    s.push_str(owner);
    s.push('@');
    s.push_str(topic);
    s.push('@');
    s.push_str(group);
    s.push('@');
    s.push_str(type_);
    s
}

/// Java: `org.apache.rocketmq.store.stats.BrokerStats`
///（`BrokerStats.java:24-93`）。
///
/// 偏差：不持 `DefaultMessageStore`（Java `:27`），改持
/// `Arc<StoreStatsService>`（Java `:46/:48/:87/:91` 唯一取用面）。
pub struct BrokerStats {
    /// Java: `:29` `msgPutTotalYesterdayMorning` volatile → AtomicI64。
    msg_put_total_yesterday_morning: AtomicI64,
    /// Java: `:31` `msgPutTotalTodayMorning`。
    msg_put_total_today_morning: AtomicI64,
    /// Java: `:33` `msgGetTotalYesterdayMorning`。
    msg_get_total_yesterday_morning: AtomicI64,
    /// Java: `:35` `msgGetTotalTodayMorning`。
    msg_get_total_today_morning: AtomicI64,
    /// Java: `:27` `defaultMessageStore.getStoreStatsService()` 收敛。
    store_stats_service: Arc<StoreStatsService>,
}

impl BrokerStats {
    /// Java: `:37-39` 构造器。
    pub fn new(store_stats_service: Arc<StoreStatsService>) -> Self {
        Self {
            msg_put_total_yesterday_morning: AtomicI64::new(0),
            msg_put_total_today_morning: AtomicI64::new(0),
            msg_get_total_yesterday_morning: AtomicI64::new(0),
            msg_get_total_today_morning: AtomicI64::new(0),
            store_stats_service,
        }
    }

    /// Java: `:41-52` `record()`（两段位移后取计数；日志两行偏差为返回值）。
    pub fn record(&self) -> Vec<String> {
        // Java `:42-43`。
        self.msg_put_total_yesterday_morning.store(
            self.msg_put_total_today_morning.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );
        self.msg_get_total_yesterday_morning.store(
            self.msg_get_total_today_morning.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );
        // Java `:45-48`（`getPutMessageTimesTotal` :195、
        // `getGetMessageTransferedMsgCount().longValue()` :538）。
        let put_total = self.store_stats_service.put_message_times_total() as i64;
        let get_total = self.store_stats_service.get_message_transfered_msg_count() as i64;
        self.msg_put_total_today_morning.store(put_total, Ordering::SeqCst);
        self.msg_get_total_today_morning.store(get_total, Ordering::SeqCst);
        // Java `:50-51`（BROKER logger；偏差：返回行）。
        vec![
            format!(
                "yesterday put message total: {}",
                put_total - self.msg_put_total_yesterday_morning.load(Ordering::SeqCst)
            ),
            format!(
                "yesterday get message total: {}",
                get_total - self.msg_get_total_yesterday_morning.load(Ordering::SeqCst)
            ),
        ]
    }

    /// Java: `:54-56`。
    pub fn msg_put_total_yesterday_morning(&self) -> i64 {
        self.msg_put_total_yesterday_morning.load(Ordering::SeqCst)
    }

    /// Java: `:58-60`。
    pub fn set_msg_put_total_yesterday_morning(&self, v: i64) {
        self.msg_put_total_yesterday_morning.store(v, Ordering::SeqCst);
    }

    /// Java: `:62-64`。
    pub fn msg_put_total_today_morning(&self) -> i64 {
        self.msg_put_total_today_morning.load(Ordering::SeqCst)
    }

    /// Java: `:66-68`。
    pub fn set_msg_put_total_today_morning(&self, v: i64) {
        self.msg_put_total_today_morning.store(v, Ordering::SeqCst);
    }

    /// Java: `:70-72`。
    pub fn msg_get_total_yesterday_morning(&self) -> i64 {
        self.msg_get_total_yesterday_morning.load(Ordering::SeqCst)
    }

    /// Java: `:74-76`。
    pub fn set_msg_get_total_yesterday_morning(&self, v: i64) {
        self.msg_get_total_yesterday_morning.store(v, Ordering::SeqCst);
    }

    /// Java: `:78-80`。
    pub fn msg_get_total_today_morning(&self) -> i64 {
        self.msg_get_total_today_morning.load(Ordering::SeqCst)
    }

    /// Java: `:82-84`。
    pub fn set_msg_get_total_today_morning(&self, v: i64) {
        self.msg_get_total_today_morning.store(v, Ordering::SeqCst);
    }

    /// Java: `:86-88` `getMsgPutTotalTodayNow`。
    pub fn msg_put_total_today_now(&self) -> i64 {
        self.store_stats_service.put_message_times_total() as i64
    }

    /// Java: `:90-92` `getMsgGetTotalTodayNow`。
    pub fn msg_get_total_today_now(&self) -> i64 {
        self.store_stats_service.get_message_transfered_msg_count() as i64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 表装配（Java `:81-104`）：16 主 + 7 commercial + 2 moment 可达。
    #[test]
    fn table_fully_armed() {
        let mgr = BrokerStatsManager::new("c1");
        for name in [
            QUEUE_PUT_NUMS, QUEUE_PUT_SIZE, QUEUE_GET_NUMS, QUEUE_GET_SIZE,
            TOPIC_PUT_NUMS, TOPIC_PUT_SIZE, GROUP_GET_NUMS, GROUP_GET_SIZE,
            GROUP_GET_LATENCY, SNDBCK_PUT_NUMS, BROKER_PUT_NUMS, BROKER_GET_NUMS,
            GROUP_GET_FROM_DISK_NUMS, GROUP_GET_FROM_DISK_SIZE,
            BROKER_GET_FROM_DISK_NUMS, BROKER_GET_FROM_DISK_SIZE,
            COMMERCIAL_SEND_TIMES, COMMERCIAL_RCV_TIMES, COMMERCIAL_SEND_SIZE,
            COMMERCIAL_RCV_SIZE, COMMERCIAL_RCV_EPOLLS, COMMERCIAL_SNDBCK_TIMES,
            COMMERCIAL_PERM_FAILURES,
        ] {
            // 表全武装（Java `:81-104` 16 主 + 7 commercial）。
            assert!(mgr.stats_table.lock().unwrap().contains_key(name), "表名 {} 应存在", name);
            // get_stats_item 缺键回 None（Java `:123-130` 吞错）。
            assert!(mgr.get_stats_item(name, "k").is_none());
            let _ = mgr.get_stats_data_in_minute(name, "k");
        }
        // 表缺名 → None（Java catch 分支）。
        assert!(mgr.get_stats_item("NO_SUCH_SET", "k").is_none());
        assert_eq!(mgr.get_stats_data_in_minute("NO_SUCH_SET", "k"), StatsSnapshot::default());
        assert_eq!(
            mgr.moment_stats_item_set_fall_size().get_stats_name(),
            GROUP_GET_FALL_SIZE
        );
        assert_eq!(
            mgr.moment_stats_item_set_fall_time().get_stats_name(),
            GROUP_GET_FALL_TIME
        );
    }

    /// inc 系列键格式（Java `:158-230`）逐字验证。
    #[test]
    fn inc_key_formats() {
        let mgr = BrokerStatsManager::new("MyCluster");
        mgr.inc_queue_put_nums("t", 1);
        mgr.inc_queue_put_nums_n("t", 2, 3, 9);
        mgr.inc_queue_put_size("t", 1, 256);
        mgr.inc_queue_get_nums("g", "t", 1, 5);
        mgr.inc_queue_get_size("g", "t", 1, 77);
        mgr.inc_topic_put_nums("t");
        mgr.inc_topic_put_nums_n("t", 2, 2);
        mgr.inc_topic_put_size("t", 128);
        mgr.inc_group_get_nums("g", "t", 4);
        mgr.inc_group_get_size("g", "t", 64);
        mgr.inc_group_get_latency("g", "t", 3, 12);
        mgr.inc_broker_put_nums();
        mgr.inc_broker_put_nums_n(2);
        mgr.inc_broker_get_nums(3);
        mgr.inc_send_back_nums("g", "t");

        // Java 定时器每 10s 采样一次（`StatsItemSet.java:44-49`）；无 executor
        // 约定下由测试驱动一轮采样：空表播种 (0,0) 基线 + 累计后快照，
        // sum = value − 0 = 累计增量（`StatsItem.java:60-63`）。
        for set in mgr.stats_table.lock().unwrap().values() {
            set.sampling_tick_seconds();
        }

        let it = mgr.get_stats_item(QUEUE_PUT_NUMS, "t@1").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 1);
        // _n 重载 queueId=2 → 独立键 "t@2"（Java `:180-183`）。
        let it = mgr.get_stats_item(QUEUE_PUT_NUMS, "t@2").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 3);
        let it = mgr.get_stats_item(QUEUE_PUT_SIZE, "t@1").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 256);
        let it = mgr.get_stats_item(QUEUE_GET_NUMS, "t@1@g").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 5);
        let it = mgr.get_stats_item(QUEUE_GET_SIZE, "t@1@g").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 77);
        let it = mgr.get_stats_item(TOPIC_PUT_NUMS, "t").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 3); // 1 + 2
        let it = mgr.get_stats_item(GROUP_GET_NUMS, "t@g").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 4);
        let it = mgr.get_stats_item(GROUP_GET_SIZE, "t@g").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 64);
        let it = mgr.get_stats_item(GROUP_GET_LATENCY, "3@t@g").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 12);
        let it = mgr.get_stats_item(BROKER_PUT_NUMS, "MyCluster").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 3); // 1 + 2
        let it = mgr.get_stats_item(BROKER_GET_NUMS, "MyCluster").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 3);
        let it = mgr.get_stats_item(SNDBCK_PUT_NUMS, "t@g").unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 1);
        // tpsGroupGetNums（Java `:232-235`）—— 播种 now-10s 与快照 now 跨度
        // 10s（同毫秒内两次取时可能差 1ms），tps = 4*1000/10000 ≈ 0.4。
        assert!((mgr.tps_group_get_nums("g", "t") - 0.4).abs() < 0.001);
    }

    /// onTopicDeleted/onGroupDeleted 删键面（Java `:132-156`）。
    #[test]
    fn topic_group_deleted() {
        let mgr = BrokerStatsManager::new("c");
        mgr.inc_topic_put_nums("t");
        mgr.inc_queue_put_nums("t", 0);
        mgr.inc_group_get_nums("g", "t", 1);
        mgr.inc_queue_get_nums("g", "t", 0, 1);
        mgr.inc_send_back_nums("g", "t");
        mgr.inc_group_get_latency("g", "t", 0, 1);
        mgr.record_disk_fall_behind_time("g", "t", 0, 100);
        mgr.record_disk_fall_behind_size("g", "t", 0, 50);

        mgr.on_topic_deleted("t");
        assert!(mgr.get_stats_item(TOPIC_PUT_NUMS, "t").is_none());
        assert!(mgr.get_stats_item(QUEUE_PUT_NUMS, "t@0").is_none());
        assert!(mgr.get_stats_item(GROUP_GET_NUMS, "t@g").is_none());
        assert!(mgr.get_stats_item(QUEUE_GET_NUMS, "t@0@g").is_none());
        assert!(mgr.get_stats_item(SNDBCK_PUT_NUMS, "t@g").is_none());
        assert!(mgr.get_stats_item(GROUP_GET_LATENCY, "0@t@g").is_none());
        // fall_time moment 键 0@t@g 被 infix "t@" 删（0@t@g 含 "@t@"）。
        let item = mgr
            .moment_stats_item_set_fall_time()
            .get_and_create_stats_item("0@t@g");
        assert_eq!(item.value(), 0);

        // 重建后按组删。
        mgr.inc_group_get_nums("g2", "t2", 1);
        mgr.inc_queue_get_nums("g2", "t2", 0, 1);
        mgr.inc_group_get_latency("g2", "t2", 0, 1);
        mgr.on_group_deleted("g2");
        assert!(mgr.get_stats_item(GROUP_GET_NUMS, "t2@g2").is_none());
        assert!(mgr.get_stats_item(QUEUE_GET_NUMS, "t2@0@g2").is_none());
        assert!(mgr.get_stats_item(GROUP_GET_LATENCY, "0@t2@g2").is_none());
    }

    /// commercial 键与 incCommercialValue（Java `:249-265`）。
    #[test]
    fn commercial_key_and_inc() {
        assert_eq!(
            build_commercial_stats_key("Owner", "t", "g", "SUCCESS"),
            "Owner@t@g@SUCCESS"
        );
        assert_eq!(build_stats_key("a", "b"), "a@b");
        let mgr = BrokerStatsManager::new("c");
        mgr.inc_commercial_value(COMMERCIAL_SEND_TIMES, "Owner", "g", "t", "SUCCESS", 3);
        // 采样一轮（同 inc_key_formats 注记：播种 (0,0) 基线 + 快照）。
        for set in mgr.stats_table.lock().unwrap().values() {
            set.sampling_tick_seconds();
        }
        let it = mgr
            .get_stats_item(COMMERCIAL_SEND_TIMES, "Owner@t@g@SUCCESS")
            .unwrap();
        assert_eq!(it.get_stats_data_in_minute().sum, 3);
        // StatsType.as_str 映射（Java `:267-276` 调用面）。
        assert_eq!(StatsType::SendSuccess.as_str(), COMMERCIAL_SEND_TIMES);
        assert_eq!(StatsType::RcvEpolls.as_str(), COMMERCIAL_RCV_EPOLLS);
        assert_eq!(StatsType::PermFailure.as_str(), COMMERCIAL_PERM_FAILURES);
    }

    /// record() 位移语义（`BrokerStats.java:41-52`）与 TodayNow 直读
    ///（`BrokerStats.java:86-92`）。
    #[test]
    fn broker_stats_record_shift() {
        let svc = Arc::new(StoreStatsService::new());
        let bs = BrokerStats::new(Arc::clone(&svc));
        svc.add_get_transfered(10);
        svc.put_message_times_total(); // 无写面：put 计数走 record_put_message
        bs.set_msg_put_total_today_morning(5);
        bs.set_msg_get_total_today_morning(7);
        let lines = bs.record();
        assert_eq!(bs.msg_put_total_yesterday_morning(), 5);
        assert_eq!(bs.msg_get_total_yesterday_morning(), 7);
        assert_eq!(bs.msg_put_total_today_morning(), bs.msg_put_total_today_now());
        assert_eq!(bs.msg_get_total_today_morning(), bs.msg_get_total_today_now());
        assert!(lines[0].starts_with("yesterday put message total: "));
        assert!(lines[1].starts_with("yesterday get message total: "));
        // 二次 record：昨日位继承今日位。
        let put_now = bs.msg_put_total_today_morning();
        let get_now = bs.msg_get_total_today_morning();
        bs.record();
        assert_eq!(bs.msg_put_total_yesterday_morning(), put_now);
        assert_eq!(bs.msg_get_total_yesterday_morning(), get_now);
    }
}
