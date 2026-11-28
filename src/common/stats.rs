#![forbid(unsafe_code)]

//! common 统计包 —— 对齐 `org.apache.rocketmq.common.stats`
//! （`rocketmq-all-4.9.2`，共 6 类：`StatsSnapshot`/`StatsItem`/`RTStatsItem`/
//! `StatsItemSet`/`MomentStatsItem`/`MomentStatsItemSet`）。
//!
//! Java 要点（逐行证据）：
//! - `StatsSnapshot.java`：4 字段 `sum/tps/times/avgpt`（get/set 省去）。
//! - `StatsItem.java:30-38`：`value/times` LongAdder + 三条
//!   `LinkedList<CallSnapshot>`（Minute/Hour/Day）；`computeStatsData`（:53-79）
//!   synchronized 取 first/last 差分：`sum = last.value - first.value`、
//!   `tps = sum*1000.0/(last.ts - first.ts)`、`avgpt = sum/timesDiff`（仅
//!   `timesDiff > 0`）；`getStatsDataInMinute/Hour/Day`（:81-91）。
//! - `StatsItem.java:93-154 init()`：6 个 `scheduleAtFixedRate` 定时器
//!   （10s 采样 / 10min 采样 / 1h 采样 / 分钟·小时·日打印）。**标签版本
//!   死代码**：`getAndCreateItem` 里 `statsItem.init()` 被注释
//!   （`StatsItemSet.java:224`、`MomentStatsItemSet.java:106`），全仓 grep
//!   无任何 `StatsItem.init()`/`MomentStatsItem.init()` 调用点，运行期
//!   从不武装——本移植不建 item 级 tick，见 `StatsItem` 结构体注记。
//! - `StatsItem.java:156-193` 采样：空表播种 `now-10s` / `now-10min` /
//!   `now-1h` 快照（times/value 从 0 计），随后推 `now` 快照
//!   `(now, times.sum(), value.sum())`，超限 `removeFirst`
//!   （Minute/Hour 上限 7、Day 上限 25）。
//! - `StatsItem.java:195-209` 打印：`String.format("[%s] [%s] Stats In One
//!   Minute, ", statsName, statsKey) + statPrintDetail(ss)`；Hour/Day 同形。
//! - `StatsItem.java:211-216 statPrintDetail`：`"SUM: %d TPS: %.2f AVGPT: %.2f"`。
//! - `RTStatsItem.java:27-41`：继承 `StatsItem`，仅覆写 `statPrintDetail` →
//!   `"TIMES: %d AVGRT: %.2f"`（:38-40，times/avgpt 代 sum/tps）。
//! - `StatsItemSet.java:30-31`：`ConcurrentHashMap(128)`；构造器武装 6 个
//!   set 级定时器（:37-42/:44-105）——采样/打印遍历整表（:107-153）；
//!   `addValue/addRTValue`（:155-165）→ `getAndCreate*StatsItem` 后对
//!   value/times 各 `add`；`delValue`（:167-172）存在才 remove；
//!   `delValueByPrefixKey`（:174-182）`startsWith(statsKey+sep)`、
//!   `delValueByInfixKey`（:184-192）`contains(sep+key+sep)`、
//!   `delValueBySuffixKey`（:194-202）`endsWith(sep+key)`；
//!   `getAndCreateItem`（:212-229）`putIfAbsent` prev 胜出；缺项回码为
//!   空 `StatsSnapshot`（:231-253）；`getStatsItem`（:255-257）。
//! - `MomentStatsItem.java:28` `value` AtomicLong(0)；`init()`（:43-55）
//!   **同样死代码**；`printAtMinutes`（:57-62）`"[%s] [%s] Stats Every 5
//!   Minutes, Value: %d"`；`getStatsKey/getStatsName`（:68-74）。
//! - `MomentStatsItemSet.java:30-31`：`ConcurrentHashMap(128)`；构造器武装
//!   单个 5 分钟打印定时器（:36-41/:51-62）——`printAtMinutes` 遍历整表
//!   （:64-70）；`setValue`（:72-75）set 语义；infix/suffix 删键同形
//!   （:77-95）；`getAndCreateStatsItem`（:97-111）putIfAbsent prev 胜出，
//!   `// statsItem.init();` 注释（:106）；`getStatsItemTable`（:43-45，
//!   `BrokerController.java:637` 遍历用）。
//!
//! 偏差（std-only，无线格式影响）：
//! - 无 executor 调度（Wave C5 约定，调用方驱动）：set 级 6 个定时器收敛
//!   为 `StatsItemSet::sampling_tick_*` / `StatsItemSet::print_tick_*` 与
//!   `MomentStatsItemSet::print_tick_minutes` 调用方驱动方法；打印不直接
//!   落 logger，返回 `Vec<String>` / `String` 行（对齐
//!   `StoreStatsService::store_tps_line` 的返回字符串先例）。item 级
//!   `init()` 死代码不建模（见上）。
//! - `LongAdder` → `AtomicU64`（计数只加不减）；`synchronized(csList)` →
//!   `Mutex<VecDeque<CallSnapshot>>`；`LinkedList` → `VecDeque`。
//! - `CallSnapshot`（`StatsItem.java:235-259`，包私有）以 `pub(crate)`
//!   暴露，供 store 侧测试构造采样序列。store 侧已有 `StoreStatsService`
//!   的 2 字段同名类型（`store/stats.rs`），两者不合并（Java 同名异类）。

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::common::message::now_millis;

/// Java: `org.apache.rocketmq.common.stats.StatsSnapshot`（4 字段全建模）。
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct StatsSnapshot {
    /// Java: `sum`。
    pub sum: i64,
    /// Java: `tps`。
    pub tps: f64,
    /// Java: `times`。
    pub times: i64,
    /// Java: `avgpt`。
    pub avgpt: f64,
}

/// Java: `StatsItem.java:235-259` 包私有 `CallSnapshot`（timestamp/times/value）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct CallSnapshot {
    /// Java: `timestamp`。
    timestamp: i64,
    /// Java: `times`。
    times: i64,
    /// Java: `value`。
    value: i64,
}

impl CallSnapshot {
    fn new(timestamp: i64, times: i64, value: i64) -> Self {
        Self {
            timestamp,
            times,
            value,
        }
    }
}

/// Java: `org.apache.rocketmq.common.stats.StatsItem`。
///
/// item 级 `init()`（Java `:93-154`）在标签版本为死代码（`StatsItemSet.java:224`
/// 与 `MomentStatsItemSet.java:106` 均注释掉 `statsItem.init()`，全仓无调用点），
/// 本移植不建 item 级 tick；`scheduledExecutorService/log` 字段无运行期读者，
/// 省去。`statPrintDetail` 的 RT 覆写（`RTStatsItem.java:38-40`）以 `is_rt`
/// 分支建模（Rust 无继承）；`RTStatsItem` 不单建类型。
pub struct StatsItem {
    /// Java: `:30` `value` LongAdder → AtomicU64。
    value: AtomicU64,
    /// Java: `:32` `times` LongAdder → AtomicU64。
    times: AtomicU64,
    /// Java: `:34` `csListMinute`（synchronized → Mutex）。
    cs_list_minute: Mutex<VecDeque<CallSnapshot>>,
    /// Java: `:36` `csListHour`。
    cs_list_hour: Mutex<VecDeque<CallSnapshot>>,
    /// Java: `:38` `csListDay`。
    cs_list_day: Mutex<VecDeque<CallSnapshot>>,
    /// Java: `:40` `statsName`。
    stats_name: String,
    /// Java: `:41` `statsKey`。
    stats_key: String,
    /// `RTStatsItem.java:27` 子类标记（Rust 无继承，打印分支用）。
    is_rt: bool,
}

impl StatsItem {
    /// Java: `:45-51` 构造器。`is_rt` 为 `RTStatsItem` 子类标记
    /// （`RTStatsItem.java:27-31` 仅覆写打印格式）。
    fn new(stats_name: &str, stats_key: &str, is_rt: bool) -> Self {
        Self {
            value: AtomicU64::new(0),
            times: AtomicU64::new(0),
            cs_list_minute: Mutex::new(VecDeque::new()),
            cs_list_hour: Mutex::new(VecDeque::new()),
            cs_list_day: Mutex::new(VecDeque::new()),
            stats_name: stats_name.to_string(),
            stats_key: stats_key.to_string(),
            is_rt,
        }
    }

    /// Java: `:53-79` `computeStatsData(csList)`（synchronized 差分）。
    /// Java long 差分可回绕（i64 wrapping，round3 教训）。
    fn compute_stats_data(cs_list: &Mutex<VecDeque<CallSnapshot>>) -> StatsSnapshot {
        let list = cs_list.lock().unwrap();
        let mut tps = 0.0f64;
        let mut avgpt = 0.0f64;
        let mut sum = 0i64;
        let mut times_diff = 0i64;
        if let (Some(first), Some(last)) = (list.front(), list.back()) {
            // Java `:63` `sum = last.getValue() - first.getValue()`。
            sum = last.value.wrapping_sub(first.value);
            // Java `:64` `tps = (sum * 1000.0d) / (last.getTimestamp() - first.getTimestamp())`。
            let span = last.timestamp - first.timestamp;
            tps = if span != 0 {
                (sum as f64 * 1000.0) / span as f64
            } else {
                // 空表播种保证 span>0；span==0 仅在单点序列且无播种时出现，
                // Java 会得 Infinity，此处收敛 0（打印域不可达）。
                0.0
            };
            // Java `:66` `timesDiff = last.getTimes() - first.getTimes()`。
            times_diff = last.times.wrapping_sub(first.times);
            // Java `:67-69`。
            if times_diff > 0 {
                avgpt = sum as f64 / times_diff as f64;
            }
        }
        StatsSnapshot {
            sum,
            tps,
            times: times_diff,
            avgpt,
        }
    }

    /// Java: `:81-83` `getStatsDataInMinute`。
    pub fn get_stats_data_in_minute(&self) -> StatsSnapshot {
        Self::compute_stats_data(&self.cs_list_minute)
    }

    /// Java: `:85-87` `getStatsDataInHour`。
    pub fn get_stats_data_in_hour(&self) -> StatsSnapshot {
        Self::compute_stats_data(&self.cs_list_hour)
    }

    /// Java: `:89-91` `getStatsDataInDay`。
    pub fn get_stats_data_in_day(&self) -> StatsSnapshot {
        Self::compute_stats_data(&self.cs_list_day)
    }

    /// Java: `:156-167` `samplingInSeconds`（空表播种 now-10s，超限 removeFirst）。
    pub fn sampling_in_seconds(&self) {
        let mut list = self.cs_list_minute.lock().unwrap();
        if list.is_empty() {
            list.push_back(CallSnapshot::new(now_millis() - 10 * 1000, 0, 0));
        }
        list.push_back(CallSnapshot::new(
            now_millis(),
            self.times.load(Ordering::SeqCst) as i64,
            self.value.load(Ordering::SeqCst) as i64,
        ));
        if list.len() > 7 {
            list.pop_front();
        }
    }

    /// Java: `:169-180` `samplingInMinutes`（空表播种 now-10min，上限 7）。
    pub fn sampling_in_minutes(&self) {
        let mut list = self.cs_list_hour.lock().unwrap();
        if list.is_empty() {
            list.push_back(CallSnapshot::new(now_millis() - 10 * 60 * 1000, 0, 0));
        }
        list.push_back(CallSnapshot::new(
            now_millis(),
            self.times.load(Ordering::SeqCst) as i64,
            self.value.load(Ordering::SeqCst) as i64,
        ));
        if list.len() > 7 {
            list.pop_front();
        }
    }

    /// Java: `:182-193` `samplingInHour`（空表播种 now-1h，上限 25）。
    pub fn sampling_in_hour(&self) {
        let mut list = self.cs_list_day.lock().unwrap();
        if list.is_empty() {
            list.push_back(CallSnapshot::new(now_millis() - 1 * 60 * 60 * 1000, 0, 0));
        }
        list.push_back(CallSnapshot::new(
            now_millis(),
            self.times.load(Ordering::SeqCst) as i64,
            self.value.load(Ordering::SeqCst) as i64,
        ));
        if list.len() > 25 {
            list.pop_front();
        }
    }

    /// Java: `:195-198` `printAtMinutes` → 返回行（偏差：不落 logger）。
    pub fn print_at_minutes(&self) -> String {
        let ss = Self::compute_stats_data(&self.cs_list_minute);
        format!(
            "[{}] [{}] Stats In One Minute, {}",
            self.stats_name,
            self.stats_key,
            self.stat_print_detail(&ss)
        )
    }

    /// Java: `:200-204` `printAtHour` → 返回行。
    pub fn print_at_hour(&self) -> String {
        let ss = Self::compute_stats_data(&self.cs_list_hour);
        format!(
            "[{}] [{}] Stats In One Hour, {}",
            self.stats_name,
            self.stats_key,
            self.stat_print_detail(&ss)
        )
    }

    /// Java: `:206-209` `printAtDay` → 返回行。
    pub fn print_at_day(&self) -> String {
        let ss = Self::compute_stats_data(&self.cs_list_day);
        format!(
            "[{}] [{}] Stats In One Day, {}",
            self.stats_name,
            self.stats_key,
            self.stat_print_detail(&ss)
        )
    }

    /// Java: `:211-216` `statPrintDetail`（RT 覆写见 `RTStatsItem.java:38-40`）。
    fn stat_print_detail(&self, ss: &StatsSnapshot) -> String {
        if self.is_rt {
            format!("TIMES: {} AVGRT: {:.2}", ss.times, ss.avgpt)
        } else {
            format!("SUM: {} TPS: {:.2} AVGPT: {:.2}", ss.sum, ss.tps, ss.avgpt)
        }
    }

    /// Java: `:218-220` `getValue` → LongAdder.add 的调用面收敛为
    /// `add_value/add_times`（Rust AtomicU64 不外借）。
    pub fn add_value(&self, inc: i64) {
        self.value.fetch_add(inc as u64, Ordering::SeqCst);
    }

    /// Java: `:230-232` `getTimes` 调用面（`StatsItemSet.addValue :157-158`）。
    pub fn add_times(&self, inc: i64) {
        self.times.fetch_add(inc as u64, Ordering::SeqCst);
    }

    /// Java: `:222-224` `getStatsKey`。
    pub fn get_stats_key(&self) -> &str {
        &self.stats_key
    }

    /// Java: `:226-228` `getStatsName`。
    pub fn get_stats_name(&self) -> &str {
        &self.stats_name
    }
}

/// Java: `org.apache.rocketmq.common.stats.StatsItemSet`
///（`StatsItemSet.java:29-258`）。
///
/// set 级 6 个定时器（Java `:44-105`，构造器武装）收敛为调用方驱动
/// `sampling_tick_*` / `print_tick_*`（无 executor 约定）；Java 私有
/// sampling*/print* 的逐 item 遍历逐字对齐。
pub struct StatsItemSet {
    /// Java: `:30-31` `statsItemTable` ConcurrentHashMap → Mutex<HashMap>。
    stats_item_table: Mutex<HashMap<String, Arc<StatsItem>>>,
    /// Java: `:33` `statsName`。
    stats_name: String,
}

impl StatsItemSet {
    /// Java: `:37-42` 构造器（`init()` 武装的定时器见类型注记，调用方驱动）。
    pub fn new(stats_name: &str) -> Self {
        Self {
            stats_item_table: Mutex::new(HashMap::new()),
            stats_name: stats_name.to_string(),
        }
    }

    /// Java: `:107-113` `samplingInSeconds`（遍历整表）。
    pub fn sampling_tick_seconds(&self) {
        for item in self.stats_item_table.lock().unwrap().values() {
            item.sampling_in_seconds();
        }
    }

    /// Java: `:115-121` `samplingInMinutes`（遍历整表）。
    pub fn sampling_tick_minutes(&self) {
        for item in self.stats_item_table.lock().unwrap().values() {
            item.sampling_in_minutes();
        }
    }

    /// Java: `:123-129` `samplingInHour`（遍历整表）。
    pub fn sampling_tick_hour(&self) {
        for item in self.stats_item_table.lock().unwrap().values() {
            item.sampling_in_hour();
        }
    }

    /// Java: `:131-137` `printAtMinutes`（遍历整表）→ 行集（偏差：返回）。
    pub fn print_tick_minutes(&self) -> Vec<String> {
        self.stats_item_table
            .lock()
            .unwrap()
            .values()
            .map(|item| item.print_at_minutes())
            .collect()
    }

    /// Java: `:139-145` `printAtHour`（遍历整表）→ 行集。
    pub fn print_tick_hour(&self) -> Vec<String> {
        self.stats_item_table
            .lock()
            .unwrap()
            .values()
            .map(|item| item.print_at_hour())
            .collect()
    }

    /// Java: `:147-153` `printAtDay`（遍历整表）→ 行集。
    pub fn print_tick_day(&self) -> Vec<String> {
        self.stats_item_table
            .lock()
            .unwrap()
            .values()
            .map(|item| item.print_at_day())
            .collect()
    }

    /// Java: `:155-159` `addValue(statsKey, incValue, incTimes)`。
    pub fn add_value(&self, stats_key: &str, inc_value: i64, inc_times: i64) {
        let stats_item = self.get_and_create_stats_item(stats_key);
        stats_item.add_value(inc_value);
        stats_item.add_times(inc_times);
    }

    /// Java: `:161-165` `addRTValue(statsKey, incValue, incTimes)`。
    pub fn add_rt_value(&self, stats_key: &str, inc_value: i64, inc_times: i64) {
        let stats_item = self.get_and_create_rt_stats_item(stats_key);
        stats_item.add_value(inc_value);
        stats_item.add_times(inc_times);
    }

    /// Java: `:167-172` `delValue`（存在才 remove）。
    pub fn del_value(&self, stats_key: &str) {
        self.stats_item_table.lock().unwrap().remove(stats_key);
    }

    /// Java: `:174-182` `delValueByPrefixKey`（`startsWith(statsKey+sep)`）。
    pub fn del_value_by_prefix_key(&self, stats_key: &str, separator: &str) {
        let prefix = format!("{}{}", stats_key, separator);
        self.stats_item_table
            .lock()
            .unwrap()
            .retain(|k, _| !k.starts_with(&prefix));
    }

    /// Java: `:184-192` `delValueByInfixKey`（`contains(sep+key+sep)`）。
    pub fn del_value_by_infix_key(&self, stats_key: &str, separator: &str) {
        let infix = format!("{}{}{}", separator, stats_key, separator);
        self.stats_item_table
            .lock()
            .unwrap()
            .retain(|k, _| !k.contains(&infix));
    }

    /// Java: `:194-202` `delValueBySuffixKey`（`endsWith(sep+key)`）。
    pub fn del_value_by_suffix_key(&self, stats_key: &str, separator: &str) {
        let suffix = format!("{}{}", separator, stats_key);
        self.stats_item_table
            .lock()
            .unwrap()
            .retain(|k, _| !k.ends_with(&suffix));
    }

    /// Java: `:204-206` `getAndCreateStatsItem`。
    pub fn get_and_create_stats_item(&self, stats_key: &str) -> Arc<StatsItem> {
        self.get_and_create_item(stats_key, false)
    }

    /// Java: `:208-210` `getAndCreateRTStatsItem`。
    pub fn get_and_create_rt_stats_item(&self, stats_key: &str) -> Arc<StatsItem> {
        self.get_and_create_item(stats_key, true)
    }

    /// Java: `:212-229` `getAndCreateItem`（putIfAbsent prev 胜出；
    /// `:224` 注释掉的 `statsItem.init()` 死代码不建模）。
    fn get_and_create_item(&self, stats_key: &str, rt_item: bool) -> Arc<StatsItem> {
        let mut table = self.stats_item_table.lock().unwrap();
        if let Some(existing) = table.get(stats_key) {
            return Arc::clone(existing);
        }
        let stats_item = Arc::new(StatsItem::new(&self.stats_name, stats_key, rt_item));
        match table.insert(stats_key.to_string(), Arc::clone(&stats_item)) {
            None => stats_item,
            // Java `:222-225` prev 胜出。
            Some(prev) => prev,
        }
    }

    /// Java: `:231-237` `getStatsDataInMinute`（缺项回空 StatsSnapshot）。
    pub fn get_stats_data_in_minute(&self, stats_key: &str) -> StatsSnapshot {
        match self.stats_item_table.lock().unwrap().get(stats_key) {
            Some(item) => item.get_stats_data_in_minute(),
            None => StatsSnapshot::default(),
        }
    }

    /// Java: `:239-245` `getStatsDataInHour`（缺项回空）。
    pub fn get_stats_data_in_hour(&self, stats_key: &str) -> StatsSnapshot {
        match self.stats_item_table.lock().unwrap().get(stats_key) {
            Some(item) => item.get_stats_data_in_hour(),
            None => StatsSnapshot::default(),
        }
    }

    /// Java: `:247-253` `getStatsDataInDay`（缺项回空）。
    pub fn get_stats_data_in_day(&self, stats_key: &str) -> StatsSnapshot {
        match self.stats_item_table.lock().unwrap().get(stats_key) {
            Some(item) => item.get_stats_data_in_day(),
            None => StatsSnapshot::default(),
        }
    }

    /// Java: `:255-257` `getStatsItem`（缺项回 None 对齐 Java null）。
    pub fn get_stats_item(&self, stats_key: &str) -> Option<Arc<StatsItem>> {
        self.stats_item_table
            .lock()
            .unwrap()
            .get(stats_key)
            .map(Arc::clone)
    }
}

/// Java: `org.apache.rocketmq.common.stats.MomentStatsItem`
///（`MomentStatsItem.java:26-75`）。
///
/// item 级 `init()`（:43-55，打印后 `value.set(0)`）同样为标签死代码
///（`MomentStatsItemSet.java:106` 注释）不建模；`scheduledExecutorService/log`
/// 省去。
pub struct MomentStatsItem {
    /// Java: `:28` `value` AtomicLong(0)。
    value: AtomicU64,
    /// Java: `:30` `statsName`。
    stats_name: String,
    /// Java: `:31` `statsKey`。
    stats_key: String,
}

impl MomentStatsItem {
    /// Java: `:35-41` 构造器。
    fn new(stats_name: &str, stats_key: &str) -> Self {
        Self {
            value: AtomicU64::new(0),
            stats_name: stats_name.to_string(),
            stats_key: stats_key.to_string(),
        }
    }

    /// Java: `:57-62` `printAtMinutes` → 返回行（偏差：不落 logger）。
    pub fn print_at_minutes(&self) -> String {
        format!(
            "[{}] [{}] Stats Every 5 Minutes, Value: {}",
            self.stats_name,
            self.stats_key,
            self.value.load(Ordering::SeqCst)
        )
    }

    /// Java: `:64-66` `getValue` 调用面：`set`（`MomentStatsItemSet.setValue
    /// :74`、`BrokerStatsManager.recordDiskFallBehind* :240/:246`）。
    /// Java AtomicLong.set 接受任意 long；fallBehind 计量值非负，
    /// 负值在此域不可达（调用点断言），收敛为 u64。
    pub fn set_value(&self, value: u64) {
        self.value.store(value, Ordering::SeqCst);
    }

    /// Java: `:64-66` `getValue().get()` 读取面（`printAtMinutes :61`）。
    pub fn value(&self) -> u64 {
        self.value.load(Ordering::SeqCst)
    }

    /// Java: `:68-70` `getStatsKey`。
    pub fn get_stats_key(&self) -> &str {
        &self.stats_key
    }

    /// Java: `:72-74` `getStatsName`。
    pub fn get_stats_name(&self) -> &str {
        &self.stats_name
    }
}

/// Java: `org.apache.rocketmq.common.stats.MomentStatsItemSet`
///（`MomentStatsItemSet.java:29-112`）。
///
/// set 级单定时器（Java `:51-62`，5 分钟打印遍历整表）收敛为调用方驱动
/// `print_tick_minutes`。
pub struct MomentStatsItemSet {
    /// Java: `:30-31` `statsItemTable` ConcurrentHashMap → Mutex<HashMap>。
    stats_item_table: Mutex<HashMap<String, Arc<MomentStatsItem>>>,
    /// Java: `:32` `statsName`。
    stats_name: String,
}

impl MomentStatsItemSet {
    /// Java: `:36-41` 构造器。
    pub fn new(stats_name: &str) -> Self {
        Self {
            stats_item_table: Mutex::new(HashMap::new()),
            stats_name: stats_name.to_string(),
        }
    }

    /// Java: `:43-45` `getStatsItemTable`（`BrokerController.java:637` 遍历用）
    /// → 键集快照（Rust 不外借内表锁）。
    pub fn stats_item_table_snapshot(&self) -> HashMap<String, Arc<MomentStatsItem>> {
        self.stats_item_table.lock().unwrap().clone()
    }

    /// Java: `:47-49` `getStatsName`。
    pub fn get_stats_name(&self) -> &str {
        &self.stats_name
    }

    /// Java: `:64-70` `printAtMinutes`（遍历整表）→ 行集（偏差：返回）。
    pub fn print_tick_minutes(&self) -> Vec<String> {
        self.stats_item_table
            .lock()
            .unwrap()
            .values()
            .map(|item| item.print_at_minutes())
            .collect()
    }

    /// Java: `:72-75` `setValue(statsKey, value)`。
    pub fn set_value(&self, stats_key: &str, value: u64) {
        let stats_item = self.get_and_create_stats_item(stats_key);
        stats_item.set_value(value);
    }

    /// Java: `:77-85` `delValueByInfixKey`（`contains(sep+key+sep)`）。
    pub fn del_value_by_infix_key(&self, stats_key: &str, separator: &str) {
        let infix = format!("{}{}{}", separator, stats_key, separator);
        self.stats_item_table
            .lock()
            .unwrap()
            .retain(|k, _| !k.contains(&infix));
    }

    /// Java: `:87-95` `delValueBySuffixKey`（`endsWith(sep+key)`）。
    pub fn del_value_by_suffix_key(&self, stats_key: &str, separator: &str) {
        let suffix = format!("{}{}", separator, stats_key);
        self.stats_item_table
            .lock()
            .unwrap()
            .retain(|k, _| !k.ends_with(&suffix));
    }

    /// Java: `:97-111` `getAndCreateStatsItem`（putIfAbsent prev 胜出；
    /// `:106` 注释掉的 `statsItem.init()` 死代码不建模）。
    pub fn get_and_create_stats_item(&self, stats_key: &str) -> Arc<MomentStatsItem> {
        let mut table = self.stats_item_table.lock().unwrap();
        if let Some(existing) = table.get(stats_key) {
            return Arc::clone(existing);
        }
        let stats_item = Arc::new(MomentStatsItem::new(&self.stats_name, stats_key));
        match table.insert(stats_key.to_string(), Arc::clone(&stats_item)) {
            None => stats_item,
            // Java `:104-107` prev 胜出。
            Some(prev) => prev,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `computeStatsData` 差分语义（`StatsItem.java:53-79`）：first/last
    /// 差分、tps、`timesDiff > 0` 守卫。
    #[test]
    fn compute_stats_data_diff_semantics() {
        let item = StatsItem::new("T", "k", false);
        // 空表：全 0（Java `:60 isEmpty` 分支）。
        let ss = item.get_stats_data_in_minute();
        assert_eq!(ss, StatsSnapshot::default());
        // 播种 now-10s(0,0) 后加值：sum = value.sum - 0。
        item.sampling_in_seconds();
        item.add_value(100);
        item.add_times(4);
        item.sampling_in_seconds();
        let ss = item.get_stats_data_in_minute();
        assert_eq!(ss.sum, 100);
        assert_eq!(ss.times, 4);
        assert!((ss.avgpt - 25.0).abs() < 1e-9);
        assert!(ss.tps > 0.0);
    }

    /// 采样上限（`StatsItem.java:163/:176/:189`：7/7/25 removeFirst）。
    #[test]
    fn sampling_caps() {
        let item = StatsItem::new("T", "k", false);
        for _ in 0..10 {
            item.sampling_in_seconds();
        }
        assert_eq!(item.cs_list_minute.lock().unwrap().len(), 7);
        for _ in 0..30 {
            item.sampling_in_hour();
        }
        assert_eq!(item.cs_list_day.lock().unwrap().len(), 25);
    }

    /// `addValue/addRTValue/delValue` 三族删键语义
    ///（`StatsItemSet.java:155-202`）与缺项回码（:231-253）。
    #[test]
    fn set_add_delete_semantics() {
        let set = StatsItemSet::new("TOPIC_PUT_NUMS");
        set.add_value("a", 3, 1);
        set.add_rt_value("rt", 5, 2);
        let item = set.get_stats_item("a").unwrap();
        assert_eq!(item.get_stats_key(), "a");
        // 缺项回空 StatsSnapshot。
        assert_eq!(set.get_stats_data_in_minute("missing"), StatsSnapshot::default());
        // prefix/infix/suffix 逐字语义。
        set.add_value("t@q0", 1, 1);
        set.add_value("t@q1", 1, 1);
        set.add_value("x@t@y", 1, 1);
        set.add_value("y@t", 1, 1);
        set.del_value_by_prefix_key("t", "@"); // t@q0, t@q1
        set.del_value_by_infix_key("t", "@"); // x@t@y
        set.del_value_by_suffix_key("t", "@"); // y@t
        assert!(set.get_stats_item("t@q0").is_none());
        assert!(set.get_stats_item("t@q1").is_none());
        assert!(set.get_stats_item("x@t@y").is_none());
        assert!(set.get_stats_item("y@t").is_none());
        assert!(set.get_stats_item("a").is_some());
        set.del_value("a");
        assert!(set.get_stats_item("a").is_none());
        // delValue 不存在键为 no-op（Java `:168-171` 判 null）。
        set.del_value("nope");
    }

    /// putIfAbsent prev 胜出（`StatsItemSet.java:220-225`）与 RT 打印覆写
    ///（`RTStatsItem.java:38-40`）。
    #[test]
    fn get_and_create_prev_wins_and_rt_print() {
        let set = StatsItemSet::new("GROUP_GET_LATENCY");
        let first = set.get_and_create_stats_item("k");
        let second = set.get_and_create_stats_item("k");
        assert!(Arc::ptr_eq(&first, &second));
        let rt = set.get_and_create_rt_stats_item("r");
        rt.add_value(9);
        rt.add_times(3);
        rt.sampling_in_seconds();
        rt.sampling_in_seconds();
        let line = rt.print_at_minutes();
        assert!(line.contains("TIMES: 3 AVGRT: "), "RT 覆写: {}", line);
        let ss = rt.get_stats_data_in_minute();
        assert_eq!(ss.times, 3);
    }

    /// Moment 系列（`MomentStatsItemSet.java:72-111`）：setValue、
    /// infix/suffix 删键、print 行格式（`MomentStatsItem.java:57-62`）。
    #[test]
    fn moment_set_semantics() {
        let set = MomentStatsItemSet::new("GROUP_GET_FALL_TIME");
        set.set_value("0@t@g", 42);
        let item = set.get_and_create_stats_item("0@t@g");
        assert_eq!(item.value(), 42);
        assert_eq!(item.get_stats_key(), "0@t@g");
        assert_eq!(
            item.print_at_minutes(),
            "[GROUP_GET_FALL_TIME] [0@t@g] Stats Every 5 Minutes, Value: 42"
        );
        // 前胜出（Java `:102-107`）。
        let again = set.get_and_create_stats_item("0@t@g");
        assert!(Arc::ptr_eq(&item, &again));
        set.set_value("1@t@g", 7);
        set.del_value_by_infix_key("t", "@");
        // 删除后表内不再含键（Java `:77-95` remove）——经快照断言，
        // 不经 get_and_create（会重建空项，污染表长断言）。
        let snap = set.stats_item_table_snapshot();
        assert!(!snap.contains_key("0@t@g"));
        assert!(!snap.contains_key("1@t@g"));
        set.set_value("t@g", 5);
        set.del_value_by_suffix_key("t", "@"); // endsWith("@t")：不删 "t@g"
        assert_eq!(
            set.stats_item_table_snapshot().get("t@g").unwrap().value(),
            5
        );
        set.set_value("g@t", 6);
        set.del_value_by_suffix_key("t", "@");
        assert!(!set.stats_item_table_snapshot().contains_key("g@t"));
        // 快照访问器（`MomentStatsItemSet.java:43-45`）：仅剩 "t@g"。
        assert_eq!(set.stats_item_table_snapshot().len(), 1);
        // print_tick 遍历（Java `:64-70`）。
        let lines = set.print_tick_minutes();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("Stats Every 5 Minutes, Value: 5"));
    }
}
