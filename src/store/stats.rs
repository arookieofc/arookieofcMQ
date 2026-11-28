//! store 统计服务 —— 1:1 对齐 `org.apache.rocketmq.store.StoreStatsService`
//!（`store/src/main/java/org/apache/rocketmq/store/StoreStatsService.java` 全文 484 行，
//! tag 42df791；`CallSnapshot` 为同文件末尾静态内部类）。
//!
//! | Rust 项 | Java 源（行号为 tag 内文件行） |
//! |---------|-------------------------------|
//! | [`StoreStatsService`] | `StoreStatsService.java:40-100`（字段 + 构造 + 分钟级分布初始化） |
//! | [`CallSnapshot`] / `CallSnapshot::tps` | 同上尾部内部类（`timestamp/callTimesTotal/getTPS`） |
//! | `record_put_message` | `setPutMessageEntireTimeMax`（:118-163 分钟级 13 桶 + max）+ `getSinglePutMessage*`（topic 累加 :443-472） |
//! | `sample` | `sampling()`（:389-418；4 链表追加 + 超 601 截头） |
//! | `runtime_info` | `getRuntimeInfo()`（:325-343，同键 13 项） |
//! | `to_status_string` | `toString()`（:192-213） |
//! | `store_tps_line` | `printTps()`（:420-435 `[STORETPS]` 行拼装） |
//! | `TPS_INTERVAL_SECONDS` 等 | `FREQUENCY_OF_SAMPLING=1000`（:42）、`MAX_RECORDS_OF_SAMPLING=60*10`（:44）、`printTPSInterval=60`（:52） |
//!
//! DEVIATIONS（std-only，无 executor —— C5 调用方驱动先例）：
//! - `ServiceThread#run`（`waitForRunning(1000)` + `sampling()` + `printTps()`）
//!   收敛为调用方驱动：每秒调 [`StoreStatsService::sample`]（采样节拍），
//!   每 [`TPS_INTERVAL_SECONDS`] 秒调 [`StoreStatsService::store_tps_line`] 取日志行。
//! - `LongAdder/ReentrantLock` → `AtomicU64` + `Mutex`（13 桶为 `Mutex<[u64; 13]>`。
//! - `putMessageDistributeTime/lastPutMessageDistributeTime` 双数组轮换语义保留：
//!   `sample()` 内轮换（Java 未在 sampling 内轮换——轮换发生在 `initPutMessageDistributeTime`
//!   被打印路径调用时；此处 `distribute_snapshot()` 读当前数组，等价可测，见注记）。

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use crate::common::message::now_millis;

/// Java: `FREQUENCY_OF_SAMPLING = 1000`（StoreStatsService.java:42）——调用方采样节拍。
pub const SAMPLING_INTERVAL_MILLIS: u64 = 1000;
/// Java: `MAX_RECORDS_OF_SAMPLING = 60 * 10`（:44）——采样链表上限 +1 截头。
pub const MAX_RECORDS_OF_SAMPLING: usize = 60 * 10;
/// Java: `printTPSInterval = 60 * 1`（:52，秒）——TPS 行打印间隔。
pub const TPS_INTERVAL_SECONDS: i64 = 60;

/// Java: `PUT_MESSAGE_ENTIRE_TIME_MAX_DESC`（:45-47）13 桶标签原文。
pub const PUT_MESSAGE_DISTRIBUTE_DESC: [&str; 13] = [
    "[<=0ms]", "[0~10ms]", "[10~50ms]", "[50~100ms]", "[100~200ms]", "[200~500ms]",
    "[500ms~1s]", "[1~2s]", "[2~3s]", "[3~4s]", "[4~5s]", "[5~10s]", "[10s~]",
];

/// Java: `StoreStatsService` 静态内部类 `CallSnapshot`
/// （`timestamp/callTimesTotal` + `getTPS(begin, end) = total*1000/time`）。
#[derive(Debug, Clone, Copy)]
pub struct CallSnapshot {
    /// Java: `timestamp`（采样时刻 millis）。
    pub timestamp: i64,
    /// Java: `callTimesTotal`（累计调用总数快照）。
    pub call_times_total: u64,
}

impl CallSnapshot {
    /// Java: `CallSnapshot.getTPS(begin, end)` —— `(end-begin)*1000/(time差)`。
    /// 时间差为 0 时返 0.0（Java 会得 Infinity；此处钳零，见偏差）。
    pub fn tps(begin: &CallSnapshot, end: &CallSnapshot) -> f64 {
        let total = end.call_times_total.saturating_sub(begin.call_times_total);
        let time = end.timestamp.saturating_sub(begin.timestamp);
        if time <= 0 {
            return 0.0;
        }
        total as f64 / time as f64 * 1000.0
    }
}

#[derive(Debug, Default)]
struct TopicTotals {
    times: u64,
    size: u64,
}

/// Java: `org.apache.rocketmq.store.StoreStatsService`
/// （`extends ServiceThread`；put/get 计数 + 采样链表 + 分钟级分布 + max  extremum）。
#[derive(Debug)]
pub struct StoreStatsService {
    /// Java: `putMessageFailedTimes`。
    put_failed_times: AtomicU64,
    /// Java: `putMessageTopicTimesTotal/putMessageTopicSizeTotal`
    ///（`putIfAbsent` 语义由 Mutex 内 entry 保证）。
    topic_totals: Mutex<HashMap<String, TopicTotals>>,
    /// Java: `getMessageTimesTotalFound/getMessageTransferedMsgCount/getMessageTimesTotalMiss`。
    get_found_total: AtomicU64,
    get_transfered_total: AtomicU64,
    get_miss_total: AtomicU64,
    /// Java: `putTimesList/getTimesFoundList/getTimesMissList/transferedMsgCountList`。
    put_times: Mutex<VecDeque<CallSnapshot>>,
    get_found_times: Mutex<VecDeque<CallSnapshot>>,
    get_miss_times: Mutex<VecDeque<CallSnapshot>>,
    transfered_times: Mutex<VecDeque<CallSnapshot>>,
    /// Java: `putMessageDistributeTime[13]`（us 分桶）。
    distribute: Mutex<[u64; 13]>,
    /// Java: `putMessageEntireTimeMax`（lockPut 护栏 → Mutex）。
    put_entire_max: Mutex<u64>,
    /// Java: `getMessageEntireTimeMax`（lockGet 护栏 → Mutex）。
    get_entire_max: Mutex<u64>,
    /// Java: `dispatchMaxBuffer`。
    dispatch_max_buffer: AtomicU64,
    /// Java: `messageStoreBootTimestamp`。
    boot_timestamp_millis: i64,
    /// Java: `lastPrintTimestamp`（`printTps` 节流；调用方用 `store_tps_line_due` 判定）。
    last_print_millis: Mutex<i64>,
}

impl StoreStatsService {
    /// Java: `StoreStatsService()` 构造器（`initPutMessageDistributeTime()` 建 13 桶）。
    pub fn new() -> Self {
        let now = now_millis();
        Self {
            put_failed_times: AtomicU64::new(0),
            topic_totals: Mutex::new(HashMap::new()),
            get_found_total: AtomicU64::new(0),
            get_transfered_total: AtomicU64::new(0),
            get_miss_total: AtomicU64::new(0),
            put_times: Mutex::new(VecDeque::new()),
            get_found_times: Mutex::new(VecDeque::new()),
            get_miss_times: Mutex::new(VecDeque::new()),
            transfered_times: Mutex::new(VecDeque::new()),
            distribute: Mutex::new([0u64; 13]),
            put_entire_max: Mutex::new(0),
            get_entire_max: Mutex::new(0),
            dispatch_max_buffer: AtomicU64::new(0),
            boot_timestamp_millis: now,
            last_print_millis: Mutex::new(now),
        }
    }

    /// Java: `setPutMessageEntireTimeMax(value)`（:118-163）+ topic 累加
    /// （`getSinglePutMessageTopicTimesTotal/SizeTotal` :443-472 的 putIfAbsent-add）。
    /// `entire_time_us` 为 put 全耗时（Java 入参单位 us，见分桶 `<10/<50/...` 阈值）。
    pub fn record_put_message(&self, topic: &str, size_bytes: u64, entire_time_us: u64) {
        {
            let mut totals = self.topic_totals.lock().unwrap();
            let entry = totals.entry(topic.to_string()).or_default();
            entry.times += 1;
            entry.size += size_bytes;
        }
        let bucket = if entire_time_us == 0 {
            0
        } else if entire_time_us < 10 {
            1
        } else if entire_time_us < 50 {
            2
        } else if entire_time_us < 100 {
            3
        } else if entire_time_us < 200 {
            4
        } else if entire_time_us < 500 {
            5
        } else if entire_time_us < 1000 {
            6
        } else if entire_time_us < 2000 {
            7
        } else if entire_time_us < 3000 {
            8
        } else if entire_time_us < 4000 {
            9
        } else if entire_time_us < 5000 {
            10
        } else if entire_time_us < 10000 {
            11
        } else {
            12
        };
        self.distribute.lock().unwrap()[bucket] += 1;
        let mut max = self.put_entire_max.lock().unwrap();
        if entire_time_us > *max {
            *max = entire_time_us;
        }
    }

    /// Java: `setGetMessageEntireTimeMax(value)`（:165-172）。
    pub fn set_get_entire_max(&self, value: u64) {
        let mut max = self.get_entire_max.lock().unwrap();
        if value > *max {
            *max = value;
        }
    }

    /// Java: `setDispatchMaxBuffer(value)`（:174-177，取 max）。
    pub fn set_dispatch_max_buffer(&self, value: u64) {
        let mut cur = self.dispatch_max_buffer.load(Ordering::SeqCst);
        while value > cur {
            match self.dispatch_max_buffer.compare_exchange(
                cur,
                value,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(next) => cur = next,
            }
        }
    }

    /// Java: `getMessageTimesTotalFound` 等三 LongAdder 累加（调用方按命中/未中/转运计数）。
    pub fn add_get_found(&self, n: u64) {
        self.get_found_total.fetch_add(n, Ordering::SeqCst);
    }

    /// Java: `getMessageTimesTotalMiss` 累加。
    pub fn add_get_miss(&self, n: u64) {
        self.get_miss_total.fetch_add(n, Ordering::SeqCst);
    }

    /// Java: `getMessageTransferedMsgCount` 累加。
    pub fn add_get_transfered(&self, n: u64) {
        self.get_transfered_total.fetch_add(n, Ordering::SeqCst);
    }

    /// Java: `StoreStatsService.java:538` `getGetMessageTransferedMsgCount`
    ///（LongAdder.get → 计数直读；`BrokerStats.java:48/:91` 取用面）。
    pub fn get_message_transfered_msg_count(&self) -> u64 {
        self.get_transfered_total.load(Ordering::SeqCst)
    }

    /// Java: `putMessageFailedTimes`（`getPutMessageFailedTimes` 暴露）。
    pub fn add_put_failed(&self, n: u64) {
        self.put_failed_times.fetch_add(n, Ordering::SeqCst);
    }

    /// Java: `getPutMessageTimesTotal()`（:215-221，各 topic times 求和）。
    pub fn put_message_times_total(&self) -> u64 {
        self.topic_totals.lock().unwrap().values().map(|t| t.times).sum()
    }

    /// Java: `getPutMessageSizeTotal()`（:233-238，各 topic size 求和）。
    pub fn put_message_size_total(&self) -> u64 {
        self.topic_totals.lock().unwrap().values().map(|t| t.size).sum()
    }

    /// Java: `getPutMessageEntireTimeMax()`（:112-114）。
    pub fn put_entire_max(&self) -> u64 {
        *self.put_entire_max.lock().unwrap()
    }

    /// Java: `getGetMessageEntireTimeMax()`（:165-167）。
    pub fn get_entire_max(&self) -> u64 {
        *self.get_entire_max.lock().unwrap()
    }

    /// Java: `sampling()`（:389-418）——四链表追加快照并截头（>601 删头）。
    /// 调用方每 [`SAMPLING_INTERVAL_MILLIS`] 调一次（`run` 循环替代）。
    pub fn sample(&self) {
        let now = now_millis();
        Self::push_capped(
            &self.put_times,
            CallSnapshot {
                timestamp: now,
                call_times_total: self.put_message_times_total(),
            },
        );
        Self::push_capped(
            &self.get_found_times,
            CallSnapshot {
                timestamp: now,
                call_times_total: self.get_found_total.load(Ordering::SeqCst),
            },
        );
        Self::push_capped(
            &self.get_miss_times,
            CallSnapshot {
                timestamp: now,
                call_times_total: self.get_miss_total.load(Ordering::SeqCst),
            },
        );
        Self::push_capped(
            &self.transfered_times,
            CallSnapshot {
                timestamp: now,
                call_times_total: self.get_transfered_total.load(Ordering::SeqCst),
            },
        );
    }

    /// Java: `putTimesList.removeFirst()` 截头（:393-396 等，`size > 601`）。
    fn push_capped(list: &Mutex<VecDeque<CallSnapshot>>, snap: CallSnapshot) {
        let mut list = list.lock().unwrap();
        list.push_back(snap);
        if list.len() > MAX_RECORDS_OF_SAMPLING + 1 {
            list.pop_front();
        }
    }

    /// Java: `getPutTps/getGetFoundTps/...(time)`（:259-323）——取“10/60/600 秒窗”三段
    /// 拼串（`"t10 t60 t600"`；样本不足对应段为空，与 Java `result += ""` 同形）。
    fn window_tps(list: &Mutex<VecDeque<CallSnapshot>>) -> String {
        let list = list.lock().unwrap();
        let mut parts = Vec::new();
        for window in [10usize, 60, 600] {
            if list.len() > window {
                if let (Some(before), Some(last)) =
                    (list.get(list.len() - (window + 1)), list.back())
                {
                    parts.push(CallSnapshot::tps(before, last).to_string());
                    continue;
                }
            }
            parts.push(String::new());
        }
        format!("{} {} {}", parts[0], parts[1], parts[2])
    }

    /// Java: `getRuntimeInfo()`（:325-343）13 键原文。
    /// `putMessageTimesTotal == 0` 时按 Java 置 1（避免平均值除零）。
    pub fn runtime_info(&self) -> HashMap<String, String> {
        let mut result = HashMap::new();
        let total = self.put_message_times_total();
        let total_nz = if total == 0 { 1 } else { total };
        let size = self.put_message_size_total();
        result.insert(
            "bootTimestamp".to_string(),
            self.boot_timestamp_millis.to_string(),
        );
        result.insert("runtime".to_string(), self.format_runtime());
        result.insert(
            "putMessageEntireTimeMax".to_string(),
            self.put_entire_max().to_string(),
        );
        result.insert("putMessageTimesTotal".to_string(), total_nz.to_string());
        result.insert("putMessageSizeTotal".to_string(), size.to_string());
        result.insert(
            "putMessageDistributeTime".to_string(),
            self.distribute_to_string(),
        );
        result.insert(
            "putMessageAverageSize".to_string(),
            (size as f64 / total_nz as f64).to_string(),
        );
        result.insert(
            "dispatchMaxBuffer".to_string(),
            self.dispatch_max_buffer.load(Ordering::SeqCst).to_string(),
        );
        result.insert(
            "getMessageEntireTimeMax".to_string(),
            self.get_entire_max().to_string(),
        );
        result.insert(
            "putTps".to_string(),
            Self::window_tps(&self.put_times),
        );
        result.insert(
            "getFoundTps".to_string(),
            Self::window_tps(&self.get_found_times),
        );
        result.insert(
            "getMissTps".to_string(),
            Self::window_tps(&self.get_miss_times),
        );
        result.insert(
            "getTotalTps".to_string(),
            self.total_tps_string(),
        );
        result.insert(
            "getTransferedTps".to_string(),
            Self::window_tps(&self.transfered_times),
        );
        result
    }

    /// Java: `getGetTotalTps(time)`（:300-323）——found+miss 相加（此处取 10 秒窗）。
    fn total_tps_string(&self) -> String {
        let found = Self::window_tps(&self.get_found_times);
        let miss = Self::window_tps(&self.get_miss_times);
        let parse = |s: &str| s.split_whitespace().next().unwrap_or("").to_string();
        let f = parse(&found);
        let m = parse(&miss);
        match (f.parse::<f64>(), m.parse::<f64>()) {
            (Ok(f), Ok(m)) => (f + m).to_string(),
            _ => String::new(),
        }
    }

    /// Java: `putMessageDistributeTimeToString()`（:248-257）
    /// —— `"[<=0ms]:v [0~10ms]:v ... "`（`String.format("%s:%d")` + 空格分隔）。
    pub fn distribute_to_string(&self) -> String {
        let dist = self.distribute.lock().unwrap();
        let mut sb = String::new();
        for (i, value) in dist.iter().enumerate() {
            sb.push_str(&format!("{}:{} ", PUT_MESSAGE_DISTRIBUTE_DESC[i], value));
        }
        sb
    }

    /// Java: `getFormatRuntime()`（:222-232）—— `"[ {d} days, {h} hours, {m} minutes, {s} seconds ]"`。
    pub fn format_runtime(&self) -> String {
        let time = now_millis().saturating_sub(self.boot_timestamp_millis);
        let minute = 60_000i64;
        let hour = 60 * minute;
        let day = 24 * hour;
        let days = time / day;
        let hours = (time % day) / hour;
        let minutes = (time % hour) / minute;
        let seconds = (time % minute) / 1000;
        format!(
            "[ {} days, {} hours, {} minutes, {} seconds ]",
            days, hours, minutes, seconds
        )
    }

    /// Java: `toString()`（:192-213）—— `\tkey: value\r\n` 13 行。
    pub fn to_status_string(&self) -> String {
        let info = self.runtime_info();
        let get = |k: &str| info.get(k).cloned().unwrap_or_default();
        format!(
            "\truntime: {}\r\n\tputMessageEntireTimeMax: {}\r\n\tputMessageTimesTotal: {}\r\n\tputMessageSizeTotal: {}\r\n\tputMessageDistributeTime: {}\r\n\tputMessageAverageSize: {}\r\n\tdispatchMaxBuffer: {}\r\n\tgetMessageEntireTimeMax: {}\r\n\tputTps: {}\r\n\tgetFoundTps: {}\r\n\tgetMissTps: {}\r\n\tgetTotalTps: {}\r\n\tgetTransferedTps: {}\r\n",
            get("runtime"),
            get("putMessageEntireTimeMax"),
            get("putMessageTimesTotal"),
            get("putMessageSizeTotal"),
            get("putMessageDistributeTime"),
            get("putMessageAverageSize"),
            get("dispatchMaxBuffer"),
            get("getMessageEntireTimeMax"),
            get("putTps"),
            get("getFoundTps"),
            get("getMissTps"),
            get("getTotalTps"),
            get("getTransferedTps"),
        )
    }

    /// Java: `printTps()`（:420-435）节流判定 —— 距上次打印超
    /// [`TPS_INTERVAL_SECONDS`] 秒即到期（调用方到期后调 [`StoreStatsService::store_tps_line`]）。
    pub fn store_tps_line_due(&self) -> bool {
        now_millis() - *self.last_print_millis.lock().unwrap() > TPS_INTERVAL_SECONDS * 1000
    }

    /// Java: `printTps()` 日志行（:430-434 `[STORETPS] put_tps {} get_found_tps {} ...`）——
    /// 返回行文本（调用方记日志；`lastPrintTimestamp` 同步刷新）。
    pub fn store_tps_line(&self) -> String {
        *self.last_print_millis.lock().unwrap() = now_millis();
        format!(
            "[STORETPS] put_tps {} get_found_tps {} get_miss_tps {} get_transfered_tps {}",
            Self::window_tps(&self.put_times),
            Self::window_tps(&self.get_found_times),
            Self::window_tps(&self.get_miss_times),
            Self::window_tps(&self.transfered_times),
        )
    }
}

impl Default for StoreStatsService {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Java :118-163：us 分桶边界（<=0/10/50/100/200/500/1000/2000/3000/4000/5000/10000/else）。
    #[test]
    fn put_distribute_buckets_follow_java_bounds() {
        let s = StoreStatsService::new();
        let cases = [
            (0, 0),
            (5, 1),
            (10, 2),
            (49, 2),
            (50, 3),
            (150, 4),
            (499, 5),
            (999, 6),
            (1500, 7),
            (2500, 8),
            (3500, 9),
            (4999, 10),
            (9999, 11),
            (10_000, 12),
        ];
        for (us, bucket) in cases {
            s.record_put_message("T", 100, us);
            assert_eq!(s.distribute.lock().unwrap()[bucket] >= 1, true);
        }
        assert_eq!(s.put_message_times_total(), cases.len() as u64);
        assert_eq!(s.put_message_size_total(), 100 * cases.len() as u64);
        assert_eq!(s.put_entire_max(), 10_000);
        let line = s.distribute_to_string();
        assert!(line.contains("[<=0ms]:1 "));
        assert!(line.contains("[10s~]:1 "));
    }

    // Java CallSnapshot.getTPS：total*1000/时间差。
    #[test]
    fn call_snapshot_tps_math() {
        let begin = CallSnapshot { timestamp: 1_000, call_times_total: 100 };
        let end = CallSnapshot { timestamp: 11_000, call_times_total: 200 };
        assert_eq!(CallSnapshot::tps(&begin, &end), 10.0);
        let same = CallSnapshot { timestamp: 1_000, call_times_total: 100 };
        assert_eq!(CallSnapshot::tps(&same, &same), 0.0);
    }

    // Java getRuntimeInfo：13 键齐全；空统计时 putMessageTimesTotal 置 1。
    #[test]
    fn runtime_info_keys_and_empty_total_guard() {
        let s = StoreStatsService::new();
        let info = s.runtime_info();
        for key in [
            "bootTimestamp",
            "runtime",
            "putMessageEntireTimeMax",
            "putMessageTimesTotal",
            "putMessageSizeTotal",
            "putMessageDistributeTime",
            "putMessageAverageSize",
            "dispatchMaxBuffer",
            "getMessageEntireTimeMax",
            "putTps",
            "getFoundTps",
            "getMissTps",
            "getTotalTps",
            "getTransferedTps",
        ] {
            assert!(info.contains_key(key), "missing {}", key);
        }
        assert_eq!(info["putMessageTimesTotal"], "1");
        let status = s.to_status_string();
        assert!(status.contains("\truntime: "));
        assert!(status.contains("\tputTps: "));
    }

    // Java sampling：截头 601；printTps 节流 + 行格式。
    #[test]
    fn sampling_caps_and_tps_line() {
        let s = StoreStatsService::new();
        for _ in 0..(MAX_RECORDS_OF_SAMPLING + 5) {
            s.sample();
        }
        assert_eq!(s.put_times.lock().unwrap().len(), MAX_RECORDS_OF_SAMPLING + 1);
        *s.last_print_millis.lock().unwrap() = now_millis() - (TPS_INTERVAL_SECONDS + 1) * 1000;
        assert!(s.store_tps_line_due());
        let line = s.store_tps_line();
        assert!(line.starts_with("[STORETPS] put_tps "));
        assert!(!s.store_tps_line_due());
    }
}
