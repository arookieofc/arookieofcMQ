//! ScheduleMessageService —— 1:1 对齐
//! `org.apache.rocketmq.store.schedule.ScheduleMessageService`（4.9.2）
//!
//! 延迟消息两级结构：
//! 1. **写入侧**（CommitLog#putMessage，见 commit_log.rs 的 delay 改写）：
//!    delayTimeLevel>0 的消息改写 topic=RMQ_SYS_SCHEDULE_TOPIC、
//!    queueId=level-1，原 topic/queueId 备份进 REAL_TOPIC/REAL_QID 属性；
//! 2. **投递侧**（本模块）：18 级延迟表（默认
//!    `1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h`），
//!    按 level 扫 SCHEDULE topic 的 ConsumeQueue —— ConsumeQueue 条目的
//!    tagsCode 位置写的正是投递时间戳（见 commit_log.rs 的 dispatch 改写），
//!    到期消息经 `messageTimeup` 还原真实 topic/queueId 后写回 store。
//!
//! Java 版用 Timer 周期扫（DeliverDelayedMessageTimerTask：初 1s、
//! 常态 100ms 重排、异常 10s 退避）；std-only 版提供同步
//! `deliver_once` / `deliver_all_levels_once` 供上层按同样节奏驱动，
//! 另有 `start_delivery_thread` 后台线程对等 Java Timer
//!（首跑 1000ms + 按回执 delay 重排 + 切片睡眠可停）。

use std::collections::HashMap;
use std::path::PathBuf;

use crate::common::message::{
    message_const, MessageExt, MessageExtBrokerInner,
};
use crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC;

/// Java: ScheduleMessageService.FIRST_DELAY_TIME —— timer 首次调度延迟
pub const FIRST_DELAY_TIME_MILLIS: u64 = 1000;
/// Java: DELAY_FOR_A_WHILE —— 扫描一轮后重排的间隔（100ms）
pub const DELAY_FOR_A_WHILE_MILLIS: u64 = 100;
/// Java: DELAY_FOR_A_PERIOD —— 异常退避间隔（10s）
pub const DELAY_FOR_A_PERIOD_MILLIS: u64 = 10_000;
/// Java: `MessageStoreConfig#getFlushDelayOffsetInterval` 默认 `1000 * 10` ——
/// offsetTable 落盘节流间隔（ScheduleMessageService.start 定时 persist 用）。
/// 偏差：MessageStoreConfig 归属它文件不可动，此处以关联常量固化，数值与 Java 一致。
pub const FLUSH_DELAY_OFFSET_INTERVAL_MILLIS: u64 = 10_000;

/// Java: MessageStoreConfig.messageDelayLevel 默认值
pub const DEFAULT_MESSAGE_DELAY_LEVEL: &str = "1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h";

/// Java: `ScheduleMessageService#delayLevel2QueueId`
pub fn delay_level_to_queue_id(delay_level: i32) -> i32 {
    delay_level - 1
}

/// Java: `ScheduleMessageService#queueId2DelayLevel`
pub fn queue_id_to_delay_level(queue_id: i32) -> i32 {
    queue_id + 1
}

/// `DelayOffsetSerializeWrapper` JSON（`{"offsetTable":{"1":100}}`）的
/// std-only 解析（无 serde/fastjson）：成功返回 level→offset 表，
/// 结构/数字非法返回 None（调用方按 Java 走 loadBak 路径）。
/// 顶层仅识别 `"offsetTable"` 对象，其余键忽略（对齐 fromJson 的未知字段容忍）。
fn parse_delay_offset_json(json: &str) -> Option<HashMap<i32, i64>> {
    let s = json.trim();
    let body = s.strip_prefix('{')?.strip_suffix('}')?.trim();
    // 找 "offsetTable" 键，其值为花括号配平的对象（后随未知键不影响解析）
    let key = "\"offsetTable\"";
    let key_pos = body.find(key)?;
    let after_key = body[key_pos + key.len()..].trim_start();
    let after_colon = after_key.strip_prefix(':')?.trim_start();
    let obj_start = after_colon.find('{')?;
    let mut depth = 0;
    let mut end = None;
    for (i, c) in after_colon[obj_start..].char_indices() {
        if c == '{' {
            depth += 1;
        } else if c == '}' {
            depth -= 1;
            if depth == 0 {
                end = Some(obj_start + i);
                break;
            }
        }
    }
    let obj = after_colon[obj_start + 1..end?].trim();
    let mut table = HashMap::new();
    if obj.is_empty() {
        return Some(table);
    }
    for pair in obj.split(',') {
        let (k, v) = pair.split_once(':')?;
        let level: i32 = k.trim().trim_matches('"').parse().ok()?;
        let offset: i64 = v.trim().parse().ok()?;
        table.insert(level, offset);
    }
    Some(table)
}

/// `deliver_once` 的返回 —— 对应 Java `executeOnTimeup` 三个出口处的
/// `timer.schedule(...)` 重排参数：
///
/// | 出口 | next_offset | next_delay_millis |
/// |---|---|---|
/// | 未到期（countdown>0） | 停在未到期条目 | countdown（到点即投） |
/// | putMessage != PUT_OK | nextOffset | DELAY_FOR_A_PERIOD(10s) 退避 |
/// | 扫尽（for 结束） | offset + 单元数 | DELAY_FOR_A_WHILE(100ms) |
///
/// 驱动线程（Java: Timer）依 next_delay_millis 决定下轮 sleep。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliverOnceOutcome {
    /// Java: updateOffset(delayLevel, nextOffset) 写入的扫描 offset
    pub next_offset: i64,
    /// Java: timer.schedule(task, delay) 的 delay 参数
    pub next_delay_millis: u64,
}

/// 投递后台线程的睡眠切片粒度（100ms）—— `sleep_sliced`
/// 每次最多睡一片就检查 `stopped`，保证 shutdown 及时生效
///（Java: Timer.cancel 取消待调度任务的对等语义）。
pub const DELIVERY_SLEEP_SLICE_MILLIS: u64 = 100;

/// 切片睡眠：总计 `total_millis`，每片至多
/// `DELIVERY_SLEEP_SLICE_MILLIS`，片间检查 `stopped`
///（`start_delivery_thread` 轮间/首跑延迟用）。
fn sleep_sliced(stopped: &std::sync::atomic::AtomicBool, total_millis: u64) {
    let mut remaining = total_millis;
    while remaining > 0 && !stopped.load(std::sync::atomic::Ordering::SeqCst) {
        let slice = remaining.min(DELIVERY_SLEEP_SLICE_MILLIS);
        std::thread::sleep(std::time::Duration::from_millis(slice));
        remaining -= slice;
    }
}

/// 投递线程用当前毫秒戳（std-only；Java: System.currentTimeMillis）。
fn schedule_now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Java: `ScheduleMessageService#start` 启动的投递 Timer 集合的
/// std-only 对等句柄（见 `start_delivery_thread`）。
pub struct ScheduleDeliveryHandle {
    stopped: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handle: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl ScheduleDeliveryHandle {
    /// Java: `ScheduleMessageService#shutdown`（`timer.cancel()`）
    /// 对等 —— 置停并 join 线程（幂等：重复调用直接返回）。
    pub fn shutdown(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Ok(mut guard) = self.handle.lock() {
            if let Some(handle) = guard.take() {
                let _ = handle.join();
            }
        }
    }

    /// 线程是否仍在运行（未 shutdown）
    pub fn is_running(&self) -> bool {
        !self.stopped.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Java: ScheduleMessageService —— 延迟级别表 + 投递进度
pub struct ScheduleMessageService {
    /// Java: delayLevelTable: level → delayMillis
    delay_level_table: HashMap<i32, i64>,
    /// Java: offsetTable: level → consume queue 扫描 offset
    offset_table: HashMap<i32, i64>,
    /// Java: maxDelayLevel（parseDelayLevel 时记录）
    max_delay_level: i32,
    /// Java: `started`（`AtomicBoolean`，`start()` 首行 `compareAndSet(false, true)`、
    /// `shutdown()` 首行 `compareAndSet(true, false)`；`isStarted()` 读数侧）。
    /// std-only 下投递线程由 `start_delivery_thread` 另行驱动，此处仅 giữ
    /// Java 的启停门控语义（`DeliverDelayedMessageTimerTask#run` 首行
    /// `isStarted()` 检查的对等门）。
    started: std::sync::atomic::AtomicBool,
    /// Java: `defaultMessageStore.getMessageStoreConfig().getMessageDelayLevel()` ——
    /// load 阶段重解析用的级别串（Java 每次 parse 都从配置重读）；
    /// `new()` 传入后保存，`load()` 复用同一串。
    level_string: String,
    /// Java: `StorePathConfigHelper#getDelayOffsetStorePath(root)` 的 root 部分 ——
    /// `<root>/config/delayOffset.json`（StorePathConfigHelper.java:47-49）。
    /// 由持有方（CommitLog::new / DefaultMessageStore::new）经
    /// `set_store_root_dir` 装配；空即未装配（单测直构），persist/load 跳过落盘。
    store_path_root_dir: PathBuf,
    /// 上次 persist 的毫秒戳（Java: 定时 persist 的节流；此处 `maybe_persist` 用）
    last_persist_millis: i64,
}

impl ScheduleMessageService {
    /// Java: 构造 + parseDelayLevel（load 阶段）。
    /// levelString 非法（解析异常）→ false。
    pub fn new(message_delay_level: &str) -> Self {
        let mut svc = Self {
            delay_level_table: HashMap::new(),
            offset_table: HashMap::new(),
            max_delay_level: 0,
            started: std::sync::atomic::AtomicBool::new(false),
            level_string: message_delay_level.to_string(),
            store_path_root_dir: PathBuf::new(),
            last_persist_millis: 0,
        };
        svc.parse_delay_level(message_delay_level);
        svc
    }

    /// Java: 服务持有 store 引用取 root（`getStorePathRootDir`）——
    /// 此处由持有方显式装配（CommitLog::new / DefaultMessageStore::new）。
    pub fn set_store_root_dir(&mut self, root: PathBuf) {
        self.store_path_root_dir = root;
    }

    /// Java: `ScheduleMessageService#isStarted` 读数侧。
    pub fn is_started(&self) -> bool {
        self.started
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Java: `ScheduleMessageService#start` 首行的
    /// `started.compareAndSet(false, true)` —— 首次置起返回 true，
    /// 重复调用返回 false（幂等）。
    /// （Java `start()` 后续的 load/timer 装配由持有方
    /// `load()`/`start_delivery_thread` 承担，此处仅启停门控。
    /// 返回值是 std-only 显式化（Java 为 void）；调用方不依赖时可忽略。）
    pub fn start(&self) -> bool {
        self.started
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
    }

    /// Java: `ScheduleMessageService#shutdown` 首行的
    /// `started.compareAndSet(true, false)` + `timer.cancel()` —— 置落
    ///（幂等；投递线程停机经 `ScheduleDeliveryHandle::shutdown`，与 Java
    /// Timer.cancel 对等）。
    pub fn shutdown(&self) {
        self.started
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// 投递进度快照（`offsetTable` 的 `(level, offset)`，按键升序）。
    /// Java `buildRunningStats` 直接迭代 `offsetTable`；store 侧统计入口
    /// （`DefaultMessageStore::build_schedule_running_stats`）经此读数，
    /// 无进度级别不出条目（与 Java 一致）。
    pub(crate) fn progress_snapshot(&self) -> Vec<(i32, i64)> {
        let mut entries: Vec<(i32, i64)> =
            self.offset_table.iter().map(|(k, v)| (*k, *v)).collect();
        entries.sort_unstable_by_key(|(level, _)| *level);
        entries
    }

    pub fn max_delay_level(&self) -> i32 {
        self.max_delay_level
    }

    /// 测试/诊断用：level → 延迟毫秒数
    pub fn delay_level_millis(&self, level: i32) -> Option<i64> {
        self.delay_level_table.get(&level).copied()
    }

    /// Java: `ScheduleMessageService#parseDelayLevel`（232-262 行）——
    /// 逐 token 整串解析，任一非法即整体失败（`catch → return false`），
    /// 但失败前已写入的条目与 `maxDelayLevel` 保留（Java 原文顺序的自然结果）。
    ///
    /// 与 Java 原文逐行对齐的失败点顺序：
    /// 1. `value.substring(len-1)` —— 空 token（连续空格/空串）此处即抛，
    ///    `maxDelayLevel` **不**推进，直接 false；
    /// 2. `timeUnitTable.get(ch)` —— 未知单位得 null，本版此处先按 Java 把
    ///    `maxDelayLevel` 推进（`if (level > maxDelayLevel)` 在乘法之前），
    ///    随后在 `tu * num` 的取值处失败（Java 为 NPE）→ false；
    /// 3. `Long.parseLong(...)` —— 数字非法 → false（同样已推进 max）。
    /// 级别序号 `level = i + 1` 按 `split(' ')` 的原下标（含空 token 占位），
    /// 与 Java `levelArray[i]` 的 `i + 1` 一致。
    fn parse_delay_level(&mut self, level_string: &str) -> bool {
        // Java: timeUnitTable
        let time_unit_table: HashMap<&str, i64> = [
            ("s", 1000i64),
            ("m", 1000i64 * 60),
            ("h", 1000i64 * 60 * 60),
            ("d", 1000i64 * 60 * 60 * 24),
        ]
        .into_iter()
        .collect();

        for (i, value) in level_string.split(' ').enumerate() {
            // Java 246 行：substring(len-1) —— 空串此处抛 → false（不推进 max）
            let ch = match value.chars().last() {
                Some(c) => c,
                None => return false,
            };
            let tu = time_unit_table.get(ch.to_string().as_str()).copied();
            // Java 249-252 行：maxDelayLevel 先推进（乘法/NPE 在其后）
            let level = (i + 1) as i32;
            if level > self.max_delay_level {
                self.max_delay_level = level;
            }
            // Java 253-254 行：parseLong 失败 → false；tu=null → NPE → false
            let num: i64 = match value.get(..value.len() - 1).and_then(|s| s.parse().ok()) {
                Some(n) => n,
                None => return false,
            };
            let tu = match tu {
                Some(t) => t,
                None => return false,
            };
            self.delay_level_table.insert(level, tu * num);
        }
        !self.delay_level_table.is_empty()
    }

    /// Java: `ScheduleMessageService#computeDeliverTimestamp`（104-111 行）。
    ///
    /// 级别不存在（越界）→ `storeTimestamp + 1000`（立即投递，非 storeTimestamp 本身）。
    pub fn compute_deliver_timestamp(&self, delay_level: i32, store_timestamp: i64) -> i64 {
        match self.delay_level_table.get(&delay_level) {
            Some(&delay) => store_timestamp + delay,
            None => store_timestamp + 1000,
        }
    }

    /// Java: `StorePathConfigHelper#getDelayOffsetStorePath(root)` ——
    /// `<root>/config/delayOffset.json`（StorePathConfigHelper.java:47-49 行）。
    pub fn delay_offset_path(&self) -> PathBuf {
        self.store_path_root_dir
            .join("config")
            .join("delayOffset.json")
    }

    /// Java: `ScheduleMessageService#encode(prettyFormat)`（226-230 行）——
    /// `DelayOffsetSerializeWrapper{offsetTable}` 的 JSON（`{"offsetTable":{"1":100}}`，
    /// 整型键按 JSON 对象键写成字符串；prettyFormat 只影响空白，本版恒紧凑，
    /// 线格式与 `toJson(false)` 一致）。级别按升序写出（确定性）。
    pub fn encode(&self) -> String {
        let mut levels: Vec<(&i32, &i64)> = self.offset_table.iter().collect();
        levels.sort_by_key(|(k, _)| **k);
        let body = levels
            .iter()
            .map(|(k, v)| format!("\"{}\":{}", k, v))
            .collect::<Vec<_>>()
            .join(",");
        format!("{{\"offsetTable\":{{{}}}}}", body)
    }

    /// 测试辅助：直写延迟位点表（Java 侧 offsetTable 由投递线程推进；
    /// 45 getAllDelayOffset 测试构造非空表用）。
    #[cfg(test)]
    pub fn offset_table_insert_for_test(&mut self, level: i32, offset: i64) {
        self.offset_table.insert(level, offset);
    }

    /// 测试辅助：读延迟位点（decode round-trip 断言用）。
    #[cfg(test)]
    pub fn delay_offset_for_test(&self, level: i32) -> Option<i64> {
        self.offset_table.get(&level).copied()
    }

    /// Java: `ScheduleMessageService#decode`（215-220 行）——
    /// `DelayOffsetSerializeWrapper.fromJson` 后 `offsetTable.putAll`（合并，非替换）。
    /// 空白串 → 无操作 true（Java: fromJson 得 null → 保留原表）；
    /// 结构/数字非法 → false（Java: 抛异常 → ConfigManager.load 走 loadBak）。
    pub fn decode(&mut self, json_string: &str) -> bool {
        if json_string.trim().is_empty() {
            return true;
        }
        match parse_delay_offset_json(json_string) {
            Some(table) => {
                self.offset_table.extend(table);
                true
            }
            None => false,
        }
    }

    /// Java: `ConfigManager#persist`（ConfigManager.java:70-80 行）——
    /// `encode(true)` 写主文件（只写主文件，不写 .bak）。
    /// root 未装配（单测直构）→ 跳过，返回 false（Java 无此分支，std-only 护栏）。
    pub fn persist(&self) -> bool {
        if self.store_path_root_dir.as_os_str().is_empty() {
            return false;
        }
        let path = self.delay_offset_path();
        if let Some(dir) = path.parent() {
            if std::fs::create_dir_all(dir).is_err() {
                return false;
            }
        }
        std::fs::write(&path, self.encode()).is_ok()
    }

    /// Java: `ScheduleMessageService#load`（166-171 行）——
    /// `super.load()`（ConfigManager.load/loadBak：缺文件 → 空表 true；
    /// 损坏 → .bak 回退，.bak 缺失 → 空表 true，.bak 也坏 → false）
    /// `&& parseDelayLevel()`（级别串非法 → false）。
    ///
    /// 偏差：Java `load()` 尾段还含 `correctDelayOffset()`，但该步需
    /// `findConsumeQueue` 的 CQ 边界——本移植服务不持有 store，
    /// 由 `DefaultMessageStore::load` 在 CQ 就绪后补调 `correct_delay_offset`
    /// （见该处 A6a 注释）；`CommitLog::load` 调用的本函数只做文件+解析。
    pub fn load(&mut self) -> bool {
        if !self.load_delay_offset_file() {
            return false;
        }
        let level_string = self.level_string.clone();
        self.parse_delay_level(&level_string)
    }

    /// Java: `ConfigManager#load/loadBak` 的文件部分（ConfigManager.java:38-65 行）。
    fn load_delay_offset_file(&mut self) -> bool {
        if self.store_path_root_dir.as_os_str().is_empty() {
            return true; // 未装配 root：空表 true（首启语义）
        }
        let path = self.delay_offset_path();
        match std::fs::read_to_string(&path) {
            Ok(s) if !s.is_empty() => {
                if self.decode(&s) {
                    return true;
                }
                // 主文件损坏 → loadBak
            }
            _ => {} // 缺文件/空文件 → loadBak（空文件 Java 同样走 loadBak）
        }
        // Java loadBak：.bak 存在且非空才 decode；缺失 → 空表 true，损坏 → false
        match std::fs::read_to_string(path.with_extension("json.bak")) {
            Ok(s) if !s.is_empty() => self.decode(&s),
            _ => true,
        }
    }

    /// Java: `ScheduleMessageService#correctDelayOffset`（177-207 行）——
    /// 每个 level 的落盘 offset 按其 SCHEDULE CQ 的 `[minOffset, maxOffset]` 钳位：
    /// offset 缺失（null）或 CQ 不存在 → `continue` 跳过；越界写回并记 error 日志
    /// （此处无日志框架，静默修正）；catch → false。
    ///
    /// `queue_bounds(queueId)` 由持有 store 的调用方提供
    /// （`delayLevel2QueueId(level)` 换算在调用方侧或本函数内——此处内聚换算，
    /// 闭包直接收 queueId；返回 CQ 的 (min, max)，CQ 不存在给 None）。
    /// 偏差：std-only 闭包无异常路径，恒返回 true（保留签名对齐 Java 的 boolean）。
    pub fn correct_delay_offset(
        &mut self,
        mut queue_bounds: impl FnMut(i32) -> Option<(i64, i64)>,
    ) -> bool {
        let levels: Vec<i32> = self.delay_level_table.keys().copied().collect();
        for level in levels {
            let current = match self.offset_table.get(&level) {
                Some(&o) => o,
                None => continue, // Java: currentDelayOffset == null → continue
            };
            let (cq_min, cq_max) = match queue_bounds(delay_level_to_queue_id(level)) {
                Some(b) => b,
                None => continue, // Java: cq == null → continue
            };
            let mut corrected = current;
            if current < cq_min {
                corrected = cq_min;
            }
            if current > cq_max {
                corrected = cq_max;
            }
            if corrected != current {
                self.offset_table.insert(level, corrected);
            }
        }
        true
    }

    /// Java: `ScheduleMessageService#start` 的定时 persist
    /// （`scheduleAtFixedRate(persist, 10s, flushDelayOffsetInterval)`）——
    /// 同步 `deliver_once` 驱动下的对等节流：距上次 persist ≥
    /// `FLUSH_DELAY_OFFSET_INTERVAL_MILLIS`(10s) 才落盘并更新戳。
    /// root 未装配 → 跳过（false），不影响投递语义。
    pub fn maybe_persist(&mut self, now_millis: i64) -> bool {
        if now_millis - self.last_persist_millis < FLUSH_DELAY_OFFSET_INTERVAL_MILLIS as i64 {
            return false;
        }
        if self.persist() {
            self.last_persist_millis = now_millis;
            true
        } else {
            false
        }
    }
    /// Java: `DeliverDelayedMessageTimerTask#correctDeliverTimestamp`
    ///
    /// `deliverTimestamp > now + levelDelay`（时钟回拨/重投场景）→ now。
    fn correct_deliver_timestamp(&self, delay_level: i32, now: i64, deliver_timestamp: i64) -> i64 {
        let max_timestamp = now + self.delay_level_table.get(&delay_level).copied().unwrap_or(0);
        if deliver_timestamp > max_timestamp {
            now
        } else {
            deliver_timestamp
        }
    }

    /// Java: `DeliverDelayedMessageTimerTask#messageTimeup`
    ///
    /// SCHEDULE topic 里的 MessageExt → 还原真实 topic/queueId 的
    /// MessageExtBrokerInner：
    /// - 清 DELAY 属性；waitStoreMsgOK=false（Java: setWaitStoreMsgOK(false)）
    /// - tagsCode 重算（还原后 topic 的 TAGS hash）
    /// - REAL_TOPIC/REAL_QID 属性保留在 properties 里（Java 原文如此——
    ///   messageProperties2String 原样带入，投递后消息仍可见备份键）
    pub fn message_timeup(&self, msg_ext: &MessageExt) -> Option<MessageExtBrokerInner> {
        // Java: msgInner.setTopic(getProperty(PROPERTY_REAL_TOPIC))
        let real_topic = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_REAL_TOPIC)?
            .clone();
        // Java: Integer.parseInt(getProperty(PROPERTY_REAL_QUEUE_ID))
        let real_queue_id: i32 = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_REAL_QUEUE_ID)?
            .parse()
            .ok()?;

        let mut inner = MessageExtBrokerInner::from_ext(msg_ext.clone());
        // Java: MessageAccessor.clearProperty(msgInner, PROPERTY_DELAY_TIME_LEVEL)
        inner
            .message_ext
            .message
            .properties
            .remove(message_const::PROPERTY_DELAY_TIME_LEVEL);
        inner.bytes_props =
            crate::common::message::encode_properties(&inner.message_ext.message.properties);
        // Java: setWaitStoreMsgOK(false)
        inner.wait_store_msg_ok = false;
        inner.message_ext.message.topic = real_topic;
        inner.message_ext.queue_id = real_queue_id;
        Some(inner)
    }

    /// Java: `DeliverDelayedMessageTimerTask#executeOnTimeup` 的单轮扫描。
    ///
    /// 由 DefaultMessageStore 驱动：读 SCHEDULE topic 指定 level 的
    /// ConsumeQueue，tagsCode 即投递时间戳；到期（countdown<=0）的消息
    /// `messageTimeup` 还原后经 write_store 写回。
    ///
    /// 与 Java 逐分支对齐（executeOnTimeup 原文 302-429 行）：
    /// - 到期但 read_message 返回 None（Java: lookMessageByOffset==null，
    ///   if(msgExt!=null) 整块落空）→ for 头推进 i，**跳过该条前进**
    /// - 还原后 topic == RMQ_SYS_TRANS_HALF_TOPIC → [BUG] 日志丢弃 continue
    /// - write_store 返回 false（Java: putMessage != PUT_OK）→
    ///   updateOffset(nextOffset) + 下轮退避 DELAY_FOR_A_PERIOD(10s)
    /// - message_timeup 还原失败（Java: catch Exception → drop it 日志）
    ///   → 跳过该条前进
    /// - 未到期 → updateOffset(nextOffset) + 下轮 countdown 后再来
    /// - 队列扫尽 → 下轮 DELAY_FOR_A_WHILE(100ms) 再扫
    ///
    /// - `cq` 为空（Java `cq == null`，本移植 find-or-create 永不空 → 调用方
    ///   给 `None` 表此分支）→ `failScheduleOffset = offset` 原样重排。
    ///
    /// `now_millis` 由调用方传入（测试可控）。
    ///
    /// `cq_bounds`: 该 level SCHEDULE CQ 的 `(minOffset, maxOffset)`（`None` =
    /// Java `cq == null`，`failScheduleOffset` 不钳位、原样重排）。
    pub fn deliver_once<F>(
        &mut self,
        delay_level: i32,
        now_millis: i64,
        cq_bounds: Option<(i64, i64)>,
        // read_entry(queue_offset) → Option<(commitLogOffset, tagsCode, look_message 结果)>
        mut read_entry: F,
        // write_store(&MessageExtBrokerInner) -> bool（PUT_OK）
        mut write_store: impl FnMut(&MessageExtBrokerInner) -> bool,
    ) -> DeliverOnceOutcome
    where
        F: FnMut(i64) -> Option<(i64, i64, Option<MessageExt>)>,
    {
        let start_offset = self.offset_table.get(&delay_level).copied().unwrap_or(0);
        let mut i = 0i64;
        loop {
            match read_entry(start_offset + i) {
                Some((_cq_offset, tags_code, msg)) => {
                    // Java: correctDeliverTimestamp(now, tagsCode)
                    let deliver_ts =
                        self.correct_deliver_timestamp(delay_level, now_millis, tags_code);
                    let countdown = deliver_ts - now_millis;
                    let next_offset = start_offset + i;
                    // Java: countdown<=0 → lookMessageByOffset + messageTimeup + putMessage
                    if countdown <= 0 {
                        if let Some(ext) = msg {
                            match self.message_timeup(&ext) {
                                Some(inner) => {
                                    // Java: RMQ_SYS_TRANS_HALF_TOPIC 还原 → [BUG] 丢弃
                                    if inner.message_ext.message.topic
                                        == crate::common::topic_validator::RMQ_SYS_TRANS_HALF_TOPIC
                                    {
                                        // log.error("[BUG] the real topic of schedule msg
                                        //   is {}, discard the msg.")
                                        i += 1;
                                        continue;
                                    }
                                    if write_store(&inner) {
                                        // PUT_OK → continue（for 头推进 i）
                                        i += 1;
                                        continue;
                                    }
                                    // Java: putMessage != PUT_OK →
                                    //   updateOffset(nextOffset) + schedule(DELAY_FOR_A_PERIOD)
                                    self.offset_table.insert(delay_level, next_offset);
                                    // Java: start 的定时 persist 对等节流（10s）
                                    self.maybe_persist(now_millis);
                                    return DeliverOnceOutcome {
                                        next_offset,
                                        next_delay_millis: DELAY_FOR_A_PERIOD_MILLIS,
                                    };
                                }
                                // Java: messageTimeup 抛异常 → catch "drop it"
                                //   日志后 for 头推进 i（继续处理后续条目）
                                None => {
                                    i += 1;
                                    continue;
                                }
                            }
                        }
                        // Java: msgExt==null（lookMessageByOffset 落空）——
                        // if(msgExt!=null) 整块不执行，for 头推进 i
                        i += 1;
                        continue;
                    }
                    // Java: countdown > 0 → updateOffset(nextOffset) +
                    //   schedule(new Task(delayLevel, nextOffset), countdown)
                    self.offset_table.insert(delay_level, next_offset);
                    self.maybe_persist(now_millis);
                    return DeliverOnceOutcome {
                        next_offset,
                        next_delay_millis: countdown.max(1) as u64,
                    };
                }
                None => {
                    // Java: 任务起步 `bufferCQ = cq.getIndexBuffer(offset)` 取空
                    //（302/411 行）→ else 分支钳位（411-422 行）+ 重排 428 行，
                    // 而非按"扫尽"推进。本移植逐单元读与该语义的对应：首读
                    //（i == 0）落空且 CQ 存在时，把 `failScheduleOffset` 钳入
                    // `[cqMinOffset, cqMaxOffset]` 后重排（`DELAY_FOR_A_WHILE`）。
                    // 后续落空（i > 0）= for 扫尽 → 下方统一收尾。
                    if i == 0 {
                        if let Some((cq_min, cq_max)) = cq_bounds {
                            let clamped = start_offset.clamp(cq_min, cq_max);
                            // 偏差注记：Java 此处只重排下个 Task（`failScheduleOffset`
                            // 为任务参数，`updateOffset` 不写表）；std-only 无任务
                            // 参数，游标即 `offset_table`，故把钳位写表（否则同一
                            // stale 位点无限重排）。成功路径的表写回与 Java
                            // `updateOffset` 一致，此处是其 stand-in。
                            self.offset_table.insert(delay_level, clamped);
                            self.maybe_persist(now_millis);
                            return DeliverOnceOutcome {
                                next_offset: clamped,
                                next_delay_millis: DELAY_FOR_A_WHILE_MILLIS,
                            };
                        }
                    }
                    break;
                }
            }
        }
        // Java: for 结束 → updateOffset(nextOffset) + schedule(DELAY_FOR_A_WHILE)
        let next_offset = start_offset + i;
        self.offset_table.insert(delay_level, next_offset);
        self.maybe_persist(now_millis);
        DeliverOnceOutcome {
            next_offset,
            next_delay_millis: DELAY_FOR_A_WHILE_MILLIS,
        }
    }

    /// Java: 各 `DeliverDelayedMessageTimerTask` 的聚合 —— 依次对
    /// `1..=maxDelayLevel`（存在的级别）执行一轮 `deliver_once`，
    /// 返回每级的 `(delayLevel, outcome)`（Java 每级独立 Timer，此处同步聚合
    /// 供上层/线程驱动；线程驱动见 `start_delivery_thread`）。
    ///
    /// `queue_bounds(level)` 给出该 level SCHEDULE CQ 的 `(min, max)`（`None` =
    /// Java `cq == null`，见 `deliver_once` 的 `cq_bounds` 参数）。
    pub fn deliver_all_levels_once<F, W, B>(
        &mut self,
        now_millis: i64,
        mut queue_bounds: B,
        mut read_entry: F,
        mut write_store: W,
    ) -> Vec<(i32, DeliverOnceOutcome)>
    where
        F: FnMut(i32, i64) -> Option<(i64, i64, Option<MessageExt>)>,
        W: FnMut(i32, &MessageExtBrokerInner) -> bool,
        B: FnMut(i32) -> Option<(i64, i64)>,
    {
        let mut levels: Vec<i32> = self.delay_level_table.keys().copied().collect();
        levels.sort_unstable();
        let mut outcomes = Vec::with_capacity(levels.len());
        for level in levels {
            let bounds = queue_bounds(level);
            let outcome = self.deliver_once(
                level,
                now_millis,
                bounds,
                |queue_offset| read_entry(level, queue_offset),
                |inner| write_store(level, inner),
            );
            outcomes.push((level, outcome));
        }
        outcomes
    }

    /// Java: `ScheduleMessageService#start` 的投递侧 —— 为每个延迟级别各起
    /// 一个 Timer 任务（首跑 FIRST_DELAY_TIME=1000ms，之后按
    /// `deliver_once` 回执的 `next_delay_millis` 重排）。
    ///
    /// std-only 后台线程对等实现：先按 FIRST_DELAY_TIME 切片睡眠（Java 首跑
    /// 延迟），随后循环对全部级别执行 `deliver_all_levels_once`，轮间按
    /// 本轮最小 `next_delay_millis` 切片睡眠（Java: `timer.schedule(task,
    /// delay)` 重排）。睡眠按 `DELIVERY_SLEEP_SLICE_MILLIS` 切片并检查
    /// `stopped`，使 `ScheduleDeliveryHandle::shutdown` 及时生效（Java
    /// Timer.cancel 对等）。
    ///
    /// `service` 须为外部持有的共享服务（如 DefaultMessageStore 装配的那份）；
    /// `read_entry(level, queue_offset)` / `write_store(level, inner)` 语义同
    /// `deliver_once`（线程内串行调用）；`queue_bounds(level)` 语义同
    /// `deliver_all_levels_once`。
    pub fn start_delivery_thread<F, W, B>(
        service: std::sync::Arc<std::sync::Mutex<ScheduleMessageService>>,
        queue_bounds: B,
        read_entry: F,
        write_store: W,
    ) -> ScheduleDeliveryHandle
    where
        F: FnMut(i32, i64) -> Option<(i64, i64, Option<MessageExt>)> + Send + 'static,
        W: FnMut(i32, &MessageExtBrokerInner) -> bool + Send + 'static,
        B: FnMut(i32) -> Option<(i64, i64)> + Send + 'static,
    {
        let stopped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopped_in_thread = std::sync::Arc::clone(&stopped);
        // 闭包移入线程内部串行调用（线程内独占，无需再同步）
        let mut queue_bounds = queue_bounds;
        let mut read_entry = read_entry;
        let mut write_store = write_store;
        let handle = std::thread::Builder::new()
            .name("ScheduleMessageDelivery".to_string())
            .spawn(move || {
                // Java: 构造 DeliverDelayedMessageTimerTask 后
                // `timer.schedule(task, FIRST_DELAY_TIME)` —— 首轮延迟
                sleep_sliced(&stopped_in_thread, FIRST_DELAY_TIME_MILLIS);
                while !stopped_in_thread.load(std::sync::atomic::Ordering::SeqCst) {
                    let now = schedule_now_millis();
                    let min_delay = {
                        let mut svc = match service.lock() {
                            Ok(s) => s,
                            Err(_) => break, // 锁毒化：退出线程而非 panic 拖垮进程
                        };
                        let outcomes = svc.deliver_all_levels_once(
                            now,
                            |level| queue_bounds(level),
                            |level, queue_offset| read_entry(level, queue_offset),
                            |level, inner| write_store(level, inner),
                        );
                        outcomes
                            .iter()
                            .map(|(_, o)| o.next_delay_millis)
                            .min()
                            .unwrap_or(DELAY_FOR_A_WHILE_MILLIS)
                    };
                    // Java: timer.schedule(new Task(level, nextOffset), delay) 重排
                    sleep_sliced(&stopped_in_thread, min_delay);
                }
            })
            .expect("schedule delivery thread spawn");
        ScheduleDeliveryHandle {
            stopped,
            handle: std::sync::Mutex::new(Some(handle)),
        }
    }

    /// Java: updateOffset —— 持久化恢复用
    pub fn update_offset(&mut self, delay_level: i32, offset: i64) {
        self.offset_table.insert(delay_level, offset);
    }

    pub fn get_offset(&self, delay_level: i32) -> i64 {
        self.offset_table.get(&delay_level).copied().unwrap_or(0)
    }

    /// SCHEDULE topic 常量透传（Java: TopicValidator.RMQ_SYS_SCHEDULE_TOPIC）
    pub fn schedule_topic() -> &'static str {
        RMQ_SYS_SCHEDULE_TOPIC
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_default_delay_level_table() {
        let svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        assert_eq!(svc.max_delay_level(), 18, "默认 18 级");
        assert_eq!(svc.delay_level_millis(1), Some(1000), "1s");
        assert_eq!(svc.delay_level_millis(2), Some(5000), "5s");
        assert_eq!(svc.delay_level_millis(4), Some(30000), "30s");
        assert_eq!(svc.delay_level_millis(5), Some(60_000), "1m");
        assert_eq!(svc.delay_level_millis(17), Some(3_600_000), "1h");
        assert_eq!(svc.delay_level_millis(18), Some(7_200_000), "2h");
    }

    #[test]
    fn compute_deliver_timestamp() {
        let svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        assert_eq!(svc.compute_deliver_timestamp(1, 1000), 2000, "level1 +1s");
        assert_eq!(
            svc.compute_deliver_timestamp(99, 1000),
            2000,
            "Java 109-111 行：越界级别 → storeTimestamp + 1000（立即投递）"
        );
    }

    #[test]
    fn delay_level_to_queue_id_is_level_minus_one() {
        assert_eq!(delay_level_to_queue_id(1), 0);
        assert_eq!(delay_level_to_queue_id(18), 17);
    }

    #[test]
    fn correct_deliver_timestamp_caps_at_now_plus_level() {
        let svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        // deliverTimestamp 超 now+level（时钟回拨）→ now
        assert_eq!(svc.correct_deliver_timestamp(1, 1000, 5000), 1000);
        // 正常范围 → 原值
        assert_eq!(svc.correct_deliver_timestamp(1, 1000, 1500), 1500);
    }

    #[test]
    fn message_timeup_restores_real_topic_and_queue_id() {
        let svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        // 构造 SCHEDULE topic 消息（CommitLog delay 改写后的形态）
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"payload".to_vec(), host);
        ext.queue_id = 0; // delayLevel2QueueId(1)
        ext.message.properties.insert(
            message_const::PROPERTY_REAL_TOPIC.to_string(),
            "RealTopic".to_string(),
        );
        ext.message.properties.insert(
            message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
            "3".to_string(),
        );
        ext.message
            .properties
            .insert(message_const::PROPERTY_DELAY_TIME_LEVEL.to_string(), "1".to_string());

        let inner = svc.message_timeup(&ext).expect("还原必须成功");
        assert_eq!(inner.message_ext.message.topic, "RealTopic");
        assert_eq!(inner.message_ext.queue_id, 3);
        assert!(
            !inner
                .message_ext
                .message
                .properties
                .contains_key(message_const::PROPERTY_DELAY_TIME_LEVEL),
            "DELAY 属性必须清除"
        );
        assert!(!inner.wait_store_msg_ok, "Java: setWaitStoreMsgOK(false)");
    }

    /// deliver_once 的端到端语义：到期投递推进 offset，未到期停住
    #[test]
    fn deliver_once_dispatches_due_and_stops_at_undue() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);

        // 两条 level-1 消息：offset0 已到期（deliver=now-1000），offset1 未到期
        let mk = |real_qid: &str| {
            let mut ext = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
            ext.message.properties.insert(
                message_const::PROPERTY_REAL_TOPIC.to_string(),
                "RealTopic".to_string(),
            );
            ext.message.properties.insert(
                message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
                real_qid.to_string(),
            );
            ext
        };
        let m0 = mk("0");
        let m1 = mk("1");

        let now = 10_000i64;
        let entries = vec![
            (Some((0i64, now - 1000i64, Some(m0.clone())))),
            (Some((1i64, now + 500i64, Some(m1.clone())))), // 未到期
            (None), // 队列终点
        ];
        let mut it = entries.into_iter();
        let written: std::sync::Mutex<Vec<i32>> = std::sync::Mutex::new(Vec::new());
        let outcome = svc.deliver_once(
            1,
            now,
            None,
            |_off| it.next().flatten(),
            |inner| {
                written.lock().unwrap().push(inner.message_ext.queue_id);
                true
            },
        );
        assert_eq!(outcome.next_offset, 1, "只投递了 offset0，停在 offset1");
        assert_eq!(
            outcome.next_delay_millis, 500,
            "Java: schedule(nextOffset, countdown) —— 到点即投"
        );
        assert_eq!(*written.lock().unwrap(), vec![0], "还原的 queueId=0");
        assert_eq!(svc.get_offset(1), 1, "offsetTable 已推进");
    }

    /// Java: executeOnTimeup —— lookMessageByOffset 落空（msgExt==null）
    /// 时 if(msgExt!=null) 整块不执行、for 头推进 i：坏条目必须跳过前进，
    /// 不得停住卡死后续到期消息。
    #[test]
    fn deliver_once_skips_unreadable_entry_and_continues() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mk = |qid: &str| {
            let mut ext = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
            ext.message.properties.insert(
                message_const::PROPERTY_REAL_TOPIC.to_string(),
                "RealTopic".to_string(),
            );
            ext.message.properties.insert(
                message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
                qid.to_string(),
            );
            ext
        };
        let now = 10_000i64;
        // offset0 的 CommitLog 读不回（None），offset1 正常到期
        let entries = vec![
            Some((0i64, now - 1000, None)),
            Some((1i64, now - 1000, Some(mk("7")))),
            None,
        ];
        let mut it = entries.into_iter();
        let written: std::sync::Mutex<Vec<i32>> = std::sync::Mutex::new(Vec::new());
        let outcome = svc.deliver_once(
            1,
            now,
            None,
            |_off| it.next().flatten(),
            |inner| {
                written.lock().unwrap().push(inner.message_ext.queue_id);
                true
            },
        );
        assert_eq!(outcome.next_offset, 2, "坏条目跳过后 offset1 正常投递");
        assert_eq!(*written.lock().unwrap(), vec![7]);
        assert_eq!(outcome.next_delay_millis, DELAY_FOR_A_WHILE_MILLIS);
    }

    /// Java: messageTimeup 抛异常 → catch "drop it" → 前进；
    /// REAL_TOPIC 缺失（还原失败）同此路径。
    #[test]
    fn deliver_once_drops_unrestorable_entry() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        // 无 REAL_* 属性 → message_timeup None
        let bad = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
        let mut good = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"y".to_vec(), host);
        good.message.properties.insert(
            message_const::PROPERTY_REAL_TOPIC.to_string(),
            "RealTopic".to_string(),
        );
        good.message.properties.insert(
            message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
            "2".to_string(),
        );
        let now = 10_000i64;
        let entries = vec![
            Some((0i64, now - 1000, Some(bad))),
            Some((1i64, now - 1000, Some(good))),
            None,
        ];
        let mut it = entries.into_iter();
        let mut wrote = 0;
        let outcome = svc.deliver_once(1, now, None, |_off| it.next().flatten(), |_| {
            wrote += 1;
            true
        });
        assert_eq!(outcome.next_offset, 2, "还原失败的条目被丢弃");
        assert_eq!(wrote, 1, "只投递了可还原的一条");
    }

    /// Java: 还原后 topic == RMQ_SYS_TRANS_HALF_TOPIC →
    /// log.error("[BUG] the real topic of schedule msg is ...") + 丢弃
    #[test]
    fn deliver_once_discards_half_topic_restore() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut half = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
        half.message.properties.insert(
            message_const::PROPERTY_REAL_TOPIC.to_string(),
            crate::common::topic_validator::RMQ_SYS_TRANS_HALF_TOPIC.to_string(),
        );
        half.message.properties.insert(
            message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
            "0".to_string(),
        );
        let now = 10_000i64;
        let entries = vec![Some((0i64, now - 1000, Some(half))), None];
        let mut it = entries.into_iter();
        let mut wrote = 0;
        let outcome = svc.deliver_once(1, now, None, |_off| it.next().flatten(), |_| {
            wrote += 1;
            true
        });
        assert_eq!(wrote, 0, "[BUG] half topic 还原必须丢弃");
        assert_eq!(outcome.next_offset, 1, "continue 前进");
    }

    /// Java: putMessage != PUT_OK → updateOffset(nextOffset) +
    /// schedule(DELAY_FOR_A_PERIOD=10s) 退避重试
    #[test]
    fn deliver_once_backs_off_when_write_fails() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(RMQ_SYS_SCHEDULE_TOPIC, b"x".to_vec(), host);
        ext.message.properties.insert(
            message_const::PROPERTY_REAL_TOPIC.to_string(),
            "RealTopic".to_string(),
        );
        ext.message.properties.insert(
            message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
            "0".to_string(),
        );
        let now = 10_000i64;
        let entries = vec![
            Some((0i64, now - 1000, Some(ext))),
            None,
        ];
        let mut it = entries.into_iter();
        let outcome = svc.deliver_once(1, now, None, |_off| it.next().flatten(), |_| false);
        assert_eq!(outcome.next_offset, 0, "停在写失败的条目");
        assert_eq!(
            outcome.next_delay_millis, DELAY_FOR_A_PERIOD_MILLIS,
            "Java: schedule(DELAY_FOR_A_PERIOD=10s) 退避"
        );
        assert_eq!(svc.get_offset(1), 0, "updateOffset 已写回");
    }

    /// Java: `executeOnTimeup` 的 CQ 空缓冲分支（ScheduleMessageService.java:
    /// 411-422 行 + 428 行重排）—— `bufferCQ == null` 时 `failScheduleOffset`
    /// 钳入 `[cqMinOffset, cqMaxOffset]`，而非按"扫尽"推进 stale 位点。
    #[test]
    fn deliver_once_null_buffer_clamps_into_cq_bounds() {
        // stale 位点低于下界 → 钳到 cqMin，且写表（stand-in 偏差见 deliver_once 注记）。
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc.update_offset(1, 3); // stale：低于 CQ 下界 10
        let outcome = svc.deliver_once(1, 10_000, Some((10, 20)), |_| None, |_| true);
        assert_eq!(outcome.next_offset, 10, "钳到 cqMinOffset");
        assert_eq!(
            outcome.next_delay_millis, DELAY_FOR_A_WHILE_MILLIS,
            "Java 428 行：DELAY_FOR_A_WHILE 重排"
        );
        assert_eq!(svc.get_offset(1), 10);

        // stale 位点高于上界 → 钳到 cqMax。
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc.update_offset(1, 99);
        let outcome = svc.deliver_once(1, 10_000, Some((10, 20)), |_| None, |_| true);
        assert_eq!(outcome.next_offset, 20, "钳到 cqMaxOffset");
        assert_eq!(svc.get_offset(1), 20);

        // 界内空洞（位点在界内但首读落空）→ 原样重排，不推进。
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc.update_offset(1, 15);
        let outcome = svc.deliver_once(1, 10_000, Some((10, 20)), |_| None, |_| true);
        assert_eq!(outcome.next_offset, 15, "界内空洞保持原位点");
        assert_eq!(svc.get_offset(1), 15);

        // cq == null（None）→ 不钳位，原样重排。
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc.update_offset(1, 3);
        let outcome = svc.deliver_once(1, 10_000, None, |_| None, |_| true);
        assert_eq!(outcome.next_offset, 3, "cq 缺失时原样重排");
    }

    /// Java: queueId2DelayLevel —— delayLevel2QueueId 的反函数
    #[test]
    fn queue_id_to_delay_level_is_inverse() {
        assert_eq!(queue_id_to_delay_level(0), 1);
        assert_eq!(queue_id_to_delay_level(17), 18);
        assert_eq!(
            queue_id_to_delay_level(delay_level_to_queue_id(5)),
            5
        );
    }

    /// Java parseDelayLevel 232-262 行：任一 token 非法 → 整体 false；
    /// 已写入的条目与 maxDelayLevel 保留（原文顺序的自然结果）。
    #[test]
    fn parse_delay_level_fails_fast_on_illegal_token() {
        // 未知单位：level1 已写入、max=1 已推进，随后整体 false
        let svc = ScheduleMessageService::new("1s 5x 10s");
        assert_eq!(svc.max_delay_level(), 2, "失败点 level=2 先推进 max");
        assert_eq!(svc.delay_level_millis(1), Some(1000), "失败前条目保留");
        assert_eq!(svc.delay_level_millis(2), None);
        assert_eq!(svc.delay_level_millis(3), None);
        // 非法数字：同上（level2 推进 max 后 false）
        let svc2 = ScheduleMessageService::new("1s abz");
        assert_eq!(svc2.max_delay_level(), 2);
        assert_eq!(svc2.delay_level_millis(1), Some(1000));
        // 空 token（连续空格）：substring 即抛，max 不推进
        let svc3 = ScheduleMessageService::new("1s  5s");
        assert_eq!(svc3.max_delay_level(), 1, "空 token 在 max 推进前抛");
        assert_eq!(svc3.delay_level_millis(1), Some(1000));
        // 空串：split 得 [""]，首 token 即抛
        let svc4 = ScheduleMessageService::new("");
        assert_eq!(svc4.max_delay_level(), 0);
    }

    /// Java ConfigManager.load/loadBak：delayOffset.json 缺失（首启）→ 空表 true；
    /// 存在 → 恢复 offsetTable；损坏 → .bak 回退。
    #[test]
    fn load_missing_file_gives_empty_table_true() {
        let dir = std::env::temp_dir().join("arookieofc_mq_sched_missing");
        let _ = std::fs::remove_dir_all(&dir);
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc.set_store_root_dir(dir.clone());
        assert!(svc.load(), "缺文件首启必须 true");
        assert_eq!(svc.get_offset(1), 0, "空表");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// persist → 新实例 load：offsetTable 落盘恢复（delayOffset.json 金子）。
    #[test]
    fn persist_and_load_roundtrip() {
        let dir = std::env::temp_dir().join("arookieofc_mq_sched_rt");
        let _ = std::fs::remove_dir_all(&dir);
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc.set_store_root_dir(dir.clone());
        svc.update_offset(1, 100);
        svc.update_offset(18, 7);
        assert!(svc.persist());
        // 金子：{"offsetTable":{"1":100,"18":7}}（键升序）
        let raw = std::fs::read_to_string(dir.join("config").join("delayOffset.json")).unwrap();
        assert_eq!(raw, "{\"offsetTable\":{\"1\":100,\"18\":7}}");
        // 新实例 load 恢复
        let mut svc2 = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc2.set_store_root_dir(dir.clone());
        assert!(svc2.load());
        assert_eq!(svc2.get_offset(1), 100);
        assert_eq!(svc2.get_offset(18), 7);
        assert_eq!(svc2.get_offset(2), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 主文件损坏 → .bak 回退；.bak 也坏 → false。
    #[test]
    fn load_corrupt_falls_back_to_bak() {
        let dir = std::env::temp_dir().join("arookieofc_mq_sched_bak");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("config")).unwrap();
        std::fs::write(dir.join("config").join("delayOffset.json"), "{broken").unwrap();
        std::fs::write(
            dir.join("config").join("delayOffset.json.bak"),
            "{\"offsetTable\":{\"3\":42}}",
        )
        .unwrap();
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc.set_store_root_dir(dir.clone());
        assert!(svc.load(), ".bak 回退成功");
        assert_eq!(svc.get_offset(3), 42);
        // .bak 同样损坏 → false
        std::fs::write(dir.join("config").join("delayOffset.json.bak"), "xx").unwrap();
        let mut svc2 = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc2.set_store_root_dir(dir.clone());
        assert!(!svc2.load(), ".bak 也坏必须 false");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Java correctDelayOffset 177-207 行：越界钳位到 [min,max]；
    /// offset 缺失 / CQ 不存在 → continue。
    #[test]
    fn correct_delay_offset_clamps_to_queue_bounds() {
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc.update_offset(1, 5); // CQ=[10,20] → 钳到 10
        svc.update_offset(2, 99); // CQ=[10,20] → 钳到 20
        svc.update_offset(3, 15); // 范围内 → 不动
        svc.update_offset(5, 7); // CQ 不存在 → 跳过
                                             // level 4 无 offset → 跳过
        assert!(svc.correct_delay_offset(|queue_id| {
            match queue_id {
                0 | 1 | 2 => Some((10, 20)),
                _ => None, // CQ 不存在
            }
        }));
        assert_eq!(svc.get_offset(1), 10);
        assert_eq!(svc.get_offset(2), 20);
        assert_eq!(svc.get_offset(3), 15);
        assert_eq!(svc.get_offset(5), 7);
    }

    /// maybe_persist 节流：10s 内只落一次；root 未装配恒 false。
    #[test]
    fn maybe_persist_throttles_to_10s() {
        let mut bare = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        assert!(!bare.maybe_persist(20_000), "root 未装配跳过");
        let dir = std::env::temp_dir().join("arookieofc_mq_sched_thr");
        let _ = std::fs::remove_dir_all(&dir);
        let mut svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        svc.set_store_root_dir(dir.clone());
        svc.update_offset(1, 3);
        assert!(svc.maybe_persist(10_000), "首次达阈落盘");
        svc.update_offset(1, 4);
        assert!(!svc.maybe_persist(15_000), "5s 后节流跳过");
        assert!(svc.maybe_persist(20_000), "10s 后再次落盘");
        let raw = std::fs::read_to_string(dir.join("config").join("delayOffset.json")).unwrap();
        assert_eq!(raw, "{\"offsetTable\":{\"1\":4}}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// deliver_all_levels_once：同步聚合扫全部级别 ——
    /// 各级独立调 deliver_once（Java 各 Timer 任务的对等聚合），
    /// 每级 offsetTable 独立推进，返回按 level 升序。
    #[test]
    fn deliver_all_levels_once_scans_every_level() {
        let mut svc = ScheduleMessageService::new("1s 5s 10s");
        svc.update_offset(2, 5); // level2 预置进度
        let mut seen: Vec<i32> = Vec::new();
        let outcomes = svc.deliver_all_levels_once(
            10_000,
            |_| None,
            |level, _off| -> Option<(i64, i64, Option<MessageExt>)> {
                seen.push(level);
                None // 各级队列终点 → 扫尽出口
            },
            |_, _| panic!("队列为空时 write_store 不得被调用"),
        );
        assert_eq!(seen, vec![1, 2, 3], "三级各扫一遍");
        assert_eq!(outcomes.len(), 3);
        for (_, outcome) in &outcomes {
            assert_eq!(
                outcome.next_delay_millis, DELAY_FOR_A_WHILE_MILLIS,
                "空队列 → DELAY_FOR_A_WHILE 重排"
            );
        }
        assert_eq!(outcomes[0].0, 1);
        assert_eq!(outcomes[0].1.next_offset, 0);
        assert_eq!(outcomes[1].1.next_offset, 5, "level2 从预置 offset 起扫");
        assert_eq!(svc.get_offset(2), 5);
        assert_eq!(svc.get_offset(3), 0);
    }

    /// start_delivery_thread 生命周期：首跑 FIRST_DELAY_TIME(1000ms) 后
    /// 扫全级别；shutdown 置停并 join（幂等），线程退出。
    #[test]
    fn start_delivery_thread_scans_and_shutdown() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let svc = ScheduleMessageService::new("1s 5s");
        let svc = std::sync::Arc::new(std::sync::Mutex::new(svc));
        let reads = std::sync::Arc::new(AtomicUsize::new(0));
        let writes = std::sync::Arc::new(AtomicUsize::new(0));
        let reads_in = std::sync::Arc::clone(&reads);
        let writes_in = std::sync::Arc::clone(&writes);
        let handle = ScheduleMessageService::start_delivery_thread(
            std::sync::Arc::clone(&svc),
            |_| None,
            move |_, _| -> Option<(i64, i64, Option<MessageExt>)> {
                reads_in.fetch_add(1, Ordering::SeqCst);
                None
            },
            move |_, _| {
                writes_in.fetch_add(1, Ordering::SeqCst);
                true
            },
        );
        assert!(handle.is_running());
        // 首跑延迟 1000ms 后完成第一轮全扫（2 级至少 2 次读）
        std::thread::sleep(std::time::Duration::from_millis(1350));
        assert!(handle.is_running(), "未 shutdown 前保持运行");
        assert!(
            reads.load(Ordering::SeqCst) >= 2,
            "第一轮全扫必须完成（level1+level2 各 ≥1 读）"
        );
        assert_eq!(writes.load(Ordering::SeqCst), 0, "空队列无投递写");
        handle.shutdown();
        assert!(!handle.is_running());
        handle.shutdown(); // 幂等：重复调用直接返回
        assert!(!handle.is_running());
    }

    /// 首跑延迟（FIRST_DELAY_TIME 切片睡眠）期间 shutdown ——
    /// 线程不执行任何一轮扫描即退出（counter==0 证明切片检查生效），
    /// shutdown 内的 join 不挂起。
    #[test]
    fn delivery_thread_shutdown_during_initial_delay_scans_nothing() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let svc = ScheduleMessageService::new("1s 5s");
        let svc = std::sync::Arc::new(std::sync::Mutex::new(svc));
        let reads = std::sync::Arc::new(AtomicUsize::new(0));
        let reads_in = std::sync::Arc::clone(&reads);
        let handle = ScheduleMessageService::start_delivery_thread(
            std::sync::Arc::clone(&svc),
            |_| None,
            move |_, _| -> Option<(i64, i64, Option<MessageExt>)> {
                reads_in.fetch_add(1, Ordering::SeqCst);
                None
            },
            |_, _| true,
        );
        handle.shutdown(); // 首跑 1000ms 内立即停
        assert!(!handle.is_running(), "join 已返回");
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "首跑延迟未结束，不得扫描"
        );
    }

    /// started CAS 门控（Java `start()` 首行 compareAndSet(false, true) /
    /// `shutdown()` 置落）：初建未启，首次 start 置起并返回 true，
    /// 重复调用返回 false（幂等），shutdown 后可再次置起。
    #[test]
    fn started_flag_compare_and_set() {
        let svc = ScheduleMessageService::new(DEFAULT_MESSAGE_DELAY_LEVEL);
        assert!(!svc.is_started(), "初建未启");
        assert!(svc.start(), "首次置起");
        assert!(svc.is_started());
        assert!(!svc.start(), "重复调用幂等 false");
        svc.shutdown();
        assert!(!svc.is_started(), "shutdown 置落");
        svc.shutdown(); // 幂等：重复置落不 panic
        assert!(svc.start(), "shutdown 后可再次置起");
    }
}
