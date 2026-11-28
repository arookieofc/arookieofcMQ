//! monitor 包 —— 1:1 对齐 `org.apache.rocketmq.tools.monitor`（tag 42df791，7 文件）
//!
//! | Rust | Java |
//! |---|
//! | `MonitorConfig` | `monitor/MonitorConfig.java` |
//! | `MonitorListener` | `monitor/MonitorListener.java`（接口） |
//! | `DefaultMonitorListener` | `monitor/DefaultMonitorListener.java` |
//! | `DeleteMsgsEvent` | `monitor/DeleteMsgsEvent.java` |
//! | `FailedMsgs` | `monitor/FailedMsgs.java` |
//! | `UndoneMsgs` | `monitor/UndoneMsgs.java` |
//! | `MonitorService` | `monitor/MonitorService.java`（调度器除外，见下） |
//!
//! OUR DEVIATIONS（全包通用）：
//! - 无调度执行器：`MonitorService.startScheduleTask`
//!  （`scheduleAtFixedRate(initialDelay=20s, period=roundInterval)`，`MonitorService.java`）
//!   无 std 等价；`start()` 仅启动 admin，调用方以 `do_monitor_work()` 单轮步进。
//! - 无网络 consumer：`DefaultMQPullConsumer/DefaultMQPushConsumer`
//!  （`TOOLS_CONSUMER_GROUP/MONITOR_CONSUMER_GROUP`、`RMQ_SYS_OFFSET_MOVED_EVENT` 订阅、
//!   `reportFailedMsgs` 空体、`computeUndoneMsgs` 的 pull 延迟段）无通道；
//!   delay 探测经调用方注入闭包（内存 admin 下恒 0——已注）。
//! - 日志：`ClientLogger` 无 std 等价；`MonitorListener` 方法附 `&mut dyn Write` sink
//!  （`DefaultMonitorListener` 的 `[MONITOR]/[NOTIFY]` 行经 sink 输出——已注）。
//! - `TreeMap` → `BTreeMap`（D2/D4 Map 选型冻结）。
//! - `instanceName()` 的 `Random.nextInt()`：以 `process::id()` 替代后走
//!   `String.hashCode` 同算法（`MonitorService.java` 私有方法——已注）。
//! - `analyzeSubscription/analyzeProcessQueue`（`ConsumerRunningInfo` 全量表）：
//!   运行信息树在此仅为 `properties` 映射；一致性判定退化为“全员 properties 相等”
//!   （不等即 `[NOTIFY] Subscription different` + 逐 client 行——已注）。

use crate::client::client_remoting::ConsumerRunningInfo;
use crate::client::rebalance::MessageQueue;
use crate::common::mix_all::RETRY_GROUP_TOPIC_PREFIX;
use crate::tools::admin::{ConsumeStats, DefaultMQAdminExt, OffsetMovedEvent, MQAdminExt};
use std::collections::BTreeMap;
use std::fmt;
use std::io::Write;

// ---------------------------------------------------------------------------
// 事件类型
// ---------------------------------------------------------------------------

/// Java: `monitor/UndoneMsgs.java` 全文。
#[derive(Debug, Clone, Default)]
pub struct UndoneMsgs {
    /// Java: `consumerGroup`。
    pub consumer_group: String,
    /// Java: `topic`。
    pub topic: String,
    /// Java: `undoneMsgsTotal`。
    pub undone_msgs_total: i64,
    /// Java: `undoneMsgsSingleMQ`。
    pub undone_msgs_single_mq: i64,
    /// Java: `undoneMsgsDelayTimeMills`。
    pub undone_msgs_delay_time_mills: i64,
}

impl UndoneMsgs {
    /// Java bean getter/setter 对（`getConsumerGroup/setConsumerGroup` 等 5 对）。
    pub fn consumer_group(&self) -> &str {
        &self.consumer_group
    }
    /// Java: `setConsumerGroup`。
    pub fn set_consumer_group(&mut self, v: impl Into<String>) {
        self.consumer_group = v.into();
    }
    /// Java: `getTopic`。
    pub fn topic(&self) -> &str {
        &self.topic
    }
    /// Java: `setTopic`。
    pub fn set_topic(&mut self, v: impl Into<String>) {
        self.topic = v.into();
    }
}

/// Java: `UndoneMsgs.toString()`（逐字段原文序）。
impl fmt::Display for UndoneMsgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "UndoneMsgs [consumerGroup={}, topic={}, undoneMsgsTotal={}, undoneMsgsSingleMQ={}, undoneMsgsDelayTimeMills={}]",
            self.consumer_group,
            self.topic,
            self.undone_msgs_total,
            self.undone_msgs_single_mq,
            self.undone_msgs_delay_time_mills
        )
    }
}

/// Java: `monitor/FailedMsgs.java` 全文。
#[derive(Debug, Clone, Default)]
pub struct FailedMsgs {
    /// Java: `consumerGroup`。
    pub consumer_group: String,
    /// Java: `topic`。
    pub topic: String,
    /// Java: `failedMsgsTotalRecently`。
    pub failed_msgs_total_recently: i64,
}

impl FailedMsgs {
    /// Java: `getConsumerGroup`。
    pub fn consumer_group(&self) -> &str {
        &self.consumer_group
    }
    /// Java: `setConsumerGroup`。
    pub fn set_consumer_group(&mut self, v: impl Into<String>) {
        self.consumer_group = v.into();
    }
    /// Java: `getTopic`。
    pub fn topic(&self) -> &str {
        &self.topic
    }
    /// Java: `setTopic`。
    pub fn set_topic(&mut self, v: impl Into<String>) {
        self.topic = v.into();
    }
    /// Java: `getFailedMsgsTotalRecently`。
    pub fn failed_msgs_total_recently(&self) -> i64 {
        self.failed_msgs_total_recently
    }
    /// Java: `setFailedMsgsTotalRecently`。
    pub fn set_failed_msgs_total_recently(&mut self, v: i64) {
        self.failed_msgs_total_recently = v;
    }
}

/// Java: `FailedMsgs.toString()`。
impl fmt::Display for FailedMsgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "FailedMsgs [consumerGroup={}, topic={}, failedMsgsTotalRecently={}]",
            self.consumer_group, self.topic, self.failed_msgs_total_recently
        )
    }
}

/// Java: `OffsetMovedEvent.toString()`（`OffsetMovedEvent.java:44-48`）——
/// `OffsetMovedEvent [consumerGroup=..., messageQueue=..., offsetRequest=...,
/// offsetNew=...]`（`messageQueue` 即 `MessageQueue.toString`）。
impl fmt::Display for OffsetMovedEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "OffsetMovedEvent [consumerGroup={}, messageQueue={}, offsetRequest={}, offsetNew={}]",
            self.consumer_group, self.message_queue, self.offset_request, self.offset_new
        )
    }
}

/// Java: `monitor/DeleteMsgsEvent.java` 全文。
#[derive(Debug, Clone, Default)]
pub struct DeleteMsgsEvent {
    /// Java: `offsetMovedEvent`。
    pub offset_moved_event: OffsetMovedEvent,
    /// Java: `eventTimestamp`。
    pub event_timestamp: i64,
}

impl DeleteMsgsEvent {
    /// Java: `getOffsetMovedEvent`。
    pub fn offset_moved_event(&self) -> &OffsetMovedEvent {
        &self.offset_moved_event
    }
    /// Java: `setOffsetMovedEvent`。
    pub fn set_offset_moved_event(&mut self, v: OffsetMovedEvent) {
        self.offset_moved_event = v;
    }
    /// Java: `getEventTimestamp`。
    pub fn event_timestamp(&self) -> i64 {
        self.event_timestamp
    }
    /// Java: `setEventTimestamp`。
    pub fn set_event_timestamp(&mut self, v: i64) {
        self.event_timestamp = v;
    }
}

/// Java: `DeleteMsgsEvent.toString()`。
impl fmt::Display for DeleteMsgsEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "DeleteMsgsEvent [offsetMovedEvent={}, eventTimestamp={}]",
            self.offset_moved_event, self.event_timestamp
        )
    }
}

// ---------------------------------------------------------------------------
// MonitorConfig
// ---------------------------------------------------------------------------

/// Java: `monitor/MonitorConfig.java` 全文。
#[derive(Debug, Clone)]
pub struct MonitorConfig {
    /// Java: `namesrvAddr`（`System.getProperty("rocketmq.namesrv.addr",
    /// System.getenv("NAMESRV_ADDR"))`；此处读 `NAMESRV_ADDR` 环境变量，缺席 `""`）。
    pub namesrv_addr: String,
    /// Java: `roundInterval = 1000 * 60`。
    pub round_interval: u64,
}

impl Default for MonitorConfig {
    /// Java 字段初值：`roundInterval = 1000 * 60`。
    fn default() -> Self {
        Self {
            namesrv_addr: std::env::var(crate::common::mix_all::NAMESRV_ADDR_ENV)
                .unwrap_or_default(),
            round_interval: 1000 * 60,
        }
    }
}

impl MonitorConfig {
    /// Java: `new MonitorConfig()`。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `getNamesrvAddr`。
    pub fn namesrv_addr(&self) -> &str {
        &self.namesrv_addr
    }

    /// Java: `setNamesrvAddr`。
    pub fn set_namesrv_addr(&mut self, v: impl Into<String>) {
        self.namesrv_addr = v.into();
    }

    /// Java: `getRoundInterval`。
    pub fn round_interval(&self) -> u64 {
        self.round_interval
    }

    /// Java: `setRoundInterval`。
    pub fn set_round_interval(&mut self, v: u64) {
        self.round_interval = v;
    }
}

// ---------------------------------------------------------------------------
// MonitorListener
// ---------------------------------------------------------------------------

/// Java: `monitor/MonitorListener.java` 全文（sink 偏差见包注）。
pub trait MonitorListener {
    /// Java: `beginRound()`。
    fn begin_round(&self, out: &mut dyn Write);
    /// Java: `reportUndoneMsgs(UndoneMsgs)`。
    fn report_undone_msgs(&self, undone: &UndoneMsgs, out: &mut dyn Write);
    /// Java: `reportFailedMsgs(FailedMsgs)`。
    fn report_failed_msgs(&self, failed: &FailedMsgs, out: &mut dyn Write);
    /// Java: `reportDeleteMsgsEvent(DeleteMsgsEvent)`。
    fn report_delete_msgs_event(&self, event: &DeleteMsgsEvent, out: &mut dyn Write);
    /// Java: `reportConsumerRunningInfo(TreeMap<clientId, ConsumerRunningInfo>)`。
    fn report_consumer_running_info(
        &self,
        table: &BTreeMap<String, ConsumerRunningInfo>,
        out: &mut dyn Write,
    );
    /// Java: `endRound()`。
    fn end_round(&self, out: &mut dyn Write);
}

/// Java: `DefaultMonitorListener.LOG_PREFIX = "[MONITOR] "`
///（`monitor/DefaultMonitorListener.java:29`）。
pub const MONITOR_LOG_PREFIX: &str = "[MONITOR] ";
/// Java: `LOG_NOTIFY = LOG_PREFIX + " [NOTIFY] "`（逐字含双空格）。
pub const MONITOR_LOG_NOTIFY: &str = "[MONITOR]  [NOTIFY] ";

#[derive(Debug, Clone, Default)]
/// Java: `monitor/DefaultMonitorListener.java`。
pub struct DefaultMonitorListener;

impl MonitorListener for DefaultMonitorListener {
    fn begin_round(&self, out: &mut dyn Write) {
        let _ = writeln!(out, "{}=========================================beginRound", MONITOR_LOG_PREFIX);
    }

    fn report_undone_msgs(&self, undone: &UndoneMsgs, out: &mut dyn Write) {
        let _ = writeln!(out, "{}reportUndoneMsgs: {}", MONITOR_LOG_PREFIX, undone);
    }

    fn report_failed_msgs(&self, failed: &FailedMsgs, out: &mut dyn Write) {
        let _ = writeln!(out, "{}reportFailedMsgs: {}", MONITOR_LOG_PREFIX, failed);
    }

    fn report_delete_msgs_event(&self, event: &DeleteMsgsEvent, out: &mut dyn Write) {
        let _ = writeln!(out, "{}reportDeleteMsgsEvent: {}", MONITOR_LOG_PREFIX, event);
    }

    fn report_consumer_running_info(
        &self,
        table: &BTreeMap<String, ConsumerRunningInfo>,
        out: &mut dyn Write,
    ) {
        let Some(first) = table.values().next() else {
            return;
        };
        let group = first.properties.get("consumerGroup").map(|s| s.as_str()).unwrap_or("");
        // Java `analyzeSubscription`（一致性判定退化——包注）。
        if table.values().any(|info| info.properties != first.properties) {
            let _ = writeln!(
                out,
                "{}reportConsumerRunningInfo: ConsumerGroup: {}, Subscription different",
                MONITOR_LOG_NOTIFY, group
            );
        }
        // Java `analyzeProcessQueue` 逐 client（非空结果即 NOTIFY——包注）。
        for (client_id, info) in table {
            if info.properties != first.properties {
                let _ = writeln!(
                    out,
                    "{}reportConsumerRunningInfo: ConsumerGroup: {}, ClientId: {}, properties different",
                    MONITOR_LOG_NOTIFY, group, client_id
                );
            }
        }
    }

    fn end_round(&self, out: &mut dyn Write) {
        let _ = writeln!(out, "{}=========================================endRound", MONITOR_LOG_PREFIX);
    }
}

// ---------------------------------------------------------------------------
// MonitorService
// ---------------------------------------------------------------------------

/// Java `MQVersion.Version.V3_1_8_SNAPSHOT` 序数（`MQVersion.java:42-119` 共 63 变体，
/// 0 基 → 62；`reportConsumerRunningInfo` 的 `< V3_1_8_SNAPSHOT` 跳过判别用）。
pub const VERSION_V3_1_8_SNAPSHOT_ORDINAL: i32 = 62;

/// Java: `MonitorService`。
pub struct MonitorService {
    /// Java: `monitorConfig`。
    pub monitor_config: MonitorConfig,
    /// Java: `monitorListener`。
    pub listener: Box<dyn MonitorListener>,
    /// Java: `defaultMQAdminExt`（`instanceName()` + namesrv 装配）。
    pub admin: DefaultMQAdminExt,
    /// 调度器偏差：`start()` 是否已调用（`defaultMQAdminExt.start()` 同义）。
    pub started: bool,
}

impl MonitorService {
    /// Java: `new MonitorService(config, listener, rpcHook)`（hook 无 std 模型——包注）。
    pub fn new(monitor_config: MonitorConfig, listener: Box<dyn MonitorListener>) -> Self {
        Self { monitor_config, listener, admin: DefaultMQAdminExt::new(), started: false }
    }

    /// Java 私有 `instanceName()`：`"MonitorService_" + (millis + random + namesrv).hashCode()`。
    /// `String.hashCode`（`h = 31*h + c`，i32 回绕）逐字；随机数以 pid 替代（包注）。
    pub fn instance_name(namesrv_addr: &str, current_millis: i64, pid: u32) -> String {
        let raw = format!("{}{}{}", current_millis, pid, namesrv_addr);
        let mut h: i32 = 0;
        for c in raw.chars() {
            h = h.wrapping_mul(31).wrapping_add(c as i32);
        }
        format!("MonitorService_{}", h)
    }

    /// Java: `start()`（pull/admin/push 三启动；此处仅 admin——包注）。
    pub fn start(&mut self) -> crate::tools::admin::AdminResult<()> {
        self.admin.set_namesrv_addr(self.monitor_config.namesrv_addr.clone());
        self.admin.start()?;
        self.started = true;
        Ok(())
    }

    /// Java: `shutdown()`。
    pub fn shutdown(&mut self) {
        self.admin.shutdown();
        self.started = false;
    }

    /// 按 topic 切分 consumeStats（`MonitorService.reportUndoneMsgs` 内联分组段，
    /// `MonitorService.java`：`csByTopic`，`HashMap` → `BTreeMap` 确定性序）。
    pub fn split_stats_by_topic(stats: &ConsumeStats) -> BTreeMap<String, ConsumeStats> {
        let mut by_topic: BTreeMap<String, ConsumeStats> = BTreeMap::new();
        for (mq, ow) in &stats.offset_table {
            by_topic
                .entry(mq.topic.clone())
                .or_default()
                .offset_table
                .insert(mq.clone(), ow.clone());
        }
        by_topic
    }

    /// Java: `computeUndoneMsgs`（`MonitorService.java` 私有方法）：
    /// `total += diff>0 部分；singleMax = max(diff)`；delay 段经注入闭包
    ///（`max_offset(mq)` 对应 `pullConsumer.maxOffset`，`oldest_store_time(mq, maxOffset-1)`
    /// 对应 `pull(mq, "*", maxOffset-1, 1)` 的首条 `storeTimestamp`；缺席即跳过——包注）。
    pub fn compute_undone_msgs(
        undone: &mut UndoneMsgs,
        stats: &ConsumeStats,
        max_offset: &dyn Fn(&MessageQueue) -> i64,
        oldest_store_time: &dyn Fn(&MessageQueue, i64) -> Option<i64>,
    ) {
        let mut total = 0i64;
        let mut single_max = 0i64;
        let mut delay_max = 0i64;
        for (mq, ow) in &stats.offset_table {
            let diff = ow.broker_offset - ow.consumer_offset;
            if diff > single_max {
                single_max = diff;
            }
            if diff > 0 {
                total += diff;
            }
            if ow.last_timestamp > 0 {
                // Java: `maxOffset > 0` 守卫 + `pull` FOUND/三空分支（逐字）。
                let max = max_offset(mq);
                if max > 0 {
                    if let Some(store_ts) = oldest_store_time(mq, max - 1) {
                        let delay = store_ts - ow.last_timestamp;
                        if delay > delay_max {
                            delay_max = delay;
                        }
                    }
                }
            }
        }
        undone.undone_msgs_total = total;
        undone.undone_msgs_single_mq = single_max;
        undone.undone_msgs_delay_time_mills = delay_max;
    }

    /// Java: `reportUndoneMsgs(consumerGroup)`（`MonitorService.java` 私有方法；
    /// `ConsumerConnection` 取数后未使用——死取数门保留逐字，包注）。
    pub fn report_undone_msgs(&self, consumer_group: &str, out: &mut dyn Write) {
        let stats = match self.admin.examine_consume_stats(consumer_group) {
            Ok(s) => s,
            Err(_) => return,
        };
        // 死取数门（Java 取 `examineConsumerConnectionInfo` 失败即返，`cc` 后续未用——逐字）。
        if self.admin.examine_consumer_connection_info(consumer_group).is_err() {
            return;
        }
        for (topic, cs) in Self::split_stats_by_topic(&stats) {
            let mut undone = UndoneMsgs::default();
            undone.consumer_group = consumer_group.to_string();
            undone.topic = topic.clone();
            // 内存 admin `max_offset` 恒 0 → delay 段天然跳过（包注）。
            Self::compute_undone_msgs(
                &mut undone,
                &cs,
                &|mq| self.admin.max_offset(mq).unwrap_or(0),
                &|_, _| None,
            );
            self.listener.report_undone_msgs(&undone, out);
            self.report_failed_msgs(consumer_group, &topic, out);
        }
    }

    /// Java: `reportFailedMsgs` 空体（逐字保留）。
    pub fn report_failed_msgs(&self, _consumer_group: &str, _topic: &str, _out: &mut dyn Write) {}

    /// Java: `reportConsumerRunningInfo(consumerGroup)`（`MonitorService.java:244-266`，
    /// **声明 throws**——`examineConsumerConnectionInfo`（:246）在 try 外，失败向上
    /// 传播至 `doMonitorWork` 再至调度外壳；逐 client `getConsumerRunningInfo`
    /// try/catch 吞错（:264-266），`version < V3_1_8_SNAPSHOT` 跳过，非空才上报）。
    pub fn report_consumer_running_info(
        &self,
        consumer_group: &str,
        out: &mut dyn Write,
    ) -> Result<(), String> {
        let conn = self
            .admin
            .examine_consumer_connection_info(consumer_group)
            .map_err(|e| e.to_string())?;
        let mut table: BTreeMap<String, ConsumerRunningInfo> = BTreeMap::new();
        for c in &conn.connection_set {
            if c.version < VERSION_V3_1_8_SNAPSHOT_ORDINAL {
                continue;
            }
            // Java :264-266：单 client 失败吞错（空 catch）。
            if let Ok(info) = self.admin.get_consumer_running_info(consumer_group, &c.client_id, false) {
                table.insert(c.client_id.clone(), info);
            }
        }
        if !table.is_empty() {
            self.listener.report_consumer_running_info(&table, out);
        }
        Ok(())
    }

    /// Java: `doMonitorWork`（`MonitorService.java:168-194`，**声明 throws
    /// RemotingException/MQClientException/InterruptedException**）：`fetchAllTopicList`
    /// （:177）在 try 外，失败**传播且 `endRound` 不执行**（调用方
    /// `startScheduleTask` :163-165 catch 后 `log.error("doMonitorWork Exception", e)`）；
    /// `%RETRY%` 前缀 topic → 组名；逐组双上报各带独立 try/catch——
    /// `reportUndoneMsgs` 内部吞错（此处方法内已收敛），`reportConsumerRunningInfo`
    /// 失败**仅跳过该组**（:191-194 catch 注释掉的 log——逐字吞错）。
    /// 返回 `Err` 时 `end_round` 已跳过（Java 同形）。
    pub fn do_monitor_work(&self, out: &mut dyn Write) -> Result<(), String> {
        self.listener.begin_round(out);
        let topic_list = self
            .admin
            .fetch_all_topic_list()
            .map_err(|e| e.to_string())?;
        for topic in &topic_list.topic_list {
            if let Some(group) = topic.strip_prefix(RETRY_GROUP_TOPIC_PREFIX) {
                // Java :185-188：reportUndoneMsgs 自带 try/catch 吞错。
                self.report_undone_msgs(group, out);
                // Java :190-193：reportConsumerRunningInfo 抛出被组级 catch 吞掉，
                // 轮询继续——此处 Err 仅跳过本组。
                let _ = self.report_consumer_running_info(group, out);
            }
        }
        self.listener.end_round(out);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::mix_all::NAMESRV_ADDR_ENV;
    use crate::tools::admin::OffsetWrapper;

    // MonitorConfig 初值（MonitorConfig.java：roundInterval=60000；namesrv 取环境）。
    #[test]
    fn monitor_config_defaults() {
        let c = MonitorConfig::new();
        assert_eq!(c.round_interval(), 1000 * 60);
        assert_eq!(NAMESRV_ADDR_ENV, "NAMESRV_ADDR");
        let mut c2 = c.clone();
        c2.set_namesrv_addr("n");
        c2.set_round_interval(5);
        assert_eq!((c2.namesrv_addr(), c2.round_interval()), ("n", 5));
    }

    // 事件 toString 逐字（DeleteMsgsEvent/FailedMsgs/UndoneMsgs.java）。
    #[test]
    fn event_display_verbatim() {
        let mut u = UndoneMsgs::default();
        u.set_consumer_group("G");
        u.set_topic("T");
        assert_eq!(
            u.to_string(),
            "UndoneMsgs [consumerGroup=G, topic=T, undoneMsgsTotal=0, undoneMsgsSingleMQ=0, undoneMsgsDelayTimeMills=0]"
        );
        let mut f = FailedMsgs::default();
        f.set_consumer_group("G");
        f.set_topic("T");
        f.set_failed_msgs_total_recently(3);
        assert_eq!(f.to_string(), "FailedMsgs [consumerGroup=G, topic=T, failedMsgsTotalRecently=3]");
        let mut d = DeleteMsgsEvent::default();
        d.set_event_timestamp(9);
        assert_eq!(
            d.to_string(),
            "DeleteMsgsEvent [offsetMovedEvent=OffsetMovedEvent [consumerGroup=, messageQueue=MessageQueue [topic=, brokerName=, queueId=0], offsetRequest=0, offsetNew=0], eventTimestamp=9]"
        );
    }

    // 前缀/日志常量逐字（DefaultMonitorListener.java:29）。
    #[test]
    fn log_prefix_consts() {
        assert_eq!(MONITOR_LOG_PREFIX, "[MONITOR] ");
        assert_eq!(MONITOR_LOG_NOTIFY, "[MONITOR]  [NOTIFY] ");
    }

    // V3_1_8 序数推导（MQVersion.java:42-119，63 变体 → 62）。
    #[test]
    fn version_ordinal() {
        assert_eq!(VERSION_V3_1_8_SNAPSHOT_ORDINAL, 62);
    }

    // instanceName：hashCode 算法（"MonitorService_" 前缀 + i32 回绕）。
    #[test]
    fn instance_name_shape() {
        let n = MonitorService::instance_name("ns", 1_700_000_000_000, 42);
        assert!(n.starts_with("MonitorService_"));
        assert_eq!(n, MonitorService::instance_name("ns", 1_700_000_000_000, 42));
    }

    // computeUndoneMsgs：total/singleMax/delayMax（MonitorService.java 私有方法）。
    #[test]
    fn compute_undone() {
        let mq = |id: i32| MessageQueue { topic: "T".to_string(), broker_name: "b".to_string(), queue_id: id };
        let mut stats = ConsumeStats::default();
        stats.offset_table.insert(mq(0), OffsetWrapper { broker_offset: 10, consumer_offset: 4, last_timestamp: 100 });
        stats.offset_table.insert(mq(1), OffsetWrapper { broker_offset: 3, consumer_offset: 5, last_timestamp: 0 });
        let mut u = UndoneMsgs::default();
        MonitorService::compute_undone_msgs(
            &mut u,
            &stats,
            &|_| 0,
            &|_, _| Some(150),
        );
        // delay：max=0 → 守卫跳过（MonitorService.java maxOffset>0 分支）。
        assert_eq!((u.undone_msgs_total, u.undone_msgs_single_mq, u.undone_msgs_delay_time_mills), (6, 6, 0));
        let mut u2 = UndoneMsgs::default();
        MonitorService::compute_undone_msgs(
            &mut u2,
            &stats,
            &|_| 7,
            &|_, _| Some(150),
        );
        // last>0 的 mq(0)：delay=150-100=50；mq(1) last=0 跳过。
        assert_eq!(u2.undone_msgs_delay_time_mills, 50);
    }

    // splitStatsByTopic 按 topic 分组（BTreeMap 确定性序）。
    #[test]
    fn split_by_topic() {
        let mq = |t: &str| MessageQueue { topic: t.to_string(), broker_name: "b".to_string(), queue_id: 0 };
        let mut stats = ConsumeStats::default();
        stats.offset_table.insert(mq("T1"), OffsetWrapper { broker_offset: 1, consumer_offset: 0, last_timestamp: 0 });
        stats.offset_table.insert(mq("T2"), OffsetWrapper { broker_offset: 2, consumer_offset: 0, last_timestamp: 0 });
        let m = MonitorService::split_stats_by_topic(&stats);
        assert_eq!(m.len(), 2);
        assert!(m.contains_key("T1") && m.contains_key("T2"));
    }

    // doMonitorWork 单轮：begin/end 界碑 + RETRY 组上报（空 stats → 零 undone 行但界碑在）。
    #[test]
    fn monitor_round_markers() {
        let mut svc = MonitorService::new(MonitorConfig::new(), Box::new(DefaultMonitorListener));
        svc.start().unwrap();
        svc.admin.create_topic("%RETRY%G", "%RETRY%G", 1).unwrap();
        let mut out = Vec::new();
        svc.do_monitor_work(&mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("beginRound"));
        assert!(text.contains("endRound"));
        svc.shutdown();
    }

    // DefaultMonitorListener NOTIFY：properties 不一致 → Subscription different。
    #[test]
    fn listener_notify_on_diff() {
        let l = DefaultMonitorListener;
        let mut a = ConsumerRunningInfo::empty();
        a.properties.insert("consumerGroup".to_string(), "G".to_string());
        let mut b = ConsumerRunningInfo::empty();
        b.properties.insert("consumerGroup".to_string(), "G".to_string());
        b.properties.insert("x".to_string(), "1".to_string());
        let mut t = BTreeMap::new();
        t.insert("c1".to_string(), a);
        t.insert("c2".to_string(), b);
        let mut out = Vec::new();
        l.report_consumer_running_info(&t, &mut out);
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("Subscription different"));
        assert!(text.contains("ClientId: c2"));
    }

    // doMonitorWork `fetchAllTopicList` 失败（MonitorService.java:177 try 外）
    // → Err 传播且 `endRound` 不执行（调用方 catch，:163-165 同形）。
    // 未启动 admin：`require_started` 失败 → fetch_all_topic_list Err。
    #[test]
    fn monitor_round_error_skips_end_round() {
        use std::sync::{Arc, Mutex};
        let calls = Arc::new(Mutex::new(0usize));
        struct Counting(Arc<Mutex<usize>>, DefaultMonitorListener);
        impl MonitorListener for Counting {
            fn begin_round(&self, out: &mut dyn Write) {
                *self.0.lock().unwrap() += 1;
                self.1.begin_round(out);
            }
            fn report_undone_msgs(&self, u: &UndoneMsgs, out: &mut dyn Write) {
                self.1.report_undone_msgs(u, out);
            }
            fn report_failed_msgs(&self, f: &FailedMsgs, out: &mut dyn Write) {
                self.1.report_failed_msgs(f, out);
            }
            fn report_delete_msgs_event(&self, e: &DeleteMsgsEvent, out: &mut dyn Write) {
                self.1.report_delete_msgs_event(e, out);
            }
            fn report_consumer_running_info(
                &self,
                t: &BTreeMap<String, ConsumerRunningInfo>,
                out: &mut dyn Write,
            ) {
                self.1.report_consumer_running_info(t, out);
            }
            fn end_round(&self, out: &mut dyn Write) {
                *self.0.lock().unwrap() += 1;
                self.1.end_round(out);
            }
        }
        let counter = Arc::clone(&calls);
        let svc = MonitorService::new(
            MonitorConfig::new(),
            Box::new(Counting(counter, DefaultMonitorListener)),
        );
        let mut out = Vec::new();
        // 未启动 → fetch_all_topic_list Err → Err 传播。
        assert!(svc.do_monitor_work(&mut out).is_err());
        let total = *calls.lock().unwrap();
        assert_eq!(total % 2, 1, "beginRound 执行而 endRound 未执行（奇数即 endRound 缺席）");
        assert_eq!(total, 1, "且 beginRound 恰一次");
    }
}
