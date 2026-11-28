#![forbid(unsafe_code)]

//! Java: `logappender/src/main/java/org/apache/rocketmq/logappender/logback/RocketmqLogbackAppender.java`
//! 全文（tag `rocketmq-all-4.9.2`）。
//!
//! OUR DEVIATIONS（包注记三大项之外本文件特有）：
//! - `AppenderBase<ILoggingEvent>` 的过滤链/`isStarted` 前置门 → `filter` +
//!   `started` 字段，`append` 内统一先行（Java `append :67` 本体仅查 `isStarted`）；
//! - `addStatus(ErrorStatus)` / `addError`（`:89-95/:100/:122`）→ `SysLogger` +
//!   `last_error`（发射点上移至调用方，逐门恰一次）；
//! - `pst`（`LoggingEventPreSerializationTransformer`，`:61`）略
//!   （只走 `layout.doLayout` 文本——见包注记）；
//! - `checkEntryConditions` 只查 `topic`（`:130-142`，与 log4j 的 topic+tag
//!   不对称逐字保留）；`getInstance` 抛错分支（`:97-101`）在进程内形态不可达；
//! - `stop :111` 的 `synchronized` → `&mut self` 独占。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::DefaultMQProducer;
use crate::logging::layout::Layout;
use crate::logging::level::Level;
use crate::logging::logging_event::LoggingEvent;
use crate::logging::sys_logger::SysLogger;

use super::producer_instance::{LOGBACK_APPENDER, ProducerInstance};
use super::{EventFilter, LoggingAppender};

/// Java: `RocketmqLogbackAppender`（`:32`）。
pub struct RocketmqLogbackAppender {
    name: Option<String>,
    tag: Option<String>,
    topic: Option<String>,
    name_server_address: String,
    producer_group: String,
    producer: Option<Arc<DefaultMQProducer>>,
    layout: Option<Box<dyn Layout>>,
    threshold: Option<Level>,
    filter: Option<EventFilter>,
    started: bool,
    last_error: Option<String>,
}

impl RocketmqLogbackAppender {
    /// 空构造（Java 无显式构造，缺省构造等价）。
    pub fn new() -> Self {
        Self {
            name: None,
            tag: None,
            topic: None,
            name_server_address: String::new(),
            producer_group: String::new(),
            producer: None,
            layout: None,
            threshold: None,
            filter: None,
            started: false,
            last_error: None,
        }
    }

    /// Java: `start`（`:86-106`）——`broker` 显式入参（偏离见包注记）。
    pub fn start(&mut self, broker: &Arc<InProcessBroker>) {
        // Java `:87`（`int errors = 0;`）。
        let mut errors = 0;
        // Java `:89-95`（无布局 → `ErrorStatus`，`errors++`）。
        if self.layout.is_none() {
            self.report(&format!(
                "No layout set for the RocketmqLogbackAppender named \"{}\".",
                self.name.as_deref().unwrap_or("")
            ));
            errors += 1;
        }
        // Java `:94`（`errors > 0 || !checkEntryConditions()` 短路：布局缺席
        // `errors > 0` 即返，不再评估入口门，故不双报 `No topic`）。
        if errors > 0 {
            return;
        }
        if !self.check_entry_conditions() {
            let name = self.name.as_deref().unwrap_or("").to_string();
            let fail = self.entry_fail().unwrap_or("No topic");
            self.report(&format!(
                "{fail} for RocketmqLogbackAppender named [{name}]."
            ));
            return;
        }
        // Java `:99-103`（`getInstance`；抛错分支不可达——见文件注记）。
        let addr = self.name_server_address.clone();
        let group = self.producer_group.clone();
        let producer = ProducerInstance::get_producer_instance()
            .lock()
            .unwrap()
            .get_instance(broker, &addr, &group);
        // Java `:104-106`（`producer != null → super.start()`）。
        self.producer = Some(producer);
        self.started = true;
    }

    /// Java: `append`（`:67-83`）统一入口（另见 [`LoggingAppender::append`]）。
    pub fn append(&mut self, event: &LoggingEvent) {
        self.append_inner(event);
    }

    fn append_inner(&mut self, event: &LoggingEvent) {
        // Java `:68-70`（`!isStarted → return`）。
        if !self.started {
            return;
        }
        if !self.passes_gates(event) {
            return;
        }
        // Java `:71`（`layout.doLayout(event)` + `getBytes()` 平台缺省编码，
        // 本树恒 UTF-8（`as_bytes`）——见包注记；`start` 已保证布局存在，此处
        // 防御性记错返回）。
        let log_str = match &self.layout {
            Some(layout) => layout.format(event),
            None => {
                self.report("No layout set for RocketmqLogbackAppender");
                return;
            }
        };
        let producer = match &self.producer {
            Some(p) => Arc::clone(p),
            None => return,
        };
        let topic = match &self.topic {
            Some(t) => t.clone(),
            None => {
                self.report("No topic set for RocketmqLogbackAppender");
                return;
            }
        };
        let tag = self.tag.clone();
        // Java `:72-82`（`new Message` + `APPENDER_TYPE` + `sendOneway`；
        // `addError` 文面逐字，末附 `SendError` 调试串）。
        if let Err(e) = ProducerInstance::send_with_producer(
            &producer,
            &topic,
            tag.as_deref(),
            LOGBACK_APPENDER,
            log_str.as_bytes(),
        ) {
            let name = self.name.as_deref().unwrap_or("");
            self.report(&format!(
                "Could not send message in RocketmqLogbackAppender [{name}]. Message is : {log_str} ({e:?})",
            ));
        }
    }

    /// Java: `stop`（`:111-128`）。
    pub fn stop(&mut self) {
        // Java `:112-114`（`if (!this.started) return;`）。
        if !self.started {
            return;
        }
        // Java `:116`（`this.started = false;`）。
        self.started = false;
        let addr = self.name_server_address.clone();
        let group = self.producer_group.clone();
        ProducerInstance::get_producer_instance()
            .lock()
            .unwrap()
            .remove_and_close(&addr, &group);
        // Java `:127`（Help garbage collection）。
        self.producer = None;
    }

    /// Java: `checkEntryConditions`（`:130-142`；只查 `topic`，逐字）。
    fn entry_fail(&self) -> Option<&'static str> {
        if self.topic.is_none() {
            Some("No topic")
        } else {
            None
        }
    }

    /// 级别/filter 门（OUR DEVIATIONS #1；`None` = 未设，全过）。
    fn passes_gates(&self, event: &LoggingEvent) -> bool {
        if let Some(threshold) = &self.threshold {
            if !event.level().is_greater_or_equal(threshold) {
                return false;
            }
        }
        if let Some(filter) = &self.filter {
            if !filter(event) {
                return false;
            }
        }
        true
    }

    fn report(&mut self, message: &str) {
        self.last_error = Some(message.to_string());
        SysLogger::error(message);
    }

    /// Java: `getLayout`（`:145-147`）——返回布局对象借用（`setLayout :152` 对应面）。
    pub fn get_layout(&self) -> Option<&dyn Layout> {
        self.layout.as_deref()
    }

    /// Java: `setLayout`（`:152-154`）。
    pub fn set_layout(&mut self, layout: Box<dyn Layout>) {
        self.layout = Some(layout);
    }

    /// Java: `getTag`（`:156-158`）。
    pub fn tag(&self) -> Option<&str> {
        self.tag.as_deref()
    }

    /// Java: `setTag`（`:160-162`）。
    pub fn set_tag(&mut self, tag: &str) {
        self.tag = Some(tag.to_string());
    }

    /// Java: `getTopic`（`:164-166`）。
    pub fn topic(&self) -> Option<&str> {
        self.topic.as_deref()
    }

    /// Java: `setTopic`（`:168-170`）。
    pub fn set_topic(&mut self, topic: &str) {
        self.topic = Some(topic.to_string());
    }

    /// Java: `setNameServerAddress`（`:172-174`；仅单例 key 分量——见包注记）。
    pub fn set_name_server_address(&mut self, name_server_address: &str) {
        self.name_server_address = name_server_address.to_string();
    }

    /// Java: `setProducerGroup`（`:176-178`）。
    pub fn set_producer_group(&mut self, producer_group: &str) {
        self.producer_group = producer_group.to_string();
    }

    /// 附名（Java `AppenderBase.name`）。
    pub fn set_name(&mut self, name: &str) {
        self.name = Some(name.to_string());
    }

    /// 启动态观测（Java `isStarted`）。
    pub fn is_started(&self) -> bool {
        self.started
    }

    /// 阈值门（`ThresholdFilter` 投影；`None` = 未设）。
    pub fn set_threshold(&mut self, threshold: Option<Level>) {
        self.threshold = threshold;
    }

    /// 自定义过滤门（`None` = 全收）。
    pub fn set_filter(&mut self, filter: Option<EventFilter>) {
        self.filter = filter;
    }
}

impl Default for RocketmqLogbackAppender {
    fn default() -> Self {
        Self::new()
    }
}

impl LoggingAppender for RocketmqLogbackAppender {
    fn append(&mut self, event: &LoggingEvent) {
        self.append_inner(event);
    }

    fn check_entry_conditions(&self) -> bool {
        self.entry_fail().is_none()
    }

    fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    fn is_ready(&self) -> bool {
        self.started && self.producer.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;
    use crate::logging::layout::SimpleLayout;
    use crate::logging::level::Level;
    use crate::logging::logging_event::LoggingEvent;

    fn drain(broker: &InProcessBroker, topic: &str) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message(topic, queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                for m in &pulled.msg_found_list {
                    out.push(m.message.body.clone());
                }
            }
        }
        out
    }

    #[test]
    fn logback_start_and_append_reachable() {
        // Java `start :86` + `append :67` + `stop :111`，真仓跑通。
        let (broker, dir) = crate::example::test_broker("logappender-logback", 4);
        let topic = "LogappenderLogback";
        let mut appender = RocketmqLogbackAppender::new();
        appender.set_name("logback-test");
        appender.set_topic(topic);
        appender.set_tag("LogbackTag");
        appender.set_name_server_address("logappender-logback");
        appender.set_producer_group("logappender-logback-group");
        appender.set_layout(Box::new(SimpleLayout));
        assert_eq!(
            appender.get_layout().map(|l| l.kind()),
            Some("SimpleLayout")
        );
        appender.start(&broker);
        assert!(appender.is_started());
        assert!(appender.check_entry_conditions());
        assert!(appender.is_ready());
        let event = LoggingEvent::now("fqn", "test", Level::WARN, "hello logback", None);
        LoggingAppender::append(&mut appender, &event);
        // 只断言可达/可拉回（不计时）。
        let bodies = drain(&broker, topic);
        assert!(
            bodies
                .iter()
                .any(|b| String::from_utf8_lossy(b).contains("hello logback")),
            "logback append 消息应可拉回"
        );
        // `stop` 后门禁：再次 `append` 不再落盘（Java `:68-70`）。
        appender.stop();
        assert!(!appender.is_started());
        appender.append(&LoggingEvent::now("fqn", "test", Level::WARN, "hello again", None));
        assert_eq!(drain(&broker, topic).len(), bodies.len());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn logback_start_requires_layout_and_topic() {
        // Java `start :88-98` 门面（无仓，不断言耗时，只断言门禁）。
        let (broker, dir) = crate::example::test_broker("logappender-logback-gate", 1);
        // 无布局 → 不启动，且仅记布局错（Java `:94` 短路，不双报 `No topic`）。
        let mut no_layout = RocketmqLogbackAppender::new();
        no_layout.set_topic("t");
        no_layout.start(&broker);
        assert!(!no_layout.is_started());
        assert_eq!(
            no_layout.last_error(),
            Some("No layout set for the RocketmqLogbackAppender named \"\".")
        );
        // 有布局但无 topic → 不启动（Java `:130-142` 只查 topic）。
        let mut no_topic = RocketmqLogbackAppender::new();
        no_topic.set_layout(Box::new(SimpleLayout));
        no_topic.start(&broker);
        assert!(!no_topic.is_started());
        assert!(!no_topic.check_entry_conditions());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
