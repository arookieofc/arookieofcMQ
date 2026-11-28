#![forbid(unsafe_code)]

//! Java: `logappender/src/main/java/org/apache/rocketmq/logappender/log4j/RocketmqLog4jAppender.java`
//! 全文（tag `rocketmq-all-4.9.2`）。
//!
//! OUR DEVIATIONS（包注记三大项之外本文件特有）：
//! - `AppenderSkeleton` 的阈值/`doAppend` closed 前置门 → `threshold` +
//!   `closed` 字段，`append` 内统一先行（Java `append :77` 本体无门，门在框架）；
//! - `LogLog` / `errorHandler.error(msg, e, GENERIC_FAILURE)`（`:70/:89-93/:104/:129`）
//!   → `SysLogger` + `last_error`（发射点上移至调用方，逐门恰一次）；
//! - `locationInfo :80-82` 的 `getLocationInformation()` 为 no-op
//!   （`LoggingEvent` 构造期已快照 `thread_name`，语义等价）；
//! - `getInstance` 抛错分支（`:67-71`）在进程内形态不可达（`start` 幂等无错）；
//! - `close :118` 的 `synchronized` → `&mut self` 独占。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::DefaultMQProducer;
use crate::logging::layout::Layout;
use crate::logging::level::Level;
use crate::logging::logging_event::LoggingEvent;
use crate::logging::sys_logger::SysLogger;

use super::producer_instance::{LOG4J_APPENDER, ProducerInstance};
use super::{EventFilter, LoggingAppender};

/// Java: `RocketmqLog4jAppender`（`:30`）。
pub struct RocketmqLog4jAppender {
    name: Option<String>,
    topic: Option<String>,
    tag: Option<String>,
    location_info: bool,
    name_server_address: String,
    producer_group: String,
    producer: Option<Arc<DefaultMQProducer>>,
    layout: Option<Box<dyn Layout>>,
    threshold: Option<Level>,
    filter: Option<EventFilter>,
    closed: bool,
    last_error: Option<String>,
}

impl RocketmqLog4jAppender {
    /// Java: 空构造（`:59-60`）。
    pub fn new() -> Self {
        Self {
            name: None,
            topic: None,
            tag: None,
            location_info: false,
            name_server_address: String::new(),
            producer_group: String::new(),
            producer: None,
            layout: None,
            threshold: None,
            filter: None,
            closed: false,
            last_error: None,
        }
    }

    /// Java: `activateOptions`（`:62-72`）——`broker` 显式入参（偏离见包注记）。
    pub fn activate_options(&mut self, broker: &Arc<InProcessBroker>) {
        SysLogger::debug("Getting initial context.");
        // Java `checkEntryConditions :98-113`（`topic → "No topic"`、否则
        // `tag → "No tag"` 的 `else-if` 逐字，发射点 `:108` 同形）。
        if !self.check_entry_conditions() {
            let name = self.name.as_deref().unwrap_or("");
            let fail = self.entry_fail().unwrap_or("No topic");
            self.report(&format!("{fail} for RocketmqLog4jAppender named [{name}]."));
            return;
        }
        let addr = self.name_server_address.clone();
        let group = self.producer_group.clone();
        let producer = ProducerInstance::get_producer_instance()
            .lock()
            .unwrap()
            .get_instance(broker, &addr, &group);
        self.producer = Some(producer);
    }

    /// Java: `append`（`:77-95`）统一入口（另见 [`LoggingAppender::append`]）。
    pub fn append(&mut self, event: &LoggingEvent) {
        self.append_inner(event);
    }

    fn append_inner(&mut self, event: &LoggingEvent) {
        // Java `AppenderSkeleton.doAppend` 前置门（框架侧）：已关闭不再投递。
        if self.closed {
            return;
        }
        if !self.passes_gates(event) {
            return;
        }
        // Java `:78-80`（`null == producer → return`）。
        let producer = match &self.producer {
            Some(p) => Arc::clone(p),
            None => return,
        };
        if self.location_info {
            // no-op：见文件注记（Java `:80-82`）。
        }
        // Java `:84`（`layout.format(event).getBytes()` 取平台缺省字符集编码，
        // 本树恒 UTF-8（`into_bytes`），非 UTF-8 平台字节不等（故意不仿平台字符集——
        // 见包注记）；布局缺席 Java 为 NPE，此处记错返回）。
        let data = match &self.layout {
            Some(layout) => layout.format(event).into_bytes(),
            None => {
                self.report("No layout set for RocketmqLog4jAppender");
                return;
            }
        };
        // Java `:84-88`（`new Message(topic, tag, data)` + `APPENDER_TYPE`）。
        let topic = match &self.topic {
            Some(t) => t.clone(),
            None => {
                self.report("No topic set for RocketmqLog4jAppender");
                return;
            }
        };
        let tag = self.tag.clone();
        // Java `:88-94`（`sendOneway` + `errorHandler`；`:92` 的 `new String(data)`
        // 取平台缺省字符集解码，本树恒 UTF-8（`from_utf8_lossy`）——见包注记）。
        if let Err(e) = ProducerInstance::send_with_producer(
            &producer,
            &topic,
            tag.as_deref(),
            LOG4J_APPENDER,
            &data,
        ) {
            let name = self.name.as_deref().unwrap_or("");
            self.report(&format!(
                "Could not send message in RocketmqLog4jAppender [{name}].Message is :{} ({e:?})",
                String::from_utf8_lossy(&data),
            ));
        }
    }

    /// Java: `checkEntryConditions`（`:98-113`；`topic`→`"No topic"`、
    /// 否则 `tag`→`"No tag"` 的 `else-if` 逐字）。
    fn entry_fail(&self) -> Option<&'static str> {
        if self.topic.is_none() {
            Some("No topic")
        } else if self.tag.is_none() {
            Some("No tag")
        } else {
            None
        }
    }

    /// Java: `close`（`:118-134`）。
    pub fn close(&mut self) {
        // Java `:121-123`（`if (this.closed) return;`）。
        if self.closed {
            return;
        }
        SysLogger::debug(&format!(
            "Closing RocketmqLog4jAppender [{}].",
            self.name.as_deref().unwrap_or("")
        ));
        self.closed = true;
        let addr = self.name_server_address.clone();
        let group = self.producer_group.clone();
        ProducerInstance::get_producer_instance()
            .lock()
            .unwrap()
            .remove_and_close(&addr, &group);
        // Java `:133`（Help garbage collection）。
        self.producer = None;
    }

    /// Java: `requiresLayout`（`:136-138`）恒 `true`。
    pub fn requires_layout() -> bool {
        true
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

    /// Java: `getTopic`（`:140-142`）。
    pub fn topic(&self) -> Option<&str> {
        self.topic.as_deref()
    }

    /// Java: `setTopic`（`:144-146`）。
    pub fn set_topic(&mut self, topic: &str) {
        self.topic = Some(topic.to_string());
    }

    /// Java: `getTag`（`:148-150`）。
    pub fn tag(&self) -> Option<&str> {
        self.tag.as_deref()
    }

    /// Java: `setTag`（`:152-154`）。
    pub fn set_tag(&mut self, tag: &str) {
        self.tag = Some(tag.to_string());
    }

    /// Java: `isLocationInfo`（`:161-163`）。
    pub fn is_location_info(&self) -> bool {
        self.location_info
    }

    /// Java: `setLocationInfo`（`:170-172`）。
    pub fn set_location_info(&mut self, location_info: bool) {
        self.location_info = location_info;
    }

    /// Java: `getProducer`（`:178-180`，`protected` → `pub`，仅 `activateOptions`
    /// 后有效同 Java 注记）。
    pub fn get_producer(&self) -> Option<Arc<DefaultMQProducer>> {
        self.producer.as_ref().map(Arc::clone)
    }

    /// Java: `setNameServerAddress`（`:182-184`；仅单例 key 分量——见包注记）。
    pub fn set_name_server_address(&mut self, name_server_address: &str) {
        self.name_server_address = name_server_address.to_string();
    }

    /// Java: `setProducerGroup`（`:186-188`）。
    pub fn set_producer_group(&mut self, producer_group: &str) {
        self.producer_group = producer_group.to_string();
    }

    /// 附名（Java `AppenderSkeleton.name`）。
    pub fn set_name(&mut self, name: &str) {
        self.name = Some(name.to_string());
    }

    /// 布局（Java `setLayout`，`AppenderSkeleton` 面）。
    pub fn set_layout(&mut self, layout: Box<dyn Layout>) {
        self.layout = Some(layout);
    }

    /// 布局对象（log4j `AppenderSkeleton#getLayout` 面；`setLayout` 对应面）。
    pub fn get_layout(&self) -> Option<&dyn Layout> {
        self.layout.as_deref()
    }

    /// 阈值门（Java `AppenderSkeleton.threshold` 投影；`None` = 未设）。
    pub fn set_threshold(&mut self, threshold: Option<Level>) {
        self.threshold = threshold;
    }

    /// 自定义过滤门（`None` = 全收）。
    pub fn set_filter(&mut self, filter: Option<EventFilter>) {
        self.filter = filter;
    }

    /// 关闭态观测（`closed`，Java `:39` 对应面）。
    pub fn is_closed(&self) -> bool {
        self.closed
    }
}

impl Default for RocketmqLog4jAppender {
    fn default() -> Self {
        Self::new()
    }
}

impl LoggingAppender for RocketmqLog4jAppender {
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
        self.producer.is_some()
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
    fn log4j_append_reaches_broker_and_close_gates() {
        // Java `activateOptions :62` + `append :77` + `close :118`，真仓跑通。
        let (broker, dir) = crate::example::test_broker("logappender-log4j", 4);
        let topic = "LogappenderLog4j";
        let mut appender = RocketmqLog4jAppender::new();
        assert!(RocketmqLog4jAppender::requires_layout());
        appender.set_name("log4j-test");
        appender.set_topic(topic);
        appender.set_tag("Log4jTag");
        appender.set_name_server_address("logappender-log4j");
        appender.set_producer_group("logappender-log4j-group");
        appender.set_layout(Box::new(SimpleLayout));
        appender.set_location_info(true);
        assert!(appender.check_entry_conditions());
        appender.activate_options(&broker);
        assert!(appender.is_ready());
        assert!(appender.get_producer().is_some());
        let event = LoggingEvent::now("fqn", "test", Level::ERROR, "hello log4j", None);
        LoggingAppender::append(&mut appender, &event);
        // 只断言可达/可拉回（不计时）。
        let bodies = drain(&broker, topic);
        assert!(
            bodies
                .iter()
                .any(|b| String::from_utf8_lossy(b).contains("hello log4j")),
            "log4j append 消息应可拉回"
        );
        // `close` 后门禁：再次 `append` 不再落盘（Java `doAppend` 前置门）。
        appender.close();
        assert!(appender.is_closed());
        let after = LoggingEvent::now("fqn", "test", Level::ERROR, "hello log4j again", None);
        appender.append(&after);
        assert_eq!(drain(&broker, topic).len(), bodies.len());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn log4j_entry_failure_text_per_gate() {
        // Java `checkEntryConditions :98-113`：逐门 `No topic`/`No tag` + 附名。
        let (broker, dir) = crate::example::test_broker("logappender-log4j-gate-text", 1);
        let mut no_topic = RocketmqLog4jAppender::new();
        no_topic.set_tag("T");
        no_topic.activate_options(&broker);
        assert!(!no_topic.is_ready());
        assert_eq!(
            no_topic.last_error(),
            Some("No topic for RocketmqLog4jAppender named [].")
        );
        let mut no_tag = RocketmqLog4jAppender::new();
        no_tag.set_topic("t");
        no_tag.activate_options(&broker);
        assert!(!no_tag.is_ready());
        assert_eq!(
            no_tag.last_error(),
            Some("No tag for RocketmqLog4jAppender named [].")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn log4j_utf8_bytes_pinned() {
        // 字符集偏离钉：Java `:84` 平台缺省编码，本树恒 UTF-8。
        let (broker, dir) = crate::example::test_broker("logappender-log4j-utf8", 4);
        let topic = "LogappenderLog4jUtf8";
        let mut appender = RocketmqLog4jAppender::new();
        appender.set_topic(topic);
        appender.set_tag("Utf8Tag");
        appender.set_name_server_address("logappender-log4j-utf8");
        appender.set_producer_group("logappender-log4j-utf8-group");
        appender.set_layout(Box::new(SimpleLayout));
        appender.activate_options(&broker);
        let msg = "hello utf8";
        appender.append(&LoggingEvent::now("fqn", "test", Level::ERROR, msg, None));
        let bodies = drain(&broker, topic);
        assert_eq!(bodies.len(), 1);
        assert!(
            bodies[0]
                .windows(msg.as_bytes().len())
                .any(|w| w == msg.as_bytes()),
            "UTF-8 字节应原样落盘"
        );
        appender.close();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn log4j_threshold_gate_drops_below_level() {
        // 级别门：`DEBUG < WARN` 丢弃，`ERROR >= WARN` 放行。
        let (broker, dir) = crate::example::test_broker("logappender-log4j-gate", 4);
        let topic = "LogappenderLog4jGate";
        let mut appender = RocketmqLog4jAppender::new();
        appender.set_topic(topic);
        appender.set_tag("GateTag");
        appender.set_name_server_address("logappender-log4j-gate");
        appender.set_producer_group("logappender-log4j-gate-group");
        appender.set_layout(Box::new(SimpleLayout));
        appender.set_threshold(Some(Level::WARN));
        appender.activate_options(&broker);
        appender.append(&LoggingEvent::now("fqn", "test", Level::DEBUG, "dropped", None));
        assert!(drain(&broker, topic).is_empty());
        appender.append(&LoggingEvent::now("fqn", "test", Level::ERROR, "kept", None));
        assert_eq!(drain(&broker, topic).len(), 1);
        appender.close();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
