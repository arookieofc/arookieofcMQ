#![forbid(unsafe_code)]

//! Java: `logappender/src/main/java/org/apache/rocketmq/logappender/log4j2/RocketmqLog4j2Appender.java`
//! 全文（tag `rocketmq-all-4.9.2`）。
//!
//! OUR DEVIATIONS（包注记三大项之外本文件特有）：
//! - `@Plugin` / `@PluginBuilderAttribute` 注解装配 → [`Builder`]（set 链同名，
//!   `build :221` 前校验 `@Required` 的 `name :152` / `topic :174`，缺失回 `Err`
//!   携带 Java 原文）；
//! - 构造体内直连（`:73-93`）→ `build(broker)` 内 `get_instance`（`broker`
//!   显式入参——见包注记），`catch (Exception e)`（`:84-92`）在进程内形态不可达；
//! - `SerializedLayout.createLayout()` 缺省（`:177`）→ 私有 `SerializedLayout`
//!   等价值（稳定结构化文本字节；Java 为 Java 序列化字节，字节不等——见包注记）；
//! - `stop(timeout, TimeUnit)`（`:120-135`）→ `stop(&mut self) -> bool`
//!   （超時无可等待之物，恒同步完成 `true`；`producer` 字段不清零——
//!   Java `:120-135` 亦不置空，`append :96-99` 停后仍投递——见包注记）；
//! - `ErrorHandler` 缺席分支（`:86/:101` 的 `handler != null`）→ `SysLogger` +
//!   `last_error` 恒记录；`ignoreExceptions` 存而无抛（Rust 无异常通道）。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::DefaultMQProducer;
use crate::logging::layout::Layout;
use crate::logging::level::Level;
use crate::logging::logging_event::LoggingEvent;
use crate::logging::sys_logger::SysLogger;

use super::producer_instance::{LOG4J2_APPENDER, ProducerInstance};
use super::{EventFilter, LoggingAppender};

/// Java: `RocketmqLog4j2Appender`（`:46`）。
pub struct RocketmqLog4j2Appender {
    name: Option<String>,
    filter: Option<EventFilter>,
    layout: Option<Box<dyn Layout>>,
    ignore_exceptions: bool,
    name_server_address: String,
    producer_group: String,
    topic: Option<String>,
    tag: Option<String>,
    producer: Option<Arc<DefaultMQProducer>>,
    threshold: Option<Level>,
    started: bool,
    last_error: Option<String>,
}

impl RocketmqLog4j2Appender {
    /// Java: `newBuilder`（`:141-143`）。
    pub fn new_builder() -> Builder {
        Builder::new()
    }

    /// Java: `append`（`:96-114`）统一入口（另见 [`LoggingAppender::append`]）。
    pub fn append(&mut self, event: &LoggingEvent) {
        self.append_inner(event);
    }

    fn append_inner(&mut self, event: &LoggingEvent) {
        // Java `append :96-99` 仅查 `null == producer`，无 `isStarted` 门
        //（`stop :120-135` 亦不置空字段，停后仍投递；`started` 仅 `is_started` 观测）。
        if !self.passes_gates(event) {
            return;
        }
        // Java `:97-99`（`null == producer → return`）。
        let producer = match &self.producer {
            Some(p) => Arc::clone(p),
            None => return,
        };
        // Java `:100`（`getLayout().toByteArray(event)`；`Builder :177` 缺省
        // `SerializedLayout` 故正常恒有布局，`None` 分支仅防御性记错返回——见包注记）。
        let data = match &self.layout {
            Some(layout) => layout.format(event).into_bytes(),
            None => {
                self.report("No layout set for RocketmqLog4j2Appender");
                return;
            }
        };
        let topic = match &self.topic {
            Some(t) => t.clone(),
            None => {
                self.report("No topic set for RocketmqLog4j2Appender");
                return;
            }
        };
        let tag = self.tag.clone();
        // Java `:101-112`（`new Message` + `APPENDER_TYPE` + `sendOneway`；
        // `handler.error` 文面逐字，末附 `SendError` 调试串）。
        if let Err(e) = ProducerInstance::send_with_producer(
            &producer,
            &topic,
            tag.as_deref(),
            LOG4J2_APPENDER,
            &data,
        ) {
            let name = self.name.as_deref().unwrap_or("");
            self.report(&format!(
                "Could not send message in RocketmqLog4j2Appender [{name}].Message is : {} ({e:?})",
                String::from_utf8_lossy(&data),
            ));
        }
    }

    /// Java: `stop`（`:120-135`，`timeout/TimeUnit` 已略——见包注记）。
    pub fn stop(&mut self) -> bool {
        // Java `:121`（`setStopping`）→ 直接进入清理（无中间态可观测）。
        let addr = self.name_server_address.clone();
        let group = self.producer_group.clone();
        ProducerInstance::get_producer_instance()
            .lock()
            .unwrap()
            .remove_and_close(&addr, &group);
        // Java `:132-133`（`super.stop` 恒同步完成 + `setStopped`）；
        // 注意 Java 不置空 `producer` 字段（构造 `:73-93` 持有），故停后
        // `append :96-99`（仅 `null == producer` 门）仍投递，此处逐字保留。
        self.started = false;
        true
    }

    /// 必填判定（Java `@Required`：`name :152` / `topic :174`）。
    fn entry_fail(&self) -> Option<&'static str> {
        if self.name.is_none() {
            Some("name")
        } else if self.topic.is_none() {
            Some("topic")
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

    /// 附名观测（Java 构造 `name`）。
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// 布局对象（log4j2 `AbstractAppender#getLayout` 面；`set_layout` 对应面）。
    pub fn get_layout(&self) -> Option<&dyn Layout> {
        self.layout.as_deref()
    }

    /// Java 构造 `ignoreExceptions` 观测（存而无抛——见文件注记）。
    pub fn ignore_exceptions(&self) -> bool {
        self.ignore_exceptions
    }

    /// 启动态观测（Java `isStarted` 投影）。
    pub fn is_started(&self) -> bool {
        self.started
    }

    /// 阈值门（Java `LoggerConfig` 级别面投影；`None` = 未设）。
    pub fn set_threshold(&mut self, threshold: Option<Level>) {
        self.threshold = threshold;
    }
}

impl LoggingAppender for RocketmqLog4j2Appender {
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

/// Java `SerializedLayout`（`Builder :177` 缺省布局）的 std-only 等价值：
/// Java 发射 `LogEvent` 的 Java 序列化字节；Rust 无 Java 序列化通道，
/// 此处发射稳定结构化文本（UTF-8），字节不等但“缺省即有布局”语义等价。
#[derive(Debug, Clone, Copy, Default)]
struct SerializedLayout;

impl Layout for SerializedLayout {
    fn format(&self, event: &LoggingEvent) -> String {
        format!(
            "{}|{}|{}|{}",
            event.level(),
            event.logger_name(),
            event.thread_name(),
            event.message(),
        )
    }

    fn ignores_throwable(&self) -> bool {
        false
    }

    fn kind(&self) -> &'static str {
        "SerializedLayout"
    }
}

/// Java: `Builder`（`:148-226`；`implements ...Builder<RocketmqLog4j2Appender>`）。
#[derive(Default)]
pub struct Builder {
    name: Option<String>,
    layout: Option<Box<dyn Layout>>,
    filter: Option<EventFilter>,
    ignore_exceptions: bool,
    tag: Option<String>,
    topic: Option<String>,
    name_server_address: String,
    producer_group: String,
    threshold: Option<Level>,
}

impl Builder {
    /// Java: 私有 `Builder()`（`:176-179`；`layout` 缺省
    /// `SerializedLayout.createLayout()`（`:177`）→ [`SerializedLayout`]，
    /// `ignoreExceptions=true` 逐字——见文件注记）。
    fn new() -> Self {
        Self {
            layout: Some(Box::new(SerializedLayout)),
            ignore_exceptions: true,
            ..Default::default()
        }
    }

    /// Java: `setName`（`:181-184`）。
    pub fn set_name(mut self, name: &str) -> Self {
        self.name = Some(name.to_string());
        self
    }

    /// Java: `setLayout`（`:186-189`）。
    pub fn set_layout(mut self, layout: Box<dyn Layout>) -> Self {
        self.layout = Some(layout);
        self
    }

    /// Java: `setFilter`（`:191-194`）。
    pub fn set_filter(mut self, filter: EventFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Java: `setIgnoreExceptions`（`:196-199`）。
    pub fn set_ignore_exceptions(mut self, ignore_exceptions: bool) -> Self {
        self.ignore_exceptions = ignore_exceptions;
        self
    }

    /// Java: `setTag`（`:201-204`）。
    pub fn set_tag(mut self, tag: &str) -> Self {
        self.tag = Some(tag.to_string());
        self
    }

    /// Java: `setTopic`（`:206-209`）。
    pub fn set_topic(mut self, topic: &str) -> Self {
        self.topic = Some(topic.to_string());
        self
    }

    /// Java: `setNameServerAddress`（`:211-214`；仅单例 key 分量——见包注记）。
    pub fn set_name_server_address(mut self, name_server_address: &str) -> Self {
        self.name_server_address = name_server_address.to_string();
        self
    }

    /// Java: `setProducerGroup`（`:216-219`）。
    pub fn set_producer_group(mut self, producer_group: &str) -> Self {
        self.producer_group = producer_group.to_string();
        self
    }

    /// 阈值门（Java `LoggerConfig` 级别面投影；`None` = 未设）。
    pub fn set_threshold(mut self, threshold: Option<Level>) -> Self {
        self.threshold = threshold;
        self
    }

    /// Java: `build`（`:221-224`）+ 构造体（`:73-93`）；必填校验对齐
    /// `@Required` 原文（`name :152` / `topic :174`）。`broker` 显式入参
    /// （偏离见包注记）。
    pub fn build(self, broker: &Arc<InProcessBroker>) -> Result<RocketmqLog4j2Appender, String> {
        let name = self.name.clone().ok_or_else(|| {
            "A name for the RocketmqLog4j2Appender must be specified".to_string()
        })?;
        let topic = self
            .topic
            .clone()
            .ok_or_else(|| "A topic name must be specified".to_string())?;
        // Java 构造 `:73-93`（`getInstance`，抛错分支不可达——见文件注记）。
        let producer = ProducerInstance::get_producer_instance()
            .lock()
            .unwrap()
            .get_instance(broker, &self.name_server_address, &self.producer_group);
        Ok(RocketmqLog4j2Appender {
            name: Some(name),
            filter: self.filter,
            layout: self.layout,
            ignore_exceptions: self.ignore_exceptions,
            name_server_address: self.name_server_address,
            producer_group: self.producer_group,
            topic: Some(topic),
            tag: self.tag,
            producer: Some(producer),
            threshold: self.threshold,
            started: true,
            last_error: None,
        })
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
    fn log4j2_build_and_append_reachable() {
        // Java `newBuilder :141` + 构造 `:73` + `append :96` + `stop :120`，真仓跑通。
        let (broker, dir) = crate::example::test_broker("logappender-log4j2", 4);
        let topic = "LogappenderLog4j2";
        let mut appender = RocketmqLog4j2Appender::new_builder()
            .set_name("log4j2-test")
            .set_topic(topic)
            .set_tag("Log4j2Tag")
            .set_name_server_address("logappender-log4j2")
            .set_producer_group("logappender-log4j2-group")
            .set_layout(Box::new(SimpleLayout))
            .build(&broker)
            .expect("必填齐全时 build 应成功");
        assert!(appender.ignore_exceptions());
        assert!(appender.is_started());
        assert!(appender.check_entry_conditions());
        assert!(appender.is_ready());
        let event = LoggingEvent::now("fqn", "test", Level::INFO, "hello log4j2", None);
        LoggingAppender::append(&mut appender, &event);
        // 只断言可达/可拉回（不计时）。
        let bodies = drain(&broker, topic);
        assert!(
            bodies
                .iter()
                .any(|b| String::from_utf8_lossy(b).contains("hello log4j2")),
            "log4j2 append 消息应可拉回"
        );
        // Java `stop :120-135` 不置空 `producer`：停后 `append :96-99` 仍投递。
        assert!(appender.stop());
        assert!(!appender.is_started());
        appender.append(&LoggingEvent::now("fqn", "test", Level::INFO, "hello again", None));
        assert_eq!(drain(&broker, topic).len(), bodies.len() + 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn log4j2_default_layout_sends_without_set_layout() {
        // Java `Builder :176-179`（`layout = SerializedLayout.createLayout()`）：
        // 未调 `set_layout` 仍有缺省布局，`append :100` 直接发字节。
        let (broker, dir) = crate::example::test_broker("logappender-log4j2-deflayout", 4);
        let topic = "LogappenderLog4j2DefLayout";
        let mut appender = RocketmqLog4j2Appender::new_builder()
            .set_name("log4j2-deflayout")
            .set_topic(topic)
            .set_name_server_address("logappender-log4j2-deflayout")
            .set_producer_group("logappender-log4j2-deflayout-group")
            .build(&broker)
            .expect("必填齐全时 build 应成功");
        assert_eq!(
            appender.get_layout().map(|l| l.kind()),
            Some("SerializedLayout")
        );
        LoggingAppender::append(
            &mut appender,
            &LoggingEvent::now("fqn", "test", Level::INFO, "hello default", None),
        );
        assert!(appender.last_error().is_none());
        let bodies = drain(&broker, topic);
        assert_eq!(bodies.len(), 1);
        assert!(
            String::from_utf8_lossy(&bodies[0]).contains("hello default"),
            "缺省布局字节应可拉回"
        );
        appender.stop();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn log4j2_builder_requires_name_and_topic() {
        // Java `@Required`（`name :152` / `topic :174`）校验面（无仓，不发送）。
        let (broker, dir) = crate::example::test_broker("logappender-log4j2-req", 1);
        let no_topic = RocketmqLog4j2Appender::new_builder().set_name("n").build(&broker);
        assert_eq!(no_topic.err().as_deref(), Some("A topic name must be specified"));
        let no_name = RocketmqLog4j2Appender::new_builder().set_topic("t").build(&broker);
        assert_eq!(
            no_name.err().as_deref(),
            Some("A name for the RocketmqLog4j2Appender must be specified")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
