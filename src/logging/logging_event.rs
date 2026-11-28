//! Java: `logging/inner/LoggingEvent.java` 全文（tag `rocketmq-all-4.9.2`，17-116 行）。
//!
//! OUR DEVIATIONS：`message: Object`（28 行）→ `String`（`getRenderedMessage`
//! 的 `instanceof String/toString` 二分支（54-61 行）坍缩为直返；调用方
//! 预渲染——见 `inner_logger_factory::MessageFormatter`）；
//! `throwable: Throwable#printStackTrace`（79-114 行）→ 已渲染文本
//! [`ThrowableInfo`]（行切分逐字：`LineNumberReader` 按行读，`IOException` →
//! 行追加 `ex.toString()`；此处行即数据，无 IO 失败分支）；
//! `timeStamp`（40 行）→ 构造期毫秒 epoch（调用方时钟；测试可注入）；
//! `threadName` 懒取（63-68 行）→ 构造期快照（`AsyncAppender` 429-430 行
//! 在入队前同样快照，语义等价）。

use super::level::Level;

/// 已渲染异常文本（`Throwable#printStackTrace()` 输出的 Rust 载体——见文件注记）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThrowableInfo {
    rendered: String,
}

impl ThrowableInfo {
    /// 以已渲染文本构造（多行以 `\n` 分隔）。
    pub fn new(rendered: impl Into<String>) -> Self {
        Self {
            rendered: rendered.into(),
        }
    }

    /// 渲染文本。
    pub fn rendered(&self) -> &str {
        &self.rendered
    }
}

/// Java: `LoggingEvent`（29-116 行）。
#[derive(Debug, Clone)]
pub struct LoggingEvent {
    /// Java: `fqnOfCategoryClass`（31 行）。
    fqn_of_category_class: String,
    message: String,
    level: Level,
    logger_name: String,
    rendered_message: Option<String>,
    thread_name: String,
    /// Java: `timeStamp`（40 行；毫秒 epoch）。
    pub time_stamp: u64,
    throwable: Option<ThrowableInfo>,
}

impl LoggingEvent {
    /// Java: 构造（44-52 行；`logger` 取名 + `timeStamp=now`；
    /// 此处 `thread_name` 构造期快照——见文件注记）。
    pub fn new(
        fqn_of_category_class: &str,
        logger_name: &str,
        level: Level,
        message: impl Into<String>,
        throwable: Option<ThrowableInfo>,
        time_stamp: u64,
        thread_name: String,
    ) -> Self {
        Self {
            fqn_of_category_class: fqn_of_category_class.to_string(),
            message: message.into(),
            level,
            logger_name: logger_name.to_string(),
            rendered_message: None,
            thread_name,
            time_stamp,
            throwable,
        }
    }

    /// 当前线程/当前时间快捷构造（`BasicLoggerTest.createLoggingEvent` 形）。
    pub fn now(
        fqn_of_category_class: &str,
        logger_name: &str,
        level: Level,
        message: impl Into<String>,
        throwable: Option<ThrowableInfo>,
    ) -> Self {
        Self::new(
            fqn_of_category_class,
            logger_name,
            level,
            message,
            throwable,
            crate::common::message::now_millis() as u64,
            std::thread::current().name().unwrap_or("main").to_string(),
        )
    }

    /// Java: `getMessage`（54-60 行；`null` 分支不存在——`message` 恒 `String`）。
    pub fn message(&self) -> &str {
        if let Some(r) = &self.rendered_message {
            r
        } else {
            &self.message
        }
    }

    /// Java: `getRenderedMessage`（62-72 行；恒返回消息文本）。
    pub fn rendered_message(&mut self) -> &str {
        if self.rendered_message.is_none() {
            let m = self.message.clone();
            self.rendered_message = Some(m);
        }
        self.rendered_message.as_deref().unwrap()
    }

    /// Java: `getThreadName`（74-79 行）。
    pub fn thread_name(&self) -> &str {
        &self.thread_name
    }

    /// Java: `getLevel`（81-83 行）。
    pub fn level(&self) -> Level {
        self.level
    }

    /// Java: `getLoggerName`（85-87 行）。
    pub fn logger_name(&self) -> &str {
        &self.logger_name
    }

    /// Java: `getFqnOfCategoryClass` 对应（字段 `fqnOfCategoryClass` 观测口）。
    pub fn fqn_of_category_class(&self) -> &str {
        &self.fqn_of_category_class
    }

    /// Java: `getThrowableStr`（89-114 行）：无异常 → `None`；
    /// 有则按行切分（`LineNumberReader` 语义；尾换行不产生空行，已注）。
    pub fn throwable_str(&self) -> Option<Vec<String>> {
        self.throwable
            .as_ref()
            .map(|t| t.rendered().lines().map(str::to_string).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_accessors_and_rendered() {
        // Java: `BasicLoggerTest.createLoggingEvent` 形 + `getRenderedMessage`。
        let mut e = LoggingEvent::now(
            "fqcn",
            "test",
            Level::INFO,
            "junit test error",
            Some(ThrowableInfo::new(
                "java.lang.RuntimeException: createLogging error\n\tat foo(Bar:1)",
            )),
        );
        assert_eq!(e.message(), "junit test error");
        assert_eq!(e.rendered_message(), "junit test error");
        assert_eq!(e.level(), Level::INFO);
        assert_eq!(e.logger_name(), "test");
        assert_eq!(e.fqn_of_category_class(), "fqcn");
        assert!(!e.thread_name().is_empty());
        let lines = e.throwable_str().unwrap();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("RuntimeException"));
    }

    #[test]
    fn d6_no_throwable_is_none() {
        // Java 90-92：`throwable == null → return null`。
        let e = LoggingEvent::now("f", "l", Level::DEBUG, "m", None);
        assert!(e.throwable_str().is_none());
    }
}
