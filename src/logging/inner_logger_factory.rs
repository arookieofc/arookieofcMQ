//! Java: `logging/InnerLoggerFactory.java` 全文（tag `rocketmq-all-4.9.2`，17-372 行）。
//!
//! OUR DEVIATIONS：`Message` 参数 `Object` → [`LogArg`]（`Text/Error/List` 三态；
//! Java `getClass().isArray()` 八分支（`boolean/byte/char/short/int/long/float/double/Object[]`，
//! 231-260 行）→ `List` 统一递归 + 标量直显）；`safeObjectAppend` 的
//! `toString()` 抛错分支（262-269 行）不存在（Rust `Display` 不抛错）；
//! `getThrowableCandidate`（211-219 行）逐字（末参 `Error` 即提取）；
//! `trimmedCopy` 空数组抛 `IllegalStateException`（155-163 行）→
//! 空 `Vec` 直返（不可达分支，调用方永不传空——`arrayFormat` 恒非空，已注）；
//! `InnerLogger.error(Object.../1/2 参)` 调 `logger.warn`（`InnerLoggerFactory.java`
//! 154-169 行，上游笔误）**逐字保留**并注记；`getLogger()` 暴露（165-167 行）。

use super::internal_logger::InternalLogger;
use super::logger::Logger;

/// 格式化参数（`Object` 的三态投影：文本 / 异常 / 数组）。
#[derive(Debug, Clone)]
pub enum LogArg {
    /// 普通值（`toString` 已渲染）。
    Text(String),
    /// 异常值（`instanceof Throwable` 分支）。
    Error(String),
    /// 数组值（八原始数组 + `Object[]` 统一递归，见文件注记）。
    List(Vec<LogArg>),
}

impl LogArg {
    /// 文本参数。
    pub fn text(s: impl Into<String>) -> Self {
        LogArg::Text(s.into())
    }

    /// 异常参数。
    pub fn error(s: impl Into<String>) -> Self {
        LogArg::Error(s.into())
    }

    /// 是否异常。
    pub fn is_error(&self) -> bool {
        matches!(self, LogArg::Error(_))
    }
}

impl std::fmt::Display for LogArg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LogArg::Text(s) | LogArg::Error(s) => f.write_str(s),
            LogArg::List(items) => {
                f.write_str("[")?;
                for (i, a) in items.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{a}")?;
                }
                f.write_str("]")
            }
        }
    }
}

/// Java: `InnerLoggerFactory.FormattingTuple`（124-162 行）。
#[derive(Debug, Clone)]
pub struct FormattingTuple {
    message: String,
    throwable: Option<String>,
    arg_array: Vec<LogArg>,
}

impl FormattingTuple {
    /// Java: `FormattingTuple(String)`（132-134 行）。
    pub fn new(message: String) -> Self {
        Self {
            message,
            throwable: None,
            arg_array: Vec::new(),
        }
    }

    /// Java: `FormattingTuple(String, Object[], Throwable)`（136-149 行；
    /// 异常非空 → `trimmedCopy` 去尾，空数组直返——见文件注记）。
    pub fn with_args(message: String, arg_array: Vec<LogArg>, throwable: Option<String>) -> Self {
        let trimmed = if throwable.is_some() && !arg_array.is_empty() {
            arg_array[..arg_array.len() - 1].to_vec()
        } else {
            arg_array
        };
        Self {
            message,
            throwable,
            arg_array: trimmed,
        }
    }

    /// Java: `getMessage`。
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Java: `getArgArray`。
    pub fn arg_array(&self) -> &[LogArg] {
        &self.arg_array
    }

    /// Java: `getThrowable`。
    pub fn throwable(&self) -> Option<&str> {
        self.throwable.as_deref()
    }
}

/// Java: `InnerLoggerFactory.MessageFormatter`（165-372 行）。
#[derive(Debug, Clone, Copy, Default)]
pub struct MessageFormatter;

impl MessageFormatter {
    /// Java: `format(String, Object)`（173-175 行）。
    pub fn format(pattern: &str, arg: LogArg) -> FormattingTuple {
        Self::array_format(Some(pattern), vec![arg])
    }

    /// Java: `format(String, Object, Object)`（177-179 行）。
    pub fn format2(pattern: &str, a: LogArg, b: LogArg) -> FormattingTuple {
        Self::array_format(Some(pattern), vec![a, b])
    }

    /// Java: `getThrowableCandidate`（211-219 行）：末参异常即提取。
    pub fn throwable_candidate(arg_array: &[LogArg]) -> Option<String> {
        if arg_array.is_empty() {
            return None;
        }
        match &arg_array[arg_array.len() - 1] {
            LogArg::Error(e) => Some(e.clone()),
            _ => None,
        }
    }

    /// Java: `arrayFormat(String, Object[])`（221-262 行，逐字）：
    /// `{}` 占位、`\{}` 转义、`\\{}` 双转义、占位多于参数则停、
    /// 参数多于占位则 `throwable=null`。
    pub fn array_format(pattern: Option<&str>, arg_array: Vec<LogArg>) -> FormattingTuple {
        let candidate = Self::throwable_candidate(&arg_array);
        let pattern = match pattern {
            None => return FormattingTuple::with_args(String::new(), arg_array, candidate),
            Some(p) => p,
        };
        if arg_array.is_empty() {
            return FormattingTuple::new(pattern.to_string());
        }
        let mut sbuf = String::with_capacity(pattern.len() + 50);
        let bytes: Vec<char> = pattern.chars().collect();
        let mut i = 0usize;
        let mut len = 0usize;
        // `for (len = 0; len < argArray.length; ++len)`。
        while len < arg_array.len() {
            let j = find_placeholder(&bytes, i);
            match j {
                None => {
                    if i == 0 {
                        return FormattingTuple::with_args(
                            pattern.to_string(),
                            arg_array,
                            candidate,
                        );
                    }
                    sbuf.push_str(&bytes[i..].iter().collect::<String>());
                    return FormattingTuple::with_args(sbuf, arg_array, candidate);
                }
                Some(j) => {
                    if is_escape_delimiter(&bytes, j) {
                        if !is_double_escaped(&bytes, j) {
                            // `\{}`：消费一次循环但不消费参数（`--len` 效果）。
                            sbuf.push_str(&bytes[i..j - 1].iter().collect::<String>());
                            sbuf.push('{');
                            i = j + 1;
                            continue;
                        } else {
                            sbuf.push_str(&bytes[i..j - 1].iter().collect::<String>());
                            deeply_append(&mut sbuf, &arg_array[len]);
                            i = j + 2;
                        }
                    } else {
                        sbuf.push_str(&bytes[i..j].iter().collect::<String>());
                        deeply_append(&mut sbuf, &arg_array[len]);
                        i = j + 2;
                    }
                    len += 1;
                }
            }
        }
        sbuf.push_str(&bytes[i..].iter().collect::<String>());
        if len < arg_array.len().saturating_sub(1) {
            FormattingTuple::with_args(sbuf, arg_array, candidate)
        } else {
            FormattingTuple::with_args(sbuf, arg_array, None)
        }
    }
}

/// `{}` 占位查找（`messagePattern.indexOf("{}", i)`）。
fn find_placeholder(chars: &[char], from: usize) -> Option<usize> {
    let mut k = from;
    while k + 1 < chars.len() + 1 && k < chars.len() {
        if chars[k] == '{' && k + 1 < chars.len() && chars[k + 1] == '}' {
            return Some(k);
        }
        k += 1;
    }
    None
}

/// Java: `isEscapeDelimeter`（264-270 行）：前一字符为 `\`。
fn is_escape_delimiter(pattern: &[char], index: usize) -> bool {
    if index == 0 {
        return false;
    }
    pattern[index - 1] == '\\'
}

/// Java: `isDoubleEscaped`（272-274 行）：前二字符为 `\`。
fn is_double_escaped(pattern: &[char], index: usize) -> bool {
    index >= 2 && pattern[index - 2] == '\\'
}

/// Java: `deeplyAppendParameter`（276-305 行）：数组递归（`seenMap` 自引用
/// 恒 `"..."`；Rust 无引用环，`List` 递归直展——已注）。
fn deeply_append(sbuf: &mut String, arg: &LogArg) {
    match arg {
        LogArg::Text(s) | LogArg::Error(s) => sbuf.push_str(s),
        LogArg::List(items) => {
            sbuf.push('[');
            for (i, a) in items.iter().enumerate() {
                deeply_append(sbuf, a);
                if i + 1 != items.len() {
                    sbuf.push_str(", ");
                }
            }
            sbuf.push(']');
        }
    }
}

/// Java: `InnerLoggerFactory`（28-62 行；`doRegister` 构造期调用）。
#[derive(Debug, Clone, Copy, Default)]
pub struct InnerLoggerFactory;

impl InnerLoggerFactory {
    /// Java: 构造（30-32 行；注册动作由 `InternalLoggerFactory` 静态表承担——见其注记）。
    pub fn new() -> Self {
        Self
    }

    /// Java: `getLoggerType`（55-57 行）。
    pub fn logger_type() -> &'static str {
        super::internal_logger::LOGGER_INNER
    }

    /// Java: `shutdown`（59-61 行）。
    pub fn shutdown() {
        super::logger::shutdown_repository();
    }
}

/// Java: `InnerLoggerFactory.InnerLogger`（64-169 行）。
pub struct InnerLogger {
    logger: std::sync::Arc<Logger>,
    name: String,
}

impl InnerLogger {
    /// Java: `InnerLogger(String)`（68-70 行）。
    pub fn new(name: &str) -> Self {
        Self {
            logger: Logger::get_logger(name),
            name: name.to_string(),
        }
    }

    /// Java: `getLogger`（165-167 行）。
    pub fn inner_logger(&self) -> &std::sync::Arc<Logger> {
        &self.logger
    }
}

impl InternalLogger for InnerLogger {
    fn name(&self) -> &str {
        &self.name
    }

    fn debug(&self, msg: &str) {
        self.logger.debug(msg);
    }

    fn debug_throwable(&self, msg: &str, throwable: &str) {
        self.logger.debug_err(msg, throwable);
    }

    fn info(&self, msg: &str) {
        self.logger.info(msg);
    }

    fn info_throwable(&self, msg: &str, throwable: &str) {
        self.logger.info_err(msg, throwable);
    }

    fn warn(&self, msg: &str) {
        self.logger.warn(msg);
    }

    fn warn_throwable(&self, msg: &str, throwable: &str) {
        self.logger.warn_err(msg, throwable);
    }

    fn error(&self, msg: &str) {
        self.logger.error(msg);
    }

    fn error_throwable(&self, msg: &str, throwable: &str) {
        self.logger.error_err(msg, throwable);
    }

    fn debug1(&self, msg: &str, a: LogArg) {
        // Java: `debug(String, Object)`（100-103 行）：`logger.debug(msg, throwable)` 双转发。
        let f = MessageFormatter::format(msg, a);
        match f.throwable() {
            Some(t) => self.logger.debug_err(&f.message, t),
            None => self.logger.debug(&f.message),
        }
    }

    fn debug2(&self, msg: &str, a: LogArg, b: LogArg) {
        // Java: `debug(String, Object, Object)`（106-109 行）：同上双转发。
        let f = MessageFormatter::format2(msg, a, b);
        match f.throwable() {
            Some(t) => self.logger.debug_err(&f.message, t),
            None => self.logger.debug(&f.message),
        }
    }

    fn debug_args(&self, msg: &str, args: &[LogArg]) {
        // Java: `debug(String, Object...)`（112-115 行）：`arrayFormat` 后双转发。
        let f = MessageFormatter::array_format(Some(msg), args.to_vec());
        match f.throwable() {
            Some(t) => self.logger.debug_err(&f.message, t),
            None => self.logger.debug(&f.message),
        }
    }

    fn info1(&self, msg: &str, a: LogArg) {
        // Java: `info(String, Object)`（118-121 行）：`logger.info(msg, throwable)` 双转发。
        let f = MessageFormatter::format(msg, a);
        match f.throwable() {
            Some(t) => self.logger.info_err(&f.message, t),
            None => self.logger.info(&f.message),
        }
    }

    fn info2(&self, msg: &str, a: LogArg, b: LogArg) {
        // Java: `info(String, Object, Object)`（124-127 行）：同上双转发。
        let f = MessageFormatter::format2(msg, a, b);
        match f.throwable() {
            Some(t) => self.logger.info_err(&f.message, t),
            None => self.logger.info(&f.message),
        }
    }

    fn info_args(&self, msg: &str, args: &[LogArg]) {
        // Java: `info(String, Object...)`（130-133 行）：`arrayFormat` 后双转发。
        let f = MessageFormatter::array_format(Some(msg), args.to_vec());
        match f.throwable() {
            Some(t) => self.logger.info_err(&f.message, t),
            None => self.logger.info(&f.message),
        }
    }

    fn warn1(&self, msg: &str, a: LogArg) {
        // Java: `warn(String, Object)`（136-139 行）：`logger.warn(msg, throwable)` 双转发。
        let f = MessageFormatter::format(msg, a);
        match f.throwable() {
            Some(t) => self.logger.warn_err(&f.message, t),
            None => self.logger.warn(&f.message),
        }
    }

    fn warn2(&self, msg: &str, a: LogArg, b: LogArg) {
        // Java: `warn(String, Object, Object)`（148-151 行）：同上双转发
        //（`warn(String, Object...)` 在 142-145 行，同形）。
        let f = MessageFormatter::format2(msg, a, b);
        match f.throwable() {
            Some(t) => self.logger.warn_err(&f.message, t),
            None => self.logger.warn(&f.message),
        }
    }

    fn warn_args(&self, msg: &str, args: &[LogArg]) {
        // Java: `warn(String, Object...)`（142-145 行）：`arrayFormat` 后双转发。
        let f = MessageFormatter::array_format(Some(msg), args.to_vec());
        match f.throwable() {
            Some(t) => self.logger.warn_err(&f.message, t),
            None => self.logger.warn(&f.message),
        }
    }

    // 注意：Java `InnerLogger.error(String, Object/…)` 三重载误调 `logger.warn`
    //（`InnerLoggerFactory.java:154-169`），此处逐字保留并注记。

    fn error1(&self, msg: &str, a: LogArg) {
        // Java: `error(String, Object)`（154-157 行）：误调 `logger.warn(msg, throwable)`。
        let f = MessageFormatter::format(msg, a);
        match f.throwable() {
            Some(t) => self.logger.warn_err(&f.message, t),
            None => self.logger.warn(&f.message),
        }
    }

    fn error2(&self, msg: &str, a: LogArg, b: LogArg) {
        // Java: `error(String, Object, Object)`（160-163 行）：误调 `logger.warn` 双转发。
        let f = MessageFormatter::format2(msg, a, b);
        match f.throwable() {
            Some(t) => self.logger.warn_err(&f.message, t),
            None => self.logger.warn(&f.message),
        }
    }

    fn error_args(&self, msg: &str, args: &[LogArg]) {
        // Java: `error(String, Object...)`（166-169 行）：误调 `logger.warn` 双转发。
        let f = MessageFormatter::array_format(Some(msg), args.to_vec());
        match f.throwable() {
            Some(t) => self.logger.warn_err(&f.message, t),
            None => self.logger.warn(&f.message),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::appender::{Appender, AppenderBase};
    use crate::logging::internal_logger::InternalLogger;
    use crate::logging::level::{DEBUG_INT, INFO_INT, WARN_INT};
    use std::sync::{Arc, Mutex};

    /// 捕获探针（记录级别/消息/异常有无）。
    struct ProbeEvent {
        level: i32,
        message: String,
        throwable: Option<String>,
    }

    struct Probe {
        base: AppenderBase,
        events: Arc<Mutex<Vec<ProbeEvent>>>,
    }

    impl Appender for Probe {
        fn append_event(&mut self, event: &super::super::logging_event::LoggingEvent) {
            self.events
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(ProbeEvent {
                    level: event.level().to_int(),
                    message: event.message().to_string(),
                    throwable: event.throwable_str().map(|v| v.join("\n")),
                });
        }

        fn layout_kind(&self) -> Option<&'static str> {
            None
        }

        fn name(&self) -> Option<&str> {
            self.base.name.as_deref()
        }

        fn set_name(&mut self, name: String) {
            self.base.name = Some(name);
        }

        fn set_layout(&mut self, layout: Box<dyn super::super::layout::Layout>) {
            self.base.layout = Some(layout);
        }

        fn close(&mut self) {
            self.base.closed = true;
        }

        fn is_closed(&self) -> bool {
            self.base.closed
        }

        fn handle_error(&mut self, _message: &str, _code: i32) {}

        fn handle_error_simple(&mut self, _message: &str) {}

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    #[test]
    fn warehouse_format_forwards_throwable_and_keeps_error_warn_typo() {
        // Java: `InnerLoggerFactory.java:100-115` debug 双转发（消息 + 末参异常）；
        // `error*` 154-169 行误调 `logger.warn`，仍须带异常（旧实现丢异常）。
        let events: Arc<Mutex<Vec<ProbeEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let inner = InnerLogger::new("warehouse-inner-throwable");
        inner.inner_logger().add_appender(Box::new(Probe {
            base: AppenderBase::new(),
            events: Arc::clone(&events),
        }));
        // 占位多于参数外多一末参异常 → 异常提取并转发。
        inner.debug_args("m {}", &[LogArg::text("a"), LogArg::error("boom")]);
        // error 系列走 warn（笔误保留）且带异常。
        inner.error_args("e {}", &[LogArg::text("b"), LogArg::error("kaboom")]);
        // 无异常 → 普通通道。
        inner.info1("i {}", LogArg::text("c"));
        let ev = events.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(ev.len(), 3);
        assert_eq!(ev[0].level, DEBUG_INT);
        assert_eq!(ev[0].message, "m a");
        assert!(ev[0].throwable.as_deref().unwrap().contains("boom"));
        assert_eq!(ev[1].level, WARN_INT);
        assert_eq!(ev[1].message, "e b");
        assert!(ev[1].throwable.as_deref().unwrap().contains("kaboom"));
        assert_eq!(ev[2].level, INFO_INT);
        assert!(ev[2].throwable.is_none());
        inner.inner_logger().remove_all_appenders();
    }

    #[test]
    fn d6_formatter_basic_and_escape() {
        // Java: `MessageFormatterTest.formatTest` 前半。
        let f = MessageFormatter::format2(
            "this is {},and {}",
            LogArg::text("logging"),
            LogArg::text("6546"),
        );
        assert!(f.message().contains("logging"));
        assert!(f.message().contains("6546"));
        // 转义：`\{}` 保留花括号不消费参数。
        let e = MessageFormatter::format("a \\{} b", LogArg::text("X"));
        assert_eq!(e.message(), "a {} b");
        // 双转义：`\\{}` 消费参数。
        let d = MessageFormatter::format("a \\\\{} b", LogArg::text("X"));
        assert_eq!(d.message(), "a \\X b");
        // 无占位：原文直返。
        let n = MessageFormatter::format("plain", LogArg::text("X"));
        assert_eq!(n.message(), "plain");
    }

    #[test]
    fn d6_formatter_throwable_extraction() {
        // Java: `MessageFormatterTest.formatTest` 后半 —— 末参异常被提取。
        let f = MessageFormatter::format2(
            "cause exception {}",
            LogArg::text("143545"),
            LogArg::error("java.lang.RuntimeException"),
        );
        assert!(f.message().contains("143545"));
        assert!(f.throwable().is_some());
        // 非末参/非异常 → 无提取。
        let g = MessageFormatter::format("x {}", LogArg::text("y"));
        assert!(g.throwable().is_none());
        assert_eq!(g.arg_array().len(), 1);
    }

    #[test]
    fn d6_formatter_array_and_null_pattern() {
        // 数组递归 + `null` 模式（`arrayFormat(null, …)` 首分支）。
        let f = MessageFormatter::array_format(
            Some("{}"),
            vec![LogArg::List(vec![
                LogArg::text("a"),
                LogArg::text("b"),
            ])],
        );
        assert_eq!(f.message(), "[a, b]");
        let n = MessageFormatter::array_format(None, vec![LogArg::text("a")]);
        assert_eq!(n.message(), "");
        let e = MessageFormatter::array_format(Some("m"), vec![]);
        assert_eq!(e.message(), "m");
    }
}
