//! Java: `logging/Slf4jLoggerFactory.java` 全文（tag `rocketmq-all-4.9.2`，17-133 行）。
//!
//! OUR DEVIATIONS：`org.slf4j` 缺席（std-only）→ 等效 shim：`Slf4jLogger`
//! 直连内 `Logger` 树（`Logger.getLogger(name)`，与 `InnerLogger` 同后端），
//! 1/2/args 重载经 `MessageFormatter` 预渲染（slf4j 自身 `{}` 语义的等价投影）；
//! `LoggerFactory.getILoggerFactory()` 探测（30-33 行）恒成功；
//! `shutdown()` 空实现（37-39 行）逐字为空操作。

use std::sync::Arc;

use super::inner_logger_factory::{FormattingTuple, LogArg, MessageFormatter};
use super::internal_logger::InternalLogger;
use super::logger::Logger;

/// Java: `Slf4jLoggerFactory`（26-40 行）。
#[derive(Debug, Clone, Copy, Default)]
pub struct Slf4jLoggerFactory;

impl Slf4jLoggerFactory {
    /// Java: 构造（29-33 行；`getILoggerFactory` 探测恒成功——见文件注记）。
    pub fn new() -> Self {
        Self
    }

    /// Java: `getLoggerType`（35-37 行）。
    pub fn logger_type() -> &'static str {
        super::internal_logger::LOGGER_SLF4J
    }

    /// Java: `shutdown`（37-39 行；空实现逐字）。
    pub fn shutdown() {}
}

/// 渲染后委托（slf4j `{}` 由其自身渲染；此处 `MessageFormatter` 等价——已注）。
fn render(msg: &str, args: &[LogArg]) -> FormattingTuple {
    MessageFormatter::array_format(Some(msg), args.to_vec())
}

/// Java: `Slf4jLoggerFactory.Slf4jLogger`（42-133 行）。
pub struct Slf4jLogger {
    logger: Arc<Logger>,
    name: String,
}

impl Slf4jLogger {
    /// Java: `Slf4jLogger(String)`（46-48 行）。
    pub fn new(name: &str) -> Self {
        Self {
            logger: Logger::get_logger(name),
            name: name.to_string(),
        }
    }
}

impl InternalLogger for Slf4jLogger {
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
        self.logger.debug(&render(msg, &[a]).message().to_string());
    }

    fn debug2(&self, msg: &str, a: LogArg, b: LogArg) {
        self.logger.debug(&render(msg, &[a, b]).message().to_string());
    }

    fn debug_args(&self, msg: &str, args: &[LogArg]) {
        self.logger.debug(render(msg, args).message());
    }

    fn info1(&self, msg: &str, a: LogArg) {
        self.logger.info(&render(msg, &[a]).message().to_string());
    }

    fn info2(&self, msg: &str, a: LogArg, b: LogArg) {
        self.logger.info(&render(msg, &[a, b]).message().to_string());
    }

    fn info_args(&self, msg: &str, args: &[LogArg]) {
        self.logger.info(render(msg, args).message());
    }

    fn warn1(&self, msg: &str, a: LogArg) {
        self.logger.warn(&render(msg, &[a]).message().to_string());
    }

    fn warn2(&self, msg: &str, a: LogArg, b: LogArg) {
        self.logger.warn(&render(msg, &[a, b]).message().to_string());
    }

    fn warn_args(&self, msg: &str, args: &[LogArg]) {
        self.logger.warn(render(msg, args).message());
    }

    fn error1(&self, msg: &str, a: LogArg) {
        self.logger.error(&render(msg, &[a]).message().to_string());
    }

    fn error2(&self, msg: &str, a: LogArg, b: LogArg) {
        self.logger.error(&render(msg, &[a, b]).message().to_string());
    }

    fn error_args(&self, msg: &str, args: &[LogArg]) {
        self.logger.error(render(msg, args).message());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_shim_type_and_passthrough() {
        // 注册名 + 直写不 panic。
        assert_eq!(Slf4jLoggerFactory::logger_type(), "slf4j");
        Slf4jLoggerFactory::shutdown();
        let l = Slf4jLogger::new("shim-test");
        assert_eq!(l.name(), "shim-test");
        l.debug("d");
        l.debug_throwable("d", "t");
        l.info1("i {}", LogArg::text("v"));
        l.info2("i {} {}", LogArg::text("a"), LogArg::text("b"));
        l.info_args("i", &[LogArg::text("a")]);
        l.warn_throwable("w", "t");
        l.error_args("e {}", &[LogArg::text("x")]);
        l.error_throwable("e", "t");
    }
}
