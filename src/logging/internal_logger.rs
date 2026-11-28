//! Java: `logging/InternalLogger.java` 全文（tag `rocketmq-all-4.9.2`，18-63 行）
//! + `logging/InternalLoggerFactory.java` 全文（22-89 行）。
//!
//! OUR DEVIATIONS：`InternalLogger` 的 21 抽象方法（22-62 行，`Object.../Throwable`）→
//! Rust 风格五件套（`debug/info/warn/error` × `plain/with1/with2/with_args/throwable`），
//! `Object` 参数 → [`LogArg`]（`inner_logger_factory::LogArg`；`Throwable` 末参 →
//! `LogArg::Error`，见 `MessageFormatter` 注记）；`InternalLoggerFactory` 的
//! `ConcurrentHashMap` → `Mutex<BTreeMap>`（D2/D4 冻结），`static` 注册块
//! （63-74 行，先 slf4j 后 inner）→ `OnceLock` 惰性初始化（顺序保留）；
//! `getLogger(Class)`（34-36 行）→ `get_logger_for(class_name)`；
//! `RuntimeException("[RocketMQ] Logger init failed...")`（54 行）→ `panic!`
//!（同为不可恢复，消息逐字）；`setCurrentLoggerType(null)`（`LoggerTest.close`）→
//! `Option<String>` 参数。

use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

use super::inner_logger_factory::LogArg;

pub use super::inner_logger_factory::{InnerLogger, InnerLoggerFactory};
pub use super::slf4j_logger_factory::{Slf4jLogger, Slf4jLoggerFactory};

/// Java: `InternalLoggerFactory.LOGGER_SLF4J/LOGGER_INNER/DEFAULT_LOGGER`
///（24-28 行）。
pub const LOGGER_SLF4J: &str = "slf4j";
pub const LOGGER_INNER: &str = "inner";
pub const DEFAULT_LOGGER: &str = LOGGER_SLF4J;

/// Java: `InternalLogger`（20-63 行）。
pub trait InternalLogger: Send + Sync {
    /// Java: `getName`。
    fn name(&self) -> &str;

    /// Java: `debug/info/warn/error(String)`。
    fn debug(&self, msg: &str);
    /// Java: `debug(String, Object)`。
    fn debug1(&self, msg: &str, a: LogArg);
    /// Java: `debug(String, Object, Object)`。
    fn debug2(&self, msg: &str, a: LogArg, b: LogArg);
    /// Java: `debug(String, Object...)`。
    fn debug_args(&self, msg: &str, args: &[LogArg]);
    /// Java: `debug(String, Throwable)`。
    fn debug_throwable(&self, msg: &str, throwable: &str);

    /// Java: `info(String)`。
    fn info(&self, msg: &str);
    /// Java: `info(String, Object)`。
    fn info1(&self, msg: &str, a: LogArg);
    /// Java: `info(String, Object, Object)`。
    fn info2(&self, msg: &str, a: LogArg, b: LogArg);
    /// Java: `info(String, Object...)`。
    fn info_args(&self, msg: &str, args: &[LogArg]);
    /// Java: `info(String, Throwable)`。
    fn info_throwable(&self, msg: &str, throwable: &str);

    /// Java: `warn(String)`。
    fn warn(&self, msg: &str);
    /// Java: `warn(String, Object)`。
    fn warn1(&self, msg: &str, a: LogArg);
    /// Java: `warn(String, Object, Object)`（注意 Java 接口顺序 `warn(Object, Object...)`
    /// 在前，行为一致）。
    fn warn2(&self, msg: &str, a: LogArg, b: LogArg);
    /// Java: `warn(String, Object...)`。
    fn warn_args(&self, msg: &str, args: &[LogArg]);
    /// Java: `warn(String, Throwable)`。
    fn warn_throwable(&self, msg: &str, throwable: &str);

    /// Java: `error(String)`。
    fn error(&self, msg: &str);
    /// Java: `error(String, Object)`。
    fn error1(&self, msg: &str, a: LogArg);
    /// Java: `error(String, Object, Object)`。
    fn error2(&self, msg: &str, a: LogArg, b: LogArg);
    /// Java: `error(String, Object...)`。
    fn error_args(&self, msg: &str, args: &[LogArg]);
    /// Java: `error(String, Throwable)`。
    fn error_throwable(&self, msg: &str, throwable: &str);
}

/// 后端种类（`loggerFactoryCache: type → factory`，32 行）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Backend {
    Slf4j,
    Inner,
}

struct Registry {
    logger_type: Option<String>,
    cache: BTreeMap<String, Backend>,
}

impl Registry {
    /// Java `static` 注册块（63-74 行）：先 slf4j 后 inner，失败忽略。
    fn new() -> Self {
        let mut cache = BTreeMap::new();
        // `new Slf4jLoggerFactory()`（64-68）：slf4j 缺席亦注册 shim（包注记）。
        cache.insert(LOGGER_SLF4J.to_string(), Backend::Slf4j);
        // `new InnerLoggerFactory()`（69-73 行）。
        cache.insert(LOGGER_INNER.to_string(), Backend::Inner);
        Self {
            logger_type: None,
            cache,
        }
    }

    /// Java: `getLoggerFactory`（42-57 行）：显式类型 → 默认 → inner，
    /// 全缺 → 抛错（54 行消息逐字，此处 `panic!`）。
    fn backend(&self) -> Backend {
        if let Some(t) = &self.logger_type {
            if let Some(b) = self.cache.get(t) {
                return *b;
            }
        }
        if let Some(b) = self.cache.get(DEFAULT_LOGGER) {
            return *b;
        }
        if let Some(b) = self.cache.get(LOGGER_INNER) {
            return *b;
        }
        panic!("[RocketMQ] Logger init failed, please check logger");
    }
}

fn registry() -> &'static Mutex<Registry> {
    static REG: OnceLock<Mutex<Registry>> = OnceLock::new();
    REG.get_or_init(|| Mutex::new(Registry::new()))
}

fn lock() -> std::sync::MutexGuard<'static, Registry> {
    registry().lock().unwrap_or_else(|e| e.into_inner())
}

/// Java: `InternalLoggerFactory`（22-89 行；单例状态全在静态注册表）。
#[derive(Debug, Clone, Copy, Default)]
pub struct InternalLoggerFactory;

impl InternalLoggerFactory {
    /// Java: `getLogger(String)`（38-40 行）。
    pub fn get_logger(name: &str) -> Box<dyn InternalLogger> {
        match lock().backend() {
            Backend::Slf4j => Box::new(Slf4jLogger::new(name)),
            Backend::Inner => Box::new(InnerLogger::new(name)),
        }
    }

    /// Java: `getLogger(Class)`（34-36 行；`clazz.getName()` → 类名字串）。
    pub fn get_logger_for(class_name: &str) -> Box<dyn InternalLogger> {
        Self::get_logger(class_name)
    }

    /// Java: `setCurrentLoggerType`（59-61 行；`None` = 清除，`LoggerTest.close` 形）。
    pub fn set_current_logger_type(t: Option<String>) {
        lock().logger_type = t;
    }

    /// 当前类型观测口（测试用）。
    pub fn current_logger_type() -> Option<String> {
        lock().logger_type.clone()
    }

    /// Java: `shutdown`（抽象；此处以后端 `Logger.getRepository().shutdown()` 落地，
    /// `InnerLoggerFactory.shutdown`（`InnerLoggerFactory.java:59-61`）逐字）。
    pub fn shutdown() {
        super::logger::shutdown_repository();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 注：全局注册表类型切换依赖串行执行（`cargo test -- --test-threads=1` 门禁）。
    fn with_type<T>(t: Option<&str>, f: impl FnOnce() -> T) -> T {
        let prev = InternalLoggerFactory::current_logger_type();
        InternalLoggerFactory::set_current_logger_type(t.map(str::to_string));
        let r = f();
        InternalLoggerFactory::set_current_logger_type(prev);
        r
    }

    #[test]
    fn d6_factory_selection_chain() {
        // Java 42-57：显式 → 默认(slf4j) → inner。
        let prev = InternalLoggerFactory::current_logger_type();
        InternalLoggerFactory::set_current_logger_type(Some(LOGGER_INNER.to_string()));
        assert_eq!(InternalLoggerFactory::get_logger("a").name(), "a");
        InternalLoggerFactory::set_current_logger_type(Some("bogus".to_string()));
        // 未知类型 → 回落默认 slf4j（shim 名仍透出）。
        assert_eq!(InternalLoggerFactory::get_logger("b").name(), "b");
        InternalLoggerFactory::set_current_logger_type(prev);
    }

    #[test]
    fn d6_set_and_clear_type() {
        with_type(Some(LOGGER_SLF4J), || {
            assert_eq!(
                InternalLoggerFactory::current_logger_type().as_deref(),
                Some(LOGGER_SLF4J)
            );
        });
        with_type(None, || {
            assert!(InternalLoggerFactory::current_logger_type().is_none());
        });
    }
}
