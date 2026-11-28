//! Java: `logging/inner/SysLogger.java` 全文（tag `rocketmq-all-4.9.2`，18-89 行）。
//!
//! OUR DEVIATIONS：`Throwable#printStackTrace` 三组（debug 40-47 / error 56-65 /
//! warn 79-88 行）→ 调用方已渲染文本（`throwable: &str`），stdout/stderr 目标与前缀逐字；
//! 全局开关以 `AtomicBool` 承载（`static` 可变语义等价）。

use std::sync::atomic::{AtomicBool, Ordering};

/// Java: 前缀三件套（26-28 行）。
pub const PREFIX: &str = "RocketMQLog: ";
pub const ERR_PREFIX: &str = "RocketMQLog:ERROR ";
pub const WARN_PREFIX: &str = "RocketMQLog:WARN ";

static DEBUG_ENABLED: AtomicBool = AtomicBool::new(false);
static QUIET_MODE: AtomicBool = AtomicBool::new(false);

/// Java: `SysLogger`（`SysLogger.java:20-89`；静态工具类 →
/// 单元结构体关联函数，`protected static` 字段 → 私有 `AtomicBool`）。
#[derive(Debug, Clone, Copy, Default)]
pub struct SysLogger;

impl SysLogger {
    /// Java: `setInternalDebugging`（30-32 行）。
    pub fn set_internal_debugging(enabled: bool) {
        DEBUG_ENABLED.store(enabled, Ordering::SeqCst);
    }

    /// Java: `setQuietMode`（67-69 行）。
    pub fn set_quiet_mode(quiet: bool) {
        QUIET_MODE.store(quiet, Ordering::SeqCst);
    }

    /// 调试开关观测口（测试用）。
    pub fn debug_enabled() -> bool {
        DEBUG_ENABLED.load(Ordering::SeqCst)
    }

    /// 静默开关观测口（测试用）。
    pub fn quiet_mode() -> bool {
        QUIET_MODE.load(Ordering::SeqCst)
    }

    /// Java: `debug(String)`（34-38 行）。
    pub fn debug(msg: &str) {
        if DEBUG_ENABLED.load(Ordering::SeqCst) && !QUIET_MODE.load(Ordering::SeqCst) {
            eprintln!("{PREFIX}{msg}");
        }
    }

    /// Java: `debug(String, Throwable)`（40-47 行；`t.printStackTrace(System.out)` →
    /// 文本直写 stdout，已注）。
    pub fn debug_throwable(msg: &str, throwable: &str) {
        if DEBUG_ENABLED.load(Ordering::SeqCst) && !QUIET_MODE.load(Ordering::SeqCst) {
            eprintln!("{PREFIX}{msg}");
            println!("{throwable}");
        }
    }

    /// Java: `error(String)`（49-54 行）。
    pub fn error(msg: &str) {
        if QUIET_MODE.load(Ordering::SeqCst) {
            return;
        }
        eprintln!("{ERR_PREFIX}{msg}");
    }

    /// Java: `error(String, Throwable)`（56-65 行）。
    pub fn error_throwable(msg: &str, throwable: &str) {
        if QUIET_MODE.load(Ordering::SeqCst) {
            return;
        }
        eprintln!("{ERR_PREFIX}{msg}");
        eprintln!("{throwable}");
    }

    /// Java: `warn(String)`（71-77 行）。
    pub fn warn(msg: &str) {
        if QUIET_MODE.load(Ordering::SeqCst) {
            return;
        }
        eprintln!("{WARN_PREFIX}{msg}");
    }

    /// Java: `warn(String, Throwable)`（79-88 行）。
    pub fn warn_throwable(msg: &str, throwable: &str) {
        if QUIET_MODE.load(Ordering::SeqCst) {
            return;
        }
        eprintln!("{WARN_PREFIX}{msg}");
        eprintln!("{throwable}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_switches_toggle() {
        // Java 30-32/67-69：开关读写。
        SysLogger::set_internal_debugging(true);
        assert!(SysLogger::debug_enabled());
        SysLogger::set_internal_debugging(false);
        assert!(!SysLogger::debug_enabled());
        SysLogger::set_quiet_mode(true);
        assert!(SysLogger::quiet_mode());
        SysLogger::set_quiet_mode(false);
        assert!(!SysLogger::quiet_mode());
        // 静默/关闭下各调用不 panic。
        SysLogger::set_quiet_mode(true);
        SysLogger::error("x");
        SysLogger::warn_throwable("y", "t");
        SysLogger::set_quiet_mode(false);
        SysLogger::debug("d");
        SysLogger::debug_throwable("d", "t");
        SysLogger::error_throwable("e", "t");
        SysLogger::warn("w");
    }
}
