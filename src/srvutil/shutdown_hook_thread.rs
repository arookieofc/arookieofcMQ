//! Java: `srvutil/.../ShutdownHookThread.java` 全文（tag `rocketmq-all-4.9.2`，22-69 行）。
//!
//! OUR DEVIATIONS：`extends Thread` + `Callable` 回调（29-45 行）→
//! `callback: Box<dyn Fn() -> Result<(), String> + Send>`（`Callable.call` 的
//! 受检异常 → `Err(String)`）；`InternalLogger log` 注入（43 行）→
//! `run` 返回 [`ShutdownReport`]（调用计数/是否执行/回调错误/耗时毫秒），
//! 日志行（57/61/66 行）由调用方按报告记录；`synchronized(this)`（55 行）→
//! `Mutex<bool>` 判定+计数+置位临界区（回调在锁外执行，见 `run` 注记）。

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Instant;

/// `run` 一次调用的报告（Java 55-68 行日志行的调用方投影）。
#[derive(Debug, Clone)]
pub struct ShutdownReport {
    /// 本次调用结束后的累计调用次数（Java `shutdownTimes.incrementAndGet`，57 行）。
    pub invocation: usize,
    /// 回调是否实际执行（`!hasShutdown` 首调为真，58-59 行）。
    pub executed: bool,
    /// 回调错误（Java 61-63 行 `catch → log.error` 的载体；`None` = 成功/未执行）。
    pub error: Option<String>,
    /// 回调耗时毫秒（Java 60/65-66 行 `beginTime/consumingTimeTotal`；未执行为 0）。
    pub elapsed_millis: u64,
}

/// Java: `ShutdownHookThread`（29-69 行；JVM 关闭钩子 → 显式 `run` 调用）。
pub struct ShutdownHookThread {
    /// Java: `hasShutdown`（30 行）。
    has_shutdown: Mutex<bool>,
    /// Java: `shutdownTimes`（31 行）。
    shutdown_times: AtomicUsize,
    /// Java: `callback`（33 行）。
    callback: Mutex<Option<Box<dyn Fn() -> Result<(), String> + Send>>>,
}

impl ShutdownHookThread {
    /// Java: 构造（37-45 行；线程名 `"ShutdownHook"` 无 Rust 对应，
    /// 调用方建线程时命名——已注）。
    pub fn new(callback: Box<dyn Fn() -> Result<(), String> + Send>) -> Self {
        Self {
            has_shutdown: Mutex::new(false),
            shutdown_times: AtomicUsize::new(0),
            callback: Mutex::new(Some(callback)),
        }
    }

    /// 累计调用次数（`shutdownTimes` 观测口）。
    pub fn shutdown_times(&self) -> usize {
        self.shutdown_times.load(Ordering::SeqCst)
    }

    /// Java: `run`（53-69 行）：计数自增；首调执行回调并计时，
    /// 后续调用仅计数。`error` 携带回调失败（Java 61-63 行 `log.error` 对应）。
    /// 置位先于回调执行（Java 58-59 行顺序），故并发下回调至多执行一次；
    /// 锁不横跨回调（Java `synchronized` 横跨 55-68 行——回调重入 `run`
    /// 即死锁，此处回调内不得重入，已注；并发次调在 Java 阻塞至回调结束
    /// 才见 `hasShutdown=true`，此处立即返回 `executed=false`——仅返回
    /// 时机差异，回调一次性与计数语义不变）。
    pub fn run(&self) -> ShutdownReport {
        // Java `synchronized (this)`（55 行）：判定 + 计数 + 置位临界区。
        let mut guard = self.has_shutdown.lock().unwrap_or_else(|e| e.into_inner());
        // Java 57：`shutdownTimes.incrementAndGet()`（锁内）。
        let invocation = self.shutdown_times.fetch_add(1, Ordering::SeqCst) + 1;
        if !*guard {
            // Java 58-59：先置位再执行。
            *guard = true;
            drop(guard);
            let begin = Instant::now();
            let mut cb = self.callback.lock().unwrap_or_else(|e| e.into_inner());
            let error = match cb.take() {
                Some(f) => f().err(),
                None => None,
            };
            let elapsed_millis = begin.elapsed().as_millis() as u64;
            ShutdownReport {
                invocation,
                executed: true,
                error,
                elapsed_millis,
            }
        } else {
            ShutdownReport {
                invocation,
                executed: false,
                error: None,
                elapsed_millis: 0,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn d6_run_once_semantics() {
        // Java 53-69：计数每次自增；回调仅首调执行。
        let calls = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&calls);
        let hook = ShutdownHookThread::new(Box::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }));
        let r1 = hook.run();
        assert_eq!(r1.invocation, 1);
        assert!(r1.executed);
        assert!(r1.error.is_none());
        let r2 = hook.run();
        assert_eq!(r2.invocation, 2);
        assert!(!r2.executed);
        assert_eq!(r2.elapsed_millis, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(hook.shutdown_times(), 2);
    }

    #[test]
    fn d6_callback_error_captured_not_thrown() {
        // Java 61-63：回调异常 → 记录（此处 `error`）而非抛出；仍置已执行。
        let hook =
            ShutdownHookThread::new(Box::new(|| Err("boom".to_string())));
        let r = hook.run();
        assert!(r.executed);
        assert_eq!(r.error.as_deref(), Some("boom"));
        // 次调不再执行。
        let r2 = hook.run();
        assert!(!r2.executed);
        assert!(r2.error.is_none());
    }

    #[test]
    fn d6_concurrent_run_still_once() {
        // Java 55 `synchronized`：并发 `run` 回调仍仅执行一次。
        let calls = Arc::new(AtomicUsize::new(0));
        let hook = Arc::new(ShutdownHookThread::new({
            let c = Arc::clone(&calls);
            Box::new(move || {
                // 故意拉长临界区以暴露竞态。
                std::thread::sleep(std::time::Duration::from_millis(50));
                c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }));
        let mut hs = Vec::new();
        for _ in 0..8 {
            let h = Arc::clone(&hook);
            hs.push(std::thread::spawn(move || h.run()));
        }
        let mut executed = 0;
        for h in hs {
            if h.join().unwrap().executed {
                executed += 1;
            }
        }
        assert_eq!(executed, 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
