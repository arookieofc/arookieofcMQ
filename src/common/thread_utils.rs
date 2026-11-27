//! 线程工具 —— 1:1 对齐 `org.apache.rocketmq.common.utils.ThreadUtils`
//!（`common/src/main/java/org/apache/rocketmq/common/utils/ThreadUtils.java`，
//! tag 42df791：工厂命名 + 线程构造 + join 关停；执行器创建方法见偏差）。
//!
//! 对齐表（Java 行号为 tag 内文件行）：
//! - `newThreadFactory/processName/isDaemon` → [`thread_name`]（`"Remoting-{process}_{idx}"`）
//!   + [`new_generic_thread_factory`] 计数器（`AtomicU32` 序号；三参重载的 threads 段
//!   见 [`thread_name_with_threads`]）。
//! - `newThread(name, runnable, daemon)` → [`spawn_named`]（未启动线程不可移植；
//!   直接 `Builder::spawn` 启动 + daemon 设置 + 未捕获异常记 `eprintln!`
//!   对应 Java `log.error("Uncaught exception in thread ...")`）。
//! - `shutdownGracefully(Thread, timeout)` → [`shutdown_gracefully`]（`isAlive/join`
//!   语义：`JoinHandle::is_finished` 判定 + `join` 等待；超时不可打断，见偏差）。
//!
//! DEVIATIONS（std-only，无 `java.util.concurrent`）：
//! - `newThreadPoolExecutor/newSingleThreadExecutor/newSingleThreadScheduledExecutor/
//!   newFixedThreadScheduledPool`（线程池/定时器创建）无 std 对等物：调用方用
//!   `common::executor::CallerRunsThreadPool`（既有 C 系对齐）或按需 `spawn_named`；
//!   此处仅保留命名/构造/关停三纯件。
//! - `shutdownGracefully` 的超时 join：std `JoinHandle::join` 不可超时，
//!   `timeout_millis == 0` 即直接 join；非零超时轮询 `is_finished` 到期后放弃等待
//!   （线程继续跑，Java `join(timeout)` 同样不打断）。

use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::JoinHandle;

/// Java: `newGenericThreadFactory(processName, isDaemon)` 的线程名格式
/// —— `String.format("%s_%d", "Remoting-" + processName, index)`。
/// 此处置 `"Remoting-"` 前缀（Java: `newThreadFactory` 内 `"Remoting-" + processName`）。
pub fn thread_name(process_name: &str, index: u32) -> String {
    format!("Remoting-{}_{}", process_name, index)
}

/// Java: `newGenericThreadFactory(processName, threads, isDaemon)` 的三参格式
/// —— `"%s_%d_%d"`（process/threads/index）。
pub fn thread_name_with_threads(process_name: &str, threads: u32, index: u32) -> String {
    format!("Remoting-{}_{}_{}", process_name, threads, index)
}

/// Java: `newGenericThreadFactory` 的序号计数器（`AtomicInteger threadIndex`）
/// + daemon 标记的调用方侧载体。
#[derive(Debug)]
pub struct GenericThreadFactory {
    process_name: String,
    is_daemon: bool,
    index: AtomicU32,
}

impl GenericThreadFactory {
    /// Java: `newThreadFactory(processName, isDaemon)`（经 `newGenericThreadFactory`）。
    pub fn new(process_name: &str, is_daemon: bool) -> Self {
        Self {
            process_name: process_name.to_string(),
            is_daemon,
            index: AtomicU32::new(0),
        }
    }

    /// 下一个线程名（序号自增，`getAndIncrement` 语义）。
    pub fn next_name(&self) -> String {
        let idx = self.index.fetch_add(1, Ordering::SeqCst) + 1;
        thread_name(&self.process_name, idx)
    }

    /// 是否 daemon（std 线程均为非 daemon 语义标记；调用方据此决定是否 detach，
    /// 见 [`spawn_named`] 偏差注记）。
    pub fn is_daemon(&self) -> bool {
        self.is_daemon
    }
}

/// Java: `ThreadUtils#newThread(name, runnable, daemon)` —— `Builder::name` 命名 +
/// 未捕获异常记 `eprintln!`（对应 Java `UncaughtExceptionHandler` 的 error 日志），
/// 记完恢复 unwind：`JoinHandle::join` 得 `Err`（线程死、进程活，与 Java
/// handler 只记日志、线程终止、进程继续同语义；绝不 `abort`）。
/// daemon：std 无 daemon 线程；`daemon == true` 时返回的 handle 由调用方决定
/// 是否 `forget`（进程退出不等待）或 join（默认行为）。
pub fn spawn_named<F, T>(
    name: &str,
    daemon: bool,
    f: F,
) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let name = name.to_string();
    let _ = daemon;
    std::thread::Builder::new().name(name.clone()).spawn(move || {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
        match result {
            Ok(v) => v,
            Err(e) => {
                let payload = e
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_else(|| "<non-string panic>".to_string());
                eprintln!("Uncaught exception in thread '{}': {}", name, payload);
                std::panic::resume_unwind(e);
            }
        }
    })
}

/// 共享工厂 spawn（`next_name` 命名 + daemon 透传）。
pub fn spawn_with_factory<F, T>(
    factory: &GenericThreadFactory,
    f: F,
) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    spawn_named(&factory.next_name(), factory.is_daemon(), f)
}

/// Java: `shutdownGracefully(Thread t, long timeout)` —— 已结束即返；
/// `timeout == 0` 直接 join；否则轮询 `is_finished` 至超时（见模块偏差）。
pub fn shutdown_gracefully<T>(handle: Option<JoinHandle<T>>, timeout_millis: u64) -> bool {
    let Some(handle) = handle else {
        return true;
    };
    if timeout_millis == 0 {
        return handle.join().is_ok();
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_millis);
    while std::time::Instant::now() < deadline {
        if handle.is_finished() {
            return handle.join().is_ok();
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    handle.is_finished()
}

/// Java: `newThreadFactory(processName, isDaemon)` 的 `"Remoting-"` 前缀约定冒烟。
pub fn remoting_prefix() -> &'static str {
    "Remoting-"
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    // Java 命名格式："Remoting-{process}_{idx}" / 三参 "%s_%d_%d"。
    #[test]
    fn thread_name_formats() {
        let f = GenericThreadFactory::new("TestProc", true);
        assert_eq!(f.next_name(), "Remoting-TestProc_1");
        assert_eq!(f.next_name(), "Remoting-TestProc_2");
        assert!(f.is_daemon());
        assert_eq!(thread_name_with_threads("P", 4, 7), "Remoting-P_4_7");
        assert_eq!(remoting_prefix(), "Remoting-");
    }

    // Java newThread：命名线程执行 + shutdownGracefully join 回收。
    #[test]
    fn spawn_and_shutdown() {
        let ran = Arc::new(AtomicU32::new(0));
        let c = Arc::clone(&ran);
        let h = spawn_named("d4-thread-test", false, move || {
            c.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
        assert_eq!(h.thread().name(), Some("d4-thread-test"));
        assert!(shutdown_gracefully(Some(h), 5_000));
        assert_eq!(ran.load(Ordering::SeqCst), 1);
        assert!(shutdown_gracefully::<()>(None, 0));
    }

    // Java UncaughtExceptionHandler 只记日志、线程终止、进程继续：
    // 子线程 panic 不得 abort 进程；join 得 Err，进程存活、后续断言照跑。
    #[test]
    fn spawn_panic_does_not_abort_process() {
        let h = spawn_named("d4-panic-test", false, move || {
            panic!("boom-test-payload");
        })
        .unwrap();
        let res = h.join();
        assert!(res.is_err(), "panicking thread must yield Err, not abort");
        // 进程存活证明：能继续执行。
        assert_eq!(1 + 1, 2);
    }

    // Java shutdownGracefully 工厂 spawn 路径。
    #[test]
    fn factory_spawn_path() {
        let f = GenericThreadFactory::new("Fac", false);
        let h = spawn_with_factory(&f, || 42).unwrap();
        assert!(h.thread().name().unwrap().starts_with("Remoting-Fac_"));
        assert!(shutdown_gracefully(Some(h), 5_000));
    }
}
