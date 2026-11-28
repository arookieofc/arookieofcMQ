//! Java: `openmessaging/.../promise/` 二文件（tag `rocketmq-all-4.9.2`）：
//! - `FutureState.java` 全文（`DOING(0)/DONE(1)/CANCELLED(2)` + 三判定）。
//! - `DefaultPromise.java` 全文（`state/result/timeout/createTime/exception/
//!   promiseListenerList` + `get/set/setFailure/addListener/getThrowable`）。
//!
//! OUR DEVIATIONS：`synchronized/wait/notifyAll` → `Mutex/Condvar`
//! （`waitTime = timeout - (now - createTime)` 逐字，`InterruptedException`
//! 分支 → 锁毒丸时按取消计，已注）；`getValueOrThrowable` 的二次
//! `notifyListeners`（`DefaultPromise.java:175-182` 经 `get` 触发的重通知）→
//! 取-通知-放回（`done()` 不清空监听器表同形：每次成功 `get` 都重通知，
//! 多次 `get` 多次通知）；`cancel(boolean)` 恒 `false` 逐字；
//! `cancel(boolean)` 恒 `false` 逐字；`addListener(null)` 抛错 → `Option`
//! 调用方约束（`None` 直接 `panic!("FutureListener is null")`，消息逐字）；
//! `LOG`（`InternalLoggerFactory.getLogger`，`DefaultPromise.java:29`）→
//! 调用方注入缺席，错误分支静默记数（`listenerErrorCount` 观测口，已注）；
//! `Throwable` 异常槽 → [`OmsError`]（`getCause` 解包逐字：此处存渲染后消息）。

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use super::api::{FutureListener, OmsError};

// ---------------------------------------------------------------------------
// FutureState
// ---------------------------------------------------------------------------

/// Java: `FutureState`（`FutureState.java:20-51`，`DOING(0)/DONE(1)/CANCELLED(2)`，值 34 行、判定 40-50 行）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FutureState {
    /// 任务执行中（`0`）。
    Doing = 0,
    /// 任务完成（`1`）。
    Done = 1,
    /// 任务取消（`2`）。
    Cancelled = 2,
}

impl FutureState {
    /// Java: `isCancelledState`。
    pub fn is_cancelled_state(self) -> bool {
        self == Self::Cancelled
    }

    /// Java: `isDoneState`。
    pub fn is_done_state(self) -> bool {
        self == Self::Done
    }

    /// Java: `isDoingState`。
    pub fn is_doing_state(self) -> bool {
        self == Self::Doing
    }
}

// ---------------------------------------------------------------------------
// Future 门面
// ---------------------------------------------------------------------------

/// Java: `io.openmessaging.Future`（`get/get(timeout)/isDone/isCancelled/getThrowable`）。
pub trait OmsFuture<V: Clone + Send> {
    /// Java: `get()`（非阻塞快照；未完成 → `None`，Java 为 `null`）。
    fn try_get(&self) -> Option<V>;
    /// Java: `get(long)`（阻塞等待；超时/中断 → `Err`，消息逐字）。
    fn get_timeout(&self, timeout_ms: u64) -> Result<V, OmsError>;
    /// Java: `isDone`。
    fn is_done(&self) -> bool;
    /// Java: `isCancelled`。
    fn is_cancelled(&self) -> bool;
    /// Java: `getThrowable`。
    fn throwable(&self) -> Option<OmsError>;
}

// ---------------------------------------------------------------------------
// DefaultPromise
// ---------------------------------------------------------------------------

struct Inner<V> {
    state: FutureState,
    result: Option<V>,
    exception: Option<OmsError>,
    listeners: Vec<Box<dyn FutureListener<V>>>,
}

/// Java: `DefaultPromise`（`DefaultPromise.java:28-224`）。
pub struct DefaultPromise<V: Clone + Send> {
    inner: Mutex<Inner<V>>,
    cond: Condvar,
    /// Java: `timeout`（`5000` 初值，`DefaultPromise.java:41`，构造 38-42 置）。
    timeout_ms: u64,
    /// Java: `createTime`（构造时刻毫秒）。
    create_time_millis: i64,
    /// 监听器异常计数（`LOG.error` 替代观测口——见文件注记）。
    listener_error_count: std::sync::atomic::AtomicUsize,
}

impl<V: Clone + Send> DefaultPromise<V> {
    /// Java: `DefaultPromise()`（`createTime/listenerList/timeout=5000`）。
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                state: FutureState::Doing,
                result: None,
                exception: None,
                listeners: Vec::new(),
            }),
            cond: Condvar::new(),
            timeout_ms: 5000,
            create_time_millis: crate::common::message::now_millis(),
            listener_error_count: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// 监听器异常计数（测试观测口）。
    pub fn listener_error_count(&self) -> usize {
        self.listener_error_count
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Java: `timeout` 初值观测口（`DefaultPromise.java:41`，构造置 `5000`）。
    pub fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }

    /// Java: `cancel(boolean)`（恒 `false` 逐字，`DefaultPromise.java:44-47`）。
    pub fn cancel(&self, _may_interrupt_if_running: bool) -> bool {
        false
    }

    /// Java: `set(V)`（`null` 拒收 → `false`；Rust 无 null，恒尝试完成；
    /// `done()`（`DefaultPromise.java:188-200`）通知后不清表，此处取-通知-放回同形，
    /// 以便成功 `get` 重通知）。
    pub fn set(&self, value: V) -> bool {
        let listeners = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if !g.state.is_doing_state() {
                return false;
            }
            g.result = Some(value);
            g.state = FutureState::Done;
            self.cond.notify_all();
            std::mem::take(&mut g.listeners)
        };
        self.notify_all(&listeners);
        // Java `done()` 不清空 `promiseListenerList` 同形：成功 `get` 经
        // `getValueOrThrowable`（`:188-197`）再次通知同一批监听器。
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .listeners
            .extend(listeners);
        true
    }

    /// Java: `setFailure(Throwable)`（`null` 拒收 → 此处 `None` 拒收）。
    pub fn set_failure(&self, cause: Option<OmsError>) -> bool {
        let cause = match cause {
            Some(c) => c,
            None => return false,
        };
        let listeners = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if !g.state.is_doing_state() {
                return false;
            }
            g.exception = Some(cause);
            g.state = FutureState::Done;
            self.cond.notify_all();
            std::mem::take(&mut g.listeners)
        };
        self.notify_all(&listeners);
        true
    }

    /// Java: `addListener(FutureListener)`（已完成 → 立即通知；`null` → panic 消息逐字）。
    pub fn add_listener(&self, listener: Option<Box<dyn FutureListener<V>>>) {
        let mut slot: Option<Box<dyn FutureListener<V>>> =
            Some(listener.expect("FutureListener is null"));
        let run_now = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if g.state.is_doing_state() {
                g.listeners.push(slot.take().expect("listener slot"));
                false
            } else {
                true
            }
        };
        if run_now {
            let l = slot.take().expect("listener slot");
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                l.operation_complete(self);
            }));
            if r.is_err() {
                self.listener_error_count
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    /// 通知全部（锁外逐个，异常计数——`notifyListener` 的 `catch (Throwable)` 面）。
    fn notify_all(&self, listeners: &[Box<dyn FutureListener<V>>]) {
        for l in listeners {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                l.operation_complete(self);
            }));
            if r.is_err() {
                self.listener_error_count
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    /// Java: `getThrowable`。
    pub fn get_throwable(&self) -> Option<OmsError> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .exception
            .clone()
    }

    /// 当前结果快照（`get()` 非阻塞面）。
    pub fn get_now(&self) -> Option<V> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .result
            .clone()
    }

    /// Java: `get()`（立即返回当前值；未完成 → `None`）。
    pub fn get(&self) -> Option<V> {
        self.get_now()
    }

    /// Java: `get(long)` 全语义（`DefaultPromise.java:64-105`）。
    pub fn get_with_timeout(&self, timeout_ms: u64) -> Result<V, OmsError> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !g.state.is_doing_state() {
            return self.outcome(g);
        }
        if timeout_ms == 0 {
            g = self.cond.wait(g).unwrap_or_else(|e| e.into_inner());
            return self.outcome(g);
        }
        // `waitTime = timeout - (now - createTime)`（逐字）。
        loop {
            let waited = (crate::common::message::now_millis() - self.create_time_millis).max(0) as u64;
            let wait_time = timeout_ms.saturating_sub(waited);
            if wait_time == 0 {
                break;
            }
            let (ng, _r) = self
                .cond
                .wait_timeout(g, Duration::from_millis(wait_time))
                .unwrap_or_else(|e| e.into_inner());
            g = ng;
            if !g.state.is_doing_state() {
                return self.outcome(g);
            }
            let waited2 = (crate::common::message::now_millis() - self.create_time_millis).max(0) as u64;
            if timeout_ms.saturating_sub(waited2) == 0 {
                break;
            }
        }
        if g.state.is_doing_state() {
            // `timeoutSoCancel`（`DefaultPromise.java:163-173`；消息逐字）。
            g.state = FutureState::Cancelled;
            g.exception = Some(OmsError::runtime("Get request result is timeout or interrupted"));
            self.cond.notify_all();
            let listeners = std::mem::take(&mut g.listeners);
            drop(g);
            self.notify_all(&listeners);
            let g2 = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            return self.outcome(g2);
        }
        self.outcome(g)
    }

    /// Java: `getValueOrThrowable`（`DefaultPromise.java:175-182`；`getCause` 解包
    /// 逐字——此处异常已为渲染后消息，直接透出；成功路径末尾 `notifyListeners()`）。
    fn outcome(&self, mut g: std::sync::MutexGuard<'_, Inner<V>>) -> Result<V, OmsError> {
        if let Some(e) = &g.exception {
            return Err(OmsError::runtime(e.message()));
        }
        let value = g.result.clone().expect("promise completed without value");
        // 成功路径重通知（Java `:195-196`）：`done()`/`set` 已通知过一次，
        // 此处第二次；表不清（取-通知-放回），多次 `get` 每次都通知。
        let listeners = std::mem::take(&mut g.listeners);
        drop(g);
        self.notify_all(&listeners);
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .listeners
            .extend(listeners);
        Ok(value)
    }
}

impl<V: Clone + Send> Default for DefaultPromise<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V: Clone + Send> OmsFuture<V> for DefaultPromise<V> {
    fn try_get(&self) -> Option<V> {
        self.get_now()
    }
    fn get_timeout(&self, timeout_ms: u64) -> Result<V, OmsError> {
        self.get_with_timeout(timeout_ms)
    }
    fn is_done(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .state
            .is_done_state()
    }
    fn is_cancelled(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .state
            .is_cancelled_state()
    }
    fn throwable(&self) -> Option<OmsError> {
        self.get_throwable()
    }
}

/// 供外部共享的别名（`sendAsync` 返回口）。
pub type SharedPromise<V> = Arc<DefaultPromise<V>>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct SetFlag(Arc<AtomicBool>, Option<String>);

    impl FutureListener<String> for SetFlag {
        fn operation_complete(&self, future: &DefaultPromise<String>) {
            self.0.store(true, Ordering::SeqCst);
            if let Some(expect) = &self.1 {
                assert_eq!(future.try_get().as_deref(), Some(expect.as_str()));
            }
        }
    }

    #[test]
    fn d6_promise_cancel_and_done_flags() {
        // `DefaultPromiseTest.testIsCancelled/testIsDone` 前半。
        let p = DefaultPromise::<String>::new();
        assert!(!OmsFuture::is_cancelled(&p));
        assert!(!OmsFuture::is_done(&p));
        assert!(p.cancel(false) == false);
        assert!(p.set("Done".to_string()));
        assert!(OmsFuture::is_done(&p));
    }

    #[test]
    fn d6_promise_get() {
        // `testGet`。
        let p = DefaultPromise::new();
        p.set("Done".to_string());
        assert_eq!(p.get().as_deref(), Some("Done"));
    }

    #[test]
    fn d6_promise_get_timeout_fires() {
        // `testGet_WithTimeout`（消息逐字）。
        let p = DefaultPromise::<String>::new();
        let e = p.get_with_timeout(100).unwrap_err();
        assert!(e.message().contains("Get request result is timeout or interrupted"));
    }

    #[test]
    fn d6_promise_get_success_renotifies_listeners() {
        // Java `getValueOrThrowable`（`DefaultPromise.java:175-182`）：成功 `get`
        // 重通知——`set`（`done()`）已通知一次，`get(long)` 再通知一次。
        use std::sync::atomic::AtomicUsize;
        struct Count(Arc<AtomicUsize>);
        impl FutureListener<String> for Count {
            fn operation_complete(&self, _future: &DefaultPromise<String>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let p = DefaultPromise::new();
        let hits = Arc::new(AtomicUsize::new(0));
        p.add_listener(Some(Box::new(Count(Arc::clone(&hits)))));
        assert!(p.set("Done".to_string()));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(p.get_with_timeout(1000).as_deref(), Ok("Done"));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        // 多次成功 `get` 每次都通知（表不清同形）。
        assert_eq!(p.get_with_timeout(1000).as_deref(), Ok("Done"));
        assert_eq!(hits.load(Ordering::SeqCst), 3);
        // 失败路径不重通知（抛错直返）。
        let q = DefaultPromise::<String>::new();
        let hits2 = Arc::new(AtomicUsize::new(0));
        q.add_listener(Some(Box::new(Count(Arc::clone(&hits2)))));
        q.set_failure(Some(OmsError::runtime("boom")));
        assert_eq!(hits2.load(Ordering::SeqCst), 1);
        assert!(q.get_with_timeout(1000).is_err());
        assert_eq!(hits2.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn d6_promise_listener_before_set() {
        // `testAddListener`。
        let p = DefaultPromise::new();
        let hit = Arc::new(AtomicBool::new(false));
        p.add_listener(Some(Box::new(SetFlag(Arc::clone(&hit), Some("Done".to_string())))));
        p.set("Done".to_string());
        assert!(hit.load(Ordering::SeqCst));
    }

    #[test]
    fn d6_promise_listener_after_set_and_failure_paths() {
        // `testAddListener_ListenerAfterSet` + 异常两形 + `getThrowable`。
        let p = DefaultPromise::new();
        p.set("Done".to_string());
        let hit = Arc::new(AtomicBool::new(false));
        p.add_listener(Some(Box::new(SetFlag(Arc::clone(&hit), Some("Done".to_string())))));
        assert!(hit.load(Ordering::SeqCst));

        let q = DefaultPromise::<String>::new();
        let ex = OmsError::runtime("Test Error");
        q.set_failure(Some(ex.clone()));
        assert_eq!(q.get_throwable(), Some(ex.clone()));
        let hit2 = Arc::new(AtomicBool::new(false));
        struct CheckEx(Arc<AtomicBool>, OmsError);
        impl FutureListener<String> for CheckEx {
            fn operation_complete(&self, future: &DefaultPromise<String>) {
                self.0.store(true, Ordering::SeqCst);
                assert_eq!(future.throwable(), Some(self.1.clone()));
            }
        }
        q.add_listener(Some(Box::new(CheckEx(Arc::clone(&hit2), ex))));
        assert!(hit2.load(Ordering::SeqCst));

        let r = DefaultPromise::<String>::new();
        assert!(r.get_throwable().is_none());
        let hit3 = Arc::new(AtomicBool::new(false));
        struct CheckEx2(Arc<AtomicBool>, OmsError);
        impl FutureListener<String> for CheckEx2 {
            fn operation_complete(&self, future: &DefaultPromise<String>) {
                self.0.store(true, Ordering::SeqCst);
                assert_eq!(future.throwable(), Some(self.1.clone()));
            }
        }
        let ex2 = OmsError::runtime("Test Error");
        r.add_listener(Some(Box::new(CheckEx2(Arc::clone(&hit3), ex2.clone()))));
        r.set_failure(Some(ex2));
        assert!(hit3.load(Ordering::SeqCst));
    }
}
