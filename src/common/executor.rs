//! 可配置 CallerRuns 线程池 —— 1:1 对齐 `java.util.concurrent.ThreadPoolExecutor`
//! 在事务链路中的两种实例化（构造参数逐一对齐 Java 原文）：
//!
//! | 实例 | core | max | keepAlive | queue | 拒绝策略 | 线程名 |
//! |---|---|---|---|---|---|
//! | broker 回查 `AbstractTransactionalMessageCheckListener#executorService` | 2 | 5 | 100s | 2000 | `CallerRunsPolicy` | `Transaction-msg-check-thread` |
//! | client 回查 `DefaultMQProducerImpl#checkExecutor`（`initTransactionEnv` + `TransactionMQProducer` 默认 1/1/2000） | 1 | 1 | 60s | 2000 | 默认（队列恒 2000，满时提交方无界等待——此处同样 CallerRuns） | 业务方指定 |
//!
//! Java 语义（`ThreadPoolExecutor#execute` 原文顺序）：
//! worker 数 < core → 起新线程；否则入队；队满且 worker 数 < max →
//! 起非核心线程（空闲 keepAlive 后退出）；否则拒绝策略——
//! broker 侧为 `CallerRunsPolicy`（调用方线程直接执行）。

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

type Task = Box<dyn FnOnce() + Send + 'static>;

struct State {
    queue: VecDeque<Task>,
    workers: usize,
    shutdown: bool,
}

struct Inner {
    state: Mutex<State>,
    cvar: Condvar,
}

/// Java: `new ThreadPoolExecutor(core, max, keepAlive, unit, queue, factory, handler)`
pub struct CallerRunsThreadPool {
    inner: Arc<Inner>,
    core_size: usize,
    max_size: usize,
    keep_alive: Duration,
    capacity: usize,
    thread_name: String,
}

impl CallerRunsThreadPool {
    /// Java: `new ThreadPoolExecutor(...)` —— 线程按需起（`execute` 时 `addWorker`），
    /// 此处同样惰性创建（`submit` 时）。
    pub fn new(
        core_size: usize,
        max_size: usize,
        keep_alive: Duration,
        capacity: usize,
        thread_name: &str,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State {
                    queue: VecDeque::new(),
                    workers: 0,
                    shutdown: false,
                }),
                cvar: Condvar::new(),
            }),
            core_size,
            max_size: max_size.max(core_size),
            keep_alive,
            capacity,
            thread_name: thread_name.to_string(),
        }
    }

    /// Java: `executorService.execute/submit(task)`（`checkExecutor.submit(request)`、
    /// `resolveHalfMsg` 的 `executorService.execute`）。
    /// 队满且满员时调用方直接执行（`CallerRunsPolicy#rejectedExecution`）；
    /// 已 `shutdown` 后仍提交同样调用方执行（Java 抛 RejectedExecutionException，
    /// 此处为不丢任务退化——调用路径 shutdown 后不再提交）。
    pub fn submit<F>(&self, task: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let task: Task = Box::new(task);
        enum Decision {
            Spawned,
            Queued,
            CallerRuns(Task),
        }
        let decision = {
            let mut state = self.inner.state.lock().unwrap();
            if state.shutdown {
                Decision::CallerRuns(task)
            } else if state.workers < self.core_size {
                // Java: workerCount < corePoolSize → addWorker（核心线程）
                state.workers += 1;
                self.spawn_worker(true, task);
                Decision::Spawned
            } else if state.queue.len() < self.capacity {
                // Java: offer(queue) 成功
                state.queue.push_back(task);
                self.inner.cvar.notify_one();
                Decision::Queued
            } else if state.workers < self.max_size {
                // Java: 队满但 workerCount < maximumPoolSize → addWorker（非核心）
                state.workers += 1;
                self.spawn_worker(false, task);
                Decision::Spawned
            } else {
                // Java: CallerRunsPolicy —— 调用方线程直接执行
                Decision::CallerRuns(task)
            }
        };
        if let Decision::CallerRuns(t) = decision {
            t();
        }
    }

    fn spawn_worker(&self, is_core: bool, first: Task) {
        let inner = self.inner.clone();
        let name = self.thread_name.clone();
        let keep_alive = self.keep_alive;
        // 首任务由新线程与 spawn 失败回退共享：spawn 成功则线程取走，
        // 失败则回退分支取回执行（任务不丢）。
        let first = std::sync::Arc::new(Mutex::new(Some(first)));
        let first_in_thread = first.clone();
        let started = std::thread::Builder::new()
            .name(name)
            .spawn(move || {
                // Java: runWorker —— 首任务（addWorker 的 firstTask）先跑
                if let Some(t) = first_in_thread.lock().unwrap().take() {
                    run_guarded(t);
                }
                if is_core {
                    // Java: 核心线程 `getTask()` 无超时阻塞（allowCoreThreadTimeOut=false）
                    loop {
                        let task = {
                            let mut state = inner.state.lock().unwrap();
                            while state.queue.is_empty() && !state.shutdown {
                                state = inner.cvar.wait(state).unwrap();
                            }
                            if state.queue.is_empty() && state.shutdown {
                                state.workers -= 1;
                                return;
                            }
                            state.queue.pop_front().expect("non-empty")
                        };
                        run_guarded(task);
                    }
                } else {
                    // Java: 非核心线程 `poll(keepAlive)` 超时即退出
                    loop {
                        let task = {
                            let mut state = inner.state.lock().unwrap();
                            while state.queue.is_empty() && !state.shutdown {
                                let (s, timeout) =
                                    inner.cvar.wait_timeout(state, keep_alive).unwrap();
                                state = s;
                                if timeout.timed_out() {
                                    state.workers -= 1;
                                    return;
                                }
                            }
                            if state.queue.is_empty() && state.shutdown {
                                state.workers -= 1;
                                return;
                            }
                            state.queue.pop_front().expect("non-empty")
                        };
                        run_guarded(task);
                    }
                }
            });
        if started.is_err() {
            // 起线程失败（资源耗尽）：退化为调用方执行 + 回补计数
            let mut state = self.inner.state.lock().unwrap();
            state.workers = state.workers.saturating_sub(1);
            drop(state);
            if let Some(t) = first.lock().unwrap().take() {
                run_guarded(t);
            }
        }
    }

    /// 存活 worker 数（测试可观测）。
    pub fn worker_count(&self) -> usize {
        self.inner.state.lock().unwrap().workers
    }

    /// Java: `shutdown()` —— 不再接新任务，存量排空后线程退出。
    /// （`AbstractTransactionalMessageCheckListener#shutDown`、
    /// `DefaultMQProducerImpl#destroyTransactionEnv`）
    pub fn shutdown(&self) {
        let mut state = self.inner.state.lock().unwrap();
        state.shutdown = true;
        self.inner.cvar.notify_all();
    }
}

/// 任务内 panic 不杀 worker（Java 侧任务异常由提交方日志消化，
/// `resolveHalfMsg` 的 try/catch 即此；此处兜底保证线程存活）。
fn run_guarded(task: Task) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(task));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn wait_for(cond: impl Fn() -> bool) {
        let start = std::time::Instant::now();
        while !cond() {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "等待任务执行超时"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// 基本：提交的任务全部执行。
    #[test]
    fn all_submitted_tasks_run() {
        let pool = CallerRunsThreadPool::new(2, 5, Duration::from_secs(100), 2000, "t");
        let done = Arc::new(AtomicUsize::new(0));
        for _ in 0..20 {
            let d = done.clone();
            pool.submit(move || {
                d.fetch_add(1, Ordering::SeqCst);
            });
        }
        wait_for(|| done.load(Ordering::SeqCst) == 20);
        pool.shutdown();
    }

    /// 队满且满员 → CallerRunsPolicy（调用方线程直接执行，submit 返回时已完成）。
    #[test]
    fn caller_runs_when_full() {
        // core=1/max=1/queue=0：首任务起 worker（首任务阻塞占住 worker），
        // 次任务队满（0 容量）且满员 → 调用方直接执行。
        let pool = CallerRunsThreadPool::new(1, 1, Duration::from_secs(100), 0, "t");
        let gate = Arc::new(std::sync::Barrier::new(2));
        let g = gate.clone();
        pool.submit(move || {
            g.wait(); // 占住唯一的 worker
            g.wait();
        });
        wait_for(|| pool.worker_count() == 1);
        let ran = Arc::new(AtomicUsize::new(0));
        let r = ran.clone();
        pool.submit(move || {
            r.fetch_add(1, Ordering::SeqCst);
        });
        // CallerRuns：submit 返回前任务已执行完（无需等待）
        assert_eq!(ran.load(Ordering::SeqCst), 1, "队满满员须调用方直接执行");
        gate.wait();
        gate.wait();
        pool.shutdown();
    }

    /// 非核心线程空闲 keepAlive 后退出（worker 数回落）。
    #[test]
    fn non_core_workers_time_out() {
        let pool = CallerRunsThreadPool::new(1, 3, Duration::from_millis(50), 0, "t");
        // 占住核心 worker，迫使后续任务起非核心线程
        let gate = Arc::new(std::sync::Barrier::new(2));
        let g = gate.clone();
        pool.submit(move || {
            g.wait();
            g.wait();
        });
        wait_for(|| pool.worker_count() == 1);
        let done = Arc::new(AtomicUsize::new(0));
        for _ in 0..2 {
            let d = done.clone();
            pool.submit(move || {
                d.fetch_add(1, Ordering::SeqCst);
            });
        }
        gate.wait();
        gate.wait();
        wait_for(|| done.load(Ordering::SeqCst) == 2);
        wait_for(|| pool.worker_count() == 1);
        pool.shutdown();
    }
}
