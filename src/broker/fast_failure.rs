//! broker 快失败 —— 1:1 对齐 `org.apache.rocketmq.broker.latency`（tag 42df791）。
//!
//! | Rust 项 | Java 源 |
//! |---------|---------|
//! | [`FutureTaskExt`] | `broker/latency/FutureTaskExt.java` 全文（`runnable` 持有 + `getRunnable`） |
//! | [`BrokerFastFailure`] | `broker/latency/BrokerFastFailure.java` 全文 |
//! | [`FastFailureThresholds`] | `common/.../BrokerConfig.java:122-126`（`brokerFastFailureEnable/waitTimeMills*` 默认值） |
//! | [`FastFailureQueues`] | `BrokerController#getSend/Pull/Heartbeat/EndTransactionThreadPoolQueue` 四队列束 |
//!
//! 方法对齐（`BrokerFastFailure.java` 行号）：
//! - `castRunnable` → [`cast_runnable`]（`FutureTaskExt → RequestTask` 拆包）。
//! - `cleanExpiredRequestInQueue` → [`BrokerFastFailure::clean_expired_request_in_queue`]
//!  （peek-头判定：空/`stopRun`/未超时即停；超时摘除 + `stopRun` + `SYSTEM_BUSY`）。
//! - `cleanExpiredRequest` → [`BrokerFastFailure::clean_expired_request`]
//!  （`isOSPageCacheBusy` 时排空 send 队列 `[PCBUSY_CLEAN_QUEUE]` + 四队列超时清理）。
//! - `start/shutdown`（`scheduleAtFixedRate(clean, 1s 初延/10ms 周期)`）→ 无 executor，
//!   调用方按 [`FAST_FAILURE_INITIAL_DELAY_MILLIS`]/[`FAST_FAILURE_PERIOD_MILLIS`]
//!   周期驱动 `clean_expired_request`（见 C5 调用方驱动先例）。
//!
//! DEVIATIONS（std-only）：四线程池队列在此以 `VecDeque<RequestTask>` 建模
//! （Java `BlockingQueue<Runnable<FutureTaskExt>>`；`castRunnable` 拆包形状保留，
//! 队列内即 `RequestTask` 本体）。

use std::collections::VecDeque;

use crate::remoting::command::ResponseCode;
use crate::remoting::request_task::RequestTask;

/// Java: `BrokerFastFailure#start`（`scheduleAtFixedRate` 初延 1000ms）。
pub const FAST_FAILURE_INITIAL_DELAY_MILLIS: u64 = 1000;
/// Java: 同上（周期 10ms）。
pub const FAST_FAILURE_PERIOD_MILLIS: u64 = 10;

/// Java: `common/.../BrokerConfig.java:122-126` —— `brokerFastFailureEnable = true`；
/// `waitTimeMillsInSendQueue = 200`；`waitTimeMillsInPullQueue = 5*1000`；
/// `waitTimeMillsInHeartbeatQueue = 31*1000`；`waitTimeMillsInTransactionQueue = 3*1000`。
#[derive(Debug, Clone)]
pub struct FastFailureThresholds {
    /// Java: `BrokerConfig#brokerFastFailureEnable`（默认 true）。
    pub enabled: bool,
    /// Java: `getWaitTimeMillsInSendQueue()`（默认 200）。
    pub wait_send_queue_millis: u64,
    /// Java: `getWaitTimeMillsInPullQueue()`（默认 5000）。
    pub wait_pull_queue_millis: u64,
    /// Java: `getWaitTimeMillsInHeartbeatQueue()`（默认 31000）。
    pub wait_heartbeat_queue_millis: u64,
    /// Java: `getWaitTimeMillsInTransactionQueue()`（默认 3000）。
    pub wait_transaction_queue_millis: u64,
}

impl Default for FastFailureThresholds {
    fn default() -> Self {
        Self {
            enabled: true,
            wait_send_queue_millis: 200,
            wait_pull_queue_millis: 5_000,
            wait_heartbeat_queue_millis: 31_000,
            wait_transaction_queue_millis: 3_000,
        }
    }
}

/// Java: `BrokerController` 四线程池队列束（`getSend/Pull/Heartbeat/EndTransactionThreadPoolQueue`）。
#[derive(Debug, Default)]
pub struct FastFailureQueues {
    /// Java: `getSendThreadPoolQueue()`.
    pub send: VecDeque<RequestTask>,
    /// Java: `getPullThreadPoolQueue()`.
    pub pull: VecDeque<RequestTask>,
    /// Java: `getHeartbeatThreadPoolQueue()`.
    pub heartbeat: VecDeque<RequestTask>,
    /// Java: `getEndTransactionThreadPoolQueue()`.
    pub end_transaction: VecDeque<RequestTask>,
}

/// Java: `org.apache.rocketmq.broker.latency.FutureTaskExt`
/// （`FutureTask<V>` 包装 + `runnable` 透出；`castRunnable` 经 `getRunnable()` 取回
/// `RequestTask`）。std-only 无 Future：保留“包装 + 拆包”形状，执行体即 `RequestTask`。
#[derive(Debug)]
pub struct FutureTaskExt {
    runnable: Option<RequestTask>,
}

impl FutureTaskExt {
    /// Java: `FutureTaskExt(Runnable runnable, V result)` 构造器（`runnable` 可空分支覆盖
    /// `FutureTaskExt(Callable)` 的 `runnable = null` 情形）。
    pub fn new(runnable: Option<RequestTask>) -> Self {
        Self { runnable }
    }

    /// Java: `getRunnable()`.
    pub fn get_runnable(&self) -> Option<&RequestTask> {
        self.runnable.as_ref()
    }
}

/// Java: `BrokerFastFailure#castRunnable(Runnable)` —— `FutureTaskExt` 拆出
/// `RequestTask`，异常返 null（此处 `None`）。
pub fn cast_runnable(ext: Option<&FutureTaskExt>) -> Option<&RequestTask> {
    ext?.get_runnable()
}

/// Java: `org.apache.rocketmq.broker.latency.BrokerFastFailure`
/// （构造器注入 `BrokerController`；此处注入阈值，store 繁忙位由调用方传入）。
#[derive(Debug, Clone)]
pub struct BrokerFastFailure {
    /// Java: `brokerController.getBrokerConfig()` 相关阈值。
    pub thresholds: FastFailureThresholds,
}

impl BrokerFastFailure {
    /// 阈值注入构造（Java: `BrokerFastFailure(brokerController)`）。
    pub fn new(thresholds: FastFailureThresholds) -> Self {
        Self { thresholds }
    }

    /// Java: `cleanExpiredRequestInQueue(blockingQueue, maxWaitTimeMillsInQueue)` 全文——
    /// 循环 peek 队头：空则停；`rt == null || rt.isStopRun()` 则停；
    /// `behind = now - createTimestamp >= max` 时摘除 + `stopRun` +
    /// `returnResponse(SYSTEM_BUSY, "[TIMEOUT_CLEAN_QUEUE]...")`；否则停。
    /// 返回快失败响应（调用方写回 channel）。
    pub fn clean_expired_request_in_queue(
        &self,
        queue: &mut VecDeque<RequestTask>,
        max_wait_millis: u64,
        now_millis: i64,
    ) -> Vec<crate::remoting::command::RemotingCommand> {
        let mut responses = Vec::new();
        loop {
            let expired = match queue.front() {
                None => break,
                Some(front) => {
                    if front.is_stop_run() {
                        break;
                    }
                    let behind = now_millis.saturating_sub(front.create_timestamp());
                    if behind >= max_wait_millis as i64 {
                        behind
                    } else {
                        break;
                    }
                }
            };
            if let Some(task) = queue.pop_front() {
                task.set_stop_run(true);
                // Java 原文：`"[TIMEOUT_CLEAN_QUEUE]broker busy, start flow control for a
                // while, period in queue: %sms, size of queue: %d"`。
                let remark = format!(
                    "[TIMEOUT_CLEAN_QUEUE]broker busy, start flow control for a while, period in queue: {}ms, size of queue: {}",
                    expired,
                    queue.len()
                );
                responses.push(task.return_response(ResponseCode::SystemBusy, remark));
            } else {
                break;
            }
        }
        responses
    }

    /// Java: `cleanExpiredRequest()` 全文 —— `brokerConfig.isBrokerFastFailureEnable()`
    ///（此处 `thresholds.enabled`）为前提由调用方判定；`store.isOSPageCacheBusy()`
    ///（此处 `store_busy` 入参）时排空 send 队列（`[PCBUSY_CLEAN_QUEUE]`），
    /// 随后四队列各按阈值清理。
    pub fn clean_expired_request(
        &self,
        store_busy: bool,
        queues: &mut FastFailureQueues,
        now_millis: i64,
    ) -> Vec<crate::remoting::command::RemotingCommand> {
        let mut responses = Vec::new();
        if store_busy {
            // Java: `while (isOSPageCacheBusy()) { poll send; null→break; returnResponse
            // (SYSTEM_BUSY, "[PCBUSY_CLEAN_QUEUE]...") }`。
            while let Some(task) = queues.send.pop_front() {
                let period = now_millis.saturating_sub(task.create_timestamp());
                // Java 原文：`"[PCBUSY_CLEAN_QUEUE]broker busy, start flow control for a
                // while, period in queue: %sms, size of queue: %d"`。
                let remark = format!(
                    "[PCBUSY_CLEAN_QUEUE]broker busy, start flow control for a while, period in queue: {}ms, size of queue: {}",
                    period,
                    queues.send.len()
                );
                responses.push(task.return_response(ResponseCode::SystemBusy, remark));
            }
        }
        responses.extend(self.clean_expired_request_in_queue(
            &mut queues.send,
            self.thresholds.wait_send_queue_millis,
            now_millis,
        ));
        responses.extend(self.clean_expired_request_in_queue(
            &mut queues.pull,
            self.thresholds.wait_pull_queue_millis,
            now_millis,
        ));
        responses.extend(self.clean_expired_request_in_queue(
            &mut queues.heartbeat,
            self.thresholds.wait_heartbeat_queue_millis,
            now_millis,
        ));
        responses.extend(self.clean_expired_request_in_queue(
            &mut queues.end_transaction,
            self.thresholds.wait_transaction_queue_millis,
            now_millis,
        ));
        responses
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn task(opaque: i32, ts: i64) -> RequestTask {
        RequestTask::new(Arc::new(|| {}), 1, opaque, ts)
    }

    fn failure() -> BrokerFastFailure {
        BrokerFastFailure::new(FastFailureThresholds::default())
    }

    // Java 默认值（BrokerConfig.java:122-126）。
    #[test]
    fn thresholds_match_broker_config_defaults() {
        let t = FastFailureThresholds::default();
        assert!(t.enabled);
        assert_eq!(t.wait_send_queue_millis, 200);
        assert_eq!(t.wait_pull_queue_millis, 5_000);
        assert_eq!(t.wait_heartbeat_queue_millis, 31_000);
        assert_eq!(t.wait_transaction_queue_millis, 3_000);
    }

    // Java castRunnable：FutureTaskExt 拆包；None/空包装返 None。
    #[test]
    fn cast_runnable_unwraps_ext() {
        let ext = FutureTaskExt::new(Some(task(9, 100)));
        assert_eq!(cast_runnable(Some(&ext)).unwrap().request_opaque, 9);
        assert!(cast_runnable(None).is_none());
        let empty = FutureTaskExt::new(None);
        assert!(cast_runnable(Some(&empty)).is_none());
    }

    // Java cleanExpiredRequestInQueue：队头未超时即停（后项再久也不动）；
    // 超时项摘除 + stopRun + TIMEOUT_CLEAN_QUEUE + SYSTEM_BUSY。
    #[test]
    fn expired_head_removed_with_busy_response() {
        let ff = failure();
        let mut q = VecDeque::from([task(1, 0), task(2, 9_999)]);
        let resps = ff.clean_expired_request_in_queue(&mut q, 200, 1_000);
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].code, ResponseCode::SystemBusy as i32);
        assert!(resps[0].remark.as_deref().unwrap().starts_with("[TIMEOUT_CLEAN_QUEUE]"));
        assert_eq!(resps[0].opaque, 1);
        assert_eq!(q.len(), 1);
        // 剩余队头 behind=1 <200 → 停。
        let resps = ff.clean_expired_request_in_queue(&mut q, 200, 10_000);
        assert!(resps.is_empty());
        assert_eq!(q.len(), 1);
    }

    // Java cleanExpiredRequest：store 繁忙时 send 队列排空（PCBUSY），四队列再按阈值。
    #[test]
    fn busy_store_drains_send_queue() {
        let ff = failure();
        let mut queues = FastFailureQueues {
            send: VecDeque::from([task(1, 0), task(2, 0)]),
            ..Default::default()
        };
        let resps = ff.clean_expired_request(true, &mut queues, 5_000);
        assert_eq!(resps.len(), 2);
        assert!(resps[0].remark.as_deref().unwrap().starts_with("[PCBUSY_CLEAN_QUEUE]"));
        assert!(queues.send.is_empty());
        // 非繁忙：send 队 behind=5000>=200 超时走 TIMEOUT 分支。
        let mut queues = FastFailureQueues {
            send: VecDeque::from([task(3, 0)]),
            ..Default::default()
        };
        let resps = ff.clean_expired_request(false, &mut queues, 5_000);
        assert_eq!(resps.len(), 1);
        assert!(resps[0].remark.as_deref().unwrap().starts_with("[TIMEOUT_CLEAN_QUEUE]"));
    }
}
