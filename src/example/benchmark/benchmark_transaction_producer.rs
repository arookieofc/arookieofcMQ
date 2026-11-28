#![forbid(unsafe_code)]

//! 事务压测发送 —— 对齐 `org.apache.rocketmq.example.benchmark.TransactionProducer`
//! 及其同文件附属类（`rocketmq-all-4.9.2`，`TransactionProducer.java:55-473`）。
//!
//! Java 要点：`main`（:62-188）：CLI 解析（`buildCommandlineOptions :230-276`，
//! `-w/-s/-t/-sr/-su/-cr/-cu/-b/-i/-a/-m`）→ 双定时器快照/打印（:86-135）→
//! `TransactionMQProducer` + `TransactionListenerImpl` 装配（:137-155）→
//! 每线程无限循环 `sendMessageInTransaction(buildMessage(config), null)`
//! （:157-186，RT/`success` 统计 + `sendInterval` 休眠）；`buildMessage`
//! （:190-228：`[batchId:8][msgId:8][send:1][checks:20]`）；
//! `TransactionListenerImpl`（:279-371：`executeLocalTransaction :297` 按 body
//! 还原 send 结果；`checkLocalTransaction :316` 按 `batchId` 门 +
//! `TRANSACTION_CHECK_TIMES` 轮次 + LRU 去重 + 非 UNKNOW 即 unexpected 口径）；
//! `Snapshot`（:372-388）/ `StatsBenchmarkTProducer`（:390-445，
//! `createSnapshot :403-414` + CAS maxRT）；`TxSendConfig`（:447-459）/
//! `LRUMap`（:461-471，`LinkedHashMap` 容量 200000）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - CLI/`ExecutorService`/双定时器不建：`TxSendConfig.message_count` 有界替代
//!   无限循环，顺序执行（`thread_count` 形状字段）；`batchId` 缺省
//!   `System.currentTimeMillis()` → 调用方显式值（测试传固定值）；
//! - `ThreadLocalRandom`（body 填充/send/check 判定）→ 确定性：body 非头区补零，
//!   判定收敛为 `rate >= 1.0` 门（缺省全 0 → 全 COMMIT；测试用全 1 翻转）；
//! - 无效序号（Java `values()[byte]` 越界抛 / `checkResult.get(times-1)` 越界抛）→
//!   未知字节归 `Unknow`、轮次钳入 `[1, 20]`（`MAX_CHECK_RESULT_IN_MSG` 上限）；
//! - LRU（`LinkedHashMap` 访问序）→ `BTreeMap<msgId, bitmask>` + 超限摘最小键
//!   （msgId 单调递增，最小即最老，形状同形）；
//! - `producer.setDefaultTopicQueueNums(1000)` / `setInstanceName` 无投影
//!   （进程内路由由仓的 `read_queue_num` 决定）；`sendInterval` 休眠保留
//!   （`std::thread::sleep`，测试传 0）；
//! - 半消息落 `RMQ_SYS_TRANS_HALF_TOPIC`（发送内核口径，见 `producer.rs:4707` 注），
//!   COMMIT 可见性只断言半仓 + 记录型 end-sender，不经过用户 topic；
//! - `SimpleDateFormat` 打印/unexpected 标准输出 → 计数器（`unexpected_check`），
//!   不打印；
//! - 半仓累积上限（store 面，非本演示可修）：半消息 `queue_offset` 恒 0
//!   （`commit_log.rs:1362-1366`，`tran_type` 取半改写前旧值）+
//!   `put_message_position_info` 幂等守卫（`default_message_store.rs:1039`）
//!   跳过同半队列第二条起的分发——多条 COMMIT 半消息只首条可拉回；
//!   测试只在最小轮数（`message_count = 1`）断言半仓可达，多条只断言
//!   发送/end 记账与业务 topic 不可见（`transaction` 组 `transaction_producer`
//!   同形）。

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::mq_client_api::EndTransactionSender;
use crate::client::producer::{DefaultMQProducer, SendError, SendStatus};
use crate::client::transaction::{LocalTransactionState, TransactionListener};
use crate::common::message::{message_const, message_sys_flag, Message, MessageExt};
use crate::store::transaction::EndTransactionRequestHeader;

use super::benchmark_acl_client;

/// Java `MAX_CHECK_RESULT_IN_MSG`（`TransactionProducer.java:60`）。
pub const MAX_CHECK_RESULT_IN_MSG: usize = 20;
/// body 头长：`[batchId:8][msgId:8][send:1][checks:20]`（`buildMessage :190-228`）。
pub const TX_BODY_HEADER_LEN: usize = 8 + 8 + 1 + MAX_CHECK_RESULT_IN_MSG;
/// Java `LRUMap(200000)`（`TransactionProducer.java:283`）。
pub const CHECK_CACHE_MAX_SIZE: usize = 200_000;

/// 事务压测发送配置（Java `TxSendConfig :447-459` + 有界 `message_count`）。
pub struct TxSendConfig {
    /// CLI `-t`（Java :67，缺省 `"BenchmarkTest"`）。
    pub topic: String,
    /// CLI `-w`（Java :68，缺省 `32`；形状字段，顺序执行）。
    pub thread_count: usize,
    /// CLI `-s`（Java :69，缺省 `2048`；必须 `>= TX_BODY_HEADER_LEN`）。
    pub message_size: usize,
    /// CLI `-sr`（Java :70，缺省 `0.0`；`>= 1.0` 则 send 判 ROLLBACK）。
    pub send_rollback_rate: f64,
    /// CLI `-su`（Java :71，缺省 `0.0`；`>= 1.0` 则 send 判 UNKNOW）。
    pub send_unknown_rate: f64,
    /// CLI `-cr`（Java :72，缺省 `0.0`；`>= 1.0` 则 check 位判 ROLLBACK）。
    pub check_rollback_rate: f64,
    /// CLI `-cu`（Java :73，缺省 `0.0`；`>= 1.0` 则 check 位判 UNKNOW）。
    pub check_unknown_rate: f64,
    /// CLI `-b`（Java :74，缺省 `System.currentTimeMillis()`；此处调用方显式给）。
    pub batch_id: u64,
    /// CLI `-i`（Java :75，缺省 `0`；`> 0` 则每条后休眠对应毫秒）。
    pub send_interval_ms: u64,
    /// CLI `-a`（Java :76，缺省 `false`）。
    pub acl_enable: bool,
    /// CLI `-m`（Java :77，缺省 `false`）。
    pub trace_enable: bool,
    /// 有界条数（无限循环的调用方投影；必须 `> 0`）。
    pub message_count: u64,
}

impl Default for TxSendConfig {
    fn default() -> Self {
        Self {
            topic: "BenchmarkTest".to_string(),
            thread_count: 32,
            message_size: 2048,
            send_rollback_rate: 0.0,
            send_unknown_rate: 0.0,
            check_rollback_rate: 0.0,
            check_unknown_rate: 0.0,
            batch_id: 0,
            send_interval_ms: 0,
            acl_enable: false,
            trace_enable: false,
            message_count: 0,
        }
    }
}

/// Java `StatsBenchmarkTProducer`（`TransactionProducer.java:390-445`）。
#[derive(Debug, Default)]
pub struct TxStats {
    send_request_ok: AtomicU64,
    send_request_failed: AtomicU64,
    send_time_total_ms: AtomicU64,
    send_max_rt_ms: AtomicU64,
    check_count: AtomicU64,
    unexpected_check_count: AtomicU64,
    duplicated_check_count: AtomicU64,
}

impl TxStats {
    /// 新建空统计。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java `createSnapshot`（`TransactionProducer.java:403-414`）。
    pub fn snapshot(&self) -> TxSnapshot {
        TxSnapshot {
            end_time_ms: crate::client::process_queue::now_millis() as u64,
            send_ok: self.send_request_ok.load(Ordering::Relaxed),
            send_failed: self.send_request_failed.load(Ordering::Relaxed),
            send_time_total_ms: self.send_time_total_ms.load(Ordering::Relaxed),
            send_max_rt_ms: self.send_max_rt_ms.load(Ordering::Relaxed),
            check: self.check_count.load(Ordering::Relaxed),
            unexpected_check: self.unexpected_check_count.load(Ordering::Relaxed),
            duplicated_check: self.duplicated_check_count.load(Ordering::Relaxed),
        }
    }
}

/// Java `Snapshot`（`TransactionProducer.java:372-388`）。
#[derive(Debug, Default, Clone, Copy)]
pub struct TxSnapshot {
    /// `endTime`。
    pub end_time_ms: u64,
    /// `sendRequestSuccessCount`。
    pub send_ok: u64,
    /// `sendRequestFailedCount`。
    pub send_failed: u64,
    /// `sendMessageTimeTotal`。
    pub send_time_total_ms: u64,
    /// `sendMessageMaxRT`。
    pub send_max_rt_ms: u64,
    /// `checkCount`。
    pub check: u64,
    /// `unexpectedCheckCount`。
    pub unexpected_check: u64,
    /// `duplicatedCheck`。
    pub duplicated_check: u64,
}

/// Java 十秒级打印行（`TransactionProducer.java:104-127`）的纯函数投影。
pub fn stats_line(begin: &TxSnapshot, end: &TxSnapshot, done: bool) -> String {
    let elapsed_ms = end.end_time_ms.saturating_sub(begin.end_time_ms).max(1);
    let send_count =
        end.send_ok.saturating_sub(begin.send_ok) + end.send_failed.saturating_sub(begin.send_failed);
    let send_tps = send_count as f64 / elapsed_ms as f64 * 1000.0;
    let ok_delta = end.send_ok.saturating_sub(begin.send_ok).max(1);
    let average_rt = end.send_time_total_ms.saturating_sub(begin.send_time_total_ms) as f64
        / ok_delta as f64;
    let tag = if done { "[Complete] " } else { "" };
    format!(
        "{}Current Time: {} Send TPS:{:.0} Max RT(ms):{} AVG RT(ms):{:.1} Send Failed: {} check: {} unexpectedCheck: {} duplicatedCheck: {}",
        tag,
        end.end_time_ms,
        send_tps,
        end.send_max_rt_ms,
        average_rt,
        end.send_failed.saturating_sub(begin.send_failed),
        end.check.saturating_sub(begin.check),
        end.unexpected_check.saturating_sub(begin.unexpected_check),
        end.duplicated_check.saturating_sub(begin.duplicated_check),
    )
}

/// Java `compareAndSetMax` 循环（压测类同形）。
fn compare_and_set_max(target: &AtomicU64, value: u64) {
    let mut prev = target.load(Ordering::Relaxed);
    while value > prev {
        match target.compare_exchange_weak(prev, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(next) => prev = next,
        }
    }
}

/// Java `LocalTransactionState` 序号（`COMMIT=0/ROLLBACK=1/UNKNOW=2`，声明序）。
fn state_ordinal(state: LocalTransactionState) -> u8 {
    match state {
        LocalTransactionState::CommitMessage => 0,
        LocalTransactionState::RollbackMessage => 1,
        LocalTransactionState::Unknow => 2,
    }
}

/// Java `LocalTransactionState.values()[b]`（越界归 `Unknow`，见模块偏差注记）。
fn state_from_ordinal(byte: u8) -> LocalTransactionState {
    match byte {
        0 => LocalTransactionState::CommitMessage,
        1 => LocalTransactionState::RollbackMessage,
        _ => LocalTransactionState::Unknow,
    }
}

/// 确定性判定（`ThreadLocalRandom.nextDouble() < rate` 的 `rate >= 1.0` 门投影）。
fn resolve_state(rollback_rate: f64, unknown_rate: f64) -> LocalTransactionState {
    if rollback_rate >= 1.0 {
        LocalTransactionState::RollbackMessage
    } else if unknown_rate >= 1.0 {
        LocalTransactionState::Unknow
    } else {
        LocalTransactionState::CommitMessage
    }
}

/// Java `buildMessage`（`TransactionProducer.java:190-228`）。
pub fn build_message(config: &TxSendConfig, seq: u64) -> Result<Message, SendError> {
    if config.message_size < TX_BODY_HEADER_LEN {
        return Err(SendError::Transaction {
            reason: format!(
                "messageSize {} must be >= {} to hold [batchId:8][msgId:8][send:1][checks:20] (TransactionProducer.java:190-228)",
                config.message_size, TX_BODY_HEADER_LEN
            ),
        });
    }
    // Java :191-193（随机填充 → 确定性补零，见模块偏差注记）。
    let mut body = vec![0u8; config.message_size];
    // Java :195-200。
    body[0..8].copy_from_slice(&config.batch_id.to_be_bytes());
    body[8..16].copy_from_slice(&seq.to_be_bytes());
    // Java :203-209。
    body[16] = state_ordinal(resolve_state(
        config.send_rollback_rate,
        config.send_unknown_rate,
    ));
    // Java :212-220。
    let check_state = state_ordinal(resolve_state(
        config.check_rollback_rate,
        config.check_unknown_rate,
    ));
    for slot in body[17..17 + MAX_CHECK_RESULT_IN_MSG].iter_mut() {
        *slot = check_state;
    }
    let msg = Message::new(&config.topic, None, None, body);
    Ok(msg)
}

/// body 解析（Java `TransactionListenerImpl.parseFromMsg :302-313`）。
#[derive(Debug, Clone, Copy)]
pub struct TxMsgMeta {
    /// `batchId`。
    pub batch_id: u64,
    /// `msgId`。
    pub msg_id: u64,
    /// `sendResult`。
    pub send_result: LocalTransactionState,
    /// `checkResult`（20 轮）。
    pub check_results: [LocalTransactionState; MAX_CHECK_RESULT_IN_MSG],
}

/// Java `parseFromMsg`（`TransactionProducer.java:302-313`；短缺字节归 UNKNOW）。
pub fn parse_msg_meta(body: &[u8]) -> TxMsgMeta {
    let mut batch = [0u8; 8];
    let mut id = [0u8; 8];
    if body.len() >= 8 {
        batch.copy_from_slice(&body[0..8]);
    }
    if body.len() >= 16 {
        id.copy_from_slice(&body[8..16]);
    }
    let mut checks = [LocalTransactionState::Unknow; MAX_CHECK_RESULT_IN_MSG];
    for (i, slot) in checks.iter_mut().enumerate() {
        *slot = state_from_ordinal(body.get(17 + i).copied().unwrap_or(2));
    }
    TxMsgMeta {
        batch_id: u64::from_be_bytes(batch),
        msg_id: u64::from_be_bytes(id),
        send_result: state_from_ordinal(body.get(16).copied().unwrap_or(2)),
        check_results: checks,
    }
}

/// Java `TransactionListenerImpl`（`TransactionProducer.java:279-371`）。
pub struct TxListener<'a> {
    batch_id: u64,
    stats: &'a TxStats,
    /// Java `LRUMap<Long, Integer> cache`（`:283`；BTree 替代，见模块偏差注记）。
    check_cache: Mutex<BTreeMap<u64, u32>>,
}

impl<'a> TxListener<'a> {
    /// 新建回查监听器（`batch_id` 即 `TxSendConfig.batchId`）。
    pub fn new(batch_id: u64, stats: &'a TxStats) -> Self {
        Self {
            batch_id,
            stats,
            check_cache: Mutex::new(BTreeMap::new()),
        }
    }

    /// 缓存规模（测试用）。
    pub fn cache_len(&self) -> usize {
        self.check_cache.lock().unwrap().len()
    }
}

impl TransactionListener for TxListener<'_> {
    /// Java `executeLocalTransaction`（`TransactionProducer.java:297-299`）。
    fn execute_local_transaction(
        &self,
        msg: &Message,
        _arg: Option<&str>,
    ) -> LocalTransactionState {
        parse_msg_meta(&msg.body).send_result
    }

    /// Java `checkLocalTransaction`（`TransactionProducer.java:316-370`）。
    fn check_local_transaction(&self, msg: &MessageExt) -> LocalTransactionState {
        let meta = parse_msg_meta(&msg.message.body);
        // Java :319-322（非本轮消息直接 ROLLBACK）。
        if meta.batch_id != self.batch_id {
            return LocalTransactionState::RollbackMessage;
        }
        // Java :323。
        self.stats.check_count.fetch_add(1, Ordering::Relaxed);
        // Java :325-331（取不到轮次直接 ROLLBACK）。
        let mut times: i64 = msg
            .message
            .get_user_property(message_const::PROPERTY_TRANSACTION_CHECK_TIMES)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(-1);
        if times < 0 {
            return LocalTransactionState::RollbackMessage;
        }
        // Java :332（`<= 0 → 1`）+ 越界钳入 20（见模块偏差注记）。
        times = times.max(1).min(MAX_CHECK_RESULT_IN_MSG as i64);
        // Java :334-347（位图去重）。
        let bit = 1u32 << (times - 1);
        let dup = {
            let mut cache = self.check_cache.lock().unwrap();
            let entry = cache.entry(meta.msg_id).or_insert(0);
            let merged = *entry | bit;
            let dup = merged == *entry;
            *entry = merged;
            // Java `LRUMap.removeEldestEntry`（`:466-469`）的容量门投影。
            while cache.len() > CHECK_CACHE_MAX_SIZE {
                let oldest = *cache.keys().next().unwrap();
                cache.remove(&oldest);
            }
            dup
        };
        // Java :348-350。
        if dup {
            self.stats
                .duplicated_check_count
                .fetch_add(1, Ordering::Relaxed);
        }
        // Java :351-360。
        if meta.send_result != LocalTransactionState::Unknow {
            self.stats
                .unexpected_check_count
                .fetch_add(1, Ordering::Relaxed);
            return meta.send_result;
        }
        // Java :362-370。
        for state in meta.check_results.iter().take((times - 1) as usize) {
            if *state != LocalTransactionState::Unknow {
                self.stats
                    .unexpected_check_count
                    .fetch_add(1, Ordering::Relaxed);
                return *state;
            }
        }
        meta.check_results[(times - 1) as usize]
    }
}

/// 记录型 end-sender（`producer.rs:4598` `FakeTxnSender` 的演示面同形）。
#[derive(Debug, Default)]
pub struct RecordingEndSender {
    sent: Mutex<Vec<(String, EndTransactionRequestHeader, Option<String>)>>,
}

impl RecordingEndSender {
    /// 新建空记录器。
    pub fn new() -> Self {
        Self::default()
    }

    /// 已发射条数。
    pub fn len(&self) -> usize {
        self.sent.lock().unwrap().len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.sent.lock().unwrap().is_empty()
    }

    /// 第 `i` 条的 `commit_or_rollback`。
    pub fn commit_or_rollback_at(&self, i: usize) -> Option<i32> {
        self.sent
            .lock()
            .unwrap()
            .get(i)
            .map(|(_, header, _)| header.commit_or_rollback)
    }
}

impl EndTransactionSender for RecordingEndSender {
    fn end_transaction_oneway(
        &self,
        broker_addr: &str,
        header: &EndTransactionRequestHeader,
        remark: Option<&str>,
    ) -> Result<(), String> {
        self.sent.lock().unwrap().push((
            broker_addr.to_string(),
            header.clone(),
            remark.map(|s| s.to_string()),
        ));
        Ok(())
    }
}

/// 事务压测汇总。
#[derive(Debug)]
pub struct TxSummary {
    /// 成功条数。
    pub success: u64,
    /// 失败条数。
    pub failed: u64,
    /// end 发射条数。
    pub end_calls: usize,
    /// 其中 COMMIT 条数。
    pub commit_calls: usize,
    /// 汇总行（Java `:104-127` 打印行同形）。
    pub stats_line: String,
}

/// 事务压测演示（Java `main :62-188` 的调用方驱动投影）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    config: &TxSendConfig,
    stats: &TxStats,
) -> Result<TxSummary, SendError> {
    if config.message_count == 0 {
        return Err(SendError::Exhausted {
            attempts: 0,
            brokers_sent: Vec::new(),
            cost_ms: 0,
            reason: "message quantity must be > 0 in-process (Java 0 branch = running forever)"
                .to_string(),
            response_code: None,
        });
    }
    if config.acl_enable {
        let _hook = benchmark_acl_client::acl_rpc_hook();
    }
    // Java :137-155（`TransactionMQProducer` + listener 装配；发送走
    // `DefaultMQProducer::send_message_in_transaction`，见 `example/mod.rs`
    // transaction 偏差注记）。
    let producer = DefaultMQProducer::new("benchmark_transaction_producer", Arc::clone(broker));
    if config.trace_enable {
        producer.enable_msg_trace(None);
    }
    let sender = Arc::new(RecordingEndSender::new());
    producer.set_end_transaction_sender(Arc::clone(&sender) as Arc<dyn EndTransactionSender>);
    let listener = TxListener::new(config.batch_id, stats);
    producer.start();
    let begin_snapshot = stats.snapshot();
    // Java :157-186（顺序循环；线程池/`sendInterval` 休眠形状保留）。
    for seq in 0..config.message_count {
        // Java :191-228（`msgId = sendMachineId | count` → 确定性序号，见偏差注记）。
        let mut msg = build_message(config, seq)?;
        let begin_ms = crate::client::process_queue::now_millis();
        // Java :163-167（executer 传空 → listener 兜底，同 `TransactionMQProducer`
        // `:1286-1289` 回落语义）。
        let success = match producer.send_message_in_transaction(
            &mut msg,
            None,
            Some(&listener as &dyn TransactionListener),
            None,
        ) {
            Ok(result) => result.send_status == SendStatus::SendOk,
            Err(_) => false,
        };
        // Java :170-185（RT 统计 + CAS max）。
        let current_rt =
            crate::client::process_queue::now_millis().saturating_sub(begin_ms) as u64;
        stats.send_time_total_ms.fetch_add(current_rt, Ordering::Relaxed);
        compare_and_set_max(&stats.send_max_rt_ms, current_rt);
        if success {
            stats.send_request_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            stats.send_request_failed.fetch_add(1, Ordering::Relaxed);
        }
        if config.send_interval_ms > 0 {
            std::thread::sleep(std::time::Duration::from_millis(config.send_interval_ms));
        }
    }
    producer.shutdown();
    let end_snapshot = stats.snapshot();
    let guard = sender.sent.lock().unwrap();
    let commit_calls = guard
        .iter()
        .filter(|(_, header, _)| {
            header.commit_or_rollback == message_sys_flag::TRANSACTION_COMMIT_TYPE
        })
        .count();
    let end_calls = guard.len();
    drop(guard);
    Ok(TxSummary {
        success: stats.send_request_ok.load(Ordering::Relaxed),
        failed: stats.send_request_failed.load(Ordering::Relaxed),
        end_calls,
        commit_calls,
        stats_line: stats_line(&begin_snapshot, &end_snapshot, true),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;
    use crate::common::topic_validator::RMQ_SYS_TRANS_HALF_TOPIC;
    use std::net::{Ipv4Addr, SocketAddrV4};

    fn test_addr() -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)
    }

    #[test]
    fn tx_send_and_end_accounting() {
        let (broker, dir) = crate::example::test_broker("benchmark-tx", 4);
        let config = TxSendConfig {
            topic: "BenchmarkTest".to_string(),
            message_size: 64,
            message_count: 3,
            batch_id: 42,
            ..TxSendConfig::default()
        };
        let stats = TxStats::new();
        let summary = run(&broker, &config, &stats).expect("事务压测应成功");
        assert_eq!(summary.success, 3);
        assert_eq!(summary.failed, 0);
        // COMMIT 全链：3 次 end 发射且全为 COMMIT。
        assert_eq!(summary.end_calls, 3);
        assert_eq!(summary.commit_calls, 3);
        assert!(summary.stats_line.starts_with("[Complete]"));
        // 半消息 pending：业务 topic 全队列无可见消息（`transaction_producer` 同形）。
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message(&config.topic, queue_id, 0, 32);
            assert_ne!(
                pulled.pull_status,
                PullStatus::Found,
                "半消息提交前业务队列应不可见"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn tx_half_message_reachable_minimal_round() {
        // 最小轮数 1：半消息在半仓可拉回（不断言耗时）。
        // 多条半消息同半队列累积是 store 面议题（`queue_offset` 对半消息恒 0，
        // `commit_log.rs:1362-1366` + `put_message_position_info` 幂等守卫
        // `default_message_store.rs:1039` 跳过第二条起的分发），此处只跑最小轮数。
        let (broker, dir) = crate::example::test_broker("benchmark-tx-half", 4);
        let config = TxSendConfig {
            topic: "BenchmarkTest".to_string(),
            message_size: 64,
            message_count: 1,
            batch_id: 42,
            ..TxSendConfig::default()
        };
        let stats = TxStats::new();
        let summary = run(&broker, &config, &stats).expect("事务压测应成功");
        assert_eq!(summary.success, 1);
        // 半消息一律改写进半 topic 0 号队列（`parse_half_message_inner` 定 queue 0）。
        let pulled = broker.get_message(RMQ_SYS_TRANS_HALF_TOPIC, 0, 0, 32);
        assert_eq!(pulled.pull_status, PullStatus::Found);
        assert_eq!(pulled.msg_found_list.len(), 1);
        assert_eq!(&pulled.msg_found_list[0].message.body[0..8], &42u64.to_be_bytes());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn check_round_counts_and_dup() {
        // send 位全 UNKNOW、check 位全 COMMIT：首轮回查 COMMIT，复查判重。
        let config = TxSendConfig {
            topic: "BenchmarkTest".to_string(),
            message_size: 64,
            batch_id: 7,
            send_unknown_rate: 1.0,
            ..TxSendConfig::default()
        };
        let stats = TxStats::new();
        let listener = TxListener::new(config.batch_id, &stats);
        let body = build_message(&config, 9).expect("组包应成功").body;
        let mut ext = MessageExt::new(&config.topic, body, test_addr());
        ext.message.set_property(
            message_const::PROPERTY_TRANSACTION_CHECK_TIMES,
            "1",
        );
        assert_eq!(
            listener.check_local_transaction(&ext),
            LocalTransactionState::CommitMessage
        );
        assert_eq!(
            listener.check_local_transaction(&ext),
            LocalTransactionState::CommitMessage
        );
        assert_eq!(stats.check_count.load(Ordering::Relaxed), 2);
        assert_eq!(stats.unexpected_check_count.load(Ordering::Relaxed), 0);
        assert_eq!(stats.duplicated_check_count.load(Ordering::Relaxed), 1);
        // 非本轮 batchId → 直接 ROLLBACK，不计 check。
        let other = TxListener::new(8, &stats);
        assert_eq!(
            other.check_local_transaction(&ext),
            LocalTransactionState::RollbackMessage
        );
        assert_eq!(stats.check_count.load(Ordering::Relaxed), 2);
    }
}
