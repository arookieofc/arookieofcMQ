#![forbid(unsafe_code)]

//! 批量压测发送 —— 对齐 `org.apache.rocketmq.example.benchmark.BatchProducer`
//! （`rocketmq-all-4.9.2`，`BatchProducer.java:53-402`）。
//!
//! Java 要点：`main`（:55-166）：CLI 解析（:57-68，`-n/-t/-w/-s/-b/-k/-p/
//! -l/-m/-a/-c/-e`，`buildCommandlineOptions :168-217` + `getOptionValue` 三重载
//! `:219-237`）→ 定长随机 body（:70-74）→ `Timer` 双任务统计（`Stats...start`
//! 经 `Timer.scheduleAtFixedRate`，见 `:354-398`）→ `initInstance`
//! （:294-304：ACL/实例名/namesrv/压缩阈值）→ 每线程无限循环组批发送
//! （:79-108：`buildBathMessage :240-247` + `setKeys :249-257` +
//! `setTags :259-269` + `setProperties :270-293` + `send(msgs)` +
//! `SEND_OK` 双计数 + RT 统计 :110-131）；`StatsBenchmarkBatchProducer`
//! （:306-402，`createSnapshot :324-335` + 定时打印 `:360-390`）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - CLI/`Timer`/线程池不建：`BatchOptions.batches` 有界替代无限循环，
//!   顺序执行（`thread_count` 形状字段）；`getOptionValue` 缺省收敛为
//!   `BatchOptions::default()` 字段初值；
//! - body/`tag`/`property` 的随机源（`RandomStringUtils`/`Random`）→
//!   确定性填充（序号派生，无第三方依赖）；`CollectionUtils.isEmpty`
//!   守卫（:83）→ 空批直接跳过（`build_batch_messages(0)` 即空）；
//! - `send(Collection)` 回执 `SEND_OK`（:100）→ `SendResult.send_status` 比对；
//! - `initInstance` 的 `setCompressMsgBodyOverHowmuch(MAX)`（:303）无投影
//!   （压缩面未落地）；`instanceName` 时间戳无投影。

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendStatus};
use crate::common::message::Message;

use super::benchmark_acl_client;

/// 批量压测参数（Java `buildCommandlineOptions :168-217` 选项收敛）。
pub struct BatchOptions {
    /// CLI `-t`（Java :64，缺省 `"BenchmarkTest"`）。
    pub topic: String,
    /// CLI `-w`（Java :65，缺省 `64`；形状字段，顺序执行）。
    pub thread_count: usize,
    /// CLI `-s`（Java :66，缺省 `128`）。
    pub message_size: usize,
    /// CLI `-b`（Java :67，缺省 `16`）。
    pub batch_size: usize,
    /// CLI `-k`（Java :68，缺省 `false`）。
    pub key_enable: bool,
    /// CLI `-p`（Java propertySize，缺省 `0`）。
    pub property_size: usize,
    /// CLI `-l`（Java :70，tagCount，缺省 `0`）。
    pub tag_count: u64,
    /// CLI `-m`（Java :71，缺省 `false`）。
    pub trace_enable: bool,
    /// CLI `-a`（Java :72，缺省 `false`）。
    pub acl_enable: bool,
    /// 有界批数（无限循环的调用方投影）。
    pub batches: usize,
}

impl Default for BatchOptions {
    fn default() -> Self {
        Self {
            topic: "BenchmarkTest".to_string(),
            thread_count: 64,
            message_size: 128,
            batch_size: 16,
            key_enable: false,
            property_size: 0,
            tag_count: 0,
            trace_enable: false,
            acl_enable: false,
            batches: 1,
        }
    }
}

/// Java `StatsBenchmarkBatchProducer`（`BatchProducer.java:306-402`）。
#[derive(Debug, Default)]
pub struct BatchStats {
    send_request_ok: AtomicU64,
    send_request_failed: AtomicU64,
    send_message_ok: AtomicU64,
    send_message_failed: AtomicU64,
    success_time_total_ms: AtomicU64,
    max_rt_ms: AtomicU64,
}

impl BatchStats {
    /// 新建空统计。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java `createSnapshot`（`BatchProducer.java:324-335`）：
    /// `[now, reqOk, reqFail, msgOk, msgFail, totalRt]`。
    pub fn snapshot(&self) -> [u64; 6] {
        [
            crate::client::process_queue::now_millis() as u64,
            self.send_request_ok.load(Ordering::Relaxed),
            self.send_request_failed.load(Ordering::Relaxed),
            self.send_message_ok.load(Ordering::Relaxed),
            self.send_message_failed.load(Ordering::Relaxed),
            self.success_time_total_ms.load(Ordering::Relaxed),
        ]
    }

    /// 成功消息条数。
    pub fn message_ok(&self) -> u64 {
        self.send_message_ok.load(Ordering::Relaxed)
    }

    /// 失败消息条数。
    pub fn message_failed(&self) -> u64 {
        self.send_message_failed.load(Ordering::Relaxed)
    }

    /// 最大 RT 毫秒。
    pub fn max_rt_ms(&self) -> u64 {
        self.max_rt_ms.load(Ordering::Relaxed)
    }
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

/// Java `buildBathMessage`（`BatchProducer.java:240-247`，原文 `Bath` 拼写照录语义）。
pub fn build_batch_messages(batch_size: usize, topic: &str, body: &[u8]) -> Vec<Message> {
    let mut batch = Vec::with_capacity(batch_size);
    for _ in 0..batch_size {
        batch.push(Message::new(topic, None, None, body.to_vec()));
    }
    batch
}

/// Java `setKeys`（`BatchProducer.java:249-257`）。
pub fn set_keys_for_batch(key_enable: bool, msgs: &mut [Message], keys: &str) {
    if !key_enable {
        return;
    }
    for msg in msgs {
        msg.set_keys(keys);
    }
}

/// Java `setTags`（`BatchProducer.java:259-269`，`startTagId` 轮转同形）。
pub fn set_tags_for_batch(tag_count: u64, msgs: &mut [Message], start_tag_id: u64) {
    if tag_count == 0 {
        return;
    }
    let mut tag_id = start_tag_id % tag_count;
    for msg in msgs {
        msg.set_tags(&format!("tag{}", tag_id));
        tag_id += 1;
    }
}

/// Java `setProperties`（`BatchProducer.java:270-293`，固定起点确定性版）。
pub fn set_properties_for_batch(property_size: usize, msgs: &mut [Message]) {
    if property_size == 0 {
        return;
    }
    for msg in msgs {
        let mut start_value = 100i32;
        let mut size = 0usize;
        loop {
            let prop = format!("prop{}", start_value);
            let prop_v = format!("hello{}", start_value);
            size += prop.len() + prop_v.len();
            msg.set_property(&prop, &prop_v);
            if size > property_size {
                break;
            }
            start_value += 1;
        }
    }
}

/// 批量压测汇总（Java `:360-390` 打印行收敛为 `stats_line`）。
#[derive(Debug)]
pub struct BatchSummary {
    /// 成功批次数。
    pub request_ok: u64,
    /// 成功消息条数。
    pub message_ok: u64,
    /// 失败消息条数。
    pub message_failed: u64,
    /// 打印行（`Current Time: ... Send TPS ... Send MPS ...` 同形）。
    pub stats_line: String,
}

/// 批量压测演示（Java `main :55-166` 的调用方驱动投影）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    opts: &BatchOptions,
    stats: &BatchStats,
) -> Result<BatchSummary, SendError> {
    if opts.acl_enable {
        let _hook = benchmark_acl_client::acl_rpc_hook();
    }
    // Java BatchProducer.java:70-74（确定性填充，见模块偏差注记）。
    let body: Vec<u8> = (0..opts.message_size.max(1)).map(|i| (i % 26) as u8 + b'a').collect();
    // Java initInstance :294-304（压缩阈值/实例名无投影，见模块偏差注记）。
    let producer = DefaultMQProducer::new("benchmark_batch_producer", Arc::clone(broker));
    if opts.trace_enable {
        producer.enable_msg_trace(None);
    }
    producer.start();
    // Java :79-108（有界批数，顺序执行）。
    for _ in 0..opts.batches {
        // Java :81-85。
        let mut msgs = build_batch_messages(opts.batch_size, &opts.topic, &body);
        if msgs.is_empty() {
            continue;
        }
        let begin_ms = crate::client::process_queue::now_millis();
        let send_ok_count = stats.send_message_ok.load(Ordering::Relaxed);
        // Java :89-91。
        set_keys_for_batch(opts.key_enable, &mut msgs, &format!("{}", (begin_ms as u64) / 1000));
        // Java :92。
        set_tags_for_batch(opts.tag_count, &mut msgs, send_ok_count);
        // Java :93。
        set_properties_for_batch(opts.property_size, &mut msgs);
        let batch_len = msgs.len() as u64;
        match producer.send_batch(msgs) {
            Ok(result) if result.send_status == SendStatus::SendOk => {
                // Java :94-99。
                stats.send_request_ok.fetch_add(1, Ordering::Relaxed);
                stats.send_message_ok.fetch_add(batch_len, Ordering::Relaxed);
            }
            Ok(_) => {
                stats.send_request_failed.fetch_add(1, Ordering::Relaxed);
                stats.send_message_failed.fetch_add(batch_len, Ordering::Relaxed);
            }
            Err(_) => {
                // Java :110-131（`sleep(3000)` 等待无投影，直接计失败继续）。
                stats.send_request_failed.fetch_add(1, Ordering::Relaxed);
                stats.send_message_failed.fetch_add(batch_len, Ordering::Relaxed);
            }
        }
        let current_rt =
            crate::client::process_queue::now_millis().saturating_sub(begin_ms) as u64;
        stats.success_time_total_ms.fetch_add(current_rt, Ordering::Relaxed);
        compare_and_set_max(&stats.max_rt_ms, current_rt);
    }
    producer.shutdown();
    let end = stats.snapshot();
    // 零点快照（单次 `run` 内统计从零起计）。
    let begin = [end[0].saturating_sub(end[0]), 0, 0, 0, 0, 0];
    let elapsed_ms = end[0].saturating_sub(begin[0]).max(1);
    let send_tps = (end[1] as f64 / elapsed_ms as f64 * 1000.0) as u64;
    let send_mps = (end[3] as f64 / elapsed_ms as f64 * 1000.0) as u64;
    let avg_rt = end[5] as f64 / end[1].max(1) as f64;
    let avg_msg_rt = end[5] as f64 / end[3].max(1) as f64;
    Ok(BatchSummary {
        request_ok: end[1],
        message_ok: end[3],
        message_failed: end[4],
        stats_line: format!(
            "Current Time: {} Send TPS: {} Send MPS: {} Max RT(ms): {} Average RT(ms): {:.3} Average Message RT(ms): {:.3} Send Failed: {} Send Message Failed: {}",
            end[0], send_tps, send_mps, stats.max_rt_ms(), avg_rt, avg_msg_rt, end[2], end[4]
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    #[test]
    fn batch_stats_and_reachability() {
        let (broker, dir) = crate::example::test_broker("benchmark-batch", 4);
        let opts = BatchOptions {
            topic: "BenchmarkTest".to_string(),
            message_size: 16,
            batch_size: 3,
            key_enable: true,
            tag_count: 2,
            batches: 2,
            ..BatchOptions::default()
        };
        let stats = BatchStats::new();
        let summary = run(&broker, &opts, &stats).expect("批量压测应成功");
        assert_eq!(summary.message_ok, 6);
        assert_eq!(summary.message_failed, 0);
        // 6 条全可在仓内拉回（不断言耗时，只记录 RT）。
        let mut total = 0;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("BenchmarkTest", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                total += pulled.msg_found_list.len();
            }
        }
        assert_eq!(total, 6);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
