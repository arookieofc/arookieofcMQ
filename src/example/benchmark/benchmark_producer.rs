#![forbid(unsafe_code)]

//! 压测发送 —— 对齐 `org.apache.rocketmq.example.benchmark.Producer`
//! （`rocketmq-all-4.9.2`，`Producer.java:50-366`）。
//!
//! Java 要点：`main`（:52-249）：CLI 解析（:54-67，`-w/-s/-k/-t/-l/-m/-a/-q/
//! -d/-e/-n`，`buildCommandlineOptions :251-293`）→ 定长随机 body
//! （:69-73，`RandomStringUtils.randomAlphanumeric`）→ 固定线程池
//! （threadCount 缺省 64）+ 秒级快照/十秒级打印双定时器（:84-125）→
//! 可选 ACL hook / trace（:127-128）→ 每线程无限循环构造发送
//! （:137-208：key/tag/property 装配 + `send` + RT 统计）→ 关停打印汇总
//! （:209-248）；`buildMessage`（:295-297）；`doPrintStats`（:299-315）；
//! `StatsBenchmarkProducer`（:317-366，`createSnapshot :330-341`）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - CLI 解析（commons-cli `ServerUtil`）→ `ProducerOptions` 结构体
//!   （字段名/缺省沿 Java 长选项）；`System.exit(-1)`（:57）→ `Err` 返回；
//! - 执行器/双定时器不建：调用方驱动的单线程顺序循环（`message_count`
//!   替代 `0 = 永远` 的无限循环，`0` 即 `Err`）；`thread_count` 只保留为
//!   形状字段（吞吐形状注记，无线程池）；
//! - `RandomStringUtils`（commons-lang3）→ 确定性字节填充（`i % 26 + b'a'`，
//!   无第三方依赖）；`System.currentTimeMillis() % tagCount`（tag 轮转）→
//!   发送序号轮转（确定性）；`new Random(...)` 属性起点 → 固定起点
//!   （确定性，同形状）；`Thread.sleep(3000)` 异常后等待 → 直接计失败继续；
//! - `msgTraceEnable` → `enable_msg_trace(None)`（in-tree）；`aclEnable` →
//!   `benchmark_acl_client::acl_rpc_hook()` 装配（无远端对端，不触发）；
//! - `propertySize` 的 `msg.getProperties().clear()`（:197-199）→
//!   `Message::new` 逐条新建，天然空属性。

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError};
use crate::common::message::Message;

use super::benchmark_acl_client;

/// 压测发送参数（Java `buildCommandlineOptions :251-293` 选项收敛）。
pub struct ProducerOptions {
    /// CLI `-t`（Java :60，缺省 `"BenchmarkTest"`）。
    pub topic: String,
    /// CLI `-w`（Java :61，缺省 `64`；形状字段，循环顺序执行）。
    pub thread_count: usize,
    /// CLI `-s`（Java :62，缺省 `128`）。
    pub message_size: usize,
    /// CLI `-k`（Java :63，缺省 `false`）。
    pub key_enable: bool,
    /// CLI `-p`（本文件选项，非 `-n` namesrv；Java 未显式编号，缺省 `0`）。
    pub property_size: usize,
    /// CLI `-l`（Java tagCount，缺省 `0`）。
    pub tag_count: u64,
    /// CLI `-m`（Java :65，缺省 `false`）。
    pub trace_enable: bool,
    /// CLI `-a`（Java :66，缺省 `false`）。
    pub acl_enable: bool,
    /// CLI `-q`（Java :67，`0` 表永远；此处必须 `> 0`）。
    pub message_count: u64,
    /// CLI `-d`（Java :68，缺省 `false`）。
    pub delay_enable: bool,
    /// CLI `-e`（Java :69，缺省 `1`）。
    pub delay_level: i32,
}

impl Default for ProducerOptions {
    fn default() -> Self {
        Self {
            topic: "BenchmarkTest".to_string(),
            thread_count: 64,
            message_size: 128,
            key_enable: false,
            property_size: 0,
            tag_count: 0,
            trace_enable: false,
            acl_enable: false,
            message_count: 0,
            delay_enable: false,
            delay_level: 1,
        }
    }
}

/// Java `StatsBenchmarkProducer`（`Producer.java:317-366`）。
#[derive(Debug, Default)]
pub struct ProducerStats {
    send_request_ok: AtomicU64,
    send_request_failed: AtomicU64,
    receive_response_ok: AtomicU64,
    receive_response_failed: AtomicU64,
    success_time_total_ms: AtomicU64,
    max_rt_ms: AtomicU64,
}

impl ProducerStats {
    /// 新建空统计。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java `createSnapshot`（`Producer.java:330-341`）：
    /// `[now, reqOk, reqFail, respOk, respFail, totalRt]`。
    pub fn snapshot(&self) -> [u64; 6] {
        [
            crate::client::process_queue::now_millis() as u64,
            self.send_request_ok.load(Ordering::Relaxed),
            self.send_request_failed.load(Ordering::Relaxed),
            self.receive_response_ok.load(Ordering::Relaxed),
            self.receive_response_failed.load(Ordering::Relaxed),
            self.success_time_total_ms.load(Ordering::Relaxed),
        ]
    }

    /// 成功发送次数。
    pub fn success_count(&self) -> u64 {
        self.send_request_ok.load(Ordering::Relaxed)
    }

    /// 失败发送次数。
    pub fn failed_count(&self) -> u64 {
        self.send_request_failed.load(Ordering::Relaxed)
    }

    /// 最大 RT 毫秒。
    pub fn max_rt_ms(&self) -> u64 {
        self.max_rt_ms.load(Ordering::Relaxed)
    }

    /// 成功总耗时毫秒。
    pub fn total_rt_ms(&self) -> u64 {
        self.success_time_total_ms.load(Ordering::Relaxed)
    }
}

/// Java `compareAndSetMax` 循环（各压测类同形，`Consumer.java:224-234`）。
fn compare_and_set_max(target: &AtomicU64, value: u64) {
    let mut prev = target.load(Ordering::Relaxed);
    while value > prev {
        match target.compare_exchange_weak(prev, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(next) => prev = next,
        }
    }
}

/// Java `buildMessage`（`Producer.java:295-297`）：定长 body 装 topic。
pub fn build_message(topic: &str, body: &[u8]) -> Message {
    Message::new(topic, None, None, body.to_vec())
}

/// Java `doPrintStats`（`Producer.java:299-315`）的纯函数投影：
/// 由首尾快照算 `sendTps` / `averageRT` 并组装 `[Complete]` 行。
pub fn stats_line(begin: &[u64; 6], end: &[u64; 6], max_rt_ms: u64, done: bool) -> String {
    let elapsed_ms = end[0].saturating_sub(begin[0]).max(1);
    let send_tps = ((end[3].saturating_sub(begin[3])) as f64 / elapsed_ms as f64 * 1000.0) as u64;
    let sent = end[3].saturating_sub(begin[3]).max(1);
    let average_rt = (end[5].saturating_sub(begin[5])) as f64 / sent as f64;
    if done {
        format!(
            "[Complete] Send Total: {} Send TPS: {} Max RT(ms): {} Average RT(ms): {:.3} Send Failed: {} Response Failed: {}",
            end[1] + end[2],
            send_tps,
            max_rt_ms,
            average_rt,
            end[2],
            end[4]
        )
    } else {
        format!(
            "Current Time: {} Send TPS: {} Max RT(ms): {} Average RT(ms): {:.3} Send Failed: {} Response Failed: {}",
            end[0], send_tps, max_rt_ms, average_rt, end[2], end[4]
        )
    }
}

/// 压测发送汇总。
#[derive(Debug)]
pub struct ProducerSummary {
    /// 成功条数。
    pub success: u64,
    /// 失败条数。
    pub failed: u64,
    /// `[Complete]` 汇总行（Java `doPrintStats(done=true)` 同形）。
    pub stats_line: String,
}

/// 压测发送演示（Java `main :52-249` 的调用方驱动投影）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    opts: &ProducerOptions,
    stats: &ProducerStats,
) -> Result<ProducerSummary, SendError> {
    if opts.message_count == 0 {
        return Err(SendError::Exhausted {
            attempts: 0,
            brokers_sent: Vec::new(),
            cost_ms: 0,
            reason: "message quantity must be > 0 in-process (Java 0 = running forever)".to_string(),
            response_code: None,
        });
    }
    // Java Producer.java:69-73（确定性填充，见模块偏差注记）。
    let body: Vec<u8> = (0..opts.message_size.max(1)).map(|i| (i % 26) as u8 + b'a').collect();
    // Java :127-129（trace/acl 装配；`instanceName` 时间戳无投影）。
    if opts.acl_enable {
        let _hook = benchmark_acl_client::acl_rpc_hook();
    }
    let producer = DefaultMQProducer::new("benchmark_producer", Arc::clone(broker));
    if opts.trace_enable {
        producer.enable_msg_trace(None);
    }
    // Java :131 `setCompressMsgBodyOverHowmuch(MAX)` 无投影（压缩面未落地，
    // 演示 body 仅 128 字节级，恒不触发）。
    producer.start();
    // Java :133-208（顺序循环；线程池无投影，见模块偏差注记）。
    for num in 0..opts.message_count {
        let mut msg = build_message(&opts.topic, &body);
        let begin_ms = crate::client::process_queue::now_millis();
        if opts.key_enable {
            // Java :142-144（`beginTimestamp / 1000`）。
            msg.set_keys(&format!("{}", (begin_ms as u64) / 1000));
        }
        if opts.delay_enable {
            // Java :145-147。
            msg.set_delay_time_level(opts.delay_level);
        }
        if opts.tag_count > 0 {
            // Java :148-150（序号轮转，见模块偏差注记）。
            msg.set_tags(&format!("tag{}", num % opts.tag_count));
        }
        if opts.property_size > 0 {
            // Java :151-170（固定起点，见模块偏差注记）。
            let mut start_value = 100i32;
            let mut size = 0usize;
            let mut i = 0u32;
            loop {
                let prop1 = format!("prop{}", i);
                let prop1_v = format!("hello{}", start_value);
                let prop2 = format!("prop{}", i + 1);
                let prop2_v = format!("{}", start_value);
                size += prop1.len() + prop2.len() + prop1_v.len() + prop2_v.len();
                msg.set_property(&prop1, &prop1_v);
                msg.set_property(&prop2, &prop2_v);
                if size > opts.property_size {
                    break;
                }
                i += 2;
                start_value += 2;
            }
        }
        match producer.send(&mut msg) {
            Ok(_) => {
                stats.send_request_ok.fetch_add(1, Ordering::Relaxed);
                stats.receive_response_ok.fetch_add(1, Ordering::Relaxed);
                let current_rt =
                    crate::client::process_queue::now_millis().saturating_sub(begin_ms) as u64;
                stats.success_time_total_ms.fetch_add(current_rt, Ordering::Relaxed);
                compare_and_set_max(&stats.max_rt_ms, current_rt);
            }
            Err(_) => {
                // Java :172-207（`sleep(3000)` 等待无投影，直接计失败继续）。
                stats.send_request_failed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    producer.shutdown();
    let end = stats.snapshot();
    // 零点快照：`begin` 恒零（单次 `run` 内首条发送前统计为零）。
    let begin = [end[0].saturating_sub(end[0]), 0, 0, 0, 0, 0];
    Ok(ProducerSummary {
        success: stats.success_count(),
        failed: stats.failed_count(),
        stats_line: stats_line(&begin, &end, stats.max_rt_ms(), true),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    #[test]
    fn producer_stats_and_reachability() {
        let (broker, dir) = crate::example::test_broker("benchmark-producer", 4);
        let opts = ProducerOptions {
            topic: "BenchmarkTest".to_string(),
            message_size: 16,
            key_enable: true,
            tag_count: 2,
            message_count: 4,
            ..ProducerOptions::default()
        };
        let stats = ProducerStats::new();
        let summary = run(&broker, &opts, &stats).expect("压测发送应成功");
        assert_eq!(summary.success, 4);
        assert_eq!(summary.failed, 0);
        assert!(summary.stats_line.starts_with("[Complete]"));
        // 4 条全可在仓内拉回（不断言耗时，只记录 RT）。
        let mut total = 0;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("BenchmarkTest", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                total += pulled.msg_found_list.len();
            }
        }
        assert_eq!(total, 4);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
