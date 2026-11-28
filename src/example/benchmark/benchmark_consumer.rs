#![forbid(unsafe_code)]

//! 压测消费 —— 对齐 `org.apache.rocketmq.example.benchmark.Consumer`
//! （`rocketmq-all-4.9.2`，`Consumer.java:51-284`）。
//!
//! Java 要点：`main`（:53-183）：CLI 解析（:55-65，`-t/-w/-g/-p/-f/-e/-r/
//! -m/-a/-n`，`buildCommandlineOptions :185-222`）→ 组名可选时间戳后缀
//! （:67-70）→ 秒级快照/十秒级打印双定时器（:76-125）→ 可选 ACL hook
//! （:127）→ `DefaultMQPushConsumer(group, rpcHook, Averagely, trace, null)`
//! （:128）→ TAG/SQL92 订阅（:135-148）→ 并发监听器统计 B2C/S2C RT 与失败率
//! （:150-178）→ `start`（:180）；`compareAndSetMax`（:224-234）；
//! `StatsBenchmarkConsumer`（:236-284，`createSnapshot :249-259`）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - CLI 解析 → `ConsumerOptions`（`expression` 为表达式原文，不读文件；
//!   Java `:139/:143 MixAll.file2String(expression)` 文件读无投影）；
//! - 执行器/双定时器不建：监听器装配后单轮扫全队列调用方驱动
//!   （`pull_and_consume` 同步投递）；`threadCount` 只保留为形状字段；
//! - 过滤器（TAG/SQL92）的服务端过滤无投影：订阅串透传，断言只看可达；
//! - `RECONSUME_LATER`（:174）→ 失败计数（监听器无重投回执口）；失败判定
//!   用计数器轮转代替 `ThreadLocalRandom`（确定性，无第三方依赖）；
//! - `System.currentTimeMillis() % 100` 组后缀（:69）→ 调用方显式 `group`。

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, PullStatus, ServiceState};
use crate::client::process_queue::now_millis;
use crate::client::rebalance::{AllocateAveragely, ConsumeFromWhere};

use super::benchmark_acl_client;

/// 压测消费参数（Java `buildCommandlineOptions :185-222` 选项收敛）。
pub struct ConsumerOptions {
    /// CLI `-t`（Java :58，缺省 `"BenchmarkTest"`）。
    pub topic: String,
    /// CLI `-w`（Java :59，缺省 `20`；形状字段，单轮扫仓顺序投递）。
    pub thread_count: usize,
    /// CLI `-g`（Java :60，缺省 `"benchmark_consumer"`；后缀已由调用方展开）。
    pub group: String,
    /// CLI `-f`（Java :62，`TAG` / `SQL92` / 缺省全量）。
    pub filter_type: Option<String>,
    /// CLI `-e`（Java :63，表达式原文；不读文件）。
    pub expression: Option<String>,
    /// CLI `-r`（Java :64，缺省 `0.0`；`> 0` 时每 `1/rate` 条计一次失败）。
    pub fail_rate: f64,
    /// CLI `-m`（Java :65，缺省 `false`）。
    pub trace_enable: bool,
    /// CLI `-a`（Java :66，缺省 `false`）。
    pub acl_enable: bool,
}

impl Default for ConsumerOptions {
    fn default() -> Self {
        Self {
            topic: "BenchmarkTest".to_string(),
            thread_count: 20,
            group: "benchmark_consumer".to_string(),
            filter_type: None,
            expression: None,
            fail_rate: 0.0,
            trace_enable: false,
            acl_enable: false,
        }
    }
}

/// Java `StatsBenchmarkConsumer`（`Consumer.java:236-284`）。
#[derive(Debug, Default)]
pub struct ConsumerStats {
    receive_total: AtomicU64,
    born_to_consumer_total_ms: AtomicU64,
    store_to_consumer_total_ms: AtomicU64,
    born_to_consumer_max_ms: AtomicU64,
    store_to_consumer_max_ms: AtomicU64,
    fail_count: AtomicU64,
}

impl ConsumerStats {
    /// 新建空统计。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java `createSnapshot`（`Consumer.java:249-259`）：
    /// `[now, total, b2cTotal, s2cTotal, fail]`。
    pub fn snapshot(&self) -> [u64; 5] {
        [
            now_millis() as u64,
            self.receive_total.load(Ordering::Relaxed),
            self.born_to_consumer_total_ms.load(Ordering::Relaxed),
            self.store_to_consumer_total_ms.load(Ordering::Relaxed),
            self.fail_count.load(Ordering::Relaxed),
        ]
    }

    /// 接收总数。
    pub fn total(&self) -> u64 {
        self.receive_total.load(Ordering::Relaxed)
    }

    /// 失败数。
    pub fn failed(&self) -> u64 {
        self.fail_count.load(Ordering::Relaxed)
    }
}

/// Java `compareAndSetMax`（`Consumer.java:224-234`）。
fn compare_and_set_max(target: &AtomicU64, value: u64) {
    let mut prev = target.load(Ordering::Relaxed);
    while value > prev {
        match target.compare_exchange_weak(prev, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(next) => prev = next,
        }
    }
}

/// 压测消费汇总（Java 十秒级打印行收敛为 `stats_line`）。
#[derive(Debug)]
pub struct ConsumerSummary {
    /// 接收总数。
    pub received: u64,
    /// 失败数。
    pub failed: u64,
    /// 平均 B2C RT 毫秒。
    pub avg_b2c_ms: f64,
    /// 平均 S2C RT 毫秒。
    pub avg_s2c_ms: f64,
    /// 打印行（Java `:116-119` 同形）。
    pub stats_line: String,
}

/// 压测消费演示（Java `main :53-183` 的调用方驱动投影）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    opts: &ConsumerOptions,
    stats: Arc<ConsumerStats>,
) -> Result<ConsumerSummary, String> {
    if opts.acl_enable {
        let _hook = benchmark_acl_client::acl_rpc_hook();
    }
    // Java Consumer.java:128（显式 Averagely + trace 开关）。
    let consumer = DefaultMQPushConsumer::new(&opts.group, Arc::clone(broker));
    consumer.set_allocate_message_queue_strategy(Arc::new(AllocateAveragely));
    if opts.trace_enable {
        consumer.enable_msg_trace(None);
    }
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    // Java :135-148（表达式原文透传，过滤无投影，见模块偏差注记）。
    match (opts.filter_type.as_deref(), opts.expression.as_deref()) {
        (Some("SQL92"), Some(expr)) => consumer.subscribe_with_type(&opts.topic, expr, "SQL92"),
        (Some("TAG"), Some(expr)) => consumer.subscribe_with_type(&opts.topic, expr, "TAG"),
        _ => consumer.subscribe(&opts.topic, "*"),
    }
    consumer.update_topic_subscribe_info_when_subscription_changed(
        &opts.topic,
        crate::example::example_queues(broker, &opts.topic),
    );
    // Java :150-178（并发监听器；确定性失败轮转，见模块偏差注记）。
    let fail_period = if opts.fail_rate > 0.0 {
        (1.0 / opts.fail_rate) as u64
    } else {
        0
    };
    let stats_ref = Arc::clone(&stats);
    let seen = std::sync::Mutex::new(0u64);
    consumer.register_message_listener(Box::new(move |msgs| {
        for m in msgs {
            let now = now_millis();
            stats_ref.receive_total.fetch_add(1, Ordering::Relaxed);
            let b2c = now.saturating_sub(m.born_timestamp) as u64;
            stats_ref.born_to_consumer_total_ms.fetch_add(b2c, Ordering::Relaxed);
            let s2c = now.saturating_sub(m.store_timestamp) as u64;
            stats_ref.store_to_consumer_total_ms.fetch_add(s2c, Ordering::Relaxed);
            compare_and_set_max(&stats_ref.born_to_consumer_max_ms, b2c);
            compare_and_set_max(&stats_ref.store_to_consumer_max_ms, s2c);
            let mut guard = seen.lock().unwrap();
            *guard += 1;
            // Java :171-178（`nextDouble() < failRate` → 计数器轮转）。
            if fail_period > 0 && *guard % fail_period == 0 {
                stats_ref.fail_count.fetch_add(1, Ordering::Relaxed);
            }
        }
    }));
    // Java :180。
    consumer.start();
    if consumer.service_state() != ServiceState::Running {
        return Err("benchmark consumer failed to start".to_string());
    }
    // 常驻推送收敛为单轮扫全队列（`broadcast::push_consumer` 同形）。
    for queue_id in 0..broker.read_queue_num() as i32 {
        loop {
            let pulled = consumer.pull_and_consume(&opts.topic, queue_id, 32);
            if pulled.pull_status != PullStatus::Found || pulled.msg_found_list.is_empty() {
                break;
            }
        }
    }
    consumer.shutdown();
    let total = stats.total().max(1);
    let avg_b2c = stats.born_to_consumer_total_ms.load(Ordering::Relaxed) as f64 / total as f64;
    let avg_s2c = stats.store_to_consumer_total_ms.load(Ordering::Relaxed) as f64 / total as f64;
    Ok(ConsumerSummary {
        received: stats.total(),
        failed: stats.failed(),
        avg_b2c_ms: avg_b2c,
        avg_s2c_ms: avg_s2c,
        stats_line: format!(
            "TPS: {} FAIL: {} AVG(B2C) RT(ms): {:.3} AVG(S2C) RT(ms): {:.3} MAX(B2C) RT(ms): {} MAX(S2C) RT(ms): {}",
            stats.total(),
            stats.failed(),
            avg_b2c,
            avg_s2c,
            stats.born_to_consumer_max_ms.load(Ordering::Relaxed),
            stats.store_to_consumer_max_ms.load(Ordering::Relaxed),
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::quickstart::producer::{self as quick_producer};

    #[test]
    fn consumer_stats_and_reachability() {
        let (broker, dir) = crate::example::test_broker("benchmark-consumer", 4);
        quick_producer::run(&broker, "BenchmarkTest", "TagA", 4).expect("发送应成功");
        let opts = ConsumerOptions {
            topic: "BenchmarkTest".to_string(),
            group: "benchmark_consumer".to_string(),
            ..ConsumerOptions::default()
        };
        let stats = Arc::new(ConsumerStats::new());
        let summary = run(&broker, &opts, Arc::clone(&stats)).expect("压测消费应成功");
        // 4 条全量可达（不断言耗时，只记录 RT）。
        assert_eq!(summary.received, 4);
        assert_eq!(summary.failed, 0);
        assert_eq!(stats.total(), 4);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
