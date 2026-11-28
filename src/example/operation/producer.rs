#![forbid(unsafe_code)]

//! 压测发送 —— 对齐 `org.apache.rocketmq.example.operation.Producer`
//! （`rocketmq-all-4.9.2`，`Producer.java:33-109`）。
//!
//! Java 要点：`buildCommandline(args)`（:66-108，`commons-cli`，旗标
//! `-g/-t/-a/-k/-c` 必填、`-h` 打印帮助）→ 取参（:36-40）→
//! `new DefaultMQProducer(group)`（:42）→ `setInstanceName(now)`（:43）→
//! `start()`（:45）→ `msgCount` 次循环（:47）构造
//! `Message(topic, tags, keys, "Hello RocketMQ " + i)`（:49-53）→
//! `send`（:54）→ 打印序号/结果（:55；异常打印栈 + `sleep(1000)` :56-58）→
//! `shutdown()`（:62）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - `commons-cli`（Java `:19-24` import）→ `parse_args` 同名旗标解析
//!   （std-only，无第三方依赖；`-h` 返回 `Err("help")`，调用方打印用法）；
//! - 异常后 `sleep(1000)` 不隐式休眠，出错直接 `Err` 返回（调用方 pacing）；
//! - 吞吐循环保留形状，测试只跑最小轮数（不断言耗时）。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendResult};
use crate::common::message::Message;

/// 发送参数（Java `:36-40` 取参同形；`count` 即 `msgCount` `:40`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerOptions {
    /// Java `-g` / `--producerGroup`（必填）。
    pub group: String,
    /// Java `-t` / `--topic`（必填）。
    pub topic: String,
    /// Java `-a` / `--tags`（必填）。
    pub tags: String,
    /// Java `-k` / `--keys`（必填）。
    pub keys: String,
    /// Java `-c` / `--msgCount`（必填）。
    pub count: usize,
}

/// 解析 `-g/-t/-a/-k/-c`（`Producer.java:66-108` 口径的 std-only 投影）。
///
/// `-h`/`--help` 或解析失败返回 `Err`（Java 打印帮助后回 `null`，
/// `main` 直接跳过 `:35`；此处调用方据 `Err` 决定用法输出）。
pub fn parse_args(args: &[String]) -> Result<ProducerOptions, String> {
    let mut group: Option<String> = None;
    let mut topic: Option<String> = None;
    let mut tags: Option<String> = None;
    let mut keys: Option<String> = None;
    let mut count: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        if flag == "-h" || flag == "--help" {
            return Err("help".to_string());
        }
        let slot = match flag {
            "-g" | "--producerGroup" => &mut group,
            "-t" | "--topic" => &mut topic,
            "-a" | "--tags" => &mut tags,
            "-k" | "--keys" => &mut keys,
            "-c" | "--msgCount" => &mut count,
            other => return Err(format!("未知参数: {}", other)),
        };
        i += 1;
        *slot = Some(args.get(i).cloned().ok_or_else(|| format!("{} 缺少取值", flag))?);
        i += 1;
    }
    Ok(ProducerOptions {
        group: group.ok_or_else(|| "缺少 -g/--producerGroup".to_string())?,
        topic: topic.ok_or_else(|| "缺少 -t/--topic".to_string())?,
        tags: tags.ok_or_else(|| "缺少 -a/--tags".to_string())?,
        keys: keys.ok_or_else(|| "缺少 -k/--keys".to_string())?,
        count: count
            .ok_or_else(|| "缺少 -c/--msgCount".to_string())?
            .parse::<usize>()
            .map_err(|e| format!("msgCount 非法: {}", e))?,
    })
}

/// 发送 `opts.count` 条压测消息，返回每条的 `SendResult`
/// （Java `:55` 逐条打印同形）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    opts: &ProducerOptions,
) -> Result<Vec<SendResult>, SendError> {
    let producer = DefaultMQProducer::new(&opts.group, Arc::clone(broker));
    producer.start();
    let mut results = Vec::with_capacity(opts.count);
    for i in 0..opts.count {
        let mut msg = Message::new(
            &opts.topic,
            Some(&opts.tags),
            Some(&opts.keys),
            format!("Hello RocketMQ {}", i).into_bytes(),
        );
        results.push(producer.send(&mut msg)?);
    }
    producer.shutdown();
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;
    use crate::client::producer::SendStatus;

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn producer_args_cover_all_flags_and_help() {
        // Java Producer.java:72-90 五组必填旗标。
        let opts = parse_args(&args(&[
            "-g", "G", "-t", "T", "-a", "TagA", "-k", "K1", "-c", "7",
        ]))
        .expect("全旗标应解析成功");
        assert_eq!(
            opts,
            ProducerOptions {
                group: "G".to_string(),
                topic: "T".to_string(),
                tags: "TagA".to_string(),
                keys: "K1".to_string(),
                count: 7,
            }
        );
        assert!(parse_args(&args(&["-h"])).is_err());
        assert!(parse_args(&args(&["-g", "G"])).is_err(), "缺必填项应失败");
    }

    #[test]
    fn producer_run_reachable_with_min_rounds() {
        let (broker, dir) = crate::example::test_broker("operation-producer", 4);
        let opts = ProducerOptions {
            group: "operationGroup".to_string(),
            topic: "OperationTopic".to_string(),
            tags: "TagA".to_string(),
            keys: "KeyA".to_string(),
            // 最小轮数（Java msgCount 循环形状保留，不断言耗时）。
            count: 5,
        };
        let results = run(&broker, &opts).expect("发送应成功");
        assert_eq!(results.len(), 5);
        for r in &results {
            assert_eq!(r.send_status, SendStatus::SendOk);
        }
        // 只断言可达/可拉回。
        let mut found = 0;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("OperationTopic", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                found += pulled.msg_found_list.len();
            }
        }
        assert_eq!(found, 5);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
