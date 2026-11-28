#![forbid(unsafe_code)]

//! 定时拉取服务 —— 对齐 `org.apache.rocketmq.example.simple.PullScheduleService`
//! （`rocketmq-all-4.9.2`，`PullScheduleService.java:31-67`）。
//!
//! Java 要点：`new MQPullConsumerScheduleService("GroupName1")`（:32）→
//! `setMessageModel(CLUSTERING)`（:34）→
//! `registerPullTaskCallback("TopicTest", PullTaskCallback)`（:35-64）→
//! `start()`（:66）；回调 `doPullTask`（:38-63）：取消费位点（:42-44，
//! `<0` 置 `0`）→ `pull(mq, "*", offset, 32)`（:45）→ 打印（:46）→
//! 状态 `switch`（:47-57）→ `updateConsumeOffset(nextBeginOffset)`（:59）→
//! `setPullNextDelayTimeMillis(100)`（:61）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - 执行器/定时器不建：`MQPullConsumerScheduleService::run_pull_tasks`
//!   由 `run` 按轮数调用方驱动，返回 `(mq, 下次延迟毫秒)` 供 pacing 观测；
//! - `System.out.printf`（:46）收敛为 `ScheduleSummary` 计数。
//! - 位点提交只当前进（`next.max(offset)`）：Java `:59` 无条件提交。正确回码
//!   下队尾 `OFFSET_OVERFLOW_ONE → NO_NEW_MSG` 的 next 即原位点
//!   （`PullMessageProcessor.java:315-316`、`PullAPIWrapper.processPullResult`
//!   原样透传），守卫是恒等安全网；旧注记所防的「Illegal 回填 min_offset」
//!   缘于本树早期误映射（`OVERFLOW_ONE → OFFSET_ILLEGAL`），已由
//!   `in_process.rs` 两段映射回归测试锁死，见 `in_process.rs` 映射注记。

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{
    MQPullConsumerScheduleService, PullResult, PullStatus, PullTaskCallback, PullTaskContext,
};
use crate::client::rebalance::MessageQueue;

/// 定时拉取演示参数（Java `main` 字面量为默认值）。
pub struct ScheduleOptions {
    /// Java `:32` 调度服务组。
    pub group: String,
    /// Java `:35` 注册回调的 topic。
    pub topic: String,
    /// Java `:45` 单次拉取条数。
    pub max_nums: i32,
    /// 调用方驱动轮数（`schedule(this, delay)` 常驻调度的有界投影）。
    pub rounds: usize,
}

impl Default for ScheduleOptions {
    fn default() -> Self {
        Self {
            group: "GroupName1".to_string(),
            topic: "TopicTest".to_string(),
            max_nums: 32,
            rounds: 10,
        }
    }
}

/// 单次演示汇总。
#[derive(Debug, Default)]
pub struct ScheduleSummary {
    /// 各轮 `(mq, 下次延迟毫秒)` 快照（Java `schedule(this, delay)` 可观测投影）。
    pub delays: Vec<(MessageQueue, i32)>,
    /// 回调累计拉回消息数（Java `:46` 打印行收敛）。
    pub found: usize,
}

/// Java 匿名 `PullTaskCallback`（`PullScheduleService.java:35-64`）的具名投影。
struct DemoPullTask {
    max_nums: i32,
    found: Mutex<usize>,
}

impl PullTaskCallback for DemoPullTask {
    fn do_pull_task(&self, mq: &MessageQueue, ctx: &PullTaskContext) {
        let Some(consumer) = ctx.pull_consumer() else {
            return;
        };
        // Java PullScheduleService.java:42-44。
        let mut offset = consumer.fetch_consume_offset(mq, false).unwrap_or(0);
        if offset < 0 {
            offset = 0;
        }
        // Java :45。
        let pull_result: PullResult = match consumer.pull(mq, "*", offset, self.max_nums) {
            Ok(result) => result,
            Err(e) => {
                eprintln!("pull failed for {:?}: {}", mq, e);
                return;
            }
        };
        // Java :47-57（FOUND/NO_MATCHED/NO_NEW/OFFSET_ILLEGAL 均直落提交）。
        match pull_result.pull_status {
            PullStatus::Found
            | PullStatus::NoMatchedMsg
            | PullStatus::NoNewMsg
            | PullStatus::OffsetIllegal => {}
        }
        // Java :59（`updateConsumeOffset(mq, nextBeginOffset)` 无条件提交）。
        // 守卫说明：正确两段映射下队尾拉空回 `NO_NEW_MSG`，next 即原位点
        //（`OFFSET_OVERFLOW_ONE` → `nextOffsetCorrection(offset, offset)`，
        // `default_message_store.rs:1377`），`max(offset)` 是恒等安全网——
        // 防御任何上游回退（如进程内 `OffsetIllegal` 的 next 被
        // `process_pull_result` 回填为 `min_offset` 的分支，`consumer.rs:3862`）。
        let next = pull_result.next_begin_offset.max(offset);
        let _ = consumer.update_consume_offset(mq, next);
        *self.found.lock().unwrap() += pull_result.msg_found_list.len();
        // Java :61。
        ctx.set_pull_next_delay_time_millis(100);
    }
}

/// 定时拉取演示（Java `main :31-67` 同序；回调见 `DemoPullTask`）。
pub fn run(broker: &Arc<InProcessBroker>, opts: &ScheduleOptions) -> Result<ScheduleSummary, String> {
    // Java PullScheduleService.java:32（CLUSTERING 为内建缺省，见类型注记）。
    let service = MQPullConsumerScheduleService::new(&opts.group, Arc::clone(broker));
    let task = Arc::new(DemoPullTask {
        max_nums: opts.max_nums,
        found: Mutex::new(0),
    });
    // Java :35。
    service.register_pull_task_callback(&opts.topic, task.clone());
    // 路由/任务调用方喂入（`MessageQueueListener` + `putTask` 的调用方投影）。
    let mqs: BTreeSet<MessageQueue> = crate::example::example_queues(broker, &opts.topic)
        .into_iter()
        .collect();
    service
        .default_mq_pull_consumer()
        .register_message_queue_listener(&opts.topic, Arc::new(|_, _, _| {}));
    // Java :66（执行器省略，见模块偏差注记）：`start_checked` 内
    // `copySubscription` 先建订阅表，路由随后喂入（pull 单测同序）。
    service.start()?;
    service
        .default_mq_pull_consumer()
        .update_topic_subscribe_info(&opts.topic, mqs.iter().cloned().collect());
    service.put_task(&opts.topic, &mqs);
    let mut summary = ScheduleSummary::default();
    for _ in 0..opts.rounds {
        summary.delays.extend(service.run_pull_tasks());
    }
    summary.found = *task.found.lock().unwrap();
    service.shutdown();
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_service_drains_queue() {
        let (broker, dir) = crate::example::test_broker("simple-schedule", 4);
        for i in 0..2 {
            let mut msg = crate::common::message::Message::new(
                "TopicTest",
                None,
                None,
                format!("sched-{}", i).into_bytes(),
            );
            broker.put_message(&mut msg, 0).unwrap();
        }
        let opts = ScheduleOptions {
            group: "GroupName1".to_string(),
            topic: "TopicTest".to_string(),
            max_nums: 32,
            rounds: 5,
        };
        let summary = run(&broker, &opts).expect("定时拉取应成功");
        // queue 0 的 2 条被消费，位点推进到 2（Java :59 updateConsumeOffset）。
        assert_eq!(summary.found, 2);
        assert!(
            summary.delays.iter().all(|(_, delay)| *delay == 100),
            "成功轮延迟应为 Java :61 的 100ms"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
