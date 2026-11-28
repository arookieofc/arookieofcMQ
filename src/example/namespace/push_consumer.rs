#![forbid(unsafe_code)]

//! 命名空间推消费 —— 对齐
//! `org.apache.rocketmq.example.namespace.PushConsumerWithNamespace`
//! （`rocketmq-all-4.9.2`，`PushConsumerWithNamespace.java:24-36`）。
//!
//! Java 要点：`new DefaultMQPushConsumer("InstanceTest", "cidTest")`（:25）→
//! `setNamesrvAddr`（:26）→ `subscribe("topicTest", "*")`（:27）→
//! 注册监听器（:28-32，打印 topic/msgId/reconsumeTimes + 恒返
//! `RECONSUME_LATER`）→ `start()`（:35）。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - 常驻推送收敛为调用方驱动的 `run`：首轮投递 + 恰一轮重投（Java `:32` 恒返
//!   `RECONSUME_LATER` 在 Java 侧触发 broker 无限重投；此处收敛为一轮，
//!   见 `run` 注释）；
//! - `RECONSUME_LATER` 的进程内投影为监听器 panic（`consumer.rs:467-469`：
//!   panic 视为 `RECONSUME_LATER`，跳过位点提交，同批消息次轮重达；
//!   成功返回的收敛（旧行为）已删除，不再使用。

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{DefaultMQPushConsumer, ServiceState};
use crate::client::rebalance::ConsumeFromWhere;

/// 订阅消费 `topic` 全队列，返回监听器收到的 `topic:body:reconsume=<轮次>` 记录
/// （Java `:30` 打印行收敛为返回值，轮次标记为重投建模所加）。
///
/// Java `:32` 恒返 `RECONSUME_LATER`：broker 侧无延迟/无限重投；进程内收敛为
/// 恰一轮重投——首轮（`reconsume=0`）投递后因 `RECONSUME_LATER` 不提交位点
/// （`pull_and_consume` 只在监听器非 panic 时推进，见 `consumer.rs:551-558`），
/// 次轮（`reconsume=1`）同批消息重达，随后停轮（无限重投的调用方驱动收敛）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    group: &str,
    topic: &str,
    sub_expression: &str,
) -> Vec<String> {
    let consumer = DefaultMQPushConsumer::new(group, Arc::clone(broker));
    consumer.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset);
    consumer.subscribe(topic, sub_expression);
    consumer.update_topic_subscribe_info_when_subscription_changed(
        topic,
        crate::example::example_queues(broker, topic),
    );
    let collected: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let writer = Arc::clone(&collected);
    // 当前轮次（监听器在 `pull_and_consume` 内同步调用，无竞态）。
    let round: Arc<AtomicUsize> = Arc::new(AtomicUsize::new(0));
    let round_writer = Arc::clone(&round);
    consumer.register_message_listener(Box::new(move |msgs| {
        let r = round_writer.load(Ordering::SeqCst);
        {
            // 块作用域：guard 须在 panic 前释放——panic 持锁会毒化 `Mutex`，
            // 次轮与末尾快照的 `lock().unwrap()` 即抛 `PoisonError`。
            let mut guard = writer.lock().unwrap();
            for m in msgs {
                guard.push(format!(
                    "{}:{}:reconsume={}",
                    m.message.topic,
                    String::from_utf8_lossy(&m.message.body),
                    r
                ));
            }
        }
        // Java `:32` 恒返 `RECONSUME_LATER` 的进程内投影：panic 使
        // `pull_and_consume` 跳过位点提交（`consumer.rs:511-517` 捕获 +
        // `:551-558` 守卫），同批消息下一轮重达。
        panic!("RECONSUME_LATER");
    }));
    consumer.start();
    assert_eq!(consumer.service_state(), ServiceState::Running);
    for r in 0..2 {
        round.store(r, Ordering::SeqCst);
        for queue_id in 0..broker.read_queue_num() as i32 {
            // 每队每轮只拉一批：`RECONSUME_LATER` 下位点不推进，循环拉会原地打转。
            let _ = consumer.pull_and_consume(topic, queue_id, 32);
        }
    }
    consumer.shutdown();
    // 监听器 Arc 仍由 consumer 持有（`shutdown` 不摘除）：此处克隆快照返回。
    collected.lock().unwrap().clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example::namespace::producer;

    #[test]
    fn push_consumer_with_namespace_receives_all() {
        let (broker, dir) = crate::example::test_broker("namespace-push", 4);
        producer::run(&broker, "InstanceTest", "pidTest", "topicTest", "tagTest", 2)
            .expect("发送应成功");
        let mut records = run(&broker, "cidTest", "topicTest", "*");
        records.sort();
        // Java `:32` 恒返 `RECONSUME_LATER`：首轮投递（reconsume=0）后位点不提交，
        // 次轮同批重达（reconsume=1），随后停轮。
        assert_eq!(
            records,
            vec![
                "topicTest:Hello world:reconsume=0",
                "topicTest:Hello world:reconsume=0",
                "topicTest:Hello world:reconsume=1",
                "topicTest:Hello world:reconsume=1",
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
