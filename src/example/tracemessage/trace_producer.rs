#![forbid(unsafe_code)]

//! 轨迹发送 —— 对齐 `org.apache.rocketmq.example.tracemessage.TraceProducer`
//! （`rocketmq-all-4.9.2`，`TraceProducer.java:27-48`）。
//!
//! Java 要点：`new DefaultMQProducer("ProducerGroupName", true)`（:29，
//! `enableMsgTrace=true`）→ `start()`（:31）→ 128 次循环（:33）构造
//! `Message("TopicTest", "TagA", "OrderID188", "Hello world")`（:36-38）→
//! `send`（:39）→ 打印（:40）→ 异常栈（:43-45）→ `shutdown()`（:47）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另
//! `new(group, true)` 收敛为 `new(group, broker)` + `enable_msg_trace(None)`
//! （默认轨迹主题，`producer.rs:884`），namesrv 寻址省略。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::DefaultMQProducer;
use crate::common::message::Message;

/// 发送 `count` 条轨迹消息（Java 默认 128 条 `:33`；循环保留形状，
/// 测试只传最小轮数）。异常按 Java `:43-45` 由调用方处理，此处收敛为
/// `Err(String)`（`e.printStackTrace` 的调用方决定口径）。
pub fn run(
    broker: &Arc<InProcessBroker>,
    topic: &str,
    group: &str,
    count: usize,
) -> Result<(), String> {
    let producer = DefaultMQProducer::new(group, Arc::clone(broker));
    // Java `:29`（`enableMsgTrace=true`）。
    producer.enable_msg_trace(None);
    producer.start();
    for _ in 0..count {
        let mut msg = Message::new(
            topic,
            Some("TagA"),
            Some("OrderID188"),
            b"Hello world".to_vec(),
        );
        producer
            .send(&mut msg)
            .map_err(|e| format!("send failed: {:?}", e))?;
    }
    producer.shutdown();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    #[test]
    fn trace_producer_messages_reachable() {
        let (broker, dir) = crate::example::test_broker("trace-producer", 4);
        run(&broker, "TopicTest", "ProducerGroupName", 2).expect("轨迹发送应成功");
        // 只断言可达/可拉回，不断言耗时。
        let mut total = 0;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("TopicTest", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                total += pulled.msg_found_list.len();
            }
        }
        assert_eq!(total, 2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
