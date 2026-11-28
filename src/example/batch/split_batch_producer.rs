#![forbid(unsafe_code)]

//! 大批量切分发送 —— 对齐 `org.apache.rocketmq.example.batch.SplitBatchProducer`
//! （`rocketmq-all-4.9.2`，`SplitBatchProducer.java:29-95`）。
//!
//! Java 要点：10 万条 `"Hello world {i}"`（:36-39）→ `ListSplitter` 按 1MiB
//! 上限切分子批量（:42-46，`hasNext/next`）→ 逐批 `producer.send`（:45）。
//!
//! 切分口径（`ListSplitter.java` 即 `:51-95` 内嵌类）：
//! - `tmpSize = topic.length + body.length + Σ(key.length + value.length) + 20`
//!   （:71-76，`20` 为日志开销）；
//! - 单条超限：若子批量为空则强行收下该条再断开，否则直接断开（:77-85）；
//! - 累计超限即断开（:86-91）；`remove()` 抛 `UnsupportedOperationException`。

use std::sync::Arc;

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendResult};
use crate::common::message::Message;

/// Java `String.length()`（UTF-16 码元数；`SplitBatchProducer.java:71-76`）。
fn java_strlen(s: &str) -> usize {
    s.encode_utf16().count()
}

/// 单条消息的切分权重（Java `:71-76`）。
fn message_weight(message: &Message) -> usize {
    let mut size = java_strlen(&message.topic) + message.body.len();
    for (key, value) in &message.properties {
        size += java_strlen(key) + java_strlen(value);
    }
    size + 20
}

/// 批量切分器 —— 对齐内嵌类 `ListSplitter`（`SplitBatchProducer.java:51-95`）。
///
/// 偏差：Java `next()` 返回原 `List` 的 `subList` 活视图；Rust 所有权下
/// 返回克隆的 `Vec<Message>`（切分边界与条目归属与 Java 一致）。
pub struct ListSplitter {
    messages: Vec<Message>,
    size_limit: usize,
    curr_index: usize,
}

impl ListSplitter {
    /// Java 默认 `sizeLimit = 1000 * 1000`（`SplitBatchProducer.java:52`）。
    pub fn new(messages: Vec<Message>) -> Self {
        Self::with_size_limit(messages, 1000 * 1000)
    }

    /// 测试/调用方自定义上限（Java 无此构造，Rust 侧扩展）。
    pub fn with_size_limit(messages: Vec<Message>, size_limit: usize) -> Self {
        Self {
            messages,
            size_limit,
            curr_index: 0,
        }
    }

    /// Java `hasNext()`（:61-63）。
    pub fn has_next(&self) -> bool {
        self.curr_index < self.messages.len()
    }

    /// Java `next()`（:66-93）。
    pub fn next_batch(&mut self) -> Vec<Message> {
        let mut next_index = self.curr_index;
        let mut total_size = 0usize;
        while next_index < self.messages.len() {
            let tmp_size = message_weight(&self.messages[next_index]);
            if tmp_size > self.size_limit {
                // 单条超限：子批量为空则强行收下该条，否则直接断开（:77-85）。
                if next_index - self.curr_index == 0 {
                    next_index += 1;
                }
                break;
            }
            if tmp_size + total_size > self.size_limit {
                break;
            }
            total_size += tmp_size;
            next_index += 1;
        }
        // `next_index == curr_index`（首条即累计超限的退化情形）时 Java 会
        // 返回空 `subList` 并由 `hasNext` 终止；此处同样返回空并推进游标，
        // 避免调用方死循环。
        if next_index == self.curr_index {
            next_index += 1;
        }
        let batch = self.messages[self.curr_index..next_index].to_vec();
        self.curr_index = next_index;
        batch
    }
}

/// 组装 `count` 条消息并切分发送（Java `:36-46` 形状；默认 10 万条
/// `100 * 1000`，`count` 显式入参，测试传小批量）。
///
/// 返回已发送的子批次数。
pub fn run(broker: &Arc<InProcessBroker>, topic: &str, count: usize) -> Result<usize, SendError> {
    let producer = DefaultMQProducer::new("BatchProducerGroupName", Arc::clone(broker));
    producer.start();
    let mut messages = Vec::with_capacity(count);
    for i in 0..count {
        messages.push(Message::new(
            topic,
            Some("Tag"),
            Some(&format!("OrderID{}", i)),
            format!("Hello world {}", i).into_bytes(),
        ));
    }
    let mut splitter = ListSplitter::new(messages);
    let mut batches = 0usize;
    let mut last: Option<SendResult> = None;
    while splitter.has_next() {
        let batch = splitter.next_batch();
        if batch.is_empty() {
            break;
        }
        last = Some(producer.send_batch(batch)?);
        batches += 1;
    }
    producer.shutdown();
    let _ = last;
    Ok(batches)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    /// 切分形状单测：小上限强制多批 + 单条超限透过。
    #[test]
    fn splitter_respects_size_limit() {
        let messages: Vec<Message> = (0..5)
            .map(|i| {
                Message::new(
                    "T",
                    Some("Tag"),
                    Some("K"),
                    format!("body-{}", i).into_bytes(),
                )
            })
            .collect();
        // 每条权重 = topic(1) + body(6) + TAGS(4+3) + KEYS(4+1) + 20 = 39。
        assert_eq!(message_weight(&messages[0]), 39);
        // 上限 80 → 每批 2 条（2*39=78 ≤ 80，3*39=117 > 80），共 3 批。
        let mut splitter = ListSplitter::with_size_limit(messages, 80);
        let mut sizes = Vec::new();
        while splitter.has_next() {
            let batch = splitter.next_batch();
            assert!(!batch.is_empty());
            sizes.push(batch.len());
        }
        assert_eq!(sizes, vec![2, 2, 1]);
    }

    #[test]
    fn oversize_single_message_passes_through() {
        let big = Message::new("T", None, None, vec![b'x'; 100]);
        let mut splitter = ListSplitter::with_size_limit(vec![big], 10);
        assert!(splitter.has_next());
        let batch = splitter.next_batch();
        assert_eq!(batch.len(), 1, "单条超限应强行通过（Java :77-85）");
        assert!(!splitter.has_next());
    }

    /// 真仓：小批量发送后全部可拉回（最小轮数，见 mod.rs 注记）。
    #[test]
    fn split_batches_all_reachable() {
        let (broker, dir) = crate::example::test_broker("batch-split", 4);
        let batches = run(&broker, "BatchTest", 10).expect("切分发送应成功");
        assert!(batches >= 1);
        let mut bodies: Vec<String> = Vec::new();
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("BatchTest", queue_id, 0, 64);
            if pulled.pull_status == PullStatus::Found {
                for m in &pulled.msg_found_list {
                    bodies.push(String::from_utf8(m.message.body.clone()).unwrap());
                }
            }
        }
        bodies.sort();
        let expected: Vec<String> = (0..10).map(|i| format!("Hello world {}", i)).collect();
        assert_eq!(bodies, expected);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
