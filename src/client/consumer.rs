//! consumer 包 —— 1:1 对齐 `org.apache.rocketmq.client.consumer`
//!
//! - `DefaultMQPushConsumer` ↔ Java 同名类（API: start / shutdown + MessageListener）
//! - `PullResult` / `PullStatus` ↔ `org.apache.rocketmq.client.consumer.PullResult`

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use crate::common::message::MessageExt;

// ---------------------------------------------------------------------------
// PullStatus —— 对齐 org.apache.rocketmq.client.consumer.PullStatus
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullStatus {
    /// 拉到消息
    Found,
    /// 未拉到新消息（Java: NO_NEW_MSG）
    NoNewMsg,
    /// 该队列在指定 offset 无匹配消息（Java: NO_MATCHED_MSG）
    NoMatchedMsg,
    /// offset 非法（小于最小 / 大于最大）
    OffsetIllegal,
}

/// 对齐 PullResult
#[derive(Debug, Clone)]
pub struct PullResult {
    pub pull_status: PullStatus,
    pub next_begin_offset: i64,
    pub min_offset: i64,
    pub max_offset: i64,
    pub msg_found_list: Vec<MessageExt>,
}

// ---------------------------------------------------------------------------
// OffsetStore —— 对齐 org.apache.rocketmq.client.consumer.store.OffsetStore
// ---------------------------------------------------------------------------

/// 消费进度（Java: RemoteBrokerOffsetStore / LocalFileOffsetStore）
#[derive(Default)]
pub struct OffsetStore {
    /// key: (group, topic, queue_id) → 消费到的 offset（下一条待消费）
    offsets: Mutex<HashMap<(String, String, i32), AtomicI64>>,
}

impl OffsetStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: updateOffset(MessageQueue, offset, serialize)
    pub fn update_offset(&self, group: &str, topic: &str, queue_id: i32, offset: i64) {
        let mut map = self.offsets.lock().unwrap();
        let entry = map
            .entry((group.to_string(), topic.to_string(), queue_id))
            .or_insert_with(|| AtomicI64::new(0));
        entry.store(offset, Ordering::SeqCst);
    }

    /// Java: readOffset(MessageQueue) —— 无记录时返回 -1（Java 视为队列头 MIN_OFFSET）
    pub fn read_offset(&self, group: &str, topic: &str, queue_id: i32) -> i64 {
        match self.offsets.lock().unwrap().get(&(group.to_string(), topic.to_string(), queue_id)) {
            Some(v) => v.load(Ordering::SeqCst),
            None => -1,
        }
    }
}

// ---------------------------------------------------------------------------
// DefaultMQPushConsumer —— 对齐 org.apache.rocketmq.client.consumer.DefaultMQPushConsumer
// ---------------------------------------------------------------------------

/// 消费者回调 —— 对齐 `MessageListenerConcurrently`
pub type MessageListenerConcurrently =
    Box<dyn Fn(&[MessageExt]) + Send + Sync>;

pub struct DefaultMQPushConsumer {
    /// Java: consumerGroup
    pub consumer_group: String,
    /// Java: messageModel —— 集群/广播（当前只实现 CLUSTERING 语义）
    pub message_model_clustering: bool,
    offset_store: Arc<OffsetStore>,
    broker: Arc<crate::broker::in_process::InProcessBroker>,
    listener: Mutex<Option<MessageListenerConcurrently>>,
}

impl DefaultMQPushConsumer {
    pub fn new(consumer_group: &str, broker: Arc<crate::broker::in_process::InProcessBroker>) -> Self {
        Self {
            consumer_group: consumer_group.to_string(),
            message_model_clustering: true,
            offset_store: Arc::new(OffsetStore::new()),
            broker,
            listener: Mutex::new(None),
        }
    }

    /// Java: registerMessageListener
    pub fn register_message_listener(&self, listener: MessageListenerConcurrently) {
        *self.listener.lock().unwrap() = Some(listener);
    }

    /// Java: start() —— 真实版上报订阅关系并启动 pull 线程池。
    /// 进程内形态：记录 group 的消费起点。
    pub fn start(&self) {
        // 订阅的所有 topic 在 subscribe 时已知；起步 offset = 队列 MIN（0）
    }

    /// Java: shutdown()
    pub fn shutdown(&self) {}

    /// Java: PullAPIWrapper#pullDefaultImpl —— 拉取并立即回调监听器（push 语义）。
    ///
    /// 返回 PullResult 供测试/展示使用。
    pub fn pull_and_consume(&self, topic: &str, queue_id: i32, max_nums: i32) -> PullResult {
        // 1. 读消费进度（无记录 → 0，Java: readOffset 无值时用 MIN_OFFSET）
        let stored = self.offset_store.read_offset(&self.consumer_group, topic, queue_id);
        let offset = if stored < 0 { 0 } else { stored };

        // 2. 拉取（进程内直连 store）
        let result = self.broker.get_message(topic, queue_id, offset, max_nums);

        // 3. 回调 + 推进进度（Java: 在 ConsumeMessageService 成功后 updateOffset）
        if result.pull_status == PullStatus::Found && !result.msg_found_list.is_empty() {
            if let Some(listener) = self.listener.lock().unwrap().as_ref() {
                listener(&result.msg_found_list);
            }
            self.offset_store.update_offset(
                &self.consumer_group,
                topic,
                queue_id,
                result.next_begin_offset,
            );
        }
        result
    }
}
