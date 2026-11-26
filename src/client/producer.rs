//! producer 包 —— 1:1 对齐 `org.apache.rocketmq.client.producer`
//!
//! - `DefaultMQProducer` ↔ Java 同名类（API: start / send / shutdown）
//! - `SendResult` / `SendStatus` ↔ `org.apache.rocketmq.client.producer.SendResult`

use crate::common::message::Message;

// ---------------------------------------------------------------------------
// SendStatus —— 对齐 org.apache.rocketmq.client.producer.SendStatus
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendStatus {
    /// 发送成功
    SendOk,
    /// 刷盘失败（Java: FLUSH_DISK_TIMEOUT）
    FlushDiskTimeout,
    /// 主从同步失败（Java: FLUSH_SLAVE_TIMEOUT）
    FlushSlaveTimeout,
    /// 主备 Broker 均不可用（Java: SLAVE_NOT_AVAILABLE）
    SlaveNotAvailable,

    // 注：Java SendStatus 枚举即上述四个，无更多变体
}

/// 对齐 SendResult
#[derive(Debug, Clone)]
pub struct SendResult {
    pub send_status: SendStatus,
    /// 消息唯一 ID（Java: msgId，由 broker 端 offset 编码）
    pub msg_id: String,
    /// 消息写入的队列（Java: messageQueue = topic + broker + queueId）
    pub message_queue_topic: String,
    pub message_queue_id: i32,
    /// 队列内逻辑偏移
    pub queue_offset: i64,
    /// CommitLog 全局物理偏移
    pub queue_commit_log_offset: i64,
}

// ---------------------------------------------------------------------------
// DefaultMQProducer —— 对齐 org.apache.rocketmq.client.producer.DefaultMQProducer
// ---------------------------------------------------------------------------

/// 生产者。Java 版经 NettyRemotingClient 发送；此处直连进程内 Broker 桥。
///
/// 对齐的关键行为（Java `DefaultMQProducerImpl#sendDefaultImpl`）：
/// - 轮询选队列（Java: sendWhichQueue 递增取模 —— `TopicPublishInfo#selectOneMessageQueue`）
/// - 发送成功即返回；失败进入重试（默认 retryTimesWhenSendFailed = 2）
pub struct DefaultMQProducer {
    /// Java: producerGroup
    pub producer_group: String,
    /// Java: createTopicKey —— 自动建 Topic 的 Key
    pub create_topic_key: String,
    /// Java: retryTimesWhenSendFailed
    pub retry_times_when_send_failed: u32,
    /// 队列轮询游标（Java: ThreadLocalIndex 语义，进程内共享一个即可）
    round_robin_index: std::sync::atomic::AtomicUsize,
    /// 进程内 broker 桥（remoting 层落地前的过渡形态）
    broker: std::sync::Arc<crate::broker::in_process::InProcessBroker>,
}

impl DefaultMQProducer {
    /// Java: DefaultMQProducer(String producerGroup)
    pub fn new(producer_group: &str, broker: std::sync::Arc<crate::broker::in_process::InProcessBroker>) -> Self {
        Self {
            producer_group: producer_group.to_string(),
            create_topic_key: crate::common::mix_all::DEFAULT_TOPIC.to_string(),
            retry_times_when_send_failed: 2,
            round_robin_index: std::sync::atomic::AtomicUsize::new(0),
            broker,
        }
    }

    /// Java: start() —— 真实版会向 Broker 上报 producerGroup 心跳。
    /// 进程内直连形态下为 no-op，保留 API 形状。
    pub fn start(&self) {}

    /// Java: shutdown()
    pub fn shutdown(&self) {}

    /// Java: send(Message msg) → SendResult
    pub fn send(&self, msg: &mut Message) -> SendResult {
        let attempts = 1 + self.retry_times_when_send_failed;
        let mut last_err: Option<String> = None;
        for attempt in 0..attempts {
            // Java: selectOneMessageQueue 轮询（lastBrokerName 重试避开，此处略）
            let queue_id = self.select_queue(msg);
            match self.broker.put_message(msg, queue_id) {
                Ok(result) => return result,
                Err(e) => {
                    last_err = Some(e);
                    if attempt + 1 < attempts {
                        // Java: sendDefaultImpl 捕获后 sleep(1000) 再重试
                        std::thread::sleep(std::time::Duration::from_millis(1000));
                    }
                }
            }
        }
        // Java: 重试耗尽抛 MQClientException；demo 形态转 panic 保持简单
        panic!("发送失败（重试 {} 次后放弃）: {:?}", attempts, last_err);
    }

    /// Java: TopicPublishInfo#selectOneMessageQueue —— 递增取模轮询
    fn select_queue(&self, _msg: &Message) -> i32 {
        let prev = self
            .round_robin_index
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        (prev % self.broker.read_queue_num() as usize) as i32
    }
}
