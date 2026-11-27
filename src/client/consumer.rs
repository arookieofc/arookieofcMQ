//! consumer 包 —— 1:1 对齐 `org.apache.rocketmq.client.consumer`
//!
//! - `DefaultMQPushConsumer` ↔ Java 同名类（API: start / shutdown + MessageListener）
//! - `PullResult` / `PullStatus` ↔ `org.apache.rocketmq.client.consumer.PullResult`

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::client::mq_client_api::MQClientAPIImpl;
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

    /// Java: `OffsetStore#removeOffset(MessageQueue)` —— 摘除内存中的队列进度
    /// （`removeUnnecessaryMessageQueue` 在 `persist` 之后调用）。
    pub fn remove_offset(&self, group: &str, topic: &str, queue_id: i32) {
        self.offsets
            .lock()
            .unwrap()
            .remove(&(group.to_string(), topic.to_string(), queue_id));
    }
}

// ---------------------------------------------------------------------------
// ReadOffsetType —— 对齐 org.apache.rocketmq.client.consumer.store.ReadOffsetType
// ---------------------------------------------------------------------------

/// Java: ReadOffsetType —— RemoteBrokerOffsetStore#readOffset 的读取策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadOffsetType {
    /// Java: READ_FROM_MEMORY —— 仅读内存；未命中返回 -1
    ReadFromMemory,
    /// Java: READ_FROM_STORE —— 仅读 broker 存储
    ReadFromStore,
    /// Java: MEMORY_FIRST_THEN_STORE —— 先内存，未命中再查 broker
    MemoryFirstThenStore,
}

// ---------------------------------------------------------------------------
// RemoteBrokerOffsetStore —— 对齐 org.apache.rocketmq.client.consumer.store.RemoteBrokerOffsetStore
// ---------------------------------------------------------------------------

/// Java: RemoteBrokerOffsetStore —— broker 远端存储的消费进度实现。
///
/// Java 键为 MessageQueue(brokerName/topic/queueId)，group 归属 store 本体
/// （构造 `RemoteBrokerOffsetStore(mQClientFactory, groupName)`）；std-only 版
/// 直连单 broker（`MQClientAPIImpl` 按 addr 现建连接，无 brokerName 路由），
/// 故键收敛为 (topic, queueId)，group 存于 store 级别。
pub struct RemoteBrokerOffsetStore {
    /// Java: mQClientFactory.getMQClientAPIImpl() —— broker 读写口（query/updateConsumerOffset）
    api: Arc<MQClientAPIImpl>,
    /// Java: groupName
    group: String,
    /// Java: offsetTable（MessageQueue → AtomicLong）
    offset_table: Mutex<HashMap<(String, i32), AtomicI64>>,
}

impl RemoteBrokerOffsetStore {
    /// Java: `RemoteBrokerOffsetStore(MQClientInstance mQClientFactory, String groupName)`
    pub fn new(api: Arc<MQClientAPIImpl>, group: &str) -> Self {
        Self {
            api,
            group: group.to_string(),
            offset_table: Mutex::new(HashMap::new()),
        }
    }

    /// Java: `updateOffset(MessageQueue mq, long offset, boolean increaseOnly)`
    ///
    /// - increaseOnly=true → `MixAll.compareAndIncreaseOnly`：仅新值更大时推进
    /// - increaseOnly=false → 直接覆盖（Java: `offsetOld.set(offset)`）
    pub fn update_offset(&self, topic: &str, queue_id: i32, offset: i64, increase_only: bool) {
        let mut table = self.offset_table.lock().unwrap();
        let entry = table
            .entry((topic.to_string(), queue_id))
            .or_insert_with(|| AtomicI64::new(offset));
        if increase_only {
            // Java: MixAll.compareAndIncreaseOnly(offsetOld, offset)
            let mut prev = entry.load(Ordering::SeqCst);
            while offset > prev {
                match entry.compare_exchange(prev, offset, Ordering::SeqCst, Ordering::SeqCst) {
                    Ok(_) => break,
                    Err(cur) => prev = cur,
                }
            }
        } else {
            entry.store(offset, Ordering::SeqCst);
        }
    }

    /// Java: `readOffset(MessageQueue mq, ReadOffsetType type)`
    ///
    /// - READ_FROM_MEMORY / MEMORY_FIRST_THEN_STORE 命中内存 → 直接返回
    /// - READ_FROM_MEMORY 未命中 → -1
    /// - 查 broker（MEMORY_FIRST_THEN_STORE 未命中 / READ_FROM_STORE）成功后回填
    ///   内存（Java: `updateOffset(mq, brokerOffset, false)`）
    /// - broker 无记录（QUERY_NOT_FOUND → `query_consumer_offset` None，
    ///   Java: catch MQBrokerException → -1）
    /// - 其他异常 → -2（Java: `log.warn("fetchConsumeOffsetFromBroker exception")` + -2）
    pub fn read_offset(&self, topic: &str, queue_id: i32, read_type: ReadOffsetType) -> i64 {
        if read_type != ReadOffsetType::ReadFromStore {
            if let Some(v) = self
                .offset_table
                .lock()
                .unwrap()
                .get(&(topic.to_string(), queue_id))
            {
                return v.load(Ordering::SeqCst);
            }
            if read_type == ReadOffsetType::ReadFromMemory {
                return -1;
            }
        }
        // Java: fetchConsumeOffsetFromBroker(mq)
        match self.api.query_consumer_offset(&self.group, topic, queue_id) {
            Ok(Some(broker_offset)) => {
                self.update_offset(topic, queue_id, broker_offset, false);
                broker_offset
            }
            Ok(None) => -1,
            Err(e) => {
                eprintln!(
                    "fetchConsumeOffsetFromBroker exception, {}/{}: {}",
                    topic, queue_id, e
                );
                -2
            }
        }
    }

    /// Java: `persist(MessageQueue mq)`
    ///
    /// 单队列进度经 `updateConsumeOffsetToBroker` 落 broker；异常仅日志
    /// （Java: `log.error("updateConsumeOffsetToBroker exception")`，不抛出）。
    /// 内存无记录时直接返回（Java: `offset != null` 守卫）。
    pub fn persist(&self, topic: &str, queue_id: i32) {
        let offset = self
            .offset_table
            .lock()
            .unwrap()
            .get(&(topic.to_string(), queue_id))
            .map(|v| v.load(Ordering::SeqCst));
        if let Some(offset) = offset {
            if let Err(e) = self
                .api
                .update_consumer_offset(&self.group, topic, queue_id, offset)
            {
                eprintln!(
                    "updateConsumeOffsetToBroker exception, {}/{}: {}",
                    topic, queue_id, e
                );
            }
        }
    }

    /// Java: `persistAll(Set<MessageQueue> mqs)`
    ///
    /// 内存表中有、且在 `mqs` 内的逐个落 broker（异常仅日志，继续下一个）；
    /// 不在 `mqs` 内的从内存表摘除（Java: `remove unused mq`）。
    /// 快照后释放锁再做网络 I/O（Java 持 ConcurrentMap 直接遍历；std-only 版
    /// 持锁发 TCP 会阻塞同 store 的读写，故先快照）。
    pub fn persist_all(&self, mqs: &HashSet<(String, i32)>) {
        let snapshot: Vec<((String, i32), i64)> = self
            .offset_table
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.load(Ordering::SeqCst)))
            .collect();
        let mut unused = Vec::new();
        for ((topic, queue_id), offset) in &snapshot {
            if mqs.contains(&(topic.clone(), *queue_id)) {
                if let Err(e) =
                    self.api
                        .update_consumer_offset(&self.group, topic, *queue_id, *offset)
                {
                    eprintln!(
                        "updateConsumeOffsetToBroker exception, {}/{}: {}",
                        topic, queue_id, e
                    );
                }
            } else {
                unused.push((topic.clone(), *queue_id));
            }
        }
        if !unused.is_empty() {
            let mut table = self.offset_table.lock().unwrap();
            for key in unused {
                table.remove(&key);
            }
        }
    }

    /// Java: `removeOffset(MessageQueue mq)` —— 摘除内存中的队列进度
    pub fn remove_offset(&self, topic: &str, queue_id: i32) {
        self.offset_table
            .lock()
            .unwrap()
            .remove(&(topic.to_string(), queue_id));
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
    /// Java: messageModel —— 集群/广播（`AtomicBool` 以支持 `&self` 切换）。
    pub message_model_clustering: AtomicBool,
    offset_store: Arc<OffsetStore>,
    /// Java: `RemoteBrokerOffsetStore`（`DefaultMQPushConsumerImpl#offsetStore` 远端形态；
    /// 置入后提交走 `updateOffset(increaseOnly=true)`，见 `commit_consumed_offset`）。
    remote_offset_store: Mutex<Option<Arc<RemoteBrokerOffsetStore>>>,
    broker: Arc<crate::broker::in_process::InProcessBroker>,
    listener: Mutex<Option<MessageListenerConcurrently>>,
    /// Java: `registerMessageListener(MessageListenerOrderly)`（顺序监听器）。
    orderly_listener: Mutex<Option<MessageListenerOrderly>>,
    /// Java: `DefaultMQPushConsumerImpl#subscriptionInner`
    /// （`SubscriptionData` 复用 rebalance 侧定义）。
    subscription_table: Mutex<HashMap<String, crate::client::rebalance::SubscriptionData>>,
    /// Java: `RebalanceImpl#topicSubscribeInfoTable`（本消费者的路由快照）。
    topic_subscribe_info: Mutex<HashMap<String, Vec<crate::client::rebalance::MessageQueue>>>,
    /// Java: `RebalanceImpl#processQueueTable` 中归属本实例的部分。
    owned_queues: Mutex<BTreeMap<crate::client::rebalance::MessageQueue, Arc<crate::client::process_queue::ProcessQueue>>>,
    /// Java: `PullMessageService#pullRequestQueue`（即时任务）。
    pending_pulls: Mutex<std::collections::VecDeque<crate::client::rebalance::PullRequest>>,
    /// Java: `executePullRequestLater` 延迟任务（到期墙钟标记）。
    delayed_pulls: Mutex<Vec<crate::client::rebalance::DelayedPullRequest>>,
    /// Java: `DefaultMQPushConsumer` 可调参数面（见 `ConsumerConfig`）。
    consumer_config: Mutex<ConsumerConfig>,
    /// Java: `RebalancePushImpl#consumeFromWhere`（新队列起拉位点）。
    consume_from_where: Mutex<crate::client::rebalance::ConsumeFromWhere>,
    /// Java: `ServiceState`（`start/shutdown` 状态机）。
    service_state: Mutex<ServiceState>,
    /// Java: `suspend/resume`（`isPause` 位）。
    paused: AtomicBool,
}

impl DefaultMQPushConsumer {
    pub fn new(consumer_group: &str, broker: Arc<crate::broker::in_process::InProcessBroker>) -> Self {
        Self {
            consumer_group: consumer_group.to_string(),
            message_model_clustering: AtomicBool::new(true),
            offset_store: Arc::new(OffsetStore::new()),
            remote_offset_store: Mutex::new(None),
            broker,
            listener: Mutex::new(None),
            orderly_listener: Mutex::new(None),
            subscription_table: Mutex::new(HashMap::new()),
            topic_subscribe_info: Mutex::new(HashMap::new()),
            owned_queues: Mutex::new(BTreeMap::new()),
            pending_pulls: Mutex::new(std::collections::VecDeque::new()),
            delayed_pulls: Mutex::new(Vec::new()),
            consumer_config: Mutex::new(ConsumerConfig::default()),
            consume_from_where: Mutex::new(crate::client::rebalance::ConsumeFromWhere::default()),
            service_state: Mutex::new(ServiceState::CreateJust),
            paused: AtomicBool::new(false),
        }
    }

    /// Java: registerMessageListener
    pub fn register_message_listener(&self, listener: MessageListenerConcurrently) {
        *self.listener.lock().unwrap() = Some(listener);
    }

    /// Java: start() —— checkConfig + 订阅复制（%RETRY%）+ 状态机推进。
    ///
    /// 失败时置 `StartFailed`（Java 抛 `MQClientException`；std-only 记录状态）。
    /// 进程内形态：无 `MQClientInstance` 网络 wiring（见 `start_checked` 注释）。
    pub fn start(&self) {
        if self.start_checked().is_err() {
            *self.service_state.lock().unwrap() = ServiceState::StartFailed;
        }
    }

    /// Java: shutdown() —— 落位点 + 状态机关闭。
    pub fn shutdown(&self) {
        let mqs: Vec<(String, i32)> = self
            .owned_queues
            .lock()
            .unwrap()
            .keys()
            .map(|mq| (mq.topic.clone(), mq.queue_id))
            .collect();
        self.persist_consumer_offset_for(&mqs);
        *self.service_state.lock().unwrap() = ServiceState::ShutdownAlready;
    }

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

// ---------------------------------------------------------------------------
// Push-runtime 扩展 —— 对齐
// `org.apache.rocketmq.client.consumer.DefaultMQPushConsumer` /
// `org.apache.rocketmq.client.impl.consumer.DefaultMQPushConsumerImpl` /
// `ConsumeMessageConcurrentlyService` / `ConsumeMessageOrderlyService` /
// `PullMessageService`（本地 flat ref 快照未收录这些文件；行号为 canonical
// RocketMQ 4.9.2：阈值/状态机见 `DefaultMQPushConsumerImpl.java:90-113,213-301`；
// PullCallback 分支见 `DefaultMQPushConsumerImpl.java:306-488`；并发服务见
// `ConsumeMessageConcurrentlyService.java:52-99,182-340`；顺序服务见
// `ConsumeMessageOrderlyService.java:55-96,197-260,262-397,398-558`；
// 生命周期见 `DefaultMQPushConsumerImpl.java:574-660,880-941,1010-1130`；
// 可调参数见 `DefaultMQPushConsumer.java:126-260,505-560`）。
//
// 单进程形态：线程池收敛为 `std::thread + mpsc`（后台线程仅做搬运；
// 单测经 `shutdown()` join 后断言，不依赖墙钟触发）。
// ---------------------------------------------------------------------------

use std::collections::BTreeSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Sender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::client::process_queue::{ProcessQueue, PULL_MAX_IDLE_TIME_MILLIS};
use crate::client::rebalance::{
    AllocateAveragely, ConsumeFromWhere, DelayedPullRequest, MessageModel, MessageQueue,
    PullRequest, PULL_TIME_DELAY_MILLS_WHEN_EXCEPTION,
    PULL_TIME_DELAY_MILLS_WHEN_FLOW_CONTROL,
};

// ---------------------------------------------------------------------------
// ConsumerConfig —— 对齐 `DefaultMQPushConsumer.java:126-260`
// ---------------------------------------------------------------------------

/// Java: `DefaultMQPushConsumer` 可调参数面（含 Java 默认值）。
#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    /// Java: `pullThresholdForQueue` = 1000（`[1,65535]`，见 Java:505-560 `checkConfig`）
    pub pull_threshold_for_queue: i32,
    /// Java: `pullThresholdSizeForQueue` = 100（MiB）
    pub pull_threshold_size_for_queue_mib: i32,
    /// Java: `pullThresholdForTopic` = -1（-1 表示不启用；启用时按活跃数重算）
    pub pull_threshold_for_topic: i32,
    /// Java: `pullThresholdSizeForTopic` = -1（MiB；同上）
    pub pull_threshold_size_for_topic_mib: i32,
    /// Java: `pullBatchSize` = 32
    pub pull_batch_size: i32,
    /// Java: `pullInterval` = 0ms
    pub pull_interval_millis: u64,
    /// Java: `consumeThreadMin` = 20（`[1,1000]`）
    pub consume_thread_min: usize,
    /// Java: `consumeThreadMax` = 20（`[1,1000]`）
    pub consume_thread_max: usize,
    /// Java: `adjustThreadPoolNumsThreshold` = 100000
    pub adjust_thread_pool_nums_threshold: u64,
    /// Java: `consumeMessageBatchMaxSize` = 1（`[1,1024]`）
    pub consume_message_batch_max_size: usize,
    /// Java: `consumeConcurrentlyMaxSpan` = 2000（`[1,65535]`）
    pub consume_concurrently_max_span: i32,
    /// Java: `maxReconsumeTimes` = -1（-1 = 无限，即 `Integer.MAX_VALUE`）
    pub max_reconsume_times: i32,
    /// Java: `suspendCurrentQueueTimeMillis` = 1000
    pub suspend_current_queue_time_millis: u64,
    /// Java: `consumeTimeout` = 15（分钟）
    pub consume_timeout_minutes: u64,
    /// Java: `awaitTerminationMillisWhenShutdown` = 0
    pub await_termination_millis_when_shutdown: u64,
    /// Java: `consumeFromWhere` = `CONSUME_FROM_LAST_OFFSET`
    pub consume_from_where: ConsumeFromWhere,
    /// Java: `postSubscriptionWhenPull` = false（`DefaultMQPushConsumer.java:126-260`）。
    ///
    /// 过滤配置门：控制拉取是否下发订阅 selector（`PullAPIWrapper#pullKernelImpl`
    /// 下发订阅分支；关 → 不下发，broker 用服务端心跳快照；开 → 下发当前订阅
    /// 含 SQL92 表达式，broker 按表达式过滤）。此处仅声明门语义，
    /// 具体下发见 [`DefaultMQPushConsumer::subscription_for_pull`]。
    pub post_subscription_when_pull: bool,
    /// Java: `unitMode` = false
    pub unit_mode: bool,
    /// Java: `messageModel`（默认 `CLUSTERING`）
    pub message_model: MessageModel,
}

impl Default for ConsumerConfig {
    /// Java: `DefaultMQPushConsumer.java:126-260` 字段初值。
    fn default() -> Self {
        Self {
            pull_threshold_for_queue: 1000,
            pull_threshold_size_for_queue_mib: 100,
            pull_threshold_for_topic: -1,
            pull_threshold_size_for_topic_mib: -1,
            pull_batch_size: 32,
            pull_interval_millis: 0,
            consume_thread_min: 20,
            consume_thread_max: 20,
            adjust_thread_pool_nums_threshold: 100_000,
            consume_message_batch_max_size: 1,
            consume_concurrently_max_span: 2000,
            max_reconsume_times: -1,
            suspend_current_queue_time_millis: 1000,
            consume_timeout_minutes: 15,
            await_termination_millis_when_shutdown: 0,
            consume_from_where: ConsumeFromWhere::default(),
            post_subscription_when_pull: false,
            unit_mode: false,
            message_model: MessageModel::Clustering,
        }
    }
}

impl ConsumerConfig {
    /// Java: `DefaultMQPushConsumer#checkConfig`（`DefaultMQPushConsumer.java:505-560`）。
    ///
    /// 校验阈值/线程池/批量范围；`consumerGroup` 非空由构造保证，
    /// 此处仅校验数值面（保持与 Java 相同的拒绝语义）。
    pub fn check_config(&self) -> Result<(), String> {
        if !(1..=65535).contains(&self.pull_threshold_for_queue) {
            return Err(format!(
                "pullThresholdForQueue out of range [1,65535]: {}",
                self.pull_threshold_for_queue
            ));
        }
        if !(1..=65535).contains(&self.consume_concurrently_max_span) {
            return Err(format!(
                "consumeConcurrentlyMaxSpan out of range [1,65535]: {}",
                self.consume_concurrently_max_span
            ));
        }
        if !(1..=1000).contains(&self.consume_thread_min) {
            return Err(format!(
                "consumeThreadMin out of range [1,1000]: {}",
                self.consume_thread_min
            ));
        }
        if !(1..=1000).contains(&self.consume_thread_max) {
            return Err(format!(
                "consumeThreadMax out of range [1,1000]: {}",
                self.consume_thread_max
            ));
        }
        if self.consume_thread_min > self.consume_thread_max {
            return Err(format!(
                "consumeThreadMin({}) > consumeThreadMax({})",
                self.consume_thread_min, self.consume_thread_max
            ));
        }
        if !(1..=1024).contains(&self.consume_message_batch_max_size) {
            return Err(format!(
                "consumeMessageBatchMaxSize out of range [1,1024]: {}",
                self.consume_message_batch_max_size
            ));
        }
        if self.pull_batch_size < 1 {
            return Err(format!("pullBatchSize must be >= 1: {}", self.pull_batch_size));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// ServiceState —— 对齐 `DefaultMQPushConsumerImpl#ServiceState`
// ---------------------------------------------------------------------------

/// Java: `ServiceState`（`CREATE_JUST/RUNNING/SHUTDOWN_ALREADY/START_FAILED`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceState {
    /// Java: `CREATE_JUST`
    CreateJust,
    /// Java: `RUNNING`
    Running,
    /// Java: `SHUTDOWN_ALREADY`
    ShutdownAlready,
    /// Java: `START_FAILED`
    StartFailed,
}

// ---------------------------------------------------------------------------
// 消费状态 —— 对齐 `ConsumeConcurrentlyStatus` / `ConsumeOrderlyStatus`
// ---------------------------------------------------------------------------

/// Java: `ConsumeConcurrentlyStatus`（`CONSUME_SUCCESS/RECONSUME_LATER`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumeConcurrentlyStatus {
    /// Java: `CONSUME_SUCCESS`
    ConsumeSuccess,
    /// Java: `RECONSUME_LATER`
    ReconsumeLater,
}

/// Java: `ConsumeOrderlyStatus`（`SUCCESS/ROLLBACK/COMMIT/SUSPEND_CURRENT_QUEUE_A_MOMENT`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumeOrderlyStatus {
    /// Java: `SUCCESS`（自动提交）
    Success,
    /// Java: `ROLLBACK`
    Rollback,
    /// Java: `COMMIT`（手动提交确认）
    Commit,
    /// Java: `SUSPEND_CURRENT_QUEUE_A_MOMENT`
    SuspendCurrentQueueAMoment,
}

/// Java: `MessageListenerOrderly`（顺序监听器；返回消费状态）。
pub type MessageListenerOrderly =
    Arc<dyn Fn(&[MessageExt]) -> ConsumeOrderlyStatus + Send + Sync>;

// ---------------------------------------------------------------------------
// OffsetStore 增量提交 —— 对齐 `MixAll.compareAndIncreaseOnly`
// ---------------------------------------------------------------------------

impl OffsetStore {
    /// Java: `MixAll.compareAndIncreaseOnly` 语义的本地推进
    /// （并发完成不回调旧位点；`RemoteBrokerOffsetStore#updateOffset(increaseOnly=true)`
    /// 的本地对应，见 `DefaultMQPushConsumerImpl` 位点提交链）。
    pub fn update_offset_increase_only(&self, group: &str, topic: &str, queue_id: i32, offset: i64) {
        let mut map = self.offsets.lock().unwrap();
        let entry = map
            .entry((group.to_string(), topic.to_string(), queue_id))
            .or_insert_with(|| AtomicI64::new(offset));
        let mut prev = entry.load(Ordering::SeqCst);
        while offset > prev {
            match entry.compare_exchange(prev, offset, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => break,
                Err(cur) => prev = cur,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 起拉位点 —— 对齐 `RebalancePushImpl#computePullFromWhereWithException`
// ---------------------------------------------------------------------------

/// Java: 新队列起拉位点解析（`RebalancePushImpl.java:142-230`）。
///
/// `stored` 为 `readOffset(MEMORY_FIRST_THEN_STORE)` 结果：
/// `>= 0` 直接采用；`-1` 按 `consumeFromWhere` 回退（非重试取 `max_offset`，
/// `%RETRY%` 取 0；`TIMESTAMP` 回退 `min_offset`，std-only 无 `searchOffset`）；
/// `-2`（broker 异常）返回 `Err`。
pub fn compute_start_offset(
    consume_from_where: ConsumeFromWhere,
    topic: &str,
    stored: i64,
    min_offset: i64,
    max_offset: i64,
) -> Result<i64, String> {
    if stored >= 0 {
        return Ok(stored);
    }
    if stored == -2 {
        return Err("fetchConsumeOffsetFromBroker exception".to_string());
    }
    match consume_from_where {
        ConsumeFromWhere::ConsumeFromLastOffset => {
            if topic.starts_with("%RETRY%") {
                Ok(0)
            } else {
                Ok(max_offset)
            }
        }
        ConsumeFromWhere::ConsumeFromMinOffset => Ok(min_offset),
        ConsumeFromWhere::ConsumeFromMaxOffset => Ok(max_offset),
        ConsumeFromWhere::ConsumeFromTimestamp => Ok(min_offset),
    }
}

/// Java: `RemoteBrokerOffsetStore#updateOffset(increaseOnly=true)` /
/// `MixAll.compareAndIncreaseOnly` —— 并发完成不回调旧位点。
pub fn apply_increase_only(current: i64, candidate: i64) -> i64 {
    current.max(candidate)
}

// ---------------------------------------------------------------------------
// 拉取流控 —— 对齐 `DefaultMQPushConsumerImpl#pullMessage`
// (`DefaultMQPushConsumerImpl.java:90-96,213-301`)
// ---------------------------------------------------------------------------

/// Java: `pullMessage` 的门控判定结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowControlDecision {
    /// 门控全过，可以拉取
    GoAhead,
    /// Java: `processQueue.isDropped()` —— 不再拉取
    Dropped,
    /// Java: `isPause()` —— 推迟 1000ms（`executePullRequestLater 1000`）
    Paused,
    /// Java: `serviceState != RUNNING` —— 不拉取
    ServiceNotRunning,
    /// Java: `cachedCount > pullThresholdForQueue` —— 推迟 50ms
    DeferCount,
    /// Java: `cachedSize MiB > pullThresholdSizeForQueue` —— 推迟 50ms
    DeferSize,
    /// Java: `getMaxSpan() > consumeConcurrentlyMaxSpan` —— 推迟 50ms
    DeferSpan,
    /// Java: 顺序消费 `!locked`（`lockOneMQ` 未命中）—— 推迟重拉
    DeferOrderLock,
}

/// Java: `pullMessage` 门控（`DefaultMQPushConsumerImpl.java:213-301`）。
///
/// 检查顺序与 Java 一致：dropped → 服务状态 → 暂停 → 条数 → 字节 → span →
/// 顺序锁（`locked/lockComputed` 收敛为 `order_locked` 一个位）。
pub fn check_pull_flow_control(
    config: &ConsumerConfig,
    cached_count: i64,
    cached_size_bytes: i64,
    span: i64,
    paused: bool,
    running: bool,
    dropped: bool,
    is_order: bool,
    order_locked: bool,
) -> FlowControlDecision {
    if dropped {
        return FlowControlDecision::Dropped;
    }
    if !running {
        return FlowControlDecision::ServiceNotRunning;
    }
    if paused {
        return FlowControlDecision::Paused;
    }
    if cached_count > config.pull_threshold_for_queue as i64 {
        return FlowControlDecision::DeferCount;
    }
    if cached_size_bytes > config.pull_threshold_size_for_queue_mib as i64 * 1024 * 1024 {
        return FlowControlDecision::DeferSize;
    }
    if !is_order && span > config.consume_concurrently_max_span as i64 {
        return FlowControlDecision::DeferSpan;
    }
    if is_order && !order_locked {
        return FlowControlDecision::DeferOrderLock;
    }
    FlowControlDecision::GoAhead
}

/// Java: 各门控对应的 `executePullRequestLater` 延迟。
///
/// 流控三项 50ms（`PULL_TIME_DELAY_MILLS_WHEN_FLOW_CONTROL`），暂停 1000ms，
/// 顺序锁未命中 3000ms（`tryLockLaterAndReconsume` 重拉延迟）；其余无延迟。
pub fn flow_control_delay_millis(decision: FlowControlDecision) -> Option<u64> {
    match decision {
        FlowControlDecision::GoAhead
        | FlowControlDecision::Dropped
        | FlowControlDecision::ServiceNotRunning => None,
        FlowControlDecision::Paused => Some(1000),
        FlowControlDecision::DeferCount
        | FlowControlDecision::DeferSize
        | FlowControlDecision::DeferSpan => Some(PULL_TIME_DELAY_MILLS_WHEN_FLOW_CONTROL),
        FlowControlDecision::DeferOrderLock => Some(3000),
    }
}

// ---------------------------------------------------------------------------
// PullCallback 状态分支 —— 对齐 `DefaultMQPushConsumerImpl#pullCallback`
// (`DefaultMQPushConsumerImpl.java:306-488`)
// ---------------------------------------------------------------------------

/// Java: `OFFSET_ILLEGAL` 后位点重写 + persist + removeProcessQueue 的调度延迟 10s。
pub const OFFSET_ILLEGAL_RESCHEDULE_DELAY_MILLIS: u64 = 10_000;

/// Java: `PullCallback#onSuccess` 分支的后续动作。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullAction {
    /// Java: FOUND —— `putMessage + submitConsumeRequest` 后按 `pullInterval` 再拉
    ConsumeAndRepull { next_offset: i64, delay_millis: u64 },
    /// Java: NO_NEW_MSG / NO_MATCHED_MSG —— `correctTagsOffset` 后立即再拉
    Repull { next_offset: i64, delay_millis: u64 },
    /// Java: OFFSET_ILLEGAL —— 标记 dropped，10s 后做位点重写 + persist + 摘除
    DropAndReschedule { delay_millis: u64 },
}

/// Java: `PullCallback#onSuccess`（`DefaultMQPushConsumerImpl.java:306-488`）。
///
/// FOUND → 消费后按 `pull_interval_millis` 再拉；NO_NEW / NO_MATCHED →
/// 纠偏后立即再拉（`correctTagsOffset`）；OFFSET_ILLEGAL → dropped + 10s 后重建。
pub fn decide_pull_action(
    status: PullStatus,
    next_offset: i64,
    pull_interval_millis: u64,
) -> PullAction {
    match status {
        PullStatus::Found => PullAction::ConsumeAndRepull {
            next_offset,
            delay_millis: pull_interval_millis,
        },
        PullStatus::NoNewMsg | PullStatus::NoMatchedMsg => PullAction::Repull {
            next_offset: correct_tags_offset(next_offset),
            delay_millis: pull_interval_millis,
        },
        PullStatus::OffsetIllegal => PullAction::DropAndReschedule {
            delay_millis: OFFSET_ILLEGAL_RESCHEDULE_DELAY_MILLIS,
        },
    }
}

/// Java: `PullCallback#onException` —— 按 `pullTimeDelayMillsWhenException` 重拉。
pub fn decide_pull_exception_delay_millis() -> u64 {
    PULL_TIME_DELAY_MILLS_WHEN_EXCEPTION
}

/// Java: `correctTagsOffset` —— NO_MATCHED 时按 `nextBeginOffset` 纠偏位点。
pub fn correct_tags_offset(next_begin_offset: i64) -> i64 {
    next_begin_offset
}

// ---------------------------------------------------------------------------
// ConsumeMessageConcurrentlyService —— 对齐
// `ConsumeMessageConcurrentlyService.java:52-99,182-340`
// ---------------------------------------------------------------------------

/// Java: 并发消费监听器（状态返回型；`MessageListenerConcurrently` 的服务侧形态）。
pub type ConcurrentListener =
    Arc<dyn Fn(&[MessageExt]) -> ConsumeConcurrentlyStatus + Send + Sync>;

/// Java: `sendMessageBack(msg, delayLevel, brokerName)`（失败重投；返回是否成功）。
///
/// 单进程形态收敛为布尔回调（broker 重投由调用方注入；`reconsumeTimes + 1`
/// 由调用处预增，见 `consume_concurrently_batch`）。
pub type SendMessageBackFn = Arc<dyn Fn(&MessageExt) -> bool + Send + Sync>;

/// Java: 位点提交回调（`updateOffset(mq, offset, increaseOnly=true)`）。
///
/// 调用方通常绑定 `commit_consumed_offset`（远端 `RemoteBrokerOffsetStore` 的
/// `increaseOnly` 路径或本地 `update_offset_increase_only`）。
pub type UpdateOffsetFn = Arc<dyn Fn(i64) + Send + Sync>;

/// Java: `processConsumeResult` 单批处理结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConcurrentConsumeOutcome {
    /// 一次性确认的条数（SUCCESS 全批）
    pub acked: usize,
    /// `sendMessageBack` 成功的条数
    pub sent_back_ok: usize,
    /// `sendMessageBack` 失败、回插 `ProcessQueue` 的条数
    pub sent_back_failed: usize,
    /// 本次提交的位点（`< 0` 表示树空到无法确定时未提交）
    pub next_offset: i64,
}

/// Java: `ConsumeRequest#run` + `processConsumeResult`
/// （`ConsumeMessageConcurrentlyService.java:182-340`）。
///
/// - 监听器返回/抛异常（`catch Exception → RECONSUME_LATER`）决定 `ackIndex`；
/// - SUCCESS → 全批确认（`removeMessage → updateOffset`）；
/// - RECONSUME_LATER：广播直接丢弃（`remove + updateOffset`），集群逐条
///   `reconsumeTimes + 1` 后 `sendMessageBack`，失败的经
///   `makeMessageToConsumeAgain` 回插（`sendMessageBack` 失败延迟重入语义；
///   调用方以 `increaseOnly` 提交避免位点回退）；
/// - 调用前后 `hook/RT/TPS` 统计为单机省略项（见函数注释）。
pub fn consume_concurrently_batch(
    msgs: &[MessageExt],
    pq: &ProcessQueue,
    listener: &ConcurrentListener,
    send_back: &SendMessageBackFn,
    update_offset: &UpdateOffsetFn,
    is_broadcasting: bool,
) -> ConcurrentConsumeOutcome {
    // Java: try { status = listener.consumeMessage(...) } catch (Throwable e) { RECONSUME_LATER }
    let status = catch_unwind(AssertUnwindSafe(|| listener(msgs)))
        .unwrap_or(ConsumeConcurrentlyStatus::ReconsumeLater);
    match status {
        ConsumeConcurrentlyStatus::ConsumeSuccess => {
            let next = pq.remove_message(msgs);
            if next >= 0 {
                update_offset(next);
            }
            ConcurrentConsumeOutcome {
                acked: msgs.len(),
                sent_back_ok: 0,
                sent_back_failed: 0,
                next_offset: next,
            }
        }
        ConsumeConcurrentlyStatus::ReconsumeLater => {
            if is_broadcasting {
                // Java: 广播模式失败直接丢弃（`processConsumeResult` broadcast 分支）。
                let next = pq.remove_message(msgs);
                if next >= 0 {
                    update_offset(next);
                }
                return ConcurrentConsumeOutcome {
                    acked: 0,
                    sent_back_ok: 0,
                    sent_back_failed: 0,
                    next_offset: next,
                };
            }
            // Java: 集群按失败逐条 sendMessageBack（`reconsumeTimes++`，延迟级别
            // `3 + reconsumeTimes` 由 broker 侧解释，此处仅递增次数）。
            let mut requeue = Vec::new();
            let mut ok = 0usize;
            for m in msgs {
                let mut back = m.clone();
                back.reconsume_times += 1;
                if send_back(&back) {
                    ok += 1;
                } else {
                    requeue.push(back);
                }
            }
            let removed_next = pq.remove_message(msgs);
            if !requeue.is_empty() {
                pq.make_message_to_consume_again(requeue.clone());
            }
            // 回插后树头即最早待重投位点；树空则沿用摘除返回值。
            // 树空且无摘除时为 -1（Java `result = -1` 初值），此时不提交
            // 位点（与 SUCCESS/广播分支的 `next >= 0` 守卫一致）。
            let next = pq
                .snapshot_offsets()
                .into_iter()
                .next()
                .unwrap_or(removed_next);
            if next >= 0 {
                update_offset(next);
            }
            ConcurrentConsumeOutcome {
                acked: 0,
                sent_back_ok: ok,
                sent_back_failed: requeue.len(),
                next_offset: next,
            }
        }
    }
}

/// Java: `submitConsumeRequestLater` 重试延迟 5s
/// （`ConsumeMessageConcurrentlyService.java:231-313` 的 `RejectedExecutionException` 路径）。
pub const RETRY_SUBMIT_DELAY_MILLIS: u64 = 5_000;

#[derive(Clone)]
struct ConcurrentJob {
    msgs: Vec<MessageExt>,
    pq: Arc<ProcessQueue>,
    is_broadcasting: bool,
    listener: ConcurrentListener,
    send_back: SendMessageBackFn,
    update_offset: UpdateOffsetFn,
    batch_max_size: usize,
}

/// Java: `ConsumeMessageConcurrentlyService`
/// （`ThreadPoolExecutor(core=min,max,60s,LinkedBlockingQueue,ConsumeMessageThread_)`
/// + 两路调度器；`ConsumeMessageConcurrentlyService.java:52-99`）。
///
/// 单进程形态：`mpsc` 队列 + N 个工作线程；`submit` 按
/// `consumeMessageBatchMaxSize` 切批（`submitConsumeRequest`），发送失败
/// （对端已关闭）转入延迟重试表（`submitConsumeRequestLater` 5s 语义，
/// 由调用方经 `drain_delayed_retries` 取回重投）。
pub struct ConsumeMessageConcurrentlyService {
    batch_max_size: usize,
    sender: Mutex<Option<Sender<Option<ConcurrentJob>>>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    delayed_retries: Mutex<Vec<ConcurrentJob>>,
}

impl ConsumeMessageConcurrentlyService {
    /// Java: 构造（线程数收敛为 `thread_count.max(1)`；Java 默认 min/max 20）。
    pub fn new(batch_max_size: usize, thread_count: usize) -> Arc<Self> {
        let (tx, rx) = channel::<Option<ConcurrentJob>>();
        let rx = Arc::new(Mutex::new(rx));
        let svc = Arc::new(Self {
            batch_max_size: batch_max_size.max(1),
            sender: Mutex::new(Some(tx)),
            workers: Mutex::new(Vec::new()),
            delayed_retries: Mutex::new(Vec::new()),
        });
        let n = thread_count.max(1);
        for _ in 0..n {
            let rx = Arc::clone(&rx);
            let handle = std::thread::spawn(move || loop {
                let job = { rx.lock().unwrap().recv() };
                match job {
                    Ok(Some(job)) => {
                        for chunk in job.msgs.chunks(job.batch_max_size) {
                            consume_concurrently_batch(
                                chunk,
                                &job.pq,
                                &job.listener,
                                &job.send_back,
                                &job.update_offset,
                                job.is_broadcasting,
                            );
                        }
                    }
                    _ => break,
                }
            });
            svc.workers.lock().unwrap().push(handle);
        }
        svc
    }

    /// Java: `submitConsumeRequest(msgs, processQueue, messageQueue, dispatchToConsume)`。
    ///
    /// 整批入队（工作线程内按 `batch_max_size` 切分）；发送失败转延迟重试表。
    pub fn submit_consume_request(
        &self,
        msgs: Vec<MessageExt>,
        pq: Arc<ProcessQueue>,
        is_broadcasting: bool,
        listener: ConcurrentListener,
        send_back: SendMessageBackFn,
        update_offset: UpdateOffsetFn,
    ) {
        let job = ConcurrentJob {
            msgs,
            pq,
            is_broadcasting,
            listener,
            send_back,
            update_offset,
            batch_max_size: self.batch_max_size,
        };
        let sent_ok = self
            .sender
            .lock()
            .unwrap()
            .as_ref()
            .map(|tx| tx.send(Some(job.clone())))
            .transpose()
            .map(|o| o.is_some())
            .unwrap_or(false);
        if !sent_ok {
            self.delayed_retries.lock().unwrap().push(job);
        }
    }

    /// Java: `cleanExpiredMsg` 调度的过期清理（单次至多 16 条，见 `ProcessQueue`）。
    pub fn clean_expire_msg(&self, pq: &ProcessQueue, expire_millis: i64) -> usize {
        pq.clean_expired_msg(expire_millis).len()
    }

    /// 延迟重试表规模（`submitConsumeRequestLater` 语义的本地表）。
    pub fn delayed_retry_count(&self) -> usize {
        self.delayed_retries.lock().unwrap().len()
    }

    /// 取回延迟重试任务（调用方 5s 后重投）。
    pub fn drain_delayed_retries(&self) -> Vec<(Vec<MessageExt>, Arc<ProcessQueue>)> {
        self.delayed_retries
            .lock()
            .unwrap()
            .drain(..)
            .map(|job| (job.msgs, job.pq))
            .collect()
    }

    /// Java: `shutdown()` —— 停止投递并 join 工作线程（调用后任务已排空）。
    pub fn shutdown(&self) {
        let tx = self.sender.lock().unwrap().take();
        if let Some(tx) = tx {
            let workers = std::mem::take(&mut *self.workers.lock().unwrap());
            for _ in &workers {
                let _ = tx.send(None);
            }
            drop(tx);
            for h in workers {
                let _ = h.join();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// ConsumeMessageOrderlyService —— 对齐
// `ConsumeMessageOrderlyService.java:55-96,197-260,262-397,398-558`
// ---------------------------------------------------------------------------

/// Java: `REBALANCE_LOCK_INTERVAL` = 20000ms（`lockMQPeriodically` 周期）。
pub const ORDERLY_LOCK_INTERVAL_MILLIS: u64 = 20_000;

/// Java: `tryLockLaterAndReconsume` 锁命中后的重投延迟 10ms。
pub const ORDERLY_TRY_LOCK_DELAY_MILLIS: u64 = 10;

/// Java: 锁未命中时的重投延迟 3000ms。
pub const ORDERLY_LOCK_FAIL_RECONSUME_DELAY_MILLIS: u64 = 3000;

/// Java: `MAX_TIME_CONSUME_CONTINUOUSLY` = 60000ms（单轮连续消费上限）。
pub const MAX_TIME_CONSUME_CONTINUOUSLY_MILLIS: u64 = 60_000;

/// Java: `MessageQueueLock#fetchLockObject` —— 同队列返回同一锁对象。
#[derive(Default)]
pub struct MessageQueueLock {
    locks: Mutex<HashMap<(String, i32), Arc<Mutex<()>>>>,
}

impl MessageQueueLock {
    /// Java: `fetchLockObject(messageQueue)`。
    pub fn fetch_lock_object(&self, topic: &str, queue_id: i32) -> Arc<Mutex<()>> {
        let mut locks = self.locks.lock().unwrap();
        locks
            .entry((topic.to_string(), queue_id))
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

/// Java: 顺序消费监听器（`MessageListenerOrderly`）。
pub type OrderlyListener = Arc<dyn Fn(&[MessageExt]) -> ConsumeOrderlyStatus + Send + Sync>;

/// Java: 顺序消费单轮结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderlyConsumeOutcome {
    /// Java: SUCCESS/COMMIT —— `commit + updateOffset`
    Consumed { next_offset: i64 },
    /// Java: ROLLBACK —— 已回滚，调用方稍后重消费
    RolledBack,
    /// Java: SUSPEND_CURRENT_QUEUE_A_MOMENT —— 已回滚/回投，按延迟后重消费
    Suspended { delay_millis: u64 },
    /// 队列已空/已停止，本轮无动作
    NoMessage,
}

/// Java: `getMaxReconsumeTimes` —— `-1` 视为 `Integer.MAX_VALUE`。
pub fn max_reconsume_times_effective(max_reconsume_times: i32) -> i32 {
    if max_reconsume_times == -1 {
        i32::MAX
    } else {
        max_reconsume_times
    }
}

/// Java: `checkReconsumeTimes` —— 任一消息 `reconsumeTimes` 触顶时返回 true
/// （调用方走 `sendMessageBack` / 死信分支而非普通挂起）。
pub fn check_reconsume_times(msgs: &[MessageExt], max_reconsume_times: i32) -> bool {
    let max = max_reconsume_times_effective(max_reconsume_times);
    msgs.iter().any(|m| m.reconsume_times >= max)
}

/// Java: `ConsumeMessageOrderlyService`
/// （`ConsumeMessageOrderlyService.java:55-96` 构造 + 锁表 + 停止位）。
pub struct ConsumeMessageOrderlyService {
    batch_max_size: usize,
    suspend_current_queue_time_millis: u64,
    max_reconsume_times: i32,
    locks: MessageQueueLock,
    stopped: AtomicBool,
}

impl ConsumeMessageOrderlyService {
    /// Java: 构造（`consumeMessageBatchMaxSize/suspendCurrentQueueTimeMillis/
    /// maxReconsumeTimes`；锁表 + 停止位初始化）。
    pub fn new(
        batch_max_size: usize,
        suspend_current_queue_time_millis: u64,
        max_reconsume_times: i32,
    ) -> Self {
        Self {
            batch_max_size: batch_max_size.max(1),
            suspend_current_queue_time_millis,
            max_reconsume_times,
            locks: MessageQueueLock::default(),
            stopped: AtomicBool::new(false),
        }
    }

    /// Java: `lockOneMQ(mq)`（集群模式；单进程直接置 `locked`）。
    pub fn lock_mq(&self, pq: &ProcessQueue) {
        pq.set_locked(true);
    }

    /// Java: `lockMQPeriodically`（`REBALANCE_LOCK_INTERVAL` 周期，集群才加锁）。
    pub fn lock_all_mq(&self, pqs: &[Arc<ProcessQueue>], is_clustering: bool) {
        if is_clustering {
            for pq in pqs {
                pq.set_locked(true);
            }
        }
    }

    /// Java: `unlockAllMQ`（`shutdown` 路径）。
    pub fn unlock_all_mq(&self, pqs: &[Arc<ProcessQueue>]) {
        for pq in pqs {
            pq.set_locked(false);
        }
    }

    /// Java: `shutdown()`。
    pub fn shutdown(&self) {
        self.stopped.store(true, Ordering::SeqCst);
    }

    /// Java: `ConsumeRequest#run`（`ConsumeMessageOrderlyService.java:262-397`）。
    ///
    /// - 经 `fetchLockObject` 互斥（Java: `synchronized` + BROADCASTING /
    ///   `isLocked && !isLockExpired` 门控；单进程恒串行化，门控由调用方流控保证）；
    /// - `takeMessages(batchMaxSize) + commit/rollback`（`consumingMsgOrderlyTreeMap`）；
    /// - 状态矩阵：SUCCESS/COMMIT → `commit + updateOffset`；ROLLBACK → `rollback`；
    ///   SUSPEND → 未超限 `rollback` + 挂起延迟，超限逐条 `sendMessageBack`
    ///  （延迟级别 `3 + reconsumeTimes` 由 broker 侧解释）成功则 `commit`、
    ///   失败则 `rollback`；
    /// - `MAX_TIME_CONSUME_CONTINUOUSLY` 60s 循环保护。
    pub fn consume(
        &self,
        pq: &Arc<ProcessQueue>,
        topic: &str,
        queue_id: i32,
        listener: &OrderlyListener,
        send_back: &SendMessageBackFn,
        update_offset: &UpdateOffsetFn,
    ) -> OrderlyConsumeOutcome {
        if self.stopped.load(Ordering::SeqCst) || pq.is_dropped() {
            return OrderlyConsumeOutcome::NoMessage;
        }
        let guard = self.locks.fetch_lock_object(topic, queue_id);
        let _lock = guard.lock().unwrap();
        let start = Instant::now();
        let mut last = OrderlyConsumeOutcome::NoMessage;
        loop {
            if self.stopped.load(Ordering::SeqCst) || pq.is_dropped() {
                break;
            }
            let batch = pq.take_messages(self.batch_max_size);
            if batch.is_empty() {
                break;
            }
            // Java: try { status = listener.consumeMessage(...) }（异常按挂起处理）。
            let status = catch_unwind(AssertUnwindSafe(|| listener(&batch)))
                .unwrap_or(ConsumeOrderlyStatus::SuspendCurrentQueueAMoment);
            match status {
                ConsumeOrderlyStatus::Success | ConsumeOrderlyStatus::Commit => {
                    let next = pq.commit();
                    if next >= 0 {
                        update_offset(next);
                    }
                    last = OrderlyConsumeOutcome::Consumed { next_offset: next };
                }
                ConsumeOrderlyStatus::Rollback => {
                    pq.rollback();
                    last = OrderlyConsumeOutcome::RolledBack;
                    break;
                }
                ConsumeOrderlyStatus::SuspendCurrentQueueAMoment => {
                    if check_reconsume_times(&batch, self.max_reconsume_times) {
                        // 超限：逐条 sendMessageBack；全成功则 commit（broker 重投/死信），
                        // 任一失败则 rollback（本地保留）。
                        let mut all_ok = true;
                        for m in &batch {
                            let mut back = m.clone();
                            back.reconsume_times += 1;
                            if !send_back(&back) {
                                all_ok = false;
                            }
                        }
                        if all_ok {
                            let next = pq.commit();
                            if next >= 0 {
                                update_offset(next);
                            }
                        } else {
                            pq.rollback();
                        }
                    } else {
                        pq.rollback();
                    }
                    last = OrderlyConsumeOutcome::Suspended {
                        delay_millis: self.suspend_current_queue_time_millis,
                    };
                    break;
                }
            }
            if start.elapsed() > Duration::from_millis(MAX_TIME_CONSUME_CONTINUOUSLY_MILLIS) {
                break;
            }
        }
        last
    }
}

// ---------------------------------------------------------------------------
// PullMessageService —— 对齐 `PullMessageService`（拉取线程）
// ---------------------------------------------------------------------------

/// 拉取任务信封（`delay_millis` 为 `executePullRequestLater` 延迟）。
///
/// 历史形态：延迟任务与即时任务同通道，工作线程 `sleep(delay)` 导致队头阻塞；
/// 现延迟走独立 timer 线程 + 到期转入，`delay_millis` 在此通道恒为 0
/// （保留字段以兼容既有调用）。
pub struct PullEnvelope {
    /// 待拉取的队列任务
    pub request: PullRequest,
    /// Java: `executePullRequestLater(pullRequest, timeDelay)` 的延迟
    pub delay_millis: u64,
}

/// Java: `PullMessageService`（单拉取线程；`executePullRequestImmediately/Later`）。
///
/// 单进程形态：即时通道 `mpsc` + 1 个工作线程按序执行 `pull → handle`；
/// 延迟任务另入 `timer_queue`（`(到期墙钟, 序号)` 有序），由独立 timer 线程
/// 到期后转入即时通道 —— 对齐 Java `ScheduledExecutorService#schedule`
/// （工作线程永不 in-band `sleep`，即时任务不受延迟任务队头阻塞）。
/// `shutdown()` 先停 timer 并将其堆积任务直接转入即时通道排空，再停工作线程
/// （join 等待，不丢已提交任务，无墙钟等待）。
pub struct PullMessageService {
    sender: Mutex<Option<Sender<Option<PullEnvelope>>>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    timer_queue: Arc<Mutex<std::collections::BTreeMap<(i64, u64), PullRequest>>>,
    timer_seq: Arc<AtomicU64>,
    timer_stop: Arc<AtomicBool>,
    timer_handle: Mutex<Option<JoinHandle<()>>>,
}

impl PullMessageService {
    /// Java: `PullMessageService` 构造并起线程（`pull` 拉取，`handle` 处理结果）。
    pub fn new<F, H>(pull: Arc<F>, handle: Arc<H>) -> Arc<Self>
    where
        F: Fn(&PullRequest) -> PullResult + Send + Sync + 'static,
        H: Fn(&PullRequest, PullResult) + Send + Sync + 'static,
    {
        let (tx, rx) = channel::<Option<PullEnvelope>>();
        let svc = Arc::new(Self {
            sender: Mutex::new(Some(tx.clone())),
            workers: Mutex::new(Vec::new()),
            timer_queue: Arc::new(Mutex::new(std::collections::BTreeMap::new())),
            timer_seq: Arc::new(AtomicU64::new(0)),
            timer_stop: Arc::new(AtomicBool::new(false)),
            timer_handle: Mutex::new(None),
        });
        let handle_thread = std::thread::spawn(move || loop {
            match rx.recv() {
                Ok(Some(env)) => {
                    let result = pull(&env.request);
                    handle(&env.request, result);
                }
                _ => break,
            }
        });
        svc.workers.lock().unwrap().push(handle_thread);
        // Timer 线程：到期任务转入即时通道（20ms 切片轮询，停机感知）。
        let tq = Arc::clone(&svc.timer_queue);
        let stop = Arc::clone(&svc.timer_stop);
        let timer = std::thread::spawn(move || loop {
            let next_due: Option<(i64, u64)> =
                tq.lock().unwrap().keys().next().copied();
            match next_due {
                None => {
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
                Some(key) => {
                    let now = crate::client::process_queue::now_millis();
                    if key.0 <= now {
                        let req = tq.lock().unwrap().remove(&key);
                        if let Some(req) = req {
                            let _ = tx.send(Some(PullEnvelope {
                                request: req,
                                delay_millis: 0,
                            }));
                        }
                    } else {
                        if stop.load(Ordering::SeqCst) {
                            break;
                        }
                        let wait = (key.0 - now).min(20) as u64;
                        std::thread::sleep(Duration::from_millis(wait));
                    }
                }
            }
        });
        *svc.timer_handle.lock().unwrap() = Some(timer);
        svc
    }

    /// Java: `executePullRequestImmediately(pullRequest)`。
    pub fn execute_pull_request_immediately(&self, req: PullRequest) {
        if let Some(tx) = self.sender.lock().unwrap().as_ref() {
            let _ = tx.send(Some(PullEnvelope { request: req, delay_millis: 0 }));
        }
    }

    /// Java: `executePullRequestLater(pullRequest, timeDelay)`。
    ///
    /// 入 timer 延迟队列，到期由 timer 线程转入即时通道（工作线程不阻塞）。
    pub fn execute_pull_request_later(&self, req: PullRequest, delay_millis: u64) {
        let due = crate::client::process_queue::now_millis()
            .saturating_add(delay_millis as i64);
        let seq = self.timer_seq.fetch_add(1, Ordering::SeqCst);
        self.timer_queue.lock().unwrap().insert((due, seq), req);
    }

    /// Java: `shutdown()` —— 排空后退出（join 等待，不丢已提交任务）。
    pub fn shutdown(&self) {
        // 1. 停 timer；堆积的延迟任务直接转入即时通道（无墙钟等待）。
        self.timer_stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.timer_handle.lock().unwrap().take() {
            let _ = h.join();
        }
        if let Some(tx) = self.sender.lock().unwrap().as_ref() {
            let mut tq = self.timer_queue.lock().unwrap();
            let keys: Vec<(i64, u64)> = tq.keys().copied().collect();
            for k in keys {
                if let Some(req) = tq.remove(&k) {
                    let _ = tx.send(Some(PullEnvelope { request: req, delay_millis: 0 }));
                }
            }
        }
        // 2. 停工作线程（排空即时通道后退出）。
        let tx = self.sender.lock().unwrap().take();
        if let Some(tx) = tx {
            let workers = std::mem::take(&mut *self.workers.lock().unwrap());
            let _ = tx.send(None);
            drop(tx);
            for h in workers {
                let _ = h.join();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// DefaultMQPushConsumer 运行面 —— 订阅 / 位点 / rebalance / 拉取闭环
// ---------------------------------------------------------------------------

/// Java: `pull_with_process_queue` 单轮拉取 + 消费结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullConsumeOutcome {
    /// 拉到并消费成功（监听器无 panic），位点已 `increaseOnly` 提交
    Consumed { next_offset: i64 },
    /// 监听器 panic（Java `catch Exception → RECONSUME_LATER`），消息已回插
    Requeued,
    /// 流控推迟（调用方按 `delay_millis` 重排；流控三项 50ms）
    FlowDeferred { delay_millis: u64 },
    /// Java: `isPause()` —— 调用方 1000ms 后重排
    Paused,
    /// 服务未 `RUNNING`
    NotRunning,
    /// 队列已废弃
    Dropped,
    /// Java: NO_NEW_MSG（`correctTagsOffset` 后位点）
    NoNew { next_offset: i64 },
    /// Java: NO_MATCHED_MSG（`correctTagsOffset` 后位点）
    NoMatched { next_offset: i64 },
    /// Java: OFFSET_ILLEGAL —— 已纠偏到 `min_offset` 并提交
    OffsetIllegalCorrected { corrected_offset: i64 },
}

impl DefaultMQPushConsumer {
    /// Java: `registerMessageListener(MessageListenerOrderly)`。
    pub fn register_message_listener_orderly(&self, listener: MessageListenerOrderly) {
        *self.orderly_listener.lock().unwrap() = Some(listener);
    }

    /// Java: `subscribe(topic, subExpression)`（expressionType 默认为 `TAG`）。
    pub fn subscribe(&self, topic: &str, sub_expression: &str) {
        self.subscribe_with_type(topic, sub_expression, "TAG");
    }

    /// Java: `subscribe(topic, subExpression)` 全形态（含 `SQL92`）。
    pub fn subscribe_with_type(&self, topic: &str, sub_expression: &str, expression_type: &str) {
        self.subscription_table.lock().unwrap().insert(
            topic.to_string(),
            crate::client::rebalance::SubscriptionData {
                topic: topic.to_string(),
                sub_string: sub_expression.to_string(),
                expression_type: expression_type.to_string(),
                sub_version: crate::client::process_queue::now_millis(),
            },
        );
    }

    /// Java: `unsubscribe(topic)`。
    pub fn unsubscribe(&self, topic: &str) {
        self.subscription_table.lock().unwrap().remove(topic);
    }

    /// Java: `getSubscriptionInner().get(topic)`。
    pub fn get_subscription(&self, topic: &str) -> Option<crate::client::rebalance::SubscriptionData> {
        self.subscription_table.lock().unwrap().get(topic).cloned()
    }

    /// 已订阅 topic 快照。
    pub fn subscription_topics(&self) -> Vec<String> {
        self.subscription_table.lock().unwrap().keys().cloned().collect()
    }

    /// Java: `postSubscriptionWhenPull` 拉取订阅下发门
    /// （`DefaultMQPushConsumer` 开关 + `PullAPIWrapper#pullKernelImpl` 下发分支）。
    ///
    /// - 开关关（false，Java 默认）→ 拉取不携带订阅 selector，返回 `None`
    ///  （broker 用服务端心跳快照；与注释“默认不随拉取下发”一致）；
    /// - 开关开（true）→ 返回当前订阅（含 TAG/SQL92 表达式与版本），随拉取下发；
    /// - `%RETRY%` 前缀恒返回 `None`（Java `RebalanceImpl.java:217-260`
    ///   `rebalanceByTopic` 跳过 `%RETRY%`，重试由重试队列/hook 处理，
    ///   不参与按订阅拉取）。
    pub fn subscription_for_pull(
        &self,
        topic: &str,
    ) -> Option<crate::client::rebalance::SubscriptionData> {
        if topic.starts_with("%RETRY%") {
            return None;
        }
        if !self.consumer_config.lock().unwrap().post_subscription_when_pull {
            return None;
        }
        self.get_subscription(topic)
    }

    /// Java: `getConsumeFromWhere`
    pub fn consume_from_where(&self) -> ConsumeFromWhere {
        *self.consume_from_where.lock().unwrap()
    }

    /// Java: `setConsumeFromWhere`
    pub fn set_consume_from_where(&self, v: ConsumeFromWhere) {
        *self.consume_from_where.lock().unwrap() = v;
        self.consumer_config.lock().unwrap().consume_from_where = v;
    }

    /// 当前参数快照。
    pub fn consumer_config_snapshot(&self) -> ConsumerConfig {
        self.consumer_config.lock().unwrap().clone()
    }

    /// 更新参数（调用方负责 `check_config`；`start_checked` 会复检）。
    pub fn update_consumer_config(&self, cfg: ConsumerConfig) {
        self.set_consume_from_where(cfg.consume_from_where);
        *self.consumer_config.lock().unwrap() = cfg;
    }

    /// Java: `setMessageModel`
    pub fn set_message_model_clustering(&self, clustering: bool) {
        self.message_model_clustering.store(clustering, Ordering::SeqCst);
        self.consumer_config.lock().unwrap().message_model = if clustering {
            MessageModel::Clustering
        } else {
            MessageModel::Broadcasting
        };
    }

    /// 当前服务状态。
    pub fn service_state(&self) -> ServiceState {
        *self.service_state.lock().unwrap()
    }

    /// Java: `isPause`。
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    /// Java: `suspend()`。
    pub fn suspend(&self) {
        self.paused.store(true, Ordering::SeqCst);
    }

    /// Java: `resume()`（调用方随后触发 `doRebalance`）。
    pub fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
    }

    /// 注入远端位点存储（集群形态；置入后提交走 `increaseOnly` 远端路径）。
    pub fn set_remote_offset_store(&self, store: Arc<RemoteBrokerOffsetStore>) {
        *self.remote_offset_store.lock().unwrap() = Some(store);
    }

    /// Java: 位点提交（并发/顺序服务共用；`increaseOnly=true`，并发完成不回调旧位点）。
    pub fn commit_consumed_offset(&self, topic: &str, queue_id: i32, offset: i64) {
        if let Some(remote) = self.remote_offset_store.lock().unwrap().as_ref() {
            remote.update_offset(topic, queue_id, offset, true);
        } else {
            self.offset_store.update_offset_increase_only(
                &self.consumer_group,
                topic,
                queue_id,
                offset,
            );
        }
    }

    /// Java: `updateTopicSubscribeInfoWhenSubscriptionChanged(topic, mqs)`。
    pub fn update_topic_subscribe_info_when_subscription_changed(
        &self,
        topic: &str,
        mqs: Vec<MessageQueue>,
    ) {
        self.topic_subscribe_info
            .lock()
            .unwrap()
            .insert(topic.to_string(), mqs);
    }

    /// Java: `fetchSubscribeMessageQueues(topic)`（无路由时 `Err`，对齐无路由抛错）。
    pub fn fetch_subscribe_message_queues(&self, topic: &str) -> Result<Vec<MessageQueue>, String> {
        self.topic_subscribe_info
            .lock()
            .unwrap()
            .get(topic)
            .cloned()
            .filter(|mqs| !mqs.is_empty())
            .ok_or_else(|| format!("NO_ROUTE for topic {}", topic))
    }

    /// Java: `start()` 全链（`DefaultMQPushConsumerImpl.java:574-660`）。
    ///
    /// - `checkConfig` 参数校验；
    /// - 集群模式复制订阅到 `%RETRY%group`（`copySubscription`）；
    /// - `instanceName` 归一化 / `MQClientInstance#getOrCreate` /
    ///   `registerConsumer` / `PullAPIWrapper` + filter 钩子：单进程无网络，
    ///   收敛为桩（`register_consumer` 返回 `Ok`，heartbeat/doRebalance 由
    ///   `do_rebalance` 显式触发，见方法注释）；
    /// - 路由检查：每个订阅 topic 必须已有 `topicSubscribeInfo`，否则 `Err`。
    pub fn start_checked(&self) -> Result<(), String> {
        self.consumer_config.lock().unwrap().check_config()?;
        if self.message_model_clustering.load(Ordering::SeqCst) {
            let retry = format!("%RETRY%{}", self.consumer_group);
            self.subscription_table.lock().unwrap().entry(retry.clone()).or_insert(
                crate::client::rebalance::SubscriptionData {
                    topic: retry,
                    sub_string: "*".to_string(),
                    expression_type: "TAG".to_string(),
                    sub_version: crate::client::process_queue::now_millis(),
                },
            );
        }
        for topic in self.subscription_topics() {
            if topic.starts_with("%RETRY%") {
                continue;
            }
            self.fetch_subscribe_message_queues(&topic)?;
        }
        *self.service_state.lock().unwrap() = ServiceState::Running;
        Ok(())
    }

    /// Java: `registerConsumer` 桩（单进程无 `MQClientInstance`，保留语义入口）。
    pub fn register_consumer(&self) -> Result<(), String> {
        if self.consumer_group.is_empty() {
            return Err("consumerGroup is empty".to_string());
        }
        Ok(())
    }

    /// Java: `persistConsumerOffset`（`shutdown/rebalance` 路径）。
    ///
    /// 远端存储存在时对集合内队列 `persistAll`（不在集合的摘除内存进度）；
    /// 纯本地形态无 broker 落盘位（`OffsetStore` 即内存），直接返回。
    pub fn persist_consumer_offset_for(&self, mqs: &[(String, i32)]) {
        if let Some(remote) = self.remote_offset_store.lock().unwrap().as_ref() {
            let set: HashSet<(String, i32)> = mqs.iter().cloned().collect();
            remote.persist_all(&set);
        }
    }

    /// Java: `doRebalance`（`DefaultMQPushConsumerImpl` 触发的队列分配 +
    /// `computePullFromWhere + dispatchPullRequest` 扇出）。
    ///
    /// 集群按 `AllocateAveragely` 分摊（rebalance 侧策略已就绪，见
    /// `RebalanceImpl#rebalanceByTopic`），广播拿全量；新队列经
    /// `compute_start_offset` 定起拉位点（`LAST/MIN/MAX/TIMESTAMP` +
    /// `MEMORY_FIRST_THEN_STORE/-1/-2` 处理）后入 `pending_pulls`；
    /// 不再归属的标记 `dropped` 并摘除；订阅版本刷新 + topic 级阈值重算
    /// （`messageQueueChanged`，topic 阈值 `-1` 时跳过）。
    pub fn do_rebalance(
        &self,
        current_cid: &str,
        all_cids: &HashMap<String, Vec<String>>,
    ) -> Vec<PullRequest> {
        let clustering = self.message_model_clustering.load(Ordering::SeqCst);
        // Java: `RebalanceImpl#isConsumeOrderly`（摘除分支 `removeUnnecessaryMessageQueue`
        // 的 unlock/persist 分流条件；单进程 = 是否注册了顺序监听器）。
        let is_order = self.orderly_listener.lock().unwrap().is_some();
        let consume_from_where = self.consume_from_where();
        let group = self.consumer_group.clone();
        let strategy = AllocateAveragely;
        let mut dispatched = Vec::new();
        let topics: Vec<String> = self
            .subscription_topics()
            .into_iter()
            .filter(|t| !t.starts_with("%RETRY%"))
            .collect();
        for topic in &topics {
            let mqs = self
                .topic_subscribe_info
                .lock()
                .unwrap()
                .get(topic)
                .cloned()
                .unwrap_or_default();
            if mqs.is_empty() {
                continue;
            }
            let cids = all_cids.get(topic).cloned().unwrap_or_default();
            let allocated: Vec<MessageQueue> = if !clustering {
                let mut all = mqs.clone();
                all.sort();
                all
            } else {
                if cids.is_empty() {
                    continue;
                }
                let mut a = mqs.clone();
                let mut c = cids.clone();
                crate::client::rebalance::rebalance(&strategy, current_cid, &mut a, &mut c)
            };
            // messageQueueChanged：版本刷新 + topic 阈值重算。
            {
                let now = crate::client::process_queue::now_millis();
                if let Some(mut sub) = self.get_subscription(topic) {
                    sub.sub_version = now;
                    self.subscription_table
                        .lock()
                        .unwrap()
                        .insert(topic.clone(), sub);
                }
                let cfg = self.consumer_config.lock().unwrap();
                let active = allocated.len().max(1) as i32;
                let cfg_topic = (cfg.pull_threshold_for_topic, cfg.pull_threshold_size_for_topic_mib);
                drop(cfg);
                if cfg_topic.0 != -1 {
                    let mut cfg = self.consumer_config.lock().unwrap();
                    cfg.pull_threshold_for_queue = (cfg_topic.0 / active).max(1);
                }
                if cfg_topic.1 != -1 {
                    let mut cfg = self.consumer_config.lock().unwrap();
                    cfg.pull_threshold_size_for_queue_mib = (cfg_topic.1 / active).max(1);
                }
            }
            let member: BTreeSet<MessageQueue> = allocated.iter().cloned().collect();
            for mq in &member {
                let mut owned = self.owned_queues.lock().unwrap();
                if owned.contains_key(mq) {
                    continue;
                }
                let pq = Arc::new(ProcessQueue::new());
                owned.insert(mq.clone(), Arc::clone(&pq));
                drop(owned);
                // computePullFromWhere：内存命中直接用，否则按起始语义回退。
                let stored = self
                    .offset_store
                    .read_offset(&group, &mq.topic, mq.queue_id);
                let next_offset = if stored >= 0 {
                    // removeDirtyOffset：低于 min 时纠偏到 min。
                    let probe = self.broker.get_message(&mq.topic, mq.queue_id, 0, 1);
                    if stored < probe.min_offset {
                        probe.min_offset
                    } else {
                        stored
                    }
                } else {
                    let probe = self.broker.get_message(&mq.topic, mq.queue_id, 0, 1);
                    compute_start_offset(
                        consume_from_where,
                        &mq.topic,
                        stored,
                        probe.min_offset,
                        probe.max_offset,
                    )
                    .unwrap_or(probe.min_offset)
                };
                let req = PullRequest {
                    consumer_group: group.clone(),
                    mq: mq.clone(),
                    process_queue: pq,
                    next_offset,
                };
                self.pending_pulls.lock().unwrap().push_back(req.clone());
                dispatched.push(req);
            }
            let stale: Vec<MessageQueue> = self
                .owned_queues
                .lock()
                .unwrap()
                .keys()
                .filter(|mq| mq.topic == *topic && !member.contains(*mq))
                .cloned()
                .collect();
            for mq in &stale {
                // Java: `RebalanceImpl#removeUnnecessaryMessageQueue`
                // （`persist(mq) → removeOffset(mq)`；顺序 + 集群 → `unlock(mq, true)`）。
                // `dropped` 先置位（rebalance 层已对齐：摘除回调必须观察到 dropped）。
                if let Some(pq) = self.owned_queues.lock().unwrap().remove(mq) {
                    pq.set_dropped(true);
                    if is_order && clustering {
                        // 顺序分支：单进程等价的 unlock = 清锁标记（无远端 lockBatchMQ）。
                        pq.set_locked(false);
                    } else if let Some(remote) =
                        self.remote_offset_store.lock().unwrap().as_ref()
                    {
                        // 远端形态先落 broker（Java `persist(mq)`，异常仅日志），
                        // 再摘内存进度；纯本地形态无位点落盘，直接摘内存。
                        remote.persist(&mq.topic, mq.queue_id);
                    }
                    self.offset_store
                        .remove_offset(&group, &mq.topic, mq.queue_id);
                }
            }
        }
        dispatched
    }

    /// Java: `executePullRequestLater`（流控/异常推迟；到期墙钟入队）。
    pub fn execute_pull_request_later(&self, req: PullRequest, delay_millis: u64) {
        let due = crate::client::process_queue::now_millis() + delay_millis as i64;
        self.delayed_pulls
            .lock()
            .unwrap()
            .push(DelayedPullRequest { request: req, due_millis: due });
    }

    /// 到期延迟任务转入即时队列（`PullMessageService` 收割入口）。
    pub fn take_due_requests(&self, now_millis: i64) -> usize {
        let mut delayed = self.delayed_pulls.lock().unwrap();
        let mut pending = self.pending_pulls.lock().unwrap();
        let mut n = 0;
        let mut i = 0;
        while i < delayed.len() {
            if delayed[i].due_millis <= now_millis {
                let d = delayed.remove(i);
                pending.push_back(d.request);
                n += 1;
            } else {
                i += 1;
            }
        }
        n
    }

    /// 取出全部即时拉取任务。
    pub fn take_pending(&self) -> Vec<PullRequest> {
        self.pending_pulls.lock().unwrap().drain(..).collect()
    }

    /// Java: `adjustThreadPool`（消息堆积时调参；单进程返回是否触发阈值）。
    pub fn adjust_thread_pool(&self, accumulate: u64) -> bool {
        accumulate > self.consumer_config.lock().unwrap().adjust_thread_pool_nums_threshold
    }

    /// 拉取位点是否过期（`now - lastPull > PULL_MAX_IDLE_TIME`）。
    pub fn is_queue_pull_expired(pq: &ProcessQueue) -> bool {
        crate::client::process_queue::now_millis() - pq.last_pull_timestamp()
            > PULL_MAX_IDLE_TIME_MILLIS
    }

    /// Java: `pullMessage` 门控 + `PullAPIWrapper#pull` + `PullCallback` 首轮处理
    /// （`DefaultMQPushConsumerImpl.java:213-301,306-488`）。
    ///
    /// - 门控：dropped/pause/服务状态/条数/字节/span（50ms 推迟语义经
    ///   `FlowDeferred{delay_millis: 50}` 返回，调用方 `execute_pull_request_later`）；
    /// - FOUND → 入 `ProcessQueue` + 并发监听器内联消费（panic 视为
    ///   `RECONSUME_LATER` 回插），成功 `increaseOnly` 提交；
    /// - NO_NEW / NO_MATCHED → `correctTagsOffset` 位点；
    /// - OFFSET_ILLEGAL → 纠偏到 `min_offset` + 提交（`removeDirtyOffset` +
    ///   persist 语义），队列标记 dropped（10s 后重建由调用方 `take_due` 调度）。
    pub fn pull_with_process_queue(
        &self,
        topic: &str,
        queue_id: i32,
        max_nums: i32,
        pq: &Arc<ProcessQueue>,
    ) -> PullConsumeOutcome {
        let running = *self.service_state.lock().unwrap() == ServiceState::Running;
        let paused = self.paused.load(Ordering::SeqCst);
        let cfg = self.consumer_config_snapshot();
        // Java: `pullMessage` 顺序门（DefaultMQPushConsumerImpl.java:213-301）——
        // 顺序模式 = 注册了顺序监听器（`registerMessageListener(MessageListenerOrderly)`）；
        // 锁态 = 该队列的 `ProcessQueue#locked`（`lockBatchMQ` 抢锁结果，
        // 见 `lock_one_mq`/`unlock_one_mq`），此前硬编码 false 使
        // `DeferOrderLock`/span-order 分支不可达。
        let is_order = self.orderly_listener.lock().unwrap().is_some();
        let order_locked = pq.is_locked();
        let decision = check_pull_flow_control(
            &cfg,
            pq.msg_count(),
            pq.msg_size_bytes(),
            pq.get_max_span(),
            paused,
            running,
            pq.is_dropped(),
            is_order,
            order_locked,
        );
        match decision {
            FlowControlDecision::GoAhead => {}
            FlowControlDecision::Dropped => return PullConsumeOutcome::Dropped,
            FlowControlDecision::ServiceNotRunning => return PullConsumeOutcome::NotRunning,
            FlowControlDecision::Paused => return PullConsumeOutcome::Paused,
            other => {
                return PullConsumeOutcome::FlowDeferred {
                    delay_millis: flow_control_delay_millis(other).unwrap_or(
                        PULL_TIME_DELAY_MILLS_WHEN_FLOW_CONTROL,
                    ),
                }
            }
        }
        let stored = self.offset_store.read_offset(&self.consumer_group, topic, queue_id);
        let offset = if stored >= 0 {
            stored
        } else {
            let probe = self.broker.get_message(topic, queue_id, 0, 1);
            compute_start_offset(
                cfg.consume_from_where,
                topic,
                stored,
                probe.min_offset,
                probe.max_offset,
            )
            .unwrap_or(probe.min_offset)
        };
        let result = self.broker.get_message(topic, queue_id, offset, max_nums);
        pq.update_last_pull_timestamp();
        match result.pull_status {
            PullStatus::Found => {
                if result.msg_found_list.is_empty() {
                    return PullConsumeOutcome::NoNew {
                        next_offset: result.next_begin_offset,
                    };
                }
                pq.put_message(result.msg_found_list.clone());
                let msgs = result.msg_found_list.clone();
                let ok = match self.listener.lock().unwrap().as_ref() {
                    Some(listener) => catch_unwind(AssertUnwindSafe(|| listener(&msgs))).is_ok(),
                    None => true,
                };
                if ok {
                    let next = pq.remove_message(&msgs);
                    if next >= 0 {
                        self.commit_consumed_offset(topic, queue_id, next);
                    }
                    PullConsumeOutcome::Consumed { next_offset: next }
                } else {
                    pq.make_message_to_consume_again(msgs);
                    PullConsumeOutcome::Requeued
                }
            }
            PullStatus::NoNewMsg => PullConsumeOutcome::NoNew {
                next_offset: correct_tags_offset(result.next_begin_offset),
            },
            PullStatus::NoMatchedMsg => PullConsumeOutcome::NoMatched {
                next_offset: correct_tags_offset(result.next_begin_offset),
            },
            PullStatus::OffsetIllegal => {
                pq.set_dropped(true);
                self.commit_consumed_offset(topic, queue_id, result.min_offset);
                PullConsumeOutcome::OffsetIllegalCorrected {
                    corrected_offset: result.min_offset,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
    use crate::remoting::net::RemotingServer;

    /// fake broker：内存 offset 表同时服务 UPDATE_CONSUMER_OFFSET（落盘）与
    /// QUERY_CONSUMER_OFFSET（读回；无记录 → QUERY_NOT_FOUND + V3_0_6_SNAPSHOT
    /// remark，与 `consumer_manage_processor` 约定一致）。
    fn fake_broker() -> String {
        let table: Arc<Mutex<HashMap<(String, String, i32), i64>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let t_update = Arc::clone(&table);
        let t_query = Arc::clone(&table);
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        server.register_processor(
            RequestCode::UpdateConsumerOffset,
            Arc::new(move |cmd: &RemotingCommand| {
                let group = cmd.get_ext_field("consumerGroup").unwrap_or("").to_string();
                let topic = cmd.get_ext_field("topic").unwrap_or("").to_string();
                let queue_id: i32 = cmd
                    .get_ext_field("queueId")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                let offset: i64 = cmd
                    .get_ext_field("commitOffset")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(-1);
                t_update
                    .lock()
                    .unwrap()
                    .insert((group, topic, queue_id), offset);
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        );
        server.register_processor(
            RequestCode::QueryConsumerOffset,
            Arc::new(move |cmd: &RemotingCommand| {
                let group = cmd.get_ext_field("consumerGroup").unwrap_or("");
                let topic = cmd.get_ext_field("topic").unwrap_or("");
                let queue_id: i32 = cmd
                    .get_ext_field("queueId")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                match t_query
                    .lock()
                    .unwrap()
                    .get(&(group.to_string(), topic.to_string(), queue_id))
                    .copied()
                {
                    Some(offset) => {
                        let mut resp =
                            RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                        resp.set_ext_field("offset", &offset.to_string());
                        resp
                    }
                    None => {
                        let mut resp = RemotingCommand::create_response(
                            ResponseCode::QueryNotFound,
                            cmd.opaque,
                        );
                        resp.remark = Some(
                            "Not found, V3_0_6_SNAPSHOT maybe this group consumer boot first"
                                .into(),
                        );
                        resp
                    }
                }
            }),
        );
        std::thread::spawn(move || {
            server.run();
        });
        addr
    }

    /// Task D: RemoteBrokerOffsetStore persist → 空内存 store 经 broker 读回。
    ///
    /// Java `RemoteBrokerOffsetStore#readOffset(MEMORY_FIRST_THEN_STORE)` 回退链 +
    /// `persist(mq)` → `updateConsumeOffsetToBroker`（`RemoteBrokerOffsetStore.java`
    /// readOffset/persist/updateConsumeOffsetToBroker 节）。
    #[test]
    fn remote_store_persist_then_read_back() {
        let addr = fake_broker();
        let api = Arc::new(MQClientAPIImpl::new(&addr).expect("connect must succeed"));
        let store = RemoteBrokerOffsetStore::new(Arc::clone(&api), "group-test");

        // 内存/broker 均无记录 → READ_FROM_MEMORY / MEMORY_FIRST_THEN_STORE 均为 -1
        assert_eq!(
            store.read_offset("TopicTest", 0, ReadOffsetType::ReadFromMemory),
            -1
        );
        assert_eq!(
            store.read_offset("TopicTest", 0, ReadOffsetType::MemoryFirstThenStore),
            -1
        );

        // 本地推进 + persist 落 broker
        store.update_offset("TopicTest", 0, 77, false);
        store.persist("TopicTest", 0);

        // 全新空内存 store 经 broker 读回 77（并回填内存）
        let store2 = RemoteBrokerOffsetStore::new(api, "group-test");
        assert_eq!(
            store2.read_offset("TopicTest", 0, ReadOffsetType::MemoryFirstThenStore),
            77
        );
        assert_eq!(
            store2.read_offset("TopicTest", 0, ReadOffsetType::ReadFromMemory),
            77
        );
        // broker 无记录的队列 → -1（Java catch MQBrokerException 分支）
        assert_eq!(
            store2.read_offset("TopicTest", 1, ReadOffsetType::ReadFromStore),
            -1
        );
    }

    /// Task D: persist_all 只落选中集合，不在集合内的内存进度被摘除
    /// （Java `persistAll(Set<MessageQueue>)` 的 update + remove unused mq 节）。
    #[test]
    fn remote_store_persist_all_prunes_unused() {
        let addr = fake_broker();
        let api = Arc::new(MQClientAPIImpl::new(&addr).expect("connect must succeed"));
        let store = RemoteBrokerOffsetStore::new(Arc::clone(&api), "group-pa");
        store.update_offset("TopicTest", 0, 10, false);
        store.update_offset("TopicTest", 1, 20, false);

        let mut keep = HashSet::new();
        keep.insert(("TopicTest".to_string(), 0));
        store.persist_all(&keep);

        // 队列 0 已落 broker：新 store 可读回
        let probe = RemoteBrokerOffsetStore::new(Arc::clone(&api), "group-pa");
        assert_eq!(
            probe.read_offset("TopicTest", 0, ReadOffsetType::ReadFromStore),
            10
        );
        assert_eq!(
            probe.read_offset("TopicTest", 1, ReadOffsetType::ReadFromStore),
            -1
        );
        // 队列 1 不在集合内 → 已从本 store 内存摘除
        assert_eq!(
            store.read_offset("TopicTest", 1, ReadOffsetType::ReadFromMemory),
            -1
        );
        assert_eq!(
            store.read_offset("TopicTest", 0, ReadOffsetType::ReadFromMemory),
            10
        );
    }

    /// Task D: update_offset increase_only 仅递增（Java `MixAll.compareAndIncreaseOnly`）。
    #[test]
    fn remote_store_update_offset_increase_only() {
        let addr = fake_broker();
        let api = Arc::new(MQClientAPIImpl::new(&addr).expect("connect must succeed"));
        let store = RemoteBrokerOffsetStore::new(api, "group-inc");
        store.update_offset("TopicTest", 0, 50, false);
        store.update_offset("TopicTest", 0, 30, true);
        assert_eq!(
            store.read_offset("TopicTest", 0, ReadOffsetType::ReadFromMemory),
            50
        );
        store.update_offset("TopicTest", 0, 60, true);
        assert_eq!(
            store.read_offset("TopicTest", 0, ReadOffsetType::ReadFromMemory),
            60
        );
        store.remove_offset("TopicTest", 0);
        assert_eq!(
            store.read_offset("TopicTest", 0, ReadOffsetType::ReadFromMemory),
            -1
        );
    }
}

#[cfg(test)]
mod consumer_runtime_tests {
    use super::*;
    use crate::common::message::Message;
    use crate::store::commit_log::MessageStoreConfig;
    use std::net::{Ipv4Addr, SocketAddrV4};

    fn test_host() -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911)
    }

    fn msg_at(topic: &str, offset: i64) -> MessageExt {
        let mut m = MessageExt::new(topic, vec![7, 8], test_host());
        m.queue_offset = offset;
        m.store_timestamp = crate::client::process_queue::now_millis();
        m
    }

    /// 进程内 broker（小文件规格；`main.rs` 演示规格的单测版）。
    fn test_broker(dir_suffix: &str) -> Arc<crate::broker::in_process::InProcessBroker> {
        let mut dir = std::env::temp_dir();
        dir.push(format!("rmq-push-{}-{}", std::process::id(), dir_suffix));
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 1024,
            mapped_file_size_consume_queue: 32,
            max_message_size: 1024 * 1024 * 4,
            file_reserved_time: 72,
            store_path_root_dir: dir,
            ..Default::default()
        };
        Arc::new(crate::broker::in_process::InProcessBroker::new(config, 4))
    }

    fn test_mq(topic: &str, queue_id: i32) -> MessageQueue {
        MessageQueue {
            topic: topic.to_string(),
            broker_name: "broker-a".to_string(),
            queue_id,
        }
    }

    fn started_consumer(group: &str, broker: Arc<crate::broker::in_process::InProcessBroker>) -> DefaultMQPushConsumer {
        let c = DefaultMQPushConsumer::new(group, Arc::clone(&broker));
        c.subscribe("T", "*");
        c.update_topic_subscribe_info_when_subscription_changed("T", vec![test_mq("T", 0)]);
        // 单测从队头消费：MIN 语义（默认 LAST 会从 max 起拉，首轮为空）。
        c.set_consume_from_where(ConsumeFromWhere::ConsumeFromMinOffset);
        c.start();
        assert_eq!(c.service_state(), ServiceState::Running);
        c
    }

    #[test]
    fn config_defaults_match_java_and_check_config_validates() {
        // Java DefaultMQPushConsumer.java:126-260 默认值。
        let cfg = ConsumerConfig::default();
        assert_eq!(cfg.pull_threshold_for_queue, 1000);
        assert_eq!(cfg.pull_threshold_size_for_queue_mib, 100);
        assert_eq!(cfg.pull_threshold_for_topic, -1);
        assert_eq!(cfg.pull_batch_size, 32);
        assert_eq!(cfg.pull_interval_millis, 0);
        assert_eq!(cfg.consume_thread_min, 20);
        assert_eq!(cfg.consume_thread_max, 20);
        assert_eq!(cfg.adjust_thread_pool_nums_threshold, 100_000);
        assert_eq!(cfg.consume_message_batch_max_size, 1);
        assert_eq!(cfg.consume_concurrently_max_span, 2000);
        assert_eq!(cfg.max_reconsume_times, -1);
        assert_eq!(cfg.suspend_current_queue_time_millis, 1000);
        assert_eq!(cfg.consume_timeout_minutes, 15);
        assert!(!cfg.post_subscription_when_pull);
        assert!(!cfg.unit_mode);
        cfg.check_config().unwrap();
        // 越界逐项拒绝（Java checkConfig 范围）。
        let mut bad = cfg.clone();
        bad.pull_threshold_for_queue = 0;
        assert!(bad.check_config().is_err());
        let mut bad = cfg.clone();
        bad.pull_threshold_for_queue = 65536;
        assert!(bad.check_config().is_err());
        let mut bad = cfg.clone();
        bad.consume_concurrently_max_span = 0;
        assert!(bad.check_config().is_err());
        let mut bad = cfg.clone();
        bad.consume_thread_min = 21;
        bad.consume_thread_max = 20;
        assert!(bad.check_config().is_err());
        let mut bad = cfg.clone();
        bad.consume_message_batch_max_size = 0;
        assert!(bad.check_config().is_err());
    }

    #[test]
    fn offset_store_increase_only_never_moves_backwards() {
        // Java MixAll.compareAndIncreaseOnly（并发完成不回调旧位点）。
        let store = OffsetStore::new();
        store.update_offset("G", "T", 0, 50);
        store.update_offset_increase_only("G", "T", 0, 30);
        assert_eq!(store.read_offset("G", "T", 0), 50);
        store.update_offset_increase_only("G", "T", 0, 60);
        assert_eq!(store.read_offset("G", "T", 0), 60);
        assert_eq!(apply_increase_only(50, 30), 50);
        assert_eq!(apply_increase_only(50, 60), 60);
    }

    #[test]
    fn do_rebalance_stale_removal_drops_and_clears_offset() {
        // Java `RebalanceImpl#removeUnnecessaryMessageQueue`：
        // 摘除先置 dropped，再 persist → removeOffset；保留队列不受影响。
        let broker = test_broker("stale-rm");
        let c = started_consumer("G-stale", Arc::clone(&broker));
        c.update_topic_subscribe_info_when_subscription_changed(
            "T",
            vec![test_mq("T", 0), test_mq("T", 1)],
        );
        let mut all = HashMap::new();
        all.insert("T".to_string(), vec!["c0".to_string()]);
        let d = c.do_rebalance("c0", &all);
        assert_eq!(d.len(), 2);
        c.offset_store.update_offset("G-stale", "T", 0, 10);
        c.offset_store.update_offset("G-stale", "T", 1, 41);
        // 路由收缩到仅 q0 → q1 被摘除。
        c.update_topic_subscribe_info_when_subscription_changed("T", vec![test_mq("T", 0)]);
        let d = c.do_rebalance("c0", &all);
        assert!(d.is_empty());
        assert_eq!(c.offset_store.read_offset("G-stale", "T", 1), -1);
        assert_eq!(c.offset_store.read_offset("G-stale", "T", 0), 10);
        assert_eq!(c.owned_queues.lock().unwrap().len(), 1);
    }

    #[test]
    fn do_rebalance_stale_removal_orderly_unlocks() {
        // Java 顺序分支（consumeOrderly + CLUSTERING → unlock）：单进程等价为清锁标记，
        // 内存进度同样摘除，dropped 先置位。
        let broker = test_broker("stale-orderly");
        let c = started_consumer("G-ord", Arc::clone(&broker));
        c.register_message_listener_orderly(Arc::new(|_| ConsumeOrderlyStatus::Success));
        c.update_topic_subscribe_info_when_subscription_changed(
            "T",
            vec![test_mq("T", 0), test_mq("T", 1)],
        );
        let mut all = HashMap::new();
        all.insert("T".to_string(), vec!["c0".to_string()]);
        let d = c.do_rebalance("c0", &all);
        assert_eq!(d.len(), 2);
        let stale_pq = c
            .owned_queues
            .lock()
            .unwrap()
            .get(&test_mq("T", 1))
            .cloned()
            .expect("q1 must be owned");
        stale_pq.set_locked(true);
        c.offset_store.update_offset("G-ord", "T", 1, 7);
        c.update_topic_subscribe_info_when_subscription_changed("T", vec![test_mq("T", 0)]);
        let _ = c.do_rebalance("c0", &all);
        assert!(stale_pq.is_dropped());
        assert!(!stale_pq.is_locked());
        assert_eq!(c.offset_store.read_offset("G-ord", "T", 1), -1);
    }

    #[test]
    fn compute_start_offset_covers_consume_from_where() {
        // Java RebalancePushImpl.java:142-230 起拉位点分支。
        let last = ConsumeFromWhere::ConsumeFromLastOffset;
        assert_eq!(compute_start_offset(last, "T", 42, 0, 100), Ok(42));
        assert_eq!(compute_start_offset(last, "T", -1, 0, 100), Ok(100));
        assert_eq!(compute_start_offset(last, "%RETRY%G", -1, 0, 100), Ok(0));
        assert!(compute_start_offset(last, "T", -2, 0, 100).is_err());
        assert_eq!(
            compute_start_offset(ConsumeFromWhere::ConsumeFromMinOffset, "T", -1, 3, 100),
            Ok(3)
        );
        assert_eq!(
            compute_start_offset(ConsumeFromWhere::ConsumeFromMaxOffset, "T", -1, 3, 100),
            Ok(100)
        );
        assert_eq!(
            compute_start_offset(ConsumeFromWhere::ConsumeFromTimestamp, "T", -1, 3, 100),
            Ok(3)
        );
    }

    #[test]
    fn flow_control_gates_in_java_order() {
        // Java DefaultMQPushConsumerImpl.java:213-301 门控顺序与 50ms 推迟。
        let cfg = ConsumerConfig::default();
        let go = || {
            check_pull_flow_control(&cfg, 0, 0, 0, false, true, false, false, false)
        };
        assert_eq!(go(), FlowControlDecision::GoAhead);
        assert_eq!(
            check_pull_flow_control(&cfg, 0, 0, 0, false, true, true, false, false),
            FlowControlDecision::Dropped
        );
        assert_eq!(
            check_pull_flow_control(&cfg, 0, 0, 0, false, false, false, false, false),
            FlowControlDecision::ServiceNotRunning
        );
        assert_eq!(
            check_pull_flow_control(&cfg, 0, 0, 0, true, true, false, false, false),
            FlowControlDecision::Paused
        );
        assert_eq!(
            check_pull_flow_control(&cfg, 1001, 0, 0, false, true, false, false, false),
            FlowControlDecision::DeferCount
        );
        assert_eq!(
            check_pull_flow_control(&cfg, 0, 101 * 1024 * 1024, 0, false, true, false, false, false),
            FlowControlDecision::DeferSize
        );
        assert_eq!(
            check_pull_flow_control(&cfg, 0, 0, 2001, false, true, false, false, false),
            FlowControlDecision::DeferSpan
        );
        // 并发 span 不约束顺序队列；顺序未加锁推迟。
        assert_eq!(
            check_pull_flow_control(&cfg, 0, 0, 2001, false, true, false, true, false),
            FlowControlDecision::DeferOrderLock
        );
        assert_eq!(
            flow_control_delay_millis(FlowControlDecision::DeferCount),
            Some(PULL_TIME_DELAY_MILLS_WHEN_FLOW_CONTROL)
        );
        assert_eq!(flow_control_delay_millis(FlowControlDecision::Paused), Some(1000));
        assert_eq!(
            flow_control_delay_millis(FlowControlDecision::DeferOrderLock),
            Some(3000)
        );
        assert_eq!(flow_control_delay_millis(FlowControlDecision::Dropped), None);
    }

    #[test]
    fn pull_action_branches_match_pull_callback() {
        // Java DefaultMQPushConsumerImpl.java:306-488 PullCallback 分支。
        assert_eq!(
            decide_pull_action(PullStatus::Found, 9, 0),
            PullAction::ConsumeAndRepull { next_offset: 9, delay_millis: 0 }
        );
        assert_eq!(
            decide_pull_action(PullStatus::NoNewMsg, 9, 5),
            PullAction::Repull { next_offset: 9, delay_millis: 5 }
        );
        assert_eq!(
            decide_pull_action(PullStatus::NoMatchedMsg, 9, 5),
            PullAction::Repull {
                next_offset: correct_tags_offset(9),
                delay_millis: 5
            }
        );
        assert_eq!(
            decide_pull_action(PullStatus::OffsetIllegal, 9, 0),
            PullAction::DropAndReschedule {
                delay_millis: OFFSET_ILLEGAL_RESCHEDULE_DELAY_MILLIS
            }
        );
        assert_eq!(decide_pull_exception_delay_millis(), 3000);
    }

    #[test]
    fn concurrent_batch_success_commits_offset() {
        // Java processConsumeResult SUCCESS：removeMessage → updateOffset。
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at("T", 0), msg_at("T", 1)]);
        let committed = Arc::new(Mutex::new(Vec::new()));
        let committed2 = Arc::clone(&committed);
        let listener: ConcurrentListener =
            Arc::new(|_| ConsumeConcurrentlyStatus::ConsumeSuccess);
        let send_back: SendMessageBackFn = Arc::new(|_| true);
        let update: UpdateOffsetFn = Arc::new(move |off: i64| {
            committed2.lock().unwrap().push(off);
        });
        let out = consume_concurrently_batch(
            &[msg_at("T", 0), msg_at("T", 1)],
            &pq,
            &listener,
            &send_back,
            &update,
            false,
        );
        assert_eq!(out.acked, 2);
        assert_eq!(out.next_offset, 2);
        assert_eq!(*committed.lock().unwrap(), vec![2]);
        assert_eq!(pq.msg_count(), 0);
    }

    #[test]
    fn concurrent_batch_retry_and_broadcast_paths() {
        // Java processConsumeResult：集群 sendMessageBack 逐条，失败回插；广播丢弃。
        let listener: ConcurrentListener =
            Arc::new(|_| ConsumeConcurrentlyStatus::ReconsumeLater);
        let ok_back: SendMessageBackFn = Arc::new(|_| true);
        let fail_back: SendMessageBackFn = Arc::new(|_| false);
        let noop: UpdateOffsetFn = Arc::new(|_| {});
        // 集群 + 回投成功：树清空（broker 负责重投）。
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at("T", 0)]);
        let out = consume_concurrently_batch(&[msg_at("T", 0)], &pq, &listener, &ok_back, &noop, false);
        assert_eq!(out.sent_back_ok, 1);
        assert_eq!(out.sent_back_failed, 0);
        assert_eq!(pq.msg_count(), 0);
        // 集群 + 回投失败：回插头部等待重拉。
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at("T", 0)]);
        let out = consume_concurrently_batch(&[msg_at("T", 0)], &pq, &listener, &fail_back, &noop, false);
        assert_eq!(out.sent_back_failed, 1);
        assert_eq!(pq.snapshot_offsets(), vec![0]);
        // 广播：失败直接丢弃。
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at("T", 0)]);
        let out = consume_concurrently_batch(&[msg_at("T", 0)], &pq, &listener, &ok_back, &noop, true);
        assert_eq!(pq.msg_count(), 0);
        assert_eq!(out.next_offset, 1);
        // 监听器 panic 视为 RECONSUME_LATER（Java catch Exception 分支）。
        let panicking: ConcurrentListener = Arc::new(|_| panic!("boom"));
        let pq = ProcessQueue::new();
        pq.put_message(vec![msg_at("T", 5)]);
        let out = consume_concurrently_batch(&[msg_at("T", 5)], &pq, &panicking, &fail_back, &noop, false);
        assert_eq!(out.sent_back_failed, 1);
    }

    #[test]
    fn concurrent_service_pool_drains_on_shutdown() {
        // Java ThreadPoolExecutor + submitConsumeRequest 切批：shutdown 后任务已排空。
        let svc = ConsumeMessageConcurrentlyService::new(1, 2);
        let done = Arc::new(AtomicI64::new(0));
        let done2 = Arc::clone(&done);
        let listener: ConcurrentListener = Arc::new(move |msgs: &[MessageExt]| {
            done2.fetch_add(msgs.len() as i64, Ordering::SeqCst);
            ConsumeConcurrentlyStatus::ConsumeSuccess
        });
        let pq = Arc::new(ProcessQueue::new());
        pq.put_message(vec![msg_at("T", 0), msg_at("T", 1), msg_at("T", 2)]);
        let noop: UpdateOffsetFn = Arc::new(|_| {});
        svc.submit_consume_request(
            vec![msg_at("T", 0), msg_at("T", 1), msg_at("T", 2)],
            Arc::clone(&pq),
            false,
            listener,
            Arc::new(|_| true),
            noop,
        );
        svc.shutdown();
        assert_eq!(done.load(Ordering::SeqCst), 3);
        assert_eq!(svc.delayed_retry_count(), 0);
        // shutdown 后提交转入延迟重试表（submitConsumeRequestLater 5s 语义）。
        svc.submit_consume_request(
            vec![msg_at("T", 9)],
            pq,
            false,
            Arc::new(|_| ConsumeConcurrentlyStatus::ConsumeSuccess),
            Arc::new(|_| true),
            Arc::new(|_| {}),
        );
        assert_eq!(svc.delayed_retry_count(), 1);
        assert_eq!(svc.drain_delayed_retries().len(), 1);
    }

    #[test]
    fn orderly_consume_commit_rollback_suspend_matrix() {
        // Java ConsumeMessageOrderlyService.java:262-397 状态矩阵。
        let svc = ConsumeMessageOrderlyService::new(10, 1000, -1);
        let noop: UpdateOffsetFn = Arc::new(|_| {});
        let ok_back: SendMessageBackFn = Arc::new(|_| true);
        // SUCCESS → commit + 位点。
        let pq = Arc::new(ProcessQueue::new());
        pq.put_message(vec![msg_at("T", 0), msg_at("T", 1)]);
        let committed = Arc::new(Mutex::new(-1i64));
        let committed2 = Arc::clone(&committed);
        let ok_listener: OrderlyListener = Arc::new(|_| ConsumeOrderlyStatus::Success);
        let commit_fn: UpdateOffsetFn = Arc::new(move |off: i64| {
            *committed2.lock().unwrap() = off;
        });
        let out = svc.consume(&pq, "T", 0, &ok_listener, &ok_back, &commit_fn);
        assert_eq!(out, OrderlyConsumeOutcome::Consumed { next_offset: 2 });
        assert_eq!(*committed.lock().unwrap(), 2);
        // ROLLBACK → 搬回树。
        let pq = Arc::new(ProcessQueue::new());
        pq.put_message(vec![msg_at("T", 0)]);
        let rb: OrderlyListener = Arc::new(|_| ConsumeOrderlyStatus::Rollback);
        assert_eq!(
            svc.consume(&pq, "T", 0, &rb, &ok_back, &noop),
            OrderlyConsumeOutcome::RolledBack
        );
        assert_eq!(pq.snapshot_offsets(), vec![0]);
        // SUSPEND 未超限 → rollback + 挂起延迟。
        let pq = Arc::new(ProcessQueue::new());
        pq.put_message(vec![msg_at("T", 0)]);
        let sp: OrderlyListener = Arc::new(|_| ConsumeOrderlyStatus::SuspendCurrentQueueAMoment);
        assert_eq!(
            svc.consume(&pq, "T", 0, &sp, &ok_back, &noop),
            OrderlyConsumeOutcome::Suspended { delay_millis: 1000 }
        );
        assert_eq!(pq.snapshot_offsets(), vec![0]);
        // SUSPEND 超限（maxReconsumeTimes=0，reconsumeTimes=0 触顶）→ sendMessageBack + commit。
        let svc_limited = ConsumeMessageOrderlyService::new(10, 1000, 0);
        let pq = Arc::new(ProcessQueue::new());
        pq.put_message(vec![msg_at("T", 0)]);
        assert!(check_reconsume_times(&[msg_at("T", 0)], 0));
        assert!(!check_reconsume_times(&[msg_at("T", 0)], -1));
        assert_eq!(max_reconsume_times_effective(-1), i32::MAX);
        let out = svc_limited.consume(&pq, "T", 0, &sp, &ok_back, &noop);
        assert_eq!(out, OrderlyConsumeOutcome::Suspended { delay_millis: 1000 });
        assert_eq!(pq.msg_count(), 0, "回投成功后本地 commit（broker 重投/死信）");
    }

    #[test]
    fn orderly_lock_object_stable_and_unlock_on_shutdown() {
        // Java MessageQueueLock#fetchLockObject 同队列同一锁；shutdown 解锁。
        let svc = ConsumeMessageOrderlyService::new(1, 1000, -1);
        let a = svc.locks.fetch_lock_object("T", 0);
        let b = svc.locks.fetch_lock_object("T", 0);
        assert!(Arc::ptr_eq(&a, &b));
        let pq = Arc::new(ProcessQueue::new());
        svc.lock_mq(&pq);
        assert!(pq.is_locked());
        svc.lock_all_mq(&[Arc::clone(&pq)], true);
        assert!(pq.is_locked());
        svc.unlock_all_mq(&[Arc::clone(&pq)]);
        assert!(!pq.is_locked());
        svc.shutdown();
        let noop: UpdateOffsetFn = Arc::new(|_| {});
        let l: OrderlyListener = Arc::new(|_| ConsumeOrderlyStatus::Success);
        let back: SendMessageBackFn = Arc::new(|_| true);
        assert_eq!(
            svc.consume(&pq, "T", 0, &l, &back, &noop),
            OrderlyConsumeOutcome::NoMessage
        );
    }

    #[test]
    fn lifecycle_subscribe_start_rebalance_shutdown() {
        // Java DefaultMQPushConsumerImpl.java:574-660,880-941：订阅/start/rebalance/shutdown。
        let broker = test_broker("lifecycle");
        let c = DefaultMQPushConsumer::new("G-life", broker);
        assert_eq!(c.service_state(), ServiceState::CreateJust);
        // 无路由时 start 拒绝（Java 路由检查）。
        c.subscribe("T", "*");
        assert!(c.start_checked().is_err());
        assert_eq!(c.service_state(), ServiceState::CreateJust);
        c.update_topic_subscribe_info_when_subscription_changed("T", vec![test_mq("T", 0)]);
        c.start();
        assert_eq!(c.service_state(), ServiceState::Running);
        // 集群模式复制 %RETRY% 订阅（Java copySubscription）。
        assert!(c.get_subscription("%RETRY%G-life").is_some());
        // suspend/resume 暂停位。
        c.suspend();
        assert!(c.is_paused());
        c.resume();
        assert!(!c.is_paused());
        // doRebalance 分配队列并派发拉取任务。
        let mut all_cids = HashMap::new();
        all_cids.insert("T".to_string(), vec!["c0".to_string()]);
        let dispatched = c.do_rebalance("c0", &all_cids);
        assert_eq!(dispatched.len(), 1);
        assert_eq!(dispatched[0].mq.queue_id, 0);
        assert_eq!(c.take_pending().len(), 1);
        // fetch 无路由 topic 报错。
        assert!(c.fetch_subscribe_message_queues("NOPE").is_err());
        // shutdown 落状态。
        c.shutdown();
        assert_eq!(c.service_state(), ServiceState::ShutdownAlready);
        // unsubscribe 摘除订阅。
        c.unsubscribe("T");
        assert!(c.get_subscription("T").is_none());
    }

    #[test]
    fn pull_with_process_queue_found_then_illegal() {
        // Java pullMessage + PullCallback 首轮：FOUND 消费提交，超限纠偏。
        let broker = test_broker("pull-loop");
        let mut m1 = Message::new("T", Some("TagA"), None, b"hello".to_vec());
        let mut m2 = Message::new("T", Some("TagA"), None, b"world".to_vec());
        broker.put_message(&mut m1, 0).unwrap();
        broker.put_message(&mut m2, 0).unwrap();
        let c = started_consumer("G-pull", Arc::clone(&broker));
        let seen = Arc::new(Mutex::new(0usize));
        let seen2 = Arc::clone(&seen);
        c.register_message_listener(Box::new(move |msgs: &[MessageExt]| {
            *seen2.lock().unwrap() += msgs.len();
        }));
        let pq = Arc::new(ProcessQueue::new());
        match c.pull_with_process_queue("T", 0, 32, &pq) {
            PullConsumeOutcome::Consumed { next_offset } => assert_eq!(next_offset, 2),
            other => panic!("expected Consumed, got {:?}", other),
        }
        assert_eq!(*seen.lock().unwrap(), 2);
        // 位点已 increaseOnly 提交（并发完成不回调旧位点）。
        assert_eq!(c.offset_store.read_offset("G-pull", "T", 0), 2);
        // 暂停时推迟；流控三项 50ms。
        c.suspend();
        assert_eq!(c.pull_with_process_queue("T", 0, 32, &pq), PullConsumeOutcome::Paused);
        c.resume();
        // 人工堆高缓存触发条数流控。
        let pq_full = Arc::new(ProcessQueue::new());
        pq_full.put_message(vec![msg_at("T", 0)]);
        let mut cfg = c.consumer_config_snapshot();
        cfg.pull_threshold_for_queue = 0;
        c.update_consumer_config(cfg);
        match c.pull_with_process_queue("T", 0, 32, &pq_full) {
            PullConsumeOutcome::FlowDeferred { delay_millis } => assert_eq!(delay_millis, 50),
            other => panic!("expected FlowDeferred, got {:?}", other),
        }
    }

    #[test]
    fn pull_with_process_queue_illegal_offset_corrects() {
        // Java OFFSET_ILLEGAL：纠偏到 min + 提交 + 标记 dropped。
        let broker = test_broker("pull-illegal");
        let mut m1 = Message::new("T", None, None, b"x".to_vec());
        broker.put_message(&mut m1, 0).unwrap();
        let c = started_consumer("G-ill", Arc::clone(&broker));
        c.offset_store.update_offset("G-ill", "T", 0, 9999);
        let pq = Arc::new(ProcessQueue::new());
        match c.pull_with_process_queue("T", 0, 32, &pq) {
            PullConsumeOutcome::OffsetIllegalCorrected { corrected_offset } => {
                assert_eq!(corrected_offset, 0)
            }
            other => panic!("expected OffsetIllegalCorrected, got {:?}", other),
        }
        assert!(pq.is_dropped());
        assert_eq!(c.pull_with_process_queue("T", 0, 32, &pq), PullConsumeOutcome::Dropped);
    }

    #[test]
    fn pull_message_service_dispatches_immediately() {
        // Java PullMessageService：immediately 入队按序执行 pull → handle。
        let handled = Arc::new(AtomicI64::new(0));
        let handled2 = Arc::clone(&handled);
        let pull = Arc::new(|req: &PullRequest| PullResult {
            pull_status: PullStatus::Found,
            next_begin_offset: req.next_offset + 1,
            min_offset: 0,
            max_offset: 10,
            msg_found_list: vec![],
        });
        let handle = Arc::new(move |_req: &PullRequest, res: PullResult| {
            handled2.fetch_add(res.next_begin_offset, Ordering::SeqCst);
        });
        let svc = PullMessageService::new(pull, handle);
        let pq = Arc::new(ProcessQueue::new());
        svc.execute_pull_request_immediately(PullRequest {
            consumer_group: "G".to_string(),
            mq: test_mq("T", 0),
            process_queue: pq,
            next_offset: 5,
        });
        svc.shutdown();
        assert_eq!(handled.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn rebalance_helpers_delayed_and_threshold_rescale() {
        // executePullRequestLater + take_due_requests（50ms 流控语义，不断言墙钟触发）；
        // topic 阈值按活跃数重算（messageQueueChanged）。
        let broker = test_broker("rebalance-helper");
        let c = DefaultMQPushConsumer::new("G-rb", broker);
        let pq = Arc::new(ProcessQueue::new());
        c.execute_pull_request_later(
            PullRequest {
                consumer_group: "G-rb".to_string(),
                mq: test_mq("T", 0),
                process_queue: pq,
                next_offset: 0,
            },
            50,
        );
        assert_eq!(c.take_due_requests(i64::MAX), 1);
        assert_eq!(c.take_pending().len(), 1);
        // topic 级阈值重算：1000 / 4 活跃 = 250。
        let mut cfg = c.consumer_config_snapshot();
        cfg.pull_threshold_for_topic = 1000;
        c.update_consumer_config(cfg);
        c.subscribe("T", "*");
        c.update_topic_subscribe_info_when_subscription_changed(
            "T",
            vec![test_mq("T", 0), test_mq("T", 1)],
        );
        let mut all_cids = HashMap::new();
        all_cids.insert(
            "T".to_string(),
            vec!["c0".to_string(), "c1".to_string(), "c2".to_string(), "c3".to_string()],
        );
        // topic 级阈值重算：1000 / 1 活跃（本实例分得 1 队列）= 1000；订阅版本已刷新。
        let _ = c.do_rebalance("c0", &all_cids);
        assert_eq!(c.consumer_config_snapshot().pull_threshold_for_queue, 1000);
        assert!(c.get_subscription("T").unwrap().sub_version > 0);
    }

    #[test]
    fn post_subscription_gate_both_sides_match_comment() {
        // Java `DefaultMQPushConsumer#postSubscriptionWhenPull` + `PullAPIWrapper#pullKernelImpl`：
        // 关 → 不下发 selector（None）；开 → 下发当前订阅（含 SQL92）。
        let broker = test_broker("sub-gate");
        let c = DefaultMQPushConsumer::new("G-gate", broker);
        c.subscribe_with_type("T", "a > 5", "SQL92");
        // 默认关：不断言下发。
        assert!(!c.consumer_config_snapshot().post_subscription_when_pull);
        assert!(c.subscription_for_pull("T").is_none());
        // 开：下发同一订阅。
        let mut cfg = c.consumer_config_snapshot();
        cfg.post_subscription_when_pull = true;
        c.update_consumer_config(cfg);
        let posted = c.subscription_for_pull("T").expect("开时必须下发订阅");
        assert_eq!(posted.sub_string, "a > 5");
        assert_eq!(posted.expression_type, "SQL92");
        // 未订阅 topic：开时同样无可下发。
        assert!(c.subscription_for_pull("NOPE").is_none());
    }

    #[test]
    fn retry_topic_never_posts_subscription() {
        // Java `RebalanceImpl.java:217-260 rebalanceByTopic` 跳过 `%RETRY%`：
        // 重试主题不参与按订阅拉取，开关开也恒不下发。
        let broker = test_broker("sub-retry");
        let c = DefaultMQPushConsumer::new("G-retry", broker);
        let mut cfg = c.consumer_config_snapshot();
        cfg.post_subscription_when_pull = true;
        c.update_consumer_config(cfg);
        c.subscribe_with_type("%RETRY%G-retry", "*", "TAG");
        c.subscribe_with_type("T", "a > 5", "SQL92");
        assert!(c.subscription_for_pull("%RETRY%G-retry").is_none());
        assert!(c.subscription_for_pull("T").is_some());
    }
}
