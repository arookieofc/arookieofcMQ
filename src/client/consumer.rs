//! consumer 包 —— 1:1 对齐 `org.apache.rocketmq.client.consumer`
//!
//! - `DefaultMQPushConsumer` ↔ Java 同名类（API: start / shutdown + MessageListener）
//! - `PullResult` / `PullStatus` ↔ `org.apache.rocketmq.client.consumer.PullResult`

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::client::mq_client_api::MQClientAPIImpl;
use crate::common::message::{Message, MessageDecoder, MessageExt, message_const};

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
    /// 空集直接返回（Java `RemoteBrokerOffsetStore.java:115-117`
    /// `if (null == mqs || mqs.isEmpty()) return;`；Rust 无 null 故仅判空）；
    /// 内存表中有、且在 `mqs` 内的逐个落 broker（异常仅日志，继续下一个）；
    /// 不在 `mqs` 内的从内存表摘除（Java: `remove unused mq`）。
    /// 快照后释放锁再做网络 I/O（Java 持 ConcurrentMap 直接遍历；std-only 版
    /// 持锁发 TCP 会阻塞同 store 的读写，故先快照）。
    pub fn persist_all(&self, mqs: &HashSet<(String, i32)>) {
        if mqs.is_empty() {
            return;
        }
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
    listener: Mutex<Option<Arc<dyn Fn(&[MessageExt]) + Send + Sync>>>,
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
    /// Java: `mQClientFactory.getMQClientAPIImpl()` 通道（`None` = 纯进程内形态；
    /// 绑定后管理读操作走网络传输，复用 pull 面 `broker_api` 约定）。
    client_api: Mutex<Option<Arc<MQClientAPIImpl>>>,
    /// Java: `allocateMessageQueueStrategy`（`DefaultMQPushConsumer.java:505-511`；
    /// `Averagely` 初值；`do_rebalance` 消费）。
    allocate_strategy: Mutex<Arc<dyn AllocateMessageQueueStrategy + Send + Sync>>,
    /// Java: `consumeTimestamp`（`DefaultMQPushConsumer.java:134`，now-30min；
    /// 格式门见 `start_checked`）。
    consume_timestamp: Mutex<String>,
    /// Java: `consumeMessageHookList`（`DefaultMQPushConsumerImpl.java:102`）。
    consume_message_hooks: Mutex<Vec<Arc<dyn ConsumeMessageHook>>>,
    /// Java: `filterMessageHookList`（`DefaultMQPushConsumerImpl.java:101`；
    /// `start` 时整体交给 `pullAPIWrapper` 的只有 push 运行面需要时——本树
    /// `pull_and_consume` 不经过 wrapper，列表在此保留供注册面 parity）。
    filter_message_hooks: Mutex<Vec<Arc<dyn FilterMessageHook>>>,
    /// Java: `traceDispatcher`（门面 `DefaultMQPushConsumer.java:284`；
    /// `None` = trace OFF 缺省；`enable_msg_trace` 建 CONSUME dispatcher）。
    trace_dispatcher: Mutex<Option<Arc<AsyncTraceDispatcher>>>,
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
            client_api: Mutex::new(None),
            allocate_strategy: Mutex::new(Arc::new(AllocateAveragely)),
            consume_timestamp: Mutex::new(default_consume_timestamp()),
            consume_message_hooks: Mutex::new(Vec::new()),
            filter_message_hooks: Mutex::new(Vec::new()),
            trace_dispatcher: Mutex::new(None),
        }
    }

    /// Java: registerMessageListener
    pub fn register_message_listener(&self, listener: MessageListenerConcurrently) {
        *self.listener.lock().unwrap() = Some(Arc::from(listener));
    }

    // Wave D3 hook 面 —— 对齐 `DefaultMQPushConsumerImpl.java:101-102/126-155` 与
    // `ConsumeMessageConcurrentlyService.java:371-380/416-431`：
    // - `registerConsumeMessageHook`（ADD；`:126-129`）/ `hasHook`（`:...` consume 版）/
    //   `executeHookBefore/After`（逐钩子 `catch (Throwable)` 后继续，此处
    //   `catch_unwind` 等价）；
    // - `registerFilterMessageHook`（ADD；`:152-155`；与 `PullAPIWrapper` 的整体替换不同）；
    // - `enableMsgTrace` 对齐门面全参构造 `enableMsgTrace` 半段
    //   （`DefaultMQPushConsumer.java:392-404`）。

    /// Java: `registerConsumeMessageHook`（`DefaultMQPushConsumerImpl.java:126-129`）。
    pub fn register_consume_message_hook(&self, hook: Arc<dyn ConsumeMessageHook>) {
        self.consume_message_hooks.lock().unwrap().push(hook);
    }

    /// Java: `hasHook`（consume 版）。
    pub fn has_consume_message_hook(&self) -> bool {
        !self.consume_message_hooks.lock().unwrap().is_empty()
    }

    /// Java: `executeHookBefore`（逐钩子吞错继续）。
    pub fn execute_consume_hook_before(&self, ctx: &mut ConsumeMessageContext) {
        for hook in self.consume_message_hooks.lock().unwrap().iter() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.consume_message_before(ctx);
            }));
        }
    }

    /// Java: `executeHookAfter`（逐钩子吞错继续）。
    pub fn execute_consume_hook_after(&self, ctx: &mut ConsumeMessageContext) {
        for hook in self.consume_message_hooks.lock().unwrap().iter() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.consume_message_after(ctx);
            }));
        }
    }

    /// Java: `registerFilterMessageHook`（`DefaultMQPushConsumerImpl.java:152-155`；
    /// ADD 语义）。
    pub fn register_filter_message_hook(&self, hook: Arc<dyn FilterMessageHook>) {
        self.filter_message_hooks.lock().unwrap().push(hook);
    }

    /// trace 上报排空（`AsyncTraceDispatcher#flush` 调用方驱动口径；OFF 时 no-op）。
    pub fn flush_trace(&self) -> Result<(), String> {
        if let Some(d) = self.trace_dispatcher.lock().unwrap().clone() {
            return d.flush();
        }
        Ok(())
    }

    /// trace dispatcher 投影（`flush`/断言门用；`None` = OFF）。
    pub fn trace_dispatcher(&self) -> Option<Arc<AsyncTraceDispatcher>> {
        self.trace_dispatcher.lock().unwrap().clone()
    }

    /// Java: 门面全参构造 `enableMsgTrace` 半段
    /// （`DefaultMQPushConsumer.java:392-404`）：建 CONSUME dispatcher +
    /// 注册 `ConsumeMessageTraceHookImpl`（初始化失败吞错；缺省 OFF，
    /// 既有 `pull_and_consume` 行为不变）。
    ///
    /// 偏差：`dispatcher.setHostConsumer(impl)` 无 Rust 对应——tag 当面 grep 证实
    /// `ConsumeMessageTraceHookImpl` 从不读取 host（仅 `EndTransactionTraceHookImpl:66`
    /// 读 `hostProducer.clientId`），故省略（producer 面 `set_host_client_id`
    /// 仅 end-transaction 钩子需要）。
    pub fn enable_msg_trace(&self, customized_trace_topic: Option<&str>) {
        let dispatcher = Arc::new(AsyncTraceDispatcher::new(
            &self.consumer_group,
            DispatcherType::Consume,
            customized_trace_topic,
        ));
        self.register_consume_message_hook(Arc::new(ConsumeMessageTraceHookImpl::new(
            Arc::clone(&dispatcher),
        )));
        *self.trace_dispatcher.lock().unwrap() = Some(dispatcher);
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
    /// Wave D3：在监听器调用前后跑 consume hook
    /// （`ConsumeMessageConcurrentlyService.java:371-380` before 段 /
    /// `:416-431` after 段）：
    /// - before：`{group, mq, msgs, success=false}` + 空 props（Java `:376` 同形）；
    /// - 监听器 `catch_unwind`（Java `catch (Throwable) → hasException` 同形）；
    /// - after 前 `props[CONSUME_CONTEXT_TYPE]=returnType.name()`（Java `:419-421`；
    ///   本树监听器无 `ConsumeConcurrentlyStatus` 返回：成功 `SUCCESS`，panic
    ///   `EXCEPTION`，墙钟超 `consumeTimeout` `TIME_OUT`）+ `status/success`
    ///   （成功 `CONSUME_SUCCESS/true`，panic `RECONSUME_LATER/false`，
    ///   Java 空 status 回落同形）+ after。
    ///
    /// panic 时跳过进度提交（Java `processConsumeResult` 非 SUCCESS 不推位点同形）；
    /// 无 hook 路径行为不变（trace 缺省 OFF）。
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
            let hooked = self.has_consume_message_hook();
            let mut hook_ctx = if hooked {
                Some(ConsumeMessageContext {
                    consumer_group: self.consumer_group.clone(),
                    msg_list: result.msg_found_list.clone(),
                    mq: MessageQueue {
                        topic: topic.to_string(),
                        broker_name: String::new(),
                        queue_id,
                    },
                    success: false,
                    status: None,
                    mq_trace_context: None,
                    props: Some(HashMap::new()),
                    // 无命名空间传输，置空（hook 面注记）。
                    namespace: String::new(),
                })
            } else {
                None
            };
            if let Some(ctx) = hook_ctx.as_mut() {
                self.execute_consume_hook_before(ctx);
            }
            let begin = crate::client::process_queue::now_millis();
            let mut has_exception = false;
            if let Some(listener) = self.listener.lock().unwrap().as_ref() {
                if catch_unwind(AssertUnwindSafe(|| listener(&result.msg_found_list)))
                    .is_err()
                {
                    has_exception = true;
                }
            }
            let consume_rt = crate::client::process_queue::now_millis() - begin;
            let return_type = if has_exception {
                ConsumeReturnType::Exception
            } else if consume_rt
                >= self.consumer_config.lock().unwrap().consume_timeout_minutes as i64 * 60 * 1000
            {
                ConsumeReturnType::TimeOut
            } else {
                ConsumeReturnType::Success
            };
            if let Some(ctx) = hook_ctx.as_mut() {
                if let Some(props) = ctx.props.as_mut() {
                    props.insert(
                        CONSUME_CONTEXT_TYPE.to_string(),
                        match return_type {
                            ConsumeReturnType::Success => "SUCCESS",
                            ConsumeReturnType::TimeOut => "TIME_OUT",
                            ConsumeReturnType::Exception => "EXCEPTION",
                            ConsumeReturnType::ReturnNull => "RETURNNULL",
                            ConsumeReturnType::Failed => "FAILED",
                        }
                        .to_string(),
                    );
                }
                if has_exception {
                    ctx.status = Some("RECONSUME_LATER".to_string());
                    ctx.success = false;
                } else {
                    ctx.status = Some("CONSUME_SUCCESS".to_string());
                    ctx.success = true;
                }
                self.execute_consume_hook_after(ctx);
            }
            if !has_exception {
                self.offset_store.update_offset(
                    &self.consumer_group,
                    topic,
                    queue_id,
                    result.next_begin_offset,
                );
            }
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

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Sender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::client::hook::{
    ConsumeMessageContext, ConsumeMessageHook, ConsumeReturnType, FilterMessageContext,
    FilterMessageHook, CONSUME_CONTEXT_TYPE,
};
use crate::client::process_queue::ProcessQueue;
use crate::client::rebalance::{
    AllocateAveragely, AllocateMessageQueueStrategy, ConsumeFromWhere, DelayedPullRequest,
    MessageModel, MessageQueue, PullRequest, SubscriptionData,
    PULL_TIME_DELAY_MILLS_WHEN_EXCEPTION, PULL_TIME_DELAY_MILLS_WHEN_FLOW_CONTROL,
};
use crate::client::trace::{AsyncTraceDispatcher, ConsumeMessageTraceHookImpl, DispatcherType};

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
        // Java RebalancePushImpl.java: FIRST 分支（-1 → 0；有记录走 stored）。
        ConsumeFromWhere::ConsumeFromFirstOffset => Ok(0),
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
    /// Java: `DefaultMQPushConsumer#getConsumeTimeout`（默认 15 分钟），
    /// `cleanExpiredMsg` 的 `consumeTimeout * 60 * 1000` 基线（ProcessQueue.java:88）。
    /// 服务侧持有值语义（Java 经 `DefaultMQPushConsumerImpl` 引用取值），默认 15。
    consume_timeout_minutes: u64,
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
            consume_timeout_minutes: 15,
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

    /// 设置消费超时分钟数（Java `DefaultMQPushConsumer#setConsumeTimeout`，默认 15；
    /// `clean_expire_msg` 按此换算毫秒基线）。
    pub fn set_consume_timeout_minutes(&mut self, minutes: u64) {
        self.consume_timeout_minutes = minutes;
    }

    /// Java: `cleanExpiredMsg` 调度的过期清理（`ProcessQueue.java:77-125`，单次至多 16 条）。
    ///
    /// 基线为 `CONSUME_START_TIME` 戳 + `consumeTimeout` 分钟（本服务
    /// `consume_timeout_minutes`，默认 15），过期条目经 `send_back` 回送
    /// （调用方传 `sendMessageBack(msg, 3)`，对齐 Java:103 的延迟级别 3）；
    /// 顺序消费（`is_consume_orderly`）直接返回 0（Java:78-80）。
    pub fn clean_expire_msg(
        &self,
        pq: &ProcessQueue,
        is_consume_orderly: bool,
        send_back: impl Fn(&MessageExt) -> bool,
    ) -> usize {
        pq.clean_expired_msg(is_consume_orderly, self.consume_timeout_minutes, send_back)
            .len()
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
        // Java: `DefaultMQPushConsumerImpl.java:693-699` —— `consumeTimestamp`
        // 非法（`parseDate` null）直接拒绝 start。
        let ts = self.consume_timestamp.lock().unwrap().clone();
        if parse_consume_timestamp(&ts).is_none() {
            return Err(format!(
                "consumeTimestamp is invalid, the valid format is yyyyMMddHHmmss,but received {}",
                ts
            ));
        }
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
                // Java `RebalanceImpl` 排序语义（`rebalance()` helper 同序）＋已装配策略。
                let strategy = self.allocate_strategy.lock().unwrap().clone();
                let mut a = mqs.clone();
                let mut c = cids.clone();
                a.sort();
                c.sort();
                strategy.allocate(current_cid, &a, &c)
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

    /// 拉取位点是否过期（`ProcessQueue#isPullExpired`，Java:70-72）。
    pub fn is_queue_pull_expired(pq: &ProcessQueue) -> bool {
        pq.is_pull_expired()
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

// ---------------------------------------------------------------------------
// Wave D1 —— consumeTimestamp 编解码 + sendMessageBack 重试共核
// ---------------------------------------------------------------------------

/// days-from-civil（Howard Hinnant 算法；std-only，无 chrono）。
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// civil-from-days（days-from-civil 逆运算）→ (year, month, day)。
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Java: `UtilAll#parseDate(s, YYYYMMDDHHMMSS)`（`common/.../UtilAll.java`）——
/// `yyyyMMddHHmmss` → epoch millis；非法返回 `None`（Java 返回 null，
/// `DefaultMQPushConsumerImpl.java:693-699` 以此判定 `consumeTimestamp` 非法）。
pub fn parse_consume_timestamp(s: &str) -> Option<i64> {
    if s.len() != 14 || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut num: i64 = s.parse().ok()?;
    let sec = num % 100;
    num /= 100;
    let min = num % 100;
    num /= 100;
    let hour = num % 100;
    num /= 100;
    let day = num % 100;
    num /= 100;
    let month = num % 100;
    let year = num / 100;
    if !(1..=12).contains(&month)
        || !(0..24).contains(&hour)
        || !(0..60).contains(&min)
        || !(0..60).contains(&sec)
    {
        return None;
    }
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let dim = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if leap {
                29
            } else {
                28
            }
        }
    };
    if day < 1 || day > dim {
        return None;
    }
    Some(
        days_from_civil(year, month, day) * 86_400_000
            + hour * 3_600_000
            + min * 60_000
            + sec * 1000,
    )
}

/// Java: `UtilAll#timeMillisToHumanString3`（`common/.../UtilAll.java`）——
/// epoch millis → `yyyyMMddHHmmss`。
pub fn format_consume_timestamp(millis: i64) -> String {
    let days = millis.div_euclid(86_400_000);
    let tod = millis.rem_euclid(86_400_000);
    let (y, mo, d) = civil_from_days(days);
    format!(
        "{:04}{:02}{:02}{:02}{:02}{:02}",
        y,
        mo,
        d,
        tod / 3_600_000,
        (tod / 60_000) % 60,
        (tod / 1000) % 60
    )
}

/// 默认 `consumeTimestamp`（`DefaultMQPushConsumer.java:134`）：
/// `timeMillisToHumanString3(now - 1000*60*30)`。
pub(crate) fn default_consume_timestamp() -> String {
    format_consume_timestamp(crate::client::process_queue::now_millis() - 30 * 60 * 1000)
}

/// Java `sendMessageBack` catch 回退共核（push `DefaultMQPushConsumerImpl.java:522-539` /
/// pull `DefaultMQPullConsumerImpl.java:578-594`）：`%RETRY%group` 新消息＋原
/// body/flag/properties，`RETRY_TOPIC`＝原 topic，`RECONSUME_TIME`＝reconsume+1，
/// `MAX_RECONSUME_TIMES` 回写，`ORIGIN_MESSAGE_ID` 回写（无则用 `msgId`），
/// 清 `TRAN_MSG`（`MessageConst#clearProperty`…`PROPERTY_TRANSACTION_PREPARED`）。
/// `delayLevel`（Java `setDelayTimeLevel(3 + reconsumeTimes)`）由 broker 侧重投延迟
/// 消费；进程内无延迟 infra，立即重投（偏差注记）。
pub(crate) fn build_retry_message_back(
    consumer_group: &str,
    msg: &MessageExt,
    max_reconsume_times: i32,
) -> Message {
    let mut retry = Message::new(
        &crate::common::mix_all::get_retry_topic(consumer_group),
        None,
        None,
        msg.message.body.clone(),
    );
    retry.flag = msg.message.flag;
    for (k, v) in &msg.message.properties {
        retry.properties.insert(k.clone(), v.clone());
    }
    let origin_id = msg
        .message
        .properties
        .get(message_const::PROPERTY_ORIGIN_MESSAGE_ID)
        .cloned()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| msg.msg_id.clone());
    retry.properties.insert(
        message_const::PROPERTY_ORIGIN_MESSAGE_ID.to_string(),
        origin_id,
    );
    retry.properties.insert(
        message_const::PROPERTY_RETRY_TOPIC.to_string(),
        msg.message.topic.clone(),
    );
    retry.properties.insert(
        message_const::PROPERTY_RECONSUME_TIME.to_string(),
        (msg.reconsume_times + 1).to_string(),
    );
    retry.properties.insert(
        message_const::PROPERTY_MAX_RECONSUME_TIMES.to_string(),
        max_reconsume_times.to_string(),
    );
    retry
        .properties
        .remove(message_const::PROPERTY_TRANSACTION_PREPARED);
    retry
}

// ---------------------------------------------------------------------------
// Wave D1 —— push facades（port items 5/7/8）
// ---------------------------------------------------------------------------

impl DefaultMQPushConsumer {
    /// 绑定网络通道（`broker_api` 复用 `DefaultMQPullConsumer::bind_broker_api`
    /// 约定：存 `MQClientAPIImpl`；管理读操作切网络传输）。
    pub fn bind_client_api(&self, api: Arc<MQClientAPIImpl>) {
        *self.client_api.lock().unwrap() = Some(api);
    }

    /// 已绑定通道（`producer.rs` 同名 test seam 先例；`pub(crate)`）。
    pub(crate) fn bound_client_api(&self) -> Option<Arc<MQClientAPIImpl>> {
        self.client_api.lock().unwrap().clone()
    }

    /// Java: `getAllocateMessageQueueStrategy`
    /// （`consumer/DefaultMQPushConsumer.java:505-507`）。
    pub fn get_allocate_message_queue_strategy(
        &self,
    ) -> Arc<dyn AllocateMessageQueueStrategy + Send + Sync> {
        self.allocate_strategy.lock().unwrap().clone()
    }

    /// Java: `setAllocateMessageQueueStrategy`
    /// （`consumer/DefaultMQPushConsumer.java:509-511`）；生效于下一次
    /// `do_rebalance`（排序＋`allocate`，与 `rebalance()` helper 同序）。
    pub fn set_allocate_message_queue_strategy(
        &self,
        strategy: Arc<dyn AllocateMessageQueueStrategy + Send + Sync>,
    ) {
        *self.allocate_strategy.lock().unwrap() = strategy;
    }

    /// Java: `getMaxReconsumeTimes`
    /// （`consumer/DefaultMQPushConsumer.java:878-880`）。
    pub fn get_max_reconsume_times(&self) -> i32 {
        self.consumer_config.lock().unwrap().max_reconsume_times
    }

    /// Java: `setMaxReconsumeTimes`
    /// （`consumer/DefaultMQPushConsumer.java:882-884`）。
    pub fn set_max_reconsume_times(&self, v: i32) {
        self.consumer_config.lock().unwrap().max_reconsume_times = v;
    }

    /// Java: `getConsumeTimestamp`
    /// （`consumer/DefaultMQPushConsumer.java:846-848`）。
    pub fn get_consume_timestamp(&self) -> String {
        self.consume_timestamp.lock().unwrap().clone()
    }

    /// Java: `setConsumeTimestamp`
    /// （`consumer/DefaultMQPushConsumer.java:850-852`）；格式门在
    /// `start_checked`（`DefaultMQPushConsumerImpl.java:693-699`）。
    pub fn set_consume_timestamp(&self, v: &str) {
        *self.consume_timestamp.lock().unwrap() = v.to_string();
    }

    /// Java: `getSubscription`
    /// （`consumer/DefaultMQPushConsumer.java:633-635`）：topic → subString。
    pub fn get_subscription_map(&self) -> HashMap<String, String> {
        self.subscription_table
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.sub_string.clone()))
            .collect()
    }

    /// Java: `getMessageListener`
    /// （`consumer/DefaultMQPushConsumer.java:569-571`）并发侧。
    /// 存储由 `Box` 换 `Arc`（`register_message_listener` 签名与
    /// `MessageListenerConcurrently` 别名不变，内部 `Arc::from` 装箱）。
    pub fn message_listener(&self) -> Option<Arc<dyn Fn(&[MessageExt]) + Send + Sync>> {
        self.listener.lock().unwrap().clone()
    }

    /// 顺序监听器访问器（`register_message_listener_orderly` 对应面；
    /// Java 单 `messageListener` 字段此处按并发/顺序双槽位拆分）。
    pub fn message_listener_orderly(&self) -> Option<MessageListenerOrderly> {
        self.orderly_listener.lock().unwrap().clone()
    }

    /// Java: `sendMessageBack(msg, delayLevel)`
    /// （`consumer/DefaultMQPushConsumer.java:664-668` →
    /// `impl/.../DefaultMQPushConsumerImpl.java:512-542`）。
    ///
    /// 绑定 api 时走 `consumerSendMessageBack`
    /// （group/topic/commitLogOffset/delay/originMsgId/maxReconsumeTimes）；
    /// 异常或未绑定时回退 `%RETRY%` 重投（Java catch 块 522-539 语义，
    /// 见 [`build_retry_message_back`]）。命名空间剥离（finally 块）无命名空间
    /// 支持，空操作。
    pub fn send_message_back(&self, msg: &MessageExt, delay_level: i32) -> Result<(), String> {
        self.send_message_back_with_broker(msg, delay_level, None)
    }

    /// Java: `sendMessageBack(msg, delayLevel, brokerName)`
    /// （`consumer/DefaultMQPushConsumer.java:687-692`）：`brokerName` 仅用于
    /// `findBrokerAddressInPublish` 选址；std-only 直连单 broker，该参数保留签名位，
    /// 实际不参与选址。
    pub fn send_message_back_with_broker(
        &self,
        msg: &MessageExt,
        delay_level: i32,
        _broker_name: Option<&str>,
    ) -> Result<(), String> {
        let group = self.consumer_group.clone();
        let max_reconsume = self.consumer_config.lock().unwrap().max_reconsume_times;
        if let Some(api) = self.bound_client_api() {
            match api.consumer_send_message_back(
                &group,
                &msg.message.topic,
                msg.commit_log_offset,
                delay_level,
                &msg.msg_id,
                max_reconsume,
            ) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    eprintln!(
                        "sendMessageBack to broker failed, fallback to retry topic: {}",
                        e
                    );
                }
            }
        }
        let mut retry = build_retry_message_back(&group, msg, max_reconsume);
        let qid = msg.queue_id;
        self.broker
            .put_message(&mut retry, qid)
            .map(|_| ())
            .map_err(|e| format!("sendMessageBack retry put failed: {}", e))
    }

    /// Java 对等体仅见于 pull 侧
    /// （`impl/.../DefaultMQPullConsumerImpl.java:120-132`，按 topic 过滤
    /// `processQueueTable`）；push 面取 `owned_queues`
    /// （`RebalanceImpl#processQueueTable` 本实例分片）同形过滤。
    /// 偏差：pull 侧要求 RUNNING（`isRunning`）；进程内 rebalance 显式触发，
    /// 此处不做状态门。
    pub fn fetch_message_queues_in_balance(&self, topic: &str) -> Vec<MessageQueue> {
        self.owned_queues
            .lock()
            .unwrap()
            .keys()
            .filter(|mq| mq.topic == topic)
            .cloned()
            .collect()
    }

    /// Java: `searchOffset`（`consumer/DefaultMQPushConsumer.java:438-440` →
    /// `impl/.../DefaultMQPushConsumerImpl.java:976-978` →
    /// `impl/MQAdminImpl.java:184-201`）。未绑定回退 max
    /// （与 producer `search_offset` 同约定：进程内 store 无时间戳索引）。
    pub fn search_offset(&self, mq: &MessageQueue, timestamp: i64) -> Result<i64, String> {
        if let Some(api) = self.bound_client_api() {
            return api.search_offset_by_timestamp(&mq.topic, mq.queue_id, timestamp);
        }
        Ok(self
            .broker
            .message_store
            .get_max_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `maxOffset`（`consumer/DefaultMQPushConsumer.java:447-449` →
    /// `impl/.../DefaultMQPushConsumerImpl.java:197-199` →
    /// `impl/MQAdminImpl.java:203-219`）。未绑定读进程内 store。
    pub fn max_offset(&self, mq: &MessageQueue) -> Result<i64, String> {
        if let Some(api) = self.bound_client_api() {
            return api.get_max_offset(&mq.topic, mq.queue_id);
        }
        Ok(self
            .broker
            .message_store
            .get_max_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `minOffset`（`consumer/DefaultMQPushConsumer.java:456-458` →
    /// `impl/.../DefaultMQPushConsumerImpl.java:201-203` →
    /// `impl/MQAdminImpl.java:221-237`）。未绑定读进程内 store。
    pub fn min_offset(&self, mq: &MessageQueue) -> Result<i64, String> {
        if let Some(api) = self.bound_client_api() {
            return api.get_min_offset(&mq.topic, mq.queue_id);
        }
        Ok(self
            .broker
            .message_store
            .get_min_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `earliestMsgStoreTime`（`consumer/DefaultMQPushConsumer.java:465-467` →
    /// `impl/.../DefaultMQPushConsumerImpl.java:193-195` →
    /// `impl/MQAdminImpl.java:239-241`）。
    /// 未绑定 `Err`（进程内 store 无 store-time 索引，与 producer 同约定）。
    pub fn earliest_msg_store_time(&self, mq: &MessageQueue) -> Result<i64, String> {
        match self.bound_client_api() {
            Some(api) => api.get_earliest_msg_storetime(&mq.topic, mq.queue_id),
            None => Err(
                "no client api bound: earliest message store time needs a broker query".to_string(),
            ),
        }
    }

    /// Java: `viewMessage`（`consumer/DefaultMQPushConsumer.java:474-477` →
    /// `impl/.../DefaultMQPushConsumerImpl.java:944-947` →
    /// `impl/MQAdminImpl.java:258-269`）：`decodeMessageId` 取物理偏移再查。
    /// 未绑定 `Err`。
    pub fn view_message(&self, msg_id: &str) -> Result<MessageExt, String> {
        let api = self.bound_client_api().ok_or_else(|| {
            "no client api bound: view message needs a broker query".to_string()
        })?;
        let decoded = MessageDecoder::decode_message_id(msg_id)?;
        api.view_message(decoded.offset)
    }

    /// Java: `viewMessage(topic, msgId)`
    /// （`consumer/DefaultMQPushConsumer.java:494-502`）：`decodeMessageId` 成功走
    /// `viewMessage(msgId)`，否则 `queryMessageByUniqKey`。
    /// 偏差：`QueryResult → MessageExt` 解码尚未移植，uniq-key 回退为 `Err`。
    pub fn view_message_by_topic(&self, topic: &str, msg_id: &str) -> Result<MessageExt, String> {
        match MessageDecoder::decode_message_id(msg_id) {
            Ok(_) => self.view_message(msg_id),
            Err(_) => Err(format!(
                "view message by topic {} needs uniq-key query decode, not ported: {}",
                topic, msg_id
            )),
        }
    }

    /// Java: `queryMessage`（`consumer/DefaultMQPushConsumer.java:484-487` →
    /// `impl/.../DefaultMQPushConsumerImpl.java:492-495` →
    /// `impl/MQAdminImpl.java:271-283`，`isUniqueKey=false`）。
    /// 未绑定 `Err`；绑定返回 `QueryMessageResponseBody` 原始 JSON 体。
    pub fn query_message(
        &self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin_timestamp: i64,
        end_timestamp: i64,
    ) -> Result<Vec<u8>, String> {
        match self.bound_client_api() {
            Some(api) => api.query_message_by_key(
                topic,
                key,
                max_num,
                begin_timestamp,
                end_timestamp,
                false,
            ),
            None => Err("no client api bound: query message needs a broker query".to_string()),
        }
    }

    /// Java: `resetOffsetByTimeStamp`
    /// （`impl/.../DefaultMQPushConsumerImpl.java:961-975`）→
    /// `MQClientInstance#resetOffset`
    /// （`impl/factory/MQClientInstance.java:1090-1136`）。
    ///
    /// 逐订阅 topic：`topicSubscribeInfoTable` 取队列 → `searchOffset` 定新位点 →
    /// `suspend` → 内存进度覆盖＋摘除归属队列（`removeUnnecessaryMessageQueue` 的
    /// persist/removeOffset/drop 语义）→ `resume`。
    /// 偏差：无 10s sleep（Java 等待拉取线程收敛；std-only 无后台拉取线程），
    /// 无 `ProcessQueue.clear`（`set_dropped` 已使在途任务失效）。
    pub fn reset_offset_by_timestamp(&self, timestamp: i64) -> Result<(), String> {
        let topics: Vec<String> = self
            .subscription_table
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        let mut tables: Vec<(String, Vec<(MessageQueue, i64)>)> = Vec::new();
        for topic in &topics {
            let mqs = self
                .topic_subscribe_info
                .lock()
                .unwrap()
                .get(topic)
                .cloned()
                .unwrap_or_default();
            let mut rows = Vec::new();
            for mq in &mqs {
                rows.push((mq.clone(), self.search_offset(mq, timestamp)?));
            }
            if !rows.is_empty() {
                tables.push((topic.clone(), rows));
            }
        }
        self.suspend();
        for (topic, rows) in &tables {
            for (mq, offset) in rows {
                self.offset_store
                    .update_offset(&self.consumer_group, topic, mq.queue_id, *offset);
                if let Some(pq) = self.owned_queues.lock().unwrap().remove(mq) {
                    pq.set_dropped(true);
                }
            }
        }
        self.resume();
        Ok(())
    }

    /// Java: `MQClientInstance#getConsumerStatus`
    /// （`impl/factory/MQClientInstance.java:1138-1153`）的 push 分支
    /// （`getOffsetStore().cloneOffsetTable(topic)`）：路由快照队列 × 内存进度
    /// （无记录 −1，与 `read_offset` 同口径）。
    pub fn get_consumer_status(&self, topic: &str) -> BTreeMap<MessageQueue, i64> {
        let mqs = self
            .topic_subscribe_info
            .lock()
            .unwrap()
            .get(topic)
            .cloned()
            .unwrap_or_default();
        mqs.into_iter()
            .map(|mq| {
                let off =
                    self.offset_store
                        .read_offset(&self.consumer_group, &mq.topic, mq.queue_id);
                (mq, off)
            })
            .collect()
    }

    /// `MQClientAPIImpl#getConsumeStats`（`mq_client_api.rs` GET_CONSUME_STATS 双重载合一）
    /// 透传；返回 `ConsumeStats` 原始 JSON 体（与 api 层偏差一致）。
    /// 未绑定 `Err`（无 broker 通道）。
    pub fn fetch_consume_stats(&self, topic: Option<&str>) -> Result<Vec<u8>, String> {
        match self.bound_client_api() {
            Some(api) => api.get_consume_stats(&self.consumer_group, topic),
            None => Err("no client api bound: fetch consume stats needs a broker query".to_string()),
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

    /// Java `RemoteBrokerOffsetStore.java:115-117` 空集守卫：
    /// `persistAll(empty)` 直接返回，内存表保持不变（不摘除）。
    #[test]
    fn remote_store_persist_all_empty_keeps_table() {
        let addr = fake_broker();
        let api = Arc::new(MQClientAPIImpl::new(&addr).expect("connect must succeed"));
        let store = RemoteBrokerOffsetStore::new(api, "group-pa-empty");
        store.update_offset("TopicTest", 0, 7, false);
        store.persist_all(&HashSet::new());
        assert_eq!(
            store.read_offset("TopicTest", 0, ReadOffsetType::ReadFromMemory),
            7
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
    fn concurrent_service_clean_expire_msg_orderly_gate_and_timeout() {
        // Java cleanExpiredMsg（ProcessQueue.java:77-125）：顺序门禁 + 默认 15 分钟超时基线。
        let svc = ConsumeMessageConcurrentlyService::new(1, 1);
        let pq = ProcessQueue::new();
        let mut stale = msg_at("T", 0);
        stale.set_consume_start_timestamp(
            &(crate::client::process_queue::now_millis() - 16 * 60 * 1000).to_string(),
        );
        pq.put_message(vec![stale]);
        // orderly → 直接返回 0 且不回送（Java:78-80）。
        assert_eq!(svc.clean_expire_msg(&pq, true, |_| panic!("orderly 不得回送")), 0);
        assert_eq!(pq.snapshot_offsets(), vec![0]);
        // 非 orderly + 默认 15 分钟超时 → 16 分钟前的戳过期并回送（Java:88/103）。
        assert_eq!(svc.clean_expire_msg(&pq, false, |_| true), 1);
        assert!(pq.snapshot_offsets().is_empty());
        svc.shutdown();
    }

    #[test]
    fn concurrent_service_pool_drains_on_shutdown() {        // Java ThreadPoolExecutor + submitConsumeRequest 切批：shutdown 后任务已排空。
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

// ---------------------------------------------------------------------------
// Wave B7: DefaultMQPullConsumer —— 对齐
// `org.apache.rocketmq.client.consumer.DefaultMQPullConsumer` /
// `org.apache.rocketmq.client.impl.consumer.DefaultMQPullConsumerImpl` /
// `org.apache.rocketmq.client.impl.consumer.PullAPIWrapper`
// （canonical 4.9.2 tag；行号见各方法注释）。
//
// `DefaultLitePullConsumer` 系同属 4.9.2（`consumer/DefaultLitePullConsumer.java` /
// `impl/consumer/DefaultLitePullConsumerImpl.java`），见文末 Wave D2 LitePull 面。
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.consumer.MessageSelector`
/// （`client/.../consumer/MessageSelector.java`：`bySql`/`byTag`
/// + `getExpressionType`/`getExpression`）。
#[derive(Debug, Clone)]
pub struct MessageSelector {
    expression_type: String,
    expression: String,
}

impl MessageSelector {
    /// Java: `MessageSelector.bySql`（`ExpressionType.SQL92`）。
    pub fn by_sql(sql: &str) -> Self {
        Self {
            expression_type: "SQL92".to_string(),
            expression: sql.to_string(),
        }
    }

    /// Java: `MessageSelector.byTag`（`ExpressionType.TAG`）。
    pub fn by_tag(tag: &str) -> Self {
        Self {
            expression_type: "TAG".to_string(),
            expression: tag.to_string(),
        }
    }

    /// Java: `getExpressionType`。
    pub fn expression_type(&self) -> &str {
        &self.expression_type
    }

    /// Java: `getExpression`。
    pub fn expression(&self) -> &str {
        &self.expression
    }
}

/// Java: `org.apache.rocketmq.client.impl.consumer.PullResultExt`
/// （`client/.../impl/consumer/PullResultExt.java` 全文：`PullResult` +
/// `suggestWhichBrokerId` + `messageBinary`）。
///
/// 偏差：本树拉取已是解码形态（`MQClientAPIImpl::pull_message` 复用解码，
/// 不得另造第二套），故无 `messageBinary` 字段；`from_pull_result` 即
/// Java `new PullResultExt(status, next, min, max, list, suggest, body)` 的
/// 去二进制形态（`processPullResult` 末尾 `setMessageBinary(null)` 之后等价）。
#[derive(Debug, Clone)]
pub struct PullResultExt {
    /// Java: 父类 `PullResult` 部分。
    pub pull_result: PullResult,
    /// Java: `suggestWhichBrokerId`（`pullFromWhichNodeTable` 更新源）。
    pub suggest_which_broker_id: i64,
}

impl PullResultExt {
    /// Java: `new PullResultExt(...)`（`brokerId = MixAll.MASTER_ID`
    /// 为单机默认值，见 `MixAll.java`）。
    pub fn from_pull_result(pull_result: PullResult, suggest_which_broker_id: i64) -> Self {
        Self {
            pull_result,
            suggest_which_broker_id,
        }
    }

    /// Java: `PullResult#getPullStatus`。
    pub fn pull_status(&self) -> PullStatus {
        self.pull_result.pull_status
    }

    /// Java: `PullResult#getNextBeginOffset`。
    pub fn next_begin_offset(&self) -> i64 {
        self.pull_result.next_begin_offset
    }

    /// Java: `PullResult#getMinOffset`。
    pub fn min_offset(&self) -> i64 {
        self.pull_result.min_offset
    }

    /// Java: `PullResult#getMaxOffset`。
    pub fn max_offset(&self) -> i64 {
        self.pull_result.max_offset
    }

    /// Java: `PullResult#getMsgFoundList`。
    pub fn msg_found_list(&self) -> &[MessageExt] {
        &self.pull_result.msg_found_list
    }
}

/// Java: `org.apache.rocketmq.client.consumer.PullCallback`
/// （`client/.../consumer/PullCallback.java`：`onSuccess`/`onException`）。
///
/// 先例：`SendCallback`（`mq_client_api.rs:1398-1402`）；错误通道收敛为
/// `String`（与 `SendCallback::on_exception(String)` 同形）。
pub trait PullCallback: Send + Sync {
    /// Java: `onSuccess(PullResult)`。
    fn on_success(&self, pull_result: PullResult);
    /// Java: `onException(Throwable)`。
    fn on_exception(&self, err: String);
}

/// Java: `org.apache.rocketmq.client.consumer.MessageQueueListener`
/// （`client/.../consumer/MessageQueueListener.java`：
/// `messageQueueChanged(topic, mqAll, mqDivided)`；`Set` 收敛为 `BTreeSet`）。
pub type MessageQueueListener =
    Arc<dyn Fn(&str, &BTreeSet<MessageQueue>, &BTreeSet<MessageQueue>) + Send + Sync>;

// 注记：`TopicMessageQueueChangeListener`（`client/.../consumer/
// TopicMessageQueueChangeListener.java:28`：`onChanged(topic, messageQueues)`）
// 的同名类型别名 + 接线见文末 Wave D2（`TopicMessageQueueChangeListener`）。

/// Java: `FilterAPI.buildSubscriptionData(topic, subExpression)`
/// （`org.apache.rocketmq.common.filter.FilterAPI`；空/`"*"` 归一为全订阅）。
pub fn build_subscription_data(topic: &str, sub_expression: &str) -> SubscriptionData {
    let sub = {
        let t = sub_expression.trim();
        if t.is_empty() {
            "*"
        } else {
            t
        }
    };
    SubscriptionData {
        topic: topic.to_string(),
        sub_string: sub.to_string(),
        expression_type: "TAG".to_string(),
        sub_version: crate::client::process_queue::now_millis(),
    }
}

/// Java: `DefaultMQPullConsumerImpl#getSubscriptionData(mq, MessageSelector)`
/// （`DefaultMQPullConsumerImpl.java:214-227`）经
/// `FilterAPI.build(topic, expression, expressionType)`。
///
/// 空表达式退化为全订阅 `"*"`/`TAG`（Java 空 SQL92 抛解析异常；进程内形态按
/// 全订阅处理，见偏差注记）。
pub fn build_subscription_data_with_selector(
    topic: &str,
    selector: &MessageSelector,
) -> SubscriptionData {
    if selector.expression.trim().is_empty() {
        return build_subscription_data(topic, "*");
    }
    SubscriptionData {
        topic: topic.to_string(),
        sub_string: selector.expression.clone(),
        expression_type: selector.expression_type.clone(),
        sub_version: crate::client::process_queue::now_millis(),
    }
}

/// Java: `SubscriptionData` → store `MessageFilter`（TAG 按 `||` 切分；
/// SQL92 透传 broker，本树已有 `pull_sql92` 语义——服务端求值见
/// `processor.rs`，store 层占位全过见 `MessageFilter::calc_bitmap_list_match`）。
fn message_filter_for(
    sub: &crate::client::rebalance::SubscriptionData,
) -> Option<crate::store::default_message_store::MessageFilter> {
    use crate::store::default_message_store::MessageFilter;
    if sub.expression_type == "SQL92" {
        if sub.sub_string.trim().is_empty() {
            return None;
        }
        return Some(MessageFilter::sql92(&sub.sub_string));
    }
    if sub.sub_string.trim().is_empty() || sub.sub_string.trim() == "*" {
        return None;
    }
    let tags: Vec<&str> = sub
        .sub_string
        .split("||")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if tags.is_empty() {
        return None;
    }
    Some(MessageFilter::tag(&sub.sub_string, &tags))
}

// ---------------------------------------------------------------------------
// PullAPIWrapper —— 对齐 `org.apache.rocketmq.client.impl.consumer.PullAPIWrapper`
// （`client/.../impl/consumer/PullAPIWrapper.java`）
// ---------------------------------------------------------------------------

/// Java: `PullAPIWrapper`（`PullAPIWrapper.java:52-68` 字段 + 构造）。
pub struct PullAPIWrapper {
    /// Java: `consumerGroup`。
    consumer_group: String,
    /// Java: `unitMode`。
    unit_mode: AtomicBool,
    /// Java: `pullFromWhichNodeTable`（`MessageQueue → brokerId`）。
    pull_from_which_node_table: Mutex<HashMap<(String, i32), i64>>,
    /// Java: `connectBrokerByUser`。
    connect_broker_by_user: AtomicBool,
    /// Java: `defaultBrokerId`（初值 `MixAll.MASTER_ID`）。
    default_broker_id: AtomicI64,
    /// Java: `filterMessageHookList`（`PullAPIWrapper.java:63`）。
    filter_message_hooks: Mutex<Vec<Arc<dyn FilterMessageHook>>>,
}

impl PullAPIWrapper {
    /// Java: `PullAPIWrapper(mQClientFactory, consumerGroup, unitMode)`
    /// （`PullAPIWrapper.java:64-68`；`mQClientFactory` 为网络句柄，
    /// std-only 内核经 `PullKernelFn` 注入，此处仅保留消费侧状态）。
    pub fn new(consumer_group: &str, unit_mode: bool) -> Self {
        Self {
            consumer_group: consumer_group.to_string(),
            unit_mode: AtomicBool::new(unit_mode),
            pull_from_which_node_table: Mutex::new(HashMap::new()),
            connect_broker_by_user: AtomicBool::new(false),
            default_broker_id: AtomicI64::new(crate::common::mix_all::MASTER_ID),
            filter_message_hooks: Mutex::new(Vec::new()),
        }
    }

    /// Java: `getConsumerGroup`（隐式经各请求头使用；此处显式暴露）。
    pub fn consumer_group(&self) -> &str {
        &self.consumer_group
    }

    /// Java: `isUnitMode` / setter（`DefaultMQPullConsumer#isUnitMode` 侧同步）。
    pub fn is_unit_mode(&self) -> bool {
        self.unit_mode.load(Ordering::SeqCst)
    }

    pub fn set_unit_mode(&self, unit_mode: bool) {
        self.unit_mode.store(unit_mode, Ordering::SeqCst);
    }

    /// Java: `updatePullFromWhichNode`（`PullAPIWrapper.java:118-126`）。
    pub fn update_pull_from_which_node(&self, mq: &MessageQueue, broker_id: i64) {
        self.pull_from_which_node_table
            .lock()
            .unwrap()
            .insert((mq.topic.clone(), mq.queue_id), broker_id);
    }

    /// Java: `recalculatePullFromWhichNode`（`PullAPIWrapper.java:213-224`）。
    pub fn recalculate_pull_from_which_node(&self, mq: &MessageQueue) -> i64 {
        if self.is_connect_broker_by_user() {
            return self.default_broker_id.load(Ordering::SeqCst);
        }
        self.pull_from_which_node_table
            .lock()
            .unwrap()
            .get(&(mq.topic.clone(), mq.queue_id))
            .copied()
            .unwrap_or(crate::common::mix_all::MASTER_ID)
    }

    /// Java: `isConnectBrokerByUser` / `setConnectBrokerByUser`。
    pub fn is_connect_broker_by_user(&self) -> bool {
        self.connect_broker_by_user.load(Ordering::SeqCst)
    }

    pub fn set_connect_broker_by_user(&self, connect: bool) {
        self.connect_broker_by_user.store(connect, Ordering::SeqCst);
    }

    /// Java: `getDefaultBrokerId` / `setDefaultBrokerId`。
    pub fn get_default_broker_id(&self) -> i64 {
        self.default_broker_id.load(Ordering::SeqCst)
    }

    pub fn set_default_broker_id(&self, broker_id: i64) {
        self.default_broker_id.store(broker_id, Ordering::SeqCst);
    }

    /// Java: `registerFilterMessageHook(ArrayList<FilterMessageHook>)`
    /// （`PullAPIWrapper.java:261-263`）——整体替换调用方实表。
    ///
    /// 偏差：Java 以同一 `ArrayList` 对象共享（impl 侧 add 对 wrapper 实时可见）；
    /// 此处调用方（pull/lite impl）在每次注册后重传全量克隆，效果等价
    /// （`Arc` 克隆廉价；发送中途注册对已快照发送不可见，见 producer 面注记）。
    pub fn register_filter_message_hook(&self, hooks: Vec<Arc<dyn FilterMessageHook>>) {
        *self.filter_message_hooks.lock().unwrap() = hooks;
    }

    /// Java: `hasHook()`（`PullAPIWrapper.java:128-130`）。
    pub fn has_hook(&self) -> bool {
        !self.filter_message_hooks.lock().unwrap().is_empty()
    }

    /// Java: `executeHook(FilterMessageContext)`（`:132-141`；逐钩子
    /// `catch (Throwable)` + error 日志后继续，此处 `catch_unwind` 等价）。
    pub fn execute_hook(&self, ctx: &mut FilterMessageContext<'_>) {
        for hook in self.filter_message_hooks.lock().unwrap().iter() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.filter_message(ctx);
            }));
        }
    }

    /// Java: `processPullResult(mq, pullResult, subscriptionData)`（`PullAPIWrapper.java:70-116`）。
    ///
    /// - `updatePullFromWhichNode(suggestWhichBrokerId)`（Ext 形态入口
    ///   `process_pull_result_ext`；裸 `PullResult` 无 suggest 字段，不更新表）；
    /// - FOUND → TAG 二次过滤（`!tagsSet.isEmpty && !isClassFilterMode`；
    ///   本树无 classFilter 模式，恒走 tag 分支）→ `hasHook` 时
    ///   `FilterMessageContext{unitMode, msgList}` + `executeHook`
    ///  （`PullAPIWrapper.java:91-96`）→ `brokerName`/MIN/MAX
    ///   回填（`MessageConst.PROPERTY_MIN/MAX_OFFSET`）；
    /// - NOT_FOUND（NO_NEW_MSG）/ NO_MATCHED_MSG → `correctTagsOffset`
    ///   纠偏（恒等钩子，见 `correct_tags_offset`）；
    /// - OFFSET_ILLEGAL → 状态保留、`nextBeginOffset` 纠偏到 `minOffset`
    ///  （push 面 `removeDirtyOffset → min` 语义；Java pull 原文直返 broker
    ///   位点，调用方自理——此处纠偏属本树 pull 面约定，见偏差注记）。
    pub fn process_pull_result(
        &self,
        mq: &MessageQueue,
        result: PullResult,
        sub: &crate::client::rebalance::SubscriptionData,
    ) -> PullResult {
        let mut out = result;
        match out.pull_status {
            PullStatus::Found => {
                if sub.expression_type == "TAG"
                    && !sub.sub_string.trim().is_empty()
                    && sub.sub_string.trim() != "*"
                {
                    let allowed: HashSet<String> = sub
                        .sub_string
                        .split("||")
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    out.msg_found_list.retain(|m| {
                        m.message
                            .get_tags()
                            .map(|t| allowed.contains(t))
                            .unwrap_or(false)
                    });
                }
                // Java: `PullAPIWrapper.java:91-96` —— TAG 二次过滤后、回填前组装
                // `FilterMessageContext{unitMode, msgList}` + `executeHook`。
                // 上下文外借调用方实表（元素级改动对回填可见，见 hook 面注记）。
                if self.has_hook() {
                    let mut filter_ctx = FilterMessageContext {
                        consumer_group: self.consumer_group.clone(),
                        msg_list: &mut out.msg_found_list,
                        mq: mq.clone(),
                        arg: None,
                        unit_mode: self.unit_mode.load(Ordering::SeqCst),
                    };
                    self.execute_hook(&mut filter_ctx);
                }
                for m in &mut out.msg_found_list {
                    m.broker_name = Some(mq.broker_name.clone());
                    // Java: `PullAPIWrapper.java:96-100` —— `TRANSACTION_PREPARED=true` 的
                    // 半消息回填 `transactionId = UNIQ_KEY`（回查链按此找事务）。
                    if m.message
                        .get_property(
                            crate::common::message::message_const::PROPERTY_TRANSACTION_PREPARED,
                        )
                        .map(|v| v.parse::<bool>().unwrap_or(false))
                        .unwrap_or(false)
                    {
                        m.transaction_id = m
                            .message
                            .get_property(
                                crate::common::message::message_const::PROPERTY_UNIQ_KEY,
                            )
                            .cloned();
                    }
                    m.message.put_property(
                        crate::common::message::message_const::PROPERTY_MIN_OFFSET,
                        &out.min_offset.to_string(),
                    );
                    m.message.put_property(
                        crate::common::message::message_const::PROPERTY_MAX_OFFSET,
                        &out.max_offset.to_string(),
                    );
                }
                out
            }
            PullStatus::NoNewMsg | PullStatus::NoMatchedMsg => {
                out.next_begin_offset = correct_tags_offset(out.next_begin_offset);
                out
            }
            PullStatus::OffsetIllegal => {
                out.next_begin_offset = out.min_offset;
                out
            }
        }
    }

    /// Java: `processPullResult` 的 Ext 形态（`PullResultExt` 强转入口，
    /// `PullAPIWrapper.java:72`）：先按 `suggestWhichBrokerId` 更新选路表，
    /// 再走同一处理体（`setMessageBinary(null)` 等价于本树无二进制字段）。
    pub fn process_pull_result_ext(
        &self,
        mq: &MessageQueue,
        ext: PullResultExt,
        sub: &crate::client::rebalance::SubscriptionData,
    ) -> PullResult {
        self.update_pull_from_which_node(mq, ext.suggest_which_broker_id);
        self.process_pull_result(mq, ext.pull_result, sub)
    }
}

/// 拉取内核可替换点（`Producer` 发送内核 seam 先例，见 `producer.rs:509-546`）。
///
/// - 默认：`in_process_pull_kernel`（进程内直连 `InProcessBroker`）；
/// - 网络：`network_pull_kernel`（`MQClientAPIImpl::pull_message` 裸调用，
///   `mq_client_api.rs:332`——复用其回码映射，不另造第二套 pull 解码）。
///
/// 偏差：裸调用不携带 Java `PullMessageRequestHeader`
/// （`pullKernelImpl.java:182-194` 的 subString/expressionType/subVersion/
/// sysFlag/commitOffset/suspendTimeout；`PullSysFlag.buildSysFlag(false, block,
/// true, false)` 的 BLOCK 位仅体现为本树长轮询循环）；TAG 二次过滤由
/// `PullAPIWrapper::process_pull_result` 在客户端完成，SQL92 服务端过滤
/// 需 header 携带形态（本树网络裸调用不支持，下发见 `processor.rs` pull_sql92）。
pub type PullKernelFn = Arc<
    dyn for<'a> Fn(
            &str,
            &str,
            i32,
            i64,
            i32,
            Option<&'a crate::store::default_message_store::MessageFilter>,
        ) -> Result<PullResult, String>
        + Send
        + Sync,
>;

/// 默认内核：进程内 `InProcessBroker::get_message_filtered`。
pub fn in_process_pull_kernel(
    broker: &Arc<crate::broker::in_process::InProcessBroker>,
) -> PullKernelFn {
    let b = Arc::clone(broker);
    Arc::new(
        move |group: &str,
              topic: &str,
              queue_id: i32,
              offset: i64,
              max_nums: i32,
              filter: Option<&crate::store::default_message_store::MessageFilter>| {
            Ok(b.get_message_filtered(group, topic, queue_id, offset, max_nums, filter))
        },
    )
}

/// 网络内核：`MQClientAPIImpl::pull_message`（`mq_client_api.rs:332` 复用）。
pub fn network_pull_kernel(api: &Arc<MQClientAPIImpl>) -> PullKernelFn {
    let a = Arc::clone(api);
    Arc::new(
        move |group: &str,
              topic: &str,
              queue_id: i32,
              offset: i64,
              max_nums: i32,
              _filter: Option<&crate::store::default_message_store::MessageFilter>| {
            a.pull_message(group, topic, queue_id, offset, max_nums)
        },
    )
}

// ---------------------------------------------------------------------------
// DefaultMQPullConsumer —— 对齐 `org.apache.rocketmq.client.consumer.DefaultMQPullConsumer`
// （`client/.../consumer/DefaultMQPullConsumer.java`）+
// `DefaultMQPullConsumerImpl`（`client/.../impl/consumer/DefaultMQPullConsumerImpl.java`）
// ---------------------------------------------------------------------------

/// Java: `DefaultMQPullConsumer`（`DefaultMQPullConsumer.java:43-87` 字段区）。
///
/// - `brokerSuspendMaxTimeMillis = 20s`（51-53 行）、
///   `consumerTimeoutMillisWhenSuspend = 30s`（57-59 行）、
///   `consumerPullTimeoutMillis = 10s`（62-63 行）；
/// - `messageModel = CLUSTERING`（66 行）、`registerTopics`（79 行）、
///   `allocateMessageQueueStrategy = Averagely`（83 行）、`unitMode = false`
///   （86 行）；`maxReconsumeTimes` 归属 `sendMessageBack`（本面无该方法，
///   不建字段，见偏差）。
/// - 路由形态照 `client/rebalance` 现状：`topicSubscribeInfoTable` 收敛为
///   `topic_subscribe_info`（`MQAdminImpl` 直连无，`fetchSubscribe` 仅读内存表，
///   无路由时 `Err`——与 push 面 `fetch_subscribe_message_queues` 同约定）。
pub struct DefaultMQPullConsumer {
    /// Java: `consumerGroup`（`DefaultMQPullConsumer.java:50`）。
    pub consumer_group: String,
    broker: Arc<crate::broker::in_process::InProcessBroker>,
    /// Java: `mQClientFactory.getMQClientAPIImpl()` 的 broker 进度/网络拉取口
    /// （`None` = 纯进程内形态；`bind_broker_api` 后启用网络内核 + broker
    /// 进度双道）。
    broker_api: Mutex<Option<Arc<MQClientAPIImpl>>>,
    /// 拉取内核（默认进程内；测试/传输替换 seam）。
    pull_kernel: Mutex<PullKernelFn>,
    /// Java: `pullAPIWrapper`（`DefaultMQPullConsumerImpl.java:83`；`Arc`
    /// 共享使异步回调走同一选路表，interior mutability 已在 wrapper 内）。
    pull_wrapper: Arc<PullAPIWrapper>,
    /// Java: `offsetStore`（内存形态；远端形态经 `broker_api` 直写，见
    /// `update_consume_offset_to_broker`）。
    offset_store: OffsetStore,
    /// Java: `RebalanceImpl#topicSubscribeInfoTable`（本消费者的路由快照）。
    topic_subscribe_info: Mutex<HashMap<String, Vec<MessageQueue>>>,
    /// Java: `RebalanceImpl#subscriptionInner`（`subscriptionAutomatically` /
    /// `copySubscription` 写入）。
    subscription_table: Mutex<HashMap<String, SubscriptionData>>,
    /// Java: `registerTopics`（`DefaultMQPullConsumer.java:79`）。
    register_topics: Mutex<HashSet<String>>,
    /// Java: `messageQueueListener`（`DefaultMQPullConsumer.java:70`）。
    message_queue_listener: Mutex<Option<MessageQueueListener>>,
    /// Java: `brokerSuspendMaxTimeMillis`（`DefaultMQPullConsumer.java:53`）。
    broker_suspend_max_time_millis: AtomicI64,
    /// Java: `consumerTimeoutMillisWhenSuspend`（57-59 行）。
    consumer_timeout_millis_when_suspend: AtomicI64,
    /// Java: `consumerPullTimeoutMillis`（62-63 行）。
    consumer_pull_timeout_millis: AtomicI64,
    /// Java: `unitMode`（86 行；同步透传 `pull_wrapper`）。
    unit_mode: AtomicBool,
    /// Java: `allocateMessageQueueStrategy`（`DefaultMQPullConsumer.java:83`；
    /// `AllocateMessageQueueAveragely` 初值）。
    allocate_strategy: Mutex<Arc<dyn AllocateMessageQueueStrategy + Send + Sync>>,
    /// 上次 `do_rebalance` 的各 topic 分配快照（变化检测 → `messageQueueChanged`；
    /// 对齐 `RebalanceImpl#updateProcessQueueTableInRebalance` 的 `changed` 语义）。
    last_rebalance_alloc: Mutex<HashMap<String, BTreeSet<MessageQueue>>>,
    /// Java: `maxReconsumeTimes` = 16（`DefaultMQPullConsumer.java:89`）。
    max_reconsume_times: AtomicI32,
    /// Java: `messageModel`（66 行；`CLUSTERING` 初值）。
    message_model_clustering: AtomicBool,
    /// Java: `ServiceState`（`start/shutdown` 状态机）。
    service_state: Mutex<ServiceState>,
    /// Java: `consumeMessageHookList`（`DefaultMQPullConsumerImpl.java:79`）。
    consume_message_hooks: Mutex<Vec<Arc<dyn ConsumeMessageHook>>>,
    /// Java: `filterMessageHookList`（`DefaultMQPullConsumerImpl.java:80`；
    /// `start` 时整体交给 `pullAPIWrapper`（`:642-645`），此处每次注册后
    /// 重传全量克隆，效果等价，见 wrapper 注记）。
    filter_message_hooks: Mutex<Vec<Arc<dyn FilterMessageHook>>>,
}

impl DefaultMQPullConsumer {
    /// Java: `DefaultMQPullConsumer(namespace, consumerGroup, rpcHook)` 构造
    /// （`DefaultMQPullConsumer.java:116-120`；`namespace`/`rpcHook` 为网络
    /// 形态，本树无命名空间/remoting hook，收敛为 group + broker）。
    pub fn new(
        consumer_group: &str,
        broker: Arc<crate::broker::in_process::InProcessBroker>,
    ) -> Self {
        let kernel = in_process_pull_kernel(&broker);
        Self {
            consumer_group: consumer_group.to_string(),
            broker,
            broker_api: Mutex::new(None),
            pull_kernel: Mutex::new(kernel),
            pull_wrapper: Arc::new(PullAPIWrapper::new(consumer_group, false)),
            offset_store: OffsetStore::new(),
            topic_subscribe_info: Mutex::new(HashMap::new()),
            subscription_table: Mutex::new(HashMap::new()),
            register_topics: Mutex::new(HashSet::new()),
            message_queue_listener: Mutex::new(None),
            broker_suspend_max_time_millis: AtomicI64::new(20_000),
            consumer_timeout_millis_when_suspend: AtomicI64::new(30_000),
            consumer_pull_timeout_millis: AtomicI64::new(10_000),
            unit_mode: AtomicBool::new(false),
            allocate_strategy: Mutex::new(Arc::new(AllocateAveragely)),
            last_rebalance_alloc: Mutex::new(HashMap::new()),
            max_reconsume_times: AtomicI32::new(16),
            message_model_clustering: AtomicBool::new(true),
            service_state: Mutex::new(ServiceState::CreateJust),
            consume_message_hooks: Mutex::new(Vec::new()),
            filter_message_hooks: Mutex::new(Vec::new()),
        }
    }

    /// 绑定网络通道：存下 `MQClientAPIImpl`（broker 进度双道用）并把拉取内核
    /// 切为 `network_pull_kernel`（`pull_message` 裸调用复用）。
    pub fn bind_broker_api(&self, api: Arc<MQClientAPIImpl>) {
        *self.broker_api.lock().unwrap() = Some(Arc::clone(&api));
        *self.pull_kernel.lock().unwrap() = network_pull_kernel(&api);
    }

    /// 设置拉取内核（测试/传输替换 seam；`producer.rs:509-546` 先例）。
    pub fn set_pull_kernel(&self, kernel: PullKernelFn) {
        *self.pull_kernel.lock().unwrap() = kernel;
    }

    /// Java: `getDefaultMQPullConsumerImpl#getPullAPIWrapper`。
    pub fn pull_wrapper(&self) -> &PullAPIWrapper {
        &self.pull_wrapper
    }

    /// 进程内 broker（默认拉取内核的直连目标）。
    pub fn broker(&self) -> &Arc<crate::broker::in_process::InProcessBroker> {
        &self.broker
    }

    /// 当前服务状态。
    pub fn service_state(&self) -> ServiceState {
        *self.service_state.lock().unwrap()
    }

    /// Java: `getBrokerSuspendMaxTimeMillis` / setter。
    pub fn broker_suspend_max_time_millis(&self) -> i64 {
        self.broker_suspend_max_time_millis.load(Ordering::SeqCst)
    }

    pub fn set_broker_suspend_max_time_millis(&self, v: i64) {
        self.broker_suspend_max_time_millis.store(v, Ordering::SeqCst);
    }

    /// Java: `getConsumerTimeoutMillisWhenSuspend` / setter。
    pub fn consumer_timeout_millis_when_suspend(&self) -> i64 {
        self.consumer_timeout_millis_when_suspend
            .load(Ordering::SeqCst)
    }

    pub fn set_consumer_timeout_millis_when_suspend(&self, v: i64) {
        self.consumer_timeout_millis_when_suspend
            .store(v, Ordering::SeqCst);
    }

    /// Java: `getConsumerPullTimeoutMillis` / setter。
    pub fn consumer_pull_timeout_millis(&self) -> i64 {
        self.consumer_pull_timeout_millis.load(Ordering::SeqCst)
    }

    pub fn set_consumer_pull_timeout_millis(&self, v: i64) {
        self.consumer_pull_timeout_millis.store(v, Ordering::SeqCst);
    }

    /// Java: `isUnitMode` / `setUnitMode`（同步透传 `pull_wrapper`）。
    pub fn is_unit_mode(&self) -> bool {
        self.unit_mode.load(Ordering::SeqCst)
    }

    pub fn set_unit_mode(&self, unit_mode: bool) {
        self.unit_mode.store(unit_mode, Ordering::SeqCst);
        self.pull_wrapper.set_unit_mode(unit_mode);
    }

    /// Java: `getMessageModel`（集群/广播；`AtomicBool` 以支持 `&self` 切换）。
    pub fn is_clustering(&self) -> bool {
        self.message_model_clustering.load(Ordering::SeqCst)
    }

    /// Java: `setMessageModel`。
    pub fn set_message_model_clustering(&self, clustering: bool) {
        self.message_model_clustering
            .store(clustering, Ordering::SeqCst);
    }

    // Wave D3 hook 面 —— 对齐 `DefaultMQPullConsumerImpl.java:79-80/270-281/319-330`：
    // `registerConsumeMessageHook`（ADD）/ `executeHookBefore/After`（逐钩子吞错）/
    // `registerFilterMessageHook`（ADD 本表 + 全量镜像进 wrapper，见字段注记）。

    /// Java: `registerConsumeMessageHook`。
    pub fn register_consume_message_hook(&self, hook: Arc<dyn ConsumeMessageHook>) {
        self.consume_message_hooks.lock().unwrap().push(hook);
    }

    /// Java: `registerFilterMessageHook`（`DefaultMQPullConsumerImpl.java:763-766`）。
    pub fn register_filter_message_hook(&self, hook: Arc<dyn FilterMessageHook>) {
        self.filter_message_hooks.lock().unwrap().push(hook);
        let all = self.filter_message_hooks.lock().unwrap().clone();
        self.pull_wrapper.register_filter_message_hook(all);
    }

    /// hook 存在性（`pullSyncImpl:270` 的 `!consumeMessageHookList.isEmpty()` 门）。
    pub fn has_consume_message_hook(&self) -> bool {
        !self.consume_message_hooks.lock().unwrap().is_empty()
    }

    /// Java: `executeHookBefore`（`DefaultMQPullConsumerImpl.java:319-330` 同形）。
    pub fn execute_consume_hook_before(&self, ctx: &mut ConsumeMessageContext) {
        for hook in self.consume_message_hooks.lock().unwrap().iter() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.consume_message_before(ctx);
            }));
        }
    }

    /// Java: `executeHookAfter`（同形）。
    pub fn execute_consume_hook_after(&self, ctx: &mut ConsumeMessageContext) {
        for hook in self.consume_message_hooks.lock().unwrap().iter() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.consume_message_after(ctx);
            }));
        }
    }

    /// Java: `pullSyncImpl` 的 hook 段（`:270-282`）：`processPullResult` 之后、
    /// 返回之前，`before(success=false)` → `status=CONSUME_SUCCESS` →
    /// `success=true` → `after`（无 props 组装，push 面才有，见并发服务注记）。
    ///
    /// 偏差：`msgList` 传处理后列表的克隆（Java 传 broker 结果活引用；
    /// 本树 `PullResult` 按值返回，无别名可借）。
    fn fire_pull_consume_hooks(&self, mq: &MessageQueue, processed: &PullResult) {
        if !self.has_consume_message_hook() {
            return;
        }
        let mut ctx = ConsumeMessageContext {
            consumer_group: self.consumer_group.clone(),
            msg_list: processed.msg_found_list.clone(),
            mq: mq.clone(),
            success: false,
            status: None,
            mq_trace_context: None,
            props: None,
            namespace: String::new(),
        };
        self.execute_consume_hook_before(&mut ctx);
        ctx.status = Some("CONSUME_SUCCESS".to_string());
        ctx.success = true;
        self.execute_consume_hook_after(&mut ctx);
    }

    /// Java: `isRunning`（`DefaultMQPullConsumerImpl.java:106-113`）——
    /// 非 RUNNING 即 `Err`（Java 抛 `MQClientException` + `FAQUrl`）。
    fn ensure_running(&self) -> Result<(), String> {
        if *self.service_state.lock().unwrap() != ServiceState::Running {
            return Err(format!(
                "The consumer is not in running status, {:?}",
                self.service_state()
            ));
        }
        Ok(())
    }

    /// Java: `checkConfig`（`DefaultMQPullConsumerImpl.java:691-736`）。
    ///
    /// - `consumerGroup` 非空 + 不得为 `DEFAULT_CONSUMER`；
    /// - `consumerTimeoutMillisWhenSuspend >= brokerSuspendMaxTimeMillis`；
    /// - `messageModel`/`allocateMessageQueueStrategy`：Rust 类型级恒存在
    ///  （`bool` + 内置 Averagely 语义），无 Java null 校验。
    pub fn check_config(&self) -> Result<(), String> {
        if self.consumer_group.is_empty() {
            return Err("consumerGroup is null".to_string());
        }
        if self.consumer_group == crate::common::mix_all::DEFAULT_CONSUMER_GROUP {
            return Err(format!(
                "consumerGroup can not equal {}, please specify another one.",
                crate::common::mix_all::DEFAULT_CONSUMER_GROUP
            ));
        }
        if self.consumer_timeout_millis_when_suspend.load(Ordering::SeqCst)
            < self.broker_suspend_max_time_millis.load(Ordering::SeqCst)
        {
            return Err("Long polling mode, the consumer consumerTimeoutMillisWhenSuspend must greater than brokerSuspendMaxTimeMillis".to_string());
        }
        Ok(())
    }

    /// Java: `start()`（`DefaultMQPullConsumer.java:294-297` →
    /// `DefaultMQPullConsumerImpl#start`，`DefaultMQPullConsumerImpl.java:622-689`）：
    /// `checkConfig` + `copySubscription`（`registerTopics → subscriptionInner`）
    /// + 状态机推进。重复 start 即 `Err`（Java 抛 `MQClientException`）。
    ///
    /// 偏差：无 `MQClientInstance` 网络 wiring（`registerConsumer`/`start` 收敛为
    /// 状态推进，见 push 面 `start_checked` 注释）；集群 `changeInstanceNameToPID`
    /// 无进程语义，省略。
    pub fn start_checked(&self) -> Result<(), String> {
        let mut state = self.service_state.lock().unwrap();
        if *state != ServiceState::CreateJust {
            return Err(format!(
                "The PullConsumer service state not OK, maybe started once, {:?}",
                *state
            ));
        }
        self.check_config()?;
        self.copy_subscription()?;
        *state = ServiceState::Running;
        Ok(())
    }

    /// Java: `start()` 门面（失败置 `StartFailed`；push 面 `start` 同惯例）。
    pub fn start(&self) {
        if self.start_checked().is_err() {
            *self.service_state.lock().unwrap() = ServiceState::StartFailed;
        }
    }

    /// Java: `shutdown()`（`DefaultMQPullConsumer.java:299-302` →
    /// `DefaultMQPullConsumerImpl#shutdown`，`DefaultMQPullConsumerImpl.java:604-620`）：
    /// CREATE_JUST 空转；RUNNING 落位点 + 关闭 → SHUTDOWN_ALREADY。
    ///
    /// 偏差：内存位点无 broker 落盘（`persistConsumerOffset` 空操作）；
    /// 无 `unregisterConsumer` 网络通道。
    pub fn shutdown(&self) {
        let mut state = self.service_state.lock().unwrap();
        match *state {
            ServiceState::CreateJust | ServiceState::ShutdownAlready => {}
            ServiceState::Running | ServiceState::StartFailed => {
                *state = ServiceState::ShutdownAlready;
            }
        }
    }

    /// Java: `copySubscription`（`DefaultMQPullConsumerImpl.java:738-750`）：
    /// `registerTopics` 全量复制为 `"*"`/`TAG` 订阅。
    fn copy_subscription(&self) -> Result<(), String> {
        let topics: Vec<String> = self.register_topics.lock().unwrap().iter().cloned().collect();
        for topic in &topics {
            self.subscription_table
                .lock()
                .unwrap()
                .insert(topic.clone(), build_subscription_data(topic, "*"));
        }
        Ok(())
    }

    /// Java: `subscriptionAutomatically(topic)`（`DefaultMQPullConsumerImpl.java:300-308`）：
    /// 拉取前确保订阅表有该 topic（缺失即补 `"*"`/`TAG`）。
    pub fn subscription_automatically(&self, topic: &str) {
        self.subscription_table
            .lock()
            .unwrap()
            .entry(topic.to_string())
            .or_insert_with(|| build_subscription_data(topic, "*"));
    }

    /// 已订阅表快照（`registerTopics`，`DefaultMQPullConsumer.java:256-262`）。
    pub fn register_topics(&self) -> Vec<String> {
        self.register_topics.lock().unwrap().iter().cloned().collect()
    }

    /// 当前订阅（`subscriptionInner.get(topic)`）。
    pub fn get_subscription(&self, topic: &str) -> Option<SubscriptionData> {
        self.subscription_table.lock().unwrap().get(topic).cloned()
    }

    /// Java: `fetchSubscribeMessageQueues(topic)`（`DefaultMQPullConsumer.java:289-291` →
    /// `DefaultMQPullConsumerImpl#fetchSubscribeMessageQueues`，`DefaultMQPullConsumerImpl.java:142-151`）：
    /// 内存路由命中即返，否则 `Err`（Java 回退 `MQAdminImpl` 拉路由；本树路由形态
    /// 照 `client/rebalance` 现状，仅读内存表——与 push 面同约定）。
    pub fn fetch_subscribe_message_queues(
        &self,
        topic: &str,
    ) -> Result<Vec<MessageQueue>, String> {
        self.ensure_running()?;
        self.topic_subscribe_info
            .lock()
            .unwrap()
            .get(topic)
            .cloned()
            .filter(|mqs| !mqs.is_empty())
            .ok_or_else(|| format!("NO_ROUTE for topic {}", topic))
    }

    /// Java: `updateTopicSubscribeInfo(topic, info)`（`DefaultMQPullConsumerImpl.java:398-406`）：
    /// 仅当 `subscriptionInner` 含该 topic 才写入 `topicSubscribeInfoTable`
    /// （`containsKey` 守卫；未订阅 topic 的更新直接丢弃），否则无条件插入会凭空建表。
    pub fn update_topic_subscribe_info(&self, topic: &str, mqs: Vec<MessageQueue>) {
        if !self.subscription_table.lock().unwrap().contains_key(topic) {
            return;
        }
        self.topic_subscribe_info
            .lock()
            .unwrap()
            .insert(topic.to_string(), mqs);
    }

    /// Java: `registerMessageQueueListener(topic, listener)`
    /// （`DefaultMQPullConsumer.java:305-312`）：topic 入 `registerTopics`，
    /// 非空 listener 覆盖 `messageQueueListener`。
    pub fn register_message_queue_listener(&self, topic: &str, listener: MessageQueueListener) {
        self.register_topics
            .lock()
            .unwrap()
            .insert(topic.to_string());
        *self.message_queue_listener.lock().unwrap() = Some(listener);
    }

    /// 当前 `MessageQueueListener`（`DefaultMQPullConsumer.java:248-254` getter）。
    pub fn message_queue_listener(&self) -> Option<MessageQueueListener> {
        self.message_queue_listener.lock().unwrap().clone()
    }

    /// Java: `pull(mq, subExpression, offset, maxNums)`（`DefaultMQPullConsumer.java:315-318` →
    /// `DefaultMQPullConsumerImpl#pull`，`DefaultMQPullConsumerImpl.java:178-181`）：
    /// 默认 `consumerPullTimeoutMillis` 超时。
    pub fn pull(
        &self,
        mq: &MessageQueue,
        sub_expression: &str,
        offset: i64,
        max_nums: i32,
    ) -> Result<PullResult, String> {
        let timeout = self.consumer_pull_timeout_millis.load(Ordering::SeqCst);
        let sub = build_subscription_data(&mq.topic, sub_expression);
        self.pull_sync_impl(mq, &sub, offset, max_nums, false, timeout)
    }

    /// Java: `pull(mq, subExpression, offset, maxNums, timeout)`
    /// （`DefaultMQPullConsumer.java:321-324` → `DefaultMQPullConsumerImpl.java:183-187`）。
    pub fn pull_with_timeout(
        &self,
        mq: &MessageQueue,
        sub_expression: &str,
        offset: i64,
        max_nums: i32,
        timeout: i64,
    ) -> Result<PullResult, String> {
        let sub = build_subscription_data(&mq.topic, sub_expression);
        self.pull_sync_impl(mq, &sub, offset, max_nums, false, timeout)
    }

    /// Java: `pull(mq, MessageSelector, offset, maxNums)`（`DefaultMQPullConsumer.java:327-330` →
    /// `DefaultMQPullConsumerImpl.java:189-192`；selector 透传 broker SQL92）。
    pub fn pull_with_selector(
        &self,
        mq: &MessageQueue,
        selector: &MessageSelector,
        offset: i64,
        max_nums: i32,
    ) -> Result<PullResult, String> {
        let timeout = self.consumer_pull_timeout_millis.load(Ordering::SeqCst);
        let sub = build_subscription_data_with_selector(&mq.topic, selector);
        self.pull_sync_impl(mq, &sub, offset, max_nums, false, timeout)
    }

    /// Java: `pull(mq, MessageSelector, offset, maxNums, timeout)`
    /// （`DefaultMQPullConsumer.java:333-336` → `DefaultMQPullConsumerImpl.java:194-198`）。
    pub fn pull_with_selector_timeout(
        &self,
        mq: &MessageQueue,
        selector: &MessageSelector,
        offset: i64,
        max_nums: i32,
        timeout: i64,
    ) -> Result<PullResult, String> {
        let sub = build_subscription_data_with_selector(&mq.topic, selector);
        self.pull_sync_impl(mq, &sub, offset, max_nums, false, timeout)
    }

    /// Java: `pullSyncImpl`（`DefaultMQPullConsumerImpl.java:229-284`）：
    /// `isRunning` + `mq/offset/maxNums` 校验 + `subscriptionAutomatically` +
    /// `sysFlag` 组装 + `pullKernelImpl` + `processPullResult` +
    /// consume hook 段（`:270-282`，见 `fire_pull_consume_hooks`）。
    ///
    /// 偏差：`resetTopic`（命名空间剥离，本树无命名空间，空操作）省略。
    fn pull_sync_impl(
        &self,
        mq: &MessageQueue,
        sub: &SubscriptionData,
        offset: i64,
        max_nums: i32,
        block: bool,
        timeout: i64,
    ) -> Result<PullResult, String> {
        self.ensure_running()?;
        if offset < 0 {
            return Err("offset < 0".to_string());
        }
        if max_nums <= 0 {
            return Err("maxNums <= 0".to_string());
        }
        self.subscription_automatically(&mq.topic);
        // Java: sysFlag = PullSysFlag.buildSysFlag(false, block, true, false) +
        // timeout = block ? consumerTimeoutMillisWhenSuspend : timeout
        // （裸调用不带 header，BLOCK 体现为下方长轮询；见内核偏差注记）。
        let timeout_millis = if block {
            self.consumer_timeout_millis_when_suspend.load(Ordering::SeqCst)
        } else {
            timeout
        };
        let filter = message_filter_for(sub);
        let kernel = self.pull_kernel.lock().unwrap().clone();
        if !block {
            let raw = kernel(
                &self.consumer_group,
                &mq.topic,
                mq.queue_id,
                offset,
                max_nums,
                filter.as_ref(),
            )?;
            let processed = self.pull_wrapper.process_pull_result(mq, raw, sub);
            self.fire_pull_consume_hooks(mq, &processed);
            return Ok(processed);
        }
        // BLOCK 长轮询（Java suspend 语义的进程内等价）：FOUND 即返，否则沿用
        // 同一位点重拉至 `consumerTimeoutMillisWhenSuspend` 到期。
        let deadline =
            crate::client::process_queue::now_millis() + timeout_millis.max(0);
        loop {
            let raw = kernel(
                &self.consumer_group,
                &mq.topic,
                mq.queue_id,
                offset,
                max_nums,
                filter.as_ref(),
            )?;
            let processed = self.pull_wrapper.process_pull_result(mq, raw, sub);
            if processed.pull_status == PullStatus::Found {
                self.fire_pull_consume_hooks(mq, &processed);
                return Ok(processed);
            }
            if crate::client::process_queue::now_millis() >= deadline {
                self.fire_pull_consume_hooks(mq, &processed);
                return Ok(processed);
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// Java: `pull(mq, subExpression, offset, maxNums, PullCallback)`
    /// （`DefaultMQPullConsumer.java:339-342` →
    /// `DefaultMQPullConsumerImpl#pull`，`DefaultMQPullConsumerImpl.java:438-441`）。
    ///
    /// 偏差：Java `void`（回调线程由 remoting 层驱动）；std-only 返回
    /// `JoinHandle` 供调用方 join（可测性）。
    pub fn pull_async(
        &self,
        mq: MessageQueue,
        sub_expression: String,
        offset: i64,
        max_nums: i32,
        callback: Arc<dyn PullCallback>,
    ) -> Result<std::thread::JoinHandle<()>, String> {
        let timeout = self.consumer_pull_timeout_millis.load(Ordering::SeqCst);
        let sub = build_subscription_data(&mq.topic, &sub_expression);
        self.pull_async_impl(mq, sub, offset, max_nums, callback, false, timeout)
    }

    /// Java: `pull(mq, subExpression, offset, maxNums, PullCallback, timeout)`
    /// （`DefaultMQPullConsumer.java:345-349` → `DefaultMQPullConsumerImpl.java:443-448`）。
    pub fn pull_async_with_timeout(
        &self,
        mq: MessageQueue,
        sub_expression: String,
        offset: i64,
        max_nums: i32,
        callback: Arc<dyn PullCallback>,
        timeout: i64,
    ) -> Result<std::thread::JoinHandle<()>, String> {
        let sub = build_subscription_data(&mq.topic, &sub_expression);
        self.pull_async_impl(mq, sub, offset, max_nums, callback, false, timeout)
    }

    /// Java: `pull(mq, MessageSelector, offset, maxNums, PullCallback)`
    /// （`DefaultMQPullConsumer.java:352-356` → `DefaultMQPullConsumerImpl.java:450-454`）。
    pub fn pull_async_with_selector(
        &self,
        mq: MessageQueue,
        selector: MessageSelector,
        offset: i64,
        max_nums: i32,
        callback: Arc<dyn PullCallback>,
    ) -> Result<std::thread::JoinHandle<()>, String> {
        let timeout = self.consumer_pull_timeout_millis.load(Ordering::SeqCst);
        let sub = build_subscription_data_with_selector(&mq.topic, &selector);
        self.pull_async_impl(mq, sub, offset, max_nums, callback, false, timeout)
    }

    /// Java: `pull(mq, MessageSelector, offset, maxNums, PullCallback, timeout)`
    /// （`DefaultMQPullConsumer.java:358-363` → `DefaultMQPullConsumerImpl.java:456-462`）。
    pub fn pull_async_with_selector_timeout(
        &self,
        mq: MessageQueue,
        selector: MessageSelector,
        offset: i64,
        max_nums: i32,
        callback: Arc<dyn PullCallback>,
        timeout: i64,
    ) -> Result<std::thread::JoinHandle<()>, String> {
        let sub = build_subscription_data_with_selector(&mq.topic, &selector);
        self.pull_async_impl(mq, sub, offset, max_nums, callback, false, timeout)
    }

    /// Java: `pullAsyncImpl`（`DefaultMQPullConsumerImpl.java:464-527`）：
    /// 同步校验（`mq/offset/maxNums/pullCallback` 空；Java
    /// `MQClientException(mq/pullCallback is null)`）后起线程执行，
    /// `onSuccess(processPullResult + resetTopic)` / `onException` 回调。
    fn pull_async_impl(
        &self,
        mq: MessageQueue,
        sub: SubscriptionData,
        offset: i64,
        max_nums: i32,
        callback: Arc<dyn PullCallback>,
        block: bool,
        timeout: i64,
    ) -> Result<std::thread::JoinHandle<()>, String> {
        self.ensure_running()?;
        if offset < 0 {
            return Err("offset < 0".to_string());
        }
        if max_nums <= 0 {
            return Err("maxNums <= 0".to_string());
        }
        self.subscription_automatically(&mq.topic);
        let group = self.consumer_group.clone();
        let kernel = self.pull_kernel.lock().unwrap().clone();
        // Java `pullAPIWrapper` 共享实例语义：`Arc` 克隆进线程，选路表跨调用。
        let wrapper = Arc::clone(&self.pull_wrapper);
        let timeout_millis = if block {
            self.consumer_timeout_millis_when_suspend.load(Ordering::SeqCst)
        } else {
            timeout
        };
        let filter = message_filter_for(&sub);
        Ok(std::thread::spawn(move || {
            let run_once = || -> Result<PullResult, String> {
                let raw = kernel(&group, &mq.topic, mq.queue_id, offset, max_nums, filter.as_ref())?;
                Ok(wrapper.process_pull_result(&mq, raw, &sub))
            };
            if !block {
                match run_once() {
                    Ok(processed) => callback.on_success(processed),
                    Err(e) => callback.on_exception(e),
                }
                return;
            }
            let deadline =
                crate::client::process_queue::now_millis() + timeout_millis.max(0);
            loop {
                match run_once() {
                    Ok(processed) => {
                        if processed.pull_status == PullStatus::Found
                            || crate::client::process_queue::now_millis() >= deadline
                        {
                            callback.on_success(processed);
                            return;
                        }
                    }
                    Err(e) => {
                        callback.on_exception(e);
                        return;
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }))
    }

    /// Java: `pullBlockIfNotFound(mq, subExpression, offset, maxNums)`
    /// （`DefaultMQPullConsumer.java:366-369` →
    /// `DefaultMQPullConsumerImpl#pullBlockIfNotFound`，`DefaultMQPullConsumerImpl.java:529-533`）：
    /// `pullSyncImpl(..., block=true, consumerPullTimeoutMillis)`（timeout 位
    /// 实为 `consumerTimeoutMillisWhenSuspend`，见 `pullSyncImpl` 分支）。
    pub fn pull_block_if_not_found(
        &self,
        mq: &MessageQueue,
        sub_expression: &str,
        offset: i64,
        max_nums: i32,
    ) -> Result<PullResult, String> {
        let timeout = self.consumer_pull_timeout_millis.load(Ordering::SeqCst);
        let sub = build_subscription_data(&mq.topic, sub_expression);
        self.pull_sync_impl(mq, &sub, offset, max_nums, true, timeout)
    }

    /// Java: `pullBlockIfNotFound(mq, subExpression, offset, maxNums, PullCallback)`
    /// （`DefaultMQPullConsumer.java:372-376` → `DefaultMQPullConsumerImpl.java:539-545`）。
    pub fn pull_block_if_not_found_async(
        &self,
        mq: MessageQueue,
        sub_expression: String,
        offset: i64,
        max_nums: i32,
        callback: Arc<dyn PullCallback>,
    ) -> Result<std::thread::JoinHandle<()>, String> {
        let timeout = self.consumer_pull_timeout_millis.load(Ordering::SeqCst);
        let sub = build_subscription_data(&mq.topic, &sub_expression);
        self.pull_async_impl(mq, sub, offset, max_nums, callback, true, timeout)
    }

    /// Java: `updateConsumeOffset(mq, offset)`（`DefaultMQPullConsumer.java:379-381` →
    /// `DefaultMQPullConsumerImpl#updateConsumeOffset`，`DefaultMQPullConsumerImpl.java:752-755`）：
    /// `offsetStore.updateOffset(mq, offset, false)`（直接覆盖）。
    pub fn update_consume_offset(&self, mq: &MessageQueue, offset: i64) -> Result<(), String> {
        self.ensure_running()?;
        self.offset_store
            .update_offset(&self.consumer_group, &mq.topic, mq.queue_id, offset);
        Ok(())
    }

    /// Java: `updateConsumeOffsetToBroker(mq, offset, isOneway)`
    /// （`DefaultMQPullConsumerImpl.java:569-572` →
    /// `offsetStore.updateConsumeOffsetToBroker`）：
    /// `isOneway` 双道——`false` 走同步 `update_consumer_offset`
    /// （`mq_client_api.rs:426`），`true` 走 `invokeOneway`
    /// （`update_consumer_offset_oneway`，`mq_client_api.rs:733`，发后即返）。
    ///
    /// 偏差：纯进程内形态（未 `bind_broker_api`）无 broker 进度通道，回退
    /// 内存覆盖（`isOneway` 无区分）。
    pub fn update_consume_offset_to_broker(
        &self,
        mq: &MessageQueue,
        offset: i64,
        is_oneway: bool,
    ) -> Result<(), String> {
        self.ensure_running()?;
        if let Some(api) = self.broker_api.lock().unwrap().clone() {
            if is_oneway {
                api.update_consumer_offset_oneway(&self.consumer_group, &mq.topic, mq.queue_id, offset)
            } else {
                api.update_consumer_offset(&self.consumer_group, &mq.topic, mq.queue_id, offset)
            }
        } else {
            self.offset_store.update_offset(
                &self.consumer_group,
                &mq.topic,
                mq.queue_id,
                offset,
            );
            Ok(())
        }
    }

    /// Java: `fetchConsumeOffset(mq, fromStore)`（`DefaultMQPullConsumer.java:384-386` →
    /// `DefaultMQPullConsumerImpl#fetchConsumeOffset`，`DefaultMQPullConsumerImpl.java:115-118`）：
    /// `offsetStore.readOffset(mq, fromStore ? READ_FROM_STORE : MEMORY_FIRST_THEN_STORE)`。
    ///
    /// 映射 `RemoteBrokerOffsetStore#readOffset`（`consumer.rs:149-187`）：
    /// broker 无记录 → `-1`；broker 异常 → `-2`（日志后回退）；未绑 api 读内存。
    pub fn fetch_consume_offset(&self, mq: &MessageQueue, from_store: bool) -> Result<i64, String> {
        self.ensure_running()?;
        let mem = self
            .offset_store
            .read_offset(&self.consumer_group, &mq.topic, mq.queue_id);
        if !from_store && mem >= 0 {
            return Ok(mem);
        }
        match self.broker_api.lock().unwrap().clone() {
            Some(api) => match api.query_consumer_offset(&self.consumer_group, &mq.topic, mq.queue_id) {
                Ok(Some(broker_offset)) => {
                    self.offset_store.update_offset(
                        &self.consumer_group,
                        &mq.topic,
                        mq.queue_id,
                        broker_offset,
                    );
                    Ok(broker_offset)
                }
                Ok(None) => Ok(-1),
                Err(e) => {
                    eprintln!(
                        "fetchConsumeOffsetFromBroker exception, {}/{}: {}",
                        mq.topic, mq.queue_id, e
                    );
                    Ok(-2)
                }
            },
            None => Ok(mem),
        }
    }
}

// ---------------------------------------------------------------------------
// Wave D1 —— pull facades（port items 6/7/8）
// ---------------------------------------------------------------------------

impl DefaultMQPullConsumer {
    /// Java: `getAllocateMessageQueueStrategy`
    /// （`consumer/DefaultMQPullConsumer.java:196-198`）。
    pub fn get_allocate_message_queue_strategy(
        &self,
    ) -> Arc<dyn AllocateMessageQueueStrategy + Send + Sync> {
        self.allocate_strategy.lock().unwrap().clone()
    }

    /// Java: `setAllocateMessageQueueStrategy`
    /// （`consumer/DefaultMQPullConsumer.java:200-202`）。
    /// `DefaultMQPullConsumerImpl.java:634-640` 在 `start` 时装配进
    /// `rebalanceImpl`；本树装配点即 `do_rebalance`（下）：调用时克隆
    /// 最新策略分摊（`Arc` 共享，运行时替换即时生效）。
    pub fn set_allocate_message_queue_strategy(
        &self,
        strategy: Arc<dyn AllocateMessageQueueStrategy + Send + Sync>,
    ) {
        *self.allocate_strategy.lock().unwrap() = strategy;
    }

    /// pull 版 `doRebalance`（`RebalancePullImpl` 覆盖语义，
    /// 见 `rebalance::RebalancePullImpl::do_rebalance`）。
    ///
    /// 逐订阅 topic 取路由快照分摊（广播全量；集群按已装配策略，
    /// 排序语义同 `rebalance::rebalance`；空路由/空 cids 跳过），
    /// 表变化（相对上次分配快照）即回调 `messageQueueListener`
    /// （`messageQueueChanged(topic, mqAll, mqDivided)`，Java
    /// `RebalancePullImpl.java:50-59`）。返回各 topic 的归属分配；
    /// pull 任务由调用方经分配结果自持（`RebalancePullImpl.dispatchPullRequest`
    /// 空实现，无 `PullRequest` 派发）。
    pub fn do_rebalance(
        &self,
        current_cid: &str,
        all_cids: &HashMap<String, Vec<String>>,
    ) -> BTreeMap<String, Vec<MessageQueue>> {
        let clustering = self.message_model_clustering.load(Ordering::SeqCst);
        let topics: Vec<String> = self
            .subscription_table
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        let mut out = BTreeMap::new();
        for topic in &topics {
            let mq_set = self
                .topic_subscribe_info
                .lock()
                .unwrap()
                .get(topic)
                .cloned()
                .unwrap_or_default();
            if mq_set.is_empty() {
                continue;
            }
            let allocated: Vec<MessageQueue> = if !clustering {
                let mut all = mq_set.clone();
                all.sort();
                all
            } else {
                let cids = all_cids.get(topic).cloned().unwrap_or_default();
                if cids.is_empty() {
                    continue;
                }
                let strategy = self.allocate_strategy.lock().unwrap().clone();
                let mut a = mq_set.clone();
                let mut c = cids.clone();
                a.sort();
                c.sort();
                strategy.allocate(current_cid, &a, &c)
            };
            // 变化检测：相对上次分配快照（Java `updateProcessQueueTable...changed`
            // → `messageQueueChanged`，`RebalanceImpl.java:239-307`）。
            let prev = self
                .last_rebalance_alloc
                .lock()
                .unwrap()
                .get(topic)
                .cloned()
                .unwrap_or_default();
            let cur_set: BTreeSet<MessageQueue> = allocated.iter().cloned().collect();
            if cur_set != prev {
                self.last_rebalance_alloc
                    .lock()
                    .unwrap()
                    .insert(topic.clone(), cur_set.clone());
                if let Some(listener) = self.message_queue_listener.lock().unwrap().clone() {
                    let all_set: BTreeSet<MessageQueue> = mq_set.into_iter().collect();
                    listener(topic, &all_set, &cur_set);
                }
            }
            out.insert(topic.clone(), allocated);
        }
        out
    }

    /// Java: `getMaxReconsumeTimes`
    /// （`consumer/DefaultMQPullConsumer.java:444-446`；初值 16，见 :89）。
    pub fn get_max_reconsume_times(&self) -> i32 {
        self.max_reconsume_times.load(Ordering::SeqCst)
    }

    /// Java: `setMaxReconsumeTimes`
    /// （`consumer/DefaultMQPullConsumer.java:448-449`）。
    pub fn set_max_reconsume_times(&self, v: i32) {
        self.max_reconsume_times.store(v, Ordering::SeqCst);
    }

    /// Java: `setRegisterTopics`
    /// （`consumer/DefaultMQPullConsumer.java:260-262`）；`withNamespace`
    /// 无命名空间支持，直存。
    pub fn set_register_topics(&self, topics: HashSet<String>) {
        *self.register_topics.lock().unwrap() = topics;
    }

    /// Java: `DefaultMQPullConsumerImpl#getOffsetStore`（`impl/...:768-770`；
    /// facade `consumer/DefaultMQPullConsumer.java:416-418`）：内存形态引用。
    pub fn offset_store(&self) -> &OffsetStore {
        &self.offset_store
    }

    /// Java: `DefaultMQPullConsumerImpl#setOffsetStore`（`impl/...:772-773`；
    /// facade `consumer/DefaultMQPullConsumer.java:425-428`）：`&mut self` 替换
    /// （Java 引用语义；Rust 字段非 interior-mutable，直换）。
    pub fn set_offset_store(&mut self, store: OffsetStore) {
        self.offset_store = store;
    }

    /// Java: `sendMessageBack(msg, delayLevel)`
    /// （`consumer/DefaultMQPullConsumer.java:270-274` →
    /// `impl/.../DefaultMQPullConsumerImpl.java:564-567`）。
    /// 语义同 push 面（绑定走 `consumerSendMessageBack`，异常回退 `%RETRY%` 重投；
    /// pull 侧 Java 超时 3000 vs push 5000，同步形态无此参数）。
    pub fn send_message_back(&self, msg: &MessageExt, delay_level: i32) -> Result<(), String> {
        self.send_message_back_with_group(msg, delay_level, None, None)
    }

    /// Java: `sendMessageBack(msg, delayLevel, brokerName)`
    /// （`consumer/DefaultMQPullConsumer.java:282-286`）：`brokerName` 保留签名位，
    /// 实际不参与选址（与 push 面同约定）。
    pub fn send_message_back_with_broker(
        &self,
        msg: &MessageExt,
        delay_level: i32,
        broker_name: Option<&str>,
    ) -> Result<(), String> {
        self.send_message_back_with_group(msg, delay_level, broker_name, None)
    }

    /// Java: `sendMessageBack(msg, delayLevel, brokerName, consumerGroup)`
    /// （`consumer/DefaultMQPullConsumer.java:406-409` →
    /// `impl/.../DefaultMQPullConsumerImpl.java:574-599`）：空 group 回退本 group
    /// （`UtilAll.isBlank` 守卫）；fallback 共核见 [`build_retry_message_back`]。
    pub fn send_message_back_with_group(
        &self,
        msg: &MessageExt,
        delay_level: i32,
        _broker_name: Option<&str>,
        consumer_group: Option<&str>,
    ) -> Result<(), String> {
        let group = match consumer_group {
            Some(g) if !g.is_empty() => g.to_string(),
            _ => self.consumer_group.clone(),
        };
        let max_reconsume = self.max_reconsume_times.load(Ordering::SeqCst);
        if let Some(api) = self.broker_api.lock().unwrap().clone() {
            match api.consumer_send_message_back(
                &group,
                &msg.message.topic,
                msg.commit_log_offset,
                delay_level,
                &msg.msg_id,
                max_reconsume,
            ) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    eprintln!(
                        "sendMessageBack to broker failed, fallback to retry topic: {}",
                        e
                    );
                }
            }
        }
        let mut retry = build_retry_message_back(&group, msg, max_reconsume);
        let qid = msg.queue_id;
        self.broker
            .put_message(&mut retry, qid)
            .map(|_| ())
            .map_err(|e| format!("sendMessageBack retry put failed: {}", e))
    }

    /// Java: `searchOffset`（`consumer/DefaultMQPullConsumer.java:145-147` →
    /// `impl/.../DefaultMQPullConsumerImpl.java:560-562` →
    /// `impl/MQAdminImpl.java:184-201`）。未绑定回退 max（与 push 面同约定）。
    pub fn search_offset(&self, mq: &MessageQueue, timestamp: i64) -> Result<i64, String> {
        if let Some(api) = self.broker_api.lock().unwrap().clone() {
            return api.search_offset_by_timestamp(&mq.topic, mq.queue_id, timestamp);
        }
        Ok(self
            .broker
            .message_store
            .get_max_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `maxOffset`（`consumer/DefaultMQPullConsumer.java:154-156`）。
    /// 未绑定读进程内 store。
    pub fn max_offset(&self, mq: &MessageQueue) -> Result<i64, String> {
        if let Some(api) = self.broker_api.lock().unwrap().clone() {
            return api.get_max_offset(&mq.topic, mq.queue_id);
        }
        Ok(self
            .broker
            .message_store
            .get_max_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `minOffset`（`consumer/DefaultMQPullConsumer.java:163-165`）。
    /// 未绑定读进程内 store。
    pub fn min_offset(&self, mq: &MessageQueue) -> Result<i64, String> {
        if let Some(api) = self.broker_api.lock().unwrap().clone() {
            return api.get_min_offset(&mq.topic, mq.queue_id);
        }
        Ok(self
            .broker
            .message_store
            .get_min_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `earliestMsgStoreTime`（`consumer/DefaultMQPullConsumer.java:172-174`）。
    /// 未绑定 `Err`（与 push 面同约定）。
    pub fn earliest_msg_store_time(&self, mq: &MessageQueue) -> Result<i64, String> {
        match self.broker_api.lock().unwrap().clone() {
            Some(api) => api.get_earliest_msg_storetime(&mq.topic, mq.queue_id),
            None => Err(
                "no broker api bound: earliest message store time needs a broker query".to_string(),
            ),
        }
    }

    /// Java: `viewMessage`（`consumer/DefaultMQPullConsumer.java:181-183` →
    /// `impl/.../DefaultMQPullConsumerImpl.java:775-778` →
    /// `impl/MQAdminImpl.java:258-269`）。未绑定 `Err`。
    pub fn view_message(&self, msg_id: &str) -> Result<MessageExt, String> {
        let api = self.broker_api.lock().unwrap().clone().ok_or_else(|| {
            "no broker api bound: view message needs a broker query".to_string()
        })?;
        let decoded = MessageDecoder::decode_message_id(msg_id)?;
        api.view_message(decoded.offset)
    }

    /// Java: `viewMessage(topic, uniqKey)`
    /// （`consumer/DefaultMQPullConsumer.java:394-403`）：`decodeMessageId` 成功走
    /// `viewMessage(uniqKey)`，否则 `queryMessageByUniqKey`。
    /// 偏差：`QueryResult → MessageExt` 解码尚未移植，uniq-key 回退为 `Err`。
    pub fn view_message_by_topic(&self, topic: &str, msg_id: &str) -> Result<MessageExt, String> {
        match MessageDecoder::decode_message_id(msg_id) {
            Ok(_) => self.view_message(msg_id),
            Err(_) => Err(format!(
                "view message by topic {} needs uniq-key query decode, not ported: {}",
                topic, msg_id
            )),
        }
    }

    /// Java: `queryMessage`（`consumer/DefaultMQPullConsumer.java:191-193` →
    /// `impl/MQAdminImpl.java:271-283`，`isUniqueKey=false`）。
    /// 未绑定 `Err`；绑定返回 `QueryMessageResponseBody` 原始 JSON 体。
    pub fn query_message(
        &self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin_timestamp: i64,
        end_timestamp: i64,
    ) -> Result<Vec<u8>, String> {
        match self.broker_api.lock().unwrap().clone() {
            Some(api) => api.query_message_by_key(
                topic,
                key,
                max_num,
                begin_timestamp,
                end_timestamp,
                false,
            ),
            None => Err("no broker api bound: query message needs a broker query".to_string()),
        }
    }

    /// Java: `MQClientInstance#getConsumerStatus`
    /// （`impl/factory/MQClientInstance.java:1138-1153`）的 pull 分支
    /// （`DefaultMQPullConsumerImpl#getOffsetStore().cloneOffsetTable(topic)`）：
    /// 路由快照队列 × 内存进度。
    pub fn get_consumer_status(&self, topic: &str) -> BTreeMap<MessageQueue, i64> {
        let mqs = self
            .topic_subscribe_info
            .lock()
            .unwrap()
            .get(topic)
            .cloned()
            .unwrap_or_default();
        mqs.into_iter()
            .map(|mq| {
                let off =
                    self.offset_store
                        .read_offset(&self.consumer_group, &mq.topic, mq.queue_id);
                (mq, off)
            })
            .collect()
    }

    /// `MQClientAPIImpl#getConsumeStats` 透传（与 push 面
    /// `fetch_consume_stats` 同约定）；未绑定 `Err`。
    pub fn fetch_consume_stats(&self, topic: Option<&str>) -> Result<Vec<u8>, String> {
        match self.broker_api.lock().unwrap().clone() {
            Some(api) => api.get_consume_stats(&self.consumer_group, topic),
            None => Err("no broker api bound: fetch consume stats needs a broker query".to_string()),
        }
    }
}

#[cfg(test)]
mod pull_consumer_tests {
    use super::*;
    use crate::common::message::Message;
    use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
    use crate::remoting::net::RemotingServer;
    use crate::store::commit_log::MessageStoreConfig;

    fn pull_test_broker(suffix: &str) -> Arc<crate::broker::in_process::InProcessBroker> {
        let mut dir = std::env::temp_dir();
        dir.push(format!("rmq-pullb7-{}-{}", std::process::id(), suffix));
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

    fn pull_mq(topic: &str, queue_id: i32) -> MessageQueue {
        MessageQueue {
            topic: topic.to_string(),
            broker_name: "broker-a".to_string(),
            queue_id,
        }
    }

    fn started_pull_consumer(
        group: &str,
        broker: Arc<crate::broker::in_process::InProcessBroker>,
    ) -> DefaultMQPullConsumer {
        let c = DefaultMQPullConsumer::new(group, broker);
        assert!(Arc::ptr_eq(c.broker(), c.broker()));
        c.register_message_queue_listener("T", Arc::new(|_, _, _| {}));
        c.start();
        assert_eq!(c.service_state(), ServiceState::Running);
        // Java 398-406 守卫：订阅（copySubscription）就绪后写入路由快照才放行。
        c.update_topic_subscribe_info("T", vec![pull_mq("T", 0)]);
        c
    }

    fn put_tagged(
        broker: &Arc<crate::broker::in_process::InProcessBroker>,
        topic: &str,
        queue_id: i32,
        tags: Option<&str>,
        body: &[u8],
    ) {
        let mut m = Message::new(topic, tags, None, body.to_vec());
        broker.put_message(&mut m, queue_id).unwrap();
    }

    #[test]
    fn pull_sync_overloads_cover_all_sync_forms() {
        // Java DefaultMQPullConsumer.java:315-336 四同步重载。
        let broker = pull_test_broker("sync");
        put_tagged(&broker, "T", 0, Some("TagA"), b"a1");
        put_tagged(&broker, "T", 0, Some("TagB"), b"b1");
        put_tagged(&broker, "T", 0, Some("TagA"), b"a2");
        let c = started_pull_consumer("G-sync", Arc::clone(&broker));
        let mq = pull_mq("T", 0);

        // pull(mq, sub, offset, maxNums)：默认 consumerPullTimeoutMillis。
        let r = c.pull(&mq, "*", 0, 32).expect("pull * must succeed");
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(r.msg_found_list.len(), 3);
        assert_eq!(r.next_begin_offset, 3);

        // pull(mq, sub, offset, maxNums, timeout)。
        let r = c
            .pull_with_timeout(&mq, "TagA", 0, 32, 3000)
            .expect("pull TagA must succeed");
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(r.msg_found_list.len(), 2);
        assert!(r
            .msg_found_list
            .iter()
            .all(|m| m.message.get_tags() == Some(&"TagA".to_string())));
        // 回填：brokerName + MIN/MAX 位点属性（PullAPIWrapper.java:103-107）。
        assert_eq!(r.msg_found_list[0].broker_name.as_deref(), Some("broker-a"));
        assert_eq!(
            r.msg_found_list[0]
                .message
                .get_property(crate::common::message::message_const::PROPERTY_MIN_OFFSET)
                .map(String::as_str),
            Some("0")
        );

        // pull(mq, MessageSelector.byTag, ...) / bySql 透传（store 占位全过）。
        let r = c
            .pull_with_selector(&mq, &MessageSelector::by_tag("TagB"), 0, 32)
            .expect("selector TagB must succeed");
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(r.msg_found_list.len(), 1);
        let r = c
            .pull_with_selector_timeout(&mq, &MessageSelector::by_sql("a > 1"), 0, 32, 3000)
            .expect("selector SQL92 must succeed");
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(r.msg_found_list.len(), 3, "SQL92 占位全过");

        // 空队列（max == 0 → NO_MESSAGE_IN_QUEUE）为 NO_NEW_MSG；
        // offset == max 落 OFFSET_OVERFLOW_ONE → OFFSET_ILLEGAL（store.java:593-616 判定序）。
        let empty_mq = pull_mq("T", 1);
        let r = c
            .pull(&empty_mq, "*", 0, 32)
            .expect("pull on empty must succeed");
        assert_eq!(r.pull_status, PullStatus::NoNewMsg);
        assert_eq!(r.next_begin_offset, correct_tags_offset(0));
        let r = c.pull(&mq, "*", 9999, 32).expect("illegal offset must map");
        assert_eq!(r.pull_status, PullStatus::OffsetIllegal);
        assert_eq!(r.next_begin_offset, r.min_offset, "OFFSET_ILLEGAL 纠偏到 min");
    }

    #[test]
    fn pull_validation_rejects_bad_args_and_stopped_consumer() {
        // Java pullSyncImpl.java:232-244 / pullAsyncImpl.java:473-488 校验。
        let broker = pull_test_broker("valid");
        let c = DefaultMQPullConsumer::new("G-valid", Arc::clone(&broker));
        let mq = pull_mq("T", 0);
        // 未启动即拉 → Err（Java isRunning）。
        assert!(c.pull(&mq, "*", 0, 32).is_err());
        assert!(c.fetch_subscribe_message_queues("T").is_err());
        c.update_topic_subscribe_info("T", vec![pull_mq("T", 0)]);
        c.start();
        assert!(c.pull(&mq, "*", -1, 32).is_err(), "offset < 0");
        assert!(c.pull(&mq, "*", 0, 0).is_err(), "maxNums <= 0");
        assert!(c
            .pull_async(
                mq.clone(),
                "*".to_string(),
                -1,
                32,
                Arc::new(NullCallback::default())
            )
            .is_err());
    }

    #[derive(Default)]
    struct NullCallback {
        ok: Mutex<Vec<PullResult>>,
        err: Mutex<Vec<String>>,
    }

    impl PullCallback for NullCallback {
        fn on_success(&self, pull_result: PullResult) {
            self.ok.lock().unwrap().push(pull_result);
        }

        fn on_exception(&self, err: String) {
            self.err.lock().unwrap().push(err);
        }
    }

    #[test]
    fn pull_async_callback_reports_success_and_failure() {
        // Java pullAsyncImpl.java:510-523 onSuccess/onException 分支。
        let broker = pull_test_broker("async");
        put_tagged(&broker, "T", 0, Some("TagA"), b"hi");
        let c = started_pull_consumer("G-async", Arc::clone(&broker));
        let mq = pull_mq("T", 0);

        let cb = Arc::new(NullCallback::default());
        let h = c
            .pull_async(mq.clone(), "*".to_string(), 0, 32, Arc::clone(&cb) as Arc<dyn PullCallback>)
            .expect("async dispatch must succeed");
        h.join().expect("async thread must finish");
        assert_eq!(cb.ok.lock().unwrap().len(), 1);
        assert_eq!(cb.ok.lock().unwrap()[0].pull_status, PullStatus::Found);
        assert!(cb.err.lock().unwrap().is_empty());

        // 内核 Err → onException（Java catch → pullCallback.onException）。
        c.set_pull_kernel(Arc::new(|_, _, _, _, _, _| Err("boom".to_string())));
        let cb2 = Arc::new(NullCallback::default());
        let h = c
            .pull_async_with_timeout(
                mq.clone(),
                "*".to_string(),
                0,
                32,
                Arc::clone(&cb2) as Arc<dyn PullCallback>,
                1000,
            )
            .expect("async dispatch must succeed");
        h.join().expect("async thread must finish");
        assert!(cb2.ok.lock().unwrap().is_empty());
        assert_eq!(cb2.err.lock().unwrap().as_slice(), ["boom".to_string()]);

        // selector 异步重载同样走回调。
        c.set_pull_kernel(in_process_pull_kernel(c.broker()));
        let cb3 = Arc::new(NullCallback::default());
        let h = c
            .pull_async_with_selector(
                mq.clone(),
                MessageSelector::by_tag("TagA"),
                0,
                32,
                Arc::clone(&cb3) as Arc<dyn PullCallback>,
            )
            .expect("selector async must dispatch");
        h.join().expect("async thread must finish");
        assert_eq!(cb3.ok.lock().unwrap()[0].msg_found_list.len(), 1);
        let cb4 = Arc::new(NullCallback::default());
        let h = c
            .pull_async_with_selector_timeout(
                mq,
                MessageSelector::by_tag("TagA"),
                0,
                32,
                Arc::clone(&cb4) as Arc<dyn PullCallback>,
                1000,
            )
            .expect("selector+timeout async must dispatch");
        h.join().expect("async thread must finish");
        assert_eq!(cb4.ok.lock().unwrap()[0].pull_status, PullStatus::Found);
    }

    #[test]
    fn pull_block_if_not_found_found_and_timeout_branches() {
        // Java pullBlockIfNotFound.java:529-545 BLOCK 语义。
        let broker = pull_test_broker("block");
        put_tagged(&broker, "T", 0, Some("TagA"), b"ready");
        let c = started_pull_consumer("G-block", Arc::clone(&broker));
        let mq = pull_mq("T", 0);

        // 有消息 → 立即 FOUND。
        let r = c
            .pull_block_if_not_found(&mq, "*", 0, 32)
            .expect("block pull must succeed");
        assert_eq!(r.pull_status, PullStatus::Found);

        // 空队列 → 长轮询到期后 NO_NEW_MSG（suspend 超时收敛为 60ms）。
        c.set_consumer_timeout_millis_when_suspend(60);
        let r = c
            .pull_block_if_not_found(&pull_mq("T", 1), "*", 0, 32)
            .expect("block pull on empty must return");
        assert_eq!(r.pull_status, PullStatus::NoNewMsg);

        // 异步 BLOCK：FOUND 经 onSuccess。
        let cb = Arc::new(NullCallback::default());
        let h = c
            .pull_block_if_not_found_async(
                mq,
                "*".to_string(),
                0,
                32,
                Arc::clone(&cb) as Arc<dyn PullCallback>,
            )
            .expect("block async must dispatch");
        h.join().expect("block async must finish");
        assert_eq!(cb.ok.lock().unwrap()[0].pull_status, PullStatus::Found);
    }

    /// 起 fake broker：UPDATE_CONSUMER_OFFSET 捕获 + SUCCESS；PULL_MESSAGE 按
    /// queueOffset 选回码（0 FOUND / 1 NOT_FOUND / 2 RETRY_IMMEDIATELY /
    /// 3 OFFSET_MOVED / 4 SYSTEM_ERROR），回包带 next/min/max。
    fn spawn_pull_status_broker(
        captured_offsets: Arc<Mutex<Vec<RemotingCommand>>>,
    ) -> String {
        let captured = Arc::clone(&captured_offsets);
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        server.register_processor(
            RequestCode::UpdateConsumerOffset,
            Arc::new(move |cmd: &RemotingCommand| {
                captured.lock().unwrap().push(cmd.clone());
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        );
        server.register_processor(
            RequestCode::PullMessage,
            Arc::new(move |cmd: &RemotingCommand| {
                let offset: i64 = cmd
                    .get_ext_field("queueOffset")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(-1);
                let code = match offset {
                    0 => ResponseCode::Success,
                    1 => ResponseCode::PullNotFound,
                    2 => ResponseCode::PullRetryImmediately,
                    3 => ResponseCode::PullOffsetMoved,
                    _ => ResponseCode::SystemError,
                };
                let mut resp = RemotingCommand::create_response(code, cmd.opaque);
                resp.set_ext_field("nextBeginOffset", "7");
                resp.set_ext_field("minOffset", "2");
                resp.set_ext_field("maxOffset", "9");
                resp
            }),
        );
        std::thread::spawn(move || {
            server.run();
        });
        addr
    }

    #[test]
    fn update_consume_offset_to_broker_oneway_and_sync_dual() {
        // Java DefaultMQPullConsumerImpl.java:569-572 isOneway 双道。
        let broker = pull_test_broker("dual");
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let addr = spawn_pull_status_broker(Arc::clone(&captured));
        let api = Arc::new(MQClientAPIImpl::new(&addr).expect("connect must succeed"));
        let c = started_pull_consumer("G-dual", Arc::clone(&broker));
        c.bind_broker_api(api);
        let mq = pull_mq("T", 0);

        // 内存更新 + 读回（Java updateConsumeOffset 直覆语义）。
        c.update_consume_offset(&mq, 41).expect("memory update");
        assert_eq!(c.fetch_consume_offset(&mq, false).expect("read back"), 41);

        // sync 道：SUCCESS 回包门禁 + 帧字段齐。
        c.update_consume_offset_to_broker(&mq, 42, false)
            .expect("sync update must succeed");
        // oneway 道：发后即返（服务端处理延迟，轮询等第二帧）。
        c.update_consume_offset_to_broker(&mq, 43, true)
            .expect("oneway update must succeed");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while captured.lock().unwrap().len() < 2 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 2, "sync + oneway 各一帧");
        for cmd in got.iter() {
            assert_eq!(cmd.code, RequestCode::UpdateConsumerOffset as i32);
            assert_eq!(cmd.get_ext_field("consumerGroup"), Some("G-dual"));
            assert_eq!(cmd.get_ext_field("topic"), Some("T"));
            assert_eq!(cmd.get_ext_field("queueId"), Some("0"));
        }
        assert_eq!(got[0].get_ext_field("commitOffset"), Some("42"));
        assert_eq!(got[1].get_ext_field("commitOffset"), Some("43"));
    }

    #[test]
    fn process_pull_response_status_mapping_all_branches() {
        // Java processPullResponse 回码映射（mq_client_api.rs:352-372）+
        // PullAPIWrapper 回调语义/纠偏：FOUND / NOT_FOUND→NO_NEW /
        // RETRY_IMMEDIATELY→NO_MATCHED / OFFSET_MOVED→OFFSET_ILLEGAL(+min 纠偏)。
        let broker = pull_test_broker("mapping");
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let addr = spawn_pull_status_broker(captured);
        let api = Arc::new(MQClientAPIImpl::new(&addr).expect("connect must succeed"));
        let c = started_pull_consumer("G-map", Arc::clone(&broker));
        c.bind_broker_api(api);
        let mq = pull_mq("T", 0);

        let r = c.pull(&mq, "*", 0, 32).expect("FOUND");
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(r.next_begin_offset, 7);
        assert!(r.msg_found_list.is_empty(), "空体 FOUND 无消息");

        let r = c.pull(&mq, "*", 1, 32).expect("NO_NEW");
        assert_eq!(r.pull_status, PullStatus::NoNewMsg);
        assert_eq!(r.next_begin_offset, correct_tags_offset(7));

        let r = c.pull(&mq, "*", 2, 32).expect("NO_MATCHED");
        assert_eq!(r.pull_status, PullStatus::NoMatchedMsg);
        assert_eq!(r.next_begin_offset, correct_tags_offset(7));

        let r = c.pull(&mq, "*", 3, 32).expect("OFFSET_ILLEGAL");
        assert_eq!(r.pull_status, PullStatus::OffsetIllegal);
        assert_eq!(r.next_begin_offset, 2, "OFFSET_ILLEGAL 纠偏到 min");
        assert_eq!(r.min_offset, 2);
        assert_eq!(r.max_offset, 9);

        // 未知码 → Err（Java throw MQBrokerException）。
        assert!(c.pull(&mq, "*", 4, 32).is_err());
    }

    #[test]
    fn process_pull_result_fills_transaction_id_for_prepared() {
        // Java `PullAPIWrapper.java:96-100`：TRANSACTION_PREPARED=true → transactionId=UNIQ_KEY。
        use crate::common::message::message_const as mc;
        use std::net::{Ipv4Addr, SocketAddrV4};
        let host = || SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let broker = pull_test_broker("txid");
        let c = started_pull_consumer("G-txid", broker);
        let sub = c.get_subscription("T").expect("copy subscription");
        let mut m = MessageExt::new("T", vec![1], host());
        m.message
            .put_property(mc::PROPERTY_TRANSACTION_PREPARED, "true");
        m.message.put_property(mc::PROPERTY_UNIQ_KEY, "UNIQ-1");
        let mut plain = MessageExt::new("T", vec![2], host());
        plain
            .message
            .put_property(mc::PROPERTY_UNIQ_KEY, "UNIQ-2");
        let res = PullResult {
            pull_status: PullStatus::Found,
            next_begin_offset: 1,
            min_offset: 0,
            max_offset: 2,
            msg_found_list: vec![m, plain],
        };
        let out = c
            .pull_wrapper()
            .process_pull_result(&pull_mq("T", 0), res, &sub);
        assert_eq!(
            out.msg_found_list[0].transaction_id.as_deref(),
            Some("UNIQ-1")
        );
        assert!(out.msg_found_list[1].transaction_id.is_none());
    }

    #[test]
    fn fetch_subscribe_listener_lifecycle_check_config() {
        // Java DefaultMQPullConsumer.java:289-312 + start/shutdown + checkConfig。
        let broker = pull_test_broker("life");
        let c = DefaultMQPullConsumer::new("G-life", Arc::clone(&broker));
        assert_eq!(c.service_state(), ServiceState::CreateJust);
        // Java DefaultMQPullConsumerImpl.java:398-406：未订阅 topic 的路由更新直接丢弃。
        c.update_topic_subscribe_info("T", vec![pull_mq("T", 0), pull_mq("T", 1)]);
        // 未启动 fetch 即 Err（Java isRunning）。
        // （上条 update 因无订阅被丢弃；订阅经 register+start 的 copySubscription 建立。）
        assert!(c.fetch_subscribe_message_queues("T").is_err());
        c.register_message_queue_listener("T", Arc::new(|_, _, _| {}));
        c.start();
        assert_eq!(c.service_state(), ServiceState::Running);
        // 订阅就绪后再写入路由快照（Java 语义：containsKey 守卫放行）。
        c.update_topic_subscribe_info("T", vec![pull_mq("T", 0), pull_mq("T", 1)]);
        let mqs = c
            .fetch_subscribe_message_queues("T")
            .expect("routing hit");
        assert_eq!(mqs.len(), 2);
        assert!(c.fetch_subscribe_message_queues("NOPE").is_err(), "无路由 Err");
        assert!(c
            .fetch_subscribe_message_queues("EMPTY")
            .is_err());

        // registerMessageQueueListener：topic 入 registerTopics + listener 生效。
        let fired = Arc::new(AtomicI64::new(0));
        let fired2 = Arc::clone(&fired);
        let listener: MessageQueueListener = Arc::new(move |topic, all, divided| {
            assert_eq!(topic, "T");
            fired2.fetch_add((all.len() + divided.len()) as i64, Ordering::SeqCst);
        });
        c.register_message_queue_listener("T", Arc::clone(&listener));
        assert!(c.register_topics().contains(&"T".to_string()));
        let l = c.message_queue_listener().expect("listener stored");
        let (all, divided) = (
            [pull_mq("T", 0)].into_iter().collect(),
            [pull_mq("T", 1)].into_iter().collect(),
        );
        l("T", &all, &divided);
        assert_eq!(fired.load(Ordering::SeqCst), 2);
        // copySubscription：start 时 registerTopics 已复制为 "*" 订阅。
        let c2 = DefaultMQPullConsumer::new("G-copy", Arc::clone(&broker));
        c2.update_topic_subscribe_info("T", vec![pull_mq("T", 0)]);
        c2.register_message_queue_listener("T", listener);
        c2.start();
        assert_eq!(c2.get_subscription("T").map(|s| s.sub_string), Some("*".to_string()));
        // start 前的 update 因当时无订阅被丢弃（Java containsKey 守卫）：路由表无 T。
        assert!(c2.fetch_subscribe_message_queues("T").is_err());
        // 订阅就绪后再 update 则放行。
        c2.update_topic_subscribe_info("T", vec![pull_mq("T", 0)]);
        assert_eq!(c2.fetch_subscribe_message_queues("T").unwrap().len(), 1);
        // 订阅自动补齐（subscriptionAutomatically.java:300-308）。
        c2.subscription_automatically("NEW");
        assert!(c2.get_subscription("NEW").is_some());

        // checkConfig：DEFAULT 组拒绝（MixAll.DEFAULT_CONSUMER_GROUP）。
        let bad = DefaultMQPullConsumer::new("DEFAULT_CONSUMER", Arc::clone(&broker));
        assert!(bad.start_checked().is_err());
        assert_eq!(bad.service_state(), ServiceState::CreateJust);
        // suspend/timeout 倒挂拒绝。
        let bad2 = DefaultMQPullConsumer::new("G-bad2", Arc::clone(&broker));
        bad2.set_consumer_timeout_millis_when_suspend(1000);
        bad2.set_broker_suspend_max_time_millis(2000);
        assert!(bad2.start_checked().is_err());
        // 重复 start 拒绝（Java serviceState 非 CREATE_JUST 抛错）。
        assert!(c.start_checked().is_err());
        // 超时 accessors + unit/model 开关。
        assert_eq!(c.broker_suspend_max_time_millis(), 20_000);
        assert_eq!(c.consumer_timeout_millis_when_suspend(), 30_000);
        assert_eq!(c.consumer_pull_timeout_millis(), 10_000);
        c.set_consumer_pull_timeout_millis(5000);
        assert_eq!(c.consumer_pull_timeout_millis(), 5000);
        c.set_unit_mode(true);
        assert!(c.is_unit_mode());
        assert!(c.pull_wrapper().is_unit_mode());
        c.set_message_model_clustering(false);
        assert!(!c.is_clustering());
        // shutdown 落 SHUTDOWN_ALREADY。
        c.shutdown();
        assert_eq!(c.service_state(), ServiceState::ShutdownAlready);
        assert!(c.pull(&pull_mq("T", 0), "*", 0, 32).is_err());
    }

    #[test]
    fn pull_api_wrapper_tag_refilter_and_suggest_table() {
        // Java PullAPIWrapper.java:70-126 processPullResult + 选路表。
        let wrapper = PullAPIWrapper::new("G-w", false);
        assert_eq!(wrapper.consumer_group(), "G-w");
        let mq = pull_mq("T", 0);
        // 默认 MASTER_ID（MixAll.MASTER_ID = 0）。
        assert_eq!(wrapper.recalculate_pull_from_which_node(&mq), 0);
        assert!(!wrapper.is_connect_broker_by_user());
        wrapper.set_connect_broker_by_user(true);
        wrapper.set_default_broker_id(7);
        assert_eq!(wrapper.get_default_broker_id(), 7);
        assert_eq!(wrapper.recalculate_pull_from_which_node(&mq), 7);
        wrapper.set_connect_broker_by_user(false);

        // Ext suggest 更新选路表（updatePullFromWhichNode.java:118-126）。
        let ext = PullResultExt::from_pull_result(
            PullResult {
                pull_status: PullStatus::Found,
                next_begin_offset: 5,
                min_offset: 0,
                max_offset: 9,
                msg_found_list: vec![],
            },
            3,
        );
        assert_eq!(ext.pull_status(), PullStatus::Found);
        assert_eq!(ext.next_begin_offset(), 5);
        assert_eq!(ext.min_offset(), 0);
        assert_eq!(ext.max_offset(), 9);
        assert!(ext.msg_found_list().is_empty());
        let sub = build_subscription_data("T", "*");
        let out = wrapper.process_pull_result_ext(&mq, ext, &sub);
        assert_eq!(out.pull_status, PullStatus::Found);
        assert_eq!(wrapper.recalculate_pull_from_which_node(&mq), 3);

        // FOUND + TAG 二次过滤（PullAPIWrapper.java:80-89）。
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut keep = MessageExt::new("T", b"k".to_vec(), host);
        keep.message.set_tags("TagA");
        let mut drop_ = MessageExt::new("T", b"d".to_vec(), host);
        drop_.message.set_tags("TagB");
        let mixed = PullResult {
            pull_status: PullStatus::Found,
            next_begin_offset: 2,
            min_offset: 0,
            max_offset: 2,
            msg_found_list: vec![keep, drop_],
        };
        let sub_a = build_subscription_data("T", "TagA");
        let out = wrapper.process_pull_result(&mq, mixed, &sub_a);
        assert_eq!(out.msg_found_list.len(), 1);
        assert_eq!(
            out.msg_found_list[0].message.get_tags().map(String::as_str),
            Some("TagA")
        );
    }

    #[test]
    fn message_selector_constructors_match_java() {
        // Java MessageSelector.java: bySql/byTag。
        let sql = MessageSelector::by_sql("a > 5");
        assert_eq!(sql.expression_type(), "SQL92");
        assert_eq!(sql.expression(), "a > 5");
        let tag = MessageSelector::by_tag("TagA || TagB");
        assert_eq!(tag.expression_type(), "TAG");
        assert_eq!(tag.expression(), "TagA || TagB");
        let sub = build_subscription_data_with_selector("T", &sql);
        assert_eq!(sub.expression_type, "SQL92");
        assert_eq!(sub.sub_string, "a > 5");
        // 空表达式退化为全订阅。
        let empty = build_subscription_data_with_selector("T", &MessageSelector::by_sql(""));
        assert_eq!(empty.sub_string, "*");
        assert_eq!(empty.expression_type, "TAG");
        let star = build_subscription_data("T", "");
        assert_eq!(star.sub_string, "*");
    }
}

#[cfg(test)]
mod d1_consumer_tests {
    use super::*;
    use crate::client::rebalance::AllocateAveragelyByCircle;
    use crate::common::message::MessageDecoder;
    use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
    use crate::remoting::net::{ProcessorFn, RemotingServer};
    use crate::store::commit_log::MessageStoreConfig;

    fn d1_broker(suffix: &str) -> Arc<crate::broker::in_process::InProcessBroker> {
        let mut dir = std::env::temp_dir();
        dir.push(format!("rmq-d1c-{}-{}", std::process::id(), suffix));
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

    fn d1_mq(topic: &str, queue_id: i32) -> MessageQueue {
        MessageQueue {
            topic: topic.to_string(),
            broker_name: "broker-a".to_string(),
            queue_id,
        }
    }

    fn d1_put(
        broker: &Arc<crate::broker::in_process::InProcessBroker>,
        topic: &str,
        queue_id: i32,
        body: &[u8],
    ) {
        let mut m = Message::new(topic, None, None, body.to_vec());
        broker.put_message(&mut m, queue_id).unwrap();
    }

    fn d1_push(group: &str, broker: Arc<crate::broker::in_process::InProcessBroker>) -> DefaultMQPushConsumer {
        DefaultMQPushConsumer::new(group, broker)
    }

    fn d1_pull_started(
        group: &str,
        broker: Arc<crate::broker::in_process::InProcessBroker>,
        topic: &str,
    ) -> DefaultMQPullConsumer {
        let c = DefaultMQPullConsumer::new(group, broker);
        c.register_message_queue_listener(topic, Arc::new(|_, _, _| {}));
        c.start();
        c.update_topic_subscribe_info(topic, vec![d1_mq(topic, 0)]);
        c
    }

    fn d1_ext(topic: &str, queue_id: i32, commit_offset: i64, body: &[u8]) -> MessageExt {
        let host: std::net::SocketAddrV4 = "127.0.0.1:10911".parse().unwrap();
        let mut e = MessageExt::new(topic, body.to_vec(), host);
        e.queue_id = queue_id;
        e.commit_log_offset = commit_offset;
        e.store_host = host;
        e.msg_id = "7F00000100002A9F0000000000000001".to_string();
        e
    }

    fn ok_resp(cmd: &RemotingCommand) -> RemotingCommand {
        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
    }

    fn spawn_admin_fake(
        handlers: Vec<(RequestCode, ProcessorFn)>,
    ) -> (String, Arc<Mutex<Vec<RemotingCommand>>>) {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        for (code, h) in handlers {
            let cloned = Arc::clone(&captured);
            server.register_processor(
                code,
                Arc::new(move |cmd: &RemotingCommand| {
                    cloned.lock().unwrap().push(cmd.clone());
                    h(cmd)
                }),
            );
        }
        std::thread::spawn(move || {
            server.run();
        });
        (addr, captured)
    }

    fn ext_str(cmd: &RemotingCommand, key: &str, val: &str) -> RemotingCommand {
        let mut r = ok_resp(cmd);
        r.set_ext_field(key, val);
        r
    }

    /// D1 timestamp codec: format/parse roundtrip, leap day, rejections.
    #[test]
    fn d1_consume_timestamp_codec() {
        assert_eq!(format_consume_timestamp(0), "19700101000000");
        assert_eq!(parse_consume_timestamp("19700101000000"), Some(0));
        assert_eq!(parse_consume_timestamp("20240229120000").unwrap(), {
            let back = format_consume_timestamp(parse_consume_timestamp("20240229120000").unwrap());
            assert_eq!(back, "20240229120000");
            parse_consume_timestamp("20240229120000").unwrap()
        });
        assert_eq!(parse_consume_timestamp("20230229120000"), None);
        assert_eq!(parse_consume_timestamp("20240102150405").unwrap(), {
            let v = days_from_civil(2024, 1, 2) * 86_400_000 + 15 * 3_600_000 + 4 * 60_000 + 5 * 1000;
            assert_eq!(parse_consume_timestamp("20240102150405"), Some(v));
            v
        });
        for bad in ["", "2024010215040", "202401021504050", "2024abcd150405", "20241301120000", "20240101246000"] {
            assert_eq!(parse_consume_timestamp(bad), None, "input: {}", bad);
        }
    }

    /// D1 push strategy: default Averagely, setter swaps to ByCircle; rebalance honors it.
    #[test]
    fn d1_push_allocate_strategy() {
        let broker = d1_broker("strat");
        let p = d1_push("G-strat", Arc::clone(&broker));
        for q in 0..4 {
            d1_put(&broker, "T", q, b"x");
        }
        p.subscribe("T", "*");
        p.update_topic_subscribe_info_when_subscription_changed(
            "T",
            (0..4).map(|q| d1_mq("T", q)).collect(),
        );
        let mut cids = HashMap::new();
        cids.insert("T".to_string(), vec!["c0".to_string(), "c1".to_string()]);
        let got: Vec<i32> = p
            .do_rebalance("c0", &cids)
            .iter()
            .map(|r| r.mq.queue_id)
            .collect();
        assert_eq!(got, vec![0, 1], "Averagely 4q/2c: c0 takes [0,1]");
        p.set_allocate_message_queue_strategy(Arc::new(AllocateAveragelyByCircle));
        // incremental rebalance only dispatches newly added queues ([2]; [0] already
        // owned), and drops queues no longer allocated ([1]).
        let got2: Vec<i32> = p
            .do_rebalance("c0", &cids)
            .iter()
            .map(|r| r.mq.queue_id)
            .collect();
        assert_eq!(got2, vec![2]);
        let mut bal: Vec<i32> = p
            .fetch_message_queues_in_balance("T")
            .iter()
            .map(|m| m.queue_id)
            .collect();
        bal.sort();
        assert_eq!(bal, vec![0,2], "ByCircle 4q/2c: c0 owns [0,2]");
        let _ = std::fs::remove_dir_all(broker.message_store.config.store_path_root_dir.clone());
    }

    /// D1 push knobs: maxReconsume default -1, timestamp default ~now-30min, bad ts rejects start.
    #[test]
    fn d1_push_reconsume_and_timestamp() {
        let broker = d1_broker("knob");
        let p = d1_push("G-knob", Arc::clone(&broker));
        assert_eq!(p.get_max_reconsume_times(), -1);
        p.set_max_reconsume_times(7);
        assert_eq!(p.get_max_reconsume_times(), 7);
        let ts = p.get_consume_timestamp();
        let parsed = parse_consume_timestamp(&ts).expect("default timestamp parses");
        let now = crate::client::process_queue::now_millis();
        assert!(
            (now - 30 * 60 * 1000 - parsed).abs() < 120_000,
            "default ts {} not ~now-30min",
            ts
        );
        p.set_consume_timestamp("20240102150405");
        assert_eq!(p.get_consume_timestamp(), "20240102150405");
        let bad = d1_push("G-knob-bad", Arc::clone(&broker));
        bad.set_consume_timestamp("not-a-timestamp");
        let e = bad.start_checked().unwrap_err();
        assert!(e.contains("consumeTimestamp is invalid"), "actual: {}", e);
        let _ = std::fs::remove_dir_all(broker.message_store.config.store_path_root_dir.clone());
    }

    /// D1 push subscription map + listener accessors.
    #[test]
    fn d1_push_subscription_and_listeners() {
        let broker = d1_broker("sub");
        let p = d1_push("G-sub", Arc::clone(&broker));
        assert!(p.message_listener().is_none());
        assert!(p.message_listener_orderly().is_none());
        p.subscribe("T", "TagA || TagB");
        p.subscribe_with_type("S", "a > 1", "SQL92");
        let map = p.get_subscription_map();
        assert_eq!(map.get("T").map(String::as_str), Some("TagA || TagB"));
        assert_eq!(map.get("S").map(String::as_str), Some("a > 1"));
        p.register_message_listener(Box::new(|_| {}));
        assert!(p.message_listener().is_some());
        p.register_message_listener_orderly(Arc::new(|_| ConsumeOrderlyStatus::Success));
        assert!(p.message_listener_orderly().is_some());
        let _ = std::fs::remove_dir_all(broker.message_store.config.store_path_root_dir.clone());
    }

    /// D1 push sendMessageBack: in-process fallback re-puts to %RETRY%; broker error also falls back.
    #[test]
    fn d1_push_send_message_back_fallback() {
        let broker = d1_broker("back");
        let p = d1_push("G-back", Arc::clone(&broker));
        let mut msg = d1_ext("T", 0, 9, b"hi");
        msg.reconsume_times = 2;
        p.send_message_back(&msg, 3).expect("fallback ok");
        let got = broker.get_message("%RETRY%G-back", 0, 0, 32);
        assert_eq!(got.pull_status, PullStatus::Found);
        assert_eq!(got.msg_found_list.len(), 1);
        let back = &got.msg_found_list[0];
        assert_eq!(back.message.topic, "%RETRY%G-back");
        assert_eq!(
            back.message.properties.get("RETRY_TOPIC").map(String::as_str),
            Some("T")
        );
        assert_eq!(
            back.message.properties.get("RECONSUME_TIME").map(String::as_str),
            Some("3")
        );
        // broker-error path still lands in retry topic.
        let (addr, _) = spawn_admin_fake(vec![(
            RequestCode::ConsumerSendMsgBack,
            Arc::new(|cmd: &RemotingCommand| {
                RemotingCommand::create_response(ResponseCode::SystemError, cmd.opaque)
            }),
        )]);
        p.bind_client_api(Arc::new(MQClientAPIImpl::new(&addr).expect("connect")));
        let msg2 = d1_ext("T", 0, 10, b"hi2");
        p.send_message_back_with_broker(&msg2, 3, Some("broker-a"))
            .expect("error falls back to retry put");
        let got2 = broker.get_message("%RETRY%G-back", 0, 1, 32);
        assert_eq!(got2.pull_status, PullStatus::Found);
        assert_eq!(got2.msg_found_list.len(), 1);
        let _ = std::fs::remove_dir_all(broker.message_store.config.store_path_root_dir.clone());
    }

    /// D1 push balance + status + resetOffsetByTimestamp.
    #[test]
    fn d1_push_balance_status_reset() {
        let broker = d1_broker("bal");
        let p = d1_push("G-bal", Arc::clone(&broker));
        d1_put(&broker, "T", 0, b"a");
        d1_put(&broker, "T", 0, b"b");
        p.subscribe("T", "*");
        p.update_topic_subscribe_info_when_subscription_changed("T", vec![d1_mq("T", 0)]);
        let mut cids = HashMap::new();
        cids.insert("T".to_string(), vec!["c0".to_string()]);
        p.do_rebalance("c0", &cids);
        let bal = p.fetch_message_queues_in_balance("T");
        assert_eq!(bal, vec![d1_mq("T", 0)]);
        assert!(p.fetch_message_queues_in_balance("OTHER").is_empty());
        let st = p.get_consumer_status("T");
        assert_eq!(st.len(), 1);
        assert_eq!(st.get(&d1_mq("T", 0)), Some(&-1));
        assert!(!p.is_paused());
        p.reset_offset_by_timestamp(0).expect("reset ok");
        assert!(!p.is_paused(), "resume restores pause flag");
        let st2 = p.get_consumer_status("T");
        assert_eq!(st2.get(&d1_mq("T", 0)), Some(&2), "in-process search falls back to max");
        assert!(p.fetch_message_queues_in_balance("T").is_empty(), "owned queues dropped");
        let _ = std::fs::remove_dir_all(broker.message_store.config.store_path_root_dir.clone());
    }

    /// D1 push admin: in-process fallbacks + bound-api mapping.
    #[test]
    fn d1_push_admin_paths() {
        let broker = d1_broker("adm");
        let p = d1_push("G-adm", Arc::clone(&broker));
        d1_put(&broker, "T", 0, b"a");
        let mq = d1_mq("T", 0);
        assert_eq!(p.max_offset(&mq).expect("max"), 1);
        assert_eq!(p.min_offset(&mq).expect("min"), 0);
        assert_eq!(p.search_offset(&mq, 0).expect("search"), 1);
        assert!(p.earliest_msg_store_time(&mq).is_err());
        assert!(p.view_message("ZZ").is_err());
        assert!(p.view_message_by_topic("T", "not-an-id").is_err());
        assert!(p.query_message("T", "k", 1, 0, 1).is_err());
        assert!(p.fetch_consume_stats(None).is_err());

        let (addr, captured) = spawn_admin_fake(vec![
            (RequestCode::SearchOffsetByTimestamp, Arc::new(|cmd: &RemotingCommand| ext_str(cmd, "offset", "42"))),
            (RequestCode::GetMaxOffset, Arc::new(|cmd: &RemotingCommand| ext_str(cmd, "offset", "77"))),
            (RequestCode::GetMinOffset, Arc::new(|cmd: &RemotingCommand| ext_str(cmd, "offset", "7"))),
            (
                RequestCode::GetEarliestMsgStoretime,
                Arc::new(|cmd: &RemotingCommand| ext_str(cmd, "timestamp", "123456")),
            ),
            (
                RequestCode::ViewMessageById,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.body = Some(b"junk-not-a-message".to_vec());
                    r
                })),
            (
                RequestCode::QueryMessage,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = RemotingCommand::create_response(ResponseCode::TopicNotExist, cmd.opaque);
                    r.remark = Some("nope".to_string());
                    r
                })),
            (
                RequestCode::GetConsumeStats,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.body = Some(br#"{"offsetTable":{}}"#.to_vec());
                    r
                })),
        ]);
        p.bind_client_api(Arc::new(MQClientAPIImpl::new(&addr).expect("connect")));
        assert_eq!(p.search_offset(&mq, 9).expect("search"), 42);
        assert_eq!(p.max_offset(&mq).expect("max"), 77);
        assert_eq!(p.min_offset(&mq).expect("min"), 7);
        assert_eq!(p.earliest_msg_store_time(&mq).expect("earliest"), 123456);
        assert!(p.view_message("ZZ").is_err(), "junk body must not decode");
        let good_id = MessageDecoder::create_message_id(&"127.0.0.1:10911".parse().unwrap(), 9);
        assert!(p.view_message(&good_id).is_err());
        let view_reqs: Vec<_> = captured
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.code == RequestCode::ViewMessageById as i32)
            .cloned()
            .collect();
        assert_eq!(view_reqs.len(), 1);
        assert_eq!(view_reqs[0].get_ext_field("offset"), Some("9"));
        assert!(p.view_message_by_topic("T", &good_id).is_err());
        assert!(p.query_message("T", "k", 1, 0, 1).unwrap_err().contains("nope"));
        let stats = p.fetch_consume_stats(Some("T")).expect("stats");
        assert_eq!(stats, br#"{"offsetTable":{}}"#.to_vec());
        let got = captured.lock().unwrap();
        let search = got.iter().find(|c| c.code == RequestCode::SearchOffsetByTimestamp as i32).expect("search frame");
        assert_eq!(search.get_ext_field("topic"), Some("T"));
        assert_eq!(search.get_ext_field("timestamp"), Some("9"));
        let _ = std::fs::remove_dir_all(broker.message_store.config.store_path_root_dir.clone());
    }

    /// D1 pull: setRegisterTopics, offset store get/set, strategy, maxReconsume.
    #[test]
    fn d1_pull_registers_offsets_strategy_reconsume() {
        let broker = d1_broker("pull1");
        let mut c = DefaultMQPullConsumer::new("G-p1", Arc::clone(&broker));
        c.set_register_topics(["A".to_string(), "B".to_string()].into_iter().collect());
        let mut topics = c.register_topics();
        topics.sort();
        assert_eq!(topics, vec!["A".to_string(), "B".to_string()]);
        c.offset_store().update_offset("G-p1", "T", 0, 5);
        assert_eq!(c.offset_store().read_offset("G-p1", "T", 0), 5);
        c.set_offset_store(OffsetStore::new());
        assert_eq!(c.offset_store().read_offset("G-p1", "T", 0), -1);
        assert_eq!(c.get_max_reconsume_times(), 16);
        c.set_max_reconsume_times(3);
        assert_eq!(c.get_max_reconsume_times(), 3);
        let mqs: Vec<MessageQueue> = (0..4).map(|q| d1_mq("T", q)).collect();
        let got = c.get_allocate_message_queue_strategy().allocate("c0", &mqs, &["c0".to_string(), "c1".to_string()]);
        assert_eq!(got, mqs[0..2].to_vec());
        c.set_allocate_message_queue_strategy(Arc::new(AllocateAveragelyByCircle));
        let got2 = c.get_allocate_message_queue_strategy().allocate("c0", &mqs, &["c0".to_string(), "c1".to_string()]);
        assert_eq!(got2, vec![mqs[0].clone(), mqs[2].clone()]);
        let _ = std::fs::remove_dir_all(broker.message_store.config.store_path_root_dir.clone());
    }

    /// D1 pull sendMessageBack: fallback + group override over bound api.
    #[test]
    fn d1_pull_send_message_back() {
        let broker = d1_broker("pull2");
        let c = d1_pull_started("G-p2", Arc::clone(&broker), "T");
        let msg = d1_ext("T", 0, 4, b"back");
        c.send_message_back(&msg, 1).expect("fallback ok");
        let got = broker.get_message("%RETRY%G-p2", 0, 0, 32);
        assert_eq!(got.pull_status, PullStatus::Found);
        assert_eq!(
            got.msg_found_list[0].message.properties.get("RETRY_TOPIC").map(String::as_str),
            Some("T")
        );
        assert_eq!(c.get_max_reconsume_times(), 16);

        let (addr, captured) = spawn_admin_fake(vec![(
            RequestCode::ConsumerSendMsgBack,
            Arc::new(|cmd: &RemotingCommand| ok_resp(cmd)),
        )]);
        c.bind_broker_api(Arc::new(MQClientAPIImpl::new(&addr).expect("connect")));
        let mut msg2 = d1_ext("T", 0, 5, b"back2");
        c.send_message_back_with_group(&mut msg2, 2, None, Some("OVERRIDE"))
            .expect("bound api ok");
        let frames = captured.lock().unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].get_ext_field("group"), Some("OVERRIDE"));
        assert_eq!(frames[0].get_ext_field("delayLevel"), Some("2"));
        assert_eq!(frames[0].get_ext_field("maxReconsumeTimes"), Some("16"));
        let _ = std::fs::remove_dir_all(broker.message_store.config.store_path_root_dir.clone());
    }

    /// D1 pull admin read ops + status + stats.
    #[test]
    fn d1_pull_admin_status_stats() {
        let broker = d1_broker("pull3");
        let c = d1_pull_started("G-p3", Arc::clone(&broker), "T");
        d1_put(&broker, "T", 0, b"a");
        let mq = d1_mq("T", 0);
        assert_eq!(c.max_offset(&mq).expect("max"), 1);
        assert_eq!(c.min_offset(&mq).expect("min"), 0);
        assert_eq!(c.search_offset(&mq, 0).expect("search"), 1);
        assert!(c.earliest_msg_store_time(&mq).is_err());
        assert!(c.view_message("ZZ").is_err());
        assert!(c.view_message_by_topic("T", "bogus").is_err());
        assert!(c.query_message("T", "k", 1, 0, 1).is_err());
        assert!(c.fetch_consume_stats(None).is_err());
        c.update_consume_offset(&mq, 9).expect("update");
        let st = c.get_consumer_status("T");
        assert_eq!(st.get(&mq), Some(&9));

        let (addr, _) = spawn_admin_fake(vec![
            (RequestCode::SearchOffsetByTimestamp, Arc::new(|cmd: &RemotingCommand| ext_str(cmd, "offset", "42"))),
            (RequestCode::GetMaxOffset, Arc::new(|cmd: &RemotingCommand| ext_str(cmd, "offset", "77"))),
            (RequestCode::GetMinOffset, Arc::new(|cmd: &RemotingCommand| ext_str(cmd, "offset", "7"))),
            (
                RequestCode::GetEarliestMsgStoretime,
                Arc::new(|cmd: &RemotingCommand| ext_str(cmd, "timestamp", "123456")),
            ),
            (
                RequestCode::ViewMessageById,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.body = Some(b"junk-not-a-message".to_vec());
                    r
                })),
            (
                RequestCode::QueryMessage,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = RemotingCommand::create_response(ResponseCode::TopicNotExist, cmd.opaque);
                    r.remark = Some("gone".to_string());
                    r
                })),
            (
                RequestCode::GetConsumeStats,
                Arc::new(|cmd: &RemotingCommand| {
                    let mut r = ok_resp(cmd);
                    r.body = Some(br#"{"offsetTable":{"T@0":1}}"#.to_vec());
                    r
                })),
        ]);
        c.bind_broker_api(Arc::new(MQClientAPIImpl::new(&addr).expect("connect")));
        assert_eq!(c.search_offset(&mq, 9).expect("search"), 42);
        assert_eq!(c.max_offset(&mq).expect("max"), 77);
        assert_eq!(c.min_offset(&mq).expect("min"), 7);
        assert_eq!(c.earliest_msg_store_time(&mq).expect("earliest"), 123456);
        let good_id = MessageDecoder::create_message_id(&"127.0.0.1:10911".parse().unwrap(), 9);
        assert!(c.view_message(&good_id).is_err(), "junk body must not decode");
        assert!(c.view_message_by_topic("T", &good_id).is_err());
        assert!(c.query_message("T", "k", 1, 0, 1).unwrap_err().contains("gone"));
        let stats = c.fetch_consume_stats(None).expect("stats");
        assert_eq!(stats, br#"{"offsetTable":{"T@0":1}}"#.to_vec());
        let _ = std::fs::remove_dir_all(broker.message_store.config.store_path_root_dir.clone());
    }
}

// ---------------------------------------------------------------------------
// Wave D2 —— pull schedule / file offset store（port items 1-4 的前半）
// ---------------------------------------------------------------------------
//
// - `TopicMessageQueueChangeListener` ↔
//   `client/.../consumer/TopicMessageQueueChangeListener.java:28`
//   （`onChanged(topic, messageQueues)`；`Set` 收敛为 `BTreeSet`）。
// - `AssignedMessageQueue`（+ 私有 `AssignedQueueState` 即 Java 私有内部类
//   `MessageQueueState`）↔
//   `client/.../impl/consumer/AssignedMessageQueue.java` 全文
//   （tag `rocketmq-all-4.9.2`；本树读到的行号：构造/:32-38，
//   `messageQueues`/:40，`isPaused`/:42-48，`pause/resume`/:50-64，
//   `getProcessQueue`/:66-71，`getPullOffset`/:73-78，
//   `updatePullOffset`/:80-88，`getConsumerOffset`/:90-95，
//   `updateConsumeOffset`/:97-102，`setSeekOffset`/:104-109，
//   `getSeekOffset`/:111-116，`updateAssignedMessageQueue(topic, ...)`/全量
//   重载/:118-159，`addAssignedMessageQueue`/:160-172（私有），
//   `removeAssignedMessageQueue`/:174-186，
//   `getAssignedMessageQueues`/:188-190，内部类 `MessageQueueState`/:192-260）。
// - `PullTaskCallback` ↔ `client/.../consumer/PullTaskCallback.java:28`
//   （`doPullTask(mq, context)`）；`PullTaskContext` ↔
//   `client/.../consumer/PullTaskContext.java` 全文（初值 `delay 200`）。
// - `MQPullConsumerScheduleService`（+ `PullTask` 即 `PullTaskImpl`）↔
//   `client/.../consumer/MQPullConsumerScheduleService.java` 全文
//   （tag `rocketmq-all-4.9.2`；`putTask`:64-84，`start`:86-99，
//   `registerPullTaskCallback`:101-104，`shutdown`:106-112，
//   `MessageQueueListenerImpl`:120-134，`PullTaskImpl.run`:170-216）。
// - `OffsetSerializeWrapper` ↔
//   `client/.../consumer/store/OffsetSerializeWrapper.java` 全文
//   （`offsetTable` + getter/setter，见 Java:24-38；fastjson 编解码由
//   `to_json`/`from_json` 的 std-only JSON 数组形态替代，见偏差）。
// - `LocalFileOffsetStore` ↔
//   `client/.../consumer/store/LocalFileOffsetStore.java` 全文
//   （tag `rocketmq-all-4.9.2`；`load`:62-76，`updateOffset`:78-94，
//   `readOffset`:96-130，`persistAll`:132-153，`persist`:155-156 空实现，
//   `removeOffset`:159-161 空实现，`updateConsumeOffsetToBroker`:164-168
//   空实现，`cloneOffsetTable`:170-181，`readLocalOffset`:183-204，
//   `readLocalOffsetBak`:206-228）。
//
// 偏差汇总（本节）：
// - `ScheduledThreadPoolExecutor` 不移植：`putTask` 只建表（Java 则
//   `schedule(command, 0, MS)`），`run_pull_tasks` 由调用方周期驱动，
//   返回 `(mq, delay)` 供调用方按最小延迟 pacing（`PullTaskImpl.run`
//   的 `schedule(this, delay)` 语义的调用方投影）。
// - `registerPullTaskCallback` 不做 `NamespaceUtil.wrapNamespace`
//  （本树无命名空间），亦不触碰 `DefaultMQPullConsumer` 自身的
//   `messageQueueListener`（Java 传 `null` 占位；本树 listener 字段
//   `Option` 非空才覆盖——等价空操作）。Java `start` 内的
//   `setMessageQueueListener(MessageQueueListenerImpl)` 接线收敛为调用方
//   配方：`inner.register_message_queue_listener(topic, Arc::new(move |t, a, d|
//   svc.message_queue_changed(t, a, d)))`（`svc: Arc<...>`），或直接以
//   `do_rebalance` 产物调用 `message_queue_changed`。
// - fastjson 不移植：`OffsetSerializeWrapper` 落盘形态为
//   `{"offsetTable":[{"topic","brokerName","queueId","offset"}]}`；
//   `MixAll.string2File` 的 tmp→bak→rename 三段式由
//   `write_string_to_file_like_mixall` 复刻
//   （`MixAll.java:139-155`：父目录建链、写 `file.tmp`、旧文读出写 `.bak`、
//   删原文件、rename；任一步 IO 失败即 `Err`，Java 则抛 `IOException`）。
// - `AssignedMessageQueue.setRebalanceImpl` 的表共享不移植：新增 state 配全新
//   `ProcessQueue`（Java `rebalanceImpl == null` 分支同形）；`updatePullOffset`
//   的引用同一性（Java `!=`）收敛为 `Arc::ptr_eq`。

/// Java: `org.apache.rocketmq.client.consumer.TopicMessageQueueChangeListener`
/// （`client/.../consumer/TopicMessageQueueChangeListener.java:28`：
/// `onChanged(topic, messageQueues)`；`Set` 收敛为 `BTreeSet`）。
pub type TopicMessageQueueChangeListener =
    Arc<dyn Fn(&str, &BTreeSet<MessageQueue>) + Send + Sync>;

/// Java: `AssignedMessageQueue` 私有内部类 `MessageQueueState`
/// （`AssignedMessageQueue.java:192-260`：`messageQueue/processQueue` +
/// `paused/pullOffset/consumeOffset/seekOffset`，初值 `false/-1/-1/-1`）。
#[derive(Debug)]
struct AssignedQueueState {
    /// Java: `processQueue`（`updatePullOffset` 的引用同一性守卫对象）。
    process_queue: Arc<ProcessQueue>,
    /// Java: `paused`。
    paused: AtomicBool,
    /// Java: `pullOffset`（初值 -1）。
    pull_offset: AtomicI64,
    /// Java: `consumeOffset`（初值 -1）。
    consume_offset: AtomicI64,
    /// Java: `seekOffset`（初值 -1）。
    seek_offset: AtomicI64,
}

impl AssignedQueueState {
    /// Java: `new MessageQueueState(mq, processQueue)`（初值 `false/-1/-1/-1`）。
    fn new(process_queue: Arc<ProcessQueue>) -> Self {
        Self {
            process_queue,
            paused: AtomicBool::new(false),
            pull_offset: AtomicI64::new(-1),
            consume_offset: AtomicI64::new(-1),
            seek_offset: AtomicI64::new(-1),
        }
    }
}

/// Java: `org.apache.rocketmq.client.impl.consumer.AssignedMessageQueue`
/// （`client/.../impl/consumer/AssignedMessageQueue.java` 全文；行号见节头）。
#[derive(Debug, Default)]
pub struct AssignedMessageQueue {
    /// Java: `assignedMessageQueueState`（`ConcurrentHashMap` 收敛为 `Mutex`）。
    states: Mutex<BTreeMap<MessageQueue, Arc<AssignedQueueState>>>,
}

impl AssignedMessageQueue {
    /// Java: 隐式无参构造（`AssignedMessageQueue.java:32-34`）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `AssignedMessageQueue(Collection)`（`updateAssignedMessageQueues`
    /// 全量重载；本树 `BTreeSet` 形态）。
    pub fn new_with(mqs: &BTreeSet<MessageQueue>) -> Self {
        let q = Self::new();
        q.update_assigned_full(mqs);
        q
    }

    /// Java: `messageQueues()`（`AssignedMessageQueue.java:40`）。
    pub fn message_queues(&self) -> BTreeSet<MessageQueue> {
        self.states.lock().unwrap().keys().cloned().collect()
    }

    /// Java: `getAssignedMessageQueues()`（`AssignedMessageQueue.java:188-190`，
    /// 与 `messageQueues()` 同形）。
    pub fn assigned_message_queues(&self) -> BTreeSet<MessageQueue> {
        self.message_queues()
    }

    /// Java: `isPaused(mq)`（`AssignedMessageQueue.java:42-48`；缺席即 `true`）。
    pub fn is_paused(&self, mq: &MessageQueue) -> bool {
        self.states
            .lock()
            .unwrap()
            .get(mq)
            .map(|s| s.paused.load(Ordering::SeqCst))
            .unwrap_or(true)
    }

    /// Java: `pause(Collection)`（`AssignedMessageQueue.java:50-56`；缺席跳过）。
    pub fn pause(&self, mqs: &BTreeSet<MessageQueue>) {
        let states = self.states.lock().unwrap();
        for mq in mqs {
            if let Some(s) = states.get(mq) {
                s.paused.store(true, Ordering::SeqCst);
            }
        }
    }

    /// Java: `resume(Collection)`（`AssignedMessageQueue.java:58-64`；缺席跳过）。
    pub fn resume(&self, mqs: &BTreeSet<MessageQueue>) {
        let states = self.states.lock().unwrap();
        for mq in mqs {
            if let Some(s) = states.get(mq) {
                s.paused.store(false, Ordering::SeqCst);
            }
        }
    }

    /// Java: `getProcessQueue(mq)`（`AssignedMessageQueue.java:66-71`；
    /// 缺席 `None`，Java 为 `null`）。
    pub fn get_process_queue(&self, mq: &MessageQueue) -> Option<Arc<ProcessQueue>> {
        self.states
            .lock()
            .unwrap()
            .get(mq)
            .map(|s| Arc::clone(&s.process_queue))
    }

    /// Java: `getPullOffset(mq)`（`AssignedMessageQueue.java:73-78`；缺席 -1）。
    pub fn get_pull_offset(&self, mq: &MessageQueue) -> i64 {
        self.states
            .lock()
            .unwrap()
            .get(mq)
            .map(|s| s.pull_offset.load(Ordering::SeqCst))
            .unwrap_or(-1)
    }

    /// Java: `updatePullOffset(mq, offset, processQueue)`
    /// （`AssignedMessageQueue.java:80-88`：state 缺席直接返回；
    /// `messageQueueState.getProcessQueue() != processQueue`（引用同一性）
    /// 即返回——此处收敛为 `Arc::ptr_eq`；否则 `setPullOffset`）。
    pub fn update_pull_offset(
        &self,
        mq: &MessageQueue,
        offset: i64,
        process_queue: &Arc<ProcessQueue>,
    ) {
        if let Some(s) = self.states.lock().unwrap().get(mq) {
            if !Arc::ptr_eq(&s.process_queue, process_queue) {
                return;
            }
            s.pull_offset.store(offset, Ordering::SeqCst);
        }
    }

    /// Java: `getConsumerOffset(mq)`（`AssignedMessageQueue.java:90-95`；缺席 -1）。
    pub fn get_consume_offset(&self, mq: &MessageQueue) -> i64 {
        self.states
            .lock()
            .unwrap()
            .get(mq)
            .map(|s| s.consume_offset.load(Ordering::SeqCst))
            .unwrap_or(-1)
    }

    /// Java: `updateConsumeOffset(mq, offset)`（`AssignedMessageQueue.java:97-102`）。
    pub fn update_consume_offset(&self, mq: &MessageQueue, offset: i64) {
        if let Some(s) = self.states.lock().unwrap().get(mq) {
            s.consume_offset.store(offset, Ordering::SeqCst);
        }
    }

    /// Java: `setSeekOffset(mq, offset)`（`AssignedMessageQueue.java:104-109`）。
    pub fn set_seek_offset(&self, mq: &MessageQueue, offset: i64) {
        if let Some(s) = self.states.lock().unwrap().get(mq) {
            s.seek_offset.store(offset, Ordering::SeqCst);
        }
    }

    /// Java: `getSeekOffset(mq)`（`AssignedMessageQueue.java:111-116`；缺席 -1）。
    pub fn get_seek_offset(&self, mq: &MessageQueue) -> i64 {
        self.states
            .lock()
            .unwrap()
            .get(mq)
            .map(|s| s.seek_offset.load(Ordering::SeqCst))
            .unwrap_or(-1)
    }

    /// Java: `updateAssignedMessageQueue(topic, assigned)`
    /// （`AssignedMessageQueue.java:118-133`）：同 topic 缺席项先
    /// `getProcessQueue().setDropped(true)` 再摘除（`if let` 守卫，
    /// Java 直接解引用），随后 `addAssignedMessageQueue` 补齐。
    pub fn update_assigned_for_topic(&self, topic: &str, assigned: &BTreeSet<MessageQueue>) {
        {
            let mut states = self.states.lock().unwrap();
            let stale: Vec<MessageQueue> = states
                .keys()
                .filter(|mq| mq.topic == topic && !assigned.contains(*mq))
                .cloned()
                .collect();
            for mq in &stale {
                if let Some(s) = states.get(mq) {
                    s.process_queue.set_dropped(true);
                }
                states.remove(mq);
            }
            for mq in assigned {
                states
                    .entry(mq.clone())
                    .or_insert_with(|| Arc::new(AssignedQueueState::new(Arc::new(ProcessQueue::new()))));
            }
        }
    }

    /// Java: `updateAssignedMessageQueue(assigned)` 全量重载
    /// （`AssignedMessageQueue.java:135-159`）：无 topic 过滤，其余同上。
    pub fn update_assigned_full(&self, assigned: &BTreeSet<MessageQueue>) {
        let mut states = self.states.lock().unwrap();
        let stale: Vec<MessageQueue> = states
            .keys()
            .filter(|mq| !assigned.contains(*mq))
            .cloned()
            .collect();
        for mq in &stale {
            if let Some(s) = states.get(mq) {
                s.process_queue.set_dropped(true);
            }
            states.remove(mq);
        }
        for mq in assigned {
            states
                .entry(mq.clone())
                .or_insert_with(|| Arc::new(AssignedQueueState::new(Arc::new(ProcessQueue::new()))));
        }
    }

    /// Java: `removeAssignedMessageQueue(topic)`
    /// （`AssignedMessageQueue.java:174-186`；无 `setDropped`，直接摘除）。
    pub fn remove_assigned_for_topic(&self, topic: &str) {
        self.states
            .lock()
            .unwrap()
            .retain(|mq, _| mq.topic != topic);
    }
}

// ---------------------------------------------------------------------------
// MQPullConsumerScheduleService —— caller-driven 调度
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.consumer.PullTaskContext`
/// （`client/.../consumer/PullTaskContext.java` 全文：`pullNextDelayTimeMillis`
/// 初值 200 + `pullConsumer` + getter/setter）。
pub struct PullTaskContext {
    /// Java: `pullNextDelayTimeMillis`（初值 200）。
    pull_next_delay_time_millis: AtomicI32,
    /// Java: `pullConsumer`（`MQPullConsumer`；`run` 前由 service 注入，
    /// 独立构造时为 `None`，Java 为 `null`）。
    pull_consumer: Mutex<Option<Arc<DefaultMQPullConsumer>>>,
}

impl Default for PullTaskContext {
    /// Java 隐式构造同形（delay 初值 200，非 0）。
    fn default() -> Self {
        Self::new()
    }
}

impl PullTaskContext {
    /// Java: 隐式无参构造（`delay = 200`，consumer 待注入）。
    pub fn new() -> Self {
        Self {
            pull_next_delay_time_millis: AtomicI32::new(200),
            pull_consumer: Mutex::new(None),
        }
    }

    /// Java: `getPullNextDelayTimeMillis`。
    pub fn pull_next_delay_time_millis(&self) -> i32 {
        self.pull_next_delay_time_millis.load(Ordering::SeqCst)
    }

    /// Java: `setPullNextDelayTimeMillis`。
    pub fn set_pull_next_delay_time_millis(&self, v: i32) {
        self.pull_next_delay_time_millis.store(v, Ordering::SeqCst);
    }

    /// Java: `getPullConsumer`（独立构造未注入时 `None`）。
    pub fn pull_consumer(&self) -> Option<Arc<DefaultMQPullConsumer>> {
        self.pull_consumer.lock().unwrap().clone()
    }

    /// Java: `setPullConsumer`。
    pub fn set_pull_consumer(&self, consumer: Arc<DefaultMQPullConsumer>) {
        *self.pull_consumer.lock().unwrap() = Some(consumer);
    }
}

/// Java: `org.apache.rocketmq.client.consumer.PullTaskCallback`
/// （`client/.../consumer/PullTaskCallback.java:28`：
/// `doPullTask(mq, context)`）。
pub trait PullTaskCallback: Send + Sync {
    /// Java: `doPullTask(MessageQueue, PullTaskContext)`。
    fn do_pull_task(&self, mq: &MessageQueue, ctx: &PullTaskContext);
}

/// Java: `MQPullConsumerScheduleService.PullTaskImpl`
/// （`MQPullConsumerScheduleService.java:160-216`：`messageQueue` +
/// `cancelled` + `run`；`run` 体收敛为
/// `MQPullConsumerScheduleService::run_pull_tasks`，见该方法注释）。
#[derive(Debug)]
pub struct PullTask {
    /// Java: `messageQueue`。
    message_queue: MessageQueue,
    /// Java: `cancelled`。
    cancelled: AtomicBool,
}

impl PullTask {
    /// Java: `PullTaskImpl(mq)`。
    pub fn new(mq: MessageQueue) -> Self {
        Self {
            message_queue: mq,
            cancelled: AtomicBool::new(false),
        }
    }

    /// Java: `getMessageQueue`。
    pub fn message_queue(&self) -> &MessageQueue {
        &self.message_queue
    }

    /// Java: `isCancelled`（`PullTaskImpl` 无显式 getter，`run` 内直读字段；
    /// 此处显式暴露供调用方驱动）。
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    /// Java: `setCancelled`。
    pub fn set_cancelled(&self, cancelled: bool) {
        self.cancelled.store(cancelled, Ordering::SeqCst);
    }
}

/// Java: `org.apache.rocketmq.client.consumer.MQPullConsumerScheduleService`
/// （`client/.../consumer/MQPullConsumerScheduleService.java` 全文；
/// 关键行号见节头）。
///
/// 单进程形态：`ScheduledThreadPoolExecutor` 不建（`pullThreadNums` 仅保留为
/// 配置量）；`putTask` 只建表，`run_pull_tasks` 由调用方周期驱动并返回
/// `(mq, delay)` 供 pacing（`PullTaskImpl.run` 末尾
/// `schedule(this, delay)` 的调用方投影）。
pub struct MQPullConsumerScheduleService {
    /// Java: `defaultMQPullConsumer`（构造即建，`setMessageModel(CLUSTERING)`）。
    inner: Arc<DefaultMQPullConsumer>,
    /// Java: `callbackTable`（`topic → PullTaskCallback`；无命名空间包装）。
    callback_table: Mutex<HashMap<String, Arc<dyn PullTaskCallback>>>,
    /// Java: `taskTable`。
    task_table: Mutex<BTreeMap<MessageQueue, PullTask>>,
    /// Java: `pullThreadNums`（初值 20；无执行器，仅配置）。
    pull_thread_nums: AtomicI32,
    /// Java: （service 自身无状态机；std-only 显式持有，`start/shutdown` 推进）。
    service_state: Mutex<ServiceState>,
}

impl MQPullConsumerScheduleService {
    /// Java: `MQPullConsumerScheduleService(consumerGroup)`
    /// （`MQPullConsumerScheduleService.java:40-43`；`RPCHook` 重载无
    /// remoting 形态，不移植）+ `setMessageModel(CLUSTERING)`。
    /// `broker` 为进程内直连目标（内建 `DefaultMQPullConsumer` 用）。
    pub fn new(
        consumer_group: &str,
        broker: Arc<crate::broker::in_process::InProcessBroker>,
    ) -> Self {
        let inner = Arc::new(DefaultMQPullConsumer::new(consumer_group, broker));
        inner.set_message_model_clustering(true);
        Self {
            inner,
            callback_table: Mutex::new(HashMap::new()),
            task_table: Mutex::new(BTreeMap::new()),
            pull_thread_nums: AtomicI32::new(20),
            service_state: Mutex::new(ServiceState::CreateJust),
        }
    }

    /// Java: `getDefaultMQPullConsumer`。
    pub fn default_mq_pull_consumer(&self) -> &Arc<DefaultMQPullConsumer> {
        &self.inner
    }

    /// 当前服务状态。
    pub fn service_state(&self) -> ServiceState {
        *self.service_state.lock().unwrap()
    }

    /// Java: `putTask(topic, mqNewSet)`（`MQPullConsumerScheduleService.java:64-84`）：
    /// 同 topic 缺席项 `setCancelled(true)` 后摘除；新增项建表（未取消态）。
    /// 偏差：Java 随后 `schedule(command, 0, MS)` 立刻执行；此处只建表，
    /// 执行由 `run_pull_tasks` 驱动。
    pub fn put_task(&self, topic: &str, mq_new: &BTreeSet<MessageQueue>) {
        let mut tasks = self.task_table.lock().unwrap();
        let stale: Vec<MessageQueue> = tasks
            .keys()
            .filter(|mq| mq.topic == topic && !mq_new.contains(*mq))
            .cloned()
            .collect();
        for mq in &stale {
            if let Some(t) = tasks.get(mq) {
                t.set_cancelled(true);
            }
            tasks.remove(mq);
        }
        for mq in mq_new {
            tasks.entry(mq.clone()).or_insert_with(|| PullTask::new(mq.clone()));
        }
    }

    /// Java: `MessageQueueListenerImpl.messageQueueChanged`
    /// （`MQPullConsumerScheduleService.java:120-134`）：
    /// BROADCASTING → `putTask(topic, mqAll)`，CLUSTERING → `putTask(topic, mqDivided)`。
    pub fn message_queue_changed(
        &self,
        topic: &str,
        mq_all: &BTreeSet<MessageQueue>,
        mq_divided: &BTreeSet<MessageQueue>,
    ) {
        if self.inner.is_clustering() {
            self.put_task(topic, mq_divided);
        } else {
            self.put_task(topic, mq_all);
        }
    }

    /// Java: `registerPullTaskCallback(topic, callback)`
    /// （`MQPullConsumerScheduleService.java:101-104`）：直存（无
    /// `NamespaceUtil.wrapNamespace`，本树无命名空间）。
    pub fn register_pull_task_callback(
        &self,
        topic: &str,
        callback: Arc<dyn PullTaskCallback>,
    ) {
        self.callback_table
            .lock()
            .unwrap()
            .insert(topic.to_string(), callback);
    }

    /// Java: `getCallbackTable` 快照（测试/观测用；Java 直接暴露 map）。
    pub fn has_callback(&self, topic: &str) -> bool {
        self.callback_table.lock().unwrap().contains_key(topic)
    }

    /// Java: `PullTaskImpl.run`（`MQPullConsumerScheduleService.java:170-216`）
    /// 的调用方驱动形态：遍历任务快照逐个执行一次。
    ///
    /// 单任务语义（与 Java `run` 同序）：
    /// - 已取消 → 摘除并跳过（Java 记 warn 后结束；调用方投影为惰性回收，
    ///   `putTask` 的 `containsKey` 守卫不受影响——重建即新任务）；
    /// - 无 callback → 跳过并保留（Java 记 warn 后结束，任务留表——同形）；
    /// - 有 callback → 组装 `PullTaskContext`（delay 200 + 注入 consumer）后
    ///   `doPullTask`（panic 经 `catch_unwind` 吞掉并记错，delay 置 1000，
    ///   对齐 Java `catch (Throwable)` + `setPullNextDelayTimeMillis(1000)`）；
    /// - 执行后取消 → 跳过（Java 记 warn，不重调度——同形）。
    ///
    /// 返回成功执行的 `(mq, 下次延迟毫秒)` 列表（Java `schedule(this, delay)` 的
    /// 可观测投影；调用方可按最小延迟 pacing 下一轮驱动）。
    pub fn run_pull_tasks(&self) -> Vec<(MessageQueue, i32)> {
        let mqs: Vec<MessageQueue> = self
            .task_table
            .lock()
            .unwrap()
            .values()
            .map(|t| t.message_queue().clone())
            .collect();
        let mut done = Vec::new();
        for mq in &mqs {
            let task_cancelled = self
                .task_table
                .lock()
                .unwrap()
                .get(mq)
                .map(|t| t.is_cancelled())
                .unwrap_or(true);
            if task_cancelled {
                self.task_table.lock().unwrap().remove(mq);
                continue;
            }
            let callback = self
                .callback_table
                .lock()
                .unwrap()
                .get(&mq.topic)
                .cloned();
            let Some(callback) = callback else {
                eprintln!("Pull Task Callback not exist, {}", mq.topic);
                continue;
            };
            let ctx = PullTaskContext::new();
            ctx.set_pull_consumer(Arc::clone(&self.inner));
            let outcome = catch_unwind(AssertUnwindSafe(|| callback.do_pull_task(mq, &ctx)));
            if outcome.is_err() {
                ctx.set_pull_next_delay_time_millis(1000);
                eprintln!("doPullTask Exception, {}", mq.topic);
            }
            let cancelled_after = self
                .task_table
                .lock()
                .unwrap()
                .get(mq)
                .map(|t| t.is_cancelled())
                .unwrap_or(true);
            if cancelled_after {
                eprintln!("The Pull Task is cancelled after doPullTask, {:?}", mq);
                continue;
            }
            done.push((mq.clone(), ctx.pull_next_delay_time_millis()));
        }
        done
    }

    /// 任务表规模（观测口；Java 无，测试用）。
    pub fn task_count(&self) -> usize {
        self.task_table.lock().unwrap().len()
    }

    /// Java `taskTable` 侧观测：任务是否存在且已取消（缺席 `None`）。
    pub fn is_task_cancelled(&self, mq: &MessageQueue) -> Option<bool> {
        self.task_table
            .lock()
            .unwrap()
            .get(mq)
            .map(|t| t.is_cancelled())
    }

    /// Java: `start()`（`MQPullConsumerScheduleService.java:86-99`）：
    /// 建执行器（此处省略，无执行器）+ `inner.start()`（失败即 `Err`，
    /// Java 抛 `MQClientException`）。重复 start 即 `Err`。
    pub fn start(&self) -> Result<(), String> {
        let mut state = self.service_state.lock().unwrap();
        if *state != ServiceState::CreateJust {
            return Err(format!(
                "The schedule service state not OK, maybe started once, {:?}",
                *state
            ));
        }
        self.inner.start_checked()?;
        *state = ServiceState::Running;
        Ok(())
    }

    /// Java: `shutdown()`（`MQPullConsumerScheduleService.java:106-112`）：
    /// 停执行器（此处为取消全部任务并清表）+ `inner.shutdown()`。
    pub fn shutdown(&self) {
        {
            let mut tasks = self.task_table.lock().unwrap();
            for t in tasks.values() {
                t.set_cancelled(true);
            }
            tasks.clear();
        }
        self.inner.shutdown();
        *self.service_state.lock().unwrap() = ServiceState::ShutdownAlready;
    }

    /// Java: `getPullThreadNums`。
    pub fn pull_thread_nums(&self) -> i32 {
        self.pull_thread_nums.load(Ordering::SeqCst)
    }

    /// Java: `setPullThreadNums`（无执行器，仅存值）。
    pub fn set_pull_thread_nums(&self, v: i32) {
        self.pull_thread_nums.store(v, Ordering::SeqCst);
    }

    /// Java: `getMessageModel`（透传 inner）。
    pub fn is_clustering(&self) -> bool {
        self.inner.is_clustering()
    }

    /// Java: `setMessageModel`（透传 inner）。
    pub fn set_message_model_clustering(&self, clustering: bool) {
        self.inner.set_message_model_clustering(clustering);
    }
}

// ---------------------------------------------------------------------------
// OffsetSerializeWrapper / LocalFileOffsetStore —— std-only JSON 文件位点
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.consumer.store.OffsetSerializeWrapper`
/// （`client/.../consumer/store/OffsetSerializeWrapper.java` 全文：
/// `offsetTable` + getter/setter，见 Java:24-38）。
///
/// 偏差：fastjson（`RemotingSerializable.toJson/fromJson`）不移植；落盘形态为
/// std-only JSON 数组
/// `{"offsetTable":[{"topic","brokerName","queueId","offset"}]}`，
/// 键序即 `BTreeMap` 序（确定性输出，单测可断言）。
#[derive(Debug, Clone, Default)]
pub struct OffsetSerializeWrapper {
    /// Java: `offsetTable`（`MessageQueue → AtomicLong` 收敛为 `i64`）。
    offset_table: BTreeMap<MessageQueue, i64>,
}

impl OffsetSerializeWrapper {
    /// 空 wrapper（Java 隐式无参构造同形）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `getOffsetTable` 快照。
    pub fn offset_table(&self) -> &BTreeMap<MessageQueue, i64> {
        &self.offset_table
    }

    /// Java: `setOffsetTable`。
    pub fn set_offset_table(&mut self, table: BTreeMap<MessageQueue, i64>) {
        self.offset_table = table;
    }

    /// 单条写入（`persistAll` 组装用；Java 经 `getOffsetTable().put` 同形）。
    pub fn insert(&mut self, mq: MessageQueue, offset: i64) {
        self.offset_table.insert(mq, offset);
    }

    /// std-only 序列化（fastjson `toJson` 的确定性替代，见节头偏差）。
    pub fn to_json(&self) -> String {
        let mut out = String::from("{\"offsetTable\":[");
        for (i, (mq, offset)) in self.offset_table.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"topic\":\"{}\",\"brokerName\":\"{}\",\"queueId\":{},\"offset\":{}}}",
                json_escape(&mq.topic),
                json_escape(&mq.broker_name),
                mq.queue_id,
                offset
            ));
        }
        out.push_str("]}");
        out
    }

    /// std-only 反序列化（fastjson `fromJson` 的替代；未知键容忍跳过，
    /// 缺失 `offsetTable` 即空表；畸形输入 `Err`）。
    pub fn from_json(s: &str) -> Result<Self, String> {
        let mut p = JsonCursor { b: s.as_bytes(), pos: 0 };
        p.skip_ws();
        p.expect(b'{')?;
        let mut table = BTreeMap::new();
        p.skip_ws();
        if p.peek() == Some(b'}') {
            p.pos += 1;
            p.skip_ws();
            p.end()?;
            return Ok(Self { offset_table: table });
        }
        loop {
            p.skip_ws();
            let key = p.parse_string()?;
            p.skip_ws();
            p.expect(b':')?;
            p.skip_ws();
            if key == "offsetTable" {
                p.expect(b'[')?;
                p.skip_ws();
                if p.peek() == Some(b']') {
                    p.pos += 1;
                } else {
                    loop {
                        p.skip_ws();
                        let (mq, offset) = p.parse_offset_entry()?;
                        table.insert(mq, offset);
                        p.skip_ws();
                        match p.peek() {
                            Some(b',') => {
                                p.pos += 1;
                            }
                            Some(b']') => {
                                p.pos += 1;
                                break;
                            }
                            _ => return Err("offsetTable: expected ',' or ']'".to_string()),
                        }
                    }
                }
            } else {
                p.skip_value()?;
            }
            p.skip_ws();
            match p.peek() {
                Some(b',') => {
                    p.pos += 1;
                }
                Some(b'}') => {
                    p.pos += 1;
                    break;
                }
                _ => return Err("object: expected ',' or '}'".to_string()),
            }
        }
        p.skip_ws();
        p.end()?;
        Ok(Self { offset_table: table })
    }
}

/// JSON 字符串转义（`to_json` 用；`"`/`\`/控制字符全覆盖）。
fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0C}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// `from_json` 的游标解析器（对象/数组/字符串/整数/字面量子集）。
struct JsonCursor<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> JsonCursor<'a> {
    fn peek(&self) -> Option<u8> {
        self.b.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.pos += 1;
        }
    }

    fn end(&self) -> Result<(), String> {
        if self.pos == self.b.len() {
            Ok(())
        } else {
            Err("trailing characters after JSON value".to_string())
        }
    }

    fn expect(&mut self, c: u8) -> Result<(), String> {
        if self.peek() == Some(c) {
            self.pos += 1;
            Ok(())
        } else {
            Err(format!("expected '{}'", c as char))
        }
    }

    fn parse_string(&mut self) -> Result<String, String> {
        self.expect(b'"')?;
        let mut out = String::new();
        loop {
            let c = self.peek().ok_or_else(|| "unterminated string".to_string())?;
            self.pos += 1;
            match c {
                b'"' => return Ok(out),
                b'\\' => {
                    let e = self.peek().ok_or_else(|| "unterminated escape".to_string())?;
                    self.pos += 1;
                    match e {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{08}'),
                        b'f' => out.push('\u{0C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            if self.pos + 4 > self.b.len() {
                                return Err("bad \\u escape".to_string());
                            }
                            let hex = std::str::from_utf8(&self.b[self.pos..self.pos + 4])
                                .map_err(|_| "bad \\u escape".to_string())?;
                            let cp = u32::from_str_radix(hex, 16)
                                .map_err(|_| "bad \\u escape".to_string())?;
                            out.push(char::from_u32(cp).ok_or_else(|| "bad \\u escape".to_string())?);
                            self.pos += 4;
                        }
                        _ => return Err("bad escape".to_string()),
                    }
                }
                _ => {
                    // UTF-8 多字节：按字节取剩余连续段解码（输入即 &str，无效字节不出现）。
                    let start = self.pos - 1;
                    let mut end = start + 1;
                    while end < self.b.len()
                        && self.b[end] >= 0x80
                        && !matches!(self.b[end], 0x22 | 0x5C)
                    {
                        end += 1;
                    }
                    // ASCII 控制字符必须转义（JSON 严格性）。
                    if c < 0x20 {
                        return Err("unescaped control character".to_string());
                    }
                    out.push_str(
                        std::str::from_utf8(&self.b[start..end])
                            .map_err(|_| "invalid utf-8".to_string())?,
                    );
                    self.pos = end;
                }
            }
        }
    }

    fn parse_i64(&mut self) -> Result<i64, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let digits = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        if self.pos == digits {
            return Err("expected number".to_string());
        }
        std::str::from_utf8(&self.b[start..self.pos])
            .map_err(|_| "bad number".to_string())?
            .parse::<i64>()
            .map_err(|_| "bad number".to_string())
    }

    fn skip_value(&mut self) -> Result<(), String> {
        match self.peek() {
            Some(b'"') => {
                self.parse_string()?;
                Ok(())
            }
            Some(b'{') => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_ws();
                    self.parse_string()?;
                    self.skip_ws();
                    self.expect(b':')?;
                    self.skip_ws();
                    self.skip_value()?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => {
                            self.pos += 1;
                        }
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err("object: expected ',' or '}'".to_string()),
                    }
                }
            }
            Some(b'[') => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_ws();
                    self.skip_value()?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => {
                            self.pos += 1;
                        }
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err("array: expected ',' or ']'".to_string()),
                    }
                }
            }
            Some(b't') => self.literal("true"),
            Some(b'f') => self.literal("false"),
            Some(b'n') => self.literal("null"),
            Some(b'-') | Some(b'0'..=b'9') => {
                self.parse_i64()?;
                Ok(())
            }
            _ => Err("unexpected value".to_string()),
        }
    }

    fn literal(&mut self, word: &str) -> Result<(), String> {
        if self.b.len() >= self.pos + word.len() && &self.b[self.pos..self.pos + word.len()] == word.as_bytes() {
            self.pos += word.len();
            Ok(())
        } else {
            Err(format!("expected {}", word))
        }
    }

    fn parse_offset_entry(&mut self) -> Result<(MessageQueue, i64), String> {
        self.expect(b'{')?;
        let mut topic: Option<String> = None;
        let mut broker_name: Option<String> = None;
        let mut queue_id: Option<i64> = None;
        let mut offset: Option<i64> = None;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Err("empty offset entry".to_string());
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            self.skip_ws();
            self.expect(b':')?;
            self.skip_ws();
            match key.as_str() {
                "topic" => topic = Some(self.parse_string()?),
                "brokerName" => broker_name = Some(self.parse_string()?),
                "queueId" => queue_id = Some(self.parse_i64()?),
                "offset" => offset = Some(self.parse_i64()?),
                _ => self.skip_value()?,
            }
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err("entry: expected ',' or '}'".to_string()),
            }
        }
        let queue_id = queue_id.ok_or_else(|| "entry missing queueId".to_string())?;
        Ok((
            MessageQueue {
                topic: topic.ok_or_else(|| "entry missing topic".to_string())?,
                broker_name: broker_name.ok_or_else(|| "entry missing brokerName".to_string())?,
                queue_id: i32::try_from(queue_id)
                    .map_err(|_| "queueId out of range".to_string())?,
            },
            offset.ok_or_else(|| "entry missing offset".to_string())?,
        ))
    }
}

/// Java: `MixAll.string2File(str, fileName)`（`MixAll.java:139-155`）的三段式：
/// 父目录建链 → 写 `fileName.tmp` → 旧文读出写 `.bak`（缺席跳过）→ 删原文件
/// （结果忽略，Java 同形）→ `tmp` rename 到原位。任一步 IO 失败即 `Err`。
fn write_string_to_file_like_mixall(content: &str, path: &std::path::Path) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create dir {:?} failed: {}", parent, e))?;
        }
    }
    let tmp = std::path::PathBuf::from(format!("{}.tmp", path.display()));
    let bak = std::path::PathBuf::from(format!("{}.bak", path.display()));
    std::fs::write(&tmp, content).map_err(|e| format!("write {:?} failed: {}", tmp, e))?;
    match std::fs::read_to_string(path) {
        Ok(prev) => {
            std::fs::write(&bak, prev).map_err(|e| format!("write {:?} failed: {}", bak, e))?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("read {:?} failed: {}", path, e)),
    }
    let _ = std::fs::remove_file(path);
    std::fs::rename(&tmp, path).map_err(|e| format!("rename {:?} failed: {}", tmp, e))?;
    Ok(())
}

/// Java: `org.apache.rocketmq.client.consumer.store.LocalFileOffsetStore`
/// （`client/.../consumer/store/LocalFileOffsetStore.java` 全文；行号见节头）。
///
/// 本地文件位点：内存表 + `offsets.json`（`readOffset` 的 `READ_FROM_STORE`
/// 分支每次重读文件并回填内存，与 Java 同形）。
pub struct LocalFileOffsetStore {
    /// Java: `groupName`。
    group: String,
    /// Java: `storePath`（`LOCAL_OFFSET_STORE_DIR/clientId/group/offsets.json`；
    /// `clientId` 概念本树无，路径由调用方经 `default_store_path` 组装，见偏差）。
    store_path: std::path::PathBuf,
    /// Java: `offsetTable`（`MessageQueue → AtomicLong` 收敛为 `Mutex` + `i64`）。
    offset_table: Mutex<BTreeMap<MessageQueue, i64>>,
}

impl LocalFileOffsetStore {
    /// Java: `LOCAL_OFFSET_STORE_DIR`（`LocalFileOffsetStore.java:42-44`：
    /// 系统属性 `rocketmq.client.localOffsetStoreDir`，缺省
    /// `user.home/.rocketmq_offsets`）的 std-only 缺省：
    /// 系统临时目录 `rocketmq_offsets/<group>/offsets.json`
    /// （`clientId` 层级省略，见节头偏差）。
    pub fn default_store_path(group: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        p.push("rocketmq_offsets");
        p.push(group);
        p.push("offsets.json");
        p
    }

    /// Java: `LocalFileOffsetStore(factory, groupName)`（`LocalFileOffsetStore.java:52-58`；
    /// `mQClientFactory` 仅用于 `storePath` 的 `clientId`，此处路径直给）。
    pub fn new(group: &str, store_path: &std::path::Path) -> Self {
        Self {
            group: group.to_string(),
            store_path: store_path.to_path_buf(),
            offset_table: Mutex::new(BTreeMap::new()),
        }
    }

    /// Java: `getGroupName` 形态（`groupName` 字段观测口）。
    pub fn group(&self) -> &str {
        &self.group
    }

    /// Java: `storePath` 观测口（测试断言落盘位置用；Java 无 getter）。
    pub fn store_path(&self) -> &std::path::Path {
        &self.store_path
    }

    /// Java: `load()`（`LocalFileOffsetStore.java:62-76`）：读本地文件后
    /// `putAll` 进内存（bak 损坏即 `Err`，Java 抛 `MQClientException`；
    /// 主备皆无即空操作）。
    pub fn load(&self) -> Result<(), String> {
        if let Some(wrapper) = self.read_local_offset()? {
            self.offset_table
                .lock()
                .unwrap()
                .extend(wrapper.offset_table.iter().map(|(k, v)| (k.clone(), *v)));
        }
        Ok(())
    }

    /// Java: `updateOffset(mq, offset, increaseOnly)`
    /// （`LocalFileOffsetStore.java:78-94`；`mq` 非空守卫——Rust 无 null，
    /// 不可达分支省略；`increaseOnly` 走 `compareAndIncreaseOnly`）。
    pub fn update_offset(&self, mq: &MessageQueue, offset: i64, increase_only: bool) {
        let mut table = self.offset_table.lock().unwrap();
        let entry = table.entry(mq.clone()).or_insert(offset);
        if increase_only {
            if offset > *entry {
                *entry = offset;
            }
        } else {
            *entry = offset;
        }
    }

    /// Java: `readOffset(mq, type)`（`LocalFileOffsetStore.java:96-130`）：
    /// 内存命中直返；`READ_FROM_MEMORY` 未命中返 -1；
    /// `READ_FROM_STORE`（及 `MEMORY_FIRST_THEN_STORE` 未命中）重读文件，
    /// 成功回填内存（`updateOffset(..., false)`），读文件异常返 -1。
    pub fn read_offset(&self, mq: &MessageQueue, read_type: ReadOffsetType) -> i64 {
        if read_type != ReadOffsetType::ReadFromStore {
            if let Some(v) = self.offset_table.lock().unwrap().get(mq) {
                return *v;
            }
            if read_type == ReadOffsetType::ReadFromMemory {
                return -1;
            }
        }
        match self.read_local_offset() {
            Ok(Some(wrapper)) => {
                if let Some(v) = wrapper.offset_table.get(mq) {
                    self.update_offset(mq, *v, false);
                    return *v;
                }
                -1
            }
            Ok(None) => -1,
            Err(_) => -1,
        }
    }

    /// Java: `persistAll(mqs)`（`LocalFileOffsetStore.java:132-153`）：
    /// 空集直接返回；内存表 ∩ `mqs` 组装 wrapper 后 `string2File`
    /// （IO 异常记错不抛，Java `log.error` 同形——此处收敛为静默 `Ok`，
    /// 见偏差注记；调用方可经 `persist_all_strict` 拿 `Err`）。
    pub fn persist_all(&self, mqs: &BTreeSet<MessageQueue>) {
        let _ = self.persist_all_strict(mqs);
    }

    /// `persistAll` 的可观测形态（IO 失败返回 `Err`；单测断言用）。
    pub fn persist_all_strict(&self, mqs: &BTreeSet<MessageQueue>) -> Result<(), String> {
        if mqs.is_empty() {
            return Ok(());
        }
        let table = self.offset_table.lock().unwrap();
        let mut wrapper = OffsetSerializeWrapper::new();
        for (mq, offset) in table.iter() {
            if mqs.contains(mq) {
                wrapper.insert(mq.clone(), *offset);
            }
        }
        drop(table);
        write_string_to_file_like_mixall(&wrapper.to_json(), &self.store_path)
    }

    /// Java: `persist(mq)`（`LocalFileOffsetStore.java:155-156`）：空实现。
    pub fn persist(&self, _mq: &MessageQueue) {}

    /// Java: `removeOffset(mq)`（`LocalFileOffsetStore.java:159-161`）：空实现。
    pub fn remove_offset(&self, _mq: &MessageQueue) {}

    /// Java: `updateConsumeOffsetToBroker(mq, offset, isOneway)`
    /// （`LocalFileOffsetStore.java:164-168`）：空实现（`Ok`）。
    pub fn update_consume_offset_to_broker(
        &self,
        _mq: &MessageQueue,
        _offset: i64,
        _is_oneway: bool,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Java: `cloneOffsetTable(topic)`（`LocalFileOffsetStore.java:170-181`；
    /// `UtilAll.isBlank(topic)`（null/空/空白）即全量，否则按 topic 过滤）。
    pub fn clone_offset_table(&self, topic: Option<&str>) -> BTreeMap<MessageQueue, i64> {
        let blank = topic.map(|t| t.trim().is_empty()).unwrap_or(true);
        self.offset_table
            .lock()
            .unwrap()
            .iter()
            .filter(|(mq, _)| blank || Some(mq.topic.as_str()) == topic)
            .map(|(mq, v)| (mq.clone(), *v))
            .collect()
    }

    /// Java: `readLocalOffset()`（`LocalFileOffsetStore.java:183-204`）：
    /// 主文件读失败记 warn 后走 `.bak`；主文件内容空走 `.bak`；
    /// 解析失败记 warn 后走 `.bak`。
    fn read_local_offset(&self) -> Result<Option<OffsetSerializeWrapper>, String> {
        let content = match std::fs::read_to_string(&self.store_path) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("Load local offset store file exception: {}", e);
                return self.read_local_offset_bak();
            }
        };
        if content.is_empty() {
            return self.read_local_offset_bak();
        }
        match OffsetSerializeWrapper::from_json(&content) {
            Ok(w) => Ok(Some(w)),
            Err(e) => {
                eprintln!("readLocalOffset Exception, and try to correct: {}", e);
                self.read_local_offset_bak()
            }
        }
    }

    /// Java: `readLocalOffsetBak()`（`LocalFileOffsetStore.java:206-228`）：
    /// `.bak` 缺席/空即 `None`（Java `null`）；解析失败即 `Err`
    /// （Java 抛 `MQClientException("...maybe fastjson version too low...")`）。
    fn read_local_offset_bak(&self) -> Result<Option<OffsetSerializeWrapper>, String> {
        let bak = std::path::PathBuf::from(format!("{}.bak", self.store_path.display()));
        let content = match std::fs::read_to_string(&bak) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("Load local offset store bak file exception: {}", e);
                return Ok(None);
            }
        };
        if content.is_empty() {
            return Ok(None);
        }
        match OffsetSerializeWrapper::from_json(&content) {
            Ok(w) => Ok(Some(w)),
            Err(e) => {
                eprintln!("readLocalOffset Exception: {}", e);
                Err("readLocalOffset Exception, maybe json version too low".to_string())
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Wave D2 —— LitePull 消费面（port item 5 + TopicMessageQueueChangeListener 接线）
// ---------------------------------------------------------------------------
//
// - `LitePullConsumer` ↔
//   `client/.../consumer/LitePullConsumer.java` 全文（tag `rocketmq-all-4.9.2`；
//   `start`:31，`shutdown`:36，`isRunning`:43，`subscribe`:52/60，
//   `unsubscribe`:67，`assign`:75，`poll`:82/91，`seek`:101，`pause`:114，
//   `resume`:121，`isAutoCommit`:128，`setAutoCommit`:135，
//   `fetchMessageQueues`:144，`offsetForTimestamp`:156，`commitSync`:161，
//   `committed`:170，`registerTopicMessageQueueChangeListener`:180，
//   `updateNameServerAddress`:186，`seekToBegin`:195，`seekToEnd`:204）。
// - `DefaultLitePullConsumer`（门面 + impl 合并为单一结构体，沿本树
//   `DefaultMQPullConsumer` 形态）↔
//   `client/.../consumer/DefaultLitePullConsumer.java` 全文（配置缺省：
//   `brokerSuspendMaxTimeMillis` 20000/:59，`consumerTimeoutMillisWhenSuspend`
//   30000/:65，`consumerPullTimeoutMillis` 10000/:70，`messageModel`
//   CLUSTERING/:75，`allocateMessageQueueStrategy` Averagely/:88，
//   `unitMode` false/:92，`autoCommit` true/:97，`pullThreadNums` 20/:102，
//   `autoCommitIntervalMillis` 5000/:112，`pullBatchSize` 10/:117，
//   `pullThresholdForAll` 10000/:123，`consumeMaxSpan` 2000/:128，
//   `pullThresholdForQueue` 1000/:134，`pullThresholdSizeForQueue` 100/:143，
//   `pollTimeoutMillis` 5000/:148，`topicMetadataCheckIntervalMillis`
//   30000/:153，`consumeFromWhere` LAST/:155，`consumeTimestamp`
//   now-30min/:161；`offsetForTimestamp` → `searchOffset`/:303-305）
//   + `client/.../impl/consumer/DefaultLitePullConsumerImpl.java` 全文
//   （关键行号：`PullTaskImpl.run`:749-864，`pull/pullSyncImpl`:876-915，
//   `poll`:535-571，`seek`:581-611，`commitAll`:647-664，
//   `committed`:686-694，`nextPullOffset`:705-722，`searchOffset`:724-727，
//   `persistConsumerOffset`:996-1012，`updateTopicSubscribeInfo`:1014-1022，
//   `fetchMessageQueues`:1065-1070，`register...Listener`:1107-1131，
//   `ConsumeRequest`:1133-1156，`start`:274-365（含 `checkConfig`:394-432，
//   `operateAfterRunning`:367-392），`shutdown`:252-268，
//   `MessageQueueListenerImpl`:233-250，`updatePullTask`:219-231，
//   `startPullTask`:434-442，`updateAssignPullTask`:444-455，
//   `assign`:516-524，`subscribe`:467-508，`unsubscribe`:510-514，
//   `setPullTimeDelayMillsWhenException`:1158-1160）。
//
// 偏差汇总（本节）：
// - 无线程池：`scheduledExecutorService/scheduledThreadPoolExecutor` 不建；
//   `PullTaskImpl.schedule(task, delay)` 收敛为 `drive_pull_tasks` 调用方驱动
//   （`poll` 内顺带驱动一轮，保持单测可达；严格分离时调用方直驱）。
// - 无网络总线：`MQClientInstance`（heartbeat/route/nameserver/checkClientInBroker）
//   全省略；路由经 `update_topic_subscribe_info` 由调用方喂入，rebalance 由
//   `do_rebalance` 显式触发（`PullTaskImpl.run` 的任务创建经
//   `sync_tasks_for_topic/full` 复刻 `updatePullTask/updateAssignPullTask`）。
// - `currentThread/interrupt` 不移植：`tryInterrupt` 收敛为
//   `cancel_pull_task`（`setCancelled(true)` + 摘表；`decodeMessageId` 等
//   remoting 形态无）。
// - `consumeMessageHook/filterMessageHook/ConsumeMessageHook`（`pullSyncImpl`
//   的 hook 段，Java:900-912）与 trace 系（`TraceDispatcher`）不移植。
// - 位点双道：BROADCASTING 走 `LocalFileOffsetStore`（内存 + 文件，与 Java
//   同形）；CLUSTERING 走 `mem_offsets` + 已绑定 api（`RemoteBrokerOffsetStore`
//   语义的调用方投影：内存→broker 查询回填，`-1/-2` 回码一致）。
// - `poll` 的受检异常（Java `checkServiceState` 抛 `IllegalStateException`、
//   `timeout < 0` 抛 `IllegalArgumentException`，均为 unchecked）收敛为空
//   `Vec`（可观测、无 panic）；`resetTopic` 命名空间剥离无命名空间即空操作。

/// Java: `SubscriptionType`（`impl/consumer` 侧订阅形态：`NONE/SUBSCRIBE/ASSIGN`；
/// `setSubscriptionType` 冲突抛 `IllegalStateException`，见 impl:207-217）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiteSubscriptionType {
    /// Java: `NONE`（初始态）。
    None,
    /// Java: `SUBSCRIBE`。
    Subscribe,
    /// Java: `ASSIGN`。
    Assign,
}

/// Java: `DefaultLitePullConsumerImpl.ConsumeRequest`
/// （`DefaultLitePullConsumerImpl.java:1133-1156`：`messageExts/messageQueue/processQueue`）。
#[derive(Debug, Clone)]
pub struct ConsumeRequest {
    /// Java: `getMessageExts`。
    pub message_exts: Vec<MessageExt>,
    /// Java: `getMessageQueue`。
    pub message_queue: MessageQueue,
    /// Java: `getProcessQueue`。
    pub process_queue: Arc<ProcessQueue>,
}

/// Java: `DefaultLitePullConsumerImpl.PullTaskImpl`
/// （`DefaultLitePullConsumerImpl.java:730-875`；`run` 体收敛为
/// `DefaultLitePullConsumer::drive_pull_tasks`，见该方法注释；
/// `tryInterrupt` 收敛为 `cancel_pull_task`）。
#[derive(Debug)]
struct LitePullTask {
    /// Java: `messageQueue`。
    message_queue: MessageQueue,
    /// Java: `cancelled`。
    cancelled: AtomicBool,
}

impl LitePullTask {
    /// Java: `PullTaskImpl(mq)`。
    fn new(mq: MessageQueue) -> Self {
        Self {
            message_queue: mq,
            cancelled: AtomicBool::new(false),
        }
    }

    /// Java: `isCancelled`。
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    /// Java: `setCancelled`。
    fn set_cancelled(&self, cancelled: bool) {
        self.cancelled.store(cancelled, Ordering::SeqCst);
    }

    /// Java: `getMessageQueue`。
    fn message_queue(&self) -> &MessageQueue {
        &self.message_queue
    }
}

/// Java: `org.apache.rocketmq.client.consumer.LitePullConsumer`
/// （`client/.../consumer/LitePullConsumer.java` 全文；行号见节头）。
///
/// 受检异常（`throws MQClientException`）收敛为 `Result<_, String>`；
/// unchecked（`assign` 空参 `IllegalArgumentException`、`seek` 越界等）
/// 同样收敛为 `Err`（无 panic，可观测）。
pub trait LitePullConsumer {
    /// Java: `start()`（`LitePullConsumer.java:31`）。
    fn start(&self) -> Result<(), String>;
    /// Java: `shutdown()`（`LitePullConsumer.java:36`）。
    fn shutdown(&self);
    /// Java: `isRunning()`（`LitePullConsumer.java:43`）。
    fn is_running(&self) -> bool;
    /// Java: `subscribe(topic, subExpression)`（`LitePullConsumer.java:52`）。
    fn subscribe(&self, topic: &str, sub_expression: &str) -> Result<(), String>;
    /// Java: `subscribe(topic, selector)`（`LitePullConsumer.java:60`；
    /// Rust 无重载，命名区分）。
    fn subscribe_with_selector(&self, topic: &str, selector: &MessageSelector) -> Result<(), String>;
    /// Java: `unsubscribe(topic)`（`LitePullConsumer.java:67`）。
    fn unsubscribe(&self, topic: &str);
    /// Java: `assign(messageQueues)`（`LitePullConsumer.java:75`）。
    fn assign(&self, message_queues: &BTreeSet<MessageQueue>) -> Result<(), String>;
    /// Java: `poll()`（`LitePullConsumer.java:82`；取 `pollTimeoutMillis`）。
    fn poll(&self) -> Vec<MessageExt>;
    /// Java: `poll(timeout)`（`LitePullConsumer.java:91`）。
    fn poll_with_timeout(&self, timeout_ms: i64) -> Vec<MessageExt>;
    /// Java: `seek(mq, offset)`（`LitePullConsumer.java:101`）。
    fn seek(&self, mq: &MessageQueue, offset: i64) -> Result<(), String>;
    /// Java: `pause(mqs)`（`LitePullConsumer.java:114`）。
    fn pause(&self, mqs: &BTreeSet<MessageQueue>);
    /// Java: `resume(mqs)`（`LitePullConsumer.java:121`）。
    fn resume(&self, mqs: &BTreeSet<MessageQueue>);
    /// Java: `isAutoCommit()`（`LitePullConsumer.java:128`）。
    fn is_auto_commit(&self) -> bool;
    /// Java: `setAutoCommit(auto)`（`LitePullConsumer.java:135`）。
    fn set_auto_commit(&self, auto: bool);
    /// Java: `fetchMessageQueues(topic)`（`LitePullConsumer.java:144`）。
    fn fetch_message_queues(&self, topic: &str) -> Result<BTreeSet<MessageQueue>, String>;
    /// Java: `offsetForTimestamp(mq, timestamp)`（`LitePullConsumer.java:156`；
    /// 门面直调 impl `searchOffset`，`DefaultLitePullConsumer.java:303-305`）。
    fn offset_for_timestamp(&self, mq: &MessageQueue, timestamp: i64) -> Result<i64, String>;
    /// Java: `commitSync()`（`LitePullConsumer.java:161`）。
    fn commit_sync(&self);
    /// Java: `committed(mq)`（`LitePullConsumer.java:170`）。
    fn committed(&self, mq: &MessageQueue) -> Result<i64, String>;
    /// Java: `registerTopicMessageQueueChangeListener(topic, listener)`
    /// （`LitePullConsumer.java:180`）。
    fn register_topic_message_queue_change_listener(
        &self,
        topic: &str,
        listener: TopicMessageQueueChangeListener,
    ) -> Result<(), String>;
    /// Java: `updateNameServerAddress(addr)`（`LitePullConsumer.java:186`；
    /// 仅寄存，见偏差）。
    fn update_name_server_address(&self, addr: &str);
    /// Java: `seekToBegin(mq)`（`LitePullConsumer.java:195`）。
    fn seek_to_begin(&self, mq: &MessageQueue) -> Result<(), String>;
    /// Java: `seekToEnd(mq)`（`LitePullConsumer.java:204`）。
    fn seek_to_end(&self, mq: &MessageQueue) -> Result<(), String>;
}

/// Java: `UtilAll.timeMillisToHumanString3` / `UtilAll.parseDate`
/// （`consumeTimestamp` 缺省与 TIMESTAMP 回溯，`DefaultLitePullConsumer.java:161` /
/// `RebalanceLitePullImpl.java:154`）：复用 Wave D1 的 `format/parse_consume_timestamp`
///（`consumer.rs:1980-2040`），此处不再重复定义。

/// Java: `org.apache.rocketmq.client.consumer.DefaultLitePullConsumer` +
/// `org.apache.rocketmq.client.impl.consumer.DefaultLitePullConsumerImpl`
/// 合并体（配置缺省与方法映射见节头；`ServiceState` 状态机与 pull 面同例）。
pub struct DefaultLitePullConsumer {
    /// Java: `consumerGroup`。
    consumer_group: String,
    /// 进程内直连 broker（默认拉取内核目标）。
    broker: Arc<crate::broker::in_process::InProcessBroker>,
    /// 已绑定网络口（`bind_broker_api` 后启用网络内核 + broker 进度双道）。
    broker_api: Mutex<Option<Arc<MQClientAPIImpl>>>,
    /// 拉取内核（默认进程内；测试/传输替换 seam）。
    pull_kernel: Mutex<PullKernelFn>,
    /// Java: `pullAPIWrapper`（`processPullResult` + TAG 二次过滤）。
    pull_wrapper: Arc<PullAPIWrapper>,
    /// Java: `brokerSuspendMaxTimeMillis`（初值 20000）。
    broker_suspend_max_time_millis: AtomicI64,
    /// Java: `consumerTimeoutMillisWhenSuspend`（初值 30000）。
    consumer_timeout_millis_when_suspend: AtomicI64,
    /// Java: `consumerPullTimeoutMillis`（初值 10000）。
    consumer_pull_timeout_millis: AtomicI64,
    /// Java: `DefaultLitePullConsumerImpl#pullTimeDelayMillsWhenException`
    /// （初值 1000；`PullTaskImpl.run` 的 catch 分支延迟，见 impl:1158-1160）。
    pull_time_delay_millis_when_exception: AtomicI64,
    /// Java: `messageModel`（初值 CLUSTERING；`bool` 收敛）。
    message_model_clustering: AtomicBool,
    /// Java: `allocateMessageQueueStrategy`（初值 Averagely）。
    allocate_strategy: Mutex<Arc<dyn AllocateMessageQueueStrategy + Send + Sync>>,
    /// Java: `unitMode`（同步透传 `pull_wrapper`）。
    unit_mode: AtomicBool,
    /// Java: `autoCommit`（初值 true）。
    auto_commit: AtomicBool,
    /// Java: `pullThreadNums`（初值 20；无执行器，仅配置量）。
    pull_thread_nums: AtomicI32,
    /// Java: `autoCommitIntervalMillis`（初值 5000）。
    auto_commit_interval_millis: AtomicI64,
    /// Java: `nextAutoCommitDeadline`（初值 -1；首轮 `poll` 即提交）。
    next_auto_commit_deadline: AtomicI64,
    /// Java: `pullBatchSize`（初值 10）。
    pull_batch_size: AtomicI32,
    /// Java: `pullThresholdForAll`（初值 10000）。
    pull_threshold_for_all: AtomicI64,
    /// Java: `consumeMaxSpan`（初值 2000）。
    consume_max_span: AtomicI32,
    /// Java: `pullThresholdForQueue`（初值 1000）。
    pull_threshold_for_queue: AtomicI32,
    /// Java: `pullThresholdSizeForQueue`（初值 100 MiB）。
    pull_threshold_size_for_queue_mib: AtomicI32,
    /// Java: `pollTimeoutMillis`（初值 5000；`poll()` 用）。
    poll_timeout_millis: AtomicI64,
    /// Java: `topicMetadataCheckIntervalMillis`（初值 30000；无定时器，仅寄存）。
    topic_metadata_check_interval_millis: AtomicI64,
    /// Java: `consumeFromWhere`（初值 LAST；`set` 限定三态）。
    consume_from_where: Mutex<ConsumeFromWhere>,
    /// Java: `consumeTimestamp`（缺省 now-30min；内部存 UTC 毫秒）。
    consume_timestamp_millis: AtomicI64,
    /// Java: `subscriptionType`（初值 NONE）。
    subscription_type: Mutex<LiteSubscriptionType>,
    /// Java: `rebalanceImpl.subscriptionInner`（本消费者的订阅表）。
    subscription_table: Mutex<HashMap<String, SubscriptionData>>,
    /// Java: `rebalanceImpl.topicSubscribeInfoTable`（路由快照，调用方喂入）。
    topic_subscribe_info: Mutex<HashMap<String, Vec<MessageQueue>>>,
    /// Java: `assignedMessageQueue`。
    assigned: AssignedMessageQueue,
    /// Java: `taskTable`。
    tasks: Mutex<BTreeMap<MessageQueue, LitePullTask>>,
    /// Java: `consumeRequestCache`（`LinkedBlockingQueue` 收敛为 `VecDeque`）。
    consume_requests: Mutex<VecDeque<ConsumeRequest>>,
    /// Java: `topicMessageQueueChangeListenerMap`。
    topic_listeners: Mutex<HashMap<String, TopicMessageQueueChangeListener>>,
    /// Java: `messageQueuesForTopic`（上次快照；`fetch...AndCompare` 用）。
    topic_queues_snapshot: Mutex<HashMap<String, BTreeSet<MessageQueue>>>,
    /// Java: `offsetStore`（BROADCASTING 形态；CLUSTERING 形态见 `mem_offsets`）。
    file_store: LocalFileOffsetStore,
    /// CLUSTERING 形态内存进度（`RemoteBrokerOffsetStore.offsetTable` 的
    /// 调用方投影；BROADCASTING 形态走 `file_store` 内存表）。
    mem_offsets: Mutex<BTreeMap<MessageQueue, AtomicI64>>,
    /// Java: `updateNameServerAddr` 寄存（无 remoting 地址表，仅存值）。
    name_server_addr: Mutex<Option<String>>,
    /// Java: `ServiceState`。
    service_state: Mutex<ServiceState>,
    /// Java: `consumeMessageHookList`（`DefaultLitePullConsumerImpl.java:150`）。
    consume_message_hooks: Mutex<Vec<Arc<dyn ConsumeMessageHook>>>,
    /// Java: `traceDispatcher`（门面 `DefaultLitePullConsumer.java:166`；
    /// `None` = trace OFF 缺省；`enable_msg_trace` 建 CONSUME dispatcher）。
    trace_dispatcher: Mutex<Option<Arc<AsyncTraceDispatcher>>>,
}

impl DefaultLitePullConsumer {
    /// Java: `DefaultLitePullConsumer(consumerGroup)`（门面构造；
    /// `namespace/rpcHook` 无网络形态，不移植）。
    pub fn new(
        consumer_group: &str,
        broker: Arc<crate::broker::in_process::InProcessBroker>,
    ) -> Self {
        let kernel = in_process_pull_kernel(&broker);
        let consume_timestamp_millis =
            crate::client::process_queue::now_millis() - 30 * 60 * 1000;
        Self {
            consumer_group: consumer_group.to_string(),
            broker,
            broker_api: Mutex::new(None),
            pull_kernel: Mutex::new(kernel),
            pull_wrapper: Arc::new(PullAPIWrapper::new(consumer_group, false)),
            broker_suspend_max_time_millis: AtomicI64::new(20_000),
            consumer_timeout_millis_when_suspend: AtomicI64::new(30_000),
            consumer_pull_timeout_millis: AtomicI64::new(10_000),
            pull_time_delay_millis_when_exception: AtomicI64::new(1000),
            message_model_clustering: AtomicBool::new(true),
            allocate_strategy: Mutex::new(Arc::new(AllocateAveragely)),
            unit_mode: AtomicBool::new(false),
            auto_commit: AtomicBool::new(true),
            pull_thread_nums: AtomicI32::new(20),
            auto_commit_interval_millis: AtomicI64::new(5_000),
            next_auto_commit_deadline: AtomicI64::new(-1),
            pull_batch_size: AtomicI32::new(10),
            pull_threshold_for_all: AtomicI64::new(10_000),
            consume_max_span: AtomicI32::new(2000),
            pull_threshold_for_queue: AtomicI32::new(1000),
            pull_threshold_size_for_queue_mib: AtomicI32::new(100),
            poll_timeout_millis: AtomicI64::new(5_000),
            topic_metadata_check_interval_millis: AtomicI64::new(30_000),
            consume_from_where: Mutex::new(ConsumeFromWhere::ConsumeFromLastOffset),
            consume_timestamp_millis: AtomicI64::new(consume_timestamp_millis),
            subscription_type: Mutex::new(LiteSubscriptionType::None),
            subscription_table: Mutex::new(HashMap::new()),
            topic_subscribe_info: Mutex::new(HashMap::new()),
            assigned: AssignedMessageQueue::new(),
            tasks: Mutex::new(BTreeMap::new()),
            consume_requests: Mutex::new(VecDeque::new()),
            topic_listeners: Mutex::new(HashMap::new()),
            topic_queues_snapshot: Mutex::new(HashMap::new()),
            file_store: LocalFileOffsetStore::new(
                consumer_group,
                &LocalFileOffsetStore::default_store_path(consumer_group),
            ),
            mem_offsets: Mutex::new(BTreeMap::new()),
            name_server_addr: Mutex::new(None),
            service_state: Mutex::new(ServiceState::CreateJust),
            consume_message_hooks: Mutex::new(Vec::new()),
            trace_dispatcher: Mutex::new(None),
        }
    }

    /// 绑定网络通道（`pull` 内核 + broker 进度双道切网络；pull 面同例）。
    pub fn bind_broker_api(&self, api: Arc<MQClientAPIImpl>) {
        *self.broker_api.lock().unwrap() = Some(Arc::clone(&api));
        *self.pull_kernel.lock().unwrap() = network_pull_kernel(&api);
    }

    /// 设置拉取内核（测试/传输替换 seam）。
    pub fn set_pull_kernel(&self, kernel: PullKernelFn) {
        *self.pull_kernel.lock().unwrap() = kernel;
    }

    /// Java: `getPullAPIWrapper`（`DefaultLitePullConsumerImpl.java:430-432`）。
    pub fn pull_wrapper(&self) -> &PullAPIWrapper {
        &self.pull_wrapper
    }

    // Wave D3 hook 面 —— 对齐 `DefaultLitePullConsumerImpl.java:150/168-187`：
    // `registerConsumeMessageHook`（ADD）/ `executeHookBefore/After`（逐钩子吞错）；
    // trace 对齐门面 `setTraceDispatcher`
    // （`DefaultLitePullConsumer.java:535-548`）：CONSUME dispatcher +
    // 注册 `ConsumeMessageTraceHookImpl`（初始化失败吞错；缺省 OFF）。

    /// Java: `registerConsumeMessageHook`。
    pub fn register_consume_message_hook(&self, hook: Arc<dyn ConsumeMessageHook>) {
        self.consume_message_hooks.lock().unwrap().push(hook);
    }

    /// hook 存在性门。
    pub fn has_consume_message_hook(&self) -> bool {
        !self.consume_message_hooks.lock().unwrap().is_empty()
    }

    /// Java: `executeHookBefore`（逐钩子吞错继续）。
    pub fn execute_consume_hook_before(&self, ctx: &mut ConsumeMessageContext) {
        for hook in self.consume_message_hooks.lock().unwrap().iter() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.consume_message_before(ctx);
            }));
        }
    }

    /// Java: `executeHookAfter`（逐钩子吞错继续）。
    pub fn execute_consume_hook_after(&self, ctx: &mut ConsumeMessageContext) {
        for hook in self.consume_message_hooks.lock().unwrap().iter() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.consume_message_after(ctx);
            }));
        }
    }

    /// trace 上报排空（`AsyncTraceDispatcher#flush` 调用方驱动口径；OFF 时 no-op）。
    pub fn flush_trace(&self) -> Result<(), String> {
        if let Some(d) = self.trace_dispatcher.lock().unwrap().clone() {
            return d.flush();
        }
        Ok(())
    }

    /// trace dispatcher 投影（`flush`/断言门用；`None` = OFF）。
    pub fn trace_dispatcher(&self) -> Option<Arc<AsyncTraceDispatcher>> {
        self.trace_dispatcher.lock().unwrap().clone()
    }

    /// Java: 门面 `setTraceDispatcher`（`DefaultLitePullConsumer.java:535-548`）：
    /// 建 CONSUME dispatcher + 注册 `ConsumeMessageTraceHookImpl`
    /// （缺省 OFF，既有拉取行为不变）。
    ///
    /// 偏差：lite 无 `setHostConsumer`（Java 仅 push 构造块调用；且
    /// `ConsumeMessageTraceHookImpl` 从不读取 host，见 push 面注记）。
    pub fn enable_msg_trace(&self, customized_trace_topic: Option<&str>) {
        let dispatcher = Arc::new(AsyncTraceDispatcher::new(
            &self.consumer_group,
            DispatcherType::Consume,
            customized_trace_topic,
        ));
        self.register_consume_message_hook(Arc::new(ConsumeMessageTraceHookImpl::new(
            Arc::clone(&dispatcher),
        )));
        *self.trace_dispatcher.lock().unwrap() = Some(dispatcher);
    }

    /// 进程内 broker。
    pub fn broker(&self) -> &Arc<crate::broker::in_process::InProcessBroker> {
        &self.broker
    }

    /// 当前服务状态。
    pub fn service_state(&self) -> ServiceState {
        *self.service_state.lock().unwrap()
    }

    /// Java: `groupName()`（`MQConsumerInner` 口，`DefaultLitePullConsumerImpl.java:960-962`）。
    pub fn consumer_group(&self) -> &str {
        &self.consumer_group
    }

    /// Java: `getMessageModel`。
    pub fn is_clustering(&self) -> bool {
        self.message_model_clustering.load(Ordering::SeqCst)
    }

    /// Java: `setMessageModel`。
    pub fn set_message_model_clustering(&self, clustering: bool) {
        self.message_model_clustering.store(clustering, Ordering::SeqCst);
    }

    /// Java: `getConsumeFromWhere`。
    pub fn consume_from_where(&self) -> ConsumeFromWhere {
        *self.consume_from_where.lock().unwrap()
    }

    /// Java: `setConsumeFromWhere`（限定三态 `LAST/FIRST/TIMESTAMP`，
    /// 其余抛 `RuntimeException`——此处收敛为 `Err`）。
    pub fn set_consume_from_where(&self, v: ConsumeFromWhere) -> Result<(), String> {
        match v {
            ConsumeFromWhere::ConsumeFromLastOffset
            | ConsumeFromWhere::ConsumeFromFirstOffset
            | ConsumeFromWhere::ConsumeFromTimestamp => {
                *self.consume_from_where.lock().unwrap() = v;
                Ok(())
            }
            _ => Err("consumeFromWhere must be LAST/FIRST/TIMESTAMP".to_string()),
        }
    }

    /// Java: `getConsumeTimestamp`（`yyyyMMddHHmmss` 字符串形态）。
    pub fn consume_timestamp(&self) -> String {
        format_consume_timestamp(self.consume_timestamp_millis.load(Ordering::SeqCst))
    }

    /// Java: （`consumeTimestamp` 无门面 setter；此处按字符串设置，
    /// 解析失败即 `Err`）。
    pub fn set_consume_timestamp(&self, ts: &str) -> Result<(), String> {
        let millis =
            parse_consume_timestamp(ts).ok_or_else(|| format!("invalid consumeTimestamp: {}", ts))?;
        self.consume_timestamp_millis.store(millis, Ordering::SeqCst);
        Ok(())
    }

    /// Java: `isUnitMode` / setter（同步透传 `pull_wrapper`）。
    pub fn is_unit_mode(&self) -> bool {
        self.unit_mode.load(Ordering::SeqCst)
    }

    pub fn set_unit_mode(&self, unit_mode: bool) {
        self.unit_mode.store(unit_mode, Ordering::SeqCst);
        self.pull_wrapper.set_unit_mode(unit_mode);
    }

    /// Java: `getAllocateMessageQueueStrategy` / setter。
    pub fn get_allocate_message_queue_strategy(
        &self,
    ) -> Arc<dyn AllocateMessageQueueStrategy + Send + Sync> {
        self.allocate_strategy.lock().unwrap().clone()
    }

    pub fn set_allocate_message_queue_strategy(
        &self,
        strategy: Arc<dyn AllocateMessageQueueStrategy + Send + Sync>,
    ) {
        *self.allocate_strategy.lock().unwrap() = strategy;
    }

    /// Java: `getPullBatchSize` / setter。
    pub fn pull_batch_size(&self) -> i32 {
        self.pull_batch_size.load(Ordering::SeqCst)
    }

    pub fn set_pull_batch_size(&self, v: i32) {
        self.pull_batch_size.store(v, Ordering::SeqCst);
    }

    /// Java: `getPullThresholdForQueue` / setter。
    pub fn pull_threshold_for_queue(&self) -> i32 {
        self.pull_threshold_for_queue.load(Ordering::SeqCst)
    }

    pub fn set_pull_threshold_for_queue(&self, v: i32) {
        self.pull_threshold_for_queue.store(v, Ordering::SeqCst);
    }

    /// Java: `getPullThresholdSizeForQueue` / setter。
    pub fn pull_threshold_size_for_queue_mib(&self) -> i32 {
        self.pull_threshold_size_for_queue_mib.load(Ordering::SeqCst)
    }

    pub fn set_pull_threshold_size_for_queue_mib(&self, v: i32) {
        self.pull_threshold_size_for_queue_mib.store(v, Ordering::SeqCst);
    }

    /// Java: `getPullThresholdForAll` / setter。
    pub fn pull_threshold_for_all(&self) -> i64 {
        self.pull_threshold_for_all.load(Ordering::SeqCst)
    }

    pub fn set_pull_threshold_for_all(&self, v: i64) {
        self.pull_threshold_for_all.store(v, Ordering::SeqCst);
    }

    /// Java: `getConsumeMaxSpan` / setter。
    pub fn consume_max_span(&self) -> i32 {
        self.consume_max_span.load(Ordering::SeqCst)
    }

    pub fn set_consume_max_span(&self, v: i32) {
        self.consume_max_span.store(v, Ordering::SeqCst);
    }

    /// Java: `getPollTimeoutMillis` / setter。
    pub fn poll_timeout_millis(&self) -> i64 {
        self.poll_timeout_millis.load(Ordering::SeqCst)
    }

    pub fn set_poll_timeout_millis(&self, v: i64) {
        self.poll_timeout_millis.store(v, Ordering::SeqCst);
    }

    /// Java: `getAutoCommitIntervalMillis` / setter。
    pub fn auto_commit_interval_millis(&self) -> i64 {
        self.auto_commit_interval_millis.load(Ordering::SeqCst)
    }

    pub fn set_auto_commit_interval_millis(&self, v: i64) {
        self.auto_commit_interval_millis.store(v, Ordering::SeqCst);
    }

    /// Java: `getPullThreadNums` / setter（无执行器，仅存值）。
    pub fn pull_thread_nums(&self) -> i32 {
        self.pull_thread_nums.load(Ordering::SeqCst)
    }

    pub fn set_pull_thread_nums(&self, v: i32) {
        self.pull_thread_nums.store(v, Ordering::SeqCst);
    }

    /// Java: `getTopicMetadataCheckIntervalMillis` / setter（无定时器，仅寄存）。
    pub fn topic_metadata_check_interval_millis(&self) -> i64 {
        self.topic_metadata_check_interval_millis.load(Ordering::SeqCst)
    }

    pub fn set_topic_metadata_check_interval_millis(&self, v: i64) {
        self.topic_metadata_check_interval_millis.store(v, Ordering::SeqCst);
    }

    /// Java: `getBrokerSuspendMaxTimeMillis` / setter。
    pub fn broker_suspend_max_time_millis(&self) -> i64 {
        self.broker_suspend_max_time_millis.load(Ordering::SeqCst)
    }

    pub fn set_broker_suspend_max_time_millis(&self, v: i64) {
        self.broker_suspend_max_time_millis.store(v, Ordering::SeqCst);
    }

    /// Java: `getConsumerTimeoutMillisWhenSuspend` / setter。
    pub fn consumer_timeout_millis_when_suspend(&self) -> i64 {
        self.consumer_timeout_millis_when_suspend.load(Ordering::SeqCst)
    }

    pub fn set_consumer_timeout_millis_when_suspend(&self, v: i64) {
        self.consumer_timeout_millis_when_suspend.store(v, Ordering::SeqCst);
    }

    /// Java: `getConsumerPullTimeoutMillis` / setter。
    pub fn consumer_pull_timeout_millis(&self) -> i64 {
        self.consumer_pull_timeout_millis.load(Ordering::SeqCst)
    }

    pub fn set_consumer_pull_timeout_millis(&self, v: i64) {
        self.consumer_pull_timeout_millis.store(v, Ordering::SeqCst);
    }

    /// Java: `setPullTimeDelayMillsWhenException`
    /// （`DefaultLitePullConsumerImpl.java:1158-1160`）。
    pub fn pull_time_delay_millis_when_exception(&self) -> i64 {
        self.pull_time_delay_millis_when_exception.load(Ordering::SeqCst)
    }

    pub fn set_pull_time_delay_millis_when_exception(&self, v: i64) {
        self.pull_time_delay_millis_when_exception.store(v, Ordering::SeqCst);
    }

    /// Java: `getOffsetStore`（`DefaultLitePullConsumer.java:442-444`）：
    /// BROADCASTING 形态文件 store 引用。
    pub fn local_file_store(&self) -> &LocalFileOffsetStore {
        &self.file_store
    }

    /// 当前订阅形态（`setSubscriptionType` 冲突判定用；Java 无 getter）。
    pub fn subscription_type(&self) -> LiteSubscriptionType {
        *self.subscription_type.lock().unwrap()
    }

    /// 待投递消费请求数（观测口；Java `consumeRequestCache.size()`）。
    pub fn pending_len(&self) -> usize {
        self.consume_requests.lock().unwrap().len()
    }

    /// 任务表规模（观测口；Java `taskTable.size()`，测试用）。
    pub fn task_count(&self) -> usize {
        self.tasks.lock().unwrap().len()
    }

    /// Java `isRunning` 门（`DefaultLitePullConsumerImpl` 各方法 `checkServiceState`；
    /// `NOT_RUNNING_EXCEPTION_MESSAGE` 收敛为 `Err`）。
    fn ensure_running(&self) -> Result<(), String> {
        if *self.service_state.lock().unwrap() != ServiceState::Running {
            return Err(
                "The consumer not running, please start it first.".to_string(),
            );
        }
        Ok(())
    }

    /// Java: `checkConfig`（`DefaultLitePullConsumerImpl.java:394-432`）：
    /// `Validators.checkGroup`（复用 `producer::check_group` 同源 port）+
    /// group 非 `DEFAULT_CONSUMER` + 超时 ordering；`messageModel`/
    /// `allocateStrategy` Rust 类型级恒存在，无 Java null 校验。
    pub fn check_config(&self) -> Result<(), String> {
        crate::client::producer::check_group(&self.consumer_group)?;
        if self.consumer_group == crate::common::mix_all::DEFAULT_CONSUMER_GROUP {
            return Err(format!(
                "consumerGroup can not equal {}, please specify another one.",
                crate::common::mix_all::DEFAULT_CONSUMER_GROUP
            ));
        }
        if self.consumer_timeout_millis_when_suspend.load(Ordering::SeqCst)
            < self.broker_suspend_max_time_millis.load(Ordering::SeqCst)
        {
            return Err("Long polling mode, the consumer consumerTimeoutMillisWhenSuspend must greater than brokerSuspendMaxTimeMillis".to_string());
        }
        Ok(())
    }

    /// Java: `setSubscriptionType`（`DefaultLitePullConsumerImpl.java:207-217`）：
    /// NONE→定型；异构抛 `IllegalStateException`（收敛 `Err`，
    /// `SUBSCRIPTION_CONFLICT_EXCEPTION_MESSAGE` 同文）。
    fn set_subscription_type(&self, t: LiteSubscriptionType) -> Result<(), String> {
        let mut cur = self.subscription_type.lock().unwrap();
        if *cur == LiteSubscriptionType::None {
            *cur = t;
            Ok(())
        } else if *cur == t {
            Ok(())
        } else {
            Err("Subscribe and assign are mutually exclusive.".to_string())
        }
    }

    /// Java: `updateTopicSubscribeInfo(topic, info)`
    /// （`DefaultLitePullConsumerImpl.java:1014-1022`，经 `MQConsumerInner` 口）：
    /// 仅订阅表含该 topic 才写路由快照。
    pub fn update_topic_subscribe_info(&self, topic: &str, mqs: Vec<MessageQueue>) {
        if !self.subscription_table.lock().unwrap().contains_key(topic) {
            return;
        }
        self.topic_subscribe_info
            .lock()
            .unwrap()
            .insert(topic.to_string(), mqs);
    }

    /// Java: `startPullTask(mqSet)`（`DefaultLitePullConsumerImpl.java:434-442`）：
    /// 缺席即建（`schedule(task, 0, MS)` 由调用方驱动替代）。
    fn start_pull_task(&self, mq: &MessageQueue) {
        self.tasks
            .lock()
            .unwrap()
            .entry(mq.clone())
            .or_insert_with(|| LitePullTask::new(mq.clone()));
    }

    /// Java: `PullTaskImpl.tryInterrupt` + 摘表（`seek`/`update*PullTask` 公共段）：
    /// `setCancelled(true)` 后摘除（`currentThread.interrupt` 无线程可断，省略）。
    fn cancel_pull_task(&self, mq: &MessageQueue) {
        let mut tasks = self.tasks.lock().unwrap();
        if let Some(t) = tasks.get(mq) {
            t.set_cancelled(true);
        }
        tasks.remove(mq);
    }

    /// Java: `updatePullTask(topic, mqNewSet)`
    /// （`DefaultLitePullConsumerImpl.java:219-231`）：同 topic 缺席项
    /// 取消摘除，随后 `startPullTask(mqNewSet)`。
    fn sync_tasks_for_topic(&self, topic: &str, mq_new: &BTreeSet<MessageQueue>) {
        {
            let mut tasks = self.tasks.lock().unwrap();
            let stale: Vec<MessageQueue> = tasks
                .keys()
                .filter(|mq| mq.topic == topic && !mq_new.contains(*mq))
                .cloned()
                .collect();
            for mq in &stale {
                if let Some(t) = tasks.get(mq) {
                    t.set_cancelled(true);
                }
                tasks.remove(mq);
            }
        }
        for mq in mq_new {
            self.start_pull_task(mq);
        }
    }

    /// Java: `updateAssignPullTask(mqNewSet)`
    /// （`DefaultLitePullConsumerImpl.java:444-455`）：全量版（assign 用）。
    fn sync_tasks_full(&self, mq_new: &BTreeSet<MessageQueue>) {
        {
            let mut tasks = self.tasks.lock().unwrap();
            let stale: Vec<MessageQueue> = tasks
                .keys()
                .filter(|mq| !mq_new.contains(*mq))
                .cloned()
                .collect();
            for mq in &stale {
                if let Some(t) = tasks.get(mq) {
                    t.set_cancelled(true);
                }
                tasks.remove(mq);
            }
        }
        for mq in mq_new {
            self.start_pull_task(mq);
        }
    }

    /// Java: `operateAfterRunning`（`DefaultLitePullConsumerImpl.java:367-392`）：
    /// SUBSCRIBE 形态的路由刷新（`updateTopicSubscribeInfoWhenSubscriptionChanged`
    /// 拉 nameserver 路由）无总线，调用方已经 `update_topic_subscribe_info`
    /// 喂入，此处跳过；ASSIGN 形态同步全量任务；listeners 快照路由
    /// （缺路由即 `Err`，Java `fetchMessageQueues` 抛 `MQClientException` 同形）。
    fn operate_after_running(&self) -> Result<(), String> {
        match self.subscription_type() {
            LiteSubscriptionType::Assign => {
                let mqs = self.assigned.message_queues();
                self.sync_tasks_full(&mqs);
            }
            _ => {}
        }
        let topics: Vec<String> = self.topic_listeners.lock().unwrap().keys().cloned().collect();
        for topic in &topics {
            let mqs = self.fetch_message_queues(topic)?;
            self.topic_queues_snapshot
                .lock()
                .unwrap()
                .insert(topic.clone(), mqs);
        }
        Ok(())
    }

    /// CLUSTERING 形态内存进度写（`RemoteBrokerOffsetStore.updateOffset`
    /// `increaseOnly=false` 分支的调用方投影，见 `consumer.rs:130-147`）。
    fn update_mem_offset(&self, mq: &MessageQueue, offset: i64) {
        let mut table = self.mem_offsets.lock().unwrap();
        let entry = table.entry(mq.clone()).or_insert_with(|| AtomicI64::new(offset));
        entry.store(offset, Ordering::SeqCst);
    }

    /// 位点写双道（`DefaultLitePullConsumerImpl.updateConsumeOffset`，
    /// Java:954-957：`offsetStore.updateOffset(mq, offset, false)`）：
    /// BROADCASTING → `file_store` 内存表；CLUSTERING → `mem_offsets`。
    fn update_consume_offset_store(&self, mq: &MessageQueue, offset: i64) {
        if self.is_clustering() {
            self.update_mem_offset(mq, offset);
        } else {
            self.file_store.update_offset(mq, offset, false);
        }
    }

    /// 位点读双道（`offsetStore.readOffset(mq, type)` 的调用方投影）：
    /// BROADCASTING → `file_store.read_offset`（内存→文件回填）；
    /// CLUSTERING → `mem_offsets` 命中直返，未命中读已绑定 api
    /// （回填内存；无记录 -1，异常 -2——`RemoteBrokerOffsetStore.readOffset`
    /// `consumer.rs:149-187` 同码）。
    fn read_consume_offset_lite(&self, mq: &MessageQueue, read_type: ReadOffsetType) -> i64 {
        if !self.is_clustering() {
            return self.file_store.read_offset(mq, read_type);
        }
        if read_type != ReadOffsetType::ReadFromStore {
            if let Some(v) = self.mem_offsets.lock().unwrap().get(mq) {
                return v.load(Ordering::SeqCst);
            }
            if read_type == ReadOffsetType::ReadFromMemory {
                return -1;
            }
        }
        match self.broker_api.lock().unwrap().clone() {
            Some(api) => match api.query_consumer_offset(&self.consumer_group, &mq.topic, mq.queue_id) {
                Ok(Some(off)) => {
                    self.update_mem_offset(mq, off);
                    off
                }
                Ok(None) => -1,
                Err(e) => {
                    eprintln!("fetchConsumeOffsetFromBroker exception, {}/{}: {}", mq.topic, mq.queue_id, e);
                    -2
                }
            },
            None => {
                if read_type == ReadOffsetType::ReadFromStore {
                    -1
                } else {
                    self.mem_offsets
                        .lock()
                        .unwrap()
                        .get(mq)
                        .map(|v| v.load(Ordering::SeqCst))
                        .unwrap_or(-1)
                }
            }
        }
    }

    /// Java: `RebalanceLitePullImpl.computePullFromWhereWithException`
    /// （`RebalanceLitePullImpl.java:94-145`）的三态投影：
    /// LAST（有记录用记录；无记录重试取 0 否则 `max_offset`）/
    /// FIRST（无记录取 0）/ TIMESTAMP（无记录重试取 max 否则按时间检索）；
    /// `%RETRY%` 前缀即 `MixAll.RETRY_GROUP_TOPIC_PREFIX`；`-2` 上抛。
    fn lite_compute_pull_from_where(&self, mq: &MessageQueue, stored: i64) -> Result<i64, String> {
        if stored >= 0 {
            return Ok(stored);
        }
        if stored == -2 {
            return Err("fetchConsumeOffsetFromBroker exception".to_string());
        }
        let retry = mq.topic.starts_with(crate::common::mix_all::RETRY_GROUP_TOPIC_PREFIX);
        match self.consume_from_where() {
            ConsumeFromWhere::ConsumeFromLastOffset => {
                if retry {
                    Ok(0)
                } else {
                    self.max_offset(mq)
                }
            }
            ConsumeFromWhere::ConsumeFromFirstOffset => Ok(0),
            ConsumeFromWhere::ConsumeFromTimestamp => {
                if retry {
                    self.max_offset(mq)
                } else {
                    self.search_offset(mq, self.consume_timestamp_millis.load(Ordering::SeqCst))
                }
            }
            ConsumeFromWhere::ConsumeFromMinOffset | ConsumeFromWhere::ConsumeFromMaxOffset => Ok(-1),
        }
    }

    /// Java: `fetchConsumeOffset(mq)`（`DefaultLitePullConsumerImpl.java:681-684`，
    /// 经 `rebalanceImpl.computePullFromWhereWithException`）。
    fn fetch_consume_offset_lite(&self, mq: &MessageQueue) -> Result<i64, String> {
        let stored = self.read_consume_offset_lite(mq, ReadOffsetType::MemoryFirstThenStore);
        self.lite_compute_pull_from_where(mq, stored)
    }

    /// Java: `nextPullOffset(mq)`（`DefaultLitePullConsumerImpl.java:705-722`）：
    /// seek 优先（同步消费位点并清 seek），否则 pull 表，无记录再算起拉位点。
    fn next_pull_offset(&self, mq: &MessageQueue) -> Result<i64, String> {
        let seek = self.assigned.get_seek_offset(mq);
        if seek != -1 {
            self.assigned.update_consume_offset(mq, seek);
            self.assigned.set_seek_offset(mq, -1);
            Ok(seek)
        } else {
            let pull = self.assigned.get_pull_offset(mq);
            if pull == -1 {
                self.fetch_consume_offset_lite(mq)
            } else {
                Ok(pull)
            }
        }
    }

    /// Java: `maxOffset(mq)`（`DefaultLitePullConsumerImpl.java:620-623` +
    /// `checkServiceState`；未绑定读进程内 store，pull 面同约定）。
    pub fn max_offset(&self, mq: &MessageQueue) -> Result<i64, String> {
        self.ensure_running()?;
        if let Some(api) = self.broker_api.lock().unwrap().clone() {
            return api.get_max_offset(&mq.topic, mq.queue_id);
        }
        Ok(self
            .broker
            .message_store
            .get_max_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `minOffset(mq)`（`DefaultLitePullConsumerImpl.java:625-628` 同上）。
    pub fn min_offset(&self, mq: &MessageQueue) -> Result<i64, String> {
        self.ensure_running()?;
        if let Some(api) = self.broker_api.lock().unwrap().clone() {
            return api.get_min_offset(&mq.topic, mq.queue_id);
        }
        Ok(self
            .broker
            .message_store
            .get_min_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `searchOffset(mq, timestamp)`（`DefaultLitePullConsumerImpl.java:724-727`；
    /// 未绑定回退 max，pull 面同约定）。
    pub fn search_offset(&self, mq: &MessageQueue, timestamp: i64) -> Result<i64, String> {
        self.ensure_running()?;
        if let Some(api) = self.broker_api.lock().unwrap().clone() {
            return api.search_offset_by_timestamp(&mq.topic, mq.queue_id, timestamp);
        }
        Ok(self
            .broker
            .message_store
            .get_max_offset_in_queue(&mq.topic, mq.queue_id))
    }

    /// Java: `DefaultLitePullConsumerImpl#pull` 的 hook 段（`:925-936`，pull 面同形）：
    /// 每次返回前恰一次 `before(success=false)` → `status=CONSUME_SUCCESS` →
    /// `success=true` → `after`（无 props 组装）。
    fn fire_pull_consume_hooks(&self, mq: &MessageQueue, processed: &PullResult) {
        if !self.has_consume_message_hook() {
            return;
        }
        let mut ctx = ConsumeMessageContext {
            consumer_group: self.consumer_group.clone(),
            msg_list: processed.msg_found_list.clone(),
            mq: mq.clone(),
            success: false,
            status: None,
            mq_trace_context: None,
            props: None,
            namespace: String::new(),
        };
        self.execute_consume_hook_before(&mut ctx);
        ctx.status = Some("CONSUME_SUCCESS".to_string());
        ctx.success = true;
        self.execute_consume_hook_after(&mut ctx);
    }

    /// Java: `pull(mq, sub, offset, maxNums, timeout)` 私有重载经
    /// `pullSyncImpl(block=true)`（`DefaultLitePullConsumerImpl.java:876-915`）：
    /// 校验 + 长轮询（FOUND 即返，否则沿用同一位点重拉至
    /// `consumerTimeoutMillisWhenSuspend` 到期）+ `processPullResult` +
    /// consume hook 段（`:925-936`：`before(success=false)` →
    /// `status=CONSUME_SUCCESS` → `success=true` → `after`，每次返回前恰一次）。
    /// 偏差：`resetTopic`（命名空间剥离，本树无命名空间，空操作）省略；
    /// `msgList` 传克隆（pull 面注记同）。
    fn pull_blocking(
        &self,
        mq: &MessageQueue,
        sub: &SubscriptionData,
        offset: i64,
        max_nums: i32,
    ) -> Result<PullResult, String> {
        if offset < 0 {
            return Err("offset < 0".to_string());
        }
        if max_nums <= 0 {
            return Err("maxNums <= 0".to_string());
        }
        let filter = message_filter_for(sub);
        let kernel = self.pull_kernel.lock().unwrap().clone();
        let suspend_timeout = self.consumer_timeout_millis_when_suspend.load(Ordering::SeqCst);
        let deadline = crate::client::process_queue::now_millis() + suspend_timeout.max(0);
        loop {
            let raw = kernel(
                &self.consumer_group,
                &mq.topic,
                mq.queue_id,
                offset,
                max_nums,
                filter.as_ref(),
            )?;
            // Java `PullAPIWrapper.processPullResult`（`PullAPIWrapper.java:76-116`）
            // 不重写 `nextBeginOffset`；D1 共享 wrapper 的 `OFFSET_ILLEGAL → min`
            // 系 push 口径（D1 单测已 pin），lite 在此恢复 broker 原值——队尾
            // overflow（nextBegin = 队尾）即停留在队尾，不回绕到 min。
            let raw_next = raw.next_begin_offset;
            let mut processed = self.pull_wrapper.process_pull_result(mq, raw, sub);
            if processed.pull_status == PullStatus::OffsetIllegal {
                processed.next_begin_offset = raw_next;
            }
            if processed.pull_status == PullStatus::Found {
                self.fire_pull_consume_hooks(mq, &processed);
                return Ok(processed);
            }
            if crate::client::process_queue::now_millis() >= deadline {
                self.fire_pull_consume_hooks(mq, &processed);
                return Ok(processed);
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// Java: `PullTaskImpl.run`（`DefaultLitePullConsumerImpl.java:749-864`）
    /// 的调用方驱动形态（单任务一次执行；延迟语义由返回值承载，见
    /// `drive_pull_tasks`）。
    ///
    /// 门控顺序与 Java 同序：取消 → 暂停 → dropped/缺席 → 全局阈值 →
    /// 队列条数 → 队列字节 → span → 起拉位点（失败即 `false`，Java 按
    /// `PULL_TIME_DELAY_MILLS_ON_EXCEPTION` 重调度）→ 二次取消/dropped 检查
    /// → 订阅数据（SUBSCRIBE 缺订阅即 `false`；ASSIGN 恒 `"*"/TAG`）→ 拉取
    /// （异常即 `false`，Java 按 `pullTimeDelayMillsWhenException` 重调度）→
    /// FOUND 入队（seek 非 -1 时跳过，Java 同形）→ `updatePullOffset`
    /// （seek 非 -1 时 `update_pull_offset` 内跳过，`assigned` 守卫同形）。
    /// 返回是否执行了拉取尝试。
    fn drive_one(&self, mq: &MessageQueue) -> bool {
        let task_cancelled = self
            .tasks
            .lock()
            .unwrap()
            .get(mq)
            .map(|t| t.is_cancelled())
            .unwrap_or(true);
        if task_cancelled {
            self.tasks.lock().unwrap().remove(mq);
            return false;
        }
        if self.assigned.is_paused(mq) {
            return false;
        }
        let Some(pq) = self.assigned.get_process_queue(mq) else {
            return false;
        };
        if pq.is_dropped() {
            return false;
        }
        {
            let pending = self.consume_requests.lock().unwrap().len() as i64;
            if pending * self.pull_batch_size.load(Ordering::SeqCst) as i64
                > self.pull_threshold_for_all.load(Ordering::SeqCst)
            {
                return false;
            }
        }
        if pq.msg_count() > self.pull_threshold_for_queue.load(Ordering::SeqCst) as i64 {
            return false;
        }
        if pq.msg_size_bytes() / 1024 / 1024
            > self.pull_threshold_size_for_queue_mib.load(Ordering::SeqCst) as i64
        {
            return false;
        }
        if pq.get_max_span() > self.consume_max_span.load(Ordering::SeqCst) as i64 {
            return false;
        }
        let offset = match self.next_pull_offset(mq) {
            Ok(o) => o,
            Err(e) => {
                eprintln!("Failed to get next pull offset: {}", e);
                return false;
            }
        };
        let still_there = self
            .tasks
            .lock()
            .unwrap()
            .get(mq)
            .map(|t| !t.is_cancelled())
            .unwrap_or(false);
        if !still_there || pq.is_dropped() {
            return false;
        }
        let sub = match self.subscription_type() {
            LiteSubscriptionType::Subscribe => match self.subscription_table.lock().unwrap().get(&mq.topic).cloned() {
                Some(s) => s,
                None => {
                    eprintln!("subscription missing for {}", mq.topic);
                    return false;
                }
            },
            _ => build_subscription_data(&mq.topic, "*"),
        };
        let batch = self.pull_batch_size.load(Ordering::SeqCst);
        if batch <= 0 {
            eprintln!("pullBatchSize <= 0");
            return false;
        }
        let pulled = match self.pull_blocking(mq, &sub, offset, batch) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("An error occurred in pull message process: {}", e);
                return false;
            }
        };
        if pulled.pull_status == PullStatus::Found {
            if !pulled.msg_found_list.is_empty() && self.assigned.get_seek_offset(mq) == -1 {
                pq.put_message(pulled.msg_found_list.clone());
                self.consume_requests.lock().unwrap().push_back(ConsumeRequest {
                    message_exts: pulled.msg_found_list.clone(),
                    message_queue: mq.clone(),
                    process_queue: Arc::clone(&pq),
                });
            }
        } else if pulled.pull_status == PullStatus::OffsetIllegal {
            eprintln!("The pull request offset illegal, {:?}", mq);
        }
        if self.assigned.get_seek_offset(mq) == -1 {
            self.assigned.update_pull_offset(mq, pulled.next_begin_offset, &pq);
        }
        true
    }

    /// `PullTaskImpl.run` 调度语义的调用方投影：遍历任务快照逐个 `drive_one`，
    /// 返回实际拉取尝试数。未 `Running` 即 0（`PullTaskImpl` 只活在
    /// `scheduledThreadPoolExecutor` 存续期，Java 同形）。
    pub fn drive_pull_tasks(&self) -> usize {
        if *self.service_state.lock().unwrap() != ServiceState::Running {
            return 0;
        }
        // Java `scheduledThreadPoolExecutor` 轮询快照同形（经 `getMessageQueue` 取键）。
        let mqs: Vec<MessageQueue> = self
            .tasks
            .lock()
            .unwrap()
            .values()
            .map(|t| t.message_queue().clone())
            .collect();
        let mut n = 0;
        for mq in &mqs {
            if self.drive_one(mq) {
                n += 1;
            }
        }
        n
    }

    /// Java: `maybeAutoCommit`（`DefaultLitePullConsumerImpl.java:526-532`）：
    /// 到期即 `commitAll` 并顺延（初值 -1 故首轮必提交）。
    fn maybe_auto_commit(&self) {
        let now = crate::client::process_queue::now_millis();
        if now >= self.next_auto_commit_deadline.load(Ordering::SeqCst) {
            self.commit_all_inner();
            self.next_auto_commit_deadline.store(
                now + self.auto_commit_interval_millis.load(Ordering::SeqCst),
                Ordering::SeqCst,
            );
        }
    }

    /// Java: `commitAll`（`DefaultLitePullConsumerImpl.java:647-664`）：
    /// 逐 assigned 队列取 `getConsumerOffset`（-1 跳过；dropped 跳过）→
    /// `updateConsumeOffset`（内存/文件双道）；BROADCASTING 再
    /// `persistAll(assigned)`。异常吞掉（Java `catch (Exception)` 记错同形，
    /// 此处各 fallible 点均为内存操作/`persist_all` 静默版）。
    fn commit_all_inner(&self) {
        for mq in self.assigned.message_queues() {
            let consumer_offset = self.assigned.get_consume_offset(&mq);
            if consumer_offset == -1 {
                continue;
            }
            let drop_or_missing = self
                .assigned
                .get_process_queue(&mq)
                .map(|pq| pq.is_dropped())
                .unwrap_or(true);
            if drop_or_missing {
                continue;
            }
            self.update_consume_offset_store(&mq, consumer_offset);
        }
        if !self.is_clustering() {
            let mqs = self.assigned.message_queues();
            let set: BTreeSet<MessageQueue> = mqs.into_iter().collect();
            self.file_store.persist_all(&set);
        }
    }

    /// Java: `persistConsumerOffset`（`DefaultLitePullConsumerImpl.java:996-1012`，
    /// 经 `MQConsumerInner` 口）：SUBSCRIBE 取 rebalance 表键（此处以
    /// `assigned` 集合代理——SUBSCRIBE 形态下两者同源，见偏差），ASSIGN 取
    /// assigned 集合；`offsetStore.persistAll(mqs)`（CLUSTERING 形态 broker
    /// 双道 + 内存剪枝，`RemoteBrokerOffsetStore.persistAll`
    /// `consumer.rs:214-250` 同语义；BROADCASTING 文件落盘）。
    fn persist_consumer_offset(&self) {
        let mqs: BTreeSet<MessageQueue> = self.assigned.message_queues();
        if self.is_clustering() {
            let snapshot: Vec<(MessageQueue, i64)> = self
                .mem_offsets
                .lock()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), v.load(Ordering::SeqCst)))
                .collect();
            if let Some(api) = self.broker_api.lock().unwrap().clone() {
                for (mq, offset) in &snapshot {
                    if mqs.contains(mq) {
                        if let Err(e) = api.update_consumer_offset(
                            &self.consumer_group,
                            &mq.topic,
                            mq.queue_id,
                            *offset,
                        ) {
                            eprintln!("updateConsumeOffsetToBroker exception: {}", e);
                        }
                    }
                }
            }
            self.mem_offsets.lock().unwrap().retain(|mq, _| mqs.contains(mq));
        } else {
            self.file_store.persist_all(&mqs);
        }
    }

    /// lite 版 `doRebalance`（`MessageQueueListenerImpl.messageQueueChanged`，
    /// `DefaultLitePullConsumerImpl.java:233-250` 的调用方内联形态）：
    /// 逐订阅 topic 取路由快照分摊（广播全量；集群按已装配策略，排序语义同
    /// pull 面 `do_rebalance`；空路由/空 cids 跳过）→
    /// `updateAssignedMessageQueue(topic, divided)` +
    /// `updatePullTask(topic, divided)`（BROADCASTING 传全量，CLUSTERING 传
    /// 分摊——`mqAll/mqDivided` 参数同形）。返回各 topic 归属分配。
    pub fn do_rebalance(
        &self,
        current_cid: &str,
        all_cids: &HashMap<String, Vec<String>>,
    ) -> BTreeMap<String, Vec<MessageQueue>> {
        let clustering = self.is_clustering();
        let topics: Vec<String> = self
            .subscription_table
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        let mut out = BTreeMap::new();
        for topic in &topics {
            let mq_set = self
                .topic_subscribe_info
                .lock()
                .unwrap()
                .get(topic)
                .cloned()
                .unwrap_or_default();
            if mq_set.is_empty() {
                continue;
            }
            let allocated: Vec<MessageQueue> = if !clustering {
                let mut all = mq_set.clone();
                all.sort();
                all
            } else {
                let cids = all_cids.get(topic).cloned().unwrap_or_default();
                if cids.is_empty() {
                    continue;
                }
                let strategy = self.allocate_strategy.lock().unwrap().clone();
                let mut a = mq_set.clone();
                let mut c = cids.clone();
                a.sort();
                c.sort();
                strategy.allocate(current_cid, &a, &c)
            };
            let divided: BTreeSet<MessageQueue> = allocated.iter().cloned().collect();
            self.assigned.update_assigned_for_topic(topic, &divided);
            self.sync_tasks_for_topic(topic, &divided);
            out.insert(topic.clone(), allocated);
        }
        out
    }

    /// Java: `fetchTopicMessageQueuesAndCompare`
    /// （`DefaultLitePullConsumerImpl.java:1073-1087`）的调用方驱动形态：
    /// 逐注册 listener topic 拉取最新路由，`isSetEqual`
    /// （`DefaultLitePullConsumerImpl.java:1089-1105`：双空 true；任一
    /// 空/不等长/空集 false；否则包含判定）为 false 即更新快照并
    /// `onChanged`。返回变化的 topic 列表（可观测；Java `void`）。
    /// 首个拉取失败即 `Err`（Java 定时任务记错继续——无定时器，调用方定夺）。
    pub fn check_topic_queue_changes(&self) -> Result<Vec<String>, String> {
        let topics: Vec<String> = self.topic_listeners.lock().unwrap().keys().cloned().collect();
        let mut changed = Vec::new();
        for topic in &topics {
            let next = self.fetch_message_queues(topic)?;
            let prev = self.topic_queues_snapshot.lock().unwrap().get(topic).cloned();
            if !lite_set_equal(Some(&next), prev.as_ref()) {
                self.topic_queues_snapshot
                    .lock()
                    .unwrap()
                    .insert(topic.clone(), next.clone());
                if let Some(listener) = self.topic_listeners.lock().unwrap().get(topic).cloned() {
                    listener(topic, &next);
                }
                changed.push(topic.clone());
            }
        }
        Ok(changed)
    }
}

/// Java: `DefaultLitePullConsumerImpl.isSetEqual`
/// （`DefaultLitePullConsumerImpl.java:1089-1105`）同形判定。
fn lite_set_equal(a: Option<&BTreeSet<MessageQueue>>, b: Option<&BTreeSet<MessageQueue>>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => {
            if x.len() != y.len() || x.is_empty() || y.is_empty() {
                return false;
            }
            y.iter().all(|mq| x.contains(mq))
        }
        _ => false,
    }
}

impl LitePullConsumer for DefaultLitePullConsumer {
    /// Java: `start()`（门面 `DefaultLitePullConsumer.java:226-238` →
    /// impl `start`，`DefaultLitePullConsumerImpl.java:274-365`）：
    /// CREATE_JUST 置 START_FAILED → `checkConfig` → clustering 更名
    /// （无进程语义，跳过）→ 各 `init*`（字段构造时已就绪，见结构注释）→
    /// RUNNING → `operateAfterRunning`。失败留 START_FAILED（Java 同形），
    /// 重复 start / SHUTDOWN 后 start 即 `Err`。
    fn start(&self) -> Result<(), String> {
        {
            let mut state = self.service_state.lock().unwrap();
            if *state != ServiceState::CreateJust {
                return Err(format!(
                    "The consumer state not OK, maybe started once, {:?}",
                    *state
                ));
            }
            *state = ServiceState::StartFailed;
        }
        self.check_config()?;
        // Java: changeInstanceNameToPID（CLUSTERING）——无进程语义，跳过；
        // initMQClientFactory/initRebalanceImpl/initPullAPIWrapper/initOffsetStore/
        // mQClientFactory.start()/startScheduleTask——字段构造时就绪 + 调用方驱动，跳过。
        *self.service_state.lock().unwrap() = ServiceState::Running;
        self.operate_after_running()?;
        Ok(())
    }

    /// Java: `shutdown()`（门面 `:240-246` → impl `:252-268`）：
    /// 仅 RUNNING 落位点（`persistConsumerOffset`）后 SHUTDOWN_ALREADY；
    /// CREATE_JUST/START_FAILED 空转（Java `switch` 同形）。
    fn shutdown(&self) {
        let state = self.service_state.lock().unwrap();
        if *state == ServiceState::Running {
            drop(state);
            self.persist_consumer_offset();
            *self.service_state.lock().unwrap() = ServiceState::ShutdownAlready;
        }
    }

    /// Java: `isRunning()`（impl `:270-272`）。
    fn is_running(&self) -> bool {
        *self.service_state.lock().unwrap() == ServiceState::Running
    }

    /// Java: `subscribe(topic, subExpression)`（impl `:467-484`）：
    /// 空 topic 即 `Err`（Java 抛 `IllegalArgumentException`，此处收敛）；
    /// `setSubscriptionType(SUBSCRIBE)` 冲突即 `Err`；
    /// RUNNING 态的心跳 + 路由刷新无总线，跳过（路由调用方喂入）。
    fn subscribe(&self, topic: &str, sub_expression: &str) -> Result<(), String> {
        if topic.is_empty() {
            return Err("Topic can not be null or empty.".to_string());
        }
        self.set_subscription_type(LiteSubscriptionType::Subscribe)?;
        let sub = build_subscription_data(topic, sub_expression);
        self.subscription_table
            .lock()
            .unwrap()
            .insert(topic.to_string(), sub);
        // Java: setMessageQueueListener(MessageQueueListenerImpl) + sendHeartbeat +
        // updateTopicSubscribeInfoWhenSubscriptionChanged——rebalance/路由调用方驱动（do_rebalance）。
        Ok(())
    }

    /// Java: `subscribe(topic, selector)`（impl `:486-508`）：
    /// 空 topic 即 `Err`；`selector`（Rust 非空类型）经
    /// `build_subscription_data_with_selector` 组装（Java `FilterAPI.build` 同形）。
    fn subscribe_with_selector(
        &self,
        topic: &str,
        selector: &MessageSelector,
    ) -> Result<(), String> {
        if topic.is_empty() {
            return Err("Topic can not be null or empty.".to_string());
        }
        self.set_subscription_type(LiteSubscriptionType::Subscribe)?;
        let sub = build_subscription_data_with_selector(topic, selector);
        self.subscription_table
            .lock()
            .unwrap()
            .insert(topic.to_string(), sub);
        Ok(())
    }

    /// Java: `unsubscribe(topic)`（impl `:510-514`）：订阅摘除 +
    /// `removePullTaskCallback`（`removePullTask` 同 topic 取消摘除）+
    /// `removeAssignedMessageQueue(topic)`。
    fn unsubscribe(&self, topic: &str) {
        self.subscription_table.lock().unwrap().remove(topic);
        {
            let mut tasks = self.tasks.lock().unwrap();
            let stale: Vec<MessageQueue> =
                tasks.keys().filter(|mq| mq.topic == topic).cloned().collect();
            for mq in &stale {
                if let Some(t) = tasks.get(mq) {
                    t.set_cancelled(true);
                }
                tasks.remove(mq);
            }
        }
        self.assigned.remove_assigned_for_topic(topic);
    }

    /// Java: `assign(messageQueues)`（impl `:516-524`）：空集即 `Err`
    /// （Java 抛 `IllegalArgumentException`，此处收敛）；定型 ASSIGN；
    /// `updateAssignedMessageQueue` 全量；RUNNING 态 `updateAssignPullTask`。
    fn assign(&self, message_queues: &BTreeSet<MessageQueue>) -> Result<(), String> {
        if message_queues.is_empty() {
            return Err("Message queues can not be null or empty.".to_string());
        }
        self.set_subscription_type(LiteSubscriptionType::Assign)?;
        self.assigned.update_assigned_full(message_queues);
        if *self.service_state.lock().unwrap() == ServiceState::Running {
            self.sync_tasks_full(message_queues);
        }
        Ok(())
    }

    /// Java: `poll()`（门面 `DefaultLitePullConsumer.java:273-281` →
    /// `poll(getPollTimeoutMillis())`）。
    fn poll(&self) -> Vec<MessageExt> {
        self.poll_with_timeout(self.poll_timeout_millis.load(Ordering::SeqCst))
    }

    /// Java: `poll(timeout)`（impl `:535-571`）：`checkServiceState`/
    /// `timeout < 0` 的 unchecked 异常收敛为空 `Vec`（见节头偏差）；
    /// autoCommit 到期先 `maybeAutoCommit`；`consumeRequestCache.poll(deadline)`
    /// + dropped 跳过；命中即 `removeMessage` 推进消费位点并 `resetTopic`
    /// （无命名空间，空操作）后返回；否则 `drive_pull_tasks` 一轮再等。
    fn poll_with_timeout(&self, timeout_ms: i64) -> Vec<MessageExt> {
        if timeout_ms < 0 {
            return Vec::new();
        }
        if *self.service_state.lock().unwrap() != ServiceState::Running {
            return Vec::new();
        }
        if self.auto_commit.load(Ordering::SeqCst) {
            self.maybe_auto_commit();
        }
        let deadline = crate::client::process_queue::now_millis() + timeout_ms.max(0);
        loop {
            let req = {
                let mut q = self.consume_requests.lock().unwrap();
                let mut hit = None;
                while let Some(r) = q.pop_front() {
                    if !r.process_queue.is_dropped() {
                        hit = Some(r);
                        break;
                    }
                }
                hit
            };
            if let Some(req) = req {
                let offset = req.process_queue.remove_message(&req.message_exts);
                if offset >= 0 {
                    self.assigned.update_consume_offset(&req.message_queue, offset);
                }
                return req.message_exts;
            }
            if crate::client::process_queue::now_millis() >= deadline {
                return Vec::new();
            }
            self.drive_pull_tasks();
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// Java: `seek(mq, offset)`（impl `:581-611`）：未分配即 `Err`
    /// （SUBSCRIBE/ASSIGN 双文案，此处合一）；min/max 越界即 `Err`；
    /// `clearMessageQueueInCache`（`processQueue.clear()` + 缓存请求摘除，
    /// `ProcessQueue.clear` 见 `process_queue.rs:236-247`）→ 取消旧任务 →
    /// `setSeekOffset` → 建新任务。
    fn seek(&self, mq: &MessageQueue, offset: i64) -> Result<(), String> {
        if !self.assigned.message_queues().contains(mq) {
            return Err(format!(
                "The message queue is not in assigned list, message queue: {:?}",
                mq
            ));
        }
        let min = self.min_offset(mq)?;
        let max = self.max_offset(mq)?;
        if offset < min || offset > max {
            return Err(format!(
                "Seek offset illegal, seek offset = {}, min offset = {}, max offset = {}",
                offset, min, max
            ));
        }
        if let Some(pq) = self.assigned.get_process_queue(mq) {
            pq.clear();
        }
        self.consume_requests
            .lock()
            .unwrap()
            .retain(|r| r.message_queue != *mq);
        self.cancel_pull_task(mq);
        self.assigned.set_seek_offset(mq, offset);
        self.start_pull_task(mq);
        Ok(())
    }

    /// Java: `pause(mqs)`（impl `:573-575`）。
    fn pause(&self, mqs: &BTreeSet<MessageQueue>) {
        self.assigned.pause(mqs);
    }

    /// Java: `resume(mqs)`（impl `:577-579`）。
    fn resume(&self, mqs: &BTreeSet<MessageQueue>) {
        self.assigned.resume(mqs);
    }

    /// Java: `isAutoCommit()`（门面 `:339-346`）。
    fn is_auto_commit(&self) -> bool {
        self.auto_commit.load(Ordering::SeqCst)
    }

    /// Java: `setAutoCommit(auto)`。
    fn set_auto_commit(&self, auto: bool) {
        self.auto_commit.store(auto, Ordering::SeqCst);
    }

    /// Java: `fetchMessageQueues(topic)`（impl `:1065-1070`，
    /// `checkServiceState` + `parseMessageQueues` 命名空间剥离——无命名空间，
    /// 恒等返回；无路由即 `Err`，Java 抛 `MQClientException`）。
    fn fetch_message_queues(&self, topic: &str) -> Result<BTreeSet<MessageQueue>, String> {
        self.ensure_running()?;
        self.topic_subscribe_info
            .lock()
            .unwrap()
            .get(topic)
            .cloned()
            .filter(|mqs| !mqs.is_empty())
            .map(|mqs| mqs.into_iter().collect())
            .ok_or_else(|| format!("NO_ROUTE for topic {}", topic))
    }

    /// Java: `offsetForTimestamp`（门面 `:303-305` → impl `searchOffset`）。
    fn offset_for_timestamp(&self, mq: &MessageQueue, timestamp: i64) -> Result<i64, String> {
        self.search_offset(mq, timestamp)
    }

    /// Java: `commitSync()`（门面 `:314-337` → `commitAll`，含 `commitConsumeOffset`
    /// 兼容段——本树 `commit_all_inner` 即全量）。
    fn commit_sync(&self) {
        self.commit_all_inner();
    }

    /// Java: `committed(mq)`（impl `:686-694`）：
    /// `readOffset(MEMORY_FIRST_THEN_STORE)`；`-2` 即 `Err`
    /// （Java 抛 `MQClientException("Fetch consume offset from broker exception")`）。
    fn committed(&self, mq: &MessageQueue) -> Result<i64, String> {
        self.ensure_running()?;
        let offset = self.read_consume_offset_lite(mq, ReadOffsetType::MemoryFirstThenStore);
        if offset == -2 {
            return Err("Fetch consume offset from broker exception".to_string());
        }
        Ok(offset)
    }

    /// Java: `registerTopicMessageQueueChangeListener(topic, listener)`
    /// （impl `:1107-1131`）：空 topic 即 `Err`（Java null 抛
    /// `MQClientException`）；`listener` Rust 非空类型（Java null 校验不可达）；
    /// 已注册覆盖记 warn（`eprintln`）；RUNNING 态快照路由（失败上抛，
    /// listener 已登记——Java 先 `put` 后 `fetch` 同序）。
    fn register_topic_message_queue_change_listener(
        &self,
        topic: &str,
        listener: TopicMessageQueueChangeListener,
    ) -> Result<(), String> {
        if topic.is_empty() {
            return Err("Topic or listener is null".to_string());
        }
        if self.topic_listeners.lock().unwrap().contains_key(topic) {
            eprintln!("Topic {} had been registered, new listener will overwrite the old one", topic);
        }
        self.topic_listeners.lock().unwrap().insert(topic.to_string(), listener);
        if *self.service_state.lock().unwrap() == ServiceState::Running {
            let mqs = self.fetch_message_queues(topic)?;
            self.topic_queues_snapshot.lock().unwrap().insert(topic.to_string(), mqs);
        }
        Ok(())
    }

    /// Java: `updateNameServerAddr(newAddresses)`（impl `:203-205`，
    /// 转调 `MQClientAPIImpl.updateNameServerAddressList`）：无 remoting 地址表，
    /// 仅寄存（`update_name_server_address` 调 `api` 口本树未移植）。
    fn update_name_server_address(&self, addr: &str) {
        *self.name_server_addr.lock().unwrap() = Some(addr.to_string());
    }

    /// Java: `seekToBegin(mq)`（impl `:612-615`：`seek(mq, minOffset(mq))`）。
    fn seek_to_begin(&self, mq: &MessageQueue) -> Result<(), String> {
        let begin = self.min_offset(mq)?;
        self.seek(mq, begin)
    }

    /// Java: `seekToEnd(mq)`（impl `:617-620`：`seek(mq, maxOffset(mq))`）。
    fn seek_to_end(&self, mq: &MessageQueue) -> Result<(), String> {
        let end = self.max_offset(mq)?;
        self.seek(mq, end)
    }
}

#[cfg(test)]
mod d2_consumer_tests {
    use super::*;
    use crate::store::commit_log::MessageStoreConfig;

    fn d2_broker(suffix: &str) -> Arc<crate::broker::in_process::InProcessBroker> {
        let mut dir = std::env::temp_dir();
        dir.push(format!("rmq-d2c-{}-{}", std::process::id(), suffix));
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

    fn d2_mq(topic: &str, queue_id: i32) -> MessageQueue {
        MessageQueue {
            topic: topic.to_string(),
            broker_name: "broker-a".to_string(),
            queue_id,
        }
    }

    fn d2_put(broker: &Arc<crate::broker::in_process::InProcessBroker>, topic: &str, body: &[u8]) {
        let mut m = Message::new(topic, None, None, body.to_vec());
        broker.put_message(&mut m, 0).unwrap();
    }

    fn d2_lite(group: &str, broker: Arc<crate::broker::in_process::InProcessBroker>) -> DefaultLitePullConsumer {
        let c = DefaultLitePullConsumer::new(group, broker);
        // 长轮询短超时（`checkConfig` 要求 timeout >= suspend，同步下调两者）。
        c.set_broker_suspend_max_time_millis(50);
        c.set_consumer_timeout_millis_when_suspend(100);
        c
    }

    /// AssignedMessageQueue：缺席默认（paused=true/位点-1），pause/resume 缺席空操作。
    #[test]
    fn d2_assigned_defaults_and_pause_absent_noop() {
        let q = AssignedMessageQueue::new();
        let mq = d2_mq("T", 0);
        assert!(q.is_paused(&mq));
        assert_eq!(q.get_pull_offset(&mq), -1);
        assert_eq!(q.get_consume_offset(&mq), -1);
        assert_eq!(q.get_seek_offset(&mq), -1);
        assert!(q.get_process_queue(&mq).is_none());
        q.pause(&BTreeSet::from([mq.clone()]));
        q.resume(&BTreeSet::from([mq.clone()]));
        assert!(q.is_paused(&mq));
    }

    /// AssignedMessageQueue：topic 分配标记 stale dropped 并新增；`update_pull_offset` 引用守卫。
    #[test]
    fn d2_assigned_update_marks_stale_dropped_and_ptr_guard() {
        let q = AssignedMessageQueue::new();
        let a = d2_mq("T", 0);
        let b = d2_mq("T", 1);
        q.update_assigned_for_topic("T", &BTreeSet::from([a.clone()]));
        let pq_a = q.get_process_queue(&a).unwrap();
        assert!(!q.is_paused(&a));
        q.update_assigned_for_topic("T", &BTreeSet::from([b.clone()]));
        assert!(pq_a.is_dropped());
        assert!(q.get_process_queue(&a).is_none());
        assert!(!q.is_paused(&b));
        // 同引用更新生效。
        q.update_pull_offset(&b, 7, &q.get_process_queue(&b).unwrap());
        assert_eq!(q.get_pull_offset(&b), 7);
        // 异引用（stale ProcessQueue）更新被忽略。
        let stale = Arc::new(ProcessQueue::new());
        q.update_pull_offset(&b, 99, &stale);
        assert_eq!(q.get_pull_offset(&b), 7);
    }

    /// AssignedMessageQueue：全量更新 + topic 摘除保留他 topic。
    #[test]
    fn d2_assigned_full_update_and_remove_topic() {
        let q = AssignedMessageQueue::new();
        let t0 = d2_mq("T", 0);
        let u0 = d2_mq("U", 0);
        q.update_assigned_full(&BTreeSet::from([t0.clone(), u0.clone()]));
        assert_eq!(q.message_queues().len(), 2);
        q.update_assigned_for_topic("T", &BTreeSet::from([t0.clone()]));
        q.remove_assigned_for_topic("T");
        assert!(!q.message_queues().contains(&t0));
        assert!(q.message_queues().contains(&u0));
    }

    /// PullTaskContext：delay 缺省 200，consumer 缺省空。
    #[test]
    fn d2_pull_task_context_defaults() {
        let ctx = PullTaskContext::default();
        assert_eq!(ctx.pull_next_delay_time_millis(), 200);
        assert!(ctx.pull_consumer().is_none());
        ctx.set_pull_next_delay_time_millis(1000);
        assert_eq!(ctx.pull_next_delay_time_millis(), 1000);
    }

    struct Rec {
        calls: Mutex<Vec<(MessageQueue, i32)>>,
        panic: bool,
    }

    impl PullTaskCallback for Rec {
        fn do_pull_task(&self, mq: &MessageQueue, ctx: &PullTaskContext) {
            if self.panic {
                panic!("boom");
            }
            assert!(ctx.pull_consumer().is_some());
            self.calls.lock().unwrap().push((mq.clone(), ctx.pull_next_delay_time_millis()));
        }
    }

    fn d2_service(broker: Arc<crate::broker::in_process::InProcessBroker>) -> MQPullConsumerScheduleService {
        MQPullConsumerScheduleService::new("G-d2sched", broker)
    }

    /// ScheduleService：put/去重 + broadcast 路由全量建任务。
    #[test]
    fn d2_schedule_put_and_broadcast_changed() {
        let broker = d2_broker("sched-bc");
        let s = d2_service(broker);
        let inner = s.default_mq_pull_consumer();
        inner.set_message_model_clustering(false);
        let t = "T";
        let mqs = vec![d2_mq(t, 0), d2_mq(t, 1)];
        inner.update_topic_subscribe_info(t, mqs.clone());
        inner.register_message_queue_listener(t, Arc::new(|_, _, _| {}));
        let cb = Arc::new(Rec { calls: Mutex::new(Vec::new()), panic: false });
        s.register_pull_task_callback(t, Arc::clone(&cb) as Arc<dyn PullTaskCallback>);
        let set: BTreeSet<MessageQueue> = mqs.iter().cloned().collect();
        s.put_task(t, &set);
        assert_eq!(s.task_count(), 2);
        // 同集重放去重。
        s.put_task(t, &set);
        assert_eq!(s.task_count(), 2);
        s.message_queue_changed(t, &set, &set);
        let ran = s.run_pull_tasks();
        assert_eq!(ran.len(), 2);
        assert!(ran.iter().all(|(_, d)| *d == 200));
        assert_eq!(cb.calls.lock().unwrap().len(), 2);
    }

    /// ScheduleService：clustering 分摊裁剪 stale + 缺回调跳过（任务保留）。
    #[test]
    fn d2_schedule_clustering_division_and_stale_prune() {
        let broker = d2_broker("sched-cl");
        let s = d2_service(broker);
        let t = "T";
        let mqs = vec![d2_mq(t, 0), d2_mq(t, 1)];
        s.default_mq_pull_consumer().update_topic_subscribe_info(t, mqs.clone());
        s.default_mq_pull_consumer().register_message_queue_listener(t, Arc::new(|_, _, _| {}));
        let cb = Arc::new(Rec { calls: Mutex::new(Vec::new()), panic: false });
        s.register_pull_task_callback(t, Arc::clone(&cb) as Arc<dyn PullTaskCallback>);
        let all: BTreeSet<MessageQueue> = mqs.iter().cloned().collect();
        let one: BTreeSet<MessageQueue> = BTreeSet::from([mqs[0].clone()]);
        s.put_task(t, &all);
        s.message_queue_changed(t, &all, &one);
        assert_eq!(s.task_count(), 1);
        // 缺回调 topic 的任务被跳过但保留（Java 记 warn 留表同形）。
        let orphan_topic = "O";
        let orphan = d2_mq(orphan_topic, 0);
        s.put_task(orphan_topic, &BTreeSet::from([orphan.clone()]));
        let ran = s.run_pull_tasks();
        assert_eq!(ran.len(), 1);
        assert_eq!(ran[0].0, mqs[0]);
        assert_eq!(s.task_count(), 2);
    }

    /// ScheduleService：回调 panic 收敛延迟 200→1000 + stale 摘除后跳过。
    #[test]
    fn d2_schedule_run_panic_delay_and_stale_prune() {
        let broker = d2_broker("sched-panic");
        let s = d2_service(broker);
        let t = "T";
        let mq = d2_mq(t, 0);
        let cb = Arc::new(Rec { calls: Mutex::new(Vec::new()), panic: true });
        s.register_pull_task_callback(t, Arc::clone(&cb) as Arc<dyn PullTaskCallback>);
        s.put_task(t, &BTreeSet::from([mq.clone()]));
        let ran = s.run_pull_tasks();
        assert_eq!(ran, vec![(mq.clone(), 1000)]);
        // 同 topic 空集重放 → stale 摘除；此后无任务可跑。
        s.put_task(t, &BTreeSet::new());
        assert_eq!(s.task_count(), 0);
        assert!(s.run_pull_tasks().is_empty());
    }

    /// OffsetSerializeWrapper：编解码 roundtrip + 转义 + 未知键容忍 + 残缺报错。
    #[test]
    fn d2_offset_wrapper_codec_and_tolerance() {
        let mut w = OffsetSerializeWrapper::new();
        w.insert(d2_mq("T\"x", 3), 42);
        let s = w.to_json();
        assert!(s.contains("\\\""));
        let back = OffsetSerializeWrapper::from_json(&s).unwrap();
        assert_eq!(back.offset_table().get(&d2_mq("T\"x", 3)), Some(&42));
        let other = OffsetSerializeWrapper::from_json("{\"offsetTable\":[],\"junk\":1}").unwrap();
        assert!(other.offset_table().is_empty());
        let empty = OffsetSerializeWrapper::from_json("{}").unwrap();
        assert!(empty.offset_table().is_empty());
        assert!(OffsetSerializeWrapper::from_json("{bad").is_err());
        assert!(OffsetSerializeWrapper::from_json("{\"offsetTable\":[{\"topic\":1}]}").is_err());
    }

    /// MixAll-like 写盘：tmp→bak→主语义（二次写入后 .bak 留上一版）。
    #[test]
    fn d2_mixall_like_write_bak_cycle() {
        let mut p = std::env::temp_dir();
        p.push(format!("rmq-d2-mixall-{}-a.json", std::process::id()));
        let _ = std::fs::remove_file(&p);
        let mut bak = p.clone();
        bak.set_extension("json.bak");
        let _ = std::fs::remove_file(&bak);
        write_string_to_file_like_mixall("v1", &p).unwrap();
        write_string_to_file_like_mixall("v2", &p).unwrap();
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "v2");
        assert_eq!(std::fs::read_to_string(&bak).unwrap(), "v1");
        let _ = std::fs::remove_file(&p);
        let _ = std::fs::remove_file(&bak);
    }

    /// LocalFileOffsetStore：内存读写 + 子集落盘 + 文件回填 + 空实现群。
    #[test]
    fn d2_local_file_store_memory_and_persist_subset() {
        let mut p = std::env::temp_dir();
        p.push(format!("rmq-d2-file-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&p);
        let store = LocalFileOffsetStore::new("G-d2file", &p);
        let a = d2_mq("T", 0);
        let b = d2_mq("U", 0);
        // 空实现群。
        assert!(store.update_consume_offset_to_broker(&a, 1, false).is_ok());
        store.remove_offset(&a);
        store.persist(&a);
        store.update_offset(&a, 5, false);
        store.update_offset(&b, 9, false);
        // increaseOnly 语义：小值不覆盖，大值覆盖。
        store.update_offset(&a, 3, true);
        assert_eq!(store.read_offset(&a, ReadOffsetType::ReadFromMemory), 5);
        store.update_offset(&a, 7, true);
        assert_eq!(store.read_offset(&a, ReadOffsetType::ReadFromMemory), 7);
        // `READ_FROM_STORE` 恒重读文件（Java 同形），落盘前为 -1；内存优先命中 7。
        assert_eq!(store.read_offset(&a, ReadOffsetType::MemoryFirstThenStore), 7);
        assert_eq!(store.read_offset(&a, ReadOffsetType::ReadFromStore), -1);
        assert_eq!(store.read_offset(&d2_mq("N", 0), ReadOffsetType::ReadFromMemory), -1);
        // 仅子集落盘。
        store.persist_all(&BTreeSet::from([a.clone()]));
        let text = std::fs::read_to_string(&p).unwrap();
        assert!(!text.contains("\"U\""));
        assert!(text.contains("\"T\""));
        // 新实例 load 回填。
        let store2 = LocalFileOffsetStore::new("G-d2file", &p);
        store2.load().unwrap();
        assert_eq!(store2.read_offset(&a, ReadOffsetType::ReadFromStore), 7);
        assert_eq!(store2.read_offset(&b, ReadOffsetType::ReadFromStore), -1);
        assert_eq!(store2.clone_offset_table(None).get(&a), Some(&7));
        assert!(store2.clone_offset_table(Some("U")).get(&a).is_none());
        let _ = std::fs::remove_file(&p);
    }

    /// LitePull 缺省配置对齐门面行号注释。
    #[test]
    fn d2_lite_defaults() {
        let c = DefaultLitePullConsumer::new("G-d2lite-def", d2_broker("lite-def"));
        assert_eq!(c.broker_suspend_max_time_millis(), 20_000);
        assert_eq!(c.consumer_pull_timeout_millis(), 10_000);
        assert!(c.is_clustering());
        assert!(c.is_auto_commit());
        assert_eq!(c.pull_batch_size(), 10);
        assert_eq!(c.pull_threshold_for_queue(), 1000);
        assert_eq!(c.pull_threshold_size_for_queue_mib(), 100);
        assert_eq!(c.pull_threshold_for_all(), 10_000);
        assert_eq!(c.consume_max_span(), 2000);
        assert_eq!(c.poll_timeout_millis(), 5_000);
        assert_eq!(c.pull_thread_nums(), 20);
        assert_eq!(c.topic_metadata_check_interval_millis(), 30_000);
        assert_eq!(c.consume_from_where(), ConsumeFromWhere::ConsumeFromLastOffset);
        assert_eq!(c.pull_time_delay_millis_when_exception(), 1000);
        assert_eq!(c.consume_timestamp().len(), 14);
        assert!(!c.is_running());
        assert_eq!(c.subscription_type(), LiteSubscriptionType::None);
    }

    /// LitePull start 校验：非法组/DEFAULT 组/超时 ordering/重复 start/关后启。
    #[test]
    fn d2_lite_start_config_validation() {
        let bad = d2_lite("", d2_broker("lite-bad"));
        assert!(bad.start().is_err());
        let def = d2_lite(crate::common::mix_all::DEFAULT_CONSUMER_GROUP, d2_broker("lite-def2"));
        assert!(def.start().is_err());
        let ord = d2_lite("G-d2lite-ord", d2_broker("lite-ord"));
        ord.set_consumer_timeout_millis_when_suspend(1);
        assert!(ord.start().is_err());
        let ok = d2_lite("G-d2lite-ok", d2_broker("lite-ok"));
        ok.start().unwrap();
        assert!(ok.is_running());
        assert!(ok.start().is_err());
        ok.shutdown();
        assert!(!ok.is_running());
        assert!(ok.start().is_err());
    }

    /// LitePull 订阅/指派互斥 + 空参拒绝。
    #[test]
    fn d2_lite_subscribe_assign_conflict() {
        let c = d2_lite("G-d2lite-conf", d2_broker("lite-conf"));
        assert!(c.subscribe("", "*").is_err());
        c.subscribe("T", "*").unwrap();
        assert!(c.assign(&BTreeSet::from([d2_mq("T", 0)])).is_err());
        c.unsubscribe("T");
        let d = d2_lite("G-d2lite-conf2", d2_broker("lite-conf2"));
        assert!(d.assign(&BTreeSet::new()).is_err());
        d.assign(&BTreeSet::from([d2_mq("T", 0)])).unwrap();
        assert!(d.subscribe("T", "*").is_err());
    }

    /// LitePull 全链路：订阅→路由→start→rebalance→poll→commit→committed。
    #[test]
    fn d2_lite_poll_flow_and_commit() {
        let broker = d2_broker("lite-flow");
        for i in 0..3 {
            d2_put(&broker, "T", format!("m{}", i).as_bytes());
        }
        let c = d2_lite("G-d2lite-flow", broker);
        c.subscribe("T", "*").unwrap();
        // 存量消息：FIRST 起拉（LAST 只收 start 后新消息，Java 同语义）。
        c.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset).unwrap();
        c.update_topic_subscribe_info("T", vec![d2_mq("T", 0)]);
        c.start().unwrap();
        let mut all = HashMap::new();
        all.insert("T".to_string(), vec!["G-d2lite-flow#self".to_string()]);
        let alloc = c.do_rebalance("G-d2lite-flow#self", &all);
        assert_eq!(alloc.get("T").unwrap().len(), 1);
        let msgs = c.poll_with_timeout(3_000);
        assert_eq!(msgs.len(), 3);
        // 未提交前 committed 为 -1（内存投影）。
        assert_eq!(c.committed(&d2_mq("T", 0)).unwrap(), -1);
        c.commit_sync();
        assert_eq!(c.committed(&d2_mq("T", 0)).unwrap(), 3);
        c.shutdown();
    }

    /// LitePull BROADCASTING 走文件 store：提交落盘 + shutdown 持久化。
    #[test]
    fn d2_lite_broadcast_file_store() {
        let group = format!("G-d2lite-bc-{}", std::process::id());
        let broker = d2_broker("lite-bc");
        d2_put(&broker, "T", b"hello");
        let c = d2_lite(&group, broker);
        c.set_message_model_clustering(false);
        c.subscribe("T", "*").unwrap();
        c.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset).unwrap();
        c.update_topic_subscribe_info("T", vec![d2_mq("T", 0)]);
        c.start().unwrap();
        let mut all = HashMap::new();
        all.insert("T".to_string(), vec!["x".to_string()]);
        c.do_rebalance("x", &all);
        let msgs = c.poll_with_timeout(3_000);
        assert_eq!(msgs.len(), 1);
        c.commit_sync();
        assert_eq!(c.committed(&d2_mq("T", 0)).unwrap(), 1);
        let path = LocalFileOffsetStore::default_store_path(&group);
        assert!(path.exists());
        c.shutdown();
        assert!(path.exists());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir(path.parent().unwrap());
    }

    /// LitePull seek/pause/resume：暂停期无投递，seek 越界/未分配拒绝。
    #[test]
    fn d2_lite_seek_pause_resume() {
        let broker = d2_broker("lite-seek");
        for i in 0..4 {
            d2_put(&broker, "T", format!("s{}", i).as_bytes());
        }
        let c = d2_lite("G-d2lite-seek", broker);
        c.subscribe("T", "*").unwrap();
        c.set_consume_from_where(ConsumeFromWhere::ConsumeFromFirstOffset).unwrap();
        c.update_topic_subscribe_info("T", vec![d2_mq("T", 0)]);
        c.start().unwrap();
        let mut all = HashMap::new();
        all.insert("T".to_string(), vec!["me".to_string()]);
        c.do_rebalance("me", &all);
        let mq = d2_mq("T", 0);
        c.pause(&BTreeSet::from([mq.clone()]));
        assert!(c.poll_with_timeout(150).is_empty());
        c.resume(&BTreeSet::from([mq.clone()]));
        let msgs = c.poll_with_timeout(3_000);
        assert_eq!(msgs.len(), 4);
        assert!(c.seek(&d2_mq("N", 0), 0).is_err());
        assert!(c.seek(&mq, 999).is_err());
        c.seek(&mq, 1).unwrap();
        let msgs = c.poll_with_timeout(3_000);
        assert_eq!(msgs.len(), 3);
        c.seek_to_begin(&mq).unwrap();
        assert_eq!(c.poll_with_timeout(3_000).len(), 4);
        c.seek_to_end(&mq).unwrap();
        assert!(c.poll_with_timeout(400).is_empty());
    }

    /// LitePull listener：路由变化检测 + onChanged 回调 + 快照去重。
    #[test]
    fn d2_lite_listener_change_detect() {
        let broker = d2_broker("lite-lis");
        let c = d2_lite("G-d2lite-lis", broker);
        let fired: Arc<Mutex<Vec<BTreeSet<MessageQueue>>>> = Arc::new(Mutex::new(Vec::new()));
        let f2 = Arc::clone(&fired);
        c.subscribe("T", "*").unwrap();
        c.update_topic_subscribe_info("T", vec![d2_mq("T", 0)]);
        c.register_topic_message_queue_change_listener(
            "T",
            Arc::new(move |_, mqs| {
                f2.lock().unwrap().push(mqs.clone());
            }),
        )
        .unwrap();
        c.start().unwrap();
        assert!(c.check_topic_queue_changes().unwrap().is_empty());
        c.update_topic_subscribe_info("T", vec![d2_mq("T", 0), d2_mq("T", 1)]);
        let changed = c.check_topic_queue_changes().unwrap();
        assert_eq!(changed, vec!["T".to_string()]);
        assert_eq!(fired.lock().unwrap().len(), 1);
        assert_eq!(fired.lock().unwrap()[0].len(), 2);
        assert!(c.check_topic_queue_changes().unwrap().is_empty());
    }

    /// LitePull 错误面：未运行门 + 无路由 + consumeTimestamp 解析 + offset 透传。
    #[test]
    fn d2_lite_error_surfaces() {
        let broker = d2_broker("lite-err");
        d2_put(&broker, "T", b"x");
        let c = d2_lite("G-d2lite-err", broker);
        assert!(c.fetch_message_queues("T").is_err());
        assert!(c.committed(&d2_mq("T", 0)).is_err());
        assert!(c.set_consume_timestamp("not-a-date").is_err());
        c.set_consume_timestamp("20240102120000").unwrap();
        assert_eq!(c.consume_timestamp(), "20240102120000");
        c.subscribe("T", "*").unwrap();
        c.update_topic_subscribe_info("T", vec![d2_mq("T", 0)]);
        c.start().unwrap();
        // 未绑定 api 的 search 退化为 max（pull 面同约定）。
        let max = c.max_offset(&d2_mq("T", 0)).unwrap();
        assert_eq!(c.offset_for_timestamp(&d2_mq("T", 0), 0).unwrap(), max);
        c.update_name_server_address("127.0.0.1:9876");
    }

    /// LitePull rebalance：广播全量 vs 集群分摊。
    #[test]
    fn d2_lite_rebalance_broadcast_vs_clustering() {
        let broker = d2_broker("lite-reb");
        let c = d2_lite("G-d2lite-reb", broker);
        let mqs = vec![d2_mq("T", 0), d2_mq("T", 1)];
        c.subscribe("T", "*").unwrap();
        c.update_topic_subscribe_info("T", mqs.clone());
        c.start().unwrap();
        let mut all = HashMap::new();
        all.insert("T".to_string(), vec!["a".to_string(), "b".to_string()]);
        let out = c.do_rebalance("a", &all);
        assert_eq!(out.get("T").unwrap().len(), 1);
        c.set_message_model_clustering(false);
        let out = c.do_rebalance("a", &all);
        assert_eq!(out.get("T").unwrap().len(), 2);
    }
}

#[cfg(test)]
mod w3_hook_trace_tests {
    use super::*;
    use crate::store::commit_log::MessageStoreConfig;

    fn w3_broker(suffix: &str) -> Arc<crate::broker::in_process::InProcessBroker> {
        let mut dir = std::env::temp_dir();
        dir.push(format!("rmq-w3ht-{}-{}", std::process::id(), suffix));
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

    fn w3_mq(topic: &str, queue_id: i32) -> MessageQueue {
        MessageQueue {
            topic: topic.to_string(),
            broker_name: "broker-a".to_string(),
            queue_id,
        }
    }

    fn w3_put(broker: &Arc<crate::broker::in_process::InProcessBroker>, topic: &str, body: &[u8]) {
        let mut m = Message::new(topic, None, None, body.to_vec());
        broker.put_message(&mut m, 0).unwrap();
    }

    fn w3_host() -> std::net::SocketAddrV4 {
        "127.0.0.1:10911".parse().unwrap()
    }

    /// 记录型 consume hook（顺序 + before/after 快照；可选 panic 点）。
    struct W3RecordHook {
        events: Arc<Mutex<Vec<String>>>,
        before_snap: Arc<Mutex<Vec<(bool, Option<String>, usize)>>>,
        after_snap: Arc<Mutex<Vec<(bool, Option<String>, Option<String>)>>>,
        panic_before: bool,
        panic_after: bool,
    }

    impl ConsumeMessageHook for W3RecordHook {
        fn hook_name(&self) -> &str {
            "W3Record"
        }
        fn consume_message_before(&self, ctx: &mut ConsumeMessageContext) {
            if self.panic_before {
                panic!("w3 before boom");
            }
            self.events.lock().unwrap().push("before".to_string());
            self.before_snap.lock().unwrap().push((
                ctx.success,
                ctx.status.clone(),
                ctx.props.as_ref().map(|p| p.len()).unwrap_or(usize::MAX),
            ));
        }
        fn consume_message_after(&self, ctx: &mut ConsumeMessageContext) {
            if self.panic_after {
                panic!("w3 after boom");
            }
            self.events.lock().unwrap().push("after".to_string());
            self.after_snap.lock().unwrap().push((
                ctx.success,
                ctx.status.clone(),
                ctx.props
                    .as_ref()
                    .and_then(|p| p.get(CONSUME_CONTEXT_TYPE).cloned()),
            ));
        }
    }

    #[allow(clippy::type_complexity)]
    fn w3_record(
        panic_before: bool,
        panic_after: bool,
    ) -> (
        Arc<W3RecordHook>,
        Arc<Mutex<Vec<String>>>,
        Arc<Mutex<Vec<(bool, Option<String>, usize)>>>,
        Arc<Mutex<Vec<(bool, Option<String>, Option<String>)>>>,
    ) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let before = Arc::new(Mutex::new(Vec::new()));
        let after = Arc::new(Mutex::new(Vec::new()));
        let h = Arc::new(W3RecordHook {
            events: Arc::clone(&events),
            before_snap: Arc::clone(&before),
            after_snap: Arc::clone(&after),
            panic_before,
            panic_after,
        });
        (h, events, before, after)
    }

    /// Push：before(success=false/空props) → after(SUCCESS/CONSUME_SUCCESS/true) 有序触发。
    #[test]
    fn w3_push_consume_hooks_order_and_fields() {
        let broker = w3_broker("push-order");
        w3_put(&broker, "T", b"m1");
        let c = DefaultMQPushConsumer::new("G-w3po", broker);
        let (h, events, before, after) = w3_record(false, false);
        c.register_consume_message_hook(h);
        assert!(c.has_consume_message_hook());
        let seen: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
        let seen2 = Arc::clone(&seen);
        c.register_message_listener(Box::new(move |msgs: &[MessageExt]| {
            seen2.lock().unwrap().push(msgs.len());
        }));
        let r = c.pull_and_consume("T", 0, 32);
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(
            *events.lock().unwrap(),
            vec!["before".to_string(), "after".to_string()]
        );
        // Java `:371-380` before 形：success=false + 空 props。
        assert_eq!(*before.lock().unwrap(), vec![(false, None, 0)]);
        // Java `:416-431` after 形：props[SUCCESS] + status + success。
        assert_eq!(
            *after.lock().unwrap(),
            vec![(
                true,
                Some("CONSUME_SUCCESS".to_string()),
                Some("SUCCESS".to_string())
            )]
        );
        assert_eq!(*seen.lock().unwrap(), vec![1]);
        assert_eq!(
            c.offset_store.read_offset("G-w3po", "T", 0),
            r.next_begin_offset
        );
    }

    /// Push：监听器 panic → EXCEPTION/RECONSUME_LATER + 跳过进度提交（不向上传 panic）。
    #[test]
    fn w3_push_consume_hook_panic_listener_skips_offset() {
        let broker = w3_broker("push-panic");
        w3_put(&broker, "T", b"m1");
        let c = DefaultMQPushConsumer::new("G-w3pp", broker);
        let (h, events, _, after) = w3_record(false, false);
        c.register_consume_message_hook(h);
        c.register_message_listener(Box::new(|_: &[MessageExt]| {
            panic!("listener boom");
        }));
        let r = c.pull_and_consume("T", 0, 32);
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(
            *events.lock().unwrap(),
            vec!["before".to_string(), "after".to_string()]
        );
        assert_eq!(
            *after.lock().unwrap(),
            vec![(
                false,
                Some("RECONSUME_LATER".to_string()),
                Some("EXCEPTION".to_string())
            )]
        );
        assert_eq!(c.offset_store.read_offset("G-w3pp", "T", 0), -1);
    }

    /// Push：hook 自身 panic 被吞掉（逐钩子 `catch_unwind`），消费照常。
    #[test]
    fn w3_push_consume_hook_panic_swallowed() {
        let broker = w3_broker("push-hookpanic");
        w3_put(&broker, "T", b"m1");
        let c = DefaultMQPushConsumer::new("G-w3ph", broker);
        let (h, events, _, _) = w3_record(true, true);
        c.register_consume_message_hook(h);
        c.register_message_listener(Box::new(|_: &[MessageExt]| {}));
        let r = c.pull_and_consume("T", 0, 32);
        assert_eq!(r.pull_status, PullStatus::Found);
        assert!(events.lock().unwrap().is_empty());
        assert_eq!(
            c.offset_store.read_offset("G-w3ph", "T", 0),
            r.next_begin_offset
        );
    }

    /// Push：trace 缺省 OFF（dispatcher None + flush no-op），开启后 before/after 进队 + flush 投递。
    #[test]
    fn w3_push_trace_off_by_default_and_enable_flow() {
        let broker = w3_broker("push-trace");
        w3_put(&broker, "T", b"m1");
        let c = DefaultMQPushConsumer::new("G-w3pt", broker);
        assert!(c.trace_dispatcher().is_none());
        assert!(c.flush_trace().is_ok());
        assert!(!c.has_consume_message_hook());
        c.enable_msg_trace(None);
        assert!(c.has_consume_message_hook());
        let d = c.trace_dispatcher().expect("dispatcher on");
        c.register_message_listener(Box::new(|_: &[MessageExt]| {}));
        let r = c.pull_and_consume("T", 0, 32);
        assert_eq!(r.pull_status, PullStatus::Found);
        // before + after 双上下文进队（trace 缺省主题局内可 flush）。
        assert_eq!(d.pending_len(), 2);
        c.flush_trace().unwrap();
        assert_eq!(d.pending_len(), 0);
        assert!(!d.take_dispatched().is_empty());
    }

    /// Pull：`pullSyncImpl` hook 段（无 props；status CONSUME_SUCCESS）。
    #[test]
    fn w3_pull_sync_impl_consume_hooks() {
        let broker = w3_broker("pull-hook");
        w3_put(&broker, "T", b"m1");
        let c = DefaultMQPullConsumer::new("G-w3pull", broker);
        let (h, events, before, after) = w3_record(false, false);
        c.register_consume_message_hook(h);
        assert!(c.has_consume_message_hook());
        c.register_message_queue_listener("T", Arc::new(|_, _, _| {}));
        c.start();
        c.update_topic_subscribe_info("T", vec![w3_mq("T", 0)]);
        let r = c.pull(&w3_mq("T", 0), "*", 0, 32).expect("FOUND");
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(
            *events.lock().unwrap(),
            vec!["before".to_string(), "after".to_string()]
        );
        // Java pull 段无 props 组装：before/after 的 props 缺席标记。
        assert_eq!(*before.lock().unwrap(), vec![(false, None, usize::MAX)]);
        assert_eq!(
            *after.lock().unwrap(),
            vec![(true, Some("CONSUME_SUCCESS".to_string()), None)]
        );
        // 无 hook 路径不受影响。
        let c2 = DefaultMQPullConsumer::new("G-w3pull2", c.broker().clone());
        assert!(!c2.has_consume_message_hook());
    }

    /// Filter：hook 改动实表可见 + register 整体替换 + panic 吞错。
    #[test]
    fn w3_filter_hook_execute_and_replace() {
        struct DropAll;
        impl FilterMessageHook for DropAll {
            fn hook_name(&self) -> &str {
                "DropAll"
            }
            fn filter_message(&self, ctx: &mut FilterMessageContext<'_>) {
                ctx.msg_list.clear();
            }
        }
        struct Counter {
            n: Arc<Mutex<usize>>,
        }
        impl FilterMessageHook for Counter {
            fn hook_name(&self) -> &str {
                "Counter"
            }
            fn filter_message(&self, ctx: &mut FilterMessageContext<'_>) {
                *self.n.lock().unwrap() += 1;
                assert_eq!(ctx.consumer_group, "G-w3f");
                assert!(!ctx.unit_mode);
            }
        }
        struct PanicHook;
        impl FilterMessageHook for PanicHook {
            fn hook_name(&self) -> &str {
                "Panic"
            }
            fn filter_message(&self, _ctx: &mut FilterMessageContext<'_>) {
                panic!("filter boom");
            }
        }
        let w = PullAPIWrapper::new("G-w3f", false);
        assert!(!w.has_hook());
        w.register_filter_message_hook(vec![Arc::new(DropAll)]);
        assert!(w.has_hook());
        let sub = build_subscription_data("T", "*");
        let mk = || PullResult {
            pull_status: PullStatus::Found,
            next_begin_offset: 2,
            min_offset: 0,
            max_offset: 2,
            msg_found_list: vec![
                MessageExt::new("T", b"a".to_vec(), w3_host()),
                MessageExt::new("T", b"b".to_vec(), w3_host()),
            ],
        };
        let mq = w3_mq("T", 0);
        // DropAll 清空实表（元素级改动可见）。
        let out = w.process_pull_result(&mq, mk(), &sub);
        assert!(out.msg_found_list.is_empty());
        // 整体替换：DropAll 被 Counter 取代。
        let n = Arc::new(Mutex::new(0usize));
        w.register_filter_message_hook(vec![Arc::new(Counter { n: Arc::clone(&n) })]);
        let out = w.process_pull_result(&mq, mk(), &sub);
        assert_eq!(out.msg_found_list.len(), 2);
        assert_eq!(*n.lock().unwrap(), 1);
        // panic hook 被吞掉，列表完好。
        w.register_filter_message_hook(vec![Arc::new(PanicHook)]);
        let out = w.process_pull_result(&mq, mk(), &sub);
        assert_eq!(out.msg_found_list.len(), 2);
    }

    /// Pull：filter 注册镜像进 wrapper（processPullResult 生效）。
    #[test]
    fn w3_pull_filter_mirror_into_wrapper() {
        struct TagDrop;
        impl FilterMessageHook for TagDrop {
            fn hook_name(&self) -> &str {
                "TagDrop"
            }
            fn filter_message(&self, ctx: &mut FilterMessageContext<'_>) {
                ctx.msg_list.retain(|m| {
                    m.message
                        .get_tags()
                        .map(|t| t != "drop")
                        .unwrap_or(true)
                });
            }
        }
        let broker = w3_broker("pull-filter");
        let mut m1 = Message::new("T", Some("keep"), None, b"a".to_vec());
        broker.put_message(&mut m1, 0).unwrap();
        let c = DefaultMQPullConsumer::new("G-w3pf", broker);
        c.register_filter_message_hook(Arc::new(TagDrop));
        assert!(c.pull_wrapper().has_hook());
        c.register_message_queue_listener("T", Arc::new(|_, _, _| {}));
        c.start();
        c.update_topic_subscribe_info("T", vec![w3_mq("T", 0)]);
        let r = c.pull(&w3_mq("T", 0), "*", 0, 32).expect("FOUND");
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(r.msg_found_list.len(), 1);
        assert_eq!(
            r.msg_found_list[0].message.get_tags(),
            Some(&"keep".to_string())
        );
    }

    /// Lite：`pull_blocking` 返回前 hook 恰一次 + trace 开启链路。
    #[test]
    fn w3_lite_pull_blocking_consume_hooks_and_trace() {
        let broker = w3_broker("lite-hook");
        w3_put(&broker, "T", b"m1");
        let c = DefaultLitePullConsumer::new("G-w3lite", broker);
        c.set_broker_suspend_max_time_millis(50);
        c.set_consumer_timeout_millis_when_suspend(100);
        let (h, events, _, after) = w3_record(false, false);
        c.register_consume_message_hook(h);
        assert!(c.has_consume_message_hook());
        let mq = w3_mq("T", 0);
        let sub = build_subscription_data("T", "*");
        let r = c.pull_blocking(&mq, &sub, 0, 32).expect("FOUND");
        assert_eq!(r.pull_status, PullStatus::Found);
        assert_eq!(
            *events.lock().unwrap(),
            vec!["before".to_string(), "after".to_string()]
        );
        assert_eq!(
            *after.lock().unwrap(),
            vec![(true, Some("CONSUME_SUCCESS".to_string()), None)]
        );
        // trace 开启：再拉一次（同位点 FOUND），flush 有投递。
        assert!(c.trace_dispatcher().is_none());
        c.enable_msg_trace(None);
        assert!(c.trace_dispatcher().is_some());
        let d = c.trace_dispatcher().unwrap();
        let r2 = c.pull_blocking(&mq, &sub, 0, 32).expect("FOUND again");
        assert_eq!(r2.pull_status, PullStatus::Found);
        assert_eq!(events.lock().unwrap().len(), 4);
        c.flush_trace().unwrap();
        assert!(!d.take_dispatched().is_empty());
    }
}
