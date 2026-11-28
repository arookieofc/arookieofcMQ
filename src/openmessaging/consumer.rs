//! Java: `openmessaging/.../consumer/` 三文件（tag `rocketmq-all-4.9.2`）：
//! - `LocalMessageCache.java` 全文（213 行）：字段（`:46-54`）、构造
//!   （`:56-64`）、`nextPullBatchNums`（`:66-68`）、`nextPullOffset`
//!   （`:70-80`）、`updatePullOffset`（`:82-84`）、`submitConsumeRequest`
//!   （`:86-91`）、`poll×2 + 私有`（`:93-118`）、`ack×2`（`:120-140`）、
//!   `startup/shutdown`（`:142-155`）、`cleanExpireMsg`（`:157-204`）、
//!   `getLockInProcessQueue`（`:206-212`）。
//! - `PullConsumerImpl.java` 全文（185 行）：字段（`:42-50`）、构造
//!   （`:52-84`）、`attributes`（`:86-89`）、`attachQueue×2`（`:91-101`）、
//!   `detachQueue`（`:103-107`）、`receive×2`（`:109-119`）、`ack×2`
//!   （`:121-129`）、`startup`（`:132-142`）、`registerPullTaskCallback +
//!   doPullTask`（`:144-174`）、`shutdown`（`:177-184`）。
//! - `PushConsumerImpl.java` 全文（209 行）：字段（`:44-49`）、构造
//!   （`:51-80`）、`attributes`（`:82-85`）、`resume/suspend`
//!   （`:87-100`）、`isSuspended`（`:102-105`）、`attachQueue×2`
//!   （`:107-121`）、`detachQueue`（`:123-131`）、拦截器桩（`:134-142`）、
//!   `startup/shutdown`（`:144-162`）、`MessageListenerImpl`
//!   （`:164-208`）。
//!
//! OUR DEVIATIONS（见 `super::mod` 注记 §4-6）：
//! - `LinkedBlockingQueue.put/poll` → `Mutex<VecDeque> + Condvar`
//!   （阻塞 `put` 增停机唤醒；`poll(timeout)` 计时等待同形；毒丸锁内解——已注）。
//! - `scheduleAtFixedRate(cleanExpireMsg, timeout, timeout, MINUTES)`
//!   （`:143-150`）→ `std::thread` + 100ms 粒度停机轮询（周期逐字，可 join）。
//! - `FieldUtils.readDeclaredField(pq, "lockTreeMap")` 反射
//!   （`:206-212`）→ 无需（本树 `ProcessQueue` 自持 `Mutex`，调用即加锁）。
//! - `getDefaultMQPullConsumerImpl().getRebalanceImpl().getProcessQueueTable()`
//!   （`:157-159`，拉取位点表）→ 缓存自持 `BTreeMap<MessageQueue, ProcessQueue>`
//!   （进程内无 rebalance 装配；逐队列树改逐 `consumedRequest` 快照，过期判定
//!   `now - start > timeout分钟→毫秒` 逐字）。
//! - `sendMessageBack(msg, 3)`（`:195`，重试主题回投）→
//!   `pull_consumer.send_message_back(msg, 3)` 直投（broker `%RETRY%` 主题；
//!   逐队有序组内短路 `break` + 戳错 `Err` 中断整轮同形）。
//! - `MQPullConsumerScheduleService + PullTaskCallback` 后台拉取
//!   （`:144-174`）→ 调用方驱动 `pull_once`（单次 `doPullTask` 全形；无
//!   ambient executor，与 `mod` §4 调用方驱动一致）。
//! - `subscribeTable` 并发映射收敛进 `Arc<Mutex<HashMap>>`（闭包与
//!   `consume_single` 共享）。
//! - `CountDownLatch(1) + await(max(0, timeout-costs))`（`PushConsumerImpl.java`
//!   `:180-204`）→ [`ListenerAckHandle`][super::api::ListenerAckHandle]
//!   （`Arc<(Mutex<bool>, Condvar)>` 定时等待同形；`ack()` 置状态 + 释放）.
//! - `detachQueue` 的 `return null` 笔误（`PushConsumerImpl.java:131`）→ `()`.
//! - `null receive`（`:111-113/:117-118`）→ `Option::None`；构造显式接
//!   `Arc<InProcessBroker>`（§5）。

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, Mutex,
};
use std::time::Duration;

use super::api::{
    BuiltinKeys, ConsumerInterceptor, KeyValue, ListenerContext, MessageListener, OmsError,
    OmsPullConsumer, OmsPushConsumer, OMSBuiltinKeys,
};
use super::bean_utils::populate_new;
use super::config::ClientConfig;
use super::domain::{BytesMessageImpl, ConsumeRequest, NonStandardKeys};
use super::oms_util::{build_instance_name, check_direct_namesrv_access_points, msg_convert_from_rmq};
use crate::broker::in_process::InProcessBroker;
use crate::client::consumer::{
    DefaultMQPullConsumer, DefaultMQPushConsumer, PullStatus,
};
use crate::client::process_queue::ProcessQueue;
use crate::client::producer::IN_PROCESS_BROKER_NAME;
use crate::client::rebalance::MessageQueue;
use crate::common::message::{now_millis, MessageExt};

// ---------------------------------------------------------------------------
// LocalMessageCache
// ---------------------------------------------------------------------------

/// Java: `LocalMessageCache`（`LocalMessageCache.java:46-54`）。
pub struct LocalMessageCache {
    queue: Mutex<VecDeque<ConsumeRequest>>,
    not_empty: Condvar,
    not_full: Condvar,
    capacity: usize,
    consumed: Mutex<HashMap<String, ConsumeRequest>>,
    pull_offsets: Mutex<BTreeMap<MessageQueue, i64>>,
    process_queues: Mutex<BTreeMap<MessageQueue, Arc<ProcessQueue>>>,
    pull_consumer: Arc<DefaultMQPullConsumer>,
    client_config: ClientConfig,
    shutdown_flag: AtomicBool,
    cleaner: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl LocalMessageCache {
    /// Java: 构造（`LocalMessageCache.java:56-64`）： bounded 队列
    /// （`rmqPullMessageCacheCapacity`）+ 消费中表 + 位点表 + 单线程清理器.
    pub fn new(pull_consumer: Arc<DefaultMQPullConsumer>, client_config: ClientConfig) -> Self {
        let capacity = client_config.rmq_pull_message_cache_capacity().max(1) as usize;
        Self {
            queue: Mutex::new(VecDeque::new()),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            capacity,
            consumed: Mutex::new(HashMap::new()),
            pull_offsets: Mutex::new(BTreeMap::new()),
            process_queues: Mutex::new(BTreeMap::new()),
            pull_consumer,
            client_config,
            shutdown_flag: AtomicBool::new(false),
            cleaner: Mutex::new(None),
        }
    }

    /// 容量（测试观测口）。
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Java: `nextPullBatchNums`（`LocalMessageCache.java:66-68`）：
    /// `min(batchNums, remainingCapacity)`；空集（满）→ 0，调用方止拉.
    pub fn next_pull_batch_nums(&self) -> i32 {
        let remaining = self
            .capacity
            .saturating_sub(self.queue.lock().unwrap_or_else(|e| e.into_inner()).len())
            as i32;
        self.client_config
            .rmq_pull_message_batch_nums()
            .min(remaining)
    }

    /// Java: `nextPullOffset`（`LocalMessageCache.java:70-80`）：含键直返
    /// （空集守卫）；缺席则 `fetchConsumeOffset(mq, false)` + `putIfAbsent`
    /// （异常记错逐字 `:75-77`，缺席且失败 → `-1`，无 panic）。
    pub fn next_pull_offset(&self, mq: &MessageQueue) -> i64 {
        if let Some(offset) = self
            .pull_offsets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(mq)
        {
            return *offset;
        }
        match self.pull_consumer.fetch_consume_offset(mq, false) {
            Ok(offset) => {
                let mut table = self
                    .pull_offsets
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(current) = table.get(mq) {
                    *current
                } else {
                    table.insert(mq.clone(), offset);
                    offset
                }
            }
            Err(e) => {
                eprintln!("An error occurred in fetch consume offset process. {}", e);
                self.pull_offsets
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(mq)
                    .copied()
                    .unwrap_or(-1)
            }
        }
    }

    /// Java: `updatePullOffset`（`LocalMessageCache.java:82-84`）。
    pub fn update_pull_offset(&self, mq: &MessageQueue, next_offset: i64) {
        self.pull_offsets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(mq.clone(), next_offset);
    }

    /// 位点表快照（测试观测口）。
    pub fn pull_offset(&self, mq: &MessageQueue) -> Option<i64> {
        self.pull_offsets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(mq)
            .copied()
    }

    /// 队列归属 `ProcessQueue`（取或建；rebalance 表缺席时的调用方持有替代）。
    pub fn process_queue_for(&self, mq: &MessageQueue) -> Arc<ProcessQueue> {
        let mut table = self
            .process_queues
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(pq) = table.get(mq) {
            Arc::clone(pq)
        } else {
            let pq = Arc::new(ProcessQueue::new());
            table.insert(mq.clone(), Arc::clone(&pq));
            pq
        }
    }

    /// Java: `submitConsumeRequest`（`LocalMessageCache.java:86-91`，阻塞
    /// `put` + 中断吞掉逐字；停机唤醒为可 join 扩展，已注）。
    pub fn submit_consume_request(&self, req: ConsumeRequest) {
        let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        while q.len() >= self.capacity {
            if self.shutdown_flag.load(Ordering::SeqCst) {
                return;
            }
            q = self.not_full.wait(q).unwrap_or_else(|e| e.into_inner());
        }
        q.push_back(req);
        self.not_empty.notify_one();
    }

    /// Java: `poll()`（`LocalMessageCache.java:93-95`，走配置超时）。
    pub fn poll(&self) -> Option<MessageExt> {
        self.poll_with_timeout(self.client_config.operation_timeout().max(0) as u64)
    }

    /// Java: `poll(KeyValue)`（`LocalMessageCache.java:97-103`，`TIMEOUT`
    /// 覆盖，否则配置超时）。
    pub fn poll_with_properties(&self, properties: &KeyValue) -> Option<MessageExt> {
        let mut timeout = self.client_config.operation_timeout();
        if properties.contains_key(BuiltinKeys::TIMEOUT) {
            timeout = properties.get_int_or(BuiltinKeys::TIMEOUT, timeout);
        }
        self.poll_with_timeout(timeout.max(0) as u64)
    }

    /// Java: 私有 `poll(long)`（`LocalMessageCache.java:105-118`）：限时取；
    /// 命中则置消费起始戳（`:110-111`）+ 入 `consumedRequest`（`:112`).
    pub fn poll_with_timeout(&self, timeout_ms: u64) -> Option<MessageExt> {
        let deadline = now_millis().saturating_add(timeout_ms as i64);
        let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(mut req) = q.pop_front() {
                drop(q);
                self.not_full.notify_one();
                let now = now_millis();
                req.set_start_consume_time_millis(now);
                req.message_ext_mut()
                    .set_consume_start_timestamp(&now.to_string());
                let ext = req.message_ext().clone();
                self.consumed
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(ext.msg_id.clone(), req);
                return Some(ext);
            }
            let remain = deadline.saturating_sub(now_millis()).max(0) as u64;
            if remain == 0 {
                return None;
            }
            let (ng, _r) = self
                .not_empty
                .wait_timeout(q, Duration::from_millis(remain))
                .unwrap_or_else(|e| e.into_inner());
            q = ng;
        }
    }

    /// 消费中条目数（测试观测口）。
    pub fn consumed_len(&self) -> usize {
        self.consumed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Java: `ack(String)`（`LocalMessageCache.java:120-130`）：
    /// 摘消费中 → `ProcessQueue.removeMessage` → `updateConsumeOffset`
    /// （异常记错逐字 `:126-128`)。
    pub fn ack(&self, message_id: &str) {
        let req = self
            .consumed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(message_id);
        if let Some(req) = req {
            let offset = req
                .process_queue()
                .remove_message(std::slice::from_ref(req.message_ext()));
            if let Err(e) = self
                .pull_consumer
                .update_consume_offset(req.message_queue(), offset)
            {
                eprintln!("An error occurred in update consume offset process. {}", e);
            }
        }
    }

    /// Java: `ack(MessageQueue, ProcessQueue, MessageExt)`
    /// （`LocalMessageCache.java:132-140`)。
    pub fn ack_on_queue(
        &self,
        mq: &MessageQueue,
        pq: &Arc<ProcessQueue>,
        msg: &MessageExt,
    ) {
        self.consumed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&msg.msg_id);
        let offset = pq.remove_message(std::slice::from_ref(msg));
        if let Err(e) = self.pull_consumer.update_consume_offset(mq, offset) {
            eprintln!("An error occurred in update consume offset process. {}", e);
        }
    }

    /// Java: `startup`（`LocalMessageCache.java:142-150`，周期
    /// `rmqMessageConsumeTimeout` 分钟逐字；100ms 停机轮询可 join）。
    pub fn startup(self: &Arc<Self>) {
        let mut slot = self.cleaner.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_some() {
            return;
        }
        let period_ms =
            (self.client_config.rmq_message_consume_timeout() as i64).max(0) as u64 * 60 * 1000;
        self.shutdown_flag.store(false, Ordering::SeqCst);
        let this = Arc::clone(self);
        let handle = std::thread::Builder::new()
            .name("OMS_CleanExpireMsgScheduledThread".to_string())
            .spawn(move || loop {
                if period_ms == 0 {
                    std::thread::sleep(Duration::from_millis(100));
                } else {
                    let mut waited = 0u64;
                    while waited < period_ms {
                        if this.shutdown_flag.load(Ordering::SeqCst) {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(100));
                        waited = waited.saturating_add(100);
                    }
                }
                if this.shutdown_flag.load(Ordering::SeqCst) {
                    return;
                }
                // Java 调度器吞 `Throwable` 记错后下周期继续（此处记错同形）。
                if let Err(e) = this.clean_expire_msg() {
                    eprintln!("Gets expired message exception {}", e);
                }
            })
            .expect("cleaner thread spawns");
        *slot = Some(handle);
    }

    /// Java: `shutdown`（`LocalMessageCache.java:152-155`，5s 优雅停机 →
    /// 标志 + 唤醒 + join，已注）。
    pub fn shutdown(&self) {
        self.shutdown_flag.store(true, Ordering::SeqCst);
        self.not_empty.notify_all();
        self.not_full.notify_all();
        if let Some(handle) = self
            .cleaner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = handle.join();
        }
    }

    /// Java: `cleanExpireMsg`（`LocalMessageCache.java:157-204`）。
    ///
    /// 逐 `(MessageQueue, ProcessQueue)` 表项（此处为 `consumed` 快照按
    /// `MessageQueue` 分组——rebalance 位点表缺席的等价面，见文件注记）组内按
    /// `queue_offset` 升序（`TreeMap<Long, MessageExt>` 首条优先同形，
    /// `:170-177`)：首条过期（`now - parseLong(CONSUME_START_TIME)`，
    /// `:178-179` 逐字）→ `sendMessageBack(msg, 3)`（`:195`，经
    /// `pull_consumer` 走 broker 重试主题；异常记错后继续，`:199-201` 同形）+
    /// `ack(mq, pq, msg)`（`:198`，`ack_on_queue` 同形）；首条未过期/组空 →
    /// `break`（`:181-186` 有序短路）。戳缺失/非法 → `parseLong` 同形抛错
    /// （此处 `Err` 中断整轮，`:178` 未捕获；调用方记错）。
    /// 返回回投条数。
    pub fn clean_expire_msg(&self) -> Result<usize, String> {
        let timeout_ms =
            (self.client_config.rmq_message_consume_timeout() as i64).max(0) * 60 * 1000;
        let now = now_millis();
        let mut groups: BTreeMap<MessageQueue, Vec<ConsumeRequest>> = BTreeMap::new();
        for req in self
            .consumed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
        {
            groups
                .entry(req.message_queue().clone())
                .or_default()
                .push(req);
        }
        let mut sent_back = 0usize;
        for (mq, mut reqs) in groups {
            // `TreeMap` 有序首条优先同形：按队列偏移升序。
            reqs.sort_by_key(|r| r.message_ext().queue_offset);
            for req in &reqs {
                let stamp = req
                    .message_ext()
                    .get_consume_start_timestamp()
                    .cloned()
                    .ok_or_else(|| {
                        format!(
                            "consume start timestamp missing for msg {}",
                            req.message_ext().msg_id
                        )
                    })?;
                // Java `Long.parseLong`（`:178`）：非法即抛，中断整轮。
                let start: i64 = stamp.parse::<i64>().map_err(|_| {
                    format!(
                        "consume start timestamp illegal for msg {}: {}",
                        req.message_ext().msg_id,
                        stamp
                    )
                })?;
                if now - start > timeout_ms {
                    // Java `:194-201`：回投 + ack 同 `try`，异常记错后继续下一条。
                    match self.pull_consumer.send_message_back(req.message_ext(), 3) {
                        Ok(()) => {
                            self.ack_on_queue(&mq, req.process_queue(), req.message_ext());
                            sent_back += 1;
                        }
                        Err(e) => {
                            eprintln!("Send back expired msg exception {}", e);
                        }
                    }
                } else {
                    // Java `:181-186`：有序短路，本组剩余更新，无需再看。
                    break;
                }
            }
        }
        Ok(sent_back)
    }
}

// ---------------------------------------------------------------------------
// PullConsumerImpl
// ---------------------------------------------------------------------------

/// Java: `PullConsumerImpl`（`PullConsumerImpl.java:42-50`）。
pub struct PullConsumerImpl {
    properties: KeyValue,
    pull_consumer: Arc<DefaultMQPullConsumer>,
    client_config: ClientConfig,
    local_cache: Arc<LocalMessageCache>,
    attached: Mutex<HashSet<String>>,
    broker: Arc<InProcessBroker>,
    started: bool,
}

/// Java: `consumerGroup` 缺失/空抛错（`PullConsumerImpl.java:56-59`，消息逐字）。
pub const MISSING_CONSUMER_GROUP: &str =
    "Consumer Group is necessary for RocketMQ, please set it.";

impl PullConsumerImpl {
    /// Java: 构造（`PullConsumerImpl.java:52-84`）。
    ///
    /// 顺序逐字：`populate`（`:54`）→ group 检查（`:56-59`）→ 调度服务形态
    /// （调用方驱动替代，见注记）→ direct-namesrv 空检查（`:64-70`，消息逐字）
    /// → `setConsumerGroup`（`:72`）→ `setMaxReconsumeTimes`（`:74-75`）→
    /// `buildInstanceName + put(CONSUMER_ID)`（`:77-79`，实例名无槽位，落属性表）
    /// → `setLanguage(OMS)`（`:81`，无语言槽，已注）→ `LocalMessageCache`
    /// （`:83`)。
    pub fn new(properties: KeyValue, broker: Arc<InProcessBroker>) -> Result<Self, OmsError> {
        let client_config: ClientConfig = populate_new(&properties);
        let group = client_config
            .consumer_id()
            .map(str::to_string)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| OmsError::runtime(MISSING_CONSUMER_GROUP))?;
        let pull_consumer = Arc::new(DefaultMQPullConsumer::new(&group, Arc::clone(&broker)));
        check_direct_namesrv_access_points(
            client_config.access_points(),
            std::env::var("OMS_RMQ_DIRECT_NAME_SRV")
                .map(|v| v.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
        )?;
        pull_consumer.set_max_reconsume_times(client_config.rmq_max_redelivery_times());
        let mut properties = properties;
        properties.put(OMSBuiltinKeys::CONSUMER_ID, build_instance_name());
        let local_cache = Arc::new(LocalMessageCache::new(
            Arc::clone(&pull_consumer),
            client_config.clone(),
        ));
        Ok(Self {
            properties,
            pull_consumer,
            client_config,
            local_cache,
            attached: Mutex::new(HashSet::new()),
            broker,
            started: false,
        })
    }

    /// 底层拉取消费者（观测口）。
    pub fn inner_consumer(&self) -> &Arc<DefaultMQPullConsumer> {
        &self.pull_consumer
    }

    /// 本地消息缓存（观测口）。
    pub fn message_cache(&self) -> &Arc<LocalMessageCache> {
        &self.local_cache
    }

    /// 填充后配置（观测口；`PullConsumerImpl.java:42-50` 字段投影）。
    pub fn client_config(&self) -> &ClientConfig {
        &self.client_config
    }

    /// 已挂载队列快照（测试观测口）。
    pub fn attached_topics(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .attached
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect();
        out.sort();
        out
    }

    /// 共享 broker（观测口）。
    pub fn broker(&self) -> &Arc<InProcessBroker> {
        &self.broker
    }

    /// Java: `doPullTask` 单次（`PullConsumerImpl.java:145-174`，调用方驱动形）：
    /// `nextPullOffset`（`:150`）→ `pull(mq, "*", offset, batch)`（`:152-154`）
    /// → `FOUND`（`:156-167`，`pq.putMessage + submit`；空 `pq` 守卫收敛，
    /// 见注记）→ `updatePullOffset(nextBeginOffset)`（`:168`，异常记错
    /// `:169-171`)。
    ///
    /// 新队列（位点 `-1`，broker 无记录）从 `0` 起拉（`fetchConsumeOffset`
    /// 无记录语义的进程内落点，已注）。
    pub fn pull_once(&self, topic: &str, queue_id: i32) {
        let mq = MessageQueue {
            topic: topic.to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id,
        };
        let batch = self.local_cache.next_pull_batch_nums();
        if batch <= 0 {
            return;
        }
        let fetched = self.local_cache.next_pull_offset(&mq);
        let offset = if fetched < 0 { 0 } else { fetched };
        match self.pull_consumer.pull(&mq, "*", offset, batch) {
            Ok(result) => {
                if result.pull_status == PullStatus::Found {
                    let pq = self.local_cache.process_queue_for(&mq);
                    pq.put_message(result.msg_found_list.clone());
                    for msg in &result.msg_found_list {
                        self.local_cache.submit_consume_request(ConsumeRequest::new(
                            msg.clone(),
                            mq.clone(),
                            Arc::clone(&pq),
                        ));
                    }
                }
                self.local_cache
                    .update_pull_offset(&mq, result.next_begin_offset);
            }
            Err(e) => {
                eprintln!("An error occurred in pull message process. {}", e);
            }
        }
    }
}

impl super::api::ServiceLifecycle for PullConsumerImpl {
    /// Java: `startup()`（`PullConsumerImpl.java:132-142`，`scheduleService.start
    /// + localCache.startup`；`MQClientException` 包裹逐字）。
    fn startup(&mut self) -> Result<(), OmsError> {
        if !self.started {
            self.pull_consumer
                .start_checked()
                .map_err(OmsError::runtime)?;
            self.local_cache.startup();
        }
        self.started = true;
        Ok(())
    }

    /// Java: `shutdown()`（`PullConsumerImpl.java:177-184`，`localCache +
    /// scheduleService + pullConsumer` 顺序逐字；调度服务无体，已注）。
    fn shutdown(&mut self) {
        if self.started {
            self.local_cache.shutdown();
            self.pull_consumer.shutdown();
        }
        self.started = false;
    }
}

impl OmsPullConsumer for PullConsumerImpl {
    /// Java: `attributes()`（`PullConsumerImpl.java:86-89`）。
    fn attributes(&self) -> KeyValue {
        self.properties.clone()
    }

    /// Java: `attachQueue(String)`（`PullConsumerImpl.java:91-95`，注册拉取回调 →
    /// 此处记挂载 + 补订阅）。
    fn attach_queue(&mut self, queue_name: &str) {
        self.attached
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(queue_name.to_string());
        self.pull_consumer.subscription_automatically(queue_name);
    }

    /// Java: `attachQueue(String, KeyValue)`（`PullConsumerImpl.java:97-101`，
    /// 与单参同体）。
    fn attach_queue_with_attributes(&mut self, queue_name: &str, _attributes: &KeyValue) {
        self.attach_queue(queue_name);
    }

    /// Java: `detachQueue(String)`（`PullConsumerImpl.java:103-107`，摘注册表）。
    fn detach_queue(&mut self, queue_name: &str) {
        self.attached
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(queue_name);
    }

    /// Java: `receive()`（`PullConsumerImpl.java:109-113`，空 → `None`）。
    fn receive(&self) -> Option<BytesMessageImpl> {
        self.local_cache
            .poll()
            .map(|ext| msg_convert_from_rmq(&ext))
    }

    /// Java: `receive(KeyValue)`（`PullConsumerImpl.java:115-119`）。
    fn receive_with_properties(&self, properties: &KeyValue) -> Option<BytesMessageImpl> {
        self.local_cache
            .poll_with_properties(properties)
            .map(|ext| msg_convert_from_rmq(&ext))
    }

    /// Java: `ack(String)`（`PullConsumerImpl.java:121-124`）。
    fn ack(&self, message_id: &str) {
        self.local_cache.ack(message_id);
    }

    /// Java: `ack(String, KeyValue)`（`PullConsumerImpl.java:126-129`，同体）。
    fn ack_with_properties(&self, message_id: &str, _properties: &KeyValue) {
        self.ack(message_id);
    }
}

// ---------------------------------------------------------------------------
// PushConsumerImpl
// ---------------------------------------------------------------------------

/// Java: `PushConsumerImpl`（`PushConsumerImpl.java:44-49`）。
pub struct PushConsumerImpl {
    properties: KeyValue,
    push_consumer: Arc<DefaultMQPushConsumer>,
    client_config: ClientConfig,
    subscribe_table: Arc<Mutex<HashMap<String, Arc<dyn MessageListener>>>>,
    broker: Arc<InProcessBroker>,
    started: bool,
}

impl PushConsumerImpl {
    /// Java: 构造（`PushConsumerImpl.java:51-80`）。
    ///
    /// 顺序逐字：`populate`（`:54`）→ direct-namesrv 空检查（`:56-62`）→
    /// group 检查（`:64-67`，消息逐字）→ `setMaxReconsumeTimes`（`:69`）/
    /// `setConsumeTimeout`（`:70`）/`setConsumeThreadMax/Min`（`:71-72`）→
    /// `buildInstanceName + put(CONSUMER_ID)`（`:74-76`）→ `setLanguage(OMS)`
    /// （`:77`，无槽，已注）→ `registerMessageListener`（`:79`，闭包路由进
    /// [`dispatch_to_listener`]，单条语义 `:167` 同形）。
    pub fn new(properties: KeyValue, broker: Arc<InProcessBroker>) -> Result<Self, OmsError> {
        let client_config: ClientConfig = populate_new(&properties);
        check_direct_namesrv_access_points(
            client_config.access_points(),
            std::env::var("OMS_RMQ_DIRECT_NAME_SRV")
                .map(|v| v.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
        )?;
        let group = client_config
            .consumer_id()
            .map(str::to_string)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| OmsError::runtime(MISSING_CONSUMER_GROUP))?;
        let push_consumer = Arc::new(DefaultMQPushConsumer::new(&group, Arc::clone(&broker)));
        push_consumer.set_max_reconsume_times(client_config.rmq_max_redelivery_times());
        let mut cfg = push_consumer.consumer_config_snapshot();
        cfg.consume_timeout_minutes = client_config.rmq_message_consume_timeout().max(0) as u64;
        cfg.consume_thread_max = client_config.rmq_max_consume_thread_nums().max(1) as usize;
        cfg.consume_thread_min = client_config
            .rmq_min_consume_thread_nums()
            .max(1)
            .min(cfg.consume_thread_max as i32) as usize;
        push_consumer.update_consumer_config(cfg);
        let mut properties = properties;
        properties.put(OMSBuiltinKeys::CONSUMER_ID, build_instance_name());
        let subscribe_table: Arc<Mutex<HashMap<String, Arc<dyn MessageListener>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let routed = Arc::clone(&subscribe_table);
        let consume_timeout = client_config.rmq_message_consume_timeout();
        push_consumer.register_message_listener(Box::new(move |msgs: &[MessageExt]| {
            if let Some(first) = msgs.first() {
                let table = routed.lock().unwrap_or_else(|e| e.into_inner());
                match dispatch_to_listener(&table, consume_timeout, first) {
                    Ok(_) => {}
                    Err(e) => panic!("{}", e.message()),
                }
            }
        }));
        Ok(Self {
            properties,
            push_consumer,
            client_config,
            subscribe_table,
            broker,
            started: false,
        })
    }

    /// 底层推送消费者（观测口）。
    pub fn inner_consumer(&self) -> &Arc<DefaultMQPushConsumer> {
        &self.push_consumer
    }

    /// 填充后配置（观测口）。
    pub fn client_config(&self) -> &ClientConfig {
        &self.client_config
    }

    /// 共享 broker（观测口）。
    pub fn broker(&self) -> &Arc<InProcessBroker> {
        &self.broker
    }

    /// Java: `MessageListenerImpl.consumeMessage` 单条分发
    /// （`PushConsumerImpl.java:164-208`）：`msgConvert`（`:170`）→ 查订阅表，
    /// 缺席抛错（`:174-177`，消息逐字）→ 上下文预置 `RECONSUME_LATER`
    /// （`:179-182`）→ `onReceived`（`:198`）→ 计时（`:197/:199`）→
    /// `await(max(0, timeout-costs))`（`:202`，[`ListenerAckHandle`] 同形，
    /// 跨线程 `ack` 即释放）→ 取状态返回（`:206`；闭锁已落按 `CONSUME_SUCCESS`
    /// 读——Java `ack()`（`:190-195`）唯一写者且必伴随 `countDown`，跨线程
    /// `ack` 仅落闭锁不达 `properties`，此为 Java 次序的确定性等价）.
    pub fn consume_single(&self, rmq_msg: &MessageExt) -> Result<String, OmsError> {
        let table = self
            .subscribe_table
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        dispatch_to_listener(
            &table,
            self.client_config.rmq_message_consume_timeout(),
            rmq_msg,
        )
    }
}

/// Java: `MessageListenerImpl.consumeMessage` 核
/// （`PushConsumerImpl.java:166-207`，`this` 表 + 超时参数化；见上注记）。
pub fn dispatch_to_listener(
    table: &HashMap<String, Arc<dyn MessageListener>>,
    consume_timeout_minutes: i32,
    rmq_msg: &MessageExt,
) -> Result<String, OmsError> {
    let oms_msg = msg_convert_from_rmq(rmq_msg);
    let listener = table.get(&rmq_msg.message.topic).ok_or_else(|| {
        OmsError::runtime(format!(
            "The topic/queue {} isn't attached to this consumer",
            rmq_msg.message.topic
        ))
    })?;
    let mut context = ListenerContext::new();
    // Java: 监听器可在它线程 `ack`（`PushConsumerImpl.java:184-204`）：
    // 先释放句柄（`CountDownLatch` 同形），`onReceived` 返回后按剩余预算等待。
    let ack_handle = context.ack_handle();
    let begin = now_millis();
    listener.on_received(oms_msg, &mut context);
    let costs = now_millis().saturating_sub(begin);
    let await_budget_ms =
        ((consume_timeout_minutes as i64).max(0) * 60 * 1000).saturating_sub(costs.max(0));
    // Java `:202` `sync.await(max(0, timeout-costs), MILLISECONDS)`（中断按
    // `:202-204` 忽略，调用方随后按现状读状态；超时 0 即不等待）。
    let acked = ack_handle.wait_for_ack(await_budget_ms.max(0) as u64);
    // Java `:206` 读 `contextProperties`；`ack()`（`:190-195`）是唯一写
    // `CONSUME_SUCCESS` 者且必伴随 `countDown`（`:192-194`，先释放后写）——
    // 闭锁已落即按 `CONSUME_SUCCESS` 读（跨线程 `ack` 亦然，Java 次序的
    // 确定性等价）；未确认/超时按现状读（监听器直写 `properties` 的自定义
    // 状态保留，同 Java 未 ack 时不被覆盖）。
    let status = if acked {
        "CONSUME_SUCCESS".to_string()
    } else {
        context
            .attributes()
            .get_string(NonStandardKeys::MESSAGE_CONSUME_STATUS)
            .unwrap_or_else(|| "RECONSUME_LATER".to_string())
    };
    Ok(status)
}

impl super::api::ServiceLifecycle for PushConsumerImpl {
    /// Java: `startup()`（`PushConsumerImpl.java:144-155`）。
    fn startup(&mut self) -> Result<(), OmsError> {
        if !self.started {
            self.push_consumer
                .start_checked()
                .map_err(OmsError::runtime)?;
        }
        self.started = true;
        Ok(())
    }

    /// Java: `shutdown()`（`PushConsumerImpl.java:156-162`）。
    fn shutdown(&mut self) {
        if self.started {
            self.push_consumer.shutdown();
        }
        self.started = false;
    }
}

impl OmsPushConsumer for PushConsumerImpl {
    /// Java: `attributes()`（`PushConsumerImpl.java:82-85`）。
    fn attributes(&self) -> KeyValue {
        self.properties.clone()
    }

    /// Java: `resume()`（`PushConsumerImpl.java:87-90`）。
    fn resume(&self) {
        self.push_consumer.resume();
    }

    /// Java: `suspend()`（`PushConsumerImpl.java:92-95`）。
    fn suspend(&self) {
        self.push_consumer.suspend();
    }

    /// Java: `suspend(long)` 空实现（`PushConsumerImpl.java:97-100`）→ no-op.
    fn suspend_with_timeout(&self, _timeout_ms: u64) {}

    /// Java: `isSuspended()`（`PushConsumerImpl.java:102-105`）。
    fn is_suspended(&self) -> bool {
        self.push_consumer.is_paused()
    }

    /// Java: `attachQueue(String, MessageListener)`
    /// （`PushConsumerImpl.java:107-116`，记表 + `subscribe(queue, "*")`）。
    fn attach_queue(&mut self, queue_name: &str, listener: Arc<dyn MessageListener>) {
        self.subscribe_table
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(queue_name.to_string(), listener);
        self.push_consumer.subscribe(queue_name, "*");
    }

    /// Java: `attachQueue(String, MessageListener, KeyValue)`（`:118-121`，同体）。
    fn attach_queue_with_attributes(
        &mut self,
        queue_name: &str,
        listener: Arc<dyn MessageListener>,
        _attributes: &KeyValue,
    ) {
        self.attach_queue(queue_name, listener);
    }

    /// Java: `detachQueue(String)`（`PushConsumerImpl.java:123-131`；
    /// `return null` 笔误 → `()`).
    fn detach_queue(&mut self, queue_name: &str) {
        self.subscribe_table
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(queue_name);
        self.push_consumer.unsubscribe(queue_name);
    }

    /// Java: `addInterceptor` 空实现（`PushConsumerImpl.java:134-137`）。
    fn add_interceptor(&mut self, _interceptor: ConsumerInterceptor) {}

    /// Java: `removeInterceptor` 空实现（`PushConsumerImpl.java:139-142`）。
    fn remove_interceptor(&mut self, _interceptor: &ConsumerInterceptor) {}
}

#[cfg(test)]
mod tests {
    use super::super::api::{
        BuiltinKeys, MessageFactory, OmsProducer, OmsPullConsumer, OmsPushConsumer, ServiceLifecycle,
    };
    use super::super::domain::BytesMessageImpl;
    use super::super::producer::ProducerImpl;
    use super::*;
    use crate::store::commit_log::MessageStoreConfig;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn test_broker(queues: usize) -> Arc<InProcessBroker> {
        let dir = std::env::temp_dir().join(format!(
            "oms-consumer-{}-{}-{}",
            std::process::id(),
            now_millis(),
            queues
        ));
        let mut config = MessageStoreConfig::default();
        config.store_path_root_dir = dir;
        Arc::new(InProcessBroker::new(config, queues))
    }

    fn consumer_properties(group: &str) -> KeyValue {
        let mut kv = KeyValue::new();
        kv.put(crate::openmessaging::domain::NonStandardKeys::CONSUMER_GROUP, group);
        kv.put(OMSBuiltinKeys::CONSUMER_ID, group);
        kv
    }

    fn test_message_ext(topic: &str, msg_id: &str, queue_offset: i64, body: &[u8]) -> MessageExt {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 10911);
        let mut ext = MessageExt::new_with_addr(topic, body.to_vec(), addr);
        ext.msg_id = msg_id.to_string();
        ext.queue_offset = queue_offset;
        ext
    }

    struct AckListener {
        seen: Mutex<Vec<Vec<u8>>>,
    }

    impl MessageListener for AckListener {
        fn on_received(&self, message: BytesMessageImpl, context: &mut ListenerContext) {
            self.seen.lock().unwrap().push(message.body().to_vec());
            context.ack();
        }
    }

    struct NoAckListener {
        seen: Mutex<Vec<Vec<u8>>>,
    }

    impl MessageListener for NoAckListener {
        fn on_received(&self, message: BytesMessageImpl, _context: &mut ListenerContext) {
            self.seen.lock().unwrap().push(message.body().to_vec());
        }
    }

    /// Java `CountDownLatch` 跨线程语义（`PushConsumerImpl.java:184-204`）：
    /// 监听器把确认句柄递给它线程，`consumeMessage` 按预算等待后读到 SUCCESS.
    struct DelayedAckListener;

    impl MessageListener for DelayedAckListener {
        fn on_received(&self, _message: BytesMessageImpl, context: &mut ListenerContext) {
            let handle = context.ack_handle();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(50));
                handle.ack();
            });
        }
    }

    fn running_pull_consumer(group: &str, broker: &Arc<InProcessBroker>) -> Arc<DefaultMQPullConsumer> {
        let c = Arc::new(DefaultMQPullConsumer::new(group, Arc::clone(broker)));
        c.start_checked().expect("pull consumer starts");
        c
    }

    #[test]
    fn d6_cache_batch_and_offset_round_trip() {
        // `LocalMessageCache.java:66-84`：批量数/位点读写.
        let broker = test_broker(1);
        let pull = running_pull_consumer("G_CACHE_1", &broker);
        let cache = LocalMessageCache::new(pull, ClientConfig::new());
        assert_eq!(cache.next_pull_batch_nums(), 32);
        let mq = MessageQueue {
            topic: "T_CACHE".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        assert_eq!(cache.next_pull_offset(&mq), -1);
        cache.update_pull_offset(&mq, 7);
        assert_eq!(cache.next_pull_offset(&mq), 7);
        assert_eq!(cache.pull_offset(&mq), Some(7));
    }

    #[test]
    fn d6_cache_submit_poll_ack_flow() {
        // `LocalMessageCache.java:86-140`：投递/限时取/确认前推位点.
        let broker = test_broker(1);
        let pull = running_pull_consumer("G_CACHE_2", &broker);
        let cache = LocalMessageCache::new(pull, ClientConfig::new());
        let mq = MessageQueue {
            topic: "T_CACHE_ACK".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let pq = cache.process_queue_for(&mq);
        let ext = test_message_ext("T_CACHE_ACK", "M_ACK_1", 0, b"payload");
        pq.put_message(vec![ext.clone()]);
        cache.submit_consume_request(ConsumeRequest::new(ext, mq.clone(), Arc::clone(&pq)));
        let got = cache.poll_with_timeout(1000).expect("polled");
        assert_eq!(got.msg_id, "M_ACK_1");
        assert_eq!(cache.consumed_len(), 1);
        assert!(cache.poll_with_timeout(50).is_none());
        cache.ack("M_ACK_1");
        assert_eq!(cache.consumed_len(), 0);
        cache.ack("MISSING");
    }

    #[test]
    fn d6_cache_poll_stamps_consume_start_timestamp() {
        // `LocalMessageCache.java:105-118`（`:110-111` 置消费起始戳）：
        // 命中时同一毫秒串同时落 `startConsumeTimeMillis` 与返回 ext 的
        // `CONSUME_START_TIME` 属性。
        let broker = test_broker(1);
        let pull = running_pull_consumer("G_CACHE_STAMP", &broker);
        let cache = LocalMessageCache::new(pull, ClientConfig::new());
        let mq = MessageQueue {
            topic: "T_CACHE_STAMP".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let pq = cache.process_queue_for(&mq);
        let ext = test_message_ext("T_CACHE_STAMP", "M_STAMP_1", 0, b"stamp");
        pq.put_message(vec![ext.clone()]);
        cache.submit_consume_request(ConsumeRequest::new(ext, mq.clone(), Arc::clone(&pq)));
        let got = cache.poll_with_timeout(1000).expect("polled");
        let msg_id = got.msg_id.clone();
        let stamped = got
            .get_consume_start_timestamp()
            .cloned()
            .expect("consume start timestamp stamped");
        {
            let consumed = cache.consumed.lock().unwrap();
            let req = consumed.get(&msg_id).expect("consumed entry");
            assert_eq!(req.start_consume_time_millis().to_string(), stamped);
            assert_eq!(
                req.message_ext()
                    .get_consume_start_timestamp()
                    .map(String::as_str),
                Some(stamped.as_str())
            );
        }
        cache.ack(&msg_id);
        assert_eq!(cache.consumed_len(), 0);
    }

    #[test]
    fn d6_cache_clean_expire_msg_sends_back_and_breaks() {
        // `LocalMessageCache.java:157-204`：逐队有序首条扫描；过期
        // `sendMessageBack(msg, 3)`（`:195`，broker 重试主题）+ `ack`（`:198`）；
        // 首条新鲜即 `break`（`:181-186` 有序短路）。
        let broker = test_broker(1);
        let pull = running_pull_consumer("G_CACHE_3", &broker);
        let cache = LocalMessageCache::new(pull, ClientConfig::new());
        let mq = MessageQueue {
            topic: "T_CACHE_EXP".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let pq = cache.process_queue_for(&mq);
        let ext = test_message_ext("T_CACHE_EXP", "M_EXP_1", 0, b"old");
        pq.put_message(vec![ext.clone()]);
        let fresh = test_message_ext("T_CACHE_EXP", "M_FRESH", 1, b"new");
        pq.put_message(vec![fresh.clone()]);
        cache.submit_consume_request(ConsumeRequest::new(ext, mq.clone(), Arc::clone(&pq)));
        cache.submit_consume_request(ConsumeRequest::new(
            fresh,
            mq.clone(),
            Arc::clone(&pq),
        ));
        let _ = cache.poll_with_timeout(1000).expect("hand out old");
        let _ = cache.poll_with_timeout(1000).expect("hand out fresh");
        {
            let mut consumed = cache.consumed.lock().unwrap();
            let req = consumed.get_mut("M_EXP_1").unwrap();
            // 过期判定以 `CONSUME_START_TIME` 属性为准（Java `:178`
            // `parseLong(MessageAccessor.getConsumeStartTimeStamp(msg))`）。
            let backdated = (now_millis() - 16 * 60 * 1000).to_string();
            req.set_start_consume_time_millis(backdated.parse::<i64>().unwrap());
            req.message_ext_mut()
                .set_consume_start_timestamp(&backdated);
        }
        let sent = cache.clean_expire_msg().expect("clean ok");
        assert_eq!(sent, 1);
        // 过期者已 `ack` 摘除（`:198`）；新鲜者为首条即 `break`，仍在消费中。
        assert_eq!(cache.consumed_len(), 1);
        assert!(cache.consumed.lock().unwrap().contains_key("M_FRESH"));
        // 回投落 broker `%RETRY%` 主题（Java `:195` 的 `sendMessageBack` 去向）。
        let retry_topic = crate::common::mix_all::get_retry_topic("G_CACHE_3");
        let pulled = broker.get_message(&retry_topic, 0, 0, 32);
        assert_eq!(pulled.pull_status, PullStatus::Found);
        assert!(pulled
            .msg_found_list
            .iter()
            .any(|m| m.message.body == b"old"));
    }

    #[test]
    fn d6_cache_clean_expire_msg_stamp_error_propagates() {
        // `LocalMessageCache.java:178`（`Long.parseLong` 未捕获）：非法戳
        // `Err` 中断整轮（调用方记错，见 `startup` 清理线程）。
        let broker = test_broker(1);
        let pull = running_pull_consumer("G_CACHE_STAMP_ERR", &broker);
        let cache = LocalMessageCache::new(pull, ClientConfig::new());
        let mq = MessageQueue {
            topic: "T_CACHE_BAD_STAMP".to_string(),
            broker_name: IN_PROCESS_BROKER_NAME.to_string(),
            queue_id: 0,
        };
        let pq = cache.process_queue_for(&mq);
        let ext = test_message_ext("T_CACHE_BAD_STAMP", "M_BAD_1", 0, b"bad");
        pq.put_message(vec![ext.clone()]);
        cache.submit_consume_request(ConsumeRequest::new(ext, mq.clone(), Arc::clone(&pq)));
        let _ = cache.poll_with_timeout(1000).expect("hand out");
        {
            let mut consumed = cache.consumed.lock().unwrap();
            let req = consumed.get_mut("M_BAD_1").unwrap();
            req.message_ext_mut()
                .set_consume_start_timestamp("not-a-number");
        }
        let err = cache.clean_expire_msg().expect_err("非法戳应中断整轮");
        assert!(err.contains("M_BAD_1"), "实际: {}", err);
        assert_eq!(cache.consumed_len(), 1);
    }

    #[test]
    fn d6_pull_rejects_missing_consumer_group() {
        // `PullConsumerImpl.java:56-59`：group 缺失抛错逐字.
        let broker = test_broker(1);
        // `unwrap_err` 需 `T: Debug`（此两 Impl 含 `Arc` 字段无派生）→ `match` 取错。
        let err = match PullConsumerImpl::new(KeyValue::new(), broker) {
            Err(e) => e,
            Ok(_) => panic!("expected missing consumer-group error"),
        };
        assert_eq!(err.message(), MISSING_CONSUMER_GROUP);
    }

    #[test]
    fn d6_pull_attach_pull_once_receive_ack_end_to_end() {
        // `PullConsumerImpl.java:91-129/144-174`：挂载→拉取→接收→确认.
        let broker = test_broker(1);
        let producer = ProducerImpl::new(KeyValue::new(), Arc::clone(&broker)).unwrap();
        for body in [b"one".as_slice(), b"two".as_slice()] {
            let mut msg = producer.create_bytes_message("T_PULL_E2E", body.to_vec());
            producer.send(&mut msg).unwrap();
        }
        let mut pull =
            PullConsumerImpl::new(consumer_properties("G_PULL_E2E"), Arc::clone(&broker)).unwrap();
        pull.attach_queue("T_PULL_E2E");
        pull.attach_queue_with_attributes("T_PULL_E2E", &KeyValue::new());
        assert_eq!(pull.attached_topics(), vec!["T_PULL_E2E".to_string()]);
        pull.startup().unwrap();
        pull.pull_once("T_PULL_E2E", 0);
        let first = pull.receive().expect("first message");
        assert_eq!(first.body(), b"one");
        let first_id = first
            .sys_headers()
            .get_string(BuiltinKeys::MESSAGE_ID)
            .unwrap();
        assert_eq!(
            first
                .sys_headers()
                .get_string(BuiltinKeys::DESTINATION)
                .as_deref(),
            Some("T_PULL_E2E")
        );
        pull.ack(&first_id);
        let second = pull.receive().expect("second message");
        assert_eq!(second.body(), b"two");
        let second_id = second
            .sys_headers()
            .get_string(BuiltinKeys::MESSAGE_ID)
            .unwrap();
        pull.ack_with_properties(&second_id, &KeyValue::new());
        let mut timeout_kv = KeyValue::new();
        timeout_kv.put(BuiltinKeys::TIMEOUT, 100);
        assert!(pull.receive_with_properties(&timeout_kv).is_none());
        pull.detach_queue("T_PULL_E2E");
        assert!(pull.attached_topics().is_empty());
        pull.shutdown();
    }

    #[test]
    fn d6_pull_empty_topic_receives_none() {
        // 空集守卫：无消息时拉取不 panic，接收为 None.
        let broker = test_broker(1);
        let mut pull =
            PullConsumerImpl::new(consumer_properties("G_PULL_EMPTY"), Arc::clone(&broker)).unwrap();
        pull.attach_queue("T_PULL_EMPTY");
        pull.startup().unwrap();
        pull.pull_once("T_PULL_EMPTY", 0);
        assert!(pull.receive().is_none());
        pull.shutdown();
    }

    #[test]
    fn d6_push_rejects_missing_consumer_group() {
        // `PushConsumerImpl.java:64-67`：group 缺失抛错逐字.
        let broker = test_broker(1);
        let err = match PushConsumerImpl::new(KeyValue::new(), broker) {
            Err(e) => e,
            Ok(_) => panic!("expected missing consumer-group error"),
        };
        assert_eq!(err.message(), MISSING_CONSUMER_GROUP);
    }

    #[test]
    fn d6_push_attach_dispatch_ack_and_reconsume_status() {
        // `PushConsumerImpl.java:107-121/164-208`：ack→SUCCESS，不 ack→RECONSUME.
        let broker = test_broker(1);
        let mut push =
            PushConsumerImpl::new(consumer_properties("G_PUSH_1"), Arc::clone(&broker)).unwrap();
        let listener = Arc::new(AckListener {
            seen: Mutex::new(Vec::new()),
        });
        push.attach_queue("T_PUSH_1", listener.clone());
        push.attach_queue_with_attributes("T_PUSH_1", listener.clone(), &KeyValue::new());
        // 不 `startup`：订阅了尚不存在的 topic，`start_checked` 按无路由失败
        //（进程内路由守卫，已注）；分发本身不依赖启动态。
        let ext = test_message_ext("T_PUSH_1", "P1", 0, b"hi");
        assert_eq!(push.consume_single(&ext).unwrap(), "CONSUME_SUCCESS");
        assert_eq!(listener.seen.lock().unwrap().len(), 1);

        let mut props2 = consumer_properties("G_PUSH_2");
        // 不确认路径：预算 0 即不等（`PushConsumerImpl.java:202` 同形），
        // 否则默认 15 分钟预算会阻塞测试。键用 `NonStandardKeys` 点分形
        //（`BeanUtils.java:167-174` 归一 + `getMethod` :121 大小写敏感——
        // 已驼峰字面键会被归一成 `Rmqmessageconsumetimeout` 而落空，Java 同）。
        props2.put(
            NonStandardKeys::MESSAGE_CONSUME_TIMEOUT,
            "0",
        );
        let mut push2 = PushConsumerImpl::new(props2, Arc::clone(&broker)).unwrap();
        let no_ack = Arc::new(NoAckListener {
            seen: Mutex::new(Vec::new()),
        });
        push2.attach_queue("T_PUSH_1", no_ack);
        let ext2 = test_message_ext("T_PUSH_1", "P2", 1, b"hi2");
        assert_eq!(push2.consume_single(&ext2).unwrap(), "RECONSUME_LATER");
        push.shutdown();
        push2.shutdown();
    }

    #[test]
    fn d6_push_cross_thread_delayed_ack_reads_success() {
        // `PushConsumerImpl.java:184-206`：监听器返回后 `await` 预算内它线程
        // `ack` → 读到 `CONSUME_SUCCESS`（默认 15 分钟预算，50ms 延迟内释放）。
        let broker = test_broker(1);
        let mut push =
            PushConsumerImpl::new(consumer_properties("G_PUSH_DELAY"), Arc::clone(&broker)).unwrap();
        push.attach_queue("T_PUSH_DELAY", Arc::new(DelayedAckListener));
        let ext = test_message_ext("T_PUSH_DELAY", "PD", 0, b"delayed");
        assert_eq!(push.consume_single(&ext).unwrap(), "CONSUME_SUCCESS");
        push.shutdown();
    }

    #[test]
    fn d6_push_unattached_topic_errors_and_detach() {
        // `PushConsumerImpl.java:172-177/123-131`：未挂载抛错；摘除后同错.
        let broker = test_broker(1);
        let mut push =
            PushConsumerImpl::new(consumer_properties("G_PUSH_3"), Arc::clone(&broker)).unwrap();
        let ext = test_message_ext("T_PUSH_X", "PX", 0, b"x");
        let err = push.consume_single(&ext).unwrap_err();
        assert!(err
            .message()
            .contains("The topic/queue T_PUSH_X isn't attached to this consumer"));
        push.attach_queue(
            "T_PUSH_X",
            Arc::new(AckListener {
                seen: Mutex::new(Vec::new()),
            }),
        );
        assert!(push.consume_single(&ext).is_ok());
        push.detach_queue("T_PUSH_X");
        assert!(push.consume_single(&ext).is_err());
    }

    #[test]
    fn d6_push_suspend_resume_and_config_wiring() {
        // `PushConsumerImpl.java:68-105/144-162`：暂停/恢复/配置透传.
        let broker = test_broker(1);
        let mut push =
            PushConsumerImpl::new(consumer_properties("G_PUSH_4"), Arc::clone(&broker)).unwrap();
        assert!(!push.is_suspended());
        push.startup().unwrap();
        push.suspend();
        assert!(push.is_suspended());
        push.suspend_with_timeout(100);
        assert!(push.is_suspended());
        push.resume();
        assert!(!push.is_suspended());
        assert_eq!(push.client_config().rmq_max_redelivery_times(), 16);
        assert_eq!(push.client_config().rmq_message_consume_timeout(), 15);
        push.shutdown();
    }

    #[test]
    fn d6_push_broker_round_trip_dispatch() {
        // 真仓：OMS 发送 → broker 读回 → push 分发 SUCCESS.
        let broker = test_broker(1);
        let producer = ProducerImpl::new(KeyValue::new(), Arc::clone(&broker)).unwrap();
        let mut msg = producer.create_bytes_message("T_PUSH_E2E", b"e2e".to_vec());
        let sent = producer.send(&mut msg).unwrap();
        let mut push =
            PushConsumerImpl::new(consumer_properties("G_PUSH_E2E"), Arc::clone(&broker)).unwrap();
        let listener = Arc::new(AckListener {
            seen: Mutex::new(Vec::new()),
        });
        push.attach_queue("T_PUSH_E2E", listener.clone());
        let stored = push.broker().get_message("T_PUSH_E2E", 0, 0, 32);
        assert_eq!(stored.pull_status, PullStatus::Found);
        let first = &stored.msg_found_list[0];
        // 读回路径不回填 `msg_id`（store 进程内偏差，D6 外；`SendResult.msg_id`
        // 取自 `UNIQ_KEY` 属性，已注）→ 断言属性侧一致。
        assert_eq!(
            first
                .message
                .properties
                .get(crate::common::message::message_const::PROPERTY_UNIQ_KEY)
                .map(String::as_str),
            Some(sent.message_id())
        );
        assert_eq!(push.consume_single(first).unwrap(), "CONSUME_SUCCESS");
        assert_eq!(listener.seen.lock().unwrap()[0], b"e2e");
    }
}
