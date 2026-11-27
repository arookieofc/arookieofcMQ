//! consumer 包 —— 1:1 对齐 `org.apache.rocketmq.client.consumer`
//!
//! - `DefaultMQPushConsumer` ↔ Java 同名类（API: start / shutdown + MessageListener）
//! - `PullResult` / `PullStatus` ↔ `org.apache.rocketmq.client.consumer.PullResult`

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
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
