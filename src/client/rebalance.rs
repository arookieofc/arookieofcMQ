//! rebalance 包 —— 1:1 对齐 `org.apache.rocketmq.client.consumer.rebalance`
//!
//! 集群模式下同一个 consumerGroup 内的消费者如何瓜分一个 topic 的队列。
//! Java 版抽象类 `AllocateMessageQueueStrategy` 有多种实现：
//! - `AllocateMessageQueueAveragely` 平均连续分配（默认）
//! - `AllocateMessageQueueAveragelyByCircle` 平均轮询分配
//! - `AllocateMessageQueueByConfig` 手动配置
//! - `AllocateMachineRoomNearby` / `AllocateByMachineId` 等
//!
//! 分配语义（Java `RebalancePushImpl#rebalance`）：
//! 同 group 内所有 consumer 排序后，第 index 个 consumer 取
//! `allocate(strategy, group, consumerId, allConsumers, allQueues)` 的结果。
//!
//! 本文件约定（既有，不动）：Java 各策略 `allocate` 在空参数 / 未知消费者时
//! 抛 `IllegalArgumentException`（Averagely 约 38-44 行、ByCircle 约 38-44 行、
//! Nearby 60-68 行），Rust 统一返回空集；`consumerGroup` 参数与 `getName`
//! （Strategy 接口 36-48 行）不入 trait，详见各结构体 `name()` 注释。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::client::process_queue::ProcessQueue;

/// 对齐 Java: List<MessageQueue>（topic + broker + queueId 的最小载体）
///（`Default`：`OffsetMovedEvent` 等载荷结构体 `#[derive(Default)]` 需要）。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct MessageQueue {
    pub topic: String,
    pub broker_name: String,
    pub queue_id: i32,
}

/// Java: `MessageQueue.toString()`（`common/message/MessageQueue.java:96-98`）——
/// `MessageQueue [topic=..., brokerName=..., queueId=...]`。
impl std::fmt::Display for MessageQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "MessageQueue [topic={}, brokerName={}, queueId={}]",
            self.topic, self.broker_name, self.queue_id
        )
    }
}

/// Java: org.apache.rocketmq.client.consumer.rebalance.AllocateMessageQueueStrategy
pub trait AllocateMessageQueueStrategy {
    /// Java: allocate(consumerGroup, currentCID, mqAll, cidAll)
    ///
    /// - `mq_all`: 该 topic 的全部队列（有序）
    /// - `cid_all`: group 内全部 consumer 实例 ID（有序）
    /// 返回当前实例应消费的队列子集。
    fn allocate(
        &self,
        current_cid: &str,
        mq_all: &[MessageQueue],
        cid_all: &[String],
    ) -> Vec<MessageQueue>;
}

// ---------------------------------------------------------------------------
// AllocateMessageQueueAveragely —— 默认策略（平均连续分配）
// ---------------------------------------------------------------------------

/// Java: AllocateMessageQueueAveragely
///
/// 4 队列 / 3 消费者 → [0,1] [2] [3]（前面的消费者多拿一个，连续段）。
pub struct AllocateAveragely;

impl AllocateMessageQueueStrategy for AllocateAveragely {
    fn allocate(
        &self,
        current_cid: &str,
        mq_all: &[MessageQueue],
        cid_all: &[String],
    ) -> Vec<MessageQueue> {
        let index = match cid_all.iter().position(|c| c == current_cid) {
            Some(i) => i,
            None => return vec![], // Java: LOG.warn("consumer not in cidAll") → 空集
        };
        let mq_count = mq_all.len();
        let cid_count = cid_all.len();
        if mq_count == 0 || cid_count == 0 {
            return vec![];
        }
        // Java: mod = mqAll.size() % cidAll.size(); average = size / count
        let average = mq_count / cid_count;
        let remainder = mq_count % cid_count;
        // 前 remainder 个消费者多分一个（Java: index < mod ? average+1 : average）
        let (start, len) = if index < remainder {
            (index * (average + 1), average + 1)
        } else {
            (remainder * (average + 1) + (index - remainder) * average, average)
        };
        mq_all[start..start + len].to_vec()
    }
}

// ---------------------------------------------------------------------------
// AllocateMessageQueueAveragelyByCircle —— 轮询分配
// ---------------------------------------------------------------------------

/// Java: AllocateMessageQueueAveragelyByCircle
///
/// 4 队列 / 2 消费者 → consumer0: [0,2] consumer1: [1,3]。
pub struct AllocateAveragelyByCircle;

impl AllocateMessageQueueStrategy for AllocateAveragelyByCircle {
    fn allocate(
        &self,
        current_cid: &str,
        mq_all: &[MessageQueue],
        cid_all: &[String],
    ) -> Vec<MessageQueue> {
        let index = match cid_all.iter().position(|c| c == current_cid) {
            Some(i) => i,
            None => return vec![],
        };
        if mq_all.is_empty() || cid_all.is_empty() {
            return vec![];
        }
        // Java: for (int i = index; i < mqAll.size(); i += cidAll.size())
        mq_all
            .iter()
            .skip(index)
            .step_by(cid_all.len())
            .cloned()
            .collect()
    }
}

// ---------------------------------------------------------------------------
// AllocateMessageQueueByConfig —— 手动配置策略
// ---------------------------------------------------------------------------

/// Java: AllocateMessageQueueByConfig（`rebalance/AllocateMessageQueueByConfig.java:23-44`）
/// - `allocate` 见 Java:27-30；`getName`（"CONFIG"）见 Java:32-35；
/// - `get/setMessageQueueList` 见 Java:37-43。
///
/// 语义：返回预先手工配置的队列列表，不做任何计算（`mq_all`/`cid_all` 仅用于过滤）。
///
/// 偏差（任务明确要求，偏离 Java:29）：
/// Java 直接返回 `messageQueueList`（即使含 `mqAll` 之外的队列、即使 `mqAll` 为空、
/// 未设置时返回 null 即 NPE）；Rust 仅返回配置中同时存在于 `mq_all` 的队列
/// （越界忽略，保持配置原顺序），`mq_all` 为空或未配置时返回空集
/// （满足“空队列返回空”边角；未配置对应 Java null 字段，Rust 用空 Vec 无 null）。
#[derive(Debug, Clone, Default)]
pub struct AllocateMessageQueueByConfig {
    message_queue_list: Vec<MessageQueue>,
}

impl AllocateMessageQueueByConfig {
    /// Java：隐式无参构造（字段初值 null → Rust 为空 Vec，见结构体偏差注释）。
    pub fn new() -> Self {
        Self {
            message_queue_list: Vec::new(),
        }
    }

    /// Java:37-39 `getMessageQueueList`
    pub fn message_queue_list(&self) -> &[MessageQueue] {
        &self.message_queue_list
    }

    /// Java:41-43 `setMessageQueueList`
    pub fn set_message_queue_list(&mut self, list: Vec<MessageQueue>) {
        self.message_queue_list = list;
    }

    /// Java:32-35 `getName` → "CONFIG"
    pub fn name(&self) -> &'static str {
        "CONFIG"
    }
}

impl AllocateMessageQueueStrategy for AllocateMessageQueueByConfig {
    fn allocate(
        &self,
        _current_cid: &str,
        mq_all: &[MessageQueue],
        _cid_all: &[String],
    ) -> Vec<MessageQueue> {
        // 空队列返回空（Java:29 会原样返回配置；偏差见结构体注释）。
        if mq_all.is_empty() {
            return vec![];
        }
        // 越界忽略：只保留配置中同时在 mq_all 里的队列，保持配置原顺序。
        self.message_queue_list
            .iter()
            .filter(|q| mq_all.contains(q))
            .cloned()
            .collect()
    }
}

// ---------------------------------------------------------------------------
// AllocateMessageQueueByMachineRoom —— 按机房名前缀过滤后再平均分
// ---------------------------------------------------------------------------

/// 对齐 Java `String.split("@")`（limit=0，ByMachineRoom.java:41 用法）：
/// 按 '@' 切分后剔除尾部空串。Rust `str::split` 会保留尾部空串，
/// 直接用会导致偏差（例："room@" Java 切出长度为 1，Rust 原生切出长度为 2；
/// "a@b@" Java 切出 ["a","b"] 长度 2，Rust 原生长度 3）。
/// 唯一残留差异："@" 本体 Java 切出长度 0、此处长度 1，但过滤条件要求长度为 2，
/// 两种结果都不命中，分配输出一致（偏差已消除，特此说明）。
fn java_split_broker_name(name: &str) -> Vec<&str> {
    let mut parts: Vec<&str> = name.split('@').collect();
    while parts.len() > 1 && parts.last().is_some_and(|s| s.is_empty()) {
        parts.pop();
    }
    parts
}

/// Java: AllocateMessageQueueByMachineRoom（`rebalance/AllocateMessageQueueByMachineRoom.java:28-72`）
/// - `allocate` 见 Java:31-58；`getName`（"MACHINE_ROOM"）见 Java:60-63；
/// - `get/setConsumeridcs` 见 Java:65-71。
///
/// 语义：只保留 broker 名形如“机房名前缀@...”且前缀在 `consumeridcs` 中的队列
/// （Java:39-45），再按 `cid_all` 人数平均分（Java:47-56）。
/// 注意余数分配与 Averagely 的连续段不同：每人先拿 `mod` 个连续队列
/// （`start = mod * index`，Java:49-53），前 `rem` 个人各再补 1 个尾部队列
/// （下标 `index + mod * cidSize`，Java:54-56），例 5 队列 / 3 人 →
/// [p0,p3] [p1,p4] [p2]。
///
/// 偏差：Java `consumeridcs` 可为 null（此时 42 行 NPE）；Rust 用空 `HashSet`
/// （无 null），空集即过滤掉全部、返回空集。
#[derive(Debug, Clone, Default)]
pub struct AllocateMessageQueueByMachineRoom {
    consumer_idcs: HashSet<String>,
}

impl AllocateMessageQueueByMachineRoom {
    /// Java：隐式无参构造（`consumeridcs` 初值 null → Rust 为空集，见结构体偏差注释）。
    pub fn new() -> Self {
        Self {
            consumer_idcs: HashSet::new(),
        }
    }

    /// Java:65-67 `getConsumeridcs`
    pub fn consumer_idcs(&self) -> &HashSet<String> {
        &self.consumer_idcs
    }

    /// Java:69-71 `setConsumeridcs`
    pub fn set_consumer_idcs(&mut self, idcs: HashSet<String>) {
        self.consumer_idcs = idcs;
    }

    /// Java:60-63 `getName` → "MACHINE_ROOM"
    pub fn name(&self) -> &'static str {
        "MACHINE_ROOM"
    }
}

impl AllocateMessageQueueStrategy for AllocateMessageQueueByMachineRoom {
    fn allocate(
        &self,
        current_cid: &str,
        mq_all: &[MessageQueue],
        cid_all: &[String],
    ) -> Vec<MessageQueue> {
        // Java:35-38 当前消费者不在组内 → 空集（`indexOf < 0`）。
        let current_index = match cid_all.iter().position(|c| c == current_cid) {
            Some(i) => i,
            None => return vec![],
        };
        // Java:39-45 机房名前缀过滤：broker 名 "@" 切分后长度为 2 且前缀命中。
        let mut premq_all: Vec<MessageQueue> = Vec::new();
        for mq in mq_all {
            let temp = java_split_broker_name(&mq.broker_name);
            if temp.len() == 2 && self.consumer_idcs.contains(temp[0]) {
                premq_all.push(mq.clone());
            }
        }
        // cid_all 为空时上文 position 必为 None 已返回，此处除数非零；
        // premq 为空时 mod/rem 均为 0，自然返回空集（空队列返回空）。
        if cid_all.is_empty() {
            return vec![];
        }
        // Java:47-56 平均分（含余数补尾）。
        let mod_size = premq_all.len() / cid_all.len();
        let rem = premq_all.len() % cid_all.len();
        let start_index = mod_size * current_index;
        let end_index = start_index + mod_size;
        let mut result = Vec::new();
        // 下标安全性（与 Java 一致必然成立）：current_index < cid 数，
        // 故 end_index <= mod * cid数 <= premq 长度。
        for i in start_index..end_index {
            result.push(premq_all[i].clone());
        }
        if rem > current_index {
            // 尾部补位下标 current_index + mod * cid数 < mod * cid数 + rem = premq 长度，安全。
            result.push(premq_all[current_index + mod_size * cid_all.len()].clone());
        }
        result
    }
}

// ---------------------------------------------------------------------------
// AllocateMachineRoomNearby —— 同机房就近优先 + 无存活消费者机房兜底均分
// ---------------------------------------------------------------------------

/// Java: AllocateMachineRoomNearby.MachineRoomResolver（`rebalance/AllocateMachineRoomNearby.java:139-143`）
/// 用于判定队列 / 消费者各部署在哪个机房；Java 约定返回值不能为 null。
pub trait MachineRoomResolver {
    /// Java:140 `brokerDeployIn(MessageQueue)`
    fn broker_deploy_in(&self, mq: &MessageQueue) -> String;
    /// Java:142 `consumerDeployIn(String clientID)`
    fn consumer_deploy_in(&self, client_id: &str) -> String;
}

/// Java: AllocateMachineRoomNearby（`rebalance/AllocateMachineRoomNearby.java:37-144`）
/// - 构造空检查见 Java:43-55；`allocate` 见 Java:57-125；
/// - `getName` 见 Java:127-130（"MACHINE_ROOM_NEARBY-" + 内层策略名）。
///
/// 语义：同机房的队列优先只分给同机房的存活消费者（用内层策略在机房内部分配，
/// Java:109-115）；没有存活消费者的机房的队列则由全体消费者兜底均分
/// （Java:117-122）。有机房但非当前机房、且该机房有存活消费者时，
/// 那些队列不归当前消费者（就近独占）。

/// 偏差：
/// （1）Java 构造对 null 内层策略 / null 解析器抛 NullPointerException
/// （Java:45-51）；Rust 无 null，调用方必须传入有效实例，无对应检查。
/// （2）Java 空参数 / 空机房名抛 IllegalArgumentException
/// （Java:60-68、89、103），未知消费者记日志返空（Java:71-77）；
/// Rust 统一返回空集，沿用本文件既有约定（Averagely 同理）。
/// （3）`name()` 仅返回 "MACHINE_ROOM_NEARBY" 前缀；Java:128-130 会拼接
/// 内层策略名，因本文件 trait 无 `getName` 既有约定（Strategy 接口 48 行），
/// 无法泛型获取内层名。
#[derive(Debug)]
pub struct AllocateMachineRoomNearby<S, R> {
    inner: S,
    resolver: R,
}

impl<S, R> AllocateMachineRoomNearby<S, R> {
    /// Java:43-55 构造（null 检查偏差见结构体注释）。
    pub fn new(inner: S, resolver: R) -> Self {
        Self { inner, resolver }
    }

    /// 前缀对齐 Java:127-130 `getName`（后缀偏差见结构体注释）。
    pub fn name(&self) -> &'static str {
        "MACHINE_ROOM_NEARBY"
    }
}

impl<S: AllocateMessageQueueStrategy, R: MachineRoomResolver> AllocateMessageQueueStrategy
    for AllocateMachineRoomNearby<S, R>
{
    fn allocate(
        &self,
        current_cid: &str,
        mq_all: &[MessageQueue],
        cid_all: &[String],
    ) -> Vec<MessageQueue> {
        // Java:60-77 参数校验（Rust 统一返空，偏差见结构体注释）。
        if current_cid.is_empty() || mq_all.is_empty() || cid_all.is_empty() {
            return vec![];
        }
        if !cid_all.contains(&current_cid.to_string()) {
            return vec![];
        }

        // Java:79-91 按机房分组队列（TreeMap → BTreeMap，同样按键有序；
        // 空机房名 Java:89 抛错，Rust 返空）。
        let mut mr2mq: BTreeMap<String, Vec<MessageQueue>> = BTreeMap::new();
        for mq in mq_all {
            let room = self.resolver.broker_deploy_in(mq);
            if room.is_empty() {
                return vec![];
            }
            mr2mq.entry(room).or_default().push(mq.clone());
        }

        // Java:93-105 按机房分组消费者（空机房名 Java:103 抛错，Rust 返空）。
        let mut mr2c: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for cid in cid_all {
            let room = self.resolver.consumer_deploy_in(cid);
            if room.is_empty() {
                return vec![];
            }
            mr2c.entry(room).or_default().push(cid.clone());
        }

        let mut result = Vec::new();

        // Java:109-115 同机房优先：取出当前机房的队列，用内层策略在
        // “同机房队列 × 同机房消费者”范围内分配（注意内层 cid 列表是机房内子集）。
        let current_room = self.resolver.consumer_deploy_in(current_cid);
        if let Some(mq_in_room) = mr2mq.remove(&current_room) {
            if !mq_in_room.is_empty() {
                if let Some(cid_in_room) = mr2c.get(&current_room) {
                    result.extend(self.inner.allocate(current_cid, &mq_in_room, cid_in_room));
                }
            }
        }

        // Java:117-122 兜底：仍在表中的机房（已排除当前机房）若无存活消费者，
        // 其队列由全体消费者用内层策略均分；BTreeMap 迭代有序，对齐 TreeMap。
        for (room, mqs) in mr2mq.iter() {
            if !mr2c.contains_key(room) {
                result.extend(self.inner.allocate(current_cid, mqs, cid_all));
            }
        }
        result
    }
}

/// Java: RebalancePushImpl#rebalance 的核心分摊 —— 排序 + 策略调用。
///
/// 真实场景中 allConsumers 来自 broker 的
/// GET_CONSUMER_LIST_BY_GROUP；此处直接传入已排序的列表。
pub fn rebalance<S: AllocateMessageQueueStrategy>(
    strategy: &S,
    current_cid: &str,
    mq_all: &mut Vec<MessageQueue>,
    cid_all: &mut Vec<String>,
) -> Vec<MessageQueue> {
    // Java: sortByQueue / sort（排序保证所有实例视图一致）
    mq_all.sort();
    cid_all.sort();
    strategy.allocate(current_cid, mq_all, cid_all)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queues(topic: &str, n: usize) -> Vec<MessageQueue> {
        (0..n as i32)
            .map(|i| MessageQueue {
                topic: topic.to_string(),
                broker_name: "broker-a".to_string(),
                queue_id: i,
            })
            .collect()
    }

    fn cids(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("consumer-{}", i)).collect()
    }

    #[test]
    fn averagely_four_queues_three_consumers() {
        // Java 默认策略：4/3 → [0,1] [2] [3]
        let mut mqs = queues("T", 4);
        let mut consumers = cids(3);
        let s = AllocateAveragely;
        assert_eq!(
            rebalance(&s, "consumer-0", &mut mqs, &mut consumers),
            queues("T", 4)[0..2].to_vec()
        );
        assert_eq!(
            rebalance(&s, "consumer-1", &mut mqs, &mut consumers),
            queues("T", 4)[2..3].to_vec()
        );
        assert_eq!(
            rebalance(&s, "consumer-2", &mut mqs, &mut consumers),
            queues("T", 4)[3..4].to_vec()
        );
    }

    #[test]
    fn averagely_even_split() {
        let mut mqs = queues("T", 6);
        let mut consumers = cids(3);
        let s = AllocateAveragely;
        assert_eq!(rebalance(&s, "consumer-1", &mut mqs, &mut consumers).len(), 2);
        assert_eq!(
            rebalance(&s, "consumer-2", &mut mqs, &mut consumers)[0].queue_id,
            4
        );
    }

    #[test]
    fn by_circle_interleaves() {
        // 4 队列 / 2 消费者 → c0:[0,2] c1:[1,3]
        let mut mqs = queues("T", 4);
        let mut consumers = cids(2);
        let s = AllocateAveragelyByCircle;
        let got = rebalance(&s, "consumer-0", &mut mqs, &mut consumers);
        assert_eq!(
            got.iter().map(|q| q.queue_id).collect::<Vec<_>>(),
            vec![0, 2]
        );
        let got1 = rebalance(&s, "consumer-1", &mut mqs, &mut consumers);
        assert_eq!(
            got1.iter().map(|q| q.queue_id).collect::<Vec<_>>(),
            vec![1, 3]
        );
    }

    #[test]
    fn unknown_consumer_gets_nothing() {
        let mut mqs = queues("T", 4);
        let mut consumers = cids(2);
        assert!(rebalance(&AllocateAveragely, "ghost", &mut mqs, &mut consumers).is_empty());
    }

    #[test]
    fn coverage_is_complete_and_disjoint() {
        // 全部消费者的分配结果合并 = 全量队列，且互不重叠
        let mut mqs = queues("T", 7);
        let mut consumers = cids(3);
        let s = AllocateAveragely;
        let mut all: Vec<MessageQueue> = Vec::new();
        for cid in consumers.clone() {
            all.extend(rebalance(&s, &cid, &mut mqs, &mut consumers));
        }
        all.sort();
        mqs.sort();
        assert_eq!(all, mqs, "并集必须等于全量队列");
        let mut deduped = all.clone();
        deduped.dedup();
        assert_eq!(deduped.len(), all.len(), "不允许重叠");
    }

    // ---------------- AllocateMessageQueueByConfig ----------------

    #[test]
    fn by_config_returns_configured_intersection_in_config_order() {
        // Java:27-30 原样返回配置；Rust 按任务要求越界忽略（见结构体注释）。
        let mut cfg = AllocateMessageQueueByConfig::new();
        assert_eq!(cfg.name(), "CONFIG"); // Java:32-35
        assert!(cfg.message_queue_list().is_empty()); // 初值空（Java null 字段的 Rust 对应）
        cfg.set_message_queue_list(vec![
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "broker-a".to_string(),
                queue_id: 2,
            },
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "broker-a".to_string(),
                queue_id: 0,
            },
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "broker-越界".to_string(),
                queue_id: 99,
            },
        ]);
        // cid 故意乱序：rebalance() 会排序（Java 语义边角：cidAll 排序），
        // ByConfig 本身忽略 cid，排序后结果仍是配置交集、保持配置顺序。
        let mut mqs = queues("T", 4);
        let mut consumers = vec!["consumer-1".to_string(), "consumer-0".to_string()];
        let got = rebalance(&cfg, "consumer-0", &mut mqs, &mut consumers);
        assert_eq!(
            got.iter().map(|q| q.queue_id).collect::<Vec<_>>(),
            vec![2, 0],
            "只保留 mq_all 中的队列，越界的 queue_id=99 被忽略"
        );
    }

    #[test]
    fn by_config_empty_mq_returns_empty() {
        // Java 语义边角：空队列返回空（Java:29 会原样返回配置，偏差见结构体注释）。
        let mut cfg = AllocateMessageQueueByConfig::new();
        cfg.set_message_queue_list(vec![MessageQueue {
            topic: "T".to_string(),
            broker_name: "broker-a".to_string(),
            queue_id: 0,
        }]);
        let mut mqs: Vec<MessageQueue> = vec![];
        let mut consumers = cids(2);
        assert!(rebalance(&cfg, "consumer-0", &mut mqs, &mut consumers).is_empty());
        // 未配置（对应 Java null 字段）→ 空集。
        let empty_cfg = AllocateMessageQueueByConfig::new();
        let mut mqs = queues("T", 2);
        assert!(rebalance(&empty_cfg, "consumer-0", &mut mqs, &mut consumers).is_empty());
    }

    // ---------------- AllocateMessageQueueByMachineRoom ----------------

    fn room_queues() -> Vec<MessageQueue> {
        vec![
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "idc1@broker-a".to_string(),
                queue_id: 0,
            },
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "idc1@broker-a".to_string(),
                queue_id: 1,
            },
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "idc2@broker-b".to_string(),
                queue_id: 0,
            },
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "idc2@broker-b".to_string(),
                queue_id: 1,
            },
            // 以下 broker 名命中不了前缀过滤（Java:41 切分语义，见单测断言）：
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "broker-c".to_string(), // 无 '@' → 长度 1
                queue_id: 0,
            },
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "idc1@".to_string(), // 尾 '@' → Java 切分长度 1
                queue_id: 0,
            },
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "a@b@c".to_string(), // 两个 '@' → 长度 3
                queue_id: 0,
            },
        ]
    }

    fn room_strategy() -> AllocateMessageQueueByMachineRoom {
        let mut s = AllocateMessageQueueByMachineRoom::new();
        assert_eq!(s.name(), "MACHINE_ROOM"); // Java:60-63
        assert!(s.consumer_idcs().is_empty()); // 初值空（Java null 字段的 Rust 对应）
        let mut idcs = HashSet::new();
        idcs.insert("idc1".to_string());
        s.set_consumer_idcs(idcs);
        s
    }

    #[test]
    fn by_machine_room_filters_prefix_and_splits() {
        // 只有 idc1 的 2 个队列参与分配；idc2 / 无@ / 尾@ / 双@ 全部被过滤。
        let s = room_strategy();
        let mut mqs = room_queues();
        let mut consumers = cids(2); // 2 人分 2 队列 → 每人 1 个
        let got0 = rebalance(&s, "consumer-0", &mut mqs, &mut consumers);
        assert_eq!(got0.len(), 1);
        assert_eq!(got0[0].broker_name, "idc1@broker-a");
        assert_eq!(got0[0].queue_id, 0);
        let got1 = rebalance(&s, "consumer-1", &mut mqs, &mut consumers);
        assert_eq!(got1.len(), 1);
        assert_eq!(got1[0].broker_name, "idc1@broker-a");
        assert_eq!(got1[0].queue_id, 1);
    }

    #[test]
    fn by_machine_room_remainder_and_edges() {
        // 余数语义（Java:47-56）：5 队列 / 3 人 → [p0,p3] [p1,p4] [p2]。
        let mut s = AllocateMessageQueueByMachineRoom::new();
        let mut idcs = HashSet::new();
        idcs.insert("idc".to_string());
        s.set_consumer_idcs(idcs);
        let mut mqs: Vec<MessageQueue> = (0..5)
            .map(|i| MessageQueue {
                topic: "T".to_string(),
                broker_name: "idc@b".to_string(),
                queue_id: i,
            })
            .collect();
        // cid 故意乱序，rebalance() 排序后分配（Java 语义边角：cidAll 排序）。
        let mut consumers = vec![
            "consumer-2".to_string(),
            "consumer-0".to_string(),
            "consumer-1".to_string(),
        ];
        let ids = |cid: &str, mqs: &mut Vec<MessageQueue>, consumers: &mut Vec<String>| {
            rebalance(&s, cid, mqs, consumers)
                .iter()
                .map(|q| q.queue_id)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids("consumer-0", &mut mqs, &mut consumers), vec![0, 3]);
        assert_eq!(ids("consumer-1", &mut mqs, &mut consumers), vec![1, 4]);
        assert_eq!(ids("consumer-2", &mut mqs, &mut consumers), vec![2]);
        // 边角：未知消费者 → 空；空队列 → 空；空 idcs → 空。
        assert!(rebalance(&s, "ghost", &mut mqs, &mut consumers).is_empty());
        let mut empty: Vec<MessageQueue> = vec![];
        assert!(rebalance(&s, "consumer-0", &mut empty, &mut consumers).is_empty());
        let no_idc = AllocateMessageQueueByMachineRoom::new();
        assert!(rebalance(&no_idc, "consumer-0", &mut mqs, &mut consumers).is_empty());
    }

    // ---------------- AllocateMachineRoomNearby ----------------

    /// 测试用机房解析器：broker 取 '@' 前缀，消费者取 '-' 前缀。
    struct PrefixResolver;
    impl MachineRoomResolver for PrefixResolver {
        fn broker_deploy_in(&self, mq: &MessageQueue) -> String {
            mq.broker_name
                .split('@')
                .next()
                .unwrap_or("")
                .to_string()
        }
        fn consumer_deploy_in(&self, client_id: &str) -> String {
            client_id.split('-').next().unwrap_or("").to_string()
        }
    }

    /// 机房问答夹具：r1 机房 4 队列（消费者 r1-a/r1-b），r2 机房 2 队列
    /// （消费者 r2-c），r3 机房 2 队列（无存活消费者 → 全体兜底）。
    fn nearby_queues() -> Vec<MessageQueue> {
        let mut v = Vec::new();
        for i in 0..4 {
            v.push(MessageQueue {
                topic: "T".to_string(),
                broker_name: "r1@broker-a".to_string(),
                queue_id: i,
            });
        }
        for i in 0..2 {
            v.push(MessageQueue {
                topic: "T".to_string(),
                broker_name: "r2@broker-b".to_string(),
                queue_id: i,
            });
        }
        for i in 0..2 {
            v.push(MessageQueue {
                topic: "T".to_string(),
                broker_name: "r3@broker-c".to_string(),
                queue_id: i,
            });
        }
        v
    }

    #[test]
    fn nearby_prefers_local_and_shares_orphan() {
        // 内层用平均连续分配（Java:109-115 同机房优先 + Java:117-122 兜底）。
        let s = AllocateMachineRoomNearby::new(AllocateAveragely, PrefixResolver);
        assert_eq!(s.name(), "MACHINE_ROOM_NEARBY"); // 前缀对齐 Java:127-130
        // cid 故意乱序，rebalance() 排序后机房内 / 兜底分配一致。
        let mut consumers = vec![
            "r2-c".to_string(),
            "r1-b".to_string(),
            "r1-a".to_string(),
        ];
        // r1-a：同机房 4 队列 / [r1-a,r1-b] → [r1q0,r1q1]；
        // 兜底 r3 2 队列 / 全体 3 人（排序后 r1-a 居首）→ [r3q0]。
        let mut mqs = nearby_queues();
        let got = rebalance(&s, "r1-a", &mut mqs, &mut consumers);
        let ids: Vec<(String, i32)> = got
            .iter()
            .map(|q| (q.broker_name.clone(), q.queue_id))
            .collect();
        assert_eq!(
            ids,
            vec![
                ("r1@broker-a".to_string(), 0),
                ("r1@broker-a".to_string(), 1),
                ("r3@broker-c".to_string(), 0),
            ]
        );
        // r2-c：同机房 2 队列 / [r2-c] → 全拿；兜底 r3 排序居末 → 空。
        let mut mqs = nearby_queues();
        let got = rebalance(&s, "r2-c", &mut mqs, &mut consumers);
        let ids: Vec<(String, i32)> = got
            .iter()
            .map(|q| (q.broker_name.clone(), q.queue_id))
            .collect();
        assert_eq!(
            ids,
            vec![
                ("r2@broker-b".to_string(), 0),
                ("r2@broker-b".to_string(), 1),
            ]
        );
        // r1-b：同机房 → [r1q2,r1q3]；兜底 r3 居中 → [r3q1]。
        let mut mqs = nearby_queues();
        let got = rebalance(&s, "r1-b", &mut mqs, &mut consumers);
        let ids: Vec<(String, i32)> = got
            .iter()
            .map(|q| (q.broker_name.clone(), q.queue_id))
            .collect();
        assert_eq!(
            ids,
            vec![
                ("r1@broker-a".to_string(), 2),
                ("r1@broker-a".to_string(), 3),
                ("r3@broker-c".to_string(), 1),
            ]
        );
    }

    #[test]
    fn nearby_edge_cases() {
        let s = AllocateMachineRoomNearby::new(AllocateAveragely, PrefixResolver);
        let mut mqs = nearby_queues();
        let mut consumers = vec!["r1-a".to_string(), "r2-c".to_string()];
        // 未知消费者 → 空（Java:71-77）。
        assert!(rebalance(&s, "ghost", &mut mqs, &mut consumers).is_empty());
        // 空队列 → 空（Java:63 抛错，Rust 返空，偏差见结构体注释）。
        let mut empty: Vec<MessageQueue> = vec![];
        assert!(rebalance(&s, "r1-a", &mut empty, &mut consumers).is_empty());
        // 解析出空机房名 → 空（Java:89/103 抛错，Rust 返空）。
        struct EmptyResolver;
        impl MachineRoomResolver for EmptyResolver {
            fn broker_deploy_in(&self, _mq: &MessageQueue) -> String {
                String::new()
            }
            fn consumer_deploy_in(&self, _cid: &str) -> String {
                String::new()
            }
        }
        let bad = AllocateMachineRoomNearby::new(AllocateAveragely, EmptyResolver);
        let mut mqs = nearby_queues();
        assert!(rebalance(&bad, "r1-a", &mut mqs, &mut consumers).is_empty());
    }
}

// ---------------------------------------------------------------------------
// RebalanceImpl state machine —— 对齐
// `org.apache.rocketmq.client.impl.consumer.RebalanceImpl`
// （本地 flat ref 快照未收录该文件；行号为 canonical RocketMQ 4.9.2：
// 字段见 Java:46-49；`doRebalance` 见 Java:65-120；`rebalanceByTopic` 见
// Java:217-260；`updateProcessQueueTableInRebalance` 见 Java:262-330；
// `truncateMessageQueueNotMyTopic/removeUnnecessaryMessageQueue` 见
// Java:369-438；`lock/unlock/buildProcessQueueTableByBrokerName/
// removeProcessQueue/destroy` 见 Java:369-438）。
//
// 单进程形态：broker 的 `findConsumerIdList` 由调用方以
// `all_cids: HashMap<topic, cids>` 快照传入；`dispatchPullRequest` 收敛为
// 内存 `pending` 队列（`executePullRequestImmediately`），延迟路径
// （`executePullRequestLater`）以 `due_millis` 标记存放（50ms 流控等，
// 测试只断言入队、不依赖墙钟触发）。
// ---------------------------------------------------------------------------

/// 当前毫秒墙钟（rebalance 侧本地 helper，避免与 process_queue 耦合）。
fn rebalance_now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Java: `org.apache.rocketmq.common.consumer.MessageModel`
/// （`RebalanceImpl#messageModel`，见 Java:46-49）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageModel {
    /// Java: `BROADCASTING` —— 每个消费者拿全量队列
    Broadcasting,
    /// Java: `CLUSTERING` —— 按策略瓜分队列
    Clustering,
}

/// Java: `org.apache.rocketmq.common.consumer.ConsumeFromWhere`
/// （`RebalancePushImpl#consumeFromWhere`，见 canonical
/// `RebalancePushImpl.java:35-37`；`CONSUME_FROM_FIRST_OFFSET` 见
/// `consumer/ConsumeFromWhere.java:19`，LitePull `setConsumeFromWhere`
/// 限定三态 `LAST/FIRST/TIMESTAMP` 用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumeFromWhere {
    /// Java: `CONSUME_FROM_LAST_OFFSET`（默认）
    ConsumeFromLastOffset,
    /// Java: `CONSUME_FROM_FIRST_OFFSET`（有记录用记录，无记录从 0 起拉）
    ConsumeFromFirstOffset,
    /// Java: `CONSUME_FROM_MIN_OFFSET`
    ConsumeFromMinOffset,
    /// Java: `CONSUME_FROM_MAX_OFFSET`
    ConsumeFromMaxOffset,
    /// Java: `CONSUME_FROM_TIMESTAMP`（std-only 无 broker 时间检索，回退到 min）
    ConsumeFromTimestamp,
}

impl Default for ConsumeFromWhere {
    fn default() -> Self {
        ConsumeFromWhere::ConsumeFromLastOffset
    }
}

/// Java: `SubscriptionData`（订阅关系条目；`subVersion` 随
/// `messageQueueChanged` 刷新墙钟，见 `RebalancePushImpl.java:51-83`）。
#[derive(Debug, Clone)]
pub struct SubscriptionData {
    /// Java: `getTopic`
    pub topic: String,
    /// Java: `getSubString`（`*` / tag 列表 / SQL92 表达式）
    pub sub_string: String,
    /// Java: `getExpressionType`（`TAG` / `SQL92`）
    pub expression_type: String,
    /// Java: `getSubVersion`（`messageQueueChanged` 写入 `System.currentTimeMillis()`）
    pub sub_version: i64,
}

impl SubscriptionData {
    /// Java: `new SubscriptionData(topic, subString)`（expressionType 默认为 `TAG`）。
    pub fn new(topic: &str, sub_string: &str) -> Self {
        Self {
            topic: topic.to_string(),
            sub_string: sub_string.to_string(),
            expression_type: "TAG".to_string(),
            sub_version: rebalance_now_millis(),
        }
    }
}

/// Java: `PullRequest`（`doRebalance` 派发的拉取任务；
/// `consumerGroup/mq/processQueue/nextOffset` 四元组）。
#[derive(Debug, Clone)]
pub struct PullRequest {
    /// Java: `getConsumerGroup`
    pub consumer_group: String,
    /// Java: `getMessageQueue`
    pub mq: MessageQueue,
    /// Java: `getProcessQueue`
    pub process_queue: Arc<ProcessQueue>,
    /// Java: `getNextOffset`
    pub next_offset: i64,
}

/// 延迟拉取标记（Java: `executePullRequestLater(pullRequest, timeDelay)`）。
#[derive(Debug, Clone)]
pub struct DelayedPullRequest {
    /// 到期的拉取任务本体
    pub request: PullRequest,
    /// Java: `timeDelay` 换算后的到期墙钟（毫秒）
    pub due_millis: i64,
}

/// Java: `PULL_TIME_DELAY_MILLS_WHEN_FLOW_CONTROL` = 50ms
/// （`DefaultMQPushConsumerImpl.java:90-96` 流控延迟）。
pub const PULL_TIME_DELAY_MILLS_WHEN_FLOW_CONTROL: u64 = 50;

/// Java: `PULL_TIME_DELAY_MILLS_WHEN_EXCEPTION` = 3000ms
/// （`DefaultMQPushConsumerImpl.java:112-113` 异常后重拉）。
pub const PULL_TIME_DELAY_MILLS_WHEN_EXCEPTION: u64 = 3000;

/// Java: `UNLOCK_DELAY_TIME_MILLS` = 20000ms
/// （`RebalancePushImpl.java:35-37` 有序暂存消息延迟解锁）。
pub const UNLOCK_DELAY_TIME_MILLS: u64 = 20_000;

/// Java: `RebalanceImpl`（`RebalanceImpl.java:46-49` 字段）。
pub struct RebalanceImpl<S> {
    consumer_group: String,
    message_model: MessageModel,
    strategy: S,
    process_queue_table: Mutex<BTreeMap<MessageQueue, Arc<ProcessQueue>>>,
    subscription_inner: Mutex<HashMap<String, SubscriptionData>>,
    topic_subscribe_info_table: Mutex<HashMap<String, Vec<MessageQueue>>>,
    pending: Mutex<VecDeque<PullRequest>>,
    delayed: Mutex<Vec<DelayedPullRequest>>,
}

impl<S: AllocateMessageQueueStrategy> RebalanceImpl<S> {
    /// Java: `RebalanceImpl(consumerGroup, messageModel, allocateStrategy, ...)`。
    pub fn new(consumer_group: &str, message_model: MessageModel, strategy: S) -> Self {
        Self {
            consumer_group: consumer_group.to_string(),
            message_model,
            strategy,
            process_queue_table: Mutex::new(BTreeMap::new()),
            subscription_inner: Mutex::new(HashMap::new()),
            topic_subscribe_info_table: Mutex::new(HashMap::new()),
            pending: Mutex::new(VecDeque::new()),
            delayed: Mutex::new(Vec::new()),
        }
    }

    /// Java: `getConsumerGroup`
    pub fn consumer_group(&self) -> String {
        self.consumer_group.clone()
    }

    /// Java: `getMessageModel`
    pub fn message_model(&self) -> MessageModel {
        self.message_model
    }

    // -- 订阅表 ------------------------------------------------------

    /// Java: `subscriptionInner.put(topic, SubscriptionData)`（`subscribe` 路径）。
    pub fn subscribe(&self, topic: &str, sub_string: &str, expression_type: &str) {
        let mut inner = self.subscription_inner.lock().unwrap();
        inner.insert(
            topic.to_string(),
            SubscriptionData {
                topic: topic.to_string(),
                sub_string: sub_string.to_string(),
                expression_type: expression_type.to_string(),
                sub_version: rebalance_now_millis(),
            },
        );
    }

    /// Java: `unsubscribe(topic)`。
    pub fn unsubscribe(&self, topic: &str) {
        self.subscription_inner.lock().unwrap().remove(topic);
    }

    /// Java: `getSubscriptionInner().get(topic)`。
    pub fn get_subscription(&self, topic: &str) -> Option<SubscriptionData> {
        self.subscription_inner.lock().unwrap().get(topic).cloned()
    }

    /// Java: `getSubscriptionInner().keySet()` 快照（`doRebalance` 迭代源）。
    pub fn subscription_topics(&self) -> Vec<String> {
        self.subscription_inner.lock().unwrap().keys().cloned().collect()
    }

    /// Java: `topicSubscribeInfoTable` 更新（路由变更时刷新）。
    pub fn update_topic_subscribe_info(&self, topic: &str, mqs: Vec<MessageQueue>) {
        self.topic_subscribe_info_table
            .lock()
            .unwrap()
            .insert(topic.to_string(), mqs);
    }

    /// Java: `getTopicSubscribeInfoTable().get(topic)`。
    pub fn get_topic_queues(&self, topic: &str) -> Vec<MessageQueue> {
        self.topic_subscribe_info_table
            .lock()
            .unwrap()
            .get(topic)
            .cloned()
            .unwrap_or_default()
    }

    // -- 主循环 ------------------------------------------------------

    /// Java: `doRebalance(boolean isOrder)`（`RebalanceImpl.java:65-120`）。
    ///
    /// 遍历 `subscriptionInner` 的每个 topic：取路由表 `mqSet` 与调用方传入的
    /// `all_cids[topic]`（对齐 broker `findConsumerIdList`），经
    /// `rebalanceByTopic` 分摊后走 `updateProcessQueueTableInRebalance`，
    /// 返回本次派发的拉取任务（亦入 `pending` 队列）。
    pub fn do_rebalance(
        &self,
        current_cid: &str,
        all_cids: &HashMap<String, Vec<String>>,
        is_order: bool,
        compute_pull_from_where: &dyn Fn(&MessageQueue) -> Result<i64, String>,
        remove_unnecessary: &dyn Fn(&MessageQueue, bool) -> bool,
    ) -> Vec<PullRequest> {
        let topics = self.subscription_topics();
        let mut dispatched = Vec::new();
        for topic in &topics {
            let mq_set = self.get_topic_queues(topic);
            if mq_set.is_empty() {
                continue;
            }
            let cid_all: Vec<String> = all_cids.get(topic).cloned().unwrap_or_default();
            if self.message_model == MessageModel::Clustering && cid_all.is_empty() {
                continue;
            }
            let allocated = self.rebalance_by_topic(topic, &mq_set, &cid_all, current_cid);
            let mut out = self.update_process_queue_table_in_rebalance(
                topic,
                &mq_set,
                &allocated,
                is_order,
                compute_pull_from_where,
                remove_unnecessary,
            );
            dispatched.append(&mut out);
        }
        dispatched
    }

    /// Java: `rebalanceByTopic`（`RebalanceImpl.java:217-260`）。
    ///
    /// BROADCASTING 直接返回全量（排序后）；CLUSTERING 排序后调
    /// `strategy.allocate`（`RebalancePushImpl#rebalance` 的排序语义见
    /// 本文件既有 `rebalance()` helper）。
    pub fn rebalance_by_topic(
        &self,
        _topic: &str,
        mq_set: &[MessageQueue],
        cid_all: &[String],
        current_cid: &str,
    ) -> Vec<MessageQueue> {
        if self.message_model == MessageModel::Broadcasting {
            let mut all = mq_set.to_vec();
            all.sort();
            return all;
        }
        let mut mq_all = mq_set.to_vec();
        let mut cids = cid_all.to_vec();
        rebalance(&self.strategy, current_cid, &mut mq_all, &mut cids)
    }

    /// Java: `updateProcessQueueTableInRebalance`（`RebalanceImpl.java:262-330`）。
    ///
    /// - 新增队列：建 `ProcessQueue`（`putIfAbsent`），`computePullFromWhere`
    ///   定起拉位点（`Err` = Java `-2` broker 异常，`Ok(负)` = Java `-1` 无记录
    ///   待定，本轮跳过等下轮 rebalance；仅 `Ok(>= 0)` 建表派发），
    ///   `dispatchPullRequest` 入队；
    /// - 不再归属的队列：先标 `dropped`（Java 摘除分支原序），再经注入的
    ///   `remove` 回调摘除（push 层传入 order 感知实现，含 `persist +
    ///   removeOffset`；返回 false = order 暂存消息延迟摘除，本轮保留表项）。
    /// 返回本次新增派发的任务。
    pub fn update_process_queue_table_in_rebalance(
        &self,
        _topic: &str,
        _mq_set: &[MessageQueue],
        allocated: &[MessageQueue],
        is_order: bool,
        compute_pull_from_where: &dyn Fn(&MessageQueue) -> Result<i64, String>,
        remove_unnecessary: &dyn Fn(&MessageQueue, bool) -> bool,
    ) -> Vec<PullRequest> {
        let member: BTreeSet<MessageQueue> = allocated.iter().cloned().collect();
        let mut out = Vec::new();
        // 新增：putIfAbsent + computePullFromWhere + dispatchPullRequest
        for mq in &member {
            let mut table = self.process_queue_table.lock().unwrap();
            if table.contains_key(mq) {
                continue;
            }
            // -2（broker 异常）/ -1（无记录待定）本轮跳过，Java 等下轮 rebalance。
            let next_offset = match compute_pull_from_where(mq) {
                Ok(next) if next >= 0 => next,
                _ => continue,
            };
            let pq = Arc::new(ProcessQueue::new());
            // 顺序新队列初始未锁定（Java 锁由 push 层 `lockAll` 周期持有，
            // `is_order` 在摘除回调中消费 order 感知路径，此处保持 unlocked）。
            table.insert(mq.clone(), Arc::clone(&pq));
            drop(table);
            let req = PullRequest {
                consumer_group: self.consumer_group.clone(),
                mq: mq.clone(),
                process_queue: pq,
                next_offset,
            };
            self.dispatch_pull_request(req.clone());
            out.push(req);
        }
        // 摘除：不再归属本实例的队列
        let stale: Vec<MessageQueue> = {
            let table = self.process_queue_table.lock().unwrap();
            table
                .keys()
                .filter(|mq| mq.topic == _topic && !member.contains(*mq))
                .cloned()
                .collect()
        };
        for mq in &stale {
            // Java 原序：先标 dropped，再调 order 感知的 removeUnnecessary。
            if let Some(pq) = self.process_queue_table.lock().unwrap().get(mq) {
                pq.set_dropped(true);
            }
            remove_unnecessary(mq, is_order);
        }
        out
    }

    /// Java: `removeUnnecessaryMessageQueue` 基线（`RebalanceImpl.java:369-438`）。
    ///
    /// 基线只做 `persist + removeOffset` 语义的表摘除（offset 回调由 push 层传入）；
    /// 有序锁路径见 `RebalancePushImpl::remove_unnecessary_message_queue`。
    /// 返回是否摘除成功（表内存在时 true）。
    pub fn remove_unnecessary_message_queue_base(&self, mq: &MessageQueue) -> bool {
        let removed = self.process_queue_table.lock().unwrap().remove(mq);
        if let Some(pq) = removed {
            pq.set_dropped(true);
            true
        } else {
            false
        }
    }

    /// Java: `truncateMessageQueueNotMyTopic`（`RebalanceImpl.java:369-438`）。
    ///
    /// 摘除 `topic` 下已不在路由/订阅中的队列；返回摘除的队列。
    pub fn truncate_message_queue_not_my_topic(&self, topic: &str) -> Vec<MessageQueue> {
        let known: BTreeSet<MessageQueue> = self.get_topic_queues(topic).into_iter().collect();
        let stale: Vec<MessageQueue> = {
            let table = self.process_queue_table.lock().unwrap();
            table
                .keys()
                .filter(|mq| mq.topic == topic && !known.contains(*mq))
                .cloned()
                .collect()
        };
        for mq in &stale {
            self.remove_unnecessary_message_queue_base(mq);
        }
        stale
    }

    /// Java: `dispatchPullRequest` → `executePullRequestImmediately`。
    pub fn dispatch_pull_request(&self, req: PullRequest) {
        self.pending.lock().unwrap().push_back(req);
    }

    /// Java: `executePullRequestLater(pullRequest, timeDelay)`。
    ///
    /// 以到期墙钟入 `delayed` 队列；调用方经 `take_due_requests(now)` 收割到期项
    /// （流控 50ms 等延迟语义，测试不断言墙钟触发）。
    pub fn execute_pull_request_later(&self, req: PullRequest, delay_millis: u64) {
        let due = rebalance_now_millis() + delay_millis as i64;
        self.delayed
            .lock()
            .unwrap()
            .push(DelayedPullRequest { request: req, due_millis: due });
    }

    /// 到期的延迟任务（`now_millis >= due_millis`）移到 `pending` 并返回个数。
    pub fn take_due_requests(&self, now_millis: i64) -> usize {
        let mut delayed = self.delayed.lock().unwrap();
        let mut pending = self.pending.lock().unwrap();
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

    /// Java: `lockAll/unlockAll` 桩（单进程无 broker 锁服务；保留语义入口）。
    pub fn lock_all(&self) {
        for pq in self.process_queue_table.lock().unwrap().values() {
            pq.set_locked(true);
        }
    }

    /// Java: `unlockAll`
    pub fn unlock_all(&self) {
        for pq in self.process_queue_table.lock().unwrap().values() {
            pq.set_locked(false);
        }
    }

    /// Java: `buildProcessQueueTableByBrokerName` 视角：按 broker 分组当前表。
    pub fn process_queues_by_broker(&self) -> BTreeMap<String, Vec<MessageQueue>> {
        let mut out: BTreeMap<String, Vec<MessageQueue>> = BTreeMap::new();
        for mq in self.process_queue_table.lock().unwrap().keys() {
            out.entry(mq.broker_name.clone()).or_default().push(mq.clone());
        }
        out
    }

    /// Java: `removeProcessQueue(mq)`（`RebalanceImpl.java:369-438`）。
    pub fn remove_process_queue(&self, mq: &MessageQueue) {
        self.remove_unnecessary_message_queue_base(mq);
    }

    /// Java: `destroy()` —— 清空全部表与待派发队列。
    pub fn destroy(&self) {
        self.process_queue_table.lock().unwrap().clear();
        self.subscription_inner.lock().unwrap().clear();
        self.topic_subscribe_info_table.lock().unwrap().clear();
        self.pending.lock().unwrap().clear();
        self.delayed.lock().unwrap().clear();
    }

    /// Java: `messageQueueChanged` 基线钩子（push 层重写做版本/阈值重算）。
    pub fn message_queue_changed(
        &self,
        _topic: &str,
        _mq_all: &[MessageQueue],
        _allocated: &[MessageQueue],
    ) {
    }

    // -- 观测 ---------------------------------------------

    /// 当前 `processQueueTable` 快照（topic, queueId, dropped）。
    pub fn process_queue_snapshot(&self) -> Vec<(MessageQueue, bool)> {
        self.process_queue_table
            .lock()
            .unwrap()
            .iter()
            .map(|(mq, pq)| (mq.clone(), pq.is_dropped()))
            .collect()
    }

    /// `processQueueTable` 规模。
    pub fn process_queue_count(&self) -> usize {
        self.process_queue_table.lock().unwrap().len()
    }

    /// 待派发即时任务数。
    pub fn pending_len(&self) -> usize {
        self.pending.lock().unwrap().len()
    }

    /// 取出全部即时任务（push 的 `PullMessageService` 消费入口）。
    pub fn take_pending(&self) -> Vec<PullRequest> {
        self.pending.lock().unwrap().drain(..).collect()
    }

    /// 延迟队列规模。
    pub fn delayed_len(&self) -> usize {
        self.delayed.lock().unwrap().len()
    }
}

// ---------------------------------------------------------------------------
// RebalancePushImpl —— 对齐
// `org.apache.rocketmq.client.impl.consumer.RebalancePushImpl`
// （canonical 4.9.2：字段见 Java:35-37；`messageQueueChanged` 见 Java:51-83；
// `removeUnnecessaryMessageQueue` 见 Java:85-130；
// `computePullFromWhereWithException/removeDirtyOffset` 见 Java:136-230；
// `dispatchPullRequest` 扇出同基线）。
// ---------------------------------------------------------------------------

/// Java: `RebalancePushImpl`（push 消费的 rebalance 钩子层）。
pub struct RebalancePushImpl<S> {
    /// Java: 基类 `RebalanceImpl` 部分
    pub inner: RebalanceImpl<S>,
    consume_from_where: Mutex<ConsumeFromWhere>,
    sub_version: Mutex<i64>,
    pull_threshold_for_queue: Mutex<i32>,
    pull_threshold_size_for_queue_mib: Mutex<i32>,
    pull_threshold_for_topic: Mutex<i32>,
    pull_threshold_size_for_topic_mib: Mutex<i32>,
}

impl<S: AllocateMessageQueueStrategy> RebalancePushImpl<S> {
    /// Java: `RebalancePushImpl(consumerGroup, messageModel, allocateStrategy,
    /// mQClientFactory, defaultMQPushConsumerImpl)`（std-only 收敛为 group +
    /// 策略 + 起始位点 + topic 级阈值）。
    pub fn new(
        consumer_group: &str,
        message_model: MessageModel,
        strategy: S,
        consume_from_where: ConsumeFromWhere,
        pull_threshold_for_topic: i32,
        pull_threshold_size_for_topic_mib: i32,
    ) -> Self {
        Self {
            inner: RebalanceImpl::new(consumer_group, message_model, strategy),
            consume_from_where: Mutex::new(consume_from_where),
            sub_version: Mutex::new(rebalance_now_millis()),
            pull_threshold_for_queue: Mutex::new(1000),
            pull_threshold_size_for_queue_mib: Mutex::new(100),
            pull_threshold_for_topic: Mutex::new(pull_threshold_for_topic),
            pull_threshold_size_for_topic_mib: Mutex::new(pull_threshold_size_for_topic_mib),
        }
    }

    /// Java: `getConsumeFromWhere`
    pub fn consume_from_where(&self) -> ConsumeFromWhere {
        *self.consume_from_where.lock().unwrap()
    }

    /// Java: `setConsumeFromWhere`
    pub fn set_consume_from_where(&self, v: ConsumeFromWhere) {
        *self.consume_from_where.lock().unwrap() = v;
    }

    /// Java: `getSubVersion`（`messageQueueChanged` 刷新）。
    pub fn sub_version(&self) -> i64 {
        *self.sub_version.lock().unwrap()
    }

    /// 当前每队列条数阈值（`messageQueueChanged` 重算后值）。
    pub fn pull_threshold_for_queue(&self) -> i32 {
        *self.pull_threshold_for_queue.lock().unwrap()
    }

    /// 当前每队列 MiB 阈值（`messageQueueChanged` 重算后值）。
    pub fn pull_threshold_size_for_queue_mib(&self) -> i32 {
        *self.pull_threshold_size_for_queue_mib.lock().unwrap()
    }

    /// Java: `messageQueueChanged(topic, mqAll, mqDivided)`（Java:51-83）。
    ///
    /// - `subscriptionInner[topic].subVersion = System.currentTimeMillis()`；
    /// - topic 级阈值（!= -1 时）按活跃队列数重算为每队列阈值；
    /// - Java 随后 `sendHeartbeatToAllBrokerWithLock`（单进程无 broker，省略）。
    pub fn message_queue_changed(
        &self,
        topic: &str,
        _mq_all: &[MessageQueue],
        mq_divided: &[MessageQueue],
    ) {
        let now = rebalance_now_millis();
        *self.sub_version.lock().unwrap() = now;
        if let Some(mut sub) = self.inner.get_subscription(topic) {
            sub.sub_version = now;
            self.inner
                .subscription_inner
                .lock()
                .unwrap()
                .insert(topic.to_string(), sub);
        }
        let active = mq_divided.len().max(1) as i32;
        let topic_q = *self.pull_threshold_for_topic.lock().unwrap();
        if topic_q != -1 {
            let per_queue = (topic_q / active).max(1);
            *self.pull_threshold_for_queue.lock().unwrap() = per_queue;
        }
        let topic_s = *self.pull_threshold_size_for_topic_mib.lock().unwrap();
        if topic_s != -1 {
            let per_queue = (topic_s / active).max(1);
            *self.pull_threshold_size_for_queue_mib.lock().unwrap() = per_queue;
        }
    }

    /// Java: `removeUnnecessaryMessageQueue(mq, pq, ...)`（Java:85-130）。
    ///
    /// - 先 `persist + removeOffset`（经回调注入，std-only 由调用方落远端/内存）；
    /// - 有序且 `hasTempMessage` 时延迟解锁（`UNLOCK_DELAY_TIME_MILLS`），
    ///   20s 后由调用方经 `take_due_requests` 收割再摘除，本次返回 false；
    /// - 否则立即 `unlock` 并摘除，返回 true。
    pub fn remove_unnecessary_message_queue(
        &self,
        mq: &MessageQueue,
        persist: &dyn Fn(&MessageQueue),
        remove_offset: &dyn Fn(&MessageQueue),
        is_order: bool,
    ) -> bool {
        let pq = {
            let table = self.inner.process_queue_table.lock().unwrap();
            table.get(mq).cloned()
        };
        persist(mq);
        remove_offset(mq);
        if is_order {
            if let Some(pq) = pq {
                if pq.has_temp_message() {
                    pq.inc_try_unlock_times();
                    let req = PullRequest {
                        consumer_group: self.inner.consumer_group(),
                        mq: mq.clone(),
                        process_queue: Arc::clone(&pq),
                        next_offset: -1,
                    };
                    // Java: unlockDelay 20s 后再解；此处以延迟任务标记。
                    self.inner.execute_pull_request_later(req, UNLOCK_DELAY_TIME_MILLS);
                    return false;
                }
                pq.set_locked(false);
            }
        }
        self.inner.remove_unnecessary_message_queue_base(mq)
    }

    /// Java: `computePullFromWhereWithException(mq)`（Java:136-230）。
    ///
    /// `stored` 为 `readOffset(MEMORY_FIRST_THEN_STORE)` 结果：
    /// - `>= 0` → 直接采用；
    /// - `-1`（无记录）→ `LAST_OFFSET` 时非重试 topic 取 `max_offset`、
    ///   `%RETRY%` 开头取 0；`MIN` → `min_offset`；`MAX` → `max_offset`；
    ///   `TIMESTAMP` → 回退 `min_offset`（std-only 无 `searchOffset`）；
    /// - `-2`（broker 异常）→ `Err`。
    pub fn compute_pull_from_where_with_exception(
        &self,
        mq: &MessageQueue,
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
        // stored == -1：按 consumeFromWhere 回退（Java:142-230）。
        match self.consume_from_where() {
            ConsumeFromWhere::ConsumeFromLastOffset => {
                if mq.topic.starts_with("%RETRY%") {
                    Ok(0)
                } else {
                    Ok(max_offset)
                }
            }
            // Java RebalancePushImpl.java: FIRST 分支（-1 → 0）。
            ConsumeFromWhere::ConsumeFromFirstOffset => Ok(0),
            ConsumeFromWhere::ConsumeFromMinOffset => Ok(min_offset),
            ConsumeFromWhere::ConsumeFromMaxOffset => Ok(max_offset),
            ConsumeFromWhere::ConsumeFromTimestamp => Ok(min_offset),
        }
    }

    /// Java: `removeDirtyOffset(mq)`（Java:136-230 配套）。
    ///
    /// `stored < min_offset` 时视为脏位点，返回纠偏后的 `min_offset`；
    /// 否则返回 `None`（无需纠偏）。
    pub fn remove_dirty_offset(&self, stored: i64, min_offset: i64) -> Option<i64> {
        if stored < min_offset {
            Some(min_offset)
        } else {
            None
        }
    }
}

// ---------------------------------------------------------------------------
// Wave D2 —— consistent hash + pull-side rebalance
// ---------------------------------------------------------------------------
//
// - `HashFunction` / `Node` / `VirtualNode` / `ConsistentHashRouter` ↔
//   `common/src/main/java/org/apache/rocketmq/common/consistenthash/` 下四文件
//   （tag `rocketmq-all-4.9.2`；`MD5Hash` 为 `ConsistentHashRouter` 私有静态类）。
// - `AllocateMessageQueueConsistentHash` ↔
//   `client/.../consumer/rebalance/AllocateMessageQueueConsistentHash.java:101`。
// - `RebalancePullImpl` ↔ `client/.../impl/consumer/RebalancePullImpl.java:75`；
//   `RebalanceLitePullImpl` ↔ `client/.../impl/consumer/RebalanceLitePullImpl.java:147`。
//   两者 `do_rebalance` 走基类 `RebalanceImpl.java:217-237` 流程（订阅迭代 +
//   `rebalanceByTopic` + 变化即 `messageQueueChanged`），`dispatchPullRequest`
//   空实现故表更新不派发（`update_table_no_dispatch`），pull 任务由
//   schedule/lite 面自持（`consumer.rs` 对应驱动）。

// ----- common/consistenthash/* -----

/// Java: `common/consistenthash/HashFunction.java:23`（`long hash(String key)`）。
pub trait HashFunction: Send + Sync {
    /// Java: `hash(key)`。
    fn hash(&self, key: &str) -> i64;
}

/// Java: `common/consistenthash/Node.java:26`（`String getKey()`）。
pub trait Node {
    /// Java: `getKey()`。
    fn key(&self) -> String;
}

/// Java: `common/consistenthash/VirtualNode.java:35`
/// （`VirtualNode(physicalNode, replicaIndex)`；`getKey()` 为
/// `physicalKey + "-" + replicaIndex`，见 Java:27-29）。
#[derive(Debug, Clone)]
pub struct VirtualNode<T> {
    physical_node: T,
    replica_index: usize,
}

impl<T: Node> VirtualNode<T> {
    /// Java: `VirtualNode(T physicalNode, int replicaIndex)`。
    pub fn new(physical_node: T, replica_index: usize) -> Self {
        Self {
            physical_node,
            replica_index,
        }
    }

    /// Java: `getPhysicalNode()`。
    pub fn physical_node(&self) -> &T {
        &self.physical_node
    }

    /// Java: `isVirtualNodeOf(pNode)`（物理键相等）。
    pub fn is_virtual_node_of(&self, node: &T) -> bool {
        self.physical_node.key() == node.key()
    }
}

impl<T: Node> Node for VirtualNode<T> {
    /// Java: `getKey()`（Java:27-29）。
    fn key(&self) -> String {
        format!("{}-{}", self.physical_node.key(), self.replica_index)
    }
}

/// Java: `ConsistentHashRouter.ClientNode` 实为
/// `AllocateMessageQueueConsistentHash.ClientNode`
/// （`AllocateMessageQueueConsistentHash.java:88-98` 私有静态类，裹 `clientID`）。
#[derive(Debug, Clone)]
struct ClientNode {
    client_id: String,
}

impl Node for ClientNode {
    fn key(&self) -> String {
        self.client_id.clone()
    }
}

/// Java: `common/consistenthash/ConsistentHashRouter.java:124`
/// （哈希环 `TreeMap<Long, VirtualNode<T>>`；默认 `MD5Hash`）。
pub struct ConsistentHashRouter<T> {
    ring: BTreeMap<i64, VirtualNode<T>>,
    hash: Box<dyn HashFunction>,
}

impl<T: Node + Clone> ConsistentHashRouter<T> {
    /// Java: `ConsistentHashRouter(pNodes, vNodeCount)`（默认 MD5）。
    pub fn new(nodes: Vec<T>, virtual_node_count: usize) -> Self {
        Self::with_hash(nodes, virtual_node_count, Box::new(Md5Hash))
    }

    /// Java: `ConsistentHashRouter(pNodes, vNodeCount, hashFunction)`
    /// （Java:36-51；`hashFunction == null` 抛 NPE，Rust 以非空类型保证）。
    pub fn with_hash(
        nodes: Vec<T>,
        virtual_node_count: usize,
        hash: Box<dyn HashFunction>,
    ) -> Self {
        let mut router = Self {
            ring: BTreeMap::new(),
            hash,
        };
        for node in &nodes {
            router.add_node(node, virtual_node_count);
        }
        router
    }

    /// Java: `addNode(pNode, vNodeCount)`（Java:59-69；`< 0` 抛 IAE，
    /// Rust `usize` 无负值；序号接已有副本数续排）。
    pub fn add_node(&mut self, node: &T, virtual_node_count: usize) {
        let existing = self.get_existing_replicas(node);
        for i in 0..virtual_node_count {
            let vnode = VirtualNode::new(node.clone(), existing + i);
            self.ring.insert(self.hash.hash(&vnode.key()), vnode);
        }
    }
}

impl<T: Node> ConsistentHashRouter<T> {
    /// Java: `removeNode(pNode)`（Java:74-86）。
    pub fn remove_node(&mut self, node: &T) {
        let stale: Vec<i64> = self
            .ring
            .iter()
            .filter(|(_, v)| v.is_virtual_node_of(node))
            .map(|(k, _)| *k)
            .collect();
        for k in stale {
            self.ring.remove(&k);
        }
    }

    /// Java: `routeNode(objectKey)`（Java:92-102）：空环返 `None`
    /// （Java `null`）；否则首个 `>= hash` 的虚节点，环绕取首节点。
    pub fn route_node(&self, object_key: &str) -> Option<&T> {
        if self.ring.is_empty() {
            return None;
        }
        let h = self.hash.hash(object_key);
        self.ring
            .range(h..)
            .next()
            .or_else(|| self.ring.iter().next())
            .map(|(_, v)| v.physical_node())
    }

    /// Java: `getExistingReplicas(pNode)`（Java:104-112）。
    pub fn get_existing_replicas(&self, node: &T) -> usize {
        self.ring
            .values()
            .filter(|v| v.is_virtual_node_of(node))
            .count()
    }

    /// 环规模（观测口；Java 无，测试用）。
    pub fn ring_len(&self) -> usize {
        self.ring.len()
    }
}

/// Java: `ConsistentHashRouter.MD5Hash`（私有静态类；`MD5(key.getBytes())`，
/// 取摘要前 4 字节大端拼为 `long`，见 `ConsistentHashRouter.java:115-123`）。
///
/// std-only：MD5 按 RFC 1321 手工实现（零依赖）；key 按 UTF-8 取字节
/// （路由键均为 ASCII，`topic/broker/queueId/clientId` 与 Java 平台默认编码一致）。
#[derive(Debug, Clone, Copy)]
pub struct Md5Hash;

impl HashFunction for Md5Hash {
    /// Java: `MD5Hash#hash`（Java:115-123）。
    fn hash(&self, key: &str) -> i64 {
        let digest = md5_digest(key.as_bytes());
        let mut h: i64 = 0;
        for i in 0..4 {
            h = (h << 8) | (digest[i] as i64);
        }
        h
    }
}

/// MD5 单次摘要（RFC 1321；仅 `Md5Hash` 使用）。
fn md5_digest(input: &[u8]) -> [u8; 16] {
    let mut h: [u32; 4] = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476];
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14,
        20, 5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11,
        16, 23, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    // K[i] = floor(2^32 * abs(sin(i + 1)))。
    let k_tab: [u32; 64] = std::array::from_fn(|i| {
        (((1u64 << 32) as f64) * ((i + 1) as f64).sin().abs()).floor() as u32
    });
    let mut msg = input.to_vec();
    let bit_len = (input.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut m = [0u32; 16];
        for (i, w) in m.iter_mut().enumerate() {
            *w = u32::from_le_bytes([
                chunk[4 * i],
                chunk[4 * i + 1],
                chunk[4 * i + 2],
                chunk[4 * i + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (h[0], h[1], h[2], h[3]);
        for i in 0..64 {
            let (f, g) = if i < 16 {
                ((b & c) | (!b & d), i)
            } else if i < 32 {
                ((d & b) | (!d & c), (5 * i + 1) % 16)
            } else if i < 48 {
                (b ^ c ^ d, (3 * i + 5) % 16)
            } else {
                (c ^ (b | !d), (7 * i) % 16)
            };
            let sum = a
                .wrapping_add(f)
                .wrapping_add(k_tab[i])
                .wrapping_add(m[g]);
            a = d;
            d = c;
            c = b;
            b = b.wrapping_add(sum.rotate_left(S[i]));
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
    }
    let mut out = [0u8; 16];
    for (i, v) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&v.to_le_bytes());
    }
    out
}

/// `Arc` 共享哈希函数的装配器（`with_hash` 需 `Box` 独占；转存一次）。
#[derive(Clone)]
struct SharedHashFunction(Arc<dyn HashFunction>);

impl HashFunction for SharedHashFunction {
    fn hash(&self, key: &str) -> i64 {
        self.0.hash(key)
    }
}

/// Java: `client/consumer/rebalance/AllocateMessageQueueConsistentHash.java:101`
/// （一致性哈希队列分配；`getName()` → `"CONSISTENT_HASH"` 见 Java:93-95，
/// 本 trait 无 `getName`，见文件头约定）。
pub struct AllocateMessageQueueConsistentHash {
    virtual_node_count: usize,
    custom_hash: Option<Arc<dyn HashFunction>>,
}

impl AllocateMessageQueueConsistentHash {
    /// Java: `AllocateMessageQueueConsistentHash()`（Java:48-50；默认 10 虚节点）。
    pub fn new() -> Self {
        Self::with_virtual_nodes(10)
    }

    /// Java: `AllocateMessageQueueConsistentHash(virtualNodeCnt)`（Java:52-54；
    /// `< 0` 抛 IAE，Rust `usize` 无负值）。
    pub fn with_virtual_nodes(virtual_node_count: usize) -> Self {
        Self {
            virtual_node_count,
            custom_hash: None,
        }
    }

    /// Java: `AllocateMessageQueueConsistentHash(virtualNodeCnt, customHashFunction)`
    /// （Java:56-63）。
    pub fn with_custom_hash(
        virtual_node_count: usize,
        hash: Arc<dyn HashFunction>,
    ) -> Self {
        Self {
            virtual_node_count,
            custom_hash: Some(hash),
        }
    }

    /// Java: `getName()`（Java:93-95）。
    pub fn name(&self) -> &'static str {
        "CONSISTENT_HASH"
    }

    /// 虚节点数观测口。
    pub fn virtual_node_count(&self) -> usize {
        self.virtual_node_count
    }
}

impl Default for AllocateMessageQueueConsistentHash {
    fn default() -> Self {
        Self::new()
    }
}

impl AllocateMessageQueueStrategy for AllocateMessageQueueConsistentHash {
    /// Java: `allocate(...)`（Java:63-90）。
    ///
    /// - 空 `currentCID` / 空 `mqAll` / 空 `cidAll` → 空集（Java 抛
    ///   `IllegalArgumentException`，本文件约定收敛为空集，见文件头）；
    /// - `currentCID ∉ cidAll` → 空集 + 日志（Java `log.info [BUG]`）；
    /// - 每次调用现建哈希环（`cid → ClientNode`，虚节点数按构造值）；
    ///   逐队列按 `mq.toString()` 路由归属本机即收。
    fn allocate(
        &self,
        current_cid: &str,
        mq_all: &[MessageQueue],
        cid_all: &[String],
    ) -> Vec<MessageQueue> {
        if current_cid.is_empty() || mq_all.is_empty() || cid_all.is_empty() {
            return Vec::new();
        }
        if !cid_all.iter().any(|c| c == current_cid) {
            eprintln!(
                "[BUG] The consumerId: {} not in cidAll: {:?}",
                current_cid, cid_all
            );
            return Vec::new();
        }
        let nodes: Vec<ClientNode> = cid_all
            .iter()
            .map(|c| ClientNode {
                client_id: c.clone(),
            })
            .collect();
        let router = match &self.custom_hash {
            Some(h) => ConsistentHashRouter::with_hash(
                nodes,
                self.virtual_node_count,
                Box::new(SharedHashFunction(Arc::clone(h))),
            ),
            None => ConsistentHashRouter::new(nodes, self.virtual_node_count),
        };
        let mut out = Vec::new();
        for mq in mq_all {
            if let Some(node) = router.route_node(&message_queue_hash_key(mq)) {
                if node.client_id == current_cid {
                    out.push(mq.clone());
                }
            }
        }
        out
    }
}

/// Java `MessageQueue#toString`（`common/.../message/MessageQueue.java:96-98`），
/// 一致性哈希的路由键。
pub fn message_queue_hash_key(mq: &MessageQueue) -> String {
    format!(
        "MessageQueue [topic={}, brokerName={}, queueId={}]",
        mq.topic, mq.broker_name, mq.queue_id
    )
}

// ----- impl/consumer pull-side -----

/// pull 面表更新（`RebalanceImpl#updateProcessQueueTableInRebalance`
/// Java:329-367 的 pull 投影 + Java:375 `removeDirtyOffset(mq)` 在
/// Java:380 `computePullFromWhereWithException(mq)` 之前）：新增先清脏位点
/// 再 `compute` 定起拉位点（`Err`/负值本轮跳过，等下轮 rebalance，
/// 脏位点已清——与 Java 先清后算同序）；失配摘除（先标 `dropped`，
/// 再经 `on_remove` 做 pull 语义的 `persist + removeOffset` 后摘表）。
/// `dispatchPullRequest` 空实现故无派发；返回表是否变化
/// （`changed` → `messageQueueChanged`，见 `RebalanceImpl.java:239-307`）。
fn update_table_no_dispatch<S: AllocateMessageQueueStrategy>(
    inner: &RebalanceImpl<S>,
    topic: &str,
    allocated: &[MessageQueue],
    compute: &dyn Fn(&MessageQueue) -> Result<i64, String>,
    on_remove: &dyn Fn(&MessageQueue),
    remove_dirty: &dyn Fn(&MessageQueue),
) -> bool {
    let mut changed = false;
    let member: BTreeSet<MessageQueue> = allocated.iter().cloned().collect();
    for mq in &member {
        if inner
            .process_queue_table
            .lock()
            .unwrap()
            .contains_key(mq)
        {
            continue;
        }
        // Java:375 先清脏位点，再 Java:380 compute 起拉位点。
        remove_dirty(mq);
        // pull 起拉位点由 schedule/lite 任务自持（表内仅成员占位）；
        // -2（broker 异常）/-1（无记录待定）本轮跳过。
        if !compute(mq).map(|next| next >= 0).unwrap_or(false) {
            continue;
        }
        inner
            .process_queue_table
            .lock()
            .unwrap()
            .insert(mq.clone(), Arc::new(ProcessQueue::new()));
        changed = true;
    }
    let stale: Vec<MessageQueue> = {
        inner
            .process_queue_table
            .lock()
            .unwrap()
            .keys()
            .filter(|mq| mq.topic == topic && !member.contains(*mq))
            .cloned()
            .collect()
    };
    for mq in &stale {
        if let Some(pq) = inner.process_queue_table.lock().unwrap().get(mq) {
            pq.set_dropped(true);
        }
        on_remove(mq);
        inner.process_queue_table.lock().unwrap().remove(mq);
        changed = true;
    }
    changed
}

/// Java: `client/impl/consumer/RebalancePullImpl.java:75`
/// （`DefaultMQPullConsumer` 的 rebalance 钩子层）。
///
/// `dispatchPullRequest` 空实现（Java:89-92；pull 任务由 schedule 面自持），
/// `computePullFromWhere(WithException)` 恒 0（Java:78-86），摘除经
/// `persist + removeOffset` 恒 true（Java:61-65）。
pub struct RebalancePullImpl<S> {
    /// Java: 基类 `RebalanceImpl` 部分。
    pub inner: RebalanceImpl<S>,
}

/// pull 面监听器签名（对齐 `consumer::MessageQueueListener`：
/// `messageQueueChanged(topic, mqAll, mqDivided)`，`Set` 收敛为 `BTreeSet`）。
pub type PullRebalanceListener<'a> =
    &'a dyn Fn(&str, &BTreeSet<MessageQueue>, &BTreeSet<MessageQueue>);

impl<S: AllocateMessageQueueStrategy> RebalancePullImpl<S> {
    /// Java: `RebalancePullImpl(consumerGroup, messageModel, allocateStrategy,
    /// mQClientFactory, defaultMQPullConsumerImpl)`（std-only 收敛为三元组，
    /// 见 `RebalancePushImpl::new` 同例）。
    pub fn new(consumer_group: &str, message_model: MessageModel, strategy: S) -> Self {
        Self {
            inner: RebalanceImpl::new(consumer_group, message_model, strategy),
        }
    }

    /// Java: `messageQueueChanged(topic, mqAll, mqDivided)`（Java:50-59）：
    /// 监听器存在即回调（Java `try/catch(Throwable)`；Rust 无 checked 异常，
    /// panic 上抛调用方，见偏差）。
    pub fn message_queue_changed(
        &self,
        topic: &str,
        mq_all: &BTreeSet<MessageQueue>,
        divided: &BTreeSet<MessageQueue>,
        listener: Option<PullRebalanceListener<'_>>,
    ) {
        if let Some(notify) = listener {
            notify(topic, mq_all, divided);
        }
    }

    /// Java: `removeUnnecessaryMessageQueue(mq, pq)`（Java:61-65）：
    /// `persist + removeOffset`（经回调注入）后恒 true。
    pub fn remove_unnecessary_message_queue(
        &self,
        mq: &MessageQueue,
        persist: &dyn Fn(&MessageQueue),
        remove_offset: &dyn Fn(&MessageQueue),
    ) -> bool {
        persist(mq);
        remove_offset(mq);
        true
    }

    /// Java: `consumeType()` → `CONSUME_ACTIVELY`（Java:68-71；
    /// 树无 `ConsumeType` 枚举，字符串形态）。
    pub fn consume_type(&self) -> &'static str {
        "CONSUME_ACTIVELY"
    }

    /// Java: `removeDirtyOffset(mq)`（Java:74-76）。
    pub fn remove_dirty_offset(
        &self,
        mq: &MessageQueue,
        remove_offset: &dyn Fn(&MessageQueue),
    ) {
        remove_offset(mq);
    }

    /// Java: `computePullFromWhere(mq)` deprecated（Java:78-81）→ 恒 0。
    pub fn compute_pull_from_where(&self, _mq: &MessageQueue) -> i64 {
        0
    }

    /// Java: `computePullFromWhereWithException(mq)`（Java:83-86）→ `Ok(0)`。
    pub fn compute_pull_from_where_with_exception(
        &self,
        _mq: &MessageQueue,
    ) -> Result<i64, String> {
        Ok(0)
    }

    /// Java: `dispatchPullRequest(pullRequestList)`（Java:89-92）：空实现。
    pub fn dispatch_pull_request(&self, _req: PullRequest) {}

    /// pull 版 `doRebalance`（基类 `RebalanceImpl.java:217-237` 流程 + pull 覆盖）：
    /// 逐订阅 topic 取路由快照分摊（广播全量；集群按策略；空路由/空 cids 跳过），
    /// 建表（起拉位点恒 0）摘失配（`persist + removeOffset`），表变化即回调监听器。
    /// 返回各 topic 的归属分配（`dispatch` 为空故无 `PullRequest` 派发）。
    pub fn do_rebalance(
        &self,
        current_cid: &str,
        all_cids: &HashMap<String, Vec<String>>,
        listener: Option<PullRebalanceListener<'_>>,
        persist: &dyn Fn(&MessageQueue),
        remove_offset: &dyn Fn(&MessageQueue),
    ) -> BTreeMap<String, Vec<MessageQueue>> {
        let mut out = BTreeMap::new();
        for topic in self.inner.subscription_topics() {
            let mq_set = self.inner.get_topic_queues(&topic);
            if mq_set.is_empty() {
                continue;
            }
            let allocated: Vec<MessageQueue> =
                if self.inner.message_model() == MessageModel::Broadcasting {
                    let mut all = mq_set.clone();
                    all.sort();
                    all
                } else {
                    let cids = all_cids.get(&topic).cloned().unwrap_or_default();
                    if cids.is_empty() {
                        continue;
                    }
                    self.inner.rebalance_by_topic(&topic, &mq_set, &cids, current_cid)
                };
            let changed = update_table_no_dispatch(
                &self.inner,
                &topic,
                &allocated,
                &|mq| self.compute_pull_from_where_with_exception(mq),
                &|mq| {
                    persist(mq);
                    remove_offset(mq);
                },
                &|mq| {
                    self.remove_dirty_offset(mq, remove_offset);
                },
            );
            if changed {
                let all_set: BTreeSet<MessageQueue> = mq_set.into_iter().collect();
                let div_set: BTreeSet<MessageQueue> = allocated.iter().cloned().collect();
                self.message_queue_changed(&topic, &all_set, &div_set, listener);
            }
            out.insert(topic, allocated);
        }
        out
    }
}

/// Java: `client/impl/consumer/RebalanceLitePullImpl.java:147`
/// （`DefaultLitePullConsumer` 的 rebalance 钩子层；摘除/`consumeType`/
/// `removeDirtyOffset`/`dispatchPullRequest` 与 pull 面同形，
/// 见 Java:61-76、Java:143-146）。
pub struct RebalanceLitePullImpl<S> {
    /// Java: 基类 `RebalanceImpl` 部分。
    pub inner: RebalanceImpl<S>,
}

impl<S: AllocateMessageQueueStrategy> RebalanceLitePullImpl<S> {
    /// Java: `RebalanceLitePullImpl(consumerGroup, messageModel, allocateStrategy,
    /// mQClientFactory, litePullConsumerImpl)`（std-only 收敛为三元组）。
    pub fn new(consumer_group: &str, message_model: MessageModel, strategy: S) -> Self {
        Self {
            inner: RebalanceImpl::new(consumer_group, message_model, strategy),
        }
    }

    /// Java: `messageQueueChanged(topic, mqAll, mqDivided)`（Java:50-59，
    /// 与 pull 面同形）。
    pub fn message_queue_changed(
        &self,
        topic: &str,
        mq_all: &BTreeSet<MessageQueue>,
        divided: &BTreeSet<MessageQueue>,
        listener: Option<PullRebalanceListener<'_>>,
    ) {
        if let Some(notify) = listener {
            notify(topic, mq_all, divided);
        }
    }

    /// Java: `removeUnnecessaryMessageQueue(mq, pq)`（Java:61-65）：
    /// `persist + removeOffset` 后恒 true。
    pub fn remove_unnecessary_message_queue(
        &self,
        mq: &MessageQueue,
        persist: &dyn Fn(&MessageQueue),
        remove_offset: &dyn Fn(&MessageQueue),
    ) -> bool {
        persist(mq);
        remove_offset(mq);
        true
    }

    /// Java: `consumeType()` → `CONSUME_ACTIVELY`（Java:68-71）。
    pub fn consume_type(&self) -> &'static str {
        "CONSUME_ACTIVELY"
    }

    /// Java: `removeDirtyOffset(mq)`（Java:74-76）。
    pub fn remove_dirty_offset(
        &self,
        mq: &MessageQueue,
        remove_offset: &dyn Fn(&MessageQueue),
    ) {
        remove_offset(mq);
    }

    /// Java deprecated `computePullFromWhere(mq)`（Java:79-91）：
    /// `computePullFromWhereWithException` 包异常，失败返 -1（Java `catch` 后初值）。
    pub fn compute_pull_from_where(
        &self,
        mq: &MessageQueue,
        stored: i64,
        consume_from_where: ConsumeFromWhere,
        consume_timestamp_millis: i64,
        max_offset: &dyn Fn(&MessageQueue) -> Result<i64, String>,
        search_offset: &dyn Fn(&MessageQueue, i64) -> Result<i64, String>,
    ) -> i64 {
        self.compute_pull_from_where_with_exception(
            mq,
            stored,
            consume_from_where,
            consume_timestamp_millis,
            max_offset,
            search_offset,
        )
        .unwrap_or(-1)
    }

    /// Java: `computePullFromWhereWithException(mq)`（Java:94-145）。
    ///
    /// `stored` 为 `readOffset(MEMORY_FIRST_THEN_STORE)` 结果；`LAST/FIRST/
    /// TIMESTAMP` 三态（lite `setConsumeFromWhere` 限定三态，`MIN/MAX`
    /// 无分支落初值 -1，见偏差）；`%RETRY%` 前缀即 `MixAll.RETRY_GROUP_TOPIC_PREFIX`。
    pub fn compute_pull_from_where_with_exception(
        &self,
        mq: &MessageQueue,
        stored: i64,
        consume_from_where: ConsumeFromWhere,
        consume_timestamp_millis: i64,
        max_offset: &dyn Fn(&MessageQueue) -> Result<i64, String>,
        search_offset: &dyn Fn(&MessageQueue, i64) -> Result<i64, String>,
    ) -> Result<i64, String> {
        match consume_from_where {
            // Java:98-124（LAST：有记录用记录；无记录重试取 0 否则 max；余 -1）。
            ConsumeFromWhere::ConsumeFromLastOffset => {
                if stored >= 0 {
                    Ok(stored)
                } else if stored == -1 {
                    if mq.topic.starts_with("%RETRY%") {
                        Ok(0)
                    } else {
                        max_offset(mq)
                    }
                } else {
                    Ok(-1)
                }
            }
            // Java:125-137（FIRST：有记录用记录；无记录取 0；余 -1）。
            ConsumeFromWhere::ConsumeFromFirstOffset => {
                if stored >= 0 {
                    Ok(stored)
                } else if stored == -1 {
                    Ok(0)
                } else {
                    Ok(-1)
                }
            }
            // Java:138-168（TIMESTAMP：有记录用记录；无记录重试取 max
            // 否则按时间戳检索；余 -1；检索异常上抛）。
            ConsumeFromWhere::ConsumeFromTimestamp => {
                if stored >= 0 {
                    Ok(stored)
                } else if stored == -1 {
                    if mq.topic.starts_with("%RETRY%") {
                        max_offset(mq)
                    } else {
                        search_offset(mq, consume_timestamp_millis)
                    }
                } else {
                    Ok(-1)
                }
            }
            // Java switch 无 MIN/MAX 分支：初值 -1 保持。
            ConsumeFromWhere::ConsumeFromMinOffset
            | ConsumeFromWhere::ConsumeFromMaxOffset => Ok(-1),
        }
    }

    /// Java: `dispatchPullRequest(pullRequestList)`（Java:143-146）：空实现。
    pub fn dispatch_pull_request(&self, _req: PullRequest) {}

    /// lite 版 `doRebalance`（流程同 pull 面；起拉位点走 lite 三态 compute，
    /// 位点源/上限/时间戳检索经闭包注入，对齐 `offsetStore.readOffset` +
    /// `MQAdminImpl.maxOffset/searchOffset`）。
    pub fn do_rebalance(
        &self,
        current_cid: &str,
        all_cids: &HashMap<String, Vec<String>>,
        consume_from_where: ConsumeFromWhere,
        consume_timestamp_millis: i64,
        stored: &dyn Fn(&MessageQueue) -> i64,
        max_offset: &dyn Fn(&MessageQueue) -> Result<i64, String>,
        search_offset: &dyn Fn(&MessageQueue, i64) -> Result<i64, String>,
        listener: Option<PullRebalanceListener<'_>>,
        persist: &dyn Fn(&MessageQueue),
        remove_offset: &dyn Fn(&MessageQueue),
    ) -> BTreeMap<String, Vec<MessageQueue>> {
        let mut out = BTreeMap::new();
        for topic in self.inner.subscription_topics() {
            let mq_set = self.inner.get_topic_queues(&topic);
            if mq_set.is_empty() {
                continue;
            }
            let allocated: Vec<MessageQueue> =
                if self.inner.message_model() == MessageModel::Broadcasting {
                    let mut all = mq_set.clone();
                    all.sort();
                    all
                } else {
                    let cids = all_cids.get(&topic).cloned().unwrap_or_default();
                    if cids.is_empty() {
                        continue;
                    }
                    self.inner.rebalance_by_topic(&topic, &mq_set, &cids, current_cid)
                };
            let changed = update_table_no_dispatch(
                &self.inner,
                &topic,
                &allocated,
                &|mq| {
                    self.compute_pull_from_where_with_exception(
                        mq,
                        stored(mq),
                        consume_from_where,
                        consume_timestamp_millis,
                        max_offset,
                        search_offset,
                    )
                },
                &|mq| {
                    persist(mq);
                    remove_offset(mq);
                },
                &|mq| {
                    self.remove_dirty_offset(mq, remove_offset);
                },
            );
            if changed {
                let all_set: BTreeSet<MessageQueue> = mq_set.into_iter().collect();
                let div_set: BTreeSet<MessageQueue> = allocated.iter().cloned().collect();
                self.message_queue_changed(&topic, &all_set, &div_set, listener);
            }
            out.insert(topic, allocated);
        }
        out
    }
}

#[cfg(test)]
mod rebalance_runtime_tests {
    use super::*;

    fn topic_queues(topic: &str, broker: &str, n: i32) -> Vec<MessageQueue> {
        (0..n)
            .map(|i| MessageQueue {
                topic: topic.to_string(),
                broker_name: broker.to_string(),
                queue_id: i,
            })
            .collect()
    }

    fn cid_map(topic: &str, cids: &[String]) -> HashMap<String, Vec<String>> {
        let mut m = HashMap::new();
        m.insert(topic.to_string(), cids.to_vec());
        m
    }

    #[test]
    fn do_rebalance_clustering_covers_disjoint() {
        // Java RebalanceImpl.java:65-120 + rebalanceByTopic：CLUSTERING 按策略瓜分。
        let r0 = RebalanceImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        let r1 = RebalanceImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        for r in [&r0, &r1] {
            r.subscribe("T", "*", "TAG");
            r.update_topic_subscribe_info("T", topic_queues("T", "broker-a", 4));
        }
        let cids = vec!["c0".to_string(), "c1".to_string()];
        let base_remove0 = |mq: &MessageQueue, _order: bool| {
            r0.remove_unnecessary_message_queue_base(mq)
        };
        let base_remove1 = |mq: &MessageQueue, _order: bool| {
            r1.remove_unnecessary_message_queue_base(mq)
        };
        let d0 = r0.do_rebalance("c0", &cid_map("T", &cids), false, &|_| Ok(0), &base_remove0);
        let d1 = r1.do_rebalance("c1", &cid_map("T", &cids), false, &|_| Ok(0), &base_remove1);
        assert_eq!(d0.len(), 2);
        assert_eq!(d1.len(), 2);
        let mut all: Vec<i32> = d0
            .iter()
            .chain(d1.iter())
            .map(|req| req.mq.queue_id)
            .collect();
        all.sort();
        assert_eq!(all, vec![0, 1, 2, 3]);
        assert_eq!(r0.process_queue_count(), 2);
        assert_eq!(r0.pending_len(), 2);
        // 第二轮收缩：只剩 1 个队列归属 → 摘除多余 PQ 并标记 dropped。
        r0.update_topic_subscribe_info("T", topic_queues("T", "broker-a", 4));
        let only: Vec<MessageQueue> = vec![d0[0].mq.clone()];
        r0.update_process_queue_table_in_rebalance("T", &topic_queues("T", "broker-a", 4), &only, false, &|_| Ok(0), &|mq, _| r0.remove_unnecessary_message_queue_base(mq));
        assert_eq!(r0.process_queue_count(), 1);
    }

    #[test]
    fn update_table_skips_unresolved_and_exception_offsets() {
        // Java computePullFromWhere：-1（无记录待定）/ -2（broker 异常）
        // 本轮不建表不派发，等下轮 rebalance。
        let r = RebalanceImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        r.subscribe("T", "*", "TAG");
        r.update_topic_subscribe_info("T", topic_queues("T", "broker-a", 2));
        let cids = vec!["c0".to_string()];
        let d = r.do_rebalance(
            "c0",
            &cid_map("T", &cids),
            false,
            &|mq| {
                if mq.queue_id == 0 {
                    Ok(-1)
                } else {
                    Err("fetchConsumeOffsetFromBroker exception".to_string())
                }
            },
            &|mq, _| r.remove_unnecessary_message_queue_base(mq),
        );
        assert!(d.is_empty());
        assert_eq!(r.process_queue_count(), 0);
        assert_eq!(r.pending_len(), 0);
    }

    #[test]
    fn update_table_marks_dropped_before_remove_callback() {
        // Java 摘除原序：先 `setDropped(true)`，再调 order 感知的 remove。
        let r = RebalanceImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        r.subscribe("T", "*", "TAG");
        r.update_topic_subscribe_info("T", topic_queues("T", "broker-a", 2));
        let cids = vec!["c0".to_string()];
        let d = r.do_rebalance(
            "c0",
            &cid_map("T", &cids),
            true,
            &|_| Ok(0),
            &|mq, _| r.remove_unnecessary_message_queue_base(mq),
        );
        assert_eq!(d.len(), 2);
        // 收缩到 1 队列：摘除回调观察到 dropped 已置位。
        let only = vec![d[0].mq.clone()];
        let seen: std::sync::Mutex<Vec<(i32, bool)>> = std::sync::Mutex::new(Vec::new());
        r.update_process_queue_table_in_rebalance(
            "T",
            &topic_queues("T", "broker-a", 2),
            &only,
            true,
            &|_| Ok(0),
            &|mq, _| {
                let flagged = r
                    .process_queue_snapshot()
                    .into_iter()
                    .find(|(m, _)| m == mq)
                    .map(|(_, dropped)| dropped)
                    .unwrap_or(false);
                seen.lock().unwrap().push((mq.queue_id, flagged));
                r.remove_unnecessary_message_queue_base(mq)
            },
        );
        assert_eq!(r.process_queue_count(), 1);
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(seen[0].1, "摘除回调应观察到 dropped 已置位");
    }

    #[test]
    fn do_rebalance_broadcasting_gets_all() {
        // Java BROADCASTING 分支：每个消费者拿全量队列。
        let r = RebalanceImpl::new("G", MessageModel::Broadcasting, AllocateAveragely);
        r.subscribe("T", "*", "TAG");
        r.update_topic_subscribe_info("T", topic_queues("T", "broker-a", 3));
        let cids = vec!["c0".to_string(), "c1".to_string()];
        let d = r.do_rebalance("c0", &cid_map("T", &cids), false, &|_| Ok(7), &|mq, _| r.remove_unnecessary_message_queue_base(mq));
        assert_eq!(d.len(), 3);
        assert!(d.iter().all(|req| req.next_offset == 7));
        // truncate：路由收缩后摘除不在路由中的队列。
        r.update_topic_subscribe_info("T", topic_queues("T", "broker-a", 2));
        let gone = r.truncate_message_queue_not_my_topic("T");
        assert_eq!(gone.len(), 1);
        assert_eq!(r.process_queue_count(), 2);
    }

    #[test]
    fn delayed_pull_roundtrip_without_sleep() {
        // Java executePullRequestLater：到期前不可收割，到期后可收割（不断言墙钟触发）。
        let r = RebalanceImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        r.subscribe("T", "*", "TAG");
        r.update_topic_subscribe_info("T", topic_queues("T", "broker-a", 1));
        let mq = topic_queues("T", "broker-a", 1)[0].clone();
        let req = PullRequest {
            consumer_group: "G".to_string(),
            mq,
            process_queue: Arc::new(ProcessQueue::new()),
            next_offset: 0,
        };
        r.execute_pull_request_later(req, 50);
        assert_eq!(r.delayed_len(), 1);
        assert_eq!(r.take_due_requests(i64::MAX), 1);
        assert_eq!(r.pending_len(), 1);
        assert_eq!(r.delayed_len(), 0);
        let reqs = r.take_pending();
        assert_eq!(reqs.len(), 1);
    }

    #[test]
    fn push_message_queue_changed_rescales_thresholds() {
        // Java RebalancePushImpl.java:51-83：subVersion 刷新 + topic 阈值按活跃数重算。
        let p = RebalancePushImpl::new(
            "G",
            MessageModel::Clustering,
            AllocateAveragely,
            ConsumeFromWhere::ConsumeFromLastOffset,
            1000,
            100,
        );
        p.inner.subscribe("T", "*", "TAG");
        let all = topic_queues("T", "broker-a", 8);
        let divided = topic_queues("T", "broker-a", 4);
        let before = p.sub_version();
        assert!(before > 0);
        p.message_queue_changed("T", &all, &divided);
        assert_eq!(p.pull_threshold_for_queue(), 250);
        assert_eq!(p.pull_threshold_size_for_queue_mib(), 25);
        assert!(p.sub_version() >= before);
        let sub = p.inner.get_subscription("T").unwrap();
        assert_eq!(sub.sub_version, p.sub_version());
    }

    #[test]
    fn push_compute_pull_from_where_branches() {
        // Java RebalancePushImpl.java:142-230：LAST/MIN/MAX/TIMESTAMP + -1/-2 处理。
        let p = RebalancePushImpl::new(
            "G",
            MessageModel::Clustering,
            AllocateAveragely,
            ConsumeFromWhere::ConsumeFromLastOffset,
            -1,
            -1,
        );
        let mq = topic_queues("T", "broker-a", 1)[0].clone();
        assert_eq!(p.compute_pull_from_where_with_exception(&mq, 42, 0, 100), Ok(42));
        // 无记录 → 非重试取 max
        assert_eq!(p.compute_pull_from_where_with_exception(&mq, -1, 0, 100), Ok(100));
        // 重试 topic → 0
        let retry = MessageQueue {
            topic: "%RETRY%G".to_string(),
            broker_name: "broker-a".to_string(),
            queue_id: 0,
        };
        assert_eq!(p.compute_pull_from_where_with_exception(&retry, -1, 0, 100), Ok(0));
        // broker 异常 → Err
        assert!(p.compute_pull_from_where_with_exception(&mq, -2, 0, 100).is_err());
        // MIN / MAX / TIMESTAMP 回退
        p.set_consume_from_where(ConsumeFromWhere::ConsumeFromMinOffset);
        assert_eq!(p.compute_pull_from_where_with_exception(&mq, -1, 3, 100), Ok(3));
        p.set_consume_from_where(ConsumeFromWhere::ConsumeFromMaxOffset);
        assert_eq!(p.compute_pull_from_where_with_exception(&mq, -1, 3, 100), Ok(100));
        p.set_consume_from_where(ConsumeFromWhere::ConsumeFromTimestamp);
        assert_eq!(p.compute_pull_from_where_with_exception(&mq, -1, 3, 100), Ok(3));
        // 脏位点纠偏
        assert_eq!(p.remove_dirty_offset(1, 5), Some(5));
        assert_eq!(p.remove_dirty_offset(9, 5), None);
    }

    #[test]
    fn push_remove_unnecessary_with_temp_message_defers() {
        // Java RebalancePushImpl.java:85-130：有序暂存消息 → 延迟解锁，本次不摘除。
        let p = RebalancePushImpl::new(
            "G",
            MessageModel::Clustering,
            AllocateAveragely,
            ConsumeFromWhere::ConsumeFromLastOffset,
            -1,
            -1,
        );
        p.inner.subscribe("T", "*", "TAG");
        p.inner.update_topic_subscribe_info("T", topic_queues("T", "broker-a", 1));
        let cids = vec!["c0".to_string()];
        let d = p.inner.do_rebalance(
            "c0",
            &cid_map("T", &cids),
            true,
            &|_| Ok(0),
            &|mq, order| p.remove_unnecessary_message_queue(mq, &|_| {}, &|_| {}, order),
        );
        assert_eq!(d.len(), 1);
        let mq = d[0].mq.clone();
        // 模拟顺序暂存：Java hasTempMessage（ProcessQueue.java:331-335）检查消息树非空；
        // 取走一条后树仍有剩余即视为有暂存。
        let pq = d[0].process_queue.clone();
        for o in 0..2 {
            pq.put_message(vec![{
                let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
                let mut m = crate::common::message::MessageExt::new("T", vec![9], host);
                m.queue_offset = o;
                m
            }]);
        }
        let _taken = pq.take_messages(1);
        assert!(pq.has_temp_message());
        let removed = p.remove_unnecessary_message_queue(&mq, &|_| {}, &|_| {}, true);
        assert!(!removed, "有暂存消息时应延迟摘除");
        assert_eq!(p.inner.process_queue_count(), 1);
        assert_eq!(p.inner.delayed_len(), 1);
        // 非有序路径直接摘除
        let removed = p.remove_unnecessary_message_queue(&mq, &|_| {}, &|_| {}, false);
        assert!(removed);
        assert_eq!(p.inner.process_queue_count(), 0);
    }

    // ---------------- Wave D2 ----------------

    fn d2_mqs(topic: &str, n: i32) -> Vec<MessageQueue> {
        topic_queues(topic, "broker-a", n)
    }

    #[test]
    fn d2_md5_vectors_match_rfc1321() {
        // MD5("") / MD5("abc") 标准向量；hash 取前 4 字节大端（Java:115-123）。
        assert_eq!(
            md5_digest(b""),
            [
                0xd4, 0x1d, 0x8c, 0xd9, 0x8f, 0x00, 0xb2, 0x04, 0xe9, 0x80, 0x09, 0x98,
                0xec, 0xf8, 0x42, 0x7e
            ]
        );
        assert_eq!(
            md5_digest(b"abc"),
            [
                0x90, 0x01, 0x50, 0x98, 0x3c, 0xd2, 0x4f, 0xb0, 0xd6, 0x96, 0x3f, 0x7d,
                0x28, 0xe1, 0x7f, 0x72
            ]
        );
        assert_eq!(Md5Hash.hash(""), 0xd41d8cd9);
        assert_eq!(Md5Hash.hash("abc"), 0x90015098);
    }

    #[test]
    fn d2_consistent_hash_router_ring_semantics() {
        // Java ConsistentHashRouter.java:59-112：add/remove/route/getExistingReplicas。
        #[derive(Clone)]
        struct T(&'static str);
        impl Node for T {
            fn key(&self) -> String {
                self.0.to_string()
            }
        }
        let nodes = vec![T("c0"), T("c1")];
        let mut r = ConsistentHashRouter::new(nodes, 10);
        assert_eq!(r.ring_len(), 20);
        assert_eq!(r.get_existing_replicas(&T("c0")), 10);
        // 路由稳定：同一键恒定命中同一节点；全键覆盖两节点。
        let k0 = r.route_node("k0").unwrap().0;
        assert_eq!(r.route_node("k0").unwrap().0, k0);
        let mut seen = std::collections::HashSet::new();
        for i in 0..50 {
            seen.insert(r.route_node(&format!("key-{}", i)).unwrap().0);
        }
        assert_eq!(seen.len(), 2);
        // 移除后副本清零、路由仅剩存活节点。
        r.remove_node(&T("c1"));
        assert_eq!(r.ring_len(), 10);
        assert_eq!(r.get_existing_replicas(&T("c1")), 0);
        for i in 0..20 {
            assert_eq!(r.route_node(&format!("gone-{}", i)).unwrap().0, "c0");
        }
        // 增量副本续排：再加 5 个副本 → 15。
        r.add_node(&T("c0"), 5);
        assert_eq!(r.get_existing_replicas(&T("c0")), 15);
        // 空环返 None（Java null）。
        let empty: ConsistentHashRouter<T> = ConsistentHashRouter::new(vec![], 10);
        assert!(empty.route_node("x").is_none());
    }

    #[test]
    fn d2_virtual_node_key_shape() {
        // Java VirtualNode.java:27-29：getKey = physical + "-" + index。
        #[derive(Clone)]
        struct C(&'static str);
        impl Node for C {
            fn key(&self) -> String {
                self.0.to_string()
            }
        }
        let v = VirtualNode::new(C("c0"), 3);
        assert_eq!(v.key(), "c0-3");
        assert!(v.is_virtual_node_of(&C("c0")));
        assert!(!v.is_virtual_node_of(&C("c1")));
    }

    #[test]
    fn d2_allocate_consistent_hash_covers_and_names() {
        // Java AllocateMessageQueueConsistentHash.java:63-95。
        let s = AllocateMessageQueueConsistentHash::new();
        assert_eq!(s.name(), "CONSISTENT_HASH");
        assert_eq!(s.virtual_node_count(), 10);
        let mqs = d2_mqs("T", 8);
        let cids = vec!["c0".to_string(), "c1".to_string(), "c2".to_string()];
        // 全覆盖 + 互斥（每队列恰归属一个消费者）。
        let mut total = 0;
        for c in &cids {
            total += s.allocate(c, &mqs, &cids).len();
        }
        assert_eq!(total, mqs.len());
        let a0 = s.allocate("c0", &mqs, &cids);
        let a1 = s.allocate("c1", &mqs, &cids);
        assert!(a0.iter().all(|m| !a1.contains(m)));
        // 空输入 → 空集（Java IAE 收敛）；未知消费者 → 空集。
        assert!(s.allocate("", &mqs, &cids).is_empty());
        assert!(s.allocate("c0", &[], &cids).is_empty());
        assert!(s.allocate("c0", &mqs, &[]).is_empty());
        assert!(s.allocate("ghost", &mqs, &cids).is_empty());
        // 自定义哈希可装配且仍全覆盖。
        #[derive(Clone)]
        struct ConstHash;
        impl HashFunction for ConstHash {
            fn hash(&self, _key: &str) -> i64 {
                7
            }
        }
        let sc = AllocateMessageQueueConsistentHash::with_custom_hash(
            4,
            std::sync::Arc::new(ConstHash),
        );
        assert_eq!(sc.virtual_node_count(), 4);
        let mut total_c = 0;
        for c in &cids {
            total_c += sc.allocate(c, &mqs, &cids).len();
        }
        assert_eq!(total_c, mqs.len());
        // 路由键形态 = MessageQueue#toString（Java:96-98）。
        assert_eq!(
            message_queue_hash_key(&mqs[0]),
            "MessageQueue [topic=T, brokerName=broker-a, queueId=0]"
        );
    }

    #[test]
    fn d2_rebalance_pull_impl_overrides() {
        // Java RebalancePullImpl.java:50-92。
        let r = RebalancePullImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        assert_eq!(r.consume_type(), "CONSUME_ACTIVELY");
        let mq = d2_mqs("T", 1)[0].clone();
        assert_eq!(r.compute_pull_from_where(&mq), 0);
        assert_eq!(r.compute_pull_from_where_with_exception(&mq), Ok(0));
        // dispatch 空实现：无 pending 堆积。
        r.dispatch_pull_request(PullRequest {
            consumer_group: "G".to_string(),
            mq: mq.clone(),
            process_queue: std::sync::Arc::new(ProcessQueue::new()),
            next_offset: 0,
        });
        assert_eq!(r.inner.pending_len(), 0);
        // 摘除：persist + removeOffset 后恒 true。
        let persisted = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let removed_ids = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let p2 = std::sync::Arc::clone(&persisted);
        let r2 = std::sync::Arc::clone(&removed_ids);
        assert!(r.remove_unnecessary_message_queue(
            &mq,
            &|m| p2.lock().unwrap().push(m.clone()),
            &|m| r2.lock().unwrap().push(m.clone()),
        ));
        assert_eq!(persisted.lock().unwrap().len(), 1);
        assert_eq!(removed_ids.lock().unwrap().len(), 1);
        // dirty 摘除透传。
        r.remove_dirty_offset(&mq, &|m| r2.lock().unwrap().push(m.clone()));
        assert_eq!(removed_ids.lock().unwrap().len(), 2);
        // listener 回调三元组。
        let seen = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let s2 = std::sync::Arc::clone(&seen);
        let mut all = BTreeSet::new();
        all.insert(mq.clone());
        r.message_queue_changed(
            "T",
            &all,
            &all,
            Some(&|t, a, d| {
                s2.lock()
                    .unwrap()
                    .push((t.to_string(), a.len(), d.len()));
            }),
        );
        assert_eq!(seen.lock().unwrap().as_slice(), &[("T".to_string(), 1, 1)]);
        // 无监听器不 panic。
        r.message_queue_changed("T", &all, &all, None);
    }

    #[test]
    fn d2_rebalance_pull_do_rebalance_flow() {
        // 基类 doRebalance Java:217-307 + pull 覆盖：建表/ listener 触发/失配摘除。
        let r = RebalancePullImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        r.inner.subscribe("T", "*", "TAG");
        r.inner.update_topic_subscribe_info("T", d2_mqs("T", 4));
        let cids = vec!["c0".to_string(), "c1".to_string()];
        let fired = std::sync::Arc::new(std::sync::Mutex::new(0));
        let f2 = std::sync::Arc::clone(&fired);
        let alloc = r.do_rebalance(
            "c0",
            &cid_map("T", &cids),
            Some(&|_, _, _| {
                *f2.lock().unwrap() += 1;
            }),
            &|_| {},
            &|_| {},
        );
        assert_eq!(alloc["T"].len(), 2);
        assert_eq!(*fired.lock().unwrap(), 1, "建表变化应回调一次");
        assert_eq!(r.inner.process_queue_count(), 2);
        // 二次同输入：无变化 → 不回调。
        let alloc2 = r.do_rebalance("c0", &cid_map("T", &cids), Some(&|_, _, _| {
            *fired.lock().unwrap() += 1;
        }), &|_| {}, &|_| {});
        assert_eq!(alloc2["T"].len(), 2);
        assert_eq!(*fired.lock().unwrap(), 1);
        // 路由收缩：失配摘除 + dropped + persist/remove。
        r.inner.update_topic_subscribe_info("T", d2_mqs("T", 2));
        let gone = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let g2 = std::sync::Arc::clone(&gone);
        let alloc3 = r.do_rebalance(
            "c0",
            &cid_map("T", &cids),
            None,
            &|_| {},
            &|m| g2.lock().unwrap().push(m.clone()),
        );
        assert_eq!(alloc3["T"].len(), 1);
        assert_eq!(gone.lock().unwrap().len(), 1);
        assert_eq!(*fired.lock().unwrap(), 1);
    }

    #[test]
    fn d2_rebalance_lite_compute_branches() {
        // Java RebalanceLitePullImpl.java:79-145 三态 compute。
        let r = RebalanceLitePullImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        assert_eq!(r.consume_type(), "CONSUME_ACTIVELY");
        let mq = d2_mqs("T", 1)[0].clone();
        let retry = MessageQueue {
            topic: "%RETRY%G".to_string(),
            broker_name: "broker-a".to_string(),
            queue_id: 0,
        };
        let max_ok = |_: &MessageQueue| Ok(99);
        let search_ok = |_: &MessageQueue, ts: i64| Ok(1000 + ts);
        let max_err = |_: &MessageQueue| Err::<i64, String>("boom".to_string());
        // LAST：有记录直返；无记录非重试取 max；重试取 0；-2 → -1；max 异常上抛。
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &mq, 42, ConsumeFromWhere::ConsumeFromLastOffset, 0, &max_ok, &search_ok
            ),
            Ok(42)
        );
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &mq, -1, ConsumeFromWhere::ConsumeFromLastOffset, 0, &max_ok, &search_ok
            ),
            Ok(99)
        );
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &retry, -1, ConsumeFromWhere::ConsumeFromLastOffset, 0, &max_ok, &search_ok
            ),
            Ok(0)
        );
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &mq, -2, ConsumeFromWhere::ConsumeFromLastOffset, 0, &max_ok, &search_ok
            ),
            Ok(-1)
        );
        assert!(r
            .compute_pull_from_where_with_exception(
                &mq, -1, ConsumeFromWhere::ConsumeFromLastOffset, 0, &max_err, &search_ok
            )
            .is_err());
        // FIRST：有记录直返；无记录 0；-2 → -1。
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &mq, 7, ConsumeFromWhere::ConsumeFromFirstOffset, 0, &max_err, &search_ok
            ),
            Ok(7)
        );
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &mq, -1, ConsumeFromWhere::ConsumeFromFirstOffset, 0, &max_err, &search_ok
            ),
            Ok(0)
        );
        // TIMESTAMP：有记录直返；无记录检索；重试取 max；-2 → -1。
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &mq, -1, ConsumeFromWhere::ConsumeFromTimestamp, 5, &max_ok, &search_ok
            ),
            Ok(1005)
        );
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &retry, -1, ConsumeFromWhere::ConsumeFromTimestamp, 5, &max_ok, &search_ok
            ),
            Ok(99)
        );
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &mq, -2, ConsumeFromWhere::ConsumeFromTimestamp, 5, &max_ok, &search_ok
            ),
            Ok(-1)
        );
        // MIN/MAX 无分支 → -1（Java switch 初值保持）。
        assert_eq!(
            r.compute_pull_from_where_with_exception(
                &mq, -1, ConsumeFromWhere::ConsumeFromMinOffset, 0, &max_ok, &search_ok
            ),
            Ok(-1)
        );
        // deprecated 形态异常收敛 -1。
        assert_eq!(
            r.compute_pull_from_where(
                &mq, -1, ConsumeFromWhere::ConsumeFromLastOffset, 0, &max_err, &search_ok
            ),
            -1
        );
        // removeDirtyOffset 透传 + dispatch 空实现。
        let hit = std::sync::Arc::new(std::sync::Mutex::new(false));
        let h2 = std::sync::Arc::clone(&hit);
        r.remove_dirty_offset(&mq, &|_| *h2.lock().unwrap() = true);
        assert!(*hit.lock().unwrap());
        r.dispatch_pull_request(PullRequest {
            consumer_group: "G".to_string(),
            mq,
            process_queue: std::sync::Arc::new(ProcessQueue::new()),
            next_offset: 0,
        });
        assert_eq!(r.inner.pending_len(), 0);
    }

    #[test]
    fn d2_rebalance_lite_do_rebalance_uses_lite_compute() {
        // lite doRebalance：起拉位点走三态（stored 注入），表成员与分配一致。
        let r = RebalanceLitePullImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        r.inner.subscribe("T", "*", "TAG");
        r.inner.update_topic_subscribe_info("T", d2_mqs("T", 4));
        let cids = vec!["c0".to_string(), "c1".to_string()];
        let alloc = r.do_rebalance(
            "c0",
            &cid_map("T", &cids),
            ConsumeFromWhere::ConsumeFromFirstOffset,
            0,
            &|_| -1,
            &|_| Ok(50),
            &|_, _| Ok(60),
            None,
            &|_| {},
            &|_| {},
        );
        assert_eq!(alloc["T"].len(), 2);
        assert_eq!(r.inner.process_queue_count(), 2);
        // stored = -2（脏）→ 跳过建表（Ok(-1) 不满足 >= 0）。
        let r2 = RebalanceLitePullImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        r2.inner.subscribe("T", "*", "TAG");
        r2.inner.update_topic_subscribe_info("T", d2_mqs("T", 4));
        let alloc2 = r2.do_rebalance(
            "c0",
            &cid_map("T", &cids),
            ConsumeFromWhere::ConsumeFromLastOffset,
            0,
            &|_| -2,
            &|_| Ok(50),
            &|_, _| Ok(60),
            None,
            &|_| {},
            &|_| {},
        );
        assert_eq!(alloc2["T"].len(), 2, "分配照算");
        assert_eq!(r2.inner.process_queue_count(), 0, "位点待定不建表");
    }

    #[test]
    fn d2_rebalance_broadcasting_pull_gets_all() {
        // 广播模式不看 cids（基类 rebalanceByTopic Java:239-257）。
        let r = RebalancePullImpl::new("G", MessageModel::Broadcasting, AllocateAveragely);
        r.inner.subscribe("T", "*", "TAG");
        r.inner.update_topic_subscribe_info("T", d2_mqs("T", 3));
        let alloc = r.do_rebalance("c0", &HashMap::new(), None, &|_| {}, &|_| {});
        assert_eq!(alloc["T"].len(), 3);
    }

    #[test]
    fn d2_rebalance_pull_clears_dirty_before_compute() {
        // Java RebalanceImpl.java:375 `removeDirtyOffset(mq)` 在 :380 `compute`
        // 之前；RebalancePullImpl.java:67-69 经 `removeOffset` 清内存。
        // 内存 (T,0)=100、表缺失，rebalance 分配后内存须清为 -1（缺失）。
        let r = RebalancePullImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        r.inner.subscribe("T", "*", "TAG");
        let mq0 = d2_mqs("T", 1)[0].clone();
        r.inner.update_topic_subscribe_info("T", vec![mq0.clone()]);
        assert_eq!(r.inner.process_queue_count(), 0);
        let mem: std::sync::Arc<std::sync::Mutex<BTreeMap<MessageQueue, i64>>> =
            std::sync::Arc::new(std::sync::Mutex::new(BTreeMap::new()));
        mem.lock().unwrap().insert(mq0.clone(), 100);
        let mem_rm = std::sync::Arc::clone(&mem);
        let mem_probe = std::sync::Arc::clone(&mem);
        let cids = vec!["c0".to_string()];
        let alloc = r.do_rebalance(
            "c0",
            &cid_map("T", &cids),
            None,
            &|_| {},
            &|mq| {
                mem_rm.lock().unwrap().remove(mq);
            },
        );
        assert_eq!(alloc["T"].len(), 1);
        assert_eq!(r.inner.process_queue_count(), 1);
        assert!(
            mem_probe.lock().unwrap().get(&mq0).is_none(),
            "dirty offset must be cleared (read -> -1), not keep 100"
        );
    }

    #[test]
    fn d2_rebalance_lite_clears_dirty_falls_back_to_max() {
        // Java RebalanceImpl.java:375 + RebalanceLitePullImpl.java:73-75
        // `removeDirtyOffset`（清内存）后 :95/:115/:126 `compute`
        // 读到 -1 回退 `maxOffset`（LAST 非重试分支）。
        let r = RebalanceLitePullImpl::new("G", MessageModel::Clustering, AllocateAveragely);
        r.inner.subscribe("T", "*", "TAG");
        let mq0 = d2_mqs("T", 1)[0].clone();
        r.inner.update_topic_subscribe_info("T", vec![mq0.clone()]);
        let mem: std::sync::Arc<std::sync::Mutex<BTreeMap<MessageQueue, i64>>> =
            std::sync::Arc::new(std::sync::Mutex::new(BTreeMap::new()));
        mem.lock().unwrap().insert(mq0.clone(), 100);
        let mem_rd = std::sync::Arc::clone(&mem);
        let mem_rm = std::sync::Arc::clone(&mem);
        let mem_probe = std::sync::Arc::clone(&mem);
        let seen: std::sync::Arc<std::sync::Mutex<Vec<i64>>> =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_w = std::sync::Arc::clone(&seen);
        let max_used = std::sync::Arc::new(std::sync::Mutex::new(false));
        let max_used_w = std::sync::Arc::clone(&max_used);
        let cids = vec!["c0".to_string()];
        let alloc = r.do_rebalance(
            "c0",
            &cid_map("T", &cids),
            ConsumeFromWhere::ConsumeFromLastOffset,
            0,
            &|mq| {
                let v = mem_rd.lock().unwrap().get(mq).copied().unwrap_or(-1);
                seen_w.lock().unwrap().push(v);
                v
            },
            &|_| {
                *max_used_w.lock().unwrap() = true;
                Ok(88)
            },
            &|_, _| Ok(60),
            None,
            &|_| {},
            &|mq| {
                mem_rm.lock().unwrap().remove(mq);
            },
        );
        assert_eq!(alloc["T"].len(), 1);
        assert_eq!(r.inner.process_queue_count(), 1, "max 88 >= 0 应建表");
        assert!(
            mem_probe.lock().unwrap().get(&mq0).is_none(),
            "dirty offset must be cleared (read -> -1), not keep 100"
        );
        assert_eq!(
            seen.lock().unwrap().as_slice(),
            &[-1],
            "compute 必须在清脏后读到 -1 才能回退 maxOffset"
        );
        assert!(*max_used.lock().unwrap(), "LAST 无记录应回退 broker maxOffset");
    }
}
