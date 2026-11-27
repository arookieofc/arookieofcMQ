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
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct MessageQueue {
    pub topic: String,
    pub broker_name: String,
    pub queue_id: i32,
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
/// `RebalancePushImpl.java:35-37`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumeFromWhere {
    /// Java: `CONSUME_FROM_LAST_OFFSET`（默认）
    ConsumeFromLastOffset,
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
        // 模拟顺序暂存：take 后不 commit
        let pq = d[0].process_queue.clone();
        pq.put_message(vec![{
            let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
            let mut m = crate::common::message::MessageExt::new("T", vec![9], host);
            m.queue_offset = 0;
            m
        }]);
        let _taken = pq.take_messages(10);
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
}
