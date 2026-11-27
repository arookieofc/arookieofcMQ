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

use std::collections::{BTreeMap, HashSet};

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
