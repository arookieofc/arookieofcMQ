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
}
