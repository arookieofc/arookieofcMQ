//! 轮转队列 —— 1:1 对齐 `org.apache.rocketmq.common.queue.RoundQueue`
//!（`common/src/main/java/org/apache/rocketmq/common/queue/RoundQueue.java`
//! 全文，tag 42df791：41 行，`put` 去重 + 满容淘汰队头）。
//!
//! DEVIATIONS: Java 以 `Queue<E>`（`LinkedList`）+ `contains` 线性去重；
//! 此处以 `VecDeque<T>` 建模（`T: PartialEq` 支撑 `contains` 同语义）；
//! 非线程安全（Java 明确 `not thread safe`），调用方负责同步。

use std::collections::VecDeque;

/// Java: `RoundQueue<E>`（定容去重队列；满时 `poll` 队头再 `add`）。
#[derive(Debug, Clone)]
pub struct RoundQueue<T> {
    queue: VecDeque<T>,
    capacity: usize,
}

impl<T: PartialEq> RoundQueue<T> {
    /// Java: `RoundQueue(int capacity)`。
    pub fn new(capacity: usize) -> Self {
        Self {
            queue: VecDeque::new(),
            capacity,
        }
    }

    /// Java: `put(E e)` —— 已含返 false；`size >= capacity` 先 `poll` 队头
    /// （空队 `poll` 得 null、无操作），再 `add` 返 true。无零容守卫：
    /// `capacity == 0` 时照样 `poll`(no-op)+`add`，返 true、长度变 1。
    pub fn put(&mut self, e: T) -> bool {
        if self.queue.contains(&e) {
            return false;
        }
        if self.queue.len() >= self.capacity {
            self.queue.pop_front();
        }
        self.queue.push_back(e);
        true
    }

    /// 当前长度（Java 无此方法，测试/调用方辅助）。
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// 是否为空（测试/调用方辅助）。
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Java RoundQueue：去重 + 满容淘汰队头。
    #[test]
    fn put_dedup_and_evict() {
        let mut q = RoundQueue::new(2);
        assert!(q.put(1));
        assert!(q.put(2));
        assert!(!q.put(1));
        assert_eq!(q.len(), 2);
        assert!(q.put(3));
        assert_eq!(q.len(), 2);
        assert!(!q.put(2));
        assert!(q.put(1));
    }

    // Java RoundQueue 无零容守卫：capacity 0 时 poll(no-op) + add，返 true、len 1。
    #[test]
    fn put_capacity_zero_matches_java() {
        let mut q = RoundQueue::new(0);
        assert!(q.put(1));
        assert_eq!(q.len(), 1);
    }
}
