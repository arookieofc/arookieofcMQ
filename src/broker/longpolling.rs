//! broker 长轮询支撑类型 —— 1:1 对齐 `org.apache.rocketmq.broker.longpolling`
//!（tag 42df791）与 `org.apache.rocketmq.store.MessageArrivingListener`。
//!
//! | Rust 项 | Java 源 |
//! |---------|---------|
//! | [`MessageArrivingListener`] | `store/.../MessageArrivingListener.java` 全文（`arriving` 7 参） |
//! | [`NotifyMessageArrivingListener`] | `broker/longpolling/NotifyMessageArrivingListener.java` 全文 |
//! | [`ManyPullRequest`] | `broker/longpolling/ManyPullRequest.java` 全文（`addPullRequest×2/cloneListAndClear`） |
//!
//! 接线：[`NotifyMessageArrivingListener::arriving`] 直调既有
//! `processor::notify_message_arriving`（`PullRequestHoldService#notifyMessageArriving`
//! 的既有 Rust 落点）；`SendMessageProcessor` 系三处 put 成功分支（既有 B1c 注记处）
//! 直接调用同一落点，即 Java `DefaultMessageStore#putMessage` 成功后
//! `messageArrivingListener.arriving(...)` 的调用位等价实现；本 listener 为 Java
//! 形状的注册入口（`MessageStorePluginContext`/自定义 listener 接线用），委托同一路径。
//!
//! DEVIATIONS（std-only）：
//! - Java `arriving` 按 `tagsCode/filterBitMap` 预匹配再唤醒；此处全量重查
//!   （过滤在重查内生效），沿用 `notify_message_arriving` 既有偏差注记。
//! - Java `ManyPullRequest` 持有 `PullRequest`（channel 挂载 DTO）；hold 表的 Rust
//!   对等物是 `processor` 内 `HeldPullRequest`，此处泛型化 `ManyPullRequest<T: Clone>`
//!   保持 `add/add_all/clone_list_and_clear` 三方法与空返 `None` 语义一致。

use std::collections::HashMap;
use std::sync::Mutex;

use crate::remoting::command::RemotingCommand;

use super::processor::{notify_message_arriving, BrokerRequestContext};

// ---------------------------------------------------------------------------
// MessageArrivingListener —— 对齐 store/MessageArrivingListener.java 全文
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.store.MessageArrivingListener`
/// （`arriving(topic, queueId, logicOffset, tagsCode, msgStoreTime, filterBitMap, properties)`）。
pub trait MessageArrivingListener: Send + Sync {
    /// Java: `void arriving(String topic, int queueId, long logicOffset, long tagsCode,
    /// long msgStoreTime, byte[] filterBitMap, Map<String, String> properties)`。
    /// 返回唤醒重查的响应（channel-less：响应由 `notify_message_arriving` 经 outbox
    /// 暂存，真机 net 层直写 channel）。
    fn arriving(
        &self,
        ctx: &BrokerRequestContext,
        topic: &str,
        queue_id: i32,
        logic_offset: i64,
        tags_code: i64,
        msg_store_time: i64,
        filter_bit_map: Option<&[u8]>,
        properties: Option<&HashMap<String, String>>,
    ) -> Vec<RemotingCommand>;
}

// ---------------------------------------------------------------------------
// NotifyMessageArrivingListener —— 对齐 broker/longpolling/... 全文
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.broker.longpolling.NotifyMessageArrivingListener`
/// （构造器注入 `PullRequestHoldService`；`arriving` 转调
/// `pullRequestHoldService.notifyMessageArriving(...)`）。
/// 此处 hold 表为 `processor` 进程级全局表（见 `pull_hold_table`），listener 为无状态
/// 转调器（与 Java 同构：自身不存 hold 状态）。
#[derive(Debug, Default, Clone, Copy)]
pub struct NotifyMessageArrivingListener;

impl NotifyMessageArrivingListener {
    /// Java: `NotifyMessageArrivingListener(pullRequestHoldService)` 构造器。
    /// hold 服务即进程全局表，无需注入（见模块注记）。
    pub fn new() -> Self {
        Self
    }
}

impl MessageArrivingListener for NotifyMessageArrivingListener {
    fn arriving(
        &self,
        ctx: &BrokerRequestContext,
        topic: &str,
        queue_id: i32,
        logic_offset: i64,
        tags_code: i64,
        msg_store_time: i64,
        filter_bit_map: Option<&[u8]>,
        properties: Option<&HashMap<String, String>>,
    ) -> Vec<RemotingCommand> {
        // Java: 7 参全透传 `notifyMessageArriving`（PullRequestHoldService.java）。
        // Rust 落点 `notify_message_arriving(ctx, topic, queueId)` 只消费前两参；
        // 其余参（logicOffset/tagsCode/msgStoreTime/filterBitMap/properties）为
        // 位图预匹配输入，本机全量重查故未用（沿用既有偏差）。
        let _ = (logic_offset, tags_code, msg_store_time, filter_bit_map, properties);
        notify_message_arriving(ctx, topic, queue_id)
    }
}

// ---------------------------------------------------------------------------
// ManyPullRequest —— 对齐 broker/longpolling/ManyPullRequest.java 全文
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.broker.longpolling.ManyPullRequest`
/// （`pullRequestList` + `synchronized addPullRequest`×2 +
/// `cloneListAndClear` 空返 null）。
#[derive(Debug, Default)]
pub struct ManyPullRequest<T> {
    pull_request_list: Mutex<Vec<T>>,
}

impl<T: Clone> ManyPullRequest<T> {
    /// 空表构造（Java: 字段初始化器 `new ArrayList<>()`）。
    pub fn new() -> Self {
        Self {
            pull_request_list: Mutex::new(Vec::new()),
        }
    }

    /// Java: `synchronized addPullRequest(PullRequest)`（ManyPullRequest.java:22-24）。
    pub fn add_pull_request(&self, pull_request: T) {
        self.pull_request_list.lock().unwrap().push(pull_request);
    }

    /// Java: `synchronized addPullRequest(List<PullRequest>)`（:26-28）。
    pub fn add_pull_requests(&self, many: Vec<T>) {
        self.pull_request_list.lock().unwrap().extend(many);
    }

    /// Java: `synchronized cloneListAndClear()`（:30-36）——非空克隆+清空返回；
    /// 空返 `None`（Java 返 null）。
    pub fn clone_list_and_clear(&self) -> Option<Vec<T>> {
        let mut list = self.pull_request_list.lock().unwrap();
        if list.is_empty() {
            return None;
        }
        let result = list.clone();
        list.clear();
        Some(result)
    }

    /// 当前堆积数（测试/诊断用；Java 无此方法）。
    pub fn len(&self) -> usize {
        self.pull_request_list.lock().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::commit_log::MessageStoreConfig;
    use std::sync::Arc;

    // Java ManyPullRequest.java:30-36：空表 cloneListAndClear 返 null（此处 None）。
    #[test]
    fn many_pull_request_empty_returns_none() {
        let many: ManyPullRequest<String> = ManyPullRequest::new();
        assert!(many.clone_list_and_clear().is_none());
        assert_eq!(many.len(), 0);
    }

    // Java :22-28：单条/批量追加后克隆清空，表归零。
    #[test]
    fn many_pull_request_add_and_drain() {
        let many = ManyPullRequest::new();
        many.add_pull_request("a".to_string());
        many.add_pull_requests(vec!["b".to_string(), "c".to_string()]);
        assert_eq!(many.len(), 3);
        let drained = many.clone_list_and_clear().unwrap();
        assert_eq!(drained, vec!["a".to_string(), "b".to_string(), "c".to_string()]);
        assert_eq!(many.len(), 0);
        assert!(many.clone_list_and_clear().is_none());
    }

    // 接线：listener.arriving 空 hold 表 → 空唤醒（委托同一落点，不 panic）。
    #[test]
    fn notify_listener_arriving_delegates_to_hold_path() {
        let dir = std::env::temp_dir().join("arookieofc_mq_longpoll_delegate");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        let ctx = BrokerRequestContext {
            message_store: Arc::new(store),
            reject_transaction_message: false,
        };
        let listener = NotifyMessageArrivingListener::new();
        let woken = listener.arriving(&ctx, "NoSuchTopic", 0, 0, 0, 0, None, None);
        assert!(woken.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }
}
