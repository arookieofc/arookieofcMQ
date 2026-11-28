#![forbid(unsafe_code)]

//! 事务监听器 —— 对齐 `org.apache.rocketmq.example.transaction.TransactionListenerImpl`
//! （`rocketmq-all-4.9.2`，`TransactionListenerImpl.java:27-58`）。
//!
//! Java 要点：`transactionIndex` 自增（:28）→ `executeLocalTransaction`
//! （:33-39：`value = index % 3` 存表、一律返回 `UNKNOW`）→
//! `checkLocalTransaction`（:41-55：按存表 `0→UNKNOW / 1→COMMIT / 2→ROLLBACK /
//! default→COMMIT`，查无记录→`COMMIT`）。

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use crate::client::transaction::{LocalTransactionState, TransactionListener};
use crate::common::message::{Message, MessageExt};

/// 示例事务监听器（Java `:27-28` 双字段同形）。
pub struct TransactionListenerImpl {
    transaction_index: AtomicUsize,
    local_trans: Mutex<HashMap<String, i32>>,
}

impl TransactionListenerImpl {
    pub fn new() -> Self {
        Self {
            transaction_index: AtomicUsize::new(0),
            local_trans: Mutex::new(HashMap::new()),
        }
    }
}

impl Default for TransactionListenerImpl {
    fn default() -> Self {
        Self::new()
    }
}

impl TransactionListener for TransactionListenerImpl {
    /// Java `:33-39`（`% 3` 存表、一律 `UNKNOW`）。
    fn execute_local_transaction(
        &self,
        msg: &Message,
        _arg: Option<&str>,
    ) -> LocalTransactionState {
        let value = self.transaction_index.fetch_add(1, Ordering::SeqCst) as i32;
        let status = value % 3;
        // Java `:38` 以 transactionId 为键（本树 `Message` 同名字段，无 null 键问题）。
        self.local_trans.lock().unwrap().insert(
            msg.get_transaction_id().cloned().unwrap_or_default(),
            status,
        );
        LocalTransactionState::Unknow
    }

    /// Java `:41-55`（`0→UNKNOW / 1→COMMIT / 2→ROLLBACK / default→COMMIT`；
    /// 查无记录→`COMMIT`，`:54`）。
    fn check_local_transaction(&self, msg: &MessageExt) -> LocalTransactionState {
        let key = msg.transaction_id.clone().unwrap_or_default();
        match self.local_trans.lock().unwrap().get(&key).copied() {
            Some(0) => LocalTransactionState::Unknow,
            Some(1) => LocalTransactionState::CommitMessage,
            Some(2) => LocalTransactionState::RollbackMessage,
            // Java `:51-52` default 分支 + `:54` 查无记录均落 COMMIT。
            _ => LocalTransactionState::CommitMessage,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 状态机与 Java `:33-55` 逐项一致：三次执行存 `0/1/2`，
    /// 回查依次为 UNKNOW/COMMIT/ROLLBACK，未知 id 回 COMMIT。
    #[test]
    fn listener_status_cycle_matches_java() {
        let listener = TransactionListenerImpl::new();
        for (i, tid) in ["tx-0", "tx-1", "tx-2"].iter().enumerate() {
            let mut msg = Message::new("TopicTest1234", None, None, b"x".to_vec());
            msg.set_transaction_id(tid.to_string());
            assert_eq!(
                listener.execute_local_transaction(&msg, None),
                LocalTransactionState::Unknow,
                "第 {} 次执行应返回 UNKNOW",
                i
            );
        }
        let host =
            std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let check = |tid: Option<&str>| {
            let mut ext = MessageExt::new("TopicTest1234", b"x".to_vec(), host);
            ext.transaction_id = tid.map(|s| s.to_string());
            listener.check_local_transaction(&ext)
        };
        assert_eq!(check(Some("tx-0")), LocalTransactionState::Unknow);
        assert_eq!(check(Some("tx-1")), LocalTransactionState::CommitMessage);
        assert_eq!(check(Some("tx-2")), LocalTransactionState::RollbackMessage);
        assert_eq!(check(Some("no-such-tx")), LocalTransactionState::CommitMessage);
        assert_eq!(check(None), LocalTransactionState::CommitMessage);
    }
}
