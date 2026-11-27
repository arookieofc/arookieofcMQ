//! 回滚统计 —— 1:1 对齐 `org.apache.rocketmq.common.admin.RollbackStats`
//!（`common/src/main/java/org/apache/rocketmq/common/admin/RollbackStats.java`
//! 全文，tag 42df791：`brokerName/queueId/brokerOffset/consumerOffset/timestampOffset/rollbackOffset`
//! 六字段 + getter/setter）。

/// Java: `org.apache.rocketmq.common.admin.RollbackStats`（重置位点查询结果行）。
#[derive(Debug, Clone, Default)]
pub struct RollbackStats {
    /// Java: `brokerName`.
    pub broker_name: String,
    /// Java: `queueId`（Java long；Rust i64）。
    pub queue_id: i64,
    /// Java: `brokerOffset`.
    pub broker_offset: i64,
    /// Java: `consumerOffset`.
    pub consumer_offset: i64,
    /// Java: `timestampOffset`.
    pub timestamp_offset: i64,
    /// Java: `rollbackOffset`.
    pub rollback_offset: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    // Java RollbackStats：六字段读写。
    #[test]
    fn rollback_stats_fields() {
        let mut s = RollbackStats::default();
        s.broker_name = "broker-a".to_string();
        s.queue_id = 3;
        s.broker_offset = 100;
        s.consumer_offset = 80;
        s.timestamp_offset = 90;
        s.rollback_offset = 90;
        assert_eq!(s.broker_name, "broker-a");
        assert_eq!(s.queue_id, 3);
        assert_eq!(s.timestamp_offset, s.rollback_offset);
    }
}
