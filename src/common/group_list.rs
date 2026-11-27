//! 消费组列表体 —— 1:1 对齐
//! `org.apache.rocketmq.common.protocol.body.GroupList`
//!（`common/src/main/java/org/apache/rocketmq/common/protocol/body/GroupList.java`
//! 全文，tag 42df791：`HashSet<String> groupList` + getter/setter；`extends RemotingSerializable`）。

use std::collections::HashSet;

/// Java: `GroupList extends RemotingSerializable`（`getGroupList/setGroupList`）。
/// 序列化见 `remoting::protocol` 的 JSON 体编解码（`Vec<String>` 排序写出保证确定性）。
#[derive(Debug, Clone, Default)]
pub struct GroupList {
    /// Java: `groupList`（`GroupList.java:29`）。
    pub group_list: HashSet<String>,
}

impl GroupList {
    /// 空表构造（Java: 字段初始化器 `new HashSet<>()`）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `getGroupList()`。
    pub fn group_list(&self) -> &HashSet<String> {
        &self.group_list
    }

    /// Java: `setGroupList(HashSet<String>)`。
    pub fn set_group_list(&mut self, group_list: HashSet<String>) {
        self.group_list = group_list;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Java GroupList：set/get 往返。
    #[test]
    fn group_list_round_trip() {
        let mut g = GroupList::new();
        assert!(g.group_list().is_empty());
        g.set_group_list(["g1".to_string(), "g2".to_string()].into_iter().collect());
        assert_eq!(g.group_list().len(), 2);
        assert!(g.group_list().contains("g1"));
    }
}
