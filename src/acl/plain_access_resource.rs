//! Java: `acl/plain/PlainAccessResource.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-201 行）。

use std::collections::BTreeMap;

use super::access_resource::AccessResource;
use crate::common::mix_all::{self, RETRY_GROUP_TOPIC_PREFIX};

/// Java: `PlainAccessResource implements AccessResource`
///（`PlainAccessResource.java:25-201`）。
#[derive(Debug, Clone, Default)]
pub struct PlainAccessResource {
    /// Java: `accessKey`（28 行）。
    pub access_key: Option<String>,
    /// Java: `secretKey`（30 行）。
    pub secret_key: Option<String>,
    /// Java: `whiteRemoteAddress`（32 行）。
    pub white_remote_address: Option<String>,
    /// Java: `admin`（34 行）。
    pub admin: bool,
    /// Java: `defaultTopicPerm = 1`（36 行；即 `Permission.DENY` 初值）。
    pub default_topic_perm: u8,
    /// Java: `defaultGroupPerm = 1`（38 行）。
    pub default_group_perm: u8,
    /// Java: `resourcePermMap`（40 行）。
    pub resource_perm_map: Option<BTreeMap<String, u8>>,
    /// Java: `requestCode`（44 行）。
    pub request_code: i32,
    /// Java: `content`（47 行）。
    pub content: Option<Vec<u8>>,
    /// Java: `signature`（49 行）。
    pub signature: Option<String>,
    /// Java: `secretToken`（51 行）。
    pub secret_token: Option<String>,
    /// Java: `recognition`（53 行）。
    pub recognition: Option<String>,
    /// Java: `remoteAddressStrategy`（42 行；Rust 侧存策略名，行为见
    /// `remote_address_strategy_factory`——Java 存策略对象引用）。
    pub remote_address_strategy_name: Option<String>,
}

impl AccessResource for PlainAccessResource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl PlainAccessResource {
    /// Java: 默认构造器（55-56 行）+ 字段初值（`defaultTopicPerm/defaultGroupPerm = 1`）。
    pub fn new() -> Self {
        Self { default_topic_perm: 1, default_group_perm: 1, ..Self::default() }
    }

    /// Java: `isRetryTopic(String topic)`（58-60 行）。
    pub fn is_retry_topic(topic: Option<&str>) -> bool {
        match topic {
            None => false,
            Some(t) => t.starts_with(RETRY_GROUP_TOPIC_PREFIX),
        }
    }

    /// Java: `printStr(String resource, boolean isGroup)`（62-71 行）。
    pub fn print_str(resource: Option<&str>, is_group: bool) -> Option<String> {
        match resource {
            None => None,
            Some(r) => {
                if is_group {
                    Some(format!("group:{}", Self::get_group_from_retry_topic(Some(r)).unwrap_or_default()))
                } else {
                    Some(format!("topic:{}", r))
                }
            }
        }
    }

    /// Java: `getGroupFromRetryTopic(String retryTopic)`（74-78 行）。
    pub fn get_group_from_retry_topic(retry_topic: Option<&str>) -> Option<String> {
        retry_topic.map(|r| {
            if r.len() >= RETRY_GROUP_TOPIC_PREFIX.len() {
                r[RETRY_GROUP_TOPIC_PREFIX.len()..].to_string()
            } else {
                String::new()
            }
        })
    }

    /// Java: `getRetryTopic(String group)`（80-85 行；null → null）。
    pub fn get_retry_topic(group: Option<&str>) -> Option<String> {
        group.map(mix_all::get_retry_topic)
    }

    /// Java: `addResourceAndPerm(String resource, byte perm)`（87-95 行；
    /// resource null → no-op，映射可保持 null）。
    pub fn add_resource_and_perm(&mut self, resource: Option<&str>, perm: u8) {
        let Some(resource) = resource else {
            return;
        };
        if self.resource_perm_map.is_none() {
            self.resource_perm_map = Some(BTreeMap::new());
        }
        if let Some(m) = self.resource_perm_map.as_mut() {
            m.insert(resource.to_string(), perm);
        }
    }

    /// Java: `getResourcePermMap`（145-147 行）。
    pub fn resource_perm_map(&self) -> Option<&BTreeMap<String, u8>> {
        self.resource_perm_map.as_ref()
    }
}

impl std::fmt::Display for PlainAccessResource {
    /// Java: `toString`（189-192 行，`ToStringBuilder.reflectionToString`）。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PlainAccessResource[accessKey={},admin={},requestCode={}]",
            self.access_key.as_deref().unwrap_or("null"),
            self.admin,
            self.request_code
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_plain_access_resource_helpers() {
        // Java: `PlainAccessResource.java:58-85` 静态 helpers。
        assert!(PlainAccessResource::is_retry_topic(Some("%RETRY%groupA")));
        assert!(!PlainAccessResource::is_retry_topic(Some("topicA")));
        assert!(!PlainAccessResource::is_retry_topic(None));
        assert_eq!(
            PlainAccessResource::print_str(Some("topicA"), false).as_deref(),
            Some("topic:topicA")
        );
        assert_eq!(
            PlainAccessResource::print_str(Some("%RETRY%groupA"), true).as_deref(),
            Some("group:groupA")
        );
        assert_eq!(PlainAccessResource::print_str(None, false), None);
        assert_eq!(PlainAccessResource::get_retry_topic(Some("groupA")).as_deref(), Some("%RETRY%groupA"));
        assert_eq!(PlainAccessResource::get_retry_topic(None), None);
        let r = PlainAccessResource::new();
        assert_eq!((r.default_topic_perm, r.default_group_perm), (1, 1));
    }
}
