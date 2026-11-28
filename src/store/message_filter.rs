//! store 默认消息过滤器 —— 1:1 对齐 `org.apache.rocketmq.store.DefaultMessageFilter`
//!（`store/src/main/java/org/apache/rocketmq/store/DefaultMessageFilter.java` 全文，
//! tag 42df791）。
//!
//! | Rust 项 | Java 源（行号为 tag 内文件行） |
//! |---------|-------------------------------|
//! | [`DefaultMessageFilter`] | `DefaultMessageFilter.java:24-50` |
//! | `is_matched_by_consume_queue` | 同上 `:30-40` |
//! | `is_matched_by_commit_log` | 同上 `:43-46`（恒 true） |
//!
//! DEVIATIONS:
//! - Java `isMatchedByConsumeQueue(Long tagsCode, ConsumeQueueExt.CqExtUnit cqExtUnit)`
//!   的 `cqExtUnit` 在本移植无对等物（`ConsumeQueueExt` 未移植，见
//!   `default_message_store` 注记）：TAG 分支不消费扩展单元（Java TAG 分支同样只看
//!   `tagsCode`/`subscriptionData`），签名仅保留 `tags_code`。

use crate::common::heartbeat_data::SubscriptionData;

/// Java: `org.apache.rocketmq.store.DefaultMessageFilter`
/// （构造器注入 `SubscriptionData`；TAG 订阅的 consumequeue 初筛）。
#[derive(Debug, Clone)]
pub struct DefaultMessageFilter {
    /// Java: `subscriptionData`（可空分支保留：`None` 即 Java null → 全过）。
    pub subscription_data: Option<SubscriptionData>,
}

impl DefaultMessageFilter {
    /// Java: `DefaultMessageFilter(subscriptionData)` 构造器。
    pub fn new(subscription_data: Option<SubscriptionData>) -> Self {
        Self { subscription_data }
    }

    /// Java: `isMatchedByConsumeQueue(tagsCode, cqExtUnit)`（:30-40）——
    /// `tagsCode == null || subscriptionData == null` → true；
    /// `isClassFilterMode()` → true；
    /// `subString == SUB_ALL` → true；
    /// 否则 `codeSet.contains(tagsCode.intValue())`。
    pub fn is_matched_by_consume_queue(&self, tags_code: Option<i64>) -> bool {
        if tags_code.is_none() || self.subscription_data.is_none() {
            return true;
        }
        let sub = self.subscription_data.as_ref().unwrap();
        if sub.class_filter_mode {
            return true;
        }
        if sub.sub_string.as_deref() == Some(SubscriptionData::SUB_ALL) {
            return true;
        }
        match tags_code {
            Some(code) => sub.code_set.contains(&(code as i32)),
            None => true,
        }
    }

    /// Java: `isMatchedByCommitLog(msgBuffer, properties)`（:43-46）恒 true。
    pub fn is_matched_by_commit_log(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag_sub(sub: &str, codes: &[i32]) -> SubscriptionData {
        let mut s = SubscriptionData::new();
        s.sub_string = Some(sub.to_string());
        s.code_set = codes.to_vec();
        s
    }

    // Java :30-40：null tagsCode / null subscriptionData → true。
    #[test]
    fn null_inputs_match_all() {
        let f = DefaultMessageFilter::new(Some(tag_sub("*", &[])));
        assert!(f.is_matched_by_consume_queue(None));
        let f = DefaultMessageFilter::new(None);
        assert!(f.is_matched_by_consume_queue(Some(1)));
    }

    // Java :37-42：classFilterMode 与 SUB_ALL 全过；否则按 codeSet 命中。
    #[test]
    fn tag_match_branches() {
        let all = DefaultMessageFilter::new(Some(tag_sub("*", &[])));
        assert!(all.is_matched_by_consume_queue(Some(999)));

        let mut class_mode = tag_sub("Nope", &[1]);
        class_mode.class_filter_mode = true;
        let f = DefaultMessageFilter::new(Some(class_mode));
        assert!(f.is_matched_by_consume_queue(Some(999)));

        let f = DefaultMessageFilter::new(Some(tag_sub("TagA", &[10, 20])));
        assert!(f.is_matched_by_consume_queue(Some(10)));
        assert!(!f.is_matched_by_consume_queue(Some(30)));
        assert!(f.is_matched_by_commit_log());
    }
}
