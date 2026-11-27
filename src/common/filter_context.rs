//! 过滤上下文与过滤检查钩子 —— 1:1 对齐（tag 42df791）：
//! - [`FilterContext`] ↔ `org.apache.rocketmq.common.filter.FilterContext`
//!   （`common/.../common/filter/FilterContext.java` 全文：`consumerGroup` + getter/setter）。
//! - [`FilterCheckHook`] ↔ `org.apache.rocketmq.common.hook.FilterCheckHook`
//!   （`common/.../common/hook/FilterCheckHook.java` 全文：`hookName()` + `isFilterMatched(unitMode, byteBuffer)`）。
//!
//! DEVIATIONS: `isFilterMatched` 的 `ByteBuffer` 以字节切片 `&[u8]` 建模（std-only 无 NIO）。

/// Java: `org.apache.rocketmq.common.filter.FilterContext`（`consumerGroup` 携带）。
#[derive(Debug, Clone, Default)]
pub struct FilterContext {
    /// Java: `consumerGroup`（`FilterContext.java:23`）。
    pub consumer_group: String,
}

impl FilterContext {
    /// 空上下文构造（Java: 隐式默认构造器）。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `getConsumerGroup()`。
    pub fn consumer_group(&self) -> &str {
        &self.consumer_group
    }

    /// Java: `setConsumerGroup(String)`。
    pub fn set_consumer_group(&mut self, consumer_group: &str) {
        self.consumer_group = consumer_group.to_string();
    }
}

/// Java: `org.apache.rocketmq.common.hook.FilterCheckHook`
/// （broker 侧 `MessageStore#getMessage` 的类过滤检查扩展点）。
pub trait FilterCheckHook: Send + Sync {
    /// Java: `String hookName()`.
    fn hook_name(&self) -> &str;
    /// Java: `boolean isFilterMatched(boolean isUnitMode, ByteBuffer byteBuffer)`.
    fn is_filter_matched(&self, is_unit_mode: bool, buffer: &[u8]) -> bool;
}

#[cfg(test)]
mod tests {
    use super::*;

    // Java FilterContext：consumerGroup 读写。
    #[test]
    fn filter_context_round_trip() {
        let mut c = FilterContext::new();
        assert_eq!(c.consumer_group(), "");
        c.set_consumer_group("G1");
        assert_eq!(c.consumer_group(), "G1");
    }

    // Java FilterCheckHook：trait 形状（hookName + 字节切片匹配）。
    #[test]
    fn filter_check_hook_shape() {
        struct AllowAll;
        impl FilterCheckHook for AllowAll {
            fn hook_name(&self) -> &str {
                "allow-all"
            }
            fn is_filter_matched(&self, _unit: bool, _buf: &[u8]) -> bool {
                true
            }
        }
        let h = AllowAll;
        assert_eq!(h.hook_name(), "allow-all");
        assert!(h.is_filter_matched(false, &[0x01]));
    }
}
