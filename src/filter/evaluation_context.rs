//! Java: `filter/expression/EvaluationContext.java`（tag `rocketmq-all-4.9.2`，
//! 17-38 行）与 `filter/expression/EmptyEvaluationContext.java`（17-35 行）。
//!
//! OUR DEVIATIONS：Java `get` 返回 `Object`（缺失 → `null`）、`keyValues`
//! 返回 `Map<String, Object>`；引擎消费 `HashMap<String, String>`
//!（`src/common/filter.rs`），故此处收敛为 `Option<String>` /
//! `HashMap<String, String>`——已注。

use std::collections::HashMap;

/// Java: `EvaluationContext`（`EvaluationContext.java:27-38`）。
pub trait EvaluationContext: Send + Sync {
    /// Java: `get(String name)`（32 行）：按名取值，缺失 → `None`（Java `null`）。
    fn get(&self, name: &str) -> Option<String>;

    /// Java: `keyValues()`（37 行）：上下文变量表。
    fn key_values(&self) -> HashMap<String, String>;
}

/// Java: `EmptyEvaluationContext`（`EmptyEvaluationContext.java:25-35`）：
/// `get` 恒 `null`，`keyValues` 恒 `null`（Rust 侧以空表等价，
/// 引擎缺 key 即按缺失处理——已注）。
#[derive(Debug, Clone, Copy, Default)]
pub struct EmptyEvaluationContext;

impl EvaluationContext for EmptyEvaluationContext {
    fn get(&self, _name: &str) -> Option<String> {
        // Java: `EmptyEvaluationContext.java:27-29` return null。
        None
    }

    fn key_values(&self) -> HashMap<String, String> {
        // Java 侧 `keyValues()` 返回 null；此处返回空表，
        // 语义等价（Java 求值侧 `get` 恒 null）。
        HashMap::new()
    }
}

/// 具名属性表上下文（Java `ExpressionTest.PropertyContext`，测试侧；
/// canonical 侧对应 `MessageEvaluationContext` 的 plain map 查询，
/// 见 `src/common/filter.rs` `eval_value` 注记）。
#[derive(Debug, Clone, Default)]
pub struct MapEvaluationContext {
    props: HashMap<String, String>,
}

impl MapEvaluationContext {
    /// 空上下文。
    pub fn new() -> Self {
        Self::default()
    }

    /// 由属性表构造。
    pub fn with(props: HashMap<String, String>) -> Self {
        Self { props }
    }

    /// 置入一对属性（值经 `ToString` 字符串化；Java `Object` 值同理）。
    pub fn put(&mut self, key: impl Into<String>, value: impl ToString) {
        self.props.insert(key.into(), value.to_string());
    }
}

impl From<HashMap<String, String>> for MapEvaluationContext {
    fn from(props: HashMap<String, String>) -> Self {
        Self::with(props)
    }
}

impl EvaluationContext for MapEvaluationContext {
    fn get(&self, name: &str) -> Option<String> {
        self.props.get(name).cloned()
    }

    fn key_values(&self) -> HashMap<String, String> {
        self.props.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_empty_context_is_null_like() {
        // Java: `EmptyEvaluationContext.java:27-34`。
        let ctx = EmptyEvaluationContext;
        assert_eq!(ctx.get("a"), None);
        assert!(ctx.key_values().is_empty());
    }

    #[test]
    fn d6_map_context_round_trip() {
        let mut ctx = MapEvaluationContext::new();
        ctx.put("a", 3);
        ctx.put("b", "hello");
        assert_eq!(ctx.get("a"), Some("3".to_string()));
        assert_eq!(ctx.get("missing"), None);
        assert_eq!(ctx.key_values().len(), 2);
    }
}
