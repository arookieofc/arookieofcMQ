//! broker 存储插件链 —— 1:1 对齐 `org.apache.rocketmq.broker.plugin`（tag 42df791）。
//!
//! | Rust 项 | Java 源 |
//! |---------|---------|
//! | [`MessageStorePluginContext`] | `broker/plugin/MessageStorePluginContext.java` 全文（4 字段 + getter） |
//! | [`parse_plugin_list`] / [`wrapping_order`] / [`build_plugin_chain`] | `broker/plugin/MessageStoreFactory.java` 全文（`build` 注册顺序语义） |
//!
//! 注册顺序语义（`MessageStoreFactory#build`）：`plugin` 按 `,` 切分后**从尾到头**
//! 逐个包装（`for (i = len-1; i >= 0; --i)`），即**首个类名最终在最外层**，
//! 后续 `MessageStore` 调用先经首插件再逐层 `next` 递进。
//! 类名拼写错误时 Java 抛 `RuntimeException("Initialize plugin's class %s not found!")`；
//! 此处 `build_plugin_chain` 对未知类名返 `Err` 同文。
//!
//! DEVIATIONS（std-only，无反射）：
//! - Java `Class.forName(pluginClass).getConstructor(...).newInstance(context, store)`
//!   由调用方提供的构造注册表（`name → ctor(context, next)`）替代；顺序语义不变。
//! - `MessageStorePluginContext` 的 `BrokerStatsManager` / `BrokerConfig` 在本移植
//!   尚无 1:1 结构体（stats 见 `store::stats::StoreStatsService`；broker 配置项散见各模块），
//!   上下文仅持 `MessageStoreConfig` + `MessageArrivingListener` + 插件 CSV 原文；
//!   余二项 deferred（需要时扩展字段，不影响链语义）。
//! - `AbstractPluginMessageStore`（全委托抽象类）：Rust 无 `MessageStore` trait
//!   （`DefaultMessageStore` 为具体类型），插件以泛型 `N` 包装（`ctor(ctx, next: N) -> N`），
//!   委托由各插件实现（测试内 `PrefixPlugin` 示范）。

use std::collections::HashMap;
use std::sync::Arc;

use crate::store::commit_log::MessageStoreConfig;

use super::longpolling::MessageArrivingListener;

/// Java: `org.apache.rocketmq.broker.plugin.MessageStorePluginContext`
/// （`messageStoreConfig / brokerStatsManager / messageArrivingListener / brokerConfig`）。
#[derive(Clone)]
pub struct MessageStorePluginContext {
    /// Java: `getMessageStoreConfig()`.
    pub message_store_config: MessageStoreConfig,
    /// Java: `getMessageArrivingListener()`（`NotifyMessageArrivingListener`
    /// 注册入口，见 `broker::longpolling`）。
    pub message_arriving_listener: Option<Arc<dyn MessageArrivingListener>>,
    /// `BrokerConfig#getMessageStorePlugIn()` 原文（逗号分隔类名表；`BrokerConfig`
    /// 本体 deferred，见模块注记）。
    pub plugin_csv: String,
}

impl MessageStorePluginContext {
    /// 上下文构造（Java: 4 参构造器；stats/config 两项 deferred，见模块注记）。
    pub fn new(
        message_store_config: MessageStoreConfig,
        message_arriving_listener: Option<Arc<dyn MessageArrivingListener>>,
        plugin_csv: &str,
    ) -> Self {
        Self {
            message_store_config,
            message_arriving_listener,
            plugin_csv: plugin_csv.to_string(),
        }
    }
}

/// Java: `MessageStoreFactory#build` 首行 —— `plugin.split(",")`
///（空/`null` 即无插件；此处空串返空表）。
pub fn parse_plugin_list(plugin_csv: &str) -> Vec<String> {
    plugin_csv
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Java: `for (i = pluginClasses.length - 1; i >= 0; --i)` 包装顺序 ——
/// 返回实际构造顺序（尾类先包，首类最后包 → 首类最外层）。
pub fn wrapping_order(plugin_names: &[String]) -> Vec<String> {
    plugin_names.iter().rev().cloned().collect()
}

/// Java: `MessageStoreFactory#build(context, messageStore)` —— 按 [`wrapping_order`]
/// 逐个 `construct.newInstance(context, messageStore)` 包装。
/// `registry` 为类名 → 构造函数的调用方注册表（反射替代）；
/// 未知类名返 `Err("Initialize plugin's class {name} not found!")`（Java 原文）。
pub fn build_plugin_chain<N>(
    context: &MessageStorePluginContext,
    next: N,
    registry: &HashMap<String, Box<dyn Fn(MessageStorePluginContext, N) -> N>>,
) -> Result<N, String> {
    let mut store = next;
    for name in wrapping_order(&parse_plugin_list(&context.plugin_csv)) {
        match registry.get(&name) {
            Some(ctor) => {
                store = ctor(context.clone(), store);
            }
            None => {
                return Err(format!("Initialize plugin's class {} not found!", name));
            }
        }
    }
    Ok(store)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    struct NamedStore(Vec<String>);

    fn registry() -> HashMap<String, Box<dyn Fn(MessageStorePluginContext, NamedStore) -> NamedStore>>
    {
        let mut m: HashMap<String, Box<dyn Fn(MessageStorePluginContext, NamedStore) -> NamedStore>> =
            HashMap::new();
        m.insert(
            "A".to_string(),
            Box::new(|_, mut n: NamedStore| {
                n.0.push("A".to_string());
                n
            }),
        );
        m.insert(
            "B".to_string(),
            Box::new(|_, mut n: NamedStore| {
                n.0.push("B".to_string());
                n
            }),
        );
        m
    }

    fn context(csv: &str) -> MessageStorePluginContext {
        MessageStorePluginContext::new(MessageStoreConfig::default(), None, csv)
    }

    // Java MessageStoreFactory#build：空插件串 → 原 store 不变。
    #[test]
    fn empty_plugin_csv_leaves_store_untouched() {
        let reg = registry();
        let out = build_plugin_chain(&context("  "), NamedStore(vec![]), &reg).unwrap();
        assert_eq!(out, NamedStore(vec![]));
    }

    // Java 逆序包装：首类名最外层 → 构造执行序为尾→首（B 先包，A 后包）。
    #[test]
    fn first_listed_plugin_wraps_outermost() {
        let reg = registry();
        let out = build_plugin_chain(&context("A,B"), NamedStore(vec![]), &reg).unwrap();
        assert_eq!(out, NamedStore(vec!["B".to_string(), "A".to_string()]));
    }

    // Java 原文错误：未知类名 RuntimeException("Initialize plugin's class %s not found!")。
    #[test]
    fn unknown_plugin_class_errors_with_java_text() {
        let reg = registry();
        let err = build_plugin_chain(&context("A,Nope"), NamedStore(vec![]), &reg).unwrap_err();
        assert_eq!(err, "Initialize plugin's class Nope not found!");
    }
}
