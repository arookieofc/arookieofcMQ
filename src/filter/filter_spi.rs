//! Java: `filter/FilterSpi.java` 全文（tag `rocketmq-all-4.9.2`，17-37 行）。
//!
//! OUR DEVIATIONS：Java `compile` 返回 `Expression`；此处返回
//! `Box<dyn BooleanExpression>`（selector 恒为布尔；解析入口恒产布尔表达式，
//! 见 `parser::SelectorParser::parse` 的 `asBooleanExpression` 守卫——已注）。

use super::expression::BooleanExpression;
use super::mq_filter_exception::MQFilterException;

/// Java: `FilterSpi`（`FilterSpi.java:26-37`）。
pub trait FilterSpi: Send + Sync {
    /// Java: `compile(String expr)`（31 行）。
    fn compile(&self, expr: &str) -> Result<Box<dyn BooleanExpression>, MQFilterException>;

    /// Java: `ofType()`（36 行）。
    fn of_type(&self) -> &'static str;
}
