//! Java: `filter/SqlFilter.java` 全文（tag `rocketmq-all-4.9.2`，17-43 行）。

use super::expression::BooleanExpression;
use super::filter_spi::FilterSpi;
use super::mq_filter_exception::MQFilterException;
use super::parser::SelectorParser;

/// Java: `SqlFilter`（`SqlFilter.java:32-43`；SQL92 的 `SelectorParser` 包装）。
#[derive(Debug, Clone, Copy, Default)]
pub struct SqlFilter;

impl FilterSpi for SqlFilter {
    /// Java: `compile(String)`（35-37 行）→ `SelectorParser.parse(expr)`。
    fn compile(&self, expr: &str) -> Result<Box<dyn BooleanExpression>, MQFilterException> {
        SelectorParser::parse(expr)
    }

    /// Java: `ofType()`（40-42 行）→ `ExpressionType.SQL92`
    ///（`"SQL92"`，Rust 见 `crate::common::filter::EXPRESSION_TYPE_SQL92`，
    /// 其值与 Java `common/ExpressionType.java` 一致——已注）。
    fn of_type(&self) -> &'static str {
        crate::common::filter::EXPRESSION_TYPE_SQL92
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_sql_filter_type_and_compile() {
        // Java: `SqlFilter.java:40-42` 类型 + 35-37 编译。
        let f = SqlFilter;
        assert_eq!(f.of_type(), "SQL92");
        assert_eq!(f.of_type(), crate::common::filter::EXPRESSION_TYPE_SQL92);
        assert!(f.compile("a=3 and b<>4").is_ok());
        assert!(f.compile("a and between 2 and 10").is_err());
    }
}
