//! Java: `filter/constant/UnaryType.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-26 行）。
//!
//! OUR DEVIATIONS：`LIKE` 无对应工厂（`ComparisonExpression` 已移除 LIKE，
//! 引擎拒绝 `LIKE`——见 `src/common/filter.rs`）；枚举变体保留以保形状——已注。

/// Java: `UnaryType`（`UnaryType.java:20-26`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnaryType {
    /// Java: `NEGATE`（21 行）。
    Negate,
    /// Java: `IN`（22 行）。
    In,
    /// Java: `NOT`（23 行）。
    Not,
    /// Java: `BOOLEANCAST`（24 行）。
    BooleanCast,
    /// Java: `LIKE`（25 行；引擎不支持，仅占位——见包注记）。
    Like,
}

impl UnaryType {
    /// Java `Enum.name()`。
    pub fn as_str(self) -> &'static str {
        match self {
            UnaryType::Negate => "NEGATE",
            UnaryType::In => "IN",
            UnaryType::Not => "NOT",
            UnaryType::BooleanCast => "BOOLEANCAST",
            UnaryType::Like => "LIKE",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_unary_type_names() {
        // Java: `UnaryType.java:20-26` 变体表。
        assert_eq!(UnaryType::Negate.as_str(), "NEGATE");
        assert_eq!(UnaryType::In.as_str(), "IN");
        assert_eq!(UnaryType::Not.as_str(), "NOT");
        assert_eq!(UnaryType::BooleanCast.as_str(), "BOOLEANCAST");
        assert_eq!(UnaryType::Like.as_str(), "LIKE");
    }
}
