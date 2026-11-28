//! Java: `filter/expression/MQFilterException.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-46 行）。
//!
//! OUR DEVIATIONS：Java 为受检异常（`extends Exception`）；Rust 侧为普通错误值，
//! 实现 [`std::error::Error`] 以便调用方 `?` 传播——已注。

use std::fmt;

/// Java: `MQFilterException`（`MQFilterException.java:23-46`）：
/// 携带响应码与错误消息的过滤器错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MQFilterException {
    /// Java: `responseCode`（25 行）。
    response_code: i32,
    /// Java: `errorMessage`（26 行）。
    error_message: String,
    /// 引擎/底层错误的原文（Java 侧为 `cause` 链；Rust 侧无异常链，
    /// 以明文字段保留诊断信息——见包注记）。
    detail: Option<String>,
}

impl MQFilterException {
    /// Java: `MQFilterException(String errorMessage, Throwable cause)`
    ///（29-33 行；`responseCode = -1`）。
    pub fn with_cause(error_message: impl Into<String>, cause: impl fmt::Display) -> Self {
        Self {
            response_code: -1,
            error_message: error_message.into(),
            detail: Some(cause.to_string()),
        }
    }

    /// Java: `MQFilterException(int responseCode, String errorMessage)`（34-37 行）。
    pub fn with_code(response_code: i32, error_message: impl Into<String>) -> Self {
        Self {
            response_code,
            error_message: error_message.into(),
            detail: None,
        }
    }

    /// 求值期错误（Java 求值期抛裸 `RuntimeException`/`Exception`，非
    /// `MQFilterException`；Rust 侧统一为本类型，`error_message` 取引擎原文）。
    pub fn evaluation_error(message: impl Into<String>) -> Self {
        Self::with_code(-1, message)
    }

    /// Java: `getResponseCode()`（39-41 行）。
    pub fn response_code(&self) -> i32 {
        self.response_code
    }

    /// Java: `getErrorMessage()`（43-45 行）。
    pub fn error_message(&self) -> &str {
        &self.error_message
    }

    /// 底层错误原文（无则 `None`）。
    pub fn detail(&self) -> Option<&str> {
        self.detail.as_deref()
    }
}

impl fmt::Display for MQFilterException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.detail {
            Some(d) => write!(f, "{}: {}", self.error_message, d),
            None => write!(f, "{}", self.error_message),
        }
    }
}

impl std::error::Error for MQFilterException {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_mq_filter_exception_shapes() {
        // Java: `MQFilterException.java:29-37` 双构造。
        let e = MQFilterException::with_cause("Invalid MessageSelector. ", "boom");
        assert_eq!(e.response_code(), -1);
        assert_eq!(e.error_message(), "Invalid MessageSelector. ");
        assert_eq!(e.detail(), Some("boom"));
        let e2 = MQFilterException::with_code(23, "parse failed");
        assert_eq!(e2.response_code(), 23);
        assert_eq!(e2.detail(), None);
        assert_eq!(format!("{e}"), "Invalid MessageSelector. : boom");
    }
}
