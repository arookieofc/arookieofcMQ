//! Java: `acl/common/AclException.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-63 行）。

use std::fmt;

/// Java: `AclException extends RuntimeException`
///（`AclException.java:17-63`）；Rust 侧为结构体 + `Error`。
///
/// 字段派生链：`status/code`（`AclException.java:22-23`）、
/// `message/cause`（`RuntimeException` 四构造器，25-49 行）。
#[derive(Debug, Clone)]
pub struct AclException {
    /// Java: `status`（25-34 行构造器对）。
    pub status: Option<String>,
    /// Java: `code`（同上）。
    pub code: i32,
    /// Java: `RuntimeException message`。
    pub message: String,
    /// Java: `RuntimeException cause`（此处仅保留其文本）。
    pub cause: Option<String>,
}

impl AclException {
    /// Java: `AclException(String status, int code)`（25-29 行）。
    pub fn with_status(status: &str, code: i32) -> Self {
        Self { status: Some(status.to_string()), code, message: String::new(), cause: None }
    }

    /// Java: `AclException(String status, int code, String message)`（31-35 行）。
    pub fn with_status_message(status: &str, code: i32, message: impl Into<String>) -> Self {
        Self {
            status: Some(status.to_string()),
            code,
            message: message.into(),
            cause: None,
        }
    }

    /// Java: `AclException(String message)`（37-39 行）。
    pub fn message(message: impl Into<String>) -> Self {
        Self { status: None, code: 0, message: message.into(), cause: None }
    }

    /// Java: `AclException(String message, Throwable throwable)`（41-43 行）。
    pub fn message_cause(message: impl Into<String>, cause: impl ToString) -> Self {
        Self { status: None, code: 0, message: message.into(), cause: Some(cause.to_string()) }
    }

    /// Java: `AclException(String status, int code, String message, Throwable throwable)`
    ///（45-49 行）。
    pub fn full(
        status: &str,
        code: i32,
        message: impl Into<String>,
        cause: impl ToString,
    ) -> Self {
        Self {
            status: Some(status.to_string()),
            code,
            message: message.into(),
            cause: Some(cause.to_string()),
        }
    }

    /// Java: `getStatus`（51-53 行）。
    pub fn status(&self) -> Option<&str> {
        self.status.as_deref()
    }

    /// Java: `getCode`（59-61 行）。
    pub fn code(&self) -> i32 {
        self.code
    }
}

impl fmt::Display for AclException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() {
            if let Some(s) = &self.status {
                return write!(f, "AclException(status={}, code={})", s, self.code);
            }
            return write!(f, "AclException(code={})", self.code);
        }
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for AclException {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_acl_exception_shapes_match_java() {
        // Java: `AclException.java:25-49` 五构造器。
        let e = AclException::with_status("DENY", 1);
        assert_eq!(e.status(), Some("DENY"));
        assert_eq!(e.code(), 1);
        let e = AclException::with_status_message("S", 2, "m");
        assert_eq!(format!("{}", e), "m");
        let e = AclException::message("m2");
        assert_eq!(format!("{}", e), "m2");
        let e = AclException::message_cause("m3", "boom");
        assert_eq!(e.cause.as_deref(), Some("boom"));
        let e = AclException::full("S", 3, "m4", "boom");
        assert_eq!(e.status(), Some("S"));
        assert_eq!(e.code(), 3);
    }
}
