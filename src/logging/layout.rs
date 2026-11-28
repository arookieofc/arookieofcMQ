//! Java: `logging/inner/Layout.java` 全文（tag `rocketmq-all-4.9.2`，17-40 行）
//! + `LoggingBuilder.SimpleLayout/DefaultLayout`（`LoggingBuilder.java:1176-1229`）。
//!
//! OUR DEVIATIONS：`DefaultLayout` 的 `SimpleDateFormat("yyyy-MM-dd HH:mm:ss,SSS")`
//! 为**本地时区**；std 无本地时区 → [`format_timestamp`] 以 UTC 手写 civil
//! 算法（Howard Hinnant `civil_from_days`），`yyyy-MM-dd HH:mm:ss,SSS` 形状逐字；
//! `getMessage()`（`LoggingBuilder.java:989`，原始对象）→ `message()` 文本
//!（`LoggingEvent` 已预渲染——见 `logging_event.rs` 注记）。

use super::logging_event::LoggingEvent;

/// Java: `Layout`（`Layout.java:22-40`；`RequiresLayout` 无关，已略）。
pub trait Layout: Send + Sync {
    /// Java: `format(LoggingEvent)`（抽象）。
    fn format(&self, event: &LoggingEvent) -> String;

    /// Java: `getContentType`（缺省 `"text/plain"`）。
    fn content_type(&self) -> &str {
        "text/plain"
    }

    /// Java: `getHeader`（缺省 `null`）。
    fn header(&self) -> Option<&str> {
        None
    }

    /// Java: `getFooter`（缺省 `null`）。
    fn footer(&self) -> Option<&str> {
        None
    }

    /// Java: `ignoresThrowable`（抽象）。
    fn ignores_throwable(&self) -> bool;

    /// 布局种类名（`AppenderTest` 的 `instanceof` 判定投影）。
    fn kind(&self) -> &'static str;
}

/// Java: `LoggingBuilder.SimpleLayout`（`LoggingBuilder.java:1176-1193`）：
/// `"<LEVEL> - <msg>\r\n"`。
#[derive(Debug, Clone, Copy, Default)]
pub struct SimpleLayout;

impl Layout for SimpleLayout {
    fn format(&self, event: &LoggingEvent) -> String {
        format!("{} - {}\r\n", event.level(), event.message())
    }

    fn ignores_throwable(&self) -> bool {
        false
    }

    fn kind(&self) -> &'static str {
        "SimpleLayout"
    }
}

/// Java: `LoggingBuilder.DefaultLayout`（`LoggingBuilder.java:1199-1229`）：
/// `%d{yyyy-MM-dd HH:mm:ss,SSS} %p %c - %m` + 异常行 + `\r\n`。
/// 时间戳为 UTC（本地时区偏离——见文件注记）。
#[derive(Debug, Clone, Copy, Default)]
pub struct DefaultLayout;

impl Layout for DefaultLayout {
    fn format(&self, event: &LoggingEvent) -> String {
        let mut sb = String::new();
        sb.push_str(&format_timestamp(event.time_stamp));
        sb.push(' ');
        sb.push_str(&event.level().to_string());
        sb.push(' ');
        sb.push_str(event.logger_name());
        sb.push_str(" - ");
        sb.push_str(event.message());
        if let Some(lines) = event.throwable_str() {
            sb.push_str("\r\n");
            for s in &lines {
                sb.push_str(s);
                sb.push_str("\r\n");
            }
        }
        sb.push_str("\r\n");
        sb
    }

    fn ignores_throwable(&self) -> bool {
        false
    }

    fn kind(&self) -> &'static str {
        "DefaultLayout"
    }
}

/// `yyyy-MM-dd HH:mm:ss,SSS`（UTC；`SimpleDateFormat` 同形——见文件注记）。
pub fn format_timestamp(millis: u64) -> String {
    let (y, mo, d, hh, mm, ss, ms) = split_millis(millis);
    format!("{y:04}-{mo:02}-{d:02} {hh:02}:{mm:02}:{ss:02},{ms:03}")
}

fn split_millis(millis: u64) -> (i64, u32, u32, u32, u32, u32, u32) {
    let secs = (millis / 1000) as i64;
    let ms = (millis % 1000) as u32;
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400) as u32;
    let (y, mo, d) = civil_from_days(days);
    (y, mo, d, sod / 3600, (sod % 3600) / 60, sod % 60, ms)
}

/// Howard Hinnant `civil_from_days`（days = 1970-01-01 起天数，可为负）。
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::level::Level;

    #[test]
    fn d6_simple_layout_shape() {
        // `SimpleLayout.java` 形：`"INFO - <msg>\r\n"`。
        let e = LoggingEvent::now("f", "l", Level::INFO, "hello", None);
        assert_eq!(SimpleLayout.format(&e), "INFO - hello\r\n");
        assert!(!SimpleLayout.ignores_throwable());
        assert_eq!(SimpleLayout.kind(), "SimpleLayout");
    }

    #[test]
    fn d6_timestamp_shape() {
        // `yyyy-MM-dd HH:mm:ss,SSS` 形状（UTC 值：2021-01-01 00:00:00,000）。
        assert_eq!(format_timestamp(1_609_459_200_000), "2021-01-01 00:00:00,000");
        assert_eq!(format_timestamp(0), "1970-01-01 00:00:00,000");
    }

    #[test]
    fn d6_default_layout_contains_fields() {
        // Java: `LayoutTest.testDefaultLayout` —— 含消息/异常/线程名…此处
        // 布局面含 logger 名、级别、消息与异常行（线程名由 `LoggingEvent` 承载）。
        let mut e = LoggingEvent::now(
            "fqcn",
            "myLogger",
            Level::INFO,
            "junit test error",
            Some(crate::logging::logging_event::ThrowableInfo::new(
                "java.lang.RuntimeException: createLogging error",
            )),
        );
        e.rendered_message();
        let out = DefaultLayout.format(&e);
        assert!(out.contains("myLogger"));
        assert!(out.contains("INFO"));
        assert!(out.contains("junit test error"));
        assert!(out.contains("RuntimeException"));
        assert!(out.ends_with("\r\n"));
        assert_eq!(DefaultLayout.content_type(), "text/plain");
    }
}
