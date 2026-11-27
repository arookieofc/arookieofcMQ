//! namesrv 地址工具 —— 1:1 对齐 `org.apache.rocketmq.common.utils.NameServerAddressUtils`
//!（`common/src/main/java/org/apache/rocketmq/common/utils/NameServerAddressUtils.java`
//! 全文，tag 42df791）。
//!
//! | Rust 项 | Java 源（行号为 tag 内文件行） |
//! |---------|-------------------------------|
//! | `INSTANCE_PREFIX/INSTANCE_REGEX/ENDPOINT_PREFIX` | :25-27 常量原文 |
//! | `NAMESRV_ENDPOINT_PATTERN/INST_ENDPOINT_PATTERN` | :28-29（`^http://.*` / `^(\w+://|)MQ_INST_\w+_\w+\..*`） |
//! | `get_name_server_addresses` | :31-34（`System.getProperty(NAMESRV_ADDR_PROPERTY, getenv(NAMESRV_ADDR_ENV))`） |
//! | `parse_instance_id_from_endpoint` | :40-45（空返 null；`lastIndexOf('/')+1 .. indexOf('.')` 切片） |
//! | `get_name_srv_addr_from_endpoint` | :47-52（空返 null；`lastIndexOf('/')` 后全部） |
//!
//! DEVIATIONS（std-only，无 regex 依赖）：两处 `Pattern.matcher.matches()` 以手写
//! 全串匹配实现（`http` 前缀判定 + `is_valid_instance_endpoint` 的分段 `is_alnum_underscore`
/// 检查），语义与 Java 正则全匹配一致（见测试对照）。

use crate::common::mix_all::{NAMESRV_ADDR_ENV, NAMESRV_ADDR_PROPERTY};

/// Java: `INSTANCE_PREFIX = "MQ_INST_"`（:25）。
pub const INSTANCE_PREFIX: &str = "MQ_INST_";

/// Java: `ENDPOINT_PREFIX = "(\\w+://|)"`（:27）的语义——可选 `scheme://` 前缀
/// （`\\w+` 即 `[A-Za-z0-9_]+`）。
pub fn strip_scheme_prefix(endpoint: &str) -> &str {
    if let Some(pos) = endpoint.find("://") {
        let scheme = &endpoint[..pos];
        if !scheme.is_empty() && scheme.chars().all(|c| c.is_alphanumeric() || c == '_') {
            return &endpoint[pos + 3..];
        }
    }
    endpoint
}

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// Java: `NAMESRV_ENDPOINT_PATTERN = ^http://.*`（:28）的全匹配。
pub fn is_namesrv_endpoint(endpoint: &str) -> bool {
    endpoint.starts_with("http://")
}

/// Java: `INST_ENDPOINT_PATTERN = ^(\w+://|)MQ_INST_\w+_\w+\..*`（:29）的全匹配——
/// 可选 scheme 前缀 + `MQ_INST_` + `\w+_\w+` + `.` + 任意后缀。
pub fn is_valid_instance_endpoint(endpoint: &str) -> bool {
    if endpoint.is_empty() {
        return false;
    }
    let rest = strip_scheme_prefix(endpoint);
    let after_prefix = match rest.strip_prefix(INSTANCE_PREFIX) {
        Some(r) => r,
        None => return false,
    };
    // `\w+_\w+`：至少 `x_y`（两侧各 ≥1 词字符）。
    let underscore = match after_prefix.find('_') {
        Some(i) => i,
        None => return false,
    };
    let (first, second) = after_prefix.split_at(underscore);
    let second = &second[1..];
    if first.is_empty() || second.is_empty() {
        return false;
    }
    // `\w+\..*`：second 首段词字符 ≥1 后跟 `.`。
    let dot = match second.find('.') {
        Some(i) => i,
        None => return false,
    };
    if dot == 0 {
        return false;
    }
    first.chars().all(is_word_char) && second[..dot].chars().all(is_word_char)
}

/// Java: `validateInstanceEndpoint(endpoint)`（:36-38）—— `INST_ENDPOINT_PATTERN` 全匹配。
pub fn validate_instance_endpoint(endpoint: &str) -> bool {
    is_valid_instance_endpoint(endpoint)
}

/// Java: `getNameServerAddresses()`（:31-34）—— `System.getProperty(PROPERTY, getenv(ENV))`
///（`System.getProperty` 无环境对应：此处先进程环境变量
/// `rocketmq.namesrv.addr`（与 JVM `-D` 同名、进程内 `std::env::set_var` 可置），
/// 再 `NAMESRV_ADDR`；均缺 → `None`）。
pub fn get_name_server_addresses() -> Option<String> {
    if let Ok(v) = std::env::var(NAMESRV_ADDR_PROPERTY) {
        if !v.is_empty() {
            return Some(v);
        }
    }
    std::env::var(NAMESRV_ADDR_ENV).ok().filter(|v| !v.is_empty())
}

/// Java: `parseInstanceIdFromEndpoint(endpoint)`（:40-45）——空返 `None`；
/// `substring(lastIndexOf('/') + 1, indexOf('.'))`（`indexOf` 首次 `.`；
/// 无 `.` 时 Java 抛 `StringIndexOutOfBounds`，此处返 `None`）。
pub fn parse_instance_id_from_endpoint(endpoint: &str) -> Option<String> {
    if endpoint.is_empty() {
        return None;
    }
    let start = endpoint.rfind('/').map(|i| i + 1).unwrap_or(0);
    let dot = endpoint.find('.')?;
    if dot < start {
        return None;
    }
    Some(endpoint[start..dot].to_string())
}

/// Java: `getNameSrvAddrFromNamesrvEndpoint(nameSrvEndpoint)`（:47-52）——
/// 空返 `None`；`substring(lastIndexOf('/') + 1)`。
pub fn get_name_srv_addr_from_namesrv_endpoint(endpoint: &str) -> Option<String> {
    if endpoint.is_empty() {
        return None;
    }
    let start = endpoint.rfind('/').map(|i| i + 1).unwrap_or(0);
    Some(endpoint[start..].to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Java :28-29 正则语义对照。
    #[test]
    fn endpoint_patterns_match_java() {
        assert!(is_namesrv_endpoint("http://foo:8080"));
        assert!(!is_namesrv_endpoint("https://foo"));
        assert!(!is_namesrv_endpoint(""));

        // INST_ENDPOINT_PATTERN 正例。
        assert!(validate_instance_endpoint("MQ_INST_abc_def.xxx"));
        assert!(validate_instance_endpoint("scheme://MQ_INST_abc_def.xxx"));
        // 反例：缺实例段/缺点后缀/前缀不对/空。
        assert!(!validate_instance_endpoint("MQ_INST_abc.xxx"));
        assert!(!validate_instance_endpoint("MQ_INST__def.xxx"));
        assert!(!validate_instance_endpoint("MQ_INST_abc_def"));
        assert!(!validate_instance_endpoint("OTHER_abc_def.xxx"));
        assert!(!validate_instance_endpoint(""));
    }

    // Java :40-52 切片语义。
    #[test]
    fn parse_helpers_follow_java_slices() {
        assert_eq!(parse_instance_id_from_endpoint(""), None);
        assert_eq!(
            parse_instance_id_from_endpoint("http://MQ_INST_abc_def.xxx:8080"),
            Some("MQ_INST_abc_def".to_string())
        );
        assert_eq!(parse_instance_id_from_endpoint("no-dot-here"), None);
        assert_eq!(get_name_srv_addr_from_namesrv_endpoint(""), None);
        assert_eq!(
            get_name_srv_addr_from_namesrv_endpoint("http://host:8080/rocketmq/proxy"),
            Some("proxy".to_string())
        );
        assert_eq!(
            get_name_srv_addr_from_namesrv_endpoint("plainhost:9876"),
            Some("plainhost:9876".to_string())
        );
    }
}
