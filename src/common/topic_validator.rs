//! TopicValidator —— 1:1 对齐
//! `org.apache.rocketmq.common.topic.TopicValidator`
//!
//! topic 合法性校验（SendMessageProcessor#msgCheck 的前置关卡）：
//! - 空白 / 非法字符 / 超长（>127）→ SYSTEM_ERROR + remark
//! - 系统 topic 冲突 / 禁发 topic → 拒绝
//!
//! Java 版用 `Pattern` 正则；std-only 版手写等价匹配器
//! （`^[%|a-zA-Z0-9_-]+$`——字符集小，逐字符判定无损等价）。

use std::collections::HashSet;
use std::sync::OnceLock;

use crate::remoting::command::{RemotingCommand, ResponseCode};

/// Java: TopicValidator.AUTO_CREATE_TOPIC_KEY_TOPIC
pub const AUTO_CREATE_TOPIC_KEY_TOPIC: &str = "TBW102";
/// Java: TopicValidator.RMQ_SYS_SCHEDULE_TOPIC
pub const RMQ_SYS_SCHEDULE_TOPIC: &str = "SCHEDULE_TOPIC_XXXX";
/// Java: TopicValidator.RMQ_SYS_BENCHMARK_TOPIC
pub const RMQ_SYS_BENCHMARK_TOPIC: &str = "BenchmarkTest";
/// Java: TopicValidator.RMQ_SYS_TRANS_HALF_TOPIC
pub const RMQ_SYS_TRANS_HALF_TOPIC: &str = "RMQ_SYS_TRANS_HALF_TOPIC";
/// Java: TopicValidator.RMQ_SYS_TRACE_TOPIC
pub const RMQ_SYS_TRACE_TOPIC: &str = "RMQ_SYS_TRACE_TOPIC";
/// Java: TopicValidator.RMQ_SYS_TRANS_OP_HALF_TOPIC
pub const RMQ_SYS_TRANS_OP_HALF_TOPIC: &str = "RMQ_SYS_TRANS_OP_HALF_TOPIC";
/// Java: TopicValidator.RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC
pub const RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC: &str = "TRANS_CHECK_MAX_TIME_TOPIC";
/// Java: TopicValidator.RMQ_SYS_SELF_TEST_TOPIC
pub const RMQ_SYS_SELF_TEST_TOPIC: &str = "SELF_TEST_TOPIC";
/// Java: TopicValidator.RMQ_SYS_OFFSET_MOVED_EVENT
pub const RMQ_SYS_OFFSET_MOVED_EVENT: &str = "OFFSET_MOVED_EVENT";

/// Java: SYSTEM_TOPIC_PREFIX
pub const SYSTEM_TOPIC_PREFIX: &str = "rmq_sys_";

/// Java: VALID_PATTERN_STR —— "^[%|a-zA-Z0-9_-]+$"
const VALID_PATTERN_STR: &str = "^[%|a-zA-Z0-9_-]+$";

/// Java: TOPIC_MAX_LENGTH = 127
const TOPIC_MAX_LENGTH: usize = 127;

fn system_topic_set() -> &'static HashSet<&'static str> {
    static SET: OnceLock<HashSet<&'static str>> = OnceLock::new();
    SET.get_or_init(|| {
        let mut s = HashSet::new();
        s.insert(AUTO_CREATE_TOPIC_KEY_TOPIC);
        s.insert(RMQ_SYS_SCHEDULE_TOPIC);
        s.insert(RMQ_SYS_BENCHMARK_TOPIC);
        s.insert(RMQ_SYS_TRANS_HALF_TOPIC);
        s.insert(RMQ_SYS_TRACE_TOPIC);
        s.insert(RMQ_SYS_TRANS_OP_HALF_TOPIC);
        s.insert(RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC);
        s.insert(RMQ_SYS_SELF_TEST_TOPIC);
        s.insert(RMQ_SYS_OFFSET_MOVED_EVENT);
        s
    })
}

fn not_allowed_send_topic_set() -> &'static HashSet<&'static str> {
    // Java: NOT_ALLOWED_SEND_TOPIC_SET 只含 SCHEDULE_TOPIC_XXXX
    static SET: OnceLock<HashSet<&'static str>> = OnceLock::new();
    SET.get_or_init(|| {
        let mut s = HashSet::new();
        s.insert(RMQ_SYS_SCHEDULE_TOPIC);
        s
    })
}

/// Java: UtilAll.isBlank —— null/空/全空白
fn is_blank(s: &str) -> bool {
    s.trim().is_empty()
}

/// Java: regularExpressionMatcher —— `^[%|a-zA-Z0-9_-]+$` 的逐字符等价
fn valid_topic_chars(topic: &str) -> bool {
    !topic.is_empty()
        && topic.chars().all(|c| {
            c.is_ascii_alphanumeric() || matches!(c, '%' | '|' | '_' | '-')
        })
}

/// Java: TopicValidator#validateTopic(topic, response)
///
/// 校验失败时设置 response（SYSTEM_ERROR + remark）并返回 false。
pub fn validate_topic(topic: &str, response: &mut RemotingCommand) -> bool {
    if is_blank(topic) {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some("The specified topic is blank.".into());
        return false;
    }
    if !valid_topic_chars(topic) {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some(format!(
            "The specified topic contains illegal characters, allowing only {}",
            VALID_PATTERN_STR
        ));
        return false;
    }
    // Java: topic.length() —— UTF-16 code unit 数（ASCII 域内 = 字节数）
    if topic.encode_utf16().count() > TOPIC_MAX_LENGTH {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some("The specified topic is longer than topic max length.".into());
        return false;
    }
    true
}

/// Java: TopicValidator#isSystemTopic(topic, response)
pub fn is_system_topic_with_response(topic: &str, response: &mut RemotingCommand) -> bool {
    if is_system_topic(topic) {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some(format!(
            "The topic[{}] is conflict with system topic.",
            topic
        ));
        return true;
    }
    false
}

/// Java: TopicValidator#isSystemTopic(topic)
pub fn is_system_topic(topic: &str) -> bool {
    system_topic_set().contains(topic) || topic.starts_with(SYSTEM_TOPIC_PREFIX)
}

/// Java: TopicValidator#isNotAllowedSendTopic(topic)
pub fn is_not_allowed_send_topic(topic: &str) -> bool {
    not_allowed_send_topic_set().contains(topic)
}

/// Java: TopicValidator#isNotAllowedSendTopic(topic, response) —— NO_PERMISSION
pub fn is_not_allowed_send_topic_with_response(topic: &str, response: &mut RemotingCommand) -> bool {
    if is_not_allowed_send_topic(topic) {
        response.code = crate::remoting::command::ResponseCode::NoPermission as i32;
        response.remark = Some(format!(
            "Sending message to topic[{}] is forbidden.",
            topic
        ));
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resp() -> RemotingCommand {
        RemotingCommand::create_response(ResponseCode::Success, 0)
    }

    /// Java: 正常 topic 通过；空白/非法字符/超长 各自的 remark 原文
    #[test]
    fn validate_topic_remarks_match_java() {
        let mut ok = resp();
        assert!(validate_topic("TopicTest", &mut ok));
        assert_eq!(ok.code, ResponseCode::Success as i32);

        let mut blank = resp();
        assert!(!validate_topic("   ", &mut blank));
        assert_eq!(blank.remark.as_deref(), Some("The specified topic is blank."));

        let mut illegal = resp();
        assert!(!validate_topic("topic$bad", &mut illegal));
        assert_eq!(
            illegal.remark.as_deref(),
            Some("The specified topic contains illegal characters, allowing only ^[%|a-zA-Z0-9_-]+$")
        );

        let mut chinese = resp();
        assert!(!validate_topic("主题", &mut chinese), "中文不在字符集");

        let mut too_long = resp();
        assert!(!validate_topic(&"t".repeat(128), &mut too_long));
        assert_eq!(
            too_long.remark.as_deref(),
            Some("The specified topic is longer than topic max length.")
        );
        // 127 恰好过界
        let mut boundary = resp();
        assert!(validate_topic(&"t".repeat(127), &mut boundary));
    }

    /// Java: 系统 topic 集合与前缀判定
    #[test]
    fn system_topic_detection() {
        assert!(is_system_topic("TBW102"));
        assert!(is_system_topic("SCHEDULE_TOPIC_XXXX"));
        assert!(is_system_topic("rmq_sys_custom"));
        assert!(!is_system_topic("TopicTest"));
        // 带 response 的变体设置 SYSTEM_ERROR
        let mut r = resp();
        assert!(is_system_topic_with_response("TBW102", &mut r));
        assert_eq!(r.code, ResponseCode::SystemError as i32);
        assert!(r.remark.unwrap().contains("conflict with system topic"));
    }

    /// Java: NOT_ALLOWED_SEND_TOPIC_SET 只含 SCHEDULE_TOPIC_XXXX → NO_PERMISSION
    #[test]
    fn not_allowed_send_topic_is_schedule_only() {
        assert!(is_not_allowed_send_topic("SCHEDULE_TOPIC_XXXX"));
        assert!(!is_not_allowed_send_topic("TBW102"), "TBW102 可发");
        let mut r = resp();
        assert!(is_not_allowed_send_topic_with_response("SCHEDULE_TOPIC_XXXX", &mut r));
        assert_eq!(r.code, ResponseCode::NoPermission as i32);
        assert!(r.remark.unwrap().contains("is forbidden"));
    }

    /// Java: 合法字符集边界的白盒测试 —— % | _ - 与字母数字均通过
    #[test]
    fn charset_boundaries() {
        for ok in ["a", "A", "9", "Topic-Test_1", "a%b", "a|b"] {
            let mut r = resp();
            assert!(validate_topic(ok, &mut r), "{} 须合法", ok);
        }
        for bad in ["", "a b", "a.b", "a/b", "a#b", "$x"] {
            let mut r = resp();
            assert!(!validate_topic(bad, &mut r), "{:?} 须非法", bad);
        }
    }
}
