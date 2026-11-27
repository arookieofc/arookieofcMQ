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
use std::sync::{OnceLock, RwLock};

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

/// Java: TopicValidator.SYSTEM_TOPIC_SET（TopicValidator.java:46 + static 块 53-62）
/// Rust 用 `RwLock<HashSet<String>>` 承载：Java 侧 `HashSet` 非线程安全但
/// broker 启动期写入、运行期只读；Rust 侧允许多线程并发读 + 运行时扩展，
/// 故取写锁仅在 [`add_system_topic`] 内。
fn system_topic_set() -> &'static RwLock<HashSet<String>> {
    static SET: OnceLock<RwLock<HashSet<String>>> = OnceLock::new();
    SET.get_or_init(|| {
        let mut s = HashSet::new();
        s.insert(AUTO_CREATE_TOPIC_KEY_TOPIC.to_string());
        s.insert(RMQ_SYS_SCHEDULE_TOPIC.to_string());
        s.insert(RMQ_SYS_BENCHMARK_TOPIC.to_string());
        s.insert(RMQ_SYS_TRANS_HALF_TOPIC.to_string());
        s.insert(RMQ_SYS_TRACE_TOPIC.to_string());
        s.insert(RMQ_SYS_TRANS_OP_HALF_TOPIC.to_string());
        s.insert(RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC.to_string());
        s.insert(RMQ_SYS_SELF_TEST_TOPIC.to_string());
        s.insert(RMQ_SYS_OFFSET_MOVED_EVENT.to_string());
        RwLock::new(s)
    })
}

fn not_allowed_send_topic_set() -> &'static RwLock<HashSet<String>> {
    // Java: NOT_ALLOWED_SEND_TOPIC_SET 只含 SCHEDULE_TOPIC_XXXX
    static SET: OnceLock<RwLock<HashSet<String>>> = OnceLock::new();
    SET.get_or_init(|| {
        let mut s = HashSet::new();
        s.insert(RMQ_SYS_SCHEDULE_TOPIC.to_string());
        RwLock::new(s)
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
    system_topic_set().read().expect("系统 topic 锁中毒").contains(topic)
        || topic.starts_with(SYSTEM_TOPIC_PREFIX)
}

/// Java: TopicValidator#isNotAllowedSendTopic(topic)
pub fn is_not_allowed_send_topic(topic: &str) -> bool {
    not_allowed_send_topic_set().read().expect("禁发 topic 锁中毒").contains(topic)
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

/// Java: TopicValidator#addSystemTopic(systemTopic)（TopicValidator.java:124-126）
/// 运行时动态扩展系统 topic（broker 注册自定义系统 topic 时调用），线程安全。
pub fn add_system_topic(system_topic: &str) {
    system_topic_set()
        .write()
        .expect("系统 topic 锁中毒")
        .insert(system_topic.to_string());
}

/// Java: TopicValidator#getSystemTopicSet()（TopicValidator.java:128-130）
/// 偏差上报：Java 返回内部 `HashSet` 的**实时引用**（调用方可直接改）；
/// Rust 返回**快照克隆**（全局 `RwLock` 不外泄，避免别名可变），
/// 扩展请走 [`add_system_topic`]。
pub fn get_system_topic_set() -> HashSet<String> {
    system_topic_set().read().expect("系统 topic 锁中毒").clone()
}

/// Java: TopicValidator#getNotAllowedSendTopicSet()（TopicValidator.java:132-134）
/// 同上快照语义（Java 侧无运行时写入入口，此处仅读）。
pub fn get_not_allowed_send_topic_set() -> HashSet<String> {
    not_allowed_send_topic_set().read().expect("禁发 topic 锁中毒").clone()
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

    /// Java: addSystemTopic/getSystemTopicSet 运行时扩展语义（TopicValidator.java:124-130）
    #[test]
    fn add_system_topic_takes_effect_and_snapshot_contains_defaults() {
        // 默认 9 个系统 topic 在快照中
        let snap = get_system_topic_set();
        for t in [
            "TBW102",
            "SCHEDULE_TOPIC_XXXX",
            "BenchmarkTest",
            "RMQ_SYS_TRANS_HALF_TOPIC",
            "RMQ_SYS_TRACE_TOPIC",
            "RMQ_SYS_TRANS_OP_HALF_TOPIC",
            "TRANS_CHECK_MAX_TIME_TOPIC",
            "SELF_TEST_TOPIC",
            "OFFSET_MOVED_EVENT",
        ] {
            assert!(snap.contains(t), "快照缺默认系统 topic: {}", t);
        }
        // 注：全局集合被运行时扩展污染（同进程其他单测也会 add），不断言确切长度
        assert!(snap.len() >= 9);
        // 运行时扩展后即刻生效
        add_system_topic("UT_CUSTOM_SYS_TOPIC_XXXX");
        assert!(is_system_topic("UT_CUSTOM_SYS_TOPIC_XXXX"));
        assert!(get_system_topic_set().contains("UT_CUSTOM_SYS_TOPIC_XXXX"));
        // 非系统 topic 不受影响
        assert!(!is_system_topic("TopicTest"));
    }

    /// Java: getNotAllowedSendTopicSet —— 只含 SCHEDULE_TOPIC_XXXX（TopicValidator.java:132-134）
    #[test]
    fn not_allowed_send_topic_set_snapshot() {
        let snap = get_not_allowed_send_topic_set();
        assert_eq!(snap.len(), 1);
        assert!(snap.contains("SCHEDULE_TOPIC_XXXX"));
    }

    /// 线程安全：多线程并发扩展 + 并发读不断言失败、不死锁
    #[test]
    fn system_topic_set_is_thread_safe() {
        let handles: Vec<_> = (0..8)
            .map(|i| {
                std::thread::spawn(move || {
                    let name = format!("UT_THREAD_SYS_TOPIC_{}", i);
                    add_system_topic(&name);
                    assert!(is_system_topic(&name));
                    let _ = get_system_topic_set();
                })
            })
            .collect();
        for h in handles {
            h.join().expect("子线程 panic");
        }
        let snap = get_system_topic_set();
        for i in 0..8 {
            assert!(snap.contains(format!("UT_THREAD_SYS_TOPIC_{}", i).as_str()));
        }
    }
}
