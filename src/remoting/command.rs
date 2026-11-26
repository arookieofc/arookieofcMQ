//! RemotingCommand —— 1:1 对齐 `org.apache.rocketmq.remoting.protocol.RemotingCommand`
//!
//! 这是 RocketMQ 私有 RPC 协议的帧对象：client/broker 之间所有交互
//! （SEND_MESSAGE / PULL_MESSAGE / HEART_BEAT / ...）都编码为它。

use std::collections::HashMap;

// ---------------------------------------------------------------------------
// RemotingCommandType —— 对齐 org.apache.rocketmq.remoting.protocol.RemotingCommandType
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemotingCommandType {
    Request,
    Response,
}

// ---------------------------------------------------------------------------
// LanguageCode —— 对齐 org.apache.rocketmq.remoting.protocol.LanguageCode
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LanguageCode {
    Java,
    Other,
}

impl LanguageCode {
    /// Java: LanguageCode#toByte（JAVA=0, OTHER=1, ...）
    pub fn to_byte(self) -> u8 {
        match self {
            LanguageCode::Java => 0,
            LanguageCode::Other => 1,
        }
    }
    pub fn from_byte(b: u8) -> Self {
        match b {
            0 => LanguageCode::Java,
            _ => LanguageCode::Other,
        }
    }
}

// ---------------------------------------------------------------------------
// RequestCode / ResponseCode —— 对齐 RemotingCommand 的 code 字段语义
// ---------------------------------------------------------------------------

/// Java: org.apache.rocketmq.remoting.protocol.RequestCode（节选核心码）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestCode {
    SendMessage = 10,
    PullMessage = 11,
    HeartBeat = 26,
    UnregisterClient = 27,
    GetConsumerListByGroup = 38,
    UpdateConsumerOffset = 15,
    GetTopicRouteInfo = 105,
}

impl RequestCode {
    pub fn from_i32(v: i32) -> Option<Self> {
        match v {
            10 => Some(RequestCode::SendMessage),
            11 => Some(RequestCode::PullMessage),
            26 => Some(RequestCode::HeartBeat),
            27 => Some(RequestCode::UnregisterClient),
            38 => Some(RequestCode::GetConsumerListByGroup),
            15 => Some(RequestCode::UpdateConsumerOffset),
            105 => Some(RequestCode::GetTopicRouteInfo),
            _ => None,
        }
    }
}

/// Java: org.apache.rocketmq.remoting.protocol.ResponseCode（节选核心码）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseCode {
    Success = 0,
    SystemError = 1,
    SystemBusy = 2,
    MessageIllegal = 12,
    NoMessage = 19,
    TopicNotExist = 17,
    SubscriptionNotExist = 20,
    FlushDiskTimeout = 10,
    SlaveNotAvailable = 11,
}

// ---------------------------------------------------------------------------
// RemotingCommand —— 对齐 RemotingCommand 本体
// ---------------------------------------------------------------------------

/// RocketMQ RPC 帧。
///
/// Java 版字段：code / language / version(协议版本) / opaque / flag /
/// remark / extFields(自定义头) / body(序列化 body) / serializeType。
#[derive(Debug, Clone)]
pub struct RemotingCommand {
    /// 请求码或响应码
    pub code: i32,
    /// Java: language —— 默认 JAVA
    pub language: LanguageCode,
    /// Java: version
    pub version: i16,
    /// Java: opaque —— 请求标识，响应中回填以配对（原子递增）
    pub opaque: i64,
    /// Java: flag —— bit0: RPC 类型(0=request,1=response) bit1: oneway
    pub flag: i32,
    /// Java: remark
    pub remark: Option<String>,
    /// Java: extFields —— 自定义头字段（协议层第一个序列化段）
    pub ext_fields: HashMap<String, String>,
    /// Java: body
    pub body: Option<Vec<u8>>,
}

impl RemotingCommand {
    pub fn create_request(code: RequestCode) -> Self {
        Self {
            code: code as i32,
            language: LanguageCode::Java,
            version: 0,
            opaque: next_opaque(),
            flag: 0,
            remark: None,
            ext_fields: HashMap::new(),
            body: None,
        }
    }

    pub fn create_response(code: ResponseCode, opaque: i64) -> Self {
        Self {
            code: code as i32,
            language: LanguageCode::Java,
            version: 0,
            opaque,
            flag: 1, // bit0=1 → response
            remark: None,
            ext_fields: HashMap::new(),
            body: None,
        }
    }

    /// Java: isResponseType()
    pub fn is_response(&self) -> bool {
        self.flag & 1 == 1
    }

    /// Java: markOnewayRPC()
    pub fn mark_oneway(&mut self) {
        self.flag |= 1 << 1;
    }

    pub fn is_oneway(&self) -> bool {
        self.flag & (1 << 1) != 0
    }

    /// Java: setExtField
    pub fn set_ext_field(&mut self, key: &str, value: &str) {
        self.ext_fields.insert(key.to_string(), value.to_string());
    }

    pub fn get_ext_field(&self, key: &str) -> Option<&str> {
        self.ext_fields.get(key).map(|s| s.as_str())
    }
}

/// Java: RemotingCommand 的静态 AtomicInteger requestIdProducer
fn next_opaque() -> i64 {
    use std::sync::atomic::{AtomicI64, Ordering};
    static SEQ: AtomicI64 = AtomicI64::new(0);
    SEQ.fetch_add(1, Ordering::SeqCst)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_response_flags() {
        let req = RemotingCommand::create_request(RequestCode::SendMessage);
        assert!(!req.is_response());
        let resp = RemotingCommand::create_response(ResponseCode::Success, req.opaque);
        assert!(resp.is_response());
        assert_eq!(resp.opaque, req.opaque, "响应必须回填 opaque 以配对");
    }

    #[test]
    fn oneway_mark() {
        let mut cmd = RemotingCommand::create_request(RequestCode::HeartBeat);
        assert!(!cmd.is_oneway());
        cmd.mark_oneway();
        assert!(cmd.is_oneway());
        assert!(!cmd.is_response(), "oneway 不改变 RPC 类型位");
    }

    #[test]
    fn request_codes_match_java_values() {
        // 与 org.apache.rocketmq.remoting.protocol.RequestCode 的数值一致
        assert_eq!(RequestCode::SendMessage as i32, 10);
        assert_eq!(RequestCode::PullMessage as i32, 11);
        assert_eq!(RequestCode::HeartBeat as i32, 26);
        assert_eq!(ResponseCode::Success as i32, 0);
        assert_eq!(ResponseCode::TopicNotExist as i32, 17);
    }
}
