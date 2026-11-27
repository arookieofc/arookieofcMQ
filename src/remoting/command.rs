//! RemotingCommand —— 1:1 对齐 `org.apache.rocketmq.remoting.protocol.RemotingCommand`
//!
//! 这是 RocketMQ 私有 RPC 协议的帧对象：client/broker 之间所有交互
//! （SEND_MESSAGE / PULL_MESSAGE / HEART_BEAT / ...）都编码为它。

use std::collections::HashMap;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::OnceLock;

use super::protocol::SerializeType;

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

/// Java 4.9.2 全 12 码：JAVA=0, CPP=1, DOTNET=2, PYTHON=3, DELPHI=4,
/// ERLANG=5, RUBY=6, OTHER=7, HTTP=8, GO=9, PHP=10, OMS=11。
/// `LanguageCode#valueOf(byte)` 对未知码返回 null（字段为 null，后续
/// encode 直接 NPE）；Rust 侧以 `Unknown(原字节)` 保留线上字节，
/// decode→re-encode 全程透传。字节映射以 `to_byte`/`from_byte` 为准。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LanguageCode {
    Java,
    Cpp,
    DotNet,
    Python,
    Delphi,
    Erlang,
    Ruby,
    Other,
    Http,
    Go,
    Php,
    Oms,
    /// Java: valueOf 未知码 → null；此处保留原始字节以便透传
    Unknown(u8),
}

impl LanguageCode {
    /// Java: LanguageCode#toByte
    pub fn to_byte(self) -> u8 {
        match self {
            LanguageCode::Java => 0,
            LanguageCode::Cpp => 1,
            LanguageCode::DotNet => 2,
            LanguageCode::Python => 3,
            LanguageCode::Delphi => 4,
            LanguageCode::Erlang => 5,
            LanguageCode::Ruby => 6,
            LanguageCode::Other => 7,
            LanguageCode::Http => 8,
            LanguageCode::Go => 9,
            LanguageCode::Php => 10,
            LanguageCode::Oms => 11,
            // 未知码原样保留（Java 此处为 null，无法再编码）
            LanguageCode::Unknown(b) => b,
        }
    }

    /// Java: LanguageCode#valueOf(byte) —— 未知码 Java 返回 null，
    /// Rust 折叠为 `Unknown(原字节)` 保留线上字节（如 9=GO 不得折叠为 1=CPP）
    pub fn from_byte(b: u8) -> Self {
        match b {
            0 => LanguageCode::Java,
            1 => LanguageCode::Cpp,
            2 => LanguageCode::DotNet,
            3 => LanguageCode::Python,
            4 => LanguageCode::Delphi,
            5 => LanguageCode::Erlang,
            6 => LanguageCode::Ruby,
            7 => LanguageCode::Other,
            8 => LanguageCode::Http,
            9 => LanguageCode::Go,
            10 => LanguageCode::Php,
            11 => LanguageCode::Oms,
            _ => LanguageCode::Unknown(b),
        }
    }

    /// JSON 头（Java: fastjson）按枚举名序列化 language ——
    /// "JAVA"/"CPP"/"DOTNET"/.../"OMS"；未知名 fastjson 抛 JSONException
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "JAVA" => Some(LanguageCode::Java),
            "CPP" => Some(LanguageCode::Cpp),
            "DOTNET" => Some(LanguageCode::DotNet),
            "PYTHON" => Some(LanguageCode::Python),
            "DELPHI" => Some(LanguageCode::Delphi),
            "ERLANG" => Some(LanguageCode::Erlang),
            "RUBY" => Some(LanguageCode::Ruby),
            "OTHER" => Some(LanguageCode::Other),
            "HTTP" => Some(LanguageCode::Http),
            "GO" => Some(LanguageCode::Go),
            "PHP" => Some(LanguageCode::Php),
            "OMS" => Some(LanguageCode::Oms),
            _ => None,
        }
    }

    /// Java: LanguageCode#name()（fastjson 枚举名写出）——
    /// "JAVA"/"CPP"/"DOTNET"/"PYTHON"/"DELPHI"/"ERLANG"/"RUBY"/
    /// "OTHER"/"HTTP"/"GO"/"PHP"/"OMS"。
    ///
    /// `Unknown` 无 Java 对应（Java 侧不可能出现未知枚举实例）；
    /// Rust 扩展为 `"UNKNOWN"` 字面量（解码侧按未知名拒绝，
    /// 对齐 Java fastjson 抛 JSONException，见 `json_header_decode`）。
    pub fn name(self) -> &'static str {
        match self {
            LanguageCode::Java => "JAVA",
            LanguageCode::Cpp => "CPP",
            LanguageCode::DotNet => "DOTNET",
            LanguageCode::Python => "PYTHON",
            LanguageCode::Delphi => "DELPHI",
            LanguageCode::Erlang => "ERLANG",
            LanguageCode::Ruby => "RUBY",
            LanguageCode::Other => "OTHER",
            LanguageCode::Http => "HTTP",
            LanguageCode::Go => "GO",
            LanguageCode::Php => "PHP",
            LanguageCode::Oms => "OMS",
            LanguageCode::Unknown(_) => "UNKNOWN",
        }
    }
}

// ---------------------------------------------------------------------------
// RequestCode / ResponseCode —— 对齐 RemotingCommand 的 code 字段语义
// ---------------------------------------------------------------------------

/// Java: org.apache.rocketmq.remoting.protocol.RequestCode（节选核心码，
/// 数值已对齐 4.9.2 原文逐一核实）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestCode {
    SendMessage = 10,
    PullMessage = 11,
    /// Java: QUERY_CONSUMER_OFFSET —— ConsumerManageProcessor 分支
    QueryConsumerOffset = 14,
    UpdateConsumerOffset = 15,
    HeartBeat = 34,
    UnregisterClient = 35,
    /// Java: `RequestCode#END_TRANSACTION` = 37（producer 提交/回滚半消息，一最大 oneway）
    EndTransaction = 37,
    GetConsumerListByGroup = 38,
    /// Java: `RequestCode#CHECK_TRANSACTION_STATE` = 39（broker → producer 回查方向）
    CheckTransactionState = 39,
    /// Java: `RequestCode#NOTIFY_CONSUMER_IDS_CHANGED` = 40
    /// （broker → client，consumer 组 membership 变更，触发立即 rebalance；
    /// 对齐 `ClientRemotingProcessor#notifyConsumerIdsChanged`）。
    NotifyConsumerIdsChanged = 40,
    /// Java: `RequestCode#PUT_KV_CONFIG` = 100（namesrv KV 配置写）
    PutKvConfig = 100,
    /// Java: `RequestCode#GET_KV_CONFIG` = 101（namesrv KV 配置读）
    GetKvConfig = 101,
    /// Java: `RequestCode#DELETE_KV_CONFIG` = 102（namesrv KV 配置删）
    DeleteKvConfig = 102,
    RegisterBroker = 103,
    UnregisterBroker = 104,
    GetTopicRouteInfo = 105,
    /// Java: GET_ALL_TOPIC_LIST_FROM_NAMESERVER —— 管理接口
    GetAllTopicList = 206,
    /// Java: DELETE_TOPIC_IN_NAMESRV —— Namesrv 管理：删 topic 路由
    DeleteTopicInNamesrv = 216,
    /// Java: GET_TOPICS_BY_CLUSTER —— 按集群查 topic 列表
    GetTopicsByCluster = 224,
    /// Java: `RequestCode#GET_KVLIST_BY_NAMESPACE` = 219（按 namespace 拉 KV 表）
    GetKvListByNamespace = 219,
    /// Java: `RequestCode#RESET_CONSUMER_CLIENT_OFFSET` = 220
    /// （broker → client，`ClientRemotingProcessor#resetOffset`；
    /// 注意：220 才是 client 侧 reset 分支码。27 = TRIGGER_DELETE_FILES
    /// 是 broker 本地删文件码，与 client reset 无关）。
    ResetConsumerClientOffset = 220,
    /// Java: `RequestCode#GET_CONSUMER_STATUS_FROM_CLIENT` = 221
    /// （broker → client 已废弃的 `getConsumeStatus` 分支；
    /// 注意：38 = GET_CONSUMER_LIST_BY_GROUP，与本码无关）。
    GetConsumerStatusFromClient = 221,
    /// Java: QUERY_DATA_VERSION —— broker 探询 namesrv 侧版本（needRegister）
    QueryDataVersion = 322,
}

impl RequestCode {
    pub fn from_i32(v: i32) -> Option<Self> {
        match v {
            10 => Some(RequestCode::SendMessage),
            11 => Some(RequestCode::PullMessage),
            14 => Some(RequestCode::QueryConsumerOffset),
            15 => Some(RequestCode::UpdateConsumerOffset),
            34 => Some(RequestCode::HeartBeat),
            35 => Some(RequestCode::UnregisterClient),
            37 => Some(RequestCode::EndTransaction),
            38 => Some(RequestCode::GetConsumerListByGroup),
            39 => Some(RequestCode::CheckTransactionState),
            40 => Some(RequestCode::NotifyConsumerIdsChanged),
            100 => Some(RequestCode::PutKvConfig),
            101 => Some(RequestCode::GetKvConfig),
            102 => Some(RequestCode::DeleteKvConfig),
            103 => Some(RequestCode::RegisterBroker),
            104 => Some(RequestCode::UnregisterBroker),
            105 => Some(RequestCode::GetTopicRouteInfo),
            206 => Some(RequestCode::GetAllTopicList),
            216 => Some(RequestCode::DeleteTopicInNamesrv),
            219 => Some(RequestCode::GetKvListByNamespace),
            220 => Some(RequestCode::ResetConsumerClientOffset),
            221 => Some(RequestCode::GetConsumerStatusFromClient),
            224 => Some(RequestCode::GetTopicsByCluster),
            322 => Some(RequestCode::QueryDataVersion),
            _ => None,
        }
    }
}

/// Java: org.apache.rocketmq.remoting.protocol.ResponseCode（节选核心码，
/// 数值已对齐 4.9.2 原文逐一核实）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseCode {
    Success = 0,
    SystemError = 1,
    SystemBusy = 2,
    /// Java: REQUEST_CODE_NOT_SUPPORTED —— 无 processor 时的兜底响应码
    ///（SYSTEM_ERROR 仅用于处理器异常路径，SYSTEM_BUSY 用于过载）
    RequestCodeNotSupported = 3,
    FlushDiskTimeout = 10,
    SlaveNotAvailable = 11,
    MessageIllegal = 13,
    /// Java: `ResponseCode#SERVICE_NOT_AVAILABLE` = 14
    ///（`EndTransactionProcessor#sendFinalMessage` 的 putMessage 映射出口）
    ServiceNotAvailable = 14,
    TopicNotExist = 17,
    /// Java: NO_PERMISSION —— isNotAllowedSendTopic 拒发
    NoPermission = 16,
    TopicExistAlready = 18,
    /// Java: PULL_NOT_FOUND —— broker 队列中无新消息 → PullStatus.NO_NEW_MSG
    PullNotFound = 19,
    /// Java: PULL_RETRY_IMMEDIATELY —— 无匹配消息 → PullStatus.NO_MATCHED_MSG
    PullRetryImmediately = 20,
    /// Java: PULL_OFFSET_MOVED —— offset 非法 → PullStatus.OFFSET_ILLEGAL
    PullOffsetMoved = 21,
    SubscriptionNotExist = 24,
    /// Java: QUERY_NOT_FOUND —— QUERY_CONSUMER_OFFSET 无记录
    QueryNotFound = 22,
    NoMessage = 208,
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
    /// Java: serializeTypeCurrentRPC —— 本命令实际采用的头序列化分支。
    ///
    /// 构造时取进程级 `serializeTypeConfigInThisServer`
    /// （Java 字段初值 `= serializeTypeConfigInThisServer`）；
    /// 写出分支（`headerEncode`）与 mark 首字节均以它为准；
    /// 解码侧由帧类型回填（`headerDecode` 后 `setSerializeTypeCurrentRPC(type)`）。
    pub serialize_type_current_rpc: SerializeType,
}

impl RemotingCommand {
    pub fn create_request(code: RequestCode) -> Self {
        let mut cmd = Self {
            code: code as i32,
            language: LanguageCode::Java,
            version: 0,
            opaque: next_opaque(),
            flag: 0,
            remark: None,
            ext_fields: HashMap::new(),
            body: None,
            // Java: serializeTypeCurrentRPC 字段初值 = serializeTypeConfigInThisServer
            serialize_type_current_rpc: serialize_type_config_in_this_server(),
        };
        // Java: createRequestCommand 内部 setCmdVersion(cmd)
        set_cmd_version(&mut cmd);
        cmd
    }

    pub fn create_response(code: ResponseCode, opaque: i64) -> Self {
        let mut cmd = Self {
            code: code as i32,
            language: LanguageCode::Java,
            version: 0,
            opaque,
            flag: 1, // bit0=1 → response
            remark: None,
            ext_fields: HashMap::new(),
            body: None,
            // Java: serializeTypeCurrentRPC 字段初值 = serializeTypeConfigInThisServer
            serialize_type_current_rpc: serialize_type_config_in_this_server(),
        };
        // Java: createResponseCommand 内部 setCmdVersion(cmd)
        set_cmd_version(&mut cmd);
        cmd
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

/// Java: RemotingCommand 的静态 AtomicInteger requestId
fn next_opaque() -> i64 {
    use std::sync::atomic::{AtomicI64, Ordering};
    static SEQ: AtomicI64 = AtomicI64::new(0);
    SEQ.fetch_add(1, Ordering::SeqCst)
}

// ---------------------------------------------------------------------------
// 进程级序列化配置 + 版本戳 —— 对齐 RemotingCommand 静态区
// ---------------------------------------------------------------------------

/// Java: RemotingCommand#SERIALIZE_TYPE_PROPERTY = "rocketmq.serialize.type"
///（JVM 系统属性键；Rust 无 sysprop，按同优先级读同名环境变量）。
pub const SERIALIZE_TYPE_PROPERTY: &str = "rocketmq.serialize.type";
/// Java: RemotingCommand#SERIALIZE_TYPE_ENV = "ROCKETMQ_SERIALIZE_TYPE"
///（环境变量；优先级低于上面的系统属性键）。
pub const SERIALIZE_TYPE_ENV: &str = "ROCKETMQ_SERIALIZE_TYPE";
/// Java: RemotingCommand#REMOTING_VERSION_KEY = "rocketmq.remoting.version"。
///
/// 注意 Java 此处是**纯系统属性、无环境变量回退**
/// （`System.getProperty(REMOTING_VERSION_KEY)` 单参调用）；
/// Rust 侧映射为同名环境变量（点分名需经 `env` 命令设置）。
pub const REMOTING_VERSION_KEY: &str = "rocketmq.remoting.version";

/// Java: `private static volatile int configVersion = -1`
///（`setCmdVersion` 的缓存：≥0 命中；-1 表示尚未从系统属性读到版本）。
static CONFIG_VERSION: AtomicI32 = AtomicI32::new(-1);

/// Java static 块判定内核（可测）：sysprop/env 取值的处理。
///
/// - `None` / 空白 → `Ok(None)`（= 保持 JSON 默认；Java `isBlank` 分支）；
/// - 合法名 → `Ok(Some(..))`；
/// - 非法名 → `Err`（调用方 panic，措辞对齐 Java
///   `throw new RuntimeException("parser specified protocol error. protocol=" + protocol, e)`）。
///
/// Java `SerializeType.valueOf` 大小写敏感、不 trim，此处同（仅空白性用
/// trim 后判空，取值本身按原样匹配）。
fn parse_serialize_type_config(raw: Option<&str>) -> Result<Option<SerializeType>, String> {
    match raw {
        None => Ok(None),
        Some(s) if s.trim().is_empty() => Ok(None),
        Some(s) => SerializeType::from_name(s)
            .map(Some)
            .ok_or_else(|| format!("parser specified protocol error. protocol={}", s)),
    }
}

/// Java: `private static SerializeType serializeTypeConfigInThisServer = SerializeType.JSON`
/// + static 块。
///
/// 读取优先级与 Java 同（`System.getProperty(SERIALIZE_TYPE_PROPERTY,
/// System.getenv(SERIALIZE_TYPE_ENV))`）：点分键环境变量优先，
/// 其次 `ROCKETMQ_SERIALIZE_TYPE`；缺失/空白保持 JSON；非法值 panic
///（对齐 Java static 块的 RuntimeException —— 类加载期直接失败）。
fn serialize_type_config_in_this_server() -> SerializeType {
    static CELL: OnceLock<SerializeType> = OnceLock::new();
    *CELL.get_or_init(|| {
        // Rust 无 sysprop：按 Java 优先级依次读同名环境变量。
        let raw = match std::env::var(SERIALIZE_TYPE_PROPERTY).ok() {
            Some(v) => Some(v),
            None => std::env::var(SERIALIZE_TYPE_ENV).ok(),
        };
        parse_serialize_type_config(raw.as_deref())
            .unwrap_or_else(|msg| panic!("{}", msg))
            .unwrap_or(SerializeType::Json)
    })
}

/// Java: `private static void setCmdVersion(RemotingCommand cmd)` —— 仅双向
/// 构造入口调用（`createRequestCommand` / `createResponseCommand`）。
///
/// `configVersion >= 0` 直接复用；否则读 `rocketmq.remoting.version`
///（Rust 映射见 `REMOTING_VERSION_KEY`）：缺失 → version 保持字段初值；
/// 存在 → `Integer.parseInt`（非法抛 NumberFormatException，此处 panic，
/// 措辞 `For input string: "..."` 与 Java 同）并回填缓存。
///
/// 精度：Java version 为 int；Rust 字段为 i16（二进制头本就只写 short，
/// 见 `encode`），此处 `as` 截断与该既有窄化一致。
fn set_cmd_version(cmd: &mut RemotingCommand) {
    let cached = CONFIG_VERSION.load(Ordering::SeqCst);
    if cached >= 0 {
        cmd.version = cached as i16;
        return;
    }
    if let Ok(v) = std::env::var(REMOTING_VERSION_KEY) {
        let value: i32 = v
            .parse()
            .unwrap_or_else(|_| panic!("For input string: \"{}\"", v));
        cmd.version = value as i16;
        CONFIG_VERSION.store(value, Ordering::SeqCst);
    }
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
        // 与 org.apache.rocketmq.remoting.protocol.RequestCode 4.9.2 数值逐一核对
        assert_eq!(RequestCode::SendMessage as i32, 10);
        assert_eq!(RequestCode::PullMessage as i32, 11);
        assert_eq!(RequestCode::HeartBeat as i32, 34, "Java 原文 HEART_BEAT=34（旧值 26 是偏差）");
        assert_eq!(RequestCode::RegisterBroker as i32, 103);
        assert_eq!(RequestCode::UnregisterBroker as i32, 104);
        assert_eq!(RequestCode::GetTopicRouteInfo as i32, 105);
        assert_eq!(ResponseCode::Success as i32, 0);
        assert_eq!(ResponseCode::TopicNotExist as i32, 17);
        assert_eq!(ResponseCode::NoMessage as i32, 208, "Java 原文 NO_MESSAGE=208（旧值 19 是偏差）");
        assert_eq!(ResponseCode::MessageIllegal as i32, 13, "Java 原文 MESSAGE_ILLEGAL=13（旧值 12 是偏差）");
        assert_eq!(ResponseCode::ServiceNotAvailable as i32, 14);
        assert_eq!(RequestCode::EndTransaction as i32, 37, "Java 原文 END_TRANSACTION=37");
        assert_eq!(RequestCode::CheckTransactionState as i32, 39);
        assert_eq!(RequestCode::from_i32(37), Some(RequestCode::EndTransaction));
        assert_eq!(RequestCode::from_i32(39), Some(RequestCode::CheckTransactionState));
        // Java: NOTIFY_CONSUMER_IDS_CHANGED=40（client 40 分支）；
        // RESET_CONSUMER_CLIENT_OFFSET=220（client reset 分支；27 是
        // TRIGGER_DELETE_FILES，与 client 无关）；
        // GET_CONSUMER_STATUS_FROM_CLIENT=221（38 是 GET_CONSUMER_LIST_BY_GROUP）。
        assert_eq!(RequestCode::NotifyConsumerIdsChanged as i32, 40);
        assert_eq!(RequestCode::ResetConsumerClientOffset as i32, 220);
        assert_eq!(RequestCode::GetConsumerStatusFromClient as i32, 221);
        assert_eq!(
            RequestCode::from_i32(40),
            Some(RequestCode::NotifyConsumerIdsChanged)
        );
        assert_eq!(
            RequestCode::from_i32(220),
            Some(RequestCode::ResetConsumerClientOffset)
        );
        assert_eq!(
            RequestCode::from_i32(221),
            Some(RequestCode::GetConsumerStatusFromClient)
        );
        // Java: PUT_KV_CONFIG=100, GET_KV_CONFIG=101, DELETE_KV_CONFIG=102,
        // GET_KVLIST_BY_NAMESPACE=219（namesrv KVConfig 子系统）
        assert_eq!(RequestCode::PutKvConfig as i32, 100);
        assert_eq!(RequestCode::GetKvConfig as i32, 101);
        assert_eq!(RequestCode::DeleteKvConfig as i32, 102);
        assert_eq!(RequestCode::GetKvListByNamespace as i32, 219);
        assert_eq!(RequestCode::from_i32(100), Some(RequestCode::PutKvConfig));
        assert_eq!(RequestCode::from_i32(101), Some(RequestCode::GetKvConfig));
        assert_eq!(RequestCode::from_i32(102), Some(RequestCode::DeleteKvConfig));
        assert_eq!(RequestCode::from_i32(219), Some(RequestCode::GetKvListByNamespace));
        // RemotingSysResponseCode 4.9.2: SUCCESS=0, SYSTEM_ERROR=1, SYSTEM_BUSY=2,
        // REQUEST_CODE_NOT_SUPPORTED=3；RequestCode 4.9.2: END_TRANSACTION=37,
        // CHECK_TRANSACTION_STATE=39（均为事务链路码，数值逐一核对原文）
        assert_eq!(ResponseCode::SystemError as i32, 1);
        assert_eq!(ResponseCode::SystemBusy as i32, 2);
        assert_eq!(
            ResponseCode::RequestCodeNotSupported as i32,
            3,
            "无 processor 兜底必须是 REQUEST_CODE_NOT_SUPPORTED(3)，非 SYSTEM_ERROR(1)"
        );
    }

    /// Java: LanguageCode 4.9.2 全 12 码；valueOf 未知码返回 null。
    /// Rust 侧 Unknown(原字节) 必须原样透传 —— 9(GO) 再编码不得变成 1(CPP)。
    #[test]
    fn language_codes_match_java_values() {
        let all = [
            (LanguageCode::Java, 0u8),
            (LanguageCode::Cpp, 1),
            (LanguageCode::DotNet, 2),
            (LanguageCode::Python, 3),
            (LanguageCode::Delphi, 4),
            (LanguageCode::Erlang, 5),
            (LanguageCode::Ruby, 6),
            (LanguageCode::Other, 7),
            (LanguageCode::Http, 8),
            (LanguageCode::Go, 9),
            (LanguageCode::Php, 10),
            (LanguageCode::Oms, 11),
        ];
        for (code, b) in all {
            assert_eq!(code.to_byte(), b, "LanguageCode 字节值对齐 Java");
            assert_eq!(LanguageCode::from_byte(b), code, "from_byte/to_byte 互逆");
        }
        // 未知码：Java valueOf → null；Rust 保留原始字节
        assert_eq!(LanguageCode::from_byte(9), LanguageCode::Go, "9 是 GO 而非折叠值");
        assert_eq!(LanguageCode::from_byte(200).to_byte(), 200, "未知语言字节必须原样透传");
        assert_ne!(
            LanguageCode::from_byte(9).to_byte(),
            LanguageCode::Cpp.to_byte(),
            "GO(9) 再编码不得错标为 CPP(1)"
        );
    }

    /// Java static 块判定内核（`parse_serialize_type_config`）：
    /// None/空白 → 保持 JSON 默认；合法名大小写敏感；非法名 Err
    ///（调用方 panic，措辞对齐 Java RuntimeException）。
    #[test]
    fn serialize_type_config_parse() {
        assert_eq!(parse_serialize_type_config(None), Ok(None));
        assert_eq!(parse_serialize_type_config(Some("")), Ok(None));
        assert_eq!(parse_serialize_type_config(Some("   ")), Ok(None));
        assert_eq!(
            parse_serialize_type_config(Some("JSON")),
            Ok(Some(SerializeType::Json))
        );
        assert_eq!(
            parse_serialize_type_config(Some("ROCKETMQ")),
            Ok(Some(SerializeType::RocketMq))
        );
        // Java SerializeType.valueOf 大小写敏感
        assert!(
            parse_serialize_type_config(Some("json")).is_err(),
            "小写 json 须拒（Java valueOf 大小写敏感）"
        );
        let err = parse_serialize_type_config(Some("FOO")).unwrap_err();
        assert_eq!(err, "parser specified protocol error. protocol=FOO");
    }

    /// Java: `createRequestCommand` 出厂即带进程 serializeType
    ///（默认 JSON）与 version 初值 0（无 `rocketmq.remoting.version` 时）。
    ///
    /// 进程环境读写（edition 2024 下 unsafe）：本仓库测试套件恒以
    /// `--test-threads=1` 串行执行，此处读写前后复位，无数据竞争。
    #[test]
    fn create_request_defaults() {
        // 防御性复位：本文件其它测试会写该进程级状态（单线程套件内串行，
        // 此处显式复位使本用例与执行顺序无关）。
        CONFIG_VERSION.store(-1, Ordering::SeqCst);
        // SAFETY: 单线程测试，无并发 env 访问。
        unsafe { std::env::remove_var(REMOTING_VERSION_KEY) };
        let req = RemotingCommand::create_request(RequestCode::SendMessage);
        assert_eq!(req.serialize_type_current_rpc, SerializeType::Json);
        assert_eq!(req.version, 0, "无版本属性时 version 保持字段初值 0");
        let resp = RemotingCommand::create_response(ResponseCode::Success, req.opaque);
        assert_eq!(resp.serialize_type_current_rpc, SerializeType::Json);
        assert_eq!(resp.version, 0, "createResponseCommand 同样走 setCmdVersion");
    }

    /// Java: `setCmdVersion` —— 属性存在则 stamp + 缓存；非法值 panic
    ///（对齐 NumberFormatException 上浮）；缺失则保持初值。
    #[test]
    fn set_cmd_version_stamps_and_caches() {
        CONFIG_VERSION.store(-1, Ordering::SeqCst);
        // SAFETY: 单线程测试，无并发 env 访问。
        unsafe { std::env::set_var(REMOTING_VERSION_KEY, "320") };
        let cmd = RemotingCommand::create_request(RequestCode::HeartBeat);
        assert_eq!(cmd.version, 320);
        assert_eq!(CONFIG_VERSION.load(Ordering::SeqCst), 320);
        // 缓存命中：删掉属性后新命令仍取缓存值（Java configVersion>=0 分支）
        // SAFETY: 单线程测试，无并发 env 访问。
        unsafe { std::env::remove_var(REMOTING_VERSION_KEY) };
        let cmd2 = RemotingCommand::create_request(RequestCode::HeartBeat);
        assert_eq!(cmd2.version, 320, "configVersion 缓存命中须复用");
        // 复位：缺失属性 → 保持字段初值
        CONFIG_VERSION.store(-1, Ordering::SeqCst);
        // SAFETY: 单线程测试，无并发 env 访问。
        unsafe { std::env::remove_var(REMOTING_VERSION_KEY) };
        let cmd3 = RemotingCommand::create_request(RequestCode::HeartBeat);
        assert_eq!(cmd3.version, 0);
    }

    /// Java: `Integer.parseInt` 非法输入抛 NumberFormatException ——
    /// 此处 panic，措辞与 Java 同（`For input string: "..."`）。
    /// 用 catch_unwind 自清进程状态（env + 缓存），不污染同进程其它测试。
    #[test]
    fn set_cmd_version_invalid_panics() {
        CONFIG_VERSION.store(-1, Ordering::SeqCst);
        // SAFETY: 单线程测试，无并发 env 访问。
        unsafe { std::env::set_var(REMOTING_VERSION_KEY, "not-a-version") };
        let r =
            std::panic::catch_unwind(|| RemotingCommand::create_request(RequestCode::HeartBeat));
        CONFIG_VERSION.store(-1, Ordering::SeqCst);
        // SAFETY: 单线程测试，无并发 env 访问。
        unsafe { std::env::remove_var(REMOTING_VERSION_KEY) };
        let payload = r.expect_err("非法版本须 panic（Java NumberFormatException 上浮）");
        let msg = payload.downcast_ref::<String>().expect("panic 载荷须为 String");
        assert!(
            msg.contains("For input string: \"not-a-version\""),
            "panic 措辞须对齐 Java NumberFormatException，得: {}",
            msg
        );
    }
}
