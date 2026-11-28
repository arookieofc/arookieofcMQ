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

/// Java: org.apache.rocketmq.common.protocol.RequestCode（4.9.2 全表，
/// RequestCode.java 22-192 行数值逐一核对；Java 原文缺号 16/18-20/24 等
/// 即无定义，`from_i32` 对这些缺号同样返回 `None`）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestCode {
    /// Java: RequestCode.java:22 SEND_MESSAGE = 10（producer 发普通消息）
    SendMessage = 10,
    /// Java: RequestCode.java:24 PULL_MESSAGE = 11（consumer 拉取）
    PullMessage = 11,
    /// Java: RequestCode.java:26 QUERY_MESSAGE = 12（按 key 查询消息）
    QueryMessage = 12,
    /// Java: RequestCode.java:27 QUERY_BROKER_OFFSET = 13（查 broker 位点）
    QueryBrokerOffset = 13,
    /// Java: RequestCode.java:28 QUERY_CONSUMER_OFFSET = 14（ConsumerManageProcessor 分支）
    QueryConsumerOffset = 14,
    /// Java: RequestCode.java:29 UPDATE_CONSUMER_OFFSET = 15（consumer 位点提交）
    UpdateConsumerOffset = 15,
    /// Java: RequestCode.java:30 UPDATE_AND_CREATE_TOPIC = 17（建/改 topic）
    UpdateAndCreateTopic = 17,
    /// Java: RequestCode.java:31 GET_ALL_TOPIC_CONFIG = 21（拉全量 topic 配置）
    GetAllTopicConfig = 21,
    /// Java: RequestCode.java:32 GET_TOPIC_CONFIG_LIST = 22（topic 配置列表）
    GetTopicConfigList = 22,
    /// Java: RequestCode.java:34 GET_TOPIC_NAME_LIST = 23（topic 名列表）
    GetTopicNameList = 23,
    /// Java: RequestCode.java:36 UPDATE_BROKER_CONFIG = 25（改 broker 配置）
    UpdateBrokerConfig = 25,
    /// Java: RequestCode.java:38 GET_BROKER_CONFIG = 26（查 broker 配置）
    GetBrokerConfig = 26,
    /// Java: RequestCode.java:40 TRIGGER_DELETE_FILES = 27（broker 本地删文件；
    /// 注意与 220 client 侧 reset 分支无关）
    TriggerDeleteFiles = 27,
    /// Java: RequestCode.java:42 GET_BROKER_RUNTIME_INFO = 28（broker 运行时信息）
    GetBrokerRuntimeInfo = 28,
    /// Java: RequestCode.java:43 SEARCH_OFFSET_BY_TIMESTAMP = 29（按时间戳查位点）
    SearchOffsetByTimestamp = 29,
    /// Java: RequestCode.java:44 GET_MAX_OFFSET = 30（最大位点）
    GetMaxOffset = 30,
    /// Java: RequestCode.java:45 GET_MIN_OFFSET = 31（最小位点）
    GetMinOffset = 31,
    /// Java: RequestCode.java:47 GET_EARLIEST_MSG_STORETIME = 32（最早消息存储时间）
    GetEarliestMsgStoretime = 32,
    /// Java: RequestCode.java:49 VIEW_MESSAGE_BY_ID = 33（按 id 查消息）
    ViewMessageById = 33,
    /// Java: RequestCode.java:51 HEART_BEAT = 34（心跳）
    HeartBeat = 34,
    /// Java: RequestCode.java:53 UNREGISTER_CLIENT = 35（client 注销）
    UnregisterClient = 35,
    /// Java: RequestCode.java:55 CONSUMER_SEND_MSG_BACK = 36（消费失败回发）
    ConsumerSendMsgBack = 36,
    /// Java: RequestCode.java:57 END_TRANSACTION = 37（producer 提交/回滚半消息）
    EndTransaction = 37,
    /// Java: RequestCode.java:58 GET_CONSUMER_LIST_BY_GROUP = 38（按组查 consumer 列表）
    GetConsumerListByGroup = 38,
    /// Java: RequestCode.java:60 CHECK_TRANSACTION_STATE = 39（broker → producer 回查方向）
    CheckTransactionState = 39,
    /// Java: RequestCode.java:62 NOTIFY_CONSUMER_IDS_CHANGED = 40
    /// （broker → client，consumer 组 membership 变更，触发立即 rebalance；
    /// 对齐 `ClientRemotingProcessor#notifyConsumerIdsChanged`）
    NotifyConsumerIdsChanged = 40,
    /// Java: RequestCode.java:64 LOCK_BATCH_MQ = 41（批量锁队列）
    LockBatchMq = 41,
    /// Java: RequestCode.java:66 UNLOCK_BATCH_MQ = 42（批量解锁队列）
    UnlockBatchMq = 42,
    /// Java: RequestCode.java:67 GET_ALL_CONSUMER_OFFSET = 43（全量 consumer 位点）
    GetAllConsumerOffset = 43,
    /// Java: RequestCode.java:69 GET_ALL_DELAY_OFFSET = 45（延迟队列位点）
    GetAllDelayOffset = 45,
    /// Java: RequestCode.java:71 CHECK_CLIENT_CONFIG = 46（校验 client 配置）
    CheckClientConfig = 46,
    /// Java: RequestCode.java:73 UPDATE_AND_CREATE_ACL_CONFIG = 50（建/改 ACL 配置）
    UpdateAndCreateAclConfig = 50,
    /// Java: RequestCode.java:75 DELETE_ACL_CONFIG = 51（删 ACL 配置）
    DeleteAclConfig = 51,
    /// Java: RequestCode.java:77 GET_BROKER_CLUSTER_ACL_INFO = 52（集群 ACL 信息）
    GetBrokerClusterAclInfo = 52,
    /// Java: RequestCode.java:79 UPDATE_GLOBAL_WHITE_ADDRS_CONFIG = 53
    /// （全局白名单；Java 原文字面即 `ADDRS`）
    UpdateGlobalWhiteAddrsConfig = 53,
    /// Java: RequestCode.java:81 GET_BROKER_CLUSTER_ACL_CONFIG = 54（集群 ACL 配置）
    GetBrokerClusterAclConfig = 54,
    /// Java: RequestCode.java:83 PUT_KV_CONFIG = 100（namesrv KV 配置写）
    PutKvConfig = 100,
    /// Java: RequestCode.java:85 GET_KV_CONFIG = 101（namesrv KV 配置读）
    GetKvConfig = 101,
    /// Java: RequestCode.java:87 DELETE_KV_CONFIG = 102（namesrv KV 配置删）
    DeleteKvConfig = 102,
    /// Java: RequestCode.java:89 REGISTER_BROKER = 103（broker 注册）
    RegisterBroker = 103,
    /// Java: RequestCode.java:91 UNREGISTER_BROKER = 104（broker 注销）
    UnregisterBroker = 104,
    /// Java: RequestCode.java:92 GET_ROUTEINFO_BY_TOPIC = 105（按 topic 查路由；
    /// Rust 沿用既有变体名 `GetTopicRouteInfo`，数值对齐 105）
    GetTopicRouteInfo = 105,
    /// Java: RequestCode.java:94 GET_BROKER_CLUSTER_INFO = 106（集群信息）
    GetBrokerClusterInfo = 106,
    /// Java: RequestCode.java:95 UPDATE_AND_CREATE_SUBSCRIPTIONGROUP = 200（建/改订阅组）
    UpdateAndCreateSubscriptionGroup = 200,
    /// Java: RequestCode.java:96 GET_ALL_SUBSCRIPTIONGROUP_CONFIG = 201（全量订阅组配置）
    GetAllSubscriptionGroupConfig = 201,
    /// Java: RequestCode.java:97 GET_TOPIC_STATS_INFO = 202（topic 统计信息）
    GetTopicStatsInfo = 202,
    /// Java: RequestCode.java:98 GET_CONSUMER_CONNECTION_LIST = 203（consumer 连接列表）
    GetConsumerConnectionList = 203,
    /// Java: RequestCode.java:99 GET_PRODUCER_CONNECTION_LIST = 204（producer 连接列表）
    GetProducerConnectionList = 204,
    /// Java: RequestCode.java:100 WIPE_WRITE_PERM_OF_BROKER = 205（摘 broker 写权限）
    WipeWritePermOfBroker = 205,
    /// Java: RequestCode.java:102 GET_ALL_TOPIC_LIST_FROM_NAMESERVER = 206
    /// （Rust 沿用既有变体名 `GetAllTopicList`，数值对齐 206）
    GetAllTopicList = 206,
    /// Java: RequestCode.java:104 DELETE_SUBSCRIPTIONGROUP = 207（删订阅组）
    DeleteSubscriptionGroup = 207,
    /// Java: RequestCode.java:105 GET_CONSUME_STATS = 208（消费统计）
    GetConsumeStats = 208,
    /// Java: RequestCode.java:107 SUSPEND_CONSUMER = 209（暂停消费）
    SuspendConsumer = 209,
    /// Java: RequestCode.java:109 RESUME_CONSUMER = 210（恢复消费）
    ResumeConsumer = 210,
    /// Java: RequestCode.java:110 RESET_CONSUMER_OFFSET_IN_CONSUMER = 211（client 侧重置位点）
    ResetConsumerOffsetInConsumer = 211,
    /// Java: RequestCode.java:111 RESET_CONSUMER_OFFSET_IN_BROKER = 212（broker 侧重置位点）
    /// —— reserved/unhandled：上游 `AdminBrokerProcessor`（4.9.2 tag 与 master）
    /// 均无该码 `case`，参考快照内其它处理器亦无消费（仅 `RequestCode` 定义，
    /// 212 出处唯一）；故此处保留数值、不建分发臂（Wave B6 核实）。
    ResetConsumerOffsetInBroker = 212,
    /// Java: RequestCode.java:113 ADJUST_CONSUMER_THREAD_POOL = 213（调 consumer 线程池）
    AdjustConsumerThreadPool = 213,
    /// Java: RequestCode.java:115 WHO_CONSUME_THE_MESSAGE = 214（查消息被谁消费）
    WhoConsumeTheMessage = 214,
    /// Java: RequestCode.java:117 DELETE_TOPIC_IN_BROKER = 215（broker 侧删 topic）
    DeleteTopicInBroker = 215,
    /// Java: RequestCode.java:119 DELETE_TOPIC_IN_NAMESRV = 216（namesrv 侧删 topic 路由）
    DeleteTopicInNamesrv = 216,
    /// Java: RequestCode.java:120 GET_KVLIST_BY_NAMESPACE = 219（按 namespace 拉 KV 表）
    GetKvListByNamespace = 219,
    /// Java: RequestCode.java:122 RESET_CONSUMER_CLIENT_OFFSET = 220
    /// （broker → client，`ClientRemotingProcessor#resetOffset`；
    /// 注意：220 才是 client 侧 reset 分支码。27 = TRIGGER_DELETE_FILES
    /// 是 broker 本地删文件码，与 client reset 无关）
    ResetConsumerClientOffset = 220,
    /// Java: RequestCode.java:124 GET_CONSUMER_STATUS_FROM_CLIENT = 221
    /// （broker → client 已废弃的 `getConsumeStatus` 分支；
    /// 注意：38 = GET_CONSUMER_LIST_BY_GROUP，与本码无关）
    GetConsumerStatusFromClient = 221,
    /// Java: RequestCode.java:126 INVOKE_BROKER_TO_RESET_OFFSET = 222（namesrv 令 broker 重置位点）
    InvokeBrokerToResetOffset = 222,
    /// Java: RequestCode.java:128 INVOKE_BROKER_TO_GET_CONSUMER_STATUS = 223
    /// （namesrv 令 broker 查 consumer 状态；任务文本简写为
    /// `INVOKE_BROKER_TO_GET_STATUS`，以 Java 原文全名为准）
    InvokeBrokerToGetConsumerStatus = 223,
    /// Java: RequestCode.java:132 GET_TOPICS_BY_CLUSTER = 224（按集群查 topic 列表）
    GetTopicsByCluster = 224,
    /// Java: RequestCode.java:130 QUERY_TOPIC_CONSUME_BY_WHO = 300（查 topic 被谁消费）
    QueryTopicConsumeByWho = 300,
    /// Java: RequestCode.java:134 REGISTER_FILTER_SERVER = 301（filter server 注册）
    RegisterFilterServer = 301,
    /// Java: RequestCode.java:135 REGISTER_MESSAGE_FILTER_CLASS = 302（注册消息过滤类）
    RegisterMessageFilterClass = 302,
    /// Java: RequestCode.java:137 QUERY_CONSUME_TIME_SPAN = 303（消费时间跨度）
    QueryConsumeTimeSpan = 303,
    /// Java: RequestCode.java:139 GET_SYSTEM_TOPIC_LIST_FROM_NS = 304（namesrv 系统 topic 列表）
    GetSystemTopicListFromNs = 304,
    /// Java: RequestCode.java:140 GET_SYSTEM_TOPIC_LIST_FROM_BROKER = 305（broker 系统 topic 列表）
    GetSystemTopicListFromBroker = 305,
    /// Java: RequestCode.java:142 CLEAN_EXPIRED_CONSUMEQUEUE = 306（清过期 consumequeue）
    CleanExpiredConsumeQueue = 306,
    /// Java: RequestCode.java:144 GET_CONSUMER_RUNNING_INFO = 307（consumer 运行信息）
    GetConsumerRunningInfo = 307,
    /// Java: RequestCode.java:146 QUERY_CORRECTION_OFFSET = 308（校正位点查询）
    QueryCorrectionOffset = 308,
    /// Java: RequestCode.java:147 CONSUME_MESSAGE_DIRECTLY = 309（直接消费消息）
    ConsumeMessageDirectly = 309,
    /// Java: RequestCode.java:149 SEND_MESSAGE_V2 = 310（发送消息 v2）
    SendMessageV2 = 310,
    /// Java: RequestCode.java:151 GET_UNIT_TOPIC_LIST = 311（单元化 topic 列表）
    GetUnitTopicList = 311,
    /// Java: RequestCode.java:153 GET_HAS_UNIT_SUB_TOPIC_LIST = 312（有单元化订阅的 topic 列表）
    GetHasUnitSubTopicList = 312,
    /// Java: RequestCode.java:155 GET_HAS_UNIT_SUB_UNUNIT_TOPIC_LIST = 313
    GetHasUnitSubUnunitTopicList = 313,
    /// Java: RequestCode.java:157 CLONE_GROUP_OFFSET = 314（克隆组位点）
    CloneGroupOffset = 314,
    /// Java: RequestCode.java:159 VIEW_BROKER_STATS_DATA = 315（broker 统计数据）
    ViewBrokerStatsData = 315,
    /// Java: RequestCode.java:161 CLEAN_UNUSED_TOPIC = 316（清无用 topic）
    CleanUnusedTopic = 316,
    /// Java: RequestCode.java:163 GET_BROKER_CONSUME_STATS = 317（broker 消费统计）
    GetBrokerConsumeStats = 317,
    /// Java: RequestCode.java:168 UPDATE_NAMESRV_CONFIG = 318（改 namesrv 配置）
    UpdateNamesrvConfig = 318,
    /// Java: RequestCode.java:173 GET_NAMESRV_CONFIG = 319（查 namesrv 配置）
    GetNamesrvConfig = 319,
    /// Java: RequestCode.java:175 SEND_BATCH_MESSAGE = 320（批量发消息）
    SendBatchMessage = 320,
    /// Java: RequestCode.java:177 QUERY_CONSUME_QUEUE = 321（查 consumequeue）
    QueryConsumeQueue = 321,
    /// Java: RequestCode.java:179 QUERY_DATA_VERSION = 322（broker 探询 namesrv 侧版本）
    QueryDataVersion = 322,
    /// Java: RequestCode.java:184 RESUME_CHECK_HALF_MESSAGE = 323（恢复半消息回查）
    ResumeCheckHalfMessage = 323,
    /// Java: RequestCode.java:186 SEND_REPLY_MESSAGE = 324（发回执消息）
    SendReplyMessage = 324,
    /// Java: RequestCode.java:188 SEND_REPLY_MESSAGE_V2 = 325（发回执消息 v2）
    SendReplyMessageV2 = 325,
    /// Java: RequestCode.java:190 PUSH_REPLY_MESSAGE_TO_CLIENT = 326（回执消息推 client）
    PushReplyMessageToClient = 326,
    /// Java: RequestCode.java:192 ADD_WRITE_PERM_OF_BROKER = 327（加 broker 写权限）
    AddWritePermOfBroker = 327,
}

impl RequestCode {
    /// Java: 各码数值见 RequestCode.java 22-192 行；Java 原文缺号（16/18-20/24 等）
    /// 无定义，此处同样返回 `None`
    pub fn from_i32(v: i32) -> Option<Self> {
        match v {
            10 => Some(RequestCode::SendMessage),
            11 => Some(RequestCode::PullMessage),
            12 => Some(RequestCode::QueryMessage),
            13 => Some(RequestCode::QueryBrokerOffset),
            14 => Some(RequestCode::QueryConsumerOffset),
            15 => Some(RequestCode::UpdateConsumerOffset),
            17 => Some(RequestCode::UpdateAndCreateTopic),
            21 => Some(RequestCode::GetAllTopicConfig),
            22 => Some(RequestCode::GetTopicConfigList),
            23 => Some(RequestCode::GetTopicNameList),
            25 => Some(RequestCode::UpdateBrokerConfig),
            26 => Some(RequestCode::GetBrokerConfig),
            27 => Some(RequestCode::TriggerDeleteFiles),
            28 => Some(RequestCode::GetBrokerRuntimeInfo),
            29 => Some(RequestCode::SearchOffsetByTimestamp),
            30 => Some(RequestCode::GetMaxOffset),
            31 => Some(RequestCode::GetMinOffset),
            32 => Some(RequestCode::GetEarliestMsgStoretime),
            33 => Some(RequestCode::ViewMessageById),
            34 => Some(RequestCode::HeartBeat),
            35 => Some(RequestCode::UnregisterClient),
            36 => Some(RequestCode::ConsumerSendMsgBack),
            37 => Some(RequestCode::EndTransaction),
            38 => Some(RequestCode::GetConsumerListByGroup),
            39 => Some(RequestCode::CheckTransactionState),
            40 => Some(RequestCode::NotifyConsumerIdsChanged),
            41 => Some(RequestCode::LockBatchMq),
            42 => Some(RequestCode::UnlockBatchMq),
            43 => Some(RequestCode::GetAllConsumerOffset),
            45 => Some(RequestCode::GetAllDelayOffset),
            46 => Some(RequestCode::CheckClientConfig),
            50 => Some(RequestCode::UpdateAndCreateAclConfig),
            51 => Some(RequestCode::DeleteAclConfig),
            52 => Some(RequestCode::GetBrokerClusterAclInfo),
            53 => Some(RequestCode::UpdateGlobalWhiteAddrsConfig),
            54 => Some(RequestCode::GetBrokerClusterAclConfig),
            100 => Some(RequestCode::PutKvConfig),
            101 => Some(RequestCode::GetKvConfig),
            102 => Some(RequestCode::DeleteKvConfig),
            103 => Some(RequestCode::RegisterBroker),
            104 => Some(RequestCode::UnregisterBroker),
            105 => Some(RequestCode::GetTopicRouteInfo),
            106 => Some(RequestCode::GetBrokerClusterInfo),
            200 => Some(RequestCode::UpdateAndCreateSubscriptionGroup),
            201 => Some(RequestCode::GetAllSubscriptionGroupConfig),
            202 => Some(RequestCode::GetTopicStatsInfo),
            203 => Some(RequestCode::GetConsumerConnectionList),
            204 => Some(RequestCode::GetProducerConnectionList),
            205 => Some(RequestCode::WipeWritePermOfBroker),
            206 => Some(RequestCode::GetAllTopicList),
            207 => Some(RequestCode::DeleteSubscriptionGroup),
            208 => Some(RequestCode::GetConsumeStats),
            209 => Some(RequestCode::SuspendConsumer),
            210 => Some(RequestCode::ResumeConsumer),
            211 => Some(RequestCode::ResetConsumerOffsetInConsumer),
            212 => Some(RequestCode::ResetConsumerOffsetInBroker),
            213 => Some(RequestCode::AdjustConsumerThreadPool),
            214 => Some(RequestCode::WhoConsumeTheMessage),
            215 => Some(RequestCode::DeleteTopicInBroker),
            216 => Some(RequestCode::DeleteTopicInNamesrv),
            219 => Some(RequestCode::GetKvListByNamespace),
            220 => Some(RequestCode::ResetConsumerClientOffset),
            221 => Some(RequestCode::GetConsumerStatusFromClient),
            222 => Some(RequestCode::InvokeBrokerToResetOffset),
            223 => Some(RequestCode::InvokeBrokerToGetConsumerStatus),
            224 => Some(RequestCode::GetTopicsByCluster),
            300 => Some(RequestCode::QueryTopicConsumeByWho),
            301 => Some(RequestCode::RegisterFilterServer),
            302 => Some(RequestCode::RegisterMessageFilterClass),
            303 => Some(RequestCode::QueryConsumeTimeSpan),
            304 => Some(RequestCode::GetSystemTopicListFromNs),
            305 => Some(RequestCode::GetSystemTopicListFromBroker),
            306 => Some(RequestCode::CleanExpiredConsumeQueue),
            307 => Some(RequestCode::GetConsumerRunningInfo),
            308 => Some(RequestCode::QueryCorrectionOffset),
            309 => Some(RequestCode::ConsumeMessageDirectly),
            310 => Some(RequestCode::SendMessageV2),
            311 => Some(RequestCode::GetUnitTopicList),
            312 => Some(RequestCode::GetHasUnitSubTopicList),
            313 => Some(RequestCode::GetHasUnitSubUnunitTopicList),
            314 => Some(RequestCode::CloneGroupOffset),
            315 => Some(RequestCode::ViewBrokerStatsData),
            316 => Some(RequestCode::CleanUnusedTopic),
            317 => Some(RequestCode::GetBrokerConsumeStats),
            318 => Some(RequestCode::UpdateNamesrvConfig),
            319 => Some(RequestCode::GetNamesrvConfig),
            320 => Some(RequestCode::SendBatchMessage),
            321 => Some(RequestCode::QueryConsumeQueue),
            322 => Some(RequestCode::QueryDataVersion),
            323 => Some(RequestCode::ResumeCheckHalfMessage),
            324 => Some(RequestCode::SendReplyMessage),
            325 => Some(RequestCode::SendReplyMessageV2),
            326 => Some(RequestCode::PushReplyMessageToClient),
            327 => Some(RequestCode::AddWritePermOfBroker),
            _ => None,
        }
    }
}

/// Java: org.apache.rocketmq.common.protocol.ResponseCode（4.9.2 全表，
/// ResponseCode.java 24-81 行数值逐一核对）
/// Java `ResponseCode extends RemotingSysResponseCode`（同包 `common.protocol`）：
/// 0-3 码继承自父类
/// （SUCCESS=0 / SYSTEM_ERROR=1 / SYSTEM_BUSY=2 / REQUEST_CODE_NOT_SUPPORTED=3，
/// 父类与子类同包，此处合并为同一枚举）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseCode {
    /// Java: RemotingSysResponseCode.java SUCCESS = 0（父类继承码）
    Success = 0,
    /// Java: RemotingSysResponseCode.java SYSTEM_ERROR = 1（父类继承码；
    /// 仅用于处理器异常路径，无 processor 兜底须用 REQUEST_CODE_NOT_SUPPORTED）
    SystemError = 1,
    /// Java: RemotingSysResponseCode.java SYSTEM_BUSY = 2（父类继承码；过载）
    SystemBusy = 2,
    /// Java: RemotingSysResponseCode.java REQUEST_CODE_NOT_SUPPORTED = 3
    /// （父类继承码；无 processor 时的兜底响应码）
    RequestCodeNotSupported = 3,
    /// Java: RemotingSysResponseCode.java TRANSACTION_FAILED = 4
    /// （父类继承码；事务最终消息写盘失败，`EndTransactionProcessor` 出口）
    TransactionFailed = 4,
    /// Java: ResponseCode.java:24 FLUSH_DISK_TIMEOUT = 10（刷盘超时）
    FlushDiskTimeout = 10,
    /// Java: ResponseCode.java:26 SLAVE_NOT_AVAILABLE = 11（无可用 slave）
    SlaveNotAvailable = 11,
    /// Java: ResponseCode.java:28 FLUSH_SLAVE_TIMEOUT = 12（slave 同步超时）
    FlushSlaveTimeout = 12,
    /// Java: ResponseCode.java:30 MESSAGE_ILLEGAL = 13（消息非法）
    MessageIllegal = 13,
    /// Java: ResponseCode.java:32 SERVICE_NOT_AVAILABLE = 14
    ///（`EndTransactionProcessor#sendFinalMessage` 的 putMessage 映射出口）
    ServiceNotAvailable = 14,
    /// Java: ResponseCode.java:34 VERSION_NOT_SUPPORTED = 15（版本不支持）
    VersionNotSupported = 15,
    /// Java: ResponseCode.java:36 NO_PERMISSION = 16（isNotAllowedSendTopic 拒发）
    NoPermission = 16,
    /// Java: ResponseCode.java:38 TOPIC_NOT_EXIST = 17
    TopicNotExist = 17,
    /// Java: ResponseCode.java:39 TOPIC_EXIST_ALREADY = 18
    TopicExistAlready = 18,
    /// Java: ResponseCode.java:40 PULL_NOT_FOUND = 19
    /// （broker 队列中无新消息 → PullStatus.NO_NEW_MSG）
    PullNotFound = 19,
    /// Java: ResponseCode.java:42 PULL_RETRY_IMMEDIATELY = 20
    /// （无匹配消息 → PullStatus.NO_MATCHED_MSG）
    PullRetryImmediately = 20,
    /// Java: ResponseCode.java:44 PULL_OFFSET_MOVED = 21
    /// （offset 非法 → PullStatus.OFFSET_ILLEGAL）
    PullOffsetMoved = 21,
    /// Java: ResponseCode.java:46 QUERY_NOT_FOUND = 22（QUERY_CONSUMER_OFFSET 无记录）
    QueryNotFound = 22,
    /// Java: ResponseCode.java:48 SUBSCRIPTION_PARSE_FAILED = 23（订阅解析失败）
    SubscriptionParseFailed = 23,
    /// Java: ResponseCode.java:50 SUBSCRIPTION_NOT_EXIST = 24
    SubscriptionNotExist = 24,
    /// Java: ResponseCode.java:52 SUBSCRIPTION_NOT_LATEST = 25（订阅非最新）
    SubscriptionNotLatest = 25,
    /// Java: ResponseCode.java:54 SUBSCRIPTION_GROUP_NOT_EXIST = 26（订阅组不存在）
    SubscriptionGroupNotExist = 26,
    /// Java: ResponseCode.java:56 FILTER_DATA_NOT_EXIST = 27（过滤数据不存在）
    FilterDataNotExist = 27,
    /// Java: ResponseCode.java:58 FILTER_DATA_NOT_LATEST = 28（过滤数据非最新）
    FilterDataNotLatest = 28,
    /// Java: ResponseCode.java:60 TRANSACTION_SHOULD_COMMIT = 200（事务应提交）
    TransactionShouldCommit = 200,
    /// Java: ResponseCode.java:62 TRANSACTION_SHOULD_ROLLBACK = 201（事务应回滚）
    TransactionShouldRollback = 201,
    /// Java: ResponseCode.java:64 TRANSACTION_STATE_UNKNOW = 202
    /// （`UNKNOW` 缺字母拼写为 Java 原文原样沿用，非笔误）
    TransactionStateUnknow = 202,
    /// Java: ResponseCode.java:66 TRANSACTION_STATE_GROUP_WRONG = 203（事务组错误）
    TransactionStateGroupWrong = 203,
    /// Java: ResponseCode.java:67 NO_BUYER_ID = 204
    NoBuyerId = 204,
    /// Java: ResponseCode.java:69 NOT_IN_CURRENT_UNIT = 205（不在当前单元）
    NotInCurrentUnit = 205,
    /// Java: ResponseCode.java:71 CONSUMER_NOT_ONLINE = 206（consumer 不在线）
    ConsumerNotOnline = 206,
    /// Java: ResponseCode.java:73 CONSUME_MSG_TIMEOUT = 207（消费超时）
    ConsumeMsgTimeout = 207,
    /// Java: ResponseCode.java:75 NO_MESSAGE = 208
    NoMessage = 208,
    /// Java: ResponseCode.java:77 UPDATE_AND_CREATE_ACL_CONFIG_FAILED = 209
    UpdateAndCreateAclConfigFailed = 209,
    /// Java: ResponseCode.java:79 DELETE_ACL_CONFIG_FAILED = 210
    DeleteAclConfigFailed = 210,
    /// Java: ResponseCode.java:81 UPDATE_GLOBAL_WHITE_ADDRS_CONFIG_FAILED = 211
    /// （Java 原文字面即 `ADDRS`）
    UpdateGlobalWhiteAddrsConfigFailed = 211,
}

impl ResponseCode {
    /// Java: 各码数值见 ResponseCode.java 24-81 行（0-3 见父类
    /// RemotingSysResponseCode）；未定义码返回 `None`
    pub fn from_i32(v: i32) -> Option<Self> {
        match v {
            0 => Some(ResponseCode::Success),
            1 => Some(ResponseCode::SystemError),
            2 => Some(ResponseCode::SystemBusy),
            3 => Some(ResponseCode::RequestCodeNotSupported),
            4 => Some(ResponseCode::TransactionFailed),
            10 => Some(ResponseCode::FlushDiskTimeout),
            11 => Some(ResponseCode::SlaveNotAvailable),
            12 => Some(ResponseCode::FlushSlaveTimeout),
            13 => Some(ResponseCode::MessageIllegal),
            14 => Some(ResponseCode::ServiceNotAvailable),
            15 => Some(ResponseCode::VersionNotSupported),
            16 => Some(ResponseCode::NoPermission),
            17 => Some(ResponseCode::TopicNotExist),
            18 => Some(ResponseCode::TopicExistAlready),
            19 => Some(ResponseCode::PullNotFound),
            20 => Some(ResponseCode::PullRetryImmediately),
            21 => Some(ResponseCode::PullOffsetMoved),
            22 => Some(ResponseCode::QueryNotFound),
            23 => Some(ResponseCode::SubscriptionParseFailed),
            24 => Some(ResponseCode::SubscriptionNotExist),
            25 => Some(ResponseCode::SubscriptionNotLatest),
            26 => Some(ResponseCode::SubscriptionGroupNotExist),
            27 => Some(ResponseCode::FilterDataNotExist),
            28 => Some(ResponseCode::FilterDataNotLatest),
            200 => Some(ResponseCode::TransactionShouldCommit),
            201 => Some(ResponseCode::TransactionShouldRollback),
            202 => Some(ResponseCode::TransactionStateUnknow),
            203 => Some(ResponseCode::TransactionStateGroupWrong),
            204 => Some(ResponseCode::NoBuyerId),
            205 => Some(ResponseCode::NotInCurrentUnit),
            206 => Some(ResponseCode::ConsumerNotOnline),
            207 => Some(ResponseCode::ConsumeMsgTimeout),
            208 => Some(ResponseCode::NoMessage),
            209 => Some(ResponseCode::UpdateAndCreateAclConfigFailed),
            210 => Some(ResponseCode::DeleteAclConfigFailed),
            211 => Some(ResponseCode::UpdateGlobalWhiteAddrsConfigFailed),
            _ => None,
        }
    }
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

// ---------------------------------------------------------------------------
// CommandCustomHeader —— 对齐 `org.apache.rocketmq.remoting.CommandCustomHeader`
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.remoting.CommandCustomHeader`（4.9.2 tag
/// `remoting/src/main/java/org/apache/rocketmq/remoting/CommandCustomHeader.java`
/// 全文仅一个方法 `checkFields()`）+ `RemotingCommand#decodeCommandCustomHeader`
/// 的填充校验语义（`RemotingCommand.java:234-292` 行）。
///
/// 统一解码规则（Rust 侧所有 `from_ext_fields` 一律按此执行，替代 Java 反射填充；
/// Wave C1 收敛口径）：
/// 1. 缺键：字段带 `@CFNotNull` → `Err("<field> is null")`。
///    Java 原文（`RemotingCommand.java:256-258` 缺键 throw 落 `try` 内被
///    `catch (Throwable)` 吞掉只打日志、字段留初值（String=null / 数值=0），随后
///    `try` 内被 `catch (Throwable)` 吞掉只打日志、字段留初值（String=null /
///    数值=0），随后 `checkFields()` 才真正决定成败 —— 多数 header 的
///    `checkFields()` 为空实现（如 `SendMessageRequestHeader` /
///    `PullMessageRequestHeader` / `CheckTransactionStateRequestHeader`），
///    缺字段的畸形请求在 Java 侧带着 null/0 继续跑（下游 NPE 或 isBlank 兜底）。
///    Rust 侧直接返回 `Err`（processor 侧映射 `SYSTEM_ERROR`），可观测行为
///    仅在畸形请求上与 Java 不同 —— 此处取严格口径（fail-fast），偏差已注；
/// 2. 有值但类型解析失败（整数/地址/属性串）→ `Err("<field> format wrong")`
///    （Java `field.set` 抛错同样被 catch 吞 + 日志，初值保留；Rust 直接判错，
///    上层行为一致）；
/// 3. 填充完后调 [`CommandCustomHeader::check_fields`]（Java
///    `objectHeader.checkFields()`，`RemotingCommand.java:288` 行），各 header
///    自带的值校验（如 `EndTransactionRequestHeader` 的 commitOrRollback
///    精确相等）。
///
/// `@CFNullable` / 无注解字段缺失时取类型默认值（数值 `0` / `bool false` /
/// String 空串 / `Option` 无值），与 Java 字段初值同义。
pub trait CommandCustomHeader: Sized {
    /// Java: `checkFields()` —— 值域校验；无校验的 header 返回 `Ok(())`
    /// （Java 空实现，如 `SendMessageRequestHeader#checkFields(){}`）。
    fn check_fields(&self) -> Result<(), String>;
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
        // 与 org.apache.rocketmq.remoting.protocol.RequestCode 4.9.2 全表
        // （RequestCode.java 22-192 行）数值逐一核对
        let cases: &[(RequestCode, i32)] = &[
            (RequestCode::SendMessage, 10),
            (RequestCode::PullMessage, 11),
            (RequestCode::QueryMessage, 12),
            (RequestCode::QueryBrokerOffset, 13),
            (RequestCode::QueryConsumerOffset, 14),
            (RequestCode::UpdateConsumerOffset, 15),
            (RequestCode::UpdateAndCreateTopic, 17),
            (RequestCode::GetAllTopicConfig, 21),
            (RequestCode::GetTopicConfigList, 22),
            (RequestCode::GetTopicNameList, 23),
            (RequestCode::UpdateBrokerConfig, 25),
            (RequestCode::GetBrokerConfig, 26),
            (RequestCode::TriggerDeleteFiles, 27),
            (RequestCode::GetBrokerRuntimeInfo, 28),
            (RequestCode::SearchOffsetByTimestamp, 29),
            (RequestCode::GetMaxOffset, 30),
            (RequestCode::GetMinOffset, 31),
            (RequestCode::GetEarliestMsgStoretime, 32),
            (RequestCode::ViewMessageById, 33),
            (RequestCode::HeartBeat, 34),
            (RequestCode::UnregisterClient, 35),
            (RequestCode::ConsumerSendMsgBack, 36),
            (RequestCode::EndTransaction, 37),
            (RequestCode::GetConsumerListByGroup, 38),
            (RequestCode::CheckTransactionState, 39),
            (RequestCode::NotifyConsumerIdsChanged, 40),
            (RequestCode::LockBatchMq, 41),
            (RequestCode::UnlockBatchMq, 42),
            (RequestCode::GetAllConsumerOffset, 43),
            (RequestCode::GetAllDelayOffset, 45),
            (RequestCode::CheckClientConfig, 46),
            (RequestCode::UpdateAndCreateAclConfig, 50),
            (RequestCode::DeleteAclConfig, 51),
            (RequestCode::GetBrokerClusterAclInfo, 52),
            (RequestCode::UpdateGlobalWhiteAddrsConfig, 53),
            (RequestCode::GetBrokerClusterAclConfig, 54),
            (RequestCode::PutKvConfig, 100),
            (RequestCode::GetKvConfig, 101),
            (RequestCode::DeleteKvConfig, 102),
            (RequestCode::RegisterBroker, 103),
            (RequestCode::UnregisterBroker, 104),
            (RequestCode::GetTopicRouteInfo, 105),
            (RequestCode::GetBrokerClusterInfo, 106),
            (RequestCode::UpdateAndCreateSubscriptionGroup, 200),
            (RequestCode::GetAllSubscriptionGroupConfig, 201),
            (RequestCode::GetTopicStatsInfo, 202),
            (RequestCode::GetConsumerConnectionList, 203),
            (RequestCode::GetProducerConnectionList, 204),
            (RequestCode::WipeWritePermOfBroker, 205),
            (RequestCode::GetAllTopicList, 206),
            (RequestCode::DeleteSubscriptionGroup, 207),
            (RequestCode::GetConsumeStats, 208),
            (RequestCode::SuspendConsumer, 209),
            (RequestCode::ResumeConsumer, 210),
            (RequestCode::ResetConsumerOffsetInConsumer, 211),
            (RequestCode::ResetConsumerOffsetInBroker, 212),
            (RequestCode::AdjustConsumerThreadPool, 213),
            (RequestCode::WhoConsumeTheMessage, 214),
            (RequestCode::DeleteTopicInBroker, 215),
            (RequestCode::DeleteTopicInNamesrv, 216),
            (RequestCode::GetKvListByNamespace, 219),
            (RequestCode::ResetConsumerClientOffset, 220),
            (RequestCode::GetConsumerStatusFromClient, 221),
            (RequestCode::InvokeBrokerToResetOffset, 222),
            (RequestCode::InvokeBrokerToGetConsumerStatus, 223),
            (RequestCode::GetTopicsByCluster, 224),
            (RequestCode::QueryTopicConsumeByWho, 300),
            (RequestCode::RegisterFilterServer, 301),
            (RequestCode::RegisterMessageFilterClass, 302),
            (RequestCode::QueryConsumeTimeSpan, 303),
            (RequestCode::GetSystemTopicListFromNs, 304),
            (RequestCode::GetSystemTopicListFromBroker, 305),
            (RequestCode::CleanExpiredConsumeQueue, 306),
            (RequestCode::GetConsumerRunningInfo, 307),
            (RequestCode::QueryCorrectionOffset, 308),
            (RequestCode::ConsumeMessageDirectly, 309),
            (RequestCode::SendMessageV2, 310),
            (RequestCode::GetUnitTopicList, 311),
            (RequestCode::GetHasUnitSubTopicList, 312),
            (RequestCode::GetHasUnitSubUnunitTopicList, 313),
            (RequestCode::CloneGroupOffset, 314),
            (RequestCode::ViewBrokerStatsData, 315),
            (RequestCode::CleanUnusedTopic, 316),
            (RequestCode::GetBrokerConsumeStats, 317),
            (RequestCode::UpdateNamesrvConfig, 318),
            (RequestCode::GetNamesrvConfig, 319),
            (RequestCode::SendBatchMessage, 320),
            (RequestCode::QueryConsumeQueue, 321),
            (RequestCode::QueryDataVersion, 322),
            (RequestCode::ResumeCheckHalfMessage, 323),
            (RequestCode::SendReplyMessage, 324),
            (RequestCode::SendReplyMessageV2, 325),
            (RequestCode::PushReplyMessageToClient, 326),
            (RequestCode::AddWritePermOfBroker, 327),
        ];
        assert_eq!(cases.len(), 94, "全表 94 个码，一个不少");
        for (code, v) in cases {
            assert_eq!(*code as i32, *v, "RequestCode 数值对齐 Java 原文");
            assert_eq!(
                RequestCode::from_i32(*v),
                Some(*code),
                "from_i32({}) 须回映射",
                v
            );
        }
        // Java 原文缺号无定义，from_i32 同样返回 None
        for missing in [0, 16, 18, 19, 20, 24, 44, 47, 48, 49, 99, 107, 999] {
            assert_eq!(RequestCode::from_i32(missing), None, "缺号 {} 须为 None", missing);
        }
        // 旧断言逐项语义保留（回归保护）：
        // Java: NOTIFY_CONSUMER_IDS_CHANGED=40（client 40 分支）；
        // RESET_CONSUMER_CLIENT_OFFSET=220（client reset 分支；27 是
        // TRIGGER_DELETE_FILES，与 client 无关）；
        // GET_CONSUMER_STATUS_FROM_CLIENT=221（38 是 GET_CONSUMER_LIST_BY_GROUP）。
        assert_eq!(RequestCode::NotifyConsumerIdsChanged as i32, 40);
        assert_eq!(RequestCode::ResetConsumerClientOffset as i32, 220);
        assert_eq!(RequestCode::GetConsumerStatusFromClient as i32, 221);
        // Java: PUT_KV_CONFIG=100, GET_KV_CONFIG=101, DELETE_KV_CONFIG=102,
        // GET_KVLIST_BY_NAMESPACE=219（namesrv KVConfig 子系统）
        assert_eq!(RequestCode::PutKvConfig as i32, 100);
        assert_eq!(RequestCode::GetKvListByNamespace as i32, 219);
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

    /// Java: org.apache.rocketmq.remoting.protocol.ResponseCode 4.9.2 全表
    /// （ResponseCode.java 24-81 行；0-4 码继承自父类 RemotingSysResponseCode，
    /// 父类含 TRANSACTION_FAILED=4）
    #[test]
    fn response_codes_match_java_values() {
        let cases: &[(ResponseCode, i32)] = &[
            (ResponseCode::Success, 0),
            (ResponseCode::SystemError, 1),
            (ResponseCode::SystemBusy, 2),
            (ResponseCode::RequestCodeNotSupported, 3),
            (ResponseCode::TransactionFailed, 4),
            (ResponseCode::FlushDiskTimeout, 10),
            (ResponseCode::SlaveNotAvailable, 11),
            (ResponseCode::FlushSlaveTimeout, 12),
            (ResponseCode::MessageIllegal, 13),
            (ResponseCode::ServiceNotAvailable, 14),
            (ResponseCode::VersionNotSupported, 15),
            (ResponseCode::NoPermission, 16),
            (ResponseCode::TopicNotExist, 17),
            (ResponseCode::TopicExistAlready, 18),
            (ResponseCode::PullNotFound, 19),
            (ResponseCode::PullRetryImmediately, 20),
            (ResponseCode::PullOffsetMoved, 21),
            (ResponseCode::QueryNotFound, 22),
            (ResponseCode::SubscriptionParseFailed, 23),
            (ResponseCode::SubscriptionNotExist, 24),
            (ResponseCode::SubscriptionNotLatest, 25),
            (ResponseCode::SubscriptionGroupNotExist, 26),
            (ResponseCode::FilterDataNotExist, 27),
            (ResponseCode::FilterDataNotLatest, 28),
            (ResponseCode::TransactionShouldCommit, 200),
            (ResponseCode::TransactionShouldRollback, 201),
            (ResponseCode::TransactionStateUnknow, 202),
            (ResponseCode::TransactionStateGroupWrong, 203),
            (ResponseCode::NoBuyerId, 204),
            (ResponseCode::NotInCurrentUnit, 205),
            (ResponseCode::ConsumerNotOnline, 206),
            (ResponseCode::ConsumeMsgTimeout, 207),
            (ResponseCode::NoMessage, 208),
            (ResponseCode::UpdateAndCreateAclConfigFailed, 209),
            (ResponseCode::DeleteAclConfigFailed, 210),
            (ResponseCode::UpdateGlobalWhiteAddrsConfigFailed, 211),
        ];
        assert_eq!(cases.len(), 36, "全表 36 个码，一个不少");
        for (code, v) in cases {
            assert_eq!(*code as i32, *v, "ResponseCode 数值对齐 Java 原文");
            assert_eq!(
                ResponseCode::from_i32(*v),
                Some(*code),
                "from_i32({}) 须回映射",
                v
            );
        }
        // 旧断言逐项语义保留（回归保护）
        assert_eq!(ResponseCode::Success as i32, 0);
        assert_eq!(ResponseCode::TopicNotExist as i32, 17);
        assert_eq!(ResponseCode::NoMessage as i32, 208, "Java 原文 NO_MESSAGE=208");
        assert_eq!(ResponseCode::MessageIllegal as i32, 13, "Java 原文 MESSAGE_ILLEGAL=13");
        assert_eq!(ResponseCode::ServiceNotAvailable as i32, 14);
        assert_eq!(ResponseCode::FlushSlaveTimeout as i32, 12);
        assert_eq!(ResponseCode::VersionNotSupported as i32, 15);
        // 未定义码返回 None
        for missing in [5, 9, 29, 100, 199, 212, 999] {
            assert_eq!(ResponseCode::from_i32(missing), None, "缺号 {} 须为 None", missing);
        }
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
