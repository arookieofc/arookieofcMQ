//! heartbeat_data —— 1:1 对齐 `org.apache.rocketmq.common.protocol.heartbeat` 包
//!
//! | Rust 项 | Java 对应物 |
//! |---------|-------------|
//! | `HeartbeatData` | `HeartbeatData`（4.9.2 `common/.../heartbeat/HeartbeatData.java:27`，`extends RemotingSerializable`） |
//! | `ProducerData` | `ProducerData`（同目录 `ProducerData.java:23`） |
//! | `ConsumerData` | `ConsumerData`（同目录 `ConsumerData.java:27`） |
//! | `SubscriptionData` | `SubscriptionData`（同目录 `SubscriptionData.java:29`，`filterClassSource` 按 39-40 行 `@JSONField(serialize=false)` 不进线字节） |
//! | `ConsumeType` | `ConsumeType.java:23`（`CONSUME_ACTIVELY("PULL")` / `CONSUME_PASSIVELY("PUSH")`；线字节取 `name()`，`typeCN` 只作 `getTypeCN` 35 行用） |
//! | `MessageModel` | `MessageModel.java:26`（`BROADCASTING` / `CLUSTERING`） |
//! | `ConsumeFromWhere` | `consumer/ConsumeFromWhere.java:19`（6 个枚举值，线字节取 `name()`） |
//! | `to_json` / `to_json_bytes` | `RemotingSerializable#toJson` / `#encode`（`remoting/.../RemotingSerializable.java`：`JSON.toJSONString` + UTF-8） |
//! | `from_json` / `from_json_bytes` | `RemotingSerializable#fromJson` / `#decode`（`JSON.parseObject` + UTF-8） |
//!
//! 编码规则（全部经 JDK + fastjson 实测钉死，相对 `src/namesrv/kvconfig.rs` 的转义/游标风格保持一致）：
//! - fastjson 默认按字母序排键、省略 null 字段、恒写 primitive（含 `false`/`0`）、
//!   枚举按 `name()` 写、未知键解码跳过（下文探针逐条有证据）。
//! - 本文件无第三方依赖，std-only 手写编解码（与 crate 其余部分一致）。
//!
//! 与 4.9.2 tag 的偏差（任务字段表要求、本移植逐条实证后落定，wire 实测优先于字面）：
//! 1. `withoutSub` 键：4.9.2 的 `HeartbeatData.java:27-56` 只有
//!    `clientID/producerDataSet/consumerDataSet` 三个字段，**没有** `isWithoutSub`
//!   （已核 4.9.2 / 4.9.4 / 5.1.0 三个 tag 均无；5.3.0 的 remoting 版才引入
//!    `private boolean isWithoutSub = false` + `isWithoutSub()`/`setWithoutSub()`）。
//!    但 fastjson 按 JavaBean getter 命名序列化，`isWithoutSub()` 对应线字节键是
//!    **`withoutSub`** 而非 `isWithoutSub`（fastjson 1.2.83 实测：
//!    encode 得 `{"clientID":"c1","consumerDataSet":[],"producerDataSet":[],"withoutSub":false}`）。
//!    故 encode 恒写 `withoutSub`（`false` 亦写，primitive 语义）；decode 同时接受
//!    `withoutSub` 与 `isWithoutSub`（fastjson 字段回退两种拼写都认，实测均为 true），
//!    先见胜出。任务文本的 `isWithoutSub` 指 Java 字段名，线字节以实测为准。
//! 2. `heartbeatFingerprint`（5.3.0 同文件新增的另一个 int 字段）不在任务字段表内，
//!    本移植不建模；decode 按 fastjson 宽容语义跳过未知键（4.9.2 实测
//!    `{"...","withoutSub":true,"heartbeatFingerprint":7}` 解码成功并忽略两键），
//!    故 5.x 线字节可解、4.9.2 线字节（无该键）解出 `without_sub=false`。
//! 3. FAIL-CLOSED：未知枚举字符串 decode 直接 `Err`。Java fastjson 会把未知枚举值
//!    置 null（实测 `{"consumeType":"BOGUS"}` 解出 null）；Rust 无 null，猜值等于
//!    编造语义，故拒绝（缺键/显式 null 则为 `None` = Java null，见下条）。
//! 4. 可空性映射：Java 引用字段可为 null —— `Option<String>`/`Option<Enum>`
//!   （`None` = Java null；encode 省键，decode 缺键/显式 null 得 `None`）。
//!    Set 字段恒为 `Vec`（Java 构造器均 `new HashSet<>()` 非空）；decode 遇缺键/
//!    显式 null 按空 `Vec` 归一（Java 会持 null 并在重编码时省键，遍历语义相同；
//!    encode 恒写键，空即 `[]`，与 Java 非空初始化一致）。
//! 5. 默认值：`bool` 缺键/`null` → `false`（Java primitive 默认，实测 null 保 false）；
//!    `subVersion` 缺键/`null` → 解码时刻的 `System.currentTimeMillis()`
//!   （对齐 `SubscriptionData.java:36` 字段初始化器；实测显式 null 同样保留初始化器值）；
//!    `expressionType` 缺键 → `"TAG"`（对齐 37 行 `= ExpressionType.TAG`，
//!    `ExpressionType.java:59`），显式 null → `None`（实测 null 覆盖默认值）。
//! 6. 数字宽容：`subVersion`/`codeSet` 元素接受 JSON 整数与纯数字字符串
//!   （实测 `{"subVersion":"123"}` → 123，`{"codeSet":["5",6]}` → [5,6]）；
//!    其余类型错配一律 `Err`（Java 会抛错或做更宽 coercion，线字节从不出现，fail-closed）。
//!    `bool` 位只认 `true/false/null`；小数/指数形式 reject（Java 从不产生）。
//! 7. 重复键先见胜出（实测 `{"groupName":"a","groupName":"b"}` 得 `"a"`；
//!    Java 永不产生重复键， pathological 输入行为钉死即可）。
//! 8. 多元素 Set 编码按 `Vec` 现有顺序写出（Java `HashSet` 迭代序未定义；
//!    单元素集合字节确定，黄金测试只用单元素，`HashMap` 同理见 kvconfig 注释）。
//! 9. 转义与 kvconfig 一致：`"` `\` `\b \t \n \f \r` 短转义，其余控制字符
//!    `\u00xx` 小写十六进制，`/` 与非 ASCII 原样输出。

use std::time::{SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------
// 枚举 —— 对齐 heartbeat 包三个枚举 + consumer/ConsumeFromWhere
// ---------------------------------------------------------------------------

/// Java: `ConsumeType.java:23` —— `CONSUME_ACTIVELY("PULL")` / `CONSUME_PASSIVELY("PUSH")`。
/// 线字节取枚举 `name()`（实测 FULL 黄金串为 `"CONSUME_PASSIVELY"`），`typeCN` 不上线路。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumeType {
    /// Java: `CONSUME_ACTIVELY("PULL")` —— 主动拉取。
    ConsumeActively,
    /// Java: `CONSUME_PASSIVELY("PUSH")` —— 被动推送。
    ConsumePassively,
}

impl ConsumeType {
    /// Java `Enum#name()` 在 fastjson 枚举序列化中的取值。
    /// `pub(crate)`：322 getConsumerConnectionList 编码器按枚举名上线。
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            ConsumeType::ConsumeActively => "CONSUME_ACTIVELY",
            ConsumeType::ConsumePassively => "CONSUME_PASSIVELY",
        }
    }

    /// fastjson 反序列化对未知枚举名置 null；此处 FAIL-CLOSED 直接 `Err`（偏差 3）。
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "CONSUME_ACTIVELY" => Ok(ConsumeType::ConsumeActively),
            "CONSUME_PASSIVELY" => Ok(ConsumeType::ConsumePassively),
            other => Err(format!("未知 ConsumeType {:?}", other)),
        }
    }
}

/// Java: `MessageModel.java:26` —— `BROADCASTING` / `CLUSTERING`（`modeCN` 与名同值）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageModel {
    /// Java: `BROADCASTING` —— 广播消费。
    Broadcasting,
    /// Java: `CLUSTERING` —— 集群消费。
    Clustering,
}

impl MessageModel {
    /// Java `Enum#name()` 在 fastjson 枚举序列化中的取值。
    /// `pub(crate)`：322 getConsumerConnectionList 编码器按枚举名上线。
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            MessageModel::Broadcasting => "BROADCASTING",
            MessageModel::Clustering => "CLUSTERING",
        }
    }

    /// 未知字符串 FAIL-CLOSED `Err`（Java fastjson 置 null，偏差 3）。
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "BROADCASTING" => Ok(MessageModel::Broadcasting),
            "CLUSTERING" => Ok(MessageModel::Clustering),
            other => Err(format!("未知 MessageModel {:?}", other)),
        }
    }
}

/// Java: `consumer/ConsumeFromWhere.java:19` —— 6 个枚举值，线字节取 `name()`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumeFromWhere {
    /// Java: `CONSUME_FROM_LAST_OFFSET`。
    ConsumeFromLastOffset,
    /// Java: `CONSUME_FROM_LAST_OFFSET_AND_FROM_MIN_WHEN_BOOT_FIRST`（`@Deprecated`）。
    ConsumeFromLastOffsetAndFromMinWhenBootFirst,
    /// Java: `CONSUME_FROM_MIN_OFFSET`（`@Deprecated`）。
    ConsumeFromMinOffset,
    /// Java: `CONSUME_FROM_MAX_OFFSET`（`@Deprecated`）。
    ConsumeFromMaxOffset,
    /// Java: `CONSUME_FROM_FIRST_OFFSET`。
    ConsumeFromFirstOffset,
    /// Java: `CONSUME_FROM_TIMESTAMP`。
    ConsumeFromTimestamp,
}

impl ConsumeFromWhere {
    /// Java `Enum#name()` 在 fastjson 枚举序列化中的取值。
    /// `pub(crate)`：322 getConsumerConnectionList 编码器按枚举名上线。
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            ConsumeFromWhere::ConsumeFromLastOffset => "CONSUME_FROM_LAST_OFFSET",
            ConsumeFromWhere::ConsumeFromLastOffsetAndFromMinWhenBootFirst => {
                "CONSUME_FROM_LAST_OFFSET_AND_FROM_MIN_WHEN_BOOT_FIRST"
            }
            ConsumeFromWhere::ConsumeFromMinOffset => "CONSUME_FROM_MIN_OFFSET",
            ConsumeFromWhere::ConsumeFromMaxOffset => "CONSUME_FROM_MAX_OFFSET",
            ConsumeFromWhere::ConsumeFromFirstOffset => "CONSUME_FROM_FIRST_OFFSET",
            ConsumeFromWhere::ConsumeFromTimestamp => "CONSUME_FROM_TIMESTAMP",
        }
    }

    /// 未知字符串 FAIL-CLOSED `Err`（Java fastjson 置 null，偏差 3）。
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "CONSUME_FROM_LAST_OFFSET" => Ok(ConsumeFromWhere::ConsumeFromLastOffset),
            "CONSUME_FROM_LAST_OFFSET_AND_FROM_MIN_WHEN_BOOT_FIRST" => {
                Ok(ConsumeFromWhere::ConsumeFromLastOffsetAndFromMinWhenBootFirst)
            }
            "CONSUME_FROM_MIN_OFFSET" => Ok(ConsumeFromWhere::ConsumeFromMinOffset),
            "CONSUME_FROM_MAX_OFFSET" => Ok(ConsumeFromWhere::ConsumeFromMaxOffset),
            "CONSUME_FROM_FIRST_OFFSET" => Ok(ConsumeFromWhere::ConsumeFromFirstOffset),
            "CONSUME_FROM_TIMESTAMP" => Ok(ConsumeFromWhere::ConsumeFromTimestamp),
            other => Err(format!("未知 ConsumeFromWhere {:?}", other)),
        }
    }
}

// ---------------------------------------------------------------------------
// 结构体 —— 对齐 heartbeat 包四个类
// ---------------------------------------------------------------------------

/// Java: `ProducerData.java:23` —— 仅 `groupName`（24 行，可 null）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerData {
    /// Java 24 行 `groupName`；`None` = Java null（encode 省键，实测 fresh 为 `{}`）。
    pub group_name: Option<String>,
}

impl ProducerData {
    /// Java 默认构造（字段留 null，`HashSet` 初始化在本类无；`groupName` 为 null）。
    pub fn new() -> Self {
        Self { group_name: None }
    }

    /// Java: `RemotingSerializable#toJson`（`RemotingSerializable.java`）—— fastjson 写出。
    /// 单键 `groupName`，null 省键。
    pub fn to_json(&self) -> String {
        let mut s = String::from("{");
        if let Some(g) = &self.group_name {
            s.push_str("\"groupName\":\"");
            s.push_str(&escape_json_string(g));
            s.push('"');
        }
        s.push('}');
        s
    }

    /// Java: `RemotingSerializable#fromJson`（`JSON.parseObject`）—— 未知键跳过；
    /// 类型错配/截断 `Err`（Java 抛错，本移植 fail-closed）。
    pub fn from_json(s: &str) -> Result<Self, String> {
        let mut cur = JsonCursor::new(s);
        let v = parse_producer_data(&mut cur)?;
        cur.end()?;
        Ok(v)
    }
}

impl Default for ProducerData {
    fn default() -> Self {
        Self::new()
    }
}

/// Java: `ConsumerData.java:27` —— `groupName/consumeType/messageModel/consumeFromWhere`
///（28-31 行，可 null）+ `subscriptionDataSet = new HashSet<>()`（32 行）+ `unitMode`（33 行）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerData {
    /// Java 28 行 `groupName`；`None` = Java null。
    pub group_name: Option<String>,
    /// Java 29 行 `consumeType`；`None` = Java null；未知字符串 decode `Err`（偏差 3）。
    pub consume_type: Option<ConsumeType>,
    /// Java 30 行 `messageModel`；`None` = Java null；未知字符串 decode `Err`（偏差 3）。
    pub message_model: Option<MessageModel>,
    /// Java 31 行 `consumeFromWhere`；`None` = Java null；未知字符串 decode `Err`（偏差 3）。
    pub consume_from_where: Option<ConsumeFromWhere>,
    /// Java 32 行 `subscriptionDataSet`（构造即非空）；`Vec` 顺序写出（偏差 8）。
    pub subscription_data_set: Vec<SubscriptionData>,
    /// Java 33 行 `unitMode` primitive；缺键/null → `false`（偏差 5）。
    pub unit_mode: bool,
}

impl ConsumerData {
    /// Java 默认构造：引用全 null、集合空、`unitMode=false`。
    pub fn new() -> Self {
        Self {
            group_name: None,
            consume_type: None,
            message_model: None,
            consume_from_where: None,
            subscription_data_set: Vec::new(),
            unit_mode: false,
        }
    }

    /// Java: `RemotingSerializable#toJson` —— 字母序
    /// `consumeFromWhere?/consumeType?/groupName?/messageModel?/subscriptionDataSet/unitMode`
    ///（实测 FULL 黄金串；null 省键，`unitMode` 恒写）。
    pub fn to_json(&self) -> String {
        let mut s = String::from("{");
        let mut first = true;
        let push_key = |s: &mut String, first: &mut bool| {
            if !*first {
                s.push(',');
            }
            *first = false;
        };
        if let Some(v) = &self.consume_from_where {
            push_key(&mut s, &mut first);
            s.push_str("\"consumeFromWhere\":\"");
            s.push_str(v.as_str());
            s.push('"');
        }
        if let Some(v) = &self.consume_type {
            push_key(&mut s, &mut first);
            s.push_str("\"consumeType\":\"");
            s.push_str(v.as_str());
            s.push('"');
        }
        if let Some(g) = &self.group_name {
            push_key(&mut s, &mut first);
            s.push_str("\"groupName\":\"");
            s.push_str(&escape_json_string(g));
            s.push('"');
        }
        if let Some(v) = &self.message_model {
            push_key(&mut s, &mut first);
            s.push_str("\"messageModel\":\"");
            s.push_str(v.as_str());
            s.push('"');
        }
        push_key(&mut s, &mut first);
        s.push_str("\"subscriptionDataSet\":[");
        for (i, sub) in self.subscription_data_set.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&sub.to_json());
        }
        s.push_str("],\"unitMode\":");
        s.push_str(if self.unit_mode { "true" } else { "false" });
        s.push('}');
        s
    }

    /// Java: `RemotingSerializable#fromJson` —— 未知键跳过；枚举未知字符串 `Err`（偏差 3）。
    pub fn from_json(s: &str) -> Result<Self, String> {
        let mut cur = JsonCursor::new(s);
        let v = parse_consumer_data(&mut cur)?;
        cur.end()?;
        Ok(v)
    }
}

impl Default for ConsumerData {
    fn default() -> Self {
        Self::new()
    }
}

/// Java: `SubscriptionData.java:29` —— `classFilterMode=false`（31 行）+ `topic/subString`
///（32-33 行，可 null）+ `tagsSet/codeSet = new HashSet<>()`（34-35 行）
/// + `subVersion = System.currentTimeMillis()`（36 行）
/// + `expressionType = ExpressionType.TAG`（37 行，`ExpressionType.java:59`）
/// + `filterClassSource` 按 39-40 行 `@JSONField(serialize=false)` 永不上线（本移植不建模）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionData {
    /// Java 31 行 `classFilterMode` primitive；缺键/null → `false`（偏差 5）。
    pub class_filter_mode: bool,
    /// Java 32 行 `topic`；`None` = Java null。
    pub topic: Option<String>,
    /// Java 33 行 `subString`；`None` = Java null。
    pub sub_string: Option<String>,
    /// Java 34 行 `tagsSet`；`Vec` 顺序写出（偏差 8）。
    pub tags_set: Vec<String>,
    /// Java 35 行 `codeSet`（`Set<Integer>`）；`Vec<i32>`。
    pub code_set: Vec<i32>,
    /// Java 36 行 `subVersion`；缺键/null → 解码时刻 now millis（偏差 5）。
    pub sub_version: i64,
    /// Java 37 行 `expressionType`；缺键 → `Some("TAG")`，显式 null → `None`（偏差 5）。
    pub expression_type: Option<String>,
}

impl SubscriptionData {
    /// Java: `SubscriptionData.java` —— `public final static String SUB_ALL = "*"`.
    pub const SUB_ALL: &str = "*";

    /// Java 42-44 行默认构造：`classFilterMode=false`、集合空、
    /// `subVersion=now`、`expressionType="TAG"`、`topic/subString` null。
    pub fn new() -> Self {
        Self {
            class_filter_mode: false,
            topic: None,
            sub_string: None,
            tags_set: Vec::new(),
            code_set: Vec::new(),
            sub_version: now_millis(),
            expression_type: Some(EXPRESSION_TYPE_TAG.to_string()),
        }
    }

    /// Java: `RemotingSerializable#toJson` —— 字母序
    /// `classFilterMode/codeSet/expressionType?/subString?/subVersion/tagsSet/topic?`
    ///（实测 FULL 黄金串；`filterClassSource` 不写，39-40 行注解）。
    pub fn to_json(&self) -> String {
        let mut s = String::from("{\"classFilterMode\":");
        s.push_str(if self.class_filter_mode {
            "true"
        } else {
            "false"
        });
        s.push_str(",\"codeSet\":[");
        for (i, c) in self.code_set.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&c.to_string());
        }
        s.push(']');
        if let Some(e) = &self.expression_type {
            s.push_str(",\"expressionType\":\"");
            s.push_str(&escape_json_string(e));
            s.push('"');
        }
        if let Some(sub) = &self.sub_string {
            s.push_str(",\"subString\":\"");
            s.push_str(&escape_json_string(sub));
            s.push('"');
        }
        s.push_str(",\"subVersion\":");
        s.push_str(&self.sub_version.to_string());
        s.push_str(",\"tagsSet\":[");
        for (i, t) in self.tags_set.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push('"');
            s.push_str(&escape_json_string(t));
            s.push('"');
        }
        s.push(']');
        if let Some(t) = &self.topic {
            s.push_str(",\"topic\":\"");
            s.push_str(&escape_json_string(t));
            s.push('"');
        }
        s.push('}');
        s
    }

    /// Java: `RemotingSerializable#fromJson` —— 未知键跳过；数字/布尔类型错配 `Err`。
    pub fn from_json(s: &str) -> Result<Self, String> {
        let mut cur = JsonCursor::new(s);
        let v = parse_subscription_data(&mut cur)?;
        cur.end()?;
        Ok(v)
    }
}

impl Default for SubscriptionData {
    fn default() -> Self {
        Self::new()
    }
}

/// Java: `common/protocol/body/CheckClientRequestBody.java:23-52`（4.9.2 tag，
/// `extends RemotingSerializable`）—— `clientId`/`group` 可 null，
/// `subscriptionData` 为 heartbeat 包的 `SubscriptionData`。
/// 用途：`CHECK_CLIENT_CONFIG`(46) 请求体
///（`MQClientAPIImpl.checkClientInBroker` 组装 `{clientId, group,
/// subscriptionData}` 后 `encode()` 成 body）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckClientRequestBody {
    /// Java 24 行 `clientId`；缺键/`null` → `None`。
    pub client_id: Option<String>,
    /// Java 26 行 `group`；缺键/`null` → `None`。
    pub group: Option<String>,
    /// Java 28 行 `subscriptionData`；缺键/`null` → `None`（Java null，
    /// handler `requestBody.getSubscriptionData() != null` 门直接旁路）。
    pub subscription_data: Option<SubscriptionData>,
}

impl CheckClientRequestBody {
    /// Java: `RemotingSerializable#decode`（`new String(data, UTF_8)` +
    /// `JSON.parseObject`）—— 本移植两条 NPE 面拆开：
    /// - body `None`：Java handler 直收 `byte[] null` → `new String(null)` NPE，
    ///   走外层 catch（wire 层 SYSTEM_ERROR），不经此函数；
    /// - body `Some(空)`：fastjson `parseObject("")` → **null**（实测），
    ///   handler `requestBody != null` 门旁路 → SUCCESS。此处返回 `Ok(None)`
    ///   精确承载该 face；
    /// - 非 UTF-8：Java 以 U+FFFD 替换后继续（fastjson 抛错 → 外层 catch），
    ///   此处 fail-closed `Err`（偏差 6 惯例）；
    /// - 坏 JSON：`Err`（Java fastjson 抛 `JSONException` → 外层 catch）。
    pub fn decode(bytes: &[u8]) -> Result<Option<Self>, String> {
        let s = std::str::from_utf8(bytes).map_err(|_| "body 非 UTF-8".to_string())?;
        Self::from_json(s)
    }

    /// Java: `RemotingSerializable#fromJson`（`JSON.parseObject`）。
    /// 空串/`"null"` → `Ok(None)`（fastjson 语义：null 入参/空串 → null 引用）；
    /// 未知键跳过；`subscriptionData` 复用 [`parse_subscription_data`]
    ///（缺键默认值同 heartbeat 面：`subVersion`=now、`expressionType`="TAG"）。
    pub fn from_json(s: &str) -> Result<Option<Self>, String> {
        let trimmed = s.trim_matches(|c: char| c.is_whitespace());
        if trimmed.is_empty() || trimmed == "null" {
            return Ok(None);
        }
        let mut cur = JsonCursor::new(s);
        let v = parse_check_client_request_body(&mut cur)?;
        cur.end()?;
        Ok(Some(v))
    }
}

/// Java: `CheckClientRequestBody.java:23-28` 反序列化 —— 三键直取；
/// 未知键跳过（fastjson 宽容语义）；重复键首见胜（与 heartbeat 面一致）。
fn parse_check_client_request_body(cur: &mut JsonCursor) -> Result<CheckClientRequestBody, String> {
    cur.expect('{')?;
    let mut data = CheckClientRequestBody {
        client_id: None,
        group: None,
        subscription_data: None,
    };
    let mut seen = (false, false, false);
    if cur.peek() == Some('}') {
        cur.pos += 1;
        return Ok(data);
    }
    loop {
        let key = cur.parse_string()?;
        cur.expect(':')?;
        match key.as_str() {
            "clientId" => {
                if !seen.0 {
                    seen.0 = true;
                    if !cur.consume_null() {
                        data.client_id = Some(cur.parse_string()?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "group" => {
                if !seen.1 {
                    seen.1 = true;
                    if !cur.consume_null() {
                        data.group = Some(cur.parse_string()?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "subscriptionData" => {
                if !seen.2 {
                    seen.2 = true;
                    if !cur.consume_null() {
                        data.subscription_data = Some(parse_subscription_data(cur)?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            _ => cur.skip_value()?,
        }
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some('}') => {
                cur.pos += 1;
                return Ok(data);
            }
            other => return Err(format!("JSON 对象期望 ','/}}，实际 {:?}", other)),
        }
    }
}

/// Java: `HeartbeatData.java:27`（`extends RemotingSerializable`）—— `clientID`（28 行，
/// 可 null）+ `producerDataSet/consumerDataSet = new HashSet<>()`（29-30 行）
/// + `withoutSub`（5.3.0 新增 `private boolean isWithoutSub`，本移植线字节键取
/// `withoutSub`，见文件头偏差 1；4.9.2 无此字段，缺键 → `false`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatData {
    /// Java 28 行 `clientID`；`None` = Java null（encode 省键，实测 empty 省略）。
    pub client_id: Option<String>,
    /// Java 29 行 `producerDataSet`（构造即非空）；`Vec` 顺序写出（偏差 8）。
    pub producer_data_set: Vec<ProducerData>,
    /// Java 30 行 `consumerDataSet`（构造即非空）；`Vec` 顺序写出（偏差 8）。
    pub consumer_data_set: Vec<ConsumerData>,
    /// Java 字段 `isWithoutSub`（5.3.0 起；4.9.2 无）；线字节键 `withoutSub`，
    /// 缺键 → `false`；恒编码（primitive 语义，偏差 1）。
    pub without_sub: bool,
}

impl HeartbeatData {
    /// Java 默认构造：`clientID` null、集合空、`withoutSub=false`。
    pub fn new() -> Self {
        Self {
            client_id: None,
            producer_data_set: Vec::new(),
            consumer_data_set: Vec::new(),
            without_sub: false,
        }
    }

    /// Java: `RemotingSerializable#toJson` —— 字母序
    /// `clientID?/consumerDataSet/producerDataSet/withoutSub`
    ///（实测：4.9.2 EMPTY 无 client 时为 `{"consumerDataSet":[],"producerDataSet":[]}`，
    /// 5.3 形态追加 `,"withoutSub":false`）。
    pub fn to_json(&self) -> String {
        let mut s = String::from("{");
        if let Some(c) = &self.client_id {
            s.push_str("\"clientID\":\"");
            s.push_str(&escape_json_string(c));
            s.push_str("\",");
        }
        s.push_str("\"consumerDataSet\":[");
        for (i, c) in self.consumer_data_set.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&c.to_json());
        }
        s.push_str("],\"producerDataSet\":[");
        for (i, p) in self.producer_data_set.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&p.to_json());
        }
        s.push_str("],\"withoutSub\":");
        s.push_str(if self.without_sub { "true" } else { "false" });
        s.push('}');
        s
    }

    /// Java: `RemotingSerializable#encode`（22-29 行 `json.getBytes(UTF_8)`）—— 线字节形态。
    pub fn to_json_bytes(&self) -> Vec<u8> {
        self.to_json().into_bytes()
    }

    /// Java: `RemotingSerializable#fromJson`（`JSON.parseObject`）—— 未知键跳过
    ///（含 5.x `heartbeatFingerprint`，偏差 2）；`withoutSub`/`isWithoutSub` 均认（偏差 1）。
    pub fn from_json(s: &str) -> Result<Self, String> {
        let mut cur = JsonCursor::new(s);
        let v = parse_heartbeat_data(&mut cur)?;
        cur.end()?;
        Ok(v)
    }

    /// Java: `RemotingSerializable#decode`（`new String(data, UTF_8)` + fromJson）——
    /// 非 UTF-8 输入此处 `Err`（Java 以 U+FFFD 替换后继续，fail-closed，偏差见文件头 6 注）。
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, String> {
        let s = std::str::from_utf8(bytes).map_err(|_| "HeartbeatData body 非 UTF-8".to_string())?;
        Self::from_json(s)
    }
}

impl Default for HeartbeatData {
    fn default() -> Self {
        Self::new()
    }
}

/// Java: `filter/ExpressionType.java:59` `public static final String TAG = "TAG"`
///（`SubscriptionData.java:37` 字段初始化器引用；52 行另有 `SQL92 = "SQL92"`）。
const EXPRESSION_TYPE_TAG: &str = "TAG";

/// Java: `SubscriptionData.java:36` `subVersion = System.currentTimeMillis()` 的解码侧等价。
fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// std-only JSON —— 与 kvconfig.rs 同风格（转义表/游标结构一致）
// ---------------------------------------------------------------------------

/// fastjson 字符串转义（`"`、`\`、控制字符），与 kvconfig.rs 的 `escape_json_string` 同表：
/// 短转义 `\b \t \n \f \r`，其余 `< 0x20` 输出 `\u00xx` 小写，`/` 与非 ASCII 原样。
fn escape_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// 极简 JSON 游标（对象 + 字符串 + 数组 + 字面量 + 跳过未知值；heartbeat 文本形态专用）。
struct JsonCursor {
    chars: Vec<char>,
    pos: usize,
}

impl JsonCursor {
    fn new(s: &str) -> Self {
        Self {
            chars: s.chars().collect(),
            pos: 0,
        }
    }

    fn ws(&mut self) {
        while self.pos < self.chars.len() && self.chars[self.pos].is_whitespace() {
            self.pos += 1;
        }
    }

    fn peek(&mut self) -> Option<char> {
        self.ws();
        self.chars.get(self.pos).copied()
    }

    fn expect(&mut self, c: char) -> Result<(), String> {
        match self.peek() {
            Some(got) if got == c => {
                self.pos += 1;
                Ok(())
            }
            other => Err(format!("JSON 期望 '{}'，实际 {:?}", c, other)),
        }
    }

    /// 对象结束后只许空白收尾（有多余字符即坏 JSON → `Err`，fail-closed）。
    fn end(&mut self) -> Result<(), String> {
        self.ws();
        if self.pos == self.chars.len() {
            Ok(())
        } else {
            Err(format!("JSON 尾部有多余字符（pos {}）", self.pos))
        }
    }

    fn parse_string(&mut self) -> Result<String, String> {
        if self.peek() != Some('"') {
            return Err("JSON 期望字符串".into());
        }
        self.pos += 1; // 跳过开引号
        let mut out = String::new();
        loop {
            let c = *self.chars.get(self.pos).ok_or("JSON 字符串未闭合")?;
            self.pos += 1;
            match c {
                '"' => return Ok(out),
                '\\' => {
                    let e = *self.chars.get(self.pos).ok_or("JSON 转义截断")?;
                    self.pos += 1;
                    match e {
                        '"' => out.push('"'),
                        '\\' => out.push('\\'),
                        '/' => out.push('/'),
                        'b' => out.push('\u{0008}'),
                        'f' => out.push('\u{000C}'),
                        'n' => out.push('\n'),
                        'r' => out.push('\r'),
                        't' => out.push('\t'),
                        'u' => {
                            if self.pos + 4 > self.chars.len() {
                                return Err("JSON \\u 转义截断".into());
                            }
                            let hex: String = self.chars[self.pos..self.pos + 4].iter().collect();
                            let cp = u32::from_str_radix(&hex, 16)
                                .map_err(|_| "JSON \\u 非法".to_string())?;
                            self.pos += 4;
                            out.push(char::from_u32(cp).ok_or("JSON \\u 非法码点")?);
                        }
                        _ => return Err("JSON 非法转义".into()),
                    }
                }
                c => out.push(c),
            }
        }
    }

    /// 若当前位置（跳过空白后）是字面量 `null`（后随非标识字符）则消费并返回 true。
    fn consume_null(&mut self) -> bool {
        self.ws();
        let lit = ['n', 'u', 'l', 'l'];
        if self.chars.len() >= self.pos + 4 && self.chars[self.pos..self.pos + 4] == lit {
            let end = self.pos + 4;
            let boundary = end == self.chars.len()
                || (!self.chars[end].is_ascii_alphanumeric() && self.chars[end] != '_');
            if boundary {
                self.pos = end;
                return true;
            }
        }
        false
    }

    /// `true`/`false` 字面量（带标识边界检查）；其它一律 `None`（由调用侧报 `Err`）。
    fn consume_bool(&mut self) -> Option<bool> {
        self.ws();
        for (lit, v) in [("true", true), ("false", false)] {
            let l: Vec<char> = lit.chars().collect();
            if self.chars.len() >= self.pos + l.len() && self.chars[self.pos..self.pos + l.len()] == l[..]
            {
                let end = self.pos + l.len();
                let boundary = end == self.chars.len()
                    || (!self.chars[end].is_ascii_alphanumeric() && self.chars[end] != '_');
                if boundary {
                    self.pos = end;
                    return Some(v);
                }
            }
        }
        None
    }

    /// `bool` 位：只认 `true`/`false`（`null` 由调用侧先 `consume_null` 处理；偏差 6）。
    fn parse_bool(&mut self) -> Result<bool, String> {
        self.consume_bool()
            .ok_or_else(|| format!("JSON 布尔期望 true/false（pos {}）", self.pos))
    }

    ///  consumed 数字原文（整数；小数/指数一并消费供字符串强制转换，见偏差 6 注）。
    fn parse_number_text(&mut self) -> Result<String, String> {
        self.ws();
        let start = self.pos;
        if self.chars.get(self.pos) == Some(&'-') {
            self.pos += 1;
        }
        let digits = self.pos;
        while let Some(c) = self.chars.get(self.pos) {
            if c.is_ascii_digit() {
                self.pos += 1;
            } else {
                break;
            }
        }
        if self.pos == digits {
            return Err(format!("JSON 期望数字（pos {}）", start));
        }
        // 小数/指数部分（字符串强制转换时保留原文；整数位由调用侧校验）。
        if self.chars.get(self.pos) == Some(&'.') {
            self.pos += 1;
            let frac = self.pos;
            while let Some(c) = self.chars.get(self.pos) {
                if c.is_ascii_digit() {
                    self.pos += 1;
                } else {
                    break;
                }
            }
            if self.pos == frac {
                return Err(format!("JSON 数字小数部分缺失（pos {}）", start));
            }
        }
        if matches!(self.chars.get(self.pos), Some('e') | Some('E')) {
            self.pos += 1;
            if matches!(self.chars.get(self.pos), Some('+') | Some('-')) {
                self.pos += 1;
            }
            let exp = self.pos;
            while let Some(c) = self.chars.get(self.pos) {
                if c.is_ascii_digit() {
                    self.pos += 1;
                } else {
                    break;
                }
            }
            if self.pos == exp {
                return Err(format!("JSON 数字指数部分缺失（pos {}）", start));
            }
        }
        Ok(self.chars[start..self.pos].iter().collect())
    }

    /// `long` 位：JSON 整数或纯数字字符串（实测 fastjson coercion，偏差 6）；
    /// 小数/指数/溢出 → `Err`。
    fn parse_i64(&mut self) -> Result<i64, String> {
        if self.peek() == Some('"') {
            let s = self.parse_string()?;
            return s
                .parse::<i64>()
                .map_err(|_| format!("JSON 整数 {:?} 非法", s));
        }
        let text = self.parse_number_text()?;
        if text.contains('.') || text.contains('e') || text.contains('E') {
            return Err(format!("JSON 整数位出现小数 {:?}", text));
        }
        text.parse::<i64>()
            .map_err(|_| format!("JSON 整数 {:?} 越界", text))
    }

    /// `int` 位：`parse_i64` + 范围收窄（Java `Integer` 32 位）。
    fn parse_i32(&mut self) -> Result<i32, String> {
        let v = self.parse_i64()?;
        i32::try_from(v).map_err(|_| format!("JSON 整数 {} 超出 int 范围", v))
    }

    /// 跳过任意 JSON 值（未知字段宽容，与 fastjson 行为一致；4.9.2 实测忽略新键）。
    fn skip_value(&mut self) -> Result<(), String> {
        match self.peek() {
            Some('"') => {
                self.parse_string()?;
                Ok(())
            }
            Some('{') => {
                self.pos += 1;
                if self.peek() == Some('}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.parse_string()?;
                    self.expect(':')?;
                    self.skip_value()?;
                    match self.peek() {
                        Some(',') => {
                            self.pos += 1;
                        }
                        Some('}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        other => return Err(format!("JSON 对象期望 ','/}}，实际 {:?}", other)),
                    }
                }
            }
            Some('[') => {
                self.pos += 1;
                if self.peek() == Some(']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_value()?;
                    match self.peek() {
                        Some(',') => {
                            self.pos += 1;
                        }
                        Some(']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        other => return Err(format!("JSON 数组期望 ','/]，实际 {:?}", other)),
                    }
                }
            }
            Some(_) => {
                // 数字/true/false/null：消费到分隔符
                while let Some(c) = self.chars.get(self.pos).copied() {
                    if c == ',' || c == '}' || c == ']' || c.is_whitespace() {
                        break;
                    }
                    self.pos += 1;
                }
                Ok(())
            }
            None => Err("JSON 值截断".into()),
        }
    }
}

// ---------------------------------------------------------------------------
// 对象体解析（游标级；顶层 from_json 包一层 end() 校验）
// ---------------------------------------------------------------------------

/// Java: `ProducerData.java:23-33` 反序列化（`groupName` 可 null；未知键跳过）。
fn parse_producer_data(cur: &mut JsonCursor) -> Result<ProducerData, String> {
    cur.expect('{')?;
    let mut group_name: Option<String> = None;
    let mut seen_group = false;
    if cur.peek() == Some('}') {
        cur.pos += 1;
        return Ok(ProducerData { group_name });
    }
    loop {
        let key = cur.parse_string()?;
        cur.expect(':')?;
        match key.as_str() {
            "groupName" => {
                if !seen_group {
                    seen_group = true;
                    if !cur.consume_null() {
                        group_name = Some(cur.parse_string()?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            _ => cur.skip_value()?,
        }
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some('}') => {
                cur.pos += 1;
                return Ok(ProducerData { group_name });
            }
            other => return Err(format!("JSON 对象期望 ','/}}，实际 {:?}", other)),
        }
    }
}

/// Java: `ConsumerData.java:27-82` 反序列化（枚举可 null；未知字符串 `Err`，偏差 3）。
fn parse_consumer_data(cur: &mut JsonCursor) -> Result<ConsumerData, String> {
    cur.expect('{')?;
    let mut data = ConsumerData::new();
    let mut seen = (false, false, false, false, false, false);
    if cur.peek() == Some('}') {
        cur.pos += 1;
        return Ok(data);
    }
    loop {
        let key = cur.parse_string()?;
        cur.expect(':')?;
        match key.as_str() {
            "groupName" => {
                if !seen.0 {
                    seen.0 = true;
                    if !cur.consume_null() {
                        data.group_name = Some(cur.parse_string()?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "consumeType" => {
                if !seen.1 {
                    seen.1 = true;
                    if !cur.consume_null() {
                        data.consume_type = Some(ConsumeType::parse(&cur.parse_string()?)?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "messageModel" => {
                if !seen.2 {
                    seen.2 = true;
                    if !cur.consume_null() {
                        data.message_model = Some(MessageModel::parse(&cur.parse_string()?)?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "consumeFromWhere" => {
                if !seen.3 {
                    seen.3 = true;
                    if !cur.consume_null() {
                        data.consume_from_where =
                            Some(ConsumeFromWhere::parse(&cur.parse_string()?)?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "subscriptionDataSet" => {
                if !seen.4 {
                    seen.4 = true;
                    if !cur.consume_null() {
                        data.subscription_data_set = parse_subscription_array(cur)?;
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "unitMode" => {
                if !seen.5 {
                    seen.5 = true;
                    if !cur.consume_null() {
                        data.unit_mode = cur.parse_bool()?;
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            _ => cur.skip_value()?,
        }
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some('}') => {
                cur.pos += 1;
                return Ok(data);
            }
            other => return Err(format!("JSON 对象期望 ','/}}，实际 {:?}", other)),
        }
    }
}

/// Java: `SubscriptionData.java:29-115` 反序列化（`filterClassSource` 不上线，无键可对）。
fn parse_subscription_data(cur: &mut JsonCursor) -> Result<SubscriptionData, String> {
    cur.expect('{')?;
    // 缺键默认值对齐字段初始化器：36 行 now / 37 行 "TAG"（偏差 5）。
    let mut data = SubscriptionData {
        class_filter_mode: false,
        topic: None,
        sub_string: None,
        tags_set: Vec::new(),
        code_set: Vec::new(),
        sub_version: now_millis(),
        expression_type: Some(EXPRESSION_TYPE_TAG.to_string()),
    };
    let mut seen = (false, false, false, false, false, false, false);
    if cur.peek() == Some('}') {
        cur.pos += 1;
        return Ok(data);
    }
    loop {
        let key = cur.parse_string()?;
        cur.expect(':')?;
        match key.as_str() {
            "classFilterMode" => {
                if !seen.0 {
                    seen.0 = true;
                    if !cur.consume_null() {
                        data.class_filter_mode = cur.parse_bool()?;
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "topic" => {
                if !seen.1 {
                    seen.1 = true;
                    if !cur.consume_null() {
                        data.topic = Some(cur.parse_string()?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "subString" => {
                if !seen.2 {
                    seen.2 = true;
                    if !cur.consume_null() {
                        data.sub_string = Some(cur.parse_string()?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "tagsSet" => {
                if !seen.3 {
                    seen.3 = true;
                    if !cur.consume_null() {
                        data.tags_set = parse_string_array(cur)?;
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "codeSet" => {
                if !seen.4 {
                    seen.4 = true;
                    if !cur.consume_null() {
                        data.code_set = parse_i32_array(cur)?;
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "subVersion" => {
                if !seen.5 {
                    seen.5 = true;
                    if !cur.consume_null() {
                        data.sub_version = cur.parse_i64()?;
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "expressionType" => {
                if !seen.6 {
                    seen.6 = true;
                    if cur.consume_null() {
                        data.expression_type = None; // 显式 null 覆盖 "TAG" 默认（实测）
                    } else {
                        data.expression_type = Some(cur.parse_string()?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            _ => cur.skip_value()?,
        }
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some('}') => {
                cur.pos += 1;
                return Ok(data);
            }
            other => return Err(format!("JSON 对象期望 ','/}}，实际 {:?}", other)),
        }
    }
}

/// Java: `HeartbeatData.java:27-56` 反序列化（`withoutSub` 双拼写宽容，偏差 1）。
fn parse_heartbeat_data(cur: &mut JsonCursor) -> Result<HeartbeatData, String> {
    cur.expect('{')?;
    let mut data = HeartbeatData::new();
    let mut seen = (false, false, false, false);
    if cur.peek() == Some('}') {
        cur.pos += 1;
        return Ok(data);
    }
    loop {
        let key = cur.parse_string()?;
        cur.expect(':')?;
        match key.as_str() {
            "clientID" => {
                if !seen.0 {
                    seen.0 = true;
                    if !cur.consume_null() {
                        data.client_id = Some(cur.parse_string()?);
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "producerDataSet" => {
                if !seen.1 {
                    seen.1 = true;
                    if !cur.consume_null() {
                        data.producer_data_set = parse_producer_array(cur)?;
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            "consumerDataSet" => {
                if !seen.2 {
                    seen.2 = true;
                    if !cur.consume_null() {
                        data.consumer_data_set = parse_consumer_array(cur)?;
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            // Java 字段名 `isWithoutSub`，线字节键 `withoutSub`（偏差 1）；两种都认。
            "withoutSub" | "isWithoutSub" => {
                if !seen.3 {
                    seen.3 = true;
                    if !cur.consume_null() {
                        data.without_sub = cur.parse_bool()?;
                    }
                } else {
                    cur.skip_value()?;
                }
            }
            _ => cur.skip_value()?, // 含 5.x `heartbeatFingerprint`（偏差 2）
        }
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some('}') => {
                cur.pos += 1;
                return Ok(data);
            }
            other => return Err(format!("JSON 对象期望 ','/}}，实际 {:?}", other)),
        }
    }
}

/// `tagsSet`（`Set<String>`）：字符串元素；数字元素按 fastjson 强制转字符串原文。
fn parse_string_array(cur: &mut JsonCursor) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    cur.expect('[')?;
    if cur.peek() == Some(']') {
        cur.pos += 1;
        return Ok(out);
    }
    loop {
        if cur.peek() == Some('"') {
            out.push(cur.parse_string()?);
        } else {
            match cur.peek() {
                Some(c) if c == '-' || c.is_ascii_digit() => out.push(cur.parse_number_text()?),
                other => return Err(format!("JSON 字符串数组元素非法，实际 {:?}", other)),
            }
        }
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some(']') => {
                cur.pos += 1;
                return Ok(out);
            }
            other => return Err(format!("JSON 数组期望 ','/]，实际 {:?}", other)),
        }
    }
}

/// `codeSet`（`Set<Integer>`）：整数或纯数字字符串（实测 coercion，偏差 6）。
fn parse_i32_array(cur: &mut JsonCursor) -> Result<Vec<i32>, String> {
    let mut out = Vec::new();
    cur.expect('[')?;
    if cur.peek() == Some(']') {
        cur.pos += 1;
        return Ok(out);
    }
    loop {
        out.push(cur.parse_i32()?);
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some(']') => {
                cur.pos += 1;
                return Ok(out);
            }
            other => return Err(format!("JSON 数组期望 ','/]，实际 {:?}", other)),
        }
    }
}

/// `producerDataSet`（`Set<ProducerData>`）：对象数组。
fn parse_producer_array(cur: &mut JsonCursor) -> Result<Vec<ProducerData>, String> {
    let mut out = Vec::new();
    cur.expect('[')?;
    if cur.peek() == Some(']') {
        cur.pos += 1;
        return Ok(out);
    }
    loop {
        out.push(parse_producer_data(cur)?);
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some(']') => {
                cur.pos += 1;
                return Ok(out);
            }
            other => return Err(format!("JSON 数组期望 ','/]，实际 {:?}", other)),
        }
    }
}

/// `consumerDataSet`（`Set<ConsumerData>`）：对象数组。
fn parse_consumer_array(cur: &mut JsonCursor) -> Result<Vec<ConsumerData>, String> {
    let mut out = Vec::new();
    cur.expect('[')?;
    if cur.peek() == Some(']') {
        cur.pos += 1;
        return Ok(out);
    }
    loop {
        out.push(parse_consumer_data(cur)?);
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some(']') => {
                cur.pos += 1;
                return Ok(out);
            }
            other => return Err(format!("JSON 数组期望 ','/]，实际 {:?}", other)),
        }
    }
}

/// `subscriptionDataSet`（`Set<SubscriptionData>`）：对象数组。
fn parse_subscription_array(cur: &mut JsonCursor) -> Result<Vec<SubscriptionData>, String> {
    let mut out = Vec::new();
    cur.expect('[')?;
    if cur.peek() == Some(']') {
        cur.pos += 1;
        return Ok(out);
    }
    loop {
        out.push(parse_subscription_data(cur)?);
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some(']') => {
                cur.pos += 1;
                return Ok(out);
            }
            other => return Err(format!("JSON 数组期望 ','/]，实际 {:?}", other)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 实测 FULL 黄金串：真实 4.9.2 类 + fastjson 产出（clientID/1 producer/1 consumer/1 sub）。
    /// 键序字母序；`filterClassSource` 被 `@JSONField(serialize=false)` 排除。
    /// 本移植输出在此基础上追加 5.3 形态的 `,"withoutSub":false`
    ///（4.9.2 无此字段；其解码器按 FWD-OK 实测忽略该键，可互通）。
    const FULL_GOLDEN: &str = "{\"clientID\":\"127.0.0.1@1234\",\"consumerDataSet\":[{\"consumeFromWhere\":\"CONSUME_FROM_LAST_OFFSET\",\"consumeType\":\"CONSUME_PASSIVELY\",\"groupName\":\"CG\",\"messageModel\":\"CLUSTERING\",\"subscriptionDataSet\":[{\"classFilterMode\":false,\"codeSet\":[123456],\"expressionType\":\"TAG\",\"subString\":\"*\",\"subVersion\":1700000000000,\"tagsSet\":[\"*\"],\"topic\":\"TopicTest\"}],\"unitMode\":false}],\"producerDataSet\":[{\"groupName\":\"PG\"}],\"withoutSub\":false}";

    /// 空心跳 5.3 形态黄金串：4.9.2 `EMPTY` 实测为
    /// `{"consumerDataSet":[],"producerDataSet":[]}`，本移植恒写 `withoutSub`
    ///（primitive 语义，Probe1 实测键序 clientID/consumerDataSet/producerDataSet/withoutSub）。
    const EMPTY_GOLDEN: &str = "{\"consumerDataSet\":[],\"producerDataSet\":[],\"withoutSub\":false}";

    fn full_heartbeat() -> HeartbeatData {
        HeartbeatData {
            client_id: Some("127.0.0.1@1234".to_string()),
            producer_data_set: vec![ProducerData {
                group_name: Some("PG".to_string()),
            }],
            consumer_data_set: vec![ConsumerData {
                group_name: Some("CG".to_string()),
                consume_type: Some(ConsumeType::ConsumePassively),
                message_model: Some(MessageModel::Clustering),
                consume_from_where: Some(ConsumeFromWhere::ConsumeFromLastOffset),
                subscription_data_set: vec![SubscriptionData {
                    class_filter_mode: false,
                    topic: Some("TopicTest".to_string()),
                    sub_string: Some("*".to_string()),
                    tags_set: vec!["*".to_string()],
                    code_set: vec![123456],
                    sub_version: 1_700_000_000_000,
                    expression_type: Some("TAG".to_string()),
                }],
                unit_mode: false,
            }],
            without_sub: false,
        }
    }

    /// Java: 空 `HeartbeatData` 编码黄金字节（4.9.2 `new HeartbeatData().toJson()` 实测
    /// `{"consumerDataSet":[],"producerDataSet":[]}` + 本移植恒写的 `withoutSub`）。
    #[test]
    fn golden_empty_heartbeat_encode() {
        assert_eq!(HeartbeatData::new().to_json(), EMPTY_GOLDEN);
        assert_eq!(HeartbeatData::new().to_json_bytes(), EMPTY_GOLDEN.as_bytes());
    }

    /// Java: 满心跳编码黄金字节（4.9.2 fastjson 产出 + 本移植恒写的 `withoutSub`）。
    #[test]
    fn golden_full_heartbeat_encode() {
        assert_eq!(full_heartbeat().to_json(), FULL_GOLDEN);
        // 4.9.2 原生字节（无 withoutSub 键）同样可解，得 without_sub=false。
        let v492 = HeartbeatData::from_json(
            "{\"clientID\":\"127.0.0.1@1234\",\"consumerDataSet\":[{\"consumeFromWhere\":\"CONSUME_FROM_LAST_OFFSET\",\"consumeType\":\"CONSUME_PASSIVELY\",\"groupName\":\"CG\",\"messageModel\":\"CLUSTERING\",\"subscriptionDataSet\":[{\"classFilterMode\":false,\"codeSet\":[123456],\"expressionType\":\"TAG\",\"subString\":\"*\",\"subVersion\":1700000000000,\"tagsSet\":[\"*\"],\"topic\":\"TopicTest\"}],\"unitMode\":false}],\"producerDataSet\":[{\"groupName\":\"PG\"}]}",
        )
        .expect("4.9.2 原生字节必须可解");
        assert!(!v492.without_sub);
        assert_eq!(v492.client_id.as_deref(), Some("127.0.0.1@1234"));
    }

    /// 1 producer + 1 consumer + 1 subscription 往返：解码断言结构、重编码逐字节一致。
    #[test]
    fn roundtrip_full_heartbeat() {
        let back = HeartbeatData::from_json(FULL_GOLDEN).expect("黄金串必须可解");
        assert_eq!(back, full_heartbeat());
        assert_eq!(back.to_json(), FULL_GOLDEN);
        // bytes 入口对称（对齐 RemotingSerializable#decode）。
        assert_eq!(
            HeartbeatData::from_json_bytes(FULL_GOLDEN.as_bytes()).expect("bytes 必须可解"),
            full_heartbeat()
        );
    }

    /// Java: fresh `ProducerData`/`ConsumerData` 编码形态（实测 `{}` /
    /// `{"subscriptionDataSet":[],"unitMode":false}`），可空枚举以 `None` 往返。
    #[test]
    fn fresh_producer_consumer_roundtrip() {
        assert_eq!(ProducerData::new().to_json(), "{}");
        assert_eq!(
            ConsumerData::new().to_json(),
            "{\"subscriptionDataSet\":[],\"unitMode\":false}"
        );
        let back = ConsumerData::from_json("{\"subscriptionDataSet\":[],\"unitMode\":false}")
            .expect("fresh 形态必须可解");
        assert_eq!(back, ConsumerData::new());
        assert!(back.consume_type.is_none());
    }

    /// 坏 JSON → `Err`（截断/类型错配/尾部多余字符；Java 侧同样抛错）。
    #[test]
    fn bad_json_rejected() {
        for bad in [
            "",
            "   ",
            "{",
            "{\"clientID\":",
            "{\"clientID\":\"x\",}",
            "{\"clientID\":\"x\"}trailing",
            "{\"clientID\":\"x\"} {",
            "null",
            "42",
            "\"str\"",
            "[1,2]",
            "{\"clientID\":5}",
            "{\"consumerDataSet\":{}}",
            "{\"withoutSub\":\"yes\"}",
            "{\"consumerDataSet\":[{\"subscriptionDataSet\":[{\"subVersion\":1.5}]}]}",
        ] {
            assert!(
                HeartbeatData::from_json(bad).is_err(),
                "应当拒绝: {}",
                bad
            );
        }
        assert!(HeartbeatData::from_json_bytes(&[0xFF, 0xFE]).is_err());
    }

    /// 未知 `consumeType` → `Err`（FAIL-CLOSED；`"PULL"` 是 `typeCN` 陷阱，
    /// 线字节只认 `name()`；Java fastjson 会置 null，偏差 3）。
    #[test]
    fn unknown_consume_type_rejected() {
        let bad = "{\"groupName\":\"CG\",\"consumeType\":\"PULL\",\"subscriptionDataSet\":[],\"unitMode\":false}";
        assert!(ConsumerData::from_json(bad).is_err());
        let bad2 = bad.replace("PULL", "CONSUME_SOMETHING_NEW");
        assert!(ConsumerData::from_json(&bad2).is_err());
        // 合法名全过（含 6 种 ConsumeFromWhere 与两种 MessageModel）。
        for (ct, mm, cfw) in [
            ("CONSUME_ACTIVELY", "BROADCASTING", "CONSUME_FROM_FIRST_OFFSET"),
            (
                "CONSUME_PASSIVELY",
                "CLUSTERING",
                "CONSUME_FROM_LAST_OFFSET_AND_FROM_MIN_WHEN_BOOT_FIRST",
            ),
            ("CONSUME_ACTIVELY", "CLUSTERING", "CONSUME_FROM_MIN_OFFSET"),
            ("CONSUME_PASSIVELY", "BROADCASTING", "CONSUME_FROM_MAX_OFFSET"),
            ("CONSUME_ACTIVELY", "BROADCASTING", "CONSUME_FROM_TIMESTAMP"),
            ("CONSUME_PASSIVELY", "CLUSTERING", "CONSUME_FROM_LAST_OFFSET"),
        ] {
            let ok = format!(
                "{{\"consumeType\":\"{}\",\"messageModel\":\"{}\",\"consumeFromWhere\":\"{}\",\"subscriptionDataSet\":[],\"unitMode\":false}}",
                ct, mm, cfw
            );
            ConsumerData::from_json(&ok).expect("合法枚举名必须可解");
        }
    }

    /// `withoutSub` 缺键 → `false`（对齐 4.9.2 无该字段的线字节）；
    /// 两种拼写均认（fastjson 字段回退实测）；未知键（含 5.x `heartbeatFingerprint`）忽略。
    #[test]
    fn without_sub_and_unknown_keys() {
        let v = HeartbeatData::from_json(
            "{\"clientID\":\"c\",\"producerDataSet\":[],\"consumerDataSet\":[],\"heartbeatFingerprint\":7}",
        )
        .expect("未知键必须跳过");
        assert!(!v.without_sub);
        assert_eq!(v.client_id.as_deref(), Some("c"));

        let v2 = HeartbeatData::from_json(
            "{\"consumerDataSet\":[],\"producerDataSet\":[],\"withoutSub\":true}",
        )
        .expect("withoutSub 必须可解");
        assert!(v2.without_sub);

        let v3 = HeartbeatData::from_json(
            "{\"consumerDataSet\":[],\"producerDataSet\":[],\"isWithoutSub\":true}",
        )
        .expect("isWithoutSub 拼写必须宽容");
        assert!(v3.without_sub);

        // true 往返保持。
        let mut hb = HeartbeatData::new();
        hb.without_sub = true;
        assert!(hb.to_json().ends_with(",\"withoutSub\":true}"));
        assert_eq!(
            HeartbeatData::from_json(&hb.to_json()).expect("往返").without_sub,
            true
        );
    }

    /// `expressionType` 缺键 → `"TAG"`（37 行初始化器），显式 null → `None`（实测覆盖）。
    #[test]
    fn expression_type_default_and_null() {
        let v = SubscriptionData::from_json(
            "{\"classFilterMode\":false,\"codeSet\":[],\"subVersion\":7,\"tagsSet\":[]}",
        )
        .expect("缺键可解");
        assert_eq!(v.expression_type.as_deref(), Some("TAG"));
        let n = SubscriptionData::from_json(
            "{\"classFilterMode\":false,\"codeSet\":[],\"subVersion\":7,\"tagsSet\":[],\"expressionType\":null}",
        )
        .expect("显式 null 可解");
        assert!(n.expression_type.is_none());
    }

    /// 转义往返：引号/反斜杠/控制字符/CJK（与 kvconfig 同转义表）。
    #[test]
    fn escaping_roundtrip() {
        let mut hb = HeartbeatData::new();
        hb.client_id = Some("a\"b\\c\n\td\u{0001}中文".to_string());
        let text = hb.to_json();
        assert!(text.contains("\\\"") && text.contains("\\\\") && text.contains("\\n"));
        assert_eq!(
            HeartbeatData::from_json(&text).expect("往返").client_id,
            hb.client_id
        );
    }
}
