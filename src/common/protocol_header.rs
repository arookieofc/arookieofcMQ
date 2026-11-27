//! common/protocol_header —— Wave C2 header 全家桶。
//!
//! 4.9.2 tag `common/src/main/java/org/apache/rocketmq/common/protocol/header/`
//! 全表 81 文件普查（`rocketmq-all-4.9.2` tag，`git ls-tree` 计数 81）：
//!
//! - 已落地（本文件不再重复建模，行号/位置见注）：
//!   - `ResetOffsetRequestHeader` → `broker::admin_processor`
//!     （222 直转形态）；
//!   - `GetConsumerStatusRequestHeader` → `broker::admin_processor`
//!     （223 直转形态）；
//!   - `ReplyMessageRequestHeader` → `common::mix_all`（broker→client 326
//!     推送子集十字段；SEND 侧四字段偏差见該处注记）；
//!   - `EndTransactionRequestHeader` → `store::transaction`
//!    （含 `commitOrRollback` 精确相等 `checkFields`）；
//!   - `CheckTransactionStateRequestHeader` → `store::transaction`
//!    （`checkFields` 空实现）；
//!   - `SendMessageRequestHeader[V2]` 主链解析 → `broker::processor`
//!     私有 `SendMessageHeader` + `parse_send_header`（V1/V2 长短键兼容），
//!     本文件另提供对外的完整请求/响应类型（见下）；
//!   - `PullMessageRequestHeader` 主链解析 → `broker::processor` 内联 ext 读取，
//!     本文件提供完整类型；
//! - 非 header（`extends RemotingSerializable`，走 body 而非 extFields）：
//!   - `GetConsumerListByGroupResponseBody`、`GetBrokerClusterAclConfigResponseBody`
//!     —— body 负载类型，不实现 `CommandCustomHeader`，此处不建模；
//! - 其余 73 个 `CommandCustomHeader`（含空实现与 `*ResponseHeader`）
//!   在本文件逐个建模：字段 + 缺省 + `@CFNotNull` 对应解码校验，接 C1
//!   `CommandCustomHeader` trait（解码规则见该 trait 文档：缺 `@CFNotNull` 键
//!   → `Err("<field> is null")`；有值但解析失败 → `Err("<field> format wrong")`；
//!   填充后调 `check_fields()`）。
//!
//! 缺省口径（与仓内既有实现一致）：
//! - `@CFNotNull` String 缺键 → `Err`；空串允许透传
//!   （`store::transaction` 先例；Java 反射对空串同样不抛）；
//! - `@CFNotNull` 数值（`Integer/Long` 盒装）缺键或解析失败 → `Err`；
//! - `@CFNotNull` 原生 `long/int/boolean` 缺键取 `0`/`false`
//!   （`broker::admin_processor::ResetOffsetRequestHeader` 先例，
//!   与 Java 字段初值同义）；
//! - `@CFNullable` / 无注解 String → `Option<String>`（缺键 `None`）；
//! - `@CFNullable` / 无注解 `Integer/Long` → `Option<i32/i64>`；
//!   无注解原生数值/布尔 → `0`/`false`；
//! - 布尔一律 `Boolean.parseBoolean` 语义（大小写不敏感的 `"true"` 为真，
//!   其余为假，永不抛错）；
//! - `to_ext_fields` 对齐 `makeCustomHeaderToNet`（`RemotingCommand.java:371`）：
//!   null（`None`）字段跳过不写，其余 `toString` 字符串化
//!   （原生 `false`/`0` 照写 `"false"`/`"0"`）。

use std::collections::HashMap;

use crate::remoting::command::{CommandCustomHeader, RemotingCommand};

// ---------------------------------------------------------------------------
// 解码基元
// ---------------------------------------------------------------------------

/// `@CFNotNull` String：缺键 → `Err("<key> is null")`。
fn req_str(cmd: &RemotingCommand, key: &str) -> Result<String, String> {
    cmd.get_ext_field(key)
        .map(|s| s.to_string())
        .ok_or_else(|| format!("{} is null", key))
}

/// `@CFNotNull` 盒装整数：缺键 → `Err`；解析失败 → `Err("<key> format wrong")`。
fn req_i32(cmd: &RemotingCommand, key: &str) -> Result<i32, String> {
    req_str(cmd, key)?
        .parse::<i32>()
        .map_err(|_| format!("{} format wrong", key))
}

/// `@CFNotNull` 盒装长整数：同上。
fn req_i64(cmd: &RemotingCommand, key: &str) -> Result<i64, String> {
    req_str(cmd, key)?
        .parse::<i64>()
        .map_err(|_| format!("{} format wrong", key))
}

/// `@CFNotNull` 盒装布尔：缺键 → `Err`；`Boolean.parseBoolean` 语义（永不抛错）。
fn req_bool(cmd: &RemotingCommand, key: &str) -> Result<bool, String> {
    Ok(parse_bool(&req_str(cmd, key)?))
}

/// `Boolean.parseBoolean` 语义：大小写不敏感的 `"true"` 为真。
fn parse_bool(s: &str) -> bool {
    s.eq_ignore_ascii_case("true")
}

/// 无注解/`@CFNullable` String：缺键 → `None`。
fn opt_str(cmd: &RemotingCommand, key: &str) -> Option<String> {
    cmd.get_ext_field(key).map(|s| s.to_string())
}

/// 无注解/`@CFNullable` 盒装整数：缺键 → `None`；有值但非法 → `Err`。
fn opt_i32(cmd: &RemotingCommand, key: &str) -> Result<Option<i32>, String> {
    match cmd.get_ext_field(key) {
        None => Ok(None),
        Some(v) => v
            .parse::<i32>()
            .map(Some)
            .map_err(|_| format!("{} format wrong", key)),
    }
}

/// 原生数值缺省 `0`（Java 字段初值同义）：缺键 → `0`；有值但非法 → `Err`。
fn get_i32(cmd: &RemotingCommand, key: &str) -> Result<i32, String> {
    match cmd.get_ext_field(key) {
        None => Ok(0),
        Some(v) => v
            .parse::<i32>()
            .map_err(|_| format!("{} format wrong", key)),
    }
}

/// 原生长整数缺省 `0`：同上。
fn get_i64(cmd: &RemotingCommand, key: &str) -> Result<i64, String> {
    match cmd.get_ext_field(key) {
        None => Ok(0),
        Some(v) => v
            .parse::<i64>()
            .map_err(|_| format!("{} format wrong", key)),
    }
}

/// 原生/`@CFNullable` 布尔：缺键 → `false`（`parseBoolean` 永不抛错）。
fn get_bool(cmd: &RemotingCommand, key: &str) -> bool {
    cmd.get_ext_field(key).map(parse_bool).unwrap_or(false)
}

fn put_opt(fields: &mut HashMap<String, String>, key: &str, v: &Option<String>) {
    if let Some(s) = v {
        fields.insert(key.to_string(), s.clone());
    }
}

fn put_opt_i32(fields: &mut HashMap<String, String>, key: &str, v: &Option<i32>) {
    if let Some(n) = v {
        fields.insert(key.to_string(), n.to_string());
    }
}

// ---------------------------------------------------------------------------
// SendMessage 主链（V1 / V2 / Response）
// ---------------------------------------------------------------------------

/// Java: `SendMessageRequestHeader`（`SendMessageRequestHeader.java` 全文）。
/// `broker::processor::parse_send_header` 已做 V1/V2 长短键兼容解析并实际接线；
/// 本类型为对外的完整请求头（含 `maxReconsumeTimes`），线字节键名与 Java 一致。
#[derive(Debug, Clone, PartialEq)]
pub struct SendMessageRequestHeader {
    /// Java: `producerGroup`（`@CFNotNull`）
    pub producer_group: String,
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `defaultTopic`（`@CFNotNull`）
    pub default_topic: String,
    /// Java: `defaultTopicQueueNums`（`@CFNotNull`）
    pub default_topic_queue_nums: i32,
    /// Java: `queueId`（`@CFNotNull`）
    pub queue_id: i32,
    /// Java: `sysFlag`（`@CFNotNull`）
    pub sys_flag: i32,
    /// Java: `bornTimestamp`（`@CFNotNull`）
    pub born_timestamp: i64,
    /// Java: `flag`（`@CFNotNull`）
    pub flag: i32,
    /// Java: `properties`（`@CFNullable`）
    pub properties: Option<String>,
    /// Java: `reconsumeTimes`（`@CFNullable`）
    pub reconsume_times: Option<i32>,
    /// Java: `unitMode`（`@CFNullable`，缺省 `false`）
    pub unit_mode: bool,
    /// Java: `batch`（`@CFNullable`，缺省 `false`）
    pub batch: bool,
    /// Java: `maxReconsumeTimes`（无注解；`getVersion > V3_4_9` 才采信，
    /// 本机协议 version 恒 0，见 `processor::parse_send_header` 注）
    pub max_reconsume_times: Option<i32>,
}

impl SendMessageRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            producer_group: req_str(cmd, "producerGroup")?,
            topic: req_str(cmd, "topic")?,
            default_topic: req_str(cmd, "defaultTopic")?,
            default_topic_queue_nums: req_i32(cmd, "defaultTopicQueueNums")?,
            queue_id: req_i32(cmd, "queueId")?,
            sys_flag: req_i32(cmd, "sysFlag")?,
            born_timestamp: req_i64(cmd, "bornTimestamp")?,
            flag: req_i32(cmd, "flag")?,
            properties: opt_str(cmd, "properties"),
            reconsume_times: opt_i32(cmd, "reconsumeTimes")?,
            unit_mode: get_bool(cmd, "unitMode"),
            batch: get_bool(cmd, "batch"),
            max_reconsume_times: opt_i32(cmd, "maxReconsumeTimes")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("producerGroup".to_string(), self.producer_group.clone());
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("defaultTopic".to_string(), self.default_topic.clone());
        fields.insert(
            "defaultTopicQueueNums".to_string(),
            self.default_topic_queue_nums.to_string(),
        );
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields.insert("sysFlag".to_string(), self.sys_flag.to_string());
        fields.insert("bornTimestamp".to_string(), self.born_timestamp.to_string());
        fields.insert("flag".to_string(), self.flag.to_string());
        put_opt(&mut fields, "properties", &self.properties);
        put_opt_i32(&mut fields, "reconsumeTimes", &self.reconsume_times);
        fields.insert("unitMode".to_string(), self.unit_mode.to_string());
        fields.insert("batch".to_string(), self.batch.to_string());
        put_opt_i32(&mut fields, "maxReconsumeTimes", &self.max_reconsume_times);
        fields
    }

    /// Java: `SendMessageRequestHeaderV2#createSendMessageRequestHeaderV1`
    /// （57-72 行）：短键 `a..m` → 长名 V1。
    /// 偏差上报：Java 工厂方法注释把 `l` 写作 `consumeRetryTimes`，
    /// 以方法体映射（`l ↔ maxReconsumeTimes`）为准，此处同。
    pub fn from_v2(v2: &SendMessageRequestHeaderV2) -> Self {
        Self {
            producer_group: v2.a.clone(),
            topic: v2.b.clone(),
            default_topic: v2.c.clone(),
            default_topic_queue_nums: v2.d,
            queue_id: v2.e,
            sys_flag: v2.f,
            born_timestamp: v2.g,
            flag: v2.h,
            properties: v2.i.clone(),
            reconsume_times: v2.j,
            unit_mode: v2.k,
            batch: v2.m,
            max_reconsume_times: v2.l,
        }
    }

    /// Java: `SendMessageRequestHeaderV2#createSendMessageRequestHeaderV2`
    /// （74-91 行）：长名 V1 → 短键 `a..m`。
    pub fn to_v2(&self) -> SendMessageRequestHeaderV2 {
        SendMessageRequestHeaderV2 {
            a: self.producer_group.clone(),
            b: self.topic.clone(),
            c: self.default_topic.clone(),
            d: self.default_topic_queue_nums,
            e: self.queue_id,
            f: self.sys_flag,
            g: self.born_timestamp,
            h: self.flag,
            i: self.properties.clone(),
            j: self.reconsume_times,
            k: self.unit_mode,
            l: self.max_reconsume_times,
            m: self.batch,
        }
    }
}

impl CommandCustomHeader for SendMessageRequestHeader {
    /// Java: `checkFields()` 为空实现（`SendMessageRequestHeader.java` 原文）。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `SendMessageRequestHeaderV2`（`SendMessageRequestHeaderV2.java` 全文）——
/// 短键 `a..m` 形态（`SEND_MESSAGE_V2`），字段注释的原文映射见 `from_v2`。
#[derive(Debug, Clone, PartialEq)]
pub struct SendMessageRequestHeaderV2 {
    /// Java: `a` = producerGroup（`@CFNotNull`）
    pub a: String,
    /// Java: `b` = topic（`@CFNotNull`）
    pub b: String,
    /// Java: `c` = defaultTopic（`@CFNotNull`）
    pub c: String,
    /// Java: `d` = defaultTopicQueueNums（`@CFNotNull`）
    pub d: i32,
    /// Java: `e` = queueId（`@CFNotNull`）
    pub e: i32,
    /// Java: `f` = sysFlag（`@CFNotNull`）
    pub f: i32,
    /// Java: `g` = bornTimestamp（`@CFNotNull`）
    pub g: i64,
    /// Java: `h` = flag（`@CFNotNull`）
    pub h: i32,
    /// Java: `i` = properties（`@CFNullable`）
    pub i: Option<String>,
    /// Java: `j` = reconsumeTimes（`@CFNullable`）
    pub j: Option<i32>,
    /// Java: `k` = unitMode（`@CFNullable`）
    pub k: bool,
    /// Java: `l` = maxReconsumeTimes（无注解；注释误写 consumeRetryTimes）
    pub l: Option<i32>,
    /// Java: `m` = batch（`@CFNullable`）
    pub m: bool,
}

impl SendMessageRequestHeaderV2 {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            a: req_str(cmd, "a")?,
            b: req_str(cmd, "b")?,
            c: req_str(cmd, "c")?,
            d: req_i32(cmd, "d")?,
            e: req_i32(cmd, "e")?,
            f: req_i32(cmd, "f")?,
            g: req_i64(cmd, "g")?,
            h: req_i32(cmd, "h")?,
            i: opt_str(cmd, "i"),
            j: opt_i32(cmd, "j")?,
            k: get_bool(cmd, "k"),
            l: opt_i32(cmd, "l")?,
            m: get_bool(cmd, "m"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("a".to_string(), self.a.clone());
        fields.insert("b".to_string(), self.b.clone());
        fields.insert("c".to_string(), self.c.clone());
        fields.insert("d".to_string(), self.d.to_string());
        fields.insert("e".to_string(), self.e.to_string());
        fields.insert("f".to_string(), self.f.to_string());
        fields.insert("g".to_string(), self.g.to_string());
        fields.insert("h".to_string(), self.h.to_string());
        put_opt(&mut fields, "i", &self.i);
        put_opt_i32(&mut fields, "j", &self.j);
        fields.insert("k".to_string(), self.k.to_string());
        put_opt_i32(&mut fields, "l", &self.l);
        fields.insert("m".to_string(), self.m.to_string());
        fields
    }

    /// Java: `createSendMessageRequestHeaderV1`（57-72 行）。
    pub fn to_v1(&self) -> SendMessageRequestHeader {
        SendMessageRequestHeader::from_v2(self)
    }
}

impl CommandCustomHeader for SendMessageRequestHeaderV2 {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `SendMessageResponseHeader`（`SendMessageResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct SendMessageResponseHeader {
    /// Java: `msgId`（`@CFNotNull`）
    pub msg_id: String,
    /// Java: `queueId`（`@CFNotNull`）
    pub queue_id: i32,
    /// Java: `queueOffset`（`@CFNotNull`）
    pub queue_offset: i64,
    /// Java: `transactionId`（无注解）
    pub transaction_id: Option<String>,
}

impl SendMessageResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            msg_id: req_str(cmd, "msgId")?,
            queue_id: req_i32(cmd, "queueId")?,
            queue_offset: req_i64(cmd, "queueOffset")?,
            transaction_id: opt_str(cmd, "transactionId"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("msgId".to_string(), self.msg_id.clone());
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields.insert("queueOffset".to_string(), self.queue_offset.to_string());
        put_opt(&mut fields, "transactionId", &self.transaction_id);
        fields
    }
}

impl CommandCustomHeader for SendMessageResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// PullMessage 主链
// ---------------------------------------------------------------------------

/// Java: `PullMessageRequestHeader`（`PullMessageRequestHeader.java` 全文）。
/// `broker::processor` 拉取链路已内联解析同名字段并实际接线；
/// 本类型为完整的头建模（含 `subVersion`/`expressionType`），线字节键名一致。
#[derive(Debug, Clone, PartialEq)]
pub struct PullMessageRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `queueId`（`@CFNotNull`）
    pub queue_id: i32,
    /// Java: `queueOffset`（`@CFNotNull`）
    pub queue_offset: i64,
    /// Java: `maxMsgNums`（`@CFNotNull`）
    pub max_msg_nums: i32,
    /// Java: `sysFlag`（`@CFNotNull`）
    pub sys_flag: i32,
    /// Java: `commitOffset`（`@CFNotNull`）
    pub commit_offset: i64,
    /// Java: `suspendTimeoutMillis`（`@CFNotNull`）
    pub suspend_timeout_millis: i64,
    /// Java: `subscription`（`@CFNullable`）
    pub subscription: Option<String>,
    /// Java: `subVersion`（`@CFNotNull`）
    pub sub_version: i64,
    /// Java: `expressionType`（无注解）
    pub expression_type: Option<String>,
}

impl PullMessageRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
            topic: req_str(cmd, "topic")?,
            queue_id: req_i32(cmd, "queueId")?,
            queue_offset: req_i64(cmd, "queueOffset")?,
            max_msg_nums: req_i32(cmd, "maxMsgNums")?,
            sys_flag: req_i32(cmd, "sysFlag")?,
            commit_offset: req_i64(cmd, "commitOffset")?,
            suspend_timeout_millis: req_i64(cmd, "suspendTimeoutMillis")?,
            subscription: opt_str(cmd, "subscription"),
            sub_version: req_i64(cmd, "subVersion")?,
            expression_type: opt_str(cmd, "expressionType"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields.insert("queueOffset".to_string(), self.queue_offset.to_string());
        fields.insert("maxMsgNums".to_string(), self.max_msg_nums.to_string());
        fields.insert("sysFlag".to_string(), self.sys_flag.to_string());
        fields.insert("commitOffset".to_string(), self.commit_offset.to_string());
        fields.insert(
            "suspendTimeoutMillis".to_string(),
            self.suspend_timeout_millis.to_string(),
        );
        put_opt(&mut fields, "subscription", &self.subscription);
        fields.insert("subVersion".to_string(), self.sub_version.to_string());
        put_opt(&mut fields, "expressionType", &self.expression_type);
        fields
    }
}

impl CommandCustomHeader for PullMessageRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `PullMessageResponseHeader`（`PullMessageResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct PullMessageResponseHeader {
    /// Java: `suggestWhichBrokerId`（`@CFNotNull`）
    pub suggest_which_broker_id: i64,
    /// Java: `nextBeginOffset`（`@CFNotNull`）
    pub next_begin_offset: i64,
    /// Java: `minOffset`（`@CFNotNull`）
    pub min_offset: i64,
    /// Java: `maxOffset`（`@CFNotNull`）
    pub max_offset: i64,
}

impl PullMessageResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            suggest_which_broker_id: req_i64(cmd, "suggestWhichBrokerId")?,
            next_begin_offset: req_i64(cmd, "nextBeginOffset")?,
            min_offset: req_i64(cmd, "minOffset")?,
            max_offset: req_i64(cmd, "maxOffset")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert(
            "suggestWhichBrokerId".to_string(),
            self.suggest_which_broker_id.to_string(),
        );
        fields.insert(
            "nextBeginOffset".to_string(),
            self.next_begin_offset.to_string(),
        );
        fields.insert("minOffset".to_string(), self.min_offset.to_string());
        fields.insert("maxOffset".to_string(), self.max_offset.to_string());
        fields
    }
}

impl CommandCustomHeader for PullMessageResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 事务回查响应面
// ---------------------------------------------------------------------------

/// Java: `CheckTransactionStateResponseHeader`
/// （`CheckTransactionStateResponseHeader.java` 全文）——client 回查应答。
/// 注意与 `EndTransactionRequestHeader` 的区别：此处仅接受 COMMIT/ROLLBACK，
/// NOT 在此非法（Java `checkFields` 38-50 行只放行两种）。
#[derive(Debug, Clone, PartialEq)]
pub struct CheckTransactionStateResponseHeader {
    /// Java: `producerGroup`（`@CFNotNull`）
    pub producer_group: String,
    /// Java: `tranStateTableOffset`（`@CFNotNull`）
    pub tran_state_table_offset: i64,
    /// Java: `commitLogOffset`（`@CFNotNull`）
    pub commit_log_offset: i64,
    /// Java: `commitOrRollback`（`@CFNotNull`；仅 COMMIT/ROLLBACK 合法）
    pub commit_or_rollback: i32,
}

impl CheckTransactionStateResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            producer_group: req_str(cmd, "producerGroup")?,
            tran_state_table_offset: req_i64(cmd, "tranStateTableOffset")?,
            commit_log_offset: req_i64(cmd, "commitLogOffset")?,
            commit_or_rollback: req_i32(cmd, "commitOrRollback")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("producerGroup".to_string(), self.producer_group.clone());
        fields.insert(
            "tranStateTableOffset".to_string(),
            self.tran_state_table_offset.to_string(),
        );
        fields.insert(
            "commitLogOffset".to_string(),
            self.commit_log_offset.to_string(),
        );
        fields.insert(
            "commitOrRollback".to_string(),
            self.commit_or_rollback.to_string(),
        );
        fields
    }
}

impl CommandCustomHeader for CheckTransactionStateResponseHeader {
    /// Java: `checkFields()`（`CheckTransactionStateResponseHeader.java:38-50`）——
    /// 仅 `TRANSACTION_COMMIT_TYPE` / `TRANSACTION_ROLLBACK_TYPE` 放行，
    /// 其余（含 NOT）抛 `RemotingCommandException("commitOrRollback field wrong")`。
    fn check_fields(&self) -> Result<(), String> {
        if self.commit_or_rollback != crate::common::message::message_sys_flag::TRANSACTION_COMMIT_TYPE
            && self.commit_or_rollback
                != crate::common::message::message_sys_flag::TRANSACTION_ROLLBACK_TYPE
        {
            return Err("commitOrRollback field wrong".to_string());
        }
        Ok(())
    }
}

/// Java: `EndTransactionResponseHeader`（`EndTransactionResponseHeader.java` 全文）——空头。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EndTransactionResponseHeader;

impl EndTransactionResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self;
        header.check_fields()?;
        let _ = cmd;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        HashMap::new()
    }
}

impl CommandCustomHeader for EndTransactionResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 位点链：Update/QueryConsumerOffset、SearchOffset、Max/Min/Earliest、
// ViewMessage、QueryMessage、QueryConsumeQueue
// ---------------------------------------------------------------------------

/// Java: `UpdateConsumerOffsetRequestHeader`
/// （`UpdateConsumerOffsetRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateConsumerOffsetRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `queueId`（`@CFNotNull`）
    pub queue_id: i32,
    /// Java: `commitOffset`（`@CFNotNull`）
    pub commit_offset: i64,
}

impl UpdateConsumerOffsetRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
            topic: req_str(cmd, "topic")?,
            queue_id: req_i32(cmd, "queueId")?,
            commit_offset: req_i64(cmd, "commitOffset")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields.insert("commitOffset".to_string(), self.commit_offset.to_string());
        fields
    }
}

impl CommandCustomHeader for UpdateConsumerOffsetRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `UpdateConsumerOffsetResponseHeader`
/// （`UpdateConsumerOffsetResponseHeader.java` 全文）——空头。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct UpdateConsumerOffsetResponseHeader;

impl UpdateConsumerOffsetResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let _ = cmd;
        Ok(Self)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        HashMap::new()
    }
}

impl CommandCustomHeader for UpdateConsumerOffsetResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryConsumerOffsetRequestHeader`
/// （`QueryConsumerOffsetRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryConsumerOffsetRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `queueId`（`@CFNotNull`）
    pub queue_id: i32,
}

impl QueryConsumerOffsetRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
            topic: req_str(cmd, "topic")?,
            queue_id: req_i32(cmd, "queueId")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields
    }
}

impl CommandCustomHeader for QueryConsumerOffsetRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryConsumerOffsetResponseHeader`
/// （`QueryConsumerOffsetResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryConsumerOffsetResponseHeader {
    /// Java: `offset`（`@CFNotNull`）
    pub offset: i64,
}

impl QueryConsumerOffsetResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            offset: req_i64(cmd, "offset")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("offset".to_string(), self.offset.to_string());
        fields
    }
}

impl CommandCustomHeader for QueryConsumerOffsetResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `SearchOffsetRequestHeader`（`SearchOffsetRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct SearchOffsetRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `queueId`（`@CFNotNull`）
    pub queue_id: i32,
    /// Java: `timestamp`（`@CFNotNull`）
    pub timestamp: i64,
}

impl SearchOffsetRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
            queue_id: req_i32(cmd, "queueId")?,
            timestamp: req_i64(cmd, "timestamp")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields.insert("timestamp".to_string(), self.timestamp.to_string());
        fields
    }
}

impl CommandCustomHeader for SearchOffsetRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `SearchOffsetResponseHeader`
/// （`SearchOffsetResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct SearchOffsetResponseHeader {
    /// Java: `offset`（`@CFNotNull`）
    pub offset: i64,
}

impl SearchOffsetResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            offset: req_i64(cmd, "offset")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("offset".to_string(), self.offset.to_string());
        fields
    }
}

impl CommandCustomHeader for SearchOffsetResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetMaxOffsetRequestHeader`（`GetMaxOffsetRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetMaxOffsetRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `queueId`（`@CFNotNull`）
    pub queue_id: i32,
}

impl GetMaxOffsetRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
            queue_id: req_i32(cmd, "queueId")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields
    }
}

impl CommandCustomHeader for GetMaxOffsetRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetMaxOffsetResponseHeader`
/// （`GetMaxOffsetResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetMaxOffsetResponseHeader {
    /// Java: `offset`（`@CFNotNull`）
    pub offset: i64,
}

impl GetMaxOffsetResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            offset: req_i64(cmd, "offset")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("offset".to_string(), self.offset.to_string());
        fields
    }
}

impl CommandCustomHeader for GetMaxOffsetResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetMinOffsetRequestHeader`（`GetMinOffsetRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetMinOffsetRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `queueId`（`@CFNotNull`）
    pub queue_id: i32,
}

impl GetMinOffsetRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
            queue_id: req_i32(cmd, "queueId")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields
    }
}

impl CommandCustomHeader for GetMinOffsetRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetMinOffsetResponseHeader`
/// （`GetMinOffsetResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetMinOffsetResponseHeader {
    /// Java: `offset`（`@CFNotNull`）
    pub offset: i64,
}

impl GetMinOffsetResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            offset: req_i64(cmd, "offset")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("offset".to_string(), self.offset.to_string());
        fields
    }
}

impl CommandCustomHeader for GetMinOffsetResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetEarliestMsgStoretimeRequestHeader`
/// （`GetEarliestMsgStoretimeRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetEarliestMsgStoretimeRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `queueId`（`@CFNotNull`）
    pub queue_id: i32,
}

impl GetEarliestMsgStoretimeRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
            queue_id: req_i32(cmd, "queueId")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields
    }
}

impl CommandCustomHeader for GetEarliestMsgStoretimeRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetEarliestMsgStoretimeResponseHeader`
/// （`GetEarliestMsgStoretimeResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetEarliestMsgStoretimeResponseHeader {
    /// Java: `timestamp`（`@CFNotNull`）
    pub timestamp: i64,
}

impl GetEarliestMsgStoretimeResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            timestamp: req_i64(cmd, "timestamp")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("timestamp".to_string(), self.timestamp.to_string());
        fields
    }
}

impl CommandCustomHeader for GetEarliestMsgStoretimeResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `ViewMessageRequestHeader`（`ViewMessageRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct ViewMessageRequestHeader {
    /// Java: `offset`（`@CFNotNull`）
    pub offset: i64,
}

impl ViewMessageRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            offset: req_i64(cmd, "offset")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("offset".to_string(), self.offset.to_string());
        fields
    }
}

impl CommandCustomHeader for ViewMessageRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `ViewMessageResponseHeader`
/// （`ViewMessageResponseHeader.java` 全文）——空头。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ViewMessageResponseHeader;

impl ViewMessageResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let _ = cmd;
        Ok(Self)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        HashMap::new()
    }
}

impl CommandCustomHeader for ViewMessageResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryMessageRequestHeader`（`QueryMessageRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryMessageRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `key`（`@CFNotNull`）
    pub key: String,
    /// Java: `maxNum`（`@CFNotNull`）
    pub max_num: i32,
    /// Java: `beginTimestamp`（`@CFNotNull`）
    pub begin_timestamp: i64,
    /// Java: `endTimestamp`（`@CFNotNull`）
    pub end_timestamp: i64,
}

impl QueryMessageRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
            key: req_str(cmd, "key")?,
            max_num: req_i32(cmd, "maxNum")?,
            begin_timestamp: req_i64(cmd, "beginTimestamp")?,
            end_timestamp: req_i64(cmd, "endTimestamp")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("key".to_string(), self.key.clone());
        fields.insert("maxNum".to_string(), self.max_num.to_string());
        fields.insert(
            "beginTimestamp".to_string(),
            self.begin_timestamp.to_string(),
        );
        fields.insert("endTimestamp".to_string(), self.end_timestamp.to_string());
        fields
    }
}

impl CommandCustomHeader for QueryMessageRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryMessageResponseHeader`
/// （`QueryMessageResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryMessageResponseHeader {
    /// Java: `indexLastUpdateTimestamp`（`@CFNotNull`）
    pub index_last_update_timestamp: i64,
    /// Java: `indexLastUpdatePhyoffset`（`@CFNotNull`）
    pub index_last_update_phyoffset: i64,
}

impl QueryMessageResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            index_last_update_timestamp: req_i64(cmd, "indexLastUpdateTimestamp")?,
            index_last_update_phyoffset: req_i64(cmd, "indexLastUpdatePhyoffset")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert(
            "indexLastUpdateTimestamp".to_string(),
            self.index_last_update_timestamp.to_string(),
        );
        fields.insert(
            "indexLastUpdatePhyoffset".to_string(),
            self.index_last_update_phyoffset.to_string(),
        );
        fields
    }
}

impl CommandCustomHeader for QueryMessageResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryConsumeQueueRequestHeader`
/// （`QueryConsumeQueueRequestHeader.java` 全文）——五个字段均无注解，
/// 缺省全部取 Java 字段初值（String null → `None`，`int/long` 0）。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryConsumeQueueRequestHeader {
    /// Java: `topic`（无注解）
    pub topic: Option<String>,
    /// Java: `queueId`（无注解）
    pub queue_id: i32,
    /// Java: `index`（无注解）
    pub index: i64,
    /// Java: `count`（无注解）
    pub count: i32,
    /// Java: `consumerGroup`（无注解）
    pub consumer_group: Option<String>,
}

impl QueryConsumeQueueRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: opt_str(cmd, "topic"),
            queue_id: get_i32(cmd, "queueId")?,
            index: get_i64(cmd, "index")?,
            count: get_i32(cmd, "count")?,
            consumer_group: opt_str(cmd, "consumerGroup"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        put_opt(&mut fields, "topic", &self.topic);
        fields.insert("queueId".to_string(), self.queue_id.to_string());
        fields.insert("index".to_string(), self.index.to_string());
        fields.insert("count".to_string(), self.count.to_string());
        put_opt(&mut fields, "consumerGroup", &self.consumer_group);
        fields
    }
}

impl CommandCustomHeader for QueryConsumeQueueRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 回退/Topic/订阅组管理
// ---------------------------------------------------------------------------

/// Java: `ConsumerSendMsgBackRequestHeader`
/// （`ConsumerSendMsgBackRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumerSendMsgBackRequestHeader {
    /// Java: `offset`（`@CFNotNull`）
    pub offset: i64,
    /// Java: `group`（`@CFNotNull`）
    pub group: String,
    /// Java: `delayLevel`（`@CFNotNull`）
    pub delay_level: i32,
    /// Java: `originMsgId`（无注解）
    pub origin_msg_id: Option<String>,
    /// Java: `originTopic`（无注解）
    pub origin_topic: Option<String>,
    /// Java: `unitMode`（`@CFNullable`，缺省 `false`）
    pub unit_mode: bool,
    /// Java: `maxReconsumeTimes`（无注解）
    pub max_reconsume_times: Option<i32>,
}

impl ConsumerSendMsgBackRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            offset: req_i64(cmd, "offset")?,
            group: req_str(cmd, "group")?,
            delay_level: req_i32(cmd, "delayLevel")?,
            origin_msg_id: opt_str(cmd, "originMsgId"),
            origin_topic: opt_str(cmd, "originTopic"),
            unit_mode: get_bool(cmd, "unitMode"),
            max_reconsume_times: opt_i32(cmd, "maxReconsumeTimes")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("offset".to_string(), self.offset.to_string());
        fields.insert("group".to_string(), self.group.clone());
        fields.insert("delayLevel".to_string(), self.delay_level.to_string());
        put_opt(&mut fields, "originMsgId", &self.origin_msg_id);
        put_opt(&mut fields, "originTopic", &self.origin_topic);
        fields.insert("unitMode".to_string(), self.unit_mode.to_string());
        put_opt_i32(&mut fields, "maxReconsumeTimes", &self.max_reconsume_times);
        fields
    }
}

impl CommandCustomHeader for ConsumerSendMsgBackRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `CreateTopicRequestHeader`（`CreateTopicRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTopicRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `defaultTopic`（`@CFNotNull`）
    pub default_topic: String,
    /// Java: `readQueueNums`（`@CFNotNull`）
    pub read_queue_nums: i32,
    /// Java: `writeQueueNums`（`@CFNotNull`）
    pub write_queue_nums: i32,
    /// Java: `perm`（`@CFNotNull`）
    pub perm: i32,
    /// Java: `topicFilterType`（`@CFNotNull`，取值为 `TopicFilterType` 枚举名）
    pub topic_filter_type: String,
    /// Java: `topicSysFlag`（无注解）
    pub topic_sys_flag: Option<i32>,
    /// Java: `order`（`@CFNotNull`，缺省 `false`）
    pub order: bool,
}

impl CreateTopicRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
            default_topic: req_str(cmd, "defaultTopic")?,
            read_queue_nums: req_i32(cmd, "readQueueNums")?,
            write_queue_nums: req_i32(cmd, "writeQueueNums")?,
            perm: req_i32(cmd, "perm")?,
            topic_filter_type: req_str(cmd, "topicFilterType")?,
            topic_sys_flag: opt_i32(cmd, "topicSysFlag")?,
            order: get_bool(cmd, "order"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("defaultTopic".to_string(), self.default_topic.clone());
        fields.insert("readQueueNums".to_string(), self.read_queue_nums.to_string());
        fields.insert("writeQueueNums".to_string(), self.write_queue_nums.to_string());
        fields.insert("perm".to_string(), self.perm.to_string());
        fields.insert(
            "topicFilterType".to_string(),
            self.topic_filter_type.clone(),
        );
        put_opt_i32(&mut fields, "topicSysFlag", &self.topic_sys_flag);
        fields.insert("order".to_string(), self.order.to_string());
        fields
    }
}

impl CommandCustomHeader for CreateTopicRequestHeader {
    /// Java: `checkFields()`（`CreateTopicRequestHeader.java`）——
    /// `TopicFilterType.valueOf` 失败抛
    /// `RemotingCommandException("topicFilterType = [...] value invalid")`。
    fn check_fields(&self) -> Result<(), String> {
        if self.topic_filter_type != "SINGLE_TAG" && self.topic_filter_type != "MULTI_TAG" {
            return Err(format!(
                "topicFilterType = [{}] value invalid",
                self.topic_filter_type
            ));
        }
        Ok(())
    }
}

/// Java: `DeleteTopicRequestHeader`（`DeleteTopicRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteTopicRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
}

impl DeleteTopicRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields
    }
}

impl CommandCustomHeader for DeleteTopicRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `DeleteSubscriptionGroupRequestHeader`
/// （`DeleteSubscriptionGroupRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteSubscriptionGroupRequestHeader {
    /// Java: `groupName`（`@CFNotNull`）
    pub group_name: String,
    /// Java: `removeOffset`（无注解，缺省 `false`）
    pub remove_offset: bool,
}

impl DeleteSubscriptionGroupRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            group_name: req_str(cmd, "groupName")?,
            remove_offset: get_bool(cmd, "removeOffset"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("groupName".to_string(), self.group_name.clone());
        fields.insert("removeOffset".to_string(), self.remove_offset.to_string());
        fields
    }
}

impl CommandCustomHeader for DeleteSubscriptionGroupRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `CloneGroupOffsetRequestHeader`
/// （`CloneGroupOffsetRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct CloneGroupOffsetRequestHeader {
    /// Java: `srcGroup`（`@CFNotNull`）
    pub src_group: String,
    /// Java: `destGroup`（`@CFNotNull`）
    pub dest_group: String,
    /// Java: `topic`（无注解）
    pub topic: Option<String>,
    /// Java: `offline`（无注解，缺省 `false`）
    pub offline: bool,
}

impl CloneGroupOffsetRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            src_group: req_str(cmd, "srcGroup")?,
            dest_group: req_str(cmd, "destGroup")?,
            topic: opt_str(cmd, "topic"),
            offline: get_bool(cmd, "offline"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("srcGroup".to_string(), self.src_group.clone());
        fields.insert("destGroup".to_string(), self.dest_group.clone());
        put_opt(&mut fields, "topic", &self.topic);
        fields.insert("offline".to_string(), self.offline.to_string());
        fields
    }
}

impl CommandCustomHeader for CloneGroupOffsetRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 消费组/连接/统计查询面
// ---------------------------------------------------------------------------

/// Java: `GetConsumerListByGroupRequestHeader`
/// （`GetConsumerListByGroupRequestHeader.java` 全文）。
/// 注：`GetConsumerListByGroupResponseBody` 为 body 类型（见模块头注），不在此列。
#[derive(Debug, Clone, PartialEq)]
pub struct GetConsumerListByGroupRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
}

impl GetConsumerListByGroupRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        fields
    }
}

impl CommandCustomHeader for GetConsumerListByGroupRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetConsumerListByGroupResponseHeader`
/// （`GetConsumerListByGroupResponseHeader.java` 全文）——空头。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GetConsumerListByGroupResponseHeader;

impl GetConsumerListByGroupResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let _ = cmd;
        Ok(Self)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        HashMap::new()
    }
}

impl CommandCustomHeader for GetConsumerListByGroupResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `NotifyConsumerIdsChangedRequestHeader`
/// （`NotifyConsumerIdsChangedRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct NotifyConsumerIdsChangedRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
}

impl NotifyConsumerIdsChangedRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        fields
    }
}

impl CommandCustomHeader for NotifyConsumerIdsChangedRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetConsumeStatsRequestHeader`
/// （`GetConsumeStatsRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetConsumeStatsRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
    /// Java: `topic`（无注解）
    pub topic: Option<String>,
}

impl GetConsumeStatsRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
            topic: opt_str(cmd, "topic"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        put_opt(&mut fields, "topic", &self.topic);
        fields
    }
}

impl CommandCustomHeader for GetConsumeStatsRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetConsumeStatsInBrokerHeader`
/// （`GetConsumeStatsInBrokerHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetConsumeStatsInBrokerHeader {
    /// Java: `isOrder`（`@CFNotNull` 原生 `boolean`；缺省 `false`，
    /// 口径同 `ResetOffsetRequestHeader#isForce`）
    pub is_order: bool,
}

impl GetConsumeStatsInBrokerHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            is_order: get_bool(cmd, "isOrder"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("isOrder".to_string(), self.is_order.to_string());
        fields
    }
}

impl CommandCustomHeader for GetConsumeStatsInBrokerHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryConsumeTimeSpanRequestHeader`
/// （`QueryConsumeTimeSpanRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryConsumeTimeSpanRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `group`（`@CFNotNull`）
    pub group: String,
}

impl QueryConsumeTimeSpanRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
            group: req_str(cmd, "group")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("group".to_string(), self.group.clone());
        fields
    }
}

impl CommandCustomHeader for QueryConsumeTimeSpanRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryCorrectionOffsetHeader`
/// （`QueryCorrectionOffsetHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryCorrectionOffsetHeader {
    /// Java: `filterGroups`（无注解）
    pub filter_groups: Option<String>,
    /// Java: `compareGroup`（`@CFNotNull`）
    pub compare_group: String,
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
}

impl QueryCorrectionOffsetHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            filter_groups: opt_str(cmd, "filterGroups"),
            compare_group: req_str(cmd, "compareGroup")?,
            topic: req_str(cmd, "topic")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        put_opt(&mut fields, "filterGroups", &self.filter_groups);
        fields.insert("compareGroup".to_string(), self.compare_group.clone());
        fields.insert("topic".to_string(), self.topic.clone());
        fields
    }
}

impl CommandCustomHeader for QueryCorrectionOffsetHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryTopicConsumeByWhoRequestHeader`
/// （`QueryTopicConsumeByWhoRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryTopicConsumeByWhoRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
}

impl QueryTopicConsumeByWhoRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields
    }
}

impl CommandCustomHeader for QueryTopicConsumeByWhoRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetTopicStatsInfoRequestHeader`
/// （`GetTopicStatsInfoRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetTopicStatsInfoRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
}

impl GetTopicStatsInfoRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields
    }
}

impl CommandCustomHeader for GetTopicStatsInfoRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `ResumeCheckHalfMessageRequestHeader`
/// （`ResumeCheckHalfMessageRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct ResumeCheckHalfMessageRequestHeader {
    /// Java: `msgId`（`@CFNullable`）
    pub msg_id: Option<String>,
}

impl ResumeCheckHalfMessageRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            msg_id: opt_str(cmd, "msgId"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        put_opt(&mut fields, "msgId", &self.msg_id);
        fields
    }
}

impl CommandCustomHeader for ResumeCheckHalfMessageRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `ConsumeMessageDirectlyResultRequestHeader`
/// （`ConsumeMessageDirectlyResultRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumeMessageDirectlyResultRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
    /// Java: `clientId`（`@CFNullable`）
    pub client_id: Option<String>,
    /// Java: `msgId`（`@CFNullable`）
    pub msg_id: Option<String>,
    /// Java: `brokerName`（`@CFNullable`）
    pub broker_name: Option<String>,
}

impl ConsumeMessageDirectlyResultRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
            client_id: opt_str(cmd, "clientId"),
            msg_id: opt_str(cmd, "msgId"),
            broker_name: opt_str(cmd, "brokerName"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        put_opt(&mut fields, "clientId", &self.client_id);
        put_opt(&mut fields, "msgId", &self.msg_id);
        put_opt(&mut fields, "brokerName", &self.broker_name);
        fields
    }
}

impl CommandCustomHeader for ConsumeMessageDirectlyResultRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetConsumerRunningInfoRequestHeader`
/// （`GetConsumerRunningInfoRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetConsumerRunningInfoRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
    /// Java: `clientId`（`@CFNotNull`）
    pub client_id: String,
    /// Java: `jstackEnable`（`@CFNullable`，缺省 `false`）
    pub jstack_enable: bool,
}

impl GetConsumerRunningInfoRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
            client_id: req_str(cmd, "clientId")?,
            jstack_enable: get_bool(cmd, "jstackEnable"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        fields.insert("clientId".to_string(), self.client_id.clone());
        fields.insert("jstackEnable".to_string(), self.jstack_enable.to_string());
        fields
    }
}

impl CommandCustomHeader for GetConsumerRunningInfoRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetConsumerConnectionListRequestHeader`
/// （`GetConsumerConnectionListRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetConsumerConnectionListRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
}

impl GetConsumerConnectionListRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        fields
    }
}

impl CommandCustomHeader for GetConsumerConnectionListRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetProducerConnectionListRequestHeader`
/// （`GetProducerConnectionListRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetProducerConnectionListRequestHeader {
    /// Java: `producerGroup`（`@CFNotNull`）
    pub producer_group: String,
}

impl GetProducerConnectionListRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            producer_group: req_str(cmd, "producerGroup")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("producerGroup".to_string(), self.producer_group.clone());
        fields
    }
}

impl CommandCustomHeader for GetProducerConnectionListRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetTopicsByClusterRequestHeader`
/// （`GetTopicsByClusterRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetTopicsByClusterRequestHeader {
    /// Java: `cluster`（`@CFNotNull`）
    pub cluster: String,
}

impl GetTopicsByClusterRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            cluster: req_str(cmd, "cluster")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("cluster".to_string(), self.cluster.clone());
        fields
    }
}

impl CommandCustomHeader for GetTopicsByClusterRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `ViewBrokerStatsDataRequestHeader`
/// （`ViewBrokerStatsDataRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct ViewBrokerStatsDataRequestHeader {
    /// Java: `statsName`（`@CFNotNull`）
    pub stats_name: String,
    /// Java: `statsKey`（`@CFNotNull`）
    pub stats_key: String,
}

impl ViewBrokerStatsDataRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            stats_name: req_str(cmd, "statsName")?,
            stats_key: req_str(cmd, "statsKey")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("statsName".to_string(), self.stats_name.clone());
        fields.insert("statsKey".to_string(), self.stats_key.clone());
        fields
    }
}

impl CommandCustomHeader for ViewBrokerStatsDataRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 反注册/ACL/配置面
// ---------------------------------------------------------------------------

/// Java: `UnregisterClientRequestHeader`
/// （`UnregisterClientRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct UnregisterClientRequestHeader {
    /// Java: `clientID`（`@CFNotNull`，注意键名大小写）
    pub client_id: String,
    /// Java: `producerGroup`（`@CFNullable`）
    pub producer_group: Option<String>,
    /// Java: `consumerGroup`（`@CFNullable`）
    pub consumer_group: Option<String>,
}

impl UnregisterClientRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            client_id: req_str(cmd, "clientID")?,
            producer_group: opt_str(cmd, "producerGroup"),
            consumer_group: opt_str(cmd, "consumerGroup"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("clientID".to_string(), self.client_id.clone());
        put_opt(&mut fields, "producerGroup", &self.producer_group);
        put_opt(&mut fields, "consumerGroup", &self.consumer_group);
        fields
    }
}

impl CommandCustomHeader for UnregisterClientRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `UnregisterClientResponseHeader`
/// （`UnregisterClientResponseHeader.java` 全文）——空头。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct UnregisterClientResponseHeader;

impl UnregisterClientResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let _ = cmd;
        Ok(Self)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        HashMap::new()
    }
}

impl CommandCustomHeader for UnregisterClientResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `CreateAccessConfigRequestHeader`
/// （`CreateAccessConfigRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct CreateAccessConfigRequestHeader {
    /// Java: `accessKey`（`@CFNotNull`）
    pub access_key: String,
    /// Java: `secretKey`（无注解）
    pub secret_key: Option<String>,
    /// Java: `whiteRemoteAddress`（无注解）
    pub white_remote_address: Option<String>,
    /// Java: `admin`（无注解原生 `boolean`，缺省 `false`）
    pub admin: bool,
    /// Java: `defaultTopicPerm`（无注解）
    pub default_topic_perm: Option<String>,
    /// Java: `defaultGroupPerm`（无注解）
    pub default_group_perm: Option<String>,
    /// Java: `topicPerms`（无注解，`"topicA=DENY,topicD=SUB"` 列表串）
    pub topic_perms: Option<String>,
    /// Java: `groupPerms`（无注解，`"groupD=DENY,groupD=SUB"` 列表串）
    pub group_perms: Option<String>,
}

impl CreateAccessConfigRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            access_key: req_str(cmd, "accessKey")?,
            secret_key: opt_str(cmd, "secretKey"),
            white_remote_address: opt_str(cmd, "whiteRemoteAddress"),
            admin: get_bool(cmd, "admin"),
            default_topic_perm: opt_str(cmd, "defaultTopicPerm"),
            default_group_perm: opt_str(cmd, "defaultGroupPerm"),
            topic_perms: opt_str(cmd, "topicPerms"),
            group_perms: opt_str(cmd, "groupPerms"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("accessKey".to_string(), self.access_key.clone());
        put_opt(&mut fields, "secretKey", &self.secret_key);
        put_opt(
            &mut fields,
            "whiteRemoteAddress",
            &self.white_remote_address,
        );
        fields.insert("admin".to_string(), self.admin.to_string());
        put_opt(&mut fields, "defaultTopicPerm", &self.default_topic_perm);
        put_opt(&mut fields, "defaultGroupPerm", &self.default_group_perm);
        put_opt(&mut fields, "topicPerms", &self.topic_perms);
        put_opt(&mut fields, "groupPerms", &self.group_perms);
        fields
    }
}

impl CommandCustomHeader for CreateAccessConfigRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `DeleteAccessConfigRequestHeader`
/// （`DeleteAccessConfigRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteAccessConfigRequestHeader {
    /// Java: `accessKey`（`@CFNotNull`）
    pub access_key: String,
}

impl DeleteAccessConfigRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            access_key: req_str(cmd, "accessKey")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("accessKey".to_string(), self.access_key.clone());
        fields
    }
}

impl CommandCustomHeader for DeleteAccessConfigRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `UpdateGlobalWhiteAddrsConfigRequestHeader`
/// （`UpdateGlobalWhiteAddrsConfigRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateGlobalWhiteAddrsConfigRequestHeader {
    /// Java: `globalWhiteAddrs`（`@CFNotNull`）
    pub global_white_addrs: String,
}

impl UpdateGlobalWhiteAddrsConfigRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            global_white_addrs: req_str(cmd, "globalWhiteAddrs")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert(
            "globalWhiteAddrs".to_string(),
            self.global_white_addrs.clone(),
        );
        fields
    }
}

impl CommandCustomHeader for UpdateGlobalWhiteAddrsConfigRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetBrokerConfigResponseHeader`
/// （`GetBrokerConfigResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetBrokerConfigResponseHeader {
    /// Java: `version`（`@CFNotNull`）
    pub version: String,
}

impl GetBrokerConfigResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            version: req_str(cmd, "version")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("version".to_string(), self.version.clone());
        fields
    }
}

impl CommandCustomHeader for GetBrokerConfigResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetAllTopicConfigResponseHeader`
/// （`GetAllTopicConfigResponseHeader.java` 全文）——空头。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GetAllTopicConfigResponseHeader;

impl GetAllTopicConfigResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let _ = cmd;
        Ok(Self)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        HashMap::new()
    }
}

impl CommandCustomHeader for GetAllTopicConfigResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetBrokerAclConfigResponseHeader`
/// （`GetBrokerAclConfigResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetBrokerAclConfigResponseHeader {
    /// Java: `version`（`@CFNotNull`）
    pub version: String,
    /// Java: `brokerName`（`@CFNotNull`）
    pub broker_name: String,
    /// Java: `brokerAddr`（`@CFNotNull`）
    pub broker_addr: String,
    /// Java: `clusterName`（`@CFNotNull`）
    pub cluster_name: String,
}

impl GetBrokerAclConfigResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            version: req_str(cmd, "version")?,
            broker_name: req_str(cmd, "brokerName")?,
            broker_addr: req_str(cmd, "brokerAddr")?,
            cluster_name: req_str(cmd, "clusterName")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("version".to_string(), self.version.clone());
        fields.insert("brokerName".to_string(), self.broker_name.clone());
        fields.insert("brokerAddr".to_string(), self.broker_addr.clone());
        fields.insert("clusterName".to_string(), self.cluster_name.clone());
        fields
    }
}

impl CommandCustomHeader for GetBrokerAclConfigResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetBrokerClusterAclConfigResponseHeader`
/// （`GetBrokerClusterAclConfigResponseHeader.java` 全文）。
/// 偏差上报：Java 字段为 `List<PlainAccessConfig>`（`@CFNotNull`），线上传输为
/// JSON（反射 `makeCustomHeaderToNet` 对集合字段无法承载，实际走 body/JSON 侧）；
/// 此处存 ext 原值字符串（缺键 → `Err`，与其它 `@CFNotNull` 同口径），
/// JSON 编解码归属 ACL body 层，不在本头展开。
#[derive(Debug, Clone, PartialEq)]
pub struct GetBrokerClusterAclConfigResponseHeader {
    /// Java: `plainAccessConfigs`（`@CFNotNull`；此处为 ext 原值）
    pub plain_access_configs: String,
}

impl GetBrokerClusterAclConfigResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            plain_access_configs: req_str(cmd, "plainAccessConfigs")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert(
            "plainAccessConfigs".to_string(),
            self.plain_access_configs.clone(),
        );
        fields
    }
}

impl CommandCustomHeader for GetBrokerClusterAclConfigResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// namesrv 面：注册/路由/KV/DataVersion/权限
// ---------------------------------------------------------------------------

/// Java: `RegisterBrokerRequestHeader`
/// （`common/protocol/header/namesrv/RegisterBrokerRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct RegisterBrokerRequestHeader {
    /// Java: `brokerName`（`@CFNotNull`）
    pub broker_name: String,
    /// Java: `brokerAddr`（`@CFNotNull`）
    pub broker_addr: String,
    /// Java: `clusterName`（`@CFNotNull`）
    pub cluster_name: String,
    /// Java: `haServerAddr`（`@CFNotNull`，但 `decodeCommandCustomHeader` 吞错留 null；此处 `None` 即 null 透传）
    pub ha_server_addr: Option<String>,
    /// Java: `brokerId`（`@CFNotNull`）
    pub broker_id: i64,
    /// Java: `compressed`（无注解原生 `boolean`，缺省 `false`）
    pub compressed: bool,
    /// Java: `bodyCrc32`（无注解，Java 初值 `0`）
    pub body_crc32: i32,
}

impl RegisterBrokerRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            broker_name: req_str(cmd, "brokerName")?,
            broker_addr: req_str(cmd, "brokerAddr")?,
            cluster_name: req_str(cmd, "clusterName")?,
            ha_server_addr: opt_str(cmd, "haServerAddr"),
            broker_id: req_i64(cmd, "brokerId")?,
            compressed: get_bool(cmd, "compressed"),
            body_crc32: get_i32(cmd, "bodyCrc32")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("brokerName".to_string(), self.broker_name.clone());
        fields.insert("brokerAddr".to_string(), self.broker_addr.clone());
        fields.insert("clusterName".to_string(), self.cluster_name.clone());
        put_opt(&mut fields, "haServerAddr", &self.ha_server_addr);
        fields.insert("brokerId".to_string(), self.broker_id.to_string());
        fields.insert("compressed".to_string(), self.compressed.to_string());
        fields.insert("bodyCrc32".to_string(), self.body_crc32.to_string());
        fields
    }
}

impl CommandCustomHeader for RegisterBrokerRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `RegisterBrokerResponseHeader`
/// （`common/protocol/header/namesrv/RegisterBrokerResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct RegisterBrokerResponseHeader {
    /// Java: `haServerAddr`（`@CFNullable`）
    pub ha_server_addr: Option<String>,
    /// Java: `masterAddr`（`@CFNullable`）
    pub master_addr: Option<String>,
}

impl RegisterBrokerResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            ha_server_addr: opt_str(cmd, "haServerAddr"),
            master_addr: opt_str(cmd, "masterAddr"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        put_opt(&mut fields, "haServerAddr", &self.ha_server_addr);
        put_opt(&mut fields, "masterAddr", &self.master_addr);
        fields
    }
}

impl CommandCustomHeader for RegisterBrokerResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `UnRegisterBrokerRequestHeader`
/// （`common/protocol/header/namesrv/UnRegisterBrokerRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct UnRegisterBrokerRequestHeader {
    /// Java: `brokerName`（`@CFNotNull`）
    pub broker_name: String,
    /// Java: `brokerAddr`（`@CFNotNull`）
    pub broker_addr: String,
    /// Java: `clusterName`（`@CFNotNull`）
    pub cluster_name: String,
    /// Java: `brokerId`（`@CFNotNull`）
    pub broker_id: i64,
}

impl UnRegisterBrokerRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            broker_name: req_str(cmd, "brokerName")?,
            broker_addr: req_str(cmd, "brokerAddr")?,
            cluster_name: req_str(cmd, "clusterName")?,
            broker_id: req_i64(cmd, "brokerId")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("brokerName".to_string(), self.broker_name.clone());
        fields.insert("brokerAddr".to_string(), self.broker_addr.clone());
        fields.insert("clusterName".to_string(), self.cluster_name.clone());
        fields.insert("brokerId".to_string(), self.broker_id.to_string());
        fields
    }
}

impl CommandCustomHeader for UnRegisterBrokerRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetRouteInfoRequestHeader`
/// （`namesrv/GetRouteInfoRequestHeader.java` 全文）。
/// 注：4.9.2 tag 无 `GetRouteInfoRequestHeader` 之外的路由请求头
/// （`HeartbeatRequestHeader` 同样不存在于该 tag，见基线注），
/// 路由查询即此单字段头。
#[derive(Debug, Clone, PartialEq)]
pub struct GetRouteInfoRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
}

impl GetRouteInfoRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields
    }
}

impl CommandCustomHeader for GetRouteInfoRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `PutKVConfigRequestHeader`
/// （`namesrv/PutKVConfigRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct PutKVConfigRequestHeader {
    /// Java: `namespace`（`@CFNotNull`）
    pub namespace: String,
    /// Java: `key`（`@CFNotNull`）
    pub key: String,
    /// Java: `value`（`@CFNotNull`）
    pub value: String,
}

impl PutKVConfigRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            namespace: req_str(cmd, "namespace")?,
            key: req_str(cmd, "key")?,
            value: req_str(cmd, "value")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("namespace".to_string(), self.namespace.clone());
        fields.insert("key".to_string(), self.key.clone());
        fields.insert("value".to_string(), self.value.clone());
        fields
    }
}

impl CommandCustomHeader for PutKVConfigRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetKVConfigRequestHeader`
/// （`namesrv/GetKVConfigRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetKVConfigRequestHeader {
    /// Java: `namespace`（`@CFNotNull`）
    pub namespace: String,
    /// Java: `key`（`@CFNotNull`）
    pub key: String,
}

impl GetKVConfigRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            namespace: req_str(cmd, "namespace")?,
            key: req_str(cmd, "key")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("namespace".to_string(), self.namespace.clone());
        fields.insert("key".to_string(), self.key.clone());
        fields
    }
}

impl CommandCustomHeader for GetKVConfigRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetKVConfigResponseHeader`
/// （`namesrv/GetKVConfigResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetKVConfigResponseHeader {
    /// Java: `value`（`@CFNullable`）
    pub value: Option<String>,
}

impl GetKVConfigResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            value: opt_str(cmd, "value"),
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        put_opt(&mut fields, "value", &self.value);
        fields
    }
}

impl CommandCustomHeader for GetKVConfigResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `DeleteKVConfigRequestHeader`
/// （`namesrv/DeleteKVConfigRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteKVConfigRequestHeader {
    /// Java: `namespace`（`@CFNotNull`）
    pub namespace: String,
    /// Java: `key`（`@CFNotNull`）
    pub key: String,
}

impl DeleteKVConfigRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            namespace: req_str(cmd, "namespace")?,
            key: req_str(cmd, "key")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("namespace".to_string(), self.namespace.clone());
        fields.insert("key".to_string(), self.key.clone());
        fields
    }
}

impl CommandCustomHeader for DeleteKVConfigRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetKVListByNamespaceRequestHeader`
/// （`namesrv/GetKVListByNamespaceRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct GetKVListByNamespaceRequestHeader {
    /// Java: `namespace`（`@CFNotNull`）
    pub namespace: String,
}

impl GetKVListByNamespaceRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            namespace: req_str(cmd, "namespace")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("namespace".to_string(), self.namespace.clone());
        fields
    }
}

impl CommandCustomHeader for GetKVListByNamespaceRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryDataVersionRequestHeader`
/// （`common/protocol/header/namesrv/QueryDataVersionRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryDataVersionRequestHeader {
    /// Java: `brokerName`（`@CFNotNull`）
    pub broker_name: String,
    /// Java: `brokerAddr`（`@CFNotNull`）
    pub broker_addr: String,
    /// Java: `clusterName`（`@CFNotNull`）
    pub cluster_name: String,
    /// Java: `brokerId`（`@CFNotNull`）
    pub broker_id: i64,
}

impl QueryDataVersionRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            broker_name: req_str(cmd, "brokerName")?,
            broker_addr: req_str(cmd, "brokerAddr")?,
            cluster_name: req_str(cmd, "clusterName")?,
            broker_id: req_i64(cmd, "brokerId")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("brokerName".to_string(), self.broker_name.clone());
        fields.insert("brokerAddr".to_string(), self.broker_addr.clone());
        fields.insert("clusterName".to_string(), self.cluster_name.clone());
        fields.insert("brokerId".to_string(), self.broker_id.to_string());
        fields
    }
}

impl CommandCustomHeader for QueryDataVersionRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `QueryDataVersionResponseHeader`
/// （`common/protocol/header/namesrv/QueryDataVersionResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryDataVersionResponseHeader {
    /// Java: `changed`（`@CFNotNull` 盒装 `Boolean`；`parseBoolean` 语义）
    pub changed: bool,
}

impl QueryDataVersionResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            changed: req_bool(cmd, "changed")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("changed".to_string(), self.changed.to_string());
        fields
    }
}

impl CommandCustomHeader for QueryDataVersionResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `RegisterOrderTopicRequestHeader`
/// （`namesrv/RegisterOrderTopicRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct RegisterOrderTopicRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `orderTopicString`（`@CFNotNull`）
    pub order_topic_string: String,
}

impl RegisterOrderTopicRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
            order_topic_string: req_str(cmd, "orderTopicString")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert(
            "orderTopicString".to_string(),
            self.order_topic_string.clone(),
        );
        fields
    }
}

impl CommandCustomHeader for RegisterOrderTopicRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `WipeWritePermOfBrokerRequestHeader`
/// （`namesrv/WipeWritePermOfBrokerRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct WipeWritePermOfBrokerRequestHeader {
    /// Java: `brokerName`（`@CFNotNull`）
    pub broker_name: String,
}

impl WipeWritePermOfBrokerRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            broker_name: req_str(cmd, "brokerName")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("brokerName".to_string(), self.broker_name.clone());
        fields
    }
}

impl CommandCustomHeader for WipeWritePermOfBrokerRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `WipeWritePermOfBrokerResponseHeader`
/// （`namesrv/WipeWritePermOfBrokerResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct WipeWritePermOfBrokerResponseHeader {
    /// Java: `wipeTopicCount`（`@CFNotNull`）
    pub wipe_topic_count: i32,
}

impl WipeWritePermOfBrokerResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            wipe_topic_count: req_i32(cmd, "wipeTopicCount")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert(
            "wipeTopicCount".to_string(),
            self.wipe_topic_count.to_string(),
        );
        fields
    }
}

impl CommandCustomHeader for WipeWritePermOfBrokerResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `AddWritePermOfBrokerRequestHeader`
/// （`namesrv/AddWritePermOfBrokerRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct AddWritePermOfBrokerRequestHeader {
    /// Java: `brokerName`（`@CFNotNull`）
    pub broker_name: String,
}

impl AddWritePermOfBrokerRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            broker_name: req_str(cmd, "brokerName")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("brokerName".to_string(), self.broker_name.clone());
        fields
    }
}

impl CommandCustomHeader for AddWritePermOfBrokerRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `AddWritePermOfBrokerResponseHeader`
/// （`namesrv/AddWritePermOfBrokerResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct AddWritePermOfBrokerResponseHeader {
    /// Java: `addTopicCount`（`@CFNotNull`）
    pub add_topic_count: i32,
}

impl AddWritePermOfBrokerResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            add_topic_count: req_i32(cmd, "addTopicCount")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("addTopicCount".to_string(), self.add_topic_count.to_string());
        fields
    }
}

impl CommandCustomHeader for AddWritePermOfBrokerResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `DeleteTopicInNamesrvRequestHeader`
/// （`namesrv/DeleteTopicInNamesrvRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteTopicInNamesrvRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
}

impl DeleteTopicInNamesrvRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            topic: req_str(cmd, "topic")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("topic".to_string(), self.topic.clone());
        fields
    }
}

impl CommandCustomHeader for DeleteTopicInNamesrvRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// filtersrv 面
// ---------------------------------------------------------------------------

/// Java: `RegisterFilterServerRequestHeader`
/// （`filtersrv/RegisterFilterServerRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct RegisterFilterServerRequestHeader {
    /// Java: `filterServerAddr`（`@CFNotNull`）
    pub filter_server_addr: String,
}

impl RegisterFilterServerRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            filter_server_addr: req_str(cmd, "filterServerAddr")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert(
            "filterServerAddr".to_string(),
            self.filter_server_addr.clone(),
        );
        fields
    }
}

impl CommandCustomHeader for RegisterFilterServerRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `RegisterFilterServerResponseHeader`
/// （`filtersrv/RegisterFilterServerResponseHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct RegisterFilterServerResponseHeader {
    /// Java: `brokerName`（`@CFNotNull`）
    pub broker_name: String,
    /// Java: `brokerId`（`@CFNotNull` 原生 `long`；缺省 `0`，
    /// 口径同 `ResetOffsetRequestHeader#timestamp`）
    pub broker_id: i64,
}

impl RegisterFilterServerResponseHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            broker_name: req_str(cmd, "brokerName")?,
            broker_id: get_i64(cmd, "brokerId")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("brokerName".to_string(), self.broker_name.clone());
        fields.insert("brokerId".to_string(), self.broker_id.to_string());
        fields
    }
}

impl CommandCustomHeader for RegisterFilterServerResponseHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `RegisterMessageFilterClassRequestHeader`
/// （`filtersrv/RegisterMessageFilterClassRequestHeader.java` 全文）。
#[derive(Debug, Clone, PartialEq)]
pub struct RegisterMessageFilterClassRequestHeader {
    /// Java: `consumerGroup`（`@CFNotNull`）
    pub consumer_group: String,
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `className`（`@CFNotNull`）
    pub class_name: String,
    /// Java: `classCRC`（`@CFNotNull`）
    pub class_crc: i32,
}

impl RegisterMessageFilterClassRequestHeader {
    pub fn from_ext_fields(cmd: &RemotingCommand) -> Result<Self, String> {
        let header = Self {
            consumer_group: req_str(cmd, "consumerGroup")?,
            topic: req_str(cmd, "topic")?,
            class_name: req_str(cmd, "className")?,
            class_crc: req_i32(cmd, "classCRC")?,
        };
        header.check_fields()?;
        Ok(header)
    }

    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert("consumerGroup".to_string(), self.consumer_group.clone());
        fields.insert("topic".to_string(), self.topic.clone());
        fields.insert("className".to_string(), self.class_name.clone());
        fields.insert("classCRC".to_string(), self.class_crc.to_string());
        fields
    }
}

impl CommandCustomHeader for RegisterMessageFilterClassRequestHeader {
    /// Java: `checkFields()` 为空实现。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remoting::command::RequestCode;

    fn cmd_with(pairs: &[(&str, &str)]) -> RemotingCommand {
        let mut cmd = RemotingCommand::create_request(RequestCode::SendMessage);
        for (k, v) in pairs {
            cmd.set_ext_field(k, v);
        }
        cmd
    }

    fn send_v1_pairs() -> Vec<(&'static str, &'static str)> {
        vec![
            ("producerGroup", "PG"),
            ("topic", "T"),
            ("defaultTopic", "TBW102"),
            ("defaultTopicQueueNums", "4"),
            ("queueId", "1"),
            ("sysFlag", "0"),
            ("bornTimestamp", "1720000000000"),
            ("flag", "0"),
            ("properties", "TAGS\x01TagA\x02"),
            ("reconsumeTimes", "2"),
            ("unitMode", "TRUE"),
            ("batch", "false"),
            ("maxReconsumeTimes", "16"),
        ]
    }

    /// Java: SendMessage V1 解码 + V1↔V2 翻译（`createSendMessageRequestHeaderV1`
    /// `SendMessageRequestHeaderV2.java:57-73` / `createSendMessageRequestHeaderV2`
    /// `:75-91`，74 行空行分隔）+ 布尔大小写不敏感。
    #[test]
    fn send_message_v1_v2_translation() {
        let v1 = SendMessageRequestHeader::from_ext_fields(&cmd_with(&send_v1_pairs()))
            .expect("v1 decode");
        assert_eq!(v1.producer_group, "PG");
        assert_eq!(v1.default_topic_queue_nums, 4);
        assert_eq!(v1.properties.as_deref(), Some("TAGS\x01TagA\x02"));
        assert_eq!(v1.reconsume_times, Some(2));
        // Boolean.parseBoolean 大小写不敏感："TRUE" 为真
        assert!(v1.unit_mode);
        assert!(!v1.batch);
        assert_eq!(v1.max_reconsume_times, Some(16));

        // V1 → V2：短键映射 a..m（含 l ↔ maxReconsumeTimes）
        let v2 = v1.to_v2();
        assert_eq!(v2.a, "PG");
        assert_eq!(v2.b, "T");
        assert_eq!(v2.l, Some(16));
        assert!(v2.k);
        let back = v2.to_v1();
        assert_eq!(back, v1);

        // V2 从短键解码
        let mut raw = RemotingCommand::create_request(RequestCode::SendMessage);
        for (k, v) in v2.to_ext_fields() {
            raw.set_ext_field(&k, &v);
        }
        let v2b = SendMessageRequestHeaderV2::from_ext_fields(&raw).expect("v2 decode");
        assert_eq!(v2b, v2);
        assert_eq!(SendMessageRequestHeader::from_v2(&v2b), v1);

        // 缺 @CFNotNull 键 → Err；非法数值 → Err
        let mut bad = cmd_with(&send_v1_pairs());
        bad.ext_fields.remove("topic");
        assert!(SendMessageRequestHeader::from_ext_fields(&bad).is_err());
        let mut badn = cmd_with(&send_v1_pairs());
        badn.set_ext_field("queueId", "x");
        assert!(SendMessageRequestHeader::from_ext_fields(&badn).is_err());

        // 可空缺省：缺 properties/reconsumeTimes/maxReconsumeTimes → None，
        // 缺 unitMode/batch → false
        let mut bare = cmd_with(&send_v1_pairs());
        for k in [
            "properties",
            "reconsumeTimes",
            "unitMode",
            "batch",
            "maxReconsumeTimes",
        ] {
            bare.ext_fields.remove(k);
        }
        let v1b = SendMessageRequestHeader::from_ext_fields(&bare).expect("bare v1");
        assert_eq!(v1b.properties, None);
        assert_eq!(v1b.reconsume_times, None);
        assert!(!v1b.unit_mode);
        assert_eq!(v1b.max_reconsume_times, None);
        // to_ext 跳过 None（makeCustomHeaderToNet null 跳过口径）
        let ext = v1b.to_ext_fields();
        assert!(!ext.contains_key("properties"));
        assert!(!ext.contains_key("maxReconsumeTimes"));
        // 原生 false 照写（Java value.toString() 非 null 即写）
        assert_eq!(ext.get("unitMode").map(|s| s.as_str()), Some("false"));
    }

    /// Java: SendMessageResponseHeader（含无注解 transactionId 缺省 None）。
    #[test]
    fn send_message_response_roundtrip() {
        let cmd = cmd_with(&[
            ("msgId", "C0A8010200000000001"),
            ("queueId", "3"),
            ("queueOffset", "42"),
        ]);
        let h = SendMessageResponseHeader::from_ext_fields(&cmd).expect("decode");
        assert_eq!(h.queue_offset, 42);
        assert_eq!(h.transaction_id, None);
    }

    /// Java: PullMessage 请求/响应（`PullMessageRequestHeader.java` /
    /// `PullMessageResponseHeader.java` 全文）。
    #[test]
    fn pull_message_roundtrip() {
        let cmd = cmd_with(&[
            ("consumerGroup", "CG"),
            ("topic", "T"),
            ("queueId", "0"),
            ("queueOffset", "100"),
            ("maxMsgNums", "32"),
            ("sysFlag", "0"),
            ("commitOffset", "99"),
            ("suspendTimeoutMillis", "5000"),
            ("subVersion", "7"),
        ]);
        let h = PullMessageRequestHeader::from_ext_fields(&cmd).expect("decode");
        assert_eq!(h.queue_offset, 100);
        assert_eq!(h.subscription, None);
        assert_eq!(h.expression_type, None);
        let mut back = RemotingCommand::create_request(RequestCode::PullMessage);
        for (k, v) in h.to_ext_fields() {
            back.set_ext_field(&k, &v);
        }
        assert_eq!(PullMessageRequestHeader::from_ext_fields(&back).expect("re"), h);

        let resp = PullMessageResponseHeader::from_ext_fields(&cmd_with(&[
            ("suggestWhichBrokerId", "0"),
            ("nextBeginOffset", "132"),
            ("minOffset", "0"),
            ("maxOffset", "200"),
        ]))
        .expect("resp");
        assert_eq!(resp.next_begin_offset, 132);
        // 缺 @CFNotNull → Err
        assert!(PullMessageResponseHeader::from_ext_fields(&cmd_with(&[])).is_err());
    }

    /// Java: `CheckTransactionStateResponseHeader#checkFields`（38-50 行）——
    /// 仅 COMMIT/ROLLBACK 放行；NOT（EndTransaction 侧合法值）在此非法。
    #[test]
    fn check_tx_state_response_check_fields() {
        use crate::common::message::message_sys_flag;
        let base = [
            ("producerGroup", "PG"),
            ("tranStateTableOffset", "7"),
            ("commitLogOffset", "7788"),
        ];
        for (val, ok) in [
            (
                message_sys_flag::TRANSACTION_COMMIT_TYPE.to_string(),
                true,
            ),
            (
                message_sys_flag::TRANSACTION_ROLLBACK_TYPE.to_string(),
                true,
            ),
            (message_sys_flag::TRANSACTION_NOT_TYPE.to_string(), false),
            ("99".to_string(), false),
        ] {
            let mut c = cmd_with(&base);
            c.set_ext_field("commitOrRollback", &val);
            let r = CheckTransactionStateResponseHeader::from_ext_fields(&c);
            assert_eq!(r.is_ok(), ok, "commitOrRollback={}", val);
        }
    }

    /// Java: 空头解码恒 `Ok`（EndTransaction/UpdateConsumerOffset/
    /// GetConsumerListByGroup/UnregisterClient/ViewMessage/GetAllTopicConfig）。
    #[test]
    fn empty_headers_decode_ok() {
        let cmd = cmd_with(&[]);
        assert!(EndTransactionResponseHeader::from_ext_fields(&cmd).is_ok());
        assert!(UpdateConsumerOffsetResponseHeader::from_ext_fields(&cmd).is_ok());
        assert!(GetConsumerListByGroupResponseHeader::from_ext_fields(&cmd).is_ok());
        assert!(UnregisterClientResponseHeader::from_ext_fields(&cmd).is_ok());
        assert!(ViewMessageResponseHeader::from_ext_fields(&cmd).is_ok());
        assert!(GetAllTopicConfigResponseHeader::from_ext_fields(&cmd).is_ok());
        assert!(EndTransactionResponseHeader.to_ext_fields().is_empty());
    }

    /// Java: 位点/偏移链 roundtrip（Update/QueryConsumerOffset、SearchOffset、
    /// Max/Min/Earliest、ViewMessage、QueryMessage、QueryConsumeQueue 全缺省）。
    #[test]
    fn offset_chain_roundtrips() {
        let u = UpdateConsumerOffsetRequestHeader::from_ext_fields(&cmd_with(&[
            ("consumerGroup", "CG"),
            ("topic", "T"),
            ("queueId", "2"),
            ("commitOffset", "900"),
        ]))
        .expect("update offset");
        assert_eq!(u.commit_offset, 900);

        let _q = QueryConsumerOffsetRequestHeader::from_ext_fields(&cmd_with(&[
            ("consumerGroup", "CG"),
            ("topic", "T"),
            ("queueId", "2"),
        ]))
        .expect("query offset");
        let qo = QueryConsumerOffsetResponseHeader::from_ext_fields(&cmd_with(&[(
            "offset", "900",
        )]))
        .expect("query offset resp");
        assert_eq!(qo.offset, 900);

        let s = SearchOffsetRequestHeader::from_ext_fields(&cmd_with(&[
            ("topic", "T"),
            ("queueId", "2"),
            ("timestamp", "1720000000000"),
        ]))
        .expect("search");
        assert_eq!(s.timestamp, 1_720_000_000_000);
        assert_eq!(
            SearchOffsetResponseHeader::from_ext_fields(&cmd_with(&[("offset", "5")]))
                .expect("search resp")
                .offset,
            5
        );

        for (req_ok, resp_off) in [
            (
                GetMaxOffsetRequestHeader::from_ext_fields(&cmd_with(&[
                    ("topic", "T"),
                    ("queueId", "0"),
                ]))
                .is_ok(),
                GetMaxOffsetResponseHeader::from_ext_fields(&cmd_with(&[(
                    "offset", "11",
                )]))
                .expect("max resp")
                .offset,
            ),
            (
                GetMinOffsetRequestHeader::from_ext_fields(&cmd_with(&[
                    ("topic", "T"),
                    ("queueId", "0"),
                ]))
                .is_ok(),
                GetMinOffsetResponseHeader::from_ext_fields(&cmd_with(&[("offset", "0")]))
                    .expect("min resp")
                    .offset,
            ),
        ] {
            assert!(req_ok);
            let _ = resp_off;
        }
        let e = GetEarliestMsgStoretimeResponseHeader::from_ext_fields(&cmd_with(&[(
            "timestamp",
            "1",
        )]))
        .expect("earliest resp");
        assert_eq!(e.timestamp, 1);

        let v = ViewMessageRequestHeader::from_ext_fields(&cmd_with(&[("offset", "77")]))
            .expect("view");
        assert_eq!(v.offset, 77);

        let qm = QueryMessageRequestHeader::from_ext_fields(&cmd_with(&[
            ("topic", "T"),
            ("key", "K"),
            ("maxNum", "10"),
            ("beginTimestamp", "1"),
            ("endTimestamp", "2"),
        ]))
        .expect("query msg");
        assert_eq!(qm.max_num, 10);
        let qmr =
            QueryMessageResponseHeader::from_ext_fields(&cmd_with(&[
                ("indexLastUpdateTimestamp", "3"),
                ("indexLastUpdatePhyoffset", "4"),
            ]))
            .expect("query msg resp");
        assert_eq!(qmr.index_last_update_phyoffset, 4);

        // QueryConsumeQueue 全无注解：空 ext 即全缺省
        let qc =
            QueryConsumeQueueRequestHeader::from_ext_fields(&cmd_with(&[])).expect("cq");
        assert_eq!(qc.topic, None);
        assert_eq!(qc.queue_id, 0);
        assert_eq!(qc.index, 0);
        // to_ext 对原生 0 照写（Java 非 null 即写）
        let ext = qc.to_ext_fields();
        assert_eq!(ext.get("queueId").map(|s| s.as_str()), Some("0"));
    }

    /// Java: `CreateTopicRequestHeader#checkFields` 枚举校验 +
    /// 回退/订阅组头缺省。
    #[test]
    fn topic_admin_headers() {
        let pairs = vec![
            ("topic", "T"),
            ("defaultTopic", "TBW102"),
            ("readQueueNums", "4"),
            ("writeQueueNums", "4"),
            ("perm", "6"),
            ("topicFilterType", "SINGLE_TAG"),
        ];
        let h = CreateTopicRequestHeader::from_ext_fields(&cmd_with(&pairs)).expect("ct");
        assert!(!h.order);
        assert_eq!(h.topic_sys_flag, None);
        // 非法枚举 → Err("topicFilterType = [...] value invalid")
        let bad = cmd_with(&[
            ("topic", "T"),
            ("defaultTopic", "TBW102"),
            ("readQueueNums", "4"),
            ("writeQueueNums", "4"),
            ("perm", "6"),
            ("topicFilterType", "nope"),
        ]);
        let err = CreateTopicRequestHeader::from_ext_fields(&bad).unwrap_err();
        assert!(err.contains("topicFilterType"), "{}", err);

        let sb = ConsumerSendMsgBackRequestHeader::from_ext_fields(&cmd_with(&[
            ("offset", "1"),
            ("group", "G"),
            ("delayLevel", "3"),
        ]))
        .expect("sendback");
        assert_eq!(sb.delay_level, 3);
        assert_eq!(sb.origin_msg_id, None);
        assert!(!sb.unit_mode);

        let cg = CloneGroupOffsetRequestHeader::from_ext_fields(&cmd_with(&[
            ("srcGroup", "S"),
            ("destGroup", "D"),
        ]))
        .expect("clone");
        assert_eq!(cg.topic, None);
        assert!(!cg.offline);

        let d = DeleteSubscriptionGroupRequestHeader::from_ext_fields(&cmd_with(&[(
            "groupName", "G",
        )]))
        .expect("del sub");
        assert!(!d.remove_offset);
        assert!(DeleteTopicRequestHeader::from_ext_fields(&cmd_with(&[("topic", "T")]))
            .is_ok());
    }

    /// Java: 消费组/连接/统计查询面 + 反注册可空面。
    #[test]
    fn group_query_and_unregister_headers() {
        let g = GetConsumerListByGroupRequestHeader::from_ext_fields(&cmd_with(&[(
            "consumerGroup",
            "CG",
        )]))
        .expect("gclbg");
        assert_eq!(g.consumer_group, "CG");
        assert!(NotifyConsumerIdsChangedRequestHeader::from_ext_fields(&cmd_with(&[
            ("consumerGroup", "CG")
        ]))
        .is_ok());

        let cs = GetConsumeStatsRequestHeader::from_ext_fields(&cmd_with(&[(
            "consumerGroup",
            "CG",
        )]))
        .expect("cs");
        assert_eq!(cs.topic, None);
        let ib = GetConsumeStatsInBrokerHeader::from_ext_fields(&cmd_with(&[]))
            .expect("inbroker");
        assert!(!ib.is_order);

        assert!(QueryConsumeTimeSpanRequestHeader::from_ext_fields(&cmd_with(&[
            ("topic", "T"),
            ("group", "G")
        ]))
        .is_ok());
        let co = QueryCorrectionOffsetHeader::from_ext_fields(&cmd_with(&[
            ("compareGroup", "C"),
            ("topic", "T"),
        ]))
        .expect("correction");
        assert_eq!(co.filter_groups, None);
        assert!(QueryTopicConsumeByWhoRequestHeader::from_ext_fields(&cmd_with(&[(
            "topic", "T"
        )]))
        .is_ok());
        assert!(GetTopicStatsInfoRequestHeader::from_ext_fields(&cmd_with(&[("topic", "T")]))
            .is_ok());
        let r = ResumeCheckHalfMessageRequestHeader::from_ext_fields(&cmd_with(&[]))
            .expect("resume");
        assert_eq!(r.msg_id, None);

        let dr = ConsumeMessageDirectlyResultRequestHeader::from_ext_fields(&cmd_with(&[
            ("consumerGroup", "CG"),
        ]))
        .expect("direct");
        assert_eq!(dr.client_id, None);
        let ri = GetConsumerRunningInfoRequestHeader::from_ext_fields(&cmd_with(&[
            ("consumerGroup", "CG"),
            ("clientId", "C"),
        ]))
        .expect("running");
        assert!(!ri.jstack_enable);

        assert!(GetConsumerConnectionListRequestHeader::from_ext_fields(&cmd_with(&[
            ("consumerGroup", "CG")
        ]))
        .is_ok());
        assert!(GetProducerConnectionListRequestHeader::from_ext_fields(&cmd_with(&[
            ("producerGroup", "PG")
        ]))
        .is_ok());
        assert!(GetTopicsByClusterRequestHeader::from_ext_fields(&cmd_with(&[(
            "cluster", "C"
        )]))
        .is_ok());
        let vb = ViewBrokerStatsDataRequestHeader::from_ext_fields(&cmd_with(&[
            ("statsName", "N"),
            ("statsKey", "K"),
        ]))
        .expect("broker stats");
        assert_eq!(vb.stats_key, "K");

        // clientID 键名大小写敏感
        let u = UnregisterClientRequestHeader::from_ext_fields(&cmd_with(&[(
            "clientID", "C",
        )]))
        .expect("unreg");
        assert_eq!(u.producer_group, None);
        assert!(UnregisterClientRequestHeader::from_ext_fields(&cmd_with(&[])).is_err());
    }

    /// Java: ACL/配置面 + filtersrv 面。
    #[test]
    fn acl_config_and_filtersrv_headers() {
        let a = CreateAccessConfigRequestHeader::from_ext_fields(&cmd_with(&[(
            "accessKey", "AK",
        )]))
        .expect("acl");
        assert!(!a.admin);
        assert_eq!(a.topic_perms, None);
        assert!(DeleteAccessConfigRequestHeader::from_ext_fields(&cmd_with(&[(
            "accessKey", "AK"
        )]))
        .is_ok());
        assert!(UpdateGlobalWhiteAddrsConfigRequestHeader::from_ext_fields(&cmd_with(
            &[("globalWhiteAddrs", "127.0.0.1")]
        ))
        .is_ok());
        assert!(GetBrokerConfigResponseHeader::from_ext_fields(&cmd_with(&[(
            "version", "V1"
        )]))
        .is_ok());
        let acl =
            GetBrokerAclConfigResponseHeader::from_ext_fields(&cmd_with(&[
                ("version", "V1"),
                ("brokerName", "B"),
                ("brokerAddr", "127.0.0.1:10911"),
                ("clusterName", "C"),
            ]))
            .expect("broker acl");
        assert_eq!(acl.cluster_name, "C");
        // List 字段存 ext 原值（见偏差注记）；缺键 → Err
        assert!(GetBrokerClusterAclConfigResponseHeader::from_ext_fields(&cmd_with(
            &[("plainAccessConfigs", "[]")]
        ))
        .is_ok());
        assert!(GetBrokerClusterAclConfigResponseHeader::from_ext_fields(&cmd_with(&[]))
            .is_err());

        let f = RegisterFilterServerRequestHeader::from_ext_fields(&cmd_with(&[(
            "filterServerAddr",
            "127.0.0.1:5678",
        )]))
        .expect("filter reg");
        assert_eq!(f.filter_server_addr, "127.0.0.1:5678");
        // 原生 long 缺省 0
        let fr = RegisterFilterServerResponseHeader::from_ext_fields(&cmd_with(&[(
            "brokerName", "B",
        )]))
        .expect("filter resp");
        assert_eq!(fr.broker_id, 0);
        let mc =
            RegisterMessageFilterClassRequestHeader::from_ext_fields(&cmd_with(&[
                ("consumerGroup", "CG"),
                ("topic", "T"),
                ("className", "CLS"),
                ("classCRC", "123"),
            ]))
            .expect("filter class");
        assert_eq!(mc.class_crc, 123);
    }

    /// Java: namesrv 注册/路由/KV/DataVersion/权限链。
    #[test]
    fn namesrv_headers() {
        let r = RegisterBrokerRequestHeader::from_ext_fields(&cmd_with(&[
            ("brokerName", "B"),
            ("brokerAddr", "127.0.0.1:10911"),
            ("clusterName", "C"),
            ("haServerAddr", "127.0.0.1:10912"),
            ("brokerId", "0"),
        ]))
        .expect("register");
        // 无注解缺省：compressed=false（原生照写），bodyCrc32=0（Java 初值）
        assert!(!r.compressed);
        assert_eq!(r.body_crc32, 0);
        let ext = r.to_ext_fields();
        assert_eq!(ext.get("compressed").map(|s| s.as_str()), Some("false"));
        assert_eq!(ext.get("bodyCrc32").map(|s| s.as_str()), Some("0"));

        let rr = RegisterBrokerResponseHeader::from_ext_fields(&cmd_with(&[]))
            .expect("register resp");
        assert_eq!(rr.ha_server_addr, None);
        assert_eq!(rr.master_addr, None);

        assert!(UnRegisterBrokerRequestHeader::from_ext_fields(&cmd_with(&[
            ("brokerName", "B"),
            ("brokerAddr", "127.0.0.1:10911"),
            ("clusterName", "C"),
            ("brokerId", "0"),
        ]))
        .is_ok());
        assert!(GetRouteInfoRequestHeader::from_ext_fields(&cmd_with(&[("topic", "T")]))
            .is_ok());

        assert!(PutKVConfigRequestHeader::from_ext_fields(&cmd_with(&[
            ("namespace", "NS"),
            ("key", "K"),
            ("value", "V"),
        ]))
        .is_ok());
        assert!(GetKVConfigRequestHeader::from_ext_fields(&cmd_with(&[
            ("namespace", "NS"),
            ("key", "K"),
        ]))
        .is_ok());
        let kv = GetKVConfigResponseHeader::from_ext_fields(&cmd_with(&[])).expect("kv");
        assert_eq!(kv.value, None);
        assert!(DeleteKVConfigRequestHeader::from_ext_fields(&cmd_with(&[
            ("namespace", "NS"),
            ("key", "K"),
        ]))
        .is_ok());
        assert!(GetKVListByNamespaceRequestHeader::from_ext_fields(&cmd_with(&[(
            "namespace", "NS"
        )]))
        .is_ok());

        assert!(QueryDataVersionRequestHeader::from_ext_fields(&cmd_with(&[
            ("brokerName", "B"),
            ("brokerAddr", "127.0.0.1:10911"),
            ("clusterName", "C"),
            ("brokerId", "0"),
        ]))
        .is_ok());
        // 盒装 Boolean：缺键 Err；"TRUE" 大小写不敏感为真
        assert!(QueryDataVersionResponseHeader::from_ext_fields(&cmd_with(&[])).is_err());
        let ch = QueryDataVersionResponseHeader::from_ext_fields(&cmd_with(&[(
            "changed", "TRUE",
        )]))
        .expect("changed");
        assert!(ch.changed);

        assert!(RegisterOrderTopicRequestHeader::from_ext_fields(&cmd_with(&[
            ("topic", "T"),
            ("orderTopicString", "a:1;"),
        ]))
        .is_ok());
        assert!(WipeWritePermOfBrokerRequestHeader::from_ext_fields(&cmd_with(&[(
            "brokerName", "B"
        )]))
        .is_ok());
        let w = WipeWritePermOfBrokerResponseHeader::from_ext_fields(&cmd_with(&[(
            "wipeTopicCount", "3",
        )]))
        .expect("wipe resp");
        assert_eq!(w.wipe_topic_count, 3);
        assert!(AddWritePermOfBrokerRequestHeader::from_ext_fields(&cmd_with(&[(
            "brokerName", "B"
        )]))
        .is_ok());
        let aw = AddWritePermOfBrokerResponseHeader::from_ext_fields(&cmd_with(&[(
            "addTopicCount", "2",
        )]))
        .expect("add resp");
        assert_eq!(aw.add_topic_count, 2);
        assert!(DeleteTopicInNamesrvRequestHeader::from_ext_fields(&cmd_with(&[(
            "topic", "T"
        )]))
        .is_ok());
    }
}