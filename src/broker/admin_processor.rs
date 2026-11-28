//! broker/admin_processor —— 1:1 对齐
//! `org.apache.rocketmq.broker.processor.AdminBrokerProcessor` 的 222/223 分支
//!（`rocketmq-all-4.9.2` tag 原文）。
//!
//! - 分发（`AdminBrokerProcessor.java:196-224`，4.9.2 tag）：
//!   `INVOKE_BROKER_TO_RESET_OFFSET`(222) → `resetOffset`，
//!   `INVOKE_BROKER_TO_GET_CONSUMER_STATUS`(223) → `getConsumerStatus`，
//!   `VIEW_BROKER_STATS_DATA`(315) → `ViewBrokerStatsData`（Java :220 行）。
//! - code 222 → `resetOffset`（`AdminBrokerProcessor.java:998-1013`，4.9.2 tag）：
//!   `ResetOffsetRequestHeader` 解码 →
//!   `log.info("[reset-offset] reset offset started by {}...")` → `language == CPP` 定
//!   `isC`（`switch` 仅 `CPP` 一 `case`，无 `default`，非 CPP 全 `false`）→
//!   `Broker2Client#resetOffset` 直转扇出（`Broker2Client.java:104-217`）。
//! - code 223 → `getConsumerStatus`（`AdminBrokerProcessor.java:1016-1025`，4.9.2 tag）：
//!   `GetConsumerStatusRequestHeader` 解码 → `Broker2Client#getConsumeStatus` 直转聚合
//!   （`Broker2Client.java:230-298`）。
//! - code 315 → `ViewBrokerStatsData`（`AdminBrokerProcessor.java:1260-1305`，4.9.2 tag）：
//!   `ViewBrokerStatsDataRequestHeader` 解码（:1262-1263）→
//!   `getBrokerStatsManager().getStatsItem(statsName, statsKey)`（:1267）；
//!   缺表 → `SYSTEM_ERROR` + `String.format("The stats <%s> <%s> not exist", …)`
//!   （:1268-1272）；命中 → minute/hour/day 三 `StatsSnapshot` 拷 `sum/tps/avgpt`
//!   进 `BrokerStatsData`（:1275-1300）→ `response.setBody(encode())`（:1301）
//!   → `SUCCESS` + remark null（:1302-1303）。线字节（fastjson 1.2.83）：
//!   字段字母序 `statsDay/statsHour/statsMinute`，`BrokerStatsItem` 三字段字母序
//!   `avgpt/sum/tps`；double 走 `RyuDouble`（整数值带 `.0` 尾巴：0 → `"0.0"`、
//!   1 → `"1.0"`；NaN/Infinity 写 `null` —— tps/avgpt 除法在快照面已守卫，
//!   不可达；值域 [1e-3,1e7) 外 Java 走科学计数，本统计域不可达，见编码器注）。
//!
//! 4.9.2 基线注：该 tag 的 222 处理是无条件直转形态（无服务端开关、无角色门；
//! `ResetOffsetRequestHeader` 仅 `topic/group/timestamp/isForce` 四字段）——
//! 本移植按 tag 直转形态落地，行号注均为 4.9.2 tag 行号。
//!
//! 响应约定（同仓 `processor.rs` 处理器惯例）：响应恒以请求 `opaque` 配对
//! （`RemotingCommand::create_response(code, request.opaque)`；net 层再统一
//! `response.opaque = cmd.opaque`，此处显式入参不断言）。

use crate::broker::broker2client::{Broker2Client, BrokerClientDeps, CheckSender};
use crate::broker::processor::with_broker_stats_manager;
use crate::common::protocol_header::ViewBrokerStatsDataRequestHeader;
use crate::common::stats::StatsSnapshot;
use crate::remoting::command::{
    CommandCustomHeader, LanguageCode, RemotingCommand, ResponseCode,
};

// ---------------------------------------------------------------------------
// 请求头 —— 对齐 `org.apache.rocketmq.common.protocol.header`
// ---------------------------------------------------------------------------

/// Java: `ResetOffsetRequestHeader implements CommandCustomHeader`
///（4.9.2 tag `common/src/main/java/org/apache/rocketmq/common/protocol/header/ResetOffsetRequestHeader.java`
/// 全文；`topic/group/timestamp/isForce` 均为 `@CFNotNull`，`checkFields()` 为空）。
///
/// - `topic` / `group`：缺或空 → `Err`（Java 反射解码后 `checkFields` 为空不抛，
///   缺字段后续上浮到 netty 层；此处无异常通道，按仓内既有约定
///   （`client_remoting#get_consume_status`“topic or group is null”）回 `SYSTEM_ERROR`，偏差已注）；
/// - `timestamp`：`long`，缺 → `0`（Java `long` 字段初值）；present 但非整数 → `Err`
///   （Java 解析抛 `RemotingCommandException`，同归 `SYSTEM_ERROR`）；
/// - `isForce`：`boolean`，缺 → `false`（Java `boolean` 字段初值）；
///   `Boolean.parseBoolean` 语义（大小写不敏感的 `"true"`，永不抛错）；
/// - 4.9.2 tag 无 `queueId`/`offset` 字段：线上多余 `queueId`/`offset` ext 直接忽略
///   （header 无此字段，不读取不校验）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResetOffsetRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `group`（`@CFNotNull`）
    pub group: String,
    /// Java: `timestamp`（`@CFNotNull`）
    pub timestamp: i64,
    /// Java: `isForce`（`@CFNotNull`）
    pub is_force: bool,
}

impl ResetOffsetRequestHeader {
    /// ext 字段解码（字段名与 Java 反射序列化名一致）。
    pub fn from_ext_fields(request: &RemotingCommand) -> Result<Self, String> {
        let topic = request.get_ext_field("topic").unwrap_or("").to_string();
        let group = request.get_ext_field("group").unwrap_or("").to_string();
        if topic.is_empty() || group.is_empty() {
            return Err("topic or group is null".to_string());
        }
        let timestamp = match request.get_ext_field("timestamp") {
            None => 0,
            Some(v) => v
                .parse::<i64>()
                .map_err(|_| format!("timestamp is invalid: {}", v))?,
        };
        // Java: `Boolean.parseBoolean`（大小写不敏感 "true"，缺省 false）。
        let is_force = request
            .get_ext_field("isForce")
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let header = Self {
            topic,
            group,
            timestamp,
            is_force,
        };
        // Java: decodeCommandCustomHeader 末尾 objectHeader.checkFields()
        // （ResetOffsetRequestHeader.java 空实现）。
        header.check_fields()?;
        Ok(header)
    }
}

impl CommandCustomHeader for ResetOffsetRequestHeader {
    /// Java: `checkFields()` 为空实现（`ResetOffsetRequestHeader.java` 原文）
    /// —— `@CFNotNull` 四字段的缺失已在 `from_ext_fields` 按统一规则判错
    /// （`topic/group` 缺或空 → Err；`timestamp/isForce` 缺取初值 0/false，
    /// 与 Java `long`/`boolean` 字段初值同义，见 [`CommandCustomHeader`]）。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetConsumerStatusRequestHeader`（4.9.2 tag
/// `common/src/main/java/org/apache/rocketmq/common/protocol/header/GetConsumerStatusRequestHeader.java`
/// 全文）：`topic`/`group` `@CFNotNull`，`clientAddr` `@CFNullable`；
/// `checkFields()` 为空。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetConsumerStatusRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `group`（`@CFNotNull`）
    pub group: String,
    /// Java: `clientAddr`（`@CFNullable`；`None` 即全员扇出）
    pub client_addr: Option<String>,
}

impl GetConsumerStatusRequestHeader {
    /// ext 字段解码。`topic`/`group` 缺或空 → `Err`（约定同 222，
    /// “topic or group is null”）；`clientAddr` 缺 → `None`
    ///（Java 留 null；`Broker2Client#getConsumeStatus` 内 `isBlank` 判空，
    /// `None` 与空串同为全员扇出，见 B5 方法注）。
    pub fn from_ext_fields(request: &RemotingCommand) -> Result<Self, String> {
        let topic = request.get_ext_field("topic").unwrap_or("").to_string();
        let group = request.get_ext_field("group").unwrap_or("").to_string();
        if topic.is_empty() || group.is_empty() {
            return Err("topic or group is null".to_string());
        }
        let header = Self {
            topic,
            group,
            client_addr: request.get_ext_field("clientAddr").map(str::to_string),
        };
        // Java: decodeCommandCustomHeader 末尾 objectHeader.checkFields()
        // （GetConsumerStatusRequestHeader.java 空实现）。
        header.check_fields()?;
        Ok(header)
    }
}

impl CommandCustomHeader for GetConsumerStatusRequestHeader {
    /// Java: `checkFields()` 为空实现（`GetConsumerStatusRequestHeader.java` 原文）
    /// —— `topic/group`（`@CFNotNull`）缺或空 → `from_ext_fields` 判错；
    /// `clientAddr`（`@CFNullable`）缺 → `None`（Java 留 null 同义）。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 222 INVOKE_BROKER_TO_RESET_OFFSET —— 对齐 `AdminBrokerProcessor#resetOffset`
// ---------------------------------------------------------------------------

/// Java: `resetOffset(ctx, request)`（4.9.2 tag `AdminBrokerProcessor.java:998-1013`）。
///
/// - 1000-1001 行：header 解码（`ResetOffsetRequestHeader`，见上）→ 失败 `SYSTEM_ERROR`；
/// - 1002-1004 行：`log.info("[reset-offset] reset offset started by {}...")`
///   → `eprintln` 同形（偏差：std-only 分发无 `ChannelHandlerContext`，
///   远端地址填 `unknown`）；
/// - 1005-1011 行：`switch (language) { case CPP: isC = true; break; }`
///   （仅 `CPP` 一 `case`，无 `default`，初值 `false`）→ Rust 以
///   `request.language == LanguageCode::Cpp` 等价（单条件直写即无-default 语义）；
/// - 1012-1013 行：直转 `Broker2Client#resetOffset`
///   （B5 `reset_offset_ex`，`opaque` 透传配对）。
pub fn handle_reset_offset<S: CheckSender>(
    client: &Broker2Client<S>,
    deps: &impl BrokerClientDeps,
    request: &RemotingCommand,
) -> RemotingCommand {
    let header = match ResetOffsetRequestHeader::from_ext_fields(request) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java 1002-1004 行（`parseChannelRemoteAddr` 无 Rust 对应物，见上）。
    eprintln!(
        "[reset-offset] reset offset started by unknown. topic={}, group={}, timestamp={}, isForce={}",
        header.topic, header.group, header.timestamp, header.is_force,
    );

    // Java 1005-1011 行：仅 CPP 置 isC。
    let is_c = request.language == LanguageCode::Cpp;
    client.reset_offset_ex(
        deps,
        &header.topic,
        &header.group,
        header.timestamp,
        header.is_force,
        is_c,
        request.opaque,
    )
}

// ---------------------------------------------------------------------------
// 223 INVOKE_BROKER_TO_GET_CONSUMER_STATUS —— 对齐 `AdminBrokerProcessor#getConsumerStatus`
// ---------------------------------------------------------------------------

/// Java: `getConsumerStatus(ctx, request)`（4.9.2 tag `AdminBrokerProcessor.java:1016-1025`）。
///
/// - 1018-1019 行：header 解码（`GetConsumerStatusRequestHeader`，见上）→ 失败 `SYSTEM_ERROR`；
/// - 1021-1022 行：`log.info("[get-consumer-status] get consumer status by {}...")`
///   → `eprintln` 同形（远端地址 `unknown`，偏差同 222）；
/// - 1024-1025 行：直转 `Broker2Client#getConsumeStatus`（B5 `get_consume_status`，
///   `clientAddr` 原样透传，`opaque` 配对）。
pub fn handle_get_consumer_status<S: CheckSender>(
    client: &Broker2Client<S>,
    deps: &impl BrokerClientDeps,
    request: &RemotingCommand,
) -> RemotingCommand {
    let header = match GetConsumerStatusRequestHeader::from_ext_fields(request) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java 1021-1022 行。
    eprintln!(
        "[get-consumer-status] get consumer status by unknown. topic={}, group={}",
        header.topic, header.group,
    );

    client.get_consume_status(
        deps,
        &header.topic,
        &header.group,
        header.client_addr.as_deref(),
        request.opaque,
    )
}

// ---------------------------------------------------------------------------
// 315 VIEW_BROKER_STATS_DATA —— 对齐 `AdminBrokerProcessor#ViewBrokerStatsData`
// ---------------------------------------------------------------------------

/// Java: `BrokerStatsData.encode()`（`RemotingSerializable.encode` → fastjson
/// 1.2.83 紧凑串）的三项传输快照（对位 `tools::admin::BrokerStatsItem` 三字段
/// `sum/tps/avgpt`；broker 侧不 import `crate::tools`，独立同形 —— Java 两类
/// 本就分体：`common.stats.StatsSnapshot` 计算面 vs `protocol.body.BrokerStatsItem`
/// 传输面，见 [[wave-stats-learnings]] 3）。
struct TransportStatsItem {
    /// Java: `sum`（long）。
    sum: i64,
    /// Java: `tps`（double）。
    tps: f64,
    /// Java: `avgpt`（double）。
    avgpt: f64,
}

/// `StatsSnapshot`（4 字段计算面，含 `times`）→ `BrokerStatsItem`（3 字段传输面）
/// —— Java :1275-1300 行逐项 `it.setSum(ss.getSum()); it.setTps(ss.getTps());
/// it.setAvgpt(ss.getAvgpt());`（`times` 不出计算面，丢弃）。
fn transport_item(ss: StatsSnapshot) -> TransportStatsItem {
    TransportStatsItem {
        sum: ss.sum,
        tps: ss.tps,
        avgpt: ss.avgpt,
    }
}

/// fastjson 1.2.83 double 渲染（`SerializeWriter.writeDouble(value, true)` →
/// `RyuDouble.toString`，`util/RyuDouble.java:74-573`）。
///
/// - `NaN`/`Infinity` → fastjson 先判写 `"null"`（`SerializeWriter.writeDouble`
///   非有限直写 `null`；本编码器 tps/avgpt 除法快照面已守卫，不可达，守卫式落地）；
/// - `0.0` → `"0.0"`、`-0.0` → `"-0.0"`（`RyuDouble:113-123` bits==0 专判）；
/// - 十进指数 `exp` ∈ [-3, 7)（值域 [1e-3, 1e7)）→ plain 分支（`:537-545`
///   "Otherwise follow the Java spec"）：整数值补 `".0"`（`0 → "0.0"`、
///   `3600 → "3600.0"`），非整数最短往返小数 —— Rust `{:?}` 与之同形
///   （同为最短往返 + 恒带小数点）；**可达域**：day 桶 span 3600s、sum=1 →
///   tps ≈ 2.78e-4 恰在域内，plain 分支是主路径而非边角；
/// - `exp` ∈ 之外 → scientific 分支（`:507-535`）：`d.dddE±x`，单数字尾数
///   补 `".0"`（`1e7 → "1.0E7"`、`1e-4 → "1.0E-4"`，指数至多三位无前导零）
///   —— Rust `{:e}` 同为最短数字科学计数，补 `.0`/换 `'E'` 两处对齐。
fn fmt_f64(v: f64) -> String {
    if v.is_nan() || v.is_infinite() {
        return "null".to_string();
    }
    if v == 0.0 {
        return if v.is_sign_negative() {
            "-0.0".to_string()
        } else {
            "0.0".to_string()
        };
    }
    // Rust `{:e}` = 最短往返数字的科学计数 `"d.ddde±x"`，指数与 Ryu `exp`
    // 同源（十进科学指数）；单数字时无小数点（`"1e7"`）。
    let sci = format!("{:e}", v);
    let (mantissa, exp) = sci.split_once('e').expect("f64 {:e} 恒含 e");
    let exp: i32 = exp.parse().expect("f64 {:e} 指数恒为整数");
    if (-3..7).contains(&exp) {
        // plain 值域：Rust `{:?}` 与 Java plain 分支同形。
        format!("{:?}", v)
    } else {
        // scientific 值域：单数字尾数补 `.0`（Java `olength==1` 补 '0'），
        // 分隔符 'e' → 'E'；指数原样（Rust 与 Java 均无前导零）。
        let mantissa = if mantissa.contains('.') {
            mantissa.to_string()
        } else {
            format!("{}.0", mantissa)
        };
        format!("{}E{}", mantissa, exp)
    }
}

/// Java: `ViewBrokerStatsData`（4.9.2 tag `AdminBrokerProcessor.java:1260-1305`）。
///
/// - :1262-1263 行：header 解码（`ViewBrokerStatsDataRequestHeader`，common
///   已建模，`statsName`/`statsKey` 缺 → `Err("statsName is null")` 形）
///   → 失败 `SYSTEM_ERROR`（decode 抛异常同归）；
/// - :1267 行：`messageStore.getBrokerStatsManager().getStatsItem(...)`；
/// - :1268-1272 行：`null == statsItem` → `SYSTEM_ERROR` +
///   `String.format("The stats <%s> <%s> not exist", statsName, statsKey)`；
/// - :1275-1300 行：minute/hour/day 三快照拷 `sum/tps/avgpt`；
/// - :1301-1303 行：`setBody(encode())` + `SUCCESS` + `setRemark(null)`。
pub fn handle_view_broker_stats_data(request: &RemotingCommand) -> RemotingCommand {
    let header = match ViewBrokerStatsDataRequestHeader::from_ext_fields(request) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    let item = with_broker_stats_manager(|m| m.get_stats_item(&header.stats_name, &header.stats_key));
    let Some(item) = item else {
        // Java :1268-1272 行。
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some(format!(
            "The stats <{}> <{}> not exist",
            header.stats_name, header.stats_key
        ));
        return resp;
    };
    // Java :1275-1300 行：三快照拷 sum/tps/avgpt。
    let minute = transport_item(item.get_stats_data_in_minute());
    let hour = transport_item(item.get_stats_data_in_hour());
    let day = transport_item(item.get_stats_data_in_day());
    // Java :1301-1303 行：`setBody(brokerStatsData.encode())` + SUCCESS + remark null。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(encode_broker_stats_data(minute, hour, day));
    resp
}

/// Java: `BrokerStatsData.encode()`（`RemotingSerializable.encode` → fastjson
/// 1.2.83 紧凑串）。字段字母序 `statsDay/statsHour/statsMinute`（fastjson
/// 按 ASCII 排序，见仓内 wire 约定）；`BrokerStatsItem` 三字段字母序
/// `avgpt/sum/tps`；`sum` 为 long 直写，`tps`/`avgpt` 为 double 走
/// [`fmt_f64`]。空/零值例：`{"statsDay":{"avgpt":0.0,"sum":0,"tps":0.0},...}`。
fn encode_broker_stats_data(
    minute: TransportStatsItem,
    hour: TransportStatsItem,
    day: TransportStatsItem,
) -> Vec<u8> {
    let item = |it: &TransportStatsItem| {
        format!(
            "{{\"avgpt\":{},\"sum\":{},\"tps\":{}}}",
            fmt_f64(it.avgpt),
            it.sum,
            fmt_f64(it.tps)
        )
    };
    format!(
        "{{\"statsDay\":{},\"statsHour\":{},\"statsMinute\":{}}}",
        item(&day),
        item(&hour),
        item(&minute)
    )
    .into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::broker2client::{
        BrokerConsumerChannel, MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL,
    };
    use crate::client::client_remoting::{
        decode_reset_offset_body, encode_get_consumer_status_body, GetConsumerStatusBody,
    };
    use crate::client::rebalance::MessageQueue;
    use crate::remoting::command::{RequestCode, ResponseCode as RC};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// Wave B6 fake：4.9.2 tag 直转形态仅需 B5 扇出依赖（通道/位点表），
    /// 无服务端分支可配项。
    struct FakeAdminDeps {
        broker_name: String,
        write_queues: Option<i32>,
        consumer_offsets: HashMap<i32, i64>,
        max_offsets: HashMap<i32, i64>,
        by_time_offsets: HashMap<i32, i64>,
        channels: Vec<BrokerConsumerChannel>,
    }

    impl FakeAdminDeps {
        fn new() -> Self {
            Self {
                broker_name: "broker-a".to_string(),
                write_queues: Some(2),
                consumer_offsets: HashMap::new(),
                max_offsets: HashMap::new(),
                by_time_offsets: HashMap::new(),
                channels: Vec::new(),
            }
        }

        fn ch(client_id: &str) -> BrokerConsumerChannel {
            BrokerConsumerChannel {
                client_id: client_id.to_string(),
                channel_addr: format!("127.0.0.1:{}", 20111 + client_id.len()),
                version: MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL,
            }
        }
    }

    impl BrokerClientDeps for FakeAdminDeps {
        fn broker_name(&self) -> &str {
            &self.broker_name
        }
        fn write_queue_nums(&self, _topic: &str) -> Option<i32> {
            self.write_queues
        }
        fn query_consumer_offset(&self, _group: &str, _topic: &str, queue_id: i32) -> i64 {
            self.consumer_offsets.get(&queue_id).copied().unwrap_or(-1)
        }
        fn max_offset_in_queue(&self, _topic: &str, queue_id: i32) -> i64 {
            self.max_offsets.get(&queue_id).copied().unwrap_or(0)
        }
        fn offset_in_queue_by_time(&self, _topic: &str, queue_id: i32, _ts: i64) -> i64 {
            self.by_time_offsets.get(&queue_id).copied().unwrap_or(0)
        }
        fn consumer_channels(&self, _group: &str) -> Vec<BrokerConsumerChannel> {
            self.channels.clone()
        }
    }

    /// 管理发送口 fake：oneway 记录；sync 按注册回调应答（B5 `FakeSyncSender` 同形，
    /// 此处独立定义以免跨模块测试耦合）。
    struct FakeAdminSender {
        oneway: Mutex<Vec<(String, RemotingCommand)>>,
        sync_handler:
            Mutex<Option<Arc<dyn Fn(&str, &RemotingCommand) -> Result<RemotingCommand, String> + Send + Sync>>>,
    }

    impl FakeAdminSender {
        fn new() -> Self {
            Self {
                oneway: Mutex::new(Vec::new()),
                sync_handler: Mutex::new(None),
            }
        }
    }

    impl CheckSender for FakeAdminSender {
        fn invoke_check_oneway(
            &self,
            channel_addr: &str,
            request: RemotingCommand,
        ) -> Result<(), String> {
            self.oneway
                .lock()
                .unwrap()
                .push((channel_addr.to_string(), request));
            Ok(())
        }

        fn invoke_call_sync(
            &self,
            channel_addr: &str,
            request: RemotingCommand,
        ) -> Result<RemotingCommand, String> {
            match self.sync_handler.lock().unwrap().clone() {
                Some(h) => h(channel_addr, &request),
                None => Err("no sync handler".to_string()),
            }
        }
    }

    fn admin_request(
        code: RequestCode,
        fields: &[(&str, &str)],
        opaque: i64,
    ) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(code);
        for (k, v) in fields {
            req.set_ext_field(k, v);
        }
        req.opaque = opaque;
        req
    }

    fn reset_fields(
        topic: &str,
        group: &str,
        extra: &[(&str, &str)],
    ) -> Vec<(String, String)> {
        let mut v = vec![
            ("topic".to_string(), topic.to_string()),
            ("group".to_string(), group.to_string()),
            ("timestamp".to_string(), "-1".to_string()),
            ("isForce".to_string(), "false".to_string()),
        ];
        for (k, val) in extra {
            v.push((k.to_string(), val.to_string()));
        }
        v
    }

    fn reset_request(topic: &str, group: &str, extra: &[(&str, &str)], opaque: i64) -> RemotingCommand {
        let fields = reset_fields(topic, group, extra);
        let refs: Vec<(&str, &str)> =
            fields.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        admin_request(RequestCode::InvokeBrokerToResetOffset, &refs, opaque)
    }

    // --- header 解码（4.9.2 tag 四字段） ---

    #[test]
    fn reset_header_full_and_defaults() {
        let req = reset_request(
            "T",
            "G",
            &[("timestamp", "5"), ("isForce", "TRUE")],
            1,
        );
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!(h.topic, "T");
        assert_eq!(h.group, "G");
        assert_eq!(h.timestamp, 5);
        assert!(h.is_force);

        // 缺 timestamp/isForce → Java 字段初值。
        let req = admin_request(
            RequestCode::InvokeBrokerToResetOffset,
            &[("topic", "T"), ("group", "G")],
            2,
        );
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!((h.timestamp, h.is_force), (0, false));
    }

    #[test]
    fn reset_header_ignores_queue_id_and_offset() {
        // 4.9.2 tag header 无 queueId/offset 字段：多余 ext 直接忽略（值合法与否均不读）。
        let req = reset_request("T", "G", &[("queueId", "3"), ("offset", "77")], 1);
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!((h.topic.as_str(), h.group.as_str()), ("T", "G"));
        // 非整数 queueId/offset 同样忽略（header 无此字段，不校验）。
        let req = reset_request("T", "G", &[("queueId", "x"), ("offset", "1.5")], 2);
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!((h.topic.as_str(), h.group.as_str()), ("T", "G"));
    }

    #[test]
    fn reset_header_rejects_bad_fields() {
        // 缺 topic/group。
        let req = admin_request(RequestCode::InvokeBrokerToResetOffset, &[("group", "G")], 1);
        assert_eq!(
            ResetOffsetRequestHeader::from_ext_fields(&req).unwrap_err(),
            "topic or group is null"
        );
        // 非整数 timestamp（Java 解析抛错 → SYSTEM_ERROR）。
        let req = reset_request("T", "G", &[("timestamp", "x")], 1);
        assert!(ResetOffsetRequestHeader::from_ext_fields(&req).is_err());
    }

    #[test]
    fn status_header_decode_and_client_addr_optional() {
        let req = admin_request(
            RequestCode::InvokeBrokerToGetConsumerStatus,
            &[("topic", "T"), ("group", "G"), ("clientAddr", "cid-1")],
            9,
        );
        let h = GetConsumerStatusRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!(h.client_addr.as_deref(), Some("cid-1"));

        let req = admin_request(
            RequestCode::InvokeBrokerToGetConsumerStatus,
            &[("topic", "T"), ("group", "G")],
            9,
        );
        let h = GetConsumerStatusRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!(h.client_addr, None);

        let req = admin_request(
            RequestCode::InvokeBrokerToGetConsumerStatus,
            &[("topic", "T")],
            9,
        );
        assert_eq!(
            GetConsumerStatusRequestHeader::from_ext_fields(&req).unwrap_err(),
            "topic or group is null"
        );
    }

    // --- 222 直转：委托 B5 Broker2Client（4.9.2 tag 1012-1013 行） ---

    fn fanned_deps() -> FakeAdminDeps {
        let mut deps = FakeAdminDeps::new();
        deps.consumer_offsets.insert(0, 10);
        deps.consumer_offsets.insert(1, 20);
        deps.max_offsets.insert(0, 100);
        deps.max_offsets.insert(1, 100);
        deps.channels = vec![
            FakeAdminDeps::ch("cid-1"),
            FakeAdminDeps::ch("cid-2"),
        ];
        deps
    }

    #[test]
    fn reset_delegates_220_wire() {
        let deps = fanned_deps();
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        // header isForce=true；B5 `reset_offset_ex` 线上恒写 isForce=false（B5 注）。
        let req = reset_request("T", "G", &[("isForce", "true")], 52);
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 52);
        let sent = sender.oneway.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].1.code, RequestCode::ResetConsumerClientOffset as i32);
        assert_eq!(sent[0].1.code, 220);
        assert_eq!(sent[0].1.get_ext_field("topic"), Some("T"));
        assert_eq!(sent[0].1.get_ext_field("group"), Some("G"));
        assert_eq!(sent[0].1.get_ext_field("isForce"), Some("false"));
        // 回包体沿 B5 形态（ResetOffsetBody 可解）。
        decode_reset_offset_body(resp.body.as_ref().unwrap()).unwrap();
    }

    #[test]
    fn reset_java_keeps_is_c_false() {
        let deps = fanned_deps();
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let mut req = reset_request("T", "G", &[], 53);
        req.language = LanguageCode::Java;
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        // JAVA → isC=false：下行 220 请求体为 ResetOffsetBody map 形（B5 168-173 行 else 分支）。
        let sent = sender.oneway.lock().unwrap();
        assert_eq!(sent.len(), 2);
        let wire = String::from_utf8(sent[0].1.body.clone().unwrap()).unwrap();
        assert!(wire.starts_with("{\"offsetTable\":{"), "unexpected wire: {}", wire);
    }

    #[test]
    fn reset_cpp_sets_is_c_wire() {
        let deps = fanned_deps();
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let mut req = reset_request("T", "G", &[], 54);
        req.language = LanguageCode::Cpp;
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        // CPP → isC=true：下行 220 请求体走 ResetOffsetBodyForC List 形；回包恒 map 形（B5 注）。
        let sent = sender.oneway.lock().unwrap();
        assert_eq!(sent.len(), 2);
        let wire = String::from_utf8(sent[0].1.body.clone().unwrap()).unwrap();
        assert!(wire.starts_with("{\"offsetTable\":["), "unexpected wire: {}", wire);
    }

    #[test]
    fn reset_220_is_force_always_false() {
        // B5 `reset_offset_ex` 线上恒写 isForce=false：admin 头 true/false 均同。
        for (opaque, flag) in [(60, "true"), (61, "false")] {
            let deps = fanned_deps();
            let sender = Arc::new(FakeAdminSender::new());
            let client = Broker2Client::with_sender(sender.clone());
            let req = reset_request("T", "G", &[("isForce", flag)], opaque);
            let resp = handle_reset_offset(&client, &deps, &req);
            assert_eq!(resp.code, RC::Success as i32);
            let sent = sender.oneway.lock().unwrap();
            assert_eq!(sent[0].1.get_ext_field("isForce"), Some("false"));
        }
    }

    // --- 223 INVOKE_BROKER_TO_GET_CONSUMER_STATUS（4.9.2 tag 1016-1025 行） ---

    #[test]
    fn status_delegates_221_fan_out() {
        let mut deps = FakeAdminDeps::new();
        deps.write_queues = Some(1);
        deps.channels = vec![FakeAdminDeps::ch("cid-1"), FakeAdminDeps::ch("cid-2")];
        let sender = Arc::new(FakeAdminSender::new());
        *sender.sync_handler.lock().unwrap() = Some(Arc::new(
            |_addr: &str, req: &RemotingCommand| {
                assert_eq!(req.code, RequestCode::GetConsumerStatusFromClient as i32);
                assert_eq!(req.code, 221);
                let mut resp = RemotingCommand::create_response(RC::Success, req.opaque);
                resp.body = Some(encode_get_consumer_status_body(&GetConsumerStatusBody {
                    message_queue_table: vec![(
                        MessageQueue {
                            topic: "T".to_string(),
                            broker_name: "broker-a".to_string(),
                            queue_id: 0,
                        },
                        77,
                    )],
                }));
                Ok(resp)
            },
        ));
        let client = Broker2Client::with_sender(sender);
        let req = admin_request(
            RequestCode::InvokeBrokerToGetConsumerStatus,
            &[("topic", "T"), ("group", "G")],
            55,
        );
        let resp = handle_get_consumer_status(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 55);
        // B5 聚合体：两 client 均落表（originClientId 缺省 → 全员扇出）。
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("cid-1"), "unexpected wire: {}", wire);
        assert!(wire.contains("cid-2"), "unexpected wire: {}", wire);
    }

    #[test]
    fn status_header_error_keeps_opaque() {
        let deps = FakeAdminDeps::new();
        let sender = FakeAdminSender::new();
        let client = Broker2Client::with_sender(sender);
        let req = admin_request(RequestCode::InvokeBrokerToGetConsumerStatus, &[("topic", "T")], 56);
        let resp = handle_get_consumer_status(&client, &deps, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("topic or group is null"));
        assert_eq!(resp.opaque, 56);
    }

    #[test]
    fn reset_header_error_keeps_opaque() {
        let deps = FakeAdminDeps::new();
        let sender = FakeAdminSender::new();
        let client = Broker2Client::with_sender(sender);
        let req = admin_request(RequestCode::InvokeBrokerToResetOffset, &[("group", "G")], 57);
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 57);
    }

    // --- 315 VIEW_BROKER_STATS_DATA（AdminBrokerProcessor.java:1260-1305 行） ---

    use crate::store::broker_stats::{GROUP_GET_NUMS, TOPIC_PUT_NUMS};

    /// `ViewBrokerStatsDataRequestHeader` 的 ext 形请求构造器。
    fn stats_request(stats_name: &str, stats_key: &str, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::ViewBrokerStatsData);
        req.set_ext_field("statsName", stats_name);
        req.set_ext_field("statsKey", stats_key);
        req.opaque = opaque;
        req
    }

    #[test]
    fn view_stats_missing_item_remarks_not_exist() {
        let req = stats_request("NO_SUCH_SET", "k", 71);
        let resp = handle_view_broker_stats_data(&req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 71);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The stats <NO_SUCH_SET> <k> not exist")
        );
        assert!(resp.body.is_none());
    }

    #[test]
    fn view_stats_header_decode_error_keeps_opaque() {
        let mut req = RemotingCommand::create_request(RequestCode::ViewBrokerStatsData);
        req.set_ext_field("statsName", "ONLY_NAME");
        req.opaque = 72;
        let resp = handle_view_broker_stats_data(&req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 72);
        assert_eq!(resp.remark.as_deref(), Some("statsKey is null"));
    }

    #[test]
    fn view_stats_wire_shape_and_values() {
        // 借 processor.rs 串行锁保护全局统计管理器（跨模块写同一静态；
        // 复位同时换新管理器，测试间互不串数）。
        let _serial = crate::broker::processor::test_serial_guard_for_test();
        crate::broker::processor::reset_state_for_cross_module_test();
        // 播种：TOPIC_PUT_NUMS("SeedT") = 3 条 / 300 字节；GROUP_GET_NUMS
        // ("SeedT@SeedG") = 2 条 / 20 字节；GROUP_GET_LATENCY("0@SeedT@SeedG") rt。
        with_broker_stats_manager(|m| {
            m.inc_topic_put_nums_n("SeedT", 3, 1);
            m.inc_topic_put_size("SeedT", 300);
            m.inc_group_get_nums("SeedG", "SeedT", 2);
            m.inc_group_get_size("SeedG", "SeedT", 20);
            m.inc_group_get_latency("SeedG", "SeedT", 0, 7);
        });
        // 调用方驱动采样（wave-stats 教训：不 tick 则快照 sum 恒 0）。
        with_broker_stats_manager(|m| m.sampling_tick_all_for_test());
        // minute 桶 sum：播种 (0,0) 基线后首个 tick 即累计快照，sum = 全量值。
        let resp = handle_view_broker_stats_data(&stats_request(TOPIC_PUT_NUMS, "SeedT", 73));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 73);
        assert!(resp.remark.is_none());
        let wire = String::from_utf8(resp.body.clone().unwrap()).unwrap();
        // 线形态：字段字母序三桶，item 内 avgpt/sum/tps；double 整值带 .0。
        assert!(
            wire.starts_with("{\"statsDay\":{\"avgpt\":"),
            "unexpected wire: {}",
            wire
        );
        assert!(wire.contains("\"statsDay\":{\"avgpt\":3.0,\"sum\":3,\"tps\":"), "wire={}", wire);
        assert!(wire.contains("\"statsMinute\":{\"avgpt\":3.0,\"sum\":3,\"tps\":"), "wire={}", wire);
        // tps：minute span 10s、hour span 600s、day span 3600s → 3/10、3/600、3/3600。
        let day_tps = 3.0 / 3600.0;
        assert!(
            wire.contains(&format!("\"statsDay\":{{\"avgpt\":3.0,\"sum\":3,\"tps\":{}", fmt_f64(day_tps))),
            "wire={}",
            wire
        );

        // GROUP_GET_NUMS 键 topic@group（含 `@` 分隔，直读第二表项）。
        let resp2 = handle_view_broker_stats_data(&stats_request(GROUP_GET_NUMS, "SeedT@SeedG", 74));
        assert_eq!(resp2.code, RC::Success as i32);
        let wire2 = String::from_utf8(resp2.body.unwrap()).unwrap();
        assert!(
            wire2.contains("\"statsMinute\":{\"avgpt\":2.0,\"sum\":2,\"tps\":"),
            "wire2={}",
            wire2
        );
    }

    /// fmt_f64 单元：plain 值域整值 `.0` 尾巴、科学计数域 E 形与单数字补 `.0`、
    /// 非有限 → `null`、`-0.0`。
    #[test]
    fn fmt_f64_matches_fastjson_ryu() {
        assert_eq!(fmt_f64(0.0), "0.0");
        assert_eq!(fmt_f64(-0.0), "-0.0");
        assert_eq!(fmt_f64(25.0), "25.0");
        assert_eq!(fmt_f64(3600.0), "3600.0");
        assert_eq!(fmt_f64(0.5), "0.5");
        assert_eq!(fmt_f64(3.0 / 3600.0), "8.333333333333334E-4");
        assert_eq!(fmt_f64(1e7), "1.0E7");
        assert_eq!(fmt_f64(2.5e-4), "2.5E-4");
        assert_eq!(fmt_f64(1.0 / 0.0), "null");
        assert_eq!(fmt_f64(-1.0 / 0.0), "null");
        assert_eq!(fmt_f64(0.0 / 0.0), "null");
        // plain 边界：1e-3 与 9999999.0 走小数，1e-4/1e7 走科学计数。
        assert_eq!(fmt_f64(1e-3), "0.001");
        assert_eq!(fmt_f64(1e-4), "1.0E-4");
        assert_eq!(fmt_f64(9999999.0), "9999999.0");
    }
}
