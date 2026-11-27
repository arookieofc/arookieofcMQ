//! broker/admin_processor —— 1:1 对齐
//! `org.apache.rocketmq.broker.processor.AdminBrokerProcessor` 的 222/223 分支。
//!
//! - code 222 `INVOKE_BROKER_TO_RESET_OFFSET` → `resetOffset`（上游 master
//!   `AdminBrokerProcessor.java:1983-2009`）：`ResetOffsetRequestHeader` 解码 →
//!   服务端开关（`BrokerConfig#isUseServerSideResetOffset`，默认 true）开 →
//!   `resetOffsetInner`（2031-2114），关 → `Broker2Client#resetOffset` 扇出。
//! - code 223 `INVOKE_BROKER_TO_GET_CONSUMER_STATUS` → `getConsumerStatus`
//!   （上游 master 2116-2126）：`GetConsumerStatusRequestHeader` 解码 →
//!   `Broker2Client#getConsumeStatus` 扇出聚合。
//!
//! 版本偏差（已向上游 master 实测核实，见 `/tmp` 参考快照
//! `AdminBrokerProcessor-master.java`）：服务端重置分支（开关、
//! `resetOffsetInner`、header 的 `queueId`/`offset` 字段）在
//! `rocketmq-all-4.9.2` tag 不存在——该 tag 的 `resetOffset` 直转
//! `Broker2Client#resetOffset`（`FETCHED-AdminBrokerProcessor.java:998-1014`）；
//! 本移植按上游 master 形态落地，行号注均为 master 行号（另有说明除外）。
//!
//! 响应约定（同仓 `processor.rs` 处理器惯例）：响应恒以请求 `opaque` 配对
//! （`RemotingCommand::create_response(code, request.opaque)`；net 层再统一
//! `response.opaque = cmd.opaque`，此处显式入参不断言）。

use std::collections::BTreeMap;

use crate::broker::broker2client::{Broker2Client, BrokerClientDeps, CheckSender};
use crate::client::client_remoting::{encode_reset_offset_body, ResetOffsetBody};
use crate::client::rebalance::MessageQueue;
use crate::remoting::command::{LanguageCode, RemotingCommand, ResponseCode};

// ---------------------------------------------------------------------------
// 请求头 —— 对齐 `org.apache.rocketmq.remoting.protocol.header`
// ---------------------------------------------------------------------------

/// Java: `ResetOffsetRequestHeader extends TopicQueueRequestHeader`
///（上游 master `remoting/.../protocol/header/ResetOffsetRequestHeader.java` 全文；
/// 4.9.2 tag 版仅 `topic/group/timestamp/isForce` 四字段，`queueId`/`offset` 为
/// 服务端分支新增）。
///
/// - `topic` / `group` / `timestamp` / `isForce`：`@CFNotNull`；
/// - `queueId`：`int`，字段初值 `-1`（缺 ext 即 -1，全队列语义）；
/// - `offset`：`Long` 可空（缺 ext 即 `None`，走时间戳搜索）；
/// - `checkFields()` 为空（两版皆然），解码不抛“缺字段”异常。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResetOffsetRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `group`（`@CFNotNull`）
    pub group: String,
    /// Java: `queueId`（初值 -1；`>= 0` 定队列，`< 0` 全 `readQueueNums` 队列）
    pub queue_id: i32,
    /// Java: `offset`（`Long` 可空；`Some(!=-1)` 定点模式，否则时间戳搜索）
    pub offset: Option<i64>,
    /// Java: `timestamp`（`@CFNotNull`；`< 0` 取 broker 现最大位点）
    pub timestamp: i64,
    /// Java: `isForce`（`@CFNotNull`；服务端分支仅记日志用，见 `resetOffsetInner`
    /// 签名无该参——上游 master 2031 行）
    pub is_force: bool,
}

impl ResetOffsetRequestHeader {
    /// ext 字段解码（字段名与 Java 反射序列化名一致）。
    ///
    /// 缺字段语义（`checkFields` 为空，按 Java 反射解码等价）：
    /// - `topic`/`group` 缺或空 → `Err`（Java 后续 `selectTopicConfig(null)` 上浮，
    ///   netty 层记日志；此处无异常通道，按 `client_remoting#get_consume_status`
    ///   既有约定（“topic or group is null”）回 `SYSTEM_ERROR`，偏差已注）；
    /// - `queueId` 缺 → `-1`（Java 字段初值）； present 但非整数 → `Err`
    ///  （Java `parseInt` 抛 `RemotingCommandException`，同归 `SYSTEM_ERROR`）；
    /// - `offset` 缺 → `None`（Java `Long` 留 null）；present 但非整数 → `Err`；
    /// - `timestamp` 缺 → `0`（Java `long` 留初值）；present 但非整数 → `Err`；
    /// - `isForce` 缺 → `false`（Java `boolean` 留初值）；
    ///   `Boolean.parseBoolean` 语义（大小写不敏感的 `"true"`，永不抛错）。
    pub fn from_ext_fields(request: &RemotingCommand) -> Result<Self, String> {
        let topic = request.get_ext_field("topic").unwrap_or("").to_string();
        let group = request.get_ext_field("group").unwrap_or("").to_string();
        if topic.is_empty() || group.is_empty() {
            return Err("topic or group is null".to_string());
        }
        let queue_id = match request.get_ext_field("queueId") {
            None => -1,
            Some(v) => v
                .parse::<i32>()
                .map_err(|_| format!("queueId is invalid: {}", v))?,
        };
        let offset = match request.get_ext_field("offset") {
            None => None,
            Some(v) => Some(
                v.parse::<i64>()
                    .map_err(|_| format!("offset is invalid: {}", v))?,
            ),
        };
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
        Ok(Self {
            topic,
            group,
            queue_id,
            offset,
            timestamp,
            is_force,
        })
    }
}

/// Java: `GetConsumerStatusRequestHeader`（`common/.../header`，4.9.2 tag 与
/// 上游 master 同形）：`topic`/`group` `@CFNotNull`，`clientAddr` `@CFNullable`；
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
    /// ext 字段解码。`topic`/`group` 缺或空 → `Err`（约定同上，
    /// “topic or group is null”）；`clientAddr` 缺 → `None`
    ///（Java 留 null；`Broker2Client#getConsumeStatus` 内 `isBlank` 判空，
    /// `None` 与空串同为全员扇出，见 B5 方法注）。
    pub fn from_ext_fields(request: &RemotingCommand) -> Result<Self, String> {
        let topic = request.get_ext_field("topic").unwrap_or("").to_string();
        let group = request.get_ext_field("group").unwrap_or("").to_string();
        if topic.is_empty() || group.is_empty() {
            return Err("topic or group is null".to_string());
        }
        Ok(Self {
            topic,
            group,
            client_addr: request.get_ext_field("clientAddr").map(str::to_string),
        })
    }
}

// ---------------------------------------------------------------------------
// 222 INVOKE_BROKER_TO_RESET_OFFSET —— 对齐 `AdminBrokerProcessor#resetOffset`
// ---------------------------------------------------------------------------

/// Java: `resetOffset(ctx, request)`（上游 master 1983-2009 行）。
///
/// - header 解码（`ResetOffsetRequestHeader`，见上）→ 失败 `SYSTEM_ERROR`；
/// - `log.info("[reset-offset] reset offset started by {}...")`（1987-1989 行）
///   → `eprintln` 同形（偏差：std-only 分发无 `ChannelHandlerContext`，
///   远端地址填 `unknown`）；
/// - `brokerConfig.isUseServerSideResetOffset()`（1991 行）开 →
///   [`reset_offset_inner`]，关 → `language == CPP` 定 `isC`（2000-2006 行，
///   无 `default` 分支，非 CPP 全 `false`）→
///   `Broker2Client#resetOffset`（B5 `reset_offset_ex`，`opaque` 透传配对）。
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
    // Java master 1987-1989 行（`parseChannelRemoteAddr` 无 Rust 对应物，见上）。
    eprintln!(
        "[reset-offset] reset offset started by unknown. topic={}, group={}, timestamp={}, isForce={}",
        header.topic, header.group, header.timestamp, header.is_force,
    );

    if deps.use_server_side_reset_offset() {
        return reset_offset_inner(
            deps,
            &header.topic,
            &header.group,
            header.queue_id,
            header.timestamp,
            header.offset,
            request.opaque,
        );
    }

    // Java master 2000-2006 行：仅 CPP 置 isC。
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

/// Java: `searchOffsetByTimestamp(topic, queueId, timestamp)`（上游 master
/// 2011-2017 行）：`timestamp < 0` → `getMaxOffsetInQueue`，否则
/// `getOffsetInQueueByTime`。
/// 偏差：Java `throws ConsumeQueueException`；Rust store 访问子返回裸 `i64`
/// （无受检异常），`catch (ConsumeQueueException)` 无 Rust 对应物——范围/空表
/// 守卫逐字保留，见 [`reset_offset_inner`]。
fn search_offset_by_timestamp(
    deps: &impl BrokerClientDeps,
    topic: &str,
    queue_id: i32,
    timestamp: i64,
) -> i64 {
    if timestamp < 0 {
        deps.max_offset_in_queue(topic, queue_id)
    } else {
        deps.offset_in_queue_by_time(topic, queue_id, timestamp)
    }
}

/// Java: `resetOffsetInner(topic, group, queueId, timestamp, offset)`
///（上游 master 2031-2114 行；注意形参与任务简报一致，`isForce` 不在签名内）。
///
/// - 2032 行 `createResponseCommand(SUCCESS)` → 先建 SUCCESS 响应，错误分支改码；
/// - 2034-2038 行 slave 门 → `SYSTEM_ERROR` + `"Can not reset offset in slave broker"`
///  （`getMessageStoreConfig().getBrokerRole()` 经 `deps.is_slave()`）；
/// - 2043-2049 行 topic 缺失 → `TOPIC_NOT_EXIST` + `"Topic {t} does not exist"` + warn；
/// - 2051-2056 行组缺失 → `SUBSCRIPTION_GROUP_NOT_EXIST` +
///   `"Group {g} does not exist"` + warn；
/// - 2058-2083 行（`try`；Rust 无 `ConsumeQueueException`，见上）：
///   `queueId >= 0` 且 `offset != null && offset != -1` → min/max 范围门
///   （2063 行 `(min >= 0 && offset < min) || (offset > max + 1)`，`&&` 优先逐字保留）
///   → 越界 `SYSTEM_ERROR` + `"Target offset %d not in consume queue range [%d-%d]"`
///   （2066 行 `String.format`），否则时间戳搜索；`queueId < 0` →
///   全 `topicConfig.getReadQueueNums()` 队列时间戳搜索；
/// - 2085-2090 行空表 → `SYSTEM_ERROR` + `"No queues to reset."` + warn；
/// - 2092-2095 行逐条目 `consumerOffsetManager.assignResetOffset`；
/// - 2097-2112 行 `ResetOffsetBody{offsetTable}`（`brokerName` 装配）→ body →
///   终态 `SUCCESS`（初值保留）。
/// - 2101-2107 行 pop Inflight 清理 + pop-KV 清理 → **SKIP**
///  （本树无 pop 子系统：`PopInflightMessageCounter`/`PopConsumerService`
///   均未移植；位点表本身照常落位+回包）；
/// - 2111 行成功日志 → `eprintln` 同形（body JSON 同串）。
fn reset_offset_inner(
    deps: &impl BrokerClientDeps,
    topic: &str,
    group: &str,
    queue_id: i32,
    timestamp: i64,
    offset: Option<i64>,
    opaque: i64,
) -> RemotingCommand {
    // Java 2032 行：初值 SUCCESS。
    let mut response = RemotingCommand::create_response(ResponseCode::Success, opaque);

    // Java 2034-2038 行。
    if deps.is_slave() {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some("Can not reset offset in slave broker".to_string());
        return response;
    }

    // Java 2043-2049 行。
    let read_queue_nums = match deps.read_queue_nums(topic) {
        Some(n) => n,
        None => {
            response.code = ResponseCode::TopicNotExist as i32;
            response.remark = Some(format!("Topic {} does not exist", topic));
            eprintln!(
                "Reset offset failed, topic does not exist. topic={}, group={}",
                topic, group
            );
            return response;
        }
    };

    // Java 2051-2056 行。
    if !deps.subscription_group_exists(group) {
        response.code = ResponseCode::SubscriptionGroupNotExist as i32;
        response.remark = Some(format!("Group {} does not exist", group));
        eprintln!(
            "Reset offset failed, group does not exist. topic={}, group={}",
            topic, group
        );
        return response;
    }

    // Java 2058-2083 行（`try` 体；异常分支见函数注）。
    // BTreeMap 保 queueId 升序（Java HashMap 序未定义；线序由调用方决定，
    // 见 `encode_reset_offset_body` 注）。
    let mut queue_offset_map: BTreeMap<i32, i64> = BTreeMap::new();
    if queue_id >= 0 {
        // Java 2060 行：`null != offset && -1 != offset`（Long 拆箱比 -1）。
        let resolved = match offset {
            Some(o) if o != -1 => {
                // Java 2061-2068 行范围门。
                let min = deps.min_offset_in_queue(topic, queue_id);
                let max = deps.max_offset_in_queue(topic, queue_id);
                if (min >= 0 && o < min) || (o > max + 1) {
                    response.code = ResponseCode::SystemError as i32;
                    response.remark = Some(format!(
                        "Target offset {} not in consume queue range [{}-{}]",
                        o, min, max
                    ));
                    return response;
                }
                o
            }
            _ => search_offset_by_timestamp(deps, topic, queue_id, timestamp),
        };
        queue_offset_map.insert(queue_id, resolved);
    } else {
        // Java 2074-2077 行。
        for index in 0..read_queue_nums {
            queue_offset_map.insert(
                index,
                search_offset_by_timestamp(deps, topic, index, timestamp),
            );
        }
    }

    // Java 2085-2090 行。
    if queue_offset_map.is_empty() {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some("No queues to reset.".to_string());
        eprintln!("Reset offset aborted: no queues to reset");
        return response;
    }

    // Java 2092-2095 行。
    for (qid, off) in &queue_offset_map {
        deps.assign_reset_offset(topic, group, *qid, *off);
    }

    // Java 2097-2112 行（2101-2107 pop 门 SKIP，见函数注）。
    let broker_name = deps.broker_name().to_string();
    let body = ResetOffsetBody {
        offset_table: queue_offset_map
            .iter()
            .map(|(qid, off)| {
                (
                    MessageQueue {
                        topic: topic.to_string(),
                        broker_name: broker_name.clone(),
                        queue_id: *qid,
                    },
                    *off,
                )
            })
            .collect(),
    };
    let body_bytes = encode_reset_offset_body(&body);
    // Java 2111 行。
    eprintln!(
        "Reset offset, topic={}, group={}, queues={}",
        topic,
        group,
        String::from_utf8_lossy(&body_bytes),
    );
    response.body = Some(body_bytes);
    response
}

// ---------------------------------------------------------------------------
// 223 INVOKE_BROKER_TO_GET_CONSUMER_STATUS —— 对齐 `AdminBrokerProcessor#getConsumerStatus`
// ---------------------------------------------------------------------------

/// Java: `getConsumerStatus(ctx, request)`（上游 master 2116-2126 行；
/// 4.9.2 tag `FETCHED-AdminBrokerProcessor.java:1016-1026` 同形）。
///
/// - header 解码（`GetConsumerStatusRequestHeader`，见上）→ 失败 `SYSTEM_ERROR`；
/// - `log.info("[get-consumer-status] get consumer status by {}...")`（2121-2122 行）
///   → `eprintln` 同形（远端地址 `unknown`，偏差同 222）；
/// - 直转 `Broker2Client#getConsumeStatus`（B5 `get_consume_status`，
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
    // Java master 2121-2122 行。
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::broker2client::{
        BrokerConsumerChannel, MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL,
    };
    use crate::client::client_remoting::{
        decode_reset_offset_body, encode_get_consumer_status_body, GetConsumerStatusBody,
    };
    use crate::remoting::command::{RequestCode, ResponseCode as RC};
    use std::collections::{HashMap, HashSet};
    use std::sync::{Arc, Mutex};

    /// Wave B6 fake：服务端分支全可配 + 落位记录 + B5 扇出所需通道/位点表。
    struct FakeAdminDeps {
        broker_name: String,
        use_server_side: bool,
        slave: bool,
        read_queues: Option<i32>,
        write_queues: Option<i32>,
        groups: HashSet<String>,
        min_offsets: HashMap<i32, i64>,
        max_offsets: HashMap<i32, i64>,
        by_time_offsets: HashMap<i32, i64>,
        consumer_offsets: HashMap<i32, i64>,
        channels: Vec<BrokerConsumerChannel>,
        assigned: Mutex<Vec<(String, String, i32, i64)>>,
    }

    impl FakeAdminDeps {
        fn new() -> Self {
            Self {
                broker_name: "broker-a".to_string(),
                use_server_side: true,
                slave: false,
                read_queues: Some(2),
                write_queues: Some(2),
                groups: HashSet::from(["G".to_string()]),
                min_offsets: HashMap::new(),
                max_offsets: HashMap::new(),
                by_time_offsets: HashMap::new(),
                consumer_offsets: HashMap::new(),
                channels: Vec::new(),
                assigned: Mutex::new(Vec::new()),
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
        fn use_server_side_reset_offset(&self) -> bool {
            self.use_server_side
        }
        fn is_slave(&self) -> bool {
            self.slave
        }
        fn read_queue_nums(&self, _topic: &str) -> Option<i32> {
            self.read_queues
        }
        fn subscription_group_exists(&self, group: &str) -> bool {
            self.groups.contains(group)
        }
        fn min_offset_in_queue(&self, _topic: &str, queue_id: i32) -> i64 {
            self.min_offsets.get(&queue_id).copied().unwrap_or(0)
        }
        fn assign_reset_offset(&self, topic: &str, group: &str, queue_id: i32, offset: i64) {
            self.assigned
                .lock()
                .unwrap()
                .push((topic.to_string(), group.to_string(), queue_id, offset));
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

    // --- header 解码 ---

    #[test]
    fn reset_header_full_and_defaults() {
        let req = reset_request(
            "T",
            "G",
            &[("queueId", "3"), ("offset", "77"), ("timestamp", "5"), ("isForce", "TRUE")],
            1,
        );
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!(h.topic, "T");
        assert_eq!(h.group, "G");
        assert_eq!(h.queue_id, 3);
        assert_eq!(h.offset, Some(77));
        assert_eq!(h.timestamp, 5);
        assert!(h.is_force);

        // 缺 queueId/offset/timestamp/isForce → Java 字段初值。
        let req = admin_request(
            RequestCode::InvokeBrokerToResetOffset,
            &[("topic", "T"), ("group", "G")],
            2,
        );
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!((h.queue_id, h.offset, h.timestamp, h.is_force), (-1, None, 0, false));
    }

    #[test]
    fn reset_header_rejects_bad_fields() {
        // 缺 topic/group。
        let req = admin_request(RequestCode::InvokeBrokerToResetOffset, &[("group", "G")], 1);
        assert_eq!(
            ResetOffsetRequestHeader::from_ext_fields(&req).unwrap_err(),
            "topic or group is null"
        );
        // 非整数 queueId（Java parseInt 抛错 → SYSTEM_ERROR）。
        let req = reset_request("T", "G", &[("queueId", "x")], 1);
        assert!(ResetOffsetRequestHeader::from_ext_fields(&req).is_err());
        let req = reset_request("T", "G", &[("offset", "1.5")], 1);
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

    // --- 服务端分支（resetOffsetInner） ---

    fn server_client() -> Broker2Client<FakeAdminSender> {
        Broker2Client::with_sender(FakeAdminSender::new())
    }

    #[test]
    fn inner_slave_role_refused() {
        let mut deps = FakeAdminDeps::new();
        deps.slave = true;
        let resp = handle_reset_offset(&server_client(), &deps, &reset_request("T", "G", &[], 41));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("Can not reset offset in slave broker"));
        assert_eq!(resp.opaque, 41);
        assert!(deps.assigned.lock().unwrap().is_empty());
    }

    #[test]
    fn inner_topic_missing() {
        let mut deps = FakeAdminDeps::new();
        deps.read_queues = None;
        let resp = handle_reset_offset(&server_client(), &deps, &reset_request("NoT", "G", &[], 42));
        assert_eq!(resp.code, RC::TopicNotExist as i32);
        assert_eq!(resp.remark.as_deref(), Some("Topic NoT does not exist"));
        assert_eq!(resp.opaque, 42);
    }

    #[test]
    fn inner_group_missing() {
        let deps = FakeAdminDeps::new();
        let resp = handle_reset_offset(&server_client(), &deps, &reset_request("T", "NoG", &[], 43));
        assert_eq!(resp.code, RC::SubscriptionGroupNotExist as i32);
        assert_eq!(resp.remark.as_deref(), Some("Group NoG does not exist"));
        assert_eq!(resp.opaque, 43);
    }

    #[test]
    fn inner_direct_offset_out_of_range() {
        let mut deps = FakeAdminDeps::new();
        deps.min_offsets.insert(1, 10);
        deps.max_offsets.insert(1, 100);
        // Java 2063 行：(min>=0 && o<min) || (o>max+1)；101 == max+1 合法，102 越界。
        let ok = handle_reset_offset(
            &server_client(),
            &deps,
            &reset_request("T", "G", &[("queueId", "1"), ("offset", "101")], 44),
        );
        assert_eq!(ok.code, RC::Success as i32);
        let bad = handle_reset_offset(
            &server_client(),
            &deps,
            &reset_request("T", "G", &[("queueId", "1"), ("offset", "102")], 45),
        );
        assert_eq!(bad.code, RC::SystemError as i32);
        assert_eq!(
            bad.remark.as_deref(),
            Some("Target offset 102 not in consume queue range [10-100]")
        );
        let low = handle_reset_offset(
            &server_client(),
            &deps,
            &reset_request("T", "G", &[("queueId", "1"), ("offset", "9")], 46),
        );
        assert_eq!(low.code, RC::SystemError as i32);
        assert!(low.remark.unwrap().contains("[10-100]"));
    }

    #[test]
    fn inner_direct_offset_assigns_and_returns_body() {
        let mut deps = FakeAdminDeps::new();
        deps.min_offsets.insert(0, 0);
        deps.max_offsets.insert(0, 100);
        let resp = handle_reset_offset(
            &server_client(),
            &deps,
            &reset_request("T", "G", &[("queueId", "0"), ("offset", "30")], 47),
        );
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 47);
        assert_eq!(
            *deps.assigned.lock().unwrap(),
            vec![("T".to_string(), "G".to_string(), 0, 30)]
        );
        // 回包体：ResetOffsetBody + brokerName 装配（B5 `encode_reset_offset_body` 复用）。
        let body = decode_reset_offset_body(resp.body.as_ref().unwrap()).unwrap();
        assert_eq!(body.offset_table.len(), 1);
        assert_eq!(body.offset_table[0].0.topic, "T");
        assert_eq!(body.offset_table[0].0.broker_name, "broker-a");
        assert_eq!(body.offset_table[0].0.queue_id, 0);
        assert_eq!(body.offset_table[0].1, 30);
    }

    #[test]
    fn inner_timestamp_search_all_read_queues() {
        let mut deps = FakeAdminDeps::new();
        // timestamp<0 → max；queueId<0 → 全 readQueueNums(2) 队列。
        deps.max_offsets.insert(0, 100);
        deps.max_offsets.insert(1, 200);
        let resp = handle_reset_offset(&server_client(), &deps, &reset_request("T", "G", &[], 48));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(
            *deps.assigned.lock().unwrap(),
            vec![
                ("T".to_string(), "G".to_string(), 0, 100),
                ("T".to_string(), "G".to_string(), 1, 200),
            ]
        );
        let body = decode_reset_offset_body(resp.body.as_ref().unwrap()).unwrap();
        assert_eq!(body.offset_table.len(), 2);

        // timestamp>=0 → 按时间搜索（by_time 表）。
        let mut deps2 = FakeAdminDeps::new();
        deps2.by_time_offsets.insert(0, 50);
        deps2.by_time_offsets.insert(1, 60);
        let req = reset_request("T", "G", &[("timestamp", "1720000000000")], 49);
        let resp2 = handle_reset_offset(&server_client(), &deps2, &req);
        assert_eq!(resp2.code, RC::Success as i32);
        assert_eq!(
            *deps2.assigned.lock().unwrap(),
            vec![
                ("T".to_string(), "G".to_string(), 0, 50),
                ("T".to_string(), "G".to_string(), 1, 60),
            ]
        );
    }

    #[test]
    fn inner_no_queues_to_reset() {
        let mut deps = FakeAdminDeps::new();
        deps.read_queues = Some(0);
        let resp = handle_reset_offset(&server_client(), &deps, &reset_request("T", "G", &[], 50));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("No queues to reset."));
        assert!(deps.assigned.lock().unwrap().is_empty());
    }

    #[test]
    fn inner_offset_minus_one_falls_back_to_search() {
        // Java 2060 行：offset == -1 视为缺省 → 时间戳搜索。
        let mut deps = FakeAdminDeps::new();
        deps.max_offsets.insert(0, 88);
        let resp = handle_reset_offset(
            &server_client(),
            &deps,
            &reset_request("T", "G", &[("queueId", "0"), ("offset", "-1")], 51),
        );
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(
            *deps.assigned.lock().unwrap(),
            vec![("T".to_string(), "G".to_string(), 0, 88)]
        );
    }

    // --- 非服务端分支：委托 B5 Broker2Client ---

    #[test]
    fn non_server_side_delegates_220_wire() {
        let mut deps = FakeAdminDeps::new();
        deps.use_server_side = false;
        deps.consumer_offsets.insert(0, 10);
        deps.consumer_offsets.insert(1, 20);
        deps.max_offsets.insert(0, 100);
        deps.max_offsets.insert(1, 100);
        deps.channels = vec![FakeAdminDeps::ch("cid-1")];
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        // header isForce=true；B5 `reset_offset_ex` 线上恒写 isForce=false（B5 注）。
        let req = reset_request("T", "G", &[("isForce", "true")], 52);
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 52);
        let sent = sender.oneway.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].1.code, RequestCode::ResetConsumerClientOffset as i32);
        assert_eq!(sent[0].1.code, 220);
        assert_eq!(sent[0].1.get_ext_field("topic"), Some("T"));
        assert_eq!(sent[0].1.get_ext_field("group"), Some("G"));
        assert_eq!(sent[0].1.get_ext_field("isForce"), Some("false"));
        // 回包体沿 B5 形态（ResetOffsetBody 可解）。
        decode_reset_offset_body(resp.body.as_ref().unwrap()).unwrap();
    }

    #[test]
    fn non_server_side_cpp_sets_is_c_wire() {
        let mut deps = FakeAdminDeps::new();
        deps.use_server_side = false;
        deps.write_queues = Some(1);
        deps.consumer_offsets.insert(0, 10);
        deps.max_offsets.insert(0, 100);
        deps.channels = vec![FakeAdminDeps::ch("cid-1")];
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let mut req = reset_request("T", "G", &[], 53);
        req.language = LanguageCode::Cpp;
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        // isC 只改下行 220 请求体（ResetOffsetBodyForC List 形）；回包恒 map 形（B5 642-647 行）。
        let sent = sender.oneway.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let wire = String::from_utf8(sent[0].1.body.clone().unwrap()).unwrap();
        assert!(wire.starts_with("{\"offsetTable\":["), "unexpected wire: {}", wire);
    }

    // --- 223 INVOKE_BROKER_TO_GET_CONSUMER_STATUS ---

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
            54,
        );
        let resp = handle_get_consumer_status(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 54);
        // B5 聚合体：两 client 均落表（originClientId 缺省 → 全员扇出）。
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("cid-1"), "unexpected wire: {}", wire);
        assert!(wire.contains("cid-2"), "unexpected wire: {}", wire);
    }

    #[test]
    fn status_header_error_keeps_opaque() {
        let deps = FakeAdminDeps::new();
        let req = admin_request(RequestCode::InvokeBrokerToGetConsumerStatus, &[("topic", "T")], 55);
        let resp = handle_get_consumer_status(&server_client(), &deps, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("topic or group is null"));
        assert_eq!(resp.opaque, 55);
    }

    #[test]
    fn reset_header_error_keeps_opaque() {
        let deps = FakeAdminDeps::new();
        let req = admin_request(RequestCode::InvokeBrokerToResetOffset, &[("group", "G")], 56);
        let resp = handle_reset_offset(&server_client(), &deps, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 56);
    }
}
