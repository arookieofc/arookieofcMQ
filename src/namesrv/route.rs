//! namesrv 包 —— 1:1 对齐 `org.apache.rocketmq.namesrv`
//!
//! | Rust 模块   | Java 类                                     |
//! |------------|---------------------------------------------|
//! | `route`    | `RouteInfoManager` / `BrokerLiveInfo` / `DataVersion` |
//!
//! Java 版 Namesrv 是无状态路由中心：Broker 定期(默认 30s)发 REGISTER_BROKER,
//! Namesrv 维护 topic → broker 队列映射表；Client 通过 GET_ROUTEINFO_BY_TOPIC 拉取。

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------
// QueueData / BrokerData —— 对齐 org.apache.rocketmq.common.route
// ---------------------------------------------------------------------------

/// Java: org.apache.rocketmq.common.protocol.route.QueueData
///
/// 偏差：Java 原文 5 字段（brokerName/readQueueNums/writeQueueNums/perm/
/// topicSysFlag），无 `queue_id`；此处多出的 `queue_id` 仅为兼容既有行格式
/// 编解码（`namesrv::processor` 的 `Q\u{1}…` 行）而保留，恒为 0，
/// 不参与 JSON 输出（见 `encode_json`）。
#[derive(Debug, Clone, PartialEq)]
pub struct QueueData {
    pub queue_id: i32,
    pub broker_name: String,
    /// Java: readQueueNums
    pub read_queue_nums: i32,
    /// Java: writeQueueNums
    pub write_queue_nums: i32,
    /// Java: perm（6 = 读|写）
    pub perm: i32,
    /// Java: topicSysFlag
    pub topic_sys_flag: i32,
}

/// Java: org.apache.rocketmq.common.protocol.route.BrokerData
#[derive(Debug, Clone, PartialEq)]
pub struct BrokerData {
    /// Java: cluster —— broker 所属集群
    pub cluster: String,
    /// Java: brokerName
    pub broker_name: String,
    /// Java: brokerAddrs: brokerId → address（0=MASTER）
    pub broker_addrs: HashMap<i64, String>,
}

/// Java: BrokerLiveInfo —— 注册上线的 broker 会话（心跳维持）
#[derive(Debug, Clone)]
pub struct BrokerLiveInfo {
    pub last_update_timestamp: i64,
    /// Java: dataVersion: DataVersion —— 该 broker 的 topic 配置版本
    /// （REGISTER_BROKER body 的 TopicConfigSerializeWrapper.dataVersion；
    /// QUERY_DATA_VERSION 探询即比对它）
    pub data_version: crate::common::data_version::DataVersion,
    /// Java: haServerAddr —— master 的 HA 服务地址（slave 同步用）
    pub ha_server_addr: Option<String>,
    /// Java: `BrokerLiveInfo.channel`（Netty `Channel`）的 std-only 身份对等物 ——
    /// 调用方分配的通道 token（`register_..._and_channel` 记入）；
    /// `on_channel_destroy` 以它做 `==` 身份比对（Java 462-476 行 `==` 语义），
    /// `None` = 未知通道 → 按 remoteAddr 回退（Java 479-484 行）。
    pub channel_id: Option<u64>,
}

/// Java: RegisterBrokerResult —— REGISTER_BROKER 的应答体
///
/// 对齐 `org.apache.rocketmq.namesrv.routeinfo.RegisterBrokerResult`:
/// master 侧为空；slave 注册时回填 masterAddr / haServerAddr。
#[derive(Debug, Clone, Default)]
pub struct RegisterBrokerResult {
    /// Java: haServerAddr
    pub ha_server_addr: Option<String>,
    /// Java: masterAddr
    pub master_addr: Option<String>,
}

/// Java `TopicConfig` 默认 perm（`PERM_READ | PERM_WRITE = 6`）——
/// 旧 3 元组注册（无 perm 字段）按 Java `TopicConfig` 默认值补齐用
const DEFAULT_TOPIC_PERM: i32 = crate::common::PERM_READ | crate::common::PERM_WRITE;

/// Java: `RouteInfoManager#BROKER_CHANNEL_EXPIRED_TIME`（51 行：
/// `1000 * 120` = 120s）—— broker 心跳过期阈值；
/// `scanNotActiveBroker` 摘除条件即 `now - lastUpdate > 该值`。
pub const BROKER_CHANNEL_EXPIRED_TIME_MILLIS: i64 = 120_000;

// ---------------------------------------------------------------------------
// TopicConfigEntry —— REGISTER_BROKER 携带的 topic 配置子集
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.common.TopicConfig` 中 namesrv 建路由所需的子集。
///
/// Java 原文（`RouteInfoManager#registerBroker` 146-158 行）遍历
/// `topicConfigWrapper.getTopicConfigTable()`（`TopicConfig` 全量字段：
/// topicName/readQueueNums/writeQueueNums/perm/topicFilterType/topicSysFlag/order…），
/// std-only 版只取路由必需的 5 项；`topicFilterType`/`order` 与路由无关不建模
/// （偏差：Java 侧携带但 namesrv 建表不用，此处直接忽略）。
#[derive(Debug, Clone, PartialEq)]
pub struct TopicConfigEntry {
    /// Java: `TopicConfig.topicName`
    pub topic: String,
    /// Java: `TopicConfig.readQueueNums`
    pub read_queue_nums: i32,
    /// Java: `TopicConfig.writeQueueNums`
    pub write_queue_nums: i32,
    /// Java: `TopicConfig.perm`
    pub perm: i32,
    /// Java: `TopicConfig.topicSysFlag`
    pub topic_sys_flag: i32,
}

impl TopicConfigEntry {
    /// 新建一条 topic 配置（字段含义见各字段的 Java 对照注）
    pub fn new(
        topic: &str,
        read_queue_nums: i32,
        write_queue_nums: i32,
        perm: i32,
        topic_sys_flag: i32,
    ) -> Self {
        Self {
            topic: topic.to_string(),
            read_queue_nums,
            write_queue_nums,
            perm,
            topic_sys_flag,
        }
    }
}

// ---------------------------------------------------------------------------
// TopicRouteData —— 对齐 org.apache.rocketmq.common.protocol.route.TopicRouteData
// ---------------------------------------------------------------------------

/// Java: TopicRouteData —— 应答 GET_ROUTEINFO_BY_TOPIC 的数据体
///
/// 对齐 `org.apache.rocketmq.common.protocol.route.TopicRouteData`：
/// `orderTopicConf`（可空，orderMessageEnable 时由 processor 回填）、
/// `queueDatas`、`brokerDatas`、`filterServerTable`（brokerAddr →
/// filterServer 地址列表；无 filterServer 的地址对应空数组，
/// Java 原文此处记 null，见 [`TopicRouteData::encode_json`] 偏差注）。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TopicRouteData {
    pub queue_datas: Vec<QueueData>,
    pub broker_datas: Vec<BrokerData>,
    /// Java: orderTopicConf（`pickupTopicRouteData` 后由
    /// `DefaultRequestProcessor#getRouteInfoByTopic` 355-361 行回填）
    pub order_topic_conf: Option<String>,
    /// Java: filterServerTable（`pickupTopicRouteData` 395-396/419-422 行回填）
    pub filter_server_table: HashMap<String, Vec<String>>,
}

impl TopicRouteData {
    /// Java: `TopicRouteData.decode(body, TopicRouteData.class)` ——
    /// JSON 反序列化（`RemotingSerializable` fastjson 形态）。
    ///
    /// 双形态兼容：body 以 `{` 开头 → JSON（当前线格式）；否则按
    /// std-only 旧行格式（`"Q\u{1}..." / "B\u{1}..."` 行，`\u{1}` 分隔）
    /// 解码，供尚未切换到 JSON 的调用方过渡。JSON 优先保证与
    /// `encode_json` 自洽；行格式语义与改前完全一致。
    pub fn decode_body(body: &[u8]) -> Result<Self, String> {
        let text = String::from_utf8_lossy(body);
        if text.trim_start().starts_with('{') {
            return Self::decode_json(text.trim());
        }
        Self::decode_row_format(&text)
    }

    /// 旧行格式解码（改前 `decode_body` 本体，原样保留）。
    fn decode_row_format(text: &str) -> Result<Self, String> {
        let mut data = TopicRouteData::default();
        for line in text.lines() {
            let line = line.trim_end_matches('\n');
            if line.is_empty() {
                continue;
            }
            let f: Vec<&str> = line.split('\u{1}').collect();
            match f.first() {
                Some(&"Q") => {
                    // brokerName / readQueueNums / writeQueueNums / perm /
                    // topicSysFlag / queueId（编码侧顺序）
                    if f.len() >= 7 {
                        data.queue_datas.push(QueueData {
                            broker_name: f[1].to_string(),
                            read_queue_nums: f[2].parse().map_err(|_| "bad readQueueNums")?,
                            write_queue_nums: f[3].parse().map_err(|_| "bad writeQueueNums")?,
                            perm: f[4].parse().map_err(|_| "bad perm")?,
                            topic_sys_flag: f[5].parse().map_err(|_| "bad topicSysFlag")?,
                            queue_id: f[6].parse().map_err(|_| "bad queueId")?,
                        });
                    }
                }
                Some(&"B") => {
                    // cluster / brokerName / brokerAddrs（"id=addr,..."）
                    if f.len() >= 4 {
                        let mut broker_addrs = HashMap::new();
                        for pair in f[3].split(',') {
                            if pair.is_empty() {
                                continue;
                            }
                            let mut it = pair.splitn(2, '=');
                            if let (Some(id), Some(addr)) = (it.next(), it.next()) {
                                if let Ok(id) = id.parse::<i64>() {
                                    broker_addrs.insert(id, addr.to_string());
                                }
                            }
                        }
                        data.broker_datas.push(BrokerData {
                            cluster: f[1].to_string(),
                            broker_name: f[2].to_string(),
                            broker_addrs,
                        });
                    }
                }
                _ => return Err(format!("bad route body line: {:?}", line)),
            }
        }
        Ok(data)
    }

    /// Java: `TopicRouteData.encode()`（`RemotingSerializable` fastjson 形态，
    /// 字段名与 Java 一致：`queueDatas`/`brokerDatas`/`filterServerTable`，
    /// 另有可空的 `orderTopicConf`）。
    ///
    /// 偏差：Java `pickupTopicRouteData` 419-422 行对无 filterServer 的地址
    /// 记 `filterServerMap.put(addr, null)`（fastjson 默认输出 `"addr":null`）；
    /// std-only 统一记空数组（`"addr":[]`），解码侧把 null 与缺键都视为
    /// 空列表（见 `decode_json`），与 Java 侧互通。
    /// `orderTopicConf` 为 None 时省略该键（fastjson 默认不输出 null 字段）。
    /// 键输出顺序与 Java 声明序无关（解码按 key 查找，不依赖顺序）。
    pub fn encode_json(&self) -> String {
        let qs: Vec<String> = self.queue_datas.iter().map(|q| q.encode_json()).collect();
        let bs: Vec<String> = self.broker_datas.iter().map(|b| b.encode_json()).collect();
        let mut addrs: Vec<&String> = self.filter_server_table.keys().collect();
        addrs.sort();
        let fs: Vec<String> = addrs
            .iter()
            .map(|addr| {
                let servers: Vec<String> = self.filter_server_table[*addr]
                    .iter()
                    .map(|s| format!("\"{}\"", json_escape(s)))
                    .collect();
                format!("\"{}\":[{}]", json_escape(addr), servers.join(","))
            })
            .collect();
        let mut out = format!(
            "{{\"queueDatas\":[{}],\"brokerDatas\":[{}],\"filterServerTable\":{{{}}}}}",
            qs.join(","),
            bs.join(","),
            fs.join(",")
        );
        if let Some(conf) = &self.order_topic_conf {
            out.pop();
            out.push_str(&format!(",\"orderTopicConf\":\"{}\"}}", json_escape(conf)));
        }
        out
    }

    /// Java: `TopicRouteData.decode(body, TopicRouteData.class)` 的 std-only
    /// 对应（解 `encode_json` 形状与 Java 同名字段；未知键忽略；
    /// `filterServerTable` 缺键或值为 null → 空表/空列表；
    /// `orderTopicConf` 缺键 → None）。
    pub fn decode_json(text: &str) -> Result<Self, String> {
        let t = text.trim();
        if !(t.starts_with('{') && t.ends_with('}')) {
            return Err("TopicRouteData 非 JSON 对象".to_string());
        }
        let mut data = TopicRouteData::default();
        if let Some(raw) = json_find_value(t, "queueDatas") {
            let inner = json_strip_brackets(raw).ok_or("queueDatas 非数组")?;
            for item in json_split_top_level(inner) {
                data.queue_datas.push(QueueData::decode_json(item)?);
            }
        } else {
            return Err("缺 queueDatas".to_string());
        }
        if let Some(raw) = json_find_value(t, "brokerDatas") {
            let inner = json_strip_brackets(raw).ok_or("brokerDatas 非数组")?;
            for item in json_split_top_level(inner) {
                data.broker_datas.push(BrokerData::decode_json(item)?);
            }
        } else {
            return Err("缺 brokerDatas".to_string());
        }
        if let Some(raw) = json_find_value(t, "filterServerTable") {
            let raw = raw.trim();
            if !raw.eq_ignore_ascii_case("null") {
                let inner = json_strip_object(raw).ok_or("filterServerTable 非对象")?;
                for pair in json_split_top_level(inner) {
                    let (k, v) = json_split_kv_pair(pair).ok_or("filterServer 条目非法")?;
                    let addr = k.to_string();
                    let v = v.trim();
                    if v.eq_ignore_ascii_case("null") {
                        data.filter_server_table.insert(addr, Vec::new());
                    } else {
                        data.filter_server_table
                            .insert(addr, json_decode_string_array(v)?);
                    }
                }
            }
        }
        if let Some(raw) = json_find_value(t, "orderTopicConf") {
            let raw = raw.trim();
            if !raw.eq_ignore_ascii_case("null") {
                data.order_topic_conf = Some(json_unescape(raw)?);
            }
        }
        Ok(data)
    }
}

// ---------------------------------------------------------------------------
// JSON 编解码 —— Java fastjson 文本互通（字段名与 Java 一致，供 PhaseB 复用）
// ---------------------------------------------------------------------------

impl QueueData {
    /// Java: `QueueData` fastjson 编码（`brokerName/readQueueNums/
    /// writeQueueNums/perm/topicSysFlag`；`queue_id` 系 Rust 侧行格式兼容字段，
    /// Java 无此键，不输出）。
    pub fn encode_json(&self) -> String {
        format!(
            "{{\"brokerName\":\"{}\",\"readQueueNums\":{},\"writeQueueNums\":{},\"perm\":{},\"topicSysFlag\":{}}}",
            json_escape(&self.broker_name),
            self.read_queue_nums,
            self.write_queue_nums,
            self.perm,
            self.topic_sys_flag
        )
    }

    /// 与 `encode_json` 对称的解码（未知键忽略；`queue_id` 置 0）。
    pub fn decode_json(text: &str) -> Result<Self, String> {
        let t = text.trim();
        if !(t.starts_with('{') && t.ends_with('}')) {
            return Err("QueueData 非 JSON 对象".to_string());
        }
        let get = |key: &str| json_find_value(t, key).ok_or_else(|| format!("缺 {}", key));
        Ok(QueueData {
            queue_id: 0,
            broker_name: json_unescape(get("brokerName")?)?,
            read_queue_nums: json_parse_i32(get("readQueueNums")?)?,
            write_queue_nums: json_parse_i32(get("writeQueueNums")?)?,
            perm: json_parse_i32(get("perm")?)?,
            topic_sys_flag: json_parse_i32(get("topicSysFlag")?)?,
        })
    }
}

impl BrokerData {
    /// Java: `BrokerData` fastjson 编码（`cluster/brokerName/brokerAddrs`；
    /// `brokerAddrs` 键为 brokerId 的十进制串，地址排序后输出以保证确定性）。
    pub fn encode_json(&self) -> String {
        let mut ids: Vec<i64> = self.broker_addrs.keys().copied().collect();
        ids.sort();
        let pairs: Vec<String> = ids
            .iter()
            .map(|id| {
                format!(
                    "\"{}\":\"{}\"",
                    id,
                    json_escape(&self.broker_addrs[id])
                )
            })
            .collect();
        format!(
            "{{\"cluster\":\"{}\",\"brokerName\":\"{}\",\"brokerAddrs\":{{{}}}}}",
            json_escape(&self.cluster),
            json_escape(&self.broker_name),
            pairs.join(",")
        )
    }

    /// 与 `encode_json` 对称的解码（未知键忽略）。
    pub fn decode_json(text: &str) -> Result<Self, String> {
        let t = text.trim();
        if !(t.starts_with('{') && t.ends_with('}')) {
            return Err("BrokerData 非 JSON 对象".to_string());
        }
        let get = |key: &str| json_find_value(t, key).ok_or_else(|| format!("缺 {}", key));
        let mut broker_addrs = HashMap::new();
        let raw_addrs = get("brokerAddrs")?;
        let inner = json_strip_object(raw_addrs).ok_or("brokerAddrs 非对象")?;
        for pair in json_split_top_level(inner) {
            let (k, v) = json_split_kv_pair(pair).ok_or("brokerAddrs 条目非法")?;
            let id: i64 = k
                .trim()
                .parse()
                .map_err(|_| format!("brokerId 非整数: {}", k))?;
            broker_addrs.insert(id, json_unescape(v)?);
        }
        Ok(BrokerData {
            cluster: json_unescape(get("cluster")?)?,
            broker_name: json_unescape(get("brokerName")?)?,
            broker_addrs,
        })
    }
}

// ---------------------------------------------------------------------------
// TopicList / ClusterInfo —— 对齐 org.apache.rocketmq.common.protocol.body
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.common.protocol.body.TopicList`
///（`topicList` + `brokerAddr`；`getSystemTopicList` 会回填后者；
/// 缺省 `brokerAddr` 为空串）。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TopicList {
    /// Java: topicList
    pub topic_list: Vec<String>,
    /// Java: brokerAddr（仅 system 列表回填，其余分支为空串）
    pub broker_addr: String,
}

impl TopicList {
    /// Java: `TopicList.encode()`（`RemotingSerializable` fastjson 形态）。
    pub fn encode(&self) -> Vec<u8> {
        let topics: Vec<String> = self
            .topic_list
            .iter()
            .map(|t| format!("\"{}\"", json_escape(t)))
            .collect();
        format!(
            "{{\"topicList\":[{}],\"brokerAddr\":\"{}\"}}",
            topics.join(","),
            json_escape(&self.broker_addr)
        )
        .into_bytes()
    }

    /// Java: `TopicList.decode(body, TopicList.class)` 的 std-only 对应。
    /// `brokerAddr` 缺键 → 空串（Java 缺省）；`topicList` 缺键 → 报错。
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let t = String::from_utf8_lossy(bytes);
        let t = t.trim();
        if !(t.starts_with('{') && t.ends_with('}')) {
            return Err("TopicList 非 JSON 对象".to_string());
        }
        let raw = json_find_value(t, "topicList").ok_or("缺 topicList".to_string())?;
        let list = json_decode_string_array(raw)?;
        let broker_addr = match json_find_value(t, "brokerAddr") {
            Some(raw) => {
                let raw = raw.trim();
                if raw.eq_ignore_ascii_case("null") {
                    String::new()
                } else {
                    json_unescape(raw)?
                }
            }
            None => String::new(),
        };
        Ok(TopicList {
            topic_list: list,
            broker_addr,
        })
    }
}

/// JSON 字符串转义（`"`、`\`、控制字符；中文原文直写 UTF-8，与 fastjson 一致）
fn json_escape(src: &str) -> String {
    let mut out = String::with_capacity(src.len() + 2);
    for c in src.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// JSON 字符串反转义（入参含外层引号），`processor` 解析注册体复用
pub(crate) fn json_unescape(raw: &str) -> Result<String, String> {
    let t = raw.trim();
    if !(t.len() >= 2 && t.starts_with('"') && t.ends_with('"')) {
        return Err(format!("非 JSON 字符串: {}", t));
    }
    let inner = &t[1..t.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut it = inner.chars();
    while let Some(c) = it.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match it.next() {
            Some('"') => out.push('"'),
            Some('\\') => out.push('\\'),
            Some('/') => out.push('/'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('u') => {
                let hex: String = it.by_ref().take(4).collect();
                if hex.len() != 4 {
                    return Err("非法 \\u 转义".to_string());
                }
                let cp =
                    u32::from_str_radix(&hex, 16).map_err(|_| "非法 \\u 转义".to_string())?;
                out.push(char::from_u32(cp).ok_or("非法 \\u 转义".to_string())?);
            }
            Some(o) => return Err(format!("非法转义 \\{}", o)),
            None => return Err("截断的转义".to_string()),
        }
    }
    Ok(out)
}

/// 在 JSON 对象片段中找顶层 `"key"` 对应的值切片（跳过嵌套与引号内干扰；
/// 命中要求冒号紧跟，返回值已 trim，字符串含外层引号），`processor` 复用
pub(crate) fn json_find_value<'a>(src: &'a str, key: &str) -> Option<&'a str> {
    let pat = format!("\"{}\"", key);
    let mut rest = src;
    loop {
        let i = rest.find(&pat)?;
        let mut after = rest[i + pat.len()..].trim_start();
        if !after.starts_with(':') {
            rest = &rest[i + pat.len()..];
            continue;
        }
        after = after[1..].trim_start();
        return Some(json_value_span(after));
    }
}

/// 取一个完整 JSON 值（对象/数组/字符串/数字字面量）的切片
/// （仅在 ASCII 边界处切割，多字节字符不受影响）
fn json_value_span(src: &str) -> &str {
    let b = src.as_bytes();
    if b.is_empty() {
        return src;
    }
    match b[0] {
        b'"' => {
            let mut i = 1;
            while i < b.len() {
                if b[i] == b'\\' {
                    i += 2;
                    continue;
                }
                if b[i] == b'"' {
                    return &src[..=i];
                }
                i += 1;
            }
            src
        }
        b'{' | b'[' => {
            let (open, close) = if b[0] == b'{' { (b'{', b'}') } else { (b'[', b']') };
            let mut depth = 0;
            let mut i = 0;
            let mut in_str = false;
            while i < b.len() {
                let c = b[i];
                if in_str {
                    if c == b'\\' {
                        i += 1;
                    } else if c == b'"' {
                        in_str = false;
                    }
                } else if c == b'"' {
                    in_str = true;
                } else if c == open {
                    depth += 1;
                } else if c == close {
                    depth -= 1;
                    if depth == 0 {
                        return &src[..=i];
                    }
                }
                i += 1;
            }
            src
        }
        _ => {
            let mut i = 0;
            while i < b.len() && !matches!(b[i], b',' | b'}' | b']') {
                i += 1;
            }
            src[..i].trim_end()
        }
    }
}

/// 顶层逗号切分（跳过嵌套与引号内逗号），`processor` 解析注册体复用
pub(crate) fn json_split_top_level(src: &str) -> Vec<&str> {
    let b = src.as_bytes();
    let mut parts = Vec::new();
    let mut depth_curly: i32 = 0;
    let mut depth_sq: i32 = 0;
    let mut in_str = false;
    let mut start = 0;
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if in_str {
            if c == b'\\' {
                i += 1;
            } else if c == b'"' {
                in_str = false;
            }
        } else {
            match c {
                b'"' => in_str = true,
                b'{' => depth_curly += 1,
                b'}' => depth_curly -= 1,
                b'[' => depth_sq += 1,
                b']' => depth_sq -= 1,
                b',' if depth_curly == 0 && depth_sq == 0 => {
                    parts.push(src[start..i].trim());
                    start = i + 1;
                }
                _ => {}
            }
        }
        i += 1;
    }
    let last = src[start..].trim();
    if !last.is_empty() {
        parts.push(last);
    }
    parts
}

/// 去数组外层 `[...]`，`processor` 解析注册体复用
pub(crate) fn json_strip_brackets(raw: &str) -> Option<&str> {
    let t = raw.trim();
    if t.starts_with('[') && t.ends_with(']') && t.len() >= 2 {
        Some(t[1..t.len() - 1].trim())
    } else {
        None
    }
}

/// 去对象外层 `{...}`，`processor` 解析注册体复用
pub(crate) fn json_strip_object(raw: &str) -> Option<&str> {
    let t = raw.trim();
    if t.starts_with('{') && t.ends_with('}') && t.len() >= 2 {
        Some(t[1..t.len() - 1].trim())
    } else {
        None
    }
}

/// 切分 `"key": value` 对（key 为无转义引号串，如 brokerAddrs 的数字键
/// 与 topicConfigTable 的 topic 名；Java topic 名不含引号，见 TopicValidator），
/// `processor` 解析注册体复用
pub(crate) fn json_split_kv_pair(pair: &str) -> Option<(&str, &str)> {
    let p = pair.trim();
    let body = p.strip_prefix('"')?;
    let end = body.find('"')?;
    let key = &body[..end];
    let rest = body[end + 1..].trim_start();
    let val = rest.strip_prefix(':')?;
    Some((key, val.trim()))
}

/// 解析 JSON 整数（perm/readQueueNums 等），`processor` 解析注册体复用
pub(crate) fn json_parse_i32(raw: &str) -> Result<i32, String> {
    raw.trim()
        .parse()
        .map_err(|_| format!("非整数: {}", raw.trim()))
}

/// 解析 JSON 字符串数组（`["a","b"]`；`null` 视为缺键，由调用方处理），
/// `processor` 解析 filterServerList 复用
pub(crate) fn json_decode_string_array(raw: &str) -> Result<Vec<String>, String> {
    let inner = json_strip_brackets(raw.trim()).ok_or("非 JSON 数组".to_string())?;
    let mut out = Vec::new();
    for item in json_split_top_level(inner) {
        out.push(json_unescape(item)?);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// TopicSysFlag —— 对齐 org.apache.rocketmq.common.sysflag.TopicSysFlag
// ---------------------------------------------------------------------------

/// Java: `TopicSysFlag.FLAG_UNIT`（单元化 topic 标记位）
pub const TOPIC_SYS_FLAG_UNIT: i32 = 0x1;
/// Java: `TopicSysFlag.FLAG_UNIT_SUB`（有单元化订阅标记位）
pub const TOPIC_SYS_FLAG_UNIT_SUB: i32 = 0x1 << 1;

/// Java: `TopicSysFlag#hasUnitFlag`
pub fn has_unit_flag(sys_flag: i32) -> bool {
    (sys_flag & TOPIC_SYS_FLAG_UNIT) == TOPIC_SYS_FLAG_UNIT
}

/// Java: `TopicSysFlag#hasUnitSubFlag`
pub fn has_unit_sub_flag(sys_flag: i32) -> bool {
    (sys_flag & TOPIC_SYS_FLAG_UNIT_SUB) == TOPIC_SYS_FLAG_UNIT_SUB
}

// ---------------------------------------------------------------------------
// RouteInfoManager —— 对齐 org.apache.rocketmq.namesrv.routeinfo.RouteInfoManager
// ---------------------------------------------------------------------------

pub struct RouteInfoManager {
    /// Java: topicQueueTable: topic → {brokerName → QueueData}
    topic_queue_table: Mutex<HashMap<String, HashMap<String, QueueData>>>,
    /// Java: brokerAddrTable: brokerName → BrokerData
    broker_addr_table: Mutex<HashMap<String, BrokerData>>,
    /// Java: brokerLiveTable: brokerAddr → BrokerLiveInfo
    broker_live_table: Mutex<HashMap<String, BrokerLiveInfo>>,
    /// Java: clusterAddrTable: cluster → {brokerName}（unregister 摘除用）
    cluster_addr_table: Mutex<HashMap<String, std::collections::HashSet<String>>>,
    /// Java: filterServerTable: brokerAddr → [filterServer]（113 行；
    /// 新版 REGISTER_BROKER（`registerBrokerWithFilterServer`）回填，
    /// `pickupTopicRouteData` 按 brokerAddr 逐个抄入路由应答）
    filter_server_table: Mutex<HashMap<String, Vec<String>>>,
    /// 偏差：`RouteInfoManager.java` 无此字段（路由变更不计数；
    /// `DataVersion` 只存在于各 `BrokerLiveInfo` 与 topic 配置内）。
    /// std-only 本地变更计数器（register/unregister/delete 递增），仅内部单调标记用，
    /// 不参与任何线格式。
    data_version: AtomicI64,
    /// Java: brokerHousekeepingInterval（默认 120s）—— 超时摘除 broker；
    /// 默认值取 `BROKER_CHANNEL_EXPIRED_TIME_MILLIS`（Java 51 行）。
    broker_live_timeout_millis: i64,
}

impl RouteInfoManager {
    pub fn new() -> Self {
        Self {
            topic_queue_table: Mutex::new(HashMap::new()),
            broker_addr_table: Mutex::new(HashMap::new()),
            broker_live_table: Mutex::new(HashMap::new()),
            cluster_addr_table: Mutex::new(HashMap::new()),
            filter_server_table: Mutex::new(HashMap::new()),
            data_version: AtomicI64::new(0),
            broker_live_timeout_millis: BROKER_CHANNEL_EXPIRED_TIME_MILLIS,
        }
    }

    fn now_millis() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }

    /// Java: `RouteInfoManager#registerBroker` 简化入口（旧签名，兼容保留）。
    ///
    /// 行为与改前一致：master 注册（brokerId=0）+ 无版本信息。
    pub fn register_broker(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_addr: &str,
        queues: Vec<(String, i32, i32)>, // (topic, read_nums, write_nums)
    ) -> i64 {
        self.register_broker_with_id(
            cluster,
            broker_name,
            0,
            broker_addr,
            None,
            queues,
            crate::common::data_version::DataVersion::new(),
        )
        .0
    }

    /// Java: registerBroker 完整形态（4.9.2，103-196 行）—— 旧版
    /// `registerBroker` 入口（`processRequest` 97-98 行版本分叉的低版本侧，
    /// body 为 `TopicConfigSerializeWrapper`，`filterServerList=null`）。
    ///
    /// 偏差：Java 原文（4.9.2，103-196 行）入参为 `TopicConfigSerializeWrapper`
    ///（含各 topic 的真实 `perm`/`topicSysFlag` 与 `dataVersion`）；std-only 旧调用链
    ///（`namesrv::processor` 的 `topicConfigList` 内联格式 `topic:read:write`）只带读写队列数，
    ///此处按 Java `TopicConfig` 默认值（`perm=6`/`topicSysFlag=0`）补齐后转调
    /// [`register_broker_with_topic_configs`]。另因旧 3 元组不带版本、无法做版本门控，
    /// 为保守起见旧路径恒重建队列（`check_version_gate=false`）；需版本门控防抖动时
    /// 请直接调 [`register_broker_with_topic_configs`]。
    pub fn register_broker_with_id(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_id: i64,
        broker_addr: &str,
        ha_server_addr: Option<&str>,
        queues: Vec<(String, i32, i32)>,
        data_version: crate::common::data_version::DataVersion,
    ) -> (i64, RegisterBrokerResult) {
        let topics: Vec<TopicConfigEntry> = queues
            .into_iter()
            .map(|(topic, read_nums, write_nums)| {
                TopicConfigEntry::new(
                    &topic,
                    read_nums,
                    write_nums,
                    DEFAULT_TOPIC_PERM,
                    0,
                )
            })
            .collect();
        self.register_broker_impl(
            cluster,
            broker_name,
            broker_id,
            broker_addr,
            ha_server_addr,
            &topics,
            &data_version,
            false,
            None,
            None,
        )
    }

    /// Java: `RouteInfoManager#registerBroker` 全字段形态（4.9.2，103-196 行），
    /// 即新版 `registerBrokerWithFilterServer` 的 namesrv 侧落点
    ///（`DefaultRequestProcessor#registerBrokerWithFilterServer` 203-248 行
    /// 传 `filterServerBody.getFilterServerList()`）。
    ///
    /// 完整复刻原文 7 步：1. clusterAddrTable 登记；2. registerFirst 判定；
    /// 3. 同地址换 ID 先摘旧条目；4. 仅 MASTER 且（版本变更 || 首次注册）才
    /// `createAndUpdateQueueData`（版本门控防抖动）；5. brokerLiveTable 记心跳；
    /// 6. `filterServerList != null` 才更新 filterServerTable（空表删键）；
    /// 7. 非 master 回填 masterAddr/haServerAddr。
    /// 返回 (dataVersion, RegisterBrokerResult)。
    pub fn register_broker_with_topic_configs(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_id: i64,
        broker_addr: &str,
        ha_server_addr: Option<&str>,
        topics: Vec<TopicConfigEntry>,
        data_version: crate::common::data_version::DataVersion,
        filter_server_list: Option<Vec<String>>,
    ) -> (i64, RegisterBrokerResult) {
        self.register_broker_impl(
            cluster,
            broker_name,
            broker_id,
            broker_addr,
            ha_server_addr,
            &topics,
            &data_version,
            true,
            filter_server_list,
            None,
        )
    }

    /// `register_broker_with_topic_configs` 的通道记名版 ——
    /// `channel_id` 记入 `BrokerLiveInfo.channel_id`
    ///（Java 160-168 行 `new BrokerLiveInfo(..., channel, ...)`），
    /// 供 `on_channel_destroy` 做 `==` 身份定位（Java 462-476 行）。
    /// 无通道语境的调用沿用无 channel 版（`channel_id=None` → 摘除时按地址回退）。
    pub fn register_broker_with_topic_configs_and_channel(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_id: i64,
        broker_addr: &str,
        ha_server_addr: Option<&str>,
        topics: Vec<TopicConfigEntry>,
        data_version: crate::common::data_version::DataVersion,
        filter_server_list: Option<Vec<String>>,
        channel_id: Option<u64>,
    ) -> (i64, RegisterBrokerResult) {
        self.register_broker_impl(
            cluster,
            broker_name,
            broker_id,
            broker_addr,
            ha_server_addr,
            &topics,
            &data_version,
            true,
            filter_server_list,
            channel_id,
        )
    }

    /// 注册核心实现（Java 113-196 行）。
    ///
    /// `check_version_gate=true` 时执行 Java 148-149 行门控：
    /// `isBrokerTopicConfigChanged || registerFirst` 才重建队列；
    /// 旧 3 元组路径传 `false`（无版本可比，保守重建，见旧函数偏差注）。
    /// 门控探询必须发生在 brokerLiveTable 覆盖写入之前（读到的是上次版本，
    /// 与 Java 148 行在 160 行 put 之前求值一致）。
    fn register_broker_impl(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_id: i64,
        broker_addr: &str,
        ha_server_addr: Option<&str>,
        topics: &[TopicConfigEntry],
        data_version: &crate::common::data_version::DataVersion,
        check_version_gate: bool,
        filter_server_list: Option<Vec<String>>,
        channel_id: Option<u64>,
    ) -> (i64, RegisterBrokerResult) {
        let mut result = RegisterBrokerResult::default();
        // 1. Java 117-122: clusterAddrTable.put(cluster, {brokerName})
        self.cluster_addr_table
            .lock()
            .unwrap()
            .entry(cluster.to_string())
            .or_default()
            .insert(broker_name.to_string());

        // 2/3. Java 124-144: registerFirst 判定 + 同地址换 ID 先摘旧条目
        // （slave 升 master：先删 `<1, addr>` 再插 `<0, addr>`；同一 IP:PORT
        // 在 brokerAddrTable 只能有一条记录）
        let register_first = {
            let mut table = self.broker_addr_table.lock().unwrap();
            let is_new_name = !table.contains_key(broker_name);
            let broker_data = table
                .entry(broker_name.to_string())
                .or_insert_with(|| BrokerData {
                    cluster: cluster.to_string(),
                    broker_name: broker_name.to_string(),
                    broker_addrs: HashMap::new(),
                });
            broker_data
                .broker_addrs
                .retain(|id, addr| !(addr == broker_addr && *id != broker_id));
            let old_addr = broker_data
                .broker_addrs
                .insert(broker_id, broker_addr.to_string());
            // Java 144: registerFirst = registerFirst || (null == oldAddr)
            is_new_name || old_addr.is_none()
        };

        // 4. Java 146-158: 仅 MASTER_ID 才 createAndUpdateQueueData，
        // 且受版本门控（变更或首次才重建，防抖动）
        if crate::common::mix_all::MASTER_ID == broker_id
            && (!check_version_gate
                || register_first
                || self.is_broker_topic_config_changed(broker_addr, data_version))
        {
            for cfg in topics {
                self.create_and_update_queue_data(broker_name, cfg);
            }
        }

        // 5. Java 160-168: brokerLiveTable.put（覆盖写；dataVersion 存快照，
        // channel 记名——Java `new BrokerLiveInfo(..., channel, ...)`）
        self.broker_live_table.lock().unwrap().insert(
            broker_addr.to_string(),
            BrokerLiveInfo {
                last_update_timestamp: Self::now_millis(),
                data_version: data_version.clone(),
                ha_server_addr: ha_server_addr.map(|s| s.to_string()),
                channel_id,
            },
        );

        // 6. Java 170-176: filterServerList != null 才更新；
        // 空表删键（broker 下线 filterServer 时清掉旧记录）
        if let Some(list) = filter_server_list {
            let mut filter_table = self.filter_server_table.lock().unwrap();
            if list.is_empty() {
                filter_table.remove(broker_addr);
            } else {
                filter_table.insert(broker_addr.to_string(), list);
            }
        }

        // 7. Java 178-187: 非 master 注册 → 回填 masterAddr / haServerAddr
        if crate::common::mix_all::MASTER_ID != broker_id {
            let master_addr = {
                let addr_table = self.broker_addr_table.lock().unwrap();
                addr_table
                    .get(broker_name)
                    .and_then(|b| b.broker_addrs.get(&crate::common::mix_all::MASTER_ID))
                    .cloned()
            };
            if let Some(master_addr) = master_addr {
                if let Some(info) = self.broker_live_table.lock().unwrap().get(&master_addr) {
                    result.ha_server_addr = info.ha_server_addr.clone();
                    result.master_addr = Some(master_addr);
                }
            }
        }
        let v = self.data_version.fetch_add(1, Ordering::SeqCst) + 1;
        (v, result)
    }

    /// Java: `RouteInfoManager#createAndUpdateQueueData`（218-253 行）。
    ///
    /// 全字段建表：`perm`/`topicSysFlag` 取 `TopicConfig` 真值（旧硬编码 6/0 已消除）。
    /// 同 broker 同 topic 已存在且全字段相等 → 保留不重建（Java 239-240，
    /// 版本门控之下的第二层防抖）；变更 → 替换（单 broker 单条目，map insert
    /// 语义等价于 Java 241-244 的先删后加）；该 topic 首见 → 建表。
    fn create_and_update_queue_data(&self, broker_name: &str, cfg: &TopicConfigEntry) {
        let new_queue = QueueData {
            queue_id: 0,
            broker_name: broker_name.to_string(),
            read_queue_nums: cfg.read_queue_nums,
            write_queue_nums: cfg.write_queue_nums,
            perm: cfg.perm,
            topic_sys_flag: cfg.topic_sys_flag,
        };
        let mut table = self.topic_queue_table.lock().unwrap();
        match table.get_mut(&cfg.topic) {
            None => {
                let mut per_broker = HashMap::new();
                per_broker.insert(broker_name.to_string(), new_queue);
                table.insert(cfg.topic.clone(), per_broker);
            }
            Some(per_broker) => match per_broker.get(broker_name) {
                // Java 239-240: qd.equals(queueData) → 加：此处相等则不动
                Some(old) if *old == new_queue => {}
                // Java 241-244: 变更则移除旧条目后加入新条目
                _ => {
                    per_broker.insert(broker_name.to_string(), new_queue);
                }
            },
        }
    }

    /// Java: getAllTopicRouteData / pickupTopicRouteData(topic)（387-440 行）
    ///
    /// `filterServerTable` 按 brokerAddr 逐个回填（Java 419-422；
    /// 无记录的地址填空列表，Java 原文填 null，见 `encode_json` 偏差注）。
    /// `orderTopicConf` 由 `namesrv::processor` 按 KV 回填（Java 356-361），
    /// 此处留 None。
    ///
    /// 偏差（顺序）：Java 403 行 `setQueueDatas(queueDataList)` 为注册顺序的
    /// live 列表，412 行 `brokerDataList` 按 `brokerNameSet`（`HashSet`）迭代序；
    /// 此处 queue 按 broker 名排序、brokerData 随 queue 序，保证确定性
    ///（内容等价，顺序未定义；单 topic 多 broker 时与 Java 字节序可能不同）。
    pub fn get_route_info(&self, topic: &str) -> Option<TopicRouteData> {
        let queue_table = self.topic_queue_table.lock().unwrap();
        let per_broker = queue_table.get(topic)?;
        let addr_table = self.broker_addr_table.lock().unwrap();

        let mut queue_datas: Vec<QueueData> = per_broker.values().cloned().collect();
        queue_datas.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));

        // Java: brokerNameSet 逐个查 brokerAddrTable，命中才 foundBrokerData=true
        let mut broker_datas = Vec::new();
        let mut found_broker_data = false;
        for q in &queue_datas {
            if let Some(b) = addr_table.get(&q.broker_name) {
                broker_datas.push(b.clone());
                found_broker_data = true;
            }
        }
        // Java: `if (foundBrokerData && foundQueueData) return topicRouteData;
        //        return null;` —— QueueData 指向的 broker 全部不在
        // brokerAddrTable 时返回 null（→ TOPIC_NOT_EXIST），而非空 broker 列表
        if !found_broker_data {
            return None;
        }
        let filter_table = self.filter_server_table.lock().unwrap();
        let mut filter_server_table = HashMap::new();
        for b in &broker_datas {
            for addr in b.broker_addrs.values() {
                let servers = filter_table.get(addr).cloned().unwrap_or_default();
                filter_server_table.insert(addr.clone(), servers);
            }
        }
        Some(TopicRouteData {
            queue_datas,
            broker_datas,
            order_topic_conf: None,
            filter_server_table,
        })
    }

    /// Java: `RouteInfoManager#scanNotActiveBroker`（442-454 行）—— 定时任务，
    /// 逐条检查 `lastUpdateTimestamp + BROKER_CHANNEL_EXPIRED_TIME(120s) < now`
    ///（447 行；`long` 加法回绕语义，此处 `wrapping_add` 逐字对齐）。
    /// 过期条目逐个处理（Java 448-452 行：先 `RemotingUtil.closeChannel(channel)`，
    /// 再 `it.remove()`，最后 `onChannelDestroy(addr, channel)`）。
    ///
    /// 偏差：`RemotingUtil.closeChannel`（448 行）无 std-only 对等物 —— 通道断开由
    /// `remoting::net` 的 `ChannelEventListener::on_channel_close` 回调驱动，
    /// 该回调同样转调 `on_channel_destroy`；此处只做内存摘除（通道视为已断）。
    /// Java 442-443 行在无锁 `HashMap` 上直接迭代（单线程调度器假设）；
    /// 此处 `Mutex` 分段加锁：每次只取首个过期条目并摘除 live 行后即放锁，
    /// 再走 `on_channel_destroy`（其内部同样先读锁定位后写锁摘除），
    /// 避免持锁重入自死锁；逐条循环重扫保证并发注册的更新心跳可见。
    pub fn scan_not_active_broker(&self) {
        loop {
            let now = Self::now_millis();
            // Java 443-447 行的一次迭代步进：首个过期条目（`it.remove()` 对等）。
            let expired: Option<(String, Option<u64>)> = {
                let mut live = self.broker_live_table.lock().unwrap();
                let hit = live
                    .iter()
                    .find(|(_, info)| {
                        info.last_update_timestamp.wrapping_add(self.broker_live_timeout_millis)
                            < now
                    })
                    .map(|(addr, info)| (addr.clone(), info.channel_id));
                // Java 449 行 `it.remove()`：先摘 live 行（`onChannelDestroy`
                // 内 490 行重复摘除即空操作，与 Java 两次摘除一致）。
                if let Some((addr, _)) = &hit {
                    live.remove(addr);
                }
                hit
            };
            match expired {
                // Java 451 行：`onChannelDestroy(next.getKey(), next.getValue().getChannel())`
                Some((addr, channel_id)) => self.on_channel_destroy(&addr, channel_id),
                None => break,
            }
        }
    }

    /// Java: `RouteInfoManager#onChannelDestroy`（456-575 行）——通道断开/过期
    /// 摘除。`remote_addr` 为断开连接的远端地址，`channel_id` 为通道身份 token
    ///（Java `Channel` 的 std-only 对等物，见 `register_broker_impl` 参数注）。
    ///
    /// 复刻原文两段式（读锁探询 → 写锁摘除；此处 Mutex 分段加锁等价）：
    /// 1. 读锁扫 `brokerLiveTable`，找 `channel ==` 身份命中的条目
    ///    （Java 462-476：`channel` 判空 + `==` 引用比对，无 `.equals`）；
    ///    命中 → `brokerAddrFound=true`；
    /// 2. 未命中 → 回退为 `remoteAddr` 本身（Java 479-484：
    ///    `if (!brokerAddrFound) brokerAddr = remoteAddr`）；
    /// 3. 写锁全量清理（Java 486-575）：摘 live + filterServer 条目；定位该地址
    ///    归属（首个匹配即停，Java 494-519）精确摘 `brokerAddrTable`；遍历
    ///    `clusterAddrTable` 摘名（空 cluster 并删，Java 521-541）；`topicQueueTable`
    ///    按名清路由（Java 543-567）。
    ///
    /// 偏差：Java 原文还 `RemotingUtil.closeChannel(channel)`（scan 侧已关，
    /// 事件侧通道已断）；std-only 无 Channel 建模，只做内存表摘除。
    pub fn on_channel_destroy(&self, remote_addr: &str, channel_id: Option<u64>) {
        // 1-2. Java 462-484：channel 身份定位，找不到回退 remoteAddr。
        // `channel_id=None`（未知通道，如旧注册路径）直接回退地址匹配。
        let broker_addr: String = if let Some(id) = channel_id {
            let live = self.broker_live_table.lock().unwrap();
            live.iter()
                .find(|(_, info)| info.channel_id == Some(id))
                .map(|(addr, _)| addr.clone())
                .unwrap_or_else(|| remote_addr.to_string())
        } else {
            remote_addr.to_string()
        };
        // 3. 精确摘除复用地址路径（与 Java 486-575 同表同顺序）。
        self.unregister_broker_by_addr(&broker_addr);
    }

    /// Java: `RouteInfoManager#unregisterBroker`（304-362 行）——按
    /// (clusterName, brokerAddr, brokerName, brokerId) 精确摘除（UNREGISTER_BROKER 请求路径，
    /// Java 签名 `unregisterBroker(clusterName, brokerAddr, brokerName, brokerId)`）。
    ///
    /// - brokerLiveTable 按 brokerAddr 摘（Java 312）；
    ///   filterServerTable 按 brokerAddr 并摘（Java 318）；
    /// - brokerAddrTable 按 brokerName 取、按 brokerId 摘（Java 321-327），
    ///   不按地址横扫全表（多 brokerId 同机不误伤）；
    /// - 仅该名下地址清空时才删 brokerName，并清 clusterAddrTable 对应条目
    ///   （空 cluster 并删，防泄漏，Java 339-353），再调
    ///   `removeTopicByBrokerName`（Java 354）；
    /// - 否则同名其他副本的路由不受影响。
    ///
    /// 偏差：Java 原文还关 Netty Channel；std-only 无 Channel 建模，只做内存摘除。
    pub fn unregister_broker(
        &self,
        cluster_name: &str,
        broker_addr: &str,
        broker_name: &str,
        broker_id: i64,
    ) {
        // Java 312: brokerLiveTable.remove(brokerAddr)
        let live_removed = self
            .broker_live_table
            .lock()
            .unwrap()
            .remove(broker_addr)
            .is_some();
        // Java 318: filterServerTable.remove(brokerAddr)
        self.filter_server_table
            .lock()
            .unwrap()
            .remove(broker_addr);
        // Java 320-337: 精确摘除该 brokerId，名下无地址才删名
        let mut remove_broker_name = false;
        {
            let mut addr_table = self.broker_addr_table.lock().unwrap();
            if let Some(data) = addr_table.get_mut(broker_name) {
                data.broker_addrs.remove(&broker_id);
                if data.broker_addrs.is_empty() {
                    addr_table.remove(broker_name);
                    remove_broker_name = true;
                }
            }
        }
        // Java 339-355: 删名后清 cluster 表（空 cluster 并删）+ 清 topic
        if remove_broker_name {
            {
                let mut cluster_table = self.cluster_addr_table.lock().unwrap();
                if let Some(names) = cluster_table.get_mut(cluster_name) {
                    names.remove(broker_name);
                    if names.is_empty() {
                        cluster_table.remove(cluster_name);
                    }
                }
            }
            self.remove_topic_by_broker_name(broker_name);
        }
        if live_removed || remove_broker_name {
            self.data_version.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Java: `onChannelDestroy` 经 brokerAddr 摘除（456-575 行；scanNotActiveBroker
    /// 与无精确四元组的 UNREGISTER_BROKER 请求共用此路径）。
    ///
    /// 只摘拥有该地址的**一条**精确条目（先定位所属 brokerName + brokerId 再删，
    /// 对齐 Java 494-519 找到首个匹配即停；改前横扫全表、同地址多名/多 Id
    /// 会被一并清空——多 brokerId 同机误伤回归见单测）。
    /// 仅该名下地址清空时才删名、清 cluster 表（遍历全表摘名、空 cluster 并删，
    /// 对齐 Java 521-541，防泄漏）、清 topic（Java 543-567）。
    ///
    /// 偏差：Java 原文还关 Netty Channel；std-only
    /// 无 Channel 建模，只做内存表摘除。
    pub fn unregister_broker_by_addr(&self, broker_addr: &str) {
        // 1. Java 490-491: brokerLiveTable + filterServerTable 按地址摘
        let live_removed = self
            .broker_live_table
            .lock()
            .unwrap()
            .remove(broker_addr)
            .is_some();
        self.filter_server_table
            .lock()
            .unwrap()
            .remove(broker_addr);
        // 2. Java 494-519：定位该地址的唯一归属（首个匹配即停）
        let found: Option<(String, i64)> = {
            let addr_table = self.broker_addr_table.lock().unwrap();
            let mut hit = None;
            for (name, data) in addr_table.iter() {
                if let Some((id, _)) = data
                    .broker_addrs
                    .iter()
                    .find(|(_, a)| a.as_str() == broker_addr)
                {
                    hit = Some((name.clone(), *id));
                    break;
                }
            }
            hit
        };
        let had_addr_entry = found.is_some();
        // 3. 精确摘除该 (brokerName, brokerId)；名下无地址才删名
        let mut removed_name: Option<String> = None;
        if let Some((name, id)) = found {
            let mut addr_table = self.broker_addr_table.lock().unwrap();
            // 二次确认归属（scan 与并发注册交错时可能已变；不符则视为已摘除）
            let owned = addr_table
                .get(&name)
                .and_then(|d| d.broker_addrs.get(&id))
                .map(|a| a == broker_addr)
                .unwrap_or(false);
            if owned {
                if let Some(data) = addr_table.get_mut(&name) {
                    data.broker_addrs.remove(&id);
                    if data.broker_addrs.is_empty() {
                        addr_table.remove(&name);
                        removed_name = Some(name);
                    }
                }
            }
        }
        // 4. Java 521-541：遍历 clusterAddrTable 摘除该名（空 cluster 并删，
        // 防泄漏；命中即 break）；Java 543-567：removeTopicByBrokerName
        if let Some(name) = removed_name {
            {
                let mut cluster_table = self.cluster_addr_table.lock().unwrap();
                let mut empty_cluster: Option<String> = None;
                for (cluster, names) in cluster_table.iter_mut() {
                    if names.remove(&name) {
                        if names.is_empty() {
                            empty_cluster = Some(cluster.clone());
                        }
                        break;
                    }
                }
                if let Some(cluster) = empty_cluster {
                    cluster_table.remove(&cluster);
                }
            }
            self.remove_topic_by_broker_name(&name);
        }
        if live_removed || had_addr_entry {
            self.data_version.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Java: `RouteInfoManager#removeTopicByBrokerName`（364-385 行）——
    /// 遍历 topicQueueTable 移除该 broker 的全部 QueueData，
    /// 队列清空的 topic 并删（Java 380-383）。
    fn remove_topic_by_broker_name(&self, broker_name: &str) {
        let mut queue_table = self.topic_queue_table.lock().unwrap();
        queue_table.retain(|_, per_broker| {
            per_broker.retain(|_, q| q.broker_name != broker_name);
            !per_broker.is_empty()
        });
    }

    /// Java: deleteTopic(topic) —— Namesrv 管理接口 DELETE_TOPIC
    pub fn delete_topic(&self, topic: &str) -> bool {
        self.data_version.fetch_add(1, Ordering::SeqCst);
        self.topic_queue_table
            .lock()
            .unwrap()
            .remove(topic)
            .is_some()
    }

    /// Java: `RouteInfoManager#getAllClusterInfo`（67-72 行）——
    /// `ClusterInfo{b brokerAddrTable, clusterAddrTable}.encode()`。
    /// 返回 JSON 字节（`RemotingSerializable` fastjson 形态，字段名与 Java 一致）。
    ///
    /// 偏差：Java 由 fastjson 按 HashMap 迭代序输出；此处按名排序输出，
    /// 保证确定性（内容等价，键序无关）。
    pub fn get_all_cluster_info(&self) -> Vec<u8> {
        // Java: ClusterInfo{brokerAddrTable, clusterAddrTable}（body 包）
        let addr_table = self.broker_addr_table.lock().unwrap();
        let mut names: Vec<&String> = addr_table.keys().collect();
        names.sort();
        let brokers: Vec<String> = names
            .iter()
            .map(|n| format!("\"{}\":{}", json_escape(n), addr_table[*n].encode_json()))
            .collect();
        let cluster_table = self.cluster_addr_table.lock().unwrap();
        let mut clusters: Vec<&String> = cluster_table.keys().collect();
        clusters.sort();
        let cluster_entries: Vec<String> = clusters
            .iter()
            .map(|c| {
                let mut members: Vec<&String> = cluster_table[*c].iter().collect();
                members.sort();
                let ms: Vec<String> =
                    members.iter().map(|m| format!("\"{}\"", json_escape(m))).collect();
                format!("\"{}\":[{}]", json_escape(c), ms.join(","))
            })
            .collect();
        format!(
            "{{\"brokerAddrTable\":{{{}}},\"clusterAddrTable\":{{{}}}}}",
            brokers.join(","),
            cluster_entries.join(",")
        )
        .into_bytes()
    }

    /// Java: `RouteInfoManager#getSystemTopicList`（625-655 行）——
    /// `TopicList{topicList=[cluster 名..., broker 名...], brokerAddr=首个地址}.encode()`。
    /// `topicList` 为 `HashSet`（625-633 行 `add/addAll`；cluster 名与 broker 名
    /// 相同时只保留一项，去重语义见 `system_topic_list_dedups_cluster_broker_collision`）。
    ///
    /// 偏差：Java 输出顺序由 `HashMap`/`HashSet` 迭代序决定（未定义）；
    /// 此处按 cluster 名排序、member 名排序后收集并去重，保证确定性
    ///（内容等价，键序无关）；`brokerAddr` 取最小 broker 名的最小 brokerId 地址
    ///（Java 635-646 行取迭代首个 broker 的首个地址，未定义，此处确定性替代）。
    pub fn get_system_topic_list(&self) -> Vec<u8> {
        let cluster_table = self.cluster_addr_table.lock().unwrap();
        let mut seen = std::collections::HashSet::new();
        let mut topics = Vec::new();
        let mut clusters: Vec<&String> = cluster_table.keys().collect();
        clusters.sort();
        for c in clusters {
            // Java 631-632 行：先加 cluster 名，再加其全部 broker 名；
            // HashSet.add 语义：cluster==broker 碰撞只保留一项。
            for name in std::iter::once(c).chain({
                let mut members: Vec<&String> = cluster_table[c].iter().collect();
                members.sort();
                members
            }) {
                if seen.insert((*name).clone()) {
                    topics.push((*name).clone());
                }
            }
        }
        let broker_addr = {
            let addr_table = self.broker_addr_table.lock().unwrap();
            let mut names: Vec<&String> = addr_table.keys().collect();
            names.sort();
            names
                .first()
                .and_then(|n| {
                    let mut ids: Vec<&i64> = addr_table[*n].broker_addrs.keys().collect();
                    ids.sort();
                    ids.first().map(|id| addr_table[*n].broker_addrs[*id].clone())
                })
                .unwrap_or_default()
        };
        TopicList {
            topic_list: topics,
            broker_addr,
        }
        .encode()
    }

    /// Java: `RouteInfoManager#getUnitTopics`（688-712 行）——
    /// 首个 QueueData 含 unit 标记的 topic（`TopicSysFlag.hasUnitFlag`）。
    ///
    /// 偏差：Java 取 topic 列表中首个 QueueData；std-only 按 broker 名排序后取
    /// 首个（同 topic 多 broker 时 Java 取插入首项，此处取最小名项；同 topic
    /// 各副本 sysFlag 正常一致，见 deviations）。
    pub fn get_unit_topics(&self) -> Vec<u8> {
        self.get_flagged_topic_list(Self::is_unit_topic, false)
    }

    /// Java: `RouteInfoManager#getHasUnitSubTopicList`（714-738 行）——
    /// 首个 QueueData 含 unit-sub 标记的 topic。
    pub fn get_has_unit_sub_topic_list(&self) -> Vec<u8> {
        self.get_flagged_topic_list(Self::is_unit_sub_topic, false)
    }

    /// Java: `RouteInfoManager#getHasUnitSubUnUnitTopicList`（740-765 行）——
    /// 首个 QueueData 含 unit-sub 但不含 unit 标记的 topic。
    pub fn get_has_unit_sub_ununit_topic_list(&self) -> Vec<u8> {
        self.get_flagged_topic_list(Self::is_unit_sub_topic, true)
    }

    /// 首个 QueueData 的 sysFlag 是否含 `pred`（`exclude_unit=true` 时再要求
    /// 不含 unit 标记，对应 `getHasUnitSubUnUnitTopicList` 752-753 行条件）。
    fn is_unit_topic(sys_flag: i32) -> bool {
        has_unit_flag(sys_flag)
    }

    /// `getHasUnitSubTopicList` / `getHasUnitSubUnUnitTopicList` 的标记谓词。
    fn is_unit_sub_topic(sys_flag: i32) -> bool {
        has_unit_sub_flag(sys_flag)
    }

    /// 单元化三列表的公共收集：遍历 topicQueueTable，按首个 QueueData 的
    /// sysFlag 过滤（Java 693-703/719-729/745-755 行），输出 `TopicList` JSON。
    fn get_flagged_topic_list(
        &self,
        pred: fn(i32) -> bool,
        exclude_unit: bool,
    ) -> Vec<u8> {
        let table = self.topic_queue_table.lock().unwrap();
        let mut topics = Vec::new();
        for (topic, per_broker) in table.iter() {
            // Java 取列表首项；std-only 取最小 broker 名项（见 get_unit_topics 偏差注）
            let first = per_broker
                .iter()
                .min_by(|a, b| a.0.cmp(b.0))
                .map(|(_, q)| q);
            if let Some(q) = first {
                if pred(q.topic_sys_flag) && (!exclude_unit || !has_unit_flag(q.topic_sys_flag))
                {
                    topics.push(topic.clone());
                }
            }
        }
        topics.sort();
        TopicList {
            topic_list: topics,
            broker_addr: String::new(),
        }
        .encode()
    }

    /// Java: `RouteInfoManager#wipeWritePermOfBrokerByLock`（255-257 行）——
    /// `operateWritePermOfBrokerByLock(brokerName, WIPE_WRITE_PERM_OF_BROKER)`。
    /// 返回被摘写权限的 QueueData 条数。
    pub fn wipe_write_perm_of_broker_by_lock(&self, broker_name: &str) -> i32 {
        self.operate_write_perm_of_broker(broker_name, true)
    }

    /// Java: `RouteInfoManager#addWritePermOfBrokerByLock`（259-261 行）——
    /// `operateWritePermOfBrokerByLock(brokerName, ADD_WRITE_PERM_OF_BROKER)`。
    /// 返回被加写权限的 QueueData 条数。
    pub fn add_write_perm_of_broker_by_lock(&self, broker_name: &str) -> i32 {
        self.operate_write_perm_of_broker(broker_name, false)
    }

    /// Java: `RouteInfoManager#operateWritePermOfBroker`（279-302 行）。
    ///
    /// 遍历 topicQueueTable 命中该 broker 的 QueueData：
    /// `wipe=true`（WIPE_WRITE_PERM_OF_BROKER=205）→ `perm &= ~PERM_WRITE`；
    /// `wipe=false`（ADD_WRITE_PERM_OF_BROKER=327）→ `perm = PERM_READ | PERM_WRITE`。
    /// 返回命中的 QueueData 条数（Java `topicCnt`，逐 QueueData 累加）。
    fn operate_write_perm_of_broker(&self, broker_name: &str, wipe: bool) -> i32 {
        let mut topic_cnt = 0;
        let mut table = self.topic_queue_table.lock().unwrap();
        for per_broker in table.values_mut() {
            for q in per_broker.values_mut() {
                if q.broker_name == broker_name {
                    if wipe {
                        // Java 289: perm &= ~PermName.PERM_WRITE
                        q.perm &= !crate::common::PERM_WRITE;
                    } else {
                        // Java 292: perm = PERM_READ | PERM_WRITE（重置为 6）
                        q.perm = crate::common::PERM_READ | crate::common::PERM_WRITE;
                    }
                    topic_cnt += 1;
                }
            }
        }
        topic_cnt
    }

    /// Java: `RouteInfoManager#getAllTopicList`（87-101 行）——
    /// `TopicList(topicQueueTable.keySet()).encode()`（`topicList` 为 `HashSet`）。
    /// std-only 版返回 topic 名集合（`TopicList` JSON body 编码见
    /// namesrv::processor；`TopicList::decode` 对称解码）。
    /// 偏差：Java 输出顺序为 `HashSet` 迭代序（未定义）；此处排序，
    /// 仅为测试确定性（内容等价）。
    pub fn get_all_topic_list(&self) -> Vec<String> {
        let table = self.topic_queue_table.lock().unwrap();
        let mut topics: Vec<String> = table.keys().cloned().collect();
        topics.sort(); // Java JSON 由 fastjson 输出；排序仅为测试确定性
        topics
    }

    /// Java: `RouteInfoManager#getTopicsByCluster(cluster)`（657-686 行）——
    /// clusterAddrTable 取 brokerName 集合，遍历 topicQueueTable
    /// 收集 QueueData.brokerName 命中的 topic（662-677 行；`brokerNameSet`
    /// 为 `HashSet`，`topicList` 为 `HashSet`，均未定义顺序）。
    /// 偏差：此处排序输出，仅为测试确定性（内容等价）。
    pub fn get_topics_by_cluster(&self, cluster: &str) -> Vec<String> {
        // Java: Set<String> brokerNameSet = clusterAddrTable.get(cluster)
        // （cluster 不存在时 Java NPE 被 catch 吃掉 → 空 TopicList）
        let broker_names = {
            let cluster_table = self.cluster_addr_table.lock().unwrap();
            cluster_table.get(cluster).cloned().unwrap_or_default()
        };
        let mut topics = Vec::new();
        {
            let table = self.topic_queue_table.lock().unwrap();
            for (topic, per_broker) in table.iter() {
                // Java: 任一 QueueData.brokerName 命中即加入并 break
                if per_broker
                    .values()
                    .any(|q| broker_names.contains(&q.broker_name))
                {
                    topics.push(topic.clone());
                }
            }
        }
        topics.sort();
        topics
    }

    /// Java: `RouteInfoManager#isBrokerTopicConfigChanged(brokerAddr, dataVersion)`
    /// —— `prev == null || !prev.equals(dataVersion)`。
    /// brokerLiveTable 无该 broker（namesrv 重启/过期摘除）→ 视为 changed，
    /// 触发全量重注册。
    pub fn is_broker_topic_config_changed(
        &self,
        broker_addr: &str,
        data_version: &crate::common::data_version::DataVersion,
    ) -> bool {
        match self.query_broker_topic_config(broker_addr) {
            None => true,
            Some(prev) => prev != *data_version,
        }
    }

    /// Java: `RouteInfoManager#queryBrokerTopicConfig(brokerAddr)`
    /// —— brokerLiveTable 取该 broker 注册时存下的 DataVersion。
    pub fn query_broker_topic_config(
        &self,
        broker_addr: &str,
    ) -> Option<crate::common::data_version::DataVersion> {
        self.broker_live_table
            .lock()
            .unwrap()
            .get(broker_addr)
            .map(|info| info.data_version.clone())
    }

    /// Java: `RouteInfoManager#updateBrokerInfoUpdateTimestamp(brokerAddr)`
    /// —— 版本一致时只续心跳，不重建路由。
    pub fn update_broker_info_update_timestamp(&self, broker_addr: &str) {
        if let Some(info) = self
            .broker_live_table
            .lock()
            .unwrap()
            .get_mut(broker_addr)
        {
            info.last_update_timestamp = Self::now_millis();
        }
    }
}

// ---------------------------------------------------------------------------
// BrokerHousekeepingService —— 对齐
// `org.apache.rocketmq.namesrv.routeinfo.BrokerHousekeepingService`
// ---------------------------------------------------------------------------

/// Java: `BrokerHousekeepingService implements ChannelEventListener`
///（4.9.2 全文 52 行：构造持 `NamesrvController`，四回调中
/// `onChannelClose/onChannelException` 转 `namesrvController.getRouteInfoManager()
/// .onChannelDestroy(remoteAddr, channel)`，`onChannelConnect/onChannelIdle`
/// 记日志/不处理）。
///
/// std-only `remoting::net::ChannelEventListener` 透传（远端地址字符串 +
/// 通道身份编号），此处转调 `on_channel_destroy(remote_addr, Some(channel_id))`
///（Java `onChannelClose/onChannelException(remoteAddr, channel)` 转
/// `onChannelDestroy` 的 `==` 身份定位；scan 过期路径同样带表内 `channel_id`）。
/// 调用方在构造监听服务器后 `register_channel_listener` 注册
///（对齐 `NamesrvController#initialize` 80 行构造 `NettyRemotingServer` 入参）。
pub struct BrokerHousekeepingService {
    route_info_manager: Arc<RouteInfoManager>,
}

impl BrokerHousekeepingService {
    /// Java: `new BrokerHousekeepingService(namesrvController)` —— 此处直接持
    /// `RouteInfoManager`（controller 仅作 `getRouteInfoManager` 中转，无他用）。
    pub fn new(route_info_manager: Arc<RouteInfoManager>) -> Self {
        Self { route_info_manager }
    }

    /// 共用摘除入口：close/exception/idle 三者都转 destroy
    ///（Java 原文三者实现体相同），转发同一通道身份。
    fn on_channel_gone(&self, remote_addr: &str, channel_id: u64) {
        self.route_info_manager
            .on_channel_destroy(remote_addr, Some(channel_id));
    }
}

impl crate::remoting::net::ChannelEventListener for BrokerHousekeepingService {
    /// Java: `onChannelConnect` 仅记日志 —— 此处 no-op（与 trait 默认一致）。
    fn on_channel_connect(&self, _remote_addr: &str, _channel_id: u64) {}
    /// Java: `onChannelClose(remoteAddr, channel)` → `onChannelDestroy`。
    fn on_channel_close(&self, remote_addr: &str, channel_id: u64) {
        self.on_channel_gone(remote_addr, channel_id);
    }
    /// Java: `onChannelException(remoteAddr, channel)` → `onChannelDestroy`。
    fn on_channel_exception(&self, remote_addr: &str, channel_id: u64) {
        self.on_channel_gone(remote_addr, channel_id);
    }
    /// Java: `onChannelIdle(remoteAddr, channel)` → `onChannelDestroy`
    ///（Java 原文 idle 同样摘除）。
    ///
    /// 偏差：std-only `read_frame` 错/关不可分、无 idle 检测
    ///（见 `remoting::net` 偏差注），此回调实际不可达；保留以对齐四方法全文。
    fn on_channel_idle(&self, remote_addr: &str, channel_id: u64) {
        self.on_channel_gone(remote_addr, channel_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::data_version::DataVersion;

    fn sample_queues() -> Vec<(String, i32, i32)> {
        vec![
            ("TopicTest".to_string(), 4, 4),
            ("OrderTopic".to_string(), 2, 2),
        ]
    }

    #[test]
    fn register_then_query_route() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        let route = mgr.get_route_info("TopicTest").expect("路由必须存在");
        assert_eq!(route.queue_datas.len(), 1);
        assert_eq!(route.queue_datas[0].read_queue_nums, 4);
        assert_eq!(route.broker_datas[0].broker_name, "broker-a");
        assert_eq!(route.broker_datas[0].broker_addrs.get(&0).unwrap(), "127.0.0.1:10911");
        let route2 = mgr.get_route_info("OrderTopic").expect("第二个 topic 也必须有路由");
        assert_eq!(route2.queue_datas[0].write_queue_nums, 2);
    }

    #[test]
    fn unregister_removes_route() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        mgr.scan_not_active_broker(); // 心跳新鲜，不应摘除
        assert!(mgr.get_route_info("TopicTest").is_some());
        // 直接摘除（模拟超时路径）
        mgr.unregister_broker_by_addr("127.0.0.1:10911");
        assert!(mgr.get_route_info("TopicTest").is_none());
        assert!(mgr.get_route_info("OrderTopic").is_none());
    }

    /// Java registerBroker 多副本语义: slave 注册回填 masterAddr/haServerAddr。
    /// RegisterBrokerResult 里 master 的地址必须可见（slave 据此找 master 同步）。
    #[test]
    fn slave_register_returns_master_addr() {
        let mgr = RouteInfoManager::new();
        // master 先注册（brokerId=0），带 haServerAddr
        mgr.register_broker_with_id(
            "DefaultCluster",
            "broker-a",
            0,
            "127.0.0.1:10911",
            Some("127.0.0.1:10912"),
            sample_queues(),
            DataVersion::new(),
        );
        // slave 注册（brokerId=1）
        let (_, result) = mgr.register_broker_with_id(
            "DefaultCluster",
            "broker-a",
            1,
            "127.0.0.1:10921",
            None,
            vec![], // Java: slave 不携带 topic 配置
            DataVersion::new(),
        );
        assert_eq!(result.master_addr.as_deref(), Some("127.0.0.1:10911"), "必须回填 master 地址");
        assert_eq!(result.ha_server_addr.as_deref(), Some("127.0.0.1:10912"), "必须回填 HA 地址");
        // slave 不更新 topicQueueTable（Java: 只在 MASTER_ID 分支 createAndUpdateQueueData）
        let route = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(route.queue_datas.len(), 1, "slave 不得注入 QueueData");
        assert_eq!(route.broker_datas[0].broker_addrs.len(), 2, "master+slave 都在 brokerAddrs");
    }

    /// Java: 同一 IP:PORT 在 brokerAddrTable 只能有一条记录 ——
    /// slave 升 master（同地址换 ID）时先摘旧 <1, addr> 再插 <0, addr>。
    #[test]
    fn same_addr_re_register_with_new_id_replaces_old_entry() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker_with_id("C1", "broker-a", 1, "10.0.0.1:10911", None, vec![], DataVersion::new());
        // 同地址改注册为 master(brokerId=0)
        mgr.register_broker_with_id("C1", "broker-a", 0, "10.0.0.1:10911", None, vec![], DataVersion::new());
        let route_brokers = mgr.get_route_info("NoSuchTopic"); // 无 topic 也不影响 addr 表
        assert!(route_brokers.is_none());
        // 直接查 brokerAddrTable 语义: 用 register 结果验证 —— 再注册 slave 应看到 master 存在
        let (_, result) = mgr.register_broker_with_id("C1", "broker-b", 1, "10.0.0.2:10921", None, vec![], DataVersion::new());
        assert!(result.master_addr.is_none(), "broker-b 无 master（隔离验证）");
        // broker-a 同地址只剩一个条目: 通过再次注册 slave 验证 master 可见
        let (_, r2) = mgr.register_broker_with_id("C1", "broker-a", 1, "10.0.0.1:10922", None, vec![], DataVersion::new());
        assert_eq!(r2.master_addr.as_deref(), Some("10.0.0.1:10911"), "升主后旧 slave ID 已被摘除, master 在位");
    }

    /// Java: pickupTopicRouteData —— foundBrokerData=false（QueueData 指向的
    /// brokerName 不在 brokerAddrTable）→ 返回 null（TOPIC_NOT_EXIST）
    #[test]
    fn orphan_queue_data_without_broker_entry_returns_none() {
        // tests 是 route.rs 内模块 → 可访问私有字段，直接注入
        // 孤儿 QueueData（模拟 Java 里 brokerAddrTable 丢失但
        // topicQueueTable 残留的异常态）
        let mgr = RouteInfoManager::new();
        {
            let mut table = mgr.topic_queue_table.lock().unwrap();
            table
                .entry("OrphanTopic".to_string())
                .or_default()
                .insert(
                    "ghost-broker".to_string(),
                    QueueData {
                        queue_id: 0,
                        broker_name: "ghost-broker".to_string(),
                        read_queue_nums: 4,
                        write_queue_nums: 4,
                        perm: 6,
                        topic_sys_flag: 0,
                    },
                );
        }
        assert!(
            mgr.get_route_info("OrphanTopic").is_none(),
            "Java 原文: foundBrokerData=false → return null"
        );
    }

    #[test]
    fn unknown_topic_returns_none() {
        let mgr = RouteInfoManager::new();
        assert!(mgr.get_route_info("NoSuchTopic").is_none());
    }

    #[test]
    fn delete_topic() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        assert!(mgr.delete_topic("TopicTest"));
        assert!(!mgr.delete_topic("TopicTest"), "二次删除返回 false");
        assert!(mgr.get_route_info("TopicTest").is_none());
        assert!(mgr.get_route_info("OrderTopic").is_some(), "其他 topic 不受影响");
    }

    #[test]
    fn re_register_updates_queue_nums() {
        // Java 148-149 门控：同版本重注册不重建，版本推进才更新
        let mgr = RouteInfoManager::new();
        let v = DataVersion::decode(br#"{"counter":0,"timestamp":100}"#).unwrap();
        mgr.register_broker_with_topic_configs(
            "DefaultCluster",
            "broker-a",
            0,
            "127.0.0.1:10911",
            None,
            vec![TopicConfigEntry::new("TopicTest", 4, 4, 6, 0)],
            v.clone(),
            None,
        );
        // 同版本重注册（无变更、非首次）→ 不重建
        mgr.register_broker_with_topic_configs(
            "DefaultCluster",
            "broker-a",
            0,
            "127.0.0.1:10911",
            None,
            vec![TopicConfigEntry::new("TopicTest", 8, 8, 6, 0)],
            v.clone(),
            None,
        );
        let route = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(route.queue_datas.len(), 1, "同 broker 重注册不产生重复");
        assert_eq!(
            route.queue_datas[0].read_queue_nums, 4,
            "同版本重注册不得重建路由（防抖动）"
        );
        // 版本推进 → 重建
        v.next_version();
        mgr.register_broker_with_topic_configs(
            "DefaultCluster",
            "broker-a",
            0,
            "127.0.0.1:10911",
            None,
            vec![TopicConfigEntry::new("TopicTest", 8, 8, 6, 0)],
            v.clone(),
            None,
        );
        let route = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(route.queue_datas[0].read_queue_nums, 8, "版本推进后更新为新值");
    }

    /// 旧 3 元组路径兼容：无版本可比，恒重建（偏差见 `register_broker_with_id` 注）
    #[test]
    fn legacy_tuple_api_rebuilds_without_version() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker(
            "DefaultCluster",
            "broker-a",
            "127.0.0.1:10911",
            sample_queues(),
        );
        mgr.register_broker(
            "DefaultCluster",
            "broker-a",
            "127.0.0.1:10911",
            vec![("TopicTest".to_string(), 8, 8)],
        );
        let route = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(route.queue_datas.len(), 1);
        assert_eq!(route.queue_datas[0].read_queue_nums, 8);
    }

    /// Java 146-158 + 218-253：全字段建表（perm/topicSysFlag 取真值，不再硬编码 6/0）
    #[test]
    fn full_fields_perm_sysflag_preserved() {
        let mgr = RouteInfoManager::new();
        let v = DataVersion::decode(br#"{"counter":1,"timestamp":100}"#).unwrap();
        mgr.register_broker_with_topic_configs(
            "C1",
            "broker-a",
            0,
            "10.0.0.1:10911",
            None,
            vec![
                TopicConfigEntry::new("TopicTest", 4, 4, 4, 1), // 只读 + sysFlag=1
                TopicConfigEntry::new("OrderTopic", 2, 2, 6, 0),
            ],
            v,
            None,
        );
        let route = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(route.queue_datas[0].perm, 4, "perm 取 TopicConfig 真值");
        assert_eq!(route.queue_datas[0].topic_sys_flag, 1, "topicSysFlag 取真值");
        let route2 = mgr.get_route_info("OrderTopic").unwrap();
        assert_eq!(route2.queue_datas[0].perm, 6);
        assert_eq!(route2.queue_datas[0].topic_sys_flag, 0);
    }

    /// Java 304-362：unregister 按 (clusterName,brokerAddr,brokerName,brokerId) 精确摘除——
    /// 摘 slave 不影响 master；名下地址清空才删名/清 cluster/清 topic
    #[test]
    fn unregister_precise_by_cluster_name_id() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker_with_id(
            "C1", "broker-a", 0, "10.0.0.1:10911", None,
            sample_queues(), DataVersion::new(),
        );
        mgr.register_broker_with_id(
            "C1", "broker-a", 1, "10.0.0.1:10921", None,
            vec![], DataVersion::new(),
        );
        // 精确摘 slave：master 路由/cluster 条目保留
        mgr.unregister_broker("C1", "10.0.0.1:10921", "broker-a", 1);
        let route = mgr.get_route_info("TopicTest").expect("master 路由必须保留");
        assert_eq!(route.broker_datas[0].broker_addrs.len(), 1);
        assert_eq!(
            route.broker_datas[0].broker_addrs.get(&0).unwrap(),
            "10.0.0.1:10911"
        );
        assert_eq!(
            mgr.get_topics_by_cluster("C1"),
            vec!["OrderTopic".to_string(), "TopicTest".to_string()],
            "名下仍有地址，cluster 条目保留"
        );
        // 摘 master：名清空 → cluster/ topic 并清
        mgr.unregister_broker("C1", "10.0.0.1:10911", "broker-a", 0);
        assert!(mgr.get_route_info("TopicTest").is_none());
        assert!(mgr.get_topics_by_cluster("C1").is_empty(), "空 cluster 并删，防泄漏");
    }

    /// 多 brokerId 同机误伤回归：按地址摘除只动归属该地址的一条，
    /// 同名其他 Id 与同地址其他名的条目不受影响
    #[test]
    fn unregister_by_addr_keeps_sibling_entries() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker_with_id(
            "C1", "broker-a", 0, "10.0.0.1:10911", None,
            sample_queues(), DataVersion::new(),
        );
        mgr.register_broker_with_id(
            "C1", "broker-a", 1, "10.0.0.1:10921", None,
            vec![], DataVersion::new(),
        );
        // 摘 slave 地址：master 的地址条目与路由保留
        mgr.unregister_broker_by_addr("10.0.0.1:10921");
        let route = mgr.get_route_info("TopicTest").expect("master 路由必须保留");
        assert_eq!(route.broker_datas[0].broker_addrs.len(), 1);
        assert!(route.broker_datas[0].broker_addrs.contains_key(&0));
        assert_eq!(
            mgr.get_topics_by_cluster("C1"),
            vec!["OrderTopic".to_string(), "TopicTest".to_string()],
            "名下仍有 master 地址，cluster 条目保留"
        );

        // 同地址双名（异常态）：摘地址只影响首个命中的名，另一名路由仍在
        mgr.register_broker_with_id(
            "C1", "broker-b", 0, "10.0.0.1:10999", None,
            vec![("SharedAddrTopic".to_string(), 1, 1)], DataVersion::new(),
        );
        mgr.unregister_broker_by_addr("10.0.0.1:10999");
        assert!(mgr.get_route_info("SharedAddrTopic").is_none(), "归属名已摘");
        assert!(mgr.get_route_info("TopicTest").is_some(), "无关名不受牵连");
    }

    /// Java 442-454：scan 只摘过期条目，心跳新鲜的不动；摘除附带 cluster 清理
    #[test]
    fn scan_only_evicts_expired() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("C1", "broker-a", "10.0.0.1:10911", sample_queues());
        mgr.register_broker_with_id(
            "C1", "broker-b", 0, "10.0.0.1:10921", None,
            vec![("BatchTopic".to_string(), 2, 2)], DataVersion::new(),
        );
        // 回拨 broker-b 的心跳时间戳，模拟超时
        {
            let mut live = mgr.broker_live_table.lock().unwrap();
            live.get_mut("10.0.0.1:10921").unwrap().last_update_timestamp = 0;
        }
        mgr.scan_not_active_broker();
        assert!(mgr.get_route_info("TopicTest").is_some(), "新鲜的不摘");
        assert!(mgr.get_route_info("BatchTopic").is_none(), "过期的摘");
        assert_eq!(
            mgr.get_topics_by_cluster("C1"),
            vec!["OrderTopic".to_string(), "TopicTest".to_string()],
            "过期名已从 cluster 表摘除"
        );
    }

    /// JSON 可序列化：字段名与 Java 一致（brokerName/brokerAddrs/cluster/
    /// queueDatas/brokerDatas），往返无损
    #[test]
    fn route_json_roundtrip_with_java_field_names() {
        let mgr = RouteInfoManager::new();
        let v = DataVersion::decode(br#"{"counter":1,"timestamp":100}"#).unwrap();
        mgr.register_broker_with_topic_configs(
            "DefaultCluster",
            "broker-a",
            0,
            "127.0.0.1:10911",
            None,
            vec![TopicConfigEntry::new("TopicTest", 4, 4, 4, 1)],
            v,
            None,
        );
        mgr.register_broker_with_id(
            "DefaultCluster", "broker-a", 1, "127.0.0.1:10921", None,
            vec![], DataVersion::new(),
        );
        let route = mgr.get_route_info("TopicTest").unwrap();
        let text = route.encode_json();
        for key in [
            "\"queueDatas\":",
            "\"brokerDatas\":",
            "\"brokerName\":\"broker-a\"",
            "\"cluster\":\"DefaultCluster\"",
            "\"brokerAddrs\":{\"0\":\"127.0.0.1:10911\",\"1\":\"127.0.0.1:10921\"}",
            "\"readQueueNums\":4",
            "\"perm\":4",
            "\"topicSysFlag\":1",
            "\"filterServerTable\":{\"127.0.0.1:10911\":[],\"127.0.0.1:10921\":[]}",
        ] {
            assert!(text.contains(key), "JSON 须含 Java 字段 {}：{}", key, text);
        }
        assert!(!text.contains("queue_id"), "Java 无 queueId 键：{}", text);
        assert!(!text.contains("orderTopicConf"), "None 时省略：{}", text);
        let back = TopicRouteData::decode_json(&text).expect("回放必须成功");
        assert_eq!(back, route, "JSON 往返无损");
        // Java 侧同形文本（键序不同亦可）同样可解；filter null 值视为空列表
        let java_style = r#"{"brokerDatas":[{"brokerAddrs":{"0":"127.0.0.1:10911"},"brokerName":"broker-a","cluster":"DefaultCluster"}],"filterServerTable":{"127.0.0.1:10911":null},"queueDatas":[{"brokerName":"broker-a","perm":4,"readQueueNums":4,"topicSysFlag":1,"writeQueueNums":4}],"orderTopicConf":"conf"}"#;
        let from_java = TopicRouteData::decode_json(java_style).expect("Java 键序须兼容");
        assert_eq!(from_java.queue_datas[0].perm, 4);
        assert_eq!(
            from_java.broker_datas[0].broker_addrs.get(&0).unwrap(),
            "127.0.0.1:10911"
        );
        assert_eq!(
            from_java.filter_server_table.get("127.0.0.1:10911").unwrap(),
            &Vec::<String>::new(),
            "Java null filter 项视为空列表"
        );
        assert_eq!(from_java.order_topic_conf.as_deref(), Some("conf"));
        // orderTopicConf 有值时编码携带并往返
        let mut with_conf = route.clone();
        with_conf.order_topic_conf = Some("broker-a:1".to_string());
        let text2 = with_conf.encode_json();
        assert!(text2.contains("\"orderTopicConf\":\"broker-a:1\""), "附带 order 串：{}", text2);
        assert_eq!(
            TopicRouteData::decode_json(&text2).unwrap(),
            with_conf,
            "orderTopicConf 往返无损"
        );
    }

    /// Java: getAllTopicList —— topicQueueTable.keySet 全集
    #[test]
    fn get_all_topic_list_returns_all_topics() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        // 另一 broker 注册自己的 topic
        mgr.register_broker(
            "DefaultCluster",
            "broker-b",
            "127.0.0.1:10921",
            vec![("BatchTopic".to_string(), 2, 2)],
        );
        let all = mgr.get_all_topic_list();
        assert_eq!(
            all,
            vec!["BatchTopic".to_string(), "OrderTopic".to_string(), "TopicTest".to_string()],
            "全部 topic 都在列表中"
        );
    }

    /// Java: getTopicsByCluster —— clusterAddrTable 命中 broker 的 topic
    #[test]
    fn get_topics_by_cluster_filters_by_broker_membership() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        mgr.register_broker(
            "OtherCluster",
            "broker-b",
            "127.0.0.1:10921",
            vec![("BatchTopic".to_string(), 2, 2)],
        );
        // DefaultCluster 只有 broker-a → 只含其注册的 topic
        assert_eq!(
            mgr.get_topics_by_cluster("DefaultCluster"),
            vec!["OrderTopic".to_string(), "TopicTest".to_string()]
        );
        // OtherCluster 只有 broker-b
        assert_eq!(
            mgr.get_topics_by_cluster("OtherCluster"),
            vec!["BatchTopic".to_string()]
        );
        // 未知 cluster：Java NPE 被 catch 吃掉 → 空 TopicList
        assert!(mgr.get_topics_by_cluster("NoCluster").is_empty());
    }

    /// Java `RouteInfoManager` 51 行：`BROKER_CHANNEL_EXPIRED_TIME = 1000 * 120`——
    /// 常量值与默认构造的超时阈值必须一致（scan 摘除节奏的依据）。
    #[test]
    fn broker_channel_expired_time_default() {
        assert_eq!(
            BROKER_CHANNEL_EXPIRED_TIME_MILLIS, 120_000,
            "Java: 1000 * 120"
        );
        let mgr = RouteInfoManager::new();
        assert_eq!(
            mgr.broker_live_timeout_millis, BROKER_CHANNEL_EXPIRED_TIME_MILLIS,
            "默认阈值必须取该常量"
        );
    }

    /// `getTopicsByCluster` 未知 cluster 空钉住（Java: NPE 被 catch 吃掉 →
    /// 空 TopicList）：空表与有数据表下均返回空 Vec 且不 panic；
    /// 已知 cluster 不受影响。
    #[test]
    fn unknown_cluster_pins_to_empty() {
        let empty = RouteInfoManager::new();
        assert!(empty.get_topics_by_cluster("NoCluster").is_empty());
        let mgr = RouteInfoManager::new();
        mgr.register_broker("C1", "broker-a", "127.0.0.1:10911", sample_queues());
        assert!(mgr.get_topics_by_cluster("NoCluster").is_empty());
        assert!(mgr.get_topics_by_cluster("").is_empty(), "空串同样无命中");
        assert!(
            !mgr.get_topics_by_cluster("C1").is_empty(),
            "已知 cluster 不受未知查询影响"
        );
    }

    /// Java: isBrokerTopicConfigChanged / queryBrokerTopicConfig /
    /// updateBrokerInfoUpdateTimestamp —— QUERY_DATA_VERSION 的 namesrv 侧语义
    #[test]
    fn broker_topic_config_version_probe() {
        let mgr = RouteInfoManager::new();
        // 未注册的 broker → changed=true（Java: prev==null）
        let v1 = DataVersion::decode(br#"{"counter":0,"timestamp":100}"#).unwrap();
        assert!(
            mgr.is_broker_topic_config_changed("127.0.0.1:10911", &v1),
            "namesrv 无记录必须视为 changed"
        );
        assert!(mgr.query_broker_topic_config("127.0.0.1:10911").is_none());

        // 注册带上版本
        mgr.register_broker_with_id(
            "DefaultCluster",
            "broker-a",
            0,
            "127.0.0.1:10911",
            None,
            sample_queues(),
            v1.clone(),
        );
        // 相同版本 → 不 changed；且续心跳
        assert!(!mgr.is_broker_topic_config_changed("127.0.0.1:10911", &v1));
        mgr.update_broker_info_update_timestamp("127.0.0.1:10911");
        // 版本推进 → changed
        v1.next_version();
        assert!(mgr.is_broker_topic_config_changed("127.0.0.1:10911", &v1));
        // 存下的是注册时的版本（clone 快照，不随 broker 侧 nextVersion 变）
        let stored = mgr.query_broker_topic_config("127.0.0.1:10911").unwrap();
        assert_eq!(stored.counter(), 0);
    }

    /// Java: registerBroker 170-176 行 —— filterServerList 建表语义：
    /// Some(非空) 存、Some(空) 删键、None 不动；路由应答按地址回填；
    /// unregister 连带清除。
    #[test]
    fn filter_server_table_lifecycle() {
        let mgr = RouteInfoManager::new();
        let v = DataVersion::decode(br#"{"counter":1,"timestamp":100}"#).unwrap();
        // 新版注册带 filter 列表
        mgr.register_broker_with_topic_configs(
            "C1",
            "broker-a",
            0,
            "10.0.0.1:10911",
            None,
            vec![TopicConfigEntry::new("TopicTest", 4, 4, 6, 0)],
            v.clone(),
            Some(vec!["127.0.0.1:2222".to_string()]),
        );
        let route = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(
            route.filter_server_table.get("10.0.0.1:10911").unwrap(),
            &vec!["127.0.0.1:2222".to_string()],
            "路由须回填该地址的 filter 列表"
        );
        let text = route.encode_json();
        assert!(
            text.contains("\"filterServerTable\":{\"10.0.0.1:10911\":[\"127.0.0.1:2222\"]}"),
            "JSON 须含 filter 表：{}",
            text
        );
        // 空表 → 删键（再次注册回填空列表的地址不再出现）
        v.next_version();
        mgr.register_broker_with_topic_configs(
            "C1",
            "broker-a",
            0,
            "10.0.0.1:10911",
            None,
            vec![TopicConfigEntry::new("TopicTest", 4, 4, 6, 0)],
            v.clone(),
            Some(vec![]),
        );
        let route2 = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(
            route2.filter_server_table.get("10.0.0.1:10911").unwrap(),
            &Vec::<String>::new(),
            "删键后回填空列表"
        );
        // None（旧版路径）→ 不动已有记录
        mgr.register_broker_with_id(
            "C1", "broker-a", 0, "10.0.0.1:10911", None,
            vec![("TopicTest".to_string(), 4, 4)], DataVersion::new(),
        );
        // unregister → filter 记录并清
        mgr.unregister_broker("C1", "10.0.0.1:10911", "broker-a", 0);
        mgr.register_broker_with_topic_configs(
            "C1",
            "broker-a",
            0,
            "10.0.0.1:10911",
            None,
            vec![TopicConfigEntry::new("TopicTest", 4, 4, 6, 0)],
            v.clone(),
            None,
        );
        let route3 = mgr.get_route_info("TopicTest").unwrap();
        assert!(
            route3.filter_server_table.get("10.0.0.1:10911").unwrap().is_empty(),
            "摘除后重注册无残留"
        );
    }

    /// Java: `TopicList.encode/decode` —— 字段名与 Java 一致，
    /// 缺 brokerAddr 默认为空串
    #[test]
    fn topic_list_json_roundtrip() {
        let list = TopicList {
            topic_list: vec!["TopicTest".to_string(), "OrderTopic".to_string()],
            broker_addr: String::new(),
        };
        let bytes = list.encode();
        let text = String::from_utf8(bytes.clone()).unwrap();
        assert_eq!(
            text,
            r#"{"topicList":["TopicTest","OrderTopic"],"brokerAddr":""}"#,
            "TopicList 线格式：{}",
            text
        );
        assert_eq!(TopicList::decode(&bytes).unwrap(), list, "往返无损");
        // Java 侧同形（含 brokerAddr 回填）可解；缺键默认空串
        let java_style = r#"{"brokerAddr":"10.0.0.1:10911","topicList":["TBW102"]}"#;
        let from_java = TopicList::decode(java_style.as_bytes()).unwrap();
        assert_eq!(from_java.topic_list, vec!["TBW102".to_string()]);
        assert_eq!(from_java.broker_addr, "10.0.0.1:10911");
        assert_eq!(
            TopicList::decode(br#"{"topicList":[]}"#).unwrap().broker_addr,
            "",
            "缺键默认空串"
        );
        assert!(TopicList::decode(br#"{"brokerAddr":"x"}"#).is_err(), "缺 topicList 报错");
        assert!(TopicList::decode(b"TopicTest\nOrderTopic").is_err(), "旧行格式不再是 TopicList");
    }

    /// Java: `RouteInfoManager#getAllClusterInfo`（67-72 行）——
    /// ClusterInfo{b brokerAddrTable, clusterAddrTable} JSON 形状
    #[test]
    fn cluster_info_json_shape() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        mgr.register_broker_with_id(
            "DefaultCluster", "broker-a", 1, "127.0.0.1:10921", None,
            vec![], DataVersion::new(),
        );
        let text = String::from_utf8(mgr.get_all_cluster_info()).unwrap();
        assert!(text.contains("\"brokerAddrTable\":{"), "须含 brokerAddrTable：{}", text);
        assert!(text.contains("\"clusterAddrTable\":{"), "须含 clusterAddrTable：{}", text);
        assert!(
            text.contains("\"broker-a\":{\"cluster\":\"DefaultCluster\",\"brokerName\":\"broker-a\",\"brokerAddrs\":{\"0\":\"127.0.0.1:10911\",\"1\":\"127.0.0.1:10921\"}}"),
            "BrokerData 嵌套形状：{}",
            text
        );
        assert!(
            text.contains("\"clusterAddrTable\":{\"DefaultCluster\":[\"broker-a\"]}"),
            "集群映射形状：{}",
            text
        );
    }

    /// Java: `wipeWritePermOfBrokerByLock` / `addWritePermOfBrokerByLock`
    ///（255-261/279-302 行）—— 摘/加写权限与计数
    #[test]
    fn wipe_and_add_write_perm() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("C1", "broker-a", "10.0.0.1:10911", sample_queues());
        // 摘写权限：perm 6 → 4，计数=该 broker 的 QueueData 条数（2 个 topic）
        assert_eq!(mgr.wipe_write_perm_of_broker_by_lock("broker-a"), 2);
        let route = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(route.queue_datas[0].perm, 4, "6 & ~WRITE(2) = 4");
        // 未知 broker → 0 条，不炸
        assert_eq!(mgr.wipe_write_perm_of_broker_by_lock("ghost"), 0);
        // 加写权限：perm 重置为 6（Java 292 行直接赋值）
        assert_eq!(mgr.add_write_perm_of_broker_by_lock("broker-a"), 2);
        let route2 = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(route2.queue_datas[0].perm, 6);
        assert_eq!(mgr.add_write_perm_of_broker_by_lock("ghost"), 0);
    }

    /// Java: `RouteInfoManager#getSystemTopicList`（625-655 行）——
    /// cluster 名 + broker 名全集，brokerAddr 回填首个地址
    #[test]
    fn system_topic_list_shape() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        let list = TopicList::decode(&mgr.get_system_topic_list()).unwrap();
        assert_eq!(
            list.topic_list,
            vec!["DefaultCluster".to_string(), "broker-a".to_string()],
            "cluster 名在前、broker 名在后：{:?}",
            list.topic_list
        );
        assert_eq!(list.broker_addr, "127.0.0.1:10911", "回填首个 broker 地址");
    }

    /// Java `getSystemTopicList` 625-633 行：`topicList` 为 `HashSet`，
    /// cluster 名与 broker 名相同时只保留一项（`add` 去重）。
    #[test]
    fn system_topic_list_dedups_cluster_broker_collision() {
        let mgr = RouteInfoManager::new();
        // cluster 名 == broker 名（Java HashSet 碰撞只留一项）
        mgr.register_broker("C1", "C1", "127.0.0.1:10911", sample_queues());
        let list = TopicList::decode(&mgr.get_system_topic_list()).unwrap();
        assert_eq!(
            list.topic_list,
            vec!["C1".to_string()],
            "碰撞去重后只留一项：{:?}",
            list.topic_list
        );
        assert_eq!(list.broker_addr, "127.0.0.1:10911");
    }

    /// Java `scanNotActiveBroker` 447 行：`last + EXP < now` 严格小于才摘；
    /// 恰等于阈值时保留（`wrapping_add` 逐字对齐，含回绕语义）。
    #[test]
    fn scan_expiry_boundary_strict_less_than() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("C1", "broker-a", "10.0.0.1:10911", sample_queues());
        let now = RouteInfoManager::now_millis();
        {
            let mut live = mgr.broker_live_table.lock().unwrap();
            // 恰好 now - EXP：last + EXP == now → 不摘
            live.get_mut("10.0.0.1:10911").unwrap().last_update_timestamp =
                now.wrapping_sub(BROKER_CHANNEL_EXPIRED_TIME_MILLIS);
        }
        mgr.scan_not_active_broker();
        assert!(
            mgr.get_route_info("TopicTest").is_some(),
            "恰等于阈值不得摘除（Java 严格 <）"
        );
        {
            let mut live = mgr.broker_live_table.lock().unwrap();
            // 再老 1ms：last + EXP < now → 摘
            live.get_mut("10.0.0.1:10911").unwrap().last_update_timestamp =
                now.wrapping_sub(BROKER_CHANNEL_EXPIRED_TIME_MILLIS + 1);
        }
        mgr.scan_not_active_broker();
        assert!(mgr.get_route_info("TopicTest").is_none(), "超阈值须摘除");
    }

    /// Java: 单元化三列表（688-765 行）—— 按首个 QueueData 的 sysFlag 过滤
    #[test]
    fn unit_topic_lists_filter_by_sys_flag() {
        let mgr = RouteInfoManager::new();
        let v = DataVersion::decode(br#"{"counter":1,"timestamp":100}"#).unwrap();
        mgr.register_broker_with_topic_configs(
            "C1",
            "broker-a",
            0,
            "10.0.0.1:10911",
            None,
            vec![
                TopicConfigEntry::new("UnitTopic", 4, 4, 6, 1), // 仅 unit
                TopicConfigEntry::new("UnitSubTopic", 4, 4, 6, 2), // 仅 unit-sub
                TopicConfigEntry::new("BothTopic", 4, 4, 6, 3), // unit + unit-sub
                TopicConfigEntry::new("NormalTopic", 4, 4, 6, 0),
            ],
            v,
            None,
        );
        let unit = TopicList::decode(&mgr.get_unit_topics()).unwrap();
        assert_eq!(
            unit.topic_list,
            vec!["BothTopic".to_string(), "UnitTopic".to_string()],
            "unit 标记：{:?}",
            unit.topic_list
        );
        let sub = TopicList::decode(&mgr.get_has_unit_sub_topic_list()).unwrap();
        assert_eq!(
            sub.topic_list,
            vec!["BothTopic".to_string(), "UnitSubTopic".to_string()],
            "unit-sub 标记：{:?}",
            sub.topic_list
        );
        let ununit = TopicList::decode(&mgr.get_has_unit_sub_ununit_topic_list()).unwrap();
        assert_eq!(
            ununit.topic_list,
            vec!["UnitSubTopic".to_string()],
            "有 sub 无 unit：{:?}",
            ununit.topic_list
        );
    }

    /// `decode_body` 双形态：JSON（当前线格式）与旧行格式都可解；
    /// 非 Q/B 行首仍报错（B8 `decode_body_rejects_garbage` 契约）。
    #[test]
    fn decode_body_accepts_json_and_legacy_rows() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        let route = mgr.get_route_info("TopicTest").unwrap();
        let json = route.encode_json();
        assert_eq!(
            TopicRouteData::decode_body(json.as_bytes()).unwrap(),
            route,
            "JSON 体自洽"
        );
        // 旧行格式仍可解（过渡兼容）
        let legacy = "Q\u{1}broker-a\u{1}4\u{1}4\u{1}6\u{1}0\u{1}0\nB\u{1}DefaultCluster\u{1}broker-a\u{1}0=127.0.0.1:10911\n";
        let back = TopicRouteData::decode_body(legacy.as_bytes()).unwrap();
        assert_eq!(back.queue_datas[0].read_queue_nums, 4);
        assert_eq!(
            back.broker_datas[0].broker_addrs.get(&0).unwrap(),
            "127.0.0.1:10911"
        );
        // 非法行首仍报错
        assert!(TopicRouteData::decode_body(b"X\x01garbage\n").is_err());
    }

    /// Java `onChannelDestroy` 462-484：channel 身份命中时按身份摘除，
    /// 而非 remoteAddr —— 断开回调上报的远端地址即使陈旧/错位，
    /// 命中身份的条目仍被精确摘除。
    #[test]
    fn on_channel_destroy_prefers_channel_identity_over_remote_addr() {
        let mgr = RouteInfoManager::new();
        let v = DataVersion::decode(br#"{"counter":1,"timestamp":100}"#).unwrap();
        mgr.register_broker_with_topic_configs_and_channel(
            "C1", "broker-a", 0, "10.0.0.1:10911", None,
            vec![TopicConfigEntry::new("TopicTest", 4, 4, 6, 0)],
            v, None, Some(7),
        );
        // remoteAddr 报错位地址（网络层看到的对端与注册地址不一致），
        // channel 身份命中 → 仍摘除身份所在的真实条目。
        mgr.on_channel_destroy("10.9.9.9:9999", Some(7));
        assert!(
            mgr.get_route_info("TopicTest").is_none(),
            "身份命中的条目须摘除（不受错位 remoteAddr 影响）"
        );
    }

    /// Java `onChannelDestroy` 479-484：channel 未命中（未知 token / None）
    /// → 回退 remoteAddr 摘除。
    #[test]
    fn on_channel_destroy_falls_back_to_remote_addr() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("C1", "broker-a", "10.0.0.1:10911", sample_queues());
        // 未知 token → 回退地址
        mgr.on_channel_destroy("10.0.0.1:10911", Some(999));
        assert!(mgr.get_route_info("TopicTest").is_none(), "未知 token 按地址摘");
        // None（事件层无通道语境，如 BrokerHousekeepingService）→ 按地址摘
        mgr.register_broker("C1", "broker-a", "10.0.0.1:10911", sample_queues());
        mgr.on_channel_destroy("10.0.0.1:10911", None);
        assert!(mgr.get_route_info("TopicTest").is_none(), "None 按地址摘");
        // 双不知：无记录 → 无操作不炸
        mgr.on_channel_destroy("10.9.9.9:10911", Some(1234));
    }

    /// Java `scanNotActiveBroker` 449-452：过期条目走 onChannelDestroy 精确路径
    ///（含 channel 身份）；scan 须把表内 channel_id 带过去。
    #[test]
    fn scan_routes_expired_through_channel_identity() {
        let mgr = RouteInfoManager::new();
        let v = DataVersion::decode(br#"{"counter":1,"timestamp":100}"#).unwrap();
        mgr.register_broker_with_topic_configs_and_channel(
            "C1", "broker-a", 0, "10.0.0.1:10911", None,
            vec![TopicConfigEntry::new("TopicTest", 4, 4, 6, 0)],
            v, None, Some(42),
        );
        {
            let mut live = mgr.broker_live_table.lock().unwrap();
            live.get_mut("10.0.0.1:10911").unwrap().last_update_timestamp = 0;
        }
        mgr.scan_not_active_broker();
        assert!(mgr.get_route_info("TopicTest").is_none(), "过期须经 destroy 摘除");
    }

    /// `BrokerHousekeepingService` 四回调：close/exception/idle 摘除，
    /// connect 不摘（Java `onChannelConnect` 仅日志）。
    /// 无记名注册（`channel_id=None`）时按地址回退摘除（Java 479-484 行）。
    #[test]
    fn housekeeping_service_callbacks() {
        use crate::remoting::net::ChannelEventListener;
        let mgr = Arc::new(RouteInfoManager::new());
        mgr.register_broker("C1", "broker-a", "10.0.0.1:10911", sample_queues());
        let svc = BrokerHousekeepingService::new(Arc::clone(&mgr));
        svc.on_channel_connect("10.0.0.1:10911", 11);
        assert!(mgr.get_route_info("TopicTest").is_some(), "connect 不摘除");
        svc.on_channel_exception("10.0.0.1:10911", 11);
        assert!(mgr.get_route_info("TopicTest").is_none(), "exception 摘除");
        mgr.register_broker("C1", "broker-a", "10.0.0.1:10911", sample_queues());
        svc.on_channel_idle("10.0.0.1:10911", 12);
        assert!(mgr.get_route_info("TopicTest").is_none(), "idle 摘除");
        mgr.register_broker("C1", "broker-a", "10.0.0.1:10911", sample_queues());
        svc.on_channel_close("10.0.0.1:10911", 13);
        assert!(mgr.get_route_info("TopicTest").is_none(), "close 摘除");
    }

    /// 生产路径记名语义：同一通道身份的 close 转发命中 live 表身份 → 摘除，
    /// 与上报的 remoteAddr 无关（Java `==` 定位，462-476 行）。
    #[test]
    fn housekeeping_close_forwards_channel_identity() {
        use crate::remoting::net::ChannelEventListener;
        let mgr = Arc::new(RouteInfoManager::new());
        let v = DataVersion::decode(br#"{"counter":1,"timestamp":100}"#).unwrap();
        mgr.register_broker_with_topic_configs_and_channel(
            "C1", "broker-a", 0, "10.0.0.1:10911", None,
            vec![TopicConfigEntry::new("TopicTest", 4, 4, 6, 0)],
            v, None, Some(7),
        );
        let svc = BrokerHousekeepingService::new(Arc::clone(&mgr));
        // 对端地址为临时端口（与注册监听地址不同），身份命中仍摘除
        svc.on_channel_close("10.0.0.1:54321", 7);
        assert!(mgr.get_route_info("TopicTest").is_none(), "身份命中须摘除");
    }
}