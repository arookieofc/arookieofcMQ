//! 消息模型 —— 1:1 对齐 `org.apache.rocketmq.common.message`
//!
//! RocketMQ CommitLog 中每条消息的序列化格式（见 Java 版 `MessageDecoder`）：
//!
//! | # | 字段                  | 类型        | 偏移 |
//! |---|----------------------|-------------|------|
//! | 1 | TOTALSIZE            | int32       | 0    |
//! | 2 | MAGICCODE            | int32       | 4    |
//! | 3 | BODYCRC              | int32       | 8    |
//! | 4 | QUEUEID              | int32       | 12   |
//! | 5 | FLAG                  | int32       | 16   |
//! | 6 | QUEUEOFFSET          | int64       | 20   |
//! | 7 | PHYSICALOFFSET       | int64       | 28   |
//! | 8 | SYSFLAG              | int32       | 36   |
//! | 9 | BORNTIMESTAMP        | int64       | 40   |
//! | 10| BORNHOST             | 8 bytes     | 48   |
//! | 11| STORETIMESTAMP       | int64       | 56   |
//! | 12| STOREHOST            | 8 bytes     | 64   |
//! | 13| RECONSUMETIMES       | int32       | 72   |
//! | 14| PREPARED_TX_OFFSET   | int64       | 76   |
//! | 15| BODY len + body      | int32 + n   | 84   |
//! | 16| TOPIC len + topic    | int8 + n    | 变长 |
//! | 17| PROPERTIES len + val | int16 + n   | 变长 |
//!
//! 固定头共 84 字节，大端序（Java ByteBuffer 默认）。

use std::collections::HashMap;
use std::fmt;
use std::net::{Ipv4Addr, SocketAddrV4};

// ---------------------------------------------------------------------------
// 常量 —— 对齐 org.apache.rocketmq.common.message.MessageDecoder / MessageConst
// ---------------------------------------------------------------------------

pub const MESSAGE_MAGIC_CODE: i32 = 0xAABBCCDDu32 as i32; // 正常消息（Java int 字面量，最高位为 1）
pub const BLANK_MAGIC_CODE: i32 = 0xBBCCDDEEu32 as i32; // 文件末尾空洞填充

/// 系统标志位 —— 1:1 对齐 `org.apache.rocketmq.common.sysflag.MessageSysFlag`
/// （包路径以原文为准；旧注释误写 `store` 包已纠正）
///
/// Java 原文（2-bit 事务字段，高 2 位为事务类型）：
/// ```java
/// TRANSACTION_NOT_TYPE      = 0;
/// TRANSACTION_PREPARED_TYPE = 0x1 << 2; // 4
/// TRANSACTION_COMMIT_TYPE   = 0x2 << 2; // 8
/// TRANSACTION_ROLLBACK_TYPE = 0x3 << 2; // 12
/// TRANSACTION_VALUE_MASK    = 0x3 << 2; // 12
/// ```
pub mod message_sys_flag {
    pub const COMPRESS_FLAG: i32 = 1 << 0;
    pub const MULTI_TAGS_FLAG: i32 = 0x1 << 1;
    /// Java: `MessageSysFlag#TRANSACTION_NOT_TYPE`
    pub const TRANSACTION_NOT_TYPE: i32 = 0;
    /// Java: `MessageSysFlag#TRANSACTION_PREPARED_TYPE` (`0x1 << 2`)
    pub const TRANSACTION_PREPARED_TYPE: i32 = 0x1 << 2;
    /// Java: `MessageSysFlag#TRANSACTION_COMMIT_TYPE` (`0x2 << 2`)
    pub const TRANSACTION_COMMIT_TYPE: i32 = 0x2 << 2;
    /// Java: `MessageSysFlag#TRANSACTION_ROLLBACK_TYPE` (`0x3 << 2`) ——
    /// 同时充当 `get/resetTransactionValue` 的掩码（Java 无独立 MASK 常量）
    pub const TRANSACTION_ROLLBACK_TYPE: i32 = 0x3 << 2;

    /// Java: `MessageSysFlag#resetTransactionValue(sysFlag, type)` ——
    /// `(sysFlag & (~TRANSACTION_ROLLBACK_TYPE)) | type`
    pub fn reset_transaction_value(sys_flag: i32, tran_type: i32) -> i32 {
        (sys_flag & (!TRANSACTION_ROLLBACK_TYPE)) | tran_type
    }

    /// Java: `MessageSysFlag#getTransactionValue(sysFlag)` ——
    /// `sysFlag & TRANSACTION_ROLLBACK_TYPE`
    pub fn get_transaction_value(sys_flag: i32) -> i32 {
        sys_flag & TRANSACTION_ROLLBACK_TYPE
    }
}

/// 消息属性 Key —— 对齐 org.apache.rocketmq.common.message.MessageConst（部分）
pub mod message_const {
    pub const PROPERTY_TRACE_CONTEXT: &str = "TRACE_CONTEXT";
    pub const PROPERTY_UNIQ_KEY: &str = "UNIQ_KEY";
    pub const PROPERTY_MAX_RECONSUME_TIMES: &str = "MAX_RECONSUME_TIMES";
    pub const PROPERTY_CONSUME_START_TIMESTAMP: &str = "CONSUME_START_TIME";
    pub const PROPERTY_TRANSACTION_PREPARED: &str = "TRAN_MSG";
    pub const PROPERTY_PRODUCER_GROUP: &str = "PGROUP";
    pub const PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS: &str = "CHECK_IMMUNITY_TIME_IN_SECONDS";
    pub const PROPERTY_DELAY_TIME_LEVEL: &str = "DELAY";
    pub const PROPERTY_BORN_TIMESTAMP: &str = "BORN_TIMESTAMP";
    pub const PROPERTY_RECONSUME_TIME: &str = "RECONSUME_TIME";
    pub const PROPERTY_START_OFF_SET: &str = "START_OFF";
    pub const PROPERTY_KEYS: &str = "KEYS";
    pub const PROPERTY_TAGS: &str = "TAGS";
    pub const PROPERTY_WAIT_STORE_MSG_OK: &str = "WAIT";
    pub const PROPERTY_DELAY_MESSAGE: &str = "DELAY_MESSAGE";
    /// Java: MessageConst.PROPERTY_REAL_TOPIC —— 延迟/事务消息备份原 topic
    pub const PROPERTY_REAL_TOPIC: &str = "REAL_TOPIC";
    /// Java: MessageConst.PROPERTY_REAL_QUEUE_ID —— 延迟/事务消息备份原 queueId
    pub const PROPERTY_REAL_QUEUE_ID: &str = "REAL_QID";
    /// Java: `Message#transactionId` 为内存字段（`EndTransactionProcessor`
    /// `setTransactionId(UNIQ_KEY 属性)`），从不序列化进 CommitLog；
    /// `MessageConst` 原文无 `PROPERTY_TRANSACTION_ID` 常量（`__transactionId__`
    /// 字面量只出现在生产者本地副本），此处不设属性 key，字段见 `MessageExt#transaction_id`。
    /// Java: `MessageConst#PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET`
    pub const PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET: &str = "TRAN_PREPARED_QUEUE_OFFSET";
    /// Java: `MessageConst#PROPERTY_TRANSACTION_CHECK_TIMES`
    pub const PROPERTY_TRANSACTION_CHECK_TIMES: &str = "TRANSACTION_CHECK_TIMES";
    /// Java: `MessageConst#PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX`
    /// （回查 `putBackHalfMsgQueue` debug 日志打印用，本项目无日志框架，仅保留常量）
    pub const PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX: &str = "UNIQ_CLIENT_MESSAGE_ID_KEYIDX";
}

// ---------------------------------------------------------------------------
// Message —— 对齐 org.apache.rocketmq.common.message.Message
// ---------------------------------------------------------------------------

/// 消息的最小字段集：Topic、可选 Tags/Keys、消息体与用户属性。
#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    pub topic: String,
    /// 用户属性（含系统注入的 UNIQ_KEY 等）
    pub properties: HashMap<String, String>,
    pub body: Vec<u8>,
    /// RocketMQ 自身不使用，保留给业务
    pub flag: i32,
}

impl Message {
    pub fn new(topic: &str, tags: Option<&str>, keys: Option<&str>, body: Vec<u8>) -> Self {
        let mut properties = HashMap::new();
        if let Some(tags) = tags {
            properties.insert(message_const::PROPERTY_TAGS.to_string(), tags.to_string());
        }
        if let Some(keys) = keys {
            properties.insert(message_const::PROPERTY_KEYS.to_string(), keys.to_string());
        }
        Self {
            topic: topic.to_string(),
            properties,
            body,
            flag: 0,
        }
    }

    pub fn set_property(&mut self, key: &str, value: &str) {
        self.properties.insert(key.to_string(), value.to_string());
    }

    /// Java: `Message#getDelayTimeLevel` —— DELAY 属性的 int 存取器
    pub fn get_delay_time_level(&self) -> i32 {
        self.properties
            .get(message_const::PROPERTY_DELAY_TIME_LEVEL)
            .and_then(|t| t.parse().ok())
            .unwrap_or(0)
    }

    /// Java: `Message#setDelayTimeLevel`
    pub fn set_delay_time_level(&mut self, level: i32) {
        self.properties.insert(
            message_const::PROPERTY_DELAY_TIME_LEVEL.to_string(),
            level.to_string(),
        );
    }
}

// ---------------------------------------------------------------------------
// MessageExt —— 对齐 org.apache.rocketmq.common.message.MessageExt
// ---------------------------------------------------------------------------

/// Message 的存储层扩展：消息进入 Broker 后填充的字段。
#[derive(Debug, Clone, PartialEq)]
pub struct MessageExt {
    pub message: Message,
    /// Broker 分配的队列编号
    pub queue_id: i32,
    /// 队列内逻辑序号
    pub queue_offset: i64,
    /// CommitLog 物理偏移（= msgId 中的 offset 部分）
    pub commit_log_offset: i64,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub born_host: SocketAddrV4,
    pub store_timestamp: i64,
    pub store_host: SocketAddrV4,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
    /// Java: `Message#transactionId` —— 内存字段（`setTransactionId`），
    /// 从不参与 `MessageDecoder#encode` 序列化（CommitLog 字节无此项）。
    pub transaction_id: Option<String>,
}

impl MessageExt {
    pub fn new(topic: &str, body: Vec<u8>, born_host: SocketAddrV4) -> Self {
        Self {
            message: Message::new(topic, None, None, body),
            queue_id: 0,
            queue_offset: 0,
            commit_log_offset: 0,
            sys_flag: 0,
            born_timestamp: now_millis(),
            born_host,
            store_timestamp: 0,
            store_host: born_host,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
            transaction_id: None,
        }
    }

    /// Java: `DefaultMQPushConsumerImpl#pullCallback` 的 PullResult 还原与
    /// `EndTransactionProcessor#checkTransactionState` 的半消息还原的同构抽取 ——
    /// 均是 `MessageDecoder#decode` 出 `DecodedMessage` 后逐字段回填 `MessageExt`；
    /// `transactionId` 为 `Message#setTransactionId` 内存字段，从不进 CommitLog，
    /// 此处恒为 `None`，由调用方回填。
    pub fn from_decoded(dm: &DecodedMessage) -> Self {
        let mut message = Message::new(&dm.topic, None, None, dm.body.clone());
        message.properties = dm.properties.clone();
        message.flag = dm.flag;
        Self {
            message,
            queue_id: dm.queue_id,
            queue_offset: dm.queue_offset,
            commit_log_offset: dm.physical_offset,
            sys_flag: dm.sys_flag,
            born_timestamp: dm.born_timestamp,
            born_host: dm.born_host,
            store_timestamp: dm.store_timestamp,
            store_host: dm.store_host,
            reconsume_times: dm.reconsume_times,
            prepared_transaction_offset: dm.prepared_transaction_offset,
            transaction_id: None,
        }
    }
}

// ---------------------------------------------------------------------------
// MessageExtBrokerInner —— 对齐 org.apache.rocketmq.store.MessageExtBrokerInner
// ---------------------------------------------------------------------------

/// Broker 存储链路内部使用的消息封装。
#[derive(Debug, Clone)]
pub struct MessageExtBrokerInner {
    pub message_ext: MessageExt,
    /// properties 的预编码字节（Java 版 bytesProps）
    pub bytes_props: Vec<u8>,
    /// TagsCode：tag 字符串的 hash，用于 ConsumeQueue 索引过滤
    pub tags_code: i64,
    pub wait_store_msg_ok: bool,
}

impl MessageExtBrokerInner {
    pub fn from_ext(mut ext: MessageExt) -> Self {
        // Java: producer 侧 MessageClientIDSetter 在发送前注入 UNIQ_KEY
        // → broker encode 的属性串**包含** UNIQ_KEY。此处补设后再编码，
        // 保证序列化字节与 Java 一致（此前先编码后插入导致 UNIQ_KEY 丢失）。
        if !ext.message.properties.contains_key(message_const::PROPERTY_UNIQ_KEY) {
            let uniq = format!("{}#{}", hex(&ext.born_host), gen_uniq_seq());
            ext.message
                .properties
                .insert(message_const::PROPERTY_UNIQ_KEY.to_string(), uniq);
        }
        // Java: MessageExtBrokerInner#init 预先编码 properties 与 tagsCode
        let has_tag = ext
            .message
            .properties
            .get(message_const::PROPERTY_TAGS)
            .cloned();
        let tags_code = has_tag
            .as_deref()
            .map(|t| tags_string_to_tags_code(t))
            .unwrap_or(0);
        let bytes_props = encode_properties(&ext.message.properties);
        Self {
            message_ext: ext,
            bytes_props,
            tags_code,
            wait_store_msg_ok: true,
        }
    }
}

// ---------------------------------------------------------------------------
// MessageDecoder —— 对齐 org.apache.rocketmq.common.message.MessageDecoder
// ---------------------------------------------------------------------------

pub struct MessageDecoder;

/// Java 版 MessageDecoder.PHYSIC_MSG_HEADER_SIZE = 84
pub const PHY_MSG_HEADER_SIZE: usize = 84;

/// 变长区入口偏移（body length 字段位置）
pub const BODY_LENGTH_OFFSET: usize = PHY_MSG_HEADER_SIZE;

impl MessageDecoder {
    /// Java: MessageDecoder.encode(MessageExtBrokerInner, ...)
    ///
    /// 编码为 CommitLog 存储字节流（与 Java 版字节级一致）。
    pub fn encode(inner: &MessageExtBrokerInner) -> Vec<u8> {
        let ext = &inner.message_ext;
        let body = &ext.message.body;
        let topic = ext.message.topic.as_bytes();
        let props = &inner.bytes_props;

        let total = PHY_MSG_HEADER_SIZE + 4 + body.len() + 1 + topic.len() + 2 + props.len();
        debug_assert!(topic.len() <= u8::MAX as usize, "topic 超长");
        debug_assert!(props.len() <= u16::MAX as usize, "properties 超长");

        let mut buf = Vec::with_capacity(total);
        put_i32(&mut buf, total as i32);                              // 1 TOTALSIZE
        put_i32(&mut buf, MESSAGE_MAGIC_CODE);                        // 2 MAGICCODE
        put_i32(&mut buf, crc32(body));                               // 3 BODYCRC
        put_i32(&mut buf, ext.queue_id);                              // 4 QUEUEID
        put_i32(&mut buf, ext.message.flag);                          // 5 FLAG
        put_i64(&mut buf, ext.queue_offset);                          // 6 QUEUEOFFSET
        put_i64(&mut buf, ext.commit_log_offset);                     // 7 PHYSICALOFFSET
        put_i32(&mut buf, ext.sys_flag);                              // 8 SYSFLAG
        put_i64(&mut buf, ext.born_timestamp);                        // 9 BORNTIMESTAMP
        put_sockaddr(&mut buf, &ext.born_host);                       // 10 BORNHOST
        put_i64(&mut buf, ext.store_timestamp);                       // 11 STORETIMESTAMP
        put_sockaddr(&mut buf, &ext.store_host);                      // 12 STOREHOST
        put_i32(&mut buf, ext.reconsume_times);                       // 13 RECONSUMETIMES
        put_i64(&mut buf, ext.prepared_transaction_offset);           // 14 PREPARED_TX_OFFSET
        put_i32(&mut buf, body.len() as i32);                         // 15a BODY length
        buf.extend_from_slice(body);                                  // 15b body
        buf.push(topic.len() as u8);                                  // 16a TOPIC length (1 字节)
        buf.extend_from_slice(topic);                                 // 16b topic
        put_i16(&mut buf, props.len() as i16);                        // 17a PROPERTIES length
        buf.extend_from_slice(props);                                 // 17b properties
        buf
    }

    /// Java: MessageDecoder.decode(ByteBuffer, ...)
    ///
    /// 从 CommitLog 字节流还原消息。失败返回 None（长度不足 / 魔数不符）。
    pub fn decode(bytes: &[u8]) -> Option<DecodedMessage> {
        if bytes.len() < PHY_MSG_HEADER_SIZE {
            return None;
        }
        let total_size = get_i32(bytes, 0) as usize;
        if total_size < PHY_MSG_HEADER_SIZE || bytes.len() < total_size {
            return None;
        }
        if get_i32(bytes, 4) != MESSAGE_MAGIC_CODE {
            // 魔数不符：非正常消息（空洞或未知格式）
            return None;
        }
        let body_len = get_i32(bytes, BODY_LENGTH_OFFSET) as usize;
        let body_start = BODY_LENGTH_OFFSET + 4;
        if body_start + body_len > total_size {
            return None;
        }
        let body = &bytes[body_start..body_start + body_len];
        let topic_len_pos = body_start + body_len;
        let topic_len = bytes[topic_len_pos] as usize;
        let topic_start = topic_len_pos + 1;
        if topic_start + topic_len > total_size {
            return None;
        }
        let topic =
            String::from_utf8_lossy(&bytes[topic_start..topic_start + topic_len]).into_owned();
        let props_len_pos = topic_start + topic_len;
        let props_len = get_i16(bytes, props_len_pos) as usize;
        let props_start = props_len_pos + 2;
        if props_start + props_len > total_size {
            return None;
        }
        let properties = decode_properties(&bytes[props_start..props_start + props_len]);

        Some(DecodedMessage {
            total_size,
            body_crc: get_i32(bytes, 8),
            queue_id: get_i32(bytes, 12),
            flag: get_i32(bytes, 16),
            queue_offset: get_i64(bytes, 20),
            physical_offset: get_i64(bytes, 28),
            sys_flag: get_i32(bytes, 36),
            born_timestamp: get_i64(bytes, 40),
            born_host: get_sockaddr(bytes, 48),
            store_timestamp: get_i64(bytes, 56),
            store_host: get_sockaddr(bytes, 64),
            reconsume_times: get_i32(bytes, 72),
            prepared_transaction_offset: get_i64(bytes, 76),
            topic,
            body: body.to_vec(),
            properties,
        })
    }
}

/// decode() 还原出的消息
#[derive(Debug, Clone)]
pub struct DecodedMessage {
    pub total_size: usize,
    pub body_crc: i32,
    pub queue_id: i32,
    pub flag: i32,
    pub queue_offset: i64,
    pub physical_offset: i64,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub born_host: SocketAddrV4,
    pub store_timestamp: i64,
    pub store_host: SocketAddrV4,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
    pub topic: String,
    pub body: Vec<u8>,
    pub properties: HashMap<String, String>,
}

// ---------------------------------------------------------------------------
// 属性编解码 —— Java 版格式: "key1\u0001value1\u0002key2\u0001value2"
// ---------------------------------------------------------------------------

pub const PROPERTY_NAME_VALUE_SEPARATOR: char = '\u{0001}';
pub const PROPERTY_SEPARATOR: char = '\u{0002}';

/// Java: `MessageDecoder#messageProperties2String` ——
/// 每对拼 `k\u{1}v\u{2}`，末尾 `deleteCharAt(sb.length()-1)` 去掉
/// 最后一个 PROPERTY_SEPARATOR（对齐字节级格式：属性串不以 `\u{2}` 结尾）。
pub fn encode_properties(properties: &HashMap<String, String>) -> Vec<u8> {
    let mut s = String::new();
    for (k, v) in properties {
        s.push_str(k);
        s.push(PROPERTY_NAME_VALUE_SEPARATOR);
        s.push_str(v);
        s.push(PROPERTY_SEPARATOR);
    }
    // Java: if (sb.length() > 0) sb.deleteCharAt(sb.length() - 1);
    if !s.is_empty() {
        s.pop();
    }
    s.into_bytes()
}

pub fn decode_properties(bytes: &[u8]) -> HashMap<String, String> {
    let s = String::from_utf8_lossy(bytes);
    let mut map = HashMap::new();
    for entry in s.split(PROPERTY_SEPARATOR).filter(|e| !e.is_empty()) {
        let mut parts = entry.splitn(2, PROPERTY_NAME_VALUE_SEPARATOR);
        if let (Some(k), Some(v)) = (parts.next(), parts.next()) {
            map.insert(k.to_string(), v.to_string());
        }
    }
    map
}

// ---------------------------------------------------------------------------
// 小工具：大端序读写（Java ByteBuffer 默认大端）
// ---------------------------------------------------------------------------

pub fn put_i32(buf: &mut Vec<u8>, v: i32) {
    buf.extend_from_slice(&v.to_be_bytes());
}

pub fn put_i64(buf: &mut Vec<u8>, v: i64) {
    buf.extend_from_slice(&v.to_be_bytes());
}

pub fn put_i16(buf: &mut Vec<u8>, v: i16) {
    buf.extend_from_slice(&v.to_be_bytes());
}

pub fn get_i32(bytes: &[u8], offset: usize) -> i32 {
    i32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

pub fn get_i64(bytes: &[u8], offset: usize) -> i64 {
    i64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

pub fn get_i16(bytes: &[u8], offset: usize) -> i16 {
    i16::from_be_bytes(bytes[offset..offset + 2].try_into().unwrap())
}

fn put_sockaddr(buf: &mut Vec<u8>, addr: &SocketAddrV4) {
    buf.extend_from_slice(&addr.ip().octets());
    buf.extend_from_slice(&(addr.port() as i32).to_be_bytes());
}

fn get_sockaddr(bytes: &[u8], offset: usize) -> SocketAddrV4 {
    let ip = Ipv4Addr::new(
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    );
    let port = i32::from_be_bytes(bytes[offset + 4..offset + 8].try_into().unwrap());
    SocketAddrV4::new(ip, port as u16)
}

fn hex(addr: &SocketAddrV4) -> String {
    let ip = addr.ip().octets();
    format!("{}.{}.{}.{}:{}", ip[0], ip[1], ip[2], ip[3], addr.port())
}

fn gen_uniq_seq() -> u32 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static SEQ: AtomicU32 = AtomicU32::new(0);
    SEQ.fetch_add(1, Ordering::Relaxed)
}

/// Java: `MessageExtBrokerInner#tagsString2tagsCode` → `String#hashCode`
///
/// Java 的 hashCode 按 **UTF-16 code unit** 折叠 `h = 31*h + c`。
/// 对 ASCII tag 与字节折叠等价；但非 ASCII tag（如中文）时 UTF-8 字节
/// 折叠会得到不同值 —— 一个 Java 消费者按同一 tag 过滤将匹配不到
/// 本存储写入的索引，因此必须用 UTF-16。
pub fn tags_string_to_tags_code(tags: &str) -> i64 {
    let mut h: i32 = 0;
    for unit in tags.encode_utf16() {
        h = h.wrapping_mul(31).wrapping_add(unit as i32);
    }
    h as i64
}

/// CRC32 (IEEE) —— 对齐 `org.apache.rocketmq.common.UtilAll#crc32`：
/// `(int) (crc32.getValue() & 0x7FFFFFFF)`，恒为非负 31 位值。
/// 注意：不能直接用原始 IEEE CRC32 —— Java 版恒清除最高位，
/// 若高位为 1 则与 Java 写出的 BODYCRC 差 0x80000000。
pub fn crc32(data: &[u8]) -> i32 {
    let raw = crc32_raw(data);
    (raw & 0x7FFFFFFF) as i32
}

/// 原始 IEEE CRC32（java.util.zip.CRC32 的全 32 位输出）
pub fn crc32_raw(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB88320 & mask);
        }
    }
    !crc
}

pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Message {{ topic: {}, body: {} bytes, properties: {} }}",
            self.topic,
            self.body.len(),
            self.properties.len()
        )
    }
}

// ---------------------------------------------------------------------------
// 测试 —— 验证与 Java 版 MessageDecoder 字节布局的一致性
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_inner() -> MessageExtBrokerInner {
        let born = SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 2), 8080);
        let mut ext = MessageExt::new("TopicTest", b"hello rocketmq".to_vec(), born);
        ext.queue_id = 3;
        ext.queue_offset = 42;
        ext.commit_log_offset = 1024;
        ext.sys_flag = 0;
        ext.store_timestamp = 1_700_000_000_123;
        ext.reconsume_times = 1;
        ext.prepared_transaction_offset = 0;
        ext.message.set_property("TAGS", "TagA");
        ext.message.set_property("UNIQ_KEY", "C0A8010200000000001");
        MessageExtBrokerInner::from_ext(ext)
    }

    #[test]
    fn encode_decode_roundtrip() {
        let inner = sample_inner();
        let bytes = MessageDecoder::encode(&inner);
        // TOTALSIZE 必须等于实际字节数
        assert_eq!(get_i32(&bytes, 0) as usize, bytes.len());
        assert_eq!(get_i32(&bytes, 4), MESSAGE_MAGIC_CODE);
        // 固定头 84 字节，body 至少 15 字节 → 总长必然 > 100
        assert!(bytes.len() > 100);

        let decoded = MessageDecoder::decode(&bytes).expect("decode failed");
        assert_eq!(decoded.total_size, bytes.len());
        assert_eq!(decoded.queue_id, 3);
        assert_eq!(decoded.queue_offset, 42);
        assert_eq!(decoded.physical_offset, 1024);
        assert_eq!(decoded.store_timestamp, 1_700_000_000_123);
        assert_eq!(decoded.reconsume_times, 1);
        assert_eq!(decoded.topic, "TopicTest");
        assert_eq!(decoded.body, b"hello rocketmq");
        assert_eq!(decoded.properties.get("TAGS").map(|s| s.as_str()), Some("TagA"));
        // BODYCRC 与解码出的 body 一致
        assert_eq!(decoded.body_crc, crc32(b"hello rocketmq"));
    }

    #[test]
    fn decode_rejects_truncated_and_bad_magic() {
        let inner = sample_inner();
        let bytes = MessageDecoder::encode(&inner);
        assert!(MessageDecoder::decode(&bytes[..10]).is_none()); // 长度不足
        let mut bad = bytes.clone();
        bad[4] = 0; // 破坏魔数
        assert!(MessageDecoder::decode(&bad).is_none());
    }

    #[test]
    fn properties_roundtrip_matches_java_format() {
        let mut props = HashMap::new();
        props.insert("TAGS".to_string(), "TagA".to_string());
        props.insert("UNIQ_KEY".to_string(), "ABC123".to_string());
        let encoded = encode_properties(&props);
        // Java: messageProperties2String 末尾 deleteCharAt → 不以 PROPERTY_SEPARATOR 结尾
        assert_ne!(
            &encoded[encoded.len() - 1..],
            &[2u8],
            "属性串不得以 PROPERTY_SEPARATOR 结尾（Java 版删除尾部 \\u0002）"
        );
        let decoded = decode_properties(&encoded);
        assert_eq!(decoded, props);
    }

    #[test]
    fn uniq_key_is_serialized_in_properties() {
        // Java: UNIQ_KEY 由 producer 在发送前注入属性 → encode 的字节里必须包含它。
        // （回归：旧版 from_ext 先编码后插入，导致 UNIQ_KEY 不进序列化字节。）
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let inner = MessageExtBrokerInner::from_ext(MessageExt::new("T", b"b".to_vec(), born));
        let s = String::from_utf8_lossy(&inner.bytes_props).into_owned();
        assert!(
            s.contains(message_const::PROPERTY_UNIQ_KEY),
            "bytes_props 必须包含 UNIQ_KEY: {:?}",
            s
        );
    }

    #[test]
    fn tags_code_matches_java_string_hashcode() {
        // Java: "TagA".hashCode() —— UTF-16 code unit 的 31 进制折叠
        let expected = "TagA"
            .encode_utf16()
            .fold(0i64, |h, u| h * 31 + u as i64);
        assert_eq!(tags_string_to_tags_code("TagA"), expected);
    }

    #[test]
    fn tags_code_non_ascii_uses_utf16_folding() {
        // Java: "标签".hashCode() = 31*0x6807 + 0x7B7E = 857175。
        // 若误用 UTF-8 字节折叠（6 字节），会得到不同的值 → 字节级 tag 过滤互不兼容。
        assert_eq!(tags_string_to_tags_code("标签"), 857175);
    }

    #[test]
    fn crc32_masks_to_31_bits_like_java_utilall() {
        // Java UtilAll.crc32: (int)(crc32.getValue() & 0x7FFFFFFF) —— 恒非负。
        // "hello rocketmq" 的原始 IEEE CRC32 = 0xF3307B09（最高位为 1），
        // Java 写入 BODYCRC 的值是掩码后的 0x73307B09。
        let raw = crc32_raw(b"hello rocketmq");
        assert_eq!(raw, 0xF3307B09);
        assert_eq!(crc32(b"hello rocketmq"), 0x73307B09);
        // 掩码恒清最高位 → i32 恒非负
        for body in [b"x" as &[u8], b"hello rocketmq", &[0u8; 33]] {
            assert!(crc32(body) >= 0, "BODYCRC 必须与 Java 一致恒为非负");
        }
    }

    #[test]
    fn empty_body_message_roundtrip() {
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let inner = MessageExtBrokerInner::from_ext(MessageExt::new("T", vec![], born));
        let bytes = MessageDecoder::encode(&inner);
        let decoded = MessageDecoder::decode(&bytes).expect("decode failed");
        assert!(decoded.body.is_empty());
        assert_eq!(decoded.topic, "T");
    }

    #[test]
    fn from_decoded_roundtrip() {
        let born = SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 2), 8080);
        let store = SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 3), 10911);
        let mut ext = MessageExt::new("TopicTest", b"hello from_decoded".to_vec(), born);
        ext.message.flag = 7;
        ext.message.set_property("TAGS", "TagA");
        ext.message
            .set_property(message_const::PROPERTY_UNIQ_KEY, "ID123");
        ext.queue_id = 3;
        ext.queue_offset = 42;
        ext.commit_log_offset = 1024;
        ext.sys_flag = 4;
        ext.born_timestamp = 1_700_000_000_100;
        ext.store_timestamp = 1_700_000_000_123;
        ext.store_host = store;
        ext.reconsume_times = 2;
        ext.prepared_transaction_offset = 512;
        ext.transaction_id = Some("tx-1".to_string());

        let inner = MessageExtBrokerInner::from_ext(ext.clone());
        let bytes = MessageDecoder::encode(&inner);
        let dm = MessageDecoder::decode(&bytes).expect("decode failed");
        let restored = MessageExt::from_decoded(&dm);

        assert_eq!(restored.message.topic, ext.message.topic);
        assert_eq!(restored.message.body, ext.message.body);
        assert_eq!(restored.message.properties, dm.properties);
        assert_eq!(restored.message.properties, ext.message.properties);
        assert_eq!(restored.message.flag, ext.message.flag);
        assert_eq!(restored.queue_id, ext.queue_id);
        assert_eq!(restored.queue_offset, ext.queue_offset);
        assert_eq!(restored.commit_log_offset, dm.physical_offset);
        assert_eq!(restored.commit_log_offset, ext.commit_log_offset);
        assert_eq!(restored.sys_flag, ext.sys_flag);
        assert_eq!(restored.born_timestamp, ext.born_timestamp);
        assert_eq!(restored.born_host, ext.born_host);
        assert_eq!(restored.store_timestamp, ext.store_timestamp);
        assert_eq!(restored.store_host, ext.store_host);
        assert_eq!(restored.reconsume_times, ext.reconsume_times);
        assert_eq!(
            restored.prepared_transaction_offset,
            ext.prepared_transaction_offset
        );
        assert_eq!(restored.transaction_id, None);
    }
}
