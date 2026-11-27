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
//! | 10| BORNHOST             | 8/20 字节   | 48   |
//! | 11| STORETIMESTAMP       | int64       | 变长 |
//! | 12| STOREHOST            | 8/20 字节   | 变长 |
//! | 13| RECONSUMETIMES       | int32       | 变长 |
//! | 14| PREPARED_TX_OFFSET   | int64       | 变长 |
//! | 15| BODY len + body      | int32 + n   | 变长 |
//! | 16| TOPIC len + topic    | int8 + n    | 变长 |
//! | 17| PROPERTIES len + val | int16 + n   | 变长 |
//!
//! 固定头 V4 为 84 字节；V6 时 born/store 各占 20 字节（IP 16 + port 4），
//! 头随之变长（单 V6 为 96，双 V6 为 108）。大端序（Java ByteBuffer 默认）。
//! 对齐 Java `MessageDecoder.java:62-264` 编解码与 `MessageSysFlag.java:20-39`。

use std::collections::HashMap;
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

// ---------------------------------------------------------------------------
// 常量 —— 对齐 org.apache.rocketmq.common.message.MessageDecoder / MessageConst
// ---------------------------------------------------------------------------

/// Java: `MessageDecoder#MESSAGE_MAGIC_CODE`（MessageDecoder.java:41）
/// 正常消息魔数 -626843481（0xDAA320A7）。
pub const MESSAGE_MAGIC_CODE: i32 = -626843481;
/// Java: 文件末尾空洞填充魔数 -875286124（0xCBD43194）。
/// 注：store 侧 append/recover 的引用因铁律（只改本文件）未同步更新，见上报 deviations。
pub const BLANK_MAGIC_CODE: i32 = -875286124;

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
    /// Java: `MessageSysFlag#COMPRESSED_FLAG`（MessageSysFlag.java:20）`0x1`
    pub const COMPRESSED_FLAG: i32 = 0x1;
    /// 旧名兼容别名：全仓已无其它引用（grep 确认），保留以防外部仍用旧名；
    /// 新代码一律用 `COMPRESSED_FLAG`。因铁律不改其它文件，此处保留别名而非全仓改名。
    #[deprecated(note = "已改名：请用 COMPRESSED_FLAG（对齐 MessageSysFlag.java:20）")]
    pub const COMPRESS_FLAG: i32 = COMPRESSED_FLAG;
    /// Java: `MessageSysFlag#MULTI_TAGS_FLAG`（MessageSysFlag.java:21）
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
    /// Java: `MessageSysFlag#BORNHOST_V6_FLAG`（MessageSysFlag.java:26）`0x1 << 4`
    pub const BORNHOST_V6_FLAG: i32 = 0x1 << 4;
    /// Java: `MessageSysFlag#STOREHOSTADDRESS_V6_FLAG`（MessageSysFlag.java:27）`0x1 << 5`
    pub const STOREHOSTADDRESS_V6_FLAG: i32 = 0x1 << 5;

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

    /// Java: `MessageSysFlag#clearCompressedFlag(flag)`（MessageSysFlag.java:37-39）——
    /// `flag & (~COMPRESSED_FLAG)`
    pub fn clear_compressed_flag(flag: i32) -> i32 {
        flag & (!COMPRESSED_FLAG)
    }
}

/// 消息属性 Key —— 对齐 org.apache.rocketmq.common.message.MessageConst（MessageConst.java:22-56）
pub mod message_const {
    pub const PROPERTY_TRACE_CONTEXT: &str = "TRACE_CONTEXT";
    /// Rust 侧别名（Java 原文仅 `MessageConst#PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX="UNIQ_KEY"`，
    /// MessageConst.java:41；本别名供 broker/store/client 现有调用沿用）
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
    /// Java: `MessageConst#PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX = "UNIQ_KEY"`
    /// （MessageConst.java:41）—— 实为 `UNIQ_KEY` 别名，此处以别名形式定义，
    /// 不重复写字面量（此前误写 `"UNIQ_CLIENT_MESSAGE_ID_KEYIDX"` 已纠正；
    /// broker 回查 / client 事务链路此前读写旧字面量，统一后与 Java 线格式一致）。
    pub const PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX: &str = PROPERTY_UNIQ_KEY;
    /// Java: MessageConst.PROPERTY_RETRY_TOPIC（MessageConst.java:26）
    pub const PROPERTY_RETRY_TOPIC: &str = "RETRY_TOPIC";
    /// Java: MessageConst.PROPERTY_MIN_OFFSET（MessageConst.java:31）
    pub const PROPERTY_MIN_OFFSET: &str = "MIN_OFFSET";
    /// Java: MessageConst.PROPERTY_MAX_OFFSET（MessageConst.java:32）
    pub const PROPERTY_MAX_OFFSET: &str = "MAX_OFFSET";
    /// Java: MessageConst.PROPERTY_BUYER_ID（MessageConst.java:33）
    pub const PROPERTY_BUYER_ID: &str = "BUYER_ID";
    /// Java: MessageConst.PROPERTY_ORIGIN_MESSAGE_ID（MessageConst.java:34）
    pub const PROPERTY_ORIGIN_MESSAGE_ID: &str = "ORIGIN_MESSAGE_ID";
    /// Java: MessageConst.PROPERTY_TRANSFER_FLAG（MessageConst.java:35）
    pub const PROPERTY_TRANSFER_FLAG: &str = "TRANSFER_FLAG";
    /// Java: MessageConst.PROPERTY_CORRECTION_FLAG（MessageConst.java:36）
    pub const PROPERTY_CORRECTION_FLAG: &str = "CORRECTION_FLAG";
    /// Java: MessageConst.PROPERTY_MQ2_FLAG（MessageConst.java:37）
    pub const PROPERTY_MQ2_FLAG: &str = "MQ2_FLAG";
    /// Java: MessageConst.PROPERTY_MSG_REGION（MessageConst.java:39）
    pub const PROPERTY_MSG_REGION: &str = "MSG_REGION";
    /// Java: MessageConst.PROPERTY_TRACE_SWITCH（MessageConst.java:40）
    pub const PROPERTY_TRACE_SWITCH: &str = "TRACE_ON";
    /// Java: MessageConst.PROPERTY_INSTANCE_ID（MessageConst.java:47）
    pub const PROPERTY_INSTANCE_ID: &str = "INSTANCE_ID";
    /// Java: MessageConst.PROPERTY_CORRELATION_ID（MessageConst.java:48）
    pub const PROPERTY_CORRELATION_ID: &str = "CORRELATION_ID";
    /// Java: MessageConst.PROPERTY_MESSAGE_REPLY_TO_CLIENT（MessageConst.java:49）
    pub const PROPERTY_MESSAGE_REPLY_TO_CLIENT: &str = "REPLY_TO_CLIENT";
    /// Java: MessageConst.PROPERTY_MESSAGE_TTL（MessageConst.java:50）
    pub const PROPERTY_MESSAGE_TTL: &str = "TTL";
    /// Java: MessageConst.PROPERTY_REPLY_MESSAGE_ARRIVE_TIME（MessageConst.java:51）
    pub const PROPERTY_REPLY_MESSAGE_ARRIVE_TIME: &str = "ARRIVE_TIME";
    /// Java: MessageConst.PROPERTY_PUSH_REPLY_TIME（MessageConst.java:52）
    pub const PROPERTY_PUSH_REPLY_TIME: &str = "PUSH_REPLY_TIME";
    /// Java: MessageConst.PROPERTY_CLUSTER（MessageConst.java:53）
    pub const PROPERTY_CLUSTER: &str = "CLUSTER";
    /// Java: MessageConst.PROPERTY_MESSAGE_TYPE（MessageConst.java:54）
    pub const PROPERTY_MESSAGE_TYPE: &str = "MSG_TYPE";
    /// Java: MessageConst.KEY_SEPARATOR（MessageConst.java:56，单空格）
    pub const KEY_SEPARATOR: &str = " ";

    /// Java: MessageConst#STRING_HASH_SET（MessageConst.java:58-91）
    /// 系统保留属性集合（`Message#putUserProperty` 拒绝写入其中之 key）。
    /// 偏差上报：Java 为公开可变 `static HashSet`；Rust 返回快照克隆。
    /// 注：与原文 static 块一致，`TRAN_PREPARED_QUEUE_OFFSET` /
    /// `TRANSACTION_CHECK_TIMES` / `CHECK_IMMUNITY_TIME_IN_SECONDS`
    /// 不在集合内（原文即未加入）。
    pub fn string_hash_set() -> std::collections::HashSet<&'static str> {
        std::collections::HashSet::from([
            PROPERTY_TRACE_SWITCH,
            PROPERTY_MSG_REGION,
            PROPERTY_KEYS,
            PROPERTY_TAGS,
            PROPERTY_WAIT_STORE_MSG_OK,
            PROPERTY_DELAY_TIME_LEVEL,
            PROPERTY_RETRY_TOPIC,
            PROPERTY_REAL_TOPIC,
            PROPERTY_REAL_QUEUE_ID,
            PROPERTY_TRANSACTION_PREPARED,
            PROPERTY_PRODUCER_GROUP,
            PROPERTY_MIN_OFFSET,
            PROPERTY_MAX_OFFSET,
            PROPERTY_BUYER_ID,
            PROPERTY_ORIGIN_MESSAGE_ID,
            PROPERTY_TRANSFER_FLAG,
            PROPERTY_CORRECTION_FLAG,
            PROPERTY_MQ2_FLAG,
            PROPERTY_RECONSUME_TIME,
            PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
            PROPERTY_MAX_RECONSUME_TIMES,
            PROPERTY_CONSUME_START_TIMESTAMP,
            PROPERTY_INSTANCE_ID,
            PROPERTY_CORRELATION_ID,
            PROPERTY_MESSAGE_REPLY_TO_CLIENT,
            PROPERTY_MESSAGE_TTL,
            PROPERTY_REPLY_MESSAGE_ARRIVE_TIME,
            PROPERTY_PUSH_REPLY_TIME,
            PROPERTY_CLUSTER,
            PROPERTY_MESSAGE_TYPE,
        ])
    }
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
    /// V4 主地址（兼容旧链路；V6 消息时为占位 0.0.0.0:0，真实值见 `born_host_v6`）。
    pub born_host: SocketAddrV4,
    pub store_timestamp: i64,
    /// V4 主地址（兼容旧链路；V6 消息时为占位，真实值见 `store_host_v6`）。
    pub store_host: SocketAddrV4,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
    /// Java: `Message#transactionId` —— 内存字段（`setTransactionId`），
    /// 从不参与 `MessageDecoder#encode` 序列化（CommitLog 字节无此项）。
    pub transaction_id: Option<String>,
    /// V6 扩展：sys_flag 置位 BORNHOST_V6_FLAG 时有效（Java MessageDecoder.java:318-322）。
    /// 为铁律兼容（不改其它文件）新增；旧链路忽略本字段，仍读 `born_host`。
    pub born_host_v6: Option<SocketAddrV6>,
    /// V6 扩展：sys_flag 置位 STOREHOSTADDRESS_V6_FLAG 时有效（Java MessageDecoder.java:329-333）。
    pub store_host_v6: Option<SocketAddrV6>,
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
            born_host_v6: None,
            store_host_v6: None,
        }
    }

    /// 通用地址构造（V4/V6 均可）：自动维护 sys_flag 的 V6 位与 v4/v6 字段。
    /// Java 对应 `setBornHost/setStoreHost` 的 InetSocketAddress 多态。
    pub fn new_with_addr(topic: &str, body: Vec<u8>, addr: SocketAddr) -> Self {
        let v4_placeholder = SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), 0);
        let mut ext = Self::new(topic, body, v4_placeholder);
        ext.set_born_socket_addr(addr);
        ext.set_store_socket_addr(addr);
        ext
    }

    /// 取 born 通用地址：V6 置位且有值时返回 V6，否则返回 V4。
    /// Java: `getBornHost` 的 InetSocketAddress 多态。
    pub fn born_socket_addr(&self) -> SocketAddr {
        if (self.sys_flag & message_sys_flag::BORNHOST_V6_FLAG) != 0 {
            if let Some(v6) = self.born_host_v6 {
                return SocketAddr::V6(v6);
            }
        }
        SocketAddr::V4(self.born_host)
    }

    /// 取 store 通用地址：V6 置位且有值时返回 V6，否则返回 V4。
    pub fn store_socket_addr(&self) -> SocketAddr {
        if (self.sys_flag & message_sys_flag::STOREHOSTADDRESS_V6_FLAG) != 0 {
            if let Some(v6) = self.store_host_v6 {
                return SocketAddr::V6(v6);
            }
        }
        SocketAddr::V4(self.store_host)
    }

    /// 设置 born 通用地址并同步 V6 标志位（Java setBornHost 多态语义）。
    pub fn set_born_socket_addr(&mut self, addr: SocketAddr) {
        match addr {
            SocketAddr::V4(v4) => {
                self.born_host = v4;
                self.born_host_v6 = None;
                self.sys_flag &= !message_sys_flag::BORNHOST_V6_FLAG;
            }
            SocketAddr::V6(v6) => {
                self.born_host_v6 = Some(v6);
                // 兼容占位：旧链路仍读 born_host，置零以显式标识“请看 v6 字段”
                self.born_host = SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), 0);
                self.sys_flag |= message_sys_flag::BORNHOST_V6_FLAG;
            }
        }
    }

    /// 设置 store 通用地址并同步 V6 标志位。
    pub fn set_store_socket_addr(&mut self, addr: SocketAddr) {
        match addr {
            SocketAddr::V4(v4) => {
                self.store_host = v4;
                self.store_host_v6 = None;
                self.sys_flag &= !message_sys_flag::STOREHOSTADDRESS_V6_FLAG;
            }
            SocketAddr::V6(v6) => {
                self.store_host_v6 = Some(v6);
                self.store_host = SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), 0);
                self.sys_flag |= message_sys_flag::STOREHOSTADDRESS_V6_FLAG;
            }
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
            born_host_v6: dm.born_host_v6,
            store_host_v6: dm.store_host_v6,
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
        // V6 时用通用地址拼 uniq（V4 保持旧 `ip:port` 格式以兼容旧单测）。
        if !ext.message.properties.contains_key(message_const::PROPERTY_UNIQ_KEY) {
            let uniq = format!("{}#{}", hex_socket_addr(&ext.born_socket_addr()), gen_uniq_seq());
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

/// Java 版 MessageDecoder 物理头 V4 基准 84 字节（MessageDecoder.java:47-60 注释）。
pub const PHY_MSG_HEADER_SIZE: usize = 84;

/// 变长区入口偏移（V4 时 body length 字段位置；V6 时动态后移，见 decode 动态计算）。
pub const BODY_LENGTH_OFFSET: usize = PHY_MSG_HEADER_SIZE;

/// Java: `MessageDecoder#MESSAGE_MAGIC_CODE_POSTION/SYSFLAG_POSITION` 等价常量（MessageDecoder.java:37-46）
pub const MESSAGE_MAGIC_CODE_POSITION: usize = 4;
/// Java: `MessageDecoder#SYSFLAG_POSITION` = 4+4+4+4+4+8+8 = 36
pub const SYSFLAG_POSITION: usize = 36;

impl MessageDecoder {
    /// Java: MessageDecoder.encode(MessageExtBrokerInner, ...)（MessageDecoder.java:156-264）
    ///
    /// 编码为 CommitLog 存储字节流（与 Java 版字节级一致）。
    /// 旧签名保留：等价于 `needCompress=false`，V6 变长已处理；
    /// 若 sysFlag 置压缩位但 needCompress=false，按 Java 直接写原文（不压缩）。
    pub fn encode(inner: &MessageExtBrokerInner) -> Vec<u8> {
        Self::encode_with_compress(inner, false)
            .expect("encode_with_compress(needCompress=false) 不应失败（std-only 无压缩路径）")
    }

    /// Java: `MessageDecoder#encode(messageExt, needCompress)`（MessageDecoder.java:156-169）——
    /// `needCompress && (sysFlag & COMPRESSED_FLAG)==COMPRESSED_FLAG` 时才压缩；
    /// std-only 无 zip，实现遇到该组合返回明确错误而非静默写原文。
    pub fn encode_with_compress(
        inner: &MessageExtBrokerInner,
        need_compress: bool,
    ) -> Result<Vec<u8>, String> {
        let ext = &inner.message_ext;
        // Java 167-169：双条件才压缩；std-only 无法压缩 → 显式报错
        if need_compress
            && (ext.sys_flag & message_sys_flag::COMPRESSED_FLAG)
                == message_sys_flag::COMPRESSED_FLAG
        {
            return Err("std-only 无 zip：sysFlag 置位 COMPRESSED_FLAG 且 needCompress=true，无法压缩（对齐 MessageDecoder.java:167-169）".to_string());
        }
        let body = &ext.message.body;
        let topic = ext.message.topic.as_bytes();
        let props = &inner.bytes_props;

        let born_len = bornhost_length(ext.sys_flag);
        let store_len = storehost_length(ext.sys_flag);
        // Java 176-194：storeSize 按变长 host 累加
        let header_len = 4 + 4 + 4 + 4 + 4 + 8 + 8 + 4 + 8 + born_len + 8 + store_len + 4 + 8;
        let total = header_len + 4 + body.len() + 1 + topic.len() + 2 + props.len();
        debug_assert!(topic.len() <= u8::MAX as usize, "topic 超长");
        debug_assert!(props.len() <= u16::MAX as usize, "properties 超长");

        let mut buf = Vec::with_capacity(total);
        put_i32(&mut buf, total as i32); // 1 TOTALSIZE
        put_i32(&mut buf, MESSAGE_MAGIC_CODE); // 2 MAGICCODE
        put_i32(&mut buf, crc32(body)); // 3 BODYCRC（未压缩路径与 Java getBodyCRC 一致）
        put_i32(&mut buf, ext.queue_id); // 4 QUEUEID
        put_i32(&mut buf, ext.message.flag); // 5 FLAG
        put_i64(&mut buf, ext.queue_offset); // 6 QUEUEOFFSET
        put_i64(&mut buf, ext.commit_log_offset); // 7 PHYSICALOFFSET
        put_i32(&mut buf, ext.sys_flag); // 8 SYSFLAG
        put_i64(&mut buf, ext.born_timestamp); // 9 BORNTIMESTAMP
        put_born_host(&mut buf, ext); // 10 BORNHOST（8/20 变长）
        put_i64(&mut buf, ext.store_timestamp); // 11 STORETIMESTAMP
        put_store_host(&mut buf, ext); // 12 STOREHOST（8/20 变长）
        put_i32(&mut buf, ext.reconsume_times); // 13 RECONSUMETIMES
        put_i64(&mut buf, ext.prepared_transaction_offset); // 14 PREPARED_TX_OFFSET
        put_i32(&mut buf, body.len() as i32); // 15a BODY length
        buf.extend_from_slice(body); // 15b body
        buf.push(topic.len() as u8); // 16a TOPIC length (1 字节)
        buf.extend_from_slice(topic); // 16b topic
        put_i16(&mut buf, props.len() as i16); // 17a PROPERTIES length
        buf.extend_from_slice(props); // 17b properties
        Ok(buf)
    }

    /// Java: MessageDecoder.decode(ByteBuffer, ...)（MessageDecoder.java:266-392）
    ///
    /// 从 CommitLog 字节流还原消息。失败返回 None（长度不足 / 魔数不符）。
    /// 旧签名保留：等价于 readBody=true + deCompress=true；
    /// 压缩位若置位则返回 None（无法解压，避免静默透传；显式错误见 `decode_with_flags`）。
    pub fn decode(bytes: &[u8]) -> Option<DecodedMessage> {
        match Self::decode_with_flags(bytes, true, true) {
            Ok(opt) => opt,
            Err(_) => None,
        }
    }

    /// Java: `MessageDecoder#decode(byteBuffer, readBody, deCompressBody[, isClient])`
    /// （MessageDecoder.java:266-392）——
    /// `readBody=false` 跳过 body（置空但仍正确定位 topic/props）；
    /// `deCompress && 压缩位` 时返回显式 `std-only 无 zip` 错误而非静默透传。
    pub fn decode_with_flags(
        bytes: &[u8],
        read_body: bool,
        decompress: bool,
    ) -> Result<Option<DecodedMessage>, String> {
        if bytes.len() < 4 {
            return Ok(None);
        }
        let total_size = get_i32(bytes, 0) as usize;
        // Java 283-284：storeSize 非法直接进 catch→null
        if total_size < PHY_MSG_HEADER_SIZE || bytes.len() < total_size {
            return Ok(None);
        }
        if get_i32(bytes, 4) != MESSAGE_MAGIC_CODE {
            // 魔数不符：非正常消息（空洞或未知格式）
            return Ok(None);
        }
        if bytes.len() < 48 {
            return Ok(None);
        }
        let sys_flag = get_i32(bytes, SYSFLAG_POSITION);
        // Java 351：只认位；std-only 无解压能力 → 显式错误
        if decompress
            && (sys_flag & message_sys_flag::COMPRESSED_FLAG)
                == message_sys_flag::COMPRESSED_FLAG
        {
            return Err("std-only 无 zip：遇到 COMPRESSED_FLAG 置位，无法解压（对齐 MessageDecoder.java:351-353），请上层处理压缩体".to_string());
        }
        let born_len = bornhost_length(sys_flag);
        let store_len = storehost_length(sys_flag);

        // 固定前缀（到 BORNTIMESTAMP 结束于 48）
        let body_crc = get_i32(bytes, 8);
        let queue_id = get_i32(bytes, 12);
        let flag = get_i32(bytes, 16);
        let queue_offset = get_i64(bytes, 20);
        let physical_offset = get_i64(bytes, 28);
        let born_timestamp = get_i64(bytes, 40);

        // 动态区：BORNHOST（48 起变长）→ STORETIMESTAMP → STOREHOST → 其余
        let mut pos = 48usize;
        if pos + born_len + 8 > total_size {
            return Ok(None);
        }
        let (born_host, born_host_v6) = parse_host(bytes, pos, is_v6_born(sys_flag))?;
        pos += born_len;
        let store_timestamp = get_i64(bytes, pos);
        pos += 8;
        if pos + store_len + 4 + 8 > total_size {
            return Ok(None);
        }
        let (store_host, store_host_v6) = parse_host(bytes, pos, is_v6_store(sys_flag))?;
        pos += store_len;
        let reconsume_times = get_i32(bytes, pos);
        pos += 4;
        let prepared_transaction_offset = get_i64(bytes, pos);
        pos += 8;
        if pos + 4 > total_size {
            return Ok(None);
        }
        let body_len = get_i32(bytes, pos) as usize;
        pos += 4;
        if pos + body_len > total_size {
            return Ok(None);
        }
        let body: Vec<u8> = if read_body {
            bytes[pos..pos + body_len].to_vec()
        } else {
            Vec::new()
        };
        pos += body_len;
        if pos + 1 > total_size {
            return Ok(None);
        }
        let topic_len = bytes[pos] as usize;
        pos += 1;
        if pos + topic_len > total_size {
            return Ok(None);
        }
        let topic = String::from_utf8_lossy(&bytes[pos..pos + topic_len]).into_owned();
        pos += topic_len;
        if pos + 2 > total_size {
            return Ok(None);
        }
        let props_len = get_i16(bytes, pos) as usize;
        pos += 2;
        if pos + props_len > total_size {
            return Ok(None);
        }
        let properties = decode_properties(&bytes[pos..pos + props_len]);

        Ok(Some(DecodedMessage {
            total_size,
            body_crc,
            queue_id,
            flag,
            queue_offset,
            physical_offset,
            sys_flag,
            born_timestamp,
            born_host,
            store_timestamp,
            store_host,
            reconsume_times,
            prepared_transaction_offset,
            topic,
            body,
            properties,
            born_host_v6,
            store_host_v6,
        }))
    }

    /// Java: `MessageDecoder#createMessageId(SocketAddress storeHost, long offset)`
    /// （MessageDecoder.java:73-82）—— IP 字节 + port 4B 大端 + offset 8B 大端，转大写 hex。
    /// V4 得 32 字符，V6 得 56 字符（`UtilAll#bytes2string` 全大写）。
    pub fn create_message_id(addr: &SocketAddr, offset: i64) -> String {
        let mut buf = Vec::with_capacity(28);
        match addr {
            SocketAddr::V4(v4) => {
                buf.extend_from_slice(&v4.ip().octets());
                buf.extend_from_slice(&(v4.port() as i32).to_be_bytes());
            }
            SocketAddr::V6(v6) => {
                buf.extend_from_slice(&v6.ip().octets());
                buf.extend_from_slice(&(v6.port() as i32).to_be_bytes());
            }
        }
        buf.extend_from_slice(&offset.to_be_bytes());
        bytes_to_hex_upper(&buf)
    }

    /// Java: `MessageDecoder#decodeMessageId(String msgId)`（MessageDecoder.java:84-101）——
    /// 32 字符按 V4（IP 4B），56 字符按 V6（IP 16B）还原；非法返回 Err。
    pub fn decode_message_id(msg_id: &str) -> Result<MessageId, String> {
        if msg_id.len() != 32 && msg_id.len() != 56 {
            return Err(format!(
                "msgId 长度非法：{}（V4 须 32 字符，V6 须 56 字符）",
                msg_id.len()
            ));
        }
        let ip_hex_len = if msg_id.len() == 32 { 4 * 2 } else { 16 * 2 };
        let ip_hex = &msg_id[0..ip_hex_len];
        let port_hex = &msg_id[ip_hex_len..ip_hex_len + 8];
        let offset_hex = &msg_id[ip_hex_len + 8..ip_hex_len + 8 + 16];
        let ip_bytes = hex_to_bytes(ip_hex).map_err(|e| format!("msgId IP 解析失败：{}", e))?;
        let port_bytes =
            hex_to_bytes(port_hex).map_err(|e| format!("msgId port 解析失败：{}", e))?;
        let offset_bytes =
            hex_to_bytes(offset_hex).map_err(|e| format!("msgId offset 解析失败：{}", e))?;
        let port_i32 = i32::from_be_bytes(port_bytes[0..4].try_into().unwrap());
        if port_i32 < 0 || port_i32 > 65535 {
            return Err(format!("msgId port 越界：{}", port_i32));
        }
        let port = port_i32 as u16;
        let offset = i64::from_be_bytes(offset_bytes[0..8].try_into().unwrap());
        let address = if ip_bytes.len() == 4 {
            let ip = Ipv4Addr::new(ip_bytes[0], ip_bytes[1], ip_bytes[2], ip_bytes[3]);
            SocketAddr::V4(SocketAddrV4::new(ip, port))
        } else {
            let mut o = [0u8; 16];
            o.copy_from_slice(&ip_bytes[0..16]);
            let ip = Ipv6Addr::from(o);
            SocketAddr::V6(SocketAddrV6::new(ip, port, 0, 0))
        };
        Ok(MessageId { address, offset })
    }
}

/// Java: `MessageDecoder#createMessageId` 自由函数版（与关联函数同字节拼法，V4/V6 通用）。
/// 注：broker 侧另有仅 V4 的同名函数（不同模块），此处为通用版。
pub fn create_message_id(addr: &SocketAddr, offset: i64) -> String {
    MessageDecoder::create_message_id(addr, offset)
}

/// Java: `MessageDecoder#decodeMessageId` 自由函数版。
pub fn decode_message_id(msg_id: &str) -> Result<MessageId, String> {
    MessageDecoder::decode_message_id(msg_id)
}

/// Java: `MessageId`（MessageDecoder.java:84-101 的返回值二元组）。
#[derive(Debug, Clone, PartialEq)]
pub struct MessageId {
    /// Java: `MessageId#getAddress` —— V4/V6 通用
    pub address: SocketAddr,
    /// Java: `MessageId#getOffset` —— CommitLog 物理偏移
    pub offset: i64,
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
    /// V4 主地址；V6 消息时为占位 0.0.0.0:0（见 `born_host_v6`）。
    pub born_host: SocketAddrV4,
    pub store_timestamp: i64,
    /// V4 主地址；V6 消息时为占位（见 `store_host_v6`）。
    pub store_host: SocketAddrV4,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
    pub topic: String,
    pub body: Vec<u8>,
    pub properties: HashMap<String, String>,
    /// V6 扩展（sys_flag 置 BORNHOST_V6_FLAG 时有效）。
    pub born_host_v6: Option<SocketAddrV6>,
    /// V6 扩展（sys_flag 置 STOREHOSTADDRESS_V6_FLAG 时有效）。
    pub store_host_v6: Option<SocketAddrV6>,
}

impl DecodedMessage {
    /// 取 born 通用地址（V6 优先）。
    pub fn born_socket_addr(&self) -> SocketAddr {
        if (self.sys_flag & message_sys_flag::BORNHOST_V6_FLAG) != 0 {
            if let Some(v6) = self.born_host_v6 {
                return SocketAddr::V6(v6);
            }
        }
        SocketAddr::V4(self.born_host)
    }
    /// 取 store 通用地址（V6 优先）。
    pub fn store_socket_addr(&self) -> SocketAddr {
        if (self.sys_flag & message_sys_flag::STOREHOSTADDRESS_V6_FLAG) != 0 {
            if let Some(v6) = self.store_host_v6 {
                return SocketAddr::V6(v6);
            }
        }
        SocketAddr::V4(self.store_host)
    }
}

// ---------------------------------------------------------------------------
// 属性编解码 —— Java 版格式: "key1\u0001value1\u0002key2\u0001value2"
// ---------------------------------------------------------------------------

pub const PROPERTY_NAME_VALUE_SEPARATOR: char = '\u{0001}';
pub const PROPERTY_SEPARATOR: char = '\u{0002}';

/// Java: `MessageDecoder#messageProperties2String`（MessageDecoder.java:411-447）——
/// 每对拼 `k\u{1}v\u{2}`，末尾 `deleteCharAt(sb.length()-1)` 去掉
/// 最后一个 PROPERTY_SEPARATOR（对齐字节级格式：属性串不以 `\u{2}` 结尾）。
/// Java 跳过 null 值（419-421/434-436）；Rust `String` 无 null，
/// 此处 `encode_properties` 无需跳过（与 Java 非 null 路径字节一致），
/// 含 null（`Option::None`）语义见 `message_properties_to_string`。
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

/// Java: `MessageDecoder#messageProperties2String` 的 null 语义完整版
/// （MessageDecoder.java:411-447）——跳过 `None` 值（对齐 Java `value == null` continue）。
pub fn message_properties_to_string(properties: &HashMap<String, Option<String>>) -> String {
    let mut s = String::new();
    for (k, v) in properties {
        let v = match v {
            Some(v) => v,
            None => continue,
        };
        s.push_str(k);
        s.push(PROPERTY_NAME_VALUE_SEPARATOR);
        s.push_str(v);
        s.push(PROPERTY_SEPARATOR);
    }
    if !s.is_empty() {
        s.pop();
    }
    s
}

/// Java: `MessageDecoder#string2messageProperties`（MessageDecoder.java:449-472）——
/// 逐条扫描：条目 UTF-16 长度 <3 丢弃（`newIndex-index>=3`），
/// key 为空（`kvSep==index`）或 value 为空（`kvSep>=newIndex-1`）丢弃。
pub fn decode_properties(bytes: &[u8]) -> HashMap<String, String> {
    let s = String::from_utf8_lossy(bytes);
    let mut map = HashMap::new();
    for entry in s.split(PROPERTY_SEPARATOR) {
        // Java 459：条目长度（UTF-16 计）<3 直接丢弃
        if entry.encode_utf16().count() < 3 {
            continue;
        }
        let Some(sep) = entry.find(PROPERTY_NAME_VALUE_SEPARATOR) else {
            continue;
        };
        let (k, v_with_sep) = entry.split_at(sep);
        let v = &v_with_sep[PROPERTY_NAME_VALUE_SEPARATOR.len_utf8()..];
        // Java 461：key 非空且 value 非空
        if k.is_empty() || v.is_empty() {
            continue;
        }
        map.insert(k.to_string(), v.to_string());
    }
    map
}

// ---------------------------------------------------------------------------
// V6 变长辅助 —— 对齐 MessageDecoder.java:110-111/164-165/318-333
// ---------------------------------------------------------------------------

/// Java: `(sysFlag & BORNHOST_V6_FLAG)==0 ? 8 : 20`（MessageDecoder.java:110/164/318）
pub fn bornhost_length(sys_flag: i32) -> usize {
    if (sys_flag & message_sys_flag::BORNHOST_V6_FLAG) == 0 {
        8
    } else {
        20
    }
}

/// Java: `(sysFlag & STOREHOSTADDRESS_V6_FLAG)==0 ? 8 : 20`（MessageDecoder.java:111/165/329）
pub fn storehost_length(sys_flag: i32) -> usize {
    if (sys_flag & message_sys_flag::STOREHOSTADDRESS_V6_FLAG) == 0 {
        8
    } else {
        20
    }
}

fn is_v6_born(sys_flag: i32) -> bool {
    (sys_flag & message_sys_flag::BORNHOST_V6_FLAG) != 0
}

fn is_v6_store(sys_flag: i32) -> bool {
    (sys_flag & message_sys_flag::STOREHOSTADDRESS_V6_FLAG) != 0
}

fn put_born_host(buf: &mut Vec<u8>, ext: &MessageExt) {
    if is_v6_born(ext.sys_flag) {
        if let Some(v6) = &ext.born_host_v6 {
            buf.extend_from_slice(&v6.ip().octets());
            buf.extend_from_slice(&(v6.port() as i32).to_be_bytes());
        } else {
            // 兼容回落：调用方置位却未给 v6，用 V4 映射（::ffff:a.b.c.d）保持 20 字节线格式
            let mapped = ext.born_host.ip().to_ipv6_mapped();
            buf.extend_from_slice(&mapped.octets());
            buf.extend_from_slice(&(ext.born_host.port() as i32).to_be_bytes());
        }
    } else {
        put_sockaddr(buf, &ext.born_host);
    }
}

fn put_store_host(buf: &mut Vec<u8>, ext: &MessageExt) {
    if is_v6_store(ext.sys_flag) {
        if let Some(v6) = &ext.store_host_v6 {
            buf.extend_from_slice(&v6.ip().octets());
            buf.extend_from_slice(&(v6.port() as i32).to_be_bytes());
        } else {
            let mapped = ext.store_host.ip().to_ipv6_mapped();
            buf.extend_from_slice(&mapped.octets());
            buf.extend_from_slice(&(ext.store_host.port() as i32).to_be_bytes());
        }
    } else {
        put_sockaddr(buf, &ext.store_host);
    }
}

/// 解析变长 host：V4 返回 (v4, None)，V6 返回 (占位 v4, Some(v6))。
/// 占位 v4 为 0.0.0.0:0，保证旧链路（只读 born_host/store_host）仍编译通过；
/// 新链路请读 `*_v6` 字段或 `*_socket_addr()`。偏差见上报。
fn parse_host(
    bytes: &[u8],
    offset: usize,
    is_v6: bool,
) -> Result<(SocketAddrV4, Option<SocketAddrV6>), String> {
    if is_v6 {
        if offset + 20 > bytes.len() {
            return Err("host 越界（V6 需 20 字节）".to_string());
        }
        let mut o = [0u8; 16];
        o.copy_from_slice(&bytes[offset..offset + 16]);
        let ip = Ipv6Addr::from(o);
        let port = i32::from_be_bytes(bytes[offset + 16..offset + 20].try_into().unwrap()) as u16;
        let v6 = SocketAddrV6::new(ip, port, 0, 0);
        let placeholder = SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), 0);
        Ok((placeholder, Some(v6)))
    } else {
        if offset + 8 > bytes.len() {
            return Err("host 越界（V4 需 8 字节）".to_string());
        }
        let v4 = get_sockaddr(bytes, offset);
        Ok((v4, None))
    }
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

/// 通用地址的 `ip:port` 文本（V4 保持旧格式，V6 用 `[...]:port` 以区分）。
/// 仅用于 UNIQ_KEY 拼装（非线格式），V6 分支新增。
fn hex_socket_addr(addr: &SocketAddr) -> String {
    match addr {
        SocketAddr::V4(v4) => hex(v4),
        SocketAddr::V6(v6) => format!("[{}]:{}", v6.ip(), v6.port()),
    }
}

/// Java: `UtilAll#bytes2string` —— 大写 hex（`HEX_ARRAY="0123456789ABCDEF"`，MessageDecoder.java:70）。
fn bytes_to_hex_upper(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0F) as usize] as char);
    }
    s
}

/// Java: `UtilAll#string2bytes` —— hex 解码（大小写均可，MessageDecoder.java:89/96 用）。
fn hex_to_bytes(s: &str) -> Result<Vec<u8>, String> {
    if s.len() % 2 != 0 {
        return Err(format!("hex 长度须为偶数：{}", s.len()));
    }
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len() / 2);
    let val = |c: u8| -> Result<u8, String> {
        match c {
            b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            b'A'..=b'F' => Ok(c - b'A' + 10),
            _ => Err(format!("非法 hex 字符：{}", c as char)),
        }
    };
    let mut i = 0;
    while i < b.len() {
        let hi = val(b[i])?;
        let lo = val(b[i + 1])?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Ok(out)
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

    /// Java: MessageConst 新增键与原文值一致（MessageConst.java:22-56）
    #[test]
    fn message_const_new_keys_match_java() {
        use super::message_const::*;
        assert_eq!(PROPERTY_RETRY_TOPIC, "RETRY_TOPIC");
        assert_eq!(PROPERTY_MIN_OFFSET, "MIN_OFFSET");
        assert_eq!(PROPERTY_MAX_OFFSET, "MAX_OFFSET");
        assert_eq!(PROPERTY_BUYER_ID, "BUYER_ID");
        assert_eq!(PROPERTY_ORIGIN_MESSAGE_ID, "ORIGIN_MESSAGE_ID");
        assert_eq!(PROPERTY_TRANSFER_FLAG, "TRANSFER_FLAG");
        assert_eq!(PROPERTY_CORRECTION_FLAG, "CORRECTION_FLAG");
        assert_eq!(PROPERTY_MQ2_FLAG, "MQ2_FLAG");
        assert_eq!(PROPERTY_MSG_REGION, "MSG_REGION");
        assert_eq!(PROPERTY_TRACE_SWITCH, "TRACE_ON");
        assert_eq!(PROPERTY_INSTANCE_ID, "INSTANCE_ID");
        assert_eq!(PROPERTY_CORRELATION_ID, "CORRELATION_ID");
        assert_eq!(PROPERTY_MESSAGE_REPLY_TO_CLIENT, "REPLY_TO_CLIENT");
        assert_eq!(PROPERTY_MESSAGE_TTL, "TTL");
        assert_eq!(PROPERTY_REPLY_MESSAGE_ARRIVE_TIME, "ARRIVE_TIME");
        assert_eq!(PROPERTY_PUSH_REPLY_TIME, "PUSH_REPLY_TIME");
        assert_eq!(PROPERTY_CLUSTER, "CLUSTER");
        assert_eq!(PROPERTY_MESSAGE_TYPE, "MSG_TYPE");
        assert_eq!(KEY_SEPARATOR, " ");
    }

    /// Java: UNIQ_CLIENT_MESSAGE_ID_KEYIDX 实为 UNIQ_KEY 别名（MessageConst.java:41）
    #[test]
    fn uniq_client_keyidx_is_alias_of_uniq_key() {
        use super::message_const::*;
        assert_eq!(PROPERTY_UNIQ_KEY, "UNIQ_KEY");
        assert_eq!(PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, PROPERTY_UNIQ_KEY);
    }

    /// Java: STRING_HASH_SET 成员与原文 static 块一致（MessageConst.java:58-91）
    #[test]
    fn string_hash_set_matches_java() {
        use super::message_const::*;
        let set = string_hash_set();
        // 原文 static 块共 30 项
        assert_eq!(set.len(), 30);
        for k in [
            "TRACE_ON",
            "MSG_REGION",
            "KEYS",
            "TAGS",
            "WAIT",
            "DELAY",
            "RETRY_TOPIC",
            "REAL_TOPIC",
            "REAL_QID",
            "TRAN_MSG",
            "PGROUP",
            "MIN_OFFSET",
            "MAX_OFFSET",
            "BUYER_ID",
            "ORIGIN_MESSAGE_ID",
            "TRANSFER_FLAG",
            "CORRECTION_FLAG",
            "MQ2_FLAG",
            "RECONSUME_TIME",
            "UNIQ_KEY",
            "MAX_RECONSUME_TIMES",
            "CONSUME_START_TIME",
            "INSTANCE_ID",
            "CORRELATION_ID",
            "REPLY_TO_CLIENT",
            "TTL",
            "ARRIVE_TIME",
            "PUSH_REPLY_TIME",
            "CLUSTER",
            "MSG_TYPE",
        ] {
            assert!(set.contains(k), "集合缺 {}", k);
        }
        // 原文未加入的三项同样不在集合内
        assert!(!set.contains("TRAN_PREPARED_QUEUE_OFFSET"));
        assert!(!set.contains("TRANSACTION_CHECK_TIMES"));
        assert!(!set.contains("CHECK_IMMUNITY_TIME_IN_SECONDS"));
    }

    #[test]
    fn uniq_key_is_serialized_in_properties() {        // Java: UNIQ_KEY 由 producer 在发送前注入属性 → encode 的字节里必须包含它。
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

    // ---- A5 新增黄金字节单测（对齐 MessageDecoder.java:62-84/108-167/266-379/474-563 与 MessageSysFlag.java:20-39） ----

    #[test]
    fn magic_codes_match_java_dual_magic() {
        // Java: MESSAGE_MAGIC_CODE=-626843481（MessageDecoder.java:41），BLANK=-875286124
        assert_eq!(MESSAGE_MAGIC_CODE, -626843481);
        assert_eq!(MESSAGE_MAGIC_CODE, 0xDAA320A7u32 as i32);
        assert_eq!(BLANK_MAGIC_CODE, -875286124);
        assert_eq!(BLANK_MAGIC_CODE, 0xCBD43194u32 as i32);
        // 编码首 8 字节黄金：TOTALSIZE 大端 + MAGIC 大端
        let inner = sample_inner();
        let bytes = MessageDecoder::encode(&inner);
        assert_eq!(&bytes[4..8], &MESSAGE_MAGIC_CODE.to_be_bytes());
    }

    #[test]
    fn sysflag_constants_and_clear_compressed() {
        use super::message_sys_flag as sysflag;
        // Java MessageSysFlag.java:20/21/26/27/37-39
        assert_eq!(sysflag::COMPRESSED_FLAG, 0x1);
        assert_eq!(sysflag::MULTI_TAGS_FLAG, 0x1 << 1);
        assert_eq!(sysflag::BORNHOST_V6_FLAG, 0x1 << 4);
        assert_eq!(sysflag::STOREHOSTADDRESS_V6_FLAG, 0x1 << 5);
        assert_eq!(sysflag::clear_compressed_flag(0x1 | 0x4), 0x4);
        assert_eq!(sysflag::clear_compressed_flag(0x0), 0x0);
        assert_eq!(
            sysflag::clear_compressed_flag(
                sysflag::TRANSACTION_PREPARED_TYPE | sysflag::COMPRESSED_FLAG
            ),
            sysflag::TRANSACTION_PREPARED_TYPE
        );
    }

    #[test]
    fn v6_encode_decode_roundtrip_golden() {
        use super::message_sys_flag as sysflag;
        // 双 V6 黄金：born/store 均为 16B IP + 4B port，共 20+20；头 108 字节
        let born_v6 = SocketAddrV6::new(
            Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 1),
            10911,
            0,
            0,
        );
        let store_v6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 10911, 0, 0);
        let v4b = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("TopicV6", b"v6-body".to_vec(), v4b);
        ext.set_born_socket_addr(SocketAddr::V6(born_v6));
        ext.set_store_socket_addr(SocketAddr::V6(store_v6));
        ext.queue_id = 1;
        ext.queue_offset = 7;
        ext.commit_log_offset = 999;
        ext.born_timestamp = 1_700_000_000_000;
        ext.store_timestamp = 1_700_000_000_001;
        ext.message.set_property("UNIQ_KEY", "V6FIXED");
        let inner = MessageExtBrokerInner::from_ext(ext);
        let bytes = MessageDecoder::encode(&inner);
        assert_eq!(bornhost_length(inner.message_ext.sys_flag), 20);
        assert_eq!(storehost_length(inner.message_ext.sys_flag), 20);
        // 黄金字节：SYSFLAG 在 36 处含双 V6 位（0x10|0x20=0x30）
        let sys = get_i32(&bytes, 36);
        assert_eq!(
            sys & (sysflag::BORNHOST_V6_FLAG | sysflag::STOREHOSTADDRESS_V6_FLAG),
            0x30
        );
        // BORNHOST 20 字节在 48 起：前 16 为 2001:0db8::1，后 4 为 port 大端
        assert_eq!(&bytes[48..64], &born_v6.ip().octets());
        assert_eq!(&bytes[64..68], &(10911i32).to_be_bytes());
        // STORETIMESTAMP 紧随其后（68 起 8 字节）
        assert_eq!(get_i64(&bytes, 68), 1_700_000_000_001);
        // STOREHOST 在 76 起 20 字节：::1 + port
        assert_eq!(&bytes[76..92], &Ipv6Addr::LOCALHOST.octets());
        assert_eq!(&bytes[92..96], &(10911i32).to_be_bytes());
        // 解码回环
        let dm = MessageDecoder::decode(&bytes).expect("v6 decode failed");
        assert_eq!(dm.born_host_v6, Some(born_v6));
        assert_eq!(dm.store_host_v6, Some(store_v6));
        assert_eq!(dm.born_socket_addr(), SocketAddr::V6(born_v6));
        assert_eq!(dm.store_socket_addr(), SocketAddr::V6(store_v6));
        assert_eq!(dm.topic, "TopicV6");
        assert_eq!(dm.body, b"v6-body");
        // V4 占位语义（兼容旧链路）
        assert_eq!(
            dm.born_host,
            SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), 0)
        );
    }

    #[test]
    fn create_decode_message_id_golden_v4_v6() {
        // V4 黄金：127.0.0.1:10911 + 12345 → 7F00000100002A9F0000000000003039
        let v4 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911));
        let id_v4 = MessageDecoder::create_message_id(&v4, 12345);
        assert_eq!(id_v4, "7F00000100002A9F0000000000003039");
        assert_eq!(id_v4.len(), 32);
        assert!(id_v4.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_lowercase()));
        let back_v4 = MessageDecoder::decode_message_id(&id_v4).expect("decode v4");
        assert_eq!(back_v4.address, v4);
        assert_eq!(back_v4.offset, 12345);
        assert_eq!(create_message_id(&v4, 12345), id_v4);
        // V6 黄金：[::1]:10911 + 12345
        let v6 = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 10911, 0, 0));
        let id_v6 = MessageDecoder::create_message_id(&v6, 12345);
        assert_eq!(id_v6.len(), 56);
        assert_eq!(
            id_v6,
            "0000000000000000000000000000000100002A9F0000000000003039"
        );
        let back_v6 = MessageDecoder::decode_message_id(&id_v6).expect("decode v6");
        assert_eq!(back_v6.address, v6);
        assert_eq!(back_v6.offset, 12345);
        assert!(MessageDecoder::decode_message_id("ABC").is_err());
    }

    #[test]
    fn properties_edge_null_short_empty() {
        // null 跳过（Java 419-421）：None 不进串
        let mut opt = HashMap::new();
        opt.insert("K1".to_string(), Some("V1".to_string()));
        opt.insert("KNULL".to_string(), None);
        let s = message_properties_to_string(&opt);
        assert!(s.contains("K1"));
        assert!(!s.contains("KNULL"));
        assert!(!s.ends_with(PROPERTY_SEPARATOR));
        // 短条目与空值丢弃（Java 459/461）
        let raw = format!(
            "TAGS{}TagA{}AB{}K{}{}{}V{}OK{}V",
            PROPERTY_NAME_VALUE_SEPARATOR,
            PROPERTY_SEPARATOR,
            PROPERTY_SEPARATOR,
            PROPERTY_NAME_VALUE_SEPARATOR,
            PROPERTY_SEPARATOR,
            PROPERTY_NAME_VALUE_SEPARATOR,
            PROPERTY_SEPARATOR,
            PROPERTY_NAME_VALUE_SEPARATOR,
        );
        let m = decode_properties(raw.as_bytes());
        assert_eq!(m.len(), 2);
        assert_eq!(m.get("TAGS").map(|s| s.as_str()), Some("TagA"));
        assert_eq!(m.get("OK").map(|s| s.as_str()), Some("V"));
        assert!(!m.contains_key("AB"));
        assert!(!m.contains_key("K"));
    }

    #[test]
    fn compress_flag_only_bit_counts_and_std_only_error() {
        use super::message_sys_flag as sysflag;
        // needCompress 置位语义（Java 167）：false 时即使有压缩位也不压缩，直接写原文
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("T", b"plain-body".to_vec(), born);
        ext.sys_flag |= sysflag::COMPRESSED_FLAG;
        ext.message.set_property("UNIQ_KEY", "C1");
        let inner = MessageExtBrokerInner::from_ext(ext);
        let ok_bytes = MessageDecoder::encode_with_compress(&inner, false).expect("no-compress ok");
        let dm_opt = MessageDecoder::decode_with_flags(&ok_bytes, true, false).expect("no-decompress ok");
        let dm = dm_opt.expect("decode ok");
        assert_eq!(dm.body, b"plain-body");
        // needCompress=true + 压缩位 → 显式 std-only 错误
        let err = MessageDecoder::encode_with_compress(&inner, true).unwrap_err();
        assert!(err.contains("std-only 无 zip"), "需明确报错，实际：{}", err);
        // deCompress=true + 压缩位 → 显式错误，而非静默透传
        let derr = MessageDecoder::decode_with_flags(&ok_bytes, true, true).unwrap_err();
        assert!(derr.contains("std-only 无 zip"), "需明确报错，实际：{}", derr);
        // 旧 decode（deCompress=true）遇到压缩位返回 None（不静默透传原文）
        assert!(MessageDecoder::decode(&ok_bytes).is_none());
        // readBody=false 仍能定位 topic/props（body 置空）
        let born2 = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext2 = MessageExt::new("T2", b"body2".to_vec(), born2);
        ext2.message.set_property("UNIQ_KEY", "C2");
        let inner2 = MessageExtBrokerInner::from_ext(ext2);
        let b2 = MessageDecoder::encode(&inner2);
        let skipped = MessageDecoder::decode_with_flags(&b2, false, true)
            .expect("skip ok")
            .expect("decode ok");
        assert!(skipped.body.is_empty());
        assert_eq!(skipped.topic, "T2");
    }
}
