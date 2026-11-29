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

use super::zip;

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
    /// Rust 侧别名（Java 原文仅 `MessageConst#PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX="UNIQ_KEY"`，
    /// MessageConst.java:41；本别名供 broker/store/client 现有调用沿用）
    pub const PROPERTY_UNIQ_KEY: &str = "UNIQ_KEY";
    pub const PROPERTY_MAX_RECONSUME_TIMES: &str = "MAX_RECONSUME_TIMES";
    pub const PROPERTY_CONSUME_START_TIMESTAMP: &str = "CONSUME_START_TIME";
    pub const PROPERTY_TRANSACTION_PREPARED: &str = "TRAN_MSG";
    pub const PROPERTY_PRODUCER_GROUP: &str = "PGROUP";
    pub const PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS: &str = "CHECK_IMMUNITY_TIME_IN_SECONDS";
    pub const PROPERTY_DELAY_TIME_LEVEL: &str = "DELAY";
    pub const PROPERTY_RECONSUME_TIME: &str = "RECONSUME_TIME";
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
// MessageType —— 对齐 org.apache.rocketmq.common.message.MessageType
// (tag 42df791, `common/.../common/message/MessageType.java:1-40`，
// 枚举体约 29-34 行：Normal_Msg / Trans_Msg_Half / Trans_msg_Commit / Delay_Msg)
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.common.message.MessageType`（见上行号）。
///
/// - `SendMessageContext#setMsgType`（`client/hook/SendMessageContext.java:51-55`）
///   缺省 `Normal_Msg`；半消息/延迟由发送核按属性改写（见 `client::hook` 注记）；
/// - `TraceBean#setMsgType` 由发送/结束事务 trace 钩子填写，`TraceDataEncoder`
///   按 `ordinal()` 编解码（见 `client::trace`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MessageType {
    /// Java: `Normal_Msg`（`MessageType.java:30`）
    #[default]
    NormalMsg,
    /// Java: `Trans_Msg_Half`（`MessageType.java:31`）
    TransMsgHalf,
    /// Java: `Trans_msg_Commit`（`MessageType.java:32`，原文大小写如此）
    TransMsgCommit,
    /// Java: `Delay_Msg`（`MessageType.java:33`）
    DelayMsg,
}

impl MessageType {
    /// Java: `MessageType.values()[i]`（`TraceDataEncoder.java` 编解码用下标）。
    pub fn ordinal(self) -> usize {
        match self {
            MessageType::NormalMsg => 0,
            MessageType::TransMsgHalf => 1,
            MessageType::TransMsgCommit => 2,
            MessageType::DelayMsg => 3,
        }
    }

    /// Java: `MessageType.values()[Integer.parseInt(line[11])]`
    /// （`TraceDataEncoder.java:decoder` Pub/EndTransaction 分支）。
    /// 越界返回 `None`（Java 抛 `ArrayIndexOutOfBoundsException`；
    /// 此处解码侧跳过该记录，见 `client::trace` 偏差注记）。
    pub fn from_ordinal(i: usize) -> Option<Self> {
        match i {
            0 => Some(MessageType::NormalMsg),
            1 => Some(MessageType::TransMsgHalf),
            2 => Some(MessageType::TransMsgCommit),
            3 => Some(MessageType::DelayMsg),
            _ => None,
        }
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
    /// Java: `Message#transactionId`（Message.java:32,203-209）——内存字段，
    /// 从不参与任何线格式序列化（`MessageDecoder#encodeMessage` 亦不写它）。
    pub transaction_id: Option<String>,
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
            transaction_id: None,
        }
    }

    /// Java: `Message#putProperty`（Message.java:69-75，包内可见；Rust 侧取 `pub` 以便
    /// 同仓 producer/store 链路复用，语义同为无校验直写）。
    pub fn put_property(&mut self, name: &str, value: &str) {
        self.properties.insert(name.to_string(), value.to_string());
    }

    /// Java: `Message#clearProperty`（Message.java:77-81）。
    pub fn clear_property(&mut self, name: &str) {
        self.properties.remove(name);
    }

    /// Java: `Message#putUserProperty`（Message.java:83-97）——拒绝系统保留键
    /// （`MessageConst#STRING_HASH_SET`，对齐 `RuntimeException` 面）与空名/空值
    /// （对齐 `IllegalArgumentException` 面）；Rust 侧以 `Err(String)` 表达两类抛错。
    pub fn put_user_property(&mut self, name: &str, value: &str) -> Result<(), String> {
        if message_const::string_hash_set().contains(name) {
            return Err(format!(
                "The Property<{}> is used by system, input another please（Message.java:85-86）",
                name
            ));
        }
        if name.trim().is_empty() || value.trim().is_empty() {
            return Err(
                "The name or value of property can not be null or blank string!（Message.java:89-92）"
                    .to_string(),
            );
        }
        self.put_property(name, value);
        Ok(())
    }

    /// Java: `Message#getUserProperty`（Message.java:99-101）。
    pub fn get_user_property(&self, name: &str) -> Option<&String> {
        self.properties.get(name)
    }

    /// Java: `Message#getProperty`（Message.java:103-109，读不到返回 null；
    /// Rust 侧为 `None`；Java 的懒初始化空 map 此处自然等价）。
    pub fn get_property(&self, name: &str) -> Option<&String> {
        self.properties.get(name)
    }

    /// Java: `Message#getTags`（Message.java:119-121）。
    pub fn get_tags(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_TAGS)
    }

    /// Java: `Message#setTags`（Message.java:123-125）。
    pub fn set_tags(&mut self, tags: &str) {
        self.put_property(message_const::PROPERTY_TAGS, tags);
    }

    /// Java: `Message#getKeys`（Message.java:127-129 的 `getProperty(KEYS)` 读面）。
    pub fn get_keys(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_KEYS)
    }

    /// Java: `Message#setKeys(String)`（Message.java:65-67）。
    pub fn set_keys(&mut self, keys: &str) {
        self.put_property(message_const::PROPERTY_KEYS, keys);
    }

    /// Java: `Message#setKeys(Collection<String>)`（Message.java:131-139）——
    /// `KEY_SEPARATOR`（单空格）连接后整体 `trim`（首尾空白与末尾多余分隔符同除）。
    pub fn set_keys_collection<I, S>(&mut self, keys: I)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let joined = keys
            .into_iter()
            .map(|k| k.as_ref().to_string())
            .collect::<Vec<_>>()
            .join(message_const::KEY_SEPARATOR);
        self.set_keys(joined.trim());
    }

    /// Java: `Message#getBuyerId`（Message.java:195-197）。
    pub fn get_buyer_id(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_BUYER_ID)
    }

    /// Java: `Message#setBuyerId`（Message.java:199-201）。
    pub fn set_buyer_id(&mut self, buyer_id: &str) {
        self.put_property(message_const::PROPERTY_BUYER_ID, buyer_id);
    }

    /// Java: `Message#setInstanceId`（Message.java:167-169）。
    pub fn set_instance_id(&mut self, instance_id: &str) {
        self.put_property(message_const::PROPERTY_INSTANCE_ID, instance_id);
    }

    /// Java: `Message#isWaitStoreMsgOK`（Message.java:154-161）——缺属性默认为 true；
    /// `Boolean#parseBoolean` 仅 `"true"`（大小写不敏感）为 true。
    pub fn is_wait_store_msg_ok(&self) -> bool {
        match self.properties.get(message_const::PROPERTY_WAIT_STORE_MSG_OK) {
            None => true,
            Some(v) => v.eq_ignore_ascii_case("true"),
        }
    }

    /// Java: `Message#setWaitStoreMsgOK`（Message.java:163-165）。
    pub fn set_wait_store_msg_ok(&mut self, wait: bool) {
        self.put_property(
            message_const::PROPERTY_WAIT_STORE_MSG_OK,
            if wait { "true" } else { "false" },
        );
    }

    /// Java: `Message#getTransactionId`（Message.java:203-205）。
    pub fn get_transaction_id(&self) -> Option<&String> {
        self.transaction_id.as_ref()
    }

    /// Java: `Message#setTransactionId`（Message.java:207-209）。
    pub fn set_transaction_id(&mut self, transaction_id: String) {
        self.transaction_id = Some(transaction_id);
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

    /// Java: `Message#setProperties`（Message.java:191-193，包内可见；
    /// Rust 侧取 `pub`，整体替换属性表）。
    /// 偏差上报：Java 直接引用赋值（`this.properties = properties`，与调用方
    /// 共享同一 map）；Rust 按值接收并整体替换，无别名语义。
    pub fn set_properties(&mut self, properties: HashMap<String, String>) {
        self.properties = properties;
    }

    /// Java: `MessageAccessor#setTransferFlag`（MessageAccessor.java:32-34）。
    pub fn set_transfer_flag(&mut self, unit: &str) {
        self.put_property(message_const::PROPERTY_TRANSFER_FLAG, unit);
    }

    /// Java: `MessageAccessor#getTransferFlag`（MessageAccessor.java:40-42）。
    pub fn get_transfer_flag(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_TRANSFER_FLAG)
    }

    /// Java: `MessageAccessor#setCorrectionFlag`（MessageAccessor.java:44-46）。
    pub fn set_correction_flag(&mut self, unit: &str) {
        self.put_property(message_const::PROPERTY_CORRECTION_FLAG, unit);
    }

    /// Java: `MessageAccessor#getCorrectionFlag`（MessageAccessor.java:48-50）。
    pub fn get_correction_flag(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_CORRECTION_FLAG)
    }

    /// Java: `MessageAccessor#setOriginMessageId`（MessageAccessor.java:52-54）。
    pub fn set_origin_message_id(&mut self, origin_message_id: &str) {
        self.put_property(
            message_const::PROPERTY_ORIGIN_MESSAGE_ID,
            origin_message_id,
        );
    }

    /// Java: `MessageAccessor#getOriginMessageId`（MessageAccessor.java:56-58）。
    pub fn get_origin_message_id(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_ORIGIN_MESSAGE_ID)
    }

    /// Java: `MessageAccessor#setMQ2Flag`（MessageAccessor.java:60-62）。
    pub fn set_mq2_flag(&mut self, flag: &str) {
        self.put_property(message_const::PROPERTY_MQ2_FLAG, flag);
    }

    /// Java: `MessageAccessor#getMQ2Flag`（MessageAccessor.java:64-66）。
    pub fn get_mq2_flag(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_MQ2_FLAG)
    }

    /// Java: `MessageAccessor#setReconsumeTime`（MessageAccessor.java:68-70）。
    pub fn set_reconsume_time(&mut self, reconsume_times: &str) {
        self.put_property(message_const::PROPERTY_RECONSUME_TIME, reconsume_times);
    }

    /// Java: `MessageAccessor#getReconsumeTime`（MessageAccessor.java:72-74）。
    pub fn get_reconsume_time(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_RECONSUME_TIME)
    }

    /// Java: `MessageAccessor#setMaxReconsumeTimes`（MessageAccessor.java:76-78）。
    pub fn set_max_reconsume_times(&mut self, max_reconsume_times: &str) {
        self.put_property(
            message_const::PROPERTY_MAX_RECONSUME_TIMES,
            max_reconsume_times,
        );
    }

    /// Java: `MessageAccessor#getMaxReconsumeTimes`（MessageAccessor.java:80-82）。
    pub fn get_max_reconsume_times(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_MAX_RECONSUME_TIMES)
    }

    /// Java: `MessageAccessor#setConsumeStartTimeStamp`（MessageAccessor.java:84-86）。
    pub fn set_consume_start_timestamp(&mut self, timestamp: &str) {
        self.put_property(
            message_const::PROPERTY_CONSUME_START_TIMESTAMP,
            timestamp,
        );
    }

    /// Java: `MessageAccessor#getConsumeStartTimeStamp`（MessageAccessor.java:88-90）。
    pub fn get_consume_start_timestamp(&self) -> Option<&String> {
        self.get_property(message_const::PROPERTY_CONSUME_START_TIMESTAMP)
    }

    /// Java: `MessageAccessor#cloneMessage`（MessageAccessor.java:92-97）——
    /// `new Message(topic, body)` + `setFlag` + `setProperties`。
    /// 偏差上报：Java `setProperties` 为引用赋值（新旧消息共享同一 map）；
    /// 此处克隆属性表，无别名；`transactionId` 内存字段按原文不复制
    /// （新 `Message#transactionId` 为 `None`）。
    pub fn clone_message(&self) -> Message {
        Message {
            topic: self.topic.clone(),
            properties: self.properties.clone(),
            body: self.body.clone(),
            flag: self.flag,
            transaction_id: None,
        }
    }
}

// ---------------------------------------------------------------------------
// MessageExt —— 对齐 org.apache.rocketmq.common.message.MessageExt
// ---------------------------------------------------------------------------

/// Message 的存储层扩展：消息进入 Broker 后填充的字段。
#[derive(Debug, Clone, PartialEq)]
pub struct MessageExt {
    pub message: Message,
    /// Java: `MessageExt#brokerName`（MessageExt.java:30）——线外字段，
    /// 从不参与 CommitLog 编解码（decode 置 `None`，由路由层回填）。
    pub broker_name: Option<String>,
    /// Broker 分配的队列编号
    pub queue_id: i32,
    /// Java: `MessageExt#storeSize`（MessageExt.java:34,224-230）——CommitLog 记录总长；
    /// `encode` 在 `>0` 时复用为 TOTALSIZE 与缓冲大小（MessageDecoder.java:171-175），
    /// `decode` 回填实测总长（MessageDecoder.java:283-284）。
    pub store_size: i32,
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
    /// Java: `MessageExt#msgId`（MessageExt.java:43,180-186）——decode 时由
    /// storeHost + commitLogOffset 拼出（MessageDecoder.java:377-380）。
    pub msg_id: String,
    /// Java: `MessageExt#bodyCRC`（MessageExt.java:45,200-206）——encode 原样写出
    /// （MessageDecoder.java:203-204），由存储链路按原文设置
    /// （`CommitLog#putMessage` 调 `UtilAll#crc32(msg.getBody())`，CommitLog.java:594）。
    pub body_crc: i32,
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
            broker_name: None,
            queue_id: 0,
            store_size: 0,
            queue_offset: 0,
            commit_log_offset: 0,
            sys_flag: 0,
            born_timestamp: now_millis(),
            born_host,
            store_timestamp: 0,
            store_host: born_host,
            msg_id: String::new(),
            body_crc: 0,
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

    /// Java: `MessageExt#setBornHostV6Flag`（MessageExt.java:198）。
    pub fn set_born_host_v6_flag(&mut self) {
        self.sys_flag |= message_sys_flag::BORNHOST_V6_FLAG;
    }

    /// Java: `MessageExt#setStoreHostAddressV6Flag`（MessageExt.java:196）。
    pub fn set_store_host_address_v6_flag(&mut self) {
        self.sys_flag |= message_sys_flag::STOREHOSTADDRESS_V6_FLAG;
    }

    /// Java: `MessageExt#getBrokerName`（MessageExt.java:112-114）。
    pub fn get_broker_name(&self) -> Option<&String> {
        self.broker_name.as_ref()
    }

    /// Java: `MessageExt#setBrokerName`（MessageExt.java:116-118）。
    pub fn set_broker_name(&mut self, broker_name: String) {
        self.broker_name = Some(broker_name);
    }

    /// Java: `MessageExt#getQueueId`（MessageExt.java:120-122）。
    pub fn get_queue_id(&self) -> i32 {
        self.queue_id
    }

    /// Java: `MessageExt#setQueueId`（MessageExt.java:124-126）。
    pub fn set_queue_id(&mut self, queue_id: i32) {
        self.queue_id = queue_id;
    }

    /// Java: `MessageExt#getQueueOffset`（对应 setQueueOffset，212-214 行区）。
    pub fn get_queue_offset(&self) -> i64 {
        self.queue_offset
    }

    /// Java: `MessageExt#setQueueOffset`（MessageExt.java:212-214）。
    pub fn set_queue_offset(&mut self, queue_offset: i64) {
        self.queue_offset = queue_offset;
    }

    /// Java: `MessageExt#getCommitLogOffset`（对应 setCommitLogOffset，220-222 行区）。
    pub fn get_commit_log_offset(&self) -> i64 {
        self.commit_log_offset
    }

    /// Java: `MessageExt#setCommitLogOffset`（MessageExt.java:220-222）。
    pub fn set_commit_log_offset(&mut self, commit_log_offset: i64) {
        self.commit_log_offset = commit_log_offset;
    }

    /// Java: `MessageExt#getStoreSize`（对应 setStoreSize，228-230 行区）。
    pub fn get_store_size(&self) -> i32 {
        self.store_size
    }

    /// Java: `MessageExt#setStoreSize`（MessageExt.java:228-230）。
    pub fn set_store_size(&mut self, store_size: i32) {
        self.store_size = store_size;
    }

    /// Java: `MessageExt#getSysFlag`（对应 setSysFlag，188-194 行区）。
    pub fn get_sys_flag(&self) -> i32 {
        self.sys_flag
    }

    /// Java: `MessageExt#setSysFlag`（MessageExt.java:192-194）。
    pub fn set_sys_flag(&mut self, sys_flag: i32) {
        self.sys_flag = sys_flag;
    }

    /// Java: `MessageExt#getBornTimestamp`（MessageExt.java:128-130）。
    pub fn get_born_timestamp(&self) -> i64 {
        self.born_timestamp
    }

    /// Java: `MessageExt#setBornTimestamp`（MessageExt.java:132-134）。
    pub fn set_born_timestamp(&mut self, born_timestamp: i64) {
        self.born_timestamp = born_timestamp;
    }

    /// Java: `MessageExt#getStoreTimestamp`（MessageExt.java:164-166）。
    pub fn get_store_timestamp(&self) -> i64 {
        self.store_timestamp
    }

    /// Java: `MessageExt#setStoreTimestamp`（MessageExt.java:168-170）。
    pub fn set_store_timestamp(&mut self, store_timestamp: i64) {
        self.store_timestamp = store_timestamp;
    }

    /// Java: `MessageExt#getMsgId`（MessageExt.java:180-182）。
    pub fn get_msg_id(&self) -> &str {
        &self.msg_id
    }

    /// Java: `MessageExt#setMsgId`（MessageExt.java:184-186）。
    pub fn set_msg_id(&mut self, msg_id: String) {
        self.msg_id = msg_id;
    }

    /// Java: `MessageExt#getBodyCRC`（MessageExt.java:200-202）。
    pub fn get_body_crc(&self) -> i32 {
        self.body_crc
    }

    /// Java: `MessageExt#setBodyCRC`（MessageExt.java:204-206）。
    pub fn set_body_crc(&mut self, body_crc: i32) {
        self.body_crc = body_crc;
    }

    /// Java: `MessageExt#getReconsumeTimes`（对应 setReconsumeTimes，236-238 行区）。
    pub fn get_reconsume_times(&self) -> i32 {
        self.reconsume_times
    }

    /// Java: `MessageExt#setReconsumeTimes`（MessageExt.java:236-238）。
    pub fn set_reconsume_times(&mut self, reconsume_times: i32) {
        self.reconsume_times = reconsume_times;
    }

    /// Java: `MessageExt#getPreparedTransactionOffset`
    /// （对应 setPreparedTransactionOffset，244-246 行区）。
    pub fn get_prepared_transaction_offset(&self) -> i64 {
        self.prepared_transaction_offset
    }

    /// Java: `MessageExt#setPreparedTransactionOffset`（MessageExt.java:244-246）。
    pub fn set_prepared_transaction_offset(&mut self, offset: i64) {
        self.prepared_transaction_offset = offset;
    }

    /// OMS 透出：`MessageAccessor#setConsumeStartTimeStamp` 经内层 `Message`
    /// 属性表直写（`LocalMessageCache.poll:110-111` 经 `getMessageExt` 可写引用
    /// 落键 `CONSUME_START_TIME`，此处为最小改动的显式透出）。
    pub fn set_consume_start_timestamp(&mut self, timestamp: &str) {
        self.message.set_consume_start_timestamp(timestamp);
    }

    /// OMS 透出：`MessageAccessor#getConsumeStartTimeStamp` 读内层 `Message` 属性表。
    pub fn get_consume_start_timestamp(&self) -> Option<&String> {
        self.message.get_consume_start_timestamp()
    }

    /// Java: `MessageExt#getBornHostString`（MessageExt.java:144-152）——    /// bornHost 的 IP 字面量（`InetAddress#getHostAddress`），null-safe 为空串。
    /// 偏差上报：`getBornHostNameString`（153-161 行，触发反向 DNS 解析主机名）
    /// std-only 无解析器，刻意不移植。
    pub fn get_born_host_string(&self) -> String {
        self.born_socket_addr().ip().to_string()
    }

    /// Java: `MessageExt#parseTopicFilterType`（MessageExt.java:63-69）——
    /// `MULTI_TAGS_FLAG` 置位为 MULTI_TAG，否则 SINGLE_TAG。
    /// 注：`TopicFilterType` 枚举原文在 `org.apache.rocketmq.common` 包
    /// （`TopicFilterType.java` 未收录于本地 ref，见上报），此处同包定义以补齐调用面。
    pub fn parse_topic_filter_type(sys_flag: i32) -> TopicFilterType {
        if (sys_flag & message_sys_flag::MULTI_TAGS_FLAG) == message_sys_flag::MULTI_TAGS_FLAG {
            TopicFilterType::MultiTag
        } else {
            TopicFilterType::SingleTag
        }
    }

    /// Java: `MessageExt#getBornHostBytes`（MessageExt.java:96-102）——V4 为 8 字节
    ///（IP 4 + port 4 大端），V6 为 20 字节（IP 16 + port 4 大端）。
    pub fn get_born_host_bytes(&self) -> Vec<u8> {
        socket_address_to_bytes(&self.born_socket_addr())
    }

    /// Java: `MessageExt#getStoreHostBytes`（MessageExt.java:104-110）。
    pub fn get_store_host_bytes(&self) -> Vec<u8> {
        socket_address_to_bytes(&self.store_socket_addr())
    }

    /// Java: `DefaultMQPushConsumerImpl#pullCallback` 的 PullResult 还原与
    /// `EndTransactionProcessor#checkTransactionState` 的半消息还原的同构抽取 ——
    /// 均是 `MessageDecoder#decode` 出 `DecodedMessage` 后逐字段回填 `MessageExt`；
    /// `transactionId` 为 `Message#setTransactionId` 内存字段，从不进 CommitLog，
    /// 此处恒为 `None`，由调用方回填；`brokerName` 同为线外字段，置 `None`。
    /// `storeSize/bodyCRC/msgId` 按 `MessageDecoder#decode`（266-384 行）回填，
    /// 使重编码与 `storeSize` 结转与 Java 一致。
    pub fn from_decoded(dm: &DecodedMessage) -> Self {
        let mut message = Message::new(&dm.topic, None, None, dm.body.clone());
        message.properties = dm.properties.clone();
        message.flag = dm.flag;
        let store_addr = dm.store_socket_addr();
        Self {
            message,
            broker_name: None,
            queue_id: dm.queue_id,
            store_size: dm.total_size as i32,
            queue_offset: dm.queue_offset,
            commit_log_offset: dm.physical_offset,
            sys_flag: dm.sys_flag,
            born_timestamp: dm.born_timestamp,
            born_host: dm.born_host,
            store_timestamp: dm.store_timestamp,
            store_host: dm.store_host,
            msg_id: MessageDecoder::create_message_id(&store_addr, dm.physical_offset),
            body_crc: dm.body_crc,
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
    pub fn from_ext(ext: MessageExt) -> Self {
        // Java: `MessageDecoder#encode(MessageExtBrokerInner)`（MessageDecoder.java:156-264）
        // 编码侧不伪造缺失的 UNIQ_KEY，只透传已有属性（MessageDecoder.java:246-252
        // 写 propertiesBytes 原样）；uniqID 由 producer 侧 `MessageClientIDSetter#createUniqID`
        // / `generateOffsetMsgId` 在发送前注入，broker 不补设（此前此处自动合成已删除）。
        // 解码只做透传，不补不改。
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
            .expect("encode_with_compress(needCompress=false) 不应失败")
    }

    /// Java: `MessageDecoder#encode(messageExt, needCompress)`（MessageDecoder.java:156-264）——
    /// `needCompress && (sysFlag & COMPRESSED_FLAG)==COMPRESSED_FLAG` 时用
    /// `UtilAll#compress(body, 5)`（`Deflater(5)`）压缩后写压缩体（167-169 行）；
    /// 否则写原文。BODYCRC 原样写 `messageExt.getBodyCRC()`（203-204 行，
    /// 由存储链路按原文预设，CommitLog.java:594）；`storeSize>0` 时复用为
    /// TOTALSIZE 与缓冲大小（171-175 行）。
    pub fn encode_with_compress(
        inner: &MessageExtBrokerInner,
        need_compress: bool,
    ) -> Result<Vec<u8>, String> {
        let ext = &inner.message_ext;
        // Java 167-169：双条件才压缩（`UtilAll#compress(body, 5)`）。
        let new_body: Vec<u8> = if need_compress
            && (ext.sys_flag & message_sys_flag::COMPRESSED_FLAG)
                == message_sys_flag::COMPRESSED_FLAG
        {
            zip::compress_level(&ext.message.body, 5).map_err(|e| {
                format!("压缩失败（UtilAll.compress(body, 5)，MessageDecoder.java:168）：{}", e)
            })?
        } else {
            ext.message.body.clone()
        };
        let body = &new_body;
        let topic = ext.message.topic.as_bytes();
        let props = &inner.bytes_props;

        let born_len = bornhost_length(ext.sys_flag);
        let store_len = storehost_length(ext.sys_flag);
        // Java 176-194：storeSize 按变长 host 累加
        let computed = 4 + 4 + 4 + 4 + 4 + 8 + 8 + 4 + 8 + born_len + 8 + store_len + 4 + 8
            + 4
            + body.len()
            + 1
            + topic.len()
            + 2
            + props.len();
        // Java 171-175：storeSize>0 时复用（TOTALSIZE 写该值）。
        // 偏差说明：storeSize 陈旧偏小时 Java 抛 BufferOverflowException，
        // 此处 Vec 会自动扩容但仍写陈旧 TOTALSIZE（调用方须保证一致，如 decode 回填值）。
        let total = if ext.store_size > 0 {
            ext.store_size as usize
        } else {
            computed
        };
        debug_assert!(topic.len() <= u8::MAX as usize, "topic 超长");
        debug_assert!(props.len() <= u16::MAX as usize, "properties 超长");

        let mut buf = Vec::with_capacity(total);
        put_i32(&mut buf, total as i32); // 1 TOTALSIZE
        put_i32(&mut buf, MESSAGE_MAGIC_CODE); // 2 MAGICCODE
        put_i32(&mut buf, ext.body_crc); // 3 BODYCRC（透传，Java 203-204；原文 CRC 由 CommitLog.java:594 预设）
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
        put_i32(&mut buf, body.len() as i32); // 15a BODY length（压缩时为压缩体长度，Java 170/252）
        buf.extend_from_slice(body); // 15b body
        buf.push(topic.len() as u8); // 16a TOPIC length (1 字节)
        buf.extend_from_slice(topic); // 16b topic
        put_i16(&mut buf, props.len() as i16); // 17a PROPERTIES length
        buf.extend_from_slice(props); // 17b properties
        Ok(buf)
    }

    /// Java: MessageDecoder.decode(ByteBuffer, ...)（MessageDecoder.java:266-392）
    ///
    /// 从 CommitLog 字节流还原消息。失败返回 None（长度不足 / 魔数不符 / 解压失败）。
    /// 旧签名保留：等价于 readBody=true + deCompress=true。
    pub fn decode(bytes: &[u8]) -> Option<DecodedMessage> {
        match Self::decode_with_flags(bytes, true, true) {
            Ok(opt) => opt,
            Err(_) => None,
        }
    }

    /// Java: `MessageDecoder#decode(byteBuffer, readBody, deCompressBody[, isClient])`
    /// （MessageDecoder.java:266-392）——
    /// `readBody=false` 跳过 body（置空但仍正确定位 topic/props）；
    /// `deCompress && 压缩位` 时用 `UtilAll#uncompress` 解压（351-353 行）。
    /// 解压失败返回 `Err`（Java 侧进 catch 返回 null；`decode` 将其映射为 `None`）。
    pub fn decode_with_flags(
        bytes: &[u8],
        read_body: bool,
        decompress: bool,
    ) -> Result<Option<DecodedMessage>, String> {
        if bytes.len() < 4 {
            return Ok(None);
        }
        let total_size_declared = get_i32(bytes, 0);
        // Java: `MessageDecoder#decode`（MessageDecoder.java:266-284）——先读帧头声明的
        // TOTALSIZE/storeSize，再与剩余缓冲比对；声明值非法或截断属损坏帧。
        // 注：Java 侧进 catch 返回 null；此处 `decode_with_flags` 返回 Err，
        // 外层 `decode` 仍映射为 None 以对齐 Java null 语义。
        // 显式守卫负值，避免 `as usize` 回绕导致越界读（MessageDecoder.java:283-284）。
        if total_size_declared < PHY_MSG_HEADER_SIZE as i32 {
            return Err(format!(
                "损坏帧：声明总长度非法 {}（MessageDecoder.java:283-284）",
                total_size_declared
            ));
        }
        let total_size = total_size_declared as usize;
        if bytes.len() < total_size {
            return Err(format!(
                "损坏帧：截断，声明总长度 {} 大于剩余缓冲 {}（MessageDecoder.java:266-284）",
                total_size,
                bytes.len()
            ));
        }
        if get_i32(bytes, 4) != MESSAGE_MAGIC_CODE {
            // 魔数不符：非正常消息（空洞或未知格式）
            return Ok(None);
        }
        if bytes.len() < 48 {
            return Ok(None);
        }
        let sys_flag = get_i32(bytes, SYSFLAG_POSITION);
        // Java 351：只认压缩位；本实现具备解压能力（`super::zip::uncompress`）。
        let compressed = (sys_flag & message_sys_flag::COMPRESSED_FLAG)
            == message_sys_flag::COMPRESSED_FLAG;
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
        let body_len_raw = get_i32(bytes, pos);
        // Java: `MessageDecoder#decode`（MessageDecoder.java:335-342）——bodyLen 负值属损坏帧。
        if body_len_raw < 0 {
            return Err(format!(
                "损坏帧：非法 bodyLen {}（MessageDecoder.java:335-342）",
                body_len_raw
            ));
        }
        let body_len = body_len_raw as usize;
        pos += 4;
        if pos + body_len > total_size {
            return Err(format!(
                "损坏帧：body 越界，pos {} + len {} 超出声明总长度 {}（MessageDecoder.java:335-342）",
                pos, body_len, total_size
            ));
        }
        let body: Vec<u8> = if read_body {
            // Java 343-359：仅 bodyLen>0 时读；deCompressBody && 压缩位 → uncompress。
            let raw = &bytes[pos..pos + body_len];
            if decompress && compressed {
                zip::uncompress(raw).map_err(|e| {
                    format!("解压失败（UtilAll.uncompress，MessageDecoder.java:352）：{}", e)
                })?
            } else {
                raw.to_vec()
            }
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
        let props_len_raw = get_i16(bytes, pos);
        // Java: `MessageDecoder#decode`（MessageDecoder.java:360-376）——propertiesLength
        // 为 short，负值/越界属损坏帧；显式守卫负值，避免 `as usize` 回绕导致越界读。
        if props_len_raw < 0 {
            return Err(format!(
                "损坏帧：非法 propertiesLen {}（MessageDecoder.java:360-376）",
                props_len_raw
            ));
        }
        let props_len = props_len_raw as usize;
        pos += 2;
        if pos + props_len > total_size {
            return Err(format!(
                "损坏帧：properties 越界，pos {} + len {} 超出声明总长度 {}（MessageDecoder.java:360-376）",
                pos, props_len, total_size
            ));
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

    /// Java: `MessageDecoder#decodeProperties(ByteBuffer)`（MessageDecoder.java:108-142）——
    /// 仅读 `SYSFLAG_POSITION` 处 sysFlag 推导 V6 变长，定位 topic/属性区后只解属性，
    /// 不做全解码。`propertiesLength<=0` 时返回 `None`（对齐 Java 返回 null，140-141 行）。
    /// 越界（Java 侧抛错）此处收敛为 `None`。
    pub fn decode_buffer_properties(bytes: &[u8]) -> Option<HashMap<String, String>> {
        // 108-111：读 sysFlag + 推导 V6 变长
        if bytes.len() < SYSFLAG_POSITION + 4 {
            return None;
        }
        let sys_flag = get_i32(bytes, SYSFLAG_POSITION);
        let bornhost_len = bornhost_length(sys_flag);
        let storehost_len = storehost_length(sys_flag);
        // 112-125：bodySizePosition
        let body_size_position = 4 + 4 + 4 + 4 + 4 + 8 + 8 + 4 + 8
            + bornhost_len
            + 8
            + storehost_len
            + 4
            + 8;
        if bytes.len() < body_size_position + 4 {
            return None;
        }
        // 126-130：topicLengthPosition + propertiesLength 定位
        let body_len = get_i32(bytes, body_size_position);
        if body_len < 0 {
            return None;
        }
        let topic_length_position = body_size_position + 4 + body_len as usize;
        if bytes.len() < topic_length_position + 1 {
            return None;
        }
        let topic_len = bytes[topic_length_position] as usize;
        if bytes.len() < topic_length_position + 1 + topic_len + 2 {
            return None;
        }
        let properties_length =
            get_i16(bytes, topic_length_position + 1 + topic_len) as i32;
        // 134-141：>0 才读属性串
        if properties_length <= 0 {
            return None;
        }
        let start = topic_length_position + 1 + topic_len + 2;
        if bytes.len() < start + properties_length as usize {
            return None;
        }
        Some(decode_properties(
            &bytes[start..start + properties_length as usize],
        ))
    }

    /// Java: `MessageDecoder#encodeMessage(Message)`（MessageDecoder.java:474-512）——
    /// 轻量单消息线格式（批量负载用，无 topic 字段）：
    /// TOTALSIZE / MAGIC(0) / BODYCRC(0) / FLAG / BODY / PROPERTIES。
    /// 注：Java 482 行 `sysFlag` 局部量从未使用，此处略去（无字节影响）。
    pub fn encode_message(message: &Message) -> Vec<u8> {
        let body = &message.body;
        let properties_bytes = encode_properties(&message.properties);
        // Java 483-488（注：propertiesLength 以 short 写出；此处长度同样截为低 16 位，
        // 与 Java `(short)` 强转一致；超限属调用方错误，见 debug_assert）。
        debug_assert!(
            properties_bytes.len() <= u16::MAX as usize,
            "properties 超长（Java 按 short 截断）"
        );
        let store_size = 4 + 4 + 4 + 4 + 4 + body.len() + 2 + properties_bytes.len();
        let mut buf = Vec::with_capacity(store_size);
        put_i32(&mut buf, store_size as i32); // 1 TOTALSIZE
        put_i32(&mut buf, 0); // 2 MAGICCODE（Java 写 0）
        put_i32(&mut buf, 0); // 3 BODYCRC（Java 写 0）
        put_i32(&mut buf, message.flag); // 4 FLAG
        put_i32(&mut buf, body.len() as i32); // 5 BODY
        buf.extend_from_slice(body);
        put_i16(&mut buf, properties_bytes.len() as i16); // 6 properties
        buf.extend_from_slice(&properties_bytes);
        buf
    }

    /// Java: `MessageDecoder#decodeMessage(ByteBuffer)`（MessageDecoder.java:514-543）——
    /// 上之逆操作。`Message.topic` 置空串（Java 侧保持 null；Rust 无 null，见偏差上报）。
    /// 截断/越界时返回 `Err`（Java 侧抛 `Exception`）。
    pub fn decode_message(bytes: &[u8]) -> Result<Message, String> {
        if bytes.len() < 22 {
            return Err("decodeMessage 截断：不足 22 字节头（MessageDecoder.java:514-543）".to_string());
        }
        let mut pos = 0usize;
        pos += 4; // 1 TOTALSIZE
        pos += 4; // 2 MAGICCODE
        pos += 4; // 3 BODYCRC
        let flag = get_i32(bytes, pos); // 4 FLAG
        pos += 4;
        let body_len = get_i32(bytes, pos); // 5 BODY
        if body_len < 0 {
            return Err(format!("decodeMessage 非法 bodyLen {}", body_len));
        }
        pos += 4;
        if bytes.len() < pos + body_len as usize + 2 {
            return Err("decodeMessage 截断：body/properties 不足".to_string());
        }
        let body = bytes[pos..pos + body_len as usize].to_vec();
        pos += body_len as usize;
        let props_len = get_i16(bytes, pos);
        if props_len < 0 {
            return Err(format!("decodeMessage 非法 propertiesLen {}", props_len));
        }
        pos += 2;
        if bytes.len() < pos + props_len as usize {
            return Err("decodeMessage 截断：properties 不足".to_string());
        }
        let properties = decode_properties(&bytes[pos..pos + props_len as usize]);
        Ok(Message {
            topic: String::new(),
            properties,
            body,
            flag,
            transaction_id: None,
        })
    }

    /// Java: `MessageDecoder#encodeMessages(List<Message>)`（MessageDecoder.java:545-561）——
    /// 逐个 `encodeMessage` 后拼接（batch-send 线负载）。
    pub fn encode_messages(messages: &[Message]) -> Vec<u8> {
        let mut all = Vec::new();
        for m in messages {
            all.extend_from_slice(&Self::encode_message(m));
        }
        all
    }

    /// Java: `MessageDecoder#decodeMessages(ByteBuffer)`（MessageDecoder.java:563-571）——
    /// 以 TOTALSIZE 为帧长循环 `decodeMessage`（上之逆操作）。
    pub fn decode_messages(bytes: &[u8]) -> Result<Vec<Message>, String> {
        let mut msgs = Vec::new();
        let mut off = 0usize;
        while off < bytes.len() {
            // 每帧以 TOTALSIZE 定界（`decodeMessage` 消费整帧；不足一帧即报错，
            // 对齐 Java 侧抛 `Exception` 中断语义）。
            if bytes.len() < off + 4 {
                return Err("decodeMessages 截断：帧头不足".to_string());
            }
            let total = get_i32(bytes, off);
            if total < 22 || bytes.len() < off + total as usize {
                return Err(format!("decodeMessages 非法/截断帧长 {}", total));
            }
            msgs.push(Self::decode_message(&bytes[off..off + total as usize])?);
            off += total as usize;
        }
        Ok(msgs)
    }

    /// Java: `MessageDecoder#clientDecode(ByteBuffer, readBody)`（MessageDecoder.java:148-150）——
    /// `decode(..., deCompressBody=true, isClient=true)`，并置 `offsetMsgId=msgId`
    ///（MessageDecoder.java:382-384）。失败返回 `None`（对齐 Java catch→null）。
    pub fn client_decode(bytes: &[u8], read_body: bool) -> Option<MessageClientExt> {
        match Self::decode_with_flags(bytes, read_body, true) {
            Ok(Some(dm)) => {
                let ext = MessageExt::from_decoded(&dm);
                let offset_msg_id = ext.msg_id.clone();
                Some(MessageClientExt {
                    message_ext: ext,
                    offset_msg_id,
                })
            }
            _ => None,
        }
    }

    /// Java: `MessageDecoder#decodes(ByteBuffer[, readBody])`（MessageDecoder.java:394-409）——
    /// 在缓冲内循环 `clientDecode`；遇 null 即停（`break`，401-405 行）。
    /// Rust 侧以 TOTALSIZE 逐帧推进（等价 Java `ByteBuffer#position` 前进）。
    pub fn decodes(bytes: &[u8]) -> Vec<MessageClientExt> {
        Self::decodes_with_flag(bytes, true)
    }

    /// Java: `MessageDecoder#decodes(ByteBuffer, boolean readBody)`（MessageDecoder.java:398-409）。
    pub fn decodes_with_flag(bytes: &[u8], read_body: bool) -> Vec<MessageClientExt> {
        let mut out = Vec::new();
        let mut off = 0usize;
        while off + 4 <= bytes.len() {
            let total = get_i32(bytes, off);
            if total < PHY_MSG_HEADER_SIZE as i32 || bytes.len() < off + total as usize {
                break;
            }
            match Self::client_decode(&bytes[off..off + total as usize], read_body) {
                Some(m) => {
                    off += total as usize;
                    out.push(m);
                }
                None => break,
            }
        }
        out
    }
}

/// Java: `MessageClientExt`（`org.apache.rocketmq.common.message` 包；
/// `MessageClientExt.java` 未收录于本地 ref，行为以 `MessageDecoder.java:148-150,276-277,382-384`
/// 的引用为准，见上报）——客户端侧 `MessageExt`，附带 `offsetMsgId`
///（`clientDecode` 置 `offsetMsgId=msgId`，382-384 行）。
#[derive(Debug, Clone, PartialEq)]
pub struct MessageClientExt {
    pub message_ext: MessageExt,
    /// Java: `MessageClientExt#offsetMsgId`——消费端拉取时的队列偏移 msgId（与 `msgId` 同值）。
    pub offset_msg_id: String,
}

/// Java: `TopicFilterType`（`org.apache.rocketmq.common` 包枚举，`SINGLE_TAG`/`MULTI_TAG`；
/// `TopicFilterType.java` 未收录于本地 ref，取值语义以 `MessageExt.java:63-69` 为准，见上报）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopicFilterType {
    SingleTag,
    MultiTag,
}

/// Java: `MessageExt#socketAddress2ByteBuffer`（MessageExt.java:71-94）——
/// V4 输出 8 字节（IP 4 + port 4 大端），V6 输出 20 字节（IP 16 + port 4 大端）。
pub fn socket_address_to_bytes(addr: &SocketAddr) -> Vec<u8> {
    let mut buf = Vec::with_capacity(20);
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
    buf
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

/// Java: `System.nanoTime()`（put 计时面）—— std-only 微秒钟 stand-in。
/// `StoreStatsService#recordPutMessage` 的 `entireTimeUs` 分桶入参
///（<10/<50/<100/... 阈值为 us 级，毫秒钟过粗）。
pub fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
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
// MessageClientIDSetter —— 对齐 org.apache.rocketmq.common.message.MessageClientIDSetter
// ---------------------------------------------------------------------------

/// Java: `MessageClientIDSetter`（MessageClientIDSetter.java:25-150）。
///
/// uniqID = FIX_STRING + 可变部分（大写 hex，`UtilAll#bytes2string`）：
/// - FIX_STRING = HEX(ip(4B) + pid u16 BE + classloader-hash u32 BE)（33-48 行）；
/// - 可变部分 = HEX(本月1日0点起毫秒 u32 BE + 计数器 u16 BE)（121-130 行）。
/// IPv4 下全长 32 hex 字符（(4+2+4)+(4+2) = 16 字节）。
///
/// 偏差（仅环境适配，不影响唯一性与格式/长度）：
/// - classloader hash（Java 为 `getClassLoader().hashCode()`，进程内稳定、
///   进程间任意）→ 进程内稳定的随机 u32（`OnceLock` 惰性初始化一次）；
/// - 本月起点按 UTC 取（Java `Calendar` 用默认时区；std-only 无日历 API），
///   仅影响未移植的 `getNearlyTimeFromID` 反查语义，无可观测差异；
/// - 恒取 IPv4（Java `UtilAll#getIP` 在 IPv6 环境返回 16 字节，对应 56 字符 ID；
///   本项目 bornHost/storeHost 以 V4 为主，见同文件 host 编解码）。
/// uniqID 由 producer 发送前注入（`setUniqID`，`DefaultMQProducerImpl#sendKernelImpl`；
/// 事务半消息经同一发送口，见 `DefaultMQProducerImpl-tx.java:743`；broker 侧 op
/// 消息 `makeOpMessageInner` 289 行同样调用）——broker/存储侧永不合成
/// （编码侧伪造已删除，见 `MessageDecoder#encode` 修注）。
fn uniq_fix_string() -> String {
    use std::sync::OnceLock;
    static FIX: OnceLock<String> = OnceLock::new();
    FIX.get_or_init(|| {
        let ip = local_ipv4_bytes();
        let pid = std::process::id() as u16;
        let loader_hash = uniq_loader_hash();
        let mut raw = Vec::with_capacity(10);
        raw.extend_from_slice(&ip);
        raw.extend_from_slice(&pid.to_be_bytes());
        raw.extend_from_slice(&loader_hash.to_be_bytes());
        bytes_to_hex_upper(&raw)
    })
    .clone()
}

/// Java: `UtilAll#getIP` 成功分支（本机 IPv4；UDP connect 只做路由查询，
/// 不发送任何报文）+ 失败回退 `createFakeIP`。
fn local_ipv4_bytes() -> [u8; 4] {
    std::net::UdpSocket::bind("0.0.0.0:0")
        .and_then(|s| {
            s.connect("8.8.8.8:80")?;
            s.local_addr()
        })
        .ok()
        .and_then(|a| match a.ip() {
            std::net::IpAddr::V4(v4) => Some(v4.octets()),
            _ => None,
        })
        .unwrap_or_else(create_fake_ip)
}

/// Java classloader-hash 等价：进程内稳定、进程间任意
///（Java 为 identityHashCode，每次运行亦不同，故任意进程稳定值均等价）。
fn uniq_loader_hash() -> u32 {
    use std::sync::OnceLock;
    static HASH: OnceLock<u32> = OnceLock::new();
    *HASH.get_or_init(|| now_millis() as u32 ^ std::process::id().wrapping_mul(0x9E37_79B9))
}

/// Java: `createUniqIDBuffer`（121-130 行）+ `createUniqID`（114-119 行）。
pub fn create_uniq_id() -> String {
    use std::sync::atomic::{AtomicU32, Ordering};
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let month_start = month_start_millis_utc(now_millis());
    let span_ms = (now_millis().saturating_sub(month_start) as u32).to_be_bytes();
    // Java `(short) COUNTER.getAndIncrement()`：低 16 位回绕语义。
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst) as u16;
    let mut out = String::with_capacity(32);
    out.push_str(&uniq_fix_string());
    out.push_str(&bytes_to_hex_upper(&span_ms));
    out.push_str(&bytes_to_hex_upper(&seq.to_be_bytes()));
    out
}

/// Java: `setUniqID`（132-136 行）——仅属性缺失（null）时注入；
/// 空串不触发（Java 为 `== null` 判定，非 `isEmpty`）。
pub fn set_uniq_id(msg: &mut Message) {
    if msg
        .get_property(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        .is_none()
    {
        let id = create_uniq_id();
        msg.put_property(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, &id);
    }
}

/// Java: `getUniqID`（138-140 行）。
pub fn get_uniq_id(msg: &Message) -> Option<&String> {
    msg.get_property(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
}

/// Java: `createFakeIP`（142-149 行）——当前毫秒 BE 8 字节取后 4 字节。
/// `local_ipv4_bytes` 的回退路径与此同义（见该函数注）。
pub fn create_fake_ip() -> [u8; 4] {
    let b = now_millis().to_be_bytes();
    [b[4], b[5], b[6], b[7]]
}

/// Java: `getIPFromID`（99-105 行）——hex 解码后取前 `ipLength` 字节；
/// 解码后 28 字节（56 hex 字符，IPv6）取 16，否则取 4（IPv4）。
/// 过短/非法 hex → `Err`（Java 侧抛错）。
pub fn get_ip_from_id(msg_id: &str) -> Result<Vec<u8>, String> {
    let bytes = hex_to_bytes(msg_id).map_err(|e| format!("uniqID hex 非法：{}", e))?;
    let ip_len = if bytes.len() == 28 { 16 } else { 4 };
    if bytes.len() < ip_len {
        return Err(format!("uniqID 过短：{} 字节", bytes.len()));
    }
    Ok(bytes[..ip_len].to_vec())
}

/// Java: `getPidFromID`（107-112 行）——`getShort(len-2-4-4-2)` 即 FIX 段内
/// pid 位置（ip + 2 + 4 之後的可变段之前），`& 0xFFFF` 取无符号值。
pub fn get_pid_from_id(msg_id: &str) -> Result<u16, String> {
    let bytes = hex_to_bytes(msg_id).map_err(|e| format!("uniqID hex 非法：{}", e))?;
    if bytes.len() < 12 {
        return Err(format!("uniqID 过短：{} 字节", bytes.len()));
    }
    let off = bytes.len() - 2 - 4 - 4 - 2;
    Ok(u16::from_be_bytes([bytes[off], bytes[off + 1]]))
}

/// Java: `getIPStrFromID`（92-98 行，`ipToIPv4Str`/`ipToIPv6Str`）。
/// 偏差上报：`UtilAll#ipToIPv6Str` 输出全零填充无压缩形式；
/// 此处 `Ipv6Addr#to_string` 按 RFC 5952 压缩（`::`），IPv4 点分形式一致。
pub fn get_ip_str_from_id(msg_id: &str) -> Result<String, String> {
    let ip = get_ip_from_id(msg_id)?;
    if ip.len() == 16 {
        let mut o = [0u8; 16];
        o.copy_from_slice(&ip);
        Ok(std::net::Ipv6Addr::from(o).to_string())
    } else {
        Ok(std::net::Ipv4Addr::new(ip[0], ip[1], ip[2], ip[3]).to_string())
    }
}

/// Java: `getNearlyTimeFromID`（63-90 行）——可变段前 4 字节（BE u32，
/// 相对本月1日0点的毫秒偏移）还原出消息创建时间。
/// 返回毫秒时间戳（Java 返回 `Date`，此处取其 `getTime()` 值）。
/// 偏差上报：Java `Calendar` 用默认时区，本实现按 UTC 取月初
/// （与 `create_uniq_id` 同一基准，自洽；跨时区反查差整时区偏移）。
/// 若 `月初 + span >= now` 则回退一个月（Java 80-84 行分支）。
pub fn get_nearly_time_from_id(msg_id: &str) -> Result<i64, String> {
    nearly_time_from_id_at(msg_id, now_millis())
}

/// `get_nearly_time_from_id` 的纯函数内核（`now_ms` 显式注入，便于单测 pin 住）。
fn nearly_time_from_id_at(msg_id: &str, now_ms: i64) -> Result<i64, String> {
    let bytes = hex_to_bytes(msg_id).map_err(|e| format!("uniqID hex 非法：{}", e))?;
    let ip_len = if bytes.len() == 28 { 16 } else { 4 };
    if bytes.len() < ip_len + 6 + 4 {
        return Err(format!("uniqID 过短：{} 字节", bytes.len()));
    }
    let off = ip_len + 2 + 4;
    let span_ms =
        u32::from_be_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]]) as i64;
    let mut month_start = month_start_millis_utc(now_ms);
    if month_start + span_ms >= now_ms {
        month_start = prev_month_start_millis_utc(month_start);
    }
    Ok(month_start + span_ms)
}

/// 给定某月1日0点（UTC 毫秒），回退到上月1日0点。
fn prev_month_start_millis_utc(month_start_ms: i64) -> i64 {
    let (mut y, mut m, _) = civil_from_days(month_start_ms.div_euclid(86_400_000));
    if m == 1 {
        m = 12;
        y -= 1;
    } else {
        m -= 1;
    }
    days_from_civil(y, m, 1) * 86_400_000
}

/// UTC 本月1日0点毫秒（Java `setStartTime` 月初归零语义，50-61 行；时区偏差见模块注）。
fn month_start_millis_utc(now_ms: i64) -> i64 {
    let days = now_ms.div_euclid(86_400_000);
    let (y, m, _) = civil_from_days(days);
    days_from_civil(y, m, 1) * 86_400_000
}

/// Howard Hinnant days_from_civil（公历日 → 距 1970-01-01 天数）。
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = y_adj.div_euclid(400);
    let yoe = y_adj.rem_euclid(400);
    let mp = (m + 9).rem_euclid(12);
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// days_from_civil 逆运算（距 epoch 天数 → (年, 月, 日)）。
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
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
        // 存储链路在 encode 前按原文设置 BODYCRC（CommitLog.java:594），此处同值预设。
        ext.body_crc = crc32(b"hello rocketmq");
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

    /// Java `MessageClientIDSetter#createUniqID`（114-130 行）形状：
    /// IPv4 下 32 大写 hex；FIX 段进程内稳定；可变段每次不同。
    #[test]
    fn uniq_id_shape_matches_java() {
        let a = super::create_uniq_id();
        let b = super::create_uniq_id();
        for id in [&a, &b] {
            assert_eq!(id.len(), 32, "IPv4 uniqID 恒 32 字符：{}", id);
            assert!(
                id.bytes().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_lowercase()),
                "大写 hex（bytes2string HEX_ARRAY）：{}",
                id
            );
        }
        assert_ne!(a, b, "计数器段保证相邻两次不同");
        // FIX_STRING 段（前 20 字符 = ip4B+pid2B+loader4B）进程内恒定。
        assert_eq!(&a[..20], &b[..20]);
    }

    /// Java `setUniqID`（132-136 行）：仅缺失（null）时注入，空串不触发。
    #[test]
    fn set_uniq_id_only_when_absent() {
        use super::message_const::*;
        let mut m = super::Message::new("T", None, None, b"x".to_vec());
        super::set_uniq_id(&mut m);
        let id = m.get_property(PROPERTY_UNIQ_KEY).cloned().unwrap();
        assert_eq!(id.len(), 32);
        // 已存在 → 保持（producer 重试/重发不覆盖）。
        super::set_uniq_id(&mut m);
        assert_eq!(m.get_property(PROPERTY_UNIQ_KEY).unwrap(), &id);
        // 空串仍视为“有值”（Java `== null` 判定）→ 不覆盖。
        m.put_property(PROPERTY_UNIQ_KEY, "");
        super::set_uniq_id(&mut m);
        assert_eq!(m.get_property(PROPERTY_UNIQ_KEY).unwrap(), "");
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
    fn uniq_key_passthrough_no_synthesis() {
        // Java: `MessageDecoder#encode(MessageExtBrokerInner)`（MessageDecoder.java:156-264）
        // 不伪造缺失的 UNIQ_KEY（uniqID 由 `MessageClientIDSetter#createUniqID` /
        // `generateOffsetMsgId` 在 producer 侧设置）；解码只做透传。
        // 缺 UNIQ_KEY → 编码往返仍无该 key
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let inner = MessageExtBrokerInner::from_ext(MessageExt::new("T", b"b".to_vec(), born));
        let s = String::from_utf8_lossy(&inner.bytes_props).into_owned();
        assert!(
            !s.contains(message_const::PROPERTY_UNIQ_KEY),
            "未设置的 UNIQ_KEY 不得被合成进 bytes_props: {:?}",
            s
        );
        let frame = MessageDecoder::encode(&inner);
        let dm = MessageDecoder::decode(&frame).expect("decode");
        assert!(!dm.properties.contains_key(message_const::PROPERTY_UNIQ_KEY));
        // 有 UNIQ_KEY → 透传保留
        let mut ext2 = MessageExt::new("T", b"b".to_vec(), born);
        ext2.message.set_property(message_const::PROPERTY_UNIQ_KEY, "ID-KEEP");
        let inner2 = MessageExtBrokerInner::from_ext(ext2);
        let frame2 = MessageDecoder::encode(&inner2);
        let dm2 = MessageDecoder::decode(&frame2).expect("decode");
        assert_eq!(
            dm2.properties.get(message_const::PROPERTY_UNIQ_KEY).map(|s| s.as_str()),
            Some("ID-KEEP")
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
        ext.body_crc = crc32(b"hello from_decoded");
        ext.broker_name = Some("broker-a".to_string());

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
        // decode 回填面：storeSize=总长、bodyCRC 透传、msgId 拼出、brokerName 线外为 None
        assert_eq!(restored.store_size, bytes.len() as i32);
        assert_eq!(restored.body_crc, crc32(b"hello from_decoded"));
        assert_eq!(
            restored.msg_id,
            MessageDecoder::create_message_id(&restored.store_socket_addr(), 1024)
        );
        assert_eq!(restored.broker_name, None);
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
    fn compress_flag_roundtrip_and_no_compress_passthrough() {
        use super::message_sys_flag as sysflag;
        // needCompress=true + 压缩位 → `UtilAll#compress(body, 5)`（MessageDecoder.java:167-169）
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let plain = b"hello rocketmq hello rocketmq hello rocketmq".to_vec();
        let mut ext = MessageExt::new("T", plain.clone(), born);
        ext.sys_flag |= sysflag::COMPRESSED_FLAG;
        // 存储链路按原文预设 BODYCRC（CommitLog.java:594）；线内 BODYCRC 即原文 CRC，
        // 而非压缩体 CRC（MessageDecoder.java:203-204 透传语义）。
        ext.body_crc = crc32(&plain);
        ext.message.set_property("UNIQ_KEY", "C1");
        let inner = MessageExtBrokerInner::from_ext(ext);
        let zipped = MessageDecoder::encode_with_compress(&inner, true).expect("compress ok");
        // TOTALSIZE 自洽
        assert_eq!(get_i32(&zipped, 0) as usize, zipped.len());
        // BODYCRC 为原文 CRC（与 `crc32(body)` 一致，而非压缩体 CRC）
        assert_eq!(get_i32(&zipped, 8), crc32(&plain));
        // deCompress=true → 解回原文（MessageDecoder.java:351-353）
        let dm = MessageDecoder::decode_with_flags(&zipped, true, true)
            .expect("uncompress ok")
            .expect("decode ok");
        assert_eq!(dm.body, plain);
        assert_eq!(dm.body_crc, crc32(&plain));
        // deCompress=false → 透传压缩体（Java 同行为：不解压直接 setBody）
        let raw = MessageDecoder::decode_with_flags(&zipped, true, false)
            .expect("passthrough ok")
            .expect("decode ok");
        assert_ne!(raw.body, plain);
        assert_eq!(zip::uncompress(&raw.body).unwrap(), plain);
        // needCompress=false 即使置位也不压缩：直接写原文（MessageDecoder.java:167 条件面）
        let framed = MessageDecoder::encode_with_compress(&inner, false).expect("no-compress ok");
        let dm2 = MessageDecoder::decode_with_flags(&framed, true, false)
            .expect("decode ok")
            .expect("decode ok");
        assert_eq!(dm2.body, plain);
        // 旧 decode（deCompress=true）遇到压缩位不再回 None，而是解压成功
        assert!(MessageDecoder::decode(&zipped).is_some());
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

    #[test]
    fn decode_inflates_java_deflater5_equivalent_bytes() {
        use super::message_sys_flag as sysflag;
        // 互通锚：CPython `zlib.compress(plain, 5)`（与 `Deflater(5)` 同为 RFC1950 流）
        // 的输出嵌入 CommitLog 帧体，decode 必须解回原文（MessageDecoder.java:351-353）。
        fn hex(s: &str) -> Vec<u8> {
            let b = s.as_bytes();
            let mut out = Vec::with_capacity(b.len() / 2);
            let val = |c: u8| match c {
                b'0'..=b'9' => c - b'0',
                b'a'..=b'f' => c - b'a' + 10,
                _ => panic!("bad hex"),
            };
            let mut i = 0;
            while i < b.len() {
                out.push((val(b[i]) << 4) | val(b[i + 1]));
                i += 2;
            }
            out
        }
        let plain = b"hello rocketmq hello rocketmq hello rocketmq".to_vec();
        let java_body =
            hex("785ecb48cdc9c95728ca4fce4e2dc92d54c8c0c705007d95110f");
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("T", plain.clone(), born);
        ext.sys_flag |= sysflag::COMPRESSED_FLAG;
        ext.body_crc = crc32(&plain);
        let inner = MessageExtBrokerInner::from_ext(ext);
        // needCompress=false 写原文帧（V4 头 84 字节，BODY 长字段在偏移 84）
        let frame = MessageDecoder::encode_with_compress(&inner, false).unwrap();
        let old_len = get_i32(&frame, 84) as usize;
        let mut patched = Vec::new();
        patched.extend_from_slice(&frame[..84]);
        put_i32(&mut patched, java_body.len() as i32);
        patched.extend_from_slice(&java_body);
        patched.extend_from_slice(&frame[84 + 4 + old_len..]);
        let total = patched.len() as i32;
        patched[0..4].copy_from_slice(&total.to_be_bytes());
        let dm = MessageDecoder::decode_with_flags(&patched, true, true)
            .expect("uncompress ok")
            .expect("decode ok");
        assert_eq!(dm.body, plain);
        assert_eq!(dm.body_crc, crc32(&plain));
        // deCompress=false 时透传第三方压缩体
        let raw = MessageDecoder::decode_with_flags(&patched, true, false)
            .expect("ok")
            .expect("ok");
        assert_eq!(raw.body, java_body);
    }

    #[test]
    fn encode_passthrough_store_size_and_body_crc() {
        // Java: `encode` 原样写 `getBodyCRC()`（203-204）并复用 `getStoreSize()>0`
        // 为 TOTALSIZE（171-175）；decode 回填两者（283-291）。
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("T", b"abc".to_vec(), born);
        ext.body_crc = 0x12345678;
        ext.message.set_property("UNIQ_KEY", "S1");
        let mut inner = MessageExtBrokerInner::from_ext(ext);
        // 预置 storeSize：先以计算值编码一次，再将其回填为“上游结转值”
        let once = MessageDecoder::encode(&inner);
        inner.message_ext.store_size = once.len() as i32;
        let twice = MessageDecoder::encode(&inner);
        assert_eq!(twice, once);
        assert_eq!(get_i32(&twice, 0) as usize, twice.len());
        assert_eq!(get_i32(&twice, 8), 0x12345678);
        let dm = MessageDecoder::decode(&twice).expect("decode");
        assert_eq!(dm.body_crc, 0x12345678);
        assert_eq!(dm.total_size, twice.len());
        // from_decoded 回填三者（msgId 由 storeHost+offset 拼出，MessageDecoder.java:377-380）
        let restored = MessageExt::from_decoded(&dm);
        assert_eq!(restored.store_size, twice.len() as i32);
        assert_eq!(restored.body_crc, 0x12345678);
        assert_eq!(
            restored.msg_id,
            MessageDecoder::create_message_id(
                &dm.store_socket_addr(),
                dm.physical_offset
            )
        );
        assert_eq!(restored.broker_name, None);
    }

    #[test]
    fn lightweight_single_message_codec_roundtrip() {
        // Java: `encodeMessage`（474-512）/`decodeMessage`（514-543）——
        // TOTALSIZE/MAGIC(0)/BODYCRC(0)/FLAG/BODY/PROPERTIES，无 topic 字段。
        let mut m = Message::new("unused-topic", None, None, b"payload-1".to_vec());
        m.flag = 5;
        m.set_tags("TagA");
        m.put_user_property("k1", "v1").unwrap();
        m.set_transaction_id("tx-9".to_string());
        let bytes = MessageDecoder::encode_message(&m);
        assert_eq!(get_i32(&bytes, 0) as usize, bytes.len());
        assert_eq!(get_i32(&bytes, 4), 0, "MAGIC 写 0（MessageDecoder.java:494）");
        assert_eq!(get_i32(&bytes, 8), 0, "BODYCRC 写 0（MessageDecoder.java:497）");
        assert_eq!(get_i32(&bytes, 12), 5);
        let back = MessageDecoder::decode_message(&bytes).expect("decodeMessage");
        assert_eq!(back.body, b"payload-1");
        assert_eq!(back.flag, 5);
        assert_eq!(back.properties.get("TAGS").map(|s| s.as_str()), Some("TagA"));
        assert_eq!(back.properties.get("k1").map(|s| s.as_str()), Some("v1"));
        // 轻量格式无 topic/transactionId（Java 侧 topic 保持 null）
        assert_eq!(back.topic, "");
        assert_eq!(back.transaction_id, None);
        // 空 body 往返
        let empty = Message::new("t", None, None, Vec::new());
        let eb = MessageDecoder::encode_message(&empty);
        let back_empty = MessageDecoder::decode_message(&eb).expect("empty");
        assert!(back_empty.body.is_empty());
        // 截断 → Err（Java 侧抛 Exception）
        assert!(MessageDecoder::decode_message(&bytes[..10]).is_err());
        assert!(MessageDecoder::decode_message(&[]).is_err());
    }

    #[test]
    fn batch_message_codec_roundtrip() {
        // Java: `encodeMessages`（545-561）/`decodeMessages`（563-571）。
        let mut m1 = Message::new("t", None, None, b"one".to_vec());
        m1.flag = 1;
        m1.set_tags("A");
        let mut m2 = Message::new("t", None, None, Vec::new());
        m2.put_user_property("k", "v").unwrap();
        let mut m3 = Message::new("t", None, None, b"three-three".to_vec());
        m3.flag = 9;
        let all = MessageDecoder::encode_messages(&[m1.clone(), m2.clone(), m3.clone()]);
        assert_eq!(
            all.len(),
            MessageDecoder::encode_message(&m1).len()
                + MessageDecoder::encode_message(&m2).len()
                + MessageDecoder::encode_message(&m3).len()
        );
        let back = MessageDecoder::decode_messages(&all).expect("decodeMessages");
        assert_eq!(back.len(), 3);
        assert_eq!(back[0].body, b"one");
        assert_eq!(back[0].flag, 1);
        assert!(back[1].body.is_empty());
        assert_eq!(back[1].properties.get("k").map(|s| s.as_str()), Some("v"));
        assert_eq!(back[2].body, b"three-three");
        assert_eq!(back[2].flag, 9);
        // 空输入 → 空列表；截断 → Err
        assert!(MessageDecoder::decode_messages(&[]).unwrap().is_empty());
        assert!(MessageDecoder::decode_messages(&all[..all.len() - 1]).is_err());
        assert!(MessageDecoder::decode_messages(&all[..3]).is_err());
    }

    #[test]
    fn client_decode_and_decodes_offset_msg_id() {
        // Java: `clientDecode`（148-150）+ `decodes`（394-409）——
        // `offsetMsgId=msgId`（382-384），缓冲内循环遇 null 即停。
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut e1 = MessageExt::new("T1", b"b1".to_vec(), born);
        e1.commit_log_offset = 100;
        e1.body_crc = crc32(b"b1");
        let mut e2 = MessageExt::new("T2", b"b2-body".to_vec(), born);
        e2.commit_log_offset = 200;
        e2.body_crc = crc32(b"b2-body");
        let f1 = MessageDecoder::encode(&MessageExtBrokerInner::from_ext(e1));
        let f2 = MessageDecoder::encode(&MessageExtBrokerInner::from_ext(e2));
        // 单条 clientDecode
        let c1 = MessageDecoder::client_decode(&f1, true).expect("clientDecode");
        assert_eq!(c1.message_ext.message.topic, "T1");
        assert_eq!(c1.message_ext.message.body, b"b1");
        assert_eq!(c1.offset_msg_id, c1.message_ext.msg_id);
        assert_eq!(
            c1.offset_msg_id,
            MessageDecoder::create_message_id(
                &SocketAddr::V4(born),
                100
            )
        );
        // 批量 decodes
        let mut both = f1.clone();
        both.extend_from_slice(&f2);
        let list = MessageDecoder::decodes(&both);
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].message_ext.message.topic, "T1");
        assert_eq!(list[1].message_ext.message.topic, "T2");
        assert_eq!(list[1].offset_msg_id, list[1].message_ext.msg_id);
        // readBody=false：body 置空但 topic 可定位
        let slim = MessageDecoder::decodes_with_flag(&both, false);
        assert_eq!(slim.len(), 2);
        assert!(slim[0].message_ext.message.body.is_empty());
        assert_eq!(slim[0].message_ext.message.topic, "T1");
        // 尾部垃圾 → 停而不炸（Java null→break，401-405）
        let mut trailed = both.clone();
        trailed.extend_from_slice(&[0x7F, 0x00, 0x01]);
        assert_eq!(MessageDecoder::decodes(&trailed).len(), 2);
        assert!(MessageDecoder::client_decode(&[0x00, 0x01], true).is_none());
    }

    #[test]
    fn buffer_properties_scanner_matches_full_decode() {
        // Java: `decodeProperties(ByteBuffer)`（108-142）——只扫属性，不全解码。
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("ScanT", b"scan-body".to_vec(), born);
        ext.message.set_tags("TagS");
        ext.message.set_property("UNIQ_KEY", "SCAN1");
        let frame = MessageDecoder::encode(&MessageExtBrokerInner::from_ext(ext));
        let full = MessageDecoder::decode(&frame).expect("decode");
        let scanned = MessageDecoder::decode_buffer_properties(&frame).expect("scan");
        assert_eq!(scanned, full.properties);
        assert_eq!(scanned.get("TAGS").map(|s| s.as_str()), Some("TagS"));
        // propertiesLength=0 → None（对齐 Java 返回 null，140-141 行）
        let body_len = get_i32(&frame, 84) as usize;
        let tlen_off = 84 + 4 + body_len;
        let tlen = frame[tlen_off] as usize;
        let plen_off = tlen_off + 1 + tlen;
        let mut patched = frame.clone();
        patched[plen_off] = 0;
        patched[plen_off + 1] = 0;
        assert_eq!(MessageDecoder::decode_buffer_properties(&patched), None);
        // 过短 → None
        assert_eq!(MessageDecoder::decode_buffer_properties(&[0u8; 10]), None);
    }

    #[test]
    fn message_user_property_guard_and_helpers() {
        // Java: `putUserProperty` 系统键拒绝 + 空名/空值拒绝（Message.java:83-97）
        let mut m = Message::new("T", Some("Tag0"), Some("k0"), b"b".to_vec());
        assert!(m.put_user_property(message_const::PROPERTY_TAGS, "x").is_err());
        assert!(m.put_user_property(message_const::PROPERTY_KEYS, "x").is_err());
        assert!(m.put_user_property("WAIT", "x").is_err());
        assert!(m.put_user_property("", "v").is_err());
        assert!(m.put_user_property("k", "   ").is_err());
        assert!(m.put_user_property("myKey", "myVal").is_ok());
        assert_eq!(m.get_user_property("myKey").map(|s| s.as_str()), Some("myVal"));
        assert_eq!(m.get_property("myKey").map(|s| s.as_str()), Some("myVal"));
        assert_eq!(m.get_property("absent"), None);
        m.clear_property("myKey");
        assert_eq!(m.get_property("myKey"), None);
        // tags/keys（含集合版 KEY_SEPARATOR 连接 + trim，Message.java:131-139）
        m.set_tags("TagB");
        assert_eq!(m.get_tags().map(|s| s.as_str()), Some("TagB"));
        m.set_keys("a b");
        assert_eq!(m.get_keys().map(|s| s.as_str()), Some("a b"));
        m.set_keys_collection(vec!["x", "y", "z"]);
        assert_eq!(m.get_keys().map(|s| s.as_str()), Some("x y z"));
        m.set_keys_collection(Vec::<String>::new());
        assert_eq!(m.get_keys().map(|s| s.as_str()), Some(""));
        // buyerId/instanceId/waitStore（Message.java:154-169,195-201）
        assert!(m.is_wait_store_msg_ok(), "缺 WAIT 属性默认为 true");
        m.set_wait_store_msg_ok(false);
        assert!(!m.is_wait_store_msg_ok());
        assert_eq!(m.get_property("WAIT").map(|s| s.as_str()), Some("false"));
        m.set_wait_store_msg_ok(true);
        assert!(m.is_wait_store_msg_ok());
        m.set_buyer_id("buyer-1");
        assert_eq!(m.get_buyer_id().map(|s| s.as_str()), Some("buyer-1"));
        m.set_instance_id("inst-1");
        assert_eq!(
            m.get_property("INSTANCE_ID").map(|s| s.as_str()),
            Some("inst-1")
        );
        // transactionId（Message.java:203-209）
        assert_eq!(m.get_transaction_id(), None);
        m.set_transaction_id("tx-1".to_string());
        assert_eq!(m.get_transaction_id().map(|s| s.as_str()), Some("tx-1"));
    }

    #[test]
    fn message_ext_new_fields_and_helpers() {
        use super::message_sys_flag as sysflag;
        // 新增字段默认值（Java 侧对应字段初始 null/0/空）
        let born = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("T", b"b".to_vec(), born);
        assert_eq!(ext.broker_name, None);
        assert_eq!(ext.store_size, 0);
        assert_eq!(ext.msg_id, "");
        assert_eq!(ext.body_crc, 0);
        // V6 标志位设置器（MessageExt.java:196-198）
        ext.set_born_host_v6_flag();
        assert_ne!(ext.sys_flag & sysflag::BORNHOST_V6_FLAG, 0);
        ext.set_store_host_address_v6_flag();
        assert_ne!(ext.sys_flag & sysflag::STOREHOSTADDRESS_V6_FLAG, 0);
        // topic 过滤类型（MessageExt.java:63-69）
        assert_eq!(
            MessageExt::parse_topic_filter_type(0),
            TopicFilterType::SingleTag
        );
        assert_eq!(
            MessageExt::parse_topic_filter_type(sysflag::MULTI_TAGS_FLAG),
            TopicFilterType::MultiTag
        );
        // host 字节（MessageExt.java:71-110）：V4 得 8，V6 得 20
        assert_eq!(socket_address_to_bytes(&SocketAddr::V4(born)).len(), 8);
        let v6 = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 10911, 0, 0));
        assert_eq!(socket_address_to_bytes(&v6).len(), 20);
        ext.set_born_socket_addr(v6);
        assert_eq!(ext.get_born_host_bytes().len(), 20);
        assert_eq!(ext.get_store_host_bytes().len(), 8);
    }

    #[test]
    fn decode_rejects_negative_and_oversized_properties_length() {
        // Java: `MessageDecoder#decode`（MessageDecoder.java:360-376）——propertiesLength
        // 为 short，负值/越界属损坏帧必须拒绝；守卫负值并避免 `as usize` 回绕越界读。
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("T", b"body".to_vec(), born);
        ext.message.set_property("UNIQ_KEY", "P1");
        let inner = MessageExtBrokerInner::from_ext(ext);
        let frame = MessageDecoder::encode(&inner);
        // properties 长度字段位于帧尾：总长 - 属性串长 - 2
        let plen_off = frame.len() - inner.bytes_props.len() - 2;
        // 负长度（0xFFFF 即 -1）→ Err，且不得 panic/越界读
        let mut neg = frame.clone();
        neg[plen_off] = 0xFF;
        neg[plen_off + 1] = 0xFF;
        assert!(
            MessageDecoder::decode_with_flags(&neg, true, true).is_err(),
            "负 propertiesLen 必须 Err"
        );
        // 超出剩余缓冲（0x7FFF 远大于实际属性串）→ Err
        let mut big = frame.clone();
        big[plen_off] = 0x7F;
        big[plen_off + 1] = 0xFF;
        assert!(
            MessageDecoder::decode_with_flags(&big, true, true).is_err(),
            "越界 propertiesLen 必须 Err"
        );
        // 外层 decode 仍收敛为 None（对齐 Java catch→null，MessageDecoder.java:266-284）
        assert!(MessageDecoder::decode(&neg).is_none());
        assert!(MessageDecoder::decode(&big).is_none());
    }

    #[test]
    fn decode_rejects_truncated_frame_by_declared_total_size() {
        // Java: `MessageDecoder#decode`（MessageDecoder.java:266-284）——先读帧头声明的
        // TOTALSIZE/storeSize，再与剩余缓冲比对；声明值非法或截断即 Err。
        let born = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("T", b"trunc-body".to_vec(), born);
        ext.message.set_property("UNIQ_KEY", "T1");
        let frame = MessageDecoder::encode(&MessageExtBrokerInner::from_ext(ext));
        // 截断帧（保留帧头可读但不足声明长度）→ Err
        let cut = &frame[..frame.len() - 10];
        assert!(
            MessageDecoder::decode_with_flags(cut, true, true).is_err(),
            "截断帧必须 Err"
        );
        assert!(MessageDecoder::decode(cut).is_none());
        // 声明长度被篡改为超大值 → Err（而非先切片后校验穿透）
        let mut inflated = frame.clone();
        let big_total = (frame.len() + 100) as i32;
        inflated[0..4].copy_from_slice(&big_total.to_be_bytes());
        assert!(
            MessageDecoder::decode_with_flags(&inflated, true, true).is_err(),
            "声明长度大于剩余缓冲必须 Err"
        );
        // 声明长度为负 → Err（避免 `as usize` 回绕）
        let mut neg = frame.clone();
        neg[0..4].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(
            MessageDecoder::decode_with_flags(&neg, true, true).is_err(),
            "负声明长度必须 Err"
        );
    }

    // ---- Wave C2：MessageAccessor / ClientIDSetter 余部 / MessageExt 读面 ----

    /// Java: `MessageAccessor` 全面（MessageAccessor.java:22-99）——
    /// set/clearProperties + 标志位存取 + cloneMessage。
    #[test]
    fn message_accessor_surface_matches_java() {
        use super::message_const::*;
        let mut m = super::Message::new("T", Some("TagA"), None, b"b".to_vec());
        // setProperties 整体替换（Message.java:191；别名偏差见方法注）
        let mut table = HashMap::new();
        table.insert("K".to_string(), "V".to_string());
        m.set_properties(table);
        assert_eq!(m.get_property("K").map(|s| s.as_str()), Some("V"));
        assert_eq!(m.get_tags(), None);
        // clearProperty（Message.java:77；Accessor 29-31 行委托）
        m.clear_property("K");
        assert_eq!(m.get_property("K"), None);
        m.clear_property("ABSENT"); // 空表/缺键静默（Java remove 同义）

        m.set_transfer_flag("1");
        assert_eq!(m.get_transfer_flag().map(|s| s.as_str()), Some("1"));
        assert_eq!(m.get_property(PROPERTY_TRANSFER_FLAG).map(|s| s.as_str()), Some("1"));
        m.set_correction_flag("C");
        assert_eq!(m.get_correction_flag().map(|s| s.as_str()), Some("C"));
        m.set_origin_message_id("OID");
        assert_eq!(m.get_origin_message_id().map(|s| s.as_str()), Some("OID"));
        m.set_mq2_flag("M");
        assert_eq!(m.get_mq2_flag().map(|s| s.as_str()), Some("M"));
        m.set_reconsume_time("3");
        assert_eq!(m.get_reconsume_time().map(|s| s.as_str()), Some("3"));
        m.set_max_reconsume_times("16");
        assert_eq!(
            m.get_max_reconsume_times().map(|s| s.as_str()),
            Some("16")
        );
        assert_eq!(
            m.get_property(PROPERTY_MAX_RECONSUME_TIMES).map(|s| s.as_str()),
            Some("16")
        );
        m.set_consume_start_timestamp("1720000000000");
        assert_eq!(
            m.get_consume_start_timestamp().map(|s| s.as_str()),
            Some("1720000000000")
        );

        // cloneMessage：topic/body/flag/properties 一致，transactionId 不复制
        m.set_transaction_id("tx-9".to_string());
        let c = m.clone_message();
        assert_eq!(c.topic, m.topic);
        assert_eq!(c.body, m.body);
        assert_eq!(c.flag, m.flag);
        assert_eq!(c.properties, m.properties);
        assert_eq!(c.transaction_id, None);
    }

    /// Java: `getUniqID`（138-140 行）+ 字节布局三件套
    /// （`getIPFromID` 99-105 / `getPidFromID` 107-112 / `createFakeIP` 142-149）。
    #[test]
    fn uniq_id_parse_matches_java_layout() {
        let mut m = super::Message::new("T", None, None, b"x".to_vec());
        assert_eq!(super::get_uniq_id(&m), None);
        super::set_uniq_id(&mut m);
        let id = super::get_uniq_id(&m).cloned().unwrap();
        assert_eq!(id.len(), 32);

        // IP 段 = 本机 IPv4（createUniqID FIX 前 4 字节），pid 段 = 当前进程
        let ip = super::get_ip_from_id(&id).expect("ip");
        assert_eq!(ip.len(), 4);
        let pid = super::get_pid_from_id(&id).expect("pid");
        assert_eq!(pid, std::process::id() as u16);
        let ip_str = super::get_ip_str_from_id(&id).expect("ip str");
        assert_eq!(
            ip_str,
            format!("{}.{}.{}.{}", ip[0], ip[1], ip[2], ip[3])
        );

        // 手工 FIX 布局：ip(4) + pid BE(2) + loader(4) + span(4) + seq(2)
        let mut raw = vec![10u8, 0, 0, 5];
        raw.extend_from_slice(&0x1234u16.to_be_bytes());
        raw.extend_from_slice(&0xAABBCCDDu32.to_be_bytes());
        raw.extend_from_slice(&0x00010203u32.to_be_bytes());
        raw.extend_from_slice(&0x0042u16.to_be_bytes());
        let hex: String = raw.iter().map(|b| format!("{:02X}", b)).collect();
        assert_eq!(super::get_ip_from_id(&hex).unwrap(), vec![10, 0, 0, 5]);
        assert_eq!(super::get_pid_from_id(&hex).unwrap(), 0x1234);
        assert_eq!(super::get_ip_str_from_id(&hex).unwrap(), "10.0.0.5");

        // 非法/过短 → Err（Java 侧抛错）
        assert!(super::get_ip_from_id("ZZ").is_err());
        assert!(super::get_ip_from_id("AABB").is_err());
        assert!(super::get_pid_from_id("AABB").is_err());

        // createFakeIP 形状：4 字节（当前毫秒 BE 后 4 字节）
        let fake = super::create_fake_ip();
        assert_eq!(fake.len(), 4);
    }

    /// Java: `getNearlyTimeFromID`（63-90 行）——可变段 span 还原创建时间；
    /// 月初回退分支 pin 住；UTC 偏差见方法注。
    #[test]
    fn nearly_time_from_id_matches_java() {
        // span = 1_234_567ms 的手工 ID（FIX 任意 10 字节 + span + seq）
        let mut raw = vec![10u8, 0, 0, 5, 0, 1, 2, 3, 4, 5];
        raw.extend_from_slice(&1_234_567u32.to_be_bytes());
        raw.extend_from_slice(&1u16.to_be_bytes());
        let hex: String = raw.iter().map(|b| format!("{:02X}", b)).collect();
        // now 取同月月中：月初 + span < now → 直接相加
        let nov1 = days_from_civil(2026, 11, 1) * 86_400_000;
        let oct1 = days_from_civil(2026, 10, 1) * 86_400_000;
        let now = nov1 + 10_000_000;
        let t = nearly_time_from_id_at(&hex, now).expect("valid test id");
        assert_eq!(t, nov1 + 1_234_567);
        // now 取月初（月初 + span >= now）→ 回退上月
        let early = nov1 + 100;
        let t2 = nearly_time_from_id_at(&hex, early).expect("valid test id");
        assert_eq!(t2, oct1 + 1_234_567);
        // 真实 ID：反查落在 [本月初, now] 内
        let real = super::create_uniq_id();
        let rt = super::get_nearly_time_from_id(&real).expect("real id");
        let now_ms = super::now_millis();
        assert!(rt <= now_ms);
        assert!(now_ms - rt < 32 * 86_400_000);
    }

    /// Java: MessageExt 读面（MessageExt.java:112-246）——getter/setter 对。
    #[test]
    fn message_ext_read_face_matches_java() {
        let born = SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 2), 8080);
        let mut ext = super::MessageExt::new("T", b"b".to_vec(), born);
        assert_eq!(ext.get_broker_name(), None);
        ext.set_broker_name("broker-a".to_string());
        assert_eq!(ext.get_broker_name().map(|s| s.as_str()), Some("broker-a"));
        ext.set_queue_id(3);
        assert_eq!(ext.get_queue_id(), 3);
        ext.set_queue_offset(42);
        assert_eq!(ext.get_queue_offset(), 42);
        ext.set_commit_log_offset(1024);
        assert_eq!(ext.get_commit_log_offset(), 1024);
        ext.set_store_size(128);
        assert_eq!(ext.get_store_size(), 128);
        ext.set_sys_flag(4);
        assert_eq!(ext.get_sys_flag(), 4);
        ext.set_born_timestamp(100);
        assert_eq!(ext.get_born_timestamp(), 100);
        ext.set_store_timestamp(200);
        assert_eq!(ext.get_store_timestamp(), 200);
        ext.set_msg_id("MSGID".to_string());
        assert_eq!(ext.get_msg_id(), "MSGID");
        ext.set_body_crc(12345);
        assert_eq!(ext.get_body_crc(), 12345);
        ext.set_reconsume_times(2);
        assert_eq!(ext.get_reconsume_times(), 2);
        ext.set_prepared_transaction_offset(512);
        assert_eq!(ext.get_prepared_transaction_offset(), 512);
        // getBornHostString：IP 字面量
        assert_eq!(ext.get_born_host_string(), "192.168.1.2");
    }

    /// Java: `messageProperties2String` 完整语义（MessageDecoder.java:411-447）——
    /// 已收敛实现的行为 pin 住：null（None）跳过、末尾分隔符删除。
    /// 注：本实现签名取 `HashMap<String, Option<String>>` 以承载 Java 的 null 值，
    /// 非 null 路径与 `encode_properties` 逐字节一致（见下断言）。
    #[test]
    fn message_properties_to_string_pins_java_semantics() {
        let mut opt = HashMap::new();
        opt.insert("A".to_string(), Some("1".to_string()));
        opt.insert("B".to_string(), None);
        let s = super::message_properties_to_string(&opt);
        assert_eq!(s, format!("A{}1", PROPERTY_NAME_VALUE_SEPARATOR));
        // 非 null 路径与 encode_properties 同构
        let mut plain = HashMap::new();
        plain.insert("A".to_string(), "1".to_string());
        assert_eq!(
            super::encode_properties(&plain),
            s.clone().into_bytes()
        );
        // 空表 → 空串（Java sb.length()==0 即返回 ""）
        let empty: HashMap<String, Option<String>> = HashMap::new();
        assert_eq!(super::message_properties_to_string(&empty), "");
    }
}
