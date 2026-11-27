//! 事务消息 —— 1:1 对齐 `org.apache.rocketmq.store.transaction`
//!
//! | Rust 项 | Java 对应 |
//! |---|---|
//! | `transactional_message_util` 常量/函数 | `TransactionalMessageUtil`（`REMOVETAG`/`charset`/`buildHalfTopic`/`buildOpTopic`/`buildConsumerGroup`） |
//! | `TransactionalMessageBridge` | `TransactionalMessageBridge`（半消息改写 + 半/op 拉取 + op 标记写入） |
//! | `TransactionalMessageService` | `TransactionalMessageServiceImpl`（prepare/commit/rollback/delete/check） |
//! | `EndTransactionRequestHeader` | `EndTransactionRequestHeader`（7 字段，生产者 `endTransaction` / 回查 `processTransactionState` 共用） |
//! | `OperationResult` | `OperationResult`（`prepareMessage` + 回码） |
//!
//! 字节约定（与 Java 一致）：半 topic `RMQ_SYS_TRANS_HALF_TOPIC`、op topic
//! `RMQ_SYS_TRANS_OP_HALF_TOPIC`（见 `topic_validator`）；事务类型位按
//! `MessageSysFlag` 2-bit 字段（NOT=0/PREPARED=4/COMMIT=8/ROLLBACK=12）。
//!
//! 调用链对齐：
//! ```text
//! Java:  SendMessageProcessor --PREPARED--> TransactionalMessageService.prepareMessage
//!        --> bridge.asyncPutMessage(parseHalfMessageInner(msgInner))
//!        EndTransactionProcessor --COMMIT--> commitMessage/commitLogOffset 定位半消息
//!        --> endMessageTransaction(REAL_TOPIC/REAL_QID 还原) --> sendFinalMessage(putMessage)
//!        --> deletePrepareMessage(写 op REMOVETAG)；--ROLLBACK--> 仅 op 标记。
//! 本项目: send_message_processor 透传 sysFlag；CommitLog#putMessage  prologue
//!        按 PREPARED 位做同一 half 改写（见 commit_log.rs）；commit/rollback
//!        经 broker/processor.rs#end_transaction_processor 走本模块 service。
//! ```

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, AtomicI32, Ordering},
    Arc, Mutex,
};

use crate::common::message::{
    message_const, message_sys_flag, encode_properties, now_millis, tags_string_to_tags_code,
    MessageExt, MessageExtBrokerInner,
};
use crate::common::mix_all::CID_SYS_RMQ_TRANS;
use crate::common::topic_validator::{
    RMQ_SYS_TRANS_HALF_TOPIC, RMQ_SYS_TRANS_OP_HALF_TOPIC,
};
use crate::remoting::command::CommandCustomHeader;
use super::commit_log::{PutMessageResult, PutMessageStatus};
use super::default_message_store::{DefaultMessageStore, GetMessageStatus};

// ---------------------------------------------------------------------------
// TransactionalMessageUtil —— 对齐
// `org.apache.rocketmq.broker.transaction.TransactionalMessageUtil`
// ---------------------------------------------------------------------------

/// Java: `TransactionalMessageUtil#REMOVETAG` (`"d"`) —— op 队列删除标记 tag
pub const REMOVETAG: &str = "d";

/// Java: `TransactionalMessageUtil#charset` (`Charset.forName("utf-8")`) ——
/// 半/op 消息编解码字符集。本项目 String 即 UTF-8，无需显式 charset 对象。
pub const TRANSACTION_CHARSET: &str = "utf-8";

/// Java: `TransactionalMessageUtil#buildOpTopic()` ——
/// `TopicValidator.RMQ_SYS_TRANS_OP_HALF_TOPIC`
pub fn build_op_topic() -> &'static str {
    RMQ_SYS_TRANS_OP_HALF_TOPIC
}

/// Java: `TransactionalMessageUtil#buildHalfTopic()` ——
/// `TopicValidator.RMQ_SYS_TRANS_HALF_TOPIC`
pub fn build_half_topic() -> &'static str {
    RMQ_SYS_TRANS_HALF_TOPIC
}

/// Java: `TransactionalMessageUtil#buildConsumerGroup()` —— `MixAll.CID_SYS_RMQ_TRANS`
pub fn build_consumer_group() -> &'static str {
    CID_SYS_RMQ_TRANS
}

// ---------------------------------------------------------------------------
// MessageQueue —— 对齐 `org.apache.rocketmq.common.message.MessageQueue`
// ---------------------------------------------------------------------------

/// Java: `MessageQueue(topic, brokerName, queueId)` —— half/op 队列定位键
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MessageQueue {
    pub topic: String,
    pub broker_name: String,
    pub queue_id: i32,
}

impl MessageQueue {
    pub fn new(topic: &str, broker_name: &str, queue_id: i32) -> Self {
        Self {
            topic: topic.to_string(),
            broker_name: broker_name.to_string(),
            queue_id,
        }
    }
}

// ---------------------------------------------------------------------------
// EndTransactionRequestHeader —— 对齐
// `org.apache.rocketmq.common.protocol.header.EndTransactionRequestHeader`
// ---------------------------------------------------------------------------

/// Java 头 7 字段（`EndTransactionRequestHeader.java` 4.9.2 原文）：
/// 生产者本地事务执行后 `endTransaction()`（`fromTransactionCheck=false`）与
/// broker 回查 `processTransactionState`（`fromTransactionCheck=true`）共用。
#[derive(Debug, Clone, PartialEq)]
pub struct EndTransactionRequestHeader {
    /// Java: `producerGroup`
    pub producer_group: String,
    /// Java: `tranStateTableOffset` —— 半消息队列 offset（= sendResult.queueOffset）
    pub tran_state_table_offset: i64,
    /// Java: `commitLogOffset` —— 半消息 commitlog 偏移（= 解码 msgId 的 offset 部分）
    pub commit_log_offset: i64,
    /// Java: `commitOrRollback` —— `MessageSysFlag` 事务类型值（NOT/PREPARED/COMMIT/ROLLBACK）
    pub commit_or_rollback: i32,
    /// Java: `fromTransactionCheck` —— true = 回查应答，false = 生产者本地事务结束
    pub from_transaction_check: bool,
    /// Java: `transactionId` —— `UNIQ_CLIENT_MESSAGE_ID_KEYIDX` 属性或 msgId
    pub transaction_id: String,
    /// Java: `msgId` —— sendResult.msgId / uniqKey
    pub msg_id: String,
}

impl EndTransactionRequestHeader {
    pub fn new(
        producer_group: &str,
        tran_state_table_offset: i64,
        commit_log_offset: i64,
        commit_or_rollback: i32,
        from_transaction_check: bool,
        transaction_id: &str,
        msg_id: &str,
    ) -> Self {
        Self {
            producer_group: producer_group.to_string(),
            tran_state_table_offset,
            commit_log_offset,
            commit_or_rollback,
            from_transaction_check,
            transaction_id: transaction_id.to_string(),
            msg_id: msg_id.to_string(),
        }
    }

    /// 从 RemotingCommand extFields 解码（Java:
    /// `decodeCommandCustomHeader` 反射填充同名字段 + `checkFields()`）。
    /// - `@CFNotNull` 5 字段（producerGroup/tranStateTableOffset/
    ///   commitLogOffset/commitOrRollback/msgId）缺失或数值解析失败 →
    ///   `Err`（Java: `RemotingCommandException`，processor 侧映射 SYSTEM_ERROR）；
    /// - `commitOrRollback ∉ {NOT, COMMIT, ROLLBACK}` →
    ///   `Err("commitOrRollback field wrong")`（`checkFields` 47-61 行原文）。
    /// - `transactionId` 无注解（nullable）、`fromTransactionCheck` 默认为 false。
    pub fn from_ext_fields(fields: &HashMap<String, String>) -> Result<Self, String> {
        let required = |k: &str| {
            fields
                .get(k)
                .cloned()
                .ok_or_else(|| format!("{} is null", k))
        };
        let producer_group = required("producerGroup")?;
        let tran_state_table_offset: i64 = required("tranStateTableOffset")?
            .parse()
            .map_err(|_| "tranStateTableOffset format wrong".to_string())?;
        let commit_log_offset: i64 = required("commitLogOffset")?
            .parse()
            .map_err(|_| "commitLogOffset format wrong".to_string())?;
        let commit_or_rollback: i32 = required("commitOrRollback")?
            .parse()
            .map_err(|_| "commitOrRollback format wrong".to_string())?;
        let msg_id = required("msgId")?;
        let header = Self {
            producer_group,
            tran_state_table_offset,
            commit_log_offset,
            commit_or_rollback,
            from_transaction_check: fields.get("fromTransactionCheck").map(|s| s == "true").unwrap_or(false),
            transaction_id: fields.get("transactionId").cloned().unwrap_or_default(),
            msg_id,
        };
        // Java: decodeCommandCustomHeader 末尾 objectHeader.checkFields()
        // （RemotingCommand.java:286 行）。
        header.check_fields()?;
        Ok(header)
    }

    /// Java: `RemotingCommand#createRequestCommand(END_TRANSACTION, header)` 的
    /// 反射装配（`makeCustomHeaderToNet`）—— 把 7 字段写成 extFields 字符串
    /// （long/bool 均为十进制/`true` 文本；`transactionId` 为空时同样写出，
    /// 与 Java 反射对 null 的处理一致可观测）。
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
        fields.insert(
            "fromTransactionCheck".to_string(),
            self.from_transaction_check.to_string(),
        );
        fields.insert("transactionId".to_string(), self.transaction_id.clone());
        fields.insert("msgId".to_string(), self.msg_id.clone());
        fields
    }
}

impl CommandCustomHeader for EndTransactionRequestHeader {
    /// Java: `checkFields()`（`EndTransactionRequestHeader.java:47-61` 行）——
    /// 精确相等判定（`== NOT/COMMIT/ROLLBACK`，非掩码读取；99 等非法值抛
    /// `RemotingCommandException("commitOrRollback field wrong")`）。
    fn check_fields(&self) -> Result<(), String> {
        if self.commit_or_rollback != message_sys_flag::TRANSACTION_NOT_TYPE
            && self.commit_or_rollback != message_sys_flag::TRANSACTION_COMMIT_TYPE
            && self.commit_or_rollback != message_sys_flag::TRANSACTION_ROLLBACK_TYPE
        {
            return Err("commitOrRollback field wrong".to_string());
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// CheckTransactionStateRequestHeader —— 对齐
// `org.apache.rocketmq.common.protocol.header.CheckTransactionStateRequestHeader`
// ---------------------------------------------------------------------------

/// Java 头 5 字段（`CheckTransactionStateRequestHeader.java` 4.9.2 原文）：
/// broker 回查 direction（`CHECK_TRANSACTION_STATE`=39）由
/// `AbstractTransactionalMessageCheckListener#sendCheckMessage` 装配、
/// `ClientRemotingProcessor#checkTransactionState` 解码。
#[derive(Debug, Clone, PartialEq)]
pub struct CheckTransactionStateRequestHeader {
    /// Java: `tranStateTableOffset`（`@CFNotNull`）—— 半消息 queueOffset
    pub tran_state_table_offset: i64,
    /// Java: `commitLogOffset`（`@CFNotNull`）—— 半消息 commitlog 偏移
    pub commit_log_offset: i64,
    /// Java: `msgId` —— `UNIQ_CLIENT_MESSAGE_ID_KEYIDX` 属性
    /// （`sendCheckMessage` 63 行：`setMsgId(getUserProperty(...))`，
    /// 缺属性时 Java 为 null，本项目记为空串）
    pub msg_id: String,
    /// Java: `transactionId` —— 与 msgId 同值
    /// （64 行：`setTransactionId(getMsgId())`；同上缺属性即空串）
    pub transaction_id: String,
    /// Java: `offsetMsgId` —— `msgExt.getMsgId()`（CommitLog 定位串）
    pub offset_msg_id: String,
}

impl CheckTransactionStateRequestHeader {
    pub fn new(
        tran_state_table_offset: i64,
        commit_log_offset: i64,
        msg_id: &str,
        transaction_id: &str,
        offset_msg_id: &str,
    ) -> Self {
        Self {
            tran_state_table_offset,
            commit_log_offset,
            msg_id: msg_id.to_string(),
            transaction_id: transaction_id.to_string(),
            offset_msg_id: offset_msg_id.to_string(),
        }
    }

    /// 从 RemotingCommand extFields 解码（Java:
    /// `decodeCommandCustomHeader` 反射填充同名字段）。
    /// - `tranStateTableOffset`/`commitLogOffset` 为 `@CFNotNull` Long：
    ///   缺失或数值非法 → `Err`（Java 反射填充时抛 `RemotingCommandException`）；
    /// - `checkFields()` 为空实现（37-38 行原文即空方法）——此处不做任何
    ///   值校验（与 `EndTransactionRequestHeader` 的精确相等判定不同）。
    pub fn from_ext_fields(fields: &HashMap<String, String>) -> Result<Self, String> {
        let required = |k: &str| {
            fields
                .get(k)
                .cloned()
                .ok_or_else(|| format!("{} is null", k))
        };
        let tran_state_table_offset: i64 = required("tranStateTableOffset")?
            .parse()
            .map_err(|_| "tranStateTableOffset format wrong".to_string())?;
        let commit_log_offset: i64 = required("commitLogOffset")?
            .parse()
            .map_err(|_| "commitLogOffset format wrong".to_string())?;
        let header = Self {
            tran_state_table_offset,
            commit_log_offset,
            msg_id: fields.get("msgId").cloned().unwrap_or_default(),
            transaction_id: fields.get("transactionId").cloned().unwrap_or_default(),
            offset_msg_id: fields.get("offsetMsgId").cloned().unwrap_or_default(),
        };
        // Java: decodeCommandCustomHeader 末尾 objectHeader.checkFields()
        // （空实现，CheckTransactionStateRequestHeader.java:37-38 行）。
        header.check_fields()?;
        Ok(header)
    }

    /// Java: `createRequestCommand(CHECK_TRANSACTION_STATE, header)` 的反射
    /// 装配（long 字段十进制文本；String 缺值即空串）。
    pub fn to_ext_fields(&self) -> HashMap<String, String> {
        let mut fields = HashMap::new();
        fields.insert(
            "tranStateTableOffset".to_string(),
            self.tran_state_table_offset.to_string(),
        );
        fields.insert(
            "commitLogOffset".to_string(),
            self.commit_log_offset.to_string(),
        );
        fields.insert("msgId".to_string(), self.msg_id.clone());
        fields.insert("transactionId".to_string(), self.transaction_id.clone());
        fields.insert("offsetMsgId".to_string(), self.offset_msg_id.clone());
        fields
    }
}

impl CommandCustomHeader for CheckTransactionStateRequestHeader {
    /// Java: `checkFields()` 为空实现（`CheckTransactionStateRequestHeader.java:37-38`
    /// 行原文即空方法）—— 不做任何值校验（与 `EndTransactionRequestHeader`
    /// 的精确相等判定不同）。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// OperationResult —— 对齐 `org.apache.rocketmq.broker.transaction.OperationResult`
// ---------------------------------------------------------------------------

/// Java: `OperationResult` 回码（本项目节选 SUCCESS / SYSTEM_ERROR 两码，
/// 对齐 `TransactionalMessageServiceImpl#getHalfMessageByOffset` 的两出口）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationResultCode {
    Success,
    SystemError,
}

/// Java: `OperationResult{prepareMessage, responseCode, responseRemark}`
#[derive(Debug, Clone)]
pub struct OperationResult {
    pub code: OperationResultCode,
    pub remark: Option<String>,
    /// Java: `prepareMessage` —— `lookMessageByOffset` 取回的半消息原文
    pub prepare_message: Option<MessageExt>,
}

impl OperationResult {
    pub fn success(msg: MessageExt) -> Self {
        Self {
            code: OperationResultCode::Success,
            remark: None,
            prepare_message: Some(msg),
        }
    }

    pub fn system_error(remark: &str) -> Self {
        Self {
            code: OperationResultCode::SystemError,
            remark: Some(remark.to_string()),
            prepare_message: None,
        }
    }

    pub fn is_success(&self) -> bool {
        self.code == OperationResultCode::Success
    }
}

// ---------------------------------------------------------------------------
// TransactionalMessageBridge —— 对齐
// `org.apache.rocketmq.broker.transaction.TransactionalMessageBridge`
// ---------------------------------------------------------------------------

/// Java: 桥接 `BrokerController` + `MessageStore`（半/op 读写、offset 提交）。
/// std-only 版持有 `Arc<DefaultMessageStore>` + broker 名（`fetchMessageQueues`
/// 的 `brokerName = brokerConfig.getBrokerName()`）+ 内存 offset 表
/// （`ConsumerOffsetManager` 的进程内 stand-in：`commitOffset`/`queryOffset`）。
pub struct TransactionalMessageBridge {
    /// Java: `BrokerController#getMessageStore` 侧 store
    pub store: Arc<DefaultMessageStore>,
    /// Java: `brokerConfig.getBrokerName()`（`fetchMessageQueues` 装配用）
    pub broker_name: String,
    /// Java: `ConsumerOffsetManager` 的 `(group, topic, queueId) -> offset` 表
    /// （group 恒为 `build_consumer_group()`，此处 key 省略 group）
    consume_offsets: Mutex<HashMap<(String, i32), i64>>,
    /// Java: `TopicConfig#getReadQueueNums` —— `fetchMessageQueues` 按
    /// `selectTopicConfig(topic)` 非空且 `readQueueNums>0` 组装 `0..N-1`
    /// 队列；本移植无 TopicConfig，bridge 上参数化，默认 1（单测直行），
    /// `set_read_queue_nums` 调大多队列。
    read_queue_nums: AtomicI32,
}

impl TransactionalMessageBridge {
    /// Java: `TransactionalMessageBridge(BrokerController, MessageStore)` ——
    /// 派生 `storeHost`（本项目免网络地址，仅保留 broker 名）。
    pub fn new(store: Arc<DefaultMessageStore>, broker_name: &str) -> Self {
        Self {
            store,
            broker_name: broker_name.to_string(),
            consume_offsets: Mutex::new(HashMap::new()),
            read_queue_nums: AtomicI32::new(1),
        }
    }

    /// Java: `TopicConfig#setReadQueueNums` 对等 —— 调整回查覆盖的 half/op 队列数。
    pub fn set_read_queue_nums(&self, n: i32) {
        self.read_queue_nums.store(n, Ordering::SeqCst);
    }

    /// Java: `fetchConsumeOffset(MessageQueue)` ——
    /// `queryOffset(buildConsumerGroup(), topic, queueId)`；-1（从未提交）
    /// 时回退 `store.getMinOffsetInQueue(topic, queueId)`。回查线程恢复扫描用。
    pub fn fetch_consume_offset(&self, mq: &MessageQueue) -> i64 {
        let table = self.consume_offsets.lock().unwrap();
        if let Some(off) = table.get(&(mq.topic.clone(), mq.queue_id)) {
            return *off;
        }
        drop(table);
        // Java: queryOffset 无记录返回 -1 → 回退 minOffset
        self.store
            .get_min_offset_in_queue(&mq.topic, mq.queue_id)
    }

    /// Java: `fetchMessageQueues(topic)`（TransactionalMessageBridge 60-117 行）——
    /// `selectTopicConfig(topic)` 非空且 `readQueueNums>0` 时组装 `queueId=0..N-1`
    /// 的集合；无配置返回空集。`read_queue_nums<=0` 即空集（Java 同）。
    pub fn fetch_message_queues(&self, topic: &str) -> HashSet<MessageQueue> {
        let mut set = HashSet::new();
        let n = self.read_queue_nums.load(Ordering::SeqCst);
        if n > 0 {
            for i in 0..n {
                set.insert(MessageQueue::new(topic, &self.broker_name, i));
            }
        }
        set
    }

    /// Java: `updateConsumeOffset(MessageQueue, offset)` ——
    /// `commitOffset(storeHost, buildConsumerGroup(), topic, queueId, offset)`。
    /// 持久化 half/op 回查进度。
    pub fn update_consume_offset(&self, mq: &MessageQueue, offset: i64) {
        self.consume_offsets
            .lock()
            .unwrap()
            .insert((mq.topic.clone(), mq.queue_id), offset);
    }

    /// Java: `ConsumerOffsetManager#configFilePath` ——
    /// `StorePathConfigHelper.getConsumerOffsetPath(root)` =
    /// `<root>/config/consumerOffset.json`（4.9.2 原文该 helper 返回此形）。
    pub fn consume_offset_path(&self) -> PathBuf {
        self.store
            .config
            .store_path_root_dir
            .join("config")
            .join("consumerOffset.json")
    }

    /// Java: `ConsumerOffsetManager#encode` ——
    /// `{"offsetTable":{group:{topic:{queue:offset}}}}` 三层嵌套
    /// （group 恒为 `build_consumer_group()`）。topic/queue 升序写出。
    pub fn encode_consume_offsets(&self) -> String {
        let table = self.consume_offsets.lock().unwrap();
        let mut by_topic: HashMap<&str, Vec<(i32, i64)>> = HashMap::new();
        for ((topic, qid), off) in table.iter() {
            by_topic.entry(topic.as_str()).or_default().push((*qid, *off));
        }
        let mut names: Vec<&str> = by_topic.keys().copied().collect();
        names.sort_unstable();
        let mut parts = Vec::new();
        for t in names {
            let mut qs = by_topic.remove(t).unwrap_or_default();
            qs.sort_by_key(|(q, _)| *q);
            let qp = qs
                .iter()
                .map(|(q, o)| format!("\"{}\":{}", q, o))
                .collect::<Vec<_>>()
                .join(",");
            parts.push(format!("\"{}\":{{{}}}", t, qp));
        }
        format!(
            "{{\"offsetTable\":{{\"{}\":{{{}}}}}}}",
            build_consumer_group(),
            parts.join(",")
        )
    }

    /// Java: `ConsumerOffsetManager#decode` —— fromJson 后 `offsetTable.putAll`
    /// （合并）。空白串 → true 无操作；结构/数字非法 → false
    /// （Java 抛异常 → ConfigManager.load 走 loadBak）。
    pub fn decode_consume_offsets(&self, json_string: &str) -> bool {
        if json_string.trim().is_empty() {
            return true;
        }
        match parse_consumer_offset_json(json_string) {
            Some(entries) => {
                let mut table = self.consume_offsets.lock().unwrap();
                for (k, v) in entries {
                    table.insert(k, v);
                }
                true
            }
            None => false,
        }
    }

    /// Java: `ConfigManager#persist` —— encode 写主文件（只写主文件）。
    pub fn persist_consume_offsets(&self) -> bool {
        let path = self.consume_offset_path();
        if let Some(dir) = path.parent() {
            if std::fs::create_dir_all(dir).is_err() {
                return false;
            }
        }
        std::fs::write(&path, self.encode_consume_offsets()).is_ok()
    }

    /// Java: `ConfigManager#load/loadBak` —— 缺文件 → 空表 true（首启）；
    /// 主文件损坏 → `.bak` 回退；`.bak` 也坏 → false。
    pub fn load_consume_offsets(&self) -> bool {
        let path = self.consume_offset_path();
        match std::fs::read_to_string(&path) {
            Ok(s) if !s.is_empty() => {
                if self.decode_consume_offsets(&s) {
                    return true;
                }
            }
            _ => {}
        }
        match std::fs::read_to_string(path.with_extension("json.bak")) {
            Ok(s) if !s.is_empty() => self.decode_consume_offsets(&s),
            _ => true,
        }
    }

    /// Java: `getHalfMessage(queueId, offset, nums)` ——
    /// `getMessage(group=CID_RMQ_SYS_TRANS, topic=HALF, sub=*)` 糖。
    /// Java: store 关停/不可读时 `getMessage` 可 null；此处 `None` 透传，
    /// 由 `fill_op_remove_map`/`get_half_msg` 按"空拉取"处理。
    pub fn get_half_message(
        &self,
        queue_id: i32,
        offset: i64,
        nums: u32,
    ) -> Option<super::default_message_store::GetMessageResult> {
        self.store
            .get_message(build_half_topic(), queue_id, offset, nums)
    }

    /// Java: `getOpMessage(queueId, offset, nums)` —— 同上，topic=OP。
    pub fn get_op_message(
        &self,
        queue_id: i32,
        offset: i64,
        nums: u32,
    ) -> Option<super::default_message_store::GetMessageResult> {
        self.store
            .get_message(build_op_topic(), queue_id, offset, nums)
    }

    /// Java: `parseHalfMessageInner(MessageExtBrokerInner)`（203-213 行）——
    /// 1) 备份 `REAL_TOPIC`/`REAL_QID`；2) `sysFlag` 事务位清零为 NOT_TYPE
    /// （半消息对普通消费者不可见）；3) topic 改写 half、queueId=0；
    /// 4) 属性串重编码（`messageProperties2String`）。
    pub fn parse_half_message_inner(inner: &mut MessageExtBrokerInner) {
        let orig_topic = inner.message_ext.message.topic.clone();
        let orig_queue_id = inner.message_ext.queue_id;
        // Java: MessageAccessor.putProperty(msgInner, REAL_TOPIC, topic)
        inner
            .message_ext
            .message
            .set_property(message_const::PROPERTY_REAL_TOPIC, &orig_topic);
        // Java: putProperty(REAL_QID, String.valueOf(queueId))
        inner
            .message_ext
            .message
            .set_property(
                message_const::PROPERTY_REAL_QUEUE_ID,
                &orig_queue_id.to_string(),
            );
        // Java: setSysFlag(resetTransactionValue(sysFlag, TRANSACTION_NOT_TYPE))
        inner.message_ext.sys_flag = message_sys_flag::reset_transaction_value(
            inner.message_ext.sys_flag,
            message_sys_flag::TRANSACTION_NOT_TYPE,
        );
        // Java: setTopic(buildHalfTopic()); setQueueId(0)
        inner.message_ext.message.topic = build_half_topic().to_string();
        inner.message_ext.queue_id = 0;
        // Java: setPropertiesString(messageProperties2String(properties))
        // （parseHalf 不碰 tagsCode：Java 侧 inner 构造时已定，此处沿用）
        inner.bytes_props = encode_properties(&inner.message_ext.message.properties);
    }

    /// Java: `putHalfMessage(MessageExtBrokerInner)` ——
    /// `store.putMessage(parseHalfMessageInner(msgInner))`（PREPARE 写半队列）。
    pub fn put_half_message(&self, mut message_inner: MessageExtBrokerInner) -> PutMessageResult {
        Self::parse_half_message_inner(&mut message_inner);
        let r = self.store.put_message(&mut message_inner);
        self.store.dispatch_commit_log();
        r
    }

    /// Java: `asyncPutHalfMessage` —— 异步变体；std-only 无运行时，
    /// 同步等价（调用形状保留 `async` 语义的同名入口）。
    pub fn async_put_half_message(
        &self,
        message_inner: MessageExtBrokerInner,
    ) -> PutMessageResult {
        self.put_half_message(message_inner)
    }

    /// Java: `putOpMessage(MessageExt, opType)` —— `opType==REMOVETAG("d")` 时
    /// `addRemoveTagInTransactionOp` 写 op 标记；其他 opType 返回 true（无操作）。
    pub fn put_op_message(&self, message_ext: &MessageExt, op_type: &str) -> bool {
        if op_type == REMOVETAG {
            self.add_remove_tag_in_transaction_op(message_ext)
        } else {
            true
        }
    }

    /// Java: `putMessageReturnResult(MessageExtBrokerInner)` ——
    /// 直接 `store.putMessage`（commit 路径需原始回码，不做 half 改写）。
    pub fn put_message_return_result(
        &self,
        message_inner: MessageExtBrokerInner,
    ) -> PutMessageResult {
        let mut inner = message_inner;
        let r = self.store.put_message(&mut inner);
        self.store.dispatch_commit_log();
        r
    }

    /// Java: `putMessage(MessageExtBrokerInner) -> boolean` —— PUT_OK 即 true。
    pub fn put_message(&self, message_inner: MessageExtBrokerInner) -> bool {
        matches!(
            self.put_message_return_result(message_inner).status,
            PutMessageStatus::Ok
        )
    }

    /// Java: `renewHalfMessageInner(MessageExt)`（257-273 行）—— 新 inner 只拷贝
    /// topic/body/queueId/msgId/sysFlag/tags/tagsCode/属性串/born 时间戳/
    /// bornHost/storeHost，`waitStoreMsgOK=false`；flag/reconsumeTimes/
    /// storeTimestamp 保持 fresh 内新的零值（Java 从不拷贝这三项）。
    /// （msgId：Java `setMsgId`；本项目 UNIQ_KEY 在属性串里随属性整体克隆。）
    pub fn renew_half_message_inner(msg_ext: &MessageExt) -> MessageExtBrokerInner {
        let mut ext = MessageExt::new(
            &msg_ext.message.topic,
            msg_ext.message.body.clone(),
            msg_ext.born_host,
        );
        ext.queue_id = msg_ext.queue_id;
        ext.sys_flag = msg_ext.sys_flag;
        ext.message.properties = msg_ext.message.properties.clone();
        ext.born_timestamp = msg_ext.born_timestamp;
        ext.store_host = msg_ext.store_host;
        // tagsCode 按当前 TAGS 属性重算（Java: tagsString2tagsCode）
        let tags_code = ext
            .message
            .properties
            .get(message_const::PROPERTY_TAGS)
            .map(|t| tags_string_to_tags_code(t))
            .unwrap_or(0);
        let bytes_props = encode_properties(&ext.message.properties);
        MessageExtBrokerInner {
            message_ext: ext,
            bytes_props,
            tags_code,
            wait_store_msg_ok: false,
        }
    }

    /// Java: `renewImmunityHalfMessageInner(MessageExt)`（`renewImmunityTimer`
    /// 等价）—— `renewHalfMessageInner` + 透传/回填 `PREPARED_QUEUE_OFFSET`
    /// 检查点（无该属性时取 `queueOffset`），重编码属性串。
    pub fn renew_immunity_half_message_inner(msg_ext: &MessageExt) -> MessageExtBrokerInner {
        let mut inner = Self::renew_half_message_inner(msg_ext);
        let prepared = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET)
            .cloned()
            .unwrap_or_else(|| msg_ext.queue_offset.to_string());
        inner.message_ext.message.set_property(
            message_const::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET,
            &prepared,
        );
        inner.bytes_props = encode_properties(&inner.message_ext.message.properties);
        inner
    }

    /// Java: `lookMessageByOffset(commitLogOffset)` —— `store.lookMessageByOffset`
    /// 取半消息原文（commit 定位用）。
    pub fn look_message_by_offset(&self, commit_log_offset: i64) -> Option<MessageExt> {
        self.store.commit_log.get_message(commit_log_offset)
    }

    // -- 私有助手：对齐 bridge 尾部 private 方法 -----------------------------

    /// Java 私有 `makeOpMessageInner(message, messageQueue)`（275-291 行）：
    /// topic/body/queueId/tags/tagsCode/sysFlag=0/属性串/born-host/store-host，
    /// `waitStoreMsgOK=false`；注意 284 行 `setPropertiesString` 在 289 行
    /// `setUniqID` 之前—— 编码进 CommitLog 的属性串**不含 UNIQ_KEY**
    /// （289 行只进内存属性 map，不刷新已冻结的属性串）。
    fn make_op_message_inner(&self, half_queue_offset: i64, half_queue_id: i32) -> MessageExtBrokerInner {
        use std::net::{Ipv4Addr, SocketAddrV4};
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(build_op_topic(), half_queue_offset.to_string().into_bytes(), host);
        ext.queue_id = half_queue_id;
        ext.sys_flag = 0;
        ext.message
            .set_property(message_const::PROPERTY_TAGS, REMOVETAG);
        let mut inner = MessageExtBrokerInner::from_ext(ext);
        // Java: op 消息 tagsCode 按 REMOVETAG tag 计
        inner.tags_code = tags_string_to_tags_code(REMOVETAG);
        // Java 284 行：属性串先冻结（此时无 UNIQ_KEY）——落盘字节恒无 UNIQ_KEY。
        inner.bytes_props = encode_properties(&inner.message_ext.message.properties);
        // Java 289 行：`setUniqID` 只进内存 map（broker 内建消息同样调用）；
        // 已冻结的 bytes_props 不受影响（`op_message_bytes_have_no_uniq_key` 锁定）。
        crate::common::message::set_uniq_id(&mut inner.message_ext.message);
        inner.wait_store_msg_ok = false;
        inner
    }

    /// Java 私有 `addRemoveTagInTransactionOp(MessageExt)` —— 以 half 的
    /// queueOffset 为 body 建 op 消息并 `writeOp`。
    fn add_remove_tag_in_transaction_op(&self, message_ext: &MessageExt) -> bool {
        let op_inner = self.make_op_message_inner(message_ext.queue_offset, message_ext.queue_id);
        self.write_op(op_inner)
    }

    /// Java 私有 `writeOp(MessageQueue halfMQ, Message op)` —— opQueue 与 half
    /// 同 brokerName/queueId、topic=op topic；`putMessage(makeOpMessageInner)`。
    fn write_op(&self, op_inner: MessageExtBrokerInner) -> bool {
        self.put_message(op_inner)
    }
}

/// 在 `text` 中找 `"key"` 后第一个花括号配平的对象，返回其内部文本。
/// （consumerOffset.json 三层嵌套的 std-only 解析支撑；后随未知键不影响。）
fn balanced_object_inner<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let quoted = format!("\"{}\"", key);
    let pos = text.find(&quoted)?;
    let after = text[pos + quoted.len()..].trim_start();
    let after = after.strip_prefix(':')?.trim_start();
    let start = after.find('{')?;
    let mut depth = 0;
    for (i, c) in after[start..].char_indices() {
        match c {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(after[start + 1..start + i].trim());
                }
            }
            _ => {}
        }
    }
    None
}

/// 顶层逗号切分（花括号/字符串内的逗号不切；topic 名按 Java 为普通字符串，
/// 此处不处理转义——与 schedule.rs 的解析器同一约定）。
fn split_top_level(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0;
    let mut in_str = false;
    let mut start = 0;
    for (i, c) in s.char_indices() {
        if in_str {
            if c == '"' {
                in_str = false;
            }
        } else {
            match c {
                '"' => in_str = true,
                '{' => depth += 1,
                '}' => depth -= 1,
                ',' if depth == 0 => {
                    parts.push(s[start..i].trim());
                    start = i + 1;
                }
                _ => {}
            }
        }
    }
    parts.push(s[start..].trim());
    parts
}

/// `{"offsetTable":{"<group>":{"<topic>":{"<qid>":<off>,...},...}}}` 的解析，
/// 返回 `(topic, queueId) -> offset` 条目；group 缺失 → 空表（Java: putAll 空表）。
fn parse_consumer_offset_json(json: &str) -> Option<HashMap<(String, i32), i64>> {
    let outer = balanced_object_inner(json.trim(), "offsetTable")?;
    let group_inner = match balanced_object_inner(outer, build_consumer_group()) {
        Some(g) => g,
        None => return Some(HashMap::new()),
    };
    if group_inner.is_empty() {
        return Some(HashMap::new());
    }
    let mut entries = HashMap::new();
    for pair in split_top_level(group_inner) {
        let (k, v) = pair.split_once(':')?;
        let topic = k.trim().trim_matches('"').to_string();
        let v = v.trim();
        let q_inner = v.strip_prefix('{')?.strip_suffix('}')?.trim();
        if q_inner.is_empty() {
            continue;
        }
        for qp in split_top_level(q_inner) {
            let (qk, qv) = qp.split_once(':')?;
            let qid: i32 = qk.trim().trim_matches('"').parse().ok()?;
            let off: i64 = qv.trim().parse().ok()?;
            entries.insert((topic.clone(), qid), off);
        }
    }
    Some(entries)
}

// ---------------------------------------------------------------------------
// TransactionalMessageService —— 对齐
// `org.apache.rocketmq.broker.transaction.TransactionalMessageServiceImpl`
// ---------------------------------------------------------------------------

/// `fillOpRemoveMap` 的拉取结果（Java: 复用 `PullResult` 的
/// `getMsgFoundList`/`getNextBeginOffset`；此处只取 check 所需两项）。
pub struct OpPullOutcome {
    pub next_begin_offset: i64,
    pub msgs: Vec<MessageExt>,
}

/// `fillOpRemoveMap` 的状态机分支（`check` 推进/保持 op 消费进度的判决）。
/// 对齐 `fillOpRemoveMap` 305-323 行 + bridge 投影 switch。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpPullPlan {
    /// OFFSET_ILLEGAL 系 + NO_MATCHED_MSG → 推进 op 消费进度后返回。
    Advance,
    /// NO_NEW_MSG 系 → 原样返回，进度不变。
    Keep,
    /// FOUND → 解析 op 消息体。
    Found,
}

/// Java: `GetResult`（`broker.transaction.queue` 包独立类）——
/// `{msg, pullResult}`；`check()` 只读 `getMsg()` 与 `getPullResult()` 的
/// status/`nextBeginOffset`，此处取三项的最小投影。
pub struct GetResult {
    /// Java: `msg` —— 半队列拉到的首条（`messageExts.get(0)`）
    pub msg: Option<MessageExt>,
    /// Java: `pullResult.getPullStatus()` —— 仅 `NO_NEW_MSG`
    /// （↔ `GetMessageStatus::NoMessageInQueue`）分支被 `check()` 读取
    pub pull_status: GetMessageStatus,
    /// Java: `pullResult.getNextBeginOffset()` —— 非法 offset 时的跳转目标
    pub next_begin_offset: i64,
}

/// Java: 半消息状态机（本文件无显式枚举，按 op 存在性隐式划分）：
/// PREPARED（half 已写、无 op）→ COMMITTED/ROLLED_BACK（op REMOVETAG 已写，
/// check 经 removeMap 跳过）→ DISCARDED（`needDiscard` 回调丢弃，不重排）
/// → CHECKING（`putBackHalfMsgQueue` 重排 + `resolveHalfMsg` 触发生产者回查）。
pub struct TransactionalMessageService {
    /// Java: 内部 `bridge`（`TransactionalMessageBridge`）
    pub bridge: TransactionalMessageBridge,
    /// Java: `opQueueMap`（`ConcurrentHashMap<MessageQueue, MessageQueue>`）——
    /// half 队列 → op 队列（同 brokerName/queueId，topic 换 op）
    op_queue_map: Mutex<HashMap<MessageQueue, MessageQueue>>,
}

impl TransactionalMessageService {
    /// Java: `open()` 恒 true / `close()` 空实现（此处构造即 open）。
    pub fn new(store: Arc<DefaultMessageStore>, broker_name: &str) -> Self {
        Self {
            bridge: TransactionalMessageBridge::new(store, broker_name),
            op_queue_map: Mutex::new(HashMap::new()),
        }
    }

    /// Java: `asyncPrepareMessage` —— `bridge.asyncPutHalfMessage`（半队列写）。
    pub fn async_prepare_message(
        &self,
        message_inner: MessageExtBrokerInner,
    ) -> PutMessageResult {
        self.bridge.async_put_half_message(message_inner)
    }

    /// Java: `prepareMessage` —— `bridge.putHalfMessage`（同步半队列写）。
    pub fn prepare_message(&self, message_inner: MessageExtBrokerInner) -> PutMessageResult {
        self.bridge.put_half_message(message_inner)
    }

    /// Java: `getHalfMessageByOffset(commitLogOffset)` ——
    /// `bridge.lookMessageByOffset` → `OperationResult{prepareMessage, SUCCESS}`
    /// / `SYSTEM_ERROR("Find prepared transaction message failed")`。
    pub fn get_half_message_by_offset(&self, commit_log_offset: i64) -> OperationResult {
        match self.bridge.look_message_by_offset(commit_log_offset) {
            Some(msg) => OperationResult::success(msg),
            None => OperationResult::system_error("Find prepared transaction message failed"),
        }
    }

    /// Java: `commitMessage(EndTransactionRequestHeader)` —— 仅做半消息定位
    /// （`getHalfMessageByOffset(header.getCommitLogOffset())`）；
    /// 实际还原写与 op 标记由调用方（EndTransaction 处理器）编排。
    pub fn commit_message(&self, header: &EndTransactionRequestHeader) -> OperationResult {
        self.get_half_message_by_offset(header.commit_log_offset)
    }

    /// Java: `rollbackMessage(EndTransactionRequestHeader)` —— 同 commit 的定位语义；
    /// 不写新消息，仅随后 `deletePrepareMessage` 写 op 墓碑。
    pub fn rollback_message(&self, header: &EndTransactionRequestHeader) -> OperationResult {
        self.get_half_message_by_offset(header.commit_log_offset)
    }

    /// Java: `deletePrepareMessage(MessageExt)` ≡ `removeHalfMessage/removeOp` ——
    /// `bridge.putOpMessage(msgExt, REMOVETAG)` 写 op 墓碑（无物理删除）；
    /// true 日志 `Transaction op message write successfully`。
    pub fn delete_prepare_message(&self, msg_ext: &MessageExt) -> bool {
        self.bridge.put_op_message(msg_ext, REMOVETAG)
    }

    /// Java: `checkPrepareMessage(msgExt, header)` —— EndTransaction 提交/回滚前
    /// 重校验（EndTransactionProcessor 129 行）：producerGroup 一致、
    /// queueOffset == tranStateTableOffset、commitLogOffset 一致、msgExt 非空。
    /// 通过返回 `None`，否则返回 SYSTEM_ERROR remark（Java 原文 4 句）。
    pub fn check_prepare_message(
        msg_ext_opt: Option<&MessageExt>,
        header: &EndTransactionRequestHeader,
    ) -> Option<String> {
        let msg = match msg_ext_opt {
            Some(m) => m,
            None => {
                return Some("Find prepared transaction message failed".to_string());
            }
        };
        let group = msg
            .message
            .properties
            .get(message_const::PROPERTY_PRODUCER_GROUP)
            .map(|s| s.as_str())
            .unwrap_or("");
        if group != header.producer_group {
            return Some("The producer group wrong".to_string());
        }
        if msg.queue_offset != header.tran_state_table_offset {
            return Some("The transaction state table offset wrong".to_string());
        }
        if msg.commit_log_offset != header.commit_log_offset {
            return Some("The commit log offset wrong".to_string());
        }
        None
    }

    /// Java: `endMessageTransaction(msgExt)`（195-217 行）+ 调用方五步中的
    /// 后两步（EndTransactionProcessor 132-136 行，一并内聚于此；前三步
    /// `queueOffset/preparedTransactionOffset/storeTimestamp` 见下）：
    /// - 新 `MessageExtBrokerInner`；topic/queueId 自 `REAL_TOPIC`/`REAL_QID`
    ///   还原；body/flag/born/store host/reconsumeTimes 照搬；
    ///   `waitStoreMsgOK=false`；
    /// - `transactionId` 为 `UNIQ_KEY` 属性（`Message` 内存字段，不进属性串）；
    /// - `tagsCode = tagsString2tagsCode(..., getTags())`—— 新 inner 从未
    ///   `setTags`，`getTags()` 为 null → 恒 0（`MessageExtBrokerInner` 39-43 行）；
    /// - `setProperties(msgExt.getProperties())` 照搬全部属性（含 TRAN_MSG、
    ///   UNIQ_KEY），随后清除 `REAL_TOPIC`/`REAL_QID`；
    /// - 调用方 132 行：`sysFlag=reset(sysFlag, commitOrRollback)`；
    /// - `queueOffset=tranStateTableOffset`、
    ///   `preparedTransactionOffset=commitLogOffset`、
    ///   `storeTimestamp=半消息storeTimestamp`；
    /// - 调用方 136 行：`clearProperty(TRANSACTION_PREPARED)` + 属性串重编码
    ///   （不清则 commit 终态消息仍带 TRAN_MSG，会被 `CommitLog#putMessage`
    ///   prologue 误判回 half topic）。
    pub fn end_message_transaction(
        msg_ext: &MessageExt,
        header: &EndTransactionRequestHeader,
    ) -> MessageExtBrokerInner {
        let real_topic = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_REAL_TOPIC)
            .cloned()
            .unwrap_or_else(|| msg_ext.message.topic.clone());
        let real_queue_id: i32 = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_REAL_QUEUE_ID)
            .and_then(|s| s.parse().ok())
            .unwrap_or(msg_ext.queue_id);
        let mut ext = MessageExt::new(&real_topic, msg_ext.message.body.clone(), msg_ext.born_host);
        ext.queue_id = real_queue_id;
        ext.message.flag = msg_ext.message.flag;
        // Java 132 行：resetTransactionValue(half 的 NOT 位, commitOrRollback)
        ext.sys_flag = message_sys_flag::reset_transaction_value(
            msg_ext.sys_flag,
            header.commit_or_rollback,
        );
        ext.born_timestamp = msg_ext.born_timestamp;
        ext.store_timestamp = msg_ext.store_timestamp;
        ext.store_host = msg_ext.store_host;
        ext.reconsume_times = msg_ext.reconsume_times;
        ext.queue_offset = header.tran_state_table_offset;
        ext.prepared_transaction_offset = header.commit_log_offset;
        ext.commit_log_offset = 0;
        // Java: setTransactionId(UNIQ_KEY 属性) —— 内存字段，不进属性串
        ext.transaction_id = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_UNIQ_KEY)
            .cloned();
        // Java 213-216 行：照搬全部属性后清除 REAL_TOPIC/REAL_QID；
        // Java 136 行：再清除 TRAN_MSG（此处内聚）并重编码属性串。
        ext.message.properties = msg_ext.message.properties.clone();
        ext.message
            .properties
            .remove(message_const::PROPERTY_REAL_TOPIC);
        ext.message
            .properties
            .remove(message_const::PROPERTY_REAL_QUEUE_ID);
        ext.message
            .properties
            .remove(message_const::PROPERTY_TRANSACTION_PREPARED);
        let bytes_props = encode_properties(&ext.message.properties);
        MessageExtBrokerInner {
            message_ext: ext,
            bytes_props,
            // Java 208-212 行：tags==null → 恒 0
            tags_code: 0,
            wait_store_msg_ok: false,
        }
    }

    /// Java: `fillOpRemoveMap(removeMap, opQueue, pullOffsetOfOp, miniOffset,
    /// doneOpOffset)`（277-316 行）—— 拉 32 条 op（`pullOpMsg(opQueue, offset, 32)`）；
    /// `OFFSET_ILLEGAL/NO_MATCHED_MSG` → `updateConsumeOffset(nextBeginOffset)`；
    /// `NO_NEW_MSG`/空 → 原样返回；`tag==REMOVETAG` 解析 body(half offset)：
    /// `< miniOffset → doneOpOffset` 否则 `removeMap[halfOffset]=opQueueOffset`
    /// （body 解析失败 `getLong` 得 -1，照常走同一比较——`-1 < mini` 即进 done）；
    /// 非法 tag 记 error 日志（此处静默跳过，无日志框架）。
    ///
    /// 返回拉取结果（`check()` 的 refill 循环需要 `msgs`/`nextBeginOffset`；
    /// Java 直接复用 `PullResult`）。
    /// Java: bridge `getMessage` 的 `GetMessageStatus → PullStatus` 投影
    ///（TransactionalMessageBridge.java `getMessage` switch）+ `fillOpRemoveMap`
    /// 的处理分支（TransactionalMessageServiceImpl.java:311-323 行）：
    /// - `Advance` = OFFSET_ILLEGAL 系 + NO_MATCHED_MSG → 推进 op 消费进度
    ///   后返回（283-288 行）；
    /// - `Keep` = NO_NEW_MSG 系（NoMessageInQueue/OffsetOverflowOne）→
    ///   原样返回，进度不变（290-294 行）。
    ///
    /// 特别：`NoMatchedLogicQueue` 投影为 OFFSET_ILLEGAL（bridge switch），
    /// 故归 `Advance`（与 NO_NEW_MSG 严格区分，见 651-656 行投影）。
    fn plan_op_pull(status: GetMessageStatus) -> OpPullPlan {
        match status {
            GetMessageStatus::OffsetOverflowBadly
            | GetMessageStatus::OffsetTooSmall
            | GetMessageStatus::NoMatchedMessage
            | GetMessageStatus::OffsetFoundNull
            | GetMessageStatus::MessageWasRemoving
            | GetMessageStatus::NoMatchedLogicQueue => OpPullPlan::Advance,
            GetMessageStatus::NoMessageInQueue | GetMessageStatus::OffsetOverflowOne => {
                OpPullPlan::Keep
            }
            GetMessageStatus::Found => OpPullPlan::Found,
        }
    }
    /// Java: `fillOpRemoveMap`（TransactionalMessageServiceImpl.java:283-311 行）——
    /// `getOpMessage` 回 null（store 关停）→ `None`（Java 303 行 `return null`，
    /// 调用方 `check` 151-156 行跳过本队列）；`None` 与"空拉取"严格区分。
    pub fn fill_op_remove_map(
        &self,
        remove_map: &mut HashMap<i64, i64>,
        done_op_offset: &mut Vec<i64>,
        op_queue_id: i32,
        op_offset: i64,
        mini_half_offset: i64,
    ) -> Option<OpPullOutcome> {
        let result = self.bridge.get_op_message(op_queue_id, op_offset, 32);
        // Java: store 关停时 bridge 回 null → fillOpRemoveMap 回 null（303 行），
        // 调用方 `check` 跳过本队列（151-156 行）。此处 `None` 即该 null，
        // 与"空 op 拉取"（Some 空 outcome）严格区分。
        let Some(result) = result else {
            return None;
        };
        match Self::plan_op_pull(result.status) {
            OpPullPlan::Advance => {
                let mq = MessageQueue::new(build_op_topic(), &self.bridge.broker_name, op_queue_id);
                self.bridge
                    .update_consume_offset(&mq, result.next_begin_offset);
                return Some(OpPullOutcome {
                    next_begin_offset: result.next_begin_offset,
                    msgs: Vec::new(),
                });
            }
            OpPullPlan::Keep => {
                return Some(OpPullOutcome {
                    next_begin_offset: op_offset,
                    msgs: Vec::new(),
                });
            }
            OpPullPlan::Found => {}
        }
        if result.msg_found_list.is_empty() {
            return Some(OpPullOutcome {
                next_begin_offset: op_offset,
                msgs: Vec::new(),
            });
        }
        let msgs = result.msg_found_list.clone();
        // Java 不在循环内推进 offset：调用方用 PullResult.getNextBeginOffset
        // refill；此处同取拉取结果的 nextBeginOffset。
        let next_begin = result.next_begin_offset;
        for msg in &result.msg_found_list {
            let tag_ok = msg
                .message
                .properties
                .get(message_const::PROPERTY_TAGS)
                .map(|t| t == REMOVETAG)
                .unwrap_or(false);
            if !tag_ok {
                continue;
            }
            // Java: getLong(body) —— 失败得 -1，照常比较（`-1 < mini` 进 done）
            let body_str = String::from_utf8_lossy(&msg.message.body);
            let half_offset: i64 = body_str.trim().parse().unwrap_or(-1);
            if half_offset < mini_half_offset {
                done_op_offset.push(msg.queue_offset);
            } else {
                remove_map.insert(half_offset, msg.queue_offset);
            }
        }
        Some(OpPullOutcome {
            next_begin_offset: next_begin,
            msgs,
        })
    }

    /// Java: `calculateOpOffset(doneOffset, oldOffset)` —— doneOffset 排序后
    /// 从 oldOffset 起连续递增段即新 offset。
    pub fn calculate_op_offset(done_offset: &mut Vec<i64>, old_offset: i64) -> i64 {
        done_offset.sort_unstable();
        let mut offset = old_offset;
        for o in done_offset.iter() {
            if *o == offset {
                offset += 1;
            } else {
                break;
            }
        }
        offset
    }

    // -- 回查 check()（127-253 行）+ 助手 ------------------------------------

    /// Java: `PULL_MSG_RETRY_NUMBER = 1` —— 半队列单次拉取条数
    /// （`getHalfMsg` 的 `pullHalfMsg(mq, offset, 1)`）。
    const PULL_MSG_RETRY_NUMBER: u32 = 1;
    /// Java: `MAX_PROCESS_TIME_LIMIT = 60000`（ms）—— 单 half 队列回查超时上限。
    const MAX_PROCESS_TIME_LIMIT: i64 = 60_000;
    /// Java: `MAX_RETRY_COUNT_WHEN_HALF_NULL = 1` —— 半消息拉空重试上限
    /// （计数器初值 1，`getMessageNullCount++ > 1` 即第二次拉空跳出）。
    const MAX_RETRY_COUNT_WHEN_HALF_NULL: i32 = 1;

    /// Java: `getLong(String)`（393-402 行）—— 解析失败得 -1（`doneOp` 比较用）。
    fn get_long(s: &str) -> i64 {
        s.trim().parse().unwrap_or(-1)
    }

    /// Java: `getInt(String)`（404-413 行）—— 解析失败得 -1。
    fn get_int(s: &str) -> i32 {
        s.trim().parse().unwrap_or(-1)
    }

    /// Java: `getImmunityTime(checkImmunityTimeStr, transactionTimeout)`
    /// （255-265 行）—— `-1`（解析失败）回退 `transactionTimeout`，
    /// 否则秒→毫秒（`*= 1000`）。
    fn get_immunity_time(check_immunity_time_str: &str, transaction_timeout: i64) -> i64 {
        let t = Self::get_long(check_immunity_time_str);
        if t == -1 {
            transaction_timeout
        } else {
            t * 1000
        }
    }

    /// Java: `needDiscard(msgExt, transactionCheckMax)`（73-86 行）——
    /// `TRANSACTION_CHECK_TIMES >= max` 即丢弃；否则次数 +1 **写回消息内存属性**
    /// （`putUserProperty`，此处 `message.properties`）后返回 false。
    fn need_discard(msg_ext: &mut MessageExt, transaction_check_max: i32) -> bool {
        let mut check_time = 1;
        if let Some(s) = msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_TRANSACTION_CHECK_TIMES)
        {
            check_time = Self::get_int(s);
            if check_time >= transaction_check_max {
                return true;
            }
            check_time += 1;
        }
        msg_ext.message.set_property(
            message_const::PROPERTY_TRANSACTION_CHECK_TIMES,
            &check_time.to_string(),
        );
        false
    }

    /// Java: `needSkip(msgExt)`（88-98 行）——
    /// `born 距今 > fileReservedTime(小时)*3600*1000` 的半消息直接跳过
    /// （`resolveDiscardMsg`）。
    fn need_skip(&self, msg_ext: &MessageExt) -> bool {
        now_millis() - msg_ext.born_timestamp
            > self.bridge.store.config.file_reserved_time * 3600 * 1000
    }

    /// Java: `getOpQueue(messageQueue)`（429-438 行）—— `opQueueMap`
    /// 备忘（`computeIfAbsent` 等价）：同 brokerName/queueId、topic 换 op。
    pub fn get_op_queue(&self, message_queue: &MessageQueue) -> MessageQueue {
        let mut map = self.op_queue_map.lock().unwrap();
        if let Some(q) = map.get(message_queue) {
            return q.clone();
        }
        let op = MessageQueue::new(
            build_op_topic(),
            &message_queue.broker_name,
            message_queue.queue_id,
        );
        map.insert(message_queue.clone(), op.clone());
        op
    }

    /// Java: `getHalfMsg(messageQueue, offset)`（440-451 行）——
    /// `pullHalfMsg(mq, offset, PULL_MSG_RETRY_NUMBER)`；`msg = 首条`
    /// （Java `messageExts.get(0)`，空列此处得 `None` 而非越界）。
    fn get_half_msg(&self, message_queue: &MessageQueue, offset: i64) -> GetResult {
        // Java: store 关停时 getHalfMessage 回 null → getHalfMsg NPE；
        // 此处按"本轮无半消息"处理（NO_MESSAGE_IN_QUEUE，进度不变）。
        let Some(result) = self
            .bridge
            .get_half_message(message_queue.queue_id, offset, Self::PULL_MSG_RETRY_NUMBER)
        else {
            return GetResult {
                msg: None,
                pull_status: GetMessageStatus::NoMessageInQueue,
                next_begin_offset: offset,
            };
        };
        GetResult {
            msg: result.msg_found_list.first().cloned(),
            pull_status: result.status,
            next_begin_offset: result.next_begin_offset,
        }
    }

    /// Java: `checkPrepareQueueOffset(removeMap, doneOpOffset, msgExt)`
    /// （326-345 行）—— 无 `PREPARED_QUEUE_OFFSET` 检查点（或其对应 op
    /// 尚未出现）→ `putImmunityMsgBackToHalfQueue` 重排（乱序半消息的
    /// `out-of-order` 情形）；命中 removeMap 即消费该 op 条目。
    fn check_prepare_queue_offset(
        &self,
        remove_map: &mut HashMap<i64, i64>,
        done_op_offset: &mut Vec<i64>,
        msg_ext: &MessageExt,
    ) -> bool {
        match msg_ext
            .message
            .properties
            .get(message_const::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET)
        {
            None => self.put_immunity_msg_back_to_half_queue(msg_ext),
            Some(s) => {
                let prepare_queue_offset = Self::get_long(s);
                if prepare_queue_offset == -1 {
                    false
                } else if let Some(tmp_op) = remove_map.remove(&prepare_queue_offset) {
                    done_op_offset.push(tmp_op);
                    true
                } else {
                    self.put_immunity_msg_back_to_half_queue(msg_ext)
                }
            }
        }
    }

    /// Java: `putBackToHalfQueueReturnResult(messageExt)`（353-362 行）——
    /// `renewHalfMessageInner` + `putMessageReturnResult`。
    /// Java 异常返回 null；本项目 store 无异常路径，恒有回码。
    fn put_back_to_half_queue_return_result(
        &self,
        message_ext: &MessageExt,
    ) -> (PutMessageResult, MessageExtBrokerInner) {
        let mut inner = TransactionalMessageBridge::renew_half_message_inner(message_ext);
        let r = self.bridge.store.put_message(&mut inner);
        self.bridge.store.dispatch_commit_log();
        (r, inner)
    }

    /// Java: `putImmunityMsgBackToHalfQueue(messageExt)`（364-367 行）——
    /// `renewImmunityHalfMessageInner` + `putMessage`（boolean）。
    fn put_immunity_msg_back_to_half_queue(&self, message_ext: &MessageExt) -> bool {
        let inner = TransactionalMessageBridge::renew_immunity_half_message_inner(message_ext);
        self.bridge.put_message(inner)
    }

    /// Java: `putBackHalfMsgQueue(msgExt, offset)`（100-124 行）—— 重排后
    /// 刷新 `msgExt.queueOffset=logicsOffset`、`commitLogOffset=wroteOffset`
    /// （`inner.queue_offset` 由 `CommitLog#putMessage` 在落盘前填入）。
    /// 偏差说明：Java 另 `setMsgId(appendResult.getMsgId())`；本项目
    /// `MessageExt` 无 msgId 字段（仅日志用），此处略去。
    /// `offset` 形参 Java 仅 debug 日志用，此处保留签名以对齐。
    pub fn put_back_half_msg_queue(&self, msg_ext: &mut MessageExt, offset: i64) -> bool {
        let _ = offset;
        let (result, inner) = self.put_back_to_half_queue_return_result(msg_ext);
        if result.status == PutMessageStatus::Ok {
            msg_ext.queue_offset = inner.message_ext.queue_offset;
            msg_ext.commit_log_offset = result.wrote_offset;
            true
        } else {
            false
        }
    }

    /// Java: `check(transactionTimeout, transactionCheckMax, listener)`
    /// （127-253 行）—— 逐 half 队列扫描：op `removeMap` 预拉 + 逐条半消息
    /// 判定（已提交/回滚→消费 op 条目；discard/skip→`resolveDiscardMsg`；
    /// 新消息（`storeTimestamp >= startTime`）→稍后；免疫期内→
    /// `checkPrepareQueueOffset`；否则重排+`resolveHalfMsg` 触发生产者回查，
    /// 或 refill op 后 `continue`）；收尾按 `newOffset/newOpOffset` 推进
    /// half/op 消费进度（`updateConsumeOffset`，相等不写）。
    ///
    /// 偏差说明：
    /// - Java `fillOpRemoveMap` 异常返回 null→跳过队列；本项目 store
    ///   无异常路径，`OpPullOutcome` 恒有值（`msgs` 空≈`getMsgFoundList`
    ///   null 的 `isNeedCheck` 第一分支）。
    /// - Java `PullStatus.NO_NEW_MSG` ↔ `GetMessageStatus::NoMessageInQueue`
    ///   （`offset == max`）；其他非法 offset（`OFFSET_ILLEGAL` 等价）
    ///   走 `i = nextBeginOffset`，由拉空计数器兜底跳出。
    /// - 定时触发（`TransactionalMessageCheckService` 60s 周期）与生产者
    ///   `CHECK_TRANSACTION_STATE` RPC 由调用方编排（本项目无生产者事务
    ///   侧实现），此处只提供单次全量扫描。
    pub fn check(
        &self,
        transaction_timeout: i64,
        transaction_check_max: i32,
        listener: &dyn TransactionalCheckListener,
    ) {
        let topic = build_half_topic();
        let msg_queues = self.bridge.fetch_message_queues(topic);
        if msg_queues.is_empty() {
            return;
        }
        for message_queue in &msg_queues {
            let start_time = now_millis();
            let op_queue = self.get_op_queue(message_queue);
            let half_offset = self.bridge.fetch_consume_offset(message_queue);
            let op_offset = self.bridge.fetch_consume_offset(&op_queue);
            if half_offset < 0 || op_offset < 0 {
                continue;
            }
            let mut done_op_offset: Vec<i64> = Vec::new();
            let mut remove_map: HashMap<i64, i64> = HashMap::new();
            // Java: `fillOpRemoveMap` 回 null（store 关停）→ `check` 跳过本队列
            //（TransactionalMessageServiceImpl.java:151-156 行）；null 与空 outcome
            // 严格区分，本轮不做半队列扫描、不推进任何进度。
            let mut pull_result = match self.fill_op_remove_map(
                &mut remove_map,
                &mut done_op_offset,
                op_queue.queue_id,
                op_offset,
                half_offset,
            ) {
                Some(p) => p,
                None => continue,
            };
            let mut get_message_null_count = 1;
            let mut new_offset = half_offset;
            let mut i = half_offset;
            loop {
                if now_millis() - start_time > Self::MAX_PROCESS_TIME_LIMIT {
                    break;
                }
                if remove_map.contains_key(&i) {
                    let removed_op_offset = remove_map.remove(&i).unwrap_or(-1);
                    done_op_offset.push(removed_op_offset);
                } else {
                    let get_result = self.get_half_msg(message_queue, i);
                    let mut msg_ext = match get_result.msg {
                        Some(m) => m,
                        None => {
                            if get_message_null_count > Self::MAX_RETRY_COUNT_WHEN_HALF_NULL {
                                break;
                            }
                            get_message_null_count += 1;
                            if get_result.pull_status == GetMessageStatus::NoMessageInQueue {
                                break;
                            } else {
                                i = get_result.next_begin_offset;
                                new_offset = i;
                                continue;
                            }
                        }
                    };
                    if Self::need_discard(&mut msg_ext, transaction_check_max)
                        || self.need_skip(&msg_ext)
                    {
                        listener.resolve_discard_msg(&msg_ext);
                        new_offset = i + 1;
                        i += 1;
                        continue;
                    }
                    if msg_ext.store_timestamp >= start_time {
                        break;
                    }
                    let value_of_current_minus_born = now_millis() - msg_ext.born_timestamp;
                    let mut check_immunity_time = transaction_timeout;
                    match msg_ext
                        .message
                        .properties
                        .get(message_const::PROPERTY_CHECK_IMMUNITY_TIME_IN_SECONDS)
                        .cloned()
                    {
                        Some(s) => {
                            check_immunity_time =
                                Self::get_immunity_time(&s, transaction_timeout);
                            if value_of_current_minus_born < check_immunity_time
                                && self.check_prepare_queue_offset(
                                    &mut remove_map,
                                    &mut done_op_offset,
                                    &msg_ext,
                                )
                            {
                                new_offset = i + 1;
                                i += 1;
                                continue;
                            }
                        }
                        None => {
                            if 0 <= value_of_current_minus_born
                                && value_of_current_minus_born < check_immunity_time
                            {
                                break;
                            }
                        }
                    }
                    let is_need_check = (pull_result.msgs.is_empty()
                        && value_of_current_minus_born > check_immunity_time)
                        || (!pull_result.msgs.is_empty()
                            && pull_result.msgs.last().expect("non-empty").born_timestamp
                                - start_time
                                > transaction_timeout)
                        || value_of_current_minus_born <= -1;
                    if is_need_check {
                        if !self.put_back_half_msg_queue(&mut msg_ext, i) {
                            continue;
                        }
                        listener.resolve_half_msg(&msg_ext);
                    } else {
                        // Java 原文此处无 null 复查（`fillOpRemoveMap` 空结果恒非 null）；
                        // 关停竞态下 refill 回 null 时停本队列（Java 会 NPE，
                        // 此处按"跳过本队列"收敛，不推进进度）。
                        pull_result = match self.fill_op_remove_map(
                            &mut remove_map,
                            &mut done_op_offset,
                            op_queue.queue_id,
                            pull_result.next_begin_offset,
                            half_offset,
                        ) {
                            Some(p) => p,
                            None => break,
                        };
                        continue;
                    }
                }
                new_offset = i + 1;
                i += 1;
            }
            if new_offset != half_offset {
                self.bridge.update_consume_offset(message_queue, new_offset);
            }
            let new_op_offset = Self::calculate_op_offset(&mut done_op_offset, op_offset);
            if new_op_offset != op_offset {
                self.bridge.update_consume_offset(&op_queue, new_op_offset);
            }
        }
        // Java: `ConsumerOffsetManager#persist` 的对等——单次全量扫描结束即落盘
        // （half/op 回查进度不丢；失败静默，Java 侧记 error 日志后继续）。
        self.bridge.persist_consume_offsets();
    }
}

// ---------------------------------------------------------------------------
// TransactionalMessageCheckService —— 对齐
// `org.apache.rocketmq.broker.transaction.TransactionalMessageCheckService`
// ---------------------------------------------------------------------------

/// Java: `BrokerController#getBrokerConfig` 的事务回查三参投影 ——
/// `run()` 起步读一次 `checkInterval`（42 行），`onWaitEnd()` 每轮重读
/// `transactionTimeOut/transactionCheckMax`（50-52 行）。
/// std-only 以该 trait 注入（broker 层实现实时读 `BrokerConfig`；单测用可变 fake，
/// 见 `check_once_rereads_timeout_and_max_each_pass`）。
pub trait TransactionCheckConfig: Send + Sync {
    /// Java: `BrokerConfig#getTransactionTimeOut`（默认 6000）
    fn transaction_timeout(&self) -> i64;
    /// Java: `BrokerConfig#getTransactionCheckMax`（默认 15）
    fn transaction_check_max(&self) -> i32;
    /// Java: `BrokerConfig#getTransactionCheckInterval`（默认 60000ms）
    fn transaction_check_interval(&self) -> u64;
}

/// `start()` 的快照式配置（构造期三参；`start()` 语义保持：首检延迟一个周期）。
struct SnapshotCheckConfig {
    timeout: i64,
    max: i32,
    interval: u64,
}

impl TransactionCheckConfig for SnapshotCheckConfig {
    fn transaction_timeout(&self) -> i64 {
        self.timeout
    }
    fn transaction_check_max(&self) -> i32 {
        self.max
    }
    fn transaction_check_interval(&self) -> u64 {
        self.interval
    }
}

/// Java: `TransactionalMessageCheckService extends ServiceThread` ——
/// broker 侧定时回查线程（`waitForRunning(checkInterval)` + `onWaitEnd` 调
/// `transactionalMessageService.check(timeout, checkMax, listener)`）。
/// 本移植为 store 侧对等体：`start()` 起后台线程按 `check_interval_millis`
/// 周期调 `TransactionalMessageService#check`，`shutdown()` 可停止
/// （Java `shutdown()` 对等；`is_stopped()` 对应 `ServiceThread#isStopped`）。
///
/// 配置读取语义（`TransactionalMessageCheckService.java:40-57`）：
/// `checkInterval` 只在起步读一次，`timeout/checkMax` 每轮重读 ——
/// `start_dynamic` 即该语义；`start()` 以构造期快照等价实现。
pub struct TransactionalMessageCheckService {
    service: Arc<TransactionalMessageService>,
    listener: Arc<dyn TransactionalCheckListener + Send + Sync>,
    /// Java: `brokerConfig.getTransactionTimeOut` 默认 6000（BrokerConfig.java:166）
    transaction_timeout: i64,
    /// Java: `brokerConfig.getTransactionCheckMax` 默认 15（BrokerConfig.java:172）
    transaction_check_max: i32,
    /// Java: `brokerConfig.getTransactionCheckInterval` 默认 60000（BrokerConfig.java:178）
    check_interval_millis: u64,
    stopped: Arc<AtomicBool>,
    handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl TransactionalMessageCheckService {
    /// Java 默认三参（timeout=6000 / checkMax=15 / interval=60s）。
    pub const DEFAULT_TRANSACTION_TIMEOUT: i64 = 6000;
    /// Java: `BrokerConfig#transactionCheckMax` 默认 15
    pub const DEFAULT_TRANSACTION_CHECK_MAX: i32 = 15;
    /// Java: `BrokerConfig#transactionCheckInterval` 默认 60000（ms）
    pub const DEFAULT_CHECK_INTERVAL_MILLIS: u64 = 60_000;

    pub fn new(
        service: Arc<TransactionalMessageService>,
        listener: Arc<dyn TransactionalCheckListener + Send + Sync>,
    ) -> Self {
        Self::with_config(
            service,
            listener,
            Self::DEFAULT_TRANSACTION_TIMEOUT,
            Self::DEFAULT_TRANSACTION_CHECK_MAX,
            Self::DEFAULT_CHECK_INTERVAL_MILLIS,
        )
    }

    pub fn with_config(
        service: Arc<TransactionalMessageService>,
        listener: Arc<dyn TransactionalCheckListener + Send + Sync>,
        transaction_timeout: i64,
        transaction_check_max: i32,
        check_interval_millis: u64,
    ) -> Self {
        Self {
            service,
            listener,
            transaction_timeout,
            transaction_check_max,
            check_interval_millis,
            stopped: Arc::new(AtomicBool::new(true)),
            handle: Mutex::new(None),
        }
    }

    /// Java: `run()` 的 `waitForRunning(interval)` + `onWaitEnd()` ——
    /// 每轮先睡一个周期再全量 `check()`（首检同样延迟一个周期，与 Java 一致）。
    /// 启动时先 `load_consume_offsets()`（上次回查进度恢复）。
    /// 重复 `start()` 无操作（幂等）。
    /// 快照语义：三参取构造期值（`start_dynamic` 为每轮重读语义）。
    pub fn start(&self) {
        let snapshot = SnapshotCheckConfig {
            timeout: self.transaction_timeout,
            max: self.transaction_check_max,
            interval: self.check_interval_millis,
        };
        self.start_dynamic(Arc::new(snapshot));
    }

    /// Java `run/onWaitEnd` 的逐轮重读语义（40-57 行）：`checkInterval`
    /// 只在起步读一次（42 行），`timeout/checkMax` 每轮重读（50-52 行）。
    /// 重复调用无操作（幂等，与 `start()` 一致）。
    pub fn start_dynamic(&self, config: Arc<dyn TransactionCheckConfig>) {
        let mut guard = self.handle.lock().unwrap();
        if guard.is_some() {
            return;
        }
        self.service.bridge.load_consume_offsets();
        self.stopped.store(false, Ordering::SeqCst);
        let service = self.service.clone();
        let listener = self.listener.clone();
        let stopped = self.stopped.clone();
        *guard = Some(std::thread::spawn(move || {
            let interval = config.transaction_check_interval();
            while !stopped.load(Ordering::SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(interval));
                if stopped.load(Ordering::SeqCst) {
                    break;
                }
                service.check(
                    config.transaction_timeout(),
                    config.transaction_check_max(),
                    &*listener,
                );
            }
        }));
    }

    /// 单轮回查（`onWaitEnd` 本体，50-56 行）：从 `config` 现读
    /// `timeout/checkMax` 后全量 `check()`。单测经此直测重读语义，
    /// 无需起线程/睡眠。
    pub fn check_once(&self, config: &dyn TransactionCheckConfig) {
        self.service.check(
            config.transaction_timeout(),
            config.transaction_check_max(),
            &*self.listener,
        );
    }

    /// Java: `shutdown()` —— 停线程并 join（此处 join 忽略 panic，等同
    /// ServiceThread 停后 `isStopped()==true`）。
    pub fn shutdown(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.lock().unwrap().take() {
            let _ = h.join();
        }
    }

    /// Java: `ServiceThread#isStopped`
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }
}

// ---------------------------------------------------------------------------
// TransactionalCheckListener —— 对齐
// `org.apache.rocketmq.broker.transaction.TransactionalMessageCheckListener`
// ---------------------------------------------------------------------------

/// Java: 回查监听器（`resolveHalfMsg` 触发生产者回查 / `resolveDiscardMsg` 丢弃）。
pub trait TransactionalCheckListener {
    /// Java: `resolveHalfMsg(MessageExt)` —— 触发生产者事务状态回查
    fn resolve_half_msg(&self, msg: &MessageExt);
    /// Java: `resolveDiscardMsg(MessageExt)` —— 超过最大回查次数/过期则丢弃
    fn resolve_discard_msg(&self, msg: &MessageExt);
}

/// Java: 空实现（测试/默认 stand-in，计数可观测）
#[derive(Default)]
pub struct CountingCheckListener {
    /// `resolveHalfMsg` 调用次数
    pub half_calls: Mutex<usize>,
    /// `resolveDiscardMsg` 调用次数
    pub discard_calls: Mutex<usize>,
}

impl TransactionalCheckListener for CountingCheckListener {
    fn resolve_half_msg(&self, _msg: &MessageExt) {
        *self.half_calls.lock().unwrap() += 1;
    }
    fn resolve_discard_msg(&self, _msg: &MessageExt) {
        *self.discard_calls.lock().unwrap() += 1;
    }
}

// ---------------------------------------------------------------------------
// 旧事务日志类型 —— 对齐 org.apache.rocketmq.broker.transaction（tag 42df791）
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.broker.transaction.TransactionRecord`
/// （`TransactionRecord.java` 全文：`offset/commitLogOffset + producerGroup`；
/// 类注 `@Deprecated`，4.4.0 起由 `OperationResult` 替代，见
/// [`OperationResult`](OperationResult)）。
#[deprecated(note = "Java @Deprecated: 4.4.0 起由 OperationResult 替代")]
#[derive(Debug, Clone, Default)]
pub struct TransactionRecord {
    /// Java: `offset`（Commit Log Offset）。
    pub offset: i64,
    /// Java: `producerGroup`。
    pub producer_group: String,
}

#[allow(deprecated)]
impl TransactionRecord {
    /// Java: `getOffset/setOffset` 对。
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Java: `setOffset(offset)`。
    pub fn set_offset(&mut self, offset: i64) {
        self.offset = offset;
    }

    /// Java: `getProducerGroup`。
    pub fn producer_group(&self) -> &str {
        &self.producer_group
    }

    /// Java: `setProducerGroup(producerGroup)`。
    pub fn set_producer_group(&mut self, producer_group: &str) {
        self.producer_group = producer_group.to_string();
    }
}

/// Java: `org.apache.rocketmq.broker.transaction.TransactionStore`
/// （`TransactionStore.java` 全文接口：`open/close/put/remove/traverse/totalRecords/minPK/maxPK`；
/// 类注 `@Deprecated`，由 `TransactionalMessageService` 替代）。
/// 唯一生产实现 `JDBCTransactionStore` 依赖 JDBC（std-only 不可移植，deferred）。
#[deprecated(note = "Java @Deprecated: 由 TransactionalMessageService 替代")]
pub trait TransactionStore: Send + Sync {
    /// Java: `boolean open()`.
    fn open(&mut self) -> bool;
    /// Java: `void close()`.
    fn close(&mut self);
    /// Java: `boolean put(List<TransactionRecord>)`.
    fn put(&mut self, trs: Vec<TransactionRecord>) -> bool;
    /// Java: `void remove(List<Long>)`.
    fn remove(&mut self, pks: Vec<i64>);
    /// Java: `List<TransactionRecord> traverse(long pk, int nums)`.
    fn traverse(&self, pk: i64, nums: usize) -> Vec<TransactionRecord>;
    /// Java: `long totalRecords()`.
    fn total_records(&self) -> u64;
    /// Java: `long minPK()`.
    fn min_pk(&self) -> i64;
    /// Java: `long maxPK()`.
    fn max_pk(&self) -> i64;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddrV4};

    fn test_store(name: &str) -> (Arc<DefaultMessageStore>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_txn_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        (Arc::new(store), dir)
    }

    fn host() -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911)
    }

    fn prepared_inner(topic: &str, queue_id: i32, group: &str) -> MessageExtBrokerInner {
        let mut ext = MessageExt::new(topic, b"txn-body".to_vec(), host());
        ext.queue_id = queue_id;
        ext.sys_flag = message_sys_flag::TRANSACTION_PREPARED_TYPE;
        // Java 生产者半消息形态：sysFlag PREPARED 位 + TRAN_MSG=true 属性
        // （send 侧路由与 commit_log prologue 均以该属性判定）。
        ext.message
            .set_property(message_const::PROPERTY_TRANSACTION_PREPARED, "true");
        ext.message
            .set_property(message_const::PROPERTY_PRODUCER_GROUP, group);
        // Java: producer `sendMessageInTransaction → send → sendKernelImpl` 首行
        // `setUniqID`（DefaultMQProducerImpl-tx.java:743）——半消息落盘前恒带
        // UNIQ_KEY（`parseHalfMessageInner` 203-213 行不碰该属性，原样保留）。
        crate::common::message::set_uniq_id(&mut ext.message);
        MessageExtBrokerInner::from_ext(ext)
    }

    /// Util 常量/命名与 Java 一致
    #[test]
    fn util_names_match_java() {
        assert_eq!(REMOVETAG, "d");
        assert_eq!(TRANSACTION_CHARSET, "utf-8");
        assert_eq!(build_half_topic(), "RMQ_SYS_TRANS_HALF_TOPIC");
        assert_eq!(build_op_topic(), "RMQ_SYS_TRANS_OP_HALF_TOPIC");
        assert_eq!(build_consumer_group(), "CID_RMQ_SYS_TRANS");
    }

    /// sysFlag 采用 Java 2-bit 语义（NOT=0/PREPARED=4/COMMIT=8/ROLLBACK=12）
    #[test]
    fn sysflag_bits_match_java_two_bit_field() {
        assert_eq!(message_sys_flag::TRANSACTION_NOT_TYPE, 0);
        assert_eq!(message_sys_flag::TRANSACTION_PREPARED_TYPE, 4);
        assert_eq!(message_sys_flag::TRANSACTION_COMMIT_TYPE, 8);
        assert_eq!(message_sys_flag::TRANSACTION_ROLLBACK_TYPE, 12);
        // Java 无独立 MASK 常量：get/resetTransactionValue 以
        // TRANSACTION_ROLLBACK_TYPE（0x3 << 2 = 12）作掩码
        assert_eq!(message_sys_flag::TRANSACTION_ROLLBACK_TYPE, 12);
        assert_eq!(
            message_sys_flag::reset_transaction_value(0xFFFF, 8),
            (0xFFFF & !12) | 8
        );
        assert_eq!(message_sys_flag::get_transaction_value(8 | 1), 8);
    }

    /// parseHalfMessageInner：备份/清位/改写/重编码四步
    #[test]
    fn parse_half_message_inner_rewrites() {
        let mut inner = prepared_inner("RealTopic", 3, "PG");
        TransactionalMessageBridge::parse_half_message_inner(&mut inner);
        assert_eq!(inner.message_ext.message.topic, build_half_topic());
        assert_eq!(inner.message_ext.queue_id, 0);
        assert_eq!(
            inner.message_ext.sys_flag,
            message_sys_flag::TRANSACTION_NOT_TYPE
        );
        assert_eq!(
            inner.message_ext.message.properties.get(message_const::PROPERTY_REAL_TOPIC),
            Some(&"RealTopic".to_string())
        );
        assert_eq!(
            inner.message_ext.message.properties.get(message_const::PROPERTY_REAL_QUEUE_ID),
            Some(&"3".to_string())
        );
    }

    /// prepare：半消息落进 half topic queue 0，原 topic 拉不到
    #[test]
    fn prepare_writes_half_topic() {
        let (store, dir) = test_store("prepare");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let r = svc.prepare_message(prepared_inner("RealTopic", 3, "PG"));
        assert_eq!(r.status, PutMessageStatus::Ok);

        let half = store.get_message(build_half_topic(), 0, 0, 10).expect("store readable in test");
        assert_eq!(half.status, GetMessageStatus::Found);
        assert_eq!(half.msg_found_list.len(), 1);
        let real = store.get_message("RealTopic", 3, 0, 10).expect("store readable in test");
        assert_eq!(real.status, GetMessageStatus::NoMessageInQueue);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// CommitLog 直写 PREPARED 位同样改写 half（send 路径兜底）
    #[test]
    fn commit_log_rewrites_prepared_flag() {
        let (store, dir) = test_store("cl_rewrite");
        let mut inner = prepared_inner("RealTopic", 3, "PG");
        // 不走 bridge，直接 put_message：prologue 必须做同样改写
        let r = store.put_message(&mut inner);
        assert_eq!(r.status, PutMessageStatus::Ok);
        store.dispatch_commit_log();
        let half = store.get_message(build_half_topic(), 0, 0, 10).expect("store readable in test");
        assert_eq!(half.status, GetMessageStatus::Found);
        assert_eq!(
            half.msg_found_list[0]
                .message
                .properties
                .get(message_const::PROPERTY_REAL_TOPIC),
            Some(&"RealTopic".to_string())
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// commit：定位半消息 → 还原真实 topic 落盘 → 写 op 墓碑
    #[test]
    fn commit_restores_real_topic_and_writes_op() {
        let (store, dir) = test_store("commit");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let put = svc.prepare_message(prepared_inner("OrderTopic", 2, "PG_TX"));
        assert_eq!(put.status, PutMessageStatus::Ok);

        let header = EndTransactionRequestHeader::new(
            "PG_TX",
            0, // half queueOffset（单队列首条为 0）
            put.wrote_offset,
            message_sys_flag::TRANSACTION_COMMIT_TYPE,
            false,
            "tx-1",
            "msg-1",
        );
        let op = svc.get_half_message_by_offset(header.commit_log_offset);
        assert!(op.is_success());
        let half_msg = op.prepare_message.clone().unwrap();
        assert!(TransactionalMessageService::check_prepare_message(Some(&half_msg), &header).is_none());

        let restored = TransactionalMessageService::end_message_transaction(&half_msg, &header);
        assert_eq!(restored.message_ext.message.topic, "OrderTopic");
        assert_eq!(restored.message_ext.queue_id, 2);
        let send = svc.bridge.put_message_return_result(restored);
        assert_eq!(send.status, PutMessageStatus::Ok);
        assert!(svc.delete_prepare_message(&half_msg));

        // 真实 topic 可拉 + op 墓碑存在
        let real = store.get_message("OrderTopic", 2, 0, 10).expect("store readable in test");
        assert_eq!(real.status, GetMessageStatus::Found);
        assert_eq!(real.msg_found_list[0].message.body, b"txn-body");
        // Java: opQueue 与 half 同 brokerName/queueId（half 改写后恒 queueId=0），
        // 故 op 墓碑落在 op topic queue 0，body=half queueOffset("0")
        let ops = store.get_message(build_op_topic(), 0, 0, 10).expect("store readable in test");
        assert_eq!(ops.status, GetMessageStatus::Found);
        assert_eq!(ops.msg_found_list[0].message.body, b"0");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// rollback：不写新消息，仅写 op 墓碑
    #[test]
    fn rollback_writes_only_op() {
        let (store, dir) = test_store("rollback");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let put = svc.prepare_message(prepared_inner("PayTopic", 1, "PG_RB"));
        assert_eq!(put.status, PutMessageStatus::Ok);

        let header = EndTransactionRequestHeader::new(
            "PG_RB",
            0,
            put.wrote_offset,
            message_sys_flag::TRANSACTION_ROLLBACK_TYPE,
            false,
            "tx-2",
            "msg-2",
        );
        let op = svc.rollback_message(&header);
        assert!(op.is_success());
        assert!(svc.delete_prepare_message(&op.prepare_message.clone().unwrap()));

        let real = store.get_message("PayTopic", 1, 0, 10).expect("store readable in test");
        assert_eq!(real.status, GetMessageStatus::NoMessageInQueue);
        // Java: opQueue 镜像 half 队列（恒 queueId=0），与原业务 queueId 无关
        let ops = store.get_message(build_op_topic(), 0, 0, 10).expect("store readable in test");
        assert_eq!(ops.status, GetMessageStatus::Found);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// removeHalf/removeOp：deletePrepareMessage 即 op REMOVETAG 写
    /// + fillOpRemoveMap 能解析出 halfOffset → removeMap
    #[test]
    fn remove_half_via_op_and_fill_remove_map() {
        let (store, dir) = test_store("remove_half");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let put = svc.prepare_message(prepared_inner("T", 0, "PG"));
        assert_eq!(put.status, PutMessageStatus::Ok);
        let half_msg = svc
            .get_half_message_by_offset(put.wrote_offset)
            .prepare_message
            .unwrap();
        assert!(svc.delete_prepare_message(&half_msg));

        let mut remove_map = HashMap::new();
        let mut done = Vec::new();
        let outcome = svc
            .fill_op_remove_map(&mut remove_map, &mut done, 0, 0, 0)
            .expect("op 墓碑可拉取");
        assert_eq!(outcome.next_begin_offset, 1);
        assert_eq!(outcome.msgs.len(), 1);
        assert_eq!(remove_map.get(&0), Some(&0));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// fillOpRemoveMap：body 非数字 → getLong 得 -1 → `-1 < mini` 进 doneOp
    ///（Java 300/393-401 行；旧实现直接跳过该条目系偏差）
    #[test]
    fn fill_op_remove_map_corrupt_body_goes_to_done() {
        let (store, dir) = test_store("corrupt_op");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        // 手工写一条 body 非数字的 op 消息（queueOffset=0）
        let mut bad = MessageExt::new(build_op_topic(), b"not-a-number".to_vec(), host());
        bad.queue_id = 0;
        bad.message
            .set_property(message_const::PROPERTY_TAGS, REMOVETAG);
        let inner = MessageExtBrokerInner::from_ext(bad);
        let mut inner = inner;
        let r = store.put_message(&mut inner);
        assert_eq!(r.status, PutMessageStatus::Ok);
        store.dispatch_commit_log();

        let mut remove_map = HashMap::new();
        let mut done = Vec::new();
        let outcome = svc
            .fill_op_remove_map(&mut remove_map, &mut done, 0, 0, 0)
            .expect("坏 body 照常解析为 done");
        assert!(remove_map.is_empty());
        // -1 < mini(0) → doneOp 记录该 op 自身的 queueOffset
        assert_eq!(done, vec![0]);
        assert_eq!(outcome.next_begin_offset, 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 关停 store → half/op 拉取回 None（Java: store 关停时 `getMessage`
    /// 回 null，`DefaultMessageStore#getMessage` 526-534 行）：
    /// `get_half_message`/`get_op_message` 透传 None；
    /// `fill_op_remove_map` 回 None（Java 303 行 `return null`），不 panic。
    #[test]
    fn none_paths_when_store_shutdown() {
        let (store, dir) = test_store("shutdown_none");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        store.shutdown();
        assert!(svc.bridge.get_half_message(0, 0, 32).is_none());
        assert!(svc.bridge.get_op_message(0, 0, 32).is_none());
        let mut remove_map = HashMap::new();
        let mut done = Vec::new();
        assert!(
            svc.fill_op_remove_map(&mut remove_map, &mut done, 0, 0, 0)
                .is_none(),
            "bridge null → None（Java return null），与空 outcome 严格区分"
        );
        assert!(remove_map.is_empty() && done.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 状态投影金子（TransactionalMessageBridge.java `getMessage` switch +
    /// `fillOpRemoveMap` 305-323 行）：NO_MATCHED_LOGIC_QUEUE → OFFSET_ILLEGAL →
    /// 推进（Advance），与 NO_NEW_MSG 系（Keep）严格区分。
    #[test]
    fn op_pull_plan_projection_matches_java_bridge() {
        use OpPullPlan::*;
        // Advance: OFFSET_ILLEGAL 系 + NO_MATCHED_MSG。
        for s in [
            GetMessageStatus::OffsetOverflowBadly,
            GetMessageStatus::OffsetTooSmall,
            GetMessageStatus::NoMatchedMessage,
            GetMessageStatus::OffsetFoundNull,
            GetMessageStatus::MessageWasRemoving,
            GetMessageStatus::NoMatchedLogicQueue,
        ] {
            assert_eq!(
                TransactionalMessageService::plan_op_pull(s),
                Advance,
                "{:?} 必须推进 op 消费进度",
                s
            );
        }
        // Keep: NO_NEW_MSG 系（进度不变）。
        for s in [
            GetMessageStatus::NoMessageInQueue,
            GetMessageStatus::OffsetOverflowOne,
        ] {
            assert_eq!(
                TransactionalMessageService::plan_op_pull(s),
                Keep,
                "{:?} 不得推进",
                s
            );
        }
        assert_eq!(
            TransactionalMessageService::plan_op_pull(GetMessageStatus::Found),
            Found
        );
    }

    /// check() 空 op 拉取跳过（TransactionalMessageServiceImpl.java:151-156 行）：
    /// 半队列有待查消息但 store 关停（op 拉取回 null）→ 本轮不做半队列扫描、
    /// 不推进任何进度、不触发 listener。
    #[test]
    fn check_skips_half_pass_on_null_op_pull() {
        let (store, dir) = test_store("check_null_op");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let r = svc.prepare_message(prepared_inner("NTopic", 0, "PG_N"));
        assert_eq!(r.status, PutMessageStatus::Ok);
        // 关停：getOpMessage 回 null，但回查进度（in-memory CQ 下界）仍 ≥ 0，
        // 故 `check` 走到 fillOpRemoveMap 的 null 分支。
        store.shutdown();
        let half_mq = MessageQueue::new(build_half_topic(), "broker-a", 0);
        let op_mq = MessageQueue::new(build_op_topic(), "broker-a", 0);
        assert!(svc.bridge.fetch_consume_offset(&half_mq) >= 0);
        assert!(svc.bridge.fetch_consume_offset(&op_mq) >= 0);
        let listener = CountingCheckListener::default();
        svc.check(6000, 15, &listener);
        assert_eq!(*listener.half_calls.lock().unwrap(), 0);
        assert_eq!(*listener.discard_calls.lock().unwrap(), 0);
        assert!(
            svc.bridge.consume_offsets.lock().unwrap().is_empty(),
            "null op 拉取不得推进任何进度"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// checkPrepareMessage 四分支 remark 与 Java 原文一致
    #[test]
    fn check_prepare_message_remarks_match_java() {
        let mut ext = MessageExt::new("T", b"b".to_vec(), host());
        ext.message
            .set_property(message_const::PROPERTY_PRODUCER_GROUP, "PG_A");
        ext.queue_offset = 5;
        ext.commit_log_offset = 100;
        let base = EndTransactionRequestHeader::new("PG_A", 5, 100, 8, false, "t", "m");
        assert!(TransactionalMessageService::check_prepare_message(Some(&ext), &base).is_none());
        // missing
        assert_eq!(
            TransactionalMessageService::check_prepare_message(None, &base).as_deref(),
            Some("Find prepared transaction message failed")
        );
        // group
        let bad_g = EndTransactionRequestHeader::new("PG_B", 5, 100, 8, false, "t", "m");
        assert_eq!(
            TransactionalMessageService::check_prepare_message(Some(&ext), &bad_g).as_deref(),
            Some("The producer group wrong")
        );
        // tran offset
        let bad_t = EndTransactionRequestHeader::new("PG_A", 6, 100, 8, false, "t", "m");
        assert_eq!(
            TransactionalMessageService::check_prepare_message(Some(&ext), &bad_t).as_deref(),
            Some("The transaction state table offset wrong")
        );
        // commitlog offset
        let bad_c = EndTransactionRequestHeader::new("PG_A", 5, 101, 8, false, "t", "m");
        assert_eq!(
            TransactionalMessageService::check_prepare_message(Some(&ext), &bad_c).as_deref(),
            Some("The commit log offset wrong")
        );
    }

    /// check() 丢弃路径：TRANSACTION_CHECK_TIMES >= max → resolveDiscardMsg，
    /// half 消费进度 0→1（Java 190-195 行；discard 优先于 fresh-store 判定）
    #[test]
    fn check_discards_over_retried_half() {
        let (store, dir) = test_store("check_discard");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let mut inner = prepared_inner("DTopic", 0, "PG_D");
        inner.message_ext.message.set_property(
            message_const::PROPERTY_TRANSACTION_CHECK_TIMES,
            "15",
        );
        let r = svc.prepare_message(inner);
        assert_eq!(r.status, PutMessageStatus::Ok);

        let listener = CountingCheckListener::default();
        svc.check(6000, 15, &listener);
        assert_eq!(*listener.discard_calls.lock().unwrap(), 1);
        assert_eq!(*listener.half_calls.lock().unwrap(), 0);
        let half_mq = MessageQueue::new(build_half_topic(), "broker-a", 0);
        assert_eq!(svc.bridge.fetch_consume_offset(&half_mq), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// check() 回查路径：超免疫期（born 120s 前）+ 非新存 → putBack 重排 +
    /// resolveHalfMsg；重排后的新存消息触发 fresh-store break（Java 196-200 行）
    #[test]
    fn check_resolves_timed_out_half() {
        use crate::common::message::now_millis;
        let (store, dir) = test_store("check_resolve");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let mut inner = prepared_inner("RTopic", 0, "PG_R");
        inner.message_ext.born_timestamp = now_millis() - 120_000;
        let r = svc.prepare_message(inner);
        assert_eq!(r.status, PutMessageStatus::Ok);
        // storeTimestamp 落盘时打点，check 的 startTime 在其后：50ms 间隔
        // 保证 `storeTimestamp >= startTime` 的 fresh-store 判定为假（确定性）
        std::thread::sleep(std::time::Duration::from_millis(50));

        let listener = CountingCheckListener::default();
        svc.check(6000, 15, &listener);
        assert_eq!(*listener.half_calls.lock().unwrap(), 1);
        assert_eq!(*listener.discard_calls.lock().unwrap(), 0);
        // 原半消息消费（0→1）+ 重排副本落 half 队列（共 2 条）
        let half_mq = MessageQueue::new(build_half_topic(), "broker-a", 0);
        assert_eq!(svc.bridge.fetch_consume_offset(&half_mq), 1);
        let half = store.get_message(build_half_topic(), 0, 0, 10).expect("store readable in test");
        assert_eq!(half.msg_found_list.len(), 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// end_message_transaction 终态金子：sysFlag=COMMIT、TRAN_MSG 已清除
    /// （Java 132/136 行调用方步骤内聚）、REAL_* 已清除、UNIQ 保留
    #[test]
    fn end_message_transaction_clears_tran_msg_and_resets_sysflag() {
        let (store, dir) = test_store("end_golden");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let put = svc.prepare_message(prepared_inner("GoldTopic", 7, "PG_G"));
        assert_eq!(put.status, PutMessageStatus::Ok);
        let header = EndTransactionRequestHeader::new(
            "PG_G",
            0,
            put.wrote_offset,
            message_sys_flag::TRANSACTION_COMMIT_TYPE,
            false,
            "tx-g",
            "m-g",
        );
        let half = svc.get_half_message_by_offset(header.commit_log_offset);
        let half_msg = half.prepare_message.clone().unwrap();
        let restored =
            TransactionalMessageService::end_message_transaction(&half_msg, &header);
        assert_eq!(restored.message_ext.message.topic, "GoldTopic");
        assert_eq!(restored.message_ext.queue_id, 7);
        // Java 132 行：half 的 NOT 位重置为 COMMIT
        assert_eq!(
            restored.message_ext.sys_flag,
            message_sys_flag::TRANSACTION_COMMIT_TYPE
        );
        // Java 136 行：TRAN_MSG 清除（否则 commit_log prologue 误改回 half）
        assert!(!restored
            .message_ext
            .message
            .properties
            .contains_key(message_const::PROPERTY_TRANSACTION_PREPARED));
        assert!(!restored
            .message_ext
            .message
            .properties
            .contains_key(message_const::PROPERTY_REAL_TOPIC));
        assert!(!restored
            .message_ext
            .message
            .properties
            .contains_key(message_const::PROPERTY_REAL_QUEUE_ID));
        assert!(restored
            .message_ext
            .message
            .properties
            .contains_key(message_const::PROPERTY_UNIQ_KEY));
        // 落盘字节同样无 TRAN_MSG（bytes_props 与属性表一致）
        let send = svc.bridge.put_message_return_result(restored);
        assert_eq!(send.status, PutMessageStatus::Ok);
        let real = store.get_message("GoldTopic", 7, 0, 10).expect("store readable in test");
        assert_eq!(real.status, GetMessageStatus::Found);
        assert!(!real.msg_found_list[0]
            .message
            .properties
            .contains_key(message_const::PROPERTY_TRANSACTION_PREPARED));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 仅 PREPARED 位、无 TRAN_MSG 属性的直写：不进 half（属性触发器未命中），
    /// 按 doAppend 存原 topic 且 queueOffset=0、不建消费队列（Java 1315-1317 行）
    #[test]
    fn prepared_bit_only_direct_put_stored_but_undispatched() {
        let (store, dir) = test_store("prepared_only");
        let mut ext = MessageExt::new("SoloTopic", b"solo".to_vec(), host());
        ext.sys_flag = message_sys_flag::TRANSACTION_PREPARED_TYPE;
        let mut inner = MessageExtBrokerInner::from_ext(ext);
        let r = store.put_message(&mut inner);
        assert_eq!(r.status, PutMessageStatus::Ok);
        assert_eq!(r.queue_offset, 0);
        store.dispatch_commit_log();
        // 未分发：原 topic 拉不到
        let real = store.get_message("SoloTopic", 0, 0, 10).expect("store readable in test");
        assert_eq!(real.status, GetMessageStatus::NoMessageInQueue);
        // 未改写：half topic 无此消息
        let half = store.get_message(build_half_topic(), 0, 0, 10).expect("store readable in test");
        assert_ne!(half.status, GetMessageStatus::Found);
        // 但 CommitLog 存有原文且 queueOffset=0
        let stored = store.commit_log.get_message(r.wrote_offset).unwrap();
        assert_eq!(stored.queue_offset, 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// op 落盘字节金子：属性串有 TAGS=d、无 UNIQ_KEY（Java 284/289 行顺序：
    /// 属性串先冻结、UNIQ 后进内存 map；解码属性来自落盘字节，故恒无 UNIQ_KEY）
    #[test]
    fn op_message_bytes_have_no_uniq_key() {
        let (store, dir) = test_store("op_golden");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let put = svc.prepare_message(prepared_inner("OpTopic", 4, "PG_OP"));
        assert_eq!(put.status, PutMessageStatus::Ok);
        let half = svc.get_half_message_by_offset(put.wrote_offset);
        assert!(svc.delete_prepare_message(&half.prepare_message.clone().unwrap()));
        let ops = store.get_message(build_op_topic(), 0, 0, 10).expect("store readable in test");
        assert_eq!(ops.status, GetMessageStatus::Found);
        let op = &ops.msg_found_list[0];
        assert_eq!(op.message.body, b"0");
        assert_eq!(
            op.message.properties.get(message_const::PROPERTY_TAGS).map(|s| s.as_str()),
            Some(REMOVETAG)
        );
        assert!(!op
            .message
            .properties
            .contains_key(message_const::PROPERTY_UNIQ_KEY));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// calculateOpOffset：连续段推进
    #[test]
    fn calculate_op_offset_advances_contiguous() {        let mut done = vec![2, 0, 1, 5];
        assert_eq!(TransactionalMessageService::calculate_op_offset(&mut done, 0), 3);
        assert_eq!(TransactionalMessageService::calculate_op_offset(&mut vec![], 7), 7);
    }

    /// op queue 同 half 的 brokerName/queueId（writeOp 选址语义）
    #[test]
    fn fetch_message_queues_shape() {
        let (store, _dir) = test_store("mq_shape");
        let svc = TransactionalMessageService::new(store, "broker-a");
        let set = svc.bridge.fetch_message_queues(build_half_topic());
        assert!(set.contains(&MessageQueue::new(build_half_topic(), "broker-a", 0)));
    }

    /// fetch_message_queues 多队列：readQueueNums 参数化（默认 1 单测直行）。
    #[test]
    fn fetch_message_queues_multi_queue() {
        let (store, dir) = test_store("mq_multi");
        let svc = TransactionalMessageService::new(store, "broker-a");
        // 默认 1
        assert_eq!(svc.bridge.fetch_message_queues(build_half_topic()).len(), 1);
        // 调大 → 0..N-1
        svc.bridge.set_read_queue_nums(3);
        let set = svc.bridge.fetch_message_queues(build_half_topic());
        assert_eq!(set.len(), 3);
        for i in 0..3 {
            assert!(set.contains(&MessageQueue::new(build_half_topic(), "broker-a", i)));
        }
        // 0 → 空集（Java: readQueueNums>0 才组装）
        svc.bridge.set_read_queue_nums(0);
        assert!(svc.bridge.fetch_message_queues(build_half_topic()).is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// consume-offset 落盘金子：consumerOffset.json 三层嵌套 group/topic/queue。
    #[test]
    fn consume_offset_persist_and_load_roundtrip() {
        let (store, dir) = test_store("off_rt");
        let svc = TransactionalMessageService::new(store, "broker-a");
        let half_mq = MessageQueue::new(build_half_topic(), "broker-a", 0);
        let op_mq = MessageQueue::new(build_op_topic(), "broker-a", 0);
        svc.bridge.update_consume_offset(&half_mq, 11);
        svc.bridge.update_consume_offset(&op_mq, 4);
        assert!(svc.bridge.persist_consume_offsets());
        let raw = std::fs::read_to_string(dir.join("config").join("consumerOffset.json")).unwrap();
        // 金子：group 值为 "CID_RMQ_SYS_TRANS"（Java MixAll 常量名 CID_SYS_RMQ_TRANS
        // 的值即此，注意名值字母序不同），topic/queue 升序
        let expected = "{\"offsetTable\":{\"CID_RMQ_SYS_TRANS\":{\"RMQ_SYS_TRANS_HALF_TOPIC\":{\"0\":11},\"RMQ_SYS_TRANS_OP_HALF_TOPIC\":{\"0\":4}}}}";
        assert_eq!(raw, expected);
        // 新 bridge（同 store）load 恢复
        let bridge2 = TransactionalMessageBridge::new(svc.bridge.store.clone(), "broker-a");
        assert!(bridge2.load_consume_offsets());
        assert_eq!(bridge2.fetch_consume_offset(&half_mq), 11);
        assert_eq!(bridge2.fetch_consume_offset(&op_mq), 4);
        // 缺文件（首启）→ true 空表
        let dir2 = std::env::temp_dir().join("arookieofc_mq_txn_off_missing");
        let _ = std::fs::remove_dir_all(&dir2);
        let config = crate::store::commit_log::MessageStoreConfig {
            store_path_root_dir: dir2.clone(),
            ..Default::default()
        };
        let store2 = Arc::new(DefaultMessageStore::new(config));
        let bridge3 = TransactionalMessageBridge::new(store2, "broker-a");
        assert!(bridge3.load_consume_offsets());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(dir2);
    }

    /// check() 结束落盘 consumeOffset.json（回查进度不丢）。
    #[test]
    fn check_persists_consume_offsets() {
        let (store, dir) = test_store("check_persist");
        let svc = TransactionalMessageService::new(store.clone(), "broker-a");
        let mut inner = prepared_inner("PTopic", 0, "PG_P");
        inner.message_ext.born_timestamp = now_millis() - 120_000; // 超免疫期→重排
        assert_eq!(svc.prepare_message(inner).status, PutMessageStatus::Ok);
        // storeTimestamp 落盘打点在后：50ms 间隔保证 fresh-store 判定为假
        std::thread::sleep(std::time::Duration::from_millis(50));
        let listener = CountingCheckListener::default();
        svc.check(6000, 15, &listener);
        assert_eq!(*listener.half_calls.lock().unwrap(), 1);
        let raw = std::fs::read_to_string(dir.join("config").join("consumerOffset.json")).unwrap();
        assert!(
            raw.contains("\"RMQ_SYS_TRANS_HALF_TOPIC\":{\"0\":1}"),
            "half 进度 0→1 已落盘：{}",
            raw
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// TransactionalMessageCheckService：60s 周期（此处 50ms）后台线程
    /// 触发回查；shutdown 可停止（Java ServiceThread 对等）。
    #[test]
    fn check_service_thread_runs_and_stops() {
        let (store, dir) = test_store("check_svc");
        let svc = Arc::new(TransactionalMessageService::new(store, "broker-a"));
        let mut inner = prepared_inner("SvcTopic", 0, "PG_S");
        inner.message_ext.born_timestamp = now_millis() - 120_000; // 超免疫期
        assert_eq!(svc.prepare_message(inner).status, PutMessageStatus::Ok);
        std::thread::sleep(std::time::Duration::from_millis(50)); // 新存判定确定性
        let counter = Arc::new(CountingCheckListener::default());
        let listener: Arc<dyn TransactionalCheckListener + Send + Sync> = counter.clone();
        let checker =
            TransactionalMessageCheckService::with_config(svc, listener, 6000, 15, 50);
        assert!(checker.is_stopped(), "启动前 stopped");
        checker.start();
        assert!(!checker.is_stopped(), "启动后运行中");
        checker.start(); // 重复 start 幂等
        std::thread::sleep(std::time::Duration::from_millis(600));
        checker.shutdown();
        assert!(checker.is_stopped(), "shutdown 后 stopped");
        assert!(
            *counter.half_calls.lock().unwrap() >= 1,
            "后台周期内至少回查一次"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// consume offset 回退 minOffset + 提交后命中
    #[test]
    fn consume_offset_fallback_and_commit() {
        let (store, dir) = test_store("offsets");
        let svc = TransactionalMessageService::new(store, "broker-a");
        let mq = MessageQueue::new(build_half_topic(), "broker-a", 0);
        assert_eq!(svc.bridge.fetch_consume_offset(&mq), 0);
        svc.bridge.update_consume_offset(&mq, 7);
        assert_eq!(svc.bridge.fetch_consume_offset(&mq), 7);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 单测用可变配置：计数各访问器调用，值可中途改写
    ///（Java 每轮重读 `BrokerConfig` 的可观测对等体）。
    struct CountingCheckConfig {
        timeout_calls: Mutex<usize>,
        max_calls: Mutex<usize>,
        interval_calls: Mutex<usize>,
        timeout: Mutex<i64>,
        max: i32,
        interval: u64,
    }

    impl TransactionCheckConfig for CountingCheckConfig {
        fn transaction_timeout(&self) -> i64 {
            *self.timeout_calls.lock().unwrap() += 1;
            *self.timeout.lock().unwrap()
        }
        fn transaction_check_max(&self) -> i32 {
            *self.max_calls.lock().unwrap() += 1;
            self.max
        }
        fn transaction_check_interval(&self) -> u64 {
            *self.interval_calls.lock().unwrap() += 1;
            self.interval
        }
    }

    /// Java 50-52 行：`onWaitEnd` 每轮重读 timeout/checkMax；
    /// Java 42 行：interval 只在起步读，单轮不读
    #[test]
    fn check_once_rereads_timeout_and_max_each_pass() {
        let (store, dir) = test_store("check_once_cfg");
        let svc = Arc::new(TransactionalMessageService::new(store, "broker-a"));
        let listener = Arc::new(CountingCheckListener::default());
        let checker = TransactionalMessageCheckService::new(svc, listener);
        let cfg = CountingCheckConfig {
            timeout_calls: Mutex::new(0),
            max_calls: Mutex::new(0),
            interval_calls: Mutex::new(0),
            timeout: Mutex::new(6000),
            max: 15,
            interval: 50,
        };
        checker.check_once(&cfg);
        // 中途改值 → 下一轮读到新值（重读的可观测证明）
        *cfg.timeout.lock().unwrap() = 1;
        checker.check_once(&cfg);
        assert_eq!(*cfg.timeout_calls.lock().unwrap(), 2);
        assert_eq!(*cfg.max_calls.lock().unwrap(), 2);
        assert_eq!(
            *cfg.interval_calls.lock().unwrap(),
            0,
            "interval 只在 run() 起步读一次，单轮不读"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// `start_dynamic`：interval 只读一次（Java 42 行），timeout 每轮重读
    ///（Java 50-52 行）；shutdown 可停止
    #[test]
    fn start_dynamic_reads_interval_once_and_timeout_per_pass() {
        let (store, dir) = test_store("check_dyn");
        let svc = Arc::new(TransactionalMessageService::new(store, "broker-a"));
        let listener = Arc::new(CountingCheckListener::default());
        let checker = TransactionalMessageCheckService::new(svc, listener);
        let cfg = Arc::new(CountingCheckConfig {
            timeout_calls: Mutex::new(0),
            max_calls: Mutex::new(0),
            interval_calls: Mutex::new(0),
            timeout: Mutex::new(6000),
            max: 15,
            interval: 50,
        });
        checker.start_dynamic(cfg.clone());
        checker.start_dynamic(cfg.clone()); // 重复调用幂等（单线程）
        std::thread::sleep(std::time::Duration::from_millis(300));
        checker.shutdown();
        assert!(checker.is_stopped());
        assert_eq!(
            *cfg.interval_calls.lock().unwrap(),
            1,
            "checkInterval 只在起步读一次"
        );
        assert!(
            *cfg.timeout_calls.lock().unwrap() >= 2,
            "每轮重读 timeout，300ms/50ms 应多轮，实际 {}",
            *cfg.timeout_calls.lock().unwrap()
        );
        assert_eq!(
            *cfg.max_calls.lock().unwrap(),
            *cfg.timeout_calls.lock().unwrap(),
            "每轮 timeout/checkMax 成对重读"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// C1 `@CFNotNull` 统一规则 + `checkFields()`：
    /// - 缺失 `@CFNotNull` 字段 → `Err("<field> is null")`
    ///   （Java 反射 throw 被 catch 吞后留初值、`checkFields` 再拦截的
    ///   可观测结果同义；Rust 在 `from_ext_fields` 侧 fail-fast）；
    /// - `commitOrRollback ∉ {NOT, COMMIT, ROLLBACK}` →
    ///   `Err("commitOrRollback field wrong")`
    ///   （`EndTransactionRequestHeader.java:47-61` 行 `checkFields` 原文）；
    /// - 数值 present 但非法 → `Err("<field> format wrong")`。
    #[test]
    fn end_transaction_check_fields_missing_and_wrong() {
        use crate::common::message_sys_flag;
        let mut full = HashMap::new();
        full.insert("producerGroup".to_string(), "PG".to_string());
        full.insert("tranStateTableOffset".to_string(), "0".to_string());
        full.insert("commitLogOffset".to_string(), "123".to_string());
        full.insert(
            "commitOrRollback".to_string(),
            message_sys_flag::TRANSACTION_COMMIT_TYPE.to_string(),
        );
        full.insert("msgId".to_string(), "M1".to_string());
        let ok = EndTransactionRequestHeader::from_ext_fields(&full).unwrap();
        assert_eq!(ok.msg_id, "M1");
        assert!(!ok.from_transaction_check);

        // 缺 msgId（@CFNotNull）
        let mut missing = full.clone();
        missing.remove("msgId");
        assert_eq!(
            EndTransactionRequestHeader::from_ext_fields(&missing).unwrap_err(),
            "msgId is null"
        );
        // 缺 producerGroup（@CFNotNull 首字段）
        let mut missing_pg = full.clone();
        missing_pg.remove("producerGroup");
        assert_eq!(
            EndTransactionRequestHeader::from_ext_fields(&missing_pg).unwrap_err(),
            "producerGroup is null"
        );
        // 非法取值 99 → checkFields 拦截
        let mut wrong = full.clone();
        wrong.insert("commitOrRollback".to_string(), "99".to_string());
        assert_eq!(
            EndTransactionRequestHeader::from_ext_fields(&wrong).unwrap_err(),
            "commitOrRollback field wrong"
        );
        // 非法数值 → format wrong
        let mut bad_num = full.clone();
        bad_num.insert("commitLogOffset".to_string(), "x".to_string());
        assert_eq!(
            EndTransactionRequestHeader::from_ext_fields(&bad_num).unwrap_err(),
            "commitLogOffset format wrong"
        );
    }

    /// `CheckTransactionStateRequestHeader.checkFields()` 为空实现
    /// （Java 原文空方法）—— 缺字段仍由 `@CFNotNull` 统一规则拦截。
    #[test]
    fn check_transaction_state_missing_required_field() {
        let empty = HashMap::new();
        assert!(
            CheckTransactionStateRequestHeader::from_ext_fields(&empty).is_err(),
            "空表须因 @CFNotNull 缺字段失败"
        );
    }
}

#[cfg(test)]
mod transaction_journal_tests {
    use super::*;
    use std::collections::BTreeMap;

    /// 内存 `TransactionStore`（测试桩；生产实现 `JDBCTransactionStore` 依赖 JDBC，
    /// std-only deferred，见模块注记）。
    #[allow(deprecated)]
    struct MemoryTransactionStore {
        open: bool,
        table: BTreeMap<i64, TransactionRecord>,
    }

    #[allow(deprecated)]
    impl TransactionStore for MemoryTransactionStore {
        fn open(&mut self) -> bool {
            self.open = true;
            true
        }
        fn close(&mut self) {
            self.open = false;
        }
        fn put(&mut self, trs: Vec<TransactionRecord>) -> bool {
            for tr in trs {
                self.table.insert(tr.offset, tr);
            }
            true
        }
        fn remove(&mut self, pks: Vec<i64>) {
            for pk in pks {
                self.table.remove(&pk);
            }
        }
        fn traverse(&self, pk: i64, nums: usize) -> Vec<TransactionRecord> {
            self.table.range(pk..).take(nums).map(|(_, v)| v.clone()).collect()
        }
        fn total_records(&self) -> u64 {
            self.table.len() as u64
        }
        fn min_pk(&self) -> i64 {
            self.table.keys().next().copied().unwrap_or(0)
        }
        fn max_pk(&self) -> i64 {
            self.table.keys().next_back().copied().unwrap_or(0)
        }
    }

    // Java TransactionRecord/TransactionStore：put/traverse/remove/total/min/max。
    #[allow(deprecated)]
    #[test]
    fn journal_types_round_trip() {
        let mut store = MemoryTransactionStore { open: false, table: BTreeMap::new() };
        assert!(store.open());
        let mut tr = TransactionRecord::default();
        tr.set_offset(100);
        tr.set_producer_group("PG_TX");
        assert_eq!(tr.offset(), 100);
        assert_eq!(tr.producer_group(), "PG_TX");
        assert!(store.put(vec![tr]));
        let mut tr2 = TransactionRecord::default();
        tr2.set_offset(200);
        tr2.set_producer_group("PG_TX");
        assert!(store.put(vec![tr2]));
        assert_eq!(store.total_records(), 2);
        assert_eq!(store.min_pk(), 100);
        assert_eq!(store.max_pk(), 200);
        let page = store.traverse(100, 1);
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].offset(), 100);
        store.remove(vec![100]);
        assert_eq!(store.total_records(), 1);
        store.close();
    }
}
