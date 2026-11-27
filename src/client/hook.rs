//! client hook 家族 —— 1:1 对齐 `org.apache.rocketmq.client.hook` 包
//! （tag 42df791；`CheckForbiddenException.java` / `FilterMessageListener.java`
//! 在 4.9.2 tag 中不存在，不移植；`hook/SendMessageHook.java` 的 broker 侧对应物
//! 位于 `broker::hooks`（`broker.mqtrace`），此处仅收客户端侧 5 对接口 + 上下文）。
//!
//! | Rust 项 | Java 原型（`client/.../client/hook/<X>.java`） |
//! |---|---|
//! | `CommunicationMode` | `impl/CommunicationMode.java:19-25`（SYNC/ASYNC/ONEWAY） |
//! | `ConsumeReturnType` | `consumer/listener/ConsumeReturnType.java:21-43` |
//! | `CheckForbiddenHook` / `CheckForbiddenContext` | `CheckForbiddenHook.java:22-26` / `CheckForbiddenContext.java:24-...` |
//! | `SendMessageHook` / `SendMessageContext` | `SendMessageHook.java:18-24` / `SendMessageContext.java:23-...` |
//! | `ConsumeMessageHook` / `ConsumeMessageContext` | `ConsumeMessageHook.java:18-24` / `ConsumeMessageContext.java:21-...` |
//! | `EndTransactionHook` / `EndTransactionContext` | `EndTransactionHook.java:18-24` / `EndTransactionContext.java:23-...` |
//! | `FilterMessageHook` / `FilterMessageContext` | `FilterMessageHook.java:19-23` / `FilterMessageContext.java:23-...` |
//!
//! 调用点对齐（Java 行号均为 tag 42df791 原文）：
//! - `DefaultMQProducerImpl#sendKernelImpl:764-774`（checkForbidden，异常直抛）
//!   / `:776-794`（before）/ `:885-907`（after，成功 + 三类异常各一处）——
//!   见 `DefaultMQProducer::{execute_check_forbidden_hook, execute_send_message_hook_*}`；
//! - `DefaultMQProducerImpl#executeCheckForbiddenHook:950-956`（无 try/catch，首错直抛）
//!   / `#executeSendMessageHookBefore:962-972` / `#executeSendMessageHookAfter:974-984`
//!   （逐钩子 `catch (Throwable)` + warn 后继续）——同上；
//! - `DefaultMQProducerImpl#doExecuteEndTransactionHook:1002-1015`
//!   （`executeEndTransactionHook:990-1000` 逐钩子吞错）——
//!   见 `DefaultMQProducer::do_execute_end_transaction_hook` 与事务回查面
//!   `TransactionMQProducer::do_execute_end_transaction_hook`；
//! - `ConsumeMessageConcurrentlyService:371-380`（before：group/mq/msgs/success=false +
//!   空 props）/ `:416-431`（after 前 `props[CONSUME_CONTEXT_TYPE]=returnType.name()`，
//!   再 `status/success` + after）——见 `DefaultMQPushConsumer::{execute_hook_before,
//!   execute_hook_after}`；`ConsumeMessageOrderlyService:463-474/524-536` 同形；
//! - `DefaultMQPullConsumerImpl#pullSyncImpl:270-282` /
//!   `DefaultLitePullConsumerImpl#pull:925-936`（processPullResult 后
//!   before(success=false) → status=SUCCESS → success=true → after）——
//!   见 `DefaultMQPullConsumer::pull_sync_impl` 与 lite 拉取面；
//! - `PullAPIWrapper#processPullResult:91-96`（tag 过滤后组装上下文 + `executeHook:131-141`
//!   逐钩子 `catch (Throwable)` + error 日志）——见 `PullAPIWrapper::{has_hook, execute_hook}`。
//!
//! DEVIATIONS（std-only，无线格式影响）：
//! - `CheckForbiddenContext#arg`（Java `Object`）收敛为 `Option<String>`；
//!   `SendMessageContext#producer`（Java `DefaultMQProducerImpl` 回指，仅供
//!   `MQClientAPIImpl.java:536/551/633` 异步 after 分发）收敛为 `Option<String>`
//!   （producerGroup 标记；Rust 在同一点内联分发 after，无需回指）；
//! - `SendMessageContext#mqTraceContext` / `ConsumeMessageContext#mqTraceContext`
//!   （Java `Object`）收敛为 `Option<TraceContext>`（4.9.2 实际只存 trace 上下文）；
//! - `FilterMessageContext#msgList`（Java 与调用方同列表引用，`setMsgList` 替换被
//!   后续流程忽略、仅元素级改动可见）收敛为 `&mut Vec<MessageExt>` 直接外借——
//!   元素改动可见（与 Java 同），整表替换同样可见（比 Java 多，文档至此）；
//! - 钩子抛 panic（Java `catch (Throwable)`）一律 `catch_unwind` 后继续
//!   （checkForbidden 除外：Java 无 try/catch，首错直抛，此处 `Err` 直返）；
//! - `namespace`（Java 经 `NamespaceUtil` 剥离/重挂）在本树无命名空间传输，
//!   上下文置空串（producer 面 `without_namespace` 剥离后的用户态值照常用）。

use std::collections::HashMap;

use crate::client::rebalance::MessageQueue;
use crate::client::trace::TraceContext;
use crate::client::transaction::LocalTransactionState;
use crate::common::message::{Message, MessageExt, MessageType};

// ---------------------------------------------------------------------------
// CommunicationMode —— 对齐 org.apache.rocketmq.client.impl.CommunicationMode
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.impl.CommunicationMode`
/// （`CommunicationMode.java:19-25`）：`SYNC, ASYNC, ONEWAY`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommunicationMode {
    /// Java: `SYNC`（`CommunicationMode.java:22`）
    Sync,
    /// Java: `ASYNC`（`CommunicationMode.java:23`）
    Async,
    /// Java: `ONEWAY`（`CommunicationMode.java:24`）
    Oneway,
}

// ---------------------------------------------------------------------------
// ConsumeReturnType —— 对齐 org.apache.rocketmq.client.consumer.listener.ConsumeReturnType
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.consumer.listener.ConsumeReturnType`
/// （`ConsumeReturnType.java:21-43`）。
///
/// 消费 trace 的 `SubAfter.contextCode` 即此枚举 `ordinal()`（`ConsumeMessageTraceHookImpl`
/// 经 `props[CONSUME_CONTEXT_TYPE]` 的 `valueOf(...).ordinal()` 回填）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumeReturnType {
    /// Java: `SUCCESS`（`:26`）
    Success,
    /// Java: `TIME_OUT`（`:30`，原文下划线命名）
    TimeOut,
    /// Java: `EXCEPTION`（`:34`）
    Exception,
    /// Java: `RETURNNULL`（`:38`）
    ReturnNull,
    /// Java: `FAILED`（`:42`）
    Failed,
}

impl ConsumeReturnType {
    /// Java: `ConsumeReturnType.valueOf(name).ordinal()`（trace after 钩子口径）。
    /// 未知名返回 `None`（Java 抛 `IllegalArgumentException`；调用方缺省 0，见偏差注记）。
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "SUCCESS" => Some(ConsumeReturnType::Success),
            "TIME_OUT" => Some(ConsumeReturnType::TimeOut),
            "EXCEPTION" => Some(ConsumeReturnType::Exception),
            "RETURNNULL" => Some(ConsumeReturnType::ReturnNull),
            "FAILED" => Some(ConsumeReturnType::Failed),
            _ => None,
        }
    }

    /// Java: 声明序即 `ordinal()`（`:22-42` 顺序 0-4）。
    pub fn ordinal(self) -> i32 {
        match self {
            ConsumeReturnType::Success => 0,
            ConsumeReturnType::TimeOut => 1,
            ConsumeReturnType::Exception => 2,
            ConsumeReturnType::ReturnNull => 3,
            ConsumeReturnType::Failed => 4,
        }
    }
}

// ---------------------------------------------------------------------------
// CheckForbidden —— 对齐 CheckForbiddenHook.java / CheckForbiddenContext.java
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.hook.CheckForbiddenContext`
/// （`CheckForbiddenContext.java:24-118`；`toString` 原文误标 `SendMessageContext`，
/// 此处 `Debug` 派生等价）。
#[derive(Debug, Clone)]
pub struct CheckForbiddenContext {
    /// Java: `nameSrvAddr`（`:25`）
    pub name_srv_addr: String,
    /// Java: `group`（`:26`）
    pub group: String,
    /// Java: `message`（`:27`）
    pub message: Message,
    /// Java: `mq`（`:28`）
    pub mq: MessageQueue,
    /// Java: `brokerAddr`（`:29`）
    pub broker_addr: String,
    /// Java: `communicationMode`（`:30`）
    pub communication_mode: CommunicationMode,
    /// Java: `sendResult`（`:31`；发送核组装时恒 null，此处 `None`）
    pub send_result: Option<crate::client::producer::SendResult>,
    /// Java: `exception`（`:32`；`Exception` 收敛为 `String` 展示）
    pub exception: Option<String>,
    /// Java: `arg`（`:33`；`Object` 收敛为 `Option<String>`，见模块头偏差）
    pub arg: Option<String>,
    /// Java: `unitMode`（`:34`）
    pub unit_mode: bool,
}

/// Java: `org.apache.rocketmq.client.hook.CheckForbiddenHook`
/// （`CheckForbiddenHook.java:22-26`）：`hookName()` + `checkForbidden(ctx)`
/// （抛 `MQClientException`；Rust 侧 `Err(String)`）。
pub trait CheckForbiddenHook: Send + Sync {
    /// Java: `hookName()`（`:24`）
    fn hook_name(&self) -> &str;
    /// Java: `checkForbidden(context) throws MQClientException`（`:26`）
    fn check_forbidden(&self, ctx: &CheckForbiddenContext) -> Result<(), String>;
}

// ---------------------------------------------------------------------------
// SendMessage —— 对齐 SendMessageHook.java / SendMessageContext.java
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.hook.SendMessageContext`
/// （`SendMessageContext.java:23-...`；字段 getter/setter 一一对应）。
#[derive(Debug, Clone)]
pub struct SendMessageContext {
    /// Java: `producerGroup`（`:25`）
    pub producer_group: String,
    /// Java: `message`（`:26`）
    pub message: Message,
    /// Java: `mq`（`:27`）
    pub mq: MessageQueue,
    /// Java: `brokerAddr`（`:28`）
    pub broker_addr: String,
    /// Java: `bornHost`（`:29`；`DefaultMQProducerImpl:781` 取 `getClientIP()`，
    /// 本树取 `client_id`，见装配点注记）
    pub born_host: String,
    /// Java: `communicationMode`（`:30`）
    pub communication_mode: CommunicationMode,
    /// Java: `sendResult`（`:31`；before 时 `None`，after 回填）
    pub send_result: Option<crate::client::producer::SendResult>,
    /// Java: `exception`（`:32`；异常分支回填展示串）
    pub exception: Option<String>,
    /// Java: `mqTraceContext`（`:33`；`Object` 收敛为 `Option<TraceContext>`）
    pub mq_trace_context: Option<TraceContext>,
    /// Java: `props`（`:34`）
    pub props: Option<HashMap<String, String>>,
    /// Java: `producer`（`:35`；回指收敛为 group 标记，见模块头偏差）
    pub producer: Option<String>,
    /// Java: `msgType`（`:37`，缺省 `Normal_Msg`）
    pub msg_type: MessageType,
    /// Java: `namespace`（`:38`）
    pub namespace: String,
}

impl SendMessageContext {
    /// 发送核 before 装配（`DefaultMQProducerImpl:777-794`）：两段顺序 `if`
    /// （先 TRAN_MSG=`"true"` → `Trans_Msg_Half`，再 `__STARTDELIVERTIME`/DELAY →
    /// `Delay_Msg` 覆盖；双置位时 DELAY 胜出，`Delay_Msg` ordinal 3）。
    /// 否则 `Normal_Msg`。
    pub fn classify_msg_type(msg: &Message) -> MessageType {
        let mut msg_type = MessageType::NormalMsg;
        let tran = msg
            .get_property(crate::common::message::message_const::PROPERTY_TRANSACTION_PREPARED)
            .map(|v| v == "true")
            .unwrap_or(false);
        if tran {
            msg_type = MessageType::TransMsgHalf;
        }
        let delay = msg
            .get_property("__STARTDELIVERTIME")
            .or_else(|| {
                msg.get_property(
                    crate::common::message::message_const::PROPERTY_DELAY_TIME_LEVEL,
                )
            })
            .is_some();
        if delay {
            msg_type = MessageType::DelayMsg;
        }
        msg_type
    }
}

/// Java: `org.apache.rocketmq.client.hook.SendMessageHook`
/// （`SendMessageHook.java:18-24`）。
pub trait SendMessageHook: Send + Sync {
    /// Java: `hookName()`（`:20`）
    fn hook_name(&self) -> &str;
    /// Java: `sendMessageBefore(context)`（`:22`）
    fn send_message_before(&self, ctx: &mut SendMessageContext);
    /// Java: `sendMessageAfter(context)`（`:24`）
    fn send_message_after(&self, ctx: &mut SendMessageContext);
}

// ---------------------------------------------------------------------------
// ConsumeMessage —— 对齐 ConsumeMessageHook.java / ConsumeMessageContext.java
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.hook.ConsumeMessageContext`
/// （`ConsumeMessageContext.java:21-...`）。
#[derive(Debug, Clone)]
pub struct ConsumeMessageContext {
    /// Java: `consumerGroup`（`:22`）
    pub consumer_group: String,
    /// Java: `msgList`（`:23`）
    pub msg_list: Vec<MessageExt>,
    /// Java: `mq`（`:24`）
    pub mq: MessageQueue,
    /// Java: `success`（`:25`）
    pub success: bool,
    /// Java: `status`（`:26`；`ConsumeConcurrentlyStatus#toString` 口径）
    pub status: Option<String>,
    /// Java: `mqTraceContext`（`:27`；收敛为 `Option<TraceContext>`）
    pub mq_trace_context: Option<TraceContext>,
    /// Java: `props`（`:28`；`CONSUME_CONTEXT_TYPE` 由 after 前回填）
    pub props: Option<HashMap<String, String>>,
    /// Java: `namespace`（`:29`）
    pub namespace: String,
}

/// Java: `ConsumeContextType` 属性键（`MixAll.java:82`，
/// `MixAll.CONSUME_CONTEXT_TYPE = "ConsumeContextType"`）。
pub const CONSUME_CONTEXT_TYPE: &str = "ConsumeContextType";

/// Java: `org.apache.rocketmq.client.hook.ConsumeMessageHook`
/// （`ConsumeMessageHook.java:18-24`）。
pub trait ConsumeMessageHook: Send + Sync {
    /// Java: `hookName()`（`:20`）
    fn hook_name(&self) -> &str;
    /// Java: `consumeMessageBefore(context)`（`:22`）
    fn consume_message_before(&self, ctx: &mut ConsumeMessageContext);
    /// Java: `consumeMessageAfter(context)`（`:24`）
    fn consume_message_after(&self, ctx: &mut ConsumeMessageContext);
}

// ---------------------------------------------------------------------------
// EndTransaction —— 对齐 EndTransactionHook.java / EndTransactionContext.java
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.hook.EndTransactionContext`
/// （`EndTransactionContext.java:23-...`）。
#[derive(Debug, Clone)]
pub struct EndTransactionContext {
    /// Java: `producerGroup`（`:24`）
    pub producer_group: String,
    /// Java: `message`（`:25`）
    pub message: Message,
    /// Java: `brokerAddr`（`:26`）
    pub broker_addr: String,
    /// Java: `msgId`（`:27`）
    pub msg_id: String,
    /// Java: `transactionId`（`:28`；`Message#getTransactionId` 内存字段）
    pub transaction_id: String,
    /// Java: `transactionState`（`:29`）
    pub transaction_state: LocalTransactionState,
    /// Java: `fromTransactionCheck`（`:30`）
    pub from_transaction_check: bool,
}

/// Java: `org.apache.rocketmq.client.hook.EndTransactionHook`
/// （`EndTransactionHook.java:18-24`）。
pub trait EndTransactionHook: Send + Sync {
    /// Java: `hookName()`（`:20`）
    fn hook_name(&self) -> &str;
    /// Java: `endTransaction(context)`（`:23`）
    fn end_transaction(&self, ctx: &EndTransactionContext);
}

// ---------------------------------------------------------------------------
// FilterMessage —— 对齐 FilterMessageHook.java / FilterMessageContext.java
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.hook.FilterMessageContext`
/// （`FilterMessageContext.java:23-...`；`toString` 误标 `ConsumeMessageContext`，
/// 此处 `Debug` 派生等价）。
///
/// `msg_list` 外借调用方实表（偏差见模块头；`arg` 的 Java `Object` 收敛为
/// `Option<String>`）。
#[derive(Debug)]
pub struct FilterMessageContext<'a> {
    /// Java: `consumerGroup`（`:24`）
    pub consumer_group: String,
    /// Java: `msgList`（`:25`；外借实表）
    pub msg_list: &'a mut Vec<MessageExt>,
    /// Java: `mq`（`:26`）
    pub mq: MessageQueue,
    /// Java: `arg`（`:27`；`Object` 收敛）
    pub arg: Option<String>,
    /// Java: `unitMode`（`:29`）
    pub unit_mode: bool,
}

/// Java: `org.apache.rocketmq.client.hook.FilterMessageHook`
/// （`FilterMessageHook.java:19-23`）。
pub trait FilterMessageHook: Send + Sync {
    /// Java: `hookName()`（`:20`）
    fn hook_name(&self) -> &str;
    /// Java: `filterMessage(context)`（`:22`）
    fn filter_message(&self, ctx: &mut FilterMessageContext<'_>);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    struct RecordHook {
        name: &'static str,
        log: Arc<Mutex<Vec<String>>>,
        veto: bool,
    }

    impl CheckForbiddenHook for RecordHook {
        fn hook_name(&self) -> &str {
            self.name
        }
        fn check_forbidden(&self, _ctx: &CheckForbiddenContext) -> Result<(), String> {
            self.log.lock().unwrap().push("check".to_string());
            if self.veto {
                return Err("forbidden by test".to_string());
            }
            Ok(())
        }
    }

    impl SendMessageHook for RecordHook {
        fn hook_name(&self) -> &str {
            self.name
        }
        fn send_message_before(&self, ctx: &mut SendMessageContext) {
            self.log.lock().unwrap().push(format!("before:{}", ctx.msg_type.ordinal()));
            ctx.props.get_or_insert_with(HashMap::new).insert("k".to_string(), "v".to_string());
        }
        fn send_message_after(&self, ctx: &mut SendMessageContext) {
            self.log
                .lock()
                .unwrap()
                .push(format!("after:{}", ctx.send_result.is_some()));
        }
    }

    impl ConsumeMessageHook for RecordHook {
        fn hook_name(&self) -> &str {
            self.name
        }
        fn consume_message_before(&self, ctx: &mut ConsumeMessageContext) {
            self.log.lock().unwrap().push(format!("cbefore:{}", ctx.msg_list.len()));
        }
        fn consume_message_after(&self, ctx: &mut ConsumeMessageContext) {
            self.log.lock().unwrap().push(format!("cafter:{}:{}", ctx.success, ctx.status.as_deref().unwrap_or("")));
        }
    }

    impl EndTransactionHook for RecordHook {
        fn hook_name(&self) -> &str {
            self.name
        }
        fn end_transaction(&self, ctx: &EndTransactionContext) {
            self.log.lock().unwrap().push(format!(
                "end:{:?}:{}",
                ctx.transaction_state, ctx.from_transaction_check
            ));
        }
    }

    impl FilterMessageHook for RecordHook {
        fn hook_name(&self) -> &str {
            self.name
        }
        fn filter_message(&self, ctx: &mut FilterMessageContext<'_>) {
            self.log.lock().unwrap().push(format!("filter:{}", ctx.msg_list.len()));
            // 元素级改动对调用方可见（Java 同列表引用口径）。
            for m in ctx.msg_list.iter_mut() {
                m.reconsume_times += 1;
            }
        }
    }

    fn test_message() -> Message {
        Message::new("T", Some("tags"), Some("keys"), b"body".to_vec())
    }

    fn test_mq() -> MessageQueue {
        MessageQueue { topic: "T".to_string(), broker_name: "B".to_string(), queue_id: 0 }
    }

    #[test]
    fn hook_traits_dispatch_in_registration_order() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let hooks: Vec<Arc<dyn SendMessageHook>> = vec![
            Arc::new(RecordHook { name: "h1", log: Arc::clone(&log), veto: false }),
            Arc::new(RecordHook { name: "h2", log: Arc::clone(&log), veto: false }),
        ];
        assert_eq!(hooks[0].hook_name(), "h1");
        let mut ctx = SendMessageContext {
            producer_group: "G".to_string(),
            message: test_message(),
            mq: test_mq(),
            broker_addr: "B".to_string(),
            born_host: "127.0.0.1".to_string(),
            communication_mode: CommunicationMode::Sync,
            send_result: None,
            exception: None,
            mq_trace_context: None,
            props: None,
            producer: Some("G".to_string()),
            msg_type: MessageType::NormalMsg,
            namespace: String::new(),
        };
        for h in &hooks {
            h.send_message_before(&mut ctx);
        }
        assert_eq!(*log.lock().unwrap(), vec!["before:0", "before:0"]);
        assert_eq!(ctx.props.as_ref().unwrap().get("k").unwrap(), "v");
        for h in &hooks {
            h.send_message_after(&mut ctx);
        }
        assert_eq!(log.lock().unwrap().len(), 4);
    }

    #[test]
    fn check_forbidden_veto_is_error() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let hook = RecordHook { name: "v", log: Arc::clone(&log), veto: true };
        let ctx = CheckForbiddenContext {
            name_srv_addr: String::new(),
            group: "G".to_string(),
            message: test_message(),
            mq: test_mq(),
            broker_addr: "B".to_string(),
            communication_mode: CommunicationMode::Sync,
            send_result: None,
            exception: None,
            arg: None,
            unit_mode: false,
        };
        assert!(hook.check_forbidden(&ctx).is_err());
        assert_eq!(*log.lock().unwrap(), vec!["check"]);
    }

    #[test]
    fn send_message_context_classifies_half_and_delay() {
        let mut half = test_message();
        half.put_property(
            crate::common::message::message_const::PROPERTY_TRANSACTION_PREPARED,
            "true",
        );
        assert_eq!(SendMessageContext::classify_msg_type(&half), MessageType::TransMsgHalf);
        let mut delay = test_message();
        delay.put_property(
            crate::common::message::message_const::PROPERTY_DELAY_TIME_LEVEL,
            "3",
        );
        assert_eq!(SendMessageContext::classify_msg_type(&delay), MessageType::DelayMsg);
        let mut start_delay = test_message();
        start_delay.put_property("__STARTDELIVERTIME", "123");
        assert_eq!(SendMessageContext::classify_msg_type(&start_delay), MessageType::DelayMsg);
        assert_eq!(
            SendMessageContext::classify_msg_type(&test_message()),
            MessageType::NormalMsg
        );
    }

    #[test]
    fn send_message_context_delay_overwrites_trans_when_both_set() {
        // Java `DefaultMQProducerImpl:786-792` 两段顺序 if：TRANS 先置位，
        // DELAY 后覆盖；双置位时 `Delay_Msg` 胜出（非 `TransMsgHalf` 早返）。
        let mut both = test_message();
        both.put_property(
            crate::common::message::message_const::PROPERTY_TRANSACTION_PREPARED,
            "true",
        );
        both.put_property(
            crate::common::message::message_const::PROPERTY_DELAY_TIME_LEVEL,
            "3",
        );
        assert_eq!(
            SendMessageContext::classify_msg_type(&both),
            MessageType::DelayMsg
        );
        let mut both_start = test_message();
        both_start.put_property(
            crate::common::message::message_const::PROPERTY_TRANSACTION_PREPARED,
            "true",
        );
        both_start.put_property("__STARTDELIVERTIME", "123");
        assert_eq!(
            SendMessageContext::classify_msg_type(&both_start),
            MessageType::DelayMsg
        );
    }

    #[test]
    fn consume_and_end_transaction_contexts_carry_fields() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let hook = RecordHook { name: "c", log: Arc::clone(&log), veto: false };
        let mut ctx = ConsumeMessageContext {
            consumer_group: "G".to_string(),
            msg_list: Vec::new(),
            mq: test_mq(),
            success: false,
            status: None,
            mq_trace_context: None,
            props: Some(HashMap::new()),
            namespace: String::new(),
        };
        hook.consume_message_before(&mut ctx);
        ctx.status = Some("CONSUME_SUCCESS".to_string());
        ctx.success = true;
        hook.consume_message_after(&mut ctx);
        let ectx = EndTransactionContext {
            producer_group: "G".to_string(),
            message: test_message(),
            broker_addr: "B".to_string(),
            msg_id: "M".to_string(),
            transaction_id: "T".to_string(),
            transaction_state: LocalTransactionState::CommitMessage,
            from_transaction_check: true,
        };
        hook.end_transaction(&ectx);
        assert_eq!(
            *log.lock().unwrap(),
            vec!["cbefore:0", "cafter:true:CONSUME_SUCCESS", "end:CommitMessage:true"]
        );
    }

    #[test]
    fn filter_context_borrows_live_list() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let hook = RecordHook { name: "f", log: Arc::clone(&log), veto: false };
        let mut list = vec![test_message()];
        let mut ext_list: Vec<MessageExt> = list
            .drain(..)
            .map(|m| MessageExt::new(
                "T",
                m.body.clone(),
                std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911),
            ))
            .collect();
        {
            let mut ctx = FilterMessageContext {
                consumer_group: "G".to_string(),
                msg_list: &mut ext_list,
                mq: test_mq(),
                arg: None,
                unit_mode: false,
            };
            hook.filter_message(&mut ctx);
        }
        // 元素级改动写回实表（Java 同引用口径）。
        assert_eq!(ext_list[0].reconsume_times, 1);
        assert_eq!(*log.lock().unwrap(), vec!["filter:1"]);
    }

    #[test]
    fn consume_return_type_ordinals_match_java_declaration_order() {
        assert_eq!(ConsumeReturnType::Success.ordinal(), 0);
        assert_eq!(ConsumeReturnType::TimeOut.ordinal(), 1);
        assert_eq!(ConsumeReturnType::Exception.ordinal(), 2);
        assert_eq!(ConsumeReturnType::ReturnNull.ordinal(), 3);
        assert_eq!(ConsumeReturnType::Failed.ordinal(), 4);
        assert_eq!(ConsumeReturnType::parse("SUCCESS"), Some(ConsumeReturnType::Success));
        assert_eq!(ConsumeReturnType::parse("BOGUS"), None);
    }
}
