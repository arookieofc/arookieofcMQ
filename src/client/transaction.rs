//! producer 事务侧 —— 1:1 对齐 `org.apache.rocketmq.client.producer` 事务族
//!
//! | Rust 项 | Java 对应 |
//! |---|---|
//! | `LocalTransactionState` | `LocalTransactionState`（`COMMIT_MESSAGE`/`ROLLBACK_MESSAGE`/`UNKNOW`，拼写沿用原文） |
//! | `TransactionListener` | `TransactionListener`（`executeLocalTransaction` + `checkLocalTransaction`） |
//! | `TransactionCheckListener` | `TransactionCheckListener`（deprecated，`checkLocalTransactionState`） |
//! | `TransactionMQProducer` | `TransactionMQProducer`（监听器槽位 + 1/1/60s/2000 回查池配置） + `DefaultMQProducerImpl` 的事务分支（`initTransactionEnv`/`checkTransactionState`/`processTransactionState`） |
//!
//! 调用链（`check()` 之后半段，承接 `broker/check_service.rs` 的 39 帧）：
//! ```text
//! Java:  ClientRemotingProcessor.checkTransactionState —selectProducer→
//!        MQProducerInner.checkTransactionState —checkExecutor→
//!        deprecated checkListener 优先 else 新 listener（缺省 UNKNOW，异常记 remark）
//!        → processTransactionState（header 装配 + fromTransactionCheck=true）
//!        → endTransactionOneway（37，timeout 3000）→ EndTransactionProcessor
//! 本项目: 同构（`check_transaction_state` 即整体 submit 进 `checkExecutor`；
//!        `end_sender: Arc<dyn EndTransactionSender>` 为 37 发射口）。
//! ```
//!
//! 范围说明：`sendMessageInTransaction`（半消息发送 + `executeLocalTransaction`
//! 的调用方）落在 `producer.rs` 的 `DefaultMQProducer` 上（半消息复用发送内核）；
//! 本文件除回查链外另提供事务发送面类型（`TransactionSendResult` /
//! `LocalTransactionExecuter`）。demo 的半消息经 TCP `SEND_MESSAGE` 直发
//!（`TRAN_MSG=true`）。

use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::hook::{EndTransactionContext, EndTransactionHook};
use super::producer::SendStatus;
use super::rebalance::MessageQueue;
use super::trace::{AsyncTraceDispatcher, DispatcherType, EndTransactionTraceHookImpl};
use crate::broker::broker2client::msg_uniq_id;
use crate::client::mq_client_api::EndTransactionSender;
use crate::common::executor::CallerRunsThreadPool;
use crate::common::message::{message_const, message_sys_flag, Message, MessageExt};
use crate::store::transaction::{
    CheckTransactionStateRequestHeader, EndTransactionRequestHeader,
};

// ---------------------------------------------------------------------------
// LocalTransactionState —— 对齐同名枚举（UNKNOW 拼写沿用 Java 原文）
// ---------------------------------------------------------------------------

/// Java: `LocalTransactionState` —— 本地事务执行/回查结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalTransactionState {
    /// Java: `COMMIT_MESSAGE`
    CommitMessage,
    /// Java: `ROLLBACK_MESSAGE`
    RollbackMessage,
    /// Java: `UNKNOW`（原文拼写，非 `UNKNOWN`）
    Unknow,
}

// ---------------------------------------------------------------------------
// TransactionListener / TransactionCheckListener —— 对齐同名接口
// ---------------------------------------------------------------------------

/// Java: `TransactionListener`（新版回查 API）。
pub trait TransactionListener: Send + Sync {
    /// Java: `executeLocalTransaction(Message msg, Object arg)` —— 半消息发送成功后
    /// 执行本地事务（`sendMessageInTransaction` 未移植，此处仅形状对齐）。
    fn execute_local_transaction(&self, msg: &Message, arg: Option<&str>)
        -> LocalTransactionState;
    /// Java: `checkLocalTransaction(MessageExt msg)` —— 回查本地事务状态。
    fn check_local_transaction(&self, msg: &MessageExt) -> LocalTransactionState;
}

/// Java: `TransactionCheckListener`（`@Deprecated`，`checkLocalTransactionState`）。
/// `check_transaction_state` 内优先于新版 `TransactionListener` 选用。
pub trait TransactionCheckListener: Send + Sync {
    /// Java: `checkLocalTransactionState(MessageExt)`。
    fn check_local_transaction_state(&self, msg: &MessageExt) -> LocalTransactionState;
}

// ---------------------------------------------------------------------------
// TransactionSendResult / LocalTransactionExecuter —— 事务发送面类型
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.producer.TransactionSendResult` ——
/// `sendMessageInTransaction` 的返回（组装见
/// `DefaultMQProducerImpl-tx.java:1320-1327`：`setSendStatus(sendResult.getSendStatus())`
/// / `setMsgId(sendResult.getMsgId())` / `setMessageQueue(sendResult.getMessageQueue())`
/// / `setQueueOffset(sendResult.getQueueOffset())` /
/// `setTransactionId(sendResult.getTransactionId())` /
/// `setLocalTransactionState(localTransactionState)`；
/// 注意原文到 `:1327 return` 为止从不调 `setRemark`，remark 恒 null。
/// `:1372` 的 `"executeLocalTransactionBranch exception: ..."` 只属于 end 请求的
/// remark（经 `endTransactionOneway` 发出），不是结果字段；
/// 本地无该类的独立源码文件，按回执组装行号对齐）。
///
/// 偏差：`messageQueue` 在 4.9.2 为 `MessageQueue` 值对象；此处同构复用
/// `rebalance::MessageQueue`（`topic/brokerName/queueId` 三字段一致）。
#[derive(Debug, Clone)]
pub struct TransactionSendResult {
    /// Java: `sendStatus`（`:1321`）
    pub send_status: SendStatus,
    /// Java: `msgId`（`:1322`）
    pub msg_id: String,
    /// Java: `messageQueue`（`:1323`）
    pub message_queue: MessageQueue,
    /// Java: `queueOffset`（`:1324`）
    pub queue_offset: i64,
    /// Java: `transactionId`（`:1325`；`sendMessageInTransaction:1280-1283` 由
    /// `UNIQ_CLIENT_MESSAGE_ID_KEYIDX` 回填，本项目无 broker 回执头的
    /// `transactionId` setter，按同源 UNIQ 值组装）
    pub transaction_id: Option<String>,
    /// Java: `localTransactionState`（`:1326`）
    pub local_transaction_state: LocalTransactionState,
    /// Java: `remark`（恒 null，见模块头注记；`endTransaction` 请求异常口径见 `:1372`
    /// `"executeLocalTransactionBranch exception: " + e.toString()`，经 37 头发出）
    pub remark: Option<String>,
}

/// Java: `LocalTransactionExecuter`（旧版事务执行器接口，
/// `sendMessageInTransaction(Message, LocalTransactionExecuter, Object)` 的参数；
/// 注意 `Executer` 拼写沿用 Java 原文）。
///
/// 与 `TransactionListener` 的分工（`DefaultMQProducerImpl-tx.java:1284-1289`）：
/// executer 非空则优先调用其 `executeLocalTransactionBranch`，否则回落
/// `TransactionListener#executeLocalTransaction`。
pub trait LocalTransactionExecuter: Send + Sync {
    /// Java: `executeLocalTransactionBranch(Message msg, Object arg)`。
    fn execute_local_transaction_branch(
        &self,
        msg: &Message,
        arg: Option<&str>,
    ) -> LocalTransactionState;
}

// ---------------------------------------------------------------------------
// TransactionMQProducer —— 对齐同名类 + DefaultMQProducerImpl 事务分支
// ---------------------------------------------------------------------------

/// Java: `TransactionMQProducer` 默认值（`checkThreadPoolMinSize=1` /
/// `checkThreadPoolMaxSize=1` / `checkRequestHoldMax=2000`；
/// keepAlive 由 `initTransactionEnv` 的 `1000 * 60` 毫秒给定）。
const CHECK_THREAD_POOL_MIN_SIZE: usize = 1;
const CHECK_THREAD_POOL_MAX_SIZE: usize = 1;
const CHECK_REQUEST_HOLD_MAX: usize = 2000;

/// 共享内核（`check_transaction_state` 把 'static 任务丢进回查池——
/// 内核以 `Arc` 共享；与 broker 侧 listener 的 `Shared` 同构）。
struct Inner {
    /// Java: `defaultMQProducer.getProducerGroup()`
    producer_group: String,
    /// Java: `TransactionMQProducer#transactionListener`
    listener: Mutex<Option<Arc<dyn TransactionListener>>>,
    /// Java: `TransactionMQProducer#transactionCheckListener`（deprecated）
    deprecated_listener: Mutex<Option<Arc<dyn TransactionCheckListener>>>,
    /// Java: `DefaultMQProducerImpl#checkExecutor`（`initTransactionEnv` 装配：
    /// producer 自带 executor 优先，否则按 1/1/60s/2000 新建）。
    check_executor: CallerRunsThreadPool,
    /// Java: `mQClientFactory.getMQClientAPIImpl()` 的 37 发射口
    /// （`endTransactionOneway` 经此发出；单测注入 Fake）。
    end_sender: Arc<dyn EndTransactionSender>,
    /// Java: `DefaultMQProducerImpl#endTransactionHookList`（回查面投影；
    /// 发送面同表位于 `DefaultMQProducer`，见该类型注记）。
    end_transaction_hooks: Mutex<Vec<Arc<dyn EndTransactionHook>>>,
    /// Java: `TransactionMQProducer#traceDispatcher`（`enableMsgTrace=true` 时装配；
    /// 缺省 `None` = trace OFF）。
    trace_dispatcher: Mutex<Option<Arc<AsyncTraceDispatcher>>>,
}

/// Java: `TransactionMQProducer` + `DefaultMQProducerImpl` 的事务分支。
///
/// `checkExecutor` 归属说明：Java 侧池子挂在 `DefaultMQProducerImpl` 上、
/// 配置取自 `TransactionMQProducer`（`initTransactionEnv`）；本项目
/// `DefaultMQProducer` 为进程内形态无事务分支，池子直接由本类型持有，
/// 构造参数与 Java 两分支的并集等价（默认 1/1/60s/2000）。
pub struct TransactionMQProducer {
    inner: Arc<Inner>,
}

impl TransactionMQProducer {
    /// 生产构造（`TcpEndTransactionSender` + 默认 1/1/60s/2000 回查池）。
    pub fn new(producer_group: &str) -> Self {
        Self::with_sender(
            producer_group,
            Arc::new(crate::client::mq_client_api::TcpEndTransactionSender),
        )
    }

    /// 测试构造（注入 `FakeEndTransactionSender`）。
    pub fn with_sender(
        producer_group: &str,
        end_sender: Arc<dyn EndTransactionSender>,
    ) -> Self {
        let pool_name = format!("Transaction-check-{}", producer_group);
        Self {
            inner: Arc::new(Inner {
                producer_group: producer_group.to_string(),
                listener: Mutex::new(None),
                deprecated_listener: Mutex::new(None),
                check_executor: CallerRunsThreadPool::new(
                    CHECK_THREAD_POOL_MIN_SIZE,
                    CHECK_THREAD_POOL_MAX_SIZE,
                    Duration::from_secs(60),
                    CHECK_REQUEST_HOLD_MAX,
                    &pool_name,
                ),
                end_sender,
                end_transaction_hooks: Mutex::new(Vec::new()),
                trace_dispatcher: Mutex::new(None),
            }),
        }
    }

    /// Java: `getProducerGroup()`
    pub fn producer_group(&self) -> String {
        self.inner.producer_group.clone()
    }

    /// Java: `setTransactionListener(...)`
    pub fn set_transaction_listener(&self, listener: Arc<dyn TransactionListener>) {
        *self.inner.listener.lock().unwrap() = Some(listener);
    }

    /// Java: `setTransactionCheckListener(...)`（deprecated）
    pub fn set_transaction_check_listener(
        &self,
        listener: Arc<dyn TransactionCheckListener>,
    ) {
        *self.inner.deprecated_listener.lock().unwrap() = Some(listener);
    }

    // Wave D3 —— 回查面 endTransaction 钩子 + trace 门面
    //
    // 对齐 `DefaultMQProducerImpl#registerEndTransactionHook /
    // hasEndTransactionHook / executeEndTransactionHook(:990-1000) /
    // doExecuteEndTransactionHook(:1002-1015)`（tag 42df791 原文）。
    // 回查链 `checkTransactionState:410` 以 `fromTransactionCheck=true` 调用；
    // 发送面 `endTransaction:1368`（`fromCheck=false`）位于
    // `DefaultMQProducer::end_transaction`，见该方法注记。

    /// Java: `registerEndTransactionHook`
    pub fn register_end_transaction_hook(&self, hook: Arc<dyn EndTransactionHook>) {
        self.inner.end_transaction_hooks.lock().unwrap().push(hook);
    }

    /// Java: `hasEndTransactionHook`
    pub fn has_end_transaction_hook(&self) -> bool {
        !self.inner.end_transaction_hooks.lock().unwrap().is_empty()
    }

    /// Java: `executeEndTransactionHook`（`:990-1000`；逐钩子吞错继续）。
    pub fn execute_end_transaction_hook(&self, ctx: &EndTransactionContext) {
        for hook in self.inner.end_transaction_hooks.lock().unwrap().iter() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook.end_transaction(ctx);
            }));
        }
    }

    /// Java: `doExecuteEndTransactionHook(msg, msgId, brokerAddr, state, fromCheck)`
    /// （`:1002-1015`；空表跳过）。回查面 `from_transaction_check=true`，
    /// `transactionId` 取回查头透传值（Java `:1371` 以外回查链无 `msg.getTransactionId()`，
    /// `doExecute` 统一读 `msg.getTransactionId()`；`MessageExt` 此处取消息属性
    /// `__transactionId__`，缺省空串，见偏差注）。
    pub fn do_execute_end_transaction_hook(
        &self,
        msg: &Message,
        msg_id: &str,
        broker_addr: &str,
        state: LocalTransactionState,
        from_transaction_check: bool,
    ) {
        if !self.has_end_transaction_hook() {
            return;
        }
        let ctx = EndTransactionContext {
            producer_group: self.inner.producer_group.clone(),
            message: msg.clone(),
            broker_addr: broker_addr.to_string(),
            msg_id: msg_id.to_string(),
            transaction_id: msg
                .get_property(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
                .cloned()
                .filter(|s| !s.is_empty())
                .unwrap_or_default(),
            transaction_state: state,
            from_transaction_check,
        };
        self.execute_end_transaction_hook(&ctx);
    }

    /// Java: `TransactionMQProducer(namespace, group, rpcHook, enableMsgTrace,
    /// customizedTraceTopic)` 构造块（`TransactionMQProducer.java:54-55` 经
    /// `super(...)` 复用 `DefaultMQProducer` 同名块）：`AsyncTraceDispatcher(PRODUCE)` +
    /// `registerEndTransactionHook(new EndTransactionTraceHookImpl(...))`。
    /// 偏差：发送面 `SendMessageTraceHookImpl` 挂在 `DefaultMQProducer` 表上，
    /// 此处仅注册回查面可达的 endTransaction 钩子（同进程双表语义见模块头）。
    pub fn enable_msg_trace(&self, customized_trace_topic: Option<&str>) {
        let dispatcher = Arc::new(AsyncTraceDispatcher::new(
            &self.inner.producer_group,
            DispatcherType::Produce,
            customized_trace_topic,
        ));
        self.register_end_transaction_hook(Arc::new(EndTransactionTraceHookImpl::new(
            Arc::clone(&dispatcher),
        )));
        *self.inner.trace_dispatcher.lock().unwrap() = Some(dispatcher);
    }

    /// trace dispatcher 投影（`None` = OFF）。
    pub fn trace_dispatcher(&self) -> Option<Arc<AsyncTraceDispatcher>> {
        self.inner.trace_dispatcher.lock().unwrap().clone()
    }

    /// trace 上报排空（`AsyncTraceDispatcher#flush` 调用方驱动口径；OFF 时 no-op）。
    pub fn flush_trace(&self) -> Result<(), String> {
        if let Some(d) = self.trace_dispatcher() {
            return d.flush();
        }
        Ok(())
    }

    /// Java: `DefaultMQProducerImpl#checkTransactionState(addr, msg, header)`
    /// （336-421 行）——把整段逻辑包成 `Runnable` 提交进 `checkExecutor`
    /// （此处 `submit` 即 `checkExecutor.submit(request)`），随即返回。
    pub fn check_transaction_state(
        &self,
        broker_addr: &str,
        msg: &MessageExt,
        header: &CheckTransactionStateRequestHeader,
    ) {
        let inner = Arc::clone(&self.inner);
        let broker_addr = broker_addr.to_string();
        let message = msg.clone();
        let check_header = header.clone();
        // submit 借 receiver，闭包移另一个 clone（避免 E0505 先借后移）。
        let task_inner = Arc::clone(&inner);
        let submitter = Arc::clone(&inner);
        submitter.check_executor.submit(move || {
            let inner = task_inner;
            let group = inner.producer_group.clone();
            // Java 344-345 行：deprecated checkListener() 优先，else 新 listener
            let deprecated = inner.deprecated_listener.lock().unwrap().clone();
            let current = inner.listener.lock().unwrap().clone();
            if deprecated.is_some() || current.is_some() {
                // Java 347 行：缺省 UNKNOW
                let mut local_state = LocalTransactionState::Unknow;
                let mut exception: Option<String> = None;
                // Java 349-364 行：try { deprecated ? checkLocalTransactionState
                // : checkLocalTransaction } catch (Throwable e) 记 error + exception。
                // （`catch_unwind` 对应 `catch (Throwable)`；eprintln! 对应 log.error。）
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if let Some(l) = deprecated.as_ref() {
                        l.check_local_transaction_state(&message)
                    } else if let Some(l) = current.as_ref() {
                        eprintln!("Used new check API in transaction message");
                        l.check_local_transaction(&message)
                    } else {
                        eprintln!(
                            "CheckTransactionState, pick transactionListener by group[{}] failed",
                            group
                        );
                        LocalTransactionState::Unknow
                    }
                }));
                match outcome {
                    Ok(s) => local_state = s,
                    Err(_) => {
                        eprintln!(
                            "Broker call checkTransactionState, but checkLocalTransactionState exception"
                        );
                        exception = Some("check listener panicked".to_string());
                    }
                }
                Self::process_transaction_state(
                    &inner,
                    local_state,
                    &message,
                    &check_header,
                    &broker_addr,
                    exception,
                );
            } else {
                // Java 368-370 行：两监听器皆空
                eprintln!(
                    "CheckTransactionState, pick transactionCheckListener by group[{}] failed",
                    group
                );
            }
        });
    }

    /// Java: `processTransactionState`（374-419 行）——装配
    /// `EndTransactionRequestHeader`（commitLogOffset/producerGroup/
    /// tranStateTableOffset 取自回查头，`fromTransactionCheck=true`；
    /// msgId = `UNIQ_CLIENT_MESSAGE_ID_KEYIDX` 缺省回落 `getMsgId`，
    /// 此处 `msg_uniq_id` 同义；transactionId 透传）→ 状态映射
    /// COMMIT→8 / ROLLBACK→12（warn）/ UNKNOW→NOT（warn）→ remark 组装 →
    /// `doExecuteEndTransactionHook(:410, fromTransactionCheck=true)` →
    /// `endTransactionOneway(brokerAddr, header, remark, 3000)`，
    /// 异常 `log.error("endTransactionOneway exception", e)`。
    /// （Java 的 3000ms 超时在 std-only 无对应——`invoke_oneway` 阻塞写出，偏差已注。）
    fn process_transaction_state(
        inner: &Arc<Inner>,
        local_state: LocalTransactionState,
        message: &MessageExt,
        check_header: &CheckTransactionStateRequestHeader,
        broker_addr: &str,
        exception: Option<String>,
    ) {
        // Java: String msgId = message.getUserProperty(UNIQ_CLIENT_MESSAGE_ID_KEYIDX);
        // if (msgId == null) msgId = message.getMsgId() —— 此处 msg_uniq_id 同义
        // （UNIQ_KEY 属性优先，缺失回落 create_message_id 合成串）。
        let msg_id = message
            .message
            .properties
            .get(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| msg_uniq_id(message));
        let mut this_header = EndTransactionRequestHeader {
            commit_log_offset: check_header.commit_log_offset,
            producer_group: inner.producer_group.clone(),
            tran_state_table_offset: check_header.tran_state_table_offset,
            commit_or_rollback: message_sys_flag::TRANSACTION_NOT_TYPE,
            from_transaction_check: true,
            msg_id,
            transaction_id: check_header.transaction_id.clone(),
        };
        match local_state {
            LocalTransactionState::CommitMessage => {
                this_header.commit_or_rollback = message_sys_flag::TRANSACTION_COMMIT_TYPE;
            }
            LocalTransactionState::RollbackMessage => {
                this_header.commit_or_rollback = message_sys_flag::TRANSACTION_ROLLBACK_TYPE;
                eprintln!(
                    "when broker check, client rollback this transaction, {:?}",
                    this_header
                );
            }
            LocalTransactionState::Unknow => {
                this_header.commit_or_rollback = message_sys_flag::TRANSACTION_NOT_TYPE;
                eprintln!(
                    "when broker check, client does not know this transaction state, {:?}",
                    this_header
                );
            }
        }
        let remark = exception.map(|e| format!("checkLocalTransactionState Exception: {}", e));
        // Java `:410`（`doExecuteEndTransactionHook(msg, uniqueKey, brokerAddr,
        // localTransactionState, true)`）——回查面 `fromTransactionCheck=true`。
        Self::do_execute_on_inner(
            inner,
            &message.message,
            &this_header.msg_id,
            broker_addr,
            local_state,
            true,
        );
        if let Err(e) =
            inner
                .end_sender
                .end_transaction_oneway(broker_addr, &this_header, remark.as_deref())
        {
            eprintln!("endTransactionOneway exception {}", e);
        }
    }

    /// `process_transaction_state` 内的 `doExecute`（`&Arc<Inner>` 可达的表操作；
    /// 公开 `do_execute_end_transaction_hook(&self, ...)` 的内核，见该方法注记）。
    fn do_execute_on_inner(
        inner: &Arc<Inner>,
        msg: &Message,
        msg_id: &str,
        broker_addr: &str,
        state: LocalTransactionState,
        from_transaction_check: bool,
    ) {
        if inner.end_transaction_hooks.lock().unwrap().is_empty() {
            return;
        }
        let ctx = EndTransactionContext {
            producer_group: inner.producer_group.clone(),
            message: msg.clone(),
            broker_addr: broker_addr.to_string(),
            msg_id: msg_id.to_string(),
            transaction_id: msg
                .get_property(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
                .cloned()
                .filter(|s| !s.is_empty())
                .unwrap_or_default(),
            transaction_state: state,
            from_transaction_check,
        };
        for hook in inner.end_transaction_hooks.lock().unwrap().iter() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook.end_transaction(&ctx);
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::in_process::InProcessBroker;
    use crate::client::mq_client_api::EndTransactionSender;
    use crate::client::producer::DefaultMQProducer;
    use crate::common::message::message_const;
    use crate::remoting::command::{RemotingCommand, RequestCode};
    use std::collections::HashMap;
    use std::net::{Ipv4Addr, SocketAddrV4};

    /// 测试 37 发射口（记录 + 可注错）。
    struct FakeEndSender {
        sent: Mutex<Vec<(String, RemotingCommand)>>,
        fail: Mutex<Option<String>>,
    }

    impl EndTransactionSender for FakeEndSender {
        fn end_transaction_oneway(
            &self,
            broker_addr: &str,
            header: &EndTransactionRequestHeader,
            remark: Option<&str>,
        ) -> Result<(), String> {
            let mut request =
                RemotingCommand::create_request(RequestCode::EndTransaction);
            for (k, v) in header.to_ext_fields() {
                request.set_ext_field(&k, &v);
            }
            request.remark = remark.map(|s| s.to_string());
            self.sent
                .lock()
                .unwrap()
                .push((broker_addr.to_string(), request));
            if let Some(e) = self.fail.lock().unwrap().clone() {
                return Err(e);
            }
            Ok(())
        }
    }

    struct CommitListener;
    impl TransactionListener for CommitListener {
        fn execute_local_transaction(
            &self,
            _msg: &Message,
            _arg: Option<&str>,
        ) -> LocalTransactionState {
            LocalTransactionState::CommitMessage
        }
        fn check_local_transaction(&self, _msg: &MessageExt) -> LocalTransactionState {
            LocalTransactionState::CommitMessage
        }
    }

    struct RollbackListener;
    impl TransactionCheckListener for RollbackListener {
        fn check_local_transaction_state(
            &self,
            _msg: &MessageExt,
        ) -> LocalTransactionState {
            LocalTransactionState::RollbackMessage
        }
    }

    fn test_producer(
        sender: Arc<FakeEndSender>,
    ) -> (TransactionMQProducer, Arc<FakeEndSender>) {
        let p = TransactionMQProducer::with_sender("PID_TXN", sender.clone());
        (p, sender)
    }

    fn check_msg() -> (MessageExt, CheckTransactionStateRequestHeader) {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut msg = MessageExt::new("RMQ_SYS_TRANS_HALF_TOPIC", b"half".to_vec(), host);
        msg.queue_offset = 3;
        msg.commit_log_offset = 7788;
        let mut props = HashMap::new();
        props.insert(
            message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.to_string(),
            "TX-U-9".to_string(),
        );
        props.insert(
            message_const::PROPERTY_PRODUCER_GROUP.to_string(),
            "PID_TXN".to_string(),
        );
        msg.message.properties = props;
        let header =
            CheckTransactionStateRequestHeader::new(3, 7788, "TX-U-9", "TX-U-9", "OFF-9");
        (msg, header)
    }

    fn wait_for(cond: impl Fn() -> bool) {
        let start = std::time::Instant::now();
        while !cond() {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "等待回查任务执行超时"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// 新版 listener：COMMIT → 37 头（fromTransactionCheck=true, commitOrRollback=8，
    /// group/tranOffset/commitOffset/msgId/transactionId 逐一对齐）。
    #[test]
    fn new_listener_commit_assembles_end_header() {
        let sender = Arc::new(FakeEndSender {
            sent: Mutex::new(Vec::new()),
            fail: Mutex::new(None),
        });
        let (p, sender) = test_producer(sender);
        p.set_transaction_listener(Arc::new(CommitListener));
        let (msg, header) = check_msg();
        p.check_transaction_state("127.0.0.1:10911", &msg, &header);
        wait_for(|| !sender.sent.lock().unwrap().is_empty());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "127.0.0.1:10911");
        let req = &sent[0].1;
        assert_eq!(req.code, RequestCode::EndTransaction as i32);
        assert_eq!(req.get_ext_field("producerGroup"), Some("PID_TXN"));
        assert_eq!(req.get_ext_field("tranStateTableOffset"), Some("3"));
        assert_eq!(req.get_ext_field("commitLogOffset"), Some("7788"));
        assert_eq!(req.get_ext_field("commitOrRollback"), Some("8"));
        assert_eq!(req.get_ext_field("fromTransactionCheck"), Some("true"));
        assert_eq!(req.get_ext_field("msgId"), Some("TX-U-9"));
        assert_eq!(req.get_ext_field("transactionId"), Some("TX-U-9"));
        assert!(req.remark.is_none());
    }

    /// deprecated 优先于新版：同时设置时走 ROLLBACK（12）。
    #[test]
    fn deprecated_listener_wins_over_new() {
        let sender = Arc::new(FakeEndSender {
            sent: Mutex::new(Vec::new()),
            fail: Mutex::new(None),
        });
        let (p, sender) = test_producer(sender);
        p.set_transaction_listener(Arc::new(CommitListener));
        p.set_transaction_check_listener(Arc::new(RollbackListener));
        let (msg, header) = check_msg();
        p.check_transaction_state("127.0.0.1:10911", &msg, &header);
        wait_for(|| !sender.sent.lock().unwrap().is_empty());
        let sent = sender.sent.lock().unwrap();
        assert_eq!(
            sent[0].1.get_ext_field("commitOrRollback"),
            Some("12"),
            "deprecated 监听器须优先"
        );
    }

    /// 双空监听器：warn + 不发射（Java 368-370 行）。
    #[test]
    fn no_listener_sends_nothing() {
        let sender = Arc::new(FakeEndSender {
            sent: Mutex::new(Vec::new()),
            fail: Mutex::new(None),
        });
        let (p, sender) = test_producer(sender);
        let (msg, header) = check_msg();
        p.check_transaction_state("127.0.0.1:10911", &msg, &header);
        // 异步无发射：短睡后仍为空（有发射则必已落记录）
        std::thread::sleep(Duration::from_millis(200));
        assert!(sender.sent.lock().unwrap().is_empty());
    }

    /// 37 发射失败被吞（Java catch → log.error）：任务内消化，不炸。
    #[test]
    fn end_send_failure_is_swallowed() {
        let sender = Arc::new(FakeEndSender {
            sent: Mutex::new(Vec::new()),
            fail: Mutex::new(Some("refused".to_string())),
        });
        let (p, sender) = test_producer(sender);
        p.set_transaction_listener(Arc::new(CommitListener));
        let (msg, header) = check_msg();
        p.check_transaction_state("127.0.0.1:10911", &msg, &header);
        wait_for(|| !sender.sent.lock().unwrap().is_empty());
    }

    /// 不决断执行器（发送侧 UNKNOW 桩；回查侧恒 UNKNOW 的发送侧对应）。
    struct UnknowExecuter;

    impl LocalTransactionExecuter for UnknowExecuter {
        fn execute_local_transaction_branch(
            &self,
            _msg: &Message,
            _arg: Option<&str>,
        ) -> LocalTransactionState {
            LocalTransactionState::Unknow
        }
    }

    /// 发送侧→回查侧往返：真仓半消息（UNKNOW）→ 37 待定回执（NOT，
    /// `fromTransactionCheck=false`）→ 按回执位点组装 39 回查头 →
    /// `check_transaction_state` → 37 COMMIT 回执（`fromTransactionCheck=true`）。
    /// 覆盖 `sendMessageInTransaction:1314-1318` 与
    /// `processTransactionState:374-419` 的衔接（位点/UNIQ/事务 ID 全链透传）。
    #[test]
    fn half_send_offsets_feed_check_roundtrip() {
        use crate::store::commit_log::MessageStoreConfig;

        let dir = std::env::temp_dir().join("arookieofc_mq_txn_roundtrip");
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let broker = Arc::new(InProcessBroker::new(config, 4));
        let producer = DefaultMQProducer::new("PID_TXN_RT", broker);
        let send_sender = Arc::new(FakeEndSender {
            sent: Mutex::new(Vec::new()),
            fail: Mutex::new(None),
        });
        let dyn_sender: Arc<dyn EndTransactionSender> = send_sender.clone();
        producer.set_end_transaction_sender(dyn_sender);
        // UNKNOW：本地分支不决断，但 end 照常发射（Java :1314-1318），
        // broker 侧 pending 等回查（`EndTransactionProcessor.java:99-107`）。
        let mut msg = Message::new("TopicTest", None, None, b"half".to_vec());
        let txn = producer
            .send_message_in_transaction(
                &mut msg,
                Some(&UnknowExecuter as &dyn LocalTransactionExecuter),
                None,
                None,
            )
            .expect("半消息应发送成功");
        assert_eq!(txn.local_transaction_state, LocalTransactionState::Unknow);
        assert!(txn.remark.is_none());
        let uniq = txn
            .transaction_id
            .clone()
            .expect("UNIQ_KEY 应回填 transactionId");
        // 发送侧 end：fromTransactionCheck=false + NOT_TYPE(0)。
        let commit_offset: i64 = {
            let sent = send_sender.sent.lock().unwrap();
            assert_eq!(sent.len(), 1);
            let (addr, req) = &sent[0];
            assert_eq!(addr, "InProcessBroker");
            assert_eq!(req.get_ext_field("fromTransactionCheck"), Some("false"));
            assert_eq!(req.get_ext_field("commitOrRollback"), Some("0"));
            assert_eq!(req.get_ext_field("producerGroup"), Some("PID_TXN_RT"));
            assert_eq!(
                req.get_ext_field("msgId").map(|s| s.to_string()),
                Some(txn.msg_id.clone())
            );
            req.get_ext_field("commitLogOffset")
                .expect("应有 commitLogOffset")
                .parse()
                .expect("commitLogOffset 应为整数")
        };
        // broker 侧回查：按半位点组装 39 头 → client check → COMMIT 回执。
        let check_sender = Arc::new(FakeEndSender {
            sent: Mutex::new(Vec::new()),
            fail: Mutex::new(None),
        });
        let dyn_check: Arc<dyn EndTransactionSender> = check_sender.clone();
        let ctp = TransactionMQProducer::with_sender("PID_TXN_RT", dyn_check);
        ctp.set_transaction_listener(Arc::new(CommitListener));
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new("TopicTest", b"half".to_vec(), host);
        ext.queue_offset = txn.queue_offset;
        ext.commit_log_offset = commit_offset;
        ext.message.properties.insert(
            message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.to_string(),
            uniq.clone(),
        );
        let check = CheckTransactionStateRequestHeader::new(
            txn.queue_offset,
            commit_offset,
            &uniq,
            &uniq,
            &txn.msg_id,
        );
        ctp.check_transaction_state("127.0.0.1:10911", &ext, &check);
        wait_for(|| !check_sender.sent.lock().unwrap().is_empty());
        let sent = check_sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let req = &sent[0].1;
        assert_eq!(req.get_ext_field("fromTransactionCheck"), Some("true"));
        assert_eq!(req.get_ext_field("commitOrRollback"), Some("8"));
        assert_eq!(req.get_ext_field("producerGroup"), Some("PID_TXN_RT"));
        assert_eq!(
            req.get_ext_field("tranStateTableOffset")
                .map(|s| s.to_string()),
            Some(txn.queue_offset.to_string())
        );
        assert_eq!(
            req.get_ext_field("commitLogOffset").map(|s| s.to_string()),
            Some(commit_offset.to_string())
        );
        assert_eq!(req.get_ext_field("msgId"), Some(uniq.as_str()));
        assert_eq!(req.get_ext_field("transactionId"), Some(uniq.as_str()));
        assert!(req.remark.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
