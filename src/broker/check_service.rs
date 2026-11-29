//! 事务回查定时服务 —— 1:1 对齐
//! `org.apache.rocketmq.broker.transaction` 包
//!
//! | Rust 项 | Java 对应 |
//! |---|---|
//! | `TransactionalMessageCheckListener` | `AbstractTransactionalMessageCheckListener` + `queue/DefaultTransactionalMessageCheckListener`（`sendCheckMessage` + `resolveHalfMsg` + `resolveDiscardMsg` 具体实现） |
//! | `TransactionalMessageCheckService` | `TransactionalMessageCheckService extends ServiceThread`（60s 周期 + `onWaitEnd` 单次全量扫描） |
//!
//! 调用链（`check()` 本体在 `store/transaction.rs`，此处只做触发与回查发射）：
//! ```text
//! Java:  ServiceThread.run —waitForRunning(checkInterval)→ onWaitEnd
//!        → transactionalMessageService.check(timeout, checkMax, listener)
//!        → isNeedCheck → putBackHalfMsgQueue → resolveHalfMsg —executor→
//!          sendCheckMessage（组装 39 头 + REAL_TOPIC/REAL_QID 还原 + storeSize=0
//!          + getAvailableChannel → Broker2Client.checkProducerTransactionState）
//! 本项目: 同构（`Condvar wait_timeout` 模拟 `waitForRunning` 的可唤醒等待）
//! ```

use std::sync::{Arc, Condvar, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::broker::broker2client::{
    create_message_id, msg_uniq_id, Broker2Client, CheckSender, TcpCheckSender,
};
use crate::broker::client_manager::ProducerManager;
use crate::common::executor::CallerRunsThreadPool;
use crate::common::message::{
    encode_properties, message_const, tags_string_to_tags_code, MessageExt,
    MessageExtBrokerInner,
};
use crate::common::topic_validator::RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC;
use crate::store::commit_log::PutMessageStatus;
use crate::store::transaction::{
    CheckTransactionStateRequestHeader, TransactionalCheckListener, TransactionalMessageService,
};

// ---------------------------------------------------------------------------
// 生产回查监听器 —— 对齐 Abstract + Default 两级
// ---------------------------------------------------------------------------

/// Java: `AbstractTransactionalMessageCheckListener#TCMT_QUEUE_NUMS = 1` ——
/// `TRANS_CHECK_MAX_TIME_TOPIC` 的队列数（`createTopicOfTranCheckMaxTime`
/// 参数；`resolveDiscardMsg` 的 `random % TCMT_QUEUE_NUMS` 恒 0）。
pub const TCMT_QUEUE_NUMS: i32 = 1;

/// 共享内核：`resolve_half_msg` 的 `&self` trait 方法把 'static 任务丢进
/// 线程池——内核以 `Arc` 共享，任务带走克隆（Java 侧 `executorService`
/// 为 static 全局，语义同）。
struct Shared<S: CheckSender> {
    /// Java: `brokerController.getProducerManager()`
    producer_manager: Arc<ProducerManager>,
    /// Java: `brokerController.getBroker2Client()`
    broker2client: Broker2Client<S>,
    /// Java: `transactionalMessageService`（仅 discard 路径用；
    /// `check()` 的 service 由 `CheckService` 另持——与 Java
    /// `brokerController.getTransactionalMessageService()` 同源）
    message_service: Arc<TransactionalMessageService>,
    /// Java: `static ExecutorService executorService =
    /// new ThreadPoolExecutor(2, 5, 100, SECONDS, ArrayBlockingQueue(2000),
    /// "Transaction-msg-check-thread", CallerRunsPolicy)`。
    /// Java 为 static 全局；本项目 broker 单 listener 实例持有等价（同进程
    /// 单 BrokerController 同样唯一）。
    executor: CallerRunsThreadPool,
}

/// Java: `AbstractTransactionalMessageCheckListener`（broker 侧）+
/// `queue/DefaultTransactionalMessageCheckListener`（`resolveDiscardMsg` 实现）。
///
/// `brokerController` 解耦为三个直接依赖：
/// `producerManager`（通道选择）+ `Broker2Client`（39 发射）+
/// `transactionalMessageService`（discard 落盘）。`check()` 的
/// `&dyn TransactionalCheckListener` 形参由本类型的 trait 实现承接。
pub struct TransactionalMessageCheckListener<S: CheckSender = TcpCheckSender> {
    shared: Arc<Shared<S>>,
}

impl TransactionalMessageCheckListener<TcpCheckSender> {
    /// 生产构造（`Broker2Client::new()` + 回查专用线程池）。
    pub fn new(
        producer_manager: Arc<ProducerManager>,
        message_service: Arc<TransactionalMessageService>,
    ) -> Self {
        Self::with_sender(producer_manager, message_service, Broker2Client::new())
    }
}

impl<S: CheckSender + 'static> TransactionalMessageCheckListener<S> {
    /// 测试构造（注入 `FakeCheckSender` 的 `Broker2Client`）。
    pub fn with_sender(
        producer_manager: Arc<ProducerManager>,
        message_service: Arc<TransactionalMessageService>,
        broker2client: Broker2Client<S>,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                producer_manager,
                message_service,
                broker2client,
                executor: CallerRunsThreadPool::new(
                    2,
                    5,
                    Duration::from_secs(100),
                    2000,
                    "Transaction-msg-check-thread",
                ),
            }),
        }
    }

    /// Java: `sendCheckMessage(MessageExt msgExt)`（59-76 行），顺序逐一对齐：
    /// 1. 组装 `CheckTransactionStateRequestHeader`（commitLogOffset /
    ///    offsetMsgId=`getMsgId` / msgId=transactionId=`UNIQ_CLIENT_MESSAGE_ID_KEYIDX`
    ///    / tranStateTableOffset=queueOffset）；
    /// 2. `msgExt` 原地改写 topic=`REAL_TOPIC`、queueId=`REAL_QID`、`storeSize=0`；
    /// 3. `groupId = PGROUP` → `getAvailableChannel`；
    /// 4. 通道非空 → `Broker2Client.checkProducerTransactionState`，
    ///    为空 → warn（`Check transaction failed, channel is null. groupId={}`）。
    ///
    /// `REAL_TOPIC` 缺失 / `REAL_QID` 非法 → `Err`（Java 此处 NPE /
    /// NumberFormatException 外抛给 `resolveHalfMsg` 的 catch）。
    /// `storeSize=0` 无对应字段（`MessageExt` 无该项，编码天然不含）。
    pub fn send_check_message(&self, msg: &mut MessageExt) -> Result<(), String> {
        // Java 60-65 行：header 装配
        let uniq = msg
            .message
            .properties
            .get(message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .cloned()
            .unwrap_or_default();
        let header = CheckTransactionStateRequestHeader::new(
            msg.queue_offset,
            msg.commit_log_offset,
            &uniq,
            &uniq,
            &create_message_id(&msg.born_host, msg.commit_log_offset),
        );
        // Java 66-67 行：topic/queueId 还原（getUserProperty 缺值即 null；
        // 此处缺失/非法直接 Err，外抛语义等价）
        let real_topic = msg
            .message
            .properties
            .get(message_const::PROPERTY_REAL_TOPIC)
            .cloned()
            .ok_or_else(|| "REAL_TOPIC is null".to_string())?;
        let real_qid: i32 = msg
            .message
            .properties
            .get(message_const::PROPERTY_REAL_QUEUE_ID)
            .ok_or_else(|| "REAL_QID is null".to_string())?
            .parse()
            .map_err(|_| "REAL_QID format wrong".to_string())?;
        msg.message.topic = real_topic;
        msg.queue_id = real_qid;
        // Java 68-75 行：通道选择 + 发射
        let group = msg
            .message
            .properties
            .get(message_const::PROPERTY_PRODUCER_GROUP)
            .cloned()
            .unwrap_or_default();
        match self.shared.producer_manager.get_available_channel(&group) {
            Some(channel) => {
                self.shared.broker2client.check_producer_transaction_state(
                    &group,
                    &channel,
                    &header,
                    msg,
                );
                Ok(())
            }
            None => {
                eprintln!(
                    "Check transaction failed, channel is null. groupId={}",
                    group
                );
                Ok(())
            }
        }
    }

    /// Java: `resolveDiscardMsg` 具体实现（`DefaultTransactionalMessageCheckListener`
    /// 38-61 行）——超限半消息搬运到 `TRANS_CHECK_MAX_TIME_TOPIC`：
    /// error 日志 + `toMessageExtBrokerInner`（topic=MAXTIME、queueId=`random % 1`=0、
    /// `waitStoreMsgOK=false`，`setMsgId` 略去——无字段）+ `putMessage`；
    /// PUT_OK → info（含 queueOffset/commitLogOffset/real topic），
    /// 否则 error；异常 warn（本项目 `put_message_return_result` 无外抛异常，
    /// 对应 catch 分支恒不可达，略去）。
    /// （`createTopicOfTranCheckMaxTime` 的 TopicConfigManager 在 std-only
    /// 无对应——`put_message` 对任意 topic 直接建队，效果等价。）
    pub fn resolve_discard_msg_inner(&self, msg: &MessageExt) {
        eprintln!(
            "MsgExt:{} has been checked too many times, so discard it by moving it to system topic TRANS_CHECK_MAX_TIME_TOPIC",
            msg_uniq_id(msg),
        );
        let mut ext = msg.clone();
        ext.message.topic = RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC.to_string();
        // Java: ThreadLocalRandom.current().nextInt(99999999) % TCMT_QUEUE_NUMS ——
        // TCMT_QUEUE_NUMS=1 恒 0（不引入随机源，结果恒等）
        let _ = TCMT_QUEUE_NUMS;
        ext.queue_id = 0;
        let bytes_props = encode_properties(&ext.message.properties);
        let tags_code = ext
            .message
            .properties
            .get(message_const::PROPERTY_TAGS)
            .map(|t| tags_string_to_tags_code(t))
            .unwrap_or(0);
        let inner = MessageExtBrokerInner {
            message_ext: ext,
            bytes_props,
            tags_code,
            wait_store_msg_ok: false,
        };
        let put = self
            .shared
            .message_service
            .bridge
            .put_message_return_result(inner);
        if put.status == PutMessageStatus::Ok {
            eprintln!(
                "Put checked-too-many-time half message to TRANS_CHECK_MAX_TIME_TOPIC OK. Restored in queueOffset={}, commitLogOffset={}, real topic={}",
                msg.queue_offset,
                msg.commit_log_offset,
                msg.message
                    .properties
                    .get(message_const::PROPERTY_REAL_TOPIC)
                    .map(|s| s.as_str())
                    .unwrap_or(""),
            );
        } else {
            eprintln!(
                "Put checked-too-many-time half message to TRANS_CHECK_MAX_TIME_TOPIC failed, real topic={}, msgId={}",
                msg.message.topic,
                msg_uniq_id(msg),
            );
        }
    }

    /// 线程池关闭（Java: `shutDown()`）。
    pub fn shut_down(&self) {
        self.shared.executor.shutdown();
    }
}

/// `check()` 的 `&dyn TransactionalCheckListener` 承接（Java: `check(timeout,
/// checkMax, transactionalMessageCheckListener)` 实参即此类型）。
/// - `resolve_half_msg`：克隆后丢进回查线程池（Java `resolveHalfMsg` 异步语义）；
///   线程内调 `send_check_message`，`Err` → `error("Send check message error!")`。
/// - `resolve_discard_msg`：同步搬运（Java 同步 `putMessage`）。
impl<S: CheckSender + 'static> TransactionalCheckListener
    for TransactionalMessageCheckListener<S>
{
    fn resolve_half_msg(&self, msg: &MessageExt) {
        // `&self` 下把 `Arc<Shared>`（非 `&self` 借用）move 进 'static 任务——
        // 壳 listener 只为复用 `send_check_message`，不触及原借用。
        let shared = Arc::clone(&self.shared);
        let submitter = Arc::clone(&shared);
        let mut owned = msg.clone();
        submitter.executor.submit(move || {
            let shell = TransactionalMessageCheckListener { shared };
            if let Err(e) = shell.send_check_message(&mut owned) {
                eprintln!("Send check message error! {}", e);
            }
        });
    }

    fn resolve_discard_msg(&self, msg: &MessageExt) {
        self.resolve_discard_msg_inner(msg);
    }
}

// ---------------------------------------------------------------------------
// TransactionalMessageCheckService —— 对齐 ServiceThread 定时触发
// ---------------------------------------------------------------------------

/// Java: `TransactionalMessageCheckService extends ServiceThread`
/// （25-59 行）—— `getServiceName()` 即类名（线程名）；
/// `run()` 60s 周期 `waitForRunning(checkInterval)`，`onWaitEnd` 取
/// `transactionTimeOut`/`transactionCheckMax` 做单次全量扫描。
/// 默认值（`BrokerConfig` 原文 166/172/178 行）：
/// interval 60_000ms / timeout 6_000ms / checkMax 15。
pub struct TransactionalMessageCheckService {
    message_service: Arc<TransactionalMessageService>,
    listener: Arc<dyn TransactionalCheckListener + Send + Sync>,
    check_interval: Duration,
    transaction_timeout: i64,
    transaction_check_max: i32,
    stopped: Arc<AtomicBool>,
    wakeup: Arc<(Mutex<bool>, Condvar)>,
}

impl TransactionalMessageCheckService {
    /// 生产构造（Java 默认 60s/6s/15）。
    pub fn new(
        message_service: Arc<TransactionalMessageService>,
        listener: Arc<dyn TransactionalCheckListener + Send + Sync>,
    ) -> Self {
        Self::with_config(
            message_service,
            listener,
            Duration::from_millis(60_000),
            6_000,
            15,
        )
    }

    /// 测试/demo 构造（自定义周期与阈值）。
    pub fn with_config(
        message_service: Arc<TransactionalMessageService>,
        listener: Arc<dyn TransactionalCheckListener + Send + Sync>,
        check_interval: Duration,
        transaction_timeout: i64,
        transaction_check_max: i32,
    ) -> Self {
        Self {
            message_service,
            listener,
            check_interval,
            transaction_timeout,
            transaction_check_max,
            stopped: Arc::new(AtomicBool::new(false)),
            wakeup: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    /// Java: `run()`（40-47 行）—— `while (!isStopped()) waitForRunning(checkInterval)`；
    /// `waitForRunning` 超时走 `onWaitEnd`，`wakeup()` 中断等待。
    /// 此处 `Condvar::wait_timeout_while` 同构（超时 → 扫描；`stop()` → 唤醒退出）。
    /// 返回后台线程句柄（Java: 非 daemon 线程；此处同样非 daemon）。
    pub fn start(&self) -> std::thread::JoinHandle<()> {
        let message_service = Arc::clone(&self.message_service);
        let listener = Arc::clone(&self.listener);
        let interval = self.check_interval;
        let timeout = self.transaction_timeout;
        let check_max = self.transaction_check_max;
        let stopped = Arc::clone(&self.stopped);
        let wakeup = Arc::clone(&self.wakeup);
        std::thread::Builder::new()
            .name("TransactionalMessageCheckService".to_string())
            .spawn(move || {
                eprintln!("Start transaction check service thread!");
                loop {
                    let (lock, cvar) = &*wakeup;
                    let guard = lock.lock().unwrap();
                    let (guard, wait) = cvar
                        .wait_timeout_while(guard, interval, |s| {
                            !*s && !stopped.load(Ordering::SeqCst)
                        })
                        .unwrap();
                    if *guard || stopped.load(Ordering::SeqCst) {
                        break;
                    }
                    drop(guard);
                    if wait.timed_out() {
                        // Java: onWaitEnd（50-57 行）
                        let begin = now_millis();
                        eprintln!("Begin to check prepare message, begin time:{}", begin);
                        message_service.check(timeout, check_max, &*listener);
                        eprintln!(
                            "End to check prepare message, consumed time:{}",
                            now_millis() - begin
                        );
                    }
                }
                eprintln!("End transaction check service thread!");
            })
            .expect("check service 线程启动失败")
    }

    /// Java: `shutdown()`（`ServiceThread#shutdown` → `wakeup()` 中断等待）。
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        *self.wakeup.0.lock().unwrap() = true;
        self.wakeup.1.notify_all();
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remoting::command::RemotingCommand;
    use crate::store::commit_log::MessageStoreConfig;
    use crate::store::default_message_store::DefaultMessageStore;
    use crate::store::transaction::CountingCheckListener;
    use std::collections::HashMap;
    use std::net::{Ipv4Addr, SocketAddrV4};

    /// 测试发送口（记录 + 可注错）。
    struct FakeSender {
        sent: Mutex<Vec<RemotingCommand>>,
        fail: AtomicBool,
    }

    impl CheckSender for FakeSender {
        fn invoke_check_oneway(
            &self,
            _addr: &str,
            request: RemotingCommand,
        ) -> Result<(), String> {
            self.sent.lock().unwrap().push(request);
            if self.fail.load(Ordering::SeqCst) {
                return Err("boom".to_string());
            }
            Ok(())
        }
    }

    fn test_store(name: &str) -> Arc<DefaultMessageStore> {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_checksvc_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir,
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().expect("load");
        Arc::new(store)
    }

    fn test_listener(
        sender: Arc<FakeSender>,
        store: &Arc<DefaultMessageStore>,
    ) -> TransactionalMessageCheckListener<Arc<FakeSender>> {
        let pm = Arc::new(ProducerManager::new());
        pm.register_producer("PID_TXN", "127.0.0.1:19999", None, 0);
        let svc = Arc::new(TransactionalMessageService::new(store.clone(), "broker-a"));
        let b2c = Broker2Client::with_sender(sender);
        TransactionalMessageCheckListener::with_sender(pm, svc, b2c)
    }

    fn check_msg() -> MessageExt {
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut msg = MessageExt::new("RMQ_SYS_TRANS_HALF_TOPIC", b"half".to_vec(), host);
        msg.queue_offset = 3;
        msg.commit_log_offset = 7788;
        let mut props = HashMap::new();
        props.insert(
            message_const::PROPERTY_REAL_TOPIC.to_string(),
            "TopicTest".to_string(),
        );
        props.insert(
            message_const::PROPERTY_REAL_QUEUE_ID.to_string(),
            "2".to_string(),
        );
        props.insert(
            message_const::PROPERTY_PRODUCER_GROUP.to_string(),
            "PID_TXN".to_string(),
        );
        props.insert(
            message_const::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.to_string(),
            "TX-U-9".to_string(),
        );
        msg.message.properties = props;
        msg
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

    /// sendCheckMessage：header 装配 + topic 还原 + 通道发射（Fake 收到 1 帧）。
    #[test]
    fn send_check_message_assembles_and_sends() {
        let store = test_store("send");
        let sender = Arc::new(FakeSender {
            sent: Mutex::new(Vec::new()),
            fail: AtomicBool::new(false),
        });
        let listener = test_listener(sender.clone(), &store);
        let mut msg = check_msg();
        listener.send_check_message(&mut msg).expect("须成功");
        // topic/queueId 已还原
        assert_eq!(msg.message.topic, "TopicTest");
        assert_eq!(msg.queue_id, 2);
        let sent = sender.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let req = &sent[0];
        assert_eq!(req.get_ext_field("tranStateTableOffset"), Some("3"));
        assert_eq!(req.get_ext_field("commitLogOffset"), Some("7788"));
        assert_eq!(req.get_ext_field("msgId"), Some("TX-U-9"));
        assert_eq!(req.get_ext_field("transactionId"), Some("TX-U-9"));
        assert!(!req.get_ext_field("offsetMsgId").unwrap_or("").is_empty());
    }

    /// resolveHalfMsg 走线程池异步发射（Java resolveHalfMsg 语义）——
    /// 返回时未必已发，轮询 Fake 至收到 1 帧。
    #[test]
    fn resolve_half_msg_is_async_and_sends() {
        let store = test_store("async");
        let sender = Arc::new(FakeSender {
            sent: Mutex::new(Vec::new()),
            fail: AtomicBool::new(false),
        });
        let listener = test_listener(sender.clone(), &store);
        listener.resolve_half_msg(&check_msg());
        wait_for(|| !sender.sent.lock().unwrap().is_empty());
        assert_eq!(sender.sent.lock().unwrap().len(), 1);
    }

    /// 通道为 null（组未注册）：warn + Ok + 不发射（下轮 60s 重试语义）。
    #[test]
    fn send_check_with_null_channel_warns_and_returns() {
        let store = test_store("nullchan");
        let sender = Arc::new(FakeSender {
            sent: Mutex::new(Vec::new()),
            fail: AtomicBool::new(false),
        });
        let pm = Arc::new(ProducerManager::new()); // 未注册组
        let svc = Arc::new(TransactionalMessageService::new(store.clone(), "broker-a"));
        let listener = TransactionalMessageCheckListener::with_sender(
            pm,
            svc,
            Broker2Client::with_sender(sender.clone()),
        );
        let mut msg = check_msg();
        listener
            .send_check_message(&mut msg)
            .expect("null 通道不得 Err");
        assert!(sender.sent.lock().unwrap().is_empty());
    }

    /// 发送异常被吞（Broker2Client 内 catch）：send 仍 Ok，不触发 discard。
    #[test]
    fn send_failure_does_not_discard() {
        let store = test_store("sendfail");
        let sender = Arc::new(FakeSender {
            sent: Mutex::new(Vec::new()),
            fail: AtomicBool::new(true),
        });
        let listener = test_listener(sender.clone(), &store);
        let mut msg = check_msg();
        listener
            .send_check_message(&mut msg)
            .expect("发送失败须吞掉（下轮重试），不得 Err");
        assert_eq!(sender.sent.lock().unwrap().len(), 1);
    }

    /// REAL_TOPIC 缺失 → Err（Java NPE 外抛 → resolveHalfMsg catch 语义）。
    #[test]
    fn send_check_missing_real_topic_errors() {
        let store = test_store("notopic");
        let sender = Arc::new(FakeSender {
            sent: Mutex::new(Vec::new()),
            fail: AtomicBool::new(false),
        });
        let listener = test_listener(sender.clone(), &store);
        let mut msg = check_msg();
        msg.message
            .properties
            .remove(message_const::PROPERTY_REAL_TOPIC);
        assert!(listener.send_check_message(&mut msg).is_err());
        assert!(sender.sent.lock().unwrap().is_empty());
    }

    /// discard：超限半消息搬运到 TRANS_CHECK_MAX_TIME_TOPIC（可拉回验）。
    #[test]
    fn resolve_discard_moves_to_maxtime_topic() {
        let store = test_store("discard");
        let sender = Arc::new(FakeSender {
            sent: Mutex::new(Vec::new()),
            fail: AtomicBool::new(false),
        });
        let listener = test_listener(sender, &store);
        let msg = check_msg();
        listener.resolve_discard_msg_inner(&msg);
        let got = store.get_message(RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC, 0, 0, 10).expect("store readable in test");
        assert_eq!(got.msg_found_list.len(), 1);
        assert_eq!(got.msg_found_list[0].message.body, b"half".to_vec());
    }

    /// CheckService 启停冒烟：短周期跑两轮空扫描后 stop+join，不挂不炸。
    #[test]
    fn check_service_start_stop_smoke() {
        let store = test_store("svc");
        let svc = Arc::new(TransactionalMessageService::new(store, "broker-a"));
        let listener: Arc<dyn TransactionalCheckListener + Send + Sync> =
            Arc::new(CountingCheckListener::default());
        let service = TransactionalMessageCheckService::with_config(
            svc,
            listener,
            Duration::from_millis(50),
            6_000,
            15,
        );
        let handle = service.start();
        std::thread::sleep(Duration::from_millis(180));
        service.stop();
        handle.join().expect("check service 线程须正常退出");
    }
}
