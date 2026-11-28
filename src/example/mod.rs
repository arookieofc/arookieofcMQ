#![forbid(unsafe_code)]

//! 官方示例的进程内复刻 —— 对齐 `example/src/main/java/org/apache/rocketmq/example`
//! （`rocketmq-all-4.9.2` tag）。
//!
//! | Java 包（本组） | Java 类 | Rust 位置 | Java 入口行 |
//! |----------------|---------|-----------|-------------|
//! | `batch` | `SimpleBatchProducer` | `batch::simple_batch_producer::run` | `SimpleBatchProducer.java:27`（`main`） |
//! | `batch` | `SplitBatchProducer` + `ListSplitter` | `batch::split_batch_producer::{run, ListSplitter}` | `SplitBatchProducer.java:29`（`main`、`ListSplitter` `:51`） |
//! | `ordermessage` | `Producer` | `ordermessage::producer::{run, OrderIdSelector}` | `Producer.java:33`（`main`） |
//! | `ordermessage` | `Consumer` | `ordermessage::consumer::run` | `Consumer.java:31`（`main`） |
//! | `quickstart` | `Producer` | `quickstart::producer::run` | `Producer.java:29`（`main`） |
//! | `quickstart` | `Consumer` | `quickstart::consumer::run` | `Consumer.java:33`（`main`） |
//! | `broadcast` | `PushConsumer` | `broadcast::push_consumer::run` | `PushConsumer.java:31`（`main`） |
//! | `filter` | `TagFilterProducer` | `filter::tag_producer::run` | `TagFilterProducer.java:26`（`main`） |
//! | `filter` | `TagFilterConsumer` | `filter::tag_consumer::run` | `TagFilterConsumer.java:30`（`main`；订阅 `:34`） |
//! | `filter` | `SqlFilterProducer` | `filter::sql_producer::run` | `SqlFilterProducer.java:27`（`main`；`putUserProperty` `:40`） |
//! | `filter` | `SqlFilterConsumer` | `filter::sql_consumer::run` | `SqlFilterConsumer.java:30`（`main`；`bySql` 订阅 `:35-37`） |
//! | `namespace` | `ProducerWithNamespace` | `namespace::producer::run` | `ProducerWithNamespace.java:24`（`main`；命名空间构造 `:26`） |
//! | `namespace` | `PullConsumerWithNamespace` | `namespace::pull_consumer::run` | `PullConsumerWithNamespace.java:30`（`main`；拉取循环 `:36-63`） |
//! | `namespace` | `PushConsumerWithNamespace` | `namespace::push_consumer::run` | `PushConsumerWithNamespace.java:24`（`main`；监听器 `:28-32`） |
//! | `operation` | `Producer` | `operation::producer::{run, ProducerOptions, parse_args}` | `Producer.java:33`（`main`；`buildCommandline` `:66`） |
//! | `operation` | `Consumer` | `operation::consumer::{run, ConsumerOptions, parse_args}` | `Consumer.java:36`（`main`；`consumeMessage` `:53-63`；`buildCommandline` `:72`） |
//! | `rpc` | `RequestProducer` | `rpc::request_producer::run` | `RequestProducer.java:26`（`main`） |
//! | `rpc` | `ResponseConsumer` + `MessageUtil.createReplyMessage` | `rpc::response_consumer::{run, create_reply_message}` | `ResponseConsumer.java:36`（`main`）、`:54`（`consumeMessage`） |
//! | `rpc` | `AsyncRequestProducer` | `rpc::async_request_producer::run` | `AsyncRequestProducer.java:31`（`main`）、`:47/:53`（`onSuccess/onException`） |
//! | `transaction` | `TransactionProducer` | `transaction::transaction_producer::run` | `TransactionProducer.java:34`（`main`） |
//! | `transaction` | `TransactionListenerImpl` | `transaction::transaction_listener_impl::TransactionListenerImpl` | `TransactionListenerImpl.java:33`（`executeLocalTransaction`）、`:41`（`checkLocalTransaction`） |
//! | `simple`（core） | `Producer` | `simple::producer::run` | `Producer.java:26`（`main`） |
//! | `simple`（core） | `PushConsumer` | `simple::push_consumer::run` | `PushConsumer.java:30`（`main`）、`:39`（`consumeMessage`） |
//! | `simple`（core） | `PullConsumer` + `consumeFromOffset` | `simple::pull_consumer::{run, consume_from_offset}` | `PullConsumer.java:38`（`main`）、`:120`（`consumeFromOffset`） |
//! | `simple`（core） | `LitePullConsumerAssign` | `simple::lite_pull_consumer_assign::run` | `LitePullConsumerAssign.java:30`（`main`） |
//! | `simple`（core） | `LitePullConsumerSubscribe` | `simple::lite_pull_consumer_subscribe::run` | `LitePullConsumerSubscribe.java:28`（`main`） |
//! | `simple`（core） | `AsyncProducer` | `simple::async_producer::run` | `AsyncProducer.java:30`（`main`）、`:48/:54`（`onSuccess/onException`） |
//! | `simple`（rest） | `AclClient` | `simple::simple_acl_client::{run, run_producer, run_push, run_pull, acl_rpc_hook}` | `AclClient.java:52`（`main`）、`:58`（`producer`）、`:81`（`pushConsumer`）、`:102`（`pullConsumer`）、`:165`（`getAclRPCHook`） |
//! | `simple`（rest） | `CachedQueue` | `simple::simple_cached_queue::CachedQueue` | `CachedQueue.java:26`（`getMsgCachedTable`） |
//! | `simple`（rest） | `PullConsumerTest` | `simple::simple_pull_consumer_test::run` | `PullConsumerTest.java:25`（`main`） |
//! | `simple`（rest） | `PullScheduleService` | `simple::simple_pull_schedule_service::run` | `PullScheduleService.java:31`（`main`）、`:38`（`doPullTask`） |
//! | `simple`（rest） | `RandomAsyncCommit` | `simple::simple_random_async_commit::RandomAsyncCommit` | `RandomAsyncCommit.java:29`（`putMessages`）、`:40`（`removeMessage`）、`:47`（`commitableOffset`） |
//! | `simple`（rest） | `TestProducer` | `simple::simple_test_producer::run` | `TestProducer.java:28`（`main`） |
//! | `benchmark` | `Producer` | `benchmark::benchmark_producer::{run, build_message, ProducerStats}` | `Producer.java:52`（`main`）、`:251`（`buildCommandlineOptions`）、`:295`（`buildMessage`）、`:299`（`doPrintStats`） |
//! | `benchmark` | `Consumer` | `benchmark::benchmark_consumer::{run, ConsumerStats}` | `Consumer.java:51`（`main`）、`:185`（`buildCommandlineOptions`）、`:224`（`compareAndSetMax`） |
//! | `benchmark` | `BatchProducer` | `benchmark::benchmark_batch_producer::{run, build_batch_messages, BatchStats}` | `BatchProducer.java:55`（`main`）、`:168`（`buildCommandlineOptions`）、`:240`（`buildBathMessage`）、`:249`（`setKeys`）、`:259`（`setTags`）、`:270`（`setProperties`）、`:294`（`initInstance`） |
//! | `benchmark` | `TransactionProducer` + 附属类 | `benchmark::benchmark_transaction_producer::{run, TxListener, TxStats, TxSendConfig}` | `TransactionProducer.java:62`（`main`）、`:190`（`buildMessage`）、`:230`（`buildCommandlineOptions`）、`:297`（`executeLocalTransaction`）、`:316`（`checkLocalTransaction`） |
//! | `benchmark` | `AclClient` | `benchmark::benchmark_acl_client::{acl_rpc_hook, run}` | `AclClient.java:29`（`getAclRPCHook`） |
//! | `openmessaging` | `SimpleProducer` | `openmessaging::simple_producer::run` | `SimpleProducer.java:30`（`main`；同步 `:44`、异步 `:51`、`sendOneway` `:66`、`await/sleep` `:71-72`） |
//! | `openmessaging` | `SimplePullConsumer` | `openmessaging::simple_pull_consumer::run` | `SimplePullConsumer.java:28`（`main`；`attachQueue` `:50`、`receive/ack` `:58/:62`） |
//! | `openmessaging` | `SimplePushConsumer` | `openmessaging::simple_push_consumer::run` | `SimplePushConsumer.java:27`（`main`；`createPushConsumer` `:31-32`、`attachQueue` `:45`、`ack` `:49`） |
//! | `tracemessage` | `TraceProducer` | `tracemessage::trace_producer::run` | `TraceProducer.java:27`（`main`；`new(group,true)` `:29`、`send` `:39`） |
//! | `tracemessage` | `TracePushConsumer` | `tracemessage::trace_push_consumer::run` | `TracePushConsumer.java:30`（`main`；`new(group,true)` `:32`、订阅 `:33`、`setConsumeTimestamp` `:36`） |
//! | `tracemessage` | `OpenTracingProducer` + `RecordingSendHook` | `tracemessage::open_tracing_producer::{run, RecordingSendHook}` | `OpenTracingProducer.java:32`（`main`；`initTracer` `:34`、hook 注册 `:37`、`initTracer` `:55`） |
//! | `tracemessage` | `OpenTracingPushConsumer` + `RecordingConsumeHook` | `tracemessage::open_tracing_push_consumer::{run, RecordingConsumeHook}` | `OpenTracingPushConsumer.java:36`（`main`；hook 注册 `:40`、脏时间戳 `:45`、`initTracer` `:58`） |
//! | `tracemessage` | `OpenTracingTransactionProducer` + 双 hook + `CommitListener` | `tracemessage::open_tracing_transaction_producer::{run, RecordingSendHook, RecordingEndHook, CommitListener}` | `OpenTracingTransactionProducer.java:38`（`main`；双 hook `:42-43`、恒 COMMIT `:48/:53`、事务发送 `:61`） |
//!
//! # OUR DEVIATIONS（全组统一）
//!
//! - namesrv 地址 → `Arc<InProcessBroker>` 显式入参：Java 用
//!   `producer.setNamesrvAddr(...)` / 环境变量 `NAMESRV_ADDR` 指定远端寻址
//!   （如 `quickstart/Producer.java:40-49` 注释）；本树 remoting 未落地，
//!   每个 `run` 改为直接接收 `&Arc<InProcessBroker>`，进程内直写
//!   `DefaultMessageStore`（见 `broker::in_process`）。
//! - CLI 参数 → 函数参数：Java 全组 `main(String[] args)` 均忽略参数；
//!   可变面（topic/tag/条数/队列数/组名）收敛为 `run` 的显式形参，
//!   默认值取 Java 字面量（如 `"BatchTest"`、`"TopicTest"`、1000 条）。
//! - `System.exit` / 异常栈 → 返回值：Java `main throws Exception`
//!   + `e.printStackTrace()`（如 `ordermessage/Producer.java:57-59`）；
//!   Rust 侧 `run` 返回 `Result<_, SendError>`（producer）或统计结构体
//!   （consumer），由调用方决定退出码。
//! - OpenTracing 外部 API：全组 33 个演示均未使用 OpenTracing；
//!   trace 开关演示由既有 `enable_msg_trace`（`AsyncTraceDispatcher`）
//!   覆盖，此处不另投影（注记备查）。
//! - benchmark 吞吐循环保留形状但测试只跑最小轮数：`quickstart::producer::run`
//!   保留 `for i in 0..count` 发送循环（Java `Producer.java:59-103` 的 1000 次
//!   形状），测试只传 `count = 3`；`split_batch_producer::run` 保留万人大包
//!   切分形状（Java `:36-46`），测试只传小批量。
//! - `Thread.sleep(1000)`（Java `quickstart/Producer.java:104-107`
//!   异常后等待）：演示层不隐式休眠，出错直接返回 `Err`，
//!   由调用方决定 pacing。
//! - TAG 选择器（`"TagA || TagC || TagD"` / `"*"`）：`pull_and_consume`
//!   经 `broker.get_message` 无过滤拉取（绕过 `PullAPIWrapper` 的 filter 面）；
//!   本组不断言服务端过滤语义，只断言消息可达/可拉回。
//! - filter 组增补：`filter::{tag,sql}_consumer::run` 用 push 订阅 +
//!   `broker.get_message_filtered` 表达 broker 侧过滤（`ExpressionMessageFilter`
//!   同形）；`TAG` 经 `MessageFilter::tag` 真实按 tagsCode 过滤
//!   （`default_message_store.rs:101-110`），SQL92 占位全过
//!   （`MessageFilter::sql92`，`default_message_store.rs:112-119`），
//!   故 SQL 演示只断言可达/可拉回；`MessageSelector::by_sql` 构造保留
//!   （`expression_type == "SQL92"` 断言）。
//! - namespace 组增补：`setNamesrvAddr("127.0.0.1:9876")`
//!   （如 `ProducerWithNamespace.java:27`）→ `&Arc<InProcessBroker>` 显式入参；
//!   `DefaultMQProducer(namespace, group)`（`ProducerWithNamespace.java:26`）→
//!   `new(group)` + `set_namespace(namespace)`（`producer.rs:926-933`；
//!   拉取消费者无命名空间字段，`group` 直传）；进程内直写保持用户态 topic
//!   （远端形态由请求层 `wrapNamespace` 重挂，见 `producer.rs:3087-3146` 注记），
//!   `NS%T` 往返由 `with_namespace` / `without_namespace` 断言覆盖。
//! - operation 组增补：`commons-cli`（`Producer.java:19-24` /
//!   `Consumer.java:21-26`）→ `parse_args` 同名旗标解析（std-only；
//!   `-h` 回 `Err("help")`）；`Consumer.java:57-60` 偶次 `RECONSUME_LATER`
//!   经 `ConsumeConcurrentlyStatus` 决策函数表达（push 监听器无状态返回，
//!   见 `consumer.rs:467-469`）；`-s` 缺省 `"*"`（`FilterAPI` 空归一口径）；
//!   循环保留形状，测试只跑最小轮数（不断言耗时）。
//! - rpc 组增补：326 `receiveReplyMessage`（`ClientRemotingProcessor.java:226-291`）
//!   无 remoting 通道，回执投递收敛为 `RequestFutureTable::wake_with_reply`
//!   按 `CORRELATION_ID` 唤醒（`response_consumer::run` 内直调，顺序同
//!   Java `:275-291` 的 future 优先唤醒）；`MessageUtil.createReplyMessage`
//!   的 `PROPERTY_CLUSTER` 门（`MessageUtil.java:34-44`）无 cluster 概念，
//!   回执 topic 改为 `reply_topic` 显式形参（缺省 `"REPLY_TOPIC_IN_PROCESS"`，
//!   对 `MixAll.getReplyTopic(cluster)` 的调用方投影），三属性
//!   `CORRELATION_ID / REPLY_TO_CLIENT / TTL` 照 `:32-35` 复制；
//!   `setPullTimeDelayMillsWhenException(0L)`（`ResponseConsumer.java:50`）
//!   是拉取退避调参，进程内直拉无此语义，省略；`AsyncRequestProducer.java:61-63`
//!   的注释掉 `shutdown` 收敛为 `run` 不隐式关停（调用方决定）。
//! - transaction 组增补：`TransactionMQProducer` 在本树是回查面类型
//!   （`transaction.rs:167-175`，无发送入口），发送走
//!   `DefaultMQProducer::send_message_in_transaction`（`producer.rs:2612`），
//!   executer 传 `None`（Java `:1286-1289` 优先 executer、新版 listener 兜底
//!   同形）；check 线程池定制（`TransactionProducer.java:37-44`）无 std 池可装
//!   （本树 `CallerRunsThreadPool` 调用方驱动，`transaction.rs:155`），不建池；
//!   `Thread.sleep(10)` / 100000×1s 保活（`:60/:64-67`）不移植，`count` 形参
//!   保留循环形状，测试只传最小轮数；`endTransaction` 发射口默认 TCP 需通道，
//!   演示装进程内丢弃 sender（UNKNOW 半消息本就 pending 等回查）。
//! - openmessaging 组增补：硬编码 URL
//!   `"oms:rocketmq://localhost:9876/default:default"`
//!   （如 `SimpleProducer.java:34`）删除，改为 `url` 形参经
//!   `get_messaging_access_point(url, broker)` 注入（`access_point.rs:127`）；
//!   namesrv 寻址省略（broker 显式入参，全组统一）；`CountDownLatch/await +
//!   sleep(500)`（`SimpleProducer.java:49/:71-72`）收敛为 `FutureListener` 内
//!   `AtomicUsize` 回调计数 + `get_with_timeout` 等待（等的是回调本身：
//!   `set` 先唤醒等待者、后调监听器，`promise.rs:129-142`，故另加有界轮询
//!   至计数为 1，不断言耗时）；`addShutdownHook`
//!   （`SimplePushConsumer.java:37-43`）删除，由调用方显式 `shutdown`；
//!   拉回比对键：本树 `MessageExt` 无 msgId 内存字段（`broker2client.rs:765-777`
//!   `msg_uniq_id`），`MESSAGE_ID` 系头为空时取 `UNIQ_KEY` 用户头
//!   （send 侧 `SendResult.msg_id` 即此串，`in_process.rs:142-148`）；
//!   `OmsError` 取 `api::OmsError`（in-tree 投影无独立 `error` 模块，
//!   `api.rs:228`）；后台拉取调度收敛为调用方驱动 `pull_once`
//!   （`consumer.rs:500`），`while(!stop)` 收敛为有界单轮。
//! - tracemessage 组增补：`new(group, true)`（`TraceProducer.java:29` /
//!   `TracePushConsumer.java:32`）收敛为 `new(group, broker)` +
//!   `enable_msg_trace(None)`（默认轨迹主题，`producer.rs:884` /
//!   `consumer.rs:424`）；Jaeger/`GlobalTracer`/`ConstSampler`/reporter
//!   （`OpenTracing*Producer.java:55-65` 等 `initTracer`）不移植，收敛为
//!   in-tree 最小投影（`Send/Consume/EndTransactionHook` 上 span 名 + 上下文
//!   记 `Vec<String>`，`hook.rs:232/275/310`，经同名 `register_*_hook` 装配）；
//!   `100000×1s` 保活（`OpenTracingTransactionProducer.java:66-69`）删除，
//!   单发即返；脏时间戳 `"20181109221800"` 照抄（仅 TIMESTAMP 模式生效）；
//!   `TransactionMQProducer` 发送走 `send_message_in_transaction`
//!   （`producer.rs:2612`，executer 传 `None`，恒 COMMIT listener）。
//! - simple 包范围：`simple` 包 12 类中，本组收录核心收发 6 类
//!   （`Producer/PushConsumer/PullConsumer/LitePullConsumerAssign/
//!   LitePullConsumerSubscribe/AsyncProducer`）；余部 6 类（`AclClient`、
//!   `CachedQueue`、`PullConsumerTest`、`PullScheduleService`、
//!   `RandomAsyncCommit`、`TestProducer`）同期落地，见 `simple/mod.rs` 余部表。
//! - simple 拉取路由：namesrv 路由一律由 `example_queues`（按 broker 实际写队列数
//!   展开）调用方喂入（pull/lite 的 `update_topic_subscribe_info` 门同形）；
//!   `fetchMessageQueuesInBalance` 只落在 push 面（`consumer.rs:2417`），pull 面
//!   用 `fetch_subscribe_message_queues`；lite 订阅另需 `do_rebalance` 显式触发
//!   （单实例 cid 取组名，`consumer.rs:8508` 调用方驱动口径）；
//!   `PullConsumer.incPullTPS`（`:138-141`，`ConsumerStatsManager`）无对端省略；
//!   `AsyncProducer` 的 `CountDownLatch`（`:33/:62`）收敛为调用方按回调计数等待
//!   （`retryTimesWhenSendAsyncFailed(0)` 字段直赋，`producer.rs:547`）；
//!   lite `seek` 字面量 `10`（`LitePullConsumerAssign.java:43`）与
//!   `while(running)` 收敛为形参，`poll` 超时测试传小值（不断言耗时）。


use crate::broker::in_process::InProcessBroker;
use crate::client::rebalance::MessageQueue;

/// 演示用路由快照：按 broker 实际写队列数展开 `queue_id`。
///
/// Java 侧路由来自 namesrv（`fetchSubscribeMessageQueues`）；进程内形态
/// 由 `InProcessBroker::read_queue_num` 直接展开，保证 `start_checked`
/// 的路由门（`consumer.rs:1795-1800`）通过。
pub(crate) fn example_queues(broker: &InProcessBroker, topic: &str) -> Vec<MessageQueue> {
    (0..broker.read_queue_num() as i32)
        .map(|queue_id| MessageQueue {
            topic: topic.to_string(),
            broker_name: "broker-a".to_string(),
            queue_id,
        })
        .collect()
}

/// 演示用真仓：临目录 + 小文件（沿用 `producer.rs:3898` / `consumer.rs:2826` 单测图案）。
#[cfg(test)]
pub(crate) fn test_broker(
    dir_tag: &str,
    queues: usize,
) -> (std::sync::Arc<InProcessBroker>, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("rmq-example-{}-{}", std::process::id(), dir_tag));
    let _ = std::fs::remove_dir_all(&dir);
    let config = crate::store::commit_log::MessageStoreConfig {
        mapped_file_size_commit_log: 1024 * 1024,
        mapped_file_size_consume_queue: 32,
        max_message_size: 1024 * 1024 * 4,
        file_reserved_time: 72,
        store_path_root_dir: dir.clone(),
        ..Default::default()
    };
    (
        std::sync::Arc::new(InProcessBroker::new(config, queues)),
        dir,
    )
}

pub mod batch;
pub mod benchmark;
pub mod broadcast;
pub mod filter;
pub mod namespace;
pub mod openmessaging;
pub mod operation;
pub mod ordermessage;
pub mod quickstart;
pub mod rpc;
pub mod simple;
pub mod tracemessage;
pub mod transaction;
