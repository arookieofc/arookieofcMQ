//! 程序入口 —— 1:1 对齐 `org.apache.rocketmq.broker.BrokerStartup`
//!
//! Java 版 BrokerStartup 装配链：
//! ```text
//! BrokerStartup → BrokerController(config) → initialize():
//!   RemotingServer(bind 10911) + 注册 Processor(SEND_MESSAGE→SendMessageProcessor,
//!   PULL_MESSAGE→PullMessageProcessor) + DefaultMessageStore(load/recover)
//! → start(): netty eventLoop 起线程 → BrokerOuterAPI.registerBrokerAll(namesrv)
//! ```
//!
//! 本演示同构（单进程三角色，对齐 Java 的 namesrv/broker/client 三进程拓扑）：
//! 1. NameServer: RemotingServer(:9876) + DefaultRequestProcessor；
//! 2. Broker: RemotingServer(:10911) + SEND/PULL processor + MessageStore，
//!    启动后经 BrokerOuterAPI 向 NameServer 注册路由；
//! 3. Client: MQClientAPIImpl 先 GET_ROUTEINFO_BY_TOPIC 从 NameServer 拿到
//!    broker 地址，再经 TCP SEND_MESSAGE / PULL_MESSAGE 收发消息；
//! 4. 打印 CommitLog 落盘字节验证存储真实发生。

use std::sync::Arc;
use std::time::Duration;

use arookieofcMQ::broker::admin_processor::{
    handle_clean_expired_consume_queue, handle_clean_unused_topic, handle_clone_group_offset,
    handle_consume_message_directly, handle_delete_topic, handle_get_all_consumer_offset,
    handle_get_all_delay_offset, handle_get_all_topic_config, handle_get_broker_config,
    handle_get_broker_runtime_info,
    handle_get_broker_acl_config_version, handle_get_broker_cluster_acl_config,
    handle_get_broker_consume_stats, handle_get_consume_stats,
    handle_get_consumer_connection_list, handle_get_consumer_running_info,
    handle_get_consumer_status, handle_get_producer_connection_list,
    handle_get_system_topic_list_from_broker, handle_get_earliest_msg_storetime,
    handle_get_max_offset, handle_get_min_offset, handle_query_consume_queue,
    handle_query_consume_time_span, handle_query_correction_offset,
    handle_query_topic_consume_by_who, handle_lock_batch_mq, handle_register_filter_server,
    handle_reset_offset, handle_resume_check_half_message, handle_search_offset_by_timestamp,
    handle_delete_access_config, handle_delete_subscription_group,
    handle_get_all_subscription_group,
    handle_get_topic_stats_info, handle_unlock_batch_mq,
    handle_update_and_create_access_config,
    handle_update_and_create_subscription_group, handle_update_and_create_topic,
    handle_update_broker_config, handle_update_global_white_addrs_config,
    handle_view_broker_stats_data,
};
use arookieofcMQ::broker::broker2client::{Broker2Client, BrokerClientStore};
use arookieofcMQ::broker::controller::{BrokerConfiguration, BrokerControllerConfig};
use arookieofcMQ::broker::client_manager::{
    client_manage_processor, consumer_manage_processor, ClientManageContext, ConsumerManager,
    ConsumerOffsetManager, TopicConfigManager,
};
use arookieofcMQ::broker::outer_api::BrokerOuterAPI;
use arookieofcMQ::broker::processor::{
    end_transaction_processor, pull_message_processor, send_message_processor,
    BrokerRequestContext,
};
use arookieofcMQ::client::mq_client_api::MQClientAPIImpl;
use arookieofcMQ::namesrv::processor::{
    dispatch_namesrv_request_with_channel, start_namesrv_schedulers, NamesrvConfiguration,
    NamesrvControllerConfig, NamesrvRequestContext,
};
use arookieofcMQ::namesrv::route::{BrokerHousekeepingService, RouteInfoManager};
use arookieofcMQ::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use arookieofcMQ::remoting::net::{RemotingClient, RemotingServer};
use arookieofcMQ::store::commit_log::MessageStoreConfig;
use arookieofcMQ::store::default_message_store::DefaultMessageStore;

/// 演示用事务监听器：本地事务恒提交
/// （Java: TransactionListener 回查恒返回 COMMIT_MESSAGE 的演示写法）。
struct DemoCommitListener;

impl arookieofcMQ::client::transaction::TransactionListener for DemoCommitListener {
    fn execute_local_transaction(
        &self,
        _msg: &arookieofcMQ::common::message::Message,
        _arg: Option<&str>,
    ) -> arookieofcMQ::client::transaction::LocalTransactionState {
        arookieofcMQ::client::transaction::LocalTransactionState::CommitMessage
    }

    fn check_local_transaction(
        &self,
        _msg: &arookieofcMQ::common::message::MessageExt,
    ) -> arookieofcMQ::client::transaction::LocalTransactionState {
        arookieofcMQ::client::transaction::LocalTransactionState::CommitMessage
    }
}

fn main() {
    println!("🚀 arookieofcMQ —— 三角色全链路演示（namesrv + broker + client）\n");

    // ========== 1. NameServer（Java: NamesrvStartup → NamesrvController）==========
    // Java: NamesrvController#initialize 装配链 —— kvConfigManager.load() /
    // new NettyRemotingServer(nettyServerConfig, brokerHousekeepingService) /
    // remotingExecutor 定长池 / registerProcessor（clusterTest 分支）/
    // scanNotActiveBroker 调度（首跑 5s、周期 10s）+ printAllPeriodically
    //（首跑 1min、周期 10min）/ TLS FileWatchService（tlsMode != DISABLED 才装）。
    //
    // 偏差（std-only，无线格式影响）：
    // - remotingExecutor（serverWorkerThreads 定长池）不建模：RemotingServer 每连接
    //   一线程同步跑 processor（见 `remoting::net` 注），演示负载下同构；
    // - TLS FileWatchService 不建模：std-only 无 TLS（明文 TCP），无证书可热载；
    // - Configuration 被管对象为 NamesrvControllerConfig 四字段 + NettyServerConfig
    //   十一字段（见 processor 注；UPDATE/GET 往返十五键）。
    let namesrv = RemotingServer::bind("127.0.0.1:9876").expect("端口 9876 绑定失败");
    let namesrv = Arc::new(namesrv);
    // Java: NamesrvController 构造 —— NamesrvConfig + Configuration
    //（setStorePathFromConfig(namesrvConfig, "configStorePath")）
    let controller_config = NamesrvControllerConfig::java_defaults();
    // Java: namesrvController.routeInfoManager / kvConfigManager（processor 与 housekeeping 共享）
    let route_manager = Arc::new(RouteInfoManager::new());
    // Java: NamesrvController#initialize 内 kvConfigManager.load()；
    // KVConfigManager::new 只存路径（对齐 NamesrvConfig#getKvConfigPath），
    // 此处显式 load（对齐 initialize；缺文件 warn 后空表运行）。
    let kv_manager = Arc::new(arookieofcMQ::namesrv::kvconfig::KVConfigManager::new(
        "namesrv-kvconfig.json",
    ));
    kv_manager.load();
    // Java: NamesrvController 持有的 configuration（UPDATE/GET_NAMESRV_CONFIG 后端）
    let configuration = Arc::new(NamesrvConfiguration::new(&controller_config));
    {
        let ctx = Arc::new(NamesrvRequestContext {
            route_info_manager: route_manager.clone(),
            kv_config_manager: kv_manager.clone(),
            configuration: configuration.clone(),
            // Java: namesrvConfig.isOrderMessageEnable()（默认 false）
            order_message_enable: controller_config.order_message_enable,
        });
        // Java: new NettyRemotingServer(nettyServerConfig, brokerHousekeepingService) ——
        // 通道断开经 housekeeping 转 onChannelDestroy（生产 register 记连接通道身份，
        // close 转发同一身份做 `==` 定位；scan 兜底过期（120s），断连后至多一个扫描周期可见）。
        namesrv.register_channel_listener(Arc::new(BrokerHousekeepingService::new(
            route_manager.clone(),
        )));
        // Java: registerProcessor —— clusterTest 分支（默认 false → DefaultRequestProcessor）
        // 通道记名版：本次连接身份传入分发，register 记名 live 表（Java
        // `new BrokerLiveInfo(..., channel, ...)`），断连时同一身份摘除。
        let cluster_test = controller_config.cluster_test;
        namesrv.register_default_processor_with_channel(Arc::new(move |req, channel_id| {
            dispatch_namesrv_request_with_channel(&ctx, req, cluster_test, Some(channel_id))
        }));
    }
    let ns = namesrv.clone();
    std::thread::spawn(move || ns.run());

    // Java: NamesrvController#initialize 87-101 行后台调度 ——
    // scanNotActiveBroker（首跑 5s、周期 10s）+ kvConfigManager.printAllPeriodically
    //（首跑 1min、周期 10min）；shutdown 时 join（见末尾清理）。
    // 演示期 broker 持续在线（扫描只处理断连 broker），此处体现拓扑完整性。
    let schedulers = start_namesrv_schedulers(&NamesrvRequestContext {
        route_info_manager: route_manager.clone(),
        kv_config_manager: kv_manager.clone(),
        configuration: configuration.clone(),
        order_message_enable: controller_config.order_message_enable,
    });

    // ========== 2. Broker（Java: BrokerStartup → BrokerController）==========
    let store_dir = "broker-store";
    let _ = std::fs::remove_dir_all(store_dir);
    let config = MessageStoreConfig {
        mapped_file_size_commit_log: 1024 * 1024,
        mapped_file_size_consume_queue: 32,
        max_message_size: 1024 * 1024 * 4, // Java: MessageStoreConfig 默认 4MB
        file_reserved_time: 72, // Java: MessageStoreConfig.fileReservedTime 默认 72 小时
        store_path_root_dir: store_dir.into(),
        ..Default::default()
    };
    let mut store = DefaultMessageStore::new(config);
    store.load().expect("message store 加载失败");
    let ctx = Arc::new(BrokerRequestContext {
        message_store: Arc::new(store),
        // Java: BrokerConfig#rejectTransactionMessage 默认 false
        reject_transaction_message: false,
    });

    let broker = RemotingServer::bind("127.0.0.1:10911").expect("端口 10911 绑定失败");
    let broker = Arc::new(broker);
    // Java: BrokerController.java:211-216 行 ——
    // this.configuration = new Configuration(log,
    //     BrokerPathConfigHelper.getBrokerConfigPath(),
    //     this.brokerConfig, this.nettyServerConfig, this.nettyClientConfig,
    //     this.messageStoreConfig)（3 参构造 storePath 直落，四被管对象）。
    // Rust 侧被管对象折叠为单一 BrokerControllerConfig（键集同面），
    // 落盘路径取 BrokerPathConfigHelper 默认（<home>/store/config/broker.properties）。
    let broker_configuration = Arc::new(BrokerConfiguration::new(
        &BrokerControllerConfig::default(),
        format!(
            "{}/store/config/broker.properties",
            std::env::var("HOME")
                .or_else(|_| std::env::var("USERPROFILE"))
                .unwrap_or_else(|_| ".".to_string())
        ),
    ));
    {
        let send_ctx = ctx.clone();
        broker.register_processor(RequestCode::SendMessage, Arc::new(move |req| {
            send_message_processor(&send_ctx, req)
        }));
        // Java: BrokerController 注册 ReplyMessageProcessor（324 SEND_REPLY_MESSAGE /
        // 325 SEND_REPLY_MESSAGE_V2；`ReplyMessageProcessor extends SendMessageProcessor`，
        // requestReplyMessage 落盘 + 326 推回）。本项目 send 路径已内含 324/325，
        // 此处同目标同处理器注册（GitHub release-4.9.2 原文注册关系，本地无该文件）。
        let reply_ctx = ctx.clone();
        broker.register_processor(RequestCode::SendReplyMessage, Arc::new(move |req| {
            send_message_processor(&reply_ctx, req)
        }));
        let reply_v2_ctx = ctx.clone();
        broker.register_processor(RequestCode::SendReplyMessageV2, Arc::new(move |req| {
            send_message_processor(&reply_v2_ctx, req)
        }));
        let pull_ctx = ctx.clone();
        broker.register_processor(RequestCode::PullMessage, Arc::new(move |req| {
            pull_message_processor(&pull_ctx, req)
        }));
        // Java: BrokerController#616 registerProcessor(END_TRANSACTION,
        //       new EndTransactionProcessor(this), endTransactionExecutor)
        let end_ctx = ctx.clone();
        broker.register_processor(RequestCode::EndTransaction, Arc::new(move |req| {
            end_transaction_processor(&end_ctx, req)
        }));
        // Java: brokerController 注册 ClientManageProcessor(HEART_BEAT/
        //       UNREGISTER_CLIENT) 与 ConsumerManageProcessor(
        //       GET_CONSUMER_LIST_BY_GROUP / UPDATE/QUERY_CONSUMER_OFFSET)
        let client_ctx = Arc::new(ClientManageContext::new());
        // Java: DefaultConsumerIdsChangeListener（.changed-notify 出口；装配即按
        // brokerConfig.isNotifyConsumerIdsChangedEnable=true 处理，未装配则静默跳过）
        client_ctx.set_notify_sender(Arc::new(
            arookieofcMQ::broker::broker2client::Broker2Client::new(),
        ));
        let cc = client_ctx.clone();
        broker.register_processor(RequestCode::HeartBeat, Arc::new(move |req| {
            client_manage_processor(&cc, req)
        }));
        let cc2 = client_ctx.clone();
        broker
            .register_processor(RequestCode::UnregisterClient, Arc::new(move |req| {
                client_manage_processor(&cc2, req)
            }));
        let cc3 = client_ctx.clone();
        let store_ctx = ctx.clone();
        broker
            .register_processor(RequestCode::GetConsumerListByGroup, Arc::new(move |req| {
                let min = {
                    // Java: queryConsumerOffset 的 minOffsetInQueue 来自 messageStore
                    let s = store_ctx.message_store.clone();
                    move |topic: &str, qid: i32| s.get_min_offset_in_queue(topic, qid)
                };
                consumer_manage_processor(&cc3, req, min)
            }));
        let cc4 = client_ctx.clone();
        let store_ctx2 = ctx.clone();
        broker
            .register_processor(RequestCode::UpdateConsumerOffset, Arc::new(move |req| {
                let min = {
                    let s = store_ctx2.message_store.clone();
                    move |topic: &str, qid: i32| s.get_min_offset_in_queue(topic, qid)
                };
                consumer_manage_processor(&cc4, req, min)
            }));
        let cc5 = client_ctx.clone();
        let store_ctx3 = ctx.clone();
        broker
            .register_processor(RequestCode::QueryConsumerOffset, Arc::new(move |req| {
                let min = {
                    let s = store_ctx3.message_store.clone();
                    move |topic: &str, qid: i32| s.get_min_offset_in_queue(topic, qid)
                };
                consumer_manage_processor(&cc5, req, min)
            }));
        // Java: AdminBrokerProcessor 分发（4.9.2 tag 196-199 行）222 → resetOffset
        // （998-1013 行）/ 223 → getConsumerStatus（1016-1025 行）：
        // 直转 Broker2Client#resetOffset / #getConsumeStatus，opaque 透传配对。
        let admin_client = Arc::new(Broker2Client::new());
        let admin_deps = Arc::new(BrokerClientStore {
            broker_name: "broker-a".to_string(),
            topic_configs: Arc::new(TopicConfigManager::new()),
            consumer_offsets: Arc::new(ConsumerOffsetManager::new()),
            consumers: Arc::new(ConsumerManager::new()),
            message_store: ctx.message_store.clone(),
        });
        let ac222 = admin_client.clone();
        let ad222 = admin_deps.clone();
        broker.register_processor(RequestCode::InvokeBrokerToResetOffset, Arc::new(move |req| {
            handle_reset_offset(&ac222, &*ad222, req)
        }));
        let ac223 = admin_client.clone();
        let ad223 = admin_deps.clone();
        broker.register_processor(
            RequestCode::InvokeBrokerToGetConsumerStatus,
            Arc::new(move |req| handle_get_consumer_status(&ac223, &*ad223, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :220 行）315 →
        // ViewBrokerStatsData：getStatsItem 三桶快照 encode 成 body。
        broker.register_processor(
            RequestCode::ViewBrokerStatsData,
            Arc::new(move |req| handle_view_broker_stats_data(req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :222-223 行）317 →
        // fetchAllConsumeStatsInBroker：订阅组表遍历 × whichTopicByConsumer，
        // OffsetWrapper 逐队列统计 encode 成 body。状态源取 client_ctx
        //（心跳/位点写入的活表 —— Java 侧 BrokerController 各 manager 本即
        // 同一实例），存储/名字面另注入。
        let st317 = ctx.message_store.clone();
        let cc317 = client_ctx.clone();
        broker.register_processor(
            RequestCode::GetBrokerConsumeStats,
            Arc::new(move |req| {
                handle_get_broker_consume_stats(
                    &cc317,
                    &st317,
                    "broker-a",
                    "127.0.0.1:10911",
                    req,
                )
            }),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :224-225 行）321 →
        // queryConsumeQueue：CQ 索引单元投影（physicOffset/physicSize/tagsCode
        // 逐 20 字节读）+ 组订阅回显 encode 成 body。状态源取 client_ctx
        //（订阅表活实例），存储注入同 317。
        let st321 = ctx.message_store.clone();
        let cc321 = client_ctx.clone();
        broker.register_processor(
            RequestCode::QueryConsumeQueue,
            Arc::new(move |req| handle_query_consume_queue(&st321, &cc321, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :186-187 行）322 →
        // getConsumerConnectionList：组在线 → 连接列表 + 组级三元 + 订阅表整表
        // encode 成 body；离线 → CONSUMER_NOT_ONLINE。状态源取 client_ctx
        //（consumerManager 活实例），无存储依赖。
        let cc322 = client_ctx.clone();
        broker.register_processor(
            RequestCode::GetConsumerConnectionList,
            Arc::new(move |req| handle_get_consumer_connection_list(&cc322, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :184-185 行）204 →
        // getProducerConnectionList：组表 null 判（缺 → SYSTEM_ERROR）→
        // 逐通道 Connection encode 成 body。状态源取 client_ctx
        //（producerManager 活实例），无存储依赖。
        let cc204 = client_ctx.clone();
        broker.register_processor(
            RequestCode::GetProducerConnectionList,
            Arc::new(move |req| handle_get_producer_connection_list(&cc204, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :188-189 行）208 →
        // getConsumeStats：ConsumeStats 循环外建（跨 topic 累加）+ isBlank
        // topic 选择 + 逐读队列 OffsetWrapper + tpsGroupGetNums，裸
        // ConsumeStats encode 成 body。状态源取 client_ctx（位点/订阅/topic
        // 配置/统计活实例），存储注入同 317。
        let st208 = ctx.message_store.clone();
        let cc208 = client_ctx.clone();
        broker.register_processor(
            RequestCode::GetConsumeStats,
            Arc::new(move |req| handle_get_consume_stats(&cc208, &st208, "broker-a", req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :192-195 行）43/45 →
        // getAllConsumerOffset / getAllDelayOffset：无请求头，encode 非空
        // setBody + SUCCESS；空 → SYSTEM_ERROR + No … in this broker。
        // 43 状态源 client_ctx（offset manager 活实例）；45 存储注入
        //（schedule_message_service 归 DMS 持有）。
        let cc43 = client_ctx.clone();
        broker.register_processor(
            RequestCode::GetAllConsumerOffset,
            Arc::new(move |req| handle_get_all_consumer_offset(&cc43, req)),
        );
        let st45 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::GetAllDelayOffset,
            Arc::new(move |req| handle_get_all_delay_offset(&st45, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :200-205 行）300/303 →
        // queryTopicConsumeByWho / queryConsumeTimeSpan：300 订阅表 ∪ 位点表
        // 组集 → GroupList body；303 逐写队列 QueueTimeSpan（TOPIC_NOT_EXIST
        // 分支）。状态源 client_ctx（订阅/位点/topic 配置活实例）+ 存储注入。
        let cc300 = client_ctx.clone();
        broker.register_processor(
            RequestCode::QueryTopicConsumeByWho,
            Arc::new(move |req| handle_query_topic_consume_by_who(&cc300, req)),
        );
        let st303 = ctx.message_store.clone();
        let cc303 = client_ctx.clone();
        broker.register_processor(
            RequestCode::QueryConsumeTimeSpan,
            Arc::new(move |req| {
                handle_query_consume_time_span(&cc303, &st303, "broker-a", req)
            }),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :206-211 行）305/306/316
        // → getSystemTopicListFromBroker / cleanExpiredConsumeQueue /
        // cleanUnusedTopic：三码均无请求头解码、无失败分支。305 无状态
        //（系统 topic 静态集）；306/316 存储注入（clean 方法归 DMS）。
        broker.register_processor(
            RequestCode::GetSystemTopicListFromBroker,
            Arc::new(move |req| handle_get_system_topic_list_from_broker(req)),
        );
        let st306 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::CleanExpiredConsumeQueue,
            Arc::new(move |req| handle_clean_expired_consume_queue(&st306, req)),
        );
        let st316 = ctx.message_store.clone();
        let cc316 = client_ctx.clone();
        broker.register_processor(
            RequestCode::CleanUnusedTopic,
            Arc::new(move |req| handle_clean_unused_topic(&cc316, &st316, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :214-219 行）308/314 →
        // queryCorrectionOffset / cloneGroupOffset：308 各组最小位点聚合 +
        // compare 组 MAX_VALUE 改写（缺 queueId 键 → NPE 等价 SYSTEM_ERROR），
        // QueryCorrectionOffsetBody encode 成 body；314 blank topic 走
        // whichTopicByConsumer（cloneOffset 传 header topic 的原版 BUG 忠实
        // 复刻）+ 逐 topic 配置/订阅守卫。状态源 client_ctx（位点/订阅/
        // 配置活实例），308 存储注入（getMinOffsetInQueue 闭包）。
        let st308 = ctx.message_store.clone();
        let cc308 = client_ctx.clone();
        broker.register_processor(
            RequestCode::QueryCorrectionOffset,
            Arc::new(move |req| handle_query_correction_offset(&cc308, &st308, req)),
        );
        let cc314 = client_ctx.clone();
        broker.register_processor(
            RequestCode::CloneGroupOffset,
            Arc::new(move |req| handle_clone_group_offset(&cc314, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :212-219 行）307/309 →
        // getConsumerRunningInfo / consumeMessageDirectly：两码终经 callConsumer
        // 反向调用在线 consumer（findChannel 缺席 → not online；版本门
        // V3_1_8_SNAPSHOT=62；新请求整表拷贝 ext + body 经 callClient 透传，
        // 回包 opaque 按框架层语义配对）。309 先 brokerName ext 无条件覆写 +
        // decodeMessageId → selectOneMessageByOffset 取 RAW commitlog 字节
        // 入 body（decode 失败吞掉照常转发）。状态源 client_ctx（通道表活
        // 实例），309 存储注入（commitlog 直查）。
        let ac307 = admin_client.clone();
        let cc307 = client_ctx.clone();
        broker.register_processor(
            RequestCode::GetConsumerRunningInfo,
            Arc::new(move |req| handle_get_consumer_running_info(&ac307, &cc307, req)),
        );
        let ac309 = admin_client.clone();
        let cc309 = client_ctx.clone();
        let st309 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::ConsumeMessageDirectly,
            Arc::new(move |req| {
                handle_consume_message_directly(&ac309, &cc309, &st309, "broker-a", req)
            }),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :164-171 行）29/30/31/32 →
        // searchOffsetByTimestamp / getMaxOffset / getMinOffset /
        // getEarliestMsgStoretime：四码同形 —— 请求头解码 → 一次 store 查询 →
        // 响应头字段经 extFields 回写（"offset"/"timestamp"）→ SUCCESS +
        // remark null。纯存储注入（client_ctx 不参与）。
        let st29 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::SearchOffsetByTimestamp,
            Arc::new(move |req| handle_search_offset_by_timestamp(&st29, req)),
        );
        let st30 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::GetMaxOffset,
            Arc::new(move |req| handle_get_max_offset(&st30, req)),
        );
        let st31 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::GetMinOffset,
            Arc::new(move |req| handle_get_min_offset(&st31, req)),
        );
        let st32 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::GetEarliestMsgStoretime,
            Arc::new(move |req| handle_get_earliest_msg_storetime(&st32, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :154-159 行）17/215/21 →
        // updateAndCreateTopic / deleteTopicInBroker / getAllTopicConfig：
        // 17 双门校验后 updateTopicConfig + registerIncrementBrokerData（宿主
        // 回调注入——Java 由 BrokerController 注册，默认 READ|WRITE 权限下
        // 重建分支不可达，直接单条 registerBrokerAll）；215 双门后
        // deleteTopicConfig + cleanUnusedTopic + stats 清账；21 encode() 整包
        // topic 配置回 body。状态源 client_ctx（topic 配置活实例）。
        let cc17 = client_ctx.clone();
        let outer17 = BrokerOuterAPI::new(vec!["127.0.0.1:9876".to_string()]);
        broker.register_processor(
            RequestCode::UpdateAndCreateTopic,
            Arc::new(move |req| {
                handle_update_and_create_topic(&cc17, &|cfg: &arookieofcMQ::broker::client_manager::TopicConfig,
                                                            dv: &arookieofcMQ::common::data_version::DataVersion| {
                    // Java: registerIncrementBrokerData（BrokerController.java:913-930
                    // 行）—— 权限重建门（默认 READ|WRITE 下不可达）+ 单条注册。
                    let _ = outer17.register_broker_all(
                        "DefaultCluster",
                        "127.0.0.1:10911",
                        "broker-a",
                        0,
                        "",
                        &[(cfg.topic_name.clone(), cfg.read_queue_nums, cfg.write_queue_nums)],
                        dv,
                    );
                }, req)
            }),
        );
        let cc215 = client_ctx.clone();
        let st215 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::DeleteTopicInBroker,
            Arc::new(move |req| handle_delete_topic(&cc215, &st215, req)),
        );
        let cc21 = client_ctx.clone();
        broker.register_processor(
            RequestCode::GetAllTopicConfig,
            Arc::new(move |req| handle_get_all_topic_config(&cc21, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :178-183 行）200/201/207
        // → updateAndCreateSubscriptionGroup / getAllSubscriptionGroup /
        // deleteSubscriptionGroup：200 body 解码（NPE face 直落；config 非
        // null 才 updateSubscriptionGroupConfig）；201 encode() 整包回 body；
        // 207 deleteSubscriptionGroupConfig + removeOffset 门 +
        // autoDeleteUnusedStats 门。状态源 client_ctx（订阅组活实例）。
        let cc200 = client_ctx.clone();
        broker.register_processor(
            RequestCode::UpdateAndCreateSubscriptionGroup,
            Arc::new(move |req| handle_update_and_create_subscription_group(&cc200, req)),
        );
        let cc201 = client_ctx.clone();
        broker.register_processor(
            RequestCode::GetAllSubscriptionGroupConfig,
            Arc::new(move |req| handle_get_all_subscription_group(&cc201, req)),
        );
        let cc207 = client_ctx.clone();
        broker.register_processor(
            RequestCode::DeleteSubscriptionGroup,
            Arc::new(move |req| handle_delete_subscription_group(&cc207, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :184-185 行）202 →
        // getTopicStatsInfo：header 解码 → selectTopicConfig null →
        // TOPIC_NOT_EXIST + remark → 逐写队列组 MessageQueue + TopicOffset
        //（min/max 箝 0、timestamp 仅 max>0 时查 max-1）→ TopicStatsTable
        // encode 整包回 body。状态源 client_ctx + message_store。
        let cc202 = client_ctx.clone();
        let st202 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::GetTopicStatsInfo,
            Arc::new(move |req| handle_get_topic_stats_info(&cc202, &st202, "broker-a", req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :202-203 行）301 →
        // registerFilterServer：请求头解码（@CFNotNull filterServerAddr）→
        // filterServerManager.registerFilterServer（FilterServerManager.java:
        // 101-112 行，命中只续时戳、miss 新建）→ 响应头 brokerId/brokerName
        // extFields 回写 + SUCCESS。Java brokerId/brokerName 源自
        // brokerConfig（BrokerController 无独立实例 → 注册侧入参固化，
        // 主节点 MASTER_ID=0 + "broker-a"，同 28 rt_cfg 形）。
        let fsm301 = Arc::new(arookieofcMQ::broker::controller::FilterServerManager::new());
        broker.register_processor(
            RequestCode::RegisterFilterServer,
            Arc::new(move |req| handle_register_filter_server(&fsm301, "broker-a", 0, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :226-237 行）50/51/52/
        // 53/54 ACL 五兄弟：validator 单例（PlainAccessValidator，yaml 经
        // 演示 home 固化；Java 端 BrokerController.initialAcl :504-532 行
        // aclEnable 门后 ServiceProvider 装载——Rust 演示侧恒构造同
        // aclEnable=true 面）。52/54 brokerName/clusterName/brokerAddr 源
        // 自 brokerConfig（无 controller 实例 → 入参固化，同 202/301 形）。
        let acl_home = std::env::temp_dir().join("arookieofc_mq_demo_acl_home");
        let _ = std::fs::create_dir_all(acl_home.join("conf"));
        let acl_yaml = acl_home.join("conf").join("plain_acl.yml");
        if !acl_yaml.exists() {
            let _ = std::fs::write(
                &acl_yaml,
                "globalWhiteRemoteAddresses:\n- 10.10.103.*\naccounts:\n- accessKey: rocketmq\n  secretKey: 12345678\n  admin: false\ndataVersion:\n- counter: 0\n  timestamp: 0\n",
            );
        }
        let validator = Arc::new(
            arookieofcMQ::acl::plain_access_validator::PlainAccessValidator::with_paths(
                Some(acl_home.to_string_lossy().into_owned()),
                "conf/plain_acl.yml".to_string(),
            )
            .expect("demo plain_acl.yml 应可装载"),
        );
        let av50 = validator.clone();
        broker.register_processor(
            RequestCode::UpdateAndCreateAclConfig,
            Arc::new(move |req| handle_update_and_create_access_config(&av50, req)),
        );
        let av51 = validator.clone();
        broker.register_processor(
            RequestCode::DeleteAclConfig,
            Arc::new(move |req| handle_delete_access_config(&av51, req)),
        );
        let av52 = validator.clone();
        broker.register_processor(
            RequestCode::GetBrokerClusterAclInfo,
            Arc::new(move |req| {
                handle_get_broker_acl_config_version(
                    &av52,
                    "127.0.0.1:10911",
                    "broker-a",
                    "DefaultCluster",
                    req,
                )
            }),
        );
        let av53 = validator.clone();
        broker.register_processor(
            RequestCode::UpdateGlobalWhiteAddrsConfig,
            Arc::new(move |req| handle_update_global_white_addrs_config(&av53, req)),
        );
        let av54 = validator.clone();
        broker.register_processor(
            RequestCode::GetBrokerClusterAclConfig,
            Arc::new(move |req| handle_get_broker_cluster_acl_config(&av54, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :235 行）323 →
        // resumeCheckHalfMessage：请求头 msgId → MessageDecoder
        // .decodeMessageId → messageStore.selectOneMessageByOffset →
        // putUserProperty(TRANSACTION_CHECK_TIMES, "0") → toMessageExtBroker
        // Inner → putMessage 回写半队列（PUT_OK → SUCCESS + remark null；
        // 否则 SYSTEM_ERROR + failed remark；异常面 SYSTEM_ERROR + 固定
        // catch remark）。状态源 message_store。
        let st323 = ctx.message_store.clone();
        broker.register_processor(
            RequestCode::ResumeCheckHalfMessage,
            Arc::new(move |req| handle_resume_check_half_message(&st323, req)),
        );
        // Java: AdminBrokerProcessor 分发（4.9.2 tag :160-163 行）25/26 →
        // updateBrokerConfig / getBrokerConfig：25 body 解析 Properties 后
        // configuration.update（mergeIfExist + 逐对象 properties2Object +
        // dataVersion 推进 + persist 写透），原始入参表含 brokerPermission
        // 再 topic dataVersion nextVersion + registerBrokerAll(false, false,
        // true)（宿主回调注入）；26 getAllConfigsFormatString 整包回 body +
        // version extField 回写 dataVersionJson。状态源 broker_configuration
        //（3 参构造直落 storePath 形态，BrokerController.java:211-216 行）。
        let cc25 = client_ctx.clone();
        let cfg25 = broker_configuration.clone();
        let outer25 = BrokerOuterAPI::new(vec!["127.0.0.1:9876".to_string()]);
        broker.register_processor(
            RequestCode::UpdateBrokerConfig,
            Arc::new(move |req| {
                handle_update_broker_config(&cc25, &cfg25, &|| {
                    // Java: registerBrokerAll(false, false, false) 直发
                    //（BrokerController.java:510 行调用；topic 配置快照
                    // 逐条注册，镜像 17 的 outer17 闭包模式）。
                    let topics: Vec<(String, i32, i32)> = cc25
                        .topic_config_manager
                        .topic_config_table_snapshot()
                        .values()
                        .map(|t| {
                            (
                                t.topic_name.clone(),
                                t.read_queue_nums,
                                t.write_queue_nums,
                            )
                        })
                        .collect();
                    let dv = cc25.topic_config_manager.data_version().clone();
                    let _ = outer25.register_broker_all(
                        "DefaultCluster",
                        "127.0.0.1:10911",
                        "broker-a",
                        0,
                        "",
                        &topics,
                        &dv,
                    );
                }, req)
            }),
        );
        let cfg26 = broker_configuration.clone();
        broker.register_processor(
            RequestCode::GetBrokerConfig,
            Arc::new(move |req| handle_get_broker_config(&cfg26, req)),
        );
        // Java: AdminBrokerProcessor#getBrokerRuntimeInfo（28）—— store +
        // brokerConfig（线程池容量/时间戳键源）双依赖。
        let st28 = ctx.message_store.clone();
        let rt_cfg = BrokerControllerConfig::default();
        broker.register_processor(
            RequestCode::GetBrokerRuntimeInfo,
            Arc::new(move |req| {
                handle_get_broker_runtime_info(&st28, &rt_cfg, req)
            }),
        );
        // Java: BrokerController.java:129 行字段 rebalanceLockManager =
        // new RebalanceLockManager()（:1015 行 getter）—— 41/42
        // lockBatchMQ/unlockBatchMQ 的后端；Rust 侧共享单例 Arc。
        let rlm = Arc::new(arookieofcMQ::broker::controller::RebalanceLockManager::new());
        let rlm41 = rlm.clone();
        broker.register_processor(
            RequestCode::LockBatchMq,
            Arc::new(move |req| handle_lock_batch_mq(&rlm41, req)),
        );
        let rlm42 = rlm.clone();
        broker.register_processor(
            RequestCode::UnlockBatchMq,
            Arc::new(move |req| handle_unlock_batch_mq(&rlm42, req)),
        );
    }
    let br = broker.clone();
    std::thread::spawn(move || br.run());

    std::thread::sleep(Duration::from_millis(50)); // 等监听就绪

    // Java: TopicConfigManager#dataVersion —— topic 配置版本号，
    // 随配置变更 nextVersion()；演示里配置不变故恒定，探询每次都命中
    // “一致 → 只续心跳”（namesrv 侧 updateBrokerInfoUpdateTimestamp）。
    let broker_data_version = arookieofcMQ::common::data_version::DataVersion::new();

    // ---- BrokerOuterAPI.registerBrokerAll（Java: brokerController.start() 内
    //      向全部 namesrv 注册 topic 配置；start 时 forceRegister=true 直接注册）----
    let outer_api = BrokerOuterAPI::new(vec!["127.0.0.1:9876".to_string()]);
    let results = outer_api.register_broker_all(
        "DefaultCluster",
        "127.0.0.1:10911",
        "broker-a",
        0, // Java: MixAll.MASTER_ID
        "",
        &[("TopicTest".to_string(), 4, 4)],
        &broker_data_version,
    );
    assert_eq!(results.len(), 1, "注册必须成功");
    println!("📡 Broker → NameServer 注册成功（REGISTER_BROKER → SUCCESS）");

    // Java: BrokerController#start 的定期注册线程 ——
    //   scheduledExecutorService.scheduleAtFixedRate(
    //     registerBrokerAll(true, false, forceRegister),
    //     1000*10, max(10000, min(registerNameServerPeriod=30000, 60000)),
    //     MILLISECONDS)
    // 即 10s 后首刷、此后每 30s 一刷。
    // Java 默认 forceRegister=true（BrokerConfig）直接重注册；此处演示走
    // forceRegister=false 的 needRegister 探询分支
    //（BrokerController#needRegister → BrokerOuterAPI#needRegister →
    // QUERY_DATA_VERSION=322）：版本一致只续心跳，变更/失联才重注册。
    // 演示进程随即跑完收尾，此线程仅体现 Java 启动拓扑完整性（心跳续期）。
    {
        let outer = BrokerOuterAPI::new(vec!["127.0.0.1:9876".to_string()]);
        let dv = broker_data_version.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(10)); // initialDelay = 10s
            loop {
                std::thread::sleep(Duration::from_secs(30)); // period = 30s
                // Java: if (forceRegister || needRegister(...)) doRegisterBrokerAll
                let changed = outer.need_register(
                    "DefaultCluster",
                    "127.0.0.1:10911",
                    "broker-a",
                    0,
                    &dv,
                );
                if changed.iter().any(|c| *c) {
                    outer.register_broker_all(
                        "DefaultCluster",
                        "127.0.0.1:10911",
                        "broker-a",
                        0,
                        "",
                        &[("TopicTest".to_string(), 4, 4)],
                        &dv,
                    );
                }
            }
        });
    }

    // ---- ScheduleMessageService 投递线程（Java: ScheduleMessageService#start →
    //      每个 level 一个 DeliverDelayedMessageTimerTask，FIRST_DELAY_TIME=1s
    //      首扫；之后每轮按 executeOnTimeup 出口重排：未到期睡 countdown、
    //      扫尽睡 100ms、写失败退避 10s）----
    {
        let max_level = ctx
            .message_store
            .schedule_message_service
            .lock()
            .unwrap()
            .max_delay_level();
        for level in 1..=max_level {
            let store = ctx.message_store.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(
                    arookieofcMQ::store::schedule::FIRST_DELAY_TIME_MILLIS,
                ));
                loop {
                    let outcome = store.deliver_delayed_for_level(
                        level,
                        arookieofcMQ::common::message::now_millis(),
                    );
                    std::thread::sleep(Duration::from_millis(outcome.next_delay_millis));
                }
            });
        }
        println!("⏳ 延迟投递线程已启动（{} 个 level，与 Java TimerTask 一一对应）", max_level);
    }

    // ========== 3. Client: 先查路由（Java: MQClientInstance.updateTopicRouteInfoFromNameServer）==========
    let api = MQClientAPIImpl::new("127.0.0.1:9876").expect("连接 namesrv 失败");
    let route = api
        .get_topic_route_info_from_name_server("TopicTest", false)
        .expect("拉取路由失败")
        .expect("TopicTest 路由必须存在");
    println!(
        "🗺️ 路由: queueDatas={}, brokerDatas={}, master={}",
        route.queue_datas.len(),
        route.broker_datas.len(),
        route.broker_datas[0]
            .broker_addrs
            .get(&0)
            .map(|s| s.as_str())
            .unwrap_or("")
    );

    // ---- Producer: 网络发送 2 条消息（Java: DefaultMQProducer.send → invokeSync）----
    println!("\n=== 生产者：经 TCP SEND_MESSAGE 发送 ===");
    let client = RemotingClient::connect("127.0.0.1:10911").expect("连接 broker 失败");
    for i in 0..2 {
        let mut req = RemotingCommand::create_request(RequestCode::SendMessage);
        req.set_ext_field("topic", "TopicTest");
        req.set_ext_field("queueId", "0");
        req.set_ext_field("producerGroup", "PID_DEMO");
        req.body = Some(format!("hello-{}", i).into_bytes());
        let resp = client.invoke_sync(req).expect("发送失败");
        assert_eq!(resp.code, ResponseCode::Success as i32);
        println!(
            "📨 [{}] SUCCESS → msgId={}, queueOffset={}",
            i,
            resp.get_ext_field("msgId").unwrap_or(""),
            resp.get_ext_field("queueOffset").unwrap_or(""),
        );
    }

    // ---- Consumer: 网络拉取（Java: DefaultMQPushConsumer.pull → PULL_MESSAGE）----
    println!("\n=== 消费者：经 TCP PULL_MESSAGE 拉取 ===");
    let mut pull = RemotingCommand::create_request(RequestCode::PullMessage);
    pull.set_ext_field("topic", "TopicTest");
    pull.set_ext_field("queueId", "0");
    pull.set_ext_field("queueOffset", "0");
    pull.set_ext_field("maxMsgNums", "10");
    let resp = client.invoke_sync(pull).expect("拉取失败");
    assert_eq!(resp.code, ResponseCode::Success as i32);
    println!(
        "📬 SUCCESS → msgCount={}, nextBeginOffset={}, maxOffset={}",
        resp.get_ext_field("msgCount").unwrap_or(""),
        resp.get_ext_field("nextBeginOffset").unwrap_or(""),
        resp.get_ext_field("maxOffset").unwrap_or(""),
    );

    // ---- 解码拉取到的消息体（Java: PullResult 里的 List<MessageExt>）----
    if let Some(body) = &resp.body {
        let mut pos = 0usize;
        while pos + 4 <= body.len() {
            let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
            if len == 0 || pos + len > body.len() {
                break;
            }
            if let Some(msg) = arookieofcMQ::common::message::MessageDecoder::decode(&body[pos..pos + len]) {
                println!(
                    "📨 消息: topic='{}', body='{}', physOffset={}",
                    msg.topic,
                    String::from_utf8_lossy(&msg.body),
                    msg.physical_offset
                );
            }
            pos += len;
        }
    }

    // ---- 验证落盘：CommitLog 文件真实存在且有内容 ----
    let raw = std::fs::read(
            std::path::Path::new(store_dir).join("commitlog").join("00000000000000000000"),
        )
        .expect("CommitLog 文件必须存在");
    let first_len = i32::from_be_bytes(raw[0..4].try_into().unwrap()) as usize;
    println!(
        "\n=== CommitLog 落盘验证 ===\n💾 文件大小 {} 字节, 首条消息 {} 字节, MAGIC=0x{:08X}",
        raw.len(),
        first_len,
        u32::from_be_bytes(raw[4..8].try_into().unwrap())
    );

    // ---- 延迟消息演示（Java: setDelayTimeLevel → SCHEDULE topic → 到期还原）----
    println!("\n=== 延迟消息：DELAY=1 发送后进 SCHEDULE topic ===");
    let mut delay_req = RemotingCommand::create_request(RequestCode::SendMessage);
    delay_req.set_ext_field("topic", "TopicTest");
    delay_req.set_ext_field("queueId", "1");
    delay_req.set_ext_field("producerGroup", "PID_DEMO");
    delay_req.set_ext_field("properties", "DELAY\u{0001}1\u{0002}");
    delay_req.body = Some(b"delayed-hello".to_vec());
    let delay_resp = client.invoke_sync(delay_req).expect("延迟消息发送失败");
    assert_eq!(delay_resp.code, ResponseCode::Success as i32);
    println!("📨 延迟消息 SUCCESS（CommitLog 已改写进 SCHEDULE_TOPIC_XXXX/queueId=0）");

    // 原 topic queueId=1 拉不到（消息在 SCHEDULE topic 里）
    let mut pull_real = RemotingCommand::create_request(RequestCode::PullMessage);
    pull_real.set_ext_field("topic", "TopicTest");
    pull_real.set_ext_field("queueId", "1");
    pull_real.set_ext_field("queueOffset", "0");
    let real_resp = client.invoke_sync(pull_real).expect("拉取失败");
    assert_eq!(real_resp.code, ResponseCode::PullNotFound as i32);
    println!("🚫 原 topic TopicTest/queueId=1 → PULL_NOT_FOUND（消息暂存 SCHEDULE）");

    // SCHEDULE topic queueId=0（delayLevel2QueueId(1)）能拉到
    let mut pull_sched = RemotingCommand::create_request(RequestCode::PullMessage);
    pull_sched.set_ext_field("topic", "SCHEDULE_TOPIC_XXXX");
    pull_sched.set_ext_field("queueId", "0");
    pull_sched.set_ext_field("queueOffset", "0");
    let sched_resp = client.invoke_sync(pull_sched).expect("拉取失败");
    assert_eq!(sched_resp.code, ResponseCode::Success as i32);
    println!(
        "⏳ SCHEDULE_TOPIC_XXXX/queueId=0 → SUCCESS msgCount={}（到期后 ScheduleMessageService 还原投递）",
        sched_resp.get_ext_field("msgCount").unwrap_or(""),
    );

    // ---- 投递线程到期自动还原（Java: DeliverDelayedMessageTimerTask，
    //      level-1 = 1s；等 3s 让投递线程跑完投递+分发）----
    println!("⏳ 等待延迟投递（level-1 = 1s）…");
    std::thread::sleep(Duration::from_millis(3000));
    let mut pull_back = RemotingCommand::create_request(RequestCode::PullMessage);
    pull_back.set_ext_field("topic", "TopicTest");
    pull_back.set_ext_field("queueId", "1");
    pull_back.set_ext_field("queueOffset", "0");
    let back_resp = client.invoke_sync(pull_back).expect("拉取失败");
    assert_eq!(back_resp.code, ResponseCode::Success as i32);
    assert_eq!(back_resp.get_ext_field("msgCount"), Some("1"));
    println!(
        "✅ 到期自动投递 → TopicTest/queueId=1 可拉取 msgCount=1（REAL_TOPIC/REAL_QID 还原）",
    );

    // ---- 事务消息端到端（Java: sendMessageInTransaction → TransactionalMessageCheckService
    //      → ClientRemotingProcessor.checkTransactionState → endTransactionOneway →
    //      EndTransactionProcessor；demo 把 60s 定时 + 免疫期压缩为直调 check(0, …)）----
    println!("\n=== 事务消息：半消息发送 → 回查 → 提交 → 拉取 ===");
    // client 侧 39 监听（Java: NettyRemotingClient 注册 ClientRemotingProcessor）
    let client_39 = RemotingServer::bind("127.0.0.1:0").expect("client 回查端口绑定失败");
    let client_39_addr = client_39
        .local_addr()
        .expect("取 client 回查地址失败")
        .to_string();
    let client_39 = Arc::new(client_39);
    let txn_producer = Arc::new(
        arookieofcMQ::client::transaction::TransactionMQProducer::new("PID_TXN"),
    );
    txn_producer.set_transaction_listener(Arc::new(DemoCommitListener));
    let check_proc = Arc::new(
        arookieofcMQ::client::client_remoting::ClientRemotingProcessor::new("127.0.0.1:10911"),
    );
    check_proc.register_producer(txn_producer);
    {
        let p = check_proc.clone();
        client_39.register_processor(RequestCode::CheckTransactionState, p.as_processor());
    }
    let srv_39 = client_39.clone();
    std::thread::spawn(move || srv_39.run());
    // broker 侧回查链（Java: BrokerController.getProducerManager /
    // getTransactionalMessageService，通道以 client 回查地址注册）
    let demo_pm = Arc::new(arookieofcMQ::broker::client_manager::ProducerManager::new());
    demo_pm.register_producer("PID_TXN", &client_39_addr, None, 0);
    let demo_svc = Arc::new(
        arookieofcMQ::store::transaction::TransactionalMessageService::new(
            ctx.message_store.clone(),
            "broker-a",
        ),
    );
    let demo_listener =
        arookieofcMQ::broker::check_service::TransactionalMessageCheckListener::new(
            demo_pm,
            demo_svc.clone(),
        );
    // 半消息发送（Java: DefaultMQProducer.sendMessageInTransaction 的 send 半段；
    // TRAN_MSG=true 触发 prepare 落半队列，PGROUP 由 producerGroup 请求字段注入）
    let mut half_req = RemotingCommand::create_request(RequestCode::SendMessage);
    half_req.set_ext_field("topic", "TopicTxTest");
    half_req.set_ext_field("queueId", "0");
    half_req.set_ext_field("producerGroup", "PID_TXN");
    half_req.set_ext_field("sysFlag", "0");
    half_req.set_ext_field(
        "properties",
        "TRAN_MSG\u{0001}true\u{0002}UNIQ_CLIENT_MESSAGE_ID_KEYIDX\u{0001}TX-DEMO-1",
    );
    half_req.body = Some(b"txn-hello".to_vec());
    let half_resp = client.invoke_sync(half_req).expect("半消息发送失败");
    assert_eq!(half_resp.code, ResponseCode::Success as i32);
    println!("📨 半消息 SUCCESS（已入 RMQ_SYS_TRANS_HALF_TOPIC）");
    // 免疫期外 → 回查（Java: TransactionalMessageCheckService.onWaitEnd 取
    // transactionTimeOut/transactionCheckMax；timeout=0 + born 已过 100ms ⇒ 触发回查）
    std::thread::sleep(Duration::from_millis(100));
    demo_svc.check(0, 15, &demo_listener);
    // 异步链：broker 回查线程池 → client 回查池 → 37 oneway → broker 提交管道
    std::thread::sleep(Duration::from_millis(2000));
    // 提交后原 topic 可拉（Java: endMessageTransaction 还原 REAL_TOPIC/REAL_QID）
    let mut tx_pull = RemotingCommand::create_request(RequestCode::PullMessage);
    tx_pull.set_ext_field("topic", "TopicTxTest");
    tx_pull.set_ext_field("queueId", "0");
    tx_pull.set_ext_field("queueOffset", "0");
    let tx_resp = client.invoke_sync(tx_pull).expect("事务消息拉取失败");
    assert_eq!(tx_resp.code, ResponseCode::Success as i32);
    assert_eq!(tx_resp.get_ext_field("msgCount"), Some("1"));
    println!("✅ 回查提交 → TopicTxTest/queueId=0 可拉取 msgCount=1");

    // ---- 消费者会话面端到端（Java: MQClientInstance.sendHeartbeatToAllBrokerWithLock
    //      → ClientManageProcessor#heartBeat → changed → notifyConsumerIdsChanged(40)
    //      → ClientRemotingProcessor#notifyConsumerIdsChanged → rebalance；
    //      位点经 RemoteBrokerOffsetStore → UPDATE/QUERY_CONSUMER_OFFSET）----
    println!("\n=== 消费者会话面：心跳注册 → 位点远端存取 → 订阅变更下发 ===");
    // 心跳体装配（Java: HeartbeatData.encode()；B 产物 `heartbeat_data` 全族 codec）
    fn demo_heartbeat_body(client_id: &str, group: &str, topics: &[&str]) -> Vec<u8> {
        use arookieofcMQ::common::heartbeat_data::{
            ConsumerData, HeartbeatData, ProducerData, SubscriptionData,
        };
        let mut hb = HeartbeatData::new();
        hb.client_id = Some(client_id.to_string());
        let mut consumer = ConsumerData::new();
        consumer.group_name = Some(group.to_string());
        for t in topics {
            let mut sd = SubscriptionData::new();
            sd.topic = Some(t.to_string());
            sd.sub_string = Some("*".to_string());
            consumer.subscription_data_set.push(sd);
        }
        hb.consumer_data_set.push(consumer);
        let mut producer = ProducerData::new();
        producer.group_name = Some("PID_DEMO".to_string());
        hb.producer_data_set.push(producer);
        hb.to_json_bytes()
    }
    let hb_client = "127.0.0.1@DEMO";
    // client 回查服务同时承担 40 下发接收（Java: 同一 ClientRemotingProcessor 三码分发）
    let rebalanced = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let flag = rebalanced.clone();
        check_proc.set_on_rebalance(Arc::new(move || {
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }));
        let p = check_proc.clone();
        client_39.register_processor(RequestCode::NotifyConsumerIdsChanged, p.as_processor());
    }
    // ① 心跳注册（body 路径；clientAddr 供应通道地址，对齐无 channel 的偏差注记）
    let mut hb_req = RemotingCommand::create_request(RequestCode::HeartBeat);
    hb_req.body = Some(demo_heartbeat_body(hb_client, "CID_DEMO", &["TopicTest"]));
    hb_req.set_ext_field("clientId", hb_client);
    hb_req.set_ext_field("clientAddr", &client_39_addr);
    let hb_resp = client.invoke_sync(hb_req).expect("心跳发送失败");
    assert_eq!(hb_resp.code, ResponseCode::Success as i32);
    println!("💓 心跳 SUCCESS（CID_DEMO/TopicTest 已注册）");
    // ② 注册可见（Java: ConsumerManager#getConsumerGroupInfo → getConsumerListByGroup）
    let mut list_req = RemotingCommand::create_request(RequestCode::GetConsumerListByGroup);
    list_req.set_ext_field("consumerGroup", "CID_DEMO");
    let list_resp = client.invoke_sync(list_req).expect("查组失败");
    assert_eq!(list_resp.code, ResponseCode::Success as i32);
    let members =
        String::from_utf8_lossy(list_resp.body.as_ref().expect("成员体必须存在")).into_owned();
    assert!(members.contains(hb_client), "心跳成员必须可见: {}", members);
    println!("👥 组内成员: {}", members.replace('\n', ","));
    // ③ 位点远端存取（Java: RemoteBrokerOffsetStore → QUERY/UPDATE_CONSUMER_OFFSET）
    let query_offset = |client: &arookieofcMQ::remoting::net::RemotingClient| {
        let mut q = RemotingCommand::create_request(RequestCode::QueryConsumerOffset);
        q.set_ext_field("consumerGroup", "CID_DEMO");
        q.set_ext_field("topic", "TopicTest");
        q.set_ext_field("queueId", "0");
        let r = client.invoke_sync(q).expect("查位点失败");
        assert_eq!(r.code, ResponseCode::Success as i32);
        r.get_ext_field("offset").unwrap_or("").to_string()
    };
    assert_eq!(query_offset(&client), "0");
    let mut up = RemotingCommand::create_request(RequestCode::UpdateConsumerOffset);
    up.set_ext_field("consumerGroup", "CID_DEMO");
    up.set_ext_field("topic", "TopicTest");
    up.set_ext_field("queueId", "0");
    up.set_ext_field("commitOffset", "2");
    let up_resp = client.invoke_sync(up).expect("存位点失败");
    assert_eq!(up_resp.code, ResponseCode::Success as i32);
    assert_eq!(query_offset(&client), "2");
    println!("📍 位点远端存取往返: 0 → persist(2) → read(2)");
    // ④ 订阅变更（新增 topic；同 topic 仅 subVersion 递增会被 4.9.2 updateSubscription
    //    静默替换而不置 changed，此处对齐该 quirk）→ broker 40 下发 → client 回调
    let mut hb2 = RemotingCommand::create_request(RequestCode::HeartBeat);
    hb2.body = Some(demo_heartbeat_body(
        hb_client,
        "CID_DEMO",
        &["TopicTest", "TopicTxTest"],
    ));
    hb2.set_ext_field("clientId", hb_client);
    hb2.set_ext_field("clientAddr", &client_39_addr);
    let hb2_resp = client.invoke_sync(hb2).expect("变更心跳发送失败");
    assert_eq!(hb2_resp.code, ResponseCode::Success as i32);
    std::thread::sleep(Duration::from_millis(1000));
    assert!(
        rebalanced.load(std::sync::atomic::Ordering::SeqCst),
        "订阅变更必须触发 40 下发与 rebalance 回调"
    );
    println!("🔔 订阅变更 → NOTIFY_CONSUMER_IDS_CHANGED(40) → client rebalance 回调已触发");

    // ---- 清理（Java: shutdown 钩子; 服务器线程因 accept 循环不返回, 进程直接退出）----
    // Java: NamesrvController#shutdown —— remotingServer/remotingExecutor/
    // scheduledExecutorService 依次停（此处调度器 join；fileWatchService 无 TLS 不建模）。
    schedulers.shutdown();
    let _ = std::fs::remove_dir_all(store_dir);
    let _ = std::fs::remove_file("namesrv-kvconfig.json");
    println!("\n✨ 三角色全链路演示完成（client → namesrv 路由 → broker → 协议帧 → processor → store → 拉回）");
}
