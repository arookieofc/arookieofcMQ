//! 程序入口 —— 1:1 对齐 `org.apache.rocketmq.broker.BrokerStartup`
//!
//! Java 版 BrokerStartup 装配链：
//! ```text
//! BrokerStartup → BrokerController(config) → initialize():
//!   RemotingServer(bind 10911) + 注册 Processor(SEND_MESSAGE→SendMessageProcessor,
//!   PULL_MESSAGE→PullMessageProcessor) + DefaultMessageStore(load/recover)
//! → start(): netty eventLoop 起线程
//! ```
//!
//! 本演示同构：
//! 1. 起 TCP RemotingServer(:10911),注册 SEND_MESSAGE / PULL_MESSAGE 处理器;
//! 2. 内嵌"生产者"客户端 invokeSync 发 2 条消息;
//! 3. 内嵌"消费者"客户端拉回并解码;
//! 4. 打印 CommitLog 落盘字节验证存储真实发生。

use std::sync::Arc;
use std::time::Duration;

use arookieofcMQ::broker::processor::{
    pull_message_processor, send_message_processor, BrokerRequestContext,
};
use arookieofcMQ::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use arookieofcMQ::remoting::net::{RemotingClient, RemotingServer};
use arookieofcMQ::store::commit_log::MessageStoreConfig;
use arookieofcMQ::store::default_message_store::DefaultMessageStore;

fn main() {
    println!("🚀 arookieofcMQ —— TCP 版消息队列演示（对齐 RocketMQ BrokerStartup）\n");

    // ---- BrokerController#initialize: 初始化 MessageStore ----
    let store_dir = "broker-store";
    let _ = std::fs::remove_dir_all(store_dir);
    let config = MessageStoreConfig {
        mapped_file_size_commit_log: 1024 * 1024,
        mapped_file_size_consume_queue: 32,
        max_message_size: 1024 * 1024 * 4, // Java: MessageStoreConfig 默认 4MB
        store_path_root_dir: store_dir.into(),
    };
    let mut store = DefaultMessageStore::new(config);
    store.load().expect("message store 加载失败");
    let ctx = Arc::new(BrokerRequestContext {
        message_store: Arc::new(store),
    });

    // ---- 注册 Processor 并启动 RemotingServer（Java: brokerController.start()）----
    let server = RemotingServer::bind("127.0.0.1:10911").expect("端口 10911 绑定失败");
    let server = Arc::new(server);
    {
        let send_ctx = ctx.clone();
        server.register_processor(RequestCode::SendMessage, Arc::new(move |req| {
            send_message_processor(&send_ctx, req)
        }));
        let pull_ctx = ctx.clone();
        server.register_processor(RequestCode::PullMessage, Arc::new(move |req| {
            pull_message_processor(&pull_ctx, req)
        }));
    }
    let srv = server.clone();
    let server_thread = std::thread::spawn(move || srv.run());

    // 等监听就绪（Java: netty channelActive）
    std::thread::sleep(Duration::from_millis(50));

    // ---- Producer: 网络发送 2 条消息（Java: DefaultMQProducer.send → invokeSync）----
    println!("=== 生产者：经 TCP SEND_MESSAGE 发送 ===");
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

    // ---- 清理（Java: shutdown 钩子; 服务器线程因 accept 循环不返回, 进程直接退出）----
    let _ = std::fs::remove_dir_all(store_dir);
    println!("\n✨ TCP 消息全链路演示完成（client → 协议帧 → processor → store → 索引 → 拉回）");
    drop(server_thread); // 进程退出, 后台线程随之结束
}
