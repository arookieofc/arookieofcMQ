//! 程序入口 —— 角色对齐 Java 版 `org.apache.rocketmq.broker.BrokerStartup`
//!
//! 真正的 BrokerStartup 会装配 BrokerController（remoting + store + processor），
//! 当前项目进度只到 store 层，因此此处做存储引擎冒烟演示：
//! 生产 3 条消息写入 CommitLog（跨两个队列），再按物理偏移读回并解码。

use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::PathBuf;

use arookieofcMQ::common::message::{MessageExt, MessageExtBrokerInner, MessageDecoder};
use arookieofcMQ::store::commit_log::{CommitLog, MessageStoreConfig, PutMessageStatus};

fn main() {
    println!("🚀 arookieofcMQ store 层冒烟演示（对齐 RocketMQ CommitLog）\n");

    // ---- BrokerStartup: 初始化 MessageStore（Java: brokerController.getMessageStore()）----
    let store_dir = PathBuf::from("smoke-store");
    let config = MessageStoreConfig {
        // 演示用小文件：观察文件滚动与命名（20 位零填充全局偏移）
        mapped_file_size_commit_log: 1024,
        mapped_file_size_consume_queue: 8,
        store_path_root_dir: store_dir.clone(),
    };
    let commit_log = CommitLog::new(config);
    commit_log.load().expect("commitlog 目录加载失败");

    // ---- Producer: 构造消息（Java: MessageExtBrokerInner 包装后交 CommitLog#putMessage）----
    let born_host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
    let payloads = [
        ("TopicTest", 0, "Hello, RocketMQ!"),
        ("TopicTest", 0, "第二条: FIFO 顺序"),
        ("TopicTest", 1, "另一个队列的消息"),
    ];

    println!("=== 生产者：写入 CommitLog ===");
    let mut offsets = Vec::new();
    for (i, (topic, queue_id, body)) in payloads.iter().enumerate() {
        let mut ext = MessageExt::new(topic, body.as_bytes().to_vec(), born_host);
        ext.queue_id = *queue_id;
        ext.message
            .set_property("SMOKE_SEQ", &format!("{}", i));
        let mut inner = MessageExtBrokerInner::from_ext(ext);
        let result = commit_log.put_message(&mut inner);
        assert_eq!(result.status, PutMessageStatus::Ok, "写入失败");
        println!(
            "📨 [{}] topic={}, queue={}, body='{}' → physOffset={} (queueOffset={})",
            i,
            topic,
            queue_id,
            body,
            result.wrote_offset,
            inner.message_ext.queue_offset
        );
        offsets.push(result.wrote_offset);
    }

    // ---- Consumer: 按物理偏移读回（Java: CommitLog#getMessage → MessageDecoder.decode）----
    println!("\n=== 消费者：从 CommitLog 读回 ===");
    for &off in &offsets {
        let ext = commit_log
            .get_message(off)
            .expect("消息必须能按偏移读回");
        let body = String::from_utf8_lossy(&ext.message.body);
        println!(
            "📬 physOffset={} → topic={}, queue={}, queueOffset={}, body='{}'",
            off, ext.message.topic, ext.queue_id, ext.queue_offset, body
        );
    }

    // ---- 直接展示 CommitLog 落盘字节（与 Java 版 MessageDecoder 布局一致）----
    println!("\n=== CommitLog 原始字节（84 字节固定头 + 变长区，大端序）===");
    let raw = std::fs::read(store_dir.join("commitlog").join("00000000000000000000"))
        .expect("commitlog 文件必须存在");
    let first = MessageDecoder::decode(&raw).expect("文件首条消息必须可解码");
    println!("🧬 TOTALSIZE={}, MAGICCODE=0x{:08X}, BODYCRC={}",
        first.total_size,
        u32::from_be_bytes(raw[4..8].try_into().unwrap()),
        first.body_crc);
    println!("🧬 解码还原: topic='{}', body='{}'",
        first.topic,
        String::from_utf8_lossy(&first.body));

    // ---- 清理演示目录（Java: shutdown 钩子）----
    let _ = std::fs::remove_dir_all(&store_dir);
    println!("\n✨ 冒烟演示完成：写入 {} 条、读回 {} 条、CommitLog maxOffset={}",
        offsets.len(), offsets.len(), commit_log.get_max_offset());
    println!("💡 下一步（Java 对应物）：ConsumeQueue 索引 + ReputMessageService 分发 → DefaultMessageStore");
}
