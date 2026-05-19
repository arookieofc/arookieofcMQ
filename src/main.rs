use arookieofcMQ::messages::Message;
use arookieofcMQ::messages_queue::simple_messages_queue::SimpleMessagesQueue;
use arookieofcMQ::messages_queue::messages_queue::MessagesQueue;

fn main() {
    println!("🚀 最简单的消息队列演示\n");

    let mut queue = SimpleMessagesQueue::new();

    println!("=== 生产者：入队 3 条消息 ===");
    
    let msg1 = Message {
        id: "001".to_string(),
        content: "Hello, World!".to_string(),
    };
    
    let msg2 = Message {
        id: "002".to_string(),
        content: "学习 Rust 消息队列".to_string(),
    };
    
    let msg3 = Message {
        id: "003".to_string(),
        content: "FIFO 先进先出".to_string(),
    };

    queue.push(msg1);
    queue.push(msg2);
    queue.push(msg3);

    println!("\n=== 消费者：出队所有消息 ===");
    
    while !queue.is_empty() {
        if let Some(msg) = queue.pop() {
            println!("📨 出队消息: id={}, content='{}'", msg.id, msg.content);
        }
    }

    println!("\n✨ 队列已空！is_empty = {}", queue.is_empty());
}
