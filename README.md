# 🚀 arookieofcMQ - 从零实现 RocketMQ

> 用 Rust 语言从零开始学习并实现消息队列系统，深入理解 RocketMQ 的核心原理

## 📖 项目简介

本项目是一个**渐进式学习项目**，通过分阶段的方式，使用 Rust 语言从零构建一个类似 RocketMQ 的消息队列系统。每个阶段都会聚焦于消息队列的一个核心概念，最终形成一个完整的消息中间件。

## 🎯 学习路线图

```mermaid
timeline
    title arookieofcMQ 学习路线
    section 第一阶段
        简单消息队列 : FIFO 队列实现<br/>生产者-消费者模型
    section 第二阶段 (规划中)
        持久化存储 : 消息落盘<br/>文件存储机制
    section 第三阶段 (规划中)
        Broker 架构 : 消息路由<br/>Topic/Queue 分发
    section 第四阶段 (规划中)
        高级特性 : 事务消息<br/>顺序消息/延迟消息
```

## 📁 项目结构

```mermaid
graph TB
    subgraph "arookieofcMQ"
        A[main.rs<br/>程序入口] --> B[src/lib.rs]
        B --> C[messages.rs<br/>消息定义]
        B --> D[messages_queue/<br/>消息队列模块]
        
        D --> E[messages_queue.rs<br/>Trait 定义]
        D --> F[simple_messages_queue.rs<br/>简单队列实现]
        D --> G[base_messages_queue.rs<br/>基础队列实现]
    end
    
    style A fill:#f9f,stroke:#333,stroke-width:2px
    style E fill:#bbf,stroke:#333,stroke-width:2px
```

## 🔧 技术栈

- **语言**: Rust (Edition 2024)
- **核心概念**: Trait、泛型、VecDeque、所有权系统
- **设计模式**: 策略模式（通过 trait 实现多态）

## 📚 文档导航

| 阶段 | 文档 | 核心内容 | 状态 |
|------|------|----------|------|
| Phase 1 | [01_simple_messages_queue.md](./DOCS/01_simple_messages_queue.md) | FIFO 消息队列、生产者-消费者模型 | ✅ 完成 |
| Phase 2 | - | 消息持久化与文件存储 | 🚧 规划中 |
| Phase 3 | - | Broker 架构与消息路由 | 📋 待开发 |
| Phase 4 | - | 高级特性（事务/顺序/延迟） | 📋 待开发 |

## 🏃 快速开始

### 环境要求

- Rust 工具链 (edition 2024)
- Cargo 包管理器

### 运行项目

```bash
# 克隆项目
cd arookieofcMQ

# 运行第一阶段演示
cargo run
```

### 预期输出

```
🚀 最简单的消息队列演示

=== 生产者：入队 3 条消息 ===

=== 消费者：出队所有消息 ===
📨 出队消息: id=001, content='Hello, World!'
📨 出队消息: id=002, content='学习 Rust 消息队列'
📨 出队消息: id=003, content='FIFO 先进先出'

✨ 队列已空！is_empty = true
```

## 🎓 第一阶段概览

当前阶段实现了最基础的**FIFO（先进先出）消息队列**，包含以下核心组件：

```mermaid
flowchart LR
    P[生产者 Producer] -->|"push(msg)"| Q[SimpleMessagesQueue<br/>VecDeque<Message>]
    Q -->|"pop() → Option&lt;Message&gt;"| C[消费者 Consumer]
    
    subgraph "Message 结构"
        M1[id: String]
        M2[content: String]
    end
    
    Q -.-> M1
    Q -.-> M2
```

### 核心特性

✅ **消息定义**: `Message` 结构体（id + content）  
✅ **队列抽象**: `MessagesQueue` trait 定义统一接口  
✅ **高效实现**: 使用 `VecDeque` 实现 O(1) 的入队/出队  
✅ **多态支持**: 通过 trait 支持不同的队列实现  

## 📖 核心概念映射

| RocketMQ 概念 | 本项目实现 | 说明 |
|--------------|-----------|------|
| Message | `Message` struct | 基础消息结构 |
| MessageQueue | `MessagesQueue` trait | 队列行为抽象 |
| Producer | `main()` 中 push 操作 | 消息生产者 |
| Consumer | `main()` 中 pop 操作 | 消息消费者 |
| FIFO 顺序 | `VecDeque` 保证 | 先进先出特性 |

## 🔍 代码架构说明

### 设计原则

1. **面向接口编程**: 通过 `MessagesQueue` trait 定义标准操作
2. **关注点分离**: 消息定义、队列逻辑、业务代码解耦
3. **类型安全**: 利用 Rust 所有权系统保证内存安全
4. **零成本抽象**: 泛型 + trait 不引入运行时开销

### 扩展性设计

项目采用**策略模式**，可以轻松添加新的队列实现：

```mermaid
classDiagram
    class MessagesQueue {
        <<trait>>
        +push(message: Message)
        +pop() Option~Message~
        +is_empty() bool
    }
    
    class SimpleMessagesQueue {
        -messages: VecDeque~Message~
        +new()
    }
    
    class BaseMessagesQueue {
        +messages: Vec~Message~
        +new()
    }
    
    MessagesQueue <|.. SimpleMessagesQueue : implements
    MessagesQueue <|.. BaseMessagesQueue : implements
```

## 📝 开发日志

### v0.1.0 (2026-05-19)
- ✅ 初始化项目结构
- ✅ 实现 `Message` 数据结构
- ✅ 定义 `MessagesQueue` trait 接口
- ✅ 完成 `SimpleMessagesQueue` 基于 VecDeque 的高效实现
- ✅ 完成 `BaseMessagesQueue` 基于 Vec 的基础实现
- ✅ 编写生产者-消费者示例代码

## 🎯 下一步计划

- [ ] 第二阶段：消息持久化（文件存储）
- [ ] 引入序列化/反序列化机制
- [ ] 实现消息刷盘策略
- [ ] 添加单元测试和集成测试

## 📄 License

MIT License

---

💡 **学习提示**: 建议按照文档顺序阅读，每个阶段都建立在前一阶段的基础上。详细的技术实现请查看各阶段的专项文档。
