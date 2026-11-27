//! client 包 —— 1:1 对齐 `org.apache.rocketmq.client`
//!
//! | Rust 模块          | Java 类                                  |
//! |-------------------|------------------------------------------|
//! | `producer`         | `DefaultMQProducer` / `SendResult` / `SendStatus` |
//! | `consumer`         | `DefaultMQPushConsumer` / `PullResult` / `PullStatus` |
//! | `client_manager`   | `MQClientInstance` / `MQClientAPIFactory` |
//! | `client_remoting`  | `ClientRemotingProcessor`（CHECK_TRANSACTION_STATE=39 回查入口） |
//! | `transaction`      | `TransactionMQProducer` / `TransactionListener` / `LocalTransactionState` |
//!
//! Java 版 Producer/Consumer 通过 RemotingCommand 与 Broker 网络交互；
//! 在 remoting 层落地之前，客户端先以**进程内直连 DefaultMessageStore**
//! 的方式对齐 API 形状（Java 里由 `MQClientAPIImpl` 屏蔽的存储调用，
//! 这里由 `InProcessBroker` 桥接），保证接口签名与调用语义先行稳定。

pub mod client_remoting;
pub mod consumer;
pub mod mq_client_api;
pub mod process_queue;
pub mod producer;
pub mod rebalance;
pub mod transaction;

pub use client_remoting::*;
pub use consumer::*;
pub use mq_client_api::*;
pub use process_queue::*;
pub use producer::*;
pub use rebalance::*;
pub use transaction::*;
