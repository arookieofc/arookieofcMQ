#![forbid(unsafe_code)]

//! 广播消费演示 —— 对齐 `org.apache.rocketmq.example.broadcast`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `PushConsumer` | `push_consumer::run` | `PushConsumer.java:31`（`main`） |

pub mod push_consumer;
