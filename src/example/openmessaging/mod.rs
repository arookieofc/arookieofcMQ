#![forbid(unsafe_code)]

//! OpenMessaging 演示 —— 对齐 `org.apache.rocketmq.example.openmessaging`
//! （`rocketmq-all-4.9.2`；本组 3 类全收录）。
//!
//! | Java 类 | Rust 位置 | Java 行 |
//! |---------|-----------|---------|
//! | `SimpleProducer` | `simple_producer::run` | `SimpleProducer.java:30`（`main`；`startup` `:36/:39`、同步 `:44`、异步 `:51-60`、`sendOneway` `:66`、`await/sleep` `:71-72`） |
//! | `SimplePullConsumer` | `simple_pull_consumer::run` | `SimplePullConsumer.java:28`（`main`；`attachQueue` `:50`、`startup` `:52`、`receive/ack` `:58/:62`） |
//! | `SimplePushConsumer` | `simple_push_consumer::run` | `SimplePushConsumer.java:27`（`main`；`createPushConsumer` `:31-32`、`attachQueue` `:45`、`ack` `:49`、`startup` `:53`） |

pub mod simple_producer;
pub mod simple_pull_consumer;
pub mod simple_push_consumer;
