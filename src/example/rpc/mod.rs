#![forbid(unsafe_code)]

//! RPC 请求-应答演示 —— 对齐 `org.apache.rocketmq.example.rpc`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `RequestProducer` | `request_producer::run` | `RequestProducer.java:26`（`main`） |
//! | `ResponseConsumer` | `response_consumer::{run, create_reply_message}` | `ResponseConsumer.java:36`（`main`）、`:54`（`consumeMessage`） |
//! | `AsyncRequestProducer` | `async_request_producer::run` | `AsyncRequestProducer.java:31`（`main`）、`:47/:53`（`onSuccess/onException`） |

pub mod async_request_producer;
pub mod request_producer;
pub mod response_consumer;
