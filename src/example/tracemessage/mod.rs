#![forbid(unsafe_code)]

//! 消息轨迹演示 —— 对齐 `org.apache.rocketmq.example.tracemessage`
//! （`rocketmq-all-4.9.2`；本组 5 类全收录）。
//!
//! | Java 类 | Rust 位置 | Java 行 |
//! |---------|-----------|---------|
//! | `TraceProducer` | `trace_producer::run` | `TraceProducer.java:27`（`main`；`new(group,true)` `:29`、`send` `:39`） |
//! | `TracePushConsumer` | `trace_push_consumer::run` | `TracePushConsumer.java:30`（`main`；`new(group,true)` `:32`、订阅 `:33`、`setConsumeTimestamp` `:36`） |
//! | `OpenTracingProducer` | `open_tracing_producer::{run, RecordingSendHook}` | `OpenTracingProducer.java:32`（`main`；`initTracer` `:34`、hook 注册 `:37`、单发 `:41-45`、`initTracer` `:55`） |
//! | `OpenTracingPushConsumer` | `open_tracing_push_consumer::{run, RecordingConsumeHook}` | `OpenTracingPushConsumer.java:36`（`main`；`initTracer` `:37`、hook 注册 `:40`、订阅 `:42`、脏时间戳 `:45`、`initTracer` `:58`） |
//! | `OpenTracingTransactionProducer` | `open_tracing_transaction_producer::{run, RecordingSendHook, RecordingEndHook, CommitListener}` | `OpenTracingTransactionProducer.java:38`（`main`；双 hook `:42-43`、恒 COMMIT `:48/:53`、事务发送 `:61`、`initTracer` `:73`） |

pub mod open_tracing_producer;
pub mod open_tracing_push_consumer;
pub mod open_tracing_transaction_producer;
pub mod trace_producer;
pub mod trace_push_consumer;
