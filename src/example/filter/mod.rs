#![forbid(unsafe_code)]

//! 过滤演示 —— 对齐 `org.apache.rocketmq.example.filter`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `TagFilterProducer` | `tag_producer::run` | `TagFilterProducer.java:26`（`main`） |
//! | `TagFilterConsumer` | `tag_consumer::run` | `TagFilterConsumer.java:30`（`main`；订阅 `:34`） |
//! | `SqlFilterProducer` | `sql_producer::run` | `SqlFilterProducer.java:27`（`main`；`putUserProperty` `:40`） |
//! | `SqlFilterConsumer` | `sql_consumer::run` | `SqlFilterConsumer.java:30`（`main`；`bySql` 订阅 `:35-37`） |

pub mod sql_consumer;
pub mod sql_producer;
pub mod tag_consumer;
pub mod tag_producer;
