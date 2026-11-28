#![forbid(unsafe_code)]

//! 顺序消息演示 —— 对齐 `org.apache.rocketmq.example.ordermessage`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `Producer` | `producer::{run, OrderIdSelector}` | `Producer.java:33`（`main`） |
//! | `Consumer` | `consumer::run` | `Consumer.java:31`（`main`） |

pub mod consumer;
pub mod producer;
