#![forbid(unsafe_code)]

//! 入门演示 —— 对齐 `org.apache.rocketmq.example.quickstart`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `Producer` | `producer::run` | `Producer.java:29`（`main`） |
//! | `Consumer` | `consumer::run` | `Consumer.java:33`（`main`） |

pub mod consumer;
pub mod producer;
