#![forbid(unsafe_code)]

//! 运维压测演示 —— 对齐 `org.apache.rocketmq.example.operation`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `Producer` | `producer::{run, ProducerOptions, parse_args}` | `Producer.java:33`（`main`；`buildCommandline` `:66`） |
//! | `Consumer` | `consumer::{run, ConsumerOptions, parse_args}` | `Consumer.java:36`（`main`；`consumeMessage` `:53-63`；`buildCommandline` `:72`） |

pub mod consumer;
pub mod producer;
