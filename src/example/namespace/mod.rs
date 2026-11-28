#![forbid(unsafe_code)]

//! 命名空间演示 —— 对齐 `org.apache.rocketmq.example.namespace`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `ProducerWithNamespace` | `producer::run` | `ProducerWithNamespace.java:24`（`main`；命名空间构造 `:26`） |
//! | `PullConsumerWithNamespace` | `pull_consumer::run` | `PullConsumerWithNamespace.java:30`（`main`；拉取循环 `:36-63`） |
//! | `PushConsumerWithNamespace` | `push_consumer::run` | `PushConsumerWithNamespace.java:24`（`main`；监听器 `:28-32`） |

pub mod producer;
pub mod pull_consumer;
pub mod push_consumer;
