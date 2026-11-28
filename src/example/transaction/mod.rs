#![forbid(unsafe_code)]

//! 事务消息演示 —— 对齐 `org.apache.rocketmq.example.transaction`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `TransactionProducer` | `transaction_producer::run` | `TransactionProducer.java:34`（`main`）、`:39`（线程工厂命名） |
//! | `TransactionListenerImpl` | `transaction_listener_impl::TransactionListenerImpl` | `TransactionListenerImpl.java:33`（`executeLocalTransaction`）、`:41`（`checkLocalTransaction`） |

pub mod transaction_listener_impl;
pub mod transaction_producer;
