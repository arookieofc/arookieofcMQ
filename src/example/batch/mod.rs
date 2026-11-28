#![forbid(unsafe_code)]

//! 批量发送演示 —— 对齐 `org.apache.rocketmq.example.batch`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `SimpleBatchProducer` | `simple_batch_producer::run` | `SimpleBatchProducer.java:27`（`main`） |
//! | `SplitBatchProducer` | `split_batch_producer::run` | `SplitBatchProducer.java:29`（`main`） |
//! | `ListSplitter` | `split_batch_producer::ListSplitter` | `SplitBatchProducer.java:51-95` |

pub mod simple_batch_producer;
pub mod split_batch_producer;
