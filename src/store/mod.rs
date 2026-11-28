//! store 包 —— 1:1 对齐 `org.apache.rocketmq.store`
//!
//! | Rust 模块            | Java 类                          |
//! |---------------------|----------------------------------|
//! | `mapped_file`        | `MappedFile` / `AppendMessageResult` / `AppendMessageStatus` |
//! | `mapped_file_queue`  | `MappedFileQueue`                |
//! | `commit_log`         | `CommitLog` / `PutMessageResult` / `MessageStoreConfig` |
//! | `schedule`           | `ScheduleMessageService`（延迟消息） |
//! | `message_filter`     | `DefaultMessageFilter`（TAG 订阅初筛） |
//! | `stats`              | `StoreStatsService`（put/get 计数 + 采样 TPS，调用方驱动） |
//! | `broker_stats`       | `BrokerStatsManager` / `BrokerStats`（broker 维度统计 + 商业计费） |
//!
//! Java 版 `MappedFile` 基于 mmap（MappedByteBuffer）；Rust 标准库不直接暴露
//! mmap，此实现用 `File` 位置读写模拟同一语义（顺序写 + OS 页缓存 + flush 落盘），
//! API 与 Java 版保持一一对应，后续可无缝替换为 `memmap2`。

pub mod broker_stats;
pub mod commit_log;
pub mod consume_queue;
pub mod default_message_store;
pub mod ha;
pub mod index_file;
pub mod mapped_file;
pub mod mapped_file_queue;
pub mod message_filter;
pub mod schedule;
pub mod stats;
pub mod transaction;

pub use commit_log::*;
pub use consume_queue::*;
pub use default_message_store::*;
pub use mapped_file::*;
pub use mapped_file_queue::*;
pub use message_filter::DefaultMessageFilter;
pub use schedule::*;
pub use broker_stats::{BrokerStats, BrokerStatsManager, StatsType};
pub use stats::{CallSnapshot, StoreStatsService};
