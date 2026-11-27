//! common 包 —— 对齐 RocketMQ 的 `org.apache.rocketmq.common`
//!
//! 与 Java 版的对应关系：
//! - `Message`           ↔ `org.apache.rocketmq.common.message.Message`
//! - `MessageExt`        ↔ `org.apache.rocketmq.common.message.MessageExt`
//! - `MessageExtBrokerInner` ↔ `org.apache.rocketmq.store.MessageExtBrokerInner`
//! - `MessageDecoder`    ↔ `org.apache.rocketmq.common.message.MessageDecoder`
//! - `DataVersion`       ↔ `org.apache.rocketmq.common.DataVersion`

pub mod data_version;
pub mod executor;
pub mod filter;
pub mod heartbeat_data;
pub mod message;
pub mod mix_all;
pub mod perm_name;
pub mod protocol_header;
pub mod topic_validator;
pub mod zip;

pub use data_version::DataVersion;
pub use executor::CallerRunsThreadPool;
pub use heartbeat_data::*;
pub use message::*;
pub use mix_all::*;
pub use perm_name::*;
pub use topic_validator::*;
