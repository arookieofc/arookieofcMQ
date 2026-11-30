//! common 包 —— 对齐 RocketMQ 的 `org.apache.rocketmq.common`
//!
//! 与 Java 版的对应关系：
//! - `Message`           ↔ `org.apache.rocketmq.common.message.Message`
//! - `MessageExt`        ↔ `org.apache.rocketmq.common.message.MessageExt`
//! - `MessageExtBrokerInner` ↔ `org.apache.rocketmq.store.MessageExtBrokerInner`
//! - `MessageDecoder`    ↔ `org.apache.rocketmq.common.message.MessageDecoder`
//! - `DataVersion`       ↔ `org.apache.rocketmq.common.DataVersion`

pub mod channel_util;
pub mod correlation_id;
pub mod data_version;
pub mod executor;
pub mod filter;
pub mod filter_context;
pub mod group_list;
pub mod heartbeat_data;
pub mod http_tiny;
pub mod io_tiny;
pub mod message;
pub mod mix_all;
pub mod mq_protos_helper;
pub mod name_server_address;
pub mod perm_name;
pub mod protocol_header;
pub mod rollback_stats;
pub mod round_queue;
pub mod stats;
pub mod sys_flag;
pub mod thread_utils;
pub mod top_addressing;
pub mod topic_validator;
pub mod zip;

pub use data_version::DataVersion;
pub use executor::CallerRunsThreadPool;
pub use heartbeat_data::*;
pub use message::*;
pub use mix_all::*;
pub use perm_name::*;
pub use topic_validator::*;
