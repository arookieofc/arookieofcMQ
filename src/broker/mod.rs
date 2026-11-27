//! broker 包 —— 1:1 对齐 `org.apache.rocketmq.broker`
//!
//! - `in_process` ↔ `BrokerController` 的进程内过渡形态：
//!   Java 版 BrokerController 装配 RemotingServer + Processor + MessageStore，
//!   Processor 把 SEND_MESSAGE / PULL_MESSAGE 请求转给 store。
//!   remoting 网络层落地之前，`InProcessBroker` 承担 Processor 的转接职责，
//!   保持 client → broker → store 的调用链形状与 Java 一致。

pub mod admin_processor;
pub mod broker2client;
pub mod check_service;
pub mod client_manager;
pub mod controller;
pub mod fast_failure;
pub mod hooks;
pub mod housekeeping;
pub mod in_process;
pub mod longpolling;
pub mod outer_api;
pub mod plugin;
pub mod processor;
pub mod query_processor;
pub mod slave_sync;
pub mod startup;

pub use broker2client::*;
pub use check_service::*;
pub use client_manager::*;
pub use fast_failure::{BrokerFastFailure, FastFailureQueues, FastFailureThresholds};
pub use housekeeping::ClientHousekeepingService;
pub use in_process::*;
pub use longpolling::{ManyPullRequest, MessageArrivingListener, NotifyMessageArrivingListener};
pub use outer_api::*;
pub use plugin::{build_plugin_chain, MessageStorePluginContext};
pub use processor::*;
pub use slave_sync::*;
