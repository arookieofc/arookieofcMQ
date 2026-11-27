//! namesrv 包 —— 1:1 对齐 `org.apache.rocketmq.namesrv`
//!
//! | Rust 模块   | Java 类                                      |
//! |------------|----------------------------------------------|
//! | `route`    | `RouteInfoManager` / `QueueData` / `BrokerData` / `TopicRouteData` / `BrokerLiveInfo` |
//!
//! Java 版 NamesrvStartup 起 NettyRemotingServer 处理 REGISTER_BROKER /
//! GET_ROUTEINFO_BY_TOPIC 等请求；网络接入复用 `crate::remoting::net::RemotingServer`。

pub mod kvconfig;
pub mod processor;
pub mod route;

pub use kvconfig::*;
pub use processor::*;
pub use route::*;
