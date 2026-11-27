//! remoting 包 —— 1:1 对齐 `org.apache.rocketmq.remoting`
//!
//! | Rust 模块      | Java 类                              |
//! |---------------|--------------------------------------|
//! | `command`     | `RemotingCommand` / `CommandCode` / `RemotingCommandType` / `ResponseCode` / `LanguageCode` |
//! | `protocol`    | `RocketMQSerializable`（自定义二进制协议编解码）+ `RemotingSerializable#decode`（JSON 头解码） |
//! | `net`         | `NettyRemotingServer` / `NettyRemotingClient`（processRequestCommand 等） |
//! | `request_task` | `NettyRequestProcessor` / `AsyncNettyRequestProcessor` / `RequestTask` |
//!
//! RocketMQ 私有协议帧布局（Java `RemotingCommand#encode` 组帧 +
//! `headerEncode` 按 serializeTypeCurrentRPC 二选一：默认 JSON 头
//!（`RemotingSerializable#encode`，fastjson 文本，见 `json_header_encode`；
//! Java serializeTypeConfigInThisServer 默认即 JSON）；
//! ROCKETMQ 分支为 `RocketMQSerializable#rocketMQProtocolEncode` 二进制头）：
//!
//! ```text
//! [4B 总长 = 4 + headerLen + bodyLen（不含本字段自身，整帧 = 总长 + 4）]
//! [4B markProtocolType: serializeType(1B) + headerLen(3B 大端低 24 位)]
//! [headerLen B header: int16 code / 1B language / int16 version /
//!  int32 opaque / int32 flag / int32 remarkLen + remark /
//!  int32 extLen + 连接块 [int16 keyLen][key][int32 valLen][val]...]
//! [bodyLen B body]
//! ```
//! 详见 protocol.rs 的布局图与逐函数 Java 对照。

pub mod command;
pub mod net;
pub mod protocol;
pub mod request_task;

pub use command::*;
pub use net::*;
pub use protocol::*;
pub use request_task::{AsyncNettyRequestProcessor, NettyRequestProcessor, RequestTask};
