//! remoting 包 —— 1:1 对齐 `org.apache.rocketmq.remoting`
//!
//! | Rust 模块      | Java 类                              |
//! |---------------|--------------------------------------|
//! | `command`     | `RemotingCommand` / `CommandCode` / `RemotingCommandType` / `ResponseCode` / `LanguageCode` |
//! | `protocol`    | `RocketMQSerializable`（自定义二进制协议编解码） |
//!
//! RocketMQ 私有协议帧布局（Java `RocketMQSerializable#writeCustomHeader` +
//! RemotingCommand#encode 的 netty Header + body 两段式）：
//!
//! ```text
//! [4B 总长(含自身)] [4B 序列化类型+版本] [4B 请求码/响应码] [4B 语言码]
//! [4B 版本] [8B opaque(请求标识)] [4B flag] [若请求: 2B+自定义头字段串]
//! [body...]
//! ```

pub mod command;
pub mod net;
pub mod protocol;

pub use command::*;
pub use net::*;
pub use protocol::*;
