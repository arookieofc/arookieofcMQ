//! tools 包 —— 1:1 对齐 `org.apache.rocketmq.tools`（tag 42df791，75 文件）
//!
//! | Rust 模块            | Java 包                                              |
//! |----------------------|----------------------------------------------------|
//! | `admin`              | `tools.admin`（`MQAdminExt` / `DefaultMQAdminExt` / `DefaultMQAdminExtImpl` / `admin.api`） |
//! | `command`            | `tools.command`（`SubCommand` / `CommandUtil` / `MQAdminStartup` + 全子命令） |
//! | `monitor`            | `tools.monitor`（`MonitorService` + 事件/监听器/配置） |
//!
//! OUR DEVIATIONS（全包通用，见各模块内注）：
//! - 通道：Java 版经 `NettyRemotingClient.invokeSync` 做管理类请求；std-only 版无网络
//!   remoting，`DefaultMQAdminExtImpl` 为调用方驱动的内存实现（命名沿用 Java
//!   `cached_invoke` 语义：成功复用、失败摘除——此处退化为内存表直访，由调用方装配数据）。
//! - 无 `commons-cli`：手写 `command::CliArgs` 参数解析（逐命令记录选项映射）。
//! - 无调度执行器：`MonitorService` 由调用方驱动（`do_monitor_work` 单轮步进）。
//! - 无反射：`CommandRegistry` 为名称→构造器映射（调用方注册表）。
//! - 输出经 `&mut dyn Write` / 返回值，不直接写 stdout（`printHelp` 语义由
//!   `startup_help_text` 返回字符串承载）。

pub mod admin;
pub mod command;
pub mod monitor;

pub use admin::*;
pub use monitor::*;
