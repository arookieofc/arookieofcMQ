//! Wave D6 · `srvutil` 模块 —— Apache RocketMQ Java 4.9.2
//! `srvutil/`（tag `rocketmq-all-4.9.2`，3 文件）的 std-only Rust 1:1 复刻。
//!
//! # 文件 ↔ Java 对照（含 tag 行）
//!
//! | Rust | Java（`rocketmq-all-4.9.2`）|
//! |---|---|
//! | `server_util.rs` | `srvutil/.../ServerUtil.java` 全文（27-85） |
//! | `file_watch_service.rs` | `srvutil/.../FileWatchService.java` 全文（36-106） |
//! | `shutdown_hook_thread.rs` | `srvutil/.../ShutdownHookThread.java` 全文（22-69） |
//!
//! # 全局偏离（OUR DEVIATIONS）
//!
//! 1. **commons-cli 缺席**（std-only）：`Options/CommandLine/HelpFormatter` 由
//!    本模块最小 CLI 形态承担（`CliOptions/CliOption/ParsedLine`）；仅支持
//!    `--long value`、`--long=value`、`-x value` 形，足够覆盖 `h/n` 两选项。
//! 2. **`System.exit` 不移植**：`parse_cmd_line` 返回 [`ParseOutcome`]
//!   （`HelpRequested/Ok/Err`），退出与帮助打印由调用方执行——
//!    库函数内 `exit` 在 Rust 侧不可测，已注。
//! 3. **`ServiceThread` 基类不移植**：`FileWatchService` 自带
//!    `stopped: AtomicBool` + `JoinHandle`（`start/shutdown` 显式生命周期；
//!    Java `start()` 来自 `ServiceThread`，此处为 inherent 方法）。
//! 4. **MD5 手写**（RFC 1321，`md5_digest`）：`MessageDigest("MD5")` 无 std
//!    对应；输出经大写十六进制编码（`UtilAll.bytes2string` 的 `HEX_ARRAY`
//!    为 `0123456789ABCDEF`，见 `common/UtilAll.java:79-89`）。
//! 5. **`InternalLogger` 注入不移植**：`FileWatchService` 轮询错误与
//!    `ShutdownHookThread` 回调错误以返回值（`poll_once` 跳过语义保留；
//!    `ShutdownReport`）交调用方记录——见各文件包注记。
//! 6. **受检异常** → `Result<_, String/io::Error>`；`hasShutdown/shutdownTimes`
//!    语义逐字（含并发下 `run` 整体 `synchronized` → `Mutex` 整临界区）。

pub mod file_watch_service;
pub mod server_util;
pub mod shutdown_hook_thread;
