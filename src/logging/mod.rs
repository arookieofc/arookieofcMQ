//! Wave D6 · `logging` 模块 —— Apache RocketMQ Java 4.9.2
//! `logging/`（tag `rocketmq-all-4.9.2`，12 文件）的 std-only Rust 1:1 复刻。
//!
//! # 文件 ↔ Java 对照（含 tag 行）
//!
//! | Rust | Java（`rocketmq-all-4.9.2`）|
//! |---|---|
//! | `internal_logger.rs` | `logging/InternalLogger.java` 全文（17-61）、`logging/InternalLoggerFactory.java` 全文（17-104） |
//! | `inner_logger_factory.rs` | `logging/InnerLoggerFactory.java` 全文（17-372，含 `InnerLogger`/`FormattingTuple`/`MessageFormatter` 嵌套类） |
//! | `slf4j_logger_factory.rs` | `logging/Slf4jLoggerFactory.java` 全文（17-133） |
//! | `level.rs` | `logging/inner/Level.java` 全文（17-148） |
//! | `logging_event.rs` | `logging/inner/LoggingEvent.java` 全文（17-116） |
//! | `layout.rs` | `logging/inner/Layout.java` 全文（17-40） |
//! | `appender.rs` | `logging/inner/Appender.java` 全文（17-234） |
//! | `logger.rs` | `logging/inner/Logger.java` 全文（17-467，含 `LoggerRepository`/`DefaultLoggerRepository`/`ProvisionNode`/`RootLogger`） |
//! | `sys_logger.rs` | `logging/inner/SysLogger.java` 全文（17-72） |
//! | `logging_builder.rs` | `logging/inner/LoggingBuilder.java` 全文（17-1005，含 `AppenderBuilder`/`AsyncAppender`/`WriterAppender`/`FileAppender`/`RollingFileAppender`/`DailyRollingFileAppender`/`ConsoleAppender`/`LayoutBuilder`/`SimpleLayout`/`DefaultLayout`） |
//!
//! # 全局偏离（OUR DEVIATIONS）
//!
//! 1. **slf4j 缺席**（std-only）：`Slf4jLoggerFactory` 为等效 shim——
//!    后端与 `inner` 共用 `Logger` 树，仅 `LOGGER_SLF4J` 注册名与默认优先级保留
//!   （`InternalLoggerFactory.java:54-72/88-94` 选择链逐字）。
//! 2. **时间戳时区**：`DefaultLayout` 的 `SimpleDateFormat("yyyy-MM-dd HH:mm:ss,SSS")`
//!    为本地时区；std 无本地时区 → UTC 手写 civil 算法（输出形状逐字，已注）。
//! 3. **`LINE_SEP`**（`Appender.java:29`，`System.getProperty("line.separator")`，
//!    随平台）→ 固定 `"\r\n"`（与 `DefaultLayout` 硬编码一致，确定性，已注）。
//! 4. **JVM 栈轨迹缺席**：`getThrowableStr` 的 `printStackTrace` 行 →
//!    调用方传入的已渲染文本（`ThrowableInfo`），按行切分（行内容逐字透传）。
//! 5. **`toString` 反射**（`BytesMessageImpl` 等处 `ToStringBuilder`）→ 手写字段拼接。
//! 6. **后台线程**：`AsyncAppender` 分发线程用 `Mutex/Condvar` 实现；
//!    `DailyRollingFileAppender` 日期模式支持 `yMdHmsS` 子集 + `''` 引用
//!   （`computeCheckPeriod` 粒度判定逐字；`Locale` 相关周首日取周一，已注）。
//! 7. **受检异常/反射** → `Result`/`io::Error`；`System.out/err` 重定向测试 →
//!    `set_writer` 可注入接收器（默认仍为标准输出/标准错误）。

pub mod appender;
pub mod inner_logger_factory;
pub mod internal_logger;
pub mod layout;
pub mod level;
pub mod logger;
pub mod logging_builder;
pub mod logging_event;
pub mod slf4j_logger_factory;
pub mod sys_logger;
