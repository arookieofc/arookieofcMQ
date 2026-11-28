#![forbid(unsafe_code)]

//! Wave logappender · Apache RocketMQ Java 4.9.2
//! `logappender/`（tag `rocketmq-all-4.9.2`，4 文件）的 std-only Rust 1:1 复刻。
//!
//! # 文件 ↔ Java 对照（含 tag 方法行）
//!
//! | Rust | Java（`rocketmq-all-4.9.2`）| Java 入口行 |
//! |---|---|---|
//! | `producer_instance.rs` | `logappender/src/main/java/org/apache/rocketmq/logappender/common/ProducerInstance.java` 全文 | 常量 `APPENDER_TYPE :33`、`LOG4J_APPENDER :35`、`LOG4J2_APPENDER :37`、`LOGBACK_APPENDER :39`、`DEFAULT_GROUP :41`；`getProducerInstance :47`、`genKey :51`、`getInstance :55`、`removeAndClose :77`、`closeAll :89` |
//! | `log4j_appender.rs` | `logappender/.../log4j/RocketmqLog4jAppender.java` 全文 | 空构造 `:59`、`activateOptions :62`、`append :77`、`checkEntryConditions :98`、`close :118`、`requiresLayout :136`、访问器 `getTopic :140`/`setTopic :144`/`getTag :148`/`setTag :152`/`isLocationInfo :161`/`setLocationInfo :170`/`getProducer :178`/`setNameServerAddress :182`/`setProducerGroup :186` |
//! | `log4j2_appender.rs` | `logappender/.../log4j2/RocketmqLog4j2Appender.java` 全文 | 构造 `:73`、`append :96`、`stop :120`、`newBuilder :141`、`Builder :148-226`（`build :221`，`name` 必填 `:152`、`topic` 必填 `:174`） |
//! | `logback_appender.rs` | `logappender/.../logback/RocketmqLogbackAppender.java` 全文 | `append :67`、`start :86`、`stop :111`、`checkEntryConditions :130`、访问器 `getLayout :145`/`setLayout :152`/`getTag :156`/`setTag :160`/`getTopic :164`/`setTopic :168`/`setNameServerAddress :172`/`setProducerGroup :176` |
//!
//! # OUR DEVIATIONS（全组统一）
//!
//! 1. **三框架 API → 统一 [`LoggingAppender`] trait 投影**：log4j
//!    `AppenderSkeleton.append(LoggingEvent)`（`:77`）、log4j2
//!    `AbstractAppender.append(LogEvent)`（`:96`）、logback
//!    `AppenderBase.append(ILoggingEvent)`（`:67`）的框架事件类型坍缩为
//!    [`LoggingEvent`](crate::logging::logging_event::LoggingEvent)（in-tree
//!    `logging/inner` 面），统一入口为 `LoggingAppender::append(&LoggingEvent)`。
//!    阈值/filter/closed-started 前置门（`AppenderSkeleton` 阈值、log4j2 `Filter`、
//!    logback 过滤链 + `isStarted`）收敛为各结构体的 `threshold: Option<Level>`
//!   （`None` = 未设，全过）+ `filter: Option<EventFilter>`（`None` = 全收）+
//!    `closed/started` 门（log4j2 除外：Java `append :96-99` 仅 `producer` 门，
//!    `stop :120-135` 不置空字段，停后仍投递——见 `log4j2_appender.rs` 注记），
//!    `append` 内统一先行（框架无，调用方直调）。
//!    `LogLog` / log4j2 `ErrorHandler` / logback `addError(ErrorStatus)` 统一收敛为
//!    `SysLogger` + `last_error` 可观测记录；`errorHandler` 发射点上移至调用方
//!    （借用形状，逐门恰一次，行为等价）。log4j2 `SerializedLayout`
//!    缺省（`Builder.java:177`）→ 私有 `SerializedLayout` 等价值（稳定结构化
//!    文本字节；Java 为 Java 序列化字节，字节不等）；logback `pst`
//!   （`LoggingEventPreSerializationTransformer`，`:61`）略（只走 `layout` 文本）；
//!    log4j2 `ignoreExceptions` 存而无抛（Rust 无异常通道，只记错）；
//!    `locationInfo`（log4j `:80-82`）为 no-op（`LoggingEvent` 构造期已快照
//!    `thread_name`，语义等价）；`getBytes()`/`new String` 取平台缺省字符集
//!    （log4j `:84/:92`；logback `doLayout` 后 `getBytes()` 同理）→ 本树恒 UTF-8
//!    （`into_bytes`/`from_utf8_lossy`），非 UTF-8 平台字节不等（故意不仿平台字符集）。
//! 2. **namesrv 地址 → `&Arc<InProcessBroker>` 显式入参**：Java
//!    `getInstance(nameServerAddress, group)`（`ProducerInstance.java:55`）经
//!    `setNamesrvAddr` 做远端寻址；本树 remoting 未落地，`activate_options` /
//!    `start` / `build` / `get_instance` 一律改收 `broker: &Arc<InProcessBroker>`
//!    进程内直写（见 `broker::in_process`），`name_server_address` 字符串仅留作
//!    单例 key 分量（`genKey :51-53` 同形；Java `null` 拼出 `"null"` → 此处归一为空串）。
//! 3. **后台发送线程 → 调用方驱动 flush**：Java `sendOneway`（三 `append`
//!    `:88/:105/:77`，"do not wait for the ack"）的异步回包在进程内形态为
//!    同步落盘 + `dispatch_commit_log`（`in_process.rs`），无后台线程、无定时器；
//!    `close/stop` 同步 `removeAndClose`（Java `:118-134/:120-136/:111-128` 同形）。
//!    log4j2 `stop(timeout, TimeUnit)` 的超时参数删除（无可等待之物，恒同步完成）。
//!
//! 其余逐字：`StringUtils.isBlank` → `trim().is_empty()`；`ConcurrentHashMap` →
//! `Mutex<HashMap>`（`putIfAbsent` 竞态在锁内检查-插入原子化，Winner 启动语义等价）；
//! `new Message(topic, tag, data)` 的 `tag == null` → `Option<&str>::None`
//!（`TAGS` 属性缺席）；`checkEntryConditions` 仅 logback 不查 `tag`
//!（`:130-142`，逐字保留不对称）；`close` 的 `synchronized` → `&mut self` 独占。

use crate::logging::logging_event::LoggingEvent;

/// Java log4j2 `Filter` / logback 过滤链的 std-only 投影：返回 `true` = 接受并发送。
pub type EventFilter = Box<dyn Fn(&LoggingEvent) -> bool + Send>;

/// 三框架 `append` 回调的统一入口（OUR DEVIATIONS #1）。
pub trait LoggingAppender: Send {
    /// Java: log4j `append(LoggingEvent)`（`:77`）/ log4j2 `append(LogEvent)`（`:96`）
    /// / logback `append(ILoggingEvent)`（`:67`）。
    fn append(&mut self, event: &LoggingEvent);

    /// Java: log4j `checkEntryConditions`（`:98`）/ logback 同名（`:130`）；
    /// log4j2 以 `Builder` 必填（`name`/`topic` `@Required`）表达，此处为同值判定。
    /// 纯判定（发射点在调用方——见包注记）。
    fn check_entry_conditions(&self) -> bool;

    /// Java `errorHandler` / `addError` / `ErrorStatus` 的可观测投影：最近一次
    /// 装配/发送失败的渲染文本；无失败 → `None`。
    fn last_error(&self) -> Option<&str>;

    /// 附着生产者就绪（Java `producer != null` 门 / logback `isStarted` 投影）。
    fn is_ready(&self) -> bool;
}

pub mod log4j2_appender;
pub mod log4j_appender;
pub mod logback_appender;
pub mod producer_instance;
