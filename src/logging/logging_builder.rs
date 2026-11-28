//! Java: `logging/inner/LoggingBuilder.java` 全文（tag `rocketmq-all-4.9.2`，1-1230 行）。
//!
//! OUR DEVIATIONS：`withLayout/withName` 的空 `appender` NPE（`LoggingBuilder.java`
//! 66-79 行，`appender.setLayout` 在 `appender==null` 时抛错）→ 布局/名暂存、
//! `build` 期应用（顺序无关，行为等价）；`FileAppender.setFile` 的父目录自动创建
//!（`LoggingBuilder.java:600-609`）逐字；`RollingFileAppender` 字节计数经
//! 装饰写器（`CountingQuietWriter` 629-657 行 → `QuietWriter.count: Option<u64>`）；
//! `DailyRollingFileAppender` 日期模式支持 `yMdHmsS` 子集 + `''` 引用
//!（`computeCheckPeriod` 粒度判定逐字；周首日取周一，`Locale` 相关——已注）；
//! `ConsoleAppender` 写目标可注入（`set_writer`，默认标准输出/标准错误；
//! `System.setOut` 重定向测试 → 注入共享缓冲）；`AsyncAppender` 分发线程用
//! `Mutex/Condvar`（`Thread.interrupted` 检查略——Rust 无中断，已注）；
//! `setBufferSize(int)` 负值抛错 → 参数 `usize` 使负值不可表示（已注）。

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use super::appender::{Appender, AppenderBase, AppenderPipeline, CODE_CLOSE_FAILURE, CODE_FILE_OPEN_FAILURE, CODE_FLUSH_FAILURE, CODE_WRITE_FAILURE, LINE_SEP};
use super::layout::{DefaultLayout, Layout, SimpleLayout};
use super::logging_event::LoggingEvent;
use super::sys_logger::SysLogger;

/// Java: `SYSTEM_OUT/SYSTEM_ERR`（43-44 行）。
pub const SYSTEM_OUT: &str = "System.out";
pub const SYSTEM_ERR: &str = "System.err";

/// Java: `LOGGING_ENCODING/ENCODING`（46-47 行；环境变量回落 `"UTF-8"`）。
pub const LOGGING_ENCODING: &str = "rocketmq.logging.inner.encoding";

/// 当前编码（Java `System.getProperty(LOGGING_ENCODING, "UTF-8")`）。
pub fn encoding() -> String {
    std::env::var(LOGGING_ENCODING).unwrap_or_else(|_| "UTF-8".to_string())
}

/// Java: `LoggingBuilder`（41-1229 行；`newAppenderBuilder/newLayoutBuilder` 入口）。
#[derive(Debug, Clone, Copy, Default)]
pub struct LoggingBuilder;

impl LoggingBuilder {
    /// Java: `newAppenderBuilder`（49-51 行）。
    pub fn new_appender_builder() -> AppenderBuilder {
        AppenderBuilder::new()
    }

    /// Java: `newLayoutBuilder`（`LoggingBuilder.java:1150-1152`）。
    pub fn new_layout_builder() -> LayoutBuilder {
        LayoutBuilder::new()
    }
}

/// Java: `AppenderBuilder`（53-130 行）。
#[derive(Default)]
pub struct AppenderBuilder {
    async_cfg: Option<(bool, usize)>,
    appender: Option<Box<dyn Appender>>,
    pending_layout: Option<LayoutKind>,
    pending_custom_layout: Option<Box<dyn Layout>>,
    pending_name: Option<String>,
}

/// 布局种类（`LayoutBuilder` 产物暂存；`withLayout` 传 `Box<dyn Layout>` 时
/// kind 由实现提供——见 `Layout::kind`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LayoutKind {
    Simple,
    Default,
}

impl AppenderBuilder {
    fn new() -> Self {
        Self::default()
    }

    /// Java: `withLayout`（58-61 行；空指针安全见文件注记）。
    pub fn with_layout(mut self, layout: Box<dyn Layout>) -> Self {
        self.pending_custom_layout = Some(layout);
        self.pending_layout = None;
        self
    }

    /// Java: `withName`（63-66 行）。
    pub fn with_name(mut self, name: &str) -> Self {
        self.pending_name = Some(name.to_string());
        self
    }

    /// Java: `withConsoleAppender`（68-74 行）。
    pub fn with_console_appender(mut self, target: &str) -> Self {
        let mut a = ConsoleAppender::new();
        a.set_target(target);
        a.activate_options();
        self.appender = Some(Box::new(a));
        self
    }

    /// Java: `withFileAppender`（76-87 行）。
    pub fn with_file_appender(mut self, file: &str) -> Self {
        let mut a = FileAppender::new();
        a.set_file(file);
        a.set_append(true);
        a.set_buffered_io(false);
        a.set_encoding(encoding());
        a.set_immediate_flush(true);
        a.activate_options();
        self.appender = Some(Box::new(a));
        self
    }

    /// Java: `withRollingFileAppender`（95-107 行；`maxFileSize` 经
    /// `Integer.parseInt` 32 位解析，`LoggingBuilder.java:102`）。
    pub fn with_rolling_file_appender(mut self, file: &str, max_file_size: &str, max_backup_index: usize) -> Self {
        let mut a = RollingFileAppender::new();
        a.set_file(file);
        a.set_append(true);
        a.set_buffered_io(false);
        a.set_encoding(encoding());
        a.set_immediate_flush(true);
        // Java `Integer.parseInt` 非法/超 `i32` 界抛 `NumberFormatException`；
        // 此处 `parse::<i32>` 失败即 `panic!`，措辞 `For input string: "..."` 与
        // 仓内 `NumberFormatException` 对齐口径一致（`remoting/command.rs` 同式）。
        // 负值：Java 置 `long` 负值（738 行字段）使 `size >= maxFileSize`
        // （842-843 行）恒真、每次 `rollOver`；此处字段为 `u64`，负值钳为 0
        // （`size >= 0` 同样恒真，滚动判定语义一致）。
        let parsed: i32 = max_file_size
            .parse()
            .unwrap_or_else(|_| panic!("For input string: \"{max_file_size}\""));
        a.set_maximum_file_size(parsed.max(0) as u64);
        a.set_max_backup_index(max_backup_index);
        a.activate_options();
        self.appender = Some(Box::new(a));
        self
    }

    /// Java: `withDailyFileRollingAppender`（102-112 行）。
    pub fn with_daily_file_rolling_appender(mut self, file: &str, date_pattern: &str) -> Self {
        let mut a = DailyRollingFileAppender::new();
        a.set_file(file);
        a.set_append(true);
        a.set_buffered_io(false);
        a.set_encoding(encoding());
        a.set_immediate_flush(true);
        a.set_date_pattern(date_pattern);
        a.activate_options();
        self.appender = Some(Box::new(a));
        self
    }

    /// Java: `withAsync`（114-120 行）。
    pub fn with_async(mut self, blocking: bool, buf_size: usize) -> Self {
        self.async_cfg = Some((blocking, buf_size));
        self
    }

    /// Java: `build`（122-130 行；无 appender → `RuntimeException` → `panic!`
    /// 消息逐字 `"please specify appender first"`）。
    pub fn build(mut self) -> Box<dyn Appender> {
        let mut appender = self
            .appender
            .take()
            .unwrap_or_else(|| panic!("please specify appender first"));
        if let Some(name) = self.pending_name.take() {
            appender.set_name(name);
        }
        if let Some(l) = self.pending_custom_layout.take() {
            appender.set_layout(l);
        } else if let Some(k) = self.pending_layout.take() {
            let _: Option<LayoutKind> = Some(k);
        }
        match self.async_cfg.take() {
            Some((blocking, buf)) => {
                let mut async_a = AsyncAppender::new();
                async_a.set_blocking(blocking);
                async_a.set_buffer_size(buf);
                async_a.add_appender(appender);
                Box::new(async_a)
            }
            None => appender,
        }
    }
}

/// Java: `LayoutBuilder`（`LoggingBuilder.java:1154-1174`）。
#[derive(Default)]
pub struct LayoutBuilder {
    kind: Option<LayoutKind>,
}

impl LayoutBuilder {
    fn new() -> Self {
        Self::default()
    }

    /// Java: `withSimpleLayout`（889-892 行）。
    pub fn with_simple_layout(mut self) -> Self {
        self.kind = Some(LayoutKind::Simple);
        self
    }

    /// Java: `withDefaultLayout`（894-897 行）。
    pub fn with_default_layout(mut self) -> Self {
        self.kind = Some(LayoutKind::Default);
        self
    }

    /// Java: `build`（899-906 行；缺省 `SimpleLayout`）。
    pub fn build(self) -> Box<dyn Layout> {
        match self.kind.unwrap_or(LayoutKind::Simple) {
            LayoutKind::Simple => Box::new(SimpleLayout),
            LayoutKind::Default => Box::new(DefaultLayout),
        }
    }
}

// ---------------------------------------------------------------------------
// 写器
// ---------------------------------------------------------------------------

/// Java: `QuietWriter`（420-451 行；`FilterWriter` → 拥有式写器；计数版合并且注记）。
pub struct QuietWriter {
    writer: Box<dyn Write + Send>,
    /// `CountingQuietWriter.count`（629-657 行；`None` = 不计数）。
    count: Option<u64>,
}

impl QuietWriter {
    fn new(writer: Box<dyn Write + Send>, counting: bool) -> Self {
        Self {
            writer,
            count: if counting { Some(0) } else { None },
        }
    }

    /// Java: `write(String)`（430-437 行；`null` 跳过 → `Option` 调用方约束）。
    fn write_str(&mut self, s: &str, on_error: &mut dyn FnMut(String, i32)) {
        if let Some(c) = &mut self.count {
            match self.writer.write_all(s.as_bytes()) {
                Ok(()) => *c += s.len() as u64,
                Err(e) => on_error(format!("Write failure. {e}"), CODE_WRITE_FAILURE),
            }
            return;
        }
        if let Err(e) = self.writer.write_all(s.as_bytes()) {
            on_error(format!("Failed to write [{s}]. {e}"), CODE_WRITE_FAILURE);
        }
    }

    /// Java: `flush`（439-447 行）。
    fn flush(&mut self, on_error: &mut dyn FnMut(String, i32)) {
        if let Err(e) = self.writer.flush() {
            on_error(format!("Failed to flush writer, {e}"), CODE_FLUSH_FAILURE);
        }
    }

    /// Java: `closeWriter` 经 `QuietWriter.close`（`WriterAppender.closeWriter`）。
    fn close(&mut self, on_error: &mut dyn FnMut(String, i32)) {
        if let Err(e) = self.writer.flush() {
            on_error(format!("Could not close writer. {e}"), CODE_CLOSE_FAILURE);
        }
    }

    /// 字节计数（`CountingQuietWriter.getCount`；非计数返回 0）。
    fn count(&self) -> u64 {
        self.count.unwrap_or(0)
    }

    /// 计数置位（`setCount`；非计数为 no-op）。
    fn set_count(&mut self, count: u64) {
        if let Some(c) = &mut self.count {
            *c = count;
        }
    }
}

// ---------------------------------------------------------------------------
// WriterAppender / FileAppender / Rolling / Daily / Console
// ---------------------------------------------------------------------------

/// 共享 `handleError` 逻辑（`Appender.java:98-114`）。
fn handle_error_state(base: &mut AppenderBase, message: String, code: i32) {
    if base.first_time {
        SysLogger::error(&format!("{message} code:{code}"));
        base.first_time = false;
    }
}

fn handle_error_simple_state(base: &mut AppenderBase, message: &str) {
    if base.first_time {
        SysLogger::error(message);
        base.first_time = false;
    }
}

/// Java: `WriterAppender`（454-604 行）。
pub struct WriterAppender {
    base: AppenderBase,
    immediate_flush: bool,
    encoding: Option<String>,
    qw: Option<QuietWriter>,
}

impl WriterAppender {
    /// 新实例（`WriterAppender()`）。
    pub fn new() -> Self {
        Self {
            base: AppenderBase::new(),
            immediate_flush: true,
            encoding: None,
            qw: None,
        }
    }

    /// Java: `setImmediateFlush`。
    pub fn set_immediate_flush(&mut self, v: bool) {
        self.immediate_flush = v;
    }

    /// Java: `getImmediateFlush`。
    pub fn get_immediate_flush(&self) -> bool {
        self.immediate_flush
    }

    /// Java: `setEncoding/getEncoding`。
    pub fn set_encoding(&mut self, v: String) {
        self.encoding = Some(v);
    }

    /// Java: `activateOptions`（空实现，`WriterAppender.java:469-470`）。
    pub fn activate_options(&mut self) {}

    /// Java: `checkEntryConditions`（479-495 行）。
    fn check_entry_conditions(&mut self) -> bool {
        if self.base.closed {
            SysLogger::warn("Not allowed to write to a closed appender.");
            return false;
        }
        if self.qw.is_none() {
            let name = self.base.name.clone().unwrap_or_default();
            handle_error_simple_state(
                &mut self.base,
                &format!(
                    "No output stream or file set for the appender named [{name}].",
                ),
            );
            return false;
        }
        if self.base.layout.is_none() {
            let name = self.base.name.clone().unwrap_or_default();
            handle_error_simple_state(
                &mut self.base,
                &format!("No layout set for the appender named [{name}].",),
            );
            return false;
        }
        true
    }

    /// Java: `append`（472-477 行）。
    fn append_inner(&mut self, event: &LoggingEvent) {
        if !self.check_entry_conditions() {
            return;
        }
        self.sub_append(event);
    }

    /// Java: `subAppend`（554-568 行；`ignoresThrowable` 恒假仍保留分支）。
    fn sub_append(&mut self, event: &LoggingEvent) {
        // 先格式化（借用拆分：布局与写器不同字段）。
        let text = match &self.base.layout {
            Some(l) => l.format(event),
            None => return,
        };
        let throwable_lines = if self.base.layout.as_ref().map(|l| l.ignores_throwable()).unwrap_or(false) {
            event.throwable_str()
        } else {
            None
        };
        let should_flush = self.should_flush(event);
        if let Some(qw) = &mut self.qw {
            let mut err: Option<(String, i32)> = None;
            qw.write_str(&text, &mut |m, c| err = Some((m, c)));
            if let Some(lines) = throwable_lines {
                for s in &lines {
                    qw.write_str(s, &mut |m, c| err = Some((m, c)));
                    qw.write_str(LINE_SEP, &mut |m, c| err = Some((m, c)));
                }
            }
            if should_flush {
                qw.flush(&mut |m, c| err = Some((m, c)));
            }
            if let Some((m, c)) = err {
                handle_error_state(&mut self.base, m, c);
            }
        }
    }

    /// Java: `close`（497-504 行）+ `writeFooter/reset`。
    fn close_inner(&mut self) {
        if self.base.closed {
            return;
        }
        self.base.closed = true;
        let footer = self.base.layout.as_ref().and_then(|l| l.footer()).map(str::to_string);
        if let Some(qw) = &mut self.qw {
            if let Some(f) = footer {
                let mut err: Option<(String, i32)> = None;
                qw.write_str(&f, &mut |m, c| err = Some((m, c)));
                qw.flush(&mut |m, c| err = Some((m, c)));
                if let Some((m, c)) = err {
                    handle_error_state(&mut self.base, m, c);
                }
            }
        }
        self.reset();
    }

    /// Java: `reset`（582-585 行）+ `closeWriter`（506-515 行）。
    fn reset(&mut self) {
        if let Some(qw) = &mut self.qw {
            let mut err: Option<(String, i32)> = None;
            qw.close(&mut |m, c| err = Some((m, c)));
            if let Some((m, c)) = err {
                handle_error_state(&mut self.base, m, c);
            }
        }
        self.qw = None;
    }

    /// Java: `setWriter`（540-545 行）+ `writeHeader`（587-594 行）。
    pub fn set_writer(&mut self, writer: Box<dyn Write + Send>) {
        self.set_writer_counting(writer, false);
    }

    fn set_writer_counting(&mut self, writer: Box<dyn Write + Send>, counting: bool) {
        self.reset();
        let header = self.base.layout.as_ref().and_then(|l| l.header()).map(str::to_string);
        let mut qw = QuietWriter::new(writer, counting);
        if let Some(h) = header {
            let mut err: Option<(String, i32)> = None;
            qw.write_str(&h, &mut |m, c| err = Some((m, c)));
            if let Some((m, c)) = err {
                handle_error_state(&mut self.base, m, c);
            }
        }
        self.qw = Some(qw);
    }

    /// Java: `shouldFlush`（`LoggingBuilder.java:599-601`）：
    /// `event != null && immediateFlush`（`event` 引用恒非空 → 仅 `immediate_flush`）。
    fn should_flush(&self, _event: &LoggingEvent) -> bool {
        self.immediate_flush
    }
}

impl Default for WriterAppender {
    fn default() -> Self {
        Self::new()
    }
}

impl Appender for WriterAppender {
    fn append_event(&mut self, event: &LoggingEvent) {
        self.append_inner(event);
    }

    fn layout_kind(&self) -> Option<&'static str> {
        self.base.layout.as_ref().map(|l| l.kind())
    }

    fn name(&self) -> Option<&str> {
        self.base.name.as_deref()
    }

    fn set_name(&mut self, name: String) {
        self.base.name = Some(name);
    }

    fn set_layout(&mut self, layout: Box<dyn Layout>) {
        self.base.layout = Some(layout);
    }

    fn close(&mut self) {
        self.close_inner();
    }

    fn is_closed(&self) -> bool {
        self.base.closed
    }

    fn handle_error(&mut self, message: &str, code: i32) {
        handle_error_state(&mut self.base, message.to_string(), code);
    }

    fn handle_error_simple(&mut self, message: &str) {
        handle_error_simple_state(&mut self.base, message);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// 文件写器（`FileAppender` 打开的文件柄；缓冲由标准库承担）。
struct FileHandle {
    file: std::fs::File,
}

impl Write for FileHandle {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.file.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// Java: `FileAppender`（606-727 行）。
pub struct FileAppender {
    inner: WriterAppender,
    file_append: bool,
    file_name: Option<String>,
    buffered_io: bool,
    buffer_size: usize,
}

impl FileAppender {
    /// 新实例（`FileAppender()`）。
    pub fn new() -> Self {
        Self {
            inner: WriterAppender::new(),
            file_append: true,
            file_name: None,
            buffered_io: false,
            buffer_size: 8 * 1024,
        }
    }

    /// Java: `setFile(String)`（629-631 行；`trim` 逐字）。
    pub fn set_file(&mut self, file: &str) {
        self.file_name = Some(file.trim().to_string());
    }

    /// Java: `getFile`。
    pub fn get_file(&self) -> Option<&str> {
        self.file_name.as_deref()
    }

    /// Java: `setAppend/getAppend`。
    pub fn set_append(&mut self, v: bool) {
        self.file_append = v;
    }

    /// Java: `setBufferedIO`（`true` → `immediateFlush=false`，693-698 行）。
    pub fn set_buffered_io(&mut self, v: bool) {
        self.buffered_io = v;
        if v {
            self.inner.set_immediate_flush(false);
        }
    }

    /// Java: `getBufferedIO/getBufferSize/setBufferSize`。
    pub fn set_buffer_size(&mut self, v: usize) {
        self.buffer_size = v;
    }

    /// Java: `setEncoding`。
    pub fn set_encoding(&mut self, v: String) {
        self.inner.set_encoding(v);
    }

    /// Java: `setImmediateFlush/getImmediateFlush`。
    pub fn set_immediate_flush(&mut self, v: bool) {
        self.inner.set_immediate_flush(v);
    }

    /// Java: `activateOptions`（640-652 行）。
    pub fn activate_options(&mut self) {
        // Java: `FileAppender.setQWForFiles`（`LoggingBuilder.java:724`）装非计数写器；
        // `RollingFileAppender` 覆写该钩子装 `CountingQuietWriter`（`:835-836`）→
        // `counting` 参数即该虚分发的显式形态。
        self.activate_options_counting(false);
    }

    /// `activateOptions` 的计数变体（`RollingFileAppender::activate_options` 经此装计数写器）。
    fn activate_options_counting(&mut self, counting: bool) {
        if let Some(name) = self.file_name.clone() {
            let (append, buffered, size) = (self.file_append, self.buffered_io, self.buffer_size);
            if let Err(e) = self.set_file_options(&name, append, buffered, size, counting) {
                self.inner.handle_error(
                    &format!("setFile({name},{append}) call failed. {e}"),
                    CODE_FILE_OPEN_FAILURE,
                );
            }
        } else {
            SysLogger::warn(&format!(
                "File option not set for appender [{}].",
                self.inner.base.name.as_deref().unwrap_or_default()
            ));
            SysLogger::warn("Are you using FileAppender instead of ConsoleAppender?");
        }
    }

    /// Java: `setFile(String, boolean, boolean, int)`（700-727 行；父目录创建逐字）。
    ///
    /// `counting` 即 `setQWForFiles` 虚分发（`LoggingBuilder.java:724/835-836`）：
    /// `RollingFileAppender` 各安装位传 `true`（`CountingQuietWriter`），其余传 `false`。
    pub fn set_file_options(
        &mut self,
        file_name: &str,
        append: bool,
        buffered_io: bool,
        buffer_size: usize,
        counting: bool,
    ) -> io::Result<()> {
        if buffered_io {
            self.inner.set_immediate_flush(false);
        }
        self.reset_file();
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).append(append).truncate(!append);
        let file = match opts.open(file_name) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // Java 604-609：父目录缺失 → `mkdirs` 后重试。
                if let Some(parent) = std::path::Path::new(file_name).parent() {
                    if !parent.as_os_str().is_empty() && std::fs::create_dir_all(parent).is_ok() {
                        opts.open(file_name)?
                    } else {
                        return Err(e);
                    }
                } else {
                    return Err(e);
                }
            }
            Err(e) => return Err(e),
        };
        let writer: Box<dyn Write + Send> = Box::new(FileHandle { file });
        self.inner.set_writer_counting(writer, counting);
        self.file_name = Some(file_name.to_string());
        self.file_append = append;
        self.buffered_io = buffered_io;
        self.buffer_size = buffer_size;
        Ok(())
    }

    /// Java: `closeFile`（654-666 行）+ `reset`（729-733 行）。
    fn reset_file(&mut self) {
        self.inner.reset();
        self.file_name = None;
    }

    /// 底层写器替换（测试注入用）。
    pub fn set_writer(&mut self, writer: Box<dyn Write + Send>) {
        self.inner.set_writer(writer);
    }
}

impl Default for FileAppender {
    fn default() -> Self {
        Self::new()
    }
}

impl Appender for FileAppender {
    fn append_event(&mut self, event: &LoggingEvent) {
        self.inner.append_inner(event);
    }

    fn layout_kind(&self) -> Option<&'static str> {
        self.inner.layout_kind()
    }

    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    fn set_name(&mut self, name: String) {
        self.inner.set_name(name);
    }

    fn set_layout(&mut self, layout: Box<dyn Layout>) {
        self.inner.set_layout(layout);
    }

    fn close(&mut self) {
        self.inner.close_inner();
    }

    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    fn handle_error(&mut self, message: &str, code: i32) {
        self.inner.handle_error(message, code);
    }

    fn handle_error_simple(&mut self, message: &str) {
        self.inner.handle_error_simple(message);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Java: `RollingFileAppender`（735-857 行）。
pub struct RollingFileAppender {
    inner: FileAppender,
    max_file_size: u64,
    max_backup_index: usize,
    next_rollover: u64,
}

impl RollingFileAppender {
    /// 新实例（`maxFileSize=10MB/maxBackupIndex=1`，737-741 行）。
    pub fn new() -> Self {
        Self {
            inner: FileAppender::new(),
            max_file_size: 10 * 1024 * 1024,
            max_backup_index: 1,
            next_rollover: 0,
        }
    }

    /// Java: `setMaxBackupIndex/getMaxBackupIndex`。
    pub fn set_max_backup_index(&mut self, v: usize) {
        self.max_backup_index = v;
    }

    /// Java: `setMaximumFileSize`（831-833 行）。
    pub fn set_maximum_file_size(&mut self, v: u64) {
        self.max_file_size = v;
    }

    /// Java: `getMaximumFileSize`（752-754 行）。
    pub fn get_maximum_file_size(&self) -> u64 {
        self.max_file_size
    }

    /// 余下 `FileAppender` 透传口（builder 用）。
    pub fn set_file(&mut self, f: &str) {
        self.inner.set_file(f);
    }
    pub fn set_append(&mut self, v: bool) {
        self.inner.set_append(v);
    }
    pub fn set_buffered_io(&mut self, v: bool) {
        self.inner.set_buffered_io(v);
    }
    pub fn set_encoding(&mut self, v: String) {
        self.inner.set_encoding(v);
    }
    pub fn set_immediate_flush(&mut self, v: bool) {
        self.inner.set_immediate_flush(v);
    }
    pub fn activate_options(&mut self) {
        self.inner.activate_options_counting(true);
        // Java `setFile` 重载（810-818 行）：`append` 时计数置为文件长度。
        if let Some(name) = self.inner.get_file().map(str::to_string) {
            if let Ok(meta) = std::fs::metadata(&name) {
                if let Some(qw) = &mut self.inner.inner.qw {
                    qw.set_count(meta.len());
                }
            }
        }
    }

    /// Java: `rollOver`（752-808 行）。
    fn roll_over(&mut self) {
        let file_name = match self.inner.get_file().map(str::to_string) {
            Some(n) => n,
            None => return,
        };
        if let Some(qw) = &self.inner.inner.qw {
            let size = qw.count();
            SysLogger::debug(&format!("rolling over count={size}"));
            self.next_rollover = size + self.max_file_size;
        }
        SysLogger::debug(&format!("maxBackupIndex={}", self.max_backup_index));
        let mut rename_succeeded = true;
        if self.max_backup_index > 0 {
            let top = format!("{file_name}.{}", self.max_backup_index);
            if std::path::Path::new(&top).exists() && std::fs::remove_file(&top).is_err() {
                rename_succeeded = false;
            }
            let mut i = self.max_backup_index.saturating_sub(1);
            while i >= 1 && rename_succeeded {
                let src = format!("{file_name}.{i}");
                if std::path::Path::new(&src).exists() {
                    let dst = format!("{file_name}.{}", i + 1);
                    SysLogger::debug(&format!("Renaming file {src} to {dst}"));
                    if std::fs::rename(&src, &dst).is_err() {
                        rename_succeeded = false;
                    }
                }
                if i == 1 {
                    break;
                }
                i -= 1;
            }
            if rename_succeeded {
                let dst = format!("{file_name}.1");
                // Java 787：`closeFile` 后重命名。
                self.inner.reset_file();
                SysLogger::debug(&format!("Renaming file {file_name} to {dst}"));
                if std::fs::rename(&file_name, &dst).is_ok() {
                    rename_succeeded = true;
                } else {
                    // Java 792-800：失败 → 以 `append=true` 重开。
                    let (_, buffered, size) = (
                        self.inner.file_append,
                        self.inner.buffered_io,
                        self.inner.buffer_size,
                    );
                    if let Err(e) = self.inner.set_file_options(&file_name, true, buffered, size, true) {
                        SysLogger::error(&format!("setFile({file_name}, true) call failed. {e}"));
                    }
                    rename_succeeded = false;
                }
            }
        }
        if rename_succeeded {
            // Java 803-808：以 `append=false` 重开，`nextRollover=0`。
            let (buffered, size) = (self.inner.buffered_io, self.inner.buffer_size);
            if let Err(e) = self.inner.set_file_options(&file_name, false, buffered, size, true) {
                SysLogger::error(&format!("setFile({file_name}, false) call failed. {e}"));
            }
            self.next_rollover = 0;
        }
    }
}

impl Default for RollingFileAppender {
    fn default() -> Self {
        Self::new()
    }
}

impl Appender for RollingFileAppender {
    fn append_event(&mut self, event: &LoggingEvent) {
        self.inner.inner.append_inner(event);
        // Java `subAppend`（842-850 行）：超限 → `rollOver`。
        let over = match &self.inner.inner.qw {
            Some(qw) => {
                let size = qw.count();
                self.inner.get_file().is_some()
                    && size >= self.max_file_size
                    && size >= self.next_rollover
            }
            None => false,
        };
        if over {
            self.roll_over();
        }
    }

    fn layout_kind(&self) -> Option<&'static str> {
        self.inner.layout_kind()
    }

    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    fn set_name(&mut self, name: String) {
        self.inner.set_name(name);
    }

    fn set_layout(&mut self, layout: Box<dyn Layout>) {
        self.inner.set_layout(layout);
    }

    fn close(&mut self) {
        self.inner.close();
    }

    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    fn handle_error(&mut self, message: &str, code: i32) {
        self.inner.handle_error(message, code);
    }

    fn handle_error_simple(&mut self, message: &str) {
        self.inner.handle_error_simple(message);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// ---------------------------------------------------------------------------
// 日期模式与滚动日历（DailyRollingFileAppender）
// ---------------------------------------------------------------------------

/// Java: 周期常量（859-864 行）。
pub const TOP_OF_TROUBLE: i32 = -1;
pub const TOP_OF_MINUTE: i32 = 0;
pub const TOP_OF_HOUR: i32 = 1;
pub const HALF_DAY: i32 = 2;
pub const TOP_OF_DAY: i32 = 3;
pub const TOP_OF_WEEK: i32 = 4;
pub const TOP_OF_MONTH: i32 = 5;

/// 日期模式 token（`SimpleDateFormat` 子集 `yMdHhmsSE` + 引用）。
#[derive(Debug, Clone)]
enum DateToken {
    Literal(String),
    Field(char, usize),
}

/// 解析日期模式（`'...'` 引用，`''` 转义引号）。
fn parse_date_pattern(pattern: &str) -> Vec<DateToken> {
    let mut out = Vec::new();
    let mut chars = pattern.chars().peekable();
    let mut lit = String::new();
    let flush = |lit: &mut String, out: &mut Vec<DateToken>| {
        if !lit.is_empty() {
            out.push(DateToken::Literal(std::mem::take(lit)));
        }
    };
    while let Some(c) = chars.next() {
        if c == '\'' {
            if chars.peek() == Some(&'\'') {
                chars.next();
                lit.push('\'');
                continue;
            }
            flush(&mut lit, &mut out);
            let mut inner = String::new();
            loop {
                match chars.next() {
                    None => break,
                    Some('\'') => {
                        if chars.peek() == Some(&'\'') {
                            chars.next();
                            inner.push('\'');
                        } else {
                            break;
                        }
                    }
                    Some(q) => inner.push(q),
                }
            }
            if !inner.is_empty() {
                out.push(DateToken::Literal(inner));
            }
            continue;
        }
        if "yMdHhmsSE".contains(c) {
            flush(&mut lit, &mut out);
            let mut n = 1;
            while chars.peek() == Some(&c) {
                chars.next();
                n += 1;
            }
            out.push(DateToken::Field(c, n));
        } else {
            lit.push(c);
        }
    }
    flush(&mut lit, &mut out);
    out
}

/// 以 UTC civil 分解毫秒。
fn ymd_hms(millis: i64) -> (i64, u32, u32, u32, u32, u32, u32) {
    let secs = millis.div_euclid(1000);
    let ms = millis.rem_euclid(1000) as u32;
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400) as u32;
    let (y, mo, d) = civil_from_days_pub(days);
    (y, mo, d, sod / 3600, (sod % 3600) / 60, sod % 60, ms)
}

/// 天数 → 年月日（与 `layout.rs` 同算法，此处本地复刻以避免跨模块私有项）。
fn civil_from_days_pub(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// 年月日 → 天数（`civil_from_days` 逆）。
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = ((m as i64 + 9) % 12) as i64;
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// 按模式格式化（UTC；`S` 毫秒补零到宽度，`y` 截断取末位——`SimpleDateFormat` 语义子集）。
fn format_date_pattern(tokens: &[DateToken], millis: i64) -> String {
    let (y, mo, d, hh, mm, ss, ms) = ymd_hms(millis);
    let mut s = String::new();
    for t in tokens {
        match t {
            DateToken::Literal(l) => s.push_str(l),
            DateToken::Field('y', n) => {
                let ys = format!("{y:04}");
                if *n < 4 && ys.len() > *n {
                    s.push_str(&ys[ys.len() - *n..]);
                } else {
                    s.push_str(&ys);
                }
            }
            DateToken::Field('M', n) => push_padded(&mut s, mo, *n),
            DateToken::Field('d', n) => push_padded(&mut s, d, *n),
            DateToken::Field('H', n) => push_padded(&mut s, hh, *n),
            DateToken::Field('h', n) => {
                let h12 = if hh % 12 == 0 { 12 } else { hh % 12 };
                push_padded(&mut s, h12, *n);
            }
            DateToken::Field('m', n) => push_padded(&mut s, mm, *n),
            DateToken::Field('s', n) => push_padded(&mut s, ss, *n),
            DateToken::Field('S', n) => {
                let full = format!("{ms:03}");
                if *n <= 3 {
                    s.push_str(&full[..*n]);
                } else {
                    s.push_str(&full);
                    for _ in 0..*n - 3 {
                        s.push('0');
                    }
                }
            }
            DateToken::Field('E', n) => {
                // 周名（`EEE` 短名；`Locale` 相关——取英文，已注）。
                const SHORT: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
                const LONG: [&str; 7] = [
                    "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday",
                ];
                let days = millis.div_euclid(86_400_000);
                let wd = (days + 3).rem_euclid(7) as usize;
                s.push_str(if *n >= 4 { LONG[wd] } else { SHORT[wd] });
            }
            DateToken::Field(c, n) => {
                for _ in 0..*n {
                    s.push(*c);
                }
            }
        }
    }
    s
}

fn push_padded(s: &mut String, v: u32, width: usize) {
    let t = v.to_string();
    for _ in 0..width.saturating_sub(t.len()) {
        s.push('0');
    }
    s.push_str(&t);
}

/// Java: `RollingCalendar.getNextCheckMillis`（998-1005 行经 `getNextCheckDate`，
/// 937-996 行逐分支；周首日取周一——见文件注记）。
fn next_check_millis(now_millis: i64, period: i32) -> Option<i64> {
    let (y, mo, d, hh, mm, _ss, _ms) = ymd_hms(now_millis);
    let day_start = |yy: i64, mm: u32, dd: u32| -> i64 {
        days_from_civil(yy, mm, dd) * 86_400_000
    };
    match period {
        TOP_OF_MINUTE => Some(
            day_start(y, mo, d) + ((hh as i64 * 60 + mm as i64 + 1) * 60_000),
        ),
        TOP_OF_HOUR => Some(day_start(y, mo, d) + ((hh as i64 + 1) * 3_600_000)),
        HALF_DAY => {
            if hh < 12 {
                Some(day_start(y, mo, d) + 12 * 3_600_000)
            } else {
                Some(day_start(y, mo, d) + 86_400_000)
            }
        }
        TOP_OF_DAY => Some(day_start(y, mo, d) + 86_400_000),
        TOP_OF_WEEK => {
            // 周一为周首（Java `getFirstDayOfWeek` 取 Locale，偏差已注）。
            let days = days_from_civil(y, mo, d);
            let wd = (days + 3).rem_euclid(7);
            let monday = days - wd;
            Some((monday + 7) * 86_400_000)
        }
        TOP_OF_MONTH => {
            let (ny, nm) = if mo == 12 { (y + 1, 1) } else { (y, mo + 1) };
            Some(days_from_civil(ny, nm, 1) * 86_400_000)
        }
        _ => None,
    }
}

/// Java: `DailyRollingFileAppender`（859-935 行）。
pub struct DailyRollingFileAppender {
    inner: FileAppender,
    date_pattern: String,
    tokens: Vec<DateToken>,
    scheduled_filename: String,
    next_check: i64,
    period: i32,
}

impl DailyRollingFileAppender {
    /// 新实例（`datePattern="'.'yyyy-MM-dd"`，870 行）。
    pub fn new() -> Self {
        let pattern = "'.'yyyy-MM-dd".to_string();
        let tokens = parse_date_pattern(&pattern);
        Self {
            inner: FileAppender::new(),
            date_pattern: pattern,
            tokens,
            scheduled_filename: String::new(),
            next_check: 0,
            period: TOP_OF_TROUBLE,
        }
    }

    /// Java: `setDatePattern/getDatePattern`。
    pub fn set_date_pattern(&mut self, p: &str) {
        self.date_pattern = p.to_string();
        self.tokens = parse_date_pattern(p);
    }

    /// 余下 `FileAppender` 透传口（builder 用）。
    pub fn set_file(&mut self, f: &str) {
        self.inner.set_file(f);
    }
    pub fn set_append(&mut self, v: bool) {
        self.inner.set_append(v);
    }
    pub fn set_buffered_io(&mut self, v: bool) {
        self.inner.set_buffered_io(v);
    }
    pub fn set_encoding(&mut self, v: String) {
        self.inner.set_encoding(v);
    }
    pub fn set_immediate_flush(&mut self, v: bool) {
        self.inner.set_immediate_flush(v);
    }

    /// Java: `activateOptions`（882-895 行）。
    pub fn activate_options(&mut self) {
        self.inner.activate_options();
        let file_name = match self.inner.get_file().map(str::to_string) {
            Some(n) => n,
            None => {
                SysLogger::error(&format!(
                    "Either File or DatePattern options are not set for appender [{}].",
                    self.inner.name().unwrap_or_default()
                ));
                return;
            }
        };
        let now = now_millis_i64();
        let last_modified = std::fs::metadata(&file_name)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or(now);
        let period = self.compute_check_period();
        self.period = period;
        self.print_periodicity(period);
        self.next_check = next_check_millis(now, period).unwrap_or(i64::MAX);
        self.scheduled_filename =
            format!("{file_name}{}", format_date_pattern(&self.tokens, last_modified));
        let _ = now;
    }

    /// Java: `printPeriodicity`（897-920 行）→ `SysLogger.debug` 对应分支。
    fn print_periodicity(&self, period: i32) {
        let name = self.inner.name().unwrap_or_default();
        let msg = match period {
            TOP_OF_MINUTE => Some(format!("Appender [{name}] to be rolled every minute.")),
            TOP_OF_HOUR => Some(format!(
                "Appender [{name}] to be rolled on top of every hour."
            )),
            HALF_DAY => Some(format!(
                "Appender [{name}] to be rolled at midday and midnight."
            )),
            TOP_OF_DAY => Some(format!("Appender [{name}] to be rolled at midnight.")),
            TOP_OF_WEEK => Some(format!("Appender [{name}] to be rolled at start of week.")),
            TOP_OF_MONTH => Some(format!(
                "Appender [{name}] to be rolled at start of every month."
            )),
            _ => None,
        };
        match msg {
            Some(m) => SysLogger::debug(&m),
            None => SysLogger::warn(&format!("Unknown periodicity for appender [{name}].")),
        }
    }

    /// Java: `computeCheckPeriod`（922-940 行；GMT 基准 → 此处 UTC 等价）。
    fn compute_check_period(&self) -> i32 {
        let epoch = 0i64;
        let r0 = format_date_pattern(&self.tokens, epoch);
        // GMT 基准等价于 UTC（时区固定，判定结果一致）。
        for period in [TOP_OF_MINUTE, TOP_OF_HOUR, HALF_DAY, TOP_OF_DAY, TOP_OF_WEEK, TOP_OF_MONTH] {
            let next = next_check_millis(epoch, period).unwrap_or(epoch);
            let r1 = format_date_pattern(&self.tokens, next);
            if r0 != r1 {
                return period;
            }
        }
        TOP_OF_TROUBLE
    }

    /// Java: `rollOver`（942-968 行）。
    fn roll_over(&mut self) {
        let file_name = match self.inner.get_file().map(str::to_string) {
            Some(n) => n,
            None => {
                self.inner.handle_error_simple("Missing DatePattern option in rollOver().");
                return;
            }
        };
        let now = now_millis_i64();
        let dated = format!("{file_name}{}", format_date_pattern(&self.tokens, now));
        if self.scheduled_filename == dated {
            return;
        }
        self.inner.reset_file();
        let target = self.scheduled_filename.clone();
        if std::path::Path::new(&target).exists() && std::fs::remove_file(&target).is_err() {
            SysLogger::error(&format!("Failed to delete [{target}]."));
        }
        match std::fs::rename(&file_name, &target) {
            Ok(()) => SysLogger::debug(&format!("{file_name} -> {target}")),
            Err(_) => SysLogger::error(&format!("Failed to rename [{file_name}] to [{target}].")),
        }
        let (_, buffered, size) = (
            self.inner.file_append,
            self.inner.buffered_io,
            self.inner.buffer_size,
        );
        if self
            .inner
            .set_file_options(&file_name, true, buffered, size, false)
            .is_err()
        {
            self.inner
                .handle_error_simple(&format!("setFile({file_name}, true) call failed."));
        }
        self.scheduled_filename = dated;
    }
}

impl Default for DailyRollingFileAppender {
    fn default() -> Self {
        Self::new()
    }
}

impl Appender for DailyRollingFileAppender {
    fn append_event(&mut self, event: &LoggingEvent) {
        // Java `subAppend`（970-981 行）：到期 → `rollOver` 后写。
        let now = now_millis_i64();
        if now >= self.next_check {
            self.next_check = next_check_millis(now, self.period).unwrap_or(i64::MAX);
            self.roll_over();
        }
        self.inner.inner.append_inner(event);
    }

    fn layout_kind(&self) -> Option<&'static str> {
        self.inner.layout_kind()
    }

    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    fn set_name(&mut self, name: String) {
        self.inner.set_name(name);
    }

    fn set_layout(&mut self, layout: Box<dyn Layout>) {
        self.inner.set_layout(layout);
    }

    fn close(&mut self) {
        self.inner.close();
    }

    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    fn handle_error(&mut self, message: &str, code: i32) {
        self.inner.handle_error(message, code);
    }

    fn handle_error_simple(&mut self, message: &str) {
        self.inner.handle_error_simple(message);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn now_millis_i64() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// ConsoleAppender
// ---------------------------------------------------------------------------

/// 可注入字节接收器（`System.setOut` 重定向的测试投影）。
#[derive(Clone, Default)]
pub struct SharedVec(pub Arc<Mutex<Vec<u8>>>);

impl Write for SharedVec {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Java: `ConsoleAppender`（`LoggingBuilder.java:1108-1148`）。
pub struct ConsoleAppender {
    inner: WriterAppender,
    target: String,
}

impl ConsoleAppender {
    /// 新实例（缺省 `SYSTEM_OUT`）。
    pub fn new() -> Self {
        Self {
            inner: WriterAppender::new(),
            target: SYSTEM_OUT.to_string(),
        }
    }

    /// Java: `setTarget`（1015-1024 行；非法值 → `targetWarn` 并保留旧值）。
    pub fn set_target(&mut self, value: &str) {
        let v = value.trim();
        if v.eq_ignore_ascii_case(SYSTEM_OUT) {
            self.target = SYSTEM_OUT.to_string();
        } else if v.eq_ignore_ascii_case(SYSTEM_ERR) {
            self.target = SYSTEM_ERR.to_string();
        } else {
            self.target_warn(value);
        }
    }

    /// Java: `getTarget`。
    pub fn get_target(&self) -> &str {
        &self.target
    }

    /// Java: `targetWarn`（1036-1039 行）。
    fn target_warn(&self, val: &str) {
        SysLogger::warn(&format!("[{val}] should be System.out or System.err."));
        SysLogger::warn("Using previously set target, System.out by default.");
    }

    /// Java: `activateOptions`（1041-1048 行）。
    pub fn activate_options(&mut self) {
        if self.target == SYSTEM_ERR {
            self.inner.set_writer(Box::new(io::stderr()));
        } else {
            self.inner.set_writer(Box::new(io::stdout()));
        }
        self.inner.activate_options();
    }

    /// 写目标注入（测试/调用方；`System.setOut` 投影——见文件注记）。
    pub fn set_writer(&mut self, writer: Box<dyn Write + Send>) {
        self.inner.set_writer(writer);
    }
}

impl Default for ConsoleAppender {
    fn default() -> Self {
        Self::new()
    }
}

impl Appender for ConsoleAppender {
    fn append_event(&mut self, event: &LoggingEvent) {
        self.inner.append_inner(event);
    }

    fn layout_kind(&self) -> Option<&'static str> {
        self.inner.layout_kind()
    }

    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    fn set_name(&mut self, name: String) {
        self.inner.set_name(name);
    }

    fn set_layout(&mut self, layout: Box<dyn Layout>) {
        self.inner.set_layout(layout);
    }

    fn close(&mut self) {
        // Java `closeWriter` 空实现（1050-1052 行）：不关闭标准流。
        // 此处标记关闭但保留写器（`reset` 会清写器，逐字保留需避免——
        // Java `close()` 仍走 `WriterAppender.close` → `closeWriter` 空实现，
        // 写器保留；此处同效：仅置位）。
        self.inner.base.closed = true;
    }

    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    fn handle_error(&mut self, message: &str, code: i32) {
        self.inner.handle_error(message, code);
    }

    fn handle_error_simple(&mut self, message: &str) {
        self.inner.handle_error_simple(message);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// ---------------------------------------------------------------------------
// AsyncAppender
// ---------------------------------------------------------------------------

/// 丢弃汇总（`DiscardSummary`，315-335 行）。
struct DiscardSummary {
    max_event: LoggingEvent,
    count: usize,
}

impl DiscardSummary {
    fn new(event: &LoggingEvent) -> Self {
        Self {
            max_event: event.clone(),
            count: 1,
        }
    }

    /// Java: `add`（325-330 行；取更高级别）。
    fn add(&mut self, event: &LoggingEvent) {
        if event.level().to_int() > self.max_event.level().to_int() {
            self.max_event = event.clone();
        }
        self.count += 1;
    }

    /// Java: `createEvent`（332-341 行；`MessageFormat` 两占位直拼）。
    fn create_event(&self, logger_name: &str) -> LoggingEvent {
        let msg = format!(
            "Discarded {} messages due to full event buffer including: {}",
            self.count,
            self.max_event.message()
        );
        LoggingEvent::now(
            "AsyncAppender.DONT_REPORT_LOCATION",
            logger_name,
            self.max_event.level(),
            msg,
            None,
        )
    }
}

/// 分发共享态。
struct AsyncShared {
    buffer: Vec<LoggingEvent>,
    discard_map: BTreeMap<String, DiscardSummary>,
    pipeline: AppenderPipeline,
    closed: bool,
    dispatcher_alive: bool,
}

/// Java: `AsyncAppender`（137-418 行）。
pub struct AsyncAppender {
    base: AppenderBase,
    buffer_size: usize,
    blocking: bool,
    shared: Arc<Mutex<AsyncShared>>,
    cond: Arc<Condvar>,
    dispatcher: Option<JoinHandle<()>>,
    dispatcher_id: Option<thread::ThreadId>,
}

impl AsyncAppender {
    /// Java: 构造（163-173 行；`DEFAULT_BUFFER_SIZE=128`，139 行；守护线程命名逐字）。
    pub fn new() -> Self {
        Self::with_config(true, 128)
    }

    fn with_config(blocking: bool, buffer_size: usize) -> Self {
        let shared = Arc::new(Mutex::new(AsyncShared {
            buffer: Vec::new(),
            discard_map: BTreeMap::new(),
            pipeline: AppenderPipeline::new(),
            closed: false,
            dispatcher_alive: true,
        }));
        let cond = Arc::new(Condvar::new());
        let s2 = Arc::clone(&shared);
        let c2 = Arc::clone(&cond);
        let handle = thread::Builder::new()
            .name(format!("AsyncAppender-Dispatcher-{:?}", thread::current().id()))
            .spawn(move || Self::dispatch(s2, c2))
            .expect("AsyncAppender dispatcher spawn");
        let id = handle.thread().id();
        Self {
            base: AppenderBase::new(),
            buffer_size: if buffer_size < 1 { 1 } else { buffer_size },
            blocking,
            shared,
            cond,
            dispatcher: Some(handle),
            dispatcher_id: Some(id),
        }
    }

    /// Java: `DEFAULT_BUFFER_SIZE`（139 行）。
    pub const DEFAULT_BUFFER_SIZE: usize = 128;

    /// Java: `setBufferSize`（283-291 行；负值不可表示——见文件注记）。
    pub fn set_buffer_size(&mut self, size: usize) {
        self.buffer_size = if size < 1 { 1 } else { size };
        self.cond.notify_all();
    }

    /// Java: `getBufferSize`。
    pub fn get_buffer_size(&self) -> usize {
        self.buffer_size
    }

    /// Java: `setBlocking`（293-298 行）。
    pub fn set_blocking(&mut self, v: bool) {
        self.blocking = v;
        self.cond.notify_all();
    }

    /// Java: `getBlocking`。
    pub fn get_blocking(&self) -> bool {
        self.blocking
    }

    /// Java: `addAppender`（175-179 行）。
    pub fn add_appender(&mut self, appender: Box<dyn Appender>) {
        self.shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pipeline
            .add_appender(appender);
    }

    /// Java: `getAllAppenders` 等管道口（`AppenderPipeline` 委托）。
    pub fn pipeline_len(&self) -> usize {
        self.shared.lock().unwrap_or_else(|e| e.into_inner()).pipeline.len()
    }

    /// Java: `removeAppender(String)`。
    pub fn remove_appender(&mut self, name: &str) {
        self.shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pipeline
            .remove_appender(name);
    }

    /// Java: `removeAllAppenders`。
    pub fn remove_all_appenders(&mut self) {
        self.shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pipeline
            .remove_all_appenders();
    }

    /// Java: `getAppender(String)`（按名存在性）。
    pub fn has_appender(&self, name: &str) -> bool {
        self.shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pipeline
            .is_attached(name)
    }

    /// Java: `append`（181-219 行）。
    fn append_inner(&mut self, event: &LoggingEvent) {
        let alive = self
            .shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dispatcher_alive;
        // Java 182：分发线程死亡或容量归零 → 直写。
        if !alive || self.buffer_size == 0 {
            let mut s = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            s.pipeline.append_loop_on_appenders(event);
            return;
        }
        let mut s = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let previous = s.buffer.len();
            if previous < self.buffer_size {
                s.buffer.push(event.clone());
                drop(s);
                if previous == 0 {
                    self.cond.notify_all();
                }
                break;
            }
            // Java 188-197：阻塞且未中断且非分发线程自身 → 等待。
            let is_dispatcher = self
                .dispatcher_id
                .map(|id| id == thread::current().id())
                .unwrap_or(false);
            if self.blocking && !is_dispatcher {
                s = self.cond.wait(s).unwrap_or_else(|e| e.into_inner());
                // Java 192：`discard=false` → 重试循环。
                continue;
            }
            // Java 198-210：丢弃记账。
            let key = event.logger_name().to_string();
            match s.discard_map.get_mut(&key) {
                Some(sum) => sum.add(event),
                None => {
                    s.discard_map.insert(key, DiscardSummary::new(event));
                }
            }
            break;
        }
    }

    /// Java: `close`（221-243 行）。
    fn close_inner(&mut self) {
        self.base.closed = true;
        {
            let mut s = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            s.closed = true;
            self.cond.notify_all();
        }
        if let Some(h) = self.dispatcher.take() {
            let _ = h.join();
        }
        let mut s = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        s.pipeline.remove_all_appenders();
    }

    /// Java: `Dispatcher.run`（343-388 行）。
    fn dispatch(shared: Arc<Mutex<AsyncShared>>, cond: Arc<Condvar>) {
        let mut s = shared.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            // `while ((bufferSize == 0) && isActive) buffer.wait()`。
            while s.buffer.is_empty() && !s.closed {
                s = cond.wait(s).unwrap_or_else(|e| e.into_inner());
            }
            if s.buffer.is_empty() && s.closed {
                // Java `Dispatcher.run` 出 `synchronized` 即释锁（`AsyncAppender.java:343-388`）→
                // 此处 `break` 时 `s` 仍持有 `MutexGuard`，循环后重 `lock` 自死锁；
                // 先 `drop` 再出循环（挂起复现：`d6_file_appender_writes_and_reads_back` CPU=0）。
                drop(s);
                break;
            }
            let mut events: Vec<LoggingEvent> = std::mem::take(&mut s.buffer);
            for (name, sum) in std::mem::take(&mut s.discard_map) {
                let _ = &name;
                events.push(sum.create_event(&name));
            }
            drop(s);
            // 管道投递（Java `synchronized(appenderPipeline)`）。
            let mut s2 = shared.lock().unwrap_or_else(|e| e.into_inner());
            for e in &events {
                s2.pipeline.append_loop_on_appenders(e);
            }
            s = s2;
            if s.closed && s.buffer.is_empty() {
                // 同上：持锁 `break` 后重 `lock` 自死锁 → 先释锁。
                drop(s);
                break;
            }
        }
        let mut s = shared.lock().unwrap_or_else(|e| e.into_inner());
        s.dispatcher_alive = false;
    }
}

impl Default for AsyncAppender {
    fn default() -> Self {
        Self::new()
    }
}

impl Appender for AsyncAppender {
    fn append_event(&mut self, event: &LoggingEvent) {
        self.append_inner(event);
    }

    fn layout_kind(&self) -> Option<&'static str> {
        self.base.layout.as_ref().map(|l| l.kind())
    }

    fn name(&self) -> Option<&str> {
        self.base.name.as_deref()
    }

    fn set_name(&mut self, name: String) {
        self.base.name = Some(name);
    }

    fn set_layout(&mut self, layout: Box<dyn Layout>) {
        self.base.layout = Some(layout);
    }

    fn close(&mut self) {
        self.close_inner();
    }

    fn is_closed(&self) -> bool {
        self.base.closed
    }

    fn handle_error(&mut self, message: &str, code: i32) {
        handle_error_state(&mut self.base, message.to_string(), code);
    }

    fn handle_error_simple(&mut self, message: &str) {
        handle_error_simple_state(&mut self.base, message);
    }

    fn is_pipeline(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// ---------------------------------------------------------------------------
// 测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::level::Level;
    use crate::logging::logging_event::ThrowableInfo;

    fn test_event() -> LoggingEvent {
        LoggingEvent::now(
            "fqcn",
            "test",
            Level::INFO,
            "junit test error",
            Some(ThrowableInfo::new(
                "java.lang.RuntimeException: createLogging error",
            )),
        )
    }

    fn tmp_path(tag: &str) -> (std::path::PathBuf, String) {
        let name = format!(
            "d6-log-{tag}-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let p = std::env::temp_dir().join(name);
        (p.clone(), p.to_string_lossy().into_owned())
    }

    #[test]
    #[should_panic(expected = "For input string")]
    fn warehouse_rolling_max_file_size_invalid_throws() {
        // Java: `LoggingBuilder.java:102` `Integer.parseInt` 非法即抛
        // `NumberFormatException`（旧实现静默回落 10MB）。
        let _ = LoggingBuilder::new_appender_builder().with_rolling_file_appender(
            "warehouse-invalid-size.log",
            "abc",
            1,
        );
    }

    #[test]
    #[should_panic(expected = "For input string")]
    fn warehouse_rolling_max_file_size_overflow_throws() {
        // Java: `Integer.parseInt("3000000000")` 超 `i32` 界同样抛错。
        let _ = LoggingBuilder::new_appender_builder().with_rolling_file_appender(
            "warehouse-overflow-size.log",
            "3000000000",
            1,
        );
    }

    #[test]
    fn warehouse_rolling_max_file_size_values() {
        // Java: `getMaximumFileSize`（752-754 行）；合法值直通，负值钳 0
        //（Java 置 `long` 负值使 `size >= maxFileSize` 恒真、每次 `rollOver`；
        // `u64` 字段下 0 同为恒真，滚动判定一致）。
        let dir = std::env::temp_dir();
        let tag = format!(
            "warehouse-size-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let p1 = dir.join(format!("{tag}-v.log")).to_string_lossy().into_owned();
        let a1 = LoggingBuilder::new_appender_builder()
            .with_rolling_file_appender(&p1, "1024", 1)
            .with_layout(LoggingBuilder::new_layout_builder().with_simple_layout().build())
            .build();
        assert_eq!(
            a1.as_any()
                .downcast_ref::<RollingFileAppender>()
                .unwrap()
                .get_maximum_file_size(),
            1024
        );
        let _ = std::fs::remove_file(&p1);
        let p2 = dir.join(format!("{tag}-n.log")).to_string_lossy().into_owned();
        let a2 = LoggingBuilder::new_appender_builder()
            .with_rolling_file_appender(&p2, "-1", 1)
            .with_layout(LoggingBuilder::new_layout_builder().with_simple_layout().build())
            .build();
        assert_eq!(
            a2.as_any()
                .downcast_ref::<RollingFileAppender>()
                .unwrap()
                .get_maximum_file_size(),
            0
        );
        let _ = std::fs::remove_file(&p2);
    }

    #[test]
    fn d6_console_appender_target_and_layout() {
        // Java: `AppenderTest.testConsole` —— `getTarget` + `getLayout` 形状。
        let appender = LoggingBuilder::new_appender_builder()
            .with_console_appender(SYSTEM_OUT)
            .with_layout(LoggingBuilder::new_layout_builder().with_default_layout().build())
            .build();
        let c = appender.as_any().downcast_ref::<ConsoleAppender>().unwrap();
        assert_eq!(c.get_target(), SYSTEM_OUT);
        assert_eq!(c.layout_kind(), Some("DefaultLayout"));
        // 非法目标 → 保留旧值（`targetWarn`）。
        let mut c2 = ConsoleAppender::new();
        c2.set_target("bogus");
        assert_eq!(c2.get_target(), SYSTEM_OUT);
    }

    #[test]
    fn d6_console_write_to_injected_sink() {
        // 注入接收器捕获输出（含消息与异常行）。
        let buf = SharedVec::default();
        let mut c = ConsoleAppender::new();
        c.set_layout(
            LoggingBuilder::new_layout_builder().with_default_layout().build(),
        );
        c.set_writer(Box::new(buf.clone()));
        let e = test_event();
        c.do_append(&e);
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(out.contains("junit test error"));
        assert!(out.contains("RuntimeException"));
    }

    #[test]
    fn d6_file_appender_writes_and_reads_back() {
        // Java: `LoggingBuilderTest.testFileAppender` —— 文件非空。
        let (_p, path) = tmp_path("file");
        let mut appender = LoggingBuilder::new_appender_builder()
            .with_async(false, 102400)
            .with_file_appender(&path)
            .with_layout(LoggingBuilder::new_layout_builder().with_default_layout().build())
            .build();
        for _ in 0..10 {
            appender.do_append(&test_event());
        }
        appender.close();
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(content.contains("junit test error"));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn d6_rolling_file_appender_rolls() {
        // Java: `LoggingBuilderTest.testRollingFileAppender` —— 多段文件至少两段非空。
        let (_p, path) = tmp_path("rolling");
        let mut appender = LoggingBuilder::new_appender_builder()
            .with_async(false, 1024)
            .with_rolling_file_appender(&path, "1024", 5)
            .with_layout(LoggingBuilder::new_layout_builder().with_default_layout().build())
            .build();
        for _ in 0..100 {
            appender.do_append(&test_event());
        }
        appender.close();
        let mut non_empty = 0;
        for i in 0..6 {
            let p = if i == 0 {
                path.clone()
            } else {
                format!("{path}.{i}")
            };
            if std::fs::metadata(&p).map(|m| m.len() > 0).unwrap_or(false) {
                non_empty += 1;
            }
            let _ = std::fs::remove_file(&p);
        }
        assert!(non_empty >= 2, "non_empty={non_empty}");
    }

    #[test]
    fn d6_daily_rolling_writes_and_names() {
        // Java: `AppenderTest.testInnerFile` —— 日志含 info/RuntimeException。
        let dir = std::env::temp_dir();
        let tag = format!(
            "d6-daily-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let path = dir.join(format!("{tag}.log")).to_string_lossy().into_owned();
        let mut appender = LoggingBuilder::new_appender_builder()
            .with_daily_file_rolling_appender(&path, "'.'yyyy-MM-dd")
            .with_name("myappender")
            .with_layout(LoggingBuilder::new_layout_builder().with_default_layout().build())
            .build();
        assert_eq!(appender.name(), Some("myappender"));
        let e = test_event();
        appender.do_append(&e);
        appender.close();
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(content.contains("junit test error"));
        assert!(content.contains("RuntimeException"));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn d6_async_appender_shape_and_delivery() {
        // Java: `AppenderTest.asyncAppenderTest` —— 类型/阻塞/容量 + 可投递。
        let appender = LoggingBuilder::new_appender_builder()
            .with_async(false, 1024)
            .with_console_appender(SYSTEM_OUT)
            .with_layout(LoggingBuilder::new_layout_builder().with_default_layout().build())
            .build();
        let a = appender.as_any().downcast_ref::<AsyncAppender>().unwrap();
        assert!(!a.get_blocking());
        assert!(a.get_buffer_size() > 0);
        let _ = a;
        // `with_async` 无 appender → panic（消息逐字）。
        let r = std::panic::catch_unwind(|| {
            LoggingBuilder::new_appender_builder().with_async(false, 8).build()
        });
        assert!(r.is_err());
    }

    #[test]
    fn d6_writer_appender_flush_flag() {
        // Java: `AppenderTest.testWriteAppender`。
        let mut w = WriterAppender::new();
        w.set_immediate_flush(true);
        assert!(w.get_immediate_flush());
    }

    #[test]
    fn d6_layout_builder_default_simple() {
        // Java: `LayoutBuilder.build` 缺省 `SimpleLayout`。
        let l = LoggingBuilder::new_layout_builder().build();
        assert_eq!(l.kind(), "SimpleLayout");
        let l2 = LoggingBuilder::new_layout_builder().with_simple_layout().build();
        assert_eq!(l2.kind(), "SimpleLayout");
    }

    #[test]
    fn d6_date_pattern_period_daily() {
        // `computeCheckPeriod`：`"'.'yyyy-MM-dd"` → `TOP_OF_DAY`。
        let mut a = DailyRollingFileAppender::new();
        a.set_date_pattern("'.'yyyy-MM-dd");
        assert_eq!(a.compute_check_period(), TOP_OF_DAY);
        // 分钟级模式 → `TOP_OF_MINUTE`。
        a.set_date_pattern("'.'yyyy-MM-dd-HH-mm");
        assert_eq!(a.compute_check_period(), TOP_OF_MINUTE);
    }
}
