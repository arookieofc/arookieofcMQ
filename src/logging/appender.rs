//! Java: `logging/inner/Appender.java` 全文（tag `rocketmq-all-4.9.2`，17-234 行）。
//!
//! OUR DEVIATIONS：`LINE_SEP`（29 行）固定 `"\r\n"`（平台相关偏离——见包注记）；
//! `finalize`（37-47 行，GC 析构）不移植（Rust `Drop` 由各实现按需承担）；
//! `handleError(String, Exception, int)`（98-107 行）的 `InterruptedIOException` /
//! `InterruptedException` 中断恢复 → `handle_error(&mut self, msg, code)`
//!（调用方传入已渲染文本）；`Enumeration/Vector` → `Vec` + 索引快照；
//! `Appender` 为对象安全 trait（`Box<dyn Appender>` 进管道），共有字段由
//! [`AppenderBase`] 承载。

use super::logging_event::LoggingEvent;
use super::sys_logger::SysLogger;

/// Java: 错误码四件套（22-25 行）。
pub const CODE_WRITE_FAILURE: i32 = 1;
pub const CODE_FLUSH_FAILURE: i32 = 2;
pub const CODE_CLOSE_FAILURE: i32 = 3;
pub const CODE_FILE_OPEN_FAILURE: i32 = 4;

/// Java: `LINE_SEP`（29 行；固定 `"\r\n"`——见文件注记）。
pub const LINE_SEP: &str = "\r\n";

/// `Appender` 共有字段（`Appender.java:31-41`：`firstTime/layout/name/closed`）。
#[derive(Default)]
pub struct AppenderBase {
    /// Java: `layout`（35 行）。
    pub layout: Option<Box<dyn super::layout::Layout>>,
    /// Java: `name`（37 行）。
    pub name: Option<String>,
    /// Java: `closed`（39 行）。
    pub closed: bool,
    /// Java: `firstTime`（31 行；`handleError` 仅首错上报）。
    pub first_time: bool,
}

impl AppenderBase {
    /// 新基座（`firstTime=true`，Java 字段初值 31 行）。
    pub fn new() -> Self {
        Self {
            first_time: true,
            ..Default::default()
        }
    }
}

/// Java: `Appender`（27-130 行；抽象类 → 对象安全 trait）。
pub trait Appender: Send {
    /// Java: `abstract append(LoggingEvent)`（48 行）。
    fn append_event(&mut self, event: &LoggingEvent);

    /// Java: `doAppend`（60-65 行）：已关闭 → `SysLogger.error` 并返回。
    fn do_append(&mut self, event: &LoggingEvent) {
        if self.is_closed() {
            SysLogger::error(&format!(
                "Attempted to append to closed appender named [{}].",
                self.name().unwrap_or_default()
            ));
            return;
        }
        self.append_event(event);
    }

    /// Java: `getLayout`（50-52 行）缺失的布局种类观测（`instanceof` 投影）。
    fn layout_kind(&self) -> Option<&'static str>;

    /// Java: `getName`（54-56 行）。
    fn name(&self) -> Option<&str>;

    /// Java: `setName`（74-76 行）。
    fn set_name(&mut self, name: String);

    /// Java: `setLayout`（70-72 行）。
    fn set_layout(&mut self, layout: Box<dyn super::layout::Layout>);

    /// Java: `close`（抽象，`close()`）。
    fn close(&mut self);

    /// 关闭态观测（`closed` 字段，39 行）。
    fn is_closed(&self) -> bool;

    /// Java: `handleError(String, Exception, int)`（98-107 行；中断恢复分支略——已注）。
    fn handle_error(&mut self, message: &str, code: i32);

    /// Java: `handleError(String)`（109-114 行）。
    fn handle_error_simple(&mut self, message: &str);

    /// 管道成员判定（`Logger.closeNestedAppenders` 的 `instanceof` 投影；
    /// `AsyncAppender` 重写为 `true`）。
    fn is_pipeline(&self) -> bool {
        false
    }

    /// `instanceof` 投影（`AppenderTest` 的向下转型；各实现返回 `self`）。
    fn as_any(&self) -> &dyn std::any::Any;
}

/// Java: `Appender.AppenderPipeline`（116-130 行）+ `AppenderPipelineImpl`
///（132-234 行；`Vector` → `Vec<Box<dyn Appender>>`，`Enumeration` → 索引快照）。
#[derive(Default)]
pub struct AppenderPipeline {
    appenders: Vec<Box<dyn Appender>>,
}

impl AppenderPipeline {
    /// 空管道。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `addAppender`（137-145 行；`null` 跳过 → `Option` 调用方约束，
    /// 此处恒 `Some`；去重按指针恒等，此处按名去重已注）。
    pub fn add_appender(&mut self, new_appender: Box<dyn Appender>) {
        let name = new_appender.name().map(str::to_string);
        if let Some(n) = &name {
            if self.appenders.iter().any(|a| a.name() == Some(n.as_str())) {
                return;
            }
        }
        self.appenders.push(new_appender);
    }

    /// Java: `appendLoopOnAppenders`（147-160 行）：返回写入数。
    pub fn append_loop_on_appenders(&mut self, event: &LoggingEvent) -> usize {
        let mut size = 0;
        for a in self.appenders.iter_mut() {
            a.do_append(event);
            size += 1;
        }
        size
    }

    /// Java: `getAllAppenders`（162-168 行；`null` → 空快照，已注）。
    pub fn appender_names(&self) -> Vec<String> {
        self.appenders
            .iter()
            .filter_map(|a| a.name().map(str::to_string))
            .collect()
    }

    /// 管道长度（测试观测口）。
    pub fn len(&self) -> usize {
        self.appenders.len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.appenders.is_empty()
    }

    /// Java: `getAppender(String)`（170-183 行；缺失 → `None`）。
    pub fn get_appender(&self, name: &str) -> Option<&dyn Appender> {
        self.appenders
            .iter()
            .find(|a| a.name() == Some(name))
            .map(|a| a.as_ref())
    }

    /// Java: `isAttached(Appender)`（185-197 行；按名判定，已注）。
    pub fn is_attached(&self, name: &str) -> bool {
        self.appenders.iter().any(|a| a.name() == Some(name))
    }

    /// Java: `removeAllAppenders`（199-209 行）：逐个 `close` 后清空。
    pub fn remove_all_appenders(&mut self) {
        for a in self.appenders.iter_mut() {
            a.close();
        }
        self.appenders.clear();
    }

    /// Java: `removeAppender(Appender)`（211-216 行；按名移除）。
    pub fn remove_appender(&mut self, name: &str) {
        if let Some(i) = self
            .appenders
            .iter()
            .position(|a| a.name() == Some(name))
        {
            self.appenders.remove(i);
        }
    }

    /// 可变遍历（`closeNestedAppenders` 用）。
    pub fn iter_mut(&mut self) -> std::slice::IterMut<'_, Box<dyn Appender>> {
        self.appenders.iter_mut()
    }
}
