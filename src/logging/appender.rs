//! Java: `logging/inner/Appender.java` 全文（tag `rocketmq-all-4.9.2`，25-227 行）。
//!
//! OUR DEVIATIONS：`LINE_SEP`（32 行）固定 `"\r\n"`（平台相关偏离——见包注记）；
//! `finalize`（46-59 行，GC 析构）不移植（Rust `Drop` 由各实现按需承担）；
//! `handleError(String, Exception, int)`（89-98 行）的 `InterruptedIOException` /
//! `InterruptedException` 中断恢复 → `handle_error(&mut self, msg, code)`
//!（调用方传入已渲染文本）；`Enumeration/Vector` → `Vec` + 索引快照；
//! `Appender` 为对象安全 trait（`Box<dyn Appender>` 进管道），共有字段由
//! [`AppenderBase`] 承载。

use super::logging_event::LoggingEvent;
use super::sys_logger::SysLogger;

/// Java: 错误码四件套（28-31 行）。
pub const CODE_WRITE_FAILURE: i32 = 1;
pub const CODE_FLUSH_FAILURE: i32 = 2;
pub const CODE_CLOSE_FAILURE: i32 = 3;
pub const CODE_FILE_OPEN_FAILURE: i32 = 4;

/// Java: `LINE_SEP`（32 行；固定 `"\r\n"`——见文件注记）。
pub const LINE_SEP: &str = "\r\n";

/// `Appender` 共有字段（`Appender.java:31-41`：`firstTime/layout/name/closed`）。
#[derive(Default)]
pub struct AppenderBase {
    /// Java: `layout`（37 行）。
    pub layout: Option<Box<dyn super::layout::Layout>>,
    /// Java: `name`（39 行）。
    pub name: Option<String>,
    /// Java: `closed`（41 行）。
    pub closed: bool,
    /// Java: `firstTime`（34 行；`handleError` 仅首错上报）。
    pub first_time: bool,
}

impl AppenderBase {
    /// 新基座（`firstTime=true`，Java 字段初值 34 行）。
    pub fn new() -> Self {
        Self {
            first_time: true,
            ..Default::default()
        }
    }
}

/// 对象恒等判定（Java `a == appender` / `Vector.contains/removeElement` 的引用语义：
/// 无 `Appender` 实现覆写 `equals`，恒等即引用相等；此处比数据地址，存活对象地址互异）。
fn same_appender(a: &dyn Appender, b: &dyn Appender) -> bool {
    std::ptr::addr_eq(a as *const dyn Appender, b as *const dyn Appender)
}

/// Java: `Appender`（25-103 行；抽象类 → 对象安全 trait）。
pub trait Appender: Send {
    /// Java: `abstract append(LoggingEvent)`（45 行）。
    fn append_event(&mut self, event: &LoggingEvent);

    /// Java: `doAppend`（69-75 行）：已关闭 → `SysLogger.error` 并返回。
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

    /// Java: `getLayout`（61-63 行）缺失的布局种类观测（`instanceof` 投影）。
    fn layout_kind(&self) -> Option<&'static str>;

    /// Java: `getName`（55-57 行）。
    fn name(&self) -> Option<&str>;

    /// Java: `setName`（81-83 行）。
    fn set_name(&mut self, name: String);

    /// Java: `setLayout`（77-79 行）。
    fn set_layout(&mut self, layout: Box<dyn super::layout::Layout>);

    /// Java: `close`（抽象，`close()`）。
    fn close(&mut self);

    /// 关闭态观测（`closed` 字段，39 行）。
    fn is_closed(&self) -> bool;

    /// Java: `handleError(String, Exception, int)`（87-95 行；中断恢复分支略——已注）。
    fn handle_error(&mut self, message: &str, code: i32);

    /// Java: `handleError(String)`（97-102 行）。
    fn handle_error_simple(&mut self, message: &str);

    /// 管道成员判定（`Logger.closeNestedAppenders` 的 `instanceof` 投影；
    /// `AsyncAppender` 重写为 `true`）。
    fn is_pipeline(&self) -> bool {
        false
    }

    /// `instanceof` 投影（`AppenderTest` 的向下转型；各实现返回 `self`）。
    fn as_any(&self) -> &dyn std::any::Any;
}

/// Java: `Appender.AppenderPipeline`（105-121 行）+ `AppenderPipelineImpl`
///（123-227 行；`Vector` → `Vec<Box<dyn Appender>>`，`Enumeration` → 索引快照）。
#[derive(Default)]
pub struct AppenderPipeline {
    appenders: Vec<Box<dyn Appender>>,
}

impl AppenderPipeline {
    /// 空管道。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `addAppender`（128-139 行；`null` 跳过 → `Option` 调用方约束，
    /// 此处恒 `Some`；`contains` 经 `equals` 判定——无 `Appender` 实现覆写
    /// `equals`，即引用恒等去重。Rust 以 `Box` 移交所有权，同一堆对象无法
    /// 加入两次，去重分支恒不可达；同名不同对象共存（Java 同然），故直接追加）。
    pub fn add_appender(&mut self, new_appender: Box<dyn Appender>) {
        self.appenders.push(new_appender);
    }

    /// Java: `appendLoopOnAppenders`（141-153 行）：返回写入数。
    pub fn append_loop_on_appenders(&mut self, event: &LoggingEvent) -> usize {
        let mut size = 0;
        for a in self.appenders.iter_mut() {
            a.do_append(event);
            size += 1;
        }
        size
    }

    /// Java: `getAllAppenders`（155-161 行；`null` → 空快照，已注）。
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

    /// Java: `getAppender(String)`（163-177 行；首个同名者，缺失 → `None`）。
    pub fn get_appender(&self, name: &str) -> Option<&dyn Appender> {
        self.appenders
            .iter()
            .find(|a| a.name() == Some(name))
            .map(|a| a.as_ref())
    }

    /// Java: `isAttached(Appender)`（179-193 行）：`a == appender` 引用恒等。
    pub fn is_attached_appender(&self, appender: &dyn Appender) -> bool {
        self.appenders
            .iter()
            .any(|a| same_appender(a.as_ref(), appender))
    }

    /// 按名存在性（`getAppender(String) != null` 的 bool 投影，163-177 行；
    /// Java `isAttached` 本体只收对象——见 `is_attached_appender`）。
    pub fn is_attached(&self, name: &str) -> bool {
        self.appenders.iter().any(|a| a.name() == Some(name))
    }

    /// Java: `removeAllAppenders`（195-205 行）：逐个 `close` 后清空。
    pub fn remove_all_appenders(&mut self) {
        for a in self.appenders.iter_mut() {
            a.close();
        }
        self.appenders.clear();
    }

    /// Java: `removeAppender(Appender)`（207-212 行）：`removeElement` 经
    /// `equals` 定位——即引用恒等移除；无匹配则无操作。
    pub fn remove_appender_obj(&mut self, appender: &dyn Appender) {
        if let Some(i) = self
            .appenders
            .iter()
            .position(|a| same_appender(a.as_ref(), appender))
        {
            self.appenders.remove(i);
        }
    }

    /// Java: `removeAppender(String)`（214-225 行；首个同名者，无匹配则无操作）。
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::layout::Layout;

    /// 同名探针（以 `id` 区分实例）。
    struct Probe {
        base: AppenderBase,
        id: u32,
    }

    impl Probe {
        fn named(name: &str, id: u32) -> Self {
            let mut base = AppenderBase::new();
            base.name = Some(name.to_string());
            Self { base, id }
        }
    }

    impl Appender for Probe {
        fn append_event(&mut self, _event: &LoggingEvent) {}

        fn layout_kind(&self) -> Option<&'static str> {
            None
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
            self.base.closed = true;
        }

        fn is_closed(&self) -> bool {
            self.base.closed
        }

        fn handle_error(&mut self, _message: &str, _code: i32) {}

        fn handle_error_simple(&mut self, _message: &str) {}

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    fn probe_id(a: &dyn Appender) -> u32 {
        a.as_any().downcast_ref::<Probe>().unwrap().id
    }

    #[test]
    fn warehouse_pipeline_identity_coexistence() {
        // Java: `AppenderPipelineImpl.addAppender`（128-139 行）`contains` 经
        // `equals`（无覆写即引用恒等）去重——同名不同对象共存；
        // `isAttached(Appender)`（179-193 行）按引用恒等（旧实现按名判 true）。
        let mut p = AppenderPipeline::new();
        p.add_appender(Box::new(Probe::named("dup", 1)));
        let other = Probe::named("dup", 2);
        assert!(!p.is_attached_appender(&other));
        p.add_appender(Box::new(Probe::named("dup", 2)));
        assert_eq!(p.len(), 2);
        // `getAppender(String)`（163-177 行）返回对象：首个同名者。
        assert_eq!(probe_id(p.get_appender("dup").expect("object return")), 1);
        assert!(p.get_appender("missing").is_none());
    }

    #[test]
    fn warehouse_pipeline_identity_removal() {
        // Java: `removeAppender(Appender)`（207-212 行）按恒等移除，
        // 无匹配则无操作（旧按名实现会误删首个）；
        // `removeAppender(String)`（214-225 行）删首个同名者。
        let mut p = AppenderPipeline::new();
        p.add_appender(Box::new(Probe::named("dup", 1)));
        p.add_appender(Box::new(Probe::named("dup", 2)));
        let stranger = Probe::named("dup", 99);
        p.remove_appender_obj(&stranger);
        assert_eq!(p.len(), 2);
        p.remove_appender("dup");
        assert_eq!(p.len(), 1);
        assert_eq!(probe_id(p.get_appender("dup").expect("second remains")), 2);
    }
}
