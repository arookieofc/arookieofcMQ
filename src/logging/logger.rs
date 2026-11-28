//! Java: `logging/inner/Logger.java` 全文（tag `rocketmq-all-4.9.2`，18-467 行）。
//!
//! OUR DEVIATIONS：`Hashtable<CategoryKey, Object>`（`Logger.java`
//! 内 279 行）→ `Mutex<BTreeMap<String, RepoEntry>>`（D2/D4 Map 选型冻结；
//! `CategoryKey` 的 `hashCache` 恒 `String` 哈希——`BTreeMap` 无需哈希，已注）；
//! `ProvisionNode extends Vector<Logger>`（269-275 行）→ `RepoEntry::Provision(Vec<Arc<Logger>>)`；
//! `synchronized` 方法 → `Mutex`（`callAppenders` 逐 logger 加锁，
//! Java 68-85 行同为逐 logger `synchronized`）；`Enumeration` → `Vec` 快照；
//! 全局仓 `static final REPOSITORY`（29 行）→ `OnceLock`。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use super::appender::{Appender, AppenderPipeline};
use super::level::Level;
use super::logging_event::LoggingEvent;
use super::sys_logger::SysLogger;

/// 仓条目（`Hashtable` 值域：`Logger | ProvisionNode`，见 `getLogger` 321-344 行）。
enum RepoEntry {
    Logger(Arc<Logger>),
    Provision(Vec<Arc<Logger>>),
}

/// Java: `Logger`（25-467 行；嵌套接口/内部类见下）。
pub struct Logger {
    /// Java: `name`（35 行）。
    name: String,
    /// Java: `level`（37 行；`volatile` → `Mutex<Option<Level>>`）。
    level: Mutex<Option<Level>>,
    /// Java: `parent`（39 行）。
    parent: Mutex<Option<Arc<Logger>>>,
    /// Java: `appenderPipeline`（41 行）。
    pipeline: Mutex<AppenderPipeline>,
    /// Java: `additive`（43 行；初值 `true`）。
    additive: Mutex<bool>,
}

impl Logger {
    /// Java: 私有构造（45-47 行）。
    fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            level: Mutex::new(None),
            parent: Mutex::new(None),
            pipeline: Mutex::new(AppenderPipeline::new()),
            additive: Mutex::new(true),
        }
    }

    /// Java: `getLogger(String)`（49-51 行）。
    pub fn get_logger(name: &str) -> Arc<Logger> {
        repository().get_logger(name)
    }

    /// Java: `getLogger(Class)`（53-55 行；类名 → 其名）。
    pub fn get_logger_for(class_name: &str) -> Arc<Logger> {
        repository().get_logger(class_name)
    }

    /// Java: `getRootLogger`（57-59 行）。
    pub fn get_root_logger() -> Arc<Logger> {
        repository().root()
    }

    /// Java: `getRepository`（31-33 行）。
    pub fn repository_snapshot() -> Vec<String> {
        repository().current_logger_names()
    }

    /// Java: `getName`（169-171 行）。
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Java: `getLevel`（173-175 行）。
    pub fn level(&self) -> Option<Level> {
        *self.level.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Java: `setLevel`（225-227 行）。
    pub fn set_level(&self, level: Level) {
        *self.level.lock().unwrap_or_else(|e| e.into_inner()) = Some(level);
    }

    /// Java: `setAdditivity`（221-223 行）。
    pub fn set_additivity(&self, additive: bool) {
        *self.additive.lock().unwrap_or_else(|e| e.into_inner()) = additive;
    }

    /// Java: `getEffectiveLevel`（160-167 行；祖先链首个非空）。
    pub fn effective_level(&self) -> Option<Level> {
        if let Some(l) = *self.level.lock().unwrap_or_else(|e| e.into_inner()) {
            return Some(l);
        }
        let mut next = self.parent.lock().unwrap_or_else(|e| e.into_inner()).clone();
        while let Some(l) = next {
            if let Some(lv) = *l.level.lock().unwrap_or_else(|e| e.into_inner()) {
                return Some(lv);
            }
            next = l.parent.lock().unwrap_or_else(|e| e.into_inner()).clone();
        }
        None
    }

    /// Java: `addAppender`（61-66 行；`synchronized`）。
    pub fn add_appender(&self, appender: Box<dyn Appender>) {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .add_appender(appender);
    }

    /// Java: `removeAppender(Appender)`（207-212 行；引用恒等移除）。
    pub fn remove_appender_obj(&self, appender: &dyn Appender) {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_appender_obj(appender);
    }

    /// Java: `removeAppender(String)`（214-219 行；首个同名者）。
    pub fn remove_appender(&self, name: &str) {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_appender(name);
    }

    /// Java: `removeAllAppenders`（200-205 行）。
    pub fn remove_all_appenders(&self) {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_all_appenders();
    }

    /// Java: `getAppender(String)`（152-158 行）的对象返回投影：管道持 `Mutex`
    /// 守卫，借出引用无法跨锁返回，故以闭包在锁内接对象（`None` = 缺失）。
    /// 闭包内不得回調本 `Logger` 的管道方法（锁已持有，会死锁）；`&dyn Appender`
    /// 的 `&self` 观测（`name/layout_kind/as_any`）可直接用。
    pub fn with_appender<R>(&self, name: &str, f: impl FnOnce(Option<&dyn Appender>) -> R) -> R {
        let pipeline = self.pipeline.lock().unwrap_or_else(|e| e.into_inner());
        f(pipeline.get_appender(name))
    }

    /// 按名存在性（`getAppender(String) != null` 的 bool 投影，152-158 行）。
    pub fn has_appender(&self, name: &str) -> bool {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_attached(name)
    }

    /// Java: `isAttached(Appender)`（196-198 行；`appender/pipeline` 任一缺席 → `false`）。
    pub fn is_attached_appender(&self, appender: &dyn Appender) -> bool {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_attached_appender(appender)
    }

    /// 按名 `is_attached` 别名（Java `isAttached` 本体只收对象，
    /// 196-198 行——见 `is_attached_appender`）。
    pub fn is_attached(&self, name: &str) -> bool {
        self.has_appender(name)
    }

    /// Java: `callAppenders`（68-85 行）：自身起沿父链上行，
    /// `additive=false` 处截断；零写入 → 仓警告。
    pub fn call_appenders(&self, event: &LoggingEvent) {
        let mut writes = 0;
        // 自身管道（Java `for (Logger logger = this; ...)` 首项）。
        writes += self
            .pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .append_loop_on_appenders(event);
        if !*self.additive.lock().unwrap_or_else(|e| e.into_inner()) {
            if writes == 0 {
                repository().emit_no_appender_warning(&self.name);
            }
            return;
        }
        // 父链（逐 logger 加锁，与 Java `synchronized(logger)` 一致）。
        let mut next = self.parent.lock().unwrap_or_else(|e| e.into_inner()).clone();
        while let Some(l) = next {
            let additive = *l.additive.lock().unwrap_or_else(|e| e.into_inner());
            writes += l
                .pipeline
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .append_loop_on_appenders(event);
            if !additive {
                break;
            }
            next = l.parent.lock().unwrap_or_else(|e| e.into_inner()).clone();
        }
        if writes == 0 {
            repository().emit_no_appender_warning(&self.name);
        }
    }

    /// Java: `closeNestedAppenders`（87-97 行；管道成员才 `close`）。
    pub fn close_nested_appenders(&self) {
        let mut p = self.pipeline.lock().unwrap_or_else(|e| e.into_inner());
        for a in p.iter_mut() {
            if a.is_pipeline() {
                a.close();
            }
        }
    }

    /// Java: `forcedLog`（139-141 行）。
    pub fn forced_log(&self, level: Level, message: &str, throwable: Option<String>) {
        let event = LoggingEvent::now(
            "org.apache.rocketmq.logging.inner.Logger",
            &self.name,
            level,
            message,
            throwable.map(super::logging_event::ThrowableInfo::new),
        );
        self.call_appenders(&event);
    }

    /// Java: `debug(Object)`（99-106 行）。
    pub fn debug(&self, message: &str) {
        if repository().is_disabled(Level::DEBUG.to_int()) {
            return;
        }
        if let Some(eff) = self.effective_level() {
            if Level::DEBUG.is_greater_or_equal(&eff) {
                self.forced_log(Level::DEBUG, message, None);
            }
        }
    }

    /// Java: `debug(Object, Throwable)`（109-116 行）。
    pub fn debug_err(&self, message: &str, throwable: &str) {
        if repository().is_disabled(Level::DEBUG.to_int()) {
            return;
        }
        if let Some(eff) = self.effective_level() {
            if Level::DEBUG.is_greater_or_equal(&eff) {
                self.forced_log(Level::DEBUG, message, Some(throwable.to_string()));
            }
        }
    }

    /// Java: `info(Object)`（178-185 行）。
    pub fn info(&self, message: &str) {
        if repository().is_disabled(Level::INFO.to_int()) {
            return;
        }
        if let Some(eff) = self.effective_level() {
            if Level::INFO.is_greater_or_equal(&eff) {
                self.forced_log(Level::INFO, message, None);
            }
        }
    }

    /// Java: `info(Object, Throwable)`（187-194 行）。
    pub fn info_err(&self, message: &str, throwable: &str) {
        if repository().is_disabled(Level::INFO.to_int()) {
            return;
        }
        if let Some(eff) = self.effective_level() {
            if Level::INFO.is_greater_or_equal(&eff) {
                self.forced_log(Level::INFO, message, Some(throwable.to_string()));
            }
        }
    }

    /// Java: `warn(Object)`（229-237 行）。
    pub fn warn(&self, message: &str) {
        if repository().is_disabled(Level::WARN.to_int()) {
            return;
        }
        if let Some(eff) = self.effective_level() {
            if Level::WARN.is_greater_or_equal(&eff) {
                self.forced_log(Level::WARN, message, None);
            }
        }
    }

    /// Java: `warn(Object, Throwable)`（239-246 行）。
    pub fn warn_err(&self, message: &str, throwable: &str) {
        if repository().is_disabled(Level::WARN.to_int()) {
            return;
        }
        if let Some(eff) = self.effective_level() {
            if Level::WARN.is_greater_or_equal(&eff) {
                self.forced_log(Level::WARN, message, Some(throwable.to_string()));
            }
        }
    }

    /// Java: `error(Object)`（119-126 行）。
    pub fn error(&self, message: &str) {
        if repository().is_disabled(Level::ERROR.to_int()) {
            return;
        }
        if let Some(eff) = self.effective_level() {
            if Level::ERROR.is_greater_or_equal(&eff) {
                self.forced_log(Level::ERROR, message, None);
            }
        }
    }

    /// Java: `error(Object, Throwable)`（128-136 行）。
    pub fn error_err(&self, message: &str, throwable: &str) {
        if repository().is_disabled(Level::ERROR.to_int()) {
            return;
        }
        if let Some(eff) = self.effective_level() {
            if Level::ERROR.is_greater_or_equal(&eff) {
                self.forced_log(Level::ERROR, message, Some(throwable.to_string()));
            }
        }
    }
}

/// Java: `Logger.RootLogger`（460-466 行；名 `"root"` + `DEBUG`）。
pub struct RootLogger;

impl RootLogger {
    /// 建根（仓初始化用）。
    pub fn new() -> Logger {
        let root = Logger::new("root");
        *root.level.lock().unwrap_or_else(|e| e.into_inner()) = Some(Level::DEBUG);
        root
    }
}

/// Java: `DefaultLoggerRepository`（277-458 行）。
pub struct DefaultLoggerRepository {
    table: Mutex<BTreeMap<String, RepoEntry>>,
    root: Arc<Logger>,
    log_level_int: Mutex<i32>,
    log_level: Mutex<Level>,
    emitted_no_appender_warning: Mutex<bool>,
}

impl DefaultLoggerRepository {
    fn new() -> Self {
        let root = Arc::new(RootLogger::new());
        Self {
            table: Mutex::new(BTreeMap::new()),
            root,
            log_level_int: Mutex::new(Level::ALL.to_int()),
            log_level: Mutex::new(Level::ALL),
            emitted_no_appender_warning: Mutex::new(false),
        }
    }

    /// Java: `getRootLogger`（365-367 行）。
    pub fn root(&self) -> Arc<Logger> {
        Arc::clone(&self.root)
    }

    /// Java: `isDisabled`（369-371 行）。
    pub fn is_disabled(&self, level: i32) -> bool {
        *self.log_level_int.lock().unwrap_or_else(|e| e.into_inner()) > level
    }

    /// Java: `setLogLevel`（309-314 行）。
    pub fn set_log_level(&self, level: Level) {
        *self.log_level_int.lock().unwrap_or_else(|e| e.into_inner()) = level.to_int();
        *self.log_level.lock().unwrap_or_else(|e| e.into_inner()) = level;
    }

    /// Java: `getLogLevel`（316-318 行）。
    pub fn log_level(&self) -> Level {
        *self.log_level.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Java: `emitNoAppenderWarning`（292-298 行；仅首告）。
    pub fn emit_no_appender_warning(&self, name: &str) {
        let mut flag = self
            .emitted_no_appender_warning
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !*flag {
            SysLogger::warn(&format!("No appenders could be found for logger ({name})."));
            SysLogger::warn("Please initialize the logger system properly.");
            *flag = true;
        }
    }

    /// Java: `exists`（300-307 行）。
    pub fn exists(&self, name: &str) -> Option<Arc<Logger>> {
        match self.table.lock().unwrap_or_else(|e| e.into_inner()).get(name) {
            Some(RepoEntry::Logger(l)) => Some(Arc::clone(l)),
            _ => None,
        }
    }

    /// Java: `getCurrentLoggers`（350-362 行；`Logger` 条目快照）。
    pub fn current_logger_names(&self) -> Vec<String> {
        self.table
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|(k, v)| match v {
                RepoEntry::Logger(_) => Some(k.clone()),
                _ => None,
            })
            .collect()
    }

    /// Java: `getLogger`（321-344 行）。
    pub fn get_logger(&self, name: &str) -> Arc<Logger> {
        let mut t = self.table.lock().unwrap_or_else(|e| e.into_inner());
        match t.remove(name) {
            None => {
                let logger = Arc::new(Logger::new(name));
                Self::update_parents_locked(&mut t, &self.root, &logger);
                t.insert(name.to_string(), RepoEntry::Logger(Arc::clone(&logger)));
                logger
            }
            Some(RepoEntry::Logger(l)) => {
                t.insert(name.to_string(), RepoEntry::Logger(Arc::clone(&l)));
                l
            }
            Some(RepoEntry::Provision(pn)) => {
                let logger = Arc::new(Logger::new(name));
                Self::update_children(&logger, &pn);
                Self::update_parents_locked(&mut t, &self.root, &logger);
                t.insert(name.to_string(), RepoEntry::Logger(Arc::clone(&logger)));
                logger
            }
        }
    }

    /// Java: `makeNewLoggerInstance`（346-348 行）→ `Logger::new` 内联。

    /// Java: `updateParents`（389-416 行）。
    fn update_parents_locked(
        t: &mut BTreeMap<String, RepoEntry>,
        root: &Arc<Logger>,
        cat: &Arc<Logger>,
    ) {
        let name = cat.name.clone();
        let mut parent_found = false;
        // `for (i = lastIndexOf('.'); i >= 0; i = lastIndexOf('.', i-1))`。
        let mut opt = name.rfind('.');
        while let Some(idx) = opt {
            let substr = &name[..idx];
            match t.remove(substr) {
                None => {
                    t.insert(
                        substr.to_string(),
                        RepoEntry::Provision(vec![Arc::clone(cat)]),
                    );
                }
                Some(RepoEntry::Logger(parent)) => {
                    *cat.parent.lock().unwrap_or_else(|e| e.into_inner()) = Some(parent);
                    parent_found = true;
                    break;
                }
                Some(RepoEntry::Provision(mut pn)) => {
                    pn.push(Arc::clone(cat));
                    t.insert(substr.to_string(), RepoEntry::Provision(pn));
                }
            }
            opt = substr.rfind('.');
        }
        if !parent_found {
            *cat.parent.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(root));
        }
    }

    /// Java: `updateChildren`（418-428 行）。
    fn update_children(logger: &Arc<Logger>, pn: &[Arc<Logger>]) {
        for l in pn {
            let parent_name = l
                .parent
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .map(|p| p.name.clone())
                .unwrap_or_default();
            // `if (!l.parent.name.startsWith(logger.name))`。
            if !parent_name.starts_with(&logger.name) {
                let grand = l
                    .parent
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                *logger.parent.lock().unwrap_or_else(|e| e.into_inner()) = grand;
                *l.parent.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(logger));
            }
        }
    }

    /// Java: `shutdown`（374-386 行）。
    pub fn shutdown(&self) {
        self.root.close_nested_appenders();
        let names = self.current_logger_names();
        for n in &names {
            if let Some(l) = self.exists(n) {
                l.close_nested_appenders();
            }
        }
        self.root
            .pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_all_appenders();
    }
}

fn repository() -> &'static DefaultLoggerRepository {
    static REPO: OnceLock<DefaultLoggerRepository> = OnceLock::new();
    REPO.get_or_init(DefaultLoggerRepository::new)
}

/// 仓级 `shutdown` 快捷（`InnerLoggerFactory.shutdown` 通道）。
pub fn shutdown_repository() {
    repository().shutdown();
}

#[cfg(test)]
mod tests {
    use super::super::appender::{Appender, AppenderBase};
    use super::super::layout::Layout;
    use super::*;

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

    #[test]
    fn warehouse_logger_identity_and_object_getter() {
        // Java: `Logger.getAppender(String)`（152-158 行）返回对象；
        // `isAttached(Appender)`（196-198 行）按恒等；
        // `removeAppender(Appender)`（207-212 行）按恒等移除；
        // `removeAppender(String)`（214-219 行）删首个同名者。
        let logger = Logger::get_logger("warehouse-logger-identity");
        logger.add_appender(Box::new(Probe::named("dup", 1)));
        // 未加入的同名实例恒等判定为 false（旧按名实现误判 true）。
        let other = Probe::named("dup", 2);
        assert!(!logger.is_attached_appender(&other));
        logger.add_appender(Box::new(Probe::named("dup", 2)));
        // 对象返回：首个同名者；缺失 → None。
        let first_id = logger.with_appender("dup", |o| {
            o.expect("object return")
                .as_any()
                .downcast_ref::<Probe>()
                .unwrap()
                .id
        });
        assert_eq!(first_id, 1);
        assert!(logger.with_appender("missing", |o| o.is_none()));
        // 恒等移除：不同实例无操作（旧按名实现会误删首个）。
        logger.remove_appender_obj(&other);
        let still_first = logger.with_appender("dup", |o| {
            o.expect("still present")
                .as_any()
                .downcast_ref::<Probe>()
                .unwrap()
                .id
        });
        assert_eq!(still_first, 1);
        // 按名移除删首个，次者顶上。
        logger.remove_appender("dup");
        let second_id = logger.with_appender("dup", |o| {
            o.expect("second remains")
                .as_any()
                .downcast_ref::<Probe>()
                .unwrap()
                .id
        });
        assert_eq!(second_id, 2);
        logger.remove_all_appenders();
    }
}
