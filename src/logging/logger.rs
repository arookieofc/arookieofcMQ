//! Java: `logging/inner/Logger.java` 全文（tag `rocketmq-all-4.9.2`，17-467 行）。
//!
//! OUR DEVIATIONS：`Hashtable<CategoryKey, Object>`（`DefaultLoggerRepository.java`
//! 内 330 行）→ `Mutex<BTreeMap<String, RepoEntry>>`（D2/D4 Map 选型冻结；
//! `CategoryKey` 的 `hashCache` 恒 `String` 哈希——`BTreeMap` 无需哈希，已注）；
//! `ProvisionNode extends Vector<Logger>`（290-296 行）→ `RepoEntry::Provision(Vec<Arc<Logger>>)`；
//! `synchronized` 方法 → `Mutex`（`callAppenders` 逐 logger 加锁，
//! Java 74-89 行同为逐 logger `synchronized`）；`Enumeration` → `Vec` 快照；
//! 全局仓 `static final REPOSITORY`（37 行）→ `OnceLock`。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use super::appender::{Appender, AppenderPipeline};
use super::level::Level;
use super::logging_event::LoggingEvent;
use super::sys_logger::SysLogger;

/// 仓条目（`Hashtable` 值域：`Logger | ProvisionNode`，见 `getLogger` 340-363 行）。
enum RepoEntry {
    Logger(Arc<Logger>),
    Provision(Vec<Arc<Logger>>),
}

/// Java: `Logger`（41-260 行）。
pub struct Logger {
    /// Java: `name`（43 行）。
    name: String,
    /// Java: `level`（45 行；`volatile` → `Mutex<Option<Level>>`）。
    level: Mutex<Option<Level>>,
    /// Java: `parent`（47 行）。
    parent: Mutex<Option<Arc<Logger>>>,
    /// Java: `appenderPipeline`（49 行）。
    pipeline: Mutex<AppenderPipeline>,
    /// Java: `additive`（51 行；初值 `true`）。
    additive: Mutex<bool>,
}

impl Logger {
    /// Java: 私有构造（53-55 行）。
    fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            level: Mutex::new(None),
            parent: Mutex::new(None),
            pipeline: Mutex::new(AppenderPipeline::new()),
            additive: Mutex::new(true),
        }
    }

    /// Java: `getLogger(String)`（57-59 行）。
    pub fn get_logger(name: &str) -> Arc<Logger> {
        repository().get_logger(name)
    }

    /// Java: `getLogger(Class)`（61-63 行；类名 → 其名）。
    pub fn get_logger_for(class_name: &str) -> Arc<Logger> {
        repository().get_logger(class_name)
    }

    /// Java: `getRootLogger`（65-67 行）。
    pub fn get_root_logger() -> Arc<Logger> {
        repository().root()
    }

    /// Java: `getRepository`（39 行）。
    pub fn repository_snapshot() -> Vec<String> {
        repository().current_logger_names()
    }

    /// Java: `getName`（198-200 行）。
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Java: `getLevel`（202-204 行）。
    pub fn level(&self) -> Option<Level> {
        *self.level.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Java: `setLevel`（242-244 行）。
    pub fn set_level(&self, level: Level) {
        *self.level.lock().unwrap_or_else(|e| e.into_inner()) = Some(level);
    }

    /// Java: `setAdditivity`（238-240 行）。
    pub fn set_additivity(&self, additive: bool) {
        *self.additive.lock().unwrap_or_else(|e| e.into_inner()) = additive;
    }

    /// Java: `getEffectiveLevel`（186-193 行；祖先链首个非空）。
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

    /// Java: `addAppender`（69-74 行；`synchronized`）。
    pub fn add_appender(&self, appender: Box<dyn Appender>) {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .add_appender(appender);
    }

    /// Java: `removeAppender(Appender)`（222-227 行；按名）。
    pub fn remove_appender(&self, name: &str) {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_appender(name);
    }

    /// Java: `removeAllAppenders`（214-220 行）。
    pub fn remove_all_appenders(&self) {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_all_appenders();
    }

    /// Java: `getAppender(String)`（178-184 行）。
    pub fn has_appender(&self, name: &str) -> bool {
        self.pipeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_attached(name)
    }

    /// Java: `isAttached`（246-248 行）。
    pub fn is_attached(&self, name: &str) -> bool {
        self.has_appender(name)
    }

    /// Java: `callAppenders`（76-89 行）：自身起沿父链上行，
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

    /// Java: `closeNestedAppenders`（91-101 行；管道成员才 `close`）。
    pub fn close_nested_appenders(&self) {
        let mut p = self.pipeline.lock().unwrap_or_else(|e| e.into_inner());
        for a in p.iter_mut() {
            if a.is_pipeline() {
                a.close();
            }
        }
    }

    /// Java: `forcedLog`（148-150 行）。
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

    /// Java: `debug(Object)`（104-109 行）。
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

    /// Java: `debug(Object, Throwable)`（112-119 行）。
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

    /// Java: `info(Object)`（163-170 行）。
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

    /// Java: `info(Object, Throwable)`（173-180 行）。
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

    /// Java: `warn(Object)`（247-253 行）。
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

    /// Java: `warn(Object, Throwable)`（255-260 行）。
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

    /// Java: `error(Object)`（122-127 行）。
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

    /// Java: `error(Object, Throwable)`（130-137 行）。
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

/// Java: `DefaultLoggerRepository`（322-458 行）。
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

    /// Java: `getRootLogger`（370-372 行）。
    pub fn root(&self) -> Arc<Logger> {
        Arc::clone(&self.root)
    }

    /// Java: `isDisabled`（374-376 行）。
    pub fn is_disabled(&self, level: i32) -> bool {
        *self.log_level_int.lock().unwrap_or_else(|e| e.into_inner()) > level
    }

    /// Java: `setLogLevel`（346-350 行）。
    pub fn set_log_level(&self, level: Level) {
        *self.log_level_int.lock().unwrap_or_else(|e| e.into_inner()) = level.to_int();
        *self.log_level.lock().unwrap_or_else(|e| e.into_inner()) = level;
    }

    /// Java: `getLogLevel`（352-354 行）。
    pub fn log_level(&self) -> Level {
        *self.log_level.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Java: `emitNoAppenderWarning`（330-335 行；仅首告）。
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

    /// Java: `exists`（337-343 行）。
    pub fn exists(&self, name: &str) -> Option<Arc<Logger>> {
        match self.table.lock().unwrap_or_else(|e| e.into_inner()).get(name) {
            Some(RepoEntry::Logger(l)) => Some(Arc::clone(l)),
            _ => None,
        }
    }

    /// Java: `getCurrentLoggers`（365-377 行；`Logger` 条目快照）。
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

    /// Java: `getLogger`（379-403 行）。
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

    /// Java: `makeNewLoggerInstance`（405-407 行）→ `Logger::new` 内联。

    /// Java: `updateParents`（420-445 行）。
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

    /// Java: `updateChildren`（447-456 行）。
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

    /// Java: `shutdown`（379-391 行）。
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
