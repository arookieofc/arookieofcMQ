//! Java: `broker/filtersrv/`（tag `rocketmq-all-4.9.2`）：
//! `FilterServerManager.java`（167 行）、`FilterServerUtil.java`（42 行，
//! 在 `broker/filtersrv/` 包）。
//!
//! OUR DEVIATIONS：netty `Channel` 键 → `String` 通道标识
//!（`ConcurrentHashMap<Channel, …>` → `Mutex<BTreeMap<String, …>>`，
//! D2/D4 冻结；关闭通道由调用方按返回 id 执行——已注）；
//! `ScheduledExecutorService` 定时（`start` 5s 后每 30s，
//! `FilterServerManager.java:53-64`）→ 调用方驱动（`create_filter_server_commands`
//! 按需取命令，节拍由调用方保持——无后台线程，已注）；
//! `BrokerController/BrokerStartup.configFile` 配置源 → 显式字段；
//! 日志行（`log.info/warn/error`）→ 返回值/调用方日志；
//! `FilterServerUtil.callShell` 的 `waitFor` 后忽略退出码语义保留
//!（`Ok` 仅表示成功 spawn+等待，退出码不判——已注）。

use std::collections::BTreeMap;
use std::process::ExitStatus;
use std::sync::Mutex;

/// Java: `FILTER_SERVER_MAX_IDLE_TIME_MILLS`（`FilterServerManager.java:40`）。
pub const FILTER_SERVER_MAX_IDLE_TIME_MILLS: i64 = 30_000;

/// Java: `FilterServerInfo`（`FilterServerManager.java:147-166`，静态内部类）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterServerInfo {
    /// Java: `filterServerAddr`（148 行）。
    filter_server_addr: String,
    /// Java: `lastUpdateTimestamp`（149 行；毫秒 epoch）。
    last_update_timestamp: i64,
}

impl FilterServerInfo {
    /// 新条目（`registerFilterServer` :106-108 新建分支）。
    pub fn new(addr: impl Into<String>, now_ms: i64) -> Self {
        Self {
            filter_server_addr: addr.into(),
            last_update_timestamp: now_ms,
        }
    }

    /// Java: `getFilterServerAddr`（151-153 行）。
    pub fn filter_server_addr(&self) -> &str {
        &self.filter_server_addr
    }

    /// Java: `getLastUpdateTimestamp`（159-161 行）。
    pub fn last_update_timestamp(&self) -> i64 {
        self.last_update_timestamp
    }
}

/// Java: `FilterServerManager`（`FilterServerManager.java:38-167`；字段 40-47、
/// 构造 49-51，此处以显式配置字段代 `brokerController` 装配——见包注记）。
pub struct FilterServerManager {
    /// Java: `filterServerTable`（42-43 行；`Channel` → 通道 id，见包注记）。
    table: Mutex<BTreeMap<String, FilterServerInfo>>,
    /// Java: `brokerConfig.getFilterServerNums()`（`createFilterServer` :68 取值）。
    filter_server_nums: usize,
    /// Java: `brokerConfig.getRocketmqHome()`（`buildStartCommand` :87/:92 取值）。
    rocketmq_home: String,
    /// Java: `BrokerStartup.configFile`（static，`buildStartCommand` :78 判空；
    /// 此处显式字段）。
    config_file: Option<String>,
    /// Java: `brokerConfig.getNamesrvAddr()`（78-80 行）。
    namesrv_addr: Option<String>,
}

impl FilterServerManager {
    /// 构造（配置显式注入，对应 Java 的 `BrokerController` 读取——见包注记）。
    pub fn new(
        filter_server_nums: usize,
        rocketmq_home: impl Into<String>,
        config_file: Option<String>,
        namesrv_addr: Option<String>,
    ) -> Self {
        Self {
            table: Mutex::new(BTreeMap::new()),
            filter_server_nums,
            rocketmq_home: rocketmq_home.into(),
            config_file,
            namesrv_addr,
        }
    }

    fn table_lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, FilterServerInfo>> {
        self.table.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Java: `registerFilterServer(Channel, String)`（101-127 行）：
    /// 存在 → 刷新时间戳；缺失 → 新增（Java 打 `info` 日志，
    /// 此处返回 `true` 供调用方记录——见包注记）。
    pub fn register_filter_server(
        &self,
        channel_id: &str,
        filter_server_addr: &str,
        now_ms: i64,
    ) -> bool {
        let mut t = self.table_lock();
        match t.get_mut(channel_id) {
            Some(info) => {
                info.last_update_timestamp = now_ms;
                false
            }
            None => {
                t.insert(
                    channel_id.to_string(),
                    FilterServerInfo::new(filter_server_addr, now_ms),
                );
                true
            }
        }
    }

    /// Java: `createFilterServer()`（67-74 行）：缺额 → 逐台取启动命令
    ///（Java 直接 `callShell`；此处返回命令串，执行由调用方驱动——见包注记）。
    pub fn create_filter_server_commands(&self) -> Vec<String> {
        let more = self
            .filter_server_nums
            .saturating_sub(self.table_lock().len());
        let cmd = self.build_start_command();
        (0..more).map(|_| cmd.clone()).collect()
    }

    /// Java: `buildStartCommand()`（76-95 行；`RemotingUtil.isWindowsPlatform()`
    /// 运行时分支 → 编译期 `cfg!(windows)` + 可测的 `build_start_command_for`）。
    pub fn build_start_command(&self) -> String {
        self.build_start_command_for(cfg!(target_os = "windows"))
    }

    /// Java: `buildStartCommand()` 双分支（76-95 行；`config` 拼接含
    /// 条件前导空格，空配置时尾随空格逐字保留——见测试）。
    pub fn build_start_command_for(&self, windows: bool) -> String {
        // Java:77-82。
        let mut config = String::new();
        if let Some(f) = &self.config_file {
            config = format!("-c {f}");
        }
        if let Some(n) = &self.namesrv_addr {
            config += &format!(" -n {n}");
        }
        // Java:84-95（Windows 84-87 / 其它 88-92 分支）。
        if windows {
            format!("start /b {}\\bin\\mqfiltersrv.exe {config}", self.rocketmq_home)
        } else {
            format!("sh {}/bin/startfsrv.sh {config}", self.rocketmq_home)
        }
    }

    /// Java: `scanNotActiveChannel()`（114-127 行）：剔除超
    /// `FILTER_SERVER_MAX_IDLE_TIME_MILLS` 未活跃者并返回其地址
    ///（Java 另 `closeChannel`；关闭由调用方按返回地址执行——见包注记）。
    pub fn scan_not_active_channel(&self, now_ms: i64) -> Vec<String> {
        let mut t = self.table_lock();
        let mut expired = Vec::new();
        t.retain(|_, info| {
            if now_ms - info.last_update_timestamp > FILTER_SERVER_MAX_IDLE_TIME_MILLS {
                expired.push(info.filter_server_addr.clone());
                false
            } else {
                true
            }
        });
        expired
    }

    /// Java: `doChannelCloseEvent(String remoteAddr, Channel)`（`FilterServerManager`
    /// 关停序列对 FilterServerManager 的 `filterServerTable` 清理段；此处以移除
    /// 返回其地址）：移除并返回其地址（`Some` = 曾存在；`remoteAddr` 仅供
    /// 调用方日志——见包注记）。
    pub fn do_channel_close_event(
        &self,
        _remote_addr: &str,
        channel_id: &str,
    ) -> Option<String> {
        self.table_lock()
            .remove(channel_id)
            .map(|info| info.filter_server_addr)
    }

    /// Java: `buildNewFilterServerList()`（137-145 行）。
    pub fn build_new_filter_server_list(&self) -> Vec<String> {
        self.table_lock()
            .values()
            .map(|info| info.filter_server_addr.clone())
            .collect()
    }

    /// 当前注册数（测试/调用方观测用）。
    pub fn filter_server_count(&self) -> usize {
        self.table_lock().len()
    }
}

/// Java: `splitShellString`（`FilterServerUtil.java:39-41`；`split(" ")`
/// 空段保留——`str::split(' ')` 语义一致，已注）。
pub fn split_shell_string(shell_string: &str) -> Vec<String> {
    shell_string.split(' ').map(str::to_string).collect()
}

/// Java: `callShell(String, InternalLogger)`（`FilterServerUtil.java:24-37`）：
/// 切分 → `exec` → `waitFor`（退出码忽略）→ `destroy`（等待后即释，
/// 此处以 RAII 替代）。
/// 成功 spawn+等待即 `Ok(status)`；`log.info/error` 两行由调用方按
/// `Ok/Err` 记录（消息模板见包注记：`"CallShell: <{}> OK"` /
/// `"CallShell: readLine IOException, {}"`）。
pub fn call_shell(shell_string: &str) -> std::io::Result<ExitStatus> {
    let parts = split_shell_string(shell_string);
    let (prog, args) = match parts.split_first() {
        Some((p, rest)) => (p.as_str(), rest),
        None => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "empty shell string",
            ));
        }
    };
    // 空程序名（Java `exec([""])` 抛错路径的等价）。
    if prog.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "empty shell string",
        ));
    }
    std::process::Command::new(prog).args(args).status()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mgr() -> FilterServerManager {
        FilterServerManager::new(
            2,
            "/opt/rocketmq",
            Some("/opt/cfg.toml".to_string()),
            Some("127.0.0.1:9876".to_string()),
        )
    }

    #[test]
    fn d6_register_update_expire_close_list() {
        // Java: `registerFilterServer/scanNotActiveChannel/doChannelCloseEvent/
        // buildNewFilterServerList`（91-147 行）。
        let m = mgr();
        assert!(m.register_filter_server("ch1", "10.0.0.1:8081", 1_000));
        assert!(!m.register_filter_server("ch1", "10.0.0.1:8081", 2_000));
        assert!(m.register_filter_server("ch2", "10.0.0.2:8081", 2_000));
        assert_eq!(m.filter_server_count(), 2);
        // 未超时：无剔除。
        assert!(m
            .scan_not_active_channel(2_000 + FILTER_SERVER_MAX_IDLE_TIME_MILLS)
            .is_empty());
        // ch2 刷新后推进时钟：仅 ch1 超时。
        m.register_filter_server("ch2", "10.0.0.2:8081", 32_000);
        let expired = m.scan_not_active_channel(32_000 + FILTER_SERVER_MAX_IDLE_TIME_MILLS);
        assert_eq!(expired, vec!["10.0.0.1:8081".to_string()]);
        assert_eq!(m.filter_server_count(), 1);
        // 关闭事件 + 列表。
        assert_eq!(
            m.build_new_filter_server_list(),
            vec!["10.0.0.2:8081".to_string()]
        );
        assert_eq!(
            m.do_channel_close_event("r", "ch2"),
            Some("10.0.0.2:8081".to_string())
        );
        assert_eq!(m.do_channel_close_event("r", "ch2"), None);
    }

    #[test]
    fn d6_create_commands_and_start_cmd() {
        // Java: `createFilterServer/buildStartCommand`（62-85 行）。
        let m = mgr();
        // 缺额 2 → 两条相同命令。
        let cmds = m.create_filter_server_commands();
        assert_eq!(cmds.len(), 2);
        m.register_filter_server("ch1", "x", 0);
        assert_eq!(m.create_filter_server_commands().len(), 1);
        // 双分支命令串（含条件空格逐字）。
        assert_eq!(
            m.build_start_command_for(false),
            "sh /opt/rocketmq/bin/startfsrv.sh -c /opt/cfg.toml -n 127.0.0.1:9876"
        );
        assert_eq!(
            m.build_start_command_for(true),
            "start /b /opt/rocketmq\\bin\\mqfiltersrv.exe -c /opt/cfg.toml -n 127.0.0.1:9876"
        );
        let bare = FilterServerManager::new(1, "/r", None, None);
        assert_eq!(bare.build_start_command_for(false), "sh /r/bin/startfsrv.sh ");
    }

    #[test]
    fn d6_split_and_call_shell_error_path() {
        // Java: `splitShellString` 空段保留 + `callShell` 失败路径。
        assert_eq!(split_shell_string("a  b"), vec!["a", "", "b"]);
        assert!(call_shell("").is_err());
    }
}
