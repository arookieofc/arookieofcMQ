//! Java: `acl/plain/PlainPermissionManager.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-431 行）。
//!
//! OUR DEVIATIONS：
//! - 路径源（49-52 行）：`System.getProperty(…, …)` 首选 + `System.getenv` 兜底；
//!   Rust 无 JVM 系统属性，`new()` 取 env `ROCKETMQ_HOME`
//!  （`MixAll.java:52 ROCKETMQ_HOME_ENV` 同族；属性名 `rocketmq.home.dir`
//!   无进程内等价——已注）与 env `ROCKETMQ_ACL_PLAIN_FILE`
//!  （`rocketmq.acl.plain.file` 的 env 形态），缺省 `/conf/plain_acl.yml`
//!   （47 行）；显式路径走 `with_paths`（Java 侧经系统属性注入——已注）。
//! - `fileHome` null（49 行）：Java 拼出 `"null/…"` 后读不到，`load` 抛
//!   `"… file is not data"`；Rust 以 `None` 收敛，同抛该错（`display_path`
//!   仍拼 `"null/…"` 以保错文一致——已注）。
//! - `JSONObject/fastjson`（74-103、284-300 行）：经 `acl_utils::yaml`
//!   最小子集读 `BTreeMap`（见包注记——已注）。
//! - `InternalLogger`（45/79/131/170/224/250/276/313-317 行）：logging 模块
//!   后置，错误经返回值面出（抛对应 `Err`，`log.error + return false` 对应
//!   `Ok(false)`），`load` 的 info 日志省去——已注。
//! - `watch/FileWatchService`（302-318 行，后台线程）：无后台线程；`new`
//!   装载并记快照（`is_watch_start=true`），`poll_watch()` 为调用方驱动的
//!   单轮步进（文件字节快照比对，有差即 `load()`，等价轮询语义——已注）。
//! - `HashMap`（54/71 行）→ `BTreeMap`（D2/D4 Map 选型冻结；仅键查，
//!   迭代顺序不可观察——已注）。
//! - 互斥：Java 方法非同步；Rust `&self` 经 `Mutex`（毒化时取回 inner
//!   继续，不 abort——D 系列 panic 约束——已注）。
//! - 策略对象（388-389 行）：Rust 不存策略对象；`validate` 按 owned 白名单
//!   现算策略，`remote_address_strategy_name` 记录派生源地址表达式；
//!   装载期全局/账目白名单即时校验（83-84/388-389 行抛语义 → `Err` 中止 `load`）——已注。
//! - `updateAccessConfig(null)`（130-133 行）：`&` 引用非空，分支不可达，省去——已注。
//! - `checkResourcePerms(null)`（136-137 行）：`None` 视为空跳过
//!  （Java 侧 NPE；缺席即无可核，fail 侧在 `check_plain_access_config`
//!   与写盘守卫——已注）。
//! - `deleteAccessConfig` 的无 `accessKey` 账目（238 行）：Java `.equals`
//!   直接 NPE；Rust 视为不匹配跳过——已注。
//! - `writeDataObject`（259-275 行）抛/`true`：`write_yaml_mapping` 的
//!   `Err` 上抛，`Ok(true)`→`Ok(true)`，`Ok(false)`→`Ok(false)`
//!   （后者按 `155-158` 行 `if/return false` 形收敛——已注）。
//! - 内存态：`update/delete/global` 仅写盘提版本（Java 同——不碰内存映射，
//!   靠 watch 重装；此处靠 `poll_watch`）——已注。
//! - `getRetryTopic(null)`（80-85 行）→ `None`；`addResourceAndPerm(null, …)`
//!   （87-95 行）→ no-op：缺席键不入 `resourcePermMap`，映射可保持 `None`
//!  （`checkPerm` 324-330 行空映射直接放行——已注）。

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use super::access_validator::{AclConfig, PlainAccessConfig};
use super::acl_constants::{
    ACCESS_KEY_MIN_LENGTH, CONFIG_ACCESS_KEY, CONFIG_ACCOUNTS, CONFIG_ADMIN_ROLE,
    CONFIG_COUNTER, CONFIG_DATA_VERSION, CONFIG_DEFAULT_GROUP_PERM, CONFIG_DEFAULT_TOPIC_PERM,
    CONFIG_GLOBAL_WHITE_ADDRS, CONFIG_GROUP_PERMS, CONFIG_SECRET_KEY, CONFIG_TIME_STAMP,
    CONFIG_TOPIC_PERMS, CONFIG_WHITE_ADDR, SECRET_KEY_MIN_LENGTH,
};
use super::acl_exception::AclException;
use super::acl_utils::{self, YamlValue};
use super::permission;
use super::plain_access_resource::PlainAccessResource;
use super::remote_address_strategy::RemoteAddressStrategy;
use super::remote_address_strategy_factory::{strategy_for_addr, RemoteAddressStrategyFactory};
use crate::common::data_version::DataVersion;

/// Java: `DEFAULT_PLAIN_ACL_FILE`（47 行）。
pub const DEFAULT_PLAIN_ACL_FILE: &str = "/conf/plain_acl.yml";

/// Java: `rocketmq.acl.plain.file` 的 env 形态（见包头注记）。
pub const ACL_PLAIN_FILE_ENV: &str = "ROCKETMQ_ACL_PLAIN_FILE";

/// `new()` 的 home 源（`MixAll.java:52 ROCKETMQ_HOME_ENV` 同族）。
pub const ACL_HOME_ENV: &str = "ROCKETMQ_HOME";

/// 锁内状态（资源映射 + 全局白名单策略 + 文件字节快照）。
struct ManagerState {
    /// Java: `plainAccessResourceMap`（54 行；`HashMap`→`BTreeMap`）。
    resources: BTreeMap<String, PlainAccessResource>,
    /// Java: `globalWhiteRemoteAddressStrategy`（56 行）。
    global_strategies: Vec<Box<dyn RemoteAddressStrategy>>,
    /// `poll_watch` 的字节快照（`FileWatchService` hash 轮询的等价物）。
    snapshot: Option<Vec<u8>>,
}

/// Java: `PlainPermissionManager`（`PlainPermissionManager.java:43-430`）。
pub struct PlainPermissionManager {
    /// Java: `fileHome`（49 行；null 收敛为 `None`）。
    file_home: Option<String>,
    /// Java: `fileName`（52 行）。
    file_name: String,
    /// Java: `remoteAddressStrategyFactory`（58 行；无状态，复用单例形）。
    factory: RemoteAddressStrategyFactory,
    /// Java: `isWatchStart`（60 行；`new` 置 `true`，无线程启停）。
    is_watch_start: bool,
    /// Java: `dataVersion`（62 行）。
    data_version: DataVersion,
    /// 锁内状态。
    state: Mutex<ManagerState>,
}

/// 手工 `Debug`（`Box<dyn RemoteAddressStrategy>` 与 `Mutex` 不给派生——
/// 仅打印路径与看门狗位；资源明文不出 debug——已注）。
impl std::fmt::Debug for PlainPermissionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlainPermissionManager")
            .field("file_home", &self.file_home)
            .field("file_name", &self.file_name)
            .field("is_watch_start", &self.is_watch_start)
            .finish_non_exhaustive()
    }
}

impl PlainPermissionManager {
    /// Java: 无参构造（64-67 行）+ 路径字段初值（49-52 行）。
    pub fn new() -> Result<Self, AclException> {
        let home = std::env::var(ACL_HOME_ENV).ok();
        let file = std::env::var(ACL_PLAIN_FILE_ENV)
            .unwrap_or_else(|_| DEFAULT_PLAIN_ACL_FILE.to_string());
        Self::with_paths(home, file)
    }

    /// 显式路径构造（Java 侧经系统属性注入——测试与调用方入口）。
    pub fn with_paths(
        file_home: Option<String>,
        file_name: String,
    ) -> Result<Self, AclException> {
        let manager = Self {
            file_home,
            file_name,
            factory: RemoteAddressStrategyFactory,
            is_watch_start: true,
            data_version: DataVersion::new(),
            state: Mutex::new(ManagerState {
                resources: BTreeMap::new(),
                global_strategies: Vec::new(),
                snapshot: None,
            }),
        };
        manager.load()?;
        Ok(manager)
    }

    /// 锁获取（毒化时取回 inner 继续，不 abort——见包头注记）。
    fn lock_state(&self) -> MutexGuard<'_, ManagerState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Java 74/139/…行路径拼法（`fileHome + separator + fileName`）的展示形；
    /// `fileHome` 缺席拼 `"null"`（错文与 Java 一致——已注）。
    fn display_path(&self) -> String {
        format!(
            "{}{}{}",
            self.file_home.as_deref().unwrap_or("null"),
            std::path::MAIN_SEPARATOR,
            self.file_name
        )
    }

    /// 读盘路径（`fileHome` 缺席 → `None`，调用方转“not data / not found”错——已注）。
    fn acl_file_path(&self) -> Option<String> {
        self.file_home.as_ref().map(|h| {
            format!(
                "{}{}{}",
                h,
                std::path::MAIN_SEPARATOR,
                self.file_name.trim_start_matches(['/', '\\'])
            )
        })
    }

    /// Java: `load()`（69-107 行）。
    pub fn load(&self) -> Result<(), AclException> {
        // Java:71-72 先攒局部再整体换入。
        let label = self.display_path();
        let path = self
            .acl_file_path()
            .ok_or_else(|| AclException::message(format!("{} file is not data", label)))?;
        let data = acl_utils::get_yaml_data_object(&path)?;
        // Java:76 `null || isEmpty → throw`。
        let top = data
            .filter(|m| !m.is_empty())
            .ok_or_else(|| AclException::message(format!("{} file is not data", path)))?;

        // Java:80-86 全局白名单（非法模式构造期抛，83-84 行 → `?` 中止装载）。
        let mut globals: Vec<Box<dyn RemoteAddressStrategy>> = Vec::new();
        for addr in acl_utils::get_string_seq(&top, CONFIG_GLOBAL_WHITE_ADDRS) {
            globals.push(self.factory.for_addr(&addr)?);
        }

        // Java:88-95 账目。
        let mut resources: BTreeMap<String, PlainAccessResource> = BTreeMap::new();
        if let Some(accounts) = acl_utils::yaml_map_seq(&top, CONFIG_ACCOUNTS) {
            for account in accounts {
                let config = plain_access_config_from_yaml(account);
                let resource = self.build_plain_access_resource(&config)?;
                if let Some(ak) = resource.access_key.clone() {
                    resources.insert(ak, resource);
                }
            }
        }

        // Java:97-103 `dataVersion` 首元 `assignNewOne`（缺席即跳过）。
        if let Some(versions) = acl_utils::yaml_map_seq(&top, CONFIG_DATA_VERSION) {
            if let Some(first) = versions.first() {
                if let Some(s) =
                    first.get(CONFIG_COUNTER).and_then(|v| v.as_scalar())
                {
                    let c: i64 = s.parse().map_err(|_| {
                        AclException::message(format!(
                            "DataVersion counter is not a number: {}",
                            s
                        ))
                    })?;
                    self.data_version.set_counter(c);
                }
                if let Some(s) =
                    first.get(CONFIG_TIME_STAMP).and_then(|v| v.as_scalar())
                {
                    let t: i64 = s.parse().map_err(|_| {
                        AclException::message(format!(
                            "DataVersion timestamp is not a number: {}",
                            s
                        ))
                    })?;
                    self.data_version.set_timestamp(t);
                }
            }
        }

        // Java:105-106 整体换入；另记字节快照（`watch` 的等价起点）。
        let mut st = self.lock_state();
        st.resources = resources;
        st.global_strategies = globals;
        st.snapshot = std::fs::read(&path).ok();
        Ok(())
    }

    /// Java: `getAclConfigDataVersion()`（109-111 行，`dataVersion.toJson()`）。
    pub fn get_acl_config_data_version(&self) -> String {
        // `DataVersion::encode` 即 `{"counter":N,"timestamp":T}`（见该模块注记）。
        String::from_utf8_lossy(&self.data_version.encode()).into_owned()
    }

    /// Java: `updateAclConfigFileVersion`（113-126 行）：`nextVersion` + 写回
    /// `[{counter, timestamp}]`。
    fn bump_version(&self, top: &mut BTreeMap<String, YamlValue>) {
        self.data_version.next_version();
        let mut m = BTreeMap::new();
        m.insert(
            CONFIG_COUNTER.to_string(),
            YamlValue::Scalar(self.data_version.counter().to_string()),
        );
        m.insert(
            CONFIG_TIME_STAMP.to_string(),
            YamlValue::Scalar(self.data_version.timestamp().to_string()),
        );
        top.insert(CONFIG_DATA_VERSION.to_string(), YamlValue::MapSeq(vec![m]));
    }

    /// Java: `updateAccessConfig`（128-172 行）。
    pub fn update_access_config(
        &self,
        config: &PlainAccessConfig,
    ) -> Result<bool, AclException> {
        self.check_plain_access_config(config)?;
        // Java:136-137（`None` 视为空——见包头注记）。
        permission::check_resource_perms(config.topic_perms.as_deref().unwrap_or(&[]))?;
        permission::check_resource_perms(config.group_perms.as_deref().unwrap_or(&[]))?;

        let label = self.display_path();
        let path = self.acl_file_path().ok_or_else(|| {
            AclException::message(format!("the {} file is not found or empty", label))
        })?;
        let data = acl_utils::get_yaml_data_object(&path)?;
        // Java:139-143 `null/empty → throw`。
        let mut top = data.filter(|m| !m.is_empty()).ok_or_else(|| {
            AclException::message(format!("the {} file is not found or empty", path))
        })?;
        // Java:144 缺 `accounts` → `Ok(false)`（`log.error` 省去——见包头注记）。
        let accounts = match top.get_mut(CONFIG_ACCOUNTS) {
            Some(YamlValue::MapSeq(v)) => v,
            _ => return Ok(false),
        };
        // Java:146-160 查 accessKey（顺序 if：命中更新 vs 未命中新建）。
        let ak = config.access_key.as_deref().unwrap_or_default();
        if let Some(pos) = accounts.iter().position(|a| {
            a.get(CONFIG_ACCESS_KEY).and_then(|v| v.as_scalar()) == Some(ak)
        }) {
            // Java:148-159 命中：摘除 → 就地改写 → 追加。
            let mut existing = accounts.remove(pos);
            self.fill_acl_access_config_map(&mut existing, config)?;
            accounts.push(existing);
            self.bump_version(&mut top);
            // Java:155-158 `if (write) return true; return false;`。
            if acl_utils::write_yaml_mapping(&path, &top)? {
                return Ok(true);
            }
            return Ok(false);
        }
        // Java:161-167 未命中：新建账目映射 → 追加。
        let mut fresh = BTreeMap::new();
        self.fill_acl_access_config_map(&mut fresh, config)?;
        accounts.push(fresh);
        self.bump_version(&mut top);
        if acl_utils::write_yaml_mapping(&path, &top)? {
            return Ok(true);
        }
        Ok(false)
    }

    /// Java: `createAclAccessConfigMap`（174-220 行）：`null` 进 → 新建
    /// `LinkedHashMap`（此处进新 `BTreeMap`），非空进 → 就地改写后返回。
    fn fill_acl_access_config_map(
        &self,
        m: &mut BTreeMap<String, YamlValue>,
        config: &PlainAccessConfig,
    ) -> Result<(), AclException> {
        // Java:184-189。
        match config.access_key.as_deref() {
            Some(ak) if ak.len() > ACCESS_KEY_MIN_LENGTH => {
                m.insert(
                    CONFIG_ACCESS_KEY.to_string(),
                    YamlValue::Scalar(ak.to_string()),
                );
            }
            _ => {
                return Err(AclException::message(format!(
                    "The accessKey={} cannot be null and length should longer than 6",
                    config.access_key.as_deref().unwrap_or("null")
                )));
            }
        }
        // Java:192-199（空串跳过——`!isEmpty` 守卫逐项复刻）。
        if let Some(sk) = config.secret_key.as_deref() {
            if !sk.is_empty() {
                if sk.len() <= SECRET_KEY_MIN_LENGTH {
                    return Err(AclException::message(format!(
                        "The secretKey={} value length should longer than 6",
                        sk
                    )));
                }
                m.insert(
                    CONFIG_SECRET_KEY.to_string(),
                    YamlValue::Scalar(sk.to_string()),
                );
            }
        }
        // Java:200-202（`!= null` 即写，空串亦写——逐项复刻）。
        if let Some(w) = config.white_remote_address.as_deref() {
            m.insert(CONFIG_WHITE_ADDR.to_string(), YamlValue::Scalar(w.to_string()));
        }
        // Java:203-205 `String.valueOf(boolean)` 永非空 → 恒写。
        m.insert(
            CONFIG_ADMIN_ROLE.to_string(),
            YamlValue::Scalar(config.admin.to_string()),
        );
        // Java:206-211（`!isEmpty` 守卫逐项复刻）。
        if let Some(p) = config.default_topic_perm.as_deref() {
            if !p.is_empty() {
                m.insert(
                    CONFIG_DEFAULT_TOPIC_PERM.to_string(),
                    YamlValue::Scalar(p.to_string()),
                );
            }
        }
        if let Some(p) = config.default_group_perm.as_deref() {
            if !p.is_empty() {
                m.insert(
                    CONFIG_DEFAULT_GROUP_PERM.to_string(),
                    YamlValue::Scalar(p.to_string()),
                );
            }
        }
        // Java:212-217（`!= null` 即写——逐项复刻）。
        if let Some(t) = config.topic_perms.as_ref() {
            m.insert(
                CONFIG_TOPIC_PERMS.to_string(),
                YamlValue::Seq(t.clone()),
            );
        }
        if let Some(g) = config.group_perms.as_ref() {
            m.insert(
                CONFIG_GROUP_PERMS.to_string(),
                YamlValue::Seq(g.clone()),
            );
        }
        Ok(())
    }

    /// Java: `deleteAccessConfig`（222-253 行）。
    pub fn delete_access_config(&self, access_key: &str) -> Result<bool, AclException> {
        // Java:223-226 空参 → `Ok(false)`（`log.error` 省去）。
        if access_key.is_empty() {
            return Ok(false);
        }
        let label = self.display_path();
        let path = self.acl_file_path().ok_or_else(|| {
            AclException::message(format!("the {} file is not found or empty", label))
        })?;
        let data = acl_utils::get_yaml_data_object(&path)?;
        // Java:228-232。
        let mut top = data.filter(|m| !m.is_empty()).ok_or_else(|| {
            AclException::message(format!("the {} file is not found or empty", path))
        })?;
        // Java:244 行键为字面 `"accounts"`（值同 `CONFIG_ACCOUNTS`——已注）。
        let accounts = match top.get_mut(CONFIG_ACCOUNTS) {
            Some(YamlValue::MapSeq(v)) => v,
            _ => return Ok(false),
        };
        // Java:235-248 迭代摘除（无 `accessKey` 账目视为不匹配——见包头注记）。
        if let Some(pos) = accounts.iter().position(|a| {
            a.get(CONFIG_ACCESS_KEY).and_then(|v| v.as_scalar()) == Some(access_key)
        }) {
            accounts.remove(pos);
            self.bump_version(&mut top);
            // Java:243-246。
            if acl_utils::write_yaml_mapping(&path, &top)? {
                return Ok(true);
            }
            return Ok(false);
        }
        Ok(false)
    }

    /// Java: `updateGlobalWhiteAddrsConfig`（255-278 行）。
    pub fn update_global_white_addrs_config(
        &self,
        addrs: &[String],
    ) -> Result<bool, AclException> {
        let label = self.display_path();
        let path = self.acl_file_path().ok_or_else(|| {
            AclException::message(format!("the {} file is not found or empty", label))
        })?;
        let data = acl_utils::get_yaml_data_object(&path)?;
        // Java:256-260。
        let mut top = data.filter(|m| !m.is_empty()).ok_or_else(|| {
            AclException::message(format!("the {} file is not found or empty", path))
        })?;
        // Java:261 缺全局键 → `Ok(false)`（`log.error` 省去）。
        match top.get_mut(CONFIG_GLOBAL_WHITE_ADDRS) {
            // Java:264-267 `clear + addAll`（`Seq/MapSeq-""` 两形态归一为 `Seq`；
            // 就地替换即等价 `put` 回写——映射本身未换主——已注）。
            Some(slot) => {
                *slot = YamlValue::Seq(addrs.to_vec());
            }
            None => return Ok(false),
        }
        self.bump_version(&mut top);
        // Java:270-273。
        if acl_utils::write_yaml_mapping(&path, &top)? {
            return Ok(true);
        }
        Ok(false)
    }

    /// Java: `getAllAclConfig`（280-300 行）。
    pub fn all_acl_config(&self) -> Result<AclConfig, AclException> {
        let label = self.display_path();
        let path = self
            .acl_file_path()
            .ok_or_else(|| AclException::message(format!("{} file is not data", label)))?;
        let data = acl_utils::get_yaml_data_object(&path)?;
        // Java:284-288。
        let top = data
            .filter(|m| !m.is_empty())
            .ok_or_else(|| AclException::message(format!("{} file is not data", path)))?;
        // Java:289-292。
        let white_addrs = acl_utils::get_string_seq(&top, CONFIG_GLOBAL_WHITE_ADDRS);
        // Java:293-296。
        let mut configs = Vec::new();
        if let Some(accounts) = acl_utils::yaml_map_seq(&top, CONFIG_ACCOUNTS) {
            for account in accounts {
                configs.push(plain_access_config_from_yaml(account));
            }
        }
        Ok(AclConfig { global_white_addrs: white_addrs, plain_access_configs: configs })
    }

    /// 调用方驱动的看门狗单轮（`watch()` 302-318 行的无线程形态——见包头注记）：
    /// 文件字节与快照不同 → `load()` 重装并刷新快照，返回 `Ok(true)`；
    /// 否则 `Ok(false)`。读不到文件视为无变化（`Ok(false)`）。
    pub fn poll_watch(&self) -> Result<bool, AclException> {
        let path = match self.acl_file_path() {
            Some(p) => p,
            None => return Ok(false),
        };
        let bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(_) => return Ok(false),
        };
        let changed = self.lock_state().snapshot.as_ref() != Some(&bytes);
        if changed {
            self.load()?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Java: `checkPerm`（320-355 行；包内可见 → `pub(crate)`）。
    pub(crate) fn check_perm(
        need_checked: &PlainAccessResource,
        owned: &PlainAccessResource,
    ) -> Result<(), AclException> {
        // Java:321-323 管理员码守卫。
        if permission::need_admin_perm(need_checked.request_code) && !owned.admin {
            return Err(AclException::message(format!(
                "Need admin permission for request code={} but accessKey={} is not",
                need_checked.request_code,
                owned.access_key.as_deref().unwrap_or("null")
            )));
        }
        // Java:324-330 空映射守卫（`null → return` + 管理员空映射 `return`，顺序 if）。
        let need_map = match need_checked.resource_perm_map.as_ref() {
            None => return Ok(()),
            Some(m) => m,
        };
        if owned.resource_perm_map.is_none() && owned.admin {
            return Ok(());
        }
        // Java:337-354 逐项核对。
        for (resource, needed) in need_map {
            let is_group = PlainAccessResource::is_retry_topic(Some(resource));
            let owned_perm = owned
                .resource_perm_map
                .as_ref()
                .and_then(|m| m.get(resource));
            let pass = match owned_perm {
                // Java:342-349 缺键 → 默认权限。
                None => {
                    let default_perm = if is_group {
                        owned.default_group_perm
                    } else {
                        owned.default_topic_perm
                    };
                    permission::check_permission(*needed, default_perm)
                }
                // Java:351-353 命中 → 显式权限。
                Some(o) => permission::check_permission(*needed, *o),
            };
            if !pass {
                // Java:347/352 两分支同文 `No default permission for %s`
                //（缺键走默认权限 346-347 行；显式键判错 351-352 行亦同文——逐字复刻）。
                return Err(AclException::message(format!(
                    "No default permission for {}",
                    PlainAccessResource::print_str(Some(resource), is_group)
                        .as_deref()
                        .unwrap_or("null")
                )));
            }
        }
        Ok(())
    }

    /// Java: `clearPermissionInfo`（357-360 行；包内可见 → `pub(crate)`）。
    pub(crate) fn clear_permission_info(&self) {
        let mut st = self.lock_state();
        st.resources.clear();
        st.global_strategies.clear();
    }

    /// Java: `checkPlainAccessConfig`（362-371 行）。
    pub fn check_plain_access_config(
        &self,
        config: &PlainAccessConfig,
    ) -> Result<(), AclException> {
        // Java:363-366 单条件或（短路语义逐项复刻：null 判先行）。
        let ak_len = config.access_key.as_deref().map(|s| s.len()).unwrap_or(0);
        let sk_len = config.secret_key.as_deref().map(|s| s.len()).unwrap_or(0);
        if config.access_key.is_none()
            || config.secret_key.is_none()
            || ak_len <= ACCESS_KEY_MIN_LENGTH
            || sk_len <= SECRET_KEY_MIN_LENGTH
        {
            return Err(AclException::message(format!(
                "The accessKey={} and secretKey={} cannot be null and length should longer than 6",
                config.access_key.as_deref().unwrap_or("null"),
                config.secret_key.as_deref().unwrap_or("null")
            )));
        }
        Ok(())
    }

    /// Java: `buildPlainAccessResource`（373-392 行）。
    pub fn build_plain_access_resource(
        &self,
        config: &PlainAccessConfig,
    ) -> Result<PlainAccessResource, AclException> {
        self.check_plain_access_config(config)?;
        let mut resource = PlainAccessResource::new();
        resource.access_key = config.access_key.clone();
        resource.secret_key = config.secret_key.clone();
        resource.white_remote_address = config.white_remote_address.clone();
        resource.admin = config.admin;
        // Java:382-383（组在先）。
        resource.default_group_perm =
            permission::parse_perm_from_string(config.default_group_perm.as_deref());
        resource.default_topic_perm =
            permission::parse_perm_from_string(config.default_topic_perm.as_deref());
        // Java:385-386（组 `isTopic=false` 在先；`None` 视为空——见包头注记）。
        permission::parse_resource_perms(
            &mut resource,
            false,
            config.group_perms.as_deref().unwrap_or(&[]),
        )?;
        permission::parse_resource_perms(
            &mut resource,
            true,
            config.topic_perms.as_deref().unwrap_or(&[]),
        )?;
        // Java:388-389 `setRemoteAddressStrategy(getRemoteAddressStrategy(…))`
        //（构造期非法抛 → 中止装载）；Rust 存派生源地址表达式，此处即时校验。
        resource.remote_address_strategy_name = config.white_remote_address.clone();
        self.factory
            .for_addr(config.white_remote_address.as_deref().unwrap_or(""))?;
        Ok(resource)
    }

    /// Java: `validate`（394-425 行）。
    pub fn validate(&self, resource: &PlainAccessResource) -> Result<(), AclException> {
        let st = self.lock_state();
        // Java:396-401 全局白名单（命中即放行）。
        for strategy in &st.global_strategies {
            if strategy.is_match(resource) {
                return Ok(());
            }
        }
        // Java:403-409 accessKey 空/未知守卫。
        let ak = resource
            .access_key
            .as_deref()
            .ok_or_else(|| AclException::message("No accessKey is configured"))?;
        let owned = st
            .resources
            .get(ak)
            .ok_or_else(|| AclException::message(format!("No acl config for {}", ak)))?;
        // Java:412-415 该 key 的白名单（命中即放行；现算策略——见包头注记；
        // 装载期已校验合法，此处 `?` 仅面出 stores 外的损坏模式）。
        if strategy_for_addr(owned.white_remote_address.as_deref().unwrap_or(""))?
            .is_match(resource)
        {
            return Ok(());
        }
        // Java:417-421 签名核对（content/secret 缺席 fail-closed——见包头注记）。
        let content = resource.content.as_deref().ok_or_else(|| {
            AclException::message(format!("No content to check signature for accessKey={}", ak))
        })?;
        let secret = owned.secret_key.as_deref().ok_or_else(|| {
            AclException::message(format!("No secretKey configured for accessKey={}", ak))
        })?;
        let signature = acl_utils::cal_signature(content, secret)?;
        if signature != resource.signature.as_deref().unwrap_or("") {
            return Err(AclException::message(format!(
                "Check signature failed for accessKey={}",
                ak
            )));
        }
        // Java:422-424 逐资源权限。
        Self::check_perm(resource, owned)
    }

    /// Java: `isWatchStart`（427-429 行）。
    pub fn is_watch_start(&self) -> bool {
        self.is_watch_start
    }
}

/// fastjson `accounts.toJavaList(PlainAccessConfig.class)`（91/295 行）的
/// 最小子集形态：标量直取，`admin` 认 `"true"`，权限列表两形态归一，
/// 缺席 → `None`（见 `acl_utils::get_string_seq` 注记）。
fn plain_access_config_from_yaml(
    m: &BTreeMap<String, YamlValue>,
) -> PlainAccessConfig {
    let scalar = |k: &str| {
        m.get(k).and_then(|v| v.as_scalar()).map(|s| s.to_string())
    };
    PlainAccessConfig {
        access_key: scalar(CONFIG_ACCESS_KEY),
        secret_key: scalar(CONFIG_SECRET_KEY),
        white_remote_address: scalar(CONFIG_WHITE_ADDR),
        admin: scalar(CONFIG_ADMIN_ROLE).as_deref() == Some("true"),
        default_topic_perm: scalar(CONFIG_DEFAULT_TOPIC_PERM),
        default_group_perm: scalar(CONFIG_DEFAULT_GROUP_PERM),
        topic_perms: opt_seq(m, CONFIG_TOPIC_PERMS),
        group_perms: opt_seq(m, CONFIG_GROUP_PERMS),
    }
}

/// 权限列表两形态（`Seq` / 解析器产出的 `MapSeq-""`）归一；缺席 → `None`。
fn opt_seq(m: &BTreeMap<String, YamlValue>, key: &str) -> Option<Vec<String>> {
    match m.get(key) {
        None => None,
        Some(YamlValue::Seq(v)) => Some(v.clone()),
        Some(other) => {
            let mut owned = BTreeMap::new();
            owned.insert(key.to_string(), other.clone());
            Some(acl_utils::get_string_seq(&owned, key))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 测试夹具（`acl/src/test/resources/conf/plain_acl.yml` 形态，
    /// 追加 `dataVersion` 以覆盖首元装载）。
    const FIXTURE: &str = "globalWhiteRemoteAddresses:\n- 10.10.103.*\n- 192.168.0.*\naccounts:\n- accessKey: RocketMQ101\n  secretKey: 12345678\n  whiteRemoteAddress: 192.168.0.*\n  admin: false\n  defaultTopicPerm: DENY\n  defaultGroupPerm: SUB\n  topicPerms:\n  - topicA=DENY\n  - topicB=PUB|SUB\n  - topicC=SUB\n  groupPerms:\n  - groupA=DENY\n  - groupB=SUB\n  - groupC=SUB\n- accessKey: RocketMQ102\n  secretKey: 12345678\n  whiteRemoteAddress: 192.168.1.*\n  admin: true\ndataVersion:\n- counter: 1\n  timestamp: 123456789\n";

    fn write_fixture(dir: &std::path::Path) -> String {
        let home = dir.join("home");
        std::fs::create_dir_all(home.join("conf")).unwrap();
        std::fs::write(home.join("conf").join("plain_acl.yml"), FIXTURE).unwrap();
        home.to_string_lossy().into_owned()
    }

    fn fixture_manager() -> (TempDirGuard, PlainPermissionManager) {
        let guard = TempDirGuard::new();
        let home = write_fixture(guard.path());
        let m = PlainPermissionManager::with_paths(
            Some(home),
            "conf/plain_acl.yml".to_string(),
        )
        .unwrap();
        (guard, m)
    }

    /// 进程内唯一临时目录（串行门禁下无竞争；`Drop` 清理）。
    struct TempDirGuard {
        path: std::path::PathBuf,
    }

    impl TempDirGuard {
        fn new() -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static SEQ: AtomicU64 = AtomicU64::new(0);
            let n = SEQ.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir().join(format!(
                "rocketmq_d6_acl_{}_{}",
                std::process::id(),
                n
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn path(&self) -> &std::path::Path {
            &self.path
        }
    }

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    /// 签名资源构造（`validate` 成功路径用）。
    fn signed_resource(
        manager: &PlainPermissionManager,
        access_key: &str,
        secret: &str,
        white_addr: &str,
    ) -> PlainAccessResource {
        let mut r = PlainAccessResource::new();
        r.access_key = Some(access_key.to_string());
        r.white_remote_address = Some(white_addr.to_string());
        r.content = Some(b" RocketMQ101RocketMQ101".to_vec());
        r.signature =
            Some(acl_utils::cal_signature(r.content.as_deref().unwrap(), secret).unwrap());
        let _ = manager;
        r
    }

    #[test]
    fn d6_plain_permission_manager_load_shape() {
        // Java: `load`（69-107 行）+ `PlainPermissionManagerTest` 夹具形态。
        let (_g, m) = fixture_manager();
        let all = m.all_acl_config().unwrap();
        assert_eq!(all.global_white_addrs, vec!["10.10.103.*", "192.168.0.*"]);
        assert_eq!(all.plain_access_configs.len(), 2);
        assert_eq!(
            m.get_acl_config_data_version(),
            "{\"counter\":1,\"timestamp\":123456789}"
        );
        assert!(m.is_watch_start());
    }

    #[test]
    fn d6_plain_permission_manager_clean_authentication_info() {
        // Java: `PlainPermissionManagerTest#cleanAuthenticationInfoTest`
        //（199-208 行）：夹具装载后表非空 → `clearPermissionInfo`（357-360）
        // → `plainAccessResourceMap` 空（Java 经反射读字段，此处直读状态）。
        let (_g, m) = fixture_manager();
        assert!(!m.lock_state().resources.is_empty());
        m.clear_permission_info();
        let st = m.lock_state();
        assert!(st.resources.is_empty());
        assert!(st.global_strategies.is_empty());
    }

    #[test]
    fn d6_plain_permission_manager_validate_paths() {
        // Java: `validate`（394-425 行）四段顺序：全局放行 → key 守卫 → 白名单 → 签名 → 权限。
        let (_g, m) = fixture_manager();
        // 全局白名单命中：无 key 亦放行。
        let mut global = PlainAccessResource::new();
        global.white_remote_address = Some("10.10.103.5".to_string());
        assert!(m.validate(&global).is_ok());
        // 未知 key。
        let mut unknown = signed_resource(&m, "NoSuch", "12345678", "8.8.8.8");
        assert!(m.validate(&unknown).is_err());
        // 白名单命中放行（RocketMQ101 白名单 192.168.0.*）。
        unknown.access_key = Some("RocketMQ101".to_string());
        unknown.white_remote_address = Some("192.168.0.7".to_string());
        assert!(m.validate(&unknown).is_ok());
        // 签名错。
        let mut bad_sig = signed_resource(&m, "RocketMQ101", "12345678", "8.8.8.8");
        bad_sig.signature = Some("bogus".to_string());
        let err = m.validate(&bad_sig).unwrap_err();
        assert!(format!("{}", err).contains("Check signature failed"));
        // 签名对 + 默认权限不足（topicA 默认 DENY…此处 topicA 显式 DENY；
        // Java:347/352 两分支同文 `No default permission for %s`）。
        let mut denied = signed_resource(&m, "RocketMQ101", "12345678", "8.8.8.8");
        denied.add_resource_and_perm(Some("topicA"), permission::SUB);
        let err = m.validate(&denied).unwrap_err();
        assert!(format!("{}", err).contains("No default permission for "));
        // 缺键回落默认 likewise 同文（未知 topic 走 defaultTopicPerm=DENY）。
        let mut denied_default = signed_resource(&m, "RocketMQ101", "12345678", "8.8.8.8");
        denied_default.add_resource_and_perm(Some("topicUnknown"), permission::SUB);
        let err = m.validate(&denied_default).unwrap_err();
        assert!(format!("{}", err).contains("No default permission for topic:topicUnknown"));
        // 签名对 + 显式 PUB|SUB（topicB）通过。
        let mut allowed = signed_resource(&m, "RocketMQ101", "12345678", "8.8.8.8");
        allowed.add_resource_and_perm(Some("topicB"), permission::PUB);
        assert!(m.validate(&allowed).is_ok());
    }

    #[test]
    fn d6_plain_permission_manager_check_perm_admin_gate() {
        // Java: `checkPerm`（320-355 行）管理员码守卫 + 默认权限回落。
        let need_admin = PlainAccessResource {
            request_code: crate::remoting::command::RequestCode::UpdateAndCreateTopic as i32,
            ..PlainAccessResource::new()
        };
        let mut user = PlainAccessResource::new();
        user.access_key = Some("RocketMQ101".to_string());
        let err = PlainPermissionManager::check_perm(&need_admin, &user).unwrap_err();
        assert!(format!("{}", err).contains("Need admin permission"));
        // 管理员空映射放行（Java:332-335）。
        let mut admin = PlainAccessResource::new();
        admin.admin = true;
        let mut need_perm = PlainAccessResource::new();
        need_perm.request_code = crate::remoting::command::RequestCode::SendMessage as i32;
        need_perm.add_resource_and_perm(Some("topicX"), permission::PUB);
        assert!(PlainPermissionManager::check_perm(&need_perm, &admin).is_ok());
        // 组默认回落（groupB 显式 SUB；未知组走 defaultGroupPerm=SUB）。
        let (_g, m) = fixture_manager();
        let owned = m.lock_state().resources.get("RocketMQ101").cloned().unwrap();
        assert_eq!(owned.default_group_perm, permission::SUB);
        let mut need_group = PlainAccessResource::new();
        need_group.add_resource_and_perm(
            PlainAccessResource::get_retry_topic(Some("groupUnknown")).as_deref(),
            permission::SUB,
        );
        assert!(PlainPermissionManager::check_perm(&need_group, &owned).is_ok());
    }

    #[test]
    fn d6_plain_permission_manager_update_delete_round_trip() {
        // Java: `updateAccessConfig/deleteAccessConfig/updateGlobalWhiteAddrsConfig`
        //（128-278 行）读-改-写 + 提版本。
        let (_g, m) = fixture_manager();
        let mut cfg = PlainAccessConfig::default();
        cfg.access_key = Some("RocketMQ103".to_string());
        cfg.secret_key = Some("12345678".to_string());
        cfg.white_remote_address = Some("192.168.2.*".to_string());
        cfg.admin = false;
        cfg.default_topic_perm = Some("PUB".to_string());
        cfg.topic_perms = Some(vec!["topicD=PUB".to_string()]);
        assert!(m.update_access_config(&cfg).unwrap());
        // 写盘后版本计数器 +1（夹具 counter=1）。
        assert!(m.get_acl_config_data_version().contains("\"counter\":2"));
        // 看门狗单轮感知自写并重装。
        assert!(m.poll_watch().unwrap());
        assert!(!m.poll_watch().unwrap());
        let all = m.all_acl_config().unwrap();
        assert_eq!(all.plain_access_configs.len(), 3);
        // 更新既有账目（命中分支）。
        cfg.admin = true;
        assert!(m.update_access_config(&cfg).unwrap());
        // 删除。
        assert!(m.delete_access_config("RocketMQ103").unwrap());
        assert!(!m.delete_access_config("RocketMQ103").unwrap());
        assert!(!m.delete_access_config("").unwrap());
        // 全局白名单改写。
        assert!(m
            .update_global_white_addrs_config(&["10.0.0.*".to_string()])
            .unwrap());
        let all = m.all_acl_config().unwrap();
        assert_eq!(all.global_white_addrs, vec!["10.0.0.*"]);
        assert_eq!(all.plain_access_configs.len(), 2);
    }

    #[test]
    fn d6_plain_permission_manager_rejects_bad_config() {
        // Java: `checkPlainAccessConfig`（362-371 行）。
        let (_g, m) = fixture_manager();
        let mut bad = PlainAccessConfig::default();
        bad.access_key = Some("short".to_string());
        bad.secret_key = Some("12345678".to_string());
        assert!(m.build_plain_access_resource(&bad).is_err());
        let mut bad2 = PlainAccessConfig::default();
        bad2.access_key = Some("RocketMQ200".to_string());
        assert!(m.build_plain_access_resource(&bad2).is_err());
        let mut bad_perm = PlainAccessConfig::default();
        bad_perm.access_key = Some("RocketMQ201".to_string());
        bad_perm.secret_key = Some("12345678".to_string());
        bad_perm.topic_perms = Some(vec!["topicA=BAD".to_string()]);
        assert!(m.update_access_config(&bad_perm).is_err());
    }

    #[test]
    fn d6_plain_permission_manager_missing_file_errors() {
        // Java: `load`（76-77 行）空数据抛；缺 home 收敛同错。
        let dir = TempDirGuard::new();
        let err = PlainPermissionManager::with_paths(
            Some(dir.path().join("nonexistent").to_string_lossy().into_owned()),
            "plain_acl.yml".to_string(),
        )
        .unwrap_err();
        assert!(format!("{}", err).contains("file is not data"));
        let err = PlainPermissionManager::with_paths(None, "plain_acl.yml".to_string())
            .unwrap_err();
        assert!(format!("{}", err).contains("file is not data"));
    }

    #[test]
    fn d6_plain_permission_manager_illegal_whitelist_aborts_load() {
        // Java: `load`（83-84 行全局 / 92+388-389 行账目）非法白名单构造期抛 →
        // 装载中止（`RemoteAddressStrategyFactory.java:53/60/64/105/130` 行）。
        let dir = TempDirGuard::new();
        let home = dir.path().join("home-bad-global");
        std::fs::create_dir_all(home.join("conf")).unwrap();
        std::fs::write(
            home.join("conf").join("plain_acl.yml"),
            "globalWhiteRemoteAddresses:\n- 999.999.999.999\naccounts:\n- accessKey: RocketMQ101\n  secretKey: 12345678\n  admin: false\n",
        )
        .unwrap();
        let err = PlainPermissionManager::with_paths(
            Some(home.to_string_lossy().into_owned()),
            "conf/plain_acl.yml".to_string(),
        )
        .unwrap_err();
        assert!(format!("{}", err).contains("Netaddress examine Exception"));
        // 账目白名单非法（范围越界）同样中止。
        let home2 = dir.path().join("home-bad-account");
        std::fs::create_dir_all(home2.join("conf")).unwrap();
        std::fs::write(
            home2.join("conf").join("plain_acl.yml"),
            "globalWhiteRemoteAddresses:\n- 10.10.103.*\naccounts:\n- accessKey: RocketMQ101\n  secretKey: 12345678\n  whiteRemoteAddress: 192.168.0.1-300\n  admin: false\n",
        )
        .unwrap();
        let err = PlainPermissionManager::with_paths(
            Some(home2.to_string_lossy().into_owned()),
            "conf/plain_acl.yml".to_string(),
        )
        .unwrap_err();
        assert!(format!("{}", err).contains("RangeRemoteAddressStrategy"));
    }
}
