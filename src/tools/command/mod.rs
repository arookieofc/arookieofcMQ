//! command 包 —— 1:1 对齐 `org.apache.rocketmq.tools.command`（tag 42df791）
//!
//! | Rust 模块 | Java 源 |
//! |---|
//! | `command`（本文件） | `command/SubCommand.java` 全文（tag 行 17-30） / `command/SubCommandException.java` 全文 / `command/MQAdminStartup.java:70-236`（注册表+分发） / `command/CommandUtil.java:43-132`（4 取址 helper + `ERROR_MESSAGE`） |
//! | `acl` | `command/acl/` 5 文件 |
//! | `broker_cmd` | `command/broker/` 7 文件 |
//! | `cluster` | `command/cluster/` 2 文件 |
//! | `connection` | `command/connection/` 2 文件 |
//! | `consumer_cmd` | `command/consumer/` 7 文件 |
//! | `export` | `command/export/` 3 文件 |
//! | `message` | `command/message/` 11 文件 |
//! | `namesrv_cmd` | `command/namesrv/` 6 文件 |
//! | `offset` | `command/offset/` 4 文件 |
//! | `queue` | `command/queue/` 1 文件 |
//! | `stats` | `command/stats/` 1 文件 |
//! | `topic` | `command/topic/` 10 文件（含 `RebalanceResult`） |
//!
//! OUR DEVIATIONS（本包通用，各命令另有选项映射注）：
//! - 无 `commons-cli`：`CliArgs` 为手写解析器（`-x value` / `-x=value` / `--long value` /
//!   `--long=value` / 无值 flag 计 `"true"`；首个非 `-` 参数为子命令名）。
//!   `ServerUtil.buildCommandlineOptions` 的全局 `-n namesrvAddr / -h help` 在此建模为
//!   `GLOBAL_OPTIONS`（`MQAdminStartup.java:main0` 的 `hasOption('n')` 分支对齐）。
//! - 无反射：`CommandRegistry` 为名称（大小写不敏感，`findSubCommand` 的
//!   `equalsIgnoreCase` 语义）→ 构造器映射；`parseSubArgs`（`MQAdminStartup.java:224-234`）
//!   语义为 `strip_subcommand_name`。
//! - 输出：Java 各 `execute` 直接 `System.out.printf`；此处经 `&mut dyn Write`
//!  （`printHelp` 语义由 `startup_help_text` 返回字符串承载）。
//! - `RPCHook`：Java `execute(..., RPCHook)` 第三个参数；std-only 无 hook 链，
//!   `execute` 签名为 `(&self, args, admin, out)`。

pub mod acl;
pub mod broker_cmd;
pub mod cluster;
pub mod connection;
pub mod consumer_cmd;
pub mod export;
pub mod message;
pub mod namesrv_cmd;
pub mod offset;
pub mod queue;
pub mod stats;
pub mod topic;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::io::Write;

use crate::namesrv::route::BrokerData;
use crate::tools::admin::{AdminError, MQAdminExt};

// ---------------------------------------------------------------------------
// SubCommandException
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.tools.command.SubCommandException`
///（`command/SubCommandException.java:20-34`：`msg` / `msg+cause` 双构造）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubCommandException {
    /// Java: `getMessage()`。
    pub message: String,
    /// Java: `getCause()`（`msg+cause` 构造；无 cause 时 `None`）。
    pub cause: Option<String>,
}

impl SubCommandException {
    /// Java: `new SubCommandException(msg)`。
    pub fn new(message: impl Into<String>) -> Self {
        Self { message: message.into(), cause: None }
    }

    /// Java: `new SubCommandException(msg, cause)`。
    pub fn with_cause(message: impl Into<String>, cause: impl Into<String>) -> Self {
        Self { message: message.into(), cause: Some(cause.into()) }
    }

    /// Java `execute` 抛 `MQClientException` 等受检异常 → 转写（保留 kind 作 cause）。
    pub fn from_admin(err: AdminError) -> Self {
        Self::with_cause(err.message.clone(), err.kind.clone())
    }
}

impl fmt::Display for SubCommandException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.cause {
            Some(c) => write!(f, "{} (caused by {})", self.message, c),
            None => write!(f, "{}", self.message),
        }
    }
}

impl std::error::Error for SubCommandException {}

// ---------------------------------------------------------------------------
// CliArgs —— commons-cli 的 std-only 替代
// ---------------------------------------------------------------------------

/// 单选项声明（对齐 `new Option(short, long, hasArg, desc)` 四元组）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CmdOption {
    /// Java: 短选项名（`getOpt()`，如 `'b'`）。
    pub short: char,
    /// Java: 长选项名（`getLongOpt()`，如 `"brokerAddr"`；个别含尾空格，见各命令注）。
    pub long: &'static str,
    /// Java: `hasArg`。
    pub has_arg: bool,
    /// Java: 描述串。
    pub desc: &'static str,
}

impl CmdOption {
    /// Java: `new Option(short, long, hasArg, desc)`。
    pub const fn new(short: char, long: &'static str, has_arg: bool, desc: &'static str) -> Self {
        Self { short, long, has_arg, desc }
    }

    /// Java: `new Option(opt, description)`（无参 flag，如 `clusterList -m`）。
    pub const fn flag(short: char, long: &'static str, desc: &'static str) -> Self {
        Self { short, long, has_arg: false, desc }
    }
}

/// 解析结果：短选项 → 值（flag 计 `"true"`），另附 `positional`。
#[derive(Debug, Clone, Default)]
pub struct CliArgs {
    /// 短选项 → 值。
    pub values: BTreeMap<char, String>,
    /// 长选项 → 值（与短选项同步写入，供 `--long` 取值）。
    pub long_values: BTreeMap<String, String>,
    /// 非选项参数。
    pub positional: Vec<String>,
}

impl CliArgs {
    /// 解析 `argv`（不含进程名；含子命令名时由调用方先 `strip_subcommand_name`）。
    ///
    /// 派生链：`PosixParser.parse`（`ServerUtil.parseCmdLine`）语义子集——
    /// `-x value`、`-x=value`、`--long value`、`--long=value`、裸 `-x`/`--long` 记 `"true"`；
    /// 未知 `-` 参数按 `--long` 同规则收纳（commons-cli 未定义选项直接报错，此处收纳后由
    /// 各命令 `has` 判别——偏差已注）。
    /// 空串守卫优先：空 argv 回空表。
    pub fn parse(argv: &[String], spec: &[CmdOption]) -> Self {
        let mut out = CliArgs::default();
        if argv.is_empty() {
            return out;
        }
        let by_short: BTreeMap<char, &CmdOption> = spec.iter().map(|o| (o.short, o)).collect();
        let by_long: BTreeMap<&str, &CmdOption> =
            spec.iter().map(|o| (o.long.trim_end(), o)).collect();
        let mut i = 0;
        while i < argv.len() {
            let a = &argv[i];
            if a.starts_with("--") {
                let body = &a[2..];
                let (name, inline) = match body.find('=') {
                    Some(p) => (&body[..p], Some(body[p + 1..].to_string())),
                    None => (body, None),
                };
                let name = name.trim();
                let short = by_long.get(name).map(|o| o.short).or_else(|| {
                    if name.chars().count() == 1 {
                        name.chars().next()
                    } else {
                        None
                    }
                });
                if let Some(s) = short {
                    let needs_arg = by_short.get(&s).map(|o| o.has_arg).unwrap_or(true);
                    let value = inline.or_else(|| {
                        if needs_arg && i + 1 < argv.len() && !argv[i + 1].starts_with('-') {
                            i += 1;
                            Some(argv[i].clone())
                        } else {
                            None
                        }
                    });
                    let v = value.unwrap_or_else(|| "true".to_string());
                    out.values.insert(s, v.clone());
                    out.long_values.insert(name.to_string(), v);
                }
                i += 1;
                continue;
            }
            if a.starts_with('-') && a.len() >= 2 {
                let body = &a[1..];
                // `-x=value` 形态。
                if let Some(p) = body.find('=') {
                    let (opt, val) = (&body[..p], body[p + 1..].to_string());
                    if let Some(s) = opt.chars().next() {
                        out.values.insert(s, val.clone());
                        if let Some(o) = by_short.get(&s) {
                            out.long_values.insert(o.long.trim_end().to_string(), val);
                        }
                    }
                    i += 1;
                    continue;
                }
                let s = body.chars().next().unwrap();
                let needs_arg = by_short.get(&s).map(|o| o.has_arg).unwrap_or(true);
                if needs_arg && i + 1 < argv.len() && !argv[i + 1].starts_with('-') {
                    let v = argv[i + 1].clone();
                    out.values.insert(s, v.clone());
                    if let Some(o) = by_short.get(&s) {
                        out.long_values.insert(o.long.trim_end().to_string(), v);
                    }
                    i += 2;
                } else {
                    out.values.insert(s, "true".to_string());
                    if let Some(o) = by_short.get(&s) {
                        out.long_values.insert(o.long.trim_end().to_string(), "true".to_string());
                    }
                    i += 1;
                }
                continue;
            }
            out.positional.push(a.clone());
            i += 1;
        }
        out
    }

    /// Java: `commandLine.hasOption('x')`。
    pub fn has(&self, short: char) -> bool {
        self.values.contains_key(&short)
    }

    /// Java: `commandLine.getOptionValue('x')`（`.trim()` 由各命令执行）。
    pub fn get(&self, short: char) -> Option<&str> {
        self.values.get(&short).map(|s| s.as_str())
    }

    /// Java: `getOptionValue('x', defaultValue)` 语义。
    pub fn get_or(&self, short: char, default: &str) -> String {
        self.values.get(&short).cloned().unwrap_or_else(|| default.to_string())
    }

    /// 布尔 flag（`has && parse::<bool>`；解析失败计 false，
    /// Java `Boolean.parseBoolean` 非 `"true"` 即 false 同义）。
    pub fn flag(&self, short: char) -> bool {
        self.values.get(&short).map(|v| v.trim().eq_ignore_ascii_case("true")).unwrap_or(false)
    }
}

/// 全局选项（`ServerUtil.buildCommandlineOptions` 的 `-n/--namesrvAddr` 与 `-h`，
/// `MQAdminStartup.main0` 的 `hasOption('n')` 分支对齐）。
pub const GLOBAL_OPTIONS: &[CmdOption] = &[
    CmdOption::new('n', "namesrvAddr", true, "Name server address list, eg: '192.168.0.1:9876;192.168.0.2:9876'"),
    CmdOption::flag('h', "help", "Print help"),
];

// ---------------------------------------------------------------------------
// SubCommand trait
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.tools.command.SubCommand`
///（`command/SubCommand.java:21-29`：`commandName/commandDesc/buildCommandlineOptions/execute`）。
///
/// `execute` 偏差：Java 签名 `execute(CommandLine, Options, RPCHook)`；
/// 此处为 `execute(&self, args: &CliArgs, admin: &dyn MQAdminExt, out: &mut dyn Write)`
///（输出经 sink，不直写 stdout；RPCHook 无 std 模型）。
pub trait SubCommand {
    /// Java: `commandName()`。
    fn command_name(&self) -> &'static str;
    /// Java: `commandDesc()`。
    fn command_desc(&self) -> &'static str;
    /// Java: `buildCommandlineOptions(options)` —— 返回本命令选项声明
    ///（含全局 `-n`；Java 由 `ServerUtil` 预置后叠加）。
    fn options(&self) -> Vec<CmdOption>;
    /// Java: `execute(...)`。
    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException>;
}

/// 缺失必填项时的统一报错（Java 侧多为 `ServerUtil.printCommandLineHelp` + return；
/// 此处返回 `SubCommandException`，由调用方打印 help——偏差已注）。
pub fn missing_option(cmd: &str, short: char) -> SubCommandException {
    SubCommandException::new(format!("mqadmin {} missing required option -{}", cmd, short))
}

/// `mqadmin <command> [options]` 帮助文本（`ServerUtil.printCommandLineHelp` 语义）。
pub fn command_help(cmd: &dyn SubCommand) -> String {
    let mut s = format!("usage: mqadmin {} [options]\n", cmd.command_name());
    s.push_str(&format!("  {}\n", cmd.command_desc()));
    for o in cmd.options() {
        if o.has_arg {
            s.push_str(&format!("   -{},--{} <arg>  {}\n", o.short, o.long.trim_end(), o.desc));
        } else {
            s.push_str(&format!("   -{},--{}  {}\n", o.short, o.long.trim_end(), o.desc));
        }
    }
    s
}

// ---------------------------------------------------------------------------
// CommandRegistry —— MQAdminStartup.initCommand / findSubCommand
// ---------------------------------------------------------------------------

/// Java: `MQAdminStartup.subCommandList + initCommand/findSubCommand/parseSubArgs`
///（`command/MQAdminStartup.java:70-88, 204-234`）。
///
/// - `initCommand(cmd)` → `register_boxed`
/// - `findSubCommand(name)` 的 `equalsIgnoreCase` → `find` 大小写不敏感
/// - `parseSubArgs`（去首元）→ `strip_subcommand_name`
pub struct CommandRegistry {
    ctors: HashMap<String, fn() -> Box<dyn SubCommand>>,
    order: Vec<String>,
}

impl CommandRegistry {
    /// Java: `new ArrayList<SubCommand>()`（空注册表）。
    pub fn new() -> Self {
        Self { ctors: HashMap::new(), order: Vec::new() }
    }

    /// Java: `initCommand(SubCommand command)`。
    pub fn register(&mut self, name: &'static str, ctor: fn() -> Box<dyn SubCommand>) {
        let key = name.to_ascii_lowercase();
        if !self.ctors.contains_key(&key) {
            self.order.push(name.to_string());
        }
        self.ctors.insert(key, ctor);
    }

    /// Java: `findSubCommand(name)`（大小写不敏感；无匹配回 `None`，
    /// Java 回 null 后打印 `The sub command %s not exist.`）。
    pub fn create(&self, name: &str) -> Option<Box<dyn SubCommand>> {
        self.ctors.get(&name.to_ascii_lowercase()).map(|c| c())
    }

    /// Java: `printHelp` 遍历序（注册序）。
    pub fn names_in_order(&self) -> &[String] {
        &self.order
    }
}

impl Default for CommandRegistry {
    fn default() -> Self {
        Self::new()
    }
}

fn boxed<T: SubCommand + Default + 'static>() -> Box<dyn SubCommand> {
    Box::new(T::default())
}

/// Java: `MQAdminStartup.parseSubArgs`（`MQAdminStartup.java:224-234`）：去首元（子命令名）。
pub fn strip_subcommand_name(args: &[String]) -> Vec<String> {
    if args.len() > 1 {
        args[1..].to_vec()
    } else {
        Vec::new()
    }
}

/// Java: `MQAdminStartup.printHelp`（`MQAdminStartup.java:212-221`）—— 返回文本经调用方输出。
pub fn startup_help_text(registry: &CommandRegistry, admin: &dyn MQAdminExt) -> String {
    let mut s = String::from("The most commonly used mqadmin commands are:\n");
    for name in registry.names_in_order() {
        if let Some(cmd) = registry.create(name) {
            s.push_str(&format!("   {:<20} {}\n", cmd.command_name(), cmd.command_desc()));
        }
    }
    let _ = admin;
    s.push_str("\nSee 'mqadmin help <command>' for more information on a specific command.\n");
    s
}

/// Java: `MQAdminStartup.initCommand()` 全量注册（`MQAdminStartup.java:156-227`，54 项原文序）。
///
/// 未注册但仍实现的命令（Java 同样存在但未 `initCommand`）：
/// `DecodeMessageIdCommond`、`ConsumerSubCommand`（`command/consumer/ConsumerSubCommand.java`）、
/// `GetConsumerStatusCommand`、`ResetOffsetByTimeOldCommand`——可直接构造。
pub fn default_registry() -> CommandRegistry {
    let mut r = CommandRegistry::new();
    r.register("updateTopic", boxed::<topic::UpdateTopicSubCommand>);
    r.register("deleteTopic", boxed::<topic::DeleteTopicSubCommand>);
    r.register("updateSubGroup", boxed::<consumer_cmd::UpdateSubGroupSubCommand>);
    r.register("deleteSubGroup", boxed::<consumer_cmd::DeleteSubscriptionGroupCommand>);
    r.register("updateBrokerConfig", boxed::<broker_cmd::UpdateBrokerConfigSubCommand>);
    r.register("updateTopicPerm", boxed::<topic::UpdateTopicPermSubCommand>);
    r.register("topicRoute", boxed::<topic::TopicRouteSubCommand>);
    r.register("topicStatus", boxed::<topic::TopicStatusSubCommand>);
    r.register("topicClusterList", boxed::<topic::TopicClusterSubCommand>);
    r.register("brokerStatus", boxed::<broker_cmd::BrokerStatusSubCommand>);
    r.register("queryMsgById", boxed::<message::QueryMsgByIdSubCommand>);
    r.register("queryMsgByKey", boxed::<message::QueryMsgByKeySubCommand>);
    r.register("queryMsgByUniqueKey", boxed::<message::QueryMsgByUniqueKeySubCommand>);
    r.register("queryMsgByOffset", boxed::<message::QueryMsgByOffsetSubCommand>);
    r.register("QueryMsgTraceById", boxed::<message::QueryMsgTraceByIdSubCommand>);
    r.register("printMsg", boxed::<message::PrintMessageSubCommand>);
    r.register("printMsgByQueue", boxed::<message::PrintMessageByQueueCommand>);
    r.register("sendMsgStatus", boxed::<broker_cmd::SendMsgStatusCommand>);
    r.register("brokerConsumeStats", boxed::<broker_cmd::BrokerConsumeStatsSubCommand>);
    r.register("producerConnection", boxed::<connection::ProducerConnectionSubCommand>);
    r.register("consumerConnection", boxed::<connection::ConsumerConnectionSubCommand>);
    r.register("consumerProgress", boxed::<consumer_cmd::ConsumerProgressSubCommand>);
    r.register("consumerStatus", boxed::<consumer_cmd::ConsumerStatusSubCommand>);
    r.register("cloneGroupOffset", boxed::<offset::CloneGroupOffsetCommand>);
    r.register("clusterList", boxed::<cluster::ClusterListSubCommand>);
    r.register("topicList", boxed::<topic::TopicListSubCommand>);
    r.register("updateKvConfig", boxed::<namesrv_cmd::UpdateKvConfigCommand>);
    r.register("deleteKvConfig", boxed::<namesrv_cmd::DeleteKvConfigCommand>);
    r.register("wipeWritePerm", boxed::<namesrv_cmd::WipeWritePermSubCommand>);
    r.register("addWritePerm", boxed::<namesrv_cmd::AddWritePermSubCommand>);
    r.register("resetOffsetByTime", boxed::<offset::ResetOffsetByTimeCommand>);
    r.register("updateOrderConf", boxed::<topic::UpdateOrderConfCommand>);
    r.register("cleanExpiredCQ", boxed::<broker_cmd::CleanExpiredCQSubCommand>);
    r.register("cleanUnusedTopic", boxed::<broker_cmd::CleanUnusedTopicCommand>);
    r.register("startMonitoring", boxed::<consumer_cmd::StartMonitoringSubCommand>);
    r.register("statsAll", boxed::<stats::StatsAllSubCommand>);
    r.register("allocateMQ", boxed::<topic::AllocateMQSubCommand>);
    r.register("checkMsgSendRT", boxed::<message::CheckMsgSendRTCommand>);
    r.register("clusterRT", boxed::<cluster::ClusterSendMsgRTCommand>);
    r.register("getNamesrvConfig", boxed::<namesrv_cmd::GetNamesrvConfigCommand>);
    r.register("updateNamesrvConfig", boxed::<namesrv_cmd::UpdateNamesrvConfigCommand>);
    r.register("getBrokerConfig", boxed::<broker_cmd::GetBrokerConfigCommand>);
    r.register("getConsumerConfig", boxed::<consumer_cmd::GetConsumerConfigSubCommand>);
    r.register("queryCq", boxed::<queue::QueryConsumeQueueCommand>);
    r.register("sendMessage", boxed::<message::SendMessageCommand>);
    r.register("consumeMessage", boxed::<message::ConsumeMessageCommand>);
    r.register("updateAclConfig", boxed::<acl::UpdateAccessConfigSubCommand>);
    r.register("deleteAccessConfig", boxed::<acl::DeleteAccessConfigSubCommand>);
    r.register("clusterAclConfigVersion", boxed::<acl::ClusterAclConfigVersionListSubCommand>);
    r.register("updateGlobalWhiteAddr", boxed::<acl::UpdateGlobalWhiteAddrSubCommand>);
    r.register("getAccessConfigSubCommand", boxed::<acl::GetAccessConfigSubCommand>);
    r.register("exportMetadata", boxed::<export::ExportMetadataCommand>);
    r.register("exportConfigs", boxed::<export::ExportConfigsCommand>);
    r.register("exportMetrics", boxed::<export::ExportMetricsCommand>);
    r
}

// ---------------------------------------------------------------------------
// CommandUtil
// ---------------------------------------------------------------------------

/// Java: `CommandUtil.ERROR_MESSAGE`（`command/CommandUtil.java:39-40`）。
pub const COMMAND_UTIL_ERROR_MESSAGE: &str = "Make sure the specified clusterName exists or the name server connected to is correct.";

/// Java: `CommandUtil#fetchMasterAndSlaveDistinguish`
///（`command/CommandUtil.java:43-76`：masterAddr（**可为 null**——`put(masterAddr,..)`
/// 在判空前，无 master 的 broker 也占 `null` 键；slave 判 `get(id)==null` 留空串，
/// 仅跳 `id==MASTER_ID`；`brokerData/brokerAddrs == null` 跳过；未知集群
/// `System.out.printf("[error] %s", ERROR_MESSAGE)` 后回空表）。
/// `[error]` 行写入 `out`（包注：Java 直打 stdout，此处注入）。
pub fn fetch_master_and_slave_distinguish(
    admin: &dyn MQAdminExt,
    cluster_name: &str,
    out: &mut dyn Write,
) -> Result<BTreeMap<Option<String>, Vec<String>>, AdminError> {
    use crate::common::mix_all::MASTER_ID;
    let mut out_map: BTreeMap<Option<String>, Vec<String>> = BTreeMap::new();
    let info = admin.examine_broker_cluster_info()?;
    let names = info.cluster_addr_table.get(cluster_name).cloned();
    let names = match names {
        Some(n) => n,
        // Java 61-66：未知集群打印 `[error]` 后**回空表**（非异常路径）。
        None => {
            let _ = write!(out, "[error] {COMMAND_UTIL_ERROR_MESSAGE}");
            return Ok(out_map);
        }
    };
    for broker_name in &names {
        let broker_data: Option<&BrokerData> = info.broker_addr_table.get(broker_name);
        let broker_data = match broker_data {
            Some(b) => b,
            // Java 49-51：`brokerData == null || getBrokerAddrs() == null` → continue。
            None => continue,
        };
        // Java 53-54：master 取值在判空前，null 亦 put（键 = null）。
        let master = broker_data.broker_addrs.get(&MASTER_ID).cloned();
        let slaves_entry = out_map.entry(master).or_default();
        for (id, addr) in &broker_data.broker_addrs {
            // Java 57-59：`get(id)==null || id==MASTER_ID` → continue（空串**保留**）。
            if *id == MASTER_ID {
                continue;
            }
            slaves_entry.push(addr.clone());
        }
    }
    Ok(out_map)
}

/// Java: `CommandUtil#fetchMasterAddrByClusterName`
///（`command/CommandUtil.java:78-103`：master 地址集；未知集群
/// `System.out.printf("[error] %s", ERROR_MESSAGE)` 后回空集）。
/// `[error]` 行写入 `out`（包注：Java 直打 stdout，此处注入）。
pub fn fetch_master_addr_by_cluster_name(
    admin: &dyn MQAdminExt,
    cluster_name: &str,
    out: &mut dyn Write,
) -> Result<HashSet<String>, AdminError> {
    use crate::common::mix_all::MASTER_ID;
    let mut masters = HashSet::new();
    let info = admin.examine_broker_cluster_info()?;
    let names = info.cluster_addr_table.get(cluster_name).cloned();
    match names {
        Some(names) => {
            for broker_name in names {
                if let Some(bd) = info.broker_addr_table.get(&broker_name) {
                    if let Some(addr) = bd.broker_addrs.get(&MASTER_ID) {
                        masters.insert(addr.clone());
                    }
                }
            }
        }
        // Java 98-100：else 分支 printf `[error]`，仍回集合。
        None => {
            let _ = write!(out, "[error] {COMMAND_UTIL_ERROR_MESSAGE}");
        }
    }
    Ok(masters)
}

/// Java: `CommandUtil#fetchMasterAndSlaveAddrByClusterName`
///（`command/CommandUtil.java:105-124`：全部地址集；未知集群 printf `[error]` 回空集）。
/// `[error]` 行写入 `out`（包注：Java 直打 stdout，此处注入）。
pub fn fetch_master_and_slave_addr_by_cluster_name(
    admin: &dyn MQAdminExt,
    cluster_name: &str,
    out: &mut dyn Write,
) -> Result<HashSet<String>, AdminError> {
    let mut addrs = HashSet::new();
    let info = admin.examine_broker_cluster_info()?;
    let names = info.cluster_addr_table.get(cluster_name).cloned();
    match names {
        Some(names) => {
            for broker_name in names {
                if let Some(bd) = info.broker_addr_table.get(&broker_name) {
                    addrs.extend(bd.broker_addrs.values().cloned());
                }
            }
        }
        // Java 119-121：else 分支 printf `[error]`，仍回集合。
        None => {
            let _ = write!(out, "[error] {COMMAND_UTIL_ERROR_MESSAGE}");
        }
    }
    Ok(addrs)
}

/// Java: `CommandUtil#fetchBrokerNameByClusterName`（:126-134）——
/// `get(clusterName)` **未判空即 `.isEmpty()`**：未知集群为 `null.isEmpty()`
/// → NPE；真实空集才 `throw Exception(ERROR_MESSAGE)`。此处未知集群
/// panic 模拟 NPE（进程内不可恢复错误，同 `mix_all` broker_vip_channel
/// 先例），空集转 `AdminError::client`。
pub fn fetch_broker_name_by_cluster_name(
    admin: &dyn MQAdminExt,
    cluster_name: &str,
) -> Result<BTreeSet<String>, AdminError> {
    let info = admin.examine_broker_cluster_info()?;
    let names = match info.cluster_addr_table.get(cluster_name) {
        Some(n) => n.clone(),
        // Java `null.isEmpty()` NPE 同形（:131 行）。
        None => panic!("NullPointerException: clusterAddrTable.get({cluster_name}) is null"),
    };
    if names.is_empty() {
        return Err(AdminError::client(COMMAND_UTIL_ERROR_MESSAGE));
    }
    Ok(names)
}

/// Java: `CommandUtil#fetchBrokerNameByAddr`
///（`command/CommandUtil.java:130-141`：遍历 `brokerAddrTable` 找含 addr 者；无匹配抛异常）。
pub fn fetch_broker_name_by_addr(
    admin: &dyn MQAdminExt,
    addr: &str,
) -> Result<String, AdminError> {
    let info = admin.examine_broker_cluster_info()?;
    for (name, bd) in &info.broker_addr_table {
        if bd.broker_addrs.values().any(|a| a == addr) {
            return Ok(name.clone());
        }
    }
    Err(AdminError::client(COMMAND_UTIL_ERROR_MESSAGE))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::admin::DefaultMQAdminExt;

    // SubCommandException 双构造（SubCommandException.java:20-34）。
    #[test]
    fn sub_command_exception_shapes() {
        assert_eq!(SubCommandException::new("m").to_string(), "m");
        assert_eq!(
            SubCommandException::with_cause("m", "c").to_string(),
            "m (caused by c)"
        );
    }

    // CliArgs：-x value / -x=value / --long value / flag / positional。
    #[test]
    fn cli_args_parse_forms() {
        let argv = vec![
            "-b".to_string(),
            "10.0.0.1".to_string(),
            "-c=v".to_string(),
            "--topic".to_string(),
            "T".to_string(),
            "-a".to_string(),
            "pos".to_string(),
        ];
        let spec = vec![
            CmdOption::new('b', "brokerAddr", true, ""),
            CmdOption::new('c', "cluster", true, ""),
            CmdOption::new('t', "topic", true, ""),
            CmdOption::flag('a', "active", ""),
        ];
        let args = CliArgs::parse(&argv, &spec);
        assert_eq!(args.get('b'), Some("10.0.0.1"));
        assert_eq!(args.get('c'), Some("v"));
        assert_eq!(args.get('t'), Some("T"));
        assert!(args.has('a') && args.flag('a'));
        assert_eq!(args.positional, vec!["pos".to_string()]);
    }

    // 空 argv 守卫。
    #[test]
    fn cli_args_empty_guard() {
        let args = CliArgs::parse(&[], &[]);
        assert!(!args.has('b'));
        assert!(args.positional.is_empty());
    }

    // 注册表：54 命令（MQAdminStartup.java:initCommand 54 个 initCommand(new …) 调用），大小写不敏感。
    #[test]
    fn default_registry_covers_init_command() {
        let r = default_registry();
        assert_eq!(r.names_in_order().len(), 54);
        assert!(r.create("updatetopic").is_some());
        assert!(r.create("QueryMsgTraceById").is_some());
        assert!(r.create("noSuchCommand").is_none());
    }

    // strip_subcommand_name（MQAdminStartup.java:224-234）。
    #[test]
    fn strip_subcommand_name_drops_first() {
        let argv = vec!["topicList".to_string(), "-c".to_string()];
        assert_eq!(strip_subcommand_name(&argv), vec!["-c".to_string()]);
        assert!(strip_subcommand_name(&["only".to_string()]).is_empty());
    }

    // CommandUtil：主从区分（CommandUtil.java:43-76），含 MASTER_ID 跳过、
    // null-master 占键、空串 slave 保留与未知集群 `[error]` 打印回空表。
    #[test]
    fn command_util_master_slave() {
        use crate::namesrv::route::BrokerData;
        use std::collections::HashMap;
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let mut broker_addrs = HashMap::new();
        broker_addrs.insert(0i64, "10.0.0.1:10911".to_string());
        broker_addrs.insert(1i64, "10.0.0.2:10911".to_string());
        admin
            .inner
            .cluster_info
            .lock()
            .unwrap()
            .broker_addr_table
            .insert(
                "b0".to_string(),
                BrokerData {
                    cluster: "C".to_string(),
                    broker_name: "b0".to_string(),
                    broker_addrs,
                },
            );
        admin
            .inner
            .cluster_info
            .lock()
            .unwrap()
            .cluster_addr_table
            .insert("C".to_string(), ["b0".to_string()].into_iter().collect());
        let mut sink = Vec::new();
        let map = fetch_master_and_slave_distinguish(&admin, "C", &mut sink).unwrap();
        assert_eq!(
            map.get(&Some("10.0.0.1:10911".to_string())),
            Some(&vec!["10.0.0.2:10911".to_string()])
        );
        assert!(sink.is_empty(), "已知集群不打印 [error]");
        let mut sink2 = Vec::new();
        let empty = fetch_master_and_slave_distinguish(&admin, "NOPE", &mut sink2).unwrap();
        assert!(empty.is_empty());
        // Java 61-66：未知集群 printf `[error] %s`。
        assert!(String::from_utf8_lossy(&sink2).contains("[error] Make sure"));
        // 无 master 的 broker：Java :53-54 null 亦占键（键 = None），slave 留列。
        admin
            .inner
            .cluster_info
            .lock()
            .unwrap()
            .broker_addr_table
            .insert(
                "b1".to_string(),
                BrokerData {
                    cluster: "C".to_string(),
                    broker_name: "b1".to_string(),
                    broker_addrs: {
                        let mut m = HashMap::new();
                        m.insert(1i64, String::new()); // 空串地址保留（:57-59 判 null 非 empty）
                        m
                    },
                },
            );
        admin
            .inner
            .cluster_info
            .lock()
            .unwrap()
            .cluster_addr_table
            .get_mut("C")
            .unwrap()
            .insert("b1".to_string());
        let mut sink3 = Vec::new();
        let map2 = fetch_master_and_slave_distinguish(&admin, "C", &mut sink3).unwrap();
        assert_eq!(
            map2.get(&None),
            Some(&vec![String::new()]),
            "null master 占键 + 空串 slave 保留"
        );
        assert_eq!(
            fetch_broker_name_by_addr(&admin, "10.0.0.2:10911").unwrap(),
            "b0"
        );
        // 未知集群 → Java `null.isEmpty()` NPE panic（:131 行）。
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = fetch_broker_name_by_cluster_name(&admin, "NOPE");
        }));
        assert!(result.is_err(), "未知集群应 panic（NPE 同形）");
        // 真实空集 → Exception(ERROR_MESSAGE)。
        admin
            .inner
            .cluster_info
            .lock()
            .unwrap()
            .cluster_addr_table
            .insert("EMPTY".to_string(), BTreeSet::new());
        assert!(fetch_broker_name_by_cluster_name(&admin, "EMPTY").is_err());
    }
}
