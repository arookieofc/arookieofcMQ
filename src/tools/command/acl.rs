//! acl 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.acl`（tag 42df791，5 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `ClusterAclConfigVersionListSubCommand` | `command/acl/ClusterAclConfigVersionListSubCommand.java` | `clusterAclConfigVersion` / `List all of acl config version information in cluster` |
//! | `DeleteAccessConfigSubCommand` | `command/acl/DeleteAccessConfigSubCommand.java` | `deleteAccessConfig` / `Delete Acl Config Account in broker` |
//! | `GetAccessConfigSubCommand` | `command/acl/GetAccessConfigSubCommand.java` | `getAccessConfigSubCommand` / `List all of acl config information in cluster` |
//! | `UpdateAccessConfigSubCommand` | `command/acl/UpdateAccessConfigSubCommand.java` | `updateAclConfig` / `Update acl config yaml file in broker` |
//! | `UpdateGlobalWhiteAddrSubCommand` | `command/acl/UpdateGlobalWhiteAddrSubCommand.java` | `updateGlobalWhiteAddr` / `Update global white address for acl Config File in broker` |
//!
//! 选项映射（Java `new Option(short, long, hasArg, desc)` → `CmdOption`，逐命令见 `options()`）。

use super::{missing_option, CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::tools::admin::{PlainAccessConfig, MQAdminExt};
use std::io::Write;

// ---------------------------------------------------------------------------
// 共用：-b brokerAddr / -c clusterName 互斥组（Java OptionGroup）
// ---------------------------------------------------------------------------

/// Java 各 acl 命令的 `-b brokerAddr / -c clusterName` 互斥组。
#[derive(Debug, Clone, Default)]
pub struct BrokerOrCluster {
    /// Java: `-b brokerAddr`。
    pub broker_addr: Option<String>,
    /// Java: `-c clusterName`。
    pub cluster_name: Option<String>,
}

impl BrokerOrCluster {
    /// Java: `if (hasOption('b')) {...} else if (hasOption('c')) {...}`。
    pub fn parse(args: &CliArgs) -> Self {
        let broker_addr = args.get('b').map(|s| s.trim().to_string());
        let mut out = Self { broker_addr, cluster_name: None };
        // 顺序 if（D2/D4 经验）：b 优先，c 仅在 b 缺席时取值（Java else-if 同义）。
        if out.broker_addr.is_none() {
            out.cluster_name = args.get('c').map(|s| s.trim().to_string());
        }
        out
    }

    /// 解析目标地址表：单 broker 直用；cluster 经 `fetchMasterAddrByClusterName` 展开。
    pub fn resolve_addrs(&self, admin: &dyn MQAdminExt) -> Result<Vec<String>, SubCommandException> {
        if let Some(b) = &self.broker_addr {
            return Ok(vec![b.clone()]);
        }
        if let Some(c) = &self.cluster_name {
            // Java CommandUtil 直打 System.out（`[error]` 分支），此处同源。
            let mut stdout = std::io::stdout();
            let set = super::fetch_master_addr_by_cluster_name(admin, c, &mut stdout)
                .map_err(SubCommandException::from_admin)?;
            let mut v: Vec<String> = set.into_iter().collect();
            v.sort();
            return Ok(v);
        }
        Err(SubCommandException::new("need -b brokerAddr or -c clusterName"))
    }
}

fn broker_or_cluster_options() -> Vec<CmdOption> {
    vec![
        CmdOption::new('b', "brokerAddr", true, "broker address"),
        CmdOption::new('c', "clusterName", true, "cluster name"),
    ]
}

// ---------------------------------------------------------------------------
// clusterAclConfigVersion
// ---------------------------------------------------------------------------

/// Java: `command/acl/ClusterAclConfigVersionListSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ClusterAclConfigVersionListOptions {
    /// `-b / -c` 互斥组。
    pub target: BrokerOrCluster,
}

impl ClusterAclConfigVersionListOptions {
    /// Java: 选项组 `-b brokerAddr("query acl config version for which broker")` /
    /// `-c clusterName("query acl config version for specified cluster")`。
    pub fn parse(args: &CliArgs) -> Self {
        Self { target: BrokerOrCluster::parse(args) }
    }
}

/// Java: `command/acl/ClusterAclConfigVersionListSubCommand.java`。
#[derive(Debug, Default)]
pub struct ClusterAclConfigVersionListSubCommand;

impl SubCommand for ClusterAclConfigVersionListSubCommand {
    fn command_name(&self) -> &'static str {
        "clusterAclConfigVersion"
    }

    fn command_desc(&self) -> &'static str {
        "List all of acl config version information in cluster"
    }

    fn options(&self) -> Vec<CmdOption> {
        broker_or_cluster_options()
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ClusterAclConfigVersionListOptions::parse(args);
        let addrs = opts.target.resolve_addrs(admin)?;
        for addr in &addrs {
            let info = admin
                .examine_broker_cluster_acl_version_info(addr)
                .map_err(SubCommandException::from_admin)?;
            let mut versions: Vec<(&String, &String)> = info.versions.iter().collect();
            versions.sort_by(|a, b| a.0.cmp(b.0));
            for (broker, version) in versions {
                let _ = writeln!(out, "{}: aclConfigVersion={}", broker, version);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// deleteAccessConfig
// ---------------------------------------------------------------------------

/// Java: `command/acl/DeleteAccessConfigSubCommand.java`（`-a accessKey` 必填）。
#[derive(Debug, Clone, Default)]
pub struct DeleteAccessConfigOptions {
    /// `-b / -c` 互斥组。
    pub target: BrokerOrCluster,
    /// Java: `-a accessKey("set accessKey in acl config file for deleting which account")`。
    pub access_key: String,
}

impl DeleteAccessConfigOptions {
    /// Java: `commandLine.getOptionValue('a')`（缺失回 help；此处回错）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            target: BrokerOrCluster::parse(args),
            access_key: args
                .get('a')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("deleteAccessConfig", 'a'))?,
        })
    }
}

/// Java: `command/acl/DeleteAccessConfigSubCommand.java`。
#[derive(Debug, Default)]
pub struct DeleteAccessConfigSubCommand;

impl SubCommand for DeleteAccessConfigSubCommand {
    fn command_name(&self) -> &'static str {
        "deleteAccessConfig"
    }

    fn command_desc(&self) -> &'static str {
        "Delete Acl Config Account in broker"
    }

    fn options(&self) -> Vec<CmdOption> {
        let mut o = broker_or_cluster_options();
        o.push(CmdOption::new(
            'a',
            "accessKey",
            true,
            "set accessKey in acl config file for deleting which account",
        ));
        o
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = DeleteAccessConfigOptions::parse(args)?;
        let addrs = opts.target.resolve_addrs(admin)?;
        for addr in &addrs {
            admin
                .delete_plain_access_config(addr, &opts.access_key)
                .map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "delete accessKey {} from {} success", opts.access_key, addr);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// getAccessConfigSubCommand
// ---------------------------------------------------------------------------

/// Java: `command/acl/GetAccessConfigSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct GetAccessConfigOptions {
    /// `-b / -c` 互斥组。
    pub target: BrokerOrCluster,
}

impl GetAccessConfigOptions {
    /// Java: 选项组 `-b brokerAddr("query acl config version for which broker")` /
    /// `-c clusterName("query acl config version for specified cluster")`。
    pub fn parse(args: &CliArgs) -> Self {
        Self { target: BrokerOrCluster::parse(args) }
    }
}

/// Java: `command/acl/GetAccessConfigSubCommand.java`。
#[derive(Debug, Default)]
pub struct GetAccessConfigSubCommand;

impl SubCommand for GetAccessConfigSubCommand {
    fn command_name(&self) -> &'static str {
        "getAccessConfigSubCommand"
    }

    fn command_desc(&self) -> &'static str {
        "List all of acl config information in cluster"
    }

    fn options(&self) -> Vec<CmdOption> {
        broker_or_cluster_options()
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = GetAccessConfigOptions::parse(args);
        let addrs = opts.target.resolve_addrs(admin)?;
        for addr in &addrs {
            let cfg =
                admin.examine_broker_cluster_acl_config(addr).map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "broker: {}", addr);
            let _ = writeln!(
                out,
                "globalWhiteRemoteAddresses: {}",
                cfg.global_white_remote_addresses.join(",")
            );
            let mut keys: Vec<&String> = cfg.plain_access_configs.keys().collect();
            keys.sort();
            for k in keys {
                let _ = writeln!(out, "  accessKey: {}", k);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// updateAclConfig
// ---------------------------------------------------------------------------

/// Java: `command/acl/UpdateAccessConfigSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct UpdateAccessConfigOptions {
    /// `-b / -c` 互斥组。
    pub target: BrokerOrCluster,
    /// Java: `-a accessKey`（必填）。
    pub access_key: String,
    /// Java: `-s secretKey`（`hasOption('s')` 守卫，可选）。
    pub secret_key: Option<String>,
    /// Java: `-w whiteRemoteAddress`。
    pub white_remote_address: Option<String>,
    /// Java: `-i defaultTopicPerm`。
    pub default_topic_perm: Option<String>,
    /// Java: `-u defaultGroupPerm`。
    pub default_group_perm: Option<String>,
    /// Java: `-t topicPerms("topicA=DENY,topicD=SUB")`。
    pub topic_perms: Option<String>,
    /// Java: `-g groupPerms("groupD=DENY,groupD=SUB")`。
    pub group_perms: Option<String>,
    /// Java: `-m admin`（`hasOption('m')` 守卫）。
    pub admin_flag: Option<String>,
}

impl UpdateAccessConfigOptions {
    /// Java: 必填 `-a`；其余 `hasOption` 守卫逐项取值。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            target: BrokerOrCluster::parse(args),
            access_key: args
                .get('a')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateAclConfig", 'a'))?,
            secret_key: args.get('s').map(|s| s.trim().to_string()),
            white_remote_address: args.get('w').map(|s| s.trim().to_string()),
            default_topic_perm: args.get('i').map(|s| s.trim().to_string()),
            default_group_perm: args.get('u').map(|s| s.trim().to_string()),
            topic_perms: args.get('t').map(|s| s.trim().to_string()),
            group_perms: args.get('g').map(|s| s.trim().to_string()),
            admin_flag: args.get('m').map(|s| s.trim().to_string()),
        })
    }
}

/// Java: `command/acl/UpdateAccessConfigSubCommand.java`。
#[derive(Debug, Default)]
pub struct UpdateAccessConfigSubCommand;

impl SubCommand for UpdateAccessConfigSubCommand {
    fn command_name(&self) -> &'static str {
        "updateAclConfig"
    }

    fn command_desc(&self) -> &'static str {
        "Update acl config yaml file in broker"
    }

    fn options(&self) -> Vec<CmdOption> {
        let mut o = broker_or_cluster_options();
        o.push(CmdOption::new('a', "accessKey", true, "set accessKey in acl config file"));
        o.push(CmdOption::new('s', "secretKey", true, "set secretKey in acl config file"));
        o.push(CmdOption::new(
            'w',
            "whiteRemoteAddress",
            true,
            "set white ip Address for account in acl config file",
        ));
        o.push(CmdOption::new('i', "defaultTopicPerm", true, "set default topicPerm in acl config file"));
        o.push(CmdOption::new('u', "defaultGroupPerm", true, "set default GroupPerm in acl config file"));
        o.push(CmdOption::new(
            't',
            "topicPerms",
            true,
            "set topicPerms list,eg: topicA=DENY,topicD=SUB",
        ));
        o.push(CmdOption::new(
            'g',
            "groupPerms",
            true,
            "set groupPerms list,eg: groupD=DENY,groupD=SUB",
        ));
        o.push(CmdOption::new('m', "admin", true, "set admin flag in acl config file"));
        o
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        fn parse_perm(v: Option<&String>) -> i32 {
            v.and_then(|s| s.parse::<i32>().ok()).unwrap_or(0)
        }
        fn split_list(v: Option<&String>) -> Vec<String> {
            v.map(|s| s.split(',').map(|p| p.trim().to_string()).filter(|p| !p.is_empty()).collect())
                .unwrap_or_default()
        }
        let opts = UpdateAccessConfigOptions::parse(args)?;
        let config = PlainAccessConfig {
            access_key: opts.access_key.clone(),
            secret_key: opts.secret_key.clone().unwrap_or_default(),
            white_remote_address: opts.white_remote_address.clone().unwrap_or_default(),
            admin: opts.admin_flag.as_deref().map(|s| s.eq_ignore_ascii_case("true")).unwrap_or(false),
            default_topic_perm: parse_perm(opts.default_topic_perm.as_ref()),
            default_group_perm: parse_perm(opts.default_group_perm.as_ref()),
            topic_perms: split_list(opts.topic_perms.as_ref()),
            group_perms: split_list(opts.group_perms.as_ref()),
        };
        let addrs = opts.target.resolve_addrs(admin)?;
        for addr in &addrs {
            admin
                .create_and_update_plain_access_config(addr, &config)
                .map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "update accessKey {} to {} success", opts.access_key, addr);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// updateGlobalWhiteAddr
// ---------------------------------------------------------------------------

/// Java: `command/acl/UpdateGlobalWhiteAddrSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct UpdateGlobalWhiteAddrOptions {
    /// `-b / -c` 互斥组。
    pub target: BrokerOrCluster,
    /// Java: `-g globalWhiteRemoteAddresses("10.10.103.*,192.168.0.*")`。
    pub global_white_remote_addresses: Option<String>,
}

impl UpdateGlobalWhiteAddrOptions {
    /// Java: `-g` 可选（缺失透传空串更新）。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            target: BrokerOrCluster::parse(args),
            global_white_remote_addresses: args.get('g').map(|s| s.trim().to_string()),
        }
    }
}

/// Java: `command/acl/UpdateGlobalWhiteAddrSubCommand.java`。
#[derive(Debug, Default)]
pub struct UpdateGlobalWhiteAddrSubCommand;

impl SubCommand for UpdateGlobalWhiteAddrSubCommand {
    fn command_name(&self) -> &'static str {
        "updateGlobalWhiteAddr"
    }

    fn command_desc(&self) -> &'static str {
        "Update global white address for acl Config File in broker"
    }

    fn options(&self) -> Vec<CmdOption> {
        let mut o = broker_or_cluster_options();
        o.push(CmdOption::new(
            'g',
            "globalWhiteRemoteAddresses",
            true,
            "set globalWhiteRemoteAddress list,eg: 10.10.103.*,192.168.0.*",
        ));
        o
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = UpdateGlobalWhiteAddrOptions::parse(args);
        let value = opts.global_white_remote_addresses.clone().unwrap_or_default();
        let addrs = opts.target.resolve_addrs(admin)?;
        for addr in &addrs {
            admin
                .update_global_white_addr_config(addr, &value)
                .map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "update globalWhiteAddr to {} success", addr);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::admin::DefaultMQAdminExt;
    use crate::tools::command::default_registry;

    fn args(v: &[&str]) -> CliArgs {
        let spec = UpdateAccessConfigSubCommand.options();
        CliArgs::parse(&v.iter().map(|s| s.to_string()).collect::<Vec<_>>(), &spec)
    }

    // 选项映射：updateAclConfig 九选项齐全。
    #[test]
    fn update_acl_options_shape() {
        let shorts: Vec<char> =
            UpdateAccessConfigSubCommand.options().iter().map(|o| o.short).collect();
        for s in ['b', 'c', 'a', 's', 'w', 'i', 'u', 't', 'g', 'm'] {
            assert!(shorts.contains(&s), "missing -{}", s);
        }
    }

    // -a 必填。
    #[test]
    fn update_acl_requires_access_key() {
        let a = args(&["-b", "10.0.0.1"]);
        assert!(UpdateAccessConfigOptions::parse(&a).is_err());
    }

    // updateAclConfig 端到端（内存 admin）。
    #[test]
    fn update_acl_round_trip() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = UpdateAccessConfigSubCommand;
        let a = args(&["-b", "10.0.0.1", "-a", "k1", "-s", "s1", "-m", "true"]);
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("k1"));
        let cfg = admin.examine_broker_cluster_acl_config("10.0.0.1").unwrap();
        assert!(cfg.plain_access_configs.contains_key("k1"));
    }

    // 注册表可查（大小写不敏感）。
    #[test]
    fn acl_commands_registered() {
        let r = default_registry();
        for n in [
            "clusterAclConfigVersion",
            "deleteAccessConfig",
            "getAccessConfigSubCommand",
            "updateAclConfig",
            "updateGlobalWhiteAddr",
        ] {
            assert!(r.create(n).is_some(), "{}", n);
        }
    }
}
