//! namesrv 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.namesrv`（tag 42df791，6 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `AddWritePermSubCommand` | `command/namesrv/AddWritePermSubCommand.java` | `addWritePerm` / `Add write perm of broker in all name server you defined in the -n param` |
//! | `DeleteKvConfigCommand` | `command/namesrv/DeleteKvConfigCommand.java` | `deleteKvConfig` / `Delete KV config.` |
//! | `GetNamesrvConfigCommand` | `command/namesrv/GetNamesrvConfigCommand.java` | `getNamesrvConfig` / `Get configs of name server.` |
//! | `UpdateKvConfigCommand` | `command/namesrv/UpdateKvConfigCommand.java` | `updateKvConfig` / `Create or update KV config.` |
//! | `UpdateNamesrvConfigCommand` | `command/namesrv/UpdateNamesrvConfigCommand.java` | `updateNamesrvConfig` / `Update configs of name server.` |
//! | `WipeWritePermSubCommand` | `command/namesrv/WipeWritePermSubCommand.java` | `wipeWritePerm` / `Wipe write perm of broker in all name server you defined in the -n param` |
//!
//! `-n` 说明：Java 经 `ServerUtil` 全局选项并入同一 `CommandLine` 后 `getOptionValue('n')`；
//! 此处 `CliArgs::parse` 对未知短选项仍收值（`mod.rs:parse` 分支），故各命令直接 `args.get('n')`
//! 并按 `servers.trim().split(";")` 展开（空/缺席 → 空片，对齐 Java `serverList == null`
//! 时取 namesrv 侧默认的语义）。

use super::{missing_option, CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::tools::admin::MQAdminExt;
use std::io::Write;

/// `-n` 全局 namesrv 列表展开（`;` 分隔；缺席/空 → 空 vec）。
/// Java: `command/namesrv/GetNamesrvConfigCommand.java:66-74` 与
/// `command/namesrv/UpdateNamesrvConfigCommand.java` 同形段
///（`servers == null || length == 0 → serverList = null`；此处以空 vec 表 null——
/// `get_name_server_config/update_name_server_config` 空片即取默认，语义同义）。
pub fn split_namesrv_list(args: &CliArgs) -> Vec<String> {
    match args.get('n') {
        Some(s) if !s.trim().is_empty() => s
            .trim()
            .split(';')
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect(),
        _ => Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// addWritePerm
// ---------------------------------------------------------------------------

/// Java: `command/namesrv/AddWritePermSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct AddWritePermOptions {
    /// Java: `-b brokerName("broker name")`（必填）。
    pub broker_name: String,
}

impl AddWritePermOptions {
    /// Java: `getOptionValue('b').trim()`（缺失回 help；此处回错）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            broker_name: args
                .get('b')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("addWritePerm", 'b'))?,
        })
    }
}

/// Java: `command/namesrv/AddWritePermSubCommand.java`。
#[derive(Debug, Default)]
pub struct AddWritePermSubCommand;

impl SubCommand for AddWritePermSubCommand {
    fn command_name(&self) -> &'static str {
        "addWritePerm"
    }

    fn command_desc(&self) -> &'static str {
        "Add write perm of broker in all name server you defined in the -n param"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![CmdOption::new('b', "brokerName", true, "broker name")]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = AddWritePermOptions::parse(args)?;
        // Java: `namesrvList != null` 空守卫（D2/D4 经验：空集守卫先行）；
        // 逐 ns try/catch 独立（失败打 Failed 行后继续——顺序 if/continue 同义）。
        for ns in admin.get_name_server_address_list() {
            match admin.add_write_perm_of_broker(&ns, &opts.broker_name) {
                Ok(n) => {
                    let _ = writeln!(
                        out,
                        "add write perm of broker[{}] in name server[{}] OK, {}",
                        opts.broker_name, ns, n
                    );
                }
                Err(e) => {
                    let _ = writeln!(
                        out,
                        "add write perm of broker[{}] in name server[{}] Failed: {}",
                        opts.broker_name, ns, e
                    );
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// deleteKvConfig
// ---------------------------------------------------------------------------

/// Java: `command/namesrv/DeleteKvConfigCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct DeleteKvConfigOptions {
    /// Java: `-s namespace("set the namespace")`（必填）。
    pub namespace: String,
    /// Java: `-k key("set the key name")`（必填）。
    pub key: String,
}

impl DeleteKvConfigOptions {
    /// Java: 双必填 `.trim()`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            namespace: args
                .get('s')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("deleteKvConfig", 's'))?,
            key: args
                .get('k')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("deleteKvConfig", 'k'))?,
        })
    }
}

/// Java: `command/namesrv/DeleteKvConfigCommand.java`。
#[derive(Debug, Default)]
pub struct DeleteKvConfigCommand;

impl SubCommand for DeleteKvConfigCommand {
    fn command_name(&self) -> &'static str {
        "deleteKvConfig"
    }

    fn command_desc(&self) -> &'static str {
        "Delete KV config."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('s', "namespace", true, "set the namespace"),
            CmdOption::new('k', "key", true, "set the key name"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = DeleteKvConfigOptions::parse(args)?;
        admin
            .delete_kv_config(&opts.namespace, &opts.key)
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(out, "delete kv config from namespace success.");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// getNamesrvConfig
// ---------------------------------------------------------------------------

/// Java: `command/namesrv/GetNamesrvConfigCommand.java`（零选项）。
#[derive(Debug, Clone, Default)]
pub struct GetNamesrvConfigOptions {
    /// 全局 `-n` 展开（见包注）。
    pub servers: Vec<String>,
}

impl GetNamesrvConfigOptions {
    /// Java: `buildCommandlineOptions` 返回原 options（无本命令选项）。
    pub fn parse(args: &CliArgs) -> Self {
        Self { servers: split_namesrv_list(args) }
    }
}

/// Java: `command/namesrv/GetNamesrvConfigCommand.java`。
#[derive(Debug, Default)]
pub struct GetNamesrvConfigCommand;

impl SubCommand for GetNamesrvConfigCommand {
    fn command_name(&self) -> &'static str {
        "getNamesrvConfig"
    }

    fn command_desc(&self) -> &'static str {
        "Get configs of name server."
    }

    fn options(&self) -> Vec<CmdOption> {
        Vec::new()
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = GetNamesrvConfigOptions::parse(args);
        let cfgs = admin
            .get_name_server_config(&opts.servers)
            .map_err(SubCommandException::from_admin)?;
        for (server, props) in &cfgs {
            let _ = writeln!(out, "============{}============", server);
            let mut keys: Vec<&String> = props.keys().collect();
            keys.sort();
            for k in keys {
                let _ = writeln!(out, "{:<50}=  {}", k, props[k]);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// updateKvConfig
// ---------------------------------------------------------------------------

/// Java: `command/namesrv/UpdateKvConfigCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct UpdateKvConfigOptions {
    /// Java: `-s namespace`（必填）。
    pub namespace: String,
    /// Java: `-k key`（必填）。
    pub key: String,
    /// Java: `-v value`（必填）。
    pub value: String,
}

impl UpdateKvConfigOptions {
    /// Java: 三必填 `.trim()`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            namespace: args
                .get('s')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateKvConfig", 's'))?,
            key: args
                .get('k')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateKvConfig", 'k'))?,
            value: args
                .get('v')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateKvConfig", 'v'))?,
        })
    }
}

/// Java: `command/namesrv/UpdateKvConfigCommand.java`。
#[derive(Debug, Default)]
pub struct UpdateKvConfigCommand;

impl SubCommand for UpdateKvConfigCommand {
    fn command_name(&self) -> &'static str {
        "updateKvConfig"
    }

    fn command_desc(&self) -> &'static str {
        "Create or update KV config."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('s', "namespace", true, "set the namespace"),
            CmdOption::new('k', "key", true, "set the key name"),
            CmdOption::new('v', "value", true, "set the key value"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = UpdateKvConfigOptions::parse(args)?;
        admin
            .create_and_update_kv_config(&opts.namespace, &opts.key, &opts.value)
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(out, "create or update kv config to namespace success.");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// updateNamesrvConfig
// ---------------------------------------------------------------------------

/// Java: `command/namesrv/UpdateNamesrvConfigCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct UpdateNamesrvConfigOptions {
    /// Java: `-k key("config key")`（必填）。
    pub key: String,
    /// Java: `-v value("config value")`（必填）。
    pub value: String,
    /// 全局 `-n` 展开（见包注）。
    pub servers: Vec<String>,
}

impl UpdateNamesrvConfigOptions {
    /// Java: `-k/-v` 必填 `.trim()`；`Properties.put(key, value)` 单条目。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            key: args
                .get('k')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateNamesrvConfig", 'k'))?,
            value: args
                .get('v')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateNamesrvConfig", 'v'))?,
            servers: split_namesrv_list(args),
        })
    }
}

/// Java: `command/namesrv/UpdateNamesrvConfigCommand.java`。
#[derive(Debug, Default)]
pub struct UpdateNamesrvConfigCommand;

impl SubCommand for UpdateNamesrvConfigCommand {
    fn command_name(&self) -> &'static str {
        "updateNamesrvConfig"
    }

    fn command_desc(&self) -> &'static str {
        "Update configs of name server."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('k', "key", true, "config key"),
            CmdOption::new('v', "value", true, "config value"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = UpdateNamesrvConfigOptions::parse(args)?;
        // Java: `update config success!%s\n%s : %s`（`serverList == null ? "" : serverList`）。
        let props = [(opts.key.clone(), opts.value.clone())];
        admin
            .update_name_server_config(&props, &opts.servers)
            .map_err(SubCommandException::from_admin)?;
        if opts.servers.is_empty() {
            let _ = writeln!(out, "update name server config success!: {} : {}", opts.key, opts.value);
        } else {
            let _ = writeln!(
                out,
                "update name server config success!{:?}\n{} : {}",
                opts.servers, opts.key, opts.value
            );
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// wipeWritePerm
// ---------------------------------------------------------------------------

/// Java: `command/namesrv/WipeWritePermSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct WipeWritePermOptions {
    /// Java: `-b brokerName("broker name")`（必填）。
    pub broker_name: String,
}

impl WipeWritePermOptions {
    /// Java: `getOptionValue('b').trim()`（缺失回 help；此处回错）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            broker_name: args
                .get('b')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("wipeWritePerm", 'b'))?,
        })
    }
}

/// Java: `command/namesrv/WipeWritePermSubCommand.java`。
#[derive(Debug, Default)]
pub struct WipeWritePermSubCommand;

impl SubCommand for WipeWritePermSubCommand {
    fn command_name(&self) -> &'static str {
        "wipeWritePerm"
    }

    fn command_desc(&self) -> &'static str {
        "Wipe write perm of broker in all name server you defined in the -n param"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![CmdOption::new('b', "brokerName", true, "broker name")]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = WipeWritePermOptions::parse(args)?;
        for ns in admin.get_name_server_address_list() {
            match admin.wipe_write_perm_of_broker(&ns, &opts.broker_name) {
                Ok(n) => {
                    let _ = writeln!(
                        out,
                        "wipe write perm of broker[{}] in name server[{}] OK, {}",
                        opts.broker_name, ns, n
                    );
                }
                Err(e) => {
                    let _ = writeln!(
                        out,
                        "wipe write perm of broker[{}] in name server[{}] Failed: {}",
                        opts.broker_name, ns, e
                    );
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::admin::DefaultMQAdminExt;
    use crate::tools::command::default_registry;

    // 注册名（initCommand 54 项中的 6 项）。
    #[test]
    fn namesrv_commands_registered() {
        let r = default_registry();
        for n in [
            "addWritePerm",
            "deleteKvConfig",
            "getNamesrvConfig",
            "updateKvConfig",
            "updateNamesrvConfig",
            "wipeWritePerm",
        ] {
            assert!(r.create(n).is_some(), "{}", n);
        }
        assert!(r.create("ADDWRITEPERM").is_some());
    }

    // -n 切分：`;` 分隔、去空（GetNamesrvConfigCommand:66-74）。
    #[test]
    fn split_namesrv_list_shape() {
        let spec = GetNamesrvConfigCommand.options();
        let a = CliArgs::parse(
            &["-n".to_string(), "a:9876;b:9876;;".to_string()],
            &spec,
        );
        assert_eq!(split_namesrv_list(&a), vec!["a:9876".to_string(), "b:9876".to_string()]);
        let e = CliArgs::parse(&[], &spec);
        assert!(split_namesrv_list(&e).is_empty());
    }

    // 双必填校验。
    #[test]
    fn kv_options_required() {
        let spec = DeleteKvConfigCommand.options();
        let a = CliArgs::parse(&["-s".to_string(), "ns".to_string()], &spec);
        assert!(DeleteKvConfigOptions::parse(&a).is_err());
        let u = CliArgs::parse(
            &["-s".to_string(), "ns".to_string(), "-k".to_string(), "k".to_string()],
            &spec,
        );
        assert!(DeleteKvConfigOptions::parse(&u).is_ok());
    }

    // kv 往返（内存 admin）。
    #[test]
    fn kv_round_trip() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = UpdateKvConfigCommand;
        let a = CliArgs::parse(
            &[
                "-s".to_string(), "NS".to_string(),
                "-k".to_string(), "k".to_string(),
                "-v".to_string(), "v".to_string(),
            ],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().contains("success"));
        assert_eq!(admin.get_kv_config("NS", "k").unwrap(), "v");
        let del = DeleteKvConfigCommand;
        let d = CliArgs::parse(
            &["-s".to_string(), "NS".to_string(), "-k".to_string(), "k".to_string()],
            &del.options(),
        );
        let mut out2 = Vec::new();
        del.execute(&d, &admin, &mut out2).unwrap();
        assert!(admin.get_kv_config("NS", "k").is_err());
    }

    // wipe/add 逐 ns 行输出（含失败行继续语义——空 ns 列表时零行但 Ok）。
    #[test]
    fn perm_commands_empty_ns_ok() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = WipeWritePermSubCommand;
        let a = CliArgs::parse(&["-b".to_string(), "b".to_string()], &cmd.options());
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        assert!(out.is_empty());
        assert!(WipeWritePermOptions::parse(&CliArgs::parse(&[], &cmd.options())).is_err());
    }
}
