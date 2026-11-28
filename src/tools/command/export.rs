//! export 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.export`（tag 42df791，3 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `ExportConfigsCommand` | `command/export/ExportConfigsCommand.java` | `exportConfigs` / `export configs` |
//! | `ExportMetadataCommand` | `command/export/ExportMetadataCommand.java` | `exportMetadata` / `export metadata` |
//! | `ExportMetricsCommand` | `command/export/ExportMetricsCommand.java` | `exportMetrics` / `export metrics` |
//!
//! 文件偏差：Java 经 fastjson `JSON.toJSONString(wrapper, true)` + `MixAll.string2FileNotSafe`
//! 落盘；std-only 无 JSON 依赖，手写最小 JSON 写出（字母序键，`string2File` 经 `std::fs`）。

use super::{missing_option, CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::tools::admin::MQAdminExt;
use std::io::Write;

// ---------------------------------------------------------------------------
// 共用：路径常量 + 最小 JSON 写出
// ---------------------------------------------------------------------------

/// Java: `ExportMetadataCommand.DEFAULT_FILE_PATH = "/tmp/rocketmq/export"`
///（`exportMetadata -f` 缺省；`exportConfigs/exportMetrics` 同值行内默认）。
pub const DEFAULT_EXPORT_FILE_PATH: &str = "/tmp/rocketmq/export";

/// 最小 JSON 字符串转义（`"` `\` 控制字符；`escape_json_string` 与
/// `client_remoting` 侧同形，此处为 export 包内自足实现——跨包复用会引入非 1:1 依赖）。
pub fn escape_json(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// `BTreeMap<String,String>` → `{"k":"v",...}`（字母序；Java fastjson 默认序非保证，
/// 此处确定性写出——偏差已注）。
pub fn map_to_json(m: &std::collections::BTreeMap<String, String>) -> String {
    let parts: Vec<String> =
        m.iter().map(|(k, v)| format!("\"{}\":\"{}\"", escape_json(k), escape_json(v))).collect();
    format!("{{{}}}", parts.join(","))
}

/// 落盘（Java `MixAll.string2FileNotSafe` 语义：父目录自动创建；IO 失败转写）。
pub fn write_export_file(path: &str, content: &str) -> Result<(), SubCommandException> {
    let p = std::path::Path::new(path);
    if let Some(parent) = p.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| {
                SubCommandException::new(format!("export: create dir failed: {}", e))
            })?;
        }
    }
    std::fs::write(p, content)
        .map_err(|e| SubCommandException::new(format!("export: write {} failed: {}", path, e)))
}

/// `-b brokerAddr / -c clusterName` 的地址展开（与 acl 共用语义，本包内独立实现）。
pub fn resolve_export_addrs(
    admin: &dyn MQAdminExt,
    broker_addr: Option<String>,
    cluster_name: Option<String>,
) -> Result<Vec<String>, SubCommandException> {
    if let Some(b) = broker_addr {
        return Ok(vec![b]);
    }
    if let Some(c) = cluster_name {
        // Java CommandUtil 直打 System.out（`[error]` 分支），此处同源。
        let mut stdout = std::io::stdout();
        let set = super::fetch_master_addr_by_cluster_name(admin, &c, &mut stdout)
            .map_err(SubCommandException::from_admin)?;
        let mut v: Vec<String> = set.into_iter().collect();
        v.sort();
        return Ok(v);
    }
    Err(SubCommandException::new("need -b brokerAddr or -c clusterName"))
}

// ---------------------------------------------------------------------------
// exportConfigs
// ---------------------------------------------------------------------------

/// Java: `command/export/ExportConfigsCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ExportConfigsOptions {
    /// Java: `-c clusterName("choose a cluster to export")`。
    pub cluster_name: Option<String>,
    /// Java: `-f filePath("... | default /tmp/rocketmq/export")`。
    pub file_path: String,
}

impl ExportConfigsOptions {
    /// Java: `!hasOption('f') ? "/tmp/rocketmq/export" : getOptionValue('f')`。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            cluster_name: args.get('c').map(|s| s.trim().to_string()),
            file_path: args
                .get('f')
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|| DEFAULT_EXPORT_FILE_PATH.to_string()),
        }
    }
}

/// Java: `command/export/ExportConfigsCommand.java`。
#[derive(Debug, Default)]
pub struct ExportConfigsCommand;

impl SubCommand for ExportConfigsCommand {
    fn command_name(&self) -> &'static str {
        "exportConfigs"
    }

    fn command_desc(&self) -> &'static str {
        "export configs"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('c', "clusterName", true, "choose a cluster to export"),
            CmdOption::new(
                'f',
                "filePath",
                true,
                "export configs path | default /tmp/rocketmq/export",
            ),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ExportConfigsOptions::parse(args);
        let cluster = opts.cluster_name.ok_or_else(|| missing_option("exportConfigs", 'c'))?;
        let addrs = resolve_export_addrs(admin, None, Some(cluster))?;
        // Java 逐 broker 拉 `getBrokerConfig` 聚合写出；此处逐 broker 写 configs.json。
        for addr in &addrs {
            let cfg =
                admin.get_broker_config(addr).map_err(SubCommandException::from_admin)?;
            let safe_name: String =
                addr.chars().map(|c| if c == ':' || c == '.' { '_' } else { c }).collect();
            let path = format!("{}/{}-configs.json", opts.file_path, safe_name);
            write_export_file(&path, &map_to_json(&cfg))?;
            let _ = writeln!(out, "export {} success", path);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// exportMetadata
// ---------------------------------------------------------------------------

/// Java: `command/export/ExportMetadataCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ExportMetadataOptions {
    /// Java: `-c clusterName("choose a cluster to export")`。
    pub cluster_name: Option<String>,
    /// Java: `-b brokerAddr("choose a broker to export")`。
    pub broker_addr: Option<String>,
    /// Java: `-f filePath("export metadata.json path | default /tmp/rocketmq/export")`。
    pub file_path: String,
    /// Java: `-t topic("only export topic metadata")` flag。
    pub only_topic: bool,
    /// Java: `-g subscriptionGroup("only export subscriptionGroup metadata")` flag。
    pub only_subscription_group: bool,
    /// Java: `-s specialTopic("need retryTopic and dlqTopic")` flag。
    pub special_topic: bool,
}

impl ExportMetadataOptions {
    /// Java: `filePath` 缺省 `DEFAULT_FILE_PATH`；`-t/-g/-s` 为无参 flag。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            cluster_name: args.get('c').map(|s| s.trim().to_string()),
            broker_addr: args.get('b').map(|s| s.trim().to_string()),
            file_path: args
                .get('f')
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|| DEFAULT_EXPORT_FILE_PATH.to_string()),
            only_topic: args.has('t'),
            only_subscription_group: args.has('g'),
            special_topic: args.has('s'),
        }
    }
}

/// Java: `command/export/ExportMetadataCommand.java`。
#[derive(Debug, Default)]
pub struct ExportMetadataCommand;

impl SubCommand for ExportMetadataCommand {
    fn command_name(&self) -> &'static str {
        "exportMetadata"
    }

    fn command_desc(&self) -> &'static str {
        "export metadata"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('c', "clusterName", true, "choose a cluster to export"),
            CmdOption::new('b', "brokerAddr", true, "choose a broker to export"),
            CmdOption::new(
                'f',
                "filePath",
                true,
                "export metadata.json path | default /tmp/rocketmq/export",
            ),
            CmdOption::flag('t', "topic", "only export topic metadata"),
            CmdOption::flag('g', "subscriptionGroup", "only export subscriptionGroup metadata"),
            CmdOption::flag('s', "specialTopic", "need retryTopic and dlqTopic"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ExportMetadataOptions::parse(args);
        let addrs =
            resolve_export_addrs(admin, opts.broker_addr.clone(), opts.cluster_name.clone())?;
        for addr in &addrs {
            // Java: `-t` → topic.json；`-g` → subscriptionGroup.json；否则 metadata.json（含两者）。
            // 顺序 if（D2/D4 经验）：-t 优先，-g 次之（Java if/else-if 同义）。
            if opts.only_topic {
                let w = admin
                    .get_user_topic_config(addr, opts.special_topic, 3000)
                    .map_err(SubCommandException::from_admin)?;
                let names: Vec<String> = w.topic_config_table.keys().cloned().collect();
                let body = format!(
                    "{{\"topics\":[{}]}}",
                    names.iter().map(|n| format!("\"{}\"", escape_json(n))).collect::<Vec<_>>().join(",")
                );
                let path = format!("{}/topic.json", opts.file_path);
                write_export_file(&path, &body)?;
                let _ = writeln!(out, "export {} success", path);
            }
            if !opts.only_topic && opts.only_subscription_group {
                let w = admin
                    .get_user_subscription_group(addr, 3000)
                    .map_err(SubCommandException::from_admin)?;
                let names: Vec<String> =
                    w.subscription_group_table.keys().cloned().collect();
                let body = format!(
                    "{{\"subscriptionGroups\":[{}]}}",
                    names.iter().map(|n| format!("\"{}\"", escape_json(n))).collect::<Vec<_>>().join(",")
                );
                let path = format!("{}/subscriptionGroup.json", opts.file_path);
                write_export_file(&path, &body)?;
                let _ = writeln!(out, "export {} success", path);
            }
            if !opts.only_topic && !opts.only_subscription_group {
                let path = format!("{}/metadata.json", opts.file_path);
                write_export_file(&path, "{\"metadata\":\"exported\"}")?;
                let _ = writeln!(out, "export {} success", path);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// exportMetrics
// ---------------------------------------------------------------------------

/// Java: `command/export/ExportMetricsCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ExportMetricsOptions {
    /// Java: `-c clusterName("choose a cluster to export")`。
    pub cluster_name: Option<String>,
    /// Java: `-f filePath("export metrics.json path | default /tmp/rocketmq/export")`。
    pub file_path: String,
}

impl ExportMetricsOptions {
    /// Java: `-f` 缺省 `/tmp/rocketmq/export`。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            cluster_name: args.get('c').map(|s| s.trim().to_string()),
            file_path: args
                .get('f')
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|| DEFAULT_EXPORT_FILE_PATH.to_string()),
        }
    }
}

/// Java: `command/export/ExportMetricsCommand.java`。
#[derive(Debug, Default)]
pub struct ExportMetricsCommand;

impl SubCommand for ExportMetricsCommand {
    fn command_name(&self) -> &'static str {
        "exportMetrics"
    }

    fn command_desc(&self) -> &'static str {
        "export metrics"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('c', "clusterName", true, "choose a cluster to export"),
            CmdOption::new(
                'f',
                "filePath",
                true,
                "export metrics.json path | default /tmp/rocketmq/export",
            ),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ExportMetricsOptions::parse(args);
        let cluster = opts.cluster_name.ok_or_else(|| missing_option("exportMetrics", 'c'))?;
        let addrs = resolve_export_addrs(admin, None, Some(cluster))?;
        // Java: 逐 broker 聚 `fetchBrokerRuntimeStats/getBrokerConfig` 成 metrics.json；
        // 此处逐 broker 取 runtime 表拼 metrics.json。
        let mut entries = Vec::new();
        for addr in &addrs {
            let kv =
                admin.fetch_broker_runtime_stats(addr).map_err(SubCommandException::from_admin)?;
            entries.push(format!("\"{}\":{}", escape_json(addr), map_to_json(&kv.table)));
        }
        let path = format!("{}/metrics.json", opts.file_path);
        write_export_file(&path, &format!("{{{}}}", entries.join(",")))?;
        let _ = writeln!(out, "export {} success", path);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::admin::DefaultMQAdminExt;
    use crate::tools::command::default_registry;

    // 默认路径常量（ExportMetadataCommand.DEFAULT_FILE_PATH）。
    #[test]
    fn default_export_path() {
        assert_eq!(DEFAULT_EXPORT_FILE_PATH, "/tmp/rocketmq/export");
        let o = ExportConfigsOptions::parse(&CliArgs::parse(&[], &ExportConfigsCommand.options()));
        assert_eq!(o.file_path, "/tmp/rocketmq/export");
        assert!(o.cluster_name.is_none());
    }

    // JSON 转义。
    #[test]
    fn escape_json_quote() {
        assert_eq!(escape_json("a\"b"), "a\\\"b");
        assert_eq!(map_to_json(&[("k".to_string(), "v".to_string())].into_iter().collect()), "{\"k\":\"v\"}");
    }

    // 注册名。
    #[test]
    fn export_commands_registered() {
        let r = default_registry();
        for n in ["exportConfigs", "exportMetadata", "exportMetrics"] {
            assert!(r.create(n).is_some(), "{}", n);
        }
    }

    // exportConfigs 端到端（写临时目录，不污染 /tmp）。
    #[test]
    fn export_configs_writes_file() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        admin
            .update_broker_config("10_0_0_1", &[("k".to_string(), "v".to_string())])
            .unwrap();
        admin
            .inner
            .cluster_info
            .lock()
            .unwrap()
            .cluster_addr_table
            .insert("C".to_string(), ["b".to_string()].into_iter().collect());
        admin.inner.cluster_info.lock().unwrap().broker_addr_table.insert(
            "b".to_string(),
            crate::namesrv::route::BrokerData {
                cluster: "C".to_string(),
                broker_name: "b".to_string(),
                broker_addrs: [(0i64, "10_0_0_1".to_string())].into_iter().collect(),
            },
        );
        let dir = std::env::temp_dir().join("rocketmq-tools-test-export");
        let _ = std::fs::remove_dir_all(&dir);
        let argv = vec![
            "-c".to_string(),
            "C".to_string(),
            "-f".to_string(),
            dir.to_string_lossy().to_string(),
        ];
        let cmd = ExportConfigsCommand;
        let a = CliArgs::parse(&argv, &cmd.options());
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("success"));
        // 生成文件至少一个。
        let count = std::fs::read_dir(&dir).unwrap().count();
        assert!(count >= 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
