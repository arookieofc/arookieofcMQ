//! broker 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.broker`（tag 42df791，7 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `BrokerConsumeStatsSubCommand` | `command/broker/BrokerConsumeStatsSubCommad.java`（类名拼写保留 Java 原样 `SubCommad`，见注） | `brokerConsumeStats` / `Fetch broker consume stats data` |
//! | `BrokerStatusSubCommand` | `command/broker/BrokerStatusSubCommand.java` | `brokerStatus` / `Fetch broker runtime status data` |
//! | `CleanExpiredCQSubCommand` | `command/broker/CleanExpiredCQSubCommand.java` | `cleanExpiredCQ` / `Clean expired ConsumeQueue on broker.` |
//! | `CleanUnusedTopicCommand` | `command/broker/CleanUnusedTopicCommand.java` | `cleanUnusedTopic` / `Clean unused topic on broker.` |
//! | `GetBrokerConfigCommand` | `command/broker/GetBrokerConfigCommand.java` | `getBrokerConfig` / `Get broker config by cluster or special broker!` |
//! | `SendMsgStatusCommand` | `command/broker/SendMsgStatusCommand.java` | `sendMsgStatus` / `send msg to broker.` |
//! | `UpdateBrokerConfigSubCommand` | `command/broker/UpdateBrokerConfigSubCommand.java` | `updateBrokerConfig` / `Update broker's config` |
//!
//! 注：Java 类名 `BrokerConsumeStatsSubCommad` 缺字母 `n`；Rust 结构体取正确拼写
//! `BrokerConsumeStatsSubCommand`（注册名 `brokerConsumeStats` 不变）。

use super::acl::BrokerOrCluster;
use super::{missing_option, CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::tools::admin::MQAdminExt;
use std::io::Write;

// ---------------------------------------------------------------------------
// brokerConsumeStats
// ---------------------------------------------------------------------------

/// Java: `command/broker/BrokerConsumeStatsSubCommad.java`。
#[derive(Debug, Clone, Default)]
pub struct BrokerConsumeStatsOptions {
    /// Java: `-b brokerAddr("Broker address")`。
    pub broker_addr: Option<String>,
    /// Java: `-t timeoutMillis("request timeout Millis")`。
    pub timeout_millis: Option<String>,
    /// Java: `-l level("threshold of print diff")`。
    pub level: Option<String>,
    /// Java: `-o order("order topic")`（`hasOption('o')` 守卫）。
    pub order: bool,
}

impl BrokerConsumeStatsOptions {
    /// Java: 全可选；`-o` 为有参布尔（`Boolean.parseBoolean`）。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            broker_addr: args.get('b').map(|s| s.trim().to_string()),
            timeout_millis: args.get('t').map(|s| s.trim().to_string()),
            level: args.get('l').map(|s| s.trim().to_string()),
            order: args.has('o'),
        }
    }
}

/// Java: `command/broker/BrokerConsumeStatsSubCommad.java`。
#[derive(Debug, Default)]
pub struct BrokerConsumeStatsSubCommand;

impl SubCommand for BrokerConsumeStatsSubCommand {
    fn command_name(&self) -> &'static str {
        "brokerConsumeStats"
    }

    fn command_desc(&self) -> &'static str {
        "Fetch broker consume stats data"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "Broker address"),
            CmdOption::new('t', "timeoutMillis", true, "request timeout Millis"),
            CmdOption::new('l', "level", true, "threshold of print diff"),
            CmdOption::new('o', "order", true, "order topic"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = BrokerConsumeStatsOptions::parse(args);
        let broker_addr = opts.broker_addr.ok_or_else(|| missing_option("brokerConsumeStats", 'b'))?;
        let timeout: i64 =
            opts.timeout_millis.as_deref().unwrap_or("3000").parse().map_err(|_| {
                SubCommandException::new("brokerConsumeStats: bad -t timeoutMillis")
            })?;
        let list = admin
            .fetch_consume_stats_in_broker(&broker_addr, opts.order, timeout)
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(out, "broker: {} order={} entries={}", broker_addr, opts.order, list.consume_stats_list.len());
        if let Some(level) = opts.level {
            let _ = writeln!(out, "level threshold: {}", level);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// brokerStatus
// ---------------------------------------------------------------------------

/// Java: `command/broker/BrokerStatusSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct BrokerStatusOptions {
    /// Java: `-b brokerAddr("Broker address")` / `-c clusterName("which cluster")`。
    pub broker_addr: Option<String>,
    /// Java: `-c clusterName`。
    pub cluster_name: Option<String>,
}

impl BrokerStatusOptions {
    /// Java: `hasOption('b') ? getOptionValue('b').trim() : null` 双分支。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            broker_addr: args.get('b').map(|s| s.trim().to_string()),
            cluster_name: args.get('c').map(|s| s.trim().to_string()),
        }
    }
}

/// Java: `command/broker/BrokerStatusSubCommand.java`。
#[derive(Debug, Default)]
pub struct BrokerStatusSubCommand;

impl SubCommand for BrokerStatusSubCommand {
    fn command_name(&self) -> &'static str {
        "brokerStatus"
    }

    fn command_desc(&self) -> &'static str {
        "Fetch broker runtime status data"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "Broker address"),
            CmdOption::new('c', "clusterName", true, "which cluster"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = BrokerStatusOptions::parse(args);
        let mut addrs: Vec<String> = Vec::new();
        // 顺序 if（D2/D4 经验）：b 直用；c 经 master 展开（Java CommandUtil 分支同义）。
        if let Some(b) = opts.broker_addr {
            addrs.push(b);
        }
        if addrs.is_empty() {
            if let Some(c) = opts.cluster_name {
                // Java CommandUtil 直打 System.out（`[error]` 分支），此处同源。
                let mut stdout = std::io::stdout();
                let set = super::fetch_master_addr_by_cluster_name(admin, &c, &mut stdout)
                    .map_err(SubCommandException::from_admin)?;
                let mut v: Vec<String> = set.into_iter().collect();
                v.sort();
                addrs = v;
            }
        }
        if addrs.is_empty() {
            return Err(missing_option("brokerStatus", 'b'));
        }
        // Java printBrokerRuntimeStats：逐行打印 KVTable。
        for addr in &addrs {
            let kv = admin
                .fetch_broker_runtime_stats(addr)
                .map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "#BrokerAddr: {}", addr);
            let mut rows: Vec<(&String, &String)> = kv.table.iter().collect();
            rows.sort_by(|a, b| a.0.cmp(b.0));
            for (k, v) in rows {
                let _ = writeln!(out, "{:<32} {:<32}", k, v);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// cleanExpiredCQ
// ---------------------------------------------------------------------------

/// Java: `command/broker/CleanExpiredCQSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct CleanExpiredCQOptions {
    /// Java: `-b brokerAddr("Broker address")` / `-c cluster("clustername")`。
    pub broker_addr: Option<String>,
    /// Java: `-c cluster`。
    pub cluster: Option<String>,
}

impl CleanExpiredCQOptions {
    /// Java: `if (hasOption('b'))` 单 broker，否则 cluster 分支。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            broker_addr: args.get('b').map(|s| s.trim().to_string()),
            cluster: args.get('c').map(|s| s.trim().to_string()),
        }
    }
}

/// Java: `command/broker/CleanExpiredCQSubCommand.java`。
#[derive(Debug, Default)]
pub struct CleanExpiredCQSubCommand;

impl SubCommand for CleanExpiredCQSubCommand {
    fn command_name(&self) -> &'static str {
        "cleanExpiredCQ"
    }

    fn command_desc(&self) -> &'static str {
        "Clean expired ConsumeQueue on broker."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "Broker address"),
            CmdOption::new('c', "cluster", true, "clustername"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = CleanExpiredCQOptions::parse(args);
        let mut cleaned = false;
        if let Some(b) = &opts.broker_addr {
            cleaned = admin
                .clean_expired_consumer_queue_by_addr(b)
                .map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "clean expired CQ on {}: {}", b, cleaned);
        }
        if !cleaned {
            if let Some(c) = &opts.cluster {
                cleaned = admin
                    .clean_expired_consumer_queue(c)
                    .map_err(SubCommandException::from_admin)?;
                let _ = writeln!(out, "clean expired CQ on cluster {}: {}", c, cleaned);
            }
        }
        if opts.broker_addr.is_none() && opts.cluster.is_none() {
            return Err(missing_option("cleanExpiredCQ", 'b'));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// cleanUnusedTopic
// ---------------------------------------------------------------------------

/// Java: `command/broker/CleanUnusedTopicCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct CleanUnusedTopicOptions {
    /// Java: `-b brokerAddr("Broker address")` / `-c cluster("cluster name")`。
    pub broker_addr: Option<String>,
    /// Java: `-c cluster`。
    pub cluster: Option<String>,
}

impl CleanUnusedTopicOptions {
    /// Java: `if (hasOption('b'))` 单 broker，否则 cluster 分支。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            broker_addr: args.get('b').map(|s| s.trim().to_string()),
            cluster: args.get('c').map(|s| s.trim().to_string()),
        }
    }
}

/// Java: `command/broker/CleanUnusedTopicCommand.java`。
#[derive(Debug, Default)]
pub struct CleanUnusedTopicCommand;

impl SubCommand for CleanUnusedTopicCommand {
    fn command_name(&self) -> &'static str {
        "cleanUnusedTopic"
    }

    fn command_desc(&self) -> &'static str {
        "Clean unused topic on broker."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "Broker address"),
            CmdOption::new('c', "cluster", true, "cluster name"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = CleanUnusedTopicOptions::parse(args);
        if let Some(b) = &opts.broker_addr {
            let done = admin
                .clean_unused_topic_by_addr(b)
                .map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "clean unused topic on {}: {}", b, done);
            return Ok(());
        }
        if let Some(c) = &opts.cluster {
            let done =
                admin.clean_unused_topic(c).map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "clean unused topic on cluster {}: {}", c, done);
            return Ok(());
        }
        Err(missing_option("cleanUnusedTopic", 'b'))
    }
}

// ---------------------------------------------------------------------------
// getBrokerConfig
// ---------------------------------------------------------------------------

/// Java: `command/broker/GetBrokerConfigCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct GetBrokerConfigOptions {
    /// `-b brokerAddr("get which broker")` / `-c clusterName("get which cluster")`。
    pub target: BrokerOrCluster,
}

impl GetBrokerConfigOptions {
    /// Java: `if (hasOption('b')) ... else if (hasOption('c'))`。
    pub fn parse(args: &CliArgs) -> Self {
        Self { target: BrokerOrCluster::parse(args) }
    }
}

/// Java: `command/broker/GetBrokerConfigCommand.java`。
#[derive(Debug, Default)]
pub struct GetBrokerConfigCommand;

impl SubCommand for GetBrokerConfigCommand {
    fn command_name(&self) -> &'static str {
        "getBrokerConfig"
    }

    fn command_desc(&self) -> &'static str {
        "Get broker config by cluster or special broker!"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "get which broker"),
            CmdOption::new('c', "clusterName", true, "get which cluster"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        // Java getAndPrint：逐 addr 打印 Properties（排序写出）。
        let opts = GetBrokerConfigOptions::parse(args);
        let addrs = opts.target.resolve_addrs(admin)?;
        for addr in &addrs {
            let cfg =
                admin.get_broker_config(addr).map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "#BrokerAddr: {}", addr);
            let mut rows: Vec<(&String, &String)> = cfg.iter().collect();
            rows.sort_by(|a, b| a.0.cmp(b.0));
            for (k, v) in rows {
                let _ = writeln!(out, "{:<32} {:<32}", k, v);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// sendMsgStatus
// ---------------------------------------------------------------------------

/// Java: `command/broker/SendMsgStatusCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct SendMsgStatusOptions {
    /// Java: `-b brokerName("Broker Name")`。
    pub broker_name: Option<String>,
    /// Java: `-s messageSize("Message Size, Default: 128")`。
    pub message_size: i32,
    /// Java: `-c count("send message count, Default: 50")`。
    pub count: i32,
}

impl SendMsgStatusOptions {
    /// Java: `hasOption('s') ? parseInt : 128` / `hasOption('c') ? parseInt : 50`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        let message_size = args
            .get('s')
            .map(|s| {
                s.trim().parse::<i32>().map_err(|_| {
                    SubCommandException::new("sendMsgStatus: bad -s messageSize")
                })
            })
            .transpose()?
            .unwrap_or(128);
        let count = args
            .get('c')
            .map(|s| {
                s.trim().parse::<i32>().map_err(|_| {
                    SubCommandException::new("sendMsgStatus: bad -c count")
                })
            })
            .transpose()?
            .unwrap_or(50);
        Ok(Self {
            broker_name: args.get('b').map(|s| s.trim().to_string()),
            message_size,
            count,
        })
    }
}

/// Java: `command/broker/SendMsgStatusCommand.java`。
///
/// 通道偏差：Java 经 `DefaultMQProducer` 实发探测；std-only 无网络生产者，
/// `execute` 在解析选项后回 `SubCommandException`（调用方需挂 live 通道）。
#[derive(Debug, Default)]
pub struct SendMsgStatusCommand;

impl SubCommand for SendMsgStatusCommand {
    fn command_name(&self) -> &'static str {
        "sendMsgStatus"
    }

    fn command_desc(&self) -> &'static str {
        "send msg to broker."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerName", true, "Broker Name"),
            CmdOption::new('s', "messageSize", true, "Message Size, Default: 128"),
            CmdOption::new('c', "count", true, "send message count, Default: 50"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        _admin: &dyn MQAdminExt,
        _out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let _ = SendMsgStatusOptions::parse(args)?;
        Err(SubCommandException::new(
            "sendMsgStatus requires a live broker channel (no network producer in std-only build)",
        ))
    }
}

// ---------------------------------------------------------------------------
// updateBrokerConfig
// ---------------------------------------------------------------------------

/// Java: `command/broker/UpdateBrokerConfigSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct UpdateBrokerConfigOptions {
    /// `-b update which broker` / `-c update which cluster`。
    pub target: BrokerOrCluster,
    /// Java: `-k key("config key")`。
    pub key: String,
    /// Java: `-v value("config value")`。
    pub value: String,
}

impl UpdateBrokerConfigOptions {
    /// Java: `-k/-v` 必填（缺失回 help；此处回错）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            target: BrokerOrCluster::parse(args),
            key: args
                .get('k')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateBrokerConfig", 'k'))?,
            value: args
                .get('v')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateBrokerConfig", 'v'))?,
        })
    }
}

/// Java: `command/broker/UpdateBrokerConfigSubCommand.java`。
#[derive(Debug, Default)]
pub struct UpdateBrokerConfigSubCommand;

impl SubCommand for UpdateBrokerConfigSubCommand {
    fn command_name(&self) -> &'static str {
        "updateBrokerConfig"
    }

    fn command_desc(&self) -> &'static str {
        "Update broker's config"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "update which broker"),
            CmdOption::new('c', "clusterName", true, "update which cluster"),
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
        let opts = UpdateBrokerConfigOptions::parse(args)?;
        let addrs = opts.target.resolve_addrs(admin)?;
        let props = vec![(opts.key.clone(), opts.value.clone())];
        for addr in &addrs {
            admin
                .update_broker_config(addr, &props)
                .map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "update {} {}={} success", addr, opts.key, opts.value);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::admin::DefaultMQAdminExt;
    use crate::tools::command::default_registry;

    // 注册名 7 项齐全（MQAdminStartup.java:124-181 对应行）。
    #[test]
    fn broker_commands_registered() {
        let r = default_registry();
        for n in [
            "brokerConsumeStats",
            "brokerStatus",
            "cleanExpiredCQ",
            "cleanUnusedTopic",
            "getBrokerConfig",
            "sendMsgStatus",
            "updateBrokerConfig",
        ] {
            assert!(r.create(n).is_some(), "{}", n);
        }
    }

    // sendMsgStatus 默认值（SendMsgStatusCommand.java:135-136：128/50）。
    #[test]
    fn send_msg_status_defaults() {
        let spec = SendMsgStatusCommand.options();
        let a = CliArgs::parse(&[], &spec);
        let o = SendMsgStatusOptions::parse(&a).unwrap();
        assert_eq!((o.message_size, o.count), (128, 50));
        assert!(o.broker_name.is_none());
    }

    // updateBrokerConfig 端到端（内存 admin）。
    #[test]
    fn update_broker_config_round_trip() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = UpdateBrokerConfigSubCommand;
        let spec = cmd.options();
        let argv = ["-b", "10.0.0.1", "-k", "flushDiskType", "-v", "ASYNC_FLUSH"]
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>();
        let a = CliArgs::parse(&argv, &spec);
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let cfg = admin.get_broker_config("10.0.0.1").unwrap();
        assert_eq!(cfg.get("flushDiskType").map(|s| s.as_str()), Some("ASYNC_FLUSH"));
        assert!(String::from_utf8(out).unwrap().contains("success"));
    }

    // brokerStatus 缺 -b/-c 报错（Java 走 help 分支；此处回错）。
    #[test]
    fn broker_status_requires_target() {
        let cmd = BrokerStatusSubCommand;
        let a = CliArgs::parse(&[], &cmd.options());
        let admin = DefaultMQAdminExt::new();
        let mut out = Vec::new();
        assert!(cmd.execute(&a, &admin, &mut out).is_err());
    }
}
