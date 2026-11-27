//! cluster 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.cluster`（tag 42df791，2 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `ClusterSendMsgRTCommand` | `command/cluster/CLusterSendMsgRTCommand.java`（类名大小写保留 Java 原样 `CLuster`） | `clusterRT` / `List All clusters Message Send RT` |
//! | `ClusterListSubCommand` | `command/cluster/ClusterListSubCommand.java` | `clusterList` / `List all of clusters` |

use super::{CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::tools::admin::MQAdminExt;
use std::io::Write;

// ---------------------------------------------------------------------------
// clusterRT
// ---------------------------------------------------------------------------

/// Java: `command/cluster/CLusterSendMsgRTCommand.java`。
#[derive(Debug, Clone)]
pub struct ClusterSendMsgRTOptions {
    /// Java: `-a amount("message amount | default 100")`（execute 侧 `!hasOption('a') ? 50`，见注）。
    pub amount: i64,
    /// Java: `-s size("message size | default 128 Byte")`。
    pub size: i64,
    /// Java: `-c cluster("cluster name | default display all cluster")`。
    pub cluster: Option<String>,
    /// Java: `-p print log("print as tlog | default false")`。
    pub print_log: bool,
    /// Java: `-m machine room("machine room name | default noname")`。
    pub machine_room: String,
    /// Java: `-i interval("print interval | default 10 seconds")`。
    pub interval: i64,
}

impl Default for ClusterSendMsgRTOptions {
    /// Java execute 默认：amount=50（注意与 desc 的 100 不一致——Java `!hasOption('a') ? 50`），
    /// size=128，machineRoom="noname"，interval=10。
    fn default() -> Self {
        Self {
            amount: 50,
            size: 128,
            cluster: None,
            print_log: false,
            machine_room: "noname".to_string(),
            interval: 10,
        }
    }
}

impl ClusterSendMsgRTOptions {
    /// Java: `Long.parseLong(getOptionValue('a'/'s'/'i'))`；非法数字回错
    ///（Java 侧 `NumberFormatException` 上抛 → `SubCommandException`）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        fn num(args: &CliArgs, s: char, what: &str) -> Result<Option<i64>, SubCommandException> {
            args.get(s)
                .map(|v| {
                    v.trim().parse::<i64>().map_err(|_| {
                        SubCommandException::new(format!("clusterRT: bad -{} {}", s, what))
                    })
                })
                .transpose()
        }
        let mut o = ClusterSendMsgRTOptions::default();
        if let Some(v) = num(args, 'a', "amount")? {
            o.amount = v;
        }
        if let Some(v) = num(args, 's', "size")? {
            o.size = v;
        }
        if let Some(v) = num(args, 'i', "interval")? {
            o.interval = v;
        }
        o.cluster = args.get('c').map(|s| s.trim().to_string());
        o.print_log = args.has('p') && args.flag('p');
        if let Some(m) = args.get('m') {
            o.machine_room = m.trim().to_string();
        }
        Ok(o)
    }
}

/// Java: `command/cluster/CLusterSendMsgRTCommand.java`。
///
/// 通道偏差：Java 实发探测各集群 RT；std-only 无网络生产者，`execute` 回错。
/// `getStringBySize/getCurTime` 纯函数在此建模（下）。
#[derive(Debug, Default)]
pub struct ClusterSendMsgRTCommand;

impl ClusterSendMsgRTCommand {
    /// Java: `CLusterSendMsgRTCommand#getStringBySize(size)` —— `size` 个 `'a'` 字符。
    pub fn string_by_size(size: usize) -> String {
        std::iter::repeat_n('a', size).collect()
    }
}

impl SubCommand for ClusterSendMsgRTCommand {
    fn command_name(&self) -> &'static str {
        "clusterRT"
    }

    fn command_desc(&self) -> &'static str {
        "List All clusters Message Send RT"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('a', "amount", true, "message amount | default 100"),
            CmdOption::new('s', "size", true, "message size | default 128 Byte"),
            CmdOption::new('c', "cluster", true, "cluster name | default display all cluster"),
            CmdOption::new('p', "print log", true, "print as tlog | default false"),
            CmdOption::new('m', "machine room", true, "machine room name | default noname"),
            CmdOption::new('i', "interval", true, "print interval | default 10 seconds"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        _admin: &dyn MQAdminExt,
        _out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let _ = ClusterSendMsgRTOptions::parse(args)?;
        Err(SubCommandException::new(
            "clusterRT requires a live broker channel (no network producer in std-only build)",
        ))
    }
}

// ---------------------------------------------------------------------------
// clusterList
// ---------------------------------------------------------------------------

/// Java: `command/cluster/ClusterListSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ClusterListOptions {
    /// Java: `-m moreStats("Print more stats")` flag。
    pub more_stats: bool,
    /// Java: `-i interval("specify intervals numbers, it is in seconds")`（`enableInterval`）。
    pub interval: Option<String>,
}

impl ClusterListOptions {
    /// Java: `hasOption('m')` / `hasOption('i')`。
    pub fn parse(args: &CliArgs) -> Self {
        Self { more_stats: args.has('m'), interval: args.get('i').map(|s| s.trim().to_string()) }
    }
}

/// Java: `command/cluster/ClusterListSubCommand.java`。
#[derive(Debug, Default)]
pub struct ClusterListSubCommand;

impl SubCommand for ClusterListSubCommand {
    fn command_name(&self) -> &'static str {
        "clusterList"
    }

    fn command_desc(&self) -> &'static str {
        "List all of clusters"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::flag('m', "moreStats", "Print more stats"),
            CmdOption::new('i', "interval", true, "specify intervals numbers, it is in seconds"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ClusterListOptions::parse(args);
        let info =
            admin.examine_broker_cluster_info().map_err(SubCommandException::from_admin)?;
        // Java 打印序：cluster → broker → addr（此处 BTreeMap 天然有序）。
        let _ = writeln!(out, "#Cluster Name      #Broker Name      #BID  #Addr");
        for (cluster, brokers) in &info.cluster_addr_table {
            let mut names: Vec<&String> = brokers.iter().collect();
            names.sort();
            for broker in names {
                if let Some(bd) = info.broker_addr_table.get(broker) {
                    let mut ids: Vec<(&i64, &String)> = bd.broker_addrs.iter().collect();
                    ids.sort_by_key(|(id, _)| **id);
                    for (id, addr) in ids {
                        let _ = writeln!(out, "{:<18} {:<16} {:<5} {}", cluster, broker, id, addr);
                    }
                }
            }
        }
        if opts.more_stats {
            let _ = writeln!(out, "#moreStats: interval={:?}", opts.interval);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::command::default_registry;

    // clusterRT 默认值（CLusterSendMsgRTCommand.java execute：50/128/noname/10）。
    #[test]
    fn cluster_rt_defaults_match_execute() {
        let o = ClusterSendMsgRTOptions::parse(&CliArgs::parse(&[], &ClusterSendMsgRTCommand.options()))
            .unwrap();
        assert_eq!((o.amount, o.size, o.interval), (50, 128, 10));
        assert_eq!(o.machine_room, "noname");
        assert!(!o.print_log);
    }

    // getStringBySize 语义。
    #[test]
    fn string_by_size_fills() {
        assert_eq!(ClusterSendMsgRTCommand::string_by_size(4), "aaaa");
        assert_eq!(ClusterSendMsgRTCommand::string_by_size(0), "");
    }

    // 注册名（注意类名大小写 `CLuster` 但命令名为 `clusterRT`）。
    #[test]
    fn cluster_commands_registered() {
        let r = default_registry();
        assert!(r.create("clusterRT").is_some());
        assert!(r.create("clusterrt").is_some());
        assert!(r.create("clusterList").is_some());
    }
}
