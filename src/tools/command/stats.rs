//! stats 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.stats`（tag 42df791，1 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `StatsAllSubCommand` | `command/stats/StatsAllSubCommand.java` | `statsAll` / `Topic and Consumer tps stats` |
//!
//! OUR DEVIATIONS（本包）：
//! - `BrokerStatsManager.TOPIC_PUT_NUMS/GROUP_GET_NUMS`（`BrokerStatsManager.java:36,38`）
//!   的 store 常量在此建模为 `pub const`（store 树未移植 stats 计数器——调用方驱动偏差）。
//! - `GroupList.getGroupList()` 为 `HashSet`（`common/group_list.rs`）；Java 遍历 `List` 原序，
//!   此处排序输出（确定性偏差——各包同例已注）。
//! - `printTopicDetail` 的逐 broker/逐 group 空 `catch`（吞错继续）在 Rust 侧为
//!   `let ... else continue` / `if let Ok`（panic 路径永不 abort——D2/D4 经验）。

use super::{CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::common::mix_all::{DLQ_GROUP_TOPIC_PREFIX, RETRY_GROUP_TOPIC_PREFIX};
use crate::tools::admin::{BrokerStatsData, MQAdminExt};
use std::io::Write;

/// Java: `BrokerStatsManager.TOPIC_PUT_NUMS`（`BrokerStatsManager.java:36`）。
pub const TOPIC_PUT_NUMS: &str = "TOPIC_PUT_NUMS";
/// Java: `BrokerStatsManager.GROUP_GET_NUMS`（`BrokerStatsManager.java:38`）。
pub const GROUP_GET_NUMS: &str = "GROUP_GET_NUMS";

/// Java: `StatsAllSubCommand.compute24HourSum`
///（`command/stats/StatsAllSubCommand.java:108-120`：day → hour → minute → 0，顺序 if）。
pub fn compute_24_hour_sum(bsd: &BrokerStatsData) -> i64 {
    if bsd.stats_day.sum != 0 {
        return bsd.stats_day.sum;
    }
    if bsd.stats_hour.sum != 0 {
        return bsd.stats_hour.sum;
    }
    if bsd.stats_minute.sum != 0 {
        return bsd.stats_minute.sum;
    }
    0
}

/// 有消费组行渲染（`StatsAllSubCommand.java:87-94` 的 `printf` 逐字）。
pub fn format_consumer_row(
    topic: &str,
    group: &str,
    accumulate: i64,
    in_tps: f64,
    out_tps: f64,
    in_msg_cnt_today: i64,
    out_msg_cnt_today: i64,
) -> String {
    format!(
        "{:<32}  {:<32} {:>12} {:>11.2} {:>11.2} {:>14} {:>14}\n",
        super::offset::front_string_at_least(topic, 32),
        super::offset::front_string_at_least(group, 32),
        accumulate,
        in_tps,
        out_tps,
        in_msg_cnt_today,
        out_msg_cnt_today
    )
}

/// 无消费组行渲染（`StatsAllSubCommand.java:96-101`：outTPS 空串、`NO_CONSUMER` 尾列逐字）。
pub fn format_no_consumer_row(topic: &str, in_tps: f64, in_msg_cnt_today: i64) -> String {
    format!(
        "{:<32}  {:<32} {:>12} {:>11.2} {:>11} {:>14} {:>14}\n",
        super::offset::front_string_at_least(topic, 32),
        "",
        0,
        in_tps,
        "",
        in_msg_cnt_today,
        "NO_CONSUMER"
    )
}
pub fn print_topic_detail(
    admin: &dyn MQAdminExt,
    topic: &str,
    active_topic: bool,
    out: &mut dyn Write,
) {
    let route = match admin.examine_topic_route_info(topic) {
        Ok(r) => r,
        Err(_) => return,
    };
    let mut in_tps = 0.0;
    let mut in_msg_cnt_today = 0i64;
    for bd in &route.broker_datas {
        // Java `getBrokerAddrs().get(MixAll.MASTER_ID)` 缺席跳过（null 守卫逐字）。
        let Some(master) = bd.broker_addrs.get(&crate::common::mix_all::MASTER_ID) else {
            continue;
        };
        if let Ok(bsd) = admin.view_broker_stats_data(master, TOPIC_PUT_NUMS, topic) {
            in_tps += bsd.stats_minute.tps;
            in_msg_cnt_today += compute_24_hour_sum(&bsd);
        }
    }
    let groups: Vec<String> = match admin.query_topic_consume_by_who(topic) {
        Ok(g) => {
            let mut v: Vec<String> = g.group_list.iter().cloned().collect();
            v.sort();
            v
        }
        Err(_) => Vec::new(),
    };
    if !groups.is_empty() {
        for group in &groups {
            let mut out_tps = 0.0;
            let mut out_msg_cnt_today = 0i64;
            for bd in &route.broker_datas {
                let Some(master) = bd.broker_addrs.get(&crate::common::mix_all::MASTER_ID) else {
                    continue;
                };
                let stats_key = format!("{}@{}", topic, group);
                if let Ok(bsd) = admin.view_broker_stats_data(master, GROUP_GET_NUMS, &stats_key) {
                    out_tps += bsd.stats_minute.tps;
                    out_msg_cnt_today += compute_24_hour_sum(&bsd);
                }
            }
            // Java: `accumulate = computeTotalDiff(); if (accumulate < 0) accumulate = 0;`
            //（空 catch → accumulate 保持初值 0——逐字）。
            let mut accumulate = 0i64;
            if let Ok(cs) = admin.examine_consume_stats_by_topic(group, topic) {
                accumulate = cs.compute_total_diff();
                if accumulate < 0 {
                    accumulate = 0;
                }
            }
            if !active_topic || in_msg_cnt_today > 0 || out_msg_cnt_today > 0 {
                let _ = out.write_all(
                    format_consumer_row(
                        topic, group, accumulate, in_tps, out_tps, in_msg_cnt_today, out_msg_cnt_today,
                    )
                    .as_bytes(),
                );
            }
        }
        return;
    }
    if !active_topic || in_msg_cnt_today > 0 {
        // Java 无消费组分支：outTPS 列空串、`NO_CONSUMER` 尾列（`StatsAllSubCommand.java:96-101`）。
        let _ = out.write_all(format_no_consumer_row(topic, in_tps, in_msg_cnt_today).as_bytes());
    }
}

/// Java: `command/stats/StatsAllSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct StatsAllOptions {
    /// Java: `-a activeTopic`（无参 flag：仅打活跃 topic）。
    pub active_topic: bool,
    /// Java: `-t topic`（仅打指定 topic）。
    pub select_topic: Option<String>,
}

impl StatsAllOptions {
    /// Java: `hasOption('a') / getOptionValue('t')`。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            active_topic: args.has('a'),
            select_topic: args.get('t').map(|s| s.trim().to_string()),
        }
    }
}

/// Java: `command/stats/StatsAllSubCommand.java`。
#[derive(Debug, Default)]
pub struct StatsAllSubCommand;

impl SubCommand for StatsAllSubCommand {
    fn command_name(&self) -> &'static str {
        "statsAll"
    }

    fn command_desc(&self) -> &'static str {
        "Topic and Consumer tps stats"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::flag('a', "activeTopic", "print active topic only"),
            CmdOption::new('t', "topic", true, "print select topic only"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = StatsAllOptions::parse(args);
        let topic_list = admin
            .fetch_all_topic_list()
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(
            out,
            "{:<32}  {:<32} {:>12} {:>11} {:>11} {:>14} {:>14}",
            "#Topic", "#Consumer Group", "#Accumulation", "#InTPS", "#OutTPS", "#InMsg24Hour", "#OutMsg24Hour"
        );
        for topic in &topic_list.topic_list {
            // Java: `%RETRY%/%DLQ%` 前缀跳过 + selectTopic 过滤（逐字）。
            if topic.starts_with(RETRY_GROUP_TOPIC_PREFIX) || topic.starts_with(DLQ_GROUP_TOPIC_PREFIX) {
                continue;
            }
            if let Some(sel) = &opts.select_topic {
                if !sel.is_empty() && topic != sel {
                    continue;
                }
            }
            print_topic_detail(admin, topic, opts.active_topic, out);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::admin::{BrokerStatsData, BrokerStatsItem, DefaultMQAdminExt};
    use crate::tools::command::default_registry;

    // 注册名。
    #[test]
    fn stats_all_registered() {
        let r = default_registry();
        assert!(r.create("statsAll").is_some());
    }

    // compute24HourSum 四段（StatsAllSubCommand.java:108-120）。
    #[test]
    fn compute_24_hour_sum_order() {
        let bsd = |d: i64, h: i64, m: i64| BrokerStatsData {
            stats_minute: BrokerStatsItem { sum: m, tps: 0.0, avgpt: 0.0 },
            stats_hour: BrokerStatsItem { sum: h, tps: 0.0, avgpt: 0.0 },
            stats_day: BrokerStatsItem { sum: d, tps: 0.0, avgpt: 0.0 },
        };
        assert_eq!(compute_24_hour_sum(&bsd(5, 6, 7)), 5);
        assert_eq!(compute_24_hour_sum(&bsd(0, 6, 7)), 6);
        assert_eq!(compute_24_hour_sum(&bsd(0, 0, 7)), 7);
        assert_eq!(compute_24_hour_sum(&bsd(0, 0, 0)), 0);
    }

    // 常量字面（BrokerStatsManager.java:36,38）。
    #[test]
    fn stats_names() {
        assert_eq!(TOPIC_PUT_NUMS, "TOPIC_PUT_NUMS");
        assert_eq!(GROUP_GET_NUMS, "GROUP_GET_NUMS");
    }

    // 端到端：内存 admin 无路由 → 表头仍打印（route 缺席早返逐字）。
    #[test]
    fn stats_all_header_without_route() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        admin.create_topic("T", "T", 4).unwrap();
        let cmd = StatsAllSubCommand;
        let a = CliArgs::parse(&[], &cmd.options());
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("#Accumulation"));
        assert!(text.contains("#InTPS"));
    }

    // 行渲染逐字（含 NO_CONSUMER 分支与两类空串列）。
    #[test]
    fn row_formats_verbatim() {
        let row = format_consumer_row("T", "G", 7, 1.5, 2.5, 100, 200);
        assert!(row.contains("7") && row.contains("1.50") && row.contains("100"));
        let nc = format_no_consumer_row("T", 1.5, 100);
        assert!(nc.contains("NO_CONSUMER") && nc.contains("100"));
    }

    // RETRY 前缀过滤 + selectTopic 过滤。
    #[test]
    fn stats_all_filters() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        admin.create_topic("%RETRY%G", "%RETRY%G", 4).unwrap();
        admin.create_topic("T", "T", 4).unwrap();
        let cmd = StatsAllSubCommand;
        let a = CliArgs::parse(
            &["-t".to_string(), "T".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(!text.contains("%RETRY%G"));
    }
}
