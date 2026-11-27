//! offset 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.offset`（tag 42df791，4 文件）
//!
//! | Rust | Java | 命令名/描述/注册 |
//! |---|---|
//! | `CloneGroupOffsetCommand` | `command/offset/CloneGroupOffsetCommand.java` | `cloneGroupOffset` / `clone offset from other group.` / 已注册 |
//! | `GetConsumerStatusCommand` | `command/offset/GetConsumerStatusCommand.java` | `getConsumerStatus` / `get consumer status from client.` / 未注册（`initCommand` 无此项） |
//! | `ResetOffsetByTimeCommand` | `command/offset/ResetOffsetByTimeCommand.java` | `resetOffsetByTime` / `Reset consumer offset by timestamp(without client restart).` / 已注册 |
//! | `ResetOffsetByTimeOldCommand` | `command/offset/ResetOffsetByTimeOldCommand.java` | `resetOffsetByTimeOld` / `Reset consumer offset by timestamp(execute this command required client restart).` / 未注册（`initCommand` 无此项） |
//!
//! OUR DEVIATIONS（本包）：
//! - `isC`（`-c` 重置 C++ 客户端位）：`DefaultMQAdminExtImpl.resetOffsetByTimestamp`
//!   的 5 参版（`DefaultMQAdminExt.java:369-372`）仅影响 broker 侧 C++ 分支；
//!   `MQAdminExt` 收敛签名为 4 参（`MQAdminExt.java:171-172`），此处解析 `-c` 后透传丢弃——已注。
//! - `CONSUMER_NOT_ONLINE(206)` 判别（`ResponseCode.java:71`）：内存 admin 无码道，
//!   `AdminError { kind: "MQClientException" }` 即走 Old 回退（Java 仅 206 回退，其余重抛；
//!   此处 kind 非 `MQClientException` 才重抛——已注）。
//! - `ResetOffsetByTimeOldCommand.execute` 的 Java 原形：`Long.parseLong` 成功时
//!   `timestamp` 赋值后直接落出 `try`、**不执行任何 reset**（仅 `catch` 日期分支调
//!   `resetOffset`）；此处逐字保留该形状（数字串 → no-op + 成功返回——已注）。

use super::{missing_option, CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::common::rollback_stats::RollbackStats;
use crate::tools::admin::MQAdminExt;
use std::io::Write;

/// `CloneGroupOffsetCommand` 的 broker 地址解析（`offset/CloneGroupOffsetCommand.java:57-64`）：
/// 按 `mq.broker_name` 找 `BrokerData`，命中即 `selectBrokerAddr`。
/// Java `selectBrokerAddr`（`BrokerData.java:49-58`）：master 缺席时随机取 slave；
/// 此处取排序首个（无随机源的确定性等价——偏差已注）。
pub fn select_broker_addr_for_mq(
    admin: &dyn MQAdminExt,
    topic: &str,
    broker_name: &str,
) -> Result<Option<String>, SubCommandException> {
    let route = admin
        .examine_topic_route_info(topic)
        .map_err(SubCommandException::from_admin)?;
    for bd in &route.broker_datas {
        if bd.broker_name == broker_name {
            if let Some(master) = bd.broker_addrs.get(&crate::common::mix_all::MASTER_ID) {
                return Ok(Some(master.clone()));
            }
            let mut slaves: Vec<&String> = bd.broker_addrs.values().collect();
            slaves.sort();
            return Ok(slaves.into_iter().next().cloned());
        }
    }
    Ok(None)
}

/// `UtilAll.frontStringAtLeast(str, size)`（`UtilAll.java:383-391`）：
/// 超长截断，不足原样返回（`printf %-Ns` 负责补齐）。
pub fn front_string_at_least(s: &str, size: usize) -> &str {
    if s.len() > size {
        // 字符边界安全截断（Java 按 UTF-16 码元；此处按字符——中文场景偏差已注）。
        let mut end = size.min(s.len());
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        &s[..end]
    } else {
        s
    }
}

// ---------------------------------------------------------------------------
// cloneGroupOffset
// ---------------------------------------------------------------------------

/// Java: `command/offset/CloneGroupOffsetCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct CloneGroupOffsetOptions {
    /// Java: `-s srcGroup`（必填）。
    pub src_group: String,
    /// Java: `-d destGroup`（必填）。
    pub dest_group: String,
    /// Java: `-t topic`（必填）。
    pub topic: String,
    /// Java: `-o offline`（声明 required=false；`execute` 从未读取——解析后忽略，见包注）。
    pub offline: Option<String>,
}

impl CloneGroupOffsetOptions {
    /// Java: `-s/-d/-t` 必填 `.trim()`（`getOptionValue("s")` 长名形态——`CliArgs` 长短同收）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            src_group: args
                .get('s')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("cloneGroupOffset", 's'))?,
            dest_group: args
                .get('d')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("cloneGroupOffset", 'd'))?,
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("cloneGroupOffset", 't'))?,
            offline: args.get('o').map(|s| s.trim().to_string()),
        })
    }
}

/// Java: `command/offset/CloneGroupOffsetCommand.java`。
#[derive(Debug, Default)]
pub struct CloneGroupOffsetCommand;

impl SubCommand for CloneGroupOffsetCommand {
    fn command_name(&self) -> &'static str {
        "cloneGroupOffset"
    }

    fn command_desc(&self) -> &'static str {
        "clone offset from other group."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('s', "srcGroup", true, "set source consumer group"),
            CmdOption::new('d', "destGroup", true, "set destination consumer group"),
            CmdOption::new('t', "topic", true, "set the topic"),
            CmdOption::new('o', "offline", true, "the group or the topic is offline"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = CloneGroupOffsetOptions::parse(args)?;
        // Java: `!mqs.isEmpty()` 空守卫（D2/D4 经验）；`offset >= 0` 才写（逐字）。
        let stats = admin
            .examine_consume_stats(&opts.src_group)
            .map_err(SubCommandException::from_admin)?;
        if !stats.offset_table.is_empty() {
            for (mq, ow) in &stats.offset_table {
                // Java: broker 名失配时 `addr` 保持 null → `updateConsumeOffset(null, ...)`
                // 直接抛错进外层 catch；此处失配跳过（无 null 通道——偏差已注）。
                if let Some(addr) = select_broker_addr_for_mq(admin, &opts.topic, &mq.broker_name)? {
                    if ow.broker_offset >= 0 {
                        admin
                            .update_consume_offset(&addr, &opts.dest_group, mq, ow.broker_offset)
                            .map_err(SubCommandException::from_admin)?;
                    }
                }
            }
        }
        // Java 原文混写 `srcGroup[%s], destGroup=[%s]`（`=` 号仅第二项）——逐字保留。
        let _ = writeln!(
            out,
            "clone group offset success. srcGroup[{}], destGroup=[{}], topic[{}]",
            opts.src_group, opts.dest_group, opts.topic
        );
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// getConsumerStatus（未注册）
// ---------------------------------------------------------------------------

/// Java: `command/offset/GetConsumerStatusCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct GetConsumerStatusOptions {
    /// Java: `-g group`（必填）。
    pub group: String,
    /// Java: `-t topic`（必填）。
    pub topic: String,
    /// Java: `-i originClientId`（可选，缺省 `""`）。
    pub origin_client_id: String,
}

impl GetConsumerStatusOptions {
    /// Java: `-g/-t` 必填；`-i` 缺席回 `""`（非 None——逐字）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            group: args
                .get('g')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("getConsumerStatus", 'g'))?,
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("getConsumerStatus", 't'))?,
            origin_client_id: args.get('i').map(|s| s.trim().to_string()).unwrap_or_default(),
        })
    }
}

/// Java: `command/offset/GetConsumerStatusCommand.java`（`initCommand` 未注册）。
#[derive(Debug, Default)]
pub struct GetConsumerStatusCommand;

impl SubCommand for GetConsumerStatusCommand {
    fn command_name(&self) -> &'static str {
        "getConsumerStatus"
    }

    fn command_desc(&self) -> &'static str {
        "get consumer status from client."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('g', "group", true, "set the consumer group"),
            CmdOption::new('t', "topic", true, "set the topic"),
            CmdOption::new('i', "originClientId", true, "set the consumer clientId"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = GetConsumerStatusOptions::parse(args)?;
        let table = admin
            .get_consume_status(&opts.topic, &opts.group, &opts.origin_client_id)
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(
            out,
            "get consumer status from client. group={}, topic={}, originClientId={}",
            opts.group, opts.topic, opts.origin_client_id
        );
        let _ = writeln!(out, "{:<50}  {:<15}  {:<15}  {:<20}", "#clientId", "#brokerName", "#queueId", "#offset");
        // Java 遍历 HashMap（无序）；此处 BTreeMap 排序输出（确定性偏差——已注）。
        for (client_id, mq_table) in &table {
            for (mq, offset) in mq_table {
                let _ = writeln!(
                    out,
                    "{:<50}  {:<15}  {:<15}  {:<20}",
                    front_string_at_least(client_id, 50),
                    mq.broker_name,
                    mq.queue_id,
                    offset
                );
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 时间戳解析（resetOffsetByTime / resetOffsetByTimeOld 共用）
// ---------------------------------------------------------------------------

/// 当前毫秒（`System.currentTimeMillis()`；`"now"` 分支用）。
pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Java `resetOffsetByTime` 系 `-s` 解析（`ResetOffsetByTimeCommand.java:108-116`）：
/// `"now"` → 当前毫秒；`Long.parseLong`；失败 → `parseDate(YYYY_MM_DD_HH_MM_SS_SSS)`。
/// 日期解析走 `message::parse_yyyy_mm_dd_hh_mm_ss_sss`（UTC——偏差见 message 包注）。
pub fn parse_reset_timestamp(s: &str) -> Option<i64> {
    let t = s.trim();
    if t == "now" {
        return Some(now_millis());
    }
    if let Ok(n) = t.parse::<i64>() {
        return Some(n);
    }
    crate::tools::command::message::parse_yyyy_mm_dd_hh_mm_ss_sss(t)
}

/// Old 风格回滚表打印（`ResetOffsetByTimeOldCommand.resetOffset`，
/// `offset/ResetOffsetByTimeOldCommand.java:29-56`；`resetOffsetByTime` 的
/// CONSUMER_NOT_ONLINE 回退复用同一静态方法——逐字）。
pub fn print_rollback_stats(
    stats: &[RollbackStats],
    consumer_group: &str,
    topic: &str,
    force: bool,
    time_str: &str,
    timestamp: i64,
    out: &mut dyn Write,
) {
    let _ = writeln!(
        out,
        "rollback consumer offset by specified consumerGroup[{}], topic[{}], force[{}], timestamp(string)[{}], timestamp(long)[{}]",
        consumer_group, topic, force, time_str, timestamp
    );
    let _ = writeln!(
        out,
        "{:<20}  {:<20}  {:<20}  {:<20}  {:<20}  {:<20}",
        "#brokerName", "#queueId", "#brokerOffset", "#consumerOffset", "#timestampOffset", "#rollbackOffset"
    );
    for r in stats {
        let _ = writeln!(
            out,
            "{:<20}  {:<20}  {:<20}  {:<20}  {:<20}  {:<20}",
            front_string_at_least(&r.broker_name, 32),
            r.queue_id,
            r.broker_offset,
            r.consumer_offset,
            r.timestamp_offset,
            r.rollback_offset
        );
    }
}

// ---------------------------------------------------------------------------
// resetOffsetByTime
// ---------------------------------------------------------------------------

/// Java: `command/offset/ResetOffsetByTimeCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ResetOffsetByTimeOptions {
    /// Java: `-g group`（必填）。
    pub group: String,
    /// Java: `-t topic`（必填）。
    pub topic: String,
    /// Java: `-s timestamp`（必填，原文 `now|millis|yyyy-MM-dd#HH:mm:ss:SSS`）。
    pub timestamp_str: String,
    /// Java: `-f force`（可选，缺省 true；`hasOption ? Boolean.valueOf`）。
    pub force: bool,
    /// Java: `-c cplus`（无参 flag；透传丢弃见包注）。
    pub is_c: bool,
}

impl ResetOffsetByTimeOptions {
    /// Java: `-g/-t/-s` 必填；`force = hasOption('f') ? value : true`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            group: args
                .get('g')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("resetOffsetByTime", 'g'))?,
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("resetOffsetByTime", 't'))?,
            timestamp_str: args
                .get('s')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("resetOffsetByTime", 's'))?,
            force: args
                .get('f')
                .map(|v| v.trim().eq_ignore_ascii_case("true"))
                .unwrap_or(true),
            is_c: args.has('c'),
        })
    }
}

/// Java: `command/offset/ResetOffsetByTimeCommand.java`。
#[derive(Debug, Default)]
pub struct ResetOffsetByTimeCommand;

impl SubCommand for ResetOffsetByTimeCommand {
    fn command_name(&self) -> &'static str {
        "resetOffsetByTime"
    }

    fn command_desc(&self) -> &'static str {
        "Reset consumer offset by timestamp(without client restart)."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('g', "group", true, "set the consumer group"),
            CmdOption::new('t', "topic", true, "set the topic"),
            CmdOption::new('s', "timestamp", true, "set the timestamp[now|currentTimeMillis|yyyy-MM-dd#HH:mm:ss:SSS]"),
            CmdOption::new('f', "force", true, "set the force rollback by timestamp switch[true|false]"),
            CmdOption::flag('c', "cplus", "reset c++ client offset"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ResetOffsetByTimeOptions::parse(args)?;
        let Some(timestamp) = parse_reset_timestamp(&opts.timestamp_str) else {
            return Err(SubCommandException::new(format!(
                "resetOffsetByTime: invalid timestamp {}",
                opts.timestamp_str
            )));
        };
        let _ = opts.is_c; // 透传丢弃（包注）。
        // Java: `try resetOffsetByTimestamp(5参) catch MQClientException(206) → Old.resetOffset + return`。
        match admin.reset_offset_by_timestamp(&opts.topic, &opts.group, timestamp, opts.force) {
            Ok(table) => {
                let _ = writeln!(
                    out,
                    "rollback consumer offset by specified group[{}], topic[{}], force[{}], timestamp(string)[{}], timestamp(long)[{}]",
                    opts.group, opts.topic, opts.force, opts.timestamp_str, timestamp
                );
                let _ = writeln!(out, "{:<40}  {:<40}  {:<40}", "#brokerName", "#queueId", "#offset");
                // Java `iterator` 序（HashMap 无序）；BTreeMap 排序输出（确定性偏差——已注）。
                for (mq, offset) in &table {
                    let _ = writeln!(
                        out,
                        "{:<40}  {:<40}  {:<40}",
                        front_string_at_least(&mq.broker_name, 32),
                        mq.queue_id,
                        offset
                    );
                }
                Ok(())
            }
            Err(e) => {
                // 206/CONSUMER_NOT_ONLINE 回退（kind 判别——包注）；其余重抛。
                if e.kind == "MQClientException" {
                    let stats = admin
                        .reset_offset_by_timestamp_old(&opts.group, &opts.topic, timestamp, opts.force)
                        .map_err(SubCommandException::from_admin)?;
                    print_rollback_stats(
                        &stats, &opts.group, &opts.topic, opts.force, &opts.timestamp_str, timestamp, out,
                    );
                    return Ok(());
                }
                Err(SubCommandException::from_admin(e))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// resetOffsetByTimeOld（未注册）
// ---------------------------------------------------------------------------

/// Java: `command/offset/ResetOffsetByTimeOldCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ResetOffsetByTimeOldOptions {
    /// Java: `-g group`（必填）。
    pub group: String,
    /// Java: `-t topic`（必填）。
    pub topic: String,
    /// Java: `-s timestamp`（必填，`currentTimeMillis|yyyy-MM-dd#HH:mm:ss:SSS`——无 `now`）。
    pub timestamp_str: String,
    /// Java: `-f force`（catch 块内声明；缺省 true）。
    pub force: bool,
}

impl ResetOffsetByTimeOldOptions {
    /// Java: `-g/-t/-s` 必填（`timestamp` 数值/日期判定在 execute）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            group: args
                .get('g')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("resetOffsetByTimeOld", 'g'))?,
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("resetOffsetByTimeOld", 't'))?,
            timestamp_str: args
                .get('s')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("resetOffsetByTimeOld", 's'))?,
            force: args
                .get('f')
                .map(|v| v.trim().eq_ignore_ascii_case("true"))
                .unwrap_or(true),
        })
    }
}

/// Java: `command/offset/ResetOffsetByTimeOldCommand.java`（`initCommand` 未注册）。
#[derive(Debug, Default)]
pub struct ResetOffsetByTimeOldCommand;

impl ResetOffsetByTimeOldCommand {
    /// Java: 静态 `resetOffset(admin, group, topic, timestamp, force, timeStr)`。
    pub fn reset_offset(
        admin: &dyn MQAdminExt,
        consumer_group: &str,
        topic: &str,
        timestamp: i64,
        force: bool,
        time_str: &str,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let stats = admin
            .reset_offset_by_timestamp_old(consumer_group, topic, timestamp, force)
            .map_err(SubCommandException::from_admin)?;
        print_rollback_stats(stats.as_slice(), consumer_group, topic, force, time_str, timestamp, out);
        Ok(())
    }
}

impl SubCommand for ResetOffsetByTimeOldCommand {
    fn command_name(&self) -> &'static str {
        "resetOffsetByTimeOld"
    }

    fn command_desc(&self) -> &'static str {
        "Reset consumer offset by timestamp(execute this command required client restart)."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('g', "group", true, "set the consumer group"),
            CmdOption::new('t', "topic", true, "set the topic"),
            CmdOption::new('s', "timestamp", true, "set the timestamp[currentTimeMillis|yyyy-MM-dd#HH:mm:ss:SSS]"),
            CmdOption::new('f', "force", true, "set the force rollback by timestamp switch[true|false]"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ResetOffsetByTimeOldOptions::parse(args)?;
        // Java 原形逐字：parseLong 成功 → 无操作落出（no-op）；仅 NumberFormat 分支
        // 做日期解析 + reset（`offset/ResetOffsetByTimeOldCommand.java:96-120`——包注）。
        if opts.timestamp_str.trim().parse::<i64>().is_ok() {
            return Ok(());
        }
        let Some(timestamp) =
            crate::tools::command::message::parse_yyyy_mm_dd_hh_mm_ss_sss(opts.timestamp_str.trim())
        else {
            let _ = writeln!(out, "specified timestamp invalid.");
            return Ok(());
        };
        Self::reset_offset(admin, &opts.group, &opts.topic, timestamp, opts.force, &opts.timestamp_str, out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::admin::DefaultMQAdminExt;
    use crate::tools::command::default_registry;

    // 注册：cloneGroupOffset + resetOffsetByTime 在；另两项不在（initCommand 无）。
    #[test]
    fn offset_registry_shape() {
        let r = default_registry();
        assert!(r.create("cloneGroupOffset").is_some());
        assert!(r.create("resetOffsetByTime").is_some());
        assert!(r.create("getConsumerStatus").is_none());
        assert!(r.create("resetOffsetByTimeOld").is_none());
        assert_eq!(GetConsumerStatusCommand.command_name(), "getConsumerStatus");
        assert_eq!(ResetOffsetByTimeOldCommand.command_name(), "resetOffsetByTimeOld");
    }

    // frontStringAtLeast：超长截断、不足原样（UtilAll.java:383-391）。
    #[test]
    fn front_string_shape() {
        assert_eq!(front_string_at_least("abcdef", 4), "abcd");
        assert_eq!(front_string_at_least("ab", 4), "ab");
    }

    // -s 解析三形：now / 数字 / 日期（ResetOffsetByTimeCommand:108-116）。
    #[test]
    fn reset_timestamp_shapes() {
        let t = parse_reset_timestamp("now").unwrap();
        assert!(t > 0);
        assert_eq!(parse_reset_timestamp("12345"), Some(12345));
        assert_eq!(parse_reset_timestamp("1970-01-02#00:00:00:000"), Some(86_400_000));
        assert_eq!(parse_reset_timestamp("bogus"), None);
    }

    // Old quirks：数字串 no-op；非法日期打印 invalid 并 Ok。
    #[test]
    fn old_command_quirks() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = ResetOffsetByTimeOldCommand;
        let num = CliArgs::parse(
            &[
                "-g".to_string(), "g".to_string(),
                "-t".to_string(), "t".to_string(),
                "-s".to_string(), "12345".to_string(),
            ],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&num, &admin, &mut out).unwrap();
        assert!(out.is_empty());
        let bad = CliArgs::parse(
            &[
                "-g".to_string(), "g".to_string(),
                "-t".to_string(), "t".to_string(),
                "-s".to_string(), "bogus".to_string(),
            ],
            &cmd.options(),
        );
        let mut out2 = Vec::new();
        cmd.execute(&bad, &admin, &mut out2).unwrap();
        assert!(String::from_utf8(out2).unwrap().contains("specified timestamp invalid."));
    }

    // resetOffsetByTime 新风格表头 + 空表零行（内存 admin 空偏移表）。
    #[test]
    fn reset_by_time_new_style() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = ResetOffsetByTimeCommand;
        let a = CliArgs::parse(
            &[
                "-g".to_string(), "g".to_string(),
                "-t".to_string(), "t".to_string(),
                "-s".to_string(), "now".to_string(),
            ],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("rollback consumer offset by specified group[g]"));
        assert!(text.contains("#brokerName"));
        // -f 缺省 true（ResetOffsetByTimeCommand.java:118-121）。
        assert!(ResetOffsetByTimeOptions::parse(&a).unwrap().force);
    }

    // cloneGroupOffset 空表守卫 + 尾行混写格式逐字。
    #[test]
    fn clone_group_offset_empty_ok() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = CloneGroupOffsetCommand;
        let a = CliArgs::parse(
            &[
                "-s".to_string(), "s".to_string(),
                "-d".to_string(), "d".to_string(),
                "-t".to_string(), "t".to_string(),
            ],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().contains(
            "clone group offset success. srcGroup[s], destGroup=[d], topic[t]"
        ));
    }
}
