//! consumer 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.consumer`（tag 42df791，7 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `ConsumerProgressSubCommand` (+`GroupConsumeInfo`) | `command/consumer/ConsumerProgressSubCommand.java` | `consumerProgress` / `Query consumers's progress, speed`（描述串保留 Java 原样 `consumers's`） |
//! | `ConsumerStatusSubCommand` | `command/consumer/ConsumerStatusSubCommand.java` | `consumerStatus` / `Query consumer's internal data structure` |
//! | `ConsumerSubCommand` | `command/consumer/ConsumerSubCommand.java`（未注册：`initCommand` 无此项） | `consumer` / `Query consumer's connection, status, etc.` |
//! | `DeleteSubscriptionGroupCommand` | `command/consumer/DeleteSubscriptionGroupCommand.java` | `deleteSubGroup` / `Delete subscription group from broker.` |
//! | `GetConsumerConfigSubCommand` (+`ConsumerConfigInfo`) | `command/consumer/GetConsumerConfigSubCommand.java` | `getConsumerConfig` / `Get consumer config by subscription group name!` |
//! | `StartMonitoringSubCommand` | `command/consumer/StartMonitoringSubCommand.java`（零选项） | `startMonitoring` / `Start Monitoring` |
//! | `UpdateSubGroupSubCommand` | `command/consumer/UpdateSubGroupSubCommand.java` | `updateSubGroup` / `Update or create subscription group` |

use super::acl::BrokerOrCluster;
use super::{missing_option, CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::tools::admin::MQAdminExt;
use std::io::Write;

// ---------------------------------------------------------------------------
// consumerProgress (+ GroupConsumeInfo)
// ---------------------------------------------------------------------------

/// Java: `ConsumerProgressSubCommand.GroupConsumeInfo`（内类：`group/consumeType/messageModel/`
/// `count/diffTotal/consumeTps/version` + `consumeTypeDesc/messageModelDesc/...` 展示方法）。
#[derive(Debug, Clone, Default)]
pub struct GroupConsumeInfo {
    /// Java: `group`。
    pub group: String,
    /// Java: `count`（队列数）。
    pub count: i32,
    /// Java: `diffTotal`。
    pub diff_total: i64,
}

impl GroupConsumeInfo {
    /// Java: `consumeTypeDesc()` —— `ConsumeType` 名串（内存版固定 `CONSUME_PASSIVELY`）。
    pub fn consume_type_desc(&self) -> &'static str {
        "CONSUME_PASSIVELY"
    }

    /// Java: `messageModelDesc()` —— `MessageModel` 名串（内存版固定 `CLUSTERING`）。
    pub fn message_model_desc(&self) -> &'static str {
        "CLUSTERING"
    }
}

/// Java: `command/consumer/ConsumerProgressSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ConsumerProgressOptions {
    /// Java: `-g groupName("consumer group name")`（`setRequired(false)`）。
    pub group: Option<String>,
    /// Java: `-s showClientIP("Show Client IP per Queue")`（`hasOption && "true".equalsIgnoreCase`）。
    pub show_client_ip: bool,
}

impl ConsumerProgressOptions {
    /// Java: `hasOption('s') && "true".equalsIgnoreCase(getOptionValue('s'))`。
    pub fn parse(args: &CliArgs) -> Self {
        Self {
            group: args.get('g').map(|s| s.trim().to_string()),
            show_client_ip: args.has('s')
                && args.get('s').map(|v| v.trim().eq_ignore_ascii_case("true")).unwrap_or(false),
        }
    }
}

/// Java: `command/consumer/ConsumerProgressSubCommand.java`。
#[derive(Debug, Default)]
pub struct ConsumerProgressSubCommand;

impl SubCommand for ConsumerProgressSubCommand {
    fn command_name(&self) -> &'static str {
        "consumerProgress"
    }

    fn command_desc(&self) -> &'static str {
        "Query consumers's progress, speed"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('g', "groupName", true, "consumer group name"),
            CmdOption::new('s', "showClientIP", true, "Show Client IP per Queue"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ConsumerProgressOptions::parse(args);
        // Java: 有 -g 查单组；无 -g 遍历 fetchAllTopicList 的全部 topic（每 topic 经
        // queryTopicConsumeByWho 找组）。顺序 if 非早返（D2/D4 经验）。
        if let Some(group) = &opts.group {
            Self::print_group(admin, out, group, opts.show_client_ip)?;
        }
        if opts.group.is_none() {
            let topics =
                admin.fetch_all_topic_list().map_err(SubCommandException::from_admin)?;
            let mut names = topics.topic_list;
            names.sort();
            for topic in &names {
                if let Ok(groups) = admin.query_topic_consume_by_who(topic) {
                    let mut gs: Vec<&String> = groups.group_list().iter().collect();
                    gs.sort();
                    for g in gs {
                        let _ = Self::print_group(admin, out, g, opts.show_client_ip);
                    }
                }
            }
        }
        Ok(())
    }
}

impl ConsumerProgressSubCommand {
    /// Java execute 的 `-g` 分支：`examineConsumeStats` → `mqList` 排序 →
    /// 逐行 `#Topic #Broker Name #QID #Broker Offset #Consumer Offset [#Client IP] #Diff #LastTime`。
    ///
    /// `diff` 派生链：`brokerOffset - consumerOffset`（Java 行内计算，无 helper）。
    pub fn print_group(
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
        group: &str,
        show_client_ip: bool,
    ) -> Result<(), SubCommandException> {
        let stats =
            admin.examine_consume_stats(group).map_err(SubCommandException::from_admin)?;
        let mut mq_list: Vec<_> = stats.offset_table.iter().collect();
        mq_list.sort_by(|a, b| a.0.cmp(b.0));
        if show_client_ip {
            let _ = writeln!(
                out,
                "{:<32}  {:<32}  {:<4}  {:<20}  {:<20}  {:<20} {:<20}  {}",
                "#Topic", "#Broker Name", "#QID", "#Broker Offset", "#Consumer Offset",
                "#Client IP", "#Diff", "#LastTime"
            );
        } else {
            let _ = writeln!(
                out,
                "{:<32}  {:<32}  {:<4}  {:<20}  {:<20}  {:<20}  {}",
                "#Topic", "#Broker Name", "#QID", "#Broker Offset", "#Consumer Offset",
                "#Diff", "#LastTime"
            );
        }
        for (mq, ow) in mq_list {
            let diff = ow.broker_offset.wrapping_sub(ow.consumer_offset);
            if show_client_ip {
                let _ = writeln!(
                    out,
                    "{:<32}  {:<32}  {:<4}  {:<20}  {:<20}  {:<20} {:<20}  {}",
                    mq.topic, mq.broker_name, mq.queue_id, ow.broker_offset,
                    ow.consumer_offset, "", diff, ow.last_timestamp
                );
            } else {
                let _ = writeln!(
                    out,
                    "{:<32}  {:<32}  {:<4}  {:<20}  {:<20}  {:<20}  {}",
                    mq.topic, mq.broker_name, mq.queue_id, ow.broker_offset,
                    ow.consumer_offset, diff, ow.last_timestamp
                );
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// consumerStatus
// ---------------------------------------------------------------------------

/// Java: `command/consumer/ConsumerStatusSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ConsumerStatusOptions {
    /// Java: `-g consumerGroup`（`setRequired(true)`）。
    pub group: String,
    /// Java: `-i clientId("The consumer's client id")`（可选）。
    pub client_id: Option<String>,
    /// Java: `-s jstack` flag（无参）。
    pub jstack: bool,
}

impl ConsumerStatusOptions {
    /// Java: `-g` 必填；`-i` 可选；`-s` 为无参 flag。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            group: args
                .get('g')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("consumerStatus", 'g'))?,
            client_id: args.get('i').map(|s| s.trim().to_string()),
            jstack: args.has('s'),
        })
    }
}

/// Java: `command/consumer/ConsumerStatusSubCommand.java`。
#[derive(Debug, Default)]
pub struct ConsumerStatusSubCommand;

impl SubCommand for ConsumerStatusSubCommand {
    fn command_name(&self) -> &'static str {
        "consumerStatus"
    }

    fn command_desc(&self) -> &'static str {
        "Query consumer's internal data structure"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('g', "consumerGroup", true, "consumer group name"),
            CmdOption::new('i', "clientId", true, "The consumer's client id"),
            CmdOption::flag('s', "jstack", "Run jstack command in the consumer progress"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ConsumerStatusOptions::parse(args)?;
        // Java: 无 -i 时遍历 connectionSet 逐 client 取 runningInfo（此处打印 properties 键值，
        // 不落盘——Java `string2FileNotSafe` 落盘偏差已注，经 sink 输出代替）。
        if let Some(client_id) = &opts.client_id {
            let info = admin
                .get_consumer_running_info(&opts.group, client_id, opts.jstack)
                .map_err(SubCommandException::from_admin)?;
            let mut keys: Vec<&String> = info.properties.keys().collect();
            keys.sort();
            for k in keys {
                let _ = writeln!(out, "{} = {}", k, &info.properties[k]);
            }
            return Ok(());
        }
        let cc = admin
            .examine_consumer_connection_info(&opts.group)
            .map_err(SubCommandException::from_admin)?;
        let mut conns = cc.connection_set;
        conns.sort_by(|a, b| a.client_id.cmp(&b.client_id));
        let mut i = 1;
        for conn in &conns {
            if admin.get_consumer_running_info(&opts.group, &conn.client_id, opts.jstack).is_ok() {
                let _ = writeln!(out, "{:03}  {:<40} {}", i, conn.client_id, conn.version);
                i += 1;
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// consumer（未注册）
// ---------------------------------------------------------------------------

/// Java: `command/consumer/ConsumerSubCommand.java`（`initCommand` 未注册；直接构造可用）。
#[derive(Debug, Clone, Default)]
pub struct ConsumerSubCommandOptions {
    /// Java: `-g consumerGroup`（`setRequired(true)`）。
    pub group: String,
    /// Java: `-s jstack` flag（无参；注意：Java 本文件无 `-i`，`execute` 内 `hasOption('i')` 恒假）。
    pub jstack: bool,
}

impl ConsumerSubCommandOptions {
    /// Java: `-g` 必填。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            group: args
                .get('g')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("consumer", 'g'))?,
            jstack: args.has('s'),
        })
    }
}

/// Java: `command/consumer/ConsumerSubCommand.java`。
#[derive(Debug, Default)]
pub struct ConsumerSubCommand;

impl SubCommand for ConsumerSubCommand {
    fn command_name(&self) -> &'static str {
        "consumer"
    }

    fn command_desc(&self) -> &'static str {
        "Query consumer's connection, status, etc."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('g', "consumerGroup", true, "consumer group name"),
            CmdOption::flag('s', "jstack", "Run jstack command in the consumer progress"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ConsumerSubCommandOptions::parse(args)?;
        let cc = admin
            .examine_consumer_connection_info(&opts.group)
            .map_err(SubCommandException::from_admin)?;
        let mut conns = cc.connection_set;
        conns.sort_by(|a, b| a.client_id.cmp(&b.client_id));
        let mut i = 1;
        for conn in &conns {
            if admin.get_consumer_running_info(&opts.group, &conn.client_id, opts.jstack).is_ok() {
                let _ = writeln!(out, "{:03}  {:<40} {}", i, conn.client_id, conn.version);
                i += 1;
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// deleteSubGroup
// ---------------------------------------------------------------------------

/// Java: `command/consumer/DeleteSubscriptionGroupCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct DeleteSubscriptionGroupOptions {
    /// `-b delete subscription group from which broker` / `-c delete subscription group from which cluster`。
    pub target: BrokerOrCluster,
    /// Java: `-g groupName("subscription group name")`。
    pub group_name: String,
    /// Java: `-r removeOffset("remove offset")`（`Boolean.valueOf`，缺省 false）。
    pub remove_offset: bool,
}

impl DeleteSubscriptionGroupOptions {
    /// Java: `-g` 必填；`-r` 经 `Boolean.valueOf(trim)`（非 `"true"` 即 false）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            target: BrokerOrCluster::parse(args),
            group_name: args
                .get('g')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("deleteSubGroup", 'g'))?,
            remove_offset: args
                .get('r')
                .map(|v| v.trim().eq_ignore_ascii_case("true"))
                .unwrap_or(false),
        })
    }
}

/// Java: `command/consumer/DeleteSubscriptionGroupCommand.java`。
#[derive(Debug, Default)]
pub struct DeleteSubscriptionGroupCommand;

impl SubCommand for DeleteSubscriptionGroupCommand {
    fn command_name(&self) -> &'static str {
        "deleteSubGroup"
    }

    fn command_desc(&self) -> &'static str {
        "Delete subscription group from broker."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "delete subscription group from which broker"),
            CmdOption::new('c', "clusterName", true, "delete subscription group from which cluster"),
            CmdOption::new('g', "groupName", true, "subscription group name"),
            CmdOption::new('r', "removeOffset", true, "remove offset"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = DeleteSubscriptionGroupOptions::parse(args)?;
        let addrs = opts.target.resolve_addrs(admin)?;
        for addr in &addrs {
            admin
                .delete_subscription_group_with_offset(addr, &opts.group_name, opts.remove_offset)
                .map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "delete subscription group {} from {} success", opts.group_name, addr);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// getConsumerConfig (+ ConsumerConfigInfo)
// ---------------------------------------------------------------------------

/// Java: `GetConsumerConfigSubCommand.ConsumerConfigInfo`
///（`clusterName/brokerName/subscriptionGroupConfig` 三元组）。
#[derive(Debug, Clone)]
pub struct ConsumerConfigInfo {
    /// Java: `clusterName`。
    pub cluster_name: String,
    /// Java: `brokerName`。
    pub broker_name: String,
    /// Java: `subscriptionGroupConfig`。
    pub subscription_group_config: crate::broker::client_manager::SubscriptionGroupConfig,
}

/// Java: `command/consumer/GetConsumerConfigSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct GetConsumerConfigOptions {
    /// Java: `-g groupName("subscription group name")`（`setRequired(true)`）。
    pub group_name: String,
}

impl GetConsumerConfigOptions {
    /// Java: `-g` 必填。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            group_name: args
                .get('g')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("getConsumerConfig", 'g'))?,
        })
    }
}

/// Java: `command/consumer/GetConsumerConfigSubCommand.java`。
///
/// 反射偏差：Java 经反射逐字段打印；此处显式打印 8 字段（`SubscriptionGroupConfig` 全量）。
#[derive(Debug, Default)]
pub struct GetConsumerConfigSubCommand;

impl SubCommand for GetConsumerConfigSubCommand {
    fn command_name(&self) -> &'static str {
        "getConsumerConfig"
    }

    fn command_desc(&self) -> &'static str {
        "Get consumer config by subscription group name!"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![CmdOption::new('g', "groupName", true, "subscription group name")]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = GetConsumerConfigOptions::parse(args)?;
        let info =
            admin.examine_broker_cluster_info().map_err(SubCommandException::from_admin)?;
        // Java: 遍历 brokerAddrTable，经 selectBrokerAddr 取地址逐 broker 查询（内存版
        // 无 per-broker 通道，逐 broker 名打印同一份组配置；空配置跳过——`continue` 同义）。
        let mut names: Vec<&String> = info.broker_addr_table.keys().collect();
        names.sort();
        let mut any = false;
        for broker_name in names {
            let cluster = cluster_of(&info, broker_name);
            let addr = master_of(&info, broker_name).unwrap_or_default();
            let cfg = match admin.examine_subscription_group_config(&addr, &opts.group_name) {
                Ok(c) => c,
                Err(_) => continue,
            };
            let _ = writeln!(out, "============================={}:{}=============================", cluster, broker_name);
            print_subscription_group(out, &cfg);
            any = true;
        }
        if !any {
            let _ = writeln!(out, "no subscription group {} found", opts.group_name);
        }
        Ok(())
    }
}

fn cluster_of(info: &crate::tools::admin::ClusterInfo, broker_name: &str) -> String {
    for (cluster, names) in &info.cluster_addr_table {
        if names.contains(broker_name) {
            return cluster.clone();
        }
    }
    String::new()
}

fn master_of(info: &crate::tools::admin::ClusterInfo, broker_name: &str) -> Option<String> {
    info.broker_addr_table
        .get(broker_name)
        .and_then(|bd| bd.broker_addrs.get(&crate::common::mix_all::MASTER_ID))
        .cloned()
}

fn print_subscription_group(
    out: &mut dyn Write,
    cfg: &crate::broker::client_manager::SubscriptionGroupConfig,
) {
    for (k, v) in [
        ("groupName", cfg.group_name.clone()),
        ("consumeEnable", cfg.consume_enable.to_string()),
        ("consumeBroadcastEnable", cfg.consume_broadcast_enable.to_string()),
        ("retryQueueNums", cfg.retry_queue_nums.to_string()),
        ("retryMaxTimes", cfg.retry_max_times.to_string()),
        ("whichBrokerWhenConsumeSlowly", cfg.which_broker_when_consume_slowly.to_string()),
        ("brokerId", cfg.broker_id.to_string()),
        ("notifyConsumerIdsChangedEnable", cfg.notify_consumer_ids_changed_enable.to_string()),
    ] {
        let _ = writeln!(out, "{:<40}=  {}", k, v);
    }
}

// ---------------------------------------------------------------------------
// startMonitoring
// ---------------------------------------------------------------------------

/// Java: `command/consumer/StartMonitoringSubCommand.java`（零选项）。
#[derive(Debug, Default)]
pub struct StartMonitoringSubCommand;

impl SubCommand for StartMonitoringSubCommand {
    fn command_name(&self) -> &'static str {
        "startMonitoring"
    }

    fn command_desc(&self) -> &'static str {
        "Start Monitoring"
    }

    fn options(&self) -> Vec<CmdOption> {
        Vec::new()
    }

    fn execute(
        &self,
        _args: &CliArgs,
        _admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        // 调度器偏差：Java `new MonitorService(...).start()` 起单线程定时任务；
        // 此处仅装配 `MonitorService`（调用方经 `do_monitor_work` 驱动），打印装配确认。
        let _service = crate::tools::monitor::MonitorService::new(
            crate::tools::monitor::MonitorConfig::default(),
            Box::new(crate::tools::monitor::DefaultMonitorListener::default()),
        );
        let _ = writeln!(out, "monitoring service assembled (caller drives rounds via do_monitor_work)");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// updateSubGroup
// ---------------------------------------------------------------------------

/// Java: `command/consumer/UpdateSubGroupSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct UpdateSubGroupOptions {
    /// `-b create subscription group to which broker` / `-c create subscription group to which cluster`。
    pub target: BrokerOrCluster,
    /// Java: `-g groupName("consumer group name")`。
    pub group_name: Option<String>,
    /// Java: `-s consumeEnable("consume enable")`。
    pub consume_enable: Option<String>,
    /// Java: `-m consumeFromMinEnable("from min offset")`（无 Rust 字段——见注）。
    pub consume_from_min_enable: Option<String>,
    /// Java: `-d consumeBroadcastEnable("broadcast")`。
    pub consume_broadcast_enable: Option<String>,
    /// Java: `-q retryQueueNums("retry queue nums")`。
    pub retry_queue_nums: Option<String>,
    /// Java: `-r retryMaxTimes("retry max times")`。
    pub retry_max_times: Option<String>,
    /// Java: `-i brokerId("consumer from which broker id")`。
    pub broker_id: Option<String>,
    /// Java: `-w whichBrokerWhenConsumeSlowly("which broker id when consume slowly")`。
    pub which_broker_when_consume_slowly: Option<String>,
    /// Java: `-a notifyConsumerIdsChanged("notify consumerId changed")`。
    pub notify_consumer_ids_changed: Option<String>,
}

impl UpdateSubGroupOptions {
    /// Java: 全部 `hasOption` 守卫；无必填（缺 `-g` 时 Java NPE——此处回错）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        let opt = |s: char| args.get(s).map(|v| v.trim().to_string());
        Ok(Self {
            target: BrokerOrCluster::parse(args),
            group_name: opt('g'),
            consume_enable: opt('s'),
            consume_from_min_enable: opt('m'),
            consume_broadcast_enable: opt('d'),
            retry_queue_nums: opt('q'),
            retry_max_times: opt('r'),
            broker_id: opt('i'),
            which_broker_when_consume_slowly: opt('w'),
            notify_consumer_ids_changed: opt('a'),
        })
    }
}

/// Java: `command/consumer/UpdateSubGroupSubCommand.java`。
///
/// 字段偏差：`-m consumeFromMinEnable` 在本仓库 `SubscriptionGroupConfig` 无对应字段
/// （8 字段集见 `broker::client_manager`），解析后丢弃（此处文档化，不静默合并他字段）。
#[derive(Debug, Default)]
pub struct UpdateSubGroupSubCommand;

impl SubCommand for UpdateSubGroupSubCommand {
    fn command_name(&self) -> &'static str {
        "updateSubGroup"
    }

    fn command_desc(&self) -> &'static str {
        "Update or create subscription group"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "create subscription group to which broker"),
            CmdOption::new('c', "clusterName", true, "create subscription group to which cluster"),
            CmdOption::new('g', "groupName", true, "consumer group name"),
            CmdOption::new('s', "consumeEnable", true, "consume enable"),
            CmdOption::new('m', "consumeFromMinEnable", true, "from min offset"),
            CmdOption::new('d', "consumeBroadcastEnable", true, "broadcast"),
            CmdOption::new('q', "retryQueueNums", true, "retry queue nums"),
            CmdOption::new('r', "retryMaxTimes", true, "retry max times"),
            CmdOption::new('i', "brokerId", true, "consumer from which broker id"),
            CmdOption::new('w', "whichBrokerWhenConsumeSlowly", true, "which broker id when consume slowly"),
            CmdOption::new('a', "notifyConsumerIdsChanged", true, "notify consumerId changed"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        fn parse_bool(v: Option<&String>, d: bool) -> bool {
            v.map(|s| s.eq_ignore_ascii_case("true")).unwrap_or(d)
        }
        fn parse_i32(v: Option<&String>, d: i32) -> Result<i32, SubCommandException> {
            v.map(|s| {
                s.parse::<i32>().map_err(|_| {
                    SubCommandException::new(format!("updateSubGroup: bad number {}", s))
                })
            })
            .transpose()
            .map(|o| o.unwrap_or(d))
        }
        fn parse_i64(v: Option<&String>, d: i64) -> Result<i64, SubCommandException> {
            v.map(|s| {
                s.parse::<i64>().map_err(|_| {
                    SubCommandException::new(format!("updateSubGroup: bad number {}", s))
                })
            })
            .transpose()
            .map(|o| o.unwrap_or(d))
        }
        let opts = UpdateSubGroupOptions::parse(args)?;
        let group = opts.group_name.ok_or_else(|| missing_option("updateSubGroup", 'g'))?;
        let base = crate::broker::client_manager::SubscriptionGroupConfig::new(&group);
        let cfg = crate::broker::client_manager::SubscriptionGroupConfig {
            consume_enable: parse_bool(opts.consume_enable.as_ref(), base.consume_enable),
            consume_broadcast_enable: parse_bool(
                opts.consume_broadcast_enable.as_ref(),
                base.consume_broadcast_enable,
            ),
            retry_queue_nums: parse_i32(opts.retry_queue_nums.as_ref(), base.retry_queue_nums)?,
            retry_max_times: parse_i32(opts.retry_max_times.as_ref(), base.retry_max_times)?,
            broker_id: parse_i64(opts.broker_id.as_ref(), base.broker_id)?,
            which_broker_when_consume_slowly: parse_i64(
                opts.which_broker_when_consume_slowly.as_ref(),
                base.which_broker_when_consume_slowly,
            )?,
            notify_consumer_ids_changed_enable: parse_bool(
                opts.notify_consumer_ids_changed.as_ref(),
                base.notify_consumer_ids_changed_enable,
            ),
            ..base
        };
        // Java: -b 单点直写；else if -c 逐 master 写；否则 help——此处回错。
        let addrs = opts.target.resolve_addrs(admin)?;
        for addr in &addrs {
            admin
                .create_and_update_subscription_group_config(addr, &cfg)
                .map_err(SubCommandException::from_admin)?;
            let _ = writeln!(out, "update subscription group {} to {} success", group, addr);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::client_manager::SubscriptionGroupConfig;
    use crate::tools::admin::DefaultMQAdminExt;
    use crate::tools::command::default_registry;

    // 注册表：6 项（ConsumerSubCommand 未注册——initCommand 无此项）。
    #[test]
    fn consumer_commands_registered() {
        let r = default_registry();
        for n in [
            "consumerProgress",
            "consumerStatus",
            "deleteSubGroup",
            "getConsumerConfig",
            "startMonitoring",
            "updateSubGroup",
        ] {
            assert!(r.create(n).is_some(), "{}", n);
        }
        assert!(r.create("consumer").is_none());
        let c = ConsumerSubCommand;
        assert_eq!(c.command_name(), "consumer");
    }

    // consumerProgress 描述串保留 Java 原样 `consumers's`。
    #[test]
    fn consumer_progress_desc_verbatim() {
        assert_eq!(ConsumerProgressSubCommand.command_desc(), "Query consumers's progress, speed");
    }

    // deleteSubGroup -r 经 Boolean.valueOf 语义。
    #[test]
    fn delete_subgroup_remove_offset_bool() {
        let spec = DeleteSubscriptionGroupCommand.options();
        let mk = |v: &[&str]| {
            CliArgs::parse(&v.iter().map(|s| s.to_string()).collect::<Vec<_>>(), &spec)
        };
        let o = DeleteSubscriptionGroupOptions::parse(&mk(&["-g", "g", "-b", "b", "-r", "yes"])).unwrap();
        assert!(!o.remove_offset);
        let o = DeleteSubscriptionGroupOptions::parse(&mk(&["-g", "g", "-b", "b", "-r", "true"])).unwrap();
        assert!(o.remove_offset);
    }

    // updateSubGroup 端到端。
    #[test]
    fn update_subgroup_round_trip() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = UpdateSubGroupSubCommand;
        let argv = ["-b", "10.0.0.1", "-g", "g1", "-q", "7"]
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>();
        let a = CliArgs::parse(&argv, &cmd.options());
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let cfg: SubscriptionGroupConfig =
            admin.examine_subscription_group_config("10.0.0.1", "g1").unwrap();
        assert_eq!(cfg.retry_queue_nums, 7);
        assert!(String::from_utf8(out).unwrap().contains("success"));
    }

    // consumerProgress 表头 + diff 行（内存位点）。
    #[test]
    fn consumer_progress_table() {
        use crate::client::rebalance::MessageQueue;
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let mq = MessageQueue { topic: "T".to_string(), broker_name: "b".to_string(), queue_id: 0 };
        admin.update_consume_offset("a", "g", &mq, 5).unwrap();
        // broker_offset 恒等于 consumer（内存版 diff=0）；表头仍须出现。
        let cmd = ConsumerProgressSubCommand;
        let a = CliArgs::parse(
            &["-g".to_string(), "g".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("#Broker Offset"));
        assert!(text.contains('T'));
    }
}
