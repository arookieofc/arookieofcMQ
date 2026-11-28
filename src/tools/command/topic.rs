//! topic 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.topic`（tag 42df791，10 文件）
//!
//! | Rust | Java | 命令名/描述/注册 |
//! |---|---|
//! | `AllocateMQSubCommand` | `command/topic/AllocateMQSubCommand.java` | `allocateMQ` / `Allocate MQ` / 已注册 |
//! | `DeleteTopicSubCommand` | `command/topic/DeleteTopicSubCommand.java` | `deleteTopic` / `Delete topic from broker and NameServer.` / 已注册 |
//! | `RebalanceResult` | `command/topic/RebalanceResult.java` | 结果 bean（`ip → List<MessageQueue>` + getter/setter） |
//! | `TopicClusterSubCommand` | `command/topic/TopicClusterSubCommand.java` | `topicClusterList` / `get cluster info for topic` / 已注册 |
//! | `TopicListSubCommand` | `command/topic/TopicListSubCommand.java` | `topicList` / `Fetch all topic list from name server` / 已注册 |
//! | `TopicRouteSubCommand` | `command/topic/TopicRouteSubCommand.java` | `topicRoute` / `Examine topic route info` / 已注册 |
//! | `TopicStatusSubCommand` | `command/topic/TopicStatusSubCommand.java` | `topicStatus` / `Examine topic Status info` / 已注册 |
//! | `UpdateOrderConfCommand` | `command/topic/UpdateOrderConfCommand.java` | `updateOrderConf` / `Create or update or delete order conf` / 已注册 |
//! | `UpdateTopicPermSubCommand` | `command/topic/UpdateTopicPermSubCommand.java` | `updateTopicPerm` / `Update topic perm` / 已注册 |
//! | `UpdateTopicSubCommand` | `command/topic/UpdateTopicSubCommand.java` | `updateTopic` / `Update or create topic` / 已注册 |
//!
//! OUR DEVIATIONS（本包）：
//! - `ServerUtil.printCommandLineHelp` 分支（缺 `-b/-c` / 非法 `-m`）：写 `command_help`
//!   文本入 sink 后回 `Ok`（Java 打 stdout 后正常返回——同义）。
//! - `deleteTopic` 的 nameserver 集：Java 取 `getNamesrvAddr()` 字符串再 `split(";")`；
//!   此处取 `get_name_server_address_list()` 列表（同源数据——已注）。
//! - `TopicRouteData.toJson(true)` 美化输出：无 fastjson，此处逐行确定性渲染（键排序——已注）。
//! - `brokerAddrs` 打印：Java `HashMap.toString`（`{0=addr}` 无序）；此处排序后同形渲染。
//! - `RebalanceResult` 的 `allocate("aa", ...)`：group 名 `"aa"` 为 Java 行内硬编码（逐字）。
//! - `updateTopicPerm` 的 `assert`（默认关闭 → 空路由 NPE）：此处 fail-closed 回错（已注）。

use super::{
    command_help, fetch_broker_name_by_addr, fetch_broker_name_by_cluster_name,
    fetch_master_addr_by_cluster_name, fetch_master_and_slave_addr_by_cluster_name,
    missing_option, CmdOption, CliArgs, SubCommand, SubCommandException,
};
use crate::client::rebalance::{AllocateAveragely, AllocateMessageQueueStrategy, MessageQueue};
use crate::common::mix_all::{DLQ_GROUP_TOPIC_PREFIX, MASTER_ID, RETRY_GROUP_TOPIC_PREFIX};
use crate::common::perm_name;
use crate::namesrv::route::TopicRouteData;
use crate::tools::admin::MQAdminExt;
use std::collections::HashMap;
use std::io::Write;

/// Java: `NamesrvUtil.NAMESPACE_ORDER_TOPIC_CONFIG`
///（`common/.../namesrv/NamesrvUtil.java:21`）。
pub const NAMESPACE_ORDER_TOPIC_CONFIG: &str = "ORDER_TOPIC_CONFIG";

/// Java: `TopicSysFlag.buildSysFlag(unit, hasUnitSub)`
///（`common/.../sysflag/TopicSysFlag.java:25-37`：bit0 unit，bit1 unitSub）。
pub fn build_topic_sys_flag(unit: bool, has_unit_sub: bool) -> i32 {
    let mut flag = 0;
    if unit {
        flag |= 0x1;
    }
    if has_unit_sub {
        flag |= 0x1 << 1;
    }
    flag
}

/// Java: `TopicConfig.toString()`
///（`common/.../TopicConfig.java:175-180`，`perm` 经 `PermName.perm2String`）。
pub fn format_topic_config(cfg: &crate::broker::client_manager::TopicConfig) -> String {
    format!(
        "TopicConfig [topicName={}, readQueueNums={}, writeQueueNums={}, perm={}, topicFilterType={}, topicSysFlag={}, order={}]",
        cfg.topic_name,
        cfg.read_queue_nums,
        cfg.write_queue_nums,
        perm_name::perm2string(cfg.perm),
        cfg.filter_type,
        cfg.topic_sys_flag,
        cfg.order
    )
}

/// Java: `UtilAll.timeMillisToHumanString2`
///（`UtilAll.java:174-185`：`yyyy-MM-dd HH:mm:ss,SSS`，JVM 默认时区；此处 UTC——已注）。
pub fn time_millis_to_human_string2(t: i64) -> String {
    if t <= 0 {
        return String::new();
    }
    let secs = t.div_euclid(1000);
    let ms = t.rem_euclid(1000);
    let mut mins = secs.div_euclid(60);
    let ss = secs.rem_euclid(60);
    // 此处 secs 已为总小时数（Java `date.setTime` 前逐级取余同义）；勿再除 60。
    let mut hours = mins.div_euclid(60);
    mins = mins.rem_euclid(60);
    let mut days = hours.div_euclid(24);
    hours = hours.rem_euclid(24);
    // 民用历逆算（Howard Hinnant days→ymd；1970-01-01 起算与 epoch 对齐）。
    days += 719468;
    let era = if days >= 0 { days } else { days - 146096 } / 146097;
    let doe = days - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let mut y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    y += if m <= 2 { 1 } else { 0 };
    format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02},{:03}", y, m, d, hours, mins, ss, ms)
}

/// Java: `MQClientInstance.topicRouteData2TopicSubscribeInfo`
///（`MQClientInstance.java:209-221`：`PermName.isReadable` × `readQueueNums`）。
pub fn topic_route_data_to_mqs(topic: &str, route: &TopicRouteData) -> Vec<MessageQueue> {
    let mut mqs = Vec::new();
    for qd in &route.queue_datas {
        if perm_name::is_readable(qd.perm) {
            for i in 0..qd.read_queue_nums {
                mqs.push(MessageQueue {
                    topic: topic.to_string(),
                    broker_name: qd.broker_name.clone(),
                    queue_id: i,
                });
            }
        }
    }
    mqs.sort();
    mqs
}

// ---------------------------------------------------------------------------
// RebalanceResult
// ---------------------------------------------------------------------------

/// Java: `command/topic/RebalanceResult.java` 全文（`ip → List<MessageQueue>` + getter/setter）。
#[derive(Debug, Clone, Default)]
pub struct RebalanceResult {
    /// Java: `result`。
    pub result: HashMap<String, Vec<MessageQueue>>,
}

impl RebalanceResult {
    /// Java: `getResult()`。
    pub fn get_result(&self) -> &HashMap<String, Vec<MessageQueue>> {
        &self.result
    }

    /// Java: `setResult(...)`。
    pub fn set_result(&mut self, result: HashMap<String, Vec<MessageQueue>>) {
        self.result = result;
    }

    /// Java `RemotingSerializable.toJson(rr, false)` 紧凑形态（键排序；无 fastjson——已注）。
    pub fn to_json(&self) -> String {
        let mut ips: Vec<&String> = self.result.keys().collect();
        ips.sort();
        let parts: Vec<String> = ips
            .iter()
            .map(|ip| {
                let mqs = &self.result[*ip];
                let items: Vec<String> = mqs
                    .iter()
                    .map(|m| {
                        format!(
                            "{{\"brokerName\":\"{}\",\"queueId\":{},\"topic\":\"{}\"}}",
                            m.broker_name, m.queue_id, m.topic
                        )
                    })
                    .collect();
                format!("\"{}\":[{}]", ip, items.join(","))
            })
            .collect();
        format!("{{\"result\":{{{}}}}}", parts.join(","))
    }
}

// ---------------------------------------------------------------------------
// allocateMQ
// ---------------------------------------------------------------------------

/// Java: `command/topic/AllocateMQSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct AllocateMQOptions {
    /// Java: `-t topic`（必填）。
    pub topic: String,
    /// Java: `-i ipList`（必填，逗号分隔；`LinkedList` 保 CLI 序——`Vec` 同义）。
    pub ip_list: Vec<String>,
}

impl AllocateMQOptions {
    /// Java: `-t/-i` 必填 `.trim()`；`split(",")` 逐项收录（含空段逐字——Java 不过滤）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        let topic = args
            .get('t')
            .map(|s| s.trim().to_string())
            .ok_or_else(|| missing_option("allocateMQ", 't'))?;
        let ips = args
            .get('i')
            .map(|s| s.trim().to_string())
            .ok_or_else(|| missing_option("allocateMQ", 'i'))?;
        Ok(Self { topic, ip_list: ips.split(',').map(|s| s.to_string()).collect() })
    }
}

/// Java: `command/topic/AllocateMQSubCommand.java`。
#[derive(Debug, Default)]
pub struct AllocateMQSubCommand;

impl SubCommand for AllocateMQSubCommand {
    fn command_name(&self) -> &'static str {
        "allocateMQ"
    }

    fn command_desc(&self) -> &'static str {
        "Allocate MQ"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('i', "ipList", true, "ipList"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = AllocateMQOptions::parse(args)?;
        let route = admin
            .examine_topic_route_info(&opts.topic)
            .map_err(SubCommandException::from_admin)?;
        let mqs = topic_route_data_to_mqs(&opts.topic, &route);
        let averagely = AllocateAveragely;
        let mut rr = RebalanceResult::default();
        for ip in &opts.ip_list {
            // Java 行内硬编码 group 名 `"aa"`（逐字；Rust 侧 `AllocateAveragely::allocate`
            // 已去掉 Java 的未使用 consumerGroup 形参——见 deviation）。
            rr.result.insert(ip.clone(), averagely.allocate(ip, &mqs, &opts.ip_list));
        }
        let _ = writeln!(out, "{}", rr.to_json());
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// deleteTopic
// ---------------------------------------------------------------------------

/// Java: `command/topic/DeleteTopicSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct DeleteTopicOptions {
    /// Java: `-t topic`（必填）。
    pub topic: String,
    /// Java: `-c clusterName`（必填；缺席走 help 分支）。
    pub cluster_name: Option<String>,
}

impl DeleteTopicOptions {
    /// Java: `-t` 必填；`-c` 缺席 → help 分支（此处 `None` 表之）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("deleteTopic", 't'))?,
            cluster_name: args.get('c').map(|s| s.trim().to_string()),
        })
    }
}

/// Java: `command/topic/DeleteTopicSubCommand.java`。
#[derive(Debug, Default)]
pub struct DeleteTopicSubCommand;

impl DeleteTopicSubCommand {
    /// Java: 静态 `deleteTopic(adminExt, clusterName, topic)`。
    pub fn delete_topic(
        admin: &dyn MQAdminExt,
        cluster_name: &str,
        topic: &str,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let broker_addrs =
            fetch_master_and_slave_addr_by_cluster_name(admin, cluster_name, out)
                .map_err(SubCommandException::from_admin)?;
        admin
            .delete_topic_in_broker(&broker_addrs, topic)
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(out, "delete topic [{}] from cluster [{}] success.", topic, cluster_name);
        // Java `getNamesrvAddr().trim().split(";")`（包注：取列表 accessor 同源数据）。
        let ns_set: std::collections::HashSet<String> =
            admin.get_name_server_address_list().into_iter().collect();
        admin
            .delete_topic_in_name_server(&ns_set, topic)
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(out, "delete topic [{}] from NameServer success.", topic);
        Ok(())
    }
}

impl SubCommand for DeleteTopicSubCommand {
    fn command_name(&self) -> &'static str {
        "deleteTopic"
    }

    fn command_desc(&self) -> &'static str {
        "Delete topic from broker and NameServer."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('c', "clusterName", true, "delete topic from which cluster"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = DeleteTopicOptions::parse(args)?;
        // Java: `if (hasOption('c')) { start; deleteTopic; return; } printHelp`（顺序 if 逐字）。
        if let Some(cluster) = opts.cluster_name {
            return Self::delete_topic(admin, &cluster, &opts.topic, out);
        }
        let _ = writeln!(out, "{}", command_help(self));
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// topicClusterList
// ---------------------------------------------------------------------------

/// Java: `command/topic/TopicClusterSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct TopicClusterOptions {
    /// Java: `-t topic`（必填）。
    pub topic: String,
}

impl TopicClusterOptions {
    /// Java: `-t` 必填 `.trim()`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("topicClusterList", 't'))?,
        })
    }
}

/// Java: `command/topic/TopicClusterSubCommand.java`。
#[derive(Debug, Default)]
pub struct TopicClusterSubCommand;

impl SubCommand for TopicClusterSubCommand {
    fn command_name(&self) -> &'static str {
        "topicClusterList"
    }

    fn command_desc(&self) -> &'static str {
        "get cluster info for topic"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![CmdOption::new('t', "topic", true, "topic name")]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = TopicClusterOptions::parse(args)?;
        let mut clusters: Vec<String> = admin
            .get_topic_cluster_list(&opts.topic)
            .map_err(SubCommandException::from_admin)?
            .into_iter()
            .collect();
        clusters.sort();
        for c in &clusters {
            let _ = writeln!(out, "{}", c);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// topicList
// ---------------------------------------------------------------------------

/// Java: `command/topic/TopicListSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct TopicListOptions {
    /// Java: `-c clusterModel`（无参 flag）。
    pub cluster_model: bool,
}

impl TopicListOptions {
    /// Java: `hasOption('c')`。
    pub fn parse(args: &CliArgs) -> Self {
        Self { cluster_model: args.has('c') }
    }
}

/// Java: `TopicListSubCommand.findTopicBelongToWhichCluster`
///（`command/topic/TopicListSubCommand.java:105-121`：路由首 broker → 扫
/// `clusterAddrTable` 含该 broker 名者；无匹配回 null）。
pub fn find_topic_belong_to_which_cluster(
    admin: &dyn MQAdminExt,
    topic: &str,
    info: &crate::tools::admin::ClusterInfo,
) -> Result<Option<String>, SubCommandException> {
    let route = admin
        .examine_topic_route_info(topic)
        .map_err(SubCommandException::from_admin)?;
    let Some(first) = route.broker_datas.first() else {
        return Ok(None);
    };
    for (cluster, brokers) in &info.cluster_addr_table {
        if brokers.contains(&first.broker_name) {
            return Ok(Some(cluster.clone()));
        }
    }
    Ok(None)
}

/// Java: `command/topic/TopicListSubCommand.java`。
#[derive(Debug, Default)]
pub struct TopicListSubCommand;

impl SubCommand for TopicListSubCommand {
    fn command_name(&self) -> &'static str {
        "topicList"
    }

    fn command_desc(&self) -> &'static str {
        "Fetch all topic list from name server"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![CmdOption::flag('c', "clusterModel", "clusterModel")]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = TopicListOptions::parse(args);
        let topic_list = admin
            .fetch_all_topic_list()
            .map_err(SubCommandException::from_admin)?;
        if !opts.cluster_model {
            for topic in &topic_list.topic_list {
                let _ = writeln!(out, "{}", topic);
            }
            return Ok(());
        }
        let _ = writeln!(out, "{:<20}  {:<48}  {:<48}", "#Cluster Name", "#Topic", "#Consumer Group");
        let info = admin
            .examine_broker_cluster_info()
            .map_err(SubCommandException::from_admin)?;
        for topic in &topic_list.topic_list {
            if topic.starts_with(RETRY_GROUP_TOPIC_PREFIX) || topic.starts_with(DLQ_GROUP_TOPIC_PREFIX) {
                continue;
            }
            // Java: `clusterName = ""` 初值；find 抛错吞掉；find 回 null → 打印 "null"。
            let mut cluster_name = String::new();
            let mut groups: Vec<String> = Vec::new();
            match find_topic_belong_to_which_cluster(admin, topic, &info) {
                Ok(Some(c)) => cluster_name = c,
                Ok(None) => cluster_name = "null".to_string(),
                Err(_) => {}
            }
            match admin.query_topic_consume_by_who(topic) {
                Ok(g) => {
                    let mut v: Vec<String> = g.group_list.iter().cloned().collect();
                    v.sort();
                    groups = v;
                }
                Err(_) => {}
            }
            // Java: `null/empty → [""]`（逐字；此处 groups 永非 null，empty 分支保留）。
            if groups.is_empty() {
                groups.push(String::new());
            }
            for group in &groups {
                let _ = writeln!(
                    out,
                    "{:<20}  {:<48}  {:<48}",
                    super::offset::front_string_at_least(&cluster_name, 20),
                    super::offset::front_string_at_least(topic, 48),
                    super::offset::front_string_at_least(group, 48)
                );
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// topicRoute
// ---------------------------------------------------------------------------

/// Java: `TopicRouteSubCommand.FORMAT`
///（`command/topic/TopicRouteSubCommand.java:28`）。
pub const TOPIC_ROUTE_FORMAT: &str = "%-45s %-32s %-50s %-10s %-11s %-5s";

/// Java: `command/topic/TopicRouteSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct TopicRouteOptions {
    /// Java: `-t topic`（必填）。
    pub topic: String,
    /// Java: `-l list`（无参 flag：列表格式）。
    pub use_list_format: bool,
}

impl TopicRouteOptions {
    /// Java: `-t` 必填；`hasOption('l')`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("topicRoute", 't'))?,
            use_list_format: args.has('l'),
        })
    }
}

/// broker 地址表渲染（Java `HashMap.toString` 同形 `{0=addr}`，键排序——包注）。
pub fn format_broker_addrs(addrs: &HashMap<i64, String>) -> String {
    let mut ids: Vec<&i64> = addrs.keys().collect();
    ids.sort();
    let parts: Vec<String> = ids.iter().map(|id| format!("{}={}", id, addrs[*id])).collect();
    format!("{{{}}}", parts.join(", "))
}

/// Java: `TopicRouteSubCommand.printData` 的 pretty 分支（`toJson(true)` 的
/// 确定性渲染——包注）。
pub fn render_route_pretty(route: &TopicRouteData) -> String {
    let mut s = String::from("{\n");
    s.push_str("  \"queueDatas\": [\n");
    let mut qds = route.queue_datas.clone();
    qds.sort_by(|a, b| a.broker_name.cmp(&b.broker_name).then(a.queue_id.cmp(&b.queue_id)));
    for (i, q) in qds.iter().enumerate() {
        s.push_str(&format!(
            "    {{\"brokerName\":\"{}\",\"readQueueNums\":{},\"writeQueueNums\":{},\"perm\":{},\"topicSysFlag\":{}}}{}\n",
            q.broker_name, q.read_queue_nums, q.write_queue_nums, q.perm, q.topic_sys_flag,
            if i + 1 < qds.len() { "," } else { "" }
        ));
    }
    s.push_str("  ],\n  \"brokerDatas\": [\n");
    let mut bds = route.broker_datas.clone();
    bds.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));
    for (i, b) in bds.iter().enumerate() {
        let mut ids: Vec<&i64> = b.broker_addrs.keys().collect();
        ids.sort();
        let addr_json = ids
            .iter()
            .map(|id| format!("\"{}\":\"{}\"", id, b.broker_addrs[*id]))
            .collect::<Vec<_>>()
            .join(",");
        s.push_str(&format!(
            "    {{\"brokerName\":\"{}\",\"cluster\":\"{}\",\"brokerAddrs\":{{{}}}}}{}\n",
            b.broker_name,
            b.cluster,
            addr_json,
            if i + 1 < bds.len() { "," } else { "" }
        ));
    }
    s.push_str("  ]\n}");
    s
}

/// Java: `command/topic/TopicRouteSubCommand.java`。
#[derive(Debug, Default)]
pub struct TopicRouteSubCommand;

impl SubCommand for TopicRouteSubCommand {
    fn command_name(&self) -> &'static str {
        "topicRoute"
    }

    fn command_desc(&self) -> &'static str {
        "Examine topic route info"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::flag('l', "list", "Use list format to print data"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = TopicRouteOptions::parse(args)?;
        let route = admin
            .examine_topic_route_info(&opts.topic)
            .map_err(SubCommandException::from_admin)?;
        print_route_data(&route, opts.use_list_format, out);
        Ok(())
    }
}

/// Java: `TopicRouteSubCommand.printData`（`command/topic/TopicRouteSubCommand.java:73-104`）。
pub fn print_route_data(route: &TopicRouteData, use_list_format: bool, out: &mut dyn Write) {
    if !use_list_format {
        let _ = writeln!(out, "{}", render_route_pretty(route));
        return;
    }
    let mut total_read = 0i32;
    let mut total_write = 0i32;
    let mut qmap: HashMap<&str, _> = HashMap::new();
    for q in &route.queue_datas {
        qmap.insert(q.broker_name.as_str(), q);
    }
    let mut bds: Vec<_> = route.broker_datas.iter().collect();
    bds.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));
    let _ = writeln!(
        out,
        "{:<45} {:<32} {:<50} {:<10} {:<11} {:<5}",
        "#ClusterName", "#BrokerName", "#BrokerAddrs", "#ReadQueue", "#WriteQueue", "#Perm"
    );
    for bd in &bds {
        // Java 直接 `map.get` 解引用（路由缺 QueueData 即 NPE）；此处缺席跳过
        //（fail-closed——包注 assert 同例）。
        if let Some(q) = qmap.get(bd.broker_name.as_str()) {
            total_read += q.read_queue_nums;
            total_write += q.write_queue_nums;
            let _ = writeln!(
                out,
                "{:<45} {:<32} {:<50} {:<10} {:<11} {:<5}",
                bd.cluster,
                bd.broker_name,
                format_broker_addrs(&bd.broker_addrs),
                q.read_queue_nums,
                q.write_queue_nums,
                q.perm
            );
        }
    }
    // Java: 158 个 `-`（逐字计数）。
    let _ = writeln!(out, "{}", "-".repeat(158));
    let _ = writeln!(
        out,
        "{:<45} {:<32} {:<50} {:<10} {:<11} {:<5}",
        "Total:", qmap.len(), "", total_read, total_write, ""
    );
}

// ---------------------------------------------------------------------------
// topicStatus
// ---------------------------------------------------------------------------

/// Java: `command/topic/TopicStatusSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct TopicStatusOptions {
    /// Java: `-t topic`（必填）。
    pub topic: String,
}

impl TopicStatusOptions {
    /// Java: `-t` 必填 `.trim()`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("topicStatus", 't'))?,
        })
    }
}

/// Java: `command/topic/TopicStatusSubCommand.java`。
#[derive(Debug, Default)]
pub struct TopicStatusSubCommand;

impl SubCommand for TopicStatusSubCommand {
    fn command_name(&self) -> &'static str {
        "topicStatus"
    }

    fn command_desc(&self) -> &'static str {
        "Examine topic Status info"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![CmdOption::new('t', "topic", true, "topic name")]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = TopicStatusOptions::parse(args)?;
        let table = admin
            .examine_topic_stats(&opts.topic)
            .map_err(SubCommandException::from_admin)?;
        let mut mqs: Vec<&MessageQueue> = table.offset_table.keys().collect();
        mqs.sort();
        let _ = writeln!(
            out,
            "{:<32}  {:<4}  {:<20}  {:<20}    {}",
            "#Broker Name", "#QID", "#Min Offset", "#Max Offset", "#Last Updated"
        );
        for mq in &mqs {
            let to = &table.offset_table[*mq];
            // Java: `lastUpdateTimestamp > 0` 才渲染（逐字；0 → 空串）。
            let human = if to.last_update_timestamp > 0 {
                time_millis_to_human_string2(to.last_update_timestamp)
            } else {
                String::new()
            };
            let _ = writeln!(
                out,
                "{:<32}  {:<4}  {:<20}  {:<20}    {}",
                super::offset::front_string_at_least(&mq.broker_name, 32),
                mq.queue_id,
                to.min_offset,
                to.max_offset,
                human
            );
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// updateOrderConf
// ---------------------------------------------------------------------------

/// Java: `command/topic/UpdateOrderConfCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct UpdateOrderConfOptions {
    /// Java: `-t topic`（必填）。
    pub topic: String,
    /// Java: `-v orderConf`（put 时必填；缺席/空白抛 `please set orderConf with option -v.`）。
    pub order_conf: Option<String>,
    /// Java: `-m method`（必填：`put|get|delete`；他值走 help 分支）。
    pub method: String,
}

impl UpdateOrderConfOptions {
    /// Java: `-t/-m` 必填 `.trim()`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateOrderConf", 't'))?,
            order_conf: args.get('v').map(|s| s.trim().to_string()),
            method: args
                .get('m')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateOrderConf", 'm'))?,
        })
    }
}

/// Java: `UtilAll.isBlank`（`UtilAll.java:393-403`）：null/空/全空白 → true。
pub fn is_blank(s: &str) -> bool {
    s.chars().all(|c| c.is_whitespace())
}

/// Java: `command/topic/UpdateOrderConfCommand.java`。
#[derive(Debug, Default)]
pub struct UpdateOrderConfCommand;

impl SubCommand for UpdateOrderConfCommand {
    fn command_name(&self) -> &'static str {
        "updateOrderConf"
    }

    fn command_desc(&self) -> &'static str {
        "Create or update or delete order conf"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('v', "orderConf", true, "set order conf [eg. brokerName1:num;brokerName2:num]"),
            CmdOption::new('m', "method", true, "option type [eg. put|get|delete"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = UpdateOrderConfOptions::parse(args)?;
        // 三分支顺序 if（D2/D4 经验；`"get".equals(type)` 逐字为 == 比较）。
        if opts.method == "get" {
            let conf = admin
                .get_kv_config(NAMESPACE_ORDER_TOPIC_CONFIG, &opts.topic)
                .map_err(SubCommandException::from_admin)?;
            let _ = write!(out, "get orderConf success. topic=[{}], orderConf=[{}] ", opts.topic, conf);
            return Ok(());
        }
        if opts.method == "put" {
            let conf = opts.order_conf.clone().unwrap_or_default();
            if is_blank(&conf) {
                return Err(SubCommandException::new("please set orderConf with option -v."));
            }
            admin
                .create_or_update_order_conf(&opts.topic, &conf, true)
                .map_err(SubCommandException::from_admin)?;
            let _ = write!(out, "update orderConf success. topic=[{}], orderConf=[{}]", opts.topic, conf);
            return Ok(());
        }
        if opts.method == "delete" {
            admin
                .delete_kv_config(NAMESPACE_ORDER_TOPIC_CONFIG, &opts.topic)
                .map_err(SubCommandException::from_admin)?;
            let _ = write!(out, "delete orderConf success. topic=[{}]", opts.topic);
            return Ok(());
        }
        let _ = writeln!(out, "{}", command_help(self));
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// updateTopicPerm
// ---------------------------------------------------------------------------

/// Java: `command/topic/UpdateTopicPermSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct UpdateTopicPermOptions {
    /// Java: `-b brokerAddr`（可选）。
    pub broker_addr: Option<String>,
    /// Java: `-c clusterName`（可选）。
    pub cluster_name: Option<String>,
    /// Java: `-t topic`（required true；`hasOption` 缺席打 `topic parameter value must be need.`）。
    pub topic: Option<String>,
    /// Java: `-p perm`（required true；缺席打 `perm parameter value must be need.`）。
    pub perm: Option<i32>,
}

impl UpdateTopicPermOptions {
    /// Java: `-t/-p` 经 `hasOption` 判别（缺席非抛错而是提示行——逐字保留两条提示）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            broker_addr: args.get('b').map(|s| s.trim().to_string()),
            cluster_name: args.get('c').map(|s| s.trim().to_string()),
            topic: args.get('t').map(|s| s.trim().to_string()),
            perm: args
                .get('p')
                .map(|v| {
                    v.trim().parse::<i32>().map_err(|_| {
                        SubCommandException::new("updateTopicPerm: bad -p perm")
                    })
                })
                .transpose()?,
        })
    }
}

/// Java: `command/topic/UpdateTopicPermSubCommand.java`。
#[derive(Debug, Default)]
pub struct UpdateTopicPermSubCommand;

impl SubCommand for UpdateTopicPermSubCommand {
    fn command_name(&self) -> &'static str {
        "updateTopicPerm"
    }

    fn command_desc(&self) -> &'static str {
        "Update topic perm"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "create topic to which broker"),
            CmdOption::new('c', "clusterName", true, "create topic to which cluster"),
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('p', "perm", true, "set topic's permission(2|4|6), intro[2:W; 4:R; 6:RW]"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = UpdateTopicPermOptions::parse(args)?;
        // Java: `if (hasOption('t')) topic=...; else { print; return; }`（顺序 if 逐字）。
        let Some(topic) = opts.topic.clone() else {
            let _ = writeln!(out, "topic parameter value must be need.");
            return Ok(());
        };
        let route = admin
            .examine_topic_route_info(&topic)
            .map_err(SubCommandException::from_admin)?;
        // Java `assert queueDatas != null && size > 0`（包注：fail-closed）。
        let Some(first_qd) = route.queue_datas.first() else {
            return Err(SubCommandException::new("updateTopicPerm: empty route queue data"));
        };
        let mut cfg = crate::broker::client_manager::TopicConfig::new(&topic);
        cfg.write_queue_nums = first_qd.write_queue_nums;
        cfg.read_queue_nums = first_qd.read_queue_nums;
        cfg.topic_sys_flag = first_qd.topic_sys_flag;
        let Some(perm) = opts.perm else {
            let _ = writeln!(out, "perm parameter value must be need.");
            return Ok(());
        };
        cfg.perm = perm;
        if let Some(broker_addr) = &opts.broker_addr {
            // Java：扫 `brokerDatas` 找 `MASTER_ID` 条目值等于入参者（逐字）。
            let mut broker_name: Option<String> = None;
            for data in &route.broker_datas {
                if data.broker_addrs.is_empty() {
                    continue;
                }
                for (id, addr) in &data.broker_addrs {
                    if broker_addr == addr && MASTER_ID == *id {
                        broker_name = Some(data.broker_name.clone());
                        break;
                    }
                }
                if broker_name.is_some() {
                    break;
                }
            }
            if let Some(name) = broker_name {
                let mut old_perm = 0;
                for qd in &route.queue_datas {
                    if name == qd.broker_name {
                        old_perm = qd.perm;
                        if perm == old_perm {
                            let _ = writeln!(out, "new perm equals to the old one!");
                            return Ok(());
                        }
                        break;
                    }
                }
                admin
                    .create_and_update_topic_config(broker_addr, &cfg)
                    .map_err(SubCommandException::from_admin)?;
                let _ = writeln!(out, "update topic perm from {} to {} in {} success.", old_perm, perm, broker_addr);
                let _ = writeln!(out, "{}.", format_topic_config(&cfg));
                return Ok(());
            }
            // Java 原文 typo `broker not exit`——逐字保留。
            let _ = writeln!(out, "updateTopicPerm error broker not exit or broker is not master!.");
            return Ok(());
        }
        if let Some(cluster) = &opts.cluster_name {
            let masters = fetch_master_addr_by_cluster_name(admin, cluster, out)
                .map_err(SubCommandException::from_admin)?;
            for addr in &masters {
                admin
                    .create_and_update_topic_config(addr, &cfg)
                    .map_err(SubCommandException::from_admin)?;
                let _ = writeln!(
                    out,
                    "update topic perm from {} to {} in {} success.",
                    first_qd.perm, perm, addr
                );
            }
            return Ok(());
        }
        let _ = writeln!(out, "{}", command_help(self));
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// updateTopic
// ---------------------------------------------------------------------------

/// Java: `command/topic/UpdateTopicSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct UpdateTopicOptions {
    /// Java: `-b brokerAddr`（与 `-c` 二选一 OptionGroup）。
    pub broker_addr: Option<String>,
    /// Java: `-c clusterName`。
    pub cluster_name: Option<String>,
    /// Java: `-t topic`（必填）。
    pub topic: String,
    /// Java: `-r readQueueNums`（缺省 8）。
    pub read_queue_nums: i32,
    /// Java: `-w writeQueueNums`（缺省 8）。
    pub write_queue_nums: i32,
    /// Java: `-p perm`（缺席保 TopicConfig 默认 `PERM_READ|PERM_WRITE`）。
    pub perm: Option<i32>,
    /// Java: `-o order`（`parseBoolean`，缺席 false）。
    pub order: bool,
    /// Java: `-u unit`（`parseBoolean`）。
    pub unit: bool,
    /// Java: `-s hasUnitSub`（`parseBoolean`；`buildSysFlag(unit, centerSync)` 次参）。
    pub has_unit_sub: bool,
}

impl UpdateTopicOptions {
    /// Java: 读写队列数缺省 8（`setReadQueueNums(8)/setWriteQueueNums(8)` 先行）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        let num = |s: char, what: &str, dflt: i32| {
            args.get(s)
                .map(|v| {
                    v.trim().parse::<i32>().map_err(|_| {
                        SubCommandException::new(format!("updateTopic: bad -{} {}", s, what))
                    })
                })
                .transpose()
                .map(|o| o.unwrap_or(dflt))
        };
        let flag = |s: char| args.get(s).map(|v| v.trim().eq_ignore_ascii_case("true")).unwrap_or(false);
        Ok(Self {
            broker_addr: args.get('b').map(|s| s.trim().to_string()),
            cluster_name: args.get('c').map(|s| s.trim().to_string()),
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("updateTopic", 't'))?,
            read_queue_nums: num('r', "readQueueNums", 8)?,
            write_queue_nums: num('w', "writeQueueNums", 8)?,
            perm: args
                .get('p')
                .map(|v| {
                    v.trim().parse::<i32>().map_err(|_| {
                        SubCommandException::new("updateTopic: bad -p perm")
                    })
                })
                .transpose()?,
            order: flag('o'),
            unit: flag('u'),
            has_unit_sub: flag('s'),
        })
    }

    /// Java `execute` 的 TopicConfig 组装段（`UpdateTopicSubCommand.java:104-128`）。
    pub fn build_topic_config(&self) -> crate::broker::client_manager::TopicConfig {
        let mut cfg = crate::broker::client_manager::TopicConfig::new(&self.topic);
        cfg.read_queue_nums = self.read_queue_nums;
        cfg.write_queue_nums = self.write_queue_nums;
        if let Some(p) = self.perm {
            cfg.perm = p;
        }
        cfg.topic_sys_flag = build_topic_sys_flag(self.unit, self.has_unit_sub);
        cfg.order = self.order;
        cfg
    }
}

/// Java: `command/topic/UpdateTopicSubCommand.java`。
#[derive(Debug, Default)]
pub struct UpdateTopicSubCommand;

impl SubCommand for UpdateTopicSubCommand {
    fn command_name(&self) -> &'static str {
        "updateTopic"
    }

    fn command_desc(&self) -> &'static str {
        "Update or create topic"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('b', "brokerAddr", true, "create topic to which broker"),
            CmdOption::new('c', "clusterName", true, "create topic to which cluster"),
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('r', "readQueueNums", true, "set read queue nums"),
            CmdOption::new('w', "writeQueueNums", true, "set write queue nums"),
            CmdOption::new('p', "perm", true, "set topic's permission(2|4|6), intro[2:W 4:R; 6:RW]"),
            CmdOption::new('o', "order", true, "set topic's order(true|false)"),
            CmdOption::new('u', "unit", true, "is unit topic (true|false)"),
            CmdOption::new('s', "hasUnitSub", true, "has unit sub (true|false)"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = UpdateTopicOptions::parse(args)?;
        let cfg = opts.build_topic_config();
        if let Some(addr) = &opts.broker_addr {
            admin
                .create_and_update_topic_config(addr, &cfg)
                .map_err(SubCommandException::from_admin)?;
            if opts.order {
                // Java: `brokerName:writeQueueNums` + `createOrUpdateOrderConf(topic, conf, false)`。
                let broker_name = fetch_broker_name_by_addr(admin, addr)
                    .map_err(SubCommandException::from_admin)?;
                let order_conf = format!("{}:{}", broker_name, cfg.write_queue_nums);
                admin
                    .create_or_update_order_conf(&cfg.topic_name, &order_conf, false)
                    .map_err(SubCommandException::from_admin)?;
                let _ = write!(
                    out,
                    "set broker orderConf. isOrder={}, orderConf=[{}]",
                    opts.order, order_conf
                );
            }
            let _ = writeln!(out, "create topic to {} success.", addr);
            let _ = writeln!(out, "{}", format_topic_config(&cfg));
            return Ok(());
        }
        if let Some(cluster) = &opts.cluster_name {
            let masters = fetch_master_addr_by_cluster_name(admin, cluster, out)
                .map_err(SubCommandException::from_admin)?;
            // Java BTreeSet？`HashSet` 遍历无序；此处排序输出（确定性偏差——已注）。
            let mut addrs: Vec<&String> = masters.iter().collect();
            addrs.sort();
            for addr in &addrs {
                admin
                    .create_and_update_topic_config(addr, &cfg)
                    .map_err(SubCommandException::from_admin)?;
                let _ = writeln!(out, "create topic to {} success.", addr);
            }
            if opts.order {
                let names = fetch_broker_name_by_cluster_name(admin, cluster)
                    .map_err(SubCommandException::from_admin)?;
                let mut sorted: Vec<&String> = names.iter().collect();
                sorted.sort();
                let conf = sorted
                    .iter()
                    .map(|s| format!("{}:{}", s, cfg.write_queue_nums))
                    .collect::<Vec<_>>()
                    .join(";");
                admin
                    .create_or_update_order_conf(&cfg.topic_name, &conf, true)
                    .map_err(SubCommandException::from_admin)?;
                let _ = write!(out, "set cluster orderConf. isOrder={}, orderConf=[{}]", opts.order, conf);
            }
            let _ = writeln!(out, "{}", format_topic_config(&cfg));
            return Ok(());
        }
        let _ = writeln!(out, "{}", command_help(self));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::namesrv::route::{BrokerData, QueueData};
    use crate::tools::admin::DefaultMQAdminExt;
    use crate::tools::command::default_registry;
    use std::collections::BTreeSet;

    // 注册：10 项中 9 命令（RebalanceResult 为 bean 无命令）。
    #[test]
    fn topic_commands_registered() {
        let r = default_registry();
        for n in [
            "allocateMQ",
            "deleteTopic",
            "topicClusterList",
            "topicList",
            "topicRoute",
            "topicStatus",
            "updateOrderConf",
            "updateTopicPerm",
            "updateTopic",
        ] {
            assert!(r.create(n).is_some(), "{}", n);
        }
        assert_eq!(r.create("updatetopic").unwrap().command_name(), "updateTopic");
    }

    // buildSysFlag 位（TopicSysFlag.java:21-37）。
    #[test]
    fn topic_sys_flag_bits() {
        assert_eq!(build_topic_sys_flag(false, false), 0);
        assert_eq!(build_topic_sys_flag(true, false), 1);
        assert_eq!(build_topic_sys_flag(false, true), 2);
        assert_eq!(build_topic_sys_flag(true, true), 3);
    }

    // orderConf 命名空间常量（NamesrvUtil.java:21）。
    #[test]
    fn order_ns_const() {
        assert_eq!(NAMESPACE_ORDER_TOPIC_CONFIG, "ORDER_TOPIC_CONFIG");
    }

    // TopicConfig toString 逐字（TopicConfig.java:175-180；perm 6 → "RW-"）。
    #[test]
    fn topic_config_to_string() {
        let mut cfg = crate::broker::client_manager::TopicConfig::new("T");
        cfg.read_queue_nums = 8;
        cfg.write_queue_nums = 8;
        cfg.perm = 6;
        let s = format_topic_config(&cfg);
        assert!(s.starts_with("TopicConfig [topicName=T, readQueueNums=8, writeQueueNums=8, perm=RW-"));
        assert!(s.ends_with("order=false]"));
    }

    // timeMillisToHumanString2（UtilAll.java:174-185；1970-01-01T00:00:00.000Z → "1970-01-01 00:00:00,000"）。
    #[test]
    fn human_time_shape() {
        assert_eq!(time_millis_to_human_string2(0), "");
        assert_eq!(time_millis_to_human_string2(1_000), "1970-01-01 00:00:01,000");
        assert_eq!(time_millis_to_human_string2(86_400_000 + 3_661_001), "1970-01-02 01:01:01,001");
    }

    // topicRouteData2TopicSubscribeInfo：可读×readQueueNums（MQClientInstance.java:209-221）。
    #[test]
    fn route_to_mqs_readable_only() {
        let route = TopicRouteData {
            queue_datas: vec![
                QueueData { queue_id: 0, broker_name: "b".into(), read_queue_nums: 2, write_queue_nums: 4, perm: 6, topic_sys_flag: 0 },
                QueueData { queue_id: 0, broker_name: "w".into(), read_queue_nums: 3, write_queue_nums: 3, perm: 2, topic_sys_flag: 0 },
            ],
            broker_datas: vec![],
            order_topic_conf: None,
            filter_server_table: HashMap::new(),
        };
        let mqs = topic_route_data_to_mqs("T", &route);
        assert_eq!(mqs.len(), 2);
        assert!(mqs.iter().all(|m| m.broker_name == "b"));
    }

    // updateTopic 缺省 8/8 + sysFlag 组装（UpdateTopicSubCommand.java:104-128）。
    #[test]
    fn update_topic_defaults() {
        let spec = UpdateTopicSubCommand.options();
        let a = CliArgs::parse(&["-t".to_string(), "T".to_string()], &spec);
        let o = UpdateTopicOptions::parse(&a).unwrap();
        assert_eq!((o.read_queue_nums, o.write_queue_nums), (8, 8));
        assert!(!o.order && !o.unit && !o.has_unit_sub);
        let cfg = o.build_topic_config();
        assert_eq!((cfg.read_queue_nums, cfg.topic_sys_flag), (8, 0));
    }

    // updateTopic 端到端（内存 admin 建档 + orderConf 落 kv）。
    #[test]
    fn update_topic_e2e() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        admin.inner.cluster_info.lock().unwrap().cluster_addr_table
            .insert("C".to_string(), ["b".to_string()].into_iter().collect::<BTreeSet<_>>());
        admin.inner.cluster_info.lock().unwrap().broker_addr_table.insert(
            "b".to_string(),
            BrokerData { cluster: "C".to_string(), broker_name: "b".to_string(), broker_addrs: [(0i64, "10_0_0_1".to_string())].into_iter().collect() },
        );
        let cmd = UpdateTopicSubCommand;
        let a = CliArgs::parse(
            &[
                "-c".to_string(), "C".to_string(),
                "-t".to_string(), "T".to_string(),
                "-o".to_string(), "true".to_string(),
            ],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("create topic to 10_0_0_1 success."));
        assert!(text.contains("set cluster orderConf. isOrder=true, orderConf=[b:8]"));
        assert!(text.contains("TopicConfig [topicName=T"));
    }

    // updateOrderConf 三分支（UpdateOrderConfCommand.java get/put/delete + help）。
    #[test]
    fn order_conf_branches() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = UpdateOrderConfCommand;
        let put = CliArgs::parse(
            &["-t".to_string(), "T".to_string(), "-m".to_string(), "put".to_string(), "-v".to_string(), "b:8".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&put, &admin, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().contains("update orderConf success. topic=[T], orderConf=[b:8]"));
        let bad = CliArgs::parse(
            &["-t".to_string(), "T".to_string(), "-m".to_string(), "put".to_string()],
            &cmd.options(),
        );
        assert!(cmd.execute(&bad, &admin, &mut Vec::new()).is_err());
        let bogus = CliArgs::parse(
            &["-t".to_string(), "T".to_string(), "-m".to_string(), "bogus".to_string()],
            &cmd.options(),
        );
        let mut help = Vec::new();
        cmd.execute(&bogus, &admin, &mut help).unwrap();
        assert!(String::from_utf8(help).unwrap().contains("updateOrderConf"));
    }

    // topicStatus 表头 + 零行（内存 admin 空 stats 表；TopicStatusSubCommand.java 表头逐字）。
    #[test]
    fn topic_status_header() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = TopicStatusSubCommand;
        let a = CliArgs::parse(&["-t".to_string(), "T".to_string()], &cmd.options());
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("#Broker Name"));
        assert!(text.contains("#Last Updated"));
    }

    // RebalanceResult JSON 紧凑形态（RemotingSerializable.toJson(rr, false) 同形）。
    #[test]
    fn rebalance_result_json() {
        let mut rr = RebalanceResult::default();
        rr.set_result([("1.2.3.4".to_string(), vec![MessageQueue { topic: "T".to_string(), broker_name: "b".to_string(), queue_id: 0 }])].into_iter().collect());
        assert_eq!(
            rr.to_json(),
            "{\"result\":{\"1.2.3.4\":[{\"brokerName\":\"b\",\"queueId\":0,\"topic\":\"T\"}]}}"
        );
        assert_eq!(rr.get_result().len(), 1);
    }

    // findTopicBelongToWhichCluster：无路由 → Err（fail-closed；Java 抛 RemotingException）。
    #[test]
    fn find_cluster_no_route_err() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let info = admin.examine_broker_cluster_info().unwrap();
        assert!(find_topic_belong_to_which_cluster(&admin, "T", &info).is_err());
    }

    // deleteTopic 缺 -c → help 文本 Ok（DeleteTopicSubCommand.java:80-87）。
    #[test]
    fn delete_topic_help_branch() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = DeleteTopicSubCommand;
        let a = CliArgs::parse(&["-t".to_string(), "T".to_string()], &cmd.options());
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().contains("deleteTopic"));
    }

    // updateTopicPerm 缺 -t/-p 提示行逐字。
    #[test]
    fn update_perm_missing_hints() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = UpdateTopicPermSubCommand;
        let no_t = CliArgs::parse(&["-p".to_string(), "6".to_string()], &cmd.options());
        let mut out = Vec::new();
        cmd.execute(&no_t, &admin, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().contains("topic parameter value must be need."));
        // TopicValidator.RMQ_SYS_OFFSET_MOVED_EVENT（`TopicValidator.java`）字面派生链。
        assert_eq!(
            crate::common::topic_validator::RMQ_SYS_OFFSET_MOVED_EVENT,
            "OFFSET_MOVED_EVENT"
        );
    }
}
