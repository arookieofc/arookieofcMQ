//! queue 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.queue`（tag 42df791，1 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `QueryConsumeQueueCommand` | `command/queue/QueryConsumeQueueCommand.java` | `queryCq` / `Query cq command.` |
//!
//! OUR DEVIATIONS（本包）：
//! - Java `execute` 不抛受检异常（`catch (Exception e) { e.printStackTrace(); }`，
//!   `finally shutdown`）；此处错误写 sink 行后仍回 `Ok`（调用方 `start/shutdown`
//!   生命周期由传入的 `admin` 管理——门面偏差，见 `admin.rs` 包注）。
//! - `broker == ""` 的 `==` 引用比较恒假（CLI 字符串永非 `""` 字面）；此处按
//!   `is_empty()` 建模（可达语义等价——已注）。
//! - 首 broker 取址：`getBrokerDatas().get(0).getBrokerAddrs().get(0L)`
//!  （`0L == MixAll.MASTER_ID`）；缺席回错行（Java 将 null 传入后续调用——
//!   此处提前收敛为错误行，已注）。

use super::{missing_option, CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::tools::admin::MQAdminExt;
use std::io::Write;

/// Java: `command/queue/QueryConsumeQueueCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct QueryConsumeQueueOptions {
    /// Java: `-t topic("topic name")`（必填）。
    pub topic: String,
    /// Java: `-q queue("queue num, ie. 1")`（必填，int）。
    pub queue_id: i32,
    /// Java: `-i index("start queue index.")`（必填，long）。
    pub index: i64,
    /// Java: `-c count("how many.")`（可选，缺省 `"10"`）。
    pub count: i32,
    /// Java: `-b broker("broker addr.")`（可选）。
    pub broker: Option<String>,
    /// Java: `-g consumer("consumer group.")`（可选）。
    pub consumer_group: Option<String>,
}

impl QueryConsumeQueueOptions {
    /// Java: `-t/-q/-i` 必填数值解析；`-c` 经 `getOptionValue('c', "10")`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        let req = |s: char| {
            args.get(s)
                .map(|v| v.trim().to_string())
                .ok_or_else(|| missing_option("queryCq", s))
        };
        Ok(Self {
            topic: req('t')?,
            queue_id: req('q')?.parse::<i32>().map_err(|_| {
                SubCommandException::new("queryCq: bad -q queue")
            })?,
            index: req('i')?.parse::<i64>().map_err(|_| {
                SubCommandException::new("queryCq: bad -i index")
            })?,
            count: args
                .get('c')
                .map(|v| {
                    v.trim().parse::<i32>().map_err(|_| {
                        SubCommandException::new("queryCq: bad -c count")
                    })
                })
                .transpose()?
                .unwrap_or(10),
            broker: args
                .get('b')
                .map(|v| v.trim().to_string())
                .filter(|s| !s.is_empty()),
            consumer_group: args.get('g').map(|v| v.trim().to_string()),
        })
    }
}

/// Java: `command/queue/QueryConsumeQueueCommand.java`。
#[derive(Debug, Default)]
pub struct QueryConsumeQueueCommand;

impl SubCommand for QueryConsumeQueueCommand {
    fn command_name(&self) -> &'static str {
        "queryCq"
    }

    fn command_desc(&self) -> &'static str {
        "Query cq command."
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('q', "queue", true, "queue num, ie. 1"),
            CmdOption::new('i', "index", true, "start queue index."),
            CmdOption::new('c', "count", true, "how many."),
            CmdOption::new('b', "broker", true, "broker addr."),
            CmdOption::new('g', "consumer", true, "consumer group."),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        // Java main/execute 共享体（含 `main` 自测 argv 形态——包注）。
        let opts = match QueryConsumeQueueOptions::parse(args) {
            Ok(o) => o,
            Err(e) => {
                let _ = writeln!(out, "{}", e);
                return Ok(());
            }
        };
        // broker 缺席/空 → 路由首项 master（`QueueCommand.java:96-104`）。
        let broker = match opts.broker.clone() {
            Some(b) => b,
            None => {
                let route = match admin.examine_topic_route_info(&opts.topic) {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = writeln!(out, "{}", SubCommandException::from_admin(e));
                        return Ok(());
                    }
                };
                if route.broker_datas.is_empty() {
                    let _ = writeln!(out, "No topic route data!");
                    return Ok(());
                }
                match route.broker_datas[0].broker_addrs.get(&crate::common::mix_all::MASTER_ID) {
                    Some(a) => a.clone(),
                    None => {
                        let _ = writeln!(out, "No topic route data!");
                        return Ok(());
                    }
                }
            }
        };
        // Java `queryConsumeQueue(broker, topic, queueId, index, count, consumerGroup)`
        //（`consumerGroup` 可 null；此处缺席传 `""`——空串语义同义，已注）。
        let group = opts.consumer_group.clone().unwrap_or_default();
        match admin.query_consume_queue(&broker, &opts.topic, opts.queue_id, opts.index, opts.count, &group) {
            Ok(body) => {
                // Java `JSON.toJSONString(subscriptionData, true)` 美化；此处字段行
                //（fastjson 依赖缺席——export 包同例偏差）。
                if !body.message_ids.is_empty() {
                    let _ = writeln!(out, "Subscription data: ");
                    for id in &body.message_ids {
                        let _ = writeln!(out, "{}", id);
                    }
                    let _ = writeln!(out, "======================================");
                }
                let _ = writeln!(out, "Queue data: \nmax: {}, min: {}", body.max_offset, body.min_offset);
                let _ = writeln!(out, "======================================");
                let mut idx = opts.index;
                for id in &body.message_ids {
                    let _ = writeln!(out, "idx: {}\n{}\n======================================", idx, id);
                    idx += 1;
                }
            }
            Err(e) => {
                let _ = writeln!(out, "{}", SubCommandException::from_admin(e));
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

    // 注册名（initCommand 54 项之一）。
    #[test]
    fn query_cq_registered() {
        let r = default_registry();
        assert!(r.create("queryCq").is_some());
        assert!(r.create("QUERYCQ").is_some());
    }

    // -c 缺省 10（getOptionValue('c', "10")）；-t/-q/-i 必填。
    #[test]
    fn query_cq_defaults() {
        let spec = QueryConsumeQueueCommand.options();
        let a = CliArgs::parse(
            &[
                "-t".to_string(), "T".to_string(),
                "-q".to_string(), "1".to_string(),
                "-i".to_string(), "6447".to_string(),
            ],
            &spec,
        );
        let o = QueryConsumeQueueOptions::parse(&a).unwrap();
        assert_eq!((o.queue_id, o.index, o.count), (1, 6447, 10));
        assert!(o.broker.is_none());
        let bad = CliArgs::parse(&["-t".to_string(), "T".to_string()], &spec);
        assert!(QueryConsumeQueueOptions::parse(&bad).is_err());
    }

    // 无路由 → 内存 admin 回 Err，打印 admin 错误后 Ok
    //（Java `catch (Exception e) { e.printStackTrace(); }` 同义——`QueryConsumeQueueCommand.java` 尾部；
    // "No topic route data!" 仅路由回空时抛出，此处内存 admin 直接 Err）。
    #[test]
    fn query_cq_no_route_ok() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = QueryConsumeQueueCommand;
        let a = CliArgs::parse(
            &[
                "-t".to_string(), "T".to_string(),
                "-q".to_string(), "0".to_string(),
                "-i".to_string(), "0".to_string(),
            ],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().contains("no route info in memory admin"));
    }
}
