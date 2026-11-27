//! connection 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.connection`（tag 42df791，2 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `ConsumerConnectionSubCommand` | `command/connection/ConsumerConnectionSubCommand.java` | `consumerConnection` / `Query consumer's socket connection, client version and subscription` |
//! | `ProducerConnectionSubCommand` | `command/connection/ProducerConnectionSubCommand.java` | `producerConnection` / `Query producer's socket connection and client version` |

use super::{missing_option, CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::tools::admin::MQAdminExt;
use std::io::Write;

// ---------------------------------------------------------------------------
// consumerConnection
// ---------------------------------------------------------------------------

/// Java: `command/connection/ConsumerConnectionSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ConsumerConnectionOptions {
    /// Java: `-g consumerGroup("consumer group name")`（必填）。
    pub consumer_group: String,
}

impl ConsumerConnectionOptions {
    /// Java: `getOptionValue('g').trim()`（缺失回 help；此处回错）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            consumer_group: args
                .get('g')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("consumerConnection", 'g'))?,
        })
    }
}

/// Java: `command/connection/ConsumerConnectionSubCommand.java`。
#[derive(Debug, Default)]
pub struct ConsumerConnectionSubCommand;

impl SubCommand for ConsumerConnectionSubCommand {
    fn command_name(&self) -> &'static str {
        "consumerConnection"
    }

    fn command_desc(&self) -> &'static str {
        "Query consumer's socket connection, client version and subscription"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![CmdOption::new('g', "consumerGroup", true, "consumer group name")]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ConsumerConnectionOptions::parse(args)?;
        let conn = admin
            .examine_consumer_connection_info(&opts.consumer_group)
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(
            out,
            "consumerGroup={} consumeType={} messageModel={}",
            opts.consumer_group, conn.consume_type, conn.message_model
        );
        let mut rows = conn.connection_set;
        rows.sort_by(|a, b| a.client_id.cmp(&b.client_id));
        for c in &rows {
            let _ = writeln!(out, "  {} {} version={}", c.client_id, c.client_addr, c.version);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// producerConnection
// ---------------------------------------------------------------------------

/// Java: `command/connection/ProducerConnectionSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ProducerConnectionOptions {
    /// Java: `-g producerGroup("producer group name")`（必填）。
    pub producer_group: String,
    /// Java: `-t topic("topic name")`（必填）。
    pub topic: String,
}

impl ProducerConnectionOptions {
    /// Java: `getOptionValue('g')/getOptionValue('t')` 双必填。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            producer_group: args
                .get('g')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("producerConnection", 'g'))?,
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("producerConnection", 't'))?,
        })
    }
}

/// Java: `command/connection/ProducerConnectionSubCommand.java`。
#[derive(Debug, Default)]
pub struct ProducerConnectionSubCommand;

impl SubCommand for ProducerConnectionSubCommand {
    fn command_name(&self) -> &'static str {
        "producerConnection"
    }

    fn command_desc(&self) -> &'static str {
        "Query producer's socket connection and client version"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('g', "producerGroup", true, "producer group name"),
            CmdOption::new('t', "topic", true, "topic name"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = ProducerConnectionOptions::parse(args)?;
        let conn = admin
            .examine_producer_connection_info(&opts.producer_group, &opts.topic)
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(out, "producerGroup={} topic={}", opts.producer_group, opts.topic);
        let mut rows = conn.connection_set;
        rows.sort_by(|a, b| a.client_id.cmp(&b.client_id));
        for c in &rows {
            let _ = writeln!(out, "  {} {} version={}", c.client_id, c.client_addr, c.version);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::admin::DefaultMQAdminExt;
    use crate::tools::command::default_registry;

    // 双必填校验。
    #[test]
    fn producer_connection_requires_both() {
        let spec = ProducerConnectionSubCommand.options();
        let mk = |v: &[&str]| {
            CliArgs::parse(&v.iter().map(|s| s.to_string()).collect::<Vec<_>>(), &spec)
        };
        assert!(ProducerConnectionOptions::parse(&mk(&["-g", "g"])).is_err());
        assert!(ProducerConnectionOptions::parse(&mk(&["-g", "g", "-t", "t"])).is_ok());
    }

    // 端到端（内存 admin 回空连接集，表头仍打印）。
    #[test]
    fn consumer_connection_header() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = ConsumerConnectionSubCommand;
        let a = CliArgs::parse(
            &["-g".to_string(), "g".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().contains("consumerGroup=g"));
    }

    // 注册名。
    #[test]
    fn connection_commands_registered() {
        let r = default_registry();
        assert!(r.create("consumerConnection").is_some());
        assert!(r.create("producerConnection").is_some());
    }
}
