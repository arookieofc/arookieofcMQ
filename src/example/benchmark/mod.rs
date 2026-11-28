#![forbid(unsafe_code)]

//! 压测演示 —— 对齐 `org.apache.rocketmq.example.benchmark`
//! （`rocketmq-all-4.9.2`）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `AclClient` | `benchmark_acl_client::{acl_rpc_hook, run}` | `AclClient.java:29`（`getAclRPCHook`） |
//! | `BatchProducer` | `benchmark_batch_producer::{run, build_batch_messages, BatchStats}` | `BatchProducer.java:55`（`main`）、`:168`（`buildCommandlineOptions`）、`:240`（`buildBathMessage`）、`:249`（`setKeys`）、`:259`（`setTags`）、`:270`（`setProperties`）、`:294`（`initInstance`） |
//! | `Consumer` | `benchmark_consumer::{run, ConsumerStats}` | `Consumer.java:51`（`main`）、`:185`（`buildCommandlineOptions`）、`:224`（`compareAndSetMax`） |
//! | `Producer` | `benchmark_producer::{run, build_message, ProducerStats}` | `Producer.java:52`（`main`）、`:251`（`buildCommandlineOptions`）、`:295`（`buildMessage`）、`:299`（`doPrintStats`） |
//! | `TransactionProducer` | `benchmark_transaction_producer::{run, TxListener, TxStats, TxSendConfig}` | `TransactionProducer.java:62`（`main`）、`:190`（`buildMessage`）、`:230`（`buildCommandlineOptions`）、`:297`（`executeLocalTransaction`）、`:316`（`checkLocalTransaction`） |

pub mod benchmark_acl_client;
pub mod benchmark_batch_producer;
pub mod benchmark_consumer;
pub mod benchmark_producer;
pub mod benchmark_transaction_producer;
