#![forbid(unsafe_code)]

//! 基础收发演示 —— 对齐 `org.apache.rocketmq.example.simple`
//! （`rocketmq-all-4.9.2`；本组只收录核心收发 6 类，其余留给归属分组，
//! 见 `super::super` 范围注记）。
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `Producer` | `producer::run` | `Producer.java:26`（`main`） |
//! | `PushConsumer` | `push_consumer::run` | `PushConsumer.java:30`（`main`）、`:39`（`consumeMessage`） |
//! | `PullConsumer` | `pull_consumer::{run, consume_from_offset}` | `PullConsumer.java:38`（`main`）、`:120`（`consumeFromOffset`）、`:138`（`incPullTPS`，已省略） |
//! | `LitePullConsumerAssign` | `lite_pull_consumer_assign::run` | `LitePullConsumerAssign.java:30`（`main`） |
//! | `LitePullConsumerSubscribe` | `lite_pull_consumer_subscribe::run` | `LitePullConsumerSubscribe.java:28`（`main`） |
//! | `AsyncProducer` | `async_producer::run` | `AsyncProducer.java:30`（`main`）、`:48/:54`（`onSuccess/onException`） |
//!
//! 余部（simple-rest，本组其余 6 类）：
//!
//! | Java 类 | Rust 项 | Java 行 |
//! |---------|---------|---------|
//! | `AclClient` | `simple_acl_client::{run, run_producer, run_push, run_pull, acl_rpc_hook}` | `AclClient.java:52`（`main`）、`:58`（`producer`）、`:81`（`pushConsumer`）、`:102`（`pullConsumer`）、`:165`（`getAclRPCHook`） |
//! | `CachedQueue` | `simple_cached_queue::CachedQueue` | `CachedQueue.java:26`（`getMsgCachedTable`） |
//! | `PullConsumerTest` | `simple_pull_consumer_test::run` | `PullConsumerTest.java:25`（`main`） |
//! | `PullScheduleService` | `simple_pull_schedule_service::run` | `PullScheduleService.java:31`（`main`）、`:38`（`doPullTask`） |
//! | `RandomAsyncCommit` | `simple_random_async_commit::RandomAsyncCommit` | `RandomAsyncCommit.java:29`（`putMessages`）、`:40`（`removeMessage`）、`:47`（`commitableOffset`） |
//! | `TestProducer` | `simple_test_producer::run` | `TestProducer.java:28`（`main`） |

pub mod async_producer;
pub mod lite_pull_consumer_assign;
pub mod lite_pull_consumer_subscribe;
pub mod producer;
pub mod pull_consumer;
pub mod push_consumer;
pub mod simple_acl_client;
pub mod simple_cached_queue;
pub mod simple_pull_consumer_test;
pub mod simple_pull_schedule_service;
pub mod simple_random_async_commit;
pub mod simple_test_producer;
