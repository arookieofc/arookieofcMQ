#![forbid(unsafe_code)]

//! 压测 ACL 凭证 —— 对齐 `org.apache.rocketmq.example.benchmark.AclClient`
//! （`rocketmq-all-4.9.2`，`AclClient.java:17-32`）。
//!
//! Java 要点：`ACL_ACCESS_KEY = "rocketmq2"`（:25）+
//! `ACL_SECRET_KEY = "12345678"`（:27）+ `getAclRPCHook()`
//! （:29-31，经 `AclClientRpcHook(SessionCredentials)` 装配）。
//! 本类专供压测三件套（`Producer` / `Consumer` / `TransactionProducer` /
//! `BatchProducer` 的 `aclEnable` 分支）复用。
//!
//! 偏差见 `super::super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - hook 只做身份装配（remoting 未落地，无远端签名校验对端）。

use std::sync::Arc;

use crate::acl::acl_client_rpc_hook::AclClientRpcHook;
use crate::acl::session_credentials::SessionCredentials;
use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError, SendStatus};
use crate::common::message::Message;

/// Java `ACL_ACCESS_KEY`（`benchmark/AclClient.java:25`）。
pub const ACL_ACCESS_KEY: &str = "rocketmq2";
/// Java `ACL_SECRET_KEY`（`benchmark/AclClient.java:27`，8 位；simple 组为 7 位）。
pub const ACL_SECRET_KEY: &str = "12345678";

/// Java `getAclRPCHook()`（`benchmark/AclClient.java:29-31`）。
pub fn acl_rpc_hook() -> AclClientRpcHook {
    AclClientRpcHook::new(SessionCredentials::new(ACL_ACCESS_KEY, ACL_SECRET_KEY))
}

/// 凭证装配 + 单条发送（压测三件套 `aclEnable` 分支的调用形状）。
pub fn run(broker: &Arc<InProcessBroker>, topic: &str) -> Result<SendStatus, SendError> {
    let _hook = acl_rpc_hook();
    let producer = DefaultMQProducer::new("benchmark_acl_demo", Arc::clone(broker));
    producer.start();
    let mut msg = Message::new(topic, None, None, b"acl-benchmark".to_vec());
    let result = producer.send(&mut msg)?;
    producer.shutdown();
    Ok(result.send_status)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn benchmark_acl_credentials_and_send() {
        let (broker, dir) = crate::example::test_broker("benchmark-acl", 4);
        assert_eq!(ACL_ACCESS_KEY, "rocketmq2");
        assert_eq!(ACL_SECRET_KEY, "12345678");
        // 凭证装配后单条可达（不断言耗时）。
        assert_eq!(
            run(&broker, "BenchmarkTest").expect("ACL 压测发送应成功"),
            SendStatus::SendOk
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
