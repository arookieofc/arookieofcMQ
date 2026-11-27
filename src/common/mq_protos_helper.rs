//! MQ 原型辅助 —— 1:1 对齐 `org.apache.rocketmq.common.protocol.MQProtosHelper`
//!（`common/src/main/java/org/apache/rocketmq/common/protocol/MQProtosHelper.java`
//! 全文，tag 42df791：`registerBrokerToNameServer(nsaddr, brokerAddr, timeoutMillis)`）。
//!
//! 调用点对齐：`RegisterBrokerRequestHeader#setBrokerAddr`（仅置 `brokerAddr`）+
//! `RemotingCommand.createRequestCommand(REQUEST_CODE.REGISTER_BROKER, header)` +
//! `RemotingHelper.invokeSync(nsaddr, request, timeoutMillis)`，
//! `response != null && code == SUCCESS` 即 true，异常记 log 返 false。
//!
//! DEVIATIONS: `invokeSync` 由 `remoting::net::cached_invoke_sync_timeout`
//! 承担（常驻通道 + 写超时；Java 按次建连——行为等价，见该函数注记）；
//! 异常分支返 false（Java `log.error("Failed to register broker", e)` 对应 `eprintln!`）。

use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::remoting::net::cached_invoke_sync_timeout;

/// Java: `MQProtosHelper#registerBrokerToNameServer(nsaddr, brokerAddr, timeoutMillis)`
/// —— 仅带 `brokerAddr` 的 REGISTER_BROKER 请求（`RegisterBrokerRequestHeader` 单字段），
/// SUCCESS 即 true，异常 false。
pub fn register_broker_to_name_server(
    ns_addr: &str,
    broker_addr: &str,
    timeout_millis: u64,
) -> bool {
    let mut request = RemotingCommand::create_request(RequestCode::RegisterBroker);
    request.set_ext_field("brokerAddr", broker_addr);
    match cached_invoke_sync_timeout(ns_addr, request, timeout_millis) {
        Ok(response) => response.code == ResponseCode::Success as i32,
        Err(e) => {
            eprintln!("Failed to register broker: {}", e);
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Java MQProtosHelper：无 namesrv 可连 → false（不抛）。
    #[test]
    fn register_to_dead_namesrv_returns_false() {
        // 保留端口（connect 被拒/超时），超时设小保证单测快。
        assert!(!register_broker_to_name_server(
            "127.0.0.1:1",
            "127.0.0.1:10911",
            300
        ));
    }
}
