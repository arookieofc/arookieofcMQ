//! 通道工具 —— 1:1 对齐 `org.apache.rocketmq.common.utils.ChannelUtil`
//!（`common/src/main/java/org/apache/rocketmq/common/utils/ChannelUtil.java`
//! 全文，tag 42df791：`getRemoteIp(Channel)`）。
//!
//! DEVIATIONS: Java 取 `((InetSocketAddress) channel.remoteAddress())` 的
//! `InetAddress.getHostAddress()`（空地址返 `""`，取不到 IP 时回退 hostname）；
//! channel-less 此处以 `SocketAddr` 入参：`ip()` 即 host address，
//! 空/不可用分支（Java `remoteAddress() == null → ""`）由调用方以 `Option` 表达。

use std::net::SocketAddr;

/// Java: `ChannelUtil#getRemoteIp(Channel)` —— 非空取 host address。
/// `addr: Option<SocketAddr>` 为 `None`（Java `remoteAddress() == null`）时返 `""`。
pub fn get_remote_ip(addr: Option<SocketAddr>) -> String {
    match addr {
        None => String::new(),
        Some(socket) => socket.ip().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    // Java ChannelUtil：空地址返 ""；否则 host address。
    #[test]
    fn remote_ip_branches() {
        assert_eq!(get_remote_ip(None), "");
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 10911);
        assert_eq!(get_remote_ip(Some(addr)), "10.0.0.1");
    }
}
