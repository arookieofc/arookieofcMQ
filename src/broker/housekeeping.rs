//! broker 客户端通道 housekeeping —— 1:1 对齐
//! `org.apache.rocketmq.broker.client.ClientHousekeepingService`（tag 42df791 全文）。
//!
//! | Rust 项 | Java 源（行号为 tag 内文件行） |
//! |---------|-------------------------------|
//! | [`ClientHousekeepingService`] | `ClientHousekeepingService.java:30-90` |
//! | [`CLIENT_HOUSEKEEPING_INTERVAL_MILLIS`] | 同上 `:43-52`（`scheduleAtFixedRate` 10s 初延/10s 周期） |
//! | [`HousekeepingReport`] | `scanExceptionChannel`（:55-59）三管理器扫描结果汇总 |
//!
//! 调用点对齐（Java 行号）：
//! - `start/scanExceptionChannel`（:41-59）→ [`ClientHousekeepingService::scan_exception_channels`]
//!  （producer/consumer/filter-server 三路扫描；无 executor，调用方按
//!   [`CLIENT_HOUSEKEEPING_INTERVAL_MILLIS`] 周期驱动，见 C5 调用方驱动先例）。
//! - `onChannelConnect` 空实现（:66-68）→ trait 默认方法（[`crate::remoting::net::ChannelEventListener`] 提供空默认）。
//! - `onChannelClose/onChannelException/onChannelIdle`（:70-89）→ 同名三方法，
//!   producer + consumer `doChannelCloseEvent`，filter-server channel-less 无通道键
//!   （见偏差），由周期扫描覆盖过期摘除。
//!
//! DEVIATIONS（std-only）：
//! - Java 持 `BrokerController` 取三管理器；此处构造器直接注入
//!   `Arc<ProducerManager>` + `Arc<ConsumerManager>` + `Arc<FilterServerManager>`
//!  （与 namesrv `BrokerHousekeepingService::new(mgr)` 注入先例同形）。
//! - Java `onChannelXxx(remoteAddr, channel)` 以 Netty Channel 定位；此处以
//!   `remote_addr` 字符串匹配（`do_channel_close_event(channel_addr)` 同形），
//!   `channel_id` 记名仅透传（两管理器均按地址反查）。
//! - Java filter-server 三回调走 `doChannelCloseEvent(channel)`；Rust
//!   `FilterServerManager` 表键为 addr 字符串、无通道回调入口，通道事件时无动作，
//!   过期摘除由 `scan_exception_channels` 经 `scan_not_active` 覆盖（行为收敛）。

use std::sync::Arc;

use super::client_manager::{ConsumerManager, ProducerManager};
use super::controller::FilterServerManager;
use crate::remoting::net::ChannelEventListener;

/// Java: `ClientHousekeepingService.java:43-52` —— `scheduleAtFixedRate(scan, 10s, 10s)`。
/// 调用方驱动周期（无 executor，见模块注记）。
pub const CLIENT_HOUSEKEEPING_INTERVAL_MILLIS: u64 = 10_000;

/// Java: `scanExceptionChannel`（:55-59）三路扫描结果汇总
/// （`producerManager.scanNotActiveChannel` /
/// `consumerManager.scanNotActiveChannel` / `filterServerManager.scanNotActiveChannel`）。
#[derive(Debug, Default)]
pub struct HousekeepingReport {
    /// producer 侧摘除（Java 侧记 warn 日志；此处供调用方记日志）。
    pub producer_removed: Vec<(String, String)>,
    /// consumer 侧摘除 `(group, clientId)`。
    pub consumer_removed: Vec<(String, String)>,
    /// filter-server 侧摘除地址。
    pub filter_server_removed: Vec<String>,
}

/// Java: `org.apache.rocketmq.broker.client.ClientHousekeepingService`
/// （`implements ChannelEventListener`，构造器注入 `BrokerController`）。
pub struct ClientHousekeepingService {
    producer_manager: Arc<ProducerManager>,
    consumer_manager: Arc<ConsumerManager>,
    filter_server_manager: Arc<FilterServerManager>,
}

impl ClientHousekeepingService {
    /// 构造（Java: `ClientHousekeepingService(brokerController)` :30-32 ——
    /// 此处直接注入三管理器，见模块偏差注记）。
    pub fn new(
        producer_manager: Arc<ProducerManager>,
        consumer_manager: Arc<ConsumerManager>,
        filter_server_manager: Arc<FilterServerManager>,
    ) -> Self {
        Self {
            producer_manager,
            consumer_manager,
            filter_server_manager,
        }
    }

    /// Java: `scanExceptionChannel()`（:55-59）——三管理器各扫一遍。
    /// 调用方按 [`CLIENT_HOUSEKEEPING_INTERVAL_MILLIS`] 周期调用（`start()` 定时器替代）。
    pub fn scan_exception_channels(&self) -> HousekeepingReport {
        HousekeepingReport {
            producer_removed: self.producer_manager.scan_not_active_channel(),
            consumer_removed: self.consumer_manager.scan_not_active_channel(),
            filter_server_removed: self.filter_server_manager.scan_not_active(),
        }
    }

    /// 三回调公共后端（Java :71-89 三方法体相同：producer + consumer +
    /// filter-server 各 `doChannelCloseEvent`）。
    fn on_channel_gone(&self, remote_addr: &str) {
        self.producer_manager.do_channel_close_event(remote_addr);
        self.consumer_manager.do_channel_close_event(remote_addr);
        // filter-server：channel-less 无通道回调入口，见模块偏差注记。
    }
}

impl ChannelEventListener for ClientHousekeepingService {
    /// Java: `onChannelConnect`（:66-68）空实现 → trait 空默认（此处显式空写明对齐）。
    fn on_channel_connect(&self, _remote_addr: &str, _channel_id: u64) {}

    /// Java: `onChannelClose`（:71-76）。
    fn on_channel_close(&self, remote_addr: &str, _channel_id: u64) {
        self.on_channel_gone(remote_addr);
    }

    /// Java: `onChannelException`（:78-83，与 close 同体）。
    fn on_channel_exception(&self, remote_addr: &str, _channel_id: u64) {
        self.on_channel_gone(remote_addr);
    }

    /// Java: `onChannelIdle`（:85-90，与 close 同体）。
    fn on_channel_idle(&self, remote_addr: &str, _channel_id: u64) {
        self.on_channel_gone(remote_addr);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service() -> ClientHousekeepingService {
        ClientHousekeepingService::new(
            Arc::new(ProducerManager::new()),
            Arc::new(ConsumerManager::new()),
            Arc::new(FilterServerManager::new()),
        )
    }

    // Java :55-59：空表扫描返回空汇总（周期驱动入口冒烟）。
    #[test]
    fn scan_empty_managers_reports_empty() {
        let svc = service();
        let report = svc.scan_exception_channels();
        assert!(report.producer_removed.is_empty());
        assert!(report.consumer_removed.is_empty());
        assert!(report.filter_server_removed.is_empty());
    }

    // Java :66-90：四回调空管理器下无 panic；connect 为显式空实现。
    #[test]
    fn channel_callbacks_noop_on_empty() {
        let svc = service();
        svc.on_channel_connect("127.0.0.1:1", 1);
        svc.on_channel_close("127.0.0.1:1", 1);
        svc.on_channel_exception("127.0.0.1:1", 1);
        svc.on_channel_idle("127.0.0.1:1", 1);
        let report = svc.scan_exception_channels();
        assert!(report.consumer_removed.is_empty());
    }
}
