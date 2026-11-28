//! Java: `acl/plain/RemoteAddressStrategy.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-22 行）。

use super::plain_access_resource::PlainAccessResource;

/// Java: `RemoteAddressStrategy`（`RemoteAddressStrategy.java:20-22`）。
pub trait RemoteAddressStrategy: Send + Sync {
    /// Java: `match(PlainAccessResource plainAccessResource)`。
    fn is_match(&self, resource: &PlainAccessResource) -> bool;
}
