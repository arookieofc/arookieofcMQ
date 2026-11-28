//! Java: `acl/common/AclConstants.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-60 行）。

/// Java: `CONFIG_GLOBAL_WHITE_ADDRS`（`AclConstants.java:22`）。
pub const CONFIG_GLOBAL_WHITE_ADDRS: &str = "globalWhiteRemoteAddresses";
/// Java: `CONFIG_ACCOUNTS`（24 行）。
pub const CONFIG_ACCOUNTS: &str = "accounts";
/// Java: `CONFIG_ACCESS_KEY`（26 行）。
pub const CONFIG_ACCESS_KEY: &str = "accessKey";
/// Java: `CONFIG_SECRET_KEY`（28 行）。
pub const CONFIG_SECRET_KEY: &str = "secretKey";
/// Java: `CONFIG_WHITE_ADDR`（30 行）。
pub const CONFIG_WHITE_ADDR: &str = "whiteRemoteAddress";
/// Java: `CONFIG_ADMIN_ROLE`（32 行）。
pub const CONFIG_ADMIN_ROLE: &str = "admin";
/// Java: `CONFIG_DEFAULT_TOPIC_PERM`（34 行）。
pub const CONFIG_DEFAULT_TOPIC_PERM: &str = "defaultTopicPerm";
/// Java: `CONFIG_DEFAULT_GROUP_PERM`（36 行）。
pub const CONFIG_DEFAULT_GROUP_PERM: &str = "defaultGroupPerm";
/// Java: `CONFIG_TOPIC_PERMS`（38 行）。
pub const CONFIG_TOPIC_PERMS: &str = "topicPerms";
/// Java: `CONFIG_GROUP_PERMS`（40 行）。
pub const CONFIG_GROUP_PERMS: &str = "groupPerms";
/// Java: `CONFIG_DATA_VERSION`（42 行）。
pub const CONFIG_DATA_VERSION: &str = "dataVersion";
/// Java: `CONFIG_COUNTER`（44 行）。
pub const CONFIG_COUNTER: &str = "counter";
/// Java: `CONFIG_TIME_STAMP`（46 行）。
pub const CONFIG_TIME_STAMP: &str = "timestamp";
/// Java: `PUB`（48 行）。
pub const PUB: &str = "PUB";
/// Java: `SUB`（50 行）。
pub const SUB: &str = "SUB";
/// Java: `DENY`（52 行）。
pub const DENY: &str = "DENY";
/// Java: `PUB_SUB`（54 行）。
pub const PUB_SUB: &str = "PUB|SUB";
/// Java: `SUB_PUB`（56 行）。
pub const SUB_PUB: &str = "SUB|PUB";
/// Java: `ACCESS_KEY_MIN_LENGTH`（58 行）。
pub const ACCESS_KEY_MIN_LENGTH: usize = 6;
/// Java: `SECRET_KEY_MIN_LENGTH`（60 行）。
pub const SECRET_KEY_MIN_LENGTH: usize = 6;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_acl_constants_match_java() {
        // Java: `AclConstants.java:22-60` 全量键名与阈值。
        assert_eq!(CONFIG_GLOBAL_WHITE_ADDRS, "globalWhiteRemoteAddresses");
        assert_eq!(CONFIG_ACCOUNTS, "accounts");
        assert_eq!(CONFIG_ACCESS_KEY, "accessKey");
        assert_eq!(CONFIG_SECRET_KEY, "secretKey");
        assert_eq!(CONFIG_WHITE_ADDR, "whiteRemoteAddress");
        assert_eq!(CONFIG_ADMIN_ROLE, "admin");
        assert_eq!(CONFIG_DEFAULT_TOPIC_PERM, "defaultTopicPerm");
        assert_eq!(CONFIG_DEFAULT_GROUP_PERM, "defaultGroupPerm");
        assert_eq!(CONFIG_TOPIC_PERMS, "topicPerms");
        assert_eq!(CONFIG_GROUP_PERMS, "groupPerms");
        assert_eq!(CONFIG_DATA_VERSION, "dataVersion");
        assert_eq!(CONFIG_COUNTER, "counter");
        assert_eq!(CONFIG_TIME_STAMP, "timestamp");
        assert_eq!(PUB, "PUB");
        assert_eq!(SUB, "SUB");
        assert_eq!(DENY, "DENY");
        assert_eq!(PUB_SUB, "PUB|SUB");
        assert_eq!(SUB_PUB, "SUB|PUB");
        assert_eq!(ACCESS_KEY_MIN_LENGTH, 6);
        assert_eq!(SECRET_KEY_MIN_LENGTH, 6);
    }
}
