//! Java: `acl/AccessValidator.java`（17-76 行）与
//! `common/AclConfig.java` / `common/PlainAccessConfig.java` 全文
//!（tag `rocketmq-all-4.9.2`）。
//!
//! OUR DEVIATIONS：`AclConfig/PlainAccessConfig` 的 Java 家在 `common` 包；
//! 此处归入 `access_validator`（`tools::admin` 的同名类型是 D5 管理面最小集，
//! 此处为 ACL 全字段形态——已注）。

use super::access_resource::AccessResource;
use crate::remoting::command::RemotingCommand;

/// Java: `common/PlainAccessConfig.java` 全文（字段 + bean getter/setter；
/// `defaultTopicPerm/defaultGroupPerm` 为 `String`，与 `tools::admin` 的
/// `i32` 最小集不同——已注）。
#[derive(Debug, Clone, Default)]
pub struct PlainAccessConfig {
    /// Java: `accessKey`。
    pub access_key: Option<String>,
    /// Java: `secretKey`。
    pub secret_key: Option<String>,
    /// Java: `whiteRemoteAddress`。
    pub white_remote_address: Option<String>,
    /// Java: `admin`。
    pub admin: bool,
    /// Java: `defaultTopicPerm`（String）。
    pub default_topic_perm: Option<String>,
    /// Java: `defaultGroupPerm`（String）。
    pub default_group_perm: Option<String>,
    /// Java: `topicPerms`。
    pub topic_perms: Option<Vec<String>>,
    /// Java: `groupPerms`。
    pub group_perms: Option<Vec<String>>,
}

/// Java: `common/AclConfig.java` 全文。
#[derive(Debug, Clone, Default)]
pub struct AclConfig {
    /// Java: `globalWhiteAddrs`。
    pub global_white_addrs: Vec<String>,
    /// Java: `plainAccessConfigs`。
    pub plain_access_configs: Vec<PlainAccessConfig>,
}

/// Java: `AccessValidator`（`AccessValidator.java:25-76`）。
pub trait AccessValidator: Send + Sync {
    /// Java: `parse(RemotingCommand request, String remoteAddr)`
    ///（34 行，抽象声明）：解析出访问资源（accessKey/签名/所需权限）。
    /// Java 侧 `catch (Throwable t) → throw new AclException`
    ///（`PlainAccessValidator.java:122-124`）经 `Result::Err` 面出。
    fn parse(
        &self,
        request: &RemotingCommand,
        remote_addr: &str,
    ) -> Result<PlainAccessResourceBox, super::acl_exception::AclException>;

    /// Java: `validate(AccessResource accessResource)`（41 行）。
    fn validate(&self, access_resource: &dyn AccessResource) -> Result<(), super::acl_exception::AclException>;

    /// Java: `updateAccessConfig(PlainAccessConfig)`（49 行）。
    fn update_access_config(&self, config: &PlainAccessConfig) -> Result<bool, super::acl_exception::AclException>;

    /// Java: `deleteAccessConfig(String accesskey)`（56 行）。
    fn delete_access_config(&self, access_key: &str) -> Result<bool, super::acl_exception::AclException>;

    /// Java: `getAclConfigVersion()`（63 行）。
    fn acl_config_version(&self) -> String;

    /// Java: `updateGlobalWhiteAddrsConfig(List globalWhiteAddrsList)`（69 行）。
    fn update_global_white_addrs_config(
        &self,
        addrs: &[String],
    ) -> Result<bool, super::acl_exception::AclException>;

    /// Java: `getAllAclConfig()`（`AccessValidator.java` 末方法）。
    fn all_acl_config(&self) -> Result<AclConfig, super::acl_exception::AclException>;
}

/// `parse` 的装箱返回（trait 对象不能直接按值返回 `impl AccessResource`…
/// 此处为具体类型装箱，调用方按需下转）。
pub type PlainAccessResourceBox = super::plain_access_resource::PlainAccessResource;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_access_config_defaults_match_java() {
        // Java: `PlainAccessConfig` 全字段 null/零初值；`AclConfig` 空集合。
        let c = PlainAccessConfig::default();
        assert!(c.access_key.is_none());
        assert!(!c.admin);
        let a = AclConfig::default();
        assert!(a.global_white_addrs.is_empty());
        assert!(a.plain_access_configs.is_empty());
    }
}
