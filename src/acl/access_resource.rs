//! Java: `acl/AccessResource.java` 全文（tag `rocketmq-all-4.9.2`，1-21 行）。
//!
//! 空标记接口；`PlainAccessResource` 为其唯一实现。

/// Java: `AccessResource`（`AccessResource.java:20-21`）。
pub trait AccessResource: Send + Sync {
    /// `Any` 下转（`PlainAccessValidator.validate` 的 Java 强转
    /// `(PlainAccessResource)` 对应——`validate` 取 `&dyn AccessResource`，
    /// 经此回到具体类型；失败为 `AclException`，不 panic——已注）。
    fn as_any(&self) -> &dyn std::any::Any;
}
