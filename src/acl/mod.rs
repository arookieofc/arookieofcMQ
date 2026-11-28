//! acl 包 —— 1:1 对齐 `org.apache.rocketmq.acl`（tag `rocketmq-all-4.9.2`，15 文件）
//!
//! | Rust | Java |
//! |---|
//! | `access_resource` | `acl/AccessResource.java`（接口） |
//! | `access_validator` | `acl/AccessValidator.java`（接口）+ `common/AclConfig.java`、`common/PlainAccessConfig.java`（见下） |
//! | `acl_client_rpc_hook` | `acl/common/AclClientRPCHook.java` |
//! | `acl_constants` | `acl/common/AclConstants.java` |
//! | `acl_exception` | `acl/common/AclException.java` |
//! | `acl_signer` | `acl/common/AclSigner.java` |
//! | `acl_utils` | `acl/common/AclUtils.java` |
//! | `permission` | `acl/common/Permission.java` |
//! | `session_credentials` | `acl/common/SessionCredentials.java` |
//! | `signing_algorithm` | `acl/common/SigningAlgorithm.java` |
//! | `plain_access_resource` | `acl/plain/PlainAccessResource.java` |
//! | `plain_access_validator` | `acl/plain/PlainAccessValidator.java` |
//! | `plain_permission_manager` | `acl/plain/PlainPermissionManager.java` |
//! | `remote_address_strategy` | `acl/plain/RemoteAddressStrategy.java`（接口） |
//! | `remote_address_strategy_factory` | `acl/plain/RemoteAddressStrategyFactory.java` |
//!
//! OUR DEVIATIONS（全包通用）：
//! - 加密：`javax.crypto.Mac`（`AclSigner.java:73-82`）与 `commons-codec Base64`
//!   无 std 等价；`acl_signer` 手写 HMAC-SHA1/HMAC-SHA256/HMAC-MD5 + Base64
//!  （RFC 2104/1321/4638；SHA-1/SHA-256/MD5 均为 std-only 手工实现——已注）。
//! - YAML：`snakeyaml`（`AclUtils.getYamlDataObject/writeDataObject`，
//!   `AclUtils.java:239-275`）无 std 等价；`acl_utils::yaml` 为仅覆盖
//!   `plain_acl.yml` 形态（`accounts/globalWhiteRemoteAddresses/dataVersion`，
//!   2 空格缩进、标量/`- item` 列表/映射列表）的最小读写子集——已注。
//! - JSON：`fastjson JSONObject`（`PlainPermissionManager.java:74-103`、
//!   `AclUtils.getAclRPCHook`，`AclUtils.java:277-301`）无 std 等价；
//!   `get_acl_rpc_hook` 退化为直取 access/secret 的构造器——已注。
//! - 地址校验：`commons-validator InetAddressValidator`
//!  （`RemoteAddressStrategyFactory.java:98,129,228`）无 std 等价；手写
//!   IPv4/IPv6 字面量校验——已注。
//! - 反射：`AclClientRPCHook.parseRequestContent`
//!   （`AclClientRPCHook.java:61-92`，`CommandCustomHeader` 反射取字段）
//!   无 Rust 等价；Rust 侧 header 由 `ext_fields` 填充（`from_ext_fields`），
//!   故直接对 `ext_fields` 快照排序——行为等价——已注。
//! - `RPCHook` 接口（`remoting/RPCHook.java`）本树未建模；`acl_client_rpc_hook`
//!   自带最小 `RpcHook` 形状（`do_before_request/do_after_response`）——已注。
//! - `AclConfig`/`PlainAccessConfig`（`common/AclConfig.java`、
//!   `common/PlainAccessConfig.java`）归入 `access_validator`
//!  （`tools::admin` 的同名最小集是 D5 管理面形态，此处为 ACL 全字段形态——已注）。
//! - `FileWatchService` 看门狗线程（`PlainPermissionManager.watch`，
//!   `PlainPermissionManager.java:302-318`）无后台线程；`poll_watch()` 单轮步进——已注。
//! - `BTreeMap` 替代 `HashMap/TreeMap`（D2/D4 Map 选型冻结）。

pub mod access_resource;
pub mod access_validator;
pub mod acl_client_rpc_hook;
pub mod acl_constants;
pub mod acl_exception;
pub mod acl_signer;
pub mod acl_utils;
pub mod permission;
pub mod plain_access_resource;
pub mod plain_access_validator;
pub mod plain_permission_manager;
pub mod remote_address_strategy;
pub mod remote_address_strategy_factory;
pub mod session_credentials;
pub mod signing_algorithm;

pub use access_resource::AccessResource;
pub use access_validator::{AccessValidator, AclConfig, PlainAccessConfig};
pub use acl_client_rpc_hook::{AclClientRpcHook, RpcHook};
pub use acl_constants::*;
pub use acl_exception::AclException;
pub use acl_signer::cal_signature;
pub use acl_utils::*;
pub use permission::*;
pub use plain_access_resource::PlainAccessResource;
pub use plain_access_validator::PlainAccessValidator;
pub use plain_permission_manager::PlainPermissionManager;
pub use remote_address_strategy::RemoteAddressStrategy;
pub use remote_address_strategy_factory::RemoteAddressStrategyFactory;
pub use session_credentials::SessionCredentials;
pub use signing_algorithm::SigningAlgorithm;
