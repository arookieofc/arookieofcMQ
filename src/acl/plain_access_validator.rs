//! Java: `acl/plain/PlainAccessValidator.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-164 行）。
//!
//! OUR DEVIATIONS：
//! - `extFields` null 守卫（62-66 行）：Rust `ext_fields: HashMap` 非空性
//!   由类型保证（恒初始化），守卫静态不可达，省去——已注。注意空映射不等价
//!   于 null（Java 空映射仍走 switch + 组包），故不以 `is_empty` 替代。
//! - `decodeCommandCustomHeader` 反射（`RemotingCommand.java:234-292`）：
//!   三分支经对应 `*RequestHeader::from_ext_fields` 型解码（99-117 行用键
//!   `consumerGroup/topic/clientID/queueId/commitOffset`——`@CFNotNull` 缺席
//!   或错型 → `Err(AclException)` 上抛）；`@CFNullable` 缺席（UNREGISTER 的
//!   `consumerGroup`）→ `None` → `addResourceAndPerm` no-op
//!   （`PlainAccessResource.java:80-95`——已注）。
//!   注：Java 解码逐字段吞错记日志（`RemotingCommand.java:281-283`），
//!   此处 `@CFNotNull` 按本树 `from_ext_fields` 惯例严格要求，畸形头 fail-closed
//!   面错（Java 侧容忍的缺界/错型此处 `Err`——已注）。
//! - `HeartbeatData.decode`（91 行）：`from_json_bytes`（非 UTF-8
//!   fail-closed，见 `heartbeat_data` 注记）；body 缺席/非法 →
//!   `Err(AclException)`（Java 侧 `catch (Throwable)` 同收敛——已注）。
//! - `catch (Throwable t) → new AclException(t.getMessage(), t)`
//!   （122-124 行）：`parse` 经 `Result::Err` 面出（trait 签名同步改为可错）——已注。
//! - 缺席 ext 键（SEND/V2/SEND_BACK/PULL/QUERY 的 `topic`/`b`/`originTopic`/
//!   `group`/`consumerGroup`，Java 直接读 ext 不经型解码 73-89 行）与心跳
//!   null `groupName`/`topic`：Java 传 null，`addResourceAndPerm` no-op
//!  （`PlainAccessResource.java:87-95`），映射可保持 `None`
//!  （`PlainPermissionManager.java:324-330` 空映射放行——已注）。
//! - `UNIQUE_MSG_QUERY_FLAG`：Java 家 `MixAll.java:80`（值 `"_UNIQUE_KEY_QUERY"`）；
//!   本树正源为 `broker::query_processor`（D5），此处直引正源——已注。

use std::collections::BTreeMap;

use super::access_resource::AccessResource;
use super::access_validator::{AccessValidator, AclConfig, PlainAccessConfig};
use super::acl_exception::AclException;
use super::acl_utils;
use super::plain_access_resource::PlainAccessResource;
use super::plain_permission_manager::PlainPermissionManager;
use super::session_credentials::{ACCESS_KEY, SECURITY_TOKEN, SIGNATURE};
use crate::broker::query_processor::UNIQUE_MSG_QUERY_FLAG;
use crate::common::heartbeat_data::HeartbeatData;
use crate::common::protocol_header::{
    GetConsumerListByGroupRequestHeader, UnregisterClientRequestHeader,
    UpdateConsumerOffsetRequestHeader,
};
use crate::remoting::command::{RemotingCommand, RequestCode};

/// Java: `PlainAccessValidator implements AccessValidator`
///（`PlainAccessValidator.java:43-164`）。
pub struct PlainAccessValidator {
    /// Java: `aclPlugEngine`（45 行）。
    acl_plug_engine: PlainPermissionManager,
}

impl PlainAccessValidator {
    /// Java: 无参构造（47-49 行）。
    pub fn new() -> Result<Self, AclException> {
        Ok(Self { acl_plug_engine: PlainPermissionManager::new()? })
    }

    /// 显式路径构造（测试与调用方入口；见 `PlainPermissionManager::with_paths`）。
    pub fn with_paths(
        file_home: Option<String>,
        file_name: String,
    ) -> Result<Self, AclException> {
        Ok(Self {
            acl_plug_engine: PlainPermissionManager::with_paths(file_home, file_name)?,
        })
    }

    /// 引擎借用（看门狗单轮等透出）。
    pub fn engine(&self) -> &PlainPermissionManager {
        &self.acl_plug_engine
    }

    /// 缺席 ext 键 → `None`（Java 传 null，`addResourceAndPerm` no-op——
    /// `PlainAccessResource.java:87-95`）。
    fn topic_key<'a>(
        ext: &'a std::collections::HashMap<String, String>,
        key: &str,
    ) -> Option<&'a str> {
        ext.get(key).map(|s| s.as_str())
    }

    /// 缺席 group 键 → `None`（Java `getRetryTopic(null)` → null，
    /// `PlainAccessResource.java:80-85`）。
    fn retry_key(
        ext: &std::collections::HashMap<String, String>,
        key: &str,
    ) -> Option<String> {
        PlainAccessResource::get_retry_topic(ext.get(key).map(|s| s.as_str()))
    }
}

impl AccessValidator for PlainAccessValidator {
    /// Java: `parse`（52-136 行）：解码错（型头/`HeartbeatData`）经
    /// `catch (Throwable t) → throw new AclException(t.getMessage(), t)`
    ///（122-124 行）面出为 `Err`（trait 签名同步可错——`access_validator` 注记）。
    fn parse(
        &self,
        request: &RemotingCommand,
        remote_addr: &str,
    ) -> Result<PlainAccessResource, AclException> {
        let mut resource = PlainAccessResource::new();
        // Java:54-58 白名单地址去端口（IPv6 末段截断 quirk 逐项复刻）。
        resource.white_remote_address = Some(match remote_addr.rfind(':') {
            Some(i) => remote_addr[..i].to_string(),
            None => remote_addr.to_string(),
        });
        // Java:60 取码。
        resource.request_code = request.code;
        // Java:62-66 null 守卫不可达（见包头注记），直接取三键。
        resource.access_key = request.ext_fields.get(ACCESS_KEY).cloned();
        resource.signature = request.ext_fields.get(SIGNATURE).cloned();
        resource.secret_token = request.ext_fields.get(SECURITY_TOKEN).cloned();

        // Java:71-121 switch（`catch (Throwable)` 122-124 行 → `?` 面出）。
        match request.code {
            // Java:73-75（直接读 ext，不经型解码）。
            x if x == RequestCode::SendMessage as i32 => {
                resource.add_resource_and_perm(
                    Self::topic_key(&request.ext_fields, "topic"),
                    super::permission::PUB,
                );
            }
            // Java:76-78（`b` 为 `SendMessageRequestHeaderV2` 的 topic 键；直接读 ext）。
            x if x == RequestCode::SendMessageV2 as i32 => {
                resource.add_resource_and_perm(
                    Self::topic_key(&request.ext_fields, "b"),
                    super::permission::PUB,
                );
            }
            // Java:79-82（直接读 ext）。
            x if x == RequestCode::ConsumerSendMsgBack as i32 => {
                resource.add_resource_and_perm(
                    Self::topic_key(&request.ext_fields, "originTopic"),
                    super::permission::PUB,
                );
                let retry = Self::retry_key(&request.ext_fields, "group");
                resource
                    .add_resource_and_perm(retry.as_deref(), super::permission::SUB);
            }
            // Java:83-86（直接读 ext）。
            x if x == RequestCode::PullMessage as i32 => {
                resource.add_resource_and_perm(
                    Self::topic_key(&request.ext_fields, "topic"),
                    super::permission::SUB,
                );
                let retry = Self::retry_key(&request.ext_fields, "consumerGroup");
                resource
                    .add_resource_and_perm(retry.as_deref(), super::permission::SUB);
            }
            // Java:87-89（直接读 ext）。
            x if x == RequestCode::QueryMessage as i32 => {
                resource.add_resource_and_perm(
                    Self::topic_key(&request.ext_fields, "topic"),
                    super::permission::SUB,
                );
            }
            // Java:90-98 心跳解码。
            x if x == RequestCode::HeartBeat as i32 => {
                let body = request
                    .body
                    .as_deref()
                    .ok_or_else(|| AclException::message("HeartbeatData body is missing"))?;
                let heartbeat = HeartbeatData::from_json_bytes(body)
                    .map_err(|e| AclException::message_cause(e.clone(), e))?;
                for data in &heartbeat.consumer_data_set {
                    // Java:93（`groupName` null → `getRetryTopic` null → no-op）。
                    let retry =
                        PlainAccessResource::get_retry_topic(data.group_name.as_deref());
                    resource
                        .add_resource_and_perm(retry.as_deref(), super::permission::SUB);
                    for sub in &data.subscription_data_set {
                        // Java:94-96（topic null → no-op）。
                        resource.add_resource_and_perm(
                            sub.topic.as_deref(),
                            super::permission::SUB,
                        );
                    }
                }
            }
            // Java:99-104 `decodeCommandCustomHeader(UnregisterClientRequestHeader)`：
            // `clientID @CFNotNull` 缺席/错型 → `Err`；`consumerGroup @CFNullable`
            // 缺席 → `None` → `getRetryTopic(null)` null → no-op（80-95 行）。
            x if x == RequestCode::UnregisterClient as i32 => {
                let header = UnregisterClientRequestHeader::from_ext_fields(request)
                    .map_err(AclException::message)?;
                let retry = PlainAccessResource::get_retry_topic(
                    header.consumer_group.as_deref(),
                );
                resource.add_resource_and_perm(retry.as_deref(), super::permission::SUB);
            }
            // Java:105-110 `decodeCommandCustomHeader(GetConsumerListByGroupRequestHeader)`：
            // `consumerGroup @CFNotNull` 缺席 → `Err`。
            x if x == RequestCode::GetConsumerListByGroup as i32 => {
                let header =
                    GetConsumerListByGroupRequestHeader::from_ext_fields(request)
                        .map_err(AclException::message)?;
                let retry = PlainAccessResource::get_retry_topic(Some(
                    header.consumer_group.as_str(),
                ));
                resource.add_resource_and_perm(retry.as_deref(), super::permission::SUB);
            }
            // Java:111-117 `decodeCommandCustomHeader(UpdateConsumerOffsetRequestHeader)`：
            // `consumerGroup/topic/queueId/commitOffset @CFNotNull` 缺席/错型 → `Err`。
            x if x == RequestCode::UpdateConsumerOffset as i32 => {
                let header = UpdateConsumerOffsetRequestHeader::from_ext_fields(request)
                    .map_err(AclException::message)?;
                let retry = PlainAccessResource::get_retry_topic(Some(
                    header.consumer_group.as_str(),
                ));
                resource.add_resource_and_perm(retry.as_deref(), super::permission::SUB);
                resource.add_resource_and_perm(
                    Some(header.topic.as_str()),
                    super::permission::SUB,
                );
            }
            // Java:118-119 default 空分支。
            _ => {}
        }

        // Java:126-134 组包（`SIGNATURE` + `UNIQUE_MSG_QUERY_FLAG` 排除，
        // `TreeMap`→`BTreeMap`；失败抛 `RuntimeException` → `catch` 收敛 `Err`）。
        let mut map = BTreeMap::new();
        for (k, v) in &request.ext_fields {
            if k != SIGNATURE && k != UNIQUE_MSG_QUERY_FLAG {
                map.insert(k.clone(), v.clone());
            }
        }
        resource.content = Some(acl_utils::combine_request_content(request, &map)?);
        Ok(resource)
    }

    /// Java: `validate`（138-141 行）。
    fn validate(&self, access_resource: &dyn AccessResource) -> Result<(), AclException> {
        // Java 强转 `(PlainAccessResource)`（139 行）→ `as_any` 下转。
        let plain = access_resource
            .as_any()
            .downcast_ref::<PlainAccessResource>()
            .ok_or_else(|| {
                AclException::message(
                    "AccessResource is not a PlainAccessResource, cannot validate",
                )
            })?;
        self.acl_plug_engine.validate(plain)
    }

    /// Java: `updateAccessConfig`（143-146 行）。
    fn update_access_config(
        &self,
        config: &PlainAccessConfig,
    ) -> Result<bool, AclException> {
        self.acl_plug_engine.update_access_config(config)
    }

    /// Java: `deleteAccessConfig`（149-151 行）。
    fn delete_access_config(&self, access_key: &str) -> Result<bool, AclException> {
        self.acl_plug_engine.delete_access_config(access_key)
    }

    /// Java: `getAclConfigVersion`（153-155 行）。
    fn acl_config_version(&self) -> String {
        self.acl_plug_engine.get_acl_config_data_version()
    }

    /// Java: `updateGlobalWhiteAddrsConfig`（157-159 行）。
    fn update_global_white_addrs_config(
        &self,
        addrs: &[String],
    ) -> Result<bool, AclException> {
        self.acl_plug_engine.update_global_white_addrs_config(addrs)
    }

    /// Java: `getAllAclConfig`（161-163 行）。
    fn all_acl_config(&self) -> Result<AclConfig, AclException> {
        self.acl_plug_engine.all_acl_config()
    }
}

impl PlainAccessValidator {
    /// `parse` 的别名入口（历史兼容：trait `parse` 曾为无错位签名时，
    /// 错因经此面出；现 `parse` 本体已可错，此处直转——行为一致）。
    pub fn parse_checked(
        &self,
        request: &RemotingCommand,
        remote_addr: &str,
    ) -> Result<PlainAccessResource, AclException> {
        AccessValidator::parse(self, request, remote_addr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acl::acl_client_rpc_hook::{AclClientRpcHook, RpcHook};
    use crate::acl::session_credentials::SessionCredentials;

    const FIXTURE: &str = "globalWhiteRemoteAddresses:\n- 10.10.103.*\naccounts:\n- accessKey: RocketMQ\n  secretKey: 12345678\n  whiteRemoteAddress: 192.168.0.*\n  admin: false\n  defaultTopicPerm: DENY\n  defaultGroupPerm: SUB\n  topicPerms:\n  - topicB=PUB|SUB\ndataVersion:\n- counter: 0\n  timestamp: 1\n";

    fn validator() -> (TempGuard, PlainAccessValidator) {
        let g = TempGuard::new();
        let home = g.path.join("home");
        std::fs::create_dir_all(home.join("conf")).unwrap();
        std::fs::write(home.join("conf").join("plain_acl.yml"), FIXTURE).unwrap();
        let v = PlainAccessValidator::with_paths(
            Some(home.to_string_lossy().into_owned()),
            "conf/plain_acl.yml".to_string(),
        )
        .unwrap();
        (g, v)
    }

    struct TempGuard {
        path: std::path::PathBuf,
    }

    impl TempGuard {
        fn new() -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static SEQ: AtomicU64 = AtomicU64::new(0);
            let n = SEQ.fetch_add(1, Ordering::SeqCst);
            let path =
                std::env::temp_dir().join(format!("rocketmq_d6_val_{}_{}", std::process::id(), n));
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    /// 带签名的 SEND_MESSAGE 请求（`PlainAccessValidatorTest.contentTest`
    /// 52-80 行形态：hook 签名 → parse → 签名可复算）。
    fn signed_send(topic: &str) -> (AclClientRpcHook, RemotingCommand) {
        let creds = SessionCredentials::with_token("RocketMQ", "12345678", "87654321");
        let hook = AclClientRpcHook::new(creds);
        let mut req = RemotingCommand::create_request(RequestCode::SendMessage);
        req.ext_fields.insert("topic".to_string(), topic.to_string());
        hook.do_before_request("", &mut req);
        (hook, req)
    }

    #[test]
    fn d6_plain_access_validator_parse_sign_shape() {
        // Java: `contentTest`（65-80 行）+ `parse`（52-136 行）组包语义。
        let (_g, v) = validator();
        let (_hook, req) = signed_send("topicB");
        let resource = AccessValidator::parse(&v, &req, "192.168.0.1").unwrap();
        // 白名单地址去端口（无端口输入即原文）。
        assert_eq!(resource.white_remote_address.as_deref(), Some("192.168.0.1"));
        assert_eq!(resource.request_code, RequestCode::SendMessage as i32);
        assert_eq!(resource.access_key.as_deref(), Some("RocketMQ"));
        // 签名可复算（`combineRequestContent` 排除 SIGNATURE）。
        let sig = resource.signature.clone().unwrap();
        let mut map = BTreeMap::new();
        for (k, val) in &req.ext_fields {
            if k != SIGNATURE && k != UNIQUE_MSG_QUERY_FLAG {
                map.insert(k.clone(), val.clone());
            }
        }
        let content = acl_utils::combine_request_content(&req, &map).unwrap();
        assert_eq!(content, resource.content.clone().unwrap());
        assert_eq!(
            acl_utils::cal_signature(&content, "12345678").unwrap(),
            sig
        );
        // 带端口输入去端口。
        let r2 = AccessValidator::parse(&v, &req, "127.0.0.1:9876").unwrap();
        assert_eq!(r2.white_remote_address.as_deref(), Some("127.0.0.1"));
        // ADDRESOURCE：topicB → PUB。
        assert_eq!(
            resource.resource_perm_map.as_ref().and_then(|m| m.get("topicB")),
            Some(&super::super::permission::PUB)
        );
        // 端到端 validate（白名单命中放行）。
        assert!(v.validate(&resource as &dyn AccessResource).is_ok());
    }

    #[test]
    fn d6_plain_access_validator_request_code_branches() {
        // Java: `parse` switch（72-117 行）逐分支资源键。
        let (_g, v) = validator();
        let mk = |code: RequestCode| RemotingCommand::create_request(code);
        // SEND_MESSAGE_V2 取 `b` 键。
        let mut r = mk(RequestCode::SendMessageV2);
        r.ext_fields.insert("b".to_string(), "topicC".to_string());
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        assert!(p.resource_perm_map.as_ref().unwrap().contains_key("topicC"));
        // CONSUMER_SEND_MSG_BACK 双键。
        let mut r = mk(RequestCode::ConsumerSendMsgBack);
        r.ext_fields.insert("originTopic".to_string(), "topicO".to_string());
        r.ext_fields.insert("group".to_string(), "groupO".to_string());
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        let m = p.resource_perm_map.as_ref().unwrap();
        assert!(m.contains_key("topicO"));
        assert!(m.contains_key(PlainAccessResource::get_retry_topic(Some("groupO")).as_deref().unwrap()));
        // PULL_MESSAGE 双键。
        let mut r = mk(RequestCode::PullMessage);
        r.ext_fields.insert("topic".to_string(), "topicP".to_string());
        r.ext_fields
            .insert("consumerGroup".to_string(), "groupP".to_string());
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        let m = p.resource_perm_map.as_ref().unwrap();
        assert!(m.contains_key("topicP"));
        assert!(m.contains_key(PlainAccessResource::get_retry_topic(Some("groupP")).as_deref().unwrap()));
        // QUERY_MESSAGE 单键。
        let mut r = mk(RequestCode::QueryMessage);
        r.ext_fields.insert("topic".to_string(), "topicQ".to_string());
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        assert!(p.resource_perm_map.as_ref().unwrap().contains_key("topicQ"));
        // UNREGISTER_CLIENT：型头解码（`clientID @CFNotNull` 必备；
        // `consumerGroup @CFNullable` 缺席 → no-op）。
        let mut r = mk(RequestCode::UnregisterClient);
        r.ext_fields.insert("clientID".to_string(), "cidU".to_string());
        r.ext_fields
            .insert("consumerGroup".to_string(), "groupU".to_string());
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        assert!(p
            .resource_perm_map
            .as_ref()
            .unwrap()
            .contains_key(PlainAccessResource::get_retry_topic(Some("groupU")).as_deref().unwrap()));
        // UNREGISTER 缺 `consumerGroup`（nullable）→ 解码通过，映射保持 `None`；
        // `checkPerm` 空映射直接放行（`PlainPermissionManager.java:324-330`）。
        let mut r = mk(RequestCode::UnregisterClient);
        r.ext_fields.insert("clientID".to_string(), "cidU".to_string());
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        assert!(p.resource_perm_map.is_none());
        let owned = PlainAccessResource::new();
        assert!(PlainPermissionManager::check_perm(&p, &owned).is_ok());
        // UNREGISTER 缺 `clientID`（`@CFNotNull`）→ `Err`（Java 122-124 行抛）。
        let r = mk(RequestCode::UnregisterClient);
        assert!(AccessValidator::parse(&v, &r, "9.9.9.9").is_err());
        // GET_CONSUMER_LIST_BY_GROUP：`consumerGroup @CFNotNull`。
        let mut r = mk(RequestCode::GetConsumerListByGroup);
        r.ext_fields
            .insert("consumerGroup".to_string(), "groupG".to_string());
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        assert!(p
            .resource_perm_map
            .as_ref()
            .unwrap()
            .contains_key(PlainAccessResource::get_retry_topic(Some("groupG")).as_deref().unwrap()));
        // GET_LIST 缺 `consumerGroup` → `Err`。
        let r = mk(RequestCode::GetConsumerListByGroup);
        assert!(AccessValidator::parse(&v, &r, "9.9.9.9").is_err());
        // UPDATE_CONSUMER_OFFSET：四键 `@CFNotNull` 全备。
        let mut r = mk(RequestCode::UpdateConsumerOffset);
        r.ext_fields
            .insert("consumerGroup".to_string(), "groupW".to_string());
        r.ext_fields.insert("topic".to_string(), "topicW".to_string());
        r.ext_fields.insert("queueId".to_string(), "3".to_string());
        r.ext_fields.insert("commitOffset".to_string(), "42".to_string());
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        let m = p.resource_perm_map.as_ref().unwrap();
        assert!(m.contains_key(PlainAccessResource::get_retry_topic(Some("groupW")).as_deref().unwrap()));
        assert!(m.contains_key("topicW"));
        // UPDATE 缺 `queueId` → `Err`（Java `catch (Throwable)` 收敛；
        // Java 逐字段吞错记日志的宽容形态此处按 `from_ext_fields` 惯例严格化——见包头注记）。
        let mut r = mk(RequestCode::UpdateConsumerOffset);
        r.ext_fields
            .insert("consumerGroup".to_string(), "groupW".to_string());
        r.ext_fields.insert("topic".to_string(), "topicW".to_string());
        assert!(AccessValidator::parse(&v, &r, "9.9.9.9").is_err());
        // UPDATE 错型 `queueId` → `Err`。
        let mut r = mk(RequestCode::UpdateConsumerOffset);
        r.ext_fields
            .insert("consumerGroup".to_string(), "groupW".to_string());
        r.ext_fields.insert("topic".to_string(), "topicW".to_string());
        r.ext_fields.insert("queueId".to_string(), "not-a-number".to_string());
        r.ext_fields.insert("commitOffset".to_string(), "42".to_string());
        assert!(AccessValidator::parse(&v, &r, "9.9.9.9").is_err());
        // 端到端：无 topic 的 SEND_MESSAGE，DENY-default 账目，有效签名，
        // 非白名单地址 → Java 放行（`checkPerm` 空映射 `return`）。
        let creds = SessionCredentials::with_token("RocketMQ", "12345678", "87654321");
        let hook = AclClientRpcHook::new(creds);
        let mut r = mk(RequestCode::SendMessage);
        hook.do_before_request("", &mut r);
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        assert!(p.resource_perm_map.is_none());
        assert!(v.validate(&p as &dyn AccessResource).is_ok());
    }

    #[test]
    fn d6_plain_access_validator_heartbeat_branch() {
        // Java: `parse` HEART_BEAT（90-98 行）：body 解码 → 组重试 topic + 订阅 topic。
        let (_g, v) = validator();
        let mut hb = HeartbeatData::new();
        let mut consumer = crate::common::heartbeat_data::ConsumerData::new();
        consumer.group_name = Some("groupH".to_string());
        let mut sub = crate::common::heartbeat_data::SubscriptionData::default();
        sub.topic = Some("topicH".to_string());
        consumer.subscription_data_set.push(sub);
        hb.consumer_data_set.push(consumer);
        let mut r = RemotingCommand::create_request(RequestCode::HeartBeat);
        r.body = Some(hb.to_json_bytes());
        let p = AccessValidator::parse(&v, &r, "9.9.9.9").unwrap();
        let m = p.resource_perm_map.as_ref().unwrap();
        assert!(m.contains_key(PlainAccessResource::get_retry_topic(Some("groupH")).as_deref().unwrap()));
        assert!(m.contains_key("topicH"));
        // groupName/topic 缺席（null）→ no-op（`PlainAccessResource.java:87-95`）：
        // 映射保持 `None`。
        let mut hb_null = HeartbeatData::new();
        let mut consumer_null = crate::common::heartbeat_data::ConsumerData::new();
        consumer_null.group_name = None;
        let mut sub_null = crate::common::heartbeat_data::SubscriptionData::default();
        sub_null.topic = None;
        consumer_null.subscription_data_set.push(sub_null);
        hb_null.consumer_data_set.push(consumer_null);
        let mut r_null = RemotingCommand::create_request(RequestCode::HeartBeat);
        r_null.body = Some(hb_null.to_json_bytes());
        let p_null = AccessValidator::parse(&v, &r_null, "9.9.9.9").unwrap();
        assert!(p_null.resource_perm_map.is_none());
        // 坏 body → `parse_checked` 面错（Java `catch (Throwable)`）。
        let mut bad = RemotingCommand::create_request(RequestCode::HeartBeat);
        bad.body = Some(b"not-json{{{".to_vec());
        assert!(v.parse_checked(&bad, "9.9.9.9").is_err());
        let mut missing = RemotingCommand::create_request(RequestCode::HeartBeat);
        missing.body = None;
        assert!(v.parse_checked(&missing, "9.9.9.9").is_err());
    }

    #[test]
    fn d6_plain_access_validator_trait_object_downcast() {
        // Java 强转 `(PlainAccessResource)`（139 行）：异型 → `AclException`。
        struct Other;
        impl AccessResource for Other {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
        }
        let (_g, v) = validator();
        let other = Other;
        assert!(v.validate(&other as &dyn AccessResource).is_err());
        // trait 全方法透传引擎。
        assert!(!v.acl_config_version().is_empty());
        let all = v.all_acl_config().unwrap();
        assert_eq!(all.plain_access_configs.len(), 1);
    }
}
