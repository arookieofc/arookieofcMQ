//! Java: `acl/common/AclClientRPCHook.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-98 行）与 `remoting/RPCHook.java`
//!（`doBeforeRequest/doAfterResponse` 双方法，26-32 行）。
//!
//! OUR DEVIATIONS：
//! - `CommandCustomHeader` 反射取字段（`AclClientRPCHook.java:61-92`）无 Rust 等价；
//!   Rust 侧 header 由 `ext_fields` 填充（`from_ext_fields`），故直接对
//!   `request.ext_fields` 快照排序（`TreeMap`→`BTreeMap`）——行为等价——已注。
//! - `fieldCache`（`ConcurrentHashMap<Class, Field[]>`，37-38 行）随反射一并省去——已注。
//! - `RPCHook` 本树未建模；此处自带最小形状——已注。

use std::collections::BTreeMap;

use super::acl_utils;
use super::session_credentials::{ACCESS_KEY, SECURITY_TOKEN, SIGNATURE, SessionCredentials};
use crate::remoting::command::RemotingCommand;

/// Java: `remoting/RPCHook.java`（26-32 行）最小形状。
pub trait RpcHook: Send + Sync {
    /// Java: `doBeforeRequest(String remoteAddr, RemotingCommand request)`。
    fn do_before_request(&self, remote_addr: &str, request: &mut RemotingCommand);
    /// Java: `doAfterResponse(String remoteAddr, RemotingCommand request, RemotingCommand response)`。
    fn do_after_response(
        &self,
        remote_addr: &str,
        request: &RemotingCommand,
        response: &RemotingCommand,
    );
}

/// Java: `AclClientRPCHook implements RPCHook`（`AclClientRPCHook.java:31-98`）。
pub struct AclClientRpcHook {
    /// Java: `sessionCredentials`（35 行）。
    session_credentials: SessionCredentials,
}

impl AclClientRpcHook {
    /// Java: `AclClientRPCHook(SessionCredentials)`（40-42 行）。
    pub fn new(session_credentials: SessionCredentials) -> Self {
        Self { session_credentials }
    }

    /// Java: `getSessionCredentials`（95-97 行）。
    pub fn session_credentials(&self) -> &SessionCredentials {
        &self.session_credentials
    }

    /// Java: `parseRequestContent(RemotingCommand, String ak, String securityToken)`
    ///（59-93 行）：`ACCESS_KEY`（+ 可选 `SECURITY_TOKEN`）打底，
    /// 叠加 header/`ext_fields` 快照；`TreeMap` 排序。
    pub fn parse_request_content(
        &self,
        request: &RemotingCommand,
        ak: &str,
        security_token: Option<&str>,
    ) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        map.insert(ACCESS_KEY.to_string(), ak.to_string());
        if let Some(token) = security_token {
            map.insert(SECURITY_TOKEN.to_string(), token.to_string());
        }
        for (k, v) in &request.ext_fields {
            map.insert(k.clone(), v.clone());
        }
        map
    }
}

impl RpcHook for AclClientRpcHook {
    /// Java: `doBeforeRequest`（44-57 行）：组包 → `calSignature` →
    /// 回填 `SIGNATURE/ACCESS_KEY`（+ 可选 `SECURITY_TOKEN`）。
    fn do_before_request(&self, _remote_addr: &str, request: &mut RemotingCommand) {
        let access_key = self.session_credentials.access_key.clone().unwrap_or_default();
        let secret_key = self.session_credentials.secret_key.clone().unwrap_or_default();
        let fields = self.parse_request_content(
            request,
            &access_key,
            self.session_credentials.security_token.as_deref(),
        );
        if let Ok(total) = acl_utils::combine_request_content(request, &fields) {
            if let Ok(signature) = acl_utils::cal_signature(&total, &secret_key) {
                request.ext_fields.insert(SIGNATURE.to_string(), signature);
            }
        }
        request.ext_fields.insert(ACCESS_KEY.to_string(), access_key);
        // Java:52-55 `SecurityToken` 非必填，按有无回填。
        if let Some(token) = &self.session_credentials.security_token {
            request.ext_fields.insert(SECURITY_TOKEN.to_string(), token.clone());
        }
    }

    /// Java: `doAfterResponse`（54-57 行）：空体。
    fn do_after_response(
        &self,
        _remote_addr: &str,
        _request: &RemotingCommand,
        _response: &RemotingCommand,
    ) {
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_acl_client_rpc_hook_round_trip() {
        // Java: `doBeforeRequest`（44-57 行）回填三键；签名可复算。
        let creds = SessionCredentials::with_token("ak", "sk123456", "tok");
        let hook = AclClientRpcHook::new(creds);
        let mut req = RemotingCommand::create_request(crate::remoting::command::RequestCode::SendMessage);
        req.ext_fields.insert("topic".to_string(), "t".to_string());
        hook.do_before_request("127.0.0.1:1234", &mut req);
        assert_eq!(req.ext_fields.get(ACCESS_KEY).map(|s| s.as_str()), Some("ak"));
        assert_eq!(req.ext_fields.get(SECURITY_TOKEN).map(|s| s.as_str()), Some("tok"));
        let sig = req.ext_fields.get(SIGNATURE).cloned().unwrap();
        let fields = hook.parse_request_content(&req, "ak", Some("tok"));
        let total = acl_utils::combine_request_content(&req, &fields).unwrap();
        // 注意：`fields` 含刚回填的 SIGNATURE，而签名计算排除它
        //（`combineRequestContent` 跳过 `SessionCredentials.SIGNATURE`，44-55 行）。
        let expect = acl_utils::cal_signature(&total, "sk123456").unwrap();
        assert_eq!(sig, expect);
    }
}
