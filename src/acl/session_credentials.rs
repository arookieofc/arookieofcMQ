//! Java: `acl/common/SessionCredentials.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-163 行）。
//!
//! OUR DEVIATIONS：`MixAll.file2String/string2Properties`（`SessionCredentials.java:43-50`）
//! 本树未建模；`SessionCredentials::load_default()` 以 `std::fs::read_to_string` 直读
//! `~/key`（`KEY_FILE` 派生链见下），`key=value` 行解析复刻
//! `string2Properties` 的 `trim` 语义——已注。

use std::collections::HashMap;

use super::acl_exception::AclException;

/// Java: `CHARSET = UTF-8`（`SessionCredentials.java:26`）；Rust `&str` 即 UTF-8。
/// Java: `ACCESS_KEY = "AccessKey"`（27 行）。
pub const ACCESS_KEY: &str = "AccessKey";
/// Java: `SECRET_KEY = "SecretKey"`（28 行）。
pub const SECRET_KEY: &str = "SecretKey";
/// Java: `SIGNATURE = "Signature"`（29 行）。
pub const SIGNATURE: &str = "Signature";
/// Java: `SECURITY_TOKEN = "SecurityToken"`（30 行）。
pub const SECURITY_TOKEN: &str = "SecurityToken";

/// Java: `KEY_FILE`（`SessionCredentials.java:32-33`）=
/// `System.getProperty("rocketmq.client.keyFile", user.home + "/key")`。
pub fn default_key_file() -> String {
    if let Ok(p) = std::env::var("ROCKETMQ_CLIENT_KEYFILE") {
        return p;
    }
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());
    format!("{}/key", home.trim_end_matches(['/', '\\']))
}

/// Java: `SessionCredentials`（`SessionCredentials.java:25-163`）。
#[derive(Debug, Clone, Default)]
pub struct SessionCredentials {
    /// Java: `accessKey`。
    pub access_key: Option<String>,
    /// Java: `secretKey`。
    pub secret_key: Option<String>,
    /// Java: `securityToken`。
    pub security_token: Option<String>,
    /// Java: `signature`。
    pub signature: Option<String>,
}

impl SessionCredentials {
    /// Java: `SessionCredentials()`（41-52 行）：读 `KEY_FILE`，失败静默忽略。
    pub fn load_default() -> Self {
        let mut creds = Self::default();
        if let Ok(content) = std::fs::read_to_string(default_key_file()) {
            creds.update_content(&parse_properties(&content));
        }
        creds
    }

    /// Java: `SessionCredentials(String accessKey, String secretKey)`（54-57 行）。
    pub fn new(access_key: &str, secret_key: &str) -> Self {
        Self {
            access_key: Some(access_key.to_string()),
            secret_key: Some(secret_key.to_string()),
            security_token: None,
            signature: None,
        }
    }

    /// Java: `SessionCredentials(String, String, String securityToken)`（59-62 行）。
    pub fn with_token(access_key: &str, secret_key: &str, security_token: &str) -> Self {
        Self {
            access_key: Some(access_key.to_string()),
            secret_key: Some(secret_key.to_string()),
            security_token: Some(security_token.to_string()),
            signature: None,
        }
    }

    /// Java: `updateContent(Properties prop)`（64-82 行）：三键逐项取、判空后 `trim`。
    pub fn update_content(&mut self, props: &HashMap<String, String>) {
        // Java:64-82 顺序 if（accessKey → secretKey → securityToken），非 early-return。
        if let Some(value) = props.get(ACCESS_KEY) {
            self.access_key = Some(value.trim().to_string());
        }
        if let Some(value) = props.get(SECRET_KEY) {
            self.secret_key = Some(value.trim().to_string());
        }
        if let Some(value) = props.get(SECURITY_TOKEN) {
            self.security_token = Some(value.trim().to_string());
        }
    }

    /// Java: `getAccessKey/setAccessKey`（85-93 行）等 getter/setter 的 Rust 形态：
    /// 字段 `pub`，此处仅保留 `signature` 的显式读写以对应 101-107 行。
    pub fn signature(&self) -> Option<&str> {
        self.signature.as_deref()
    }

    /// Java: `setSignature`（105-107 行）。
    pub fn set_signature(&mut self, signature: &str) {
        self.signature = Some(signature.to_string());
    }
}

impl PartialEq for SessionCredentials {
    /// Java: `equals`（128-156 行）：仅比较 accessKey/secretKey/signature
    ///（securityToken 不参与——逐项复刻，含 null 分支）。
    fn eq(&self, other: &Self) -> bool {
        if self.access_key.is_none() {
            if other.access_key.is_some() {
                return false;
            }
        } else if self.access_key != other.access_key {
            return false;
        }
        if self.secret_key.is_none() {
            if other.secret_key.is_some() {
                return false;
            }
        } else if self.secret_key != other.secret_key {
            return false;
        }
        if self.signature.is_none() {
            if other.signature.is_some() {
                return false;
            }
        } else if self.signature != other.signature {
            return false;
        }
        true
    }
}

impl Eq for SessionCredentials {}

impl std::hash::Hash for SessionCredentials {
    /// Java: `hashCode`（117-126 行）：`prime=31` 累加三字段。
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        fn str_hash(s: &Option<String>) -> i32 {
            match s {
                None => 0,
                Some(v) => v.bytes().fold(0i32, |h, b| h.wrapping_mul(31).wrapping_add(b as i32)),
            }
        }
        let mut result = 1i32;
        result = 31i32.wrapping_mul(result).wrapping_add(str_hash(&self.access_key));
        result = 31i32.wrapping_mul(result).wrapping_add(str_hash(&self.secret_key));
        result = 31i32.wrapping_mul(result).wrapping_add(str_hash(&self.signature));
        state.write_i32(result);
    }
}

impl std::fmt::Display for SessionCredentials {
    /// Java: `toString`（158-162 行）：
    /// `"SessionCredentials [accessKey=..., secretKey=..., signature=..., SecurityToken=...]"`。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SessionCredentials [accessKey={}, secretKey={}, signature={}, SecurityToken={}]",
            self.access_key.as_deref().unwrap_or("null"),
            self.secret_key.as_deref().unwrap_or("null"),
            self.signature.as_deref().unwrap_or("null"),
            self.security_token.as_deref().unwrap_or("null")
        )
    }
}

/// `key=value` 行解析（`update_content` 的输入形态；空白/`#` 注释行跳过）。
pub fn parse_properties(content: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        if let Some(idx) = line.find('=') {
            map.insert(line[..idx].trim().to_string(), line[idx + 1..].trim().to_string());
        }
    }
    map
}

/// Java: `AclUtils.getAclRPCHook` 的 fastjson 形态被排除（见包注记）后，
/// 调用方直给 access/secret 的构造入口；空值即 ACL 未启用（复刻
/// `AclUtils.java:295-300` 的 `isBlank → return null`）。
pub fn acl_hook_credentials(
    access_key: Option<&str>,
    secret_key: Option<&str>,
) -> Result<SessionCredentials, AclException> {
    match (access_key, secret_key) {
        (Some(ak), Some(sk)) => {
            if ak.trim().is_empty() {
                return Err(AclException::message("AccessKey or secretKey is blank, the acl is not enabled."));
            }
            if sk.trim().is_empty() {
                return Err(AclException::message("AccessKey or secretKey is blank, the acl is not enabled."));
            }
            Ok(SessionCredentials::new(ak, sk))
        }
        _ => Err(AclException::message("Cannot find conf data, acl isn't be enabled.")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_session_credentials_update_trims() {
        // Java: `updateContent`（64-82 行）逐键 trim。
        let mut c = SessionCredentials::default();
        c.update_content(&parse_properties("AccessKey = ak1 \nSecretKey=sk1\n# c\n\nSecurityToken=tok\n"));
        assert_eq!(c.access_key.as_deref(), Some("ak1"));
        assert_eq!(c.secret_key.as_deref(), Some("sk1"));
        assert_eq!(c.security_token.as_deref(), Some("tok"));
    }

    #[test]
    fn d6_session_credentials_eq_ignores_token() {
        // Java: `equals`（128-156 行）不比较 securityToken。
        let a = SessionCredentials::with_token("a", "s", "t1");
        let b = SessionCredentials::with_token("a", "s", "t2");
        assert_eq!(a, b);
        let mut c = b.clone();
        c.set_signature("sig");
        assert_ne!(a, c);
        assert_eq!(
            format!("{}", SessionCredentials::new("a", "s")),
            "SessionCredentials [accessKey=a, secretKey=s, signature=null, SecurityToken=null]"
        );
    }
}
