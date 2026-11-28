//! Java: `acl/common/Permission.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-114 行）。

use super::acl_constants;
use super::acl_exception::AclException;
use super::plain_access_resource::PlainAccessResource;

/// Java: `DENY = 1`（`Permission.java:28`）。
pub const DENY: u8 = 1;
/// Java: `ANY = 1 << 1`（29 行）。
pub const ANY: u8 = 1 << 1;
/// Java: `PUB = 1 << 2`（30 行）。
pub const PUB: u8 = 1 << 2;
/// Java: `SUB = 1 << 3`（31 行）。
pub const SUB: u8 = 1 << 3;

/// Java: `ADMIN_CODE`（33-46 行）：`UPDATE_AND_CREATE_TOPIC/UPDATE_BROKER_CONFIG/`
/// `DELETE_TOPIC_IN_BROKER/UPDATE_AND_CREATE_SUBSCRIPTIONGROUP/DELETE_SUBSCRIPTIONGROUP`。
/// 码值锚定 `common/protocol/RequestCode.java`（tag 内 30/36/117/95/104 行）：
/// 17/25/215/200/207；此处直引本树 `RequestCode` 同值变体。
pub fn is_admin_code(code: i32) -> bool {
    use crate::remoting::command::RequestCode::*;
    matches!(
        code,
        x if x == UpdateAndCreateTopic as i32
            || x == UpdateBrokerConfig as i32
            || x == DeleteTopicInBroker as i32
            || x == UpdateAndCreateSubscriptionGroup as i32
            || x == DeleteSubscriptionGroup as i32
    )
}

/// Java: `checkPermission(byte neededPerm, byte ownedPerm)`（48-56 行）。
pub fn check_permission(needed_perm: u8, owned_perm: u8) -> bool {
    // Java:48-56 顺序 if（DENY → ANY → 位与），非 early-return。
    if (owned_perm & DENY) > 0 {
        return false;
    }
    if (needed_perm & ANY) > 0 {
        return ((owned_perm & PUB) > 0) || ((owned_perm & SUB) > 0);
    }
    (needed_perm & owned_perm) > 0
}

/// Java: `parsePermFromString(String permString)`（58-75 行）。
pub fn parse_perm_from_string(perm_string: Option<&str>) -> u8 {
    match perm_string {
        None => DENY,
        Some(s) => match s.trim() {
            acl_constants::PUB => PUB,
            acl_constants::SUB => SUB,
            acl_constants::PUB_SUB | acl_constants::SUB_PUB => PUB | SUB,
            acl_constants::DENY => DENY,
            _ => DENY,
        },
    }
}

/// Java: `parseResourcePerms(PlainAccessResource, Boolean isTopic, List resources)`
///（77-91 行）。
pub fn parse_resource_perms(
    resource: &mut PlainAccessResource,
    is_topic: bool,
    resources: &[String],
) -> Result<(), AclException> {
    if resources.is_empty() {
        return Ok(());
    }
    for item in resources {
        let parts: Vec<&str> = item.split('=').collect();
        if parts.len() == 2 {
            let name = parts[0].trim();
            let name = if is_topic {
                Some(name.to_string())
            } else {
                PlainAccessResource::get_retry_topic(Some(name))
            };
            resource.add_resource_and_perm(name.as_deref(), parse_perm_from_string(Some(parts[1].trim())));
        } else {
            return Err(AclException::message(format!(
                "Parse resource permission failed for {}:{}",
                if is_topic { "topic" } else { "group" },
                item
            )));
        }
    }
    Ok(())
}

/// Java: `checkResourcePerms(List resources)`（92-110 行）。
pub fn check_resource_perms(resources: &[String]) -> Result<(), AclException> {
    if resources.is_empty() {
        return Ok(());
    }
    for item in resources {
        let parts: Vec<&str> = item.split('=').collect();
        if parts.len() != 2 {
            return Err(AclException::message(format!(
                "Parse Resource format error for {}.\nThe expected resource format is 'Res=Perm'. For example: topicA=SUB",
                item
            )));
        }
        if acl_constants::DENY != parts[1].trim()
            && DENY == parse_perm_from_string(Some(parts[1].trim()))
        {
            return Err(AclException::message(format!(
                "Parse resource permission error for {}.\nThe expected permissions are 'SUB' or 'PUB' or 'SUB|PUB' or 'PUB|SUB'.",
                item
            )));
        }
    }
    Ok(())
}

/// Java: `needAdminPerm(Integer code)`（112-114 行）。
pub fn need_admin_perm(code: i32) -> bool {
    is_admin_code(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_permission_vectors_match_java_test() {
        // Java: `PermissionTest.fromStringGetPermissionTest/checkPermissionTest`。
        assert_eq!(parse_perm_from_string(Some("PUB")), PUB);
        assert_eq!(parse_perm_from_string(Some("SUB")), SUB);
        assert_eq!(parse_perm_from_string(Some("PUB|SUB")), PUB | SUB);
        assert_eq!(parse_perm_from_string(Some("SUB|PUB")), PUB | SUB);
        assert_eq!(parse_perm_from_string(Some("DENY")), DENY);
        assert_eq!(parse_perm_from_string(Some("1")), DENY);
        assert_eq!(parse_perm_from_string(None), DENY);
        assert!(!check_permission(DENY, DENY));
        assert!(check_permission(PUB, PUB));
        assert!(!check_permission(PUB, SUB));
        assert!(check_permission(ANY, PUB | SUB));
    }

    #[test]
    fn d6_permission_resource_perms() {
        let mut r = PlainAccessResource::default();
        parse_resource_perms(&mut r, true, &["topicA=SUB".to_string()]).unwrap();
        parse_resource_perms(&mut r, false, &["groupA=PUB".to_string()]).unwrap();
        let perms = r.resource_perm_map().unwrap();
        assert_eq!(perms.get("topicA"), Some(&SUB));
        assert_eq!(perms.get("%RETRY%groupA"), Some(&PUB));
        assert!(parse_resource_perms(&mut r, true, &["bad".to_string()]).is_err());
        assert!(check_resource_perms(&["topicA=SUB".to_string()]).is_ok());
        assert!(check_resource_perms(&["topicA=BAD".to_string()]).is_err());
        assert!(check_resource_perms(&["bad".to_string()]).is_err());
    }
}
