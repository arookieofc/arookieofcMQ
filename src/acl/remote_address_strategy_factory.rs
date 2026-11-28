//! Java: `acl/plain/RemoteAddressStrategyFactory.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-257 行）。
//!
//! OUR DEVIATIONS：`commons-validator InetAddressValidator`
//!（98/129/228 行）无 std 等价；`is_valid_inet4/inet6` 为手写字面量校验
//!（IPv4 四段 0-255；IPv6 1-8 组 1-4 位十六进制，`::` 至多一次）——已注。
//! 构造期非法统一 `Err(AclException)`（Java 各分支抛 `AclException`；
//! `analysis` 的 `Integer.valueOf` 非数字抛 `NumberFormatException`，
//! 此处经 `parse::<i64>().unwrap_or(-1)` 收敛为同族 scope 错 `Err`——已注；
//! `valueArray` 缺界的 `ArrayIndexOutOfBoundsException` 同理收敛为 `Err`——已注）。

use super::acl_exception::AclException;
use super::acl_utils;
use super::plain_access_resource::PlainAccessResource;
use super::remote_address_strategy::RemoteAddressStrategy;

/// Java: `getRemoteAddressStrategy(PlainAccessResource)`（37-39 行）。
pub fn strategy_for_resource(
    resource: &PlainAccessResource,
) -> Result<Box<dyn RemoteAddressStrategy>, AclException> {
    strategy_for_addr(resource.white_remote_address.as_deref().unwrap_or(""))
}

/// Java: `getRemoteAddressStrategy(String remoteAddr)`（41-75 行）：
/// 非法模式构造期抛 `AclException`（53/60/64/105/130 行），此处 `Err` 面出、
/// 调用方 `load` 以 `?` 中止装载（`PlainPermissionManager.java:83-84,92`）。
pub fn strategy_for_addr(
    remote_addr: &str,
) -> Result<Box<dyn RemoteAddressStrategy>, AclException> {
    // Java:42-44 `isBlank → BLANK`。
    if remote_addr.trim().is_empty() {
        return Ok(Box::new(BlankRemoteAddressStrategy));
    }
    // Java:45-47 全通配 → NULL 策略。
    if remote_addr == "*" || remote_addr == "*.*.*.*" || remote_addr == "*:*:*:*:*:*:*:*" {
        return Ok(Box::new(NullRemoteAddressStrategy));
    }
    // Java:48-67 `}` 结尾 → 多地址。
    if remote_addr.ends_with('}') {
        if acl_utils::is_colon(remote_addr) {
            let parts: Vec<&str> = remote_addr.split(':').collect();
            let last = parts.last().copied().unwrap_or("");
            // Java:52-53 非 `{` 前导 → 抛。
            if !last.starts_with('{') {
                return Err(AclException::message(format!(
                    "MultipleRemoteAddressStrategy netaddress examine scope Exception netaddress {}",
                    remote_addr
                )));
            }
            return Ok(Box::new(MultipleRemoteAddressStrategy::new(
                &acl_utils::get_addresses(remote_addr, last),
            )?));
        }
        let parts: Vec<&str> = remote_addr.split('.').collect();
        // Java:59-61 不足 4 段 → 抛。
        if parts.len() < 4 {
            return Err(AclException::message(format!(
                "MultipleRemoteAddressStrategy has got a/some wrong format IP(s) {}",
                remote_addr
            )));
        }
        let last = parts.last().copied().unwrap_or("");
        // Java:63-64 非 `{` 前导 → 抛。
        if !last.starts_with('{') {
            return Err(AclException::message(format!(
                "MultipleRemoteAddressStrategy netaddress examine scope Exception netaddress {}",
                remote_addr
            )));
        }
        return Ok(Box::new(MultipleRemoteAddressStrategy::new(
            &acl_utils::get_addresses(remote_addr, last),
        )?));
    }
    // Java:68-69 含 `,` → 多地址。
    if acl_utils::is_comma(remote_addr) {
        let parts: Vec<String> =
            remote_addr.split(',').map(|s| s.to_string()).collect();
        return Ok(Box::new(MultipleRemoteAddressStrategy::new(&parts)?));
    }
    // Java:70-71 含 `*`/`-` → 范围。
    if acl_utils::is_asterisk(remote_addr) || acl_utils::is_minus(remote_addr) {
        return Ok(Box::new(RangeRemoteAddressStrategy::new(remote_addr)?));
    }
    // Java:73 `OneRemoteAddressStrategy`（构造期非法抛，126-131 行）。
    Ok(Box::new(OneRemoteAddressStrategy::new(remote_addr)?))
}

/// Java: `NullRemoteAddressStrategy`（77-83 行）：恒匹配。
#[derive(Debug, Clone, Copy, Default)]
pub struct NullRemoteAddressStrategy;

impl RemoteAddressStrategy for NullRemoteAddressStrategy {
    fn is_match(&self, _resource: &PlainAccessResource) -> bool {
        true
    }
}

/// Java: `BlankRemoteAddressStrategy`（85-91 行）：恒不匹配。
#[derive(Debug, Clone, Copy, Default)]
pub struct BlankRemoteAddressStrategy;

impl RemoteAddressStrategy for BlankRemoteAddressStrategy {
    fn is_match(&self, _resource: &PlainAccessResource) -> bool {
        false
    }
}

/// Java: `MultipleRemoteAddressStrategy`（93-120 行）。
pub struct MultipleRemoteAddressStrategy {
    /// Java: `multipleSet`（95 行；`HashSet`→`BTreeSet`，D2/D4 冻结）。
    multiple_set: std::collections::BTreeSet<String>,
}

impl MultipleRemoteAddressStrategy {
    /// Java: `MultipleRemoteAddressStrategy(String[] strArray)`（97-108 行）：
    /// 非法地址抛 `AclException`（105 行）→ `Err`。
    pub fn new(addrs: &[String]) -> Result<Self, AclException> {
        let mut set = std::collections::BTreeSet::new();
        for netaddress in addrs {
            if is_valid_inet4_address(netaddress) {
                set.insert(netaddress.clone());
            } else if is_valid_inet6_address(netaddress) {
                set.insert(acl_utils::expand_ip(netaddress, 8));
            } else {
                return Err(AclException::message(format!(
                    "Netaddress examine Exception netaddress is {}",
                    netaddress
                )));
            }
        }
        Ok(Self { multiple_set: set })
    }
}

impl RemoteAddressStrategy for MultipleRemoteAddressStrategy {
    /// Java: `match`（110-119 行）：v6 白地址先 `expandIP(…, 8)` 再判包含。
    fn is_match(&self, resource: &PlainAccessResource) -> bool {
        let addr = resource.white_remote_address.as_deref().unwrap_or("");
        if is_valid_inet6_address(addr) {
            let expanded = acl_utils::expand_ip(addr, 8);
            return self.multiple_set.contains(&expanded);
        }
        self.multiple_set.contains(addr)
    }
}

/// Java: `OneRemoteAddressStrategy`（122-140 行）。
pub struct OneRemoteAddressStrategy {
    /// Java: `netaddress`（124 行）。
    netaddress: String,
}

impl OneRemoteAddressStrategy {
    /// Java: `OneRemoteAddressStrategy(String netaddress)`（126-131 行）：
    /// 非法抛 `AclException`（130 行）→ `Err`。
    pub fn new(netaddress: &str) -> Result<Self, AclException> {
        if !(is_valid_inet4_address(netaddress) || is_valid_inet6_address(netaddress)) {
            return Err(AclException::message(format!(
                "Netaddress examine Exception netaddress is {}",
                netaddress
            )));
        }
        Ok(Self { netaddress: netaddress.to_string() })
    }
}

impl RemoteAddressStrategy for OneRemoteAddressStrategy {
    /// Java: `match`（135-139 行）：双方 `expandIP(…,8).toUpperCase()` 后精确相等。
    fn is_match(&self, resource: &PlainAccessResource) -> bool {
        let other = resource.white_remote_address.as_deref().unwrap_or("");
        acl_utils::expand_ip(&self.netaddress, 8).to_uppercase()
            == acl_utils::expand_ip(other, 8).to_uppercase()
    }
}

/// Java: `RangeRemoteAddressStrategy`（142-256 行）。
#[derive(Debug, Clone, Default)]
pub struct RangeRemoteAddressStrategy {
    /// Java: `head`（144 行）。
    head: String,
    /// Java: `start/end/index`（146-150 行）。
    start: i64,
    end: i64,
    index: usize,
}

impl RangeRemoteAddressStrategy {
    /// Java: `RangeRemoteAddressStrategy(String remoteAddr)`（152-177 行）：
    /// 构造期 `AclException`（`verify`/scope 检查，159/169/186/193/208/214 行）
    /// → `Err`，调用方 `load` 以 `?` 中止装载。
    pub fn new(remote_addr: &str) -> Result<Self, AclException> {
        let mut s = Self::default();
        // Java:154-165 IPv6 分支。
        if acl_utils::is_colon(remote_addr) {
            acl_utils::ipv6_address_check(remote_addr).map_err(|_| {
                AclException::message(format!(
                    "Netaddress examine scope Exception netaddress is {}",
                    remote_addr
                ))
            })?;
            let parts: Vec<&str> = remote_addr.split(':').collect();
            for i in 1..parts.len() {
                if s.ipv6_analysis(&parts, i)? {
                    acl_utils::verify(remote_addr, s.index.saturating_sub(1))?;
                    let pre = acl_utils::v6ip_process(remote_addr);
                    s.index = pre.split(':').count();
                    s.head = pre;
                    break;
                }
            }
            return Ok(s);
        }
        // Java:166-176 IPv4 分支：逐项 `analysis(strArray, 1/2/3)`（顺序 if）。
        let parts: Vec<&str> = remote_addr.split('.').collect();
        if s.analysis(&parts, 1)? || s.analysis(&parts, 2)? || s.analysis(&parts, 3)? {
            acl_utils::verify(remote_addr, s.index.saturating_sub(1))?;
            let mut head = String::new();
            for j in 0..s.index {
                if let Some(p) = parts.get(j) {
                    head.push_str(p.trim());
                    head.push('.');
                }
            }
            s.head = head;
        }
        Ok(s)
    }

    /// Java: `analysis(String[] strArray, int index)`（179-197 行）。
    /// 前导 `-`（185-186 行）/ 越界（192-193 行）抛 → `Err`；
    /// `valueArray` 缺界（Java `ArrayIndexOutOfBoundsException`，单错误类型
    /// 无对应 → 同族 `Err` 收敛——见包头注记）。
    fn analysis(&mut self, parts: &[&str], index: usize) -> Result<bool, AclException> {
        let value = parts.get(index).copied().unwrap_or("").trim().to_string();
        self.index = index;
        // Java:182-183 `*` → [0,255]。
        if value == "*" {
            self.set_value(0, 255);
        } else if acl_utils::is_minus(&value) {
            // Java:184-195 `-` 前导/范围检查。
            if value.starts_with('-') {
                return Err(AclException::message(format!(
                    "RangeRemoteAddressStrategy netaddress examine scope Exception value {} ",
                    value
                )));
            }
            let segs: Vec<&str> = value.split('-').collect();
            if segs.len() < 2 {
                return Err(AclException::message(format!(
                    "RangeRemoteAddressStrategy netaddress examine scope Exception value {} ",
                    value
                )));
            }
            self.start = segs[0].parse::<i64>().unwrap_or(-1);
            self.end = segs[1].parse::<i64>().unwrap_or(-1);
            if !(acl_utils::is_scope_int(self.end)
                && acl_utils::is_scope_int(self.start)
                && self.start <= self.end)
            {
                return Err(AclException::message(format!(
                    "RangeRemoteAddressStrategy netaddress examine scope Exception start is {} , end is {}",
                    self.start, self.end
                )));
            }
        }
        Ok(self.end > 0)
    }

    /// Java: `ipv6Analysis(String[] strArray, int index)`（199-218 行，
    /// 错形同 `analysis`）。
    fn ipv6_analysis(&mut self, parts: &[&str], index: usize) -> Result<bool, AclException> {
        let value = parts.get(index).copied().unwrap_or("").trim().to_string();
        self.index = index;
        // Java:201-206 `*` → [0x0,0xffff]。
        if value == "*" {
            self.set_value(0, 0xffff);
        } else if acl_utils::is_minus(&value) {
            // Java:207-216。
            if value.starts_with('-') {
                return Err(AclException::message(format!(
                    "RangeRemoteAddressStrategy netaddress examine scope Exception value {} ",
                    value
                )));
            }
            let segs: Vec<&str> = value.split('-').collect();
            if segs.len() < 2 {
                return Err(AclException::message(format!(
                    "RangeRemoteAddressStrategy netaddress examine scope Exception value {} ",
                    value
                )));
            }
            self.start = i64::from_str_radix(segs[0], 16).unwrap_or(-1);
            self.end = i64::from_str_radix(segs[1], 16).unwrap_or(-1);
            if !(acl_utils::is_ipv6_scope_int(self.end)
                && acl_utils::is_ipv6_scope_int(self.start)
                && self.start <= self.end)
            {
                return Err(AclException::message(format!(
                    "RangeRemoteAddressStrategy netaddress examine scope Exception start is {} , end is {}",
                    self.start, self.end
                )));
            }
        }
        Ok(self.end > 0)
    }

    /// Java: `setValue(int start, int end)`（220-223 行）。
    fn set_value(&mut self, start: i64, end: i64) {
        self.start = start;
        self.end = end;
    }
}

impl RemoteAddressStrategy for RangeRemoteAddressStrategy {
    /// Java: `match`（225-255 行）：v4 按 `head` 前缀 + `index` 切段判区间；
    /// v6 展开大写后按 `5*index` 切 4 位十六进制判区间。
    fn is_match(&self, resource: &PlainAccessResource) -> bool {
        let addr = resource.white_remote_address.as_deref().unwrap_or("");
        // Java:228-243 IPv4 分支。
        if is_valid_inet4_address(addr) {
            if addr.starts_with(&self.head) {
                let value = if self.index == 3 {
                    addr[self.head.len()..].to_string()
                } else if self.index == 2 {
                    let end = addr.rfind('.').unwrap_or(addr.len());
                    addr[self.head.len()..end].to_string()
                } else {
                    let end = addr.rfind('.').unwrap_or(addr.len());
                    let end = addr[..end].rfind('.').unwrap_or(0);
                    if end <= self.head.len() {
                        return false;
                    }
                    addr[self.head.len()..end].to_string()
                };
                if let Ok(v) = value.parse::<i64>() {
                    if v >= self.start && v <= self.end {
                        return true;
                    }
                }
            }
            return false;
        }
        // Java:244-254 IPv6 分支。
        if is_valid_inet6_address(addr) {
            let expanded = acl_utils::expand_ip(addr, 8).to_uppercase();
            if expanded.starts_with(&self.head) {
                let from = 5 * self.index;
                if expanded.len() >= from + 4 {
                    if let Ok(v) = i64::from_str_radix(&expanded[from..from + 4], 16) {
                        if v >= self.start && v <= self.end {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }
}

/// 手写 IPv4 字面量校验（替代 `commons-validator`，见包注记）。
pub fn is_valid_inet4_address(addr: &str) -> bool {
    let parts: Vec<&str> = addr.split('.').collect();
    if parts.len() != 4 {
        return false;
    }
    for p in parts {
        if p.is_empty() || p.len() > 3 {
            return false;
        }
        if !p.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        match p.parse::<u32>() {
            Ok(v) => {
                if v > 255 {
                    return false;
                }
            }
            Err(_) => return false,
        }
    }
    true
}

/// 手写 IPv6 字面量校验（替代 `commons-validator`；`::` 至多压缩一次）。
pub fn is_valid_inet6_address(addr: &str) -> bool {
    if addr.is_empty() || addr.contains(":::") {
        return false;
    }
    let halves: Vec<&str> = addr.split("::").collect();
    if halves.len() > 2 {
        return false;
    }
    let check_group = |g: &str| -> bool {
        !g.is_empty() && g.len() <= 4 && g.bytes().all(|b| b.is_ascii_hexdigit())
    };
    if halves.len() == 2 {
        let (left, right) = (halves[0], halves[1]);
        let l: Vec<&str> = if left.is_empty() { Vec::new() } else { left.split(':').collect() };
        let r: Vec<&str> = if right.is_empty() { Vec::new() } else { right.split(':').collect() };
        if l.len() + r.len() > 7 {
            return false;
        }
        l.iter().all(|g| check_group(g)) && r.iter().all(|g| check_group(g))
    } else {
        let groups: Vec<&str> = addr.split(':').collect();
        groups.len() == 8 && groups.iter().all(|g| check_group(g))
    }
}

/// Java: `RemoteAddressStrategyFactory`（`RemoteAddressStrategyFactory.java:29-75`）：
/// `NULL_NET_ADDRESS_STRATEGY/BLANK_NET_ADDRESS_STRATEGY` 单例 + 分发。
/// Rust 侧为自由函数 `strategy_for_addr/strategy_for_resource`
///（工厂无状态；`getRemoteAddressStrategy(PlainAccessResource)` 37-39 行亦覆盖）。
#[derive(Debug, Clone, Copy, Default)]
pub struct RemoteAddressStrategyFactory;

impl RemoteAddressStrategyFactory {
    /// Java: `getRemoteAddressStrategy(PlainAccessResource)`（37-39 行）。
    pub fn for_resource(
        &self,
        resource: &PlainAccessResource,
    ) -> Result<Box<dyn RemoteAddressStrategy>, AclException> {
        strategy_for_resource(resource)
    }

    /// Java: `getRemoteAddressStrategy(String remoteAddr)`（41-75 行）。
    pub fn for_addr(
        &self,
        remote_addr: &str,
    ) -> Result<Box<dyn RemoteAddressStrategy>, AclException> {
        strategy_for_addr(remote_addr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn res(addr: &str) -> PlainAccessResource {
        let mut r = PlainAccessResource::new();
        r.white_remote_address = Some(addr.to_string());
        r
    }

    #[test]
    fn d6_remote_address_factory_dispatch() {
        // Java: `RemoteAddressStrategyFactory.java:41-75` 分发。
        assert!(strategy_for_addr("").unwrap().is_match(&res("1.2.3.4")) == false);
        assert!(strategy_for_addr("*").unwrap().is_match(&res("1.2.3.4")));
        assert!(strategy_for_addr("192.168.0.1").unwrap().is_match(&res("192.168.0.1")));
        assert!(!strategy_for_addr("192.168.0.1").unwrap().is_match(&res("192.168.0.2")));
        assert!(strategy_for_addr("192.168.0.*").unwrap().is_match(&res("192.168.0.55")));
        assert!(!strategy_for_addr("192.168.0.*").unwrap().is_match(&res("192.168.1.55")));
        assert!(strategy_for_addr("192.168.0.1-100").unwrap().is_match(&res("192.168.0.50")));
        assert!(!strategy_for_addr("192.168.0.1-100").unwrap().is_match(&res("192.168.0.101")));
        assert!(strategy_for_addr("192.168.1.1,192.168.1.2").unwrap().is_match(&res("192.168.1.2")));
        assert!(strategy_for_addr("192.168.1.{100,101}").unwrap().is_match(&res("192.168.1.101")));
    }

    #[test]
    fn d6_remote_address_factory_invalid_rejects() {
        // Java 构造期抛（`RemoteAddressStrategyFactory.java:53/60/64/105/130` 行）→ `Err`，
        // 调用方 `load` 以 `?` 中止装载（`PlainPermissionManager.java:83-84,92`）。
        // v4/v6 `{` 多地址：不足 4 段（60 行）/ 末段非 `{` 前导（53/64 行）。
        let err = strategy_for_addr("192.168.{100}").err().unwrap();
        assert!(format!("{}", err).contains("MultipleRemoteAddressStrategy"));
        let err = strategy_for_addr("192.168.1.2}").err().unwrap();
        assert!(format!("{}", err).contains("MultipleRemoteAddressStrategy"));
        let err = strategy_for_addr("2::5}").err().unwrap();
        assert!(format!("{}", err).contains("MultipleRemoteAddressStrategy"));
        // 多地址成员非法（105 行）。
        let err = strategy_for_addr("192.168.1.{100,999}").err().unwrap();
        assert!(format!("{}", err).contains("Netaddress examine Exception"));
        // 单地址非法（130 行）。
        let err = strategy_for_addr("999.999.999.999").err().unwrap();
        assert!(format!("{}", err).contains("Netaddress examine Exception"));
        // 范围越界（`RangeRemoteAddressStrategy.java` 等价 192-193 行）。
        let err = strategy_for_addr("192.168.0.1-300").err().unwrap();
        assert!(format!("{}", err).contains("RangeRemoteAddressStrategy"));
        // 范围前导 `-`（186 行）。
        let err = strategy_for_addr("192.168.0.-5").err().unwrap();
        assert!(format!("{}", err).contains("RangeRemoteAddressStrategy"));
        // 范围缺界（Java `ArrayIndexOutOfBoundsException`，同族 `Err` 收敛）。
        assert!(strategy_for_addr("192.168.0.5-").is_err());
        // v6 多地址成员非法（105 行）。
        assert!(strategy_for_addr("2::{zz}").is_err());
    }

    #[test]
    fn d6_inet_validators() {
        assert!(is_valid_inet4_address("192.168.0.1"));
        assert!(!is_valid_inet4_address("192.168.0.256"));
        assert!(!is_valid_inet4_address("192.168.0"));
        assert!(is_valid_inet6_address("2::1"));
        assert!(is_valid_inet6_address("2001:0db8:0000:0000:0000:0000:0000:0001"));
        assert!(!is_valid_inet6_address("2:::1"));
    }
}
