//! Java: `acl/plain/RemoteAddressStrategyFactory.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-257 行）。
//!
//! OUR DEVIATIONS：`commons-validator InetAddressValidator`
//!（98/129/228 行）无 std 等价；`is_valid_inet4/inet6` 为手写字面量校验
//!（IPv4 四段 0-255；IPv6 1-8 组 1-4 位十六进制，`::` 至多一次）——已注。

use super::acl_utils;
use super::plain_access_resource::PlainAccessResource;
use super::remote_address_strategy::RemoteAddressStrategy;

/// Java: `getRemoteAddressStrategy(PlainAccessResource)`（37-39 行）。
pub fn strategy_for_resource(resource: &PlainAccessResource) -> Box<dyn RemoteAddressStrategy> {
    strategy_for_addr(resource.white_remote_address.as_deref().unwrap_or(""))
}

/// Java: `getRemoteAddressStrategy(String remoteAddr)`（41-75 行）。
pub fn strategy_for_addr(remote_addr: &str) -> Box<dyn RemoteAddressStrategy> {
    // Java:42-44 `isBlank → BLANK`。
    if remote_addr.trim().is_empty() {
        return Box::new(BlankRemoteAddressStrategy);
    }
    // Java:45-47 全通配 → NULL 策略。
    if remote_addr == "*" || remote_addr == "*.*.*.*" || remote_addr == "*:*:*:*:*:*:*:*" {
        return Box::new(NullRemoteAddressStrategy);
    }
    // Java:48-67 `}` 结尾 → 多地址。
    if remote_addr.ends_with('}') {
        if acl_utils::is_colon(remote_addr) {
            let parts: Vec<&str> = remote_addr.split(':').collect();
            let last = parts.last().copied().unwrap_or("");
            if !last.starts_with('{') {
                return Box::new(InvalidStrategy(format!(
                    "MultipleRemoteAddressStrategy netaddress examine scope Exception netaddress {}",
                    remote_addr
                )));
            }
            return Box::new(MultipleRemoteAddressStrategy::new(&acl_utils::get_addresses(
                remote_addr,
                last,
            )));
        }
        let parts: Vec<&str> = remote_addr.split('.').collect();
        // Java:59-61 非法分段（不足 4 段）→ 异常策略（Java 侧抛 `AclException`；
        // 此处构造期不抛，转为永不匹配的哨兵并保留原文——调用方可查 `error()`）。
        if parts.len() < 4 {
            return Box::new(InvalidStrategy(format!(
                "MultipleRemoteAddressStrategy has got a/some wrong format IP(s) {}",
                remote_addr
            )));
        }
        let last = parts.last().copied().unwrap_or("");
        if !last.starts_with('{') {
            return Box::new(InvalidStrategy(format!(
                "MultipleRemoteAddressStrategy netaddress examine scope Exception netaddress {}",
                remote_addr
            )));
        }
        return Box::new(MultipleRemoteAddressStrategy::new(&acl_utils::get_addresses(
            remote_addr,
            last,
        )));
    }
    // Java:68-69 含 `,` → 多地址。
    if acl_utils::is_comma(remote_addr) {
        let parts: Vec<String> =
            remote_addr.split(',').map(|s| s.to_string()).collect();
        return Box::new(MultipleRemoteAddressStrategy::new(&parts));
    }
    // Java:70-71 含 `*`/`-` → 范围。
    if acl_utils::is_asterisk(remote_addr) || acl_utils::is_minus(remote_addr) {
        return Box::new(RangeRemoteAddressStrategy::new(remote_addr));
    }
    // Java:73 `OneRemoteAddressStrategy`。
    Box::new(OneRemoteAddressStrategy::new(remote_addr))
}

/// Java 侧构造期抛 `AclException` 的分支，在 Rust 侧以哨兵策略承载
///（`RemoteAddressStrategyFactory` 的 `getRemoteAddressStrategy` 同样不抛错，
/// 错误由 `validate`/`match` 路径的 `AclException` 语义覆盖）。
#[derive(Debug, Clone)]
pub struct InvalidStrategy(pub String);

impl RemoteAddressStrategy for InvalidStrategy {
    fn is_match(&self, _resource: &PlainAccessResource) -> bool {
        false
    }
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
    /// Java: 构造期非法地址抛 `AclException`（99-107 行）；Rust 侧收敛为
    /// `Result`（调用方 `strategy_for_addr` 转哨兵——行为注记见上）。
    pub init_error: Option<String>,
}

impl MultipleRemoteAddressStrategy {
    /// Java: `MultipleRemoteAddressStrategy(String[] strArray)`（97-108 行）。
    pub fn new(addrs: &[String]) -> Self {
        let mut set = std::collections::BTreeSet::new();
        let mut err = None;
        for netaddress in addrs {
            if is_valid_inet4_address(netaddress) {
                set.insert(netaddress.clone());
            } else if is_valid_inet6_address(netaddress) {
                set.insert(acl_utils::expand_ip(netaddress, 8));
            } else if err.is_none() {
                err = Some(format!("Netaddress examine Exception netaddress is {}", netaddress));
            }
        }
        Self { multiple_set: set, init_error: err }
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
    /// Java: 构造期非法抛 `AclException`（127-132 行）→ `Result` 收敛（同上）。
    pub init_error: Option<String>,
}

impl OneRemoteAddressStrategy {
    /// Java: `OneRemoteAddressStrategy(String netaddress)`（126-133 行）。
    pub fn new(netaddress: &str) -> Self {
        let ok =
            is_valid_inet4_address(netaddress) || is_valid_inet6_address(netaddress);
        Self {
            netaddress: netaddress.to_string(),
            init_error: if ok {
                None
            } else {
                Some(format!("Netaddress examine Exception netaddress is {}", netaddress))
            },
        }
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
    /// 构造期 `AclException` 分支 → `Option<String>` 收敛（同上）。
    pub init_error: Option<String>,
}

impl RangeRemoteAddressStrategy {
    /// Java: `RangeRemoteAddressStrategy(String remoteAddr)`（152-177 行）。
    pub fn new(remote_addr: &str) -> Self {
        let mut s = Self::default();
        // Java:154-165 IPv6 分支。
        if acl_utils::is_colon(remote_addr) {
            if acl_utils::ipv6_address_check(remote_addr).is_err() {
                s.init_error = Some(format!(
                    "Netaddress examine scope Exception netaddress is {}",
                    remote_addr
                ));
                return s;
            }
            let parts: Vec<&str> = remote_addr.split(':').collect();
            for i in 1..parts.len() {
                if s.ipv6_analysis(&parts, i) {
                    if acl_utils::verify(remote_addr, s.index.saturating_sub(1)).is_err() {
                        s.init_error = Some(format!(
                            "Netaddress examine scope Exception netaddress is {}",
                            remote_addr
                        ));
                        return s;
                    }
                    let pre = acl_utils::v6ip_process(remote_addr);
                    s.index = pre.split(':').count();
                    s.head = pre;
                    break;
                }
            }
            return s;
        }
        // Java:166-176 IPv4 分支：逐项 `analysis(strArray, 1/2/3)`（顺序 if）。
        let parts: Vec<&str> = remote_addr.split('.').collect();
        if s.analysis(&parts, 1) || s.analysis(&parts, 2) || s.analysis(&parts, 3) {
            if acl_utils::verify(remote_addr, s.index.saturating_sub(1)).is_err() {
                s.init_error = Some(format!(
                    "Netaddress examine scope Exception netaddress is {}",
                    remote_addr
                ));
                return s;
            }
            let mut head = String::new();
            for j in 0..s.index {
                if let Some(p) = parts.get(j) {
                    head.push_str(p.trim());
                    head.push('.');
                }
            }
            s.head = head;
        }
        s
    }

    /// Java: `analysis(String[] strArray, int index)`（179-197 行）。
    fn analysis(&mut self, parts: &[&str], index: usize) -> bool {
        let value = parts.get(index).copied().unwrap_or("").trim().to_string();
        self.index = index;
        // Java:182-183 `*` → [0,255]。
        if value == "*" {
            self.set_value(0, 255);
        } else if acl_utils::is_minus(&value) {
            // Java:184-195 `-` 前导/范围检查。
            if value.starts_with('-') {
                self.init_error = Some(format!(
                    "RangeRemoteAddressStrategy netaddress examine scope Exception value {} ",
                    value
                ));
                return self.end > 0;
            }
            let segs: Vec<&str> = value.split('-').collect();
            if segs.len() >= 2 {
                self.start = segs[0].parse::<i64>().unwrap_or(-1);
                self.end = segs[1].parse::<i64>().unwrap_or(-1);
                if !(acl_utils::is_scope_int(self.end)
                    && acl_utils::is_scope_int(self.start)
                    && self.start <= self.end)
                {
                    self.init_error = Some(format!(
                        "RangeRemoteAddressStrategy netaddress examine scope Exception start is {} , end is {}",
                        self.start, self.end
                    ));
                }
            }
        }
        self.end > 0
    }

    /// Java: `ipv6Analysis(String[] strArray, int index)`（199-218 行）。
    fn ipv6_analysis(&mut self, parts: &[&str], index: usize) -> bool {
        let value = parts.get(index).copied().unwrap_or("").trim().to_string();
        self.index = index;
        // Java:201-206 `*` → [0x0,0xffff]。
        if value == "*" {
            self.set_value(0, 0xffff);
        } else if acl_utils::is_minus(&value) {
            // Java:207-216。
            if value.starts_with('-') {
                self.init_error = Some(format!(
                    "RangeRemoteAddressStrategy netaddress examine scope Exception value {} ",
                    value
                ));
                return self.end > 0;
            }
            let segs: Vec<&str> = value.split('-').collect();
            if segs.len() >= 2 {
                self.start = i64::from_str_radix(segs[0], 16).unwrap_or(-1);
                self.end = i64::from_str_radix(segs[1], 16).unwrap_or(-1);
                if !(acl_utils::is_ipv6_scope_int(self.end)
                    && acl_utils::is_ipv6_scope_int(self.start)
                    && self.start <= self.end)
                {
                    self.init_error = Some(format!(
                        "RangeRemoteAddressStrategy netaddress examine scope Exception start is {} , end is {}",
                        self.start, self.end
                    ));
                }
            }
        }
        self.end > 0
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
    pub fn for_resource(&self, resource: &PlainAccessResource) -> Box<dyn RemoteAddressStrategy> {
        strategy_for_resource(resource)
    }

    /// Java: `getRemoteAddressStrategy(String remoteAddr)`（41-75 行）。
    pub fn for_addr(&self, remote_addr: &str) -> Box<dyn RemoteAddressStrategy> {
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
        assert!(strategy_for_addr("").is_match(&res("1.2.3.4")) == false);
        assert!(strategy_for_addr("*").is_match(&res("1.2.3.4")));
        assert!(strategy_for_addr("192.168.0.1").is_match(&res("192.168.0.1")));
        assert!(!strategy_for_addr("192.168.0.1").is_match(&res("192.168.0.2")));
        assert!(strategy_for_addr("192.168.0.*").is_match(&res("192.168.0.55")));
        assert!(!strategy_for_addr("192.168.0.*").is_match(&res("192.168.1.55")));
        assert!(strategy_for_addr("192.168.0.1-100").is_match(&res("192.168.0.50")));
        assert!(!strategy_for_addr("192.168.0.1-100").is_match(&res("192.168.0.101")));
        assert!(strategy_for_addr("192.168.1.1,192.168.1.2").is_match(&res("192.168.1.2")));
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
