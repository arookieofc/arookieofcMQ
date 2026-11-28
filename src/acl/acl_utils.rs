//! Java: `acl/common/AclUtils.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-303 行）。
//!
//! OUR DEVIATIONS：
//! - `UtilAll.bytes2string`（`UtilAll.java:255-263`，`hash` 用）：本树未建模，
//!   此处以小写 hex 直写（`FileWatchService` 侧仅做相等比较，行为等价——已注）。
//! - `getYamlDataObject/writeDataObject`（239-275 行，snakeyaml）：
//!   `yaml` 子模块为 std-only 最小子集（见包注记）；`getAclRPCHook`
//!   （277-301 行，fastjson）的空/blank 分支收敛为
//!   `session_credentials::acl_hook_credentials`——已注。

use std::collections::BTreeMap;

use super::acl_exception::AclException;
use super::acl_signer;
use super::session_credentials::SIGNATURE;
use super::signing_algorithm::SigningAlgorithm;
use crate::remoting::command::RemotingCommand;

/// Java: `combineRequestContent(RemotingCommand request, SortedMap fieldsMap)`
///（`AclUtils.java:42-55`）：拼接全部非 `Signature` 字段值 + body；异常转
/// `RuntimeException("Incompatible exception.")`。
pub fn combine_request_content(
    request: &RemotingCommand,
    fields_map: &BTreeMap<String, String>,
) -> Result<Vec<u8>, AclException> {
    let mut sb = String::new();
    for (key, value) in fields_map {
        if SIGNATURE != key {
            sb.push_str(value);
        }
    }
    let body = request.body.clone().unwrap_or_default();
    Ok(combine_bytes(sb.as_bytes(), &body))
}

/// Java: `combineBytes(byte[] b1, byte[] b2)`（57-65 行）：任一 null 视为空。
pub fn combine_bytes(b1: &[u8], b2: &[u8]) -> Vec<u8> {
    let mut total = Vec::with_capacity(b1.len() + b2.len());
    total.extend_from_slice(b1);
    total.extend_from_slice(b2);
    total
}

/// Java: `calSignature(byte[] data, String secretKey)`（67-70 行）。
pub fn cal_signature(data: &[u8], secret_key: &str) -> Result<String, AclException> {
    acl_signer::cal_signature(data, secret_key, SigningAlgorithm::default_algorithm())
}

/// Java: `isAsterisk`（173-175 行）。
pub fn is_asterisk(s: &str) -> bool {
    s.contains('*')
}

/// Java: `isComma`（177-179 行）。
pub fn is_comma(s: &str) -> bool {
    s.contains(',')
}

/// Java: `isMinus`（181-183 行）。
pub fn is_minus(s: &str) -> bool {
    s.contains('-')
}

/// Java: `isColon`（161-163 行）。
pub fn is_colon(s: &str) -> bool {
    s.contains(':')
}

/// Java: `isScope(String num)`（165-167 行）：`Integer.valueOf(num.trim())`
///（`i32` 十进制）。非数字/超 `i32` 界抛 `NumberFormatException`（非受检，
/// 原样上抛）；Rust 侧收敛为 `Err`（`NumberFormatException` 文式
/// `For input string: "…"` 保留——调用方 `?` 上抛）。
pub fn is_scope_str(num: &str) -> Result<bool, AclException> {
    let trimmed = num.trim();
    match trimmed.parse::<i32>() {
        Ok(v) => Ok(is_scope_int(v as i64)),
        Err(_) => Err(AclException::message(format!("For input string: \"{}\"", trimmed))),
    }
}

/// Java: `isScope(int num)`（169-171 行）：`0 <= num <= 255`。
pub fn is_scope_int(num: i64) -> bool {
    num >= 0 && num <= 255
}

/// Java: `isIPv6Scope(int num)`（201-205 行）：`0x0 <= num <= 0xffff`。
pub fn is_ipv6_scope_int(num: i64) -> bool {
    num >= 0x0 && num <= 0xffff
}

/// Java: `isScope(String[] num, int index)`（148-159 行；空 if 体逐项复刻）。
/// 内层 `isScope(String)` 的 `NumberFormatException` 原样上抛 → 此处 `?`。
pub fn is_scope_parts(num: &[&str], index: usize) -> Result<bool, AclException> {
    if num.len() <= index {
        // Java:148-150 空 if ——逐项复刻（无操作，继续下循环）。
    }
    for i in 0..index {
        if i >= num.len() {
            return Ok(false);
        }
        if !is_scope_str(num[i])? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Java: `isIPv6Scope(String[] num, int index)`（186-199 行）。
pub fn is_ipv6_scope_parts(num: &[&str], index: usize) -> bool {
    for i in 0..index {
        if i >= num.len() {
            return false;
        }
        let value = match i64::from_str_radix(num[i].trim(), 16) {
            Ok(v) => v,
            Err(_) => return false,
        };
        if !is_ipv6_scope_int(value) {
            return false;
        }
    }
    true
}

/// Java: `isScope(String netaddress, int index)`（132-146 行）：
/// 含 `:` 按 IPv6 展开后判前 `index` 段十六进制域，否则按 `.` 切分判 4 段。
/// v4 数字段的 `NumberFormatException` 原样上抛 → 此处 `?`
///（v6 十六进制段的 `NumberFormatException` Java 侧 `catch` 转 `false`，
/// 见 `is_ipv6_scope_parts`——已注）。
pub fn is_scope(netaddress: &str, index: usize) -> Result<bool, AclException> {
    if is_colon(netaddress) {
        let expanded = expand_ip(netaddress, 8);
        let parts: Vec<&str> = expanded.split(':').collect();
        return Ok(is_ipv6_scope_parts(&parts, index));
    }
    let parts: Vec<&str> = netaddress.split('.').collect();
    if parts.len() != 4 {
        return Ok(false);
    }
    is_scope_parts(&parts, index)
}

/// Java: `verify(String netaddress, int index)`（116-120 行）。
pub fn verify(netaddress: &str, index: usize) -> Result<(), AclException> {
    if !is_scope(netaddress, index)? {
        return Err(AclException::message(format!(
            "Netaddress examine scope Exception netaddress is {}",
            netaddress
        )));
    }
    Ok(())
}

/// Java: `getAddresses(String netaddress, String partialAddress)`（122-130 行）。
pub fn get_addresses(netaddress: &str, partial_address: &str) -> Vec<String> {
    let inner = &partial_address[1..partial_address.len() - 1];
    let address = &netaddress[..netaddress.find('{').unwrap_or(netaddress.len())];
    inner.split(',').map(|p| format!("{}{}", address, p)).collect()
}

/// Java: `expandIP(String netaddress, int part)`（207-237 行）：
/// 大写 → `::` 按 `part` 补 `:` → 每段左补 `0` 至 4 宽 → `:` 连接。
pub fn expand_ip(netaddress: &str, part: usize) -> String {
    let netaddress = netaddress.to_uppercase();
    // Java:210-218 `::` 展开。
    let separator_count = netaddress.matches(':').count();
    let mut expanded = netaddress;
    let pad_count = part.saturating_sub(separator_count);
    if pad_count > 0 {
        let mut pad_str = String::from(":");
        for _ in 0..pad_count {
            pad_str.push(':');
        }
        expanded = expanded.replacen("::", &pad_str, 1);
    }
    // Java:221-226 每段左补 0（`splitPreserveAllTokens` 保留空段）。
    let parts: Vec<String> = expanded
        .split(':')
        .map(|s| {
            if s.len() < 4 {
                format!("{:0>4}", s)
            } else {
                s.to_string()
            }
        })
        .collect();
    // Java:229-236 输出。
    parts.join(":")
}

/// Java: `v6ipProcess(String netaddress)`（96-114 行）。
pub fn v6ip_process(netaddress: &str) -> String {
    let asterisk = is_asterisk(netaddress);
    let minus = is_minus(netaddress);
    let (part, sub): (usize, &str) = if asterisk && minus {
        let last = netaddress.rfind(':').unwrap_or(netaddress.len());
        let second = netaddress[..last].rfind(':').unwrap_or(0);
        (6, &netaddress[..second])
    } else if !asterisk && !minus {
        (8, netaddress)
    } else {
        (7, &netaddress[..netaddress.rfind(':').unwrap_or(netaddress.len())])
    };
    expand_ip(sub, part)
}

/// Java: `IPv6AddressCheck(String netaddress)`（72-94 行）。
pub fn ipv6_address_check(netaddress: &str) -> Result<(), AclException> {
    let err = || AclException::message(format!("Netaddress examine scope Exception netaddress is {}", netaddress));
    if is_asterisk(netaddress) || is_minus(netaddress) {
        let asterisk = netaddress.find('*');
        let minus = netaddress.find('-');
        // Java:77-79 `*` 若存在必须在末尾。
        if let Some(a) = asterisk {
            if a != netaddress.len() - 1 {
                return Err(err());
            }
        }
        // Java:82-92 `-` 位置相对最后/倒数第二个 `:` 的约束。
        if let Some(m) = minus {
            match asterisk {
                None => {
                    if m <= netaddress.rfind(':').unwrap_or(0) {
                        return Err(err());
                    }
                }
                Some(_) => {
                    let last = netaddress.rfind(':').unwrap_or(0);
                    let prev = netaddress[..last].rfind(':').map(|i| i).unwrap_or(0);
                    if m <= prev {
                        return Err(err());
                    }
                }
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// 最小 YAML 子集（std-only，替代 snakeyaml；仅覆盖 plain_acl.yml 形态）
// ---------------------------------------------------------------------------

/// YAML 值子集：标量串 / 标量列表 / 映射 / 映射列表。
#[derive(Debug, Clone, PartialEq)]
pub enum YamlValue {
    /// 标量（字符串；`true/false`/数字保持原文，由调用方解释）。
    Scalar(String),
    /// `key:` 下的 `- item` 标量列表。
    Seq(Vec<String>),
    /// `key:` 下的缩进映射。
    Map(BTreeMap<String, YamlValue>),
    /// `key:` 下的 `- k: v` 映射列表。
    MapSeq(Vec<BTreeMap<String, YamlValue>>),
}

impl YamlValue {
    /// 标量取值（去一层单/双引号）。
    pub fn as_scalar(&self) -> Option<&str> {
        match self {
            YamlValue::Scalar(s) => Some(s),
            _ => None,
        }
    }
}

fn unquote(s: &str) -> String {
    let t = s.trim();
    if t.len() >= 2 {
        let b = t.as_bytes();
        if (b[0] == b'\'' && b[t.len() - 1] == b'\'') || (b[0] == b'"' && b[t.len() - 1] == b'"') {
            return t[1..t.len() - 1].to_string();
        }
    }
    t.to_string()
}

fn indent_of(line: &str) -> usize {
    line.bytes().take_while(|&b| b == b' ').count()
}

/// 解析 `plain_acl.yml` 形态的最小 YAML 子集（顶层映射；值可为标量、
/// `- item` 列表、`- k: v…` 映射列表或嵌套映射；`#` 注释与空行跳过）。
/// 行号 1 基（`AclUtils.java:239-257` 的 `loadAs` 语义：文件缺失 → `Ok(None)`）。
pub fn parse_yaml_mapping(content: &str) -> BTreeMap<String, YamlValue> {
    let lines: Vec<&str> = content.lines().collect();
    let mut idx = 0;
    parse_block(&lines, &mut idx, 0)
}

fn parse_block(lines: &[&str], idx: &mut usize, base: usize) -> BTreeMap<String, YamlValue> {
    let mut map = BTreeMap::new();
    while *idx < lines.len() {
        let line = lines[*idx];
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            *idx += 1;
            continue;
        }
        let ind = indent_of(line);
        if ind < base {
            break;
        }
        if ind > base || trimmed.starts_with("- ") || trimmed == "-" {
            break;
        }
        if let Some(ci) = trimmed.find(':') {
            let key = trimmed[..ci].trim().to_string();
            let rest = trimmed[ci + 1..].trim();
            *idx += 1;
            if !rest.is_empty() {
                map.insert(key, YamlValue::Scalar(unquote(rest)));
                continue;
            }
            // 空值：看后续块。同缩进 `- ` 序列项亦归属该键
            //（`plain_acl.yml` 通行写法：`key:` 与 `- item` 皆顶格）——已注。
            let mut peek = *idx;
            while peek < lines.len()
                && (lines[peek].trim().is_empty() || lines[peek].trim().starts_with('#'))
            {
                peek += 1;
            }
            if peek >= lines.len() || indent_of(lines[peek]) < ind {
                map.insert(key, YamlValue::Scalar(String::new()));
                continue;
            }
            let peek_trim = lines[peek].trim();
            let peek_ind = indent_of(lines[peek]);
            if peek_ind == ind && !(peek_trim.starts_with("- ") || peek_trim == "-") {
                // 同级后续键：本键值空（下轮循环解析之）。
                map.insert(key, YamlValue::Scalar(String::new()));
                continue;
            }
            if peek_trim.starts_with("- ") || peek_trim == "-" {
                map.insert(key, YamlValue::MapSeq(parse_seq(lines, idx, peek_ind)));
            } else {
                map.insert(key, YamlValue::Map(parse_block(lines, idx, peek_ind)));
            }
        } else {
            *idx += 1;
        }
    }
    map
}

fn parse_seq(lines: &[&str], idx: &mut usize, base: usize) -> Vec<BTreeMap<String, YamlValue>> {
    // 仅映射列表由此进入；纯标量列表由调用方 `parse_scalar_seq` 处理。
    // 为保持单一入口，此处同时收集两种形态：标量项以 "" 键承载。
    let mut out: Vec<BTreeMap<String, YamlValue>> = Vec::new();
    while *idx < lines.len() {
        let line = lines[*idx];
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            *idx += 1;
            continue;
        }
        if indent_of(line) != base || (!trimmed.starts_with("- ") && trimmed != "-") {
            break;
        }
        let item = trimmed[1..].trim();
        *idx += 1;
        let mut m = BTreeMap::new();
        if item.is_empty() {
            // `-` 独占一行：后续更深缩进为该映射体。
            let body = parse_block(lines, idx, base + 2);
            m.extend(body);
        } else if let Some(ci) = item.find(':') {
            m.insert(item[..ci].trim().to_string(), YamlValue::Scalar(unquote(item[ci + 1..].trim())));
            // 同级后续缩进行（`secretKey…` 等）并入同一映射。
            while *idx < lines.len() {
                let l2 = lines[*idx];
                let t2 = l2.trim();
                if t2.is_empty() || t2.starts_with('#') {
                    *idx += 1;
                    continue;
                }
                if indent_of(l2) <= base || t2.starts_with("- ") || t2 == "-" {
                    break;
                }
                if let Some(c2) = t2.find(':') {
                    let k2 = t2[..c2].trim().to_string();
                    let r2 = t2[c2 + 1..].trim();
                    *idx += 1;
                    if r2.is_empty() {
                        let mut peek = *idx;
                        while peek < lines.len()
                            && (lines[peek].trim().is_empty()
                                || lines[peek].trim().starts_with('#'))
                        {
                            peek += 1;
                        }
                        // 同级 `- ` 序列亦归属（`topicPerms:` 与 `- topicA=DENY`
                        // 同缩进的通行写法）；更浅层归外层，不吞兄弟项——已注。
                        let peek_is_child = peek < lines.len()
                            && (indent_of(lines[peek]) > indent_of(l2)
                                || (indent_of(lines[peek]) == indent_of(l2)
                                    && (lines[peek].trim().starts_with("- ")
                                        || lines[peek].trim() == "-")));
                        if peek_is_child {
                            let ci2 = indent_of(lines[peek]);
                            if lines[peek].trim().starts_with("- ")
                                || lines[peek].trim() == "-"
                            {
                                // 判纯标量或映射列表：看首项是否含冒号。
                                let first = lines[peek].trim();
                                let inner = first[1..].trim();
                                if inner.contains(':') {
                                    m.insert(k2, YamlValue::MapSeq(parse_seq(lines, idx, ci2)));
                                } else {
                                    m.insert(k2, YamlValue::Seq(parse_scalar_seq(lines, idx, ci2)));
                                }
                            } else {
                                m.insert(k2, YamlValue::Map(parse_block(lines, idx, ci2)));
                            }
                        } else {
                            m.insert(k2, YamlValue::Scalar(String::new()));
                        }
                    } else {
                        m.insert(k2, YamlValue::Scalar(unquote(r2)));
                    }
                } else {
                    *idx += 1;
                }
            }
        } else {
            m.insert(String::new(), YamlValue::Scalar(unquote(item)));
        }
        out.push(m);
    }
    out
}

fn parse_scalar_seq(lines: &[&str], idx: &mut usize, base: usize) -> Vec<String> {
    let mut out = Vec::new();
    while *idx < lines.len() {
        let line = lines[*idx];
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            *idx += 1;
            continue;
        }
        if indent_of(line) != base || (!trimmed.starts_with("- ") && trimmed != "-") {
            break;
        }
        out.push(unquote(trimmed[1..].trim()));
        *idx += 1;
    }
    out
}

/// 顶层取映射列表（`accounts/dataVersion` 形态；纯标量列表项以 "" 键承载，
/// 调用方取 `m.get("")`）。
pub fn yaml_map_seq<'a>(
    map: &'a BTreeMap<String, YamlValue>,
    key: &str,
) -> Option<&'a Vec<BTreeMap<String, YamlValue>>> {
    match map.get(key) {
        Some(YamlValue::MapSeq(v)) => Some(v),
        _ => None,
    }
}

/// 顶层取标量列表（`globalWhiteRemoteAddresses` 形态：`- x` 直接成串，
/// 经 `parse_block` 为 `MapSeq` 壳时此处不处理——`get_string_seq` 统一处理）。
pub fn get_string_seq(map: &BTreeMap<String, YamlValue>, key: &str) -> Vec<String> {
    match map.get(key) {
        Some(YamlValue::Seq(v)) => v.clone(),
        Some(YamlValue::MapSeq(items)) => items
            .iter()
            .filter_map(|m| m.get("").and_then(|v| v.as_scalar()).map(|s| s.to_string()))
            .collect(),
        _ => Vec::new(),
    }
}

/// Java: `getYamlDataObject(String path, Class<T> clazz)`（239-257 行）：
/// 文件缺失 → `Ok(None)`；解析失败 → `AclException`。
pub fn get_yaml_data_object(path: &str) -> Result<Option<BTreeMap<String, YamlValue>>, AclException> {
    match std::fs::read_to_string(path) {
        Err(_) => Ok(None),
        Ok(content) => Ok(Some(parse_yaml_mapping(&content))),
    }
}

fn write_scalar(out: &mut String, indent: usize, s: &str) {
    for _ in 0..indent {
        out.push(' ');
    }
    out.push_str(s);
    out.push('\n');
}

/// Java: `writeDataObject(String path, Map<String, Object> dataMap)`
///（259-275 行）：`yaml.dumpAsMap` 写回。最小子集写回（标量/Seq/Map/MapSeq），
/// 成功 → `Ok(true)`。
pub fn write_yaml_mapping(
    path: &str,
    map: &BTreeMap<String, YamlValue>,
) -> Result<bool, AclException> {
    let mut out = String::new();
    write_map(&mut out, map, 0);
    std::fs::write(path, out)
        .map_err(|e| AclException::message(format!("write yaml failed: {}", e)))?;
    Ok(true)
}

fn write_map(out: &mut String, map: &BTreeMap<String, YamlValue>, indent: usize) {
    for (k, v) in map {
        match v {
            YamlValue::Scalar(s) => {
                let mut line = String::new();
                for _ in 0..indent {
                    line.push(' ');
                }
                line.push_str(k);
                line.push_str(": ");
                line.push_str(s);
                out.push_str(&line);
                out.push('\n');
            }
            YamlValue::Seq(items) => {
                write_scalar(out, indent, &format!("{}:", k));
                for it in items {
                    write_scalar(out, indent + 2, &format!("- {}", it));
                }
            }
            YamlValue::MapSeq(items) => {
                write_scalar(out, indent, &format!("{}:", k));
                for m in items {
                    if m.len() == 1 && m.contains_key("") {
                        write_scalar(
                            out,
                            indent + 2,
                            &format!("- {}", m.get("").and_then(|v| v.as_scalar()).unwrap_or("")),
                        );
                        continue;
                    }
                    let mut first = true;
                    for (k2, v2) in m {
                        match v2 {
                            YamlValue::Scalar(s) => {
                                if first {
                                    write_scalar(out, indent + 2, &format!("- {}: {}", k2, s));
                                    first = false;
                                } else {
                                    write_scalar(out, indent + 4, &format!("{}: {}", k2, s));
                                }
                            }
                            YamlValue::Seq(items) => {
                                if first {
                                    write_scalar(out, indent + 2, &format!("- {}:", k2));
                                    first = false;
                                } else {
                                    write_scalar(out, indent + 4, &format!("{}:", k2));
                                }
                                for it in items {
                                    write_scalar(out, indent + 6, &format!("- {}", it));
                                }
                            }
                            _ => {
                                if first {
                                    write_scalar(out, indent + 2, &format!("- {}:", k2));
                                    first = false;
                                } else {
                                    write_scalar(out, indent + 4, &format!("{}:", k2));
                                }
                            }
                        }
                    }
                }
            }
            YamlValue::Map(inner) => {
                write_scalar(out, indent, &format!("{}:", k));
                write_map(out, inner, indent + 2);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_acl_utils_string_helpers_match_java() {
        // Java: `AclUtils.java:161-205` 判别族。
        assert!(is_asterisk("10.10.103.*"));
        assert!(!is_asterisk("10.0.0.1"));
        assert!(is_minus("1-200"));
        assert!(is_comma("a,b"));
        assert!(is_colon("2::1"));
        assert!(is_scope_int(0) && is_scope_int(255) && !is_scope_int(256) && !is_scope_int(-1));
        assert!(is_ipv6_scope_int(0xffff) && !is_ipv6_scope_int(0x10000));
        assert!(is_scope("192.168.0.1", 4).unwrap());
        assert!(!is_scope("192.168.0.256", 4).unwrap());
        // Java: `isScope(String)`（165-167 行）`Integer.valueOf` 非数字抛
        // `NumberFormatException` → 此处 `Err`（v6 十六进制段仍吞错判 `false`）。
        assert!(is_scope_str("abc").is_err());
        assert!(is_scope_str("").is_err());
        assert!(is_scope_str("9999999999").is_err());
        assert!(is_scope("192.168.0.xyz", 4).is_err());
        assert!(is_scope("10.0.0.1", 2).unwrap());
        assert!(ipv6_address_check("2::ac5:78:1-200:*").is_ok());
        assert!(ipv6_address_check("2::ac5:*:1").is_err());
        assert_eq!(expand_ip("2::1", 8), "0002:0000:0000:0000:0000:0000:0000:0001");
        assert_eq!(get_addresses("192.168.1.{100,101}", "{100,101}"), vec!["192.168.1.100", "192.168.1.101"]);
        assert_eq!(combine_bytes(b"ab", b"cd"), b"abcd");
    }

    #[test]
    fn d6_acl_utils_yaml_round_trip() {
        // `plain_acl.yml` 形态（`acl/src/test/resources/conf/plain_acl.yml`）解析。
        let content = "globalWhiteRemoteAddresses:\n- 10.10.103.*\n- 192.168.0.*\naccounts:\n- accessKey: RocketMQ\n  secretKey: 12345678\n  admin: false\n  topicPerms:\n  - topicA=DENY\n  - topicB=PUB|SUB\n";
        let map = parse_yaml_mapping(content);
        assert_eq!(get_string_seq(&map, "globalWhiteRemoteAddresses"), vec!["10.10.103.*", "192.168.0.*"]);
        let accounts = yaml_map_seq(&map, "accounts").unwrap();
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0].get("accessKey").and_then(|v| v.as_scalar()), Some("RocketMQ"));
        let perms = match accounts[0].get("topicPerms") {
            Some(YamlValue::Seq(v)) => v.clone(),
            _ => Vec::new(),
        };
        assert_eq!(perms, vec!["topicA=DENY", "topicB=PUB|SUB"]);
    }
}
