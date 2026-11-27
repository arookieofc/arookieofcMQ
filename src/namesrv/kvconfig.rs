//! kvconfig —— 1:1 对齐 `org.apache.rocketmq.namesrv.kvconfig.KVConfigManager`
//!
//! | Rust 方法              | Java 方法（KVConfigManager.java 行号）        |
//! |------------------------|-----------------------------------------------|
//! | `new`                  | 构造 40-42（存 controller；Rust 存落盘路径，load 另调） |
//! | `load`                 | `load` 44-59（缺文件 warn+空表；坏文件抛错向上传 initialize）|
//! | `put_kv_config`        | `putKVConfig` 61-88                           |
//! | `persist`              | `persist` 90-112                              |
//! | `delete_kv_config`     | `deleteKVConfig` 114-132                      |
//! | `get_kv_list_by_namespace` | `getKVListByNamespace` 134-152            |
//! | `get_kv_config`        | `getKVConfig` 154-170                         |
//! | `print_all_periodically` | `printAllPeriodically` 172-198              |
//!
//! Java 版要点（本文件逐一对齐）：
//! - `lock`（36 行 `ReentrantReadWriteLock`）+ `configTable`
//!   （37-38 行 `HashMap<Namespace, HashMap<Key, Value>>`）；
//!   写操作（put 63/80-82、delete 116/124-126）取写锁，
//!   读操作（persist 92/105-107、list 136/144-146、get 156/162-164、
//!   print 174/192-194）取读锁；此处用 std `RwLock` 表达同一读写区分。
//! - **无 DataVersion**：Java 本文件零引用 DataVersion，Rust 侧同样不设版本号。
//! - 写后落盘：put（87 行）、delete（131 行）都在解锁**之后**调 `persist()`。
//! - 落盘路径：本文件无字面量；load（47 行）与 persist（100 行）都经
//!   `namesrvController.getNamesrvConfig().getKvConfigPath()`。
//!   Rust 侧无 NamesrvController/NamesrvConfig，`new` 直接接收同一路径字符串。
//! - 落盘格式：`KVConfigSerializeWrapper{configTable}` 的 JSON
//!   `new KVTable().setTable(同一 map 引用，无拷贝).encode()`，即
//!   `{"table":{...}}`（HashMap 迭代序，**不排序**）。
//! - 值可为 null：Java `HashMap<Key, Value>` 允许 null 值（put 不校验 value，
//!   缺失经 decode 留 null 存入；get 取到 null 与缺 key 同样返回 null）。
//!   Rust 内层表值为 `Option<String>`（`None` = Java null；落盘/线字节为
//!   `null` 字面量，fastjson map 形态）；ext 缺字段 = None（Java null），
//!   与显式空串严格区分（`unwrap_or("null")` 还原 Java null 拼接形态）。

use std::collections::HashMap;
use std::sync::RwLock;

// ---------------------------------------------------------------------------
// KVConfigManager —— 对齐 org.apache.rocketmq.namesrv.kvconfig.KVConfigManager
// ---------------------------------------------------------------------------

/// Java: `KVConfigManager` —— namesrv 的 KV 配置中心。
pub struct KVConfigManager {
    /// 对齐 Java 经 `NamesrvConfig#getKvConfigPath()` 取到的路径
    /// （Java 默认 `{user.home}/namesrv/kvConfig.json`，本文件无字面量）。
    kv_config_path: String,
    /// Java 37-38 行：`configTable`（`lock` 36 行，此处合一为 `RwLock`）。
    /// 内层值为 `Option<String>`：Java `HashMap` 允许 null 值，
    /// `None` = Java null（线字节/落盘为 `null` 字面量）。
    config_table: RwLock<HashMap<String, HashMap<String, Option<String>>>>,
}

impl KVConfigManager {
    /// Java 构造 40-42 行只存 `namesrvController`（load 由
    /// `NamesrvController#initialize` 另行调用）；Rust 同样只存路径，
    /// 调用侧在启动装配处显式调 `load()`（main.rs 对齐 initialize）。
    /// 直接构造按 Java 同样得到空表（load 前）。
    pub fn new(kv_config_path: impl Into<String>) -> Self {
        Self {
            kv_config_path: kv_config_path.into(),
            config_table: RwLock::new(HashMap::new()),
        }
    }

    /// 当前落盘路径（对齐 `NamesrvConfig#getKvConfigPath()` 的取值）。
    pub fn kv_config_path(&self) -> &str {
        &self.kv_config_path
    }

    /// Java: `KVConfigManager#load` 44-59 行 ——
    /// `MixAll.file2String(kvConfigPath)` + `KVConfigSerializeWrapper.fromJson`
    /// + `configTable.putAll(wrapper.getConfigTable())`。
    /// - 缺文件/读失败 → Java 46-50 行只 catch `IOException` 记 warn 后按空表运行，
    ///   此处同样返回；
    /// - 坏 JSON/缺 `configTable` → Java `fromJson` 抛 `RuntimeException`（或
    ///   `putAll(null)` NPE）向上传出 `NamesrvController#initialize`，启动失败；
    ///   此处同样 panic（启动装配处调用，中止启动）。
    /// - 锁：Java 中断只记日志后继续（读路径返回 null/跳过）；Rust 锁中毒只
    ///   可能源于持有锁线程 panic，此处取 guard（`into_inner` 继续，
    ///   与 Java“记日志后继续”同效，不 panic）。
    pub fn load(&self) {
        let content = match std::fs::read_to_string(&self.kv_config_path) {
            Ok(c) => c,
            Err(e) => {
                // Java: log.warn("Load KV config table exception", e)
                eprintln!("Load KV config table exception: {}: {}", self.kv_config_path, e);
                return;
            }
        };
        match decode_config_wrapper(&content) {
            Some(table) => {
                // Java 55 行：configTable.putAll（合并而非替换）
                self
                    .config_table
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .extend(table);
                // Java 56 行：log.info("load KV config table OK")
                println!("load KV config table OK");
            }
            None => {
                panic!(
                    "Load KV config table exception: 非法 KV JSON（{}），\
                     对齐 Java fromJson 抛错向上传出 initialize 致启动失败",
                    self.kv_config_path
                );
            }
        }
    }

    /// Java: `KVConfigManager#putKVConfig` 61-88 行 —— 写锁（63/80-82 行）；
    /// namespace 缺则建表（69 行）；解锁**之后** `persist()`（87 行）。
    /// value 为 None 即 Java null（put 本体不校验 value，69-72 行直存）。
    pub fn put_kv_config(&self, namespace: &str, key: &str, value: Option<&str>) {
        {
            let mut table = self
                .config_table
                .write()
                .unwrap_or_else(|e| e.into_inner());
            table
                .entry(namespace.to_string())
                .or_insert_with(HashMap::new)
                .insert(key.to_string(), value.map(|v| v.to_string()));
        }
        self.persist();
    }

    /// Java: `KVConfigManager#persist` 90-112 行 —— 读锁覆盖
    /// “组装 wrapper + toJson + string2File”全程（92/105-107 行）；
    /// IO 失败记 error（103-104 行）。
    pub fn persist(&self) {
        let table = self.config_table.read().unwrap_or_else(|e| e.into_inner());
        // Java 94-97 行：new KVConfigSerializeWrapper + setConfigTable + toJson
        let content = encode_config_wrapper(&table);
        let path = self.kv_config_path.clone();
        // Java 100 行：MixAll.string2File(content, kvConfigPath)
        // （读锁在 finally 才释放，此处 guard 同样横跨写文件全程）
        if let Err(e) = std::fs::write(&path, content) {
            eprintln!("persist kvconfig Exception, {}: {}", path, e);
        }
    }

    /// Java: `KVConfigManager#deleteKVConfig` 114-132 行 —— 写锁（116/124-126 行）
    /// 删 key；**注意 Java 不摘除变空的 namespace 表**，此处同样保留；
    /// 解锁**之后** `persist()`（131 行，无条件，no-op 删除同样落盘）。
    /// namespace/key 为 None（Java null）→ `get(null)` 缺失 → 删不动，
    /// 但 persist 照跑。
    pub fn delete_kv_config(&self, namespace: Option<&str>, key: Option<&str>) {
        {
            let mut table = self
                .config_table
                .write()
                .unwrap_or_else(|e| e.into_inner());
            if let (Some(ns), Some(k)) = (namespace, key) {
                if let Some(kv) = table.get_mut(ns) {
                    kv.remove(k);
                }
            }
        }
        self.persist();
    }

    /// Java: `KVConfigManager#getKVListByNamespace` 134-152 行 —— 读锁
    /// （136/144-146 行）；命中则 `new KVTable().setTable(kvTable)`（140-141 行，
    /// **传同一 map 引用、无拷贝、无排序**）`.encode()`（142 行）；
    /// 未命中（None = Java null namespace 查不到）/中断 → null（此处 `None`）。
    pub fn get_kv_list_by_namespace(&self, namespace: Option<&str>) -> Option<Vec<u8>> {
        let table = self.config_table.read().unwrap_or_else(|e| e.into_inner());
        let ns = namespace?;
        table.get(ns).map(encode_kv_table)
    }

    /// Java: `KVConfigManager#getKVConfig` 154-170 行 —— 读锁（156/162-164 行）
    /// 查两层表；缺 key/缺表/存值 null → 均为 null（此处 `None`，
    /// 调用侧按 Java 转 QUERY_NOT_FOUND）。
    pub fn get_kv_config(&self, namespace: Option<&str>, key: Option<&str>) -> Option<String> {
        let table = self.config_table.read().unwrap_or_else(|e| e.into_inner());
        let kv = table.get(namespace?)?;
        kv.get(key?)?.clone()
    }

    /// Java: `KVConfigManager#printAllPeriodically` 172-198 行 —— 读锁
    /// （174/192-194 行）遍历打印 `configTable SIZE` 及每条 NS/Key/Value
    /// （179/187-188 行；Java 由定时任务调用，此处保留方法体供同类调用）。
    pub fn print_all_periodically(&self) {
        let table = self.config_table.read().unwrap_or_else(|e| e.into_inner());
        println!("--------------------------------------------------------");
        println!("configTable SIZE: {}", table.len());
        for (namespace, kv) in table.iter() {
            for (key, value) in kv.iter() {
                // Java 字符串拼接 null → "null"
                println!(
                    "configTable NS: {} Key: {} Value: {}",
                    namespace,
                    key,
                    value.as_deref().unwrap_or("null")
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------
// std-only JSON 编解码 —— 对齐 fastjson 的 KV 文本形态
// ---------------------------------------------------------------------------

/// fastjson 字符串转义（`"`、`\`、控制字符），保证 persist→load roundtrip。
fn escape_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// Java: `KVTable.encode()`（`RemotingSerializable` → fastjson）——
/// `{"table":{key:value,...}}`。HashMap 迭代序（与 Java 未排序一致）。
/// Java null 值按 fastjson map 形态输出 `null` 字面量（无引号）。
pub fn encode_kv_table(table: &HashMap<String, Option<String>>) -> Vec<u8> {
    let mut s = String::from("{\"table\":{");
    let mut first = true;
    for (k, v) in table.iter() {
        if !first {
            s.push(',');
        }
        first = false;
        s.push('"');
        s.push_str(&escape_json_string(k));
        s.push_str("\":");
        match v {
            Some(text) => {
                s.push('"');
                s.push_str(&escape_json_string(text));
                s.push('"');
            }
            None => s.push_str("null"),
        }
    }
    s.push_str("}}");
    s.into_bytes()
}

/// Java: `KVConfigSerializeWrapper.toJson()` ——
/// `{"configTable":{namespace:{key:value}}}`（HashMap 迭代序，不排序；
/// null 值为 `null` 字面量）。
fn encode_config_wrapper(table: &HashMap<String, HashMap<String, Option<String>>>) -> String {
    let mut s = String::from("{\"configTable\":{");
    let mut first_ns = true;
    for (ns, kv) in table.iter() {
        if !first_ns {
            s.push(',');
        }
        first_ns = false;
        s.push('"');
        s.push_str(&escape_json_string(ns));
        s.push_str("\":{");
        let mut first = true;
        for (k, v) in kv.iter() {
            if !first {
                s.push(',');
            }
            first = false;
            s.push('"');
            s.push_str(&escape_json_string(k));
            s.push_str("\":");
            match v {
                Some(text) => {
                    s.push('"');
                    s.push_str(&escape_json_string(text));
                    s.push('"');
                }
                None => s.push_str("null"),
            }
        }
        s.push('}');
    }
    s.push_str("}}");
    s
}

/// 极简 JSON 游标（对象 + 字符串 + 未知值跳过；KV 文本形态专用）。
struct JsonCursor {
    chars: Vec<char>,
    pos: usize,
}

impl JsonCursor {
    fn new(s: &str) -> Self {
        Self {
            chars: s.chars().collect(),
            pos: 0,
        }
    }

    fn ws(&mut self) {
        while self.pos < self.chars.len() && self.chars[self.pos].is_whitespace() {
            self.pos += 1;
        }
    }

    fn peek(&mut self) -> Option<char> {
        self.ws();
        self.chars.get(self.pos).copied()
    }

    fn expect(&mut self, c: char) -> Result<(), String> {
        match self.peek() {
            Some(got) if got == c => {
                self.pos += 1;
                Ok(())
            }
            other => Err(format!("JSON 期望 '{}'，实际 {:?}", c, other)),
        }
    }

    fn parse_string(&mut self) -> Result<String, String> {
        if self.peek() != Some('"') {
            return Err("JSON 期望字符串".into());
        }
        self.pos += 1; // 跳过开引号
        let mut out = String::new();
        loop {
            let c = *self.chars.get(self.pos).ok_or("JSON 字符串未闭合")?;
            self.pos += 1;
            match c {
                '"' => return Ok(out),
                '\\' => {
                    let e = *self.chars.get(self.pos).ok_or("JSON 转义截断")?;
                    self.pos += 1;
                    match e {
                        '"' => out.push('"'),
                        '\\' => out.push('\\'),
                        '/' => out.push('/'),
                        'b' => out.push('\u{0008}'),
                        'f' => out.push('\u{000C}'),
                        'n' => out.push('\n'),
                        'r' => out.push('\r'),
                        't' => out.push('\t'),
                        'u' => {
                            if self.pos + 4 > self.chars.len() {
                                return Err("JSON \\u 转义截断".into());
                            }
                            let hex: String = self.chars[self.pos..self.pos + 4].iter().collect();
                            let cp = u32::from_str_radix(&hex, 16)
                                .map_err(|_| "JSON \\u 非法".to_string())?;
                            self.pos += 4;
                            out.push(char::from_u32(cp).ok_or("JSON \\u 非法码点")?);
                        }
                        _ => return Err("JSON 非法转义".into()),
                    }
                }
                c => out.push(c),
            }
        }
    }

    /// 跳过任意 JSON 值（未知字段宽容，与 fastjson 行为一致）。
    fn skip_value(&mut self) -> Result<(), String> {
        match self.peek() {
            Some('"') => {
                self.parse_string()?;
                Ok(())
            }
            Some('{') => {
                self.pos += 1;
                if self.peek() == Some('}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.parse_string()?;
                    self.expect(':')?;
                    self.skip_value()?;
                    match self.peek() {
                        Some(',') => {
                            self.pos += 1;
                        }
                        Some('}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        other => return Err(format!("JSON 对象期望 ','/}}，实际 {:?}", other)),
                    }
                }
            }
            Some('[') => {
                self.pos += 1;
                if self.peek() == Some(']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_value()?;
                    match self.peek() {
                        Some(',') => {
                            self.pos += 1;
                        }
                        Some(']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        other => return Err(format!("JSON 数组期望 ','/]，实际 {:?}", other)),
                    }
                }
            }
            Some(_) => {
                // 数字/true/false/null：消费到分隔符
                while let Some(c) = self.chars.get(self.pos).copied() {
                    if c == ',' || c == '}' || c == ']' || c.is_whitespace() {
                        break;
                    }
                    self.pos += 1;
                }
                Ok(())
            }
            None => Err("JSON 值截断".into()),
        }
    }

    /// 解析 `{string: string|null}`（KV 内层表形态；
    /// Java `HashMap` 值可为 null，fastjson 读回为 null）。
    fn parse_nullable_map(&mut self) -> Result<HashMap<String, Option<String>>, String> {
        let mut map = HashMap::new();
        self.expect('{')?;
        if self.peek() == Some('}') {
            self.pos += 1;
            return Ok(map);
        }
        loop {
            let k = self.parse_string()?;
            self.expect(':')?;
            // `null` 字面量 → None；此处只消费 "null"，其它字面量按非法处理
            //（Java fromJson 类型不符同样抛错向上传）。
            let v = if self.peek_char_literal("null") {
                self.pos += 4;
                None
            } else {
                Some(self.parse_string()?)
            };
            map.insert(k, v);
            match self.peek() {
                Some(',') => {
                    self.pos += 1;
                }
                Some('}') => {
                    self.pos += 1;
                    return Ok(map);
                }
                other => return Err(format!("JSON 对象期望 ','/}}，实际 {:?}", other)),
            }
        }
    }

    /// 当前位置（跳过空白后）是否出现字面量 `lit`。
    fn peek_char_literal(&mut self, lit: &str) -> bool {
        self.ws();
        let lit: Vec<char> = lit.chars().collect();
        self.chars.len() >= self.pos + lit.len()
            && self.chars[self.pos..self.pos + lit.len()] == lit[..]
    }
}

/// Java: `KVConfigSerializeWrapper.fromJson(content)` —— 解析
/// `{"configTable":{ns:{k:v|null}}}`；未知字段跳过（fastjson 宽容）。
/// - 顶层缺 `configTable` → `None`（Java `wrapper.getConfigTable()` 为 null，
///   `putAll(null)` NPE 向上传，load 抛错）；
/// - 其它形态非法 → `None`（Java `fromJson` 抛 `RuntimeException` 向上传）。
fn decode_config_wrapper(
    content: &str,
) -> Option<HashMap<String, HashMap<String, Option<String>>>> {
    let mut cur = JsonCursor::new(content);
    cur.expect('{').ok()?;
    let mut table = HashMap::new();
    let mut found_config_table = false;
    if cur.peek() == Some('}') {
        return None;
    }
    loop {
        let key = cur.parse_string().ok()?;
        cur.expect(':').ok()?;
        if key == "configTable" {
            found_config_table = true;
            cur.expect('{').ok()?;
            if cur.peek() == Some('}') {
                cur.pos += 1;
            } else {
                loop {
                    let ns = cur.parse_string().ok()?;
                    cur.expect(':').ok()?;
                    let kv = cur.parse_nullable_map().ok()?;
                    table.insert(ns, kv);
                    match cur.peek() {
                        Some(',') => cur.pos += 1,
                        Some('}') => {
                            cur.pos += 1;
                            break;
                        }
                        _ => return None,
                    }
                }
            }
        } else {
            cur.skip_value().ok()?;
        }
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some('}') => {
                cur.pos += 1;
                return if found_config_table { Some(table) } else { None };
            }
            _ => return None,
        }
    }
}

/// `KVTable` body 解码（`{"table":{k:v|null}}`；与 `encode_kv_table` 对称，
/// 供测试与客户端侧验证）。
pub fn decode_kv_table(bytes: &[u8]) -> Result<HashMap<String, Option<String>>, String> {
    let text = std::str::from_utf8(bytes).map_err(|_| "KVTable body 非 UTF-8".to_string())?;
    let mut cur = JsonCursor::new(text);
    cur.expect('{')?;
    let mut table = HashMap::new();
    if cur.peek() == Some('}') {
        return Ok(table);
    }
    loop {
        let key = cur.parse_string()?;
        cur.expect(':')?;
        if key == "table" {
            table = cur.parse_nullable_map()?;
        } else {
            cur.skip_value()?;
        }
        match cur.peek() {
            Some(',') => cur.pos += 1,
            Some('}') => {
                cur.pos += 1;
                return Ok(table);
            }
            other => return Err(format!("JSON 对象期望 ','/}}，实际 {:?}", other)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 每个用例独占落盘文件（persist 写后落盘；跑完清理）。
    fn temp_path(tag: &str) -> String {
        let mut p = std::env::temp_dir();
        p.push(format!("arookieofcMQ-kvconfig-{}-{}.json", tag, std::process::id()));
        let _ = std::fs::remove_file(&p);
        p.to_string_lossy().into_owned()
    }

    fn cleanup(path: &str) {
        let _ = std::fs::remove_file(path);
    }

    /// Java: put 后 get 命中（putKVConfig 建表 + 插值）。
    #[test]
    fn put_get_roundtrip() {
        let path = temp_path("roundtrip");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("NS_ORDER", "TopicTest", Some("broker-a:1"));
        assert_eq!(
            mgr.get_kv_config(Some("NS_ORDER"), Some("TopicTest"))
                .as_deref(),
            Some("broker-a:1")
        );
        cleanup(&path);
    }

    /// Java: 缺 namespace / 缺 key → getKVConfig 返回 null。
    /// None = Java null（缺 ext）；显式空串是合法值（见 empty_string_is_legal）。
    #[test]
    fn get_missing_returns_none() {
        let path = temp_path("missing");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("NS", "k", Some("v"));
        assert!(mgr.get_kv_config(Some("NoSuchNS"), Some("k")).is_none());
        assert!(mgr.get_kv_config(Some("NS"), Some("nokey")).is_none());
        assert!(mgr.get_kv_config(Some("NoSuchNS"), Some("nokey")).is_none());
        assert!(mgr.get_kv_config(None, Some("k")).is_none());
        assert!(mgr.get_kv_config(Some("NS"), None).is_none());
        assert!(mgr.get_kv_config(None, None).is_none());
        assert!(mgr.get_kv_list_by_namespace(None).is_none());
        cleanup(&path);
    }

    /// Java: 显式空串 namespace/key/value 全部合法（判 null 而非判空）。
    #[test]
    fn empty_string_is_legal() {
        let path = temp_path("empty");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("", "k", Some("v"));
        mgr.put_kv_config("NS", "", Some(""));
        assert_eq!(
            mgr.get_kv_config(Some(""), Some("k")).as_deref(),
            Some("v")
        );
        assert_eq!(mgr.get_kv_config(Some("NS"), Some("")).as_deref(), Some(""));
        // 空串表与 null 严格区分：None 查不到 "" 表
        assert!(mgr.get_kv_config(None, Some("k")).is_none());
        cleanup(&path);
    }

    /// Java: 同 key 再次 put 覆盖（HashMap.put 语义）。
    #[test]
    fn put_overwrites_value() {
        let path = temp_path("overwrite");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("NS", "k", Some("v1"));
        mgr.put_kv_config("NS", "k", Some("v2"));
        assert_eq!(
            mgr.get_kv_config(Some("NS"), Some("k")).as_deref(),
            Some("v2")
        );
        cleanup(&path);
    }

    /// Java: put 不校验 value —— 缺 value 即 null，直存；
    /// 后续 get 取到 null → QUERY_NOT_FOUND（与缺 key 同码）。
    #[test]
    fn put_missing_value_stores_null() {
        let path = temp_path("nullvalue");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("NS", "k", None);
        // 存值 null → get 返回 null
        assert!(mgr.get_kv_config(Some("NS"), Some("k")).is_none());
        // list 编码按 fastjson map 形态输出 "k":null（无引号）
        let body = mgr
            .get_kv_list_by_namespace(Some("NS"))
            .expect("表在 → 非 null");
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains("\"k\":null"), "线字节: {}", text);
        assert!(decode_kv_table(text.as_bytes()).unwrap().get("k").unwrap().is_none());
        cleanup(&path);
    }

    /// Java: deleteKVConfig 删 key；空 namespace 表**不摘除**，
    /// 故 list 仍返回空表编码（Some），get 已删 key 为 None，其余 key 不动。
    #[test]
    fn delete_removes_key_keeps_empty_namespace() {
        let path = temp_path("delete");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("NS", "k1", Some("v1"));
        mgr.put_kv_config("NS", "k2", Some("v2"));
        mgr.delete_kv_config(Some("NS"), Some("k1"));
        assert!(mgr.get_kv_config(Some("NS"), Some("k1")).is_none());
        assert_eq!(
            mgr.get_kv_config(Some("NS"), Some("k2")).as_deref(),
            Some("v2")
        );

        mgr.delete_kv_config(Some("NS"), Some("k2"));
        let body = mgr
            .get_kv_list_by_namespace(Some("NS"))
            .expect("空 namespace 表仍在 → 非 null");
        assert!(decode_kv_table(&body).unwrap().is_empty());

        // 不存在的 namespace/key 删除是 no-op（Java：get 到 null 直接跳过）
        mgr.delete_kv_config(Some("NoNS"), Some("k"));
        mgr.delete_kv_config(Some("NS"), Some("nokey"));
        // null 入参同样 no-op，但 persist 照跑（文件仍在）
        mgr.delete_kv_config(None, Some("k"));
        mgr.delete_kv_config(Some("NS"), None);
        assert!(std::path::Path::new(&path).exists());
        cleanup(&path);
    }

    /// Java: getKVListByNamespace —— 命中返回 KVTable.encode()，
    /// 未命中返回 null；编码无排序（HashMap 迭代序），按解码后集合断言。
    #[test]
    fn list_by_namespace_roundtrip() {
        let path = temp_path("list");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("NS", "k1", Some("v1"));
        mgr.put_kv_config("NS", "k2", Some("v2 \"quoted\" \\ \\n 中文"));
        let body = mgr
            .get_kv_list_by_namespace(Some("NS"))
            .expect("必须命中");
        let back = decode_kv_table(&body).unwrap();
        assert_eq!(back.len(), 2);
        assert_eq!(
            back.get("k1").and_then(|v| v.as_deref()),
            Some("v1")
        );
        assert_eq!(
            back.get("k2").and_then(|v| v.as_deref()),
            Some("v2 \"quoted\" \\ \\n 中文")
        );
        assert!(mgr.get_kv_list_by_namespace(Some("NoNS")).is_none());
        cleanup(&path);
    }

    /// KVTable.encode 单表项黄金字节：`{"table":{"k1":"v1"}}`，
    /// 防止编解码同错互保（decoder 验 encoder 的 false-green）。
    #[test]
    fn kv_table_golden_bytes() {
        let mut table = HashMap::new();
        table.insert("k1".to_string(), Some("v1".to_string()));
        assert_eq!(encode_kv_table(&table), b"{\"table\":{\"k1\":\"v1\"}}");
        let mut with_null = HashMap::new();
        with_null.insert("k".to_string(), None);
        assert_eq!(encode_kv_table(&with_null), b"{\"table\":{\"k\":null}}");
    }

    /// 落盘 wrapper 单 namespace 黄金字节（HashMap 单表项序确定）。
    #[test]
    fn config_wrapper_golden_bytes() {
        let path = temp_path("golden");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("NS1", "k1", Some("v1"));
        let raw = std::fs::read_to_string(&path).expect("persist 必须落盘");
        assert_eq!(raw, "{\"configTable\":{\"NS1\":{\"k1\":\"v1\"}}}");
        cleanup(&path);
    }

    /// Java: persist-after-write + load —— 新实例调 load() 后恢复全表
    /// （含被删空的 namespace 表；load 合并语义 putAll）。
    #[test]
    fn persist_load_roundtrip() {
        let path = temp_path("persist");
        {
            let mgr = KVConfigManager::new(path.clone());
            mgr.put_kv_config("NS1", "k1", Some("v1"));
            mgr.put_kv_config("NS2", "k2", Some("v2"));
            mgr.delete_kv_config(Some("NS2"), Some("k2"));
            // 落盘文件必须是 KVConfigSerializeWrapper 形态
            let raw = std::fs::read_to_string(&path).expect("persist 必须落盘");
            assert!(raw.contains("\"configTable\""), "落盘文本: {}", raw);
        }
        {
            let reloaded = KVConfigManager::new(path.clone());
            // 未 load 前是空表（Java 构造不加载）
            assert!(reloaded.get_kv_config(Some("NS1"), Some("k1")).is_none());
            reloaded.load();
            assert_eq!(
                reloaded.get_kv_config(Some("NS1"), Some("k1")).as_deref(),
                Some("v1")
            );
            assert!(reloaded.get_kv_config(Some("NS2"), Some("k2")).is_none());
            // 被删空的 NS2 表落盘保留，reload 后 list 仍 Some 空表
            assert!(
                decode_kv_table(
                    &reloaded
                        .get_kv_list_by_namespace(Some("NS2"))
                        .expect("空表落盘保留")
                )
                .unwrap()
                .is_empty()
            );
        }
        cleanup(&path);
    }

    /// Java: 真实控制字符（换行/制表/引号/反斜杠/CJK）persist→load 往返无损。
    #[test]
    fn persist_load_control_chars_roundtrip() {
        let path = temp_path("ctrl");
        let value = "a\nb\rc\td\"e\\f\u{0008}\u{0001}\u{0000}中文";
        {
            let mgr = KVConfigManager::new(path.clone());
            mgr.put_kv_config("NS", "k", Some(value));
        }
        {
            let reloaded = KVConfigManager::new(path.clone());
            reloaded.load();
            assert_eq!(
                reloaded.get_kv_config(Some("NS"), Some("k")).as_deref(),
                Some(value)
            );
        }
        cleanup(&path);
    }

    /// Java: load 缺文件 → warn 后空表运行（load 不 panic 且表为空）。
    #[test]
    fn load_missing_file_starts_empty() {
        let path = temp_path("nofile");
        let mgr = KVConfigManager::new(path.clone());
        mgr.load();
        assert!(mgr.get_kv_config(Some("NS"), Some("k")).is_none());
        assert!(mgr.get_kv_list_by_namespace(Some("NS")).is_none());
        cleanup(&path);
    }

    /// Java: 坏 JSON → fromJson 抛错向上传 initialize（启动失败）；
    /// 此处 load 同样 panic（启动装配处调用，中止启动）。
    #[test]
    #[should_panic(expected = "Load KV config table exception")]
    fn load_corrupt_file_panics() {
        let path = temp_path("corrupt");
        std::fs::write(&path, "{not valid json").unwrap();
        let mgr = KVConfigManager::new(path.clone());
        mgr.load();
        cleanup(&path);
    }

    /// Java: 合法 JSON 但缺 `configTable` → `putAll(null)` NPE 向上传；
    /// 此处同样 panic。
    #[test]
    #[should_panic(expected = "Load KV config table exception")]
    fn load_json_without_config_table_panics() {
        let path = temp_path("notable");
        std::fs::write(&path, "{\"other\":{}}").unwrap();
        let mgr = KVConfigManager::new(path.clone());
        mgr.load();
        cleanup(&path);
    }

    /// Java: load 是顶层 `configTable.putAll`（namespace 级替换，同名 namespace
    /// 内层表整体被文件版覆盖；无关 namespace 不动）。
    #[test]
    fn load_merges_with_memory() {
        let path = temp_path("merge");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("NS_MEM", "x", Some("9"));
        mgr.put_kv_config("NS", "b", Some("memory"));
        // put 已触发 persist 落盘，此处重写文件模拟外部变更后再 load
        std::fs::write(
            &path,
            "{\"configTable\":{\"NS\":{\"a\":\"1\",\"b\":\"file\"}}}",
        )
        .unwrap();
        mgr.load();
        // 同名 NS 被文件版整体替换（b 不再是 memory，c 从未落盘）
        assert_eq!(mgr.get_kv_config(Some("NS"), Some("a")).as_deref(), Some("1"));
        assert_eq!(
            mgr.get_kv_config(Some("NS"), Some("b")).as_deref(),
            Some("file")
        );
        // 无关 namespace 不动
        assert_eq!(
            mgr.get_kv_config(Some("NS_MEM"), Some("x")).as_deref(),
            Some("9")
        );
        cleanup(&path);
    }

    /// Java: printAllPeriodically —— 读锁遍历不断言内容，只验证不 panic。
    #[test]
    fn print_all_periodically_does_not_panic() {
        let path = temp_path("print");
        let mgr = KVConfigManager::new(path.clone());
        mgr.put_kv_config("NS", "k", Some("v"));
        mgr.print_all_periodically();
        cleanup(&path);
    }
}
