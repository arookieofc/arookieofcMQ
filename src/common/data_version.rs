//! DataVersion —— 1:1 对齐 `org.apache.rocketmq.common.DataVersion`
//!
//! Java 版是 topic/订阅配置的版本号：`timestamp`（上次变更毫秒时间）+
//! `counter`（AtomicLong 变更计数）。broker 侧 `TopicConfigManager#dataVersion`
//! 随配置变更 `nextVersion()`；REGISTER_BROKER / QUERY_DATA_VERSION 的请求体
//! 即它的 JSON 编码（`RemotingSerializable` → fastjson）。
//!
//! std-only 版 JSON 编解码与 Java fastjson 文本互通：编码固定写
//! `{"counter":N,"timestamp":T}`，解码按 key 查找（不依赖字段顺序，
//! 与 fastjson 的字段序无关）。

use std::sync::atomic::{AtomicI64, Ordering};

/// Java: `org.apache.rocketmq.common.DataVersion`
#[derive(Debug)]
pub struct DataVersion {
    /// Java: timestamp（nextVersion 时刷新为 now）
    timestamp: AtomicI64,
    /// Java: counter: AtomicLong（nextVersion 时 +1）
    counter: AtomicI64,
}

impl DataVersion {
    /// Java: `new DataVersion()` —— timestamp=now, counter=0
    pub fn new() -> Self {
        Self {
            timestamp: AtomicI64::new(crate::common::message::now_millis()),
            counter: AtomicI64::new(0),
        }
    }

    /// 空版本（Java: 注册 body 缺失时的 `new DataVersion` + counter=0/timestamp=0
    /// 形态——`TopicConfigSerializeWrapper` 空构造的 dataVersion）。
    pub fn empty() -> Self {
        Self {
            timestamp: AtomicI64::new(0),
            counter: AtomicI64::new(0),
        }
    }

    pub fn timestamp(&self) -> i64 {
        self.timestamp.load(Ordering::SeqCst)
    }

    pub fn counter(&self) -> i64 {
        self.counter.load(Ordering::SeqCst)
    }

    /// Java: `assignNewOne(dataVersion)` —— 对齐到指定版本
    pub fn assign_new_one(&self, other: &DataVersion) {
        self.timestamp
            .store(other.timestamp(), Ordering::SeqCst);
        self.counter.store(other.counter(), Ordering::SeqCst);
    }

    /// Java: `nextVersion()` —— timestamp=now, counter+1
    pub fn next_version(&self) {
        self.timestamp
            .store(crate::common::message::now_millis(), Ordering::SeqCst);
        self.counter.fetch_add(1, Ordering::SeqCst);
    }

    /// Java: `equals` —— timestamp 与 counter 都相等
    /// （任一 counter 为 null 的分支在 Rust 无 null 中不存在：
    /// counter 恒为 AtomicI64）。
    pub fn version_equal(&self, other: &DataVersion) -> bool {
        self.timestamp() == other.timestamp() && self.counter() == other.counter()
    }

    /// Java: `RemotingSerializable#encode`（fastjson JSON）。
    /// 字段固定 `counter` 在前——与 Java 侧 `{"counter":..,"timestamp":..}`
    /// 文本一致；解码侧按 key 查找故顺序无关。
    pub fn encode(&self) -> Vec<u8> {
        format!(
            "{{\"counter\":{},\"timestamp\":{}}}",
            self.counter(),
            self.timestamp()
        )
        .into_bytes()
    }

    /// Java: `DataVersion.decode(body, DataVersion.class)`。
    /// 缺字段 → 0（对齐空 wrapper 语义）；非法文本 → Err。
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let text =
            std::str::from_utf8(bytes).map_err(|_| "DataVersion body 非 UTF-8".to_string())?;
        let trimmed = text.trim();
        if !trimmed.starts_with('{') || !trimmed.ends_with('}') {
            return Err("DataVersion 非 JSON 对象".to_string());
        }
        let dv = Self::empty();
        let mut found_any = false;
        for part in trimmed[1..trimmed.len() - 1].split(',') {
            let mut kv = part.splitn(2, ':');
            let (Some(k), Some(v)) = (kv.next(), kv.next()) else {
                continue;
            };
            let key = k.trim().trim_matches('"');
            let num: i64 = v
                .trim()
                .parse()
                .map_err(|_| format!("DataVersion 字段 {} 非整数", key))?;
            match key {
                "counter" => {
                    dv.counter.store(num, Ordering::SeqCst);
                    found_any = true;
                }
                "timestamp" => {
                    dv.timestamp.store(num, Ordering::SeqCst);
                    found_any = true;
                }
                _ => continue, // fastjson 宽容未知字段
            }
        }
        if !found_any {
            return Err("DataVersion 无有效字段".to_string());
        }
        Ok(dv)
    }
}

impl Default for DataVersion {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for DataVersion {
    fn clone(&self) -> Self {
        Self {
            timestamp: AtomicI64::new(self.timestamp()),
            counter: AtomicI64::new(self.counter()),
        }
    }
}

impl PartialEq for DataVersion {
    fn eq(&self, other: &Self) -> bool {
        self.version_equal(other)
    }
}

impl Eq for DataVersion {}

impl std::fmt::Display for DataVersion {
    /// Java: `toString` —— `DataVersion[timestamp=.., counter=..]`
    /// （Java 打印 AtomicLong 数值；此处打印载荷值）
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "DataVersion[timestamp={}, counter={}]",
            self.timestamp(),
            self.counter()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_roundtrip() {
        let dv = DataVersion::new();
        dv.next_version();
        dv.next_version();
        let bytes = dv.encode();
        let back = DataVersion::decode(&bytes).expect("解码必须成功");
        assert_eq!(back, dv, "timestamp+counter 都相等");
    }

    #[test]
    fn decode_is_order_insensitive() {
        // fastjson 字段序不可假定：乱序文本同样解码
        let back = DataVersion::decode(br#"{"timestamp":123,"counter":7}"#).unwrap();
        assert_eq!(back.timestamp(), 123);
        assert_eq!(back.counter(), 7);
    }

    #[test]
    fn next_version_bumps_counter_and_refreshes_timestamp() {
        let dv = DataVersion::new();
        let t0 = dv.timestamp();
        dv.next_version();
        assert_eq!(dv.counter(), 1);
        assert!(dv.timestamp() >= t0);
    }

    #[test]
    fn inequality_on_either_field() {
        let a = DataVersion::decode(br#"{"counter":1,"timestamp":2}"#).unwrap();
        let b = DataVersion::decode(br#"{"counter":1,"timestamp":3}"#).unwrap();
        let c = DataVersion::decode(br#"{"counter":2,"timestamp":2}"#).unwrap();
        assert_ne!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn malformed_body_rejected() {
        assert!(DataVersion::decode(b"not-json").is_err());
        assert!(DataVersion::decode(b"{}").is_err());
        assert!(DataVersion::decode(br#"{"counter":"x"}"#).is_err());
    }
}
