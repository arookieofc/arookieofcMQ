//! Java: `logging/inner/Level.java` 全文（tag `rocketmq-all-4.9.2`，17-148 行）。
//!
//! OUR DEVIATIONS：`Serializable` 无 Rust 对应（`Clone` 替代）；
//! `toLevel(String, default)` 末尾重复的 `INFO` 分支（`Level.java:125-127`，
//! 前一 `INFO` 分支已返回、恒不可达）合并且注记；余逐字。

/// Java: 级别整数（30-35 行）。
pub const OFF_INT: i32 = i32::MAX;
pub const ERROR_INT: i32 = 40000;
pub const WARN_INT: i32 = 30000;
pub const INFO_INT: i32 = 20000;
pub const DEBUG_INT: i32 = 10000;
pub const ALL_INT: i32 = i32::MIN;

/// Java: `Level`（26-148 行）。
#[derive(Debug, Clone, Copy)]
pub struct Level {
    level: i32,
    level_str: &'static str,
    syslog_equivalent: i32,
}

impl Level {
    /// Java: `OFF`（48 行）。
    pub const OFF: Level = Level {
        level: OFF_INT,
        level_str: "OFF",
        syslog_equivalent: 0,
    };
    /// Java: `ERROR`（50 行）。
    pub const ERROR: Level = Level {
        level: ERROR_INT,
        level_str: "ERROR",
        syslog_equivalent: 3,
    };
    /// Java: `WARN`（52 行）。
    pub const WARN: Level = Level {
        level: WARN_INT,
        level_str: "WARN",
        syslog_equivalent: 4,
    };
    /// Java: `INFO`（54 行）。
    pub const INFO: Level = Level {
        level: INFO_INT,
        level_str: "INFO",
        syslog_equivalent: 6,
    };
    /// Java: `DEBUG`（56 行）。
    pub const DEBUG: Level = Level {
        level: DEBUG_INT,
        level_str: "DEBUG",
        syslog_equivalent: 7,
    };
    /// Java: `ALL`（58 行）。
    pub const ALL: Level = Level {
        level: ALL_INT,
        level_str: "ALL",
        syslog_equivalent: 7,
    };

    /// Java: `toLevel(String)`（64-66 行；缺省 `DEBUG`）。
    pub fn to_level_str(s: Option<&str>) -> Level {
        Self::to_level_str_or(s, Level::DEBUG)
    }

    /// Java: `toLevel(int)`（68-70 行；缺省 `DEBUG`）。
    pub fn to_level_int(val: i32) -> Level {
        Self::to_level_int_or(val, Level::DEBUG)
    }

    /// Java: `toLevel(int, Level)`（72-91 行，`switch` 逐字）。
    pub fn to_level_int_or(val: i32, default: Level) -> Level {
        match val {
            ALL_INT => Level::ALL,
            DEBUG_INT => Level::DEBUG,
            INFO_INT => Level::INFO,
            WARN_INT => Level::WARN,
            ERROR_INT => Level::ERROR,
            OFF_INT => Level::OFF,
            _ => default,
        }
    }

    /// Java: `toLevel(String, Level)`（93-129 行；末尾重复 `INFO` 分支合并——见文件注记）。
    pub fn to_level_str_or(s: Option<&str>, default: Level) -> Level {
        let s = match s {
            Some(v) => v,
            None => return default,
        };
        let u = s.to_uppercase();
        if u == "ALL" {
            return Level::ALL;
        }
        if u == "DEBUG" {
            return Level::DEBUG;
        }
        if u == "INFO" {
            return Level::INFO;
        }
        if u == "WARN" {
            return Level::WARN;
        }
        if u == "ERROR" {
            return Level::ERROR;
        }
        if u == "OFF" {
            return Level::OFF;
        }
        default
    }

    /// Java: `equals`（131-139 行；按 `level` 整数判等）。
    pub fn level_eq(&self, other: &Level) -> bool {
        self.level == other.level
    }

    /// Java: `hashCode`（141-146 行）：`31 * level + str.hash + syslog` 逐字
    ///（`String.hashCode` 为 Java 经典多项式，此处对已知六名预计算以逐字）。
    pub fn hash_code(&self) -> i32 {
        let str_hash = java_str_hash(self.level_str);
        self.level
            .wrapping_mul(31)
            .wrapping_add(str_hash)
            .wrapping_mul(31)
            .wrapping_add(self.syslog_equivalent)
    }

    /// Java: `isGreaterOrEqual`（`Level.java:148` 后段）。
    pub fn is_greater_or_equal(&self, other: &Level) -> bool {
        self.level >= other.level
    }

    /// Java: `toInt`。
    pub fn to_int(&self) -> i32 {
        self.level
    }

    /// 级别名（`toString`，`levelStr`）。
    pub fn name(&self) -> &'static str {
        self.level_str
    }

    /// syslog 等价值。
    pub fn syslog_equivalent(&self) -> i32 {
        self.syslog_equivalent
    }
}

impl PartialEq for Level {
    fn eq(&self, other: &Self) -> bool {
        self.level_eq(other)
    }
}

impl Eq for Level {}

impl std::fmt::Display for Level {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.level_str)
    }
}

/// Java `String.hashCode()`（`s[0]*31^(n-1)+...`，wrapping）。
fn java_str_hash(s: &str) -> i32 {
    let mut h: i32 = 0;
    for b in s.bytes() {
        h = h.wrapping_mul(31).wrapping_add(b as i32);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_to_level_str_and_int() {
        // Java: `LevelTest.levelTest` —— `toLevel("info")`/`toLevel(3)` 非空。
        assert_eq!(Level::to_level_str(Some("info")), Level::INFO);
        assert_eq!(Level::to_level_str(Some("DEBUG")), Level::DEBUG);
        assert_eq!(Level::to_level_str(None), Level::DEBUG);
        assert_eq!(Level::to_level_str(Some("bogus")), Level::DEBUG);
        // `toLevel(3)`（`Level.java:68`，无 `case 3` → 缺省 DEBUG）。
        assert_eq!(Level::to_level_int(3), Level::DEBUG);
        assert_eq!(Level::to_level_int(ERROR_INT), Level::ERROR);
        assert_eq!(Level::to_level_int_or(7, Level::WARN), Level::WARN);
    }

    #[test]
    fn d6_compare_and_hash_contract() {
        // `isGreaterOrEqual` + `toInt` + `toString`。
        assert!(Level::ERROR.is_greater_or_equal(&Level::WARN));
        assert!(!Level::DEBUG.is_greater_or_equal(&Level::INFO));
        assert_eq!(Level::INFO.to_int(), INFO_INT);
        assert_eq!(format!("{}", Level::WARN), "WARN");
        // `hashCode` 与 Java 一致（`31*h` 逐字；"INFO".hashCode()=2251950）。
        assert_eq!(java_str_hash("INFO"), 2_251_950);
        assert_eq!(
            Level::INFO.hash_code(),
            INFO_INT
                .wrapping_mul(31)
                .wrapping_add(2_251_950)
                .wrapping_mul(31)
                .wrapping_add(6)
        );
    }
}
