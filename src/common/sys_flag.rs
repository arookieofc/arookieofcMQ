//! 订阅开关标记 —— 1:1 对齐 `org.apache.rocketmq.common.sysflag.SubscriptionSysFlag`
//!（`common/src/main/java/org/apache/rocketmq/common/sysflag/SubscriptionSysFlag.java`
//! 全文，tag 42df791：`FLAG_UNIT` + `buildSysFlag/setUnitFlag/clearUnitFlag/hasUnitFlag`）。

/// Java: `FLAG_UNIT = 0x1 << 0`（`SubscriptionSysFlag.java:23`）。
pub const FLAG_UNIT: i32 = 0x1;

/// Java: `buildSysFlag(boolean unit)`（:25-31）。
pub fn build_sys_flag(unit: bool) -> i32 {
    let mut sys_flag = 0;
    if unit {
        sys_flag |= FLAG_UNIT;
    }
    sys_flag
}

/// Java: `setUnitFlag(int sysFlag)`（:33-35）。
pub fn set_unit_flag(sys_flag: i32) -> i32 {
    sys_flag | FLAG_UNIT
}

/// Java: `clearUnitFlag(int sysFlag)`（:37-39）。
pub fn clear_unit_flag(sys_flag: i32) -> i32 {
    sys_flag & (!FLAG_UNIT)
}

/// Java: `hasUnitFlag(int sysFlag)`（:41-43）。
pub fn has_unit_flag(sys_flag: i32) -> bool {
    (sys_flag & FLAG_UNIT) == FLAG_UNIT
}

#[cfg(test)]
mod tests {
    use super::*;

    // Java SubscriptionSysFlag 全文语义：置位/清位/判定往返。
    #[test]
    fn unit_flag_round_trip() {
        assert_eq!(build_sys_flag(false), 0);
        assert!(has_unit_flag(build_sys_flag(true)));
        assert_eq!(clear_unit_flag(set_unit_flag(0)), 0);
        assert!(has_unit_flag(set_unit_flag(0)));
        assert!(!has_unit_flag(clear_unit_flag(FLAG_UNIT)));
        // 非 unit 位不受影响。
        assert_eq!(clear_unit_flag(0b1010 | FLAG_UNIT) & FLAG_UNIT, 0);
        assert_eq!(set_unit_flag(0b1010) & 0b1010, 0b1010);
    }
}
