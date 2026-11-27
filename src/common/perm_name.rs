//! PermName —— 1:1 对齐 `org.apache.rocketmq.common.constant.PermName`
//!
//! topic 权限位掩码（broker 端 TopicConfig.perm / QueueData.perm 的取值域）：
//! - PERM_PRIORITY = 8（优先，Java PermName.java:20）
//! - PERM_READ = 4（可消费）
//! - PERM_WRITE = 2（可写入）
//! - PERM_INHERIT = 1（继承，perm2String 显示为 X）
//!
//! 常见组合：6 = 读写，4 = 只读，2 = 只写。

/// Java: PermName.PERM_PRIORITY = 0x1 << 3（PermName.java:20）
pub const PERM_PRIORITY: i32 = 0x1 << 3;
/// Java: PermName.PERM_READ = 0x1 << 2
pub const PERM_READ: i32 = 0x1 << 2;
/// Java: PermName.PERM_WRITE = 0x1 << 1
pub const PERM_WRITE: i32 = 0x1 << 1;
/// Java: PermName.PERM_INHERIT = 0x1
pub const PERM_INHERIT: i32 = 0x1;

/// Java: PermName#perm2String(perm)（PermName.java:25-40 原文）
/// 定长 3 字符 RWX 位图：初值 `"---"`，可读→首位 `R`，
/// 可写→次位 `W`，继承→末位 `X`。
pub fn perm2string(perm: i32) -> String {
    let mut sb = *b"---";
    if is_readable(perm) {
        sb[0] = b'R';
    }
    if is_writable(perm) {
        sb[1] = b'W';
    }
    if is_inherited(perm) {
        sb[2] = b'X';
    }
    // 纯 ASCII，直接转 String（与 Java SB.toString 字节一致）
    String::from_utf8(sb.to_vec()).expect("perm 位图恒为 ASCII")
}

/// 历史命名（= perm2String 的 Rust 蛇形旧名），行为与 Java 一致，保留兼容。
/// 新代码请用 [`perm2string`]。
pub fn perm2perm(perm: i32) -> String {
    perm2string(perm)
}

/// Java: PermName#isReadable(perm) —— (perm & PERM_READ) == PERM_READ
pub fn is_readable(perm: i32) -> bool {
    (perm & PERM_READ) == PERM_READ
}

/// Java: PermName#isWritable(perm) —— (perm & PERM_WRITE) == PERM_WRITE
pub fn is_writable(perm: i32) -> bool {
    (perm & PERM_WRITE) == PERM_WRITE
}

/// Java: PermName#isInherited(perm) —— (perm & PERM_INHERIT) == PERM_INHERIT
pub fn is_inherited(perm: i32) -> bool {
    (perm & PERM_INHERIT) == PERM_INHERIT
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Java: 位掩码常量与判定的实值测试
    #[test]
    fn perm_masks_match_java() {
        assert_eq!(PERM_PRIORITY, 8); // Java PermName.java:20
        assert_eq!(PERM_READ, 4);
        assert_eq!(PERM_WRITE, 2);
        assert_eq!(PERM_INHERIT, 1);
        // 读写组合 6（namesrv 注册 QueueData.perm 的默认值）
        assert_eq!(PERM_READ | PERM_WRITE, 6);
        assert!(is_readable(6) && is_writable(6));
        assert!(!is_inherited(6));
        // 只读 4 / 只写 2 / 继承 1
        assert!(is_readable(4) && !is_writable(4));
        assert!(!is_readable(2) && is_writable(2));
        assert!(is_inherited(7));
        assert!(!is_readable(0) && !is_writable(0) && !is_inherited(0));
    }

    /// Java: PermName#perm2String —— 定长 3 字符 RWX 位图（PermName.java:25-40）
    #[test]
    fn perm2string_bitmap_matches_java() {
        assert_eq!(perm2string(6), "RW-");
        assert_eq!(perm2string(4), "R--");
        assert_eq!(perm2string(2), "-W-");
        assert_eq!(perm2string(0), "---");
        assert_eq!(perm2string(7), "RWX"); // 继承位进 X
        assert_eq!(perm2string(1), "--X");
        assert_eq!(perm2string(8), "---"); // PRIORITY 位不进位图
        assert_eq!(perm2string(15), "RWX"); // PRIORITY 位不影响位图
    }

    /// 旧名 perm2perm 与 perm2string 同构（兼容别名）
    #[test]
    fn perm2perm_delegates_to_perm2string() {
        for perm in [0, 1, 2, 4, 6, 7, 8, 15] {
            assert_eq!(perm2perm(perm), perm2string(perm));
        }
    }
}
