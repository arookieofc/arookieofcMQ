//! PermName —— 1:1 对齐 `org.apache.rocketmq.common.constant.PermName`
//!
//! topic 权限位掩码（broker 端 TopicConfig.perm / QueueData.perm 的取值域）：
//! - PERM_READ = 4（可消费）
//! - PERM_WRITE = 2（可写入）
//! - PERM_INHERIT = 1（继承）
//!
//! 常见组合：6 = 读写，4 = 只读，2 = 只写。

/// Java: PermName.PERM_READ = 0x1 << 2
pub const PERM_READ: i32 = 0x1 << 2;
/// Java: PermName.PERM_WRITE = 0x1 << 1
pub const PERM_WRITE: i32 = 0x1 << 1;
/// Java: PermName.PERM_INHERIT = 0x1
pub const PERM_INHERIT: i32 = 0x1;

/// Java: PermName#permToPerm(perm)（4.9.2 原文）
pub fn perm2perm(perm: i32) -> String {
    let mut result = String::new();
    if is_readable(perm) {
        result.push('R');
    }
    if is_writable(perm) {
        result.push('W');
    }
    result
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

    /// Java: perm2perm —— R/W 缩写串
    #[test]
    fn perm2perm_string_matches_java() {
        assert_eq!(perm2perm(6), "RW");
        assert_eq!(perm2perm(4), "R");
        assert_eq!(perm2perm(2), "W");
        assert_eq!(perm2perm(0), "");
        assert_eq!(perm2perm(7), "RW"); // Java 只映射 R/W，INHERIT 不进缩写
    }
}
