//! 关联 ID 工具 —— 1:1 对齐 `org.apache.rocketmq.common.utils.CorrelationIdUtil`
//!（`common/src/main/java/org/apache/rocketmq/common/utils/CorrelationIdUtil.java`
//! 全文，tag 42df791：23 行，`createCorrelationId()`）。
//!
//! DEVIATIONS（std-only，无 UUID 依赖）：Java `UUID.randomUUID()` 为密码学随机；
//! 此处以（纳秒时间戳 × 线程内计数 × 进程 ID × 地址熵）混合生成 122 位随机体，
//! 置 UUID v4 版本/变体位，输出 `8-4-4-4-12` 小写十六进制串。
//! 碰撞概率与 Java 不等价——仅作无三方依赖下的关联标识用途。

use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn mix(mut x: u64) -> u64 {
    // splitmix64 单步（确定性雪崩，保证时间戳相邻调用亦分散）。
    x = x.wrapping_add(0x9E3779B97F4A7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
    z ^ (z >> 31)
}

/// Java: `CorrelationIdUtil#createCorrelationId()` —— UUID 文本。
pub fn create_correlation_id() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let c = COUNTER.fetch_add(1, Ordering::SeqCst);
    let pid = std::process::id() as u64;
    let addr_entropy = &COUNTER as *const AtomicU64 as u64;
    let hi = mix(nanos ^ c.wrapping_mul(0x9E3779B97F4A7C15));
    let lo = mix(pid.wrapping_add(addr_entropy).wrapping_add(c ^ 0xD1B365797909B505));
    // v4 版本位（hi 高 16 位的 12-15 置 0100）+ variant 位（lo 最高两位 置 10）。
    let hi = (hi & 0xFFFFFFFFFFFF0FFF) | 0x0000000000004000;
    let lo = (lo & 0x3FFFFFFFFFFFFFFF) | 0x8000000000000000;
    let hex16 = |v: u64| format!("{:016x}", v);
    let h = hex16(hi);
    let l = hex16(lo);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &l[..4],
        &l[4..16]
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    // Java CorrelationIdUtil：UUID 形 + 批量唯一。
    #[test]
    fn correlation_id_shape_and_unique() {
        let mut set = HashSet::new();
        for _ in 0..64 {
            let id = create_correlation_id();
            assert_eq!(id.len(), 36);
            for (i, ch) in id.chars().enumerate() {
                if [8, 13, 18, 23].contains(&i) {
                    assert_eq!(ch, '-');
                } else {
                    assert!(ch.is_ascii_hexdigit());
                }
            }
            // v4 版本位 + variant 位。
            assert_eq!(&id[14..15], "4");
            assert!(matches!(&id[19..20], "8" | "9" | "a" | "b"));
            assert!(set.insert(id));
        }
    }
}
