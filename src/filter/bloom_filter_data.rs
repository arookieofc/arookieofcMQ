//! Java: `filter/util/BloomFilterData.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-87 行）。
//!
//! OUR DEVIATIONS：`int[] bitPos`（可 `null`）→ `Option<Vec<i32>>`
//!（`None` = Java `null`；`Arrays.equals(null, null) == true` 恰为
//! `Option` 相等语义——已注）；`hashCode` 公式 → [`BloomFilterData::java_hash_code`]
//!（`Arrays.hashCode(int[])`：初值 1、`31` 进制、`wrapping`——已注）。

use std::fmt;

/// Java: `BloomFilterData`（`BloomFilterData.java:27-87`）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BloomFilterData {
    /// Java: `bitPos`（29 行；`null` → `None`）。
    bit_pos: Option<Vec<i32>>,
    /// Java: `bitNum`（30 行；默认构造为 `0`）。
    bit_num: i32,
}

impl BloomFilterData {
    /// Java: `BloomFilterData()`（32-33 行）。
    pub fn new_empty() -> Self {
        Self::default()
    }

    /// Java: `BloomFilterData(int[] bitPos, int bitNum)`（35-38 行）。
    pub fn new(bit_pos: Vec<i32>, bit_num: i32) -> Self {
        Self {
            bit_pos: Some(bit_pos),
            bit_num,
        }
    }

    /// Java: `getBitPos()`（40-42 行）。
    pub fn bit_pos(&self) -> Option<&[i32]> {
        self.bit_pos.as_deref()
    }

    /// Java: `getBitNum()`（44-46 行）。
    pub fn bit_num(&self) -> i32 {
        self.bit_num
    }

    /// Java: `setBitPos(int[])`（48-50 行）。
    pub fn set_bit_pos(&mut self, bit_pos: Vec<i32>) {
        self.bit_pos = Some(bit_pos);
    }

    /// Java: `setBitNum(int)`（52-54 行）。
    pub fn set_bit_num(&mut self, bit_num: i32) {
        self.bit_num = bit_num;
    }

    /// Java `hashCode()`（73-78 行）公式。
    pub fn java_hash_code(&self) -> i32 {
        // Java `Arrays.hashCode(int[])`：`result = 1; for e: 31 * result + e`。
        let mut result = match &self.bit_pos {
            None => 0,
            Some(p) => {
                let mut h = 1i32;
                for e in p {
                    h = h.wrapping_mul(31).wrapping_add(*e);
                }
                h
            }
        };
        result = result.wrapping_mul(31).wrapping_add(self.bit_num);
        result
    }
}

impl fmt::Display for BloomFilterData {
    /// Java: `toString()`（81-86 行）：
    /// `"BloomFilterData{bitPos=[..], bitNum=..}"`（`null` → `"null"`）。
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.bit_pos {
            None => write!(f, "BloomFilterData{{bitPos=null, bitNum={}}}", self.bit_num),
            Some(p) => {
                let items = p
                    .iter()
                    .map(|e| e.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                write!(
                    f,
                    "BloomFilterData{{bitPos=[{items}], bitNum={}}}",
                    self.bit_num
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_bloom_filter_data_shapes() {
        // Java: `BloomFilterTest.testBloomFilterData`。
        let d = BloomFilterData::new(vec![1, 2, 3], 128);
        let d1 = BloomFilterData::new(vec![1, 2, 3], 128);
        let mut d2 = BloomFilterData::new(vec![1, 2, 3], 129);
        assert_eq!(d, d1);
        assert_ne!(d2, d);
        assert_ne!(d2, d1);
        assert_eq!(d.java_hash_code(), d1.java_hash_code());
        assert_ne!(d2.java_hash_code(), d.java_hash_code());
        assert_eq!(d.bit_pos(), d2.bit_pos());
        assert_eq!(d.bit_num(), d1.bit_num());
        assert_ne!(d.bit_num(), d2.bit_num());
        d2.set_bit_num(128);
        assert_eq!(d, d2);
        d2.set_bit_pos(vec![1, 2, 3, 4]);
        assert_ne!(d, d2);
        let null = BloomFilterData::new_empty();
        assert_eq!(null.bit_num(), 0);
        assert_eq!(null.bit_pos(), None);
        assert_eq!(
            format!("{d}"),
            "BloomFilterData{bitPos=[1, 2, 3], bitNum=128}"
        );
        assert_eq!(format!("{null}"), "BloomFilterData{bitPos=null, bitNum=0}");
    }
}
