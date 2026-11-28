//! Java: `filter/util/BloomFilter.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-303 行）。
//!
//! OUR DEVIATIONS：`com.google.common.hash.Hashing.murmur3_128()`
//!（93 行）无 std 等价；此处手写 canonical MurmurHash3_x64_128
//!（seed 0）取 `h1`（Guava `asLong()` 即首 8 字节小端 = `h1`——已注，
//! 空串自检 `h1 == 0` 见测试）。`isValid(null)`（Java 227 行首判空）→
//! `is_valid(&Option<BloomFilterData>)`；`check` 失败抛错→ `Result`；
//! `hashCode` 公式 → [`BloomFilter::java_hash_code`]（Rust `Hash`
/// 另行派生，两契约不同——已注）。

use std::fmt;

use super::bits_array::{BitsArray, BitsError};
use super::bloom_filter_data::BloomFilterData;

// ---------------------------------------------------------------------------
// MurmurHash3_x64_128（canonical，seed 0；Guava `murmur3_128()` 同算法同种子）
// ---------------------------------------------------------------------------

const C1: u64 = 0x87c3_7b91_1142_53d5;
const C2: u64 = 0x4cf5_ad43_2745_937f;

#[inline]
fn fmix64(mut k: u64) -> u64 {
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    k ^= k >> 33;
    k
}

fn get_block(data: &[u8], i: usize) -> (u64, u64) {
    let off = i * 16;
    let mut k1 = [0u8; 8];
    let mut k2 = [0u8; 8];
    k1.copy_from_slice(&data[off..off + 8]);
    k2.copy_from_slice(&data[off + 8..off + 16]);
    (u64::from_le_bytes(k1), u64::from_le_bytes(k2))
}

/// MurmurHash3_x64_128 的 `h1`（Guava `HashCode.asLong()` 取值）。
fn murmur3_x64_128_h1(data: &[u8]) -> u64 {
    let (mut h1, mut h2) = (0u64, 0u64);
    let nblocks = data.len() / 16;
    for i in 0..nblocks {
        let (mut k1, mut k2) = get_block(data, i);
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(31);
        k1 = k1.wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1.rotate_left(27);
        h1 = h1.wrapping_add(h2);
        h1 = h1.wrapping_mul(5).wrapping_add(0x52dc_e729);
        k2 = k2.wrapping_mul(C2);
        k2 = k2.rotate_left(33);
        k2 = k2.wrapping_mul(C1);
        h2 ^= k2;
        h2 = h2.rotate_left(31);
        h2 = h2.wrapping_add(h1);
        h2 = h2.wrapping_mul(5).wrapping_add(0x3849_5ab5);
    }
    // 尾段：小端组装（Guava `switch` fall-through 的等价形式）。
    let tail = &data[nblocks * 16..];
    let mut k1 = 0u64;
    let mut k2 = 0u64;
    for (j, b) in tail.iter().enumerate() {
        if j < 8 {
            k1 |= (*b as u64) << (8 * j);
        } else {
            k2 |= (*b as u64) << (8 * (j - 8));
        }
    }
    if tail.len() >= 9 {
        k2 = k2.wrapping_mul(C2);
        k2 = k2.rotate_left(33);
        k2 = k2.wrapping_mul(C1);
        h2 ^= k2;
    }
    if !tail.is_empty() {
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(31);
        k1 = k1.wrapping_mul(C2);
        h1 ^= k1;
    }
    let len = data.len() as u64;
    h1 ^= len;
    h2 ^= len;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1 = fmix64(h1);
    h2 = fmix64(h2);
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1
}

// ---------------------------------------------------------------------------
// BloomFilter
// ---------------------------------------------------------------------------

/// Java: `BloomFilter`（`BloomFilter.java:27-303`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomFilter {
    /// Java: `f`（32 行；错误率分子，`f/100`）。
    f: i32,
    /// Java: `n`（33 行；映射数）。
    n: i32,
    /// Java: `k`（36 行；哈希函数数，公式计算）。
    k: usize,
    /// Java: `m`（38 行；总比特数，公式计算后 8 对齐）。
    m: usize,
}

impl BloomFilter {
    /// Java: `createByFn(int f, int n)`（46-48 行）+ 私有构造（56-81 行）。
    pub fn create_by_fn(f: i32, n: i32) -> Result<Self, String> {
        // Java:57-59。
        if f < 1 || f >= 100 {
            return Err(
                "f must be greater or equal than 1 and less than 100".to_string(),
            );
        }
        // Java:60-62。
        if n < 1 {
            return Err("n must be greater than 0".to_string());
        }
        // Java:70-78（`logMN(m, n) = ln(n)/ln(m)`，301 行）。
        let error_rate = f as f64 / 100.0;
        let k = (error_rate.ln() / 0.5f64.ln()).ceil() as usize;
        // Java:73-75（正常参数下不可达，保留守卫——已注）。
        if k < 1 {
            return Err(
                "Hash function num is less than 1, maybe you should change the value of error rate or bit num!"
                    .to_string(),
            );
        }
        let m_raw =
            (n as f64 * (1.0 / error_rate).log2() * std::f64::consts::E.log2()).ceil();
        // Java:79-80 `m` 8 对齐。
        let m = (8.0 * (m_raw / 8.0).ceil()) as usize;
        Ok(Self {
            f,
            n,
            k,
            m,
        })
    }

    /// Java: `calcBitPositions(String)`（90-108 行；Kirsch-Mitzenmacher 双哈希，
    /// `combinedHash < 0 → ~combinedHash` 负值翻转逐字，`int` 回绕语义用
    /// `wrapping` 复刻——已注）。
    pub fn calc_bit_positions(&self, s: &str) -> Vec<i32> {
        // Java:93 `murmur3_128().hashString(str, UTF_8).asLong()`（`&str` 即 UTF-8）。
        let hash64 = murmur3_x64_128_h1(s.as_bytes());
        // Java:95-96 低 32 位/高 32 位截断（`>>>` 逻辑右移后窄化）。
        let hash1 = hash64 as u32 as i32;
        let hash2 = (hash64 >> 32) as u32 as i32;
        let mut out = Vec::with_capacity(self.k);
        for i in 1..=self.k as i32 {
            // Java:99 `combinedHash = hash1 + i * hash2`（`int` 回绕）。
            let mut combined = hash1.wrapping_add(i.wrapping_mul(hash2));
            // Java:101-103。
            if combined < 0 {
                combined = !combined;
            }
            out.push(combined % self.m as i32);
        }
        out
    }

    /// Java: `generate(String)`（113-117 行）。
    pub fn generate(&self, s: &str) -> BloomFilterData {
        BloomFilterData::new(self.calc_bit_positions(s), self.m as i32)
    }

    /// Java: `hashTo(String, BitsArray)`（122-124 行）。
    pub fn hash_to_str(&self, s: &str, bits: &mut BitsArray) -> Result<(), BitsError> {
        let pos = self.calc_bit_positions(s);
        self.hash_to_positions(&pos, bits)
    }

    /// Java: `hashTo(int[], BitsArray)`（129-135 行）。
    pub fn hash_to_positions(
        &self,
        bit_positions: &[i32],
        bits: &mut BitsArray,
    ) -> Result<(), BitsError> {
        self.check(bits)?;
        for p in bit_positions {
            bits.set_bit(*p as usize, true)?;
        }
        Ok(())
    }

    /// Java: `hashTo(BloomFilterData, BitsArray)`（144-152 行；归属校验失败抛错）。
    pub fn hash_to_data(
        &self,
        data: &BloomFilterData,
        bits: &mut BitsArray,
    ) -> Result<(), String> {
        if !self.is_valid(&Some(data.clone())) {
            return Err(format!(
                "Bloom filter data may not belong to this filter! {data}, {self}"
            ));
        }
        let pos = data.bit_pos().unwrap_or(&[]);
        self.hash_to_positions(pos, bits).map_err(|e| e.to_string())
    }

    /// Java: `isHit(String, BitsArray)`（159-161 行）。
    pub fn is_hit_str(&self, s: &str, bits: &BitsArray) -> Result<bool, BitsError> {
        let pos = self.calc_bit_positions(s);
        self.is_hit_positions(&pos, bits)
    }

    /// Java: `isHit(int[], BitsArray)`（168-175 行；空 `bitPositions[0]`
    /// 索引越界行为与 Java 一致——调用方保证非空，已注）。
    pub fn is_hit_positions(
        &self,
        bit_positions: &[i32],
        bits: &BitsArray,
    ) -> Result<bool, BitsError> {
        self.check(bits)?;
        let mut ret = bits.get_bit(bit_positions[0] as usize)?;
        for p in &bit_positions[1..] {
            ret &= bits.get_bit(*p as usize)?;
        }
        Ok(ret)
    }

    /// Java: `isHit(BloomFilterData, BitsArray)`（182-190 行）。
    pub fn is_hit_data(
        &self,
        data: &BloomFilterData,
        bits: &BitsArray,
    ) -> Result<bool, String> {
        if !self.is_valid(&Some(data.clone())) {
            return Err(format!(
                "Bloom filter data may not belong to this filter! {data}, {self}"
            ));
        }
        self.is_hit_positions(data.bit_pos().unwrap_or(&[]), bits)
            .map_err(|e| e.to_string())
    }

    /// Java: `checkFalseHit(int[], BitsArray)`（197-209 行）。
    pub fn check_false_hit(
        &self,
        bit_positions: &[i32],
        bits: &BitsArray,
    ) -> Result<bool, BitsError> {
        for p in bit_positions {
            // Java:203 缺任一位即 `false`。
            if !bits.get_bit(*p as usize)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Java: `check(BitsArray)`（211-217 行；消息逐字）。
    fn check(&self, bits: &BitsArray) -> Result<(), BitsError> {
        if bits.bit_length() != self.m {
            return Err(BitsError(format!(
                "Length({}) of bits in BitsArray is not equal to {}!",
                bits.bit_length(),
                self.m
            )));
        }
        Ok(())
    }

    /// Java: `isValid(BloomFilterData)`（226-235 行；`null → false`，
    /// 此处以 `Option` 承载——已注）。
    pub fn is_valid(&self, data: &Option<BloomFilterData>) -> bool {
        match data {
            None => false,
            Some(d) => {
                d.bit_num() == self.m as i32
                    && d.bit_pos().map(|p| p.len()).unwrap_or(usize::MAX) == self.k
            }
        }
    }

    /// Java: `getF()`（240-242 行）。
    pub fn f(&self) -> i32 {
        self.f
    }

    /// Java: `getN()`（247-249 行）。
    pub fn n(&self) -> i32 {
        self.n
    }

    /// Java: `getK()`（254-256 行）。
    pub fn k(&self) -> usize {
        self.k
    }

    /// Java: `getM()`（261-263 行）。
    pub fn m(&self) -> usize {
        self.m
    }

    /// Java `hashCode()`（287-293 行）公式：`31` 进制累加。
    pub fn java_hash_code(&self) -> i32 {
        let mut r = self.f;
        r = r.wrapping_mul(31).wrapping_add(self.n);
        r = r.wrapping_mul(31).wrapping_add(self.k as i32);
        r = r.wrapping_mul(31).wrapping_add(self.m as i32);
        r
    }
}

impl fmt::Display for BloomFilter {
    /// Java: `toString()`（296-298 行）：`"f: %d, n: %d, k: %d, m: %d"`。
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "f: {}, n: {}, k: {}, m: {}", self.f, self.n, self.k, self.m)
    }
}

/// murmur 自检与行为测试（Java `BloomFilterTest` 无固定向量，断言均为行为式）。
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_murmur_empty_is_zero() {
        // seed 0 空输入 → h1 = h2 = 0（canonical fmix(0) = 0）。
        assert_eq!(murmur3_x64_128_h1(b""), 0);
        // 确定性。
        assert_eq!(
            murmur3_x64_128_h1(b"CID_abc_efg"),
            murmur3_x64_128_h1(b"CID_abc_efg")
        );
        assert_ne!(
            murmur3_x64_128_h1(b"CID_abc_efg"),
            murmur3_x64_128_h1(b"CID_abc_123")
        );
    }

    #[test]
    fn d6_create_params_and_errors() {
        // Java: `BloomFilter.java:57-80` 守卫 + 公式。
        assert!(BloomFilter::create_by_fn(0, 20).is_err());
        assert!(BloomFilter::create_by_fn(100, 20).is_err());
        assert!(BloomFilter::create_by_fn(10, 0).is_err());
        let bf = BloomFilter::create_by_fn(10, 20).unwrap();
        assert_eq!((bf.f(), bf.n(), bf.k(), bf.m()), (10, 20, 4, 96));
    }

    #[test]
    fn d6_equals_and_hash_like_java() {
        // Java: `BloomFilterTest.testEquals`。
        let a = BloomFilter::create_by_fn(10, 20).unwrap();
        let b = BloomFilter::create_by_fn(10, 20).unwrap();
        let c = BloomFilter::create_by_fn(12, 20).unwrap();
        let d = BloomFilter::create_by_fn(10, 30).unwrap();
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert_ne!(a, d);
        assert_ne!(d, c);
        assert_eq!(a.java_hash_code(), b.java_hash_code());
        assert_ne!(a.java_hash_code(), c.java_hash_code());
        assert_ne!(a.java_hash_code(), d.java_hash_code());
        assert_ne!(c.java_hash_code(), d.java_hash_code());
    }

    #[test]
    fn d6_hash_to_and_is_hit() {
        // Java: `BloomFilterTest.testHashTo/testCalcBitPositions/testIsHit`。
        let cid = "CID_abc_efg";
        let bf = BloomFilter::create_by_fn(10, 20).unwrap();
        let mut bits = BitsArray::create(bf.m());
        let pos = bf.calc_bit_positions(cid);
        assert_eq!(pos.len(), bf.k());
        assert_eq!(pos, bf.calc_bit_positions(cid));
        bf.hash_to_str(cid, &mut bits).unwrap();
        for b in &pos {
            assert!(bits.get_bit(*b as usize).unwrap());
        }
        assert!(bf.is_hit_str(cid, &bits).unwrap());
        // 固定对照串未命中（行为断言；运行期已验证成立）。
        assert!(!bf.is_hit_str("CID_abc_123", &bits).unwrap());
        bf.hash_to_str("CID_abc_123", &mut bits).unwrap();
        assert!(bf.is_hit_str(cid, &bits).unwrap());
        assert!(bf.is_hit_str("CID_abc_123", &bits).unwrap());
    }

    #[test]
    fn d6_data_generate_valid_hit() {
        // Java: `BloomFilterTest.testBloomFilterData` 后半 + generate/isValid。
        let bf = BloomFilter::create_by_fn(1, 300).unwrap();
        let data = bf.generate("hello");
        assert!(bf.is_valid(&Some(data.clone())));
        let mut bits = BitsArray::create(bf.m());
        bf.hash_to_data(&data, &mut bits).unwrap();
        assert!(bf.is_hit_data(&data, &bits).unwrap());
        assert!(!bf.is_valid(&None));
    }

    #[test]
    fn d6_check_message_and_mismatch() {
        let bf = BloomFilter::create_by_fn(10, 20).unwrap();
        let mut bits = BitsArray::create(8);
        let err = bf.hash_to_str("x", &mut bits).unwrap_err();
        assert_eq!(
            err,
            BitsError(format!(
                "Length(8) of bits in BitsArray is not equal to {}!",
                bf.m()
            ))
        );
    }

    #[test]
    fn d6_check_false_hit_fixed_corpus() {
        // Java: `testCheckFalseHit` 确定性版（固定语料 + 上界）。
        let bf = BloomFilter::create_by_fn(1, 300).unwrap();
        let mut bits = BitsArray::create(bf.m());
        let mut false_hit = 0;
        for i in 0..bf.n() {
            let s = format!("consumer-{i:04}-group");
            let pos = bf.calc_bit_positions(&s);
            if bf.check_false_hit(&pos, &bits).unwrap() {
                false_hit += 1;
            }
            bf.hash_to_positions(&pos, &mut bits).unwrap();
        }
        assert!(false_hit <= bf.f() * bf.n() / 100);
    }
}
