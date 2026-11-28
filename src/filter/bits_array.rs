//! Java: `filter/util/BitsArray.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-260 行）。
//!
//! OUR DEVIATIONS：Java `IllegalArgumentException`/`RuntimeException`
//!（含 `checkInitialized` 的 null 守卫——`Vec<u8>` 不可为 null，
//! 该分支静态不可达，保留方法形状作空实现）→
//! [`BitsError`] 值错误；`clone()` → `Clone` 派生（逐字节拷贝等价）；
//! `toString` → [`std::fmt::Display`]（逐字转写，含 `i % 8 == 0` 换行）——已注。

use std::fmt;

/// Java `IllegalArgumentException`（构造/越界守卫）的 Rust 承载。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BitsError(pub String);

impl fmt::Display for BitsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for BitsError {}

/// Java: `checkInitialized`（`BitsArray.java:216-220`）的等价空实现
///（`Vec<u8>` 不可为 `null`，守卫静态不可达——见包注记）。
#[inline]
fn check_initialized(_bits: &BitsArray) -> Result<(), BitsError> {
    Ok(())
}

/// Java: `BitsArray`（`BitsArray.java:23-260`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BitsArray {
    bytes: Vec<u8>,
    bit_length: usize,
}

impl BitsArray {
    /// Java: `create(int bitLength)`（28-30 行）+ 私有构造（41-51 行）。
    pub fn create(bit_length: usize) -> Self {
        // Java:41-51 `temp = bitLength / 8 (+1 如有余数）`，零初值。
        let mut len = bit_length / 8;
        if bit_length % 8 > 0 {
            len += 1;
        }
        Self {
            bytes: vec![0u8; len],
            bit_length,
        }
    }

    /// Java: `create(byte[] bytes, int bitLength)`（32-34 行）+ 私有构造（53-69 行）。
    pub fn create_with_bit_length(bytes: &[u8], bit_length: usize) -> Result<Self, BitsError> {
        // Java:54-56 空守卫（消息逐字）。
        if bytes.is_empty() {
            return Err(BitsError("Bytes is empty!".to_string()));
        }
        // Java:58-60。
        if bit_length < 1 {
            return Err(BitsError("Bit is less than 1.".to_string()));
        }
        // Java:62-64（消息为字面量 `"BitLength is less than bytes.length() * " + 8`，
        // 逐字复刻，含硬编码 `8`——`Byte.SIZE` 的 `toString` 拼接）。
        if bit_length < bytes.len() * 8 {
            return Err(BitsError(
                "BitLength is less than bytes.length() * 8".to_string(),
            ));
        }
        Ok(Self {
            bytes: bytes.to_vec(),
            bit_length,
        })
    }

    /// Java: `create(byte[] bytes)`（36-38 行）+ 私有构造（71-79 行）。
    pub fn create_from_bytes(bytes: &[u8]) -> Result<Self, BitsError> {
        // Java:72-74。
        if bytes.is_empty() {
            return Err(BitsError("Bytes is empty!".to_string()));
        }
        let bit_length = bytes.len() * 8;
        Ok(Self {
            bytes: bytes.to_vec(),
            bit_length,
        })
    }

    /// Java: `bitLength()`（81-83 行）。
    pub fn bit_length(&self) -> usize {
        self.bit_length
    }

    /// Java: `byteLength()`（85-87 行）。
    pub fn byte_length(&self) -> usize {
        self.bytes.len()
    }

    /// Java: `bytes()`（89-91 行；Java 返回内部数组引用——此处克隆，
    /// 别名可变语义不复刻，已注）。
    pub fn bytes(&self) -> Vec<u8> {
        self.bytes.clone()
    }

    /// Java: `xor(BitsArray)`（93-102 行；取双方最小字节长逐字节异或）。
    pub fn xor(&mut self, other: &BitsArray) -> Result<(), BitsError> {
        check_initialized(self)?;
        check_initialized(other)?;
        let min = self.byte_length().min(other.byte_length());
        for i in 0..min {
            self.bytes[i] ^= other.get_byte(i)?;
        }
        Ok(())
    }

    /// Java: `xor(int bitPos, boolean set)`（104-113 行）。
    pub fn xor_bit(&mut self, bit_pos: usize, set: bool) -> Result<(), BitsError> {
        Self::check_bit_position(bit_pos, self)?;
        // Java:107-112 `value ^ set ? setBit(pos, true) : setBit(pos, false)`。
        let value = self.get_bit(bit_pos)?;
        if value ^ set {
            self.set_bit(bit_pos, true)?;
        } else {
            self.set_bit(bit_pos, false)?;
        }
        Ok(())
    }

    /// Java: `or(BitsArray)`（115-124 行）。
    pub fn or(&mut self, other: &BitsArray) -> Result<(), BitsError> {
        check_initialized(self)?;
        check_initialized(other)?;
        let min = self.byte_length().min(other.byte_length());
        for i in 0..min {
            self.bytes[i] |= other.get_byte(i)?;
        }
        Ok(())
    }

    /// Java: `or(int bitPos, boolean set)`（126-132 行；仅 `set == true` 置位）。
    pub fn or_bit(&mut self, bit_pos: usize, set: bool) -> Result<(), BitsError> {
        Self::check_bit_position(bit_pos, self)?;
        if set {
            self.set_bit(bit_pos, true)?;
        }
        Ok(())
    }

    /// Java: `and(BitsArray)`（134-143 行）。
    pub fn and(&mut self, other: &BitsArray) -> Result<(), BitsError> {
        check_initialized(self)?;
        check_initialized(other)?;
        let min = self.byte_length().min(other.byte_length());
        for i in 0..min {
            self.bytes[i] &= other.get_byte(i)?;
        }
        Ok(())
    }

    /// Java: `and(int bitPos, boolean set)`（145-151 行；仅 `set == false` 清零）。
    pub fn and_bit(&mut self, bit_pos: usize, set: bool) -> Result<(), BitsError> {
        Self::check_bit_position(bit_pos, self)?;
        if !set {
            self.set_bit(bit_pos, false)?;
        }
        Ok(())
    }

    /// Java: `not(int bitPos)`（153-157 行）。
    pub fn not(&mut self, bit_pos: usize) -> Result<(), BitsError> {
        Self::check_bit_position(bit_pos, self)?;
        let v = self.get_bit(bit_pos)?;
        self.set_bit(bit_pos, !v)?;
        Ok(())
    }

    /// Java: `setBit(int bitPos, boolean set)`（159-168 行）。
    pub fn set_bit(&mut self, bit_pos: usize, set: bool) -> Result<(), BitsError> {
        Self::check_bit_position(bit_pos, self)?;
        let sub = self.subscript(bit_pos);
        let pos = Self::position(bit_pos);
        if set {
            self.bytes[sub] |= pos;
        } else {
            self.bytes[sub] &= !pos;
        }
        Ok(())
    }

    /// Java: `setByte(int bytePos, byte set)`（170-174 行）。
    pub fn set_byte(&mut self, byte_pos: usize, set: u8) -> Result<(), BitsError> {
        Self::check_byte_position(byte_pos, self)?;
        self.bytes[byte_pos] = set;
        Ok(())
    }

    /// Java: `getBit(int bitPos)`（176-180 行）。
    pub fn get_bit(&self, bit_pos: usize) -> Result<bool, BitsError> {
        Self::check_bit_position(bit_pos, self)?;
        Ok((self.bytes[self.subscript(bit_pos)] & Self::position(bit_pos)) != 0)
    }

    /// Java: `getByte(int bytePos)`（182-186 行）。
    pub fn get_byte(&self, byte_pos: usize) -> Result<u8, BitsError> {
        Self::check_byte_position(byte_pos, self)?;
        Ok(self.bytes[byte_pos])
    }

    /// Java: `subscript(int bitPos)`（188-190 行）。
    fn subscript(&self, bit_pos: usize) -> usize {
        bit_pos / 8
    }

    /// Java: `position(int bitPos)`（192-194 行；`1 << bitPos % 8`，
    /// Java 优先级即 `1 << (bitPos % 8)`，此处括号显式——已注）。
    fn position(bit_pos: usize) -> u8 {
        1u8 << (bit_pos % 8)
    }

    /// Java: `checkBytePosition`（196-204 行；注意守卫为 `>` 而非 `>=`，
    /// 逐字保留；消息中 `bytes.length` 为字段拼接——消息逐字）。
    fn check_byte_position(byte_pos: usize, bits: &BitsArray) -> Result<(), BitsError> {
        check_initialized(bits)?;
        // Java:198 `bytePos > byteLength()`；`byteLength()` 返回 `int`，
        // `usize` 比较前无需符号转换（`byte_pos < 0` 不可达）——已注。
        if byte_pos > bits.byte_length() {
            return Err(BitsError(format!(
                "BytePos is greater than {}",
                bits.bytes.len()
            )));
        }
        Ok(())
    }

    /// Java: `checkBitPosition`（206-214 行；守卫为 `>` 而非 `>=`，
    /// `bitPos == bitLength()` 通过检查——逐字保留，已注）。
    fn check_bit_position(bit_pos: usize, bits: &BitsArray) -> Result<(), BitsError> {
        check_initialized(bits)?;
        if bit_pos > bits.bit_length() {
            return Err(BitsError(format!(
                "BitPos is greater than {}",
                bits.bit_length
            )));
        }
        Ok(())
    }
}

impl fmt::Display for BitsArray {
    /// Java: `toString()`（230-259 行）逐字转写：自最高字节向下，
    /// 每字节内高位先行；最高字节不足整字节时仅渲染 `bitLength % 8` 位；
    /// `i % 8 == 0` 时追加换行。
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for i in (0..self.bytes.len()).rev() {
            let mut j: i32 = 7;
            if i == self.bytes.len() - 1 && self.bit_length % 8 > 0 {
                j = (self.bit_length % 8) as i32;
            }
            while j >= 0 {
                let mask = 1u8 << (j as u32);
                if (self.bytes[i] & mask) == mask {
                    write!(f, "1")?;
                } else {
                    write!(f, "0")?;
                }
                j -= 1;
            }
            if i % 8 == 0 {
                writeln!(f)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_constructor_shapes() {
        // Java: `BitsArrayTest.testConstructor`。
        let b = BitsArray::create(8);
        assert!(b.byte_length() == 1 && b.bit_length() == 8);
        let b = BitsArray::create(9);
        assert!(b.byte_length() == 2 && b.bit_length() == 9);
        let b = BitsArray::create(7);
        assert!(b.byte_length() == 1 && b.bit_length() == 7);
    }

    #[test]
    fn d6_constructor_errors_byte_exact() {
        assert_eq!(
            BitsArray::create_with_bit_length(&[], 8).unwrap_err(),
            BitsError("Bytes is empty!".to_string())
        );
        assert_eq!(
            BitsArray::create_with_bit_length(&[0u8], 0).unwrap_err(),
            BitsError("Bit is less than 1.".to_string())
        );
        assert_eq!(
            BitsArray::create_with_bit_length(&[0u8], 7).unwrap_err(),
            BitsError("BitLength is less than bytes.length() * 8".to_string())
        );
    }

    #[test]
    fn d6_set_xor_and_or_not() {
        // Java: `BitsArrayTest.testSet/testAndOr/testXor/testNot`（确定性版）。
        let mut bits = BitsArray::create(8);
        bits.set_byte(0, 0b0000_0100).unwrap();
        let back = bits.clone();
        let val = bits.get_bit(2).unwrap();
        assert!(val);
        bits.set_bit(2, !val).unwrap();
        bits.xor(&back).unwrap();
        assert!(bits.get_bit(2).unwrap());

        let mut bits = BitsArray::create(8);
        bits.set_bit(2, true).unwrap();
        bits.and_bit(2, false).unwrap();
        assert!(!bits.get_bit(2).unwrap());
        bits.or_bit(2, true).unwrap();
        assert!(bits.get_bit(2).unwrap());

        let mut bits = BitsArray::create(8);
        bits.xor_bit(2, true).unwrap();
        assert!(bits.get_bit(2).unwrap());

        let mut bits = BitsArray::create(8);
        bits.set_bit(2, false).unwrap();
        let back = bits.clone();
        bits.not(2).unwrap();
        let mut x = bits.clone();
        x.xor(&back).unwrap();
        assert!(x.get_bit(2).unwrap());
    }

    #[test]
    fn d6_or_merge_all_bits() {
        // Java: `BitsArrayTest.testOr`。
        let mut b1 = BitsArray::create_from_bytes(&[0xff, 0x00]).unwrap();
        let b2 = BitsArray::create_from_bytes(&[0x00, 0xff]).unwrap();
        b1.or(&b2).unwrap();
        for i in 0..b1.bit_length() {
            assert!(b1.get_bit(i).unwrap());
        }
    }

    #[test]
    fn d6_display_bit_rendering() {
        // `0b0000_0100`（单字节）：自高位向下 `00000100` + `\n`（`i % 8 == 0`）。
        let mut bits = BitsArray::create(8);
        bits.set_byte(0, 0b0000_0100).unwrap();
        assert_eq!(format!("{bits}"), "00000100\n");
        // 非整字节：`bitLength = 9` 最高字节渲染 `j = 9 % 8 = 1` 起两比特
        //（Java `toString` 235-244 行逐字：`j` 取余数本身非余数减一——已注）。
        let bits = BitsArray::create(9);
        assert_eq!(format!("{bits}"), "0000000000\n");
    }
}
