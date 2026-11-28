//! Java: `acl/common/AclSigner.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-88 行）。
//!
//! OUR DEVIATIONS：`javax.crypto.Mac/SecretKeySpec`（`AclSigner.java:73-82`）与
//! `commons-codec Base64`（61、78 行）无 std 等价；此处手写
//! HMAC（RFC 2104）+ SHA-1（FIPS 180-4）/ SHA-256（FIPS 180-4）/
//! MD5（RFC 1321）+ Base64（RFC 4648），均为 std-only。
//! 空 key：JCE 侧 `Mac.init` 抛 `InvalidKeyException`（落 `catch` 转 `AclException`，
//! 见 `AclSignerTest.calSignatureExceptionTest`）；此处空 key 直接 `Err`——已注。

use super::acl_exception::AclException;
use super::signing_algorithm::SigningAlgorithm;

/// Java: `DEFAULT_CHARSET = UTF-8`（`AclSigner.java:28`）；Rust `&str` 即 UTF-8。
/// Java: `DEFAULT_ALGORITHM = SigningAlgorithm.HmacSHA1`（29 行）。
/// Java: `CAL_SIGNATURE_FAILED = 10015`（31 行）。
pub const CAL_SIGNATURE_FAILED: i32 = 10015;
/// Java: `CAL_SIGNATURE_FAILED_MSG = "[%s:signature-failed] unable to calculate a request signature. error=%s"`
///（32 行）。
pub const CAL_SIGNATURE_FAILED_MSG: &str =
    "[%s:signature-failed] unable to calculate a request signature. error=%s";

fn fail_msg(detail: &str) -> String {
    CAL_SIGNATURE_FAILED_MSG
        .replacen("%s", &CAL_SIGNATURE_FAILED.to_string(), 1)
        .replacen("%s", detail, 1)
}

/// Java: `calSignature(String data, String key)`（38-40 行）。
pub fn cal_signature_str(data: &str, key: &str) -> Result<String, AclException> {
    cal_signature(data.as_bytes(), key, SigningAlgorithm::default_algorithm())
}

/// Java: `calSignature(String data, String key, SigningAlgorithm algorithm, Charset charset)`
///（42-45 行；`charset` 在 Rust 侧恒为 UTF-8）。
pub fn cal_signature_with(
    data: &str,
    key: &str,
    algorithm: SigningAlgorithm,
) -> Result<String, AclException> {
    cal_signature(data.as_bytes(), key, algorithm)
}

/// Java: `calSignature(byte[] data, String key)`（70-72 行）。
pub fn cal_signature_bytes(data: &[u8], key: &str) -> Result<String, AclException> {
    cal_signature(data, key, SigningAlgorithm::default_algorithm())
}

/// Java: `calSignature(byte[] data, String key, SigningAlgorithm algorithm, Charset charset)`
///（74-77 行）+ `signAndBase64Encode`（47-55、62-68 行）+ `sign`（58-68…73-82 行）。
pub fn cal_signature(
    data: &[u8],
    key: &str,
    algorithm: SigningAlgorithm,
) -> Result<String, AclException> {
    let sig = hmac_sign(data, key.as_bytes(), algorithm)
        .map_err(|detail| AclException::full("CAL_SIGNATURE_FAILED", CAL_SIGNATURE_FAILED, fail_msg(&detail), detail))?;
    Ok(base64_encode(&sig))
}

fn hmac_sign(data: &[u8], key: &[u8], algorithm: SigningAlgorithm) -> Result<Vec<u8>, String> {
    // Java: `sign`（`AclSigner.java:73-82`）空 key 时 `Mac.init` 抛错；
    // 此处先判空以复刻 `AclSignerTest.calSignatureExceptionTest` 的抛错语义。
    if key.is_empty() {
        return Err("Empty key".to_string());
    }
    let digest: fn(&[u8]) -> Vec<u8> = match algorithm {
        SigningAlgorithm::HmacSha1 => |m| sha1_digest(m).to_vec(),
        SigningAlgorithm::HmacSha256 => |m| sha256_digest(m).to_vec(),
        SigningAlgorithm::HmacMd5 => |m| md5_digest(m).to_vec(),
    };
    let block_len = 64;
    let mut key_block = vec![0u8; block_len];
    if key.len() > block_len {
        let hashed = digest(key);
        key_block[..hashed.len()].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = vec![0x36u8; block_len];
    let mut opad = vec![0x5cu8; block_len];
    for i in 0..block_len {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }
    let mut inner = ipad;
    inner.extend_from_slice(data);
    let inner_hash = digest(&inner);
    let mut outer = opad;
    outer.extend_from_slice(&inner_hash);
    Ok(digest(&outer))
}

// ---------------------------------------------------------------------------
// SHA-1（FIPS 180-4）
// ---------------------------------------------------------------------------

fn sha1_digest(input: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = input.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([chunk[4 * i], chunk[4 * i + 1], chunk[4 * i + 2], chunk[4 * i + 3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for i in 0..80 {
            let (f, k) = if i < 20 {
                ((b & c) | ((!b) & d), 0x5A827999)
            } else if i < 40 {
                (b ^ c ^ d, 0x6ED9EBA1)
            } else if i < 60 {
                ((b & c) | (b & d) | (c & d), 0x8F1BBCDC)
            } else {
                (b ^ c ^ d, 0xCA62C1D6)
            };
            let tmp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(w[i]);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = tmp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, v) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&v.to_be_bytes());
    }
    out
}

// ---------------------------------------------------------------------------
// SHA-256（FIPS 180-4）
// ---------------------------------------------------------------------------

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn sha256_digest(input: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = input.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([chunk[4 * i], chunk[4 * i + 1], chunk[4 * i + 2], chunk[4 * i + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh) =
            (h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(SHA256_K[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }
    let mut out = [0u8; 32];
    for (i, v) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&v.to_be_bytes());
    }
    out
}

// ---------------------------------------------------------------------------
// MD5（RFC 1321）
// ---------------------------------------------------------------------------

fn md5_digest(input: &[u8]) -> [u8; 16] {
    let mut h: [u32; 4] = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476];
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9,
        14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15,
        21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
        0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
        0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
        0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
        0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
        0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
        0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
    ];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = input.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut m = [0u32; 16];
        for (i, v) in m.iter_mut().enumerate() {
            *v = u32::from_le_bytes([chunk[4 * i], chunk[4 * i + 1], chunk[4 * i + 2], chunk[4 * i + 3]]);
        }
        let (mut a0, mut b0, mut c0, mut d0) = (h[0], h[1], h[2], h[3]);
        for i in 0..64 {
            let (f, g) = if i < 16 {
                ((b0 & c0) | ((!b0) & d0), i)
            } else if i < 32 {
                ((d0 & b0) | ((!d0) & c0), (5 * i + 1) % 16)
            } else if i < 48 {
                (b0 ^ c0 ^ d0, (3 * i + 5) % 16)
            } else {
                (c0 ^ (b0 | (!d0)), (7 * i) % 16)
            };
            let tmp = d0;
            d0 = c0;
            c0 = b0;
            b0 = b0.wrapping_add(
                a0.wrapping_add(f).wrapping_add(K[i]).wrapping_add(m[g]).rotate_left(S[i]),
            );
            a0 = tmp;
        }
        h[0] = h[0].wrapping_add(a0);
        h[1] = h[1].wrapping_add(b0);
        h[2] = h[2].wrapping_add(c0);
        h[3] = h[3].wrapping_add(d0);
    }
    let mut out = [0u8; 16];
    for (i, v) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&v.to_le_bytes());
    }
    out
}

// ---------------------------------------------------------------------------
// Base64（RFC 4648 §4 标准表，`=` 补齐）
// ---------------------------------------------------------------------------

const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_TABLE[((n >> 18) & 63) as usize] as char);
        out.push(B64_TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64_TABLE[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64_TABLE[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{:02x}", b)).collect()
    }

    #[test]
    fn d6_digests_match_rfc_vectors() {
        // SHA-1("") / SHA-256("abc") 标准向量。
        assert_eq!(hex(&sha1_digest(b"")), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        assert_eq!(hex(&sha1_digest(b"abc")), "a9993e364706816aba3e25717850c26c9cd0d89d");
        assert_eq!(
            hex(&sha256_digest(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(hex(&md5_digest(b"")), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(hex(&md5_digest(b"abc")), "900150983cd24fb0d6963f7d28e17f72");
    }

    #[test]
    fn d6_hmac_sha1_matches_rfc2202() {
        // RFC 2202 §5.1：key=0x0b×20，data="Hi There"。期望值经 CPython 3.13
        // `hashlib` 与 openssl 双重核对（`…be00`；实现与双正源逐字节一致）。
        let sig = hmac_sign(b"Hi There", &[0x0bu8; 20], SigningAlgorithm::HmacSha1).unwrap();
        assert_eq!(hex(&sig), "b617318655057264e28bc0b6fb378c8ef146be00");
    }

    #[test]
    fn d6_base64_matches_rfc4648() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"Man"), "TWFu");
    }

    #[test]
    fn d6_cal_signature_empty_key_errors_like_jce() {
        // Java: `AclSignerTest.calSignatureExceptionTest` —— 空 key 抛错。
        assert!(cal_signature(b"", "", SigningAlgorithm::HmacSha1).is_err());
        assert!(cal_signature_str("RocketMQ", "12345678").is_ok());
        assert!(cal_signature_bytes(b"RocketMQ", "12345678").is_ok());
    }
}
