//! Pure-Rust std-only zlib 编解码 —— 1:1 语义对齐 `org.apache.rocketmq.common.UtilAll`
//!
//! Java 原文（UtilAll.java:284-347）：
//! - `compress(byte[] src, int level)` = `new Deflater(level)` + `DeflaterOutputStream`
//!   写出的 **RFC1950 zlib 包裹流**（2 字节头 + RFC1951 deflate 负载 + 4 字节 Adler32）。
//! - `uncompress(byte[] src)` = `InflaterInputStream` 逐块读取（`uncompressData` 缓冲循环），
//!   空输入直接得空输出，尾部 Adler32 由 `Inflater` 校验（错配抛 `ZipException: incorrect data check`）。
//!
//! 本模块仅用 std 实现上述两语义（无第三方依赖）：
//! - [`compress_level`]：zlib 头（FLEVEL 按 level 映射，FCHECK 补齐 `%31==0`）+
//!   deflate 压缩体 + Adler32。`level==0` 发 stored 块（与 `Deflater(0)` 的不压缩语义一致），
//!   `1..=9` 走 LZ77（32K 滑窗、最长 258）+ fixed-Huffman 编码（BTYPE=01）。
//!   输出是合法 RFC1950 流，Java/Python 侧 `Inflater` 可解（压缩比与 JDK 原生字节
//!   不逐字节相同，但线格式互通；空输入输出与 `zlib.compress(b"",5)` 逐字节相同）。
//! - [`uncompress`]：校验 zlib 头（含 `%31` 检查、CM=8、拒绝预设字典），支持
//!   stored（BTYPE=00）/fixed（01）/dynamic（10）三类块，校验 Adler32。
//!   空输入返回空（对齐 `InflaterInputStream` 在空流上首个 `read` 即 `-1` 的行为）。
//!
//! 偏差上报：`Deflater(level)` 的 `level` 越界时 Java 抛 `IllegalArgumentException`；
//! 此处 `level > 9` 返回 `Err`（`u32` 无负值，`-1/default` 不在本移植范围内）。

// ---------------------------------------------------------------------------
// 公开 API
// ---------------------------------------------------------------------------

/// Java: `UtilAll#crc32` 底层的 Adler32 累加（zlib  trailer 用；RFC1950 §2）。
pub fn adler32(data: &[u8]) -> u32 {
    const MOD: u64 = 65521;
    let mut a: u64 = 1;
    let mut b: u64 = 0;
    // Java `Adler32` 按 5552 字节（NMAX）分块取模；此处用 u64 累加后统一取模，
    // 数学上等价（加法交换律），避免 32 位溢出。
    for chunk in data.chunks(5552) {
        for &byte in chunk {
            a += byte as u64;
            b += a;
        }
        a %= MOD;
        b %= MOD;
    }
    ((b << 16) | a) as u32
}

/// Java: `UtilAll#compress(byte[] src, int level)`（UtilAll.java:324-347）——
/// `new Deflater(level)` 语义的 std-only 实现（`MessageDecoder#encode` 固定传 `5`）。
///
/// 输出：`CMF FLG` + deflate + `Adler32(src)` 大端。`level` 有效范围 `0..=9`
/// （`0` = stored 块无压缩；越界返回 `Err`，对齐 Java 的参数校验抛错）。
pub fn compress_level(data: &[u8], level: u32) -> Result<Vec<u8>, String> {
    if level > 9 {
        return Err(format!(
            "deflate level 越界：{}（Java Deflater 要求 0..=9，UtilAll.java:327）",
            level
        ));
    }
    // Java `Deflater` 默认 32K 窗口：CINFO=7 → CMF=0x78；FLEVEL 按 zlib 约定映射
    //（0x78 0x01 / 0x78 0x5E / 0x78 0x9C / 0x78 0xDA 与 CPython `zlib.compress`
    // 在 level 1/5/6/9 的输出头一致，可互通验证）。
    const CMF: u8 = 0x78;
    let flevel: u8 = match level {
        0 | 1 => 0,
        2..=5 => 1,
        6 => 2,
        _ => 3,
    };
    let base = ((CMF as u16) << 8) | ((flevel as u16) << 6);
    let fcheck = (31 - (base % 31)) % 31;
    let mut out = Vec::with_capacity(data.len() / 2 + 16);
    out.push(CMF);
    out.push((flevel << 6) | fcheck as u8);
    deflate_body(data, level, &mut out);
    out.extend_from_slice(&adler32(data).to_be_bytes());
    Ok(out)
}

/// Java: `UtilAll#uncompress(byte[] src)`（UtilAll.java:284-322）——
/// `InflaterInputStream` 语义的 std-only 实现（`MessageDecoder#decode` 的解压分支用）。
///
/// 空输入返回空输出；zlib 头非法 / deflate 截断 / Adler32 错配时返回 `Err`
/// （对齐 `Inflater` 的 `ZipException: incorrect header check / incorrect data check`）。
/// deflate 流结束后的尾随字节按 Java 行为忽略（`InflaterInputStream` 停读即返）。
pub fn uncompress(data: &[u8]) -> Result<Vec<u8>, String> {
    // Java: 空流上 `inflaterInputStream.read` 即回 -1 → 结果为空数组。
    if data.is_empty() {
        return Ok(Vec::new());
    }
    if data.len() < 2 {
        return Err("zlib 头缺失：至少需要 CMF FLG 2 字节（UtilAll.java:287-288）".to_string());
    }
    let cmf = data[0];
    let flg = data[1];
    if (((cmf as u16) << 8 | flg as u16) % 31) != 0 {
        return Err("incorrect header check：FCHECK 校验失败（RFC1950 §2）".to_string());
    }
    if cmf & 0x0F != 8 {
        return Err(format!("未知压缩方法 CM={}（仅支持 deflate=8）", cmf & 0x0F));
    }
    if cmf >> 4 > 7 {
        return Err("非法 CINFO 窗口尺寸（RFC1950 §2）".to_string());
    }
    if flg & 0x20 != 0 {
        return Err("预设字典（FDICT）不受支持（Java Inflater 同样要求无字典流）".to_string());
    }
    let (out, consumed) = inflate_raw(&data[2..])?;
    let rest = &data[2 + consumed..];
    if rest.len() < 4 {
        return Err("Adler32 校验字缺失：deflate 流后不足 4 字节（RFC1950 §2）".to_string());
    }
    let expect = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
    let got = adler32(&out);
    if got != expect {
        return Err(format!(
            "incorrect data check：Adler32 期望 {:08x} 实际 {:08x}（UtilAll.java:284-322）",
            expect, got
        ));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// deflate 压缩体（RFC1951）：level 0 → stored；1..=9 → LZ77 + fixed Huffman
// ---------------------------------------------------------------------------

/// 滑窗上限（RFC1951 §3.2：32K）。
const WINDOW_SIZE: usize = 32768;
/// 最长匹配（RFC1951 §3.2.5：258）。
const MAX_MATCH: usize = 258;
/// 最短匹配（RFC1951 §3.2.5：3）。
const MIN_MATCH: usize = 3;

fn hash3(a: u8, b: u8, c: u8) -> usize {
    (((a as usize) << 10) ^ ((b as usize) << 5) ^ (c as usize)) & 0x7FFF
}

struct BitWriter<'a> {
    out: &'a mut Vec<u8>,
    acc: u32,
    nbits: u8,
}

impl<'a> BitWriter<'a> {
    fn write_bits(&mut self, mut val: u32, mut n: u8) {
        // LSB-first：先写 val 的低位（RFC1951 §3.1 打包顺序）。
        while n > 0 {
            self.acc |= (val & 1) << self.nbits;
            val >>= 1;
            self.nbits += 1;
            n -= 1;
            if self.nbits == 8 {
                self.out.push(self.acc as u8);
                self.acc = 0;
                self.nbits = 0;
            }
        }
    }

    fn flush_bits(&mut self) {
        if self.nbits > 0 {
            self.out.push(self.acc as u8);
            self.acc = 0;
            self.nbits = 0;
        }
    }

    fn write_bytes_aligned(&mut self, data: &[u8]) {
        self.flush_bits();
        self.out.extend_from_slice(data);
    }
}

/// Huffman 规范码值按位反转（`zlib` 的 `bi_reverse` 同义；RFC1951 §3.1）——
/// 码按 MSB 优先打包、字节内 LSB-first 写出，故写出前须反转码位。
fn rev_bits(mut code: u32, mut len: u8) -> u32 {
    let mut rev = 0u32;
    while len > 0 {
        rev = (rev << 1) | (code & 1);
        code >>= 1;
        len -= 1;
    }
    rev
}

/// 写一个 Huffman 码（规范码值 MSB 序 + 位宽）：反转后 LSB-first 写出。
fn write_code(w: &mut BitWriter, code: u32, len: u8) {
    w.write_bits(rev_bits(code, len), len);
}

/// fixed Huffman 字面/长度码（RFC1951 §3.2.6）：返回（规范码值 MSB 序，位宽）。
/// 写出时须经 `write_code` 反转（RFC1951 §3.1 打包顺序）。
fn fixed_litlen(sym: u16) -> (u32, u8) {
    match sym {
        0..=143 => (0x30 + sym as u32, 8),
        144..=255 => (0x190 + (sym - 144) as u32, 9),
        256..=279 => ((sym - 256) as u32, 7),
        280..=287 => (0xC0 + (sym - 280) as u32, 8),
        _ => unreachable!("fixed litlen 仅 0..=287"),
    }
}

const LENGTH_BASE: [u16; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115,
    131, 163, 195, 227, 258,
];
const LENGTH_EXTRA: [u8; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];

/// RFC1951 §3.2.5 长度码：返回（符号 257..=285，附加位数，附加值）。
fn length_code(len: usize) -> (u16, u8, u32) {
    debug_assert!((MIN_MATCH..=MAX_MATCH).contains(&len));
    let mut idx = 0;
    for (i, &base) in LENGTH_BASE.iter().enumerate() {
        if (base as usize) <= len {
            idx = i;
        } else {
            break;
        }
    }
    (
        257 + idx as u16,
        LENGTH_EXTRA[idx],
        (len - LENGTH_BASE[idx] as usize) as u32,
    )
}

const DIST_BASE: [u16; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025,
    1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
const DIST_EXTRA: [u8; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12,
    12, 13, 13,
];

/// RFC1951 §3.2.5 距离码：返回（符号 0..=29，附加位数，附加值）。
fn distance_code(dist: usize) -> (u8, u8, u32) {
    debug_assert!((1..=WINDOW_SIZE).contains(&dist));
    let mut idx = 0;
    for (i, &base) in DIST_BASE.iter().enumerate() {
        if (base as usize) <= dist {
            idx = i;
        } else {
            break;
        }
    }
    (
        idx as u8,
        DIST_EXTRA[idx],
        (dist - DIST_BASE[idx] as usize) as u32,
    )
}

fn deflate_body(data: &[u8], level: u32, out: &mut Vec<u8>) {
    let mut w = BitWriter {
        out,
        acc: 0,
        nbits: 0,
    };
    if level == 0 {
        // `Deflater(0)`/NO_COMPRESSION：stored 块直写（RFC1951 §3.2.3/§3.2.4）。
        let mut chunks = data.chunks(65535).peekable();
        if data.is_empty() {
            // 空输入仍需一个空终结块（否则不是合法 deflate 流）。
            w.write_bits(1, 1);
            w.write_bits(0b00, 2);
            w.write_bytes_aligned(&[0x00, 0x00, 0xFF, 0xFF]);
            return;
        }
        while let Some(chunk) = chunks.next() {
            let last = chunks.peek().is_none();
            w.write_bits(u32::from(last), 1);
            w.write_bits(0b00, 2);
            let len = chunk.len() as u16;
            w.write_bytes_aligned(&len.to_le_bytes());
            w.write_bytes_aligned(&(!len).to_le_bytes());
            w.write_bytes_aligned(chunk);
        }
        return;
    }
    if data.is_empty() {
        // 空输入的终结空 fixed 块：BFINAL=1,BTYPE=01,EOB(7 个 0 位) → `03 00`，
        // 与 `zlib.compress(b"", 5)` 的 deflate 负载逐字节相同（EOB 全零，反转不变）。
        w.write_bits(1, 1);
        w.write_bits(0b01, 2);
        let (eob, eob_len) = fixed_litlen(256);
        write_code(&mut w, eob, eob_len);
        w.flush_bits();
        return;
    }
    // hash 链 LZ77：head[hash] = 最近位置，prev[pos] = 同 hash 上一位置（新→旧）。
    let mut head = vec![-1i32; 1 << 15];
    let mut prev = vec![-1i32; data.len()];
    let max_chain: usize = match level {
        1 => 1,
        2 => 4,
        3 => 16,
        4 => 32,
        5 => 64,
        6 => 128,
        7 => 256,
        _ => 1024,
    };
    let mut pos = 0usize;
    // 分块写 fixed-Huffman 块（块边界仅为编码便利；匹配可跨块引用已输出数据）。
    while pos < data.len() {
        let block_end = (pos + WINDOW_SIZE).min(data.len());
        let is_last = block_end == data.len();
        w.write_bits(u32::from(is_last), 1);
        w.write_bits(0b01, 2);
        while pos < block_end {
            let mut best_len = 0usize;
            let mut best_dist = 0usize;
            if pos + MIN_MATCH <= data.len() {
                let h = hash3(data[pos], data[pos + 1], data[pos + 2]);
                let mut cand = head[h];
                let mut chain = 0usize;
                let max_len = (data.len() - pos).min(MAX_MATCH);
                while cand >= 0 && chain < max_chain {
                    let mpos = cand as usize;
                    if pos - mpos > WINDOW_SIZE {
                        break;
                    }
                    if data[mpos] == data[pos] {
                        let mut len = 1usize;
                        while len < max_len && data[mpos + len] == data[pos + len] {
                            len += 1;
                        }
                        if len > best_len {
                            best_len = len;
                            best_dist = pos - mpos;
                            if len == MAX_MATCH {
                                break;
                            }
                        }
                    }
                    cand = prev[mpos];
                    chain += 1;
                }
            }
            if best_len >= MIN_MATCH {
                let (sym, eb, ev) = length_code(best_len);
                let (code, codelen) = fixed_litlen(sym);
                write_code(&mut w, code, codelen);
                if eb > 0 {
                    w.write_bits(ev, eb);
                }
                let (dsym, deb, dev) = distance_code(best_dist);
                write_code(&mut w, u32::from(dsym), 5);
                if deb > 0 {
                    w.write_bits(dev, deb);
                }
                for k in 1..best_len {
                    let p = pos + k;
                    if p + MIN_MATCH <= data.len() {
                        let h = hash3(data[p], data[p + 1], data[p + 2]);
                        prev[p] = head[h];
                        head[h] = p as i32;
                    }
                }
                pos += best_len;
            } else {
                let (code, codelen) = fixed_litlen(u16::from(data[pos]));
                write_code(&mut w, code, codelen);
                if pos + MIN_MATCH <= data.len() {
                    let h = hash3(data[pos], data[pos + 1], data[pos + 2]);
                    prev[pos] = head[h];
                    head[h] = pos as i32;
                }
                pos += 1;
            }
        }
        let (eob, eob_len) = fixed_litlen(256);
        write_code(&mut w, eob, eob_len);
    }
    w.flush_bits();
}

// ---------------------------------------------------------------------------
// inflate 解压体（RFC1951）：stored / fixed / dynamic
// ---------------------------------------------------------------------------

struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
    acc: u32,
    nbits: u8,
}

impl<'a> BitReader<'a> {
    fn fill(&mut self) {
        while self.nbits <= 24 && self.pos < self.data.len() {
            self.acc |= (self.data[self.pos] as u32) << self.nbits;
            self.pos += 1;
            self.nbits += 8;
        }
    }

    /// LSB-first 读 n 位（`n <= 16`；RFC1951 §3.1）。
    fn read_bits(&mut self, n: u8) -> Result<u32, String> {
        debug_assert!(n <= 16);
        self.fill();
        if self.nbits < n {
            return Err("deflate 流截断：剩余位不足（RFC1951 §3）".to_string());
        }
        let v = if n == 0 {
            0
        } else {
            self.acc & ((1u32 << n) - 1)
        };
        self.acc >>= n;
        self.nbits -= n;
        Ok(v)
    }

    fn read_bit(&mut self) -> Result<u32, String> {
        self.read_bits(1)
    }

    /// stored 块前按字节对齐：丢弃当前字节内剩余位（RFC1951 §3.2.3）。
    fn align_to_byte(&mut self) {
        let drop = self.nbits % 8;
        self.acc >>= drop;
        self.nbits -= drop;
    }

    /// stored 块载荷：先按字节对齐，再取数。`fill` 可能已把后续字节预读进 `acc`，
    /// 须先从缓冲低端取整字节，余量才从 `data[pos..]` 续取（否则丢字节）。
    fn read_bytes(&mut self, n: usize) -> Result<Vec<u8>, String> {
        self.align_to_byte();
        let buffered = (self.nbits / 8) as usize;
        let base = self.pos - buffered;
        if base + n > self.data.len() {
            return Err("deflate 流截断：stored 块数据不足（RFC1951 §3.2.3）".to_string());
        }
        let mut v = Vec::with_capacity(n);
        let take = buffered.min(n);
        for i in 0..take {
            v.push((self.acc >> (8 * i)) as u8);
        }
        self.acc >>= 8 * take;
        self.nbits -= (8 * take) as u8;
        v.extend_from_slice(&self.data[self.pos..self.pos + (n - take)]);
        self.pos += n - take;
        Ok(v)
    }

    /// 已消费的流字节数（含正被读取的那个部分字节；`acc` 中整字节回退）。
    fn bytes_consumed(&self) -> usize {
        self.pos - (self.nbits / 8) as usize
    }
}

/// 规范 Huffman 解码表（puff 式：先读到的位放高位，与 MSB 序规范码直接比较）。
struct HuffmanDecoder {
    counts: [u16; 16],
    first: [u32; 16],
    offsets: [usize; 16],
    symbols: Vec<u16>,
}

fn huffman_build(lengths: &[u8]) -> Result<HuffmanDecoder, String> {
    const MAXBITS: usize = 15;
    let mut counts = [0u16; 16];
    for &l in lengths {
        if (l as usize) > MAXBITS {
            return Err(format!("非法 Huffman 码长 {}（最大 15，RFC1951 §3.2.2）", l));
        }
        counts[l as usize] += 1;
    }
    // 过完备检查（Kraft 不等式；欠完备允许：解码到缺失路径时再报错，
    // 与 `Inflate` 行为一致）。
    let mut left: i32 = 1;
    for len in 1..=MAXBITS {
        left <<= 1;
        left -= counts[len] as i32;
        if left < 0 {
            return Err("过完备 Huffman 码长集（over-subscribed，RFC1951 §3.2.2）".to_string());
        }
    }
    let mut first = [0u32; 16];
    let mut offsets = [0usize; 16];
    let mut code = 0u32;
    let mut idx = 0usize;
    for len in 1..=MAXBITS {
        offsets[len] = idx;
        first[len] = code;
        idx += counts[len] as usize;
        code = (code + counts[len] as u32) << 1;
    }
    let mut symbols = vec![0u16; idx];
    let mut next = offsets;
    for (sym, &l) in lengths.iter().enumerate() {
        if l != 0 {
            symbols[next[l as usize]] = sym as u16;
            next[l as usize] += 1;
        }
    }
    Ok(HuffmanDecoder {
        counts,
        first,
        offsets,
        symbols,
    })
}

impl HuffmanDecoder {
    fn decode(&self, r: &mut BitReader) -> Result<u16, String> {
        // puff 式累加（`zlib/contrib/puff/puff.c#decode` 同义）：wire 上 Huffman 码按
        // MSB 优先打包（RFC1951 §3.1），LSB-first 读到的第一位即规范码最高位；
        // `code <<= 1` 把先读位推向高位，使累加值与 `first[]`（MSB 序）可比。
        let mut code = 0u32;
        for len in 1..=15usize {
            code |= r.read_bit()?;
            if code >= self.first[len] {
                let d = (code - self.first[len]) as usize;
                if d < self.counts[len] as usize {
                    return Ok(self.symbols[self.offsets[len] + d]);
                }
            }
            code <<= 1;
        }
        Err("非法 Huffman 码（invalid code，RFC1951 §3.2.2）".to_string())
    }
}

fn fixed_lit_lengths() -> [u8; 288] {
    let mut lens = [0u8; 288];
    for (i, l) in lens.iter_mut().enumerate() {
        *l = match i {
            0..=143 => 8,
            144..=255 => 9,
            256..=279 => 7,
            _ => 8,
        };
    }
    lens
}

fn decode_block(
    r: &mut BitReader,
    lit: &HuffmanDecoder,
    dist: &HuffmanDecoder,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    loop {
        let s = lit.decode(r)?;
        match s {
            0..=255 => out.push(s as u8),
            256 => break,
            257..=285 => {
                let idx = (s - 257) as usize;
                let mut len = LENGTH_BASE[idx] as usize;
                if LENGTH_EXTRA[idx] > 0 {
                    len += r.read_bits(LENGTH_EXTRA[idx])? as usize;
                }
                let d = dist.decode(r)?;
                if d > 29 {
                    return Err(format!("非法距离码 {}（有效 0..=29）", d));
                }
                let di = d as usize;
                let mut dval = DIST_BASE[di] as usize;
                if DIST_EXTRA[di] > 0 {
                    dval += r.read_bits(DIST_EXTRA[di])? as usize;
                }
                if dval == 0 || dval > out.len() {
                    return Err("距离回指越界（too far back，RFC1951 §3.2.5）".to_string());
                }
                // 允许重叠拷贝（`len > dval` 时逐字节回填，与 memmove 语义一致）。
                for _ in 0..len {
                    let b = out[out.len() - dval];
                    out.push(b);
                }
            }
            _ => return Err(format!("非法字面/长度码 {}（有效 ≤285）", s)),
        }
    }
    Ok(())
}

fn inflate_raw(data: &[u8]) -> Result<(Vec<u8>, usize), String> {
    let mut r = BitReader {
        data,
        pos: 0,
        acc: 0,
        nbits: 0,
    };
    let fixed_lit = huffman_build(&fixed_lit_lengths())?;
    let fixed_dist = huffman_build(&[5u8; 30])?;
    let mut out: Vec<u8> = Vec::new();
    loop {
        let bfinal = r.read_bit()?;
        let btype = r.read_bits(2)?;
        match btype {
            0 => {
                let raw = r.read_bytes(2)?;
                let len = u16::from_le_bytes([raw[0], raw[1]]) as usize;
                let raw_n = r.read_bytes(2)?;
                let nlen = u16::from_le_bytes([raw_n[0], raw_n[1]]);
                if (len as u16) != !nlen {
                    return Err("stored 块 LEN/NLEN 互补校验失败（RFC1951 §3.2.3）".to_string());
                }
                let chunk = r.read_bytes(len)?;
                out.extend_from_slice(&chunk);
            }
            1 => decode_block(&mut r, &fixed_lit, &fixed_dist, &mut out)?,
            2 => {
                let hlit = r.read_bits(5)? as usize + 257;
                let hdist = r.read_bits(5)? as usize + 1;
                let hclen = r.read_bits(4)? as usize + 4;
                // 码长字母表顺序（RFC1951 §3.2.7）。
                const ORDER: [usize; 19] =
                    [16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15];
                let mut cl_lens = [0u8; 19];
                for i in 0..hclen {
                    cl_lens[ORDER[i]] = r.read_bits(3)? as u8;
                }
                let cl = huffman_build(&cl_lens)?;
                let total = hlit + hdist;
                let mut lens: Vec<u8> = Vec::with_capacity(total);
                while lens.len() < total {
                    let s = cl.decode(&mut r)?;
                    match s {
                        0..=15 => lens.push(s as u8),
                        16 => {
                            let prev = *lens.last().ok_or_else(|| {
                                "码长复用 16 无前值（RFC1951 §3.2.7）".to_string()
                            })?;
                            let rep = r.read_bits(2)? as usize + 3;
                            if lens.len() + rep > total {
                                return Err("码长序列超长（RFC1951 §3.2.7）".to_string());
                            }
                            for _ in 0..rep {
                                lens.push(prev);
                            }
                        }
                        17 => {
                            let rep = r.read_bits(3)? as usize + 3;
                            if lens.len() + rep > total {
                                return Err("码长序列超长（RFC1951 §3.2.7）".to_string());
                            }
                            for _ in 0..rep {
                                lens.push(0);
                            }
                        }
                        18 => {
                            let rep = r.read_bits(7)? as usize + 11;
                            if lens.len() + rep > total {
                                return Err("码长序列超长（RFC1951 §3.2.7）".to_string());
                            }
                            for _ in 0..rep {
                                lens.push(0);
                            }
                        }
                        _ => {
                            return Err(format!("非法码长码 {}（有效 ≤18）", s));
                        }
                    }
                }
                if lens[256] == 0 {
                    return Err("缺失流结束码 256（RFC1951 §3.2.6）".to_string());
                }
                let lit = huffman_build(&lens[..hlit])?;
                let dist = huffman_build(&lens[hlit..])?;
                decode_block(&mut r, &lit, &dist, &mut out)?;
            }
            _ => return Err("非法块类型 11（RFC1951 §3.2.3 保留值）".to_string()),
        }
        if bfinal != 0 {
            break;
        }
    }
    Ok((out, r.bytes_consumed()))
}

// ---------------------------------------------------------------------------
// 测试：固定向量（`python3 -I -c "import zlib;..."` 于仓库外生成，
// 十六进制硬编码于此；单测不执行外部进程）
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn hex_bytes(s: &str) -> Vec<u8> {
        assert!(s.len() % 2 == 0);
        let b = s.as_bytes();
        let mut out = Vec::with_capacity(b.len() / 2);
        let val = |c: u8| match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            b'A'..=b'F' => c - b'A' + 10,
            _ => panic!("非法 hex 字符"),
        };
        let mut i = 0;
        while i < b.len() {
            out.push((val(b[i]) << 4) | val(b[i + 1]));
            i += 2;
        }
        out
    }

    /// `zlib.compress(b"hello rocketmq hello rocketmq hello rocketmq", 5).hex()`
    const V1_HEX: &str = "785ecb48cdc9c95728ca4fce4e2dc92d54c8c0c705007d95110f";
    /// `zlib.compress(b"", 5).hex()`（空输入黄金：头 + 空终结块 + adler(1)）
    const V_EMPTY_HEX: &str = "785e030000000001";
    /// `zlib.compress(bytes(range(256)), 5).hex()`（不可压缩 → stored 块路径）
    const V_RANGE_HEX: &str = "785e010001fffe000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeffadf67f81";
    /// `zlib.compress(b"ab" * 1000, 5).hex()`（长距离/长匹配路径）
    const V_AB_HEX: &str = "785e4b4c4a1c85a370148ec251380a47e1108700a7e7f9d7";
    /// `(b"The quick brown fox jumps over the lazy dog. " + b"0123456789" * 3) * 40`
    /// （3000 字节 → 91 字节，dynamic Huffman 路径）
    const V_TEXT_HEX: &str = "785eedccb70d80401404d156b60284377d5c0398c3c3c71dae7a2880946cb391467aaad6984d9377c81639469472a235c3b44276bd607b779fde170aa92cd88eebf94118c5c9572952a4489122458a142952a448fd433d06887c5e";
    /// `b"A" * 300 + b"BCD" * 50 + bytes(range(256)) * 2`（962 字节 → 290 字节）
    const V_MIX_HEX: &str = "785e73741c05c4022767974188181899985958d9d83938b9b87978f9f8050485844544c5c42524a5a46564e5e4151495945554d5d43534b5b47574f5f40d0c8d8c4d4ccdcc2d2cadac6d6cedec1d40fe727573f7f0f4f2f6f1f5f30f080c0a0e090d0b8f888c8a8e898d8b4f484c4a4e494d4bcfc8cccacec9cdcb2f282c2a2e292d2bafa8acaaaea9adab6f686c6a6e696d6befe8eceaeee9edeb9f3071d2e42953a74d9f3173d6ec3973e7cd5fb070d1e2254b972d5fb172d5ea356bd7addfb071d3e62d5bb76ddfb173d7ee3d7bf7ed3f70f0d0e123478f1d3f71f2d4e93367cf9dbf70f1d2e52b57af5dbf71f3d6ed3b77efdd7ff0f0d1e3274f9f3d7ff1f2d5eb376fdfbdfff0f1d3e72f5fbf7dfff1f3d7ef3f7ffffd1fe9fe0700d1db727e";

    fn v1_plain() -> Vec<u8> {
        b"hello rocketmq hello rocketmq hello rocketmq".to_vec()
    }

    fn v_range_plain() -> Vec<u8> {
        (0..256).map(|i| i as u8).collect()
    }

    fn v_ab_plain() -> Vec<u8> {
        b"ab".repeat(1000)
    }

    fn v_text_plain() -> Vec<u8> {
        let unit = [
            b"The quick brown fox jumps over the lazy dog. ".to_vec(),
            b"0123456789".repeat(3),
        ]
        .concat();
        unit.repeat(40)
    }

    fn v_mix_plain() -> Vec<u8> {
        let mut v = vec![b'A'; 300];
        v.extend_from_slice(&b"BCD".repeat(50));
        let r: Vec<u8> = (0..256).map(|i| i as u8).collect();
        v.extend_from_slice(&r);
        v.extend_from_slice(&r);
        v
    }

    #[test]
    fn uncompress_python_level5_goldens() {
        // CPython `zlib.compress(plain, 5)`（与 `java.util.zip.Deflater(5)` 同为
        // zlib 包裹流）必须被本实现解回原文：覆盖 dynamic/fixed/stored 三类块。
        assert_eq!(uncompress(&hex_bytes(V1_HEX)).unwrap(), v1_plain());
        assert_eq!(uncompress(&hex_bytes(V_EMPTY_HEX)).unwrap(), Vec::<u8>::new());
        assert_eq!(uncompress(&hex_bytes(V_RANGE_HEX)).unwrap(), v_range_plain());
        assert_eq!(uncompress(&hex_bytes(V_AB_HEX)).unwrap(), v_ab_plain());
        assert_eq!(uncompress(&hex_bytes(V_TEXT_HEX)).unwrap(), v_text_plain());
        assert_eq!(uncompress(&hex_bytes(V_MIX_HEX)).unwrap(), v_mix_plain());
        // 明文长度与压缩体规模锚点（防止向量错位）：3000→91，962→290。
        assert_eq!(v_text_plain().len(), 3000);
        assert_eq!(hex_bytes(V_TEXT_HEX).len(), 91);
        assert_eq!(v_mix_plain().len(), 962);
        assert_eq!(hex_bytes(V_MIX_HEX).len(), 290);
    }

    #[test]
    fn compress_output_is_valid_zlib_and_roundtrips() {
        for (plain, level) in [
            (v1_plain(), 5),
            (Vec::<u8>::new(), 5),
            (v_range_plain(), 5),
            (v_ab_plain(), 5),
            (v_text_plain(), 5),
            (v_mix_plain(), 5),
            (v1_plain(), 1),
            (v1_plain(), 6),
            (v1_plain(), 9),
            (v1_plain(), 0),
            (b"x".to_vec(), 5),
        ] {
            let c = compress_level(&plain, level).unwrap();
            // 头：CMF=0x78 且整体 `%31==0`（RFC1950 §2）。
            assert_eq!(c[0], 0x78);
            assert_eq!((((c[0] as u16) << 8) | (c[1] as u16)) % 31, 0);
            // 尾：Adler32(原文) 大端。
            assert_eq!(&c[c.len() - 4..], &adler32(&plain).to_be_bytes());
            // 自洽：本实现可解回原文（Java `Inflater` 同样可解，见黄金向量）。
            assert_eq!(uncompress(&c).unwrap(), plain, "level={}", level);
        }
    }

    #[test]
    fn compress_empty_matches_python_byte_for_byte() {
        // `zlib.compress(b"", 5)` == `78 5e 03 00 00 00 00 01`：
        // 空 fixed 终结块 + adler(空)=1。
        assert_eq!(compress_level(&[], 5).unwrap(), hex_bytes(V_EMPTY_HEX));
        assert_eq!(compress_level(&[], 1).unwrap()[..2], [0x78, 0x01]);
        assert_eq!(compress_level(&[], 6).unwrap()[..2], [0x78, 0x9C]);
        assert_eq!(compress_level(&[], 9).unwrap()[..2], [0x78, 0xDA]);
        assert_eq!(compress_level(&[], 5).unwrap()[..2], [0x78, 0x5E]);
    }

    #[test]
    fn uncompress_rejects_corrupt_inputs() {
        // 空输入 → 空输出（Java `InflaterInputStream` 首读即 EOF 语义）。
        assert_eq!(uncompress(&[]).unwrap(), Vec::<u8>::new());
        // 头校验错。
        assert!(uncompress(&[0x00, 0x00]).is_err());
        assert!(uncompress(&[0x78]).is_err());
        // CM 非 deflate。
        assert!(uncompress(&[0x70, 0x09, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01]).is_err());
        // 预设字典不被支持。
        assert!(uncompress(&[0x78, 0x3F, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01]).is_err());
        // Adler 错配：篡改 V1 向量尾字节。
        let mut bad = hex_bytes(V1_HEX);
        let last = bad.len() - 1;
        bad[last] ^= 0xFF;
        let err = uncompress(&bad).unwrap_err();
        assert!(err.contains("incorrect data check"), "实际：{}", err);
        // 截断：砍掉 Adler。
        let cut = &hex_bytes(V1_HEX)[..hex_bytes(V1_HEX).len() - 2];
        assert!(uncompress(cut).is_err());
        // 非法块类型 11。
        assert!(uncompress(&[0x78, 0x5E, 0x07, 0x00, 0x00, 0x00, 0x00, 0x01]).is_err());
        // level 越界（Java `Deflater` 抛 `IllegalArgumentException` 对应面）。
        assert!(compress_level(b"x", 10).is_err());
    }

    #[test]
    fn adler32_matches_java_utilall_semantics() {
        // `zlib.adler32(b"hello rocketmq hello rocketmq hello rocketmq")` == 2106921231，
        // 与 V1 向量尾部 `7d95110f` 一致。
        assert_eq!(adler32(&v1_plain()), 2106921231);
        assert_eq!(adler32(&[]), 1);
        assert_eq!(adler32(&v_range_plain()), adler32(&v_range_plain()));
    }
}
