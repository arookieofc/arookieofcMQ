//! RocketMQSerializable —— 1:1 对齐
//! `org.apache.rocketmq.remoting.protocol.RocketMQSerializable`
//! （组帧部分对齐 `org.apache.rocketmq.remoting.protocol.RemotingCommand`
//! 的 `encode` / `decode`；JSON 头分支对齐
//! `org.apache.rocketmq.remoting.protocol.RemotingSerializable`）
//!
//! RocketMQ 私有二进制协议的编解码。线上帧布局（Java `RemotingCommand#encode`
//! → `NettyEncoder` 写出；反方向 netty `LengthFieldBasedFrameDecoder` 按
//! 总长分帧 → `RemotingCommand#decode`）：
//!
//! ```text
//! int32   总长 length = 4 + headerLen + bodyLen
//!         —— 帧内除本字段自身外的全部字节数（整帧字节数 = length + 4）
//! byte[4] markProtocolType(headerLen)（Java: RemotingCommand#markProtocolType）
//!         —— [0] = serializeType（1=ROCKETMQ，0=JSON）
//!            [1] = (headerLen >> 16) & 0xFF
//!            [2] = (headerLen >> 8) & 0xFF
//!            [3] = headerLen & 0xFF
//! header[headerLen] —— RemotingCommand#headerEncode 按 serializeType
//!         二选一：
//!         ROCKETMQ → RocketMQSerializable#rocketMQProtocolEncode 输出：
//!             int16 code / byte language / int16 version / int32 opaque /
//!             int32 flag / int32 remarkLen + remark 字节（0 = null 或空串）/
//!             int32 extLen + 连接块 [int16 keyLen][key][int32 valLen][val] ...
//!         JSON → RemotingSerializable#encode 输出（fastjson JSON 文本，
//!             见 `json_header_encode`；Java 默认 serializeType 即 JSON）
//! body[bodyLen]
//! ```
//!
//! 函数 ↔ Java 对照：
//!
//! | Rust                  | Java                                                  |
//! |-----------------------|-------------------------------------------------------|
//! | `encode`              | `RocketMQSerializable#rocketMQProtocolEncode`         |
//! | `decode`              | `RocketMQSerializable#rocketMQProtocolDecode`         |
//! | `json_header_encode`  | `RemotingSerializable#encode`（JSON 头写出，fastjson） |
//! | `json_header_decode`  | `RemotingSerializable#decode`（JSON 头解析，fastjson） |
//! | `encode_frame`        | `RemotingCommand#encode`（int32 总长 + 帧体）         |
//! | `decode_frame`        | `RemotingCommand#decode`（完整帧，含 int32 总长）     |
//! | `read_frame`          | `NettyDecoder`（LengthFieldBasedFrameDecoder 分帧）   |
//! | `write_frame`         | `NettyEncoder`                                        |

use std::collections::HashMap;
use std::io::{self, Read, Write};

use super::command::{LanguageCode, RemotingCommand};

/// Java: NettyDecoder#FRAME_MAX_LENGTH —— 单帧上限 16MB，
/// 超限 netty 抛 TooLongFrameException 后关闭连接。
const FRAME_MAX_LENGTH: usize = 16777216;

// ---------------------------------------------------------------------------
// SerializeType —— 对齐 org.apache.rocketmq.remoting.protocol.SerializeType
// ---------------------------------------------------------------------------

/// Java: SerializeType（JSON=0, ROCKETMQ=1）
///
/// Java 服务端默认 serializeTypeConfigInThisServer=JSON（可用系统属性
/// `rocketmq.serialize.type` / 环境变量 `ROCKETMQ_SERIALIZE_TYPE` 覆盖为
/// ROCKETMQ）。两个分支此处都支持：JSON 头走 `json_header_decode`
/// （std-only 手写极简 fastjson 解析），ROCKETMQ 头走 `decode`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SerializeType {
    /// Java: JSON((byte) 0)
    Json = 0,
    /// Java: ROCKETMQ((byte) 1) —— RocketMQ 私有二进制协议
    RocketMq = 1,
}

impl SerializeType {
    /// Java: SerializeType#getCode
    pub fn code(self) -> u8 {
        self as u8
    }

    /// Java: SerializeType#valueOf(byte) —— 未知值返回 null
    /// （headerDecode 落到 default 分支 → decode 返回 null → 连接关闭）。
    pub fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(SerializeType::Json),
            1 => Some(SerializeType::RocketMq),
            _ => None,
        }
    }

    /// Java: SerializeType#valueOf(String) —— 大小写敏感；未知抛
    /// IllegalArgumentException（此处返 None，把"抛"留给调用点的 Java
    /// 对应位置，见 `parse_serialize_type_config`）。
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "JSON" => Some(SerializeType::Json),
            "ROCKETMQ" => Some(SerializeType::RocketMq),
            _ => None,
        }
    }

    /// fastjson 枚举名写出（wire 实证：`"serializeTypeCurrentRPC":"JSON"`）。
    pub fn name(self) -> &'static str {
        match self {
            SerializeType::Json => "JSON",
            SerializeType::RocketMq => "ROCKETMQ",
        }
    }
}

// ---------------------------------------------------------------------------
// 写出 —— Java: RocketMQSerializable#rocketMQProtocolEncode / mapSerialize
// ---------------------------------------------------------------------------

fn put_i16(buf: &mut Vec<u8>, v: i16) {
    buf.extend_from_slice(&v.to_be_bytes());
}

fn put_i32(buf: &mut Vec<u8>, v: i32) {
    buf.extend_from_slice(&v.to_be_bytes());
}

fn put_byte(buf: &mut Vec<u8>, v: u8) {
    buf.push(v);
}

/// Java: RocketMQSerializable#mapSerialize(HashMap) —— extFields 连接块
///
/// ```text
/// [int16 keyLen][key][int32 valLen][val] ...（逐条串接，无数量前缀，
/// 总长由外层 int32 extLen 界定）
/// ```
///
/// Java 按 `map.entrySet()` 的 HashMap 迭代序写出 —— 由 hash 分布决定，
/// 跨 JVM/插入序不确定，Java 自身即不存在"对齐基准"。序列化前按 key
/// 排序是 Rust 侧唯一可复现的选择（黄金字节测试的前提）。两侧解码端
/// （`mapDeserialize` / `map_deserialize`）均按长度前缀逐条读取，
/// 对条目顺序不敏感 —— 排序仅影响线上字节形态，不影响互操作。
fn map_serialize(map: &HashMap<String, String>) -> Vec<u8> {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort(); // Java HashMap 迭代序不定 → 按 key 排序保证字节稳定
    let mut buf = Vec::new();
    for k in keys {
        let v = &map[k];
        let kb = k.as_bytes();
        let vb = v.as_bytes();
        // Java: putShort((short) key.length) —— key 字节数超 32767 时
        // 与 Java 同样发生 short 截断（Java 原样缺陷，保持一致）
        put_i16(&mut buf, kb.len() as i16);
        buf.extend_from_slice(kb);
        put_i32(&mut buf, vb.len() as i32);
        buf.extend_from_slice(vb);
    }
    buf
}

/// Java: RocketMQSerializable#rocketMQProtocolEncode(RemotingCommand)
///
/// 编码 header 段。不含 markProtocolType 4 字节区、不含外层 int32 总长、
/// 不含 body —— Java 中这三者由 `RemotingCommand#encode` 统一组帧
/// （见 `encode_frame`）；对应 `RemotingCommand#headerEncode` 的
/// ROCKETMQ 分支。
pub fn encode(cmd: &RemotingCommand) -> Vec<u8> {
    let mut buf = Vec::with_capacity(21 + cmd.remark.as_ref().map_or(0, |s| s.len()));
    // int code(~32767) —— Java: putShort((short) getCode())，超界同 Java 截断
    put_i16(&mut buf, cmd.code as i16);
    // LanguageCode language
    put_byte(&mut buf, cmd.language.to_byte());
    // int version(~32767) —— Java: putShort((short) getVersion())
    put_i16(&mut buf, cmd.version);
    // int opaque —— Java opaque 即 int32（putInt(getOpaque())）
    put_i32(&mut buf, cmd.opaque as i32);
    // int flag
    put_i32(&mut buf, cmd.flag);
    // String remark —— int32 裸字节长度，0 = null 或空串（Java 无 +1 偏移）
    match cmd.remark.as_deref().filter(|s| !s.is_empty()) {
        Some(s) => {
            let b = s.as_bytes();
            put_i32(&mut buf, b.len() as i32);
            buf.extend_from_slice(b);
        }
        None => put_i32(&mut buf, 0),
    }
    // HashMap<String, String> extFields —— int32 连接块总长 + 连接块（空 → 0）
    if cmd.ext_fields.is_empty() {
        put_i32(&mut buf, 0);
    } else {
        let block = map_serialize(&cmd.ext_fields);
        put_i32(&mut buf, block.len() as i32);
        buf.extend_from_slice(&block);
    }
    buf
}

/// Java: RemotingCommand#markProtocolType(int source, SerializeType type)
///
/// `[0]=serializeType, [1..3]=source(headerLen) 大端低 24 位`。
fn mark_protocol_type(source: usize, serialize_type: SerializeType) -> [u8; 4] {
    let source = source & 0xFFFFFF;
    [
        serialize_type.code(),
        ((source >> 16) & 0xFF) as u8,
        ((source >> 8) & 0xFF) as u8,
        (source & 0xFF) as u8,
    ]
}

/// Java: RemotingSerializable#encode(RemotingCommand)
///（`JSON.toJSONString(cmd, false)`，fastjson 1.2.x；键集合/键序/转义/
/// 空值策略均经真机实证，见 `json_header_golden_bytes`）。
///
/// 键序（字母序 —— fastjson bean 属性序，对 4.9.2 RemotingCommand 的实测
/// 输出）：code / extFields? / flag / language / opaque / remark? /
/// serializeTypeCurrentRPC / version。
///
/// 空值策略（fastjson 默认跳过 null）：
/// - remark=`None` → 键省略；`Some("")` → 写 `"remark":""`（实证）；
/// - extFields 为空 → 键省略。
///   此时与 Java 有一处有意差：Java 仅在 map 非 null（即 customHeader 挂载过）
///   且为空时才写 `"extFields":{}`；Rust 侧 Option 与空无法区分（`HashMap`
///   无 null），统一省略 —— 该情形解码等价（`{}` 与缺键都落空表），
///   且线上只出现在无字段自定义头的请求中，罕见。
/// - `serializeTypeCurrentRPC` 为非空枚举恒在
///   （实证 BARE 帧 `"serializeTypeCurrentRPC":"JSON"`）。
///
/// 转义（fastjson 实证）：`"` → `\"`、`\\` → `\\`、0x08/09/0A/0C/0D →
/// `\b \t \n \f \r` 短形式、其余 <0x20 与 0x7F → `\u00xx`（小写）、
/// `/` 与非 ASCII（UTF-8 原字节）不转义。
///
/// extFields 条目序：Java 为 HashMap 迭代序（无定义）；Rust 按 key 排序
/// 保证字节可复现（`map_serialize` 同例）。
///
/// language=`Unknown` 写 `"UNKNOWN"`（Java 不可能产生；解码侧按未知名
/// 拒绝，对齐 fastjson JSONException —— Rust 侧扩展，见 `LanguageCode#name`）。
pub fn json_header_encode(cmd: &RemotingCommand) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"{\"code\":");
    push_json_int(&mut buf, cmd.code as i64);
    if !cmd.ext_fields.is_empty() {
        buf.extend_from_slice(b",\"extFields\":{");
        let mut keys: Vec<&String> = cmd.ext_fields.keys().collect();
        keys.sort();
        for (i, k) in keys.iter().enumerate() {
            if i > 0 {
                buf.push(b',');
            }
            buf.push(b'"');
            json_escape_into(&mut buf, k);
            buf.extend_from_slice(b"\":\"");
            json_escape_into(&mut buf, &cmd.ext_fields[*k]);
            buf.push(b'"');
        }
        buf.push(b'}');
    }
    buf.extend_from_slice(b",\"flag\":");
    push_json_int(&mut buf, cmd.flag as i64);
    buf.extend_from_slice(b",\"language\":\"");
    buf.extend_from_slice(cmd.language.name().as_bytes());
    buf.push(b'"');
    buf.extend_from_slice(b",\"opaque\":");
    push_json_int(&mut buf, cmd.opaque);
    if let Some(remark) = cmd.remark.as_deref() {
        buf.extend_from_slice(b",\"remark\":\"");
        json_escape_into(&mut buf, remark);
        buf.push(b'"');
    }
    buf.extend_from_slice(b",\"serializeTypeCurrentRPC\":\"");
    buf.extend_from_slice(cmd.serialize_type_current_rpc.name().as_bytes());
    buf.extend_from_slice(b"\",\"version\":");
    push_json_int(&mut buf, cmd.version as i64);
    buf.push(b'}');
    buf
}

fn push_json_int(buf: &mut Vec<u8>, v: i64) {
    buf.extend_from_slice(v.to_string().as_bytes());
}

/// fastjson 字符串转义写出（语义见 `json_header_encode`）。
fn json_escape_into(buf: &mut Vec<u8>, s: &str) {
    for c in s.chars() {
        match c {
            '"' => buf.extend_from_slice(b"\\\""),
            '\\' => buf.extend_from_slice(b"\\\\"),
            '\u{08}' => buf.extend_from_slice(b"\\b"),
            '\u{09}' => buf.extend_from_slice(b"\\t"),
            '\u{0A}' => buf.extend_from_slice(b"\\n"),
            '\u{0C}' => buf.extend_from_slice(b"\\f"),
            '\u{0D}' => buf.extend_from_slice(b"\\r"),
            c if (c as u32) < 0x20 || (c as u32) == 0x7F => {
                buf.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes())
            }
            _ => {
                let mut tmp = [0u8; 4];
                buf.extend_from_slice(c.encode_utf8(&mut tmp).as_bytes());
            }
        }
    }
}

/// Java: RemotingCommand#encode —— 完整帧（int32 总长 + 帧体）。
///
/// ```text
/// int32   总长 = 4 + headerLen + bodyLen（帧内除本字段外的全部字节数）
/// byte[4] markProtocolType(headerLen, serializeType)
/// header[headerLen]
/// body[bodyLen]
/// ```
///
/// header 按 `serializeTypeCurrentRPC` 二选一（Java `headerEncode`）：
/// ROCKETMQ → `encode`（`rocketMQProtocolEncode`），JSON → `json_header_encode`
///（`RemotingSerializable#encode`，fastjson）。Java 默认 serializeType 即 JSON
///（无配置时线上走 JSON 头）；解码侧两分支完整支持（`decode_stripped`），
/// 保证与默认配置的 Java 服务端互操作。
pub fn encode_frame(cmd: &RemotingCommand) -> Vec<u8> {
    let header = match cmd.serialize_type_current_rpc {
        SerializeType::RocketMq => encode(cmd),
        SerializeType::Json => json_header_encode(cmd),
    };
    let body = cmd.body.as_deref().unwrap_or(&[]);
    // Java: 1> length = 4（header length 区自身）; 2> += headerData.length;
    //      3> += body.length
    let length = 4 + header.len() + body.len();
    let mut frame = Vec::with_capacity(4 + length);
    // length
    put_i32(&mut frame, length as i32);
    // Java: markProtocolType(headerData.length, serializeTypeCurrentRPC)
    frame.extend_from_slice(&mark_protocol_type(header.len(), cmd.serialize_type_current_rpc));
    // header data
    frame.extend_from_slice(&header);
    // body data
    frame.extend_from_slice(body);
    frame
}

// ---------------------------------------------------------------------------
// 读取 —— Java: RocketMQSerializable#rocketMQProtocolDecode / mapDeserialize
// ---------------------------------------------------------------------------

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }
    fn byte(&mut self) -> io::Result<u8> {
        if self.remaining() < 1 {
            return Err(eof());
        }
        let b = self.buf[self.pos];
        self.pos += 1;
        Ok(b)
    }
    fn i16(&mut self) -> io::Result<i16> {
        if self.remaining() < 2 {
            return Err(eof());
        }
        let v = i16::from_be_bytes(self.buf[self.pos..self.pos + 2].try_into().unwrap());
        self.pos += 2;
        Ok(v)
    }
    fn i32(&mut self) -> io::Result<i32> {
        if self.remaining() < 4 {
            return Err(eof());
        }
        let v = i32::from_be_bytes(self.buf[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        Ok(v)
    }
    /// 消费 n 字节并返回其切片（不足则视为截断）。
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if self.remaining() < n {
            return Err(eof());
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
}

fn eof() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "frame truncated")
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// Java: RocketMQSerializable#mapDeserialize(byte[])
///
/// 按 `[int16 keyLen][key][int32 valLen][val]` 连续读取直到块耗尽；
/// 重复 key 后写覆盖（Java HashMap.put 同义）。
fn map_deserialize(bytes: &[u8]) -> io::Result<HashMap<String, String>> {
    let mut r = Reader::new(bytes);
    let mut map = HashMap::new();
    while r.remaining() > 0 {
        // Java: new byte[负数] → NegativeArraySizeException
        let key_len = r.i16()?;
        if key_len < 0 {
            return Err(invalid("negative ext key length"));
        }
        let key = String::from_utf8_lossy(r.take(key_len as usize)?).into_owned();
        let val_len = r.i32()?;
        if val_len < 0 {
            return Err(invalid("negative ext value length"));
        }
        let val = String::from_utf8_lossy(r.take(val_len as usize)?).into_owned();
        map.insert(key, val);
    }
    Ok(map)
}

/// Java: RocketMQSerializable#rocketMQProtocolDecode(byte[]) → RemotingCommand
///
/// `bytes` 是帧内 header 段（markProtocolType 之后、body 之前的 headerLen
/// 字节），只解出命令头；body 由 `decode_frame` / `read_frame` 从帧尾补挂
/// （Java 同义：`RemotingCommand#decode` 在 headerDecode 之后才读 body）。
pub fn decode(bytes: &[u8]) -> io::Result<RemotingCommand> {
    let mut r = Reader::new(bytes);
    // int code(~32767) —— Java: getShort() 窄化后存 int（符号扩展）
    let code = r.i16()? as i32;
    // LanguageCode language
    let language = LanguageCode::from_byte(r.byte()?);
    // int version(~32767)
    let version = r.i16()?;
    // int opaque
    let opaque = r.i32()? as i64;
    // int flag
    let flag = r.i32()?;
    // String remark —— Java: remarkLength > 0 才读，0/负数均保持 null
    let remark_len = r.i32()?;
    let remark = if remark_len > 0 {
        let b = r.take(remark_len as usize)?;
        Some(String::from_utf8_lossy(b).into_owned())
    } else {
        None
    };
    // HashMap<String, String> extFields —— Java: extFieldsLength > 0 才读
    let ext_len = r.i32()?;
    let ext_fields = if ext_len > 0 {
        let block = r.take(ext_len as usize)?;
        map_deserialize(block)?
    } else {
        HashMap::new() // Java 保持 null，Rust 结构用空 map 等价表达
    };
    Ok(RemotingCommand {
        code,
        language,
        version,
        opaque,
        flag,
        remark,
        ext_fields,
        body: None,
        // Java: headerDecode(ROCKETMQ) 后 setSerializeTypeCurrentRPC(ROCKETMQ)。
        // 本函数只解析 ROCKETMQ 二进制头；JSON 头走 json_header_decode，
        // 两处分别按帧类型回填（Java 同）。
        serialize_type_current_rpc: SerializeType::RocketMq,
    })
}

// ---------------------------------------------------------------------------
// JSON header 解码 —— Java: RemotingSerializable#decode(RemotingCommand)
// ---------------------------------------------------------------------------

/// Java: fastjson `RemotingSerializable.decode(bytes, RemotingCommand.class)`
/// 的 std-only 手写极简实现。
///
/// Java 侧 fastjson 按字段名装填：code(int) / language(LanguageCode 枚举名)
/// / version(int) / opaque(int) / flag(int) / remark(String) /
/// extFields(Map<String,String>) / serializeTypeCurrentRPC(枚举名，
/// 装填后被 headerDecode 按帧类型覆盖，此处忽略）。
/// 缺字段保持默认值（int=0、引用=null；但 language 缺键时保持字段初值 JAVA，
/// 真机实证；仅显式 null 才置 null，见下）。
///
/// 手写解析只覆盖 JSON 文法子集：对象 + 字符串/整数键值 +
/// 字符串键值映射。字符串支持 fastjson 转义（\" \\ \/ \b \f \n \r \t
/// \uXXXX）；不允许嵌套对象/数组/浮点/布尔 —— RemotingCommand 的头
/// 字段不出现这些类型。
fn json_header_decode(bytes: &[u8]) -> io::Result<RemotingCommand> {
    let mut p = JsonParser { buf: bytes, pos: 0 };
    let mut cmd = RemotingCommand {
        code: 0,
        // Java: 缺省 language 键保持字段初值 JAVA（fastjson 只装填出现的键；
        // 真机实证 NOLANG.language=JAVA。仅显式 "language":null 才置 null，
        // 此处按无效帧拒绝——Java 置 null 后续 ROCKETMQ 编码 NPE，同样形不成有效帧；
        // 且 Java 写出侧从不产生 null language（null 字段被 fastjson 省略），无互操作影响）。
        language: LanguageCode::Java,
        version: 0,
        opaque: 0,
        flag: 0,
        remark: None,
        ext_fields: HashMap::new(),
        body: None,
        // Java: headerDecode(JSON) 后 setSerializeTypeCurrentRPC(JSON)。
        serialize_type_current_rpc: SerializeType::Json,
    };
    let mut language_name: Option<String> = None;

    p.ws();
    p.expect_byte(b'{')?;
    p.ws();
    if p.peek() == Some(b'}') {
        p.pos += 1;
    } else {
        loop {
            p.ws();
            let key = p.parse_string()?;
            p.ws();
            p.expect_byte(b':')?;
            p.ws();
            match key.as_str() {
                "code" => cmd.code = p.parse_int()? as i32,
                "version" => cmd.version = p.parse_int()? as i16,
                "opaque" => cmd.opaque = p.parse_int()?,
                "flag" => cmd.flag = p.parse_int()? as i32,
                "remark" => cmd.remark = Some(p.parse_string()?),
                "language" => language_name = Some(p.parse_string()?),
                "extFields" => cmd.ext_fields = p.parse_string_map()?,
                // Java: RemotingSerializable.decode 会装填 serializeTypeCurrentRPC，
                // 但 headerDecode 随后按帧类型覆盖（setSerializeTypeCurrentRPC(type)）——
                // 此处同样忽略，以帧 mark 的类型为准（见 decode_stripped）。
                "serializeTypeCurrentRPC" => p.skip_value()?,
                // fastjson 忽略未知字段；body 字段在头里不出现（帧尾另挂）
                _ => p.skip_value()?,
            }
            p.ws();
            match p.next_byte()? {
                b',' => continue,
                b'}' => break,
                _ => return Err(invalid("json header: expected ',' or '}'")),
            }
        }
    }
    p.ws();
    if p.remaining() > 0 {
        return Err(invalid("json header: trailing bytes"));
    }
    if let Some(name) = language_name {
        // Java: fastjson 按枚举名解析，未知名抛 JSONException → closeChannel
        cmd.language = LanguageCode::from_name(&name)
            .ok_or_else(|| invalid("json header: unknown language code"))?;
    }
    Ok(cmd)
}

/// JSON 文法子集解析器（见 `json_header_decode`）
struct JsonParser<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }
    fn peek(&self) -> Option<u8> {
        self.buf.get(self.pos).copied()
    }
    fn next_byte(&mut self) -> io::Result<u8> {
        match self.peek() {
            Some(b) => {
                self.pos += 1;
                Ok(b)
            }
            None => Err(eof()),
        }
    }
    fn ws(&mut self) {
        while matches!(self.peek(), Some(b' ') | Some(b'\t') | Some(b'\n') | Some(b'\r')) {
            self.pos += 1;
        }
    }
    fn expect_byte(&mut self, b: u8) -> io::Result<()> {
        if self.next_byte()? == b {
            Ok(())
        } else {
            Err(invalid("json header: unexpected token"))
        }
    }
    /// JSON 字符串（含 fastjson 转义）→ UTF-8 String
    fn parse_string(&mut self) -> io::Result<String> {
        self.expect_byte(b'"')?;
        let mut out = Vec::new();
        loop {
            let b = self.next_byte()?;
            match b {
                b'"' => break,
                b'\\' => {
                    let e = self.next_byte()?;
                    match e {
                        b'"' => out.push(b'"'),
                        b'\\' => out.push(b'\\'),
                        b'/' => out.push(b'/'),
                        b'b' => out.push(0x08),
                        b'f' => out.push(0x0C),
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'u' => {
                            let mut cp = 0u32;
                            for _ in 0..4 {
                                let h = self.next_byte()?;
                                cp = cp * 16
                                    + (h as char)
                                        .to_digit(16)
                                        .ok_or_else(|| invalid("json header: bad \\u escape"))?;
                            }
                            // 代理对合成（fastjson 语义）
                            if (0xD800..0xDC00).contains(&cp) {
                                self.expect_byte(b'\\')?;
                                self.expect_byte(b'u')?;
                                let mut lo = 0u32;
                                for _ in 0..4 {
                                    let h = self.next_byte()?;
                                    lo = lo * 16
                                        + (h as char)
                                            .to_digit(16)
                                            .ok_or_else(|| invalid("json header: bad \\u escape"))?;
                                }
                                let c = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                                out.extend_from_slice(
                                    char::from_u32(c)
                                        .ok_or_else(|| invalid("json header: bad surrogate pair"))?
                                        .to_string()
                                        .as_bytes(),
                                );
                            } else {
                                out.extend_from_slice(
                                    char::from_u32(cp)
                                        .ok_or_else(|| invalid("json header: bad codepoint"))?
                                        .to_string()
                                        .as_bytes(),
                                );
                            }
                        }
                        _ => return Err(invalid("json header: bad escape")),
                    }
                }
                // 非转义 UTF-8 原样透传（JSON 允许任何多字节序列）
                _ => {
                    self.pos -= 1;
                    let start = self.pos;
                    while let Some(c) = self.peek() {
                        if c == b'"' || c == b'\\' {
                            break;
                        }
                        self.pos += 1;
                    }
                    out.extend_from_slice(&self.buf[start..self.pos]);
                }
            }
        }
        String::from_utf8(out).map_err(|_| invalid("json header: invalid UTF-8"))
    }
    /// JSON 整数（负号可选）→ i64
    fn parse_int(&mut self) -> io::Result<i64> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        while matches!(self.peek(), Some(c) if c.is_ascii_digit()) {
            self.pos += 1;
        }
        let s = std::str::from_utf8(&self.buf[start..self.pos])
            .map_err(|_| invalid("json header: bad int"))?;
        s.parse::<i64>()
            .map_err(|_| invalid("json header: bad int"))
    }
    /// JSON Map<String,String>（RemotingCommand.extFields 类型）
    fn parse_string_map(&mut self) -> io::Result<HashMap<String, String>> {
        let mut map = HashMap::new();
        self.expect_byte(b'{')?;
        self.ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(map);
        }
        loop {
            self.ws();
            let k = self.parse_string()?;
            self.ws();
            self.expect_byte(b':')?;
            self.ws();
            let v = self.parse_string()?;
            map.insert(k, v);
            self.ws();
            match self.next_byte()? {
                b',' => continue,
                b'}' => break,
                _ => return Err(invalid("json header: expected ',' or '}' in map")),
            }
        }
        Ok(map)
    }
    /// 跳过未知字段的值（fastjson 忽略未知字段；RemotingCommand 头不含
    /// 嵌套结构，此处仅覆盖 null / 字符串 / 数字 / 布尔）
    fn skip_value(&mut self) -> io::Result<()> {
        self.ws();
        match self.peek() {
            Some(b'"') => {
                self.parse_string()?;
            }
            Some(b'n') => {
                self.expect_literal(b"null")?;
            }
            Some(b't') => {
                self.expect_literal(b"true")?;
            }
            Some(b'f') => {
                self.expect_literal(b"false")?;
            }
            Some(b'{') => return Err(invalid("json header: nested object not supported")),
            Some(b'[') => return Err(invalid("json header: array not supported")),
            Some(c) if c == b'-' || c.is_ascii_digit() => {
                self.parse_int()?;
            }
            _ => return Err(invalid("json header: bad value")),
        }
        Ok(())
    }
    fn expect_literal(&mut self, lit: &[u8]) -> io::Result<()> {
        if self.buf.len() - self.pos < lit.len() || &self.buf[self.pos..self.pos + lit.len()] != lit {
            return Err(invalid("json header: bad literal"));
        }
        self.pos += lit.len();
        Ok(())
    }
}

/// Java: RemotingCommand#decode(ByteBuffer) —— 输入是 netty
/// `LengthFieldBasedFrameDecoder` 剥去 4 字节总长后的帧体
/// `[markProtocolType(4B)][header][body]`。
fn decode_stripped(buf: &[u8]) -> io::Result<RemotingCommand> {
    if buf.len() < 4 {
        return Err(eof());
    }
    let ori_header_len = i32::from_be_bytes(buf[0..4].try_into().unwrap());
    // Java: getHeaderLength(int) → length & 0xFFFFFF
    let header_len = (ori_header_len & 0x00FF_FFFF) as usize;
    // Java: getProtocolType(int) → SerializeType.valueOf((byte)((source >> 24) & 0xFF))
    let serialize_type = ((ori_header_len >> 24) & 0xFF) as u8;
    match SerializeType::from_code(serialize_type) {
        // Java 此处走 RemotingSerializable#decode（fastjson 反序列化）
        Some(SerializeType::Json) => {
            if buf.len() < 4 + header_len {
                return Err(eof());
            }
            let mut cmd = json_header_decode(&buf[4..4 + header_len])?;
            // Java: bodyLength = length - 4 - headerLength; > 0 才有 body
            let body_len = buf.len() - 4 - header_len;
            cmd.body = if body_len > 0 {
                Some(buf[4 + header_len..].to_vec())
            } else {
                None
            };
            Ok(cmd)
        }
        Some(SerializeType::RocketMq) => {
            if buf.len() < 4 + header_len {
                return Err(eof());
            }
            let mut cmd = decode(&buf[4..4 + header_len])?;
            // Java: bodyLength = length - 4 - headerLength; > 0 才有 body
            let body_len = buf.len() - 4 - header_len;
            cmd.body = if body_len > 0 {
                Some(buf[4 + header_len..].to_vec())
            } else {
                None
            };
            Ok(cmd)
        }
        // Java: headerDecode default → null → 连接关闭
        None => Err(invalid("unknown serialize type")),
    }
}

/// 解完整帧（Java: NettyDecoder + RemotingCommand#decode）。
///
/// `frame` = `[int32 总长][帧体]`，总长 = 帧体字节数（不含本字段自身），
/// 整帧 = 总长 + 4。
pub fn decode_frame(frame: &[u8]) -> io::Result<RemotingCommand> {
    if frame.len() < 4 {
        return Err(eof());
    }
    let length = i32::from_be_bytes(frame[0..4].try_into().unwrap());
    if length < 0 {
        return Err(invalid("bad frame length"));
    }
    let total = 4 + length as usize;
    if frame.len() < total {
        return Err(eof());
    }
    decode_stripped(&frame[4..total])
}

// ---------------------------------------------------------------------------
// 网络收发的分帧辅助 —— Java: NettyEncoder + LengthFieldBasedFrameDecoder
// ---------------------------------------------------------------------------

/// 从流中读一个完整帧（Java: NettyDecoder 语义 —— 先读 int32 总长，
/// 再读总长指定的帧体字节数）。
pub fn read_frame<R: Read>(stream: &mut R) -> io::Result<RemotingCommand> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let length = i32::from_be_bytes(len_buf);
    if length < 4 {
        // 帧体至少要容纳 markProtocolType 的 4 字节区。
        // 时机差异：Java LengthFieldBasedFrameDecoder(FRAME_MAX_LENGTH, 0, 4,
        // 0, 4) 不在分帧层拒 length<4 的帧，而是照常上抛、由
        // RemotingCommand#decode 的 getInt/getShort underflow 抛异常 →
        // closeChannel —— 可观测结果与此处一致（帧被拒、连接不可用），
        // 仅报错机制与时机不同。
        return Err(invalid("bad frame length"));
    }
    if length as usize + 4 > FRAME_MAX_LENGTH {
        // Java: TooLongFrameException → 连接关闭
        return Err(invalid("frame too long"));
    }
    let mut stripped = vec![0u8; length as usize];
    stream.read_exact(&mut stripped)?;
    decode_stripped(&stripped)
}

/// 把完整帧写出到流（Java: NettyEncoder 直接写出 RemotingCommand#encode 的 ByteBuffer）。
pub fn write_frame<W: Write>(stream: &mut W, cmd: &RemotingCommand) -> io::Result<()> {
    stream.write_all(&encode_frame(cmd))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remoting::command::RequestCode;
    use std::io::Cursor;

    /// 黄金帧 —— 手工按 Java 4.9.2 布局逐字节推演（非 roundtrip）：
    ///
    /// 固定命令: code=10 / language=JAVA / version=200 / opaque=0x01020304 /
    /// flag=8 / remark="ok" / extFields={"queueId"="0","topic"="T"} /
    /// body=[DE AD BE EF]
    ///
    /// header 段推演（rocketMQProtocolEncode，49 字节）：
    /// ```text
    /// 000A              code=10        (int16)
    /// 00                language=JAVA  (byte)
    /// 00C8              version=200    (int16)
    /// 01020304          opaque         (int32)
    /// 00000008          flag           (int32)
    /// 00000002 6F6B     remarkLen=2 + "ok"
    /// 0000001A          extLen=26
    ///   0007 "queueId" 00000001 "0"    ← 2+7+4+1 = 14 字节
    ///   0005 "topic"   00000001 "T"    ← 2+5+4+1 = 12 字节（ext 块合计 26）
    ///   （key 按 byte 序排序: "queueId"(0x71..) < "topic"(0x74..)）
    /// ```
    /// 帧推演: 总长 = 4 + 49 + 4 = 57(0x39);
    /// markProtocolType(49, ROCKETMQ) = 01 00 00 31。
    #[test]
    fn golden_frame_bytes() {
        let mut ext = HashMap::new();
        ext.insert("queueId".to_string(), "0".to_string());
        ext.insert("topic".to_string(), "T".to_string());
        let cmd = RemotingCommand {
            code: 10,
            language: LanguageCode::Java,
            version: 200,
            opaque: 0x0102_0304,
            flag: 8,
            remark: Some("ok".to_string()),
            ext_fields: ext,
            body: Some(vec![0xDE, 0xAD, 0xBE, 0xEF]),
            // 本用例覆盖 ROCKETMQ 二进制分支（黄金字节只属于该分支）
            serialize_type_current_rpc: SerializeType::RocketMq,
        };

        // header 段逐字节断言
        assert_eq!(
            encode(&cmd),
            vec![
                0x00, 0x0A, // code = 10
                0x00, // language = JAVA
                0x00, 0xC8, // version = 200
                0x01, 0x02, 0x03, 0x04, // opaque
                0x00, 0x00, 0x00, 0x08, // flag
                0x00, 0x00, 0x00, 0x02, 0x6F, 0x6B, // remarkLen=2 + "ok"
                0x00, 0x00, 0x00, 0x1A, // extLen = 26
                0x00, 0x07, 0x71, 0x75, 0x65, 0x75, 0x65, 0x49, 0x64, // keyLen=7 + "queueId"
                0x00, 0x00, 0x00, 0x01, 0x30, // valLen=1 + "0"
                0x00, 0x05, 0x74, 0x6F, 0x70, 0x69, 0x63, // keyLen=5 + "topic"
                0x00, 0x00, 0x00, 0x01, 0x54, // valLen=1 + "T"
            ]
        );

        // 完整帧逐字节断言（61 字节 = 4 + 57）
        assert_eq!(
            encode_frame(&cmd),
            vec![
                0x00, 0x00, 0x00, 0x39, // int32 总长 = 57
                0x01, 0x00, 0x00, 0x31, // markProtocolType: serializeType=1, headerLen=49
                0x00, 0x0A, // code
                0x00, // language
                0x00, 0xC8, // version
                0x01, 0x02, 0x03, 0x04, // opaque
                0x00, 0x00, 0x00, 0x08, // flag
                0x00, 0x00, 0x00, 0x02, 0x6F, 0x6B, // remark
                0x00, 0x00, 0x00, 0x1A, // extLen
                0x00, 0x07, 0x71, 0x75, 0x65, 0x75, 0x65, 0x49, 0x64, 0x00, 0x00, 0x00, 0x01,
                0x30, // queueId = "0"
                0x00, 0x05, 0x74, 0x6F, 0x70, 0x69, 0x63, 0x00, 0x00, 0x00, 0x01, 0x54, // topic = "T"
                0xDE, 0xAD, 0xBE, 0xEF, // body
            ]
        );

        // 黄金字节回读 —— 与逐字节推演互为印证
        let golden = encode_frame(&cmd);
        let decoded = decode_frame(&golden).unwrap();
        assert_eq!(decoded.code, 10);
        assert_eq!(decoded.language, LanguageCode::Java);
        assert_eq!(decoded.version, 200);
        assert_eq!(decoded.opaque, 0x0102_0304);
        assert_eq!(decoded.flag, 8);
        assert!(!decoded.is_response());
        assert_eq!(decoded.remark.as_deref(), Some("ok"));
        assert_eq!(decoded.get_ext_field("queueId"), Some("0"));
        assert_eq!(decoded.get_ext_field("topic"), Some("T"));
        assert_eq!(decoded.body.as_deref(), Some(&[0xDE, 0xAD, 0xBE, 0xEF][..]));
    }

    /// 全空命令的黄金帧：code=0 / version=0 / opaque=0 / flag=0 /
    /// remark=null / extFields 空 / body 空。
    ///
    /// header 21 字节（2+1+2+4+4+4+4）全零；markProtocolType(21) = 01 00 00 15；
    /// 总长 = 4 + 21 + 0 = 25(0x19)；整帧 29 字节。
    #[test]
    fn golden_minimal_frame() {
        let cmd = RemotingCommand {
            code: 0,
            language: LanguageCode::Java,
            version: 0,
            opaque: 0,
            flag: 0,
            remark: None,
            ext_fields: HashMap::new(),
            body: None,
            // 本用例覆盖 ROCKETMQ 二进制分支（黄金字节只属于该分支）
            serialize_type_current_rpc: SerializeType::RocketMq,
        };
        assert_eq!(
            encode_frame(&cmd),
            vec![
                0x00, 0x00, 0x00, 0x19, // int32 总长 = 25
                0x01, 0x00, 0x00, 0x15, // markProtocolType: serializeType=1, headerLen=21
                0x00, 0x00, // code = 0
                0x00, // language = JAVA
                0x00, 0x00, // version = 0
                0x00, 0x00, 0x00, 0x00, // opaque = 0
                0x00, 0x00, 0x00, 0x00, // flag = 0
                0x00, 0x00, 0x00, 0x00, // remarkLen = 0 (null)
                0x00, 0x00, 0x00, 0x00, // extLen = 0 (空)
            ]
        );
        let decoded = decode_frame(&encode_frame(&cmd)).unwrap();
        assert_eq!(decoded.code, 0);
        assert!(decoded.remark.is_none());
        assert!(decoded.body.is_none());
        assert!(decoded.ext_fields.is_empty());
    }

    /// serializeType=0(JSON) 头可解 —— Java 默认服务端 serializeType 即 JSON，
    /// 此分支走 `RemotingSerializable#decode`（fastjson）。std-only 版以
    /// `json_header_decode` 手写解析同名字段：code/language/version/opaque/
    /// flag/remark/extFields。
    #[test]
    fn json_serialize_type_decodes() {
        // 手工构造 Java fastjson 风格的 JSON 头（字段名与 RemotingCommand 对齐）
        let json = br#"{"code":34,"language":"JAVA","version":0,"opaque":7,"flag":0,"remark":"hi","extFields":{"a":"1","b":"2"}}"#;
        // 组帧：int32 总长 + markProtocolType(headerLen, JSON) + header + body
        let body: &[u8] = &[0xAA, 0xBB];
        let length = 4 + json.len() + body.len();
        let mut frame = Vec::new();
        put_i32(&mut frame, length as i32);
        frame.extend_from_slice(&mark_protocol_type(json.len(), SerializeType::Json));
        frame.extend_from_slice(json);
        frame.extend_from_slice(body);

        let cmd = decode_frame(&frame).expect("JSON 头必须可解（Java 默认 serializeType）");
        assert_eq!(cmd.code, 34);
        assert_eq!(cmd.language, LanguageCode::Java);
        assert_eq!(
            cmd.serialize_type_current_rpc,
            SerializeType::Json,
            "JSON 帧须回填 serializeTypeCurrentRPC（Java headerDecode）"
        );
        assert_eq!(cmd.opaque, 7);
        assert_eq!(cmd.flag, 0);
        assert_eq!(cmd.remark.as_deref(), Some("hi"));
        assert_eq!(cmd.get_ext_field("a"), Some("1"));
        assert_eq!(cmd.get_ext_field("b"), Some("2"));
        assert_eq!(cmd.body.as_deref(), Some(&[0xAA, 0xBB][..]));

        // 非默认语言：GO=9 按枚举名解析
        let json_go = br#"{"code":10,"language":"GO","opaque":1}"#;
        let mut f2 = Vec::new();
        put_i32(&mut f2, (4 + json_go.len()) as i32);
        f2.extend_from_slice(&mark_protocol_type(json_go.len(), SerializeType::Json));
        f2.extend_from_slice(json_go);
        let cmd2 = decode_frame(&f2).unwrap();
        assert_eq!(cmd2.language, LanguageCode::Go);
        // Java: fastjson 对未知名抛 JSONException → decode null → closeChannel
        let json_bad = br#"{"code":10,"language":"NO_SUCH_LANG"}"#;
        let mut f3 = Vec::new();
        put_i32(&mut f3, (4 + json_bad.len()) as i32);
        f3.extend_from_slice(&mark_protocol_type(json_bad.len(), SerializeType::Json));
        f3.extend_from_slice(json_bad);
        assert_eq!(
            decode_frame(&f3).unwrap_err().kind(),
            io::ErrorKind::InvalidData,
            "未知名 language 须对齐 fastjson JSONException → InvalidData"
        );
    }

    /// JSON 头缺字段 → fastjson 装填默认值（int=0、引用=null）
    #[test]
    fn json_header_missing_fields_default() {
        let json = br#"{"code":10}"#;
        let mut frame = Vec::new();
        put_i32(&mut frame, (4 + json.len()) as i32);
        frame.extend_from_slice(&mark_protocol_type(json.len(), SerializeType::Json));
        frame.extend_from_slice(json);
        let cmd = decode_frame(&frame).unwrap();
        assert_eq!(cmd.code, 10);
        assert_eq!(cmd.opaque, 0);
        assert_eq!(cmd.flag, 0);
        assert_eq!(
            cmd.serialize_type_current_rpc,
            SerializeType::Json,
            "缺字段亦须按帧类型回填（Java headerDecode 无条件 set）"
        );
        assert!(cmd.remark.is_none());
        assert!(cmd.ext_fields.is_empty());
        assert!(cmd.body.is_none());
    }

    /// JSON 字符串转义（fastjson 语义：\" \\ \n \uXXXX 等）
    #[test]
    fn json_header_string_escapes() {        // remark 内嵌 \" \\ \n 与 中（即 "中"）四种转义形式
        let json = "{\"code\":0,\"remark\":\"a\\\"b\\\\c\\nd\\u4E2D\",\"extFields\":{\"k\":\"v\\tw\"}}"
            .to_string()
            .into_bytes();
        let mut frame = Vec::new();
        put_i32(&mut frame, (4 + json.len()) as i32);
        frame.extend_from_slice(&mark_protocol_type(json.len(), SerializeType::Json));
        frame.extend_from_slice(&json);
        let cmd = decode_frame(&frame).unwrap();
        assert_eq!(cmd.remark.as_deref(), Some("a\"b\\c\nd中"));
        assert_eq!(cmd.get_ext_field("k"), Some("v\tw"));
    }

    /// `json_header_encode` 黄金字节 —— 逐字节对齐 fastjson
    /// `JSON.toJSONString(cmd, false)` 的真机输出（见 FULL 探针）：
    /// 字母键序 + null 省略 + serializeTypeCurrentRPC 恒在。
    #[test]
    fn json_header_golden_bytes() {
        let mut ext = HashMap::new();
        ext.insert("queueId".to_string(), "0".to_string());
        ext.insert("topic".to_string(), "T".to_string());
        let cmd = RemotingCommand {
            code: 10,
            language: LanguageCode::Java,
            version: 200,
            opaque: 1,
            flag: 0,
            remark: Some("ok".to_string()),
            ext_fields: ext,
            body: None,
            serialize_type_current_rpc: SerializeType::Json,
        };
        assert_eq!(
            String::from_utf8(json_header_encode(&cmd)).unwrap(),
            r#"{"code":10,"extFields":{"queueId":"0","topic":"T"},"flag":0,"language":"JAVA","opaque":1,"remark":"ok","serializeTypeCurrentRPC":"JSON","version":200}"#,
        );
    }

    /// `json_header_encode` 转义黄金字节 —— 对齐 fastjson 真机输出
    ///（见 ESC/ESC2 探针）：`\"` `\\` 短形式 `\b \t \n \f \r`、
    /// 其余控制符 `\u00xx` 小写、`/ ` 与非 ASCII 原字节。
    #[test]
    fn json_header_escape_golden_bytes() {
        let cmd = RemotingCommand {
            code: 10,
            language: LanguageCode::Java,
            version: 0,
            opaque: 7,
            flag: 0,
            remark: Some("a\"b\\c/d\u{1}\u{2}eéf".to_string()),
            ext_fields: HashMap::new(),
            body: None,
            serialize_type_current_rpc: SerializeType::Json,
        };
        let mut ext = HashMap::new();
        ext.insert("k".to_string(), "v\u{1}w".to_string());
        let cmd = RemotingCommand { ext_fields: ext, ..cmd };
        assert_eq!(
            String::from_utf8(json_header_encode(&cmd)).unwrap(),
            "{\"code\":10,\"extFields\":{\"k\":\"v\\u0001w\"},\"flag\":0,\"language\":\"JAVA\",\"opaque\":7,\"remark\":\"a\\\"b\\\\c/d\\u0001\\u0002eéf\",\"serializeTypeCurrentRPC\":\"JSON\",\"version\":0}",
        );

        // 短形式全覆盖 + 0x7F → \u007f（见 ESC2 探针）
        let cmd2 = RemotingCommand {
            code: 10,
            language: LanguageCode::Java,
            version: 0,
            opaque: 9,
            flag: 0,
            remark: Some("\u{8}\u{c}\n\r\t\u{7f}\u{1f}".to_string()),
            ext_fields: HashMap::new(),
            body: None,
            serialize_type_current_rpc: SerializeType::Json,
        };
        assert_eq!(
            String::from_utf8(json_header_encode(&cmd2)).unwrap(),
            "{\"code\":10,\"flag\":0,\"language\":\"JAVA\",\"opaque\":9,\"remark\":\"\\b\\f\\n\\r\\t\\u007f\\u001f\",\"serializeTypeCurrentRPC\":\"JSON\",\"version\":0}",
        );
    }

    /// JSON 分支空值策略（fastjson 实证 BARE/EMPTY 探针）：
    /// remark=None 与 extFields 空 → 键省略；显式空串 remark → `"remark":""`
    ///（二进制分支空串落 null，此处不同，两边皆对齐 Java 各自的分支出）。
    #[test]
    fn json_header_null_and_empty_fields() {
        let bare = RemotingCommand {
            code: 103,
            language: LanguageCode::Java,
            version: 0,
            opaque: 0,
            flag: 0,
            remark: None,
            ext_fields: HashMap::new(),
            body: None,
            serialize_type_current_rpc: SerializeType::Json,
        };
        assert_eq!(
            String::from_utf8(json_header_encode(&bare)).unwrap(),
            r#"{"code":103,"flag":0,"language":"JAVA","opaque":0,"serializeTypeCurrentRPC":"JSON","version":0}"#,
        );

        let empty_remark = RemotingCommand {
            remark: Some(String::new()),
            ..bare
        };
        let json = String::from_utf8(json_header_encode(&empty_remark)).unwrap();
        assert!(
            json.contains(r#""remark":"""#),
            "JSON 分支空串 remark 须原样写出（fastjson 实证），得: {}",
            json
        );
        let back = decode_frame(&encode_frame(&empty_remark)).unwrap();
        assert_eq!(back.remark.as_deref(), Some(""));
    }

    /// JSON 头写出 → 完整帧 → 解回：mark 首字节 0、头为 JSON 文本、
    /// 类型按帧回填 Json、body 挂帧尾（Java `RemotingCommand#decode`
    /// bodyLength = length - 4 - headerLength 语义）。
    #[test]
    fn json_frame_roundtrip_stamps_type() {
        let mut cmd = RemotingCommand::create_request(RequestCode::SendMessage);
        assert_eq!(
            cmd.serialize_type_current_rpc,
            SerializeType::Json,
            "默认配置下构造即 JSON（Java serializeTypeConfigInThisServer 默认）"
        );
        cmd.set_ext_field("topic", "TopicTest");
        cmd.body = Some(b"hello".to_vec());
        let frame = encode_frame(&cmd);
        assert_eq!(frame[4], 0, "JSON 帧 mark 首字节须为 0");
        assert_eq!(
            &frame[8..9],
            b"{",
            "JSON 帧头须为 fastjson 文本（非二进制）"
        );
        let decoded = decode_frame(&frame).unwrap();
        assert_eq!(decoded.serialize_type_current_rpc, SerializeType::Json);
        assert_eq!(decoded.code, RequestCode::SendMessage as i32);
        assert_eq!(decoded.opaque, cmd.opaque);
        assert_eq!(decoded.get_ext_field("topic"), Some("TopicTest"));
        assert_eq!(decoded.body.as_deref(), Some(&b"hello"[..]));
    }

    /// Java 发来的 JSON 头自带 `serializeTypeCurrentRPC` 键（恒在）——
    /// 解码须容忍，且以帧 mark 类型为准（Java headerDecode 覆盖语义）。
    #[test]
    fn json_decode_ignores_serialize_type_field() {
        // Java 侧 ROCKETMQ 枚举名出现在 JSON 头里，但帧 mark 声明 JSON
        let json = br#"{"code":10,"language":"JAVA","opaque":3,"serializeTypeCurrentRPC":"ROCKETMQ"}"#;
        let mut frame = Vec::new();
        put_i32(&mut frame, (4 + json.len()) as i32);
        frame.extend_from_slice(&mark_protocol_type(json.len(), SerializeType::Json));
        frame.extend_from_slice(json);
        let cmd = decode_frame(&frame).unwrap();
        assert_eq!(cmd.opaque, 3);
        assert_eq!(
            cmd.serialize_type_current_rpc,
            SerializeType::Json,
            "帧 mark 类型优先于头内自带值（Java headerDecode 覆盖）"
        );
    }

    /// 未知 serializeType（Java: SerializeType.valueOf → null → headerDecode
    /// default → decode 返回 null → 连接关闭）。
    #[test]
    fn unknown_serialize_type_rejected() {
        let cmd = RemotingCommand::create_request(RequestCode::HeartBeat);
        let mut frame = encode_frame(&cmd);
        frame[4] = 2;
        let err = decode_frame(&frame).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn encode_decode_roundtrip() {
        let mut cmd = RemotingCommand::create_request(RequestCode::SendMessage);
        // 本用例覆盖 ROCKETMQ 二进制分支（默认 serializeType=JSON，走 JSON 分支见下）
        cmd.serialize_type_current_rpc = SerializeType::RocketMq;
        cmd.set_ext_field("topic", "TopicTest");
        cmd.set_ext_field("queueId", "0");
        cmd.remark = Some("demo".to_string());
        cmd.body = Some(b"hello".to_vec());

        let frame = encode_frame(&cmd);
        // Java: int32 总长 = 帧内除本字段外的全部字节数，整帧 = 总长 + 4
        assert_eq!(
            i32::from_be_bytes(frame[0..4].try_into().unwrap()) as usize + 4,
            frame.len(),
            "整帧字节数必须等于 int32 总长 + 4"
        );
        // markProtocolType: serializeType=1(ROCKETMQ)，headerLen 占低 24 位
        assert_eq!(frame[4], 1, "serializeType 必须为 ROCKETMQ(1)");
        let header_len =
            u32::from_be_bytes([0, frame[5], frame[6], frame[7]]) as usize;
        assert_eq!(header_len, encode(&cmd).len(), "markProtocolType 低 24 位 = headerLen");
        assert_eq!(
            8 + header_len + cmd.body.as_ref().unwrap().len(),
            frame.len()
        );

        let decoded = decode_frame(&frame).unwrap();
        assert_eq!(decoded.code, RequestCode::SendMessage as i32);
        assert!(!decoded.is_response());
        assert_eq!(
            decoded.serialize_type_current_rpc,
            SerializeType::RocketMq,
            "ROCKETMQ 帧须回填 serializeTypeCurrentRPC（Java headerDecode）"
        );
        assert_eq!(decoded.opaque, cmd.opaque);
        assert_eq!(decoded.remark.as_deref(), Some("demo"));
        assert_eq!(decoded.get_ext_field("topic"), Some("TopicTest"));
        assert_eq!(decoded.get_ext_field("queueId"), Some("0"));
        assert_eq!(decoded.body.as_deref(), Some(&b"hello"[..]));
    }

    #[test]
    fn response_roundtrip() {
        let cmd = RemotingCommand::create_response(
            crate::remoting::command::ResponseCode::Success,
            42,
        );
        let decoded = decode(&encode(&cmd)).unwrap();
        assert!(decoded.is_response());
        assert_eq!(decoded.opaque, 42);
        assert_eq!(decoded.code, 0);
    }

    /// write_frame / read_frame 走流式分帧（Java: NettyEncoder / NettyDecoder）。
    ///
    /// create_request 默认 serializeType=JSON（Java 默认配置），本用例即覆盖
    /// JSON 头写出 → mark 首字节 0 → `json_header_decode` 的端到端路径。
    #[test]
    fn read_write_frame_stream_roundtrip() {
        let mut cmd = RemotingCommand::create_request(RequestCode::HeartBeat);
        cmd.set_ext_field("clientIP", "127.0.0.1");
        cmd.body = Some(vec![1, 2, 3]);
        let mut buf = Vec::new();
        write_frame(&mut buf, &cmd).unwrap();
        // 默认分支：mark 首字节 0=JSON（Java serializeTypeConfigInThisServer 默认）
        assert_eq!(buf[4], 0, "默认 serializeType 须为 JSON(0)");

        let decoded = read_frame(&mut Cursor::new(buf)).unwrap();
        assert_eq!(decoded.code, RequestCode::HeartBeat as i32);
        assert_eq!(
            decoded.serialize_type_current_rpc,
            SerializeType::Json,
            "JSON 帧须回填 serializeTypeCurrentRPC（Java headerDecode）"
        );
        assert_eq!(decoded.opaque, cmd.opaque);
        assert_eq!(decoded.get_ext_field("clientIP"), Some("127.0.0.1"));
        assert_eq!(decoded.body.as_deref(), Some(&[1u8, 2, 3][..]));
    }

    #[test]
    fn truncated_frame_rejected() {
        let cmd = RemotingCommand::create_request(RequestCode::HeartBeat);
        let frame = encode_frame(&cmd);
        assert!(decode_frame(&frame[..frame.len() - 3]).is_err());
        assert!(decode_frame(&frame[..3]).is_err(), "不足 4 字节头");
    }

    /// header 段截断 / extLen 声明超过实际剩余 → 截断错误。
    #[test]
    fn truncated_header_rejected() {
        // 21 字节最小 header 只给 10 字节 → 中途截断
        assert!(decode(&[0u8; 10]).is_err());
        // extLen=26 但块只剩 5 字节 → 截断
        let mut short = vec![
            0x00, 0x00, // code
            0x00, // language
            0x00, 0x00, // version
            0x00, 0x00, 0x00, 0x00, // opaque
            0x00, 0x00, 0x00, 0x00, // flag
            0x00, 0x00, 0x00, 0x00, // remarkLen = 0
            0x00, 0x00, 0x00, 0x1A, // extLen = 26
        ];
        short.extend_from_slice(&[0u8; 5]);
        assert!(decode(&short).is_err());
    }

    #[test]
    fn empty_body_and_null_remark_roundtrip() {
        let cmd = RemotingCommand::create_request(RequestCode::PullMessage);
        let decoded = decode(&encode(&cmd)).unwrap();
        assert!(decoded.body.is_none());
        assert!(decoded.remark.is_none());
    }

    /// Java: remark 空串与 null 同编码（length() > 0 才写正文）→ 解码回 None。
    /// —— 仅 ROCKETMQ 二进制分支；JSON 分支空串原样写出（fastjson 实证），见
    /// `json_header_null_and_empty_fields`。
    #[test]
    fn empty_remark_encodes_as_null() {
        let mut cmd = RemotingCommand::create_request(RequestCode::HeartBeat);
        cmd.serialize_type_current_rpc = SerializeType::RocketMq;
        cmd.remark = Some(String::new());
        let frame = encode_frame(&cmd);
        // remarkLen 位于: 总长(4) + mark(4) + code(2) + language(1) + version(2)
        //                + opaque(4) + flag(4) = 偏移 21 处的 int32
        let remark_len_off = 4 + 4 + 2 + 1 + 2 + 4 + 4;
        assert_eq!(&frame[remark_len_off..remark_len_off + 4], &[0, 0, 0, 0]);
        let decoded = decode_frame(&frame).unwrap();
        assert!(decoded.remark.is_none(), "空串 remark 须与 null 同编码");
    }

    /// C1 双协议补边（Java `RocketMQSerializable` / `RemotingSerializable` +
    /// `NettyDecoder`）：
    /// 1. 空 body（`Some(vec![])`）编码 bodyLen=0，解码回 `None`
    ///    （Java `bodyLength > 0` 才读体、否则留 null 同义）；
    /// 2. 长 body（64KB，多字节长度字段）roundtrip + int32 总长字段自洽；
    /// 3. serializeType 标志位：JSON=0 / ROCKETMQ=1，且解码回填对应分支；
    /// 4. 超长帧在分配 body 缓冲前拒绝（Java `TooLongFrameException` 同义）。
    #[test]
    fn c1_frame_edges_empty_long_body_mark_bits() {
        // 1. 空 body → None
        let mut empty = RemotingCommand::create_request(RequestCode::HeartBeat);
        empty.serialize_type_current_rpc = SerializeType::RocketMq;
        empty.body = Some(vec![]);
        let frame = encode_frame(&empty);
        let decoded = decode_frame(&frame).unwrap();
        assert!(
            decoded.body.is_none(),
            "空 body 须与 null 同编码（Java bodyLength=0→null）"
        );

        // 2. 长 body roundtrip
        let mut big = RemotingCommand::create_request(RequestCode::SendMessage);
        big.serialize_type_current_rpc = SerializeType::RocketMq;
        big.body = Some(vec![0xABu8; 65536]);
        let big_frame = encode_frame(&big);
        assert_eq!(
            i32::from_be_bytes(big_frame[0..4].try_into().unwrap()) as usize + 4,
            big_frame.len(),
            "长帧 int32 总长须自洽"
        );
        let big_decoded = decode_frame(&big_frame).unwrap();
        assert_eq!(
            big_decoded.body.as_deref(),
            Some(&vec![0xABu8; 65536][..]),
            "64KB body 须完整 roundtrip"
        );

        // 3. JSON 分支标志位 0 + 解码回填 Json
        let json_cmd = RemotingCommand::create_request(RequestCode::HeartBeat);
        assert_eq!(
            json_cmd.serialize_type_current_rpc,
            SerializeType::Json,
            "默认分支须为 JSON"
        );
        let json_frame = encode_frame(&json_cmd);
        assert_eq!(json_frame[4], 0, "JSON 分支 serializeType 标志须为 0");
        let json_decoded = decode_frame(&json_frame).unwrap();
        assert_eq!(
            json_decoded.serialize_type_current_rpc,
            SerializeType::Json,
            "JSON 帧须回填 serializeTypeCurrentRPC=Json"
        );

        // 4. 超长帧：length+4 > 16MB → 分配前拒绝
        let too_long = (FRAME_MAX_LENGTH as i32 - 4 + 1).to_be_bytes();
        let mut cur = Cursor::new(too_long.to_vec());
        let err = read_frame(&mut cur).unwrap_err();
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidData,
            "超长帧须 InvalidData 拒绝"
        );
    }
}
