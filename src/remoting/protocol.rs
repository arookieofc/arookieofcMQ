//! RocketMQSerializable —— 1:1 对齐
//! `org.apache.rocketmq.remoting.protocol.RocketMQSerializable`
//!
//! RocketMQ 私有二进制协议的编解码。帧布局（Java `RemotingCommand#encode`
//! → `NettyEncoder`，实际线上是 netty 长度帧 + 自定义序列化）：
//!
//! ```text
//! int32   总长（含自身 4 字节 —— netty LengthFieldBasedFrameDecoder 语义）
//! byte    serializeType（0=JSON，Rust 版仅定义值域，恒用自定义二进制 1）
//! int16   版本
//! int32   code（请求码/响应码）
//! byte    language
//! int32   opaque
//! int32   flag
//! string  remark（int32 长度 + 字节，长度 0 表示 null）
//! int32   extFields 数量 N，随后 N 个 (string key, string value)
//! bytes   body（总长 - 已消费字节数）
//! ```
//!
//! Java 版 extFields 在 JSON 序列化分支里是 JSON 对象；在自定义二进制分支
//! （`RocketMQSerializable#mapWrite`）中按上面的数量 + string 对编码，此处对齐后者。

use std::collections::HashMap;
use std::io::{self, Read, Write};

use super::command::{LanguageCode, RemotingCommand};

// ---------------------------------------------------------------------------
// 写出 —— Java: RocketMQSerializable#write / mapWrite
// ---------------------------------------------------------------------------

fn put_string(buf: &mut Vec<u8>, s: Option<&str>) {
    match s {
        None => buf.extend_from_slice(&0i32.to_be_bytes()),
        Some(s) => {
            let bytes = s.as_bytes();
            buf.extend_from_slice(&(bytes.len() as i32 + 1).to_be_bytes()); // Java: null 与 "" 用 +1 区分
            buf.extend_from_slice(bytes);
        }
    }
}

fn put_i16(buf: &mut Vec<u8>, v: i16) {
    buf.extend_from_slice(&v.to_be_bytes());
}

fn put_i32(buf: &mut Vec<u8>, v: i32) {
    buf.extend_from_slice(&v.to_be_bytes());
}

fn put_byte(buf: &mut Vec<u8>, v: u8) {
    buf.push(v);
}

/// Java: RocketMQSerializable.rocketMQProtocolEncode(RemotingCommand)
///
/// 编码不含外层 4 字节总长（对齐 Java：总长由 NettyEncoder 补），
/// `encode_frame` 才是完整帧。
pub fn encode(cmd: &RemotingCommand) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64 + cmd.body.as_ref().map_or(0, |b| b.len()));
    put_byte(&mut buf, 1); // serializeType: 自定义二进制（JSON 为 0）
    put_i16(&mut buf, cmd.version);
    put_i32(&mut buf, cmd.code);
    put_byte(&mut buf, cmd.language.to_byte());
    put_i32(&mut buf, cmd.opaque as i32);
    put_i32(&mut buf, cmd.flag);
    put_string(&mut buf, cmd.remark.as_deref());
    // extFields: 数量 + kv 对（Java: mapWrite）
    let mut keys: Vec<&String> = cmd.ext_fields.keys().collect();
    keys.sort(); // HashMap 无序 → 排序保证字节稳定（Java 用 TreeMap/JSON 对象序）
    put_i32(&mut buf, keys.len() as i32);
    for k in keys {
        let v = &cmd.ext_fields[k];
        put_string(&mut buf, Some(k));
        put_string(&mut buf, Some(v));
    }
    if let Some(body) = &cmd.body {
        buf.extend_from_slice(body);
    }
    buf
}

/// 完整帧：外层 4 字节总长 + payload（NettyEncoder 语义）。
pub fn encode_frame(cmd: &RemotingCommand) -> Vec<u8> {
    let payload = encode(cmd);
    let mut frame = Vec::with_capacity(4 + payload.len());
    put_i32(&mut frame, (4 + payload.len()) as i32);
    frame.extend_from_slice(&payload);
    frame
}

// ---------------------------------------------------------------------------
// 读取 —— Java: RocketMQSerializable#rocketMQProtocolDecode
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
    fn string(&mut self) -> io::Result<Option<String>> {
        let len_plus = self.i32()?;
        if len_plus == 0 {
            return Ok(None);
        }
        let len = (len_plus - 1) as usize;
        if self.remaining() < len {
            return Err(eof());
        }
        let s = String::from_utf8_lossy(&self.buf[self.pos..self.pos + len]).into_owned();
        self.pos += len;
        Ok(Some(s))
    }
}

fn eof() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "frame truncated")
}

/// Java: rocketMQProtocolDecode(byte[]) → RemotingCommand
///
/// `bytes` 应是不含外层总长的 payload（`decode_frame` 负责剥掉总长）。
pub fn decode(bytes: &[u8]) -> io::Result<RemotingCommand> {
    let mut r = Reader::new(bytes);
    let _serialize_type = r.byte()?; // 恒为自定义二进制
    let version = r.i16()?;
    let code = r.i32()?;
    let language = LanguageCode::from_byte(r.byte()?);
    let opaque = r.i32()? as i64;
    let flag = r.i32()?;
    let remark = r.string()?;
    let n = r.i32()?;
    if n < 0 || n as usize > r.remaining() / 8 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad ext count"));
    }
    let mut ext = HashMap::new();
    for _ in 0..n {
        let k = r.string()?.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "null key"))?;
        let v = r.string()?.unwrap_or_default();
        ext.insert(k, v);
    }
    let body = if r.remaining() > 0 {
        Some(buf_get_remaining(&mut r))
    } else {
        None
    };
    Ok(RemotingCommand {
        code,
        language,
        version,
        opaque,
        flag,
        remark,
        ext_fields: ext,
        body,
    })
}

fn buf_get_remaining(r: &mut Reader) -> Vec<u8> {
    let b = &r.buf[r.pos..];
    r.pos = r.buf.len();
    b.to_vec()
}

/// 解完整帧（netty LengthFieldBasedFrameDecoder 语义：前 4 字节为总长）。
pub fn decode_frame(frame: &[u8]) -> io::Result<RemotingCommand> {
    if frame.len() < 4 {
        return Err(eof());
    }
    let total = i32::from_be_bytes(frame[0..4].try_into().unwrap()) as usize;
    if frame.len() < total {
        return Err(eof());
    }
    decode(&frame[4..total])
}

// ---------------------------------------------------------------------------
// 网络收发的分帧辅助 —— Java: NettyEncoder + LengthFieldBasedFrameDecoder
// ---------------------------------------------------------------------------

/// 从流中读一个完整帧（先读 4 字节总长再读载荷）。
pub fn read_frame<R: Read>(stream: &mut R) -> io::Result<RemotingCommand> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let total = i32::from_be_bytes(len_buf) as usize;
    if total < 4 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad frame length"));
    }
    let mut payload = vec![0u8; total - 4];
    stream.read_exact(&mut payload)?;
    decode(&payload)
}

/// 把完整帧写出到流。
pub fn write_frame<W: Write>(stream: &mut W, cmd: &RemotingCommand) -> io::Result<()> {
    stream.write_all(&encode_frame(cmd))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remoting::command::RequestCode;

    #[test]
    fn encode_decode_roundtrip() {
        let mut cmd = RemotingCommand::create_request(RequestCode::SendMessage);
        cmd.set_ext_field("topic", "TopicTest");
        cmd.set_ext_field("queueId", "0");
        cmd.remark = Some("demo".to_string());
        cmd.body = Some(b"hello".to_vec());

        let frame = encode_frame(&cmd);
        assert_eq!(
            i32::from_be_bytes(frame[0..4].try_into().unwrap()) as usize,
            frame.len(),
            "外层总长必须等于帧长"
        );

        let decoded = decode_frame(&frame).unwrap();
        assert_eq!(decoded.code, RequestCode::SendMessage as i32);
        assert!(!decoded.is_response());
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

    #[test]
    fn truncated_frame_rejected() {
        let cmd = RemotingCommand::create_request(RequestCode::HeartBeat);
        let frame = encode_frame(&cmd);
        assert!(decode_frame(&frame[..frame.len() - 3]).is_err());
        assert!(decode_frame(&frame[..3]).is_err(), "不足 4 字节头");
    }

    #[test]
    fn empty_body_and_null_remark_roundtrip() {
        let cmd = RemotingCommand::create_request(RequestCode::PullMessage);
        let decoded = decode(&encode(&cmd)).unwrap();
        assert!(decoded.body.is_none());
        assert!(decoded.remark.is_none());
    }
}
