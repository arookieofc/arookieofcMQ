//! MappedFile —— 1:1 对齐 `org.apache.rocketmq.store.MappedFile`
//!
//! Java 版基于 mmap 的 `MappedByteBuffer`。Rust 标准库不直接暴露 mmap，
//! 这里用 `File` + 位置读写实现同一语义（顺序写、OS 页缓存、flush 落盘），
//! API 与 Java 版一一对应（appendMessage / flush / getMappedFile / truncate）。

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::common::message::{MessageDecoder, BLANK_MAGIC_CODE, MESSAGE_MAGIC_CODE, PHY_MSG_HEADER_SIZE};

// ---------------------------------------------------------------------------
// AppendMessageStatus —— 对齐 org.apache.rocketmq.store.AppendMessageStatus
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendMessageStatus {
    /// 追加成功
    Ok,
    /// 文件已满（需要新文件）
    EndOfFile,
    /// 参数非法（如 body 超限）
    MessageSizeExceeded,
    /// Java: PROPERTIES_SIZE_EXCEEDED（AppendMessageStatus.java:25）——
    /// 属性串超限（`CommitLog#doAppend` 与批量 `doAppend` 共用；
    /// `CommitLog#asyncPutMessage/asyncPutMessages` 666-691/818-823 行
    /// 统一映射为 `PutMessageStatus#MESSAGE_ILLEGAL`）。
    PropertiesSizeExceeded,
    /// 未知错误
    UnknownError,
}

/// 对齐 AppendMessageResult
#[derive(Debug, Clone)]
pub struct AppendMessageResult {
    pub status: AppendMessageStatus,
    /// 消息写入的字节数
    pub wrote_bytes: i32,
    /// 消息在 CommitLog 的物理偏移
    pub wrote_offset: i64,
    /// 逻辑队列偏移
    pub logics_offset: i64,
    /// 存储 (CommitLog) 时间戳
    pub store_timestamp: i64,
    /// Java: `AppendMessageResult#msgId` —— `storeHost + wroteOffset` 的 hex
    ///（`CommitLog$DefaultAppendMessageCallback#doAppend` 的 `msgIdSupplier`，
    ///CommitLog.java:1286-1294；批量为逗号拼接，CommitLog.java:1440-1455）。
    /// `MappedFile` 层不知道 storeHost，此处恒空串，由 `CommitLog#put_message`
    /// 经 `MessageDecoder#create_message_id` 回填（与 Java 懒求值同值）。
    pub msg_id: String,
    /// Java: `AppendMessageResult#pagecacheRT` —— doAppend 内落盘耗时
    ///（`defaultMessageStore.now() - beginTimeMills`，CommitLog.java:1367/1394）。
    pub pagecache_rt: i64,
    /// Java: `AppendMessageResult#msgNum`（默认 1；批量 doAppend 置条数，
    /// CommitLog.java:1483）。
    pub msg_num: i32,
    /// 写入的 ByteBuffer 索引（Java 版 transient，保留字段位）
    pub left: i32,
}

// ---------------------------------------------------------------------------
// MappedFile —— 对齐 org.apache.rocketmq.store.MappedFile
// ---------------------------------------------------------------------------

pub struct MappedFile {
    file_name: PathBuf,
    file_size: usize,
    file: Mutex<File>,
    /// 写入位置（Java 版 protected volatile FileChannel fileChannel + wrotePosition）
    wrote_position: Mutex<usize>,
    /// 提交（flush）位置 —— 对齐 committedPosition
    committed_position: Mutex<usize>,
    /// 文件首字节的全局偏移（即 Java 版 fileFromOffset）
    pub file_from_offset: i64,
}

impl MappedFile {
    /// Java: MappedFile(String fileName, long fileSize) —— 创建并预分配文件
    pub fn create(file_name: impl AsRef<Path>, file_size: usize) -> io::Result<Self> {
        let path = file_name.as_ref();
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let file = OpenOptions::new().read(true).write(true).create(true).open(path)?;
        // Java 版 setLength 预分配整个文件（防止写入时逐块扩展）
        file.set_len(file_size as u64)?;
        Ok(Self {
            file_name: path.to_path_buf(),
            file_from_offset: file_name_from_offset(path),
            file_size,
            file: Mutex::new(file),
            wrote_position: Mutex::new(0),
            committed_position: Mutex::new(0),
        })
    }

    pub fn file_name(&self) -> &Path {
        &self.file_name
    }

    pub fn file_size(&self) -> usize {
        self.file_size
    }

    /// Java: getWrotePosition()
    pub fn wrote_position(&self) -> usize {
        *self.wrote_position.lock().unwrap()
    }

    /// Java: getCommittedPosition()
    pub fn committed_position(&self) -> usize {
        *self.committed_position.lock().unwrap()
    }

    /// 截断到指定位置（Java: truncate 一族方法的内部支撑，recover 时使用）
    pub fn truncate_to(&self, pos: usize) {
        let mut wrote = self.wrote_position.lock().unwrap();
        let mut committed = self.committed_position.lock().unwrap();
        *wrote = (*wrote).min(pos);
        *committed = (*committed).min(*wrote);
    }

    pub fn is_full(&self) -> bool {
        self.wrote_position() == self.file_size
    }

    /// Java: MappedFile.appendMessage(byte[])
    ///
    /// 追加一段原始字节（简单接口；CommitLog 用 append_messages_callback 版本）。
    pub fn append(&self, data: &[u8]) -> bool {
        let mut pos = self.wrote_position.lock().unwrap();
        if *pos + data.len() > self.file_size {
            return false;
        }
        let mut file = self.file.lock().unwrap();
        if file.seek(SeekFrom::Start(*pos as u64)).is_err() {
            return false;
        }
        if file.write_all(data).is_err() {
            return false;
        }
        *pos += data.len();
        true
    }

    /// Java: appendMessagesCallback 风格 —— 追加一条已编码消息，带结果状态。
    ///
    /// 与 append() 的区别：文件剩余空间不足时返回 EndOfFile 而非 bool，
    /// 并报告 wrote_offset（全局物理偏移）。
    ///
    /// Java `doAppend` 的 END_OF_FILE 语义（4.9.2 原文）：
    /// - 阈值是 `msgLen + END_FILE_MIN_BLANK_LENGTH(8) > maxBlank` ——
    ///   消息即使恰好放得下、但剩余不足 8 字节时也滚动；
    /// - 滚动前写入 **8 字节空白记录**（TOTALSIZE=maxBlank +
    ///   MAGICCODE=BLANK_MAGIC_CODE），recover 据此识别"文件正常写满"
    ///   （无此标记则 Java 视为非法魔数 → 按损坏截断）；
    /// - 声明 `wrote_bytes = maxBlank`（只写 8 字节但按 maxBlank 记账），
    ///   wrotePosition 直接推满 → is_full() == true。
    pub fn append_message(&self, encoded: &[u8]) -> AppendMessageResult {
        const END_FILE_MIN_BLANK_LENGTH: usize = 4 + 4; // Java: END_FILE_MIN_BLANK_LENGTH

        let mut pos = self.wrote_position.lock().unwrap();
        let max_blank = self.file_size - *pos;
        // Java: (msgLen + END_FILE_MIN_BLANK_LENGTH) > maxBlank → END_OF_FILE
        if encoded.len() + END_FILE_MIN_BLANK_LENGTH > max_blank {
            let wrote_offset = self.file_from_offset + *pos as i64;
            // Java: 写入 8 字节空白记录（TOTALSIZE=maxBlank, MAGICCODE=BLANK）
            if max_blank >= END_FILE_MIN_BLANK_LENGTH {
                let mut blank = Vec::with_capacity(8);
                blank.extend_from_slice(&(max_blank as i32).to_be_bytes());
                blank.extend_from_slice(
                    &(crate::common::message::BLANK_MAGIC_CODE).to_be_bytes(),
                );
                let mut file = self.file.lock().unwrap();
                let _ = file
                    .seek(SeekFrom::Start(*pos as u64))
                    .and_then(|_| file.write_all(&blank));
            }
            // Java: 声明 wrote maxBlank —— wrotePosition 推满，文件标记为 full
            *pos = self.file_size;
            return AppendMessageResult {
                status: AppendMessageStatus::EndOfFile,
                wrote_bytes: max_blank as i32,
                wrote_offset,
                logics_offset: 0,
                store_timestamp: 0,
                msg_id: String::new(),
                pagecache_rt: 0,
                msg_num: 1,
                left: 0,
            };
        }
        let store_timestamp = crate::common::message::now_millis();
        let begin = std::time::Instant::now();
        let mut file = self.file.lock().unwrap();
        if file
            .seek(SeekFrom::Start(*pos as u64))
            .and_then(|_| file.write_all(encoded))
            .is_err()
        {
            return AppendMessageResult {
                status: AppendMessageStatus::UnknownError,
                wrote_bytes: 0,
                wrote_offset: self.file_from_offset + *pos as i64,
                logics_offset: 0,
                store_timestamp: 0,
                msg_id: String::new(),
                pagecache_rt: 0,
                msg_num: 1,
                left: 0,
            };
        }
        let wrote_bytes = encoded.len() as i32;
        let wrote_offset = self.file_from_offset + *pos as i64;
        *pos += encoded.len();
        AppendMessageResult {
            status: AppendMessageStatus::Ok,
            wrote_bytes,
            wrote_offset,
            logics_offset: 0,
            store_timestamp,
            msg_id: String::new(),
            // Java: `AppendMessageResult#pagecacheRT`（AppendMessageResult.java:38）——
            // doAppend 内 `defaultMessageStore.now() - beginTimeMills`，
            // `now()` 即 `SystemClock#now` 毫秒（DefaultMessageStore.java:1007-1009），
            // 单位为毫秒。此处 `Instant::elapsed` 取 `as_millis` 对齐
            //（旧 `as_micros` 大 1000 倍）。
            pagecache_rt: begin.elapsed().as_millis() as i64,
            msg_num: 1,
            left: 0,
        }
    }

    /// Java: flush(int flushLeastPages) —— 落盘。
    ///
    /// Java 版按页增量刷（flushLeastPages=0 表示强制）。
    pub fn flush(&self, flush_least_pages: usize) -> usize {
        let pos = self.wrote_position();
        let committed = self.committed_position();
        if pos == committed {
            return 0;
        }
        let pages = (pos - committed) / 4096;
        if flush_least_pages > 0 && pages < flush_least_pages {
            return 0;
        }
        let mut file = self.file.lock().unwrap();
        let _ = file.flush();
        let _ = file.sync_data();
        *self.committed_position.lock().unwrap() = pos;
        pos
    }

    /// Java: getBytes(pos, size) —— 从指定位置读取字节
    pub fn read_bytes(&self, pos: usize, size: usize) -> io::Result<Vec<u8>> {
        if pos + size > self.file_size {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "out of range"));
        }
        let mut buf = vec![0u8; size];
        let mut file = self.file.lock().unwrap();
        file.seek(SeekFrom::Start(pos as u64))?;
        file.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Java: selectMappedBuffer(pos, size) —— 读取并解码一条消息。
    ///
    /// 对齐 `CommitLog#checkMessageAndReturnSize`（CommitLog.java:269-413）：
    /// 整条读出后做 `(size, success)` 全量复算（魔数 + totalSize==calMsgLength），
    /// 任一失败即 None（按损坏丢弃，由 recover 截断；调用方不得把坏条当消息）。
    /// `BLANK_MAGIC_CODE` → None：文件正常写满的结束标记（Java 280-281 行
    /// `(0, true)`），不是损坏——recover 凭此切下一文件，读路径凭此停住。
    pub fn read_message(&self, pos: usize) -> Option<crate::common::message::DecodedMessage> {
        let mut file = self.file.lock().unwrap();
        file.seek(SeekFrom::Start(pos as u64)).ok()?;
        let mut head = [0u8; 8];
        file.read_exact(&mut head).ok()?;
        let total = i32::from_be_bytes(head[0..4].try_into().ok()?);
        let magic = i32::from_be_bytes(head[4..8].try_into().ok()?);
        // Java 277-285 行：BLANK → 文件正常结束；未知魔数 → 失败
        if magic == BLANK_MAGIC_CODE {
            return None;
        }
        if magic != MESSAGE_MAGIC_CODE {
            return None;
        }
        if total < PHY_MSG_HEADER_SIZE as i32 || pos + total as usize > self.file_size {
            return None;
        }
        let total = total as usize;
        let mut buf = vec![0u8; total];
        file.seek(SeekFrom::Start(pos as u64)).ok()?;
        file.read_exact(&mut buf).ok()?;
        drop(file);
        // Java 382-393 行：totalSize 必须等于复算长度，否则 (totalSize, false) → 丢弃
        let (size, ok) = super::commit_log::check_message_and_return_size(&buf);
        if !ok || size != total as i64 {
            return None;
        }
        MessageDecoder::decode(&buf)
    }

    /// Java: destroy() —— 删除底层文件
    pub fn destroy(&self) {
        let _ = std::fs::remove_file(&self.file_name);
    }
}

/// Java 版约定：文件名即其全局起始偏移（`00000000000000000000` 等 20 位数字）。
fn file_name_from_offset(path: &Path) -> i64 {
    path.file_name()
        .and_then(|n| n.to_str())
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_file(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("arookieofc_mq_test_{}", name))
    }

    #[test]
    fn append_and_flush() {
        let path = tmp_file("mf_append.log");
        let mf = MappedFile::create(&path, 1024).unwrap();
        assert!(mf.append(b"hello"));
        assert_eq!(mf.wrote_position(), 5);
        assert_eq!(mf.flush(0), 5);
        assert_eq!(mf.read_bytes(0, 5).unwrap(), b"hello");
        mf.destroy();
    }

    #[test]
    fn append_fills_file_exactly_then_fails() {
        let path = tmp_file("mf_full.log");
        let mf = MappedFile::create(&path, 8).unwrap();
        assert!(mf.append(&[1u8; 8]));
        assert!(mf.is_full());
        assert!(!mf.append(b"x")); // 已满
        mf.destroy();
    }

    #[test]
    fn append_message_end_of_file_status() {
        let path = tmp_file("mf_eof.log");
        let mf = MappedFile::create(&path, 10).unwrap();
        let result = mf.append_message(&[0u8; 20]);
        assert_eq!(result.status, AppendMessageStatus::EndOfFile);
        mf.destroy();
    }

    /// Java doAppend END_OF_FILE: 写 8 字节空白记录(TOTALSIZE=maxBlank +
    /// BLANK_MAGIC_CODE), wrote_bytes=maxBlank, wrotePosition 推满。
    /// Java recover 靠该魔数识别"文件正常写满"; 缺失则按损坏截断。
    #[test]
    fn end_of_file_writes_blank_magic_record() {
        let path = tmp_file("mf_blank.log");
        let file_size = 64usize;
        let mf = MappedFile::create(&path, file_size).unwrap();
        assert!(mf.append(&[0u8; 50])); // 剩 14 字节 < msgLen(20)+8
        let result = mf.append_message(&[0u8; 20]);
        assert_eq!(result.status, AppendMessageStatus::EndOfFile);
        // Java: 只写 8 字节, 但声明 wrote_bytes = maxBlank = 14
        assert_eq!(result.wrote_bytes, 14);
        assert!(mf.is_full(), "wrotePosition 必须推满");
        // 磁盘上的空白记录: [0..4]=maxBlank(14), [4..8]=BLANK_MAGIC_CODE
        let blank = mf.read_bytes(50, 8).unwrap();
        assert_eq!(i32::from_be_bytes(blank[0..4].try_into().unwrap()), 14);
        assert_eq!(
            i32::from_be_bytes(blank[4..8].try_into().unwrap()),
            crate::common::message::BLANK_MAGIC_CODE
        );
        mf.destroy();
    }

    /// Java 阈值: msgLen + END_FILE_MIN_BLANK_LENGTH(8) > maxBlank 才滚动。
    /// 剩余恰好 28 = msgLen(20)+8 → 不滚动, 正常写入。
    #[test]
    fn message_fitting_with_8_byte_margin_appends_ok() {
        let path = tmp_file("mf_margin.log");
        let mf = MappedFile::create(&path, 78).unwrap();
        assert!(mf.append(&[0u8; 50])); // 剩 28 字节
        let result = mf.append_message(&[0u8; 20]); // 20 + 8 == 28 → 不滚动
        assert_eq!(result.status, AppendMessageStatus::Ok);
        assert_eq!(mf.wrote_position(), 70);
        mf.destroy();
    }

    /// Java 阈值下界: 剩 27 字节 < msgLen(20)+8 → 滚动 + 空白记录
    #[test]
    fn message_leaving_less_than_8_byte_tail_rolls_over() {
        let path = tmp_file("mf_margin2.log");
        let mf = MappedFile::create(&path, 77).unwrap();
        assert!(mf.append(&[0u8; 50])); // 剩 27 字节
        let result = mf.append_message(&[0u8; 20]);
        assert_eq!(
            result.status,
            AppendMessageStatus::EndOfFile,
            "剩余 < msgLen+8 必须 END_OF_FILE(Java 同款阈值)"
        );
        let blank = mf.read_bytes(50, 8).unwrap();
        assert_eq!(
            i32::from_be_bytes(blank[0..4].try_into().unwrap()),
            27,
            "TOTALSIZE 字段 = maxBlank"
        );
        assert!(mf.is_full());
        mf.destroy();
    }
}
