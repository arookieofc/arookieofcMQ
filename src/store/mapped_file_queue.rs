//! MappedFileQueue —— 1:1 对齐 `org.apache.rocketmq.store.MappedFileQueue`
//!
//! 管理一组定长文件（CommitLog: 1G / ConsumeQueue: 300k 条），
//! 文件名即全局偏移（Java 版 20 位零填充数字）。
//! 关键方法：getLastMappedFile / truncateDirtyFiles / getMappedFileByOffset。

use std::fs;
use std::path::{Path, PathBuf};

use super::mapped_file::MappedFile;

pub struct MappedFileQueue {
    /// 存储目录（Java: storePath）
    pub store_path: PathBuf,
    /// 单文件大小（Java: mappedFileSize）
    pub mapped_file_size: usize,
    /// 所有文件（Java: CopyOnWriteArrayList<MappedFile>）
    files: std::sync::RwLock<Vec<std::sync::Arc<MappedFile>>>,
    /// 预创建下一个文件的起始偏移（Java: flushedWhere / committedWhere 简化为一个游标）
    next_begin_offset: std::sync::atomic::AtomicI64,
}

impl MappedFileQueue {
    pub fn new(store_path: impl AsRef<Path>, mapped_file_size: usize) -> Self {
        Self {
            store_path: store_path.as_ref().to_path_buf(),
            mapped_file_size,
            files: std::sync::RwLock::new(Vec::new()),
            next_begin_offset: std::sync::atomic::AtomicI64::new(0),
        }
    }

    /// Java: getMappedFiles()
    pub fn get_files(&self) -> Vec<std::sync::Arc<MappedFile>> {
        self.files.read().unwrap().clone()
    }

    /// Java: getLastMappedFile(createIfNotExist=false)
    pub fn get_last_mapped_file(&self) -> Option<std::sync::Arc<MappedFile>> {
        let files = self.files.read().unwrap();
        files.last().cloned()
    }

    /// Java: getLastMappedFile(startOffset, needCreate)
    ///
    /// 按全局偏移定位（必要时创建）应写入的文件。
    pub fn get_last_mapped_file_by_offset(
        &self,
        start_offset: i64,
        need_create: bool,
    ) -> Option<std::sync::Arc<MappedFile>> {
        // 计算该偏移所属文件的起始偏移（文件按 mapped_file_size 对齐）
        let file_start = if self.mapped_file_size == 0 {
            0
        } else {
            (start_offset / self.mapped_file_size as i64) * self.mapped_file_size as i64
        };
        let index = if self.mapped_file_size == 0 {
            0
        } else {
            (file_start / self.mapped_file_size as i64) as usize
        };

        {
            let files = self.files.read().unwrap();
            if index < files.len() {
                return Some(files[index].clone());
            }
        }

        if !need_create {
            return None;
        }

        // 创建缺失的文件（Java 版会补齐空洞：从 files.len() 到 index 全建）
        let mut files = self.files.write().unwrap();
        while files.len() <= index {
            let begin = files.len() as i64 * self.mapped_file_size as i64;
            let name = self.store_path.join(format!("{:020}", begin));
            let mf = std::sync::Arc::new(MappedFile::create(&name, self.mapped_file_size).ok()?);
            files.push(mf.clone());
            self.next_begin_offset
                .store(begin + self.mapped_file_size as i64, std::sync::atomic::Ordering::SeqCst);
        }
        Some(files[index].clone())
    }

    /// 当前写入游标（全局偏移）—— Java: getMaxOffset()
    pub fn get_max_offset(&self) -> i64 {
        match self.get_last_mapped_file() {
            Some(f) => f.file_from_offset + f.wrote_position() as i64,
            None => 0,
        }
    }

    /// Java: getMinOffset()
    pub fn get_min_offset(&self) -> i64 {
        match self.files.read().unwrap().first() {
            Some(f) => f.file_from_offset,
            None => 0,
        }
    }

    /// Java: truncateDirtyFiles(long offset) —— 回滚到指定全局偏移
    ///
    /// 例如 Broker 启动时校验末文件 magic code 发现非正常消息则截断。
    pub fn truncate_dirty_files(&self, offset: i64) {
        let mut files = self.files.write().unwrap();
        // 丢弃完全在 offset 之后的文件
        files.retain(|f| f.file_from_offset < offset);
        if let Some(last) = files.last() {
            let in_file = (offset - last.file_from_offset) as usize;
            if in_file < last.wrote_position() {
                // 截断末文件：重置写入位置（简化版，不缩小物理文件）
                last.truncate_to(in_file.min(last.file_size()));
            }
        }
        let next = if files.is_empty() {
            0
        } else {
            files
                .last()
                .map(|f| f.file_from_offset + f.file_size() as i64)
                .unwrap_or(0)
        };
        self.next_begin_offset
            .store(next, std::sync::atomic::Ordering::SeqCst);
    }

    /// Java: load() —— 启动时从目录加载既有文件。
    ///
    /// Java 版对不存在的目录返回 true（空队列合法，后续写入时按需创建），
    /// 这里对齐该语义：目录不存在 → 0 个文件，Ok。
    pub fn load(&self) -> std::io::Result<usize> {
        let mut files = self.files.write().unwrap();
        files.clear();
        let mut names: Vec<PathBuf> = Vec::new();
        // Java: File dir exist check —— 不存在视为空
        if self.store_path.exists() {
            for entry in fs::read_dir(&self.store_path)? {
                let path = entry?.path();
                if path.is_file() {
                    names.push(path);
                }
            }
        }
        // 文件名是 20 位零填充数字 → 字典序即偏移序
        names.sort();
        for p in &names {
            let mf = MappedFile::create(p, self.mapped_file_size)?;
            files.push(std::sync::Arc::new(mf));
        }
        Ok(files.len())
    }

    /// Java: destroy() —— 清空目录下所有文件
    pub fn destroy(&self) {
        let mut files = self.files.write().unwrap();
        for f in files.iter() {
            f.destroy();
        }
        files.clear();
        self.next_begin_offset
            .store(0, std::sync::atomic::Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_mfq_{}", name));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn create_and_locate_files_by_offset() {
        let dir = tmp_dir("locate");
        let queue = MappedFileQueue::new(&dir, 100);
        let f0 = queue.get_last_mapped_file_by_offset(0, true).unwrap();
        assert_eq!(f0.file_from_offset, 0);
        // 偏移 150 → 第二个文件（起始 100）
        let f1 = queue.get_last_mapped_file_by_offset(150, true).unwrap();
        assert_eq!(f1.file_from_offset, 100);
        assert_eq!(queue.get_files().len(), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn max_offset_tracks_writes() {
        let dir = tmp_dir("maxoff");
        let queue = MappedFileQueue::new(&dir, 100);
        let f = queue.get_last_mapped_file_by_offset(0, true).unwrap();
        assert!(f.append(&[0u8; 30]));
        assert_eq!(queue.get_max_offset(), 30);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reload_after_restart() {
        let dir = tmp_dir("reload");
        {
            let queue = MappedFileQueue::new(&dir, 100);
            let f = queue.get_last_mapped_file_by_offset(0, true).unwrap();
            assert!(f.append(&[7u8; 40]));
        } // 模拟 broker 崩溃（不 truncate）
        let queue2 = MappedFileQueue::new(&dir, 100);
        assert_eq!(queue2.load().unwrap(), 1);
        let f = queue2.get_last_mapped_file().unwrap();
        assert_eq!(f.read_bytes(0, 4).unwrap(), [7, 7, 7, 7]);
        let _ = fs::remove_dir_all(&dir);
    }
}
