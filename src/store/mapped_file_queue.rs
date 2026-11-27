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

    /// Java: `getLastMappedFile(startOffset, needCreate)` 原文语义：
    /// - 队列为空 → createOffset = startOffset 对齐到文件边界；
    /// - 末文件 isFull() → createOffset = 末文件起始 + mappedFileSize；
    /// - 其余情况 → **永远返回末文件**（不按 startOffset 定位任意文件）。
    /// needCreate=true 时在 createOffset 处建新文件（只建一个，不补空洞）。
    pub fn get_last_mapped_file_by_offset(
        &self,
        start_offset: i64,
        need_create: bool,
    ) -> Option<std::sync::Arc<MappedFile>> {
        let mut create_offset: i64 = -1;
        let last = self.get_last_mapped_file();

        if last.is_none() {
            // Java: createOffset = startOffset - (startOffset % mappedFileSize)
            create_offset = if self.mapped_file_size == 0 {
                0
            } else {
                start_offset - (start_offset % self.mapped_file_size as i64)
            };
        }
        if let Some(f) = &last {
            if f.is_full() {
                create_offset = f.file_from_offset + self.mapped_file_size as i64;
            }
        }

        if create_offset != -1 && need_create {
            // Java: tryCreateMappedFile(createOffset) —— 文件名 = 20 位偏移
            let name = self.store_path.join(format!("{:020}", create_offset));
            let mf = std::sync::Arc::new(MappedFile::create(&name, self.mapped_file_size).ok()?);
            self.files.write().unwrap().push(mf.clone());
            self.next_begin_offset.store(
                create_offset + self.mapped_file_size as i64,
                std::sync::atomic::Ordering::SeqCst,
            );
            return Some(mf);
        }

        last
    }

    /// Java: getFirstMappedFile()
    pub fn get_first_mapped_file(&self) -> Option<std::sync::Arc<MappedFile>> {
        self.files.read().unwrap().first().cloned()
    }

    /// Java: `MappedFileQueue#findMappedFileByOffset(offset, returnFirstOnNotFound)` ——
    /// CommitLog#getMessage（CommitLog.java:926-934）的定位入口。
    /// 下标算术定位（`(offset/size) - (firstFrom/size)`）命中即返；未命中线性回退
    /// 扫描；offset 越界（早于首文件 / 越过末文件尾）时按 `returnFirstOnNotFound`
    /// 返回首文件或 None（Java 原文 warn 后同此分支）。
    pub fn find_mapped_file_by_offset(
        &self,
        offset: i64,
        return_first_on_not_found: bool,
    ) -> Option<std::sync::Arc<MappedFile>> {
        if self.mapped_file_size == 0 {
            return None;
        }
        let files = self.files.read().unwrap();
        let first = files.first()?.clone();
        let last = files.last()?.clone();
        if offset >= first.file_from_offset
            && offset < last.file_from_offset + self.mapped_file_size as i64
        {
            let index = ((offset / self.mapped_file_size as i64)
                - (first.file_from_offset / self.mapped_file_size as i64))
                as usize;
            if let Some(f) = files.get(index) {
                if offset >= f.file_from_offset
                    && offset < f.file_from_offset + self.mapped_file_size as i64
                {
                    return Some(f.clone());
                }
            }
            // Java: 下标未命中回退线性扫描（文件被删/空洞导致序号错位时）
            for f in files.iter() {
                if offset >= f.file_from_offset
                    && offset < f.file_from_offset + self.mapped_file_size as i64
                {
                    return Some(f.clone());
                }
            }
        }
        if return_first_on_not_found {
            Some(first)
        } else {
            None
        }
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

    /// Java: `truncateDirtyFiles(long offset)` 原文：
    /// - 文件尾 `fileFromOffset + mappedFileSize > offset` 且
    ///   `offset >= fileFromOffset`（offset 落在该文件内）→ 只回退游标
    ///   `setWrotePosition(offset % mappedFileSize)`（**不物理截短文件**）；
    /// - 整个文件在 offset 之后 → `file.destroy()` 删盘 + 从列表移除。
    pub fn truncate_dirty_files(&self, offset: i64) {
        let mut files = self.files.write().unwrap();
        // Java: willRemoveFiles + deleteExpiredFile —— 超出 offset 的文件删盘
        let mut keep: Vec<std::sync::Arc<MappedFile>> = Vec::with_capacity(files.len());
        for f in files.iter() {
            let file_tail = f.file_from_offset + self.mapped_file_size as i64;
            if file_tail > offset {
                if offset >= f.file_from_offset {
                    keep.push(f.clone()); // offset 在文件内 → 保留，仅回退游标
                } else {
                    f.destroy(); // Java: file.destroy(1000) —— 整文件作废删盘
                }
            } else {
                keep.push(f.clone()); // 文件整体在 offset 前 → 完整有效
            }
        }
        *files = keep;
        if let Some(last) = files.last() {
            let in_file = (offset - last.file_from_offset) as usize;
            if in_file < last.wrote_position() {
                // Java: setWrotePosition(offset % mappedFileSize)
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

    /// Java: `MappedFileQueue#deleteExpiredFileByOffset(long offset, int unitSize)`
    ///（MappedFileQueue.java:396-437）—— ConsumeQueue 过期删除的底层：
    /// 逐文件（末文件除外）读**尾单元**（`mappedFileSize - unitSize` 处）的
    /// 首个 i64 `maxOffsetInLogicQueue`，`< offset` 即整文件过期 → 删盘 + 移除；
    /// 首个不满足即停（Java 428-430 `break`），返回删除文件数。
    /// 注意：该 i64 是 CQ 单元首槽的 **commitLog 物理偏移**
    /// （ConsumeQueue.java:433-437 `putLong(offset)/putInt(size)/putLong(tagsCode)`，
    /// 首槽即 `request.getCommitLogOffset()`），与之比较的 `offset` 亦为
    /// commitLog 物理最小位点（`CleanConsumeQueueService` 取
    /// `commitLog.getMinOffset()`，DefaultMessageStore.java:1811），
    /// 并非逻辑 queueOffset。变量名 `maxOffsetInLogicQueue` 为 Java 原名，
    /// 语义实为"该 CQ 文件尾单元指向的最大物理位点"。
    /// 偏差：Java 另处理"hanged 文件"（`!mappedFile.isAvailable()` 直接删）；
    /// std-only 无 mmap 清理失败态，`MappedFile` 恒可用，该分支省略。
    /// 读尾单元失败（空文件）同样 `break`（Java 420-422 `warn + break`）。
    pub fn delete_expired_file_by_offset(&self, offset: i64, unit_size: usize) -> i32 {
        use crate::common::message::get_i64;
        let files = self.get_files();
        if files.is_empty() {
            return 0;
        }
        let last = files.len() - 1; // Java: mfsLength = mfs.length - 1，末文件保留
        let mut delete_count = 0i32;
        let mut doomed: Vec<std::sync::Arc<MappedFile>> = Vec::new();
        for f in files.iter().take(last) {
            let tail = match f.read_bytes(f.file_size() - unit_size, unit_size) {
                Ok(b) => b,
                Err(_) => break,
            };
            // 尾单元首个 i64 即该文件尾单元指向的最大 commitLog 物理偏移
            //（CQ 单元首槽，见上注记；CQ 单元/CQExt 无此布局时
            // 调用方保证只传 CQ 队列；此处按 Java 直接取 long）。
            let max_offset_in_file = get_i64(&tail, 0);
            if max_offset_in_file < offset {
                f.destroy();
                doomed.push(f.clone());
                delete_count += 1;
            } else {
                break;
            }
        }
        if !doomed.is_empty() {
            let mut kept = self.files.write().unwrap();
            kept.retain(|f| {
                !doomed
                    .iter()
                    .any(|d| std::sync::Arc::ptr_eq(d, f))
            });
        }
        delete_count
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
        // Java 语义: 队列非空且末文件未满时, 无论 startOffset 是多少
        // 都返回末文件 (getLastMappedFile 只在 isFull 时才滚动)
        let f1 = queue.get_last_mapped_file_by_offset(150, true).unwrap();
        assert_eq!(f1.file_from_offset, 0, "未满时必须返回末文件自身");
        assert_eq!(queue.get_files().len(), 1);
        // 末文件写满 → 下一次调用在 fileFromOffset+size 建新文件
        assert!(f1.append(&[0u8; 100]));
        assert!(f1.is_full());
        let f2 = queue.get_last_mapped_file_by_offset(150, true).unwrap();
        assert_eq!(f2.file_from_offset, 100, "full 后滚动到下一文件");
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

    /// Java: findMappedFileByOffset —— 第二文件定位 + 越界分支
    #[test]
    fn find_mapped_file_by_offset_across_files() {
        let dir = tmp_dir("findoff");
        let queue = MappedFileQueue::new(&dir, 100);
        let f0 = queue.get_last_mapped_file_by_offset(0, true).unwrap();
        assert!(f0.append(&[0u8; 100]));
        assert!(f0.is_full());
        let f1 = queue.get_last_mapped_file_by_offset(100, true).unwrap();
        assert_eq!(f1.file_from_offset, 100);
        assert!(f1.append(&[0u8; 10]));

        // 首文件内偏移 → f0；第二文件内偏移 → f1（算术下标命中）
        assert_eq!(
            queue.find_mapped_file_by_offset(0, false).unwrap().file_from_offset,
            0
        );
        assert_eq!(
            queue.find_mapped_file_by_offset(99, false).unwrap().file_from_offset,
            0
        );
        assert_eq!(
            queue.find_mapped_file_by_offset(100, false).unwrap().file_from_offset,
            100
        );
        assert_eq!(
            queue.find_mapped_file_by_offset(109, false).unwrap().file_from_offset,
            100
        );
        // 越过末文件尾 → None；returnFirstOnNotFound → 首文件
        assert!(queue.find_mapped_file_by_offset(200, false).is_none());
        assert_eq!(
            queue.find_mapped_file_by_offset(200, true).unwrap().file_from_offset,
            0
        );
        // 空队列 → 恒 None
        let empty = MappedFileQueue::new(tmp_dir("findempty"), 100);
        assert!(empty.find_mapped_file_by_offset(0, false).is_none());
        assert!(empty.find_mapped_file_by_offset(0, true).is_none());
        // getFirstMappedFile
        assert_eq!(queue.get_first_mapped_file().unwrap().file_from_offset, 0);
        assert!(empty.get_first_mapped_file().is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java MappedFileQueue#deleteExpiredFileByOffset 396-436 行：
    /// 逐文件（末文件除外）读尾单元首个 long，< offset 即整文件过期；
    /// 首个不满足即停；空文件读尾失败同样停。
    #[test]
    fn delete_expired_file_by_offset_drops_old_files() {
        use crate::common::message::get_i64;
        let dir = tmp_dir("expire");
        // 单元 20B：首 8B 为比较用的 long，余 12B 填充
        let unit = |v: i64| {
            let mut u = vec![0u8; 20];
            u[..8].copy_from_slice(&v.to_be_bytes());
            u
        };
        let queue = MappedFileQueue::new(&dir, 40);
        let f0 = queue.get_last_mapped_file_by_offset(0, true).unwrap();
        assert!(f0.append(&unit(0)));
        assert!(f0.append(&unit(5)));
        assert!(f0.is_full());
        let f1 = queue.get_last_mapped_file_by_offset(40, true).unwrap();
        assert!(f1.append(&unit(10)));
        assert!(f1.append(&unit(15)));
        assert!(f1.is_full());
        let f2 = queue.get_last_mapped_file_by_offset(80, true).unwrap();
        assert!(f2.append(&unit(20)));
        assert_eq!(queue.get_files().len(), 3);

        // f0 尾=5 < 10 → 删；f1 尾=15 → 停；末文件恒保留
        assert_eq!(queue.delete_expired_file_by_offset(10, 20), 1);
        assert_eq!(queue.get_files().len(), 2);
        // 读回确认尾单元语义：首个 long 即比较水位
        let tail = queue.get_files()[0].read_bytes(20, 20).unwrap();
        assert_eq!(get_i64(&tail, 0), 15);
        // 更大下界 → f1（尾=15 < 100）亦删，仅剩末文件
        assert_eq!(queue.delete_expired_file_by_offset(100, 20), 1);
        assert_eq!(queue.get_files().len(), 1);
        // 空队列 → 0
        let empty = MappedFileQueue::new(tmp_dir("expire_empty"), 40);
        assert_eq!(empty.delete_expired_file_by_offset(10, 20), 0);
        let _ = fs::remove_dir_all(&dir);
    }
}
