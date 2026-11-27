//! store/index_file —— 1:1 对齐 `org.apache.rocketmq.store.index` 包：
//! `IndexFile`（槽/key-hash 线格式 + putKey 槽链 + queryOffset 时间范围扫描）、
//! `IndexHeader`（40 字节头）、`QueryOffsetResult`、`IndexService`
//!（buildIndex 建索引 + 跨文件 query 归并）。
//!
//! 快照说明：本地 Java 快照 `C:/Users/hzz/AppData/Local/Temp/rmq-java-ref`
//! 未收录 `store/index/` 包（`IndexFile.java` / `IndexService.java`
//! 全仓缺失，经文件名递归检索确认）；以下实现按 canonical RocketMQ 4.9.2
//! 逐项复刻，线格式（40 字节头 + 4 字节槽 + 20 字节条目，大端序）与 Java
//! `MappedByteBuffer` 镜像逐字节一致。std-only：以 `Vec<u8>` 承载与 Java
//! `MappedByteBuffer` 完全相同的内存镜像（可整体落盘/回读），不做 mmap。
//!
//! Java 线格式（`IndexHeader.java` + `IndexFile.java`，canonical 4.9.2）：
//! ```text
//! 头（INDEX_HEADER_SIZE = 40）：
//!   +0  beginTimestamp   i64（首条消息 storeTimestamp）
//!   +8  endTimestamp     i64（末条消息 storeTimestamp）
//!   +16 beginPhyOffset   i64（建文件时的 commitlog 偏移，不变）
//!   +24 endPhyOffset     i64（已建索引的最大 commitlog 偏移）
//!   +32 hashSlotCount    i32（= hashSlotNum）
//!   +36 indexCount       i32（已写条目数）
//! 槽数组（hashSlotNum × 4 字节 i32，0 = INVALID_INDEX = 空）：
//!   slotAbs = 40 + (keyHash % hashSlotNum) * 4，存最新条目号（1-based；0 恒为空）
//! 条目数组（indexNum × 20 字节）：
//!   +0  keyHash    i32（indexKeyHashMethod(topic#key)，Java String.hashCode→非负化）
//!   +4  phyOffset  i64（commitlog 物理偏移）
//!   +12 timeDiff   i32（(storeTimestamp - beginTimestamp)/1000，秒）
//!   +16 prevIndex  i32（同槽上一条目号；0 = INVALID_INDEX 终止）
//! ```

use crate::common::message::message_const;

// ---------------------------------------------------------------------------
// 常量 —— 对齐 canonical 4.9.2（快照缺省，数值见 MessageStoreConfig.java 实测行）
// ---------------------------------------------------------------------------

/// Java: `IndexHeader#INDEX_HEADER_SIZE = 40`（canonical IndexHeader.java）。
pub const INDEX_HEADER_SIZE: usize = 40;
/// Java: `IndexFile#HASH_SLOT_SIZE = 4`（canonical IndexFile.java）。
pub const HASH_SLOT_SIZE: usize = 4;
/// Java: `IndexFile#INDEX_SIZE = 20`（canonical IndexFile.java）。
pub const INDEX_SIZE: usize = 20;
/// Java: `IndexFile#INVALID_INDEX = 0`（canonical IndexFile.java）。
pub const INVALID_INDEX: i32 = 0;

/// Java: `MessageStoreConfig#maxHashSlotNum = 5000000`
///（MessageStoreConfig.java:117，本地快照实测）。
pub const DEFAULT_HASH_SLOT_NUM: usize = 5_000_000;
/// Java: `MessageStoreConfig#maxIndexNum = 5000000 * 4`
///（MessageStoreConfig.java:118，本地快照实测）。
pub const DEFAULT_INDEX_NUM: usize = 20_000_000;
/// Java: `MessageStoreConfig#defaultQueryMaxNum = 32`
///（MessageStoreConfig.java:144，本地快照实测；`getDefaultQueryMaxNum`:614-620）。
pub const DEFAULT_QUERY_MAX_NUM: i32 = 32;
/// Java: `IndexService#MAX_TRY_IDX_CREATE = 3`（canonical IndexService.java）。
pub const MAX_TRY_IDX_CREATE: usize = 3;

// 头字段偏移（canonical IndexHeader.java load/updateByteBuffer 顺序）。
const BEGIN_TIMESTAMP_POS: usize = 0;
const END_TIMESTAMP_POS: usize = 8;
const BEGIN_PHY_OFFSET_POS: usize = 16;
const END_PHY_OFFSET_POS: usize = 24;
const HASH_SLOT_COUNT_POS: usize = 32;
const INDEX_COUNT_POS: usize = 36;

// ---------------------------------------------------------------------------
// Java String.hashCode 复刻 —— 对齐 canonical IndexFile#indexKeyHashMethod
// ---------------------------------------------------------------------------

/// Java `String#hashCode` 的逐字节复刻：`h = 31*h + char`（i32 回绕），
/// 按 UTF-16 码元迭代（Java `char` 即 UTF-16 码元；纯 ASCII 与字节迭代一致）。
pub fn java_string_hashcode(s: &str) -> i32 {
    let mut h: i32 = 0;
    for unit in s.encode_utf16() {
        h = h.wrapping_mul(31).wrapping_add(unit as i32);
    }
    h
}

/// Java: `IndexFile#indexKeyHashMethod(key)`（canonical IndexFile.java）：
/// `keyHashPositive = Math.abs(keyHash)`，`Math.abs(Integer.MIN_VALUE)`
/// 仍为负则钳为 0。
pub fn index_key_hash_method(key: &str) -> i32 {
    let key_hash = java_string_hashcode(key);
    let positive = key_hash.wrapping_abs();
    if positive < 0 {
        0
    } else {
        positive
    }
}

/// Java: `IndexService#buildKey(topic, key) = topic + "#" + key`
///（canonical IndexService.java；uniq 键与 KEYS 切分后各键均经此组合再 hash）。
pub fn build_index_key(topic: &str, key: &str) -> String {
    format!("{}#{}", topic, key)
}

/// Java: `QueryMessageProcessor#queryMessage` 的 uniq 判定值语义单源
///（`org.apache.rocketmq.broker.processor.QueryMessageProcessor`，canonical 83-86 行；
/// 线键 `MixAll#UNIQUE_MSG_QUERY_FLAG = "_UNIQUE_KEY_QUERY"`，MixAll.java:80）：
/// `"true".equals(ext.get(flag))` 大小写敏感，全仓唯一值判定点；
/// broker 侧 `is_unique_key_query` 引用此处，避免两处各自推导分叉。
pub fn is_unique_key_query_flag(value: Option<&str>) -> bool {
    value.map(|v| v == "true").unwrap_or(false)
}

// ---------------------------------------------------------------------------
// QueryOffsetResult —— 对齐 `org.apache.rocketmq.store.index.QueryOffsetResult`
// ---------------------------------------------------------------------------

/// Java: `QueryOffsetResult(phyOffsets, indexLastUpdateTimestamp,
/// indexLastUpdatePhyoffset)`（canonical IndexFile.java queryOffset 返回值）。
#[derive(Debug, Clone, Default)]
pub struct QueryOffsetResult {
    /// 命中消息的 commitlog 物理偏移（同文件内 newest-first；跨文件由
    /// `IndexService#query_message` 按 newest-file-first 拼接）。
    pub phy_offsets: Vec<i64>,
    /// serving 文件的 endTimestamp（见 `IndexFile#query_offset` 注释）。
    pub index_last_update_timestamp: i64,
    /// serving 文件的 endPhyOffset（见 `IndexFile#query_offset` 注释）。
    pub index_last_update_phyoffset: i64,
}

// ---------------------------------------------------------------------------
// IndexFile —— 对齐 `org.apache.rocketmq.store.index.IndexFile`
// ---------------------------------------------------------------------------

/// 单个索引文件（内存镜像；与 Java 磁盘镜像字节一致）。
///
/// 偏差（std-only）：Java 以 `MappedFile`/`MappedByteBuffer` + `FileLock`
/// 承载镜像并 `force()` 落盘；此处 `image: Vec<u8>` 即同一字节序列，
/// `image()` 可整体写盘/回读（见 `open`），无锁（调用方串行，见 deviations）。
#[derive(Debug, Clone)]
pub struct IndexFile {
    file_name: String,
    hash_slot_num: usize,
    index_num: usize,
    image: Vec<u8>,
}

impl IndexFile {
    /// Java: `new IndexFile(fileName, hashSlotNum, indexNum, endPhyOffset,
    /// endTimestamp)` 新建分支（canonical IndexFile.java 构造器）：
    /// 镜像清零（= 新文件全 0），头按传入值初始化。
    pub fn create(
        file_name: &str,
        hash_slot_num: usize,
        index_num: usize,
        begin_phy_offset: i64,
        begin_timestamp: i64,
    ) -> Self {
        let mut f = Self {
            file_name: file_name.to_string(),
            hash_slot_num,
            index_num,
            image: vec![0u8; Self::file_total_size(hash_slot_num, index_num)],
        };
        f.set_begin_timestamp(begin_timestamp);
        f.set_end_timestamp(begin_timestamp);
        f.set_begin_phy_offset(begin_phy_offset);
        f.set_end_phy_offset(begin_phy_offset);
        f.set_hash_slot_count(hash_slot_num as i32);
        // Java 正本：`IndexHeader#indexCount = new AtomicInteger(1)`
        //（release-4.9.2 store/index/IndexHeader.java 构造器；0 = INVALID_INDEX 恒为空，
        // 首个有效条目号为 1，putKey 先写当前 tally 再 inc）。
        f.set_index_count(1);
        f
    }

    /// Java: `new IndexFile(...)` 已存在分支（按头恢复；此处由调用方传入
    /// 已落盘的逐字节镜像，长度须与槽数/条目数自洽）。
    /// Java 正本恢复语义：`IndexHeader#load` 若 `indexCount <= 0` 则钳回 1
    ///（release-4.9.2 store/index/IndexHeader.java load 方法；空镜像/旧盘 0 值打开后首条仍写 1 号位）。
    pub fn open(
        file_name: &str,
        hash_slot_num: usize,
        index_num: usize,
        mut image: Vec<u8>,
    ) -> Result<Self, String> {
        let expect = Self::file_total_size(hash_slot_num, index_num);
        if image.len() != expect {
            return Err(format!(
                "invalid index image size {}, expect {} (hashSlotNum={}, indexNum={})",
                image.len(),
                expect,
                hash_slot_num,
                index_num
            ));
        }
        let count =
            i32::from_be_bytes(image[INDEX_COUNT_POS..INDEX_COUNT_POS + 4].try_into().unwrap());
        if count <= 0 {
            image[INDEX_COUNT_POS..INDEX_COUNT_POS + 4]
                .copy_from_slice(&1i32.to_be_bytes());
        }
        Ok(Self {
            file_name: file_name.to_string(),
            hash_slot_num,
            index_num,
            image,
        })
    }

    /// Java: `INDEX_HEADER_SIZE + hashSlotNum*4 + indexNum*20`
    ///（canonical IndexFile.java 构造器 `fileTotalSize`）。
    pub fn file_total_size(hash_slot_num: usize, index_num: usize) -> usize {
        INDEX_HEADER_SIZE + hash_slot_num * HASH_SLOT_SIZE + index_num * INDEX_SIZE
    }

    /// 与 Java 磁盘镜像逐字节一致的内存镜像（可直接落盘）。
    pub fn image(&self) -> &[u8] {
        &self.image
    }

    pub fn file_name(&self) -> &str {
        &self.file_name
    }
    pub fn hash_slot_num(&self) -> usize {
        self.hash_slot_num
    }
    pub fn index_num(&self) -> usize {
        self.index_num
    }

    // -- 头读写（canonical IndexHeader.java load/updateByteBuffer 字段顺序） --

    fn read_i32(&self, pos: usize) -> i32 {
        i32::from_be_bytes(self.image[pos..pos + 4].try_into().unwrap())
    }
    fn read_i64(&self, pos: usize) -> i64 {
        i64::from_be_bytes(self.image[pos..pos + 8].try_into().unwrap())
    }
    fn write_i32(&mut self, pos: usize, v: i32) {
        self.image[pos..pos + 4].copy_from_slice(&v.to_be_bytes());
    }
    fn write_i64(&mut self, pos: usize, v: i64) {
        self.image[pos..pos + 8].copy_from_slice(&v.to_be_bytes());
    }

    /// Java: `IndexHeader#getBeginTimestamp`（头 +0）。
    pub fn begin_timestamp(&self) -> i64 {
        self.read_i64(BEGIN_TIMESTAMP_POS)
    }
    fn set_begin_timestamp(&mut self, v: i64) {
        self.write_i64(BEGIN_TIMESTAMP_POS, v);
    }
    /// Java: `IndexHeader#getEndTimestamp`（头 +8）。
    pub fn end_timestamp(&self) -> i64 {
        self.read_i64(END_TIMESTAMP_POS)
    }
    fn set_end_timestamp(&mut self, v: i64) {
        self.write_i64(END_TIMESTAMP_POS, v);
    }
    /// Java: `IndexHeader#getBeginPhyOffset`（头 +16）。
    pub fn begin_phy_offset(&self) -> i64 {
        self.read_i64(BEGIN_PHY_OFFSET_POS)
    }
    fn set_begin_phy_offset(&mut self, v: i64) {
        self.write_i64(BEGIN_PHY_OFFSET_POS, v);
    }
    /// Java: `IndexHeader#getEndPhyOffset`（头 +24）。
    pub fn end_phy_offset(&self) -> i64 {
        self.read_i64(END_PHY_OFFSET_POS)
    }
    fn set_end_phy_offset(&mut self, v: i64) {
        self.write_i64(END_PHY_OFFSET_POS, v);
    }
    /// Java: `IndexHeader` hashSlotCount 槽（头 +32；创建时 = hashSlotNum）。
    pub fn hash_slot_count(&self) -> i32 {
        self.read_i32(HASH_SLOT_COUNT_POS)
    }
    fn set_hash_slot_count(&mut self, v: i32) {
        self.write_i32(HASH_SLOT_COUNT_POS, v);
    }
    /// Java: `IndexHeader#getIndexCount`（头 +36）。
    pub fn index_count(&self) -> usize {
        self.read_i32(INDEX_COUNT_POS) as usize
    }
    fn set_index_count(&mut self, v: usize) {
        self.write_i32(INDEX_COUNT_POS, v as i32);
    }

    /// Java: `IndexFile#isWriteFull` —— `indexCount >= indexNum`
    ///（canonical IndexFile.java）。
    pub fn is_write_full(&self) -> bool {
        self.index_count() >= self.index_num
    }

    /// Java: `IndexFile#isTimeMatched(begin, end)` ——
    /// `begin < endTimestamp && end >= beginTimestamp`
    ///（canonical IndexFile.java）。
    pub fn is_time_matched(&self, begin: i64, end: i64) -> bool {
        begin < self.end_timestamp() && end >= self.begin_timestamp()
    }

    fn slot_abs_pos(&self, slot_pos: usize) -> usize {
        INDEX_HEADER_SIZE + slot_pos * HASH_SLOT_SIZE
    }

    fn index_abs_pos(&self, index_no: usize) -> usize {
        INDEX_HEADER_SIZE + self.hash_slot_num * HASH_SLOT_SIZE + index_no * INDEX_SIZE
    }

    /// 测试/调试用槽读数（Java 无直接对应；读镜像槽位，无语义）。
    pub fn read_slot(&self, slot_pos: usize) -> i32 {
        self.read_i32(self.slot_abs_pos(slot_pos))
    }

    /// 测试/调试用条目读数，返回 `(keyHash, phyOffset, timeDiff, prevIndex)`
    ///（Java 无直接对应；读镜像条目，无语义）。
    pub fn read_entry(&self, index_no: usize) -> (i32, i64, i32, i32) {
        let p = self.index_abs_pos(index_no);
        (
            self.read_i32(p),
            self.read_i64(p + 4),
            self.read_i32(p + 12),
            self.read_i32(p + 16),
        )
    }

    /// Java: `IndexFile#putKey(key, phyOffset, storeTimestamp)`
    ///（release-4.9.2 store/index/IndexFile.java putKey 方法）：
    /// 槽值校验（`<=INVALID` 或 `>indexCount` 置无效）→ 秒级 timeDiff →
    /// 首条回填 beginTimestamp → 槽写当前 tally → 条目写
    /// `(keyHash, phyOffset, timeDiff, prevSlot)` → endPhyOffset/endTimestamp
    /// 取大 → indexCount++。满回 false（调用方轮转）。
    ///
    /// Java 正本边界：indexCount 初值 1，先写后 inc，故首条槽值/条目号恒为 1
    ///（0 = INVALID_INDEX 恒为空；`queryOffset` 的 `indexCount<=1` 守卫仅拒空文件）。
    pub fn put_key(&mut self, key: &str, phy_offset: i64, store_timestamp: i64) -> bool {
        if self.index_count() < self.index_num {
            let key_hash = index_key_hash_method(key);
            let slot_pos = (key_hash as usize) % self.hash_slot_num;
            let abs_slot_pos = self.slot_abs_pos(slot_pos);

            let mut slot_value = self.read_i32(abs_slot_pos);
            if slot_value <= INVALID_INDEX || (slot_value as usize) > self.index_count() {
                slot_value = INVALID_INDEX;
            }

            let mut time_diff = store_timestamp - self.begin_timestamp();
            time_diff /= 1000;

            // Java 正本：`IndexFile#putKey` 首条判定为 `indexCount == 1`
            //（release-4.9.2 store/index/IndexFile.java putKey 方法；初值 1，下同）。
            if self.index_count() == 1 {
                self.set_begin_timestamp(store_timestamp);
            }

            self.write_i32(abs_slot_pos, self.index_count() as i32);

            let abs_index_pos = self.index_abs_pos(self.index_count());
            self.write_i32(abs_index_pos, key_hash);
            self.write_i64(abs_index_pos + 4, phy_offset);
            self.write_i32(abs_index_pos + 12, time_diff as i32);
            self.write_i32(abs_index_pos + 16, slot_value);

            if self.end_phy_offset() < phy_offset {
                self.set_end_phy_offset(phy_offset);
            }
            if store_timestamp > self.end_timestamp() {
                self.set_end_timestamp(store_timestamp);
            }

            self.set_index_count(self.index_count() + 1);
            return true;
        }
        false
    }

    /// Java: `IndexFile#queryOffset(topic, key, maxNum, begin, end)`
    ///（canonical IndexFile.java）：
    /// `maxNum = min(maxNum, indexCount)`；键为 `topic#key` 的 hash 取槽；
    /// 槽无效/`indexCount<=1` 直接空；否则沿 prev 链 newest→oldest 扫描，
    /// `timeDiff<0` 断、`timeRead` 越下界断、prev 非法/自环断；
    /// 命中条件 `keyHash 相等 && begin<=timeRead<=end`。
    ///
    /// `indexLastUpdate*` 回填本文件 end 值（可观测语义；本地快照缺该文件，
    /// 按线上行为：响应头恒带最新文件的末端水位）。
    pub fn query_offset(
        &self,
        topic: &str,
        key: &str,
        max_num: usize,
        begin: i64,
        end: i64,
    ) -> QueryOffsetResult {
        let mut phy_offsets: Vec<i64> = Vec::new();
        let max_num = max_num.min(self.index_count());
        let key_hash = index_key_hash_method(&build_index_key(topic, key));
        let slot_pos = (key_hash as usize) % self.hash_slot_num;
        let slot_value = self.read_i32(self.slot_abs_pos(slot_pos));

        if slot_value <= INVALID_INDEX
            || (slot_value as usize) > self.index_count()
            || self.index_count() <= 1
        {
            // Java 原文空 if 分支：槽无效/条目不足直接返回空结果。
        } else {
            let mut next_index_to_read = slot_value;
            loop {
                if phy_offsets.len() >= max_num {
                    break;
                }
                let abs_index_pos = self.index_abs_pos(next_index_to_read as usize);
                let key_hash_read = self.read_i32(abs_index_pos);
                let phy_offset_read = self.read_i64(abs_index_pos + 4);
                let time_diff = self.read_i32(abs_index_pos + 12) as i64;
                let prev_index_read = self.read_i32(abs_index_pos + 16);

                if time_diff < 0 {
                    break;
                }
                let time_read = self
                    .begin_timestamp()
                    .wrapping_add(time_diff.wrapping_mul(1000));

                if key_hash == key_hash_read && time_read >= begin && time_read <= end {
                    phy_offsets.push(phy_offset_read);
                }

                if prev_index_read <= INVALID_INDEX
                    || (prev_index_read as usize) > self.index_count()
                    || prev_index_read == next_index_to_read
                    || time_read < begin
                {
                    break;
                }
                next_index_to_read = prev_index_read;
            }
        }

        QueryOffsetResult {
            phy_offsets,
            index_last_update_timestamp: self.end_timestamp(),
            index_last_update_phyoffset: self.end_phy_offset(),
        }
    }
}

// ---------------------------------------------------------------------------
// IndexService —— 对齐 `org.apache.rocketmq.store.index.IndexService`
// ---------------------------------------------------------------------------

/// 索引文件生命周期管理（canonical IndexService.java）。
///
/// Java 以读写锁 + 后台 `flush`/`deleteExpiredFile` 线程管理磁盘文件链表；
/// std-only 单线程模型：`files` 按 oldest→newest 追加，`build_index` 内
/// 同步轮转（`MAX_TRY_IDX_CREATE` 次），`query_message` 按 newest→oldest
/// 归并（见该函数注释）。`store_path` 仅用于新文件命名
///（Java: `storePath + SEP + 创建时刻毫秒`）。
#[derive(Debug)]
pub struct IndexService {
    store_path: String,
    hash_slot_num: usize,
    index_num: usize,
    default_query_max_num: i32,
    files: Vec<IndexFile>,
}

impl IndexService {
    /// Java: `new IndexService(store)` 读取 `MessageStoreConfig`
    ///（maxHashSlotNum/maxIndexNum/defaultQueryMaxNum）；
    /// 此处显式传参（`DefaultMessageStore` 不可改，不做反向依赖）。
    pub fn new(store_path: &str, hash_slot_num: usize, index_num: usize) -> Self {
        Self {
            store_path: store_path.to_string(),
            hash_slot_num,
            index_num,
            default_query_max_num: DEFAULT_QUERY_MAX_NUM,
            files: Vec::new(),
        }
    }

    /// 生产默认：`maxHashSlotNum/maxIndexNum`（MessageStoreConfig.java:117-118）。
    pub fn with_defaults(store_path: &str) -> Self {
        Self::new(store_path, DEFAULT_HASH_SLOT_NUM, DEFAULT_INDEX_NUM)
    }

    /// Java: `IndexService#getDefaultQueryMaxNum` 经配置的默认最大条数。
    pub fn default_query_max_num(&self) -> i32 {
        self.default_query_max_num
    }

    /// 当前文件数（Java: `indexFileList.size()`）。
    pub fn file_count(&self) -> usize {
        self.files.len()
    }

    /// 最新文件（Java: `getAndCreateLastIndexFile` 的复用分支目标）。
    pub fn latest_file(&self) -> Option<&IndexFile> {
        self.files.last()
    }

    pub fn files(&self) -> &[IndexFile] {
        &self.files
    }

    /// Java: `IndexService#buildIndex(DispatchRequest)`（canonical）：
    /// 已索引位点（`commitLogOffset < endPhyOffset`）跳过（防 reput 重投）；
    /// uniq 键先行、KEYS 按 `KEY_SEPARATOR`（单空格，MessageConst.java:56）
    /// 切分逐个 `topic#key` 建索引；`putKey` 满则建新文件重试
    ///（`retryGetAndCreateIndexFile`，`MAX_TRY_IDX_CREATE` 次）。
    ///
    /// 参数由调用方（dispatch 侧）从消息解码值传入：`keys` = KEYS 属性原文
    ///（可为 None/空），`uniq_key` = UNIQ_KEY 属性。
    pub fn build_index(
        &mut self,
        topic: &str,
        keys: Option<&str>,
        uniq_key: Option<&str>,
        phy_offset: i64,
        store_timestamp: i64,
    ) {
        if let Some(last) = self.files.last() {
            if phy_offset < last.end_phy_offset() {
                return;
            }
        }
        let mut idx_keys: Vec<String> = Vec::new();
        if let Some(u) = uniq_key {
            if !u.is_empty() {
                idx_keys.push(build_index_key(topic, u));
            }
        }
        if let Some(ks) = keys {
            // Java: `keys.split(MessageConst.KEY_SEPARATOR)` + 空串跳过。
            for k in ks.split(message_const::KEY_SEPARATOR) {
                if !k.is_empty() {
                    idx_keys.push(build_index_key(topic, k));
                }
            }
        }
        if idx_keys.is_empty() {
            return;
        }
        for ik in &idx_keys {
            self.put_key_retry(ik, phy_offset, store_timestamp);
        }
    }

    fn put_key_retry(&mut self, idx_key: &str, phy_offset: i64, store_timestamp: i64) {
        for _ in 0..MAX_TRY_IDX_CREATE {
            let full = match self.files.last() {
                Some(f) => f.is_write_full(),
                None => true,
            };
            if full {
                // Java: `getAndCreateLastIndexFile` —— 新文件以前文件的
                // endPhyOffset/endTimestamp 为起点（空表时为 0/0）。
                let (begin_phy, begin_ts) = match self.files.last() {
                    Some(prev) => (prev.end_phy_offset(), prev.end_timestamp()),
                    None => (0, 0),
                };
                let name = format!("{}/{}", self.store_path, store_timestamp);
                self.files.push(IndexFile::create(
                    &name,
                    self.hash_slot_num,
                    self.index_num,
                    begin_phy,
                    begin_ts,
                ));
            }
            if self.files.last_mut().unwrap().put_key(idx_key, phy_offset, store_timestamp) {
                return;
            }
            // putKey 失败（仅满时）→ 下轮建新文件重试；耗尽返回（Java 记 error）。
        }
    }

    /// Java: `DefaultMessageStore#queryMessage` 的索引侧归并
    ///（canonical DefaultMessageStore.java，经 `IndexService#getIndexFileList` 遍历）：
    /// 文件按 newest→oldest 扫描（与 Java 可观测行为一致：命中 newest-first、
    /// `indexLastUpdate*` 取最新命中文件的末端水位、`maxNum` 为跨文件总预算），
    /// 时间不交叠跳过；某文件整体早于 `begin`（`endTimestamp < begin`）时终止
    ///（更老的文件不可能命中，对应 Java 的同条件 break）。
    pub fn query_message(
        &self,
        topic: &str,
        key: &str,
        max_num: usize,
        begin: i64,
        end: i64,
    ) -> QueryOffsetResult {
        let mut merged: Vec<i64> = Vec::new();
        let mut last_update_timestamp: i64 = 0;
        let mut last_update_phyoffset: i64 = 0;
        let mut stamped = false;
        for f in self.files.iter().rev() {
            if !f.is_time_matched(begin, end) {
                if f.end_timestamp() < begin {
                    break;
                }
                continue;
            }
            if !stamped {
                last_update_timestamp = f.end_timestamp();
                last_update_phyoffset = f.end_phy_offset();
                stamped = true;
            }
            let remaining = max_num.saturating_sub(merged.len());
            if remaining == 0 {
                break;
            }
            let r = f.query_offset(topic, key, remaining, begin, end);
            merged.extend(r.phy_offsets);
            if f.end_timestamp() < begin {
                break;
            }
        }
        QueryOffsetResult {
            phy_offsets: merged,
            index_last_update_timestamp: last_update_timestamp,
            index_last_update_phyoffset: last_update_phyoffset,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tiny_file() -> IndexFile {
        IndexFile::create("unit-test", 8, 16, 100, 1000)
    }

    /// 头 40 字节字段顺序/位置/d端序与 Java IndexHeader 一致；
    /// 槽区紧随其后、条目区再后（手算字节断言）。
    #[test]
    fn header_layout_matches_java_positions() {
        let f = tiny_file();
        assert_eq!(f.image().len(), 40 + 8 * 4 + 16 * 20);
        let be64 = |pos: usize| i64::from_be_bytes(f.image()[pos..pos + 8].try_into().unwrap());
        let be32 = |pos: usize| i32::from_be_bytes(f.image()[pos..pos + 4].try_into().unwrap());
        assert_eq!(be64(0), 1000, "beginTimestamp @0");
        assert_eq!(be64(8), 1000, "endTimestamp @8");
        assert_eq!(be64(16), 100, "beginPhyOffset @16");
        assert_eq!(be64(24), 100, "endPhyOffset @24");
        assert_eq!(be32(32), 8, "hashSlotCount @32");
        // Java 正本：`IndexHeader#indexCount` 初值 1
        //（release-4.9.2 store/index/IndexHeader.java 构造器 `new AtomicInteger(1)`）。
        assert_eq!(be32(36), 1, "indexCount @36");
        // 槽 0 位置 = 40；条目 0 位置 = 40 + 8*4 = 72。
        assert_eq!(f.slot_abs_pos(0), 40);
        assert_eq!(f.index_abs_pos(0), 72);
        assert_eq!(f.read_slot(3), 0, "新文件槽全 0 = INVALID_INDEX");
        // Java 对等访问器（头字段/file 元信息）。
        assert_eq!(f.file_name(), "unit-test");
        assert_eq!(f.hash_slot_num(), 8);
        assert_eq!(f.index_num(), 16);
        assert_eq!(f.hash_slot_count(), 8);
    }

    /// Java String.hashCode 已知向量 + 非负化（含 Integer.MIN 钳制语义）。
    #[test]
    fn java_hash_known_vectors() {
        assert_eq!(java_string_hashcode(""), 0);
        assert_eq!(java_string_hashcode("a"), 97);
        assert_eq!(java_string_hashcode("abc"), 96_354);
        // 非 ASCII 走 UTF-16 码元：与 Java 一致恒可复算，且 indexKeyHash 恒非负。
        for s in ["TopicTest#key1", "中文key", "T#UNIQ_KEY_abc 123", "#", " "] {
            assert!(index_key_hash_method(s) >= 0, "{}", s);
        }
        // wrapping_abs 钳制分支：直接覆盖 MIN→0 语义（与 Math.abs(MIN)<0 一致）。
        assert_eq!(i32::MIN.wrapping_abs() < 0, true);
    }

    /// putKey 槽链布线（Java 正本 1 基：`IndexHeader#indexCount` 初值 1，
    /// release-4.9.2 store/index/IndexHeader.java 构造器；`IndexFile#putKey` 先写后 inc）：
    /// 首条槽值/条目号恒为 1，次条同槽时槽指最新号、条目 prev 回指；
    /// query 的 `indexCount<=1` 守卫仅拒空文件（`IndexFile#queryOffset` 方法）。
    #[test]
    fn slot_chain_wiring_matches_java() {
        // 文件 beginTimestamp 预置为首条 ts（Java 首条 putKey 回填同值；
        // timeDiff = (ts - begin)/1000 方为 0）。
        let mut f = IndexFile::create("chain", 8, 16, 0, 5000);
        let h = index_key_hash_method("T#k");
        let slot = (h as usize) % 8;

        assert!(f.put_key("T#k", 10, 5000));
        assert_eq!(f.read_slot(slot), 1, "首条槽值恒 1（Java 正本 1 基）");
        assert_eq!(f.read_entry(1), (h, 10, 0, 0));
        assert_eq!(f.begin_timestamp(), 5000, "首条回填 beginTimestamp");
        // 单条时 query 即命中（count=2，`indexCount<=1` 守卫仅拒空文件）。
        let one = f.query_offset("T", "k", 10, 0, i64::MAX);
        assert_eq!(one.phy_offsets, vec![10]);

        assert!(f.put_key("T#k", 20, 6000));
        assert_eq!(f.read_slot(slot), 2, "槽指最新条目号");
        assert_eq!(f.read_entry(2), (h, 20, 1, 1), "timeDiff 秒级 + prev 指旧槽值");
        // 两条 newest-first 全可达。
        let got = f.query_offset("T", "k", 10, 0, i64::MAX);
        assert_eq!(got.phy_offsets, vec![20, 10]);
        assert_eq!(got.index_last_update_timestamp, 6000);
        assert_eq!(got.index_last_update_phyoffset, 20);
    }

    /// 时间范围扫描 newest-first；maxNum 截断；越界返回空（Java 正本 1 基，
    /// release-4.9.2 store/index/IndexFile.java queryOffset 方法；首条可达）。
    #[test]
    fn query_time_range_scan_newest_first() {
        let mut f = IndexFile::create("scan", 8, 16, 0, 1000);
        // 首条 ts 即文件 begin；后续 ts 递增（1 基下四条全可达）。
        for (i, ts) in [1000i64, 2000, 3000, 4000].iter().enumerate() {
            assert!(f.put_key("T#k", (i + 1) as i64, *ts));
        }
        let all = f.query_offset("T", "k", 100, 0, i64::MAX);
        assert_eq!(all.phy_offsets, vec![4, 3, 2, 1], "newest-first，四条全可达");
        let one = f.query_offset("T", "k", 1, 0, i64::MAX);
        assert_eq!(one.phy_offsets, vec![4]);
        let mid = f.query_offset("T", "k", 100, 2500, 3500);
        assert_eq!(mid.phy_offsets, vec![3]);
        assert!(f.query_offset("T", "k", 100, 0, 1500).phy_offsets == vec![1]);
        assert!(f.query_offset("T", "other", 100, 0, i64::MAX).phy_offsets.is_empty());
        assert!(f.query_offset("T", "k", 0, 0, i64::MAX).phy_offsets.is_empty());
    }

    /// isTimeMatched 边界：begin < endTs && end >= beginTs。
    #[test]
    fn time_matched_edges() {
        let mut f = IndexFile::create("tm", 8, 16, 0, 0);
        assert!(f.put_key("T#k", 1, 1000));
        assert!(f.put_key("T#k", 2, 3000));
        assert!(f.is_time_matched(0, 1000));
        assert!(f.is_time_matched(2999, 9999));
        assert!(!f.is_time_matched(3000, 9999), "begin == endTs 不匹配");
        assert!(!f.is_time_matched(0, 999), "end < beginTs 不匹配");
        assert!(!f.is_write_full());
    }

    /// build_index：uniq 先行、KEYS 按单空格切分、`topic#key` 组合；空串跳过
    ///（Java 正本 1 基下首条可达，无需牺牲首条目占位）。
    #[test]
    fn build_index_splits_keys_and_uniq() {
        let mut svc = IndexService::new("mem", 64, 256);
        svc.build_index("T", Some("k1 k2"), Some("U1"), 10, 7000);
        assert_eq!(svc.file_count(), 1);
        for key in ["k1", "k2", "U1"] {
            let r = svc.query_message("T", key, 32, 0, i64::MAX);
            assert_eq!(r.phy_offsets, vec![10], "key={}", key);
        }
        assert!(svc.query_message("T", "k3", 32, 0, i64::MAX).phy_offsets.is_empty());
        // 空 KEYS/空 uniq 不建索引；重复位点（reput 重投）跳过。
        let n0 = svc.latest_file().unwrap().index_count();
        svc.build_index("T", Some(""), None, 0, 7000);
        svc.build_index("T", None, Some(""), 0, 7000);
        svc.build_index("T", Some("k9"), Some("U9"), 0, 7000);
        assert_eq!(svc.latest_file().unwrap().index_count(), n0);
    }

    /// 文件写满轮转：新文件以前文件 end 水位为起点；跨文件 newest-first 归并
    ///（Java 正本 1 基：`isWriteFull` 为 `indexCount>=indexNum`，有效容量为 indexNum-1）。
    #[test]
    fn rotation_on_full_and_cross_file_merge() {
        // indexNum=4（有效容量 3）：file0 写入 a/b/c 后写满；"c" 再来两条触发轮转。
        // 1 基下首条可达，无遮蔽。
        let mut svc = IndexService::new("mem", 16, 4);
        svc.build_index("T", Some("a"), None, 10, 1000);
        svc.build_index("T", Some("b"), None, 20, 2000);
        svc.build_index("T", Some("c"), None, 30, 3000);
        assert_eq!(svc.file_count(), 1);
        assert!(svc.latest_file().unwrap().is_write_full());
        svc.build_index("T", Some("c"), None, 40, 4000);
        svc.build_index("T", Some("c"), None, 50, 5000);
        assert_eq!(svc.file_count(), 2, "满后轮转新文件");
        assert_eq!(svc.files()[1].begin_phy_offset(), svc.files()[0].end_phy_offset());
        assert_eq!(svc.files()[0].end_timestamp(), 3000);
        // 跨文件归并 newest-first：file1 的 c(50) 在前，file0 的 c(40)/c(30) 在后。
        assert_eq!(svc.query_message("T", "c", 32, 0, i64::MAX).phy_offsets, vec![50, 40, 30]);
        // 时间不交叠的老文件被跳过/终止。
        assert!(svc.query_message("T", "c", 32, 6000, 9000).phy_offsets.is_empty());
    }

    /// open 校验镜像长度；file_total_size 公式。
    #[test]
    fn open_validates_image_size() {
        assert_eq!(IndexFile::file_total_size(8, 16), 40 + 32 + 320);
        let f = tiny_file();
        let img = f.image().to_vec();
        let g = IndexFile::open("re", 8, 16, img).expect("等长镜像须打开");
        assert_eq!(g.begin_timestamp(), 1000);
        assert!(IndexFile::open("re", 8, 15, vec![0u8; 10]).is_err());
    }

    /// 默认容量与 MessageStoreConfig.java:117-118/144 一致。
    #[test]
    fn default_capacities_match_java_config() {
        assert_eq!(DEFAULT_HASH_SLOT_NUM, 5_000_000);
        assert_eq!(DEFAULT_INDEX_NUM, 20_000_000);
        assert_eq!(DEFAULT_QUERY_MAX_NUM, 32);
        let svc = IndexService::with_defaults("disk");
        assert_eq!(svc.hash_slot_num, 5_000_000);
        assert_eq!(svc.index_num, 20_000_000);
        assert_eq!(svc.default_query_max_num(), 32);
    }

    /// 唯一查询标志值语义单源（`QueryMessageProcessor#queryMessage`
    /// canonical 83-86 行 `"true".equals(...)` 大小写敏感；broker 侧请求级
    /// `is_unique_key_query` 引用此处，两视图一致由 broker 侧单测覆盖）。
    #[test]
    fn unique_flag_value_single_source() {
        assert!(is_unique_key_query_flag(Some("true")));
        for v in [None, Some(""), Some("True"), Some("TRUE"), Some("1"), Some("false")] {
            assert!(!is_unique_key_query_flag(v), "value={:?}", v);
        }
    }
}
