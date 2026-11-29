//! ConsumeQueue —— 1:1 对齐 `org.apache.rocketmq.store.ConsumeQueue`
//!
//! RocketMQ 的读写路径分离设计：`CommitLog` 是所有 Topic 共享的物理日志，
//! `ConsumeQueue` 是单个 (topic, queueId) 的逻辑索引。Broker 内的
//! ReputMessageService（Java 版同名服务）扫描 CommitLog，把每条消息的
//! `(CommitLog 物理偏移, 消息大小, TagsCode)` 以 20 字节单元写入对应队列的
//! ConsumeQueue；消费者按 topic + queueId + queueOffset 顺序读索引，再回
//! CommitLog 取消息体。
//!
//! 目录布局（与 Java 版一致）：
//! `<storePathRootDir>/consumequeue/<topic>/<queueId>/`，
//! 文件名是 20 位零填充的**全局字节偏移**（Java: MappedFileQueue 文件命名）。
//!
//! 索引单元（Java: ConsumeQueue.CQ_STORE_UNIT_SIZE = 20 字节，大端）：
//!
//! | 字段             | 类型   | 单元内偏移 |
//! |------------------|--------|-----------|
//! | COMMITLOG_OFFSET | int64  | 0         |
//! | SIZE             | int32  | 8         |
//! | TAGSCODE_HASH    | int64  | 12        |
//!
//! 单个索引文件容纳 `MessageStoreConfig.mapped_file_size_consume_queue`
//! （Java 默认 300000）个单元，即 300000 * 20 = 6MB
//! （Java: DefaultMessageStore 中 `mappedFileSize = mappedFileSizeConsumeQueue
//! * CQ_STORE_UNIT_SIZE`，文件字节数必须是 20 的倍数，索引单元永不跨文件）。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};

use super::commit_log::MessageStoreConfig;
use super::mapped_file_queue::MappedFileQueue;
use crate::common::message::{get_i32, get_i64, put_i32, put_i64};

/// Java: ConsumeQueue.CQ_STORE_UNIT_SIZE —— 一个索引单元 20 字节
/// （i64 物理偏移 + i32 消息大小 + i64 TagsCode 哈希，大端）。
pub const UNIT_SIZE: usize = 20;

/// Java: `ConsumeQueueExt.MAX_ADDR`（`ConsumeQueueExt.java:55`，
/// `Integer.MIN_VALUE - 1L` = -2147483649）—— ext 地址判定阈值；
/// `isExtAddr(tagsCode)` = `tagsCode <= MAX_ADDR`（:98-99 行）。
pub const EXT_ADDR_MAX: i64 = i32::MIN as i64 - 1;

/// Java: org.apache.rocketmq.store.ConsumeQueue
///
/// 每个 (topic, queueId) 一个实例（Java: DefaultMessageStore#consumeQueueTable
/// 中 `ConcurrentMap<String topic, ConcurrentMap<Integer, ConsumeQueue>>` 的叶子）。
pub struct ConsumeQueue {
    /// Java: ConsumeQueue#topic
    topic: String,
    /// Java: ConsumeQueue#queueId
    queue_id: i32,
    /// 队列目录 = `<root>/consumequeue/<topic>/<queueId>`（Java: ConsumeQueue#storePath，
    /// 由 StorePathConfigHelper.getStorePathConsumeQueue(root) + topic + queueId 拼出）
    store_path: PathBuf,
    /// Java: ConsumeQueue#mappedFileQueue —— 索引文件队列
    mapped_file_queue: MappedFileQueue,
    /// Java: ConsumeQueue#minLogicOffset —— 逻辑最小字节偏移（volatile long）
    /// （deleteExpiredFile / correctMinOffset 推进；删文件前恒 0）。
    /// `&self` 方法需推进，故用原子量（对齐 Java volatile 语义）。
    min_logic_offset: AtomicI64,
    /// Java: ConsumeQueue#mappedFileSize —— 单索引文件字节数
    /// （rollNextFile 计算文件内单元数用；= units_per_file * UNIT_SIZE）。
    units_per_file: usize,
}

impl ConsumeQueue {
    /// Java: ConsumeQueue#ConsumeQueue(topic, queueId, storePath, ...)
    ///
    /// `store_path_root` 即 MessageStoreConfig.storePathRootDir；队列目录取
    /// `<root>/consumequeue/<topic>/<queueId>`（Java:
    /// StorePathConfigHelper.getStorePathConsumeQueue(root) 下挂 topic/queueId，
    /// 等价于 `MessageStoreConfig#consume_queue_store_path()`）。
    /// 单文件字节数 = mapped_file_size_consume_queue * UNIT_SIZE。
    pub fn new(
        topic: &str,
        queue_id: i32,
        store_path_root: impl AsRef<Path>,
        config: MessageStoreConfig,
    ) -> Self {
        let queue_dir = store_path_root
            .as_ref()
            .join("consumequeue")
            .join(topic)
            .join(queue_id.to_string());
        // 防呆：0 单元会产生 0 字节文件，使偏移定位退化（Java 版默认 300000）
        let units_per_file = config.mapped_file_size_consume_queue.max(1);
        let mapped_file_queue = MappedFileQueue::new(&queue_dir, units_per_file * UNIT_SIZE);
        Self {
            topic: topic.to_string(),
            queue_id,
            store_path: queue_dir,
            mapped_file_queue,
            min_logic_offset: AtomicI64::new(0),
            units_per_file,
        }
    }

    /// Java: ConsumeQueue#getTopic()
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Java: ConsumeQueue#getQueueId()
    pub fn queue_id(&self) -> i32 {
        self.queue_id
    }

    /// Java: ConsumeQueue#load() —— 启动时从磁盘加载既有索引文件。
    ///
    /// Java 版返回 boolean；Rust 版沿用 MappedFileQueue::load 的
    /// `io::Result<usize>`（加载到的文件数）。目录不存在（首次启动）视为空仓库，
    /// 对应 Java 版 `dir.listFiles() == null` 时直接返回成功的语义。
    pub fn load(&self) -> std::io::Result<usize> {
        if !self.store_path.exists() {
            return Ok(0);
        }
        self.mapped_file_queue.load()
    }

    /// Java: ConsumeQueue#recover() —— 启动恢复：校验索引单元、截掉脏数据、恢复写入游标。
    ///
    /// 与 Java 版 DefaultMessageStore 的启动序列一致：load() 之后调用。
    /// 1. 只检查最后 3 个文件（Java 同款优化，更早的文件按顺序写视为完整）；
    /// 2. 逐单元校验 `(physOffset >= 0 && size > 0)`（Java recover 的合法性判据），
    ///    遇到首个非法单元即认定其后都是崩溃残留的脏数据；
    /// 3. truncateDirtyFiles 截到合法边界；
    /// 4. 恢复末文件 wrotePosition —— Java 版由 truncateDirtyFiles 内部
    ///    `setWrotePosition(offset % fileSize)` 完成；Rust 版 MappedFile 未暴露
    ///    setWrotePosition，这里把合法前缀读出来后**原位 append 回去**等价恢复游标
    ///    （写回字节与盘上完全一致，仅推进 wrotePosition），恢复后续写不会覆盖旧数据。
    pub fn recover(&self) {
        let from = self.mapped_file_queue.get_files().len().saturating_sub(3);
        let boundary = self.scan_valid_boundary(None, from);
        self.truncate_to_boundary(boundary);
    }

    /// Java: ConsumeQueue#putMessagePositionIndex(DispatchRequest)
    ///
    /// Java 版接收 ReputMessageService 分发的 DispatchRequest；此处按扁平参数
    /// `(tags_code, phys_offset, phys_size)` 接收 DispatchRequest 的
    /// tagsCode / commitLogOffset / size 三个字段。
    ///
    /// 写入一个 20 字节单元：COMMITLOG_OFFSET(i64be) + SIZE(i32be) + TAGSCODE(i64be)。
    /// Java 版由 putMessagePositionIndexWrapper 最多重试 30 次；单元放不下时
    /// （文件字节数是 20 的倍数 ⟹ 末文件恰好写满）按偏移滚动新文件后重试。
    /// 返回是否写入成功（Java 版返回 boolean）。
    pub fn put_message_position_index(
        &self,
        tags_code: i64,
        phys_offset: i64,
        phys_size: i32,
    ) -> bool {
        let mut unit = Vec::with_capacity(UNIT_SIZE);
        put_i64(&mut unit, phys_offset); // COMMITLOG_OFFSET
        put_i32(&mut unit, phys_size); // SIZE
        put_i64(&mut unit, tags_code); // TAGSCODE_HASH

        // Java: putMessagePositionIndexWrapper 的 30 次重试循环
        for _ in 0..30 {
            // Java: getLastMappedFile(expectLogicOffset) —— 当前队列字节偏移
            let byte_offset = self.mapped_file_queue.get_max_offset();
            let mf = match self
                .mapped_file_queue
                .get_last_mapped_file_by_offset(byte_offset, true)
            {
                Some(f) => f,
                None => return false,
            };
            if mf.wrote_position() + UNIT_SIZE <= mf.file_size() {
                if !mf.append(&unit) {
                    return false;
                }
                // 简化版同步 flush（Java 版由 FlushConsumeQueueService 异步刷盘）
                mf.flush(0);
                return true;
            }
            // 单元放不下：末文件恰好写满 → 定位下一文件起始偏移触发滚动
            // （Java: getLastMappedFile 内部 isFull 分支）
            let next = mf.file_from_offset + mf.file_size() as i64;
            self.mapped_file_queue.get_last_mapped_file_by_offset(next, true);
        }
        false
    }

    /// Java: ConsumeQueue#getIndexBuffer(long startIndex)
    ///
    /// `queue_offset` 是队列逻辑偏移（单元序号），单元字节偏移 = queue_offset * UNIT_SIZE。
    /// 返回 (COMMITLOG_OFFSET, SIZE, TAGSCODE)；未命中返回 None（Java 版返回 null）。
    ///
    /// Java 版 selectMappedBuffer 以 wrotePosition 为读上界。Rust 版 wrotePosition
    /// 有两种形态：在写 / recover 后（>0，可信），以及 load() 后尚未恢复（==0，盘上
    /// 内容才是事实）。因此校验规则为：
    /// - wrotePosition > 0：单元必须完整落在写入边界内（截断掉的脏单元不可读，同 Java）；
    /// - wrotePosition == 0：按盘上内容做合法性校验
    ///   `(physOffset >= 0 && size > 0)`（与 Java recover 同款判据，未写区域是 0）。
    pub fn get_index_buffer(&self, queue_offset: i64) -> Option<(i64, i32, i64)> {
        if queue_offset < 0 {
            return None;
        }
        let byte_offset = queue_offset * UNIT_SIZE as i64;
        // Java: ConsumeQueue#getIndexBuffer 491-502 行：
        // `if (offset >= this.getMinLogicOffset())` —— 已删除区间不可读。
        if byte_offset < self.min_logic_offset.load(Ordering::SeqCst) {
            return None;
        }
        let files = self.mapped_file_queue.get_files();
        let f = files.iter().find(|f| {
            byte_offset >= f.file_from_offset
                && byte_offset < f.file_from_offset + f.file_size() as i64
        })?;
        // 单元必须完整落在该文件内（文件大小是 20 的倍数，天然满足）
        let pos = (byte_offset - f.file_from_offset) as usize;
        if f.wrote_position() > 0 && pos + UNIT_SIZE > f.wrote_position() {
            return None;
        }
        let unit = f.read_bytes(pos, UNIT_SIZE).ok()?;
        let phys_offset = get_i64(&unit, 0);
        let phys_size = get_i32(&unit, 8);
        let tags_code = get_i64(&unit, 12);
        if phys_offset >= 0 && phys_size > 0 {
            Some((phys_offset, phys_size, tags_code))
        } else {
            None
        }
    }

    /// Java: ConsumeQueue#getIndexBuffer(startIndex) 返回的
    /// `SelectMappedBufferResult`（`MappedFile.java:407-421` 单参形态）——
    /// 从 startIndex 起到该文件读边界（`getReadPosition()`）的**连续 buffer**，
    /// size = readPosition − pos。321 `queryConsumeQueue` 以
    /// `count * CQ_STORE_UNIT_SIZE` 截读多个单元（Java 循环以 buffer 实际
    /// size 封顶）。
    ///
    /// Rust 投影：返回该文件内自 pos 起可读的**全部单元**（对齐单参
    /// selectMappedBuffer 的 `readPosition - pos` 读边界；写态上界
    /// wrotePosition、load 后零写态按盘上合法单元判），逐单元
    /// `(COMMITLOG_OFFSET, SIZE, TAGSCODE)`。起始判定同
    /// [`Self::get_index_buffer`]（`startIndex >= 0` + min_logic_offset 门 +
    /// 起始文件定位；定位不到 → None，Java 同回 null）。
    pub fn get_index_buffer_slice(&self, start_index: i64) -> Vec<(i64, i32, i64)> {
        if start_index < 0 {
            return Vec::new();
        }
        let byte_offset = start_index * UNIT_SIZE as i64;
        // Java 497 行：`offset >= getMinLogicOffset()` —— 已删除区间不可读。
        if byte_offset < self.min_logic_offset.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let files = self.mapped_file_queue.get_files();
        let Some(f) = files.iter().find(|f| {
            byte_offset >= f.file_from_offset
                && byte_offset < f.file_from_offset + f.file_size() as i64
        }) else {
            return Vec::new();
        };
        let pos = (byte_offset - f.file_from_offset) as usize;
        // Java: selectMappedBuffer(pos) 单参形态 `pos < readPosition && pos >= 0`
        // —— pos 越过读边界（文件内无已写单元）回 null（此处空 Vec）。
        let read_end = if f.wrote_position() > 0 {
            f.wrote_position()
        } else {
            // load 后零写态：读边界按盘上满文件计（合法单元由下方判据过滤）。
            f.file_size()
        };
        if pos >= read_end {
            return Vec::new();
        }
        let mut units = Vec::new();
        let mut cur = pos;
        while cur + UNIT_SIZE <= read_end {
            let Ok(unit) = f.read_bytes(cur, UNIT_SIZE) else {
                break;
            };
            let phys_offset = get_i64(&unit, 0);
            let phys_size = get_i32(&unit, 8);
            let tags_code = get_i64(&unit, 12);
            if phys_offset < 0 || phys_size <= 0 {
                // 未写区域（全 0）或脏单元：Java recover 判据同款，到此为止
                //（selectMappedBuffer 的 buffer 只含已写内容，越界读为 0 填充，
                // 而循环侧由 count 截断；此处取"合法前缀"最贴近读边界语义）。
                break;
            }
            units.push((phys_offset, phys_size, tags_code));
            cur += UNIT_SIZE;
        }
        units
    }

    /// Java: ConsumeQueue#getMaxOffsetInQueue() —— 已写入的索引单元数。
    ///
    /// 注意（与 Java 一致）：重启后须先 load() + recover() 恢复游标，
    /// 否则该值不可信。
    pub fn max_offset_in_queue(&self) -> i64 {
        self.mapped_file_queue.get_max_offset() / UNIT_SIZE as i64
    }

    /// Java: ConsumeQueue#getLastOffset()（:294-310 行）—— 末文件自
    /// `wrotePosition - CQ_STORE_UNIT_SIZE`（箝 0）起**回退扫描**，
    /// 首个合法单元（`offset >= 0 && size > 0`）的 `offset + size` 即
    /// lastOffset；无文件 / 无合法单元 → -1。cleanExpiredConsumerQueue
    ///（306）以此判定"CQ 记录的 commitlog 尾是否早于 commitlog 下界"
    ///（早于 → 整队列销毁）。
    ///
    /// Rust 投影：末文件定位（`get_files().last()`）+ 自末单元向前逐单元
    /// 校验合法判据（同 Java `recover` 判据），跳过未写区域（全 0）与脏单元
    /// 直至命中首个合法单元。Java 原文是**从 wrotePosition 向前顺序读**
    ///（`byteBuffer.position(position)` 后正序循环），Rust 版 wrotePosition
    /// 两形态（写态 >0 可信 / load 后 ==0 盘上为事实）：写态自
    /// `wrotePosition - UNIT_SIZE` 起扫（与 Java 起点同款，O(1) 命中末单元）；
    /// load 后 wrotePosition==0 则自文件尾全量回退（max_physic_offset 同款）——
    /// 命中的单元即 wrotePosition 前最后一个合法单元。
    pub fn get_last_offset(&self) -> i64 {
        let files = self.mapped_file_queue.get_files();
        let Some(last) = files.last() else {
            return -1;
        };
        let wrote = last.wrote_position();
        let start = if wrote > 0 { wrote } else { last.file_size() };
        let mut pos = start.saturating_sub(UNIT_SIZE);
        loop {
            let Ok(unit) = last.read_bytes(pos, UNIT_SIZE) else {
                return -1;
            };
            let offset_py = get_i64(&unit, 0);
            let size_py = get_i32(&unit, 8);
            if offset_py >= 0 && size_py > 0 {
                return offset_py + size_py as i64;
            }
            if pos == 0 {
                return -1;
            }
            pos = pos.saturating_sub(UNIT_SIZE);
        }
    }

    /// Java: ConsumeQueue#getMinOffsetInQueue()（getMinLogicOffset/UNIT_SIZE）
    ///
    /// 真实语义（对齐 Java 375-377 行）：`minLogicOffset` 字节偏移除以单元数；
    /// `correctMinOffset`（过期删除 / 重启恢复时）推进它；无删除路径时恒 0。
    pub fn min_offset_in_queue(&self) -> i64 {
        self.min_logic_offset.load(Ordering::SeqCst) / UNIT_SIZE as i64
    }

    /// Java: ConsumeQueue#correctMinOffset(long phyMinOffset)（339-373 行）
    ///
    /// 在首个索引文件中顺序扫描，首个 `offsetPy >= phyMinOffset` 的单元位置
    /// 即新的 `minLogicOffset`（`fileFromOffset + i`）。找不到则保持原值
    /// （Java 同款：循环走完不命中就不改）。
    ///
    /// 由过期删除（deleteExpiredFile）与启动恢复
    /// （DefaultMessageStore#recoverTopicQueueTable 1453 行）调用。
    pub fn correct_min_offset(&self, phy_min_offset: i64) {
        let files = self.mapped_file_queue.get_files();
        let Some(first) = files.first() else {
            return;
        };
        let size = first.file_size();
        let mut pos = 0usize;
        while pos + UNIT_SIZE <= size {
            let unit = match first.read_bytes(pos, UNIT_SIZE) {
                Ok(u) => u,
                Err(_) => return,
            };
            let offset_py = get_i64(&unit, 0);
            if offset_py >= phy_min_offset {
                self.min_logic_offset
                    .store(first.file_from_offset + pos as i64, Ordering::SeqCst);
                return;
            }
            pos += UNIT_SIZE;
        }
        // 首文件无一单元满足（全早于 phyMinOffset）—— Java 同款保持原值。
    }

    /// Java: ConsumeQueue#rollNextFile(long index)（526-530 行）
    ///
    /// `index + totalUnitsInFile - index % totalUnitsInFile`
    /// （index 为逻辑队列偏移；totalUnitsInFile = 单文件字节数 / 20）。
    /// getMessage 索引越界（OFFSET_FOUND_NULL）时 nextBeginOffset 跳到下个文件头。
    pub fn roll_next_file(&self, index: i64) -> i64 {
        let total = self.units_per_file.max(1) as i64;
        index + total - index % total
    }

    /// Java: ConsumeQueue#getOffsetInQueueByTime(long timestamp)（155-222 行）
    ///
    /// 按 `storeTimestamp` 在逻辑队列上二分，返回最接近时间戳的队列偏移。
    /// 偏差 1（文件预选省略）：Java 先按 `MappedFile#getMappedFileByTime`
    /// 选文件再在文件内二分；std-only 版无文件时间索引（MappedFile 未记录
    /// 时间戳），改为在 `[minOffset, maxOffset)` 全局逻辑区间直接二分，
    /// 比较器与最近邻回退规则与 Java 循环体一致。
    /// 偏差 2（commitlog 下界跳过省略）：Java 对 `phyOffset < minPhysicOffset`
    /// 的单元按"偏小"继续；本移植 commitlog 无截断下界，
    /// `store_time_of` 返回 None（索引悬空）时按 Java `storeTime < 0 → return 0` 处理。
    pub fn get_offset_in_queue_by_time(
        &self,
        timestamp: i64,
        store_time_of: impl Fn(i64, i32) -> Option<i64>,
    ) -> i64 {
        let min = self.min_offset_in_queue();
        let max = self.max_offset_in_queue();
        if max <= min {
            return 0;
        }
        let mut low = min;
        let mut high = max - 1;
        let mut target: i64 = -1;
        let mut left_offset: i64 = -1;
        let mut right_offset: i64 = -1;
        let mut left_value: i64 = -1;
        let mut right_value: i64 = -1;
        while high >= low {
            let mid = (low + high) / 2;
            let Some((phy_offset, phy_size, _tags)) = self.get_index_buffer(mid) else {
                return 0;
            };
            let Some(store_time) = store_time_of(phy_offset, phy_size) else {
                return 0;
            };
            if store_time == timestamp {
                target = mid;
                break;
            } else if store_time > timestamp {
                high = mid - 1;
                right_offset = mid;
                right_value = store_time;
            } else {
                low = mid + 1;
                left_offset = mid;
                left_value = store_time;
            }
        }
        if target != -1 {
            return target;
        }
        if left_value == -1 {
            return right_offset;
        }
        if right_value == -1 {
            return left_offset;
        }
        if (timestamp - left_value).abs() > (right_value - timestamp).abs() {
            right_offset
        } else {
            left_offset
        }
    }

    /// Java: ConsumeQueue#deleteExpiredFile(long offset)（333-337 行）——
    /// `mappedFileQueue.deleteExpiredFileByOffset(offset, CQ_STORE_UNIT_SIZE)`
    /// 删过期文件后 `correctMinOffset(offset)` 推进逻辑下界。返回删除文件数。
    pub fn delete_expired_file(&self, offset: i64) -> i32 {
        let cnt = self
            .mapped_file_queue
            .delete_expired_file_by_offset(offset, UNIT_SIZE);
        self.correct_min_offset(offset);
        cnt
    }

    /// Java: ConsumeQueue#putMessagePositionInfoWrapper(DispatchRequest)
    ///（379-422 行）的 std-only 等价：`isCQWriteable` 门控 + 至多 30 次重试，
    /// 成功写单元后返回 true。
    ///
    /// 参数扁平化（调用方 DMS dispatcher 从 `DispatchRequest` 拆字段传入；
    /// CQ 自身不持有 store 引用，避免循环依赖）。
    /// 偏差：
    /// - Java CQExt 扩展文件（`isExtWriteEnable`，SQL92 位图/tagsCode 改写）
    ///   未移植：`tagsCode` 原样落盘（SQL92 位图初筛本就占位全过，无行为差）。
    /// - Java 失败重试间隔 `Thread.sleep(1000)` 省略：单进程写路径无并发竞态，
    ///   失败只源于文件滚动（同循环内已处理），不阻塞写线程 30 秒。
    /// - 总失败时 Java 置 `runningFlags.makeLogicsQueueError()`；此处返回 false，
    ///   由调用方 dispatcher 置位（见 `CommitLogDispatcherBuildConsumeQueue`）。
    pub fn put_message_position_info_wrapper(
        &self,
        tags_code: i64,
        phys_offset: i64,
        phys_size: i32,
        is_cq_writeable: bool,
    ) -> bool {
        if !is_cq_writeable {
            return false;
        }
        for _ in 0..30 {
            // Java: putMessagePositionInfo(offset, size, tagsCode, cqOffset)；
            // 此处 cqOffset 恒为"当前队尾即新单元位置"（见下注记）。
            if self.put_message_position_index(tags_code, phys_offset, phys_size) {
                return true;
            }
        }
        false
    }

    /// Java: ConsumeQueue#maxPhysicOffset（putMessagePositionIndex 维护：
    /// `maxPhysicOffset = offset + size`）—— 已落盘单元的最大物理尾。
    /// std-only 无内存水位字段，此处读末文件末单元回算（O(1)，空队列得 0）；
    /// 供 `DefaultMessageStore#load` 的
    /// `maxPhyOffsetOfConsumeQueue >= processOffset → truncateDirtyLogicFiles`
    /// 判定（RecoverNormally/Abnormally 240-244/518-522 行）。
    pub fn max_physic_offset(&self) -> i64 {
        let files = self.mapped_file_queue.get_files();
        let Some(last) = files.last() else {
            return 0;
        };
        let wrote = last.wrote_position();
        if wrote < UNIT_SIZE {
            // wrote==0（load 后未恢复）时盘上内容仍可信：回退扫描文件尾有效单元。
            // 仅在 wrote 已推进时走快路；否则按文件容量上限向前找首个合法单元。
            let size = last.file_size();
            let mut pos = size.saturating_sub(UNIT_SIZE);
            loop {
                let Ok(unit) = last.read_bytes(pos, UNIT_SIZE) else {
                    return 0;
                };
                let offset_py = get_i64(&unit, 0);
                let size_py = get_i32(&unit, 8);
                if offset_py >= 0 && size_py > 0 {
                    return offset_py + size_py as i64;
                }
                if pos == 0 {
                    return 0;
                }
                pos = pos.saturating_sub(UNIT_SIZE);
            }
        }
        let unit = match last.read_bytes(wrote - UNIT_SIZE, UNIT_SIZE) {
            Ok(u) => u,
            Err(_) => return 0,
        };
        get_i64(&unit, 0) + get_i32(&unit, 8) as i64
    }

    /// Java: ConsumeQueue#truncateDirty(long phyOffset)
    ///
    /// CommitLog 截断到 phyOffset 后，同步截掉物理偏移越界的索引单元
    /// （Java: DefaultMessageStore#truncateDirtyLogicFiles 以截断后的
    /// commitLog maxOffset 逐队列调用）。保留 physOffset < phyOffset 的前缀单元。
    pub fn truncate_dirty(&self, phy_offset: i64) {
        let boundary = self.scan_valid_boundary(Some(phy_offset), 0);
        self.truncate_to_boundary(boundary);
    }

    /// Java: ConsumeQueue#destroy() —— 删除全部索引文件。
    pub fn destroy(&self) {
        self.mapped_file_queue.destroy();
        self.min_logic_offset.store(0, Ordering::SeqCst);
    }

    // -----------------------------------------------------------------------
    // 内部支撑
    // -----------------------------------------------------------------------

    /// 从 `from_file_index` 号文件起逐单元扫描，返回首个非法单元之前的
    /// 全局字节边界（合法前缀）。`phys_limit` 给定时，单元还须满足
    /// `phys_offset < phys_limit`（truncateDirty 语义）。
    ///
    /// 合法判据 = Java ConsumeQueue#recover 的 `(offset >= 0 && size > 0)`。
    fn scan_valid_boundary(&self, phys_limit: Option<i64>, from_file_index: usize) -> i64 {
        let files = self.mapped_file_queue.get_files();
        let index = from_file_index.min(files.len());
        let mut boundary: i64 = 0;
        if let Some(first) = files.get(index) {
            // 更早的文件按顺序写视为完整（Java: 只扫最后 3 个文件）
            boundary = first.file_from_offset;
        }
        for f in &files[index..] {
            let mut pos = 0usize;
            let mut stopped = false;
            while pos + UNIT_SIZE <= f.file_size() {
                let unit = match f.read_bytes(pos, UNIT_SIZE) {
                    Ok(u) => u,
                    Err(_) => {
                        stopped = true;
                        break;
                    }
                };
                let phys_offset = get_i64(&unit, 0);
                let phys_size = get_i32(&unit, 8);
                let valid = phys_offset >= 0
                    && phys_size > 0
                    && phys_limit.is_none_or(|limit| phys_offset < limit);
                if !valid {
                    stopped = true;
                    break;
                }
                pos += UNIT_SIZE;
            }
            boundary = f.file_from_offset + pos as i64;
            if stopped {
                break;
            }
        }
        boundary
    }

    /// 截到 `boundary`（全局字节偏移）：丢弃越界文件、对齐末文件游标。
    ///
    /// Java: MappedFileQueue#truncateDirtyFiles(offset)（内部含
    /// setWrotePosition(offset % fileSize)）。Rust 版 MappedFileQueue 的
    /// truncate 只能下调游标，无法把 load() 后为 0 的游标调回合法位置，
    /// 故在 truncate 之后补一步等价恢复：读出合法前缀再原位 append 回去。
    fn truncate_to_boundary(&self, boundary: i64) {
        self.mapped_file_queue.truncate_dirty_files(boundary);
        if let Some(last) = self.mapped_file_queue.get_last_mapped_file() {
            if boundary >= last.file_from_offset {
                let expected = (boundary - last.file_from_offset) as usize;
                if expected <= last.file_size() && last.wrote_position() < expected {
                    if let Ok(bytes) = last.read_bytes(0, expected) {
                        // 字节内容原样写回，仅推进 wrotePosition
                        last.append(&bytes);
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 测试 —— 覆盖：单元写读回、跨文件滚动、重启 load/recover、截断、销毁
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// 测试配置：独立临时目录 + 指定单文件单元数（Java: mappedFileSizeConsumeQueue）
    fn test_config(name: &str, units_per_file: usize) -> (MessageStoreConfig, PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_cq_{}", name));
        let _ = fs::remove_dir_all(&dir);
        let mut config = MessageStoreConfig::default();
        config.mapped_file_size_consume_queue = units_per_file;
        config.store_path_root_dir = dir.clone();
        (config, dir)
    }

    /// (a) 写 3 个索引单元，按 queueOffset 顺序读回，偏移/大小/TagsCode 正确
    #[test]
    fn put_then_get_index_roundtrip() {
        let (config, dir) = test_config("roundtrip", 300_000);
        let mut cq = ConsumeQueue::new("TopicA", 0, &dir, config);

        assert!(cq.put_message_position_index(11, 100, 50));
        assert!(cq.put_message_position_index(22, 150, 60));
        assert!(cq.put_message_position_index(33, 210, 70));

        assert_eq!(cq.max_offset_in_queue(), 3);
        assert_eq!(cq.get_index_buffer(0), Some((100, 50, 11)));
        assert_eq!(cq.get_index_buffer(1), Some((150, 60, 22)));
        assert_eq!(cq.get_index_buffer(2), Some((210, 70, 33)));
        // 未写入的队列偏移
        assert_eq!(cq.get_index_buffer(3), None);

        // 单元线格式：i64be + i32be + i64be（Java: CQ_STORE_UNIT_SIZE 布局）
        let raw = cq.mapped_file_queue.get_files()[0]
            .read_bytes(0, UNIT_SIZE)
            .unwrap();
        assert_eq!(raw.len(), UNIT_SIZE);
        assert_eq!(raw[..8], 100i64.to_be_bytes()[..]); // COMMITLOG_OFFSET
        assert_eq!(raw[8..12], 50i32.to_be_bytes()[..]); // SIZE
        assert_eq!(raw[12..20], 11i64.to_be_bytes()[..]); // TAGSCODE_HASH
        let _ = fs::remove_dir_all(&dir);
    }

    /// (b) 写满一个索引文件后滚动到下一个（单文件 4 单元 = 80 字节）
    #[test]
    fn rolls_over_into_second_index_file() {
        let (config, dir) = test_config("rollover", 4);
        let mut cq = ConsumeQueue::new("TopicB", 3, &dir, config);

        // 9 个单元 → 4 + 4 + 1，跨两个文件边界
        for i in 0..9i64 {
            assert!(
                cq.put_message_position_index(1000 + i, i * 40, 40),
                "unit {} 写入失败",
                i
            );
        }
        assert_eq!(cq.max_offset_in_queue(), 9);

        let files = cq.mapped_file_queue.get_files();
        assert_eq!(files.len(), 3);
        assert_eq!(files[0].file_from_offset, 0);
        assert_eq!(files[1].file_from_offset, 80);
        assert_eq!(files[2].file_from_offset, 160);
        // 文件名是 20 位零填充的全局字节偏移
        assert_eq!(
            files[1].file_name().file_name().unwrap().to_str().unwrap(),
            "00000000000000000080"
        );

        // 跨文件按序读回
        for i in 0..9i64 {
            assert_eq!(cq.get_index_buffer(i), Some((i * 40, 40, 1000 + i)), "unit {}", i);
        }
        assert_eq!(cq.get_index_buffer(9), None);
        let _ = fs::remove_dir_all(&dir);
    }

    /// (c) 重启后 load() 重新加载可读回先前单元；recover() 恢复游标后可继续追加
    #[test]
    fn reload_after_restart() {
        let (config, dir) = test_config("restart", 4);
        {
            let mut cq = ConsumeQueue::new("TopicC", 0, &dir, config.clone());
            for i in 0..5i64 {
                assert!(cq.put_message_position_index(i, i * 30, 30));
            }
        } // drop：模拟 broker 停机（不销毁数据）

        let mut cq2 = ConsumeQueue::new("TopicC", 0, &dir, config);
        assert_eq!(cq2.load().unwrap(), 2); // 4 + 1 个单元 → 2 个索引文件
        // load() 后即可读回全部先前单元
        for i in 0..5i64 {
            assert_eq!(cq2.get_index_buffer(i), Some((i * 30, 30, i)), "unit {}", i);
        }

        // Java: DefaultMessageStore 启动序列 load() → recover()
        cq2.recover();
        assert_eq!(cq2.max_offset_in_queue(), 5);

        // 游标恢复后继续分发：必须接续写入而非从头覆盖
        assert!(cq2.put_message_position_index(99, 300, 30));
        assert_eq!(cq2.max_offset_in_queue(), 6);
        assert_eq!(cq2.get_index_buffer(5), Some((300, 30, 99)));
        // 旧单元未被覆盖
        for i in 0..5i64 {
            assert_eq!(cq2.get_index_buffer(i), Some((i * 30, 30, i)), "unit {}", i);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java: ConsumeQueue#truncateDirty —— CommitLog 截断后同步截掉越界索引单元
    #[test]
    fn truncate_dirty_keeps_units_below_phys_offset() {
        let (config, dir) = test_config("truncdirty", 300_000);
        let mut cq = ConsumeQueue::new("TopicD", 0, &dir, config);
        cq.put_message_position_index(1, 100, 50);
        cq.put_message_position_index(2, 150, 50);
        cq.put_message_position_index(3, 200, 50);

        // CommitLog 截断回 200：physOffset >= 200 的索引单元必须被截掉
        cq.truncate_dirty(200);
        assert_eq!(cq.max_offset_in_queue(), 2);
        assert_eq!(cq.get_index_buffer(0), Some((100, 50, 1)));
        assert_eq!(cq.get_index_buffer(1), Some((150, 50, 2)));
        // 截断后的单元不可读（Java: selectMappedBuffer 以 wrotePosition 为上界）
        assert_eq!(cq.get_index_buffer(2), None);

        // 截断后继续分发：从游标处接续
        assert!(cq.put_message_position_index(4, 200, 50));
        assert_eq!(cq.get_index_buffer(2), Some((200, 50, 4)));
        assert_eq!(cq.max_offset_in_queue(), 3);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java: ConsumeQueue#destroy() —— 删除全部索引文件
    #[test]
    fn destroy_removes_index_files() {
        let (config, dir) = test_config("destroy", 4);
        let mut cq = ConsumeQueue::new("TopicE", 0, &dir, config);
        assert!(cq.put_message_position_index(1, 0, 10));

        let queue_dir = dir.join("consumequeue").join("TopicE").join("0");
        assert!(queue_dir.join("00000000000000000000").exists());
        cq.destroy();
        assert!(cq.mapped_file_queue.get_files().is_empty());
        assert!(!queue_dir.join("00000000000000000000").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java: ConsumeQueue#load() —— 全新目录视为空仓库
    #[test]
    fn load_on_fresh_store_returns_zero() {
        let (config, dir) = test_config("fresh", 4);
        let cq = ConsumeQueue::new("TopicF", 0, &dir, config);
        assert_eq!(cq.load().unwrap(), 0);
        assert_eq!(cq.max_offset_in_queue(), 0);
        assert_eq!(cq.get_index_buffer(0), None);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java: ConsumeQueue#getMinOffsetInQueue —— 无删除时恒 0
    /// （对齐无过期删除状态下的 Java 值）
    #[test]
    fn min_offset_starts_at_zero() {
        let (config, dir) = test_config("minzero", 300_000);
        let mut cq = ConsumeQueue::new("TopicM", 0, &dir, config);
        assert_eq!(cq.min_offset_in_queue(), 0);
        cq.put_message_position_index(1, 100, 50);
        cq.put_message_position_index(2, 150, 50);
        assert_eq!(cq.min_offset_in_queue(), 0, "无删除推进时恒 0");
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java: ConsumeQueue#correctMinOffset —— 首个 offsetPy >= phyMin 的单元
    /// 即新 minLogicOffset；已删除区间经 getIndexBuffer 不可读
    #[test]
    fn correct_min_offset_advances_and_hides_deleted() {
        let (config, dir) = test_config("correctmin", 300_000);
        let mut cq = ConsumeQueue::new("TopicN", 0, &dir, config);
        cq.put_message_position_index(1, 100, 50);
        cq.put_message_position_index(2, 150, 50);
        cq.put_message_position_index(3, 200, 50);

        cq.correct_min_offset(150);
        assert_eq!(cq.min_offset_in_queue(), 1);
        assert_eq!(cq.get_index_buffer(0), None, "已删除区间不可读");
        assert_eq!(cq.get_index_buffer(1), Some((150, 50, 2)));

        // 全早于下界 → 保持原值（Java 同款不改）
        cq.correct_min_offset(9999);
        assert_eq!(cq.min_offset_in_queue(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java: ConsumeQueue#rollNextFile —— 跳到下个文件头
    #[test]
    fn roll_next_file_jumps_to_file_head() {
        let (config, dir) = test_config("rollnext", 4);
        let cq = ConsumeQueue::new("TopicR", 0, &dir, config);
        assert_eq!(cq.roll_next_file(0), 4);
        assert_eq!(cq.roll_next_file(1), 4);
        assert_eq!(cq.roll_next_file(4), 8);
        assert_eq!(cq.roll_next_file(7), 8);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java: ConsumeQueue#getOffsetInQueueByTime —— 二分命中 / 最近邻回退
    #[test]
    fn offset_in_queue_by_time_binary_search() {
        let (config, dir) = test_config("bytime", 300_000);
        let mut cq = ConsumeQueue::new("TopicT", 0, &dir, config);
        // store_time 依次 1000/2000/3000/4000（lookup 桩按 phys 反查）
        for i in 0..4i64 {
            assert!(cq.put_message_position_index(i, 100 + i * 50, 50));
        }
        let lookup = |phy: i64, _size: i32| Some((phy - 100) / 50 * 1000 + 1000);

        assert_eq!(cq.get_offset_in_queue_by_time(1000, lookup), 0);
        assert_eq!(cq.get_offset_in_queue_by_time(3000, lookup), 2);
        // 非命中 → 最近邻（2500 距 2000/3000 等距，Java 取左）
        assert_eq!(cq.get_offset_in_queue_by_time(2500, lookup), 1);
        // 早于首条 → 右邻；晚于末条 → 左邻
        assert_eq!(cq.get_offset_in_queue_by_time(100, lookup), 0);
        assert_eq!(cq.get_offset_in_queue_by_time(99999, lookup), 3);
        // 空队列 → 0（Java: mappedFile 为 null → 0）
        let (config2, dir2) = test_config("bytime_empty", 300_000);
        let cq2 = ConsumeQueue::new("TopicTE", 0, &dir2, config2);
        assert_eq!(cq2.get_offset_in_queue_by_time(1234, |_, _| None), 0);
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dir2);
    }

    /// Java ConsumeQueue#deleteExpiredFile 333-337 行：整文件过期（尾单元
    /// 物理偏移 < 下界）则删盘，末文件恒保留；随后 correctMinOffset 推进下界。
    #[test]
    fn delete_expired_file_removes_whole_old_files() {
        // 单文件 2 单元：[u0,u1] [u2,u3] [u4]
        let (config, dir) = test_config("expire", 2);
        let cq = ConsumeQueue::new("TopicX", 0, &dir, config);
        for i in 0..5i64 {
            assert!(cq.put_message_position_index(i, 100 + i * 50, 50));
        }
        assert_eq!(cq.mapped_file_queue.get_files().len(), 3);

        // file0 尾 phys=150 < 200 → 删；file1 尾 phys=250 → 停
        let cnt = cq.delete_expired_file(200);
        assert_eq!(cnt, 1);
        assert_eq!(cq.mapped_file_queue.get_files().len(), 2);
        assert_eq!(cq.min_offset_in_queue(), 2, "首个 phys>=200 的单元即新下界");
        assert_eq!(cq.max_offset_in_queue(), 5);
        assert_eq!(cq.get_index_buffer(0), None);
        assert_eq!(cq.get_index_buffer(1), None);
        assert_eq!(cq.get_index_buffer(2), Some((200, 50, 2)));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java ConsumeQueue#putMessagePositionInfoWrapper 379-397 行：
    /// !isCQWriteable 直接返回 false（调用方置 logics-queue-error）；
    /// 可写时写单元返回 true。
    #[test]
    fn wrapper_respects_cq_writeable_gate() {
        let (config, dir) = test_config("wrapper_gate", 300_000);
        let cq = ConsumeQueue::new("TopicW", 0, &dir, config);
        assert!(!cq.put_message_position_info_wrapper(7, 100, 50, false));
        assert_eq!(cq.max_offset_in_queue(), 0, "门控关闭时不落单元");
        assert!(cq.put_message_position_info_wrapper(7, 100, 50, true));
        assert_eq!(cq.max_offset_in_queue(), 1);
        assert_eq!(cq.get_index_buffer(0), Some((100, 50, 7)));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Java: ConsumeQueue#getLastOffset（294-310 行，306 判据面）—— 末合法
    /// 单元的 `offset + size`；无文件 → -1；空 CQ（无合法单元）→ -1。
    #[test]
    fn get_last_offset_returns_last_valid_unit_end() {
        let (config, dir) = test_config("lastoffset", 300_000);
        // 无文件（mappedFileQueue 空）→ -1
        let cq0 = ConsumeQueue::new("TopicLO", 0, &dir, config.clone());
        assert_eq!(cq0.get_last_offset(), -1);

        // 有单元：lastOffset = 末单元 offset+size（150+50=200）
        let mut cq = ConsumeQueue::new("TopicLO", 1, &dir, config);
        cq.put_message_position_index(1, 100, 50);
        cq.put_message_position_index(2, 150, 50);
        assert_eq!(cq.get_last_offset(), 200);
        let _ = fs::remove_dir_all(&dir);
    }

    /// get_last_offset 第二形态：load 后 wrotePosition==0（盘上事实），
    /// 自文件尾回退扫描命中末合法单元 —— 与写态同值（306 判据两形态一致）。
    #[test]
    fn get_last_offset_after_reload_matches_write_state() {
        let (config, dir) = test_config("lastoffsetreload", 300_000);
        let cq = ConsumeQueue::new("TopicLR", 0, &dir, config.clone());
        cq.put_message_position_index(1, 100, 50);
        cq.put_message_position_index(2, 150, 50);
        assert_eq!(cq.get_last_offset(), 200);
        drop(cq);

        // 重建（不 load CQ 文件列表之外的状态）→ load() 后 wrotePosition==0
        let cq2 = ConsumeQueue::new("TopicLR", 0, &dir, config);
        cq2.load().unwrap();
        assert_eq!(cq2.get_last_offset(), 200);
        let _ = fs::remove_dir_all(&dir);
    }
}
