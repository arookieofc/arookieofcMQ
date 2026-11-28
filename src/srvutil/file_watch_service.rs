//! Java: `srvutil/.../FileWatchService.java` 全文（tag `rocketmq-all-4.9.2`，36-106 行）。
//!
//! OUR DEVIATIONS：`extends ServiceThread`（`common/ServiceThread.java`）不移植 →
//! 自带 `stopped: AtomicBool` + `JoinHandle`（`start/shutdown` 显式；Java `start()`
//! 即 `ServiceThread.start`）；`WATCH_INTERVAL=500`（42 行）逐字；`hash`
//!（92-97 行）的 `MessageDigest("MD5")` → 手写 RFC 1321 MD5（`md5_digest`，
//! std 无对应），`UtilAll.bytes2string` → 大写十六进制（`common/UtilAll.java`
//! `HEX_ARRAY="0123456789ABCDEF"`）；`Listener`（99-105 行）→
//! `Arc<dyn Listener>`；`run` 内 `log.warn` 两处（77/86 行）→ 跳过/继续语义保留、
//! 记录交调用方（`poll_once` 返回本轮事件，错误静默跳过与 Java `continue` 一致）；
//! `waitForRunning(500)`（70 行）→ `Mutex+Condvar` 可唤醒等待（`ServiceThread.java:129-139`
//! `waitPoint.await(interval)`：`shutdown/wakeup`（:107/:123）`countDown` 立即醒），
//! `shutdown` 立刻打断沉睡、不等 500ms。

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Java: `WATCH_INTERVAL`（`FileWatchService.java:42`，毫秒）。
pub const WATCH_INTERVAL_MILLIS: u64 = 500;

/// Java: `FileWatchService.Listener`（99-105 行）。
pub trait Listener: Send + Sync {
    /// Java: `onChanged(String path)`。
    fn on_changed(&self, path: &str);
}

/// 轮询共享态（后台线程与 `poll_once` 手动步进共用一把锁）。
struct Shared {
    /// Java: `watchFiles`（39 行；构造期已过滤不存在/空串，45-56 行）。
    files: Vec<String>,
    /// Java: `fileCurrentHash`（40 行）。
    hashes: Vec<String>,
    listener: Arc<dyn Listener>,
}

/// Java: `FileWatchService`（36-106 行）。
pub struct FileWatchService {
    shared: Arc<Mutex<Shared>>,
    /// 可唤醒等待（`ServiceThread.waitPoint` 的 `Mutex<usize>+Condvar` 投影：
    /// `wakeup/shutdown` 计数 +1 立即打断 `waitForRunning` 沉睡）。
    wake: Arc<(Mutex<u64>, Condvar)>,
    stopped: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl FileWatchService {
    /// Java: 构造（45-56 行）：跳过空串与不存在文件；其余计入并取初值 hash。
    /// `hash` 抛错（`throws Exception`）→ 此处 `io::Result`。
    pub fn new(
        watch_files: &[String],
        listener: Arc<dyn Listener>,
    ) -> io::Result<Self> {
        let mut files = Vec::new();
        let mut hashes = Vec::new();
        for f in watch_files {
            // Java `StringUtils.isNotEmpty(...) && new File(...).exists()`（52 行）。
            if !f.is_empty() && std::path::Path::new(f).exists() {
                let h = hash_file(f)?;
                files.push(f.clone());
                hashes.push(h);
            }
        }
        Ok(Self {
            shared: Arc::new(Mutex::new(Shared {
                files,
                hashes,
                listener,
            })),
            wake: Arc::new((Mutex::new(0), Condvar::new())),
            stopped: Arc::new(AtomicBool::new(false)),
            handle: None,
        })
    }

    /// Java: `getServiceName()`（59-62 行）。
    pub fn service_name(&self) -> &'static str {
        "FileWatchService"
    }

    /// 监听文件数（构造过滤后；测试观测用）。
    pub fn watched_count(&self) -> usize {
        self.shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .files
            .len()
    }

    /// 单步轮询（`run` 循环体 68-90 行的一次迭代；错误 → 跳过该文件，
    /// 与 Java 76-79 行 `catch → continue` 一致）。
    /// 返回本轮触发变更的路径。
    pub fn poll_once(&self) -> Vec<String> {
        poll_shared(&self.shared)
    }

    /// Java: `run`（64-91 行）+ `ServiceThread.start`：起后台线程，
    /// `waitForRunning(WATCH_INTERVAL)`（70 行）可唤醒沉睡 500ms 后轮询，
    /// `stopped` 后退出。
    pub fn start(&mut self) {
        if self.handle.is_some() {
            return;
        }
        let shared = Arc::clone(&self.shared);
        let wake = Arc::clone(&self.wake);
        let stopped = Arc::clone(&self.stopped);
        let handle = thread::Builder::new()
            .name("FileWatchService".to_string())
            .spawn(move || {
                let (gate, cvar) = &*wake;
                let mut epoch = gate.lock().unwrap_or_else(|e| e.into_inner());
                let mut current = *epoch;
                while !stopped.load(Ordering::SeqCst) {
                    // Java `ServiceThread.waitForRunning(interval)`（:129-139）：
                    // `waitPoint.await(interval)` 超时或 `wakeup/shutdown`（:107/:123）
                    // `countDown` 均返回；此处以 epoch 计数实现同一唤醒门
                    //（"未被打断则睡满 interval"；std `wait_timeout_while` 按值还守卫）。
                    let (guard, _timeout) = cvar
                        .wait_timeout_while(
                            epoch,
                            Duration::from_millis(WATCH_INTERVAL_MILLIS),
                            |e| *e == current,
                        )
                        .unwrap_or_else(|e| e.into_inner());
                    epoch = guard;
                    current = *epoch;
                    if stopped.load(Ordering::SeqCst) {
                        break;
                    }
                    poll_shared(&shared);
                }
            })
            .expect("FileWatchService thread spawn");
        self.handle = Some(handle);
    }

    /// Java: `ServiceThread.wakeup()`（123-127 行）：立即打断沉睡。
    pub fn wakeup(&self) {
        let (gate, cvar) = &*self.wake;
        let mut epoch = gate.lock().unwrap_or_else(|e| e.into_inner());
        *epoch += 1;
        cvar.notify_all();
    }

    /// 停后台线程（`ServiceThread.shutdown`（107 行 `countDown` notify + stopped）
    /// 对应；立即打断沉睡；幂等）。
    pub fn shutdown(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.wakeup();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }

    /// 是否已停。
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }
}

impl Drop for FileWatchService {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// 共享轮询体（`run` 内层 for，72-84 行）。
///
/// 锁纪律：`listener.onChanged` 在**锁外**调用（Java 无锁包裹；持锁回调若
/// 回读/再入本服务即死锁，`poll_shared` 改为收集后放锁再回调）。
fn poll_shared(shared: &Arc<Mutex<Shared>>) -> Vec<String> {
    let mut events: Vec<String> = Vec::new();
    {
        let mut s = shared.lock().unwrap_or_else(|e| e.into_inner());
        for i in 0..s.files.len() {
            // Java 75：`newHash = hash(...)` 抛错 → warn + `continue`。
            let new_hash = match hash_file(&s.files[i]) {
                Ok(h) => h,
                Err(_) => continue,
            };
            // Java 80-82：不等 → 更新；回调延后到放锁（见函数头锁纪律）。
            if new_hash != s.hashes[i] {
                s.hashes[i] = new_hash;
                events.push(s.files[i].clone());
            }
        }
    }
    if !events.is_empty() {
        let listener = shared.lock().unwrap_or_else(|e| e.into_inner()).listener.clone();
        for path in &events {
            listener.on_changed(path);
        }
    }
    events
}

/// Java: `hash(String)`（92-97 行）：`md.update(readAllBytes)` + `digest` +
/// `UtilAll.bytes2string`（大写十六进制）。
pub fn hash_file(path: &str) -> io::Result<String> {
    let bytes = std::fs::read(path)?;
    Ok(bytes_to_hex_upper(&md5_digest(&bytes)))
}

fn bytes_to_hex_upper(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0xF) as usize] as char);
    }
    s
}

/// RFC 1321 MD5（`MessageDigest.getInstance("MD5")` 的 std-only 等价）。
pub fn md5_digest(input: &[u8]) -> [u8; 16] {
    let mut state = [0x6745_2301u32, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];
    // 填充。
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = input.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    // 每轮移位数与 `T[i] = floor(2^32 * abs(sin(i+1)))` 常量逐字。
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20,
        5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
        6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76a_a478, 0xe8c7_b756, 0x2420_70db, 0xc1bd_ceee, 0xf57c_0faf, 0x4787_c62a, 0xa830_4613,
        0xfd46_9501, 0x6980_98d8, 0x8b44_f7af, 0xffff_5bb1, 0x895c_d7be, 0x6b90_1122, 0xfd98_7193,
        0xa679_438e, 0x49b4_0821, 0xf61e_2562, 0xc040_b340, 0x265e_5a51, 0xe9b6_c7aa, 0xd62f_105d,
        0x0244_1453, 0xd8a1_e681, 0xe7d3_fbc8, 0x21e1_cde6, 0xc337_07d6, 0xf4d5_0d87, 0x455a_14ed,
        0xa9e3_e905, 0xfcef_a3f8, 0x676f_02d9, 0x8d2a_4c8a, 0xfffa_3942, 0x8771_f681, 0x6d9d_6122,
        0xfde5_380c, 0xa4be_ea44, 0x4bde_cfa9, 0xf6bb_4b60, 0xbebf_bc70, 0x289b_7ec6, 0xeaa1_27fa,
        0xd4ef_3085, 0x0488_1d05, 0xd9d4_d039, 0xe6db_99e5, 0x1fa2_7cf8, 0xc4ac_5665, 0xf429_2244,
        0x432a_ff97, 0xab94_23a7, 0xfc93_a039, 0x655b_59c3, 0x8f0c_cc92, 0xffef_f47d, 0x8584_5dd1,
        0x6fa8_7e4f, 0xfe2c_e6e0, 0xa301_4314, 0x4e08_11a1, 0xf753_7e82, 0xbd3a_f235, 0x2ad7_d2bb,
        0xeb86_d391,
    ];
    for chunk in msg.chunks_exact(64) {
        let mut m = [0u32; 16];
        for (i, w) in m.iter_mut().enumerate() {
            *w = u32::from_le_bytes([
                chunk[4 * i],
                chunk[4 * i + 1],
                chunk[4 * i + 2],
                chunk[4 * i + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (state[0], state[1], state[2], state[3]);
        for i in 0..64 {
            let (f, g) = if i < 16 {
                ((b & c) | ((!b) & d), i)
            } else if i < 32 {
                ((d & b) | ((!d) & c), (5 * i + 1) % 16)
            } else if i < 48 {
                (b ^ c ^ d, (3 * i + 5) % 16)
            } else {
                (c ^ (b | (!d)), (7 * i) % 16)
            };
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                a.wrapping_add(f)
                    .wrapping_add(K[i])
                    .wrapping_add(m[g])
                    .rotate_left(S[i]),
            );
            a = tmp;
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
    }
    let mut out = [0u8; 16];
    for (i, w) in state.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&w.to_le_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    struct Rec(Arc<Mutex<Vec<String>>>);

    impl Listener for Rec {
        fn on_changed(&self, path: &str) {
            self.0.lock().unwrap().push(path.to_string());
        }
    }

    /// 最小 RAII 守卫（删临时文件）。
    struct Guard(std::path::PathBuf);

    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn tmp_file(content: &[u8]) -> (Guard, String) {
        let name = format!(
            "d6-fws-{}-{}.tmp",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let path = std::env::temp_dir().join(&name);
        std::fs::write(&path, content).unwrap();
        (Guard(path.clone()), path.to_string_lossy().into_owned())
    }

    #[test]
    fn d6_md5_vectors_and_hex_upper() {
        // RFC 1321 向量 + `bytes2string` 大写。
        assert_eq!(
            bytes_to_hex_upper(&md5_digest(b"")),
            "D41D8CD98F00B204E9800998ECF8427E"
        );
        assert_eq!(
            bytes_to_hex_upper(&md5_digest(b"abc")),
            "900150983CD24FB0D6963F7D28E17F72"
        );
        assert_eq!(
            bytes_to_hex_upper(&md5_digest(
                b"The quick brown fox jumps over the lazy dog"
            )),
            "9E107D9D372BB6826BD81D3542A419D6"
        );
    }

    #[test]
    fn d6_ctor_filters_missing_and_empty() {
        // Java 52 行：空串/不存在文件跳过。
        let rec = Arc::new(Mutex::new(Vec::new()));
        let (_g, p) = tmp_file(b"a");
        let svc = FileWatchService::new(
            &["".to_string(), "/definitely/not/here.tmp".to_string(), p.clone()],
            Arc::new(Rec(Arc::clone(&rec))),
        )
        .unwrap();
        assert_eq!(svc.watched_count(), 1);
        assert_eq!(svc.service_name(), "FileWatchService");
    }

    #[test]
    fn d6_poll_once_detects_change_and_delete_skipped() {
        // Java 68-90：变更 → 回调；删除（hash 抛错）→ 跳过无回调。
        let rec = Arc::new(Mutex::new(Vec::new()));
        let (_g, p) = tmp_file(b"v1");
        let svc = FileWatchService::new(&[p.clone()], Arc::new(Rec(Arc::clone(&rec)))).unwrap();
        assert!(svc.poll_once().is_empty());
        std::fs::write(&p, b"v2").unwrap();
        let changed = svc.poll_once();
        assert_eq!(changed, vec![p.clone()]);
        assert_eq!(*rec.lock().unwrap(), vec![p.clone()]);
        // 删除 → `hash` 失败 → `continue`，无新增回调。
        std::fs::remove_file(&p).unwrap();
        assert!(svc.poll_once().is_empty());
        assert_eq!(rec.lock().unwrap().len(), 1);
        // 重建 + 修改 → 再次触发（`FileWatchServiceTest.watchSingleFile_FileDeleted` 意图）。
        let mut f = std::fs::File::create(&p).unwrap();
        f.write_all(b"v3").unwrap();
        drop(f);
        let changed2 = svc.poll_once();
        assert_eq!(changed2, vec![p.clone()]);
    }

    #[test]
    fn d6_start_and_shutdown_lifecycle() {
        // `start` 起线程、`shutdown` 停（Java `ServiceThread` 生命周期投影）。
        let rec = Arc::new(Mutex::new(Vec::new()));
        let (_g, p) = tmp_file(b"v1");
        let mut svc =
            FileWatchService::new(&[p.clone()], Arc::new(Rec(Arc::clone(&rec)))).unwrap();
        svc.start();
        assert!(!svc.is_stopped());
        svc.shutdown();
        assert!(svc.is_stopped());
        // 幂等。
        svc.shutdown();
    }
}
