//! IO 小工具 —— 1:1 对齐 `org.apache.rocketmq.common.utils.IOTinyUtils`
//!（`common/src/main/java/org/apache/rocketmq/common/utils/IOTinyUtils.java`
//! 全文，tag 42df791：139 行）。
//!
//! | Rust 项 | Java 源 |
//! |---------|---------|
//! | `read_to_string(reader, encoding)` | `toString(InputStream, encoding)`（null 编码 → 平台默认，此处为 UTF-8） |
//! | `copy_reader` | `copy(Reader, Writer)`（4K char 缓冲，返字符数） |
//! | `read_lines` | `readLines(Reader)` |
//! | `copy_file` | `copyFile(source, target)`（源缺失 `IllegalArgumentException` → `NotFound`；建父目录+空目标） |
//! | `delete_path` | `delete(File)`（null 跳过 → `None` 返 Ok；目录先清） |
//! | `clean_directory` | `cleanDirectory(File)`（不存在/非目录错；列举失败错；逐项删、首错后抛） |
//! | `write_string_to_file` | `writeStringToFile(File, data, encoding)` |
//!
//! DEVIATIONS: Java `Reader/Writer`（char 流）以字节流 + UTF-8 建模
//! （`encoding` 仅保留签名兼容，统一按 UTF-8 处理，见 `read_to_string` 注记）；
//! `copyFile` 的 channel `transferTo` 以 `std::fs::copy` 等价实现。

use std::fs;
use std::io::{self, Read};
use std::path::Path;

/// Java: `toString(InputStream, encoding)` —— 全量读为字符串。
/// `encoding` 为 `None`（Java `null`）时按 UTF-8（对应 Java 平台默认
/// `RemotingHelper.DEFAULT_CHARSET` 即 UTF-8）；`Some(_)` 同样按 UTF-8
/// 解析（std-only 无 charset 依赖，见模块偏差）。
pub fn read_to_string<R: Read>(reader: &mut R, _encoding: Option<&str>) -> io::Result<String> {
    let mut buf = String::new();
    reader.read_to_string(&mut buf)?;
    Ok(buf)
}

/// Java: `copy(Reader input, Writer output)` —— 4K 缓冲搬运，返字符（字节）数。
/// 此处字节流等价实现。
pub fn copy_reader<R: Read>(input: &mut R, output: &mut Vec<u8>) -> io::Result<u64> {
    let mut buf = [0u8; 4096];
    let mut count: u64 = 0;
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        output.extend_from_slice(&buf[..n]);
        count += n as u64;
    }
    Ok(count)
}

/// Java: `readLines(Reader)` —— 按行切分（`\n`/`\r\n` 均可，不保留换行）。
pub fn read_lines<R: Read>(input: &mut R) -> io::Result<Vec<String>> {
    let text = {
        let mut s = String::new();
        input.read_to_string(&mut s)?;
        s
    };
    if text.is_empty() {
        return Ok(Vec::new());
    }
    Ok(text.lines().map(|l| l.to_string()).collect())
}

/// Java: `copyFile(source, target)` —— 源缺失抛错；自动建父目录；目标不存在则创建。
pub fn copy_file(source: &Path, target: &Path) -> io::Result<()> {
    if !source.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "source file does not exist.",
        ));
    }
    if let Some(parent) = target.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    if !target.exists() {
        fs::File::create(target)?;
    }
    fs::copy(source, target)?;
    Ok(())
}

/// Java: `delete(File)` —— `None`（Java `null`）直接返 Ok；目录先清空再删。
pub fn delete_path(path: Option<&Path>) -> io::Result<()> {
    let Some(p) = path else {
        return Ok(());
    };
    if !p.exists() {
        return Ok(());
    }
    if p.is_dir() {
        clean_directory(p)?;
    }
    if p.exists() {
        fs::remove_file(p).or_else(|_| fs::remove_dir(p))?;
    }
    Ok(())
}

/// Java: `cleanDirectory(File)` —— 不存在/非目录错；逐项删除（首个错误在清完后抛出）。
pub fn clean_directory(dir: &Path) -> io::Result<()> {
    if !dir.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{} does not exist", dir.display()),
        ));
    }
    if !dir.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is not a directory", dir.display()),
        ));
    }
    let entries = fs::read_dir(dir).map_err(|_| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("Failed to list contents of {}", dir.display()),
        )
    })?;
    let mut first_err: Option<io::Error> = None;
    for entry in entries {
        let entry = entry?;
        let p = entry.path();
        let r = if p.is_dir() {
            delete_path(Some(&p))
        } else {
            fs::remove_file(&p)
        };
        if let Err(e) = r {
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
    }
    if let Some(e) = first_err {
        return Err(e);
    }
    Ok(())
}

/// Java: `writeStringToFile(File, data, encoding)` —— 按 UTF-8 写全量字符串。
pub fn write_string_to_file(file: &Path, data: &str, _encoding: Option<&str>) -> io::Result<()> {
    fs::write(file, data.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(tag: &str) -> std::path::PathBuf {
        let mut d = std::env::temp_dir();
        d.push(format!(
            "rocketmq-d4-iotiny-{}-{}",
            tag,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    // Java IOTinyUtils：读写 + 行切分 + 拷贝 + 清目录。
    #[test]
    fn io_round_trip() {
        let d = tmp_dir("rt");
        let f = d.join("a.txt");
        write_string_to_file(&f, "l1\nl2\r\nl3", None).unwrap();
        let mut fh = fs::File::open(&f).unwrap();
        assert_eq!(read_to_string(&mut fh, None).unwrap(), "l1\nl2\r\nl3");
        let mut fh = fs::File::open(&f).unwrap();
        assert_eq!(read_lines(&mut fh).unwrap(), vec!["l1", "l2", "l3"]);
        let mut fh = fs::File::open(&f).unwrap();
        let mut out = Vec::new();
        let n = copy_reader(&mut fh, &mut out).unwrap();
        assert_eq!(n as usize, out.len());
        let g = d.join("sub").join("b.txt");
        copy_file(&f, &g).unwrap();
        assert!(g.exists());
        assert!(copy_file(&d.join("missing"), &d.join("x")).is_err());
        clean_directory(&d.join("sub")).unwrap();
        assert!(fs::read_dir(&d.join("sub")).unwrap().next().is_none());
        delete_path(Some(&f)).unwrap();
        assert!(!f.exists());
        delete_path(None).unwrap();
        assert!(clean_directory(&d.join("nope")).is_err());
        assert!(clean_directory(&g).is_err() || g.exists());
        let _ = fs::remove_dir_all(&d);
    }
}
