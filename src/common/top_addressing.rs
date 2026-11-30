//! TopAddressing —— 1:1 对齐 `org.apache.rocketmq.common.namesrv.TopAddressing`
//!（`common/src/main/java/org/apache/rocketmq/common/namesrv/TopAddressing.java`
//! 全文，tag `rocketmq-all-4.9.2`：107 行）。
//!
//! 地址服务器寻址器：从 `MixAll.getWSAddr()`（默认
//! `http://jmenv.tbsite.net:8080/rocketmq/nsaddr`）拉取 NameServer 地址串，
//! broker（`BrokerOuterAPI.java:63`）与 client（`MQClientAPIImpl.java:189`）
//! 各持一个实例。
//!
//! | Rust 项 | Java 源 |
//! |---------|---------|
//! | [`TopAddressing`] 结构体 | 类字段 `nsAddr/wsAddr/unitName`（:35-37） |
//! | [`TopAddressing::new`] | 构造 `(wsAddr)` → `this(wsAddr, null)`（:39-41） |
//! | [`TopAddressing::new_with_unit_name`] | 构造 `(wsAddr, unitName)`（:43-46） |
//! | [`TopAddressing::clear_new_line`] | 私有静态 `clearNewLine`（:48-61） |
//! | [`TopAddressing::fetch_ns_addr`]（单参） | `fetchNSAddr()`（:63-65）→ `fetchNSAddr(true, 3000)` |
//! | [`TopAddressing::fetch_ns_addr`]（双参） | `fetchNSAddr(verbose, timeoutMills)`（:67-92） |
//! | [`TopAddressing::get_ns_addr`/`set_ns_addr`] | 访问器（:100-106） |
//! | [`is_blank`] | `UtilAll.isBlank`（`UtilAll.java:393-402`） |
//! | [`NAME_SERVER_ADDR_NOT_EXIST_URL`] | `FAQUrl.java:24-25` 常量 |
//! | [`faq_suggest_todo`] | `FAQUrl.suggestTodo`（:64-70，`"\nSee {url} for further details."`） |
//!
//! fetchNSAddr 控制流（:67-92 逐行）：
//! 1. `url = wsAddr`；`!UtilAll.isBlank(unitName)` → `url + "-" + unitName + "?nofix=1"`（:69-73）
//! 2. `HttpTinyClient.httpGet(url, null, null, "UTF-8", timeoutMills)`（:75）
//! 3. 200 且 content 非 null → `clearNewLine(content)`（:77-80）
//! 4. 200 且 content null → log.error `"fetch nameserver address is null"`（:81-82）
//! 5. 非 200 → log.error `"fetch nameserver address failed. statusCode=" + code`（:83-85）
//! 6. IOException → 仅 verbose 时 log.error `"fetch name server address exception"`（:86-89）
//! 7. catch 外（无论何路失败）verbose 时拼 `"connect to " + url + " failed, maybe the
//!    domain name " + MixAll.getWSAddr() + " not bind in /etc/hosts"` +
//!    `FAQUrl.suggestTodo(NAME_SERVER_ADDR_NOT_EXIST_URL)` → log.warn（:91-96）
//! 8. 全部失败路径返回 null（:98）
//!
//! DEVIATIONS（std-only，无日志框架）：
//! - Java `InternalLogger`（COMMON_LOGGER_NAME）log.error/log.warn 以
//!   `eprintln!` 替代（本仓既定惯例，见 `broker/processor.rs` 同类）。
//! - Java content 为 null 的面（HTTP 层不可达，`http_tiny` 恒返非空
//!   String——非 200 读 error 流可能为空串，200 必有体）：`http_tiny` 的
//!   `content: String` 无 null 形态，:81-82 的 "fetch nameserver address is
//!   null" 分支不可达，对应 Java 侧 `IOTinyUtils.toString` 读 null
//!   errorStream 抛 NPE（逃出 TopAddressing 的 `catch (IOException)`）→
//!   由调用方 `fetchNameServerAddr` 的 `catch (Exception)` 吞掉返回缓存——
//!   两侧可观察结果一致（fetch 返回 None / 缓存），仅日志面缺失。
//! - `Character.isWhitespace` 以 Rust `char::is_whitespace` 对齐（两者对
//!   ASCII 空白一致；`UtilAll.isBlank` 只要有任一非空白字符即 false）。

use crate::common::http_tiny;
use crate::common::mix_all;

/// Java: `FAQUrl.NAME_SERVER_ADDR_NOT_EXIST_URL`（`FAQUrl.java:24-25`）。
pub const NAME_SERVER_ADDR_NOT_EXIST_URL: &str = "http://rocketmq.apache.org/docs/faq/";

/// Java: `FAQUrl.suggestTodo(url)`（`FAQUrl.java:64-70`，
/// `TIP_STRING_BEGIN="\nSee "`（:61）+ url + `TIP_STRING_END=" for further details."`（:62））。
pub fn faq_suggest_todo(url: &str) -> String {
    format!("\nSee {} for further details.", url)
}

/// Java: `UtilAll.isBlank(str)`（`UtilAll.java:393-402`）——
/// null 或长度 0 → true；任一非空白字符 → false；否则 true。
/// Rust 侧 `None`（Java null）→ true，`s.trim().is_empty()` 同义
///（`broker2client.rs:354`/`topic_validator.rs:76` 同款先例）。
pub fn is_blank(s: Option<&str>) -> bool {
    match s {
        None => true,
        Some(s) => s.trim().is_empty(),
    }
}

/// Java: `org.apache.rocketmq.common.namesrv.TopAddressing`（:32 类声明）。
#[derive(Debug, Clone)]
pub struct TopAddressing {
    /// Java: `private String nsAddr`（:35，仅访问器读写，fetch 不落此字段）。
    ns_addr: Option<String>,
    /// Java: `private String wsAddr`（:36）。
    ws_addr: String,
    /// Java: `private String unitName`（:37；可为 null → Rust `None`）。
    unit_name: Option<String>,
}

impl TopAddressing {
    /// Java: 构造 `(wsAddr)`（:39-41）→ `this(wsAddr, null)`。
    pub fn new(ws_addr: &str) -> Self {
        Self::new_with_unit_name(ws_addr, None)
    }

    /// Java: 构造 `(wsAddr, unitName)`（:43-46）。
    pub fn new_with_unit_name(ws_addr: &str, unit_name: Option<String>) -> Self {
        Self {
            ns_addr: None,
            ws_addr: ws_addr.to_string(),
            unit_name,
        }
    }

    /// Java: 私有静态 `clearNewLine(str)`（:48-61）——
    /// `str.trim()` 后在首个 `\r` 截断，无 `\r` 则首个 `\n` 截断，
    /// 都无则返回 trim 结果。
    pub fn clear_new_line(s: &str) -> String {
        let trimmed = s.trim();
        if let Some(i) = trimmed.find('\r') {
            return trimmed[..i].to_string();
        }
        if let Some(i) = trimmed.find('\n') {
            return trimmed[..i].to_string();
        }
        trimmed.to_string()
    }

    /// Java: `fetchNSAddr()`（:63-65）→ `fetchNSAddr(true, 3000)`。
    pub fn fetch_ns_addr(&self) -> Option<String> {
        self.fetch_ns_addr_verbose(true, 3000)
    }

    /// Java: `fetchNSAddr(verbose, timeoutMills)`（:67-92）——
    /// 控制流见模块注记；全部失败路径返回 `None`（Java null，:98）。
    pub fn fetch_ns_addr_verbose(&self, verbose: bool, timeout_millis: u64) -> Option<String> {
        let mut url = self.ws_addr.clone();
        if !is_blank(self.unit_name.as_deref()) {
            url = format!("{}-{}?nofix=1", url, self.unit_name.as_deref().unwrap_or(""));
        }
        let result = http_tiny::http_get(&url, None, None, "UTF-8", timeout_millis);
        match result {
            Ok(r) => {
                if r.code == 200 {
                    // Java: content != null → clearNewLine（:77-80）；content 为
                    // null 的分支（:81-82）在 http_tiny 的 String 形态下不可达，
                    // 见模块 deviations。
                    return Some(Self::clear_new_line(&r.content));
                } else {
                    // Java: log.error "fetch nameserver address failed. statusCode=" + code
                    eprintln!("fetch nameserver address failed. statusCode={}", r.code);
                }
            }
            Err(e) => {
                // Java: catch (IOException) → verbose 才 log.error（:86-89）。
                if verbose {
                    eprintln!("fetch name server address exception: {}", e);
                }
            }
        }
        if verbose {
            // Java: catch 外 errorMsg 拼接（:91-96）——非 200 与异常两路都会走到。
            let mut error_msg = format!(
                "connect to {} failed, maybe the domain name {} not bind in /etc/hosts",
                url,
                mix_all::get_ws_addr()
            );
            error_msg += &faq_suggest_todo(NAME_SERVER_ADDR_NOT_EXIST_URL);
            // Java: log.warn(errorMsg)
            eprintln!("{}", error_msg);
        }
        None
    }

    /// Java: `getNsAddr()`（:100-102）。
    pub fn get_ns_addr(&self) -> Option<&String> {
        self.ns_addr.as_ref()
    }

    /// Java: `setNsAddr(nsAddr)`（:104-106）。
    pub fn set_ns_addr(&mut self, ns_addr: Option<String>) {
        self.ns_addr = ns_addr;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    /// http_tiny.rs `serve_once` 同款（TopAddressing 侧复用）。
    fn serve_once(resp_body: &'static str) -> (String, std::thread::JoinHandle<String>) {
        serve_once_at_path("/", "/", resp_body)
    }

    /// 带请求路径断言的 serve_once（unitName 后缀测试用）——返回的 URL
    /// 必须携带 `base_path`（Java 实形 `http://host/rocketmq/nsaddr`），
    /// 否则 unitName 后缀落在端口上（`127.0.0.1:54176-unit1`）触发
    /// http_tiny "invalid port in url"。`expect_full_path` 为服务端断言
    /// 的完整请求路径（base + `-unit1?nofix=1`）。
    fn serve_once_at_path(
        base_path: &str,
        expect_full_path: &str,
        resp_body: &'static str,
    ) -> (String, std::thread::JoinHandle<String>) {
        let expect_path = expect_full_path.to_string();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut req_bytes = Vec::new();
            let mut buf = [0u8; 1024];
            loop {
                let n = s.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                req_bytes.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&req_bytes).to_string();
                if let Some(hdr_end) = text.find("\r\n\r\n") {
                    let mut want = hdr_end + 4;
                    for line in text[..hdr_end].lines().skip(1) {
                        if let Some(v) = line.strip_prefix("Content-Length:") {
                            want += v.trim().parse::<usize>().unwrap_or(0);
                            break;
                        }
                    }
                    if req_bytes.len() >= want {
                        break;
                    }
                }
            }
            let req = String::from_utf8_lossy(&req_bytes).to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            s.write_all(resp.as_bytes()).unwrap();
            // 断言请求行落在调用方期望的路径上（unitName 后缀面）。
            assert!(
                req.starts_with(&format!("GET {} ", expect_path)),
                "unexpected request line: {}",
                req.lines().next().unwrap_or("")
            );
            req
        });
        (format!("http://{}{}", addr, base_path), h)
    }

    // Java clearNewLine（:48-61）：trim + 首个 \r/\n 截断。
    #[test]
    fn clear_new_line_matches_java() {
        assert_eq!(TopAddressing::clear_new_line("  10.0.0.1:9876  "), "10.0.0.1:9876");
        assert_eq!(TopAddressing::clear_new_line("10.0.0.1:9876\r\nnext"), "10.0.0.1:9876");
        assert_eq!(TopAddressing::clear_new_line("10.0.0.1:9876\nnext"), "10.0.0.1:9876");
        assert_eq!(TopAddressing::clear_new_line("10.0.0.1:9876"), "10.0.0.1:9876");
        // Java: indexOf("\r") 优先于 "\n" —— "a\nb\rc" 首个 \r 在下标 3
        // → substring(0,3) = "a\nb"（\n 在前不影响 \r 优先）。
        assert_eq!(TopAddressing::clear_new_line("a\nb\rc"), "a\nb");
    }

    // Java UtilAll.isBlank（393-402 行）。
    #[test]
    fn is_blank_matches_java() {
        assert!(is_blank(None));
        assert!(is_blank(Some("")));
        assert!(is_blank(Some("   ")));
        assert!(is_blank(Some("\t\r\n")));
        assert!(!is_blank(Some("a")));
        assert!(!is_blank(Some(" a ")));
    }

    // Java fetchNSAddr 200 面（:77-80）：content 带 \r\n 多行 → clearNewLine 截首段。
    #[test]
    fn fetch_success_trims_and_cuts_newline() {
        let (url, h) = serve_once("10.0.0.1:9876;10.0.0.2:9876\r\n");
        let ta = TopAddressing::new(&url);
        let got = ta.fetch_ns_addr().expect("200 必取地址");
        assert_eq!(got, "10.0.0.1:9876;10.0.0.2:9876");
        let req = h.join().unwrap();
        // Java: httpGet(url, null, null, "UTF-8", timeout) —— GET，无查询串。
        assert!(req.starts_with("GET / "), "got: {}", req);
    }

    // Java unitName 面（:69-73）：url + "-" + unitName + "?nofix=1"。
    #[test]
    fn fetch_appends_unit_name_suffix() {
        // wsAddr 带路径（Java 实形 `http://host/rocketmq/nsaddr`）——后缀拼
        // 在整个 url 串尾，落在路径上（http_tiny parse_http_url 在首个 `/`
        // 处切 authority/path，端口解析不受影响）。
        let (url, h) = serve_once_at_path("/rocketmq/nsaddr", "/rocketmq/nsaddr-unit1?nofix=1", "addr");
        let ta = TopAddressing::new_with_unit_name(&url, Some("unit1".to_string()));
        let got = ta.fetch_ns_addr().expect("200 必取地址");
        assert_eq!(got, "addr");
        let req = h.join().unwrap();
        // Java: url = wsAddr + "-" + unitName + "?nofix=1" →
        // `http://host/rocketmq/nsaddr-unit1?nofix=1`。
        assert!(
            req.starts_with("GET /rocketmq/nsaddr-unit1?nofix=1 "),
            "got: {}",
            req
        );
    }

    // Java: 连不上 → catch (IOException) → verbose 拼 errorMsg → 返回 null。
    #[test]
    fn fetch_unreachable_returns_none() {
        // 保留端口几乎不可能监听。
        let ta = TopAddressing::new("http://127.0.0.1:1/rocketmq/nsaddr");
        assert_eq!(ta.fetch_ns_addr(), None);
        // verbose=false：同样 None（仅少日志）。
        assert_eq!(ta.fetch_ns_addr_verbose(false, 500), None);
    }

    // Java verbose errorMsg 面（:91-96）：fixed 串 + getWSAddr() + suggestTodo。
    #[test]
    fn verbose_error_msg_shape() {
        let msg = format!(
            "connect to {} failed, maybe the domain name {} not bind in /etc/hosts{}",
            "http://127.0.0.1:1/rocketmq/nsaddr",
            mix_all::get_ws_addr(),
            faq_suggest_todo(NAME_SERVER_ADDR_NOT_EXIST_URL)
        );
        assert!(msg.starts_with(
            "connect to http://127.0.0.1:1/rocketmq/nsaddr failed, maybe the domain name http://"
        ));
        assert!(msg.contains(" not bind in /etc/hosts"));
        assert!(msg.contains("\nSee http://rocketmq.apache.org/docs/faq/ for further details."));
        assert_eq!(
            NAME_SERVER_ADDR_NOT_EXIST_URL,
            "http://rocketmq.apache.org/docs/faq/"
        );
    }

    // Java 访问器（:100-106）：nsAddr 仅经 get/set 读写。
    #[test]
    fn ns_addr_accessor_roundtrip() {
        let mut ta = TopAddressing::new("http://x");
        assert_eq!(ta.get_ns_addr(), None);
        ta.set_ns_addr(Some("10.0.0.1:9876".to_string()));
        assert_eq!(ta.get_ns_addr().map(|s| s.as_str()), Some("10.0.0.1:9876"));
        ta.set_ns_addr(None);
        assert_eq!(ta.get_ns_addr(), None);
    }
}
