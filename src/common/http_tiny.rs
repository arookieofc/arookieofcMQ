//! 迷你 HTTP 客户端 —— 1:1 对齐 `org.apache.rocketmq.common.utils.HttpTinyClient`
//!（`common/src/main/java/org/apache/rocketmq/common/utils/HttpTinyClient.java`
//! 全文，tag 42df791：118 行，`httpGet/httpPost` + 内嵌 `HttpResult`）。
//!
//! | Rust 项 | Java 源 |
//! |---------|---------|
//! | [`HttpResult`] | 内嵌类 `HttpResult(int code, String content)`（公开 final 字段） |
//! | [`http_get`] | `httpGet(url, headers, paramValues, encoding, readTimeoutMs)`（connect+read 超时皆 `readTimeoutMs`；200 读 input 流、余读 error 流；`finally disconnect`） |
//! | [`http_post`] | `httpPost(...)`（connect 固定 3000ms；`setDoOutput/setDoInput(true)`；body=`encodedContent.getBytes(DEFAULT_CHARSET)`） |
//! | [`encoding_params`] | `encodingParams(paramValues, encoding)`（null → null；`k=v&...`，值 `URLEncoder.encode`） |
//!
//! DEVIATIONS（std-only，无 HTTP/TLS 依赖）：
//! - 仅支持 `http://`（Java `HttpURLConnection` 兼支持 https；此处遇 `https://`
//!   返 `Unsupported` 错——调用方 namesrv endpoint 在 4.9.2 均为 http）。
//! - `URLEncoder.encode` 以手写实现（保留 `A-Za-z0-9.-*_`、空格→`+`、余字节 `%XX`
//!   大写十六进制，按 UTF-8 字节编码，与 Java 对 ASCII 及 CJK（UTF-8 多字节）一致）。
//! - 响应体按 UTF-8 lossy 解码（Java 按 `encoding` 参数解码；std-only 无 charset
//!   依赖，4.9.2 调用点皆 UTF-8，见 `MixAll.DEFAULT_CHARSET`）。
//! - `Client-Version` 头取 `CARGO_PKG_VERSION`（Java `MQVersion.getVersionDesc`）。
//! - 连接每次新建（Java `disconnect` 同语义）；`TcpStream` 读写超时分别对应
//!   connect/read 超时。

use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

/// Java: `HttpTinyClient.HttpResult`（`final int code` + `final String content`）。
#[derive(Debug, Clone)]
pub struct HttpResult {
    /// HTTP 状态码（Java: `code`）。
    pub code: i32,
    /// 响应体（200 为 input 流，否则 error 流；连接失败时本函数直接返 `Err`）。
    pub content: String,
}

impl HttpResult {
    /// Java: `new HttpResult(int code, String content)`。
    pub fn new(code: i32, content: &str) -> Self {
        Self {
            code,
            content: content.to_string(),
        }
    }
}

/// Java `URLEncoder.encode(s, encoding)` 的 ASCII/CJK 一致子集：保留
/// `A-Za-z0-9` + `.-*_`，空格→`+`，余下按 UTF-8 字节 `%XX`（大写）。
pub fn url_encode(raw: &str) -> String {
    let mut out = String::new();
    for b in raw.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => {
                out.push(*b as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

/// Java: `encodingParams(paramValues, encoding)` —— `None`（Java `null`）→ `None`；
/// 扁平 `[k1, v1, k2, v2...]` 组成 `k1=v1&k2=v2`（值经 [`url_encode`]）。
pub fn encoding_params(param_values: Option<&[String]>, _encoding: &str) -> Option<String> {
    let params = param_values?;
    let mut sb = String::new();
    let mut iter = params.iter();
    let mut first = true;
    loop {
        let k = match iter.next() {
            Some(k) => k,
            None => break,
        };
        let v = match iter.next() {
            Some(v) => v,
            None => break,
        };
        if !first {
            sb.push('&');
        }
        first = false;
        sb.push_str(k);
        sb.push('=');
        sb.push_str(&url_encode(v));
    }
    Some(sb)
}

fn parse_http_url(url: &str) -> io::Result<(String, u16, String)> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "only http:// supported"))?;
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].to_string()),
        None => (rest, "/".to_string()),
    };
    let (host, port) = match authority.rfind(':') {
        Some(i) => {
            let port: u16 = authority[i + 1..].parse().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid port in url")
            })?;
            (authority[..i].to_string(), port)
        }
        None => (authority.to_string(), 80),
    };
    Ok((host, port, path))
}

fn flat_headers(headers: Option<&[String]>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if let Some(h) = headers {
        let mut iter = h.iter();
        loop {
            let k = match iter.next() {
                Some(k) => k.clone(),
                None => break,
            };
            let v = match iter.next() {
                Some(v) => v.clone(),
                None => break,
            };
            out.push((k, v));
        }
    }
    out.push((
        "Client-Version".to_string(),
        env!("CARGO_PKG_VERSION").to_string(),
    ));
    out
}

fn do_request(
    method: &str,
    url: &str,
    headers: Option<&[String]>,
    param_values: Option<&[String]>,
    encoding: &str,
    connect_timeout: Duration,
    read_timeout: Duration,
    write_body: bool,
) -> io::Result<HttpResult> {
    let encoded = encoding_params(param_values, encoding);
    let (host, port, mut path) = parse_http_url(url)?;
    let mut body = String::new();
    if method == "GET" {
        if let Some(q) = encoded {
            if !q.is_empty() {
                path.push('?');
                path.push_str(&q);
            }
        }
    } else {
        body = encoded.unwrap_or_default();
    }
    let addr_iter = format!("{}:{}", host, port)
        .to_socket_addrs()?
        .collect::<Vec<_>>();
    let addr = addr_iter.into_iter().next().ok_or_else(|| {
        io::Error::new(io::ErrorKind::NotFound, "dns resolve empty")
    })?;
    let mut stream = TcpStream::connect_timeout(&addr, connect_timeout)?;
    stream.set_read_timeout(Some(read_timeout))?;
    let mut req = format!(
        "{} {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/x-www-form-urlencoded;charset={}\r\nMetaq-Client-RequestTS: {}\r\n",
        method,
        path,
        host,
        encoding,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0)
    );
    for (k, v) in flat_headers(headers) {
        req.push_str(&format!("{}: {}\r\n", k, v));
    }
    if write_body {
        req.push_str(&format!("Content-Length: {}\r\n", body.as_bytes().len()));
    }
    req.push_str("Connection: close\r\n\r\n");
    stream.write_all(req.as_bytes())?;
    if write_body {
        stream.write_all(body.as_bytes())?;
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw).to_string();
    let code = text
        .lines()
        .next()
        .and_then(|line| {
            let mut parts = line.split_whitespace();
            parts.next()?;
            parts.next()?.parse::<i32>().ok()
        })
        .unwrap_or(-1);
    let content = match text.find("\r\n\r\n") {
        Some(i) => text[i + 4..].to_string(),
        None => String::new(),
    };
    Ok(HttpResult::new(code, &content))
}

/// Java: `httpGet(url, headers, paramValues, encoding, readTimeoutMs)`。
pub fn http_get(
    url: &str,
    headers: Option<&[String]>,
    param_values: Option<&[String]>,
    encoding: &str,
    read_timeout_ms: u64,
) -> io::Result<HttpResult> {
    let t = Duration::from_millis(read_timeout_ms);
    do_request("GET", url, headers, param_values, encoding, t, t, false)
}

/// Java: `httpPost(url, headers, paramValues, encoding, readTimeoutMs)`
/// （connect 固定 3000ms，见 Java 源码）。
pub fn http_post(
    url: &str,
    headers: Option<&[String]>,
    param_values: Option<&[String]>,
    encoding: &str,
    read_timeout_ms: u64,
) -> io::Result<HttpResult> {
    do_request(
        "POST",
        url,
        headers,
        param_values,
        encoding,
        Duration::from_millis(3000),
        Duration::from_millis(read_timeout_ms),
        true,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    // Java encodingParams：null→null；值 URLEncoder（含空格/CJK）。
    #[test]
    fn encoding_params_matches_java() {
        assert_eq!(encoding_params(None, "UTF-8"), None);
        assert_eq!(
            encoding_params(
                Some(&["a".to_string(), "1".to_string(), "b".to_string(), "x y".to_string()]),
                "UTF-8"
            ),
            Some("a=1&b=x+y".to_string())
        );
        assert_eq!(url_encode("a中"), "a%E4%B8%AD");
        assert_eq!(
            encoding_params(Some(&["k".to_string(), "a中".to_string()]), "UTF-8"),
            Some("k=a%E4%B8%AD".to_string())
        );
    }

    fn serve_once(resp_body: &'static str) -> (String, std::thread::JoinHandle<(String, String)>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            // 读到头结束 + Content-Length 体（POST 体与头分两次 write 到达，避免 RST）。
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
            let request_line = req.lines().next().unwrap_or("").to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            s.write_all(resp.as_bytes()).unwrap();
            (request_line, req)
        });
        (format!("http://{}", addr), h)
    }

    // Java httpGet/httpPost：请求行 + 头 + 体落点。
    #[test]
    fn get_and_post_round_trip() {
        let (url, h) = serve_once("hello");
        let r = http_get(&url, None, Some(&["a".to_string(), "1".to_string()]), "UTF-8", 5_000)
            .unwrap();
        assert_eq!((r.code, r.content.as_str()), (200, "hello"));
        let (request_line, full) = h.join().unwrap();
        assert!(request_line.starts_with("GET /?a=1 "), "got: {}", request_line);
        assert!(full.contains("Client-Version:"));
        assert!(full.contains("Metaq-Client-RequestTS:"));

        let (url, h) = serve_once("ok-post");
        let r = http_post(
            &url,
            Some(&["H".to_string(), "V".to_string()]),
            Some(&["k".to_string(), "v v".to_string()]),
            "UTF-8",
            5_000,
        )
        .unwrap();
        assert_eq!((r.code, r.content.as_str()), (200, "ok-post"));
        let (request_line, full) = h.join().unwrap();
        assert!(request_line.starts_with("POST / "), "got: {}", request_line);
        assert!(full.contains("H: V"));
        assert!(full.ends_with("k=v+v"));
    }

    // https 无 std TLS：明确拒绝（Java 支持，见偏差）。
    #[test]
    fn https_rejected() {
        assert!(http_get("https://x/", None, None, "UTF-8", 500).is_err());
    }
}
