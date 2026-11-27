//! RemotingServer / RemotingClient —— 1:1 对齐
//! `org.apache.rocketmq.remoting.netty.NettyRemotingServer` / `NettyRemotingClient`
//!
//! Java 版基于 Netty（EventLoopGroup + LengthFieldBasedFrameDecoder）；
//! Rust std-only 版用 `std::net::TcpListener/TcpStream` + 手工分帧
//! （协议层的 `read_frame`/`write_frame` 已在 protocol.rs 实现）。
//!
//! 调用链对齐：
//! ```text
//! Java:   Channel → NettyDecoder → processRequestCommand → Processor.processRequest
//! 本项目: TcpStream → protocol::read_frame → dispatch → processor(RequestCode, cmd)
//! ```

use std::collections::HashMap;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use super::command::{RemotingCommand, RequestCode, ResponseCode};
use super::protocol;

/// Java: Pair<NettyRequestProcessor, ExecutorService> —— 处理器注册表
pub type ProcessorFn = Arc<dyn Fn(&RemotingCommand) -> RemotingCommand + Send + Sync>;

// ---------------------------------------------------------------------------
// RemotingServer —— 对齐 NettyRemotingServer
// ---------------------------------------------------------------------------

pub struct RemotingServer {
    listener: TcpListener,
    /// Java: processorTable: HashMap<RequestCode, Pair<Processor, Executor>>
    processor_table: Mutex<HashMap<i32, ProcessorFn>>,
    /// Java: defaultProcessor（未注册 code 时兜底）
    default_processor: Mutex<Option<ProcessorFn>>,
}

impl RemotingServer {
    /// Java: NettyRemotingServer#start → bind(listenPort)
    pub fn bind(addr: &str) -> std::io::Result<Self> {
        Ok(Self {
            listener: TcpListener::bind(addr)?,
            processor_table: Mutex::new(HashMap::new()),
            default_processor: Mutex::new(None),
        })
    }

    pub fn local_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        self.listener.local_addr()
    }

    /// Java: registerProcessor(RequestCode, NettyRequestProcessor, ExecutorService)
    pub fn register_processor(&self, code: RequestCode, f: ProcessorFn) {
        self.processor_table
            .lock()
            .unwrap()
            .insert(code as i32, f);
    }

    /// Java: registerDefaultProcessor
    pub fn register_default_processor(&self, f: ProcessorFn) {
        *self.default_processor.lock().unwrap() = Some(f);
    }

    /// Java: NettyRemotingServer 的 netty eventLoop —— accept 循环 + 每连接
    /// 独立线程（`channelActive` 后 pipeline 在 eventLoop 上并发跑请求；
    /// 此处每连接一线程同步跑读循环，同构并发语义）。
    ///
    /// 注意：旧实现曾在 accept 循环内同步 `serve_connection`，一个未关闭的
    /// 长连接会饿死后续所有新连接（事务回查 37 短连即因此被主 client 长连
    /// 挡住）。std-only 无 eventLoop，此处以线程代之。
    ///
    /// 阻塞运行（`-> !`）；调用方须以 `Arc<RemotingServer>` 持有
    /// （accept 循环与各连接线程共享处理器表）。
    pub fn run(self: &Arc<Self>) -> ! {
        loop {
            match self.listener.accept() {
                Ok((stream, _addr)) => {
                    // Java: channelActive → pipeline 就绪；每连接一线程跑读循环
                    let this = Arc::clone(self);
                    std::thread::spawn(move || this.serve_connection(stream));
                }
                Err(_) => continue,
            }
        }
    }

    fn serve_connection(&self, mut stream: TcpStream) {
        loop {
            let cmd = match protocol::read_frame(&mut stream) {
                Ok(c) => c,
                Err(_) => return, // 连接关闭或协议错误
            };
            let mut response = self.dispatch(&cmd);
            // Java: processRequestCommand —— 对所有响应路径统一强制
            //   response.setOpaque(opaque); response.markResponseType();
            // 处理器无须（也不能）自己决定 opaque 与响应标记
            response.opaque = cmd.opaque;
            response.flag |= 1; // bit0 → response
            // Java: if (!cmd.isOnewayRPC()) { ... writeAndFlush(response) }
            // —— 判的是请求的 oneway 位；处理器产物的响应帧从不带该位
            if cmd.is_oneway() {
                continue; // oneway 请求永远不写响应帧
            }
            if protocol::write_frame(&mut stream, &response).is_err() {
                return;
            }
        }
    }

    /// Java: processRequestCommand —— 按 code 路由到注册的 processor
    fn dispatch(&self, cmd: &RemotingCommand) -> RemotingCommand {
        let table = self.processor_table.lock().unwrap();
        if let Some(processor) = table.get(&cmd.code) {
            return processor(cmd);
        }
        drop(table);
        if let Some(default) = self.default_processor.lock().unwrap().as_ref() {
            return default(cmd);
        }
        // Java: 无 processor →
        //   createResponseCommand(REQUEST_CODE_NOT_SUPPORTED,
        //     " request type " + cmd.getCode() + " not supported")
        let mut resp = RemotingCommand::create_response(ResponseCode::RequestCodeNotSupported, cmd.opaque);
        resp.remark = Some(format!(" request type {} not supported", cmd.code));
        resp
    }
}

// ---------------------------------------------------------------------------
// RemotingClient —— 对齐 NettyRemotingClient
// ---------------------------------------------------------------------------

pub struct RemotingClient {
    addr: String,
    stream: Mutex<TcpStream>,
    /// Java: opaque → ResponseFuture 配对表（同步调用形态下仅校验回包 opaque）
    next_opaque: AtomicI64,
}

impl RemotingClient {
    /// Java: connect(addr)
    pub fn connect(addr: &str) -> std::io::Result<Self> {
        Ok(Self {
            addr: addr.to_string(),
            stream: Mutex::new(TcpStream::connect(addr)?),
            next_opaque: AtomicI64::new(0),
        })
    }

    /// Java: invokeSync(addr, request, timeoutMillis)
    ///
    /// 发请求 → 阻塞读响应 → 校验 opaque 配对。
    pub fn invoke_sync(&self, mut request: RemotingCommand) -> std::io::Result<RemotingCommand> {
        // 客户端侧覆盖 opaque，与 command.rs 的静态序号解耦（Java 同义）
        request.opaque = self.next_opaque.fetch_add(1, Ordering::SeqCst);
        let mut guard = self.stream.lock().unwrap();
        let stream: &mut TcpStream = &mut *guard;
        protocol::write_frame(stream, &request)?;
        let response = protocol::read_frame(stream)?;
        if response.opaque != request.opaque {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "opaque mismatch",
            ));
        }
        Ok(response)
    }

    /// Java: invokeOneway(addr, request, timeoutMillis) —— 不等待响应。
    ///
    /// 与 invokeSync 同样覆盖 opaque（Java 的 opaque 生成在发送侧），
    /// 只是发完即返回；服务器侧对 oneway 请求不回包。
    pub fn invoke_oneway(&self, mut request: RemotingCommand) -> std::io::Result<()> {
        request.opaque = self.next_opaque.fetch_add(1, Ordering::SeqCst);
        request.mark_oneway();
        let mut guard = self.stream.lock().unwrap();
        protocol::write_frame(&mut *guard, &request)
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// 端到端：client 发 SEND_MESSAGE → server 注册的 processor 回 SUCCESS
    #[test]
    fn server_client_roundtrip() {
        // 测试挑一个空闲端口：bind :0
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        server.register_processor(RequestCode::SendMessage, Arc::new(|cmd| {
            let mut resp = RemotingCommand::create_response(
                ResponseCode::Success,
                cmd.opaque,
            );
            resp.set_ext_field("storedTopic", cmd.get_ext_field("topic").unwrap_or(""));
            resp.body = Some(b"stored".to_vec());
            resp
        }));

        // accept 循环放后台线程（Java: netty eventLoop 线程）
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let client = RemotingClient::connect(&addr.to_string()).unwrap();
        let mut req = RemotingCommand::create_request(RequestCode::SendMessage);
        req.set_ext_field("topic", "TopicTest");
        req.body = Some(b"payload".to_vec());

        let resp = client
            .invoke_sync(req)
            .expect("同步调用必须成功");
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.get_ext_field("storedTopic"), Some("TopicTest").map(|s| s.to_string()).as_deref());
        assert_eq!(resp.body.as_deref(), Some(&b"stored"[..]));
    }

    /// 未注册 code → REQUEST_CODE_NOT_SUPPORTED 兜底
    /// （Java: processRequestCommand else 分支，RemotingSysResponseCode=3）
    #[test]
    fn unknown_code_falls_back_to_request_code_not_supported() {
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let client = RemotingClient::connect(&addr.to_string()).unwrap();
        let req = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        let resp = client.invoke_sync(req).unwrap();
        assert_eq!(
            resp.code,
            ResponseCode::RequestCodeNotSupported as i32,
            "无 processor 兜底码须为 REQUEST_CODE_NOT_SUPPORTED(3) 而非 SYSTEM_ERROR(1)"
        );
        assert!(resp.is_response(), "框架必须强制 markResponseType");
        assert!(
            resp.remark.as_deref().unwrap_or("").contains("not supported"),
            "remark 对齐 Java: ' request type N not supported'"
        );

        // 休眠规避连接关闭竞态（Windows 下立即 drop 有几率 RST 未送达）
        std::thread::sleep(Duration::from_millis(10));
    }

    /// Java: if (!cmd.isOnewayRPC()) { ... writeAndFlush(response) } ——
    /// oneway 请求（flag bit1=1）永远不写响应帧。
    ///
    /// 探测：在同一连接上发 oneway 请求后限时读。旧缺陷（检查
    /// response.is_oneway()，处理器产物的该位恒 false）会误回包 →
    /// 读命中响应字节；正确实现判 cmd.is_oneway() → 服务器不写任何
    /// 字节 → 读超时（TimedOut/WouldBlock）或对端无输出关闭（Ok(0)）。
    #[test]
    fn oneway_request_gets_no_response_frame() {
        use std::io::ErrorKind;

        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        server.register_processor(RequestCode::HeartBeat, Arc::new(|cmd| {
            // 探针处理器：返回普通响应帧（不含 oneway 位）。
            // 旧实现检查 response.is_oneway()（恒 false）→ 误回包；
            // 正确实现判 cmd.is_oneway() → 不回包
            RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
        }));
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let mut stream = TcpStream::connect(addr).unwrap();
        let mut req = RemotingCommand::create_request(RequestCode::HeartBeat);
        req.mark_oneway();
        protocol::write_frame(&mut stream, &req).expect("oneway 帧写出失败");

        stream
            .set_read_timeout(Some(Duration::from_millis(300)))
            .unwrap();
        let mut buf = [0u8; 8];
        match std::io::Read::read(&mut stream, &mut buf) {
            Ok(0) => {} // 对端未写任何字节即关闭 —— 无响应帧
            Ok(n) => panic!(
                "oneway 请求不得回包（读到 {} 字节: {:?}）",
                n,
                &buf[..n]
            ),
            Err(e) if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => {
                // 超时 = 服务器未写任何字节 —— 正确行为
            }
            Err(e) => panic!("探测读失败: {}", e),
        }

        // 休眠规避连接关闭竞态（Windows 下立即 drop 有几率 RST 未送达）
        std::thread::sleep(Duration::from_millis(10));
    }

    /// Java processRequestCommand 对所有响应路径统一强制
    /// response.setOpaque(request.opaque) + markResponseType() ——
    /// 处理器无须（也不能）自己决定 opaque 与响应标记。
    ///
    /// 探针处理器故意返回错误 opaque(999) 且不置响应位 —— 框架必须纠正。
    #[test]
    fn framework_normalizes_response_opaque_and_type() {
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        server.register_processor(RequestCode::HeartBeat, Arc::new(|_cmd| {
            let mut wrong = RemotingCommand::create_response(ResponseCode::Success, 999);
            wrong.flag = 0; // 未置响应位
            wrong
        }));
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let client = RemotingClient::connect(&addr.to_string()).unwrap();
        let req = RemotingCommand::create_request(RequestCode::HeartBeat);
        let resp = client
            .invoke_sync(req)
            .expect("框架须回填 opaque，配对不得失败");
        assert!(resp.is_response(), "框架须强制 markResponseType");
        assert_eq!(resp.code, ResponseCode::Success as i32);

        std::thread::sleep(Duration::from_millis(10));
    }
}
