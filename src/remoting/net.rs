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

    /// Java: NettyRemotingServer 的 netty eventLoop —— 单线程 accept 循环。
    ///
    /// 阻塞运行；每连接串行处理请求（Java 版每连接一个 channel pipeline，
    /// 请求由 processor 线程池处理 —— std-only 版简化为连接内同步）。
    pub fn run(&self) -> ! {
        loop {
            match self.listener.accept() {
                Ok((stream, _addr)) => {
                    // Java: channelActive → pipeline 就绪；此处直接进入读循环
                    self.serve_connection(stream);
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
            let response = self.dispatch(&cmd);
            if response.is_oneway() {
                continue; // Java: oneway 请求不回包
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
        // Java: 无 processor → SYSTEM_ERROR 响应
        RemotingCommand::create_response(ResponseCode::SystemError, cmd.opaque)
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

    /// 未注册 code → SYSTEM_ERROR 兜底（Java: defaultProcessor 缺省行为）
    #[test]
    fn unknown_code_falls_back_to_system_error() {
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let client = RemotingClient::connect(&addr.to_string()).unwrap();
        let req = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        let resp = client.invoke_sync(req).unwrap();
        assert_eq!(resp.code, ResponseCode::SystemError as i32);

        // 休眠规避连接关闭竞态（Windows 下立即 drop 有几率 RST 未送达）
        std::thread::sleep(Duration::from_millis(10));
    }
}
