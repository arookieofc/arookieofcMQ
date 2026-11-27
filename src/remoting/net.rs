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
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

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

    /// Java: `NettyRemotingAbstract#invokeAsync(addr, request, timeoutMillis, invokeCallback)`
    /// + `NettyRemotingClient#invokeAsync`（按 addr 找 channel）。
    ///
    /// std-only 映射（无 channel 池/ResponseFuture 扫描表，以线程代之）：
    /// 新起一个 `remoting-invoke-async` worker 线程，在线程内走已有同步路径
    /// （`write_frame` → `read_frame` → opaque 配对，见 `invoke_sync`），
    /// 成功与超时/异常一律经 [`shared_callback_executor`] 投递到回调执行器，
    /// 绝不在网络线程直接跑用户回调（Java `executeInvokeCallback` 同义）。
    ///
    /// Java 超时语义：`scanResponseTable` 剔除过期 future，
    /// `operationComplete` 拿到 `response == null`；本实现把超时直接转为
    /// [`InvokeError::Timeout`] 走 `on_exception`（与上层 `SendCallback`
    /// 的 onSuccess/onException 两路形态对齐）。
    pub fn invoke_async(
        addr: &str,
        request: RemotingCommand,
        timeout_ms: u64,
        callback: Arc<dyn InvokeCallback>,
    ) {
        let addr = addr.to_string();
        std::thread::Builder::new()
            .name("remoting-invoke-async".to_string())
            .spawn(move || {
                let outcome = Self::invoke_sync_with_timeout(&addr, request, timeout_ms);
                let executor = shared_callback_executor();
                match outcome {
                    Ok(response) => {
                        let _ = executor.execute(move || callback.on_success(response));
                    }
                    Err(err) => {
                        let _ = executor.execute(move || callback.on_exception(err));
                    }
                }
            })
            .expect("invoke_async worker thread spawn failed");
    }

    /// worker 线程内的同步调用（含超时）：`invoke_sync` 的帧序列
    /// （`write_frame` → `read_frame` → opaque 配对）加上连接/读写超时。
    ///
    /// Java 对照：`invokeAsyncImpl`（opaque 配对）+ `connectTimeoutMillis`
    ///（`NettyClientConfig`）+ `ResponseFuture#isTimeout`（读等待超时）。
    fn invoke_sync_with_timeout(
        addr: &str,
        mut request: RemotingCommand,
        timeout_ms: u64,
    ) -> Result<RemotingCommand, InvokeError> {
        // `invoke_sync` 用 `self.next_opaque` 覆盖；静态异步入口无 self，
        // 以进程级序号覆盖（Java opaque 发送侧生成同义）。
        static ASYNC_OPAQUE: AtomicI64 = AtomicI64::new(0);
        request.opaque = ASYNC_OPAQUE.fetch_add(1, Ordering::SeqCst);

        let timeout = Duration::from_millis(timeout_ms);
        let sock_addr = addr
            .to_socket_addrs()
            .map_err(|e| {
                InvokeError::Connect(format!("resolve/connect {} failed: {}", addr, e))
            })?
            .next()
            .ok_or_else(|| InvokeError::Connect(format!("resolve {}: no address", addr)))?;
        let mut stream = TcpStream::connect_timeout(&sock_addr, timeout).map_err(|e| {
            InvokeError::Connect(format!("connect {} failed: {}", addr, e))
        })?;
        stream
            .set_write_timeout(Some(timeout))
            .map_err(InvokeError::Io)?;
        stream
            .set_read_timeout(Some(timeout))
            .map_err(InvokeError::Io)?;
        protocol::write_frame(&mut stream, &request)
            .map_err(|e| InvokeError::SendRequest(format!("send {} failed: {}", addr, e)))?;
        let response = protocol::read_frame(&mut stream).map_err(|e| {
            use std::io::ErrorKind;
            if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) {
                // Java: ResponseFuture 超时 → response == null → 异常回调
                //（Windows 报 TimedOut，Unix 报 WouldBlock，见既有 oneway 探测注释）。
                InvokeError::Timeout(format!(
                    "wait response from {} timeout after {}ms (opaque={})",
                    addr, timeout_ms, request.opaque
                ))
            } else {
                InvokeError::Io(e)
            }
        })?;
        // Java: responseTable 按 opaque 配对（`invoke_sync` 同一校验）。
        if response.opaque != request.opaque {
            return Err(InvokeError::OpaqueMismatch {
                expected: request.opaque,
                actual: response.opaque,
            });
        }
        Ok(response)
    }
}

// ---------------------------------------------------------------------------
// 异步回调抽象与回调执行器 —— 对齐 `InvokeCallback` + `callbackExecutor`
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.remoting.InvokeCallback#operationComplete`
/// 取上层两路形态（`SendCallback#onSuccess` / `onException`，
/// 见 `DefaultMQProducerImpl-tx` 用法）：成功走 [`InvokeCallback::on_success`]，
/// 超时/连接/发送/配对失败走 [`InvokeCallback::on_exception`]。
///
/// 实现者须线程安全：回调经 [`CallbackExecutor`] 投递，在其 worker 线程执行。
pub trait InvokeCallback: Send + Sync + 'static {
    /// 收到配对响应（opaque 一致）。
    fn on_success(&self, response: RemotingCommand);
    /// 超时、连接/发送失败或 opaque 配对失败。
    fn on_exception(&self, err: InvokeError);
}

/// `invoke_async` 失败回调的错误载体 —— Java
/// `org.apache.rocketmq.remoting.exception.*` 对应小类。
#[derive(Debug)]
pub enum InvokeError {
    /// Java: `RemotingTimeoutException` —— 连接建立或响应等待超时。
    Timeout(String),
    /// Java: `RemotingConnectException` —— 地址解析/TCP 连接建立失败。
    Connect(String),
    /// Java: `RemotingSendRequestException` —— 请求帧写出失败。
    SendRequest(String),
    /// 响应 opaque 与请求不一致（Java `responseTable` 按 opaque 配对失败同义）。
    OpaqueMismatch { expected: i64, actual: i64 },
    /// 其他 IO 失败兜底。
    Io(std::io::Error),
}

impl std::fmt::Display for InvokeError {
    // 会师注记：文案按 `MQClientAPIImpl#onExceptionImpl` 上层口径（568/571-573 行）
    // `MQClientException("send request failed"/"wait response timeout {ms}ms"/"unknown reason")`
    // 对齐，而非 remoting 异常类名 —— Display 输出直接流入 `SendCallback#onException`
    // 的 err 字符串，调用方面已按此断言。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InvokeError::Timeout(msg) => write!(f, "wait response timeout: {}", msg),
            InvokeError::Connect(msg) => write!(f, "send request failed: {}", msg),
            InvokeError::SendRequest(msg) => write!(f, "send request failed: {}", msg),
            InvokeError::OpaqueMismatch { expected, actual } => write!(
                f,
                "unknown reason: opaque mismatch (expected {}, actual {})",
                expected, actual
            ),
            InvokeError::Io(e) => write!(f, "unknown reason: {}", e),
        }
    }
}

impl std::error::Error for InvokeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            InvokeError::Io(e) => Some(e),
            _ => None,
        }
    }
}

/// Java: `NettyRemotingAbstract#getCallbackExecutor()` —— 回调执行器。
///
/// Java 默认 `callbackExecutor` 为固定线程池（`publicExecutorNums` configurable）；
/// std-only 版以**单 worker 线程 + 无界 mpsc 队列**实现：用户回调一律排队到该
/// 线程串行执行，绝不在网络读写线程上直接运行。单个任务 panic 被隔离
/// （Java `FutureTask` 吞异常同义），不杀死执行器线程。
pub struct CallbackExecutor {
    tx: mpsc::Sender<Box<dyn FnOnce() + Send + 'static>>,
}

impl CallbackExecutor {
    /// 启动执行器线程（`remoting-callback-executor`）。
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel::<Box<dyn FnOnce() + Send + 'static>>();
        std::thread::Builder::new()
            .name("remoting-callback-executor".to_string())
            .spawn(move || {
                while let Ok(task) = rx.recv() {
                    let _ =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || task()));
                }
            })
            .expect("callback executor thread spawn failed");
        Self { tx }
    }

    /// 投递一个回调任务到执行器队列（FIFO，调用方永不阻塞于用户回调）。
    pub fn execute<F>(&self, task: F) -> Result<(), mpsc::SendError<()>>
    where
        F: FnOnce() + Send + 'static,
    {
        self.tx.send(Box::new(task)).map_err(|_| mpsc::SendError(()))
    }
}

impl Clone for CallbackExecutor {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

impl Default for CallbackExecutor {
    fn default() -> Self {
        Self::new()
    }
}

/// 进程共享的默认回调执行器 —— `invoke_async` 的投递目标
///（Java 客户端持有的 `callbackExecutor` 实例同义）。
pub fn shared_callback_executor() -> &'static CallbackExecutor {
    static EXECUTOR: std::sync::OnceLock<CallbackExecutor> = std::sync::OnceLock::new();
    EXECUTOR.get_or_init(CallbackExecutor::new)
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

    // -----------------------------------------------------------------------
    // invokeAsync 地基单测
    // -----------------------------------------------------------------------

    /// 通道式回调：把 on 成功/on 异常两路转成 mpsc，便于测试线程断言。
    /// 同时记录回调执行线程名，用于断言“回调跑在 callbackExecutor 上”。
    enum AsyncOutcome {
        Success { code: i32, thread: String },
        Exception { timeout: bool, thread: String },
    }

    struct ChannelCallback {
        tx: mpsc::Sender<AsyncOutcome>,
    }

    impl InvokeCallback for ChannelCallback {
        fn on_success(&self, response: RemotingCommand) {
            let thread = std::thread::current()
                .name()
                .unwrap_or("<unnamed>")
                .to_string();
            let _ = self.tx.send(AsyncOutcome::Success {
                code: response.code,
                thread,
            });
        }

        fn on_exception(&self, err: InvokeError) {
            let thread = std::thread::current()
                .name()
                .unwrap_or("<unnamed>")
                .to_string();
            let _ = self.tx.send(AsyncOutcome::Exception {
                timeout: matches!(err, InvokeError::Timeout(_)),
                thread,
            });
        }
    }

    /// 成功回调：server 正常回包 → on_success 收到配对响应，
    /// 且回调跑在 callbackExecutor 线程（非调用线程、非网络 worker 线程）。
    #[test]
    fn invoke_async_success_callback() {
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        server.register_processor(RequestCode::SendMessage, Arc::new(|cmd| {
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
            resp.body = Some(b"stored".to_vec());
            resp
        }));
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let (tx, rx) = mpsc::channel();
        let mut req = RemotingCommand::create_request(RequestCode::SendMessage);
        req.body = Some(b"payload".to_vec());
        RemotingClient::invoke_async(
            &addr.to_string(),
            req,
            5000,
            Arc::new(ChannelCallback { tx }),
        );

        match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(AsyncOutcome::Success { code, thread }) => {
                assert_eq!(code, ResponseCode::Success as i32);
                // 回调须由 callbackExecutor 投递：既不是测试调用线程，
                // 也不是匿名的 invoke_async worker 线程。
                assert_eq!(
                    thread, "remoting-callback-executor",
                    "on_success 必须跑在 callbackExecutor 线程"
                );
            }
            Ok(AsyncOutcome::Exception { .. }) => panic!("正常响应不得走 on_exception"),
            Err(_) => panic!("invoke_async 成功回调超时未送达"),
        }

        std::thread::sleep(Duration::from_millis(10));
    }

    /// 超时异常回调：server 只收不回 → 读等待超时 → on_exception(Timeout)，
    /// 同样经 callbackExecutor 投递。
    #[test]
    fn invoke_async_timeout_goes_to_exception_callback() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        // 黑洞 server：消费请求帧后静默（Java scanResponseTable 超时同义）。
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let _ = protocol::read_frame(&mut stream);
                std::thread::sleep(Duration::from_secs(5));
            }
        });

        let (tx, rx) = mpsc::channel();
        let req = RemotingCommand::create_request(RequestCode::HeartBeat);
        RemotingClient::invoke_async(&addr.to_string(), req, 300, Arc::new(ChannelCallback { tx }));

        match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(AsyncOutcome::Exception { timeout, thread }) => {
                assert!(timeout, "静默 server 必须映射为 InvokeError::Timeout");
                assert_eq!(
                    thread, "remoting-callback-executor",
                    "on_exception 必须跑在 callbackExecutor 线程"
                );
            }
            Ok(AsyncOutcome::Success { .. }) => panic!("超时不得走 on_success"),
            Err(_) => panic!("invoke_async 超时回调超时未送达"),
        }
    }

    /// 执行器线程投递：CallbackExecutor 单 worker 线程 + 队列，
    /// 任务 FIFO 串行、与提交线程不同线程。
    #[test]
    fn callback_executor_dispatches_on_single_worker_thread() {
        let executor = CallbackExecutor::new();
        let me = std::thread::current().id();
        let (tx, rx) = mpsc::channel::<(usize, std::thread::ThreadId, String)>();
        for i in 0..3usize {
            let tx = tx.clone();
            executor
                .execute(move || {
                    let cur = std::thread::current();
                    tx.send((i, cur.id(), cur.name().unwrap_or("").to_string()))
                        .unwrap();
                })
                .expect("投递不得失败");
        }
        drop(tx);

        let mut got = Vec::new();
        for _ in 0..3 {
            got.push(rx.recv_timeout(Duration::from_secs(10)).expect("任务须执行"));
        }
        // FIFO 串行
        let order: Vec<usize> = got.iter().map(|(i, _, _)| *i).collect();
        assert_eq!(order, vec![0, 1, 2], "执行器须按投递顺序串行执行");
        // 同一 worker 线程，且不是提交线程
        assert_eq!(got[0].1, got[1].1, "单 worker 线程");
        assert_eq!(got[1].1, got[2].1, "单 worker 线程");
        assert_ne!(got[0].1, me, "回调不得跑在提交线程");
        for (_, _, name) in &got {
            assert_eq!(name, "remoting-callback-executor");
        }
    }
}
