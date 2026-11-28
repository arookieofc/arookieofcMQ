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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use super::command::{RemotingCommand, RequestCode, ResponseCode};
use super::protocol;

/// Java: Pair<NettyRequestProcessor, ExecutorService> —— 处理器注册表
pub type ProcessorFn = Arc<dyn Fn(&RemotingCommand) -> RemotingCommand + Send + Sync>;

/// Java: `NettyRequestProcessor#processRequest(ctx, request)` 的通道记名版 ——
/// 第二参为本次连接的通道身份（`ctx.channel()` 的 std-only 对等物，
/// 见 `RouteInfoManager#register_broker_with_topic_configs_and_channel`）。
/// namesrv 注册用此型（`register_default_processor_with_channel`），
/// 其余 processor 沿用无通道的 `ProcessorFn`。
pub type ChannelAwareProcessorFn =
    Arc<dyn Fn(&RemotingCommand, u64) -> RemotingCommand + Send + Sync>;

// ---------------------------------------------------------------------------
// RPCHook —— 对齐 `org.apache.rocketmq.remoting.RPCHook`
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.remoting.RPCHook`（4.9.2 tag
/// `remoting/src/main/java/org/apache/rocketmq/remoting/RPCHook.java` 全文 2 方法）。
///
/// 调用点对齐（4.9.2 tag 行号）：
/// - server `processRequestCommand`（`NettyRemotingAbstract.java:203/207` 行）：
///   处理器执行前 `doBeforeRpcHooks(remoteAddr, cmd)`，响应回调内
///   `doAfterRpcHooks(remoteAddr, cmd, response)`（无匹配 processor 的
///   `REQUEST_CODE_NOT_SUPPORTED` 直写路径不经过 hooks）；
/// - client `invokeSync`（`NettyRemotingClient.java:372/378` 行）：before + after；
/// - client `invokeAsync`（同文件 `522` 行）与 `invokeOneway`（`545` 行）：
///   仅 before（after 由回调/无响应代替）。
///
/// Rust 侧 `SendMessageHook`（`client::mq_client_api`）是 producer 业务层钩子，
/// 与本 trait（remoting 传输层钩子）分层不同，两者并存。
pub trait RpcHook: Send + Sync + 'static {
    /// Java: `doBeforeRequest(remoteAddr, request)`。
    fn do_before_request(&self, remote_addr: &str, request: &RemotingCommand);
    /// Java: `doAfterResponse(remoteAddr, request, response)`。
    fn do_after_response(
        &self,
        remote_addr: &str,
        request: &RemotingCommand,
        response: &RemotingCommand,
    );
}

// ---------------------------------------------------------------------------
// 通道监听 —— 对齐 `org.apache.rocketmq.remoting.ChannelEventListener`
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.remoting.ChannelEventListener`（4.9.2 tag
/// `remoting/src/main/java/org/apache/rocketmq/remoting/ChannelEventListener.java`
/// 全文 4 方法：connect/close/exception/idle）。
///
/// namesrv 侧实现见 `crate::namesrv::route::BrokerHousekeepingService`
///（`NamesrvController#initialize` 80 行以其构造 `NettyRemotingServer`）。
pub trait ChannelEventListener: Send + Sync + 'static {
    /// Java: `onChannelConnect(remoteAddr, channel)`。`channel_id` 为本次连接的
    /// 通道身份（与处理器侧记名同一编号；namesrv 侧断连时据此 `==` 定位）。
    fn on_channel_connect(&self, _remote_addr: &str, _channel_id: u64) {}
    /// Java: `onChannelClose(remoteAddr, channel)`。
    fn on_channel_close(&self, _remote_addr: &str, _channel_id: u64) {}
    /// Java: `onChannelException(remoteAddr, channel)`。
    fn on_channel_exception(&self, _remote_addr: &str, _channel_id: u64) {}
    /// Java: `onChannelIdle(remoteAddr, channel)`。
    fn on_channel_idle(&self, _remote_addr: &str, _channel_id: u64) {}
}

// ---------------------------------------------------------------------------
// 许可门 —— 对齐 `NettyRemotingAbstract` 的 semaphoreOneway/semaphoreAsync
// ---------------------------------------------------------------------------

/// Java: `NettyServerConfig` 默认（`NettyServerConfig.java`）：
/// serverOnewaySemaphoreValue=256，serverAsyncSemaphoreValue=64。
pub const SERVER_ONEWAY_PERMITS: usize = 256;
/// Java: 同上，server async 64。
pub const SERVER_ASYNC_PERMITS: usize = 64;
/// Java: `NettySystemConfig#CLIENT_ONEWAY_SEMAPHORE_VALUE` 默认 65535
///（`NettySystemConfig.java`，`com.rocketmq.remoting.clientOnewaySemaphoreValue`）。
pub const CLIENT_ONEWAY_PERMITS: usize = 65535;
/// Java: `NettySystemConfig#CLIENT_ASYNC_SEMAPHORE_VALUE` 默认 65535。
pub const CLIENT_ASYNC_PERMITS: usize = 65535;

/// Java: `java.util.concurrent.Semaphore(permits, true)`（公平模式，
/// `NettyRemotingAbstract.java:116-118` 行）的 std-only 对齐：
/// 计数信号量 + `Condvar` 等待。`try_acquire(timeout)` 对齐
/// `tryAcquire(timeout, MILLISECONDS)`（`invokeAsyncImpl:455` /
/// `invokeOnewayImpl:534` 行）：有空闲立即取走；`timeout==0` 无空闲立即
/// 返回 `None`；否则等到超时。
///
/// 偏差注记（C1 复核，仍准确）：B1 注记"无 SemaphoreAsync、无界线程"中
/// "无界线程"指 per-call 线程模型（std-only 无 netty eventLoop，已知前提）；
/// 本轮补齐许可门后，排队有界（async/oneway 双门），回调队列仍为无界 mpsc
///（见 `CallbackExecutor` 文档）。另：`Condvar::notify_one` 唤醒顺序实现定义，
/// 非 Java fair-semaphore 严格 FIFO——仅高争用排队顺序可观测，常规语义等价。
pub struct Semaphore {
    state: Mutex<usize>,
    cvar: Condvar,
}

impl Semaphore {
    /// Java: `new Semaphore(permits, true)`。
    pub fn new(permits: usize) -> Self {
        Self {
            state: Mutex::new(permits),
            cvar: Condvar::new(),
        }
    }

    /// Java: `tryAcquire(timeoutMillis, MILLISECONDS)`。
    /// 成功返回持证守卫（`Drop` 时自动归还，见 [`PermitGuard`]），
    /// 超时/无证返回 `None`（调用方按 Java 口径转 `TooMuch`/`Timeout`）。
    pub fn try_acquire(self: &Arc<Self>, timeout_ms: u64) -> Option<PermitGuard> {
        let mut guard = self.state.lock().unwrap();
        if *guard > 0 {
            *guard -= 1;
            return Some(PermitGuard::new(self));
        }
        if timeout_ms == 0 {
            return None;
        }
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        loop {
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            let (g, res) = self.cvar.wait_timeout(guard, deadline - now).unwrap();
            guard = g;
            if *guard > 0 {
                *guard -= 1;
                return Some(PermitGuard::new(self));
            }
            if res.timed_out() {
                return None;
            }
        }
    }

    /// 当前可用许可数（Java `availablePermits()`，超时文案用）。
    pub fn available_permits(&self) -> usize {
        *self.state.lock().unwrap()
    }

    fn release(&self) {
        *self.state.lock().unwrap() += 1;
        self.cvar.notify_one();
    }
}

/// Java: `org.apache.rocketmq.remoting.common.SemaphoreReleaseOnlyOnce`
/// 的 std-only 对齐：`release()` 幂等（`AtomicBool` 单次有效），
/// 另加 `Drop` 自动归还兜底（Java 漏调即泄漏许可；Rust 偏安全，偏差已注，
/// 仅在忘记显式释放的 bug 路径上可观测不同）。
pub struct PermitGuard {
    sem: Arc<Semaphore>,
    released: AtomicBool,
}

impl PermitGuard {
    fn new(sem: &Arc<Semaphore>) -> Self {
        Self {
            sem: Arc::clone(sem),
            released: AtomicBool::new(false),
        }
    }

    /// 归还许可；多次调用仅第一次有效（Java `release()` 同义）。
    pub fn release(&self) {
        if !self.released.swap(true, Ordering::SeqCst) {
            self.sem.release();
        }
    }
}

impl Drop for PermitGuard {
    fn drop(&mut self) {
        self.release();
    }
}

// ---------------------------------------------------------------------------
// RemotingServer —— 对齐 NettyRemotingServer
// ---------------------------------------------------------------------------

pub struct RemotingServer {
    listener: TcpListener,
    /// Java: processorTable: HashMap<RequestCode, Pair<Processor, Executor>>
    processor_table: Mutex<HashMap<i32, ProcessorFn>>,
    /// Java: defaultProcessor（未注册 code 时兜底）
    default_processor: Mutex<Option<ProcessorFn>>,
    /// Java: `NettyRemotingServer` 构造入参的 `ChannelEventListener`
    ///（namesrv 即 `BrokerHousekeepingService`）；`register_channel_listener`
    /// 注册后，accept 建连触发 connect、连接线程退出触发 close。
    channel_listener: Mutex<Option<Arc<dyn ChannelEventListener>>>,
    /// 通道记名版默认处理器（namesrv `DefaultRequestProcessor` 注册位；
    /// 分发时优先于无通道的 `default_processor`，见 `dispatch`）。
    default_channel_aware_processor: Mutex<Option<ChannelAwareProcessorFn>>,
    /// 连接级通道身份分配器（`ctx.channel()` 的 std-only 对等编号；
    /// accept 逐连接 `fetch_add`，0 保留为“无身份”，首个连接为 1）。
    next_channel_id: AtomicU64,
    /// Java: `rpcHooks`（`NettyRemotingAbstract.java:88` 行）+
    /// `registerRPCHook`（`NettyRemotingServer.java` 去重追加同义）。
    rpc_hooks: Mutex<Vec<Arc<dyn RpcHook>>>,
    /// Java: `semaphoreOneway/semaphoreAsync`（`NettyRemotingAbstract.java:65/70`
    /// 行，server 取值见 `SERVER_ONEWAY_PERMITS/SERVER_ASYNC_PERMITS`）。
    /// 用位：本 server 作为调用方外调（broker→client 推送）时的许可门
    /// （`NettyRemotingAbstract#invoke*Impl` 用位同义）；入站分发不设门
    /// （Java `processRequestCommand` 同样不取许可）。
    semaphore_oneway: Arc<Semaphore>,
    /// Java: 同上，async 门。
    semaphore_async: Arc<Semaphore>,
}

impl RemotingServer {
    /// Java: NettyRemotingServer#start → bind(listenPort)
    pub fn bind(addr: &str) -> std::io::Result<Self> {
        Ok(Self {
            listener: TcpListener::bind(addr)?,
            processor_table: Mutex::new(HashMap::new()),
            default_processor: Mutex::new(None),
            channel_listener: Mutex::new(None),
            default_channel_aware_processor: Mutex::new(None),
            next_channel_id: AtomicU64::new(1),
            rpc_hooks: Mutex::new(Vec::new()),
            semaphore_oneway: Arc::new(Semaphore::new(SERVER_ONEWAY_PERMITS)),
            semaphore_async: Arc::new(Semaphore::new(SERVER_ASYNC_PERMITS)),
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

    /// Java: `registerDefaultProcessor`
    pub fn register_default_processor(&self, f: ProcessorFn) {
        *self.default_processor.lock().unwrap() = Some(f);
    }

    /// 通道记名版 `registerDefaultProcessor`（namesrv 注册位）——
    /// 处理器签名多一个本次连接的通道身份 `u64`（Java `ctx.channel()` 对等物）；
    /// 分发时优先于无通道的 `default_processor`（见 `dispatch`），
    /// 断连回调转发同一身份（见 `run`），使 `onChannelDestroy` 走 `==` 定位，
    /// 陈旧连接的 close 不得经地址回退误删重注册 broker。
    pub fn register_default_processor_with_channel(&self, f: ChannelAwareProcessorFn) {
        *self.default_channel_aware_processor.lock().unwrap() = Some(f);
    }

    /// Java: `NettyRemotingServer` 构造入参 `ChannelEventListener`
    ///（`NamesrvController#initialize` 80 行传入 `brokerHousekeepingService`）。
    /// 后注册覆盖先注册（单 namesrv 单监听；与 `register_rpc_hook` 去重追加不同，
    /// 通道监听 Java 侧构造期唯一）。
    pub fn register_channel_listener(&self, listener: Arc<dyn ChannelEventListener>) {
        *self.channel_listener.lock().unwrap() = Some(listener);
    }

    /// Java: `registerRPCHook`（`NettyRemotingServer.java`）：非空去重追加。
    pub fn register_rpc_hook(&self, hook: Arc<dyn RpcHook>) {
        let mut hooks = self.rpc_hooks.lock().unwrap();
        if !hooks.iter().any(|h| Arc::ptr_eq(h, &hook)) {
            hooks.push(hook);
        }
    }

    /// Java: `semaphoreOneway`（server 取值 256）。
    pub fn oneway_semaphore(&self) -> &Arc<Semaphore> {
        &self.semaphore_oneway
    }

    /// Java: `semaphoreAsync`（server 取值 64）。
    pub fn async_semaphore(&self) -> &Arc<Semaphore> {
        &self.semaphore_async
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
                    // 通道身份：逐连接分配（Java `ctx.channel()` 对等物），
                    // 注册记名与断连回调转发同一编号（见 `on_channel_destroy` 语义）。
                    let channel_id = self.next_channel_id.fetch_add(1, Ordering::SeqCst);
                    let remote = stream
                        .peer_addr()
                        .map(|a| a.to_string())
                        .unwrap_or_else(|_| "unknown".to_string());
                    if let Some(l) = self.channel_listener.lock().unwrap().clone() {
                        l.on_channel_connect(&remote, channel_id);
                    }
                    let this = Arc::clone(self);
                    std::thread::spawn(move || {
                        this.serve_connection(stream, channel_id);
                        // Java: channelInactive/exception → listener.onChannelClose/
                        // onChannelException（namesrv 侧三者都转 onChannelDestroy）。
                        // std-only `read_frame` 错/关不可分（无 idle 检测，见偏差注），
                        // 此处统一走 close；幂等（二次摘除无记录即停）。
                        // 同一 channel_id 转发：陈旧 close 经 `==` 定位落空后，
                        // 回退键为对端临时地址，不命中任何 broker 监听地址 → 不误删
                        //（Java `parseChannelRemoteAddr(channel)` 同理为临时端口）。
                        if let Some(l) = this.channel_listener.lock().unwrap().clone() {
                            l.on_channel_close(&remote, channel_id);
                        }
                    });
                }
                Err(_) => continue,
            }
        }
    }

    fn serve_connection(&self, mut stream: TcpStream, channel_id: u64) {
        loop {
            let cmd = match protocol::read_frame(&mut stream) {
                Ok(c) => c,
                Err(_) => return, // 连接关闭或协议错误
            };
            // Java: processRequestCommand 内 doBeforeRpcHooks(remoteAddr, cmd)
            // （NettyRemotingAbstract.java:203 行；仅匹配到 processor 时才有
            // hooks，无匹配的 REQUEST_CODE_NOT_SUPPORTED 直写路径无 hooks）。
            let remote_addr = stream
                .peer_addr()
                .map(|a| a.to_string())
                .unwrap_or_else(|_| "unknown".to_string());
            let matched = self.has_processor(cmd.code);
            if matched {
                let hooks = self.rpc_hooks.lock().unwrap();
                for hook in hooks.iter() {
                    hook.do_before_request(&remote_addr, &cmd);
                }
            }
            let (mut response, matched) = self.dispatch(&cmd, channel_id);
            // Java: processRequestCommand —— 对所有响应路径统一强制
            //   response.setOpaque(opaque); response.markResponseType();
            // 处理器无须（也不能）自己决定 opaque 与响应标记
            response.opaque = cmd.opaque;
            response.flag |= 1; // bit0 → response
            // Java: RemotingResponseCallback 内 doAfterRpcHooks(remoteAddr, cmd,
            // response)（NettyRemotingAbstract.java:207 行）。
            if matched {
                let hooks = self.rpc_hooks.lock().unwrap();
                for hook in hooks.iter() {
                    hook.do_after_response(&remote_addr, &cmd, &response);
                }
            }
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

    /// 是否有 processor 命中（含 defaultProcessor）—— hooks 门控用
    ///（Java `processorTable.get` / `defaultRequestProcessor` 判空同义）。
    fn has_processor(&self, code: i32) -> bool {
        if self.processor_table.lock().unwrap().contains_key(&code) {
            return true;
        }
        if self
            .default_channel_aware_processor
            .lock()
            .unwrap()
            .is_some()
        {
            return true;
        }
        self.default_processor.lock().unwrap().is_some()
    }

    /// Java: processRequestCommand —— 按 code 路由到注册的 processor。
    /// 返回 `(响应, 是否命中处理器)`：未命中时第二元为 false，
    /// 调用方（serve_connection）据此决定是否触发 RPC hooks
    ///（Java 无匹配路径直写无 hooks 同义）。
    /// 通道记名版默认处理器优先于无通道版（namesrv 注册位含连接身份，
    /// `channel_id` 即 `run` 分配的本次连接编号）。
    fn dispatch(&self, cmd: &RemotingCommand, channel_id: u64) -> (RemotingCommand, bool) {
        let table = self.processor_table.lock().unwrap();
        if let Some(processor) = table.get(&cmd.code) {
            return (processor(cmd), true);
        }
        drop(table);
        if let Some(channel_aware) = self
            .default_channel_aware_processor
            .lock()
            .unwrap()
            .as_ref()
        {
            return (channel_aware(cmd, channel_id), true);
        }
        if let Some(default) = self.default_processor.lock().unwrap().as_ref() {
            return (default(cmd), true);
        }
        // Java: 无 processor →
        //   createResponseCommand(REQUEST_CODE_NOT_SUPPORTED,
        //     " request type " + cmd.getCode() + " not supported")
        let mut resp = RemotingCommand::create_response(ResponseCode::RequestCodeNotSupported, cmd.opaque);
        resp.remark = Some(format!(" request type {} not supported", cmd.code));
        (resp, false)
    }
}

// ---------------------------------------------------------------------------
// RemotingClient —— 对齐 NettyRemotingClient
// ---------------------------------------------------------------------------

pub struct RemotingClient {
    addr: String,
    stream: Mutex<TcpStream>,
    /// Java: opaque → ResponseFuture 配对表（同步调用形态下仅校验回包 opaque）
    /// Java: `rpcHooks`（`NettyRemotingAbstract.java:88` 行）+
    /// `registerRPCHook`（`NettyRemotingClient.java` 去重追加同义）。
    /// 同步/oneway 入口用实例 hooks；静态 `invoke_async` 无实例，
    /// 用进程级 [`register_global_rpc_hook`]（偏差已注）。
    rpc_hooks: Mutex<Vec<Arc<dyn RpcHook>>>,
}

/// 进程级 client 许可门（Java: `semaphoreOneway/semaphoreAsync`，client 取值
/// 见 `CLIENT_ONEWAY_PERMITS/CLIENT_ASYNC_PERMITS`=65535）。
///
/// 偏差注记：Java 许可门是 per-`NettyRemotingClient` 实例；Rust 侧 client 为
/// 短连接（每次发送 `connect` 新建，见 `mq_client_api`），实例级门无界流
/// 意义，故收敛为进程级全局门 —— 上限语义（65535）与 Java 一致。
fn global_oneway_semaphore() -> &'static Arc<Semaphore> {
    static SEM: std::sync::OnceLock<Arc<Semaphore>> = std::sync::OnceLock::new();
    SEM.get_or_init(|| Arc::new(Semaphore::new(CLIENT_ONEWAY_PERMITS)))
}

/// Java: 同上，client async 门（65535）。
fn global_async_semaphore() -> &'static Arc<Semaphore> {
    static SEM: std::sync::OnceLock<Arc<Semaphore>> = std::sync::OnceLock::new();
    SEM.get_or_init(|| Arc::new(Semaphore::new(CLIENT_ASYNC_PERMITS)))
}

/// 进程级 RPC hooks 注册表 —— 静态 [`RemotingClient::invoke_async`]
/// 的 before 钩子目标（Java 该入口用实例 hooks；Rust 静态入口无实例，
/// 以全局表代之，偏差见 `RemotingClient#rpc_hooks`）。
fn global_rpc_hooks() -> &'static Mutex<Vec<Arc<dyn RpcHook>>> {
    static HOOKS: std::sync::OnceLock<Mutex<Vec<Arc<dyn RpcHook>>>> =
        std::sync::OnceLock::new();
    HOOKS.get_or_init(|| Mutex::new(Vec::new()))
}

/// 注册进程级 RPC hook（静态 `invoke_async` before 用；去重追加，
/// Java `registerRPCHook` 同义）。
pub fn register_global_rpc_hook(hook: Arc<dyn RpcHook>) {
    let mut hooks = global_rpc_hooks().lock().unwrap();
    if !hooks.iter().any(|h| Arc::ptr_eq(h, &hook)) {
        hooks.push(hook);
    }
}

fn fire_global_before_hooks(addr: &str, request: &RemotingCommand) {
    let hooks = global_rpc_hooks().lock().unwrap();
    for hook in hooks.iter() {
        hook.do_before_request(addr, request);
    }
}

fn fire_global_after_hooks(addr: &str, request: &RemotingCommand, response: &RemotingCommand) {
    let hooks = global_rpc_hooks().lock().unwrap();
    for hook in hooks.iter() {
        hook.do_after_response(addr, request, response);
    }
}

// ---------------------------------------------------------------------------
// 常驻 per-address 通道表 —— 对齐 `NettyRemotingClient#channelTables`
// (`NettyRemotingClient.java` 80 行 `channelTables` +
// `getAndCreateChannel` 398-485 行 + `invokeSync` 366-395 行)。
// ---------------------------------------------------------------------------

/// Java: `channelTables` 的 std-only 对齐 —— 每个地址一条常驻 `TcpStream`，
/// 请求—响应整轮持有流锁（发帧 + 读帧），成功复用；仅在发送/接收/超时失败时
/// 摘除并丢弃（Java `invokeSync` 386-395 行 `closeChannel` 同义：发送异常关、
/// 超时按 `clientCloseSocketIfTimeout` 关；正常回包不断连）。
///
/// 偏差（已知前提，无线格式影响）：Java Netty 在同一 channel 上多路复用并发
/// 请求（`responseTable` 按 opaque 配对）；std-only 无 channel 多路复用，
/// 同一地址的并发请求在 per-addr 流锁下串行（先到先得 FIFO 语义由 `Mutex`
/// 排队近似，非严格公平——见 `Semaphore` 注同类偏差）。
struct CachedChannel {
    stream: Mutex<TcpStream>,
}

fn channel_table() -> &'static Mutex<HashMap<String, Arc<CachedChannel>>> {
    static TABLE: std::sync::OnceLock<Mutex<HashMap<String, Arc<CachedChannel>>>> =
        std::sync::OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Java: `getAndCreateChannel(addr)` —— 命中复用，否则建连入表。
fn get_or_create_channel(addr: &str) -> std::io::Result<Arc<CachedChannel>> {
    if let Some(cached) = channel_table().lock().unwrap().get(addr).cloned() {
        return Ok(cached);
    }
    let stream = TcpStream::connect(addr)?;
    let fresh = Arc::new(CachedChannel {
        stream: Mutex::new(stream),
    });
    let mut table = channel_table().lock().unwrap();
    if let Some(existing) = table.get(addr).cloned() {
        return Ok(existing);
    }
    table.insert(addr.to_string(), Arc::clone(&fresh));
    Ok(fresh)
}

/// Java: `closeChannel(addr, channel)` 的摘除语义 —— 仅当表内仍是本次失败的
/// 同一连接时摘除（重建后的新连接不得被陈旧失败误删）。
fn remove_channel(addr: &str, expected: &Arc<CachedChannel>) {
    let mut table = channel_table().lock().unwrap();
    if let Some(current) = table.get(addr) {
        if Arc::ptr_eq(current, expected) {
            table.remove(addr);
        }
    }
}

/// 建连探针（不断开）：确保 `addr` 的常驻通道存在。供调用方在发包前做
/// Java `getAndCreateChannel` 同义的连通性检查（`RemotingConnectException` 口径）。
pub fn ensure_cached_channel(addr: &str) -> std::io::Result<()> {
    get_or_create_channel(addr).map(|_| ())
}

/// Java: `invokeSync(addr, request, timeout)` 的常驻通道版 —— 取/建 per-addr
/// 连接，整轮（写帧 + 读帧 + opaque 配对）持有流锁；失败摘除连接并返回错误，
/// 成功复用不断连（Java 正常回包不断连同义）。
pub fn cached_invoke_sync(
    addr: &str,
    request: RemotingCommand,
) -> std::io::Result<RemotingCommand> {
    let channel = get_or_create_channel(addr)?;
    // Java: doBeforeRpcHooks(addr, request)（`NettyRemotingClient.java:372` 行；
    // 静态入口无实例，以进程级全局 hooks 代之，见 `RemotingClient#rpc_hooks` 偏差注）。
    fire_global_before_hooks(addr, &request);
    // opaque 构造即定（RemotingCommand.java:57/:75 进程级静态序号），不覆盖。
    let mut guard = channel.stream.lock().unwrap();
    let stream: &mut TcpStream = &mut *guard;
    let outcome = (|| {
        protocol::write_frame(stream, &request)?;
        let response = protocol::read_frame(stream)?;
        if response.opaque != request.opaque {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "opaque mismatch",
            ));
        }
        Ok(response)
    })();
    drop(guard);
    match outcome {
        Ok(response) => {
            // Java: doAfterRpcHooks（同文件 378 行；异常路径跳过同义）
            fire_global_after_hooks(addr, &request, &response);
            Ok(response)
        }
        Err(e) => {
            remove_channel(addr, &channel);
            Err(e)
        }
    }
}

/// Java: `invokeSync` 的超时版（`invokeSyncImpl` 剩余超时语义，
/// 见 `RemotingClient::invoke_sync_timeout`）—— 常驻通道 + 整轮流锁；
/// 失败摘除连接。进出时恢复该连接的超时设置为无（`None`），不污染后续调用。
pub fn cached_invoke_sync_timeout(
    addr: &str,
    request: RemotingCommand,
    timeout_ms: u64,
) -> std::io::Result<RemotingCommand> {
    let channel = get_or_create_channel(addr)?;
    fire_global_before_hooks(addr, &request);
    // opaque 构造即定（RemotingCommand.java:57/:75 进程级静态序号），不覆盖。
    let timeout = Duration::from_millis(timeout_ms);
    let mut guard = channel.stream.lock().unwrap();
    let stream: &mut TcpStream = &mut *guard;
    stream.set_write_timeout(Some(timeout))?;
    stream.set_read_timeout(Some(timeout))?;
    let outcome = (|| {
        protocol::write_frame(stream, &request)?;
        let response = protocol::read_frame(stream)?;
        if response.opaque != request.opaque {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "opaque mismatch",
            ));
        }
        Ok(response)
    })();
    let _ = stream.set_write_timeout(None);
    let _ = stream.set_read_timeout(None);
    drop(guard);
    match outcome {
        Ok(response) => {
            fire_global_after_hooks(addr, &request, &response);
            Ok(response)
        }
        Err(e) => {
            remove_channel(addr, &channel);
            Err(e)
        }
    }
}

/// Java: `invokeOneway(addr, request, timeout)` 的常驻通道版 ——
/// `markOnewayRPC` + oneway 许可门（`invokeOnewayImpl:534` 行同义，
/// 取不到许可时 `timeout==0` → `WouldBlock`，否则 `TimedOut`）；
/// 写出失败摘除连接，成功复用不断连。
pub fn cached_invoke_oneway(
    addr: &str,
    mut request: RemotingCommand,
    timeout_ms: u64,
) -> std::io::Result<()> {
    let channel = get_or_create_channel(addr)?;
    // Java: doBeforeRpcHooks（`NettyRemotingClient.java:545` 行；oneway 只有 before）
    fire_global_before_hooks(addr, &request);
    let _permit = global_oneway_semaphore()
        .try_acquire(timeout_ms)
        .ok_or_else(|| {
            if timeout_ms == 0 {
                std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "invokeOnewayImpl invoke too fast",
                )
            } else {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "invokeOnewayImpl tryAcquire semaphore timeout, {}ms",
                        timeout_ms
                    ),
                )
            }
        })?;
    // opaque 构造即定（RemotingCommand.java:57/:75 进程级静态序号），不覆盖。
    request.mark_oneway();
    let mut guard = channel.stream.lock().unwrap();
    let outcome = protocol::write_frame(&mut *guard, &request);
    drop(guard);
    // Java `write` 监听器 `once.release()`（成功失败都释放）同义
    drop(_permit);
    if let Err(e) = outcome {
        remove_channel(addr, &channel);
        return Err(e);
    }
    Ok(())
}

impl RemotingClient {
    /// Java: connect(addr)
    pub fn connect(addr: &str) -> std::io::Result<Self> {
        Ok(Self {
            addr: addr.to_string(),
            stream: Mutex::new(TcpStream::connect(addr)?),
                rpc_hooks: Mutex::new(Vec::new()),
        })
    }

    /// Java: `registerRPCHook`（`NettyRemotingClient.java`）：非空去重追加。
    pub fn register_rpc_hook(&self, hook: Arc<dyn RpcHook>) {
        let mut hooks = self.rpc_hooks.lock().unwrap();
        if !hooks.iter().any(|h| Arc::ptr_eq(h, &hook)) {
            hooks.push(hook);
        }
    }

    fn fire_before_hooks(&self, request: &RemotingCommand) {
        let hooks = self.rpc_hooks.lock().unwrap();
        for hook in hooks.iter() {
            hook.do_before_request(&self.addr, request);
        }
    }

    fn fire_after_hooks(&self, request: &RemotingCommand, response: &RemotingCommand) {
        let hooks = self.rpc_hooks.lock().unwrap();
        for hook in hooks.iter() {
            hook.do_after_response(&self.addr, request, response);
        }
    }

    /// Java: invokeSync(addr, request, timeoutMillis)
    /// （`NettyRemotingClient.java:366-395` 行）。
    ///
    /// 发请求 → 阻塞读响应 → 校验 opaque 配对。
    ///
    /// 超时语义偏差（C1 对齐注，std-only 已知前提）：
    /// - Java `invokeSyncImpl`（`NettyRemotingAbstract.java:408-448` 行）把请求
    ///   登记到 `responseTable` 后 `waitResponse(timeoutMillis)`（`CountDownLatch`
    ///   计时等，`ResponseFuture.java:70-73` 行），超时按 `sendRequestOK` 区分
    ///   `RemotingTimeoutException` / `RemotingSendRequestException`；
    ///   本实现是单连接阻塞读写（无 channel 复用/`responseTable`），等价的等待
    ///   上限由 [`RemotingClient::invoke_sync_timeout`] 的 socket 读写超时承担，
    ///   本方法（无超时参）为无界阻塞版 —— 需上限时用 `invoke_sync_timeout`；
    /// - Java `timeoutMillis < costTime(getAndCreateChannel)` 前置熔断
    ///   （同文件 `370-373` 行）此处无对应物（连接建于 `connect`，cost=0）。
    /// - opaque 配对校验与 Java `responseTable` 配对同义（错配 `InvalidData`）。
    pub fn invoke_sync(&self, request: RemotingCommand) -> std::io::Result<RemotingCommand> {
        // Java: doBeforeRpcHooks(addr, request)（NettyRemotingClient.java:372 行）
        self.fire_before_hooks(&request);
        // opaque 为进程级静态序号（RemotingCommand.java:57 `static AtomicInteger
        // requestId` + :75 字段初始化自增；构造即定，客户端不再覆盖）。
        // 注意 Rust 构造体经 `create_request` 已取号；`with_type/Mark` 系列重建
        // 不换号（Java :191 `createRequest` 单独取号对齐）。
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
        // Java: doAfterRpcHooks(channelAddr, request, response)（同文件 378 行）
        self.fire_after_hooks(&request, &response);
        Ok(response)
    }

    /// Java: `invokeSync` 的超时版 —— `invokeSyncImpl(channel, request,
    /// timeoutMillis - costTime)` 的 std-only 映射（`NettyRemotingClient.java:377`
    /// 行的剩余超时语义）：连接读写双向设限 `timeout_ms`，超时读到
    /// `TimedOut`/`WouldBlock` 即返回（上层按 Java 口径判
    /// `RemotingTimeoutException`；同步 API 保持 `io::Result`，
    /// 不做异常类分流，偏差已注）。
    ///
    /// 进出时恢复该连接的超时设置为无（`None`），不污染后续无界调用。
    pub fn invoke_sync_timeout(
        &self,
        request: RemotingCommand,
        timeout_ms: u64,
    ) -> std::io::Result<RemotingCommand> {
        // Java: doBeforeRpcHooks(addr, request)（NettyRemotingClient.java:372 行）
        self.fire_before_hooks(&request);
        // opaque 构造即定（RemotingCommand.java:57/:75 进程级静态序号），不覆盖。
        let timeout = Duration::from_millis(timeout_ms);
        let mut guard = self.stream.lock().unwrap();
        let stream: &mut TcpStream = &mut *guard;
        stream.set_write_timeout(Some(timeout))?;
        stream.set_read_timeout(Some(timeout))?;
        let outcome = (|| {
            protocol::write_frame(stream, &request)?;
            let response = protocol::read_frame(stream)?;
            if response.opaque != request.opaque {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "opaque mismatch",
                ));
            }
            Ok(response)
        })();
        let _ = stream.set_write_timeout(None);
        let _ = stream.set_read_timeout(None);
        let response = outcome?;
        // Java: doAfterRpcHooks（同文件 378 行；异常路径跳过同义）
        self.fire_after_hooks(&request, &response);
        Ok(response)
    }

    /// Java: invokeOneway(addr, request, timeoutMillis) —— 不等待响应。
    /// （`NettyRemotingClient.java:542-556` 行 + `invokeOnewayImpl`
    /// `NettyRemotingAbstract.java:531-562` 行）。
    ///
    /// 与 invokeSync 同样覆盖 opaque（Java 的 opaque 生成在发送侧），
    /// 只是发完即返回；服务器侧对 oneway 请求不回包 —— "真不等待"已对齐。
    ///
    /// 许可门（`invokeOnewayImpl:534` 行 `semaphoreOneway.tryAcquire`）：
    /// 本方法（无超时参）取非阻塞一次性许可；取不到返回 `WouldBlock`
    ///（Java `timeout<=0` 口径 `RemotingTooMuchRequestException`，
    /// 见 [`RemotingClient::invoke_oneway_timeout`]）。需等待许可时用后者。
    pub fn invoke_oneway(&self, mut request: RemotingCommand) -> std::io::Result<()> {
        // Java: doBeforeRpcHooks(addr, request)（NettyRemotingClient.java:545 行；
        // oneway 只有 before，没有 after）。
        self.fire_before_hooks(&request);
        let _permit = global_oneway_semaphore().try_acquire(0).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "invokeOnewayImpl invoke too fast",
            )
        })?;
        // opaque 构造即定（RemotingCommand.java:57/:75 进程级静态序号），不覆盖。
        request.mark_oneway();
        let mut guard = self.stream.lock().unwrap();
        let r = protocol::write_frame(&mut *guard, &request);
        // Java: write 监听器 `once.release()`（成功失败都释放）同义：
        // `_permit` 此处 Drop 归还（`PermitGuard`）。
        drop(_permit);
        r
    }

    /// Java: `invokeOneway(addr, request, timeoutMillis)` 全对齐版 ——
    /// `invokeOnewayImpl`（`NettyRemotingAbstract.java:531-562` 行）的
    /// std-only 映射：`markOnewayRPC` + `semaphoreOneway.tryAcquire(timeout)`；
    /// 取不到许可时 `timeout==0` → `WouldBlock`（Java
    /// `RemotingTooMuchRequestException("invokeOnewayImpl invoke too fast")`），
    /// 否则 `TimedOut`（Java `RemotingTimeoutException` 的 semaphore 超时文案）。
    pub fn invoke_oneway_timeout(
        &self,
        mut request: RemotingCommand,
        timeout_ms: u64,
    ) -> std::io::Result<()> {
        // Java: doBeforeRpcHooks（NettyRemotingClient.java:545 行）。
        self.fire_before_hooks(&request);
        let _permit = global_oneway_semaphore()
            .try_acquire(timeout_ms)
            .ok_or_else(|| {
                if timeout_ms == 0 {
                    std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        "invokeOnewayImpl invoke too fast",
                    )
                } else {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!(
                            "invokeOnewayImpl tryAcquire semaphore timeout, {}ms",
                            timeout_ms
                        ),
                    )
                }
            })?;
        // opaque 构造即定（RemotingCommand.java:57/:75 进程级静态序号），不覆盖。
        request.mark_oneway();
        let mut guard = self.stream.lock().unwrap();
        let r = protocol::write_frame(&mut *guard, &request);
        drop(_permit);
        r
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Java: `NettyRemotingAbstract#invokeAsync(addr, request, timeoutMillis, invokeCallback)`
    /// + `NettyRemotingClient#invokeAsync`（按 addr 找 channel，
    /// `NettyRemotingClient.java:518-540` 行）。
    ///
    /// std-only 映射（无 channel 池，以 per-call 线程代之；`responseTable` /
    /// `scanResponseTable` 见 [`ResponseFutureTable`]，已按 tag 落地）：
    /// 1. `doBeforeRpcHooks(addr, request)`（同文件 `522` 行；async 只有 before，
    ///    没有 after —— 回调即 after）；
    /// 2. `semaphoreAsync.tryAcquire(timeout)`（`invokeAsyncImpl:455` 行），
    ///    取不到按 `timeout==0` → `TooMuch` / 否则 `Timeout` 经回调投递
    ///    （Java 该口径是同步 throw 给调用方；静态入口无调用方回传通道，
    ///    以 `on_exception` 代之，偏差已注）；
    /// 3. `timeoutMillis < costTime` 前置熔断 → `Timeout("invokeAsyncImpl call
    ///    timeout")`（`invokeAsyncImpl:459-462` 行；cost 含许可等待耗时）；
    /// 4. future 登记到 [`ResponseFutureTable`]，worker 线程内走同步帧序列
    ///    （`write_frame` → `read_frame` → opaque 配对），完成时摘表 +
    ///    `try_complete`（先到先得；扫描线程过期先摘走则 worker 结果丢弃，
    ///    Java `processResponseCommand` 查表 miss 打 warn 同义）；
    /// 5. 成功与超时/异常一律经 [`shared_callback_executor`] 投递
    ///    （Java `executeInvokeCallback` 提交 `callbackExecutor` 同义，
    ///    失败回退本线程执行同义）。
    pub fn invoke_async(
        addr: &str,
        request: RemotingCommand,
        timeout_ms: u64,
        callback: Arc<dyn InvokeCallback>,
    ) {
        ResponseFutureTable::ensure_scan_thread();
        // Java: doBeforeRpcHooks(addr, request)（NettyRemotingClient.java:522 行）
        fire_global_before_hooks(addr, &request);
        let begin = Instant::now();
        let permit = match global_async_semaphore().try_acquire(timeout_ms) {
            Some(g) => g,
            None => {
                let err = if timeout_ms == 0 {
                    // Java invokeAsyncImpl:485 行
                    InvokeError::TooMuch("invokeAsyncImpl invoke too fast".to_string())
                } else {
                    // Java invokeAsyncImpl:488-494 行（队列长度/可用许可数拼串，
                    // 此处取静态门，队列长度恒 0，保留 ms 数口径）
                    InvokeError::Timeout(format!(
                        "invokeAsyncImpl tryAcquire semaphore timeout, {}ms",
                        timeout_ms
                    ))
                };
                let executor = shared_callback_executor();
                if executor.execute(move || callback.on_exception(err)).is_err() {
                    // Java executeInvokeCallback 提交失败回退本线程同义
                    //（此处回调已 move，无法回退 —— 投递失败仅执行器线程死亡时
                    // 发生，进程已不可用，直接丢弃；见 CallbackExecutor 文档）。
                }
                return;
            }
        };
        let cost_ms = begin.elapsed().as_millis() as u64;
        if timeout_ms < cost_ms {
            // Java invokeAsyncImpl:459-462：超限**抛** RemotingTimeoutException
            //（invokeAsync 捕获后经 callback.onException 投递，文案
            // "invokeAsyncImpl call timeout"；once.release() 即 drop guard）
            drop(permit);
            let executor = shared_callback_executor();
            let _ = executor.execute(move || {
                callback.on_exception(InvokeError::Timeout(
                    "invokeAsyncImpl call timeout".to_string(),
                ))
            });
            return;
        }
        let remain_ms = timeout_ms - cost_ms;
        let request = request;
        // opaque 构造即定（RemotingCommand.java:57/:75 进程级静态 requestId；
        // Java 同/异步都不在发送侧换号）。
        let opaque = request.opaque;
        let addr_owned = addr.to_string();
        let future = Arc::new(ResponseFuture::new(
            opaque,
            remain_ms,
            Some(callback),
            Some(permit),
            &addr_owned,
        ));
        ResponseFutureTable::put(opaque, Arc::clone(&future));
        std::thread::Builder::new()
            .name("remoting-invoke-async".to_string())
            .spawn(move || {
                let outcome = Self::invoke_sync_with_timeout(
                    &addr_owned,
                    request,
                    remain_ms,
                    Some(&future),
                );
                // Java processResponseCommand: 查表摘 future + 配对/回调；
                // 查不到（已被扫描摘走并触发超时回调）则丢弃结果。
                if let Some(f) = ResponseFutureTable::remove(opaque) {
                    f.try_complete(outcome);
                }
            })
            .expect("invoke_async worker thread spawn failed");
    }

    /// worker 线程内的同步调用（含超时）：`invoke_sync` 的帧序列
    /// （`write_frame` → `read_frame` → opaque 配对）加上连接/读写超时。
    ///
    /// Java 对照：`invokeAsyncImpl`（opaque 配对）+ `connectTimeoutMillis`
    ///（`NettyClientConfig`）+ `ResponseFuture#isTimeout`（读等待超时）。
    /// `sent_flag` 为异步 future：写出成功后置 `sendRequestOK=true`
    ///（Java `invokeAsyncImpl:478` 行 `future.setSendRequestOK(true)` 同义；
    /// 写失败保持 false，同步 `invoke_sync_timeout` 无 future 传 `None`）。
    fn invoke_sync_with_timeout(
        addr: &str,
        request: RemotingCommand,
        timeout_ms: u64,
        sent_flag: Option<&ResponseFuture>,
    ) -> Result<RemotingCommand, InvokeError> {
        // opaque 由调用方（invoke_async 登记 future 前）预置并覆盖，
        // 此处不再改写 —— 表键与线上 opaque 必须同一值
        //（Java opaque 发送侧生成、登记与写出同值同义）。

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
        // Java invokeAsyncImpl:478 行：写出成功才算“请求已发送”。
        if let Some(f) = sent_flag {
            f.set_send_request_ok(true);
        }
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
    /// 超时、连接/发送/许可耗尽失败或 opaque 配对失败。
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
    /// Java: `RemotingTooMuchRequestException` —— 许可门取不到
    /// （`invokeAsyncImpl:485` 行 `"invokeAsync invoke too fast"` /
    /// `invokeOnewayImpl:554` 行 `"invokeOnewayImpl invoke too fast"`）。
    /// Display 归 `"send request failed"` 桶（可重试语义）；
    /// 文案新增前已 grep 调用方：仅 `matches!`/Display 断言，无穷举 `match`。
    TooMuch(String),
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
            InvokeError::TooMuch(msg) => write!(f, "send request failed: {}", msg),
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

// ---------------------------------------------------------------------------
// ResponseFuture 与超时扫描表 —— 对齐 `ResponseFuture` + `scanResponseTable`
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.remoting.netty.ResponseFuture`（4.9.2 tag
/// `remoting/src/main/java/org/apache/rocketmq/remoting/netty/ResponseFuture.java`）
/// 的 std-only 对齐（无 netty `Channel`，以对端地址串代替 `processChannel`；
/// `CountDownLatch` 以 `Mutex<bool>` + `Condvar` 代替）。
///
/// 字段 ↔ Java：
/// - `opaque: i64`（Java `int opaque`；Rust 全局 opaque 为 i64，见 command.rs）；
/// - `timeout_ms`（`timeoutMillis:30` 行）、`begin`（`beginTimestamp:32` 行）；
/// - `callback`（`invokeCallback`；`None` = 同步 future，Java sync 传 null 同义）；
/// - `send_request_ok`（`sendRequestOK`）、`cause`（`cause`）；
/// - `fired`（`executeCallbackOnlyOnce:37` 行，`compareAndSet(false, true)`
///   保证回调只执行一次，见 `try_complete`）；
/// - `permit`（`once: SemaphoreReleaseOnlyOnce`；触发/丢弃时归还许可，
///   Java `release()` 各路径调用同义，见 `PermitGuard`）。
pub struct ResponseFuture {
    opaque: i64,
    timeout_ms: u64,
    begin: Instant,
    addr: String,
    callback: Option<Arc<dyn InvokeCallback>>,
    send_request_ok: AtomicBool,
    cause: Mutex<Option<String>>,
    response: Mutex<Option<RemotingCommand>>,
    fired: AtomicBool,
    permit: Mutex<Option<PermitGuard>>,
    done: Mutex<bool>,
    done_cvar: Condvar,
}

impl ResponseFuture {
    /// Java: `new ResponseFuture(channel, opaque, timeoutMillis, invokeCallback, once)`。
    pub fn new(
        opaque: i64,
        timeout_ms: u64,
        callback: Option<Arc<dyn InvokeCallback>>,
        permit: Option<PermitGuard>,
        addr: &str,
    ) -> Self {
        Self {
            opaque,
            timeout_ms,
            begin: Instant::now(),
            addr: addr.to_string(),
            callback,
            send_request_ok: AtomicBool::new(true),
            // Java ResponseFuture.java:39 `volatile boolean sendRequestOK = true`
            // 字段初值即 true（构造不重置）；仅写失败路径 `failResponse`/
            // invokeAsyncImpl listener 显式置 false。
            cause: Mutex::new(None),
            response: Mutex::new(None),
            fired: AtomicBool::new(false),
            permit: Mutex::new(permit),
            done: Mutex::new(false),
            done_cvar: Condvar::new(),
        }
    }

    /// Java: `getOpaque()`。
    pub fn opaque(&self) -> i64 {
        self.opaque
    }

    /// Java: `getTimeoutMillis()`。
    pub fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }

    /// Java: `getBeginTimestamp()`（Rust 为 `Instant`，单调钟；Java
    /// `currentTimeMillis` 墙钟 —— 超时判定只用差值，等价）。
    pub fn begin(&self) -> Instant {
        self.begin
    }

    /// Java: `isTimeout()`（`ResponseFuture.java:65-68` 行）：
    /// `now - begin > timeoutMillis`。
    pub fn is_timeout(&self) -> bool {
        self.begin.elapsed() > Duration::from_millis(self.timeout_ms)
    }

    /// Java: `isSendRequestOK()` / `setSendRequestOK(boolean)`。
    pub fn is_send_request_ok(&self) -> bool {
        self.send_request_ok.load(Ordering::SeqCst)
    }

    /// Java: `setSendRequestOK(boolean)`。
    pub fn set_send_request_ok(&self, ok: bool) {
        self.send_request_ok.store(ok, Ordering::SeqCst);
    }

    /// Java: `putResponse(responseCommand)`（`countDown` 唤醒等待者同义）。
    pub fn put_response(&self, cmd: RemotingCommand) {
        *self.response.lock().unwrap() = Some(cmd);
        *self.done.lock().unwrap() = true;
        self.done_cvar.notify_all();
    }

    /// Java: `waitResponse(timeoutMillis)`（`ResponseFuture.java:70-73` 行）：
    /// 等待 `put_response`，超时返回 `None`（Java `await` 超时返回 null 同义）。
    pub fn wait_response(&self, timeout_ms: u64) -> Option<RemotingCommand> {
        let mut done = self.done.lock().unwrap();
        if !*done {
            let deadline = Instant::now() + Duration::from_millis(timeout_ms);
            loop {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let (g, res) = self.done_cvar.wait_timeout(done, deadline - now).unwrap();
                done = g;
                if *done || res.timed_out() {
                    break;
                }
            }
        }
        self.response.lock().unwrap().clone()
    }

    /// Java: `executeInvokeCallback()`（`ResponseFuture.java:51-57` 行）+
    /// `NettyRemotingAbstract#executeInvokeCallback`（`NettyRemotingAbstract.java:`
    /// 提交 `callbackExecutor`，失败回退本线程）的合并实现：
    /// 先到先得（`fired` CAS，第一调用者赢；输者返回 false，其 payload 丢弃 ——
    /// Java 扫描与回包竞态下后到者同样无事可做）。
    ///
    /// `Ok` → `on_success`，`Err` → `on_exception`（Java `operationComplete`
    /// 取 `responseCommand`，null 即异常路径；此处以 `Result` 显式分流，
    /// 与上层 `SendCallback` 两路形态对齐的既有约定不变）。
    /// 触发后归还许可（Java 各路径 `release()` 同义）。
    pub fn try_complete(&self, outcome: Result<RemotingCommand, InvokeError>) -> bool {
        if self
            .fired
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return false;
        }
        // 先落存储 + 唤醒 wait_response 等待者，再投递回调
        //（Java setResponseCommand/putResponse 先于 executeInvokeCallback 同义）。
        enum Task {
            Success(RemotingCommand),
            Failure(InvokeError),
        }
        let task = match outcome {
            Ok(resp) => {
                *self.response.lock().unwrap() = Some(resp.clone());
                *self.done.lock().unwrap() = true;
                self.done_cvar.notify_all();
                Task::Success(resp)
            }
            Err(err) => {
                *self.cause.lock().unwrap() = Some(err.to_string());
                *self.done.lock().unwrap() = true;
                self.done_cvar.notify_all();
                Task::Failure(err)
            }
        };
        if let Some(cb) = self.callback.clone() {
            let delivered = shared_callback_executor().execute(move || match task {
                Task::Success(resp) => cb.on_success(resp),
                Task::Failure(err) => cb.on_exception(err),
            });
            if delivered.is_err() {
                // Java executeInvokeCallback 提交失败回退本线程（runInThisThread）；
                // 此处任务已 move 进失败的 send，无从取回 —— 执行器线程死亡
                // 意味着进程回调链已断，直接丢弃（见 CallbackExecutor 文档）。
            }
        }
        // Java 各路径 `release()`：许归还（Drop 幂等，见 PermitGuard）。
        *self.permit.lock().unwrap() = None;
        true
    }
}

/// Java: `responseTable`（`ConcurrentMap<Integer, ResponseFuture>`，
/// `NettyRemotingAbstract.java:76-77` 行）+ `scanResponseTable()`
/// （同文件 `384-406` 行）的 std-only 对齐。
///
/// 键为 opaque（Java `int`；Rust i64，见 command.rs）。
/// 扫描周期 1s（Java `Timer.scheduleAtFixedRate(..., 1000*3, 1000)`，
/// `NettyRemotingServer.java`，初延 3s / 周期 1s；Rust 初延即 1s，
/// 首扫提前 2s 的偏差无可观测影响）；
/// 过期判定 `begin + timeout + 1000 <= now`（Java `384-393` 行原文，
/// 1000ms 宽限照抄，见 `SCAN_GRACE_MS`）；
/// 过期项摘表 + `warn` + 经回调执行器触发回调（Java `403` 行循环
/// `executeInvokeCallback` 同义，此处以 `Timeout` 进 `on_exception`）。
pub struct ResponseFutureTable;

/// 扫描宽限：Java `scanResponseTable` 的 `+ 1000` 硬编码（`384-393` 行）。
pub const SCAN_GRACE_MS: u64 = 1000;

fn response_future_map() -> &'static Mutex<HashMap<i64, Arc<ResponseFuture>>> {
    static MAP: std::sync::OnceLock<Mutex<HashMap<i64, Arc<ResponseFuture>>>> =
        std::sync::OnceLock::new();
    MAP.get_or_init(|| Mutex::new(HashMap::new()))
}

impl ResponseFutureTable {
    /// Java: `responseTable.put(opaque, responseFuture)`。
    pub fn put(opaque: i64, future: Arc<ResponseFuture>) {
        response_future_map().lock().unwrap().insert(opaque, future);
    }

    /// Java: `responseTable.get(opaque)`。
    pub fn get(opaque: i64) -> Option<Arc<ResponseFuture>> {
        response_future_map().lock().unwrap().get(&opaque).cloned()
    }

    /// Java: `responseTable.remove(opaque)`。
    pub fn remove(opaque: i64) -> Option<Arc<ResponseFuture>> {
        response_future_map().lock().unwrap().remove(&opaque)
    }

    /// 存量（测试用）。
    pub fn len() -> usize {
        response_future_map().lock().unwrap().len()
    }

    /// Java: `scanResponseTable()`（`NettyRemotingAbstract.java:384-406` 行）：
    /// 摘除过期项并触发其回调，返回摘除数。
    /// 过期 future 以 `Timeout("wait response ... scan timeout ...")`
    /// 进 `on_exception`（Java `operationComplete` 拿 null-response 同义映射）。
    pub fn scan_expired() -> usize {
        let expired: Vec<Arc<ResponseFuture>> = {
            let mut map = response_future_map().lock().unwrap();
            let mut out = Vec::new();
            let stale: Vec<i64> = map
                .iter()
                .filter(|(_, f)| {
                    f.begin().elapsed().as_millis() as u64
                        >= f.timeout_ms().saturating_add(SCAN_GRACE_MS)
                })
                .map(|(k, _)| *k)
                .collect();
            for k in stale {
                if let Some(f) = map.remove(&k) {
                    out.push(f);
                }
            }
            out
        };
        let n = expired.len();
        for f in expired {
            // 可观测对应 Java `log.warn("remove timeout request, " + rep)`：
            // 此处不打日志（std-only 无日志门面；触发回调即等价可观测）。
            let opaque = f.opaque();
            let timeout_ms = f.timeout_ms();
            let addr = f.addr.clone();
            f.try_complete(Err(InvokeError::Timeout(format!(
                "wait response from {} scan timeout after {}ms (opaque={})",
                addr, timeout_ms, opaque
            ))));
        }
        n
    }

    /// 启动后台扫描线程（`remoting-response-scan`，1s 周期；`Once` 只起一次）。
    /// 调用点：`invoke_async` 入口（Java server/client 构造时起 Timer 同义，
    /// 此处懒启动 —— 首次异步调用前无表项，扫描空转无意义）。
    pub fn ensure_scan_thread() {
        static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
        ONCE.get_or_init(|| {
            std::thread::Builder::new()
                .name("remoting-response-scan".to_string())
                .spawn(|| loop {
                    std::thread::sleep(Duration::from_millis(1000));
                    let _ = ResponseFutureTable::scan_expired();
                })
                .expect("response scan thread spawn failed");
        });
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

    #[test]
    fn channel_listener_connect_and_close_hookup() {
        struct Recording {
            connected: Mutex<Vec<(String, u64)>>,
            closed: Mutex<Vec<(String, u64)>>,
        }
        impl ChannelEventListener for Recording {
            fn on_channel_connect(&self, remote_addr: &str, channel_id: u64) {
                self.connected
                    .lock()
                    .unwrap()
                    .push((remote_addr.to_string(), channel_id));
            }
            fn on_channel_close(&self, remote_addr: &str, channel_id: u64) {
                self.closed
                    .lock()
                    .unwrap()
                    .push((remote_addr.to_string(), channel_id));
            }
        }
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let rec = Arc::new(Recording {
            connected: Mutex::new(Vec::new()),
            closed: Mutex::new(Vec::new()),
        });
        server.register_channel_listener(rec.clone());
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());
        {
            let _client = RemotingClient::connect(&addr.to_string()).unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while rec.connected.lock().unwrap().is_empty() && std::time::Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(!rec.connected.lock().unwrap().is_empty());
            // 同一连接 connect/close 转发同一通道身份（注册记名与摘除定位同一编号）
            let connect_id = rec.connected.lock().unwrap()[0].1;
            assert_ne!(connect_id, 0, "通道身份不得为保留值 0");
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while rec.closed.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!rec.closed.lock().unwrap().is_empty());
        assert_eq!(
            rec.closed.lock().unwrap()[0].1,
            rec.connected.lock().unwrap()[0].1,
            "同一连接的 close 须转发与 connect 相同的通道身份"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    /// 通道记名分发：`register_default_processor_with_channel` 注册的处理
    /// 器收到本次连接的通道身份（非 0），且同一连接多次请求身份稳定。
    #[test]
    fn channel_aware_default_processor_receives_stable_channel_id() {
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        server.register_default_processor_with_channel(Arc::new(|cmd, channel_id| {
            let mut resp = RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
            resp.set_ext_field("channelId", &channel_id.to_string());
            resp
        }));
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let client = RemotingClient::connect(&addr.to_string()).unwrap();
        let first = client
            .invoke_sync(RemotingCommand::create_request(RequestCode::HeartBeat))
            .expect("记名默认处理器须命中");
        let second = client
            .invoke_sync(RemotingCommand::create_request(RequestCode::HeartBeat))
            .expect("同一连接第二次请求须命中");
        let id1: u64 = first
            .get_ext_field("channelId")
            .expect("须回传通道身份")
            .parse()
            .expect("通道身份须为数字");
        let id2: u64 = second
            .get_ext_field("channelId")
            .expect("须回传通道身份")
            .parse()
            .expect("通道身份须为数字");
        assert_ne!(id1, 0, "通道身份不得为保留值 0");
        assert_eq!(id1, id2, "同一连接的通道身份须稳定");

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

    // -----------------------------------------------------------------------
    // C1 调用语义单测：ResponseFuture 超时/等待、scan 清理、hook、信号量门、
    // 同步超时触发、TooMuch 文案。
    // -----------------------------------------------------------------------

    /// Java ResponseFuture#isTimeout / waitResponse ——
    /// begin+timeout 未到 → 未超时；wait 无响应 → None；put 后 wait 命中。
    #[test]
    fn response_future_timeout_and_wait_semantics() {
        let mut f = ResponseFuture::new(9_000_101, 60_000, None, None, "127.0.0.1:1");
        assert!(!f.is_timeout(), "60s 超时窗内不得判定超时");
        assert_eq!(f.opaque(), 9_000_101);
        assert_eq!(f.timeout_ms(), 60_000);
        assert!(f.is_send_request_ok(), "Java 字段初值即 true（ResponseFuture.java:39）");
        f.set_send_request_ok(false);
        assert!(!f.is_send_request_ok());
        f.set_send_request_ok(true);
        assert!(f.is_send_request_ok());

        // 无响应时限时等 → None（Java waitResponse 超时返回 null 同义）
        assert!(
            f.wait_response(50).is_none(),
            "无响应时 wait_response 须超时返回 None"
        );

        let mut resp = RemotingCommand::create_response(ResponseCode::Success, 9_000_101);
        resp.body = Some(b"ok".to_vec());
        f.put_response(resp);
        let got = f.wait_response(50).expect("put 后 wait 须命中");
        assert_eq!(got.code, ResponseCode::Success as i32);

        // 回绕 begin 模拟超时：begin+timeout 已过 → is_timeout
        f.begin = std::time::Instant::now() - std::time::Duration::from_secs(120);
        assert!(f.is_timeout(), "begin+timeout 已过须判定超时");
    }

    /// Java NettyRemotingAbstract#scanResponseTable —— 只清过期
    /// （begin+timeout+1000grace），新鲜保留；过期走 on_exception(Timeout)，
    /// 且该路径同样经 callbackExecutor 投递（executeInvokeCallback 同义）。
    #[test]
    fn scan_expired_removes_only_stale_and_fires_timeout() {
        const STALE: i64 = 9_000_201;
        const FRESH: i64 = 9_000_202;

        let (tx, rx) = mpsc::channel();
        let mut stale = ResponseFuture::new(
            STALE,
            50,
            Some(Arc::new(ChannelCallback { tx })),
            None,
            "127.0.0.1:1",
        );
        // 回拨 begin 模拟“已等待 5s”：50ms 超时 + 1000ms grace 均已耗尽
        stale.begin = std::time::Instant::now() - std::time::Duration::from_secs(5);
        ResponseFutureTable::put(STALE, Arc::new(stale));
        let fresh = ResponseFuture::new(FRESH, 60_000, None, None, "127.0.0.1:1");
        ResponseFutureTable::put(FRESH, Arc::new(fresh));

        let removed = ResponseFutureTable::scan_expired();
        assert!(removed >= 1, "至少清掉回拨的过期 future");
        assert!(
            ResponseFutureTable::get(STALE).is_none(),
            "过期 future 须从表摘除"
        );
        assert!(
            ResponseFutureTable::get(FRESH).is_some(),
            "新鲜 future 不得被扫描误删"
        );
        ResponseFutureTable::remove(FRESH);

        match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(AsyncOutcome::Exception { timeout, thread }) => {
                assert!(timeout, "扫描过期须映射为 InvokeError::Timeout");
                assert_eq!(thread, "remoting-callback-executor");
            }
            Ok(AsyncOutcome::Success { .. }) => panic!("扫描过期不得走 on_success"),
            Err(_) => panic!("扫描过期回调未送达"),
        }
    }

    /// Java executeCallbackOnlyOnce —— 首个 try_complete 生效，
    /// 后续被丢弃；permit（SemaphoreReleaseOnlyOnce 同义）恰释放一次。
    #[test]
    fn try_complete_first_wins_and_releases_permit() {
        let sem = Arc::new(Semaphore::new(1));
        let guard = sem.try_acquire(0).expect("首取须成功");
        assert_eq!(sem.available_permits(), 0);

        let (tx, rx) = mpsc::channel();
        let f = ResponseFuture::new(
            9_000_301,
            5000,
            Some(Arc::new(ChannelCallback { tx })),
            Some(guard),
            "127.0.0.1:1",
        );
        ResponseFutureTable::put(9_000_301, Arc::new(f));
        let picked = ResponseFutureTable::remove(9_000_301).expect("须能摘除");
        let ok_resp = RemotingCommand::create_response(ResponseCode::Success, 9_000_301);
        assert!(picked.try_complete(Ok(ok_resp)), "首次 complete 须生效");
        assert!(
            !picked.try_complete(Err(InvokeError::Timeout("late".into()))),
            "二次 complete 须被丢弃（once 语义）"
        );
        // permit 恰释放一次
        assert_eq!(sem.available_permits(), 1, "permit 须恰释放一次");

        match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(AsyncOutcome::Success { code, .. }) => {
                assert_eq!(code, ResponseCode::Success as i32)
            }
            other => panic!("首胜应为成功回调，实际: {:?}", other.is_ok()),
        }
        // 回调后无二次投递
        assert!(
            rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "once 语义下不得有第二次回调"
        );
    }

    /// Java acquire(permit, true) 公平信号量门 —— 无 permit 立即失败；
    /// try_acquire(timeout) 到期仍无 permit 返回 None；释放后可再取。
    #[test]
    fn semaphore_permit_gate() {
        let sem = Arc::new(Semaphore::new(2));
        let g1 = sem.try_acquire(0).expect("permit 足须立取");
        let _g2 = sem.try_acquire(0).expect("permit 足须立取");
        assert_eq!(sem.available_permits(), 0);
        assert!(
            sem.try_acquire(0).is_none(),
            "耗尽时 try_acquire(0) 须立即失败（Java RemotingTooMuchRequestException 同义）"
        );
        let start = std::time::Instant::now();
        assert!(
            sem.try_acquire(50).is_none(),
            "超时窗内无释放须返回 None"
        );
        assert!(
            start.elapsed() >= Duration::from_millis(50),
            "try_acquire(timeout) 须等足超时窗"
        );
        drop(g1);
        assert_eq!(sem.available_permits(), 1, "释放须归还 permit");
        assert!(sem.try_acquire(0).is_some(), "释放后须可再取");
    }

    /// C1 超时触发：黑洞 server 只收不回 → invoke_sync_timeout 按
    /// timeout_ms 触发 TimedOut/WouldBlock（Java waitResponse 超时同义）。
    #[test]
    fn invoke_sync_timeout_triggers_on_silent_server() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let _ = protocol::read_frame(&mut stream);
                std::thread::sleep(Duration::from_secs(5));
            }
        });

        let client = RemotingClient::connect(&addr.to_string()).unwrap();
        let req = RemotingCommand::create_request(RequestCode::HeartBeat);
        match client.invoke_sync_timeout(req, 300) {
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(e) => panic!("静默 server 须映射为超时类错误，实际: {}", e),
            Ok(_) => panic!("静默 server 不得返回响应"),
        }
    }

    /// Java RemotingTooMuchRequestException 文案归入可重试桶 ——
    /// Display 须含 "send request failed"（SendCallback onException 断言依据）。
    #[test]
    fn too_many_requests_error_wording() {
        let e = InvokeError::TooMuch("test-marker".to_string());
        assert!(
            e.to_string().contains("send request failed"),
            "TooMuch 文案须落入可重试桶，实际: {}",
            e
        );
    }

    /// 记录型 hook：记录 before/after 事件。
    struct RecHook {
        events: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl RpcHook for RecHook {
        fn do_before_request(&self, addr: &str, req: &RemotingCommand) {
            self.events
                .lock()
                .unwrap()
                .push(format!("before {} {}", addr, req.code));
        }
        fn do_after_response(
            &self,
            addr: &str,
            req: &RemotingCommand,
            resp: &RemotingCommand,
        ) {
            self.events.lock().unwrap().push(format!(
                "after {} {} {}",
                addr, req.code, resp.code
            ));
        }
    }

    /// Java RPCHook#doBeforeRequest/doAfterResponse（NettyRemotingAbstract
    /// 169/177/203/207，client 372/378）—— server 匹配路径与 client 同步
    /// 路径都须触发 before+after；无 processor 兜底路径不触发 hook
    /// （Java processRequestCommand 仅匹配分支回调 hook 同义）。
    #[test]
    fn server_and_client_hooks_fire_before_after() {
        // —— 匹配路径 ——
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let srv_events = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        server.register_rpc_hook(Arc::new(RecHook {
            events: srv_events.clone(),
        }));
        server.register_processor(RequestCode::HeartBeat, Arc::new(|cmd| {
            RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
        }));
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let client = RemotingClient::connect(&addr.to_string()).unwrap();
        let cli_events = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        client.register_rpc_hook(Arc::new(RecHook {
            events: cli_events.clone(),
        }));
        let req = RemotingCommand::create_request(RequestCode::HeartBeat);
        let resp = client.invoke_sync(req).expect("匹配路径须成功");
        assert_eq!(resp.code, ResponseCode::Success as i32);

        let srv = srv_events.lock().unwrap();
        assert_eq!(srv.len(), 2, "server 匹配路径须恰 before+after，实际: {:?}", *srv);
        assert!(
            srv[0].starts_with(&format!("before ")),
            "server 先 before: {:?}",
            *srv
        );
        assert!(
            srv[1].contains(&format!(
                " {} {}",
                RequestCode::HeartBeat as i32,
                ResponseCode::Success as i32
            )),
            "server after 须带请求码与响应码: {:?}",
            *srv
        );
        let cli = cli_events.lock().unwrap();
        assert_eq!(cli.len(), 2, "client 同步路径须恰 before+after，实际: {:?}", *cli);
        assert!(cli[0].starts_with("before "));
        assert!(cli[1].starts_with("after "));

        // —— 无 processor 兜底路径：hook 不触发 ——
        let server2 = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr2 = server2.local_addr().unwrap();
        let srv2_events = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        server2.register_rpc_hook(Arc::new(RecHook {
            events: srv2_events.clone(),
        }));
        let server2 = Arc::new(server2);
        let srv2 = server2.clone();
        std::thread::spawn(move || srv2.run());

        let client2 = RemotingClient::connect(&addr2.to_string()).unwrap();
        let resp2 = client2
            .invoke_sync(RemotingCommand::create_request(RequestCode::GetTopicRouteInfo))
            .unwrap();
        assert_eq!(resp2.code, ResponseCode::RequestCodeNotSupported as i32);
        assert!(
            srv2_events.lock().unwrap().is_empty(),
            "无 processor 兜底路径不得触发 server hook"
        );

        std::thread::sleep(Duration::from_millis(10));
    }

    /// 静态 invoke_async（无实例 hook 位）走进程级全局 hook 注册表 ——
    /// before 仍须触发（Java 静态路径缺 hook 位的已知偏差，见函数注记）。
    #[test]
    fn global_rpc_hook_fires_for_static_async() {
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        server.register_processor(RequestCode::SendMessage, Arc::new(|cmd| {
            RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
        }));
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let events = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        register_global_rpc_hook(Arc::new(RecHook {
            events: events.clone(),
        }));

        let (tx, rx) = mpsc::channel();
        RemotingClient::invoke_async(
            &addr.to_string(),
            RemotingCommand::create_request(RequestCode::SendMessage),
            5000,
            Arc::new(ChannelCallback { tx }),
        );
        match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(AsyncOutcome::Success { .. }) => {}
            other => panic!("全局 hook 不得影响正常回调，is_ok={}", other.is_ok()),
        }
        let ev = events.lock().unwrap();
        assert!(
            ev.iter()
                .any(|e| e.contains(&format!(" {}", RequestCode::SendMessage as i32))),
            "全局 hook 须记录到 SendMessage before，实际: {:?}",
            *ev
        );

        std::thread::sleep(Duration::from_millis(10));
    }

    /// 常驻通道复用：同一地址两次 `cached_invoke_sync` 共用同一连接
    /// （server 侧只见一次 connect；Java `channelTables` 复用同义），
    /// 且通道身份稳定（记名处理器两次见同一 channel_id）。
    #[test]
    fn cached_channel_reused_across_calls() {
        struct Counting {
            n: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl ChannelEventListener for Counting {
            fn on_channel_connect(&self, _remote_addr: &str, _channel_id: u64) {
                self.n
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let server = RemotingServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let connects = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        server.register_channel_listener(Arc::new(Counting {
            n: connects.clone(),
        }));
        server.register_default_processor_with_channel(Arc::new(|cmd, channel_id| {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
            resp.set_ext_field("channelId", &channel_id.to_string());
            resp
        }));
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());

        let first = cached_invoke_sync(
            &addr,
            RemotingCommand::create_request(RequestCode::HeartBeat),
        )
        .expect("首次常驻调用须成功");
        let second = cached_invoke_sync(
            &addr,
            RemotingCommand::create_request(RequestCode::HeartBeat),
        )
        .expect("二次常驻调用须成功（复用不断连）");
        assert_eq!(first.code, ResponseCode::Success as i32);
        assert_eq!(second.code, ResponseCode::Success as i32);
        assert_eq!(
            first.get_ext_field("channelId"),
            second.get_ext_field("channelId"),
            "同一常驻连接的通道身份须稳定"
        );
        // 等 server 侧建连回调落地后断言只建连一次
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while connects.load(std::sync::atomic::Ordering::SeqCst) == 0
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            connects.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "两次调用须复用同一连接（server 只见一次 connect）"
        );

        std::thread::sleep(Duration::from_millis(10));
    }

    /// 失败摘除：首次建连失败不留毒化表项 —— 端口释放后重绑 server，
    /// 同一地址再次调用即成功（Java `closeChannel` 摘除后重建同义）。
    #[test]
    fn cached_channel_failure_evicts_and_reconnects() {
        // 占一个端口后释放，得到“当前空闲”的地址
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        drop(probe);
        assert!(
            cached_invoke_sync(
                &addr,
                RemotingCommand::create_request(RequestCode::HeartBeat)
            )
            .is_err(),
            "无监听须失败"
        );

        let server = RemotingServer::bind(&addr).expect("释放端口须可重绑");
        server.register_processor(RequestCode::HeartBeat, Arc::new(|cmd| {
            RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
        }));
        let server = Arc::new(server);
        let srv = server.clone();
        std::thread::spawn(move || srv.run());
        let resp = cached_invoke_sync(
            &addr,
            RemotingCommand::create_request(RequestCode::HeartBeat),
        )
        .expect("摘除后重建须成功");
        assert_eq!(resp.code, ResponseCode::Success as i32);

        std::thread::sleep(Duration::from_millis(10));
    }
}
