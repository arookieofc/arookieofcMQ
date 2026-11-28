//! Async processor path —— 1:1 对齐 `org.apache.rocketmq.remoting.netty`（tag 42df791）
//!
//! | Rust 项 | Java 源 |
//! |---------|---------|
//! | [`NettyRequestProcessor`] | `remoting/netty/NettyRequestProcessor.java` 全文（`processRequest` + `rejectRequest`） |
//! | [`AsyncNettyRequestProcessor`] | `remoting/netty/AsyncNettyRequestProcessor.java` 全文（`asyncProcessRequest` 默认实现） |
//! | [`RequestTask`] | `remoting/netty/RequestTask.java` 全文（含 `equals/hashCode/run/returnResponse`） |
//!
//! DEVIATIONS（std-only）:
//! - Java `processRequest(ChannelHandlerContext, RemotingCommand)` 的通道上下文以
//!   `channel_id: u64` 记名（与 `ChannelAwareProcessorFn` 同一 channel-less 对等物）。
//! - Java `AsyncNettyRequestProcessor#asyncProcessRequest` 把响应交回调后由框架写回
//!   channel；此处 `async_process_request` 同步执行 `process_request` 再调回调（调用方
//!   驱动，无 executor；见 C5 调用方驱动先例），channel 写回由调用方经回调结果完成。
//! - Java `RequestTask#returnResponse` 直写 channel；此处返回构造好的
//!   `RemotingCommand`，由调用方写回（同上）。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use super::command::{RemotingCommand, ResponseCode};

// ---------------------------------------------------------------------------
// NettyRequestProcessor —— 对齐 NettyRequestProcessor.java 全文
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.remoting.netty.NettyRequestProcessor`
/// （`processRequest(ctx, request)` + `rejectRequest()`）。
/// `EndTransactionProcessor` 等以 `rejectRequest() == false`
///（跑在 `endTransactionExecutor` 上，见 `broker/processor.rs#end_transaction_reject_request`）。
pub trait NettyRequestProcessor: Send + Sync {
    /// Java: `RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request)`.
    fn process_request(
        &self,
        channel_id: u64,
        request: &RemotingCommand,
    ) -> Result<RemotingCommand, String>;

    /// Java: `boolean rejectRequest()`.
    fn reject_request(&self) -> bool;
}

// ---------------------------------------------------------------------------
// AsyncNettyRequestProcessor —— 对齐 AsyncNettyRequestProcessor.java 全文
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.remoting.netty.AsyncNettyRequestProcessor`
/// （抽象类，实现 `NettyRequestProcessor`，`asyncProcessRequest` 默认实现为
/// `responseCallback.callback(processRequest(ctx, request))`）。
pub trait AsyncNettyRequestProcessor: NettyRequestProcessor {
    /// Java: `asyncProcessRequest(ctx, request, responseCallback)`（全文 3 行逻辑）——
    /// 同步执行 `processRequest`，异常转 `SYSTEM_ERROR` 响应，再调回调。
    /// 调用方驱动（无 executor；`BrokerFastFailure` 的 `returnResponse(SYSTEM_BUSY)`
    /// 快失败语义由调用方在回调/队列侧实现，见 `broker::fast_failure`）。
    fn async_process_request(
        &self,
        channel_id: u64,
        request: &RemotingCommand,
        response_callback: &dyn Fn(RemotingCommand),
    ) {
        let response = match self.process_request(channel_id, request) {
            Ok(resp) => resp,
            Err(remark) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(remark);
                resp
            }
        };
        response_callback(response);
    }
}

// ---------------------------------------------------------------------------
// RequestTask —— 对齐 RequestTask.java 全文
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.remoting.netty.RequestTask`
/// （`runnable` + `createTimestamp` + `channel` + `request` + `stopRun`；
/// `hashCode/equals/run/returnResponse`）。
/// `BrokerFastFailure#castRunnable` 从 `FutureTaskExt` 拆出本任务，
/// `cleanExpiredRequestInQueue` 按 `createTimestamp` 判定超时并
/// `setStopRun(true)` + `returnResponse(SYSTEM_BUSY)`。
pub struct RequestTask {
    /// Java: `runnable`（`run()` 守卫执行体）。
    runnable: Arc<dyn Fn() + Send + Sync>,
    /// 进程级创建序号（Java `:38` 首项 `runnable.hashCode()` 的 channel-less
    /// 等价物：Java 闭包匿名类按实例身份哈希，此处以创建序号同形区分）。
    runnable_id: u64,
    /// Java: `createTimestamp = System.currentTimeMillis()`（构造时冻结）。
    create_timestamp: i64,
    /// Java: `channel`（channel-less：记名 id）。
    pub channel_id: u64,
    /// Java: `request`（`returnResponse` 取 `opaque` 配对）。
    pub request_opaque: i32,
    /// Java: `stopRun`（超时/快失败后置 true，`run()` 不再执行）。
    stop_run: AtomicBool,
}

/// `runnable` 实例身份序号（构造时自增；Java 匿名 Runnable 类默认
/// `hashCode` 即实例身份的同形投影）。
fn next_runnable_id() -> u64 {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    SEQ.fetch_add(1, Ordering::Relaxed)
}

impl RequestTask {
    /// Java: `RequestTask(runnable, channel, request)` 构造器。
    pub fn new(
        runnable: Arc<dyn Fn() + Send + Sync>,
        channel_id: u64,
        request_opaque: i32,
        create_timestamp: i64,
    ) -> Self {
        Self {
            runnable,
            runnable_id: next_runnable_id(),
            create_timestamp,
            channel_id,
            request_opaque,
            stop_run: AtomicBool::new(false),
        }
    }

    /// Java: `getCreateTimestamp()`.
    pub fn create_timestamp(&self) -> i64 {
        self.create_timestamp
    }

    /// Java: `isStopRun()`.
    pub fn is_stop_run(&self) -> bool {
        self.stop_run.load(Ordering::SeqCst)
    }

    /// Java: `setStopRun(stopRun)`.
    pub fn set_stop_run(&self, stop: bool) {
        self.stop_run.store(stop, Ordering::SeqCst);
    }

    /// Java: `run()` —— `if (!stopRun) runnable.run()`.
    pub fn run(&self) {
        if !self.is_stop_run() {
            (self.runnable)();
        }
    }

    /// Java: `returnResponse(code, remark)` —— `createResponseCommand(code, remark)` +
    /// `setOpaque(request.getOpaque())` + `channel.writeAndFlush`。
    /// channel-less：返回配对好的响应，调用方写回。
    pub fn return_response(&self, code: ResponseCode, remark: String) -> RemotingCommand {
        let mut response = RemotingCommand::create_response(code, self.request_opaque as i64);
        response.remark = Some(remark);
        response
    }
}

/// Java: `RequestTask#equals` —— `createTimestamp` + `stopRun` 相等，channel 相等，
/// `request.getOpaque()` 相等（`request != null ? ... : that.request == null`）。
impl PartialEq for RequestTask {
    fn eq(&self, other: &Self) -> bool {
        self.create_timestamp == other.create_timestamp
            && self.is_stop_run() == other.is_stop_run()
            && self.channel_id == other.channel_id
            && self.request_opaque == other.request_opaque
    }
}

impl Eq for RequestTask {}

/// Java: `RequestTask#hashCode` —— runnable/createTimestamp/channel/request/stopRun
/// 组合（`RequestTask.java:37-44`，`31 * result + ...`）。channel-less 以
/// `channel_id` 代 channel 哈希；`runnable` 经内嵌闭包标识哈希（Java `:38`
/// 首项 `runnable.hashCode()`；Rust 闭包无默认哈希，以创建序号同形区分实例）。
impl std::hash::Hash for RequestTask {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.runnable_id.hash(state);
        self.create_timestamp.hash(state);
        self.channel_id.hash(state);
        self.request_opaque.hash(state);
        self.is_stop_run().hash(state);
    }
}

impl std::fmt::Debug for RequestTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestTask")
            .field("create_timestamp", &self.create_timestamp)
            .field("channel_id", &self.channel_id)
            .field("request_opaque", &self.request_opaque)
            .field("stop_run", &self.is_stop_run())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering as Ord};

    fn task(opaque: i32, ts: i64) -> RequestTask {
        RequestTask::new(Arc::new(|| {}), 7, opaque, ts)
    }

    // Java RequestTask#run：stopRun 置 true 后不再执行。
    #[test]
    fn request_task_run_guard() {
        let count = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&count);
        let t = RequestTask::new(
            Arc::new(move || {
                c.fetch_add(1, Ord::SeqCst);
            }),
            1,
            1,
            1,
        );
        t.run();
        assert_eq!(count.load(Ord::SeqCst), 1);
        t.set_stop_run(true);
        assert!(t.is_stop_run());
        t.run();
        assert_eq!(count.load(Ord::SeqCst), 1);
    }

    // Java equals：四元组一致才相等；opaque 不同即不等。
    #[test]
    fn request_task_equals_by_opaque() {
        assert_eq!(task(3, 100), task(3, 100));
        assert_ne!(task(3, 100), task(4, 100));
        assert_ne!(task(3, 100), task(3, 101));
    }

    // Java returnResponse：code + remark + opaque 配对。
    #[test]
    fn request_task_return_response_pairs_opaque() {
        let t = task(42, 100);
        let resp = t.return_response(ResponseCode::SystemBusy, "busy".to_string());
        assert_eq!(resp.code, ResponseCode::SystemBusy as i32);
        assert_eq!(resp.remark.as_deref(), Some("busy"));
        assert_eq!(resp.opaque, 42);
    }

    // AsyncNettyRequestProcessor 默认实现：成功直调回调；异常转 SYSTEM_ERROR。
    #[test]
    fn async_processor_default_impl() {
        struct OkProc;
        impl NettyRequestProcessor for OkProc {
            fn process_request(
                &self,
                _ch: u64,
                req: &RemotingCommand,
            ) -> Result<RemotingCommand, String> {
                Ok(RemotingCommand::create_response(
                    ResponseCode::Success,
                    req.opaque,
                ))
            }
            fn reject_request(&self) -> bool {
                false
            }
        }
        impl AsyncNettyRequestProcessor for OkProc {}
        struct ErrProc;
        impl NettyRequestProcessor for ErrProc {
            fn process_request(
                &self,
                _ch: u64,
                _req: &RemotingCommand,
            ) -> Result<RemotingCommand, String> {
                Err("boom".to_string())
            }
            fn reject_request(&self) -> bool {
                false
            }
        }
        impl AsyncNettyRequestProcessor for ErrProc {}

        let req = RemotingCommand::create_request(RequestCodeForTest);
        let got = std::cell::Cell::new(-1);
        OkProc.async_process_request(1, &req, &|r| got.set(r.code));
        assert_eq!(got.get(), ResponseCode::Success as i32);
        ErrProc.async_process_request(1, &req, &|r| {
            got.set(r.code);
            assert_eq!(r.remark.as_deref(), Some("boom"));
        });
        assert_eq!(got.get(), ResponseCode::SystemError as i32);
    }

    use crate::remoting::command::RequestCode;
    const RequestCodeForTest: RequestCode = RequestCode::HeartBeat;
}
