#![forbid(unsafe_code)]

//! 同步/异步/oneway 发送 —— 对齐
//! `org.apache.rocketmq.example.openmessaging.SimpleProducer`
//! （`rocketmq-all-4.9.2`，`SimpleProducer.java:30-76`）。
//!
//! Java 要点：`OMS.getMessagingAccessPoint(url)`（:33-34）→
//! `createProducer()`（:36）→ 接入点/生产者双 `startup()`（:36/:39）→
//! 同步 `send`（:44）→ `sendAsync + FutureListener`（:51-60，
//! `operationComplete` 成功/失败双分支 `:54-59` + `countDownLatch.countDown`
//! `:60`）→ `sendOneway`（:66）→ `countDownLatch.await + sleep(500)`
//! （:71-72，one-way 落盘等待）→ `shutdown()`（:75）。
//!
//! 偏差见 `super::super`（`example/mod.rs` OUR DEVIATIONS）；另：
//! - 硬编码 URL（`:34` `"oms:rocketmq://localhost:9876/default:default"`）删除，
//!   改为 `url` 形参经 `get_messaging_access_point(url, broker)` 注入
//!   （broker 显式入参，namesrv 寻址省略）；
//! - `CountDownLatch(1)`（:49）+ `await/sleep(500)`（:71-72）收敛为
//!   `FutureListener` 内 `AtomicBool` 释放标志 + `get_with_timeout` 等待
//!   （调用方驱动，无隐式休眠；不断言耗时；`countDown` 过零 no-op 同形——
//!   成功 `get` 的重通知（`promise.rs`，`DefaultPromise.java:188-197`）
//!   多次回调只置一次）。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::broker::in_process::InProcessBroker;
use crate::openmessaging::access_point::get_messaging_access_point;
use crate::openmessaging::api::{
    FutureListener, MessageFactory, OmsError, OmsMessagingAccessPoint, OmsProducer,
    ServiceLifecycle,
};
use crate::openmessaging::domain::SendResultImpl;
use crate::openmessaging::promise::DefaultPromise;

/// latch 释放标志（Java `:52-60` `FutureListener` 的调用方驱动收敛：
/// 成功/失败均释放，对应 `countDownLatch.countDown()` `:60`；`store(true)`
/// 过零 no-op 同形，多次回调（成功 `get` 重通知）只释放一次）。
struct AsyncCounter {
    released: Arc<AtomicBool>,
}

impl FutureListener<SendResultImpl> for AsyncCounter {
    fn operation_complete(&self, future: &DefaultPromise<SendResultImpl>) {
        // Java `:54-59` 成功/失败双分支收敛为统一释放（结果经 promise 透出）。
        let _ = future.get_throwable();
        self.released.store(true, Ordering::SeqCst);
    }
}

/// 发送同步 + 异步 + oneway 各一条（Java `:44/:51/:66` 形状），返回 `()`
/// （Java `:46/:58/:67` 打印行收敛为 promise/计数断言，见测试）。
pub fn run(broker: &Arc<InProcessBroker>, url: &str, topic: &str) -> Result<(), OmsError> {
    let access_point = get_messaging_access_point(url, Arc::clone(broker))?;
    let mut producer = access_point.create_producer()?;
    // Java `:36/:39` 双 startup（接入点空实现 + 生产者）。
    access_point.startup();
    producer.startup()?;
    // Java `:44` 同步发送。
    let mut sync_msg = producer.create_bytes_message(topic, b"OMS_HELLO_BODY".to_vec());
    let sync_result = producer.send(&mut sync_msg)?;
    assert!(!sync_result.message_id().is_empty());
    // Java `:51-60` 异步发送 + 监听器释放。
    let released = Arc::new(AtomicBool::new(false));
    let mut async_msg = producer.create_bytes_message(topic, b"OMS_HELLO_BODY".to_vec());
    let promise = producer.send_async(&mut async_msg);
    promise.add_listener(Some(Box::new(AsyncCounter {
        released: Arc::clone(&released),
    }) as Box<dyn FutureListener<SendResultImpl>>));
    let async_result = promise.get_with_timeout(10_000)?;
    assert!(!async_result.message_id().is_empty());
    // Java `:60 countDown` + `:71 await` 收敛：等的是释放本身（`released`），
    // 而非 promise（`set` 先唤醒等待者、后调监听器，`promise.rs:129-142`）。
    // 慷慨上限轮询，不断言耗时。
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !released.load(Ordering::SeqCst) {
        if std::time::Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(released.load(Ordering::SeqCst));
    // Java `:66` oneway 发送（无返回值、不抛错）。
    let oneway_msg = producer.create_bytes_message(topic, b"OMS_HELLO_BODY".to_vec());
    producer.send_oneway(&oneway_msg);
    // Java `:71-72` 的 `await/sleep` 由上 `get_with_timeout` 承担，不隐式休眠。
    producer.shutdown();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;

    #[test]
    fn simple_producer_sync_async_oneway_reachable() {
        let (broker, dir) = crate::example::test_broker("oms-simple-producer", 4);
        run(
            &broker,
            "oms:rocketmq://localhost:9876/default:default",
            "OMS_HELLO_TOPIC",
        )
        .expect("OMS 发送应成功");
        // 不断言耗时，只断言三条全部可达/可拉回。
        let mut total = 0;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message("OMS_HELLO_TOPIC", queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                total += pulled.msg_found_list.len();
            }
        }
        assert_eq!(total, 3);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
