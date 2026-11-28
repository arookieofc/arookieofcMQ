//! Wave D6 · `openmessaging` 模块 —— Apache {{SECRET_hdrdw4k2}} Java 4.9.2
//! `openmessaging/`（tag `rocketmq-all-4.9.2`，16 主文件 + `openmessaging-api`
//! 外部依赖）的 std-only Rust 1:1 复刻。
//!
//! # 文件 ↔ Java 对照（含 tag 行）
//!
//! | Rust | Java（`rocketmq-all-4.9.2`）|
//! |---|---|
//! | `api.rs` | `io.openmessaging` 外部 API（`openmessaging-api`，见 `openmessaging/pom.xml` 对该依赖的声明）的 in-tree 最小投影：`KeyValue`、`Message.BuiltinKeys`、`OMSBuiltinKeys`、`BytesMessage/Message`、`OMS`、`SendResult`、`Promise/Future/FutureListener`、producer/consumer 各接口、`ServiceLifecycle/MessageFactory`、拦截器与事务/流式桩 |
//! | `config.rs` | `openmessaging/.../config/ClientConfig.java` 全文 |
//! | `domain.rs` | `openmessaging/.../domain/BytesMessageImpl.java` 全文、`ConsumeRequest.java` 全文、`NonStandardKeys.java` 全文、`RocketMQConstants.java` 全文、`SendResultImpl.java` 全文 |
//! | `promise.rs` | `openmessaging/.../promise/DefaultPromise.java` 全文、`FutureState.java` 全文 |
//! | `bean_utils.rs` | `openmessaging/.../utils/BeanUtils.java` 全文 |
//! | `oms_util.rs` | `openmessaging/.../utils/OMSUtil.java` 全文 |
//! | `access_point.rs` | `openmessaging/.../rocketmq/MessagingAccessPointImpl.java` 全文 |
//! | `producer.rs` | `openmessaging/.../producer/AbstractOMSProducer.java` 全文、`ProducerImpl.java` 全文 |
//! | `consumer.rs` | `openmessaging/.../consumer/LocalMessageCache.java` 全文、`PullConsumerImpl.java` 全文、`PushConsumerImpl.java` 全文 |
//!
//! 排除（任务书）：`filter/example/` 演示、`logging/logappender/` 适配器；
//! SQL92 引擎复用既有 `filter`（不再建第二引擎）。
//!
//! # 全局偏离（OUR DEVIATIONS）
//!
//! 1. **`openmessaging-api` 外部依赖缺席**（std-only、无网络）→ `api.rs`
//!    in-tree 最小投影。键名字符串取“归一化等价”形（见 `bean_utils.rs` 注记：
//!    点/下划线切分→小写→首字母大写→拼接，如 `access.points`→`AccessPoints`），
//!    与上游键经同一归一化到达同一 setter，行为等价。
//! 2. **反射缺席** → `BeanUtils.populate` 以显式字段映射承担
//!    （`BeanSetter` trait；未知键忽略、`NoSuchMethod` 吞掉逐字）。
//! 3. **反射 `isOMSHeader`/`getLockInProcessQueue`/`FieldUtils`** → 显式常量表 /
//!    缓存自持 `ProcessQueue`（见 `consumer.rs` 注记）。
//! 4. **线程/执行器**：`DefaultPromise` 用 `Mutex/Condvar`（`waitTime =
//!    timeout - (now - createTime)` 逐字）；`LocalMessageCache`
//!    清理线程用 `std::thread` + 100ms 粒度停机轮询（`scheduleAtFixedRate`
//!    周期逐字，停机可 join）；`AsyncAppender` 同理（见 `logging`）。
//! 5. **in-tree 客户端构造需 `Arc<InProcessBroker>`**（本树
//!    `DefaultMQProducer::new(group, broker)` 等无 namesrv 形态）→
//!    各 `new` 显式接 broker；`OMS_RMQ_DIRECT_NAME_SRV` 的 access-points
//!    空检查保留（抛错 parity），地址落盘为 no-op（无 namesrv 字段，已注）。
//! 6. **Java `null` 返回**（`createStreamingConsumer`/`send(tx)` 等）→ `Option`
//!    （`None`）；`detachQueue` 的 `return null` 笔误 → `()`（已注）。
//! 7. **`mockito` 字段注入测试** → 进程内真仓 + 直接映射测试（行为断言同形）。
//! 8. **`System.currentTimeMillis/nanoTime`** → `now_millis` +
//!    `std::process::id()`（`buildInstanceName` 形状 `"<pid>%OpenMessaging%<nanos>"` 逐字）。

pub mod access_point;
pub mod api;
pub mod bean_utils;
pub mod config;
pub mod consumer;
pub mod domain;
pub mod oms_util;
pub mod producer;
pub mod promise;
