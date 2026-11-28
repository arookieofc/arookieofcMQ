//! Java: `openmessaging/.../utils/OMSUtil.java` 全文（tag `rocketmq-all-4.9.2`，
//! `OMSUtil.java:36-180`）。
//!
//! 覆盖：`buildInstanceName`（`:43-45`）、`msgConvert(BytesMessage)`（`:47-74`）、
//! `msgConvert(MessageExt)`（`:76-103`）、`isOMSHeader`（`:105-116`）、
//! `sendResultConvert`（`:121-124`）、`buildKeyValue`（`:126-134`）、
//! `cycle`（`:139-179`）。
//!
//! OUR DEVIATIONS：`UtilAll.getPid()` → `std::process::id()`（同为进程号）；
//! `System.nanoTime()` → 纪元纳秒（同为单调递增数，形状
//! `"<pid>%OpenMessaging%<nanos>"` 逐字）；`MessageAccessor.putProperty`
#![forbid(unsafe_code)]
//! （系统键旁路）→ 直调 `put_property`（本树无用户键校验门）；
//! `msgConvert` 的 `getBornHost/getStoreHost`（`InetSocketAddress`
//! 渲染）→ `string_value_of_socket_addr`（`String.valueOf` 前导斜线形，
//! V6 括号形状偏差已注）；`assert SEND_OK`（`:122`）为 JVM 默认关闭态
//! → 不建模门控（`SEND_OK` 门在调用方：同步 `send` 先抛
//! `ProducerImpl.java:69-72`，异步 `onSuccess` `:100-103` 无门 resolve）；
//! `cycle` 的 `remove()`（删底层迭代器当前元）→ 删最近一次返回元（`Vec`
//! 背书可观测一致）；空 `cycle` 的 `next()` 抛 `NoSuchElementException`
//! → `None`（Rust 无受检抛错，已注）。

use super::api::{BuiltinKeys, KeyValue, OmsError};
use super::domain::{BytesMessageImpl, SendResultImpl};
use crate::client::producer::SendResult;
use crate::common::message::MessageExt;

/// Java: `buildInstanceName`（`OMSUtil.java:43-45`）。
pub fn build_instance_name() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{}%OpenMessaging%{}", std::process::id(), nanos)
}

/// Java: direct-namesrv access-points 空检查（`AbstractOMSProducer.java:56-62` /
/// `PullConsumerImpl.java:64-70` / `PushConsumerImpl.java:56-62`，消息逐字）。
/// env 判定外置为 `direct_namesrv` 参数，使测试无需 `unsafe set_var`
///（edition 2024 下 `set_var/remove_var` 为 unsafe，与模块
/// `#![forbid(unsafe_code)]` 冲突，已注）。
pub fn check_direct_namesrv_access_points(
    access_points: Option<&str>,
    direct_namesrv: bool,
) -> Result<(), OmsError> {
    if direct_namesrv {
        if access_points.unwrap_or("").is_empty() {
            return Err(OmsError::runtime("OMS AccessPoints is null or empty."));
        }
    }
    Ok(())
}

/// Java: `msgConvert(BytesMessage)`（`OMSUtil.java:47-74`）：
/// body 直拷 → `DESTINATION` 置 topic → `START_TIME>0` 置定时键 →
/// userHeaders 全拷 → sysHeaders 全拷（系统头高优先级覆盖，`:68-71`）。
pub fn msg_convert_to_rmq(oms_message: &BytesMessageImpl) -> crate::common::message::Message {
    let mut rmq_message = crate::common::message::Message::new(
        &oms_message
            .sys_headers()
            .get_string_or(BuiltinKeys::DESTINATION, ""),
        None,
        None,
        oms_message.body().to_vec(),
    );

    // `DESTINATION` 已在构造时置 topic；此处系统头回填覆盖含它自身（`:68-71`）。
    if oms_message.sys_headers().contains_key(BuiltinKeys::START_TIME) {
        let deliver_time = oms_message
            .sys_headers()
            .get_long_or(BuiltinKeys::START_TIME, 0);
        if deliver_time > 0 {
            rmq_message.put_property(
                super::domain::RocketMQConstants::START_DELIVER_TIME,
                &deliver_time.to_string(),
            );
        }
    }

    for key in oms_message.user_headers().key_set() {
        if let Some(value) = oms_message.user_headers().get_string(&key) {
            rmq_message.put_property(&key, &value);
        }
    }

    for key in oms_message.sys_headers().key_set() {
        if let Some(value) = oms_message.sys_headers().get_string(&key) {
            rmq_message.put_property(&key, &value);
        }
    }

    rmq_message
}

/// Java: `String.valueOf(InetSocketAddress)`（`OMSUtil.java:98/100` 经
/// `msgConvert` 调 `getBornHost/getStoreHost`）：`InetSocketAddress.toString()`
/// 对纯 IP 端点渲染为 `"/<ip>:<port>"`（前导斜线，无主机名前缀）。
/// `SocketAddr` 无主机名，此处恒前导斜线形；V6 括号（`[::1]:port`）与 Java
/// 全零展开形偏差已注。
fn string_value_of_socket_addr(addr: &std::net::SocketAddr) -> String {
    format!("/{}", addr)
}

/// Java: `msgConvert(MessageExt)`（`OMSUtil.java:76-103`）：body 直拷 →
/// 属性按 `isOMSHeader` 分流 → 七系统头依次置入（`:93-101`，后写覆盖；
/// `SEARCH_KEYS` 恒置入——Java `:97` 不论 `getKeys()` 是否 `null`
/// （`null` 值此处收敛为空串，`contains_key` 恒真同形；值侧
/// `None/空串/值` 三分与 Java `null/空串/值` 三分偏差已注）。
pub fn msg_convert_from_rmq(rmq_msg: &MessageExt) -> BytesMessageImpl {
    let mut oms_msg = BytesMessageImpl::new();
    oms_msg.set_body(rmq_msg.message.body.clone());

    for (key, value) in &rmq_msg.message.properties {
        if is_oms_header(key) {
            oms_msg.sys_headers_mut().put(key, value.clone());
        } else {
            oms_msg.user_headers_mut().put(key, value.clone());
        }
    }

    oms_msg
        .sys_headers_mut()
        .put(BuiltinKeys::MESSAGE_ID, rmq_msg.msg_id.clone());
    oms_msg
        .sys_headers_mut()
        .put(BuiltinKeys::DESTINATION, rmq_msg.message.topic.clone());
    // `SEARCH_KEYS` 恒置入（Java `OMSUtil.java:97` 不论 `getKeys()` 是否 null）：
    oms_msg
        .sys_headers_mut()
        .put(
            BuiltinKeys::SEARCH_KEYS,
            rmq_msg.message.get_keys().cloned().unwrap_or_default(),
        );
    oms_msg.sys_headers_mut().put(
        BuiltinKeys::BORN_HOST,
        string_value_of_socket_addr(&rmq_msg.born_socket_addr()),
    );
    oms_msg.sys_headers_mut().put(
        BuiltinKeys::BORN_TIMESTAMP,
        rmq_msg.born_timestamp.to_string(),
    );
    oms_msg.sys_headers_mut().put(
        BuiltinKeys::STORE_HOST,
        string_value_of_socket_addr(&rmq_msg.store_socket_addr()),
    );
    oms_msg.sys_headers_mut().put(
        BuiltinKeys::STORE_TIMESTAMP,
        rmq_msg.store_timestamp.to_string(),
    );
    oms_msg
}

/// Java: `isOMSHeader`（`OMSUtil.java:105-116`）：`BuiltinKeys` 声明字段反射
/// 比对 → 此处显式常量表（同树九键自洽——见 `api.rs` 注记）。
pub fn is_oms_header(value: &str) -> bool {
    matches!(
        value,
        v if v == BuiltinKeys::DESTINATION
            || v == BuiltinKeys::MESSAGE_ID
            || v == BuiltinKeys::START_TIME
            || v == BuiltinKeys::TIMEOUT
            || v == BuiltinKeys::SEARCH_KEYS
            || v == BuiltinKeys::BORN_HOST
            || v == BuiltinKeys::BORN_TIMESTAMP
            || v == BuiltinKeys::STORE_HOST
            || v == BuiltinKeys::STORE_TIMESTAMP
    )
}

/// Java: `sendResultConvert`（`OMSUtil.java:121-124`；`assert SEND_OK`（`:122`）
/// 为 JVM 默认关闭态 → 无门，直转；`SEND_OK` 门由调用方承担——同步 `send`
/// 已在 `ProducerImpl.java:69-72` 先抛，异步 `onSuccess` `:100-103` 无门 resolve）。
pub fn send_result_convert(rmq_result: &SendResult) -> SendResultImpl {
    SendResultImpl::new(rmq_result.msg_id.clone(), KeyValue::new())
}

/// Java: `buildKeyValue`（`OMSUtil.java:126-134`）：多表合并（后表覆盖）。
pub fn build_key_value(parts: &[&KeyValue]) -> KeyValue {
    let mut merged = KeyValue::new();
    for part in parts {
        for key in part.key_set() {
            if let Some(value) = part.get_string(&key) {
                merged.put(&key, value);
            }
        }
    }
    merged
}

/// Java: `cycle(Iterable)`（`OMSUtil.java:139-179`）：无限循环迭代器。
#[derive(Debug, Clone)]
pub struct CycleIter<T: Clone> {
    items: Vec<T>,
    index: usize,
    /// 最近一次 `next` 返回元在 `items` 中的下标（`remove` 面）。
    last: Option<usize>,
}

impl<T: Clone> CycleIter<T> {
    /// 新循环迭代器（空表 → `has_next()==false`，`next()==None`）。
    pub fn new(items: Vec<T>) -> Self {
        Self {
            items,
            index: 0,
            last: None,
        }
    }

    /// Java: `hasNext`（`OMSUtil.java:159-161`）。
    pub fn has_next(&self) -> bool {
        !self.items.is_empty()
    }

    /// Java: `next`（`OMSUtil.java:163-172`；空表抛错 → `None`）。
    pub fn next(&mut self) -> Option<T> {
        if self.items.is_empty() {
            return None;
        }
        let at = self.index % self.items.len();
        self.index = self.index.wrapping_add(1);
        self.last = Some(at);
        Some(self.items[at].clone())
    }

    /// Java: `remove`（`OMSUtil.java:175-177`）：删最近一次返回元。
    pub fn remove(&mut self) {
        if let Some(at) = self.last.take() {
            if at < self.items.len() {
                self.items.remove(at);
                if self.index > 0 {
                    self.index -= 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::producer::SendStatus;

    #[test]
    fn d6_oms_util_build_instance_name_shape() {
        // `OMSUtil.java:43-45` 形状 `"<pid>%OpenMessaging%<nanos>"`。
        let name = build_instance_name();
        let pid = std::process::id().to_string();
        assert!(name.starts_with(&format!("{}%OpenMessaging%", pid)));
    }

    #[test]
    fn d6_oms_util_msg_convert_round_trip() {
        // `msgConvert` 双向 + `isOMSHeader` 分流。
        let mut oms = BytesMessageImpl::new();
        oms.set_body(vec![b'a', b'b']);
        oms.sys_headers_mut()
            .put(BuiltinKeys::DESTINATION, "HELLO_QUEUE");
        oms.sys_headers_mut().put(BuiltinKeys::START_TIME, 12345i64);
        oms.user_headers_mut().put("k", "v");

        let rmq = msg_convert_to_rmq(&oms);
        assert_eq!(rmq.topic, "HELLO_QUEUE");
        assert_eq!(
            rmq.get_property(super::super::domain::RocketMQConstants::START_DELIVER_TIME),
            Some(&"12345".to_string())
        );
        // 系统头高优先级：DESTINATION 同时落用户属性区（`:68-71` 覆盖序同形）。
        assert_eq!(rmq.body, vec![b'a', b'b']);

        let mut ext = MessageExt::new(
            "HELLO_QUEUE",
            vec![b'a', b'b'],
            std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911),
        );
        ext.msg_id = "NewMsgId".to_string();
        let back = msg_convert_from_rmq(&ext);
        assert_eq!(
            back.sys_headers()
                .get_string(BuiltinKeys::MESSAGE_ID)
                .as_deref(),
            Some("NewMsgId")
        );
        assert_eq!(back.body(), &[b'a', b'b']);
        // Java `OMSUtil.java:97`：`SEARCH_KEYS` 恒置入（无 keys → 空串），
        // `String.valueOf` 前导斜线形（`:98/100`）。
        assert!(back.sys_headers().contains_key(BuiltinKeys::SEARCH_KEYS));
        assert_eq!(
            back.sys_headers()
                .get_string(BuiltinKeys::SEARCH_KEYS)
                .as_deref(),
            Some("")
        );
        assert_eq!(
            back.sys_headers()
                .get_string(BuiltinKeys::BORN_HOST)
                .as_deref(),
            Some("/127.0.0.1:10911")
        );
        assert_eq!(
            back.sys_headers()
                .get_string(BuiltinKeys::STORE_HOST)
                .as_deref(),
            Some("/127.0.0.1:10911")
        );
        assert!(is_oms_header(BuiltinKeys::DESTINATION));
        assert!(!is_oms_header("k"));
    }

    #[test]
    fn d6_oms_util_send_result_convert_and_build_key_value() {
        // `sendResultConvert`（`:121-124`）+ `buildKeyValue`（`:126-134`）。
        let r = SendResult {
            send_status: SendStatus::SendOk,
            msg_id: "TestMsgID".to_string(),
            message_queue_topic: "T".to_string(),
            message_queue_broker_name: "B".to_string(),
            message_queue_id: 0,
            queue_offset: 0,
            queue_commit_log_offset: 0,
            region_id: None,
            trace_on: false,
            offset_msg_id: String::new(),
        };
        assert_eq!(send_result_convert(&r).message_id(), "TestMsgID");

        let mut a = KeyValue::new();
        a.put("k1", "v1");
        let mut b = KeyValue::new();
        b.put("k2", "v2");
        let merged = build_key_value(&[&a, &b]);
        assert_eq!(merged.get_string("k1").as_deref(), Some("v1"));
        assert_eq!(merged.get_string("k2").as_deref(), Some("v2"));
    }

    #[test]
    fn d6_oms_util_cycle_iter() {
        // `cycle`（`:139-179`）：循环 + 空表。
        let mut it = CycleIter::new(vec![1, 2, 3]);
        assert!(it.has_next());
        assert_eq!(
            (0..7).map(|_| it.next()).collect::<Vec<_>>(),
            vec![
                Some(1),
                Some(2),
                Some(3),
                Some(1),
                Some(2),
                Some(3),
                Some(1)
            ]
        );
        it.remove();
        assert!(it.has_next());

        let mut empty: CycleIter<i32> = CycleIter::new(vec![]);
        assert!(!empty.has_next());
        assert_eq!(empty.next(), None);
    }
}
