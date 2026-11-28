#![forbid(unsafe_code)]

//! Java: `logappender/src/main/java/org/apache/rocketmq/logappender/common/ProducerInstance.java`
//! 全文（tag `rocketmq-all-4.9.2`）。
//!
//! OUR DEVIATIONS（包注记三大项之外本文件特有）：
//! - `ConcurrentHashMap`（`:43`）→ `Mutex<HashMap>`：`getInstance :69` 的
//!   `putIfAbsent` 竞态在锁内检查-插入原子化（Winner 启动语义等价；全局单例
//!   `getProducerInstance :47-49` → `OnceLock<Mutex<ProducerInstance>>`）；
//! - `StringUtils.isBlank`（`:55-58`）→ `trim().is_empty()`；
//! - `removeAndClose :78` 的 `group == null` 门 → 空白归一（Rust 无 null；
//!   另见 `remove_and_close` 注记：Java 移除路径空白组泄漏，此处故意修复）；
//! - `getInstance` 抛错（`MQClientException`，`:55`）在进程内形态不可达
//!   （`start` 为幂等门），直接返回 `Arc<DefaultMQProducer>`；
//! - `closeAll :89-95` 的 `entrySet` 边遍历边删 → `mem::take` 整表移出后逐个
//!   `shutdown`（可观测行为等价：全移除、全关停）。

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex, OnceLock};

use crate::broker::in_process::InProcessBroker;
use crate::client::producer::{DefaultMQProducer, SendError};
use crate::common::message::Message;

/// Java: `APPENDER_TYPE`（`:33`）。
pub const APPENDER_TYPE: &str = "APPENDER_TYPE";
/// Java: `LOG4J_APPENDER`（`:35`）。
pub const LOG4J_APPENDER: &str = "LOG4J_APPENDER";
/// Java: `LOG4J2_APPENDER`（`:37`）。
pub const LOG4J2_APPENDER: &str = "LOG4J2_APPENDER";
/// Java: `LOGBACK_APPENDER`（`:39`）。
pub const LOGBACK_APPENDER: &str = "LOGBACK_APPENDER";
/// Java: `DEFAULT_GROUP`（`:41`）。
pub const DEFAULT_GROUP: &str = "rocketmq_appender";

/// Java: `ProducerInstance`（`:31`；`producerMap :43` + 单例 `:45`）。
#[derive(Default)]
pub struct ProducerInstance {
    producers: HashMap<String, Arc<DefaultMQProducer>>,
}

impl ProducerInstance {
    fn new() -> Self {
        Self::default()
    }

    /// Java: `getProducerInstance`（`:47-49`）——进程内全局单例。
    pub fn get_producer_instance() -> &'static Mutex<ProducerInstance> {
        static INSTANCE: OnceLock<Mutex<ProducerInstance>> = OnceLock::new();
        INSTANCE.get_or_init(|| Mutex::new(ProducerInstance::new()))
    }

    /// Java: `genKey`（`:51-53`）。
    pub fn gen_key(name_server_address: &str, group: &str) -> String {
        format!("{name_server_address}_{group}")
    }

    /// 空白组归一（Java `StringUtils.isBlank(group)`，`:55-58`）。
    fn normalize_group(group: &str) -> String {
        if group.trim().is_empty() {
            DEFAULT_GROUP.to_string()
        } else {
            group.to_string()
        }
    }

    /// Java: `getInstance`（`:55-75`）——命中即返，否则建 producer 并 `start`
    ///（`:73`）。`broker` 为显式入参（namesrv 寻址偏离——见包注记）；
    /// `name_server_address` 仅留作单例 key 分量（`genKey :51` 同形）。
    pub fn get_instance(
        &mut self,
        broker: &Arc<InProcessBroker>,
        name_server_address: &str,
        group: &str,
    ) -> Arc<DefaultMQProducer> {
        let group = Self::normalize_group(group);
        let key = Self::gen_key(name_server_address, &group);
        match self.producers.entry(key) {
            Entry::Occupied(entry) => Arc::clone(entry.get()),
            Entry::Vacant(entry) => {
                let producer = Arc::new(DefaultMQProducer::new(&group, Arc::clone(broker)));
                producer.start();
                Arc::clone(entry.insert(producer))
            }
        }
    }

    /// Java: `removeAndClose`（`ProducerInstance.java:77-87`）——移除并 `shutdown`（`:84`）。
    /// 偏离（故意的泄漏修复）：Java `:78-80` 仅 `group == null` 回落 `DEFAULT_GROUP`，
    /// 空白组直拼 key、删不掉 `getInstance :55-58`（`isBlank` 归一）建的条目而泄漏；
    /// 此处移除路径亦归一（`normalize_group`），空白组可正常移除。
    pub fn remove_and_close(&mut self, name_server_address: &str, group: &str) {
        let group = Self::normalize_group(group);
        let key = Self::gen_key(name_server_address, &group);
        if let Some(producer) = self.producers.remove(&key) {
            producer.shutdown();
        }
    }

    /// Java: `closeAll`（`:89-95`）——逐个移除并 `shutdown`。
    pub fn close_all(&mut self) {
        let producers = std::mem::take(&mut self.producers);
        for (_, producer) in producers {
            producer.shutdown();
        }
    }

    /// append 三件套共用的发送封装：Java 各 `append` 内联体
    /// （log4j `:82-91` / log4j2 `:99-108` / logback `:70-80`）的抽取——
    /// `new Message(topic, tag, data)` + `APPENDER_TYPE` 属性 + `sendOneway`
    /// （调用方驱动 flush——见包注记）。
    pub fn send_with_producer(
        producer: &DefaultMQProducer,
        topic: &str,
        tag: Option<&str>,
        appender_type: &str,
        data: &[u8],
    ) -> Result<(), SendError> {
        let mut msg = Message::new(topic, tag, None, data.to_vec());
        msg.put_property(APPENDER_TYPE, appender_type);
        producer.send_oneway(&mut msg)
    }

    /// `get_instance` + [`send_with_producer`](Self::send_with_producer) 一步到位。
    #[allow(clippy::too_many_arguments)]
    pub fn send_oneway(
        &mut self,
        broker: &Arc<InProcessBroker>,
        name_server_address: &str,
        group: &str,
        topic: &str,
        tag: Option<&str>,
        appender_type: &str,
        data: &[u8],
    ) -> Result<(), SendError> {
        let producer = self.get_instance(broker, name_server_address, group);
        Self::send_with_producer(&producer, topic, tag, appender_type, data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::consumer::PullStatus;
    use crate::common::message::message_const;

    #[test]
    fn singleton_get_instance_shared_and_send_reachable() {
        // Java `getInstance :55-75` + `genKey :51` 单例语义，真仓跑通。
        let (broker, dir) = crate::example::test_broker("logappender-pi", 4);
        let addr = "logappender-pi";
        let group = "logappender-pi-group";
        let topic = "LogappenderPiTest";
        let tag = "PiTag";
        let body = b"logappender singleton line".to_vec();
        {
            let mut inst = ProducerInstance::get_producer_instance().lock().unwrap();
            // 同 key 两次命中同一 producer（Java `:60-64`）。
            let a = inst.get_instance(&broker, addr, group);
            let b = inst.get_instance(&broker, addr, group);
            assert!(Arc::ptr_eq(&a, &b));
            // 空白组归一 `DEFAULT_GROUP`（Java `:55-58`）。
            let blank = inst.get_instance(&broker, addr, "   ");
            let named = inst.get_instance(&broker, addr, DEFAULT_GROUP);
            assert!(Arc::ptr_eq(&blank, &named));
            inst.send_oneway(&broker, addr, group, topic, Some(tag), LOG4J_APPENDER, &body)
                .expect("发送应成功");
        }
        // 只断言可达/可拉回（不计时）。
        let mut found = false;
        for queue_id in 0..broker.read_queue_num() as i32 {
            let pulled = broker.get_message(topic, queue_id, 0, 32);
            if pulled.pull_status == PullStatus::Found {
                for m in &pulled.msg_found_list {
                    if m.message.body == body {
                        assert_eq!(
                            m.message.properties.get(APPENDER_TYPE).map(String::as_str),
                            Some(LOG4J_APPENDER)
                        );
                        assert_eq!(
                            m.message
                                .properties
                                .get(message_const::PROPERTY_TAGS)
                                .map(String::as_str),
                            Some(tag)
                        );
                        found = true;
                    }
                }
            }
        }
        assert!(found, "单例发送的消息应可拉回");
        let mut inst = ProducerInstance::get_producer_instance().lock().unwrap();
        inst.remove_and_close(addr, group);
        inst.remove_and_close(addr, DEFAULT_GROUP);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn remove_and_close_blank_group_no_leak() {
        // 泄漏修复钉：Java `removeAndClose :77-80` 空白组删不掉 `getInstance :55-58`
        // 建的 `DEFAULT_GROUP` 条目；此处归一后可移除（新实例与旧指针不等）。
        let (broker, dir) = crate::example::test_broker("logappender-pi-blank", 1);
        let addr = "logappender-pi-blank";
        let mut inst = ProducerInstance::get_producer_instance().lock().unwrap();
        let a = inst.get_instance(&broker, addr, "   ");
        inst.remove_and_close(addr, "   ");
        let b = inst.get_instance(&broker, addr, "   ");
        assert!(!Arc::ptr_eq(&a, &b));
        inst.remove_and_close(addr, "   ");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
