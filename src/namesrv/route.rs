//! namesrv 包 —— 1:1 对齐 `org.apache.rocketmq.namesrv`
//!
//! | Rust 模块   | Java 类                                     |
//! |------------|---------------------------------------------|
//! | `route`    | `RouteInfoManager` / `BrokerLiveInfo` / `DataVersion` |
//!
//! Java 版 Namesrv 是无状态路由中心：Broker 定期(默认 30s)发 REGISTER_BROKER,
//! Namesrv 维护 topic → broker 队列映射表；Client 通过 GET_ROUTEINFO_BY_TOPIC 拉取。

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------
// QueueData / BrokerData —— 对齐 org.apache.rocketmq.common.route
// ---------------------------------------------------------------------------

/// Java: org.apache.rocketmq.common.protocol.route.QueueData
#[derive(Debug, Clone, PartialEq)]
pub struct QueueData {
    pub queue_id: i32,
    pub broker_name: String,
    /// Java: readQueueNums
    pub read_queue_nums: i32,
    /// Java: writeQueueNums
    pub write_queue_nums: i32,
    /// Java: perm（6 = 读|写）
    pub perm: i32,
    /// Java: topicSysFlag
    pub topic_sys_flag: i32,
}

/// Java: org.apache.rocketmq.common.protocol.route.BrokerData
#[derive(Debug, Clone)]
pub struct BrokerData {
    /// Java: cluster —— broker 所属集群
    pub cluster: String,
    /// Java: brokerName
    pub broker_name: String,
    /// Java: brokerAddrs: brokerId → address（0=MASTER）
    pub broker_addrs: HashMap<i64, String>,
}

/// Java: BrokerLiveInfo —— 注册上线的 broker 会话（心跳维持）
#[derive(Debug, Clone)]
pub struct BrokerLiveInfo {
    pub last_update_timestamp: i64,
    pub data_version: i64,
}

// ---------------------------------------------------------------------------
// TopicRouteData —— 对齐 org.apache.rocketmq.common.protocol.route.TopicRouteData
// ---------------------------------------------------------------------------

/// Java: TopicRouteData —— 应答 GET_ROUTEINFO_BY_TOPIC 的数据体
#[derive(Debug, Clone, Default)]
pub struct TopicRouteData {
    pub queue_datas: Vec<QueueData>,
    pub broker_datas: Vec<BrokerData>,
}

// ---------------------------------------------------------------------------
// RouteInfoManager —— 对齐 org.apache.rocketmq.namesrv.routeinfo.RouteInfoManager
// ---------------------------------------------------------------------------

pub struct RouteInfoManager {
    /// Java: topicQueueTable: topic → {brokerName → QueueData}
    topic_queue_table: Mutex<HashMap<String, HashMap<String, QueueData>>>,
    /// Java: brokerAddrTable: brokerName → BrokerData
    broker_addr_table: Mutex<HashMap<String, BrokerData>>,
    /// Java: brokerLiveTable: brokerAddr → BrokerLiveInfo
    broker_live_table: Mutex<HashMap<String, BrokerLiveInfo>>,
    /// Java: 路由数据版本号（变更时递增，broker 心跳对齐用）
    data_version: AtomicI64,
    /// Java: brokerHousekeepingInterval（默认 120s）—— 超时摘除 broker
    broker_live_timeout_millis: i64,
}

impl RouteInfoManager {
    pub fn new() -> Self {
        Self {
            topic_queue_table: Mutex::new(HashMap::new()),
            broker_addr_table: Mutex::new(HashMap::new()),
            broker_live_table: Mutex::new(HashMap::new()),
            data_version: AtomicI64::new(0),
            broker_live_timeout_millis: 120_000,
        }
    }

    fn now_millis() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }

    /// Java: registerBroker(topicMessageQueueVersion, brokerDatas) —— 简化为单 broker 注册
    ///
    /// REGISTER_BROKER 请求携带:cluster、brokerName、brokerAddr、queueData 列表。
    pub fn register_broker(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_addr: &str,
        queues: Vec<(String, i32, i32)>, // (topic, read_nums, write_nums)
    ) -> i64 {
        // 1. brokerAddrTable 注册
        {
            let mut table = self.broker_addr_table.lock().unwrap();
            let entry = table
                .entry(broker_name.to_string())
                .or_insert_with(|| BrokerData {
                    cluster: cluster.to_string(),
                    broker_name: broker_name.to_string(),
                    broker_addrs: HashMap::new(),
                });
            entry
                .broker_addrs
                .insert(0, broker_addr.to_string()); // 0 = MASTER（Java: MIX_MASTER_ID）
        }
        // 2. topicQueueTable 逐 topic 合并 QueueData
        {
            let mut table = self.topic_queue_table.lock().unwrap();
            for (topic, read_nums, write_nums) in queues {
                let per_broker = table
                    .entry(topic)
                    .or_default()
                    .entry(broker_name.to_string())
                    .or_insert_with(|| QueueData {
                        queue_id: 0,
                        broker_name: broker_name.to_string(),
                        read_queue_nums: read_nums,
                        write_queue_nums: write_nums,
                        perm: 6,
                        topic_sys_flag: 0,
                    });
                per_broker.read_queue_nums = read_nums;
                per_broker.write_queue_nums = write_nums;
            }
        }
        // 3. 活跃表（心跳时间戳）
        {
            let mut live = self.broker_live_table.lock().unwrap();
            live.insert(
                broker_addr.to_string(),
                BrokerLiveInfo {
                    last_update_timestamp: Self::now_millis(),
                    data_version: self.data_version.load(Ordering::SeqCst),
                },
            );
        }
        self.data_version.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Java: getAllTopicRouteData / pickupTopicRouteData(topic)
    pub fn get_route_info(&self, topic: &str) -> Option<TopicRouteData> {
        let queue_table = self.topic_queue_table.lock().unwrap();
        let per_broker = queue_table.get(topic)?;
        let addr_table = self.broker_addr_table.lock().unwrap();

        let mut queue_datas: Vec<QueueData> = per_broker.values().cloned().collect();
        queue_datas.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));

        let mut broker_datas = Vec::new();
        for q in &queue_datas {
            if let Some(b) = addr_table.get(&q.broker_name) {
                broker_datas.push(b.clone());
            }
        }
        Some(TopicRouteData {
            queue_datas,
            broker_datas,
        })
    }

    /// Java: scanNotActiveBroker —— 定时任务摘除超时 broker
    pub fn scan_not_active_broker(&self) {
        let now = Self::now_millis();
        let mut expired = Vec::new();
        {
            let live = self.broker_live_table.lock().unwrap();
            for (addr, info) in live.iter() {
                if now - info.last_update_timestamp > self.broker_live_timeout_millis {
                    expired.push(addr.clone());
                }
            }
        }
        if expired.is_empty() {
            return;
        }
        for addr in &expired {
            self.unregister_broker_by_addr(addr);
        }
    }

    /// Java: unregisterBroker(brokerName)
    fn unregister_broker_by_addr(&self, broker_addr: &str) {
        // 1. 摘除 live 表
        self.broker_live_table
            .lock()
            .unwrap()
            .remove(broker_addr);
        // 2. 找到 brokerName → 清空 brokerAddrs 中的该地址
        let mut names_to_remove = Vec::new();
        {
            let mut addr_table = self.broker_addr_table.lock().unwrap();
            for (name, data) in addr_table.iter_mut() {
                data.broker_addrs.retain(|_id, a| a != broker_addr);
                if data.broker_addrs.is_empty() {
                    names_to_remove.push(name.clone());
                }
            }
            for name in &names_to_remove {
                addr_table.remove(name);
            }
        }
        // 3. 摘除该 broker 的全部 QueueData（Java: 遍历 topicQueueTable 移除 broker 的条目）
        {
            let mut queue_table = self.topic_queue_table.lock().unwrap();
            for per_broker in queue_table.values_mut() {
                per_broker.retain(|_, q| !names_to_remove.contains(&q.broker_name));
            }
            // broker 全下线的 topic → 条目为空，一并删除（Java: topic 队列表无空条目）
            let empty_topics: Vec<String> = queue_table
                .iter()
                .filter(|(_, v)| v.is_empty())
                .map(|(k, _)| k.clone())
                .collect();
            for t in empty_topics {
                queue_table.remove(&t);
            }
        }
        self.data_version.fetch_add(1, Ordering::SeqCst);
    }

    /// Java: deleteTopic(topic) —— Namesrv 管理接口 DELETE_TOPIC
    pub fn delete_topic(&self, topic: &str) -> bool {
        self.data_version.fetch_add(1, Ordering::SeqCst);
        self.topic_queue_table
            .lock()
            .unwrap()
            .remove(topic)
            .is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_queues() -> Vec<(String, i32, i32)> {
        vec![
            ("TopicTest".to_string(), 4, 4),
            ("OrderTopic".to_string(), 2, 2),
        ]
    }

    #[test]
    fn register_then_query_route() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        let route = mgr.get_route_info("TopicTest").expect("路由必须存在");
        assert_eq!(route.queue_datas.len(), 1);
        assert_eq!(route.queue_datas[0].read_queue_nums, 4);
        assert_eq!(route.broker_datas[0].broker_name, "broker-a");
        assert_eq!(route.broker_datas[0].broker_addrs.get(&0).unwrap(), "127.0.0.1:10911");
        let route2 = mgr.get_route_info("OrderTopic").expect("第二个 topic 也必须有路由");
        assert_eq!(route2.queue_datas[0].write_queue_nums, 2);
    }

    #[test]
    fn unregister_removes_route() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        mgr.scan_not_active_broker(); // 心跳新鲜，不应摘除
        assert!(mgr.get_route_info("TopicTest").is_some());
        // 直接摘除（模拟超时路径）
        mgr.unregister_broker_by_addr("127.0.0.1:10911");
        assert!(mgr.get_route_info("TopicTest").is_none());
        assert!(mgr.get_route_info("OrderTopic").is_none());
    }

    #[test]
    fn unknown_topic_returns_none() {
        let mgr = RouteInfoManager::new();
        assert!(mgr.get_route_info("NoSuchTopic").is_none());
    }

    #[test]
    fn delete_topic() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        assert!(mgr.delete_topic("TopicTest"));
        assert!(!mgr.delete_topic("TopicTest"), "二次删除返回 false");
        assert!(mgr.get_route_info("TopicTest").is_none());
        assert!(mgr.get_route_info("OrderTopic").is_some(), "其他 topic 不受影响");
    }

    #[test]
    fn re_register_updates_queue_nums() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        mgr.register_broker(
            "DefaultCluster",
            "broker-a",
            "127.0.0.1:10911",
            vec![("TopicTest".to_string(), 8, 8)],
        );
        let route = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(route.queue_datas.len(), 1, "同 broker 重注册不产生重复");
        assert_eq!(route.queue_datas[0].read_queue_nums, 8, "队列数更新为新值");
    }
}
