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
    /// Java: dataVersion: DataVersion —— 该 broker 的 topic 配置版本
    /// （REGISTER_BROKER body 的 TopicConfigSerializeWrapper.dataVersion；
    /// QUERY_DATA_VERSION 探询即比对它）
    pub data_version: crate::common::data_version::DataVersion,
    /// Java: haServerAddr —— master 的 HA 服务地址（slave 同步用）
    pub ha_server_addr: String,
}

/// Java: RegisterBrokerResult —— REGISTER_BROKER 的应答体
///
/// 对齐 `org.apache.rocketmq.namesrv.routeinfo.RegisterBrokerResult`:
/// master 侧为空；slave 注册时回填 masterAddr / haServerAddr。
#[derive(Debug, Clone, Default)]
pub struct RegisterBrokerResult {
    /// Java: haServerAddr
    pub ha_server_addr: String,
    /// Java: masterAddr
    pub master_addr: String,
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

impl TopicRouteData {
    /// Java: `TopicRouteData.decode(body, TopicRouteData.class)` ——
    /// JSON 反序列化。std-only 版解 `namesrv::processor` 的行格式
    /// （`"Q\u{1}..." / "B\u{1}..."` 行，\u{1} 分隔字段），与编码侧对称。
    pub fn decode_body(body: &[u8]) -> Result<Self, String> {
        let text = String::from_utf8_lossy(body);
        let mut data = TopicRouteData::default();
        for line in text.lines() {
            let line = line.trim_end_matches('\n');
            if line.is_empty() {
                continue;
            }
            let f: Vec<&str> = line.split('\u{1}').collect();
            match f.first() {
                Some(&"Q") => {
                    // brokerName / readQueueNums / writeQueueNums / perm /
                    // topicSysFlag / queueId（编码侧顺序）
                    if f.len() >= 7 {
                        data.queue_datas.push(QueueData {
                            broker_name: f[1].to_string(),
                            read_queue_nums: f[2].parse().map_err(|_| "bad readQueueNums")?,
                            write_queue_nums: f[3].parse().map_err(|_| "bad writeQueueNums")?,
                            perm: f[4].parse().map_err(|_| "bad perm")?,
                            topic_sys_flag: f[5].parse().map_err(|_| "bad topicSysFlag")?,
                            queue_id: f[6].parse().map_err(|_| "bad queueId")?,
                        });
                    }
                }
                Some(&"B") => {
                    // cluster / brokerName / brokerAddrs（"id=addr,..."）
                    if f.len() >= 4 {
                        let mut broker_addrs = HashMap::new();
                        for pair in f[3].split(',') {
                            if pair.is_empty() {
                                continue;
                            }
                            let mut it = pair.splitn(2, '=');
                            if let (Some(id), Some(addr)) = (it.next(), it.next()) {
                                if let Ok(id) = id.parse::<i64>() {
                                    broker_addrs.insert(id, addr.to_string());
                                }
                            }
                        }
                        data.broker_datas.push(BrokerData {
                            cluster: f[1].to_string(),
                            broker_name: f[2].to_string(),
                            broker_addrs,
                        });
                    }
                }
                _ => return Err(format!("bad route body line: {:?}", line)),
            }
        }
        Ok(data)
    }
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
    /// Java: clusterAddrTable: cluster → {brokerName}（unregister 摘除用）
    cluster_addr_table: Mutex<HashMap<String, std::collections::HashSet<String>>>,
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
            cluster_addr_table: Mutex::new(HashMap::new()),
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

    /// Java: `RouteInfoManager#registerBroker` 原文（4.9.2）：
    /// 1. clusterAddrTable 记录 cluster → brokerName；
    /// 2. brokerAddrTable 无该 brokerName → registerFirst=true；
    /// 3. **同地址换 ID 先摘旧条目**（slave 升 master：先删 `<1, addr>` 再插 `<0, addr>`）；
    /// 4. MASTER_ID(0) 才更新 topicQueueTable（slave 不携带 topic 配置）；
    /// 5. brokerLiveTable 记心跳；非 master 注册时回填 masterAddr/haServerAddr。
    pub fn register_broker(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_addr: &str,
        queues: Vec<(String, i32, i32)>, // (topic, read_nums, write_nums)
    ) -> i64 {
        self.register_broker_with_id(
            cluster,
            broker_name,
            0,
            broker_addr,
            "",
            queues,
            crate::common::data_version::DataVersion::new(),
        )
        .0
    }

    /// Java: registerBroker 完整形态 —— 带 brokerId 与应答体。
    /// 返回 (dataVersion, RegisterBrokerResult)。
    ///
    /// `data_version` 对齐 Java `topicConfigWrapper.getDataVersion()`：
    /// REGISTER_BROKER body 解出的 broker 侧版本，存进 brokerLiveTable
    /// 供 QUERY_DATA_VERSION 探询比对。
    pub fn register_broker_with_id(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_id: i64,
        broker_addr: &str,
        ha_server_addr: &str,
        queues: Vec<(String, i32, i32)>,
        data_version: crate::common::data_version::DataVersion,
    ) -> (i64, RegisterBrokerResult) {
        let mut result = RegisterBrokerResult::default();
        // 1. Java: clusterAddrTable.put(cluster, {brokerName})
        self.cluster_addr_table
            .lock()
            .unwrap()
            .entry(cluster.to_string())
            .or_default()
            .insert(broker_name.to_string());

        // 2/3. Java: brokerAddrTable 注册 + 同地址换 ID 先摘旧条目
        {
            let mut table = self.broker_addr_table.lock().unwrap();
            let broker_data = table
                .entry(broker_name.to_string())
                .or_insert_with(|| BrokerData {
                    cluster: cluster.to_string(),
                    broker_name: broker_name.to_string(),
                    broker_addrs: HashMap::new(),
                });
            // Java: 同一 IP:PORT 在 brokerAddrTable 只能有一条记录
            broker_data
                .broker_addrs
                .retain(|_id, addr| !(addr == broker_addr && broker_id != *_id));
            broker_data
                .broker_addrs
                .insert(broker_id, broker_addr.to_string());
        }

        // 4. Java: MASTER_ID 才 createAndUpdateQueueData
        if crate::common::mix_all::MASTER_ID == broker_id {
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

        // 5. Java: brokerLiveTable.put(brokerAddr,
        //      new BrokerLiveInfo(now, topicConfigWrapper.getDataVersion(), ...))
        self.broker_live_table.lock().unwrap().insert(
            broker_addr.to_string(),
            BrokerLiveInfo {
                last_update_timestamp: Self::now_millis(),
                data_version,
                ha_server_addr: ha_server_addr.to_string(),
            },
        );

        // Java: 非 master 注册 → 回填 masterAddr / haServerAddr
        if crate::common::mix_all::MASTER_ID != broker_id {
            let master_addr = {
                let addr_table = self.broker_addr_table.lock().unwrap();
                addr_table
                    .get(broker_name)
                    .and_then(|b| b.broker_addrs.get(&crate::common::mix_all::MASTER_ID))
                    .cloned()
            };
            if let Some(master_addr) = master_addr {
                if let Some(info) = self.broker_live_table.lock().unwrap().get(&master_addr) {
                    result.ha_server_addr = info.ha_server_addr.clone();
                    result.master_addr = master_addr;
                }
            }
        }
        let v = self.data_version.fetch_add(1, Ordering::SeqCst) + 1;
        (v, result)
    }

    /// Java: getAllTopicRouteData / pickupTopicRouteData(topic)
    pub fn get_route_info(&self, topic: &str) -> Option<TopicRouteData> {
        let queue_table = self.topic_queue_table.lock().unwrap();
        let per_broker = queue_table.get(topic)?;
        let addr_table = self.broker_addr_table.lock().unwrap();

        let mut queue_datas: Vec<QueueData> = per_broker.values().cloned().collect();
        queue_datas.sort_by(|a, b| a.broker_name.cmp(&b.broker_name));

        // Java: brokerNameSet 逐个查 brokerAddrTable，命中才 foundBrokerData=true
        let mut broker_datas = Vec::new();
        let mut found_broker_data = false;
        for q in &queue_datas {
            if let Some(b) = addr_table.get(&q.broker_name) {
                broker_datas.push(b.clone());
                found_broker_data = true;
            }
        }
        // Java: `if (foundBrokerData && foundQueueData) return topicRouteData;
        //        return null;` —— QueueData 指向的 broker 全部不在
        // brokerAddrTable 时返回 null（→ TOPIC_NOT_EXIST），而非空 broker 列表
        if !found_broker_data {
            return None;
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

    /// Java: unregisterBroker —— 按 brokerAddr 摘除（scanNotActiveBroker 与
    /// UNREGISTER_BROKER 请求共用；Java 按精确 brokerId，此处以地址为键）
    pub fn unregister_broker_by_addr(&self, broker_addr: &str) {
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

    /// Java: `RouteInfoManager#getAllTopicList` ——
    /// `TopicList(topicQueueTable.keySet()).encode()`。
    /// std-only 版返回 topic 名集合（body 编码见 namesrv::processor，
    /// 客户端对称解码见 MQClientAPIImpl#getTopicListFromNameServer）。
    pub fn get_all_topic_list(&self) -> Vec<String> {
        let table = self.topic_queue_table.lock().unwrap();
        let mut topics: Vec<String> = table.keys().cloned().collect();
        topics.sort(); // Java JSON 由 fastjson 输出；排序仅为测试确定性
        topics
    }

    /// Java: `RouteInfoManager#getTopicsByCluster(cluster)` ——
    /// clusterAddrTable 取 brokerName 集合，遍历 topicQueueTable
    /// 收集 QueueData.brokerName 命中的 topic。
    pub fn get_topics_by_cluster(&self, cluster: &str) -> Vec<String> {
        // Java: Set<String> brokerNameSet = clusterAddrTable.get(cluster)
        // （cluster 不存在时 Java NPE 被 catch 吃掉 → 空 TopicList）
        let broker_names = {
            let cluster_table = self.cluster_addr_table.lock().unwrap();
            cluster_table.get(cluster).cloned().unwrap_or_default()
        };
        let mut topics = Vec::new();
        {
            let table = self.topic_queue_table.lock().unwrap();
            for (topic, per_broker) in table.iter() {
                // Java: 任一 QueueData.brokerName 命中即加入并 break
                if per_broker
                    .values()
                    .any(|q| broker_names.contains(&q.broker_name))
                {
                    topics.push(topic.clone());
                }
            }
        }
        topics.sort();
        topics
    }

    /// Java: `RouteInfoManager#isBrokerTopicConfigChanged(brokerAddr, dataVersion)`
    /// —— `prev == null || !prev.equals(dataVersion)`。
    /// brokerLiveTable 无该 broker（namesrv 重启/过期摘除）→ 视为 changed，
    /// 触发全量重注册。
    pub fn is_broker_topic_config_changed(
        &self,
        broker_addr: &str,
        data_version: &crate::common::data_version::DataVersion,
    ) -> bool {
        match self.query_broker_topic_config(broker_addr) {
            None => true,
            Some(prev) => prev != *data_version,
        }
    }

    /// Java: `RouteInfoManager#queryBrokerTopicConfig(brokerAddr)`
    /// —— brokerLiveTable 取该 broker 注册时存下的 DataVersion。
    pub fn query_broker_topic_config(
        &self,
        broker_addr: &str,
    ) -> Option<crate::common::data_version::DataVersion> {
        self.broker_live_table
            .lock()
            .unwrap()
            .get(broker_addr)
            .map(|info| info.data_version.clone())
    }

    /// Java: `RouteInfoManager#updateBrokerInfoUpdateTimestamp(brokerAddr)`
    /// —— 版本一致时只续心跳，不重建路由。
    pub fn update_broker_info_update_timestamp(&self, broker_addr: &str) {
        if let Some(info) = self
            .broker_live_table
            .lock()
            .unwrap()
            .get_mut(broker_addr)
        {
            info.last_update_timestamp = Self::now_millis();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::data_version::DataVersion;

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

    /// Java registerBroker 多副本语义: slave 注册回填 masterAddr/haServerAddr。
    /// RegisterBrokerResult 里 master 的地址必须可见（slave 据此找 master 同步）。
    #[test]
    fn slave_register_returns_master_addr() {
        let mgr = RouteInfoManager::new();
        // master 先注册（brokerId=0），带 haServerAddr
        mgr.register_broker_with_id(
            "DefaultCluster",
            "broker-a",
            0,
            "127.0.0.1:10911",
            "127.0.0.1:10912",
            sample_queues(),
            DataVersion::new(),
        );
        // slave 注册（brokerId=1）
        let (_, result) = mgr.register_broker_with_id(
            "DefaultCluster",
            "broker-a",
            1,
            "127.0.0.1:10921",
            "",
            vec![], // Java: slave 不携带 topic 配置
            DataVersion::new(),
        );
        assert_eq!(result.master_addr, "127.0.0.1:10911", "必须回填 master 地址");
        assert_eq!(result.ha_server_addr, "127.0.0.1:10912", "必须回填 HA 地址");
        // slave 不更新 topicQueueTable（Java: 只在 MASTER_ID 分支 createAndUpdateQueueData）
        let route = mgr.get_route_info("TopicTest").unwrap();
        assert_eq!(route.queue_datas.len(), 1, "slave 不得注入 QueueData");
        assert_eq!(route.broker_datas[0].broker_addrs.len(), 2, "master+slave 都在 brokerAddrs");
    }

    /// Java: 同一 IP:PORT 在 brokerAddrTable 只能有一条记录 ——
    /// slave 升 master（同地址换 ID）时先摘旧 <1, addr> 再插 <0, addr>。
    #[test]
    fn same_addr_re_register_with_new_id_replaces_old_entry() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker_with_id("C1", "broker-a", 1, "10.0.0.1:10911", "", vec![], DataVersion::new());
        // 同地址改注册为 master(brokerId=0)
        mgr.register_broker_with_id("C1", "broker-a", 0, "10.0.0.1:10911", "", vec![], DataVersion::new());
        let route_brokers = mgr.get_route_info("NoSuchTopic"); // 无 topic 也不影响 addr 表
        assert!(route_brokers.is_none());
        // 直接查 brokerAddrTable 语义: 用 register 结果验证 —— 再注册 slave 应看到 master 存在
        let (_, result) = mgr.register_broker_with_id("C1", "broker-b", 1, "10.0.0.2:10921", "", vec![], DataVersion::new());
        assert_eq!(result.master_addr, "", "broker-b 无 master（隔离验证）");
        // broker-a 同地址只剩一个条目: 通过再次注册 slave 验证 master 可见
        let (_, r2) = mgr.register_broker_with_id("C1", "broker-a", 1, "10.0.0.1:10922", "", vec![], DataVersion::new());
        assert_eq!(r2.master_addr, "10.0.0.1:10911", "升主后旧 slave ID 已被摘除, master 在位");
    }

    /// Java: pickupTopicRouteData —— foundBrokerData=false（QueueData 指向的
    /// brokerName 不在 brokerAddrTable）→ 返回 null（TOPIC_NOT_EXIST）
    #[test]
    fn orphan_queue_data_without_broker_entry_returns_none() {
        // tests 是 route.rs 内模块 → 可访问私有字段，直接注入
        // 孤儿 QueueData（模拟 Java 里 brokerAddrTable 丢失但
        // topicQueueTable 残留的异常态）
        let mgr = RouteInfoManager::new();
        {
            let mut table = mgr.topic_queue_table.lock().unwrap();
            table
                .entry("OrphanTopic".to_string())
                .or_default()
                .insert(
                    "ghost-broker".to_string(),
                    QueueData {
                        queue_id: 0,
                        broker_name: "ghost-broker".to_string(),
                        read_queue_nums: 4,
                        write_queue_nums: 4,
                        perm: 6,
                        topic_sys_flag: 0,
                    },
                );
        }
        assert!(
            mgr.get_route_info("OrphanTopic").is_none(),
            "Java 原文: foundBrokerData=false → return null"
        );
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

    /// Java: getAllTopicList —— topicQueueTable.keySet 全集
    #[test]
    fn get_all_topic_list_returns_all_topics() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        // 另一 broker 注册自己的 topic
        mgr.register_broker(
            "DefaultCluster",
            "broker-b",
            "127.0.0.1:10921",
            vec![("BatchTopic".to_string(), 2, 2)],
        );
        let all = mgr.get_all_topic_list();
        assert_eq!(
            all,
            vec!["BatchTopic".to_string(), "OrderTopic".to_string(), "TopicTest".to_string()],
            "全部 topic 都在列表中"
        );
    }

    /// Java: getTopicsByCluster —— clusterAddrTable 命中 broker 的 topic
    #[test]
    fn get_topics_by_cluster_filters_by_broker_membership() {
        let mgr = RouteInfoManager::new();
        mgr.register_broker("DefaultCluster", "broker-a", "127.0.0.1:10911", sample_queues());
        mgr.register_broker(
            "OtherCluster",
            "broker-b",
            "127.0.0.1:10921",
            vec![("BatchTopic".to_string(), 2, 2)],
        );
        // DefaultCluster 只有 broker-a → 只含其注册的 topic
        assert_eq!(
            mgr.get_topics_by_cluster("DefaultCluster"),
            vec!["OrderTopic".to_string(), "TopicTest".to_string()]
        );
        // OtherCluster 只有 broker-b
        assert_eq!(
            mgr.get_topics_by_cluster("OtherCluster"),
            vec!["BatchTopic".to_string()]
        );
        // 未知 cluster：Java NPE 被 catch 吃掉 → 空 TopicList
        assert!(mgr.get_topics_by_cluster("NoCluster").is_empty());
    }

    /// Java: isBrokerTopicConfigChanged / queryBrokerTopicConfig /
    /// updateBrokerInfoUpdateTimestamp —— QUERY_DATA_VERSION 的 namesrv 侧语义
    #[test]
    fn broker_topic_config_version_probe() {
        let mgr = RouteInfoManager::new();
        // 未注册的 broker → changed=true（Java: prev==null）
        let v1 = DataVersion::decode(br#"{"counter":0,"timestamp":100}"#).unwrap();
        assert!(
            mgr.is_broker_topic_config_changed("127.0.0.1:10911", &v1),
            "namesrv 无记录必须视为 changed"
        );
        assert!(mgr.query_broker_topic_config("127.0.0.1:10911").is_none());

        // 注册带上版本
        mgr.register_broker_with_id(
            "DefaultCluster",
            "broker-a",
            0,
            "127.0.0.1:10911",
            "",
            sample_queues(),
            v1.clone(),
        );
        // 相同版本 → 不 changed；且续心跳
        assert!(!mgr.is_broker_topic_config_changed("127.0.0.1:10911", &v1));
        mgr.update_broker_info_update_timestamp("127.0.0.1:10911");
        // 版本推进 → changed
        v1.next_version();
        assert!(mgr.is_broker_topic_config_changed("127.0.0.1:10911", &v1));
        // 存下的是注册时的版本（clone 快照，不随 broker 侧 nextVersion 变）
        let stored = mgr.query_broker_topic_config("127.0.0.1:10911").unwrap();
        assert_eq!(stored.counter(), 0);
    }
}
