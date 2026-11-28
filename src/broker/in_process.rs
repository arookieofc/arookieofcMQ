//! InProcessBroker —— 承担 Java 版 `SendMessageProcessor` / `PullMessageProcessor`
//! 的转接职责（进程内过渡形态，待 remoting 层落地后替换为网络处理器）。
//!
//! 调用链对齐：
//! ```text
//! Java:   Producer → RemotingClient → BrokerController.processor → DefaultMessageStore
//! 本项目: Producer → InProcessBroker.put_message        → DefaultMessageStore
//!         Consumer → InProcessBroker.get_message        → DefaultMessageStore
//! ```

use crate::broker::slave_sync::SlaveSynchronize;
use crate::client::consumer::{PullResult, PullStatus};
use crate::client::producer::{SendResult, SendStatus};
use crate::common::message::{
    Message, MessageExt, MessageExtBrokerInner, message_const, message_sys_flag,
};
use crate::store::commit_log::{BrokerRole, MessageStoreConfig};
use crate::store::default_message_store::{
    DefaultMessageStore, GetMessageStatus,
};

pub struct InProcessBroker {
    /// Java: brokerController.getMessageStore()
    pub message_store: DefaultMessageStore,
    /// Java: brokerConfig 的 writeQueueNums（默认 8，demo 场景调小）
    write_queue_num: usize,
    /// Java: `brokerConfig.brokerId`（`MixAll.MASTER_ID = 0`；`changeToSlave`
    /// 映 `brokerId == 0 ? 1 : brokerId`，BrokerController.java:1164 行，
    /// `changeToMaster` 末置 0，1218 行）。
    broker_id: i64,
    /// Java: `BrokerController#slaveSynchronize`（`changeToSlave` 1182 行 /
    /// `changeToMaster` 1201 行经 `handleSlaveSynchronize` 驱动）。
    slave_synchronize: SlaveSynchronize,
}

impl InProcessBroker {
    /// Java: BrokerController#initialize → new DefaultMessageStore(config)
    ///
    /// 从机同步自守（`SlaveSynchronize` 的 master==brokerAddr 守卫，
    /// SlaveSynchronize.java:57 / 81 / 97 / 121 行）所需本机地址：Java 取
    /// `brokerController.getBrokerAddr()`（remoting 监听地址）；store 层无
    /// broker 监听端口，取本层可得的 `ha_listen_port` 拼回环地址 stand-in
    /// （`""` 空串会使自守恒不触发，此处显式装配）。
    pub fn new(config: MessageStoreConfig, write_queue_num: usize) -> Self {
        let root = config.store_path_root_dir.clone();
        let local_addr = format!("127.0.0.1:{}", config.ha_listen_port);
        let mut store = DefaultMessageStore::new(config);
        store.load().expect("message store 加载失败");
        Self {
            message_store: store,
            write_queue_num,
            broker_id: 0,
            slave_synchronize: SlaveSynchronize::new(&local_addr, root),
        }
    }

    pub fn read_queue_num(&self) -> usize {
        self.write_queue_num
    }

    /// Java: `BrokerController#changeToSlave(int)`（BrokerController.java:1160-1190 行）——
    /// brokerId 映 `0 ? 1`（1164）+ store 角色置 SLAVE（1165）+
    /// schedule 门控切 SLAVE（1169）+ 从机同步装配（1182）。
    ///
    /// DEFERRED（remoting 未落地）：`shutdownProcessorByHa`（1176，
    /// 注销事务/定时处理器）、`registerBrokerAll`（1185，namesrv 注册）与
    /// `handleSlaveSynchronize` 的定时调度（1140-1150，3s 初延 / 10s 周期）
    /// 均无远端对端；此处仅执行定时调度的取消侧
    /// （`setMasterAddr(null)`，1139 行），同步本体经
    /// [`SlaveSynchronize::sync_all`] 由调用方按需触发。
    pub fn change_to_slave(&mut self, broker_id: i64) {
        self.broker_id = if broker_id == 0 { 1 } else { broker_id };
        self.message_store.config.broker_role = BrokerRole::Slave;
        self.message_store
            .handle_schedule_message_service(BrokerRole::Slave);
        self.slave_synchronize.set_master_addr(None);
    }

    /// Java: `BrokerController#changeToMaster(BrokerRole)`（1194-1227 行）——
    /// SLAVE 角色直接返回（1195-1197）；否则从机同步装配（1201）+
    /// schedule 门控切回（1205）+ brokerId 置 0（1218）+ store 角色回写（1219）。
    ///
    /// DEFERRED：`startProcessorByHa`（1212）与 `registerBrokerAll`（1222）
    /// 同 `change_to_slave` 注记（无 remoting 对端）。
    pub fn change_to_master(&mut self, role: BrokerRole) {
        if role == BrokerRole::Slave {
            return;
        }
        self.slave_synchronize.set_master_addr(None);
        self.message_store.handle_schedule_message_service(role);
        self.broker_id = 0;
        self.message_store.config.broker_role = role;
    }

    /// Java: `brokerConfig.getBrokerId` 读数侧（1161 / 1189 行日志口径）。
    pub fn broker_id(&self) -> i64 {
        self.broker_id
    }

    /// Java: `BrokerController#getSlaveSynchronize` 读数侧（同步触发装配点）。
    pub fn slave_synchronize(&self) -> &SlaveSynchronize {
        &self.slave_synchronize
    }

    /// Java: SendMessageProcessor#sendMessage —— 处理 SEND_MESSAGE 请求
    ///
    /// 分发说明：Java 由 `ReputMessageService` 线程异步把 CommitLog 新条目
    /// 分发到 ConsumeQueue；std-only 无后台线程，此处 PUT 成功后同步调
    /// `dispatch_commit_log`（与 `deliver_delayed_for_level` 返回后统一分发
    /// 同一 stand-in 语义），否则同进程 `get_message` 永远看不到新消息。
    pub fn put_message(&self, msg: &mut Message, queue_id: i32) -> Result<SendResult, String> {
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(&msg.topic, msg.body.clone(), host);
        ext.queue_id = queue_id;
        ext.message.properties = msg.properties.clone();
        ext.message.flag = msg.flag;
        // Java: DefaultMQProducerImpl#sendKernelImpl :759-762（tag 42df791）——
        // TRAN_MSG=true 时挂 TRANSACTION_PREPARED_TYPE 位（sysFlag 随请求头进
        // broker；processor 侧按属性路由 prepare，CommitLog 侧按位识别半消息）。
        // 进程内直调无请求头，此处按 Java 原样挂位，保证事务半消息经
        // CommitLog prologue（PREPARED 位 + 属性双触发）落 half topic。
        if msg
            .properties
            .get(message_const::PROPERTY_TRANSACTION_PREPARED)
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
        {
            ext.sys_flag |= message_sys_flag::TRANSACTION_PREPARED_TYPE;
        }
        let mut inner = MessageExtBrokerInner::from_ext(ext);

        let result = self.message_store.put_message(&mut inner);
        let status = result.status.clone();
        // PUT_OK 才分发（Java: Reput 按 maxOffset 增量扫描，失败条目无有效
        // 长度可扫；此处显式守卫等价）。
        if status == crate::store::commit_log::PutMessageStatus::Ok {
            self.message_store.dispatch_commit_log();
        }
        match status {
            crate::store::commit_log::PutMessageStatus::Ok => Ok(SendResult {
                send_status: SendStatus::SendOk,
                msg_id: inner
                    .message_ext
                    .message
                    .properties
                    .get(crate::common::message::message_const::PROPERTY_UNIQ_KEY)
                    .cloned()
                    .unwrap_or_default(),
                message_queue_topic: msg.topic.clone(),
                // 远端形态由 `decode_send_response` 按请求上下文填；进程内形态
                // 由 producer 侧 `kernel_send_once` 按实际选中队列回填（此处占位）。
                message_queue_broker_name: String::new(),
                message_queue_id: queue_id,
                queue_offset: inner.message_ext.queue_offset,
                queue_commit_log_offset: result.wrote_offset,
                // 对齐 `processSendResponse:693-705`（region 回落 `DefaultRegion`；
                // 仅 `TRACE_SWITCH == "false"` 时 traceOn=false）——进程内形态
                // 直接读消息属性（远端形态读应答 ext，见 `decode_send_response`）。
                // 偏差：`offset_msg_id`（Java 为 broker 侧 `brokerAddr+offset`
                // 编码）进程内无此编码，留空（`TraceDataEncoder` 13 档兼容分支可读）。
                region_id: Some(
                    msg.properties
                        .get(crate::common::message::message_const::PROPERTY_MSG_REGION)
                        .filter(|s| !s.is_empty())
                        .cloned()
                        .unwrap_or_else(|| {
                            crate::common::mix_all::DEFAULT_TRACE_REGION_ID.to_string()
                        }),
                ),
                trace_on: msg
                    .properties
                    .get(crate::common::message::message_const::PROPERTY_TRACE_SWITCH)
                    .map(|s| s != "false")
                    .unwrap_or(true),
                offset_msg_id: String::new(),
            }),
            crate::store::commit_log::PutMessageStatus::MessageSizeExceeded => {
                Err("MESSAGE_SIZE_EXCEEDED".to_string())
            }
            crate::store::commit_log::PutMessageStatus::MessageIllegal => {
                Err("MESSAGE_ILLEGAL".to_string())
            }
            crate::store::commit_log::PutMessageStatus::PropertiesSizeExceeded => {
                Err("PROPERTIES_SIZE_EXCEEDED".to_string())
            }
            crate::store::commit_log::PutMessageStatus::EndOfFile => Err("END_OF_FILE".to_string()),
            crate::store::commit_log::PutMessageStatus::UnknownError => Err("UNKNOWN".to_string()),
            // Java PutMessageStatus 新增回码（A6a 落地；单机恒不返回，走 Err 透传码名）
            crate::store::commit_log::PutMessageStatus::FlushDiskTimeout => {
                Err("FLUSH_DISK_TIMEOUT".to_string())
            }
            crate::store::commit_log::PutMessageStatus::FlushSlaveTimeout => {
                Err("FLUSH_SLAVE_TIMEOUT".to_string())
            }
            crate::store::commit_log::PutMessageStatus::SlaveNotAvailable => {
                Err("SLAVE_NOT_AVAILABLE".to_string())
            }
            crate::store::commit_log::PutMessageStatus::ServiceNotAvailable => {
                Err("SERVICE_NOT_AVAILABLE".to_string())
            }
            crate::store::commit_log::PutMessageStatus::CreateMappedFileFailed => {
                Err("CREATE_MAPEDFILE_FAILED".to_string())
            }
            crate::store::commit_log::PutMessageStatus::OsPageCacheBusy => {
                Err("OS_PAGE_CACHE_BUSY".to_string())
            }
        }
    }

    /// Java: PullMessageProcessor#processRequest —— 处理 PULL_MESSAGE 请求
    pub fn get_message(&self, topic: &str, queue_id: i32, offset: i64, max_nums: i32) -> PullResult {
        self.get_message_filtered("", topic, queue_id, offset, max_nums, None)
    }

    /// Java: PullMessageProcessor#processRequest + ExpressionMessageFilter —— 带订阅过滤的拉取
    /// （`MessageFilter` 即 store 形态；`None` = 无过滤，等价 `get_message`）。
    ///
    /// Wave B7 pull 面经此入口透传 TAG/SQL92 selector（SQL92 占位全过，见
    /// `MessageFilter::calc_bitmap_list_match` 偏差注释）。
    pub fn get_message_filtered(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max_nums: i32,
        filter: Option<&crate::store::default_message_store::MessageFilter>,
    ) -> PullResult {
        let result = self.message_store.get_message_with_filter(
            group,
            topic,
            queue_id,
            offset,
            max_nums as u32,
            filter,
        );
        // Java: PullMessageProcessor#getMessage null（shutdown/不可读）→
        // SYSTEM_ERROR。进程内形态无错误回码通道，按"暂无新消息"返回空结果
        //（可重试语义；与 NoNewMsg 的消费侧行为一致），偏差见上注记。
        let Some(result) = result else {
            return PullResult {
                pull_status: PullStatus::NoNewMsg,
                next_begin_offset: offset,
                min_offset: 0,
                max_offset: 0,
                msg_found_list: Vec::new(),
            };
        };
        PullResult {
            // Java `PullMessageProcessor.java:279-320`：store 状态 → 回码 →
            // 客户端 `MQClientAPIImpl.java:785-793` 回码 → `PullStatus`（两段
            // 在此内联：`OFFSET_OVERFLOW_ONE`/`OFFSET_FOUND_NULL` →
            // `PULL_NOT_FOUND` → `NO_NEW_MSG`；`OFFSET_OVERFLOW_BADLY`/
            // `OFFSET_TOO_SMALL` → `PULL_OFFSET_MOVED` → `OFFSET_ILLEGAL`；
            // `NO_MESSAGE_IN_QUEUE`/`NO_MATCHED_LOGIC_QUEUE` 按
            // `requestOffset != 0` 分裂 `PULL_OFFSET_MOVED`/`PULL_NOT_FOUND`）。
            pull_status: map_get_message_status(result.status, offset),
            next_begin_offset: result.next_begin_offset,
            min_offset: 0,
            max_offset: result.max_offset,
            msg_found_list: result.msg_found_list,
        }
    }
}

/// Java: store 状态 → 回码（`PullMessageProcessor.java:279-320`）→ `PullStatus`
/// （`MQClientAPIImpl.java:781-793`）两段映射；`offset` 即 `requestOffset`
///（`NO_MESSAGE_IN_QUEUE`/`NO_MATCHED_LOGIC_QUEUE` 分裂用，`:288/299`）。
fn map_get_message_status(status: GetMessageStatus, request_offset: i64) -> PullStatus {
    match status {
        GetMessageStatus::Found => PullStatus::Found,
        GetMessageStatus::NoMatchedMessage => PullStatus::NoMatchedMsg,
        GetMessageStatus::NoMessageInQueue => {
            if request_offset != 0 {
                PullStatus::OffsetIllegal
            } else {
                PullStatus::NoNewMsg
            }
        }
        GetMessageStatus::OffsetOverflowBadly => PullStatus::OffsetIllegal,
        // Java:315-316 `OFFSET_OVERFLOW_ONE → PULL_NOT_FOUND` → `NO_NEW_MSG`
        //（offset 恰好等于 max：队列刚好拉空的边界，非位点漂移）。
        GetMessageStatus::OffsetOverflowOne => PullStatus::NoNewMsg,
        GetMessageStatus::OffsetTooSmall => PullStatus::OffsetIllegal,
        // Java:306-307 `OFFSET_FOUND_NULL → PULL_NOT_FOUND` → `NO_NEW_MSG`。
        GetMessageStatus::OffsetFoundNull => PullStatus::NoNewMsg,
        GetMessageStatus::NoMatchedLogicQueue => {
            if request_offset != 0 {
                PullStatus::OffsetIllegal
            } else {
                PullStatus::NoNewMsg
            }
        }
        // Java:283-284 `MESSAGE_WAS_REMOVING → PULL_RETRY_IMMEDIATELY` →
        // `NO_MATCHED_MSG`。
        GetMessageStatus::MessageWasRemoving => PullStatus::NoMatchedMsg,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::client_manager::{
        ConsumerOffsetManager, SubscriptionGroupManager, TopicConfigManager,
    };
    use crate::broker::slave_sync::MasterSyncClient;

    /// 抓取桩：任一抓取被调用即 panic —— 自守命中时 `sync_all` 不得触网。

    fn broker(name: &str) -> (InProcessBroker, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_inproc_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        (InProcessBroker::new(config, 4), dir)
    }

    /// store 关停 → `get_message_with_filter` 回 None（Java:
    /// `DefaultMessageStore#getMessage` 526-534 行 shutdown 回 null）→
    /// 进程内形态按"暂无新消息"返回空结果：`NoNewMsg` 且
    /// `next_begin_offset` 回传入 offset（可重试语义；远端形态同分支
    /// 回 SYSTEM_ERROR，见 `processor.rs`）。
    #[test]
    fn get_message_none_branch_returns_no_new_msg() {
        let (broker, dir) = broker("none");
        broker.message_store.shutdown();
        let r = broker.get_message("NoTopic", 0, 7, 10);
        assert_eq!(r.pull_status, PullStatus::NoNewMsg);
        assert_eq!(r.next_begin_offset, 7);
        assert!(r.msg_found_list.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 拉取状态两段映射回归（`PullMessageProcessor.java:279-320` →
    /// `MQClientAPIImpl.java:781-793`）：`OFFSET_OVERFLOW_ONE`（offset 恰等
    /// max，队列刚好拉空的边界）→ `PULL_NOT_FOUND` → `NO_NEW_MSG`。
    /// 此前误映 `OFFSET_ILLEGAL` 且 next 回落 0，令客户端在拉空边界死循环
    /// （offset 1 → Illegal → 回退 0 → Found → Illegal → …）。
    #[test]
    fn pull_status_mapping_overflow_one_is_no_new_msg() {
        let (broker, dir) = broker("pullmap");
        let mut m = Message::new("PullMapTopic", Some("TagA"), None, b"m0".to_vec());
        broker.put_message(&mut m, 0).expect("put ok");

        // offset < max：Found
        let r = broker.get_message("PullMapTopic", 0, 0, 10);
        assert_eq!(r.pull_status, PullStatus::Found);

        // offset == max（拉空边界）→ NO_NEW_MSG（非 OFFSET_ILLEGAL），
        // next 原样回传（Java nextOffsetCorrection(offset, offset)）
        let r = broker.get_message("PullMapTopic", 0, 1, 10);
        assert_eq!(r.pull_status, PullStatus::NoNewMsg);
        assert_eq!(r.next_begin_offset, 1);

        // offset > max → OFFSET_OVERFLOW_BADLY → OFFSET_ILLEGAL，
        // next 校正（min == 0 → min = 0，Java 585-590 行）
        let r = broker.get_message("PullMapTopic", 0, 2, 10);
        assert_eq!(r.pull_status, PullStatus::OffsetIllegal);
        assert_eq!(r.next_begin_offset, 0);

        // 空队列 + requestOffset == 0 → NO_MESSAGE_IN_QUEUE → NO_NEW_MSG
        //（Java :286-288 行 `requestOffset != 0` 分裂的零侧）
        let r = broker.get_message("PullMapTopic", 3, 0, 10);
        assert_eq!(r.pull_status, PullStatus::NoNewMsg);
        assert_eq!(r.next_begin_offset, 0);

        // 空队列 + requestOffset != 0 → PULL_OFFSET_MOVED → OFFSET_ILLEGAL
        //（Java :288-291 行分裂的非零侧）
        let r = broker.get_message("PullMapTopic", 3, 5, 10);
        assert_eq!(r.pull_status, PullStatus::OffsetIllegal);
        assert_eq!(r.next_begin_offset, 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 映射表全量锁定（store 状态 → `PullStatus` 直查）。`NO_MATCHED_LOGIC_QUEUE`
    /// 在本移植经 find_consume_queue get-or-create 不可达（见
    /// `get_message_with_filter` 注记），变体映射仍须对齐 Java :288/299 行的
    /// requestOffset 分裂；`OFFSET_TOO_SMALL` 同理需 min > 0 才端到端可达。
    #[test]
    fn pull_status_mapping_table_matches_java() {
        use GetMessageStatus as S;
        assert_eq!(map_get_message_status(S::Found, 0), PullStatus::Found);
        assert_eq!(
            map_get_message_status(S::NoMatchedMessage, 0),
            PullStatus::NoMatchedMsg
        );
        // Java :283-284 MESSAGE_WAS_REMOVING → PULL_RETRY_IMMEDIATELY
        assert_eq!(
            map_get_message_status(S::MessageWasRemoving, 0),
            PullStatus::NoMatchedMsg
        );
        // Java :315-316 OFFSET_OVERFLOW_ONE → PULL_NOT_FOUND
        assert_eq!(
            map_get_message_status(S::OffsetOverflowOne, 1),
            PullStatus::NoNewMsg
        );
        // Java :306-307 OFFSET_FOUND_NULL → PULL_NOT_FOUND
        assert_eq!(
            map_get_message_status(S::OffsetFoundNull, 3),
            PullStatus::NoNewMsg
        );
        assert_eq!(
            map_get_message_status(S::OffsetOverflowBadly, 9),
            PullStatus::OffsetIllegal
        );
        assert_eq!(
            map_get_message_status(S::OffsetTooSmall, 2),
            PullStatus::OffsetIllegal
        );
        // requestOffset 分裂（Java :286-288 / :297-299 行）
        assert_eq!(
            map_get_message_status(S::NoMessageInQueue, 0),
            PullStatus::NoNewMsg
        );
        assert_eq!(
            map_get_message_status(S::NoMessageInQueue, 7),
            PullStatus::OffsetIllegal
        );
        assert_eq!(
            map_get_message_status(S::NoMatchedLogicQueue, 0),
            PullStatus::NoNewMsg
        );
        assert_eq!(
            map_get_message_status(S::NoMatchedLogicQueue, 7),
            PullStatus::OffsetIllegal
        );
    }

    /// change_to_slave（BrokerController.java:1160-1190 行）：
    /// brokerId 0→1（1164）、store 角色 SLAVE（1165）、schedule 门控关停（1169）、
    /// 同步源清空（`setMasterAddr(null)`，1139 行）。
    #[test]
    fn change_to_slave_flips_role_id_schedule_and_sync_source() {
        let (mut broker, dir) = broker("toslave");
        broker.slave_synchronize().set_master_addr(Some("master:10911".to_string()));
        broker.change_to_slave(0);
        assert_eq!(broker.broker_id(), 1, "0 → 1（1164 行）");
        assert_eq!(
            broker.message_store.config.broker_role,
            BrokerRole::Slave
        );
        assert!(
            !broker
                .message_store
                .schedule_message_service()
                .lock()
                .unwrap()
                .is_started(),
            "SLAVE 关停 schedule 门控"
        );
        assert_eq!(broker.slave_synchronize().get_master_addr(), None);
        // 非零 id 原样保留（`brokerId == 0 ? 1 : brokerId`）
        broker.change_to_slave(7);
        assert_eq!(broker.broker_id(), 7);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// change_to_master（1194-1227 行）：SLAVE 入参直接返回（1195-1197）；
    /// 否则 brokerId 置 0（1218）+ 角色回写（1219）+ schedule 门控重开（1205）。
    #[test]
    fn change_to_master_restores_id_role_and_schedule() {
        let (mut broker, dir) = broker("tomaster");
        broker.change_to_slave(0);
        // SLAVE 入参：无操作
        broker.change_to_master(BrokerRole::Slave);
        assert_eq!(broker.broker_id(), 1);
        assert_eq!(
            broker.message_store.config.broker_role,
            BrokerRole::Slave
        );
        broker.change_to_master(BrokerRole::SyncMaster);
        assert_eq!(broker.broker_id(), 0, "1218 行置 0");
        assert_eq!(
            broker.message_store.config.broker_role,
            BrokerRole::SyncMaster
        );
        assert!(
            broker
                .message_store
                .schedule_message_service()
                .lock()
                .unwrap()
                .is_started(),
            "回 master 重开 schedule 门控"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 自守装配（SlaveSynchronize.java:57 / 81 / 97 / 121 行
    /// `!masterAddrBak.equals(brokerAddr)` 守卫）：`new` 以
    /// `127.0.0.1:{ha_listen_port}` 为本机地址（见 `new` 注记）；
    /// master 配成本机 → `sync_all` 直接返回（void），抓取桩不得被调用，
    /// 各管理器状态不变。
    #[test]
    fn slave_sync_self_guard_uses_configured_local_addr() {
        struct PanicClient;
        impl MasterSyncClient for PanicClient {
            fn fetch_topic_config(&self, _master_addr: &str) -> Result<String, String> {
                panic!("自守命中时不得抓取 topic");
            }
            fn fetch_consumer_offset(&self, _master_addr: &str) -> Result<String, String> {
                panic!("自守命中时不得抓取 offset");
            }
            fn fetch_delay_offset(&self, _master_addr: &str) -> Result<String, String> {
                panic!("自守命中时不得抓取 delay");
            }
            fn fetch_subscription_group(&self, _master_addr: &str) -> Result<String, String> {
                panic!("自守命中时不得抓取 subscription");
            }
        }

        let dir = std::env::temp_dir().join("arookieofc_mq_inproc_selfguard");
        let _ = std::fs::remove_dir_all(&dir);
        let port = 11999u16;
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ha_listen_port: port,
            ..Default::default()
        };
        let broker = InProcessBroker::new(config, 4);
        broker
            .slave_synchronize()
            .set_master_addr(Some(format!("127.0.0.1:{}", port)));
        let topics = TopicConfigManager::new();
        let offsets = ConsumerOffsetManager::new();
        let subs = SubscriptionGroupManager::new();
        let subs_before = subs.subscription_group_table_snapshot();
        broker
            .slave_synchronize()
            .sync_all(&topics, &offsets, &subs, &PanicClient);
        // 无 panic 即守卫命中未触网；各管理器状态不变。
        assert!(topics.select_topic_config("T").is_none());
        assert_eq!(offsets.query_offset("g", "t", 0), -1);
        assert_eq!(
            subs.subscription_group_table_snapshot(),
            subs_before
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
