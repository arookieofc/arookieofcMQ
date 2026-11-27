//! InProcessBroker —— 承担 Java 版 `SendMessageProcessor` / `PullMessageProcessor`
//! 的转接职责（进程内过渡形态，待 remoting 层落地后替换为网络处理器）。
//!
//! 调用链对齐：
//! ```text
//! Java:   Producer → RemotingClient → BrokerController.processor → DefaultMessageStore
//! 本项目: Producer → InProcessBroker.put_message        → DefaultMessageStore
//!         Consumer → InProcessBroker.get_message        → DefaultMessageStore
//! ```

use crate::client::consumer::{PullResult, PullStatus};
use crate::client::producer::{SendResult, SendStatus};
use crate::common::message::{Message, MessageExt, MessageExtBrokerInner};
use crate::store::commit_log::MessageStoreConfig;
use crate::store::default_message_store::{
    DefaultMessageStore, GetMessageStatus,
};

pub struct InProcessBroker {
    /// Java: brokerController.getMessageStore()
    pub message_store: DefaultMessageStore,
    /// Java: brokerConfig 的 writeQueueNums（默认 8，demo 场景调小）
    write_queue_num: usize,
}

impl InProcessBroker {
    /// Java: BrokerController#initialize → new DefaultMessageStore(config)
    pub fn new(config: MessageStoreConfig, write_queue_num: usize) -> Self {
        let mut store = DefaultMessageStore::new(config);
        store.load().expect("message store 加载失败");
        Self {
            message_store: store,
            write_queue_num,
        }
    }

    pub fn read_queue_num(&self) -> usize {
        self.write_queue_num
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
            pull_status: map_get_message_status(result.status),
            next_begin_offset: result.next_begin_offset,
            min_offset: 0,
            max_offset: result.max_offset,
            msg_found_list: result.msg_found_list,
        }
    }
}

/// Java: PullMessageProcessor 回码 → `PullStatus`（与 `MQClientAPIImpl#pullMessage`
/// 的 `processPullResponse` 同构；裸调用形态见
/// `crate::client::mq_client_api::MQClientAPIImpl::pull_message`）。
fn map_get_message_status(status: GetMessageStatus) -> PullStatus {
    match status {
        GetMessageStatus::Found => PullStatus::Found,
        GetMessageStatus::NoMatchedMessage => PullStatus::NoMatchedMsg,
        GetMessageStatus::NoMessageInQueue => PullStatus::NoNewMsg,
        GetMessageStatus::OffsetOverflowBadly => PullStatus::OffsetIllegal,
        GetMessageStatus::OffsetOverflowOne => PullStatus::OffsetIllegal,
        GetMessageStatus::OffsetTooSmall => PullStatus::OffsetIllegal,
        // Java GetMessageStatus 新增状态（A6b 落地）：OFFSET_FOUND_NULL→纠偏；
        // NO_MATCHED_LOGIC_QUEUE/MESSAGE_WAS_REMOVING→按无匹配处理
        GetMessageStatus::OffsetFoundNull => PullStatus::OffsetIllegal,
        GetMessageStatus::NoMatchedLogicQueue => PullStatus::NoMatchedMsg,
        GetMessageStatus::MessageWasRemoving => PullStatus::NoMatchedMsg,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
