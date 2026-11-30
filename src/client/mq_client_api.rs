//! MQClientAPIImpl —— 1:1 对齐
//! `org.apache.rocketmq.client.impl.MQClientAPIImpl`
//!
//! 客户端与 NameServer/Broker 的全部网络交互（Java 版唯一出口）：
//! - `getTopicRouteInfoFromNameServer`：GET_ROUTEINFO_BY_TOPIC → TopicRouteData
//! - `sendMessage`：SEND_MESSAGE → SendResult
//! - `pullMessage`：PULL_MESSAGE → PullResult
//! - `updateConsumerOffset`：UPDATE_CONSUMER_OFFSET
//! - `heartbeat` / `unregisterClient`：会话管理
//!
//! Java 版 header 均为带 @CFNotNull 注解的 RequestHeader 类，经
//! `decodeCommandCustomHeader` 反射填充 extFields；std-only 版按同名字段
//! 直写 extFields（与 broker/namesrv 处理器的解析侧对称）。

use crate::client::consumer::PullResult;
use crate::client::producer::{SendResult, SendStatus};
use crate::client::rebalance::MessageQueue;
use crate::common::message::{MessageExt, decode_properties, message_const};
use crate::common::mix_all;
use crate::common::top_addressing::TopAddressing;
use crate::namesrv::route::{TopicList, TopicRouteData};
use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::remoting::net::{
    InvokeCallback, InvokeError, RemotingClient, cached_invoke_oneway, cached_invoke_sync,
    ensure_cached_channel,
};
use crate::store::transaction::EndTransactionRequestHeader;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Instant;

/// Java: `MQClientAPIImpl#sendMessage` L440-475 行 isReply 判定
///（GitHub release-4.9.2 原文）：`msg.getProperty(MSG_TYPE)` 等于
/// `MixAll.REPLY_MESSAGE_FLAG`（"reply"，`MixAll.java:80`）。
fn is_reply_message(properties: &str) -> bool {
    if properties.is_empty() {
        return false;
    }
    decode_properties(properties.as_bytes())
        .get(message_const::PROPERTY_MESSAGE_TYPE)
        .map(|v| v == mix_all::REPLY_MESSAGE_FLAG)
        .unwrap_or(false)
}

/// Java: `SendMessageRequestHeaderV2` 的本仓最小可用形态
///（`SendMessageRequestHeaderV2.java:57-72 createSendMessageRequestHeaderV2`，
/// GitHub release-4.9.2 原文）：a→producerGroup b→topic e→queueId f→sysFlag
/// g→bornTimestamp h→flag i→properties。本请求实际携带的 7 字段按
/// `broker::processor::parse_send_header` 的长短名映射逐一对照
///（`SendMessageRequestHeaderV2.java` 全量含 c/d/j/k/l/m，此处缺省——缺口已注，
/// broker 侧 `header_field` 长短名回退读取，缺省走默认值）。
fn build_send_reply_request_v2(
    topic: &str,
    queue_id: i32,
    body: &[u8],
    properties: &str,
    flag: i32,
) -> RemotingCommand {
    let mut request = RemotingCommand::create_request(RequestCode::SendReplyMessageV2);
    request.set_ext_field("a", "default-producer");
    request.set_ext_field("b", topic);
    request.set_ext_field("e", &queue_id.to_string());
    request.set_ext_field("f", "0");
    request.set_ext_field("g", "0");
    request.set_ext_field("h", &flag.to_string());
    request.set_ext_field("i", properties);
    request.body = Some(body.to_vec());
    request
}

/// Java: MQClientAPIImpl —— 顶层唯一的 remoting 封装器。
///
/// Java 版持有 `NettyRemotingClient`（带 channel 表，按 addr 复用连接）；
/// std-only 版经 `remoting::net` 的常驻 per-address 通道表
/// （`cached_invoke_sync`/`cached_invoke_oneway`）对齐：每个地址一条常驻连接，
/// 成功复用、仅失败摘除（正常回包不断连，Java `invokeSync` 同义）。
/// 并发请求在 per-addr 流锁下串行（Java Netty 多路复用偏差，见 `net.rs` 注）。
pub struct MQClientAPIImpl {
    /// Java: remotingClient 的目标地址（常驻通道表键；`new` 时不再建连，
    /// 首调 `getAndCreateChannel` 语义懒建连，Java 构造期同样不连）。
    pub addr: String,
    /// Java: `ClientConfig#namespace` —— `processSendResponse` 去命名空间用
    /// （`NamespaceUtil.withoutNamespace`），默认空（无命名空间）。
    pub namespace: String,
    /// Java: `private final TopAddressing topAddressing`（`MQClientAPIImpl.java:180`）
    /// 构造 `new TopAddressing(MixAll.getWSAddr(), clientConfig.getUnitName())`
    ///（:189 行，**带** unitName——区别于 broker 侧 :63 无参形态）。
    pub top_addressing: TopAddressing,
    /// Java: `private String nameSrvAddr = null`（`MQClientAPIImpl.java:182`，
    /// fetch 比对缓存）。
    pub name_srv_addr: Option<String>,
}

impl MQClientAPIImpl {
    /// Java: MQClientAPIImpl 构造（通道按地址懒建连，首调复用常驻连接）
    pub fn new(addr: &str) -> Result<Self, String> {
        Ok(Self {
            addr: addr.to_string(),
            namespace: String::new(),
            top_addressing: TopAddressing::new(&mix_all::get_ws_addr()),
            name_srv_addr: None,
        })
    }

    /// Java: `MQClientAPIImpl#fetchNameServerAddr`（:217-231 行）——
    /// 与 broker 侧同构（非 null 且异缓存 → 更新 + 缓存推进 + 返回新串；
    /// 否则返回缓存），**日志格式异形**（:222 行字符串拼接）：
    /// `"name server address changed, old=" + nameSrvAddr + ", new=" + addrs`。
    pub fn fetch_name_server_addr(&mut self) -> Option<String> {
        let addrs = self.top_addressing.fetch_ns_addr();
        if let Some(addrs) = addrs {
            if self.name_srv_addr.as_deref() != Some(addrs.as_str()) {
                // Java: log.info("name server address changed, old=" + ... + ", new=" + ...)
                eprintln!(
                    "name server address changed, old={}, new={}",
                    self.name_srv_addr.as_deref().unwrap_or("null"),
                    addrs
                );
                self.update_name_server_address_list(&addrs);
                self.name_srv_addr = Some(addrs);
                return self.name_srv_addr.clone();
            }
        }
        self.name_srv_addr.clone()
    }

    /// Java: `MQClientAPIImpl#updateNameServerAddressList(addrs)`（:233-238 行）——
    /// `addrs.split(";")` + `Arrays.asList` → `remotingClient.updateNameServerAddressList`。
    /// remoting 判定同 broker 侧注（`NettyRemotingClient.java:336-362`）。
    pub fn update_name_server_address_list(&mut self, addrs: &str) {
        let list: Vec<String> = addrs.split(';').map(str::to_string).collect();
        if !list.is_empty() {
            let old = self.addr_namesrv_list();
            let update = list != old;
            if update {
                // Java: log.info("name server address updated. NEW : {} , OLD: {}")
                //（`NettyRemotingClient.java:355`，NEW 后 ": " 带、OLD 后 "," 不带——原文异形）。
                eprintln!("name server address updated. NEW : {:?} , OLD: {:?}", list, old);
                self.addr_namesrv_set(list);
            }
        }
    }

    /// remoting 侧地址表（`NettyRemotingClient.namesrvAddrList` 的 std-only
    /// stand-in：此处以单目标 `addr` 承载唯一 namesrv 地址；表判定按
    /// 单元素语义退化——见下方两 helper）。
    fn addr_namesrv_list(&self) -> Vec<String> {
        if self.addr.is_empty() {
            Vec::new()
        } else {
            vec![self.addr.clone()]
        }
    }

    fn addr_namesrv_set(&mut self, list: Vec<String>) {
        // Java: shuffle 后 chosen 不在新表则清 null —— std-only 单地址通道，
        // 取新表首元素为唯一 namesrv 目标（Java shuffle 随机选一路的
        // 退化形态，见 deviations）。
        if let Some(first) = list.into_iter().next() {
            self.addr = first;
        }
    }

    /// 常驻通道同步调用（`cached_invoke_sync`，整轮流锁，失败摘除复建）。
    fn invoke_sync_request(
        &self,
        request: RemotingCommand,
    ) -> Result<RemotingCommand, String> {
        cached_invoke_sync(&self.addr, request).map_err(|e| e.to_string())
    }

    /// 常驻通道 oneway 调用（`cached_invoke_oneway`，非阻塞许可门，
    /// 取不到即 `WouldBlock`，与既有 `invoke_oneway` 语义一致）。
    fn invoke_oneway_request(&self, request: RemotingCommand) -> Result<(), String> {
        cached_invoke_oneway(&self.addr, request, 0).map_err(|e| e.to_string())
    }

    /// Java: `ClientConfig#setNamespace` —— 设置后 `process_send_response`
    /// 对回包队列的 topic 做 `namespace%` 前缀剥离。
    pub fn set_namespace(&mut self, namespace: &str) {
        self.namespace = namespace.to_string();
    }

    /// Java: `MQClientAPIImpl#getTopicRouteInfoFromNameServer(topic, timeout, allowTopicNotExist)`
    ///
    /// - SUCCESS → TopicRouteData.decode(body)（Java JSON；此处为
    ///   namesrv::processor 的行格式，见 `TopicRouteData::decode_body`）
    /// - TOPIC_NOT_EXIST → allowTopicNotExist=true 时 None（Java 仅 warn）；
    ///   否则 Err（Java throw MQClientException）
    /// - 其他码 → Err(MQClientException(code, remark))
    pub fn get_topic_route_info_from_name_server(
        &self,
        topic: &str,
        allow_topic_not_exist: bool,
    ) -> Result<Option<TopicRouteData>, String> {
        // Java: GetRouteInfoRequestHeader{topic}
        let mut request = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        request.set_ext_field("topic", topic);

        let response = self.invoke_sync_request(request)?;
        match response.code {
            c if c == ResponseCode::TopicNotExist as i32 => {
                if allow_topic_not_exist {
                    Ok(None) // Java: log.warn 后 break → throw MQClientException
                } else {
                    Err(format!(
                        "route for topic [{}] not exist, remark: {:?}",
                        topic, response.remark
                    ))
                }
            }
            c if c == ResponseCode::Success as i32 => match response.body {
                Some(body) => Ok(Some(TopicRouteData::decode_body(&body)?)),
                None => Err(format!(
                    "response for topic [{}] has no body",
                    topic
                )),
            },
            c => Err(format!(
                "namesrv returned {}, remark: {:?}",
                c, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#sendMessage`（SYNC 分支经 `sendMessageSync`
    /// → `processSendResponse`，见 Java 484-507 行）。
    ///
    /// SendMessageRequestHeader: producerGroup/topic/defaultTopic/
    /// queueId/sysFlag/bornTimestamp/flag/properties/body
    pub fn send_message(
        &self,
        topic: &str,
        queue_id: i32,
        body: &[u8],
        properties: &str,
        flag: i32,
    ) -> Result<SendResult, String> {
        let request = Self::build_send_request(topic, queue_id, body, properties, flag);
        let response = self.invoke_sync_request(request)?;
        // Java: sendMessageSync → processSendResponse（FLUSH_*/SLAVE_NOT_AVAILABLE
        // 映射为 SendResult 状态而非抛错；此前实现把非 SUCCESS 一律 Err，
        // 现与 process_send_response 统一，见方法上的偏差注）。
        self.process_send_response(&self.addr.clone(), topic, &response)
    }

    /// SYNC/ASYNC/ONEWAY 共用的请求装配（Java 外层 `sendMessage` 436-469 行：
    /// 组 `SendMessageRequestHeader` + `request.setBody(msg.getBody())`）。
    ///
    /// isReply 分支（Java `MQClientAPIImpl#sendMessage` L440-475 行，
    /// GitHub release-4.9.2 原文，本地无该文件）：`MSG_TYPE == "reply"`
    ///（`MixAll.REPLY_MESSAGE_FLAG`）时 code 切 324/325；`sendSmartMsg`
    ///（broker 版本 ≥ V4_7_0）时用 V2 短字段头 325，否则 324 长字段头。
    /// 此处为 std-only 简化头：producerGroup 取固定值（Java 由 producer 传入），
    /// sysFlag/bornTimestamp 取 0（压缩/事务标记位尚未移植）。
    ///
    /// 偏差：`sendSmartMsg` 的版本协商无对应（std-only 无 broker 版本表），
    /// 回执一律走 325 + V2 短字段（broker 侧 324/325 同路径解析，见
    /// `broker::processor::send_message_processor`）；V2 头为本仓最小可用头
    /// （仅覆写本请求实际携带的 7 个字段 a/b/e/f/g/h/i，其余短字段缺省，
    /// `SendMessageRequestHeaderV2.java:57-72` 全量映射尚未移植——缺口已注）。
    fn build_send_request(
        topic: &str,
        queue_id: i32,
        body: &[u8],
        properties: &str,
        flag: i32,
    ) -> RemotingCommand {
        if is_reply_message(properties) {
            return build_send_reply_request_v2(topic, queue_id, body, properties, flag);
        }
        let mut request = RemotingCommand::create_request(RequestCode::SendMessage);
        request.set_ext_field("producerGroup", "default-producer");
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("sysFlag", "0");
        request.set_ext_field("bornTimestamp", "0");
        request.set_ext_field("flag", &flag.to_string());
        request.set_ext_field("properties", properties);
        request.body = Some(body.to_vec());
        request
    }

    /// Java: `MQClientAPIImpl#sendMessage` ONEWAY 分支（471-474 行）：
    /// `remotingClient.invokeOneway(addr, request, timeoutMillis); return null;`
    ///
    /// 不等响应（broker 侧对 oneway 帧不回包，见 `net.rs`）。
    pub fn send_message_oneway(
        &self,
        topic: &str,
        queue_id: i32,
        body: &[u8],
        properties: &str,
        flag: i32,
    ) -> Result<(), String> {
        let request = Self::build_send_request(topic, queue_id, body, properties, flag);
        self.invoke_oneway_request(request)
    }

    /// Java: `MQClientAPIImpl#processSendResponse`（643-707 行）。
    ///
    /// - 回码 → `SendStatus`：SUCCESS→SEND_OK / FLUSH_DISK_TIMEOUT /
    ///   FLUSH_SLAVE_TIMEOUT / SLAVE_NOT_AVAILABLE；其余抛
    ///   `MQBrokerException`（此处为 `Err(code + remark)`，broker 地址入串）；
    /// - `SendMessageResponseHeader` 反射装配 ↔ 此处直读 extFields
    ///   `msgId/queueId/queueOffset`（与 broker `processor.rs` 发送回填对称）；
    /// - `MessageQueue(topic, brokerName, queueId)` 组装 ↔ 此处装配
    ///   `SendResult.message_queue_*`（见下偏差）；
    /// - namespace 非空时对 topic 做 `NamespaceUtil.withoutNamespace` 剥离。
    ///
    /// 偏差：
    /// - `SendResult` 无 broker 名槽位（Java `MessageQueue.brokerName`），
    ///   `broker_name` 仅用于错误串与回调归属；
    /// - `transactionId` 无槽位，略去（Java 692 行）；`regionId/traceOn/offsetMsgId`
    ///   已对齐 693-706 行（见 `decode_send_response` 内注）；
    /// - `MessageBatch` 的 uniq 串联无对应概念，略去；
    ///   `msg_id` 取 broker 回传 `msgId`（与本文件既有同步实现一致）。
    pub fn process_send_response(
        &self,
        broker_name: &str,
        msg_topic: &str,
        response: &RemotingCommand,
    ) -> Result<SendResult, String> {
        decode_send_response(broker_name, msg_topic, &self.namespace, response)
    }

    /// Java: `MQClientAPIImpl#sendMessage` ASYNC 分支（475-483 行）经
    /// `sendMessageAsync`（510-584 行）+ `onExceptionImpl`（586-641 行）。
    ///
    /// - 入口 `timeout < costTime` 即错（Java 抛
    ///   `RemotingTooMuchRequestException("sendMessage call timeout")`，
    ///   此处为同步 `Err`；进入后台线程后不再同步抛错；`u64` 下该检查
    ///   几乎恒通过，超时主要靠各尝试的 `timeout - cost` 扣减落地）；
    /// - 完成回调语义对齐 `operationComplete`：有响应 → `processSendResponse`
    ///   成功则 `hookAfter + onSuccess + updateFaultItem(isolation=false)`，
    ///   解码失败（`MQBrokerException` 口径）则 `updateFaultItem(isolation=true)`
    ///   后进 `onExceptionImpl(needRetry=false)`；
    ///   无响应（发送失败/超时/未知）→ `updateFaultItem(isolation=true)` 后进
    ///   `onExceptionImpl(needRetry=true)`；
    /// - `onExceptionImpl`：`times.incrementAndGet() <= retryTimesWhenSendFailed`
    ///   则换队列重选（`selectOneMessageQueue(tpInfo, lastBrokerName)` 口径，
    ///   见 `select_retry_queue`）+ 地址重解析后递归 `sendMessageAsync`，
    ///   否则 `hookAfter(exception) + onException`；
    /// - `sendCallback == null` 分支（Java 530-543 行）：仅
    ///   `process + hookAfter + updateFaultItem`，失败吞掉（`catch (Throwable){}`）。
    ///
    /// 参数 `broker_name` 为首选 broker（`MessageQueue` 归属与 fault 归属）；
    /// 跨 broker 重试时经 `options.resolve_addr` 重解析地址（`None` 则沿用上次
    /// 地址；Java `findBrokerAddressInPublish` 为 null 时递归抛
    /// `RemotingConnectException` 再按连接失败重试，效果等价于耗尽前反复尝试）。
    ///
    /// 偏差：
    /// - std-only 无 `MQClientInstance/producer`：队列重选输入由
    ///   `options.queues`（`TopicPublishInfo.messageQueueList` 等价）提供，
    ///   为空则固定同一 broker 重试（Java `topicPublishInfo == null` 分支）；
    /// - fault 容错由 `options.fault_hook(broker, rt_ms, isolation)` 透出
    ///   （Java `producer.updateFaultItem`），`None` 即不记录；
    /// - 同步 catch 四分支（`Interrupted/Connect/TooMuch/Remoting`）坍缩为：
    ///   传输错误一律 `isolation=true + needRetry=true`
    ///   （Java 仅 `Interrupted/TooMuch` 为 `needRetry=false`；
    ///   std-only 线程模型无中断与信号量语义，见偏差注）；
    /// - `callback == None` 且重试耗尽时直接停止（Java 会 NPE，此处修正）。
    pub fn send_message_async(
        &self,
        broker_name: &str,
        topic: &str,
        queue_id: i32,
        body: Vec<u8>,
        properties: &str,
        flag: i32,
        options: AsyncSendOptions,
        callback: Option<Arc<dyn SendCallback>>,
    ) -> Result<(), String> {
        // Java 外层 sendMessage ASYNC 分支：costTimeAsync 检查（477-480 行）
        let begin = Instant::now();
        if options.timeout_ms < begin.elapsed().as_millis() as u64 {
            return Err("sendMessage call timeout".to_string());
        }
        let shared = Arc::new(AsyncSendShared {
            topic: topic.to_string(),
            body,
            properties: properties.to_string(),
            flag,
            namespace: self.namespace.clone(),
            default_addr: self.addr.clone(),
            timeout_ms: options.timeout_ms,
            retry_times: options.retry_times_when_send_failed,
            queues: options.queues,
            resolve_addr: options.resolve_addr,
            fault_hook: options.fault_hook,
            send_hook: options.send_hook,
            callback,
            times: AtomicUsize::new(0),
            round_robin: AtomicUsize::new(0),
            begin,
        });
        let initial_queue = MessageQueue {
            topic: topic.to_string(),
            broker_name: broker_name.to_string(),
            queue_id,
        };
        let addr = shared.resolve(&shared.default_addr, broker_name);
        let attempt = AsyncSendAttempt {
            shared,
            queue: initial_queue,
            addr,
            attempt_begin: Instant::now(),
        };
        attempt.dispatch();
        Ok(())
    }

    /// Java: `MQClientAPIImpl#pullMessage`（同步形态）
    ///
    /// PullMessageRequestHeader: consumerGroup/topic/queueId/queueOffset/
    /// maxMsgNums/sysFlag/commitLogOffset/subVersion/suspendTimeoutMillis
    pub fn pull_message(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        queue_offset: i64,
        max_msg_nums: i32,
    ) -> Result<PullResult, String> {
        let mut request = RemotingCommand::create_request(RequestCode::PullMessage);
        request.set_ext_field("consumerGroup", group);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("queueOffset", &queue_offset.to_string());
        request.set_ext_field("maxMsgNums", &max_msg_nums.to_string());
        request.set_ext_field("sysFlag", "0");
        request.set_ext_field("commitLogOffset", "0");
        request.set_ext_field("subVersion", "0");
        request.set_ext_field("suspendTimeoutMillis", "0");

        let response = self.invoke_sync_request(request)?;
        // Java: processPullResponse —— SUCCESS→FOUND / PULL_NOT_FOUND→NO_NEW_MSG /
        // PULL_RETRY_IMMEDIATELY→NO_MATCHED_MSG / PULL_OFFSET_MOVED→OFFSET_ILLEGAL；
        // 其他码 throw MQBrokerException
        let pull_status = match response.code {
            c if c == ResponseCode::Success as i32 => crate::client::consumer::PullStatus::Found,
            c if c == ResponseCode::PullNotFound as i32 => {
                crate::client::consumer::PullStatus::NoNewMsg
            }
            c if c == ResponseCode::PullRetryImmediately as i32 => {
                crate::client::consumer::PullStatus::NoMatchedMsg
            }
            c if c == ResponseCode::PullOffsetMoved as i32 => {
                crate::client::consumer::PullStatus::OffsetIllegal
            }
            c => {
                return Err(format!(
                    "pull message failed, code={}, remark={:?}",
                    c, response.remark
                ))
            }
        };
        let (next, min, max) = (
            response
                .get_ext_field("nextBeginOffset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
            response
                .get_ext_field("minOffset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
            response
                .get_ext_field("maxOffset")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
        );
        // Java: processPullResponse —— new PullResultExt(..., response.getBody())；
        // body 是逐条 MessageDecoder.encode 串接的消息流（broker 侧
        // PullMessageProcessor 的编码约定，与本项目一致）
        let msg_found_list = match response.body {
            Some(body) if !body.is_empty() => {
                let mut msgs = Vec::new();
                let mut pos = 0usize;
                while pos + 4 <= body.len() {
                    let len =
                        i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
                    if len == 0 || pos + len > body.len() {
                        break; // 截断防御
                    }
                    if let Some(dm) =
                        crate::common::message::MessageDecoder::decode(&body[pos..pos + len])
                    {
                        // DecodedMessage → MessageExt（Java: PullResult 的
                        // List<MessageExt> 携带的正是这些解码字段；收敛至
                        // MessageExt::from_decoded，见 common::message）
                        msgs.push(crate::common::message::MessageExt::from_decoded(&dm));
                    }
                    pos += len;
                }
                msgs
            }
            _ => Vec::new(),
        };
        Ok(PullResult {
            pull_status,
            next_begin_offset: next,
            min_offset: min,
            max_offset: max,
            msg_found_list,
        })
    }

    /// Java: `MQClientAPIImpl#updateConsumerOffset`
    ///
    /// UpdateConsumerOffsetRequestHeader: consumerGroup/topic/queueId/commitOffset
    pub fn update_consumer_offset(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        commit_offset: i64,
    ) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::UpdateConsumerOffset);
        request.set_ext_field("consumerGroup", group);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("commitOffset", &commit_offset.to_string());

        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "update consumer offset failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#queryConsumerOffset(addr, QueryConsumerOffsetRequestHeader, timeout)`
    /// （957-979 行）
    ///
    /// QueryConsumerOffsetRequestHeader: consumerGroup/topic/queueId（@CFNotNull，
    /// 见 `common/protocol/header/QueryConsumerOffsetRequestHeader.java`）。
    /// - SUCCESS → QueryConsumerOffsetResponseHeader{offset}（broker 经 extFields
    ///   "offset" 回传，见 `ConsumerManageProcessor#queryConsumerOffset`）→ Some(offset)
    /// - QUERY_NOT_FOUND → None（Java throw MQBrokerException，broker remark
    ///   `"Not found, V3_0_6_SNAPSHOT maybe this group consumer boot first"`，
    ///   见 `src/broker/client_manager.rs consumer_manage_processor` 首启语义）
    /// - 其他码 → Err（Java throw MQBrokerException(code, remark)）
    pub fn query_consumer_offset(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
    ) -> Result<Option<i64>, String> {
        // Java: createRequestCommand(QUERY_CONSUMER_OFFSET, requestHeader)
        let mut request = RemotingCommand::create_request(RequestCode::QueryConsumerOffset);
        request.set_ext_field("consumerGroup", group);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());

        let response = self.invoke_sync_request(request)?;
        // Java: switch (response.getCode()) { case SUCCESS → decode offset; default → throw }
        match response.code {
            c if c == ResponseCode::Success as i32 => {
                match response
                    .get_ext_field("offset")
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(offset) => Ok(Some(offset)),
                    None => Err(format!(
                        "query consumer offset succeeded but offset missing/invalid, remark: {:?}",
                        response.remark
                    )),
                }
            }
            c if c == ResponseCode::QueryNotFound as i32 => Ok(None),
            c => Err(format!(
                "query consumer offset failed, code={}, remark={:?}",
                c, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#sendHearbeat(addr, HeartbeatData, timeout)`（1015-1033 行）
    ///
    /// Java 以 null 自定义头建帧（HEART_BEAT 无 header 类），
    /// `HeartbeatData.encode()` 的字节为 body（`request.setBody(heartbeatData.encode())`）。
    /// std-only 版 broker 心跳处理器（`ClientManageProcessor#heartBeat`）读 extFields
    /// clientId/consumerGroup/producerGroup（不解析 body JSON，Task C 偏差），故此处
    /// 在发送 body 字节的同时保留 clientId + clientAddr ext（clientAddr 取值即 clientId：
    /// std-only 无 Netty 常驻 channel，以 clientId 为会话键，见 broker::client_manager）。
    pub fn heartbeat(&self, client_id: &str, heartbeat_body_json: &str) -> Result<(), String> {
        // Java: createRequestCommand(HEART_BEAT, null) + setBody(heartbeatData.encode())
        let mut request = RemotingCommand::create_request(RequestCode::HeartBeat);
        request.set_ext_field("clientId", client_id);
        request.set_ext_field("clientAddr", client_id);
        request.body = Some(heartbeat_body_json.as_bytes().to_vec());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!("heartbeat failed, code={}", response.code));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#unregisterClient`
    pub fn unregister_client(&self, client_id: &str) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::UnregisterClient);
        request.set_ext_field("clientId", client_id);
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!("unregister failed, code={}", response.code));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#getTopicListFromNameServer`（1390-1408 行）
    ///
    /// GET_ALL_TOPIC_LIST_FROM_NAMESERVER → TopicList.decode(body)。
    /// Java body 为 JSON `{"topicList":[...]}`；此处经
    /// `namesrv::route::TopicList::decode` 对称还原（与 namesrv::processor
    /// 的 `TopicList{...}.encode()` 配对）。
    /// 非 SUCCESS（含 body=null 的 default 分支）→ MQClientException。
    pub fn get_topic_list_from_name_server(&self) -> Result<Vec<String>, String> {
        let request = RemotingCommand::create_request(RequestCode::GetAllTopicList);
        let response = self.invoke_sync_request(request)?;
        // Java: case SUCCESS → body != null 才 decode，否则落 default → throw
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get topic list failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) => Ok(TopicList::decode(&body)
                .map_err(|e| e.to_string())?
                .topic_list),
            None => Err(format!(
                "get topic list failed, code={}, remark={:?}",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#getTopicsByCluster`（1727-1745 行）
    ///
    /// GET_TOPICS_BY_CLUSTER + GetTopicsByClusterRequestHeader{cluster} → TopicList。
    pub fn get_topics_by_cluster(&self, cluster: &str) -> Result<Vec<String>, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetTopicsByCluster);
        request.set_ext_field("cluster", cluster);
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get topics by cluster failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) => Ok(TopicList::decode(&body)
                .map_err(|e| e.to_string())?
                .topic_list),
            None => Err(format!(
                "get topics by cluster failed, code={}, remark={:?}",
                response.code, response.remark
            )),
        }
    }

    // ------------------------------------------------------------------
    // B8 管理查询口 —— 对齐 MQClientAPIImpl.java 管理面方法
    //
    // 全局偏差（本节所有方法共有，不再逐项重复）：
    // 1. Java 方法首参 `addr` + `timeoutMillis`：std-only 版经构造地址
    //    复用常驻通道（`cached_invoke_sync`），阻塞语义、无超时
    //    参数（同 `EndTransactionSender` 注释的既有偏差）；
    // 2. Java 经 `MixAll.brokerVIPChannel(vipEnable, addr)` 选 VIP 端口；
    //    std-only 无 VIP 通道概念，直连构造地址；
    // 3. JSON 体均手写编解码（无 serde/fastjson 依赖），转义规则与
    //    `broker::client_manager::escape_consumer_id_into` 同源（fastjson
    //    实证：`"`→`\"`、`\\`→`\\`、0x08/09/0A/0C/0D 短形式、其余 <0x20 与
    //    0x7F→`\u00xx` 小写，`/` 与非 ASCII 原字节输出）。
    // ------------------------------------------------------------------

    /// Java: `MQClientAPIImpl#getConsumerIdListByGroup`（881-906 行）
    ///
    /// GET_CONSUMER_LIST_BY_GROUP + GetConsumerListByGroupRequestHeader{consumerGroup} →
    /// GetConsumerListByGroupResponseBody.decode(body)（body JSON
    /// `{"consumerIdList":[...]}`；服务端编码见
    /// `broker::client_manager::encode_get_consumer_list_by_group`，A3 已切 JSON）。
    /// - SUCCESS + 非空 body → 消费者 ID 列表（rebalance 取 cidAll 的源头）；
    /// - SUCCESS + 空 body / 其他码 → Err（Java body=null 落 default → MQBrokerException）。
    pub fn get_consumer_id_list_by_group(&self, group: &str) -> Result<Vec<String>, String> {
        // Java: GetConsumerListByGroupRequestHeader{consumerGroup}
        let mut request = RemotingCommand::create_request(RequestCode::GetConsumerListByGroup);
        request.set_ext_field("consumerGroup", group);
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get consumer id list failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => {
                parse_json_string_array(&body, "consumerIdList").map_err(|e| {
                    format!("decode consumerIdList body failed: {}", e)
                })
            }
            _ => Err(format!(
                "get consumer id list failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#consumerSendMessageBack`（1094-1124 行）
    ///
    /// CONSUMER_SEND_MSG_BACK + ConsumerSendMsgBackRequestHeader{group, originTopic,
    /// offset, delayLevel, originMsgId, maxReconsumeTimes}。Java 首参取
    /// `MessageExt msg` 的 topic/commitLogOffset/msgId；此处拆为标量
    /// （调用方从 `MessageExt` 取值传入，线字节一致）。
    /// 回退落点 `%RETRY%<group>` 由 broker 侧按 group 组装（见 MixAll
    /// `RETRY_GROUP_TOPIC_PREFIX`），客户端只传 `originTopic` 原 topic。
    /// - SUCCESS → Ok；其他码 → Err（Java throw MQBrokerException）。
    pub fn consumer_send_message_back(
        &self,
        consumer_group: &str,
        origin_topic: &str,
        commit_log_offset: i64,
        delay_level: i32,
        origin_msg_id: &str,
        max_reconsume_times: i32,
    ) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::ConsumerSendMsgBack);
        request.set_ext_field("group", consumer_group);
        request.set_ext_field("originTopic", origin_topic);
        request.set_ext_field("offset", &commit_log_offset.to_string());
        request.set_ext_field("delayLevel", &delay_level.to_string());
        request.set_ext_field("originMsgId", origin_msg_id);
        request.set_ext_field("maxReconsumeTimes", &max_reconsume_times.to_string());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "consumer send message back failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#lockBatchMQ`（1126-1146 行）
    ///
    /// LOCK_BATCH_MQ + 空 header + LockBatchRequestBody.encode() 体
    /// （`{"consumerGroup","clientId","mqSet":[{"topic","brokerName","queueId"}]}`，
    /// 键序按 Java 字段声明序；`MessageQueue` 键名 `topic/brokerName/queueId`
    /// 对齐 `RemotingSerializable` fastjson 写出）。
    /// - SUCCESS → LockBatchResponseBody.decode(body).getLockOKMQSet()
    ///  （`{"lockOKMQSet":[...]}`，顺序消费抢锁成功集）；
    /// - 其他码 → Err（Java throw MQBrokerException）。
    pub fn lock_batch_mq(
        &self,
        consumer_group: &str,
        client_id: &str,
        mqs: &[MessageQueue],
    ) -> Result<Vec<MessageQueue>, String> {
        // Java: createRequestCommand(LOCK_BATCH_MQ, null) + setBody(requestBody.encode())
        let mut request = RemotingCommand::create_request(RequestCode::LockBatchMq);
        request.body = Some(encode_lock_batch_body(consumer_group, client_id, mqs));
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "lock batch mq failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => {
                parse_mq_array(&body, "lockOKMQSet")
                    .map_err(|e| format!("decode lockOKMQSet body failed: {}", e))
            }
            _ => Err(format!(
                "lock batch mq failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#unlockBatchMQ`（1148-1173 行）
    ///
    /// UNLOCK_BATCH_MQ + 空 header + UnlockBatchRequestBody.encode() 体
    /// （与加锁同形 `{"consumerGroup","clientId","mqSet":[...]}`）。
    /// `oneway=true` 时 `invokeOneway` 发后即返（无码检查，Java 1158-1159 行）；
    /// 同步形态 SUCCESS → Ok，其他码 → Err。
    pub fn unlock_batch_mq(
        &self,
        consumer_group: &str,
        client_id: &str,
        mqs: &[MessageQueue],
        oneway: bool,
    ) -> Result<(), String> {
        // Java: createRequestCommand(UNLOCK_BATCH_MQ, null) + setBody(requestBody.encode())
        let mut request = RemotingCommand::create_request(RequestCode::UnlockBatchMq);
        request.body = Some(encode_lock_batch_body(consumer_group, client_id, mqs));
        if oneway {
            // Java: remotingClient.invokeOneway(addr, request, timeoutMillis)
            self.invoke_oneway_request(request)?;
            return Ok(());
        }
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "unlock batch mq failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#updateConsumerOffsetOneway`（1002-1011 行）
    ///
    /// UPDATE_CONSUMER_OFFSET + UpdateConsumerOffsetRequestHeader{consumerGroup,
    /// topic, queueId, commitOffset}，`invokeOneway` 发后即返（无响应码检查）。
    pub fn update_consumer_offset_oneway(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        commit_offset: i64,
    ) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::UpdateConsumerOffset);
        request.set_ext_field("consumerGroup", group);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("commitOffset", &commit_offset.to_string());
        self.invoke_oneway_request(request)
    }

    /// Java: `MQClientAPIImpl#getMaxOffset`（857-879 行）
    ///
    /// GET_MAX_OFFSET + GetMaxOffsetRequestHeader{topic, queueId} →
    /// GetMaxOffsetResponseHeader{offset}（broker 经 extFields `"offset"` 回传）。
    /// - SUCCESS → offset；`offset` 缺失/非法 → Err；其他码 → Err。
    pub fn get_max_offset(&self, topic: &str, queue_id: i32) -> Result<i64, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetMaxOffset);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get max offset failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        response
            .get_ext_field("offset")
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| {
                format!(
                    "get max offset succeeded but offset missing/invalid, remark: {:?}",
                    response.remark
                )
            })
    }

    /// Java: `MQClientAPIImpl#getMinOffset`（908-930 行）
    ///
    /// GET_MIN_OFFSET + GetMinOffsetRequestHeader{topic, queueId} →
    /// GetMinOffsetResponseHeader{offset}（extFields `"offset"`）。语义同上。
    pub fn get_min_offset(&self, topic: &str, queue_id: i32) -> Result<i64, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetMinOffset);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get min offset failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        response
            .get_ext_field("offset")
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| {
                format!(
                    "get min offset succeeded but offset missing/invalid, remark: {:?}",
                    response.remark
                )
            })
    }

    /// Java: `MQClientAPIImpl#getEarliestMsgStoretime` (932-948 行, 任务名 getEarliestMsgStoretime)
    ///
    /// GET_EARLIEST_MSG_STORETIME (32) + GetEarliestMsgStoretimeRequestHeader{topic, queueId}
    /// (extFields `"topic"`/`"queueId"`, `GetEarliestMsgStoretimeRequestHeader.java:3-10`
    /// 全文对照见 protocol_header.rs) →
    /// GetEarliestMsgStoretimeResponseHeader{timestamp} (extFields `"timestamp"`,
    /// `GetEarliestMsgStoretimeResponseHeader.java`) 。语义同 `get_max_offset`。
    pub fn get_earliest_msg_storetime(
        &self,
        topic: &str,
        queue_id: i32,
    ) -> Result<i64, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetEarliestMsgStoretime);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get earliest message store time failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        response
            .get_ext_field("timestamp")
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| {
                format!(
                    "get earliest message store time succeeded but timestamp missing/invalid, remark: {:?}",
                    response.remark
                )
            })
    }

    /// Java: `MQClientAPIImpl#searchOffset`（832-855 行，任务名 searchOffsetByTimestamp）
    ///
    /// SEARCH_OFFSET_BY_TIMESTAMP + SearchOffsetRequestHeader{topic, queueId, timestamp} →
    /// SearchOffsetResponseHeader{offset}（extFields `"offset"`）。语义同上。
    pub fn search_offset_by_timestamp(
        &self,
        topic: &str,
        queue_id: i32,
        timestamp: i64,
    ) -> Result<i64, String> {
        let mut request = RemotingCommand::create_request(RequestCode::SearchOffsetByTimestamp);
        request.set_ext_field("topic", topic);
        request.set_ext_field("queueId", &queue_id.to_string());
        request.set_ext_field("timestamp", &timestamp.to_string());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "search offset failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        response
            .get_ext_field("offset")
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| {
                format!(
                    "search offset succeeded but offset missing/invalid, remark: {:?}",
                    response.remark
                )
            })
    }

    /// Java: `MQClientAPIImpl#viewMessage`（806-830 行）
    ///
    /// VIEW_MESSAGE_BY_ID + ViewMessageRequestHeader{offset}（物理位点）→
    /// body 为单条 `MessageDecoder.encode` 字节；Java
    /// `MessageDecoder.clientDecode(byteBuffer, true)` 还原，此处经既有
    /// `MessageDecoder::decode` + `MessageExt::from_decoded` 还原
    /// （与 `pull_message` 的逐条还原同构）。
    /// - SUCCESS + 可解码 body → MessageExt；空 body/解码失败/其他码 → Err。
    pub fn view_message(&self, phy_offset: i64) -> Result<MessageExt, String> {
        let mut request = RemotingCommand::create_request(RequestCode::ViewMessageById);
        request.set_ext_field("offset", &phy_offset.to_string());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "view message failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(ref body) if !body.is_empty() => {
                match crate::common::message::MessageDecoder::decode(body) {
                    Some(dm) => Ok(MessageExt::from_decoded(&dm)),
                    None => Err(format!(
                        "view message body decode failed, code={}, remark={:?}",
                        response.code, response.remark
                    )),
                }
            }
            _ => Err(format!(
                "view message failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#queryMessage`（1072-1083 行，任务名 queryMessageByKey）
    ///
    /// QUERY_MESSAGE + QueryMessageRequestHeader{topic, key, maxNum,
    /// beginTimestamp, endTimestamp} + 附加 ext（键为 `MixAll` 常量
    /// `UNIQUE_MSG_QUERY_FLAG` 的**值** `"_UNIQUE_KEY_QUERY"`，MixAll.java:80，
    /// 服务端 `QueryMessageProcessor` 以同值读取；值为
    /// `isUnqiueKey.toString()` 即 `"true"/"false"`，拼写沿 Java 原文）。
    /// 偏差：Java 为 `invokeAsync + InvokeCallback` 异步形态；std-only 无回调
    /// 机制，此处同步返回 `QueryMessageResponseBody` 原始 JSON 体（调用方自行解析）。
    /// - SUCCESS → 原始体字节；其他码 → Err。
    pub fn query_message_by_key(
        &self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin_timestamp: i64,
        end_timestamp: i64,
        unique_key: bool,
    ) -> Result<Vec<u8>, String> {
        let mut request = RemotingCommand::create_request(RequestCode::QueryMessage);
        request.set_ext_field("topic", topic);
        request.set_ext_field("key", key);
        request.set_ext_field("maxNum", &max_num.to_string());
        request.set_ext_field("beginTimestamp", &begin_timestamp.to_string());
        request.set_ext_field("endTimestamp", &end_timestamp.to_string());
        request.set_ext_field("_UNIQUE_KEY_QUERY", &unique_key.to_string());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "query message failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => Ok(body),
            _ => Err(format!(
                "query message failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#getTopicStatsInfo`（1175-1195 行）
    ///
    /// GET_TOPIC_STATS_INFO + GetTopicStatsInfoRequestHeader{topic} →
    /// `TopicStatsTable.decode(body)`。偏差：`TopicStatsTable`（offsetTable:
    /// MessageQueue→TopicOffset 嵌套结构）尚未移植，此处同步返回原始 JSON 体
    /// 字节（Java 的 decode 只是 fastjson 反序列化，线字节即所得）。
    /// - SUCCESS → 原始体字节；其他码 → Err。
    pub fn get_topic_stats_info(&self, topic: &str) -> Result<Vec<u8>, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetTopicStatsInfo);
        request.set_ext_field("topic", topic);
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get topic stats info failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => Ok(body),
            _ => Err(format!(
                "get topic stats info failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#getConsumeStats`（1197-1225 行，双重载合一）
    ///
    /// GET_CONSUME_STATS + GetConsumeStatsRequestHeader{consumerGroup, topic} →
    /// `ConsumeStats.decode(body)`。`topic=None` 对应 Java 单参重载
    /// （`getConsumeStats(addr, group, timeout)` 转调双参 `topic=null`；
    /// Java 自定义头 null 字段不进 extFields，此处同样省略 `topic` 键）。
    /// 偏差：`ConsumeStats`（offsetTable: MessageQueue→OffsetWrapper）尚未移植，
    /// 同步返回原始 JSON 体字节。
    /// - SUCCESS → 原始体字节；其他码 → Err。
    pub fn get_consume_stats(
        &self,
        consumer_group: &str,
        topic: Option<&str>,
    ) -> Result<Vec<u8>, String> {
        let mut request = RemotingCommand::create_request(RequestCode::GetConsumeStats);
        request.set_ext_field("consumerGroup", consumer_group);
        if let Some(t) = topic {
            request.set_ext_field("topic", t);
        }
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "get consume stats failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        match response.body {
            Some(body) if !body.is_empty() => Ok(body),
            _ => Err(format!(
                "get consume stats failed, code={}, remark={:?}: empty body",
                response.code, response.remark
            )),
        }
    }

    /// Java: `MQClientAPIImpl#createTopic`（271-298 行）
    ///
    /// UPDATE_AND_CREATE_TOPIC + CreateTopicRequestHeader{topic, defaultTopic,
    /// readQueueNums, writeQueueNums, perm, topicFilterType, topicSysFlag, order}
    /// （`order` 布尔按 Java `isOrder()` 的 ext 写出惯例为 `"true"/"false"`）。
    /// - SUCCESS → Ok；其他码 → Err（Java throw MQClientException）。
    pub fn create_topic(
        &self,
        topic: &str,
        default_topic: &str,
        read_queue_nums: i32,
        write_queue_nums: i32,
        perm: i32,
        topic_filter_type: &str,
        topic_sys_flag: i32,
        order: bool,
    ) -> Result<(), String> {
        let mut request = RemotingCommand::create_request(RequestCode::UpdateAndCreateTopic);
        request.set_ext_field("topic", topic);
        request.set_ext_field("defaultTopic", default_topic);
        request.set_ext_field("readQueueNums", &read_queue_nums.to_string());
        request.set_ext_field("writeQueueNums", &write_queue_nums.to_string());
        request.set_ext_field("perm", &perm.to_string());
        request.set_ext_field("topicFilterType", topic_filter_type);
        request.set_ext_field("topicSysFlag", &topic_sys_flag.to_string());
        request.set_ext_field("order", &order.to_string());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "create topic failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }

    /// Java: `MQClientAPIImpl#createSubscriptionGroup`（248-269 行）
    ///
    /// UPDATE_AND_CREATE_SUBSCRIPTIONGROUP + 空 header +
    /// `RemotingSerializable.encode(subscriptionGroupConfig)` 体。
    /// 偏差：`SubscriptionGroupConfig` 结构体尚未移植，此处取调用方预编码的
    /// JSON 体（`config_json`，即 Java `encode()` 产出的 fastjson 字节的文本形态），
    /// 线字节由调用方保证与 Java 一致。
    /// - SUCCESS → Ok；其他码 → Err（Java throw MQClientException）。
    pub fn create_subscription_group(&self, config_json: &str) -> Result<(), String> {
        // Java: createRequestCommand(UPDATE_AND_CREATE_SUBSCRIPTIONGROUP, null) + setBody(encode(config))
        let mut request =
            RemotingCommand::create_request(RequestCode::UpdateAndCreateSubscriptionGroup);
        request.body = Some(config_json.as_bytes().to_vec());
        let response = self.invoke_sync_request(request)?;
        if response.code != ResponseCode::Success as i32 {
            return Err(format!(
                "create subscription group failed, code={}, remark={:?}",
                response.code, response.remark
            ));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// B8 JSON 小件 —— LockBatch 体编解码 + 响应侧最小解析（无 serde 依赖）
// ---------------------------------------------------------------------------

/// fastjson 字符串转义（与 `broker::client_manager` 同源，见 B8 全局偏差 3）。
fn json_escape_into(buf: &mut Vec<u8>, s: &str) {
    for c in s.chars() {
        match c {
            '"' => buf.extend_from_slice(b"\\\""),
            '\\' => buf.extend_from_slice(b"\\\\"),
            '\u{08}' => buf.extend_from_slice(b"\\b"),
            '\u{09}' => buf.extend_from_slice(b"\\t"),
            '\u{0A}' => buf.extend_from_slice(b"\\n"),
            '\u{0C}' => buf.extend_from_slice(b"\\f"),
            '\u{0D}' => buf.extend_from_slice(b"\\r"),
            c if (c as u32) < 0x20 || (c as u32) == 0x7F => {
                buf.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes())
            }
            _ => {
                let mut tmp = [0u8; 4];
                buf.extend_from_slice(c.encode_utf8(&mut tmp).as_bytes());
            }
        }
    }
}

/// Java: `LockBatchRequestBody#encode` / `UnlockBatchRequestBody#encode`
/// （`{"consumerGroup","clientId","mqSet":[{"topic","brokerName","queueId"}]}`）。
fn encode_lock_batch_body(
    consumer_group: &str,
    client_id: &str,
    mqs: &[MessageQueue],
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64 + mqs.len() * 64);
    buf.extend_from_slice(b"{\"consumerGroup\":\"");
    json_escape_into(&mut buf, consumer_group);
    buf.extend_from_slice(b"\",\"clientId\":\"");
    json_escape_into(&mut buf, client_id);
    buf.extend_from_slice(b"\",\"mqSet\":[");
    for (i, mq) in mqs.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        buf.extend_from_slice(b"{\"topic\":\"");
        json_escape_into(&mut buf, &mq.topic);
        buf.extend_from_slice(b"\",\"brokerName\":\"");
        json_escape_into(&mut buf, &mq.broker_name);
        buf.extend_from_slice(b"\",\"queueId\":");
        buf.extend_from_slice(mq.queue_id.to_string().as_bytes());
        buf.extend_from_slice(b"}");
    }
    buf.extend_from_slice(b"]}");
    buf
}

/// 最小 JSON 游标：对象键查找 + 字符串数组 / MQ 数组解析（容忍紧凑串内外空白、
/// 键序任意、未知字段跳过；转义还原与编码侧对称）。
struct JsonCursor<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> JsonCursor<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, pos: 0 }
    }

    fn err(&self, msg: &str) -> String {
        format!("{} (at byte {})", msg, self.pos)
    }

    fn skip_ws(&mut self) {
        while self.pos < self.b.len() && (self.b[self.pos] as char).is_whitespace() {
            self.pos += 1;
        }
    }

    fn expect(&mut self, c: u8) -> Result<(), String> {
        self.skip_ws();
        if self.b.get(self.pos) == Some(&c) {
            self.pos += 1;
            Ok(())
        } else {
            Err(self.err(&format!("expect '{}'", c as char)))
        }
    }

    fn parse_string(&mut self) -> Result<String, String> {
        self.skip_ws();
        if self.b.get(self.pos) != Some(&b'"') {
            return Err(self.err("expect string"));
        }
        self.pos += 1;
        let mut out = String::new();
        loop {
            let c = *self.b.get(self.pos).ok_or_else(|| self.err("string truncated"))?;
            self.pos += 1;
            match c {
                b'"' => return Ok(out),
                b'\\' => {
                    let e = *self.b.get(self.pos).ok_or_else(|| self.err("escape truncated"))?;
                    self.pos += 1;
                    match e {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{08}'),
                        b'f' => out.push('\u{0C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            if self.pos + 4 > self.b.len() {
                                return Err(self.err("\\u truncated"));
                            }
                            let hex = std::str::from_utf8(&self.b[self.pos..self.pos + 4])
                                .map_err(|_| self.err("\\u not utf8"))?;
                            let code = u32::from_str_radix(hex, 16)
                                .map_err(|_| self.err("\\u illegal"))?;
                            self.pos += 4;
                            out.push(char::from_u32(code).ok_or_else(|| self.err("\\u bad code"))?);
                        }
                        _ => return Err(self.err("unknown escape")),
                    }
                }
                _ => {
                    // UTF-8 多字节按首字节长度整体推进
                    let width = if c < 0x80 {
                        1
                    } else if c >> 5 == 0b110 {
                        2
                    } else if c >> 4 == 0b1110 {
                        3
                    } else if c >> 3 == 0b11110 {
                        4
                    } else {
                        return Err(self.err("bad utf8"));
                    };
                    let start = self.pos - 1;
                    if start + width > self.b.len() {
                        return Err(self.err("string truncated"));
                    }
                    let s = std::str::from_utf8(&self.b[start..start + width])
                        .map_err(|_| self.err("bad utf8"))?;
                    // 多字节字符一次消费全部字节（否则后续延续字节被误判）
                    self.pos = start + width;
                    out.push_str(s);
                }
            }
        }
    }

    fn parse_i64(&mut self) -> Result<i64, String> {
        self.skip_ws();
        let start = self.pos;
        if self.b.get(self.pos) == Some(&b'-') {
            self.pos += 1;
        }
        let digits = self.pos;
        while self.pos < self.b.len() && self.b[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        if self.pos == digits {
            return Err(self.err("expect number"));
        }
        std::str::from_utf8(&self.b[start..self.pos])
            .map_err(|_| self.err("number not utf8"))?
            .parse::<i64>()
            .map_err(|_| self.err("number overflow"))
    }

    /// 跳过任意 JSON 值（对象/数组/字符串/数字/字面量），用于未知字段。
    fn skip_value(&mut self) -> Result<(), String> {
        self.skip_ws();
        match self.b.get(self.pos) {
            Some(b'"') => {
                self.parse_string()?;
                Ok(())
            }
            Some(b'{') => {
                self.pos += 1;
                self.skip_ws();
                if self.b.get(self.pos) == Some(&b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.parse_string()?;
                    self.expect(b':')?;
                    self.skip_value()?;
                    self.skip_ws();
                    match self.b.get(self.pos) {
                        Some(b',') => {
                            self.pos += 1;
                        }
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(self.err("object separator")),
                    }
                }
            }
            Some(b'[') => {
                self.pos += 1;
                self.skip_ws();
                if self.b.get(self.pos) == Some(&b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_value()?;
                    self.skip_ws();
                    match self.b.get(self.pos) {
                        Some(b',') => {
                            self.pos += 1;
                        }
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(self.err("array separator")),
                    }
                }
            }
            Some(c) if *c == b'-' || c.is_ascii_digit() => {
                self.parse_i64()?;
                // 小数/指数形态不在本协议出现，遇到即报错（线格式偏差可感知）
                self.skip_ws();
                if matches!(self.b.get(self.pos), Some(b'.') | Some(b'e') | Some(b'E')) {
                    return Err(self.err("float not supported"));
                }
                Ok(())
            }
            _ => {
                // true/false/null
                for lit in ["true", "false", "null"] {
                    if self.b.len() >= self.pos + lit.len()
                        && &self.b[self.pos..self.pos + lit.len()] == lit.as_bytes()
                    {
                        self.pos += lit.len();
                        return Ok(());
                    }
                }
                Err(self.err("unknown value"))
            }
        }
    }

    /// 顶层 `{"<key>":[...]}` 中定位数组值起点（键缺失 → Err）。
    fn seek_array_key(&mut self, key: &str) -> Result<(), String> {
        self.expect(b'{')?;
        loop {
            self.skip_ws();
            if self.b.get(self.pos) == Some(&b'}') {
                return Err(format!("key '{}' not found", key));
            }
            let k = self.parse_string()?;
            self.expect(b':')?;
            if k == key {
                self.skip_ws();
                if self.b.get(self.pos) != Some(&b'[') {
                    return Err(self.err("key value not array"));
                }
                self.pos += 1; // 消费 '['，调用方逐元素解析
                return Ok(());
            }
            self.skip_value()?;
            self.skip_ws();
            match self.b.get(self.pos) {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => return Err(format!("key '{}' not found", key)),
                _ => return Err(self.err("object separator")),
            }
        }
    }
}

/// 解析 `{"<key>":["s",...]}`（Java `GetConsumerListByGroupResponseBody` 形态）。
fn parse_json_string_array(body: &[u8], key: &str) -> Result<Vec<String>, String> {
    let mut cur = JsonCursor::new(body);
    cur.seek_array_key(key)?;
    let mut out = Vec::new();
    cur.skip_ws();
    if cur.b.get(cur.pos) == Some(&b']') {
        return Ok(out);
    }
    loop {
        out.push(cur.parse_string()?);
        cur.skip_ws();
        match cur.b.get(cur.pos) {
            Some(b',') => {
                cur.pos += 1;
            }
            Some(b']') => {
                return Ok(out);
            }
            _ => return Err(cur.err("array separator")),
        }
    }
}

/// 解析 `{"<key>":[{"topic","brokerName","queueId"}]}`（Java
/// `LockBatchResponseBody{lockOKMQSet}` 形态；未知字段跳过，缺键/类型错 → Err）。
fn parse_mq_array(body: &[u8], key: &str) -> Result<Vec<MessageQueue>, String> {
    let mut cur = JsonCursor::new(body);
    cur.seek_array_key(key)?;
    let mut out = Vec::new();
    cur.skip_ws();
    if cur.b.get(cur.pos) == Some(&b']') {
        return Ok(out);
    }
    loop {
        cur.expect(b'{')?;
        let (mut topic, mut broker_name, mut queue_id) = (None, None, None);
        cur.skip_ws();
        if cur.b.get(cur.pos) != Some(&b'}') {
            loop {
                let k = cur.parse_string()?;
                cur.expect(b':')?;
                match k.as_str() {
                    "topic" => topic = Some(cur.parse_string()?),
                    "brokerName" => broker_name = Some(cur.parse_string()?),
                    "queueId" => queue_id = Some(cur.parse_i64()?),
                    _ => cur.skip_value()?,
                }
                cur.skip_ws();
                match cur.b.get(cur.pos) {
                    Some(b',') => {
                        cur.pos += 1;
                    }
                    Some(b'}') => break,
                    _ => return Err(cur.err("object separator")),
                }
            }
        }
        cur.expect(b'}')?;
        let topic = topic.ok_or_else(|| cur.err("mq missing topic"))?;
        let broker_name = broker_name.ok_or_else(|| cur.err("mq missing brokerName"))?;
        let qid = queue_id.ok_or_else(|| cur.err("mq missing queueId"))?;
        let queue_id = i32::try_from(qid).map_err(|_| cur.err("queueId overflow"))?;
        out.push(MessageQueue {
            topic,
            broker_name,
            queue_id,
        });
        cur.skip_ws();
        match cur.b.get(cur.pos) {
            Some(b',') => {
                cur.pos += 1;
            }
            Some(b']') => {
                return Ok(out);
            }
            _ => return Err(cur.err("array separator")),
        }
    }
}

// ---------------------------------------------------------------------------
// 异步发送 + processSendResponse —— 对齐 MQClientAPIImpl#sendMessageAsync /
// onExceptionImpl / processSendResponse
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.client.producer.SendCallback` —— 异步发送回调。
pub trait SendCallback: Send + Sync {
    /// Java: `onSuccess(SendResult)`（异常吞掉，见 `AsyncSendAttempt`）。
    fn on_success(&self, send_result: SendResult);
    /// Java: `onException(Throwable)`（异常吞掉）。
    fn on_exception(&self, err: String);
}

/// Java: `org.apache.rocketmq.client.hook.SendMessageContext` —— hook 上下文。
///
/// 偏差：Java 侧还带 `producer/DefaultMQProducerImpl/message` 引用；
/// 此处仅保留 hook 可观察的最小字段（topic/归属/结果二选一）。
#[derive(Debug, Clone)]
pub struct SendMessageContext {
    /// 发送 topic（去命名空间前的值；Java: `message.getTopic()`）。
    pub topic: String,
    /// 本次尝试的 broker（Java: 归属 `messageQueue.getBrokerName()`）。
    pub broker_name: String,
    /// 本次尝试的地址（Java: `brokerAddr`，日志用）。
    pub broker_addr: String,
    /// 成功时为结果（Java: `context.setSendResult(sendResult)`）。
    pub send_result: Option<SendResult>,
    /// 失败时为原因（Java: `context.setException(e)`）。
    pub exception: Option<String>,
}

/// Java: `org.apache.rocketmq.client.hook.SendMessageHook` —— `hookAfter`。
///
/// 对齐 `DefaultMQProducerImpl#executeSendMessageHookAfter`（成功/失败都触发）。
pub trait SendMessageHook: Send + Sync {
    fn hook_after(&self, ctx: &mut SendMessageContext);
}

/// `send_message_async` 的可选项（Java 递归携带的 `topicPublishInfo/instance/
/// producer/context` 等价物，打包为一次克隆进后台线程的配置）。
pub struct AsyncSendOptions {
    /// Java: `retryTimesWhenSendFailed`（`DefaultMQProducer` 默认 2）。
    /// 注意与 Java 同名参数的含义一致：**重试次数**（`onExceptionImpl` 中
    /// `times.incrementAndGet() <= timesTotal` 才重试，总尝试 = 1 + 该值）。
    pub retry_times_when_send_failed: u32,
    /// Java: `timeoutMillis`（每次尝试扣减已耗，`timeout - cost` 往下传）。
    pub timeout_ms: u64,
    /// Java: `TopicPublishInfo.messageQueueList` —— 换队列重选的候选集；
    /// 为空则固定同一 broker 重试（Java `topicPublishInfo == null` 分支）。
    pub queues: Vec<MessageQueue>,
    /// Java: `instance.findBrokerAddressInPublish(brokerName)` —— broker 名
    /// 到地址的解析；返回 `None` 则沿用上次地址（偏差见 `send_message_async`）。
    pub resolve_addr: Arc<dyn Fn(&str) -> Option<String> + Send + Sync>,
    /// Java: `producer.updateFaultItem(brokerName, rt, isolation)` —— 延迟容错
    /// 钩子；`None` 即不记录。
    pub fault_hook: Option<Arc<dyn Fn(&str, u64, bool) + Send + Sync>>,
    /// Java: `context.getProducer().executeSendMessageHookAfter(context)`。
    pub send_hook: Option<Arc<dyn SendMessageHook>>,
}

/// `send_message_async` 后台线程共享态（`Arc` 持有，跨重试尝试共享计数器）。
struct AsyncSendShared {
    topic: String,
    body: Vec<u8>,
    properties: String,
    flag: i32,
    namespace: String,
    default_addr: String,
    timeout_ms: u64,
    retry_times: u32,
    queues: Vec<MessageQueue>,
    resolve_addr: Arc<dyn Fn(&str) -> Option<String> + Send + Sync>,
    fault_hook: Option<Arc<dyn Fn(&str, u64, bool) + Send + Sync>>,
    send_hook: Option<Arc<dyn SendMessageHook>>,
    callback: Option<Arc<dyn SendCallback>>,
    /// Java: `AtomicInteger times`（`sendMessageAsync` 543 行传入的计数器）。
    times: AtomicUsize,
    /// 重选队列的轮询下标（Java: `TopicPublishInfo.sendWhichQueue`）。
    round_robin: AtomicUsize,
    /// Java: 外层 `beginStartTime`（超时扣减基准）。
    begin: Instant,
}

impl AsyncSendShared {
    /// 地址解析：`resolve(broker)` 命中则用，否则沿用上次地址。
    fn resolve(&self, last_addr: &str, broker_name: &str) -> String {
        (self.resolve_addr)(broker_name)
            .unwrap_or_else(|| last_addr.to_string())
    }

    /// `updateFaultItem` 透出（`None` 即 no-op）。
    fn fault(&self, broker_name: &str, rt_ms: u64, isolation: bool) {
        if let Some(hook) = &self.fault_hook {
            hook(broker_name, rt_ms, isolation);
        }
    }

    /// `executeSendMessageHookAfter` 透出（`None` 即 no-op；hook 抛 panic
    /// 也被吞掉，与 Java `catch (Throwable){}` 同构，永不破坏发送路径）。
    fn hook_after(&self, ctx: &mut SendMessageContext) {
        if let Some(hook) = &self.send_hook {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook.hook_after(ctx);
            }));
        }
    }
}

/// 单次尝试态（每次重试新建；`times` 等计数器经 `shared` 共享）。
///
/// 对齐 `sendMessageAsync(addr, brokerName, msg, timeoutMillis, request,
/// sendCallback, topicPublishInfo, instance, retryTimesWhenSendFailed, times,
/// context, producer)` 一次调用：`operationComplete` 即 Java
/// `InvokeCallback` 匿名类（525-583 行）。
struct AsyncSendAttempt {
    shared: Arc<AsyncSendShared>,
    /// 本次尝试的目标队列（`MessageQueue` 归属；`queue_id` 入请求头）。
    queue: MessageQueue,
    /// 本次尝试的目标地址。
    addr: String,
    /// 本次尝试开始时刻（fault RT 口径：Java
    /// `System.currentTimeMillis() - responseFuture.getBeginTimestamp()`）。
    attempt_begin: Instant,
}

impl AsyncSendAttempt {
    /// 发起本次尝试：常驻通道探针 → `invoke_async`（opaque 由其覆盖）。
    ///
    /// 建连同步失败时直接走 `operation_complete(Err(Connect))`
    /// （Java: `sendMessageAsync` 同步抛 `RemotingConnectException` 即被
    /// `onExceptionImpl` 的 try/catch 捕获，见 617-620 行）。
    fn dispatch(&self) {
        let request = MQClientAPIImpl::build_send_request(
            &self.shared.topic,
            self.queue.queue_id,
            &self.shared.body,
            &self.shared.properties,
            self.shared.flag,
        );
        let remain = self
            .shared
            .timeout_ms
            .saturating_sub(self.shared.begin.elapsed().as_millis() as u64);
        match ensure_cached_channel(&self.addr) {
            Ok(_) => {
                let next = Self {
                    shared: Arc::clone(&self.shared),
                    queue: self.queue.clone(),
                    addr: self.addr.clone(),
                    attempt_begin: Instant::now(),
                };
                // 会师注记：`invoke_async` 为关联函数（`net.rs` 回调执行器版），
                // 建连检查经 `ensure_cached_channel` 前置（常驻通道不断连；
                // Java 同步抛 Connect 口径）。
                RemotingClient::invoke_async(&self.addr, request, remain, Arc::new(next));
            }
            Err(e) => {
                self.on_exception(InvokeError::Connect(e.to_string()));
            }
        }
    }

    /// Java: `onExceptionImpl`（586-641 行）。
    ///
    /// `tmp = times.incrementAndGet()`；`needRetry && tmp <= retryTimes` 则
    /// 换队列重选 + 地址重解析后递归（`request.setOpaque(newRequestId)` 由
    /// `invoke_async` 按次覆盖，等价），否则 `hookAfter(exception)` +
    /// `onException`（`callback == None` 时到此停止，偏差见方法文档）。
    fn on_exception_impl(&self, need_retry: bool, err: String) {
        let tmp = self.shared.times.fetch_add(1, Ordering::SeqCst) + 1;
        if need_retry && (tmp as u64) <= self.shared.retry_times as u64 {
            let last_broker = self.queue.broker_name.as_str();
            let queue = select_retry_queue(
                &self.shared.queues,
                last_broker,
                &self.shared.round_robin,
            )
            .unwrap_or_else(|| self.queue.clone());
            let addr = self.shared.resolve(&self.addr, &queue.broker_name);
            let next = Self {
                shared: Arc::clone(&self.shared),
                queue,
                addr,
                attempt_begin: Instant::now(),
            };
            next.dispatch();
            return;
        }
        let mut ctx = SendMessageContext {
            topic: self.shared.topic.clone(),
            broker_name: self.queue.broker_name.clone(),
            broker_addr: self.addr.clone(),
            send_result: None,
            exception: Some(err.clone()),
        };
        self.shared.hook_after(&mut ctx);
        if let Some(callback) = &self.shared.callback {
            // Java: try { sendCallback.onException(e); } catch (Exception ignored) {}
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                callback.on_exception(err);
            }));
        }
    }
}

impl InvokeCallback for AsyncSendAttempt {
    /// Java: `operationComplete(ResponseFuture)` 成功分支（527-564 行）。
    ///
    /// 会师注记：按 `net.rs` 两路回调形态拆分 —— 成功走本方法，
    /// 超时/传输失败走 [`InvokeCallback::on_exception`]（下）。
    fn on_success(&self, response: RemotingCommand) {
        let rt_ms = self.attempt_begin.elapsed().as_millis() as u64;
        // Java: null == sendCallback && response != null → 仅 process +
        // hookAfter + updateFaultItem(false)，失败吞掉（530-543 行）
        if self.shared.callback.is_none() {
            let processed =
                decode_send_response(
                    &self.queue.broker_name,
                    &self.shared.topic,
                    &self.shared.namespace,
                    &response,
                );
            let mut ctx = SendMessageContext {
                topic: self.shared.topic.clone(),
                broker_name: self.queue.broker_name.clone(),
                broker_addr: self.addr.clone(),
                send_result: processed.ok(),
                exception: None,
            };
            self.shared.hook_after(&mut ctx);
            self.shared.fault(&self.queue.broker_name, rt_ms, false);
            return;
        }
        match decode_send_response(
            &self.queue.broker_name,
            &self.shared.topic,
            &self.shared.namespace,
            &response,
        ) {
            Ok(send_result) => {
                let mut ctx = SendMessageContext {
                    topic: self.shared.topic.clone(),
                    broker_name: self.queue.broker_name.clone(),
                    broker_addr: self.addr.clone(),
                    send_result: Some(send_result.clone()),
                    exception: None,
                };
                self.shared.hook_after(&mut ctx);
                if let Some(callback) = &self.shared.callback {
                    // Java: try { sendCallback.onSuccess(sendResult); }
                    // catch (Throwable e) {}（554-557 行）
                    let _ = std::panic::catch_unwind(
                        std::panic::AssertUnwindSafe(|| {
                            callback.on_success(
                                ctx.send_result.clone().expect("刚装配"),
                            );
                        }),
                    );
                }
                self.shared.fault(&self.queue.broker_name, rt_ms, false);
            }
            Err(e) => {
                // Java: processSendResponse 抛错 → updateFaultItem(true) +
                // onExceptionImpl(needRetry=false)（560-564 行）
                self.shared.fault(&self.queue.broker_name, rt_ms, true);
                self.on_exception_impl(false, e);
            }
        }
    }

    /// Java: `operationComplete(ResponseFuture)` 失败分支（566-580 行）。
    ///
    /// `response == null` → `updateFaultItem(true)`，按三态进
    /// `onExceptionImpl(needRetry=true)`。文案口径均由 `InvokeError#Display`
    /// 承载（Connect/SendRequest → "send request failed"，Timeout →
    /// "wait response timeout"，其余 → "unknown reason"，见 `net.rs`）。
    fn on_exception(&self, err: InvokeError) {
        let rt_ms = self.attempt_begin.elapsed().as_millis() as u64;
        self.shared.fault(&self.queue.broker_name, rt_ms, true);
        self.on_exception_impl(true, err.to_string());
    }
}

/// Java: `producer.selectOneMessageQueue(topicPublishInfo, lastBrokerName)`
/// （`MQFaultStrategy` 未启用容错时的纯轮询避让口径，
/// 见 `producer.rs#plain_select_avoid`）。
///
/// 在候选中轮询并避开 `last_broker`；全命中/表空时退化为：非空则纯轮询首个，
/// 空表返回 `None`（调用方沿用原队列，Java `topicPublishInfo == null` 分支）。
fn select_retry_queue(
    queues: &[MessageQueue],
    last_broker: &str,
    round_robin: &AtomicUsize,
) -> Option<MessageQueue> {
    if queues.is_empty() {
        return None;
    }
    let index = round_robin.fetch_add(1, Ordering::SeqCst);
    for i in 0..queues.len() {
        let pos = index.wrapping_add(i) % queues.len();
        if queues[pos].broker_name != last_broker {
            return Some(queues[pos].clone());
        }
    }
    let pos = round_robin.fetch_add(1, Ordering::SeqCst) % queues.len();
    Some(queues[pos].clone())
}

/// `processSendResponse` 的无 `self` 内核（`send_message` 与异步完成回调共用；
/// `namespace` 由调用方传入——同步为 `self.namespace`，异步为共享态快照）。
fn decode_send_response(
    broker_name: &str,
    msg_topic: &str,
    namespace: &str,
    response: &RemotingCommand,
) -> Result<SendResult, String> {
    // Java: switch (response.getCode())（650-670 行）
    let send_status = match response.code {
        c if c == ResponseCode::Success as i32 => SendStatus::SendOk,
        c if c == ResponseCode::FlushDiskTimeout as i32 => SendStatus::FlushDiskTimeout,
        c if c == ResponseCode::FlushSlaveTimeout as i32 => SendStatus::FlushSlaveTimeout,
        c if c == ResponseCode::SlaveNotAvailable as i32 => SendStatus::SlaveNotAvailable,
        // Java: default → throw new MQBrokerException(code, remark, addr)
        c => {
            return Err(format!(
                "send message failed, broker={}, code={}, remark={:?}",
                broker_name, c, response.remark
            ));
        }
    };
    // Java: (SendMessageResponseHeader) response.decodeCommandCustomHeader(...)
    // （672-673 行）—— broker 侧回填见 `broker/processor.rs` 发送应答。
    let queue_id = response
        .get_ext_field("queueId")
        .and_then(|s| s.parse::<i32>().ok())
        .unwrap_or(0);
    let queue_offset = response
        .get_ext_field("queueOffset")
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);
    // Java: reset Topic without namespace（675-679 行）
    let topic = strip_namespace(msg_topic, namespace);
    // Java: new MessageQueue(topic, brokerName, responseHeader.getQueueId())（681 行）
    // + new SendResult(sendStatus, uniqMsgId, msgId, messageQueue, queueOffset)（691 行）
    // + regionId/traceOn 回填（693-706 行；`processSendResponse:693-705`）：
    // region 取应答 `MSG_REGION`，缺/空回落 `MixAll.DEFAULT_TRACE_REGION_ID`；
    // 仅 `TRACE_SWITCH == "false"` 时 traceOn=false，其余恒 true。
    let broker_msg_id = response.get_ext_field("msgId").unwrap_or("").to_string();
    let region = response
        .get_ext_field(crate::common::message::message_const::PROPERTY_MSG_REGION)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| crate::common::mix_all::DEFAULT_TRACE_REGION_ID.to_string());
    let trace_on = response
        .get_ext_field(crate::common::message::message_const::PROPERTY_TRACE_SWITCH)
        .map(|s| s != "false")
        .unwrap_or(true);
    Ok(SendResult {
        send_status,
        // 偏差：解码器无原消息（Java `getUniqID(msg)` 取 `UNIQ_KEY` 属性），
        // `msg_id` 沿用既有口径（broker 回传 `msgId`，与本文件同步实现一致）；
        // `offset_msg_id` 即该值（Java 691 行 `responseHeader.getMsgId()` 槽位）。
        msg_id: broker_msg_id.clone(),
        message_queue_topic: topic,
        // Java 681 行 `brokerName` 即请求上下文的 broker（调用方传入）。
        message_queue_broker_name: broker_name.to_string(),
        message_queue_id: queue_id,
        queue_offset,
        // remoting 头无 commitLog 位点（`msgLogOffset` 为历史键，缺省 0；
        // 与本文件既有同步实现一致）。
        queue_commit_log_offset: response
            .get_ext_field("msgLogOffset")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0),
        region_id: Some(region),
        trace_on,
        offset_msg_id: broker_msg_id,
    })
}

/// Java: `NamespaceUtil.withoutNamespace(topic, namespace)` —— 仅当 topic 形如
/// `namespace%topic`（前缀精确等于 namespace）时剥离，否则原样返回；
/// namespace 或 topic 为空时直接返回 topic。
fn strip_namespace(topic: &str, namespace: &str) -> String {
    if namespace.is_empty() || topic.is_empty() {
        return topic.to_string();
    }
    let prefix = format!("{}%", namespace);
    match topic.strip_prefix(prefix.as_str()) {
        Some(rest) => rest.to_string(),
        None => topic.to_string(),
    }
}

// ---------------------------------------------------------------------------
// EndTransactionSender —— 对齐 MQClientAPIImpl#endTransactionOneway
// ---------------------------------------------------------------------------

/// 37 发射口（Java: MQClientAPIImpl#endTransactionOneway 经 remotingClient.invokeOneway(addr, request, 3000) 发出）。
/// 生产走常驻通道；单测注入 Fake（见 client::transaction 测试）。
pub trait EndTransactionSender: Send + Sync {
    fn end_transaction_oneway(
        &self,
        broker_addr: &str,
        header: &EndTransactionRequestHeader,
        remark: Option<&str>,
    ) -> Result<(), String>;
}

/// 生产发送口：常驻 per-address 通道 `cached_invoke_oneway(broker_addr, …)`。
/// Java 的 timeoutMillis=3000 在 std-only 无对应（非阻塞许可门 + 阻塞写出；
/// 成功复用不断连，失败摘除，见 `remoting::net` 注）——偏差已注。
pub struct TcpEndTransactionSender;

impl EndTransactionSender for TcpEndTransactionSender {
    fn end_transaction_oneway(
        &self,
        broker_addr: &str,
        header: &EndTransactionRequestHeader,
        remark: Option<&str>,
    ) -> Result<(), String> {
        // Java: createRequestCommand(END_TRANSACTION, header) + setRemark(remark)
        let mut request = RemotingCommand::create_request(RequestCode::EndTransaction);
        for (k, v) in header.to_ext_fields() {
            request.set_ext_field(&k, &v);
        }
        request.remark = remark.map(|s| s.to_string());
        // Java: remotingClient.invokeOneway(addr, request, 3000)
        // （cached 通道内 mark_oneway，见 net.rs）
        cached_invoke_oneway(broker_addr, request, 0).map_err(|e| e.to_string())
    }
}

/// Arc 转发（TransactionMQProducer 以 Arc<dyn EndTransactionSender> 持有；与 broker2client.rs 的 CheckSender 转发同构）。
impl<T: EndTransactionSender + ?Sized> EndTransactionSender for std::sync::Arc<T> {
    fn end_transaction_oneway(
        &self,
        broker_addr: &str,
        header: &EndTransactionRequestHeader,
        remark: Option<&str>,
    ) -> Result<(), String> {
        (**self).end_transaction_oneway(broker_addr, header, remark)
    }
}

#[cfg(test)]
mod tests {    use super::*;
    use crate::namesrv::kvconfig::KVConfigManager;
    use crate::namesrv::processor::{
        namesrv_request_processor, NamesrvConfiguration, NamesrvControllerConfig,
        NamesrvRequestContext,
    };
    use crate::namesrv::route::RouteInfoManager;
    use crate::remoting::net::{ProcessorFn, RemotingServer};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// 测试 ctx（kv 落盘走独占 temp 文件，互不干扰）。
    fn test_ctx() -> NamesrvRequestContext {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut p = std::env::temp_dir();
        p.push(format!(
            "arookieofcMQ-kvctx-client-{}-{}.json",
            std::process::id(),
            n
        ));
        let _ = std::fs::remove_file(&p);
        let controller_config = NamesrvControllerConfig {
            config_store_path: format!(
                "{}-client-{}-{}.properties",
                std::env::temp_dir().join("arookieofc-nsconfig").to_string_lossy(),
                std::process::id(),
                n
            ),
            ..NamesrvControllerConfig::java_defaults()
        };
        NamesrvRequestContext {
            route_info_manager: Arc::new(RouteInfoManager::new()),
            kv_config_manager: Arc::new(KVConfigManager::new(
                p.to_string_lossy().into_owned(),
            )),
            configuration: Arc::new(NamesrvConfiguration::new(&controller_config)),
            order_message_enable: false,
        }
    }

    /// 协议契约联测：namesrv 处理器编码的路由 body 能被
    /// MQClientAPIImpl 侧的 TopicRouteData::decode_body 完整还原。
    /// （TCP 双进程链路见 main.rs 三进程演示。）
    #[test]
    fn route_body_encode_decode_contract() {
        let ctx = test_ctx();
        let mut reg = RemotingCommand::create_request(RequestCode::RegisterBroker);
        reg.set_ext_field("clusterName", "DefaultCluster");
        reg.set_ext_field("brokerName", "broker-a");
        reg.set_ext_field("brokerAddr", "127.0.0.1:10911");
        reg.set_ext_field("brokerId", "0");
        reg.set_ext_field("topicConfigList", "TopicTest:4:4");
        assert_eq!(
            namesrv_request_processor(&ctx, &reg).code,
            ResponseCode::Success as i32
        );

        let mut q = RemotingCommand::create_request(RequestCode::GetTopicRouteInfo);
        q.set_ext_field("topic", "TopicTest");
        let resp = namesrv_request_processor(&ctx, &q);
        let body = resp.body.expect("route body must exist");

        let route = TopicRouteData::decode_body(&body).expect("decode must succeed");
        assert_eq!(route.queue_datas.len(), 1);
        assert_eq!(route.queue_datas[0].broker_name, "broker-a");
        assert_eq!(route.queue_datas[0].read_queue_nums, 4);
        assert_eq!(route.queue_datas[0].write_queue_nums, 4);
        assert_eq!(route.queue_datas[0].perm, 6);
        assert_eq!(route.broker_datas.len(), 1);
        assert_eq!(route.broker_datas[0].cluster, "DefaultCluster");
        assert_eq!(
            route.broker_datas[0].broker_addrs.get(&0).unwrap(),
            "127.0.0.1:10911"
        );
    }

    /// http_tiny.rs `serve_once` 同款（fetchNameServerAddr 测试用；返回
    /// join 句柄——第二轮 fetch 前回收监听端口保证快速拒绝）。
    fn serve_once(resp_body: &'static str) -> (String, std::thread::JoinHandle<()>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut req_bytes = Vec::new();
            let mut buf = [0u8; 1024];
            loop {
                let n = s.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                req_bytes.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&req_bytes).to_string();
                if let Some(hdr_end) = text.find("\r\n\r\n") {
                    let mut want = hdr_end + 4;
                    for line in text[..hdr_end].lines().skip(1) {
                        if let Some(v) = line.strip_prefix("Content-Length:") {
                            want += v.trim().parse::<usize>().unwrap_or(0);
                            break;
                        }
                    }
                    if req_bytes.len() >= want {
                        break;
                    }
                }
            }
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            let _ = s.write_all(resp.as_bytes());
        });
        (format!("http://{}", addr), h)
    }

    // Java: MQClientAPIImpl.java:189 —— 构造面：topAddressing **带** unitName
    //（区别于 broker 侧 :63 无参）；nameSrvAddr 缓存初值 null。
    #[test]
    fn client_api_ctor_faces() {
        let api = MQClientAPIImpl::new("127.0.0.1:9876").expect("connect must succeed");
        assert_eq!(api.top_addressing.get_ns_addr(), None);
        assert_eq!(api.name_srv_addr, None);
        // Java: new TopAddressing(MixAll.getWSAddr(), clientConfig.getUnitName())
        // —— unitName 源自 ClientConfig（默认 null → Rust None）。此处 new()
        // 无 unitName 参（本仓 ClientConfig 未建模 unitName，缺省 None 同 Java
        // 默认构造面）。
        assert_eq!(api.addr, "127.0.0.1:9876");
    }

    // Java: fetchNameServerAddr（:217-231）——首取新地址 → 更新 + 缓存推进 +
    // 返回新串；目标 addr 随之切到新地址（remoting 侧退化单元素表）。
    #[test]
    fn client_fetch_name_server_addr_updates_and_caches() {
        let (url, h) = serve_once("10.10.0.1:9876\r\n");
        let mut api = MQClientAPIImpl::new("127.0.0.1:9876").expect("connect must succeed");
        // 地址服务器指向本地测试监听（Java 装配面 MixAll.getWSAddr() 由
        // 配置可换源；测试以显式替换对齐）。
        api.top_addressing = TopAddressing::new(&url);
        let first = api.fetch_name_server_addr();
        assert_eq!(first.as_deref(), Some("10.10.0.1:9876"));
        assert_eq!(api.name_srv_addr.as_deref(), first.as_deref());
        // remoting 侧：addr（单元素 namesrv 表）切换为新地址（Java
        // updateNameServerAddressList 落表同义，std-only 单目标退化）。
        assert_eq!(api.addr, "10.10.0.1:9876");
        // 回收监听端口 → 第二轮 fetch 连接被拒 → 异常路返缓存。
        h.join().unwrap();
        let second = api.fetch_name_server_addr();
        assert_eq!(second.as_deref(), Some("10.10.0.1:9876"));
    }

    // Java: fetchNameServerAddr 失败路（:231 行 return nameSrvAddr）。
    #[test]
    fn client_fetch_name_server_addr_failure_returns_cache() {
        let mut api = MQClientAPIImpl::new("127.0.0.1:9876").expect("connect must succeed");
        // 无地址服务器（保留端口必拒）→ fetch None → 返回缓存（null）。
        api.top_addressing = TopAddressing::new("http://127.0.0.1:1/rocketmq/nsaddr");
        assert_eq!(api.fetch_name_server_addr(), None);
        assert_eq!(api.name_srv_addr, None);
        api.name_srv_addr = Some("stale:9876".to_string());
        assert_eq!(api.fetch_name_server_addr().as_deref(), Some("stale:9876"));
        assert_eq!(api.addr, "127.0.0.1:9876", "失败不切目标");
    }

    // Java: updateNameServerAddressList（:233-238 split(";")）——单元素表
    // 判定退化：取 `;` 首段为目标；同值不重设。
    #[test]
    fn client_update_name_server_address_list_split() {
        let mut api = MQClientAPIImpl::new("a:1").expect("connect must succeed");
        api.update_name_server_address_list("b:2;c:3");
        assert_eq!(api.addr, "b:2");
        // 同首值 → 不重设（addr 保持）。
        api.update_name_server_address_list("b:2;d:4");
        assert_eq!(api.addr, "b:2");
    }

    /// 行格式解错的防御：非 Q/B 行首 → Err
    #[test]
    fn decode_body_rejects_garbage() {
        assert!(TopicRouteData::decode_body(b"X\x01garbage\n").is_err());
        // Q 行字段不足 → 忽略该行（不炸），解析结果为空
        let ok = TopicRouteData::decode_body(b"Q\x01only-two").unwrap();
        assert!(ok.queue_datas.is_empty());
    }

    /// 协议契约联测：namesrv 的 GET_ALL_TOPIC_LIST / GET_TOPICS_BY_CLUSTER
    /// 处理器编码的 TopicList JSON body 可被客户端侧对称还原（Java: TopicList.decode）。
    #[test]
    fn topic_list_body_contract() {
        let ctx = test_ctx();
        let mut reg = RemotingCommand::create_request(RequestCode::RegisterBroker);
        reg.set_ext_field("clusterName", "DefaultCluster");
        reg.set_ext_field("brokerName", "broker-a");
        reg.set_ext_field("brokerAddr", "127.0.0.1:10911");
        reg.set_ext_field("brokerId", "0");
        reg.set_ext_field("topicConfigList", "TopicTest:4:4,OrderTopic:2:2");
        assert_eq!(
            namesrv_request_processor(&ctx, &reg).code,
            ResponseCode::Success as i32
        );

        // 全量列表
        let all = RemotingCommand::create_request(RequestCode::GetAllTopicList);
        let resp = namesrv_request_processor(&ctx, &all);
        let body = resp.body.unwrap();
        let topics = parse_topic_list_body(&body);
        assert_eq!(
            topics,
            vec!["OrderTopic".to_string(), "TopicTest".to_string()]
        );

        // 按集群
        let mut by = RemotingCommand::create_request(RequestCode::GetTopicsByCluster);
        by.set_ext_field("cluster", "DefaultCluster");
        let resp2 = namesrv_request_processor(&ctx, &by);
        let topics2 = parse_topic_list_body(&resp2.body.unwrap());
        assert_eq!(topics2, vec!["OrderTopic".to_string(), "TopicTest".to_string()]);

        // 未知集群 → 空列表（Java: clusterAddrTable.get(null cluster) NPE 被 catch）
        let mut none = RemotingCommand::create_request(RequestCode::GetTopicsByCluster);
        none.set_ext_field("cluster", "NoCluster");
        let resp3 = namesrv_request_processor(&ctx, &none);
        assert!(parse_topic_list_body(&resp3.body.unwrap()).is_empty());
    }

    /// 与 MQClientAPIImpl#get_topic_list_from_name_server 同构
    /// （Java: TopicList.decode；namesrv 侧 TopicList.encode JSON）。
    fn parse_topic_list_body(body: &[u8]) -> Vec<String> {
        TopicList::decode(body).map(|l| l.topic_list).unwrap_or_default()
    }

    /// isReply 切码：`MSG_TYPE=reply` → 325 + V2 短字段头；
    /// 普通消息 → 10 + 长字段头（`MQClientAPIImpl#sendMessage` L440-475）。
    #[test]
    fn send_request_code_switches_on_reply_flag() {
        use crate::common::message::encode_properties;
        use std::collections::HashMap;
        // 普通消息：code 10，长字段头
        let plain = MQClientAPIImpl::build_send_request("T", 0, b"b", "", 0);
        assert_eq!(plain.code, RequestCode::SendMessage as i32);
        assert_eq!(plain.get_ext_field("topic"), Some("T"));
        // 回执消息：code 325，短字段头 a/b/e/f/g/h/i
        let mut props = HashMap::new();
        props.insert(
            message_const::PROPERTY_MESSAGE_TYPE.to_string(),
            mix_all::REPLY_MESSAGE_FLAG.to_string(),
        );
        let enc = String::from_utf8(encode_properties(&props)).unwrap();
        let reply = MQClientAPIImpl::build_send_request("RT", 3, b"rb", &enc, 7);
        assert_eq!(reply.code, RequestCode::SendReplyMessageV2 as i32);
        assert_eq!(reply.get_ext_field("a"), Some("default-producer"));
        assert_eq!(reply.get_ext_field("b"), Some("RT"));
        assert_eq!(reply.get_ext_field("e"), Some("3"));
        assert_eq!(reply.get_ext_field("f"), Some("0"));
        assert_eq!(reply.get_ext_field("g"), Some("0"));
        assert_eq!(reply.get_ext_field("h"), Some("7"));
        assert_eq!(reply.get_ext_field("i"), Some(enc.as_str()));
        assert_eq!(reply.body, Some(b"rb".to_vec()));
        // 其他 MSG_TYPE 取值不切码
        let mut other = HashMap::new();
        other.insert(
            message_const::PROPERTY_MESSAGE_TYPE.to_string(),
            "normal".to_string(),
        );
        let enc2 = String::from_utf8(encode_properties(&other)).unwrap();
        let normal = MQClientAPIImpl::build_send_request("T", 0, b"b", &enc2, 0);
        assert_eq!(normal.code, RequestCode::SendMessage as i32);
    }

    /// 37 回环：TcpEndTransactionSender 发出的 oneway 帧 code/extFields/remark
    /// 与 Java endTransactionOneway（END_TRANSACTION + header 反射装配 +
    /// setRemark + invokeOneway）一致。
    #[test]
    fn end_transaction_oneway_wire_properties() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        server.register_processor(
            RequestCode::EndTransaction,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        );
        std::thread::spawn(move || {
            server.run();
        });

        // Java: endTransaction(producerGroup, tranStateTableOffset, commitLogOffset,
        // commitOrRollback, fromTransactionCheck=false, transactionId, msgId)
        let header = EndTransactionRequestHeader::new(
            "PG_TX",
            5,
            100,
            crate::common::message::message_sys_flag::TRANSACTION_COMMIT_TYPE,
            false,
            "tx-1",
            "msg-1",
        );
        TcpEndTransactionSender
            .end_transaction_oneway(&addr, &header, Some("r"))
            .expect("oneway send must succeed");

        // oneway 无回包：轮询捕获（10s 超时）。
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if !captured.lock().unwrap().is_empty() || std::time::Instant::now() > deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1, "server must capture exactly one END_TRANSACTION frame");
        let cmd = &got[0];
        // Java: RequestCode.END_TRANSACTION = 37
        assert_eq!(cmd.code, RequestCode::EndTransaction as i32);
        assert_eq!(cmd.code, 37);
        assert_eq!(cmd.get_ext_field("producerGroup"), Some("PG_TX"));
        assert_eq!(cmd.get_ext_field("tranStateTableOffset"), Some("5"));
        assert_eq!(cmd.get_ext_field("commitLogOffset"), Some("100"));
        assert_eq!(cmd.get_ext_field("commitOrRollback"), Some("8"));
        assert_eq!(cmd.get_ext_field("fromTransactionCheck"), Some("false"));
        assert_eq!(cmd.get_ext_field("transactionId"), Some("tx-1"));
        assert_eq!(cmd.get_ext_field("msgId"), Some("msg-1"));
        assert_eq!(cmd.remark.as_deref(), Some("r"));
    }

    /// Task D: query_consumer_offset 对 fake broker 的往返 ——
    /// Java `MQClientAPIImpl#queryConsumerOffset`（957-979 行）+ broker
    /// `ConsumerManageProcessor#queryConsumerOffset`（offset 经 extFields "offset"，
    /// 无记录 QUERY_NOT_FOUND + "V3_0_6_SNAPSHOT" remark，见 client_manager.rs）。
    #[test]
    fn query_consumer_offset_round_trip() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        server.register_processor(
            RequestCode::QueryConsumerOffset,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                // queueId=0 有进度 → SUCCESS + offset；其余 → QUERY_NOT_FOUND
                if cmd.get_ext_field("queueId") == Some("0") {
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    resp.set_ext_field("offset", "12345");
                    resp
                } else {
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::QueryNotFound, cmd.opaque);
                    resp.remark = Some(
                        "Not found, V3_0_6_SNAPSHOT maybe this group consumer boot first".into(),
                    );
                    resp
                }
            }),
        );
        std::thread::spawn(move || {
            server.run();
        });

        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        // Java: QueryConsumerOffsetRequestHeader{consumerGroup, topic, queueId}
        assert_eq!(
            api.query_consumer_offset("group-a", "TopicTest", 0)
                .expect("query must succeed"),
            Some(12345)
        );
        assert_eq!(
            api.query_consumer_offset("group-a", "TopicTest", 7)
                .expect("not-found must map to None"),
            None
        );
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 2, "two QUERY_CONSUMER_OFFSET frames expected");
        for cmd in got.iter() {
            assert_eq!(cmd.code, RequestCode::QueryConsumerOffset as i32);
            assert_eq!(cmd.code, 14);
            assert_eq!(cmd.get_ext_field("consumerGroup"), Some("group-a"));
            assert_eq!(cmd.get_ext_field("topic"), Some("TopicTest"));
        }
    }

    /// Task D: heartbeat 以 body 字节发送 HeartbeatData JSON
    /// （Java `sendHearbeat` 1015-1033 行：null header + setBody(encode)），
    /// 同时保留 clientId + clientAddr ext（broker Task C 偏差：heartBeat 读 extFields）。
    #[test]
    fn heartbeat_sends_body_bytes() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        server.register_processor(
            RequestCode::HeartBeat,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        );
        std::thread::spawn(move || {
            server.run();
        });

        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let body = r#"{"clientId":"c1","producerData":[],"consumerData":[]}"#;
        api.heartbeat("c1", body).expect("heartbeat must succeed");

        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1, "server must capture exactly one HEART_BEAT frame");
        let cmd = &got[0];
        // Java: RequestCode.HEART_BEAT = 34
        assert_eq!(cmd.code, RequestCode::HeartBeat as i32);
        assert_eq!(cmd.code, 34);
        assert_eq!(cmd.get_ext_field("clientId"), Some("c1"));
        assert_eq!(cmd.get_ext_field("clientAddr"), Some("c1"));
        assert_eq!(cmd.body.as_deref(), Some(body.as_bytes()));
    }

    // ---------------- B8 管理查询口 fake-server 往返 ----------------

    /// 起 fake broker：按码注册处理器，后台 accept，返回地址。
    fn spawn_fake(processors: Vec<(RequestCode, ProcessorFn)>) -> String {
        let server = Arc::new(RemotingServer::bind("127.0.0.1:0").unwrap());
        let addr = server.local_addr().unwrap().to_string();
        for (code, f) in processors {
            server.register_processor(code, f);
        }
        std::thread::spawn(move || {
            server.run();
        });
        addr
    }

    /// oneway 捕获轮询（server 不回包，客户端发完即返，服务端处理有延迟）。
    fn wait_captured(captured: &Mutex<Vec<RemotingCommand>>, want: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if captured.lock().unwrap().len() >= want
                || std::time::Instant::now() > deadline
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// B8: getConsumerIdListByGroup —— fake 回 JSON 体（含转义 id），
    /// 客户端按 JSON 还原；SYSTEM_ERROR → Err。
    /// （Java `MQClientAPIImpl#getConsumerIdListByGroup` 881-906 行；
    /// 体 `{"consumerIdList":[...]}`，A3 服务端已切 JSON。）
    #[test]
    fn b8_consumer_id_list_round_trip() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::GetConsumerListByGroup,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                if cmd.get_ext_field("consumerGroup") == Some("missing") {
                    return RemotingCommand::create_response(
                        ResponseCode::SystemError,
                        cmd.opaque,
                    );
                }
                let mut resp = RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                // 含转义字符，覆盖 fastjson 转义还原路径
                resp.body = Some(
                    "{\"consumerIdList\":[\"192.168.0.1@1#a\\\"b\",\"c2\"]}"
                        .as_bytes()
                        .to_vec(),
                );
                resp
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let ids = api
            .get_consumer_id_list_by_group("group-a")
            .expect("list must succeed");
        assert_eq!(ids, vec!["192.168.0.1@1#a\"b".to_string(), "c2".to_string()]);
        assert!(api.get_consumer_id_list_by_group("missing").is_err());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 2);
        for cmd in got.iter() {
            assert_eq!(cmd.code, RequestCode::GetConsumerListByGroup as i32);
            assert_eq!(cmd.code, 38);
        }
        assert_eq!(got[0].get_ext_field("consumerGroup"), Some("group-a"));
    }

    /// B8: consumerSendMessageBack —— 6 头字段线格式；非 SUCCESS → Err。
    /// （Java `MQClientAPIImpl#consumerSendMessageBack` 1094-1124 行；
    /// 回退落点 `%RETRY%<group>` 由 broker 侧组装。）
    #[test]
    fn b8_send_message_back_round_trip() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::ConsumerSendMsgBack,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                if cmd.get_ext_field("originMsgId") == Some("bad") {
                    let mut e =
                        RemotingCommand::create_response(ResponseCode::ServiceNotAvailable, cmd.opaque);
                    e.remark = Some("no retry".into());
                    return e;
                }
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        api.consumer_send_message_back("group-a", "TopicTest", 777, 3, "msg-1", 16)
            .expect("send back must succeed");
        assert!(api
            .consumer_send_message_back("group-a", "TopicTest", 777, 3, "bad", 16)
            .is_err());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 2);
        let cmd = &got[0];
        assert_eq!(cmd.code, RequestCode::ConsumerSendMsgBack as i32);
        assert_eq!(cmd.code, 36);
        assert_eq!(cmd.get_ext_field("group"), Some("group-a"));
        assert_eq!(cmd.get_ext_field("originTopic"), Some("TopicTest"));
        assert_eq!(cmd.get_ext_field("offset"), Some("777"));
        assert_eq!(cmd.get_ext_field("delayLevel"), Some("3"));
        assert_eq!(cmd.get_ext_field("originMsgId"), Some("msg-1"));
        assert_eq!(cmd.get_ext_field("maxReconsumeTimes"), Some("16"));
    }

    /// B8: lockBatchMQ / unlockBatchMQ —— 体 JSON 编解码 + oneway 分支。
    /// （Java `MQClientAPIImpl#lockBatchMQ` 1126-1146 行 /
    /// `unlockBatchMQ` 1148-1173 行；顺序消费抢锁。）
    #[test]
    fn b8_lock_unlock_round_trip() {
        let locked: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let unlocked: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let l2 = Arc::clone(&locked);
        let u2 = Arc::clone(&unlocked);
        let addr = spawn_fake(vec![
            (
                RequestCode::LockBatchMq,
                Arc::new(move |cmd: &RemotingCommand| {
                    l2.lock().unwrap().push(cmd.clone());
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    // 只授出第 1 个队列（抢锁部分成功语义）
                    resp.body = Some(
                        "{\"lockOKMQSet\":[{\"topic\":\"T\",\"brokerName\":\"b-a\",\"queueId\":1}]}"
                            .as_bytes()
                            .to_vec(),
                    );
                    resp
                }),
            ),
            (
                RequestCode::UnlockBatchMq,
                Arc::new(move |cmd: &RemotingCommand| {
                    u2.lock().unwrap().push(cmd.clone());
                    RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
                }),
            ),
        ]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let mqs = vec![
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "b-a".to_string(),
                queue_id: 0,
            },
            MessageQueue {
                topic: "T".to_string(),
                broker_name: "b-a".to_string(),
                queue_id: 1,
            },
        ];
        let ok = api
            .lock_batch_mq("group-a", "cid-a", &mqs)
            .expect("lock must succeed");
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0].queue_id, 1);
        assert_eq!(ok[0].broker_name, "b-a");
        // 请求体验出 LockBatchRequestBody 三键
        let body = String::from_utf8(locked.lock().unwrap()[0].body.clone().unwrap()).unwrap();
        assert!(body.contains("\"consumerGroup\":\"group-a\""), "{}", body);
        assert!(body.contains("\"clientId\":\"cid-a\""), "{}", body);
        assert!(body.contains("\"mqSet\":[{"), "{}", body);
        assert_eq!(locked.lock().unwrap()[0].code, 41);

        api.unlock_batch_mq("group-a", "cid-a", &mqs, false)
            .expect("sync unlock must succeed");
        api.unlock_batch_mq("group-a", "cid-a", &mqs, true)
            .expect("oneway unlock must succeed");
        wait_captured(&unlocked, 2);
        let got = unlocked.lock().unwrap();
        assert_eq!(got.len(), 2, "sync + oneway 各一帧");
        for cmd in got.iter() {
            assert_eq!(cmd.code, 42);
        }
    }

    /// B8: updateConsumerOffsetOneway —— oneway 无回包，服务端收到 4 头字段。
    /// （Java `MQClientAPIImpl#updateConsumerOffsetOneway` 1002-1011 行。）
    #[test]
    fn b8_update_offset_oneway() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::UpdateConsumerOffset,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        api.update_consumer_offset_oneway("g", "T", 2, 900)
            .expect("oneway must succeed");
        wait_captured(&captured, 1);
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].code, 15);
        assert_eq!(got[0].get_ext_field("consumerGroup"), Some("g"));
        assert_eq!(got[0].get_ext_field("topic"), Some("T"));
        assert_eq!(got[0].get_ext_field("queueId"), Some("2"));
        assert_eq!(got[0].get_ext_field("commitOffset"), Some("900"));
    }

    /// B8: getMaxOffset / getMinOffset / searchOffsetByTimestamp —— ext `offset`
    /// 回传；缺失 offset → Err；非 SUCCESS → Err。
    /// （Java 857-879 / 908-930 / 832-855 行。）
    #[test]
    fn b8_max_min_search_offsets() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let mk = |offset: Option<&'static str>| {
            let c = Arc::clone(&cloned);
            Arc::new(move |cmd: &RemotingCommand| {
                c.lock().unwrap().push(cmd.clone());
                let mut resp = RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                if let Some(o) = offset {
                    resp.set_ext_field("offset", o);
                }
                resp
            }) as ProcessorFn
        };
        let addr = spawn_fake(vec![
            (RequestCode::GetMaxOffset, mk(Some("1000"))),
            (RequestCode::GetMinOffset, mk(Some("0"))),
            (RequestCode::SearchOffsetByTimestamp, mk(None)),
        ]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        assert_eq!(api.get_max_offset("T", 0).expect("max"), 1000);
        assert_eq!(api.get_min_offset("T", 0).expect("min"), 0);
        assert!(api.search_offset_by_timestamp("T", 0, 1700000000000).is_err());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].code, 30);
        assert_eq!(got[0].get_ext_field("topic"), Some("T"));
        assert_eq!(got[0].get_ext_field("queueId"), Some("0"));
        assert_eq!(got[1].code, 31);
        assert_eq!(got[2].code, 29);
        assert_eq!(
            got[2].get_ext_field("timestamp"),
            Some("1700000000000")
        );
    }

    /// B8: viewMessage —— fake 回单条 encode 体，客户端还原 MessageExt。
    /// （Java `MQClientAPIImpl#viewMessage` 806-830 行；空体/坏体 → Err。）
    #[test]
    fn b8_view_message_round_trip() {
        use std::net::SocketAddrV4;
        let born: SocketAddrV4 = "127.0.0.1:10911".parse().unwrap();
        let ext = MessageExt::new("TopicTest", b"hello-view".to_vec(), born);
        let body = crate::common::message::MessageDecoder::encode(
            &crate::common::message::MessageExtBrokerInner::from_ext(ext),
        );
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::ViewMessageById,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                if cmd.get_ext_field("offset") == Some("-1") {
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    resp.body = Some(b"not-a-message".to_vec());
                    return resp;
                }
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                resp.body = Some(body.clone());
                resp
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let msg = api.view_message(12345).expect("view must succeed");
        assert_eq!(msg.message.topic, "TopicTest");
        assert_eq!(msg.message.body, b"hello-view");
        assert!(api.view_message(-1).is_err(), "坏体须解码失败");
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].code, 33);
        assert_eq!(got[0].get_ext_field("offset"), Some("12345"));
    }

    /// B8: queryMessageByKey —— 头 5 字段 + `_UNIQUE_KEY_QUERY` 附加 ext；
    /// 体透传（Java `queryMessage` 1072-1083 行为异步回调，此处同步返原始体，
    /// 见方法偏差注）。
    #[test]
    fn b8_query_message_round_trip() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::QueryMessage,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                let mut resp = RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                resp.body = Some("{\"indexLastUpdatePhyoffset\":0}".as_bytes().to_vec());
                resp
            }),
        )]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let raw = api
            .query_message_by_key("T", "k1", 32, 1000, 2000, true)
            .expect("query must succeed");
        assert_eq!(raw, "{\"indexLastUpdatePhyoffset\":0}".as_bytes());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1);
        let cmd = &got[0];
        assert_eq!(cmd.code, 12);
        assert_eq!(cmd.get_ext_field("topic"), Some("T"));
        assert_eq!(cmd.get_ext_field("key"), Some("k1"));
        assert_eq!(cmd.get_ext_field("maxNum"), Some("32"));
        assert_eq!(cmd.get_ext_field("beginTimestamp"), Some("1000"));
        assert_eq!(cmd.get_ext_field("endTimestamp"), Some("2000"));
        // Java: ext 键为 MixAll.UNIQUE_MSG_QUERY_FLAG 的值 "_UNIQUE_KEY_QUERY"
        // （MixAll.java:80；QueryMessageProcessor 以同值读取）
        assert_eq!(cmd.get_ext_field("_UNIQUE_KEY_QUERY"), Some("true"));
    }

    /// B8: getTopicStatsInfo / getConsumeStats —— 原始 JSON 体透传
    /// （`TopicStatsTable`/`ConsumeStats` 结构体未移植，见方法偏差注）；
    /// consumeStats 无 topic 重载省略 `topic` 键（Java null 字段不进 ext）。
    /// （Java 1175-1195 / 1197-1225 行。）
    #[test]
    fn b8_stats_passthrough() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let c1 = Arc::clone(&captured);
        let c2 = Arc::clone(&captured);
        let addr = spawn_fake(vec![
            (
                RequestCode::GetTopicStatsInfo,
                Arc::new(move |cmd: &RemotingCommand| {
                    c1.lock().unwrap().push(cmd.clone());
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    resp.body = Some("{\"offsetTable\":{}}".as_bytes().to_vec());
                    resp
                }),
            ),
            (
                RequestCode::GetConsumeStats,
                Arc::new(move |cmd: &RemotingCommand| {
                    c2.lock().unwrap().push(cmd.clone());
                    let mut resp =
                        RemotingCommand::create_response(ResponseCode::Success, cmd.opaque);
                    if cmd.get_ext_field("topic").is_some() {
                        resp.body = Some("{\"offsetTable\":{},\"topic\":\"T\"}".as_bytes().to_vec());
                    } else {
                        resp.body = Some("{\"offsetTable\":{}}".as_bytes().to_vec());
                    }
                    resp
                }),
            ),
        ]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let stats = api.get_topic_stats_info("T").expect("stats must succeed");
        assert_eq!(stats, "{\"offsetTable\":{}}".as_bytes());
        let all = api.get_consume_stats("g", None).expect("all must succeed");
        assert_eq!(all, "{\"offsetTable\":{}}".as_bytes());
        let one = api.get_consume_stats("g", Some("T")).expect("one must succeed");
        assert_eq!(one, "{\"offsetTable\":{},\"topic\":\"T\"}".as_bytes());
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].code, 202);
        assert_eq!(got[0].get_ext_field("topic"), Some("T"));
        assert_eq!(got[1].code, 208);
        assert_eq!(got[1].get_ext_field("consumerGroup"), Some("g"));
        assert_eq!(got[1].get_ext_field("topic"), None);
        assert_eq!(got[2].get_ext_field("topic"), Some("T"));
    }

    /// B8: createTopic / createSubscriptionGroup —— 8 头字段 + JSON 体；
    /// 非 SUCCESS → Err。
    /// （Java `createTopic` 271-298 行 / `createSubscriptionGroup` 248-269 行。）
    #[test]
    fn b8_create_topic_and_group() {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let c1 = Arc::clone(&captured);
        let c2 = Arc::clone(&captured);
        let addr = spawn_fake(vec![
            (
                RequestCode::UpdateAndCreateTopic,
                Arc::new(move |cmd: &RemotingCommand| {
                    c1.lock().unwrap().push(cmd.clone());
                    if cmd.get_ext_field("topic") == Some("BadTopic") {
                        return RemotingCommand::create_response(
                            ResponseCode::NoPermission,
                            cmd.opaque,
                        );
                    }
                    RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
                }),
            ),
            (
                RequestCode::UpdateAndCreateSubscriptionGroup,
                Arc::new(move |cmd: &RemotingCommand| {
                    c2.lock().unwrap().push(cmd.clone());
                    RemotingCommand::create_response(ResponseCode::Success, cmd.opaque)
                }),
            ),
        ]);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        api.create_topic("TopicTest", "TBW102", 4, 4, 6, "SINGLE_TAG", 0, false)
            .expect("create topic must succeed");
        assert!(api
            .create_topic("BadTopic", "TBW102", 4, 4, 6, "SINGLE_TAG", 0, false)
            .is_err());
        let cfg = "{\"groupName\":\"group-a\",\"consumeEnable\":true}";
        api.create_subscription_group(cfg)
            .expect("create group must succeed");
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 3);
        let create = &got[0];
        assert_eq!(create.code, 17);
        assert_eq!(create.get_ext_field("topic"), Some("TopicTest"));
        assert_eq!(create.get_ext_field("defaultTopic"), Some("TBW102"));
        assert_eq!(create.get_ext_field("readQueueNums"), Some("4"));
        assert_eq!(create.get_ext_field("writeQueueNums"), Some("4"));
        assert_eq!(create.get_ext_field("perm"), Some("6"));
        assert_eq!(create.get_ext_field("topicFilterType"), Some("SINGLE_TAG"));
        assert_eq!(create.get_ext_field("topicSysFlag"), Some("0"));
        assert_eq!(create.get_ext_field("order"), Some("false"));
        let group = &got[2];
        assert_eq!(group.code, 200);
        assert!(group.ext_fields.get("topic").is_none(), "建订阅组无自定义头");
        assert_eq!(group.body.as_deref(), Some(cfg.as_bytes()));
    }

    /// B8 JSON 小件边角：转义对称、未知字段跳过、缺键/非法 → Err。
    #[test]
    fn b8_json_helpers_edge() {
        // 转义往返（含引号/反斜杠/控制符/分隔符原文输出）
        let mqs = vec![MessageQueue {
            topic: "T\"\\\n".to_string(),
            broker_name: "b/é".to_string(),
            queue_id: -1,
        }];
        let body = encode_lock_batch_body("g", "c", &mqs);
        let back = parse_mq_array(&body, "mqSet").expect("round trip must succeed");
        assert_eq!(back, mqs);
        // 未知字段跳过 + 空白/键序容忍
        let with_extra =
            " { \"other\" : [1,{\"a\":null}], \"lockOKMQSet\" : [ { \"queueId\" : 7 , \"extra\" : true , \"topic\" : \"T\" , \"brokerName\" : \"b\" } ] } ";
        let got = parse_mq_array(with_extra.as_bytes(), "lockOKMQSet").expect("tolerant parse");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].queue_id, 7);
        // 缺键 → Err
        assert!(parse_json_string_array(b"{\"other\":[]}", "consumerIdList").is_err());
        assert!(parse_mq_array(b"{\"mqSet\":[]}", "lockOKMQSet").is_err());
        // 非法 JSON → Err
        assert!(parse_json_string_array(b"{oops", "consumerIdList").is_err());
        assert!(parse_mq_array(b"{\"mqSet\":[{\"topic\":1}]}", "mqSet").is_err());
    }

    // ---------------- C2 异步发送 / oneway / 回码映射 ----------------

    /// SEND_MESSAGE fake：回指定码 + msgId/queueId/queueOffset 头，捕获请求帧。
    fn spawn_send_fake(
        code: ResponseCode,
    ) -> (String, Arc<Mutex<Vec<RemotingCommand>>>) {
        let captured: Arc<Mutex<Vec<RemotingCommand>>> = Arc::new(Mutex::new(Vec::new()));
        let cloned = Arc::clone(&captured);
        let addr = spawn_fake(vec![(
            RequestCode::SendMessage,
            Arc::new(move |cmd: &RemotingCommand| {
                cloned.lock().unwrap().push(cmd.clone());
                let mut resp =
                    RemotingCommand::create_response(code, cmd.opaque);
                resp.set_ext_field("msgId", "MID-7");
                resp.set_ext_field("queueId", "5");
                resp.set_ext_field("queueOffset", "42");
                resp
            }),
        )]);
        (addr, captured)
    }

    fn send_resp(code: ResponseCode) -> RemotingCommand {
        let mut r = RemotingCommand::create_response(code, 1);
        r.set_ext_field("msgId", "MID-7");
        r.set_ext_field("queueId", "5");
        r.set_ext_field("queueOffset", "42");
        r
    }

    /// 占一个端口后释放，得到大概率无监听的地址（建连被拒/超时）。
    fn dead_addr() -> String {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        drop(probe);
        addr
    }

    /// 轮询等待异步回调（`wait_captured` 的条件版）。
    fn wait_until(desc: &str, mut cond: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !cond() {
            if std::time::Instant::now() > deadline {
                panic!("超时等待: {}", desc);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// C2-1: `send_message_oneway` —— 请求帧字段齐（Java ONEWAY 分支只发不收）。
    #[test]
    fn c2_send_message_oneway_frame_shape() {
        let (addr, captured) = spawn_send_fake(ResponseCode::Success);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        api.send_message_oneway("TopicTest", 2, b"hi", "k=v", 0)
            .expect("oneway must succeed");
        wait_captured(&captured, 1);
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1);
        let req = &got[0];
        assert_eq!(req.code, RequestCode::SendMessage as i32);
        assert!(req.is_oneway(), "oneway 帧须置位");
        assert_eq!(req.get_ext_field("topic"), Some("TopicTest"));
        assert_eq!(req.get_ext_field("queueId"), Some("2"));
        assert_eq!(req.get_ext_field("properties"), Some("k=v"));
        assert_eq!(req.get_ext_field("flag"), Some("0"));
        assert_eq!(req.body.as_deref(), Some(&b"hi"[..]));
    }

    /// C2-2: `process_send_response` 回码 → `SendStatus` 全映射
    /// （Java `processSendResponse` switch，643-670 行）。
    #[test]
    fn c2_process_send_response_status_mapping() {
        let (addr, _) = spawn_send_fake(ResponseCode::Success);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let cases = vec![
            (ResponseCode::Success, Some(SendStatus::SendOk)),
            (
                ResponseCode::FlushDiskTimeout,
                Some(SendStatus::FlushDiskTimeout),
            ),
            (
                ResponseCode::FlushSlaveTimeout,
                Some(SendStatus::FlushSlaveTimeout),
            ),
            (
                ResponseCode::SlaveNotAvailable,
                Some(SendStatus::SlaveNotAvailable),
            ),
        ];
        for (code, want) in cases {
            let r = api
                .process_send_response("broker-a", "T", &send_resp(code))
                .expect("映射码必须 Ok");
            assert_eq!(r.send_status, want.unwrap(), "code {:?}", code);
            assert_eq!(r.message_queue_id, 5, "queueId 取自响应头而非请求");
            assert_eq!(r.queue_offset, 42);
            assert_eq!(r.msg_id, "MID-7");
        }
        // 非映射码 → Err（Java: throw MQBrokerException(code, remark, addr)）
        for code in [
            ResponseCode::SystemError,
            ResponseCode::MessageIllegal,
            ResponseCode::ServiceNotAvailable,
            ResponseCode::TopicNotExist,
        ] {
            let err = api
                .process_send_response("broker-a", "T", &send_resp(code))
                .expect_err("非映射码必须 Err");
            assert!(
                err.contains(&(code as i32).to_string()),
                "错误串须带回码，实际: {}",
                err
            );
            assert!(err.contains("broker-a"), "错误串须带 broker，实际: {}", err);
        }
    }

    /// C2-3: 响应头解码 + `MessageQueue` 组装 + namespace 剥离
    /// （Java 672-681 行）。
    #[test]
    fn c2_process_send_response_namespace_and_header() {
        let (addr, _) = spawn_send_fake(ResponseCode::Success);
        let mut api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        // 无命名空间：原样
        let r = api
            .process_send_response("broker-a", "TopicTest", &send_resp(ResponseCode::Success))
            .unwrap();
        assert_eq!(r.message_queue_topic, "TopicTest");
        // 命名空间精确前缀剥离
        api.set_namespace("NS1");
        let r = api
            .process_send_response("broker-a", "NS1%TopicTest", &send_resp(ResponseCode::Success))
            .unwrap();
        assert_eq!(r.message_queue_topic, "TopicTest");
        // 前缀不一致 → 不剥离
        let r = api
            .process_send_response(
                "broker-a",
                "OTHER%TopicTest",
                &send_resp(ResponseCode::Success),
            )
            .unwrap();
        assert_eq!(r.message_queue_topic, "OTHER%TopicTest");
        // 缺 header 字段 → 0（不炸）
        let bare = RemotingCommand::create_response(ResponseCode::Success, 1);
        let r = api.process_send_response("broker-a", "T", &bare).unwrap();
        assert_eq!(r.message_queue_id, 0);
        assert_eq!(r.queue_offset, 0);
        assert_eq!(r.msg_id, "");
    }

    /// C2-4: 同步 `send_message` 经 `process_send_response`（重构回归）——
    /// 队列取响应头；FLUSH 码走 Ok 状态（Java `sendMessageSync` 口径）。
    #[test]
    fn c2_send_message_sync_uses_process_send_response() {
        let (addr, captured) = spawn_send_fake(ResponseCode::Success);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let r = api
            .send_message("TopicTest", 2, b"hi", "", 0)
            .expect("sync send must succeed");
        assert_eq!(r.send_status, SendStatus::SendOk);
        assert_eq!(r.message_queue_id, 5, "队列号取自响应头 queueId");
        assert_eq!(r.message_queue_topic, "TopicTest");
        assert_eq!(captured.lock().unwrap().len(), 1);

        let (addr2, _) = spawn_send_fake(ResponseCode::FlushDiskTimeout);
        let api2 = MQClientAPIImpl::new(&addr2).expect("connect must succeed");
        let r2 = api2
            .send_message("TopicTest", 2, b"hi", "", 0)
            .expect("FLUSH 码按 Java 口径为 Ok 状态");
        assert_eq!(r2.send_status, SendStatus::FlushDiskTimeout);
    }

    /// 回调/hook/fault 记录桩。
    struct RecCallback {
        ok: Mutex<Vec<SendResult>>,
        err: Mutex<Vec<String>>,
    }
    impl SendCallback for RecCallback {
        fn on_success(&self, send_result: SendResult) {
            self.ok.lock().unwrap().push(send_result);
        }
        fn on_exception(&self, err: String) {
            self.err.lock().unwrap().push(err);
        }
    }

    struct RecHook {
        ctxs: Mutex<Vec<SendMessageContext>>,
    }
    impl SendMessageHook for RecHook {
        fn hook_after(&self, ctx: &mut SendMessageContext) {
            self.ctxs.lock().unwrap().push(ctx.clone());
        }
    }

    fn async_opts(
        retry: u32,
        queues: Vec<MessageQueue>,
        resolve: std::collections::HashMap<String, String>,
        faults: Arc<Mutex<Vec<(String, u64, bool)>>>,
    ) -> AsyncSendOptions {
        AsyncSendOptions {
            retry_times_when_send_failed: retry,
            timeout_ms: 5000,
            queues,
            resolve_addr: Arc::new(move |name: &str| resolve.get(name).cloned()),
            fault_hook: Some(Arc::new(move |b: &str, rt: u64, iso: bool| {
                faults.lock().unwrap().push((b.to_string(), rt, iso));
            })),
            send_hook: None,
        }
    }

    /// C2-5: `send_message_async` 成功路 —— `hookAfter + onSuccess +
    /// updateFaultItem(isolation=false)`（Java 545-559 行）。
    #[test]
    fn c2_send_message_async_success() {
        let (addr, captured) = spawn_send_fake(ResponseCode::Success);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let cb = Arc::new(RecCallback {
            ok: Mutex::new(Vec::new()),
            err: Mutex::new(Vec::new()),
        });
        let hook = Arc::new(RecHook {
            ctxs: Mutex::new(Vec::new()),
        });
        let faults: Arc<Mutex<Vec<(String, u64, bool)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let mut opts = async_opts(
            2,
            vec![MessageQueue {
                topic: "TopicTest".to_string(),
                broker_name: "broker-a".to_string(),
                queue_id: 5,
            }],
            std::collections::HashMap::from([("broker-a".to_string(), addr.clone())]),
            Arc::clone(&faults),
        );
        opts.send_hook = Some(hook.clone());
        api.send_message_async(
            "broker-a",
            "TopicTest",
            5,
            b"hi".to_vec(),
            "",
            0,
            opts,
            Some(cb.clone()),
        )
        .expect("async submit must succeed");
        wait_until("on_success", || !cb.ok.lock().unwrap().is_empty());
        let ok = cb.ok.lock().unwrap();
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0].send_status, SendStatus::SendOk);
        assert_eq!(ok[0].msg_id, "MID-7");
        assert_eq!(ok[0].message_queue_id, 5);
        assert!(cb.err.lock().unwrap().is_empty());
        // fault：一次，非隔离
        let f = faults.lock().unwrap();
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].0, "broker-a");
        assert!(!f[0].2, "成功须 isolation=false");
        // hookAfter：一次，带 send_result
        let h = hook.ctxs.lock().unwrap();
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].broker_name, "broker-a");
        assert!(h[0].send_result.is_some());
        assert!(h[0].exception.is_none());
        assert_eq!(captured.lock().unwrap().len(), 1);
    }

    /// C2-6: 首选 broker 不可达 → 按 `retryTimesWhenSendFailed` 换队列重选
    /// 到另一 broker 成功（Java `onExceptionImpl` 600-614 行）。
    #[test]
    fn c2_send_message_async_retry_reselects_queue() {
        let (good_addr, captured) = spawn_send_fake(ResponseCode::Success);
        let bad_addr = dead_addr();
        let api = MQClientAPIImpl::new(&good_addr).expect("connect must succeed");
        let cb = Arc::new(RecCallback {
            ok: Mutex::new(Vec::new()),
            err: Mutex::new(Vec::new()),
        });
        let faults: Arc<Mutex<Vec<(String, u64, bool)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let queues = vec![
            MessageQueue {
                topic: "TopicTest".to_string(),
                broker_name: "broker-a".to_string(),
                queue_id: 0,
            },
            MessageQueue {
                topic: "TopicTest".to_string(),
                broker_name: "broker-b".to_string(),
                queue_id: 1,
            },
        ];
        let opts = async_opts(
            2,
            queues,
            std::collections::HashMap::from([
                ("broker-a".to_string(), bad_addr),
                ("broker-b".to_string(), good_addr),
            ]),
            Arc::clone(&faults),
        );
        api.send_message_async(
            "broker-a",
            "TopicTest",
            0,
            b"hi".to_vec(),
            "",
            0,
            opts,
            Some(cb.clone()),
        )
        .expect("async submit must succeed");
        wait_until("retry success", || !cb.ok.lock().unwrap().is_empty());
        let ok = cb.ok.lock().unwrap();
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0].send_status, SendStatus::SendOk);
        assert!(cb.err.lock().unwrap().is_empty());
        // 重选证明：fake 只收到 broker-b 的那一次请求（queueId=1）；
        // broker-a 尝试走死地址，无请求到达
        wait_until("retry captured", || captured.lock().unwrap().len() == 1);
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].get_ext_field("queueId"), Some("1"));
        // fault：broker-a 隔离 true → broker-b 成功 false
        let f = faults.lock().unwrap();
        assert_eq!(f.len(), 2);
        assert_eq!(f[0].0, "broker-a");
        assert!(f[0].2, "传输失败须 isolation=true");
        assert_eq!(f[1].0, "broker-b");
        assert!(!f[1].2);
    }

    /// C2-7: 全部不可达且耗尽 → `hookAfter(exception) + onException`
    ///（Java `onExceptionImpl` 629-640 行）。
    #[test]
    fn c2_send_message_async_exhausts_to_on_exception() {
        let (addr, _) = spawn_send_fake(ResponseCode::Success);
        let mut api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let cb = Arc::new(RecCallback {
            ok: Mutex::new(Vec::new()),
            err: Mutex::new(Vec::new()),
        });
        let hook = Arc::new(RecHook {
            ctxs: Mutex::new(Vec::new()),
        });
        let faults: Arc<Mutex<Vec<(String, u64, bool)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let bad = dead_addr();
        let mut opts = async_opts(
            1,
            vec![MessageQueue {
                topic: "TopicTest".to_string(),
                broker_name: "broker-x".to_string(),
                queue_id: 0,
            }],
            std::collections::HashMap::from([("broker-x".to_string(), bad)]),
            Arc::clone(&faults),
        );
        opts.send_hook = Some(hook.clone());
        api.set_namespace(""); // 显式无命名空间
        api.send_message_async(
            "broker-x",
            "TopicTest",
            0,
            b"hi".to_vec(),
            "",
            0,
            opts,
            Some(cb.clone()),
        )
        .expect("async submit must succeed");
        wait_until("on_exception", || !cb.err.lock().unwrap().is_empty());
        assert!(cb.ok.lock().unwrap().is_empty());
        let errs = cb.err.lock().unwrap();
        assert_eq!(errs.len(), 1);
        assert!(
            errs[0].contains("send request failed"),
            "耗尽错误须为发送失败口径，实际: {}",
            errs[0]
        );
        // fault：1 + retryTimes(1) = 2 次，均为隔离
        let f = faults.lock().unwrap();
        assert_eq!(f.len(), 2);
        assert!(f.iter().all(|(_, _, iso)| *iso));
        // hookAfter：一次，带 exception
        let h = hook.ctxs.lock().unwrap();
        assert_eq!(h.len(), 1);
        assert!(h[0].send_result.is_none());
        assert!(h[0].exception.is_some());
    }

    /// C2-8: broker 拒收（`MQBrokerException` 口径）不重试，直接
    /// `onException`（Java 560-564 行 `needRetry=false`）。
    #[test]
    fn c2_send_message_async_broker_error_no_retry() {
        let (addr, captured) = spawn_send_fake(ResponseCode::TopicNotExist);
        let api = MQClientAPIImpl::new(&addr).expect("connect must succeed");
        let cb = Arc::new(RecCallback {
            ok: Mutex::new(Vec::new()),
            err: Mutex::new(Vec::new()),
        });
        let faults: Arc<Mutex<Vec<(String, u64, bool)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let opts = async_opts(
            3,
            vec![MessageQueue {
                topic: "TopicTest".to_string(),
                broker_name: "broker-a".to_string(),
                queue_id: 5,
            }],
            std::collections::HashMap::from([("broker-a".to_string(), addr)]),
            Arc::clone(&faults),
        );
        api.send_message_async(
            "broker-a",
            "TopicTest",
            5,
            b"hi".to_vec(),
            "",
            0,
            opts,
            Some(cb.clone()),
        )
        .expect("async submit must succeed");
        wait_until("broker on_exception", || !cb.err.lock().unwrap().is_empty());
        assert!(cb.ok.lock().unwrap().is_empty());
        assert_eq!(captured.lock().unwrap().len(), 1, "解码失败不得重试");
        let f = faults.lock().unwrap();
        assert_eq!(f.len(), 1);
        assert!(f[0].2, "解码失败须 isolation=true");
    }
}
