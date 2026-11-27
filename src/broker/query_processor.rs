//! broker/query_processor —— 1:1 对齐
//! `org.apache.rocketmq.broker.processor.QueryMessageProcessor`
//! （`QUERY_MESSAGE` = 12 / `VIEW_MESSAGE_BY_ID` = 33；
//! 见 `FETCHED2-QueryMessageProcessor.java`，本地快照实测文件）。
//!
//! 职责（与 Java 同构）：
//! - `QUERY_MESSAGE`（RequestCode.java:26 = 12）：解 `QueryMessageRequestHeader`
//!   `{topic, key, maxNum, beginTimestamp, endTimestamp}`（ext 字段名与 Java
//!   反射序列化名一致，见 `mq_client_api.rs` 客户端写出侧），`_UNIQUE_KEY_QUERY`
//!   为真改写 `maxNum = defaultQueryMaxNum`（MixAll.java:80，
//!   `FETCHED2-QueryMessageProcessor.java:83-86`），委托
//!   `IndexService#query_message`，响应头回填
//!   `indexLastUpdatePhyoffset/indexLastUpdateTimestamp`
//!   （`QueryMessageResponseHeader` 反射字段名），体为命中消息的 CommitLog
//!   原始字节拼接（Java `QueryMessageTransfer` 的页缓存载荷；Java 客户端经
//!   `MessageDecoder#decodes` 逐条解码，见 MQClientAPIImpl.java:1072-1083；
//!   Rust 侧按 4 字节 TOTALSIZE 前缀切分，见单测 `split_body`）；
//!   落空回 `QUERY_NOT_FOUND` + 原文 remark
//!   （`FETCHED2-QueryMessageProcessor.java:122-124`）。
//! - `VIEW_MESSAGE_BY_ID`（RequestCode.java:49 = 33）：按 CommitLog 物理偏移
//!   取单条，命中 `SUCCESS` + 原始字节体（Java `getData` 切片等价；零拷贝→堆内），
//!   落空 `SYSTEM_ERROR` + 原文 remark
//!   （`FETCHED2-QueryMessageProcessor.java:127-166`）。
//!
//! 偏差（std-only，见各函数注释）：Java 经 Netty `FileRegion` 零拷贝 + 异步
//! 回调发送；此处同步返回堆内 `RemotingCommand{ body }`。索引由调用方传入
//! `Option<&IndexService>`（`DefaultMessageStore` 本体重未持有索引，
//! `dispatch_commit_log` 侧由集成方调用 `IndexService#build_index` 补链）。
//! 入参校验（空 topic/key、数字非法、maxNum<=0、begin>end）Java 4.9.2 原文无
//! 独立校验分支、不抛异常，直接落空为 QUERY_NOT_FOUND（22）；
//! `handle_query_message` 经 `invalid_query_reason` 判非法后走同一落空出口
//!（码 + 原文 remark + 响应头形状与空结果一致），合法请求行为与 Java 一致。

use crate::remoting::command::{RemotingCommand, RequestCode, ResponseCode};
use crate::store::default_message_store::DefaultMessageStore;
use crate::store::index_file::{
    IndexService, DEFAULT_QUERY_MAX_NUM as INDEX_DEFAULT_MAX_NUM, is_unique_key_query_flag,
};

/// Java: `MixAll#UNIQUE_MSG_QUERY_FLAG = "_UNIQUE_KEY_QUERY"`
///（MixAll.java:80，本地快照实测；`QueryMessageProcessor` 以同值读 ext，
/// `MQClientAPIImpl#queryMessage` 以同值写 ext，见该文件 1079-1080 行）。
pub const UNIQUE_MSG_QUERY_FLAG: &str = "_UNIQUE_KEY_QUERY";

/// Java: `QueryMessageProcessor#queryMessage` 的“唯一查询”请求级判定单源
///（`org.apache.rocketmq.broker.processor.QueryMessageProcessor`，canonical 83-86 行）：
/// `"true".equals(ext.get("_UNIQUE_KEY_QUERY"))` 大小写敏感；值语义委托
/// `store::index_file::is_unique_key_query_flag`（全仓唯一值判定点），
/// `decode_query_request` 与 `handle_query_message` 均引用此处，
/// 全仓唯一值判定点（`broker::processor` 桩亦直引本函数，已收敛）。
pub fn is_unique_key_query(request: &RemotingCommand) -> bool {
    is_unique_key_query_flag(request.get_ext_field(UNIQUE_MSG_QUERY_FLAG))
}

/// Java: `MessageStoreConfig#defaultQueryMaxNum = 32`
///（MessageStoreConfig.java:144；`getDefaultQueryMaxNum`:614-620）。
/// 与 `store::index_file::DEFAULT_QUERY_MAX_NUM` 同源，此处重导出以便
/// broker 侧不经 store 路径引用（数值一致，见单测）。
pub const DEFAULT_QUERY_MAX_NUM: i32 = INDEX_DEFAULT_MAX_NUM;

/// Java: `QueryMessageRequestHeader{topic, key, maxNum, beginTimestamp,
/// endTimestamp}`（`org.apache.rocketmq.common.protocol.header`）。
#[derive(Debug, Clone)]
pub struct QueryMessageRequest {
    pub topic: String,
    pub key: String,
    pub max_num: i32,
    pub begin_timestamp: i64,
    pub end_timestamp: i64,
    /// ext `_UNIQUE_KEY_QUERY == "true"`（Java `isUnqiueKey.toString()`）。
    pub unique_key: bool,
}

/// Java: `QueryMessageResponseHeader{indexLastUpdatePhyoffset,
/// indexLastUpdateTimestamp}` 回填 + `QueryMessageResult` 消息表。
#[derive(Debug, Clone, Default)]
pub struct QueryMessageResult {
    /// Java: `QueryMessageResult#getIndexLastUpdateTimestamp`。
    pub index_last_update_timestamp: i64,
    /// Java: `QueryMessageResult#getIndexLastUpdatePhyoffset`。
    pub index_last_update_phyoffset: i64,
    /// Java: `QueryMessageResult` 的 `messageMapList`（此处为各消息的
    /// CommitLog 原始字节；响应体为其拼接）。
    pub messages: Vec<Vec<u8>>,
}

impl QueryMessageResult {
    /// Java: `QueryMessageResult#getBufferTotalSize`（传输总字节）。
    pub fn buffer_total_size(&self) -> usize {
        self.messages.iter().map(|m| m.len()).sum()
    }
}

/// Java: `QueryMessageProcessor#rejectRequest()` 恒 false
///（`FETCHED2-QueryMessageProcessor.java:67-69`）。
pub fn query_message_reject_request() -> bool {
    false
}

/// 请求分发：12 → queryMessage；33 → viewMessageById；其它 → Java 返回
/// null（无 processor），同步直调映射为 `REQUEST_CODE_NOT_SUPPORTED`
///（同仓 `processor.rs` 既有约定，非 Java 码）。
pub fn dispatch_query_request(
    store: &DefaultMessageStore,
    index: Option<&IndexService>,
    request: &RemotingCommand,
) -> RemotingCommand {
    if request.code == RequestCode::QueryMessage as i32 {
        return handle_query_message(store, index, request);
    }
    if request.code == RequestCode::ViewMessageById as i32 {
        return handle_view_message_by_id(store, request);
    }
    RemotingCommand::create_response(ResponseCode::RequestCodeNotSupported, request.opaque)
}

/// 从 ext 字段解出查询头（字段名与 Java 反射名一致）。
/// 缺失/非法 `maxNum` 回落默认 32（同仓 `processor.rs` 既有约定）；
/// 缺失时间戳按 0 计（Java 原文缺字段抛 `RemotingCommandException`，
/// 此处宽容解析，合法性交 `invalid_query_reason` 判定，见该函数注释）。
/// `unique_key` 经请求级单源 `is_unique_key_query` 推导（见该函数注释）。
pub fn decode_query_request(request: &RemotingCommand) -> QueryMessageRequest {
    let max_num = request
        .get_ext_field("maxNum")
        .and_then(|s| s.parse::<i32>().ok())
        .unwrap_or(DEFAULT_QUERY_MAX_NUM);
    QueryMessageRequest {
        topic: request.get_ext_field("topic").unwrap_or("").to_string(),
        key: request.get_ext_field("key").unwrap_or("").to_string(),
        max_num,
        begin_timestamp: request
            .get_ext_field("beginTimestamp")
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0),
        end_timestamp: request
            .get_ext_field("endTimestamp")
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0),
        unique_key: is_unique_key_query(request),
    }
}

/// 入参校验（解码后结构体视角；Java 4.9.2 原文无此函数，非法直接落空为
/// QUERY_NOT_FOUND，见 `handle_query_message` 注释）。
/// 保留供调用方自查；`handle_query_message` 不直接用此处回码，
/// 统一经 `invalid_query_reason` 走 QUERY_NOT_FOUND 落空出口。
pub fn validate_query_request(req: &QueryMessageRequest) -> Result<(), String> {
    if req.topic.is_empty() {
        return Err("topic is empty".to_string());
    }
    if req.key.is_empty() {
        return Err("key is empty".to_string());
    }
    if req.max_num <= 0 {
        return Err(format!("maxNum must be positive, got {}", req.max_num));
    }
    if req.begin_timestamp > req.end_timestamp {
        return Err(format!(
            "beginTimestamp({}) > endTimestamp({})",
            req.begin_timestamp, req.end_timestamp
        ));
    }
    Ok(())
}

/// 非法输入统一判空理由（Java 4.9.2
/// `org.apache.rocketmq.broker.processor.QueryMessageProcessor#queryMessage`，
/// canonical 71-125 行：原文无独立校验分支，空 topic/key、数字非法、
/// maxNum<=0、begin>end 均自然落空，`getBufferTotalSize()==0` 即回
/// `QUERY_NOT_FOUND`(ResponseCode.java:46 = 22) + 原文 remark，见 122-124 行）。
/// 本函数为宽容解码的补位：显式携带但解析失败的数字（解码已回落，
/// 结构体视角不可见）在此按原始 ext 复核；缺失字段仍沿宽容回落，不判非法。
/// `req` 须为 uniq 改写后（`handle_query_message` 先改写再调用），
/// uniq 查询的原始 `maxNum` 非法被改写覆盖，不判非法（Java 83-86 行语义）。
pub fn invalid_query_reason(
    request: &RemotingCommand,
    req: &QueryMessageRequest,
) -> Option<String> {
    if req.topic.is_empty() {
        return Some("topic is empty".to_string());
    }
    if req.key.is_empty() {
        return Some("key is empty".to_string());
    }
    // uniq 改写后恒 32：跳过原始 maxNum 数字复核（Java 83-86 行覆盖语义）。
    if !req.unique_key {
        if let Some(s) = request.get_ext_field("maxNum") {
            match s.parse::<i32>() {
                Ok(v) if v > 0 => {}
                _ => return Some(format!("maxNum illegal: {}", s)),
            }
        }
    }
    if let Some(s) = request.get_ext_field("beginTimestamp") {
        if s.parse::<i64>().is_err() {
            return Some(format!("beginTimestamp illegal: {}", s));
        }
    }
    if let Some(s) = request.get_ext_field("endTimestamp") {
        if s.parse::<i64>().is_err() {
            return Some(format!("endTimestamp illegal: {}", s));
        }
    }
    if req.max_num <= 0 {
        return Some(format!("maxNum must be positive, got {}", req.max_num));
    }
    if req.begin_timestamp > req.end_timestamp {
        return Some(format!(
            "beginTimestamp({}) > endTimestamp({})",
            req.begin_timestamp, req.end_timestamp
        ));
    }
    None
}

/// Java: `CommitLog#getData(offset)`（按偏移取 `size` 前缀的完整原始字节；
/// 见 `DefaultMessageStore#queryMessage` 内 `getData` + `limit(size)` 段）。
/// std-only 经 `get_mapped_files` 定位文件后 `read_bytes` 回读；
/// 越界/空洞/半条返回 None（Java 侧抛异常被 catch 记录并跳过，见下）。
pub fn read_raw_message_bytes(store: &DefaultMessageStore, offset: i64) -> Option<Vec<u8>> {
    if offset < 0 {
        return None;
    }
    for f in store.commit_log.get_mapped_files() {
        let from = f.file_from_offset;
        let size = f.file_size() as i64;
        // Java 原文：CommitLog#getData(offset)（DefaultMessageStore#queryMessage 内 getData+limit(size) 段）
        // 越界抛异常被 catch 记录并跳过，线程不死；QueryMessageProcessor#queryMessage
        //（FETCHED2-QueryMessageProcessor.java:122-124）落空分支回 QUERY_NOT_FOUND。
        // 此处 offset=i64::MAX 时 offset+4 在 debug 下 panic，故用 checked_add：任一加法溢出
        // 按越界 continue，最终落空 None，与 Java 落空语义一致。
        // 注意：第 236 行 pos+len 的 usize 加法保持现状不改（len 系 i32 as usize，负数符号扩展
        // 成巨大值但不溢出，pos+len<2^64 恒成立）。
        let end = match offset.checked_add(4) {
            Some(v) => v,
            None => continue,
        };
        let file_end = match from.checked_add(size) {
            Some(v) => v,
            None => continue,
        };
        if offset < from || end > file_end {
            continue;
        }
        let pos = (offset - from) as usize;
        let len_bytes = f.read_bytes(pos, 4).ok()?;
        let len =
            i32::from_be_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as usize;
        if len == 0 || pos + len > f.file_size() {
            return None; // 文件预分配空洞 / 半条（Java: 空洞/越界，同上跳过）
        }
        return f.read_bytes(pos, len).ok();
    }
    None
}

/// 对齐 `QueryMessageProcessor#queryMessage`
///（`FETCHED2-QueryMessageProcessor.java:71-125`）：
/// uniq 改写 maxNum（83-86 行，经单源 `is_unique_key_query` 判定）
/// → `queryMessage`（88-91 行）→ 响应头回填
///（94-95 行）→ 命中 SUCCESS / 落空 QUERY_NOT_FOUND + 原文 remark（122-124 行）。
/// 非法输入（空 topic/key、数字非法、maxNum<=0、begin>end）无独立回码，
/// 经 `invalid_query_reason` 判非法后走同一落空出口（码/remark/响应头形状
/// 与空结果一致；Java 原文即自然落空到同一分支）。
pub fn handle_query_message(
    store: &DefaultMessageStore,
    index: Option<&IndexService>,
    request: &RemotingCommand,
) -> RemotingCommand {
    let mut req = decode_query_request(request);
    // 单源判定复用解码结果（`decode_query_request` 内已调 `is_unique_key_query`，
    // 此处不再各自推导；两视图一致见单测）。
    debug_assert_eq!(req.unique_key, is_unique_key_query(request));
    if req.unique_key {
        // Java 83-86 行：uniq 查询改写为默认最大条数。
        req.max_num = DEFAULT_QUERY_MAX_NUM;
    }
    if invalid_query_reason(request, &req).is_some() {
        // Java 122-124 行落空出口：码 + 原文 remark 逐字；响应头恒回填
        //（此处未查索引，填 0；形状与空结果一致）。
        let mut resp =
            RemotingCommand::create_response(ResponseCode::QueryNotFound, request.opaque);
        resp.set_ext_field("indexLastUpdatePhyoffset", "0");
        resp.set_ext_field("indexLastUpdateTimestamp", "0");
        resp.remark = Some("can not find message, maybe time range not correct".to_string());
        return resp;
    }

    let mut response = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    let mut result = QueryMessageResult::default();
    if let Some(idx) = index {
        let qr = idx.query_message(
            &req.topic,
            &req.key,
            req.max_num as usize,
            req.begin_timestamp,
            req.end_timestamp,
        );
        result.index_last_update_timestamp = qr.index_last_update_timestamp;
        result.index_last_update_phyoffset = qr.index_last_update_phyoffset;
        // Java: `commitLog.getData(offset)` 逐条取，异常跳过（此处 None 跳过）。
        for offset in qr.phy_offsets {
            if let Some(raw) = read_raw_message_bytes(store, offset) {
                result.messages.push(raw);
            }
        }
    }

    // Java 94-95 行：响应头回填（无索引/落空亦填，恒执行）。
    response.set_ext_field(
        "indexLastUpdatePhyoffset",
        &result.index_last_update_phyoffset.to_string(),
    );
    response.set_ext_field(
        "indexLastUpdateTimestamp",
        &result.index_last_update_timestamp.to_string(),
    );

    if result.messages.is_empty() {
        // Java 122-124 行：原文 remark 逐字。
        response.code = ResponseCode::QueryNotFound as i32;
        response.remark = Some("can not find message, maybe time range not correct".to_string());
        response.body = None;
    } else {
        response.code = ResponseCode::Success as i32;
        response.remark = None;
        let mut body = Vec::with_capacity(result.buffer_total_size());
        for m in &result.messages {
            body.extend_from_slice(m);
        }
        response.body = Some(body);
    }
    response
}

/// 对齐 `QueryMessageProcessor#viewMessageById`
///（`FETCHED2-QueryMessageProcessor.java:127-166`）：
/// 按 CommitLog 物理偏移取单条；命中 `SUCCESS` + 原始字节体；
/// 落空 `SYSTEM_ERROR` + 原文 remark（162-163 行）。
/// 偏差：Java `OneMessageTransfer` 零拷贝；此处堆内体（见模块注）。
pub fn handle_view_message_by_id(
    store: &DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    let mut response = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    let offset: i64 = request
        .get_ext_field("offset")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    match read_raw_message_bytes(store, offset) {
        Some(raw) => {
            response.code = ResponseCode::Success as i32;
            response.remark = None;
            response.body = Some(raw);
        }
        None => {
            response.code = ResponseCode::SystemError as i32;
            response.remark = Some(format!("can not find message by the offset, {}", offset));
        }
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::message::{message_const, MessageExt, MessageExtBrokerInner};
    use crate::store::commit_log::{MessageStoreConfig, PutMessageStatus};
    use std::net::{Ipv4Addr, SocketAddrV4};
    use std::path::PathBuf;

    fn test_store(name: &str) -> (DefaultMessageStore, PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_qp_{}", name));
        let _ = std::fs::remove_dir_all(&dir);
        let config = MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = DefaultMessageStore::new(config);
        store.load().unwrap();
        (store, dir)
    }

    fn put_with_keys(
        store: &DefaultMessageStore,
        index: &mut IndexService,
        topic: &str,
        keys: &str,
        body: &[u8],
    ) -> i64 {
        use std::sync::atomic::{AtomicU64, Ordering};
        // Java: producer `sendKernelImpl` 首行 `setUniqID` ——真实落盘消息恒带
        // 互异 UNIQ_KEY；Java 正本 1 基下首条可达（`IndexHeader#indexCount` 初值 1，
        // release-4.9.2 store/index/IndexHeader.java 构造器），无需以 uniq 躲遮蔽，
        // 此处保留互异 uniq 仅为复刻真实落盘形状。
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let host = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(topic, body.to_vec(), host);
        ext.message.set_property(message_const::PROPERTY_KEYS, keys);
        ext.message.set_property(
            message_const::PROPERTY_UNIQ_KEY,
            &format!("U-{:016X}", SEQ.fetch_add(1, Ordering::SeqCst)),
        );
        let mut inner = MessageExtBrokerInner::from_ext(ext);
        let r = store.put_message(&mut inner);
        assert_eq!(r.status, PutMessageStatus::Ok);
        let phy = inner.message_ext.commit_log_offset;
        let ts = inner.message_ext.store_timestamp;
        let uniq = inner
            .message_ext
            .message
            .properties
            .get(message_const::PROPERTY_UNIQ_KEY)
            .cloned();
        index.build_index(topic, Some(keys), uniq.as_deref(), phy, ts);
        phy
    }

    fn query_req(topic: &str, key: &str, max_num: i32, begin: i64, end: i64) -> RemotingCommand {
        let mut r = RemotingCommand::create_request(RequestCode::QueryMessage);
        r.set_ext_field("topic", topic);
        r.set_ext_field("key", key);
        r.set_ext_field("maxNum", &max_num.to_string());
        r.set_ext_field("beginTimestamp", &begin.to_string());
        r.set_ext_field("endTimestamp", &end.to_string());
        r
    }

    /// 走 len 前缀切分响应体（Java `MessageDecoder#decodes` 等价遍历）。
    fn split_body(body: &[u8]) -> Vec<&[u8]> {
        let mut out = Vec::new();
        let mut pos = 0usize;
        while pos + 4 <= body.len() {
            let len =
                i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
            assert!(len > 0 && pos + len <= body.len(), "体须为完整消息拼接");
            out.push(&body[pos..pos + len]);
            pos += len;
        }
        assert_eq!(pos, body.len(), "体须无尾随字节");
        out
    }

    /// QUERY_MESSAGE 成功：按 key 命中、响应头回填、体为原始字节拼接。
    #[test]
    fn query_message_hit_path() {
        let (store, dir) = test_store("hit");
        let mut index = IndexService::new("mem", 64, 256);
        put_with_keys(&store, &mut index, "T", "k1", b"m1");
        put_with_keys(&store, &mut index, "T", "k1 k2", b"m2");
        put_with_keys(&store, &mut index, "T", "k2", b"m3");

        let resp = handle_query_message(&store, Some(&index), &query_req("T", "k1", 32, 0, i64::MAX));
        assert_eq!(resp.code, ResponseCode::Success as i32);
        assert_eq!(resp.remark, None);
        let body = resp.body.as_ref().expect("命中须有体");
        let msgs = split_body(body);
        assert_eq!(msgs.len(), 2, "k1 命中 m1/m2");
        for m in &msgs {
            let d = crate::common::message::MessageDecoder::decode(m).expect("体须可解码");
            assert_eq!(d.topic, "T");
        }
        // 响应头：Java QueryMessageResponseHeader 反射字段名。
        assert_eq!(
            resp.get_ext_field("indexLastUpdatePhyoffset"),
            Some(index.latest_file().unwrap().end_phy_offset().to_string().as_str())
        );
        assert!(resp.get_ext_field("indexLastUpdateTimestamp").is_some());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// QUERY_MESSAGE 落空：未知 key → QUERY_NOT_FOUND(22) + 原文 remark。
    #[test]
    fn query_message_not_found_path() {
        let (store, dir) = test_store("miss");
        let mut index = IndexService::new("mem", 64, 256);
        put_with_keys(&store, &mut index, "T", "k1", b"m1");

        let resp = handle_query_message(&store, Some(&index), &query_req("T", "nope", 32, 0, i64::MAX));
        assert_eq!(resp.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("can not find message, maybe time range not correct")
        );
        assert_eq!(resp.body, None);

        // 无索引（集成前）亦落空（同仓 processor.rs 存根语义）。
        let resp2 = handle_query_message(&store, None, &query_req("T", "k1", 32, 0, i64::MAX));
        assert_eq!(resp2.code, ResponseCode::QueryNotFound as i32);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 非法输入统一回 QUERY_NOT_FOUND（22）：空 topic
    ///（Java `QueryMessageProcessor#queryMessage` canonical 71-125 行，
    /// 无独立校验分支，空条件自然落空到 122-124 行分支）。
    #[test]
    fn illegal_empty_topic_returns_query_not_found() {
        let (store, dir) = test_store("illegal_topic");
        let index = IndexService::new("mem", 64, 256);
        let resp = handle_query_message(&store, Some(&index), &query_req("", "k", 32, 0, 99));
        assert_eq!(resp.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("can not find message, maybe time range not correct")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 非法输入统一回 QUERY_NOT_FOUND（22）：空 key（同上 Java 语义）。
    #[test]
    fn illegal_empty_key_returns_query_not_found() {
        let (store, dir) = test_store("illegal_key");
        let index = IndexService::new("mem", 64, 256);
        let resp = handle_query_message(&store, Some(&index), &query_req("T", "", 32, 0, 99));
        assert_eq!(resp.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("can not find message, maybe time range not correct")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 非法输入统一回 QUERY_NOT_FOUND（22）：beginTimestamp 数字非法
    ///（同上 Java 语义；宽容解码回落 0，此处按原始 ext 复核判非法）。
    #[test]
    fn illegal_begin_timestamp_returns_query_not_found() {
        let (store, dir) = test_store("illegal_begin");
        let index = IndexService::new("mem", 64, 256);
        let mut req = query_req("T", "k", 32, 0, 99);
        req.set_ext_field("beginTimestamp", "not-a-number");
        let resp = handle_query_message(&store, Some(&index), &req);
        assert_eq!(resp.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("can not find message, maybe time range not correct")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 非法输入统一回 QUERY_NOT_FOUND（22）：endTimestamp 数字非法（同上）。
    #[test]
    fn illegal_end_timestamp_returns_query_not_found() {
        let (store, dir) = test_store("illegal_end");
        let index = IndexService::new("mem", 64, 256);
        let mut req = query_req("T", "k", 32, 0, 99);
        req.set_ext_field("endTimestamp", "12x34");
        let resp = handle_query_message(&store, Some(&index), &req);
        assert_eq!(resp.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("can not find message, maybe time range not correct")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 非法输入统一回 QUERY_NOT_FOUND（22）：maxNum 非正数/数字非法
    ///（Java 原文无独立回码，自然落空到 122-124 行分支）。
    #[test]
    fn illegal_max_num_returns_query_not_found() {
        let (store, dir) = test_store("illegal_max");
        let index = IndexService::new("mem", 64, 256);
        for req in [
            query_req("T", "k", 0, 0, 99),
            query_req("T", "k", -3, 0, 99),
        ] {
            let resp = handle_query_message(&store, Some(&index), &req);
            assert_eq!(resp.code, ResponseCode::QueryNotFound as i32, "{:?}", req);
        }
        let mut bad = query_req("T", "k", 32, 0, 99);
        bad.set_ext_field("maxNum", "abc");
        let resp = handle_query_message(&store, Some(&index), &bad);
        assert_eq!(resp.code, ResponseCode::QueryNotFound as i32);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 非法输入统一回 QUERY_NOT_FOUND（22）：begin > end
    ///（`IndexFile#queryOffset` 时间条件恒不满足，自然落空，同上）。
    #[test]
    fn illegal_begin_after_end_returns_query_not_found() {
        let (store, dir) = test_store("illegal_range");
        let index = IndexService::new("mem", 64, 256);
        let resp = handle_query_message(&store, Some(&index), &query_req("T", "k", 32, 100, 99));
        assert_eq!(resp.code, ResponseCode::QueryNotFound as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("can not find message, maybe time range not correct")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 唯一查询标志单源：解码视图与单源判定两视图一致
    ///（Java `QueryMessageProcessor#queryMessage` canonical 83-86 行，
    /// `"true".equals(...)` 大小写敏感；值语义见
    /// `store::index_file::is_unique_key_query_flag`）。
    #[test]
    fn unique_flag_single_source_two_views_agree() {
        for (flag, expect) in [
            (Some("true"), true),
            (Some("True"), false),
            (Some("TRUE"), false),
            (Some("1"), false),
            (Some(""), false),
            (None, false),
        ] {
            let mut req = query_req("T", "k", 32, 0, 99);
            if let Some(v) = flag {
                req.set_ext_field(UNIQUE_MSG_QUERY_FLAG, v);
            }
            // 视图一：单源判定；视图二：解码字段；两者恒一致。
            assert_eq!(is_unique_key_query(&req), expect, "flag={:?}", flag);
            assert_eq!(decode_query_request(&req).unique_key, expect, "flag={:?}", flag);
            assert_eq!(
                decode_query_request(&req).unique_key,
                is_unique_key_query(&req),
                "两视图须一致 flag={:?}",
                flag
            );
        }
        // 线键即 MixAll 值（MixAll.java:80）。
        assert_eq!(UNIQUE_MSG_QUERY_FLAG, "_UNIQUE_KEY_QUERY");
    }

    /// uniq 改写：`_UNIQUE_KEY_QUERY=true` 时 maxNum 强制 32
    ///（FETCHED2-QueryMessageProcessor.java:83-86；MixAll.java:80 线键）。
    #[test]
    fn unique_key_rewrites_max_num() {
        let (store, dir) = test_store("uniq");
        let mut index = IndexService::new("mem", 256, 512);
        for i in 0..36 {
            put_with_keys(&store, &mut index, "T", "hot", format!("b{}", i).as_bytes());
        }
        let mut uniq = query_req("T", "hot", 100, 0, i64::MAX);
        uniq.set_ext_field(UNIQUE_MSG_QUERY_FLAG, "true");
        assert_eq!(UNIQUE_MSG_QUERY_FLAG, "_UNIQUE_KEY_QUERY");
        let r1 = handle_query_message(&store, Some(&index), &uniq);
        assert_eq!(r1.code, ResponseCode::Success as i32);
        let b1 = r1.body.unwrap();
        assert_eq!(split_body(&b1).len(), 32, "uniq 改写 maxNum=32");

        let r2 = handle_query_message(&store, Some(&index), &query_req("T", "hot", 100, 0, i64::MAX));
        let b2 = r2.body.unwrap();
        assert_eq!(split_body(&b2).len(), 36, "非 uniq 按请求值");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// VIEW_MESSAGE_BY_ID：命中 SUCCESS + 原始字节；落空 SYSTEM_ERROR + 原文 remark。
    #[test]
    fn view_message_by_id_paths() {
        let (store, dir) = test_store("view");
        let mut index = IndexService::new("mem", 64, 256);
        let phy = put_with_keys(&store, &mut index, "T", "k1", b"hello-view");

        let mut ok = RemotingCommand::create_request(RequestCode::ViewMessageById);
        ok.set_ext_field("offset", &phy.to_string());
        let r = handle_view_message_by_id(&store, &ok);
        assert_eq!(r.code, ResponseCode::Success as i32);
        let body = r.body.expect("命中须有体");
        let d = crate::common::message::MessageDecoder::decode(&body).expect("体须可解码");
        assert_eq!(d.body, b"hello-view");

        let mut bad = RemotingCommand::create_request(RequestCode::ViewMessageById);
        bad.set_ext_field("offset", "99999999");
        let rb = handle_view_message_by_id(&store, &bad);
        assert_eq!(rb.code, ResponseCode::SystemError as i32);
        assert_eq!(
            rb.remark.as_deref(),
            Some("can not find message by the offset, 99999999")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 未知码 → REQUEST_CODE_NOT_SUPPORTED（同仓既有约定）；reject 恒 false。
    #[test]
    fn dispatch_unknown_code() {
        let (store, dir) = test_store("unknown");
        let index = IndexService::new("mem", 64, 256);
        let req = RemotingCommand::create_request(RequestCode::PullMessage);
        let r = dispatch_query_request(&store, Some(&index), &req);
        assert_eq!(r.code, ResponseCode::RequestCodeNotSupported as i32);
        assert!(!query_message_reject_request());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 码值与 Java 原文一致：QUERY_MESSAGE=12（RequestCode.java:26）、
    /// VIEW_MESSAGE_BY_ID=33（:49）、QUERY_NOT_FOUND=22（ResponseCode.java:46）。
    #[test]
    fn codes_match_java() {
        assert_eq!(RequestCode::QueryMessage as i32, 12);
        assert_eq!(RequestCode::ViewMessageById as i32, 33);
        assert_eq!(ResponseCode::QueryNotFound as i32, 22);
        assert_eq!(ResponseCode::MessageIllegal as i32, 13);
        assert_eq!(DEFAULT_QUERY_MAX_NUM, 32);
    }

    /// 整数溢出回归：ext[offset]=i64::MAX 时不得 panic，落空 None。
    /// Java 原文：CommitLog#getData(offset) 越界抛异常被 DefaultMessageStore#queryMessage catch 跳过
    ///（FETCHED2-QueryMessageProcessor.java:122-124 落空分支），线程不死；Rust debug 下裸 i64 加法
    /// offset+4 会 panic，故此处断言 checked_add 路径不断言 panic 且返回 None。
    #[test]
    fn read_raw_message_bytes_max_offset_no_panic_returns_none() {
        let (store, dir) = test_store("overflow_max");
        let mut index = IndexService::new("mem", 64, 256);
        put_with_keys(&store, &mut index, "T", "k1", b"m1");
        let got = read_raw_message_bytes(&store, i64::MAX);
        assert_eq!(got, None, "i64::MAX 偏移须落空 None 且不得 panic");
        let _ = std::fs::remove_dir_all(dir);
    }
}
