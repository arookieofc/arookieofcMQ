//! message 子命令 —— 1:1 对齐 `org.apache.rocketmq.tools.command.message`（tag 42df791，11 文件）
//!
//! | Rust | Java | 命令名/描述 |
//! |---|---|
//! | `CheckMsgSendRTCommand` | `command/message/CheckMsgSendRTCommand.java` | `checkMsgSendRT` / `check message send response time` |
//! | `ConsumeMessageCommand` | `command/message/ConsumeMessageCommand.java` | `consumeMessage` / `Consume message` |
//! | `DecodeMessageIdCommand` | `command/message/DecodeMessageIdCommond.java`（类名拼写保留 Java 原样 `Commond`，见注） | `DecodeMessageId` / `decode unique message ID` |
//! | `PrintMessageByQueueCommand` (+`TagCountBean`) | `command/message/PrintMessageByQueueCommand.java` | `printMsgByQueue` / `Print Message Detail` |
//! | `PrintMessageSubCommand` | `command/message/PrintMessageSubCommand.java` | `printMsg` / `Print Message Detail` |
//! | `QueryMsgByIdSubCommand` | `command/message/QueryMsgByIdSubCommand.java` | `queryMsgById` / `Query Message by Id` |
//! | `QueryMsgByKeySubCommand` | `command/message/QueryMsgByKeySubCommand.java` | `queryMsgByKey` / `Query Message by Key` |
//! | `QueryMsgByOffsetSubCommand` | `command/message/QueryMsgByOffsetSubCommand.java` | `queryMsgByOffset` / `Query Message by offset` |
//! | `QueryMsgByUniqueKeySubCommand` | `command/message/QueryMsgByUniqueKeySubCommand.java` | `queryMsgByUniqueKey` / `Query Message by Unique key` |
//! | `QueryMsgTraceByIdSubCommand` | `command/message/QueryMsgTraceByIdSubCommand.java` | `QueryMsgTraceById` / `query a message trace`（大小写保留 Java 原样） |
//! | `SendMessageCommand` | `command/message/SendMessageCommand.java` | `sendMessage` / `Send a message` |
//!
//! 注：Java 类名 `DecodeMessageIdCommond` 多字母 `m`；Rust 结构体取正确拼写
//! `DecodeMessageIdCommand`（注册名 `DecodeMessageId` 不变）。
//!
//! 通道偏差：实发/实拉类（`checkMsgSendRT/sendMessage/consumeMessage/print*` 拉取段）
//! 需 live 通道，`execute` 回 `SubCommandException`；纯函数（`timestampFormat`、
//! `decodeMessageId`、`printMessage` 行渲染、`getStringBySize`）完整建模并单测。

use super::{missing_option, CmdOption, CliArgs, SubCommand, SubCommandException};
use crate::common::message::MessageExt;
use crate::tools::admin::MQAdminExt;
use std::io::Write;

// ---------------------------------------------------------------------------
// 共用纯函数
// ---------------------------------------------------------------------------

/// Java: `PrintMessageByQueueCommand#timestampFormat`
///（`command/message/PrintMessageByQueueCommand.java`：`Long.parseLong`，
/// 失败走 `UtilAll.parseDate(value, YYYY_MM_DD_HH_MM_SS_SSS)`）。
///
/// 时区偏差：`UtilAll.parseDate` 用 JVM 默认时区；此处按 UTC 解析（`UtilAll.java`
/// 不在参考快照内，无从取默认时区——偏差已注）。
/// 空串守卫：空输入回 0（Java `parseLong("")` 抛错后 `parseDate("")` 抛错；
/// 此处回 0 并由调用方判别——偏差已注）。
pub fn timestamp_format(value: &str) -> i64 {
    let v = value.trim();
    if v.is_empty() {
        return 0;
    }
    if let Ok(n) = v.parse::<i64>() {
        return n;
    }
    parse_yyyy_mm_dd_hh_mm_ss_sss(v).unwrap_or(0)
}

/// `yyyy-MM-dd#HH:mm:ss:SSS` → epoch millis（UTC）。
///
/// 派生链：`UtilAll.YYYY_MM_DD_HH_MM_SS_SSS = "yyyy-MM-dd#HH:mm:ss:SSS"`；
/// 民用历→天数用 Howard Hinnant `days_from_civil`（1970-01-01 起算，
/// Java `Date.getTime()` 同为 epoch millis）；非法形状回 `None`。
pub fn parse_yyyy_mm_dd_hh_mm_ss_sss(v: &str) -> Option<i64> {
    let (date, time) = v.split_once('#')?;
    let d: Vec<&str> = date.split('-').collect();
    let t: Vec<&str> = time.split(':').collect();
    // Java 形为 `HH:mm:ss:SSS`（冒号 4 段）；`.` 毫秒形为兼容分支。
    if d.len() != 3 || (t.len() != 3 && t.len() != 4) {
        return None;
    }
    let y: i64 = d[0].parse().ok()?;
    let m: i64 = d[1].parse().ok()?;
    let day: i64 = d[2].parse().ok()?;
    let hh: i64 = t[0].parse().ok()?;
    let mm: i64 = t[1].parse().ok()?;
    let (ss, ms) = if t.len() == 4 {
        (t[2], t[3])
    } else {
        t[2].split_once('.').unwrap_or((t[2], "0"))
    };
    let ss: i64 = ss.parse().ok()?;
    let ms: i64 = ms.parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&day) {
        return None;
    }
    if hh > 23 || mm > 59 || ss > 60 || ms > 999 {
        return None;
    }
    // days_from_civil（Hinnant 算法；1970-01-01 → 0，与 Java epoch 日对齐）。
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = if y_adj >= 0 { y_adj } else { y_adj - 399 } / 400;
    let yoe = y_adj - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    Some(days * 86_400_000 + hh * 3_600_000 + mm * 60_000 + ss * 1000 + ms)
}

/// Java: `CLusterSendMsgRTCommand#getStringBySize(size)` / `CheckMsgSendRTCommand` 同形——
/// `size` 个字符的消息体占位。
pub fn string_by_size(size: usize) -> String {
    std::iter::repeat_n('a', size).collect()
}

/// Java: `MessageDecoder.decodeMessageId(msgId)` 的 IPv4 32-hex 子集
///（`7F000001 + portHex(8) + offsetHex(16)`；`DecodeMessageIdCommond` 展示用）。
///
/// 派生链：`MessageDecoder.java:decodeMessageId` 取 `ipStr = msgId[0,8]`、
/// `port = parseInt(msgId[8,16],16)`、`offset = parseLong(msgId[16,32],16)`；
/// 非 32-hex 形状回错（IPv6 形态不在本命令覆盖内——偏差已注）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedMessageId {
    /// 点分十进制 IP。
    pub ip: String,
    /// 端口。
    pub port: i32,
    /// 物理偏移。
    pub offset: i64,
}

/// Java: `MessageDecoder#decodeMessageId`（IPv4 32-hex 子集）。
pub fn decode_message_id(msg_id: &str) -> Result<DecodedMessageId, SubCommandException> {
    let id = msg_id.trim();
    if id.len() != 32 || !id.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(SubCommandException::new(format!(
            "DecodeMessageId: bad messageId {} (expect 32 hex chars)",
            id
        )));
    }
    let ip_bytes: Vec<u8> = (0..4)
        .map(|i| u8::from_str_radix(&id[i * 2..i * 2 + 2], 16).unwrap_or(0))
        .collect();
    let port = i32::from_str_radix(&id[8..16], 16).unwrap_or(0);
    let offset = i64::from_str_radix(&id[16..32], 16).unwrap_or(0);
    Ok(DecodedMessageId {
        ip: format!("{}.{}.{}.{}", ip_bytes[0], ip_bytes[1], ip_bytes[2], ip_bytes[3]),
        port,
        offset,
    })
}

/// Java: `PrintMessageSubCommand#printMessage(msgs, charsetName, printBody)`
///（`command/message/PrintMessageSubCommand.java:48-53`）——逐消息
/// `printf("MSGID: %s %s BODY: %s%n", msgId, msg.toString(), body|"NOT PRINT BODY")`。
///
/// 此函数专属 `printMsg` 拉取段；`queryMsgById/queryMsgByUniqueKey` 的详情行另见
/// `QueryMsgByIdSubCommand::print_msg` / `QueryMsgByUniqueKeySubCommand::show_message`
///（各自 Java 文件的 `printMsg/showMessage`，不再复用本函数——D5 E1）。
pub fn print_message(
    msgs: &[MessageExt],
    charset_name: &str,
    print_body: bool,
    out: &mut dyn Write,
) {
    for msg in msgs {
        // Java: `printBody ? new String(body, charsetName) : "NOT PRINT BODY"`——
        // 字符集只在打印 body 时求值；`UnsupportedEncodingException` 整行跳过（空 catch）。
        let body = if print_body {
            match decode_body_charset(&msg.message.body, charset_name) {
                Some(t) => t,
                None => continue,
            }
        } else {
            "NOT PRINT BODY".to_string()
        };
        let _ = writeln!(out, "MSGID: {} {} BODY: {}", msg.get_msg_id(), message_ext_to_string(msg), body);
    }
}

/// Java: `PrintMessageByQueueCommand#printMessage(msgs, charsetName, printMsg, printBody)`
///（`command/message/PrintMessageByQueueCommand.java:89-102`）——`!printMsg` 直接返回；
/// 行格式与 `PrintMessageSubCommand#printMessage` 同形（`MSGID: … BODY: …`）。
/// 偏差：`UnsupportedEncodingException` 分支 Java 打栈（stderr），此处静默跳过该条。
pub fn print_message_by_queue(
    msgs: &[MessageExt],
    charset_name: &str,
    print_msg: bool,
    print_body: bool,
    out: &mut dyn Write,
) {
    if !print_msg {
        return;
    }
    for msg in msgs {
        let body = if print_body {
            match decode_body_charset(&msg.message.body, charset_name) {
                Some(t) => t,
                None => continue,
            }
        } else {
            "NOT PRINT BODY".to_string()
        };
        let _ = writeln!(out, "MSGID: {} {} BODY: {}", msg.get_msg_id(), message_ext_to_string(msg), body);
    }
}

/// Java: `new String(body, charsetName)`（`PrintMessageSubCommand.java:50-51`）。
/// std-only 无 JVM 字符集表：`UTF-8/UTF8`（大小写不敏感，前后空白容忍）按 UTF-8
/// 宽容解码（Java 对坏字节做替换符——`from_utf8_lossy` 同义）；其余名字（`GBK` 等）
/// 无解码器，按 `UnsupportedEncodingException` 路径回 `None`（调用方跳过该条——偏差已注）。
fn decode_body_charset(body: &[u8], charset_name: &str) -> Option<String> {
    let c = charset_name.trim();
    if c.eq_ignore_ascii_case("UTF-8") || c.eq_ignore_ascii_case("UTF8") {
        return Some(String::from_utf8_lossy(body).into_owned());
    }
    None
}

/// Java: `Message#toString`（`common/.../message/Message.java:toString`）：
/// `"Message{topic='…'”, flag=…, properties=…, body=[…], transactionId='…'}"`。
/// `body` 为 Java `Arrays.toString(byte[])`（有符号十进制）；`properties` 为
/// `HashMap#toString`（`{k=v, …}`，空表 `{}`，null 表 `"null"`——Rust 侧恒有表）；
/// 键排序输出（Java HashMap 序未定义——确定性偏差已注）。
fn message_to_string(msg: &crate::common::message::Message) -> String {
    let mut props: Vec<(&String, &String)> = msg.properties.iter().collect();
    props.sort_by(|a, b| a.0.cmp(b.0));
    let props_str = if props.is_empty() {
        "{}".to_string()
    } else {
        format!(
            "{{{}}}",
            props.iter().map(|(k, v)| format!("{}={}", k, v)).collect::<Vec<_>>().join(", ")
        )
    };
    let body_str = format!(
        "[{}]",
        msg.body.iter().map(|b| (*b as i8).to_string()).collect::<Vec<_>>().join(", ")
    );
    format!(
        "Message{{topic='{}', flag={}, properties={}, body={}, transactionId='{}'}}",
        msg.topic,
        msg.flag,
        props_str,
        body_str,
        msg.transaction_id.as_deref().unwrap_or("null")
    )
}

/// Java: `MessageExt#toString`（`common/.../message/MessageExt.java:toString`）：
/// `"MessageExt [brokerName=… … toString()=…]"`；`bornHost/storeHost` 为
/// `InetSocketAddress#toString`（IP 字面量形 `/ip:port`）；`brokerName` null → `"null"`。
fn message_ext_to_string(msg: &MessageExt) -> String {
    format!(
        "MessageExt [brokerName={}, queueId={}, storeSize={}, queueOffset={}, sysFlag={}, bornTimestamp={}, bornHost=/{}, storeTimestamp={}, storeHost=/{}, msgId={}, commitLogOffset={}, bodyCRC={}, reconsumeTimes={}, preparedTransactionOffset={}, toString()={}]",
        msg.broker_name.as_deref().unwrap_or("null"),
        msg.queue_id,
        msg.store_size,
        msg.queue_offset,
        msg.sys_flag,
        msg.born_timestamp,
        msg.born_socket_addr(),
        msg.store_timestamp,
        msg.store_socket_addr(),
        msg.msg_id,
        msg.commit_log_offset,
        msg.body_crc,
        msg.reconsume_times,
        msg.prepared_transaction_offset,
        message_to_string(&msg.message)
    )
}

/// Java: `RemotingHelper#parseSocketAddressAddr`（`remoting/.../RemotingHelper.java`）——
/// `socketAddress.toString()` 去首字符（IP 字面量 `/ip:port` → `ip:port`；null → `""`）。
/// Rust `SocketAddr` 无前导斜杠，`Display` 即 Java 去首后形状（主机名字面量形偏差已注）。
fn parse_socket_address_addr(addr: std::net::SocketAddr) -> String {
    addr.to_string()
}

/// Java: `UtilAll#timeMillisToHumanString2`（`common/.../UtilAll.java`）——
/// `"%04d-%02d-%02d %02d:%02d:%02d,%03d"`。
/// 时区偏差：Java 用 JVM 默认时区；此处按 UTC（`broker::processor` 内同形函数同例）。
fn time_millis_to_human_string_2(millis: i64) -> String {
    let secs = millis.div_euclid(1000);
    let ms = millis.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02},{:03}",
        y, m, d,
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60,
        ms
    )
}

/// `days_from_civil` 的逆运算（1970-01-01 起算天数 → 民用历年月日；Howard Hinnant 算法）。
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let mut y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mut m = mp + 3;
    if m > 12 {
        m -= 12;
        y += 1;
    }
    (y, m, d)
}

/// Java: `msg.getProperties() != null ? msg.getProperties().toString() : ""`
///（`QueryMsgByIdSubCommand.java:printMsg` 的 `Properties:` 行）——空表 `{}`，
/// 非空 `{k=v, …}`（键排序，见 `message_to_string` 注）。
fn properties_to_string(msg: &MessageExt) -> String {
    if msg.message.properties.is_empty() {
        return String::new();
    }
    let mut props: Vec<(&String, &String)> = msg.message.properties.iter().collect();
    props.sort_by(|a, b| a.0.cmp(b.0));
    format!(
        "{{{}}}",
        props.iter().map(|(k, v)| format!("{}={}", k, v)).collect::<Vec<_>>().join(", ")
    )
}

/// Java: `QueryMsgByIdSubCommand#createBodyFile` / `QueryMsgByUniqueKeySubCommand#createBodyFile`
///（`/tmp/rocketmq/msgbodys/<msgId>[_<index>]`，`mkdirs` 后写 body；后者 `index > 0` 时
/// 追加 `"_" + index`）。Rust 侧实写文件（Java 同为实写——副作用对等）。
fn create_body_file(msg: &MessageExt, index: usize) -> std::io::Result<String> {
    let dir = "/tmp/rocketmq/msgbodys";
    std::fs::create_dir_all(dir)?;
    let mut path = format!("{}/{}", dir, msg.get_msg_id());
    if index > 0 {
        path.push_str(&format!("_{}", index));
    }
    std::fs::write(&path, &msg.message.body)?;
    Ok(path)
}

/// Java: `QueryMsgByIdSubCommand#printMsg` / `QueryMsgByUniqueKeySubCommand#showMessage`
/// 尾部的 `messageTrackDetail` 块（两文件同形）：空表打 `"\n\nWARN: No Consumer"`，
/// 否则 `"\n\n"` 后逐条 `printf("%s", mt)`（`MessageTrack#toString`——Rust `Display` 已对齐）。
/// 偏差：Java `catch (Exception e) { e.printStackTrace(); }`（stderr），此处静默跳过。
fn print_message_tracks(
    admin: &dyn MQAdminExt,
    msg: &MessageExt,
    out: &mut dyn Write,
) {
    let tracks = admin.message_track_detail(msg).unwrap_or_default();
    if tracks.is_empty() {
        let _ = write!(out, "\n\nWARN: No Consumer");
    } else {
        let _ = write!(out, "\n\n");
        for mt in &tracks {
            let _ = write!(out, "{}", mt);
        }
    }
}

// ---------------------------------------------------------------------------
// checkMsgSendRT
// ---------------------------------------------------------------------------

/// Java: `command/message/CheckMsgSendRTCommand.java`。
#[derive(Debug, Clone)]
pub struct CheckMsgSendRTOptions {
    /// Java: `-t topic("topic name")`。
    pub topic: Option<String>,
    /// Java: `-a amount("message amount | default 100")`。
    pub amount: i64,
    /// Java: `-s size("message size | default 128 Byte")`。
    pub size: i64,
}

impl Default for CheckMsgSendRTOptions {
    /// Java execute 缺省：`amount=100/size=128`（`!hasOption ? const`）。
    fn default() -> Self {
        Self { topic: None, amount: 100, size: 128 }
    }
}

impl CheckMsgSendRTOptions {
    /// Java: `Long.parseLong`（非法回错）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        let mut o = CheckMsgSendRTOptions::default();
        o.topic = args.get('t').map(|s| s.trim().to_string());
        for (s, dst, what) in [('a', &mut o.amount, "amount"), ('s', &mut o.size, "size")] {
            if let Some(v) = args.get(s) {
                *dst = v.trim().parse::<i64>().map_err(|_| {
                    SubCommandException::new(format!("checkMsgSendRT: bad -{} {}", s, what))
                })?;
            }
        }
        Ok(o)
    }
}

/// Java: `command/message/CheckMsgSendRTCommand.java`（实发探测——通道偏差见包注）。
#[derive(Debug, Default)]
pub struct CheckMsgSendRTCommand;

impl SubCommand for CheckMsgSendRTCommand {
    fn command_name(&self) -> &'static str {
        "checkMsgSendRT"
    }

    fn command_desc(&self) -> &'static str {
        "check message send response time"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('a', "amount", true, "message amount | default 100"),
            CmdOption::new('s', "size", true, "message size | default 128 Byte"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        _admin: &dyn MQAdminExt,
        _out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let _ = CheckMsgSendRTOptions::parse(args)?;
        Err(SubCommandException::new(
            "checkMsgSendRT requires a live broker channel (no network producer in std-only build)",
        ))
    }
}

// ---------------------------------------------------------------------------
// consumeMessage
// ---------------------------------------------------------------------------

/// Java: `command/message/ConsumeMessageCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct ConsumeMessageOptions {
    /// Java: `-t Topic name`。
    pub topic: Option<String>,
    /// Java: `-b Broker name`。
    pub broker_name: Option<String>,
    /// Java: `-i Queue Id`。
    pub queue_id: Option<String>,
    /// Java: `-o Queue offset`。
    pub offset: Option<i64>,
    /// Java: `-g Consumer group name`。
    pub consumer_group: Option<String>,
    /// Java: `-s beginTimestamp`。
    pub begin_timestamp: Option<String>,
    /// Java: `-e endTimestamp`。
    pub end_timestamp: Option<String>,
    /// Java: `-c MessageNumber("Number of message to be consumed")`。
    pub message_number: Option<i64>,
}

impl ConsumeMessageOptions {
    /// Java: 全可选；`-o/-c` 数值解析（`timestampFormat` 供 `-s/-e` 调用方使用）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        let opt = |s: char| args.get(s).map(|v| v.trim().to_string());
        let num = |s: char, what: &str| {
            args.get(s)
                .map(|v| {
                    v.trim().parse::<i64>().map_err(|_| {
                        SubCommandException::new(format!("consumeMessage: bad -{} {}", s, what))
                    })
                })
                .transpose()
        };
        Ok(Self {
            topic: opt('t'),
            broker_name: opt('b'),
            queue_id: opt('i'),
            offset: num('o', "offset")?,
            consumer_group: opt('g'),
            begin_timestamp: opt('s'),
            end_timestamp: opt('e'),
            message_number: num('c', "MessageNumber")?,
        })
    }
}

/// Java: `command/message/ConsumeMessageCommand.java`（实拉消费——通道偏差见包注）。
#[derive(Debug, Default)]
pub struct ConsumeMessageCommand;

impl SubCommand for ConsumeMessageCommand {
    fn command_name(&self) -> &'static str {
        "consumeMessage"
    }

    fn command_desc(&self) -> &'static str {
        "Consume message"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "Topic name"),
            CmdOption::new('b', "brokerName", true, "Broker name"),
            CmdOption::new('i', "queueId", true, "Queue Id"),
            CmdOption::new('o', "offset", true, "Queue offset"),
            CmdOption::new('g', "consumerGroup", true, "Consumer group name"),
            CmdOption::new('s', "beginTimestamp ", true, "Begin timestamp"),
            CmdOption::new('e', "endTimestamp ", true, "End timestamp"),
            CmdOption::new('c', "MessageNumber", true, "Number of message to be consumed"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        _admin: &dyn MQAdminExt,
        _out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let _ = ConsumeMessageOptions::parse(args)?;
        Err(SubCommandException::new(
            "consumeMessage requires a live broker channel (no network pull consumer in std-only build)",
        ))
    }
}

// ---------------------------------------------------------------------------
// DecodeMessageId
// ---------------------------------------------------------------------------

/// Java: `command/message/DecodeMessageIdCommond.java`。
#[derive(Debug, Clone, Default)]
pub struct DecodeMessageIdOptions {
    /// Java: `-i messageId("unique message ID")`。
    pub message_id: String,
}

impl DecodeMessageIdOptions {
    /// Java: `-i` 必填。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            message_id: args
                .get('i')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("DecodeMessageId", 'i'))?,
        })
    }
}

/// Java: `command/message/DecodeMessageIdCommond.java`。
#[derive(Debug, Default)]
pub struct DecodeMessageIdCommand;

impl SubCommand for DecodeMessageIdCommand {
    fn command_name(&self) -> &'static str {
        "DecodeMessageId"
    }

    fn command_desc(&self) -> &'static str {
        "decode unique message ID"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![CmdOption::new('i', "messageId", true, "unique message ID")]
    }

    fn execute(
        &self,
        args: &CliArgs,
        _admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = DecodeMessageIdOptions::parse(args)?;
        let d = decode_message_id(&opts.message_id)?;
        let _ = writeln!(out, "ip={} port={} offset={}", d.ip, d.port, d.offset);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// printMsgByQueue (+ TagCountBean)
// ---------------------------------------------------------------------------

/// Java: `PrintMessageByQueueCommand.TagCountBean`（内类：`tag/count(AtomicLong)` +
/// `compareTo` 按 count 排序）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TagCountBean {
    /// Java: `tag`。
    pub tag: String,
    /// Java: `count`（`AtomicLong` → i64，调用方驱动无并发）。
    pub count: i64,
}

/// Java: `command/message/PrintMessageByQueueCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct PrintMessageByQueueOptions {
    /// Java: `-t topic("topic name")`。
    pub topic: Option<String>,
    /// Java: `-a brokerName ("broker name ")`（long 名尾空格保留）。
    pub broker_name: Option<String>,
    /// Java: `-i queueId ("queue id")`。
    pub queue_id: Option<String>,
    /// Java: `-c charsetName ("CharsetName(eg: UTF-8,GBK)")`（缺省 UTF-8）。
    pub charset_name: String,
    /// Java: `-s subExpression ("Subscribe Expression(eg: TagA || TagB)")`。
    pub sub_expression: String,
    /// Java: `-b beginTimestamp / -e endTimestamp`。
    pub begin_timestamp: Option<String>,
    /// Java: `-e endTimestamp`。
    pub end_timestamp: Option<String>,
    /// Java: `-p print msg / -d printBody / -f calculate`（`has && parseBoolean`）。
    pub print_msg: bool,
    /// Java: `-d printBody`。
    pub print_body: bool,
    /// Java: `-f calculate("calculate by tag. eg: true | false(default)")`。
    pub calculate: bool,
}

impl PrintMessageByQueueOptions {
    /// Java execute 缺省：`charset=UTF-8`，三布尔 `has && parseBoolean`。
    pub fn parse(args: &CliArgs) -> Self {
        let flag = |s: char| {
            args.has(s) && args.get(s).map(|v| v.trim().eq_ignore_ascii_case("true")).unwrap_or(false)
        };
        let opt = |s: char| args.get(s).map(|v| v.trim().to_string());
        Self {
            topic: opt('t'),
            broker_name: opt('a'),
            queue_id: opt('i'),
            charset_name: opt('c').unwrap_or_else(|| "UTF-8".to_string()),
            sub_expression: opt('s').unwrap_or_else(|| "*".to_string()),
            begin_timestamp: opt('b'),
            end_timestamp: opt('e'),
            print_msg: flag('p'),
            print_body: flag('d'),
            calculate: flag('f'),
        }
    }
}

/// Java: `command/message/PrintMessageByQueueCommand.java`。
#[derive(Debug, Default)]
pub struct PrintMessageByQueueCommand;

impl SubCommand for PrintMessageByQueueCommand {
    fn command_name(&self) -> &'static str {
        "printMsgByQueue"
    }

    fn command_desc(&self) -> &'static str {
        "Print Message Detail"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('a', "brokerName ", true, "broker name"),
            CmdOption::new('i', "queueId ", true, "queue id"),
            CmdOption::new('c', "charsetName ", true, "CharsetName(eg: UTF-8,GBK)"),
            CmdOption::new('s', "subExpression ", true, "Subscribe Expression(eg: TagA || TagB)"),
            CmdOption::new('b', "beginTimestamp ", true, "Begin timestamp[currentTimeMillis|yyyy-MM-dd#HH:mm:ss:SSS]"),
            CmdOption::new('e', "endTimestamp ", true, "End timestamp[currentTimeMillis|yyyy-MM-dd#HH:mm:ss:SSS]"),
            CmdOption::new('p', "print msg", true, "print msg. eg: true | false(default)"),
            CmdOption::new('d', "printBody ", true, "print body. eg: true | false(default)"),
            CmdOption::new('f', "calculate", true, "calculate by tag. eg: true | false(default)"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        _admin: &dyn MQAdminExt,
        _out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = PrintMessageByQueueOptions::parse(args);
        // Java 经 DefaultMQPullConsumer 实拉；此处解析时间窗（纯函数部分）后回通道错。
        if let Some(b) = &opts.begin_timestamp {
            let _ = timestamp_format(b);
        }
        if let Some(e) = &opts.end_timestamp {
            let _ = timestamp_format(e);
        }
        if opts.topic.is_none() {
            return Err(missing_option("printMsgByQueue", 't'));
        }
        Err(SubCommandException::new(
            "printMsgByQueue requires a live broker channel (no network pull consumer in std-only build)",
        ))
    }
}

// ---------------------------------------------------------------------------
// printMsg
// ---------------------------------------------------------------------------

/// Java: `command/message/PrintMessageSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct PrintMessageOptions {
    /// Java: `-t topic("topic name")`。
    pub topic: Option<String>,
    /// Java: `-c charsetName ("CharsetName(eg: UTF-8,GBK)")`（缺省 UTF-8）。
    pub charset_name: String,
    /// Java: `-s subExpression ("Subscribe Expression(eg: TagA || TagB)")`（缺省 `"*"`）。
    pub sub_expression: String,
    /// Java: `-b beginTimestamp / -e endTimestamp`。
    pub begin_timestamp: Option<String>,
    /// Java: `-e endTimestamp`。
    pub end_timestamp: Option<String>,
    /// Java: `-d printBody`（`!has || parseBoolean`——缺省 true，与 ByQueue 相反，见注）。
    pub print_body: bool,
}

impl PrintMessageOptions {
    /// Java: `printBody = !hasOption('d') || parseBoolean(...)`（缺省 true）。
    pub fn parse(args: &CliArgs) -> Self {
        let opt = |s: char| args.get(s).map(|v| v.trim().to_string());
        Self {
            topic: opt('t'),
            charset_name: opt('c').unwrap_or_else(|| "UTF-8".to_string()),
            sub_expression: opt('s').unwrap_or_else(|| "*".to_string()),
            begin_timestamp: opt('b'),
            end_timestamp: opt('e'),
            print_body: args.get('d').map(|v| v.trim().eq_ignore_ascii_case("true")).unwrap_or(true),
        }
    }
}

/// Java: `command/message/PrintMessageSubCommand.java`。
#[derive(Debug, Default)]
pub struct PrintMessageSubCommand;

impl SubCommand for PrintMessageSubCommand {
    fn command_name(&self) -> &'static str {
        "printMsg"
    }

    fn command_desc(&self) -> &'static str {
        "Print Message Detail"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('c', "charsetName ", true, "CharsetName(eg: UTF-8,GBK)"),
            CmdOption::new('s', "subExpression ", true, "Subscribe Expression(eg: TagA || TagB)"),
            CmdOption::new('b', "beginTimestamp ", true, "Begin timestamp[currentTimeMillis|yyyy-MM-dd#HH:mm:ss:SSS]"),
            CmdOption::new('e', "endTimestamp ", true, "End timestamp[currentTimeMillis|yyyy-MM-dd#HH:mm:ss:SSS]"),
            CmdOption::new('d', "printBody ", true, "print body. eg: true | false(default)"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        _admin: &dyn MQAdminExt,
        _out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = PrintMessageOptions::parse(args);
        if let Some(b) = &opts.begin_timestamp {
            let _ = timestamp_format(b);
        }
        if let Some(e) = &opts.end_timestamp {
            let _ = timestamp_format(e);
        }
        if opts.topic.is_none() {
            return Err(missing_option("printMsg", 't'));
        }
        Err(SubCommandException::new(
            "printMsg requires a live broker channel (no network pull consumer in std-only build)",
        ))
    }
}

// ---------------------------------------------------------------------------
// queryMsgById
// ---------------------------------------------------------------------------

/// Java: `command/message/QueryMsgByIdSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct QueryMsgByIdOptions {
    /// Java: `-i msgId("Message Id")`。
    pub msg_id: String,
    /// Java: `-g consumerGroup` + `-d clientId`（`consumeMessageDirectly` 配对）。
    pub consumer_group: Option<String>,
    /// Java: `-d clientId("The consumer's client id")`。
    pub client_id: Option<String>,
    /// Java: `-s sendMessage("resend message")`（`getOptionValue('s',"false")`）。
    pub send_message: bool,
    /// Java: `-u unitName("unit name")`。
    pub unit_name: Option<String>,
}

impl QueryMsgByIdOptions {
    /// Java: `-i` 必填；`-s` 经 `parseBoolean(getOptionValue('s',"false"))`。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            msg_id: args
                .get('i')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("queryMsgById", 'i'))?,
            consumer_group: args.get('g').map(|s| s.trim().to_string()),
            client_id: args.get('d').map(|s| s.trim().to_string()),
            send_message: args
                .get('s')
                .map(|v| v.trim().eq_ignore_ascii_case("true"))
                .unwrap_or(false),
            unit_name: args.get('u').map(|s| s.trim().to_string()),
        })
    }
}

/// Java: `command/message/QueryMsgByIdSubCommand.java`。
#[derive(Debug, Default)]
pub struct QueryMsgByIdSubCommand;

impl QueryMsgByIdSubCommand {
    /// Java: `queryById(admin, msgId)`（`QueryMsgByIdSubCommand.java`）——
    /// `viewMessage` 后 `printMsg`（本命令自有的详情行，非 `print_message` 复用——D5 E1）。
    pub fn query_by_id(
        admin: &dyn MQAdminExt,
        msg_id: &str,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let msg =
            admin.view_message(msg_id.trim()).map_err(SubCommandException::from_admin)?;
        Self::print_msg(admin, &msg, out)
    }

    /// Java: `printMsg(admin, msg)`（`QueryMsgByIdSubCommand.java:printMsg`）——
    /// `OffsetID/Topic/Tags/Keys/Queue ID/Queue Offset/CommitLog Offset/Reconsume Times/`
    /// `Born/Store Timestamp/Host/System Flag/Properties/Message Body Path` 后跟 track 块。
    /// `OffsetID` 取 `MessageClientExt#getOffsetMsgId`（Rust 无该子类，
    /// `msg_id` 即 decode 回填的 offset id——见 `MessageExt#msg_id` 注）。
    /// `Tags/Keys`：Java `"[" + getTags() + "]"`（null → `"[null]"`）；`Properties` null → `""`。
    /// （Rust 侧属性表恒有值，空表回 `""`；`msg` 非空故 `Message not found!` 分支不可达——注记略。）
    pub fn print_msg(
        admin: &dyn MQAdminExt,
        msg: &MessageExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let body_path = create_body_file(msg, 0)
            .map_err(|e| SubCommandException::with_cause("queryMsgById command failed", e.to_string()))?;
        let tags = msg.message.get_tags().map(|s| s.as_str()).unwrap_or("null");
        let keys = msg.message.get_keys().map(|s| s.as_str()).unwrap_or("null");
        let _ = writeln!(out, "{:<20} {}", "OffsetID:", msg.get_msg_id());
        let _ = writeln!(out, "{:<20} {}", "Topic:", msg.message.topic);
        let _ = writeln!(out, "{:<20} {}", "Tags:", format!("[{}]", tags));
        let _ = writeln!(out, "{:<20} {}", "Keys:", format!("[{}]", keys));
        let _ = writeln!(out, "{:<20} {}", "Queue ID:", msg.queue_id);
        let _ = writeln!(out, "{:<20} {}", "Queue Offset:", msg.queue_offset);
        let _ = writeln!(out, "{:<20} {}", "CommitLog Offset:", msg.commit_log_offset);
        let _ = writeln!(out, "{:<20} {}", "Reconsume Times:", msg.reconsume_times);
        let _ = writeln!(
            out,
            "{:<20} {}",
            "Born Timestamp:",
            time_millis_to_human_string_2(msg.born_timestamp)
        );
        let _ = writeln!(
            out,
            "{:<20} {}",
            "Store Timestamp:",
            time_millis_to_human_string_2(msg.store_timestamp)
        );
        let _ = writeln!(out, "{:<20} {}", "Born Host:", parse_socket_address_addr(msg.born_socket_addr()));
        let _ = writeln!(out, "{:<20} {}", "Store Host:", parse_socket_address_addr(msg.store_socket_addr()));
        let _ = writeln!(out, "{:<20} {}", "System Flag:", msg.sys_flag);
        let _ = writeln!(out, "{:<20} {}", "Properties:", properties_to_string(msg));
        let _ = writeln!(out, "{:<20} {}", "Message Body Path:", body_path);
        print_message_tracks(admin, msg, out);
        Ok(())
    }

    /// Java: `pushMsg(admin, consumerGroup, clientId, msgId)`（`:260-269`）——
    /// `consumeMessageDirectly(consumerGroup, clientId, msgId)` 后 `printf("%s", result)`；
    /// 异常 `printStackTrace`（stderr）后继续（此处静默跳过该 id——偏差已注）。
    fn push_msg(
        admin: &dyn MQAdminExt,
        consumer_group: &str,
        client_id: &str,
        msg_id: &str,
        out: &mut dyn Write,
    ) {
        if let Ok(result) = admin.consume_message_directly(consumer_group, client_id, msg_id) {
            let _ = write!(out, "{}", result);
        }
    }

    /// Java: `sendMsg(admin, producer, msgId)`（`:271-…`）——`viewMessage` 后
    /// `printf("prepare resend msg. originalMsgId=%s", msgId)` 再 `producer.send` 打结果；
    /// null（Rust 侧为 view 失败）打 `printf("no message. msgId=%s", msgId)`。
    /// 通道偏差：std-only 无 `DefaultMQProducer` 实发链路，prepare 行后回通道错。
    fn resend_msg(
        admin: &dyn MQAdminExt,
        msg_id: &str,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        match admin.view_message(msg_id) {
            Ok(_) => {
                let _ = write!(out, "prepare resend msg. originalMsgId={}", msg_id);
                Err(SubCommandException::new(
                    "queryMsgById resend requires a live broker channel (no network producer in std-only build)",
                ))
            }
            Err(_) => {
                let _ = write!(out, "no message. msgId={}", msg_id);
                Ok(())
            }
        }
    }

    /// Java: `-i` 按逗号切分（`StringUtils.split(msgIds, ",")`：空 token 压掉，
    /// 逐项 `trim` + `isNotBlank` 过滤——D5 E3）。
    fn split_msg_ids(raw: &str) -> Vec<String> {
        raw.split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    }
}

impl SubCommand for QueryMsgByIdSubCommand {
    fn command_name(&self) -> &'static str {
        "queryMsgById"
    }

    fn command_desc(&self) -> &'static str {
        "Query Message by Id"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('i', "msgId", true, "Message Id"),
            CmdOption::new('g', "consumerGroup", true, "consumer group name"),
            CmdOption::new('d', "clientId", true, "The consumer's client id"),
            CmdOption::new('s', "sendMessage", true, "resend message"),
            CmdOption::new('u', "unitName", true, "unit name"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = QueryMsgByIdOptions::parse(args)?;
        // Java execute `:225-247`：`-i` 先按逗号切分逐 id 处理；`-g && -d` → 每 id
        // `consumeMessageDirectly`（`:227-233`）；`else if has('s')` → parseBoolean 为真才
        // 每 id resend（为假则什么都不做——Java 该分支无 else）；否则每 id `queryById`。
        let msg_ids = Self::split_msg_ids(&opts.msg_id);
        if args.has('g') && args.has('d') {
            let consumer_group = args.get('g').map(|s| s.trim().to_string()).unwrap_or_default();
            let client_id = args.get('d').map(|s| s.trim().to_string()).unwrap_or_default();
            for msg_id in &msg_ids {
                Self::push_msg(admin, &consumer_group, &client_id, msg_id, out);
            }
        } else if args.has('s') {
            let resend = args
                .get('s')
                .map(|v| v.trim().eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            if resend {
                for msg_id in &msg_ids {
                    Self::resend_msg(admin, msg_id, out)?;
                }
            }
        } else {
            for msg_id in &msg_ids {
                Self::query_by_id(admin, msg_id, out)?;
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// queryMsgByKey
// ---------------------------------------------------------------------------

/// Java: `command/message/QueryMsgByKeySubCommand.java`（仅 `-t/-k` 双选项）。
#[derive(Debug, Clone, Default)]
pub struct QueryMsgByKeyOptions {
    /// Java: `-t topic("topic name")`。
    pub topic: String,
    /// Java: `-k msgKey("Message Key")`。
    pub msg_key: String,
}

impl QueryMsgByKeyOptions {
    /// Java: `getOptionValue('t')/getOptionValue('k')` 双必填。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("queryMsgByKey", 't'))?,
            msg_key: args
                .get('k')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("queryMsgByKey", 'k'))?,
        })
    }
}

/// Java: `command/message/QueryMsgByKeySubCommand.java`。
#[derive(Debug, Default)]
pub struct QueryMsgByKeySubCommand;

impl SubCommand for QueryMsgByKeySubCommand {
    fn command_name(&self) -> &'static str {
        "queryMsgByKey"
    }

    fn command_desc(&self) -> &'static str {
        "Query Message by Key"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('k', "msgKey", true, "Message Key"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = QueryMsgByKeyOptions::parse(args)?;
        // Java `queryByKey`（`QueryMsgByKeySubCommand.java:77-83`）：
        // `queryMessage(topic, key, 64, 0, Long.MAX_VALUE)` 后表头 + 逐消息行。
        // 偏差：Rust `QueryResult` 为 `messageMap`（BTreeMap），此处展平为消息序；
        // Java `HashMap` 序未定义——顺序偏差已注。
        let result = admin
            .query_message(&opts.topic, &opts.msg_key, 64, 0, i64::MAX)
            .map_err(SubCommandException::from_admin)?;
        let _ = writeln!(out, "{:<50} {:>4} {:>40}", "#Message ID", "#QID", "#Offset");
        for msgs in result.message_map.values() {
            for msg in msgs {
                let _ = writeln!(
                    out,
                    "{:<50} {:>4} {:>40}",
                    msg.get_msg_id(),
                    msg.queue_id,
                    msg.queue_offset
                );
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// queryMsgByOffset
// ---------------------------------------------------------------------------

/// Java: `command/message/QueryMsgByOffsetSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct QueryMsgByOffsetOptions {
    /// Java: `-t topic("topic name")`。
    pub topic: String,
    /// Java: `-b brokerName("Broker Name")`。
    pub broker_name: String,
    /// Java: `-i queueId("Queue Id")`。
    pub queue_id: i32,
    /// Java: `-o offset("Queue Offset")`。
    pub offset: i64,
}

impl QueryMsgByOffsetOptions {
    /// Java: 四必填，`-i/-o` 数值解析。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        let req = |s: char, cmd: &str| {
            args.get(s)
                .map(|v| v.trim().to_string())
                .ok_or_else(|| missing_option(cmd, s))
        };
        Ok(Self {
            topic: req('t', "queryMsgByOffset")?,
            broker_name: req('b', "queryMsgByOffset")?,
            queue_id: req('i', "queryMsgByOffset")?.parse::<i32>().map_err(|_| {
                SubCommandException::new("queryMsgByOffset: bad -i queueId")
            })?,
            offset: req('o', "queryMsgByOffset")?.parse::<i64>().map_err(|_| {
                SubCommandException::new("queryMsgByOffset: bad -o offset")
            })?,
        })
    }
}

/// Java: `command/message/QueryMsgByOffsetSubCommand.java`（单队列拉取——通道偏差见包注）。
#[derive(Debug, Default)]
pub struct QueryMsgByOffsetSubCommand;

impl SubCommand for QueryMsgByOffsetSubCommand {
    fn command_name(&self) -> &'static str {
        "queryMsgByOffset"
    }

    fn command_desc(&self) -> &'static str {
        "Query Message by offset"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "topic name"),
            CmdOption::new('b', "brokerName", true, "Broker Name"),
            CmdOption::new('i', "queueId", true, "Queue Id"),
            CmdOption::new('o', "offset", true, "Queue Offset"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        _admin: &dyn MQAdminExt,
        _out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let _ = QueryMsgByOffsetOptions::parse(args)?;
        Err(SubCommandException::new(
            "queryMsgByOffset requires a live broker channel (no network pull consumer in std-only build)",
        ))
    }
}

// ---------------------------------------------------------------------------
// queryMsgByUniqueKey
// ---------------------------------------------------------------------------

/// Java: `command/message/QueryMsgByUniqueKeySubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct QueryMsgByUniqueKeyOptions {
    /// Java: `-i msgId("Message Id")`。
    pub msg_id: String,
    /// Java: `-g consumerGroup` + `-d clientId`（`consumeMessageDirectly` 配对）。
    pub consumer_group: Option<String>,
    /// Java: `-d clientId`。
    pub client_id: Option<String>,
    /// Java: `-t topic("The topic of msg")`（`setRequired(true)`——D5 E4 必填）。
    pub topic: String,
    /// Java: `-a showAll("Print all message, the limit is 32")` 无参 flag。
    pub show_all: bool,
}

impl QueryMsgByUniqueKeyOptions {
    /// Java: `-i` 必填；`-t` 必填（`opt.setRequired(true)`，`:149-165`）；
    /// `-a` 无参 flag（上限 32 的截断在展示层）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            msg_id: args
                .get('i')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("queryMsgByUniqueKey", 'i'))?,
            consumer_group: args.get('g').map(|s| s.trim().to_string()),
            client_id: args.get('d').map(|s| s.trim().to_string()),
            topic: args
                .get('t')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("queryMsgByUniqueKey", 't'))?,
            show_all: args.has('a'),
        })
    }
}

/// Java: `command/message/QueryMsgByUniqueKeySubCommand.java`。
#[derive(Debug, Default)]
pub struct QueryMsgByUniqueKeySubCommand;

impl QueryMsgByUniqueKeySubCommand {
    /// Java: `queryById(admin, topic, msgId, showAll)`（`:53-71`）——
    /// `queryMessageByUniqKey(topic, msgId, 32, 0, Long.MAX_VALUE)` 后按
    /// `storeTimestamp` 排序（`(int)(o1 - o2)`——低 32 位截断比较，下同），
    /// 非 `showAll` 仅打首条（`showAll ? size : 1`）。
    /// 偏差：`assert queryResult != null`（Java 断言面）Rust 无 null，不建模。
    pub fn query_by_id(
        admin: &dyn MQAdminExt,
        topic: &str,
        msg_id: &str,
        show_all: bool,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let result = admin
            .query_message_by_uniq_key(topic, msg_id, 32, 0, i64::MAX)
            .map_err(SubCommandException::from_admin)?;
        let mut list: Vec<MessageExt> =
            result.message_map.into_values().flatten().collect();
        if list.is_empty() {
            return Ok(());
        }
        // Java `:65`：`list.sort((o1, o2) -> (int)(o1.getStoreTimestamp() - o2.getStoreTimestamp()))`。
        list.sort_by(|a, b| {
            (a.get_store_timestamp().wrapping_sub(b.get_store_timestamp()) as i32).cmp(&0)
        });
        let shown = if show_all { list.len() } else { 1 };
        for (index, msg) in list.iter().take(shown).enumerate() {
            Self::show_message(admin, msg, index, out)?;
        }
        Ok(())
    }

    /// Java: `showMessage(admin, msg, index)`（`:73-…`）——详情行
    /// （`Topic/Tags/Keys/Queue ID/Queue Offset/CommitLog Offset/Reconsume Times/`
    /// `Born/Store Timestamp/Host/System Flag/Properties/Message Body Path` 后跟 track 块；
    /// 注意本命令无 `OffsetID` 行——与 `QueryMsgByIdSubCommand#printMsg` 的差异面）。
    /// `Message Body Path` 用 `createBodyFile(msg, index)`（`index > 0` 追加 `"_" + index`）。
    pub fn show_message(
        admin: &dyn MQAdminExt,
        msg: &MessageExt,
        index: usize,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let body_path = create_body_file(msg, index).map_err(|e| {
            SubCommandException::with_cause("queryMsgByUniqueKey command failed", e.to_string())
        })?;
        let tags = msg.message.get_tags().map(|s| s.as_str()).unwrap_or("null");
        let keys = msg.message.get_keys().map(|s| s.as_str()).unwrap_or("null");
        let _ = writeln!(out, "{:<20} {}", "Topic:", msg.message.topic);
        let _ = writeln!(out, "{:<20} {}", "Tags:", format!("[{}]", tags));
        let _ = writeln!(out, "{:<20} {}", "Keys:", format!("[{}]", keys));
        let _ = writeln!(out, "{:<20} {}", "Queue ID:", msg.queue_id);
        let _ = writeln!(out, "{:<20} {}", "Queue Offset:", msg.queue_offset);
        let _ = writeln!(out, "{:<20} {}", "CommitLog Offset:", msg.commit_log_offset);
        let _ = writeln!(out, "{:<20} {}", "Reconsume Times:", msg.reconsume_times);
        let _ = writeln!(
            out,
            "{:<20} {}",
            "Born Timestamp:",
            time_millis_to_human_string_2(msg.born_timestamp)
        );
        let _ = writeln!(
            out,
            "{:<20} {}",
            "Store Timestamp:",
            time_millis_to_human_string_2(msg.store_timestamp)
        );
        let _ = writeln!(out, "{:<20} {}", "Born Host:", parse_socket_address_addr(msg.born_socket_addr()));
        let _ = writeln!(out, "{:<20} {}", "Store Host:", parse_socket_address_addr(msg.store_socket_addr()));
        let _ = writeln!(out, "{:<20} {}", "System Flag:", msg.sys_flag);
        let _ = writeln!(out, "{:<20} {}", "Properties:", properties_to_string(msg));
        let _ = writeln!(out, "{:<20} {}", "Message Body Path:", body_path);
        print_message_tracks(admin, msg, out);
        Ok(())
    }
}

impl SubCommand for QueryMsgByUniqueKeySubCommand {
    fn command_name(&self) -> &'static str {
        "queryMsgByUniqueKey"
    }

    fn command_desc(&self) -> &'static str {
        "Query Message by Unique key"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('i', "msgId", true, "Message Id"),
            CmdOption::new('g', "consumerGroup", true, "consumer group name"),
            CmdOption::new('d', "clientId", true, "The consumer's client id"),
            CmdOption::new('t', "topic", true, "The topic of msg"),
            CmdOption::flag('a', "showAll", "Print all message, the limit is 32"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = QueryMsgByUniqueKeyOptions::parse(args)?;
        // Java execute（`:164-…`）：`-g && -d` → 4 参
        // `consumeMessageDirectly(consumerGroup, clientId, topic, msgId)`（`:184`）后
        // `printf("%s", result)`（无换行）；否则 `queryById(admin, topic, msgId, showAll)`。
        if args.has('g') && args.has('d') {
            let consumer_group = args.get('g').map(|s| s.trim().to_string()).unwrap_or_default();
            let client_id = args.get('d').map(|s| s.trim().to_string()).unwrap_or_default();
            let result = admin
                .consume_message_directly_by_topic(
                    &consumer_group,
                    &client_id,
                    &opts.topic,
                    &opts.msg_id,
                )
                .map_err(SubCommandException::from_admin)?;
            let _ = write!(out, "{}", result);
            return Ok(());
        }
        Self::query_by_id(admin, &opts.topic, &opts.msg_id, opts.show_all, out)
    }
}

// ---------------------------------------------------------------------------
// QueryMsgTraceById
// ---------------------------------------------------------------------------

/// Java: `command/message/QueryMsgTraceByIdSubCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct QueryMsgTraceByIdOptions {
    /// Java: `-i msgId("Message Id")`。
    pub msg_id: String,
    /// Java: `-t traceTopic("The name value of message trace topic")`。
    pub trace_topic: Option<String>,
}

impl QueryMsgTraceByIdOptions {
    /// Java: `-i` 必填；`-t` 缺省 `TRACE_TOPIC`（`MixAll` 侧，此处取字面——见注）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        Ok(Self {
            msg_id: args
                .get('i')
                .map(|s| s.trim().to_string())
                .ok_or_else(|| missing_option("QueryMsgTraceById", 'i'))?,
            trace_topic: args.get('t').map(|s| s.trim().to_string()),
        })
    }
}

/// Java 默认 trace 主题（`TraceConstants.TRACE_TOPIC`，`QueryMsgTraceByIdSubCommand` 内
/// `traceTopic = ... ? ... : "RMQ_SYS_TRACE_TOPIC"` 行内默认）。
pub const DEFAULT_TRACE_TOPIC: &str = "RMQ_SYS_TRACE_TOPIC";

/// Java: `command/message/QueryMsgTraceByIdSubCommand.java`。
#[derive(Debug, Default)]
pub struct QueryMsgTraceByIdSubCommand;

impl SubCommand for QueryMsgTraceByIdSubCommand {
    fn command_name(&self) -> &'static str {
        "QueryMsgTraceById"
    }

    fn command_desc(&self) -> &'static str {
        "query a message trace"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('i', "msgId", true, "Message Id"),
            CmdOption::new('t', "traceTopic", true, "The name value of message trace topic"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        admin: &dyn MQAdminExt,
        out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let opts = QueryMsgTraceByIdOptions::parse(args)?;
        let trace_topic = opts.trace_topic.clone().unwrap_or_else(|| DEFAULT_TRACE_TOPIC.to_string());
        // Java: `queryMessage(traceTopic, msgId, 64, 0, MAX)` 后解析 traceData；
        // 此处打印查询摘要（trace 行解析需 trace 编解码——偏差已注）。
        let result = admin
            .query_message(&trace_topic, &opts.msg_id, 64, 0, i64::MAX / 2)
            .map_err(SubCommandException::from_admin)?;
        let mut total = 0;
        for msgs in result.message_map.values() {
            total += msgs.len();
        }
        let _ = writeln!(
            out,
            "traceTopic={} msgId={} spans={}",
            trace_topic, opts.msg_id, total
        );
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// sendMessage
// ---------------------------------------------------------------------------

/// Java: `command/message/SendMessageCommand.java`。
#[derive(Debug, Clone, Default)]
pub struct SendMessageOptions {
    /// Java: `-t topic("Topic name")`。
    pub topic: Option<String>,
    /// Java: `-p body("UTF-8 string format of the message body")`。
    pub body: Option<String>,
    /// Java: `-k key("Message keys")`。
    pub key: Option<String>,
    /// Java: `-c tags("Message tags")`。
    pub tags: Option<String>,
    /// Java: `-b broker("Send message to target broker")`。
    pub broker: Option<String>,
    /// Java: `-i qid("Send message to target queue")`（`-b` 缺席时报错）。
    pub queue_id: Option<i32>,
    /// Java: `-m msgTraceEnable("Message Trace Enable, Default: false")`。
    pub msg_trace_enable: bool,
}

impl SendMessageOptions {
    /// Java: `-i` 需 `-b` 前置（`if (!hasOption('b')) return/help`——此处回错）；
    /// `-m` 经 `parseBoolean`（缺省 false）。
    pub fn parse(args: &CliArgs) -> Result<Self, SubCommandException> {
        let opt = |s: char| args.get(s).map(|v| v.trim().to_string());
        let qid = args
            .get('i')
            .map(|v| {
                v.trim().parse::<i32>().map_err(|_| {
                    SubCommandException::new("sendMessage: bad -i qid")
                })
            })
            .transpose()?;
        if qid.is_some() && args.get('b').is_none() {
            return Err(SubCommandException::new("sendMessage: -i qid requires -b broker"));
        }
        Ok(Self {
            topic: opt('t'),
            body: opt('p'),
            key: opt('k'),
            tags: opt('c'),
            broker: opt('b'),
            queue_id: qid,
            msg_trace_enable: args
                .get('m')
                .map(|v| v.trim().eq_ignore_ascii_case("true"))
                .unwrap_or(false),
        })
    }
}

/// Java: `command/message/SendMessageCommand.java`（实发——通道偏差见包注）。
#[derive(Debug, Default)]
pub struct SendMessageCommand;

impl SubCommand for SendMessageCommand {
    fn command_name(&self) -> &'static str {
        "sendMessage"
    }

    fn command_desc(&self) -> &'static str {
        "Send a message"
    }

    fn options(&self) -> Vec<CmdOption> {
        vec![
            CmdOption::new('t', "topic", true, "Topic name"),
            CmdOption::new('p', "body", true, "UTF-8 string format of the message body"),
            CmdOption::new('k', "key", true, "Message keys"),
            CmdOption::new('c', "tags", true, "Message tags"),
            CmdOption::new('b', "broker", true, "Send message to target broker"),
            CmdOption::new('i', "qid", true, "Send message to target queue"),
            CmdOption::new('m', "msgTraceEnable", true, "Message Trace Enable, Default: false"),
        ]
    }

    fn execute(
        &self,
        args: &CliArgs,
        _admin: &dyn MQAdminExt,
        _out: &mut dyn Write,
    ) -> Result<(), SubCommandException> {
        let _ = SendMessageOptions::parse(args)?;
        Err(SubCommandException::new(
            "sendMessage requires a live broker channel (no network producer in std-only build)",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::rebalance::MessageQueue;
    use crate::tools::admin::{DefaultMQAdminExt, QueryResult};
    use crate::tools::command::default_registry;

    // 注册表：11 项全（DecodeMessageIdCommond 未注册——initCommand 无此项）。
    #[test]
    fn message_commands_registered() {
        let r = default_registry();
        for n in [
            "checkMsgSendRT",
            "consumeMessage",
            "printMsgByQueue",
            "printMsg",
            "queryMsgById",
            "queryMsgByKey",
            "queryMsgByOffset",
            "queryMsgByUniqueKey",
            "QueryMsgTraceById",
            "sendMessage",
        ] {
            assert!(r.create(n).is_some(), "{}", n);
        }
        assert!(r.create("DecodeMessageId").is_none());
        assert_eq!(DecodeMessageIdCommand.command_name(), "DecodeMessageId");
    }

    // timestampFormat：纯数字直通（PrintMessageByQueueCommand.timestampFormat）。
    #[test]
    fn timestamp_format_plain() {
        assert_eq!(timestamp_format("123456"), 123456);
        assert_eq!(timestamp_format(""), 0);
    }

    // timestampFormat：yyyy-MM-dd#HH:mm:ss:SSS（UTC；1970-01-01#00:00:00:000 → 0）。
    #[test]
    fn timestamp_format_date_shape() {
        assert_eq!(timestamp_format("1970-01-01#00:00:00:000"), 0);
        assert_eq!(timestamp_format("1970-01-02#00:00:00:000"), 86_400_000);
        // 1.5 秒偏移。
        assert_eq!(timestamp_format("1970-01-01#00:00:01:500"), 1500);
        // 非法形状回 0（parseDate 抛错分支的内存等价）。
        assert_eq!(timestamp_format("not-a-date"), 0);
    }

    // decodeMessageId：7F0000017A11...（127.0.0.1:31249）。
    #[test]
    fn decode_message_id_ipv4() {
        // ip=127.0.0.1(7F000001) port=0x7A11=31249 offset=1。
        let d = decode_message_id("7F00000100007A110000000000000001").unwrap();
        assert_eq!(d.ip, "127.0.0.1");
        assert_eq!(d.port, 31249);
        assert_eq!(d.offset, 1);
        assert!(decode_message_id("short").is_err());
    }

    // DecodeMessageId 端到端。
    #[test]
    fn decode_command_e2e() {
        let mut admin = DefaultMQAdminExt::new();
        admin.start().unwrap();
        let cmd = DecodeMessageIdCommand;
        let a = CliArgs::parse(
            &["-i".to_string(), "7F00000100007A110000000000000001".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &admin, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().contains("127.0.0.1"));
    }

    // queryMsgByKey 恒量：maxNum=64，时间窗 0..i64::MAX（QueryMsgByKeySubCommand.java:77-83）。
    #[test]
    fn query_msg_by_key_constants() {
        struct Probe(std::cell::Cell<(i32, i64, i64)>);
        impl MQAdminExt for Probe {
            fn query_message(&self, _: &str, _: &str, m: i32, b: i64, e: i64)
                -> crate::tools::admin::AdminResult<QueryResult> {
                self.0.set((m, b, e));
                Ok(QueryResult::default())
            }
            fn view_message(&self, _: &str) -> crate::tools::admin::AdminResult<MessageExt> {
                Err(crate::tools::admin::AdminError::client("x"))
            }
            // 其余：DefaultMQAdminExtImpl 委托不可行（trait 无默认方法）——此处仅为探针，
            // 用 todo!() 以外的最小实现：其余方法一律回错。
            fn create_topic(&self, _: &str, _: &str, _: i32) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn create_topic_with_sys_flag(&self, _: &str, _: &str, _: i32, _: i32) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn search_offset(&self, _: &MessageQueue, _: i64) -> crate::tools::admin::AdminResult<i64> { Err(crate::tools::admin::AdminError::client("x")) }
            fn max_offset(&self, _: &MessageQueue) -> crate::tools::admin::AdminResult<i64> { Err(crate::tools::admin::AdminError::client("x")) }
            fn min_offset(&self, _: &MessageQueue) -> crate::tools::admin::AdminResult<i64> { Err(crate::tools::admin::AdminError::client("x")) }
            fn earliest_msg_store_time(&self, _: &MessageQueue) -> crate::tools::admin::AdminResult<i64> { Err(crate::tools::admin::AdminError::client("x")) }
            fn query_message_by_uniq_key(&self, _: &str, _: &str, _: i32, _: i64, _: i64) -> crate::tools::admin::AdminResult<QueryResult> { Err(crate::tools::admin::AdminError::client("x")) }
            fn start(&mut self) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn shutdown(&mut self) {}
            fn update_broker_config(&self, _: &str, _: &[(String, String)]) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_broker_config(&self, _: &str) -> crate::tools::admin::AdminResult<std::collections::BTreeMap<String, String>> { Err(crate::tools::admin::AdminError::client("x")) }
            fn create_and_update_topic_config(&self, _: &str, _: &crate::broker::client_manager::TopicConfig) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn create_and_update_plain_access_config(&self, _: &str, _: &crate::tools::admin::PlainAccessConfig) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn delete_plain_access_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn update_global_white_addr_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_broker_cluster_acl_version_info(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ClusterAclVersionInfo> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_broker_cluster_acl_config(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::AclConfig> { Err(crate::tools::admin::AdminError::client("x")) }
            fn create_and_update_subscription_group_config(&self, _: &str, _: &crate::broker::client_manager::SubscriptionGroupConfig) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_subscription_group_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::broker::client_manager::SubscriptionGroupConfig> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_topic_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::broker::client_manager::TopicConfig> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_topic_stats(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::TopicStatsTable> { Err(crate::tools::admin::AdminError::client("x")) }
            fn fetch_all_topic_list(&self) -> crate::tools::admin::AdminResult<crate::namesrv::route::TopicList> { Err(crate::tools::admin::AdminError::client("x")) }
            fn fetch_topics_by_cluster(&self, _: &str) -> crate::tools::admin::AdminResult<crate::namesrv::route::TopicList> { Err(crate::tools::admin::AdminError::client("x")) }
            fn fetch_broker_runtime_stats(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::KVTable> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_consume_stats(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ConsumeStats> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_consume_stats_by_topic(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ConsumeStats> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_broker_cluster_info(&self) -> crate::tools::admin::AdminResult<crate::tools::admin::ClusterInfo> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_topic_route_info(&self, _: &str) -> crate::tools::admin::AdminResult<crate::namesrv::route::TopicRouteData> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_consumer_connection_info(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ConsumerConnection> { Err(crate::tools::admin::AdminError::client("x")) }
            fn examine_producer_connection_info(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ProducerConnection> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_name_server_address_list(&self) -> Vec<String> { Vec::new() }
            fn wipe_write_perm_of_broker(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<i32> { Err(crate::tools::admin::AdminError::client("x")) }
            fn add_write_perm_of_broker(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<i32> { Err(crate::tools::admin::AdminError::client("x")) }
            fn put_kv_config(&self, _: &str, _: &str, _: &str) {}
            fn get_kv_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<String> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_kv_list_by_namespace(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::KVTable> { Err(crate::tools::admin::AdminError::client("x")) }
            fn delete_topic_in_broker(&self, _: &std::collections::HashSet<String>, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn delete_topic_in_name_server(&self, _: &std::collections::HashSet<String>, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn delete_subscription_group(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn delete_subscription_group_with_offset(&self, _: &str, _: &str, _: bool) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn create_and_update_kv_config(&self, _: &str, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn delete_kv_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn reset_offset_by_timestamp_old(&self, _: &str, _: &str, _: i64, _: bool) -> crate::tools::admin::AdminResult<Vec<crate::common::rollback_stats::RollbackStats>> { Err(crate::tools::admin::AdminError::client("x")) }
            fn reset_offset_by_timestamp(&self, _: &str, _: &str, _: i64, _: bool) -> crate::tools::admin::AdminResult<std::collections::BTreeMap<MessageQueue, i64>> { Err(crate::tools::admin::AdminError::client("x")) }
            fn reset_offset_new(&self, _: &str, _: &str, _: i64) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_consume_status(&self, _: &str, _: &str, _: &str) -> crate::tools::admin::AdminResult<std::collections::BTreeMap<String, std::collections::BTreeMap<MessageQueue, i64>>> { Err(crate::tools::admin::AdminError::client("x")) }
            fn create_or_update_order_conf(&self, _: &str, _: &str, _: bool) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn query_topic_consume_by_who(&self, _: &str) -> crate::tools::admin::AdminResult<crate::common::group_list::GroupList> { Err(crate::tools::admin::AdminError::client("x")) }
            fn query_consume_time_span(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<Vec<crate::tools::admin::QueueTimeSpan>> { Err(crate::tools::admin::AdminError::client("x")) }
            fn clean_expired_consumer_queue(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
            fn clean_expired_consumer_queue_by_addr(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
            fn clean_unused_topic(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
            fn clean_unused_topic_by_addr(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_consumer_running_info(&self, _: &str, _: &str, _: bool) -> crate::tools::admin::AdminResult<crate::client::client_remoting::ConsumerRunningInfo> { Err(crate::tools::admin::AdminError::client("x")) }
            fn consume_message_directly(&self, _: &str, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::client::client_remoting::ConsumeMessageDirectlyResult> { Err(crate::tools::admin::AdminError::client("x")) }
            fn consume_message_directly_by_topic(&self, _: &str, _: &str, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::client::client_remoting::ConsumeMessageDirectlyResult> { Err(crate::tools::admin::AdminError::client("x")) }
            fn message_track_detail(&self, _: &MessageExt) -> crate::tools::admin::AdminResult<Vec<crate::tools::admin::MessageTrack>> { Err(crate::tools::admin::AdminError::client("x")) }
            fn clone_group_offset(&self, _: &str, _: &str, _: &str, _: bool) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn view_broker_stats_data(&self, _: &str, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::BrokerStatsData> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_cluster_list(&self, _: &str) -> crate::tools::admin::AdminResult<std::collections::HashSet<String>> { Err(crate::tools::admin::AdminError::client("x")) }
            fn fetch_consume_stats_in_broker(&self, _: &str, _: bool, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::ConsumeStatsList> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_topic_cluster_list(&self, _: &str) -> crate::tools::admin::AdminResult<std::collections::HashSet<String>> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_all_subscription_group(&self, _: &str, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::SubscriptionGroupWrapper> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_user_subscription_group(&self, _: &str, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::SubscriptionGroupWrapper> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_all_topic_config(&self, _: &str, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::TopicConfigSerializeWrapper> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_user_topic_config(&self, _: &str, _: bool, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::TopicConfigSerializeWrapper> { Err(crate::tools::admin::AdminError::client("x")) }
            fn update_consume_offset(&self, _: &str, _: &str, _: &MessageQueue, _: i64) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn update_name_server_config(&self, _: &[(String, String)], _: &[String]) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
            fn get_name_server_config(&self, _: &[String]) -> crate::tools::admin::AdminResult<std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>>> { Err(crate::tools::admin::AdminError::client("x")) }
            fn query_consume_queue(&self, _: &str, _: &str, _: i32, _: i64, _: i32, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::QueryConsumeQueueResponseBody> { Err(crate::tools::admin::AdminError::client("x")) }
            fn resume_check_half_message(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
            fn resume_check_half_message_by_topic(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
        }
        let probe = Probe(std::cell::Cell::new((0, 0, 0)));
        let cmd = QueryMsgByKeySubCommand;
        let a = CliArgs::parse(
            &["-t".to_string(), "T".to_string(), "-k".to_string(), "K".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &probe, &mut out).unwrap();
        assert_eq!(probe.0.get(), (64, 0, i64::MAX));
        // Java 表头 `"%-50s %4s %40s%n", "#Message ID", "#QID", "#Offset"`（:80-82）。
        let text = String::from_utf8(out).unwrap();
        assert!(text.starts_with(&format!("{:<50} {:>4} {:>40}\n", "#Message ID", "#QID", "#Offset")));
    }

    // printMsg -d 缺省 true（与 printMsgByQueue 相反——PrintMessageSubCommand.java）。
    #[test]
    fn print_msg_body_default_true() {
        let o = PrintMessageOptions::parse(&CliArgs::parse(&[], &PrintMessageSubCommand.options()));
        assert!(o.print_body);
        assert_eq!(o.charset_name, "UTF-8");
        assert_eq!(o.sub_expression, "*");
        let o = PrintMessageByQueueOptions::parse(&CliArgs::parse(&[], &PrintMessageByQueueCommand.options()));
        assert!(!o.print_body);
    }

    // sendMessage -i 需 -b 前置。
    #[test]
    fn send_message_qid_requires_broker() {
        let spec = SendMessageCommand.options();
        let a = CliArgs::parse(&["-i".to_string(), "0".to_string()], &spec);
        assert!(SendMessageOptions::parse(&a).is_err());
    }

    // -- D5 E1-E4 回归 ---------------------------------------------------------

    /// D5 E1：`print_message` 行格式与 `PrintMessageSubCommand.java:48-53` 同形
    /// （`MSGID: %s %s BODY: %s`；`printBody=false` → `NOT PRINT BODY`）。
    #[test]
    fn print_message_verbatim_format() {
        let mut msg = test_ext("T", "TagA", "K1", b"hi".to_vec());
        msg.set_msg_id("MSGID-1".to_string());
        let mut out = Vec::new();
        print_message(std::slice::from_ref(&msg), "UTF-8", true, &mut out);
        let text = String::from_utf8(out).unwrap();
        assert!(text.starts_with("MSGID: MSGID-1 MessageExt [brokerName=null, "), "{}", text);
        assert!(text.contains("toString()=Message{topic='T'"));
        assert!(text.trim_end().ends_with("BODY: hi"), "{}", text);

        let mut out = Vec::new();
        print_message(std::slice::from_ref(&msg), "UTF-8", false, &mut out);
        assert!(String::from_utf8(out).unwrap().trim_end().ends_with("BODY: NOT PRINT BODY"));

        // 未知字符集：整条跳过（Java 空 catch 面）。
        let mut out = Vec::new();
        print_message(std::slice::from_ref(&msg), "GBK", true, &mut out);
        assert!(out.is_empty());
    }

    /// D5 E1：`print_message_by_queue` 的 `printMsg` 守卫（`PrintMessageByQueueCommand.java:89-102`）。
    #[test]
    fn print_message_by_queue_guard() {
        let mut msg = test_ext("T", "TagA", "K1", b"hi".to_vec());
        msg.set_msg_id("MSGID-1".to_string());
        let mut out = Vec::new();
        print_message_by_queue(std::slice::from_ref(&msg), "UTF-8", false, true, &mut out);
        assert!(out.is_empty());
        print_message_by_queue(std::slice::from_ref(&msg), "UTF-8", true, true, &mut out);
        assert!(String::from_utf8(out).unwrap().starts_with("MSGID: MSGID-1 "));
    }

    /// D5 E2：逐消息行 `%-50s %4d %40d`（`QueryMsgByKeySubCommand.java:77-83`）。
    #[test]
    fn query_msg_by_key_rows() {
        let mut msg = test_ext("T", "TagA", "K1", b"hi".to_vec());
        msg.set_msg_id("ID-9".to_string());
        msg.set_queue_id(3);
        msg.set_queue_offset(71);
        let probe = MsgProbe::default();
        probe.query_result.replace({
            let mut r = QueryResult::default();
            r.message_map.insert(test_mq("T"), vec![msg]);
            r
        });
        let cmd = QueryMsgByKeySubCommand;
        let a = CliArgs::parse(
            &["-t".to_string(), "T".to_string(), "-k".to_string(), "K".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &probe, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        let mut lines = text.lines();
        assert_eq!(
            lines.next().unwrap(),
            &format!("{:<50} {:>4} {:>40}", "#Message ID", "#QID", "#Offset")
        );
        assert_eq!(lines.next().unwrap(), &format!("{:<50} {:>4} {:>40}", "ID-9", 3, 71));
    }

    /// D5 E3：`-i` 逗号切分逐 id `consumeMessageDirectly`（3 参），空 token 压掉。
    #[test]
    fn query_msg_by_id_comma_direct() {
        let probe = MsgProbe::default();
        let cmd = QueryMsgByIdSubCommand;
        let a = CliArgs::parse(
            &[
                "-i".to_string(), "a, b,,c ".to_string(),
                "-g".to_string(), "G".to_string(),
                "-d".to_string(), "C".to_string(),
            ],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &probe, &mut out).unwrap();
        assert_eq!(
            probe.direct_ids.borrow().clone(),
            vec![
                ("G".to_string(), "C".to_string(), "a".to_string()),
                ("G".to_string(), "C".to_string(), "b".to_string()),
                ("G".to_string(), "C".to_string(), "c".to_string()),
            ]
        );
        // Java `printf("%s", result)` 无换行——三条结果直接拼接。
        assert_eq!(String::from_utf8(out).unwrap().matches("ConsumeMessageDirectlyResult [").count(), 3);
    }

    /// D5 E3：`-s true` 逐 id resend（prepare 行后通道错）；`-s false` 无动作。
    #[test]
    fn query_msg_by_id_resend() {
        let probe = MsgProbe::default();
        probe.view_msg.replace(Some(test_ext("T", "TagA", "K1", b"b".to_vec())));
        let cmd = QueryMsgByIdSubCommand;
        let a = CliArgs::parse(
            &["-i".to_string(), "X".to_string(), "-s".to_string(), "true".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        assert!(cmd.execute(&a, &probe, &mut out).is_err());
        assert_eq!(String::from_utf8(out).unwrap(), "prepare resend msg. originalMsgId=X");

        let a = CliArgs::parse(
            &["-i".to_string(), "X".to_string(), "-s".to_string(), "false".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &probe, &mut out).unwrap();
        assert!(out.is_empty());
        // view 只在 resend-true 分支发生一次。
        assert_eq!(probe.view_ids.borrow().len(), 1);
    }

    /// D5 E3：无 `-g/-d/-s` 时逗号切分逐 id `queryById`（详情行，非 `print_message` 复用）。
    #[test]
    fn query_msg_by_id_comma_query() {
        let probe = MsgProbe::default();
        probe.view_msg.replace(Some(test_ext("T", "TagA", "K1", b"b".to_vec())));
        probe.tracks.replace(Vec::new());
        let cmd = QueryMsgByIdSubCommand;
        let a = CliArgs::parse(&["-i".to_string(), "m1,m2".to_string()], &cmd.options());
        let mut out = Vec::new();
        cmd.execute(&a, &probe, &mut out).unwrap();
        assert_eq!(probe.view_ids.borrow().clone(), vec!["m1".to_string(), "m2".to_string()]);
        let text = String::from_utf8(out).unwrap();
        assert_eq!(text.matches("OffsetID:").count(), 2);
        assert!(text.contains("WARN: No Consumer"));
    }

    /// D5 E4：`-t` 必填（`QueryMsgByUniqueKeySubCommand.java:149-165`）。
    #[test]
    fn query_msg_by_unique_key_topic_required() {
        let cmd = QueryMsgByUniqueKeySubCommand;
        let a = CliArgs::parse(&["-i".to_string(), "X".to_string()], &cmd.options());
        assert!(QueryMsgByUniqueKeyOptions::parse(&a).is_err());
    }

    /// D5 E4：`-g && -d` 走 4 参 `consumeMessageDirectlyByTopic`（`:184`）。
    #[test]
    fn query_msg_by_unique_key_direct_4args() {
        let probe = MsgProbe::default();
        let cmd = QueryMsgByUniqueKeySubCommand;
        let a = CliArgs::parse(
            &[
                "-i".to_string(), "U".to_string(),
                "-t".to_string(), "TT".to_string(),
                "-g".to_string(), "G".to_string(),
                "-d".to_string(), "C".to_string(),
            ],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &probe, &mut out).unwrap();
        assert_eq!(
            probe.direct_topic.borrow().clone(),
            vec![("G".to_string(), "C".to_string(), "TT".to_string(), "U".to_string())]
        );
        assert!(String::from_utf8(out).unwrap().starts_with("ConsumeMessageDirectlyResult ["));
    }

    /// D5 E4：按 `storeTimestamp` 排序 + 非 `showAll` 仅首条 + `showMessage` 详情（`:65-71`）。
    #[test]
    fn query_msg_by_unique_key_sort_and_show() {
        let mut late = test_ext("TT", "TagA", "K1", b"late".to_vec());
        late.set_msg_id("LATE".to_string());
        late.set_store_timestamp(2000);
        let mut early = test_ext("TT", "TagA", "K1", b"early".to_vec());
        early.set_msg_id("EARLY".to_string());
        early.set_store_timestamp(1000);
        let probe = MsgProbe::default();
        probe.uniq_result.replace({
            let mut r = QueryResult::default();
            // 故意倒序放入：详情输出必须按 storeTimestamp 正序。
            r.message_map.insert(test_mq("TT"), vec![late, early]);
            r
        });
        probe.tracks.replace(Vec::new());
        let cmd = QueryMsgByUniqueKeySubCommand;
        let a = CliArgs::parse(
            &["-i".to_string(), "U".to_string(), "-t".to_string(), "TT".to_string()],
            &cmd.options(),
        );
        let mut out = Vec::new();
        cmd.execute(&a, &probe, &mut out).unwrap();
        // end 恒量 Long.MAX_VALUE（:53-63）。
        assert_eq!(probe.uniq_args.borrow()[0].2, 32);
        assert_eq!(probe.uniq_args.borrow()[0].4, i64::MAX);
        let text = String::from_utf8(out).unwrap();
        // 非 showAll 仅一条，且为 storeTimestamp 最小者（body 文件名即 msgId）。
        assert_eq!(text.matches("Topic:").count(), 1);
        assert!(text.contains("/EARLY"), "{}", text);
        // showMessage 无 OffsetID 行（与 queryById printMsg 的差异面）。
        assert!(!text.contains("OffsetID:"));

        let probe = MsgProbe::default();
        probe.uniq_result.replace({
            let mut r = QueryResult::default();
            let mut late = test_ext("TT", "TagA", "K1", b"late".to_vec());
            late.set_msg_id("LATE".to_string());
            late.set_store_timestamp(2000);
            let mut early = test_ext("TT", "TagA", "K1", b"early".to_vec());
            early.set_msg_id("EARLY".to_string());
            early.set_store_timestamp(1000);
            r.message_map.insert(test_mq("TT"), vec![late, early]);
            r
        });
        probe.tracks.replace(Vec::new());
        let a = CliArgs::parse(
            &[
                "-i".to_string(), "U".to_string(),
                "-t".to_string(), "TT".to_string(),
                "-a".to_string(),
            ],
            &cmd.options(),
        );
        // `-a` 为无参 flag：`args.has('a')` 在值缺席时仍为真（CliArgs flag 计 "true"）。
        let mut out = Vec::new();
        cmd.execute(&a, &probe, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert_eq!(text.matches("Topic:").count(), 2);
        let early_pos = text.find("/EARLY").unwrap();
        let late_pos = text.find("/LATE").unwrap();
        assert!(early_pos < late_pos);
    }

    fn test_mq(topic: &str) -> MessageQueue {
        MessageQueue { topic: topic.to_string(), broker_name: "b".to_string(), queue_id: 0 }
    }

    fn test_ext(topic: &str, tags: &str, keys: &str, body: Vec<u8>) -> MessageExt {
        use std::net::{Ipv4Addr, SocketAddrV4};
        let addr = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = MessageExt::new(topic, body, addr);
        ext.message.set_tags(tags);
        ext.message.set_keys(keys);
        // 详情行经 create_body_file 落盘（Java 同为实写）：默认非空 id，调用方可覆盖。
        ext.set_msg_id("TEST-MSG-ID".to_string());
        ext
    }

    /// D5 E3/E4 回归探针：记录调用并返回预置数据（其余方法一律回错）。
    #[derive(Default)]
    struct MsgProbe {
        view_ids: std::cell::RefCell<Vec<String>>,
        query_args: std::cell::RefCell<Vec<(String, String, i32, i64, i64)>>,
        uniq_args: std::cell::RefCell<Vec<(String, String, i32, i64, i64)>>,
        direct_ids: std::cell::RefCell<Vec<(String, String, String)>>,
        direct_topic: std::cell::RefCell<Vec<(String, String, String, String)>>,
        view_msg: std::cell::RefCell<Option<MessageExt>>,
        query_result: std::cell::RefCell<QueryResult>,
        uniq_result: std::cell::RefCell<QueryResult>,
        tracks: std::cell::RefCell<Vec<crate::tools::admin::MessageTrack>>,
    }

    impl MQAdminExt for MsgProbe {
        fn query_message(&self, t: &str, k: &str, m: i32, b: i64, e: i64)
            -> crate::tools::admin::AdminResult<QueryResult> {
            self.query_args.borrow_mut().push((t.to_string(), k.to_string(), m, b, e));
            Ok(self.query_result.borrow().clone())
        }
        fn view_message(&self, id: &str) -> crate::tools::admin::AdminResult<MessageExt> {
            self.view_ids.borrow_mut().push(id.to_string());
            self.view_msg.borrow().clone().ok_or_else(|| crate::tools::admin::AdminError::client("x"))
        }
        fn query_message_by_uniq_key(&self, t: &str, k: &str, m: i32, b: i64, e: i64)
            -> crate::tools::admin::AdminResult<QueryResult> {
            self.uniq_args.borrow_mut().push((t.to_string(), k.to_string(), m, b, e));
            Ok(self.uniq_result.borrow().clone())
        }
        fn consume_message_directly(&self, g: &str, c: &str, id: &str)
            -> crate::tools::admin::AdminResult<crate::client::client_remoting::ConsumeMessageDirectlyResult> {
            self.direct_ids.borrow_mut().push((g.to_string(), c.to_string(), id.to_string()));
            Ok(crate::client::client_remoting::ConsumeMessageDirectlyResult {
                order: false, auto_commit: true,
                consume_result: "CONSUME_SUCCESS".to_string(), remark: String::new(),
            })
        }
        fn consume_message_directly_by_topic(&self, g: &str, c: &str, t: &str, id: &str)
            -> crate::tools::admin::AdminResult<crate::client::client_remoting::ConsumeMessageDirectlyResult> {
            self.direct_topic.borrow_mut().push((g.to_string(), c.to_string(), t.to_string(), id.to_string()));
            Ok(crate::client::client_remoting::ConsumeMessageDirectlyResult {
                order: false, auto_commit: true,
                consume_result: "CONSUME_SUCCESS".to_string(), remark: String::new(),
            })
        }
        fn message_track_detail(&self, _: &MessageExt)
            -> crate::tools::admin::AdminResult<Vec<crate::tools::admin::MessageTrack>> {
            Ok(self.tracks.borrow().clone())
        }
        fn create_topic(&self, _: &str, _: &str, _: i32) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn create_topic_with_sys_flag(&self, _: &str, _: &str, _: i32, _: i32) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn search_offset(&self, _: &MessageQueue, _: i64) -> crate::tools::admin::AdminResult<i64> { Err(crate::tools::admin::AdminError::client("x")) }
        fn max_offset(&self, _: &MessageQueue) -> crate::tools::admin::AdminResult<i64> { Err(crate::tools::admin::AdminError::client("x")) }
        fn min_offset(&self, _: &MessageQueue) -> crate::tools::admin::AdminResult<i64> { Err(crate::tools::admin::AdminError::client("x")) }
        fn earliest_msg_store_time(&self, _: &MessageQueue) -> crate::tools::admin::AdminResult<i64> { Err(crate::tools::admin::AdminError::client("x")) }
        fn start(&mut self) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn shutdown(&mut self) {}
        fn update_broker_config(&self, _: &str, _: &[(String, String)]) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_broker_config(&self, _: &str) -> crate::tools::admin::AdminResult<std::collections::BTreeMap<String, String>> { Err(crate::tools::admin::AdminError::client("x")) }
        fn create_and_update_topic_config(&self, _: &str, _: &crate::broker::client_manager::TopicConfig) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn create_and_update_plain_access_config(&self, _: &str, _: &crate::tools::admin::PlainAccessConfig) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn delete_plain_access_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn update_global_white_addr_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_broker_cluster_acl_version_info(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ClusterAclVersionInfo> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_broker_cluster_acl_config(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::AclConfig> { Err(crate::tools::admin::AdminError::client("x")) }
        fn create_and_update_subscription_group_config(&self, _: &str, _: &crate::broker::client_manager::SubscriptionGroupConfig) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_subscription_group_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::broker::client_manager::SubscriptionGroupConfig> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_topic_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::broker::client_manager::TopicConfig> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_topic_stats(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::TopicStatsTable> { Err(crate::tools::admin::AdminError::client("x")) }
        fn fetch_all_topic_list(&self) -> crate::tools::admin::AdminResult<crate::namesrv::route::TopicList> { Err(crate::tools::admin::AdminError::client("x")) }
        fn fetch_topics_by_cluster(&self, _: &str) -> crate::tools::admin::AdminResult<crate::namesrv::route::TopicList> { Err(crate::tools::admin::AdminError::client("x")) }
        fn fetch_broker_runtime_stats(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::KVTable> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_consume_stats(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ConsumeStats> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_consume_stats_by_topic(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ConsumeStats> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_broker_cluster_info(&self) -> crate::tools::admin::AdminResult<crate::tools::admin::ClusterInfo> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_topic_route_info(&self, _: &str) -> crate::tools::admin::AdminResult<crate::namesrv::route::TopicRouteData> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_consumer_connection_info(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ConsumerConnection> { Err(crate::tools::admin::AdminError::client("x")) }
        fn examine_producer_connection_info(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::ProducerConnection> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_name_server_address_list(&self) -> Vec<String> { Vec::new() }
        fn wipe_write_perm_of_broker(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<i32> { Err(crate::tools::admin::AdminError::client("x")) }
        fn add_write_perm_of_broker(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<i32> { Err(crate::tools::admin::AdminError::client("x")) }
        fn put_kv_config(&self, _: &str, _: &str, _: &str) {}
        fn get_kv_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<String> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_kv_list_by_namespace(&self, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::KVTable> { Err(crate::tools::admin::AdminError::client("x")) }
        fn delete_topic_in_broker(&self, _: &std::collections::HashSet<String>, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn delete_topic_in_name_server(&self, _: &std::collections::HashSet<String>, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn delete_subscription_group(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn delete_subscription_group_with_offset(&self, _: &str, _: &str, _: bool) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn create_and_update_kv_config(&self, _: &str, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn delete_kv_config(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn reset_offset_by_timestamp_old(&self, _: &str, _: &str, _: i64, _: bool) -> crate::tools::admin::AdminResult<Vec<crate::common::rollback_stats::RollbackStats>> { Err(crate::tools::admin::AdminError::client("x")) }
        fn reset_offset_by_timestamp(&self, _: &str, _: &str, _: i64, _: bool) -> crate::tools::admin::AdminResult<std::collections::BTreeMap<MessageQueue, i64>> { Err(crate::tools::admin::AdminError::client("x")) }
        fn reset_offset_new(&self, _: &str, _: &str, _: i64) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_consume_status(&self, _: &str, _: &str, _: &str) -> crate::tools::admin::AdminResult<std::collections::BTreeMap<String, std::collections::BTreeMap<MessageQueue, i64>>> { Err(crate::tools::admin::AdminError::client("x")) }
        fn create_or_update_order_conf(&self, _: &str, _: &str, _: bool) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn query_topic_consume_by_who(&self, _: &str) -> crate::tools::admin::AdminResult<crate::common::group_list::GroupList> { Err(crate::tools::admin::AdminError::client("x")) }
        fn query_consume_time_span(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<Vec<crate::tools::admin::QueueTimeSpan>> { Err(crate::tools::admin::AdminError::client("x")) }
        fn clean_expired_consumer_queue(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
        fn clean_expired_consumer_queue_by_addr(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
        fn clean_unused_topic(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
        fn clean_unused_topic_by_addr(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_consumer_running_info(&self, _: &str, _: &str, _: bool) -> crate::tools::admin::AdminResult<crate::client::client_remoting::ConsumerRunningInfo> { Err(crate::tools::admin::AdminError::client("x")) }
        fn clone_group_offset(&self, _: &str, _: &str, _: &str, _: bool) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn view_broker_stats_data(&self, _: &str, _: &str, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::BrokerStatsData> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_cluster_list(&self, _: &str) -> crate::tools::admin::AdminResult<std::collections::HashSet<String>> { Err(crate::tools::admin::AdminError::client("x")) }
        fn fetch_consume_stats_in_broker(&self, _: &str, _: bool, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::ConsumeStatsList> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_topic_cluster_list(&self, _: &str) -> crate::tools::admin::AdminResult<std::collections::HashSet<String>> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_all_subscription_group(&self, _: &str, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::SubscriptionGroupWrapper> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_user_subscription_group(&self, _: &str, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::SubscriptionGroupWrapper> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_all_topic_config(&self, _: &str, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::TopicConfigSerializeWrapper> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_user_topic_config(&self, _: &str, _: bool, _: i64) -> crate::tools::admin::AdminResult<crate::tools::admin::TopicConfigSerializeWrapper> { Err(crate::tools::admin::AdminError::client("x")) }
        fn update_consume_offset(&self, _: &str, _: &str, _: &MessageQueue, _: i64) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn update_name_server_config(&self, _: &[(String, String)], _: &[String]) -> crate::tools::admin::AdminResult<()> { Err(crate::tools::admin::AdminError::client("x")) }
        fn get_name_server_config(&self, _: &[String]) -> crate::tools::admin::AdminResult<std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>>> { Err(crate::tools::admin::AdminError::client("x")) }
        fn query_consume_queue(&self, _: &str, _: &str, _: i32, _: i64, _: i32, _: &str) -> crate::tools::admin::AdminResult<crate::tools::admin::QueryConsumeQueueResponseBody> { Err(crate::tools::admin::AdminError::client("x")) }
        fn resume_check_half_message(&self, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
        fn resume_check_half_message_by_topic(&self, _: &str, _: &str) -> crate::tools::admin::AdminResult<bool> { Err(crate::tools::admin::AdminError::client("x")) }
    }
}
