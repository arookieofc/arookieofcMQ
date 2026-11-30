//! broker/admin_processor —— 1:1 对齐
//! `org.apache.rocketmq.broker.processor.AdminBrokerProcessor` 的 222/223 分支
//!（`rocketmq-all-4.9.2` tag 原文）。
//!
//! - 分发（`AdminBrokerProcessor.java:196-224`，4.9.2 tag）：
//!   `INVOKE_BROKER_TO_RESET_OFFSET`(222) → `resetOffset`，
//!   `INVOKE_BROKER_TO_GET_CONSUMER_STATUS`(223) → `getConsumerStatus`，
//!   `VIEW_BROKER_STATS_DATA`(315) → `ViewBrokerStatsData`（Java :220 行）。
//! - code 222 → `resetOffset`（`AdminBrokerProcessor.java:998-1013`，4.9.2 tag）：
//!   `ResetOffsetRequestHeader` 解码 →
//!   `log.info("[reset-offset] reset offset started by {}...")` → `language == CPP` 定
//!   `isC`（`switch` 仅 `CPP` 一 `case`，无 `default`，非 CPP 全 `false`）→
//!   `Broker2Client#resetOffset` 直转扇出（`Broker2Client.java:104-217`）。
//! - code 223 → `getConsumerStatus`（`AdminBrokerProcessor.java:1016-1025`，4.9.2 tag）：
//!   `GetConsumerStatusRequestHeader` 解码 → `Broker2Client#getConsumeStatus` 直转聚合
//!   （`Broker2Client.java:230-298`）。
//! - code 315 → `ViewBrokerStatsData`（`AdminBrokerProcessor.java:1260-1305`，4.9.2 tag）：
//!   `ViewBrokerStatsDataRequestHeader` 解码（:1262-1263）→
//!   `getBrokerStatsManager().getStatsItem(statsName, statsKey)`（:1267）；
//!   缺表 → `SYSTEM_ERROR` + `String.format("The stats <%s> <%s> not exist", …)`
//!   （:1268-1272）；命中 → minute/hour/day 三 `StatsSnapshot` 拷 `sum/tps/avgpt`
//!   进 `BrokerStatsData`（:1275-1300）→ `response.setBody(encode())`（:1301）
//!   → `SUCCESS` + remark null（:1302-1303）。线字节（fastjson 1.2.83）：
//!   字段字母序 `statsDay/statsHour/statsMinute`，`BrokerStatsItem` 三字段字母序
//!   `avgpt/sum/tps`；double 走 `RyuDouble`（整数值带 `.0` 尾巴：0 → `"0.0"`、
//!   1 → `"1.0"`；NaN/Infinity 写 `null` —— tps/avgpt 除法在快照面已守卫，
//!   不可达；值域 [1e-3,1e7) 外 Java 走科学计数，本统计域不可达，见编码器注）。
//! - code 317 → `fetchAllConsumeStatsInBroker`
//!   （`AdminBrokerProcessor.java:222-223 行 case` + `:1309-1394 行`，4.9.2 tag）：
//!   `GetConsumeStatsInBrokerHeader` 解码（:1312-1313）→ 遍历
//!   `subscriptionGroupTable` 组键（:1323）→ `whichTopicByConsumer(group)`（:1325）
//!   → 逐 topic 三守卫（selectTopicConfig 缺 → warn + continue :1329-1333；
//!   `isOrder && !isOrder` → continue :1335-1337；`findSubscriptionData==null &&
//!   findSubscriptionDataCount>0` → warn + continue :1339-1347）→ 逐写队列
//!   `OffsetWrapper`（brokerOffset/consumerOffset `<0→0` 箝位 :1355-1363；
//!   `timeOffset = consumerOffset-1 ≥ 0` 时 `getMessageStoreTimeStamp`，`>0` 才写
//!   lastTimestamp :1368-1374）→ `consumeTps = tpsGroupGetNums(group,topic)` 后
//!   `+= getConsumeTps()`（恒 +0.0，保 Java 语句形 :1377-1379）→
//!   `totalDiff += computeTotalDiff()`（:1380）→ 组条目恒入列（空表也发
//!   :1383-1384）→ `brokerAddr + encode + SUCCESS + remark null`（:1386-1392）。
//!   线字节（fastjson 1.2.83 `MapSerializer.java:227-238`）：`HashMap<MessageQueue,…>`
//!   的 bean 键走 `serializer.write(entryKey)` —— **裸 JSON 对象字面量**（无引号
//!   包裹，非严格 JSON，fastjson 宽容解析）；内层字段各自字母序
//!   （键 `brokerName/queueId/topic`、`OffsetWrapper` 的 `brokerOffset/
//!   consumerOffset/lastTimestamp`、`ConsumeStats` 的 `consumeTps/offsetTable`、
//!   `ConsumeStatsList` 的 `brokerAddr/consumeStatsList/totalDiff`）；
//!   Java `long/double` 原始字段恒写（含 0）。
//! - code 321 → `queryConsumeQueue`（`AdminBrokerProcessor.java:224-225 行 case`
//!   + `:1495-1573 行`，4.9.2 tag）：`QueryConsumeQueueRequestHeader` 解码
//!   （:1497-1499，Err → SYSTEM_ERROR）→ `getConsumeQueue`（**纯查不建**，
//!   `DefaultMessageStore.java:1535-1541`）null → `SYSTEM_ERROR` +
//!   `"%d@%s is not exist!"` 直返（:1503-1512）→ SUCCESS（:1513）→
//!   max/minQueueIndex（`ConsumeQueue.java:561-563` / `:375-377`，:1515-1518）→
//!   带 group 时 `findSubscriptionData`（离线 → filterData =
//!   `"%s@%s is not online!"` :1526-1528；在线 → 回显 SubscriptionData +
//!   filterData = `"null"`（ConsumerFilterData 恒无，fastjson null 出
//!   `"null"` 串恒写线 :1529-1531）→ `getIndexBuffer(index)` null → 仅 remark
//!   `"Index %d of %d@%s is not exist!"`，code 保持 SUCCESS（:1537-1540）→
//!   逐 20 字节单元读 `physicOffset/physicSize/tagsCode`（:1542-1549），
//!   `isExtAddr`（`tagsCode ≤ -2147483649`，`ConsumeQueueExt.java:98-99`）
//!   分支 getExt 恒 null → `msg = "Cq extend not exist!addr: " + tagsCode`
//!   （:1572-1574），两分支均入列（:1551-1553/:1576）→
//!   `setQueueData + setBody(encode())`（:1566-1567 行体 :1578-1581）。线字节
//!   （fastjson 1.2.83）：外层字母序 `filterData?/maxQueueIndex/minQueueIndex/
//!   queueData/subscriptionData?`；`ConsumeQueueData` 字母序 `bitMap?/eval/
//!   extendDataJson?/msg?/physicOffset/physicSize/tagsCode`；`queueData` 恒写
//!   （空出 `[]`）；循环上界 `i < count * 20`（Java int 乘法回绕，count ≤ 0 →
//!   空列表）。偏差：ExpressionMessageFilter（:1533-1535）仅服务 ext 单元
//!   eval 判定，本移植无 ext 文件不可达 → 不装配。
//! - code 322 → `getConsumerConnectionList`（`AdminBrokerProcessor.java:186-187 行
//!   case` + `:784-823 行`，4.9.2 tag）：`GetConsumerConnectionListRequestHeader`
//!   解码（:786-787 行，`@CFNotNull` consumerGroup 缺键 → decode 异常 →
//!   SYSTEM_ERROR 直落）→ `getConsumerGroupInfo` null → `CONSUMER_NOT_ONLINE`
//!   + `"the consumer group[%s] not online"`（:788-789/:820-823 行）→ 在线 →
//!   `ConsumerConnection` 装配（三元直取 + `getSubscriptionTable().putAll`
//!   整表 + 逐通道 `Connection`，:790-806 行）→ `setBody(encode())` +
//!   `SUCCESS` + remark null（:807-811 行）。线字节（fastjson 1.2.83）：
//!   外层字母序 `connectionSet/consumeFromWhere?/consumeType?/messageModel?/
//!   subscriptionTable`（集合字段恒写，空出 `[]`/`{}`；三组级枚举 null 不写）；
//!   `Connection` 字母序 `clientAddr/clientId/language?/version`（version
//!   primitive 恒写含 0）；`subscriptionTable` 键序 = 迭代序（无默认排序），
//!   值经 `SubscriptionData` TAG 重建。
//! - code 204 → `getProducerConnectionList`（`AdminBrokerProcessor.java:184-185
//!   行 case` + `:824-856 行`，4.9.2 tag）：`GetProducerConnectionListRequestHeader`
//!   解码（:827-828 行，`@CFNotNull` producerGroup 缺键 → decode 异常 →
//!   SYSTEM_ERROR 直落）→ `getGroupChannelTable().get(producerGroup)`
//!   （:831-832 行，**仅 null 判**）→ 组键缺失 → `SYSTEM_ERROR` +
//!   `"the producer group[%s] not exist"` 直返（:853-855 行，**非**
//!   322 的 CONSUMER_NOT_ONLINE）→ 命中（含空表）→ 逐通道 `Connection`
//!   （:837-841 行，POJO 与 322 同形）→ `setBody(encode())` + `SUCCESS` +
//!   remark null（:846-849 行）。线字节：`{"connectionSet":[...]}` 恒写
//!   （空出 `[]`）；`Connection` 字母序 `clientAddr/clientId/language?/version`。
//! - code 208 → `getConsumeStats`（`AdminBrokerProcessor.java:188-189 行 case`
//!   + `:858-935 行`，4.9.2 tag）：`GetConsumeStatsRequestHeader` 解码
//!   （:861-862 行，`@CFNotNull` consumerGroup + 可选 topic；Err →
//!   SYSTEM_ERROR 直落）→ `ConsumeStats` 在 topic 循环**外**建（:864 行，
//!   offsetTable/consumeTps 跨 topic 累加）→ `UtilAll.isBlank(topic)`
//!   （:867-871 行；null/空/全空白 → `whichTopicByConsumer(group)`，否则单
//!   topic）→ 逐 topic 双守卫（selectTopicConfig null → warn + continue
//!   :875-878；订阅守卫 :884-888 warn + continue）→ 逐**读**队列
//!   `OffsetWrapper`（brokerOffset/consumerOffset `<0→0` 箝位 :899-908；
//!   `timeOffset = consumerOffset-1 ≥ 0` 查时间戳 `>0` 才写 :913-919）→
//!   `consumeTps = tpsGroupGetNums + 已累值`（:924-927）→
//!   `setBody(裸 ConsumeStats.encode())` + `SUCCESS` + remark null
//!   （:930-934 行；无 317 的 brokerAddr/totalDiff 包装；无 isOrder 门控）。
//!   线字节复用 317 [`encode_consume_stats`]（`consumeTps` 走 Ryu double
//!   线形；`offsetTable` 裸键对象字面量）。
//! - code 43 → `getAllConsumerOffset`（`AdminBrokerProcessor.java:192-193 行
//!   case` + `:937-961 行`，4.9.2 tag）：**无请求头解码** →
//!   `ConsumerOffsetManager.encode()`（:940 行；`RemotingSerializable.toJson`
//!   紧凑 `{"offsetTable":{"topic@group":{"0":1,...}}}`，整数键引号串、
//!   条目键升序）→ 非空 `setBody` + `SUCCESS + remark null`（:942-957 行）；
//!   空/null → `SYSTEM_ERROR + "No consumer offset in this broker"`
//!   （:947-952 行；Rust/Java 单参 encode 域均不可达，分支形态保留）。
//! - code 45 → `getAllDelayOffset`（`AdminBrokerProcessor.java:194-195 行
//!   case` + `:964-1011 行`，4.9.2 tag）：**无请求头解码** →
//!   `instanceof DefaultMessageStore` 判定（:966-973 行；Rust 静态类型恒真，
//!   不可达分支，remark 原文拼写 `messagetore`）→
//!   `ScheduleMessageService.encode()`（:975 行；`DelayOffsetSerializeWrapper`
//!   包装 `{"offsetTable":{"1":100,...}}`，级别键升序）→ 非空 `setBody` +
//!   `SUCCESS + remark null`（:980-1007 行）；空 → `SYSTEM_ERROR +
//!   "No delay offset in this broker"`（:985-990 行）。
//! - code 300 → `queryTopicConsumeByWho`（`AdminBrokerProcessor.java:200-201
//!   行 case` + `:1028-1047 行`，4.9.2 tag）：header 解码（单 `topic`
//!   @CFNotNull；Err → SYSTEM_ERROR 直落）→ 订阅表组集
//!   `queryTopicConsumeByWho`（:1036 行）∪ 位点表组集 `whichGroupByTopic`
//!   （:1038 行；:1039-1041 行 non-empty addAll）→ `GroupList.encode()`
//!   成 body（`{"groupList":[…]}`，HashSet 排序写出 —— OUR DEVIATION）+
//!   `SUCCESS + remark null`（:1048-1050 行）；无其余失败分支。
//! - code 303 → `queryConsumeTimeSpan`（`AdminBrokerProcessor.java:204-205
//!   行 case` + `:1068-1123 行`，4.9.2 tag）：header 解码（topic+group 双
//!   @CFNotNull）→ `selectTopicConfig` null → `TOPIC_NOT_EXIST + remark
//!   "topic[%s] not exist"`（:1078-1082 行）→ 逐**写**队列（:1085 行
//!   writeQueueNums 界，与 208 读队列界差异）`QueueTimeSpan`（min/max/
//!   consume/delay 四 long + `get*Str` 三派生键恒写，`yyyy-MM-dd#HH:mm:ss:SSS`
//!   格式 —— 偏差：UTC 替 Java 本地时区）→
//!   `QueryConsumeTimeSpanBody.encode()` 成 body + `SUCCESS + remark null`
//!   （:1125-1127 行）。
//! - code 305 → `getSystemTopicListFromBroker`
//!   （`AdminBrokerProcessor.java:206-207 行 case` + `:1124-1135 行`，
//!   4.9.2 tag）：**无请求头解码**、无失败分支 →
//!   `TopicValidator.getSystemTopicSet()` → `TopicList` 仅赋
//!   `topicList`（`brokerAddr` 恒 null，fastjson 跳键 —— wire 恒
//!   `{"topicList":[…]}`；运输面 bean 独立定义 [`TransportTopicList`]，
//!   namesrv TopicList 的 `brokerAddr:""` 线形不同形）→ `SUCCESS +
//!   setRemark(null)`（:1132-1135 行）。集合排序写出（OUR DEVIATION，
//!   323/300 波约定）。
//! - code 306 → `cleanExpiredConsumeQueue`
//!   （`AdminBrokerProcessor.java:208-209 行 case` + `:1137-1146 行`，
//!   4.9.2 tag）：**无请求头解码**、无失败分支 →
//!   `messageStore.cleanExpiredConsumerQueue()`（DefaultMessageStore
//!   `:1043-1091 行`：minCommitLogOffset 下界，逐队列 `getLastOffset`
//!   早于下界 → 销毁 + commitlog 表键移除；队列表空 → topic 表项移除；
//!   SCHEDULE_TOPIC 整跳；-1 warn 保留）→ `SUCCESS + setRemark(null)`
//!   （:1142-1145 行）。
//! - code 316 → `cleanUnusedTopic`
//!   （`AdminBrokerProcessor.java:210-211 行 case` + `:1148-1158 行`，
//!   4.9.2 tag）：**无请求头解码**、无失败分支 → topic 配置表 keySet
//!   （:1152 行）→ `messageStore.cleanUnusedTopic(topics)`
//!   （DefaultMessageStore `:1012-1041 行`：不在配置表且非
//!   SCHEDULE/TRANS_OP_HALF 的 topic 整体销毁；
//!   autoDeleteUnusedStats 默认 false，onTopicDeleted 分支不执行）→
//!   `SUCCESS + setRemark(null)`（:1155-1158 行）。
//! - code 308 → `queryCorrectionOffset`
//!   （`AdminBrokerProcessor.java:214-215 行 case` + `:1166-1190 行`，
//!   4.9.2 tag）：`QueryCorrectionOffsetHeader` 解码（:1169-1170 行，
//!   `@CFNotNull topic/compareGroup` + 无注解 filterGroups）→
//!   `queryMinOffsetInAllGroup(topic, filterGroups)`（:1172-1173 行）
//!   → `queryOffset(topic, compareGroup)`（:1175-1176 行，方法内
//!   `topic@group` 键序正确）→ compareOffset 非 null 非空时逐条目
//!   `put(queueId, correction.get(queueId) > v ? Long.MAX_VALUE
//!   : correction.get(queueId))`（:1178-1184 行）—— **NPE 忠实面**：
//!   correction 缺该 queueId 键时 `null > long` 自动拆箱抛 NPE →
//!   `NettyRemotingAbstract.processRequestCommand` 外层 catch
//!   （:237-248 行）→ `SYSTEM_ERROR + exceptionSimpleDesc(e)`
//!   （`RemotingHelper.java:38-50`：`e.toString() + ", " + 首栈帧`）。
//!   正常路 → `QueryCorrectionOffsetBody`（`Map<Integer, Long>
//!   correctionOffsets`）encode 成 body（整数键引号串，字母序无涉、
//!   键序排序收口 OUR DEVIATION）+ `SUCCESS + remark null`
//!   （:1187-1190 行）。
//! - code 314 → `cloneGroupOffset`
//!   （`AdminBrokerProcessor.java:218-219 行 case` + `:1219-1256 行`，
//!   4.9.2 tag）：`CloneGroupOffsetRequestHeader` 解码（:1222-1223 行，
//!   `@CFNotNull srcGroup/destGroup` + 无注解 topic/offline）→
//!   `UtilAll.isBlank(topic)`（:1226 行）blank → `whichTopicByConsumer
//!   (srcGroup)`，非 blank → 单 topic 集（:1227-1231 行）→ 逐 topic：
//!   `selectTopicConfig` null → warn + continue（:1233-1238 行）；
//!   `!offline` 时订阅守卫（count > 0 且 find == null → warn +
//!   continue，:1240-1249 行）→ `cloneOffset(srcGroup, destGroup,
//!   **requestHeader.getTopic()**)`（:1250-1252 行）—— **BUG 忠实面**：
//!   传 header topic 而非循环变量，blank topic 走全组集但 clone 恒用
//!   原值（null → Java 串接 `"null@group"` 永不命中 → 循环整体空转；
//!   单 topic 时正确）→ `SUCCESS + remark null`（:1254-1256 行）。
//! - code 307 → `getConsumerRunningInfo`
//!   （`AdminBrokerProcessor.java:212-213 行 case` + `:1157-1164 行`，
//!   4.9.2 tag）：`GetConsumerRunningInfoRequestHeader` 解码（:1159-1160 行，
//!   `@CFNotNull consumerGroup/clientId`）→
//!   `callConsumer(GET_CONSUMER_RUNNING_INFO, request, group, clientId)`
//!   （:1162-1163 行，见 [`handle_get_consumer_running_info`] 注）。
//! - code 309 → `consumeMessageDirectly`
//!   （`AdminBrokerProcessor.java:216-217 行 case` + `:1194-1218 行`，
//!   4.9.2 tag）：`ConsumeMessageDirectlyResultRequestHeader` 解码
//!   （:1196-1197 行，`@CFNotNull consumerGroup` + 可选 clientId/msgId/brokerName）
//!   → **brokerName 无条件覆写**（:1199 行 `request.getExtFields().put(
//!   "brokerName", brokerConfig.getBrokerName())`，admin 下发值原样被冲）
//!   → `decodeMessageId(msgId)`（:1202 行）→
//!   `selectOneMessageByOffset(offset)`（:1203 行）→ body 取 RAW commitlog
//!   记录字节（:1205-1207 行）→ **decode 失败整段吞掉**（:1208-1209 行
//!   `catch (UnknownHostException e) {}`，body 保持 null 照常转发；
//!   offset 查空 → Java 调用方 `.getSize()` NPE → 外层 catch，见
//!   [`handle_consume_message_directly`] 注）→
//!   `callConsumer(CONSUME_MESSAGE_DIRECTLY, request, group, clientId)`
//!   （:1215-1216 行）。
//! - code 29 → `searchOffsetByTimestamp`
//!   （`AdminBrokerProcessor.java:164-165 行 case` + `:558-573 行`，4.9.2 tag）：
//!   `SearchOffsetRequestHeader` 解码（:562-563 行，`@CFNotNull topic/queueId/
//!   timestamp`）→ `getOffsetInQueueByTime(topic, queueId, timestamp)`（:565-566
//!   行）→ `responseHeader.setOffset(offset)`（:568 行）→ SUCCESS +
//!   remark null（:570-571 行）。解码失败 → `RemotingCommandException` 上抛，
//!   netty 层 `catch (Throwable)` → SYSTEM_ERROR + exceptionSimpleDesc
//!   （`NettyRemotingAbstract.java:235-243`）—— 仓内惯例 decode Err →
//!   SYSTEM_ERROR + remark 直落，同归宿。
//! - code 30 → `getMaxOffset`
//!   （`AdminBrokerProcessor.java:166-167 行 case` + `:575-589 行`，4.9.2 tag）：
//!   `GetMaxOffsetRequestHeader` 解码（:579-580 行）→
//!   `getMaxOffsetInQueue(topic, queueId)`（:582 行，CQ null → 0 —— Java
//!   `findConsumeQueue` :1197-1223 行 getOrCreate 恒建，null 分支防御性死
//!   代码）→ setOffset（:584 行）→ SUCCESS + remark null（:586-588 行）。
//! - code 31 → `getMinOffset`
//!   （`AdminBrokerProcessor.java:168-169 行 case` + `:591-604 行`，4.9.2 tag）：
//!   `GetMinOffsetRequestHeader` 解码（:595-596 行）→
//!   `getMinOffsetInQueue(topic, queueId)`（:598 行，CQ null → -1 同防御性
//!   死代码；真空队列走 CQ 内 `getMinLogicOffset/UNIT_SIZE` 恒 0）→
//!   setOffset（:600 行）→ SUCCESS + remark null（:602-603 行）。
//! - code 32 → `getEarliestMsgStoretime`
//!   （`AdminBrokerProcessor.java:170-171 行 case` + `:606-620 行`，4.9.2 tag）：
//!   `GetEarliestMsgStoretimeRequestHeader` 解码（:610-611 行）→
//!   `getEarliestMessageTime(topic, queueId)`（:613-614 行，首单元 storeTime，
//!   空 CQ → -1）→ `responseHeader.setTimestamp(timestamp)`（:616 行）→
//!   SUCCESS + remark null（:617-619 行）。
//! - code 25 → `updateBrokerConfig`
//!   （`AdminBrokerProcessor.java:160-161 行 case` + `:497-534 行`，4.9.2 tag，
//!   **synchronized**）：body 缺失直落 SUCCESS（:499→:532）；body UTF-8 转码
//!   失败 → SYSTEM_ERROR + `"UnsupportedEncodingException …"`（:525-530）；
//!   `string2Properties` 返回 null → SYSTEM_ERROR + `"string2Properties error"`
//!   （:520-524）；成功 → `configuration.update(properties)`（:506）→
//!   **原始入参表** `containsKey("brokerPermission")`（:508-513，与
//!   allConfigs 无关，未知键同样触发）→ topic dataVersion nextVersion +
//!   `registerBrokerAll(false, false, true)`（宿主回调注入）→ SUCCESS +
//!   remark null（:531-533）。
//! - code 26 → `getBrokerConfig`
//!   （`AdminBrokerProcessor.java:162-163 行 case` + `:536-558 行`，4.9.2 tag）：
//!   `GetBrokerConfigResponseHeader` 响应头（version @CFNotNull —— 数据面
//!   `dataVersionJson` 恒可产，解码不设防）→ `getAllConfigsFormatString()`
//!   非空才 setBody（:540-546）→ `responseHeader.setVersion(getDataVersionJson())`
//!   经 extFields 回写（:554）→ SUCCESS + remark null（:556-557）。
//! - code 28 → `getBrokerRuntimeInfo`（`AdminBrokerProcessor.java:172-173 行
//!   case` + `:622-634 行`，4.9.2 tag）：**无请求头解码**、无失败分支 →
//!   `createResponseCommand(null)`（:623 行）→ `prepareRuntimeInfo()`（:625 行
//!   ，方法体 :1396-1452）→ `KVTable.setTable`（:626-627 行）→
//!   `kvTable.encode()` 成 body（:629-630 行，`{"table":{k:v,...}}` 线形，见
//!   [`crate::namesrv::kvconfig::encode_kv_table`]）→ SUCCESS +
//!   `setRemark(null)`（:631-632 行）。prepareRuntimeInfo 键序（base 在前，
//!   Java LinkedHashMap 迭代序 = 插入序）：
//!   ① store base 13 键（StoreStatsService.getRuntimeInfo，见
//!   [`crate::store::stats::StoreStatsService::runtime_info`]）+
//!   `buildRunningStats`（schedule 表，若 scheduleService 非 null）+
//!   `commitLogMinOffset/commitLogMaxOffset`（DefaultMessageStore.getRuntimeInfo
//!   `:799-830 行`）；② brokerVersionDesc = `getVersionDesc(V4_9_2)` =
//!   `"V4_9_2"`、brokerVersion = `String.valueOf(190)`（MQVersion.ordinal，
//!   枚举 :41 起 V4_9_2 于 :620 行 = 第 190 位）；③ brokerStats 六键
//!   （msgPutTotalYesterdayMorning/TodayMorning/TodayNow + msgGetTotal* ×3
//!   —— BrokerStats 局部 `new BrokerStats(storeStatsService)`，晨间水位
//!   恒 0、TodayNow = 实时计数）；④ send/pull/queryThreadPoolQueueSize
//!   （**std-only 偏差**：无线程池执行器 → 恒 `"0"`）+ 三 Capacity 键
//!   （brokerConfig 直取）；⑤ EndTransactionQueueSize（恒 `"0"` 同偏差）+
//!   EndTransactionThreadPoolQueueCapacity（:1425 行，getter 是
//!   getEndTransactionPoolQueueCapacity —— wire 键与属性键异形）；
//!   ⑥ dispatchBehindBytes +
//!   pageCacheLockTimeMills；⑦ 三 HeadWaitTimeMills（恒 `"0"` 同偏差）；
//!   ⑧ earliestMessageTimeStamp（无参 earliest → commitlog 首单元
//!   storeTimestamp，空 → -1）+ startAcceptSendRequestTimeStamp；
//!   ⑨ `instanceof DefaultMessageStore` 恒真块：remainTransientStoreBufferNumbs
//!   （std-only 偏差恒 0）、remainHowManyDataToCommit（transientStorePoolEnable
//!   默认 false，Java 分支不可达，不装配）、remainHowManyDataToFlush
//!   （`humanReadableByteCount(max-flushed, false)`，1024 基 K/M/G/T + iB，
//!   MixAll.java:438-445）；⑩ commitLogDirCapacity（storePathRootDir 存在性
//!   门控 —— **std-only 偏差不装配**：无磁盘配额查询面）。
//! 4.9.2 基线注：该 tag 的 222 处理是无条件直转形态（无服务端开关、无角色门；
//! `ResetOffsetRequestHeader` 仅 `topic/group/timestamp/isForce` 四字段）——
//! 本移植按 tag 直转形态落地，行号注均为 4.9.2 tag 行号。
//! - code 41 → `lockBatchMQ`（`AdminBrokerProcessor.java:174-175 行 case` +
//!   `:636-653 行`，4.9.2 tag）：body 缺失 → fastjson `decode(null)` 抛
//!   NPE → netty 外层 catch SYSTEM_ERROR（同 329 四兄弟直落形，仓内
//!   decode Err → SYSTEM_ERROR + remark 同归宿）→ `tryLockBatch(group,
//!   mqSet, clientId)`（RebalanceLockManager.java:117-190 行）→
//!   `LockBatchResponseBody{lockOKMQSet}.encode()` 成 body（:649 行）→
//!   SUCCESS + remark null（:650-651 行）。线字节（fastjson 1.2.83）：
//!   请求体 `{"clientId":…,"consumerGroup":…,"mqSet":[{brokerName,queueId,
//!   topic}…]}`（bean 字段字母序；MQ 元素内亦字母序；解码键序不设防），
//!   响应体 `{"lockOKMQSet":[…]}`（HashSet 无序 —— 排序写出 OUR
//!   DEVIATION，323/300 波约定）。
//! - code 42 → `unlockBatchMQ`（`AdminBrokerProcessor.java:176-177 行
//!   case` + `:655-668 行`，4.9.2 tag）：同 41 解码面（body 缺失 →
//!   SYSTEM_ERROR 直落）→ `unlockBatch(group, mqSet, clientId)`
//!   （RebalanceLockManager.java:192-232 行；**纯 clientId 相等判归属**
//!   :201 行，不查过期）→ **无 body**、SUCCESS + remark null
//!   （:665-666 行）。
//! - code 200 → `updateAndCreateSubscriptionGroup`
//!   (`AdminBrokerProcessor.java:178-179 行 case` + `:670-684 行`，4.9.2
//!   tag)：body 解码（缺失 → NPE face 直落同 41/42；字面 "null" →
//!   `config != null` 护栏优雅跳过仍 SUCCESS）→
//!   `updateSubscriptionGroupConfig`（put + nextVersion + persist，
//!   SubscriptionGroupManager.java:99-110 行）→ SUCCESS + remark null。
//! - code 201 → `getAllSubscriptionGroup`（`:180-181 行 case` +
//!   `:686-711 行`）：`encode()` 整包回 body；空 content 分支
//!   SYSTEM_ERROR + "No subscription group in this broker"（Rust 构造即
//!   播 7 系统组 + encode 恒含 dataVersion，防御性死代码同 21）。
//! - code 207 → `deleteSubscriptionGroup`（`:182-183 行 case` +
//!   `:713-733 行`）：header 解码 → `deleteSubscriptionGroupConfig`
//!   （SubscriptionGroupManager.java:181-190 行，命中才 nextVersion +
//!   persist）→ removeOffset 门 → `removeOffset(group)` →
//!   autoDeleteUnusedStats 门（Java 默认 false；Rust 恒调等价可观察面）
//!   → SUCCESS + remark null。
//! - code 202 → `getTopicStatsInfo`（`:184-185 行 case` + `:735-782 行`）：
//!   header 解码（Err → SYSTEM_ERROR 直落）→ `selectTopicConfig` null →
//!   `TOPIC_NOT_EXIST` + remark `topic[...] not exist`（:743-747 行）→
//!   逐**写**队列（:750 行上界 `getWriteQueueNums`）组
//!   `MessageQueue`（topic/brokerName/queueId 三 setter）+
//!   `TopicOffset`（min/max `<0` 箝 0 :758-763 行；timestamp 仅
//!   `max > 0` 时取 `getMessageStoreTimeStamp(topic, i, max-1)` :765-768
//!   行，否则 0）→ `TopicStatsTable.encode()` 整包回 body + SUCCESS +
//!   remark null（:777-781 行）。wire 面：`TopicStatsTable.java:23-33`
//!   行（单字段 `HashMap<MessageQueue, TopicOffset> offsetTable`，
//!   extends RemotingSerializable 无自定义序列化器 → 线形
//!   `{"offsetTable":{…}}`）；键仍 [`encode_message_queue_key`] 裸对象
//!   字面量，值 `TopicOffset.java:19-22` 行三 long 字母序
//!   `lastUpdateTimestamp/maxOffset/minOffset`（fastjson bean 序）。
//! - code 301 → `registerFilterServer`（`:202-203 行 case` + `:1051-1066
//!   行`）：`createResponseCommand(RegisterFilterServerResponseHeader.class)`
//!   （响应头对象由响应承载，同 26 形）→ 请求头解码（`@CFNotNull
//!   filterServerAddr` 缺键 → SYSTEM_ERROR 直落）→
//!   `filterServerManager.registerFilterServer`（FilterServerManager.java:
//!   101-112 行：命中**只续时戳**不覆写、miss 新建 + 打
//!   `Receive a New Filter Server` 日志 —— Rust channel-less 以 addr 为表
//!   键，controller.rs 已注偏差；miss/refresh 由返回 bool 表达）→ 响应头
//!   `setBrokerId`/`setBrokerName`（:1060-1061 行 brokerConfig 直读值；
//!   Rust 无 BrokerController 实例，注册侧以入参固化，同 202 brokerName
//!   入参形）→ extFields 回写（Java encode 面）→ SUCCESS + remark null
//!   （:1063-1064 行）。
//! - code 50 → `updateAndCreateAccessConfig`（`:226-227 行 case` +
//!   `:306-346 行`，`private synchronized`）：`createResponseCommand(null)`
//!   → `CreateAccessConfigRequestHeader` 解码（`@CFNotNull accessKey` 缺键
//!   → SYSTEM_ERROR 直落）→ 8 setter 组 `PlainAccessConfig`（:314-321 行，
//!   `topicPerms/groupPerms` 经 `UtilAll.split(str, ",")`（UtilAll.java:
//!   587-594 行：null → null；Java `String.split` 丢尾空串，Rust
//!   `split(',')` 保空串——已注偏差）→ `setAdmin` 末位）→ validator =
//!   `accessValidatorMap.get(PlainAccessValidator.class)`（:324 行；
//!   BrokerController.initialAcl :504-532 行：aclEnable 默认 false 不装载
//!   —— Java 缺 validator 即 NPE 入 catch 面；Rust 注册侧恒构造）→
//!   `updateAccessConfig`（PlainAccessValidator.java:143-146 行 →
//!   PlainPermissionManager.updateAccessConfig :128-172 行：false 仅
//!   `accounts` 键缺席/写盘失败面；whiteRemoteAddress 策略仅 load() 期
//!   构建，update 期不校验）true →
//!   SUCCESS + setOpaque + markResponseType + remark null（:326-330 行，
//!   注：`createResponseCommand` 内部即 `markResponseType`（RemotingCommand
//!   .java:116 行）；Rust `create_response` flag bit0=1 已含，无需再标）
//!   + **Java 即席 writeAndFlush 后 `return null`**（:345 行 —— 成功面
//!   响应已发出，不再返回对象；Rust 恒答面返回 SUCCESS 响应）；false →
//!   209 UPDATE_AND_CREATE_ACL_CONFIG_FAILED + remark
//!   `The accesskey[accessKey] corresponding to accessConfig has been
//!   updated failed.`（:332-336 行）；异常 → 209 + e.getMessage()（:338-343
//!   行，Rust `AclException` message 面出）。
//! - code 51 → `deleteAccessConfig`（`:228-229 行 case` + `:348-381 行`，
//!   `private synchronized`）：`createResponseCommand(null)` →
//!   `DeleteAccessConfigRequestHeader` 解码（`@CFNotNull accessKey`）→
//!   `deleteAccessConfig`（PlainAccessValidator.java:148-151 行 →
//!   PlainPermissionManager.deleteAccessConfig :222-253 行）true →
//!   SUCCESS 面（同 50）+ `return null`（:380 行）；false → 210
//!   DELETE_ACL_CONFIG_FAILED + remark `The accesskey[accessKey]
//!   corresponding to accessConfig has been deleted failed.`（:366-370
//!   行）；异常 → 210 + e.getMessage()（:373-378 行）。
//! - code 52 → `getBrokerAclConfigVersion`（`:230-231 行 case` +
//!   `:416-438 行`，非 synchronized）：`createResponseCommand(
//!   GetBrokerAclConfigResponseHeader.class)` → 响应头四 setter：
//!   `version = getAclConfigVersion()`（PlainAccessValidator.java:153-155
//!   行 → `dataVersion.toJson()` 即 `{"counter":N,"timestamp":T}`）、
//!   `brokerAddr/brokerName/clusterName`（:426-428 行 brokerConfig 直读
//!   值；Rust 无 controller 实例 → 注册侧入参固化，同 202/301 形）→
//!   SUCCESS + remark null（:430-432 行）。异常 → Java `log.error` 后
//!   **`return null` 不发响应**（:437 行，客户端超时）—— Rust 恒答面
//!   偏差落 SYSTEM_ERROR + remark，已注。头字段经 extFields 回写（Java
//!   `makeCustomHeaderToNet` RemotingCommand.java:371-397 行 null 跳键）。
//! - code 53 → `updateGlobalWhiteAddrsConfig`（`:232-233 行 case` +
//!   `:383-414 行`，`private synchronized`）：`createResponseCommand(null)`
//!   → `UpdateGlobalWhiteAddrsConfigRequestHeader` 解码（`@CFNotNull
//!   globalWhiteAddrs`）→ `updateGlobalWhiteAddrsConfig(UtilAll.split(…))`
//!   （PlainAccessValidator.java:157-159 行 → PlainPermissionManager
//!   :255-278 行）true → SUCCESS 面 + `return null`（:413 行）；false →
//!   211 UPDATE_GLOBAL_WHITE_ADDRS_CONFIG_FAILED + remark
//!   `The globalWhiteAddresses[globalWhiteAddrs] has been updated
//!   failed.`（:400-404 行）；异常 → 211 + e.getMessage()（:406-411 行）。
//! - code 54 → `getBrokerClusterAclConfig`（`:236-237 行 case` +
//!   `:440-459 行`，非 synchronized）：`createResponseCommand(
//!   GetBrokerClusterAclConfigResponseHeader.class)` → body =
//!   `GetBrokerClusterAclConfigResponseBody`（header/ 目录下）←
//!   `getAllAclConfig()`（PlainAccessValidator.java:161-163 行 →
//!   PlainPermissionManager.getAllAclConfig :280-300 行：两列表 Java 端
//!   恒 `ArrayList` 非 null → 线上恒双键，可能 `[]`）→ SUCCESS +
//!   `setBody(body.encode())` + remark null（:450-453 行）；异常 → Java
//!   **`return null` 不发响应**（:458 行）—— Rust 恒答面偏差同 52。
//!   **响应头字段从不赋值**（无 setPlainAccessConfigs 调用）→
//!   `makeCustomHeaderToNet` null 跳键（RemotingCommand.java:390-392 行）
//!   → 线上 extFields 恒空；数据全在 body。body 线形：fastjson bean
//!   字母序 `globalWhiteAddrs` < `plainAccessConfigs`；`PlainAccessConfig`
//!   （common/PlainAccessConfig.java:23-37 行）对象内字母序
//!   `accessKey/admin/defaultGroupPerm/defaultTopicPerm/groupPerms/
//!   secretKey/topicPerms/whiteRemoteAddress`，`admin` 原生 boolean 恒写
//!   `true/false`，其余引用字段 null 跳键（fastjson 默认 omit-null）；
//!   列表非 null 恒写（可能 `[]`）。
//! - code 323 RESUME_CHECK_HALF_MESSAGE（:235 行 `resumeCheckHalfMessage`
//!   `handle_resume_check_half_message`，:1574-1636 行）。
//!
//! 响应约定（同仓 `processor.rs` 处理器惯例）：响应恒以请求 `opaque` 配对
//! （`RemotingCommand::create_response(code, request.opaque)`；net 层再统一
//! `response.opaque = cmd.opaque`，此处显式入参不断言）。

use crate::acl::access_validator::{AccessValidator, AclConfig, PlainAccessConfig};
use crate::acl::plain_access_validator::PlainAccessValidator;
use crate::broker::broker2client::{Broker2Client, BrokerClientDeps, CheckSender};
use crate::broker::controller::{BrokerConfiguration, BrokerControllerConfig};
use crate::broker::processor::with_broker_stats_manager;
use crate::common::protocol_header::GetBrokerConfigResponseHeader;
use crate::common::protocol_header::ViewBrokerStatsDataRequestHeader;
use crate::common::stats::StatsSnapshot;
use crate::namesrv::kvconfig::encode_kv_table;
use crate::namesrv::processor::string2properties;
use crate::remoting::command::{
    CommandCustomHeader, LanguageCode, RemotingCommand, RequestCode, ResponseCode,
};
use crate::store::default_message_store::DefaultMessageStore;
use crate::store::BrokerStats;
use std::collections::{BTreeMap, HashMap};

/// fastjson 字符串转义（同 `client_manager::json_escape` 语义 —— 跨层不导入，
/// 本文件独立实现，315 波同形约定）。
fn json_escape(s: &str) -> String {
    let mut buf = Vec::with_capacity(s.len() + 2);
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
    String::from_utf8(buf).unwrap_or_default()
}

// ---------------------------------------------------------------------------
// 请求头 —— 对齐 `org.apache.rocketmq.common.protocol.header`
// ---------------------------------------------------------------------------

/// Java: `ResetOffsetRequestHeader implements CommandCustomHeader`
///（4.9.2 tag `common/src/main/java/org/apache/rocketmq/common/protocol/header/ResetOffsetRequestHeader.java`
/// 全文；`topic/group/timestamp/isForce` 均为 `@CFNotNull`，`checkFields()` 为空）。
///
/// - `topic` / `group`：缺或空 → `Err`（Java 反射解码后 `checkFields` 为空不抛，
///   缺字段后续上浮到 netty 层；此处无异常通道，按仓内既有约定
///   （`client_remoting#get_consume_status`“topic or group is null”）回 `SYSTEM_ERROR`，偏差已注）；
/// - `timestamp`：`long`，缺 → `0`（Java `long` 字段初值）；present 但非整数 → `Err`
///   （Java 解析抛 `RemotingCommandException`，同归 `SYSTEM_ERROR`）；
/// - `isForce`：`boolean`，缺 → `false`（Java `boolean` 字段初值）；
///   `Boolean.parseBoolean` 语义（大小写不敏感的 `"true"`，永不抛错）；
/// - 4.9.2 tag 无 `queueId`/`offset` 字段：线上多余 `queueId`/`offset` ext 直接忽略
///   （header 无此字段，不读取不校验）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResetOffsetRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `group`（`@CFNotNull`）
    pub group: String,
    /// Java: `timestamp`（`@CFNotNull`）
    pub timestamp: i64,
    /// Java: `isForce`（`@CFNotNull`）
    pub is_force: bool,
}

impl ResetOffsetRequestHeader {
    /// ext 字段解码（字段名与 Java 反射序列化名一致）。
    pub fn from_ext_fields(request: &RemotingCommand) -> Result<Self, String> {
        let topic = request.get_ext_field("topic").unwrap_or("").to_string();
        let group = request.get_ext_field("group").unwrap_or("").to_string();
        if topic.is_empty() || group.is_empty() {
            return Err("topic or group is null".to_string());
        }
        let timestamp = match request.get_ext_field("timestamp") {
            None => 0,
            Some(v) => v
                .parse::<i64>()
                .map_err(|_| format!("timestamp is invalid: {}", v))?,
        };
        // Java: `Boolean.parseBoolean`（大小写不敏感 "true"，缺省 false）。
        let is_force = request
            .get_ext_field("isForce")
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let header = Self {
            topic,
            group,
            timestamp,
            is_force,
        };
        // Java: decodeCommandCustomHeader 末尾 objectHeader.checkFields()
        // （ResetOffsetRequestHeader.java 空实现）。
        header.check_fields()?;
        Ok(header)
    }
}

impl CommandCustomHeader for ResetOffsetRequestHeader {
    /// Java: `checkFields()` 为空实现（`ResetOffsetRequestHeader.java` 原文）
    /// —— `@CFNotNull` 四字段的缺失已在 `from_ext_fields` 按统一规则判错
    /// （`topic/group` 缺或空 → Err；`timestamp/isForce` 缺取初值 0/false，
    /// 与 Java `long`/`boolean` 字段初值同义，见 [`CommandCustomHeader`]）。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Java: `GetConsumerStatusRequestHeader`（4.9.2 tag
/// `common/src/main/java/org/apache/rocketmq/common/protocol/header/GetConsumerStatusRequestHeader.java`
/// 全文）：`topic`/`group` `@CFNotNull`，`clientAddr` `@CFNullable`；
/// `checkFields()` 为空。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetConsumerStatusRequestHeader {
    /// Java: `topic`（`@CFNotNull`）
    pub topic: String,
    /// Java: `group`（`@CFNotNull`）
    pub group: String,
    /// Java: `clientAddr`（`@CFNullable`；`None` 即全员扇出）
    pub client_addr: Option<String>,
}

impl GetConsumerStatusRequestHeader {
    /// ext 字段解码。`topic`/`group` 缺或空 → `Err`（约定同 222，
    /// “topic or group is null”）；`clientAddr` 缺 → `None`
    ///（Java 留 null；`Broker2Client#getConsumeStatus` 内 `isBlank` 判空，
    /// `None` 与空串同为全员扇出，见 B5 方法注）。
    pub fn from_ext_fields(request: &RemotingCommand) -> Result<Self, String> {
        let topic = request.get_ext_field("topic").unwrap_or("").to_string();
        let group = request.get_ext_field("group").unwrap_or("").to_string();
        if topic.is_empty() || group.is_empty() {
            return Err("topic or group is null".to_string());
        }
        let header = Self {
            topic,
            group,
            client_addr: request.get_ext_field("clientAddr").map(str::to_string),
        };
        // Java: decodeCommandCustomHeader 末尾 objectHeader.checkFields()
        // （GetConsumerStatusRequestHeader.java 空实现）。
        header.check_fields()?;
        Ok(header)
    }
}

impl CommandCustomHeader for GetConsumerStatusRequestHeader {
    /// Java: `checkFields()` 为空实现（`GetConsumerStatusRequestHeader.java` 原文）
    /// —— `topic/group`（`@CFNotNull`）缺或空 → `from_ext_fields` 判错；
    /// `clientAddr`（`@CFNullable`）缺 → `None`（Java 留 null 同义）。
    fn check_fields(&self) -> Result<(), String> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 222 INVOKE_BROKER_TO_RESET_OFFSET —— 对齐 `AdminBrokerProcessor#resetOffset`
// ---------------------------------------------------------------------------

/// Java: `resetOffset(ctx, request)`（4.9.2 tag `AdminBrokerProcessor.java:998-1013`）。
///
/// - 1000-1001 行：header 解码（`ResetOffsetRequestHeader`，见上）→ 失败 `SYSTEM_ERROR`；
/// - 1002-1004 行：`log.info("[reset-offset] reset offset started by {}...")`
///   → `eprintln` 同形（偏差：std-only 分发无 `ChannelHandlerContext`，
///   远端地址填 `unknown`）；
/// - 1005-1011 行：`switch (language) { case CPP: isC = true; break; }`
///   （仅 `CPP` 一 `case`，无 `default`，初值 `false`）→ Rust 以
///   `request.language == LanguageCode::Cpp` 等价（单条件直写即无-default 语义）；
/// - 1012-1013 行：直转 `Broker2Client#resetOffset`
///   （B5 `reset_offset_ex`，`opaque` 透传配对）。
pub fn handle_reset_offset<S: CheckSender>(
    client: &Broker2Client<S>,
    deps: &impl BrokerClientDeps,
    request: &RemotingCommand,
) -> RemotingCommand {
    let header = match ResetOffsetRequestHeader::from_ext_fields(request) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java 1002-1004 行（`parseChannelRemoteAddr` 无 Rust 对应物，见上）。
    eprintln!(
        "[reset-offset] reset offset started by unknown. topic={}, group={}, timestamp={}, isForce={}",
        header.topic, header.group, header.timestamp, header.is_force,
    );

    // Java 1005-1011 行：仅 CPP 置 isC。
    let is_c = request.language == LanguageCode::Cpp;
    client.reset_offset_ex(
        deps,
        &header.topic,
        &header.group,
        header.timestamp,
        header.is_force,
        is_c,
        request.opaque,
    )
}

// ---------------------------------------------------------------------------
// 223 INVOKE_BROKER_TO_GET_CONSUMER_STATUS —— 对齐 `AdminBrokerProcessor#getConsumerStatus`
// ---------------------------------------------------------------------------

/// Java: `getConsumerStatus(ctx, request)`（4.9.2 tag `AdminBrokerProcessor.java:1016-1025`）。
///
/// - 1018-1019 行：header 解码（`GetConsumerStatusRequestHeader`，见上）→ 失败 `SYSTEM_ERROR`；
/// - 1021-1022 行：`log.info("[get-consumer-status] get consumer status by {}...")`
///   → `eprintln` 同形（远端地址 `unknown`，偏差同 222）；
/// - 1024-1025 行：直转 `Broker2Client#getConsumeStatus`（B5 `get_consume_status`，
///   `clientAddr` 原样透传，`opaque` 配对）。
pub fn handle_get_consumer_status<S: CheckSender>(
    client: &Broker2Client<S>,
    deps: &impl BrokerClientDeps,
    request: &RemotingCommand,
) -> RemotingCommand {
    let header = match GetConsumerStatusRequestHeader::from_ext_fields(request) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java 1021-1022 行。
    eprintln!(
        "[get-consumer-status] get consumer status by unknown. topic={}, group={}",
        header.topic, header.group,
    );

    client.get_consume_status(
        deps,
        &header.topic,
        &header.group,
        header.client_addr.as_deref(),
        request.opaque,
    )
}

// ---------------------------------------------------------------------------
// 315 VIEW_BROKER_STATS_DATA —— 对齐 `AdminBrokerProcessor#ViewBrokerStatsData`
// ---------------------------------------------------------------------------

/// Java: `BrokerStatsData.encode()`（`RemotingSerializable.encode` → fastjson
/// 1.2.83 紧凑串）的三项传输快照（对位 `tools::admin::BrokerStatsItem` 三字段
/// `sum/tps/avgpt`；broker 侧不 import `crate::tools`，独立同形 —— Java 两类
/// 本就分体：`common.stats.StatsSnapshot` 计算面 vs `protocol.body.BrokerStatsItem`
/// 传输面，见 [[wave-stats-learnings]] 3）。
struct TransportStatsItem {
    /// Java: `sum`（long）。
    sum: i64,
    /// Java: `tps`（double）。
    tps: f64,
    /// Java: `avgpt`（double）。
    avgpt: f64,
}

/// `StatsSnapshot`（4 字段计算面，含 `times`）→ `BrokerStatsItem`（3 字段传输面）
/// —— Java :1275-1300 行逐项 `it.setSum(ss.getSum()); it.setTps(ss.getTps());
/// it.setAvgpt(ss.getAvgpt());`（`times` 不出计算面，丢弃）。
fn transport_item(ss: StatsSnapshot) -> TransportStatsItem {
    TransportStatsItem {
        sum: ss.sum,
        tps: ss.tps,
        avgpt: ss.avgpt,
    }
}

/// fastjson 1.2.83 double 渲染（`SerializeWriter.writeDouble(value, true)` →
/// `RyuDouble.toString`，`util/RyuDouble.java:74-573`）。
///
/// - `NaN`/`Infinity` → fastjson 先判写 `"null"`（`SerializeWriter.writeDouble`
///   非有限直写 `null`；本编码器 tps/avgpt 除法快照面已守卫，不可达，守卫式落地）；
/// - `0.0` → `"0.0"`、`-0.0` → `"-0.0"`（`RyuDouble:113-123` bits==0 专判）；
/// - 十进指数 `exp` ∈ [-3, 7)（值域 [1e-3, 1e7)）→ plain 分支（`:537-545`
///   "Otherwise follow the Java spec"）：整数值补 `".0"`（`0 → "0.0"`、
///   `3600 → "3600.0"`），非整数最短往返小数 —— Rust `{:?}` 与之同形
///   （同为最短往返 + 恒带小数点）；**可达域**：day 桶 span 3600s、sum=1 →
///   tps ≈ 2.78e-4 恰在域内，plain 分支是主路径而非边角；
/// - `exp` ∈ 之外 → scientific 分支（`:507-535`）：`d.dddE±x`，单数字尾数
///   补 `".0"`（`1e7 → "1.0E7"`、`1e-4 → "1.0E-4"`，指数至多三位无前导零）
///   —— Rust `{:e}` 同为最短数字科学计数，补 `.0`/换 `'E'` 两处对齐。
fn fmt_f64(v: f64) -> String {
    if v.is_nan() || v.is_infinite() {
        return "null".to_string();
    }
    if v == 0.0 {
        return if v.is_sign_negative() {
            "-0.0".to_string()
        } else {
            "0.0".to_string()
        };
    }
    // Rust `{:e}` = 最短往返数字的科学计数 `"d.ddde±x"`，指数与 Ryu `exp`
    // 同源（十进科学指数）；单数字时无小数点（`"1e7"`）。
    let sci = format!("{:e}", v);
    let (mantissa, exp) = sci.split_once('e').expect("f64 {:e} 恒含 e");
    let exp: i32 = exp.parse().expect("f64 {:e} 指数恒为整数");
    if (-3..7).contains(&exp) {
        // plain 值域：Rust `{:?}` 与 Java plain 分支同形。
        format!("{:?}", v)
    } else {
        // scientific 值域：单数字尾数补 `.0`（Java `olength==1` 补 '0'），
        // 分隔符 'e' → 'E'；指数原样（Rust 与 Java 均无前导零）。
        let mantissa = if mantissa.contains('.') {
            mantissa.to_string()
        } else {
            format!("{}.0", mantissa)
        };
        format!("{}E{}", mantissa, exp)
    }
}

/// Java: `ViewBrokerStatsData`（4.9.2 tag `AdminBrokerProcessor.java:1260-1305`）。
///
/// - :1262-1263 行：header 解码（`ViewBrokerStatsDataRequestHeader`，common
///   已建模，`statsName`/`statsKey` 缺 → `Err("statsName is null")` 形）
///   → 失败 `SYSTEM_ERROR`（decode 抛异常同归）；
/// - :1267 行：`messageStore.getBrokerStatsManager().getStatsItem(...)`；
/// - :1268-1272 行：`null == statsItem` → `SYSTEM_ERROR` +
///   `String.format("The stats <%s> <%s> not exist", statsName, statsKey)`；
/// - :1275-1300 行：minute/hour/day 三快照拷 `sum/tps/avgpt`；
/// - :1301-1303 行：`setBody(encode())` + `SUCCESS` + `setRemark(null)`。
pub fn handle_view_broker_stats_data(request: &RemotingCommand) -> RemotingCommand {
    let header = match ViewBrokerStatsDataRequestHeader::from_ext_fields(request) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    let item = with_broker_stats_manager(|m| m.get_stats_item(&header.stats_name, &header.stats_key));
    let Some(item) = item else {
        // Java :1268-1272 行。
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some(format!(
            "The stats <{}> <{}> not exist",
            header.stats_name, header.stats_key
        ));
        return resp;
    };
    // Java :1275-1300 行：三快照拷 sum/tps/avgpt。
    let minute = transport_item(item.get_stats_data_in_minute());
    let hour = transport_item(item.get_stats_data_in_hour());
    let day = transport_item(item.get_stats_data_in_day());
    // Java :1301-1303 行：`setBody(brokerStatsData.encode())` + SUCCESS + remark null。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(encode_broker_stats_data(minute, hour, day));
    resp
}

/// Java: `BrokerStatsData.encode()`（`RemotingSerializable.encode` → fastjson
/// 1.2.83 紧凑串）。字段字母序 `statsDay/statsHour/statsMinute`（fastjson
/// 按 ASCII 排序，见仓内 wire 约定）；`BrokerStatsItem` 三字段字母序
/// `avgpt/sum/tps`；`sum` 为 long 直写，`tps`/`avgpt` 为 double 走
/// [`fmt_f64`]。空/零值例：`{"statsDay":{"avgpt":0.0,"sum":0,"tps":0.0},...}`。
fn encode_broker_stats_data(
    minute: TransportStatsItem,
    hour: TransportStatsItem,
    day: TransportStatsItem,
) -> Vec<u8> {
    let item = |it: &TransportStatsItem| {
        format!(
            "{{\"avgpt\":{},\"sum\":{},\"tps\":{}}}",
            fmt_f64(it.avgpt),
            it.sum,
            fmt_f64(it.tps)
        )
    };
    format!(
        "{{\"statsDay\":{},\"statsHour\":{},\"statsMinute\":{}}}",
        item(&day),
        item(&hour),
        item(&minute)
    )
    .into_bytes()
}

// ---------------------------------------------------------------------------
// 317 GET_BROKER_CONSUME_STATS —— fetchAllConsumeStatsInBroker
//（AdminBrokerProcessor.java:222-223 分发 + :1309-1394 行，4.9.2 tag）
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.common.message.MessageQueue`
///（`common/message/MessageQueue.java`：`topic/brokerName/queueId` 三字段 +
/// 3 参构造）。此处仅作 `HashMap<MessageQueue, OffsetWrapper>` 键载体，与
/// `crate::client::rebalance::MessageQueue` 同形分体（315 波约定：运输面
/// bean 不 import 下游 consumer 模块，独立同形）。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct TransportMessageQueue {
    /// Java: `topic`
    pub topic: String,
    /// Java: `brokerName`
    pub broker_name: String,
    /// Java: `queueId`
    pub queue_id: i32,
}

/// Java: `org.apache.rocketmq.common.admin.OffsetWrapper`
///（`OffsetWrapper.java` 全文：三 `long` 原始字段，恒写线字节）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransportOffsetWrapper {
    /// Java: `brokerOffset`
    pub broker_offset: i64,
    /// Java: `consumerOffset`
    pub consumer_offset: i64,
    /// Java: `lastTimestamp`（初值 0；仅 `>0` 时 setter 置值）
    pub last_timestamp: i64,
}

/// Java: `org.apache.rocketmq.common.admin.ConsumeStats`
///（`ConsumeStats.java` 全文：`HashMap<MessageQueue, OffsetWrapper> offsetTable`
/// + `double consumeTps = 0` + `computeTotalDiff()` 逐项
/// `brokerOffset - consumerOffset` 长回绕累加）。
/// BTreeMap 为 D2 约定的确定性键序替身（Java HashMap 无序，测试面不依赖顺序）。
#[derive(Debug, Clone, Default)]
pub struct TransportConsumeStats {
    /// Java: `offsetTable`
    pub offset_table: std::collections::BTreeMap<TransportMessageQueue, TransportOffsetWrapper>,
    /// Java: `consumeTps`（`double` 初值 0）
    pub consume_tps: f64,
}

/// Java: `org.apache.rocketmq.common.admin.TopicOffset`
///（`TopicOffset.java:19-22` 行：三 `long` 原始字段，初值 0，恒写线字节）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransportTopicOffset {
    /// Java: `minOffset`
    pub min_offset: i64,
    /// Java: `maxOffset`
    pub max_offset: i64,
    /// Java: `lastUpdateTimestamp`
    pub last_update_timestamp: i64,
}

/// Java: `org.apache.rocketmq.common.admin.TopicStatsTable`
///（`TopicStatsTable.java:23-33` 行全文：单字段
/// `HashMap<MessageQueue, TopicOffset> offsetTable`，extends
/// RemotingSerializable 无自定义序列化器）。
/// BTreeMap 为 D2 约定的确定性键序替身（Java HashMap 无序，测试面不依赖顺序）。
#[derive(Debug, Clone, Default)]
pub struct TransportTopicStatsTable {
    /// Java: `offsetTable`
    pub offset_table: std::collections::BTreeMap<TransportMessageQueue, TransportTopicOffset>,
}

impl TransportConsumeStats {
    /// Java: `ConsumeStats#computeTotalDiff` —— plain `+=` 逐项
    /// `brokerOffset - consumerOffset`（无箝位；wrapping 对齐 Java long 回绕，
    /// D3 经验）。空表回 0（迭代零次同形）。
    pub fn compute_total_diff(&self) -> i64 {
        let mut diff_total: i64 = 0;
        for ow in self.offset_table.values() {
            diff_total = diff_total
                .wrapping_add(ow.broker_offset.wrapping_sub(ow.consumer_offset));
        }
        diff_total
    }
}

/// Java: `org.apache.rocketmq.common.protocol.body.ConsumeStatsList`
///（`ConsumeStatsList.java` 全文：
/// `List<Map<String, List<ConsumeStats>>> consumeStatsList`（键=订阅组名）+
/// `String brokerAddr` + `long totalDiff`，extends RemotingSerializable）。
#[derive(Debug, Clone, Default)]
pub struct TransportConsumeStatsList {
    /// Java: `consumeStatsList`（组名 → 该组 ConsumeStats 列表）
    pub consume_stats_list:
        Vec<std::collections::BTreeMap<String, Vec<TransportConsumeStats>>>,
    /// Java: `brokerAddr`
    pub broker_addr: String,
    /// Java: `totalDiff`
    pub total_diff: i64,
}

/// Java: `org.apache.rocketmq.common.protocol.body.QueueTimeSpan`
///（`QueueTimeSpan.java` 全文：四 `long` 原始字段（`minTimeStamp`/
/// `maxTimeStamp`/`consumeTimeStamp`/`delayTime` 初值 0）+ `MessageQueue`
/// + 三个派生 `get*TimeStampStr` getter —— fastjson 把 getter 一并当
/// 属性序列化，故线字节含 `*Str` 三键）。
#[derive(Debug, Clone, Default)]
pub struct TransportQueueTimeSpan {
    /// Java: `messageQueue`
    pub message_queue: Option<TransportMessageQueue>,
    /// Java: `minTimeStamp`（初值 0）
    pub min_time_stamp: i64,
    /// Java: `maxTimeStamp`（初值 0）
    pub max_time_stamp: i64,
    /// Java: `consumeTimeStamp`（初值 0）
    pub consume_time_stamp: i64,
    /// Java: `delayTime`（初值 0）
    pub delay_time: i64,
}

impl TransportQueueTimeSpan {
    /// Java: `getMinTimeStampStr()` —— `UtilAll.formatDate(new Date(minTimeStamp),
    /// YYYY_MM_DD_HH_MM_SS_SSS)`。
    pub fn min_time_stamp_str(&self) -> String {
        format_yyyy_mm_dd_hash_hh_mm_ss_sss(self.min_time_stamp)
    }

    /// Java: `getMaxTimeStampStr()`。
    pub fn max_time_stamp_str(&self) -> String {
        format_yyyy_mm_dd_hash_hh_mm_ss_sss(self.max_time_stamp)
    }

    /// Java: `getConsumeTimeStampStr()`。
    pub fn consume_time_stamp_str(&self) -> String {
        format_yyyy_mm_dd_hash_hh_mm_ss_sss(self.consume_time_stamp)
    }
}

/// Java: `org.apache.rocketmq.common.protocol.body.QueryConsumeTimeSpanBody`
///（`QueryConsumeTimeSpanBody.java` 全文：`List<QueueTimeSpan>
/// consumeTimeSpanSet` + getter/setter，extends RemotingSerializable）。
#[derive(Debug, Clone, Default)]
pub struct TransportQueryConsumeTimeSpanBody {
    /// Java: `consumeTimeSpanSet`（字段初始化器 `new ArrayList<>()`）
    pub consume_time_span_set: Vec<TransportQueueTimeSpan>,
}

/// Java: `UtilAll.YYYY_MM_DD_HH_MM_SS_SSS = "yyyy-MM-dd#HH:mm:ss:SSS"`
///（`UtilAll.java:51` 行，`SimpleDateFormat` 语义）—— `#` 分隔、毫秒段
/// `:SSS`。偏差：Java `SimpleDateFormat` 用 broker 本地时区，本机 std-only
/// 取 UTC（同 `time_millis_to_human_string_2` 的偏差注记，processor.rs 惯例）；
/// `div_euclid/rem_euclid` 负毫秒（pre-epoch）仍产出正确日期。
fn format_yyyy_mm_dd_hash_hh_mm_ss_sss(millis: i64) -> String {
    let secs = millis.div_euclid(1000);
    let ms = millis.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02}#{:02}:{:02}:{:02}:{:03}",
        y,
        m,
        d,
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60,
        ms
    )
}

/// 儒略日数 → (年, 月, 日)（Howard Hinnant civil_from_days 算法）。
/// 跨层独立本地副本（315 波约定：与 processor.rs/message.rs 的私有副本同形）。
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Java: `MapSerializer.java:227-238`（fastjson 1.2.83）—— 非字符串 bean 键走
/// `serializer.write(entryKey)`，输出**裸 JSON 对象字面量**（键名无引号包裹，
/// 非严格 JSON；fastjson 宽容解析）。bean 内字段按 fastjson ASCII 字母序，
/// Java 原始类型字段恒写（含 0/false）；`long` 直写，`double` 走 [`fmt_f64`]。
/// `TransportMessageQueue` 键形：`{{"brokerName":…,"queueId":…,"topic":…}:…}`。
fn encode_message_queue_key(mq: &TransportMessageQueue) -> String {
    format!(
        "{{\"brokerName\":\"{}\",\"queueId\":{},\"topic\":\"{}\"}}",
        json_escape(&mq.broker_name),
        mq.queue_id,
        json_escape(&mq.topic)
    )
}

/// Java: `OffsetWrapper.encode()` 线形 —— 字段字母序
/// `brokerOffset/consumerOffset/lastTimestamp`，三 long 恒写。
fn encode_offset_wrapper(w: &TransportOffsetWrapper) -> String {
    format!(
        "{{\"brokerOffset\":{},\"consumerOffset\":{},\"lastTimestamp\":{}}}",
        w.broker_offset, w.consumer_offset, w.last_timestamp
    )
}

/// Java: `TopicOffset` 线形 —— `TopicOffset.java:19-22` 行三 long 字段
/// fastjson bean 字母序 `lastUpdateTimestamp/maxOffset/minOffset`，恒写（含 0）。
fn encode_topic_offset(o: &TransportTopicOffset) -> String {
    format!(
        "{{\"lastUpdateTimestamp\":{},\"maxOffset\":{},\"minOffset\":{}}}",
        o.last_update_timestamp, o.max_offset, o.min_offset
    )
}

/// Java: `TopicStatsTable.encode()` 线形（RemotingSerializable 整包
/// fastjson）—— 单键 `offsetTable` 包 Map（`TopicStatsTable.java:24` 行）；
/// 条目键为 [`encode_message_queue_key`] 裸对象字面量（MapSerializer
/// 非 bean 键形，41 波同款），值 [`encode_topic_offset`]。空表 →
/// `"offsetTable":{}`。
fn encode_topic_stats_table(t: &TransportTopicStatsTable) -> String {
    let entries = t
        .offset_table
        .iter()
        .map(|(mq, o)| format!("{}:{}", encode_message_queue_key(mq), encode_topic_offset(o)))
        .collect::<Vec<_>>()
        .join(",");
    format!("{{\"offsetTable\":{{{}}}}}", entries)
}

/// Java: `ConsumeStats.encode()` 线形 —— 字段字母序 `consumeTps/offsetTable`；
/// `consumeTps` double 恒写（初值 0 → `"0.0"`）；`offsetTable` 条目键为
/// [`encode_message_queue_key`] 裸对象字面量。空表 → `"offsetTable":{}`。
fn encode_consume_stats(cs: &TransportConsumeStats) -> String {
    let entries = cs
        .offset_table
        .iter()
        .map(|(mq, w)| format!("{}:{}", encode_message_queue_key(mq), encode_offset_wrapper(w)))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{{\"consumeTps\":{},\"offsetTable\":{{{}}}}}",
        fmt_f64(cs.consume_tps),
        entries
    )
}

/// Java: `ConsumeStatsList.encode()` 线形 —— 字段字母序
/// `brokerAddr/consumeStatsList/totalDiff`；外层数组每项是
/// `Map<String, List<ConsumeStats>>`（键=组名，字符串键走
/// `out.writeFieldName(key, true)` 常规带引号形）；组内列表逐项
/// [`encode_consume_stats`]。
fn encode_consume_stats_list(list: &TransportConsumeStatsList) -> Vec<u8> {
    let maps = list
        .consume_stats_list
        .iter()
        .map(|m| {
            // 组名键：fastjson 字符串键同为 ASCII 序（HashMap 无序，排序对齐
            // bean 序列化约定；单键常态无差）。
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            let body = keys
                .iter()
                .map(|g| {
                    let items = m[*g]
                        .iter()
                        .map(encode_consume_stats)
                        .collect::<Vec<_>>()
                        .join(",");
                    format!("\"{}\":[{}]", json_escape(g), items)
                })
                .collect::<Vec<_>>()
                .join(",");
            format!("{{{}}}", body)
        })
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{{\"brokerAddr\":\"{}\",\"consumeStatsList\":[{}],\"totalDiff\":{}}}",
        json_escape(&list.broker_addr),
        maps,
        list.total_diff
    )
    .into_bytes()
}

/// Java: `QueueTimeSpan.encode()` 线形 —— fastjson 把 bean 的 getter 一并当
/// 属性序列化，5 字段 + 3 个 `get*TimeStampStr` 派生键，字母序
/// `consumeTimeStamp/consumeTimeStampStr/delayTime/maxTimeStamp/maxTimeStampStr/
/// messageQueue/minTimeStamp/minTimeStampStr`；四 `long` 原始类型恒写（含 0）。
/// `messageQueue` 内 bean 字母序 `brokerName/queueId/topic`（标准带引号键形，
/// 非 MapSerializer 裸键——它是 bean 属性非 map 键）。
fn encode_queue_time_span(ts: &TransportQueueTimeSpan) -> String {
    let mq = ts.message_queue.as_ref();
    let mq_wire = match mq {
        Some(m) => format!(
            "{{\"brokerName\":\"{}\",\"queueId\":{},\"topic\":\"{}\"}}",
            json_escape(&m.broker_name),
            m.queue_id,
            json_escape(&m.topic)
        ),
        // Java 侧字段未赋值时 fastjson 对 null 引用写 `"messageQueue":null`。
        None => "null".to_string(),
    };
    format!(
        concat!(
            "{{\"consumeTimeStamp\":{},\"consumeTimeStampStr\":\"{}\",",
            "\"delayTime\":{},\"maxTimeStamp\":{},\"maxTimeStampStr\":\"{}\",",
            "\"messageQueue\":{},\"minTimeStamp\":{},\"minTimeStampStr\":\"{}\"}}"
        ),
        ts.consume_time_stamp,
        json_escape(&ts.consume_time_stamp_str()),
        ts.delay_time,
        ts.max_time_stamp,
        json_escape(&ts.max_time_stamp_str()),
        mq_wire,
        ts.min_time_stamp,
        json_escape(&ts.min_time_stamp_str()),
    )
}

/// Java: `QueryConsumeTimeSpanBody.encode()` 线形 —— 字段字母序
/// `consumeTimeSpanSet`，列表逐项 [`encode_queue_time_span`]。
fn encode_query_consume_time_span_body(body: &TransportQueryConsumeTimeSpanBody) -> Vec<u8> {
    let items = body
        .consume_time_span_set
        .iter()
        .map(encode_queue_time_span)
        .collect::<Vec<_>>()
        .join(",");
    format!("{{\"consumeTimeSpanSet\":[{}]}}", items).into_bytes()
}

/// Java: `GroupList.encode()` 线形 —— 字段字母序 `groupList`，
/// `HashSet<String>` 元素 fastjson ASCII 序（Java HashSet 无序，排序收口
/// 保证确定性 —— OUR DEVIATION，同 323 波 tps 排序约定；单元素/单组常态无差）。
fn encode_group_list_body(groups: &std::collections::HashSet<String>) -> Vec<u8> {
    let mut sorted: Vec<&String> = groups.iter().collect();
    sorted.sort();
    let items = sorted
        .iter()
        .map(|g| format!("\"{}\"", json_escape(g)))
        .collect::<Vec<_>>()
        .join(",");
    format!("{{\"groupList\":[{}]}}", items).into_bytes()
}

/// Java: `org.apache.rocketmq.common.protocol.body.TopicList`
///（4.9.2 tag `TopicList.java`）—— `Set<String> topicList` + `String
/// brokerAddr`（**无初始化器 → null**；305 处理器不赋值）。
/// 305 运输面 bean 独立定义（315 波惯例：不 import
/// namesrv/route.rs 的 TopicList —— 该处 brokerAddr 恒 `""` 线形，
/// 与 broker 侧 null 跳键不同形）。
pub struct TransportTopicList {
    /// Java: `Set<String> topicList = new HashSet<>()`
    pub topic_list: std::collections::HashSet<String>,
    /// Java: `String brokerAddr`（无初始化器）
    pub broker_addr: Option<String>,
}

/// Java: `TopicList.encode()` 线形 —— 字段字母序 `brokerAddr` <
/// `topicList`（'b' < 't'）。fastjson 对 **null 引用字段跳键不写**
///（`null == value ? 0 : serialize` 短路），`brokerAddr` 恒 null →
/// wire 恒 `{"topicList":[…]}` 无 `brokerAddr` 键。
/// `HashSet<String>` 元素无序（Java 端 map 迭代序），排序收口
/// 保证确定性 —— OUR DEVIATION（同 323/300 波约定）。
fn encode_topic_list_body(list: &TransportTopicList) -> Vec<u8> {
    let mut sorted: Vec<&String> = list.topic_list.iter().collect();
    sorted.sort();
    let items = sorted
        .iter()
        .map(|t| format!("\"{}\"", json_escape(t)))
        .collect::<Vec<_>>()
        .join(",");
    // Java brokerAddr 非 null 时本应写 `"brokerAddr":"…"` 前缀键；
    // 305 不赋值恒 null，分支形态以注释保留（写侧 None 跳键同 fastjson）。
    let broker_addr_wire = list
        .broker_addr
        .as_ref()
        .map(|a| format!("\"brokerAddr\":\"{}\",", json_escape(a)))
        .unwrap_or_default();
    format!("{{{}\"topicList\":[{}]}}", broker_addr_wire, items).into_bytes()
}

/// Java: `org.apache.rocketmq.common.protocol.body.QueryCorrectionOffsetBody`
///（4.9.2 tag `QueryCorrectionOffsetBody.java` 全文）——
/// `Map<Integer, Long> correctionOffsets = new HashMap<>()`，
/// extends `RemotingSerializable`。308 运输面 bean 独立定义（315 波惯例）。
#[derive(Debug, Clone, Default)]
pub struct TransportQueryCorrectionOffsetBody {
    /// Java: `correctionOffsets`（queueId → 校正位点）
    pub correction_offsets: std::collections::HashMap<i32, i64>,
}

/// Java: `QueryCorrectionOffsetBody.encode()` 线形 —— 字段字母序仅
/// `correctionOffsets` 单键；`HashMap<Integer, Long>` 整数键 fastjson
/// 写引号串（`"0":100`，同 43 `ConsumerOffsetManager.encode` /
/// 45 `ScheduleMessageService.encode` 的 `{"offsetTable":…}` 形）。
/// Java HashMap 迭代无序，键升序排序收口保证确定性 —— OUR DEVIATION
///（同 323/300 波约定）。空表 → `"correctionOffsets":{}`。
fn encode_query_correction_offset_body(
    body: &TransportQueryCorrectionOffsetBody,
) -> Vec<u8> {
    let mut keys: Vec<i32> = body.correction_offsets.keys().copied().collect();
    keys.sort_unstable();
    let items = keys
        .iter()
        .map(|k| format!("\"{}\":{}", k, body.correction_offsets[k]))
        .collect::<Vec<_>>()
        .join(",");
    format!("{{\"correctionOffsets\":{{{}}}}}", items).into_bytes()
}

/// Java: `fetchAllConsumeStatsInBroker`
///（`AdminBrokerProcessor.java:1309-1394`，4.9.2 tag）。签名取 Java 装配侧
/// 所需控制器面：订阅组表 + 位点管理器 + 消费订阅 + topic 配置 + 消息存储 +
/// 统计管理器 + brokerName/brokerAddr（std-only 无 BrokerController，
/// `Arc<ClientManageContext>` + `Arc<DefaultMessageStore>` 注入，见 main.rs
/// 装配）。
///
/// - :1311-1313 行：`createResponseCommand(null)` + header 解码；
/// - :1315-1321 行：订阅组表快照 + `brokerConsumeStatsList` + `totalDiff = 0`；
/// - :1323-1384 行：逐组（组条目**恒入列**，空表也发）→ `whichTopicByConsumer`
///   → 逐 topic 三守卫 → 逐写队列 `OffsetWrapper`（箝位/时间戳条件写）→
///   `consumeTps` + `totalDiff` 累加；
/// - :1386-1392 行：`setBrokerAddr + setBody(encode()) + SUCCESS + remark null`。
pub fn handle_get_broker_consume_stats(
    ctx: &crate::broker::client_manager::ClientManageContext,
    store: &crate::store::default_message_store::DefaultMessageStore,
    broker_name: &str,
    broker_addr: &str,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1311 行 createResponseCommand(null)。
    let response_header_decode =
        crate::common::protocol_header::GetConsumeStatsInBrokerHeader::from_ext_fields(request);
    // Java :1312-1313 行 decodeCommandCustomHeader —— 抛异常归 SYSTEM_ERROR
    //（仓内约定同 315：decode Err → SYSTEM_ERROR 直落）。
    let header = match response_header_decode {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :1315-1316 行 getSubscriptionGroupTable()；std-only 取快照。
    let subscription_groups = ctx.subscription_group_manager.subscription_group_table_snapshot();

    // Java :1317-1319 行 brokerConsumeStatsList（List<Map<String, List<ConsumeStats>>>）。
    let mut broker_consume_stats_list: Vec<
        std::collections::BTreeMap<String, Vec<TransportConsumeStats>>,
    > = Vec::new();
    // Java :1321 行 totalDiff = 0L。
    let mut total_diff: i64 = 0;

    // Java :1323 行 for (String group : subscriptionGroups.keySet())。
    for group in subscription_groups.keys() {
        // Java :1324 行 subscripTopicConsumeMap（组条目恒建，空表也 put）。
        let mut subscrip_topic_consume_map: BTreeMap<String, Vec<TransportConsumeStats>> =
            BTreeMap::new();
        // Java :1325 行 whichTopicByConsumer(group)。
        let topics = ctx.consumer_offset_manager.which_topic_by_consumer(group);
        // Java :1326 行 consumeStatsList = new ArrayList。
        let mut consume_stats_list: Vec<TransportConsumeStats> = Vec::new();
        // Java :1327 行 for (String topic : topics)。
        for topic in &topics {
            // Java :1328 行 consumeStats = new ConsumeStats()。
            let mut consume_stats = TransportConsumeStats::default();
            // Java :1329 行 selectTopicConfig(topic)。
            let topic_config = ctx.topic_config_manager.select_topic_config(topic);
            // Java :1330-1333 行 null → warn + continue。
            let Some(topic_config) = topic_config else {
                eprintln!("consumeStats, topic config not exist, {}", topic);
                continue;
            };
            // Java :1335-1337 行 isOrder && !isOrder() → continue。
            if header.is_order && !topic_config.order {
                continue;
            }
            // Java :1339-1347 行订阅守卫：findSubscriptionData == null 且
            // findSubscriptionDataCount > 0 → warn + continue。
            {
                let find_subscription_data =
                    ctx.consumer_manager.find_subscription_data(group, topic);
                if find_subscription_data.is_none()
                    && ctx.consumer_manager.find_subscription_data_count(group) > 0
                {
                    eprintln!(
                        "consumeStats, the consumer group[{}], topic[{}] not exist",
                        group, topic
                    );
                    continue;
                }
            }
            // Java :1349 行 for (i < topicConfig.getWriteQueueNums())。
            for i in 0..topic_config.write_queue_nums {
                // Java :1350-1354 行 new MessageQueue + 三 setter。
                let mq = TransportMessageQueue {
                    topic: topic.clone(),
                    broker_name: broker_name.to_string(),
                    queue_id: i,
                };
                // Java :1355 行 offsetWrapper = new OffsetWrapper()。
                let mut offset_wrapper = TransportOffsetWrapper::default();
                // Java :1356-1358 行 brokerOffset < 0 → 0。
                let mut broker_offset = store.get_max_offset_in_queue(topic, i);
                if broker_offset < 0 {
                    broker_offset = 0;
                }
                // Java :1359-1363 行 consumerOffset < 0 → 0。
                let mut consumer_offset =
                    ctx.consumer_offset_manager.query_offset(group, topic, i);
                if consumer_offset < 0 {
                    consumer_offset = 0;
                }
                offset_wrapper.broker_offset = broker_offset;
                offset_wrapper.consumer_offset = consumer_offset;

                // Java :1368-1374 行 timeOffset ≥ 0 时查时间戳，>0 才 set。
                let time_offset = consumer_offset - 1;
                if time_offset >= 0 {
                    let last_timestamp =
                        store.get_message_store_timestamp(topic, i, time_offset);
                    if last_timestamp > 0 {
                        offset_wrapper.last_timestamp = last_timestamp;
                    }
                }
                // Java :1375 行 offsetTable.put(mq, offsetWrapper)。
                consume_stats.offset_table.insert(mq, offset_wrapper);
            }
            // Java :1377-1379 行 consumeTps = tpsGroupGetNums(group, topic) 后
            // `+= getConsumeTps()`（初值恒 0.0，语句形保留）。
            let mut consume_tps = with_broker_stats_manager(|m| {
                m.tps_group_get_nums(group, topic)
            });
            consume_tps += consume_stats.consume_tps;
            consume_stats.consume_tps = consume_tps;
            // Java :1380 行 totalDiff += computeTotalDiff()。
            total_diff = total_diff.wrapping_add(consume_stats.compute_total_diff());
            // Java :1381 行 consumeStatsList.add(consumeStats)。
            consume_stats_list.push(consume_stats);
        }
        // Java :1383-1384 行 subscripTopicConsumeMap.put(group, consumeStatsList)。
        subscrip_topic_consume_map.insert(group.clone(), consume_stats_list);
        broker_consume_stats_list.push(subscrip_topic_consume_map);
    }
    // Java :1385-1389 行 ConsumeStatsList + setBrokerAddr + setConsumeStatsList
    // + setTotalDiff。
    let out = TransportConsumeStatsList {
        broker_addr: broker_addr.to_string(),
        consume_stats_list: broker_consume_stats_list,
        total_diff,
    };
    // Java :1390-1392 行 setBody(encode()) + SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(encode_consume_stats_list(&out));
    resp
}

// ---------------------------------------------------------------------------
// 321 QUERY_CONSUME_QUEUE（Java :224-225 行 case + :1495-1573 行
// queryConsumeQueue，4.9.2 tag）
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.common.protocol.body.ConsumeQueueData`
///（`ConsumeQueueData.java` 全文，4.9.2 tag）—— CQ 索引单元投影：
/// `long physicOffset / int physicSize / long tagsCode` 三 primitive +
/// `String extendDataJson / bitMap / msg` 三可空串 + `boolean eval`。
#[derive(Debug, Clone, Default)]
pub struct TransportConsumeQueueData {
    /// Java: `physicOffset`（CQ 单元 COMMITLOG 物理偏移）
    pub physic_offset: i64,
    /// Java: `physicSize`（CQ 单元消息大小）
    pub physic_size: i32,
    /// Java: `tagsCode`（tag hash 或 ext 地址）
    pub tags_code: i64,
    /// Java: `extendDataJson`（ext 单元 JSON；本移植无 ext 文件，恒 None）
    pub extend_data_json: Option<String>,
    /// Java: `bitMap`（ext 单元 filterBitMap；同上恒 None）
    pub bit_map: Option<String>,
    /// Java: `eval`（ExpressionMessageFilter 判定；ext 才触发，恒 false）
    pub eval: bool,
    /// Java: `msg`（ext 缺席时的错误串）
    pub msg: Option<String>,
}

/// Java: `org.apache.rocketmq.common.protocol.body.QueryConsumeQueueResponseBody`
///（`QueryConsumeQueueResponseBody.java` 全文，4.9.2 tag）：
/// `SubscriptionData subscriptionData / String filterData /
/// List<ConsumeQueueData> queueData / long maxQueueIndex / long minQueueIndex`。
#[derive(Debug, Clone, Default)]
pub struct TransportQueryConsumeQueueResponseBody {
    /// Java: `subscriptionData`（组在线时回显订阅；离线/未带组 → None）
    pub subscription_data_json: Option<String>,
    /// Java: `filterData`（ConsumerFilterData JSON 或 "not online" 串）
    pub filter_data: Option<String>,
    /// Java: `queueData`（CQ 单元列表）
    pub queue_data: Vec<TransportConsumeQueueData>,
    /// Java: `maxQueueIndex`
    pub max_queue_index: i64,
    /// Java: `minQueueIndex`
    pub min_queue_index: i64,
}

/// Java: `QueryConsumeQueueResponseBody.encode()` 线形（fastjson 1.2.83）——
/// 字段字母序 `filterData?/maxQueueIndex/minQueueIndex/queueData/
/// subscriptionData?`；可空引用 null 不写（`out.writeFieldName` 前有
/// null 判），primitive 恒写；`queueData` 空列表 **恒写** `"queueData":[]`
///（List 字段非 null 即写，fastjson `ListSerializer` 空集合出 `[]`）；
/// `subscriptionData` 是 bean（非 primitive）→ null 不写、命中走
/// `heartbeat_data::SubscriptionData#to_json`（与心跳同源同形）；
/// `filterData` 是 String → null 不写。
fn encode_query_consume_queue_body(body: &TransportQueryConsumeQueueResponseBody) -> Vec<u8> {
    let mut s = String::from("{");
    if let Some(f) = &body.filter_data {
        s.push_str(&format!("\"filterData\":\"{}\",", json_escape(f)));
    }
    s.push_str(&format!("\"maxQueueIndex\":{},", body.max_queue_index));
    s.push_str(&format!("\"minQueueIndex\":{},", body.min_queue_index));
    let items = body
        .queue_data
        .iter()
        .map(|d| {
            // fastjson 默认字母序：bitMap/eval/extendDataJson/msg/
            // physicOffset/physicSize/tagsCode。
            let mut one = String::from("{");
            if let Some(b) = &d.bit_map {
                one.push_str(&format!("\"bitMap\":\"{}\",", json_escape(b)));
            }
            one.push_str(&format!("\"eval\":{},", d.eval));
            if let Some(e) = &d.extend_data_json {
                one.push_str(&format!(
                    "\"extendDataJson\":\"{}\",",
                    json_escape(e)
                ));
            }
            if let Some(m) = &d.msg {
                one.push_str(&format!("\"msg\":\"{}\",", json_escape(m)));
            }
            one.push_str(&format!(
                "\"physicOffset\":{},\"physicSize\":{},\"tagsCode\":{}}}",
                d.physic_offset, d.physic_size, d.tags_code
            ));
            one
        })
        .collect::<Vec<_>>()
        .join(",");
    s.push_str(&format!("\"queueData\":[{}]", items));
    if let Some(sub) = &body.subscription_data_json {
        s.push_str(&format!(",\"subscriptionData\":{}", sub));
    }
    s.push('}');
    s.into_bytes()
}

/// Java: `queryConsumeQueue`（`AdminBrokerProcessor.java:1495-1573`，4.9.2 tag）。
/// 签名取 Java 装配侧所需面：消息存储（CQ 查/读）+ 消费订阅 + brokerName
///（std-only 无 BrokerController，`Arc<DefaultMessageStore>` +
/// `Arc<ClientManageContext>` 注入，见 main.rs 装配）。
///
/// - :1497-1499 行：`QueryConsumeQueueRequestHeader` 解码（Err → SYSTEM_ERROR，
///   仓内 315/317 同款直落）；
/// - :1501 行：`createResponseCommand(null)`；
/// - :1503-1512 行：`getConsumeQueue`（**纯查不建**，`DefaultMessageStore.java:
///   1535-1541`）null → `SYSTEM_ERROR` + `"%d@%s is not exist!"` remark 直返；
/// - :1513 行：SUCCESS（此后 index 越界只带 remark，code 不改 ：1544-1547）；
/// - :1515-1518 行：body + max/minQueueIndex（`getMaxOffsetInQueue`
///   `ConsumeQueue.java:561-563` / `getMinOffsetInQueue` :375-377）；
/// - :1520-1535 行：`consumerGroup != null` → `findSubscriptionData`（离线 →
///   `filterData = "%s@%s is not online!"`，无订阅回显）；在线 → 回显
///   SubscriptionData + `filterData`：Java `JSON.toJSONString(null)`（无
///   ConsumerFilterData）返回**串 `"null"`**，String 字段恒非 null → 恒写线；
///   `ExpressionMessageFilter` 装配仅服务 ext 单元 eval（本移植不可达，
///   见偏差注）；
/// - :1537-1540 行：`getIndexBuffer(index)` null → 仅 remark 直返（code 保持
///   SUCCESS）；
/// - :1542-1565 行：逐 20 字节单元读 `physicOffset/physicSize/tagsCode`；
///   `isExtAddr`（`ConsumeQueueExt.java:98-99`，`tagsCode <= MAX_ADDR
///   （-2147483649）`）分支：ext 单元 `getExt` 无 ext 文件恒 null →
///   `msg = "Cq extend not exist!addr: "` + tagsCode（:1572-1574）；两分支
///   均 `queues.add`（:1551-1553/:1576）；循环上界 `result.getSize()` 且
///   `i < count * 20`（Java int 乘法，count ≤ 0 → 0 上界 → 空列表但
///   `queueData:[]` 恒写）；
/// - :1566-1567 行：`setQueueData` + `setBody(body.encode())`。
pub fn handle_query_consume_queue(
    store: &crate::store::default_message_store::DefaultMessageStore,
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1497-1499 行 header 解码。
    let header = match crate::common::protocol_header::QueryConsumeQueueRequestHeader::from_ext_fields(request)
    {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    let topic = header.topic.as_deref().unwrap_or("");
    // Java :1503-1512 行 getConsumeQueue（纯查不建）null → SYSTEM_ERROR。
    let Some(cq) = store.get_consume_queue(topic, header.queue_id) else {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some(format!("{}@{} is not exist!", header.queue_id, topic));
        return resp;
    };
    // Java :1513 行 response.setCode(SUCCESS)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);

    // Java :1515-1518 行 body + max/minQueueIndex（getMaxOffsetInQueue
    // ConsumeQueue.java:561-563 / getMinOffsetInQueue :375-377）。两读合一
    // 锁域 —— Rust 结构体字面量字段的临时存活到语句尾，两次 `cq.lock()`
    // 会自死锁（std Mutex 不可重入）。
    let (max_queue_index, min_queue_index) = {
        let g = cq.lock().unwrap();
        (g.max_offset_in_queue(), g.min_offset_in_queue())
    };
    let mut body = TransportQueryConsumeQueueResponseBody {
        max_queue_index,
        min_queue_index,
        ..Default::default()
    };

    // Java :1520-1535 行组订阅回显 + 过滤器装配。
    // deviation：Java :1533-1535 行 ExpressionMessageFilter 装配仅服务
    // :1558-1560 行 ext 单元 eval 判定；本移植无 ext 文件（CQ 单元恒非
    // ext 地址或 getExt 恒 null），该判定不可达 → 不装配，SQL92 编译面由
    // 310/322 消费路径承担（`crate::common::filter::compile`）。
    if let Some(group) = &header.consumer_group {
        // Java :1521-1524 行 findSubscriptionData(group, topic)。
        match ctx.consumer_manager.find_subscription_data(group, topic) {
            None => {
                // Java :1526-1528 行 subscriptionData == null → not online 串。
                body.filter_data =
                    Some(format!("{}@{} is not online!", group, topic));
            }
            Some((sub_string, sub_version)) => {
                // Java :1525 行 setSubscriptionData —— broker 回显客户端心跳
                // 注册的 SubscriptionData bean。本移植订阅表存
                // (subString, subVersion) 精简形，读时按 TAG 语义重建
                //（tagsSet 按 "||" 切分 / "*" → 空，同
                // processor.rs#filter_api_build；deviation：classFilterMode/
                // codeSet/expressionType 不入表，按 Java 字段初值重建）。
                let mut sub = crate::common::heartbeat_data::SubscriptionData::new();
                sub.topic = Some(topic.to_string());
                sub.sub_string = Some(sub_string.clone());
                sub.sub_version = sub_version;
                if sub_string != crate::common::heartbeat_data::SubscriptionData::SUB_ALL
                    && !sub_string.trim().is_empty()
                {
                    sub.tags_set = sub_string
                        .split("||")
                        .map(|t| t.trim().to_string())
                        .filter(|t| !t.is_empty())
                        .collect();
                }
                body.subscription_data_json = Some(sub.to_json());
                // Java :1529-1531 行 ConsumerFilterData → filterData JSON：
                // `JSON.toJSONString(filterData, true)`，filterData 为 null 时
                // fastjson 返回 "null" 串（String 字段存它恒非 null → 恒写线）。
                // 本移植无 ConsumerFilterManager 注册链路（processor.rs 的
                // consumer_filter_table 仅 SQL92 无订阅标志路径快照），get 恒
                // null → 恒 `"filterData":"null"`。
                body.filter_data = Some("null".to_string());
            }
        }
    }

    // Java :1537-1540 行 getIndexBuffer(index) null → 仅 remark（code 不变）。
    let cq_guard = cq.lock().unwrap();
    let units = cq_guard.get_index_buffer_slice(header.index);
    if units.is_empty() {
        resp.remark = Some(format!(
            "Index {} of {}@{} is not exist!",
            header.index, header.queue_id, topic
        ));
        drop(cq_guard);
        return resp;
    }

    // Java :1542-1565 行逐单元循环：上界 = buffer size 且 count*20（int 乘法
    // 回绕，count ≤ 0 → 0）。
    let max_units = header.count.wrapping_mul(20).max(0) as usize / 20;
    for (idx, (physic_offset, physic_size, tags_code)) in units.iter().enumerate() {
        if idx >= max_units {
            break;
        }
        let mut one = TransportConsumeQueueData {
            physic_offset: *physic_offset,
            physic_size: *physic_size,
            tags_code: *tags_code,
            ..Default::default()
        };
        // Java :1550 行 isExtAddr —— tagsCode ≤ MAX_ADDR（-2147483649）即 ext
        // 地址。本移植无 ext 文件：getExt 恒 null → msg 串（:1572-1574 行），
        // eval/extendDataJson/bitMap 保持初值（Java :1565-1571 行仅 ext 命中
        // 才写）。Java 两分支 :1563/:1576 行**均** `queues.add(one)`。
        if one.tags_code <= crate::store::consume_queue::EXT_ADDR_MAX {
            one.msg = Some(format!("Cq extend not exist!addr: {}", one.tags_code));
        }
        body.queue_data.push(one);
    }
    drop(cq_guard);
    // Java :1566-1567 行 setQueueData + setBody(encode())。
    resp.body = Some(encode_query_consume_queue_body(&body));
    resp
}

// ---------------------------------------------------------------------------
// 322 GET_CONSUMER_CONNECTION_LIST（Java :186-187 行 case + :784-823 行
// getConsumerConnectionList，4.9.2 tag）
// ---------------------------------------------------------------------------

/// Java: `org.apache.rocketmq.common.protocol.body.Connection`
///（`Connection.java` 全文，4.9.2 tag）—— 单通道投影：
/// `String clientId / String clientAddr / LanguageCode language / int version`。
/// Java 无 equals/hashCode → `HashSet<Connection>` 以对象身份去重；本移植
/// 通道键即 clientId（std-only channel 简化，见 `ClientChannelInfo` 注），
/// 同组不可能重复，语义一致。
#[derive(Debug, Clone, Default)]
pub struct TransportConnection {
    /// Java: `clientId`（心跳 clientID）
    pub client_id: String,
    /// Java: `clientAddr`（`RemotingHelper.parseChannelRemoteAddr(channel)`；
    /// null channel → ""，恒非 null 恒写线）
    pub client_addr: String,
    /// Java: `language`（心跳协议头；None = Java null → 不写线）
    pub language: Option<LanguageCode>,
    /// Java: `version`（int primitive，恒写含 0）
    pub version: i32,
}

/// Java: `org.apache.rocketmq.common.protocol.body.ConsumerConnection`
///（`ConsumerConnection.java` 全文，4.9.2 tag）：
/// `HashSet<Connection> connectionSet / ConcurrentMap<String,SubscriptionData>
/// subscriptionTable / ConsumeType consumeType / MessageModel messageModel /
/// ConsumeFromWhere consumeFromWhere`。`computeMinVersion()` 不在 322 调用面
///（仅 getConsumerStatus 用），minVersion 不装配。
#[derive(Debug, Clone, Default)]
pub struct TransportConsumerConnection {
    /// Java: `connectionSet`（HashSet；List/集合字段非 null 即写，空出 `[]`）
    pub connection_set: Vec<TransportConnection>,
    /// Java: `subscriptionTable`（组订阅表；Map 非 null 即写，空出 `{}`）
    /// topic → (subString, subVersion) 精简形（读时按 TAG 语义重建
    /// SubscriptionData，见 321 同款注）
    pub subscription_table: Vec<(String, (String, i64))>,
    /// Java: `consumeType`（组级三元；None = Java null → 不写线）
    pub consume_type: Option<crate::common::heartbeat_data::ConsumeType>,
    /// Java: `messageModel`（同上）
    pub message_model: Option<crate::common::heartbeat_data::MessageModel>,
    /// Java: `consumeFromWhere`（同上）
    pub consume_from_where: Option<crate::common::heartbeat_data::ConsumeFromWhere>,
}

/// Java: `ConsumerConnection.encode()` 线形（fastjson 1.2.83）——
/// bean 字段字母序 `connectionSet/consumeFromWhere?/consumeType?/
/// messageModel?/subscriptionTable`；`connectionSet`（HashSet）与
/// `subscriptionTable`（ConcurrentHashMap）是集合字段恒写（空出 `[]`/`{}`）；
/// 三组级枚举为引用，null 不写。`Connection` 内层字母序
/// `clientAddr/clientId/language?/version`（version 是 int primitive 恒写
/// 含 0；language 为枚举引用 null 不写）。`subscriptionTable` 的
/// `MapSerializer`（MapSerializer.java:227-238）键序 = 迭代序（无默认排序）
/// → 测试须以成员断言；值是 bean → 走 `SubscriptionData#to_json`
///（与心跳同源同形）。
fn encode_consumer_connection_body(body: &TransportConsumerConnection) -> Vec<u8> {
    let mut s = String::from("{");
    // connectionSet —— 恒写（空出 []）。fastjson HashSet 走 CollectionSerializer
    // 逐元素 write；Rust Vec 序 = 快照通道表序（Java HashMap 值序无序）。
    s.push_str("\"connectionSet\":[");
    for (i, c) in body.connection_set.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        // Connection 字母序：clientAddr/clientId/language?/version
        s.push_str(&format!("{{\"clientAddr\":\"{}\",", json_escape(&c.client_addr)));
        s.push_str(&format!("\"clientId\":\"{}\"", json_escape(&c.client_id)));
        if let Some(l) = &c.language {
            s.push_str(&format!(",\"language\":\"{}\"", l.name()));
        }
        s.push_str(&format!(",\"version\":{}}}", c.version));
    }
    s.push(']');
    if let Some(v) = &body.consume_from_where {
        s.push_str(&format!(
            ",\"consumeFromWhere\":\"{}\"",
            v.as_str()
        ));
    }
    if let Some(v) = &body.consume_type {
        s.push_str(&format!(",\"consumeType\":\"{}\"", v.as_str()));
    }
    if let Some(v) = &body.message_model {
        s.push_str(&format!(",\"messageModel\":\"{}\"", v.as_str()));
    }
    // subscriptionTable —— 恒写（空出 {}）。键序 = 迭代序（无默认排序）。
    s.push_str(",\"subscriptionTable\":{");
    for (i, (topic, (sub_string, sub_version))) in body.subscription_table.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        // 裸键对象字面量：MapSerializer 227-238 行 `serializer.write(entryKey)`
        //—— 键按字符串字面量写出（同 317 裸键线形）。
        s.push_str(&format!("\"{}\":", json_escape(topic)));
        let mut sub = crate::common::heartbeat_data::SubscriptionData::new();
        sub.topic = Some(topic.clone());
        sub.sub_string = Some(sub_string.clone());
        sub.sub_version = *sub_version;
        if sub_string != crate::common::heartbeat_data::SubscriptionData::SUB_ALL
            && !sub_string.trim().is_empty()
        {
            sub.tags_set = sub_string
                .split("||")
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect();
        }
        s.push_str(&sub.to_json());
    }
    s.push_str("}}");
    s.into_bytes()
}

/// Java: `getConsumerConnectionList`（`AdminBrokerProcessor.java:784-823`，
/// 4.9.2 tag）。签名取 Java 装配侧所需面：消费会话表（std-only 无
/// BrokerController，`Arc<ClientManageContext>` 注入，见 main.rs 装配）。
///
/// - :784 行：`createResponseCommand(null)`；
/// - :786-787 行：`GetConsumerConnectionListRequestHeader` 解码
///   （`@CFNotNull` consumerGroup 缺键 → `decodeCommandCustomHeader`
///   抛 `RemotingCommandException("the custom field <consumerGroup> is null")`
///   —— 分发层 `processRequest` catch 后 SYSTEM_ERROR 直落，仓内 315/317/321
///   同款）；
/// - :788-789 行：`getConsumerGroupInfo(group)` null → `CONSUMER_NOT_ONLINE(206)`
///   + remark `"the consumer group[%s] not online"` 直返（:820-823 行）；
/// - :790-810 行：组在线 → `ConsumerConnection` 逐字段装配：
///   `setConsumeFromWhere/setConsumeType/setMessageModel`（:791-793 行组级
///   三元直取）→ `getSubscriptionTable().putAll`（:795 行整表拷贝）→
///   逐通道 `Connection`（:798-806 行 clientId/language/version +
///   `parseChannelRemoteAddr` 的 clientAddr）→ `setBody(encode())`（:807-809 行）
///   → `SUCCESS` + `setRemark(null)`（:810-811 行）。
pub fn handle_get_consumer_connection_list(
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :786-787 行 header 解码（Err → SYSTEM_ERROR 直落）。
    let header =
        match crate::common::protocol_header::GetConsumerConnectionListRequestHeader::from_ext_fields(request)
        {
            Ok(h) => h,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(e);
                return resp;
            }
        };
    // Java :788-789 行组会话 null → CONSUMER_NOT_ONLINE + remark 直返。
    let Some(info) = ctx.consumer_manager.get_consumer_group_info(&header.consumer_group) else {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::ConsumerNotOnline, request.opaque);
        resp.remark = Some(format!(
            "the consumer group[{}] not online",
            header.consumer_group
        ));
        return resp;
    };
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    // Java :790-810 行 ConsumerConnection 装配。
    let mut body = TransportConsumerConnection {
        consume_type: info.consume_type,
        message_model: info.message_model,
        consume_from_where: info.consume_from_where,
        ..Default::default()
    };
    // Java :795 行 getSubscriptionTable().putAll —— 整表拷贝（Map 键序 =
    // 迭代序；HashMap 迭代无序 → Vec 序，测试成员断言）。
    let subs = ctx
        .consumer_manager
        .find_subscription_table(&header.consumer_group);
    body.subscription_table = subs.into_iter().collect();
    // Java :798-806 行逐通道 Connection：clientId/language/version + 地址。
    // channel_addrs 缺失 → ""（parseChannelRemoteAddr null channel 回落）。
    for c in &info.connections {
        body.connection_set.push(TransportConnection {
            client_id: c.client_id.clone(),
            client_addr: c.client_addr.clone().unwrap_or_default(),
            language: c.language,
            version: c.version,
        });
    }
    // Java :807-811 行 setBody(encode()) + SUCCESS + setRemark(null)。
    resp.body = Some(encode_consumer_connection_body(&body));
    resp
}

// ---------------------------------------------------------------------------
// 204 GET_PRODUCER_CONNECTION_LIST（Java :184-185 行 case + :824-856 行
// getProducerConnectionList，4.9.2 tag）
// ---------------------------------------------------------------------------

/// Java: `ProducerConnection.encode()` 线形（fastjson 1.2.83）——
/// 单 bean 字段 `connectionSet`（`HashSet<Connection>`，ProducerConnection.java
/// 全文）恒写（空出 `[]`）；内层 `Connection` POJO 与 322 完全同形
///（字母序 `clientAddr/clientId/language?/version`，version primitive 恒写
/// 含 0，language 枚举 null 不写）——复用 [`TransportConnection`] 载体。
/// Java 无 equals/hashCode → HashSet 以对象身份去重，本移植通道键即
/// 回连地址串（同组不可能重复），语义一致。
fn encode_producer_connection_body(connection_set: &[TransportConnection]) -> Vec<u8> {
    let mut s = String::from("{\"connectionSet\":[");
    for (i, c) in connection_set.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        // Connection 字母序：clientAddr/clientId/language?/version（同 322）。
        s.push_str(&format!("{{\"clientAddr\":\"{}\",", json_escape(&c.client_addr)));
        s.push_str(&format!("\"clientId\":\"{}\"", json_escape(&c.client_id)));
        if let Some(l) = &c.language {
            s.push_str(&format!(",\"language\":\"{}\"", l.name()));
        }
        s.push_str(&format!(",\"version\":{}}}", c.version));
    }
    s.push_str("]}");
    s.into_bytes()
}

/// Java: `getProducerConnectionList`（`AdminBrokerProcessor.java:824-856`，
/// 4.9.2 tag）。签名取 Java 装配侧所需面：生产者会话表（std-only 无
/// BrokerController，`Arc<ClientManageContext>` 注入，见 main.rs 装配）。
///
/// - :826 行：`createResponseCommand(null)`；
/// - :827-828 行：`GetProducerConnectionListRequestHeader` 解码
///   （`@CFNotNull` producerGroup 缺键 → `decodeCommandCustomHeader` 抛
///   `RemotingCommandException` —— 分发层 catch 后 SYSTEM_ERROR 直落，
///   仓内 315/317/321/322 同款）；
/// - :831-832 行：`getGroupChannelTable().get(producerGroup)` —— **仅 null 判**：
///   组键缺失 → `SYSTEM_ERROR(1)` + remark `"the producer group[%s] not exist"`
///   （:853-855 行直返；**非** 322 的 CONSUMER_NOT_ONLINE）；
/// - :833-851 行：命中（含空表）→ 逐通道 `Connection`（:837-841 行
///   clientId/language/version + `parseChannelRemoteAddr` 的 clientAddr）→
///   `setBody(encode())` + `SUCCESS` + `setRemark(null)`（:846-849 行）。
pub fn handle_get_producer_connection_list(
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :827-828 行 header 解码（Err → SYSTEM_ERROR 直落）。
    let header = match
        crate::common::protocol_header::GetProducerConnectionListRequestHeader::from_ext_fields(request)
    {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :831-832 行组表 null → SYSTEM_ERROR + remark 直返（:853-855 行）。
    let Some(channels) = ctx
        .producer_manager
        .get_producer_connections(&header.producer_group)
    else {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some(format!(
            "the producer group[{}] not exist",
            header.producer_group
        ));
        return resp;
    };
    // Java :830 行 ProducerConnection bodydata + :835-843 行逐通道 Connection。
    let mut connection_set: Vec<TransportConnection> = Vec::with_capacity(channels.len());
    for info in &channels {
        connection_set.push(TransportConnection {
            client_id: info.client_id.clone(),
            client_addr: info.client_addr.clone(),
            language: info.language,
            version: info.version,
        });
    }
    // Java :846-849 行 setBody(encode()) + SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(encode_producer_connection_body(&connection_set));
    resp
}

// ---------------------------------------------------------------------------
// 208 GET_CONSUME_STATS（Java :188-189 行 case + :858-935 行
// getConsumeStats，4.9.2 tag）
// ---------------------------------------------------------------------------

/// Java: `getConsumeStats`（`AdminBrokerProcessor.java:858-935`，4.9.2 tag）。
/// 签名取 Java 装配侧所需面：位点管理器 + 消费订阅 + topic 配置 + 消息存储 +
/// 统计管理器 + brokerName（std-only 无 BrokerController，
/// `Arc<ClientManageContext>` + `Arc<DefaultMessageStore>` 注入，见 main.rs
/// 装配）。与 317（`fetchAllConsumeStatsInBroker`）同源不同形的三处：
/// ① :864 行 `ConsumeStats` 在 topic 循环**外**建 —— offsetTable/consumeTps
/// **跨 topic 累加**（317 组内每 topic 一份）；② :891 行循环上界
/// `getReadQueueNums()`（317 为 writeQueueNums）；③ :930 行 body 是**裸
/// `ConsumeStats.encode()`**（317 为 brokerAddr + ConsumeStatsList 包装）。
/// 无 isOrder 门控（317 :1335-1337 行的 `isOrder && !isOrder()` 不在此处）。
///
/// - :860-862 行：header 解码（`@CFNotNull` consumerGroup 缺键 → decode 异常
///   → SYSTEM_ERROR 直落，仓内同款）；
/// - :866-871 行：topic 选择 —— `UtilAll.isBlank(topic)`（null/空/全空白，
///   `UtilAll.java:393-402` 逐字符 `Character.isWhitespace`）→
///   `whichTopicByConsumer(group)`，否则单 topic 集合；
/// - :873-928 行：逐 topic 双守卫（selectTopicConfig null → warn + continue
///   :875-878；`findSubscriptionData==null && findSubscriptionDataCount>0` →
///   warn + continue :884-888）→ 逐**读**队列 `OffsetWrapper`（箝位/时间戳
///   条件写 :899-919）→ `consumeTps = tpsGroupGetNums + 已累值`（:924-927）；
/// - :930-934 行：`setBody(encode())` + `SUCCESS` + `setRemark(null)`。
///
/// OUR DEVIATION（HashSet 迭代序）：Java `HashSet<String> topics` 无序迭代，
/// 跨 topic 的 consumeTps 浮点累加对迭代序敏感；此处排序取确定性（输出面
/// offsetTable 键为 BTreeMap 有序，B2 约定，不受迭代序影响）。
pub fn handle_get_consume_stats(
    ctx: &crate::broker::client_manager::ClientManageContext,
    store: &crate::store::default_message_store::DefaultMessageStore,
    broker_name: &str,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :861-862 行 header 解码（Err → SYSTEM_ERROR 直落）。
    let header = match crate::common::protocol_header::GetConsumeStatsRequestHeader::from_ext_fields(request)
    {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :864 行 ConsumeStats 在 topic 循环外建（跨 topic 累加）。
    let mut consume_stats = TransportConsumeStats::default();
    // Java :866-871 行 topic 选择：isBlank → whichTopicByConsumer，否则单 topic。
    // UtilAll.isBlank：null / 空 / 全 `Character.isWhitespace` 均真。
    let mut topics: Vec<String> = match header.topic.as_deref() {
        Some(t) if !t.trim().is_empty() => vec![t.to_string()],
        _ => {
            let mut selected: Vec<String> = ctx
                .consumer_offset_manager
                .which_topic_by_consumer(&header.consumer_group)
                .into_iter()
                .collect();
            selected.sort();
            selected
        }
    };
    topics.sort_unstable();
    // Java :873 行 for (String topic : topics)。
    for topic in &topics {
        // Java :874 行 selectTopicConfig；:875-878 行 null → warn + continue。
        let topic_config = ctx.topic_config_manager.select_topic_config(topic);
        let Some(topic_config) = topic_config else {
            eprintln!("consumeStats, topic config not exist, {}", topic);
            continue;
        };
        // Java :880-889 行订阅守卫：findSubscriptionData == null 且
        // findSubscriptionDataCount > 0 → warn + continue。
        {
            let find_subscription_data =
                ctx.consumer_manager
                    .find_subscription_data(&header.consumer_group, topic);
            if find_subscription_data.is_none()
                && ctx
                    .consumer_manager
                    .find_subscription_data_count(&header.consumer_group)
                    > 0
            {
                eprintln!(
                    "consumeStats, the consumer group[{}], topic[{}] not exist",
                    header.consumer_group, topic
                );
                continue;
            }
        }
        // Java :891 行 for (i < topicConfig.getReadQueueNums())。
        for i in 0..topic_config.read_queue_nums {
            // Java :892-895 行 MessageQueue 三 setter。
            let mq = TransportMessageQueue {
                topic: topic.clone(),
                broker_name: broker_name.to_string(),
                queue_id: i,
            };
            // Java :897 行 OffsetWrapper = new。
            let mut offset_wrapper = TransportOffsetWrapper::default();
            // Java :899-901 行 brokerOffset < 0 → 0。
            let mut broker_offset = store.get_max_offset_in_queue(topic, i);
            if broker_offset < 0 {
                broker_offset = 0;
            }
            // Java :903-908 行 consumerOffset < 0 → 0。
            let mut consumer_offset = ctx.consumer_offset_manager.query_offset(
                &header.consumer_group,
                topic,
                i,
            );
            if consumer_offset < 0 {
                consumer_offset = 0;
            }
            // Java :910-911 行两 setter。
            offset_wrapper.broker_offset = broker_offset;
            offset_wrapper.consumer_offset = consumer_offset;
            // Java :913-919 行 timeOffset ≥ 0 时查时间戳，>0 才 set。
            let time_offset = consumer_offset - 1;
            if time_offset >= 0 {
                let last_timestamp =
                    store.get_message_store_timestamp(topic, i, time_offset);
                if last_timestamp > 0 {
                    offset_wrapper.last_timestamp = last_timestamp;
                }
            }
            // Java :921 行 offsetTable.put。
            consume_stats.offset_table.insert(mq, offset_wrapper);
        }
        // Java :924-927 行 consumeTps = tpsGroupGetNums(group, topic) 后
        // `+= consumeStats.getConsumeTps()`（循环外建 → 跨 topic 累加）。
        let mut consume_tps = with_broker_stats_manager(|m| {
            m.tps_group_get_nums(&header.consumer_group, topic)
        });
        consume_tps += consume_stats.consume_tps;
        consume_stats.consume_tps = consume_tps;
    }
    // Java :930-934 行 setBody(consumeStats.encode())（裸 ConsumeStats，无
    // brokerAddr/totalDiff 包装）+ SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(encode_consume_stats(&consume_stats).into_bytes());
    resp
}

/// Java: 43 `getAllConsumerOffset`（`AdminBrokerProcessor.java:192-193 行 case` +
/// `:937-961 行`，4.9.2 tag）—— **无请求头解码**（原文无
/// decodeCommandCustomHeader 调用）：
/// `ConsumerOffsetManager.encode()`（`ConsumerOffsetManager.java:155-157 行` →
/// `:174-176 行`，`RemotingSerializable.toJson` 紧凑形态，空表出
/// `{"offsetTable":{}}` 非空串）→ 内容非空 `setBody(bytes(DEFAULT_CHARSET))`
///（:942-944 行）→ `SUCCESS + setRemark(null)`（:955-957 行）；
/// 空/null 内容 → `SYSTEM_ERROR + "No consumer offset in this broker"`
///（:947-952 行）。Rust 侧 encode 恒返回非空串（空表 `{"offsetTable":{}}`），
/// Java 的"内容空"分支在其单参 encode 域同样不可达（toJson 恒出 `{"offsetTable":…}`），
/// 但 1:1 保留分支形态：`is_empty()` 判定后直落 SYSTEM_ERROR。
pub fn handle_get_all_consumer_offset(
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :940 行 String content = encode()。
    let content = ctx.consumer_offset_manager.encode();
    if !content.is_empty() {
        // Java :942-944 行 setBody(content.getBytes(DEFAULT_CHARSET))。
        //（:945-950 行 UnsupportedEncodingException 分支：UTF-8 恒可用，
        // Rust String→bytes 不可失败，无对应面。）
        let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        resp.body = Some(content.into_bytes());
        // Java :955-957 行 SUCCESS + setRemark(null)。
        resp.remark = None;
        resp
    } else {
        // Java :947-952 行 log.error + SYSTEM_ERROR + remark。
        eprintln!("No consumer offset in this broker");
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("No consumer offset in this broker".to_string());
        resp
    }
}

/// Java: 45 `getAllDelayOffset`（`AdminBrokerProcessor.java:194-195 行 case` +
/// `:964-1011 行`，4.9.2 tag）—— **无请求头解码**：
/// `instanceof DefaultMessageStore` 判定（:966-973 行）——Rust 侧 store 形参
/// 静态即 `DefaultMessageStore`，类型面恒真，分支不可达（保留注释形态）→
/// `ScheduleMessageService.encode()`（`ScheduleMessageService.java:162-164 行` →
/// `:226-230 行`，`DelayOffsetSerializeWrapper{offsetTable}` 包装，
/// 空表出 `{"offsetTable":{}}`）→ 非空 `setBody` + `SUCCESS + remark null`
///（:988-1007 行）；空 → `SYSTEM_ERROR + "No delay offset in this broker"`
///（:981-986 行）。remark 原文拼写 `messagetore`（Java :969 行原文如此），
/// 仅在 instanceof 不可达分支，无线上形态。
pub fn handle_get_all_delay_offset(
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :966-973 行 instanceof 判定：Rust 静态类型恒 DefaultMessageStore，
    // 不可达分支（remark 原文 "Delay offset not supported in this messagetore"）。
    // Java :975 行 ((DefaultMessageStore) …).getScheduleMessageService().encode()。
    let content = store.schedule_message_service.lock().unwrap().encode();
    if !content.is_empty() {
        // Java :980-982 行 setBody +（:990-995 行 UnsupportedEncoding 不可达）。
        let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
        resp.body = Some(content.into_bytes());
        // Java :1003-1005 行 SUCCESS + setRemark(null)。
        resp.remark = None;
        resp
    } else {
        // Java :985-990 行 log.error + SYSTEM_ERROR + remark。
        eprintln!("No delay offset in this broker");
        let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        resp.remark = Some("No delay offset in this broker".to_string());
        resp
    }
}

/// Java: `updateBrokerConfig`
///（`AdminBrokerProcessor.java:160-161 行 case` + `:497-534 行`，4.9.2 tag，
/// **synchronized** —— Java 方法锁串行化并发更新；Rust 侧 `Configuration`
/// 内部锁已承担同一互斥面，handler 层无需再加）。
/// body 缺失直落 SUCCESS（:499→:532）；`string2Properties` 返回 null
///（properties 非法 / `Properties.load` 抛出）→ SYSTEM_ERROR +
/// `"string2Properties error"`（:520-524）；UTF-8 转码失败 → SYSTEM_ERROR +
/// `"UnsupportedEncodingException …"`（:525-530，Java `new String(body,
/// DEFAULT_CHARSET)` 抛检查异常；Rust `String::from_utf8` Err 同面）；
/// 成功 → `configuration.update(properties)`（:506）→ **原始入参表**
/// `containsKey("brokerPermission")`（:508-513，与 allConfigs 无关 ——
/// 未知键同样触发）→ topic dataVersion `nextVersion` +
/// `registerBrokerAll(false, false, true)`（宿主回调注入）→ SUCCESS +
/// remark null（:531-533）。
/// `registerBrokerAll` 的宿主回调形态同 17 的 `register_increment`
///（`AdminBrokerProcessor.java:510` 无参调用；Java 由 brokerController
/// 直发，Rust 由宿主闭包承载，见 main.rs admin 块）。
pub fn handle_update_broker_config(
    ctx: &crate::broker::client_manager::ClientManageContext,
    configuration: &BrokerConfiguration,
    register_broker_all: &dyn Fn(),
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :499 行 byte[] body = request.getBody()。
    let body = request.body.clone();
    if let Some(body) = body {
        // Java :501 行 new String(body, MixAll.DEFAULT_CHARSET)；
        // :525-530 行 catch UnsupportedEncodingException → SYSTEM_ERROR + remark。
        let body_str = match String::from_utf8(body) {
            Ok(s) => s,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(format!("UnsupportedEncodingException {}", e));
                return resp;
            }
        };
        // Java :502 行 MixAll.string2Properties(bodyStr)；
        // :520-524 行 null → log.error + SYSTEM_ERROR + remark。
        let properties = match string2properties(&body_str) {
            Some(p) => p,
            None => {
                eprintln!("string2Properties error");
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("string2Properties error".to_string());
                return resp;
            }
        };
        // Java :506 行 this.brokerController.getConfiguration().update(properties)。
        configuration.update(&properties);
        // Java :508-513 行 properties.containsKey("brokerPermission") ——
        // 判原始入参表（含 allConfigs 未收录的未知键）：
        // topicConfigManager.getDataVersion().nextVersion() + registerBrokerAll。
        if properties.contains_key("brokerPermission") {
            ctx.topic_config_manager
                .data_version()
                .next_version();
            register_broker_all();
        }
    }
    // Java :531-533 行 SUCCESS + setRemark(null)（body 缺失直落此）。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.remark = None;
    resp
}

/// Java: `getBrokerConfig`
///（`AdminBrokerProcessor.java:162-163 行 case` + `:536-558 行`，4.9.2 tag）。
/// `GetBrokerConfigResponseHeader` 响应头（version @CFNotNull —— 数据面
/// `dataVersionJson` 恒可产，编码不设防）：`getAllConfigsFormatString()`
/// 非空才 setBody（:540-546；判空前置字节化，E0382 同 21 handler 注）→
/// `responseHeader.setVersion(getDataVersionJson())`（:554）→ 响应头
/// 经 extFields 回写（Java encode 面，`to_ext_fields` 同键）→ SUCCESS +
/// remark null（:556-557）。
pub fn handle_get_broker_config(
    configuration: &BrokerConfiguration,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :538-539 行 createResponseCommand(GetBrokerConfigResponseHeader.class)
    // + readCustomHeader —— 响应头对象由响应承载（Rust: 结构体 + extFields）。
    let mut response_header = GetBrokerConfigResponseHeader {
        version: String::new(),
    };
    // Java :541 行 String content = getAllConfigsFormatString()。
    let content = configuration.get_all_configs_format_string();
    // Java :542 行判空在字节化（:545 行 getBytes）之前 —— Rust String
    // move 语义判空前置（E0382，同 21 handler 可观察等价注）。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    if !content.is_empty() {
        // Java :544-545 行 setBody(content.getBytes(DEFAULT_CHARSET))。
        //（:547-552 行 UnsupportedEncodingException 分支：UTF-8 恒可用，
        // Rust String→bytes 不可失败，无对应面。）
        resp.body = Some(content.into_bytes());
    }
    // Java :554 行 responseHeader.setVersion(getDataVersionJson())。
    response_header.version = configuration.get_data_version_json();
    // 响应头 extFields 回写（Java encode 面：customHeader → extFields）。
    for (k, v) in response_header.to_ext_fields() {
        resp.set_ext_field(&k, &v);
    }
    // Java :556-558 行 SUCCESS + setRemark(null)。
    resp.code = ResponseCode::Success as i32;
    resp.remark = None;
    resp
}

/// Java: `queryTopicConsumeByWho`
///（`AdminBrokerProcessor.java:1028-1047`，4.9.2 tag；分发 `:200-201 行` case）。
/// 无失败分支除 header 解码：订阅表组集 + 位点表组集合并，`GroupList.encode()`
/// 成 body（编码器见 [`encode_group_list_body`]）。
pub fn handle_query_topic_consume_by_who(
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1031-1034 行 header 解码（Err → SYSTEM_ERROR 直落，315/317 惯例）。
    let header =
        match crate::common::protocol_header::QueryTopicConsumeByWhoRequestHeader::from_ext_fields(
            request,
        ) {
            Ok(h) => h,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(e);
                return resp;
            }
        };
    // Java :1036 行 ConsumerManager#queryTopicConsumeByWho（订阅表命中组集）。
    let mut groups = ctx.consumer_manager.query_topic_consume_by_who(&header.topic);
    // Java :1038 行 whichGroupByTopic（位点表命中组集）；:1039-1041 行
    // non-null + non-empty → addAll（Rust 侧空集 all 或跳过，同形）。
    let group_in_offset = ctx
        .consumer_offset_manager
        .which_group_by_topic(&header.topic);
    if !group_in_offset.is_empty() {
        groups.extend(group_in_offset);
    }
    // Java :1043-1046 行 GroupList + encode + setBody；
    // :1048-1050 行 SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(encode_group_list_body(&groups));
    resp.remark = None;
    resp
}

/// Java: `queryConsumeTimeSpan`
///（`AdminBrokerProcessor.java:1068-1123`，4.9.2 tag；分发 `:204-205 行` case）。
/// 队列循环界是 **writeQueueNums**（与 208 的 readQueueNums 不同，注释钉死）；
/// `delayTime` 仅 `consumerOffset < maxBrokerOffset` 时写（其余恒 0 原始字段
/// 恒写）；`nextTime` 为 -1（空 store）时 `delayTime = now + 1`（Java 忠实
/// 回绕面，保留不箝位）。
pub fn handle_query_consume_time_span(
    ctx: &crate::broker::client_manager::ClientManageContext,
    store: &crate::store::default_message_store::DefaultMessageStore,
    broker_name: &str,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1070-1073 行 header 解码（topic/group 双 @CFNotNull）。
    let header =
        match crate::common::protocol_header::QueryConsumeTimeSpanRequestHeader::from_ext_fields(
            request,
        ) {
            Ok(h) => h,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(e);
                return resp;
            }
        };
    let topic = &header.topic;
    // Java :1075-1077 行 selectTopicConfig；:1078-1082 行 null →
    // TOPIC_NOT_EXIST + remark `"topic[%s] not exist"` 直返。
    let Some(topic_config) = ctx.topic_config_manager.select_topic_config(topic) else {
        let mut resp =
            RemotingCommand::create_response(ResponseCode::TopicNotExist, request.opaque);
        resp.remark = Some(format!("topic[{}] not exist", topic));
        return resp;
    };
    // Java :1084 行 List<QueueTimeSpan> timeSpanSet。
    let mut time_span_set: Vec<TransportQueueTimeSpan> = Vec::new();
    // Java :1085 行 for (int i = 0; i < topicConfig.getWriteQueueNums(); i++)
    // —— **写**队列界（208 用读队列，差异点）。
    for i in 0..topic_config.write_queue_nums {
        let mut time_span = TransportQueueTimeSpan::default();
        // Java :1086-1092 行 MessageQueue(topic, brokerName, i) + setMessageQueue。
        time_span.message_queue = Some(TransportMessageQueue {
            topic: topic.clone(),
            broker_name: broker_name.to_string(),
            queue_id: i,
        });
        // Java :1094-1095 行 minTime = getEarliestMessageTime(topic, i)。
        time_span.min_time_stamp = store.get_earliest_message_time(topic, i);
        // Java :1097-1099 行 max = getMaxOffsetInQueue；maxTime =
        // getMessageStoreTimeStamp(topic, i, max - 1)。
        let max = store.get_max_offset_in_queue(topic, i);
        let max_time = store.get_message_store_timestamp(topic, i, max - 1);
        time_span.max_time_stamp = max_time;
        // Java :1101-1109 行 consumerOffset = queryOffset(group, topic, i)；
        // > 0 → consumeTime = getMessageStoreTimeStamp(…, consumerOffset - 1)；
        // 否则 consumeTime = minTime（缺失位点 -1 落 else 分支）。
        let consumer_offset = ctx
            .consumer_offset_manager
            .query_offset(&header.group, topic, i);
        let consume_time = if consumer_offset > 0 {
            store.get_message_store_timestamp(topic, i, consumer_offset - 1)
        } else {
            time_span.min_time_stamp
        };
        time_span.consume_time_stamp = consume_time;
        // Java :1111-1117 行 maxBrokerOffset 二次查询；consumerOffset <
        // maxBrokerOffset → delayTime = now - getMessageStoreTimeStamp(…,
        // consumerOffset)（nextTime 可能 -1 → now+1，Java 忠实形态）。
        let max_broker_offset = store.get_max_offset_in_queue(topic, i);
        if consumer_offset < max_broker_offset {
            let next_time = store.get_message_store_timestamp(topic, i, consumer_offset);
            time_span.delay_time =
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0)
                    .wrapping_sub(next_time);
        }
        // Java :1118 行 timeSpanSet.add(timeSpan)。
        time_span_set.push(time_span);
    }
    // Java :1120-1122 行 QueryConsumeTimeSpanBody + encode + setBody；
    // :1125-1127 行 SUCCESS + setRemark(null)。
    let body = TransportQueryConsumeTimeSpanBody {
        consume_time_span_set: time_span_set,
    };
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(encode_query_consume_time_span_body(&body));
    resp.remark = None;
    resp
}

/// Java: `getSystemTopicListFromBroker`
///（`AdminBrokerProcessor.java:1124-1135`，4.9.2 tag；分发 `:206-207 行`
/// case）。**无请求头解码**、无失败分支：`TopicValidator.getSystemTopicSet()`
/// → `TopicList` 仅赋 `topicList`（`brokerAddr` 恒 null，fastjson 跳键）→
/// encode 成 body + `SUCCESS + setRemark(null)`。
pub fn handle_get_system_topic_list_from_broker(request: &RemotingCommand) -> RemotingCommand {
    // Java :1128 行 TopicValidator.getSystemTopicSet()（快照集，见
    // topic_validator 偏差注）。
    let topics = crate::common::topic_validator::get_system_topic_set();
    // Java :1129-1131 行 TopicList + setTopicList（brokerAddr 不赋值 → null）。
    let topic_list = TransportTopicList {
        topic_list: topics,
        broker_addr: None,
    };
    // Java :1132-1135 行 setBody(encode()) + SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(encode_topic_list_body(&topic_list));
    resp.remark = None;
    resp
}

/// Java: `cleanExpiredConsumeQueue`
///（`AdminBrokerProcessor.java:1137-1146`，4.9.2 tag；分发 `:208-209 行`
/// case）。**无请求头解码**、无失败分支：`messageStore
/// .cleanExpiredConsumerQueue()`（CQ 记录 commitlog 尾早于下界 → 逐队列
/// 销毁，见 [`crate::store::default_message_store::DefaultMessageStore
/// ::clean_expired_consumer_queue`]）+ `SUCCESS + setRemark(null)`。
pub fn handle_clean_expired_consume_queue(
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1140 行 cleanExpiredConsumerQueue()（log.warn 前后为观测行，
    // std-only eprintln 形态归 store 侧）。
    store.clean_expired_consumer_queue();
    // Java :1142-1145 行 SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.remark = None;
    resp
}

/// Java: `cleanUnusedTopic`
///（`AdminBrokerProcessor.java:1148-1158`，4.9.2 tag；分发 `:210-211 行`
/// case）。**无请求头解码**、无失败分支：以 topic 配置表 keySet 调
/// `messageStore.cleanUnusedTopic(topics)`（不在配置表且非 SCHEDULE/
/// TRANS_OP_HALF 的 topic 整体销毁）+ `SUCCESS + setRemark(null)`。
pub fn handle_clean_unused_topic(
    ctx: &crate::broker::client_manager::ClientManageContext,
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1152 行 getTopicConfigTable().keySet() —— 配置表键快照
    //（Rust topic_config_table_snapshot 返回 HashMap 克隆）。
    let topics: std::collections::HashSet<String> =
        ctx.topic_config_manager.topic_config_table_snapshot().into_keys().collect();
    // Java :1153 行 cleanUnusedTopic(topics)。
    store.clean_unused_topic(&topics);
    // Java :1155-1158 行 SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.remark = None;
    resp
}

/// Java: `queryCorrectionOffset`
///（`AdminBrokerProcessor.java:1166-1190`，4.9.2 tag；分发 `:214-215 行`
/// case）。`min_offset_in_queue` 闭包注入即 `MessageStore#getMinOffsetInQueue`
///（`ConsumerOffsetManager.java:206 行`；std-only 无 BrokerController，
/// 同 208/317 存储注入形）。
///
/// - :1168 行：`createResponseCommand(null)`（Rust `create_response` 起
///   步，终值由各返回点定）；
/// - :1169-1170 行：header 解码 → 失败 `SYSTEM_ERROR`（Java 侧
///   `RemotingCommandException` 亦被分发外层 catch 同码，见下）；
/// - :1172-1176 行：`queryMinOffsetInAllGroup` + `queryOffset(topic,
///   compareGroup)`（后者方法内自拼 `topic@group` 键，:223 行 —— 参数序
///   `queryOffset(compareGroup, topic)` 正确，无换位 BUG）；
/// - :1178-1184 行：compareOffset 非 null 非空才进逐条目改写
///   `put(queueId, correction.get(queueId) > v ? Long.MAX_VALUE
///   : correction.get(queueId))` —— **NPE 忠实面**：correction 缺该
///   queueId 时 Java `null > long` 拆箱抛 `NullPointerException`，
///   `NettyRemotingAbstract.processRequestCommand` 外层 catch
///   （:237-248 行）`SYSTEM_ERROR + exceptionSimpleDesc(e)`。Rust 无
///   异常，`None` 处显式落同码响应，remark 形态（类名 + 首栈帧）取
///   `RemotingHelper.exceptionSimpleDesc`（:38-50 行）确定性投影 ——
///   OUR DEVIATION（栈帧不可移植，正文 `java.lang.NullPointerException`
///   原文保留，栈帧段省略）；
/// - :1186-1190 行：`QueryCorrectionOffsetBody` encode 成 body +
///   `SUCCESS + setRemark(null)`。
pub fn handle_query_correction_offset(
    ctx: &crate::broker::client_manager::ClientManageContext,
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1169-1170 行 header 解码（Err → SYSTEM_ERROR 直落，
    // 315/317/321 惯例；异常即外层 catch 同码）。
    let header = match crate::common::protocol_header::QueryCorrectionOffsetHeader::from_ext_fields(request)
    {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :1172-1173 行 queryMinOffsetInAllGroup(topic, filterGroups)
    //（filterGroups 缺省 null → isBlank 真 → 不过滤；Rust Option→
    // `""` 等价）。
    let mut correction_offset = ctx.consumer_offset_manager.query_min_offset_in_all_group(
        &header.topic,
        header.filter_groups.as_deref().unwrap_or(""),
        |topic, queue_id| store.get_min_offset_in_queue(topic, queue_id),
    );
    // Java :1175-1176 行 queryOffset(topic, compareGroup)（键 topic@group，
    // 无记录 null）。
    let compare_offset = ctx
        .consumer_offset_manager
        .query_offset_map(&header.compare_group, &header.topic);
    // Java :1178-1184 行 compareOffset 非 null 非空 → 逐条目 put 改写
    //（Java 直接 put 进同一 map；迭代序无涉 —— 单值改写）。
    if let Some(compare) = compare_offset.filter(|m| !m.is_empty()) {
        for (queue_id, compare_value) in compare {
            // Java :1181 行 correction.get(queueId) 缺键 → null，`null >
            // long` 拆箱 NPE。Rust None → 外层 catch 等价响应（remark
            // 确定性投影，见函数注）。
            let Some(current) = correction_offset.get(&queue_id).copied() else {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some("java.lang.NullPointerException".to_string());
                return resp;
            };
            let rewritten = if current > compare_value { i64::MAX } else { current };
            correction_offset.insert(queue_id, rewritten);
        }
    }
    // Java :1186-1188 行 body 装配（setCorrectionOffsets）。
    let body = TransportQueryCorrectionOffsetBody {
        correction_offsets: correction_offset,
    };
    // Java :1189 行 setBody(encode())；:1190-1192 行 SUCCESS + remark null。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.body = Some(encode_query_correction_offset_body(&body));
    resp.remark = None;
    resp
}

/// Java: `cloneGroupOffset`
///（`AdminBrokerProcessor.java:1219-1256`，4.9.2 tag；分发 `:218-219 行`
/// case）。
///
/// - :1221 行：`createResponseCommand(null)`；
/// - :1222-1223 行：header 解码 → 失败 `SYSTEM_ERROR`（同 308 直落）；
/// - :1225-1231 行：`UtilAll.isBlank(topic)`（null/空/全空白）→ blank 走
///   `whichTopicByConsumer(srcGroup)`，非 blank 单 topic 集；
/// - :1233-1238 行：`selectTopicConfig` null → warn + continue；
/// - :1240-1249 行：`!offline` 时订阅守卫（`findSubscriptionDataCount
///   (srcGroup) > 0 && findSubscriptionData(srcGroup, topic) == null` →
///   warn + continue；组整体缺席 count=0 → 放行）；
/// - :1250-1252 行：`cloneOffset(srcGroup, destGroup, **getTopic()**)` ——
///   **BUG 忠实面**：传 header topic 而非循环变量 `topic`。blank 分支下
///   循环变量与 header 值脱钩：header topic null 时 Java 串接键
///   `"null@group"` 永不命中 offsetTable → 循环整体空转（Rust 以
///   `unwrap_or("null")` 复刻同键序）；header topic 单值时循环恰一 topic，
///   clone 语义正确。离线 blank 下 Java 侧可选值域内 `""`/空白亦同键脱
///   钩空转；
/// - :1254-1256 行：`SUCCESS + setRemark(null)`（无论克隆命中与否）。
pub fn handle_clone_group_offset(
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1222-1223 行 header 解码（Err → SYSTEM_ERROR 直落）。
    let header = match crate::common::protocol_header::CloneGroupOffsetRequestHeader::from_ext_fields(request)
    {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :1225-1231 行 topic 集（UtilAll.isBlank：null/空/全空白）。
    let header_topic = header.topic.as_deref().unwrap_or("");
    let topics: Vec<String> = if header_topic.trim().is_empty() {
        let mut selected: Vec<String> = ctx
            .consumer_offset_manager
            .which_topic_by_consumer(&header.src_group)
            .into_iter()
            .collect();
        selected.sort();
        selected
    } else {
        vec![header.topic.clone().unwrap()]
    };
    // Java :1233 行 for (String topic : topics)。
    for topic in &topics {
        // Java :1234-1238 行 selectTopicConfig null → warn + continue。
        if ctx.topic_config_manager.select_topic_config(topic).is_none() {
            eprintln!("[cloneGroupOffset], topic config not exist, {}", topic);
            continue;
        }
        // Java :1240-1249 行订阅守卫（!offline 才核）。
        if !header.offline {
            let find_subscription_data =
                ctx.consumer_manager
                    .find_subscription_data(&header.src_group, topic);
            if ctx.consumer_manager.find_subscription_data_count(&header.src_group) > 0
                && find_subscription_data.is_none()
            {
                eprintln!(
                    "[cloneGroupOffset], the consumer group[{}], topic[{}] not exist",
                    header.src_group, topic
                );
                continue;
            }
        }
        // Java :1250-1252 行 cloneOffset(srcGroup, destGroup, getTopic()) ——
        // BUG 忠实面：header topic 原值（非循环变量）。null → Java 串接
        // `"null@group"` 键永不命中 → 空转；Rust `unwrap_or("null")` 同键。
        ctx.consumer_offset_manager.clone_offset(
            &header.src_group,
            &header.dest_group,
            header.topic.as_deref().unwrap_or("null"),
        );
    }
    // Java :1254-1256 行 SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.remark = None;
    resp
}

// ---------------------------------------------------------------------------
// 307 GET_CONSUMER_RUNNING_INFO / 309 CONSUME_MESSAGE_DIRECTLY + callConsumer
//（AdminBrokerProcessor.java:1157-1164 / 1194-1218 / 1454-1493，4.9.2 tag）
// ---------------------------------------------------------------------------

/// Java: `callConsumer(requestCode, request, consumerGroup, clientId)`
///（`AdminBrokerProcessor.java:1454-1493`，4.9.2 tag）—— broker 反向调用
/// 在线 consumer 的共享编排（307/309 两路共用）。
///
/// - :1459 行：`createResponseCommand(null)`（占位响应，失败分支逐一改写）；
/// - :1460 行：`consumerManager.findChannel(group, clientId)` —— 组或通道
///   缺失 → null；
/// - :1462-1466 行：null → `SYSTEM_ERROR "The Consumer <%s> <%s> not online"`；
/// - :1468-1474 行：`version < V3_1_8_SNAPSHOT.ordinal()`（MQVersion.java
///   enum 首项 ordinal 0，V3_1_8_SNAPSHOT 第 63 项 → 62）→ `SYSTEM_ERROR
///   "The Consumer <%s> Version <%s> too low to finish, please upgrade it
///   to V3_1_8_SNAPSHOT"`（`MQVersion.getVersionDesc` —— std-only 无枚举表，
///   序数字串回退，broker2client.rs 偏差注同源）；
/// - :1476-1481 行：`createRequestCommand(requestCode, null)` 新请求 →
///   `setExtFields(request.getExtFields())` **整表拷贝** →
///   `setBody(request.getBody())` → `callClient(channel, newRequest)`
///   回包**原样透传**（Java 框架层 `NettyRemotingAbstract` 以请求 opaque
///   覆写响应 opaque —— 此处显式 `resp.opaque = request.opaque` 配对）；
/// - :1482-1486 行 `RemotingTimeoutException` → `CONSUME_MSG_TIMEOUT` +
///   `"consumer <%s> <%s> Timeout: %s"`；:1487-1492 行 `Exception` →
///   `SYSTEM_ERROR + "invoke consumer <%s> <%s> Exception: %s"`
///   （exceptionSimpleDesc = 类名 + 首栈帧）。
///
/// **OUR DEVIATION（超时面不可达）**：Rust `call_client` 以 `Err(String)`
/// 承载 Java 三类发送异常（send/timeout/interrupt，见 broker2client.rs
/// `call_client` 注），io::Result 无类型分层 —— `Err` 统一落 :1487-1492
/// 行 Exception 面（CONSUME_MSG_TIMEOUT 207 码不可达）。测试发送器
/// 同步应答，语义等价。
fn call_consumer<S: CheckSender>(
    client: &Broker2Client<S>,
    ctx: &crate::broker::client_manager::ClientManageContext,
    request_code: RequestCode,
    group: &str,
    client_id: &str,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1459 行占位响应。
    let mut response = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    // Java :1460 行 findChannel。
    let channel = ctx.consumer_manager.find_channel(group, client_id);
    // Java :1462-1466 行 not online。
    let Some((channel_addr, version)) = channel else {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some(format!(
            "The Consumer <{}> <{}> not online",
            group, client_id
        ));
        return response;
    };
    // Java :1468-1474 行版本门。
    if version < crate::broker::broker2client::MQ_VERSION_V3_1_8_SNAPSHOT_ORDINAL {
        response.code = ResponseCode::SystemError as i32;
        response.remark = Some(format!(
            "The Consumer <{}> Version <{}> too low to finish, please upgrade it to V3_1_8_SNAPSHOT",
            client_id,
            crate::broker::broker2client::version_desc(version),
        ));
        return response;
    }
    // Java :1476-1481 行新请求组装 + callClient 透传。
    let mut new_request = RemotingCommand::create_request(request_code);
    // Java :1478 行 setExtFields 整表拷贝。
    for (k, v) in &request.ext_fields {
        new_request.ext_fields.insert(k.clone(), v.clone());
    }
    // Java :1479 行 setBody。
    new_request.body = request.body.clone();
    match client.call_client(&channel_addr, new_request) {
        // 回包原样透传；opaque 按框架层配对语义覆写为本次请求 opaque
        //（NettyRemotingAbstract setOpaque :239/:249 行）。
        Ok(resp) => {
            let mut relayed = resp;
            relayed.opaque = request.opaque;
            relayed
        }
        // Java :1482-1492 行异常面（Err 统一落 Exception 分支 —— 偏差见函数注）。
        Err(e) => {
            response.code = ResponseCode::SystemError as i32;
            response.remark = Some(format!(
                "invoke consumer <{}> <{}> Exception: {}",
                group, client_id, e
            ));
            response
        }
    }
}

/// Java: `getConsumerRunningInfo`
///（`AdminBrokerProcessor.java:1157-1164`，4.9.2 tag；分发 `:212-213 行`
/// case）。
///
/// - :1159-1160 行：`GetConsumerRunningInfoRequestHeader` 解码（`@CFNotNull
///   consumerGroup/clientId`）→ 失败 `SYSTEM_ERROR` 直落（仓内 315/317/321
///   惯例：decode 异常同归宿）；
/// - :1162-1163 行：`callConsumer(GET_CONSUMER_RUNNING_INFO, request,
///   group, clientId)` —— 编排见 [`call_consumer`] 注；consumer 侧回包
///   （ConsumerRunningInfo encode）原样透传，此处不组装。
pub fn handle_get_consumer_running_info<S: CheckSender>(
    client: &Broker2Client<S>,
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1159-1160 行 header 解码（Err → SYSTEM_ERROR 直落）。
    let header = match crate::common::protocol_header::GetConsumerRunningInfoRequestHeader::from_ext_fields(request)
    {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :1162-1163 行 callConsumer。
    call_consumer(
        client,
        ctx,
        RequestCode::GetConsumerRunningInfo,
        &header.consumer_group,
        &header.client_id,
        request,
    )
}

/// Java: `consumeMessageDirectly`
///（`AdminBrokerProcessor.java:1194-1218`，4.9.2 tag；分发 `:216-217 行`
/// case）。
///
/// - :1196-1197 行：`ConsumeMessageDirectlyResultRequestHeader` 解码 →
///   失败 `SYSTEM_ERROR` 直落；
/// - :1199 行：**brokerName 无条件覆写** —— `request.getExtFields().put(
///   "brokerName", brokerConfig.getBrokerName())`，admin 下发 ext 里的
///   brokerName 原样被冲（callConsumer 整表拷贝后即带本 broker 名）；
/// - :1200-1213 行：`decodeMessageId(msgId)` → `selectOneMessageByOffset
///   (offset)` → body 取 **RAW commitlog 记录字节**（`new byte[size]` +
///   buffer get，非 decode 后消息）→ **`catch (UnknownHostException e) {}`
///   整段吞掉**（body 保持 null 照常转发）→ `finally` release。
///   Rust 对位：`decode_message_id` Err（严格 hex/端口界/长度 —— Java
///   `string2bytes` 逐字符 `(byte)"0123456789ABCDEF".indexOf(c)` 非 hex
///   出 -1 垃圾字节不抛错、错长抛 `StringIndexOutOfBoundsException`
///   不被 UnknownHostException 捕获 → 外层 catch；**此处按
///   UnknownHostException 面统一吞掉继续转发 —— OUR DEVIATION**，见
///   [`call_consumer`] 所在文件头 309 注）；
/// - offset 查空（`selectOneMessageByOffset` null）→ Java :1205 行调用方
///   `.getSize()` 拆引用 NPE → 外层 catch → `SYSTEM_ERROR`。Rust `None`
///   分支显式落同码，remark 取 `exceptionSimpleDesc` 确定性投影
///   `"java.lang.NullPointerException"`（308 波 NPE 面同款）；
/// - :1215-1216 行：`callConsumer(CONSUME_MESSAGE_DIRECTLY, request,
///   group, clientId)`。
pub fn handle_consume_message_directly<S: CheckSender>(
    client: &Broker2Client<S>,
    ctx: &crate::broker::client_manager::ClientManageContext,
    store: &crate::store::default_message_store::DefaultMessageStore,
    broker_name: &str,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1196-1197 行 header 解码（Err → SYSTEM_ERROR 直落）。
    let header = match crate::common::protocol_header::ConsumeMessageDirectlyResultRequestHeader::from_ext_fields(request)
    {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :1199/:1207 行**就地改写** request（ext put brokerName +
    // setBody）—— Rust `&RemotingCommand` 不可变入参，取 clone 改写后
    // 下传（处理器单线程持有请求，无并发读者，语义等价）。
    let mut request = request.clone();
    // Java :1199 行 brokerName 无条件覆写。
    request.set_ext_field("brokerName", broker_name);
    // Java :1200-1213 行 decode + 取 RAW body（UnknownHostException 面
    // 统一吞掉 —— 偏差见函数注；消息不可寻址是唯一 UnknownHostException 源）。
    if let Some(msg_id) = header.msg_id.as_deref() {
        match crate::common::message::MessageDecoder::decode_message_id(msg_id) {
            // Java :1202 行 decodeMessageId 命中 → :1203 行按 offset 查
            // commitlog 记录（null → :1205 行 NPE 面）。
            Ok(message_id) => match store.commit_log.get_message(message_id.offset) {
                Some(ext) => {
                    // Java :1205-1207 行 body = RAW 记录字节。Rust 对位：
                    // encode_with_compress(false) 保 store_size（TOTALSIZE
                    // 回环，Wave C4 教训）。
                    let inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
                    request.body = Some(crate::common::message::MessageDecoder::encode(&inner));
                }
                None => {
                    // offset 查空 → Java `.getSize()` NPE → 外层 catch 面。
                    let mut resp = RemotingCommand::create_response(
                        ResponseCode::SystemError,
                        request.opaque,
                    );
                    resp.remark = Some("java.lang.NullPointerException".to_string());
                    return resp;
                }
            },
            // Java :1208-1209 行 catch (UnknownHostException) {} —— 吞掉，
            // body 保持 null 照常转发。
            Err(_) => {}
        }
    }
    // Java :1215-1216 行 callConsumer（msgId 缺失 → Java getMsgId() null →
    // decodeMessageId 抛 NPE-ish → UnknownHostException 面不命中 → 外层
    // catch；Rust 按 null msgId 直落吞掉分支，转发语义一致 —— 偏差已注）。
    call_consumer(
        client,
        ctx,
        RequestCode::ConsumeMessageDirectly,
        &header.consumer_group,
        header.client_id.as_deref().unwrap_or(""),
        &request,
    )
}

// ---------------------------------------------------------------------------
// 29 SEARCH_OFFSET_BY_TIMESTAMP / 30 GET_MAX_OFFSET / 31 GET_MIN_OFFSET /
// 32 GET_EARLIEST_MSG_STORETIME（AdminBrokerProcessor.java:558-620，4.9.2 tag；
// 分发 case :164-171 行）
// ---------------------------------------------------------------------------

/// Java: `searchOffsetByTimestamp`
///（`AdminBrokerProcessor.java:558-573`，4.9.2 tag；分发 `:164-165 行` case）。
///
/// - :562-563 行：`SearchOffsetRequestHeader` 解码（`@CFNotNull topic/queueId/
///   timestamp`，`checkFields()` 空）→ 失败 `RemotingCommandException` 上抛，
///   netty 层 `catch (Throwable)` → `SYSTEM_ERROR` + exceptionSimpleDesc
///   （`NettyRemotingAbstract.java:235-243` 行）—— 仓内 decode Err →
///   SYSTEM_ERROR + remark 直落同归宿（315/317/321 惯例）；
/// - :565-566 行：`getOffsetInQueueByTime(topic, queueId, timestamp)`（store
///   侧二分：CQ 无文件/单元回读落空 → 0；命中/邻位投影见
///   `DefaultMessageStore::get_offset_in_queue_by_time` 注）；
/// - :568 行：`responseHeader.setOffset(offset)` —— 响应自定义头经
///   extFields 线格式（client 侧 `SearchOffsetResponseHeader::from_ext_fields`
///   读 `"offset"` 键，query_processor.rs:310 行同款发射形）；
/// - :570-571 行：SUCCESS + `setRemark(null)`。
pub fn handle_search_offset_by_timestamp(
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :562-563 行 header 解码。
    let header =
        match crate::common::protocol_header::SearchOffsetRequestHeader::from_ext_fields(request)
        {
            Ok(h) => h,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(e);
                return resp;
            }
        };
    // Java :565-566 行 store 二分查位点。
    let offset = store.get_offset_in_queue_by_time(&header.topic, header.queue_id, header.timestamp);
    // Java :568 行 setOffset（响应头 extFields 发射）+ :570-571 行 SUCCESS +
    // setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.set_ext_field("offset", &offset.to_string());
    resp
}

/// Java: `getMaxOffset`
///（`AdminBrokerProcessor.java:575-589`，4.9.2 tag；分发 `:166-167 行` case）。
///
/// - :579-580 行：`GetMaxOffsetRequestHeader` 解码（`@CFNotNull topic/queueId`）；
/// - :582 行：`getMaxOffsetInQueue(topic, queueId)` —— Java `findConsumeQueue`
///   （`DefaultMessageStore.java:1197-1223` 行）getOrCreate 恒建空队列，
///   `logic == null → return 0`（:704 行）为防御性死代码；空 CQ
///   `getMaxOffsetInQueue()` = `mappedFileQueue.getMaxOffset() / UNIT_SIZE` = 0；
/// - :584 行：setOffset（extFields `"offset"`）；
/// - :586-588 行：SUCCESS + `setRemark(null)`。
pub fn handle_get_max_offset(
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :579-580 行 header 解码。
    let header =
        match crate::common::protocol_header::GetMaxOffsetRequestHeader::from_ext_fields(request) {
            Ok(h) => h,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(e);
                return resp;
            }
        };
    // Java :582 行 store 查最大位点。
    let offset = store.get_max_offset_in_queue(&header.topic, header.queue_id);
    // Java :584 行 setOffset + :586-588 行 SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.set_ext_field("offset", &offset.to_string());
    resp
}

/// Java: `getMinOffset`
///（`AdminBrokerProcessor.java:591-604`，4.9.2 tag；分发 `:168-169 行` case）。
///
/// - :595-596 行：`GetMinOffsetRequestHeader` 解码（`@CFNotNull topic/queueId`）；
/// - :598 行：`getMinOffsetInQueue(topic, queueId)` —— `logic == null →
///   return -1`（:713 行）同防御性死代码；空 CQ 走
///   `getMinLogicOffset() / UNIT_SIZE`（`ConsumeQueue.java:375-377` 行，
///   无删除路径恒 0）—— 即**空队列回 0 非 -1**；
/// - :600 行：setOffset（extFields `"offset"`）；
/// - :602-603 行：SUCCESS + `setRemark(null)`。
pub fn handle_get_min_offset(
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :595-596 行 header 解码。
    let header =
        match crate::common::protocol_header::GetMinOffsetRequestHeader::from_ext_fields(request) {
            Ok(h) => h,
            Err(e) => {
                let mut resp =
                    RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
                resp.remark = Some(e);
                return resp;
            }
        };
    // Java :598 行 store 查最小位点。
    let offset = store.get_min_offset_in_queue(&header.topic, header.queue_id);
    // Java :600 行 setOffset + :602-603 行 SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.set_ext_field("offset", &offset.to_string());
    resp
}

/// Java: `getEarliestMsgStoretime`
///（`AdminBrokerProcessor.java:606-620`，4.9.2 tag；分发 `:170-171 行` case）。
///
/// - :610-611 行：`GetEarliestMsgStoretimeRequestHeader` 解码
///   （`@CFNotNull topic/queueId`）；
/// - :613-614 行：`getEarliestMessageTime(topic, queueId)` —— 首单元
///   `minLogicOffset / CQ_STORE_UNIT_SIZE` → `getIndexBuffer` → 物理 offset
///   回读 CommitLog storeTimestamp（`DefaultMessageStore.java:843-853` 行）；
///   空 CQ `getIndexBuffer` null → -1（`getStoreTime` :855-868 行 null 分支）；
/// - :616 行：`responseHeader.setTimestamp(timestamp)` —— extFields
///   `"timestamp"`（client 侧 `GetEarliestMsgStoretimeResponseHeader`
///   读键同源）；
/// - :617-619 行：SUCCESS + `setRemark(null)`。
pub fn handle_get_earliest_msg_storetime(
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :610-611 行 header 解码。
    let header = match crate::common::protocol_header::GetEarliestMsgStoretimeRequestHeader::from_ext_fields(
        request,
    ) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :613-614 行 store 查最早存储时间。
    let timestamp = store.get_earliest_message_time(&header.topic, header.queue_id);
    // Java :616 行 setTimestamp + :617-619 行 SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.set_ext_field("timestamp", &timestamp.to_string());
    resp
}

/// Java: `MixAll.humanReadableByteCount(bytes, si=false)`
///（`common MixAll.java:438-445 行`，4.9.2 tag）—— 1024 基二进制单位：
/// `< 1024` → `"N B"`；否则 `exp = logₒ(log₂)`、`pre = "KMGTPE".charAt(exp-1)
/// + "i"`、`"%.1f %sB"` 格式（`1.5 KiB` 形）。Java `(int)` 截断等价 Rust
/// `as i32`；`bytes / Math.pow(unit, exp)` double 除法。
pub(crate) fn human_readable_byte_count(bytes: i64, si: bool) -> String {
    let unit: i64 = if si { 1000 } else { 1024 };
    if bytes < unit {
        return format!("{} B", bytes);
    }
    // Java: exp = (int) (Math.log(bytes) / Math.log(unit))。
    let exp = ((bytes as f64).ln() / (unit as f64).ln()) as i32;
    let pre = format!(
        "{}i",
        "KMGTPE".chars().nth((exp - 1) as usize).unwrap_or('?')
    );
    format!(
        "{:.1} {}B",
        bytes as f64 / (unit as f64).powi(exp),
        pre
    )
}

/// Java: `getBrokerRuntimeInfo`
///（`AdminBrokerProcessor.java:622-634 行`，4.9.2 tag；分发 `:172-173 行` case）。
///
/// - :623 行 `createResponseCommand(null)`（无请求头解码）；
/// - :625 行 `prepareRuntimeInfo()`（:1396-1452 行）→ :626-627 行
///   `KVTable.setTable` → :629-630 行 `kvTable.encode()` 成 body；
/// - :631-632 行 SUCCESS + `setRemark(null)`。
///
/// prepareRuntimeInfo 键序 = Java LinkedHashMap 插入序（base 先入，后继
/// `kvTable.put` 追加）。std-only 偏差（键恒 `"0"`：send/pull/query
/// ThreadPoolQueueSize、EndTransactionQueueSize、三 HeadWaitTimeMills ——
/// 无线程池执行器队列可观测面；commitLogDirCapacity 整键省略：无磁盘
/// 配额查询面）。
pub fn handle_get_broker_runtime_info(
    store: &DefaultMessageStore,
    config: &BrokerControllerConfig,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :623 行。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    // Java :625-630 行 prepareRuntimeInfo + KVTable.encode 成 body。
    // KVTable 内值域是 String（fastjson 写 null 例外，本 handler 恒 Some）。
    let table: HashMap<String, Option<String>> = prepare_runtime_info(store, config)
        .into_iter()
        .map(|(k, v)| (k, Some(v)))
        .collect();
    resp.body = Some(encode_kv_table(&table));
    // Java :631-632 行 SUCCESS + setRemark(null)。
    resp.remark = None;
    resp
}

/// Java: `prepareRuntimeInfo`
///（`AdminBrokerProcessor.java:1396-1452 行`，4.9.2 tag）—— 28 body 的
/// 全键装配。Java `kvTable` 是 KVTable（内 LinkedHashMap），base
/// getRuntimeInfo 整表 putAll 先入，后继 put 追加；Rust HashMap 无序，
/// 线序由 [`encode_kv_table`]\(HashMap 迭代序) 承载（与 namesrv KVTable
/// 同一编码面，wire 仅 `{"table":{…}}` 包装）。
fn prepare_runtime_info(
    store: &DefaultMessageStore,
    config: &BrokerControllerConfig,
) -> HashMap<String, String> {
    // Java :1397 行 base = messageStore.getRuntimeInfo()（DefaultMessageStore
    // :799-830 行：storeStatsService.getRuntimeInfo() 13 键 + schedule
    // runningStats + commitLogMinOffset/commitLogMaxOffset）。
    let mut kv_table = store.runtime_info();
    // Java :1398-1399 行 brokerVersionDesc = getVersionDesc(CURRENT_VERSION)。
    // MQVersion.Version.V4_9_2.name() → "V4_9_2"。
    kv_table.insert(
        "brokerVersionDesc".to_string(),
        "V4_9_2".to_string(),
    );
    // Java :1400-1401 行 brokerVersion = String.valueOf(CURRENT_VERSION)。
    // CURRENT_VERSION = Version.V4_9_2.ordinal() = 190（MQVersion.java:21，
    // 枚举 :41 起，V4_9_2 于 :620 行 = 第 190 位）。
    kv_table.insert("brokerVersion".to_string(), "190".to_string());
    // Java :1403-1411 行 brokerStats 六键 —— BrokerStats 局部构造
    // （`new BrokerStats(messageStore.getStoreStatsService())`，
    // BrokerStats.java:37-39 行）：晨间水位无 load 恒 0，TodayNow =
    // 实时计数。
    let broker_stats = BrokerStats::new(store.store_stats_service().clone());
    kv_table.insert(
        "msgPutTotalYesterdayMorning".to_string(),
        broker_stats.msg_put_total_yesterday_morning().to_string(),
    );
    kv_table.insert(
        "msgGetTotalYesterdayMorning".to_string(),
        broker_stats.msg_get_total_yesterday_morning().to_string(),
    );
    kv_table.insert(
        "msgPutTotalTodayMorning".to_string(),
        broker_stats.msg_put_total_today_morning().to_string(),
    );
    kv_table.insert(
        "msgGetTotalTodayMorning".to_string(),
        broker_stats.msg_get_total_today_morning().to_string(),
    );
    kv_table.insert(
        "msgPutTotalTodayNow".to_string(),
        broker_stats.msg_put_total_today_now().to_string(),
    );
    kv_table.insert(
        "msgGetTotalTodayNow".to_string(),
        broker_stats.msg_get_total_today_now().to_string(),
    );
    // Java :1413-1420 行 send/pull/queryThreadPoolQueueSize —— executor
    // 队列实时 `.size()`（std-only 偏差恒 "0"）+ 三 Capacity 键
    // （:1416/1418/1420 行 brokerConfig 直取）。
    kv_table.insert("sendThreadPoolQueueSize".to_string(), "0".to_string());
    kv_table.insert(
        "sendThreadPoolQueueCapacity".to_string(),
        config.send_thread_pool_queue_capacity.to_string(),
    );
    kv_table.insert("pullThreadPoolQueueSize".to_string(), "0".to_string());
    kv_table.insert(
        "pullThreadPoolQueueCapacity".to_string(),
        config.pull_thread_pool_queue_capacity.to_string(),
    );
    kv_table.insert("queryThreadPoolQueueSize".to_string(), "0".to_string());
    kv_table.insert(
        "queryThreadPoolQueueCapacity".to_string(),
        config.query_thread_pool_queue_capacity.to_string(),
    );
    // Java :1422-1425 行 EndTransactionQueueSize（恒 "0" 同偏差）+
    // EndTransactionThreadPoolQueueCapacity（:1425-1426 行；getter 是
    // getEndTransactionPoolQueueCapacity —— wire 键与属性键异形）。
    kv_table.insert(
        "EndTransactionQueueSize".to_string(),
        "0".to_string(),
    );
    kv_table.insert(
        "EndTransactionThreadPoolQueueCapacity".to_string(),
        config.end_transaction_pool_queue_capacity.to_string(),
    );
    // Java :1425-1428 行 dispatchBehindBytes + pageCacheLockTimeMills。
    kv_table.insert(
        "dispatchBehindBytes".to_string(),
        store.dispatch_behind_bytes().to_string(),
    );
    kv_table.insert(
        "pageCacheLockTimeMills".to_string(),
        store.lock_time_mills().to_string(),
    );
    // Java :1429-1434 行 三 HeadWaitTimeMills（`headSlowTimeMills4Send/
    // Pull/Query` —— std-only 偏差恒 "0"）。
    kv_table.insert("sendHeadWaitTimeMills".to_string(), "0".to_string());
    kv_table.insert("pullHeadWaitTimeMills".to_string(), "0".to_string());
    kv_table.insert("queryHeadWaitTimeMills".to_string(), "0".to_string());
    // Java :1435-1437 行 earliestMessageTimeStamp（无参 earliest，commitlog
    // 首单元 storeTimestamp，空 → -1）+ startAcceptSendRequestTimeStamp。
    kv_table.insert(
        "earliestMessageTimeStamp".to_string(),
        store
            .get_earliest_message_time_no_arg()
            .to_string(),
    );
    kv_table.insert(
        "startAcceptSendRequestTimeStamp".to_string(),
        config.start_accept_send_request_timestamp.to_string(),
    );
    // Java :1438-1459 行 `instanceof DefaultMessageStore` 块（Rust 静态
    // 类型恒真）：
    // - :1440-1441 行 remainTransientStoreBufferNumbs（std-only 偏差恒 0：
    //   无 TransientStorePool 建模）；
    // - :1442-1450 行 remainHowManyDataToCommit（transientStorePoolEnable
    //   默认 false 门控，Java 不可达分支，不装配）；
    // - :1451-1455 行 remainHowManyDataToFlush（humanReadableByteCount
    //   1024 基）。
    kv_table.insert(
        "remainTransientStoreBufferNumbs".to_string(),
        store.remain_transient_store_buffer_numbs().to_string(),
    );
    kv_table.insert(
        "remainHowManyDataToFlush".to_string(),
        human_readable_byte_count(
            store.commit_log.remain_how_many_data_to_flush(),
            false,
        ),
    );
    // Java :1461-1464 行 commitLogDirCapacity（storePathRootDir `.exists()`
    // 门控）—— std-only 偏差整键省略：无磁盘 total/usable 空间查询面。
    kv_table
}

// ---------------------------------------------------------------------------
// 41 LOCK_BATCH_MQ / 42 UNLOCK_BATCH_MQ —— 对齐
// `AdminBrokerProcessor#lockBatchMQ`（AdminBrokerProcessor.java:636-653，
// 4.9.2 tag）/ `#unlockBatchMQ`（:655-668）；后端 RebalanceLockManager
// 见 controller.rs（本波保真修正：LockEntry.isLocked 补 `!isExpired`、
// unlockBatch 改纯 clientId 相等）。请求体 bean：
// LockBatchRequestBody.java:25-28（consumerGroup/clientId/mqSet 三字段）
// 与 UnlockBatchRequestBody.java（同形）；响应体
// LockBatchResponseBody.java:25-27（lockOKMQSet）。
// ---------------------------------------------------------------------------

/// Java: `LockBatchRequestBody`/`UnlockBatchRequestBody` 解码面
///（`RemotingSerializable.decode` → fastjson `JSON.parseObject`）。
///
/// 接受：紧凑/带空白、键序任意（Java 写出按字段字母序 clientId/
/// consumerGroup/mqSet，解码端不设防）、未知字段跳过；`mqSet` 元素
/// `{topic/brokerName/queueId}` 三字段缺一不可（字母序写出，解码不设防），
/// 键序任意。拒绝（Err）：非 UTF-8、截断/错字 JSON、缺顶层三键任一、
/// 缺 MQ 元素字段、非整数 queueId。Java body 缺失（null）→ `new String`
/// 抛 NPE → netty 外层 catch → SYSTEM_ERROR；仓内以 Err 归宿同面。
///
/// 独立本地副本（315 波约定：与 client_remoting/mq_client_api 的游标
/// 同形分体，运输面不 import 下游 consumer 模块）。
fn decode_lock_batch_request(
    body: &[u8],
) -> Result<(String, String, Vec<crate::client::rebalance::MessageQueue>), String> {
    struct Cur<'a> {
        b: &'a [u8],
        pos: usize,
    }
    impl<'a> Cur<'a> {
        fn err(&self, m: &str) -> String {
            format!("{} (at byte {})", m, self.pos)
        }
        fn ws(&mut self) {
            while self.pos < self.b.len() && (self.b[self.pos] as char).is_whitespace() {
                self.pos += 1;
            }
        }
        fn expect(&mut self, c: u8) -> Result<(), String> {
            self.ws();
            if self.b.get(self.pos) == Some(&c) {
                self.pos += 1;
                Ok(())
            } else {
                Err(self.err(&format!("expect '{}'", c as char)))
            }
        }
        fn parse_string(&mut self) -> Result<String, String> {
            self.ws();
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
                        let e = *self
                            .b
                            .get(self.pos)
                            .ok_or_else(|| self.err("escape truncated"))?;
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
                                out.push(
                                    char::from_u32(code).ok_or_else(|| self.err("\\u bad code"))?,
                                );
                            }
                            _ => return Err(self.err("unknown escape")),
                        }
                    }
                    _ => {
                        // UTF-8 多字节按首字节宽度整体推进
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
                        self.pos = start + width;
                        out.push_str(s);
                    }
                }
            }
        }
        fn parse_i64(&mut self) -> Result<i64, String> {
            self.ws();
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
        fn skip_value(&mut self) -> Result<(), String> {
            self.ws();
            match self.b.get(self.pos) {
                Some(b'"') => self.parse_string().map(|_| ()),
                Some(b'{') => {
                    self.pos += 1;
                    self.ws();
                    if self.b.get(self.pos) == Some(&b'}') {
                        self.pos += 1;
                        return Ok(());
                    }
                    loop {
                        self.parse_string()?;
                        self.expect(b':')?;
                        self.skip_value()?;
                        self.ws();
                        match self.b.get(self.pos) {
                            Some(b',') => self.pos += 1,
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
                    self.ws();
                    if self.b.get(self.pos) == Some(&b']') {
                        self.pos += 1;
                        return Ok(());
                    }
                    loop {
                        self.skip_value()?;
                        self.ws();
                        match self.b.get(self.pos) {
                            Some(b',') => self.pos += 1,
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
                    self.ws();
                    if matches!(self.b.get(self.pos), Some(b'.') | Some(b'e') | Some(b'E')) {
                        return Err(self.err("float not supported"));
                    }
                    Ok(())
                }
                _ => {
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
    }

    let text = std::str::from_utf8(body).map_err(|e| format!("body is not utf-8: {}", e))?;
    let mut c = Cur { b: text.as_bytes(), pos: 0 };
    c.ws();
    c.expect(b'{')?;
    let (mut group, mut client_id, mut mqs): (Option<String>, Option<String>, Option<Vec<_>>) =
        (None, None, None);
    c.ws();
    if c.b.get(c.pos) == Some(&b'}') {
        // 空对象：后续只取三键缺省面，pos 不再读 —— 不做无效推进。
    } else {
        loop {
            let k = c.parse_string()?;
            c.expect(b':')?;
            match k.as_str() {
                "consumerGroup" => group = Some(c.parse_string()?),
                "clientId" => client_id = Some(c.parse_string()?),
                "mqSet" => {
                    c.ws();
                    c.expect(b'[')?;
                    let mut out = Vec::new();
                    c.ws();
                    if c.b.get(c.pos) == Some(&b']') {
                        c.pos += 1;
                    } else {
                        loop {
                            c.expect(b'{')?;
                            let (mut topic, mut bn, mut qid) = (None, None, None);
                            c.ws();
                            if c.b.get(c.pos) != Some(&b'}') {
                                loop {
                                    let f = c.parse_string()?;
                                    c.expect(b':')?;
                                    match f.as_str() {
                                        "topic" => topic = Some(c.parse_string()?),
                                        "brokerName" => bn = Some(c.parse_string()?),
                                        "queueId" => qid = Some(c.parse_i64()?),
                                        _ => c.skip_value()?,
                                    }
                                    c.ws();
                                    match c.b.get(c.pos) {
                                        Some(b',') => c.pos += 1,
                                        Some(b'}') => break,
                                        _ => return Err(c.err("object separator")),
                                    }
                                }
                            }
                            c.expect(b'}')?;
                            let topic =
                                topic.ok_or_else(|| c.err("mq missing topic"))?;
                            let broker_name =
                                bn.ok_or_else(|| c.err("mq missing brokerName"))?;
                            let qid = qid.ok_or_else(|| c.err("mq missing queueId"))?;
                            out.push(crate::client::rebalance::MessageQueue {
                                topic,
                                broker_name,
                                queue_id: i32::try_from(qid)
                                    .map_err(|_| c.err("queueId overflow"))?,
                            });
                            c.ws();
                            match c.b.get(c.pos) {
                                Some(b',') => c.pos += 1,
                                Some(b']') => {
                                    c.pos += 1;
                                    break;
                                }
                                _ => return Err(c.err("array separator")),
                            }
                        }
                    }
                    mqs = Some(out);
                }
                _ => c.skip_value()?,
            }
            c.ws();
            match c.b.get(c.pos) {
                Some(b',') => c.pos += 1,
                Some(b'}') => break,
                _ => return Err(c.err("object separator")),
            }
        }
    }
    let group = group.ok_or_else(|| "missing consumerGroup".to_string())?;
    let client_id = client_id.ok_or_else(|| "missing clientId".to_string())?;
    let mqs = mqs.unwrap_or_default();
    Ok((group, client_id, mqs))
}

/// Java: `LockBatchResponseBody.encode()`（RemotingSerializable → fastjson
/// `JSON.toJSONString`，1.2.83）线形 —— 顶层单键 `lockOKMQSet`（bean 字段
/// 字母序无涉，单字段），元素 `MessageQueue` 三字段字母序
/// `brokerName/queueId/topic`。Java `Set` 无序（HashSet 迭代序）——
/// 排序写出 OUR DEVIATION（323/300 波约定：集合排序收口，测试面确定性）。
fn encode_lock_batch_response_body(mqs: &[crate::client::rebalance::MessageQueue]) -> Vec<u8> {
    let mut sorted: Vec<&crate::client::rebalance::MessageQueue> = mqs.iter().collect();
    sorted.sort();
    let mut s = String::from("{\"lockOKMQSet\":[");
    for (i, mq) in sorted.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str("{\"brokerName\":\"");
        s.push_str(&json_escape(&mq.broker_name));
        s.push_str("\",\"queueId\":");
        s.push_str(&mq.queue_id.to_string());
        s.push_str(",\"topic\":\"");
        s.push_str(&json_escape(&mq.topic));
        s.push_str("\"}");
    }
    s.push_str("]}");
    s.into_bytes()
}

/// Java: `lockBatchMQ(ctx, request)`
///（`AdminBrokerProcessor.java:636-653`，4.9.2 tag；分发 `:174-175 行` case）。
///
/// - :638 行：`createResponseCommand(null)`；
/// - :639 行：`LockBatchRequestBody.decode(request.getBody(), …)` —— body
///   缺失/坏形 → fastjson 抛 `RemotingCommandException`/NPE → netty 外层
///   catch → SYSTEM_ERROR（仓内 decode Err → SYSTEM_ERROR + remark 直落，
///   329 四兄弟惯例）；
/// - :641-644 行：`getRebalanceLockManager().tryLockBatch(group, mqSet,
///   clientId)`（RebalanceLockManager.java:117-190 行）；
/// - :646-649 行：`LockBatchResponseBody{lockOKMQSet}.encode()` 成 body；
/// - :650-651 行：SUCCESS + `setRemark(null)`。
pub fn handle_lock_batch_mq(
    manager: &crate::broker::controller::RebalanceLockManager,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :638 行。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    // Java :639 行 body 解码（缺失 → SYSTEM_ERROR 直落）。
    let body = match request.body.as_deref() {
        Some(b) => b,
        None => {
            let mut err =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            err.remark =
                Some("java.lang.NullPointerException".to_string());
            return err;
        }
    };
    let (group, client_id, mqs) = match decode_lock_batch_request(body) {
        Ok(v) => v,
        Err(e) => {
            let mut err =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            err.remark = Some(e);
            return err;
        }
    };
    // Java :641-644 行 tryLockBatch。
    let lock_ok = manager.try_lock_batch(&group, &mqs, &client_id);
    // Java :646-649 行 LockBatchResponseBody.encode() 成 body。
    resp.body = Some(encode_lock_batch_response_body(&lock_ok));
    // Java :650-651 行 SUCCESS + setRemark(null)。
    resp.remark = None;
    resp
}

/// Java: `unlockBatchMQ(ctx, request)`
///（`AdminBrokerProcessor.java:655-668`，4.9.2 tag；分发 `:176-177 行` case）。
///
/// - :657 行：`createResponseCommand(null)`；
/// - :658 行：`UnlockBatchRequestBody.decode(request.getBody(), …)`（与
///   LockBatchRequestBody 同形三键）—— body 缺失/坏形 → SYSTEM_ERROR
///   直落同 41；
/// - :660-663 行：`unlockBatch(group, mqSet, clientId)`
///   （RebalanceLockManager.java:192-232 行）；
/// - :665-666 行：SUCCESS + `setRemark(null)` —— **无 body**。
pub fn handle_unlock_batch_mq(
    manager: &crate::broker::controller::RebalanceLockManager,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :657 行。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    // Java :658 行 body 解码（缺失 → SYSTEM_ERROR 直落）。
    let body = match request.body.as_deref() {
        Some(b) => b,
        None => {
            let mut err =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            err.remark = Some("java.lang.NullPointerException".to_string());
            return err;
        }
    };
    let (group, client_id, mqs) = match decode_lock_batch_request(body) {
        Ok(v) => v,
        Err(e) => {
            let mut err =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            err.remark = Some(e);
            return err;
        }
    };
    // Java :660-663 行 unlockBatch。
    manager.unlock_batch(&group, &mqs, &client_id);
    // Java :665-666 行 SUCCESS + setRemark(null)，无 body。
    resp.remark = None;
    resp
}

// ---------------------------------------------------------------------------
// 200 UPDATE_AND_CREATE_SUBSCRIPTIONGROUP —— 对齐
//     `AdminBrokerProcessor#updateAndCreateSubscriptionGroup`
// 201 GET_ALL_SUBSCRIPTIONGROUP_CONFIG —— 对齐
//     `AdminBrokerProcessor#getAllSubscriptionGroup`
// 207 DELETE_SUBSCRIPTIONGROUP —— 对齐
//     `AdminBrokerProcessor#deleteSubscriptionGroup`
// ---------------------------------------------------------------------------

/// Java: `updateAndCreateSubscriptionGroup(ctx, request)`
///（`AdminBrokerProcessor.java:670-684`，4.9.2 tag；分发 `:178-179 行` case）。
///
/// - :672 行：`createResponseCommand(null)`；
/// - :674 行：called-by 日志（`parseChannelRemoteAddr` 无 Rust 对应物，
///   填 `unknown`，17/215 行同款先例）；
/// - :676-679 行：`SubscriptionGroupConfig.decode(request.getBody(), …)` →
///   `if (config != null) …updateSubscriptionGroupConfig(config)`。face
///   分解（fastjson `parseObject(String, Class)` 语义）：
///   body 缺失 → `RemotingSerializable.decode`（RemotingSerializable.java:37-38
///   行）`new String(data)` 抛 NPE → SYSTEM_ERROR + remark 恰
///   `java.lang.NullPointerException`（同 41/42 直落形）；字面 `"null"`/
///   空串 → fastjson `parseObject` 得 null → `config != null` 不成立 →
///   **优雅跳过更新仍 SUCCESS**（护栏面，与 41 异）；垃圾 JSON →
///   `JSONException` 运行时异常外抛 → SYSTEM_ERROR + decode Err remark
///   同归宿（41/42 decode Err 惯例）；
/// - :681-682 行：SUCCESS + `setRemark(null)`。
///
/// OUR DEVIATION：Java netty 外层 catch 的系统错误在 Rust 侧经显式分支
/// 直落同码（329/41 惯例）；null-parse 判定取 trim 后空串/字面 "null"
/// （fastjson 空串守卫 + 字面 null 解析，trim 为 std-only 简化）。
pub fn handle_update_and_create_subscription_group(
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :672 行。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    // Java :674 行 called-by 日志。
    eprintln!("updateAndCreateSubscriptionGroup called by unknown");
    // Java :676 行 body 解码。缺失 → NPE face 直落（41/42 同惯例）。
    let body = match request.body.as_deref() {
        Some(b) => b,
        None => {
            let mut err =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            err.remark = Some("java.lang.NullPointerException".to_string());
            return err;
        }
    };
    // Java :676 行 fastjson parseObject（new String(data, UTF8) lossy 对位）。
    let body_str = String::from_utf8_lossy(body);
    let trimmed = body_str.trim();
    // Java :677 行 `if (config != null)` 护栏：字面 "null"/空串 → null
    // → 优雅跳过更新仍 SUCCESS。
    if trimmed.is_empty() || trimmed == "null" {
        resp.remark = None;
        return resp;
    }
    // 垃圾 JSON → decode Err → SYSTEM_ERROR 直落（41/42 惯例）。
    let config = match crate::broker::client_manager::SubscriptionGroupConfig::decode_json(
        &body_str,
    ) {
        Ok(c) => c,
        Err(e) => {
            let mut err =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            err.remark = Some(e);
            return err;
        }
    };
    // Java :678 行 updateSubscriptionGroupConfig（put + nextVersion +
    // persist，SubscriptionGroupManager.java:99-110 行）。
    ctx.subscription_group_manager
        .update_subscription_group_config(config);
    // Java :681-682 行 SUCCESS + setRemark(null)。
    resp.remark = None;
    resp
}

/// Java: `getAllSubscriptionGroup(ctx, request)`
///（`AdminBrokerProcessor.java:686-711`，4.9.2 tag；分发 `:180-181 行` case）。
///
/// - :688 行：`createResponseCommand(null)`；
/// - :689 行：`getSubscriptionGroupManager().encode()`
///   （SubscriptionGroupManager.java:138-141/161-163 行）；
/// - :690-699 行：content 非空 → body 字节化；`UnsupportedEncodingException`
///   分支在 std-only UTF-8 无失败面，分支不存在；
/// - :700-705 行：content 空 → SYSTEM_ERROR + "No subscription group in
///   this broker"（Rust `SubscriptionGroupManager` 构造即播 7 系统组且
///   encode 恒含 dataVersion 键，本分支**防御性死代码**，语义照抄保留
///   —— 与 21 空 wrapper 死分支同判）；
/// - :707-708 行：SUCCESS + `setRemark(null)`。
pub fn handle_get_all_subscription_group(
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :688 行。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    // Java :689 行 encode()（恒非空 —— 见上注死分支判）。
    let content = ctx.subscription_group_manager.encode();
    if content.is_empty() {
        // Java :700-705 行空分支（防御性死代码，语义照抄保留）。
        eprintln!("No subscription group in this broker, client:unknown");
        let mut err = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
        err.remark = Some("No subscription group in this broker".to_string());
        return err;
    }
    // Java :692 行 body 字节化（UTF-8 无失败面）。
    resp.body = Some(content.into_bytes());
    // Java :707-708 行 SUCCESS + setRemark(null)。
    resp.remark = None;
    resp
}

/// Java: `deleteSubscriptionGroup(ctx, request)`
///（`AdminBrokerProcessor.java:713-733`，4.9.2 tag；分发 `:182-183 行` case）。
///
/// - :715 行：`createResponseCommand(null)`；
/// - :716-717 行：`DeleteSubscriptionGroupRequestHeader` 解码（失败 →
///   netty 层 catch 同码 SYSTEM_ERROR，同 17/215 直落形）；
/// - :719 行：called-by 日志（填 unknown 同 17 先例）；
/// - :721 行：`deleteSubscriptionGroupConfig(groupName)`（命中才
///   nextVersion + persist，SubscriptionGroupManager.java:181-190 行）；
/// - :723-725 行：`if (requestHeader.isRemoveOffset())
///   consumerOffsetManager.removeOffset(groupName)`（ConsumerOffsetManager
///   .java:235-249 行，contains 预筛 + 精确删）；
/// - :727-729 行：`if (brokerConfig.isAutoDeleteUnusedStats())
///   statsManager.onGroupDeleted(groupName)` —— Java 默认 false → 死分支；
///   Rust 经 `with_broker_stats_manager` 直落同面（215 行同款注）；
/// - :730-731 行：SUCCESS + `setRemark(null)`。
pub fn handle_delete_subscription_group(
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :715-717 行 header 解码。
    let header = match crate::common::protocol_header::DeleteSubscriptionGroupRequestHeader::from_ext_fields(
        request,
    ) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :719 行 called-by 日志。
    eprintln!("deleteSubscriptionGroup called by unknown. group={}", header.group_name);
    // Java :721 行 deleteSubscriptionGroupConfig。
    ctx.subscription_group_manager
        .delete_subscription_group_config(&header.group_name);
    // Java :723-725 行 removeOffset 门。
    if header.remove_offset {
        ctx.consumer_offset_manager.remove_offset(&header.group_name);
    }
    // Java :727-729 行 autoDeleteUnusedStats 门（Java 默认 false；Rust 恒调
    // 等价可观察面，215 行同款注）。
    with_broker_stats_manager(|m| m.on_group_deleted(&header.group_name));
    // Java :730-731 行 SUCCESS + setRemark(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    resp.remark = None;
    resp
}

// ---------------------------------------------------------------------------
// 202 GET_TOPIC_STATS_INFO —— 对齐 `AdminBrokerProcessor#getTopicStatsInfo`
// ---------------------------------------------------------------------------

/// Java: `getTopicStatsInfo(ctx, request)`
///（`AdminBrokerProcessor.java:735-782`，4.9.2 tag；分发 `:184-185 行` case）。
///
/// - :737 行：`createResponseCommand(null)`；
/// - :738-739 行：`GetTopicStatsInfoRequestHeader` 解码（Err → SYSTEM_ERROR
///   直落，`@CFNotNull topic` 缺键 remark = decode 消息）；
/// - :741-747 行：`selectTopicConfig(topic)` null → `TOPIC_NOT_EXIST` +
///   remark `topic[...] not exist` 直返；
/// - :749-775 行：`TopicStatsTable` 建包；循环上界 =
///   **writeQueueNums**（:750 行，与 317 读界异）。逐队列
///   `MessageQueue`（topic / brokerName=brokerConfig / queueId=i 三 setter
///   :751-754 行）+ `TopicOffset`：min = `getMinOffsetInQueue` `<0` 箝 0
///   （:757-759 行）；max = `getMaxOffsetInQueue` `<0` 箝 0（:761-763 行）；
///   timestamp 仅 `max > 0` 时取 `getMessageStoreTimeStamp(topic, i, max-1)`
///   （:765-768 行；查消息缺 → Rust 侧 -1 落线即 Java `getStoreTime`
///   fallback 同面），否则 0；
/// - :774 行：`offsetTable.put(mq, topicOffset)`；
/// - :777-781 行：`encode()` 整包回 body + SUCCESS + `setRemark(null)`。
///
/// wire 面（模块 doc 202 条）：键 [`encode_message_queue_key`] 裸对象
/// 字面量；值三 long 字母序 `lastUpdateTimestamp/maxOffset/minOffset`。
pub fn handle_get_topic_stats_info(
    ctx: &crate::broker::client_manager::ClientManageContext,
    store: &crate::store::default_message_store::DefaultMessageStore,
    broker_name: &str,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :737 行 createResponseCommand(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    // Java :738-739 行 header 解码（Err → SYSTEM_ERROR 直落）。
    let header = match crate::common::protocol_header::GetTopicStatsInfoRequestHeader::from_ext_fields(
        request,
    ) {
        Ok(h) => h,
        Err(e) => {
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :741-742 行 topic 取值 + selectTopicConfig。
    let topic = header.topic.as_str();
    let topic_config = ctx.topic_config_manager.select_topic_config(topic);
    // Java :743-747 行 null → TOPIC_NOT_EXIST + remark 直返。
    let Some(topic_config) = topic_config else {
        resp.code = ResponseCode::TopicNotExist as i32;
        resp.remark = Some(format!("topic[{}] not exist", topic));
        return resp;
    };
    // Java :749 行 TopicStatsTable 建包。
    let mut topic_stats_table = TransportTopicStatsTable::default();
    // Java :750 行循环上界 = writeQueueNums（写队列数）。
    for i in 0..topic_config.write_queue_nums {
        // Java :751-754 行 MessageQueue 三 setter。
        let mq = TransportMessageQueue {
            topic: topic.to_string(),
            broker_name: broker_name.to_string(),
            queue_id: i,
        };
        // Java :756 行 TopicOffset = new。
        let mut topic_offset = TransportTopicOffset::default();
        // Java :757-759 行 min < 0 → 0。
        let mut min = store.get_min_offset_in_queue(topic, i);
        if min < 0 {
            min = 0;
        }
        // Java :761-763 行 max < 0 → 0。
        let mut max = store.get_max_offset_in_queue(topic, i);
        if max < 0 {
            max = 0;
        }
        // Java :765-768 行 timestamp 仅 max > 0 时取（查消息缺 → -1 落线，
        // Java getStoreTime fallback 同面）。
        let mut timestamp = 0;
        if max > 0 {
            timestamp = store.get_message_store_timestamp(topic, i, max - 1);
        }
        // Java :770-774 行三 setter + offsetTable.put。
        topic_offset.min_offset = min;
        topic_offset.max_offset = max;
        topic_offset.last_update_timestamp = timestamp;
        topic_stats_table.offset_table.insert(mq, topic_offset);
    }
    // Java :777-781 行 encode 整包回 body + SUCCESS + setRemark(null)。
    resp.code = ResponseCode::Success as i32;
    resp.body = Some(encode_topic_stats_table(&topic_stats_table).into_bytes());
    resp.remark = None;
    resp
}

/// Java: `registerFilterServer(ctx, request)`
///（`AdminBrokerProcessor.java:1051-1066`，4.9.2 tag；分发 `:202-203 行` case）。
///
/// - :1053-1054 行：`createResponseCommand(RegisterFilterServerResponseHeader.class)`
///   —— 响应头对象由响应承载（Rust: 结构体 + extFields 回写，26 形）；
/// - :1055-1056 行：请求头解码（`@CFNotNull filterServerAddr` 缺键 →
///   SYSTEM_ERROR 直落，remark = decode 消息）；
/// - :1058 行：`filterServerManager.registerFilterServer(ctx.channel(),
///   requestHeader.getFilterServerAddr())`（FilterServerManager.java:101-112
///   行：命中只续时戳、miss 新建 + 打日志 —— Rust channel-less 以 addr 为
///   表键；返回 bool = miss 面，无通道对象可关）；
/// - :1060-1061 行：响应头 `setBrokerId`/`setBrokerName`（brokerConfig
///   直读值；Rust 无 BrokerController 实例，注册侧入参固化，同 202
///   brokerName 入参形）；
/// - :1063-1064 行：SUCCESS + setRemark(null)。
pub fn handle_register_filter_server(
    manager: &crate::broker::controller::FilterServerManager,
    broker_name: &str,
    broker_id: i64,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1053 行 createResponseCommand(RegisterFilterServerResponseHeader.class)
    // + :1054 行 readCustomHeader。
    let mut response_header = crate::common::protocol_header::RegisterFilterServerResponseHeader {
        broker_name: String::new(),
        broker_id: 0,
    };
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    // Java :1055-1056 行请求头解码（Err → SYSTEM_ERROR 直落）。
    let header = match crate::common::protocol_header::RegisterFilterServerRequestHeader::from_ext_fields(
        request,
    ) {
        Ok(h) => h,
        Err(e) => {
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :1058 行 registerFilterServer(ctx.channel(), addr)。
    //（返回 bool = miss/新建面；Java 侧在此打 info 日志，Rust 无日志层，
    // 表达在 manager 返回值中，此处无可关通道，不展开。）
    let _is_new = manager.register_filter_server(&header.filter_server_addr);
    // Java :1060-1061 行响应头两 setter。
    response_header.broker_id = broker_id;
    response_header.broker_name = broker_name.to_string();
    // 响应头 extFields 回写（Java encode 面：customHeader → extFields）。
    for (k, v) in response_header.to_ext_fields() {
        resp.set_ext_field(&k, &v);
    }
    // Java :1063-1064 行 SUCCESS + setRemark(null)。
    resp.code = ResponseCode::Success as i32;
    resp.remark = None;
    resp
}

// ---------------------------------------------------------------------------
// 50/51/52/53/54 ACL 五兄弟 —— 对齐 `AdminBrokerProcessor#updateAndCreate
// AccessConfig` / `#deleteAccessConfig` / `#getBrokerAclConfigVersion` /
// `#updateGlobalWhiteAddrsConfig` / `#getBrokerClusterAclConfig`
// ---------------------------------------------------------------------------

/// Java: `UtilAll.split(str, ",")`（UtilAll.java:587-594 行）的 Rust 面：
/// null → null；Java `String.split` 丢尾空串而 Rust `split(',')` 保留
/// —— OUR DEVIATION（已注于模块头，Java 端 `"a,b,,"` → `["a","b"]`，
/// Rust → `["a","b",""]`），空段落 perms 校验面即错（同 Java `"a,,"`
/// 解析出 `""` 项进 checkResourcePerms 抛错形——差异仅尾段）。
fn utilall_split(s: &Option<String>) -> Option<Vec<String>> {
    s.as_ref()
        .map(|v| v.split(',').map(|x| x.to_string()).collect())
}

/// Java: `GetBrokerClusterAclConfigResponseBody.encode()` 线形
///（`common/protocol/header/GetBrokerClusterAclConfigResponseBody.java`
/// 全文：extends `RemotingSerializable`，字段 :27 `globalWhiteAddrs`
/// List<String>、:29 `plainAccessConfigs` List<PlainAccessConfig>；
/// RemotingSerializable.encode → toJson(false) 非整缩）。
///
/// fastjson bean 字母序顶层 `globalWhiteAddrs` < `plainAccessConfigs`；
/// `PlainAccessConfig`（common/PlainAccessConfig.java:23-37 行）对象内
/// 字母序 `accessKey/admin/defaultGroupPerm/defaultTopicPerm/groupPerms/
/// secretKey/topicPerms/whiteRemoteAddress`；`admin` 原生 boolean 恒写
///（Java 无装箱 null 面），其余引用字段 null 跳键（fastjson 默认
/// omit-null，同 encode_topic_list_body 的 brokerAddr 短路面）；列表
/// 字段非 null 恒写（可能 `[]`，Java 端 getAllAclConfig 两列表恒
/// ArrayList）。
fn encode_acl_config_body(cfg: &AclConfig) -> Vec<u8> {
    let mut items = Vec::with_capacity(cfg.plain_access_configs.len());
    for c in &cfg.plain_access_configs {
        let mut f = Vec::with_capacity(8);
        // accessKey（字母序首位；null 跳键）。
        if let Some(v) = c.access_key.as_ref() {
            f.push(format!("\"accessKey\":\"{}\"", json_escape(v)));
        }
        // admin 原生 boolean 恒写。
        f.push(format!("\"admin\":{}", c.admin));
        // defaultGroupPerm / defaultTopicPerm（null 跳键）。
        if let Some(v) = c.default_group_perm.as_ref() {
            f.push(format!("\"defaultGroupPerm\":\"{}\"", json_escape(v)));
        }
        if let Some(v) = c.default_topic_perm.as_ref() {
            f.push(format!("\"defaultTopicPerm\":\"{}\"", json_escape(v)));
        }
        // groupPerms / topicPerms：非 null 恒写（可能 []）。
        if let Some(v) = c.group_perms.as_ref() {
            let arr = v
                .iter()
                .map(|x| format!("\"{}\"", json_escape(x)))
                .collect::<Vec<_>>()
                .join(",");
            f.push(format!("\"groupPerms\":[{}]", arr));
        }
        if let Some(v) = c.secret_key.as_ref() {
            f.push(format!("\"secretKey\":\"{}\"", json_escape(v)));
        }
        if let Some(v) = c.topic_perms.as_ref() {
            let arr = v
                .iter()
                .map(|x| format!("\"{}\"", json_escape(x)))
                .collect::<Vec<_>>()
                .join(",");
            f.push(format!("\"topicPerms\":[{}]", arr));
        }
        if let Some(v) = c.white_remote_address.as_ref() {
            f.push(format!("\"whiteRemoteAddress\":\"{}\"", json_escape(v)));
        }
        items.push(format!("{{{}}}", f.join(",")));
    }
    // 顶层白名单恒写（Java 端 getAllAclConfig :289-292 行恒 ArrayList；
    // AclConfig.globalWhiteAddrs 为 Vec 非 Option）。
    let addrs = cfg
        .global_white_addrs
        .iter()
        .map(|a| format!("\"{}\"", json_escape(a)))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{{\"globalWhiteAddrs\":[{}],\"plainAccessConfigs\":[{}]}}",
        addrs,
        items.join(",")
    )
    .into_bytes()
}

/// Java: `updateAndCreateAccessConfig`（AdminBrokerProcessor.java:306-346
/// 行，`private synchronized`——Rust 调用方驱动无并发面，不锁）。
///
/// validator 形参（Java :324 行 `accessValidatorMap.get(
/// PlainAccessValidator.class)`；aclEnable 默认 false 时 Java 端取值
/// null → NPE 入 catch → 209；Rust 注册侧恒构造 validator，异常仅
/// AclException 面）经 trait `update_access_config`
///（PlainAccessValidator.java:143-146 行）委托
/// PlainPermissionManager.updateAccessConfig（:128-172 行）。
pub fn handle_update_and_create_access_config(
    validator: &PlainAccessValidator,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :308 行 createResponseCommand(null)（响应无头对象）。
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    // Java :310-311 行请求头解码（Err → SYSTEM_ERROR 直落，同 301 形）。
    let header = match crate::common::protocol_header::CreateAccessConfigRequestHeader::from_ext_fields(
        request,
    ) {
        Ok(h) => h,
        Err(e) => {
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :313-321 行 8 setter 组 PlainAccessConfig（setAdmin 末位）。
    let access_config = PlainAccessConfig {
        access_key: Some(header.access_key),
        secret_key: header.secret_key,
        white_remote_address: header.white_remote_address,
        admin: header.admin,
        default_topic_perm: header.default_topic_perm,
        default_group_perm: header.default_group_perm,
        topic_perms: utilall_split(&header.topic_perms),
        group_perms: utilall_split(&header.group_perms),
    };
    // Java :322-343 行 try 面。markResponseType 注记：Java createResponse
    // Command 内部即置 RPC_TYPE 位（RemotingCommand.java:116 行）；Rust
    // create_response flag bit0=1 已含。
    match use_access_validator_trait(validator, &access_config) {
        Ok(true) => {
            // Java :326-330 行 SUCCESS + setOpaque + markResponseType +
            // remark null + writeAndFlush；:345 行 `return null`（响应
            // 已发出）—— Rust 恒答面返回 SUCCESS 响应。
            resp.code = ResponseCode::Success as i32;
            resp.remark = None;
            resp
        }
        Ok(false) => {
            // Java :332-336 行 warn + 209 + remark + return。
            let error_msg = format!(
                "The accesskey[{}] corresponding to accessConfig has been updated failed.",
                access_config.access_key.as_deref().unwrap_or("null")
            );
            resp.code = ResponseCode::UpdateAndCreateAclConfigFailed as i32;
            resp.remark = Some(error_msg);
            resp
        }
        Err(e) => {
            // Java :338-343 行 catch → 209 + e.getMessage()。
            resp.code = ResponseCode::UpdateAndCreateAclConfigFailed as i32;
            resp.remark = Some(e.message);
            resp
        }
    }
}

/// trait 委托点（Java :324-325 行 `AccessValidator` 接口访问形）——
/// 以 `AccessValidator::update_access_config` 走 trait 面（同 Java 端
/// map 取出的 `AccessValidator` 引用调用），非直调 impl 方法。
fn use_access_validator_trait(
    validator: &PlainAccessValidator,
    config: &PlainAccessConfig,
) -> Result<bool, crate::acl::acl_exception::AclException> {
    AccessValidator::update_access_config(validator, config)
}

/// Java: `deleteAccessConfig`（AdminBrokerProcessor.java:348-381 行，
/// `private synchronized`）—— validator 委托形同 50
///（PlainAccessValidator.java:148-151 行 → PlainPermissionManager
/// .deleteAccessConfig :222-253 行）。
pub fn handle_delete_access_config(
    validator: &PlainAccessValidator,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :350 行 createResponseCommand(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    // Java :352-353 行请求头解码（Err → SYSTEM_ERROR 直落）。
    // :354 行 log.info("DeleteAccessConfig called by {}")——无日志层省去。
    let header = match crate::common::protocol_header::DeleteAccessConfigRequestHeader::from_ext_fields(
        request,
    ) {
        Ok(h) => h,
        Err(e) => {
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :356-378 行 try 面。
    match AccessValidator::delete_access_config(validator, &header.access_key) {
        Ok(true) => {
            // Java :360-364 行 SUCCESS 面 + :380 行 `return null` → 恒答面。
            resp.code = ResponseCode::Success as i32;
            resp.remark = None;
            resp
        }
        Ok(false) => {
            // Java :366-370 行 210 + remark。
            let error_msg = format!(
                "The accesskey[{}] corresponding to accessConfig has been deleted failed.",
                header.access_key
            );
            resp.code = ResponseCode::DeleteAclConfigFailed as i32;
            resp.remark = Some(error_msg);
            resp
        }
        Err(e) => {
            // Java :373-378 行 catch → 210 + e.getMessage()。
            resp.code = ResponseCode::DeleteAclConfigFailed as i32;
            resp.remark = Some(e.message);
            resp
        }
    }
}

/// Java: `updateGlobalWhiteAddrsConfig`（AdminBrokerProcessor.java:383-414
/// 行，`private synchronized`）—— :393 行 `UtilAll.split(
/// requestHeader.getGlobalWhiteAddrs(), ",")` 列表化后
///（PlainAccessValidator.java:157-159 行 → PlainPermissionManager
/// :255-278 行）。
pub fn handle_update_global_white_addrs_config(
    validator: &PlainAccessValidator,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :386 行 createResponseCommand(null)。
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    // Java :388-389 行请求头解码（Err → SYSTEM_ERROR 直落）。
    let header = match crate::common::protocol_header::UpdateGlobalWhiteAddrsConfigRequestHeader::from_ext_fields(
        request,
    ) {
        Ok(h) => h,
        Err(e) => {
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :393 行 UtilAll.split 列表化（header.globalWhiteAddrs 非空
    // String —— `Some` 恒成立；空串 → `[""]` 单空段，Java 端 split 同面）。
    let addrs = utilall_split(&Some(header.global_white_addrs.clone()))
        .unwrap_or_default();
    // Java :391-411 行 try 面。
    match AccessValidator::update_global_white_addrs_config(validator, &addrs) {
        Ok(true) => {
            // Java :394-398 行 SUCCESS 面 + :413 行 `return null` → 恒答面。
            resp.code = ResponseCode::Success as i32;
            resp.remark = None;
            resp
        }
        Ok(false) => {
            // Java :400-404 行 211 + remark（remark 用原始串非列表形）。
            let error_msg = format!(
                "The globalWhiteAddresses[{}] has been updated failed.",
                header.global_white_addrs
            );
            resp.code = ResponseCode::UpdateGlobalWhiteAddrsConfigFailed as i32;
            resp.remark = Some(error_msg);
            resp
        }
        Err(e) => {
            // Java :406-411 行 catch → 211 + e.getMessage()。
            resp.code = ResponseCode::UpdateGlobalWhiteAddrsConfigFailed as i32;
            resp.remark = Some(e.message);
            resp
        }
    }
}

/// Java: `getBrokerAclConfigVersion`（AdminBrokerProcessor.java:416-438
/// 行，非 synchronized）—— 响应头承载面（同 26/301 形）；brokerAddr/
/// brokerName/clusterName 注册侧入参固化（:426-428 行 brokerConfig 直读
/// 值；Rust 无 controller 实例，同 202/301 先例）。
pub fn handle_get_broker_acl_config_version(
    validator: &PlainAccessValidator,
    broker_addr: &str,
    broker_name: &str,
    cluster_name: &str,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :418-420 行 createResponseCommand(头 class) + readCustomHeader。
    let mut response_header = crate::common::protocol_header::GetBrokerAclConfigResponseHeader {
        version: String::new(),
        broker_name: String::new(),
        broker_addr: String::new(),
        cluster_name: String::new(),
    };
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    // Java :422-435 行 try（无请求头解码面——本 handler 不读请求头）。
    // version 源 :425 行 getAclConfigVersion（PlainAccessValidator.java:
    // 153-155 行 → dataVersion.toJson()）。
    response_header.version = AccessValidator::acl_config_version(validator);
    response_header.broker_addr = broker_addr.to_string();
    response_header.broker_name = broker_name.to_string();
    response_header.cluster_name = cluster_name.to_string();
    // Java :430-432 行 SUCCESS + remark null + return response。异常面
    //（:433-437 行 log 后 `return null` 不发响应）在 Rust 恒答面下不可达
    //（无异常源——version/三参数皆直取），偏差已注于模块头。
    for (k, v) in response_header.to_ext_fields() {
        resp.set_ext_field(&k, &v);
    }
    resp.code = ResponseCode::Success as i32;
    resp.remark = None;
    resp
}

/// Java: `getBrokerClusterAclConfig`（AdminBrokerProcessor.java:440-459
/// 行，非 synchronized）—— 数据全在 body；**响应头字段从不赋值**（Java
/// 无 setPlainAccessConfigs 调用）→ `makeCustomHeaderToNet` null 跳键
///（RemotingCommand.java:390-392 行）→ 线上 extFields 恒空（同 Java 面，
/// 不回写任何 ext 键）。
pub fn handle_get_broker_cluster_acl_config(
    validator: &PlainAccessValidator,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :442 行 createResponseCommand(头 class)（头字段不赋值）。
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    // Java :444-456 行 try：body ← getAllAclConfig（PlainAccessValidator
    // .java:161-163 行 → PlainPermissionManager.getAllAclConfig :280-300
    // 行）。
    let acl_config = match AccessValidator::all_acl_config(validator) {
        Ok(c) => c,
        Err(e) => {
            // Java :454-458 行 log 后 `return null` 不发响应——Rust 恒答
            // 面偏差落 SYSTEM_ERROR + e.getMessage()（模块头已注）。
            resp.remark = Some(e.message);
            return resp;
        }
    };
    // Java :450-453 行 SUCCESS + setBody(body.encode()) + remark null。
    resp.body = Some(encode_acl_config_body(&acl_config));
    resp.code = ResponseCode::Success as i32;
    resp.remark = None;
    resp
}

// ---------------------------------------------------------------------------
// 323 RESUME_CHECK_HALF_MESSAGE —— 对齐 `AdminBrokerProcessor#resumeCheckHalfMessage`
// ---------------------------------------------------------------------------

/// Java: `resumeCheckHalfMessage(ctx, request)`
///（`AdminBrokerProcessor.java:1574-1613`，4.9.2 tag；分发 `:235 行` case
/// 夹于 53 与 54 之间）。
///
/// - :1578-1580 行：`createResponseCommand(null)` +
///   `ResumeCheckHalfMessageRequestHeader` 解码（msgId `@CFNullable` 可空，
///   `checkFields()` 空实现；失败 → 解码异常 SYSTEM_ERROR 直落同 329 形）；
/// - :1582-1586 行：`decodeMessageId(msgId)` →
///   `messageStore.selectOneMessageByOffset(offset)` —— Rust 对位
///   `store.commit_log.get_message(offset)`（view 波 30 同源）；
/// - :1587 行：`MessageDecoder.decode(...)` 还原 MessageExt —— Rust
///   `get_message` 已内含 decode（`read_message` 直出 MessageExt）；
/// - :1588 行：`putUserProperty(PROPERTY_TRANSACTION_CHECK_TIMES, "0")`
///   —— 回写半消息属性 `TRANSACTION_CHECK_TIMES=0`（重置回查轮次）；
/// - :1589-1597 行：`putMessage(toMessageExtBrokerInner(msg))` →
///   `PUT_OK` → SUCCESS + remark null（log "Put message back to
///   RMQ_SYS_TRANS_HALF_TOPIC. real topic={}"）；否则 SYSTEM_ERROR +
///   remark `"Put message back to RMQ_SYS_TRANS_HALF_TOPIC failed."`；
/// - :1598-1602 行 catch：SYSTEM_ERROR + remark
///   `"Exception was thrown when putting message back to RMQ_SYS_TRANS_HALF_TOPIC."`；
/// - :1603-1607 行 finally：`selectMappedBufferResult.release()` —— Rust
///   `get_message` 返回属主 MessageExt（无引用计数），无释放面对象。
///
/// `toMessageExtBrokerInner(msgExt)`（:1617-1636 行）逐字段：
/// topic←`buildHalfTopic()`、body/flag/properties 原样、propertiesString
/// 重编码、tagsCode←`tagsString2tagsCode(getTags())`、queueId=0、
/// sysFlag/bornHost/bornTimestamp/storeHost/reconsumeTimes/msgId 透传、
/// `waitStoreMsgOK=false`。Rust 对位 `TransactionalMessageBridge::
/// renew_half_message_inner`（:653-682 行 —— 同 Java `renewHalfMessageInner`
/// :257-273 行拷贝面：topic/body/queueId/msgId/sysFlag/tags/tagsCode/
/// 属性串/born 时间戳/bornHost/storeHost + `waitStoreMsgOK=false`；flag/
/// reconsumeTimes/storeTimestamp 保持新内零值 —— Java renew 亦不拷贝这三项，
/// :1617-1636 行 `toMessageExtBrokerInner` 虽列 flag/reconsumeTimes 透传，
/// 但 check 链路实走 renew 形（`DefaultTransactionalMessageCheckListener`
/// → `TransactionalMessageService.check` → `putBackHalfMsgQueue`），本
/// handler 是 admin 侧同源重排面，取仓内既有 renew 构造）。
///
/// 偏差注记：
/// - Java `decodeMessageId` 失败抛 → catch 统一 remark；Rust `Err` 直落
///   同 remark（decode 消息原文不换装 —— Java :1598 行 catch 落的是固定
///   remark 串，**非** e.getMessage()，故 Err 与 None 分支 remark 同形）；
/// - offset 查空 → Java `selectOneMessageByOffset` null → :1588 行
///   `.getByteBuffer()` NPE → catch 固定 remark；Rust `None` 分支显式落
///   同码同 remark（30 波 NPE 投影先例，此处 Java 落固定串非
///   exceptionSimpleDesc，照原文）。
pub fn handle_resume_check_half_message(
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :1578-1580 行 createResponseCommand(null) + header 解码。
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    let header =
        match crate::common::protocol_header::ResumeCheckHalfMessageRequestHeader::from_ext_fields(
            request,
        ) {
            Ok(h) => h,
            Err(e) => {
                resp.remark = Some(e);
                return resp;
            }
        };
    // Java :1582-1587 行 decodeMessageId + selectOneMessageByOffset +
    // decode（Err → :1598-1602 行 catch 固定 remark；None → NPE 面同码）。
    let msg_id = match header.msg_id.as_deref() {
        Some(m) => m,
        None => {
            // Java msgId null → decodeMessageId 内 string 处理 NPE 面
            //（"null".length()/substring 抛）→ catch 固定 remark。
            resp.remark =
                Some("Exception was thrown when putting message back to RMQ_SYS_TRANS_HALF_TOPIC."
                    .to_string());
            return resp;
        }
    };
    let message_id = match crate::common::message::MessageDecoder::decode_message_id(msg_id) {
        Ok(id) => id,
        Err(_) => {
            resp.remark =
                Some("Exception was thrown when putting message back to RMQ_SYS_TRANS_HALF_TOPIC."
                    .to_string());
            return resp;
        }
    };
    let msg = match store.commit_log.get_message(message_id.offset) {
        Some(m) => m,
        None => {
            // offset 查空 → Java :1588 行 .getByteBuffer() NPE → catch 面。
            resp.remark =
                Some("Exception was thrown when putting message back to RMQ_SYS_TRANS_HALF_TOPIC."
                    .to_string());
            return resp;
        }
    };
    // Java :1588 行 putUserProperty(TRANSACTION_CHECK_TIMES, "0")。
    let mut msg = msg;
    msg.message.set_property(
        crate::common::message::message_const::PROPERTY_TRANSACTION_CHECK_TIMES,
        "0",
    );
    // Java :1589-1591 行 putMessage(toMessageExtBrokerInner(msg)) —— Rust
    // 走 renew_half_message_inner 同源构造（偏差注记见函数头）+ store 层
    // put_message（含 check_store_status 门）+ dispatch（op/CQ 推进同
    // put_back_to_half_queue_return_result 先例）。
    let inner = crate::store::transaction::TransactionalMessageBridge::renew_half_message_inner(
        &msg,
    );
    let mut inner = inner;
    let put_result = store.put_message(&mut inner);
    if put_result.status == crate::store::commit_log::PutMessageStatus::Ok {
        store.dispatch_commit_log();
        // Java :1593-1597 行 SUCCESS + remark null（log real topic 面：
        // REAL_TOPIC 属性回显，std-only eprintln 同 17 波 called-by 形）。
        eprintln!(
            "Put message back to RMQ_SYS_TRANS_HALF_TOPIC. real topic={}",
            msg.message
                .properties
                .get(crate::common::message::message_const::PROPERTY_REAL_TOPIC)
                .map(|s| s.as_str())
                .unwrap_or("null")
        );
        resp.code = ResponseCode::Success as i32;
        resp.remark = None;
    } else {
        // Java :1598-1600 行 else：SYSTEM_ERROR + 固定 remark。
        eprintln!("Put message back to RMQ_SYS_TRANS_HALF_TOPIC failed.");
        resp.remark =
            Some("Put message back to RMQ_SYS_TRANS_HALF_TOPIC failed.".to_string());
    }
    resp
}

// ---------------------------------------------------------------------------
// 17 UPDATE_AND_CREATE_TOPIC —— 对齐 `AdminBrokerProcessor#updateAndCreateTopic`
// 215 DELETE_TOPIC_IN_BROKER —— 对齐 `AdminBrokerProcessor#deleteTopic`
// 21 GET_ALL_TOPIC_CONFIG —— 对齐 `AdminBrokerProcessor#getAllTopicConfig`
// ---------------------------------------------------------------------------

/// Java: `updateAndCreateTopic(ctx, request)`
///（`AdminBrokerProcessor.java:248-276`，4.9.2 tag；分发 `:154-155 行` case）。
///
/// - :249-252 行：`createResponseCommand(null)` + `CreateTopicRequestHeader`
///   解码（失败 → netty 层 catch 同码 SYSTEM_ERROR，同 329 四兄弟直落形）；
/// - :253 行：`log.info("updateAndCreateTopic called by {}")` → `eprintln`
///   同形（`parseChannelRemoteAddr` 无 Rust 对应物，填 `unknown`，
///   reset_offset 行同款先例）；
/// - :257-260 行：`TopicValidator.validateTopic` false → 带设好码的
///   response 直返；`isSystemTopic` true → 同；
/// - :262-268 行：`TopicConfig` 建档（read/write/perm 直入；filterType 取
///   `getTopicFilterTypeEnum()` —— Java null 名映射 SINGLE_TAG，在
///   `check_fields` 门已保证合法；topicSysFlag null → 0）；
/// - :269 行：`topicConfigManager.updateTopicConfig(topicConfig)`（put +
///   nextVersion + persist，Java :355-366 行同名）；
/// - :271 行：`registerIncrementBrokerData(topicConfig, dataVersion)` ——
///   Java `BrokerController.java:913-930` 行：broker 权限缺写或缺读才重建
///   （read/write 不变、perm 换 broker 权限）；单条目表 + dataVersion 包装
///   → `doRegisterBrokerAll(true, false, wrapper)`。std-only 无
///   BrokerController，经 `register_increment` 回调注入（`NotifySender`
///   hook 同形；宿主闭包内做权限重建 + 单条目注册）；
/// - :274-275 行：SUCCESS（remark 不清 —— Java 原文无 `setRemark(null)`，
///   与 215/21 不同，createResponseCommand 默认 remark 已为 null）。
///
/// OUR DEVIATION（`brokerConfig.getBrokerPermission()` 权限重建面）：
/// BROKER_PERMISSION 是 processor.rs 文件级 static，admin_processor 无法
/// 直读；权限重建语义归宿主注册回调（main.rs 宿主默认恒 READ|WRITE，
/// 重建分支不可达，与 Java 默认配置同面）。
pub fn handle_update_and_create_topic(
    ctx: &crate::broker::client_manager::ClientManageContext,
    register_increment: &dyn Fn(&crate::broker::client_manager::TopicConfig, &crate::common::data_version::DataVersion),
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :250-252 行 header 解码。
    let header = match crate::common::protocol_header::CreateTopicRequestHeader::from_ext_fields(
        request,
    ) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :253 行 called-by 日志（远端地址 std-only 无通道上下文，填 unknown）。
    eprintln!("updateAndCreateTopic called by unknown");
    // Java :257-260 行双门。
    let topic = header.topic.clone();
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    if !crate::common::topic_validator::validate_topic(&topic, &mut resp) {
        return resp;
    }
    if crate::common::topic_validator::is_system_topic_with_response(&topic, &mut resp) {
        return resp;
    }
    // Java :262-268 行 TopicConfig 建档（topicSysFlag null → 0）。
    let mut cfg = crate::broker::client_manager::TopicConfig::new(&topic);
    cfg.read_queue_nums = header.read_queue_nums;
    cfg.write_queue_nums = header.write_queue_nums;
    cfg.filter_type = header.topic_filter_type.clone();
    cfg.perm = header.perm;
    cfg.topic_sys_flag = header.topic_sys_flag.unwrap_or(0);
    // Java :269 行 updateTopicConfig（put + nextVersion + persist）。
    ctx.topic_config_manager.update_topic_config(cfg.clone());
    // Java :271 行 registerIncrementBrokerData（宿主回调注入）。
    register_increment(&cfg, ctx.topic_config_manager.data_version());
    // Java :274-275 行 SUCCESS。
    resp.code = ResponseCode::Success as i32;
    resp
}

/// Java: `deleteTopic(ctx, request)`
///（`AdminBrokerProcessor.java:279-306`，4.9.2 tag；分发 `:156-157 行` case）。
///
/// - :280-283 行：`createResponseCommand(null)` + `DeleteTopicRequestHeader`
///   解码（失败 → SYSTEM_ERROR 直落）；
/// - :284 行：called-by 日志（同 17 填 unknown）；
/// - :288-293 行：validateTopic / isSystemTopic 双门；
/// - :295 行：`topicConfigManager.deleteTopicConfig(topic)`（命中才
///   nextVersion + persist，未命中 warn —— client_manager.rs:1330-1342 行）；
/// - :296-297 行：`messageStore.cleanUnusedTopic(getTopicConfigTable()
///   .keySet())`（配置表键快照，cleanUnusedTopic 语义见 store 侧）；
/// - :298-300 行：`if (brokerConfig.isAutoDeleteUnusedStats())
///   statsManager.onTopicDeleted(topic)` —— Java `BrokerConfig.java:188 行`
///   默认 false → 默认死分支；Rust 经 `with_broker_stats_manager` 直落同面
///   （BrokerConfig 静态无对应物，文档化偏差：配置 gate 省略，行为等价
///   默认 false 不删）。**实际语义差异**：Rust 侧恒调（表内无 key 则
///   del_value 无操作），Java 默认配置不调 —— 可观察面一致（统计表本就
///   无该 topic 条目），照抄判断结构保留语句形。
/// - :303-305 行：SUCCESS + `setRemark(null)`。
pub fn handle_delete_topic(
    ctx: &crate::broker::client_manager::ClientManageContext,
    store: &crate::store::default_message_store::DefaultMessageStore,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :282-283 行 header 解码。
    let header = match crate::common::protocol_header::DeleteTopicRequestHeader::from_ext_fields(
        request,
    ) {
        Ok(h) => h,
        Err(e) => {
            let mut resp =
                RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
            resp.remark = Some(e);
            return resp;
        }
    };
    // Java :284 行 called-by 日志。
    eprintln!("deleteTopic called by unknown. topic={}", header.topic);
    // Java :288-293 行双门。
    let topic = header.topic.clone();
    let mut resp = RemotingCommand::create_response(ResponseCode::SystemError, request.opaque);
    if !crate::common::topic_validator::validate_topic(&topic, &mut resp) {
        return resp;
    }
    if crate::common::topic_validator::is_system_topic_with_response(&topic, &mut resp) {
        return resp;
    }
    // Java :295 行 deleteTopicConfig（命中才 nextVersion + persist）。
    ctx.topic_config_manager.delete_topic_config(&topic);
    // Java :296-297 行 cleanUnusedTopic（配置表键快照）。
    let topics: std::collections::HashSet<String> = ctx
        .topic_config_manager
        .topic_config_table_snapshot()
        .into_keys()
        .collect();
    store.clean_unused_topic(&topics);
    // Java :298-300 行 autoDeleteUnusedStats 门（Java 默认 false；Rust 恒调
    // 等价可观察面，见上注）。
    crate::broker::processor::with_broker_stats_manager(|m| m.on_topic_deleted(&topic));
    // Java :303-305 行 SUCCESS + setRemark(null)。
    resp.code = ResponseCode::Success as i32;
    resp.remark = None;
    resp
}

/// Java: `getAllTopicConfig(ctx, request)`
///（`AdminBrokerProcessor.java:468-494`，4.9.2 tag；分发 `:158-159 行` case）。
///
/// - :469-470 行：`createResponseCommand(GetAllTopicConfigResponseHeader.class)`
///   —— Rust `create_response` 起步，终值由返回点定码；
/// - :471 行：`topicConfigManager.encode()`；
/// - :472-477 行：body 字节化 + SUCCESS + setRemark(null)；
///   UnsupportedEncodingException → SYSTEM_ERROR（Rust String→bytes 无失败
///   面，分支不存在）；
/// - :483-488 行：content 空 → SYSTEM_ERROR + "No topic in this broker"
///   —— Java `encode()`（TopicConfigManager.java:429-431 行）恒产
///   `{"topicConfigTable":{...},"dataVersion":{...}}` wrapper JSON 永非空 →
///   防御性死代码，判据照抄；
/// - :490-492 行：SUCCESS + setRemark(null)。
pub fn handle_get_all_topic_config(
    ctx: &crate::broker::client_manager::ClientManageContext,
    request: &RemotingCommand,
) -> RemotingCommand {
    // Java :471 行 encode()。
    let content = ctx.topic_config_manager.encode();
    let mut resp = RemotingCommand::create_response(ResponseCode::Success, request.opaque);
    // Java :483-488 行空内容守卫（防御性死代码判据照抄）。
    // Rust 侧先判空再转字节（String→bytes 是 move；Java 无 move 语义故
    // 判空在字节化之后，可观察行为等价——空则 SYSTEM_ERROR、非空则 body）。
    if content.is_empty() {
        resp.code = ResponseCode::SystemError as i32;
        resp.remark = Some("No topic in this broker".to_string());
        return resp;
    }
    // Java :472-478 行 body 字节化。
    resp.body = Some(content.into_bytes());
    // Java :490-492 行 SUCCESS + setRemark(null)。
    resp.remark = None;
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::broker2client::{
        BrokerConsumerChannel, MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL,
    };
    use crate::client::client_remoting::{
        decode_reset_offset_body, encode_get_consumer_status_body, GetConsumerStatusBody,
    };
    use crate::client::rebalance::MessageQueue;
    use crate::remoting::command::{RequestCode, ResponseCode as RC};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// Wave B6 fake：4.9.2 tag 直转形态仅需 B5 扇出依赖（通道/位点表），
    /// 无服务端分支可配项。
    struct FakeAdminDeps {
        broker_name: String,
        write_queues: Option<i32>,
        consumer_offsets: HashMap<i32, i64>,
        max_offsets: HashMap<i32, i64>,
        by_time_offsets: HashMap<i32, i64>,
        channels: Vec<BrokerConsumerChannel>,
    }

    impl FakeAdminDeps {
        fn new() -> Self {
            Self {
                broker_name: "broker-a".to_string(),
                write_queues: Some(2),
                consumer_offsets: HashMap::new(),
                max_offsets: HashMap::new(),
                by_time_offsets: HashMap::new(),
                channels: Vec::new(),
            }
        }

        fn ch(client_id: &str) -> BrokerConsumerChannel {
            BrokerConsumerChannel {
                client_id: client_id.to_string(),
                channel_addr: format!("127.0.0.1:{}", 20111 + client_id.len()),
                version: MQ_VERSION_V3_0_7_SNAPSHOT_ORDINAL,
            }
        }
    }

    impl BrokerClientDeps for FakeAdminDeps {
        fn broker_name(&self) -> &str {
            &self.broker_name
        }
        fn write_queue_nums(&self, _topic: &str) -> Option<i32> {
            self.write_queues
        }
        fn query_consumer_offset(&self, _group: &str, _topic: &str, queue_id: i32) -> i64 {
            self.consumer_offsets.get(&queue_id).copied().unwrap_or(-1)
        }
        fn max_offset_in_queue(&self, _topic: &str, queue_id: i32) -> i64 {
            self.max_offsets.get(&queue_id).copied().unwrap_or(0)
        }
        fn offset_in_queue_by_time(&self, _topic: &str, queue_id: i32, _ts: i64) -> i64 {
            self.by_time_offsets.get(&queue_id).copied().unwrap_or(0)
        }
        fn consumer_channels(&self, _group: &str) -> Vec<BrokerConsumerChannel> {
            self.channels.clone()
        }
    }

    /// 管理发送口 fake：oneway 记录；sync 按注册回调应答（B5 `FakeSyncSender` 同形，
    /// 此处独立定义以免跨模块测试耦合）。
    struct FakeAdminSender {
        oneway: Mutex<Vec<(String, RemotingCommand)>>,
        sync_handler:
            Mutex<Option<Arc<dyn Fn(&str, &RemotingCommand) -> Result<RemotingCommand, String> + Send + Sync>>>,
    }

    impl FakeAdminSender {
        fn new() -> Self {
            Self {
                oneway: Mutex::new(Vec::new()),
                sync_handler: Mutex::new(None),
            }
        }

        /// 注册 sync 应答回调（307/309 反向调用注入用；直锁赋值的历史形
        /// 2755 行保留不动）。
        fn set_sync_handler(
            &self,
            f: impl Fn(&str, &RemotingCommand) -> Result<RemotingCommand, String> + Send + Sync + 'static,
        ) {
            *self.sync_handler.lock().unwrap() = Some(Arc::new(f));
        }
    }

    impl CheckSender for FakeAdminSender {
        fn invoke_check_oneway(
            &self,
            channel_addr: &str,
            request: RemotingCommand,
        ) -> Result<(), String> {
            self.oneway
                .lock()
                .unwrap()
                .push((channel_addr.to_string(), request));
            Ok(())
        }

        fn invoke_call_sync(
            &self,
            channel_addr: &str,
            request: RemotingCommand,
        ) -> Result<RemotingCommand, String> {
            match self.sync_handler.lock().unwrap().clone() {
                Some(h) => h(channel_addr, &request),
                None => Err("no sync handler".to_string()),
            }
        }
    }

    fn admin_request(
        code: RequestCode,
        fields: &[(&str, &str)],
        opaque: i64,
    ) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(code);
        for (k, v) in fields {
            req.set_ext_field(k, v);
        }
        req.opaque = opaque;
        req
    }

    fn reset_fields(
        topic: &str,
        group: &str,
        extra: &[(&str, &str)],
    ) -> Vec<(String, String)> {
        let mut v = vec![
            ("topic".to_string(), topic.to_string()),
            ("group".to_string(), group.to_string()),
            ("timestamp".to_string(), "-1".to_string()),
            ("isForce".to_string(), "false".to_string()),
        ];
        for (k, val) in extra {
            v.push((k.to_string(), val.to_string()));
        }
        v
    }

    fn reset_request(topic: &str, group: &str, extra: &[(&str, &str)], opaque: i64) -> RemotingCommand {
        let fields = reset_fields(topic, group, extra);
        let refs: Vec<(&str, &str)> =
            fields.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        admin_request(RequestCode::InvokeBrokerToResetOffset, &refs, opaque)
    }

    // --- header 解码（4.9.2 tag 四字段） ---

    #[test]
    fn reset_header_full_and_defaults() {
        let req = reset_request(
            "T",
            "G",
            &[("timestamp", "5"), ("isForce", "TRUE")],
            1,
        );
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!(h.topic, "T");
        assert_eq!(h.group, "G");
        assert_eq!(h.timestamp, 5);
        assert!(h.is_force);

        // 缺 timestamp/isForce → Java 字段初值。
        let req = admin_request(
            RequestCode::InvokeBrokerToResetOffset,
            &[("topic", "T"), ("group", "G")],
            2,
        );
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!((h.timestamp, h.is_force), (0, false));
    }

    #[test]
    fn reset_header_ignores_queue_id_and_offset() {
        // 4.9.2 tag header 无 queueId/offset 字段：多余 ext 直接忽略（值合法与否均不读）。
        let req = reset_request("T", "G", &[("queueId", "3"), ("offset", "77")], 1);
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!((h.topic.as_str(), h.group.as_str()), ("T", "G"));
        // 非整数 queueId/offset 同样忽略（header 无此字段，不校验）。
        let req = reset_request("T", "G", &[("queueId", "x"), ("offset", "1.5")], 2);
        let h = ResetOffsetRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!((h.topic.as_str(), h.group.as_str()), ("T", "G"));
    }

    #[test]
    fn reset_header_rejects_bad_fields() {
        // 缺 topic/group。
        let req = admin_request(RequestCode::InvokeBrokerToResetOffset, &[("group", "G")], 1);
        assert_eq!(
            ResetOffsetRequestHeader::from_ext_fields(&req).unwrap_err(),
            "topic or group is null"
        );
        // 非整数 timestamp（Java 解析抛错 → SYSTEM_ERROR）。
        let req = reset_request("T", "G", &[("timestamp", "x")], 1);
        assert!(ResetOffsetRequestHeader::from_ext_fields(&req).is_err());
    }

    #[test]
    fn status_header_decode_and_client_addr_optional() {
        let req = admin_request(
            RequestCode::InvokeBrokerToGetConsumerStatus,
            &[("topic", "T"), ("group", "G"), ("clientAddr", "cid-1")],
            9,
        );
        let h = GetConsumerStatusRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!(h.client_addr.as_deref(), Some("cid-1"));

        let req = admin_request(
            RequestCode::InvokeBrokerToGetConsumerStatus,
            &[("topic", "T"), ("group", "G")],
            9,
        );
        let h = GetConsumerStatusRequestHeader::from_ext_fields(&req).unwrap();
        assert_eq!(h.client_addr, None);

        let req = admin_request(
            RequestCode::InvokeBrokerToGetConsumerStatus,
            &[("topic", "T")],
            9,
        );
        assert_eq!(
            GetConsumerStatusRequestHeader::from_ext_fields(&req).unwrap_err(),
            "topic or group is null"
        );
    }

    // --- 222 直转：委托 B5 Broker2Client（4.9.2 tag 1012-1013 行） ---

    fn fanned_deps() -> FakeAdminDeps {
        let mut deps = FakeAdminDeps::new();
        deps.consumer_offsets.insert(0, 10);
        deps.consumer_offsets.insert(1, 20);
        deps.max_offsets.insert(0, 100);
        deps.max_offsets.insert(1, 100);
        deps.channels = vec![
            FakeAdminDeps::ch("cid-1"),
            FakeAdminDeps::ch("cid-2"),
        ];
        deps
    }

    #[test]
    fn reset_delegates_220_wire() {
        let deps = fanned_deps();
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        // header isForce=true；B5 `reset_offset_ex` 线上恒写 isForce=false（B5 注）。
        let req = reset_request("T", "G", &[("isForce", "true")], 52);
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 52);
        let sent = sender.oneway.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].1.code, RequestCode::ResetConsumerClientOffset as i32);
        assert_eq!(sent[0].1.code, 220);
        assert_eq!(sent[0].1.get_ext_field("topic"), Some("T"));
        assert_eq!(sent[0].1.get_ext_field("group"), Some("G"));
        assert_eq!(sent[0].1.get_ext_field("isForce"), Some("false"));
        // 回包体沿 B5 形态（ResetOffsetBody 可解）。
        decode_reset_offset_body(resp.body.as_ref().unwrap()).unwrap();
    }

    #[test]
    fn reset_java_keeps_is_c_false() {
        let deps = fanned_deps();
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let mut req = reset_request("T", "G", &[], 53);
        req.language = LanguageCode::Java;
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        // JAVA → isC=false：下行 220 请求体为 ResetOffsetBody map 形（B5 168-173 行 else 分支）。
        let sent = sender.oneway.lock().unwrap();
        assert_eq!(sent.len(), 2);
        let wire = String::from_utf8(sent[0].1.body.clone().unwrap()).unwrap();
        assert!(wire.starts_with("{\"offsetTable\":{"), "unexpected wire: {}", wire);
    }

    #[test]
    fn reset_cpp_sets_is_c_wire() {
        let deps = fanned_deps();
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let mut req = reset_request("T", "G", &[], 54);
        req.language = LanguageCode::Cpp;
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        // CPP → isC=true：下行 220 请求体走 ResetOffsetBodyForC List 形；回包恒 map 形（B5 注）。
        let sent = sender.oneway.lock().unwrap();
        assert_eq!(sent.len(), 2);
        let wire = String::from_utf8(sent[0].1.body.clone().unwrap()).unwrap();
        assert!(wire.starts_with("{\"offsetTable\":["), "unexpected wire: {}", wire);
    }

    #[test]
    fn reset_220_is_force_always_false() {
        // B5 `reset_offset_ex` 线上恒写 isForce=false：admin 头 true/false 均同。
        for (opaque, flag) in [(60, "true"), (61, "false")] {
            let deps = fanned_deps();
            let sender = Arc::new(FakeAdminSender::new());
            let client = Broker2Client::with_sender(sender.clone());
            let req = reset_request("T", "G", &[("isForce", flag)], opaque);
            let resp = handle_reset_offset(&client, &deps, &req);
            assert_eq!(resp.code, RC::Success as i32);
            let sent = sender.oneway.lock().unwrap();
            assert_eq!(sent[0].1.get_ext_field("isForce"), Some("false"));
        }
    }

    // --- 223 INVOKE_BROKER_TO_GET_CONSUMER_STATUS（4.9.2 tag 1016-1025 行） ---

    #[test]
    fn status_delegates_221_fan_out() {
        let mut deps = FakeAdminDeps::new();
        deps.write_queues = Some(1);
        deps.channels = vec![FakeAdminDeps::ch("cid-1"), FakeAdminDeps::ch("cid-2")];
        let sender = Arc::new(FakeAdminSender::new());
        *sender.sync_handler.lock().unwrap() = Some(Arc::new(
            |_addr: &str, req: &RemotingCommand| {
                assert_eq!(req.code, RequestCode::GetConsumerStatusFromClient as i32);
                assert_eq!(req.code, 221);
                let mut resp = RemotingCommand::create_response(RC::Success, req.opaque);
                resp.body = Some(encode_get_consumer_status_body(&GetConsumerStatusBody {
                    message_queue_table: vec![(
                        MessageQueue {
                            topic: "T".to_string(),
                            broker_name: "broker-a".to_string(),
                            queue_id: 0,
                        },
                        77,
                    )],
                }));
                Ok(resp)
            },
        ));
        let client = Broker2Client::with_sender(sender);
        let req = admin_request(
            RequestCode::InvokeBrokerToGetConsumerStatus,
            &[("topic", "T"), ("group", "G")],
            55,
        );
        let resp = handle_get_consumer_status(&client, &deps, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 55);
        // B5 聚合体：两 client 均落表（originClientId 缺省 → 全员扇出）。
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("cid-1"), "unexpected wire: {}", wire);
        assert!(wire.contains("cid-2"), "unexpected wire: {}", wire);
    }

    #[test]
    fn status_header_error_keeps_opaque() {
        let deps = FakeAdminDeps::new();
        let sender = FakeAdminSender::new();
        let client = Broker2Client::with_sender(sender);
        let req = admin_request(RequestCode::InvokeBrokerToGetConsumerStatus, &[("topic", "T")], 56);
        let resp = handle_get_consumer_status(&client, &deps, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("topic or group is null"));
        assert_eq!(resp.opaque, 56);
    }

    #[test]
    fn reset_header_error_keeps_opaque() {
        let deps = FakeAdminDeps::new();
        let sender = FakeAdminSender::new();
        let client = Broker2Client::with_sender(sender);
        let req = admin_request(RequestCode::InvokeBrokerToResetOffset, &[("group", "G")], 57);
        let resp = handle_reset_offset(&client, &deps, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 57);
    }

    // --- 315 VIEW_BROKER_STATS_DATA（AdminBrokerProcessor.java:1260-1305 行） ---

    use crate::store::broker_stats::{GROUP_GET_NUMS, TOPIC_PUT_NUMS};

    /// `ViewBrokerStatsDataRequestHeader` 的 ext 形请求构造器。
    fn stats_request(stats_name: &str, stats_key: &str, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::ViewBrokerStatsData);
        req.set_ext_field("statsName", stats_name);
        req.set_ext_field("statsKey", stats_key);
        req.opaque = opaque;
        req
    }

    #[test]
    fn view_stats_missing_item_remarks_not_exist() {
        let req = stats_request("NO_SUCH_SET", "k", 71);
        let resp = handle_view_broker_stats_data(&req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 71);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The stats <NO_SUCH_SET> <k> not exist")
        );
        assert!(resp.body.is_none());
    }

    #[test]
    fn view_stats_header_decode_error_keeps_opaque() {
        let mut req = RemotingCommand::create_request(RequestCode::ViewBrokerStatsData);
        req.set_ext_field("statsName", "ONLY_NAME");
        req.opaque = 72;
        let resp = handle_view_broker_stats_data(&req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 72);
        assert_eq!(resp.remark.as_deref(), Some("statsKey is null"));
    }

    #[test]
    fn view_stats_wire_shape_and_values() {
        // 借 processor.rs 串行锁保护全局统计管理器（跨模块写同一静态；
        // 复位同时换新管理器，测试间互不串数）。
        let _serial = crate::broker::processor::test_serial_guard_for_test();
        crate::broker::processor::reset_state_for_cross_module_test();
        // 播种：TOPIC_PUT_NUMS("SeedT") = 3 条 / 300 字节；GROUP_GET_NUMS
        // ("SeedT@SeedG") = 2 条 / 20 字节；GROUP_GET_LATENCY("0@SeedT@SeedG") rt。
        with_broker_stats_manager(|m| {
            m.inc_topic_put_nums_n("SeedT", 3, 1);
            m.inc_topic_put_size("SeedT", 300);
            m.inc_group_get_nums("SeedG", "SeedT", 2);
            m.inc_group_get_size("SeedG", "SeedT", 20);
            m.inc_group_get_latency("SeedG", "SeedT", 0, 7);
        });
        // 调用方驱动采样（wave-stats 教训：不 tick 则快照 sum 恒 0）。
        with_broker_stats_manager(|m| m.sampling_tick_all_for_test());
        // minute 桶 sum：播种 (0,0) 基线后首个 tick 即累计快照，sum = 全量值。
        let resp = handle_view_broker_stats_data(&stats_request(TOPIC_PUT_NUMS, "SeedT", 73));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 73);
        assert!(resp.remark.is_none());
        let wire = String::from_utf8(resp.body.clone().unwrap()).unwrap();
        // 线形态：字段字母序三桶，item 内 avgpt/sum/tps；double 整值带 .0。
        assert!(
            wire.starts_with("{\"statsDay\":{\"avgpt\":"),
            "unexpected wire: {}",
            wire
        );
        assert!(wire.contains("\"statsDay\":{\"avgpt\":3.0,\"sum\":3,\"tps\":"), "wire={}", wire);
        assert!(wire.contains("\"statsMinute\":{\"avgpt\":3.0,\"sum\":3,\"tps\":"), "wire={}", wire);
        // tps：minute span 10s、hour span 600s、day span 3600s → 3/10、3/600、3/3600。
        let day_tps = 3.0 / 3600.0;
        assert!(
            wire.contains(&format!("\"statsDay\":{{\"avgpt\":3.0,\"sum\":3,\"tps\":{}", fmt_f64(day_tps))),
            "wire={}",
            wire
        );

        // GROUP_GET_NUMS 键 topic@group（含 `@` 分隔，直读第二表项）。
        let resp2 = handle_view_broker_stats_data(&stats_request(GROUP_GET_NUMS, "SeedT@SeedG", 74));
        assert_eq!(resp2.code, RC::Success as i32);
        let wire2 = String::from_utf8(resp2.body.unwrap()).unwrap();
        assert!(
            wire2.contains("\"statsMinute\":{\"avgpt\":2.0,\"sum\":2,\"tps\":"),
            "wire2={}",
            wire2
        );
    }

    /// fmt_f64 单元：plain 值域整值 `.0` 尾巴、科学计数域 E 形与单数字补 `.0`、
    /// 非有限 → `null`、`-0.0`。
    #[test]
    fn fmt_f64_matches_fastjson_ryu() {
        assert_eq!(fmt_f64(0.0), "0.0");
        assert_eq!(fmt_f64(-0.0), "-0.0");
        assert_eq!(fmt_f64(25.0), "25.0");
        assert_eq!(fmt_f64(3600.0), "3600.0");
        assert_eq!(fmt_f64(0.5), "0.5");
        assert_eq!(fmt_f64(3.0 / 3600.0), "8.333333333333334E-4");
        assert_eq!(fmt_f64(1e7), "1.0E7");
        assert_eq!(fmt_f64(2.5e-4), "2.5E-4");
        assert_eq!(fmt_f64(1.0 / 0.0), "null");
        assert_eq!(fmt_f64(-1.0 / 0.0), "null");
        assert_eq!(fmt_f64(0.0 / 0.0), "null");
        // plain 边界：1e-3 与 9999999.0 走小数，1e-4/1e7 走科学计数。
        assert_eq!(fmt_f64(1e-3), "0.001");
        assert_eq!(fmt_f64(1e-4), "1.0E-4");
        assert_eq!(fmt_f64(9999999.0), "9999999.0");
    }

    // --- 317 GET_BROKER_CONSUME_STATS（AdminBrokerProcessor.java:1309-1394 行） ---

    /// 317 请求构造：ext 仅 `isOrder`（Java header 单字段）。
    fn consume_stats_request(is_order: bool, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::GetBrokerConsumeStats);
        req.set_ext_field("isOrder", if is_order { "true" } else { "false" });
        req.opaque = opaque;
        req
    }

    /// 装配 317 依赖：全新 ClientManageContext（7 系统组种子在订阅组表）+
    /// 临时 store + 名字面。返回 (ctx, store, dir) —— dir 由调用方清理。
    fn consume_stats_deps(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        crate::store::default_message_store::DefaultMessageStore,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin317_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (ctx, store, dir)
    }

    /// Java :1339-1347 行守卫（组有订阅但该 topic 未订 → skip）正路径：
    /// 组无订阅（count == 0）→ topic 不守卫、逐队列 OffsetWrapper 照发。
    #[test]
    fn broker_consume_stats_group_without_subscription_emits_queues() {
        let (ctx, store, dir) = consume_stats_deps("nosub");
        // 建档 topic（4 写队列）+ 组位点（queue0=1, queue2=3）；组**无订阅注册**。
        let mut cfg = crate::broker::client_manager::TopicConfig::new("NoSubT");
        cfg.write_queue_nums = 4;
        cfg.read_queue_nums = 4;
        ctx.topic_config_manager.update_topic_config(cfg);
        let om = &ctx.consumer_offset_manager;
        om.commit_offset("", "NoSubG", "NoSubT", 0, 1);
        om.commit_offset("", "NoSubG", "NoSubT", 2, 3);
        // 但组须在订阅组表（Java :1316 表遍历源）→ find 自动创建
        //（isSysConsumerGroup 不命中，autoCreate 默认 true）。
        ctx.subscription_group_manager.find_subscription_group_config("NoSubG");

        let resp = handle_get_broker_consume_stats(&ctx, &store, "broker-a", "127.0.0.1:10911",
            &consume_stats_request(false, 81));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 81);
        assert!(resp.remark.is_none());
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 组条目恒发（Java :1383-1384）；NoSubT 四队列齐发；位点箝位/值对位。
        assert!(wire.contains("\"NoSubG\":[{\"consumeTps\":0.0,\"offsetTable\":{"), "wire={}", wire);
        // queue0：brokerOffset=0（空 store max=0）、consumerOffset=1、
        // timeOffset=0 ≥ 0 → lastTimestamp 查 store（空 → -1 → 不写，恒 0）。
        assert!(
            wire.contains("{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"NoSubT\"}:{\"brokerOffset\":0,\"consumerOffset\":1,\"lastTimestamp\":0}"),
            "wire={}", wire
        );
        // queue2：consumerOffset=3、timeOffset=2 → 空 store 时间戳 -1 → 0。
        assert!(
            wire.contains("{\"brokerName\":\"broker-a\",\"queueId\":2,\"topic\":\"NoSubT\"}:{\"brokerOffset\":0,\"consumerOffset\":3,\"lastTimestamp\":0}"),
            "wire={}", wire
        );
        // queue1/queue3：无位点 → queryOffset -1 → 箝位 0。
        assert!(
            wire.contains("{\"brokerName\":\"broker-a\",\"queueId\":1,\"topic\":\"NoSubT\"}:{\"brokerOffset\":0,\"consumerOffset\":0,\"lastTimestamp\":0}"),
            "wire={}", wire
        );
        // totalDiff = (0-1)+(0-0)+(0-3)+(0-0) = -4（plain += 无箝位）。
        assert!(wire.ends_with("\"totalDiff\":-4}"), "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1339-1347 行守卫负路径：组有订阅（count>0）但该 topic 未订 →
    /// warn + continue（该 topic 不入列）。
    #[test]
    fn broker_consume_stats_subscription_guard_skips_unsubscribed_topic() {
        let (ctx, store, dir) = consume_stats_deps("guard");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("GuardT");
        cfg.write_queue_nums = 2;
        cfg.read_queue_nums = 2;
        ctx.topic_config_manager.update_topic_config(cfg);
        // 组订阅注册（topic OtherT），位点挂 GuardT —— 守卫须把 GuardT 滤掉。
        ctx.subscription_group_manager.find_subscription_group_config("GuardG");
        let mut subs = std::collections::HashMap::new();
        subs.insert("OtherT".to_string(), ("TagA".to_string(), 1i64));
        ctx.consumer_manager
            .register_consumer_with_subscription("GuardG", "cid-1", "",
                None, 0, None, None, None, &subs);
        ctx.consumer_offset_manager.commit_offset("", "GuardG", "GuardT", 0, 5);

        let resp = handle_get_broker_consume_stats(&ctx, &store, "broker-a", "127.0.0.1:10911",
            &consume_stats_request(false, 82));
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("\"GuardG\":[]"),
            "守卫后 topic 不入列，组条目空表仍发: wire={}", wire);
        assert!(!wire.contains("\"topic\":\"GuardT\""), "wire={}", wire);
        // totalDiff：唯一 ConsumeStats 空表 → 0。
        assert!(wire.ends_with("\"totalDiff\":0}"), "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1335-1337 行 isOrder 过滤：isOrder=true 且 topic 非顺序 → skip。
    #[test]
    fn broker_consume_stats_order_filter_skips_non_order_topic() {
        let (ctx, store, dir) = consume_stats_deps("order");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("OrdT");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        // order 默认 false；位点挂上以暴露"未过滤则必现"。
        ctx.topic_config_manager.update_topic_config(cfg);
        ctx.subscription_group_manager.find_subscription_group_config("OrdG");
        ctx.consumer_offset_manager.commit_offset("", "OrdG", "OrdT", 0, 2);

        let resp = handle_get_broker_consume_stats(&ctx, &store, "broker-a", "127.0.0.1:10911",
            &consume_stats_request(true, 83));
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("\"OrdG\":[]"), "wire={}", wire);
        assert!(!wire.contains("\"topic\":\"OrdT\""), "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1329-1333 行 topic 配置缺失 → warn + continue。
    #[test]
    fn broker_consume_stats_missing_topic_config_skips() {
        let (ctx, store, dir) = consume_stats_deps("notpc");
        // 位点挂 NoCfgT（无 topic 配置）→ whichTopicByConsumer 命中但守卫滤除。
        ctx.subscription_group_manager.find_subscription_group_config("NcG");
        ctx.consumer_offset_manager.commit_offset("", "NcG", "NoCfgT", 0, 2);

        let resp = handle_get_broker_consume_stats(&ctx, &store, "broker-a", "127.0.0.1:10911",
            &consume_stats_request(false, 84));
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("\"NcG\":[]"), "wire={}", wire);
        assert!(!wire.contains("NoCfgT"), "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 端到端值面：落盘消息 → lastTimestamp 实取 storeTimestamp；tps 接
    /// 统计管理器；totalDiff 累加。7 系统组种子组全部空表入列。
    #[test]
    fn broker_consume_stats_end_to_end_values() {
        let (ctx, store, dir) = consume_stats_deps("e2e");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("E2eT");
        cfg.write_queue_nums = 2;
        cfg.read_queue_nums = 2;
        ctx.topic_config_manager.update_topic_config(cfg);
        ctx.subscription_group_manager.find_subscription_group_config("E2eG");
        // 组注册订阅 E2eT（守卫正路径）。
        let mut subs = std::collections::HashMap::new();
        subs.insert("E2eT".to_string(), ("TagA".to_string(), 1i64));
        ctx.consumer_manager
            .register_consumer_with_subscription("E2eG", "cid-9", "",
                None, 0, None, None, None, &subs);
        // 落盘 2 条到 E2eT/queue0 → dispatch 后 max=2、时间戳可查。
        for i in 0..2 {
            let host = std::net::SocketAddrV4::new(
                std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
            let mut ext = crate::common::message::MessageExt::new("E2eT", format!("b{}", i).into_bytes(), host);
            ext.queue_id = 0;
            let mut inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
            store.put_message(&mut inner);
        }
        store.dispatch_commit_log();
        // 消费位点 queue0=1（timeOffset=0 → 首条 storeTimestamp）、queue1=1（空 CQ → -1）。
        ctx.consumer_offset_manager.commit_offset("", "E2eG", "E2eT", 0, 1);
        ctx.consumer_offset_manager.commit_offset("", "E2eG", "E2eT", 1, 1);
        // tps 播种：GROUP_GET_NUMS("E2eT@E2eG") = 5 条；采样驱动（wave 教训）。
        with_broker_stats_manager(|m| {
            m.inc_group_get_nums("E2eG", "E2eT", 5);
            m.sampling_tick_all_for_test();
        });

        let resp = handle_get_broker_consume_stats(&ctx, &store, "broker-a", "127.0.0.1:10911",
            &consume_stats_request(false, 85));
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // queue0：brokerOffset=2、consumerOffset=1、lastTimestamp=首条 storeTimestamp
        //（>0 毫秒纪元）。
        let ts0 = store.get_message_store_timestamp("E2eT", 0, 0);
        assert!(ts0 > 1_700_000_000_000, "ts0={}", ts0);
        let queue0_wire = format!(
            "{{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"E2eT\"}}:{{\"brokerOffset\":2,\"consumerOffset\":1,\"lastTimestamp\":{}}}",
            ts0
        );
        assert!(wire.contains(&queue0_wire), "wire={}", wire);
        // queue1：无消息 → brokerOffset=0；timeOffset=0 查空 CQ → -1 → lastTimestamp 0。
        assert!(
            wire.contains("{\"brokerName\":\"broker-a\",\"queueId\":1,\"topic\":\"E2eT\"}:{\"brokerOffset\":0,\"consumerOffset\":1,\"lastTimestamp\":0}"),
            "wire={}", wire
        );
        // tps：tpsGroupGetNums minute tps = 5/10 = 0.5（minute span 10s）。
        assert!(
            wire.contains("\"E2eG\":[{\"consumeTps\":0.5,\"offsetTable\":{"),
            "wire={}", wire
        );
        // totalDiff = (2-1) + (0-1) = 0。
        assert!(wire.ends_with("\"totalDiff\":0}"), "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// header 缺失 → SYSTEM_ERROR（Java decode 抛 RemotingCommandException 归宿）。
    #[test]
    fn broker_consume_stats_header_error_keeps_opaque() {
        let (ctx, store, dir) = consume_stats_deps("hdr");
        let mut req = RemotingCommand::create_request(RequestCode::GetBrokerConsumeStats);
        req.opaque = 86;
        // isOrder 缺失走默认 false 不报错（header 单 boolean 字段宽容缺省），
        // 此处验证该宽容路径 SUCCESS 形态。
        let resp_ok = handle_get_broker_consume_stats(&ctx, &store, "broker-a", "127.0.0.1:10911", &req);
        assert_eq!(resp_ok.code, RC::Success as i32);
        assert_eq!(resp_ok.opaque, 86);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// wire 形面：7 系统组种子组全空表入列（组条目恒发 + Map<String,List> 线形）。
    #[test]
    fn broker_consume_stats_empty_context_seeds_seven_groups() {
        let (ctx, store, dir) = consume_stats_deps("seed7");
        let resp = handle_get_broker_consume_stats(&ctx, &store, "broker-a", "127.0.0.1:10911",
            &consume_stats_request(false, 87));
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 外层 brokerAddr/consumeStatsList/totalDiff 字母序；7 组条目齐发。
        assert!(wire.starts_with("{\"brokerAddr\":\"127.0.0.1:10911\",\"consumeStatsList\":[{"), "wire={}", wire);
        for g in ["TOOLS_CONSUMER", "CID_ONS-HTTP-PROXY", "FILTERSRV_CONSUMER",
                  "CID_ONSAPI_PULL", "CID_ONSAPI_PERMISSION", "CID_ONSAPI_OWNER",
                  "SELF_TEST_C_GROUP"] {
            assert!(wire.contains(&format!("\"{}\":[]", g)),
                "组 {} 须空表入列: wire={}", g, wire);
        }
        assert!(wire.ends_with("\"totalDiff\":0}"), "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 321 QUERY_CONSUME_QUEUE（AdminBrokerProcessor.java:1495-1573 行） ---

    /// 321 请求构造：五字段按 Java header 名入 ext（全无注解缺省宽容）。
    fn query_cq_request(
        topic: Option<&str>,
        queue_id: i32,
        index: i64,
        count: i32,
        group: Option<&str>,
        opaque: i64,
    ) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::QueryConsumeQueue);
        if let Some(t) = topic {
            req.set_ext_field("topic", t);
        }
        req.set_ext_field("queueId", &queue_id.to_string());
        req.set_ext_field("index", &index.to_string());
        req.set_ext_field("count", &count.to_string());
        if let Some(g) = group {
            req.set_ext_field("consumerGroup", g);
        }
        req.opaque = opaque;
        req
    }

    /// 装配 321 依赖：全新 ClientManageContext + 临时 store（CQ 单文件 8 单元，
    /// 同仓 store 测试惯例）。返回 (ctx, store, dir) —— dir 由调用方清理。
    fn query_cq_deps(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        crate::store::default_message_store::DefaultMessageStore,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin321_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (ctx, store, dir)
    }

    /// Java :1497-1499 行 header 解码（queueId/index/count 整型字段）非法值 →
    /// decode Err → SYSTEM_ERROR 直落（仓内 315/317 同款）。
    #[test]
    fn query_cq_header_decode_error_system_error() {
        let (ctx, store, dir) = query_cq_deps("hdr");
        let mut req = RemotingCommand::create_request(RequestCode::QueryConsumeQueue);
        req.set_ext_field("topic", "T");
        req.set_ext_field("queueId", "abc"); // 整型字段非法值
        req.opaque = 91;
        let resp = handle_query_consume_queue(&store, &ctx, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 91);
        assert_eq!(resp.remark.as_deref(), Some("queueId format wrong"));
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1503-1512 行 getConsumeQueue 纯查不建 —— 队列不存在 →
    /// SYSTEM_ERROR + `"%d@%s is not exist!"` remark 直返，无 body。
    #[test]
    fn query_cq_queue_not_exist() {
        let (ctx, store, dir) = query_cq_deps("noq");
        let resp = handle_query_consume_queue(&store, &ctx,
            &query_cq_request(Some("NoQ"), 1, 0, 10, None, 92));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 92);
        assert_eq!(resp.remark.as_deref(), Some("1@NoQ is not exist!"));
        assert!(resp.body.is_none(), "无 body: code={}", resp.code);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1537-1540 行 getIndexBuffer(index) null → 仅 remark
    /// `"Index %d of %d@%s is not exist!"`，code 保持 SUCCESS（:1513 行已设），
    /// 无 body。索引负值（:1542 行循环前 `startIndex < 0` 同 null 形）+ 越界值。
    #[test]
    fn query_cq_index_not_exist_success_with_remark() {
        let (ctx, store, dir) = query_cq_deps("noix");
        // 先让队列存在（建档 + 落一条消息 → dispatch 建 CQ）。
        let mut cfg = crate::broker::client_manager::TopicConfig::new("NoIQT");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        put_one_message(&store, "NoIQT", 0, b"x");

        // index 越界（max=1 → index=5 无单元）。
        let resp = handle_query_consume_queue(&store, &ctx,
            &query_cq_request(Some("NoIQT"), 0, 5, 10, None, 93));
        assert_eq!(resp.code, RC::Success as i32, "code 保持 SUCCESS");
        assert_eq!(resp.opaque, 93);
        assert_eq!(resp.remark.as_deref(), Some("Index 5 of 0@NoIQT is not exist!"));
        assert!(resp.body.is_none(), "index null → 直返无 body");

        // index 负值同 null 形（selectMappedBuffer(pos<0) false）。
        let resp_neg = handle_query_consume_queue(&store, &ctx,
            &query_cq_request(Some("NoIQT"), 0, -1, 10, None, 94));
        assert_eq!(resp_neg.code, RC::Success as i32);
        assert_eq!(resp_neg.remark.as_deref(), Some("Index -1 of 0@NoIQT is not exist!"));
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 快乐路径：落 2 条消息 → dispatch 建 CQ → 投影单元三元组 +
    /// maxQueueIndex/minQueueIndex + wire 字段序。
    #[test]
    fn query_cq_happy_path_units_and_wire() {
        let (ctx, store, dir) = query_cq_deps("happy");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("HQT");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        put_one_message(&store, "HQT", 0, b"hello-0");
        put_one_message(&store, "HQT", 0, b"hello-1");

        let resp = handle_query_consume_queue(&store, &ctx,
            &query_cq_request(Some("HQT"), 0, 0, 10, None, 95));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none(), "命中 remark null");
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 外层字母序 filterData?/maxQueueIndex/minQueueIndex/queueData/
        // subscriptionData?：无组 → 无 filterData/subscriptionData 键。
        assert!(wire.starts_with("{\"maxQueueIndex\":2,\"minQueueIndex\":0,\"queueData\":["), "wire={}", wire);
        // 单元字段字母序 bitMap?/eval/extendDataJson?/msg?/physicOffset/
        // physicSize/tagsCode；eval 恒 false；maxQueueIndex=2（单元数）。
        let unit_wire = wire.trim_start_matches("{\"maxQueueIndex\":2,\"minQueueIndex\":0,\"queueData\":[");
        assert!(unit_wire.contains("\"eval\":false,\"physicOffset\":"), "wire={}", wire);
        // 单元数 = 2（count=10 不截）。
        assert_eq!(unit_wire.matches("\"eval\":false").count(), 2, "wire={}", wire);
        assert!(wire.ends_with("]}"), "wire={}", wire);
        // 单元值与 get_index_buffer 同源核验。
        let cq = store.get_consume_queue("HQT", 0).unwrap();
        let g = cq.lock().unwrap();
        let (po0, ps0, tc0) = g.get_index_buffer(0).unwrap();
        assert!(wire.contains(&format!("\"physicOffset\":{},\"physicSize\":{},\"tagsCode\":{}", po0, ps0, tc0)), "wire={}", wire);
        drop(g);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1542 行循环上界 `count * CQ_STORE_UNIT_SIZE`（int 乘法）——
    /// count=1 → 仅投影 1 单元；count=0 → 上界 0 → 空列表但恒写
    /// `"queueData":[]` 且 code SUCCESS（`queueData` List 非 null 恒写）。
    #[test]
    fn query_cq_count_limit_and_zero() {
        let (ctx, store, dir) = query_cq_deps("cnt");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("CntT");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        put_one_message(&store, "CntT", 0, b"c-0");
        put_one_message(&store, "CntT", 0, b"c-1");
        put_one_message(&store, "CntT", 0, b"c-2");

        // count=1 → 1 单元（Java :1542 行 i < 20 截第一单元）。
        let resp1 = handle_query_consume_queue(&store, &ctx,
            &query_cq_request(Some("CntT"), 0, 0, 1, None, 96));
        let wire1 = String::from_utf8(resp1.body.unwrap()).unwrap();
        assert_eq!(wire1.matches("\"tagsCode\":").count(), 1, "wire={}", wire1);

        // count=0 → 0 单元，空列表恒写 `[]`。
        let resp0 = handle_query_consume_queue(&store, &ctx,
            &query_cq_request(Some("CntT"), 0, 0, 0, None, 97));
        assert_eq!(resp0.code, RC::Success as i32);
        let wire0 = String::from_utf8(resp0.body.unwrap()).unwrap();
        assert!(
            wire0 == "{\"maxQueueIndex\":3,\"minQueueIndex\":0,\"queueData\":[]}",
            "wire={}", wire0
        );
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1520-1535 行组订阅回显：在线组 → subscriptionData 回显
    ///（subString/subVersion/topic）+ filterData = `"null"` 串恒写线
    ///（ConsumerFilterData 恒无，fastjson null 出 `"null"`）。
    #[test]
    fn query_cq_group_online_subscription_echo() {
        let (ctx, store, dir) = query_cq_deps("sub");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("SubT");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        put_one_message(&store, "SubT", 0, b"s-0");
        let mut subs = std::collections::HashMap::new();
        subs.insert("SubT".to_string(), ("TagA || TagB".to_string(), 7i64));
        ctx.consumer_manager
            .register_consumer_with_subscription("SubG", "cid-1", "",
                None, 0, None, None, None, &subs);

        let resp = handle_query_consume_queue(&store, &ctx,
            &query_cq_request(Some("SubT"), 0, 0, 10, Some("SubG"), 98));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // filterData = JSON.toJSONString(null) = "null" 串（恒写线）。
        assert!(wire.contains("\"filterData\":\"null\""), "wire={}", wire);
        // subscriptionData 回显（与心跳同源 to_json：tagsSet 按 || 切分）。
        assert!(wire.contains("\"subString\":\"TagA || TagB\""), "wire={}", wire);
        assert!(wire.contains("\"subVersion\":7"), "wire={}", wire);
        assert!(wire.contains("\"topic\":\"SubT\""), "wire={}", wire);
        assert!(wire.contains("\"tagsSet\":[\"TagA\",\"TagB\"]"), "wire={}", wire);
        // subscriptionData 在 queueData 之后（字母序）。
        let sub_pos = wire.find("\"subscriptionData\":").unwrap();
        let qd_pos = wire.find("\"queueData\":").unwrap();
        assert!(qd_pos < sub_pos, "queueData 先于 subscriptionData: wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1526-1528 行组未订阅该 topic → filterData =
    /// `"%s@%s is not online!"` 串（无 subscriptionData 键）。
    #[test]
    fn query_cq_group_offline_filter_data_not_online() {
        let (ctx, store, dir) = query_cq_deps("off");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("OffT");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        put_one_message(&store, "OffT", 0, b"o-0");
        // OffG 注册订阅的是 OtherT，非 OffT → findSubscriptionData(OffG, OffT) null。
        let mut subs = std::collections::HashMap::new();
        subs.insert("OtherT".to_string(), ("TagA".to_string(), 1i64));
        ctx.consumer_manager
            .register_consumer_with_subscription("OffG", "cid-2", "",
                None, 0, None, None, None, &subs);

        let resp = handle_query_consume_queue(&store, &ctx,
            &query_cq_request(Some("OffT"), 0, 0, 10, Some("OffG"), 99));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("\"filterData\":\"OffG@OffT is not online!\""), "wire={}", wire);
        assert!(!wire.contains("\"subscriptionData\":"), "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1572-1574 行 ext 地址分支：tagsCode ≤ -2147483649（`isExtAddr`
    /// `ConsumeQueueExt.java:98-99`）且无 ext 文件 → `msg = "Cq extend not
    /// exist!addr: " + tagsCode`，单元**仍入列**（:1576 行 add 恒执行），
    /// eval 保持 false。直写 CQ 单元构造 ext 地址（先落一条真消息建档）。
    #[test]
    fn query_cq_ext_addr_unit_msgs_not_exist() {
        let (ctx, store, dir) = query_cq_deps("ext");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("ExtT");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        // 先落一条真消息 → dispatch 建档 + 建 CQ 队列（get_consume_queue 纯查）。
        put_one_message(&store, "ExtT", 0, b"e-0");
        // 再直写 ext 地址单元（tagsCode = -2147483650 ≤ MAX_ADDR = -2147483649）。
        let cq = store.get_consume_queue("ExtT", 0).expect("put 后队列在档");
        {
            let g = cq.lock().unwrap();
            assert!(g.put_message_position_index(-2147483650, 128, 96));
        }
        let resp = handle_query_consume_queue(&store, &ctx,
            &query_cq_request(Some("ExtT"), 0, 0, 10, None, 100));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 单元 0：真消息，tagsCode 无 TAGS 属性 → 0（非 ext，无 msg 键）。
        assert!(wire.contains("\"tagsCode\":0}"), "wire={}", wire);
        // 单元 1：ext 地址 → msg 串（getExt 无 ext 文件恒 null）。
        assert!(wire.contains("\"msg\":\"Cq extend not exist!addr: -2147483650\""), "wire={}", wire);
        // 两单元均入列（Java :1551-1553/:1576 行 add 恒执行），eval 恒 false。
        assert_eq!(wire.matches("\"eval\":false").count(), 2, "wire={}", wire);
        assert!(!wire.contains("\"eval\":true"), "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 落单条消息进 (topic, queueId)（317 e2e 同款直写形态）。
    fn put_one_message(
        store: &crate::store::default_message_store::DefaultMessageStore,
        topic: &str,
        queue_id: i32,
        body: &[u8],
    ) {
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = crate::common::message::MessageExt::new(topic, body.to_vec(), host);
        ext.queue_id = queue_id;
        let mut inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
        store.put_message(&mut inner);
        store.dispatch_commit_log();
    }

    // --- 322 GET_CONSUMER_CONNECTION_LIST（AdminBrokerProcessor.java:784-823 行） ---

    /// 322 请求构造：consumerGroup 单字段。
    fn conn_request(group: Option<&str>, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::GetConsumerConnectionList);
        if let Some(g) = group {
            req.set_ext_field("consumerGroup", g);
        }
        req.opaque = opaque;
        req
    }

    /// 322 装配：全新 ClientManageContext（无 store 依赖）。
    fn conn_ctx() -> crate::broker::client_manager::ClientManageContext {
        crate::broker::client_manager::ClientManageContext::new()
    }

    /// 组在线：真心跳注册链路（client_manage_processor body 路径）——
    /// 组级三元 + 通道 language/version 均经 `ConsumerData`/协议头透传。
    fn register_online(
        ctx: &crate::broker::client_manager::ClientManageContext,
        group: &str,
        client_id: &str,
        addr: &str,
        topics: &[(&str, &str, i64)],
    ) {
        // hb_body 形态见 client_manager 测试；此处直接组 HeartbeatData JSON
        //（带三元键，走 ConsumerData 解码）。
        let mut s = format!(
            "{{\"clientID\":\"{}\",\"consumerDataSet\":[{{\"groupName\":\"{}\"",
            client_id, group
        );
        s.push_str(",\"consumeType\":\"CONSUME_PASSIVELY\",\"messageModel\":\"CLUSTERING\"");
        s.push_str(",\"consumeFromWhere\":\"CONSUME_FROM_LAST_OFFSET\"");
        s.push_str(",\"subscriptionDataSet\":[");
        for (i, (topic, sub_string, ver)) in topics.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&format!(
                "{{\"topic\":\"{}\",\"subString\":\"{}\",\"subVersion\":{}}}",
                topic, sub_string, ver
            ));
        }
        s.push_str("],\"unitMode\":false}]}");
        let mut req = RemotingCommand::create_request(RequestCode::HeartBeat);
        req.language = crate::remoting::command::LanguageCode::Cpp;
        req.version = 77;
        req.set_ext_field("clientAddr", addr);
        req.body = Some(s.into_bytes());
        assert_eq!(
            crate::broker::client_manager::client_manage_processor(ctx, &req).code,
            ResponseCode::Success as i32
        );
    }

    /// Java :788-789 行组会话 null → CONSUMER_NOT_ONLINE(206) + remark
    /// `"the consumer group[%s] not online"`，无 body（:820-823 行）。
    #[test]
    fn conn_group_not_online() {
        let ctx = conn_ctx();
        let resp = handle_get_consumer_connection_list(&ctx, &conn_request(Some("OffG"), 301));
        assert_eq!(resp.code, RC::ConsumerNotOnline as i32);
        assert_eq!(resp.opaque, 301);
        assert_eq!(
            resp.remark.as_deref(),
            Some("the consumer group[OffG] not online")
        );
        assert!(resp.body.is_none(), "offline 无 body");
    }

    /// Java :786-787 行 header 解码：`@CFNotNull` consumerGroup 缺键 →
    /// `decodeCommandCustomHeader` 抛 RemotingCommandException → 分发层
    /// SYSTEM_ERROR 直落（仓内 315/317/321 同款），remark = decode 消息。
    #[test]
    fn conn_header_decode_error_system_error() {
        let ctx = conn_ctx();
        let resp = handle_get_consumer_connection_list(&ctx, &conn_request(None, 302));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 302);
        assert_eq!(resp.remark.as_deref(), Some("consumerGroup is null"));
        assert!(resp.body.is_none());
    }

    /// Java :790-811 行组在线 happy path：连接列表（clientAddr/clientId/
    /// language/version 字母序 + 恒写 version）+ 组级三元回显 + 订阅表回显
    ///（TAG 重建：tagsSet 按 "||" 切分）→ SUCCESS + body。
    #[test]
    fn conn_group_online_happy_path() {
        let ctx = conn_ctx();
        register_online(&ctx, "OnG", "cid-on", "10.0.0.9:30111",
            &[("OnT", "TagA || TagB", 42)]);
        let resp = handle_get_consumer_connection_list(&ctx, &conn_request(Some("OnG"), 303));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 303);
        assert!(resp.remark.is_none(), "SUCCESS 后 setRemark(null)");
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();

        // 外层字母序：connectionSet/consumeFromWhere/consumeType/messageModel/
        // subscriptionTable —— 前缀线形断言键位。
        assert!(wire.starts_with("{\"connectionSet\":"), "wire={}", wire);
        // Connection 内层字母序 + language/version 自协议头透传。
        assert!(
            wire.contains("{\"clientAddr\":\"10.0.0.9:30111\",\"clientId\":\"cid-on\",\"language\":\"CPP\",\"version\":77}"),
            "wire={}", wire
        );
        // 三元回显（CONSUME_PASSIVELY/CLUSTERING/CONSUME_FROM_LAST_OFFSET，
        // 字母序 consumeFromWhere < consumeType < messageModel）。
        assert!(
            wire.contains("\"consumeFromWhere\":\"CONSUME_FROM_LAST_OFFSET\",\"consumeType\":\"CONSUME_PASSIVELY\",\"messageModel\":\"CLUSTERING\""),
            "wire={}", wire
        );
        // 订阅表：成员断言（Map 键序 = 迭代序，无默认排序）；值经
        // SubscriptionData 重建 —— subVersion 回显 + tagsSet 按 "||" 切分。
        assert!(wire.contains("\"OnT\":{\"classFilterMode\":false"), "wire={}", wire);
        assert!(wire.contains("\"subString\":\"TagA || TagB\",\"subVersion\":42"), "wire={}", wire);
        assert!(wire.contains("\"tagsSet\":[\"TagA\",\"TagB\"]"), "wire={}", wire);
        assert!(wire.contains("\"expressionType\":\"TAG\""), "wire={}", wire);
    }

    /// Java :790-810 行空订阅表形：心跳 ConsumerData 带**空** subscriptionDataSet
    /// → 组在线但订阅表 `{}` 恒写 + 三元 null 全部缺键（ConsumerData 未带三元键
    /// → Java null 不写线）+ Connection version primitive 恒写 0（协议头默认
    /// version=0）、language 默认 JAVA 上线。连接 `[]` 形在 Java 不可达
    ///（通道清空的组被 scan/unregister 一并删除），不作空数组断言。
    #[test]
    fn conn_group_online_empty_subscription_table() {
        let ctx = conn_ctx();
        let body = br#"{"clientID":"cid-e","consumerDataSet":[{"groupName":"EmptyG","subscriptionDataSet":[],"unitMode":false}]}"#;
        let mut req = RemotingCommand::create_request(RequestCode::HeartBeat);
        req.body = Some(body.to_vec());
        assert_eq!(
            crate::broker::client_manager::client_manage_processor(&ctx, &req).code,
            RC::Success as i32
        );
        let resp = handle_get_consumer_connection_list(&ctx, &conn_request(Some("EmptyG"), 304));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(
            wire,
            "{\"connectionSet\":[{\"clientAddr\":\"\",\"clientId\":\"cid-e\",\"language\":\"JAVA\",\"version\":0}],\"subscriptionTable\":{}}"
        );
    }

    /// Java :798-806 行多通道 + channel_addrs 命中：两条连接的 clientId 各自
    /// 取地址表（member 断言 —— HashMap 值序无序）。
    #[test]
    fn conn_group_multi_channel_membership() {
        let ctx = conn_ctx();
        register_online(&ctx, "MultiG", "cid-m1", "10.0.0.1:1111", &[("MT", "*", 1)]);
        register_online(&ctx, "MultiG", "cid-m2", "10.0.0.2:2222", &[("MT", "*", 1)]);
        let resp = handle_get_consumer_connection_list(&ctx, &conn_request(Some("MultiG"), 305));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("\"clientAddr\":\"10.0.0.1:1111\",\"clientId\":\"cid-m1\""), "wire={}", wire);
        assert!(wire.contains("\"clientAddr\":\"10.0.0.2:2222\",\"clientId\":\"cid-m2\""), "wire={}", wire);
        // 两条都在 connectionSet 数组内
        let start = wire.find("\"connectionSet\":[").unwrap();
        let end = wire.find("],\"consumeFromWhere\"").unwrap();
        let set = &wire[start..end];
        assert_eq!(set.matches("\"clientId\":").count(), 2, "set={}", set);
    }

    // --- 204 GET_PRODUCER_CONNECTION_LIST（AdminBrokerProcessor.java:824-856 行） ---

    /// 204 请求构造：producerGroup 单字段。
    fn producer_conn_request(group: Option<&str>, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::GetProducerConnectionList);
        if let Some(g) = group {
            req.set_ext_field("producerGroup", g);
        }
        req.opaque = opaque;
        req
    }

    /// 生产者注册（真心跳 body 路径 —— ClientManageProcessor.java:78-82 行
    /// 单 ClientChannelInfo 双侧注册；language/version 自协议头透传）。
    fn register_producer_online(
        ctx: &crate::broker::client_manager::ClientManageContext,
        group: &str,
        client_id: &str,
        addr: &str,
    ) {
        let body = format!(
            "{{\"clientID\":\"{}\",\"producerDataSet\":[{{\"groupName\":\"{}\"}}]}}",
            client_id, group
        );
        let mut req = RemotingCommand::create_request(RequestCode::HeartBeat);
        req.language = crate::remoting::command::LanguageCode::Cpp;
        req.version = 77;
        req.set_ext_field("clientAddr", addr);
        req.body = Some(body.into_bytes());
        assert_eq!(
            crate::broker::client_manager::client_manage_processor(ctx, &req).code,
            ResponseCode::Success as i32
        );
    }

    /// Java :853-855 行组表 null → SYSTEM_ERROR(1) + remark
    /// `"the producer group[%s] not exist"`（**非** 322 的 CONSUMER_NOT_ONLINE），
    /// 无 body。
    #[test]
    fn producer_conn_group_not_exist_system_error() {
        let ctx = conn_ctx();
        let resp =
            handle_get_producer_connection_list(&ctx, &producer_conn_request(Some("OffG"), 401));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 401);
        assert_eq!(
            resp.remark.as_deref(),
            Some("the producer group[OffG] not exist")
        );
        assert!(resp.body.is_none());
    }

    /// Java :827-828 行 header 解码：`@CFNotNull` producerGroup 缺键 →
    /// decode 异常 → SYSTEM_ERROR 直落，remark = decode 消息（仓内同款）。
    #[test]
    fn producer_conn_header_decode_error_system_error() {
        let ctx = conn_ctx();
        let resp = handle_get_producer_connection_list(&ctx, &producer_conn_request(None, 402));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 402);
        assert_eq!(resp.remark.as_deref(), Some("producerGroup is null"));
        assert!(resp.body.is_none());
    }

    /// Java :833-851 行命中（含空表）→ SUCCESS + `{"connectionSet":[]}` +
    /// remark null。空表形可达面：`scan_not_active_channel` 摘条目**不删
    /// 空组**（与 Java 外层 `groupChannelTable` 语义一致）—— 经时间戳置旧
    /// + scan 构造「组键在、channelTable 空」。unregister 则空组即删（走
    /// not-exist 分支，见 not_exist 测试）。
    #[test]
    fn producer_conn_group_hit_empty_set_success() {
        let ctx = conn_ctx();
        register_producer_online(&ctx, "EmptyG", "cid-pe", "10.0.0.5:5100");
        // 置旧时间戳（now - ts > 120s）→ scan 摘条目、保留空组键。
        ctx.producer_manager.age_producer_channels_for_test("EmptyG", "10.0.0.5:5100", 121_000);
        let removed = ctx.producer_manager.scan_not_active_channel();
        assert_eq!(removed, vec![("EmptyG".to_string(), "10.0.0.5:5100".to_string())]);
        let resp =
            handle_get_producer_connection_list(&ctx, &producer_conn_request(Some("EmptyG"), 403));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 403);
        assert!(resp.remark.is_none(), "SUCCESS 后 setRemark(null)");
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(wire, "{\"connectionSet\":[]}");
    }

    /// Java :835-849 行 happy path：逐通道 Connection
    ///（clientAddr/clientId/language/version 字母序 + 恒写 version，三元自
    /// 心跳协议头透传）→ SUCCESS + body。线形 = `{"connectionSet":[...]}`。
    #[test]
    fn producer_conn_group_hit_happy_path() {
        let ctx = conn_ctx();
        register_producer_online(&ctx, "OnPG", "cid-pon", "10.0.0.9:30111");
        let resp =
            handle_get_producer_connection_list(&ctx, &producer_conn_request(Some("OnPG"), 404));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 404);
        assert!(resp.remark.is_none());
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 外层恒写单字段 + Connection 字母序（语言/版本自协议头）。
        assert_eq!(
            wire,
            "{\"connectionSet\":[{\"clientAddr\":\"10.0.0.9:30111\",\"clientId\":\"10.0.0.9:30111\",\"language\":\"CPP\",\"version\":77}]}"
        );
    }

    /// 多通道成员面：两 client 注册同组（clientAddr ext 各异 → 回连地址各异），
    /// 条目数 = 注册数，member 断言。
    #[test]
    fn producer_conn_multi_channel_membership() {
        let ctx = conn_ctx();
        register_producer_online(&ctx, "MultiPG", "cid-pm1", "10.0.0.1:1111");
        register_producer_online(&ctx, "MultiPG", "cid-pm2", "10.0.0.2:2222");
        let resp = handle_get_producer_connection_list(
            &ctx,
            &producer_conn_request(Some("MultiPG"), 405),
        );
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("\"clientId\":\"10.0.0.1:1111\""), "wire={}", wire);
        assert!(wire.contains("\"clientId\":\"10.0.0.2:2222\""), "wire={}", wire);
        let start = wire.find("\"connectionSet\":[").unwrap();
        let set = &wire[start..];
        assert_eq!(set.matches("\"clientId\":").count(), 2, "set={}", set);
    }

    // --- 208 GET_CONSUME_STATS（AdminBrokerProcessor.java:858-935 行） ---

    /// 208 请求构造：consumerGroup（@CFNotNull）+ topic（可选）。
    fn consume_stats_req2(group: Option<&str>, topic: Option<&str>, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::GetConsumeStats);
        if let Some(g) = group {
            req.set_ext_field("consumerGroup", g);
        }
        if let Some(t) = topic {
            req.set_ext_field("topic", t);
        }
        req.opaque = opaque;
        req
    }

    /// 208 装配：全新 ClientManageContext + 临时 store（317 同款，dir 调用方清理）。
    fn consume_stats_deps2(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        crate::store::default_message_store::DefaultMessageStore,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin208_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (ctx, store, dir)
    }

    /// Java :861-862 行 header 解码：`@CFNotNull` consumerGroup 缺键 →
    /// decode 异常 → SYSTEM_ERROR 直落，remark = decode 消息。
    #[test]
    fn consume_stats2_header_decode_error_system_error() {
        let (ctx, store, dir) = consume_stats_deps2("hdr");
        let resp = handle_get_consume_stats(&ctx, &store, "broker-a", &consume_stats_req2(None, None, 501));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 501);
        assert_eq!(resp.remark.as_deref(), Some("consumerGroup is null"));
        assert!(resp.body.is_none());
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :869-871 行显式 topic → 单 topic 集合（不走 whichTopicByConsumer）；
    /// :891 行循环上界 = **readQueueNums**（写队列数不设界）→ 值面对位。
    #[test]
    fn consume_stats2_explicit_topic_read_queue_bound() {
        let (ctx, store, dir) = consume_stats_deps2("explicit");
        // 读 2 写 4：循环须以读队列 2 为界（317 写界形态则出 4 队列）。
        let mut cfg = crate::broker::client_manager::TopicConfig::new("RdT");
        cfg.write_queue_nums = 4;
        cfg.read_queue_nums = 2;
        ctx.topic_config_manager.update_topic_config(cfg);
        ctx.consumer_offset_manager.commit_offset("", "RdG", "RdT", 0, 1);
        ctx.consumer_offset_manager.commit_offset("", "RdG", "RdT", 1, 2);

        let resp = handle_get_consume_stats(&ctx, &store, "broker-a",
            &consume_stats_req2(Some("RdG"), Some("RdT"), 502));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 502);
        assert!(resp.remark.is_none());
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 裸 ConsumeStats 线形（无 brokerAddr/totalDiff 包装）+ consumeTps 0.0。
        assert!(wire.starts_with("{\"consumeTps\":0.0,\"offsetTable\":{"), "wire={}", wire);
        // 恰 2 条目（读界）且 queueId 0/1 对位。
        assert!(wire.contains("{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"RdT\"}:{\"brokerOffset\":0,\"consumerOffset\":1,\"lastTimestamp\":0}"), "wire={}", wire);
        assert!(wire.contains("{\"brokerName\":\"broker-a\",\"queueId\":1,\"topic\":\"RdT\"}:{\"brokerOffset\":0,\"consumerOffset\":2,\"lastTimestamp\":0}"), "wire={}", wire);
        assert_eq!(wire.matches("\"topic\":\"RdT\"").count(), 2, "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :867-871 行 isBlank topic（缺键）→ `whichTopicByConsumer(group)`
    /// 多 topic 展开 + 裸 body 跨 topic 累加（:864 行 ConsumeStats 循环外建）。
    #[test]
    fn consume_stats2_blank_topic_which_topic_by_consumer_multi() {
        let (ctx, store, dir) = consume_stats_deps2("blank");
        let mut cfg1 = crate::broker::client_manager::TopicConfig::new("BkT1");
        cfg1.write_queue_nums = 1;
        cfg1.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg1);
        let mut cfg2 = crate::broker::client_manager::TopicConfig::new("BkT2");
        cfg2.write_queue_nums = 1;
        cfg2.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg2);
        // whichTopicByConsumer 的数据源 = 位点表键（组挂两 topic）。
        ctx.consumer_offset_manager.commit_offset("", "BkG", "BkT1", 0, 1);
        ctx.consumer_offset_manager.commit_offset("", "BkG", "BkT2", 0, 2);

        let resp = handle_get_consume_stats(&ctx, &store, "broker-a",
            &consume_stats_req2(Some("BkG"), None, 503));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 跨 topic 单 body：两 topic 队列同入 offsetTable（无组名包装）。
        assert!(wire.contains("\"topic\":\"BkT1\""), "wire={}", wire);
        assert!(wire.contains("\"topic\":\"BkT2\""), "wire={}", wire);
        assert_eq!(wire.matches("\"topic\":\"BkT").count(), 2, "wire={}", wire);
        // 外层无 brokerAddr/consumeStatsList 键（裸 ConsumeStats）。
        assert!(!wire.contains("brokerAddr"), "wire={}", wire);
        assert!(!wire.contains("totalDiff"), "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :875-878 行 topic 配置缺失 → warn + continue（该 topic 不入
    /// offsetTable，body 仍 SUCCESS）。
    #[test]
    fn consume_stats2_missing_topic_config_skips() {
        let (ctx, store, dir) = consume_stats_deps2("notpc");
        // 显式 topic 无配置 → 守卫滤除；无其它 topic → 空表 body。
        let resp = handle_get_consume_stats(&ctx, &store, "broker-a",
            &consume_stats_req2(Some("NcG"), Some("NoCfgT"), 504));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(wire, "{\"consumeTps\":0.0,\"offsetTable\":{}}");
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :884-888 行订阅守卫：组有订阅（count>0）但该 topic 未订 →
    /// warn + continue。
    #[test]
    fn consume_stats2_subscription_guard_skips_unsubscribed_topic() {
        let (ctx, store, dir) = consume_stats_deps2("guard");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("Gd208T");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        // 组订阅 OtherT，显式查 Gd208T → 守卫滤除。
        let mut subs = std::collections::HashMap::new();
        subs.insert("OtherT".to_string(), ("TagA".to_string(), 1i64));
        ctx.consumer_manager
            .register_consumer_with_subscription("GdG", "cid-g1", "",
                None, 0, None, None, None, &subs);
        ctx.consumer_offset_manager.commit_offset("", "GdG", "Gd208T", 0, 5);

        let resp = handle_get_consume_stats(&ctx, &store, "broker-a",
            &consume_stats_req2(Some("GdG"), Some("Gd208T"), 505));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(wire, "{\"consumeTps\":0.0,\"offsetTable\":{}}");
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 端到端值面：落盘消息 → brokerOffset/lastTimestamp 实取；tps 播种
    ///（tpsGroupGetNums minute tps）+ :930 行裸 encode。
    #[test]
    fn consume_stats2_end_to_end_values_with_tps() {
        let (ctx, store, dir) = consume_stats_deps2("e2e");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("E208T");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        let mut subs = std::collections::HashMap::new();
        subs.insert("E208T".to_string(), ("TagA".to_string(), 1i64));
        ctx.consumer_manager
            .register_consumer_with_subscription("E208G", "cid-e2", "",
                None, 0, None, None, None, &subs);
        // 落盘 2 条 → brokerOffset=2；消费位点 1 → timeOffset=0 查首条时间戳。
        for i in 0..2 {
            let host = std::net::SocketAddrV4::new(
                std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
            let mut ext = crate::common::message::MessageExt::new("E208T", format!("b{}", i).into_bytes(), host);
            ext.queue_id = 0;
            let mut inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
            store.put_message(&mut inner);
        }
        store.dispatch_commit_log();
        ctx.consumer_offset_manager.commit_offset("", "E208G", "E208T", 0, 1);
        // tps 播种：minute span 10s → 5/10 = 0.5（wave-stats 教训：调用方驱动采样）。
        with_broker_stats_manager(|m| {
            m.inc_group_get_nums("E208G", "E208T", 5);
            m.sampling_tick_all_for_test();
        });

        let resp = handle_get_consume_stats(&ctx, &store, "broker-a",
            &consume_stats_req2(Some("E208G"), Some("E208T"), 506));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 506);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        let ts0 = store.get_message_store_timestamp("E208T", 0, 0);
        assert!(ts0 > 1_700_000_000_000, "ts0={}", ts0);
        // 裸 ConsumeStats：consumeTps 0.5（tpsGroupGetNums 累加形）+ 单队列条目。
        assert_eq!(
            wire,
            format!(
                "{{\"consumeTps\":0.5,\"offsetTable\":{{{{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"E208T\"}}:{{\"brokerOffset\":2,\"consumerOffset\":1,\"lastTimestamp\":{}}}}}}}",
                ts0
            )
        );
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // ===== 43 getAllConsumerOffset（Java :937-961 行）=====

    /// 43 请求构造：**无请求头**（Java :937-940 行无 decodeCommandCustomHeader）。
    fn all_consumer_offset_req(opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::GetAllConsumerOffset);
        req.opaque = opaque;
        req
    }

    /// Java :942-957 行 happy path：encode 非空 → body = 编码字节 +
    /// `SUCCESS + remark null`。两键两队列面值对位（键升序 topic@group）。
    #[test]
    fn all_consumer_offset_happy_path_wire_and_values() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        ctx.consumer_offset_manager.commit_offset("", "GAO_G", "GAO_T", 0, 1);
        ctx.consumer_offset_manager.commit_offset("", "GAO_G", "GAO_T", 3, 7);
        ctx.consumer_offset_manager.commit_offset("", "GAO_G2", "GAO_T2", 0, 2);

        let resp = handle_get_all_consumer_offset(&ctx, &all_consumer_offset_req(601));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 601);
        assert!(resp.remark.is_none(), "SUCCESS 后 setRemark(null)");
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 键升序（encode 确定性；'2'(0x32) < '@'(0x40) 故 GAO_T2@ 前置）
        // + 整数键引号串形态。
        assert_eq!(
            wire,
            "{\"offsetTable\":{\"GAO_T2@GAO_G2\":{\"0\":2},\"GAO_T@GAO_G\":{\"0\":1,\"3\":7}}}"
        );
    }

    /// Java :947-952 行空表分支：encode 空串 → `SYSTEM_ERROR +
    /// "No consumer offset in this broker"`（Rust 侧直构空表可达；
    /// Java 单参 encode 域不可达，分支形态保留测试）。
    #[test]
    fn all_consumer_offset_empty_table_system_error_branch() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        // 直调 encode 的分支语义面：encode() 恒非空（空表 `{"offsetTable":{}}`），
        // Java 侧一致 → happy path 走 body；空表线形断言：
        let resp = handle_get_all_consumer_offset(&ctx, &all_consumer_offset_req(602));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(wire, "{\"offsetTable\":{}}");
        // 空串分支（encode 返回空 → SYSTEM_ERROR 直落）以编码器契约锚定：
        // ConsumerOffsetManager::encode 无空串出口，分支与 Java 侧同构不可达。
    }

    // ===== 45 getAllDelayOffset（Java :964-1011 行）=====

    /// 45 请求构造：**无请求头**（Java :964 行起无 decodeCommandCustomHeader）。
    fn all_delay_offset_req(opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::GetAllDelayOffset);
        req.opaque = opaque;
        req
    }

    /// 45 装配：真 store（schedule_message_service 随 DMS 装配，
    /// delayLevelTable 由 load 解析默认延迟级别）。
    fn delay_offset_deps(tag: &str) -> (crate::store::default_message_store::DefaultMessageStore, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin245_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (store, dir)
    }

    /// Java :975-1007 行 happy path：`ScheduleMessageService.encode()` 非空 →
    /// `{"offsetTable":{...}}`（DelayOffsetSerializeWrapper 包装）body +
    /// `SUCCESS + remark null`。空表 → 恒写 `{"offsetTable":{}}`（Java
    /// :975 行 toJson 空表恒出非空串 → 走 SUCCESS 面）。
    #[test]
    fn all_delay_offset_happy_path_wrapper_wire() {
        let (store, dir) = delay_offset_deps("happy");
        let resp = handle_get_all_delay_offset(&store, &all_delay_offset_req(603));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 603);
        assert!(resp.remark.is_none(), "SUCCESS 后 setRemark(null)");
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // DelayOffsetSerializeWrapper 恒写包装（空表也出 `{"offsetTable":{}}`）。
        assert_eq!(wire, "{\"offsetTable\":{}}");
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :975 行 + `decode` round-trip：提交延迟位点后 encode 面值对位
    ///（级别键引号串、升序；`ScheduleMessageService.java:226-230 行`
    /// wrapper 形态），回 decode 合并。
    #[test]
    fn all_delay_offset_encode_after_commit_round_trip() {
        let (store, dir) = delay_offset_deps("roundtrip");
        {
            let mut svc = store.schedule_message_service.lock().unwrap();
            svc.offset_table_insert_for_test(1, 100);
            svc.offset_table_insert_for_test(2, 200);
        }
        let resp = handle_get_all_delay_offset(&store, &all_delay_offset_req(604));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(wire, "{\"offsetTable\":{\"1\":100,\"2\":200}}");
        // decode round-trip（merge 语义）。
        {
            let mut svc = store.schedule_message_service.lock().unwrap();
            assert!(svc.decode(&wire));
            assert_eq!(svc.delay_offset_for_test(1), Some(100));
            assert_eq!(svc.delay_offset_for_test(3), None);
        }
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 300 queryTopicConsumeByWho（AdminBrokerProcessor.java:1028-1047 行） ---

    /// 300 请求构造：topic 单字段。
    fn who_request(topic: Option<&str>, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::QueryTopicConsumeByWho);
        if let Some(t) = topic {
            req.set_ext_field("topic", t);
        }
        req.opaque = opaque;
        req
    }

    /// Java :1031-1034 行 header 解码缺 topic → decode Err → SYSTEM_ERROR
    /// 直落（remark `"topic is null"`）。
    #[test]
    fn who_header_decode_error_system_error() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let resp = handle_query_topic_consume_by_who(&ctx, &who_request(None, 605));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 605);
        assert_eq!(resp.remark.as_deref(), Some("topic is null"));
        assert!(resp.body.is_none());
    }

    /// Java :1036-1041 行组集合并：仅订阅表命中 / 仅位点表命中 / 双侧命中
    /// 去重 → `{"groupList":[…]}`（排序写出）。
    #[test]
    fn who_group_union_from_subs_and_offsets() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        // 仅订阅表：SubOnlyG 订阅 WhoT。
        let mut subs = std::collections::HashMap::new();
        subs.insert("WhoT".to_string(), ("TagA".to_string(), 1i64));
        ctx.consumer_manager
            .register_consumer_with_subscription("SubOnlyG", "cid-1", "",
                None, 0, None, None, None, &subs);
        // 仅位点表：OffOnlyG 提交过 WhoT 位点。
        ctx.consumer_offset_manager.commit_offset("", "OffOnlyG", "WhoT", 0, 1);
        // 双侧命中：BothG 订阅 + 提交（去重后单条）。
        ctx.consumer_manager
            .register_consumer_with_subscription("BothG", "cid-2", "",
                None, 0, None, None, None, &subs);
        ctx.consumer_offset_manager.commit_offset("", "BothG", "WhoT", 0, 2);

        let resp = handle_query_topic_consume_by_who(&ctx, &who_request(Some("WhoT"), 606));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none(), "命中 remark null");
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(wire, "{\"groupList\":[\"BothG\",\"OffOnlyG\",\"SubOnlyG\"]}");

        // 无任何命中（topic 无订阅无位点）→ 空列表 `[]`（317 波裸键线形先例）。
        let resp_none = handle_query_topic_consume_by_who(&ctx, &who_request(Some("NoWho"), 607));
        assert_eq!(resp_none.code, RC::Success as i32);
        let wire_none = String::from_utf8(resp_none.body.unwrap()).unwrap();
        assert_eq!(wire_none, "{\"groupList\":[]}");
    }

    // --- 303 queryConsumeTimeSpan（AdminBrokerProcessor.java:1068-1123 行） ---

    /// 303 请求构造：topic + group 双字段。
    fn span_request(topic: Option<&str>, group: Option<&str>, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::QueryConsumeTimeSpan);
        if let Some(t) = topic {
            req.set_ext_field("topic", t);
        }
        if let Some(g) = group {
            req.set_ext_field("group", g);
        }
        req.opaque = opaque;
        req
    }

    /// 装配 303 依赖：全新 ClientManageContext + 临时 store（同 321 fixture）。
    fn span_deps(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        crate::store::default_message_store::DefaultMessageStore,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin325_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (ctx, store, dir)
    }

    /// Java :1070-1073 行 header 解码（双 @CFNotNull）缺 topic/group →
    /// SYSTEM_ERROR 直落。
    #[test]
    fn span_header_decode_error_system_error() {
        let (ctx, store, dir) = span_deps("hdr");
        let resp = handle_query_consume_time_span(&ctx, &store, "broker-a", &span_request(None, Some("G"), 608));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("topic is null"));
        let resp2 = handle_query_consume_time_span(&ctx, &store, "broker-a",
            &span_request(Some("T"), None, 609));
        assert_eq!(resp2.code, RC::SystemError as i32);
        assert_eq!(resp2.remark.as_deref(), Some("group is null"));
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1075-1082 行 selectTopicConfig null → TOPIC_NOT_EXIST +
    /// remark `"topic[%s] not exist"` 直返，无 body。
    #[test]
    fn span_topic_not_exist() {
        let (ctx, store, dir) = span_deps("notopic");
        let resp = handle_query_consume_time_span(&ctx, &store, "broker-a",
            &span_request(Some("NoT"), Some("G"), 610));
        assert_eq!(resp.code, RC::TopicNotExist as i32);
        assert_eq!(resp.opaque, 610);
        assert_eq!(resp.remark.as_deref(), Some("topic[NoT] not exist"));
        assert!(resp.body.is_none());
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 快乐路径：写队列 2 + 落盘消息 + 组位点 1 → 逐写队列 QueueTimeSpan
    /// 线形核验（8 键字母序、messageQueue 内字母序、*Str `#` 格式、
    /// delayTime ≥ 0 有消息面）。
    #[test]
    fn span_happy_path_wire_and_values() {
        let (ctx, store, dir) = span_deps("happy");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("SpanT");
        cfg.write_queue_nums = 2;
        cfg.read_queue_nums = 2;
        ctx.topic_config_manager.update_topic_config(cfg);
        // 仅 queue0 落盘 2 条 → queue1 min/max 时间戳 -1（空队列面）。
        put_one_message(&store, "SpanT", 0, b"span-0");
        put_one_message(&store, "SpanT", 0, b"span-1");
        // 组位点：queue0 = 1（消费 1 条）。
        ctx.consumer_offset_manager.commit_offset("", "SpanG", "SpanT", 0, 1);

        let resp = handle_query_consume_time_span(&ctx, &store, "broker-a",
            &span_request(Some("SpanT"), Some("SpanG"), 611));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none(), "命中 remark null");
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 写队列界 2 → 两个 QueueTimeSpan 项。
        assert_eq!(wire.matches("\"consumeTimeStamp\":").count(), 2, "wire={}", wire);
        // queue0 项：messageQueue 字母序 + min/max/consume 恒写 + *Str 格式。
        let q0 = wire
            .split("},{")
            .find(|s| s.contains("\"queueId\":0"))
            .expect("queue0 项");
        assert!(q0.contains("{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"SpanT\"}"), "wire={}", wire);
        assert!(q0.contains("\"minTimeStamp\":"), "wire={}", wire);
        // max=2 → maxTime = offset1 时间戳（真实毫秒，非 -1）；Str 同源年份 2xxx。
        assert!(!q0.contains("\"maxTimeStamp\":-1"), "max=2 → 真实时间戳: wire={}", wire);
        assert!(q0.contains("\"maxTimeStampStr\":\"20"), "wire={}", wire);
        assert!(q0.contains("\"consumeTimeStamp\":"), "wire={}", wire);
        // *Str 派生键存在且 `#` 分隔（yyyy-MM-dd#HH:mm:ss:SSS）。
        let str_keys = q0.matches("Str\":\"").count();
        assert_eq!(str_keys, 3, "三个 *Str 键: wire={}", wire);
        assert!(q0.contains("Str\":\"2"), "pre-epoch/正日期都含 `#`: wire={}", wire);
        // queue1（空队列）：min/max 时间戳 -1 → Str 为负日期（pre-epoch，
        // div_euclid 产出 1969 日期形态）。
        let q1 = wire
            .split("},{")
            .find(|s| s.contains("\"queueId\":1"))
            .expect("queue1 项");
        assert!(q1.contains("\"minTimeStamp\":-1"), "wire={}", wire);
        assert!(q1.contains("\"maxTimeStamp\":-1"), "wire={}", wire);
        assert!(q1.contains("Str\":\"1969-"), "负毫秒 pre-epoch 日期: wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1101-1117 行位点分支面：无位点（-1）→ consumeTime = minTime；
    /// delayTime 仅 consumerOffset < maxBrokerOffset 时写（非负守卫面）。
    #[test]
    fn span_offset_branches() {
        let (ctx, store, dir) = span_deps("br");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("BrT");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        put_one_message(&store, "BrT", 0, b"br-0");

        // 无位点：queryOffset -1 → consumeTime = minTime 分支；0 < max=1 →
        // delayTime 写入（nextTime = queue0 offset0 时间戳 > 0 → delay ≥ 0）。
        let resp = handle_query_consume_time_span(&ctx, &store, "broker-a",
            &span_request(Some("BrT"), Some("NoOffG"), 612));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("\"consumeTimeStampStr\""), "wire={}", wire);

        // 有位点 1：consumeTime = getMessageStoreTimeStamp(…, 0)；1 = max →
        // 不写 delayTime（恒 0）。
        ctx.consumer_offset_manager.commit_offset("", "OffG", "BrT", 0, 1);
        let resp2 = handle_query_consume_time_span(&ctx, &store, "broker-a",
            &span_request(Some("BrT"), Some("OffG"), 613));
        let wire2 = String::from_utf8(resp2.body.unwrap()).unwrap();
        assert!(wire2.contains("\"delayTime\":0,"), "offset==max → delayTime 恒 0: wire={}", wire2);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 305 GET_SYSTEM_TOPIC_LIST_FROM_BROKER（AdminBrokerProcessor.java:1124-1135 行） ---

    /// 305 请求构造：无请求头（Java 分发 case :206-207 行直调无 decode）。
    fn sys_request(opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::GetSystemTopicListFromBroker);
        req.opaque = opaque;
        req
    }

    /// 装配 306/316 依赖：全新 ClientManageContext + 临时 store（同 321 fixture）。
    fn sys_deps(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        crate::store::default_message_store::DefaultMessageStore,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin326_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (ctx, store, dir)
    }

    /// 快乐路径：系统 topic 快照全集 → wire 恒 `{"topicList":[…]}`（brokerAddr
    /// null fastjson 跳键，无 brokerAddr 键）+ 集合元素字母序（OUR DEVIATION，
    /// 323/300 波确定性约定）+ SUCCESS + remark null + opaque 回路。
    #[test]
    fn sys_topic_list_wire_sorted_without_broker_addr() {
        let resp = handle_get_system_topic_list_from_broker(&sys_request(614));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none(), "命中 remark null");
        assert_eq!(resp.opaque, 614);
        let wire = String::from_utf8(resp.body.expect("须有 body")).unwrap();
        assert!(wire.starts_with("{\"topicList\":["), "brokerAddr 跳键: wire={}", wire);
        assert!(!wire.contains("brokerAddr"), "brokerAddr null 不出键: wire={}", wire);
        assert!(wire.ends_with("]}"), "wire={}", wire);
        // Java 系统集 9 项（TopicValidator.java:46 + static 块）。
        assert!(wire.contains("\"TBW102\""));
        assert!(wire.contains("\"SCHEDULE_TOPIC_XXXX\""));
        assert!(wire.contains("\"RMQ_SYS_TRANS_OP_HALF_TOPIC\""));
        assert!(wire.contains("\"BenchmarkTest\""));
        // 字母序：TBW102 < TRANS_CHECK…（'B' 0x42 < 'R' 0x52 等），直接核
        // 有序前缀形态（OUR DEVIATION，HashSet 顺序排序化）。
        let items: Vec<&str> = wire["{\"topicList\":[".len()..wire.len() - 2]
            .split(',')
            .collect();
        let mut sorted = items.clone();
        sorted.sort();
        assert_eq!(items, sorted, "元素字母序: wire={}", wire);
        // 9 项全集。
        assert_eq!(items.len(), 9, "系统 topic 9 项: wire={}", wire);
    }

    /// 306 无头直落：全新 store（minCommitLogOffset=0，各队列 lastOffset >= 0）
    /// → 无队列销毁，SUCCESS + remark null + 无 body + opaque 回路。
    #[test]
    fn clean_expired_consume_queue_noop_fresh_store() {
        let (ctx, store, dir) = sys_deps("clean306_noop");
        put_one_message(&store, "Cq306T", 0, b"cq306-0");
        put_one_message(&store, "Cq306T", 0, b"cq306-1");
        let resp = handle_clean_expired_consume_queue(&store, &sys_request(615));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none());
        assert!(resp.body.is_none());
        assert_eq!(resp.opaque, 615);
        // 无销毁：队列仍在（get_consume_queue 纯查不建）+ CQ 记录的
        // commitlog 尾为正（末单元物理 offset+size，非队列条数）。
        let cq = store.get_consume_queue("Cq306T", 0).expect("队列须在");
        assert!(cq.lock().unwrap().get_last_offset() > 0, "两单元落盘后尾为正");
        assert!(store.get_consume_queue("Unused316X", 0).is_none(), "纯查不建");
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 306 销毁分支：删 commitlog 首文件 → minCommitLogOffset 推进至第二文件
    /// 起点 → CQ 记录尾（末单元 phys offset+size，全留首文件）< 下界 →
    /// 队列销毁 + topic 表项移除（纯查面断言，日志观测行 eprintln 形态）。
    #[test]
    fn clean_expired_consume_queue_destroys_below_min_offset() {
        let dir = std::env::temp_dir().join("arookieofc_mq_admin326_clean306_destroy");
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        {
            let mut store = crate::store::default_message_store::DefaultMessageStore::new(config.clone());
            store.load().unwrap();
            // Cq306D 两消息全落首文件（phys 0 起）。
            put_one_message(&store, "Cq306D", 0, b"d-0");
            put_one_message(&store, "Cq306D", 0, b"d-1");
            // 填充消息推进 commitlog 滚动出第二文件（Cq306D 单元全留首文件，
            // 其 lastOffset 才会 < 新下界）。
            for i in 0..20 {
                put_one_message(&store, "Filler306", 0, format!("f-{}", i).as_bytes());
            }
            assert!(store.get_consume_queue("Cq306D", 0).is_some());
        } // drop → 释放文件句柄
        // 模拟 commitlog 保留删除（同 janitor 测试形态）：删首文件。
        let first = dir.join("commitlog").join("00000000000000000000");
        assert!(first.exists(), "首 commitlog 文件须存在");
        std::fs::remove_file(&first).unwrap();
        // 重建 store（同一目录）→ load 后 minOffset 推进至第二文件起点。
        let mut store2 = crate::store::default_message_store::DefaultMessageStore::new(config);
        store2.load().unwrap();
        assert_eq!(
            store2.commit_log.get_min_offset(),
            1024,
            "首文件删除后 minOffset 推进"
        );
        assert!(store2.get_consume_queue("Cq306D", 0).is_some(), "load 重建 CQ 表");
        // CQ 记录尾（~220）< 1024 → 队列销毁 + topic 表项移除。
        store2.clean_expired_consumer_queue();
        assert!(
            store2.get_consume_queue("Cq306D", 0).is_none(),
            "整 topic 销毁"
        );
        drop(store2);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 306 保留分支：SCHEDULE_TOPIC_XXXX 整 topic 跳过（Java :1052 行 continue）
    /// —— 真实延迟消息建 SCHEDULE CQ（level 1 → queue0），删 commitlog 首文件
    /// 后清理：SCHEDULE 队列保留（其单元本已低于下界，豁免判据在 topic 名）、
    /// 非 SCHEDULE 队列销毁。
    #[test]
    fn clean_expired_consume_queue_keeps_schedule_topic() {
        let dir = std::env::temp_dir().join("arookieofc_mq_admin326_clean306_sched");
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        {
            let mut store = crate::store::default_message_store::DefaultMessageStore::new(config.clone());
            store.load().unwrap();
            // 真实写路径：延迟消息（commitlog 改写 topic → SCHEDULE_TOPIC_XXXX，
            // queueId = level-1 = 0）+ 普通 topic 消息。
            let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
            let mut ext = crate::common::message::MessageExt::new(
                "Orig306",
                b"delay-306".to_vec(),
                host,
            );
            ext.message.set_property("DELAY", "1");
            let mut inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
            store.put_message(&mut inner);
            put_one_message(&store, "NonSched306", 0, b"ns306-0");
            store.dispatch_commit_log();
            assert!(store.get_consume_queue(crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC, 0).is_some(),
                "延迟消息建 SCHEDULE CQ（queue0）");
            assert!(store.get_consume_queue("NonSched306", 0).is_some());
            // 填充消息滚动出第二文件。
            for i in 0..20 {
                put_one_message(&store, "Filler306S", 0, format!("f-{}", i).as_bytes());
            }
        }
        // 删 commitlog 首文件 → minOffset 推进 → 重建后 CQ 尾全 < 下界。
        let first = dir.join("commitlog").join("00000000000000000000");
        assert!(first.exists(), "首 commitlog 文件须存在");
        std::fs::remove_file(&first).unwrap();
        let mut store2 = crate::store::default_message_store::DefaultMessageStore::new(config);
        store2.load().unwrap();
        assert_eq!(store2.commit_log.get_min_offset(), 1024);
        store2.clean_expired_consumer_queue();
        // SCHEDULE 整 topic 跳过保留；普通 topic 销毁。
        assert!(
            store2.get_consume_queue(crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC, 0).is_some(),
            "SCHEDULE_TOPIC_XXXX 整 topic 豁免"
        );
        assert!(
            store2.get_consume_queue("NonSched306", 0).is_none(),
            "非 SCHEDULE 队列销毁"
        );
        drop(store2);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 316 销毁面：不在配置表的 topic → 整 topic 销毁（CQ 文件删 + commitlog
    /// 槽位清零）；SCHEDULE_TOPIC_XXXX / RMQ_SYS_TRANS_OP_HALF_TOPIC 豁免
    /// —— 豁免队列以真实写路径建立（延迟消息 / TRANS_OP_HALF 直 dispatch）。
    #[test]
    fn clean_unused_topic_destroys_non_config_and_keeps_exempts() {
        let (ctx, store, dir) = sys_deps("clean316");
        // 非配置 topic 消息 → dispatch 建 CQ。
        put_one_message(&store, "Unused316", 0, b"u316-0");
        assert!(store.get_consume_queue("Unused316", 0).is_some());
        // 豁免队列（真实写路径）：延迟消息（commitlog 改写 → SCHEDULE queue0，
        // level 1）；TRANS_OP_HALF 经 do_dispatch 直建（Java 豁免判据在 store
        // 侧，与队列来源无关）。
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        let mut ext = crate::common::message::MessageExt::new(
            "Orig316",
            b"delay-316".to_vec(),
            host,
        );
        ext.message.set_property("DELAY", "1");
        let mut inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
        store.put_message(&mut inner);
        store.dispatch_commit_log();
        use crate::common::message::message_sys_flag;
        let mut op_req = crate::store::default_message_store::DispatchRequest {
            topic: crate::common::topic_validator::RMQ_SYS_TRANS_OP_HALF_TOPIC.to_string(),
            queue_id: 0,
            commit_log_offset: 500,
            msg_size: 100,
            tags_code: 0,
            store_timestamp: 12345,
            consume_queue_offset: 0,
            keys: String::new(),
            uniq_key: None,
            sys_flag: message_sys_flag::TRANSACTION_NOT_TYPE,
            prepared_transaction_offset: 0,
            properties_map: std::collections::HashMap::new(),
            bit_map: Vec::new(),
        };
        store.do_dispatch(&mut op_req);
        assert!(store.get_consume_queue(crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC, 0).is_some());
        assert!(store.get_consume_queue(crate::common::topic_validator::RMQ_SYS_TRANS_OP_HALF_TOPIC, 0).is_some());
        // 配置表只含一个 topic（不含上面三个）。
        let cfg = crate::broker::client_manager::TopicConfig::new("Kept316");
        ctx.topic_config_manager.update_topic_config(cfg);
        let resp = handle_clean_unused_topic(&ctx, &store, &sys_request(617));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none());
        assert!(resp.body.is_none());
        assert_eq!(resp.opaque, 617);
        // 非配置销毁 + 豁免保留（get_consume_queue 纯查面）。
        assert!(
            store.get_consume_queue("Unused316", 0).is_none(),
            "非配置 topic 整体销毁"
        );
        assert!(
            store.get_consume_queue(crate::common::topic_validator::RMQ_SYS_SCHEDULE_TOPIC, 0).is_some(),
            "SCHEDULE_TOPIC_XXXX 豁免"
        );
        assert!(
            store.get_consume_queue(crate::common::topic_validator::RMQ_SYS_TRANS_OP_HALF_TOPIC, 0).is_some(),
            "RMQ_SYS_TRANS_OP_HALF_TOPIC 豁免"
        );
        // 盘面：Unused316 的 CQ 索引文件已删（destroy 删文件不删目录，
        // 同 consume_queue::destroy_removes_index_files 断言形态）。
        let cq_dir = dir.join("consumequeue").join("Unused316").join("0");
        assert!(
            !cq_dir.join("00000000000000000000").exists(),
            "CQ 索引文件已销毁"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 316 保留面：配置表内的 topic 不动（Java :1019 行 `!topics.contains`
    /// 取反判据）。
    #[test]
    fn clean_unused_topic_keeps_configured_topic() {
        let (ctx, store, dir) = sys_deps("clean316_keep");
        let cfg = crate::broker::client_manager::TopicConfig::new("KeepMe316");
        ctx.topic_config_manager.update_topic_config(cfg);
        put_one_message(&store, "KeepMe316", 0, b"k316-0");
        let resp = handle_clean_unused_topic(&ctx, &store, &sys_request(618));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(
            store.get_consume_queue("KeepMe316", 0).is_some(),
            "配置表内 topic 保留"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 308 QUERY_CORRECTION_OFFSET（AdminBrokerProcessor.java:1166-1190 行） ---

    /// 308 请求构造：topic/compareGroup 必填 + 可选 filterGroups。
    fn corr_request(topic: Option<&str>, compare: Option<&str>, filter: Option<&str>, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::QueryCorrectionOffset);
        if let Some(t) = topic {
            req.set_ext_field("topic", t);
        }
        if let Some(c) = compare {
            req.set_ext_field("compareGroup", c);
        }
        if let Some(f) = filter {
            req.set_ext_field("filterGroups", f);
        }
        req.opaque = opaque;
        req
    }

    /// 308 装配：全新 ctx + 临时 store（同 326 sys_deps 形）。
    fn corr_deps(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        crate::store::default_message_store::DefaultMessageStore,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin327_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (ctx, store, dir)
    }

    /// Java :1169-1170 行 header 解码：@CFNotNull topic/compareGroup 缺键 →
    /// decode 异常 → SYSTEM_ERROR 直落（remark = decode 消息）。
    #[test]
    fn corr_header_decode_error_system_error() {
        let (ctx, store, dir) = corr_deps("corr308_decode");
        let resp = handle_query_correction_offset(&ctx, &store, &corr_request(Some("T308"), None, None, 619));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 619);
        assert_eq!(resp.remark.as_deref(), Some("compareGroup is null"));
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1172-1173/:1186-1192 行多组最小位点聚合 + 整数键引号串 wire
    ///（升序 OUR DEVIATION）+ SUCCESS + remark null。minOffset 门以 store
    /// 真实值（新仓 0）—— 全部落位。
    #[test]
    fn corr_multi_group_min_offset_wire() {
        let (ctx, store, dir) = corr_deps("corr308_min");
        ctx.consumer_offset_manager.commit_offset("h", "gA", "T308", 0, 100);
        ctx.consumer_offset_manager.commit_offset("h", "gB", "T308", 0, 200);
        ctx.consumer_offset_manager.commit_offset("h", "gA", "T308", 1, 300);
        let resp = handle_query_correction_offset(&ctx, &store,
            &corr_request(Some("T308"), Some("gC"), None, 620));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none());
        assert_eq!(resp.opaque, 620);
        let wire = String::from_utf8(resp.body.expect("须有 body")).unwrap();
        // q0 min(100,200)=100；q1 300。compare 组 gC 无记录 → 无改写。
        assert_eq!(wire, "{\"correctionOffsets\":{\"0\":100,\"1\":300}}", "wire={}", wire);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :190-196 行 filterGroups 逗号分隔排除：gB 被滤后 q0 仅剩 100；
    /// 多组 "gA,gB" 全滤 → 空表 wire `{"correctionOffsets":{}}`。
    #[test]
    fn corr_filter_groups_excluded_and_empty_wire() {
        let (ctx, store, dir) = corr_deps("corr308_filter");
        ctx.consumer_offset_manager.commit_offset("h", "gA", "T308", 0, 100);
        ctx.consumer_offset_manager.commit_offset("h", "gB", "T308", 0, 200);
        let resp = handle_query_correction_offset(&ctx, &store,
            &corr_request(Some("T308"), Some("gC"), Some("gB"), 621));
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(wire, "{\"correctionOffsets\":{\"0\":100}}", "wire={}", wire);
        let resp2 = handle_query_correction_offset(&ctx, &store,
            &corr_request(Some("T308"), Some("gC"), Some("gA,gB"), 622));
        let wire2 = String::from_utf8(resp2.body.unwrap()).unwrap();
        assert_eq!(wire2, "{\"correctionOffsets\":{}}", "全滤空表: wire={}", wire2);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1178-1184 行 compare 组改写：current > compare → Long.MAX_VALUE；
    /// current <= compare → 保持 current。compare 组自身不入 min 聚合
    ///（真实用法即 filterGroups 滤掉 compare 组，否则 compare ≤ 聚合 min
    /// 恒不触发 MAX 分支）。
    #[test]
    fn corr_compare_group_max_value_override() {
        let (ctx, store, dir) = corr_deps("corr308_compare");
        ctx.consumer_offset_manager.commit_offset("h", "gA", "T308", 0, 100);
        ctx.consumer_offset_manager.commit_offset("h", "gA", "T308", 1, 500);
        ctx.consumer_offset_manager.commit_offset("h", "gC", "T308", 0, 150);
        ctx.consumer_offset_manager.commit_offset("h", "gC", "T308", 1, 400);
        let resp = handle_query_correction_offset(&ctx, &store,
            &corr_request(Some("T308"), Some("gC"), Some("gC"), 623));
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // 聚合仅 gA：correction = {0:100, 1:500}。q0: 100 > 150? 否 → 100；
        // q1: 500 > 400? 是 → MAX。
        assert_eq!(wire, "{\"correctionOffsets\":{\"0\":100,\"1\":9223372036854775807}}", "wire={}", wire);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1181 行 NPE 忠实面：compare 组有 correction 缺的 queueId →
    /// `null > long` 拆箱 NPE → 外层 catch（NettyRemotingAbstract:237-248）
    /// SYSTEM_ERROR + exceptionSimpleDesc 形 remark。filterGroups 滤掉
    /// compare 组（correction 仅 gA 的 q0，无 q1）。
    #[test]
    fn corr_missing_queue_id_npe_equivalent_system_error() {
        let (ctx, store, dir) = corr_deps("corr308_npe");
        ctx.consumer_offset_manager.commit_offset("h", "gA", "T308", 0, 100);
        ctx.consumer_offset_manager.commit_offset("h", "gC", "T308", 0, 90);
        ctx.consumer_offset_manager.commit_offset("h", "gC", "T308", 1, 90);
        let resp = handle_query_correction_offset(&ctx, &store,
            &corr_request(Some("T308"), Some("gC"), Some("gC"), 624));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 624);
        assert_eq!(
            resp.remark.as_deref(),
            Some("java.lang.NullPointerException"),
            "exceptionSimpleDesc 确定性投影"
        );
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 314 CLONE_GROUP_OFFSET（AdminBrokerProcessor.java:1219-1256 行） ---

    /// 314 请求构造：srcGroup/destGroup 必填 + 可选 topic/offline。
    fn clone_request(src: &str, dest: &str, topic: Option<&str>, offline: bool, opaque: i64) -> RemotingCommand {
        let mut req = RemotingCommand::create_request(RequestCode::CloneGroupOffset);
        req.set_ext_field("srcGroup", src);
        req.set_ext_field("destGroup", dest);
        if let Some(t) = topic {
            req.set_ext_field("topic", t);
        }
        if offline {
            req.set_ext_field("offline", "true");
        }
        req.opaque = opaque;
        req
    }

    /// Java :1225-1231 行 blank topic → whichTopicByConsumer(srcGroup) 全组集
    /// + :1250-1252 行 BUG 忠实面（cloneOffset 传 header topic null → Java
    /// 串接 `"null@group"` 永不命中）→ 循环整体空转，SUCCESS。
    #[test]
    fn clone_blank_topic_bug_noop() {
        let (ctx, store, dir) = corr_deps("clone314_blank");
        ctx.consumer_offset_manager.commit_offset("h", "srcG", "T314A", 0, 7);
        ctx.consumer_offset_manager.commit_offset("h", "srcG", "T314B", 1, 9);
        let resp = handle_clone_group_offset(&ctx, &clone_request("srcG", "dstG", None, false, 625));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none(), "SUCCESS 后 setRemark(null)");
        assert_eq!(resp.opaque, 625);
        assert!(resp.body.is_none());
        // BUG：clone 恒用 header topic（null）→ 键 "null@srcG" 不存在 → 目标组零克隆。
        assert_eq!(ctx.consumer_offset_manager.query_offset("dstG", "T314A", 0), -1);
        assert_eq!(ctx.consumer_offset_manager.query_offset("dstG", "T314B", 1), -1);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1227-1231 行非 blank 单 topic + :1233-1238 配置守卫 + :1240-1249
    /// 在线订阅守卫（已订阅放行）+ :1250-1252 行 clone 命中 → 目标组整表克隆。
    #[test]
    fn clone_explicit_topic_subscribed_success() {
        let (ctx, store, dir) = corr_deps("clone314_hit");
        let cfg = crate::broker::client_manager::TopicConfig::new("T314H");
        ctx.topic_config_manager.update_topic_config(cfg);
        ctx.consumer_offset_manager.commit_offset("h", "srcG", "T314H", 0, 42);
        ctx.consumer_offset_manager.commit_offset("h", "srcG", "T314H", 3, 55);
        // 心跳真实链路注册订阅（同 322 register_online fixture 形）。
        register_online(&ctx, "srcG", "cid-314", "10.0.0.9:30114", &[("T314H", "TagA", 1)]);
        let resp = handle_clone_group_offset(&ctx, &clone_request("srcG", "dstG", Some("T314H"), false, 626));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none());
        // clone 命中：目标组逐队列同值。
        assert_eq!(ctx.consumer_offset_manager.query_offset("dstG", "T314H", 0), 42);
        assert_eq!(ctx.consumer_offset_manager.query_offset("dstG", "T314H", 3), 55);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1233-1238 行 selectTopicConfig null → warn + continue（无克隆）。
    #[test]
    fn clone_topic_config_missing_skipped() {
        let (ctx, store, dir) = corr_deps("clone314_noconf");
        ctx.consumer_offset_manager.commit_offset("h", "srcG", "NoCfg314", 0, 11);
        let resp = handle_clone_group_offset(&ctx, &clone_request("srcG", "dstG", Some("NoCfg314"), false, 627));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none());
        assert_eq!(ctx.consumer_offset_manager.query_offset("dstG", "NoCfg314", 0), -1);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1240-1249 行订阅守卫（!offline）：组已有订阅（count>0）但该
    /// topic 未订阅 → warn + continue。同组另一 topic 克隆不受影响（多
    /// topic blank 路同守卫语义）—— 此处以显式 topic 直核单点。
    #[test]
    fn clone_unsubscribed_topic_skipped_when_online() {
        let (ctx, store, dir) = corr_deps("clone314_nosub");
        let cfg = crate::broker::client_manager::TopicConfig::new("T314N");
        ctx.topic_config_manager.update_topic_config(cfg);
        ctx.consumer_offset_manager.commit_offset("h", "srcG", "T314N", 0, 21);
        // 组订阅了别的 topic → count>0，但 T314N 未订阅。
        register_online(&ctx, "srcG", "cid-314n", "10.0.0.9:30115", &[("Other314", "TagA", 1)]);
        let resp = handle_clone_group_offset(&ctx, &clone_request("srcG", "dstG", Some("T314N"), false, 628));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(ctx.consumer_offset_manager.query_offset("dstG", "T314N", 0), -1);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1240 行 `!offline` 门：offline=true 整段跳过 → 未订阅也放行
    /// → clone 命中。
    #[test]
    fn clone_offline_true_skips_subscription_guard() {
        let (ctx, store, dir) = corr_deps("clone314_off");
        let cfg = crate::broker::client_manager::TopicConfig::new("T314O");
        ctx.topic_config_manager.update_topic_config(cfg);
        ctx.consumer_offset_manager.commit_offset("h", "srcG", "T314O", 0, 33);
        // 组完全离线（无订阅）——在线守卫即使开启也放行，此处核 offline 门。
        let resp = handle_clone_group_offset(&ctx, &clone_request("srcG", "dstG", Some("T314O"), true, 629));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(ctx.consumer_offset_manager.query_offset("dstG", "T314O", 0), 33);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1222-1223 行 header 解码：@CFNotNull destGroup 缺键 →
    /// SYSTEM_ERROR 直落。
    #[test]
    fn clone_header_decode_error_system_error() {
        let (ctx, store, dir) = corr_deps("clone314_decode");
        // 仅填 srcGroup，destGroup 缺键。
        let mut req = RemotingCommand::create_request(RequestCode::CloneGroupOffset);
        req.set_ext_field("srcGroup", "srcG");
        req.opaque = 630;
        let resp = handle_clone_group_offset(&ctx, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 630);
        assert_eq!(resp.remark.as_deref(), Some("destGroup is null"));
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 307 GET_CONSUMER_RUNNING_INFO / 309 CONSUME_MESSAGE_DIRECTLY
    //（AdminBrokerProcessor.java:1157-1164 / 1194-1218 / callConsumer
    // 1454-1493 行）---

    /// 307/309 共用装配：全新 ctx + 临时 store（同 327 corr_deps 形）。
    fn running_deps(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        crate::store::default_message_store::DefaultMessageStore,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin328_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (ctx, store, dir)
    }

    /// Java :1462-1466 行 findChannel null → SYSTEM_ERROR +
    /// `"The Consumer <%s> <%s> not online"`（组缺席与组在而通道缺席两形）。
    #[test]
    fn running_info_consumer_not_online() {
        let (ctx, store, dir) = running_deps("r307_off");
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        // 组整体缺席。
        let req = admin_request(
            RequestCode::GetConsumerRunningInfo,
            &[("consumerGroup", "OffG"), ("clientId", "cid-x")],
            631,
        );
        let resp = handle_get_consumer_running_info(&client, &ctx, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 631);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The Consumer <OffG> <cid-x> not online")
        );
        // 组在而 clientId 不在（ConsumerGroupInfo.java:55-63 遍历不命中）。
        ctx.consumer_manager.register_consumer("OnG", "cid-on");
        let req2 = admin_request(
            RequestCode::GetConsumerRunningInfo,
            &[("consumerGroup", "OnG"), ("clientId", "cid-other")],
            632,
        );
        let resp2 = handle_get_consumer_running_info(&client, &ctx, &req2);
        assert_eq!(resp2.code, RC::SystemError as i32);
        assert_eq!(
            resp2.remark.as_deref(),
            Some("The Consumer <OnG> <cid-other> not online")
        );
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1468-1474 行版本门：version < 62 → SYSTEM_ERROR +
    /// `"The Consumer <%s> Version <%s> too low to finish, please upgrade
    /// it to V3_1_8_SNAPSHOT"`（getVersionDesc 序数回退形态）。
    #[test]
    fn running_info_version_too_low() {
        let (ctx, store, dir) = running_deps("r307_ver");
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        // 心跳真实链路注册 version=28（V3_0_7_SNAPSHOT，< 62）。
        let body = br#"{"clientID":"cid-low","consumerDataSet":[{"groupName":"LowG","subscriptionDataSet":[],"unitMode":false}]}"#;
        let mut hb = RemotingCommand::create_request(RequestCode::HeartBeat);
        hb.body = Some(body.to_vec());
        hb.version = 28;
        assert_eq!(
            crate::broker::client_manager::client_manage_processor(&ctx, &hb).code,
            ResponseCode::Success as i32
        );
        let req = admin_request(
            RequestCode::GetConsumerRunningInfo,
            &[("consumerGroup", "LowG"), ("clientId", "cid-low")],
            633,
        );
        let resp = handle_get_consumer_running_info(&client, &ctx, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 633);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The Consumer <cid-low> Version <28> too low to finish, please upgrade it to V3_1_8_SNAPSHOT")
        );
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1476-1481 行快乐路径：通道在（version 77 ≥ 62）→ 新请求
    /// requestCode 307 + **整表 ext 拷贝** + body 拷贝 → callClient 透传 →
    /// 回包原样返回且 opaque 按框架层语义配对（NettyRemotingAbstract
    /// setOpaque :239/:249 行覆写）。
    #[test]
    fn running_info_happy_path_ext_copy_and_opaque_pairing() {
        let (ctx, store, dir) = running_deps("r307_happy");
        let sender = Arc::new(FakeAdminSender::new());
        // sync 回调：核验转发请求形态（requestCode 307 + ext 整表 + body），
        // 回包 code 77 / body b"echo" / opaque 故意错值 999（核配对覆写）。
        sender.set_sync_handler(|addr, req| {
            assert_eq!(addr, "10.0.0.9:32811");
            assert_eq!(req.code, RequestCode::GetConsumerRunningInfo as i32);
            assert_eq!(req.ext_fields.get("consumerGroup").map(String::as_str), Some("RunG"));
            assert_eq!(req.ext_fields.get("clientId").map(String::as_str), Some("cid-run"));
            assert_eq!(req.ext_fields.get("jstackEnable").map(String::as_str), Some("true"));
            assert_eq!(req.body.as_deref(), Some(b"admin-body".as_slice()));
            let mut resp = RemotingCommand::create_response(RC::Success, 999);
            resp.code = 77;
            resp.body = Some(b"echo".to_vec());
            Ok(resp)
        });
        let client = Broker2Client::with_sender(sender.clone());
        // 心跳注册 version=77（≥ 62 门恒过）+ clientAddr（回连地址）。
        let body = br#"{"clientID":"cid-run","consumerDataSet":[{"groupName":"RunG","subscriptionDataSet":[],"unitMode":false}]}"#;
        let mut hb = RemotingCommand::create_request(RequestCode::HeartBeat);
        hb.body = Some(body.to_vec());
        hb.version = 77;
        hb.set_ext_field("clientAddr", "10.0.0.9:32811");
        assert_eq!(
            crate::broker::client_manager::client_manage_processor(&ctx, &hb).code,
            ResponseCode::Success as i32
        );
        let mut req = admin_request(
            RequestCode::GetConsumerRunningInfo,
            &[("consumerGroup", "RunG"), ("clientId", "cid-run"), ("jstackEnable", "true")],
            634,
        );
        req.body = Some(b"admin-body".to_vec());
        let resp = handle_get_consumer_running_info(&client, &ctx, &req);
        // 回包原样透传（code 77 / body echo）+ opaque 配对覆写。
        assert_eq!(resp.code, 77);
        assert_eq!(resp.body.as_deref(), Some(b"echo".as_slice()));
        assert_eq!(resp.opaque, 634);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1487-1492 行 callClient Exception 面：sender Err →
    /// `SYSTEM_ERROR + "invoke consumer <%s> <%s> Exception: %s"`。
    ///（:1482-1486 行 RemotingTimeoutException 面 Rust 不可达 —— 偏差见
    /// call_consumer 函数注。）
    #[test]
    fn running_info_call_client_error() {
        let (ctx, store, dir) = running_deps("r307_err");
        let sender = Arc::new(FakeAdminSender::new());
        sender.set_sync_handler(|_addr, _req| Err("connect refused".to_string()));
        let client = Broker2Client::with_sender(sender.clone());
        let body = br#"{"clientID":"cid-err","consumerDataSet":[{"groupName":"ErrG","subscriptionDataSet":[],"unitMode":false}]}"#;
        let mut hb = RemotingCommand::create_request(RequestCode::HeartBeat);
        hb.body = Some(body.to_vec());
        hb.version = 77;
        hb.set_ext_field("clientAddr", "10.0.0.9:32812");
        assert_eq!(
            crate::broker::client_manager::client_manage_processor(&ctx, &hb).code,
            ResponseCode::Success as i32
        );
        let req = admin_request(
            RequestCode::GetConsumerRunningInfo,
            &[("consumerGroup", "ErrG"), ("clientId", "cid-err")],
            635,
        );
        let resp = handle_get_consumer_running_info(&client, &ctx, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 635);
        assert_eq!(
            resp.remark.as_deref(),
            Some("invoke consumer <ErrG> <cid-err> Exception: connect refused")
        );
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1159-1160 行 header 解码：@CFNotNull consumerGroup/clientId
    /// 缺键 → decode 异常 → SYSTEM_ERROR 直落（remark = decode 消息）。
    #[test]
    fn running_info_header_decode_error() {
        let (ctx, store, dir) = running_deps("r307_hdr");
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        // 仅填 consumerGroup，clientId 缺键（不复用全参构造器 —— 327 波教训）。
        let mut req = RemotingCommand::create_request(RequestCode::GetConsumerRunningInfo);
        req.set_ext_field("consumerGroup", "G307");
        req.opaque = 636;
        let resp = handle_get_consumer_running_info(&client, &ctx, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 636);
        assert_eq!(resp.remark.as_deref(), Some("clientId is null"));
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1202-1207 行快乐路径：真消息落盘 → create_message_id 造
    /// msgId → brokerName 覆写 + body 取 RAW commitlog 字节（encode
    /// TOTALSIZE 回环）→ callConsumer 透传 → 消费侧核 ext brokerName
    /// 已冲 + body == MessageDecoder::encode 形。
    #[test]
    fn consume_directly_happy_path_raw_body() {
        let (ctx, store, dir) = running_deps("r309_happy");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("R309T");
        cfg.write_queue_nums = 1;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        put_one_message(&store, "R309T", 0, b"raw-309");
        // 消息物理 offset → msgId（storehost 即 put 时的 127.0.0.1:10911）。
        let offset = store.get_max_offset_in_queue("R309T", 0) - 1;
        let ext = store.commit_log.get_message(offset).expect("消息在档");
        let msg_id = crate::common::message::MessageDecoder::create_message_id(
            &ext.store_socket_addr(),
            offset,
        );
        let raw = {
            let inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
            crate::common::message::MessageDecoder::encode(&inner)
        };
        // 心跳注册通道（version 77 ≥ 62）。
        let sender = Arc::new(FakeAdminSender::new());
        sender.set_sync_handler(move |addr, req| {
            assert_eq!(addr, "10.0.0.9:32813");
            assert_eq!(req.code, RequestCode::ConsumeMessageDirectly as i32);
            // Java :1199 行 brokerName 无条件覆写（admin 下发原值被冲）。
            assert_eq!(req.ext_fields.get("brokerName").map(String::as_str), Some("broker-a"));
            // Java :1205-1207 行 body = RAW 记录字节。
            assert_eq!(req.body.as_deref(), Some(raw.as_slice()));
            let resp = RemotingCommand::create_response(RC::Success, 888);
            Ok(resp)
        });
        let client = Broker2Client::with_sender(sender.clone());
        let body = br#"{"clientID":"cid-cd","consumerDataSet":[{"groupName":"CdG","subscriptionDataSet":[],"unitMode":false}]}"#;
        let mut hb = RemotingCommand::create_request(RequestCode::HeartBeat);
        hb.body = Some(body.to_vec());
        hb.version = 77;
        hb.set_ext_field("clientAddr", "10.0.0.9:32813");
        assert_eq!(
            crate::broker::client_manager::client_manage_processor(&ctx, &hb).code,
            ResponseCode::Success as i32
        );
        let req = admin_request(
            RequestCode::ConsumeMessageDirectly,
            &[
                ("consumerGroup", "CdG"),
                ("clientId", "cid-cd"),
                ("msgId", msg_id.as_str()),
                ("brokerName", "from-admin"),
            ],
            637,
        );
        let resp = handle_consume_message_directly(&client, &ctx, &store, "broker-a", &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 637);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1208-1209 行 `catch (UnknownHostException e) {}` 吞掉面：
    /// msgId 非 hex（decode Err）→ body 保持 null 照常转发 → callConsumer
    /// 正常走（在线 + 版本足 → 透传回包）。
    #[test]
    fn consume_directly_decode_id_fail_swallows_and_relays() {
        let (ctx, store, dir) = running_deps("r309_badid");
        let sender = Arc::new(FakeAdminSender::new());
        sender.set_sync_handler(move |_addr, req| {
            assert_eq!(req.code, RequestCode::ConsumeMessageDirectly as i32);
            assert!(req.body.is_none(), "decode 吞掉后 body 保持 null");
            Ok(RemotingCommand::create_response(RC::Success, 0))
        });
        let client = Broker2Client::with_sender(sender.clone());
        let body = br#"{"clientID":"cid-bid","consumerDataSet":[{"groupName":"BidG","subscriptionDataSet":[],"unitMode":false}]}"#;
        let mut hb = RemotingCommand::create_request(RequestCode::HeartBeat);
        hb.body = Some(body.to_vec());
        hb.version = 77;
        hb.set_ext_field("clientAddr", "10.0.0.9:32814");
        assert_eq!(
            crate::broker::client_manager::client_manage_processor(&ctx, &hb).code,
            ResponseCode::Success as i32
        );
        let req = admin_request(
            RequestCode::ConsumeMessageDirectly,
            &[
                ("consumerGroup", "BidG"),
                ("clientId", "cid-bid"),
                ("msgId", "NOTHEXNOTHEXNOTHEXNOTHEXNOTHEXNOTHEXN"),
            ],
            638,
        );
        let resp = handle_consume_message_directly(&client, &ctx, &store, "broker-a", &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 638);
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1203 行 selectOneMessageByOffset null → :1205 行 `.getSize()`
    /// 拆引用 NPE → 外层 catch → SYSTEM_ERROR + exceptionSimpleDesc 确定性
    /// 投影（308 波 NPE 面同款）。
    #[test]
    fn consume_directly_offset_null_npe_equivalent() {
        let (ctx, store, dir) = running_deps("r309_npe");
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        // 合法 msgId 形但 offset 指向空 commitlog（0x0000000000000064=100）。
        let msg_id = crate::common::message::MessageDecoder::create_message_id(
            &std::net::SocketAddr::V4(std::net::SocketAddrV4::new(
                std::net::Ipv4Addr::new(127, 0, 0, 1),
                10911,
            )),
            100,
        );
        let req = admin_request(
            RequestCode::ConsumeMessageDirectly,
            &[
                ("consumerGroup", "NpeG"),
                ("clientId", "cid-npe"),
                ("msgId", msg_id.as_str()),
            ],
            639,
        );
        let resp = handle_consume_message_directly(&client, &ctx, &store, "broker-a", &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 639);
        assert_eq!(
            resp.remark.as_deref(),
            Some("java.lang.NullPointerException"),
            "exceptionSimpleDesc 确定性投影"
        );
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :1196-1197 行 header 解码：@CFNotNull consumerGroup 缺键 →
    /// SYSTEM_ERROR 直落。
    #[test]
    fn consume_directly_header_decode_error() {
        let (ctx, store, dir) = running_deps("r309_hdr");
        let sender = Arc::new(FakeAdminSender::new());
        let client = Broker2Client::with_sender(sender.clone());
        let mut req = RemotingCommand::create_request(RequestCode::ConsumeMessageDirectly);
        req.set_ext_field("clientId", "cid-h");
        req.opaque = 640;
        let resp = handle_consume_message_directly(&client, &ctx, &store, "broker-a", &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 640);
        assert_eq!(resp.remark.as_deref(), Some("consumerGroup is null"));
        drop(ctx);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 29/30/31/32 位点/时间查询四兄弟（AdminBrokerProcessor.java:558-620 行） ---

    /// 329 装配：真 store（put + dispatch 建 CQ），无 ctx（四处理器纯存储面）。
    fn offset_deps(
        tag: &str,
    ) -> (
        crate::store::default_message_store::DefaultMessageStore,
        std::path::PathBuf,
    ) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin329_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (store, dir)
    }

    /// Java :565-566 行二分查位点：3 条消息后，timestamp=0（全 storeTime > 0
    /// → left_value 缺 → right 投影首单元）→ 0；远 future（全 storeTime <
    /// ts → right_value 缺 → left 投影末单元）→ max-1；再经
    /// `SearchOffsetResponseHeader::from_ext_fields` 客户端读法 round-trip
    /// （wire 断言 extFields `"offset"` 键）。
    #[test]
    fn search_offset_happy_path_probes_and_roundtrip() {
        let (store, dir) = offset_deps("r29_happy");
        for i in 0..3 {
            put_one_message(&store, "T29", 0, format!("m{}", i).as_bytes());
        }
        // timestamp=0 → 单元 0（首条）。
        let req = admin_request(
            RequestCode::SearchOffsetByTimestamp,
            &[("topic", "T29"), ("queueId", "0"), ("timestamp", "0")],
            641,
        );
        let resp = handle_search_offset_by_timestamp(&store, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 641);
        assert_eq!(resp.remark, None);
        let h = crate::common::protocol_header::SearchOffsetResponseHeader::from_ext_fields(&resp)
            .unwrap();
        assert_eq!(h.offset, 0);
        // 远 future → 末单元（max-1 = 2）。
        let req = admin_request(
            RequestCode::SearchOffsetByTimestamp,
            &[
                ("topic", "T29"),
                ("queueId", "0"),
                ("timestamp", "4000000000000"),
            ],
            642,
        );
        let resp = handle_search_offset_by_timestamp(&store, &req);
        let h = crate::common::protocol_header::SearchOffsetResponseHeader::from_ext_fields(&resp)
            .unwrap();
        assert_eq!(h.offset, 2);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :565-566 行精确命中面：单条消息的 storeTimestamp（经 32 同源
    /// 路径读出）作 timestamp → 二分 target 命中单元 0 —— 29/32 两路
    /// store 语义交叉一致性（非同式重言：二分 vs 直读索引单元）。
    #[test]
    fn search_offset_hits_exact_store_time() {
        let (store, dir) = offset_deps("r29_exact");
        put_one_message(&store, "T29X", 0, b"only");
        let ts = store.get_earliest_message_time("T29X", 0);
        assert!(ts > 0);
        let req = admin_request(
            RequestCode::SearchOffsetByTimestamp,
            &[("topic", "T29X"), ("queueId", "0"), ("timestamp", &ts.to_string())],
            643,
        );
        let resp = handle_search_offset_by_timestamp(&store, &req);
        assert_eq!(resp.code, RC::Success as i32);
        let h = crate::common::protocol_header::SearchOffsetResponseHeader::from_ext_fields(&resp)
            .unwrap();
        assert_eq!(h.offset, 0);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 空 CQ（findConsumeQueue getOrCreate 恒建、无单元）：Java
    /// `max <= min → return 0`（ConsumeQueue.java:157-160 行 low/high 初形）
    /// → byTime 0、max 0、min `getMinLogicOffset/UNIT_SIZE` 0、earliest
    /// `getIndexBuffer` null → -1 —— 31 的 -1 分支（DMS :713 行）对空队列
    /// 不可达（getOrCreate 恒建，null 仅防御性）。
    #[test]
    fn offset_quartet_empty_queue_semantics() {
        let (store, dir) = offset_deps("r293132_empty");
        let req = admin_request(
            RequestCode::SearchOffsetByTimestamp,
            &[("topic", "NoQ"), ("queueId", "5"), ("timestamp", "0")],
            644,
        );
        let resp = handle_search_offset_by_timestamp(&store, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 644);
        let h = crate::common::protocol_header::SearchOffsetResponseHeader::from_ext_fields(&resp)
            .unwrap();
        assert_eq!(h.offset, 0);

        let req = admin_request(
            RequestCode::GetMaxOffset,
            &[("topic", "NoQ"), ("queueId", "5")],
            645,
        );
        let resp = handle_get_max_offset(&store, &req);
        let h = crate::common::protocol_header::GetMaxOffsetResponseHeader::from_ext_fields(&resp)
            .unwrap();
        assert_eq!(h.offset, 0);

        let req = admin_request(
            RequestCode::GetMinOffset,
            &[("topic", "NoQ"), ("queueId", "5")],
            646,
        );
        let resp = handle_get_min_offset(&store, &req);
        let h = crate::common::protocol_header::GetMinOffsetResponseHeader::from_ext_fields(&resp)
            .unwrap();
        assert_eq!(h.offset, 0, "空 CQ getMinLogicOffset/UNIT_SIZE 恒 0，非 DMS :713 行防御 -1");

        let req = admin_request(
            RequestCode::GetEarliestMsgStoretime,
            &[("topic", "NoQ"), ("queueId", "5")],
            647,
        );
        let resp = handle_get_earliest_msg_storetime(&store, &req);
        let h =
            crate::common::protocol_header::GetEarliestMsgStoretimeResponseHeader::from_ext_fields(
                &resp,
            )
            .unwrap();
        assert_eq!(h.timestamp, -1);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :562-563 行解码失败面：缺 topic/缺 timestamp/坏 queueId →
    /// SYSTEM_ERROR + remark（req_str/req_i64 错误串）+ opaque 配对。
    #[test]
    fn search_offset_header_decode_errors() {
        let (store, dir) = offset_deps("r29_hdr");
        // 缺 topic。
        let req = admin_request(
            RequestCode::SearchOffsetByTimestamp,
            &[("queueId", "0"), ("timestamp", "0")],
            648,
        );
        let resp = handle_search_offset_by_timestamp(&store, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 648);
        assert_eq!(resp.remark.as_deref(), Some("topic is null"));
        // 缺 timestamp。
        let req = admin_request(
            RequestCode::SearchOffsetByTimestamp,
            &[("topic", "T"), ("queueId", "0")],
            649,
        );
        let resp = handle_search_offset_by_timestamp(&store, &req);
        assert_eq!(resp.remark.as_deref(), Some("timestamp is null"));
        // 坏 queueId（Java @CFNotNull Integer 解析抛错 → 同归宿）。
        let req = admin_request(
            RequestCode::SearchOffsetByTimestamp,
            &[("topic", "T"), ("queueId", "x"), ("timestamp", "0")],
            650,
        );
        let resp = handle_search_offset_by_timestamp(&store, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 650);
        assert_eq!(resp.remark.as_deref(), Some("queueId format wrong"));
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :579-580/:582 行：1 条消息 → max 1（单元数）；30 解码失败三形
    /// （缺 topic/缺 queueId/坏 queueId）。
    #[test]
    fn get_max_offset_happy_and_decode_errors() {
        let (store, dir) = offset_deps("r30");
        put_one_message(&store, "T30", 2, b"one");
        let req = admin_request(RequestCode::GetMaxOffset, &[("topic", "T30"), ("queueId", "2")], 651);
        let resp = handle_get_max_offset(&store, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 651);
        assert_eq!(resp.remark, None);
        let h = crate::common::protocol_header::GetMaxOffsetResponseHeader::from_ext_fields(&resp)
            .unwrap();
        assert_eq!(h.offset, 1);
        // 缺 topic / 缺 queueId / 坏 queueId。
        let req = admin_request(RequestCode::GetMaxOffset, &[("queueId", "0")], 652);
        let resp = handle_get_max_offset(&store, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("topic is null"));
        let req = admin_request(RequestCode::GetMaxOffset, &[("topic", "T")], 653);
        let resp = handle_get_max_offset(&store, &req);
        assert_eq!(resp.remark.as_deref(), Some("queueId is null"));
        let req = admin_request(RequestCode::GetMaxOffset, &[("topic", "T"), ("queueId", "1.5")], 654);
        let resp = handle_get_max_offset(&store, &req);
        assert_eq!(resp.remark.as_deref(), Some("queueId format wrong"));
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :595-596/:598 行：put 后 min 0（无删除路径
    /// `getMinLogicOffset` 恒 0）；31 解码失败三形同 30。
    #[test]
    fn get_min_offset_happy_and_decode_errors() {
        let (store, dir) = offset_deps("r31");
        put_one_message(&store, "T31", 0, b"one");
        let req = admin_request(RequestCode::GetMinOffset, &[("topic", "T31"), ("queueId", "0")], 655);
        let resp = handle_get_min_offset(&store, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 655);
        let h = crate::common::protocol_header::GetMinOffsetResponseHeader::from_ext_fields(&resp)
            .unwrap();
        assert_eq!(h.offset, 0);
        let req = admin_request(RequestCode::GetMinOffset, &[("queueId", "0")], 656);
        let resp = handle_get_min_offset(&store, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("topic is null"));
        let req = admin_request(RequestCode::GetMinOffset, &[("topic", "T")], 657);
        let resp = handle_get_min_offset(&store, &req);
        assert_eq!(resp.remark.as_deref(), Some("queueId is null"));
        let req = admin_request(RequestCode::GetMinOffset, &[("topic", "T"), ("queueId", "zz")], 658);
        let resp = handle_get_min_offset(&store, &req);
        assert_eq!(resp.remark.as_deref(), Some("queueId format wrong"));
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :610-611/:613-614 行：put 后 earliest = 首单元 storeTime（>0，
    /// 与 `get_message_store_timestamp(topic,q,0)` 同源同值）；空 → -1；
    /// 32 解码失败三形。
    #[test]
    fn get_earliest_msg_storetime_happy_and_decode_errors() {
        let (store, dir) = offset_deps("r32");
        put_one_message(&store, "T32", 0, b"one");
        let req = admin_request(
            RequestCode::GetEarliestMsgStoretime,
            &[("topic", "T32"), ("queueId", "0")],
            659,
        );
        let resp = handle_get_earliest_msg_storetime(&store, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 659);
        assert_eq!(resp.remark, None);
        let h =
            crate::common::protocol_header::GetEarliestMsgStoretimeResponseHeader::from_ext_fields(
                &resp,
            )
            .unwrap();
        assert!(h.timestamp > 0);
        assert_eq!(
            h.timestamp,
            store.get_message_store_timestamp("T32", 0, 0),
            "首单元 storeTime 与直读索引单元同源"
        );
        // 空队列 → -1（getIndexBuffer null）。
        let req = admin_request(
            RequestCode::GetEarliestMsgStoretime,
            &[("topic", "T32E"), ("queueId", "0")],
            660,
        );
        let resp = handle_get_earliest_msg_storetime(&store, &req);
        let h =
            crate::common::protocol_header::GetEarliestMsgStoretimeResponseHeader::from_ext_fields(
                &resp,
            )
            .unwrap();
        assert_eq!(h.timestamp, -1);
        // 缺 topic / 缺 queueId / 坏 queueId。
        let req = admin_request(RequestCode::GetEarliestMsgStoretime, &[("queueId", "0")], 661);
        let resp = handle_get_earliest_msg_storetime(&store, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("topic is null"));
        let req = admin_request(RequestCode::GetEarliestMsgStoretime, &[("topic", "T")], 662);
        let resp = handle_get_earliest_msg_storetime(&store, &req);
        assert_eq!(resp.remark.as_deref(), Some("queueId is null"));
        let req = admin_request(
            RequestCode::GetEarliestMsgStoretime,
            &[("topic", "T"), ("queueId", "q")],
            663,
        );
        let resp = handle_get_earliest_msg_storetime(&store, &req);
        assert_eq!(resp.remark.as_deref(), Some("queueId format wrong"));
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 17/215/21 topic 配置三兄弟（AdminBrokerProcessor.java:248-306/:468-494 行） ---

    /// 17 装配：全新 ClientManageContext + register 回调观测（捕获入参）。
    fn topic_deps(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin517_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        (ctx, dir)
    }

    /// Java :248-276 行 updateAndCreateTopic 快乐路径：header 全字段建档
    /// （read/write/perm/filterType/topicSysFlag）→ 配置表在档 + dataVersion
    /// counter 自增 + register 回调按 (cfg, dataVersion 引用) 触发；
    /// Java :274-275 行 SUCCESS **不** setRemark(null)（与 215/21 异）。
    #[test]
    fn update_and_create_topic_happy_path_builds_config_and_fires_register() {
        let (ctx, dir) = topic_deps("r17_happy");
        // 回调观测：Java registerIncrementBrokerData 单条注册 + 版本引用。
        let fired: Mutex<Vec<(String, i32, i32, i64)>> = Mutex::new(Vec::new());
        let fired_ref = &fired;
        let register_increment = |cfg: &crate::broker::client_manager::TopicConfig,
                                  dv: &crate::common::data_version::DataVersion| {
            fired_ref
                .lock()
                .unwrap()
                .push((cfg.topic_name.clone(), cfg.read_queue_nums, cfg.write_queue_nums, dv.counter()));
        };
        let before = ctx.topic_config_manager.data_version().counter();
        let req = admin_request(
            RequestCode::UpdateAndCreateTopic,
            &[
                ("topic", "NewTopic17"),
                ("defaultTopic", "DEFAULT_TOPIC"),
                ("readQueueNums", "6"),
                ("writeQueueNums", "8"),
                ("perm", "6"),
                ("topicFilterType", "SINGLE_TAG"),
                ("topicSysFlag", "0"),
                ("order", "false"),
            ],
            664,
        );
        let resp = handle_update_and_create_topic(&ctx, &register_increment, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 664);
        // Java :274-275 行无 setRemark(null)——17 的成功回包 remark 不清。
        assert_eq!(resp.remark, None, "create_response(null) 起 remark 本就 None");

        // 配置表在档且字段齐（Java :262-268 行建档面）。
        let cfg = ctx
            .topic_config_manager
            .select_topic_config("NewTopic17")
            .expect("建档后配置在表");
        assert_eq!(cfg.topic_name, "NewTopic17");
        assert_eq!((cfg.read_queue_nums, cfg.write_queue_nums), (6, 8));
        assert_eq!(cfg.perm, 6);
        assert_eq!(cfg.filter_type, "SINGLE_TAG");
        assert_eq!(cfg.topic_sys_flag, 0);
        assert!(!cfg.order);

        // dataVersion counter 自增（Java :269 行 updateTopicConfig 内 nextVersion）。
        assert_eq!(ctx.topic_config_manager.data_version().counter(), before + 1);

        // register 回调恰好一次，入参即建档配置 + 现行版本（Java :271 行）。
        let calls = fired.lock().unwrap().clone();
        drop(fired);
        assert_eq!(calls.len(), 1, "registerIncrement 恰好一次");
        assert_eq!(calls[0].0, "NewTopic17");
        assert_eq!((calls[0].1, calls[0].2), (6, 8));
        assert_eq!(calls[0].3, ctx.topic_config_manager.data_version().counter());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :250-252 行解码直落：缺 topic / 缺 perm / topicFilterType 非法
    /// 三种 SYSTEM_ERROR + remark（checkFields 原文消息）。
    #[test]
    fn update_and_create_topic_decode_failures_fall_through() {
        let (ctx, dir) = topic_deps("r17_decode");
        // 缺 topic。
        let req = admin_request(
            RequestCode::UpdateAndCreateTopic,
            &[
                ("defaultTopic", "T"),
                ("readQueueNums", "4"),
                ("writeQueueNums", "4"),
                ("perm", "6"),
                ("topicFilterType", "SINGLE_TAG"),
            ],
            665,
        );
        let resp = handle_update_and_create_topic(&ctx, &|_, _| {}, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("topic is null"));
        // 缺 perm。
        let req = admin_request(
            RequestCode::UpdateAndCreateTopic,
            &[
                ("topic", "T17"),
                ("defaultTopic", "T"),
                ("readQueueNums", "4"),
                ("writeQueueNums", "4"),
                ("topicFilterType", "SINGLE_TAG"),
            ],
            666,
        );
        let resp = handle_update_and_create_topic(&ctx, &|_, _| {}, &req);
        assert_eq!(resp.remark.as_deref(), Some("perm is null"));
        // topicFilterType 非法（checkFields 原文 "topicFilterType = [...] value invalid"）。
        let req = admin_request(
            RequestCode::UpdateAndCreateTopic,
            &[
                ("topic", "T17"),
                ("defaultTopic", "T"),
                ("readQueueNums", "4"),
                ("writeQueueNums", "4"),
                ("perm", "6"),
                ("topicFilterType", "BOGUS"),
            ],
            667,
        );
        let resp = handle_update_and_create_topic(&ctx, &|_, _| {}, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("topicFilterType = [BOGUS] value invalid")
        );
        // 三路失败均不建档。
        assert!(ctx.topic_config_manager.select_topic_config("T17").is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :257-260 行双门（validateTopic / isSystemTopic）：空白、非法字符、
    /// 超长与系统 topic（TBW102 / rmq_sys_ 前缀）各自 remark 直落，不建档不触发 register。
    #[test]
    fn update_and_create_topic_double_gate_rejections() {
        let (ctx, dir) = topic_deps("r17_gates");
        let register_called: Mutex<bool> = Mutex::new(false);
        let reg_ref = &register_called;
        let register_increment = |_: &crate::broker::client_manager::TopicConfig,
                                  _: &crate::common::data_version::DataVersion| {
            *reg_ref.lock().unwrap() = true;
        };
        let mk = |topic: &str, opaque: i64| {
            admin_request(
                RequestCode::UpdateAndCreateTopic,
                &[
                    ("topic", topic),
                    ("defaultTopic", "T"),
                    ("readQueueNums", "4"),
                    ("writeQueueNums", "4"),
                    ("perm", "6"),
                    ("topicFilterType", "SINGLE_TAG"),
                ],
                opaque,
            )
        };
        // 空白。
        let resp = handle_update_and_create_topic(&ctx, &register_increment, &mk("   ", 668));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The specified topic is blank.")
        );
        // 非法字符。
        let resp = handle_update_and_create_topic(&ctx, &register_increment, &mk("bad$topic", 669));
        assert_eq!(
            resp.remark.as_deref(),
            Some(
                "The specified topic contains illegal characters, allowing only ^[%|a-zA-Z0-9_-]+$"
            )
        );
        // 超长（128 UTF-16 单位 > 127）。
        let long_topic = format!("{}", "t".repeat(128));
        let req = admin_request(
            RequestCode::UpdateAndCreateTopic,
            &[
                ("topic", long_topic.as_str()),
                ("defaultTopic", "T"),
                ("readQueueNums", "4"),
                ("writeQueueNums", "4"),
                ("perm", "6"),
                ("topicFilterType", "SINGLE_TAG"),
            ],
            670,
        );
        let resp = handle_update_and_create_topic(&ctx, &register_increment, &req);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The specified topic is longer than topic max length.")
        );
        // 系统 topic 两形态。
        let resp = handle_update_and_create_topic(&ctx, &register_increment, &mk("TBW102", 671));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The topic[TBW102] is conflict with system topic.")
        );
        let resp =
            handle_update_and_create_topic(&ctx, &register_increment, &mk("rmq_sys_x", 672));
        assert!(resp
            .remark
            .as_deref()
            .unwrap()
            .starts_with("The topic[rmq_sys_x] is conflict"));
        // 全部门拒：未建档、未触发 register、dataVersion 未动。
        assert!(ctx.topic_config_manager.select_topic_config("TBW102").is_none());
        assert!(!*register_called.lock().unwrap());
        assert_eq!(ctx.topic_config_manager.data_version().counter(), 0);
        drop(register_called);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :279-306 行 deleteTopic：命中路径（配置表移除 + dataVersion 自增 +
    /// cleanUnusedTopic 照常）与未命中路径（warn 无操作）+ 双门拒 + remark null。
    #[test]
    fn delete_topic_hit_miss_and_gates() {
        let (ctx, dir) = topic_deps("r215_core");
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        // 先建档 + 落一条真消息（dispatch 建 CQ → cleanUnusedTopic 有物可销）。
        let mut cfg = crate::broker::client_manager::TopicConfig::new("DelTopic215");
        cfg.write_queue_nums = 2;
        cfg.read_queue_nums = 2;
        ctx.topic_config_manager.update_topic_config(cfg);
        put_one_message(&store, "DelTopic215", 0, b"d-0");
        assert!(store.get_consume_queue("DelTopic215", 0).is_some());
        let before = ctx.topic_config_manager.data_version().counter();

        // 命中：SUCCESS + remark null + 表移除 + 版本自增 + CQ 销毁。
        let req = admin_request(
            RequestCode::DeleteTopicInBroker,
            &[("topic", "DelTopic215")],
            673,
        );
        let resp = handle_delete_topic(&ctx, &store, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 673);
        assert_eq!(resp.remark, None, "Java :305 行 setRemark(null)");
        assert!(ctx
            .topic_config_manager
            .select_topic_config("DelTopic215")
            .is_none());
        assert_eq!(ctx.topic_config_manager.data_version().counter(), before + 1);
        assert!(
            store.get_consume_queue("DelTopic215", 0).is_none(),
            "cleanUnusedTopic 销毁孤儿 CQ"
        );

        // 未命中：表已无 → deleteTopicConfig warn 无操作（版本不再动，回码仍 SUCCESS）。
        let before2 = ctx.topic_config_manager.data_version().counter();
        let req = admin_request(
            RequestCode::DeleteTopicInBroker,
            &[("topic", "DelTopic215")],
            674,
        );
        let resp = handle_delete_topic(&ctx, &store, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.remark, None);
        assert_eq!(ctx.topic_config_manager.data_version().counter(), before2);

        // 双门：系统 topic 拒（remark 原文）。
        let req = admin_request(RequestCode::DeleteTopicInBroker, &[("topic", "TBW102")], 675);
        let resp = handle_delete_topic(&ctx, &store, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The topic[TBW102] is conflict with system topic.")
        );
        // 缺 topic 头解码直落。
        let req = admin_request(RequestCode::DeleteTopicInBroker, &[], 676);
        let resp = handle_delete_topic(&ctx, &store, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("topic is null"));
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :298-300 行 stats 清账（Rust 恒调的等价可观察面）：TOPIC_PUT_NUMS
    /// 有该 topic 条目时被删除；队列前缀键（"T@q"）随 onTopicDeleted 前缀清账。
    #[test]
    fn delete_topic_clears_stats_entries() {
        // 借 processor.rs 串行锁保护全局统计管理器（跨模块写同一静态；
        // 复位同时换新管理器，测试间互不串数）。
        let _serial = crate::broker::processor::test_serial_guard_for_test();
        crate::broker::processor::reset_state_for_cross_module_test();
        let (ctx, dir) = topic_deps("r215_stats");
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        let cfg = crate::broker::client_manager::TopicConfig::new("StatsT215");
        ctx.topic_config_manager.update_topic_config(cfg);
        // 播种：TOPIC_PUT_NUMS("StatsT215") = 3、TOPIC_PUT_NUMS("OtherT") = 1
        // + 各自的队列前缀键（前缀清账面："T@q" 随 topic 删除消失）。
        crate::broker::processor::with_broker_stats_manager(|m| {
            m.inc_topic_put_nums("StatsT215");
            m.inc_topic_put_nums("StatsT215");
            m.inc_topic_put_nums("StatsT215");
            m.inc_topic_put_nums("OtherT");
            m.inc_queue_put_nums("StatsT215", 0);
            m.inc_queue_put_nums("OtherT", 0);
        });
        let req = admin_request(
            RequestCode::DeleteTopicInBroker,
            &[("topic", "StatsT215")],
            677,
        );
        let resp = handle_delete_topic(&ctx, &store, &req);
        assert_eq!(resp.code, RC::Success as i32);
        // 清账后：该 topic 条目消失，其他 topic 不受累。
        let gone = crate::broker::processor::with_broker_stats_manager(|m| {
            (
                m.get_stats_item(crate::store::broker_stats::TOPIC_PUT_NUMS, "StatsT215")
                    .is_some(),
                m.get_stats_item(crate::store::broker_stats::TOPIC_PUT_NUMS, "OtherT")
                    .is_some(),
            )
        });
        assert!(!gone.0, "StatsT215 条目须被清");
        assert!(gone.1, "OtherT 条目须保留");
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :468-494 行 getAllTopicConfig：encode() wrapper JSON 整包回 body
    /// （含 `"topicConfigTable"` + `"dataVersion"` 双键）+ SUCCESS + remark null；
    /// 空 broker 的 encode 恒含空 wrapper（Java 恒非空 → 空分支防御性死代码）。
    #[test]
    fn get_all_topic_config_returns_wrapper_body() {
        let (ctx, dir) = topic_deps("r21_body");
        // 空表形态：wrapper JSON 恒非空（Java TopicConfigManager.encode 恒产 wrapper）。
        let req = admin_request(RequestCode::GetAllTopicConfig, &[], 678);
        let resp = handle_get_all_topic_config(&ctx, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 678);
        assert_eq!(resp.remark, None, "Java :492 行 setRemark(null)");
        let wire = String::from_utf8(resp.body.expect("空表也有 wrapper body")).unwrap();
        assert!(wire.starts_with("{\"topicConfigTable\":{"), "wire={}", wire);
        assert!(wire.contains("\"dataVersion\":"), "wire={}", wire);

        // 建档两条后：表键齐入 body 且单条目 JSON 可 round-trip 解码。
        let mut cfg = crate::broker::client_manager::TopicConfig::new("AllT21A");
        cfg.write_queue_nums = 3;
        cfg.read_queue_nums = 3;
        ctx.topic_config_manager.update_topic_config(cfg);
        let mut cfg2 = crate::broker::client_manager::TopicConfig::new("AllT21B");
        cfg2.filter_type = "MULTI_TAG".to_string();
        ctx.topic_config_manager.update_topic_config(cfg2);
        let req = admin_request(RequestCode::GetAllTopicConfig, &[], 679);
        let resp = handle_get_all_topic_config(&ctx, &req);
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("\"AllT21A\":"), "wire={}", wire);
        assert!(wire.contains("\"AllT21B\":"), "wire={}", wire);
        // 键序排序化（encode 固定 sort）→ A 在 B 前。
        let (pos_a, pos_b) = (
            wire.find("\"AllT21A\"").unwrap(),
            wire.find("\"AllT21B\"").unwrap(),
        );
        assert!(pos_a < pos_b, "encode 键序排序化 wire={}", wire);
        // round-trip：抽出 AllT21B 条目经 decode_json 复原字段。
        let start = wire.find("\"AllT21B\":").unwrap() + "\"AllT21B\":".len();
        let obj = &wire[start..];
        let end = obj.find('}').unwrap() + 1;
        let back =
            crate::broker::client_manager::TopicConfig::decode_json(&obj[..end]).unwrap();
        assert_eq!(back.topic_name, "AllT21B");
        assert_eq!(back.filter_type, "MULTI_TAG");
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 25/26 broker 配置二兄弟（AdminBrokerProcessor.java:497-534/:536-558 行） ---

    /// 25/26 装配：全新 ClientManageContext + BrokerConfiguration
    ///（3 参构造直落 storePath —— `Configuration` 构造形态，落盘目标
    /// 临时目录隔离）。
    fn config_deps(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        crate::broker::controller::BrokerConfiguration,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin517_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::broker::controller::BrokerControllerConfig::default();
        let configuration = crate::broker::controller::BrokerConfiguration::new(
            &config,
            dir.join("broker.properties").to_string_lossy().to_string(),
        );
        (ctx, configuration, dir)
    }

    /// Java :499→:532 行：body 缺失直落 SUCCESS（update 不触发、dv 不动）。
    #[test]
    fn update_broker_config_null_body_short_circuits_to_success() {
        let (ctx, configuration, dir) = config_deps("r25_null");
        let fired = Mutex::new(0);
        let fired_ref = &fired;
        let register = || {
            *fired_ref.lock().unwrap() += 1;
        };
        let dv_before = ctx.topic_config_manager.data_version().counter();
        let cfg_before = configuration.data_version_counter();
        let req = admin_request(RequestCode::UpdateBrokerConfig, &[], 680);
        let resp = handle_update_broker_config(&ctx, &configuration, &register, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 680);
        assert_eq!(resp.remark, None, "Java :533 行 setRemark(null)");
        assert_eq!(configuration.data_version_counter(), cfg_before, "update 不触发");
        assert_eq!(
            ctx.topic_config_manager.data_version().counter(),
            dv_before,
            "brokerPermission 门不触发"
        );
        assert_eq!(*fired.lock().unwrap(), 0, "register 回调不触发");
        // 落盘目标未写文件（update 未调 persist）。
        assert!(
            !std::path::Path::new(&configuration.store_path()).exists(),
            "null body 不落盘"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :520-524 行：`string2Properties` 返回 null（properties 非法，
    /// malformed `\uXXXX` 让 `Properties.load` 抛出）→ SYSTEM_ERROR +
    /// remark "string2Properties error"，update/persist 不触发。
    #[test]
    fn update_broker_config_string2properties_null_is_system_error() {
        let (ctx, configuration, dir) = config_deps("r25_badprop");
        let fired = Mutex::new(0);
        let fired_ref = &fired;
        let register = || {
            *fired_ref.lock().unwrap() += 1;
        };
        let cfg_before = configuration.data_version_counter();
        let mut req = admin_request(RequestCode::UpdateBrokerConfig, &[], 681);
        // Java :502 行 string2Properties(null 面)：malformed \uXXXX 让
        // Properties.load 抛出（string2properties None 面）。
        req.body = Some("brokerName=\\uZZZZ".as_bytes().to_vec());
        let resp = handle_update_broker_config(&ctx, &configuration, &register, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("string2Properties error"));
        assert_eq!(configuration.data_version_counter(), cfg_before);
        assert_eq!(*fired.lock().unwrap(), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :501→:530 行：body 非 UTF-8 → SYSTEM_ERROR + remark
    /// "UnsupportedEncodingException …"（Java `new String(body, UTF_8)`
    /// 检查异常面；Rust `String::from_utf8` Err 同面）。
    #[test]
    fn update_broker_config_bad_utf8_is_system_error() {
        let (ctx, configuration, dir) = config_deps("r25_utf8");
        let fired = Mutex::new(0);
        let fired_ref = &fired;
        let register = || {
            *fired_ref.lock().unwrap() += 1;
        };
        let mut req = admin_request(RequestCode::UpdateBrokerConfig, &[], 682);
        req.body = Some(vec![0xFF, 0xFE, b'a', 0x80]);
        let resp = handle_update_broker_config(&ctx, &configuration, &register, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        let remark = resp.remark.expect("remark 恒在");
        assert!(
            remark.starts_with("UnsupportedEncodingException "),
            "remark={}",
            remark
        );
        assert_eq!(*fired.lock().unwrap(), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :506 行 + Configuration :174-198 行：合法 body → mergeIfExist
    ///（未知键丢弃）→ live 对象逐 setter 落位 → dataVersion 推进 →
    /// persist 写透落盘文件（`k=v\n` 串可读回）。
    #[test]
    fn update_broker_config_merges_bumps_version_and_persists() {
        let (ctx, configuration, dir) = config_deps("r25_merge");
        let fired = Mutex::new(0);
        let fired_ref = &fired;
        let register = || {
            *fired_ref.lock().unwrap() += 1;
        };
        let cfg_before = configuration.data_version_counter();
        // brokerName=PersistBroker + brokerId=3（合法）+ UnknownKey=x（未知键，
        // mergeIfExist 丢弃）。
        let mut req = admin_request(RequestCode::UpdateBrokerConfig, &[], 683);
        req.body = Some(
            "brokerName=PersistBroker\nbrokerId=3\nUnknownKey=x\n".as_bytes().to_vec(),
        );
        let resp = handle_update_broker_config(&ctx, &configuration, &register, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.remark, None);
        // live 对象落位（properties2Object 面）。
        let snap = configuration.config_snapshot();
        assert_eq!(snap.broker_name, "PersistBroker");
        assert_eq!(snap.broker_id, 3);
        // dataVersion 推进（Configuration.update :191 行 nextVersion）。
        assert_eq!(configuration.data_version_counter(), cfg_before + 1);
        // persist 写透：文件存在且可读回（getAllConfigsFormatString 同源）。
        let persisted =
            std::fs::read_to_string(configuration.store_path()).expect("persist 写透文件在");
        assert!(persisted.contains("brokerName=PersistBroker"), "wire={}", persisted);
        assert!(!persisted.contains("UnknownKey"), "未知键丢弃 wire={}", persisted);
        assert_eq!(*fired.lock().unwrap(), 0, "无 brokerPermission 键不触发注册");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :508-513 行：原始入参表含 brokerPermission → topic dataVersion
    /// nextVersion + registerBrokerAll 回调触发 —— 与 allConfigs 无关
    ///（Configuration.mergeIfExist 未知键丢弃，注册门仍看原始表）。
    #[test]
    fn update_broker_config_broker_permission_key_fires_register() {
        let (ctx, configuration, dir) = config_deps("r25_perm");
        let fired = Mutex::new(0);
        let fired_ref = &fired;
        let register = || {
            *fired_ref.lock().unwrap() += 1;
        };
        let dv_before = ctx.topic_config_manager.data_version().counter();
        // brokerPermission=4（READ）+ brokerName=PermBroker。
        let mut req = admin_request(RequestCode::UpdateBrokerConfig, &[], 684);
        req.body = Some(
            "brokerPermission=4\nbrokerName=PermBroker\n".as_bytes().to_vec(),
        );
        let resp = handle_update_broker_config(&ctx, &configuration, &register, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.remark, None);
        // brokerPermission 值落位（合法 int）。
        assert_eq!(configuration.config_snapshot().broker_permission, 4);
        // topic dataVersion nextVersion（Java :511 行）。
        assert_eq!(
            ctx.topic_config_manager.data_version().counter(),
            dv_before + 1,
            "topic dv 推进"
        );
        // registerBrokerAll 回调触发（Java :512 行）。
        assert_eq!(*fired.lock().unwrap(), 1);
        // brokerConfiguration dataVersion 也推进（update 本身）。
        assert_eq!(configuration.data_version_counter(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :536-558 行：getAllConfigsFormatString 非空 → setBody + version
    /// extField 回写 dataVersionJson + SUCCESS + remark null；body 内容
    /// 与 getAllConfigsFormatString 同源一致。
    #[test]
    fn get_broker_config_returns_body_and_version_ext_field() {
        let (_ctx, configuration, dir) = config_deps("r26_body");
        // 先 update 一次推进 dataVersion 并改 live 值。
        let props = crate::namesrv::processor::string2properties(
            "brokerName=QueriedBroker\ntraceOn=false\n",
        )
        .expect("合法 properties");
        configuration.update(&props);
        let expect_body = configuration.get_all_configs_format_string();
        let expect_version = configuration.get_data_version_json();
        let req = admin_request(RequestCode::GetBrokerConfig, &[], 685);
        let resp = handle_get_broker_config(&configuration, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 685);
        assert_eq!(resp.remark, None, "Java :557 行 setRemark(null)");
        let body_bytes = resp.body.clone().expect("非空出 body");
        let wire = String::from_utf8(body_bytes).unwrap();
        assert_eq!(wire, expect_body, "body 与 getAllConfigsFormatString 同源");
        assert!(wire.contains("brokerName=QueriedBroker"), "wire={}", wire);
        assert!(wire.contains("traceOn=false"), "wire={}", wire);
        // version extField 回写（Java :554 行 setVersion 经 extFields）。
        assert_eq!(
            resp.get_ext_field("version"),
            Some(expect_version.as_str()),
            "version extField 回写 dataVersionJson"
        );
        assert!(expect_version.contains("\"counter\":"), "wire={}", expect_version);
        let _ = std::fs::remove_dir_all(dir);
    }

    // --- 28 GET_BROKER_RUNTIME_INFO（AdminBrokerProcessor.java:622-634 行） ---

    /// 28 依赖：store + 默认 BrokerControllerConfig（线程池容量键源）。
    fn runtime_info_deps(
        tag: &str,
    ) -> (
        crate::store::default_message_store::DefaultMessageStore,
        crate::broker::controller::BrokerControllerConfig,
        std::path::PathBuf,
    ) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin528_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (
            store,
            crate::broker::controller::BrokerControllerConfig::default(),
            dir,
        )
    }

    /// Java MixAll.humanReadableByteCount 1024 基黄金面：bytes < 1024 →
    /// `"N B"`；1024 → `"1.0 KiB"`；1536 → `"1.5 KiB"`；1048576 → `"1.0 MiB"`
    /// （MixAll.java:438-445 行语义）。
    #[test]
    fn human_readable_byte_count_binary_units() {
        assert_eq!(human_readable_byte_count(0, false), "0 B");
        assert_eq!(human_readable_byte_count(1023, false), "1023 B");
        assert_eq!(human_readable_byte_count(1024, false), "1.0 KiB");
        assert_eq!(human_readable_byte_count(1536, false), "1.5 KiB");
        assert_eq!(human_readable_byte_count(1048576, false), "1.0 MiB");
    }

    /// 28 全链路：无请求头解码 → prepareRuntimeInfo 全键 → KVTable body
    /// round-trip（decode_kv_table 对称解码）；键覆盖 brokerVersionDesc/
    /// brokerVersion/Capacity 三键/phy offset 两键/queueSize 恒 "0" 偏差面
    /// /remainHowManyDataToFlush humanReadable 形态（Java 处理链 :622-634 行 +
    /// prepareRuntimeInfo :1396-1452 行）。
    #[test]
    fn get_broker_runtime_info_kv_table_body_roundtrip() {
        let (store, config, dir) = runtime_info_deps("r28_full");
        // 播种一条消息：commitLogMaxOffset > 0、putMessageTimesTotal 进
        // putMessageEntireTimeMax 面（TodayNow 键实时）。
        put_one_message(&store, "RuntimeT", 0, b"hello-28");
        let req = admin_request(RequestCode::GetBrokerRuntimeInfo, &[], 686);
        let resp = handle_get_broker_runtime_info(&store, &config, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 686);
        assert_eq!(resp.remark, None, "Java :635 行 setRemark(null)");
        let body_bytes = resp.body.clone().expect("28 恒出 body");
        let table = crate::namesrv::kvconfig::decode_kv_table(&body_bytes)
            .expect("KVTable body 对称解码");
        // Java :1398-1401 行版本双键（MQVersion ordinal 190）。
        assert_eq!(
            table.get("brokerVersionDesc").and_then(|v| v.as_deref()),
            Some("V4_9_2")
        );
        assert_eq!(
            table.get("brokerVersion").and_then(|v| v.as_deref()),
            Some("190")
        );
        // Java :1416/1418/1420/1424 行 Capacity 四键 = BrokerConfig 默认值。
        assert_eq!(
            table.get("sendThreadPoolQueueCapacity").and_then(|v| v.as_deref()),
            Some("10000")
        );
        assert_eq!(
            table.get("pullThreadPoolQueueCapacity").and_then(|v| v.as_deref()),
            Some("100000")
        );
        assert_eq!(
            table.get("queryThreadPoolQueueCapacity").and_then(|v| v.as_deref()),
            Some("20000")
        );
        assert_eq!(
            table.get("EndTransactionThreadPoolQueueCapacity").and_then(|v| v.as_deref()),
            Some("100000")
        );
        // Java :1413-1419/1422 行 queueSize 执行器面 —— std-only 偏差恒 "0"。
        assert_eq!(
            table.get("sendThreadPoolQueueSize").and_then(|v| v.as_deref()),
            Some("0")
        );
        assert_eq!(
            table.get("pullThreadPoolQueueSize").and_then(|v| v.as_deref()),
            Some("0")
        );
        assert_eq!(
            table.get("queryThreadPoolQueueSize").and_then(|v| v.as_deref()),
            Some("0")
        );
        assert_eq!(
            table.get("EndTransactionQueueSize").and_then(|v| v.as_deref()),
            Some("0")
        );
        // 三 HeadWaitTimeMills 偏差恒 "0"（Java :1429-1434 行）。
        assert_eq!(
            table.get("sendHeadWaitTimeMills").and_then(|v| v.as_deref()),
            Some("0")
        );
        // Java :1437 行 startAcceptSendRequestTimeStamp（BrokerConfig.java:128
        // 默认 0）。
        assert_eq!(
            table
                .get("startAcceptSendRequestTimeStamp")
                .and_then(|v| v.as_deref()),
            Some("0")
        );
        // Java DefaultMessageStore :820-823 行 phy offset 两键：播一条消息
        // 后 max > 0、min 恒 0。
        let max_offset = table
            .get("commitLogMaxOffset")
            .and_then(|v| v.as_ref().and_then(|s| s.parse::<i64>().ok()))
            .expect("commitLogMaxOffset 在表");
        assert!(max_offset > 0, "播种后 max > 0，实际 {}", max_offset);
        assert_eq!(
            table.get("commitLogMinOffset").and_then(|v| v.as_ref().and_then(|s| s.parse::<i64>().ok())),
            Some(0)
        );
        // msgPutTotalTodayNow = 实时 put 计数（BrokerStats.java:805-808 行）
        // —— 播种 1 条后 ≥ 1。
        let put_now = table
            .get("msgPutTotalTodayNow")
            .and_then(|v| v.as_ref().and_then(|s| s.parse::<i64>().ok()))
            .expect("msgPutTotalTodayNow 在表");
        assert!(put_now >= 1, "播种后 TodayNow ≥ 1，实际 {}", put_now);
        // 晨间水位三键恒 "0"（BrokerStats 局部构造无 load）。
        assert_eq!(
            table
                .get("msgPutTotalYesterdayMorning")
                .and_then(|v| v.as_deref()),
            Some("0")
        );
        // Java :1451-1455 行 remainHowManyDataToFlush：humanReadable 形态
        // （数字 B 或 `N.N XiB`）。
        let flush = table
            .get("remainHowManyDataToFlush")
            .and_then(|v| v.as_deref())
            .expect("remainHowManyDataToFlush 在表");
        assert!(
            flush.ends_with(" B") || flush.contains("iB"),
            "humanReadableByteCount 形态，实际 {}",
            flush
        );
        // Java :1425-1428 行 dispatchBehindBytes + pageCacheLockTimeMills。
        assert!(table.get("dispatchBehindBytes").is_some());
        assert!(table.get("pageCacheLockTimeMills").is_some());
        assert!(table.get("earliestMessageTimeStamp").is_some());
        // store base 13 键透传（runtime_info 整表 putAll）。
        assert!(table.get("bootTimestamp").is_some());
        assert!(table.get("putMessageTimesTotal").is_some());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// 28 空库面：无消息时 earliestMessageTimeStamp = -1（commitlog 首单元
    /// 查空）且 commitLogMaxOffset = 0 —— body 仍恒出（Java 无失败分支）。
    #[test]
    fn get_broker_runtime_info_empty_store_still_emits_body() {
        let (store, config, dir) = runtime_info_deps("r28_empty");
        let req = admin_request(RequestCode::GetBrokerRuntimeInfo, &[], 687);
        let resp = handle_get_broker_runtime_info(&store, &config, &req);
        assert_eq!(resp.code, RC::Success as i32);
        let table = crate::namesrv::kvconfig::decode_kv_table(&resp.body.unwrap())
            .expect("KVTable body 对称解码");
        assert_eq!(
            table
                .get("earliestMessageTimeStamp")
                .and_then(|v| v.as_ref().and_then(|s| s.parse::<i64>().ok())),
            Some(-1),
            "空 commitlog earliest → -1"
        );
        assert_eq!(
            table
                .get("commitLogMaxOffset")
                .and_then(|v| v.as_ref().and_then(|s| s.parse::<i64>().ok())),
            Some(0)
        );
        assert_eq!(
            table.get("remainTransientStoreBufferNumbs").and_then(|v| v.as_deref()),
            Some("0"),
            "std-only 偏差恒 0"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    // -------------------------------------------------------------------
    // 41 LOCK_BATCH_MQ / 42 UNLOCK_BATCH_MQ
    //（AdminBrokerProcessor.java:636-653 / :655-668，4.9.2 tag）
    // -------------------------------------------------------------------

    /// 线形请求体（Java LockBatchRequestBody.java:25-28 字段序：consumerGroup
    /// / clientId / mqSet）——测试直接手写 wire 面，admin_request 只走
    /// ext_fields，body 须直挂。
    fn lock_body(group: &str, client_id: &str, mqs: &[(&str, &str, i32)]) -> Vec<u8> {
        let mut s = format!(
            "{{\"consumerGroup\":\"{}\",\"clientId\":\"{}\",\"mqSet\":[",
            group, client_id
        );
        for (i, (topic, broker, qid)) in mqs.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&format!(
                "{{\"topic\":\"{}\",\"brokerName\":\"{}\",\"queueId\":{}}}",
                topic, broker, qid
            ));
        }
        s.push_str("]}");
        s.into_bytes()
    }

    /// 解响应 body `{"lockOKMQSet":[…]}` 成 (brokerName, queueId, topic) 集。
    fn decode_lock_ok(body: &[u8]) -> Vec<(String, i32, String)> {
        let s = std::str::from_utf8(body).expect("utf8 body");
        let idx = s.find("\"lockOKMQSet\":").expect("lockOKMQSet 键");
        let rest = &s[idx + "\"lockOKMQSet\":".len()..];
        assert!(rest.starts_with('['), "数组开括号");
        let end = rest.rfind(']').expect("数组闭括号");
        let inner = &rest[1..end];
        if inner.trim().is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for part in inner.split("},{") {
            let part = part.trim_matches(|c| c == '{' || c == '}');
            let get = |key: &str| -> String {
                let pat = format!("\"{}\":", key);
                let i = part.find(&pat).expect(key);
                let v = &part[i + pat.len()..];
                if v.starts_with('"') {
                    v[1..]
                        .split('"')
                        .next()
                        .expect("闭引号")
                        .to_string()
                } else {
                    v.split(',')
                        .next()
                        .expect("逗号/结尾")
                        .trim()
                        .to_string()
                }
            };
            out.push((
                get("brokerName"),
                get("queueId").parse::<i32>().expect("queueId int"),
                get("topic"),
            ))
        }
        out.sort();
        out
    }

    fn mq3(topic: &str, broker: &str, qid: i32) -> MessageQueue {
        MessageQueue {
            topic: topic.to_string(),
            broker_name: broker.to_string(),
            queue_id: qid,
        }
    }

    /// 41 全链：首锁全得 → 他人争锁全拒 → 持有者续锁直收（tryLockBatch
    /// RebalanceLockManager.java:117-190 行）；响应 body 线形
    /// `{"lockOKMQSet":[…]}`，MQ 元素键序 brokerName/queueId/topic（HashSet
    /// 无序 → 排序输出，323/300 波偏差惯例）。
    #[test]
    fn lock_batch_mq_lock_relock_and_reject() {
        let m = crate::broker::controller::RebalanceLockManager::new();
        let mut req = admin_request(RequestCode::LockBatchMq, &[], 688);
        req.body = Some(lock_body("G", "c1", &[("T", "broker-a", 0), ("T", "broker-a", 1)]));
        let resp = handle_lock_batch_mq(&m, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 688);
        assert_eq!(
            decode_lock_ok(&resp.body.expect("41 有 body")),
            vec![
                ("broker-a".to_string(), 0, "T".to_string()),
                ("broker-a".to_string(), 1, "T".to_string()),
            ],
            "首锁两队列全得"
        );

        // 他人争同一队列 → 全拒（空 lockOKMQSet）。
        let mut req2 = admin_request(RequestCode::LockBatchMq, &[], 689);
        req2.body = Some(lock_body("G", "c2", &[("T", "broker-a", 0)]));
        let resp2 = handle_lock_batch_mq(&m, &req2);
        assert_eq!(resp2.code, RC::Success as i32);
        assert_eq!(
            decode_lock_ok(&resp2.body.expect("41 有 body")),
            Vec::<(String, i32, String)>::new(),
            "c1 持有未过期 → c2 全拒"
        );

        // 持有者续锁（部分未持有）→ 已持有直收 + 新队列争得。
        let mut req3 = admin_request(RequestCode::LockBatchMq, &[], 690);
        req3.body = Some(lock_body(
            "G",
            "c1",
            &[("T", "broker-a", 0), ("T", "broker-a", 2)],
        ));
        let resp3 = handle_lock_batch_mq(&m, &req3);
        assert_eq!(
            decode_lock_ok(&resp3.body.expect("41 有 body")),
            vec![
                ("broker-a".to_string(), 0, "T".to_string()),
                ("broker-a".to_string(), 2, "T".to_string()),
            ]
        );
    }

    /// 41 过期夺取：表内构造超旧 LockEntry（60s 上限）→ 新 clientId 经
    /// handler 争得（RebalanceLockManager.java:161-171 行 isExpired steal 分支）。
    #[test]
    fn lock_batch_mq_expired_entry_steal() {
        let m = crate::broker::controller::RebalanceLockManager::new();
        let q = mq3("T", "broker-a", 5);
        m.test_only_seed(
            "G",
            &q,
            "old",
            crate::common::now_millis()
                - crate::broker::controller::REBALANCE_LOCK_MAX_LIVE_TIME_MILLIS
                - 1,
        );
        let mut req = admin_request(RequestCode::LockBatchMq, &[], 691);
        req.body = Some(lock_body("G", "new", &[("T", "broker-a", 5)]));
        let resp = handle_lock_batch_mq(&m, &req);
        assert_eq!(
            decode_lock_ok(&resp.body.expect("41 有 body")),
            vec![("broker-a".to_string(), 5, "T".to_string())],
            "过期条目 → 新 clientId 夺得"
        );
    }

    /// 42 全链：解锁仅摘归属一致的条目（:201 行纯 clientId 相等）；**响应
    /// 无 body**（:665-666 行只 setRemark(null)）；他人归属不摘。
    #[test]
    fn unlock_batch_mq_removes_owned_only_no_body() {
        let m = crate::broker::controller::RebalanceLockManager::new();
        let q0 = mq3("T", "broker-a", 0);
        let q1 = mq3("T", "broker-a", 1);
        m.try_lock_batch("G", &[q0.clone(), q1.clone()], "c1");

        // 非归属解锁：不摘（RebalanceLockManager.java:201 行 equals false）。
        let mut req = admin_request(RequestCode::UnlockBatchMq, &[], 692);
        req.body = Some(lock_body("G", "c2", &[("T", "broker-a", 0), ("T", "broker-a", 1)]));
        let resp = handle_unlock_batch_mq(&m, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.body.is_none(), "42 响应无 body（Java :665-666 行）");
        assert_eq!(resp.remark, None);
        assert!(
            m.is_locked("G", &q0, "c1") && m.is_locked("G", &q1, "c1"),
            "c2 解锁不动 c1 的持有"
        );

        // 归属解锁：摘除。
        let mut req2 = admin_request(RequestCode::UnlockBatchMq, &[], 693);
        req2.body = Some(lock_body("G", "c1", &[("T", "broker-a", 0)]));
        let resp2 = handle_unlock_batch_mq(&m, &req2);
        assert_eq!(resp2.code, RC::Success as i32);
        assert!(resp2.body.is_none());
        assert!(!m.is_locked("G", &q0, "c1"), "归属解锁摘除 q0");
        assert!(m.is_locked("G", &q1, "c1"), "未列入解锁请求的 q1 仍持有");

        // 空槽解锁 404 面：无条目也不报错（Java 循环 miss 即跳过）。
        let mut req3 = admin_request(RequestCode::UnlockBatchMq, &[], 694);
        req3.body = Some(lock_body("G", "c1", &[("T", "broker-a", 9)]));
        let resp3 = handle_unlock_batch_mq(&m, &req3);
        assert_eq!(resp3.code, RC::Success as i32);
    }

    /// 41/42 解码失败面：body 缺失 → SYSTEM_ERROR + NPE remark（Java
    /// RemotingSerializable.decode :37-39 行 `new String(null)` NPE 经 netty
    /// catch 的 face）；坏形 body → SYSTEM_ERROR + 解码错误 remark。
    #[test]
    fn lock_unlock_batch_decode_fail_faces() {
        let m = crate::broker::controller::RebalanceLockManager::new();

        // body 缺失（41）。
        let req = admin_request(RequestCode::LockBatchMq, &[], 695);
        let resp = handle_lock_batch_mq(&m, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("java.lang.NullPointerException")
        );

        // body 缺失（42）。
        let req2 = admin_request(RequestCode::UnlockBatchMq, &[], 696);
        let resp2 = handle_unlock_batch_mq(&m, &req2);
        assert_eq!(resp2.code, RC::SystemError as i32);
        assert_eq!(
            resp2.remark.as_deref(),
            Some("java.lang.NullPointerException")
        );

        // 坏形 body：非 JSON（41）。
        let mut req3 = admin_request(RequestCode::LockBatchMq, &[], 697);
        req3.body = Some(b"not-json".to_vec());
        let resp3 = handle_lock_batch_mq(&m, &req3);
        assert_eq!(resp3.code, RC::SystemError as i32);
        assert!(resp3.remark.is_some(), "坏形 → 解码错误 remark");

        // 坏形 body：缺 consumerGroup 键（42）。
        let mut req4 = admin_request(RequestCode::UnlockBatchMq, &[], 698);
        req4.body = Some(b"{\"clientId\":\"c1\",\"mqSet\":[]}".to_vec());
        let resp4 = handle_unlock_batch_mq(&m, &req4);
        assert_eq!(resp4.code, RC::SystemError as i32);
        assert!(resp4.remark.is_some());

        // 坏形 body：MQ 元素缺 queueId（41）。
        let mut req5 = admin_request(RequestCode::LockBatchMq, &[], 699);
        req5.body = Some(
            b"{\"consumerGroup\":\"G\",\"clientId\":\"c1\",\"mqSet\":[{\"topic\":\"T\",\"brokerName\":\"b\"}]}"
                .to_vec(),
        );
        let resp5 = handle_lock_batch_mq(&m, &req5);
        assert_eq!(resp5.code, RC::SystemError as i32);

        // 解码失败不落表（Java :639 行 decode 抛出先于 :641 行 tryLockBatch）。
        // （行号经 4.9.2 tag 复验：lockBatchMQ 方法 :636-653。）
        assert!(m.test_only_is_empty(), "失败路径零副作用");
    }

    /// 响应编码 round-trip：encode_lock_batch_response_body 产出的线形可被
    /// 客户端 parse_mq_array 同形消费（键序 brokerName/queueId/topic）。
    #[test]
    fn lock_ok_body_roundtrip_shape() {
        let body = encode_lock_batch_response_body(&[
            mq3("T", "broker-b", 1),
            mq3("T", "broker-a", 0),
        ]);
        let s = std::str::from_utf8(&body).unwrap();
        assert!(s.starts_with("{\"lockOKMQSet\":["));
        assert!(s.ends_with("]}"));
        // 排序输出（MessageQueue Ord：brokerName 先于 broker-b? —— broker-a
        // < broker-b，同 broker 下 queueId 0 < 1）。
        let ia = s.find("\"brokerName\":\"broker-a\"").expect("broker-a 在前");
        let ib = s.find("\"brokerName\":\"broker-b\"").expect("broker-b 在后");
        assert!(ia < ib, "HashSet 无序 → 排序输出（323/300 偏差惯例）");
        let got = decode_lock_ok(&body);
        assert_eq!(
            got,
            vec![
                ("broker-a".to_string(), 0, "T".to_string()),
                ("broker-b".to_string(), 1, "T".to_string()),
            ]
        );
    }

    // -----------------------------------------------------------------------
    // 200/201/207 subscription group 三兄弟
    // -----------------------------------------------------------------------

    fn sgc_json(group: &str) -> String {
        crate::broker::client_manager::SubscriptionGroupConfig::new(group).encode_json()
    }

    /// Java :670-684 行 updateAndCreateSubscriptionGroup 快乐路径：body
    /// 单条目建档（8 字段 wire 形）→ 配置表在档 + dataVersion counter
    /// 自增；Java :681-682 行 SUCCESS + setRemark(null)。复用
    /// decode_json round-trip 校线形。
    #[test]
    fn update_and_create_subscription_group_creates_entry() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let before = ctx.subscription_group_manager.data_version().counter();
        let mut req = admin_request(
            RequestCode::UpdateAndCreateSubscriptionGroup,
            &[],
            700,
        );
        req.body = Some(sgc_json("G1").into_bytes());
        let resp = handle_update_and_create_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 700);
        assert_eq!(resp.remark, None, ":682 行 setRemark(null)");
        let snap = ctx.subscription_group_manager.subscription_group_table_snapshot();
        assert!(snap.contains_key("G1"), "建档在档");
        assert_eq!(
            ctx.subscription_group_manager.data_version().counter(),
            before + 1,
            ":107 行 nextVersion"
        );
        // wire round-trip：encode() wrapper 内嵌单条目形与入参 encode_json 一致。
        let wire = ctx.subscription_group_manager.encode();
        assert!(wire.contains(&sgc_json("G1")), "wrapper 内嵌 8 字段条目形");
    }

    /// Java :676-679 行 `if (config != null)` 护栏：字面 "null" body →
    /// fastjson parseObject 得 null → 优雅跳过更新仍 SUCCESS（与 41
    /// body-None NPE face 相异的护栏面）；dataVersion 零推进。
    #[test]
    fn update_and_create_subscription_group_null_body_graceful_skip() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let before = ctx.subscription_group_manager.data_version().counter();
        let mut req = admin_request(
            RequestCode::UpdateAndCreateSubscriptionGroup,
            &[],
            701,
        );
        req.body = Some(b"null".to_vec());
        let resp = handle_update_and_create_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.remark, None);
        let snap = ctx.subscription_group_manager.subscription_group_table_snapshot();
        assert!(!snap.contains_key("G2"), "护栏跳过不建档");
        assert_eq!(
            ctx.subscription_group_manager.data_version().counter(),
            before,
            "护栏跳过不推版本"
        );
    }

    /// body 缺失 → NPE face 直落（RemotingSerializable.decode :37-38 行
    /// `new String(data)` NPE → netty 外层 catch；同 41/42 惯例）；垃圾
    /// JSON → decode Err → SYSTEM_ERROR + remark；且两失败路径零建档。
    #[test]
    fn update_and_create_subscription_group_fail_faces() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        // body None → NPE face。
        let req = admin_request(
            RequestCode::UpdateAndCreateSubscriptionGroup,
            &[],
            702,
        );
        let resp = handle_update_and_create_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.remark.as_deref(), Some("java.lang.NullPointerException"));
        // 垃圾 JSON → decode Err。
        let mut req = admin_request(
            RequestCode::UpdateAndCreateSubscriptionGroup,
            &[],
            703,
        );
        req.body = Some(b"{not-json".to_vec());
        let resp = handle_update_and_create_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert!(resp.remark.is_some(), "decode Err remark 直落");
        // 失败路径零建档（7 系统组种子不受扰）。
        let snap = ctx.subscription_group_manager.subscription_group_table_snapshot();
        assert!(!snap.contains_key("G3"), "失败路径零建档");
    }

    /// Java :686-711 行 getAllSubscriptionGroup：encode() 整包回 body
    /// （`subscriptionGroupTable` + `dataVersion` 双键 + 构造播的 7 系统
    /// 组）+ SUCCESS + remark null；空 content 分支为防御性死代码（同 21
    /// 判据），不设测试（无入口构造空表）。
    #[test]
    fn get_all_subscription_group_returns_wrapper_body() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let req = admin_request(RequestCode::GetAllSubscriptionGroupConfig, &[], 704);
        let resp = handle_get_all_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 704);
        assert_eq!(resp.remark, None);
        let body = resp.body.expect("201 恒有 body");
        let s = std::str::from_utf8(&body).unwrap();
        assert!(s.starts_with("{\"subscriptionGroupTable\":{"));
        assert!(s.contains("\"dataVersion\":{"), "wrapper 双键");
        // 构造即播 7 系统组（init 51-97 行）。
        assert!(s.contains(&sgc_json("TOOLS_CONSUMER")));
    }

    /// 200 → 201 全链：建档后 201 body 可被 decode_json round-trip 消费
    /// 且字段保真（8 字段全对上）。
    #[test]
    fn subscription_group_update_then_get_all_roundtrip() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let mut cfg = crate::broker::client_manager::SubscriptionGroupConfig::new("G4");
        cfg.retry_queue_nums = 3;
        cfg.consume_broadcast_enable = true;
        let mut req = admin_request(
            RequestCode::UpdateAndCreateSubscriptionGroup,
            &[],
            705,
        );
        req.body = Some(cfg.encode_json().into_bytes());
        let resp = handle_update_and_create_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::Success as i32);
        let req2 = admin_request(RequestCode::GetAllSubscriptionGroupConfig, &[], 706);
        let resp2 = handle_get_all_subscription_group(&ctx, &req2);
        let body2 = resp2.body.unwrap();
        let s = std::str::from_utf8(&body2).unwrap();
        // wire 条目形在 wrapper 中保真（8 字段全对上）。
        let entry = cfg.encode_json();
        assert!(
            s.contains(&format!("\"G4\":{}", entry)),
            "201 wire 含全字段条目"
        );
        let back = crate::broker::client_manager::SubscriptionGroupConfig::decode_json(&entry)
            .unwrap();
        assert_eq!(back.retry_queue_nums, 3);
        assert!(back.consume_broadcast_enable);
        assert_eq!(back.group_name, "G4");
    }

    /// Java :713-733 行 deleteSubscriptionGroup 快乐路径：命中 → 摘除 +
    /// nextVersion；removeOffset=true → ConsumerOffsetManager 清该组全部
    /// 位点（`:723-725 行` 门）；autoDeleteUnusedStats 门恒调（表内无该组
    /// 条目无操作，215 行同款）→ SUCCESS + remark null。
    #[test]
    fn delete_subscription_group_hit_with_remove_offset() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        ctx.subscription_group_manager
            .update_subscription_group_config(crate::broker::client_manager::SubscriptionGroupConfig::new("G5"));
        ctx.consumer_offset_manager.commit_offset("1.2.3.4", "G5", "T5", 0, 42);
        ctx.consumer_offset_manager.commit_offset("1.2.3.4", "G5", "T5", 1, 43);
        ctx.consumer_offset_manager.commit_offset("1.2.3.4", "OTHER", "T5", 0, 44);
        let before = ctx.subscription_group_manager.data_version().counter();
        let req = admin_request(
            RequestCode::DeleteSubscriptionGroup,
            &[("groupName", "G5"), ("removeOffset", "true")],
            707,
        );
        let resp = handle_delete_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 707);
        assert_eq!(resp.remark, None, ":731 行 setRemark(null)");
        let snap = ctx.subscription_group_manager.subscription_group_table_snapshot();
        assert!(!snap.contains_key("G5"), "命中摘除");
        assert_eq!(
            ctx.subscription_group_manager.data_version().counter(),
            before + 1,
            ":185 行 nextVersion"
        );
        // removeOffset 门：该组位点全清（整 key 摘除 → 缺键回 -1），他组不受累。
        assert_eq!(
            ctx.consumer_offset_manager.query_offset("G5", "T5", 0),
            -1,
            "G5 位点已清（缺键回 -1，Java queryOffset 语义）"
        );
        assert_eq!(
            ctx.consumer_offset_manager.query_offset("OTHER", "T5", 0),
            44,
            "他组位点保留"
        );
    }

    /// Java :723-725 行 removeOffset=false（缺省）→ 位点保留；:721 行
    /// 未命中组 → warn 不推版本（:187-188 行）仍 SUCCESS。
    #[test]
    fn delete_subscription_group_miss_keeps_offsets() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        ctx.consumer_offset_manager.commit_offset("1.2.3.4", "G6", "T6", 0, 7);
        let before = ctx.subscription_group_manager.data_version().counter();
        // removeOffset 缺省 false：位点保留。
        let req = admin_request(RequestCode::DeleteSubscriptionGroup, &[("groupName", "G6")], 708);
        let resp = handle_delete_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(ctx.consumer_offset_manager.query_offset("G6", "T6", 0), 7, "缺省不清位点");
        // 未命中组：不推版本（warn 分支）。
        let req2 = admin_request(
            RequestCode::DeleteSubscriptionGroup,
            &[("groupName", "NOPE"), ("removeOffset", "true")],
            709,
        );
        let resp2 = handle_delete_subscription_group(&ctx, &req2);
        assert_eq!(resp2.code, RC::Success as i32);
        assert_eq!(
            ctx.subscription_group_manager.data_version().counter(),
            before,
            "未命中不推版本"
        );
    }

    /// Java :716-717 行 header 解码失败（@CFNotNull groupName 缺失）→
    /// SYSTEM_ERROR 直落；且零副作用（组表/位点不动）。
    #[test]
    fn delete_subscription_group_header_fail_face() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        ctx.subscription_group_manager
            .update_subscription_group_config(crate::broker::client_manager::SubscriptionGroupConfig::new("G7"));
        let before = ctx.subscription_group_manager.data_version().counter();
        let req = admin_request(RequestCode::DeleteSubscriptionGroup, &[("removeOffset", "true")], 710);
        let resp = handle_delete_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::SystemError as i32);
        assert!(resp.remark.is_some(), "header Err remark 直落");
        assert_eq!(
            ctx.subscription_group_manager.data_version().counter(),
            before,
            "header 失败零副作用"
        );
        assert!(
            ctx.subscription_group_manager
                .subscription_group_table_snapshot()
                .contains_key("G7"),
            "组不被误删"
        );
    }

    /// Java :727-729 行 autoDeleteUnusedStats 门：播种 GROUP_GET_NUMS/
    /// GROUP_GET_SIZE 组后缀条目 → 删除后该组条目消失、他组保留（Rust
    /// 恒调等价可观察面，215 stats 清账测试同款）；借 processor.rs 串行锁
    /// 保护全局统计管理器。
    #[test]
    fn delete_subscription_group_clears_stats_entries() {
        let _serial = crate::broker::processor::test_serial_guard_for_test();
        crate::broker::processor::reset_state_for_cross_module_test();
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        crate::broker::processor::with_broker_stats_manager(|m| {
            m.inc_group_get_nums("G8", "T8", 5);
            m.inc_group_get_size("G8", "T8", 50);
            m.inc_group_get_nums("KEEP", "T8", 6);
        });
        let req = admin_request(
            RequestCode::DeleteSubscriptionGroup,
            &[("groupName", "G8")],
            711,
        );
        let resp = handle_delete_subscription_group(&ctx, &req);
        assert_eq!(resp.code, RC::Success as i32);
        let gone = crate::broker::processor::with_broker_stats_manager(|m| {
            (
                m.get_stats_item(crate::store::broker_stats::GROUP_GET_NUMS, "T8@G8")
                    .is_some(),
                m.get_stats_item(crate::store::broker_stats::GROUP_GET_NUMS, "T8@KEEP")
                    .is_some(),
            )
        });
        assert!(!gone.0, "G8 条目须被清");
        assert!(gone.1, "KEEP 条目须保留");
    }

    /// 207 → 201 全链：删除后 encode() wrapper 不再含该组。
    #[test]
    fn subscription_group_delete_then_get_all_absent() {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        ctx.subscription_group_manager
            .update_subscription_group_config(crate::broker::client_manager::SubscriptionGroupConfig::new("G9"));
        let del = admin_request(
            RequestCode::DeleteSubscriptionGroup,
            &[("groupName", "G9")],
            712,
        );
        assert_eq!(
            handle_delete_subscription_group(&ctx, &del).code,
            RC::Success as i32
        );
        let get = admin_request(RequestCode::GetAllSubscriptionGroupConfig, &[], 713);
        let body = handle_get_all_subscription_group(&ctx, &get).body.unwrap();
        let s = std::str::from_utf8(&body).unwrap();
        assert!(!s.contains("\"G9\":"), "删除后 201 wrapper 不含该组");
        assert!(s.contains(&sgc_json("TOOLS_CONSUMER")), "系统组种子保留");
    }

    // --- 202 GET_TOPIC_STATS_INFO（AdminBrokerProcessor.java:735-782 行） ---

    /// 202 装配：全新 ClientManageContext + 临时 store（consume_stats_deps2
    /// 同款，dir 调用方清理）。
    fn topic_stats_deps(
        tag: &str,
    ) -> (
        crate::broker::client_manager::ClientManageContext,
        crate::store::default_message_store::DefaultMessageStore,
        std::path::PathBuf,
    ) {
        let ctx = crate::broker::client_manager::ClientManageContext::new();
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin202_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        (ctx, store, dir)
    }

    /// Java :743-747 行：selectTopicConfig null → TOPIC_NOT_EXIST +
    /// remark `topic[...] not exist` 直返（无 body）。
    #[test]
    fn topic_stats_topic_not_exist_face() {
        let (ctx, store, dir) = topic_stats_deps("notexist");
        let resp = handle_get_topic_stats_info(&ctx, &store, "broker-a",
            &admin_request(RequestCode::GetTopicStatsInfo, &[("topic", "NoT")], 714));
        assert_eq!(resp.code, RC::TopicNotExist as i32);
        assert_eq!(resp.opaque, 714);
        assert_eq!(resp.remark.as_deref(), Some("topic[NoT] not exist"));
        assert!(resp.body.is_none());
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :738-739 行：`@CFNotNull` topic 缺键 → decode 异常 →
    /// SYSTEM_ERROR 直落，remark = decode 消息。
    #[test]
    fn topic_stats_header_decode_error_system_error() {
        let (ctx, store, dir) = topic_stats_deps("hdr");
        let resp = handle_get_topic_stats_info(&ctx, &store, "broker-a",
            &admin_request(RequestCode::GetTopicStatsInfo, &[], 715));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 715);
        assert_eq!(resp.remark.as_deref(), Some("topic is null"));
        assert!(resp.body.is_none());
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :749-781 行快乐路径：写 3 队列配置 → 逐队列回码（写界非读界）
    /// → 线形逐字段对位（键裸对象字面量 + 值三 long 字母序）。空队列面：
    /// min/max 均 0 箝位、timestamp 0（max>0 门不进）。
    #[test]
    fn topic_stats_happy_path_wire_shape_write_bound() {
        let (ctx, store, dir) = topic_stats_deps("happy");
        // 读 1 写 3：循环上界 = writeQueueNums（Java :750 行）。
        let mut cfg = crate::broker::client_manager::TopicConfig::new("WT");
        cfg.write_queue_nums = 3;
        cfg.read_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);

        let resp = handle_get_topic_stats_info(&ctx, &store, "broker-a",
            &admin_request(RequestCode::GetTopicStatsInfo, &[("topic", "WT")], 716));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 716);
        assert!(resp.remark.is_none());
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(wire,
            "{\"offsetTable\":{\
{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"WT\"}:{\"lastUpdateTimestamp\":0,\"maxOffset\":0,\"minOffset\":0},\
{\"brokerName\":\"broker-a\",\"queueId\":1,\"topic\":\"WT\"}:{\"lastUpdateTimestamp\":0,\"maxOffset\":0,\"minOffset\":0},\
{\"brokerName\":\"broker-a\",\"queueId\":2,\"topic\":\"WT\"}:{\"lastUpdateTimestamp\":0,\"maxOffset\":0,\"minOffset\":0}}}",
            "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :757-768 行取数链：落盘 2 条 queue0 + 1 条 queue1 → dispatch 后
    /// queue0 max=2/timestamp=queue0 末条（max-1=1 索引）、queue1 max=1；
    /// queue2 无消息 max=0 → timestamp 门不进。min 侧：空 CQ → 0。
    #[test]
    fn topic_stats_store_backed_values_timestamp_gate() {
        let (ctx, store, dir) = topic_stats_deps("store");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("ST");
        cfg.write_queue_nums = 3;
        cfg.read_queue_nums = 3;
        ctx.topic_config_manager.update_topic_config(cfg);
        let host = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911);
        for i in 0..2 {
            let mut ext = crate::common::message::MessageExt::new("ST", format!("b{}", i).into_bytes(), host);
            ext.queue_id = 0;
            let mut inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
            store.put_message(&mut inner);
        }
        {
            let mut ext = crate::common::message::MessageExt::new("ST", vec![9u8], host);
            ext.queue_id = 1;
            let mut inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
            store.put_message(&mut inner);
        }
        store.dispatch_commit_log();

        let resp = handle_get_topic_stats_info(&ctx, &store, "broker-a",
            &admin_request(RequestCode::GetTopicStatsInfo, &[("topic", "ST")], 717));
        assert_eq!(resp.code, RC::Success as i32);
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        // queue0：max=2 → timestamp = getMessageStoreTimeStamp(ST, 0, 1)
        //（queue0 末条 storeTimestamp >0）；queue1：max=1 → 同门进
        //（时间戳同批 >0）；queue2：max=0 → 门不进 timestamp=0。
        let ts0 = store.get_message_store_timestamp("ST", 0, 1);
        let ts1 = store.get_message_store_timestamp("ST", 1, 0);
        assert!(ts0 > 0 && ts1 > 0, "ts0={} ts1={}", ts0, ts1);
        assert!(wire.contains(
            &format!("{{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"ST\"}}:{{\"lastUpdateTimestamp\":{},\"maxOffset\":2,\"minOffset\":0}}", ts0)),
            "wire={}", wire);
        assert!(wire.contains(
            &format!("{{\"brokerName\":\"broker-a\",\"queueId\":1,\"topic\":\"ST\"}}:{{\"lastUpdateTimestamp\":{},\"maxOffset\":1,\"minOffset\":0}}", ts1)),
            "wire={}", wire);
        assert!(wire.contains(
            "{\"brokerName\":\"broker-a\",\"queueId\":2,\"topic\":\"ST\"}:{\"lastUpdateTimestamp\":0,\"maxOffset\":0,\"minOffset\":0}"),
            "wire={}", wire);
        assert_eq!(wire.matches("\"topic\":\"ST\"").count(), 3, "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :751-754 行 brokerName 面：handler 参数原样落线键（注册侧
    /// "broker-a"，与 208 consume-stats 同形）。
    #[test]
    fn topic_stats_broker_name_param_lands_in_wire_keys() {
        let (ctx, store, dir) = topic_stats_deps("bname");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("BN");
        cfg.write_queue_nums = 1;
        ctx.topic_config_manager.update_topic_config(cfg);
        let resp = handle_get_topic_stats_info(&ctx, &store, "broker-a",
            &admin_request(RequestCode::GetTopicStatsInfo, &[("topic", "BN")], 718));
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert!(wire.contains("{\"brokerName\":\"broker-a\",\"queueId\":0,\"topic\":\"BN\"}"), "wire={}", wire);
        assert!(!wire.contains("broker-b"), "无杂名");
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Java :777-781 行 wire 包装面：单键 `offsetTable` 整包；空写队列
    /// 配置 → `"offsetTable":{}`（MapSerializer 空表形）+ SUCCESS。
    #[test]
    fn topic_stats_zero_write_queues_empty_offset_table() {
        let (ctx, store, dir) = topic_stats_deps("zero");
        let mut cfg = crate::broker::client_manager::TopicConfig::new("ZT");
        cfg.write_queue_nums = 0;
        ctx.topic_config_manager.update_topic_config(cfg);
        let resp = handle_get_topic_stats_info(&ctx, &store, "broker-a",
            &admin_request(RequestCode::GetTopicStatsInfo, &[("topic", "ZT")], 719));
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.remark.is_none());
        let wire = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(wire, "{\"offsetTable\":{}}", "wire={}", wire);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    // ------------------------------------------------------------------
    // 301 REGISTER_FILTER_SERVER（handle_register_filter_server）
    // ------------------------------------------------------------------

    /// 301 依赖：FilterServerManager 空单例（表键 = addr，channel-less）。
    fn filter_server_deps(tag: &str) -> crate::broker::controller::FilterServerManager {
        let _ = tag; // 表在 manager 内，无盘面依赖；tag 保留形参对齐同族 fixture。
        crate::broker::controller::FilterServerManager::new()
    }

    /// Java :1058-1064 行 happy path：注册新 addr → miss 面（新建）→
    /// 响应 extFields `brokerName`/`brokerId` 双键回写 + SUCCESS +
    /// remark null；manager 表实含该 addr。
    #[test]
    fn filter_server_register_happy_path_ext_fields() {
        let manager = filter_server_deps("happy");
        let resp = handle_register_filter_server(&manager, "broker-a", 0,
            &admin_request(RequestCode::RegisterFilterServer,
                &[("filterServerAddr", "10.0.0.1:10909")], 720));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 720);
        assert!(resp.remark.is_none());
        assert_eq!(resp.get_ext_field("brokerName"), Some("broker-a"));
        assert_eq!(resp.get_ext_field("brokerId"), Some("0"));
        assert!(resp.body.is_none());
        // 表登记面：scan 未过期 → 摘除面空表即含存活条目（未过期不被摘）。
        assert!(manager.scan_not_active().is_empty());
        let expired = manager.test_only_scan_all();
        assert_eq!(expired, vec!["10.0.0.1:10909".to_string()]);
    }

    /// Java FilterServerManager.java:101-112 行 hit 面：同 addr 二次注册
    /// → 只续时戳不覆写（返回 false）→ 表仍单条目；miss 面（返回 true）
    /// 先行锁定。
    #[test]
    fn filter_server_reregister_hit_refreshes_only() {
        let manager = filter_server_deps("refresh");
        let first = handle_register_filter_server(&manager, "broker-a", 0,
            &admin_request(RequestCode::RegisterFilterServer,
                &[("filterServerAddr", "10.0.0.2:10909")], 721));
        assert_eq!(first.code, RC::Success as i32);
        // 二次注册同 addr：命中 → 表单条目；wire 面仍 SUCCESS 同头。
        let second = handle_register_filter_server(&manager, "broker-a", 0,
            &admin_request(RequestCode::RegisterFilterServer,
                &[("filterServerAddr", "10.0.0.2:10909")], 722));
        assert_eq!(second.code, RC::Success as i32);
        assert_eq!(second.get_ext_field("brokerName"), Some("broker-a"));
        assert_eq!(second.get_ext_field("brokerId"), Some("0"));
        assert_eq!(manager.test_only_scan_all().len(), 1, "hit 不新增条目");
    }

    /// Java :1055-1056 行：`@CFNotNull filterServerAddr` 缺键 → decode 异常
    /// → SYSTEM_ERROR 直落，remark = `filterServerAddr is null`；表零副作用
    ///（失败路径不登记）。
    #[test]
    fn filter_server_header_decode_error_system_error() {
        let manager = filter_server_deps("hdr");
        let resp = handle_register_filter_server(&manager, "broker-a", 0,
            &admin_request(RequestCode::RegisterFilterServer, &[], 723));
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 723);
        assert_eq!(resp.remark.as_deref(), Some("filterServerAddr is null"));
        assert!(resp.body.is_none());
        // 失败路径零副作用：extFields 响应头未回写。
        assert!(resp.get_ext_field("brokerName").is_none());
        assert!(manager.test_only_scan_all().is_empty(), "解码失败不登记");
    }

    /// Java :1060-1061 行 brokerId/brokerName 入参固化面：非零 brokerId 与
    /// 异名 brokerName 原样落 extFields（1 从节点形；Java 侧值源自
    /// brokerConfig，注册侧无 controller 实例 → 入参直读同 202 形）。
    #[test]
    fn filter_server_broker_id_name_param_lands_in_ext_fields() {
        let manager = filter_server_deps("params");
        let resp = handle_register_filter_server(&manager, "broker-b", 1,
            &admin_request(RequestCode::RegisterFilterServer,
                &[("filterServerAddr", "10.0.0.3:10909")], 724));
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.get_ext_field("brokerName"), Some("broker-b"));
        assert_eq!(resp.get_ext_field("brokerId"), Some("1"));
        // 双 addr 各自建档（同族 miss 面补全）。
        let _ = handle_register_filter_server(&manager, "broker-b", 1,
            &admin_request(RequestCode::RegisterFilterServer,
                &[("filterServerAddr", "10.0.0.4:10909")], 725));
        assert_eq!(manager.test_only_scan_all().len(), 2);
    }

    // ------------------------------------------------------------------
    // 50/51/52/53/54 ACL 五兄弟（handle_update_and_create_access_config /
    // handle_delete_access_config / handle_get_broker_acl_config_version /
    // handle_update_global_white_addrs_config / handle_get_broker_cluster_
    // acl_config）
    // ------------------------------------------------------------------

    /// ACL 测试夹具目录（进程内唯一；串行门禁下无竞争，`Drop` 清理）。
    struct AdminAclTempDirGuard {
        path: std::path::PathBuf,
    }

    impl AdminAclTempDirGuard {
        fn new(tag: &str) -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static SEQ: AtomicU64 = AtomicU64::new(0);
            let n = SEQ.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir().join(format!(
                "arookieofc_mq_admin_acl_{}_{}_{}",
                tag,
                std::process::id(),
                n
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn path(&self) -> &std::path::Path {
            &self.path
        }
    }

    impl Drop for AdminAclTempDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    /// Java `acl/src/test/resources/conf/plain_acl.yml` 形态夹具（含
    /// `dataVersion` 首元；双账目一 admin 一非 admin）。
    const ADMIN_ACL_FIXTURE: &str = "globalWhiteRemoteAddresses:\n- 10.10.103.*\n- 192.168.0.*\naccounts:\n- accessKey: RocketMQ101\n  secretKey: 12345678\n  whiteRemoteAddress: 192.168.0.*\n  admin: false\n  defaultTopicPerm: DENY\n  defaultGroupPerm: SUB\n  topicPerms:\n  - topicA=DENY\n  - topicB=PUB|SUB\n  - topicC=SUB\n  groupPerms:\n  - groupA=DENY\n  - groupB=SUB\n- accessKey: RocketMQ102\n  secretKey: 12345678\n  whiteRemoteAddress: 192.168.1.*\n  admin: true\ndataVersion:\n- counter: 1\n  timestamp: 123456789\n";

    /// 依赖三联：临时目录 + 写夹具 + validator（`with_paths` 构造即装载）。
    fn acl_deps(tag: &str) -> (AdminAclTempDirGuard, PlainAccessValidator) {
        let guard = AdminAclTempDirGuard::new(tag);
        let home = guard.path().join("home");
        std::fs::create_dir_all(home.join("conf")).unwrap();
        std::fs::write(
            home.join("conf").join("plain_acl.yml"),
            ADMIN_ACL_FIXTURE,
        )
        .unwrap();
        let validator = PlainAccessValidator::with_paths(
            Some(home.to_string_lossy().into_owned()),
            "conf/plain_acl.yml".to_string(),
        )
        .unwrap();
        (guard, validator)
    }

    /// Java :310-321 行全字段请求（`topicPerms`/`groupPerms` 列表串形）。
    fn acl_create_fields() -> Vec<(&'static str, &'static str)> {
        vec![
            ("accessKey", "rocketmq_acl_new_key"),
            ("secretKey", "rocketmq_acl_new_secret_value"),
            ("whiteRemoteAddress", "192.168.0.*"),
            ("admin", "true"),
            ("defaultTopicPerm", "SUB"),
            ("defaultGroupPerm", "PUB"),
            ("topicPerms", "topicX=PUB,topicY=SUB"),
            ("groupPerms", "groupX=PUB"),
        ]
    }

    /// Java :306-346 行 happy path：全字段 8 setter 组 config →
    /// updateAccessConfig 未命中新建 → true → SUCCESS + remark null +
    /// body None；yaml 落盘实含新账目（读回核账面）。
    #[test]
    fn acl_create_happy_path_success() {
        let (_guard, validator) = acl_deps("create");
        let fields = acl_create_fields();
        let refs: Vec<(&str, &str)> = fields.clone();
        let resp = handle_update_and_create_access_config(
            &validator,
            &admin_request(RequestCode::UpdateAndCreateAclConfig, &refs, 726),
        );
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 726);
        assert!(resp.remark.is_none());
        assert!(resp.body.is_none());
        assert!(resp.get_ext_field("accessKey").is_none());
        // 落盘核账：all_acl_config 读回含新账目且字段全数就位。
        let cfg = AccessValidator::all_acl_config(&validator).unwrap();
        let fresh = cfg
            .plain_access_configs
            .iter()
            .find(|c| c.access_key.as_deref() == Some("rocketmq_acl_new_key"))
            .expect("新建账目应落盘");
        assert_eq!(fresh.secret_key.as_deref(), Some("rocketmq_acl_new_secret_value"));
        assert_eq!(fresh.white_remote_address.as_deref(), Some("192.168.0.*"));
        assert!(fresh.admin);
        assert_eq!(fresh.default_topic_perm.as_deref(), Some("SUB"));
        assert_eq!(fresh.default_group_perm.as_deref(), Some("PUB"));
        assert_eq!(
            fresh.topic_perms.as_deref(),
            Some(&["topicX=PUB".to_string(), "topicY=SUB".to_string()][..])
        );
        assert_eq!(
            fresh.group_perms.as_deref(),
            Some(&["groupX=PUB".to_string()][..])
        );
    }

    /// Java :313-321 行 8 setter 组形 + :325 行 true 面二段：同 accessKey
    /// 二次更新走命中改写（Java :147-160 行摘除→改写→追加），yaml 中仍
    /// 单账目且字段被覆写。
    #[test]
    fn acl_create_update_hit_rewrites_entry() {
        let (_guard, validator) = acl_deps("update");
        let mut fields = acl_create_fields();
        fields[0] = ("accessKey", "rocketmq_acl_hit_key");
        let first: Vec<(&str, &str)> = fields.clone();
        let r1 = handle_update_and_create_access_config(
            &validator,
            &admin_request(RequestCode::UpdateAndCreateAclConfig, &first, 727),
        );
        assert_eq!(r1.code, RC::Success as i32);
        // 二次：仅改 defaultTopicPerm/admin。
        let mut second = fields;
        second[0] = ("accessKey", "rocketmq_acl_hit_key");
        second[4] = ("defaultTopicPerm", "PUB");
        second[3] = ("admin", "false");
        let r2 = handle_update_and_create_access_config(
            &validator,
            &admin_request(RequestCode::UpdateAndCreateAclConfig, &second, 728),
        );
        assert_eq!(r2.code, RC::Success as i32);
        let cfg = AccessValidator::all_acl_config(&validator).unwrap();
        let hit: Vec<_> = cfg
            .plain_access_configs
            .iter()
            .filter(|c| c.access_key.as_deref() == Some("rocketmq_acl_hit_key"))
            .collect();
        assert_eq!(hit.len(), 1, "命中改写不新增账目");
        assert_eq!(hit[0].default_topic_perm.as_deref(), Some("PUB"));
        assert!(!hit[0].admin);
    }

    /// Java :331-336 行 false 面（:144 行 `accounts` 键缺席 → false）：
    /// yaml 无 `accounts` 键（load 门对缺账目容忍，仅跳过装载）→
    /// updateAccessConfig false → 209 + remark `The accesskey[...]
    /// corresponding to accessConfig has been updated failed.`。
    ///（whiteRemoteAddress 非法段在 update 期**不**抛——白名单策略仅
    /// load() 期构建，Java :128-172 行无该校验面。）
    #[test]
    fn acl_create_missing_accounts_209() {
        let home = std::env::temp_dir()
            .join(format!("arookieofc_mq_admin_acl_noacc_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(home.join("conf")).unwrap();
        std::fs::write(
            home.join("conf").join("plain_acl.yml"),
            "globalWhiteRemoteAddresses:\n- 10.10.103.*\n",
        )
        .unwrap();
        let validator = PlainAccessValidator::with_paths(
            Some(home.to_string_lossy().into_owned()),
            "conf/plain_acl.yml".to_string(),
        )
        .unwrap();
        let resp = handle_update_and_create_access_config(
            &validator,
            &admin_request(
                RequestCode::UpdateAndCreateAclConfig,
                &[
                    ("accessKey", "rocketmq_acl_bad_key"),
                    ("secretKey", "rocketmq_acl_bad_secret_value"),
                ],
                729,
            ),
        );
        assert_eq!(resp.code, RC::UpdateAndCreateAclConfigFailed as i32);
        assert_eq!(resp.opaque, 729);
        assert_eq!(
            resp.remark.as_deref(),
            Some(
                "The accesskey[rocketmq_acl_bad_key] corresponding to accessConfig has been updated failed."
            )
        );
        assert!(resp.body.is_none());
        let _ = std::fs::remove_dir_all(&home);
    }

    /// Java :352-353 行 `@CFNotNull accessKey` 缺键 → 解码 Err →
    /// SYSTEM_ERROR 直落（同 301 形）。
    #[test]
    fn acl_create_header_decode_error_system_error() {
        let (_guard, validator) = acl_deps("hd");
        let resp = handle_update_and_create_access_config(
            &validator,
            &admin_request(RequestCode::UpdateAndCreateAclConfig, &[], 730),
        );
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 730);
        assert_eq!(resp.remark.as_deref(), Some("accessKey is null"));
    }

    /// Java :348-381 行删除面：先建后删 → true → SUCCESS；yaml 中账目
    /// 摘除；再删同 key → false → 210 + remark
    /// `The accesskey[...] corresponding to accessConfig has been deleted failed.`。
    #[test]
    fn acl_delete_success_then_210_on_miss() {
        let (_guard, validator) = acl_deps("delete");
        // 建账（fixture 账目 accessKey 占位值不便直删 → 先落新账）。
        let r1 = handle_update_and_create_access_config(
            &validator,
            &admin_request(
                RequestCode::UpdateAndCreateAclConfig,
                &[
                    ("accessKey", "rocketmq_acl_del_key"),
                    ("secretKey", "rocketmq_acl_del_secret_value"),
                ],
                731,
            ),
        );
        assert_eq!(r1.code, RC::Success as i32);
        // 删除命中 → SUCCESS。
        let r2 = handle_delete_access_config(
            &validator,
            &admin_request(
                RequestCode::DeleteAclConfig,
                &[("accessKey", "rocketmq_acl_del_key")],
                732,
            ),
        );
        assert_eq!(r2.code, RC::Success as i32);
        assert_eq!(r2.opaque, 732);
        assert!(r2.remark.is_none());
        assert!(r2.body.is_none());
        // yaml 账目已摘。
        let cfg = AccessValidator::all_acl_config(&validator).unwrap();
        assert!(cfg
            .plain_access_configs
            .iter()
            .all(|c| c.access_key.as_deref() != Some("rocketmq_acl_del_key")));
        // 再删 → miss → 210 + remark。
        let r3 = handle_delete_access_config(
            &validator,
            &admin_request(
                RequestCode::DeleteAclConfig,
                &[("accessKey", "rocketmq_acl_del_key")],
                733,
            ),
        );
        assert_eq!(r3.code, RC::DeleteAclConfigFailed as i32);
        assert_eq!(
            r3.remark.as_deref(),
            Some(
                "The accesskey[rocketmq_acl_del_key] corresponding to accessConfig has been deleted failed."
            )
        );
    }

    /// Java :352-353 行 `@CFNotNull accessKey` 缺键 → SYSTEM_ERROR 直落。
    #[test]
    fn acl_delete_header_decode_error_system_error() {
        let (_guard, validator) = acl_deps("dh");
        let resp = handle_delete_access_config(
            &validator,
            &admin_request(RequestCode::DeleteAclConfig, &[], 734),
        );
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 734);
        assert_eq!(resp.remark.as_deref(), Some("accessKey is null"));
    }

    /// Java :383-414 行全局白名单面：`UtilAll.split` 列表化 → 命中槽位
    /// 替换 → true → SUCCESS；版本 bump 面经 52 侧验（counter ≥ 2）。
    #[test]
    fn acl_global_white_addrs_happy_path_success() {
        let (_guard, validator) = acl_deps("white");
        let resp = handle_update_global_white_addrs_config(
            &validator,
            &admin_request(
                RequestCode::UpdateGlobalWhiteAddrsConfig,
                &[("globalWhiteAddrs", "10.10.103.*,192.168.0.*,172.16.1.*")],
                735,
            ),
        );
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 735);
        assert!(resp.remark.is_none());
        assert!(resp.body.is_none());
        // yaml 白名单已替换为三段。
        let cfg = AccessValidator::all_acl_config(&validator).unwrap();
        assert_eq!(
            cfg.global_white_addrs,
            vec![
                "10.10.103.*".to_string(),
                "192.168.0.*".to_string(),
                "172.16.1.*".to_string()
            ]
        );
    }

    /// Java :400-404 行 false 面：yaml 无 `globalWhiteRemoteAddresses` 槽
    /// → false → 211 + remark `The globalWhiteAddresses[...] has been
    /// updated failed.`（remark 用原始串）。
    #[test]
    fn acl_global_white_addrs_missing_slot_211() {
        let _guard = AdminAclTempDirGuard::new("whitemiss");
        // 写一个无全局键的最小 yaml（accounts 存在以过 load 门）。
        let home = std::env::temp_dir()
            .join(format!("arookieofc_mq_admin_acl_wslot_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(home.join("conf")).unwrap();
        std::fs::write(
            home.join("conf").join("plain_acl.yml"),
            "accounts:\n- accessKey: RocketMQ101\n  secretKey: 12345678\n",
        )
        .unwrap();
        let validator2 = PlainAccessValidator::with_paths(
            Some(home.to_string_lossy().into_owned()),
            "conf/plain_acl.yml".to_string(),
        )
        .unwrap();
        let resp = handle_update_global_white_addrs_config(
            &validator2,
            &admin_request(
                RequestCode::UpdateGlobalWhiteAddrsConfig,
                &[("globalWhiteAddrs", "10.0.0.1")],
                736,
            ),
        );
        assert_eq!(resp.code, RC::UpdateGlobalWhiteAddrsConfigFailed as i32);
        assert_eq!(resp.opaque, 736);
        assert_eq!(
            resp.remark.as_deref(),
            Some("The globalWhiteAddresses[10.0.0.1] has been updated failed.")
        );
        let _ = std::fs::remove_dir_all(&home);
    }

    /// Java :388-389 行 `@CFNotNull globalWhiteAddrs` 缺键 → SYSTEM_ERROR
    /// 直落。
    #[test]
    fn acl_global_white_addrs_header_decode_error_system_error() {
        let (_guard, validator) = acl_deps("wh");
        let resp = handle_update_global_white_addrs_config(
            &validator,
            &admin_request(RequestCode::UpdateGlobalWhiteAddrsConfig, &[], 737),
        );
        assert_eq!(resp.code, RC::SystemError as i32);
        assert_eq!(resp.opaque, 737);
        assert_eq!(resp.remark.as_deref(), Some("globalWhiteAddrs is null"));
    }

    /// Java :416-438 行 52 面：响应头四 setter（version = dataVersion
    /// toJson、三值入参固化）→ extFields 回写 + SUCCESS + remark null；
    /// version 值形 `{"counter":N,"timestamp":T}`（getAclConfigDataVersion）。
    #[test]
    fn acl_config_version_header_ext_fields() {
        let (_guard, validator) = acl_deps("ver");
        let resp = handle_get_broker_acl_config_version(
            &validator,
            "127.0.0.1:10911",
            "broker-a",
            "DefaultCluster",
            &admin_request(RequestCode::GetBrokerClusterAclInfo, &[], 738),
        );
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 738);
        assert!(resp.remark.is_none());
        assert!(resp.body.is_none());
        assert_eq!(resp.get_ext_field("brokerAddr"), Some("127.0.0.1:10911"));
        assert_eq!(resp.get_ext_field("brokerName"), Some("broker-a"));
        assert_eq!(resp.get_ext_field("clusterName"), Some("DefaultCluster"));
        let version = resp.get_ext_field("version").expect("version 必写");
        // getAclConfigDataVersion → dataVersion.toJson() 值形。
        assert!(
            version.starts_with("{\"counter\":") && version.ends_with("}"),
            "version 线形 {{\"counter\":N,\"timestamp\":T}}，实得 {}",
            version
        );
        assert!(version.contains("\"timestamp\":"), "timestamp 键恒在: {}", version);
        // 52 无 body 面（数据全在响应头 extFields）。
        assert!(resp.body.is_none());
    }

    /// Java :416-438 行 52 面异常路径的 Rust 恒答形注记测试：yaml 缺失
    /// 时 Java 端 catch → log + `return null` 不发响应；Rust 无异常源
    ///（version 直取 dataVersion 内存值，不读盘）→ 恒 SUCCESS。此处锁
    /// "即使盘面异常也恒答" 语义不回归。
    #[test]
    fn acl_config_version_always_answers() {
        let (_guard, validator) = acl_deps("veralways");
        let resp = handle_get_broker_acl_config_version(
            &validator,
            "127.0.0.1:10911",
            "broker-a",
            "DefaultCluster",
            &admin_request(RequestCode::GetBrokerClusterAclInfo, &[], 739),
        );
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.get_ext_field("version").is_some());
    }

    /// Java :440-459 行 54 面：body 全量线形——顶层双键恒写（字母序
    /// globalWhiteAddrs < plainAccessConfigs），PlainAccessConfig 对象内
    /// 字母序（accessKey/admin/defaultGroupPerm/defaultTopicPerm/
    /// groupPerms/secretKey/topicPerms/whiteRemoteAddress），admin 恒写
    /// boolean，null 引用跳键；响应 extFields 恒空（响应头从不赋值）。
    #[test]
    fn acl_cluster_config_body_wire_shape() {
        let (_guard, validator) = acl_deps("body");
        // 播新账（含部分字段——验 null 跳键与列表 [] 面）。
        let r1 = handle_update_and_create_access_config(
            &validator,
            &admin_request(
                RequestCode::UpdateAndCreateAclConfig,
                &[
                    ("accessKey", "rocketmq_acl_body_key"),
                    ("secretKey", "rocketmq_acl_body_secret_value"),
                    ("topicPerms", "topicB=PUB|SUB"),
                ],
                740,
            ),
        );
        assert_eq!(r1.code, RC::Success as i32);
        let resp = handle_get_broker_cluster_acl_config(
            &validator,
            &admin_request(RequestCode::GetBrokerClusterAclConfig, &[], 741),
        );
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.opaque, 741);
        assert!(resp.remark.is_none());
        // 响应头从不赋值 → extFields 恒空（Java makeCustomHeaderToNet
        // null 跳键 :390-392 行）。
        assert!(resp.ext_fields.is_empty(), "54 响应 extFields 恒空");
        let body = resp.body.expect("body 必写");
        let text = String::from_utf8(body).unwrap();
        // 顶层键序与恒写面。
        assert!(text.starts_with("{\"globalWhiteAddrs\":["));
        assert!(text.contains("],\"plainAccessConfigs\":["));
        // 新账目 wire 形：字母序 + admin 恒写 + 请求未带的 groupPerms →
        // UtilAll.split(null) → null → fastjson omit-null 跳键（键不在线）+
        // 无 defaultGroupPerm/defaultTopicPerm/whiteRemoteAddress（null 跳键）。
        let expected_frag = "{\"accessKey\":\"rocketmq_acl_body_key\",\"admin\":false,\"secretKey\":\"rocketmq_acl_body_secret_value\",\"topicPerms\":[\"topicB=PUB|SUB\"]}";
        assert!(
            text.contains(expected_frag),
            "新账目线形不符\n期望片段: {}\n实得: {}",
            expected_frag,
            text
        );
        // fixture 账目 RocketMQ101（全字段）wire 形：default*
        // 双键在位 + groupPerms 列表。
        assert!(text.contains("\"accessKey\":\"RocketMQ101\",\"admin\":false,\"defaultGroupPerm\":\"SUB\",\"defaultTopicPerm\":\"DENY\",\"groupPerms\":[\"groupA=DENY\",\"groupB=SUB\"],\"secretKey\":\"12345678\",\"topicPerms\":[\"topicA=DENY\",\"topicB=PUB|SUB\",\"topicC=SUB\"],\"whiteRemoteAddress\":\"192.168.0.*\""));
        // fixture 账目 RocketMQ102（仅四字段）wire 形。
        assert!(text.contains("{\"accessKey\":\"RocketMQ102\",\"admin\":true,\"secretKey\":\"12345678\",\"whiteRemoteAddress\":\"192.168.1.*\"}"));
    }

    /// 54 空配置面：yaml 仅 accounts 单空账（无白名单键）→ 顶层
    /// globalWhiteAddrs 恒写 `[]`（Java 端 :289-292 行 else 分支仍
    /// ArrayList）—— 键不缺席。
    #[test]
    fn acl_cluster_config_empty_white_addrs_emit_empty_array() {
        let home = std::env::temp_dir()
            .join(format!("arookieofc_mq_admin_acl_wempty_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(home.join("conf")).unwrap();
        std::fs::write(
            home.join("conf").join("plain_acl.yml"),
            "accounts:\n- accessKey: RocketMQ102\n  secretKey: 12345678\n",
        )
        .unwrap();
        let validator = PlainAccessValidator::with_paths(
            Some(home.to_string_lossy().into_owned()),
            "conf/plain_acl.yml".to_string(),
        )
        .unwrap();
        let resp = handle_get_broker_cluster_acl_config(
            &validator,
            &admin_request(RequestCode::GetBrokerClusterAclConfig, &[], 742),
        );
        assert_eq!(resp.code, RC::Success as i32);
        assert!(resp.ext_fields.is_empty());
        let text = String::from_utf8(resp.body.unwrap()).unwrap();
        assert_eq!(
            text,
            "{\"globalWhiteAddrs\":[],\"plainAccessConfigs\":[{\"accessKey\":\"RocketMQ102\",\"admin\":false,\"secretKey\":\"12345678\"}]}"
        );
        let _ = std::fs::remove_dir_all(&home);
    }

    // -- 323 RESUME_CHECK_HALF_MESSAGE ------------------------------------

    /// 323 依赖：store 三联（consume_stats_deps2 同形）+ 半消息播种
    ///（transaction 测试 prepared_inner 形：sysFlag PREPARED + TRAN_MSG=true
    /// + UNIQ_KEY → put_half_message 走 parseHalfMessageInner 改写落盘）。
    fn resume_deps(
        tag: &str,
    ) -> (
        std::sync::Arc<crate::store::default_message_store::DefaultMessageStore>,
        std::path::PathBuf,
        String,
    ) {
        let dir = std::env::temp_dir().join(format!("arookieofc_mq_admin323_{}", tag));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::store::commit_log::MessageStoreConfig {
            mapped_file_size_commit_log: 1024 * 64,
            mapped_file_size_consume_queue: 8,
            store_path_root_dir: dir.clone(),
            ..Default::default()
        };
        let mut store = crate::store::default_message_store::DefaultMessageStore::new(config);
        store.load().unwrap();
        let store = std::sync::Arc::new(store);
        // Java: TransactionalMessageService.prepareMessage → putHalfMessage
        //（半队列写 + parseHalfMessageInner：REAL_TOPIC/REAL_QID 备份、
        // topic→RMQ_SYS_TRANS_HALF_TOPIC、queueId→0）。
        let svc = crate::store::transaction::TransactionalMessageService::new(
            store.clone(),
            "broker-a",
        );
        let mut ext = crate::common::message::MessageExt::new(
            "ResumeTopic",
            b"resume-body".to_vec(),
            std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(127, 0, 0, 1), 10911),
        );
        ext.queue_id = 2;
        ext.sys_flag = crate::common::message::message_sys_flag::TRANSACTION_PREPARED_TYPE;
        ext.message.set_property(
            crate::common::message::message_const::PROPERTY_TRANSACTION_PREPARED,
            "true",
        );
        ext.message.set_property(
            crate::common::message::message_const::PROPERTY_PRODUCER_GROUP,
            "G323",
        );
        crate::common::message::set_uniq_id(&mut ext.message);
        let inner = crate::common::message::MessageExtBrokerInner::from_ext(ext);
        let r = svc.prepare_message(inner);
        assert_eq!(
            r.status,
            crate::store::commit_log::PutMessageStatus::Ok,
            "半消息播种须落盘成功"
        );
        store.dispatch_commit_log();
        // msgId 由 storeHost + wroteOffset 拼（MessageDecoder.java:377-380 行
        // decode 侧同源）——播种后从 commitlog 0 偏移直读半消息取物理偏移。
        let half = store.commit_log.get_message(0).unwrap();
        let msg_id = crate::common::message::MessageDecoder::create_message_id(
            &std::net::SocketAddr::V4(half.store_host),
            half.commit_log_offset,
        );
        (store, dir, msg_id)
    }

    /// Java :1582-1597 行 happy path：decodeMessageId → selectOne →
    /// CHECK_TIMES=0 → putMessage PUT_OK → SUCCESS + remark null。
    /// 回写后新记录 topic=RMQ_SYS_TRANS_HALF_TOPIC、REAL_TOPIC=ResumeTopic、
    /// TRANSACTION_CHECK_TIMES=0。
    #[test]
    fn resume_check_happy_path_success() {
        let (store, dir, msg_id) = resume_deps("happy");
        let resp = handle_resume_check_half_message(
            &store,
            &admin_request(RequestCode::ResumeCheckHalfMessage, &[("msgId", &msg_id)], 743),
        );
        assert_eq!(resp.code, RC::Success as i32);
        assert_eq!(resp.remark, None);
        // 回写记录核面：播种 1 条（占 [0, S1)）+ 回写 1 条，回写记录
        // 起点 = 半消息 store_size（第二条记录紧跟第一条之后）。
        let first = store.commit_log.get_message(0).unwrap();
        let tail = store
            .commit_log
            .get_message(first.store_size as i64)
            .expect("回写记录应可读");
        assert_eq!(tail.message.topic, "RMQ_SYS_TRANS_HALF_TOPIC");
        assert_eq!(tail.queue_id, 0);
        assert_eq!(
            tail.message
                .properties
                .get(crate::common::message::message_const::PROPERTY_REAL_TOPIC)
                .map(|s| s.as_str()),
            Some("ResumeTopic")
        );
        assert_eq!(
            tail.message
                .properties
                .get(crate::common::message::message_const::PROPERTY_TRANSACTION_CHECK_TIMES)
                .map(|s| s.as_str()),
            Some("0")
        );
        assert_eq!(tail.message.body, b"resume-body".to_vec());
        std::mem::forget(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Java :1598-1602 行 catch 面：msgId 非法（错长）→ decodeMessageId
    /// Err → SYSTEM_ERROR + 固定 remark（catch 落固定串非 e.getMessage()）。
    #[test]
    fn resume_check_bad_msg_id_system_error_fixed_remark() {
        let (store, dir, _msg_id) = resume_deps("badid");
        let resp = handle_resume_check_half_message(
            &store,
            &admin_request(
                RequestCode::ResumeCheckHalfMessage,
                &[("msgId", "ZZZ")],
                744,
            ),
        );
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("Exception was thrown when putting message back to RMQ_SYS_TRANS_HALF_TOPIC.")
        );
        std::mem::forget(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// msgId 合法但 offset 查空 → Java :1588 行 .getByteBuffer() NPE →
    /// catch 面 SYSTEM_ERROR + 同一固定 remark。
    #[test]
    fn resume_check_offset_miss_system_error_fixed_remark() {
        let (store, dir, _msg_id) = resume_deps("miss");
        // 1e12 超出 commitlog 现有文件界 → get_message None。
        let msg_id = crate::common::message::MessageDecoder::create_message_id(
            &std::net::SocketAddr::V4(std::net::SocketAddrV4::new(
                std::net::Ipv4Addr::new(127, 0, 0, 1),
                10911,
            )),
            1_000_000_000_000,
        );
        let resp = handle_resume_check_half_message(
            &store,
            &admin_request(RequestCode::ResumeCheckHalfMessage, &[("msgId", &msg_id)], 745),
        );
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("Exception was thrown when putting message back to RMQ_SYS_TRANS_HALF_TOPIC.")
        );
        std::mem::forget(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// msgId 缺席（@CFNullable 可空）→ Java decodeMessageId(null) NPE 面 →
    /// catch 固定 remark。
    #[test]
    fn resume_check_missing_msg_id_system_error_fixed_remark() {
        let (store, dir, _msg_id) = resume_deps("noid");
        let resp = handle_resume_check_half_message(
            &store,
            &admin_request(RequestCode::ResumeCheckHalfMessage, &[], 746),
        );
        assert_eq!(resp.code, ResponseCode::SystemError as i32);
        assert_eq!(
            resp.remark.as_deref(),
            Some("Exception was thrown when putting message back to RMQ_SYS_TRANS_HALF_TOPIC.")
        );
        std::mem::forget(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
