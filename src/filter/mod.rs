//! Wave D6 · `filter` 模块 —— Apache RocketMQ Java 4.9.2
//! `filter/`（tag `rocketmq-all-4.9.2`，29 文件）+ `broker/filtersrv/`
//!（`FilterServerManager.java` 167 行、`FilterServerUtil.java` 42 行）的
//! std-only Rust 1:1 复刻。
//!
//! # 文件 ↔ Java 对照（含 tag 行）
//!
//! | Rust | Java（`rocketmq-all-4.9.2`）|
//! |---|---|
//! | `filter_spi.rs` | `filter/FilterSpi.java` 全文（17-37） |
//! | `sql_filter.rs` | `filter/SqlFilter.java` 全文（17-43） |
//! | `filter_factory.rs` | `filter/FilterFactory.java` 全文（17-64） |
//! | `mq_filter_exception.rs` | `filter/expression/MQFilterException.java`（23-46） |
//! | `evaluation_context.rs` | `filter/expression/EvaluationContext.java`（27-38）、`EmptyEvaluationContext.java`（25-35） |
//! | `unary_type.rs` | `filter/constant/UnaryType.java`（20-26） |
//! | `expression.rs` | `expression/Expression.java`（29-37）、`BooleanExpression.java`（30-37）、`BinaryExpression.java`（29-70）、`ComparisonExpression.java`（33-409）、`ConstantExpression.java`（31-135）、`PropertyExpression.java`（27-70）、`NowExpression.java`（23-36）、`BooleanConstantExpression.java`（23-37）、`LogicExpression.java`（26-94）、`UnaryExpression.java`（38-279）、`UnaryInExpression.java`（27-61） |
//! | `parser.rs` | `parser/SelectorParser.java` 公开面（46-83）、`ParseException.java` 形状（31-60）、`TokenMgrError.java` 形状；`SelectorParser.jj`/TokenManager（924 行）/SimpleCharStream（502 行）/Token（152 行）/Constants（140 行)为 JavaCC 生成代码，行为由 `crate::common::filter` 承担（见下） |
//! | `bits_array.rs` | `filter/util/BitsArray.java` 全文（17-260） |
//! | `bloom_filter.rs` | `filter/util/BloomFilter.java` 全文（17-303） |
//! | `bloom_filter_data.rs` | `filter/util/BloomFilterData.java` 全文（17-87） |
//! | `filter_server.rs` | `broker/filtersrv/FilterServerManager.java`（43-167）、`FilterServerUtil.java`（22-40） |
//!
//! # 全局偏离（OUR DEVIATIONS）
//!
//! 1. **不复刻第二套选择器引擎**：`expression`/`parser` 仅为 canonical SQL
//!    源串携带者 + Java 创建期守卫；编译求值唯一委托
//!    [`crate::common::filter`]（canonical SQL92 引擎）。
//! 2. **JavaCC 生成代码**（`SelectorParser.jj`、TokenManager、SimpleCharStream、
//!    Token、Constants）不逐行移植；`ParseException`/`TokenMgrError` 保留最小形状。
//! 3. **Guava** `murmur3_128` → 手写 canonical MurmurHash3_x64_128（seed 0）取 `h1`。
//! 4. **Guava Cache(100)** → `Mutex<BTreeMap>` + 容量 100（满时逐出字典序最小键；
//!    LRU→确定性逐出的偏离已注）。
//! 5. **`Channel` 键/`ScheduledExecutorService`/后台线程** → 调用方驱动
//!   （`String` 通道 id、返回命令串/剔除地址，无后台线程）。
//! 6. **Java 受检异常/运行时抛错** → `Result<_, MQFilterException/String/BitsError>`；
//!    工厂守卫消息逐字（见各测试）。
//! 7. **已知引擎层语义偏离**（`crate::common::filter` 既定行为，本模块直传）：
//!    - 逆界 `BETWEEN 10 AND 0` 解析期接受（Java `createBetween` 创建期抛错，
//!      `ComparisonExpression.java:59-67`）；
//!    - 非数值字符串关系比较（`a >= b`）返回 `false` 而非抛错
//!      （Java `ComparisonExpression.java:259-276` 抛 `RuntimeException`）；
//!    - `0.0`/次正规/负数字面量文本守卫仅 `create_float` 逐字，
//!      引擎接受 `0.0` 字面量（Java 文法动作期抛错）；
//!    - `IN` 空列表、`LIKE` 不支持（引擎拒绝，Java 侧 `LIKE` 同样移除）。

pub mod bits_array;
pub mod bloom_filter;
pub mod bloom_filter_data;
pub mod evaluation_context;
pub mod expression;
pub mod filter_factory;
pub mod filter_server;
pub mod filter_spi;
pub mod mq_filter_exception;
pub mod parser;
pub mod sql_filter;
pub mod unary_type;
