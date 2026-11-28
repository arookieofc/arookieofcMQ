//! Java: `filter/parser/`（tag `rocketmq-all-4.9.2`）：
//! `SelectorParser.java`（46-131 行公开面：`parse`/`clearCache`）、
//! `SelectorParserConstants.java`（140 行）、`SelectorParser.jj`（JavaCC 文法）、
//! `SelectorParserTokenManager.java`（924 行）、`SimpleCharStream.java`（502 行）、
//! `Token.java`（152 行）、`ParseException.java`（205 行）、
//! `TokenMgrError.java`（175 行）。
//!
//! OUR DEVIATIONS：JavaCC 生成代码（文法 + token 管理器 + 字符流 + 常量表）
//! 不逐行复刻——词法/语法行为由 [`crate::common::filter`] 承担（canonical
//! SQL92 引擎）；本文件保留公开面形状：`SelectorParser::parse/clear_cache`、
//! 错误类型 [`ParseException`]/[`TokenMgrError`]、Guava-100 条解析缓存的
//! 等价实现。数字字面量越界守卫（`createFromDecimal` 的 Long 范围、
//! `createFloat` 的 Double 范围）在分发引擎前执行，以复刻
//! `ParserTest.testParse_decimalOverFlow/floatOverFlow` 的拒绝语义——已注。

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::{Mutex, OnceLock};

use super::expression::BooleanExpression;
use super::mq_filter_exception::MQFilterException;
use crate::filter::expression::Expression as _;
use crate::filter::expression::UnaryNode;

/// Java: `ParseException`（`ParseException.java:31-205`，JavaCC 生成的
/// `currentToken/expectedTokenSequences/tokenImage` 载荷；此处收敛为
/// 消息 + 可选错误偏移——生成细节不复刻，见包注记）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseException {
    message: String,
    error_offset: Option<usize>,
}

impl ParseException {
    /// 通用构造（消息 + 可选偏移）。
    pub fn new(message: impl Into<String>, error_offset: Option<usize>) -> Self {
        Self {
            message: message.into(),
            error_offset,
        }
    }

    /// 错误消息（Java `getMessage()`，即 `initialise(...)` 拼装的
    /// `"Encountered ..."` 文；此处引擎原文直传——见 `parse`）。
    pub fn message(&self) -> &str {
        &self.message
    }

    /// 错误偏移（有则）。
    pub fn error_offset(&self) -> Option<usize> {
        self.error_offset
    }
}

impl fmt::Display for ParseException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.error_offset {
            Some(o) => write!(f, "{} (at offset {})", self.message, o),
            None => write!(f, "{}", self.message),
        }
    }
}

impl std::error::Error for ParseException {}

/// Java: `TokenMgrError`（`TokenMgrError.java`，JavaCC 生成的词法错误，
/// 为 `Error` 子类；此处收敛为普通错误值——见包注记）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenMgrError {
    message: String,
}

impl TokenMgrError {
    /// 通用构造。
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// 错误消息。
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for TokenMgrError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Lexical error: {}", self.message)
    }
}

impl std::error::Error for TokenMgrError {}

// ---------------------------------------------------------------------------
// 解析产物
// ---------------------------------------------------------------------------

/// 已编译选择器（Java `SelectorParser.parse` 返回的 `BooleanExpression`；
/// canonical 源串为**空白归一化**后形式——见 [`normalize_sql`]，
/// 判等经内部 [`crate::common::filter::Filter`] 结构相等，
/// 故 `ParserTest.testEquals` 的空白宽容成立——已注）。
#[derive(Debug, Clone)]
pub struct CompiledExpression {
    source: String,
    filter: crate::common::filter::Filter,
}

impl CompiledExpression {
    /// canonical 源串（归一化后）。
    pub fn expression_text(&self) -> &str {
        &self.source
    }

    /// 求值（Java `BooleanExpression.evaluate`；`Ok(true/false)`，
    /// 非 `TRUE`（含 `NULL`）引擎侧已收敛为 `false`——见
    /// `crate::common::filter::evaluate`）。
    pub fn evaluate(
        &self,
        props: &std::collections::HashMap<String, String>,
    ) -> Result<bool, MQFilterException> {
        crate::common::filter::evaluate(&self.filter, props)
            .map_err(MQFilterException::evaluation_error)
    }
}

impl PartialEq for CompiledExpression {
    fn eq(&self, other: &Self) -> bool {
        self.filter == other.filter
    }
}

impl Eq for CompiledExpression {}

impl super::expression::Expression for CompiledExpression {
    fn sql(&self) -> String {
        self.source.clone()
    }

    fn is_boolean_node(&self) -> bool {
        true
    }
}

impl BooleanExpression for CompiledExpression {}

// ---------------------------------------------------------------------------
// 解析缓存（Java `PARSE_CACHE`，`SelectorParser.java:44`，Guava 最大 100 条，
// 成功与 `MQFilterException` 失败皆缓存，见 48-77 行）
// ---------------------------------------------------------------------------

/// Java `Cache<String, Object>` 条目（成功存表达式，失败存错误）。
#[derive(Debug, Clone)]
enum CacheEntry {
    Ok(CompiledExpression),
    Err(MQFilterException),
}

struct ParseCache {
    map: BTreeMap<String, CacheEntry>,
    order: VecDeque<String>,
}

const PARSE_CACHE_CAP: usize = 100;

static PARSE_CACHE: OnceLock<Mutex<ParseCache>> = OnceLock::new();

fn cache() -> &'static Mutex<ParseCache> {
    PARSE_CACHE.get_or_init(|| {
        Mutex::new(ParseCache {
            map: BTreeMap::new(),
            order: VecDeque::new(),
        })
    })
}

fn cache_lock() -> std::sync::MutexGuard<'static, ParseCache> {
    cache().lock().unwrap_or_else(|e| e.into_inner())
}

fn cache_put(key: String, entry: CacheEntry) {
    let mut c = cache_lock();
    if c.map.contains_key(&key) {
        c.map.insert(key, entry);
        return;
    }
    // Java Guava `maximumSize(100)` 近似 LRU 逐出；此处逐出字典序最小键
    //（`BTreeMap` 确定性语义，D2/D4 冻结——已注）。
    while c.map.len() >= PARSE_CACHE_CAP {
        if let Some((k, _)) = c.map.pop_first() {
            c.order.retain(|x| x != &k);
        } else {
            break;
        }
    }
    c.order.push_back(key.clone());
    c.map.insert(key, entry);
}

// ---------------------------------------------------------------------------
// 空白归一化（`ParserTest.testEquals`：`andExpression` 与 `andExpressionHasBlank`
// 判等；Java 结构判等天然空白宽容——此处归一化源串后再编译）
// ---------------------------------------------------------------------------

/// 引号感知空白归一化：引号外空白段折叠为单空格并去首尾；
/// 单引号内原文保留（`''` 为转义引号）。
pub fn normalize_sql(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut pending_space = false;
    let mut first = true;
    while let Some(c) = chars.next() {
        if c == '\'' {
            if pending_space && !first {
                out.push(' ');
            }
            pending_space = false;
            first = false;
            out.push(c);
            // 引号内：`''` 转义，其余直拷。
            loop {
                match chars.next() {
                    None => break,
                    Some(q) => {
                        out.push(q);
                        if q == '\'' {
                            if chars.peek() == Some(&'\'') {
                                out.push('\'');
                                chars.next();
                            } else {
                                break;
                            }
                        }
                    }
                }
            }
            continue;
        }
        if c.is_whitespace() {
            pending_space = true;
            continue;
        }
        if pending_space && !first {
            out.push(' ');
        }
        pending_space = false;
        first = false;
        out.push(c);
    }
    out
}

// ---------------------------------------------------------------------------
// 数字字面量越界守卫（Java `createFromDecimal`/`createFloat` 创建期守卫在
// 文法动作中触发，经 `catch (Throwable)` 包为 `MQFilterException`；
// 引擎接受超界字面量，故 facade 层前置扫描——见包注记）
// ---------------------------------------------------------------------------

/// 扫描引号外数字 token 并校验范围；违例返回 Java 风格明细
///（调用方包为 `"Invalid MessageSelector. "`，见 [`SelectorParser::parse`]）。
fn check_numeric_literals(sql: &str) -> Result<(), String> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = 0;
    let mut prev_ident = false;
    while i < n {
        let c = bytes[i] as char;
        if c == '\'' {
            // 跳过引号串（`''` 转义）。
            i += 1;
            prev_ident = false;
            while i < n {
                if bytes[i] as char == '\'' {
                    if i + 1 < n && bytes[i + 1] as char == '\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if c.is_ascii_digit() && !prev_ident {
            let start = i;
            while i < n {
                let d = bytes[i] as char;
                if d.is_ascii_alphanumeric() || d == '.' || d == '_' {
                    i += 1;
                } else {
                    break;
                }
            }
            validate_number_token(&sql[start..i])?;
            prev_ident = true;
            continue;
        }
        prev_ident = c.is_ascii_alphanumeric() || c == '_' || c == '$';
        i += 1;
    }
    Ok(())
}

/// 单个数字 token 校验（`createFromDecimal`/`createFloat` 逐字语义；
/// 含字母杂糅（`l/L/e/E` 外）的不归此处管，交引擎报错——已注）。
fn validate_number_token(tok: &str) -> Result<(), String> {
    if tok.is_empty() {
        return Ok(());
    }
    // 整数（含单个 l/L 后缀，`createFromDecimal` 39-44 行逐字）。
    let stripped = tok.strip_suffix(['l', 'L']).unwrap_or(tok);
    let is_int_shape =
        !stripped.is_empty() && stripped.bytes().all(|b| b.is_ascii_digit())
            && (stripped.len() == tok.len() || tok.len() == stripped.len() + 1);
    if is_int_shape && !tok.contains(['.', 'e', 'E']) {
        return match stripped.parse::<i64>() {
            Ok(_) => Ok(()),
            Err(_) => Err(format!("For input string: \"{tok}\"")),
        };
    }
    // 浮点形（含指数/小数点；`createFloat` 56-65 行逐字，
    // 极值字面量按 Java `Double.toString` 硬编码）。
    let float_shape = tok.contains('.')
        || tok.contains('e')
        || tok.contains('E');
    if float_shape {
        if let Ok(v) = tok.parse::<f64>() {
            if !v.is_finite() || v > f64::MAX {
                return Err(format!("{tok} is greater than 1.7976931348623157E308"));
            }
            if v < f64::MIN_POSITIVE {
                return Err(format!("{tok} is less than 4.9E-324"));
            }
            return Ok(());
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// 门面
// ---------------------------------------------------------------------------

/// Java: `SelectorParser`（`SelectorParser.java:42-131`；实例文法部分为
/// JavaCC 生成，行为由 [`crate::common::filter`] 承担——见包注记）。
#[derive(Debug, Clone, Copy, Default)]
pub struct SelectorParser;

impl SelectorParser {
    /// Java: `parse(String sql)`（46-79 行）：
    /// 缓存命中（成功/失败皆缓存）直接返回；否则置
    /// `CONVERT_STRING_EXPRESSIONS`（引擎内比较恒做字符串转换，
    /// 与 parse 期恒置 `true` 等效——见包注记）后解析，
    /// `Throwable`（含 `TokenMgrError` 一类 `Error`）统一包为
    /// `MQFilterException("Invalid MessageSelector. ", cause)`。
    pub fn parse(sql: &str) -> Result<Box<dyn BooleanExpression>, MQFilterException> {
        // 缓存命中（Java 48-53 行：异常命中重抛，表达式命中直返）。
        if let Some(hit) = cache_lock().map.get(sql).cloned() {
            return match hit {
                CacheEntry::Ok(e) => Ok(Box::new(e)),
                CacheEntry::Err(e) => Err(e),
            };
        }
        let result: Result<Box<dyn BooleanExpression>, MQFilterException> =
            Self::parse_compiled(sql)
                .map(|e| Box::new(e) as Box<dyn BooleanExpression>);
        // 成功与失败皆已由 `parse_compiled` 入缓存（Java 66-74 行）。
        result
    }

    /// Java: `clearCache()`（81-83 行）。
    pub fn clear_cache() {
        let mut c = cache_lock();
        c.map.clear();
        c.order.clear();
    }

    /// 暴露 [`CompiledExpression`] 以支持结构判等测试
    ///（`ParserTest.testEquals` 意图；Java 返回同一缓存实例，
    /// 此处返回等值克隆——已注）。
    pub fn parse_compiled(sql: &str) -> Result<CompiledExpression, MQFilterException> {
        if let Some(hit) = cache_lock().map.get(sql).cloned() {
            return match hit {
                CacheEntry::Ok(e) => Ok(e),
                CacheEntry::Err(e) => Err(e),
            };
        }
        let result: Result<CompiledExpression, MQFilterException> = (|| {
            check_numeric_literals(sql).map_err(|detail| {
                MQFilterException::with_cause("Invalid MessageSelector. ", detail)
            })?;
            let normalized = normalize_sql(sql);
            // Java `asBooleanExpression`（100-108 行）：裸数字等非布尔顶层
            // 由引擎编译期拒绝，此处直通。
            let filter = crate::common::filter::compile(&normalized)
                .map_err(|e| MQFilterException::with_cause("Invalid MessageSelector. ", e))?;
            Ok(CompiledExpression {
                source: normalized,
                filter,
            })
        })();
        // 成功与失败皆入缓存（Java 66-74 行）。
        match &result {
            Ok(e) => cache_put(sql.to_string(), CacheEntry::Ok(e.clone())),
            Err(e) => cache_put(sql.to_string(), CacheEntry::Err(e.clone())),
        }
        result
    }
}

// ---------------------------------------------------------------------------
// 布尔顶层守卫复核（Java `asBooleanExpression` 100-108 行；引擎已拒裸数字，
// 此处文档化复核点——已注）
// ---------------------------------------------------------------------------

/// 将已编译表达式复核为布尔顶层（`CompiledExpression` 恒布尔，直返）。
pub fn as_boolean_expression(
    e: CompiledExpression,
) -> Result<CompiledExpression, MQFilterException> {
    Ok(e)
}

/// 以 [`UnaryNode`] 拼布尔取反（Java `createNOT` 经 `asBooleanExpression`
/// 路径的 canonical 等价）。
pub fn boolean_not(e: &dyn BooleanExpression) -> UnaryNode {
    UnaryNode::create_not(e)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_parse_valid_and_invalid() {
        // Java: `ParserTest.testParse_valid/testParse_invalid`。
        for sql in [
            "a=3 and b<>4 And c>5 AND d<=4",
            "a=3 or b<>4 Or c>5 OR d<=4",
            "a in ('3', '4', '5')",
            "(a not in ('6', '4', '5')) or (b in ('3', '4', '5'))",
            "(a between 2 and 10) AND (b not between 6 and 9)",
            "a is null",
            "a is not null",
            "a <= now",
        ] {
            assert!(SelectorParser::parse(sql).is_ok(), "{sql}");
        }
        assert!(SelectorParser::parse("a and between 2 and 10").is_err());
    }

    #[test]
    fn d6_parse_overflow_rejected_like_java() {
        // Java: `ParserTest.testParse_decimalOverFlow/floatOverFlow`。
        assert!(SelectorParser::parse("a > 100000000000000000000000").is_err());
        let big = format!("a > 1{}", "1".repeat(200));
        assert!(SelectorParser::parse(&big).is_err());
        let err = SelectorParser::parse("a > 100000000000000000000000").unwrap_err();
        assert_eq!(err.error_message(), "Invalid MessageSelector. ");
    }

    #[test]
    fn d6_parse_equals_ignores_blank() {
        // Java: `ParserTest.testEquals` —— 空白差异判等，OR 变体不等。
        let e1 = SelectorParser::parse_compiled("a=3 and b<>4 And c>5 AND d<=4").unwrap();
        let e2 = SelectorParser::parse_compiled("a=3  and    b<>4 And c>5 AND d<=4").unwrap();
        let e3 = SelectorParser::parse_compiled("a=3 or b<>4 Or c>5 OR d<=4").unwrap();
        assert_eq!(e1, e2);
        assert_ne!(e1, e3);
    }

    #[test]
    fn d6_parse_error_cached_and_cleared() {
        // Java: `SelectorParser.java:48-53/71-74` 失败缓存 + `clearCache`。
        let bad = "a and between 2 and 10 @@";
        assert!(SelectorParser::parse(bad).is_err());
        assert!(SelectorParser::parse(bad).is_err());
        SelectorParser::clear_cache();
        assert!(SelectorParser::parse(bad).is_err());
    }

    #[test]
    fn d6_string_with_quote_evaluates() {
        // Java: `ExpressionTest.testEvaluate_stringHasString`
        //（`TAGS='''''tag'''''` 解码值为 `''tag''`）。
        let e = SelectorParser::parse_compiled("TAGS is not null and TAGS='''''tag'''''").unwrap();
        assert!(e.sql().contains("TAGS"));
        let mut props = std::collections::HashMap::new();
        props.insert("TAGS".to_string(), "''tag''".to_string());
        assert!(e.evaluate(&props).unwrap());
    }

    #[test]
    fn d6_exception_shapes() {
        let p = ParseException::new("Encountered \"x\" at line 1", Some(3));
        assert_eq!(p.error_offset(), Some(3));
        assert!(format!("{p}").contains("line 1"));
        let t = TokenMgrError::new("bad char");
        assert_eq!(t.message(), "bad char");
    }
}
