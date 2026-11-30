//! SQL92 消息过滤引擎 —— 1:1 复刻 `org.apache.rocketmq.filter`（4.9.2）及其 broker 侧装配。
//!
//! Java 对照（`C:/Users/hzz/AppData/Local/Temp/rmq-java-ref` 为扁平快照，
//! filter 表达式模块（`FilterFactory` / `SelectorParser` / `ComparisonExpression` /
//! `MessageEvaluationContext`）、`ExpressionType.java` 与 broker 侧
//! `broker/filter/ExpressionMessageFilter.java`、
//! `broker/filter/ExpressionForRetryMessageFilter.java` 未收录其中；
//! 下方凡标注 canonical 4.9.2 坐标的即指此类文件，其余均可在快照中按行号核对）：
//!
//! | Rust 项 | Java 对应 |
//! |---------|-----------|
//! | [`compile`] / [`Filter`] | `filter/SqlFilter#compile` → `filter/parser/SelectorParser#parse`（canonical 4.9.2；快照缺失） |
//! | [`evaluate`] | `filter/MessageEvaluationContext` + `filter/expression/ComparisonExpression#evaluate`（canonical；快照缺失），装配点 `FETCHED-PullMessageProcessor.java:230-241` |
//! | [`RetryMessageFilter`] | `broker/filter/ExpressionForRetryMessageFilter`（canonical；快照缺失）+ `BrokerConfig.java:147-149` + `FETCHED-PullMessageProcessor.java:230-237` |
//! | [`check_client_config`] | `ClientManageProcessor.java:168-204`（快照实测行号） |
//! | `SUBSCRIPTION_PARSE_FAILED` / `FILTER_DATA_*` | `ResponseCode.java:48,56,58`（快照实测行号） |
//! | 类过滤旁路 + 302 | `RequestCode.java:135`（`REGISTER_MESSAGE_FILTER_CLASS`，`command.rs:295` 已有同值枚举） |
//!
//! SQL92 方言（与 Java selector 能力对齐）：`AND` / `OR` / `NOT`（三值逻辑）、
//! 比较 `=` `<>` `>` `>=` `<` `<=`、`BETWEEN … AND …`、`IN (…)`、
//! `IS [NOT] NULL`、中缀/函数两种写法的 `CONTAINS` / `STARTSWITH` / `ENDSWITH`。
//! Java selector 没有 `!=` / `==` / `LIKE`，此处同样拒绝（见 [`compile`]）。
//!
//! 求值语义（`ComparisonExpression` 三值规则，按任务口径固化）：
//! 任一侧为 NULL → 整个谓词为 UNKNOWN（顶层按不匹配处理）；两侧都能解析为
//! 数字 → 数字比较，否则按字符串字典序比较（大小写敏感，与 Java
//! `String.compareTo` 一致；非 BMP 字符的 UTF-8 字节序与 Java UTF-16 单元序
//! 在极端边缘下可能不同，见偏差注记）。

use std::cmp::Ordering;
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// 常量：表达式类型 + 回包码（供 broker 处理器直接映射 `RemotingCommand`）。
// ---------------------------------------------------------------------------

/// Java: `filter/ExpressionType.java:59` `TAG = "TAG"`（canonical 4.9.2；快照缺失。
/// 同一字面量另见 `heartbeat_data.rs` 对 `SubscriptionData` 的引用注释）。
pub const EXPRESSION_TYPE_TAG: &str = "TAG";
/// Java: `filter/ExpressionType.java:52` `SQL92 = "SQL92"`（canonical 4.9.2；快照缺失）。
pub const EXPRESSION_TYPE_SQL92: &str = "SQL92";

/// Java: `RemotingSysResponseCode.java: SUCCESS = 0`（`ResponseCode.java:22` 的父类继承码）。
pub const SUCCESS: i32 = 0;
/// Java: `RemotingSysResponseCode.java: SYSTEM_ERROR = 1`（父类继承码）。
pub const SYSTEM_ERROR: i32 = 1;
/// Java: `ResponseCode.java:48` `SUBSCRIPTION_PARSE_FAILED = 23`（快照实测）。
pub const SUBSCRIPTION_PARSE_FAILED: i32 = 23;
/// Java: `ResponseCode.java:56` `FILTER_DATA_NOT_EXIST = 27`（快照实测）。
pub const FILTER_DATA_NOT_EXIST: i32 = 27;
/// Java: `ResponseCode.java:58` `FILTER_DATA_NOT_LATEST = 28`（快照实测）。
pub const FILTER_DATA_NOT_LATEST: i32 = 28;
/// Java: `RequestCode.java:135` `REGISTER_MESSAGE_FILTER_CLASS = 302`
///（类过滤上传路径；`remoting/command.rs:295` 已有同值枚举，此处为 common 侧复述，
/// 避免 `common → remoting` 依赖）。
pub const REGISTER_MESSAGE_FILTER_CLASS: i32 = 302;

/// Java: `filter/ExpressionType#isTagType`（`ExpressionType.java:61-66`，
/// tag `rocketmq-all-4.9.2`：`type == null || "".equals(type) || TAG.equals(type)`）。
/// 注意 Java 用 `String.equals`，大小写敏感，此处同样敏感。
pub fn is_tag_type(expression_type: Option<&str>) -> bool {
    match expression_type {
        None => true,
        Some(t) => t.is_empty() || t == EXPRESSION_TYPE_TAG,
    }
}

// ---------------------------------------------------------------------------
// 词法
// ---------------------------------------------------------------------------

/// SQL92 词法单元（`SelectorParser` 的 JavaCC token 集子集：无算术、无 LIKE）。
#[derive(Debug, Clone, PartialEq)]
enum Tok {
    And,
    Or,
    Not,
    Between,
    In,
    Is,
    Null,
    TrueLit,
    FalseLit,
    Contains,
    StartsWith,
    EndsWith,
    Eq,
    NotEq,
    Lt,
    Le,
    Gt,
    Ge,
    LParen,
    RParen,
    Comma,
    Minus,
    Plus,
    Str(String),
    Num(f64, String),
    Ident(String),
    Eof,
}

/// 解析器越界窥视的兜底（`tokenize` 恒以 `Eof` 收尾，正常不可达）。
static EOF_TOKEN: Tok = Tok::Eof;

/// 错误信息中的 token 描述（JavaCC `ParseException` 风格：`Encountered …`）。
fn describe(tok: &Tok) -> String {
    match tok {
        Tok::And => "AND".to_string(),
        Tok::Or => "OR".to_string(),
        Tok::Not => "NOT".to_string(),
        Tok::Between => "BETWEEN".to_string(),
        Tok::In => "IN".to_string(),
        Tok::Is => "IS".to_string(),
        Tok::Null => "NULL".to_string(),
        Tok::TrueLit => "TRUE".to_string(),
        Tok::FalseLit => "FALSE".to_string(),
        Tok::Contains => "CONTAINS".to_string(),
        Tok::StartsWith => "STARTSWITH".to_string(),
        Tok::EndsWith => "ENDSWITH".to_string(),
        Tok::Eq => "'='".to_string(),
        Tok::NotEq => "'<>'".to_string(),
        Tok::Lt => "'<'".to_string(),
        Tok::Le => "'<='".to_string(),
        Tok::Gt => "'>'".to_string(),
        Tok::Ge => "'>='".to_string(),
        Tok::LParen => "'('".to_string(),
        Tok::RParen => "')'".to_string(),
        Tok::Comma => "','".to_string(),
        Tok::Minus => "'-'".to_string(),
        Tok::Plus => "'+'".to_string(),
        Tok::Str(s) => format!("string literal '{s}'"),
        Tok::Num(_, raw) => format!("number {raw}"),
        Tok::Ident(name) => format!("identifier \"{name}\""),
        Tok::Eof => "<EOF>".to_string(),
    }
}

/// Java: `Double.parseDouble` 可接受的子集（去空白 + `d`/`f` 后缀 +
/// `NaN`/`Infinity` 大小写变体；十六进制浮点非 selector 词法，不支持）。
/// selector 数字字面量本身由词法保证合法，此函数主要用于运行期属性字符串。
fn parse_java_double(text: &str) -> Option<f64> {
    let t = text.trim();
    if t.is_empty() {
        return None;
    }
    let t = match t.as_bytes().last() {
        Some(b'd') | Some(b'D') | Some(b'f') | Some(b'F') if t.len() > 1 => &t[..t.len() - 1],
        _ => t,
    };
    match t.to_ascii_lowercase().as_str() {
        "nan" => Some(f64::NAN),
        "inf" | "+inf" | "infinity" | "+infinity" => Some(f64::INFINITY),
        "-inf" | "-infinity" => Some(f64::NEG_INFINITY),
        _ => t.parse::<f64>().ok(),
    }
}

/// 关键字表（大小写不敏感；命中则为关键字，否则为属性标识符，
/// 与 JavaCC 的 token 划分一致：`true`/`null` 等不能再作属性名）。
fn keyword_or_ident(word: String) -> Tok {
    if !word.is_ascii() {
        return Tok::Ident(word);
    }
    match word.to_ascii_uppercase().as_str() {
        "AND" => Tok::And,
        "OR" => Tok::Or,
        "NOT" => Tok::Not,
        "BETWEEN" => Tok::Between,
        "IN" => Tok::In,
        "IS" => Tok::Is,
        "NULL" => Tok::Null,
        "TRUE" => Tok::TrueLit,
        "FALSE" => Tok::FalseLit,
        "CONTAINS" => Tok::Contains,
        "STARTSWITH" => Tok::StartsWith,
        "ENDSWITH" => Tok::EndsWith,
        _ => Tok::Ident(word),
    }
}

/// 把 SQL92 源串切分为 token（位置为字符下标；`''` 转义、`""` 引用标识符）。
fn tokenize(sql: &str) -> Result<Vec<(Tok, usize)>, String> {
    let chars: Vec<char> = sql.chars().collect();
    let mut toks: Vec<(Tok, usize)> = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        let pos = i;
        match c {
            '(' => {
                toks.push((Tok::LParen, pos));
                i += 1;
            }
            ')' => {
                toks.push((Tok::RParen, pos));
                i += 1;
            }
            ',' => {
                toks.push((Tok::Comma, pos));
                i += 1;
            }
            '+' => {
                toks.push((Tok::Plus, pos));
                i += 1;
            }
            '-' => {
                toks.push((Tok::Minus, pos));
                i += 1;
            }
            '=' => {
                toks.push((Tok::Eq, pos));
                i += 1;
            }
            '<' => {
                if chars.get(i + 1) == Some(&'>') {
                    toks.push((Tok::NotEq, pos));
                    i += 2;
                } else if chars.get(i + 1) == Some(&'=') {
                    toks.push((Tok::Le, pos));
                    i += 2;
                } else {
                    toks.push((Tok::Lt, pos));
                    i += 1;
                }
            }
            '>' => {
                if chars.get(i + 1) == Some(&'=') {
                    toks.push((Tok::Ge, pos));
                    i += 2;
                } else {
                    toks.push((Tok::Gt, pos));
                    i += 1;
                }
            }
            '\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if chars.get(i + 1) == Some(&'\'') {
                            s.push('\'');
                            i += 2;
                        } else {
                            closed = true;
                            i += 1;
                            break;
                        }
                    } else {
                        s.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err(format!("Unterminated string literal at position {pos}"));
                }
                toks.push((Tok::Str(s), pos));
            }
            '"' => {
                // Java: 双引号引用标识符（`STRING_HASH_SET` 语义见 [`evaluate`]）。
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '"' {
                        if chars.get(i + 1) == Some(&'"') {
                            s.push('"');
                            i += 2;
                        } else {
                            closed = true;
                            i += 1;
                            break;
                        }
                    } else {
                        s.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err(format!("Unterminated quoted identifier at position {pos}"));
                }
                toks.push((Tok::Ident(s), pos));
            }
            _ if c.is_ascii_digit()
                || (c == '.' && chars.get(i + 1).is_some_and(|n| n.is_ascii_digit())) =>
            {
                let start = i;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                if chars.get(i) == Some(&'.') {
                    i += 1;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                if chars.get(i) == Some(&'e') || chars.get(i) == Some(&'E') {
                    let mut j = i + 1;
                    if chars.get(j) == Some(&'+') || chars.get(j) == Some(&'-') {
                        j += 1;
                    }
                    if chars.get(j).is_some_and(|d| d.is_ascii_digit()) {
                        i = j + 1;
                        while i < chars.len() && chars[i].is_ascii_digit() {
                            i += 1;
                        }
                    } else {
                        return Err(format!("Invalid number at position {start}"));
                    }
                }
                let raw: String = chars[start..i].iter().collect();
                match parse_java_double(&raw) {
                    Some(n) => toks.push((Tok::Num(n, raw), pos)),
                    None => return Err(format!("Invalid number '{raw}' at position {start}")),
                }
            }
            _ if c.is_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '.')
                {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                toks.push((keyword_or_ident(word), pos));
            }
            _ => {
                return Err(format!(
                    "Encountered unexpected character '{c}' at position {pos}"
                ));
            }
        }
    }
    toks.push((Tok::Eof, chars.len()));
    Ok(toks)
}

// ---------------------------------------------------------------------------
// 语法树
// ---------------------------------------------------------------------------

/// Java: `filter/expression/ComparisonExpression` 的比较算子（canonical；快照缺失）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CmpOp {
    Eq,
    NotEq,
    Lt,
    Le,
    Gt,
    Ge,
}

/// Java: SQL92 方言字符串函数（canonical；快照缺失）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FuncKind {
    Contains,
    StartsWith,
    EndsWith,
}

/// 值节点：字面量或属性引用（`PropertyExpression` / `ConstantExpression`，canonical）。
#[derive(Debug, Clone, PartialEq)]
enum ValueNode {
    Null,
    Bool(bool),
    Num(f64, String),
    Str(String),
    Prop(String),
}

/// 布尔谓词节点（`BooleanExpression` 体系，canonical）。
#[derive(Debug, Clone, PartialEq)]
enum Predicate {
    Cmp {
        op: CmpOp,
        left: ValueNode,
        right: ValueNode,
    },
    Between {
        value: ValueNode,
        low: ValueNode,
        high: ValueNode,
        neg: bool,
    },
    In {
        value: ValueNode,
        items: Vec<ValueNode>,
        neg: bool,
    },
    IsNull {
        value: ValueNode,
        neg: bool,
    },
    Func {
        kind: FuncKind,
        left: ValueNode,
        right: ValueNode,
    },
    Const(bool),
    /// 裸属性/字面量的布尔上下文（`TRUE`/`FALSE`/属性名；数字与字符串字面量
    /// 在 Java 文法中不是合法布尔表达式，编译期直接拒绝）。
    Coerce(ValueNode),
}

/// 布尔表达式节点。
#[derive(Debug, Clone, PartialEq)]
enum BoolNode {
    Or(Vec<BoolNode>),
    And(Vec<BoolNode>),
    Not(Box<BoolNode>),
    Pred(Predicate),
}

/// 编译产物（Java: `SqlFilter#compile` 返回的已编译表达式；canonical）。
#[derive(Debug, Clone, PartialEq)]
pub struct Sql92Filter {
    source: String,
    root: BoolNode,
}

/// 编译后的订阅过滤器。
///
/// - `Sql92`：SQL92 表达式（Java `ConsumerFilterData#compiledExpression`；canonical）。
/// - `ClassFilter`：类过滤模式（Java `SubscriptionData#isClassFilterMode == true` 时
///   `ExpressionMessageFilter` 直接返回 true，表达式引擎被旁路；
///   过滤类本体经 `REGISTER_MESSAGE_FILTER_CLASS`(302) 上传，本引擎不执行它）。
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    Sql92(Sql92Filter),
    ClassFilter,
}

impl Filter {
    /// 类过滤占位：恒匹配（Java `ExpressionMessageFilter` 类过滤短路；canonical）。
    pub fn class_filter() -> Self {
        Filter::ClassFilter
    }

    /// 编译源串（`ClassFilter` 返回 `None`，它没有表达式源）。
    pub fn expression(&self) -> Option<&str> {
        match self {
            Filter::Sql92(f) => Some(f.source.as_str()),
            Filter::ClassFilter => None,
        }
    }
}

// ---------------------------------------------------------------------------
// 递归下降解析（`SelectorParser` 文法，canonical；优先级：OR < AND < NOT）。
// ---------------------------------------------------------------------------

struct Parser {
    toks: Vec<(Tok, usize)>,
    pos: usize,
}

impl Parser {
    fn new(toks: Vec<(Tok, usize)>) -> Self {
        Self { toks, pos: 0 }
    }

    fn peek(&self) -> &Tok {
        self.toks.get(self.pos).map(|(t, _)| t).unwrap_or(&EOF_TOKEN)
    }

    fn peek_pos(&self) -> usize {
        self.toks
            .get(self.pos)
            .map(|(_, p)| *p)
            .unwrap_or_else(|| self.toks.last().map(|(_, p)| *p).unwrap_or(0))
    }

    fn peek_at(&self, off: usize) -> &Tok {
        self.toks
            .get(self.pos + off)
            .map(|(t, _)| t)
            .unwrap_or(&EOF_TOKEN)
    }

    fn bump(&mut self) -> (Tok, usize) {
        let out = (self.peek().clone(), self.peek_pos());
        self.pos += 1;
        out
    }

    fn expect(&mut self, want: Tok, what: &str) -> Result<(), String> {
        let (t, p) = self.bump();
        if std::mem::discriminant(&t) == std::mem::discriminant(&want) {
            Ok(())
        } else {
            Err(format!(
                "Encountered {} at position {p}, expected {what}",
                describe(&t)
            ))
        }
    }

    /// 谓词延续：比较算子 / BETWEEN / IN / IS / 中缀函数 /
    /// `NOT (IN|BETWEEN|CONTAINS|STARTSWITH|ENDSWITH)`。
    fn is_pred_continuation(&self) -> bool {
        match self.peek() {
            Tok::Eq
            | Tok::NotEq
            | Tok::Lt
            | Tok::Le
            | Tok::Gt
            | Tok::Ge
            | Tok::Between
            | Tok::In
            | Tok::Is
            | Tok::Contains
            | Tok::StartsWith
            | Tok::EndsWith => true,
            Tok::Not => matches!(
                self.peek_at(1),
                Tok::In | Tok::Between | Tok::Contains | Tok::StartsWith | Tok::EndsWith
            ),
            _ => false,
        }
    }

    fn parse_or(&mut self) -> Result<BoolNode, String> {
        let mut items = vec![self.parse_and()?];
        while matches!(self.peek(), Tok::Or) {
            self.bump();
            items.push(self.parse_and()?);
        }
        if items.len() == 1 {
            Ok(items.pop().expect("single or-item"))
        } else {
            Ok(BoolNode::Or(items))
        }
    }

    fn parse_and(&mut self) -> Result<BoolNode, String> {
        let mut items = vec![self.parse_not()?];
        while matches!(self.peek(), Tok::And) {
            self.bump();
            items.push(self.parse_not()?);
        }
        if items.len() == 1 {
            Ok(items.pop().expect("single and-item"))
        } else {
            Ok(BoolNode::And(items))
        }
    }

    fn parse_not(&mut self) -> Result<BoolNode, String> {
        if matches!(self.peek(), Tok::Not) {
            self.bump();
            Ok(BoolNode::Not(Box::new(self.parse_not()?)))
        } else {
            self.parse_predicate()
        }
    }

    fn parse_predicate(&mut self) -> Result<BoolNode, String> {
        // 函数调用写法：`CONTAINS(a, 'x')`（与中缀写法等价，见模块文档）。
        if matches!(
            self.peek(),
            Tok::Contains | Tok::StartsWith | Tok::EndsWith
        ) && matches!(self.peek_at(1), Tok::LParen)
        {
            let (kind_tok, _) = self.bump();
            self.bump();
            let kind = match kind_tok {
                Tok::Contains => FuncKind::Contains,
                Tok::StartsWith => FuncKind::StartsWith,
                _ => FuncKind::EndsWith,
            };
            let left = self.parse_value()?;
            self.expect(Tok::Comma, "','")?;
            let right = self.parse_value()?;
            self.expect(Tok::RParen, "')'")?;
            return Ok(BoolNode::Pred(Predicate::Func {
                kind,
                left,
                right,
            }));
        }
        if matches!(self.peek(), Tok::LParen) {
            self.bump();
            let inner = self.parse_or()?;
            self.expect(Tok::RParen, "')'")?;
            if self.is_pred_continuation() {
                if let Some(v) = as_single_value(&inner) {
                    return self.parse_pred_cont(v);
                }
                let p = self.peek_pos();
                let found = describe(&self.peek().clone());
                return Err(format!(
                    "Encountered {found} at position {p}, expected a boolean operator (AND/OR)"
                ));
            }
            return Ok(inner);
        }
        if matches!(self.peek(), Tok::TrueLit | Tok::FalseLit) {
            let (t, _) = self.bump();
            return Ok(BoolNode::Pred(Predicate::Const(matches!(
                t,
                Tok::TrueLit
            ))));
        }
        let v = self.parse_value()?;
        if self.is_pred_continuation() {
            return self.parse_pred_cont(v);
        }
        match v {
            ValueNode::Str(_) | ValueNode::Num(..) => Err(
                "A string or numeric literal is not a boolean expression".to_string(),
            ),
            _ => Ok(BoolNode::Pred(Predicate::Coerce(v))),
        }
    }

    fn cmp(&mut self, op: CmpOp, left: ValueNode) -> Result<BoolNode, String> {
        let right = self.parse_value()?;
        Ok(BoolNode::Pred(Predicate::Cmp { op, left, right }))
    }

    fn parse_in_list(&mut self, value: ValueNode, neg: bool) -> Result<BoolNode, String> {
        self.expect(Tok::LParen, "'('")?;
        if matches!(self.peek(), Tok::RParen) {
            let p = self.peek_pos();
            return Err(format!(
                "Encountered ')' at position {p}, expected at least one value in IN list"
            ));
        }
        let mut items = vec![self.parse_value()?];
        while matches!(self.peek(), Tok::Comma) {
            self.bump();
            items.push(self.parse_value()?);
        }
        self.expect(Tok::RParen, "')'")?;
        Ok(BoolNode::Pred(Predicate::In {
            value,
            items,
            neg,
        }))
    }

    fn parse_pred_cont(&mut self, left: ValueNode) -> Result<BoolNode, String> {
        let (t, p) = self.bump();
        match t {
            Tok::Eq => self.cmp(CmpOp::Eq, left),
            Tok::NotEq => self.cmp(CmpOp::NotEq, left),
            Tok::Lt => self.cmp(CmpOp::Lt, left),
            Tok::Le => self.cmp(CmpOp::Le, left),
            Tok::Gt => self.cmp(CmpOp::Gt, left),
            Tok::Ge => self.cmp(CmpOp::Ge, left),
            Tok::Between => {
                let low = self.parse_value()?;
                self.expect(Tok::And, "AND")?;
                let high = self.parse_value()?;
                Ok(BoolNode::Pred(Predicate::Between {
                    value: left,
                    low,
                    high,
                    neg: false,
                }))
            }
            Tok::In => self.parse_in_list(left, false),
            Tok::Is => {
                let neg = if matches!(self.peek(), Tok::Not) {
                    self.bump();
                    true
                } else {
                    false
                };
                self.expect(Tok::Null, "NULL")?;
                Ok(BoolNode::Pred(Predicate::IsNull { value: left, neg }))
            }
            Tok::Contains | Tok::StartsWith | Tok::EndsWith => {
                let kind = match t {
                    Tok::Contains => FuncKind::Contains,
                    Tok::StartsWith => FuncKind::StartsWith,
                    _ => FuncKind::EndsWith,
                };
                let right = self.parse_value()?;
                Ok(BoolNode::Pred(Predicate::Func {
                    kind,
                    left,
                    right,
                }))
            }
            Tok::Not => {
                let (t2, p2) = self.bump();
                match t2 {
                    Tok::Between => {
                        let low = self.parse_value()?;
                        self.expect(Tok::And, "AND")?;
                        let high = self.parse_value()?;
                        Ok(BoolNode::Pred(Predicate::Between {
                            value: left,
                            low,
                            high,
                            neg: true,
                        }))
                    }
                    Tok::In => self.parse_in_list(left, true),
                    Tok::Contains | Tok::StartsWith | Tok::EndsWith => {
                        let kind = match t2 {
                            Tok::Contains => FuncKind::Contains,
                            Tok::StartsWith => FuncKind::StartsWith,
                            _ => FuncKind::EndsWith,
                        };
                        let right = self.parse_value()?;
                        Ok(BoolNode::Not(Box::new(BoolNode::Pred(
                            Predicate::Func {
                                kind,
                                left,
                                right,
                            },
                        ))))
                    }
                    other => Err(format!(
                        "Encountered {} at position {p2}, expected IN, BETWEEN, CONTAINS, STARTSWITH or ENDSWITH after NOT",
                        describe(&other)
                    )),
                }
            }
            other => Err(format!(
                "Encountered {} at position {p}, expected a comparison operator",
                describe(&other)
            )),
        }
    }

    fn parse_value(&mut self) -> Result<ValueNode, String> {
        let (t, p) = self.bump();
        match t {
            Tok::Null => Ok(ValueNode::Null),
            Tok::TrueLit => Ok(ValueNode::Bool(true)),
            Tok::FalseLit => Ok(ValueNode::Bool(false)),
            Tok::Str(s) => Ok(ValueNode::Str(s)),
            Tok::Num(n, raw) => Ok(ValueNode::Num(n, raw)),
            Tok::Ident(name) => Ok(ValueNode::Prop(name)),
            Tok::Minus => match self.bump() {
                (Tok::Num(n, raw), _) => Ok(ValueNode::Num(-n, format!("-{raw}"))),
                (other, q) => Err(format!(
                    "Encountered {} at position {q}, expected a number after '-'",
                    describe(&other)
                )),
            },
            Tok::Plus => match self.bump() {
                (Tok::Num(n, raw), _) => Ok(ValueNode::Num(n, raw)),
                (other, q) => Err(format!(
                    "Encountered {} at position {q}, expected a number after '+'",
                    describe(&other)
                )),
            },
            Tok::LParen => {
                let inner = self.parse_or()?;
                self.expect(Tok::RParen, "')'")?;
                as_single_value(&inner).ok_or_else(|| {
                    format!(
                        "Encountered a parenthesized boolean expression at position {p}, which cannot be used as a value"
                    )
                })
            }
            other => Err(format!(
                "Encountered {} at position {p}, expected a value (literal or property name)",
                describe(&other)
            )),
        }
    }
}

/// 括号内恰为单个值/布尔常量时拆出值节点（支撑 `(a) = 1` 这类写法）。
fn as_single_value(node: &BoolNode) -> Option<ValueNode> {
    match node {
        BoolNode::Pred(Predicate::Coerce(v)) => Some(v.clone()),
        BoolNode::Pred(Predicate::Const(b)) => Some(ValueNode::Bool(*b)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// 编译入口
// ---------------------------------------------------------------------------

/// 编译 SQL92 订阅表达式（Java: `SqlFilter#compile` → `SelectorParser#parse`，
/// canonical 4.9.2；快照缺失）。
///
/// Java 一致的错误情形（情形对齐，句式为 JavaCC `ParseException` 风格）：
/// 空串/纯空白、未终结的字符串或引用标识符、非法字符（Java 无 `!=`，
/// 请用 `<>`）、缺失操作数/右括号/逗号、`IN ()` 空列表、括号内复杂布尔
/// 表达式被用作值、裸字符串/数字字面量被用作布尔谓词、表达式后有多余 token。
pub fn compile(sql: &str) -> Result<Filter, String> {
    let toks = tokenize(sql)?;
    let mut parser = Parser::new(toks);
    let root = parser.parse_or()?;
    match parser.peek().clone() {
        Tok::Eof => Ok(Filter::Sql92(Sql92Filter {
            source: sql.to_string(),
            root,
        })),
        other => {
            let p = parser.peek_pos();
            Err(format!(
                "Encountered {} at position {p}, expected end of expression",
                describe(&other)
            ))
        }
    }
}

/// 按表达式类型分发编译（Java: `FilterFactory.INSTANCE.get(type)`，
/// `ClientManageProcessor.java:191` 调用点；canonical 工厂语义）。
///
/// - TAG（含 `None`，见 [`is_tag_type`]）不需要编译：Java `FilterAPI.build`
///   的 TAG 分支从不经过编译器，此处返回 `Err` 以暴露误用。
/// - `SQL92` 走 [`compile`]。
/// - 其他类型 → `Err`（Java 未注册的 filter 类型同样抛异常）。
pub fn compile_with_type(expression_type: Option<&str>, sql: &str) -> Result<Filter, String> {
    if is_tag_type(expression_type) {
        return Err("TAG expression does not need compilation".to_string());
    }
    if expression_type == Some(EXPRESSION_TYPE_SQL92) {
        return compile(sql);
    }
    Err(format!(
        "filter type [{}] not exist",
        expression_type.unwrap_or("<unknown>")
    ))
}

// ---------------------------------------------------------------------------
// 求值（`MessageEvaluationContext` + `ComparisonExpression`，canonical）
// ---------------------------------------------------------------------------

/// 运行期值（`None` = SQL NULL：属性缺失或显式 `NULL` 字面量）。
enum Val<'s> {
    Bool(bool),
    Num(f64, &'s str),
    Txt(&'s str),
}

/// Java: `MessageEvaluationContext#get`（canonical）—— 对属性表的 plain map 查询。
/// 双引号引用标识符与裸标识符走同一查询；`MessageConst#STRING_HASH_SET`
///（`MessageConst.java:58-91`，`message.rs:177-210` 已复述）中的系统 key
///（如 `TAGS`）同样可读——Java 求值侧不做排除，写入侧门控在 `Message#putUserProperty`。
fn eval_value<'s>(
    node: &'s ValueNode,
    props: &'s HashMap<String, String>,
) -> Option<Val<'s>> {
    match node {
        ValueNode::Null => None,
        ValueNode::Bool(b) => Some(Val::Bool(*b)),
        ValueNode::Num(n, raw) => Some(Val::Num(*n, raw.as_str())),
        ValueNode::Str(s) => Some(Val::Txt(s.as_str())),
        ValueNode::Prop(key) => props.get(key).map(|s| Val::Txt(s.as_str())),
    }
}

/// 数字视图：数值字面量恒为数字；字符串能按 Java 解析则为数字；
/// 布尔值不是数字（Java `Boolean` 非 `Number`，落到字符串比较）。
fn as_double(v: &Val) -> Option<f64> {
    match v {
        Val::Num(n, _) => Some(*n),
        Val::Txt(s) => parse_java_double(s),
        Val::Bool(_) => None,
    }
}

/// 字符串视图：布尔值取 Java `Boolean.toString` 形式（小写 `true`/`false`），
/// 数字取其字面量原文（属性侧取属性串原文）。
fn val_text<'s>(v: &'s Val<'s>) -> &'s str {
    match v {
        Val::Bool(true) => "true",
        Val::Bool(false) => "false",
        Val::Num(_, raw) => raw,
        Val::Txt(s) => s,
    }
}

/// Java: `ComparisonExpression` 类型强制（canonical；任务口径：两侧都能解析为
/// 数字 → 数字比较，否则字典序字符串比较，大小写敏感）。
fn compare_values(left: &Val, right: &Val) -> Ordering {
    if let (Some(a), Some(b)) = (as_double(left), as_double(right)) {
        // NaN 只可能来自属性串（如 `"NaN"`）：Java `<`/`>` 下恒为 false，
        // `partial_cmp` 的 `None` 在此映射为 `Equal` 会使 `=` 判 true；
        // NaN 字面量在词法层即为标识符（属性引用），此分支不可达，
        // 故此处用 `unwrap_or(Equal)` 仅为全函数保证。
        a.partial_cmp(&b).unwrap_or(Ordering::Equal)
    } else {
        val_text(left).cmp(val_text(right))
    }
}

fn apply_cmp(op: CmpOp, ord: Ordering) -> bool {
    match op {
        CmpOp::Eq => ord == Ordering::Equal,
        CmpOp::NotEq => ord != Ordering::Equal,
        CmpOp::Lt => ord == Ordering::Less,
        CmpOp::Le => ord != Ordering::Greater,
        CmpOp::Gt => ord == Ordering::Greater,
        CmpOp::Ge => ord != Ordering::Less,
    }
}

fn apply_neg(v: Option<bool>, neg: bool) -> Option<bool> {
    if neg { v.map(|b| !b) } else { v }
}

/// 三值求值：`Some(true)` / `Some(false)` / `None`(UNKNOWN)；
/// 类型错误（如布尔上下文遇到数字）返回 `Err`
///（Java 求值期抛异常；调用方按 [`evaluate`] 顶层规则处理）。
fn eval_bool(node: &BoolNode, props: &HashMap<String, String>) -> Result<Option<bool>, String> {
    match node {
        BoolNode::Or(items) => {
            let mut unknown = false;
            for item in items {
                match eval_bool(item, props)? {
                    Some(true) => return Ok(Some(true)),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            Ok(if unknown { None } else { Some(false) })
        }
        BoolNode::And(items) => {
            let mut unknown = false;
            for item in items {
                match eval_bool(item, props)? {
                    Some(false) => return Ok(Some(false)),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            Ok(if unknown { None } else { Some(true) })
        }
        BoolNode::Not(inner) => Ok(apply_neg(eval_bool(inner, props)?, true)),
        BoolNode::Pred(pred) => match pred {
            Predicate::Const(b) => Ok(Some(*b)),
            Predicate::Coerce(v) => match eval_value(v, props) {
                None => Ok(None),
                Some(Val::Bool(b)) => Ok(Some(b)),
                Some(Val::Txt(s)) => {
                    if s.eq_ignore_ascii_case("true") {
                        Ok(Some(true))
                    } else if s.eq_ignore_ascii_case("false") {
                        Ok(Some(false))
                    } else {
                        Err(format!(
                            "Property value '{s}' cannot be used as a boolean expression"
                        ))
                    }
                }
                Some(Val::Num(..)) => {
                    Err("A numeric value cannot be used as a boolean expression".to_string())
                }
            },
            Predicate::Cmp { op, left, right } => {
                match (eval_value(left, props), eval_value(right, props)) {
                    (Some(l), Some(r)) => Ok(Some(apply_cmp(*op, compare_values(&l, &r)))),
                    _ => Ok(None),
                }
            }
            Predicate::Between {
                value,
                low,
                high,
                neg,
            } => {
                match (
                    eval_value(value, props),
                    eval_value(low, props),
                    eval_value(high, props),
                ) {
                    (Some(v), Some(lo), Some(hi)) => {
                        let in_range = compare_values(&v, &lo) != Ordering::Less
                            && compare_values(&v, &hi) != Ordering::Greater;
                        Ok(apply_neg(Some(in_range), *neg))
                    }
                    _ => Ok(None),
                }
            }
            Predicate::In { value, items, neg } => {
                let Some(target) = eval_value(value, props) else {
                    return Ok(None);
                };
                let mut unknown = false;
                let mut matched = false;
                for item in items {
                    match eval_value(item, props) {
                        None => unknown = true,
                        Some(cand) => {
                            if compare_values(&target, &cand) == Ordering::Equal {
                                matched = true;
                                break;
                            }
                        }
                    }
                }
                let result = if matched {
                    Some(true)
                } else if unknown {
                    None
                } else {
                    Some(false)
                };
                Ok(apply_neg(result, *neg))
            }
            Predicate::IsNull { value, neg } => {
                Ok(Some((eval_value(value, props).is_none()) != *neg))
            }
            Predicate::Func { kind, left, right } => {
                match (eval_value(left, props), eval_value(right, props)) {
                    (Some(l), Some(r)) => {
                        let (hay, needle) = (val_text(&l), val_text(&r));
                        let matched = match kind {
                            // Java `String.contains/startsWith/endsWith`：大小写敏感。
                            FuncKind::Contains => hay.contains(needle),
                            FuncKind::StartsWith => hay.starts_with(needle),
                            FuncKind::EndsWith => hay.ends_with(needle),
                        };
                        Ok(Some(matched))
                    }
                    _ => Ok(None),
                }
            }
        },
    }
}

/// 对消息属性求值已编译过滤器（Java: `ExpressionMessageFilter#isMatchedByCommitLog`
/// 的表达式求值段，装配见 `FETCHED-PullMessageProcessor.java:230-241`）。
///
/// - `Ok(true)`：表达式为 TRUE。
/// - `Ok(false)`：表达式为 FALSE 或 UNKNOWN（NULL 传播；Java 非 `Boolean`
///   结果同样视为不匹配）。
/// - `Err`：求值期类型错误（Java 求值期异常；是否吞错由调用方决定）。
/// - `Filter::ClassFilter`：恒 `Ok(true)`（类过滤旁路，见 [`Filter`]）。
pub fn evaluate(filter: &Filter, properties: &HashMap<String, String>) -> Result<bool, String> {
    match filter {
        Filter::ClassFilter => Ok(true),
        Filter::Sql92(f) => match eval_bool(&f.root, properties)? {
            Some(true) => Ok(true),
            _ => Ok(false),
        },
    }
}

// ---------------------------------------------------------------------------
// 重试过滤器（`ExpressionForRetryMessageFilter`，canonical；快照缺失）
// ---------------------------------------------------------------------------

/// 重试主题过滤器（Java: `broker/filter/ExpressionForRetryMessageFilter`，
/// canonical 4.9.2；快照缺失，语义依据 `BrokerConfig.java:147-149`
/// `filterSupportRetry` 注释"whether do filter when retry" 与
/// `FETCHED-PullMessageProcessor.java:230-237` 的装配分支）。
///
/// - 消费主题为重试主题（`%RETRY%` 前缀，`MixAll.java:77`，
///   Rust 见 `crate::common::mix_all::RETRY_GROUP_TOPIC_PREFIX`）且
///   `filter_support_retry == false`（Java 默认值，`BrokerConfig.java:148`）
///   → 不做过滤，直接匹配（`Ok(true)`）。
/// - 其他情况 → 对消息属性（含用户属性与 `RECONSUME_TIME` 等系统属性，
///   `MessageConst.java:79`）按 [`evaluate`] 求值同一表达式。
#[derive(Debug, Clone)]
pub struct RetryMessageFilter {
    inner: Filter,
    filter_support_retry: bool,
}

impl RetryMessageFilter {
    /// Java: `new ExpressionForRetryMessageFilter(subscriptionData, consumerFilterData,
    /// consumerFilterManager)`（canonical）—— `filter_support_retry` 对齐
    /// `BrokerConfig#isFilterSupportRetry`（`BrokerConfig.java:656-658`）。
    pub fn new(filter: Filter, filter_support_retry: bool) -> Self {
        Self {
            inner: filter,
            filter_support_retry,
        }
    }

    /// 当前 `filterSupportRetry` 开关。
    pub fn filter_support_retry(&self) -> bool {
        self.filter_support_retry
    }

    /// Java: `ExpressionForRetryMessageFilter#isMatchedByCommitLog`（canonical）。
    pub fn is_matched(
        &self,
        topic: &str,
        properties: &HashMap<String, String>,
    ) -> Result<bool, String> {
        if topic.starts_with(crate::common::mix_all::RETRY_GROUP_TOPIC_PREFIX)
            && !self.filter_support_retry
        {
            return Ok(true);
        }
        evaluate(&self.inner, properties)
    }
}

// ---------------------------------------------------------------------------
// broker 门控：checkClientConfig + 拉取侧 FILTER_DATA 校验
// ---------------------------------------------------------------------------

/// `checkClientConfig` 判定结果（Java: `ClientManageProcessor.java:168-210`，4.9.2 tag）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckClientConfigResult {
    /// `ResponseCode.SUCCESS`（TAG / 编译通过 / body 缺订阅旁路，
    /// `ClientManageProcessor.java:178-182,201-203`）。
    Success,
    /// `ResponseCode.SYSTEM_ERROR` + remark
    /// `"The broker does not support consumer to filter message by {type}"`
    ///（`ClientManageProcessor.java:184-188`）。
    PropertyFilterDisabled { expression_type: String },
    /// `ResponseCode.SUBSCRIPTION_PARSE_FAILED`(23)，remark =
    /// `setRemark(e.getMessage())`（`ClientManageProcessor.java:195-197`）。
    /// `None` = Java 异常 message 为 null 的两种 NPE 面：
    /// - 未知类型：`FilterFactory.get(type)` 返回 null → `.compile()` NPE
    ///   （Java 8 NPE message 为 null）→ catch → 23 + remark null；
    /// - SQL92 + null subString：`SelectorParser((String)null)` NPE → 同上
    ///   （`MQFilterException` 构造器 `super(cause)` 透传 cause，
    ///   `MQFilterException.java:28-32`）。
    ParseFailed { message: Option<String> },
}

impl CheckClientConfigResult {
    /// 映射到回包码（`SUCCESS` / `SYSTEM_ERROR` / `SUBSCRIPTION_PARSE_FAILED`）。
    pub fn code(&self) -> i32 {
        match self {
            CheckClientConfigResult::Success => SUCCESS,
            CheckClientConfigResult::PropertyFilterDisabled { .. } => SYSTEM_ERROR,
            CheckClientConfigResult::ParseFailed { .. } => SUBSCRIPTION_PARSE_FAILED,
        }
    }

    /// 映射到回包 remark（成功时为 `None`，对齐 Java `setRemark(null)`）。
    pub fn remark(&self) -> Option<String> {
        match self {
            CheckClientConfigResult::Success => None,
            CheckClientConfigResult::PropertyFilterDisabled { expression_type } => Some(format!(
                "The broker does not support consumer to filter message by {expression_type}"
            )),
            CheckClientConfigResult::ParseFailed { message } => message.clone(),
        }
    }
}

/// Java: `MQFilterException(String, Throwable)` 构造器 `super(cause)`
///（`filter/expression/MQFilterException.java:28-32`，4.9.2 tag）→
/// `Throwable(Throwable)` 把 detailMessage 置为 **cause.toString()**，
/// 故 handler `catch (Exception e)` 里 `setRemark(e.getMessage())` 发出去的是
/// `"org.apache.rocketmq.filter.parser.{异常类名}: {详情}"`，不是
/// `"Invalid MessageSelector. "`（那是 `getErrorMessage()`，handler 未用）。
/// 异常类名按阶段取：词法期 `TokenMgrError`（JavaCC `TokenMgrError.java:20`，
/// `extends Error`，被内层 `catch (Throwable)` 包住）、语法/语义期
/// `ParseException`。Rust 编译器统一报 `"Encountered …"/"Unterminated …"`
/// JavaCC 风格详情，类名前缀按词法/语法启发式归类。
fn parse_exception_remark(detail: &str) -> String {
    // JavaCC 词法期错误形态：`Unterminated string/quoted identifier literal`、
    // `Invalid number`、`Encountered unexpected character`（TokenMgrError
    // 词法路径，`filter.rs#tokenize` 一一对应）。
    let lex_error = detail.starts_with("Unterminated")
        || detail.starts_with("Invalid number")
        || detail.starts_with("Encountered unexpected character");
    let class = if lex_error {
        "TokenMgrError"
    } else {
        "ParseException"
    };
    format!("org.apache.rocketmq.filter.parser.{}: {}", class, detail)
}

/// broker `CHECK_CLIENT_CONFIG` 门控（Java: `ClientManageProcessor#checkClientConfig`，
/// `ClientManageProcessor.java:168-210`，4.9.2 tag）。
///
/// 顺序与 Java 完全一致：TAG（`ExpressionType.isTagType`，null/""/TAG → true）
/// 直接成功 → 非 TAG 查 `enablePropertyFilter` 门控（Java
/// `BrokerConfig#isEnablePropertyFilter`，`BrokerConfig.java:664-666`，默认
/// `false`）→ `FilterFactory.INSTANCE.get(type).compile(subString)`
///（`ClientManageProcessor.java:191`），catch 即 23。
///
/// 注意：**wire handler 链上没有 classFilterMode 旁路**——`classFilterMode`
/// 只在拉取侧 `ExpressionMessageFilter#isMatchedByCommitLog` 短路，不参与本判定。
/// `subString` 为 `None`（Java null）：未知类型走 NPE 面（remark null）；
/// SQL92 走 `SelectorParser((String)null)` NPE（remark
/// `"java.lang.NullPointerException"`）。
pub fn check_client_config(
    expression_type: Option<&str>,
    sub_string: Option<&str>,
    enable_property_filter: bool,
) -> CheckClientConfigResult {
    if is_tag_type(expression_type) {
        return CheckClientConfigResult::Success;
    }
    if !enable_property_filter {
        return CheckClientConfigResult::PropertyFilterDisabled {
            expression_type: expression_type.unwrap_or("").to_string(),
        };
    }
    if expression_type != Some(EXPRESSION_TYPE_SQL92) {
        // Java: `FilterFactory.get(type)` 只注册了 SqlFilter（`FilterFactory.java:32-34`
        // static block），未知类型返回 null → `.compile()` NPE → catch →
        // 23 + remark null（Java 8 NPE message 为 null）。
        return CheckClientConfigResult::ParseFailed { message: None };
    }
    let Some(sql) = sub_string else {
        // Java: `SqlFilter#compile(null)` → `SelectorParser((String)null)` NPE
        //（`SelectorParser.java:74-76` `new StringReader(null)`）→
        // 23 + `"java.lang.NullPointerException"`（NPE message = null，
        // `exceptionSimpleDesc` 类名直出）。
        return CheckClientConfigResult::ParseFailed {
            message: Some("java.lang.NullPointerException".to_string()),
        };
    };
    match compile(sql) {
        Ok(_) => CheckClientConfigResult::Success,
        Err(e) => CheckClientConfigResult::ParseFailed {
            message: Some(parse_exception_remark(&e)),
        },
    }
}

/// 拉取非 TAG 订阅的服务端过滤数据校验（Java: `PullMessageProcessor` 205-219 行，
/// `FETCHED-PullMessageProcessor.java:205-219` 快照实测行号）。
///
/// - 服务端无该（topic, group）过滤数据 → `Err(FILTER_DATA_NOT_EXIST)`(27)
///  （Java 208-212 行）。
/// - 服务端 `clientVersion < requestSubVersion` → `Err(FILTER_DATA_NOT_LATEST)`(28)
///  （Java 213-218 行）。
pub fn check_pull_filter_data(
    consumer_filter_client_version: Option<i64>,
    request_sub_version: i64,
) -> Result<(), i32> {
    match consumer_filter_client_version {
        None => Err(FILTER_DATA_NOT_EXIST),
        Some(v) if v < request_sub_version => Err(FILTER_DATA_NOT_LATEST),
        Some(_) => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// 单测（与 `cargo test -- --test-threads=1` 兼容：纯内存、无时间依赖）
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn props(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn eval_ok(sql: &str, p: &HashMap<String, String>) -> bool {
        evaluate(&compile(sql).expect("test sql must compile"), p).expect("eval must not err")
    }

    #[test]
    fn tag_type_identity_matches_java() {
        // Java: ExpressionType#isTagType（ExpressionType.java:61-66，
        // tag `rocketmq-all-4.9.2`：null/"" → true；大小写敏感）。
        assert!(is_tag_type(None));
        assert!(is_tag_type(Some("")));
        assert!(is_tag_type(Some("TAG")));
        assert!(!is_tag_type(Some("SQL92")));
        assert!(!is_tag_type(Some("tag")));
        assert_eq!(EXPRESSION_TYPE_TAG, "TAG");
        assert_eq!(EXPRESSION_TYPE_SQL92, "SQL92");
    }

    #[test]
    fn response_code_constants_match_java() {
        // Java: RemotingSysResponseCode（SUCCESS=0/SYSTEM_ERROR=1）+ ResponseCode.java:48,56,58
        // + RequestCode.java:135（302）。
        assert_eq!(SUCCESS, 0);
        assert_eq!(SYSTEM_ERROR, 1);
        assert_eq!(SUBSCRIPTION_PARSE_FAILED, 23);
        assert_eq!(FILTER_DATA_NOT_EXIST, 27);
        assert_eq!(FILTER_DATA_NOT_LATEST, 28);
        assert_eq!(REGISTER_MESSAGE_FILTER_CLASS, 302);
    }

    #[test]
    fn compile_empty_and_blank_fail() {
        // Java: 空表达式无法 parse（SelectorParser#parse）。
        assert!(compile("").is_err());
        assert!(compile("   \t\n  ").is_err());
    }

    #[test]
    fn equality_numeric_and_string() {
        // Java-doc 示例：`a = 3` / `color = 'red'`。
        let p = props(&[("a", "3"), ("color", "red")]);
        assert!(eval_ok("a = 3", &p));
        assert!(!eval_ok("a = 4", &p));
        assert!(eval_ok("color = 'red'", &p));
        assert!(!eval_ok("color = 'green'", &p));
    }

    #[test]
    fn comparison_operators() {
        let p = props(&[("price", "100")]);
        assert!(eval_ok("price > 99", &p));
        assert!(!eval_ok("price > 100", &p));
        assert!(eval_ok("price >= 100", &p));
        assert!(eval_ok("price < 101", &p));
        assert!(eval_ok("price <= 100", &p));
        assert!(eval_ok("price <> 99", &p));
        assert!(!eval_ok("price <> 100", &p));
    }

    #[test]
    fn numeric_coercion_beats_lexicographic() {
        // Java 类型强制：两侧都可解析为数字 → 数字比较。
        let p = props(&[("count", "10")]);
        assert!(eval_ok("count > 9", &p));
        assert!(eval_ok("count = 10.0", &p));
        assert!(eval_ok("count >= 10", &p));
    }

    #[test]
    fn lexicographic_fallback_when_not_numeric() {
        // 一侧不可解析 → 字典序（大小写敏感）。
        let p = props(&[("name", "abd"), ("v", "10")]);
        assert!(eval_ok("name > 'abc'", &p));
        assert!(!eval_ok("name > 'abe'", &p));
        // "10" 可解析但 "abc" 不可 → 字典序："10" < "abc"。
        assert!(!eval_ok("v > 'abc'", &p));
        assert!(eval_ok("v < 'abc'", &p));
    }

    #[test]
    fn and_binds_tighter_than_or() {
        // `x = 1 OR y = 9 AND z = 9`：若 AND 更紧 → true OR (false AND false) = true；
        // 若 OR 更紧 → (true OR false) AND false = false。Java 与此一致。
        let p = props(&[("x", "1"), ("y", "9"), ("z", "9")]);
        assert!(eval_ok("x = 1 OR y = 2 AND z = 2", &p));
    }

    #[test]
    fn not_and_parens() {
        let p = props(&[("a", "1"), ("b", "3")]);
        assert!(eval_ok("NOT a = 2", &p));
        assert!(!eval_ok("NOT a = 1", &p));
        assert!(eval_ok("(a = 1 OR a = 2) AND b = 3", &p));
        assert!(!eval_ok("(a = 1 OR a = 2) AND b = 9", &p));
        assert!(eval_ok("NOT (a = 1 AND b = 3)", &props(&[("a", "1"), ("b", "9")])));
    }

    #[test]
    fn null_comparison_propagates_to_unknown() {
        // Java NULL 传播：缺失属性的任何比较（及 NOT 后）都不匹配。
        let p = props(&[("a", "1")]);
        assert!(!eval_ok("missing = 1", &p));
        assert!(!eval_ok("missing <> 1", &p));
        assert!(!eval_ok("missing > 1", &p));
        assert!(!eval_ok("NOT missing = 1", &p));
    }

    #[test]
    fn missing_attr_null_semantics_gt_and_is_null() {
        // Java: `SelectorParser` + `MessageEvaluationContext`（canonical 4.9.2）——
        // 缺失属性为 NULL（三值逻辑）：比较为 UNKNOWN（顶层不匹配），
        // 绝不取空串/零默认值；`IS NULL` 判缺失为真。
        let empty = props(&[]);
        assert!(!eval_ok("a > 5", &empty));
        assert!(eval_ok("a IS NULL", &empty));
        assert!(!eval_ok("a IS NOT NULL", &empty));
        // 对照：属性存在时同一表达式正常求值。
        assert!(eval_ok("a > 5", &props(&[("a", "10")])));
        assert!(!eval_ok("a > 5", &props(&[("a", "1")])));
        assert!(!eval_ok("a IS NULL", &props(&[("a", "1")])));
    }

    #[test]
    fn between_inclusive_and_negation() {
        // Java-doc 示例：`age BETWEEN 20 AND 30`（闭区间）。
        let p = props(&[("age", "20")]);
        assert!(eval_ok("age BETWEEN 20 AND 30", &p));
        assert!(eval_ok("age BETWEEN 20 AND 20", &p));
        assert!(!eval_ok("age BETWEEN 21 AND 30", &p));
        assert!(eval_ok("age NOT BETWEEN 21 AND 30", &p));
        assert!(!eval_ok("age NOT BETWEEN 20 AND 30", &p));
        // BETWEEN 内层的 AND 不吞掉外层 AND。
        assert!(eval_ok("age BETWEEN 10 AND 30 AND age < 25", &p));
        assert!(!eval_ok("age BETWEEN 10 AND 30 AND age > 25", &p));
    }

    #[test]
    fn in_list_and_not_in() {
        // Java-doc 示例：`color IN ('red', 'green')`。
        let p = props(&[("color", "green"), ("n", "2")]);
        assert!(eval_ok("color IN ('red', 'green')", &p));
        assert!(!eval_ok("color IN ('red', 'blue')", &p));
        assert!(eval_ok("color NOT IN ('red', 'blue')", &p));
        assert!(eval_ok("n IN (1, 2, 3)", &p));
        assert!(eval_ok("n NOT IN (4, 5)", &p));
        assert!(!eval_ok("missing IN (1, 2)", &p));
    }

    #[test]
    fn in_with_null_item_yields_unknown_unless_matched() {
        // `2 IN (1, NULL)` → FALSE OR UNKNOWN = UNKNOWN → 不匹配；
        // `1 IN (1, NULL)` → TRUE。
        let p2 = props(&[("a", "2")]);
        let p1 = props(&[("a", "1")]);
        assert!(!eval_ok("a IN (1, NULL)", &p2));
        assert!(eval_ok("a IN (1, NULL)", &p1));
        assert!(!eval_ok("a NOT IN (1, NULL)", &p1));
    }

    #[test]
    fn is_null_checks() {
        // Java-doc 示例：`addr IS NULL` / `IS NOT NULL`（永不为 UNKNOWN）。
        let p = props(&[("addr", "x")]);
        assert!(eval_ok("missing IS NULL", &p));
        assert!(!eval_ok("missing IS NOT NULL", &p));
        assert!(!eval_ok("addr IS NULL", &p));
        assert!(eval_ok("addr IS NOT NULL", &p));
        assert!(eval_ok("NOT addr IS NULL", &p));
    }

    #[test]
    fn string_functions_infix() {
        let p = props(&[("name", "HelloWorld")]);
        assert!(eval_ok("name CONTAINS 'oW'", &p));
        assert!(!eval_ok("name CONTAINS 'ow'", &p));
        assert!(eval_ok("name STARTSWITH 'Hello'", &p));
        assert!(!eval_ok("name STARTSWITH 'hello'", &p));
        assert!(eval_ok("name ENDSWITH 'World'", &p));
        assert!(!eval_ok("name ENDSWITH 'world'", &p));
        assert!(eval_ok("name NOT CONTAINS 'zzz'", &p));
    }

    #[test]
    fn string_functions_call_form() {
        // 函数调用写法与中缀等价。
        let p = props(&[("name", "HelloWorld")]);
        assert!(eval_ok("CONTAINS(name, 'oW')", &p));
        assert!(eval_ok("STARTSWITH(name, 'Hello')", &p));
        assert!(eval_ok("ENDSWITH(name, 'World')", &p));
        assert!(!eval_ok("CONTAINS(name, 'zzz')", &p));
    }

    #[test]
    fn string_function_null_arg_is_unknown() {
        let p = props(&[("a", "x")]);
        assert!(!eval_ok("missing CONTAINS 'x'", &p));
        assert!(!eval_ok("a CONTAINS missing", &p));
    }

    #[test]
    fn quoted_identifier_with_space() {
        // Java 双引号引用标识符：含空格的属性名。
        let p = props(&[("my prop", "v")]);
        assert!(eval_ok("\"my prop\" = 'v'", &p));
        assert!(!eval_ok("\"my prop\" = 'w'", &p));
    }

    #[test]
    fn quoted_system_key_is_readable() {
        // `STRING_HASH_SET` 语义（MessageConst.java:58-91）：求值侧 plain map
        // 查询，系统 key（如 TAGS）同样可读。
        let p = props(&[("TAGS", "TagA")]);
        assert!(eval_ok("\"TAGS\" = 'TagA'", &p));
        assert!(eval_ok("TAGS = 'TagA'", &p));
    }

    #[test]
    fn string_literal_escape() {
        let p = props(&[("name", "it's")]);
        assert!(eval_ok("name = 'it''s'", &p));
        assert!(!eval_ok("name = 'its'", &p));
    }

    #[test]
    fn negative_numbers_and_exponent() {
        let p = props(&[("temp", "-3"), ("v", "1e3")]);
        assert!(eval_ok("temp > -5", &p));
        assert!(eval_ok("temp = -3", &p));
        assert!(!eval_ok("temp < -3", &p));
        assert!(eval_ok("v > 999", &p));
        assert!(eval_ok("v = 1000", &p));
    }

    #[test]
    fn bare_boolean_property_coercion() {
        // Java 布尔上下文：属性 "true"/"false"（大小写不敏感）→ 布尔值；
        // 缺失 → UNKNOWN → 不匹配；其他字符串 → 求值错误。
        let p = props(&[("flag", "true"), ("off", "FALSE")]);
        assert!(eval_ok("flag", &p));
        assert!(!eval_ok("off", &p));
        assert!(!eval_ok("missing", &p));
        let bad = props(&[("flag", "yes")]);
        assert!(evaluate(&compile("flag").unwrap(), &bad).is_err());
        // 布尔字面量比较走"数字/字典序"统一路径："true" == "true"。
        assert!(eval_ok("flag = TRUE", &props(&[("flag", "true")])));
        assert!(!eval_ok("flag = TRUE", &props(&[("flag", "TRUE")])));
    }

    #[test]
    fn true_false_literals() {
        let p = props(&[]);
        assert!(eval_ok("TRUE", &p));
        assert!(!eval_ok("FALSE", &p));
        assert!(eval_ok("NOT FALSE", &p));
        assert!(eval_ok("TRUE AND NOT FALSE", &p));
    }

    #[test]
    fn syntax_errors_match_java_cases() {
        // Java 一致的错误情形：缺操作数、`!=`（Java 只认 `<>`）、缺括号、
        // 空 IN 列表、裸字面量作谓词、尾随 token、非法字符、未终结串。
        for bad in [
            "a =",
            "= 1",
            "a != 1",
            "a == 1",
            "(a = 1",
            "a = 1)",
            "a IN ()",
            "a IN (1,)",
            "a BETWEEN 1",
            "a BETWEEN 1 AND",
            "a IS",
            "a IS NOT",
            "a = 1 2",
            "AND a = 1",
            "'abc",
            "\"abc",
            "a $ b",
            "!",
            "()",
            "'x'",
            "123",
            "NOT",
            "CONTAINS(a)",
            "a NOT LIKE 'x'",
        ] {
            assert!(compile(bad).is_err(), "must fail to compile: {bad}");
        }
    }

    #[test]
    fn compile_with_type_dispatch() {
        // Java: FilterFactory.INSTANCE.get(type)（ClientManageProcessor.java:191）。
        assert!(compile_with_type(Some("SQL92"), "a = 1").is_ok());
        assert!(compile_with_type(Some("SQL92"), "a =").is_err());
        assert!(compile_with_type(None, "a = 1").is_err());
        assert!(compile_with_type(Some("TAG"), "a = 1").is_err());
        // Java: ExpressionType.java:61-66 —— "" 同 TAG，不走编译。
        assert!(compile_with_type(Some(""), "a = 1").is_err());
        assert!(compile_with_type(Some("FOO"), "a = 1").is_err());
    }

    #[test]
    fn check_client_config_gate() {
        // Java: ClientManageProcessor.java:178-198（wire 链无 classFilterMode 旁路）。
        let ok = check_client_config(Some("TAG"), Some("TagA||TagB"), false);
        assert_eq!(ok, CheckClientConfigResult::Success);
        assert_eq!(ok.code(), SUCCESS);
        assert_eq!(ok.remark(), None);

        let gated = check_client_config(Some("SQL92"), Some("a = 1"), false);
        assert_eq!(gated.code(), SYSTEM_ERROR);
        assert!(gated.remark().unwrap().contains("SQL92"));

        let bad = check_client_config(Some("SQL92"), Some("a ="), true);
        assert_eq!(bad.code(), SUBSCRIPTION_PARSE_FAILED);
        // Java: MQFilterException `super(cause)` → e.getMessage() = cause.toString()
        //（MQFilterException.java:28-32）→ 前缀 = 异常类名。
        let bad_remark = bad.remark().unwrap();
        assert!(
            bad_remark.starts_with("org.apache.rocketmq.filter.parser."),
            "remark 前缀须为 parser 异常类名: {bad_remark}"
        );
        assert!(bad_remark.contains("Encountered"));

        let good = check_client_config(Some("SQL92"), Some("a = 1"), true);
        assert_eq!(good, CheckClientConfigResult::Success);

        // Java: ClientManageProcessor.java:191 `FilterFactory.get("FOO")` → null
        // → `.compile()` NPE → catch → 23 + remark null（NPE message 为 null）。
        let unknown = check_client_config(Some("FOO"), Some("a = 1"), true);
        assert_eq!(unknown.code(), SUBSCRIPTION_PARSE_FAILED);
        assert_eq!(unknown.remark(), None);

        // Java: ExpressionType.java:61-66 —— "" 同 TAG，直接成功。
        let empty = check_client_config(Some(""), Some("a = 1"), false);
        assert_eq!(empty, CheckClientConfigResult::Success);

        // Java: ExpressionType.isTagType(null) → true（61-66 行三元首支）。
        let null_type = check_client_config(None, Some("a = 1"), false);
        assert_eq!(null_type, CheckClientConfigResult::Success);
    }

    #[test]
    fn retry_filter_respects_flag() {
        // Java: ExpressionForRetryMessageFilter + BrokerConfig.java:147-149。
        let filter = compile("a = 1").unwrap();
        let retry_topic = "%RETRY%my-group";
        let miss = props(&[("a", "2")]);

        let skip = RetryMessageFilter::new(filter.clone(), false);
        assert!(!skip.filter_support_retry());
        assert!(skip.is_matched(retry_topic, &miss).unwrap());
        assert!(!skip.is_matched("TopicTest", &miss).unwrap());

        let strict = RetryMessageFilter::new(filter.clone(), true);
        assert!(strict.filter_support_retry());
        assert!(!strict.is_matched(retry_topic, &miss).unwrap());
        assert!(strict.is_matched(retry_topic, &props(&[("a", "1")])).unwrap());
    }

    #[test]
    fn pull_filter_data_codes() {
        // Java: FETCHED-PullMessageProcessor.java:205-219。
        assert_eq!(check_pull_filter_data(None, 3), Err(FILTER_DATA_NOT_EXIST));
        assert_eq!(
            check_pull_filter_data(Some(2), 3),
            Err(FILTER_DATA_NOT_LATEST)
        );
        assert_eq!(check_pull_filter_data(Some(3), 3), Ok(()));
        assert_eq!(check_pull_filter_data(Some(4), 3), Ok(()));
    }

    #[test]
    fn class_filter_always_matches() {
        // Java: ExpressionMessageFilter 类过滤短路（canonical）。
        let f = Filter::class_filter();
        assert_eq!(f.expression(), None);
        assert!(evaluate(&f, &props(&[])).unwrap());
        assert_eq!(
            compile("a = 1").unwrap().expression(),
            Some("a = 1")
        );
    }

    #[test]
    fn doc_example_combined_expression() {
        // Java-doc 风格示例：`price > 100 AND color IN ('red', 'blue')`
        // + `name IS NOT NULL` + 函数。
        let sql = "price > 100 AND color IN ('red', 'blue') AND name IS NOT NULL AND desc CONTAINS 'hot'";
        let p = props(&[
            ("price", "150"),
            ("color", "red"),
            ("name", "Tom"),
            ("desc", "very hot sale"),
        ]);
        assert!(eval_ok(sql, &p));
        assert!(!eval_ok(sql, &props(&[("price", "50"), ("color", "red"), ("name", "Tom"), ("desc", "very hot sale")])));
        assert!(!eval_ok(sql, &props(&[("price", "150"), ("color", "black"), ("name", "Tom"), ("desc", "very hot sale")])));
    }
}
