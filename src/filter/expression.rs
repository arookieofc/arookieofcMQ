//! Java: `filter/expression/` 下 12 个类（tag `rocketmq-all-4.9.2`）：
//! `Expression.java`（17-38）、`BooleanExpression.java`（17-37）、
//! `BinaryExpression.java`（17-70）、`ComparisonExpression.java`（17-409）、
//! `ConstantExpression.java`（17-135）、`PropertyExpression.java`（17-70）、
//! `NowExpression.java`（17-36）、`BooleanConstantExpression.java`（17-37）、
//! `LogicExpression.java`（17-94）、`UnaryExpression.java`（17-279）、
//! `UnaryInExpression.java`（17-61）；
//! 另 `EvaluationContext`/`EmptyEvaluationContext`/`MQFilterException` 见同级模块，
//! `UnaryType` 见 [`crate::filter::unary_type`]。
//!
//! 设计（OUR DEVIATIONS）：本模块不复刻第二套求值引擎——每个节点携带其
//! canonical SQL 源串（[`Expression::sql`]），[`Expression::evaluate`] 默认实现
//! 经 [`crate::common::filter`] 编译求值；节点工厂复刻 Java 创建期守卫
//! （`checkLessThanOperand/checkEqualOperand/between` 合法性），
//! 求值期三值语义由引擎承担。`Display` 输出 canonical 源串（非 Java `toString`
//! 逐字复刻，如相等符号 canonical 为 `=`/`<>` 而非 Java 内部符号 `==`）——已注。

use std::collections::HashMap;
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use super::evaluation_context::EvaluationContext;
use super::mq_filter_exception::MQFilterException;

/// Java `Expression.evaluate` 的 `Object` 结果（Boolean/String/Number/null）的
/// 最小建模：`evaluate` 默认实现仅产出 [`ExprValue::Bool`]（引擎返回 `bool`），
/// 叶节点可直接产出其余变体（见各 `evaluate` 覆盖）。
#[derive(Debug, Clone, PartialEq)]
pub enum ExprValue {
    /// Java `null`。
    Null,
    /// Java `Boolean`。
    Bool(bool),
    /// Java `String`。
    Text(String),
    /// Java 全部 `Number`（`Integer/Long/Double` 等统收为 `f64`；
    /// 毫秒时间戳（< 2^53）精确无损——已注）。
    Num(f64),
}

/// 常量值（[`ConstantExpression`] 携带；供 `createBetween` 等创建期守卫读取）。
#[derive(Debug, Clone, PartialEq)]
pub enum ConstValue {
    /// Java `null`。
    Null,
    /// Java `Boolean`。
    Bool(bool),
    /// Java `Number`（`Integer/Long/Double` 统收 `f64`）。
    Num(f64),
    /// Java `String`。
    Text(String),
}

/// Java: `Expression`（`Expression.java:29-37`）。
pub trait Expression: Send + Sync {
    /// 节点的 canonical SQL 源串（求值/判等/工厂组合均经此串）。
    fn sql(&self) -> String;

    /// 常量折叠视图（默认 `None`；[`ConstantExpression`] 等覆盖；
    /// 对应 Java `instanceof ConstantExpression` + `getValue()` 分支）。
    fn const_value(&self) -> Option<ConstValue> {
        None
    }

    /// 是否为布尔节点（对应 Java `instanceof BooleanExpression`；
    /// 供 `checkLessThanOperand` 使用，默认 `false`）。
    fn is_boolean_node(&self) -> bool {
        false
    }

    /// 是否为布尔常量（对应 Java `instanceof BooleanConstantExpression`；
    /// 供 `checkEqualOperandCompatability` 使用，默认 `false`）。
    fn is_boolean_constant(&self) -> bool {
        false
    }

    /// Java: `evaluate(EvaluationContext)`（35-36 行）。
    ///
    /// 默认实现：以 [`Expression::sql`] 经 [`crate::common::filter::compile`]
    /// 编译后对 `ctx.key_values()` 求值；`Ok(true/false)` → [`ExprValue::Bool`]，
    /// 编译/求值错误 → `Err`（Java 侧分别抛 `MQFilterException`/裸异常，
    /// 此处统一为 [`MQFilterException`]——见包注记）。
    fn evaluate(&self, ctx: &dyn EvaluationContext) -> Result<ExprValue, MQFilterException> {
        let filter = crate::common::filter::compile(&self.sql())
            .map_err(|e| MQFilterException::with_cause("Invalid MessageSelector. ", e))?;
        crate::common::filter::evaluate(&filter, &ctx.key_values())
            .map(ExprValue::Bool)
            .map_err(MQFilterException::evaluation_error)
    }
}

/// Java: `BooleanExpression`（`BooleanExpression.java:30-37`).
///
/// `Debug` 为超特征（`unwrap_err`/断言可用；全部实现皆 `Debug`——已注）。
pub trait BooleanExpression: Expression + std::fmt::Debug {
    /// Java: `matches(EvaluationContext)`（35 行；各实现均为
    /// `Boolean.TRUE.equals(evaluate(...))`，非 `TRUE`（含 `null`）一律 `false`）。
    fn matches(&self, ctx: &dyn EvaluationContext) -> Result<bool, MQFilterException> {
        match self.evaluate(ctx)? {
            ExprValue::Bool(true) => Ok(true),
            _ => Ok(false),
        }
    }
}

// ---------------------------------------------------------------------------
// 叶节点
// ---------------------------------------------------------------------------

/// 当前毫秒（Java `System.currentTimeMillis()`；`long` → `i64`）。
pub fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Java: `ConstantExpression`（`ConstantExpression.java:31-135`）。
#[derive(Debug, Clone, PartialEq)]
pub struct ConstantExpression {
    value: ConstValue,
}

impl ConstantExpression {
    /// Java: `ConstantExpression(Object value)`（35-37 行）。
    pub fn new(value: ConstValue) -> Self {
        Self { value }
    }

    /// 空常量（Java `null` 字面量；`toString` → `"NULL"`，见 83-86 行）。
    pub fn null() -> Self {
        Self::new(ConstValue::Null)
    }

    /// 布尔常量。
    pub fn boolean(v: bool) -> Self {
        Self::new(ConstValue::Bool(v))
    }

    /// 字符串常量。
    pub fn string(s: impl Into<String>) -> Self {
        Self::new(ConstValue::Text(s.into()))
    }

    /// 数字常量（Java `new ConstantExpression(Number)`；构造期不校验，
    /// 与 Java 一致——文本入口的校验见 `create_from_decimal/create_float`）。
    pub fn number(v: f64) -> Self {
        Self::new(ConstValue::Num(v))
    }

    /// Java: `createNow()`（67-69 行）→ [`NowExpression`]。
    pub fn create_now() -> NowExpression {
        NowExpression
    }

    /// Java: `createFromDecimal(String)`（`ConstantExpression.java:39-54`，
    /// tag `rocketmq-all-4.9.2`）：剥单个 `l`/`L` 后缀后交 `new Long(text)`；
    /// `Long.parseLong` 接受首位 `+`/`-`，报错引用剥后缀后的文本
    /// （`NumberFormatException: For input string: "<stripped>"`）。
    /// 限 Java `Long` 范围（Rust `i64` 同宽——已注），`int` 范围内仍以
    /// `Num` 承载（求值经引擎 `f64`，行为一致——已注）。
    pub fn create_from_decimal(text: &str) -> Result<Self, MQFilterException> {
        let t = text
            .strip_suffix(['l', 'L'])
            .unwrap_or(text);
        let digits = t.strip_prefix(['+', '-']).unwrap_or(t);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(MQFilterException::with_code(
                -1,
                format!("For input string: \"{t}\""),
            ));
        }
        match t.parse::<i64>() {
            Ok(v) => Ok(Self::number(v as f64)),
            Err(_) => Err(MQFilterException::with_code(
                -1,
                format!("For input string: \"{t}\""),
            )),
        }
    }

    /// Java: `createFloat(String)`（`ConstantExpression.java:56-65`，
    /// tag `rocketmq-all-4.9.2`）：`new Double(text)` 后两臂逐字转写
    /// （`Double.MAX_VALUE/MIN_VALUE` 分别为 `f64::MAX/MIN_POSITIVE`——
    /// 同为 IEEE 754 同值；`NaN` 双臂比较恒假故直落返回值，
    /// `+Infinity` 落 `greater` 臂、`-Infinity`/零/负数/次正规落 `less` 臂）。
    pub fn create_float(text: &str) -> Result<Self, MQFilterException> {
        let v: f64 = text.parse().map_err(|_| {
            MQFilterException::with_code(-1, format!("For input string: \"{text}\""))
        })?;
        if v > f64::MAX {
            return Err(MQFilterException::with_code(
                -1,
                format!("{text} is greater than 1.7976931348623157E308"),
            ));
        }
        if v < f64::MIN_POSITIVE {
            return Err(MQFilterException::with_code(
                -1,
                format!("{text} is less than 4.9E-324"),
            ));
        }
        Ok(Self::number(v))
    }

    /// Java: `getValue()`（75-77 行）。
    pub fn get_value(&self) -> &ConstValue {
        &self.value
    }

    /// Java: `encodeString(String)`（119-133 行；`'` 加倍后单引号包裹）。
    pub fn encode_string(s: &str) -> String {
        let mut out = String::with_capacity(s.len() + 2);
        out.push('\'');
        for c in s.chars() {
            if c == '\'' {
                out.push('\'');
            }
            out.push(c);
        }
        out.push('\'');
        out
    }

    /// 常量 canonical 源串（Java `toString`，82-94 行：`null`→`NULL`，
    /// 布尔→`TRUE`/`FALSE`，字符串→`encodeString`，数字→字面量）。
    pub fn literal_sql(v: &ConstValue) -> String {
        match v {
            ConstValue::Null => "NULL".to_string(),
            ConstValue::Bool(true) => "TRUE".to_string(),
            ConstValue::Bool(false) => "FALSE".to_string(),
            ConstValue::Text(s) => Self::encode_string(s),
            ConstValue::Num(n) => render_num(*n),
        }
    }
}

/// 数字字面量渲染（整数值无小数点；与引擎词法兼容）。
fn render_num(n: f64) -> String {
    if n.is_finite() && n.fract() == 0.0 && n.abs() < 9.007199254740992e15 {
        format!("{}", n as i64)
    } else {
        format!("{n:?}")
    }
}

impl Expression for ConstantExpression {
    fn sql(&self) -> String {
        Self::literal_sql(&self.value)
    }

    fn const_value(&self) -> Option<ConstValue> {
        Some(self.value.clone())
    }

    fn evaluate(&self, _ctx: &dyn EvaluationContext) -> Result<ExprValue, MQFilterException> {
        // Java: `ConstantExpression.java:71-73` 直接返回值。
        Ok(match &self.value {
            ConstValue::Null => ExprValue::Null,
            ConstValue::Bool(b) => ExprValue::Bool(*b),
            ConstValue::Text(s) => ExprValue::Text(s.clone()),
            ConstValue::Num(n) => ExprValue::Num(*n),
        })
    }
}

impl fmt::Display for ConstantExpression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.sql())
    }
}

/// Java: `NowExpression`（`NowExpression.java:23-36`；`ConstantExpression`
/// 子类，`super("now")`）。
///
/// OUR DEVIATIONS：[`Expression::sql`] 在每次调用时取 fresh 毫秒字面量
/// （求值时刻展开），故手建 `a <= now` 树求值即 Java 语义；
/// 而**解析所得**的标识符 `now` 仍走属性缺失→`NULL`（见 `parser` 注记）——已注。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NowExpression;

impl NowExpression {
    /// Java: `getValue()`（32-34 行）：求值时刻的当前毫秒。
    pub fn get_value() -> i64 {
        now_millis()
    }
}

impl Expression for NowExpression {
    fn sql(&self) -> String {
        // 对应 `super("now")` 的字面量位置：此处展开为求值时刻毫秒。
        render_num(now_millis() as f64)
    }

    fn const_value(&self) -> Option<ConstValue> {
        // Java `getValue()` 返回 `Long`（`instanceof Number` 为真，
        // 故关系工厂的 `checkLessThanOperand` 放行——已注）。
        Some(ConstValue::Num(now_millis() as f64))
    }

    fn evaluate(&self, _ctx: &dyn EvaluationContext) -> Result<ExprValue, MQFilterException> {
        // Java: `NowExpression.java:28-30` 返回当前毫秒。
        Ok(ExprValue::Num(now_millis() as f64))
    }
}

impl fmt::Display for NowExpression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.sql())
    }
}

/// Java: `BooleanConstantExpression`（`BooleanConstantExpression.java:23-37`；
/// `ConstantExpression` 子类 + `BooleanExpression`；`NULL/TRUE/FALSE` 三单例）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BooleanConstantExpression {
    value: Option<bool>,
}

impl BooleanConstantExpression {
    /// Java: `NULL`（27 行）。
    pub const NULL: Self = Self { value: None };
    /// Java: `TRUE`（28 行）。
    pub const TRUE: Self = Self { value: Some(true) };
    /// Java: `FALSE`（29 行）。
    pub const FALSE: Self = Self { value: Some(false) };

    /// Java: `BooleanConstantExpression(Object value)`（31-33 行）。
    pub fn new(value: Option<bool>) -> Self {
        Self { value }
    }
}

impl Expression for BooleanConstantExpression {
    fn sql(&self) -> String {
        match self.value {
            None => "NULL".to_string(),
            Some(true) => "TRUE".to_string(),
            Some(false) => "FALSE".to_string(),
        }
    }

    fn const_value(&self) -> Option<ConstValue> {
        Some(match self.value {
            None => ConstValue::Null,
            Some(b) => ConstValue::Bool(b),
        })
    }

    fn is_boolean_node(&self) -> bool {
        true
    }

    fn is_boolean_constant(&self) -> bool {
        true
    }

    fn evaluate(&self, _ctx: &dyn EvaluationContext) -> Result<ExprValue, MQFilterException> {
        Ok(match self.value {
            None => ExprValue::Null,
            Some(b) => ExprValue::Bool(b),
        })
    }
}

impl BooleanExpression for BooleanConstantExpression {}

impl fmt::Display for BooleanConstantExpression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.sql())
    }
}

/// Java: `PropertyExpression`（`PropertyExpression.java:27-70`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropertyExpression {
    name: String,
}

impl PropertyExpression {
    /// Java: `PropertyExpression(String name)`（30-32 行）。
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }

    /// Java: `getName()`（38-40 行）。
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl Expression for PropertyExpression {
    fn sql(&self) -> String {
        // Java `toString`（47-49 行）即属性名。
        self.name.clone()
    }

    fn evaluate(&self, ctx: &dyn EvaluationContext) -> Result<ExprValue, MQFilterException> {
        // Java: `PropertyExpression.java:34-37` `context.get(name)`；
        // `null` → [`ExprValue::Null`]，余者文本。
        Ok(match ctx.get(&self.name) {
            None => ExprValue::Null,
            Some(s) => ExprValue::Text(s),
        })
    }
}

impl fmt::Display for PropertyExpression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

// ---------------------------------------------------------------------------
// 复合节点（canonical SQL 组合 + Java 创建期守卫）
// ---------------------------------------------------------------------------

/// 关系算子（Java 各匿名 `ComparisonExpression` 子类的
/// `getExpressionSymbol()`；canonical 源串用 SQL 符号，
/// `==` 仅 Java 内部符号——见包注记）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    /// `=`（Java 内部符号 `"=="`）。
    Eq,
    /// `<>`。
    NotEq,
    /// `>`。
    Gt,
    /// `>=`。
    Ge,
    /// `<`。
    Lt,
    /// `<=`。
    Le,
}

impl CmpOp {
    fn sql(self) -> &'static str {
        match self {
            CmpOp::Eq => "=",
            CmpOp::NotEq => "<>",
            CmpOp::Gt => ">",
            CmpOp::Ge => ">=",
            CmpOp::Lt => "<",
            CmpOp::Le => "<=",
        }
    }
}

/// Java: `ComparisonExpression`（`ComparisonExpression.java:33-409`）及
/// `BinaryExpression` 左右件（`BinaryExpression.java:29-47`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComparisonNode {
    op: CmpOp,
    left_sql: String,
    right_sql: String,
}

impl ComparisonNode {
    fn build(
        op: CmpOp,
        left: &dyn Expression,
        right: &dyn Expression,
        check_less_than: bool,
    ) -> Result<Self, MQFilterException> {
        if check_less_than {
            check_less_than_operand(left)?;
            check_less_than_operand(right)?;
        } else {
            check_equal_operand(left)?;
            check_equal_operand(right)?;
            check_equal_operand_compat(left, right)?;
        }
        Ok(Self {
            op,
            left_sql: left.sql(),
            right_sql: right.sql(),
        })
    }

    /// Java: `createEqual`（`ComparisonExpression.java:125-131`）。
    pub fn create_equal(l: &dyn Expression, r: &dyn Expression) -> Result<Self, MQFilterException> {
        Self::build(CmpOp::Eq, l, r, false)
    }

    /// Java: `createNotEqual`（121-123 行；`= createNOT(createEqual(...))`，
    /// canonical 源串为 `NOT (l = r)`——见包注记）。
    pub fn create_not_equal(
        l: &dyn Expression,
        r: &dyn Expression,
    ) -> Result<UnaryNode, MQFilterException> {
        Ok(UnaryNode::not_sql(format!("({} = {})", l.sql(), r.sql())))
    }

    /// Java: `createGreaterThan`（149-160 行）。
    pub fn create_greater_than(
        l: &dyn Expression,
        r: &dyn Expression,
    ) -> Result<Self, MQFilterException> {
        Self::build(CmpOp::Gt, l, r, true)
    }

    /// Java: `createGreaterThanEqual`（162-175 行）。
    pub fn create_greater_than_equal(
        l: &dyn Expression,
        r: &dyn Expression,
    ) -> Result<Self, MQFilterException> {
        Self::build(CmpOp::Ge, l, r, true)
    }

    /// Java: `createLessThan`（177-191 行）。
    pub fn create_less_than(
        l: &dyn Expression,
        r: &dyn Expression,
    ) -> Result<Self, MQFilterException> {
        Self::build(CmpOp::Lt, l, r, true)
    }

    /// Java: `createLessThanEqual`（193-207 行）。
    pub fn create_less_than_equal(
        l: &dyn Expression,
        r: &dyn Expression,
    ) -> Result<Self, MQFilterException> {
        Self::build(CmpOp::Le, l, r, true)
    }

    /// Java: `createBetween`（50-68 行；`AND(>=(v,lo), <=(v,hi))`，
    /// 常量界非法（`rv < lv`）直接抛错——此处 `Err`，消息逐字）。
    pub fn create_between(
        value: &dyn Expression,
        low: &dyn Expression,
        high: &dyn Expression,
    ) -> Result<LogicNode, MQFilterException> {
        if let (Some(l), Some(r)) = (low.const_value(), high.const_value()) {
            if !matches!(l, ConstValue::Null) && !matches!(r, ConstValue::Null) {
                if let Some(ord) = const_order(&r, &l) {
                    if ord == std::cmp::Ordering::Less {
                        return Err(MQFilterException::with_code(
                            -1,
                            format!(
                                "Illegal values of between, left value({}) must less than or equal to right value({})",
                                ConstantExpression::literal_sql(&l),
                                ConstantExpression::literal_sql(&r)
                            ),
                        ));
                    }
                }
            }
        }
        let ge = Self::build(CmpOp::Ge, value, low, true)?;
        let le = Self::build(CmpOp::Le, value, high, true)?;
        Ok(LogicNode::and_sql(ge.sql(), le.sql()))
    }

    /// Java: `createNotBetween`（70-72 行；`OR(<(v,lo), >(v,hi))`）。
    pub fn create_not_between(
        value: &dyn Expression,
        low: &dyn Expression,
        high: &dyn Expression,
    ) -> Result<LogicNode, MQFilterException> {
        let lt = Self::build(CmpOp::Lt, value, low, true)?;
        let gt = Self::build(CmpOp::Gt, value, high, true)?;
        Ok(LogicNode::or_sql(lt.sql(), gt.sql()))
    }

    /// Java: `createInFilter`（`ComparisonExpression.java:73-80`，
    /// tag `rocketmq-all-4.9.2`；`left` 非属性直接抛错——
    /// Rust 侧以 `&PropertyExpression` 参数静态保证，见包注记；
    /// 空列表经 [`UnaryNode::in_sql`] 短路为 `FALSE`）。
    pub fn create_in_filter(
        prop: &PropertyExpression,
        items: &[ConstantExpression],
        neg: bool,
    ) -> UnaryNode {
        UnaryNode::in_sql(prop.sql(), items.iter().map(|c| c.sql()).collect(), neg)
    }

    /// Java: `createIsNull`（111-113 行）。
    pub fn create_is_null(l: &dyn Expression) -> UnaryNode {
        UnaryNode::is_null_sql(l.sql(), false)
    }

    /// Java: `createIsNotNull`（115-117 行）。
    pub fn create_is_not_null(l: &dyn Expression) -> UnaryNode {
        UnaryNode::is_null_sql(l.sql(), true)
    }
}

impl Expression for ComparisonNode {
    fn sql(&self) -> String {
        format!("({} {} {})", self.left_sql, self.op.sql(), self.right_sql)
    }

    fn is_boolean_node(&self) -> bool {
        true
    }
}

impl BooleanExpression for ComparisonNode {}

impl fmt::Display for ComparisonNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.sql())
    }
}

/// Java: `checkLessThanOperand`（`ComparisonExpression.java:232-247`）：
/// 常量侧非 `Number` → 错；布尔表达式 → 错。
fn check_less_than_operand(expr: &dyn Expression) -> Result<(), MQFilterException> {
    if let Some(v) = expr.const_value() {
        if !matches!(v, ConstValue::Num(_)) {
            return Err(MQFilterException::with_code(
                -1,
                format!("Value '{}' cannot be compared.", expr.sql()),
            ));
        }
        return Ok(());
    }
    if expr.is_boolean_node() {
        return Err(MQFilterException::with_code(
            -1,
            format!("Value '{}' cannot be compared.", expr.sql()),
        ));
    }
    Ok(())
}

/// Java: `checkEqualOperand`（253-260 行）：`null` 常量 → 错。
fn check_equal_operand(expr: &dyn Expression) -> Result<(), MQFilterException> {
    if matches!(expr.const_value(), Some(ConstValue::Null)) {
        return Err(MQFilterException::with_code(
            -1,
            format!("'{}' cannot be compared.", expr.sql()),
        ));
    }
    Ok(())
}

/// Java: `checkEqualOperandCompatability`（265-273 行）：双常量且左为布尔
/// 常量而右非布尔常量 → 错。
fn check_equal_operand_compat(l: &dyn Expression, r: &dyn Expression) -> Result<(), MQFilterException> {
    if l.const_value().is_some()
        && r.const_value().is_some()
        && l.is_boolean_constant()
        && !r.is_boolean_constant()
    {
        return Err(MQFilterException::with_code(
            -1,
            format!("'{}' cannot be compared with '{}'", l.sql(), r.sql()),
        ));
    }
    Ok(())
}

/// 常量序（供 `createBetween` 合法性检查；`Num` 数值比，`Text` 字典序，
/// `Bool` 按 `false < true`；`Null`/混型返回 `None` 跳过检查——
/// Java `__compare` 混型转换迷宫不逐字复刻，见包注记）。
fn const_order(l: &ConstValue, r: &ConstValue) -> Option<std::cmp::Ordering> {
    match (l, r) {
        (ConstValue::Num(a), ConstValue::Num(b)) => a.partial_cmp(b),
        (ConstValue::Text(a), ConstValue::Text(b)) => Some(a.cmp(b)),
        (ConstValue::Bool(a), ConstValue::Bool(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

/// Java: `LogicExpression`（`LogicExpression.java:26-94`；
/// `createOR` 36 行符号 `"||"`、`createAND` 61 行符号 `"&&"`——
/// canonical 源串用 SQL 关键字 `OR`/`AND`，见包注记）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicNode {
    and: bool,
    left_sql: String,
    right_sql: String,
}

impl LogicNode {
    fn new(and: bool, left_sql: String, right_sql: String) -> Self {
        Self { and, left_sql, right_sql }
    }

    /// Java: `createAND`（61-79 行，取 `BooleanExpression` 两侧）。
    pub fn create_and(l: &dyn BooleanExpression, r: &dyn BooleanExpression) -> Self {
        Self::and_sql(l.sql(), r.sql())
    }

    /// Java: `createOR`（36-59 行）。
    pub fn create_or(l: &dyn BooleanExpression, r: &dyn BooleanExpression) -> Self {
        Self::or_sql(l.sql(), r.sql())
    }

    pub(crate) fn and_sql(l: String, r: String) -> Self {
        Self::new(true, l, r)
    }

    pub(crate) fn or_sql(l: String, r: String) -> Self {
        Self::new(false, l, r)
    }
}

impl Expression for LogicNode {
    fn sql(&self) -> String {
        format!(
            "({} {} {})",
            self.left_sql,
            if self.and { "AND" } else { "OR" },
            self.right_sql
        )
    }

    fn is_boolean_node(&self) -> bool {
        true
    }
}

impl BooleanExpression for LogicNode {}

impl fmt::Display for LogicNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.sql())
    }
}

/// Java: `UnaryExpression`（`UnaryExpression.java:38-279`） + `UnaryInExpression`
///（`UnaryInExpression.java:27-61`）的 canonical 合成节点。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnaryNode {
    sql: String,
}

impl UnaryNode {
    fn new(sql: String) -> Self {
        Self { sql }
    }

    /// Java: `createNegate`（`UnaryExpression.java:54-73`，符号 `"-"`，返回
    /// 普通 `Expression`）。
    pub fn create_negate(e: &dyn Expression) -> Self {
        Self::new(format!("-({})", e.sql()))
    }

    /// Java: `createNOT`（154-170 行，符号 `"NOT"`；`toString` 形如 `(NOT x)`，
    /// canonical 源串为 `NOT (x)`——见包注记）。
    pub fn create_not(e: &dyn BooleanExpression) -> Self {
        Self::not_sql(e.sql())
    }

    pub(crate) fn not_sql(inner: String) -> Self {
        Self::new(format!("NOT ({inner})"))
    }

    /// Java: `createInExpression`（`UnaryExpression.java:75-107`，
    /// tag `rocketmq-all-4.9.2`；`IN`/`NOT IN`，`toString` 见
    /// 114-141 行）：空列表即 `inList == null`，求值
    /// `(inList != null && inList.contains(rvalue)) ^ not` 落
    /// `FALSE`（`IN`）/`TRUE`（`NOT IN`），此处直接短路为布尔常量
    /// （`SelectorParser.jj:337-376` 仍要求字面量至少一项，
    /// 故 `IN ()` 解析期照旧拒绝——见引擎测试）。
    pub fn create_in_expression(
        prop: &PropertyExpression,
        items: &[ConstantExpression],
        neg: bool,
    ) -> Self {
        Self::in_sql(prop.sql(), items.iter().map(|c| c.sql()).collect(), neg)
    }

    pub(crate) fn in_sql(prop_sql: String, items: Vec<String>, neg: bool) -> Self {
        if items.is_empty() {
            // Java: `UnaryExpression.java:80-81,101-105`（tag `rocketmq-all-4.9.2`）——
            // 空列表 `inList` 为 `null`，`(false) ^ not`：`IN` → FALSE，
            // `NOT IN` → TRUE。
            return Self::new(if neg { "TRUE".to_string() } else { "FALSE".to_string() });
        }
        Self::new(format!(
            "{} {}IN ({})",
            prop_sql,
            if neg { "NOT " } else { "" },
            items.join(", ")
        ))
    }

    /// Java: `createIsNull/createIsNotNull` 经 `doCreateEqual(..., NULL)`；
    /// canonical 形如 `x IS NULL` / `x IS NOT NULL`。
    pub(crate) fn is_null_sql(inner: String, neg: bool) -> Self {
        Self::new(format!(
            "{inner} IS {}NULL",
            if neg { "NOT " } else { "" }
        ))
    }

    /// Java: `createBooleanCast`（172-198 行，符号 `""`；canonical 为括号，
    /// 引擎按 `Coerce` 求值——见包注记）。
    pub fn create_boolean_cast(e: &dyn Expression) -> Self {
        Self::new(format!("({})", e.sql()))
    }

    /// IS NULL / IS NOT NULL 的求值经引擎；`matches` 语义与 Java
    /// `UnaryInExpression.matches`（50-53 行）一致（`TRUE` 方为真）。
    pub fn is_not(&self) -> bool {
        self.sql.contains("NOT")
    }
}

impl Expression for UnaryNode {
    fn sql(&self) -> String {
        self.sql.clone()
    }

    fn is_boolean_node(&self) -> bool {
        // Java: `NOT`/boolean-cast 经 `BooleanUnaryExpression`
        //（`implements BooleanExpression`，142 行）为布尔；
        // `-x`（NEGATE）为数值——此处保守地仅当源串非取负时判真？
        // 不：Java `instanceof` 按类不按符号，而 NEGATE 节点类为普通
        // `UnaryExpression`（非 `BooleanExpression`）。以符号区分：
        !self.sql.starts_with('-')
    }
}

impl BooleanExpression for UnaryNode {}

impl fmt::Display for UnaryNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.sql)
    }
}

/// Java `ExpressionTest` 侧 `PropertyContext` 的等价构造辅助：
/// 由 `(key, value)` 对批量建表（值经 `ToString`）。
pub fn context_of(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::evaluation_context::MapEvaluationContext;

    fn ctx(pairs: &[(&str, &str)]) -> MapEvaluationContext {
        MapEvaluationContext::with(context_of(pairs))
    }

    #[test]
    fn d6_manual_now_tree_matches_java() {
        // Java: `ExpressionTest.testEvaluate_now` —— `a <= now` 手建树，
        // `a = now` 时刻 → TRUE。
        let a = PropertyExpression::new("a");
        let now = ConstantExpression::create_now();
        let le = ComparisonNode::create_less_than_equal(&a, &now).unwrap();
        let moment = NowExpression::get_value().to_string();
        let c = ctx(&[("a", &moment)]);
        assert!(le.matches(&c).unwrap());
    }

    #[test]
    fn d6_and_or_not_in_between_is_null() {
        // Java: `ExpressionTest` 组合语义抽样（经引擎）。
        let c = ctx(&[("a", "3"), ("b", "5"), ("c", "6"), ("d", "1")]);
        let a = PropertyExpression::new("a");
        let three = ConstantExpression::create_from_decimal("3").unwrap();
        assert!(
            ComparisonNode::create_equal(&a, &three)
                .unwrap()
                .matches(&c)
                .unwrap()
        );
        // `a in ('3','4','5')`。
        let items = ["3", "4", "5"]
            .iter()
            .map(|s| ConstantExpression::string(*s))
            .collect::<Vec<_>>();
        assert!(
            ComparisonNode::create_in_filter(&a, &items, false)
                .matches(&c)
                .unwrap()
        );
        assert!(
            !ComparisonNode::create_in_filter(&a, &items, true)
                .matches(&c)
                .unwrap()
        );
        // `a between 2 and 10`。
        let two = ConstantExpression::create_from_decimal("2").unwrap();
        let ten = ConstantExpression::create_from_decimal("10").unwrap();
        assert!(
            ComparisonNode::create_between(&a, &two, &ten)
                .unwrap()
                .matches(&c)
                .unwrap()
        );
        // `missing is null` / `a is not null`。
        let missing = PropertyExpression::new("missing");
        assert!(
            ComparisonNode::create_is_null(&missing)
                .matches(&c)
                .unwrap()
        );
        assert!(
            ComparisonNode::create_is_not_null(&a)
                .matches(&c)
                .unwrap()
        );
        // `NOT (a = 4)`。
        let four = ConstantExpression::create_from_decimal("4").unwrap();
        assert!(
            ComparisonNode::create_not_equal(&a, &four)
                .unwrap()
                .matches(&c)
                .unwrap()
        );
    }

    #[test]
    fn d6_creation_guards_match_java_messages() {
        // Java: `checkLessThanOperand` —— 字符串常量禁关系比较。
        let s = ConstantExpression::string("up");
        let a = PropertyExpression::new("a");
        let err = ComparisonNode::create_greater_than(&a, &s).unwrap_err();
        assert_eq!(err.error_message(), "Value ''up'' cannot be compared.");
        // Java: `checkEqualOperand` —— NULL 侧具名（消息取被拒操作数自身）。
        let n = ConstantExpression::null();
        let err = ComparisonNode::create_equal(&a, &n).unwrap_err();
        assert_eq!(err.error_message(), "'NULL' cannot be compared.");
        // Java: `checkEqualOperandCompatability`。
        let t = BooleanConstantExpression::TRUE;
        let one = ConstantExpression::create_from_decimal("1").unwrap();
        let err = ComparisonNode::create_equal(&t, &one).unwrap_err();
        assert_eq!(err.error_message(), "'TRUE' cannot be compared with '1'");
        // Java: `createBetween` 逆界。
        let ten = ConstantExpression::create_from_decimal("10").unwrap();
        let zero = ConstantExpression::create_from_decimal("0").unwrap();
        let err = ComparisonNode::create_between(&a, &ten, &zero).unwrap_err();
        assert_eq!(
            err.error_message(),
            "Illegal values of between, left value(10) must less than or equal to right value(0)"
        );
    }

    #[test]
    fn d6_constant_factories_match_java() {
        // Java: `ConstantExpression.java:39-65`（tag `rocketmq-all-4.9.2`）。
        assert_eq!(
            ConstantExpression::create_from_decimal("12l").unwrap().sql(),
            "12"
        );
        assert!(ConstantExpression::create_from_decimal("100000000000000000000000").is_err());
        assert!(ConstantExpression::create_float("1e999").is_err());
        assert_eq!(
            ConstantExpression::create_float("1e999").unwrap_err().error_message(),
            "1e999 is greater than 1.7976931348623157E308"
        );
        assert_eq!(ConstantExpression::encode_string("'tag'"), "'''tag'''");
    }

    #[test]
    fn d6_decimal_sign_and_stripped_error_text() {
        // Java: `ConstantExpression.java:39-54`（tag `rocketmq-all-4.9.2`）——
        // `new Long(text)` 接受首位 `+`/`-`；报错引用剥后缀后的文本。
        assert_eq!(
            ConstantExpression::create_from_decimal("+12").unwrap().sql(),
            "12"
        );
        assert_eq!(
            ConstantExpression::create_from_decimal("-12").unwrap().sql(),
            "-12"
        );
        assert_eq!(
            ConstantExpression::create_from_decimal("-12L").unwrap().sql(),
            "-12"
        );
        assert_eq!(
            ConstantExpression::create_from_decimal("12lL").unwrap_err().error_message(),
            "For input string: \"12l\""
        );
        assert_eq!(
            ConstantExpression::create_from_decimal("abc").unwrap_err().error_message(),
            "For input string: \"abc\""
        );
    }

    #[test]
    fn d6_float_nan_and_negative_infinity_arms() {
        // Java: `ConstantExpression.java:56-65`（tag `rocketmq-all-4.9.2`）——
        // `NaN` 双臂比较恒假故直接返回；`-Infinity` 落 `less than` 臂。
        let nan = ConstantExpression::create_float("NaN").unwrap();
        assert!(matches!(nan.get_value(), ConstValue::Num(v) if v.is_nan()));
        assert_eq!(
            ConstantExpression::create_float("-Infinity").unwrap_err().error_message(),
            "-Infinity is less than 4.9E-324"
        );
        assert_eq!(
            ConstantExpression::create_float("Infinity").unwrap_err().error_message(),
            "Infinity is greater than 1.7976931348623157E308"
        );
    }

    #[test]
    fn d6_empty_in_short_circuits_to_boolean() {
        // Java: `UnaryExpression.java:80-81,101-105`（tag `rocketmq-all-4.9.2`）——
        // 空列表 `inList == null`：`IN` → FALSE，`NOT IN` → TRUE。
        let c = ctx(&[("a", "3")]);
        let a = PropertyExpression::new("a");
        let empty: Vec<ConstantExpression> = vec![];
        let in_node = ComparisonNode::create_in_filter(&a, &empty, false);
        assert_eq!(in_node.sql(), "FALSE");
        assert!(!in_node.matches(&c).unwrap());
        let not_in_node = ComparisonNode::create_in_filter(&a, &empty, true);
        assert_eq!(not_in_node.sql(), "TRUE");
        assert!(not_in_node.matches(&c).unwrap());
        // 同一短路经 `create_in_expression`。
        let direct = UnaryNode::create_in_expression(&a, &empty, false);
        assert_eq!(direct.sql(), "FALSE");
        assert!(!direct.matches(&c).unwrap());
    }

    #[test]
    fn d6_leaf_evaluate_direct() {
        // Java: 叶节点直接求值（不经引擎）。
        let empty = crate::filter::evaluation_context::EmptyEvaluationContext;
        assert_eq!(
            PropertyExpression::new("a").evaluate(&empty).unwrap(),
            ExprValue::Null
        );
        assert_eq!(
            ConstantExpression::boolean(true).evaluate(&empty).unwrap(),
            ExprValue::Bool(true)
        );
        assert!(matches!(
            NowExpression.evaluate(&empty).unwrap(),
            ExprValue::Num(_)
        ));
        // `matches` 非 TRUE 一律 false（Java `Boolean.TRUE.equals`）。
        assert!(!BooleanConstantExpression::NULL.matches(&empty).unwrap());
        assert!(BooleanConstantExpression::TRUE.matches(&empty).unwrap());
    }
}
