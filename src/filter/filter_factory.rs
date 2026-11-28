//! Java: `filter/FilterFactory.java` 全文（tag `rocketmq-all-4.9.2`，17-64 行）。
//!
//! OUR DEVIATIONS：`FILTER_SPI_HOLDER`（Java `HashMap`，32 行）→
//! `Mutex<BTreeMap>`（D2/D4 Map 选型冻结）；`static` 块预注册 `SqlFilter`
//!（33 行）→ `OnceLock` 惰性初始化；`register` 重复抛 `IllegalArgumentException`
//!（43-45 行）→ `Err(String)`（消息逐字）；`Channel` 无关（本模块无 netty）——已注。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use super::filter_spi::FilterSpi;
use super::sql_filter::SqlFilter;

/// 全局注册表（Java `FILTER_SPI_HOLDER`，`FilterFactory.java:32`）。
static HOLDER: OnceLock<Mutex<BTreeMap<String, Arc<dyn FilterSpi>>>> = OnceLock::new();

fn holder() -> &'static Mutex<BTreeMap<String, Arc<dyn FilterSpi>>> {
    HOLDER.get_or_init(|| {
        // Java: `static { INSTANCE.register(new SqlFilter()); }`（33 行）。
        let mut m: BTreeMap<String, Arc<dyn FilterSpi>> = BTreeMap::new();
        m.insert(
            crate::common::filter::EXPRESSION_TYPE_SQL92.to_string(),
            Arc::new(SqlFilter),
        );
        Mutex::new(m)
    })
}

fn lock() -> std::sync::MutexGuard<'static, BTreeMap<String, Arc<dyn FilterSpi>>> {
    // D1-D6 冻结：poison 取 inner，永不 abort。
    holder().lock().unwrap_or_else(|e| e.into_inner())
}

/// Java: `FilterFactory`（`FilterFactory.java:26-64`；单例 `INSTANCE` 28 行 →
/// 单元结构体关联函数，状态全在静态 holder）。
#[derive(Debug, Clone, Copy, Default)]
pub struct FilterFactory;

impl FilterFactory {
    /// Java: `register(FilterSpi)`（40-48 行）。
    pub fn register(filter: Arc<dyn FilterSpi>) -> Result<(), String> {
        let t = filter.of_type().to_string();
        let mut h = lock();
        // Java:43-45 重复 → IllegalArgumentException（消息逐字转 Err）。
        if h.contains_key(&t) {
            return Err(format!("Filter spi type({t}) already exist!"));
        }
        h.insert(t, filter);
        Ok(())
    }

    /// Java: `unRegister(String)`（53-55 行）。
    pub fn unregister(type_: &str) -> Option<Arc<dyn FilterSpi>> {
        lock().remove(type_)
    }

    /// Java: `get(String)`（60-62 行；缺失 → `None`，对 Java `null`）。
    pub fn get(type_: &str) -> Option<Arc<dyn FilterSpi>> {
        lock().get(type_).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::evaluation_context::{EmptyEvaluationContext, EvaluationContext};
    use crate::filter::expression::{BooleanExpression, ExprValue, Expression};
    use crate::filter::mq_filter_exception::MQFilterException;

    #[derive(Debug)]
    struct NothingExpression;

    impl Expression for NothingExpression {
        fn sql(&self) -> String {
            "TRUE".to_string()
        }

        fn evaluate(
            &self,
            _ctx: &dyn EvaluationContext,
        ) -> Result<ExprValue, MQFilterException> {
            Ok(ExprValue::Bool(true))
        }
    }

    impl BooleanExpression for NothingExpression {}

    struct NothingFilter;

    impl FilterSpi for NothingFilter {
        fn compile(
            &self,
            _expr: &str,
        ) -> Result<Box<dyn BooleanExpression>, MQFilterException> {
            Ok(Box::new(NothingExpression))
        }

        fn of_type(&self) -> &'static str {
            "Nothing"
        }
    }

    #[test]
    fn d6_factory_register_get_unregister() {
        // Java: `FilterSpiTest.testRegister` —— 注册→编译求值→TRUE。
        FilterFactory::unregister("Nothing");
        FilterFactory::register(Arc::new(NothingFilter)).unwrap();
        // 重复注册 → Err（Java `IllegalArgumentException` 消息）。
        let dup = FilterFactory::register(Arc::new(NothingFilter)).unwrap_err();
        assert_eq!(dup, "Filter spi type(Nothing) already exist!");
        let expr = FilterFactory::get("Nothing").unwrap().compile("abc").unwrap();
        assert!(expr.matches(&EmptyEvaluationContext).unwrap());
        assert!(FilterFactory::unregister("Nothing").is_some());
        assert!(FilterFactory::get("Nothing").is_none());
        // SQL92 预注册恒在（Java static 块 33 行）。
        assert!(FilterFactory::get("SQL92").is_some());
    }

    #[test]
    fn d6_factory_sql92_end_to_end() {
        // Java: `FilterSpiTest.testGet` —— `a is not null and a > 0` 空上下文 → FALSE。
        let expr = FilterFactory::get("SQL92")
            .unwrap()
            .compile("a is not null and a > 0")
            .unwrap();
        assert!(!expr.matches(&EmptyEvaluationContext).unwrap());
    }
}
