//! Java: `openmessaging/.../utils/BeanUtils.java` 全文（tag `rocketmq-all-4.9.2`，
//! `BeanUtils.java:30-184`）。
//!
//! 覆盖：`populate(Properties, Class)/populate(KeyValue, Class)` 双工厂形、
//! `populate(Properties, T)/populate(KeyValue, T)` 双填充形、
//! `getMethodClass/setProperties` 反射双件。
//!
//! OUR DEVIATIONS：反射缺席 → [`BeanSetter`] 显式字段映射（类型分发
//! `setProperties` 的 `boolean/int/double/float/long/String` 六形 → 由各实现
//! 在 `&str` 值上自行解析，行为等价）；`primitiveWrapperMap/wrapperMap`
//! 静态表 → 无需（类型静态）；`getMethodClass`（`getMethods` 忽略大小写扫描）→
//! 无需（归一化名直接匹配）；`Properties`（`Map<Object,Object>`）双重载 →
//! 无 in-tree 等价面，仅保留 `KeyValue` 形（已注）；`set` 抛错（`NoSuchMethod` /
//! `IllegalAccess` / `InvocationTarget`）吞掉逐字（`catch ... ignored`，
//! `BeanUtils.java:151-153/175-177`）→ 未知键返回 `false` 即忽略；
//! `capitalize` 取首字符大写（ASCII 与 `StringUtils.capitalize` 一致；
//! 非 ASCII 标题大小写差异忽略，已注）；`split("[\\._]")`（`KeyValue` 形，
//! `:167`，末尾空段丢弃）逐字；构造失败 `log.warn`（`:92-93/102-103`）→
//! `populate_new` 要求 `T: Default`（无反射构造，失败面不存在，已注）。
//!
//! 键归一示例（`BeanUtils.java:167-172`）：`"access.points"` →
#![forbid(unsafe_code)]
//! `["access","points"]` → `["Access","Points"]` → `"AccessPoints"`，与
//! `ClientConfig` 的 `setAccessPoints` 经同一归一化到达同一 setter。

use super::api::KeyValue;

/// 属性写入器（`populate` 的显式反射替代面；归一化名 → setter）。
///
/// 返回 `true` 表示已处理；`false` = 未知键（对齐 `catch (NoSuchMethodException)`
/// 吞掉，`BeanUtils.java:151-153/175-177`）。
pub trait BeanSetter {
    /// 按归一化名写入字符串值。
    fn set_bean_property(&mut self, normalized: &str, value: &str) -> bool;
}

/// Java: `key.split("[\\._]")` + 逐段小写 + `StringUtils.capitalize` + 拼接
/// （`BeanUtils.java:167-172`；末尾空段丢弃与 `String.split` 一致）。
pub fn normalize_key(key: &str) -> String {
    let mut parts: Vec<&str> = key.split(['.', '_']).collect();
    while parts.len() > 1 {
        if parts.last().is_some_and(|s| s.is_empty()) {
            parts.pop();
        } else {
            break;
        }
    }
    let mut out = String::new();
    for part in parts {
        let mut chars = part.chars();
        match chars.next() {
            Some(first) => {
                for c in first.to_uppercase() {
                    out.push(c);
                }
                out.push_str(&chars.as_str().to_lowercase());
            }
            None => {}
        }
    }
    out
}

/// Java: `populate(KeyValue, T)`（`BeanUtils.java:161-183`）：遍历 `keySet`，
/// 归一化后逐键写入；未知键忽略；外层 `RuntimeException` 吞掉逐字（此处无抛错面）。
pub fn populate<T: BeanSetter>(properties: &KeyValue, bean: &mut T) {
    for key in properties.key_set() {
        if let Some(value) = properties.get_string(&key) {
            let normalized = normalize_key(&key);
            let _ = bean.set_bean_property(&normalized, &value);
        }
    }
}

/// Java: `populate(KeyValue, Class)`（`BeanUtils.java:97-106`）：`newInstance`
/// + 填充；此处 `T: Default` 承担无参构造（失败面不存在——见文件注记）。
pub fn populate_new<T: BeanSetter + Default>(properties: &KeyValue) -> T {
    let mut bean = T::default();
    populate(properties, &mut bean);
    bean
}

#[cfg(test)]
mod tests {
    use super::super::config::ClientConfig;
    use super::*;

    /// Java: `BeanUtilsTest.CustomizedConfig`（`BeanUtilsTest.java:30-66`）——
    /// `extends ClientConfig` + `string/double/long` 三测试字段。
    /// Rust 无继承 → 组合 `ClientConfig` 并委托 `Rmq*` 键。
    #[derive(Default)]
    struct CustomizedConfig {
        base: ClientConfig,
        string_test: String,
        double_test: f64,
        long_test: i64,
    }

    impl CustomizedConfig {
        fn new() -> Self {
            Self {
                string_test: "foobar".to_string(),
                double_test: 123.0,
                long_test: 123,
                ..Self::default_base()
            }
        }

        fn default_base() -> Self {
            Self {
                base: ClientConfig::new(),
                string_test: String::new(),
                double_test: 0.0,
                long_test: 0,
            }
        }

        fn string_test(&self) -> &str {
            &self.string_test
        }

        fn double_test(&self) -> f64 {
            self.double_test
        }

        fn long_test(&self) -> i64 {
            self.long_test
        }
    }

    impl BeanSetter for CustomizedConfig {
        fn set_bean_property(&mut self, normalized: &str, value: &str) -> bool {
            match normalized {
                // `CustomizedConfig.STRING_TEST = "string.test"` 等三键（`:31-38`）。
                "StringTest" => {
                    self.string_test = value.to_string();
                    true
                }
                "DoubleTest" => match value.parse::<f64>() {
                    Ok(v) => {
                        self.double_test = v;
                        true
                    }
                    Err(_) => false,
                },
                "LongTest" => match value.parse::<i64>() {
                    Ok(v) => {
                        self.long_test = v;
                        true
                    }
                    Err(_) => false,
                },
                // 其余（含 `Rmq*`）委托基配置。
                _ => self.base.set_bean_property(normalized, value),
            }
        }
    }

    fn test_properties() -> KeyValue {
        // `BeanUtilsTest.init`（`BeanUtilsTest.java:68-77`）。
        let mut properties = KeyValue::new();
        properties.put(super::super::domain::NonStandardKeys::MAX_REDELIVERY_TIMES, 120);
        properties.put("string.test", "kaka");
        properties.put(super::super::domain::NonStandardKeys::CONSUMER_GROUP, "Default_Consumer_Group");
        properties.put(
            super::super::domain::NonStandardKeys::MESSAGE_CONSUME_TIMEOUT,
            101,
        );
        properties.put("long.test", 1_234_567_890i64);
        properties.put("double.test", 10.234f64);
        properties
    }

    #[test]
    fn d6_bean_utils_normalize_key() {
        // `BeanUtils.java:167-172` 归一逐字。
        assert_eq!(normalize_key("access.points"), "AccessPoints");
        assert_eq!(normalize_key("rmq.consumer.group"), "RmqConsumerGroup");
        assert_eq!(normalize_key("string.test"), "StringTest");
        assert_eq!(normalize_key("driver.impl"), "DriverImpl");
        assert_eq!(normalize_key("operation.timeout"), "OperationTimeout");
    }

    #[test]
    fn d6_bean_utils_populate_new() {
        // `BeanUtilsTest.testPopulate`（`:79-90`）。
        let config: CustomizedConfig = populate_new(&test_properties());
        assert_eq!(config.base.rmq_max_redelivery_times(), 120);
        assert_eq!(config.string_test(), "kaka");
        assert_eq!(
            config.base.rmq_consumer_group(),
            Some("Default_Consumer_Group")
        );
        assert_eq!(config.base.rmq_message_consume_timeout(), 101);
        assert_eq!(config.long_test(), 1_234_567_890i64);
        assert!((config.double_test() - 10.234).abs() < 0.000_001);
    }

    #[test]
    fn d6_bean_utils_populate_exist_obj() {
        // `BeanUtilsTest.testPopulate_ExistObj`（`:92-108`）。
        let mut config = CustomizedConfig::new();
        config.base.set_consumer_id("NewConsumerId");
        assert_eq!(config.base.consumer_id(), Some("NewConsumerId"));

        populate(&test_properties(), &mut config);

        assert_eq!(config.base.rmq_max_redelivery_times(), 120);
        assert_eq!(config.string_test(), "kaka");
        assert_eq!(
            config.base.rmq_consumer_group(),
            Some("Default_Consumer_Group")
        );
        assert_eq!(config.base.rmq_message_consume_timeout(), 101);
        assert_eq!(config.long_test(), 1_234_567_890i64);
        assert!((config.double_test() - 10.234).abs() < 0.000_001);
    }
}
