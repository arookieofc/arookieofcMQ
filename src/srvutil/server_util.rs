//! Java: `srvutil/.../ServerUtil.java` 全文（tag `rocketmq-all-4.9.2`，27-85 行）。
//!
//! OUR DEVIATIONS：commons-cli（`Options/CommandLine/HelpFormatter/...`）无
//! std 对应 → 本文件最小 CLI 形态（`CliOptions/CliOption/ParsedLine`，
//! `ServerUtil.java:29-41/43-60/62-66/68-83` 四方法逐一对齐）；`parse_cmd_line`
//! 的 `System.exit(0/1)`（52/56 行）不移植 → 返回 [`ParseOutcome`] 由调用方
//! 定夺（库内 `exit` 不可测——见包注记）；`Properties` → `BTreeMap`
//!（D2/D4 Map 选型冻结）。

use std::collections::BTreeMap;

/// Java: `org.apache.commons.cli.Option` 最小投影（`ServerUtil.java:30-37`）。
#[derive(Debug, Clone)]
pub struct CliOption {
    short: String,
    long: String,
    has_arg: bool,
    description: String,
    required: bool,
}

impl CliOption {
    /// 新选项（Java `new Option(short, long, hasArg, description)` + `setRequired`）。
    pub fn new(
        short: impl Into<String>,
        long: impl Into<String>,
        has_arg: bool,
        description: impl Into<String>,
    ) -> Self {
        Self {
            short: short.into(),
            long: long.into(),
            has_arg,
            description: description.into(),
            required: false,
        }
    }

    /// Java: `opt.setRequired(false)`（31/38 行——两处皆 `false`，此处保留设值口）。
    pub fn set_required(&mut self, required: bool) {
        self.required = required;
    }

    /// 短选项名（`h`/`n`）。
    pub fn short(&self) -> &str {
        &self.short
    }

    /// 长选项名（`help`/`namesrvAddr`）。
    pub fn long(&self) -> &str {
        &self.long
    }

    /// 是否带参数。
    pub fn has_arg(&self) -> bool {
        self.has_arg
    }

    /// 描述文本。
    pub fn description(&self) -> &str {
        &self.description
    }

    /// 是否必填。
    pub fn required(&self) -> bool {
        self.required
    }
}

/// Java: `org.apache.commons.cli.Options` 最小投影。
#[derive(Debug, Clone, Default)]
pub struct CliOptions {
    options: Vec<CliOption>,
}

impl CliOptions {
    /// 空选项集。
    pub fn new() -> Self {
        Self::default()
    }

    /// Java: `options.addOption(opt)`。
    pub fn add_option(&mut self, opt: CliOption) {
        self.options.push(opt);
    }

    /// 全部选项（定义序）。
    pub fn options(&self) -> &[CliOption] {
        &self.options
    }

    fn by_long(&self, long: &str) -> Option<&CliOption> {
        self.options.iter().find(|o| o.long == long)
    }

    fn by_short(&self, short: char) -> Option<&CliOption> {
        self.options
            .iter()
            .find(|o| o.short.chars().next() == Some(short))
    }
}

/// Java: `org.apache.commons.cli.CommandLine` 最小投影（出现集 + 长名→值）。
#[derive(Debug, Clone, Default)]
pub struct ParsedLine {
    /// 长名 → 值（无参选项值为 `None`）。
    values: BTreeMap<String, Option<String>>,
    /// 裸位置参数（Java `CommandLine.getArgs()`：commons-cli `Parser` 对非
    /// 选项 token **容忍收集**，不报错——只有未识别的 `-x`/`--x` 抛
    /// `UnrecognizedOptionException`）。
    bare: Vec<String>,
}

impl ParsedLine {
    /// Java: `commandLine.hasOption('h')` / `hasOption(String)`（48 行）。
    /// 单字符名按短选项映射到长名判定。
    pub fn has_option(&self, defs: &CliOptions, short_or_long: &str) -> bool {
        if self.values.contains_key(short_or_long) {
            return true;
        }
        if short_or_long.chars().count() == 1 {
            let c = short_or_long.chars().next().unwrap();
            if let Some(def) = defs.by_short(c) {
                return self.values.contains_key(&def.long);
            }
        }
        false
    }

    /// Java: `commandLine.getOptionValue(name)`（74 行；缺失/无参 → `None`）。
    pub fn get_option_value(&self, long: &str) -> Option<&str> {
        self.values.get(long).and_then(|v| v.as_deref())
    }

    /// Java: `commandLine.getArgs()`（裸位置参数，解析容忍收集）。
    pub fn bare_args(&self) -> &[String] {
        &self.bare
    }

    /// Java: `commandLine.getOptions()`（70 行；此处返回长名→值的定义序快照）。
    pub fn options_present(&self, defs: &CliOptions) -> Vec<(String, Option<String>)> {
        defs.options
            .iter()
            .filter_map(|o| self.values.get(&o.long).map(|v| (o.long.clone(), v.clone())))
            .collect()
    }
}

/// Java: `ServerUtil`（`ServerUtil.java:27-85`；`final class` 工具类 →
/// 单元结构体关联函数）。
#[derive(Debug, Clone, Copy, Default)]
pub struct ServerUtil;

impl ServerUtil {
    /// Java: `buildCommandlineOptions`（29-41 行）：`h/help`（无参）+
    /// `n/namesrvAddr`（带参），`required=false`，返回同一 `options`。
    pub fn build_commandline_options(options: &mut CliOptions) -> &mut CliOptions {
        let mut h = CliOption::new("h", "help", false, "Print help");
        h.set_required(false);
        options.add_option(h);
        let mut n = CliOption::new(
            "n",
            "namesrvAddr",
            true,
            "Name server address list, eg: 192.168.0.1:9876;192.168.0.2:9876",
        );
        n.set_required(false);
        options.add_option(n);
        options
    }

    /// Java: `parseCmdLine`（43-60 行；`System.exit` 改 `ParseOutcome`——见文件注记）。
    pub fn parse_cmd_line(
        app_name: &str,
        args: &[String],
        options: &CliOptions,
    ) -> ParseOutcome {
        match parse_args(args, options) {
            Err(e) => ParseOutcome::Err {
                help: Self::print_command_line_help(app_name, options),
                message: e,
            },
            Ok(line) => {
                // Java:47-51：`-h` → 打印帮助 + `exit(0)`。
                if line.values.contains_key("help") {
                    return ParseOutcome::HelpRequested {
                        help: Self::print_command_line_help(app_name, options),
                    };
                }
                ParseOutcome::Ok(line)
            }
        }
    }

    /// Java: `printCommandLineHelp`（62-66 行）→ `HelpFormatter`（commons-cli
    /// **1.2**，`pom.xml` 定版）：`hf.setWidth(110)` + `printHelp(appName,
    /// options, true)`（`usage` 为 null 走 **autoUsage** 分支）：
    /// - 首行 `usage: <app> [-h] [-n <arg>]`——autoUsage 经 `appendOption`
    ///  （短优名在即**只**打短名；非必填包 `[]`；带参选项补
    ///   ` <DEFAULT_ARG_NAME>`，常量即 `"arg"`）逐项空格分隔；
    /// - 选项清单（`renderOptions`，DEFAULT_WIDTH=110 / LEFT_PAD=1 /
    ///   DESC_PAD=3）→ 此处打印 `-<short>,--<long> <arg>`（commons-cli
    ///   长行版渲染的收敛形，`<arg>` 字面占位与 Java 同源）。
    /// 返回文本由调用方打印。
    pub fn print_command_line_help(app_name: &str, options: &CliOptions) -> String {
        // autoUsage 行（commons-cli 1.2 `printUsage(pw,width,syntax,options)`；
        // `defaultSyntaxPrefix = "usage: "`，与 app 名间一个空格）。
        let mut usage = format!("usage: {app_name}");
        for (i, o) in options.options.iter().enumerate() {
            if i > 0 {
                usage.push(' ');
            } else {
                usage.push(' '); // `defaultSyntaxPrefix` 尾空格 + 首项间同一空格。
            }
            let opt = if !o.short.is_empty() {
                format!("-{}", o.short)
            } else {
                format!("--{}", o.long)
            };
            let arg: String = if o.has_arg { " <arg>".to_string() } else { String::new() };
            usage.push_str(&format!("[{opt}{arg}]"));
        }
        usage.push('\n');
        // 选项清单（`renderOptions` 收敛形；110 宽内不换行）。
        let mut s = usage;
        for o in &options.options {
            let arg: String = if o.has_arg { " <arg>".to_string() } else { String::new() };
            s += &format!(
                " -{},--{}{}   {}\n",
                o.short, o.long, arg, o.description
            );
        }
        s
    }

    /// Java: `commandLine2Properties`（68-83 行）：仅收录**值非空**选项
    ///（`value != null`，72-78 行；无参选项无值 → 跳过），键为 `longOpt`。
    pub fn command_line_to_properties(
        line: &ParsedLine,
        options: &CliOptions,
    ) -> BTreeMap<String, String> {
        let mut props = BTreeMap::new();
        for (name, value) in line.options_present(options) {
            if let Some(v) = value {
                props.insert(name, v);
            }
        }
        props
    }
}

/// `parse_cmd_line` 结果（Java `System.exit` 分支的调用方投影——见文件注记）。
#[derive(Debug, Clone)]
pub enum ParseOutcome {
    /// `-h/--help` 出现（Java 48-51 行的打印 + `exit(0)` 由调用方执行）。
    HelpRequested { help: String },
    /// 解析成功。
    Ok(ParsedLine),
    /// 解析失败（Java 53-57 行的打印 + `exit(1)` 由调用方执行）。
    Err { help: String, message: String },
}

fn parse_args(args: &[String], options: &CliOptions) -> Result<ParsedLine, String> {
    let mut line = ParsedLine::default();
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if let Some(long) = a.strip_prefix("--") {
            // `--long=value` / `--long value` / `--long`。
            let (name, inline) = match long.split_once('=') {
                Some((n, v)) => (n, Some(v.to_string())),
                None => (long, None),
            };
            let def = options
                .by_long(name)
                .ok_or_else(|| format!("Unrecognized option: --{name}"))?;
            if def.has_arg {
                let v = match inline {
                    Some(v) => v,
                    None => {
                        i += 1;
                        args.get(i)
                            .ok_or_else(|| format!("Missing argument for option: --{name}"))?
                            .clone()
                    }
                };
                line.values.insert(def.long.clone(), Some(v));
            } else {
                if inline.is_some() {
                    return Err(format!("Option does not take an argument: --{name}"));
                }
                line.values.insert(def.long.clone(), None);
            }
            i += 1;
            continue;
        }
        if a.starts_with('-') && a.len() > 1 {
            // `-x value` / `-xv`（合并短选项）`-x`。
            let mut chars = a[1..].chars();
            let short = chars.next().unwrap();
            let rest: String = chars.collect();
            let def = options
                .by_short(short)
                .ok_or_else(|| format!("Unrecognized option: -{short}"))?;
            if def.has_arg {
                let v = if !rest.is_empty() {
                    rest
                } else {
                    i += 1;
                    args.get(i)
                        .ok_or_else(|| format!("Missing argument for option: -{short}"))?
                        .clone()
                };
                line.values.insert(def.long.clone(), Some(v));
            } else {
                if !rest.is_empty() {
                    // Java commons-cli：无参选项后余字符按合并短选项续解析
                    //（`-ab` = `-a -b`）；未识别 → `UnrecognizedOptionException`。
                    let mut j = 0usize;
                    let rest_chars: Vec<char> = rest.chars().collect();
                    while j < rest_chars.len() {
                        let c = rest_chars[j];
                        let sdef = options
                            .by_short(c)
                            .ok_or_else(|| format!("Unrecognized option: -{c}"))?;
                        if sdef.has_arg {
                            // 带参选项吃余下字符（含跨 token）。
                            let tail: String = rest_chars[j + 1..].iter().collect();
                            let v = if !tail.is_empty() {
                                tail
                            } else {
                                i += 1;
                                args.get(i)
                                    .ok_or_else(|| {
                                        format!("Missing argument for option: -{c}")
                                    })?
                                    .clone()
                            };
                            line.values.insert(sdef.long.clone(), Some(v));
                            break;
                        }
                        line.values.insert(sdef.long.clone(), None);
                        j += 1;
                    }
                } else {
                    line.values.insert(def.long.clone(), None);
                }
            }
            i += 1;
            continue;
        }
        // Java commons-cli `Parser`：非选项 token 容忍收集（`CommandLine.getArgs()`），
        // 不报错——与此前"Unrecognized argument"分叉，修回同形。
        line.bare.push(a.clone());
        i += 1;
    }
    Ok(line)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts() -> CliOptions {
        let mut o = CliOptions::new();
        ServerUtil::build_commandline_options(&mut o);
        o
    }

    #[test]
    fn d6_build_options_has_h_and_n() {
        // Java: `ServerUtil.java:29-41`。
        let o = opts();
        assert_eq!(o.options().len(), 2);
        assert_eq!(o.options()[0].long(), "help");
        assert!(!o.options()[0].has_arg());
        assert_eq!(o.options()[1].long(), "namesrvAddr");
        assert!(o.options()[1].has_arg());
    }

    #[test]
    fn d6_parse_namesrv_addr_forms() {
        // `-n value` / `--namesrvAddr=value` / `--namesrvAddr value`。
        let o = opts();
        for args in [
            vec!["-n".to_string(), "10.0.0.1:9876".to_string()],
            vec!["--namesrvAddr=10.0.0.1:9876".to_string()],
            vec!["--namesrvAddr".to_string(), "10.0.0.1:9876".to_string()],
        ] {
            match ServerUtil::parse_cmd_line("app", &args, &o) {
                ParseOutcome::Ok(line) => {
                    assert_eq!(
                        line.get_option_value("namesrvAddr"),
                        Some("10.0.0.1:9876")
                    );
                    let props = ServerUtil::command_line_to_properties(&line, &o);
                    assert_eq!(
                        props.get("namesrvAddr").map(String::as_str),
                        Some("10.0.0.1:9876")
                    );
                }
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn d6_parse_help_and_error_paths() {
        // Java 47-57：`-h` → HelpRequested；未知选项 → Err（附帮助文本）。
        let o = opts();
        match ServerUtil::parse_cmd_line("app", &["-h".to_string()], &o) {
            ParseOutcome::HelpRequested { help } => assert!(help.contains("usage: app")),
            other => panic!("unexpected {other:?}"),
        }
        match ServerUtil::parse_cmd_line("app", &["--bogus".to_string()], &o) {
            ParseOutcome::Err { help, message } => {
                assert!(help.contains("namesrvAddr"));
                assert!(message.contains("--bogus"));
            }
            other => panic!("unexpected {other:?}"),
        }
        // 缺参数 → Err。
        assert!(matches!(
            ServerUtil::parse_cmd_line("app", &["-n".to_string()], &o),
            ParseOutcome::Err { .. }
        ));
    }

    #[test]
    fn d6_valueless_option_skipped_in_properties() {
        // Java 72-78：无参选项（`help`）值为空 → 不进 properties。
        let o = opts();
        match ServerUtil::parse_cmd_line("app", &[], &o) {
            ParseOutcome::Ok(line) => {
                assert!(ServerUtil::command_line_to_properties(&line, &o).is_empty())
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn d6_bare_positional_tokens_tolerated_and_collected() {
        // Java commons-cli `Parser.parse`：非选项 token 容忍收集（`getArgs()`），
        // 不抛 `ParseException`——此前误报 `Unrecognized argument`，修回同形。
        let o = opts();
        let args = vec![
            "-n".to_string(),
            "10.0.0.1:9876".to_string(),
            "positional-a".to_string(),
            "positional-b".to_string(),
        ];
        match ServerUtil::parse_cmd_line("app", &args, &o) {
            ParseOutcome::Ok(line) => {
                assert_eq!(line.get_option_value("namesrvAddr"), Some("10.0.0.1:9876"));
                assert_eq!(line.bare_args(), ["positional-a", "positional-b"]);
            }
            other => panic!("unexpected {other:?}"),
        }
        // 纯位置参数也成功（Java 同样只解析出空 CommandLine）。
        let only_bare = vec!["x".to_string()];
        assert!(matches!(
            ServerUtil::parse_cmd_line("app", &only_bare, &o),
            ParseOutcome::Ok(_)
        ));
    }

    #[test]
    fn d6_merged_short_flags_like_posix_parser() {
        // Java commons-cli：无参选项后余字符按合并短选项续解析（`-hh` = `-h -h`）；
        // 未识别 → 错（`UnrecognizedOptionException` 同形）。
        let o = opts();
        match ServerUtil::parse_cmd_line("app", &["-hh".to_string()], &o) {
            ParseOutcome::HelpRequested { .. } => {}
            other => panic!("unexpected {other:?}"),
        }
        match ServerUtil::parse_cmd_line("app", &["-hz".to_string()], &o) {
            ParseOutcome::Err { message, .. } => assert!(message.contains("-z")),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn d6_help_text_matches_commons_cli_12_shape() {
        // commons-cli 1.2 autoUsage（短名 only + [] 包裹 + `<arg>` 字面占位）。
        let o = opts();
        let help = ServerUtil::print_command_line_help("app", &o);
        // usage 行：`-h` 无参、`-n <arg>` 带参，均非必填 → `[]`。
        assert!(
            help.starts_with("usage: app [-h] [-n <arg>]\n"),
            "usage line mismatch: {help:?}"
        );
        // 清单行含短长双名与 `<arg>` 占位、描述原文。
        assert!(help.contains("-h,--help   Print help"));
        assert!(help.contains("-n,--namesrvAddr <arg>   Name server address list"));
    }
}
