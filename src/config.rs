//! 全局常量、CLI 与环境变量解析及启动配置校验。

use std::env;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

pub(crate) const VERSION: &str = env!("CARGO_PKG_VERSION");
pub(crate) const PROTOCOL_VERSIONS: [&str; 3] = ["2024-11-05", "2025-03-26", "2025-06-18"];
pub(crate) const LATEST_PROTOCOL: &str = "2025-06-18";

pub(crate) const MAX_LINE_BYTES: usize = 16 * 1024 * 1024; // stdio 单条消息上限
pub(crate) const MAX_HTTP_HEAD: usize = 64 * 1024; // HTTP 请求头上限
pub(crate) const HEAD_TIMEOUT: Duration = Duration::from_secs(15); // 从首字节开始计时
pub(crate) const IO_TIMEOUT: Duration = Duration::from_secs(120); // 空闲连接及请求体读超时
pub(crate) const MAX_HTTP_BODY: usize = 16 * 1024 * 1024; // /mcp 请求 body 上限(file_write 的 base64 内容走这里)
pub(crate) const DEFAULT_TIMEOUT_MS: u64 = 30_000; // 命令默认超时
pub(crate) const MAX_TIMEOUT_MS: u64 = 6 * 3600 * 1000; // 命令超时上限(6h)
pub(crate) const DEFAULT_MAX_OUTPUT: usize = 1024 * 1024; // 单流默认捕获上限
pub(crate) const MAX_MAX_OUTPUT: usize = 64 * 1024 * 1024;
pub(crate) const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(300); // 主进程退出后等待输出管道关闭的宽限
pub(crate) const SESSION_BUF_CAP: usize = 16 * 1024 * 1024; // 会话输出缓冲上限
pub(crate) const SESSION_WRITE_TIMEOUT: Duration = Duration::from_secs(10); // 会话写入超时
pub(crate) const SESSION_IDLE: Duration = Duration::from_secs(30 * 60); // shell 会话空闲回收
pub(crate) const MAX_SHELL_SESSIONS: usize = 64;
pub(crate) const MCP_SESSION_IDLE: Duration = Duration::from_secs(24 * 3600); // MCP 会话(Mcp-Session-Id)空闲回收
pub(crate) const MAX_MCP_SESSIONS: usize = 1024;
pub(crate) const JANITOR_INTERVAL: Duration = Duration::from_secs(30);
pub(crate) const MAX_CONCURRENT_CALLS: usize = 128; // 同时进行的工具调用上限
pub(crate) const MAX_HTTP_CONNS: usize = 512; // 同时打开的 HTTP 连接上限
pub(crate) const DEFAULT_BUFFER_BUDGET: usize = 512 * 1024 * 1024; // 大请求及命令捕获缓冲共享额度
pub(crate) const SMALL_REQUEST: usize = 64 * 1024; // 小型控制消息不受捕获缓冲占用影响
pub(crate) const SSE_HEARTBEAT: Duration = Duration::from_secs(10); // SSE 保活间隔
pub(crate) const SSE_QUEUE: usize = 16; // 每条流最多缓存的消息数
pub(crate) const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);
pub(crate) const DEFAULT_READ_LEN: usize = 256 * 1024; // file_read 默认单次读取
pub(crate) const MAX_READ_LEN: usize = 8 * 1024 * 1024;
pub(crate) const DEFAULT_MAX_UPLOAD: u64 = 2 * 1024 * 1024 * 1024; // PUT /files 默认上限
pub(crate) const DEFAULT_LINK_TTL: u64 = 600; // file_link 默认有效期(秒)
pub(crate) const MAX_LINK_TTL: u64 = 24 * 3600;
pub(crate) const MAX_POLICY_PENDING: usize = 64 * 1024; // 启用命令策略时,shell_write 单行未闭合前缀上限

pub(crate) const STDIO_SCOPE: &str = "stdio"; // stdio 模式下唯一的客户端作用域
pub(crate) const ANON_SCOPE: &str = "-"; // HTTP 下未携带 Mcp-Session-Id 的客户端共用的作用域

pub(crate) enum Mode {
    Stdio,
    Http(String),
}

pub(crate) struct Config {
    pub(crate) mode: Mode,
    pub(crate) token: Option<String>,
    pub(crate) allow: Vec<String>,
    pub(crate) deny: Vec<String>,
    pub(crate) timeout_ms: u64,
    pub(crate) cwd: Option<String>,
    pub(crate) max_output: usize,
    pub(crate) allow_origins: Vec<String>,
    pub(crate) file_roots: Vec<PathBuf>, // 已规范化;为空表示不限制目录
    pub(crate) max_upload: u64,
    pub(crate) max_calls: usize,
    pub(crate) max_conns: usize,
    pub(crate) max_sessions: usize,
    pub(crate) session_buffer: usize,
    pub(crate) buffer_budget: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            mode: Mode::Stdio,
            token: None,
            allow: Vec::new(),
            deny: Vec::new(),
            timeout_ms: DEFAULT_TIMEOUT_MS,
            cwd: None,
            max_output: DEFAULT_MAX_OUTPUT,
            allow_origins: Vec::new(),
            file_roots: Vec::new(),
            max_upload: DEFAULT_MAX_UPLOAD,
            max_calls: MAX_CONCURRENT_CALLS,
            max_conns: MAX_HTTP_CONNS,
            max_sessions: MAX_SHELL_SESSIONS,
            session_buffer: SESSION_BUF_CAP,
            buffer_budget: DEFAULT_BUFFER_BUDGET,
        }
    }
}

fn split_list(s: &str) -> Vec<String> {
    s.split(',')
        .map(str::trim)
        .filter(|x| !x.is_empty())
        .map(str::to_string)
        .collect()
}

/// 解析 "1024" / "64K" / "1M" / "2G" 形式的字节数(u64)
pub(crate) fn parse_size_u64(s: &str) -> Option<u64> {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('k') | Some('K') => (&s[..s.len() - 1], 1u64 << 10),
        Some('m') | Some('M') => (&s[..s.len() - 1], 1u64 << 20),
        Some('g') | Some('G') => (&s[..s.len() - 1], 1u64 << 30),
        _ => (s, 1u64),
    };
    num.parse::<u64>().ok()?.checked_mul(mult)
}

/// 解析 "1024" / "64K" / "1M" / "2G" 形式的字节数
pub(crate) fn parse_size(s: &str) -> Option<usize> {
    parse_size_u64(s).and_then(|n| usize::try_from(n).ok())
}

fn is_cli_flag(s: &str) -> bool {
    matches!(
        s,
        "-h" | "--help" | "--http" | "--token" | "--allow" | "--deny"
            | "--timeout-ms" | "--cwd" | "--max-output" | "--allow-origin"
            | "--file-root" | "--max-upload" | "--max-calls" | "--max-conns"
            | "--max-sessions" | "--session-buffer" | "--buffer-budget"
    )
}

fn env_nonempty(k: &str) -> Option<String> {
    env::var(k).ok().filter(|s| !s.is_empty())
}

fn limit_value(cli: Option<String>, key: &str, default: usize, bytes: bool) -> Result<usize, String> {
    let Some(raw) = cli.or_else(|| env_nonempty(key)) else { return Ok(default) };
    let value = if bytes { parse_size(&raw) } else { raw.parse().ok() };
    value.filter(|n| *n > 0).ok_or_else(|| format!("{key} 必须为有效的正数"))
}

pub(crate) fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Option<Config>, String> {
    let mut mode = Mode::Stdio;
    let mut token: Option<String> = None;
    let mut allow: Option<Vec<String>> = None;
    let mut deny: Option<Vec<String>> = None;
    let mut timeout_ms = None;
    let mut cwd: Option<String> = None;
    let mut max_output = None;
    let mut allow_origins: Vec<String> = Vec::new();
    let mut file_roots_raw: Option<Vec<String>> = None;
    let mut max_upload = None;
    let mut max_calls = None;
    let mut max_conns = None;
    let mut max_sessions = None;
    let mut session_buffer = None;
    let mut buffer_budget = None;

    while let Some(a) = args.next() {
        let (opt, mut inline) = match a.split_once('=') {
            Some((k, v)) if k.starts_with("--") => (k, Some(v.to_string())),
            _ => (a.as_str(), None),
        };
        let has_inline = inline.is_some();
        let mut next = || {
            if let Some(v) = inline.take() {
                return (!v.trim().is_empty())
                    .then_some(v)
                    .ok_or_else(|| format!("{opt} 缺少参数值"));
            }
            args.next()
                .filter(|v| !v.trim().is_empty() && !is_cli_flag(v))
                .ok_or_else(|| format!("{opt} 缺少参数值"))
        };
        match opt {
            "-h" | "--help" if !has_inline => return Ok(None),
            "--http" => {
                let addr = next()?;
                // ":8080" 视为仅本机监听
                let addr = if addr.starts_with(':') { format!("127.0.0.1{addr}") } else { addr };
                mode = Mode::Http(addr)
            }
            "--token" => token = Some(next()?),
            "--allow" => allow = Some(split_list(&next()?)),
            "--deny" => deny = Some(split_list(&next()?)),
            "--timeout-ms" => timeout_ms = Some(next()?),
            "--cwd" => cwd = Some(next()?),
            "--max-output" => max_output = Some(next()?),
            "--allow-origin" => allow_origins.push(next()?),
            "--file-root" => file_roots_raw = Some(split_list(&next()?)),
            "--max-upload" => max_upload = Some(next()?),
            "--max-calls" => max_calls = Some(next()?),
            "--max-conns" => max_conns = Some(next()?),
            "--max-sessions" => max_sessions = Some(next()?),
            "--session-buffer" => session_buffer = Some(next()?),
            "--buffer-budget" => buffer_budget = Some(next()?),
            _ => return Err(format!("未知参数: {a}")),
        }
    }
    // 环境变量回退(CLI 优先)
    let token = token.or_else(|| env_nonempty("BOLT_TOKEN"));
    if token.as_ref().is_some_and(|t| t.trim() != t || t.contains(['\r', '\n'])) {
        return Err("认证令牌不能含有换行或首尾空白".into());
    }
    let allow = allow.unwrap_or_else(|| split_list(&env::var("BOLT_ALLOW").unwrap_or_default()));
    let deny = deny.unwrap_or_else(|| split_list(&env::var("BOLT_DENY").unwrap_or_default()));
    let timeout_ms = timeout_ms.or_else(|| env_nonempty("BOLT_TIMEOUT_MS"))
        .map_or(Some(DEFAULT_TIMEOUT_MS), |s| s.parse::<u64>().ok())
        .filter(|n| *n <= MAX_TIMEOUT_MS)
        .ok_or_else(|| format!("--timeout-ms 必须在 0..={MAX_TIMEOUT_MS}"))?;
    let cwd = cwd.or_else(|| env_nonempty("BOLT_CWD"));
    let max_output = max_output.or_else(|| env_nonempty("BOLT_MAX_OUTPUT"))
        .map_or(Some(DEFAULT_MAX_OUTPUT), |s| parse_size(&s))
        .filter(|n| *n <= MAX_MAX_OUTPUT)
        .ok_or_else(|| format!("--max-output 必须在 0..={MAX_MAX_OUTPUT}"))?;
    if allow_origins.is_empty() {
        allow_origins = split_list(&env::var("BOLT_ALLOW_ORIGIN").unwrap_or_default());
    }
    if allow_origins.iter().any(|o| o.contains(['\r', '\n'])) {
        return Err("--allow-origin 不能含有换行".into());
    }
    let file_roots_raw = file_roots_raw.unwrap_or_else(|| split_list(&env::var("BOLT_FILE_ROOT").unwrap_or_default()));
    let max_upload = max_upload.or_else(|| env_nonempty("BOLT_MAX_UPLOAD"))
        .map_or(Some(DEFAULT_MAX_UPLOAD), |s| parse_size_u64(&s))
        .ok_or("--max-upload 不是有效的字节数")?;
    let mut file_roots = Vec::new();
    let session_buffer = limit_value(session_buffer, "BOLT_SESSION_BUFFER", SESSION_BUF_CAP, true)?;
    if !(16 * 1024..=MAX_MAX_OUTPUT).contains(&session_buffer) {
        return Err("--session-buffer 必须在 16K..=64M".into());
    }
    for r in &file_roots_raw {
        match fs::canonicalize(r) {
            Ok(p) if p.is_dir() => file_roots.push(p),
            Ok(_) => return Err(format!("--file-root 不是目录: {r}")),
            Err(e) => return Err(format!("--file-root 无效 {r}: {e}")),
        }
    }
    Ok(Some(Config {
        mode,
        token,
        allow,
        deny,
        timeout_ms,
        cwd,
        max_output,
        allow_origins,
        file_roots,
        max_upload,
        max_calls: limit_value(max_calls, "BOLT_MAX_CALLS", MAX_CONCURRENT_CALLS, false)?,
        max_conns: limit_value(max_conns, "BOLT_MAX_CONNS", MAX_HTTP_CONNS, false)?,
        max_sessions: limit_value(max_sessions, "BOLT_MAX_SESSIONS", MAX_SHELL_SESSIONS, false)?,
        session_buffer,
        buffer_budget: limit_value(buffer_budget, "BOLT_BUFFER_BUDGET", DEFAULT_BUFFER_BUDGET, true)?,
    }))
}

pub(crate) fn print_help() {
    println!(
        r#"bolt {VERSION} — 极速轻量 MCP 命令执行服务器
AI 通过 MCP(stdio 或 Streamable HTTP)连接后即可在服务器上执行命令、传输文件。

用法:
  bolt [选项]

选项:
  --http <addr>          启用 Streamable HTTP 传输并监听(如 127.0.0.1:8080;":8080" 等价于 127.0.0.1:8080)
                         缺省为 stdio 模式(由 MCP 客户端拉起本进程)
  --token <token>        HTTP Bearer 令牌(非回环监听必填)
  --allow <a,b,...>      命令白名单(按程序名精确匹配;非空时 shell 模式禁止管道/重定向/命令串联等元字符)
  --deny <a,b,...>       命令黑名单(按程序名精确匹配命令中每一段;尽力而为,不能替代白名单)
  --timeout-ms <n>       命令默认超时毫秒(0 = 无限,上限 21600000;默认 30000)
  --cwd <dir>            命令与相对文件路径的默认工作目录
  --max-output <n>       单流输出捕获上限,支持 K/M/G 后缀(默认 1M,最大 64M)
  --allow-origin <url>   额外允许的 HTTP Origin(默认仅 localhost/127.0.0.1/[::1])
  --file-root <d1,d2>    文件工具与 /files 只能访问这些目录(配置了 --allow 时必须设置,否则文件功能禁用)
  --max-upload <n>       PUT /files 单次上传上限,支持 K/M/G 后缀(默认 2G)
  --max-calls <n>        同时进行的工具调用上限(默认 128)
  --max-conns <n>        同时打开的 HTTP 连接上限(默认 512)
  --max-sessions <n>     持久化 shell 会话上限(默认 64)
  --session-buffer <n>   每个 shell 输出缓冲上限(16K..64M,默认 16M)
  --buffer-budget <n>    大请求及命令捕获缓冲的共享额度(默认 512M)
  -h, --help             显示帮助

环境变量(CLI 优先):BOLT_TOKEN BOLT_ALLOW BOLT_DENY BOLT_TIMEOUT_MS BOLT_CWD BOLT_MAX_OUTPUT
                     BOLT_ALLOW_ORIGIN BOLT_FILE_ROOT BOLT_MAX_UPLOAD
                     BOLT_MAX_CALLS BOLT_MAX_CONNS BOLT_MAX_SESSIONS BOLT_SESSION_BUFFER BOLT_BUFFER_BUDGET

客户端配置:
  Claude Code 本地:  claude mcp add --transport stdio bolt -- /abs/path/bolt
  Claude Code 远程:  claude mcp add --transport http bolt https://host/mcp --header "Authorization: Bearer 你的令牌"
  通用 MCP 客户端:   {{"mcpServers": {{"bolt": {{"command": "/abs/path/bolt"}}}}}}
"#
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::check_http_auth;
    use std::io;

    #[test]
    fn test_parse_size() {
        assert_eq!(parse_size("1024"), Some(1024));
        assert_eq!(parse_size("64K"), Some(64 * 1024));
        assert_eq!(parse_size("1M"), Some(1024 * 1024));
        assert_eq!(parse_size("2G"), Some(2 * 1024 * 1024 * 1024));
        assert_eq!(parse_size_u64("4G"), Some(4u64 << 30));
        assert_eq!(parse_size("x"), None);
        assert_eq!(parse_size(&format!("{}G", usize::MAX)), None);
    }

    #[test]
    fn test_startup_policy() {
        let parse = |args: &[&str]| parse_args(args.iter().map(|s| s.to_string()));
        assert!(matches!(parse(&["--help"]), Ok(None)));
        for args in [
            &["--token"][..],
            &["--token", " "],
            &["--token", "--http", "127.0.0.1:8080"],
            &["--token="],
            &["--help=1"],
            &["--allow-origin", "https://a\nb"],
            &["--cwd"],
            &["--bad-option"],
            &["--timeout-ms", "abc"],
            &["--max-output", "65M"],
            &["--max-upload", "bad"],
            &["--max-sessions", "0"],
            &["--session-buffer", "8K"],
            &["--max-conns", "1M"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
        // 支持 --opt=val 及以 -- 开头的合法值(非已知选项名)
        let cfg = parse(&[
            "--token",
            "--my-secret",
            "--max-calls=10",
            "--max-conns",
            "20",
            "--max-sessions=3",
            "--session-buffer",
            "128K",
            "--buffer-budget=16M",
        ])
        .unwrap()
        .unwrap();
        assert_eq!(cfg.token.as_deref(), Some("--my-secret"));
        assert_eq!((cfg.max_calls, cfg.max_conns, cfg.max_sessions), (10, 20, 3));
        assert_eq!((cfg.session_buffer, cfg.buffer_budget), (128 << 10, 16 << 20));
        let cfg2 = parse(&["--token=--http"]).unwrap().unwrap();
        assert_eq!(cfg2.token.as_deref(), Some("--http"));
        for addr in ["127.0.0.1:0", "127.0.0.2:8080", "[::1]:8080"] {
            assert!(check_http_auth(addr.parse().unwrap(), false).is_ok());
        }
        for addr in ["0.0.0.0:8080", "[::]:8080", "192.0.2.1:8080"] {
            let addr = addr.parse().unwrap();
            assert_eq!(check_http_auth(addr, false).unwrap_err().kind(), io::ErrorKind::InvalidInput);
            assert!(check_http_auth(addr, true).is_ok());
        }
    }
}
