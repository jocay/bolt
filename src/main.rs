//! bolt — 极速单文件 MCP 命令执行服务器
//!
//! AI(Claude Desktop / Claude Code / Cursor 等 MCP 客户端)连接后即可在服务器上执行命令、传输文件。
//!
//! 特性:
//!   * 零框架、纯手写 JSON-RPC 2.0 + MCP 协议(仅依赖 serde_json,Unix 下加 libc)
//!   * 双传输:stdio(本地 AI 客户端默认方式)与 Streamable HTTP(远程连接,支持 Mcp-Session-Id)
//!   * 工具:
//!       - run_command   执行 shell 命令(支持管道/重定向/超时/环境变量/输出截断/进度通知)
//!       - shell_open   开启持久化交互式 shell 会话(状态保留,可连续对话)
//!       - shell_write  向会话写入输入
//!       - shell_read   读取会话输出(可阻塞等待)
//!       - shell_close  关闭会话
//!       - file_read    读取文件(文本 / base64 / 图片,支持分块)
//!       - file_write   写入文件(原子替换 / 新建 / 追加,支持 base64)
//!       - file_stat    文件信息与 SHA-256
//!       - file_link    生成带签名的 HTTP 直传链接(大文件上传/下载不经过模型)
//!   * HTTP 直传:GET/PUT /files?path=...(Bearer 认证或签名链接,支持 Range / chunked / 100-continue)
//!   * 取消:客户端发送 notifications/cancelled 可杀掉进行中的命令(Unix 下按进程组杀,连带子进程)
//!   * 安全:命令 allow/deny 名单、文件目录限制(--file-root)、HTTP Bearer Token、Origin 校验、默认本机绑定
//!   * 性能:复用缓冲区、原子计数、LTO fat + codegen-units=1;并发调用与连接数有上限
//!
//! 用法:
//!   bolt                        # stdio 模式(默认,MCP 客户端拉起本进程)
//!   bolt --http 127.0.0.1:8080  # Streamable HTTP 模式,远程 AI 客户端连接
//!   bolt --http 0.0.0.0:8080 --token mysecret --allow "git,docker,curl" --file-root /srv/data
//!
//! 环境变量(CLI 参数优先):BOLT_TOKEN / BOLT_ALLOW / BOLT_DENY / BOLT_TIMEOUT_MS /
//! BOLT_CWD / BOLT_MAX_OUTPUT / BOLT_ALLOW_ORIGIN / BOLT_FILE_ROOT / BOLT_MAX_UPLOAD
//!
//! 客户端配置示例:
//!   Claude Code(本地):  claude mcp add --transport stdio bolt -- /abs/path/bolt
//!   Claude Code(远程):  claude mcp add --transport http bolt http://host:8080/mcp
//!   通用 MCP 客户端:     {"mcpServers": {"bolt": {"command": "/abs/path/bolt"}}}

use std::borrow::Cow;
use std::collections::HashMap;
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[cfg(unix)]
use std::os::unix::process::CommandExt;
#[cfg(windows)]
use std::sync::OnceLock;

use serde_json::{json, Value};

// ---------------------------------------------------------------------------
// 常量
// ---------------------------------------------------------------------------

const VERSION: &str = env!("CARGO_PKG_VERSION");
const PROTOCOL_VERSIONS: [&str; 3] = ["2024-11-05", "2025-03-26", "2025-06-18"];
const LATEST_PROTOCOL: &str = "2025-06-18";

const MAX_LINE_BYTES: usize = 16 * 1024 * 1024; // stdio 单条消息上限
const MAX_HTTP_HEAD: usize = 64 * 1024; // HTTP 请求头上限
const MAX_HTTP_BODY: usize = 16 * 1024 * 1024; // /mcp 请求 body 上限(file_write 的 base64 内容走这里)
const DEFAULT_TIMEOUT_MS: u64 = 30_000; // 命令默认超时
const MAX_TIMEOUT_MS: u64 = 6 * 3600 * 1000; // 命令超时上限(6h)
const DEFAULT_MAX_OUTPUT: usize = 1024 * 1024; // 单流默认捕获上限
const MAX_MAX_OUTPUT: usize = 64 * 1024 * 1024;
const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(300); // 主进程退出后等待输出管道关闭的宽限
const SESSION_BUF_CAP: usize = 16 * 1024 * 1024; // 会话输出缓冲上限
const SESSION_WRITE_TIMEOUT: Duration = Duration::from_secs(10); // 会话写入超时
const SESSION_IDLE: Duration = Duration::from_secs(30 * 60); // shell 会话空闲回收
const MAX_SHELL_SESSIONS: usize = 64;
const MCP_SESSION_IDLE: Duration = Duration::from_secs(24 * 3600); // MCP 会话(Mcp-Session-Id)空闲回收
const MAX_MCP_SESSIONS: usize = 1024;
const JANITOR_INTERVAL: Duration = Duration::from_secs(30);
const MAX_CONCURRENT_CALLS: usize = 128; // 同时进行的工具调用上限
const MAX_HTTP_CONNS: usize = 512; // 同时打开的 HTTP 连接上限
const SSE_HEARTBEAT: Duration = Duration::from_secs(10); // SSE 保活间隔
const DEFAULT_READ_LEN: usize = 256 * 1024; // file_read 默认单次读取
const MAX_READ_LEN: usize = 8 * 1024 * 1024;
const DEFAULT_MAX_UPLOAD: u64 = 2 * 1024 * 1024 * 1024; // PUT /files 默认上限
const DEFAULT_LINK_TTL: u64 = 600; // file_link 默认有效期(秒)
const MAX_LINK_TTL: u64 = 24 * 3600;

const STDIO_SCOPE: &str = "stdio"; // stdio 模式下唯一的客户端作用域
const ANON_SCOPE: &str = "-"; // HTTP 下未携带 Mcp-Session-Id 的客户端共用的作用域

// ---------------------------------------------------------------------------
// 配置
// ---------------------------------------------------------------------------

enum Mode {
    Stdio,
    Http(String),
}

struct Config {
    mode: Mode,
    token: Option<String>,
    allow: Vec<String>,
    deny: Vec<String>,
    timeout_ms: u64,
    cwd: Option<String>,
    max_output: usize,
    allow_origins: Vec<String>,
    file_roots: Vec<PathBuf>, // 已规范化;为空表示不限制目录
    max_upload: u64,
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

/// 解析 "1024" / "64K" / "1M" / "2G" 形式的字节数
fn parse_size(s: &str) -> Option<usize> {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('k') | Some('K') => (&s[..s.len() - 1], 1 << 10),
        Some('m') | Some('M') => (&s[..s.len() - 1], 1 << 20),
        Some('g') | Some('G') => (&s[..s.len() - 1], 1 << 30),
        _ => (s, 1),
    };
    num.parse::<usize>().ok().map(|n| n.saturating_mul(mult))
}

fn env_nonempty(k: &str) -> Option<String> {
    env::var(k).ok().filter(|s| !s.is_empty())
}

fn parse_args() -> Option<Config> {
    let mut mode = Mode::Stdio;
    let mut token: Option<String> = None;
    let mut allow: Option<Vec<String>> = None;
    let mut deny: Option<Vec<String>> = None;
    let mut timeout_ms: Option<u64> = None;
    let mut cwd: Option<String> = None;
    let mut max_output: Option<usize> = None;
    let mut allow_origins: Vec<String> = Vec::new();
    let mut file_roots_raw: Option<Vec<String>> = None;
    let mut max_upload: Option<u64> = None;

    let args: Vec<String> = env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        let next = |i: &mut usize| -> Option<String> {
            *i += 1;
            args.get(*i).cloned()
        };
        match a {
            "-h" | "--help" => return None,
            "--http" => {
                let addr = next(&mut i)?;
                // ":8080" 视为仅本机监听
                let addr = if addr.starts_with(':') { format!("127.0.0.1{addr}") } else { addr };
                mode = Mode::Http(addr)
            }
            "--token" => token = next(&mut i),
            "--allow" => allow = Some(split_list(&next(&mut i)?)),
            "--deny" => deny = Some(split_list(&next(&mut i)?)),
            "--timeout-ms" => timeout_ms = Some(next(&mut i)?.parse().ok()?),
            "--cwd" => cwd = next(&mut i),
            "--max-output" => max_output = Some(parse_size(&next(&mut i)?)?),
            "--allow-origin" => allow_origins.push(next(&mut i)?),
            "--file-root" => file_roots_raw = Some(split_list(&next(&mut i)?)),
            "--max-upload" => max_upload = Some(parse_size(&next(&mut i)?)? as u64),
            _ => {
                eprintln!("[bolt] 未知参数: {a}");
                return None;
            }
        }
        i += 1;
    }
    // 环境变量回退(CLI 优先)
    let token = token.or_else(|| env_nonempty("BOLT_TOKEN"));
    let allow = allow.unwrap_or_else(|| split_list(&env::var("BOLT_ALLOW").unwrap_or_default()));
    let deny = deny.unwrap_or_else(|| split_list(&env::var("BOLT_DENY").unwrap_or_default()));
    let timeout_ms = timeout_ms
        .or_else(|| env::var("BOLT_TIMEOUT_MS").ok().and_then(|v| v.parse().ok()))
        .unwrap_or(DEFAULT_TIMEOUT_MS);
    let cwd = cwd.or_else(|| env_nonempty("BOLT_CWD"));
    let max_output = max_output
        .or_else(|| env::var("BOLT_MAX_OUTPUT").ok().and_then(|v| parse_size(&v)))
        .unwrap_or(DEFAULT_MAX_OUTPUT);
    if allow_origins.is_empty() {
        allow_origins = split_list(&env::var("BOLT_ALLOW_ORIGIN").unwrap_or_default());
    }
    let file_roots_raw = file_roots_raw.unwrap_or_else(|| split_list(&env::var("BOLT_FILE_ROOT").unwrap_or_default()));
    let max_upload = max_upload
        .or_else(|| env::var("BOLT_MAX_UPLOAD").ok().and_then(|v| parse_size(&v)).map(|n| n as u64))
        .unwrap_or(DEFAULT_MAX_UPLOAD);
    let mut file_roots = Vec::new();
    for r in &file_roots_raw {
        match fs::canonicalize(r) {
            Ok(p) if p.is_dir() => file_roots.push(p),
            Ok(_) => {
                eprintln!("[bolt] --file-root 不是目录: {r}");
                std::process::exit(2);
            }
            Err(e) => {
                eprintln!("[bolt] --file-root 无效 {r}: {e}");
                std::process::exit(2);
            }
        }
    }
    Some(Config {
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
    })
}

fn print_help() {
    println!(
        r#"bolt {VERSION} — 极速单文件 MCP 命令执行服务器
AI 通过 MCP(stdio 或 Streamable HTTP)连接后即可在服务器上执行命令、传输文件。

用法:
  bolt [选项]

选项:
  --http <addr>          启用 Streamable HTTP 传输并监听(如 127.0.0.1:8080;":8080" 等价于 127.0.0.1:8080)
                         缺省为 stdio 模式(由 MCP 客户端拉起本进程)
  --token <token>        HTTP 模式要求 Authorization: Bearer <token>
  --allow <a,b,...>      命令白名单(按程序名精确匹配;非空时 shell 模式禁止管道/重定向/命令串联等元字符)
  --deny <a,b,...>       命令黑名单(按程序名精确匹配命令中每一段;尽力而为,不能替代白名单)
  --timeout-ms <n>       命令默认超时毫秒(0 = 无限,工具参数可覆盖;默认 30000)
  --cwd <dir>            命令与相对文件路径的默认工作目录
  --max-output <n>       单流输出捕获上限,支持 K/M/G 后缀(默认 1M)
  --allow-origin <url>   额外允许的 HTTP Origin(默认仅 localhost/127.0.0.1)
  --file-root <d1,d2>    文件工具与 /files 只能访问这些目录(配置了 --allow 时必须设置,否则文件功能禁用)
  --max-upload <n>       PUT /files 单次上传上限,支持 K/M/G 后缀(默认 2G)
  -h, --help             显示帮助

环境变量(CLI 优先):BOLT_TOKEN BOLT_ALLOW BOLT_DENY BOLT_TIMEOUT_MS BOLT_CWD BOLT_MAX_OUTPUT
                     BOLT_ALLOW_ORIGIN BOLT_FILE_ROOT BOLT_MAX_UPLOAD

客户端配置:
  Claude Code 本地:  claude mcp add --transport stdio bolt -- /abs/path/bolt
  Claude Code 远程:  claude mcp add --transport http bolt http://host:8080/mcp
  通用 MCP 客户端:   {{"mcpServers": {{"bolt": {{"command": "/abs/path/bolt"}}}}}}
"#
    );
}

// ---------------------------------------------------------------------------
// 出站通道:stdio 单写者锁 / HTTP 按作用域推送到 GET SSE 流 / POST 的 SSE 响应流
// ---------------------------------------------------------------------------

struct Hub {
    map: Mutex<HashMap<u64, (String, mpsc::Sender<String>)>>, // 流 id -> (作用域, 发送端)
    next: AtomicU64,
}

impl Hub {
    fn add(&self, scope: &str, tx: mpsc::Sender<String>) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        self.map.lock().unwrap().insert(id, (scope.to_string(), tx));
        id
    }
    fn remove(&self, id: u64) {
        self.map.lock().unwrap().remove(&id);
    }
    /// 推送到该作用域的全部 GET 流(发送失败即剔除死连接;mpsc 无界通道,不阻塞)
    fn send_to(&self, scope: &str, msg: &str) {
        let mut map = self.map.lock().unwrap();
        map.retain(|_, (s, tx)| s != scope || tx.send(msg.to_string()).is_ok());
    }
    /// 关闭该作用域的全部 GET 流(丢弃发送端,流线程随即退出)
    fn drop_scope(&self, scope: &str) {
        self.map.lock().unwrap().retain(|_, (s, _)| s != scope);
    }
}

#[derive(Clone)]
enum Sink {
    Stdio(Arc<Mutex<io::Stdout>>),
    Hub(Arc<Hub>, String),
    Chan(mpsc::Sender<String>),
    #[cfg(test)]
    Null,
}

impl Sink {
    #[inline]
    fn send(&self, msg: &str) {
        match self {
            Sink::Stdio(o) => {
                if let Ok(mut g) = o.lock() {
                    let _ = g.write_all(msg.as_bytes());
                    let _ = g.write_all(b"\n");
                    let _ = g.flush();
                }
            }
            Sink::Hub(h, scope) => h.send_to(scope, msg),
            Sink::Chan(tx) => {
                let _ = tx.send(msg.to_string());
            }
            #[cfg(test)]
            Sink::Null => {}
        }
    }
}

/// 单个请求的上下文:客户端作用域(隔离会话与取消)、通知出口、对外 URL(file_link 用)
#[derive(Clone)]
struct Ctx {
    scope: String,
    sink: Sink,
    base_url: Option<String>,
}

// ---------------------------------------------------------------------------
// 应用状态
// ---------------------------------------------------------------------------

struct App {
    cfg: Config,
    tools: Value,
    auth: Option<Vec<u8>>, // 期望的 Authorization 头完整值
    stdout: Arc<Mutex<io::Stdout>>,
    hub: Arc<Hub>,
    exit_flag: Arc<AtomicBool>,
    inflight: Mutex<HashMap<String, Arc<Killable>>>, // 进行中的调用(作用域+id -> 可杀句柄)
    sessions: Mutex<HashMap<u64, Arc<Session>>>,
    next_session: AtomicU64,
    mcp_sessions: Mutex<HashMap<String, Instant>>, // Mcp-Session-Id -> 最近活动时间
    active_calls: AtomicUsize,
    active_conns: AtomicUsize,
    link_key: [u8; 32], // file_link 签名密钥(进程启动时随机生成,重启后旧链接失效)
}

type Shared = Arc<App>;

impl App {
    fn new(cfg: Config) -> App {
        let mut link_key = [0u8; 32];
        random_bytes(&mut link_key);
        App {
            tools: build_tools(&cfg),
            auth: cfg.token.as_ref().map(|t| format!("Bearer {t}").into_bytes()),
            cfg,
            stdout: Arc::new(Mutex::new(io::stdout())),
            hub: Arc::new(Hub {
                map: Mutex::new(HashMap::new()),
                next: AtomicU64::new(0),
            }),
            exit_flag: Arc::new(AtomicBool::new(false)),
            inflight: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            next_session: AtomicU64::new(0),
            mcp_sessions: Mutex::new(HashMap::new()),
            active_calls: AtomicUsize::new(0),
            active_conns: AtomicUsize::new(0),
            link_key,
        }
    }
}

/// 进程组杀掉 pid 对应的整棵进程树
#[cfg(unix)]
fn kill_tree(pid: u32) {
    if pid == 0 {
        return;
    }
    unsafe {
        libc::kill(-(pid as i32), libc::SIGKILL);
    }
}
#[cfg(windows)]
fn kill_tree(pid: u32) {
    if pid == 0 {
        return;
    }
    let _ = Command::new("taskkill")
        .args(["/PID", &pid.to_string(), "/T", "/F"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

/// 可取消句柄:注册 pid 前收到取消则标记,注册后立即补杀
#[derive(Default)]
struct Killable {
    pid: AtomicU32,
    want_kill: AtomicBool,
    cancelled: AtomicBool,
}

impl Killable {
    fn register_pid(&self, pid: u32) {
        self.pid.store(pid, Ordering::SeqCst);
        if self.want_kill.load(Ordering::SeqCst) {
            kill_tree(pid);
        }
    }
    fn kill(&self, mark_cancelled: bool) {
        if mark_cancelled {
            self.cancelled.store(true, Ordering::SeqCst);
        }
        self.want_kill.store(true, Ordering::SeqCst);
        let p = self.pid.load(Ordering::SeqCst);
        if p != 0 {
            kill_tree(p);
        }
    }
    fn is_killed(&self) -> bool {
        self.want_kill.load(Ordering::SeqCst)
    }
}

/// 进行中调用的键:按客户端作用域隔离,避免不同客户端的相同请求 id 互相干扰
fn inflight_key(scope: &str, id: &Value) -> String {
    format!("{scope}\n{}", serde_json::to_string(id).unwrap_or_default())
}

fn register_inflight(app: &Shared, scope: &str, id: &Value) -> Arc<Killable> {
    let k = Arc::new(Killable::default());
    app.inflight.lock().unwrap().insert(inflight_key(scope, id), k.clone());
    k
}

fn unregister_inflight(app: &Shared, scope: &str, id: &Value, k: &Arc<Killable>) {
    let key = inflight_key(scope, id);
    let mut m = app.inflight.lock().unwrap();
    if m.get(&key).map(|x| Arc::ptr_eq(x, k)).unwrap_or(false) {
        m.remove(&key);
    }
}

/// 并发工具调用名额(RAII 归还)
struct CallSlot(Shared);

impl CallSlot {
    fn acquire(app: &Shared) -> Option<CallSlot> {
        if app.active_calls.fetch_add(1, Ordering::SeqCst) >= MAX_CONCURRENT_CALLS {
            app.active_calls.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(CallSlot(app.clone()))
    }
}

impl Drop for CallSlot {
    fn drop(&mut self) {
        self.0.active_calls.fetch_sub(1, Ordering::SeqCst);
    }
}

// ---------------------------------------------------------------------------
// JSON-RPC / MCP 辅助
// ---------------------------------------------------------------------------

fn rpc_error(id: &Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

const PARSE_ERROR: &str =
    r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}"#;

/// 工具执行错误(非协议错误):结果中 isError: true
fn tool_error(msg: &str) -> Value {
    json!({"content": [{"type": "text", "text": msg}], "isError": true})
}

/// 工具成功结果:同时提供 content(文本 JSON)与 structuredContent
fn tool_ok(v: Value) -> Value {
    json!({"content": [{"type": "text", "text": v.to_string()}], "structuredContent": v})
}

fn wrap(r: Result<Value, String>) -> Value {
    match r {
        Ok(v) => tool_ok(v),
        Err(e) => tool_error(&e),
    }
}

type ArgResult<T> = Result<T, (i64, String)>;

fn req_str<'a>(a: &'a Value, k: &str) -> ArgResult<&'a str> {
    a.get(k).and_then(Value::as_str).ok_or_else(|| (-32602, format!("'{k}' 必须是字符串")))
}

fn opt_str<'a>(a: &'a Value, k: &str) -> ArgResult<Option<&'a str>> {
    match a.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_str().map(Some).ok_or_else(|| (-32602, format!("'{k}' 必须是字符串"))),
    }
}

fn req_u64(a: &Value, k: &str) -> ArgResult<u64> {
    a.get(k).and_then(Value::as_u64).ok_or_else(|| (-32602, format!("'{k}' 必须是非负整数")))
}

fn opt_u64(a: &Value, k: &str) -> ArgResult<Option<u64>> {
    match a.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_u64().map(Some).ok_or_else(|| (-32602, format!("'{k}' 必须是非负整数"))),
    }
}

fn opt_bool(a: &Value, k: &str) -> ArgResult<Option<bool>> {
    match a.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_bool().map(Some).ok_or_else(|| (-32602, format!("'{k}' 必须是布尔值"))),
    }
}

// ---------------------------------------------------------------------------
// 命令策略
// ---------------------------------------------------------------------------
//
// 白名单(allow 非空):
//   * 按程序名(路径最后一段)精确匹配,`git` 不再放行 `gitk`
//   * shell 模式下禁止元字符(; & | ` $ < > ( ) { } 换行),杜绝 `git x; rm -rf ~` 之类的串联绕过
//   * 注意:白名单内的程序若自身能执行任意命令(sh、env、docker、find -exec、git -c ...),白名单无法约束
// 黑名单(deny):检查命令按元字符切分后每一段的程序名;只是尽力而为,真正的限制请用白名单。

const SHELL_META: &str = ";&|`$<>(){}\n\r";

fn is_meta(c: char) -> bool {
    SHELL_META.contains(c) || (cfg!(windows) && "^%!".contains(c))
}

/// 程序名归一化:去掉引号(Unix 下还去掉反斜杠转义),取路径最后一段;Windows 下忽略大小写与可执行扩展名
fn program_name(tok: &str) -> String {
    let mut t: String = tok.chars().filter(|c| !matches!(c, '"' | '\'')).collect();
    if cfg!(unix) {
        t = t.replace('\\', "");
    }
    let base = t.rsplit(['/', '\\']).next().unwrap_or("").to_string();
    if cfg!(windows) {
        let lower = base.to_ascii_lowercase();
        for ext in [".exe", ".cmd", ".bat", ".com"] {
            if let Some(s) = lower.strip_suffix(ext) {
                return s.to_string();
            }
        }
        return lower;
    }
    base
}

/// 形如 NAME=value 的前置环境变量赋值
fn is_assignment(w: &str) -> bool {
    match w.find('=') {
        Some(i) if i > 0 => w[..i].chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
        _ => false,
    }
}

/// shell 命令行中各段(按元字符切分)要执行的程序名
fn segment_programs(cmd: &str) -> Vec<String> {
    cmd.split(is_meta)
        .filter_map(|seg| seg.split_whitespace().find(|w| !is_assignment(w)))
        .map(program_name)
        .filter(|s| !s.is_empty())
        .collect()
}

fn name_listed(list: &[String], name: &str) -> bool {
    list.iter().any(|x| program_name(x) == name)
}

/// 命令策略检查。shell=true 时 command 为 shell 命令行;shell=false 时 command 为程序路径
fn policy_check(cfg: &Config, command: &str, shell: bool) -> Result<(), String> {
    if cfg.allow.is_empty() && cfg.deny.is_empty() {
        return Ok(());
    }
    let progs = if shell {
        if !cfg.allow.is_empty() {
            if let Some(c) = command.chars().find(|&c| is_meta(c)) {
                return Err(format!(
                    "服务器启用了命令白名单:shell 模式下不允许使用元字符 {:?}(管道/重定向/命令串联/变量展开等);需要复杂参数时请用 shell=false + args",
                    c
                ));
            }
        }
        segment_programs(command)
    } else {
        vec![program_name(command)]
    };
    for p in &progs {
        if name_listed(&cfg.deny, p) {
            return Err(format!("命令 '{p}' 被服务器策略禁止"));
        }
        if !cfg.allow.is_empty() && !name_listed(&cfg.allow, p) {
            return Err(format!("命令 '{p}' 不在服务器白名单中"));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// 编码 / 摘要 / 随机数(手写,保持零额外依赖)
// ---------------------------------------------------------------------------

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(data: &[u8]) -> String {
    let mut out = Vec::with_capacity(data.len().div_ceil(3) * 4);
    for c in data.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        out.push(B64[(n >> 18) as usize & 63]);
        out.push(B64[(n >> 12) as usize & 63]);
        out.push(if c.len() > 1 { B64[(n >> 6) as usize & 63] } else { b'=' });
        out.push(if c.len() > 2 { B64[n as usize & 63] } else { b'=' });
    }
    String::from_utf8(out).unwrap()
}

/// 解码标准或 URL-safe base64,忽略空白,填充可省略
fn base64_decode(s: &str) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(s.len() / 4 * 3);
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    let mut pad = false;
    for &c in s.as_bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            b'=' => {
                pad = true;
                continue;
            }
            b' ' | b'\n' | b'\r' | b'\t' => continue,
            _ => return Err(format!("base64 含非法字符 {:?}", c as char)),
        };
        if pad {
            return Err("base64 填充符 '=' 之后不能再有数据".into());
        }
        acc = (acc << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    if bits >= 6 {
        return Err("base64 长度非法".into());
    }
    Ok(out)
}

const K256: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

struct Sha256 {
    h: [u32; 8],
    buf: [u8; 64],
    len: usize,
    total: u64,
}

impl Sha256 {
    fn new() -> Sha256 {
        Sha256 {
            h: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
            ],
            buf: [0; 64],
            len: 0,
            total: 0,
        }
    }

    fn update(&mut self, mut data: &[u8]) {
        self.total = self.total.wrapping_add(data.len() as u64);
        if self.len > 0 {
            let take = (64 - self.len).min(data.len());
            self.buf[self.len..self.len + take].copy_from_slice(&data[..take]);
            self.len += take;
            data = &data[take..];
            if self.len == 64 {
                let b = self.buf;
                self.compress(&b);
                self.len = 0;
            }
        }
        while data.len() >= 64 {
            let (blk, rest) = data.split_at(64);
            self.compress(blk.try_into().unwrap());
            data = rest;
        }
        if !data.is_empty() {
            self.buf[..data.len()].copy_from_slice(data);
            self.len = data.len();
        }
    }

    fn compress(&mut self, blk: &[u8; 64]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([blk[4 * i], blk[4 * i + 1], blk[4 * i + 2], blk[4 * i + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let t1 = h.wrapping_add(s1).wrapping_add(ch).wrapping_add(K256[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (s, v) in self.h.iter_mut().zip([a, b, c, d, e, f, g, h]) {
            *s = s.wrapping_add(v);
        }
    }

    fn finish(mut self) -> [u8; 32] {
        let bits = self.total.wrapping_mul(8);
        self.update(&[0x80]);
        while self.len != 56 {
            self.update(&[0]);
        }
        self.update(&bits.to_be_bytes());
        let mut out = [0u8; 32];
        for (i, v) in self.h.iter().enumerate() {
            out[4 * i..4 * i + 4].copy_from_slice(&v.to_be_bytes());
        }
        out
    }
}

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finish()
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&sha256(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let mut h = Sha256::new();
    h.update(&ipad);
    h.update(msg);
    let inner = h.finish();
    let mut h = Sha256::new();
    h.update(&opad);
    h.update(&inner);
    h.finish()
}

fn hex(b: &[u8]) -> String {
    const D: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for &x in b {
        s.push(D[(x >> 4) as usize] as char);
        s.push(D[(x & 15) as usize] as char);
    }
    s
}

/// 常量时间比较(长度不同直接返回 false)
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(unix)]
fn random_bytes(buf: &mut [u8]) {
    File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(buf))
        .expect("读取 /dev/urandom 失败");
}

#[cfg(windows)]
mod win {
    pub type CtrlHandler = unsafe extern "system" fn(u32) -> i32;
    #[link(name = "kernel32")]
    extern "system" {
        pub fn SetConsoleCtrlHandler(handler: Option<CtrlHandler>, add: i32) -> i32;
    }
    #[link(name = "bcrypt")]
    extern "system" {
        pub fn BCryptGenRandom(alg: *mut core::ffi::c_void, buf: *mut u8, len: u32, flags: u32) -> i32;
    }
}

#[cfg(windows)]
fn random_bytes(buf: &mut [u8]) {
    const BCRYPT_USE_SYSTEM_PREFERRED_RNG: u32 = 2;
    let r = unsafe {
        win::BCryptGenRandom(std::ptr::null_mut(), buf.as_mut_ptr(), buf.len() as u32, BCRYPT_USE_SYSTEM_PREFERRED_RNG)
    };
    assert!(r == 0, "BCryptGenRandom 失败: {r}");
}

fn random_hex(n: usize) -> String {
    let mut b = vec![0u8; n];
    random_bytes(&mut b);
    hex(&b)
}

/// URL 查询参数值编码(保留 unreserved 字符与 '/')
fn pct_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// 百分号解码('+' 按字面处理);结果须为合法 UTF-8
fn pct_decode(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let h = s.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(h, 16).ok()?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn parse_query(q: &str) -> HashMap<String, String> {
    q.split('&')
        .filter(|kv| !kv.is_empty())
        .filter_map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            Some((pct_decode(k)?, pct_decode(v)?))
        })
        .collect()
}

/// 不切断多字节字符的最大前缀长度:末尾若是不完整的 UTF-8 序列则去掉
fn utf8_complete_len(b: &[u8]) -> usize {
    let n = b.len();
    for back in 1..=n.min(4) {
        let c = b[n - back];
        if c & 0xC0 == 0x80 {
            continue; // 续字节
        }
        let need = if c < 0x80 {
            1
        } else if c & 0xE0 == 0xC0 {
            2
        } else if c & 0xF0 == 0xE0 {
            3
        } else if c & 0xF8 == 0xF0 {
            4
        } else {
            return n;
        };
        return if back < need { n - back } else { n };
    }
    n
}

fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

// ---------------------------------------------------------------------------
// 工具:run_command 执行引擎
// ---------------------------------------------------------------------------

struct RunReq {
    command: String,
    args: Vec<String>,
    shell: bool,
    cwd: Option<String>,
    env: Vec<(String, String)>,
    timeout_ms: u64, // 0 = 无限
    max_output: usize,
}

fn parse_run_params(p: &Value, cfg: &Config) -> Result<RunReq, String> {
    let command = p
        .get("command")
        .and_then(Value::as_str)
        .ok_or("'command' 必须是非空字符串")?
        .to_string();
    let shell = p.get("shell").and_then(Value::as_bool).unwrap_or(true);
    let args: Vec<String> = match p.get("args") {
        None => Vec::new(),
        Some(Value::Array(a)) => a
            .iter()
            .map(|x| {
                x.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| "'args' 必须是字符串数组".to_string())
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err("'args' 必须是字符串数组".into()),
    };
    if shell && !args.is_empty() {
        return Err("shell=true 时不能同时使用 'args'(shell 语法直接写在 command 里)".into());
    }
    let cwd = match p.get("cwd") {
        None => cfg.cwd.clone(),
        Some(v) => Some(v.as_str().ok_or("'cwd' 必须是字符串")?.to_string()),
    };
    let mut env_map: Vec<(String, String)> = Vec::new();
    if let Some(e) = p.get("env") {
        let obj = e.as_object().ok_or("'env' 必须是对象")?;
        for (k, v) in obj {
            let s = v.as_str().ok_or_else(|| format!("env 的值 '{k}' 必须是字符串"))?;
            env_map.push((k.clone(), s.to_string()));
        }
    }
    let timeout_ms = match p.get("timeout_ms") {
        None => cfg.timeout_ms,
        Some(v) => {
            let n = v.as_u64().ok_or("'timeout_ms' 必须是整数")?;
            if n > MAX_TIMEOUT_MS {
                return Err(format!("'timeout_ms' 不能超过 {MAX_TIMEOUT_MS}"));
            }
            n
        }
    };
    let max_output = match p.get("max_output_bytes") {
        None => cfg.max_output,
        Some(v) => {
            let n = v.as_u64().ok_or("'max_output_bytes' 必须是整数")? as usize;
            if !(1024..=MAX_MAX_OUTPUT).contains(&n) {
                return Err(format!("'max_output_bytes' 必须在 1024..{MAX_MAX_OUTPUT}"));
            }
            n
        }
    };
    Ok(RunReq {
        command,
        args,
        shell,
        cwd,
        env: env_map,
        timeout_ms,
        max_output,
    })
}

struct ExecOutcome {
    exit_code: Option<i32>,
    signal: Option<i32>,
    timed_out: bool,
    cancelled: bool,
    detached: bool,
    duration_ms: u64,
    stdout: String,
    stderr: String,
    trunc_out: bool,
    trunc_err: bool,
}

#[derive(Default)]
struct OutBuf {
    bytes: Vec<u8>,
    truncated: bool,
}

/// 管道读取循环:读取到 cap 后继续排空(防止子进程写满管道阻塞),只标记截断;
/// detached 后(调用已返回,后台进程仍占用管道)继续排空但不再保存。
fn pipe_read_loop<R: Read + Send + 'static>(
    mut pipe: R,
    out: Arc<Mutex<OutBuf>>,
    total: Arc<AtomicU64>,
    cap: usize,
    detached: Arc<AtomicBool>,
    fin: mpsc::Sender<()>,
) {
    let mut chunk = [0u8; 16 * 1024];
    loop {
        match pipe.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                total.fetch_add(n as u64, Ordering::Relaxed);
                if detached.load(Ordering::Relaxed) {
                    continue;
                }
                let mut b = out.lock().unwrap();
                if b.bytes.len() < cap {
                    let take = (cap - b.bytes.len()).min(n);
                    b.bytes.extend_from_slice(&chunk[..take]);
                    if take < n {
                        b.truncated = true;
                    }
                } else {
                    b.truncated = true;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    let _ = fin.send(());
}

/// 进度通知循环:每 200ms 上报已读字节数
fn progress_loop(token: Value, total: Arc<AtomicU64>, done: Arc<AtomicBool>, sink: Sink) {
    let mut last = 0u64;
    while !done.load(Ordering::Relaxed) {
        thread::sleep(Duration::from_millis(200));
        let t = total.load(Ordering::Relaxed);
        if t != last {
            last = t;
            let msg = json!({
                "jsonrpc": "2.0",
                "method": "notifications/progress",
                "params": {
                    "progressToken": token,
                    "progress": t,
                    "message": format!("已读取 {t} 字节输出"),
                }
            });
            sink.send(&msg.to_string());
        }
    }
}

/// 捕获的字节转文本;cut 时去掉末尾被截断的半个字符
fn buf_text(b: &[u8], cut: bool) -> String {
    let end = if cut { utf8_complete_len(b) } else { b.len() };
    String::from_utf8_lossy(&b[..end]).into_owned()
}

fn exec(req: &RunReq, killable: &Killable, progress: Option<Value>, sink: Sink) -> Result<ExecOutcome, String> {
    // 构建命令
    let mut cmd = if req.shell {
        #[cfg(windows)]
        let mut c = Command::new("cmd");
        #[cfg(windows)]
        c.arg("/C").arg(&req.command);
        #[cfg(unix)]
        let mut c = Command::new("sh");
        #[cfg(unix)]
        c.arg("-c").arg(&req.command);
        c
    } else {
        let mut c = Command::new(&req.command);
        c.args(&req.args);
        c
    };
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(cwd) = &req.cwd {
        if !Path::new(cwd).is_dir() {
            return Err(format!("工作目录不存在: {cwd}"));
        }
        cmd.current_dir(cwd);
    }
    cmd.envs(req.env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    #[cfg(unix)]
    unsafe {
        // 子进程放入独立进程组,便于整树杀除
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }

    let start = Instant::now();
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("启动命令失败: {e}"))?;
    killable.register_pid(child.id());

    let out_buf = Arc::new(Mutex::new(OutBuf::default()));
    let err_buf = Arc::new(Mutex::new(OutBuf::default()));
    let total = Arc::new(AtomicU64::new(0));
    let detached_flag = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let (fin_tx, fin_rx) = mpsc::channel::<()>();

    let stdout_pipe = child.stdout.take().unwrap();
    let stderr_pipe = child.stderr.take().unwrap();
    let t_out = {
        let (buf, total, det, fin) = (out_buf.clone(), total.clone(), detached_flag.clone(), fin_tx.clone());
        let cap = req.max_output;
        thread::Builder::new()
            .name("bolt-out".into())
            .spawn(move || pipe_read_loop(stdout_pipe, buf, total, cap, det, fin))
            .unwrap()
    };
    let t_err = {
        let (buf, total, det, fin) = (err_buf.clone(), total.clone(), detached_flag.clone(), fin_tx);
        let cap = req.max_output;
        thread::Builder::new()
            .name("bolt-err".into())
            .spawn(move || pipe_read_loop(stderr_pipe, buf, total, cap, det, fin))
            .unwrap()
    };
    let t_prog = progress.map(|tok| {
        let total = total.clone();
        let done = done.clone();
        thread::Builder::new()
            .name("bolt-progress".into())
            .spawn(move || progress_loop(tok, total, done, sink))
            .unwrap()
    });

    // 收割线程独占 child.wait(),避免僵尸进程
    let (tx, rx) = mpsc::channel();
    let reaper = thread::Builder::new()
        .name("bolt-reaper".into())
        .spawn(move || {
            let st = child.wait();
            let _ = tx.send(st);
        })
        .unwrap();

    let mut timed_out = false;
    let status: Option<ExitStatus> = if req.timeout_ms == 0 {
        rx.recv().ok().and_then(Result::ok)
    } else {
        match rx.recv_timeout(Duration::from_millis(req.timeout_ms)) {
            Ok(Ok(st)) => Some(st),
            Ok(Err(_)) => None,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                timed_out = true;
                killable.kill(false); // 超时杀,不计为客户端取消
                rx.recv().ok().and_then(Result::ok)
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => None,
        }
    };
    // 主进程已收割:之后到达的取消不再向(可能已被复用的)进程组发信号
    killable.pid.store(0, Ordering::SeqCst);

    // 主进程退出后,后台进程(如 `server &`)可能仍占用输出管道:只等一个宽限期,不无限阻塞
    let grace_end = Instant::now() + PIPE_DRAIN_GRACE;
    let mut finished = 0;
    while finished < 2 {
        match fin_rx.recv_timeout(grace_end.saturating_duration_since(Instant::now())) {
            Ok(()) => finished += 1,
            Err(_) => break,
        }
    }
    let detached = finished < 2;
    if detached {
        detached_flag.store(true, Ordering::SeqCst); // 读取线程继续排空管道,随后台进程结束而退出
    } else {
        let _ = t_out.join();
        let _ = t_err.join();
    }
    done.store(true, Ordering::Relaxed);
    if let Some(t) = t_prog {
        let _ = t.join();
    }
    let _ = reaper.join();

    let (stdout, trunc_out) = {
        let b = out_buf.lock().unwrap();
        (buf_text(&b.bytes, b.truncated || detached), b.truncated)
    };
    let (stderr, trunc_err) = {
        let b = err_buf.lock().unwrap();
        (buf_text(&b.bytes, b.truncated || detached), b.truncated)
    };

    Ok(ExecOutcome {
        exit_code: status.as_ref().and_then(ExitStatus::code),
        signal: status.as_ref().and_then(exit_signal),
        timed_out,
        cancelled: killable.cancelled.load(Ordering::SeqCst),
        detached,
        duration_ms: start.elapsed().as_millis() as u64,
        stdout,
        stderr,
        trunc_out,
        trunc_err,
    })
}

#[cfg(unix)]
fn exit_signal(st: &ExitStatus) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt;
    st.signal()
}
#[cfg(not(unix))]
fn exit_signal(_st: &ExitStatus) -> Option<i32> {
    None
}

fn run_result(o: &ExecOutcome, cwd: Option<&str>) -> Value {
    tool_ok(json!({
        "exit_code": o.exit_code,
        "signal": o.signal,
        "timed_out": o.timed_out,
        "cancelled": o.cancelled,
        "detached": o.detached,
        "duration_ms": o.duration_ms,
        "stdout": o.stdout,
        "stderr": o.stderr,
        "truncated_stdout": o.trunc_out,
        "truncated_stderr": o.trunc_err,
        "cwd": cwd,
    }))
}

// ---------------------------------------------------------------------------
// 工具:shell 持久会话
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct ExitInfo {
    code: Option<i32>,
    signal: Option<i32>,
}

/// 会话输出缓冲:偏移均为自会话开始的绝对字节数,裁剪前部后读取位置仍然正确
struct SessBuf {
    bytes: Vec<u8>,
    base: u64, // bytes[0] 的绝对偏移
    read: u64, // 已读到的绝对偏移
    exit: Option<ExitInfo>,
}

struct SessionOut {
    buf: Mutex<SessBuf>,
    cv: Condvar,
}

impl SessionOut {
    fn new() -> SessionOut {
        SessionOut {
            buf: Mutex::new(SessBuf {
                bytes: Vec::new(),
                base: 0,
                read: 0,
                exit: None,
            }),
            cv: Condvar::new(),
        }
    }
}

struct Session {
    pid: u32,
    owner: String, // 所属客户端作用域
    stdin: Mutex<Option<std::process::ChildStdin>>,
    out: Arc<SessionOut>,
    last_used: Mutex<Instant>,
    active: AtomicUsize, // 进行中的 write/read 调用数(空闲回收时跳过)
}

/// 标记会话正在被使用(RAII)
struct SessionUse<'a>(&'a Session);

impl<'a> SessionUse<'a> {
    fn new(s: &'a Session) -> SessionUse<'a> {
        s.active.fetch_add(1, Ordering::SeqCst);
        *s.last_used.lock().unwrap() = Instant::now();
        SessionUse(s)
    }
}

impl Drop for SessionUse<'_> {
    fn drop(&mut self) {
        *self.0.last_used.lock().unwrap() = Instant::now();
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// 追加会话输出;超过 cap 时丢弃最早的一半(对齐到字符边界)
fn push_output(out: &SessionOut, data: &[u8], cap: usize) {
    let mut b = out.buf.lock().unwrap();
    if b.bytes.len() + data.len() > cap && !b.bytes.is_empty() {
        let len = b.bytes.len();
        let mut drop_n = (len / 2).max(len + data.len() - cap).min(len);
        while drop_n < len && b.bytes[drop_n] & 0xC0 == 0x80 {
            drop_n += 1;
        }
        b.bytes.drain(..drop_n);
        b.base += drop_n as u64;
    }
    b.bytes.extend_from_slice(data);
    drop(b);
    out.cv.notify_all();
}

fn session_read_loop<R: Read + Send + 'static>(mut pipe: R, out: Arc<SessionOut>) {
    let mut chunk = [0u8; 16 * 1024];
    loop {
        match pipe.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => push_output(&out, &chunk[..n], SESSION_BUF_CAP),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
}

fn shell_open(app: &Shared, scope: &str, shell: Option<&str>, cwd: Option<&str>) -> Result<Value, String> {
    if app.sessions.lock().unwrap().len() >= MAX_SHELL_SESSIONS {
        return Err(format!("会话数已达上限 {MAX_SHELL_SESSIONS},请先 shell_close 不再使用的会话"));
    }
    let shell = shell.unwrap_or(if cfg!(windows) { "cmd" } else { "sh" });
    policy_check(&app.cfg, shell, false)?;
    let mut cmd = Command::new(shell);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(c) = cwd.or(app.cfg.cwd.as_deref()) {
        if !Path::new(c).is_dir() {
            return Err(format!("工作目录不存在: {c}"));
        }
        cmd.current_dir(c);
    }
    #[cfg(unix)]
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("启动 shell '{shell}' 失败: {e}"))?;
    let pid = child.id();
    let stdin = child.stdin.take().unwrap();
    let stdout_pipe = child.stdout.take().unwrap();
    let stderr_pipe = child.stderr.take().unwrap();
    let out = Arc::new(SessionOut::new());
    let r1 = {
        let out1 = out.clone();
        thread::Builder::new()
            .name("bolt-sess-out".into())
            .spawn(move || session_read_loop(stdout_pipe, out1))
            .unwrap()
    };
    let r2 = {
        let out2 = out.clone();
        thread::Builder::new()
            .name("bolt-sess-err".into())
            .spawn(move || session_read_loop(stderr_pipe, out2))
            .unwrap()
    };
    // 收割线程:先等两个 reader 结束(EOF 即输出全部读入),再在缓冲锁内置退出标志,
    // 保证 shell_read 看到退出时所有输出都已进入缓冲区,且等待方不会错过唤醒
    let out_r = out.clone();
    thread::Builder::new()
        .name("bolt-sess-reaper".into())
        .spawn(move || {
            let st = child.wait();
            let _ = r1.join();
            let _ = r2.join();
            let info = match st {
                Ok(s) => ExitInfo {
                    code: s.code(),
                    signal: exit_signal(&s),
                },
                Err(_) => ExitInfo { code: None, signal: None },
            };
            out_r.buf.lock().unwrap().exit = Some(info);
            out_r.cv.notify_all();
        })
        .unwrap();
    let id = app.next_session.fetch_add(1, Ordering::Relaxed) + 1;
    app.sessions.lock().unwrap().insert(
        id,
        Arc::new(Session {
            pid,
            owner: scope.to_string(),
            stdin: Mutex::new(Some(stdin)),
            out,
            last_used: Mutex::new(Instant::now()),
            active: AtomicUsize::new(0),
        }),
    );
    Ok(json!({"session_id": id, "shell": shell, "pid": pid}))
}

fn get_session(app: &Shared, scope: &str, id: u64) -> Result<Arc<Session>, String> {
    match app.sessions.lock().unwrap().get(&id) {
        Some(s) if s.owner == scope => Ok(s.clone()),
        _ => Err(format!("会话不存在: {id}")),
    }
}

fn shell_write(cfg: &Config, session: &Session, input: &str, newline: bool) -> Result<Value, String> {
    // 会话内输入同样是命令:逐行套用命令策略
    if !cfg.allow.is_empty() || !cfg.deny.is_empty() {
        for line in input.lines() {
            policy_check(cfg, line, true)?;
        }
    }
    if session.out.buf.lock().unwrap().exit.is_some() {
        return Err("会话已退出".into());
    }
    let mut data = input.to_string();
    if newline && !data.is_empty() && !data.ends_with('\n') {
        data.push('\n');
    }
    let mut stdin_guard = session.stdin.lock().unwrap();
    let mut stdin = stdin_guard.take().ok_or("会话标准输入已关闭")?;
    let (tx, rx) = mpsc::channel();
    let n = data.len();
    thread::spawn(move || {
        let r = stdin.write_all(data.as_bytes());
        let _ = tx.send((r, stdin)); // 把 stdin 一起传回,便于后续复用
    });
    match rx.recv_timeout(SESSION_WRITE_TIMEOUT) {
        Ok((Ok(()), stdin)) => {
            *stdin_guard = Some(stdin);
            Ok(json!({"ok": true, "bytes_written": n}))
        }
        Ok((Err(e), _)) => Err(format!("写入失败(会话可能已退出): {e}")),
        Err(_) => Err("写入超时(进程未读取输入),可用 shell_close 关闭会话".into()),
    }
}

fn session_read_result(output: String, exit: Option<ExitInfo>, truncated: bool, dropped: u64, cancelled: bool) -> Value {
    json!({
        "output": output,
        "exited": exit.is_some(),
        "exit_code": exit.and_then(|e| e.code),
        "signal": exit.and_then(|e| e.signal),
        "truncated": truncated,
        "dropped_bytes": dropped,
        "cancelled": cancelled,
    })
}

fn shell_read(session: &Session, timeout_ms: u64, max_bytes: usize, killable: &Killable) -> Value {
    let max_bytes = max_bytes.clamp(1024, MAX_MAX_OUTPUT);
    let deadline = (timeout_ms != 0).then(|| Instant::now() + Duration::from_millis(timeout_ms));
    let out = &session.out;
    let mut b = out.buf.lock().unwrap();
    loop {
        // 1) 读取位置已被裁剪:跳到缓冲开头并报告丢弃量
        let mut dropped = 0u64;
        if b.read < b.base {
            dropped = b.base - b.read;
            b.read = b.base;
        }
        let start = (b.read - b.base) as usize;
        let avail = b.bytes.len() - start;
        let mut take = avail.min(max_bytes);
        // 2) 不在多字节字符中间切断(会话未结束时,半个字符留到下次)
        if take > 0 && (b.exit.is_none() || take < avail) {
            let t = utf8_complete_len(&b.bytes[start..start + take]);
            if t > 0 {
                take = t;
            } else if b.exit.is_none() {
                take = 0;
            }
        }
        if take > 0 || dropped > 0 {
            let text = String::from_utf8_lossy(&b.bytes[start..start + take]).into_owned();
            b.read += take as u64;
            let more = ((b.read - b.base) as usize) < b.bytes.len();
            // 还有未读输出时不报告退出,避免调用方提前停止读取
            let exit = if more { None } else { b.exit };
            let mut output = String::new();
            if dropped > 0 {
                output.push_str(&format!("[…输出过多,已丢弃 {dropped} 字节未读输出…]\n"));
            }
            output.push_str(&text);
            return session_read_result(output, exit, more, dropped, false);
        }
        // 3) 无新输出但已退出
        if b.exit.is_some() {
            return session_read_result(String::new(), b.exit, false, 0, false);
        }
        if killable.is_killed() {
            return session_read_result(String::new(), None, false, 0, true);
        }
        // 4) 等待新输出或退出(分片等待,以便响应取消)
        let wait = match deadline {
            Some(d) => {
                let w = d.saturating_duration_since(Instant::now());
                if w.is_zero() {
                    return session_read_result(String::new(), None, false, 0, false);
                }
                w
            }
            None => Duration::from_secs(3600),
        };
        b = out.cv.wait_timeout(b, wait.min(Duration::from_millis(200))).unwrap().0;
    }
}

/// 杀掉会话进程树并关闭 stdin(已退出的会话不再发信号,避免 pid 复用误杀)
fn close_session(s: &Session) {
    if s.out.buf.lock().unwrap().exit.is_none() {
        kill_tree(s.pid);
    }
    drop(s.stdin.lock().unwrap().take()); // 关闭 stdin,子进程看到 EOF
}

fn shell_close(app: &Shared, scope: &str, id: u64) -> Result<Value, String> {
    let s = {
        let mut m = app.sessions.lock().unwrap();
        match m.get(&id) {
            Some(s) if s.owner == scope => m.remove(&id).unwrap(),
            _ => return Err(format!("会话不存在: {id}")),
        }
    };
    close_session(&s);
    Ok(json!({"closed": true, "session_id": id}))
}

// ---------------------------------------------------------------------------
// 文件:路径限制与读写(MCP 工具与 HTTP /files 共用)
// ---------------------------------------------------------------------------

type FErr = (u16, String); // (HTTP 状态码, 错误信息)

fn ferr(status: u16, msg: impl Into<String>) -> FErr {
    (status, msg.into())
}

fn io_ferr(e: io::Error, what: &str, p: &Path) -> FErr {
    let status = match e.kind() {
        io::ErrorKind::NotFound => 404,
        io::ErrorKind::PermissionDenied => 403,
        io::ErrorKind::AlreadyExists => 409,
        _ => 500,
    };
    (status, format!("{what} {}: {e}", display_path(p)))
}

/// 去掉 Windows canonicalize 产生的 \\?\ 前缀,便于阅读
fn display_path(p: &Path) -> String {
    let s = p.to_string_lossy();
    if cfg!(windows) {
        if let Some(r) = s.strip_prefix(r"\\?\") {
            if !r.starts_with("UNC") {
                return r.to_string();
            }
        }
    }
    s.into_owned()
}

/// 文件功能是否可用:配置了命令白名单但未限制目录时禁用(否则写 authorized_keys / crontab 即可绕过白名单)
fn files_enabled(cfg: &Config) -> Result<(), String> {
    if cfg.file_roots.is_empty() && !cfg.allow.is_empty() {
        return Err("文件功能已禁用:服务器配置了命令白名单,需同时用 --file-root 指定允许访问的目录".into());
    }
    Ok(())
}

fn within_roots(cfg: &Config, p: &Path) -> bool {
    cfg.file_roots.iter().any(|r| p.starts_with(r))
}

/// 解析并校验文件路径:相对路径基于 --cwd;已存在的路径解析符号链接;
/// 不存在的路径规范化最近的已存在祖先后拼接剩余部分(剩余部分不允许 . / ..)。
fn resolve_path(cfg: &Config, p: &str, mkdirs: bool) -> Result<PathBuf, FErr> {
    files_enabled(cfg).map_err(|e| ferr(403, e))?;
    if p.is_empty() {
        return Err(ferr(400, "'path' 不能为空"));
    }
    let raw = PathBuf::from(p);
    let abs = if raw.is_absolute() {
        raw
    } else {
        let base = match &cfg.cwd {
            Some(c) => PathBuf::from(c),
            None => env::current_dir().map_err(|e| ferr(500, format!("获取当前目录失败: {e}")))?,
        };
        base.join(raw)
    };
    let restricted = !cfg.file_roots.is_empty();
    let resolved = if fs::symlink_metadata(&abs).is_ok() {
        let c = fs::canonicalize(&abs).map_err(|e| io_ferr(e, "解析路径失败", &abs))?;
        if restricted && !within_roots(cfg, &c) {
            return Err(ferr(403, format!("路径不在允许访问的目录内: {}", display_path(&c))));
        }
        c
    } else if !restricted {
        abs
    } else {
        let mut anc = abs.as_path();
        let mut rest: Vec<std::ffi::OsString> = Vec::new();
        loop {
            match anc.components().next_back() {
                Some(Component::Normal(n)) => rest.push(n.to_os_string()),
                _ => return Err(ferr(403, "路径中不存在的部分不能包含 . 或 ..")),
            }
            anc = anc.parent().ok_or_else(|| ferr(404, format!("路径不存在: {p}")))?;
            if fs::symlink_metadata(anc).is_ok() {
                break;
            }
        }
        let base = fs::canonicalize(anc).map_err(|e| io_ferr(e, "解析路径失败", anc))?;
        if !within_roots(cfg, &base) {
            return Err(ferr(403, format!("路径不在允许访问的目录内: {}", display_path(&base))));
        }
        let mut r = base;
        for n in rest.iter().rev() {
            r.push(n);
        }
        r
    };
    if mkdirs {
        if let Some(parent) = resolved.parent() {
            fs::create_dir_all(parent).map_err(|e| io_ferr(e, "创建目录失败", parent))?;
        }
    }
    Ok(resolved)
}

fn mtime_secs(md: &fs::Metadata) -> Option<u64> {
    md.modified().ok()?.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs())
}

#[cfg(unix)]
fn mode_str(md: &fs::Metadata) -> Option<String> {
    use std::os::unix::fs::PermissionsExt;
    Some(format!("{:o}", md.permissions().mode() & 0o7777))
}
#[cfg(not(unix))]
fn mode_str(_md: &fs::Metadata) -> Option<String> {
    None
}

fn image_mime(p: &Path) -> Option<&'static str> {
    let ext = p.extension()?.to_str()?.to_ascii_lowercase();
    Some(match ext.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        _ => return None,
    })
}

#[derive(Clone, Copy, PartialEq)]
enum WriteMode {
    Overwrite,
    Create,
    Append,
}

impl WriteMode {
    fn parse(s: &str) -> Option<WriteMode> {
        match s {
            "overwrite" => Some(WriteMode::Overwrite),
            "create" => Some(WriteMode::Create),
            "append" => Some(WriteMode::Append),
            _ => None,
        }
    }
    fn name(self) -> &'static str {
        match self {
            WriteMode::Overwrite => "overwrite",
            WriteMode::Create => "create",
            WriteMode::Append => "append",
        }
    }
}

const TOO_LARGE: &str = "数据超过上传上限";

fn is_too_large(e: &io::Error) -> bool {
    e.get_ref().map(|x| x.to_string() == TOO_LARGE).unwrap_or(false)
}

/// 流式复制并计算 SHA-256
fn copy_hashed(src: &mut dyn Read, dst: &mut File, limit: u64, p: &Path) -> Result<(u64, [u8; 32]), FErr> {
    let mut h = Sha256::new();
    let mut n = 0u64;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let r = match src.read(&mut buf) {
            Ok(0) => break,
            Ok(r) => r,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if is_too_large(&e) => return Err(ferr(413, format!("{TOO_LARGE}({limit} 字节)"))),
            Err(e) => return Err(ferr(400, format!("读取上传数据失败: {e}"))),
        };
        n += r as u64;
        if n > limit {
            return Err(ferr(413, format!("{TOO_LARGE}({limit} 字节)")));
        }
        h.update(&buf[..r]);
        dst.write_all(&buf[..r]).map_err(|e| io_ferr(e, "写入失败", p))?;
    }
    Ok((n, h.finish()))
}

/// 写文件:overwrite 先写同目录临时文件再 rename(原子替换,保留原权限);create 要求文件不存在;append 追加
fn write_file(cfg: &Config, path: &str, mode: WriteMode, mkdirs: bool, src: &mut dyn Read, limit: u64) -> Result<Value, FErr> {
    let p = resolve_path(cfg, path, mkdirs)?;
    let existed = match fs::metadata(&p) {
        Ok(md) if md.is_dir() => return Err(ferr(409, format!("目标是目录: {}", display_path(&p)))),
        Ok(_) => true,
        Err(_) => false,
    };
    let (n, digest) = match mode {
        WriteMode::Create => {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&p)
                .map_err(|e| io_ferr(e, "创建文件失败(create 模式要求文件不存在)", &p))?;
            match copy_hashed(src, &mut f, limit, &p) {
                Ok(r) => r,
                Err(e) => {
                    drop(f);
                    let _ = fs::remove_file(&p);
                    return Err(e);
                }
            }
        }
        WriteMode::Append => {
            let mut f = OpenOptions::new()
                .append(true)
                .create(true)
                .open(&p)
                .map_err(|e| io_ferr(e, "打开文件失败", &p))?;
            copy_hashed(src, &mut f, limit, &p)?
        }
        WriteMode::Overwrite => {
            let dir = p.parent().ok_or_else(|| ferr(400, "无效路径"))?;
            let name = p.file_name().ok_or_else(|| ferr(400, "无效路径"))?.to_string_lossy().into_owned();
            let tmp = dir.join(format!(".{name}.bolt-{}.tmp", random_hex(4)));
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
                .map_err(|e| io_ferr(e, "创建临时文件失败", &tmp))?;
            let r = copy_hashed(src, &mut f, limit, &p).and_then(|r| {
                f.sync_all().map_err(|e| io_ferr(e, "写入失败", &p))?;
                Ok(r)
            });
            if let Ok(md) = fs::metadata(&p) {
                let _ = fs::set_permissions(&tmp, md.permissions());
            }
            drop(f);
            let r = match r {
                Ok(r) => r,
                Err(e) => {
                    let _ = fs::remove_file(&tmp);
                    return Err(e);
                }
            };
            if let Err(e) = fs::rename(&tmp, &p) {
                let _ = fs::remove_file(&tmp);
                return Err(io_ferr(e, "替换目标文件失败", &p));
            }
            r
        }
    };
    let size = fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
    Ok(json!({
        "path": display_path(&p),
        "mode": mode.name(),
        "created": !existed,
        "bytes_written": n,
        "size": size,
        "sha256": hex(&digest),
    }))
}

fn file_hash(p: &Path) -> io::Result<String> {
    let mut f = File::open(p)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(hex(&h.finish()))
}

fn file_read(cfg: &Config, args: &Value) -> ArgResult<Value> {
    let path = req_str(args, "path")?;
    let offset = opt_u64(args, "offset")?.unwrap_or(0);
    let length = opt_u64(args, "length")?.map(|n| n as usize).unwrap_or(DEFAULT_READ_LEN);
    if length == 0 || length > MAX_READ_LEN {
        return Err((-32602, format!("'length' 必须在 1..={MAX_READ_LEN}")));
    }
    let enc = opt_str(args, "encoding")?.unwrap_or("auto");
    if !matches!(enc, "auto" | "text" | "base64") {
        return Err((-32602, "'encoding' 必须是 auto / text / base64".into()));
    }
    Ok(match read_chunk(cfg, path, offset, length, enc) {
        Ok(v) => v,
        Err((_, e)) => tool_error(&e),
    })
}

fn read_chunk(cfg: &Config, path: &str, offset: u64, length: usize, enc: &str) -> Result<Value, FErr> {
    let p = resolve_path(cfg, path, false)?;
    let md = fs::metadata(&p).map_err(|e| io_ferr(e, "读取文件信息失败", &p))?;
    if md.is_dir() {
        return Err(ferr(400, format!("{} 是目录;列目录请用 run_command(如 ls -la)", display_path(&p))));
    }
    let size = md.len();
    if offset > size {
        return Err(ferr(416, format!("offset {offset} 超出文件大小 {size}")));
    }
    let mut f = File::open(&p).map_err(|e| io_ferr(e, "打开文件失败", &p))?;
    f.seek(SeekFrom::Start(offset)).map_err(|e| io_ferr(e, "定位失败", &p))?;
    let mut data = Vec::with_capacity(length.min((size - offset) as usize));
    f.take(length as u64).read_to_end(&mut data).map_err(|e| io_ferr(e, "读取失败", &p))?;
    let at_end = offset + data.len() as u64 >= size;
    let mime = image_mime(&p);
    let mut n = data.len();
    let (kind, block) = if enc == "auto" && mime.is_some() && offset == 0 && at_end {
        ("image", json!({"type": "image", "data": base64_encode(&data), "mimeType": mime}))
    } else if enc == "base64" {
        ("base64", json!({"type": "text", "text": base64_encode(&data)}))
    } else {
        let cut = if at_end { n } else { utf8_complete_len(&data) };
        match std::str::from_utf8(&data[..cut]) {
            Ok(s) if cut > 0 || n == 0 => {
                n = cut;
                ("text", json!({"type": "text", "text": s}))
            }
            _ if enc == "text" => ("text", json!({"type": "text", "text": String::from_utf8_lossy(&data)})),
            _ => ("base64", json!({"type": "text", "text": base64_encode(&data)})),
        }
    };
    let meta = json!({
        "path": display_path(&p),
        "size": size,
        "offset": offset,
        "bytes": n,
        "next_offset": offset + n as u64,
        "eof": offset + n as u64 >= size,
        "encoding": kind,
        "mime_type": mime,
        "mtime": mtime_secs(&md),
    });
    // 第一块是元数据 JSON,第二块是内容本身(文本 / base64 文本 / 图片)
    Ok(json!({"content": [{"type": "text", "text": meta.to_string()}, block]}))
}

fn file_write(cfg: &Config, args: &Value) -> ArgResult<Value> {
    let path = req_str(args, "path")?;
    let content = req_str(args, "content")?;
    let enc = opt_str(args, "encoding")?.unwrap_or("text");
    let mode_s = opt_str(args, "mode")?.unwrap_or("overwrite");
    let mode = WriteMode::parse(mode_s).ok_or((-32602, "'mode' 必须是 overwrite / create / append".to_string()))?;
    let mkdirs = opt_bool(args, "mkdirs")?.unwrap_or(false);
    let data: Cow<[u8]> = match enc {
        "text" => Cow::Borrowed(content.as_bytes()),
        "base64" => Cow::Owned(base64_decode(content).map_err(|e| (-32602, e))?),
        _ => return Err((-32602, "'encoding' 必须是 text / base64".into())),
    };
    Ok(match write_file(cfg, path, mode, mkdirs, &mut &data[..], u64::MAX) {
        Ok(v) => tool_ok(v),
        Err((_, e)) => tool_error(&e),
    })
}

fn file_stat(cfg: &Config, args: &Value) -> ArgResult<Value> {
    let path = req_str(args, "path")?;
    let want_hash = opt_bool(args, "sha256")?.unwrap_or(false);
    let p = match resolve_path(cfg, path, false) {
        Ok(p) => p,
        Err((_, e)) => return Ok(tool_error(&e)),
    };
    let md = match fs::metadata(&p) {
        Ok(md) => md,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Ok(tool_ok(json!({"path": display_path(&p), "exists": false})));
        }
        Err(e) => return Ok(tool_error(&io_ferr(e, "读取文件信息失败", &p).1)),
    };
    let kind = if md.is_dir() {
        "dir"
    } else if md.is_file() {
        "file"
    } else {
        "other"
    };
    let digest = if want_hash && md.is_file() {
        match file_hash(&p) {
            Ok(h) => Some(h),
            Err(e) => return Ok(tool_error(&io_ferr(e, "计算哈希失败", &p).1)),
        }
    } else {
        None
    };
    Ok(tool_ok(json!({
        "path": display_path(&p),
        "exists": true,
        "type": kind,
        "size": md.len(),
        "mtime": mtime_secs(&md),
        "mode": mode_str(&md),
        "readonly": md.permissions().readonly(),
        "sha256": digest,
    })))
}

fn link_sig(app: &Shared, method: &str, path: &str, mode: &str, mkdirs: bool, exp: u64) -> String {
    let msg = format!("{method}\n{path}\n{mode}\n{}\n{exp}", mkdirs as u8);
    hex(&hmac_sha256(&app.link_key, msg.as_bytes()))
}

fn file_link(app: &Shared, ctx: &Ctx, args: &Value) -> ArgResult<Value> {
    let path = req_str(args, "path")?;
    let method = opt_str(args, "method")?.unwrap_or("GET").to_ascii_uppercase();
    if method != "GET" && method != "PUT" {
        return Err((-32602, "'method' 必须是 GET(下载)或 PUT(上传)".into()));
    }
    let ttl = opt_u64(args, "expires_in")?.unwrap_or(DEFAULT_LINK_TTL).clamp(1, MAX_LINK_TTL);
    let mode = WriteMode::parse(opt_str(args, "mode")?.unwrap_or("overwrite"))
        .ok_or((-32602, "'mode' 必须是 overwrite / create / append".to_string()))?;
    let mkdirs = opt_bool(args, "mkdirs")?.unwrap_or(false);
    let Some(base) = &ctx.base_url else {
        return Ok(tool_error("file_link 仅在 HTTP 模式下可用;stdio 模式请用 file_read / file_write"));
    };
    let p = match resolve_path(&app.cfg, path, false) {
        Ok(p) => p,
        Err((_, e)) => return Ok(tool_error(&e)),
    };
    if method == "GET" && !p.is_file() {
        return Ok(tool_error(&format!("文件不存在或不是普通文件: {}", display_path(&p))));
    }
    let ps = display_path(&p);
    let exp = unix_now() + ttl;
    let (mode_s, mk) = if method == "PUT" { (mode.name(), mkdirs) } else { ("-", false) };
    let sig = link_sig(app, &method, &ps, mode_s, mk, exp);
    let mut url = format!("{base}/files?path={}&exp={exp}&sig={sig}", pct_encode(&ps));
    if method == "PUT" {
        url.push_str(&format!("&mode={mode_s}&mkdirs={}", mk as u8));
    }
    let curl = if method == "GET" {
        format!("curl -fsSL -o <本地保存路径> '{url}'")
    } else {
        format!("curl -fsS -T <本地文件> '{url}'")
    };
    Ok(tool_ok(json!({
        "url": url,
        "method": method,
        "path": ps,
        "expires_at": exp,
        "expires_in": ttl,
        "curl": curl,
    })))
}

// ---------------------------------------------------------------------------
// 工具列表(按配置生成)
// ---------------------------------------------------------------------------

fn build_tools(cfg: &Config) -> Value {
    let mut tools = vec![
        json!({
            "name": "run_command",
            "description": "在服务器上执行 shell 命令并捕获输出。shell=true(默认)时支持完整 shell 语法:管道、重定向、&&、环境变量等;shell=false 时配合 args 直接执行二进制(不经 shell)。输出超限自动截断,超时自动杀进程,客户端可通过 notifications/cancelled 取消。命令退出后若仍有后台进程占用输出(如 `server &`),短暂等待后返回 detached=true,后台进程继续运行。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "command": {"type": "string", "description": "要执行的命令行(shell=true 时为 shell 语法)"},
                    "args": {"type": "array", "items": {"type": "string"}, "description": "shell=false 时的直接执行参数"},
                    "shell": {"type": "boolean", "description": "是否经系统 shell 执行(sh -c / cmd /C)。默认 true"},
                    "cwd": {"type": "string", "description": "工作目录,默认服务器配置目录"},
                    "env": {"type": "object", "additionalProperties": {"type": "string"}, "description": "附加环境变量"},
                    "timeout_ms": {"type": "integer", "description": "超时毫秒,0=无限,默认 30000,上限 21600000"},
                    "max_output_bytes": {"type": "integer", "description": "stdout/stderr 各自捕获上限,默认 1048576"}
                },
                "required": ["command"]
            }
        }),
        json!({
            "name": "shell_open",
            "description": "启动持久化交互式 shell 会话(cwd、环境变量等状态跨次保留)。与 shell_write / shell_read 配合使用。无 PTY,交互式程序可能表现为非交互模式。空闲 30 分钟自动回收。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "shell": {"type": "string", "description": "shell 程序,如 sh/bash/zsh/fish,默认 sh(windows 为 cmd)"},
                    "cwd": {"type": "string", "description": "会话工作目录"}
                }
            }
        }),
        json!({
            "name": "shell_write",
            "description": "向会话写入输入(默认自动补换行)。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "integer", "description": "shell_open 返回的会话 ID"},
                    "input": {"type": "string", "description": "要写入的内容"},
                    "newline": {"type": "boolean", "description": "是否自动补换行,默认 true"}
                },
                "required": ["session_id", "input"]
            }
        }),
        json!({
            "name": "shell_read",
            "description": "读取会话自上次读取以来的新输出;若无输出则阻塞至 timeout_ms(0 = 等到会话退出)。truncated=true 表示还有未读输出;exited=true 表示会话已结束且输出已读完。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "integer"},
                    "timeout_ms": {"type": "integer", "description": "等待毫秒,默认 5000,0=等到退出"},
                    "max_bytes": {"type": "integer", "description": "本次最多返回字节数,默认 1048576"}
                },
                "required": ["session_id"]
            }
        }),
        json!({
            "name": "shell_close",
            "description": "关闭并杀掉会话进程树。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "integer"}
                },
                "required": ["session_id"]
            }
        }),
    ];
    if files_enabled(cfg).is_ok() {
        tools.push(json!({
            "name": "file_read",
            "description": "读取服务器上的文件。返回两块内容:第一块是元数据 JSON(size / bytes / next_offset / eof / encoding),第二块是文件内容。encoding=auto 时 UTF-8 文本按文本返回,图片(png/jpg/gif/webp)按图片返回,其余按 base64 返回。大文件用 offset + length 分块读取;更大的文件(HTTP 模式)请用 file_link 生成下载链接。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "文件路径(相对路径基于服务器工作目录)"},
                    "offset": {"type": "integer", "description": "起始字节偏移,默认 0"},
                    "length": {"type": "integer", "description": "最多读取字节数,默认 262144,上限 8388608"},
                    "encoding": {"type": "string", "enum": ["auto", "text", "base64"], "description": "默认 auto"}
                },
                "required": ["path"]
            }
        }));
        tools.push(json!({
            "name": "file_write",
            "description": "向服务器写入文件。mode=overwrite(默认,原子替换并保留原权限)/ create(文件已存在则失败)/ append(追加,可用于分块上传)。二进制内容用 encoding=base64。返回写入字节数与 SHA-256。大文件(HTTP 模式)请用 file_link 生成上传链接。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "目标路径"},
                    "content": {"type": "string", "description": "文件内容(text 原文或 base64)"},
                    "encoding": {"type": "string", "enum": ["text", "base64"], "description": "默认 text"},
                    "mode": {"type": "string", "enum": ["overwrite", "create", "append"], "description": "默认 overwrite"},
                    "mkdirs": {"type": "boolean", "description": "自动创建父目录,默认 false"}
                },
                "required": ["path", "content"]
            }
        }));
        tools.push(json!({
            "name": "file_stat",
            "description": "查询文件/目录信息(是否存在、类型、大小、修改时间、权限),可选计算 SHA-256 用于校验传输结果。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "sha256": {"type": "boolean", "description": "是否计算文件 SHA-256,默认 false"}
                },
                "required": ["path"]
            }
        }));
        if matches!(cfg.mode, Mode::Http(_)) {
            tools.push(json!({
                "name": "file_link",
                "description": "生成带签名、限时有效的 HTTP 直传链接,用于传输大文件(数据不经过模型上下文)。method=GET 下载服务器文件,method=PUT 上传到服务器。返回 url 与可直接在客户端本机执行的 curl 命令(GET: curl -o 本地路径 url;PUT: curl -T 本地文件 url)。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string", "description": "服务器上的文件路径"},
                        "method": {"type": "string", "enum": ["GET", "PUT"], "description": "GET 下载 / PUT 上传,默认 GET"},
                        "expires_in": {"type": "integer", "description": "有效期秒数,默认 600,上限 86400"},
                        "mode": {"type": "string", "enum": ["overwrite", "create", "append"], "description": "PUT 的写入方式,默认 overwrite"},
                        "mkdirs": {"type": "boolean", "description": "PUT 时自动创建父目录,默认 false"}
                    },
                    "required": ["path"]
                }
            }));
        }
    }
    json!({ "tools": tools })
}

// ---------------------------------------------------------------------------
// MCP 分发
// ---------------------------------------------------------------------------

fn initialize_result(params: &Value) -> Value {
    let client_version = params.get("protocolVersion").and_then(Value::as_str).unwrap_or("");
    let version = if PROTOCOL_VERSIONS.contains(&client_version) {
        client_version.to_string()
    } else {
        LATEST_PROTOCOL.to_string()
    };
    json!({
        "protocolVersion": version,
        "capabilities": {"tools": {"listChanged": false}},
        "serverInfo": {"name": "bolt", "version": VERSION},
        "instructions": "你是连接到 bolt 命令执行服务器的 AI。你可以用 run_command 在服务器上执行 shell 命令(支持管道、重定向、超时与取消);需要保留状态(如 cd、环境变量)时,用 shell_open 开启持久会话,配合 shell_write/shell_read 交互。传输文件用 file_read/file_write(小文件,内容经过上下文)或 file_link(大文件,生成 HTTP 直传链接后在客户端本机用 curl 传输)。注意命令与文件路径受服务器策略限制,输出可能被截断。"
    })
}

/// 执行工具调用,返回工具结果(Ok)或协议错误(Err((code, msg)))
/// killable:外部可取消句柄(注册在 inflight 表中,供 notifications/cancelled 使用);
/// 为 None 时(测试或内部调用)使用本地句柄。
fn exec_tool_call(app: &Shared, ctx: &Ctx, name: &str, args: &Value, progress: Option<&Value>, killable: Option<&Killable>) -> ArgResult<Value> {
    let local_k = Killable::default();
    let k = killable.unwrap_or(&local_k);
    let cfg = &app.cfg;
    match name {
        "run_command" => {
            let req = parse_run_params(args, cfg).map_err(|e| (-32602, e))?;
            if let Err(e) = policy_check(cfg, &req.command, req.shell) {
                return Ok(tool_error(&e));
            }
            Ok(match exec(&req, k, progress.cloned(), ctx.sink.clone()) {
                Ok(o) => run_result(&o, req.cwd.as_deref()),
                Err(e) => tool_error(&e),
            })
        }
        "shell_open" => {
            let shell = opt_str(args, "shell")?;
            let cwd = opt_str(args, "cwd")?;
            Ok(wrap(shell_open(app, &ctx.scope, shell, cwd)))
        }
        "shell_write" => {
            let id = req_u64(args, "session_id")?;
            let input = req_str(args, "input")?;
            let newline = opt_bool(args, "newline")?.unwrap_or(true);
            let s = match get_session(app, &ctx.scope, id) {
                Ok(s) => s,
                Err(e) => return Ok(tool_error(&e)),
            };
            let _u = SessionUse::new(&s);
            Ok(wrap(shell_write(cfg, &s, input, newline)))
        }
        "shell_read" => {
            let id = req_u64(args, "session_id")?;
            let timeout_ms = opt_u64(args, "timeout_ms")?.unwrap_or(5000);
            let max_bytes = opt_u64(args, "max_bytes")?.map(|n| n as usize).unwrap_or(DEFAULT_MAX_OUTPUT);
            let s = match get_session(app, &ctx.scope, id) {
                Ok(s) => s,
                Err(e) => return Ok(tool_error(&e)),
            };
            let _u = SessionUse::new(&s);
            Ok(tool_ok(shell_read(&s, timeout_ms, max_bytes, k)))
        }
        "shell_close" => {
            let id = req_u64(args, "session_id")?;
            Ok(wrap(shell_close(app, &ctx.scope, id)))
        }
        "file_read" => file_read(cfg, args),
        "file_write" => file_write(cfg, args),
        "file_stat" => file_stat(cfg, args),
        "file_link" => file_link(app, ctx, args),
        _ => Err((-32602, format!("未知工具: {name}"))),
    }
}

fn call_response(id: &Value, r: std::thread::Result<ArgResult<Value>>) -> Value {
    match r {
        Ok(Ok(v)) => json!({"jsonrpc": "2.0", "id": id, "result": v}),
        Ok(Err((code, msg))) => rpc_error(id, code, &msg),
        Err(_) => rpc_error(id, -32603, "internal error"),
    }
}

// 处理 messages,返回需要发送的 JSON-RPC 响应(通知/异步工具调用返回 None)
fn process_message(v: &Value, app: &Shared, ctx: &Ctx, async_exec: bool) -> Option<Value> {
    let obj = match v.as_object() {
        Some(o) => o,
        None => return Some(rpc_error(&Value::Null, -32600, "invalid request")),
    };
    let method = match obj.get("method").and_then(Value::as_str) {
        Some(m) => m,
        None => return Some(rpc_error(obj.get("id").unwrap_or(&Value::Null), -32600, "invalid request")),
    };
    let params = obj.get("params").cloned().unwrap_or_else(|| json!({}));
    let id = obj.get("id").cloned();

    if id.is_none() {
        // 通知
        match method {
            "notifications/initialized" => {}
            "notifications/cancelled" => {
                if let Some(rid) = params.get("requestId") {
                    let key = inflight_key(&ctx.scope, rid);
                    if let Some(k) = app.inflight.lock().unwrap().get(&key).cloned() {
                        k.kill(true);
                    }
                }
            }
            // 仅 stdio 的拉起方可以让服务器退出;HTTP 客户端不能关停整个服务
            "notifications/exit" if ctx.scope == STDIO_SCOPE => {
                app.exit_flag.store(true, Ordering::SeqCst);
            }
            _ => {}
        }
        return None;
    }

    let id = id.unwrap();
    let resp = match method {
        "initialize" => json!({"jsonrpc": "2.0", "id": id, "result": initialize_result(&params)}),
        "ping" => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
        "tools/list" => json!({"jsonrpc": "2.0", "id": id, "result": app.tools}),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("").to_string();
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            let progress = params.get("_meta").and_then(|m| m.get("progressToken")).cloned();
            let Some(slot) = CallSlot::acquire(app) else {
                let msg = format!("服务器繁忙:同时进行的工具调用已达上限 {MAX_CONCURRENT_CALLS},请稍后重试");
                return Some(json!({"jsonrpc": "2.0", "id": id, "result": tool_error(&msg)}));
            };
            let k = register_inflight(app, &ctx.scope, &id);
            if async_exec {
                // stdio 模式:worker 线程执行,完成后经 sink 发响应(不阻塞主循环)
                let (app2, ctx2, id2, k2) = (app.clone(), ctx.clone(), id.clone(), k.clone());
                let spawned = thread::Builder::new().name("bolt-tool".into()).spawn(move || {
                    let _slot = slot;
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        exec_tool_call(&app2, &ctx2, &name, &args, progress.as_ref(), Some(&k2))
                    }));
                    unregister_inflight(&app2, &ctx2.scope, &id2, &k2);
                    ctx2.sink.send(&call_response(&id2, r).to_string());
                });
                if spawned.is_err() {
                    unregister_inflight(app, &ctx.scope, &id, &k);
                    return Some(rpc_error(&id, -32603, "无法创建工作线程"));
                }
                return None;
            }
            let _slot = slot;
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                exec_tool_call(app, ctx, &name, &args, progress.as_ref(), Some(&k))
            }));
            unregister_inflight(app, &ctx.scope, &id, &k);
            call_response(&id, r)
        }
        "shutdown" => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
        _ => rpc_error(&id, -32601, &format!("method not found: {method}")),
    };
    Some(resp)
}

// ---------------------------------------------------------------------------
// 客户端作用域(HTTP 的 Mcp-Session-Id)
// ---------------------------------------------------------------------------

/// 新建 MCP 会话;超过上限时淘汰最久未活动的会话
fn create_mcp_session(app: &Shared) -> String {
    let id = random_hex(16);
    let evicted = {
        let mut m = app.mcp_sessions.lock().unwrap();
        let evicted = if m.len() >= MAX_MCP_SESSIONS {
            let oldest = m.iter().min_by_key(|(_, t)| **t).map(|(k, _)| k.clone());
            oldest.inspect(|k| {
                m.remove(k);
            })
        } else {
            None
        };
        m.insert(id.clone(), Instant::now());
        evicted
    };
    if let Some(old) = evicted {
        cleanup_scope(app, &old);
    }
    id
}

fn touch_mcp_session(app: &Shared, id: &str) -> bool {
    match app.mcp_sessions.lock().unwrap().get_mut(id) {
        Some(t) => {
            *t = Instant::now();
            true
        }
        None => false,
    }
}

fn terminate_mcp_session(app: &Shared, id: &str) -> bool {
    let existed = app.mcp_sessions.lock().unwrap().remove(id).is_some();
    if existed {
        cleanup_scope(app, id);
    }
    existed
}

/// 释放某个客户端作用域的全部资源:进行中的调用、shell 会话、GET 流
fn cleanup_scope(app: &Shared, scope: &str) {
    let prefix = format!("{scope}\n");
    let ks: Vec<Arc<Killable>> = app
        .inflight
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .map(|(_, v)| v.clone())
        .collect();
    for k in ks {
        k.kill(true);
    }
    let ss: Vec<Arc<Session>> = {
        let mut m = app.sessions.lock().unwrap();
        let ids: Vec<u64> = m.iter().filter(|(_, s)| s.owner == scope).map(|(id, _)| *id).collect();
        ids.iter().filter_map(|id| m.remove(id)).collect()
    };
    for s in ss {
        close_session(&s);
    }
    app.hub.drop_scope(scope);
}

/// 后台回收:空闲的 shell 会话与过期的 MCP 会话
fn janitor_loop(app: Shared) {
    loop {
        thread::sleep(JANITOR_INTERVAL);
        if app.exit_flag.load(Ordering::SeqCst) {
            return;
        }
        let stale: Vec<Arc<Session>> = {
            let mut m = app.sessions.lock().unwrap();
            let ids: Vec<u64> = m
                .iter()
                .filter(|(_, s)| s.active.load(Ordering::SeqCst) == 0 && s.last_used.lock().unwrap().elapsed() > SESSION_IDLE)
                .map(|(id, _)| *id)
                .collect();
            ids.iter().filter_map(|id| m.remove(id)).collect()
        };
        for s in stale {
            close_session(&s);
        }
        let expired: Vec<String> = {
            let mut m = app.mcp_sessions.lock().unwrap();
            let ids: Vec<String> = m.iter().filter(|(_, t)| t.elapsed() > MCP_SESSION_IDLE).map(|(k, _)| k.clone()).collect();
            for k in &ids {
                m.remove(k);
            }
            ids
        };
        for s in expired {
            cleanup_scope(&app, &s);
        }
    }
}

// ---------------------------------------------------------------------------
// stdio 传输
// ---------------------------------------------------------------------------

/// 读取一行(以 \n 结尾,不含换行),上限 cap 字节;返回 false 表示 EOF
fn read_line_capped<R: BufRead>(r: &mut R, cap: usize, buf: &mut Vec<u8>) -> io::Result<bool> {
    loop {
        let (newline_at, n) = {
            let available = r.fill_buf()?;
            if available.is_empty() {
                return Ok(!buf.is_empty());
            }
            let room = cap.saturating_sub(buf.len());
            if room == 0 {
                return Ok(true); // 超限,由调用方报 parse error
            }
            let upto = available.len().min(room);
            let nl = available[..upto].iter().position(|&b| b == b'\n');
            match nl {
                Some(i) => {
                    buf.extend_from_slice(&available[..i]);
                    (true, i + 1)
                }
                None => {
                    buf.extend_from_slice(&available[..upto]);
                    (false, upto)
                }
            }
        };
        r.consume(n);
        if newline_at {
            return Ok(true);
        }
    }
}

fn run_stdio(app: Shared) -> io::Result<()> {
    let ctx = Ctx {
        scope: STDIO_SCOPE.to_string(),
        sink: Sink::Stdio(app.stdout.clone()),
        base_url: None,
    };
    let stdin = io::stdin();
    let mut reader = BufReader::with_capacity(64 * 1024, stdin);
    let mut buf: Vec<u8> = Vec::with_capacity(512);
    loop {
        // 顶部检查退出标志:notifications/exit 处理后立即退出(信号由信号线程直接清理退出)
        if app.exit_flag.load(Ordering::SeqCst) {
            break;
        }
        buf.clear();
        match read_line_capped(&mut reader, MAX_LINE_BYTES, &mut buf) {
            Ok(true) => {}
            Ok(false) => break, // EOF:客户端关闭 stdin
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                eprintln!("[bolt] stdin 错误: {e}");
                break;
            }
        }
        // 去掉尾部 \r
        let line = match buf.last() {
            Some(b'\r') => &buf[..buf.len() - 1],
            _ => &buf[..],
        };
        if line.is_empty() {
            continue;
        }
        let v = match serde_json::from_slice::<Value>(line) {
            Ok(v) => v,
            Err(_) => {
                ctx.sink.send(PARSE_ERROR);
                continue;
            }
        };
        if let Some(resp) = process_message(&v, &app, &ctx, true) {
            ctx.sink.send(&resp.to_string());
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Streamable HTTP 传输
// ---------------------------------------------------------------------------

struct ReqHead {
    method: String,
    path: String,
    query: String,
    conn_close: bool,
    headers: HashMap<String, String>,
}

fn read_http_head<R: BufRead>(r: &mut R) -> io::Result<Option<Vec<u8>>> {
    let mut buf = Vec::with_capacity(512);
    loop {
        if buf.len() > MAX_HTTP_HEAD {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "header too large"));
        }
        let n = r.read_until(b'\n', &mut buf)?;
        if n == 0 {
            return Ok(if buf.is_empty() { None } else { Some(buf) });
        }
        // 空行结束头部(\r\n\r\n 或 \n\n)
        if buf.ends_with(b"\n\n") || buf.ends_with(b"\r\n\r\n") {
            return Ok(Some(buf));
        }
    }
}

fn parse_http_head(buf: &[u8]) -> Result<ReqHead, ()> {
    let s = std::str::from_utf8(buf).map_err(|_| ())?;
    let mut lines = s.lines();
    let req_line = lines.next().ok_or(())?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next().ok_or(())?.to_string();
    let raw_path = parts.next().ok_or(())?;
    let (path, query) = raw_path.split_once('?').unwrap_or((raw_path, ""));
    let mut headers: HashMap<String, String> = HashMap::new();
    let mut conn_close = false;
    for line in lines {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if key == "connection" && val.eq_ignore_ascii_case("close") {
                conn_close = true;
            }
            // 同名头合并(RFC 9110)
            match headers.get_mut(&key) {
                Some(old) => {
                    old.push_str(", ");
                    old.push_str(&val);
                }
                None => {
                    headers.insert(key, val);
                }
            }
        }
    }
    Ok(ReqHead {
        method,
        path: path.to_string(),
        query: query.to_string(),
        conn_close,
        headers,
    })
}

enum BodyKind {
    Len(u64),
    Chunked,
}

/// 请求体长度:Transfer-Encoding: chunked 优先;无长度信息视为空 body
fn body_kind(req: &ReqHead) -> Result<BodyKind, ()> {
    if let Some(te) = req.headers.get("transfer-encoding") {
        if te.to_ascii_lowercase().contains("chunked") {
            return Ok(BodyKind::Chunked);
        }
    }
    match req.headers.get("content-length") {
        Some(v) => v.trim().parse().map(BodyKind::Len).map_err(|_| ()),
        None => Ok(BodyKind::Len(0)),
    }
}

/// 请求体读取器:支持 Content-Length 与 chunked,超过 limit 报错
struct BodyReader<'a, R: BufRead> {
    r: &'a mut R,
    chunked: bool,
    remaining: u64,
    done: bool,
    total: u64,
    limit: u64,
}

impl<'a, R: BufRead> BodyReader<'a, R> {
    fn new(r: &'a mut R, kind: BodyKind, limit: u64) -> Self {
        match kind {
            BodyKind::Len(n) => BodyReader { r, chunked: false, remaining: n, done: n == 0, total: 0, limit },
            BodyKind::Chunked => BodyReader { r, chunked: true, remaining: 0, done: false, total: 0, limit },
        }
    }

    fn read_line(&mut self) -> io::Result<String> {
        let mut line = Vec::new();
        (&mut *self.r).take(4096).read_until(b'\n', &mut line)?;
        if !line.ends_with(b"\n") {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "chunk 格式非法"));
        }
        Ok(String::from_utf8_lossy(&line).trim().to_string())
    }
}

impl<R: BufRead> Read for BodyReader<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.done || buf.is_empty() {
            return Ok(0);
        }
        if self.chunked && self.remaining == 0 {
            let line = self.read_line()?;
            let size_s = line.split(';').next().unwrap_or("").trim();
            let size = u64::from_str_radix(size_s, 16)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "chunk 长度非法"))?;
            if size == 0 {
                // 跳过 trailer 直到空行
                while !self.read_line()?.is_empty() {}
                self.done = true;
                return Ok(0);
            }
            self.remaining = size;
        }
        let want = (buf.len() as u64).min(self.remaining) as usize;
        let n = self.r.read(&mut buf[..want])?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "请求体提前结束"));
        }
        self.remaining -= n as u64;
        self.total += n as u64;
        if self.total > self.limit {
            return Err(io::Error::other(TOO_LARGE));
        }
        if self.remaining == 0 {
            if self.chunked {
                if !self.read_line()?.is_empty() {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "chunk 结尾缺少 CRLF"));
                }
            } else {
                self.done = true;
            }
        }
        Ok(n)
    }
}

fn origin_allowed(cfg: &Config, origin: &str) -> bool {
    if cfg.allow_origins.iter().any(|o| origin == o || origin.starts_with(&format!("{o}:"))) {
        return true;
    }
    let host = origin
        .split("://")
        .nth(1)
        .unwrap_or(origin)
        .split(':')
        .next()
        .unwrap_or("");
    host == "localhost" || host == "127.0.0.1" || host == "[::1]"
}

/// 客户端视角的服务器地址(file_link 用),支持反向代理的 X-Forwarded-Proto / X-Forwarded-Host
fn request_base_url(req: &ReqHead) -> Option<String> {
    let first = |k: &str| req.headers.get(k).map(|v| v.split(',').next().unwrap_or("").trim().to_string());
    let host = first("x-forwarded-host").filter(|h| !h.is_empty()).or_else(|| first("host"))?;
    let proto = first("x-forwarded-proto").filter(|p| p == "https" || p == "http").unwrap_or_else(|| "http".into());
    Some(format!("{proto}://{host}"))
}

const CORS: &str = "Access-Control-Allow-Origin: *\r\nAccess-Control-Expose-Headers: Mcp-Session-Id\r\n";

fn status_line(code: u16) -> &'static str {
    match code {
        200 => "200 OK",
        201 => "201 Created",
        202 => "202 Accepted",
        206 => "206 Partial Content",
        400 => "400 Bad Request",
        401 => "401 Unauthorized",
        403 => "403 Forbidden",
        404 => "404 Not Found",
        405 => "405 Method Not Allowed",
        409 => "409 Conflict",
        413 => "413 Payload Too Large",
        416 => "416 Range Not Satisfiable",
        431 => "431 Request Header Fields Too Large",
        503 => "503 Service Unavailable",
        _ => "500 Internal Server Error",
    }
}

fn respond(w: &mut impl Write, status: &str, ctype: &str, extra: &str, body: &[u8]) -> io::Result<()> {
    write!(
        w,
        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n{CORS}{extra}\r\n",
        body.len()
    )?;
    w.write_all(body)?;
    w.flush()
}

fn respond_plain(w: &mut impl Write, status: &str, body: &[u8]) -> io::Result<()> {
    respond(w, status, "text/plain; charset=utf-8", "", body)
}

fn respond_json(w: &mut impl Write, status: &str, extra: &str, body: &str) -> io::Result<()> {
    respond(w, status, "application/json; charset=utf-8", extra, body.as_bytes())
}

fn respond_err(w: &mut impl Write, code: u16, msg: &str) -> io::Result<()> {
    respond_json(w, status_line(code), "", &json!({"error": msg}).to_string())
}

fn respond_options(w: &mut impl Write) -> io::Result<()> {
    write!(
        w,
        "HTTP/1.1 204 No Content\r\n{CORS}Access-Control-Allow-Methods: GET, HEAD, POST, PUT, DELETE, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type, Authorization, Accept, Range, Mcp-Session-Id, Mcp-Protocol-Version, Last-Event-ID\r\nAccess-Control-Max-Age: 86400\r\nConnection: keep-alive\r\n\r\n"
    )?;
    w.flush()
}

fn respond_401(w: &mut impl Write) -> io::Result<()> {
    write!(
        w,
        "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer\r\nContent-Length: 0\r\nConnection: close\r\n{CORS}\r\n"
    )?;
    w.flush()
}

fn write_sse_head(w: &mut impl Write, extra: &str, keep_alive: bool) -> io::Result<()> {
    let conn = if keep_alive { "keep-alive" } else { "close" };
    write!(
        w,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-cache\r\nConnection: {conn}\r\n{CORS}{extra}\r\n"
    )?;
    w.flush()
}

fn write_sse_data(w: &mut impl Write, data: &str) -> io::Result<()> {
    write!(w, "event: message\r\ndata: {data}\r\n\r\n")?;
    w.flush()
}

/// 请求带 Expect: 100-continue 时先回 100 Continue;返回 false 表示写入失败
fn send_continue(req: &ReqHead, w: &mut impl Write) -> bool {
    let expects = req
        .headers
        .get("expect")
        .map(|e| e.eq_ignore_ascii_case("100-continue"))
        .unwrap_or(false);
    !expects || w.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").and_then(|_| w.flush()).is_ok()
}

/// GET:长连接 SSE 流,接收本作用域的服务器通知,10s 心跳保活
fn sse_stream(w: &mut impl Write, app: &Shared, scope: &str) {
    if write_sse_head(w, "", true).is_err() {
        return;
    }
    let (tx, rx) = mpsc::channel::<String>();
    let id = app.hub.add(scope, tx);
    loop {
        match rx.recv_timeout(SSE_HEARTBEAT) {
            Ok(msg) => {
                if write_sse_data(w, &msg).is_err() {
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if w.write_all(b": ping\r\n\r\n").and_then(|_| w.flush()).is_err() {
                    break;
                }
                if scope != ANON_SCOPE {
                    touch_mcp_session(app, scope); // 有活跃流的会话不过期
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    app.hub.remove(id);
}

/// /mcp:返回是否可以继续复用连接
fn handle_mcp<R: BufRead, W: Write>(req: &ReqHead, reader: &mut R, w: &mut W, app: &Shared) -> bool {
    let sid_hdr = req.headers.get("mcp-session-id").cloned();
    if let Some(s) = &sid_hdr {
        if !touch_mcp_session(app, s) {
            // 规范:未知/过期的会话 ID 返回 404,客户端应重新 initialize
            let e = rpc_error(&Value::Null, -32001, "会话不存在或已过期,请重新 initialize");
            let _ = respond_json(w, "404 Not Found", "", &e.to_string());
            return false;
        }
    }
    match req.method.as_str() {
        "GET" => {
            let scope = sid_hdr.unwrap_or_else(|| ANON_SCOPE.to_string());
            sse_stream(w, app, &scope);
            false
        }
        "DELETE" => {
            match sid_hdr {
                Some(s) => {
                    terminate_mcp_session(app, &s);
                    let _ = respond_plain(w, "200 OK", b"");
                }
                None => {
                    let _ = respond_plain(w, "400 Bad Request", b"missing Mcp-Session-Id");
                }
            }
            false
        }
        "POST" => {
            let kind = match body_kind(req) {
                Ok(k) => k,
                Err(_) => {
                    let _ = respond_plain(w, "400 Bad Request", b"bad content-length");
                    return false;
                }
            };
            if let BodyKind::Len(n) = kind {
                if n > MAX_HTTP_BODY as u64 {
                    let _ = respond_plain(w, "413 Payload Too Large", b"body too large");
                    return false;
                }
            }
            // curl 等客户端发送较大 body 前会等 100 Continue,不回应会白等约 1 秒
            if !send_continue(req, w) {
                return false;
            }
            let mut body = Vec::new();
            if let Err(e) = BodyReader::new(reader, kind, MAX_HTTP_BODY as u64).read_to_end(&mut body) {
                if is_too_large(&e) {
                    let _ = respond_plain(w, "413 Payload Too Large", b"body too large");
                }
                return false;
            }
            let v: Value = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(_) => {
                    let e = rpc_error(&Value::Null, -32700, "parse error");
                    let _ = respond_json(w, "400 Bad Request", "", &e.to_string());
                    return false;
                }
            };
            if !v.is_object() {
                let e = rpc_error(&Value::Null, -32600, "invalid request");
                let _ = respond_json(w, "400 Bad Request", "", &e.to_string());
                return false;
            }
            let method = v.get("method").and_then(Value::as_str).unwrap_or("");
            let has_id = v.get("id").is_some();
            let is_call = method == "tools/call" && has_id;
            let mut extra = String::new();
            let scope = match sid_hdr {
                Some(s) => s,
                None if method == "initialize" && has_id => {
                    let s = create_mcp_session(app);
                    extra = format!("Mcp-Session-Id: {s}\r\n");
                    s
                }
                None => ANON_SCOPE.to_string(),
            };
            let base_url = request_base_url(req);
            let wants_sse = req
                .headers
                .get("accept")
                .map(|a| a.contains("text/event-stream"))
                .unwrap_or(false);
            if wants_sse && is_call {
                // 工具调用走 SSE:先推送本次调用的进度通知,最后推送结果,然后关闭流
                let (tx, rx) = mpsc::channel::<String>();
                let ctx = Ctx { scope, sink: Sink::Chan(tx), base_url };
                let app2 = app.clone();
                let spawned = thread::Builder::new().name("bolt-call".into()).spawn(move || {
                    if let Some(r) = process_message(&v, &app2, &ctx, false) {
                        ctx.sink.send(&r.to_string());
                    }
                });
                if spawned.is_err() {
                    let _ = respond_plain(w, "503 Service Unavailable", b"cannot spawn worker");
                    return false;
                }
                if write_sse_head(w, &extra, false).is_err() {
                    return false;
                }
                // 客户端断开不视为取消(规范),工具继续执行,结果丢弃
                for msg in rx {
                    if write_sse_data(w, &msg).is_err() {
                        break;
                    }
                }
                return false;
            }
            let ctx = Ctx {
                scope: scope.clone(),
                sink: Sink::Hub(app.hub.clone(), scope),
                base_url,
            };
            match process_message(&v, app, &ctx, false) {
                Some(resp) => {
                    let s = resp.to_string();
                    if wants_sse {
                        let _ = write_sse_head(w, &extra, false).and_then(|_| write_sse_data(w, &s));
                        return false; // 规范:响应后关闭 SSE 流
                    }
                    let _ = respond_json(w, "200 OK", &extra, &s);
                }
                None => {
                    // 通知 → 202 Accepted,无 body
                    let _ = respond(w, "202 Accepted", "text/plain; charset=utf-8", &extra, b"");
                }
            }
            true
        }
        _ => {
            let _ = respond_plain(w, "405 Method Not Allowed", b"method not allowed");
            false
        }
    }
}

/// 解析单区间 Range: bytes=a-b / bytes=a- / bytes=-n;返回 [start, end)
fn parse_range(h: &str, size: u64) -> Option<(u64, u64)> {
    let spec = h.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (a, b) = spec.split_once('-')?;
    let (a, b) = (a.trim(), b.trim());
    if a.is_empty() {
        let n: u64 = b.parse().ok()?;
        if n == 0 || size == 0 {
            return None;
        }
        return Some((size - n.min(size), size));
    }
    let s: u64 = a.parse().ok()?;
    if s >= size {
        return None;
    }
    let e = if b.is_empty() { size } else { b.parse::<u64>().ok()?.min(size - 1) + 1 };
    if e <= s {
        None
    } else {
        Some((s, e))
    }
}

/// /files:GET/HEAD 下载,PUT 上传。signed=true 表示凭 file_link 签名访问(已跳过 Bearer 校验)
fn handle_files<R: BufRead, W: Write>(req: &ReqHead, reader: &mut R, w: &mut W, app: &Shared, signed: bool) -> bool {
    let q = parse_query(&req.query);
    let Some(path) = q.get("path").filter(|p| !p.is_empty()) else {
        let _ = respond_err(w, 400, "缺少 path 参数");
        return false;
    };
    let method = req.method.as_str();
    let mode_s = q.get("mode").map(String::as_str).unwrap_or("overwrite");
    let mkdirs = matches!(q.get("mkdirs").map(String::as_str), Some("1") | Some("true"));
    if signed {
        let exp: u64 = q.get("exp").and_then(|e| e.parse().ok()).unwrap_or(0);
        if unix_now() > exp {
            let _ = respond_err(w, 403, "链接已过期");
            return false;
        }
        let sig_method = if method == "HEAD" { "GET" } else { method };
        let (m, k) = if sig_method == "PUT" { (mode_s, mkdirs) } else { ("-", false) };
        let expected = link_sig(app, sig_method, path, m, k, exp);
        let got = q.get("sig").map(String::as_str).unwrap_or("");
        if !ct_eq(expected.as_bytes(), got.as_bytes()) {
            let _ = respond_err(w, 403, "签名无效");
            return false;
        }
    }
    let cfg = &app.cfg;
    match method {
        "GET" | "HEAD" => {
            let p = match resolve_path(cfg, path, false) {
                Ok(p) => p,
                Err((s, m)) => {
                    let _ = respond_err(w, s, &m);
                    return true;
                }
            };
            let md = match fs::metadata(&p) {
                Ok(md) if md.is_file() => md,
                Ok(_) => {
                    let _ = respond_err(w, 400, "不是普通文件");
                    return true;
                }
                Err(e) => {
                    let (s, m) = io_ferr(e, "读取文件信息失败", &p);
                    let _ = respond_err(w, s, &m);
                    return true;
                }
            };
            let size = md.len();
            let (start, end, partial) = match req.headers.get("range") {
                Some(r) => match parse_range(r, size) {
                    Some((a, b)) => (a, b, true),
                    None => {
                        let extra = format!("Content-Range: bytes */{size}\r\n");
                        let _ = respond(w, "416 Range Not Satisfiable", "text/plain; charset=utf-8", &extra, b"");
                        return true;
                    }
                },
                None => (0, size, false),
            };
            let mut f = match File::open(&p).and_then(|mut f| f.seek(SeekFrom::Start(start)).map(|_| f)) {
                Ok(f) => f,
                Err(e) => {
                    let (s, m) = io_ferr(e, "打开文件失败", &p);
                    let _ = respond_err(w, s, &m);
                    return true;
                }
            };
            let name = p.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
            let status = if partial { "206 Partial Content" } else { "200 OK" };
            let range_hdr = if partial {
                format!("Content-Range: bytes {start}-{}/{size}\r\n", end - 1)
            } else {
                String::new()
            };
            let head = write!(
                w,
                "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nContent-Disposition: attachment; filename*=UTF-8''{}\r\n{range_hdr}Connection: keep-alive\r\n{CORS}\r\n",
                end - start,
                pct_encode(&name)
            );
            if head.is_err() {
                return false;
            }
            if method == "GET" && io::copy(&mut (&mut f).take(end - start), w).is_err() {
                return false;
            }
            w.flush().is_ok()
        }
        "PUT" => {
            let Some(mode) = WriteMode::parse(mode_s) else {
                let _ = respond_err(w, 400, "mode 必须是 overwrite / create / append");
                return false;
            };
            let kind = match body_kind(req) {
                Ok(k) => k,
                Err(_) => {
                    let _ = respond_err(w, 400, "Content-Length 非法");
                    return false;
                }
            };
            if let BodyKind::Len(n) = kind {
                if n > cfg.max_upload {
                    let _ = respond_err(w, 413, &format!("{TOO_LARGE}({} 字节)", cfg.max_upload));
                    return false;
                }
            }
            // 先校验路径再接收数据,避免白传
            if let Err((s, m)) = resolve_path(cfg, path, false) {
                let _ = respond_err(w, s, &m);
                return false;
            }
            if !send_continue(req, w) {
                return false;
            }
            let mut body = BodyReader::new(reader, kind, cfg.max_upload);
            match write_file(cfg, path, mode, mkdirs, &mut body, cfg.max_upload) {
                Ok(info) => {
                    let code = if info["created"] == true { 201 } else { 200 };
                    let complete = body.done;
                    let _ = respond_json(w, status_line(code), "", &info.to_string());
                    complete
                }
                Err((s, m)) => {
                    let _ = respond_err(w, s, &m);
                    false
                }
            }
        }
        _ => {
            let _ = respond_err(w, 405, "仅支持 GET / HEAD / PUT");
            false
        }
    }
}

fn conn_loop(stream: TcpStream, app: Shared) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(120)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let reader_stream = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let mut reader = BufReader::with_capacity(64 * 1024, reader_stream);
    let mut writer = BufWriter::with_capacity(64 * 1024, stream);

    loop {
        let head = match read_http_head(&mut reader) {
            Ok(Some(h)) => h,
            Ok(None) => return, // 客户端关闭
            Err(e) => {
                if e.kind() == io::ErrorKind::InvalidData {
                    let _ = respond_plain(&mut writer, status_line(431), b"header too large");
                }
                return;
            }
        };
        let req = match parse_http_head(&head) {
            Ok(r) => r,
            Err(_) => {
                let _ = respond_plain(&mut writer, "400 Bad Request", b"bad request");
                return;
            }
        };
        if req.method == "OPTIONS" {
            let _ = respond_options(&mut writer);
            continue;
        }
        // 以下错误都在读取 body 之前返回,直接关闭连接,避免把未读的 body 当成下一个请求
        // 防 DNS rebinding:校验 Origin(规范 MUST)
        if let Some(origin) = req.headers.get("origin") {
            if !origin_allowed(&app.cfg, origin) {
                let _ = respond_plain(&mut writer, "403 Forbidden", b"origin not allowed");
                return;
            }
        }
        let signed = req.path == "/files" && parse_query(&req.query).contains_key("sig");
        if !signed {
            if let Some(expected) = &app.auth {
                let ok = req
                    .headers
                    .get("authorization")
                    .map(|a| ct_eq(a.as_bytes(), expected))
                    .unwrap_or(false);
                if !ok {
                    let _ = respond_401(&mut writer);
                    return;
                }
            }
        }
        let keep = match req.path.as_str() {
            "/mcp" => handle_mcp(&req, &mut reader, &mut writer, &app),
            "/files" => handle_files(&req, &mut reader, &mut writer, &app, signed),
            _ => {
                let _ = respond_plain(&mut writer, "404 Not Found", b"not found");
                false
            }
        };
        if !keep || req.conn_close {
            return;
        }
    }
}

/// HTTP 连接名额(RAII 归还)
struct ConnGuard(Shared);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.active_conns.fetch_sub(1, Ordering::SeqCst);
    }
}

fn spawn_conn(mut s: TcpStream, app: &Shared) {
    let _ = s.set_nodelay(true);
    if app.active_conns.fetch_add(1, Ordering::SeqCst) >= MAX_HTTP_CONNS {
        app.active_conns.fetch_sub(1, Ordering::SeqCst);
        let _ = s.set_write_timeout(Some(Duration::from_secs(1)));
        let _ = s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        return;
    }
    let guard = ConnGuard(app.clone());
    let app2 = app.clone();
    // spawn 失败时闭包(连同 guard)被丢弃,名额自动归还
    let _ = thread::Builder::new().name("bolt-http".into()).spawn(move || {
        let _g = guard;
        conn_loop(s, app2)
    });
}

#[cfg(unix)]
fn run_http(addr: &str, app: Shared) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let listener = TcpListener::bind(addr)?;
    eprintln!("[bolt] {VERSION} 监听 http://{addr}/mcp (Streamable HTTP)");
    log_policy(&app, addr);
    let fd = listener.as_raw_fd();
    let mut pollfd = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        if app.exit_flag.load(Ordering::SeqCst) {
            break;
        }
        let r = unsafe { libc::poll(&mut pollfd, 1, 200) };
        if r > 0 {
            match listener.accept() {
                Ok((s, _)) => spawn_conn(s, &app),
                Err(e) => eprintln!("[bolt] accept 错误: {e}"),
            }
        } else if r < 0 {
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::Interrupted {
                eprintln!("[bolt] poll 错误: {err}");
                break;
            }
        }
    }
    Ok(())
}

#[cfg(windows)]
fn run_http(addr: &str, app: Shared) -> io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    // 非阻塞 accept + 短暂休眠,以便检查退出标志
    listener.set_nonblocking(true)?;
    eprintln!("[bolt] {VERSION} 监听 http://{addr}/mcp (Streamable HTTP)");
    log_policy(&app, addr);
    loop {
        if app.exit_flag.load(Ordering::SeqCst) {
            break;
        }
        match listener.accept() {
            Ok((s, _)) => {
                let _ = s.set_nonblocking(false);
                spawn_conn(s, &app);
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(50)),
            Err(e) => {
                eprintln!("[bolt] accept 错误: {e}");
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
    Ok(())
}

fn log_policy(app: &Shared, addr: &str) {
    let cfg = &app.cfg;
    if cfg.token.is_some() {
        eprintln!("[bolt] 认证: Bearer Token 已启用");
    } else if !(addr.starts_with("127.") || addr.starts_with("localhost") || addr.starts_with("[::1]")) {
        eprintln!("[bolt] 警告: 监听非本机地址但未设置 --token,任何人都可以执行命令!");
    }
    if !cfg.allow.is_empty() {
        eprintln!("[bolt] 白名单: {}", cfg.allow.join(", "));
    }
    if !cfg.deny.is_empty() {
        eprintln!("[bolt] 黑名单: {}", cfg.deny.join(", "));
    }
    match files_enabled(cfg) {
        Err(_) => eprintln!("[bolt] 文件功能: 已禁用(配置了白名单但未设置 --file-root)"),
        Ok(()) if cfg.file_roots.is_empty() => eprintln!("[bolt] 文件功能: 不限目录"),
        Ok(()) => {
            let roots: Vec<String> = cfg.file_roots.iter().map(|p| display_path(p)).collect();
            eprintln!("[bolt] 文件功能: 限于 {}", roots.join(", "));
        }
    }
}

// ---------------------------------------------------------------------------
// 信号与清理
// ---------------------------------------------------------------------------

/// SIGINT/SIGTERM:清理全部子进程后直接退出(stdio 模式下主线程可能阻塞在读 stdin)
#[cfg(unix)]
fn install_signal_handler(app: Shared) {
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        thread::spawn(move || {
            let mut sig: libc::c_int = 0;
            libc::sigwait(&set, &mut sig);
            app.exit_flag.store(true, Ordering::SeqCst);
            eprintln!("[bolt] 收到信号 {sig},正在清理并退出…");
            shutdown_cleanup(&app);
            std::process::exit(0);
        });
    }
}

#[cfg(windows)]
static CTRL_APP: OnceLock<Shared> = OnceLock::new();

#[cfg(windows)]
unsafe extern "system" fn ctrl_handler(_ctrl_type: u32) -> i32 {
    if let Some(app) = CTRL_APP.get() {
        app.exit_flag.store(true, Ordering::SeqCst);
        eprintln!("[bolt] 收到控制台中断,正在清理并退出…");
        shutdown_cleanup(app);
    }
    std::process::exit(0)
}

/// Ctrl+C / Ctrl+Break / 关闭控制台:清理全部子进程后退出
#[cfg(windows)]
fn install_signal_handler(app: Shared) {
    let _ = CTRL_APP.set(app);
    unsafe {
        win::SetConsoleCtrlHandler(Some(ctrl_handler), 1);
    }
}

/// 退出前杀掉所有进行中的命令与会话,避免孤儿进程
fn shutdown_cleanup(app: &Shared) {
    let inflight: Vec<Arc<Killable>> = app.inflight.lock().unwrap().values().cloned().collect();
    for k in inflight {
        k.kill(true);
    }
    let sessions: Vec<Arc<Session>> = app.sessions.lock().unwrap().drain().map(|(_, s)| s).collect();
    for s in sessions {
        close_session(&s);
    }
}

// ---------------------------------------------------------------------------
// 入口
// ---------------------------------------------------------------------------

fn main() {
    let Some(cfg) = parse_args() else {
        print_help();
        return;
    };
    let app = Arc::new(App::new(cfg));
    install_signal_handler(app.clone());
    {
        let app2 = app.clone();
        thread::Builder::new()
            .name("bolt-janitor".into())
            .spawn(move || janitor_loop(app2))
            .expect("无法启动回收线程");
    }
    let res = match &app.cfg.mode {
        Mode::Stdio => run_stdio(app.clone()),
        Mode::Http(addr) => run_http(addr, app.clone()),
    };
    if let Err(e) = res {
        eprintln!("[bolt] 致命错误: {e}");
    }
    shutdown_cleanup(&app);
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx(scope: &str) -> Ctx {
        Ctx {
            scope: scope.into(),
            sink: Sink::Null,
            base_url: Some("http://h".into()),
        }
    }

    fn app_with(cfg: Config) -> Shared {
        Arc::new(App::new(cfg))
    }

    /// 测试用临时目录(规范化路径),结束时删除
    struct TmpDir(PathBuf);
    impl TmpDir {
        fn new() -> TmpDir {
            let p = env::temp_dir().join(format!("bolt-test-{}", random_hex(6)));
            fs::create_dir_all(&p).unwrap();
            TmpDir(fs::canonicalize(&p).unwrap())
        }
        fn s(&self, rel: &str) -> String {
            self.0.join(rel).to_string_lossy().into_owned()
        }
    }
    impl Drop for TmpDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn sc(r: &Value) -> &Value {
        &r["structuredContent"]
    }

    #[test]
    fn test_parse_size() {
        assert_eq!(parse_size("1024"), Some(1024));
        assert_eq!(parse_size("64K"), Some(64 * 1024));
        assert_eq!(parse_size("1M"), Some(1024 * 1024));
        assert_eq!(parse_size("2G"), Some(2 * 1024 * 1024 * 1024));
        assert_eq!(parse_size("x"), None);
    }

    #[test]
    fn test_policy() {
        let cfg = Config {
            allow: vec!["git".into(), "docker".into()],
            deny: vec!["rm".into()],
            ..Default::default()
        };
        for ok in ["git", "git status", "docker ps", "/usr/bin/git log", "GIT_DIR=x git log"] {
            assert!(policy_check(&cfg, ok, true).is_ok(), "{ok}");
        }
        for bad in [
            "curl x",
            "gitk",
            "git status; rm -rf /",
            "git status && curl x",
            "git log | sh",
            "git $(curl x)",
            "git `id`",
            "git log > /etc/passwd",
            "git log\nrm -rf /",
        ] {
            assert!(policy_check(&cfg, bad, true).is_err(), "{bad}");
        }
        assert!(policy_check(&cfg, "git", false).is_ok());
        assert!(policy_check(&cfg, "/usr/bin/git", false).is_ok());
        assert!(policy_check(&cfg, "rm", false).is_err());

        let cfg2 = Config {
            deny: vec!["rm".into()],
            ..Default::default()
        };
        for bad in ["rm -rf /", "ls; rm -rf /", "ls && /bin/rm x", "FOO=1 rm x", "echo $(rm x)", "\"rm\" x", "r\\m x"] {
            assert!(policy_check(&cfg2, bad, true).is_err(), "{bad}");
        }
        for ok in ["ls", "echo rm", "git rm x", "rmdir x", ""] {
            assert!(policy_check(&cfg2, ok, true).is_ok(), "{ok}");
        }
    }

    #[test]
    fn test_utf8_complete_len() {
        let s = "你好".as_bytes();
        assert_eq!(utf8_complete_len(&s[..6]), 6);
        assert_eq!(utf8_complete_len(&s[..5]), 3);
        assert_eq!(utf8_complete_len(&s[..4]), 3);
        assert_eq!(utf8_complete_len(&s[..1]), 0);
        assert_eq!(utf8_complete_len(b"ab"), 2);
        assert_eq!(utf8_complete_len(b""), 0);
        assert_eq!(utf8_complete_len(&[0xFF]), 1);
        assert_eq!(buf_text(&s[..4], true), "你");
    }

    #[test]
    fn test_crypto_and_encoding() {
        assert_eq!(hex(&sha256(b"")), "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
        assert_eq!(hex(&sha256(b"abc")), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        // 百万个 'a',分块大小不一,覆盖缓冲拼接
        let mut h = Sha256::new();
        let data = vec![b'a'; 1_000_000];
        let mut off = 0;
        for (i, step) in [1usize, 63, 64, 65, 1000, 4096].iter().cycle().enumerate() {
            if off >= data.len() || i > 100_000 {
                break;
            }
            let end = (off + step).min(data.len());
            h.update(&data[off..end]);
            off = end;
        }
        assert_eq!(hex(&h.finish()), "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
        // RFC 4231 用例 2
        assert_eq!(
            hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        for (raw, enc) in [("", ""), ("f", "Zg=="), ("fo", "Zm8="), ("foo", "Zm9v"), ("foobar", "Zm9vYmFy")] {
            assert_eq!(base64_encode(raw.as_bytes()), enc);
            assert_eq!(base64_decode(enc).unwrap(), raw.as_bytes());
        }
        assert_eq!(base64_decode("Zm9v\nYmFy").unwrap(), b"foobar");
        assert_eq!(base64_decode("Zg").unwrap(), b"f");
        let bin: Vec<u8> = (0..=255u8).collect();
        for n in 0..bin.len() {
            assert_eq!(base64_decode(&base64_encode(&bin[..n])).unwrap(), &bin[..n]);
        }
        assert!(base64_decode("Zm9v!").is_err());
        assert!(base64_decode("Z").is_err());
        assert!(base64_decode("Zg==Zg").is_err());
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"ab"));
        assert_eq!(random_hex(8).len(), 16);
    }

    #[test]
    fn test_percent_and_query() {
        let s = "/tmp/a b+c'd&e=f/你";
        let e = pct_encode(s);
        assert!(!e.contains(' ') && !e.contains('\'') && !e.contains('&') && !e.contains('+'));
        assert_eq!(pct_decode(&e).unwrap(), s);
        let q = parse_query(&format!("path={e}&exp=10&flag"));
        assert_eq!(q["path"], s);
        assert_eq!(q["exp"], "10");
        assert_eq!(q["flag"], "");
        assert!(pct_decode("%zz").is_none());
        assert!(pct_decode("%4").is_none());
    }

    #[test]
    fn test_read_line_capped() {
        let data = b"hello\nworld\r\n";
        let mut r = BufReader::new(&data[..]);
        let mut buf = Vec::new();
        assert!(read_line_capped(&mut r, 1024, &mut buf).unwrap());
        assert_eq!(buf, b"hello");
        buf.clear();
        assert!(read_line_capped(&mut r, 1024, &mut buf).unwrap());
        assert_eq!(buf, b"world\r");
        buf.clear();
        assert!(!read_line_capped(&mut r, 1024, &mut buf).unwrap());
        // 超限:返回 true 但截断
        let mut r2 = BufReader::new(&b"abcdef"[..]);
        let mut buf2 = Vec::new();
        assert!(read_line_capped(&mut r2, 3, &mut buf2).unwrap());
        assert_eq!(buf2.len(), 3);
    }

    #[test]
    fn test_http_head_parse() {
        let head = b"POST /files?path=%2Ftmp%2Fx&exp=1 HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\nConnection: close\r\nAccept: application/json\r\naccept: text/event-stream\r\n\r\n";
        let req = parse_http_head(head).unwrap();
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/files");
        assert_eq!(parse_query(&req.query)["path"], "/tmp/x");
        assert!(req.conn_close);
        assert_eq!(req.headers.get("content-length").unwrap(), "10");
        assert_eq!(req.headers.get("accept").unwrap(), "application/json, text/event-stream");
        assert_eq!(request_base_url(&req).unwrap(), "http://x");
    }

    #[test]
    fn test_body_reader() {
        let raw = b"4\r\nWiki\r\n5;ext=1\r\npedia\r\n0\r\nX-Trailer: 1\r\n\r\nNEXT";
        let mut r = BufReader::new(&raw[..]);
        let mut out = Vec::new();
        BodyReader::new(&mut r, BodyKind::Chunked, 100).read_to_end(&mut out).unwrap();
        assert_eq!(out, b"Wikipedia");
        let mut rest = String::new();
        r.read_to_string(&mut rest).unwrap();
        assert_eq!(rest, "NEXT");
        // 超过上限
        let mut r = BufReader::new(&raw[..]);
        let e = BodyReader::new(&mut r, BodyKind::Chunked, 5).read_to_end(&mut Vec::new()).unwrap_err();
        assert!(is_too_large(&e));
        // 定长
        let mut r = BufReader::new(&b"abcdefNEXT"[..]);
        let mut out = Vec::new();
        BodyReader::new(&mut r, BodyKind::Len(6), 100).read_to_end(&mut out).unwrap();
        assert_eq!(out, b"abcdef");
        // 提前结束
        let mut r = BufReader::new(&b"abc"[..]);
        assert!(BodyReader::new(&mut r, BodyKind::Len(6), 100).read_to_end(&mut Vec::new()).is_err());
    }

    #[test]
    fn test_parse_range() {
        assert_eq!(parse_range("bytes=0-9", 100), Some((0, 10)));
        assert_eq!(parse_range("bytes=90-", 100), Some((90, 100)));
        assert_eq!(parse_range("bytes=90-200", 100), Some((90, 100)));
        assert_eq!(parse_range("bytes=-10", 100), Some((90, 100)));
        assert_eq!(parse_range("bytes=-1000", 100), Some((0, 100)));
        assert_eq!(parse_range("bytes=100-", 100), None);
        assert_eq!(parse_range("bytes=5-2", 100), None);
        assert_eq!(parse_range("bytes=0-1,5-6", 100), None);
        assert_eq!(parse_range("items=0-1", 100), None);
        assert_eq!(parse_range("bytes=0-0", 0), None);
    }

    #[test]
    fn test_origin() {
        let cfg = Config {
            allow_origins: vec!["https://example.com".into()],
            ..Default::default()
        };
        assert!(origin_allowed(&cfg, "http://localhost:3000"));
        assert!(origin_allowed(&cfg, "https://127.0.0.1"));
        assert!(origin_allowed(&cfg, "https://example.com"));
        assert!(!origin_allowed(&cfg, "https://evil.com"));
    }

    #[test]
    fn test_dispatch_basic() {
        let app = app_with(Config::default());
        let c = ctx("t");
        // ping
        let v: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#).unwrap();
        let r = process_message(&v, &app, &c, false).unwrap();
        assert_eq!(r["result"], json!({}));
        assert_eq!(r["id"], json!(1));
        // initialize
        let v: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}"#,
        )
        .unwrap();
        let r = process_message(&v, &app, &c, false).unwrap();
        assert_eq!(r["result"]["protocolVersion"], "2024-11-05");
        assert_eq!(r["result"]["serverInfo"]["name"], "bolt");
        // tools/list:stdio 模式有文件工具但没有 file_link
        let v: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#).unwrap();
        let r = process_message(&v, &app, &c, false).unwrap();
        let names: Vec<&str> = r["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["run_command", "shell_open", "shell_write", "shell_read", "shell_close", "file_read", "file_write", "file_stat"]);
        // 未知方法
        let v: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","id":4,"method":"nope"}"#).unwrap();
        let r = process_message(&v, &app, &c, false).unwrap();
        assert_eq!(r["error"]["code"], -32601);
        // 未知工具
        let v: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nope","arguments":{}}}"#,
        )
        .unwrap();
        let r = process_message(&v, &app, &c, false).unwrap();
        assert_eq!(r["error"]["code"], -32602);
        // 参数错误
        let v: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"run_command","arguments":{}}}"#,
        )
        .unwrap();
        let r = process_message(&v, &app, &c, false).unwrap();
        assert_eq!(r["error"]["code"], -32602);
        // HTTP 客户端发 notifications/exit 不能关停服务
        let v: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","method":"notifications/exit"}"#).unwrap();
        assert!(process_message(&v, &app, &c, false).is_none());
        assert!(!app.exit_flag.load(Ordering::SeqCst));
        // 解析失败走 PARSE_ERROR
        assert!(PARSE_ERROR.contains("-32700"));
        // HTTP 模式才有 file_link;白名单且无 --file-root 时文件工具被禁用
        let http = app_with(Config {
            mode: Mode::Http("127.0.0.1:0".into()),
            ..Default::default()
        });
        assert!(http.tools.to_string().contains("file_link"));
        let locked = app_with(Config {
            allow: vec!["git".into()],
            ..Default::default()
        });
        assert!(!locked.tools.to_string().contains("file_read"));
        let r = exec_tool_call(&locked, &c, "file_read", &json!({"path": "/etc/hosts"}), None, None).unwrap();
        assert_eq!(r["isError"], true);
    }

    #[test]
    fn test_session_buffer() {
        let out = Arc::new(SessionOut::new());
        let s = Session {
            pid: 0,
            owner: "t".into(),
            stdin: Mutex::new(None),
            out: out.clone(),
            last_used: Mutex::new(Instant::now()),
            active: AtomicUsize::new(0),
        };
        let k = Killable::default();
        push_output(&out, b"hello ", 1024);
        assert_eq!(shell_read(&s, 10, 1 << 20, &k)["output"], "hello ");
        // 半个汉字不返回,补齐后一起返回
        let ni = "你好世界".as_bytes();
        push_output(&out, &ni[..4], 1024);
        assert_eq!(shell_read(&s, 50, 1 << 20, &k)["output"], "你");
        push_output(&out, &ni[4..], 1024);
        assert_eq!(shell_read(&s, 50, 1 << 20, &k)["output"], "好世界");
        // 未读输出被裁剪:报告丢弃量,且只报告一次
        let out2 = Arc::new(SessionOut::new());
        let s2 = Session { out: out2.clone(), ..s };
        push_output(&out2, b"AAAAAAAAAA", 16);
        push_output(&out2, b"BBBBBBBBBB", 16);
        let r = shell_read(&s2, 10, 1 << 20, &k);
        assert_eq!(r["dropped_bytes"], 5);
        assert!(r["output"].as_str().unwrap().ends_with("AAAAABBBBBBBBBB"), "{r}");
        let r = shell_read(&s2, 10, 1 << 20, &k);
        assert_eq!(r["output"], "");
        assert_eq!(r["dropped_bytes"], 0);
        // 已读部分被裁剪:读取位置不受影响
        push_output(&out2, b"CCCCCCCCCC", 16);
        let r = shell_read(&s2, 10, 1 << 20, &k);
        assert_eq!(r["output"], "CCCCCCCCCC");
        assert_eq!(r["dropped_bytes"], 0);
        // 退出
        out2.buf.lock().unwrap().exit = Some(ExitInfo { code: None, signal: Some(9) });
        out2.cv.notify_all();
        let r = shell_read(&s2, 0, 1 << 20, &k);
        assert_eq!(r["exited"], true);
        assert_eq!(r["signal"], 9);
        // 取消:timeout=0 的阻塞读也能返回
        let k2 = Killable::default();
        k2.kill(true);
        let r = shell_read(&Session { out: Arc::new(SessionOut::new()), ..s2 }, 0, 1 << 20, &k2);
        assert_eq!(r["cancelled"], true);
    }

    #[test]
    fn test_files() {
        let dir = TmpDir::new();
        let app = app_with(Config {
            file_roots: vec![dir.0.clone()],
            ..Default::default()
        });
        let c = ctx("t");
        let call = |name: &str, args: Value| exec_tool_call(&app, &c, name, &args, None, None).unwrap();

        // 文本写入 + 读取 + 哈希
        let r = call("file_write", json!({"path": dir.s("a.txt"), "content": "hello\n"}));
        assert_eq!(sc(&r)["bytes_written"], 6, "{r}");
        assert_eq!(sc(&r)["created"], true);
        assert_eq!(sc(&r)["sha256"], hex(&sha256(b"hello\n")));
        let r = call("file_read", json!({"path": dir.s("a.txt")}));
        assert_eq!(r["content"][1]["text"], "hello\n");
        let meta: Value = serde_json::from_str(r["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(meta["eof"], true);
        assert_eq!(meta["encoding"], "text");
        let r = call("file_stat", json!({"path": dir.s("a.txt"), "sha256": true}));
        assert_eq!(sc(&r)["sha256"], hex(&sha256(b"hello\n")));
        assert_eq!(sc(&r)["type"], "file");
        // 追加 / create 冲突 / 覆盖
        call("file_write", json!({"path": dir.s("a.txt"), "content": "world", "mode": "append"}));
        let r = call("file_read", json!({"path": dir.s("a.txt")}));
        assert_eq!(r["content"][1]["text"], "hello\nworld");
        let r = call("file_write", json!({"path": dir.s("a.txt"), "content": "x", "mode": "create"}));
        assert_eq!(r["isError"], true);
        let r = call("file_write", json!({"path": dir.s("a.txt"), "content": "new"}));
        assert_eq!(sc(&r)["created"], false);
        assert_eq!(fs::read_to_string(dir.0.join("a.txt")).unwrap(), "new");
        // 二进制:base64 写入,auto 读取返回 base64
        let r = call("file_write", json!({"path": dir.s("b.bin"), "content": base64_encode(&[0, 255, 1]), "encoding": "base64"}));
        assert_eq!(sc(&r)["bytes_written"], 3);
        let r = call("file_read", json!({"path": dir.s("b.bin")}));
        assert_eq!(r["content"][1]["text"], base64_encode(&[0, 255, 1]));
        // 分块读取不切断汉字
        call("file_write", json!({"path": dir.s("c.txt"), "content": "你好"}));
        let r = call("file_read", json!({"path": dir.s("c.txt"), "length": 4}));
        assert_eq!(r["content"][1]["text"], "你");
        let meta: Value = serde_json::from_str(r["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(meta["next_offset"], 3);
        let r = call("file_read", json!({"path": dir.s("c.txt"), "offset": 3}));
        assert_eq!(r["content"][1]["text"], "好");
        // 图片按 image 块返回
        call("file_write", json!({"path": dir.s("p.png"), "content": base64_encode(b"\x89PNG"), "encoding": "base64"}));
        let r = call("file_read", json!({"path": dir.s("p.png")}));
        assert_eq!(r["content"][1]["type"], "image");
        assert_eq!(r["content"][1]["mimeType"], "image/png");
        // mkdirs
        let r = call("file_write", json!({"path": dir.s("x/y/z.txt"), "content": "1"}));
        assert_eq!(r["isError"], true);
        let r = call("file_write", json!({"path": dir.s("x/y/z.txt"), "content": "1", "mkdirs": true}));
        assert_eq!(sc(&r)["bytes_written"], 1, "{r}");
        // 目录限制:.. 逃逸、根目录外
        let outside = dir.0.parent().unwrap().join(format!("bolt-outside-{}", random_hex(4)));
        let r = call("file_write", json!({"path": outside.to_string_lossy(), "content": "x"}));
        assert_eq!(r["isError"], true);
        assert!(!outside.exists());
        let r = call("file_write", json!({"path": dir.s("../evil.txt"), "content": "x"}));
        assert_eq!(r["isError"], true);
        let r = call("file_write", json!({"path": dir.s("nope/../../evil.txt"), "content": "x", "mkdirs": true}));
        assert_eq!(r["isError"], true);
        let r = call("file_stat", json!({"path": dir.s("missing")}));
        assert_eq!(sc(&r)["exists"], false);
        let r = call("file_read", json!({"path": dir.s("missing")}));
        assert_eq!(r["isError"], true);
        // 符号链接指向根目录外
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("/tmp", dir.0.join("link")).unwrap();
            let r = call("file_write", json!({"path": dir.s("link/evil.txt"), "content": "x"}));
            assert_eq!(r["isError"], true, "{r}");
            let r = call("file_read", json!({"path": dir.s("link")}));
            assert_eq!(r["isError"], true);
        }
    }

    #[test]
    fn test_files_http() {
        let dir = TmpDir::new();
        let app = app_with(Config {
            mode: Mode::Http("127.0.0.1:0".into()),
            file_roots: vec![dir.0.clone()],
            ..Default::default()
        });
        let head = |method: &str, query: &str, extra: &str| {
            let raw = format!("{method} /files?{query} HTTP/1.1\r\nHost: h\r\n{extra}\r\n");
            parse_http_head(raw.as_bytes()).unwrap()
        };
        let path_q = format!("path={}", pct_encode(&dir.s("up.bin")));
        // PUT(chunked + 100-continue)
        let req = head("PUT", &path_q, "Transfer-Encoding: chunked\r\nExpect: 100-continue\r\n");
        let mut body = BufReader::new(&b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"[..]);
        let mut out = Vec::new();
        assert!(handle_files(&req, &mut body, &mut out, &app, false));
        let resp = String::from_utf8_lossy(&out);
        assert!(resp.starts_with("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 201 Created"), "{resp}");
        assert_eq!(fs::read(dir.0.join("up.bin")).unwrap(), b"hello world");
        // GET 全量与 Range
        let mut out = Vec::new();
        assert!(handle_files(&head("GET", &path_q, ""), &mut BufReader::new(&b""[..]), &mut out, &app, false));
        assert!(String::from_utf8_lossy(&out).ends_with("\r\n\r\nhello world"));
        let mut out = Vec::new();
        handle_files(&head("GET", &path_q, "Range: bytes=6-\r\n"), &mut BufReader::new(&b""[..]), &mut out, &app, false);
        let resp = String::from_utf8_lossy(&out);
        assert!(resp.starts_with("HTTP/1.1 206"), "{resp}");
        assert!(resp.contains("Content-Range: bytes 6-10/11"));
        assert!(resp.ends_with("\r\n\r\nworld"));
        // 根目录外 → 403
        let mut out = Vec::new();
        handle_files(&head("GET", "path=%2Fetc%2Fhosts", ""), &mut BufReader::new(&b""[..]), &mut out, &app, false);
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 403"));
        // 签名链接:file_link 生成 → 可用;篡改路径或方法 → 403
        let c = ctx("t");
        let r = exec_tool_call(&app, &c, "file_link", &json!({"path": dir.s("up.bin")}), None, None).unwrap();
        let url = sc(&r)["url"].as_str().unwrap().to_string();
        assert!(url.starts_with("http://h/files?"), "{url}");
        let q = url.split_once('?').unwrap().1.to_string();
        let mut out = Vec::new();
        assert!(handle_files(&head("GET", &q, ""), &mut BufReader::new(&b""[..]), &mut out, &app, true));
        assert!(String::from_utf8_lossy(&out).ends_with("hello world"));
        let mut out = Vec::new();
        handle_files(&head("PUT", &q, "Content-Length: 1\r\n"), &mut BufReader::new(&b"x"[..]), &mut out, &app, true);
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 403"));
        let other = q.replace("up.bin", "other.bin");
        let mut out = Vec::new();
        handle_files(&head("GET", &other, ""), &mut BufReader::new(&b""[..]), &mut out, &app, true);
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 403"));
        // PUT 签名链接上传(append 模式受签名保护)
        let r = exec_tool_call(&app, &c, "file_link", &json!({"path": dir.s("new/put.txt"), "method": "PUT", "mkdirs": true}), None, None).unwrap();
        let q = sc(&r)["url"].as_str().unwrap().split_once('?').unwrap().1.to_string();
        let mut out = Vec::new();
        assert!(handle_files(&head("PUT", &q, "Content-Length: 3\r\n"), &mut BufReader::new(&b"abc"[..]), &mut out, &app, true));
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 201"), "{}", String::from_utf8_lossy(&out));
        assert_eq!(fs::read(dir.0.join("new/put.txt")).unwrap(), b"abc");
        let tampered = q.replace("mode=overwrite", "mode=append");
        let mut out = Vec::new();
        handle_files(&head("PUT", &tampered, "Content-Length: 1\r\n"), &mut BufReader::new(&b"x"[..]), &mut out, &app, true);
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 403"));
        // 上传上限
        let small = app_with(Config {
            file_roots: vec![dir.0.clone()],
            max_upload: 4,
            ..Default::default()
        });
        let mut out = Vec::new();
        handle_files(&head("PUT", &path_q, "Content-Length: 10\r\n"), &mut BufReader::new(&b"0123456789"[..]), &mut out, &small, false);
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 413"));
        let mut out = Vec::new();
        handle_files(&head("PUT", &path_q, "Transfer-Encoding: chunked\r\n"), &mut BufReader::new(&b"a\r\n0123456789\r\n0\r\n\r\n"[..]), &mut out, &small, false);
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 413"));
        assert_eq!(fs::read(dir.0.join("up.bin")).unwrap(), b"hello world"); // 原子覆盖:失败不破坏原文件
    }

    #[test]
    fn test_mcp_expect_continue() {
        let app = app_with(Config::default());
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
        let raw = format!("POST /mcp HTTP/1.1\r\nHost: h\r\nContent-Length: {}\r\nExpect: 100-continue\r\n\r\n", body.len());
        let req = parse_http_head(raw.as_bytes()).unwrap();
        let mut out = Vec::new();
        assert!(handle_mcp(&req, &mut BufReader::new(body.as_bytes()), &mut out, &app));
        let resp = String::from_utf8_lossy(&out);
        assert!(resp.starts_with("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK"), "{resp}");
    }

    #[test]
    fn test_mcp_session_scope() {
        let app = app_with(Config::default());
        let a = create_mcp_session(&app);
        let b = create_mcp_session(&app);
        assert_ne!(a, b);
        assert!(touch_mcp_session(&app, &a));
        assert!(!touch_mcp_session(&app, "nope"));
        // 相同请求 id 在不同作用域互不影响
        let ka = register_inflight(&app, &a, &json!(1));
        let kb = register_inflight(&app, &b, &json!(1));
        let cancel: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}"#).unwrap();
        process_message(&cancel, &app, &ctx(&b), false);
        assert!(!ka.is_killed());
        assert!(kb.is_killed());
        // 终止会话:进行中的调用被取消
        assert!(terminate_mcp_session(&app, &a));
        assert!(ka.is_killed());
        assert!(!touch_mcp_session(&app, &a));
    }

    #[cfg(unix)]
    #[test]
    fn test_run_command_basic() {
        let app = app_with(Config {
            timeout_ms: 5000,
            ..Default::default()
        });
        let c = ctx("t");
        let run = |a: &Shared, args: Value| exec_tool_call(a, &c, "run_command", &args, None, None).unwrap();
        let r = run(&app, json!({"command": "echo hello && printf err >&2 && exit 3"}));
        assert_eq!(r["isError"], Value::Null);
        assert_eq!(sc(&r)["exit_code"], 3);
        assert_eq!(sc(&r)["stdout"], "hello\n");
        assert_eq!(sc(&r)["stderr"], "err");
        assert!(!sc(&r)["timed_out"].as_bool().unwrap());
        // 超时
        let r = run(&app, json!({"command": "sleep 10", "timeout_ms": 300}));
        assert_eq!(sc(&r)["timed_out"], true);
        // shell=false 直接执行
        let r = run(&app, json!({"command": "echo", "args": ["direct"], "shell": false}));
        assert_eq!(sc(&r)["stdout"], "direct\n");
        // 后台进程占用管道:不再阻塞到后台进程结束
        let t = Instant::now();
        let r = run(&app, json!({"command": "(sleep 3; echo late) & echo now"}));
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        assert_eq!(sc(&r)["stdout"], "now\n");
        assert_eq!(sc(&r)["detached"], true);
        // 截断不切断多字节字符
        let r = run(&app, json!({"command": "printf '%01024d' 0 | tr 0 x; printf '你好'", "max_output_bytes": 1025}));
        assert_eq!(sc(&r)["truncated_stdout"], true);
        assert_eq!(sc(&r)["stdout"].as_str().unwrap().len(), 1024);
        // 白名单拦截
        let app2 = app_with(Config {
            allow: vec!["echo".into()],
            ..Default::default()
        });
        assert_eq!(run(&app2, json!({"command": "ls"}))["isError"], true);
        assert_eq!(run(&app2, json!({"command": "echo hi; ls"}))["isError"], true);
        assert_eq!(sc(&run(&app2, json!({"command": "echo hi"})))["stdout"], "hi\n");
        // 经 shell 执行不存在的命令:sh 启动成功,内部报错,exit 127
        let r = run(&app, json!({"command": "definitely_not_a_cmd_xyz"}));
        assert_eq!(sc(&r)["exit_code"], 127);
        assert!(!sc(&r)["stderr"].as_str().unwrap().is_empty());
        // shell=false 直接执行不存在的程序:spawn 失败 → isError
        let r = run(&app, json!({"command": "definitely_not_a_cmd_xyz", "shell": false}));
        assert_eq!(r["isError"], true);
    }

    #[cfg(unix)]
    #[test]
    fn test_shell_session() {
        let app = app_with(Config::default());
        let c = ctx("t");
        let call = |name: &str, args: Value| exec_tool_call(&app, &c, name, &args, None, None).unwrap();
        let r = call("shell_open", json!({"shell": "sh"}));
        assert!(r["content"].is_array(), "{r}");
        let sid = sc(&r)["session_id"].as_u64().unwrap();
        // 其他作用域看不到这个会话
        let other = exec_tool_call(&app, &ctx("other"), "shell_read", &json!({"session_id": sid}), None, None).unwrap();
        assert_eq!(other["isError"], true);
        assert_eq!(sc(&call("shell_write", json!({"session_id": sid, "input": "echo FIRST"})))["ok"], true);
        let r0 = call("shell_read", json!({"session_id": sid, "timeout_ms": 2000}));
        assert!(sc(&r0)["output"].as_str().unwrap().contains("FIRST"), "output: {r0}");
        // 状态保留:cd 后 pwd(非交互 sh 无回显,分两步写、一次读)
        call("shell_write", json!({"session_id": sid, "input": "cd /tmp"}));
        call("shell_write", json!({"session_id": sid, "input": "echo PROBE && pwd"}));
        // 输出分块到达,循环读取直到拿到全部(工具语义:返回当前可用的新输出)
        let mut probe_out = String::new();
        for _ in 0..10 {
            let r = call("shell_read", json!({"session_id": sid, "timeout_ms": 500}));
            probe_out.push_str(sc(&r)["output"].as_str().unwrap());
            if probe_out.contains("PROBE") && probe_out.contains("/tmp") {
                break;
            }
        }
        assert!(probe_out.contains("PROBE"), "output: {probe_out}");
        assert!(probe_out.contains("/tmp"), "output: {probe_out}");
        call("shell_write", json!({"session_id": sid, "input": "echo STATE_OK && exit 4"}));
        let mut out = String::new();
        let mut last = Value::Null;
        for _ in 0..20 {
            last = call("shell_read", json!({"session_id": sid, "timeout_ms": 1000}));
            out.push_str(sc(&last)["output"].as_str().unwrap());
            if sc(&last)["exited"].as_bool().unwrap() {
                break;
            }
        }
        assert!(out.contains("STATE_OK"), "out: {out}");
        assert_eq!(sc(&last)["exit_code"], 4);
        let r = call("shell_close", json!({"session_id": sid}));
        assert_eq!(sc(&r)["closed"], true);
        // 被信号杀死的会话也能报告退出
        let sid = sc(&call("shell_open", json!({})))["session_id"].as_u64().unwrap();
        call("shell_write", json!({"session_id": sid, "input": "kill -9 $$"}));
        let r = call("shell_read", json!({"session_id": sid, "timeout_ms": 0}));
        assert_eq!(sc(&r)["exited"], true, "{r}");
        assert_eq!(sc(&r)["signal"], 9);
        // 终止作用域会清理其会话
        let sid = sc(&call("shell_open", json!({})))["session_id"].as_u64().unwrap();
        cleanup_scope(&app, "t");
        assert!(get_session(&app, "t", sid).is_err());
    }
}
