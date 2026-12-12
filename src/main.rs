//! bolt — 极速轻量 MCP 命令执行服务器
//!
//! AI(Claude Desktop / Claude Code / Cursor 等 MCP 客户端)连接后即可在服务器上执行命令、传输文件。
//!
//! 特性:
//!   * 零框架、纯手写 JSON-RPC 2.0 + MCP 协议(仅依赖 serde_json,Unix 下加 libc)
//!   * 双传输:stdio(本地 AI 客户端默认方式)与 Streamable HTTP(远程连接,支持 Mcp-Session-Id)
//!   * 工具:
//!       - run_command   执行 shell 命令(支持管道/重定向/超时/环境变量/输出截断/进度通知)
//!       - shell_open    开启持久化交互式 shell 会话(状态保留,可连续对话)
//!       - shell_write   向会话写入输入
//!       - shell_read    读取会话输出(可阻塞等待)
//!       - shell_close   关闭会话
//!       - file_read     读取文件(文本 / base64 / 图片,支持分块)
//!       - file_write    写入文件(原子替换 / 新建 / 追加,支持 base64)
//!       - file_stat     文件信息与 SHA-256
//!       - file_link     生成带签名的 HTTP 直传链接(大文件上传/下载不经过模型)
//!   * HTTP 直传:GET/PUT /files?path=...(Bearer 认证或签名链接,支持 Range / chunked / 100-continue)
//!   * 取消与清理:Unix 下按进程组杀除,Windows 下使用 Win32 Job Object(KILL_ON_JOB_CLOSE)连带清理整棵进程树
//!   * 安全:命令 allow/deny 名单、文件目录限制(--file-root)、HTTP Bearer Token、Origin 校验、默认本机绑定
//!   * 性能:复用缓冲区与空闲线程、直出 JSON 序列化、LTO fat + codegen-units=1;并发调用、连接与缓冲均有上限

mod config;
mod exec;
mod files;
mod http;
mod mcp;
mod policy;
mod process;
mod session;
mod stdio;
mod util;

use std::collections::HashMap;
use std::env;
use std::io;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Instant;

#[cfg(windows)]
use std::sync::OnceLock;

use serde_json::Value;

use crate::config::{parse_args, print_help, Config, Mode};
use crate::http::run_http;
use crate::mcp::{build_tools, janitor_loop};
use crate::process::Killable;
use crate::session::{close_session, Session};
use crate::stdio::run_stdio;
use crate::util::{lock, random_bytes};

// ---------------------------------------------------------------------------
// 出站通道:stdio 单写者 / HTTP 按作用域推送到 GET SSE 流 / POST 的 SSE 响应流
// ---------------------------------------------------------------------------

pub(crate) struct Hub {
    map: Mutex<HashMap<u64, (String, mpsc::SyncSender<String>)>>, // 流 id -> (作用域, 发送端)
    next: AtomicU64,
}

impl Hub {
    pub(crate) fn add(&self, scope: &str, tx: mpsc::SyncSender<String>) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        lock(&self.map).insert(id, (scope.to_string(), tx));
        id
    }

    pub(crate) fn remove(&self, id: u64) {
        lock(&self.map).remove(&id);
    }

    /// 同一条通知只交给一条可写的 GET 流。进度是累计值,队列全满时跳过本次更新。
    pub(crate) fn send_to(&self, scope: &str, msg: &str) {
        let mut map = lock(&self.map);
        let mut sent = false;
        map.retain(|_, (s, tx)| {
            if sent || s != scope {
                return true;
            }
            match tx.try_send(msg.to_string()) {
                Ok(()) => sent = true,
                Err(mpsc::TrySendError::Full(_)) => {}
                Err(mpsc::TrySendError::Disconnected(_)) => return false,
            }
            true
        });
    }

    /// 关闭该作用域的全部 GET 流(丢弃发送端,流线程随即退出)
    pub(crate) fn drop_scope(&self, scope: &str) {
        lock(&self.map).retain(|_, (s, _)| s != scope);
    }
}

#[derive(Clone)]
pub(crate) enum Sink {
    Hub(Arc<Hub>, String),
    Chan(mpsc::SyncSender<String>),
    #[cfg(test)]
    Null,
}

impl Sink {
    // 进度允许合并,最终响应始终走 send。慢客户端不会阻塞命令的超时检查。
    pub(crate) fn progress(&self, msg: String) {
        if let Sink::Chan(tx) = self {
            let _ = tx.try_send(msg);
        } else {
            self.send(msg);
        }
    }

    #[inline]
    pub(crate) fn send(&self, msg: String) {
        match self {
            Sink::Hub(h, scope) => h.send_to(scope, &msg),
            Sink::Chan(tx) => {
                let _ = tx.send(msg);
            }
            #[cfg(test)]
            Sink::Null => {}
        }
    }
}

/// 单个请求的上下文:客户端作用域(隔离会话与取消)、通知出口、对外 URL(file_link 用)
#[derive(Clone)]
pub(crate) struct Ctx {
    pub(crate) scope: String,
    pub(crate) sink: Sink,
    pub(crate) base_url: Option<String>,
}

// ---------------------------------------------------------------------------
// 应用状态、空闲工作线程池与资源配额
// ---------------------------------------------------------------------------

pub(crate) struct App {
    pub(crate) cfg: Config,
    pub(crate) tools_json: String, // 启动时预序列化的 tools/list 结果,避免每次请求重复遍历 Value
    pub(crate) auth: Option<Vec<u8>>, // 期望的 Authorization 头完整值
    pub(crate) workers: Arc<Workers>,
    pub(crate) hub: Arc<Hub>,
    pub(crate) exit_flag: Arc<AtomicBool>,
    pub(crate) inflight: Mutex<HashMap<String, Arc<Killable>>>, // 进行中的调用(作用域+id -> 可杀句柄)
    pub(crate) sessions: Mutex<HashMap<u64, Arc<Session>>>,
    pub(crate) session_slots: Arc<Quota>, // 包含正在启动、尚未放入 sessions 的 shell
    pub(crate) next_session: AtomicU64,
    pub(crate) mcp_sessions: Mutex<HashMap<String, Instant>>, // Mcp-Session-Id -> 最近活动时间
    pub(crate) calls: Arc<Quota>,
    pub(crate) conns: Arc<Quota>,
    pub(crate) buffers: Arc<Quota>,
    pub(crate) link_key: [u8; 32], // file_link 签名密钥(进程启动时随机生成,重启后旧链接失效)
}

pub(crate) type Shared = Arc<App>;

impl App {
    pub(crate) fn new(cfg: Config) -> App {
        let mut link_key = [0u8; 32];
        random_bytes(&mut link_key);
        App {
            tools_json: build_tools(&cfg).to_string(),
            auth: cfg.token.as_ref().map(|t| format!("Bearer {t}").into_bytes()),
            session_slots: Quota::new(cfg.max_sessions),
            calls: Quota::new(cfg.max_calls),
            conns: Quota::new(cfg.max_conns),
            buffers: Quota::new(cfg.buffer_budget),
            cfg,
            workers: Arc::new(Workers::default()),
            hub: Arc::new(Hub {
                map: Mutex::new(HashMap::new()),
                next: AtomicU64::new(0),
            }),
            exit_flag: Arc::new(AtomicBool::new(false)),
            inflight: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            next_session: AtomicU64::new(0),
            mcp_sessions: Mutex::new(HashMap::new()),
            link_key,
        }
    }
}

// 只复用空闲线程。长时间阻塞的 shell_read 不会占住队列而挡住后续 shell_write。
type Job = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub(crate) struct Workers {
    idle: Mutex<Vec<mpsc::SyncSender<Job>>>,
}

impl Workers {
    pub(crate) fn submit(self: &Arc<Self>, f: impl FnOnce() + Send + 'static) -> io::Result<()> {
        let mut job: Job = Box::new(f);
        let idle = lock(&self.idle).pop();
        if let Some(tx) = idle {
            // 每个通道只转交一次任务,容量为 1,无需持锁等待。
            match tx.send(job) {
                Ok(()) => return Ok(()),
                Err(e) => job = e.0,
            }
        }
        let pool = Arc::downgrade(self);
        thread::Builder::new().name("bolt-worker".into()).spawn(move || loop {
            job();
            let (tx, rx) = mpsc::sync_channel(1);
            {
                let Some(workers) = pool.upgrade() else { break };
                let mut idle = lock(&workers.idle);
                if idle.len() >= 8 {
                    break;
                }
                idle.push(tx);
            }
            match rx.recv() {
                Ok(next) => job = next,
                Err(_) => break,
            }
        })?;
        Ok(())
    }
}

/// 进行中调用的键:按客户端作用域隔离,避免不同客户端的相同请求 id 互相干扰
pub(crate) fn inflight_key(scope: &str, id: &Value) -> String {
    format!("{scope}\n{}", serde_json::to_string(id).unwrap_or_default())
}

pub(crate) fn register_inflight(app: &Shared, scope: &str, id: &Value) -> Arc<Killable> {
    let k = Arc::new(Killable::default());
    lock(&app.inflight).insert(inflight_key(scope, id), k.clone());
    k
}

pub(crate) fn unregister_inflight(app: &Shared, scope: &str, id: &Value, k: &Arc<Killable>) {
    let key = inflight_key(scope, id);
    let mut m = lock(&app.inflight);
    if m.get(&key).map(|x| Arc::ptr_eq(x, k)).unwrap_or(false) {
        m.remove(&key);
    }
}

/// 一次原子操作完成检查和预留。持有者只引用额度,避免 App 与 Session 循环引用。
pub(crate) struct Quota {
    used: AtomicUsize,
    limit: usize,
}

pub(crate) struct Reservation {
    quota: Arc<Quota>,
    amount: usize,
}

impl Quota {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            used: AtomicUsize::new(0),
            limit,
        })
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    pub(crate) fn reserve(self: &Arc<Self>, amount: usize) -> Option<Reservation> {
        if amount != 0 {
            let mut cur = self.used.load(Ordering::Relaxed);
            loop {
                let next = cur.checked_add(amount).filter(|sum| *sum <= self.limit)?;
                match self
                    .used
                    .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
                {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }
        Some(Reservation {
            quota: self.clone(),
            amount,
        })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.amount != 0 {
            self.quota.used.fetch_sub(self.amount, Ordering::Relaxed);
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
    process::install_console_ctrl_handler(ctrl_handler);
}

/// 退出前杀掉所有进行中的命令与会话,避免孤儿进程
fn shutdown_cleanup(app: &Shared) {
    let inflight: Vec<Arc<Killable>> = lock(&app.inflight).values().cloned().collect();
    for k in inflight {
        k.kill(true);
    }
    let sessions: Vec<Arc<Session>> = lock(&app.sessions).drain().map(|(_, s)| s).collect();
    for s in sessions {
        close_session(&s);
    }
}

// ---------------------------------------------------------------------------
// 入口
// ---------------------------------------------------------------------------

fn main() -> ExitCode {
    let cfg = match parse_args(env::args().skip(1)) {
        Ok(Some(cfg)) => cfg,
        Ok(None) => {
            print_help();
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("[bolt] 配置错误: {e}");
            return ExitCode::from(2);
        }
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
    shutdown_cleanup(&app);
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("[bolt] 致命错误: {e}");
            if e.kind() == io::ErrorKind::InvalidInput {
                ExitCode::from(2)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 公共测试辅助与顶层组件测试
// ---------------------------------------------------------------------------

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::time::Duration;

    use crate::mcp::{exec_tool_call, process_message, ArgResult, ToolOut};
    use crate::util::random_hex;

    pub(crate) fn ctx(scope: &str) -> Ctx {
        Ctx {
            scope: scope.into(),
            sink: Sink::Null,
            base_url: Some("http://h".into()),
        }
    }

    pub(crate) fn app_with(cfg: Config) -> Shared {
        Arc::new(App::new(cfg))
    }

    /// 测试用临时目录(规范化路径),结束时删除
    pub(crate) struct TmpDir(pub(crate) PathBuf);
    impl TmpDir {
        pub(crate) fn new() -> TmpDir {
            let p = env::temp_dir().join(format!("bolt-test-{}", random_hex(6)));
            fs::create_dir_all(&p).unwrap();
            TmpDir(fs::canonicalize(&p).unwrap())
        }
        pub(crate) fn s(&self, rel: &str) -> String {
            self.0.join(rel).to_string_lossy().into_owned()
        }
    }
    impl Drop for TmpDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    pub(crate) fn sc(r: &Value) -> &Value {
        &r["structuredContent"]
    }

    pub(crate) fn process_val(v: &Value, app: &Shared, ctx: &Ctx, stdio_len: Option<usize>) -> Option<Value> {
        process_message(v, app, ctx, stdio_len).map(|s| serde_json::from_str(&s).unwrap())
    }

    pub(crate) fn call_val(
        app: &Shared,
        ctx: &Ctx,
        name: &str,
        args: &Value,
        progress: Option<&Value>,
        killable: Option<&Arc<Killable>>,
    ) -> ArgResult<Value> {
        exec_tool_call(app, ctx, name, args, progress, killable).map(ToolOut::into_value)
    }

    #[test]
    fn test_worker_handoff() {
        let pool = Arc::new(Workers::default());
        let (tx, rx) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let first = tx.clone();
        pool.submit(move || {
            if wait.recv().is_ok() {
                let _ = first.send(1);
            }
        })
        .unwrap();
        pool.submit(move || {
            let _ = tx.send(2);
        })
        .unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 2);
        release.send(()).unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
    }

    #[test]
    fn test_hub_single_delivery() {
        let app = app_with(Config::default());
        let (a, rx_a) = mpsc::sync_channel(1);
        let (b, rx_b) = mpsc::sync_channel(1);
        let (c, rx_c) = mpsc::sync_channel(1);
        app.hub.add("client", a);
        app.hub.add("client", b);
        app.hub.add("other", c);
        app.hub.send_to("client", "first");
        app.hub.send_to("client", "second");
        app.hub.send_to("client", "full");
        let mut delivered: Vec<_> = rx_a.try_iter().chain(rx_b.try_iter()).collect();
        delivered.sort();
        assert_eq!(delivered, ["first", "second"]);
        assert!(rx_c.try_recv().is_err());
        app.hub.drop_scope("client");
        assert_eq!(rx_a.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    }
}
