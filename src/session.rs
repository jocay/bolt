//! 持久化交互式 shell 会话:VecDeque 环形输出缓冲、防分片策略写入、阻塞读取与生命周期清理。

use std::borrow::Cow;
use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::path::Path;
use std::process::{ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::config::{MAX_MAX_OUTPUT, SESSION_WRITE_TIMEOUT};
use crate::mcp::write_opt_i32;
use crate::policy::{check_shell_input, policy_check};
use crate::process::{exit_signal, spawn_in_tree, ChildGuard, Killable, ProcessTree};
use crate::util::{lock, utf8_complete_len, wait_timeout};
use crate::{App, Reservation, Shared};

#[derive(Clone, Copy)]
struct ExitInfo {
    code: Option<i32>,
    signal: Option<i32>,
}

/// 会话输出缓冲:偏移均为自会话开始的绝对字节数,裁剪前部后读取位置仍然正确
struct SessBuf {
    bytes: VecDeque<u8>,
    base: u64, // bytes[0] 的绝对偏移
    read: u64, // 已读到的绝对偏移
    exit: Option<ExitInfo>,
}

impl SessBuf {
    // 未跨越环形缓冲末尾时直接借用切片。跨界时仅拼接本次待读的数据。
    fn window(&self, start: usize, len: usize) -> Cow<'_, [u8]> {
        let (a, b) = self.bytes.as_slices();
        if start >= a.len() {
            let i = start - a.len();
            Cow::Borrowed(&b[i..i + len])
        } else if start + len <= a.len() {
            Cow::Borrowed(&a[start..start + len])
        } else {
            Cow::Owned([&a[start..], &b[..start + len - a.len()]].concat())
        }
    }
}

struct SessionOut {
    buf: Mutex<SessBuf>,
    cv: Condvar,
}

impl SessionOut {
    fn new() -> SessionOut {
        SessionOut {
            buf: Mutex::new(SessBuf {
                bytes: VecDeque::new(),
                base: 0,
                read: 0,
                exit: None,
            }),
            cv: Condvar::new(),
        }
    }
}

struct SessionStdin {
    pipe: Option<ChildStdin>,
    pending: String, // 启用命令策略时记录尚未换行的前缀,防止分片或续行绕过
}

impl SessionStdin {
    fn new(pipe: Option<ChildStdin>) -> Self {
        Self { pipe, pending: String::new() }
    }
}

pub(crate) struct Session {
    _slot: Reservation,
    tree: ProcessTree,
    pub(crate) owner: String, // 所属客户端作用域
    stdin: Mutex<SessionStdin>,
    out: Arc<SessionOut>,
    pub(crate) last_used: Mutex<Instant>,
    pub(crate) active: AtomicUsize, // 进行中的 write/read 调用数(空闲回收时跳过)
}

/// 标记会话正在被使用(RAII)
pub(crate) struct SessionUse<'a>(&'a Session);

impl<'a> SessionUse<'a> {
    pub(crate) fn new(s: &'a Session) -> SessionUse<'a> {
        s.active.fetch_add(1, Ordering::SeqCst);
        *lock(&s.last_used) = Instant::now();
        SessionUse(s)
    }
}

impl Drop for SessionUse<'_> {
    fn drop(&mut self) {
        *lock(&self.0.last_used) = Instant::now();
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// 追加会话输出;超过 cap 时丢弃最早的一半(对齐到字符边界)
fn push_output(out: &SessionOut, data: &[u8], cap: usize) {
    let mut b = lock(&out.buf);
    if b.bytes.len() + data.len() > cap && !b.bytes.is_empty() {
        let len = b.bytes.len();
        let mut drop_n = (len / 2).max(len + data.len() - cap).min(len);
        while drop_n < len && b.bytes[drop_n] & 0xC0 == 0x80 {
            drop_n += 1;
        }
        b.bytes.drain(..drop_n);
        b.base += drop_n as u64;
    }
    b.bytes.extend(data.iter().copied());
    drop(b);
    out.cv.notify_all();
}

fn session_read_loop<R: Read + Send + 'static>(mut pipe: R, out: Arc<SessionOut>, cap: usize) {
    let mut chunk = [0u8; 16 * 1024];
    loop {
        match pipe.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => push_output(&out, &chunk[..n], cap),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
}

pub(crate) fn shell_open(app: &Shared, scope: &str, shell: Option<&str>, cwd: Option<&str>) -> Result<Value, String> {
    let shell = shell.unwrap_or(if cfg!(windows) { "cmd" } else { "sh" });
    policy_check(&app.cfg, shell, false)?;
    let slot = app
        .session_slots
        .reserve(1)
        .ok_or_else(|| format!("会话数已达上限 {},请先 shell_close 不再使用的会话", app.cfg.max_sessions))?;
    let mut cmd = Command::new(shell);
    cmd.env_remove("BOLT_TOKEN");
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(c) = cwd.or(app.cfg.cwd.as_deref()) {
        if !Path::new(c).is_dir() {
            return Err(format!("工作目录不存在: {c}"));
        }
        cmd.current_dir(c);
    }
    let (child, tree) = spawn_in_tree(&mut cmd).map_err(|e| format!("启动 shell '{shell}' 失败: {e}"))?;
    let mut child = ChildGuard::new(child, tree.clone(), None);
    let pid = tree.pid();
    let stdin = child.child.stdin.take().unwrap();
    let stdout_pipe = child.child.stdout.take().unwrap();
    let stderr_pipe = child.child.stderr.take().unwrap();
    let out = Arc::new(SessionOut::new());
    let cap = app.cfg.session_buffer;
    let r1 = {
        let out1 = out.clone();
        thread::Builder::new()
            .name("bolt-sess-out".into())
            .spawn(move || session_read_loop(stdout_pipe, out1, cap))
            .map_err(|e| format!("创建会话输出线程失败: {e}"))?
    };
    let r2 = {
        let out2 = out.clone();
        thread::Builder::new()
            .name("bolt-sess-err".into())
            .spawn(move || session_read_loop(stderr_pipe, out2, cap))
            .map_err(|e| format!("创建会话错误输出线程失败: {e}"))?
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
            lock(&out_r.buf).exit = Some(info);
            out_r.cv.notify_all();
        })
        .map_err(|e| format!("创建会话收割线程失败: {e}"))?;
    let id = app.next_session.fetch_add(1, Ordering::Relaxed) + 1;
    lock(&app.sessions).insert(
        id,
        Arc::new(Session {
            _slot: slot,
            tree,
            owner: scope.to_string(),
            stdin: Mutex::new(SessionStdin::new(Some(stdin))),
            out,
            last_used: Mutex::new(Instant::now()),
            active: AtomicUsize::new(0),
        }),
    );
    Ok(json!({"session_id": id, "shell": shell, "pid": pid}))
}

pub(crate) fn get_session(app: &Shared, scope: &str, id: u64) -> Result<Arc<Session>, String> {
    match lock(&app.sessions).get(&id) {
        Some(s) if s.owner == scope => Ok(s.clone()),
        _ => Err(format!("会话不存在: {id}")),
    }
}

pub(crate) fn shell_write(app: &App, session: &Session, input: &str, newline: bool) -> Result<Value, String> {
    if lock(&session.out.buf).exit.is_some() {
        return Err("会话已退出".into());
    }
    let mut data = input.to_string();
    if newline && !data.is_empty() && !data.ends_with('\n') {
        data.push('\n');
    }
    // 策略校验与实际写入在同一把 stdin 锁内串行执行,防止并发分片乱序绕过
    let mut stdin_guard = lock(&session.stdin);
    let next_pending = check_shell_input(&app.cfg, &stdin_guard.pending, &data)?;
    let mut stdin = stdin_guard.pipe.take().ok_or("会话标准输入已关闭")?;
    let (tx, rx) = mpsc::channel();
    let n = data.len();
    app.workers
        .submit(move || {
            let r = stdin.write_all(data.as_bytes());
            let _ = tx.send((r, stdin)); // 把 stdin 一起传回,便于后续复用
        })
        .map_err(|e| format!("创建会话写入线程失败: {e}"))?;
    match rx.recv_timeout(SESSION_WRITE_TIMEOUT) {
        Ok((Ok(()), stdin)) => {
            stdin_guard.pipe = Some(stdin);
            stdin_guard.pending = next_pending;
            Ok(json!({"ok": true, "bytes_written": n}))
        }
        Ok((Err(e), _)) => Err(format!("写入失败(会话可能已退出): {e}")),
        Err(_) => Err("写入超时(进程未读取输入),可用 shell_close 关闭会话".into()),
    }
}

/// 直接将会话输出序列化为紧凑 JSON,跳过中间 Value 树并立即释放输出字符串
fn session_read_json(output: String, exit: Option<ExitInfo>, truncated: bool, dropped: u64, cancelled: bool) -> String {
    let mut buf = Vec::with_capacity(output.len() + 160);
    buf.extend_from_slice(br#"{"output":"#);
    let _ = serde_json::to_writer(&mut buf, &output);
    drop(output);
    let _ = write!(&mut buf, r#","exited":{},"exit_code":"#, exit.is_some());
    write_opt_i32(&mut buf, exit.and_then(|e| e.code));
    buf.extend_from_slice(br#","signal":"#);
    write_opt_i32(&mut buf, exit.and_then(|e| e.signal));
    let _ = write!(
        &mut buf,
        r#","truncated":{truncated},"dropped_bytes":{dropped},"cancelled":{cancelled}}}"#
    );
    String::from_utf8(buf).unwrap()
}

pub(crate) fn shell_read(session: &Session, timeout_ms: u64, max_bytes: usize, killable: &Killable) -> String {
    let max_bytes = max_bytes.clamp(1024, MAX_MAX_OUTPUT);
    let deadline = (timeout_ms != 0).then(|| Instant::now() + Duration::from_millis(timeout_ms));
    let out = &session.out;
    let mut b = lock(&out.buf);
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
        let window = b.window(start, take);
        // 2) 不在多字节字符中间切断(会话未结束时,半个字符留到下次)
        if take > 0 && (b.exit.is_none() || take < avail) {
            let t = utf8_complete_len(&window);
            if t > 0 {
                take = t;
            } else if b.exit.is_none() {
                take = 0;
            }
        }
        if take > 0 || dropped > 0 {
            let mut text = String::from_utf8_lossy(&window[..take]).into_owned();
            drop(window);
            b.read += take as u64;
            let more = ((b.read - b.base) as usize) < b.bytes.len();
            // 还有未读输出时不报告退出,避免调用方提前停止读取
            let exit = if more { None } else { b.exit };
            drop(b);
            if dropped > 0 {
                text.insert_str(0, &format!("[…输出过多,已丢弃 {dropped} 字节未读输出…]\n"));
            }
            return session_read_json(text, exit, more, dropped, false);
        }
        drop(window);
        // 3) 无新输出但已退出
        if b.exit.is_some() {
            return session_read_json(String::new(), b.exit, false, 0, false);
        }
        if killable.is_killed() {
            return session_read_json(String::new(), None, false, 0, true);
        }
        // 4) 等待新输出或退出(分片等待,以便响应取消)
        let wait = match deadline {
            Some(d) => {
                let w = d.saturating_duration_since(Instant::now());
                if w.is_zero() {
                    return session_read_json(String::new(), None, false, 0, false);
                }
                w
            }
            None => Duration::from_secs(3600),
        };
        b = wait_timeout(&out.cv, b, wait.min(Duration::from_millis(200)));
    }
}

/// 杀掉会话进程树并关闭 stdin(已退出的会话不再发信号,避免 Unix pid 复用误杀)
pub(crate) fn close_session(s: &Session) {
    if lock(&s.out.buf).exit.is_none() {
        s.tree.kill();
    }
    drop(lock(&s.stdin).pipe.take()); // 关闭 stdin,子进程看到 EOF
}

pub(crate) fn shell_close(app: &Shared, scope: &str, id: u64) -> Result<Value, String> {
    let s = {
        let mut m = lock(&app.sessions);
        match m.get(&id) {
            Some(s) if s.owner == scope => m.remove(&id).unwrap(),
            _ => return Err(format!("会话不存在: {id}")),
        }
    };
    close_session(&s);
    Ok(json!({"closed": true, "session_id": id}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    #[cfg(unix)]
    use crate::mcp::cleanup_scope;
    use crate::tests::app_with;
    #[cfg(unix)]
    use crate::tests::{call_val, ctx, sc};
    use crate::Quota;

    fn shell_read_val(session: &Session, timeout_ms: u64, max_bytes: usize, killable: &Killable) -> Value {
        serde_json::from_str(&shell_read(session, timeout_ms, max_bytes, killable)).unwrap()
    }

    #[test]
    fn test_session_slots() {
        let count = Quota::new(1);
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let count = count.clone();
                thread::spawn(move || count.reserve(1))
            })
            .collect();
        let held: Vec<_> = threads.into_iter().filter_map(|t| t.join().unwrap()).collect();
        assert_eq!(held.len(), 1);
        assert_eq!(count.used(), 1);
        drop(held);
        assert_eq!(count.used(), 0);
        let app = app_with(Config::default());
        assert!(shell_open(&app, "test", None, Some("")).is_err());
        assert_eq!(app.session_slots.used(), 0);
    }

    #[test]
    fn test_session_ring_wrap() {
        let mut bytes = VecDeque::with_capacity(8);
        bytes.extend(b"1234567".iter().copied());
        bytes.drain(..6);
        bytes.extend("你好".as_bytes().iter().copied());
        let buf = SessBuf { bytes, base: 6, read: 7, exit: None };
        assert_eq!(buf.window(0, 1).as_ref(), b"7");
        assert_eq!(buf.window(1, 6).as_ref(), "你好".as_bytes());
        assert_eq!(buf.window(4, 3).as_ref(), "好".as_bytes());
        assert_eq!(buf.window(7, 0).len(), 0);
    }

    #[test]
    fn test_session_buffer() {
        let out = Arc::new(SessionOut::new());
        let s = Session {
            _slot: Quota::new(1).reserve(1).unwrap(),
            tree: ProcessTree::empty(),
            owner: "t".into(),
            stdin: Mutex::new(SessionStdin::new(None)),
            out: out.clone(),
            last_used: Mutex::new(Instant::now()),
            active: AtomicUsize::new(0),
        };
        let k = Killable::default();
        push_output(&out, b"hello ", 1024);
        assert_eq!(shell_read_val(&s, 10, 1 << 20, &k)["output"], "hello ");
        // 半个汉字不返回,补齐后一起返回
        let ni = "你好世界".as_bytes();
        push_output(&out, &ni[..4], 1024);
        assert_eq!(shell_read_val(&s, 50, 1 << 20, &k)["output"], "你");
        push_output(&out, &ni[4..], 1024);
        assert_eq!(shell_read_val(&s, 50, 1 << 20, &k)["output"], "好世界");
        // 未读输出被裁剪:报告丢弃量,且只报告一次
        let out2 = Arc::new(SessionOut::new());
        let s2 = Session { out: out2.clone(), ..s };
        push_output(&out2, b"AAAAAAAAAA", 16);
        push_output(&out2, b"BBBBBBBBBB", 16);
        let r = shell_read_val(&s2, 10, 1 << 20, &k);
        assert_eq!(r["dropped_bytes"], 5);
        assert!(r["output"].as_str().unwrap().ends_with("AAAAABBBBBBBBBB"), "{r}");
        let r = shell_read_val(&s2, 10, 1 << 20, &k);
        assert_eq!(r["output"], "");
        assert_eq!(r["dropped_bytes"], 0);
        // 已读部分被裁剪:读取位置不受影响
        push_output(&out2, b"CCCCCCCCCC", 16);
        let r = shell_read_val(&s2, 10, 1 << 20, &k);
        assert_eq!(r["output"], "CCCCCCCCCC");
        assert_eq!(r["dropped_bytes"], 0);
        // 退出
        lock(&out2.buf).exit = Some(ExitInfo { code: None, signal: Some(9) });
        out2.cv.notify_all();
        let r = shell_read_val(&s2, 0, 1 << 20, &k);
        assert_eq!(r["exited"], true);
        assert_eq!(r["signal"], 9);
        // 取消:timeout=0 的阻塞读也能返回
        let k2 = Killable::default();
        k2.kill(true);
        let r = shell_read_val(&Session { out: Arc::new(SessionOut::new()), ..s2 }, 0, 1 << 20, &k2);
        assert_eq!(r["cancelled"], true);
    }

    #[cfg(unix)]
    #[test]
    fn test_shell_session() {
        let app = app_with(Config::default());
        let c = ctx("t");
        let call = |name: &str, args: Value| call_val(&app, &c, name, &args, None, None).unwrap();
        let r = call("shell_open", json!({"shell": "sh"}));
        assert!(r["content"].is_array(), "{r}");
        let sid = sc(&r)["session_id"].as_u64().unwrap();
        // 其他作用域看不到这个会话
        let other = call_val(&app, &ctx("other"), "shell_read", &json!({"session_id": sid}), None, None).unwrap();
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
