//! run_command 执行引擎:命令参数解析、并发管道排空、超时与进度推送、结果直出序列化。

use std::io::{self, Read, Write};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::config::{Config, MAX_MAX_OUTPUT, MAX_TIMEOUT_MS, PIPE_DRAIN_GRACE, PROGRESS_INTERVAL};
use crate::mcp::{write_opt_i32, write_opt_str};
use crate::process::{exit_signal, spawn_in_tree, ChildGuard, Killable};
use crate::util::{buf_text, lock};
use crate::Sink;

pub(crate) struct RunReq {
    pub(crate) command: String,
    pub(crate) args: Vec<String>,
    pub(crate) shell: bool,
    pub(crate) cwd: Option<String>,
    pub(crate) env: Vec<(String, String)>,
    pub(crate) timeout_ms: u64, // 0 = 无限
    pub(crate) max_output: usize,
}

pub(crate) fn parse_run_params(p: &Value, cfg: &Config) -> Result<RunReq, String> {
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
            let n = v.as_u64().ok_or("'max_output_bytes' 必须是整数")?;
            if !(1024..=MAX_MAX_OUTPUT as u64).contains(&n) {
                return Err(format!("'max_output_bytes' 必须在 1024..={MAX_MAX_OUTPUT}"));
            }
            n as usize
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

pub(crate) struct ExecOutcome {
    pub(crate) exit_code: Option<i32>,
    pub(crate) signal: Option<i32>,
    pub(crate) timed_out: bool,
    pub(crate) cancelled: bool,
    pub(crate) draining_pipes: usize,
    pub(crate) duration_ms: u64,
    pub(crate) stdout: String,
    pub(crate) stderr: String,
    pub(crate) trunc_out: bool,
    pub(crate) trunc_err: bool,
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
                let mut b = lock(&out);
                if detached.load(Ordering::Relaxed) {
                    continue;
                }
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

/// 收割线程一发来退出状态就返回。进度只在等待期间推送,超时按固定截止时间计算。
fn wait_command(
    rx: &mpsc::Receiver<io::Result<ExitStatus>>,
    timeout_ms: u64,
    killable: &Killable,
    progress: Option<&Value>,
    total: &AtomicU64,
    sink: &Sink,
) -> Result<(ExitStatus, bool), String> {
    let deadline = (timeout_ms != 0).then(|| Instant::now() + Duration::from_millis(timeout_ms));
    let mut last = 0;
    let mut timed_out = false;
    let status = loop {
        let left = deadline.map(|end| end.saturating_duration_since(Instant::now()));
        let wait = match (left, progress) {
            (None, None) => break rx.recv().map_err(|_| "收割线程提前退出")?,
            (Some(d), None) => d,
            (d, Some(_)) => d.unwrap_or(PROGRESS_INTERVAL).min(PROGRESS_INTERVAL),
        };
        match rx.recv_timeout(wait) {
            Ok(status) => break status,
            Err(mpsc::RecvTimeoutError::Disconnected) => return Err("收割线程提前退出".into()),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        if deadline.is_some_and(|end| Instant::now() >= end) {
            timed_out = true;
            killable.kill(false);
            break rx.recv().map_err(|_| "收割线程提前退出")?;
        }
        if let Some(token) = progress {
            let t = total.load(Ordering::Relaxed);
            if t != last {
                last = t;
                sink.progress(
                    json!({
                        "jsonrpc": "2.0", "method": "notifications/progress",
                        "params": {"progressToken": token, "progress": t, "message": format!("已读取 {t} 字节输出")}
                    })
                    .to_string(),
                );
            }
        }
    };
    status.map(|s| (s, timed_out)).map_err(|e| format!("等待命令退出失败: {e}"))
}

pub(crate) fn exec(
    req: &RunReq,
    killable: &Arc<Killable>,
    progress: Option<&Value>,
    sink: &Sink,
) -> Result<ExecOutcome, String> {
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
    cmd.envs(req.env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .env_remove("BOLT_TOKEN");

    let start = Instant::now();
    let (child, tree) = spawn_in_tree(&mut cmd).map_err(|e| format!("启动命令失败: {e}"))?;
    let mut child = ChildGuard::new(child, tree, Some(killable.clone()));

    let out_buf = Arc::new(Mutex::new(OutBuf::default()));
    let err_buf = Arc::new(Mutex::new(OutBuf::default()));
    let total = Arc::new(AtomicU64::new(0));
    let detached_flag = Arc::new(AtomicBool::new(false));
    let (fin_tx, fin_rx) = mpsc::channel::<()>();

    let stdout_pipe = child.child.stdout.take().unwrap();
    let stderr_pipe = child.child.stderr.take().unwrap();
    let t_out = {
        let (buf, total, det, fin) = (out_buf.clone(), total.clone(), detached_flag.clone(), fin_tx.clone());
        let cap = req.max_output;
        thread::Builder::new()
            .name("bolt-out".into())
            .spawn(move || pipe_read_loop(stdout_pipe, buf, total, cap, det, fin))
            .map_err(|e| format!("创建标准输出读取线程失败: {e}"))?
    };
    let t_err = {
        let (buf, total, det, fin) = (err_buf.clone(), total.clone(), detached_flag.clone(), fin_tx);
        let cap = req.max_output;
        thread::Builder::new()
            .name("bolt-err".into())
            .spawn(move || pipe_read_loop(stderr_pipe, buf, total, cap, det, fin))
            .map_err(|e| format!("创建标准错误读取线程失败: {e}"))?
    };

    let result = if req.timeout_ms == 0 && progress.is_none() {
        child.wait().map(|s| (s, false)).map_err(|e| format!("等待命令退出失败: {e}"))
    } else {
        let (tx, rx) = mpsc::channel();
        let reaper = thread::Builder::new()
            .name("bolt-reaper".into())
            .spawn(move || {
                let _ = tx.send(child.wait());
            })
            .map_err(|e| format!("创建收割线程失败: {e}"))?;
        let result = wait_command(&rx, req.timeout_ms, killable, progress, &total, sink);
        let _ = reaper.join();
        result
    };
    let (status, timed_out) = result?;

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
    // 后台进程可能长时间持有管道。移走已捕获的数据,使排空线程不再保留大块内存。
    let take_text = |buf: &Mutex<OutBuf>| {
        let b = std::mem::take(&mut *lock(buf));
        (buf_text(b.bytes, b.truncated || detached), b.truncated)
    };
    let (stdout, trunc_out) = take_text(&out_buf);
    let (stderr, trunc_err) = take_text(&err_buf);

    Ok(ExecOutcome {
        exit_code: status.code(),
        signal: exit_signal(&status),
        timed_out,
        cancelled: killable.is_cancelled(),
        draining_pipes: 2 - finished,
        duration_ms: start.elapsed().as_millis() as u64,
        stdout,
        stderr,
        trunc_out,
        trunc_err,
    })
}

/// 直接将命令结果序列化为紧凑 JSON,跳过中间 Value 树并尽快释放 stdout/stderr 内存
pub(crate) fn run_result_json(o: ExecOutcome, cwd: Option<&str>) -> String {
    let mut buf = Vec::with_capacity(o.stdout.len() + o.stderr.len() + 256);
    buf.extend_from_slice(br#"{"exit_code":"#);
    write_opt_i32(&mut buf, o.exit_code);
    buf.extend_from_slice(br#","signal":"#);
    write_opt_i32(&mut buf, o.signal);
    let _ = write!(
        &mut buf,
        r#","timed_out":{},"cancelled":{},"detached":{},"draining_pipes":{},"duration_ms":{},"truncated_stdout":{},"truncated_stderr":{},"cwd":"#,
        o.timed_out,
        o.cancelled,
        o.draining_pipes > 0,
        o.draining_pipes,
        o.duration_ms,
        o.trunc_out,
        o.trunc_err,
    );
    write_opt_str(&mut buf, cwd);
    buf.extend_from_slice(br#","stdout":"#);
    let _ = serde_json::to_writer(&mut buf, &o.stdout);
    drop(o.stdout);
    buf.extend_from_slice(br#","stderr":"#);
    let _ = serde_json::to_writer(&mut buf, &o.stderr);
    drop(o.stderr);
    buf.push(b'}');
    String::from_utf8(buf).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::{call_response_json, ToolOut};
    #[cfg(unix)]
    use crate::tests::{app_with, call_val, ctx, sc};
    #[cfg(unix)]
    use crate::Shared;

    #[test]
    fn test_direct_json_serialization() {
        let out = run_result_json(
            ExecOutcome {
                exit_code: Some(0),
                signal: None,
                timed_out: false,
                cancelled: false,
                draining_pipes: 1,
                duration_ms: 12,
                stdout: "line1\n\"quoted\"\\中文".into(),
                stderr: String::new(),
                trunc_out: false,
                trunc_err: true,
            },
            Some("/tmp/a\"b"),
        );
        let resp_s = call_response_json(&json!("req-1"), Ok(Ok(ToolOut::OkJson(out))));
        let resp: Value = serde_json::from_str(&resp_s).unwrap();
        assert_eq!(resp["id"], "req-1");
        let text_parsed: Value = serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text_parsed, resp["result"]["structuredContent"]);
        assert_eq!(text_parsed["stdout"], "line1\n\"quoted\"\\中文");
        assert_eq!(text_parsed["cwd"], "/tmp/a\"b");
        assert_eq!(text_parsed["detached"], true);
        assert_eq!(text_parsed["draining_pipes"], 1);
        assert_eq!(text_parsed["truncated_stderr"], true);
    }

    #[cfg(unix)]
    #[test]
    fn test_run_command_basic() {
        let app = app_with(Config {
            timeout_ms: 5000,
            ..Default::default()
        });
        let c = ctx("t");
        let run = |a: &Shared, args: Value| call_val(a, &c, "run_command", &args, None, None).unwrap();
        let r = run(&app, json!({"command": "echo hello && printf err >&2 && exit 3"}));
        assert_eq!(r["isError"], Value::Null);
        assert_eq!(sc(&r)["exit_code"], 3);
        assert_eq!(sc(&r)["stdout"], "hello\n");
        assert_eq!(sc(&r)["stderr"], "err");
        assert!(!sc(&r)["timed_out"].as_bool().unwrap());
        // 超时
        let r = run(&app, json!({"command": "sleep 10", "timeout_ms": 300}));
        assert_eq!(sc(&r)["timed_out"], true);
        let r = call_val(
            &app,
            &c,
            "run_command",
            &json!({"command": "printf started; sleep 10", "timeout_ms": 350}),
            Some(&json!(7)),
            None,
        )
        .unwrap();
        assert_eq!(sc(&r)["timed_out"], true);
        assert_eq!(sc(&r)["cancelled"], false);
        assert_eq!(sc(&r)["stdout"], "started");
        // shell=false 直接执行
        let r = run(&app, json!({"command": "echo", "args": ["direct"], "shell": false}));
        assert_eq!(sc(&r)["stdout"], "direct\n");
        // 后台进程占用管道:不再阻塞到后台进程结束
        let t = Instant::now();
        let r = run(&app, json!({"command": "(sleep 3; echo late) & echo now"}));
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        assert_eq!(sc(&r)["stdout"], "now\n");
        assert_eq!(sc(&r)["detached"], true);
        assert!(matches!(sc(&r)["draining_pipes"].as_u64(), Some(1 | 2)));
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
}
