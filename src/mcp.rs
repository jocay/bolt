//! JSON-RPC 2.0 / MCP 协议辅助、工具表生成、请求分发与客户端作用域(Mcp-Session-Id)管理。

use std::io::Write;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use serde_json::{json, Value};

use crate::config::{
    Config, Mode, DEFAULT_MAX_OUTPUT, JANITOR_INTERVAL, LATEST_PROTOCOL, MAX_MAX_OUTPUT, MAX_MCP_SESSIONS,
    MAX_TIMEOUT_MS, MCP_SESSION_IDLE, PROTOCOL_VERSIONS, SESSION_IDLE, SMALL_REQUEST, STDIO_SCOPE, VERSION,
};
use crate::exec::{exec, parse_run_params, run_result_json};
use crate::files::{file_link, file_read, file_stat, file_write, files_enabled};
use crate::policy::policy_check;
use crate::process::Killable;
use crate::session::{close_session, get_session, shell_close, shell_open, shell_read, shell_write, Session, SessionUse};
use crate::util::{lock, random_hex};
use crate::{inflight_key, register_inflight, unregister_inflight, Ctx, Shared};

pub(crate) fn rpc_error(id: &Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

pub(crate) const PARSE_ERROR: &str =
    r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}"#;

/// 工具执行结果:OkJson 已序列化为紧凑 JSON,封装响应时只需转义一次 content.text 并直接拼接 structuredContent
pub(crate) enum ToolOut {
    OkJson(String),
    Raw(Value),
}

#[cfg(test)]
impl ToolOut {
    pub(crate) fn into_value(self) -> Value {
        let s = call_response_json(&Value::Null, Ok(Ok(self)));
        let mut v: Value = serde_json::from_str(&s).unwrap();
        v["result"].take()
    }
}

/// 工具执行错误(非协议错误):结果中 isError: true
pub(crate) fn tool_error(msg: &str) -> ToolOut {
    ToolOut::Raw(json!({"content": [{"type": "text", "text": msg}], "isError": true}))
}

/// 工具成功结果:序列化一次即释放中间 Value,避免大结果在内存中多份驻留
pub(crate) fn tool_ok(v: Value) -> ToolOut {
    ToolOut::OkJson(v.to_string())
}

fn wrap(r: Result<Value, String>) -> ToolOut {
    match r {
        Ok(v) => tool_ok(v),
        Err(e) => tool_error(&e),
    }
}

pub(crate) fn write_opt_i32(buf: &mut Vec<u8>, v: Option<i32>) {
    match v {
        Some(n) => {
            let _ = write!(buf, "{n}");
        }
        None => buf.extend_from_slice(b"null"),
    }
}

pub(crate) fn write_opt_str(buf: &mut Vec<u8>, v: Option<&str>) {
    match v {
        Some(s) => {
            let _ = serde_json::to_writer(buf, s);
        }
        None => buf.extend_from_slice(b"null"),
    }
}

fn write_rpc_raw(id: &Value, result_json: &str) -> String {
    let mut buf = Vec::with_capacity(result_json.len() + 64);
    buf.extend_from_slice(br#"{"jsonrpc":"2.0","id":"#);
    let _ = serde_json::to_writer(&mut buf, id);
    buf.extend_from_slice(br#","result":"#);
    buf.extend_from_slice(result_json.as_bytes());
    buf.push(b'}');
    String::from_utf8(buf).unwrap()
}

pub(crate) type ArgResult<T> = Result<T, (i64, String)>;

pub(crate) fn req_str<'a>(a: &'a Value, k: &str) -> ArgResult<&'a str> {
    a.get(k)
        .and_then(Value::as_str)
        .ok_or_else(|| (-32602, format!("'{k}' 必须是字符串")))
}

pub(crate) fn opt_str<'a>(a: &'a Value, k: &str) -> ArgResult<Option<&'a str>> {
    match a.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_str().map(Some).ok_or_else(|| (-32602, format!("'{k}' 必须是字符串"))),
    }
}

pub(crate) fn req_u64(a: &Value, k: &str) -> ArgResult<u64> {
    a.get(k)
        .and_then(Value::as_u64)
        .ok_or_else(|| (-32602, format!("'{k}' 必须是非负整数")))
}

pub(crate) fn opt_u64(a: &Value, k: &str) -> ArgResult<Option<u64>> {
    match a.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_u64().map(Some).ok_or_else(|| (-32602, format!("'{k}' 必须是非负整数"))),
    }
}

pub(crate) fn opt_bool(a: &Value, k: &str) -> ArgResult<Option<bool>> {
    match a.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_bool().map(Some).ok_or_else(|| (-32602, format!("'{k}' 必须是布尔值"))),
    }
}

// ---------------------------------------------------------------------------
// 工具列表(按配置生成)
// ---------------------------------------------------------------------------

pub(crate) fn build_tools(cfg: &Config) -> Value {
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
                    "timeout_ms": {"type": "integer", "minimum": 0, "maximum": MAX_TIMEOUT_MS, "description": "等待毫秒,默认 5000,0=等到退出"},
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
pub(crate) fn exec_tool_call(
    app: &Shared,
    ctx: &Ctx,
    name: &str,
    args: &Value,
    progress: Option<&Value>,
    killable: Option<&Arc<Killable>>,
) -> ArgResult<ToolOut> {
    let local_k;
    let k = match killable {
        Some(k) => k,
        None => {
            local_k = Arc::new(Killable::default());
            &local_k
        }
    };
    let cfg = &app.cfg;
    match name {
        "run_command" => {
            let req = parse_run_params(args, cfg).map_err(|e| (-32602, e))?;
            if let Err(e) = policy_check(cfg, &req.command, req.shell) {
                return Ok(tool_error(&e));
            }
            // stdout/stderr 各有一份独立捕获缓冲,必须在启动子进程前预留。
            let Some(_capture) = app.buffers.reserve(req.max_output * 2) else {
                return Ok(tool_error("缓冲额度不足,请降低 max_output_bytes 或稍后重试"));
            };
            Ok(match exec(&req, k, progress, &ctx.sink) {
                Ok(o) => ToolOut::OkJson(run_result_json(o, req.cwd.as_deref())),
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
            Ok(wrap(shell_write(app, &s, input, newline)))
        }
        "shell_read" => {
            let id = req_u64(args, "session_id")?;
            let timeout_ms = opt_u64(args, "timeout_ms")?.unwrap_or(5000);
            if timeout_ms > MAX_TIMEOUT_MS {
                return Err((-32602, format!("'timeout_ms' 不能超过 {MAX_TIMEOUT_MS}")));
            }
            let max_bytes = opt_u64(args, "max_bytes")?
                .map(|n| usize::try_from(n).unwrap_or(MAX_MAX_OUTPUT))
                .unwrap_or(DEFAULT_MAX_OUTPUT);
            let s = match get_session(app, &ctx.scope, id) {
                Ok(s) => s,
                Err(e) => return Ok(tool_error(&e)),
            };
            let _u = SessionUse::new(&s);
            Ok(ToolOut::OkJson(shell_read(&s, timeout_ms, max_bytes, k)))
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

pub(crate) fn call_response_json(id: &Value, r: std::thread::Result<ArgResult<ToolOut>>) -> String {
    match r {
        Ok(Ok(ToolOut::OkJson(inner))) => {
            // 仅对 inner 做一次字符串转义写 content.text,structuredContent 直接字节拼接,随后立即释放 inner
            let mut buf = Vec::with_capacity(inner.len() * 2 + 128);
            buf.extend_from_slice(br#"{"jsonrpc":"2.0","id":"#);
            let _ = serde_json::to_writer(&mut buf, id);
            buf.extend_from_slice(br#","result":{"content":[{"type":"text","text":"#);
            let _ = serde_json::to_writer(&mut buf, &inner);
            buf.extend_from_slice(br#"}],"structuredContent":"#);
            buf.extend_from_slice(inner.as_bytes());
            buf.extend_from_slice(b"}}");
            drop(inner);
            String::from_utf8(buf).unwrap()
        }
        Ok(Ok(ToolOut::Raw(v))) => {
            let mut buf = Vec::with_capacity(256);
            buf.extend_from_slice(br#"{"jsonrpc":"2.0","id":"#);
            let _ = serde_json::to_writer(&mut buf, id);
            buf.extend_from_slice(br#","result":"#);
            let _ = serde_json::to_writer(&mut buf, &v);
            buf.push(b'}');
            drop(v);
            String::from_utf8(buf).unwrap()
        }
        Ok(Err((code, msg))) => rpc_error(id, code, &msg).to_string(),
        Err(_) => rpc_error(id, -32603, "internal error").to_string(),
    }
}

/// 处理 messages,返回需要发送的 JSON-RPC 紧凑响应串(通知/异步工具调用返回 None)
pub(crate) fn process_message(v: &Value, app: &Shared, ctx: &Ctx, stdio_len: Option<usize>) -> Option<String> {
    let obj = match v.as_object() {
        Some(o) => o,
        None => return Some(rpc_error(&Value::Null, -32600, "invalid request").to_string()),
    };
    let method = match obj.get("method").and_then(Value::as_str) {
        Some(m) => m,
        None => return Some(rpc_error(obj.get("id").unwrap_or(&Value::Null), -32600, "invalid request").to_string()),
    };
    let params = obj.get("params").unwrap_or(&Value::Null);
    let id = obj.get("id").cloned();

    if id.is_none() {
        // 通知
        match method {
            "notifications/initialized" => {}
            "notifications/cancelled" => {
                if let Some(rid) = params.get("requestId") {
                    let key = inflight_key(&ctx.scope, rid);
                    if let Some(k) = lock(&app.inflight).get(&key).cloned() {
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
        "initialize" => write_rpc_raw(&id, &initialize_result(params).to_string()),
        "ping" | "shutdown" => write_rpc_raw(&id, "{}"),
        "tools/list" => write_rpc_raw(&id, &app.tools_json),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = params.get("arguments").unwrap_or(&Value::Null);
            let progress = params.get("_meta").and_then(|m| m.get("progressToken"));
            let Some(slot) = app.calls.reserve(1) else {
                let msg = format!("服务器繁忙:同时进行的工具调用已达上限 {},请稍后重试", app.cfg.max_calls);
                return Some(call_response_json(&id, Ok(Ok(tool_error(&msg)))));
            };
            if let Some(len) = stdio_len {
                // stdio 模式:worker 线程执行,完成后经 sink 发响应(不阻塞主循环)
                let Some(input) = app.buffers.reserve(len.saturating_sub(SMALL_REQUEST)) else {
                    return Some(call_response_json(&id, Ok(Ok(tool_error("请求缓冲额度不足,请稍后重试")))));
                };
                let k = register_inflight(app, &ctx.scope, &id);
                let (name, args, progress) = (name.to_owned(), args.clone(), progress.cloned());
                let (app2, ctx2, id2, k2) = (app.clone(), ctx.clone(), id.clone(), k.clone());
                let spawned = app.workers.submit(move || {
                    let _guards = (slot, input);
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        exec_tool_call(&app2, &ctx2, &name, &args, progress.as_ref(), Some(&k2))
                    }));
                    unregister_inflight(&app2, &ctx2.scope, &id2, &k2);
                    ctx2.sink.send(call_response_json(&id2, r));
                });
                if spawned.is_err() {
                    unregister_inflight(app, &ctx.scope, &id, &k);
                    return Some(rpc_error(&id, -32603, "无法创建工作线程").to_string());
                }
                return None;
            }
            let _slot = slot;
            let k = register_inflight(app, &ctx.scope, &id);
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                exec_tool_call(app, ctx, name, args, progress, Some(&k))
            }));
            unregister_inflight(app, &ctx.scope, &id, &k);
            call_response_json(&id, r)
        }
        _ => rpc_error(&id, -32601, &format!("method not found: {method}")).to_string(),
    };
    Some(resp)
}

// ---------------------------------------------------------------------------
// 客户端作用域(HTTP 的 Mcp-Session-Id)
// ---------------------------------------------------------------------------

/// 新建 MCP 会话;超过上限时淘汰最久未活动的会话
pub(crate) fn create_mcp_session(app: &Shared) -> String {
    let id = random_hex(16);
    let evicted = {
        let mut m = lock(&app.mcp_sessions);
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

pub(crate) fn touch_mcp_session(app: &Shared, id: &str) -> bool {
    match lock(&app.mcp_sessions).get_mut(id) {
        Some(t) => {
            *t = Instant::now();
            true
        }
        None => false,
    }
}

pub(crate) fn terminate_mcp_session(app: &Shared, id: &str) -> bool {
    let existed = lock(&app.mcp_sessions).remove(id).is_some();
    if existed {
        cleanup_scope(app, id);
    }
    existed
}

/// 释放某个客户端作用域的全部资源:进行中的调用、shell 会话、GET 流
pub(crate) fn cleanup_scope(app: &Shared, scope: &str) {
    let prefix = format!("{scope}\n");
    let ks: Vec<Arc<Killable>> = lock(&app.inflight)
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .map(|(_, v)| v.clone())
        .collect();
    for k in ks {
        k.kill(true);
    }
    let ss: Vec<Arc<Session>> = {
        let mut m = lock(&app.sessions);
        let ids: Vec<u64> = m.iter().filter(|(_, s)| s.owner == scope).map(|(id, _)| *id).collect();
        ids.iter().filter_map(|id| m.remove(id)).collect()
    };
    for s in ss {
        close_session(&s);
    }
    app.hub.drop_scope(scope);
}

/// 后台回收:空闲的 shell 会话与过期的 MCP 会话
pub(crate) fn janitor_loop(app: Shared) {
    loop {
        thread::sleep(JANITOR_INTERVAL);
        if app.exit_flag.load(Ordering::SeqCst) {
            return;
        }
        let stale: Vec<Arc<Session>> = {
            let mut m = lock(&app.sessions);
            let ids: Vec<u64> = m
                .iter()
                .filter(|(_, s)| s.active.load(Ordering::SeqCst) == 0 && lock(&s.last_used).elapsed() > SESSION_IDLE)
                .map(|(id, _)| *id)
                .collect();
            ids.iter().filter_map(|id| m.remove(id)).collect()
        };
        for s in stale {
            close_session(&s);
        }
        let expired: Vec<String> = {
            let mut m = lock(&app.mcp_sessions);
            let ids: Vec<String> = m
                .iter()
                .filter(|(_, t)| t.elapsed() > MCP_SESSION_IDLE)
                .map(|(k, _)| k.clone())
                .collect();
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{app_with, call_val, ctx, process_val};

    #[test]
    fn test_dispatch_basic() {
        let app = app_with(Config::default());
        let c = ctx("t");
        // ping
        let v: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#).unwrap();
        let r = process_val(&v, &app, &c, None).unwrap();
        assert_eq!(r["result"], json!({}));
        assert_eq!(r["id"], json!(1));
        // initialize
        let v: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}"#,
        )
        .unwrap();
        let r = process_val(&v, &app, &c, None).unwrap();
        assert_eq!(r["result"]["protocolVersion"], "2024-11-05");
        assert_eq!(r["result"]["serverInfo"]["name"], "bolt");
        // tools/list:stdio 模式有文件工具但没有 file_link
        let v: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#).unwrap();
        let r = process_val(&v, &app, &c, None).unwrap();
        let names: Vec<&str> = r["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            ["run_command", "shell_open", "shell_write", "shell_read", "shell_close", "file_read", "file_write", "file_stat"]
        );
        // 未知方法
        let v: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","id":4,"method":"nope"}"#).unwrap();
        let r = process_val(&v, &app, &c, None).unwrap();
        assert_eq!(r["error"]["code"], -32601);
        // 未知工具
        let v: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nope","arguments":{}}}"#,
        )
        .unwrap();
        let r = process_val(&v, &app, &c, None).unwrap();
        assert_eq!(r["error"]["code"], -32602);
        // 参数错误
        let v: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"run_command","arguments":{}}}"#,
        )
        .unwrap();
        let r = process_val(&v, &app, &c, None).unwrap();
        assert_eq!(r["error"]["code"], -32602);
        // HTTP 客户端发 notifications/exit 不能关停服务
        let v: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","method":"notifications/exit"}"#).unwrap();
        assert!(process_val(&v, &app, &c, None).is_none());
        assert!(!app.exit_flag.load(Ordering::SeqCst));
        // 解析失败走 PARSE_ERROR
        assert!(PARSE_ERROR.contains("-32700"));
        // HTTP 模式才有 file_link;白名单且无 --file-root 时文件工具被禁用
        let http = app_with(Config {
            mode: Mode::Http("127.0.0.1:0".into()),
            ..Default::default()
        });
        assert!(http.tools_json.contains("file_link"));
        let locked = app_with(Config {
            allow: vec!["git".into()],
            ..Default::default()
        });
        assert!(!locked.tools_json.contains("file_read"));
        let r = call_val(&locked, &c, "file_read", &json!({"path": "/etc/hosts"}), None, None).unwrap();
        assert_eq!(r["isError"], true);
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
        let cancel: Value =
            serde_json::from_str(r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}"#).unwrap();
        process_message(&cancel, &app, &ctx(&b), None);
        assert!(!ka.is_killed());
        assert!(kb.is_killed());
        // 终止会话:进行中的调用被取消
        assert!(terminate_mcp_session(&app, &a));
        assert!(ka.is_killed());
        assert!(!touch_mcp_session(&app, &a));
    }
}
