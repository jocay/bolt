//! Streamable HTTP 传输:手写 HTTP/1.1(兼容 HTTP/1.0)、chunked/定长体、CORS/Origin 防护、
//! Bearer 与签名直传认证、SSE 推流、/mcp 与 /files 路由处理。

use std::borrow::Cow;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::config::{
    Config, ANON_SCOPE, HEAD_TIMEOUT, IO_TIMEOUT, MAX_HTTP_BODY, MAX_HTTP_HEAD, PROTOCOL_VERSIONS, SMALL_REQUEST,
    SSE_HEARTBEAT, SSE_QUEUE, VERSION,
};
use crate::files::{
    display_path, files_enabled, io_ferr, is_too_large, link_sig, resolve_path, write_file, WriteMode, TOO_LARGE,
};
use crate::mcp::{create_mcp_session, process_message, rpc_error, terminate_mcp_session, touch_mcp_session};
use crate::util::{ct_eq, parse_query, pct_encode, unix_now};
use crate::{App, Ctx, Shared, Sink};

struct ReqHead {
    method: String,
    path: String,
    query: String,
    conn_close: bool,
    headers: HashMap<String, String>,
}

fn read_http_head<R: Read>(
    r: &mut BufReader<R>,
    mut set_timeout: impl FnMut(&R, Duration) -> io::Result<()>,
) -> io::Result<Option<Vec<u8>>> {
    // 保留 keep-alive 空闲时间。首字节到达后,每次底层读取只允许使用剩余时间。
    if r.fill_buf()?.is_empty() {
        return Ok(None);
    }
    let deadline = Instant::now() + HEAD_TIMEOUT;
    let mut buf = Vec::with_capacity(512);
    let mut changed_timeout = false;
    loop {
        let left = MAX_HTTP_HEAD - buf.len();
        if left == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "header too large"));
        }
        if r.buffer().is_empty() {
            let time = deadline.saturating_duration_since(Instant::now());
            if time.is_zero() {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "请求头读取超时"));
            }
            set_timeout(r.get_ref(), time)?;
            changed_timeout = true;
        }
        let available = r.fill_buf()?;
        if available.is_empty() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "请求头不完整"));
        }
        let bytes = &available[..left.min(available.len())];
        let n = bytes.iter().position(|&c| c == b'\n').map_or(bytes.len(), |i| i + 1);
        buf.extend_from_slice(&bytes[..n]);
        r.consume(n);
        if buf.ends_with(b"\n\n") || buf.ends_with(b"\r\n\r\n") {
            if changed_timeout {
                set_timeout(r.get_ref(), IO_TIMEOUT)?;
            }
            return Ok(Some(buf));
        }
    }
}

fn header_has_token(val: &str, token: &str) -> bool {
    val.split(',').any(|p| p.trim().eq_ignore_ascii_case(token))
}

fn parse_http_head(buf: &[u8]) -> Result<ReqHead, ()> {
    let s = std::str::from_utf8(buf).map_err(|_| ())?;
    let mut lines = s.lines();
    let req_line = lines.next().ok_or(())?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next().ok_or(())?.to_string();
    let raw_path = parts.next().ok_or(())?;
    let version = parts.next().ok_or(())?;
    if parts.next().is_some() || !matches!(version, "HTTP/1.1" | "HTTP/1.0") {
        return Err(());
    }
    let (path, query) = raw_path.split_once('?').unwrap_or((raw_path, ""));
    let mut headers: HashMap<String, String> = HashMap::new();
    for line in lines {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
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
    let conn_close = match headers.get("connection") {
        Some(c) if version == "HTTP/1.0" => !header_has_token(c, "keep-alive") || header_has_token(c, "close"),
        Some(c) => header_has_token(c, "close"),
        None => version == "HTTP/1.0",
    };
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

/// 请求体长度:拒绝 Transfer-Encoding 与 Content-Length 并存(RFC 9112 防走私);无长度信息视为空 body
fn body_kind(req: &ReqHead) -> Result<BodyKind, ()> {
    if let Some(te) = req.headers.get("transfer-encoding") {
        if req.headers.contains_key("content-length") {
            return Err(());
        }
        let mut parts = te.split(',').map(str::trim).filter(|s| !s.is_empty());
        if parts.next().is_some_and(|s| s.eq_ignore_ascii_case("chunked")) && parts.next().is_none() {
            return Ok(BodyKind::Chunked);
        }
        return Err(());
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
    if origin.contains(['\r', '\n']) {
        return false;
    }
    fn matches_origin(value: &str, base: &str) -> bool {
        value == base
            || value
                .strip_prefix(base)
                .and_then(|s| s.strip_prefix(':'))
                .is_some_and(|port| port.parse::<u16>().is_ok())
    }
    if cfg.allow_origins.iter().any(|o| matches_origin(origin, o)) {
        return true;
    }
    let Some(("http" | "https", host)) = origin.split_once("://") else { return false };
    ["localhost", "127.0.0.1", "[::1]"].iter().any(|base| matches_origin(host, base))
}

/// 校验 HTTP Host / X-Forwarded-Host(仅允许主机名/IP/端口合法字符,防止命令或 URL 注入)
fn valid_http_host(h: &str) -> bool {
    !h.is_empty()
        && h.len() <= 255
        && h.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':' | b'[' | b']'))
}

/// 客户端视角的服务器地址(file_link 用),支持反向代理的 X-Forwarded-Proto / X-Forwarded-Host
fn request_base_url(req: &ReqHead) -> Option<String> {
    let first = |k: &str| req.headers.get(k).map(|v| v.split(',').next().unwrap_or("").trim().to_string());
    let host = first("x-forwarded-host")
        .filter(|h| valid_http_host(h))
        .or_else(|| first("host").filter(|h| valid_http_host(h)))?;
    let proto = first("x-forwarded-proto")
        .filter(|p| p == "https" || p == "http")
        .unwrap_or_else(|| "http".into());
    Some(format!("{proto}://{host}"))
}

const CORS_ANY: &str = "Access-Control-Allow-Origin: *\r\nAccess-Control-Expose-Headers: Mcp-Session-Id\r\n";

/// 已通过 Origin 白名单校验后生成 CORS 响应头:携带 Origin 时精确回显并附 Vary,未携带时返回 *
fn cors_headers(req: &ReqHead) -> Cow<'static, str> {
    match req.headers.get("origin") {
        Some(o) if !o.contains(['\r', '\n']) => Cow::Owned(format!(
            "Access-Control-Allow-Origin: {o}\r\nVary: Origin\r\nAccess-Control-Expose-Headers: Mcp-Session-Id\r\n"
        )),
        _ => Cow::Borrowed(CORS_ANY),
    }
}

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

fn respond(w: &mut impl Write, status: &str, ctype: &str, cors: &str, extra: &str, body: &[u8]) -> io::Result<()> {
    write!(
        w,
        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n{cors}{extra}\r\n",
        body.len()
    )?;
    w.write_all(body)?;
    w.flush()
}

fn respond_plain(w: &mut impl Write, status: &str, cors: &str, body: &[u8]) -> io::Result<()> {
    respond(w, status, "text/plain; charset=utf-8", cors, "", body)
}

fn respond_json(w: &mut impl Write, status: &str, cors: &str, extra: &str, body: &str) -> io::Result<()> {
    respond(w, status, "application/json; charset=utf-8", cors, extra, body.as_bytes())
}

fn respond_err(w: &mut impl Write, code: u16, cors: &str, msg: &str) -> io::Result<()> {
    respond_json(w, status_line(code), cors, "", &json!({"error": msg}).to_string())
}

fn respond_options(w: &mut impl Write, cors: &str, close: bool) -> io::Result<()> {
    let conn = if close { "close" } else { "keep-alive" };
    write!(
        w,
        "HTTP/1.1 204 No Content\r\n{cors}Access-Control-Allow-Methods: GET, HEAD, POST, PUT, DELETE, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type, Authorization, Accept, Range, Mcp-Session-Id, Mcp-Protocol-Version, Last-Event-ID\r\nAccess-Control-Max-Age: 86400\r\nConnection: {conn}\r\n\r\n"
    )?;
    w.flush()
}

fn respond_401(w: &mut impl Write, cors: &str) -> io::Result<()> {
    write!(
        w,
        "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer\r\nContent-Length: 0\r\nConnection: close\r\n{cors}\r\n"
    )?;
    w.flush()
}

fn write_sse_head(w: &mut impl Write, cors: &str, extra: &str, keep_alive: bool) -> io::Result<()> {
    let conn = if keep_alive { "keep-alive" } else { "close" };
    write!(
        w,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-cache\r\nConnection: {conn}\r\n{cors}{extra}\r\n"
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
fn sse_stream(w: &mut impl Write, app: &Shared, scope: &str, cors: &str) {
    if write_sse_head(w, cors, "", true).is_err() {
        return;
    }
    let (tx, rx) = mpsc::sync_channel::<String>(SSE_QUEUE);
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
    let cors = cors_headers(req);
    // 兼容旧客户端省略版本头。显式传入的版本必须受支持。
    if let Some(version) = req.headers.get("mcp-protocol-version") {
        if !PROTOCOL_VERSIONS.contains(&version.as_str()) {
            let _ = respond_plain(w, "400 Bad Request", &cors, b"unsupported MCP-Protocol-Version");
            return false;
        }
    }
    let sid_hdr = req.headers.get("mcp-session-id").cloned();
    if let Some(s) = &sid_hdr {
        if !touch_mcp_session(app, s) {
            // 规范:未知/过期的会话 ID 返回 404,客户端应重新 initialize
            let e = rpc_error(&Value::Null, -32001, "会话不存在或已过期,请重新 initialize");
            let _ = respond_json(w, "404 Not Found", &cors, "", &e.to_string());
            return false;
        }
    }
    match req.method.as_str() {
        "GET" => {
            let scope = sid_hdr.unwrap_or_else(|| ANON_SCOPE.to_string());
            sse_stream(w, app, &scope, &cors);
            false
        }
        "DELETE" => {
            match sid_hdr {
                Some(s) => {
                    terminate_mcp_session(app, &s);
                    let _ = respond_plain(w, "200 OK", &cors, b"");
                }
                None => {
                    let _ = respond_plain(w, "400 Bad Request", &cors, b"missing Mcp-Session-Id");
                }
            }
            false
        }
        "POST" => {
            let kind = match body_kind(req) {
                Ok(k) => k,
                Err(_) => {
                    let _ = respond_plain(w, "400 Bad Request", &cors, b"bad content-length");
                    return false;
                }
            };
            if let BodyKind::Len(n) = kind {
                if n > MAX_HTTP_BODY as u64 {
                    let _ = respond_plain(w, "413 Payload Too Large", &cors, b"body too large");
                    return false;
                }
            }
            // 在发送 100 Continue 前预留大请求额度。为取消等小型控制请求保留独立通道。
            let size = match kind {
                BodyKind::Len(n) => n as usize,
                BodyKind::Chunked => MAX_HTTP_BODY,
            };
            let Some(request) = app.buffers.reserve(size.saturating_sub(SMALL_REQUEST)) else {
                let _ = respond_plain(w, "503 Service Unavailable", &cors, b"buffer budget exhausted");
                return false;
            };
            // curl 等客户端发送较大 body 前会等 100 Continue,不回应会白等约 1 秒
            if !send_continue(req, w) {
                return false;
            }
            // 渐进扩容:避免空头大 Content-Length 瞬间预分配 16 MiB 堆内存
            let mut body = match kind {
                BodyKind::Len(_) => Vec::with_capacity(size.min(64 * 1024)),
                BodyKind::Chunked => Vec::new(),
            };
            if let Err(e) = BodyReader::new(reader, kind, MAX_HTTP_BODY as u64).read_to_end(&mut body) {
                if is_too_large(&e) {
                    let _ = respond_plain(w, "413 Payload Too Large", &cors, b"body too large");
                }
                return false;
            }
            let v: Value = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(_) => {
                    let e = rpc_error(&Value::Null, -32700, "parse error");
                    let _ = respond_json(w, "400 Bad Request", &cors, "", &e.to_string());
                    return false;
                }
            };
            drop(body);
            if !v.is_object() {
                let e = rpc_error(&Value::Null, -32600, "invalid request");
                let _ = respond_json(w, "400 Bad Request", &cors, "", &e.to_string());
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
                let (tx, rx) = mpsc::sync_channel::<String>(SSE_QUEUE);
                let ctx = Ctx { scope, sink: Sink::Chan(tx), base_url };
                let app2 = app.clone();
                let spawned = app.workers.submit(move || {
                    let _request = request;
                    if let Some(r) = process_message(&v, &app2, &ctx, None) {
                        ctx.sink.send(r);
                    }
                });
                if spawned.is_err() {
                    let _ = respond_plain(w, "503 Service Unavailable", &cors, b"cannot spawn worker");
                    return false;
                }
                if write_sse_head(w, &cors, &extra, false).is_err() {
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
            match process_message(&v, app, &ctx, None) {
                Some(s) => {
                    if wants_sse {
                        let _ = write_sse_head(w, &cors, &extra, false).and_then(|_| write_sse_data(w, &s));
                        return false; // 规范:响应后关闭 SSE 流
                    }
                    respond_json(w, "200 OK", &cors, &extra, &s).is_ok()
                }
                None => {
                    // 通知 → 202 Accepted,无 body
                    respond(w, "202 Accepted", "text/plain; charset=utf-8", &cors, &extra, b"").is_ok()
                }
            }
        }
        _ => {
            let _ = respond_plain(w, "405 Method Not Allowed", &cors, b"method not allowed");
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
    let cors = cors_headers(req);
    let q = parse_query(&req.query);
    let Some(path) = q.get("path").filter(|p| !p.is_empty()) else {
        let _ = respond_err(w, 400, &cors, "缺少 path 参数");
        return false;
    };
    let method = req.method.as_str();
    let mode_s = q.get("mode").map(String::as_str).unwrap_or("overwrite");
    let mkdirs = matches!(q.get("mkdirs").map(String::as_str), Some("1") | Some("true"));
    if signed {
        let exp: u64 = q.get("exp").and_then(|e| e.parse().ok()).unwrap_or(0);
        if unix_now() > exp {
            let _ = respond_err(w, 403, &cors, "链接已过期");
            return false;
        }
        let sig_method = if method == "HEAD" { "GET" } else { method };
        let (m, k) = if sig_method == "PUT" { (mode_s, mkdirs) } else { ("-", false) };
        let expected = link_sig(app, sig_method, path, m, k, exp);
        let got = q.get("sig").map(String::as_str).unwrap_or("");
        if !ct_eq(expected.as_bytes(), got.as_bytes()) {
            let _ = respond_err(w, 403, &cors, "签名无效");
            return false;
        }
    }
    let cfg = &app.cfg;
    match method {
        "GET" | "HEAD" => {
            let p = match resolve_path(cfg, path, false) {
                Ok(p) => p,
                Err((s, m)) => {
                    return respond_err(w, s, &cors, &m).is_ok();
                }
            };
            let md = match fs::metadata(&p) {
                Ok(md) if md.is_file() => md,
                Ok(_) => {
                    return respond_err(w, 400, &cors, "不是普通文件").is_ok();
                }
                Err(e) => {
                    let (s, m) = io_ferr(e, "读取文件信息失败", &p);
                    return respond_err(w, s, &cors, &m).is_ok();
                }
            };
            let size = md.len();
            let (start, end, partial) = match req.headers.get("range") {
                Some(r) => match parse_range(r, size) {
                    Some((a, b)) => (a, b, true),
                    None => {
                        let extra = format!("Content-Range: bytes */{size}\r\n");
                        return respond(w, "416 Range Not Satisfiable", "text/plain; charset=utf-8", &cors, &extra, b"").is_ok();
                    }
                },
                None => (0, size, false),
            };
            let mut f = match File::open(&p).and_then(|mut f| f.seek(SeekFrom::Start(start)).map(|_| f)) {
                Ok(f) => f,
                Err(e) => {
                    let (s, m) = io_ferr(e, "打开文件失败", &p);
                    return respond_err(w, s, &cors, &m).is_ok();
                }
            };
            let name = p.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
            let status = if partial { "206 Partial Content" } else { "200 OK" };
            let range_hdr = if partial {
                format!("Content-Range: bytes {start}-{}/{size}\r\n", end - 1)
            } else {
                String::new()
            };
            let want = end - start;
            let head = write!(
                w,
                "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\nContent-Length: {want}\r\nAccept-Ranges: bytes\r\nContent-Disposition: attachment; filename*=UTF-8''{}\r\n{range_hdr}Connection: keep-alive\r\n{cors}\r\n",
                pct_encode(&name)
            );
            if head.is_err() {
                return false;
            }
            if method == "GET" {
                // 传输期间若文件被截断,已发出的 Content-Length 不再准确,必须立即关闭连接。
                match io::copy(&mut (&mut f).take(want), w) {
                    Ok(n) if n == want => {}
                    _ => return false,
                }
            }
            w.flush().is_ok()
        }
        "PUT" => {
            let Some(mode) = WriteMode::parse(mode_s) else {
                let _ = respond_err(w, 400, &cors, "mode 必须是 overwrite / create / append");
                return false;
            };
            let kind = match body_kind(req) {
                Ok(k) => k,
                Err(_) => {
                    let _ = respond_err(w, 400, &cors, "Content-Length 非法");
                    return false;
                }
            };
            if let BodyKind::Len(n) = kind {
                if n > cfg.max_upload {
                    let _ = respond_err(w, 413, &cors, &format!("{TOO_LARGE}({} 字节)", cfg.max_upload));
                    return false;
                }
            }
            // 先校验路径再接收数据,避免白传
            if let Err((s, m)) = resolve_path(cfg, path, false) {
                let _ = respond_err(w, s, &cors, &m);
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
                    let ok = respond_json(w, status_line(code), &cors, "", &info.to_string()).is_ok();
                    complete && ok
                }
                Err((s, m)) => {
                    let _ = respond_err(w, s, &cors, &m);
                    false
                }
            }
        }
        _ => {
            let _ = respond_err(w, 405, &cors, "仅支持 GET / HEAD / PUT");
            false
        }
    }
}

fn conn_loop(stream: TcpStream, app: Shared) {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let reader_stream = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let mut reader = BufReader::with_capacity(64 * 1024, reader_stream);
    let mut writer = BufWriter::with_capacity(64 * 1024, stream);

    loop {
        let head = match read_http_head(&mut reader, |s, timeout| s.set_read_timeout(Some(timeout))) {
            Ok(Some(h)) => h,
            Ok(None) => return, // 客户端关闭
            Err(e) => {
                if e.kind() == io::ErrorKind::InvalidData {
                    let _ = respond_plain(&mut writer, status_line(431), "", b"header too large");
                }
                return;
            }
        };
        let req = match parse_http_head(&head) {
            Ok(r) => r,
            Err(_) => {
                let _ = respond_plain(&mut writer, "400 Bad Request", "", b"bad request");
                return;
            }
        };
        // 防 DNS rebinding:先校验 Origin(含 OPTIONS 预检),非白名单一律 403 并关闭连接
        if let Some(origin) = req.headers.get("origin") {
            if !origin_allowed(&app.cfg, origin) {
                let _ = respond_plain(&mut writer, "403 Forbidden", "", b"origin not allowed");
                return;
            }
        }
        let cors = cors_headers(&req);
        if req.method == "OPTIONS" {
            if respond_options(&mut writer, &cors, req.conn_close).is_err() || req.conn_close {
                return;
            }
            continue;
        }
        // 以下错误都在读取 body 之前返回,直接关闭连接,避免把未读的 body 当成下一个请求
        let signed = req.path == "/files" && parse_query(&req.query).contains_key("sig");
        if !signed {
            if let Some(expected) = &app.auth {
                let ok = req
                    .headers
                    .get("authorization")
                    .map(|a| ct_eq(a.as_bytes(), expected))
                    .unwrap_or(false);
                if !ok {
                    let _ = respond_401(&mut writer, &cors);
                    return;
                }
            }
        }
        let keep = match req.path.as_str() {
            "/mcp" => handle_mcp(&req, &mut reader, &mut writer, &app),
            "/files" => handle_files(&req, &mut reader, &mut writer, &app, signed),
            _ => {
                let _ = respond_plain(&mut writer, "404 Not Found", &cors, b"not found");
                false
            }
        };
        if !keep || req.conn_close {
            return;
        }
    }
}

fn spawn_conn(mut s: TcpStream, app: &Shared) {
    let _ = s.set_nodelay(true);
    let Some(guard) = app.conns.reserve(1) else {
        let _ = s.set_write_timeout(Some(Duration::from_secs(1)));
        let _ = s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        return;
    };
    let app2 = app.clone();
    // spawn 失败时闭包(连同 guard)被丢弃,名额自动归还
    let _ = thread::Builder::new().name("bolt-http".into()).spawn(move || {
        let _g = guard;
        conn_loop(s, app2)
    });
}

pub(crate) fn check_http_auth(addr: SocketAddr, authenticated: bool) -> io::Result<()> {
    if !authenticated && !addr.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "非回环地址必须设置 --token 或 BOLT_TOKEN",
        ));
    }
    Ok(())
}

fn bind_http(addr: &str, app: &App) -> io::Result<TcpListener> {
    let listener = TcpListener::bind(addr)?;
    // 按实际绑定的 IP 判断,不信任主机名的文本前缀,认证通过后才开始 accept。
    let actual = listener.local_addr()?;
    check_http_auth(actual, app.auth.is_some())?;
    eprintln!("[bolt] {VERSION} 监听 http://{actual}/mcp (Streamable HTTP)");
    log_policy(app);
    Ok(listener)
}

#[cfg(unix)]
pub(crate) fn run_http(addr: &str, app: Shared) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let listener = bind_http(addr, &app)?;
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
                return Err(err);
            }
        }
    }
    Ok(())
}

#[cfg(windows)]
pub(crate) fn run_http(addr: &str, app: Shared) -> io::Result<()> {
    let listener = bind_http(addr, &app)?;
    // 非阻塞 accept + 短暂休眠,以便检查退出标志
    listener.set_nonblocking(true)?;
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

fn log_policy(app: &App) {
    let cfg = &app.cfg;
    if cfg.token.is_some() {
        eprintln!("[bolt] 认证: Bearer Token 已启用");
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Mode;
    use crate::tests::{app_with, call_val, ctx, process_val, sc, TmpDir};
    use crate::util::lock;

    #[test]
    fn test_buffer_budget() {
        let app = app_with(Config { buffer_budget: 1024, ..Config::default() });
        let held = app.buffers.reserve(1024).unwrap();
        assert!(app.buffers.reserve(usize::MAX).is_none());
        let raw = b"POST /mcp HTTP/1.1\r\nContent-Length: 65537\r\nExpect: 100-continue\r\n\r\n";
        let req = parse_http_head(raw).unwrap();
        let mut out = Vec::new();
        assert!(!handle_mcp(&req, &mut BufReader::new(io::empty()), &mut out, &app));
        assert!(out.starts_with(b"HTTP/1.1 503"));
        let mut out = Vec::new();
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
        let raw = format!("POST /mcp HTTP/1.1\r\nContent-Length: {}\r\n\r\n", body.len());
        let req = parse_http_head(raw.as_bytes()).unwrap();
        assert!(handle_mcp(&req, &mut BufReader::new(&body[..]), &mut out, &app));
        assert!(out.starts_with(b"HTTP/1.1 200"));
        let v = json!({"id": 2, "method": "tools/call", "params": {"name": "shell_open"}});
        let resp = process_val(&v, &app, &ctx("t"), Some(SMALL_REQUEST + 1)).unwrap();
        assert_eq!(resp["result"]["isError"], true);
        assert_eq!(app.calls.used(), 0);
        assert!(lock(&app.inflight).is_empty());
        drop(held);
        assert_eq!(app.buffers.used(), 0);
    }

    #[test]
    fn test_http_head_bounds() {
        let mut data = vec![b'a'; MAX_HTTP_HEAD - 4];
        data.extend_from_slice(b"\r\n\r\nBODY");
        let mut r = BufReader::with_capacity(127, &data[..]);
        let mut timeouts = Vec::new();
        let head = read_http_head(&mut r, |_, d| {
            timeouts.push(d);
            Ok(())
        })
        .unwrap()
        .unwrap();
        assert_eq!(head.len(), MAX_HTTP_HEAD);
        assert_eq!(timeouts.last(), Some(&IO_TIMEOUT));
        let mut body = String::new();
        r.read_to_string(&mut body).unwrap();
        assert_eq!(body, "BODY");
        let huge = vec![b'a'; MAX_HTTP_HEAD + 100];
        let mut r = BufReader::new(&huge[..]);
        let err = read_http_head(&mut r, |_, _| Ok(())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(r.buffer().len() + r.get_ref().len(), 100);
    }

    #[test]
    fn test_mcp_protocol_header() {
        let app = app_with(Config::default());
        for (version, expected) in [("2025-06-18", "200"), ("unsupported", "400"), ("", "400")] {
            let body = br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
            let raw = format!(
                "POST /mcp HTTP/1.1\r\nContent-Length: {}\r\nMCP-Protocol-Version: {version}\r\n\r\n",
                body.len()
            );
            let req = parse_http_head(raw.as_bytes()).unwrap();
            let mut out = Vec::new();
            handle_mcp(&req, &mut BufReader::new(&body[..]), &mut out, &app);
            assert!(String::from_utf8_lossy(&out).starts_with(&format!("HTTP/1.1 {expected}")));
        }
    }

    #[test]
    fn test_http_head_parse() {
        let head = b"POST /files?path=%2Ftmp%2Fx&exp=1 HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\nConnection: keep-alive, close\r\nAccept: application/json\r\naccept: text/event-stream\r\n\r\n";
        let req = parse_http_head(head).unwrap();
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/files");
        assert_eq!(parse_query(&req.query)["path"], "/tmp/x");
        assert!(req.conn_close);
        assert_eq!(req.headers.get("content-length").unwrap(), "10");
        assert_eq!(req.headers.get("accept").unwrap(), "application/json, text/event-stream");
        assert_eq!(request_base_url(&req).unwrap(), "http://x");
        assert_eq!(cors_headers(&req), CORS_ANY);

        // HTTP/1.0 默认关闭,带 keep-alive 才复用
        assert!(parse_http_head(b"GET /mcp HTTP/1.0\r\nHost: x\r\n\r\n").unwrap().conn_close);
        assert!(!parse_http_head(b"GET /mcp HTTP/1.0\r\nConnection: keep-alive\r\n\r\n").unwrap().conn_close);
        // 缺少或不支持的版本号拒绝
        assert!(parse_http_head(b"GET /mcp\r\n\r\n").is_err());
        assert!(parse_http_head(b"GET /mcp HTTP/2.0\r\n\r\n").is_err());
        // RFC 9112:Transfer-Encoding 与 Content-Length 并存或非 chunked 编码拒绝
        let conflict = parse_http_head(b"POST /mcp HTTP/1.1\r\nTransfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n").unwrap();
        assert!(body_kind(&conflict).is_err());
        let bad_te = parse_http_head(b"POST /mcp HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n").unwrap();
        assert!(body_kind(&bad_te).is_err());
        // Host / X-Forwarded-Host 注入防护
        let evil_host = parse_http_head(b"POST /mcp HTTP/1.1\r\nHost: evil'$(id)\r\n\r\n").unwrap();
        assert!(request_base_url(&evil_host).is_none());
        let evil_xfh =
            parse_http_head(b"POST /mcp HTTP/1.1\r\nHost: good.local:8080\r\nX-Forwarded-Host: bad host'\r\n\r\n").unwrap();
        assert_eq!(request_base_url(&evil_xfh).as_deref(), Some("http://good.local:8080"));
        // 合法 Origin 回显 + Vary
        let with_origin = parse_http_head(b"POST /mcp HTTP/1.1\r\nOrigin: http://localhost:3000\r\n\r\n").unwrap();
        let cors = cors_headers(&with_origin);
        assert!(cors.contains("Access-Control-Allow-Origin: http://localhost:3000\r\n"));
        assert!(cors.contains("Vary: Origin\r\n"));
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
        assert!(origin_allowed(&cfg, "http://[::1]:3000"));
        assert!(!origin_allowed(&cfg, "http://[::1].example.org"));
        assert!(!origin_allowed(&cfg, "https://example.com:bad"));
        assert!(origin_allowed(&cfg, "https://example.com"));
        assert!(!origin_allowed(&cfg, "https://evil.com"));
        assert!(!origin_allowed(&cfg, "http://localhost\r\nX-Inject: 1"));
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
        handle_files(
            &head("GET", &path_q, "Range: bytes=6-\r\n"),
            &mut BufReader::new(&b""[..]),
            &mut out,
            &app,
            false,
        );
        let resp = String::from_utf8_lossy(&out);
        assert!(resp.starts_with("HTTP/1.1 206"), "{resp}");
        assert!(resp.contains("Content-Range: bytes 6-10/11"));
        assert!(resp.ends_with("\r\n\r\nworld"));
        // 根目录外 → 403
        let mut out = Vec::new();
        handle_files(
            &head("GET", "path=%2Fetc%2Fhosts", ""),
            &mut BufReader::new(&b""[..]),
            &mut out,
            &app,
            false,
        );
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 403"));
        // 签名链接:file_link 生成 → 可用;篡改路径或方法 → 403
        let c = ctx("t");
        let r = call_val(&app, &c, "file_link", &json!({"path": dir.s("up.bin")}), None, None).unwrap();
        let url = sc(&r)["url"].as_str().unwrap().to_string();
        assert!(url.starts_with("http://h/files?"), "{url}");
        let q = url.split_once('?').unwrap().1.to_string();
        let mut out = Vec::new();
        assert!(handle_files(&head("GET", &q, ""), &mut BufReader::new(&b""[..]), &mut out, &app, true));
        assert!(String::from_utf8_lossy(&out).ends_with("hello world"));
        let mut out = Vec::new();
        handle_files(
            &head("PUT", &q, "Content-Length: 1\r\n"),
            &mut BufReader::new(&b"x"[..]),
            &mut out,
            &app,
            true,
        );
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 403"));
        let other = q.replace("up.bin", "other.bin");
        let mut out = Vec::new();
        handle_files(&head("GET", &other, ""), &mut BufReader::new(&b""[..]), &mut out, &app, true);
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 403"));
        // PUT 签名链接上传(append 模式受签名保护)
        let r = call_val(
            &app,
            &c,
            "file_link",
            &json!({"path": dir.s("new/put.txt"), "method": "PUT", "mkdirs": true}),
            None,
            None,
        )
        .unwrap();
        let q = sc(&r)["url"].as_str().unwrap().split_once('?').unwrap().1.to_string();
        let mut out = Vec::new();
        assert!(handle_files(
            &head("PUT", &q, "Content-Length: 3\r\n"),
            &mut BufReader::new(&b"abc"[..]),
            &mut out,
            &app,
            true,
        ));
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 201"), "{}", String::from_utf8_lossy(&out));
        assert_eq!(fs::read(dir.0.join("new/put.txt")).unwrap(), b"abc");
        let tampered = q.replace("mode=overwrite", "mode=append");
        let mut out = Vec::new();
        handle_files(
            &head("PUT", &tampered, "Content-Length: 1\r\n"),
            &mut BufReader::new(&b"x"[..]),
            &mut out,
            &app,
            true,
        );
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 403"));
        // 上传上限
        let small = app_with(Config {
            file_roots: vec![dir.0.clone()],
            max_upload: 4,
            ..Default::default()
        });
        let mut out = Vec::new();
        handle_files(
            &head("PUT", &path_q, "Content-Length: 10\r\n"),
            &mut BufReader::new(&b"0123456789"[..]),
            &mut out,
            &small,
            false,
        );
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 413"));
        let mut out = Vec::new();
        handle_files(
            &head("PUT", &path_q, "Transfer-Encoding: chunked\r\n"),
            &mut BufReader::new(&b"a\r\n0123456789\r\n0\r\n\r\n"[..]),
            &mut out,
            &small,
            false,
        );
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 413"));
        assert_eq!(fs::read(dir.0.join("up.bin")).unwrap(), b"hello world"); // 原子覆盖:失败不破坏原文件
    }

    #[test]
    fn test_mcp_expect_continue() {
        let app = app_with(Config::default());
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
        let raw = format!(
            "POST /mcp HTTP/1.1\r\nHost: h\r\nContent-Length: {}\r\nExpect: 100-continue\r\n\r\n",
            body.len()
        );
        let req = parse_http_head(raw.as_bytes()).unwrap();
        let mut out = Vec::new();
        assert!(handle_mcp(&req, &mut BufReader::new(body.as_bytes()), &mut out, &app));
        let resp = String::from_utf8_lossy(&out);
        assert!(resp.starts_with("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK"), "{resp}");
    }
}
