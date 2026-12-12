//! 文件访问与传输:路径白名单规范化、原子写入、SHA-256 哈希、MCP 文件工具与签名链接。

use std::borrow::Cow;
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;

use serde_json::{json, Value};

use crate::config::{Config, DEFAULT_LINK_TTL, DEFAULT_READ_LEN, MAX_LINK_TTL, MAX_READ_LEN};
use crate::mcp::{opt_bool, opt_str, opt_u64, req_str, tool_error, tool_ok, ArgResult, ToolOut};
use crate::util::{base64_decode, base64_encode, hex, hmac_sha256, pct_encode, random_hex, unix_now, utf8_complete_len, Sha256};
use crate::{Ctx, Shared};

pub(crate) type FErr = (u16, String); // (HTTP 状态码, 错误信息)

pub(crate) fn ferr(status: u16, msg: impl Into<String>) -> FErr {
    (status, msg.into())
}

pub(crate) fn io_ferr(e: io::Error, what: &str, p: &Path) -> FErr {
    let status = match e.kind() {
        io::ErrorKind::NotFound => 404,
        io::ErrorKind::PermissionDenied => 403,
        io::ErrorKind::AlreadyExists => 409,
        _ => 500,
    };
    (status, format!("{what} {}: {e}", display_path(p)))
}

/// 去掉 Windows canonicalize 产生的 \\?\ 前缀,便于阅读
pub(crate) fn display_path(p: &Path) -> String {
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
pub(crate) fn files_enabled(cfg: &Config) -> Result<(), String> {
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
pub(crate) fn resolve_path(cfg: &Config, p: &str, mkdirs: bool) -> Result<PathBuf, FErr> {
    files_enabled(cfg).map_err(|e| ferr(403, e))?;
    if p.is_empty() {
        return Err(ferr(400, "'path' 不能为空"));
    }
    // Windows 下去掉非 UNC 的 \\?\ verbatim 前缀并统一斜杠,确保 Path::components 正常处理 '/' 与 '..'
    let clean: Cow<'_, str> = if cfg!(windows) {
        match p.strip_prefix(r"\\?\") {
            Some(rest) if !rest.starts_with("UNC") => Cow::Owned(rest.replace('/', "\\")),
            _ => Cow::Borrowed(p),
        }
    } else {
        Cow::Borrowed(p)
    };
    let raw = PathBuf::from(clean.as_ref());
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
pub(crate) enum WriteMode {
    Overwrite,
    Create,
    Append,
}

impl WriteMode {
    pub(crate) fn parse(s: &str) -> Option<WriteMode> {
        match s {
            "overwrite" => Some(WriteMode::Overwrite),
            "create" => Some(WriteMode::Create),
            "append" => Some(WriteMode::Append),
            _ => None,
        }
    }
    pub(crate) fn name(self) -> &'static str {
        match self {
            WriteMode::Overwrite => "overwrite",
            WriteMode::Create => "create",
            WriteMode::Append => "append",
        }
    }
}

pub(crate) const TOO_LARGE: &str = "数据超过上传上限";

pub(crate) fn is_too_large(e: &io::Error) -> bool {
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
pub(crate) fn write_file(
    cfg: &Config,
    path: &str,
    mode: WriteMode,
    mkdirs: bool,
    src: &mut dyn Read,
    limit: u64,
) -> Result<Value, FErr> {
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

pub(crate) fn file_read(cfg: &Config, args: &Value) -> ArgResult<ToolOut> {
    let path = req_str(args, "path")?;
    let offset = opt_u64(args, "offset")?.unwrap_or(0);
    let length_u64 = opt_u64(args, "length")?.unwrap_or(DEFAULT_READ_LEN as u64);
    if length_u64 == 0 || length_u64 > MAX_READ_LEN as u64 {
        return Err((-32602, format!("'length' 必须在 1..={MAX_READ_LEN}")));
    }
    let length = length_u64 as usize;
    let enc = opt_str(args, "encoding")?.unwrap_or("auto");
    if !matches!(enc, "auto" | "text" | "base64") {
        return Err((-32602, "'encoding' 必须是 auto / text / base64".into()));
    }
    Ok(match read_chunk(cfg, path, offset, length, enc) {
        Ok(v) => ToolOut::Raw(v),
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
    drop(data);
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

pub(crate) fn file_write(cfg: &Config, args: &Value) -> ArgResult<ToolOut> {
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

pub(crate) fn file_stat(cfg: &Config, args: &Value) -> ArgResult<ToolOut> {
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

pub(crate) fn link_sig(app: &Shared, method: &str, path: &str, mode: &str, mkdirs: bool, exp: u64) -> String {
    let msg = format!("{method}\n{path}\n{mode}\n{}\n{exp}", mkdirs as u8);
    hex(&hmac_sha256(&app.link_key, msg.as_bytes()))
}

pub(crate) fn file_link(app: &Shared, ctx: &Ctx, args: &Value) -> ArgResult<ToolOut> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{app_with, call_val, ctx, sc, TmpDir};
    use crate::util::sha256;

    #[test]
    fn test_files() {
        let dir = TmpDir::new();
        let app = app_with(Config {
            file_roots: vec![dir.0.clone()],
            ..Default::default()
        });
        let c = ctx("t");
        let call = |name: &str, args: Value| call_val(&app, &c, name, &args, None, None).unwrap();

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
}
