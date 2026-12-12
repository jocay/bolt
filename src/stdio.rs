//! stdio 传输:上限保护的换行读取与专用单写者标准输出线程。

use std::io::{self, BufRead, BufReader, Read, Write};
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;

use serde_json::Value;

use crate::config::{MAX_LINE_BYTES, STDIO_SCOPE};
use crate::mcp::{process_message, PARSE_ERROR};
use crate::{Ctx, Shared, Sink};

/// 读取一行(以 \n 结尾,不含换行),上限 cap 字节;返回 false 表示 EOF
fn read_line_capped<R: BufRead>(r: &mut R, cap: usize, buf: &mut Vec<u8>) -> io::Result<bool> {
    // 为 CRLF 预留空间。超长行只有一次错误,残余内容绝不能作为下一条请求解析。
    let n = (&mut *r).take(cap as u64 + 2).read_until(b'\n', buf)?;
    if n == 0 {
        return Ok(false);
    }
    let ended = buf.last() == Some(&b'\n');
    if ended {
        buf.pop();
    }
    if buf.strip_suffix(b"\r").unwrap_or(buf).len() > cap {
        if !ended {
            r.skip_until(b'\n')?;
        }
        buf.clear();
        return Err(io::Error::new(io::ErrorKind::InvalidData, "stdio 消息过长"));
    }
    Ok(true)
}

pub(crate) fn run_stdio(app: Shared) -> io::Result<()> {
    let (tx, rx) = mpsc::sync_channel::<String>(2);
    let writer = thread::Builder::new()
        .name("bolt-stdout".into())
        .spawn(move || -> io::Result<()> {
            let stdout = io::stdout();
            for msg in rx {
                if msg.is_empty() {
                    break; // 空串仅作内部结束标记
                }
                let mut out = stdout.lock();
                out.write_all(msg.as_bytes())?;
                out.write_all(b"\n")?;
                out.flush()?;
            }
            Ok(())
        })?;
    let ctx = Ctx {
        scope: STDIO_SCOPE.to_string(),
        sink: Sink::Chan(tx.clone()),
        base_url: None,
    };
    let result = stdio_loop(&app, &ctx);
    let _ = tx.send(String::new());
    writer.join().map_err(|_| io::Error::other("标准输出线程异常退出"))??;
    result
}

fn stdio_loop(app: &Shared, ctx: &Ctx) -> io::Result<()> {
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
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                ctx.sink.send(PARSE_ERROR.into());
                continue;
            }
            Err(e) => return Err(e),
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
                ctx.sink.send(PARSE_ERROR.into());
                continue;
            }
        };
        if let Some(resp) = process_message(&v, app, ctx, Some(line.len())) {
            ctx.sink.send(resp);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
        // 超限后必须直接读到下一行。刚好达到上限时仍允许 CRLF 和 EOF。
        let mut r2 = BufReader::with_capacity(2, &b"abcdefghi\nabc\r\nxyz"[..]);
        assert_eq!(read_line_capped(&mut r2, 3, &mut buf).unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert!(buf.is_empty());
        assert!(read_line_capped(&mut r2, 3, &mut buf).unwrap());
        assert_eq!(buf, b"abc\r");
        buf.clear();
        assert!(read_line_capped(&mut r2, 3, &mut buf).unwrap());
        assert_eq!(buf, b"xyz");
    }
}
