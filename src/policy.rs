//! 命令策略检查(allow / deny)与交互式 shell 分片输入复检。
//!
//! 白名单(allow 非空):
//!   * 按程序名(路径最后一段)精确匹配,`git` 不再放行 `gitk`
//!   * shell 模式下禁止元字符(; & | ` $ < > ( ) { } 换行),杜绝 `git x; rm -rf ~` 之类的串联绕过
//!   * 注意:白名单内的程序若自身能执行任意命令(sh、env、docker、find -exec、git -c ...),白名单无法约束
//!
//! 黑名单(deny):检查命令按元字符切分后每一段的程序名;只是尽力而为,真正的限制请用白名单。

use crate::config::{Config, MAX_POLICY_PENDING};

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
pub(crate) fn policy_check(cfg: &Config, command: &str, shell: bool) -> Result<(), String> {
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

/// 合并奇数个反斜杠紧跟换行符(\ + \n 或 \ + \r\n)的 shell 续行
fn strip_line_continuations(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    let mut seg_start = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            let mut bs = 0;
            while i + bs < bytes.len() && bytes[i + bs] == b'\\' {
                bs += 1;
            }
            let after = i + bs;
            let nl_len = if after < bytes.len() && bytes[after] == b'\n' {
                1
            } else if after + 1 < bytes.len() && bytes[after] == b'\r' && bytes[after + 1] == b'\n' {
                2
            } else {
                0
            };
            if nl_len > 0 && bs % 2 == 1 {
                // 保留前面成对的反斜杠,去掉最后一个反斜杠及紧随的换行
                out.push_str(&s[seg_start..after - 1]);
                i = after + nl_len;
                seg_start = i;
                continue;
            }
            i = after;
        } else {
            i += 1;
        }
    }
    out.push_str(&s[seg_start..]);
    out
}

/// 结合会话内尚未换行的前缀,逐逻辑行做命令策略检查,返回更新后的未换行前缀
pub(crate) fn check_shell_input(cfg: &Config, pending: &str, data: &str) -> Result<String, String> {
    if cfg.allow.is_empty() && cfg.deny.is_empty() {
        return Ok(String::new());
    }
    if pending.len().saturating_add(data.len()) > MAX_POLICY_PENDING && !data.contains('\n') {
        return Err("单行未闭合命令过长,请先发送换行".into());
    }
    let mut buf = String::with_capacity(pending.len() + data.len());
    buf.push_str(pending);
    buf.push_str(data);
    let normalized = strip_line_continuations(&buf);
    let ends_nl = normalized.ends_with('\n');
    let mut parts = normalized.split('\n').peekable();
    let mut next_pending = String::new();
    while let Some(part) = parts.next() {
        let line = part.strip_suffix('\r').unwrap_or(part);
        let is_last = parts.peek().is_none();
        if is_last && !ends_nl {
            if !line.is_empty() {
                policy_check(cfg, line, true)?;
                if line.len() > MAX_POLICY_PENDING {
                    return Err("单行未闭合命令过长,请先发送换行".into());
                }
                next_pending = line.to_string();
            }
        } else if !line.is_empty() {
            policy_check(cfg, line, true)?;
        }
    }
    Ok(next_pending)
}

#[cfg(test)]
mod tests {
    use super::*;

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
        for bad in ["rm -rf /", "ls; rm -rf /", "ls && /bin/rm x", "FOO=1 rm x", "echo $(rm x)", "\"rm\" x"] {
            assert!(policy_check(&cfg2, bad, true).is_err(), "{bad}");
        }
        #[cfg(unix)]
        assert!(policy_check(&cfg2, "r\\m x", true).is_err());
        #[cfg(windows)]
        for bad in ["C:\\bin\\RM.EXE x", "rm.cmd x"] {
            assert!(policy_check(&cfg2, bad, true).is_err(), "{bad}");
        }
        for ok in ["ls", "echo rm", "git rm x", "rmdir x", ""] {
            assert!(policy_check(&cfg2, ok, true).is_ok(), "{ok}");
        }
    }

    #[test]
    fn test_shell_write_policy_split() {
        let deny = Config { deny: vec!["rm".into()], ..Default::default() };
        // 分片 newline=false 拼接绕过必须被拦截
        let p = check_shell_input(&deny, "", "r").unwrap();
        assert_eq!(p, "r");
        assert!(check_shell_input(&deny, &p, "m -rf /\n").is_err());
        // 单次及跨次反斜杠续行拼接同样被拦截
        assert!(check_shell_input(&deny, "", "r\\\nm -rf /\n").is_err());
        let p = check_shell_input(&deny, "", "r\\\n").unwrap();
        assert_eq!(p, "r");
        assert!(check_shell_input(&deny, &p, "m -rf /\n").is_err());
        // 偶数个反斜杠结尾不是续行,后续合法行正常放行
        let p = check_shell_input(&deny, "", "echo \\\\\nls\n").unwrap();
        assert!(p.is_empty());
        // 白名单分片拼出未授权程序名同样被拦截
        let allow = Config { allow: vec!["git".into()], ..Default::default() };
        let p = check_shell_input(&allow, "", "git").unwrap();
        assert!(check_shell_input(&allow, &p, "k\n").is_err());
        assert!(check_shell_input(&allow, &p, " status\n").unwrap().is_empty());
        // 超长未闭合单行拒绝
        let huge = "a".repeat(MAX_POLICY_PENDING + 1);
        assert!(check_shell_input(&deny, "", &huge).is_err());
    }
}
