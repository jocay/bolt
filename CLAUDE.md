# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 项目

bolt 是一个零框架、单二进制产物的 MCP 服务器(源码按职责拆分为 `src/*.rs`),让 MCP 客户端在主机上执行 shell 命令、读写和传输文件。它手写实现了 JSON-RPC 2.0 + MCP(协议版本 2024-11-05 / 2025-03-26 / 2025-06-18),支持两种传输:stdio(默认)和 Streamable HTTP(`--http <addr>`)。依赖只有 `serde_json`,Unix 下再加 `libc`;base64、SHA-256、HMAC、百分号编码、随机数(`/dev/urandom` / `BCryptGenRandom`)以及 Windows Win32 Job Object 绑定都是手写的。请保持这一点:不引入新 crate,不引入 async runtime,也不引入 HTTP/MCP 框架。代码注释、日志信息和文档都用中文,新增内容请保持一致。

## 常用命令

```bash
cargo build --release                 # 产物 target/release/bolt(release 配置:lto=fat、codegen-units=1、strip)
cargo test --release                  # 单元测试(位于 src/main.rs 末尾的 mod tests)
cargo test --release test_policy      # 按名称运行单个单元测试
cargo clippy --release --all-targets  # 当前无警告,请保持
cargo check --release --all-targets --target x86_64-pc-windows-gnu   # 在 Linux 上检查 Windows 分支能否编译
./target/release/bolt --help          # 查看 CLI 参数;每个参数都可用对应的 BOLT_* 环境变量作为回退(CLI 优先)
./target/release/bolt --http 127.0.0.1:8080 --token t --allow "git,ls" --file-root /tmp
```

- `test_run_command_basic` 和 `test_shell_session` 带 `#[cfg(unix)]`(使用 `sh -c`、`printf`、`sleep`),Windows 上会跳过。Windows 下服务器使用 `cmd /C`。
- 端到端测试在 `docs/bolt_stdio_test.py`(stdio)和 `docs/bolt_http_test.py`(HTTP,会额外起一个带 `--token` 和 `--file-root` 的实例)。它们对管道使用 `select`,需要 Unix 主机;二进制路径默认是 `target/release/bolt`,可用 `BOLT_BIN` 覆盖,例如 `BOLT_BIN=/path/bolt python3 docs/bolt_http_test.py`。HTTP 测试占用端口 18080 和 18081。

## 架构(src/)

按模块职责组织,对外编译为单一零框架二进制:

- `src/main.rs`:入口、`App`/`Ctx`/`Hub`/`Sink`/`Workers`/`Quota` 全局状态与协调、信号处理与停机清理、公共测试辅助。
- `src/config.rs`:全局常量、`Mode`、`Config`、`parse_args`(支持 `--opt=val`)与 `print_help`。
- `src/util.rs`:`lock()`/`wait_timeout()` 抗锁中毒封装、base64、SHA-256、HMAC-SHA256、常量时间比较、安全随机数、URL 百分号编解码与 UTF-8 边界处理。
- `src/process.rs`:跨平台进程树(`ProcessTree`、`Killable`、`ChildGuard`)。Unix 下子进程放进独立进程组(`pre_exec` + `setpgid(0,0)`),对 `-pid` 发 `SIGKILL`;Windows 下创建带 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 的 Win32 Job Object 绑定子进程,取消/超时直接 `TerminateJobObject`,且本进程异常退出时由内核自动清理整棵进程树(极端旧环境回退到 `taskkill`)。
- `src/policy.rs`:命令策略(`policy_check` 与 `shell_write` 防分片/反斜杠续行绕过的 `check_shell_input`)。
- `src/exec.rs`:`run_command` 执行引擎(`parse_run_params`、`pipe_read_loop`、`wait_command`、`exec`、`run_result_json`)。
- `src/session.rs`:持久交互式 shell 会话(`SessBuf` `VecDeque` 环形缓冲、`SessionStdin` 串行策略校验、`shell_open`/`write`/`read`/`close`)。
- `src/files.rs`:`resolve_path` 唯一路径校验入口、原子写文件(`write_file`)、MCP 文件工具(`file_read`/`write`/`stat`/`link`)与 HMAC 签名。
- `src/mcp.rs`:JSON-RPC/MCP 工具表(`build_tools`)、`ToolOut` 单次序列化封装、`exec_tool_call`、`process_message`、`Mcp-Session-Id` 作用域管理与 `janitor_loop`。
- `src/stdio.rs`:`read_line_capped` 与专用单写者标准输出线程。
- `src/http.rs`:手写 HTTP/1.1(兼容 HTTP/1.0)、`BodyReader`、Origin/CORS 回显、Bearer 与签名认证、SSE 推流、`/mcp` 与 `/files` 路由处理。

关键不变量:

- **`App` / `Shared = Arc<App>`**:全局状态。包含 `Config`、启动时预序列化的 `tools_json`、`inflight` 表(`作用域\n请求id` → `Arc<Killable>`)、`sessions`(shell 会话,带 `owner` 作用域)、`mcp_sessions`(`Mcp-Session-Id` → 最近活动时间)、工具调用、HTTP 连接、shell 会话和缓冲的共享额度(Quota),以及 `file_link` 的签名密钥(启动时随机生成)。全局互斥锁统一经 `lock()` 辅助访问以抗锁中毒。
- **`Ctx`(作用域 + 出口)**:每个请求都带一个 `Ctx { scope, sink, base_url }`。`scope` 用来隔离取消和 shell 会话:stdio 下是 `"stdio"`;HTTP 下是 `Mcp-Session-Id`,不带该头的请求共用匿名作用域 `"-"`。`sink` 决定通知和响应发往哪里:`Sink::Hub(hub, scope)`(只推给该作用域的一条 GET SSE 流)、`Sink::Chan`(stdio 单写者或当前 POST 的 SSE 响应流)。`base_url` 由校验过的 `Host` / `X-Forwarded-*` 推出,只有 `file_link` 用到。
- **`process_message(v, app, ctx, stdio_len) -> Option<String>`**:两种传输共用的唯一入口,直接产出紧凑 JSON 响应串。通知返回 `None`。`tools/call` 先通过 `app.calls.reserve(1)` 占用一个并发名额(超限时返回 `isError` 结果),再注册 `Killable`。`stdio_len` 为 Some 时按消息长度占用额度并交给可复用的 `bolt-worker` 线程执行,完成后经 `ctx.sink` 发送响应,所以 stdio 响应可能乱序;HTTP 传入 None 时同步执行。`notifications/exit` 只在 stdio 作用域生效。
- **`exec_tool_call`**:按工具名分发,返回 `ArgResult<ToolOut>`。工具执行失败返回 `Ok(tool_error(..))`(`isError: true`),成功结果用 `ToolOut::OkJson` 封装(由 `call_response_json` 一次性拼出 `content` 与 `structuredContent`,其中 `run_command` / `shell_read` 跳过中间 `Value` 树直出 JSON)。参数错误或未知工具返回 `Err((code, msg))`,转成 JSON-RPC 错误。参数用 `req_str` / `opt_u64` 等辅助函数读取。新增工具时请保持这一区分,并在 `build_tools(cfg)` 里补上 schema。文件工具只有在 `files_enabled` 时才会出现在列表中,`file_link` 只在 HTTP 模式下出现。
- **进程生命周期**:`Killable` 处理"进程树注册前就收到取消"的情况。主进程被收割后会清空句柄,防止 Unix pid 复用时误杀。主进程退出后,读取线程最多再等 `PIPE_DRAIN_GRACE`;如果后台进程还占着管道,就标记 `detached` 直接返回,读取线程转入后台继续排空但不再保存。
- **Shell 会话**:`SessBuf` 使用 VecDeque 环形缓冲,偏移都是绝对字节偏移(`base` / `read`),裁剪缓冲前部不会让读取位置错位。退出信息也放在同一把锁里,`Condvar` 不会丢唤醒。`shell_read` 会避免切断 UTF-8 字符,每 200ms 检查一次是否被取消。`janitor_loop` 每 30 秒回收空闲会话和过期的 MCP 会话。
- **文件**:`resolve_path` 是所有文件访问(工具和 `/files`)唯一的路径入口。已存在的路径用 `canonicalize` 解析符号链接;不存在的路径先规范化最近的已存在祖先,再拼上剩余部分(剩余部分不允许 `.` / `..`),最后检查是否在 `--file-root` 之内。`write_file` 的 overwrite 模式写同目录临时文件后 rename。错误类型是 `FErr = (HTTP 状态码, 信息)`,工具和 HTTP 共用。
- **HTTP 传输**:手写 HTTP/1.1(兼容 HTTP/1.0 短连接与多 token `Connection`),每个连接一个线程(`conn_loop`,受 `--max-conns` 限制,非回环监听必须配置令牌)。检查顺序:Origin 白名单(含 `OPTIONS`,合法时精确回显 `Origin` + `Vary: Origin`)→ OPTIONS(CORS)→ Bearer token(`ct_eq` 常量时间比较;带 `sig` 的 `/files` 请求改为在 `handle_files` 里校验 HMAC 签名)→ 路由到 `handle_mcp` 或 `handle_files`。拒绝同时携带 `Transfer-Encoding` 与 `Content-Length`,读取 body 之前出错一律关闭连接。请求体统一经 `BodyReader` 读取,支持 Content-Length(渐进扩容)和 chunked。`handle_*` 对读写端是泛型的,单元测试直接喂内存缓冲。
- **退出**:Unix 下屏蔽 SIGINT 和 SIGTERM,由 `sigwait` 线程接收信号,执行 `shutdown_cleanup` 后直接 `process::exit`(stdio 主线程可能阻塞在读 stdin 上)。Windows 下用 `SetConsoleCtrlHandler` 做同样的事。
- **命令策略**(`policy_check(cfg, command, shell)`):allow/deny 都按程序名精确匹配(会去掉路径、引号、转义和 `.exe` 等扩展名)。配置了 allow 时,shell 模式禁止元字符;deny 会检查按元字符切分后每一段的程序名。作用范围:`run_command`、`shell_open` 的 shell 名称、`shell_write` 在 stdin 锁内结合未换行前缀并合并反斜杠续行后逐行复检。配置了 allow 但没有 `--file-root` 时文件功能禁用。

各种上限和默认值集中在 `src/config.rs` 的 `const`(`MAX_HTTP_BODY`、`MAX_CONCURRENT_CALLS`、`SESSION_IDLE`、`DEFAULT_READ_LEN`、`DEFAULT_MAX_UPLOAD` 等)。

## 部署(deploy/)

- 三个独立的 POSIX sh 脚本(需要 root,设计为 `curl … | sudo sh` 直接运行,所以每个脚本都自带下载/探测函数,不能互相引用):
  - `install.sh`:首次安装。自动识别 Linux(systemd:`/usr/local/bin/bolt`、`/etc/bolt.env`、`bolt.service`)或 macOS(launchd 标签 `io.jocay.bolt`,plist 放在 `/Library/Application Support/bolt/`,启用开机自启时复制到 `/Library/LaunchDaemons/`)。已安装时拒绝执行,除非加 `--reinstall`,因为它会按本次参数重写配置。
  - `update.sh`:只替换二进制,保留配置。重启和健康检查交给独立进程执行(Linux 用 `systemd-run`,macOS 用 `(trap '' HUP; sh … &)`;macOS 上 `nohup … &` 启动的进程会在调用返回后消失),失败时从 `/usr/local/bin/bolt.bak` 回滚并再次检查。标准本机端点还会探测 MCP 版本。独立任务负责释放更新锁。
  - `uninstall.sh`:先删文件,最后才停服务,因为通过 bolt 自身执行时,停服务会结束脚本本身。
- 下载来源:GitHub `jocay/bolt`(公开仓库)。脚本本身从 `https://raw.githubusercontent.com/jocay/bolt/main/deploy/<脚本>` 获取;二进制从 `https://github.com/jocay/bolt/releases/latest/download/<附件>`(指定版本时为 `releases/download/<tag>/<附件>`)直接下载,不调用 GitHub API,避免匿名限流。附件命名为 `bolt-<linux|darwin>-<amd64|arm64>`,默认下载必须校验 `SHA256SUMS`。`BOLT_VERSION`、`BOLT_DL_URL`、`--binary` 可以覆盖。`update.sh` 下载后读取新二进制 `--help` 里的版本号,再和已安装版本比较。
- 发布:推送 `v*` 标签后由 `.github/workflows/release.yml` 复用 ci.yml 检查后发布(标签必须与 `Cargo.toml` 版本一致)。Linux 附件用 cargo-zigbuild 编译 `x86_64-unknown-linux-gnu.2.28` / `aarch64-unknown-linux-gnu.2.28`(普通 `cargo build` 产物依赖构建机的 glibc 版本,较老的系统上跑不了),macOS 附件在 macos runner 上编译 `aarch64-apple-darwin` / `x86_64-apple-darwin` 并做 ad-hoc 签名,Windows 附件在 windows runner 上编译 `x86_64-pc-windows-msvc`(`bolt-windows-amd64.exe`)。
- `bolt.service` 和 `bolt.env.example` 用于手动 systemd 部署。监听地址写在 unit 文件的 `ExecStart` 里,其余配置来自 `/etc/bolt.env` 中的 `BOLT_*` 变量。
- 修改 CLI 参数时,需同步更新 `parse_args`/`print_help`、`install.sh`(参数解析及其生成的 env/plist)、`bolt.env.example` 和 README 中的参数表。
