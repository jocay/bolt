#!/bin/sh
# bolt 一键安装脚本(POSIX sh,需 root; Linux 使用 systemd,macOS 使用 launchd)
#
# 用法(在目标设备上):
#   方式 A - 从 GitHub Release 下载最新版二进制并安装:
#     curl -fsSL https://raw.githubusercontent.com/jocay/bolt/main/deploy/install.sh | sudo sh -s -- --http 0.0.0.0:8080 --token 你的令牌
#   方式 B - 已把二进制拷到目标设备(如 scp):
#     ./install.sh --binary ./bolt --http 0.0.0.0:8080 --token xxx --allow "git,docker"
#
#   已安装的设备升级请用 update.sh(保留配置);卸载用 uninstall.sh。
#
# 选项:
#   --http <addr>     监听地址,默认 127.0.0.1:8080
#   --token <t>       HTTP Bearer 认证令牌(监听公网时必填)
#   --allow <a,b>     命令白名单
#   --deny <a,b>      命令黑名单
#   --timeout-ms <n>  命令默认超时(默认 30000)
#   --file-root <d1,d2>  文件工具与 /files 只能访问这些目录(配置 --allow 时必须设置,否则文件功能禁用)
#   --max-upload <n>  PUT /files 单次上传上限,支持 K/M/G(默认 2G)
#   --max-calls <n>   并发工具调用上限(默认 128)
#   --max-conns <n>   HTTP 连接上限(默认 512)
#   --max-sessions <n>  shell 会话上限(默认 64)
#   --session-buffer <n>  每会话输出缓冲大小(16K..64M,默认 16M)
#   --buffer-budget <n>   大请求和命令捕获缓冲的共享额度(默认 512M)
#   --binary <src>    二进制来源:本地路径 或 http(s) URL(默认从 GitHub Release 下载)
#   --version <tag>   安装指定版本(默认 Release 上的最新版本)
#   --reinstall       已安装时按本次参数重写配置(不加则拒绝覆盖,避免丢失令牌等配置)
#   --no-start        只安装不启动
#   --no-enable       不设置开机自启
#
# 环境变量:
#   BOLT_DL_URL       直接指定二进制下载地址
set -eu

HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:8080}"
TOKEN="${BOLT_TOKEN:-}"
ALLOW=""
DENY=""
TIMEOUT_MS="${BOLT_TIMEOUT_MS:-30000}"
FILE_ROOT=""
MAX_UPLOAD=""
MAX_CALLS="${BOLT_MAX_CALLS:-128}"
MAX_CONNS="${BOLT_MAX_CONNS:-512}"
MAX_SESSIONS="${BOLT_MAX_SESSIONS:-64}"
SESSION_BUFFER="${BOLT_SESSION_BUFFER:-16M}"
BUFFER_BUDGET="${BOLT_BUFFER_BUDGET:-512M}"
BINARY_SRC=""
VERSION="${BOLT_VERSION:-}"
REINSTALL=0
NO_START=0
NO_ENABLE=0

need_val() {
    [ $# -ge 2 ] || { echo "$1 缺少参数值" >&2; exit 1; }
}

parse_args() {
    while [ $# -gt 0 ]; do
        case "$1" in
            --http) need_val "$@"; HTTP_ADDR="$2"; shift 2 ;;
            --token) need_val "$@"; TOKEN="$2"; shift 2 ;;
            --allow) need_val "$@"; ALLOW="$2"; shift 2 ;;
            --deny) need_val "$@"; DENY="$2"; shift 2 ;;
            --timeout-ms) need_val "$@"; TIMEOUT_MS="$2"; shift 2 ;;
            --file-root) need_val "$@"; FILE_ROOT="$2"; shift 2 ;;
            --max-upload) need_val "$@"; MAX_UPLOAD="$2"; shift 2 ;;
            --max-calls) need_val "$@"; MAX_CALLS="$2"; shift 2 ;;
            --max-conns) need_val "$@"; MAX_CONNS="$2"; shift 2 ;;
            --max-sessions) need_val "$@"; MAX_SESSIONS="$2"; shift 2 ;;
            --session-buffer) need_val "$@"; SESSION_BUFFER="$2"; shift 2 ;;
            --buffer-budget) need_val "$@"; BUFFER_BUDGET="$2"; shift 2 ;;
            --binary) need_val "$@"; BINARY_SRC="$2"; shift 2 ;;
            --version) need_val "$@"; VERSION="$2"; shift 2 ;;
            --reinstall) REINSTALL=1; shift ;;
            --no-start) NO_START=1; shift ;;
            --no-enable) NO_ENABLE=1; shift ;;
            *) echo "未知参数: $1"; echo "用法见脚本头部注释"; exit 1 ;;
        esac
    done
}

parse_args "$@"

REPO=jocay/bolt
BIN_PATH=/usr/local/bin/bolt
ENV_FILE=/etc/bolt.env
UNIT_FILE=/etc/systemd/system/bolt.service

say()  { printf '\033[1;32m[bolt]\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31m[bolt] 错误:\033[0m %s\n' "$*"; exit 1; }

# 先拦截明显的误配置,避免重装时覆盖可用的服务。最终由 bolt 校验实际监听 IP。
validate_auth() {
    case "$HTTP_ADDR" in
        :[0-9]*|localhost:*|127.*:*|'[::1]':*) ;;
        *) [ -n "$TOKEN" ] || die "非回环地址必须设置 --token 或 BOLT_TOKEN" ;;
    esac
    case "$TOKEN" in
        [[:space:]]*|*[[:space:]]|*'
'*) die "令牌不能含有换行或首尾空白" ;;
    esac
}

validate_auth

[ "$(id -u)" -eq 0 ] || die "需要 root 权限"
OS=$(uname -s)
ARCH=$(uname -m)
case "$OS" in
    Linux)
        command -v systemctl >/dev/null 2>&1 || die "未检测到 systemd"
        PLATFORM=linux
        ;;
    Darwin)
        command -v launchctl >/dev/null 2>&1 || die "未检测到 launchd"
        PLATFORM=darwin
        # Rosetta 下 uname 可能返回 x86_64,优先识别实际的 Apple Silicon 硬件。
        if [ "$(sysctl -n hw.optional.arm64 2>/dev/null || true)" = 1 ]; then
            ARCH=arm64
        fi
        ;;
    *) die "不支持的操作系统: $OS" ;;
esac
case "$ARCH" in
    x86_64|amd64) ARCH=amd64 ;;
    aarch64|arm64) ARCH=arm64 ;;
    *) die "不支持的架构: $ARCH" ;;
esac
say "目标平台: $PLATFORM/$ARCH"

# 已安装时默认拒绝:重写配置会丢掉原来的令牌、白名单等
if [ "$REINSTALL" -eq 0 ] && [ -x "$BIN_PATH" ] && { [ -e "$ENV_FILE" ] || [ -e "/Library/Application Support/bolt/io.jocay.bolt.plist" ]; }; then
    die "检测到已安装的 bolt。升级请用 update.sh(保留配置);确实要按本次参数重写配置请加 --reinstall"
fi

# fetch <url> <输出文件>
fetch() {
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL --connect-timeout 15 --retry 3 -o "$2" "$1"
    elif command -v wget >/dev/null 2>&1; then
        wget -q -T 60 -t 3 -O "$2" "$1"
    else
        die "需要 curl 或 wget"
    fi
}

verify_release_sha256() {
    fetch "$BASE/SHA256SUMS" "$TMP/SHA256SUMS" || die "无法下载 SHA256SUMS,已取消安装"
    want=$(awk -v f="$ASSET" '$2 == f || $2 == "*" f {print $1}' "$TMP/SHA256SUMS")
    if command -v sha256sum >/dev/null 2>&1; then
        got=$(sha256sum "$1" | awk '{print $1}')
    else
        got=$(shasum -a 256 "$1" | awk '{print $1}')
    fi
    [ -n "$want" ] && [ "$want" = "$got" ] || die "SHA-256 校验失败(期望 $want,实际 $got)"
    say "SHA-256 校验通过"
}

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p /usr/local/bin

# ---------- 1. 获取二进制 ----------
if [ -n "$BINARY_SRC" ]; then
    if [ -f "$BINARY_SRC" ]; then
        say "使用本地二进制: $BINARY_SRC"
        cp "$BINARY_SRC" "$TMP/bolt"
    else
        case "$BINARY_SRC" in
            http://*|https://*)
                say "下载二进制: $BINARY_SRC"
                fetch "$BINARY_SRC" "$TMP/bolt" || die "下载失败"
                ;;
            *)
                die "二进制来源不存在: $BINARY_SRC"
                ;;
        esac
    fi
elif [ -n "${BOLT_DL_URL:-}" ]; then
    say "下载二进制: $BOLT_DL_URL"
    fetch "$BOLT_DL_URL" "$TMP/bolt" || die "下载失败"
else
    # GitHub Release 直链:latest/download 自动跳转到最新正式版本,无需调用 API(避免匿名限流)
    if [ -n "$VERSION" ]; then
        BASE="https://github.com/$REPO/releases/download/$VERSION"
    else
        BASE="https://github.com/$REPO/releases/latest/download"
    fi
    ASSET="bolt-$PLATFORM-$ARCH"
    say "从 GitHub Release 下载: $BASE/$ASSET"
    fetch "$BASE/$ASSET" "$TMP/bolt" || die "下载失败(Release ${VERSION:-latest} 可能缺少 $ASSET 附件)"
    verify_release_sha256 "$TMP/bolt"
fi
chmod 0755 "$TMP/bolt"
if [ "$PLATFORM" = darwin ]; then
    # Apple Silicon 要求可执行文件带签名;没有签名时补 ad-hoc 签名
    codesign -v "$TMP/bolt" 2>/dev/null || codesign -s - -f "$TMP/bolt" >/dev/null 2>&1 || true
fi
"$TMP/bolt" --help >/dev/null 2>&1 || die "二进制无法在本机运行"
# 先写临时文件再 rename,替换正在运行的旧版本也安全
cp "$TMP/bolt" "$BIN_PATH.new"
chmod 0755 "$BIN_PATH.new"
mv -f "$BIN_PATH.new" "$BIN_PATH"
say "二进制就绪: $BIN_PATH ($("$BIN_PATH" --help | head -1))"

# macOS 将环境配置直接写入 plist,不通过 shell 解释令牌或命令规则。
if [ "$OS" = Darwin ]; then
    LABEL=io.jocay.bolt
    PLIST_DIR="/Library/Application Support/bolt"
    PLIST_FILE="$PLIST_DIR/$LABEL.plist"
    AUTO_PLIST="/Library/LaunchDaemons/$LABEL.plist"
    xml_escape() {
        printf '%s' "$1" | sed 's/&/\&amp;/g; s/</\&lt;/g; s/>/\&gt;/g; s/"/\&quot;/g; s/'"'"'/\&apos;/g'
    }
    mkdir -p "$PLIST_DIR" /Library/LaunchDaemons /var/log/bolt
    chmod 700 "$PLIST_DIR" /var/log/bolt
    # 令牌所在配置仅供 root 读取。
    umask 077
    say "写入 launchd 配置: $PLIST_FILE"
    cat > "$PLIST_FILE" <<PLISTEOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key><string>$LABEL</string>
    <key>ProgramArguments</key>
    <array>
        <string>$BIN_PATH</string>
        <string>--http</string><string>$(xml_escape "$HTTP_ADDR")</string>
    </array>
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key><string>/opt/homebrew/bin:/opt/homebrew/sbin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
        <key>BOLT_TOKEN</key><string>$(xml_escape "$TOKEN")</string>
        <key>BOLT_ALLOW</key><string>$(xml_escape "$ALLOW")</string>
        <key>BOLT_DENY</key><string>$(xml_escape "$DENY")</string>
        <key>BOLT_TIMEOUT_MS</key><string>$(xml_escape "$TIMEOUT_MS")</string>
        <key>BOLT_FILE_ROOT</key><string>$(xml_escape "$FILE_ROOT")</string>
        <key>BOLT_MAX_UPLOAD</key><string>$(xml_escape "$MAX_UPLOAD")</string>
        <key>BOLT_MAX_CALLS</key><string>$(xml_escape "$MAX_CALLS")</string>
        <key>BOLT_MAX_CONNS</key><string>$(xml_escape "$MAX_CONNS")</string>
        <key>BOLT_MAX_SESSIONS</key><string>$(xml_escape "$MAX_SESSIONS")</string>
        <key>BOLT_SESSION_BUFFER</key><string>$(xml_escape "$SESSION_BUFFER")</string>
        <key>BOLT_BUFFER_BUDGET</key><string>$(xml_escape "$BUFFER_BUDGET")</string>
    </dict>
    <key>WorkingDirectory</key><string>/var/root</string>
    <key>RunAtLoad</key><true/>
    <key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
    <key>ThrottleInterval</key><integer>2</integer>
    <key>ExitTimeOut</key><integer>10</integer>
    <key>StandardOutPath</key><string>/var/log/bolt/stdout.log</string>
    <key>StandardErrorPath</key><string>/var/log/bolt/stderr.log</string>
</dict>
</plist>
PLISTEOF
    chown root:wheel "$PLIST_FILE"
    chmod 600 "$PLIST_FILE"
    if [ "$NO_ENABLE" -eq 0 ]; then
        cp "$PLIST_FILE" "$AUTO_PLIST"
        chown root:wheel "$AUTO_PLIST"
        chmod 600 "$AUTO_PLIST"
        say "已设置开机自启"
    else
        # 仅移除本脚本管理的开机配置,保留手动启动配置。
        rm -f "$AUTO_PLIST"
    fi
    launchctl enable "system/$LABEL"
    if launchctl print "system/$LABEL" >/dev/null 2>&1; then
        launchctl bootout "system/$LABEL"
    fi
    if [ "$NO_START" -eq 0 ]; then
        launchctl bootstrap system "$PLIST_FILE" || die "服务注册失败"
        say "已提交服务启动: http://$HTTP_ADDR/mcp"
    else
        say "已安装(未启动),执行: sudo launchctl bootstrap system '$PLIST_FILE'"
    fi
    say "管理: sudo launchctl print system/$LABEL | sudo launchctl kickstart -k system/$LABEL"
    say "日志: /var/log/bolt/stdout.log 与 /var/log/bolt/stderr.log"
    exit 0
fi

# ---------- 2. 写入环境配置 ----------
write_linux_env() {
    # 在私有目录生成配置,首次安装与重装均显式收紧权限。
    (
        umask 077
        exec > "$TMP/bolt.env"
        printf '# bolt 服务配置,修改后 systemctl restart bolt\n'
        printf 'BOLT_TIMEOUT_MS=%s\n' "$TIMEOUT_MS"
        printf 'BOLT_MAX_CALLS=%s\n' "$MAX_CALLS"
        printf 'BOLT_MAX_CONNS=%s\n' "$MAX_CONNS"
        printf 'BOLT_MAX_SESSIONS=%s\n' "$MAX_SESSIONS"
        printf 'BOLT_SESSION_BUFFER=%s\n' "$SESSION_BUFFER"
        printf 'BOLT_BUFFER_BUDGET=%s\n' "$BUFFER_BUDGET"
        if [ -n "$TOKEN" ]; then printf 'BOLT_TOKEN=%s\n' "$TOKEN"; fi
        if [ -n "$ALLOW" ]; then printf 'BOLT_ALLOW=%s\n' "$ALLOW"; fi
        if [ -n "$DENY" ]; then printf 'BOLT_DENY=%s\n' "$DENY"; fi
        if [ -n "$FILE_ROOT" ]; then printf 'BOLT_FILE_ROOT=%s\n' "$FILE_ROOT"; fi
        if [ -n "$MAX_UPLOAD" ]; then printf 'BOLT_MAX_UPLOAD=%s\n' "$MAX_UPLOAD"; fi
    )
    install -o root -g root -m 0600 "$TMP/bolt.env" "$ENV_FILE"
}

say "写入配置: $ENV_FILE"
write_linux_env

# ---------- 3. 写入 systemd 单元 ----------
say "写入服务单元: $UNIT_FILE"
cat > "$UNIT_FILE" <<UNITEOF
[Unit]
Description=bolt - 极速单文件 MCP 命令执行服务器
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=$BIN_PATH --http $HTTP_ADDR
EnvironmentFile=$ENV_FILE
Restart=on-failure
RestartSec=2
TimeoutStopSec=10
StandardOutput=journal
StandardError=journal
SyslogIdentifier=bolt
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
UNITEOF

# ---------- 4. 注册并启动 ----------
systemctl daemon-reload
if [ "$NO_ENABLE" -eq 0 ]; then
    systemctl enable bolt >/dev/null 2>&1 && say "已设置开机自启"
fi
if [ "$NO_START" -eq 0 ]; then
    systemctl restart bolt
    sleep 1
    systemctl is-active bolt >/dev/null 2>&1 || { systemctl status bolt --no-pager -l | tail -15; die "服务启动失败"; }
    say "服务运行中: http://$HTTP_ADDR/mcp  $(systemctl show -p MainPID --value bolt)"
    [ -z "$TOKEN" ] || say "已启用 Bearer 认证"
else
    say "已安装(未启动),执行 systemctl start bolt 启动"
fi
say "完成!管理: systemctl status bolt | journalctl -u bolt -f | systemctl restart bolt"
