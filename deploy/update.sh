#!/bin/sh
# bolt 在线更新脚本(POSIX sh,需 root;Linux 使用 systemd,macOS 使用 launchd)
#
# 只替换二进制并重启服务,保留现有配置(/etc/bolt.env 或 launchd plist);
# 新版本启动失败时自动回滚到旧版本。
#
# 用法(在目标设备上):
#   curl -fsSL https://raw.githubusercontent.com/jocay/bolt/main/deploy/update.sh | sudo sh
#   传参: ... | sudo sh -s -- --version v0.2.0
#
# 选项:
#   --version <tag>   安装指定版本(默认 Release 上的最新版本)
#   --binary <src>    使用本地二进制或 http(s) URL,跳过 GitHub Release 下载
#   --force           版本相同或更旧也照样安装
#
# 环境变量:
#   BOLT_VERSION      同 --version
set -eu

REPO=jocay/bolt
BIN_PATH=/usr/local/bin/bolt
LABEL=io.jocay.bolt

VERSION="${BOLT_VERSION:-}"
BINARY_SRC=""
FORCE=0

need_val() {
    [ $# -ge 2 ] || { echo "$1 缺少参数值" >&2; exit 1; }
}

parse_args() {
    while [ $# -gt 0 ]; do
        case "$1" in
            --version) need_val "$@"; VERSION="$2"; shift 2 ;;
            --binary) need_val "$@"; BINARY_SRC="$2"; shift 2 ;;
            --force) FORCE=1; shift ;;
            *) echo "未知参数: $1"; echo "用法见脚本头部注释"; exit 1 ;;
        esac
    done
}

parse_args "$@"

say()  { printf '\033[1;32m[bolt]\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31m[bolt] 错误:\033[0m %s\n' "$*"; exit 1; }

[ "$(id -u)" -eq 0 ] || die "需要 root 权限(请用 sudo 运行)"
[ -x "$BIN_PATH" ] || die "未找到已安装的 $BIN_PATH,请先用 install.sh 安装"

# ---------- 平台 ----------
OS=$(uname -s)
ARCH=$(uname -m)
case "$OS" in
    Linux) PLATFORM=linux ;;
    Darwin)
        PLATFORM=darwin
        # Rosetta 下 uname 可能返回 x86_64,优先识别实际的 Apple Silicon 硬件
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

# ---------- 下载工具 ----------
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

# ver_cmp a b:输出 1 / 0 / -1
ver_cmp() {
    awk -v a="$1" -v b="$2" 'BEGIN {
        n = split(a, x, "."); m = split(b, y, "."); k = n > m ? n : m
        for (i = 1; i <= k; i++) {
            if (x[i] + 0 > y[i] + 0) { print 1; exit }
            if (x[i] + 0 < y[i] + 0) { print -1; exit }
        }
        print 0
    }'
}

bin_version() { "$1" --help 2>/dev/null | head -1 | awk '{print $2}'; }

verify_release_sha256() {
    fetch "$BASE/SHA256SUMS" "$TMP/SHA256SUMS" || die "无法下载 SHA256SUMS,已取消更新"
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
cleanup() {
    # 独立任务提交前中断时旧进程仍在运行,同步恢复磁盘上的可执行文件。
    if [ "$RESTORE_PENDING" -eq 1 ]; then
        if cp -p "$BIN_PATH.bak" "$BIN_PATH.rollback" && mv -f "$BIN_PATH.rollback" "$BIN_PATH"; then
            say "重启任务未能提交,已恢复原二进制"
        else
            say "恢复原二进制失败,请检查 $BIN_PATH.bak" >&2
        fi
    fi
    rm -rf "$TMP"
    if [ "$LOCK_OWNER" -eq 1 ]; then rmdir "$LOCK" 2>/dev/null || true; fi
}

acquire_update_lock() {
    LOCK="$BIN_PATH.update.lock"
    LOCK_OWNER=0
    RESTORE_PENDING=0
    trap cleanup EXIT
    mkdir "$LOCK" 2>/dev/null || die "已有更新任务或无法创建更新锁: $LOCK"
    LOCK_OWNER=1
}

acquire_update_lock

CUR=$(bin_version "$BIN_PATH")
[ -n "$CUR" ] || CUR=unknown
say "当前版本: $CUR  平台: $PLATFORM/$ARCH"

# ---------- 1. 获取新二进制 ----------
NEW_BIN="$TMP/bolt"
EXPLICIT=0
if [ -n "$BINARY_SRC" ]; then
    EXPLICIT=1
    if [ -f "$BINARY_SRC" ]; then
        cp "$BINARY_SRC" "$NEW_BIN"
    else
        case "$BINARY_SRC" in
            http://*|https://*)
                say "下载: $BINARY_SRC"
                fetch "$BINARY_SRC" "$NEW_BIN" || die "下载失败"
                ;;
            *)
                die "二进制来源不存在: $BINARY_SRC"
                ;;
        esac
    fi
else
    # GitHub Release 直链:latest/download 自动跳转到最新正式版本,无需调用 API(避免匿名限流)
    if [ -n "$VERSION" ]; then
        BASE="https://github.com/$REPO/releases/download/$VERSION"
        EXPLICIT=1
    else
        BASE="https://github.com/$REPO/releases/latest/download"
    fi
    ASSET="bolt-$PLATFORM-$ARCH"
    say "下载: $BASE/$ASSET"
    fetch "$BASE/$ASSET" "$NEW_BIN" || die "下载失败(Release ${VERSION:-latest} 可能缺少 $ASSET 附件)"
    verify_release_sha256 "$NEW_BIN"
fi
chmod 0755 "$NEW_BIN"
if [ "$PLATFORM" = darwin ]; then
    # Apple Silicon 要求可执行文件带签名;没有签名时补 ad-hoc 签名
    codesign -v "$NEW_BIN" 2>/dev/null || codesign -s - -f "$NEW_BIN" >/dev/null 2>&1 || true
fi
NEW_VER=$(bin_version "$NEW_BIN")
[ -n "$NEW_VER" ] || die "新二进制无法在本机运行"
if [ "$FORCE" -eq 0 ] && [ "$CUR" != unknown ]; then
    c=$(ver_cmp "$NEW_VER" "$CUR")
    if [ "$c" = 0 ]; then
        say "已是最新版本 $CUR,无需更新(--force 可强制重装)"
        exit 0
    fi
    if [ "$c" = -1 ] && [ "$EXPLICIT" -eq 0 ]; then
        say "Release 上最新的是 $NEW_VER,比已安装的 $CUR 旧,不降级(需要降级请用 --version 指定)"
        exit 0
    fi
fi
say "新版本: $NEW_VER"

# ---------- 2. 备份并原子替换 ----------
cp -p "$BIN_PATH" "$BIN_PATH.bak"
cp "$NEW_BIN" "$BIN_PATH.new"
chmod 0755 "$BIN_PATH.new"
mv -f "$BIN_PATH.new" "$BIN_PATH"
RESTORE_PENDING=1
say "已替换 $BIN_PATH(旧版本备份为 $BIN_PATH.bak)"

# ---------- 3. 重启服务(独立进程执行,失败自动回滚) ----------
if [ "$PLATFORM" = linux ] && command -v systemctl >/dev/null 2>&1 && systemctl cat bolt >/dev/null 2>&1; then
    ADDR=$(systemctl show -p ExecStart --value bolt | awk '{for(i=1;i<NF;i++) if($i=="--http"){print $(i+1); exit}}')
elif [ "$PLATFORM" = darwin ] && launchctl print "system/$LABEL" >/dev/null 2>&1; then
    ADDR=$(/usr/libexec/PlistBuddy -c 'Print :ProgramArguments:2' "/Library/Application Support/bolt/$LABEL.plist" 2>/dev/null || true)
else
    RESTORE_PENDING=0
    say "未发现已注册的 bolt 服务,只替换了二进制(stdio 模式下由 MCP 客户端重新拉起即可)"
    exit 0
fi

# 重启必须由独立进程执行:如果本脚本是通过 bolt 自己运行的,重启 bolt 会连带结束本脚本
WORK=$(mktemp -d /tmp/bolt-update.XXXXXX)
STATUS="$WORK/status"
cat > "$WORK/restart.sh" <<'EOF'
#!/bin/sh
set -u
PLATFORM=$1
BIN_PATH=$2
STATUS=$3
ADDR=$4
NEW_VER=$5
CUR=$6
LABEL=io.jocay.bolt
trap 'rmdir "$BIN_PATH.update.lock" 2>/dev/null || true' EXIT
restart() {
    if [ "$PLATFORM" = linux ]; then systemctl restart bolt
    else launchctl kickstart -k "system/$LABEL"; fi
}
mainpid() {
    if [ "$PLATFORM" = linux ]; then
        systemctl is-active --quiet bolt || return 1
        systemctl show -p MainPID --value bolt
    else
        launchctl print "system/$LABEL" | awk '/^[[:space:]]*state = running/{ok=1}
            /^[[:space:]]*pid = /{pid=$3} END{if(ok && pid) print pid; else exit 1}'
    fi
}
# 仅对标准本机端点探测。禁用代理、重定向和 curl 配置,令牌不进入参数列表。
check_version() {
    expected=$1
    case "$ADDR" in
        :[0-9]*|0.0.0.0:*|127.0.0.1:*) host=127.0.0.1 ;;
        '[::]':*|'[::1]':*) host='[::1]' ;;
        *) return 0 ;; # 自定义地址仅检查重启和进程状态
    esac
    port=$(printf '%s\n' "$ADDR" | awk -F: '{print $NF}')
    case "$port" in ''|*[!0-9]*|0) return 0 ;; esac
    command -v curl >/dev/null 2>&1 || return 0
    [ "$expected" != unknown ] || return 0
    if [ "$PLATFORM" = linux ]; then
        token=$(sed -n 's/^BOLT_TOKEN=//p' /etc/bolt.env 2>/dev/null | tail -1 || true)
    else
        token=$(/usr/libexec/PlistBuddy -c 'Print :EnvironmentVariables:BOLT_TOKEN' "/Library/Application Support/bolt/$LABEL.plist" 2>/dev/null || true)
    fi
    # 仅解析安装脚本生成的普通值。自定义引号或转义由服务管理器解释。
    case "$token" in \"*|\'*|*\\*) return 0 ;; esac
    response=$(
        { if [ -n "$token" ]; then printf 'Authorization: Bearer %s\n' "$token"; fi; } |
        curl -q -fsS --noproxy '*' --max-time 3 -H @- -H 'Content-Type: application/json' \
          -H 'Accept: application/json' --data '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"bolt-update","version":"1"}}}' \
          "http://$host:$port/mcp"
    ) || return 1
    printf '%s' "$response" | grep -Fq '"serverInfo":{"name":"bolt","version":"'"$expected"'"}'
}
healthy() {
    sleep 2
    p1=$(mainpid) || return 1
    [ -n "$p1" ] && [ "$p1" != 0 ] && [ "$p1" != "$before" ] || return 1
    sleep 3
    p2=$(mainpid) || return 1
    [ "$p1" = "$p2" ] && check_version "$1"
}
sleep 1
before=$(mainpid || true)
if restart && healthy "$NEW_VER"; then
    result=ok
else
    before=$(mainpid || true)
    if cp -p "$BIN_PATH.bak" "$BIN_PATH.rollback" && mv -f "$BIN_PATH.rollback" "$BIN_PATH" &&
       restart && healthy "$CUR"; then
        result=rolled-back
    else
        result=rollback-failed
    fi
fi
printf '%s\n' "$result" > "$STATUS.tmp" && mv -f "$STATUS.tmp" "$STATUS"
EOF
set -- "$WORK/restart.sh" "$PLATFORM" "$BIN_PATH" "$STATUS" "$ADDR" "$NEW_VER" "$CUR"
if [ "$PLATFORM" = linux ] && command -v systemd-run >/dev/null 2>&1; then
    # 临时服务不在 bolt 的 cgroup 里,停止 bolt 时不会被一起杀掉
    systemd-run --quiet --collect --unit="bolt-update-$$" /bin/sh "$@"
else
    (trap '' HUP; sh "$@" </dev/null >/dev/null 2>&1 &)
fi
RESTORE_PENDING=0 LOCK_OWNER=0 # 重启可能终止调用者,由独立任务负责释放锁
say "正在重启服务…"

i=0
while [ $i -lt 60 ]; do
    if [ -f "$STATUS" ]; then
        break
    fi
    sleep 1
    i=$((i + 1))
done
case "$(cat "$STATUS" 2>/dev/null || echo timeout)" in
    ok)
        say "更新完成: $CUR -> $(bin_version "$BIN_PATH"),服务运行正常"
        rm -rf "$WORK"
        ;;
    rolled-back)
        rm -rf "$WORK"
        die "新版本服务启动失败,已回滚到 $CUR。查看日志: $([ "$PLATFORM" = linux ] && echo 'journalctl -u bolt -n 50' || echo '/var/log/bolt/stderr.log')"
        ;;
    rollback-failed)
        die "更新及自动回滚失败,请检查服务与备份 $BIN_PATH.bak。结果: $STATUS"
        ;;
    *)
        die "等待超时或状态未知,请检查 $STATUS"
        ;;
esac
