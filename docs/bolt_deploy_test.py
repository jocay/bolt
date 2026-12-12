#!/usr/bin/env python3
"""离线验证发布校验和重启逻辑。只跑隔离的脚本片段,不安装服务、不联网、不需要 root。"""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SH = os.environ.get("BOLT_TEST_SH", "sh")
INSTALL = (ROOT / "deploy/install.sh").read_text(encoding="utf8")
UPDATE = (ROOT / "deploy/update.sh").read_text(encoding="utf8")
WORKER = UPDATE.split("<<'EOF'\n", 1)[1].split("\nEOF\n", 1)[0]


def extract_fn(source, name):
    """按顶层函数名提取 POSIX sh 函数定义,避免依赖注释文本切片。"""
    lines = source.splitlines(keepends=True)
    header = f"{name}() {{\n"
    start = lines.index(header)
    for idx in range(start + 1, len(lines)):
        if lines[idx] == "}\n":
            return "".join(lines[start:idx + 1])
    raise ValueError(f"未找到函数结束符: {name}")


def run_sh(script, cwd, *args):
    return subprocess.run([SH, "-c", script, "test", *args], cwd=cwd, capture_output=True,
                          encoding="utf8", timeout=10)


class DeploymentTests(unittest.TestCase):
    def setUp(self):
        (ROOT / "target").mkdir(exist_ok=True)
        folder = tempfile.TemporaryDirectory(dir=ROOT / "target")
        self.addCleanup(folder.cleanup)
        self.cwd = Path(folder.name)

    def test_release_hash(self):
        # 下载器与哈希计算使用固定结果,直接调用两个脚本中的 verify_release_sha256。
        mocks = r"""
set -eu
BASE=fixture ASSET=bolt-linux-amd64 TMP=.
say() { :; }
die() { exit 1; }
fetch() {
    case "$1" in */SHA256SUMS) ;; *) exit 2 ;; esac
    [ "$mode" != missing ] || return 1
    printf '%s  %s\n' "$mode" "$ASSET" > "$2"
}
sha256sum() { printf 'correct  fixture\n'; }
mode=$1
"""
        for name, source in [("install", INSTALL), ("update", UPDATE)]:
            fn = extract_fn(source, "verify_release_sha256")
            for mode, code in [("missing", 1), ("incorrect", 1), ("correct", 0)]:
                with self.subTest(script=name, manifest=mode):
                    result = run_sh(mocks + fn + "\nverify_release_sha256 ./bolt\n", self.cwd, mode)
                    self.assertEqual(result.returncode, code, result.stderr)

    def test_install_without_auth(self):
        fn = extract_fn(INSTALL, "validate_auth")
        for addr, code in [("127.0.0.1:8080", 0), ("[::1]:8080", 0), ("0.0.0.0:8080", 1), ("[::]:8080", 1)]:
            with self.subTest(addr=addr):
                result = run_sh('HTTP_ADDR=$1 TOKEN=""\ndie() { exit 1; }\n' + fn + "\nvalidate_auth\n", self.cwd, addr)
                self.assertEqual(result.returncode, code, result.stderr)

    def test_linux_config(self):
        # 提取参数解析与配置生成函数,使用替身确认交付配置时指定了文件权限。
        fns = (
            extract_fn(INSTALL, "need_val")
            + extract_fn(INSTALL, "parse_args")
            + extract_fn(INSTALL, "write_linux_env")
        )
        defaults = """
set -eu
HTTP_ADDR=127.0.0.1:8080 TOKEN="" ALLOW="" DENY="" TIMEOUT_MS=30000
FILE_ROOT="" MAX_UPLOAD="" MAX_CALLS=128 MAX_CONNS=512 MAX_SESSIONS=64
SESSION_BUFFER=16M BUFFER_BUDGET=512M BINARY_SRC="" VERSION="" REINSTALL=0 NO_START=0 NO_ENABLE=0
TMP=. ENV_FILE=fixture.env
install() {
    [ "$*" = "-o root -g root -m 0600 ./bolt.env fixture.env" ] || exit 1
    cat ./bolt.env > fixture.env
}
"""
        result = run_sh(defaults + fns + '\nparse_args "$@"\nwrite_linux_env\n', self.cwd,
                        "--token", "fixture-token", "--max-conns", "30", "--max-calls", "12",
                        "--max-sessions", "8", "--session-buffer", "4M", "--buffer-budget", "96M")
        self.assertEqual(result.returncode, 0, result.stderr)
        values = (self.cwd / "fixture.env").read_text(encoding="utf8").splitlines()
        for value in ("TOKEN=fixture-token", "MAX_CONNS=30", "MAX_CALLS=12", "MAX_SESSIONS=8",
                      "SESSION_BUFFER=4M", "BUFFER_BUDGET=96M"):
            self.assertIn("BOLT_" + value, values)
        missing = run_sh(defaults + fns + '\nparse_args "$@"\n', self.cwd, "--token")
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("缺少参数值", missing.stderr)

    def test_update_lock_and_handoff(self):
        # 使用脚本自己的 cleanup / acquire_update_lock,所有文件操作均替换为记录调用。
        fns = (
            extract_fn(UPDATE, "need_val")
            + extract_fn(UPDATE, "parse_args")
            + extract_fn(UPDATE, "cleanup")
            + extract_fn(UPDATE, "acquire_update_lock")
        )
        mocks = r"""
set -eu
TMP=fixture BIN_PATH=./bolt scenario=$1
die() { exit 2; }
say() { :; }
mkdir() { [ "$scenario" != busy ]; }
rm() { :; }
cp() { echo copy; }
mv() { echo replace; }
rmdir() { echo release; }
"""
        for scenario, events in [("busy", []), ("submit-failed", ["copy", "replace", "release"]),
                                 ("submitted", []), ("skipped", ["release"])]:
            with self.subTest(scenario=scenario):
                run = mocks + fns + "\nacquire_update_lock\n"
                if scenario != "skipped":
                    run += "RESTORE_PENDING=1\n"
                if scenario == "submitted":
                    run += "RESTORE_PENDING=0 LOCK_OWNER=0\n"
                if scenario == "submit-failed":
                    run += "false\n"
                result = run_sh(run, self.cwd, scenario)
                self.assertEqual(result.returncode, {"busy": 2, "submit-failed": 1}.get(scenario, 0), result.stderr)
                self.assertEqual(result.stdout.splitlines(), events)
        missing = run_sh("set -eu\n" + extract_fn(UPDATE, "need_val") + extract_fn(UPDATE, "parse_args") + '\nparse_args "$@"\n',
                         self.cwd, "--version")
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("缺少参数值", missing.stderr)

    def test_restart(self):
        # 所有写入路径均属于临时目录,进程状态、重启、备份恢复、MCP 响应均由替身控制。
        mocks = r"""
sleep() { :; }
systemctl() {
    case "$1" in
        is-active) return 0 ;;
        show) echo "$pid" ;;
        restart)
            attempt=$((attempt + 1))
            if [ "$attempt" = 1 ]; then
                case "$scenario" in
                    same-pid) return 0 ;;
                    good|wrong-version) pid=20; return 0 ;;
                    *) return 1 ;;
                esac
            fi
            [ "$scenario" != restart-failed ] || return 1
            pid=30 ;;
        *) exit 2 ;;
    esac
}
cp() { [ "$scenario" != copy-failed ]; }
mv() {
    if [ "$3" = status ]; then cat "$2" > status
    else [ "$scenario" != move-failed ]; fi
}
rmdir() { echo released > lock-state; }
curl() {
    case "$*" in *fixture-token*) exit 2 ;; esac
    IFS= read -r auth || exit 2
    [ "$auth" = 'Authorization: Bearer fixture-token' ] || exit 2
    if [ "$pid" = 20 ] && [ "$scenario" = good ]; then version=2.0.0
    elif [ "$pid" = 30 ] && [ "$scenario" != rollback-unhealthy ]; then version=1.0.0
    else version=0.0.0; fi
    printf '{"result":{"serverInfo":{"name":"bolt","version":"%s"}}}' "$version"
}
pid=10 attempt=0 scenario=$1
set -- linux ./bolt status 127.0.0.1:8000 2.0.0 1.0.0
"""
        (self.cwd / "bolt.env").write_text("BOLT_TOKEN=fixture-token\n", encoding="utf8")
        worker = WORKER.replace("/etc/bolt.env", "./bolt.env")
        for scenario, expected in [
            ("good", "ok"), ("same-pid", "rolled-back"), ("wrong-version", "rolled-back"),
            ("restart-error", "rolled-back"), ("copy-failed", "rollback-failed"),
            ("move-failed", "rollback-failed"), ("restart-failed", "rollback-failed"),
            ("rollback-unhealthy", "rollback-failed"),
        ]:
            with self.subTest(scenario=scenario):
                for name in ("status", "lock-state"):
                    (self.cwd / name).write_text("", encoding="utf8")
                result = run_sh(mocks + worker, self.cwd, scenario)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((self.cwd / "status").read_text().strip(), expected, result.stderr)
                self.assertEqual((self.cwd / "lock-state").read_text().strip(), "released")


if __name__ == "__main__":
    unittest.main(verbosity=2)
