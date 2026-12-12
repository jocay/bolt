#!/usr/bin/env python3
"""Unix 性能基准:stdio 短命令、HTTP keep-alive、1 MiB 大输出命令及 /files 16 MiB 吞吐。只记录数据,不依赖 CI 主机绝对速度。"""
import http.client
import json
import math
import os
from pathlib import Path
import resource
import shutil
import socket
import subprocess
import sys
import tempfile
import time


def pcts(group):
    s = sorted(group)
    n = len(s)
    return {f"p{q}_ms": round(s[math.ceil(q * n / 100) - 1], 3) for q in (50, 95, 99)}


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def bench_stdio(binary, env, samples=100):
    times = {False: [], True: []}
    with subprocess.Popen([binary], env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        def rpc(rid, method, params):
            data = json.dumps(dict(jsonrpc="2.0", id=rid, method=method, params=params))
            proc.stdin.write((data + "\n").encode())
            proc.stdin.flush()
            while True:
                answer = json.loads(proc.stdout.readline())
                if answer.get("id") == rid:
                    return answer["result"]

        try:
            rpc(0, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                  "clientInfo": {"name": "bolt-bench", "version": "1"}})
            proc.stdin.write(b'{"jsonrpc":"2.0","method":"notifications/initialized"}\n')
            for i in range(2 * (samples + 5)):
                enabled = bool(i % 2)
                params = {"name": "run_command", "arguments": {"command": "printf ok", "timeout_ms": 3000}}
                if enabled:
                    params["_meta"] = {"progressToken": i}
                start = time.perf_counter_ns()
                result = rpc(i + 1, "tools/call", params)
                elapsed = (time.perf_counter_ns() - start) / 1_000_000
                assert result["structuredContent"]["stdout"] == "ok", result
                if i >= 10:
                    times[enabled].append(elapsed)
        finally:
            proc.stdin.close()
            if proc.wait(timeout=5):
                raise RuntimeError("bolt 异常退出")
    for enabled, group in times.items():
        print(json.dumps(dict(bench="stdio_cmd", progress=enabled, samples=samples, **pcts(group))))


def bench_http(binary, env, ping_samples=100, cmd_samples=50, big_samples=10, file_mib=16):
    port = free_port()
    tmpdir = tempfile.mkdtemp(prefix="bolt-bench-")
    proc = subprocess.Popen(
        [binary, "--http", f"127.0.0.1:{port}", "--file-root", tmpdir],
        env=env,
        stderr=subprocess.DEVNULL,
    )
    try:
        # 等待端口就绪
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.02)
        assert proc.poll() is None, "bolt HTTP 启动失败"

        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        hdrs = {"Content-Type": "application/json", "Accept": "application/json"}

        def post(rid, method, params=None):
            payload = {"jsonrpc": "2.0", "id": rid, "method": method}
            if params is not None:
                payload["params"] = params
            conn.request("POST", "/mcp", json.dumps(payload), hdrs)
            resp = conn.getresponse()
            body = resp.read()
            assert resp.status == 200, (resp.status, body[:200])
            return json.loads(body)["result"]

        # 1) HTTP keep-alive ping
        ping_times = []
        for i in range(ping_samples + 10):
            t0 = time.perf_counter_ns()
            post(i, "ping")
            dt = (time.perf_counter_ns() - t0) / 1_000_000
            if i >= 10:
                ping_times.append(dt)
        print(json.dumps(dict(bench="http_ping", samples=ping_samples, **pcts(ping_times))))

        # 2) HTTP keep-alive 短命令
        cmd_times = []
        for i in range(cmd_samples + 5):
            t0 = time.perf_counter_ns()
            res = post(1000 + i, "tools/call", {"name": "run_command", "arguments": {"command": "printf ok"}})
            dt = (time.perf_counter_ns() - t0) / 1_000_000
            assert res["structuredContent"]["stdout"] == "ok"
            if i >= 5:
                cmd_times.append(dt)
        print(json.dumps(dict(bench="http_cmd", samples=cmd_samples, **pcts(cmd_times))))

        # 3) 1 MiB 大输出命令(衡量捕获与直出 JSON 序列化开销)
        big_times = []
        big_cmd = "dd if=/dev/zero bs=65536 count=16 2>/dev/null | LC_ALL=C tr '\\0' a"
        for i in range(big_samples + 2):
            t0 = time.perf_counter_ns()
            res = post(2000 + i, "tools/call", {"name": "run_command", "arguments": {"command": big_cmd, "max_output_bytes": 2 << 20}})
            dt = (time.perf_counter_ns() - t0) / 1_000_000
            assert len(res["structuredContent"]["stdout"]) == 1 << 20
            if i >= 2:
                big_times.append(dt)
        print(json.dumps(dict(bench="http_1m_output", samples=big_samples, **pcts(big_times))))

        # 4) /files 16 MiB 二进制直传吞吐
        blob = b"x" * (file_mib << 20)
        fpath = os.path.join(tmpdir, "bench.bin")
        t0 = time.perf_counter_ns()
        conn.request("PUT", f"/files?path={fpath}", body=blob)
        resp = conn.getresponse()
        resp.read()
        assert resp.status == 201, resp.status
        put_s = (time.perf_counter_ns() - t0) / 1e9

        t0 = time.perf_counter_ns()
        conn.request("GET", f"/files?path={fpath}")
        resp = conn.getresponse()
        got = resp.read()
        assert resp.status == 200 and len(got) == len(blob)
        get_s = (time.perf_counter_ns() - t0) / 1e9
        conn.close()
        print(json.dumps({
            "bench": "http_files",
            "size_mib": file_mib,
            "put_mib_s": round(file_mib / put_s, 1),
            "get_mib_s": round(file_mib / get_s, 1),
        }))
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)
        shutil.rmtree(tmpdir, ignore_errors=True)


def benchmark():
    binary = os.environ.get("BOLT_BIN") or Path(__file__).resolve().parents[1] / "target/release/bolt"
    env = {k: v for k, v in os.environ.items() if not k.startswith("BOLT_")}
    bench_stdio(binary, env)
    bench_http(binary, env)
    peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    print(json.dumps({"peak_rss_kib": peak // 1024 if sys.platform == "darwin" else peak}))


if __name__ == "__main__":
    benchmark()
