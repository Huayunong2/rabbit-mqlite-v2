#!/usr/bin/env python3
"""使用临时目录和回环端口验证实际 TCP 链路。"""
import os
import pathlib
import socket
import struct
import subprocess
import sys
import tempfile
import time


HERE = pathlib.Path(__file__).resolve().parent
SERVER = HERE.parent / "mqserver" / "mq_server"
TEST = HERE / "integration"


def run_phase(data, phase):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with tempfile.TemporaryFile() as log:
        env = os.environ.copy()
        if phase in ("disk", "dead_write"):
            if phase == "disk":
                env["MQ_TEST_DISK_GATE"] = str(data / "pause-fdatasync")
            else:
                env["MQ_TEST_FAIL_SYNC_ONCE"] = str(data / "fail-fdatasync")
            env["LD_PRELOAD"] = str(HERE / "disk_gate.so")
            env["ASAN_OPTIONS"] = env.get("ASAN_OPTIONS", "") + ":verify_asan_link_order=0"
        child = subprocess.Popen(
            [SERVER, str(port), data], stdout=log, stderr=subprocess.STDOUT, env=env
        )
        try:
            for _ in range(100):
                if child.poll() is not None:
                    raise RuntimeError("服务端未正常启动")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                        break
                except OSError:
                    time.sleep(0.03)
            else:
                raise RuntimeError("等待服务端端口超时")
            result = subprocess.run(
                [TEST, str(port), phase, data], timeout=30, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
            )
            if result.returncode:
                raise RuntimeError(result.stdout)
            if child.poll() is not None:
                raise RuntimeError("测试期间服务端提前退出")
            print(next(line for line in result.stdout.splitlines() if line.startswith("PASS ")))
        except Exception:
            log.seek(0)
            print(log.read().decode(errors="replace")[-6000:], file=sys.stderr)
            raise
        finally:
            if child.poll() is None:
                child.kill()  # 模拟进程突然退出，不让正常退出掩盖落盘问题。
                child.wait(timeout=5)
        log.seek(0)
        output = log.read().decode(errors="replace")
        if "AddressSanitizer" in output or "runtime error:" in output:
            raise RuntimeError(output[-6000:])


def main():
    with tempfile.TemporaryDirectory(prefix="mq-test-") as name:
        base = pathlib.Path(name)
        run_phase(base / "live", "live")
        run_phase(base / "limits", "limits")
        run_phase(base / "disk", "disk")
        for phase in ("write", "read", "empty"):
            run_phase(base / "restart", phase)
        run_phase(base / "dead", "dead")
        data = base / "dead_restart"
        run_phase(data, "dead_write")
        # 进程中断留下的半条追加记录不应挡住已同步的数据。
        with (data / "durable_dead.mqd").open("ab") as damaged:
            damaged.write(struct.pack("@N", 64))
            damaged.write(b"partial")
        run_phase(data, "dead_read")
        run_phase(data, "dead_empty")


if __name__ == "__main__":
    main()
