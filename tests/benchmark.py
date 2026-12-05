#!/usr/bin/env python3
"""用同一个客户端在临时数据目录运行服务端压测，结果写到 CSV。"""
import argparse
import csv
import io
import pathlib
import socket
import subprocess
import sys
import tempfile
import time


ROOT = pathlib.Path(__file__).resolve().parent.parent


def wait_for_port(process, port):
    for _ in range(120):
        if process.poll() is not None:
            raise RuntimeError("服务端提前退出")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return
        except OSError:
            time.sleep(0.025)
    raise RuntimeError("等待服务端超时")


def sample(server, port, publishers, consumers, messages, durable, legacy, data_root):
    with tempfile.TemporaryDirectory(prefix="mq-bench-", dir=data_root) as directory:
        args = [str(server)]
        if not legacy:
            args += [str(port), "data"]
        with tempfile.TemporaryFile() as log:
            process = subprocess.Popen(args, cwd=directory, stdout=log, stderr=log)
            try:
                wait_for_port(process, port)
                command = [
                    str(ROOT / "mqclient" / "mq_qps_test"), "-p", str(port),
                    "--publish-threads", str(publishers), "--consume-threads", str(consumers),
                    "-m", str(messages), "-s", "100", "-r", "1",
                ]
                if durable:
                    command.append("--durable")
                result = subprocess.run(command, capture_output=True, text=True, timeout=90)
                rows = list(csv.DictReader(io.StringIO(result.stdout)))
                if result.returncode or len(rows) != 1:
                    raise RuntimeError(result.stdout + result.stderr)
                return rows[0]
            except Exception:
                log.seek(0)
                print(log.read().decode(errors="replace")[-4000:], file=sys.stderr)
                raise
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    controls = parser.add_mutually_exclusive_group()
    controls.add_argument("--legacy-server", type=pathlib.Path)
    controls.add_argument("--baseline-server", type=pathlib.Path,
                          help="按新版参数启动对照服务端，并同时对照持久化场景")
    parser.add_argument("--data-root", type=pathlib.Path,
                        help="临时数据目录的父目录，可指定真实磁盘的挂载点")
    parser.add_argument("--samples", type=int, default=5)
    args = parser.parse_args()
    if args.samples < 1 or args.samples > 100:
        parser.error("--samples 必须在 1 至 100 之间")
    current = ROOT / "mqserver" / "mq_server"
    writer = None
    # 旧版不作持久化对照：它没有等消息同步到磁盘，对比不是同一语义。
    for publishers, consumers, messages, durable in (
        (1, 1, 1000, False), (4, 4, 1000, False), (10, 10, 1000, False), (4, 4, 250, True)
    ):
        for n in range(1, args.samples + 1):
            versions = [("current", current, False)]
            if args.legacy_server and not durable:
                versions.append(("legacy", args.legacy_server.resolve(), True))
            if args.baseline_server:
                versions.append(("baseline", args.baseline_server.resolve(), False))
            if n % 2:
                versions.reverse()
            for name, exe, legacy in versions:
                row = sample(exe, 8889 if legacy else free_port(), publishers, consumers, messages, durable, legacy, args.data_root)
                row["sample"] = n
                row = dict(version=name, publishers=publishers, consumers=consumers,
                           durable=int(durable), messages_per_publisher=messages, **row)
                if writer is None:
                    writer = csv.DictWriter(sys.stdout, row.keys(), lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)
                sys.stdout.flush()


if __name__ == "__main__":
    main()
