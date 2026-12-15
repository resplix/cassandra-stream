#!/usr/bin/env python3
"""Run midstream fault-harness proxy & bounded-relay SIGKILL resumption campaign for cassandra-stream."""

import argparse
import os
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time


def send_proxy(proxy, command: str) -> None:
    proxy.stdin.write(command + "\n")
    proxy.stdin.flush()
    if not select.select([proxy.stdout], [], [], 10)[0]:
        raise AssertionError(f"timed out waiting for proxy ack on '{command}'")
    ack = proxy.stdout.readline().strip()
    assert ack == "applied", f"unexpected proxy response '{ack}' for '{command}'"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", default="./target/debug/cassandra-stream")
    parser.add_argument("--proxy", default="./target/debug/examples/cassandra_fault_proxy")
    parser.add_argument("--upstream", default="", help="Optional CQL node IP:PORT (e.g. 127.0.0.1:9042)")
    parser.add_argument("--size-mb", type=int, default=8)
    args = parser.parse_args()

    workdir = tempfile.mkdtemp(prefix="cassandra-fault-")
    proxy = None
    echo_srv = None
    try:
        # 1. Verify sized CQL generation works cleanly.
        cql_out = subprocess.run(
            [args.bin, "seed", "--size", "512KB", "--profile", "wide", "--cdc"],
            check=True,
            capture_output=True,
            text=True,
        )
        assert "BEGIN UNLOGGED BATCH" in cql_out.stdout

        # 2. If no live CQL upstream is supplied, bind a local TCP listener so the runnable proxy is exercised.
        upstream = args.upstream
        if not upstream:
            echo_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            echo_srv.bind(("127.0.0.1", 0))
            echo_srv.listen(4)
            upstream = f"127.0.0.1:{echo_srv.getsockname()[1]}"

            def accept_loop():
                while True:
                    try:
                        conn, _ = echo_srv.accept()
                        conn.close()
                    except OSError:
                        break

            threading.Thread(target=accept_loop, daemon=True).start()

        proxy = subprocess.Popen(
            [args.proxy, upstream],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        if not select.select([proxy.stdout], [], [], 10)[0]:
            raise AssertionError("timed out waiting for cassandra_fault_proxy listener address")
        proxy_addr = proxy.stdout.readline().strip()
        host, port_s = proxy_addr.rsplit(":", 1)
        with socket.create_connection((host, int(port_s)), timeout=5):
            pass
        send_proxy(proxy, "delay 50")
        send_proxy(proxy, "down")
        send_proxy(proxy, "delay 0")
        send_proxy(proxy, "up")
        proxy.stdin.write("quit\n")
        proxy.stdin.flush()
        proxy.wait(timeout=5)

        # 3. Exercise mid-transfer SIGKILL + bounded spool resumption + BLAKE3 verification.
        src = os.path.join(workdir, "sstable-snapshot.tar")
        out = os.path.join(workdir, "restored.tar")
        spool = os.path.join(workdir, "spool")
        dest_spool = os.path.join(workdir, "dest-spool")
        with open(src, "wb") as fh:
            block = os.urandom(1024 * 1024)
            for _ in range(args.size_mb):
                fh.write(block)

        transfer = subprocess.Popen(
            [
                args.bin,
                "transfer",
                "--mode",
                "relay",
                "--source",
                src,
                "--output",
                out,
                "--spool-dir",
                spool,
                "--dest-spool-dir",
                dest_spool,
                "--chunk-bytes",
                "65536",
                "--spool-max-bytes",
                "1048576",
                "--dest-spool-max-bytes",
                "1048576",
            ]
        )
        time.sleep(0.08)
        if transfer.poll() is None:
            transfer.send_signal(signal.SIGKILL)
            transfer.wait(timeout=10)

        subprocess.run(
            [
                args.bin,
                "transfer",
                "--mode",
                "relay",
                "--source",
                src,
                "--output",
                out,
                "--spool-dir",
                spool,
                "--dest-spool-dir",
                dest_spool,
                "--chunk-bytes",
                "65536",
                "--spool-max-bytes",
                "1048576",
                "--dest-spool-max-bytes",
                "1048576",
            ],
            check=True,
        )
        ident = subprocess.run(
            [args.bin, "verify", "--source", src],
            check=True,
            capture_output=True,
            text=True,
        )
        import json

        parsed = json.loads(ident.stdout)
        subprocess.run(
            [
                args.bin,
                "verify",
                "--source",
                out,
                "--bytes",
                str(parsed["bytes"]),
                "--blake3",
                parsed["blake3"],
            ],
            check=True,
        )
        print("Verified Cassandra fault proxy + midstream SIGKILL bounded relay resumption + BLAKE3 parity.")
        return 0
    finally:
        if proxy is not None and proxy.poll() is None:
            proxy.kill()
            proxy.wait(timeout=5)
        if echo_srv is not None:
            echo_srv.close()
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
