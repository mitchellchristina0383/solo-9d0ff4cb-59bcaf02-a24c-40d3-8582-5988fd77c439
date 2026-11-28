"""换版竞态压测：探头发送线程持续上报，主线程反复换版。

预期：所有整行各收到一条回执，行号 1..N 连续无缺无重；不允许连接断开。
用法：python3 tests/test_swap_churn.py
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import sys
import time
from pathlib import Path

import httpx
import uvicorn

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

API_PORT = 18124
TCP_PORT = 19024
os.environ["VERSIONS_DIR"] = str(ROOT / "versions")
os.environ["INITIAL_VERSION"] = "v1"
os.environ["TCP_PORT"] = str(TCP_PORT)
os.environ["TCP_HOST"] = "127.0.0.1"

from app.main import app  # noqa: E402


def pump(sock: socket.socket, total: int, out: dict) -> None:
    """发送 total 行，并把分段随机切碎，制造半行。"""
    try:
        for i in range(1, total + 1):
            text = f"S{i:04d} 2026-11-28T10:30:00 {5.0 + (i % 50) / 10:.2f}\n"
            data = text.encode()
            cut = max(1, len(data) // 2)
            sock.sendall(data[:cut])
            time.sleep(0.001)
            sock.sendall(data[cut:])
            if i % 7 == 0:
                time.sleep(0.01)
        sock.shutdown(socket.SHUT_WR)
        out["sent"] = total
    except Exception as exc:  # noqa: BLE001
        out["error"] = repr(exc)


def read_all(sock: socket.socket, out: dict) -> None:
    buf = b""
    acks = []
    try:
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            buf += chunk
            while b"\n" in buf:
                raw, _, buf = buf.partition(b"\n")
                if raw.strip():
                    acks.append(json.loads(raw))
    except Exception as exc:  # noqa: BLE001
        out["read_error"] = repr(exc)
    finally:
        out["acks"] = acks


async def main() -> int:
    total = 300
    config = uvicorn.Config(app, host="127.0.0.1", port=API_PORT, log_level="error")
    server = uvicorn.Server(config)
    serve_task = asyncio.create_task(server.serve())
    for _ in range(100):
        if server.started:
            break
        await asyncio.sleep(0.05)

    sock = socket.create_connection(("127.0.0.1", TCP_PORT), timeout=15)
    sock.settimeout(20)
    send_out: dict = {}
    recv_out: dict = {}

    sender = asyncio.create_task(asyncio.to_thread(pump, sock, total, send_out))
    reader = asyncio.create_task(asyncio.to_thread(read_all, sock, recv_out))

    versions = ["v2", "v1"]
    swaps = 0
    async with httpx.AsyncClient(timeout=30) as client:
        while not reader.done() and swaps < 60:
            v = versions[swaps % len(versions)]
            r = await client.post(
                f"http://127.0.0.1:{API_PORT}/api/swap", json={"version": v}
            )
            if r.status_code != 200:
                print("swap failed:", r.status_code, r.text)
                break
            swaps += 1
            await asyncio.sleep(0.05)

    await sender
    try:
        await asyncio.wait_for(reader, timeout=20)
    except asyncio.TimeoutError:
        print("reader timed out")
    sock.close()
    server.should_exit = True
    await serve_task

    acks = recv_out.get("acks", [])
    nums = [a["line_no"] for a in acks]
    expected = list(range(1, total + 1))
    versions_seen = sorted({a["version"] for a in acks})

    print(f"sent={send_out.get('sent')} acks={len(acks)} swaps={swaps}")
    print(f"versions_seen={versions_seen}")
    print(f"send_error={send_out.get('error')} read_error={recv_out.get('read_error')}")
    ok = True
    if send_out.get("error") or recv_out.get("read_error"):
        ok = False
    if len(acks) != total:
        print(f"FAIL: expected {total} acks, got {len(acks)}")
        ok = False
    if nums != expected:
        missing = sorted(set(expected) - set(nums))
        dupes = sorted({n for n in nums if nums.count(n) > 1})
        print(f"FAIL: line numbers mismatch. missing={missing[:20]} dupes={dupes[:20]}")
        ok = False
    if len(set(versions_seen)) < 2:
        print("WARN: only one version observed")
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
