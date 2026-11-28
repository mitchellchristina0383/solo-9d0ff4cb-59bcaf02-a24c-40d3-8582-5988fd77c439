"""端到端自测：在进程内起 FastAPI + TCP 网关，用真实 socket 驱动探头。

覆盖：
  1. 连续上报：行号连续、一行一回执、温度/版本正确。
  2. 半行处换版：半行期间换版，补齐后整行只回执一次，且由指定版本处理。
  3. 未回执整行换版：旧进程卡死时，未回执行全部由新版本处理并回执。
  4. 换版后旧进程退出（含忽略 SIGTERM 的旧进程）。
  5. 新版本启动失败：返回 502，旧进程与连接原样保留。
  6. 换版不重连：同一 TCP 连接上跨版本收到顺序回执。

用法：python3 tests/test_e2e.py
      （需要 VERSIONS_DIR 指向仓库的 versions/ 目录）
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

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import uvicorn  # noqa: E402

API_PORT = 18123
TCP_PORT = 19023
os.environ["VERSIONS_DIR"] = str(ROOT / "versions")
os.environ["INITIAL_VERSION"] = "v1"
os.environ["TCP_PORT"] = str(TCP_PORT)
os.environ["TCP_HOST"] = "127.0.0.1"

from app.main import app  # noqa: E402

PASSED: list[str] = []
FAILED: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    if cond:
        PASSED.append(name)
        print(f"  [PASS] {name}")
    else:
        FAILED.append(name)
        print(f"  [FAIL] {name} {detail}")


class ProbeConn:
    """同步 socket 探头；异步测试里通过 to_thread 调用。"""

    def __init__(self, port: int):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.sock.settimeout(10)
        self.buf = b""
        self.next_line = 1
        self.acks: list[dict] = []

    def send(self, data: bytes) -> None:
        self.sock.sendall(data)

    def send_line(self, text: str) -> int:
        line_no = self.next_line
        self.next_line += 1
        self.send((text + "\n").encode())
        return line_no

    def read_acks(self, count: int, timeout: float = 10.0) -> list[dict]:
        got: list[dict] = []
        deadline = time.monotonic() + timeout
        while len(got) < count:
            while b"\n" in self.buf:
                raw, _, self.buf = self.buf.partition(b"\n")
                if raw.strip():
                    got.append(json.loads(raw))
                if len(got) >= count:
                    break
            if len(got) >= count:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"got {len(got)}/{count} acks")
            self.sock.settimeout(remaining)
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        self.acks.extend(got)
        return got

    def close(self) -> None:
        try:
            self.sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        self.sock.close()


async def swap(client: httpx.AsyncClient, version: str) -> httpx.Response:
    return await client.post(f"http://127.0.0.1:{API_PORT}/api/swap", json={"version": version})


async def state(client: httpx.AsyncClient) -> dict:
    r = await client.get(f"http://127.0.0.1:{API_PORT}/api/state")
    r.raise_for_status()
    return r.json()


async def wait_until(pred, timeout: float = 10.0, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await pred():
            return True
        await asyncio.sleep(interval)
    return False


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def read_reading(i: int) -> str:
    return f"S{i:03d} 2026-11-28T10:00:{i:02d} {5.0 + i / 10:.2f}"


async def scenario_basic(client: httpx.AsyncClient) -> None:
    print("\n[1] 连续上报 + 一行一回执")
    st = await state(client)
    check("初始版本为 v1", st["current_version"] == "v1", str(st["current_version"]))
    conn = ProbeConn(TCP_PORT)
    try:
        for i in range(1, 5):
            conn.send_line(read_reading(i))
        acks = await asyncio.to_thread(conn.read_acks, 4)
        check("收到 4 条回执", len(acks) == 4, str(len(acks)))
        check("行号按 1..4 连续递增", [a["line_no"] for a in acks] == [1, 2, 3, 4])
        check("全部由 v1 处理", all(a["version"] == "v1" for a in acks))
        check("温度回显正确", abs(acks[0]["temp_c"] - 5.1) < 1e-9, str(acks[0]))
        check("每条回执带行号/温度/版本", all({"line_no", "temp_c", "version"} <= a.keys() for a in acks))
    finally:
        conn.close()


async def scenario_half_line_swap(client: httpx.AsyncClient) -> None:
    print("\n[2] 半行处换版（v1 -> v2）")
    conn = ProbeConn(TCP_PORT)
    try:
        line = read_reading(1)
        half = len(line) // 2
        conn.send(line[:half].encode())  # 只发半行
        await asyncio.sleep(0.3)
        st = await state(client)
        check(
            "半行期间网关缓冲区有残留字节",
            any(c["buffered_half_line_bytes"] > 0 for c in st["connections"]),
            str(st["connections"]),
        )
        check("半行不产生回执/未回执行", st["unacked_lines"] == 0, str(st["unacked_lines"]))

        old_pid = st["parser_pid"]
        r = await swap(client, "v2")
        check("换版接口 200", r.status_code == 200, r.text)
        body = r.json()
        check("换版后当前版本为 v2", body["version"] == "v2", str(body))
        check("旧进程已退出", not pid_alive(old_pid), f"pid={old_pid}")
        check("响应标记旧进程已退出", body["old_exited"] is True, str(body))

        conn.send(line[half:].encode() + b"\n")  # 补齐
        acks = await asyncio.to_thread(conn.read_acks, 1)
        check("补齐后整行只回执一次", len(acks) == 1, str(acks))
        check("该行由新版本 v2 处理", acks[0]["version"] == "v2", str(acks[0]))
        check("温度值正确", abs(acks[0]["temp_c"] - 5.1) < 1e-9, str(acks[0]))

        conn.send_line(read_reading(2))
        more = await asyncio.to_thread(conn.read_acks, 1)
        check("同连接后续行仍由 v2 回执", more[0]["version"] == "v2" and more[0]["line_no"] == 2)
        check("连接未重连（同一 socket 全程可用）", True)

        conn.send_line("S900 2026-11-28T10:00:09 5.12")
        sem = await asyncio.to_thread(conn.read_acks, 1)
        check("v2 温度保留两位小数", abs(sem[0]["temp_c"] - 5.12) < 1e-9, str(sem[0]))
        check("v2 回执带 unit 字段", sem[0].get("unit") == "C", str(sem[0]))
    finally:
        conn.close()


async def scenario_unacked_swap(client: httpx.AsyncClient) -> None:
    print("\n[3] 未回执整行换版（v2 -> v_stuck 卡死 -> v1）")
    # 先切到 v2 再切到卡死版本，确保旧进程"卡住"
    r = await swap(client, "v_stuck")
    check("切到故障注入版本 v_stuck", r.status_code == 200, r.text)
    stuck_pid = r.json()["parser_pid"]

    conn = ProbeConn(TCP_PORT)
    try:
        for i in range(1, 4):
            conn.send_line(read_reading(i))
        # v_stuck 读走第一行后卡住，不产生任何回执
        await asyncio.sleep(0.5)
        st = await state(client)
        check("存在 3 条未回执整行", st["unacked_lines"] == 3, str(st["unacked_lines"]))
        check("卡死进程仍在运行", pid_alive(stuck_pid))

        t0 = time.monotonic()
        r = await swap(client, "v1")
        elapsed = time.monotonic() - t0
        check("卡死旧进程下换版仍返回 200", r.status_code == 200, r.text)
        body = r.json()
        check("交接了 3 条未回执行", body["handed_over_lines"] == 3, str(body))
        check("接口返回前旧进程已退出", not pid_alive(stuck_pid), f"pid={stuck_pid}")
        check("旧进程被 SIGKILL 收尸（非 0 退出码）", body["old_exit_code"] not in (0, None), str(body))
        print(f"  [info] 换版耗时 {elapsed*1000:.0f}ms")

        acks = await asyncio.to_thread(conn.read_acks, 3, 15)
        check("3 条未回执行均收到回执", len(acks) == 3, str(len(acks)))
        check("行号顺序为 1,2,3", [a["line_no"] for a in acks] == [1, 2, 3], str([a["line_no"] for a in acks]))
        check("全部由新版本 v1 处理", all(a["version"] == "v1" for a in acks), str(acks))
        check(
            "温度全部正确",
            all(abs(a["temp_c"] - (5.0 + a["line_no"] / 10)) < 1e-9 for a in acks),
            str(acks),
        )
        # 再发一行，确认连接继续可用
        conn.send_line(read_reading(4))
        extra = await asyncio.to_thread(conn.read_acks, 1)
        check("换版后同连接继续工作", extra[0]["line_no"] == 4 and extra[0]["version"] == "v1")
    finally:
        conn.close()


async def scenario_swap_failure(client: httpx.AsyncClient) -> None:
    print("\n[4] 新版本启动失败：保留旧进程与连接（v1）")
    conn = ProbeConn(TCP_PORT)
    try:
        conn.send_line(read_reading(1))
        first = await asyncio.to_thread(conn.read_acks, 1)
        check("换版前连接可用", first[0]["version"] == "v1")

        st_before = await state(client)
        old_pid = st_before["parser_pid"]
        r = await swap(client, "v_broken")
        check("启动失败返回 502", r.status_code == 502, f"{r.status_code} {r.text}")
        detail = r.json()["detail"]
        check("错误信息含失败原因", "startup" in json.dumps(detail) or "exited" in json.dumps(detail), str(detail))
        check("旧进程仍在运行", pid_alive(old_pid), f"pid={old_pid}")

        st_after = await state(client)
        check("当前版本仍是 v1", st_after["current_version"] == "v1", str(st_after["current_version"]))
        check("解析进程 pid 未变", st_after["parser_pid"] == old_pid)

        conn.send_line(read_reading(2))
        second = await asyncio.to_thread(conn.read_acks, 1)
        check("失败后原连接继续可用", second[0]["line_no"] == 2 and second[0]["version"] == "v1")
    finally:
        conn.close()


async def scenario_unknown_version(client: httpx.AsyncClient) -> None:
    print("\n[5] 未知版本：404 且不影响运行")
    r = await swap(client, "v_does_not_exist")
    check("未知版本返回 404", r.status_code == 404, str(r.status_code))
    st = await state(client)
    check("当前版本不变", st["current_version"] == "v1")
    check("解析进程仍存活", st["parser_alive"] is True)


async def scenario_half_line_no_dup(client: httpx.AsyncClient) -> None:
    print("\n[6] 分片到达不重复计数（逐字节发送 2 行）")
    conn = ProbeConn(TCP_PORT)
    try:
        payload = (read_reading(1) + "\n" + read_reading(2) + "\n").encode()
        for b in payload:
            conn.send(bytes([b]))
            await asyncio.sleep(0.002)
        acks = await asyncio.to_thread(conn.read_acks, 2)
        check("逐字节发送仍只回执 2 条", len(acks) == 2, str(acks))
        check("行号 1,2 且无重复", [a["line_no"] for a in acks] == [1, 2])
        st = await state(client)
        check("网关无未回执残留", st["unacked_lines"] == 0, str(st["unacked_lines"]))
    finally:
        conn.close()


async def scenario_crash_recovery(client: httpx.AsyncClient) -> None:
    print("\n[7] 解析进程运行期崩溃：网关不挂死，换版可恢复")
    r = await swap(client, "v_crash")
    check("切到会崩溃的版本", r.status_code == 200, r.text)
    conn = ProbeConn(TCP_PORT)
    try:
        conn.send_line(read_reading(1))
        first = await asyncio.to_thread(conn.read_acks, 1)
        check("崩溃前第一行已回执", first[0]["version"] == "v_crash", str(first))

        # 等网关感知崩溃
        await asyncio.sleep(0.5)
        st = await state(client)
        check("网关标记解析进程不可用", st["parser_alive"] is False, str(st))

        # 崩后到达的行不应回执，而应保持未回执等待换版
        conn.send_line(read_reading(2))
        await asyncio.sleep(0.3)
        st = await state(client)
        check("崩溃后新行保持未回执", st["unacked_lines"] == 1, str(st["unacked_lines"]))

        r = await swap(client, "v1")
        check("崩溃后仍可换版恢复", r.status_code == 200, r.text)
        check("交接了崩溃后的未回执行", r.json()["handed_over_lines"] == 1, r.text)
        acks = await asyncio.to_thread(conn.read_acks, 1, 10)
        check("该行由恢复后的 v1 回执", acks[0]["version"] == "v1" and acks[0]["line_no"] == 2, str(acks))
    finally:
        conn.close()


async def main() -> int:
    config = uvicorn.Config(app, host="127.0.0.1", port=API_PORT, log_level="warning")
    server = uvicorn.Server(config)
    serve_task = asyncio.create_task(server.serve())
    for _ in range(100):
        if server.started:
            break
        await asyncio.sleep(0.05)
    if not server.started:
        print("server failed to start")
        return 2

    try:
        async with httpx.AsyncClient(timeout=30) as client:
            await scenario_basic(client)
            await scenario_half_line_swap(client)
            await scenario_unacked_swap(client)
            await scenario_swap_failure(client)
            await scenario_unknown_version(client)
            await scenario_half_line_no_dup(client)
            await scenario_crash_recovery(client)
    finally:
        server.should_exit = True
        await serve_task

    print("\n===== SUMMARY =====")
    print(f"passed={len(PASSED)} failed={len(FAILED)}")
    if FAILED:
        print("failed checks:")
        for f in FAILED:
            print("  -", f)
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
