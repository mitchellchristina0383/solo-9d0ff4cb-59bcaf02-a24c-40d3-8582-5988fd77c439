#!/usr/bin/env python3
"""探头样例：TCP 长连接逐行上报温度，并校验回执。

用法示例：
  # 1) 正常连续上报 3 行
  python3 tools/probe.py --lines 3

  # 2) 手动控制发送节奏（回车后发一段）：先发半行，等待换版，再补齐
  python3 tools/probe.py --manual

  # 3) 半行换版演示：发半行 -> 暂停 8 秒（期间去 /docs 换版）-> 补齐 -> 再发两行
  python3 tools/probe.py --script half-line --pause 8

  # 4) 未回执换版演示：发两行后立刻断读回执 8 秒，期间换版
  python3 tools/probe.py --script unacked --pause 8

  # 5) 真实探头持续上报（每 2 秒一行），Ctrl-C 结束
  python3 tools/probe.py --continuous --interval 2

校验内容：每条整行必须有且只有一条回执，回执 line_no 连续且递增，
temp_c 与发送值一致，version 字段标出处理进程版本。
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import time
from dataclasses import dataclass


def now_stamp() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S")


def reading(index: int, temp: float | None = None) -> str:
    if temp is None:
        temp = round(4.0 + index * 0.25, 2)
    return f"S{index:03d} {now_stamp()} {temp:.2f}"


@dataclass
class Ack:
    line_no: int
    temp_c: float | None
    version: str
    ok: bool
    error: str | None


class Probe:
    def __init__(self, host: str, port: int, ack_timeout: float = 5.0):
        self.host = host
        self.port = port
        self.ack_timeout = ack_timeout
        self.sock: socket.socket | None = None
        self.buf = b""
        self.expected_temp: dict[int, float | None] = {}
        self.acks: list[Ack] = []
        self.line_no = 0

    def connect(self) -> None:
        self.sock = socket.create_connection((self.host, self.port), timeout=10)
        self.sock.settimeout(self.ack_timeout)
        print(f"[probe] connected to {self.host}:{self.port}")

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            self.sock.close()
            self.sock = None
        print("[probe] connection closed")

    def send_raw(self, data: bytes) -> None:
        assert self.sock is not None
        self.sock.sendall(data)
        print(f"[probe] sent {len(data)} bytes: {data!r}")

    def send_line(self, text: str, temp: float | None = None) -> int:
        self.line_no += 1
        self.expected_temp[self.line_no] = temp
        self.send_raw((text + "\n").encode())
        print(f"[probe] -> line {self.line_no}: {text}")
        return self.line_no

    def read_acks(self, count: int, timeout: float | None = None) -> list[Ack]:
        """读取 count 条回执；中途超时则抛 TimeoutError（已读到的仍保留）。"""
        assert self.sock is not None
        deadline = time.monotonic() + (
            timeout if timeout is not None else self.ack_timeout * max(count, 1)
        )
        got: list[Ack] = []
        while len(got) < count:
            while b"\n" in self.buf:
                raw, _, self.buf = self.buf.partition(b"\n")
                if not raw.strip():
                    continue
                msg = json.loads(raw)
                ack = Ack(
                    line_no=msg["line_no"],
                    temp_c=msg.get("temp_c"),
                    version=msg.get("version", "?"),
                    ok=bool(msg.get("ok")),
                    error=msg.get("error"),
                )
                got.append(ack)
                self.acks.append(ack)
                print(
                    f"[probe] <- ack line {ack.line_no}: "
                    f"temp={ack.temp_c} version={ack.version} ok={ack.ok}"
                    + (f" error={ack.error}" if ack.error else "")
                )
                if len(got) >= count:
                    return got
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"timed out waiting for acks ({len(got)}/{count})")
            self.sock.settimeout(remaining)
            try:
                chunk = self.sock.recv(4096)
            except socket.timeout:
                raise TimeoutError(
                    f"timed out waiting for acks ({len(got)}/{count})"
                ) from None
            if not chunk:
                raise ConnectionError("server closed connection")
            self.buf += chunk
        return got

    def pause_reading(self, seconds: float) -> None:
        """故意不读回执，模拟"尚未回执"的窗口。"""
        print(f"[probe] not reading acks for {seconds}s ...")
        time.sleep(seconds)

    # ---------------------------------------------------------------- 自检

    def verify(self) -> bool:
        print("\n[probe] ===== verification =====")
        ok = True
        seen = [a.line_no for a in self.acks]
        if len(seen) != len(set(seen)):
            print(f"[FAIL] duplicate acks: {seen}")
            ok = False
        if seen != sorted(seen):
            print(f"[FAIL] acks out of order: {seen}")
            ok = False
        if seen:
            expected = list(range(1, max(seen) + 1))
            if seen != expected:
                print(f"[FAIL] missing line numbers: expected {expected}, got {seen}")
                ok = False
        for a in self.acks:
            want = self.expected_temp.get(a.line_no)
            if want is not None and a.temp_c is not None:
                # v1 回一位小数、v2 回两位；允许版本精度差，但不允许数值偏差过大。
                if abs(a.temp_c - want) > 0.05 + 1e-9:
                    print(
                        f"[FAIL] line {a.line_no}: temp {a.temp_c} != sent {want}"
                    )
                    ok = False
        versions = sorted({a.version for a in self.acks})
        print(f"[probe] acks={len(self.acks)} versions={versions}")
        print("[probe] RESULT:", "PASS" if ok else "FAIL")
        return ok


def run_normal(probe: Probe, lines: int) -> bool:
    sent = 0
    for i in range(lines):
        probe.send_line(reading(i + 1), round(4.0 + (i + 1) * 0.25, 2))
        sent += 1
    probe.read_acks(sent)
    return probe.verify()


def run_manual(probe: Probe) -> bool:
    print(
        "[probe] manual mode: type text, Enter to send it verbatim as a segment.\n"
        "        empty line sends '\\n' (finishes a half line); '!quit' ends."
    )
    while True:
        text = input("segment> ")
        if text.strip() == "!quit":
            break
        if text == "":
            probe.send_raw(b"\n")
            probe.line_no += 1
            probe.expected_temp[probe.line_no] = None
            continue
        probe.send_raw(text.encode())
    try:
        probe.read_acks(probe.line_no, timeout=2.0)
    except TimeoutError as exc:
        print(f"[probe] note: {exc}")
    return probe.verify()


def run_half_line(probe: Probe, pause: float) -> bool:
    """半行换版：先发不含换行的一半，暂停（期间换版），再补齐整行。"""
    line = reading(1, 5.50)
    half = len(line) // 2
    part_a, part_b = line[:half], line[half:]
    print(f"[probe] will split: {line!r} -> {part_a!r} + {part_b!r}")
    probe.send_raw(part_a.encode())
    probe.pause_reading(pause)
    print("[probe] (if you swapped during the pause, this line must still be acked once)")
    probe.send_raw(part_b.encode() + b"\n")
    probe.line_no += 1
    probe.expected_temp[probe.line_no] = 5.50
    probe.read_acks(1, timeout=10)
    for i in range(2, 4):
        probe.send_line(reading(i, 6.0 + i / 10), round(6.0 + i / 10, 2))
    probe.read_acks(2, timeout=10)
    return probe.verify()


def run_unacked(probe: Probe, pause: float) -> bool:
    """未回执换版：连发两行后不读回执，暂停期间换版，再读全部回执。"""
    probe.send_line(reading(1, 7.10), 7.10)
    probe.send_line(reading(2, 7.20), 7.20)
    probe.pause_reading(pause)
    print("[probe] resuming reads; both lines must be acked exactly once")
    probe.read_acks(2, timeout=15)
    probe.send_line(reading(3, 7.30), 7.30)
    probe.read_acks(1, timeout=10)
    return probe.verify()


def run_continuous(probe: Probe, interval: float) -> bool:
    print("[probe] continuous mode, Ctrl-C to stop")
    i = 0
    try:
        while True:
            i += 1
            temp = round(3.5 + (i % 20) * 0.1, 2)
            probe.send_line(reading(i, temp), temp)
            probe.read_acks(1, timeout=10)
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\n[probe] stopped by user")
    return probe.verify()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9009)
    parser.add_argument(
        "--script",
        choices=["normal", "half-line", "unacked", "manual", "continuous"],
        default="normal",
    )
    parser.add_argument("--lines", type=int, default=3)
    parser.add_argument("--pause", type=float, default=8.0)
    parser.add_argument("--interval", type=float, default=2.0)
    args = parser.parse_args()

    probe = Probe(args.host, args.port)
    probe.connect()
    try:
        if args.script == "normal":
            ok = run_normal(probe, args.lines)
        elif args.script == "manual":
            ok = run_manual(probe)
        elif args.script == "half-line":
            ok = run_half_line(probe, args.pause)
        elif args.script == "unacked":
            ok = run_unacked(probe, args.pause)
        else:
            ok = run_continuous(probe, args.interval)
    except (TimeoutError, ConnectionError) as exc:
        print(f"[probe] ERROR: {exc}")
        probe.verify()
        ok = False
    finally:
        probe.close()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
