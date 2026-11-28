"""冷库探头网关核心。

职责：
  * 接受探头 TCP 长连接，按行切分（半行留在网关缓冲区，换版不受影响）。
  * 把整行交给"当前解析进程"（独立 Python 子进程，stdin/stdout 行 JSON）。
  * 每条整行只回执一次，回执按行号顺序写回原 TCP 连接。
  * 换版：先拉起并校验新进程，再原子交接所有未回执整行，最后确保旧进程退出。
    新进程启动失败时完全不碰旧进程与连接。

本模块只依赖标准库，便于在 FastAPI 之外单独测试。
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import os
import re
import signal
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

LOG = logging.getLogger("gateway")

VERSION_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
MAX_LINE_BYTES = 1024 * 1024
READ_CHUNK = 65536


class UnknownVersion(Exception):
    pass


class ParserStartupError(Exception):
    pass


@dataclass(frozen=True)
class VersionMeta:
    name: str
    title: str
    description: str
    purpose: str
    entry: str
    path: Path


def discover_versions(root: Path) -> dict[str, VersionMeta]:
    """扫描 versions/<name>/version.json，只接受安全的名字与入口文件名。"""
    versions: dict[str, VersionMeta] = {}
    if not root.is_dir():
        return versions
    for child in sorted(root.iterdir()):
        if not child.is_dir() or not VERSION_NAME_RE.match(child.name):
            continue
        manifest = child / "version.json"
        if not manifest.is_file():
            continue
        try:
            data = json.loads(manifest.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            LOG.warning("skip version %s: bad version.json (%s)", child.name, exc)
            continue
        entry = str(data.get("entry", "parser.py"))
        if "/" in entry or "\\" in entry or entry in ("", ".", ".."):
            LOG.warning("skip version %s: unsafe entry %r", child.name, entry)
            continue
        if not (child / entry).is_file():
            LOG.warning("skip version %s: entry %r missing", child.name, entry)
            continue
        versions[child.name] = VersionMeta(
            name=child.name,
            title=str(data.get("title", child.name)),
            description=str(data.get("description", "")),
            purpose=str(data.get("purpose", "production")),
            entry=entry,
            path=child,
        )
    return versions


@dataclass
class LineTask:
    """一条已完整到达、等待回执的读数行。"""

    seq: int
    conn_id: str
    line_no: int
    raw: str
    gen: int = -1


@dataclass
class Connection:
    id: str
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    peer: str
    buffer: bytearray = field(default_factory=bytearray)
    next_line_no: int = 1
    ack_queue: asyncio.Queue = field(default_factory=asyncio.Queue)
    writer_task: Optional[asyncio.Task] = None
    closed: bool = False
    acked: int = 0
    # 尚未回执的整行数；用于对端半关闭时先排空再拆连接。
    pending: int = 0
    pending_zero: asyncio.Event = field(default_factory=asyncio.Event)


class ParserGeneration:
    """一个解析子进程 + 它的调度/读取任务。"""

    def __init__(self, gen_id: int, meta: VersionMeta, proc: asyncio.subprocess.Process):
        self.id = gen_id
        self.meta = meta
        self.proc = proc
        self.queue: asyncio.Queue = asyncio.Queue()
        self.dispatcher: Optional[asyncio.Task] = None
        self.reader: Optional[asyncio.Task] = None
        self.stderr_task: Optional[asyncio.Task] = None
        self.retired = False
        self.alive = True

    @property
    def name(self) -> str:
        return self.meta.name


class Gateway:
    def __init__(
        self,
        versions_dir: Path,
        initial_version: str,
        tcp_host: str = "0.0.0.0",
        tcp_port: int = 9009,
        ready_timeout: float = 5.0,
        term_grace: float = 1.0,
        kill_wait: float = 2.0,
        drain_timeout: float = 10.0,
    ) -> None:
        self.versions_dir = versions_dir
        self.versions = discover_versions(versions_dir)
        self.initial_version = initial_version
        self.tcp_host = tcp_host
        self.tcp_port = tcp_port
        self.ready_timeout = ready_timeout
        self.term_grace = term_grace
        self.kill_wait = kill_wait
        self.drain_timeout = drain_timeout

        self.current: Optional[ParserGeneration] = None
        self.connections: dict[str, Connection] = {}
        # 未回执的整行：(conn_id, line_no) -> LineTask。换版时按 seq 全量重投。
        self.unacked: dict[tuple[str, int], LineTask] = {}
        self._seq = itertools.count(1)
        self._gen_ids = itertools.count(1)
        self._conn_ids = itertools.count(1)
        self._swap_lock = asyncio.Lock()
        self._server: Optional[asyncio.AbstractServer] = None

        self.total_lines = 0
        self.total_acks = 0
        self.acks_by_version: Counter[str] = Counter()
        self.swap_count = 0

    # ------------------------------------------------------------------ 启动/停止

    async def start(self) -> None:
        if self.initial_version not in self.versions:
            raise UnknownVersion(
                f"initial version {self.initial_version!r} not found in {self.versions_dir}"
            )
        self.current = await self._spawn(self.initial_version)
        self._server = await asyncio.start_server(
            self._handle_client, self.tcp_host, self.tcp_port
        )
        LOG.info(
            "gateway listening on %s:%s, parser=%s pid=%s",
            self.tcp_host,
            self.tcp_port,
            self.current.name,
            self.current.proc.pid,
        )

    async def shutdown(self) -> None:
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
            self._server = None
        for conn in list(self.connections.values()):
            await self._drop_connection(conn)
        if self.current is not None:
            gen, self.current = self.current, None
            gen.retired = True
            if gen.dispatcher:
                gen.dispatcher.cancel()
            if gen.reader:
                gen.reader.cancel()
            with contextlib.suppress(Exception):
                gen.proc.stdin.close()
            await self._terminate(gen)

    # ------------------------------------------------------------------ 解析进程

    async def _spawn(self, version: str) -> ParserGeneration:
        meta = self.versions.get(version)
        if meta is None:
            raise UnknownVersion(f"unknown version {version!r}")

        gen_id = next(self._gen_ids)
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            "-u",
            str(meta.path / meta.entry),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(meta.path),
            env=env,
            limit=MAX_LINE_BYTES,
            start_new_session=True,
        )

        try:
            ready_line = await asyncio.wait_for(
                proc.stdout.readline(), timeout=self.ready_timeout
            )
        except asyncio.TimeoutError:
            detail = await self._drain_stderr(proc)
            await self._kill_process(proc)
            raise ParserStartupError(
                f"version {version!r} did not report ready within "
                f"{self.ready_timeout:.1f}s{detail}"
            ) from None
        except ValueError:
            # ready 行超过 limit：视为无效启动。
            detail = await self._drain_stderr(proc)
            await self._kill_process(proc)
            raise ParserStartupError(
                f"version {version!r} printed an overlong ready line{detail}"
            ) from None
        except Exception:
            await self._kill_process(proc)
            raise

        if not ready_line:
            detail = await self._drain_stderr(proc)
            await self._kill_process(proc)
            raise ParserStartupError(
                f"version {version!r} exited before ready{detail}"
            )

        try:
            msg = json.loads(ready_line)
        except json.JSONDecodeError:
            await self._kill_process(proc)
            raise ParserStartupError(
                f"version {version!r} printed invalid ready line: "
                f"{ready_line[:200]!r}"
            ) from None
        if msg.get("type") != "ready" or msg.get("version") != version:
            await self._kill_process(proc)
            raise ParserStartupError(
                f"version {version!r} ready handshake mismatch: {msg!r}"
            )

        gen = ParserGeneration(gen_id, meta, proc)
        gen.dispatcher = asyncio.create_task(
            self._dispatch_loop(gen), name=f"dispatch-{version}-{gen_id}"
        )
        gen.reader = asyncio.create_task(
            self._result_loop(gen), name=f"results-{version}-{gen_id}"
        )
        gen.stderr_task = asyncio.create_task(
            self._stderr_loop(gen), name=f"stderr-{version}-{gen_id}"
        )
        LOG.info("parser %s started pid=%s gen=%s", version, proc.pid, gen_id)
        return gen

    async def _stderr_loop(self, gen: ParserGeneration) -> None:
        assert gen.proc.stderr is not None
        try:
            while True:
                line = await gen.proc.stderr.readline()
                if not line:
                    break
                LOG.warning(
                    "[parser %s pid=%s] %s",
                    gen.name,
                    gen.proc.pid,
                    line.decode("utf-8", "replace").rstrip(),
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            LOG.debug("stderr loop for %s ended: %s", gen.name, exc)

    async def _dispatch_loop(self, gen: ParserGeneration) -> None:
        assert gen.proc.stdin is not None
        try:
            while True:
                task = await gen.queue.get()
                if gen.retired or task.gen != gen.id:
                    continue
                payload = (
                    json.dumps(
                        {
                            "type": "parse",
                            "conn_id": task.conn_id,
                            "line_no": task.line_no,
                            "raw": task.raw,
                        },
                        separators=(",", ":"),
                    )
                    + "\n"
                ).encode("utf-8")
                try:
                    gen.proc.stdin.write(payload)
                    await gen.proc.stdin.drain()
                except (BrokenPipeError, ConnectionResetError):
                    gen.alive = False
                    # 行仍留在 unacked 中，下一次换版会重投。
                    LOG.error("parser %s stdin closed; pending lines kept", gen.name)
                    return
        except asyncio.CancelledError:
            raise

    async def _result_loop(self, gen: ParserGeneration) -> None:
        assert gen.proc.stdout is not None
        try:
            while True:
                line = await gen.proc.stdout.readline()
                if not line:
                    break
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    LOG.warning("parser %s emitted non-JSON: %r", gen.name, line[:200])
                    continue
                if msg.get("type") == "result":
                    self._handle_result(gen, msg)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            LOG.warning("result loop for %s failed: %s", gen.name, exc)
        finally:
            if not gen.retired and gen is self.current:
                gen.alive = False
                LOG.error("parser %s (pid=%s) exited unexpectedly", gen.name, gen.proc.pid)

    def _handle_result(self, gen: ParserGeneration, msg: dict[str, Any]) -> None:
        # 旧代的结果在交接后一律丢弃；未回执行由新代处理，保证"一行一回执"。
        if gen is not self.current or gen.retired:
            return
        event_id = self._event_id(msg.get("conn_id"), msg.get("line_no"))
        if event_id is None:
            return
        task = self.unacked.get(event_id)
        if task is None or task.gen != gen.id:
            return
        self.unacked.pop(event_id, None)

        conn = self.connections.get(task.conn_id)
        if conn is None or conn.closed:
            return

        ok = bool(msg.get("ok"))
        ack: dict[str, Any] = {
            "ack": True,
            "conn_id": task.conn_id,
            "line_no": task.line_no,
            "ok": ok,
            "temp_c": msg.get("temp_c"),
            "version": gen.name,
        }
        if ok:
            for key in ("sensor", "ts", "unit", "humidity_pct"):
                if key in msg:
                    ack[key] = msg[key]
        else:
            ack["error"] = msg.get("error", "parse error")
        conn.ack_queue.put_nowait(ack)
        conn.acked += 1
        self.total_acks += 1
        self.acks_by_version[gen.name] += 1
        conn.pending -= 1
        if conn.pending <= 0:
            conn.pending_zero.set()

    async def _terminate(self, gen: ParserGeneration) -> Optional[int]:
        """确保旧进程退出：先 EOF，再 SIGTERM，最后 SIGKILL 兜底。

        子进程以 start_new_session=True 启动，因此按进程组发信号，
        避免解析器派生的孙进程残留。
        """
        proc = gen.proc
        rc = proc.returncode
        if rc is None:
            with contextlib.suppress(Exception):
                proc.stdin.close()
            try:
                rc = await asyncio.wait_for(proc.wait(), self.term_grace)
            except asyncio.TimeoutError:
                LOG.warning("parser %s did not exit on EOF; sending SIGTERM", gen.name)
                self._signal_group(proc, signal.SIGTERM)
                try:
                    rc = await asyncio.wait_for(proc.wait(), self.term_grace)
                except asyncio.TimeoutError:
                    LOG.warning("parser %s ignored SIGTERM; sending SIGKILL", gen.name)
                    self._signal_group(proc, signal.SIGKILL)
                    try:
                        rc = await asyncio.wait_for(proc.wait(), self.kill_wait)
                    except asyncio.TimeoutError:
                        LOG.error("parser %s could not be reaped", gen.name)
                        rc = None
        # 进程已退出，清理可能仍在同组内的残留子孙进程。
        self._signal_group(proc, signal.SIGKILL)

        tasks = [
            t
            for t in (gen.dispatcher, gen.reader, gen.stderr_task)
            if t is not None
        ]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        LOG.info("parser %s pid=%s exited rc=%s", gen.name, proc.pid, rc)
        return rc

    @staticmethod
    def _signal_group(proc: asyncio.subprocess.Process, sig: int) -> None:
        # start_new_session=True 时，子进程 pid 即其进程组 id。
        try:
            os.killpg(proc.pid, sig)
        except (ProcessLookupError, PermissionError):
            with contextlib.suppress(ProcessLookupError):
                proc.send_signal(sig)

    async def _kill_process(self, proc: asyncio.subprocess.Process) -> None:
        with contextlib.suppress(Exception):
            proc.stdin.close()
        if proc.returncode is None:
            self._signal_group(proc, signal.SIGKILL)
            with contextlib.suppress(Exception):
                await asyncio.wait_for(proc.wait(), self.kill_wait)
        self._signal_group(proc, signal.SIGKILL)

    async def _drain_stderr(self, proc: asyncio.subprocess.Process) -> str:
        if proc.stderr is None:
            return ""
        try:
            data = await asyncio.wait_for(proc.stderr.read(4096), 0.5)
        except Exception:  # noqa: BLE001
            return ""
        text = data.decode("utf-8", "replace").strip()
        return f": {text[-600:]}" if text else ""

    # ------------------------------------------------------------------ 换版

    async def swap(self, version: str) -> dict[str, Any]:
        # 每次换版重新扫描版本目录，运行期新增的版本目录立即可用。
        self.versions = discover_versions(self.versions_dir)
        if version not in self.versions:
            raise UnknownVersion(f"unknown version {version!r}")

        async with self._swap_lock:
            old = self.current
            if old is None:
                raise ParserStartupError("gateway has no running parser")
            started = time.monotonic()

            # 1) 先拉起新进程；失败则抛错，旧进程/连接/未回执行原样保留。
            candidate = await self._spawn(version)

            # 2) 原子交接（本段无 await，事件循环不会插入新行）：
            #    未回执整行按 seq 排序后重投新代；新到整行会排在它们之后。
            self.current = candidate
            pending = sorted(self.unacked.values(), key=lambda t: t.seq)
            for task in pending:
                task.gen = candidate.id
                candidate.queue.put_nowait(task)

            # 3) 旧代立刻停止派发/收结果，并保证退出。
            old.retired = True
            old.alive = False
            if old.dispatcher:
                old.dispatcher.cancel()
            if old.reader:
                old.reader.cancel()
            with contextlib.suppress(Exception):
                old.proc.stdin.close()

            self.swap_count += 1
            old_rc = await self._terminate(old)
            duration_ms = round((time.monotonic() - started) * 1000, 1)
            LOG.info(
                "swapped %s -> %s: handed_over=%d old_pid=%s old_rc=%s new_pid=%s",
                old.name,
                candidate.name,
                len(pending),
                old.proc.pid,
                old_rc,
                candidate.proc.pid,
            )
            return {
                "ok": True,
                "previous_version": old.name,
                "version": candidate.name,
                "generation": candidate.id,
                "parser_pid": candidate.proc.pid,
                "old_pid": old.proc.pid,
                "old_exit_code": old_rc,
                "old_exited": old_rc is not None,
                "handed_over_lines": len(pending),
                "duration_ms": duration_ms,
            }

    # ------------------------------------------------------------------ TCP 连接

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        conn_id = f"c{next(self._conn_ids)}"
        peer = "?"
        with contextlib.suppress(Exception):
            peer = "%s:%s" % writer.get_extra_info("peername")[:2]
        conn = Connection(id=conn_id, reader=reader, writer=writer, peer=peer)
        self.connections[conn_id] = conn
        conn.writer_task = asyncio.create_task(
            self._ack_writer_loop(conn), name=f"ack-{conn_id}"
        )
        LOG.info("connection %s from %s", conn_id, peer)

        try:
            while True:
                data = await reader.read(READ_CHUNK)
                if not data:
                    break
                conn.buffer.extend(data)
                if b"\n" not in conn.buffer and len(conn.buffer) > MAX_LINE_BYTES:
                    LOG.warning(
                        "connection %s exceeded %d bytes without newline; closing",
                        conn_id,
                        MAX_LINE_BYTES,
                    )
                    break
                while True:
                    idx = conn.buffer.find(b"\n")
                    if idx < 0:
                        break
                    raw_bytes = bytes(conn.buffer[:idx])
                    del conn.buffer[: idx + 1]
                    if len(raw_bytes) > MAX_LINE_BYTES:
                        LOG.warning("connection %s overlong line; closing", conn_id)
                        return
                    raw = raw_bytes.decode("utf-8", "replace").rstrip("\r")
                    self._on_line(conn, raw)
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            # 对端已半关闭（EOF）但仍有未回执行：先把回执发完再拆连接。
            await self._finish_connection(conn)

    def _on_line(self, conn: Connection, raw: str) -> None:
        line_no = conn.next_line_no
        conn.next_line_no += 1
        task = LineTask(
            seq=next(self._seq), conn_id=conn.id, line_no=line_no, raw=raw
        )
        self.unacked[(conn.id, line_no)] = task
        self.total_lines += 1
        conn.pending += 1
        conn.pending_zero.clear()
        gen = self.current
        if gen is not None and gen.alive:
            task.gen = gen.id
            gen.queue.put_nowait(task)
        else:
            LOG.warning("line %s/%s buffered with no live parser", conn.id, line_no)

    async def _ack_writer_loop(self, conn: Connection) -> None:
        try:
            while True:
                ack = await conn.ack_queue.get()
                if ack is None:
                    return
                conn.writer.write(
                    (json.dumps(ack, separators=(",", ":")) + "\n").encode("utf-8")
                )
                await conn.writer.drain()
        except asyncio.CancelledError:
            raise
        except (ConnectionError, BrokenPipeError):
            pass

    async def _finish_connection(self, conn: Connection) -> None:
        """对端 EOF 后的收尾：等待未回执行处理完、回执写净，再拆连接。"""
        try:
            if conn.pending > 0 and not conn.closed:
                LOG.info(
                    "connection %s EOF with %d unacked line(s); draining acks",
                    conn.id,
                    conn.pending,
                )
                try:
                    await asyncio.wait_for(conn.pending_zero.wait(), timeout=self.drain_timeout)
                except asyncio.TimeoutError:
                    LOG.warning(
                        "connection %s: %d line(s) still unacked after %.1fs drain",
                        conn.id,
                        conn.pending,
                        self.drain_timeout,
                    )
            if conn.writer_task is not None and not conn.closed:
                conn.ack_queue.put_nowait(None)  # 让写回执任务把已入队回执写净后退出
                try:
                    await asyncio.wait_for(conn.writer_task, timeout=self.drain_timeout)
                except (asyncio.TimeoutError, asyncio.CancelledError):
                    pass
        finally:
            await self._drop_connection(conn)

    async def _drop_connection(self, conn: Connection) -> None:
        if conn.closed:
            return
        conn.closed = True
        self.connections.pop(conn.id, None)
        for key in [k for k in self.unacked if k[0] == conn.id]:
            self.unacked.pop(key, None)
        if conn.writer_task is not None:
            conn.writer_task.cancel()
            with contextlib.suppress(BaseException):
                await conn.writer_task
        with contextlib.suppress(Exception):
            conn.writer.close()
        LOG.info(
            "connection %s closed (lines=%d acked=%d)",
            conn.id,
            conn.next_line_no - 1,
            conn.acked,
        )

    # ------------------------------------------------------------------ 状态

    def status(self) -> dict[str, Any]:
        gen = self.current
        parser_alive = bool(
            gen is not None
            and gen.alive
            and not gen.retired
            and gen.proc.returncode is None
        )
        return {
            "current_version": gen.name if gen else None,
            "generation": gen.id if gen else None,
            "parser_pid": gen.proc.pid if gen else None,
            "parser_alive": parser_alive,
            "tcp_listen": f"{self.tcp_host}:{self.tcp_port}",
            "connections": [
                {
                    "conn_id": c.id,
                    "peer": c.peer,
                    "lines_received": c.next_line_no - 1,
                    "acks_sent": c.acked,
                    "buffered_half_line_bytes": len(c.buffer),
                }
                for c in self.connections.values()
            ],
            "unacked_lines": len(self.unacked),
            "total_lines": self.total_lines,
            "total_acks": self.total_acks,
            "acks_by_version": dict(self.acks_by_version),
            "swap_count": self.swap_count,
        }

    def list_versions(self) -> list[dict[str, Any]]:
        current = self.current.name if self.current else None
        return [
            {
                "version": m.name,
                "title": m.title,
                "description": m.description,
                "purpose": m.purpose,
                "entry": m.entry,
                "current": m.name == current,
            }
            for m in self.versions.values()
        ]

    @staticmethod
    def _event_id(conn_id: Any, line_no: Any) -> Optional[tuple[str, int]]:
        if not isinstance(conn_id, str) or not isinstance(line_no, int):
            return None
        return (conn_id, line_no)
