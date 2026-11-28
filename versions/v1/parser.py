#!/usr/bin/env python3
"""v1 解析器：基线版本。

协议（stdin/stdout 逐行 JSON）：
  启动后先输出 {"type":"ready", ...}
  之后每读一行请求 {"type":"parse","conn_id":...,"line_no":...,"raw":...}
  输出一行结果 {"type":"result", ...,"version":"v1"}

该文件会被网关以 `python -I` 作为独立子进程拉起，仅依赖标准库。
"""

import json
import os
import sys

VERSION = "v1"


def parse(raw: str) -> dict:
    parts = raw.split()
    if len(parts) != 3:
        return {
            "ok": False,
            "error": "expected 3 fields: <sensor> <timestamp> <temp_c>",
        }
    sensor, ts, temp_s = parts
    try:
        temp = float(temp_s)
    except ValueError:
        return {"ok": False, "error": f"invalid temperature: {temp_s!r}"}
    return {
        "ok": True,
        "sensor": sensor,
        "ts": ts,
        "temp_c": round(temp, 1),
    }


def main() -> None:
    out = sys.stdout
    out.write(
        json.dumps({"type": "ready", "version": VERSION, "pid": os.getpid()}) + "\n"
    )
    out.flush()

    for raw_line in sys.stdin:
        raw_line = raw_line.strip()
        if not raw_line:
            continue
        try:
            req = json.loads(raw_line)
        except json.JSONDecodeError:
            continue
        if req.get("type") != "parse":
            continue

        result = {
            "type": "result",
            "conn_id": req.get("conn_id"),
            "line_no": req.get("line_no"),
            "version": VERSION,
        }
        try:
            result.update(parse(str(req.get("raw", ""))))
        except Exception as exc:  # noqa: BLE001 - 进程边界必须兜底
            result.update({"ok": False, "error": f"internal error: {exc}"})
        out.write(json.dumps(result, separators=(",", ":")) + "\n")
        out.flush()


if __name__ == "__main__":
    main()
