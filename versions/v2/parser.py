#!/usr/bin/env python3
"""v2 解析器：升级版本。

相对 v1 的可观察差异：
  - 温度保留两位小数（v1 一位）
  - 结果额外带 "unit": "C"
  - 可选第 4 字段为湿度 humidity_pct
  - 温度区间校验 [-90, 90]

协议与 v1 完全一致（stdin/stdout 逐行 JSON），因此网关可热切换。
"""

import json
import os
import sys

VERSION = "v2"
TEMP_MIN = -90.0
TEMP_MAX = 90.0


def parse(raw: str) -> dict:
    parts = raw.split()
    if len(parts) not in (3, 4):
        return {
            "ok": False,
            "error": "expected 3 or 4 fields: <sensor> <timestamp> <temp_c> [humidity_pct]",
        }
    sensor, ts, temp_s = parts[0], parts[1], parts[2]
    try:
        temp = float(temp_s)
    except ValueError:
        return {"ok": False, "error": f"invalid temperature: {temp_s!r}"}
    if not (TEMP_MIN <= temp <= TEMP_MAX):
        return {
            "ok": False,
            "error": f"temperature out of range [{TEMP_MIN}, {TEMP_MAX}]: {temp}",
        }

    result = {
        "ok": True,
        "sensor": sensor,
        "ts": ts,
        "temp_c": round(temp, 2),
        "unit": "C",
    }

    if len(parts) == 4:
        try:
            hum = float(parts[3])
        except ValueError:
            return {"ok": False, "error": f"invalid humidity: {parts[3]!r}"}
        if not (0.0 <= hum <= 100.0):
            return {"ok": False, "error": f"humidity out of range [0, 100]: {hum}"}
        result["humidity_pct"] = round(hum, 1)

    return result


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
        except Exception as exc:  # noqa: BLE001
            result.update({"ok": False, "error": f"internal error: {exc}"})
        out.write(json.dumps(result, separators=(",", ":")) + "\n")
        out.flush()


if __name__ == "__main__":
    main()
