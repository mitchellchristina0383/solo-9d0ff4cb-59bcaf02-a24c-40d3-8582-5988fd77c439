#!/usr/bin/env python3
"""故障注入：处理第一行后崩溃（仅用于自测）。"""

import json
import os
import sys

VERSION = "v_crash"


def main() -> None:
    out = sys.stdout
    out.write(
        json.dumps({"type": "ready", "version": VERSION, "pid": os.getpid()}) + "\n"
    )
    out.flush()
    for raw_line in sys.stdin:
        if not raw_line.strip():
            continue
        req = json.loads(raw_line)
        out.write(
            json.dumps(
                {
                    "type": "result",
                    "conn_id": req.get("conn_id"),
                    "line_no": req.get("line_no"),
                    "version": VERSION,
                    "ok": True,
                    "temp_c": 0.0,
                }
            )
            + "\n"
        )
        out.flush()
        sys.stderr.write("v_crash: simulated crash after first line\n")
        sys.stderr.flush()
        os._exit(7)


if __name__ == "__main__":
    main()
