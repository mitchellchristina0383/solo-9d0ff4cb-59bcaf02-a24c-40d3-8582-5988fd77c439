#!/usr/bin/env python3
"""故障注入：卡死的解析器（仅用于自测）。

行为：报 ready 后，一旦读到第一行就永久阻塞，不产生任何结果；并忽略 SIGTERM，
模拟"旧版卡住"的现场。网关必须仍能把未回执行交接给新版本，并用 SIGKILL 收尸。
"""

import json
import os
import signal
import sys
import time

VERSION = "v_stuck"
STUCK_SECONDS = float(os.environ.get("STUCK_SECONDS", "3600"))


def main() -> None:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    out = sys.stdout
    out.write(
        json.dumps({"type": "ready", "version": VERSION, "pid": os.getpid()}) + "\n"
    )
    out.flush()

    got_line = False
    for raw_line in sys.stdin:
        if not raw_line.strip():
            continue
        got_line = True
        break

    if got_line:
        sys.stderr.write("v_stuck: simulating hang\n")
        sys.stderr.flush()
        time.sleep(STUCK_SECONDS)


if __name__ == "__main__":
    main()
