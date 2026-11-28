#!/usr/bin/env python3
"""故障注入：启动即失败（仅用于自测）。"""

import sys

sys.stderr.write("v_broken: simulated startup failure: sensor driver not found\n")
sys.stderr.flush()
sys.exit(3)
