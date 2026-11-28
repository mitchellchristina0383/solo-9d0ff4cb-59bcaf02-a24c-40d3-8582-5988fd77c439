"""单元测试：解析器子进程协议与版本发现。

用法：python3 -m unittest discover -s tests -p "test_unit*.py" -v
"""

from __future__ import annotations

import json
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.gateway import discover_versions  # noqa: E402

VERSIONS = ROOT / "versions"


def run_parser(version: str, lines: list[str]) -> list[dict]:
    proc = subprocess.run(
        [sys.executable, "-I", "-u", str(VERSIONS / version / "parser.py")],
        input="".join(line + "\n" for line in lines),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert proc.returncode == 0, proc.stderr
    out = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    assert out[0]["type"] == "ready", out
    return out[1:]


class VersionDiscoveryTests(unittest.TestCase):
    def test_discovers_shipped_versions(self) -> None:
        versions = discover_versions(VERSIONS)
        for name in ("v1", "v2", "v_stuck", "v_broken"):
            self.assertIn(name, versions)
        self.assertEqual(versions["v2"].purpose, "production")

    def test_missing_dir_is_empty(self) -> None:
        self.assertEqual(discover_versions(ROOT / "does-not-exist"), {})

    def test_rejects_unsafe_entry(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "evil"
            bad.mkdir()
            (bad / "version.json").write_text(json.dumps({"entry": "../x.py"}))
            self.assertEqual(discover_versions(Path(tmp)), {})


class ParserProtocolTests(unittest.TestCase):
    def test_v1_basic(self) -> None:
        msgs = run_parser(
            "v1",
            [json.dumps({"type": "parse", "conn_id": "c1", "line_no": 1, "raw": "S1 2026-11-28T00:00:00 5.55"})],
        )
        self.assertEqual(msgs[0]["version"], "v1")
        self.assertTrue(msgs[0]["ok"])
        self.assertEqual(msgs[0]["temp_c"], 5.5)  # 一位小数
        self.assertEqual(msgs[0]["line_no"], 1)

    def test_v1_rejects_bad_field_count(self) -> None:
        msgs = run_parser(
            "v1",
            [json.dumps({"type": "parse", "conn_id": "c1", "line_no": 1, "raw": "S1 2026-11-28T00:00:00"})],
        )
        self.assertFalse(msgs[0]["ok"])
        self.assertIn("3 fields", msgs[0]["error"])

    def test_v2_precision_and_humidity(self) -> None:
        msgs = run_parser(
            "v2",
            [
                json.dumps({"type": "parse", "conn_id": "c1", "line_no": 1, "raw": "S1 t 5.126"}),
                json.dumps({"type": "parse", "conn_id": "c1", "line_no": 2, "raw": "S1 t 5.126 45.56"}),
            ],
        )
        self.assertEqual(msgs[0]["temp_c"], 5.13)
        self.assertEqual(msgs[0]["unit"], "C")
        self.assertNotIn("humidity_pct", msgs[0])
        self.assertEqual(msgs[1]["humidity_pct"], 45.6)

    def test_v2_rejects_out_of_range(self) -> None:
        msgs = run_parser(
            "v2",
            [json.dumps({"type": "parse", "conn_id": "c1", "line_no": 1, "raw": "S1 t 120.0"})],
        )
        self.assertFalse(msgs[0]["ok"])
        self.assertIn("out of range", msgs[0]["error"])

    def test_parser_echoes_line_identity(self) -> None:
        msgs = run_parser(
            "v1",
            [
                json.dumps({"type": "parse", "conn_id": "conn-abc", "line_no": 42, "raw": "S9 t 1.0"}),
                json.dumps({"type": "parse", "conn_id": "conn-abc", "line_no": 43, "raw": ""}),
            ],
        )
        self.assertEqual((msgs[0]["conn_id"], msgs[0]["line_no"]), ("conn-abc", 42))
        self.assertFalse(msgs[1]["ok"])  # 空行不是一个合法读数


if __name__ == "__main__":
    unittest.main()
