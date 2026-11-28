# 冷库探头温度网关 — 解析进程热换版

探头用 **TCP 长连接、逐行上报**温度。网关把整行交给独立解析子进程，并在
**不重连、不丢数据**的前提下热切换解析版本。换版入口在 FastAPI 的 `/docs`。

## 快速开始

```bash
docker compose up --build -d
# 换版 UI / API 文档：
open http://localhost:8000/docs
# 探头连接端口：localhost:9009
```

`/docs` 中：

* `GET  /api/versions` — 列出可用版本（当前版本标记 `current`）
* `GET  /api/state`    — 连接、未回执行、各版本回执计数、解析进程 pid
* `POST /api/swap`     — body `{"version": "v2"}`，执行热换版

## 协议

探头 → 网关，每行一条读数：

```
<sensor> <timestamp> <temp_c> [humidity_pct]
```

例：`S001 2026-11-28T10:00:01 5.25`

网关 → 探头，同一连接、按发送顺序，每行**有且仅有一条**回执：

```json
{"ack":true,"conn_id":"c1","line_no":1,"ok":true,"temp_c":5.2,"sensor":"S001","ts":"2026-11-28T10:00:01","version":"v1"}
```

* `line_no` 从 1 开始按连接递增，不重不漏。
* `version` 是**实际处理该行的解析进程版本**（半行跨换版时以补齐时刻为准）。
* 解析失败时 `ok:false` 并带 `error`，同样只回一条。

## 换版语义

`POST /api/swap` 的执行顺序：

1. **先**用目标版本拉起新解析进程并完成 `ready` 握手。失败则返回 `502`，
   旧进程、连接、未回执行**原样保留**（`old_parser_kept: true`）。
2. **原子交接**（无 await 间隙）：把当前所有未回执整行按到达顺序重投新进程，
   新到整行排在其后。
3. 旧进程标记退役，其结果不再被采纳；随后 EOF → SIGTERM → SIGKILL 依次兜底
   **确保退出**，接口返回时 `old_exited` 为 `true` 并带 `old_exit_code`。

因为 TCP 连接始终由网关持有、只更换背后的解析进程，探头**无需重连**。
半行字节留在网关缓冲区，换版不影响；补齐后才按一条整行处理。

## 版本目录

```
versions/<name>/
  version.json   # {"name","title","description","entry","purpose"}
  parser.py      # stdin/stdout 逐行 JSON 解析进程
```

解析进程协议（由网关以 `python -I` 独立拉起）：

* 启动后立即输出一行 `{"type":"ready","version":"<name>"}`；
* 之后每行请求 `{"type":"parse","conn_id":...,"line_no":...,"raw":...}`；
* 每行请求输出一条 `{"type":"result","conn_id":...,"line_no":...,"version":...,"ok":...,...}`。

新增版本只需新建目录，运行期换版时会重新扫描。

## 版本

| 版本 | 说明 |
| --- | --- |
| `v1` | 基线：三字段，温度一位小数 |
| `v2` | 增强：温度两位小数、`unit`、可选湿度、量程校验 |
| `v_stuck` | 测试专用：读首行后卡死并忽略 SIGTERM |
| `v_broken` | 测试专用：启动即失败（退出码 3） |
| `v_crash` | 测试专用：处理首行后崩溃（退出码 7） |

## 探头样例

`tools/probe.py` 是可直接分段发送的探头样例，带回执自检
（行号连续、无重复、温度一致、版本标注）。

```bash
python3 tools/probe.py --host 127.0.0.1 --port 9009 --lines 3
python3 tools/probe.py --script half-line --pause 8   # 发半行，暂停期间去 /docs 换版
python3 tools/probe.py --script unacked  --pause 8   # 两行未读回执期间换版
python3 tools/probe.py --manual                       # 手动逐段发送
python3 tools/probe.py --continuous --interval 2      # 持续上报
```

## 测试

```bash
python3 -m unittest discover -s tests -p "test_unit*.py" -v
python3 tests/test_e2e.py        # 端到端：真实 socket + 真实换版
python3 tests/test_swap_churn.py # 压测：上报中反复换版
```

## 目录

```
app/gateway.py      网关核心（TCP、行切分、子进程、换版交接）
app/main.py         FastAPI 外壳（/docs 换版入口）
versions/           解析版本
tools/probe.py      探头样例
tests/              单元 / 端到端 / 压测
```
