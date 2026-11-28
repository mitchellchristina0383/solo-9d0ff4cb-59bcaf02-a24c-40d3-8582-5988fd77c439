"""FastAPI 外壳：/docs 上暴露换版入口与状态查询。"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field

from app.gateway import (
    Gateway,
    ParserStartupError,
    UnknownVersion,
    discover_versions,
)

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
LOG = logging.getLogger("api")

VERSIONS_DIR = Path(os.environ.get("VERSIONS_DIR", "/app/versions"))
INITIAL_VERSION = os.environ.get("INITIAL_VERSION", "v1")
TCP_HOST = os.environ.get("TCP_HOST", "0.0.0.0")
TCP_PORT = int(os.environ.get("TCP_PORT", "9009"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    gateway = Gateway(
        versions_dir=VERSIONS_DIR,
        initial_version=INITIAL_VERSION,
        tcp_host=TCP_HOST,
        tcp_port=TCP_PORT,
    )
    await gateway.start()
    app.state.gateway = gateway
    try:
        yield
    finally:
        await gateway.shutdown()


app = FastAPI(
    title="冷库探头温度网关",
    version="1.0.0",
    description=(
        "探头通过 TCP 长连接逐行上报温度。在下方 `POST /api/swap` 选择版本即可热换解析进程：\n\n"
        "* 半行数据留在网关缓冲区，换版不丢、不重连；\n"
        "* 换版时尚未回执的整行自动交给新进程处理；\n"
        "* 每条整行在**原连接**上收到且仅收到一条回执（含行号、温度、版本）；\n"
        "* 新版本启动失败时旧进程与连接保持不变，接口返回失败原因。"
    ),
    lifespan=lifespan,
)


class SwapRequest(BaseModel):
    version: str = Field(
        ...,
        description="目标版本目录名（见 GET /api/versions）",
        examples=["v2"],
    )


class SwapResponse(BaseModel):
    ok: bool
    previous_version: str
    version: str
    generation: int
    parser_pid: int
    old_pid: int
    old_exit_code: int | None
    old_exited: bool
    handed_over_lines: int
    duration_ms: float


@app.get("/", include_in_schema=False)
async def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/api/versions", summary="列出可用解析版本")
async def list_versions() -> dict:
    return {"versions": app.state.gateway.list_versions()}


@app.get("/api/state", summary="当前网关与连接状态")
async def get_state() -> dict:
    return app.state.gateway.status()


@app.post("/api/swap", response_model=SwapResponse, summary="热切换解析进程版本")
async def swap(req: SwapRequest) -> SwapResponse:
    gateway: Gateway = app.state.gateway
    try:
        result = await gateway.swap(req.version)
    except UnknownVersion as exc:
        raise HTTPException(
            status_code=404,
            detail={
                "message": str(exc),
                "available": sorted(discover_versions(VERSIONS_DIR)),
                "old_parser_kept": True,
            },
        ) from None
    except ParserStartupError as exc:
        raise HTTPException(
            status_code=502,
            detail={
                "message": str(exc),
                "old_parser_kept": True,
                "current_version": gateway.status()["current_version"],
            },
        ) from None
    return SwapResponse(**result)
