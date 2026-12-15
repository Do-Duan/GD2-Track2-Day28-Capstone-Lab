"""Khung chung cho 3 MCP server: FastMCP streamable HTTP tại /mcp, cổng JWT, phân quyền theo tool, metrics."""
from __future__ import annotations

import datetime as dt
import decimal
import json
import logging

from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from day28common import auth

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

TOOL_CALLS = Counter("day28_mcp_tool_calls_total", "Lời gọi tool MCP", ["server", "tool", "outcome"])
TOOL_DENIED = Counter("day28_mcp_tool_denied_total", "Lời gọi tool bị từ chối do vai trò", ["server", "tool", "role"])
TOOL_SECONDS = Histogram("day28_mcp_tool_seconds", "Thời gian chạy tool", ["server", "tool"],
                         buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10))
AUTH_REJECTED = Counter("day28_mcp_auth_rejected_total", "Request /mcp bị từ chối ở cổng JWT", ["server"])


class Forbidden(Exception):
    pass


def make_server(name: str, instructions: str) -> FastMCP:
    mcp = FastMCP(name, instructions=instructions, host="0.0.0.0", port=8000, stateless_http=True,
                  json_response=True, log_level="INFO",
                  # gọi qua mạng nội bộ Docker (Host: mcp-xxx:8000) và qua LiteLLM: tắt kiểm Host,
                  # an toàn vì cổng host chỉ bind 127.0.0.1 và mọi request đều phải có JWT hợp lệ
                  transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))

    @mcp.custom_route("/health", methods=["GET"])
    async def health(_: Request):
        return JSONResponse({"status": "ok", "server": name})

    @mcp.custom_route("/metrics", methods=["GET"])
    async def metrics(_: Request):
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return mcp


def require(ctx: Context, server: str, tool: str, allowed: set[str]) -> dict:
    """Lớp phân quyền thứ hai: tự verify JWT của request MCP (không đọc từ tham số tool) rồi kiểm vai trò."""
    request = ctx.request_context.request
    try:
        claims = auth.verify(auth.bearer(request.headers.get("authorization") if request else None))
    except auth.AuthError as e:
        TOOL_CALLS.labels(server, tool, "unauthenticated").inc()
        raise Forbidden(f"401 Unauthorized: {e}") from e
    if claims["role"] not in allowed:
        TOOL_DENIED.labels(server, tool, claims["role"]).inc()
        TOOL_CALLS.labels(server, tool, "denied").inc()
        raise Forbidden(f"403 Forbidden: vai trò '{claims['role']}' không được dùng công cụ {tool}")
    return claims


def plain(v):
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    return v


async def rows_to_dicts(cur) -> list[dict]:
    cols = [d.name for d in cur.description]
    return [{c: plain(v) for c, v in zip(cols, r)} for r in await cur.fetchall()]


class JWTGate:
    """Cổng ASGI: mọi request tới /mcp phải mang JWT hợp lệ (401 nếu không). /health, /metrics mở."""

    def __init__(self, app, server: str):
        self.app, self.server = app, server

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["path"].startswith("/mcp"):
            headers = {k.decode().lower(): v.decode() for k, v in scope.get("headers", [])}
            try:
                auth.verify(auth.bearer(headers.get("authorization")))
            except auth.AuthError as e:
                AUTH_REJECTED.labels(self.server).inc()
                body = json.dumps({"error": "unauthorized", "detail": str(e)}).encode()
                await send({"type": "http.response.start", "status": e.status,
                            "headers": [(b"content-type", b"application/json"),
                                        (b"www-authenticate", b"Bearer")]})
                await send({"type": "http.response.body", "body": body})
                return
        await self.app(scope, receive, send)
