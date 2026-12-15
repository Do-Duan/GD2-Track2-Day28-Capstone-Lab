"""Decorator bọc tool: verify JWT + kiểm vai trò trước khi chạy, đếm metric. Giữ nguyên chữ ký hàm
để FastMCP sinh JSON schema từ tham số và docstring. Claims của người gọi đặt vào contextvar CLAIMS."""
from __future__ import annotations

import contextvars
import functools
import time

from .base import TOOL_CALLS, TOOL_SECONDS, require

CLAIMS: contextvars.ContextVar[dict] = contextvars.ContextVar("claims")


def guarded(server: str, allowed: set[str]):
    def deco(fn):
        @functools.wraps(fn)
        async def wrapper(*args, **kwargs):
            claims = require(kwargs["ctx"], server, fn.__name__, allowed)
            token = CLAIMS.set(claims)
            t0 = time.time()
            try:
                out = await fn(*args, **kwargs)
                TOOL_CALLS.labels(server, fn.__name__, "ok").inc()
                return out
            except Exception:
                TOOL_CALLS.labels(server, fn.__name__, "error").inc()
                raise
            finally:
                CLAIMS.reset(token)
                TOOL_SECONDS.labels(server, fn.__name__).observe(time.time() - t0)
        return wrapper
    return deco
