"""Trace Langfuse cho agent-api: MỘT trace `agent-chat` mỗi lượt, session_id = <user>:<thread>, span con cho LLM và
từng công cụ (qua CallbackHandler của LangChain). Che khóa/mật khẩu/token trước khi gửi. Langfuse lỗi không làm
hỏng chat (exporter OTel chạy nền)."""
from __future__ import annotations

import logging
import os
import re
from contextlib import nullcontext

log = logging.getLogger("agent-api.tracing")

_SECRET_VALUES = sorted({v for k, v in os.environ.items()
                         if len(v) >= 12 and any(t in k for t in ("SECRET", "TOKEN", "PASSWORD", "_KEY"))},
                        key=len, reverse=True)
_BEARER = re.compile(r"(Bearer\s+)[A-Za-z0-9._~+/=-]{16,}")
_JWT = re.compile(r"eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}")
_client = None


def _mask_str(s: str) -> str:
    for v in _SECRET_VALUES:
        if v in s:
            s = s.replace(v, "***")
    return _JWT.sub("***jwt***", _BEARER.sub(r"\1***", s))


def mask(data=None, **_kw):
    if isinstance(data, str):
        return _mask_str(data)
    if isinstance(data, dict):
        return {k: mask(v) for k, v in data.items()}
    if isinstance(data, (list, tuple)):
        return [mask(v) for v in data]
    return data


def client():
    global _client
    if _client is None and os.environ.get("LANGFUSE_PUBLIC_KEY") and os.environ.get("LANGFUSE_HOST"):
        try:
            from langfuse import Langfuse
            _client = Langfuse(public_key=os.environ["LANGFUSE_PUBLIC_KEY"],
                               secret_key=os.environ["LANGFUSE_SECRET_KEY"],
                               base_url=os.environ["LANGFUSE_HOST"], environment="day28", mask=mask)
        except Exception:  # noqa: BLE001
            log.exception("không khởi tạo được Langfuse; chạy tiếp không trace")
            _client = False
    return _client or None


def chat_span(input_: dict):
    lf = client()
    if lf is None:
        return nullcontext(None)
    return lf.start_as_current_observation(name="agent-chat", as_type="agent", input=input_)


def trace_io(span, input_=None, output=None) -> None:
    """Gắn input/output cho cả TRACE (SDK 5 chỉ gắn cho observation; Langfuse server đọc thuộc tính
    langfuse.trace.input/output) để danh sách trace hiển thị câu hỏi và câu trả lời. Đã che bí mật."""
    if span is None:
        return
    import json
    try:
        otel = span._otel_span
        if input_ is not None:
            otel.set_attribute("langfuse.trace.input", json.dumps(mask(input_), ensure_ascii=False, default=str))
        if output is not None:
            otel.set_attribute("langfuse.trace.output", json.dumps(mask(output), ensure_ascii=False, default=str))
    except Exception:  # noqa: BLE001
        log.debug("không gắn được input/output cho trace", exc_info=True)


def attributes(user: str, session_id: str, tags: list[str]):
    lf = client()
    if lf is None:
        return nullcontext()
    from langfuse import propagate_attributes
    return propagate_attributes(user_id=user, session_id=session_id, trace_name="agent-chat", tags=tags)


def callbacks() -> list:
    if client() is None:
        return []
    from langfuse.langchain import CallbackHandler
    return [CallbackHandler()]


def traceparent(span) -> tuple[str | None, dict]:
    """(trace_id, header traceparent W3C) của span hiện tại, để LiteLLM gắn trace của nó với trace agent."""
    if span is None:
        return None, {}
    try:
        tid, sid = span.trace_id, span.id
        return tid, {"traceparent": f"00-{tid}-{sid}-01"}
    except Exception:  # noqa: BLE001
        return None, {}


def flush() -> None:
    lf = client()
    if lf is not None:
        try:
            lf.flush()
        except Exception:  # noqa: BLE001
            pass
