"""agent-api (28101): đăng nhập, chat có công cụ, duyệt người (HITL), nhớ hội thoại trong Postgres."""
from __future__ import annotations

import asyncio
import logging
import secrets
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse, Response
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.types import Command
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field

from day28common import auth

from . import backends, config, tracing
from .agent import TOOL_CALLS, TOOL_DENIED, build_agent, model

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
for noisy in ("httpx", "mcp", "httpcore"):
    logging.getLogger(noisy).setLevel(logging.WARNING)
log = logging.getLogger("agent-api")

CHATS = Counter("day28_agent_chats_total", "Lượt chat theo kết quả", ["outcome"])
CHAT_SECONDS = Histogram("day28_agent_chat_seconds", "Thời gian xử lý một lượt chat",
                         buckets=(1, 2, 5, 10, 20, 30, 60, 90, 120, 180))
STATE: dict = {}


@asynccontextmanager
async def lifespan(_app: FastAPI):
    pool = AsyncConnectionPool(config.AGENT_DB_DSN, min_size=1, max_size=8, open=False,
                               kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row})
    await pool.open(wait=True, timeout=60)
    saver = AsyncPostgresSaver(pool)
    await saver.setup()
    STATE["saver"] = saver
    tracing.client()
    yield
    tracing.flush()
    await pool.close()


app = FastAPI(title="agent-api", lifespan=lifespan)


# ------------------------------------------------------------------ auth
def current(authorization: str | None = Header(default=None)) -> tuple[dict, str]:
    try:
        token = auth.bearer(authorization)
        return auth.verify(token), token
    except auth.AuthError as e:
        raise HTTPException(e.status, str(e), headers={"WWW-Authenticate": "Bearer"}) from e


class LoginIn(BaseModel):
    username: str
    password: str


class ChatIn(BaseModel):
    message: str = Field(min_length=1, max_length=4000)
    thread_id: str | None = Field(default=None, max_length=100, pattern=r"^[A-Za-z0-9_.:-]+$")


class ResumeIn(BaseModel):
    thread_id: str = Field(max_length=100, pattern=r"^[A-Za-z0-9_.:-]+$")
    approve: bool


class ToolIn(BaseModel):
    tool: str
    args: dict = Field(default_factory=dict)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login")
async def login(body: LoginIn):
    user = config.USERS.get(body.username)
    ok = user is not None and secrets.compare_digest(body.password.encode(), user[1].encode())
    if not ok:
        raise HTTPException(401, "sai tên đăng nhập hoặc mật khẩu")
    return {"access_token": auth.issue(body.username, user[0], ttl_seconds=8 * 3600), "token_type": "bearer",
            "role": user[0]}


# ------------------------------------------------------------------ chat
def _text(msg) -> str:
    c = msg.content
    if isinstance(c, list):
        return "".join(p.get("text", "") if isinstance(p, dict) else str(p) for p in c)
    return c or ""


def _turn(messages: list) -> list:
    """Các message của lượt hiện tại (sau HumanMessage cuối)."""
    idx = max((i for i, m in enumerate(messages) if isinstance(m, HumanMessage)), default=-1)
    return messages[idx + 1:]


def _summary(messages: list) -> tuple[list[str], list[str]]:
    calls, denied, seen_ids = [], [], {}
    for m in _turn(messages):
        if isinstance(m, AIMessage):
            for tc in m.tool_calls or []:
                calls.append(tc["name"])
                seen_ids[tc["id"]] = tc["name"]
        elif isinstance(m, ToolMessage) and _text(m).startswith("TỪ CHỐI"):
            name = seen_ids.get(m.tool_call_id, m.name)
            if name not in denied:
                denied.append(name)
    return calls, denied


async def _respond(agent, cfg: dict, thread_id: str, claims: dict, thread_key: str) -> dict:
    snap = await agent.aget_state(cfg)
    messages = snap.values.get("messages", [])
    calls, denied = _summary(messages)
    interrupts = list(snap.interrupts or [])
    if interrupts:
        return {"thread_id": thread_id, "status": "approval_required",
                "answer": interrupts[0].value.get("message", "Cần người có quyền duyệt."),
                "tool_calls": calls, "denied_tools": denied, "interrupt": interrupts[0].value}
    last = messages[-1] if messages else None
    answer = _text(last).strip() if isinstance(last, AIMessage) else ""
    if not answer:  # mô hình dùng hết token cho suy luận ẩn -> nhắc tổng hợp đúng 1 lần, không gọi công cụ
        nudge = SystemMessage("Hãy viết câu trả lời cuối cùng cho người dùng bằng tiếng Việt, dựa trên kết quả "
                              "công cụ ở trên. Không gọi thêm công cụ.")
        ai = await model(thread_key, claims["sub"], claims["role"]).ainvoke(
            [SystemMessage("Bạn là trợ lý dữ liệu nội bộ.")] + [m for m in messages if not isinstance(m, SystemMessage)]
            + [nudge])
        answer = _text(ai).strip()
        await agent.aupdate_state(cfg, {"messages": [AIMessage(content=answer)]})
    return {"thread_id": thread_id, "status": "done", "answer": answer, "tool_calls": calls, "denied_tools": denied}


async def _run(claims: dict, token: str, thread_id: str, payload, trace_input: dict) -> dict:
    thread_key = f"{claims['sub']}:{thread_id}"
    with tracing.chat_span(trace_input) as span, \
            tracing.attributes(claims["sub"], thread_key, ["agent-api", f"role:{claims['role']}"]):
        trace_id, headers = tracing.traceparent(span)
        tracing.trace_io(span, input_=trace_input)
        cfg = {"configurable": {"thread_id": thread_key}, "recursion_limit": 40, "callbacks": tracing.callbacks(),
               "metadata": {"session_id": thread_key, "user": claims["sub"]}}
        agent = await build_agent(claims, token, thread_key, STATE["saver"], trace_id, headers)
        await agent.ainvoke(payload, cfg)
        out = await _respond(agent, cfg, thread_id, claims, thread_key)
        if span is not None:
            span.update(output={k: out.get(k) for k in ("status", "answer", "tool_calls", "denied_tools")},
                        metadata={"thread_id": thread_id, "role": claims["role"]})
            tracing.trace_io(span, output={k: out.get(k) for k in ("status", "answer", "tool_calls", "denied_tools")})
        return out


async def _timed(coro):
    t0 = time.time()
    try:
        out = await coro
        CHATS.labels(out["status"]).inc()
        return out
    except HTTPException:
        raise
    except Exception as e:  # noqa: BLE001
        CHATS.labels("error").inc()
        log.exception("chat lỗi")
        return JSONResponse({"status": "error", "detail": f"{type(e).__name__}: {str(e)[:300]}"}, status_code=502)
    finally:
        CHAT_SECONDS.observe(time.time() - t0)


@app.post("/chat")
async def chat(body: ChatIn, who=Depends(current)):
    claims, token = who
    if claims["role"] == "research":
        raise HTTPException(403, "vai trò research không dùng agent-api")
    thread_id = body.thread_id or uuid.uuid4().hex[:16]
    return await _timed(_run(claims, token, thread_id, {"messages": [HumanMessage(body.message)]},
                             {"message": body.message, "thread_id": thread_id}))


@app.post("/chat/resume")
async def resume(body: ResumeIn, who=Depends(current)):
    claims, token = who
    if claims["role"] not in config.ELEVATED:
        TOOL_DENIED.labels("approve_credit_request", claims["role"]).inc()
        raise HTTPException(403, f"vai trò '{claims['role']}' không được duyệt hành động")
    thread_key = f"{claims['sub']}:{body.thread_id}"
    snap = await STATE["saver"].aget_tuple({"configurable": {"thread_id": thread_key}})
    if snap is None:
        raise HTTPException(404, "không có thread này")
    agent = await build_agent(claims, token, thread_key, STATE["saver"])
    cur = await agent.aget_state({"configurable": {"thread_id": thread_key}})
    if not cur.interrupts:
        raise HTTPException(409, "thread không có hành động nào đang chờ duyệt")
    return await _timed(_run(claims, token, body.thread_id,
                             Command(resume={"approved": body.approve, "by": claims["sub"]}),
                             {"resume": {"approved": body.approve, "by": claims["sub"]}, "thread_id": body.thread_id}))


@app.get("/threads/{thread_id}")
async def thread(thread_id: str, who=Depends(current)):
    claims, _ = who
    tup = await STATE["saver"].aget_tuple({"configurable": {"thread_id": f"{claims['sub']}:{thread_id}"}})
    if tup is None:
        raise HTTPException(404, "không có thread này (hoặc không phải của bạn)")
    messages = tup.checkpoint.get("channel_values", {}).get("messages", [])
    last = []
    for m in messages[-6:]:
        item = {"type": m.type, "content": _text(m)[:500]}
        if isinstance(m, AIMessage) and m.tool_calls:
            item["tool_calls"] = [tc["name"] for tc in m.tool_calls]
        last.append(item)
    return {"thread_id": thread_id, "messages": len(messages), "checkpoint_id": tup.checkpoint.get("id"),
            "pending_approval": bool(tup.pending_writes and any(w[1] == "__interrupt__" for w in tup.pending_writes)),
            "last": last}


# ------------------------------------------------------------------ gọi công cụ trực tiếp (đối chiếu sự thật)
@app.post("/tools/call")
async def tools_call(body: ToolIn, who=Depends(current)):
    claims, token = who
    name = body.tool.split("-", 1)[-1]
    if name not in config.TOOL_ROLES:
        raise HTTPException(404, f"không có công cụ {name}")
    if claims["role"] not in config.TOOL_ROLES[name]:
        TOOL_DENIED.labels(name, claims["role"]).inc()
        raise HTTPException(403, f"vai trò '{claims['role']}' không được dùng công cụ {name}")
    try:
        if name == "run_python":
            result = await backends.run_python(str(body.args.get("code", "")))
        elif name == "ask_research_agent":
            result = await backends.ask_research_agent(str(body.args.get("question", "")))
        else:
            result = await backends.call_mcp(name, body.args, token)
    except backends.ToolDenied as e:
        raise HTTPException(403, str(e)[:300]) from e
    except backends.ToolFailed as e:
        raise HTTPException(400, str(e)[:500]) from e
    TOOL_CALLS.labels(name, "direct").inc()
    return {"tool": name, "result": result}


@app.get("/sandbox/probe")
async def sandbox_probe(who=Depends(current)):
    try:
        p = await asyncio.wait_for(backends.sandbox_probe(), 60)
    except Exception as e:  # noqa: BLE001
        raise HTTPException(502, f"sandbox không phản hồi: {type(e).__name__}") from e
    return {"kernel": p.get("kernel"), "runtime": p.get("runtime"), "uid": p.get("uid"), "network": p.get("network")}
