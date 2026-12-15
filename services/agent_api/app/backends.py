"""Gọi ra ngoài: MCP qua LiteLLM /mcp (JWT người dùng chuyển tiếp), sandbox-runner, research-agent (A2A)."""
from __future__ import annotations

import json
import time
import uuid

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

from day28common import auth

from . import config

_tools_cache: dict = {"at": 0.0, "tools": {}}


class ToolDenied(Exception):
    pass


class ToolFailed(Exception):
    pass


def _headers(jwt_token: str) -> dict:
    h = {"Authorization": f"Bearer {config.LITELLM_KEY}"}
    for s in config.MCP_SERVERS:
        h[f"x-mcp-{s}-authorization"] = f"Bearer {jwt_token}"
    return h


async def list_mcp_tools() -> dict[str, dict]:
    """{tên ngắn: {full, description, schema}} từ LiteLLM /mcp, cache ~5 phút (danh sách giống nhau cho mọi vai
    trò vì key agent-api thấy cả 3 server; lọc vai trò làm ở backend và MCP server)."""
    if _tools_cache["tools"] and time.time() - _tools_cache["at"] < config.TOOL_CACHE_TTL:
        return _tools_cache["tools"]
    token = auth.issue("agent-api", "admin", ttl_seconds=60)
    async with streamablehttp_client(config.MCP_GATEWAY_URL, headers=_headers(token), timeout=30) as (r, w, _):
        async with ClientSession(r, w) as s:
            await s.initialize()
            res = await s.list_tools()
    tools = {}
    for t in res.tools:
        short = t.name.split("-", 1)[1] if "-" in t.name else t.name
        tools[short] = {"full": t.name, "description": t.description or "", "schema": t.inputSchema}
    _tools_cache.update(at=time.time(), tools=tools)
    return tools


async def call_mcp(short: str, args: dict, jwt_token: str) -> dict | str:
    tools = await list_mcp_tools()
    if short not in tools:
        raise KeyError(short)
    async with streamablehttp_client(config.MCP_GATEWAY_URL, headers=_headers(jwt_token), timeout=60) as (r, w, _):
        async with ClientSession(r, w) as s:
            await s.initialize()
            res = await s.call_tool(tools[short]["full"], args)
    text = " ".join(getattr(c, "text", "") for c in res.content)
    if res.isError:
        if "403" in text or "not allowed" in text.lower() or "401" in text:
            raise ToolDenied(text)
        raise ToolFailed(text)
    if res.structuredContent is not None:
        return res.structuredContent
    try:
        return json.loads(text)
    except ValueError:
        return text


async def run_python(code: str) -> dict:
    async with httpx.AsyncClient(timeout=60) as c:
        r = await c.post(f"{config.SANDBOX_URL}/run", json={"code": code},
                         headers={"Authorization": f"Bearer {config.SANDBOX_TOKEN}"})
    if r.status_code != 200:
        raise ToolFailed(f"sandbox HTTP {r.status_code}: {r.text[:300]}")
    return r.json()


async def sandbox_probe() -> dict:
    async with httpx.AsyncClient(timeout=60) as c:
        r = await c.get(f"{config.SANDBOX_URL}/probe", headers={"Authorization": f"Bearer {config.SANDBOX_TOKEN}"})
    r.raise_for_status()
    return r.json()


async def ask_research_agent(question: str) -> dict:
    body = {"jsonrpc": "2.0", "id": uuid.uuid4().hex, "method": "message/send",
            "params": {"message": {"role": "user", "kind": "message", "messageId": uuid.uuid4().hex,
                                   "parts": [{"kind": "text", "text": question}]}}}
    async with httpx.AsyncClient(timeout=180) as c:
        r = await c.post(f"{config.A2A_URL}/", json=body, headers={"Authorization": f"Bearer {config.A2A_TOKEN}"})
    if r.status_code != 200:
        raise ToolFailed(f"research-agent HTTP {r.status_code}")
    data = r.json()
    if "error" in data:
        raise ToolFailed(f"research-agent lỗi: {data['error'].get('message')}")
    task = data["result"]
    state = task.get("status", {}).get("state")
    answer, sources = "", []
    for a in task.get("artifacts", []):
        for p in a.get("parts", []):
            if a.get("name") == "answer" and p.get("kind") == "text":
                answer += p["text"]
            if a.get("name") == "sources" and p.get("kind") == "data":
                sources = p["data"].get("sources", [])
    if state != "completed":
        msg = " ".join(p.get("text", "") for p in (task.get("status", {}).get("message") or {}).get("parts", []))
        raise ToolFailed(f"research-agent trạng thái {state}: {msg}")
    return {"task_id": task.get("id"), "state": state, "answer": answer, "sources": sources}
