"""Client MCP (streamable HTTP) + JWT tối thiểu bằng thư viện chuẩn, để tự kiểm từ host không cần cài gói."""
from __future__ import annotations

import base64
import hashlib
import hmac
import itertools
import json
import time

from common import http

PROTOCOL = "2025-06-18"
_ids = itertools.count(1)


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def jwt_issue(secret: str, sub: str, role: str, ttl: int = 600, alg: str = "HS256", iss: str = "vin-day28",
              now: int | None = None) -> str:
    now = int(now or time.time())
    header = b64url(json.dumps({"alg": alg, "typ": "JWT"}).encode())
    payload = b64url(json.dumps({"iss": iss, "sub": sub, "role": role, "iat": now, "exp": now + ttl}).encode())
    if alg == "none":
        return f"{header}.{payload}."
    sig = hmac.new(secret.encode(), f"{header}.{payload}".encode(), hashlib.sha256).digest()
    return f"{header}.{payload}.{b64url(sig)}"


def _parse(body: str):
    body = body.strip()
    if body.startswith("{"):
        return json.loads(body)
    for line in body.splitlines():  # text/event-stream
        if line.startswith("data:"):
            data = line[5:].strip()
            if data.startswith("{"):
                return json.loads(data)
    return None


class MCP:
    def __init__(self, url: str, headers: dict):
        self.url = url
        self.headers = {"Accept": "application/json, text/event-stream", "mcp-protocol-version": PROTOCOL,
                        **headers}
        self.session = None

    def rpc(self, method: str, params: dict | None = None, notify: bool = False):
        body = {"jsonrpc": "2.0", "method": method, "params": params or {}}
        if not notify:
            body["id"] = next(_ids)
        h = dict(self.headers)
        if self.session:
            h["mcp-session-id"] = self.session
        st, text = http("POST", self.url, body=body, headers=h, timeout=120)
        return st, _parse(text) if text else None, text

    def initialize(self) -> int:
        st, res, _ = self.rpc("initialize", {"protocolVersion": PROTOCOL, "capabilities": {},
                                             "clientInfo": {"name": "verify", "version": "1"}})
        if st == 200:
            self.rpc("notifications/initialized", notify=True)
        return st

    def tools(self) -> tuple[int, list[str]]:
        st, res, _ = self.rpc("tools/list")
        return st, [t["name"] for t in (res or {}).get("result", {}).get("tools", [])]

    def call(self, name: str, args: dict) -> tuple[int, bool, dict | str]:
        """Trả (HTTP status, is_error, nội dung: dict nếu JSON, chuỗi nếu lỗi)."""
        st, res, raw = self.rpc("tools/call", {"name": name, "arguments": args})
        if st != 200 or res is None:
            return st, True, raw[:300]
        if "error" in res:
            return st, True, res["error"].get("message", "")
        r = res["result"]
        if r.get("structuredContent") is not None and not r.get("isError"):
            return st, False, r["structuredContent"]
        text = " ".join(c.get("text", "") for c in r.get("content", []))
        if r.get("isError"):
            return st, True, text
        try:
            return st, False, json.loads(text)
        except ValueError:
            return st, False, text
