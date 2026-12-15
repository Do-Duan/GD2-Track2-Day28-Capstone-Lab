#!/usr/bin/env python3
"""Khởi tạo idempotent sau khi container healthy: bucket S3, virtual key LiteLLM có ngân sách.

Chạy lại bao nhiêu lần cũng được: chỉ tạo cái còn thiếu. Không in khóa.
"""
from __future__ import annotations

import json
import sys

from common import http, load_env, s3_request, url

BUCKETS = ["lake", "artifacts", "langfuse"]

# alias -> (biến .env chứa khóa, model được phép, ngân sách USD, MCP server được dùng qua LiteLLM /mcp)
VIRTUAL_KEYS = {
    "agent-api": ("LITELLM_KEY_AGENT_API", ["llm", "embed"], 1.0, ["mcp_data", "mcp_knowledge", "mcp_actions"]),
    "research-agent": ("LITELLM_KEY_RESEARCH_AGENT", ["llm", "embed"], 0.5, []),
    "pipeline": ("LITELLM_KEY_PIPELINE", ["embed"], 0.1, []),
    "mcp-knowledge": ("LITELLM_KEY_MCP_KNOWLEDGE", ["embed"], 0.1, []),
}


def buckets(env: dict) -> bool:
    ok = True
    access, secret = env.get("MINIO_ROOT_USER", "lakeadmin"), env["MINIO_ROOT_PASSWORD"]
    for b in BUCKETS:
        st, _ = s3_request("HEAD", b, access, secret)
        if st == 200:
            print(f"bucket {b}: đã có")
            continue
        st, body = s3_request("PUT", b, access, secret)
        if st == 200:
            print(f"bucket {b}: đã tạo")
        else:
            ok = False
            print(f"bucket {b}: LỖI {st} {body[:200]}")
    return ok


def litellm_keys(env: dict) -> bool:
    ok = True
    auth = {"Authorization": f"Bearer {env['LITELLM_MASTER_KEY']}"}
    for alias, (var, models, budget, mcp) in VIRTUAL_KEYS.items():
        key = env.get(var)
        if not key:
            print(f"key {alias}: thiếu {var} trong .env (make init-env)")
            ok = False
            continue
        st, body = http("GET", url("litellm", f"/key/info?key={key}"), headers=auth)
        if st == 200:
            perm = (json.loads(body).get("info", {}).get("object_permission") or {})
            if sorted(perm.get("mcp_servers") or []) == sorted(mcp):
                print(f"key {alias}: đã có")
                continue
            st, body = http("POST", url("litellm", "/key/update"), headers=auth,
                            body={"key": key, "object_permission": {"mcp_servers": mcp}})
            print(f"key {alias}: cập nhật quyền MCP {mcp}" if st == 200 else f"key {alias}: LỖI cập nhật {st}")
            ok = ok and st == 200
            continue
        st, body = http("POST", url("litellm", "/key/generate"), headers=auth, body={
            "key": key, "key_alias": alias, "models": models, "max_budget": budget,
            "object_permission": {"mcp_servers": mcp},
            "metadata": {"service": alias, "project": "vin-day28"},
        })
        if st == 200:
            print(f"key {alias}: đã tạo (models={models}, max_budget={budget} USD)")
        else:
            ok = False
            msg = json.loads(body).get("error", {}).get("message", body) if body.startswith("{") else body
            print(f"key {alias}: LỖI {st} {str(msg)[:200]}")
    return ok


def main() -> int:
    env = load_env()
    ok = buckets(env)
    ok = litellm_keys(env) and ok
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
