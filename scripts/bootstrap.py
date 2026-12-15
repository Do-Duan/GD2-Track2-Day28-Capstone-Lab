#!/usr/bin/env python3
"""Khởi tạo idempotent sau khi container healthy: bucket S3, virtual key LiteLLM có ngân sách.

Chạy lại bao nhiêu lần cũng được: chỉ tạo cái còn thiếu. Không in khóa.
"""
from __future__ import annotations

import base64
import json
import sys
import time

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


def _airflow(env: dict, method: str, path: str, body=None):
    auth = base64.b64encode(f"admin:{env['AIRFLOW_ADMIN_PASSWORD']}".encode()).decode()
    st, b = http(method, url("airflow", "/api/v1" + path), body=body, headers={"Authorization": f"Basic {auth}"})
    return st, (json.loads(b) if b.startswith("{") else {})


def _run_dag(env: dict, dag: str, timeout: int = 600) -> bool:
    """Kích một lượt DAG (đúng các bước Airflow chạy theo lịch) và chờ success."""
    st, run = _airflow(env, "POST", f"/dags/{dag}/dagRuns", {"conf": {}, "note": "make up: khởi động lần đầu"})
    if st not in (200, 201):
        print(f"{dag}: không kích được lượt chạy (HTTP {st})")
        return False
    rid = run["dag_run_id"]
    t0 = time.time()
    while time.time() - t0 < timeout:
        st, r = _airflow(env, "GET", f"/dags/{dag}/dagRuns/{rid}")
        if r.get("state") in ("success", "failed"):
            print(f"{dag}: lượt {rid} -> {r['state']} sau {time.time() - t0:.0f}s", flush=True)
            return r["state"] == "success"
        time.sleep(5)
    print(f"{dag}: quá {timeout}s chưa xong")
    return False


def warm_pipelines(env: dict) -> bool:
    """Máy trống: chưa có Gold công bố / Qdrant chưa có tài liệu -> chạy ngay mỗi DAG một lượt thay vì chờ lịch
    (DAG tài liệu chạy 10 phút/lần). Hệ đã có dữ liệu -> bỏ qua (idempotent)."""
    ok = True
    st, _ = http("GET", url("pipeline", "/publication"), headers={"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"})
    if st == 200:
        print("Gold: đã công bố")
    else:
        ok = _run_dag(env, "day28_cdc_pipeline") and ok
    st, b = http("GET", url("qdrant", "/collections/docs"), headers={"api-key": env["QDRANT_API_KEY"]})
    points = json.loads(b).get("result", {}).get("points_count", 0) if st == 200 else 0
    if points:
        print(f"Qdrant docs: đã có {points} điểm")
    else:
        ok = _run_dag(env, "day28_docs_pipeline") and ok
    return ok


def main() -> int:
    env = load_env()
    ok = buckets(env)
    ok = litellm_keys(env) and ok
    ok = warm_pipelines(env) and ok
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
