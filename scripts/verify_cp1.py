#!/usr/bin/env python3
"""Tự kiểm CP1 (guides/PHASES.md). In PASS/FAIL từng mục, thoát 1 nếu có FAIL. Không in khóa."""
from __future__ import annotations

import datetime as dt
import json
import sys
import time

from common import compose, http, load_env, s3_request, url

results: list[tuple[bool, str, str]] = []


def check(ok: bool, name: str, detail: str = "") -> bool:
    results.append((ok, name, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)
    return ok


def psql(sql: str, db: str = "capstone") -> str:
    r = compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-tAc", sql)
    return r.stdout.strip()


def main() -> int:
    env = load_env()
    print(f"# verify CP1 - {dt.datetime.now().astimezone().isoformat(timespec='seconds')}")

    # ---- Postgres ----
    r = compose("exec", "-T", "postgres", "pg_isready", "-U", "postgres", "-d", "capstone")
    check(r.returncode == 0, "postgres pg_isready", r.stdout.strip())
    check(psql("show wal_level") == "logical", "postgres wal_level=logical")
    v = psql("select extversion from pg_extension where extname='vector'")
    check(bool(v), "postgres \\dx có vector", f"vector {v}")
    dbs = set(psql("select datname from pg_database").split())
    need = {"capstone", "airflow", "litellm", "langfuse", "agent"}
    check(need <= dbs, "postgres 5 database", ", ".join(sorted(need & dbs)))
    roles = set(psql("select rolname from pg_roles").split())
    need_r = {"cdc", "ingest", "agent_app", "airflow", "litellm", "langfuse", "agent_state"}
    check(need_r <= roles, "postgres vai trò tối thiểu quyền", ", ".join(sorted(need_r & roles)))
    pub = psql("select count(*) from pg_publication_tables where pubname='day28_publication'")
    check(pub == "3", "publication day28_publication gồm 3 bảng", pub)
    priv = psql("select has_table_privilege('agent_app','erp.credit_requests','INSERT')::text || ','"
                " || has_table_privilege('agent_app','erp.credit_requests','UPDATE')::text || ','"
                " || has_table_privilege('agent_app','crm.accounts','UPDATE')::text")
    check(priv == "true,false,false", "agent_app chỉ INSERT credit_requests", priv)

    # ---- S3 ----
    access, secret = env.get("MINIO_ROOT_USER", "lakeadmin"), env["MINIO_ROOT_PASSWORD"]
    for b in ("lake", "artifacts", "langfuse"):
        st, _ = s3_request("HEAD", b, access, secret)
        check(st == 200, f"S3 bucket {b}", f"HTTP {st}")
    st, _ = s3_request("HEAD", "lake", access, "sai-mat-khau-123456")
    check(st in (401, 403), "S3 từ chối khóa sai", f"HTTP {st}")

    # ---- Qdrant ----
    st, _ = http("GET", url("qdrant", "/collections"))
    check(st == 401, "Qdrant từ chối khi thiếu api-key", f"HTTP {st}")
    st, _ = http("GET", url("qdrant", "/collections"), headers={"api-key": env["QDRANT_API_KEY"]})
    check(st == 200, "Qdrant nhận api-key đúng", f"HTTP {st}")

    # ---- vllm-embedding: không publish cổng, không ra Internet ----
    r = compose("exec", "-T", "vllm-embedding", "python3", "-c",
                "import urllib.request;urllib.request.urlopen('https://huggingface.co',timeout=5)")
    check(r.returncode != 0, "vllm-embedding không có đường ra Internet", "kết nối ra ngoài thất bại như mong đợi")

    # ---- LiteLLM ----
    st, body = http("GET", url("litellm", "/health/liveliness"))
    check(st == 200, "LiteLLM /health/liveliness", f"HTTP {st} {body[:40]}")
    st, _ = http("GET", url("litellm", "/v1/models"), headers={"Authorization": "Bearer sk-sai-khoa-0000000000"})
    check(st == 401, "LiteLLM key sai -> 401", f"HTTP {st}")

    agent = {"Authorization": f"Bearer {env['LITELLM_KEY_AGENT_API']}"}
    pipe = {"Authorization": f"Bearer {env['LITELLM_KEY_PIPELINE']}"}
    master = {"Authorization": f"Bearer {env['LITELLM_MASTER_KEY']}"}

    t0 = time.time()
    st, body = http("POST", url("litellm", "/v1/chat/completions"), headers=agent, timeout=120, body={
        "model": "llm", "max_tokens": 400,
        "messages": [{"role": "user", "content": "Trả lời đúng một câu tiếng Việt: thủ đô của Việt Nam là gì?"}]})
    ans = ""
    if st == 200:
        j = json.loads(body)
        ans = (j["choices"][0]["message"].get("content") or "").strip()
        usage = j.get("usage", {})
    check(st == 200 and bool(ans), "chat qua alias llm (virtual key agent-api)",
          f"HTTP {st} {time.time() - t0:.1f}s; trả lời: {ans[:80]!r}" + (f"; tokens {usage.get('total_tokens')}" if ans else ""))

    st, body = http("POST", url("litellm", "/v1/chat/completions"), headers=pipe, timeout=30, body={
        "model": "llm", "messages": [{"role": "user", "content": "hi"}]})
    check(st in (401, 403), "virtual key pipeline không được gọi llm", f"HTTP {st}")

    st, body = http("POST", url("litellm", "/v1/embeddings"), headers=pipe, timeout=60, body={
        "model": "embed", "input": ["Ai được phê duyệt hạn mức tín dụng?", "Chính sách đổi trả đơn hàng"]})
    dims = []
    if st == 200:
        dims = [len(d["embedding"]) for d in json.loads(body)["data"]]
    check(st == 200 and dims == [384, 384], "embeddings model embed = 384 chiều", f"HTTP {st} dims={dims}")

    # spend ghi theo lô (~1 phút): chờ tối đa 120 s
    spend_ok, info = False, ""
    for _ in range(24):
        st, body = http("GET", url("litellm", "/spend/logs?api_key=" + env["LITELLM_KEY_PIPELINE"]), headers=master)
        st2, body2 = http("GET", url("litellm", "/key/info?key=" + env["LITELLM_KEY_AGENT_API"]), headers=master)
        n_logs = len(json.loads(body)) if st == 200 and body.startswith("[") else 0
        agent_spend = json.loads(body2).get("info", {}).get("spend", 0) if st2 == 200 else 0
        info = f"spend log embed: {n_logs} dòng; spend agent-api: {agent_spend:.6f} USD"
        if n_logs > 0 and agent_spend > 0:
            spend_ok = True
            break
        time.sleep(5)
    check(spend_ok, "LiteLLM ghi spend (embed + llm)", info)

    st, body = http("GET", url("litellm", "/metrics/"))
    n = sum(1 for line in body.splitlines() if line.startswith("litellm_"))
    check(st == 200 and n > 0, "LiteLLM /metrics/ có chuỗi litellm_*", f"HTTP {st}, {n} dòng litellm_*")

    # ---- cổng chỉ bind 127.0.0.1 ----
    r = compose("ps", "--format", "{{.Service}} {{.Ports}}")
    bad = [l for l in r.stdout.splitlines() if "0.0.0.0" in l or ":::" in l]
    check(not bad, "cổng host chỉ bind 127.0.0.1", "; ".join(bad) or r.stdout.strip().replace("\n", " | "))

    fails = sum(1 for ok, *_ in results if not ok)
    print(f"# tổng: {len(results)} mục, {fails} FAIL")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
