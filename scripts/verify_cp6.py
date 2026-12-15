#!/usr/bin/env python3
"""Tự kiểm CP6 (guides/PHASES.md): Prometheus 10/10 target up, SLO rule nạp, không báo sai lúc nhàn rỗi,
Grafana >= 12 panel có dữ liệu, Langfuse có trace `agent-chat` với span tool và trace LiteLLM riêng;
tắt pipeline -> ScrapeDown + PipelineStalled firing; bật lại -> hết."""
from __future__ import annotations

import base64
import json
import sys
import time
import urllib.parse
import uuid

from common import compose, http, load_env, url

ENV = load_env()
LF = {"Authorization": "Basic " + base64.b64encode(
    f"{ENV['LANGFUSE_PUBLIC_KEY']}:{ENV['LANGFUSE_SECRET_KEY']}".encode()).decode()}
GF = {"Authorization": "Basic " + base64.b64encode(f"admin:{ENV['GRAFANA_ADMIN_PASSWORD']}".encode()).decode()}
JOBS = {"prometheus", "agent-api", "litellm", "mcp-data", "mcp-knowledge", "mcp-actions", "pipeline",
        "research-agent", "sandbox-runner", "qdrant"}
REQUIRED_METRICS = ["day28_agent_chats_total", "day28_agent_chat_seconds_bucket", "day28_agent_tool_denied_total",
                    "day28_pipeline_steps_total", "day28_pipeline_gold_version", "day28_pipeline_published_seconds",
                    "day28_pipeline_cdc_delay_seconds", "day28_sandbox_runs_total", "day28_a2a_tasks_total"]
results: list[bool] = []


def check(ok: bool, name: str, detail: str = "") -> bool:
    results.append(bool(ok))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)
    return ok


def note(msg: str) -> None:
    print(f"    {msg}", flush=True)


def prom(path: str) -> dict:
    st, b = http("GET", url("prometheus", path))
    return json.loads(b)["data"] if st == 200 else {}


def query(expr: str) -> list:
    return prom("/api/v1/query?query=" + urllib.parse.quote(expr)).get("result", [])


def firing() -> set[tuple[str, str]]:
    return {(a["labels"]["alertname"], a["labels"].get("job", "")) for a in prom("/api/v1/alerts").get("alerts", [])
            if a["state"] == "firing"}


def wait(pred, timeout: float, every: float = 5):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if pred():
            return time.time() - t0
        time.sleep(every)
    return None


def login(user: str) -> dict:
    st, b = http("POST", url("agent-api", "/auth/login"),
                 body={"username": user, "password": ENV[f"{user.upper()}_PASSWORD"]})
    return {"Authorization": "Bearer " + json.loads(b)["access_token"]}


def traffic() -> str:
    """Sinh lưu lượng thật để mọi panel có dữ liệu; trả thread_id dùng kiểm Langfuse."""
    A, V = login("analyst"), login("viewer")
    acc = compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc",
                  "SELECT id FROM crm.accounts WHERE status='active' ORDER BY random() LIMIT 1").stdout.strip()
    tid = "cp6-" + uuid.uuid4().hex[:8]
    msgs = [(A, f"Doanh thu xác nhận của {acc} là bao nhiêu, dữ liệu phiên bản nào?", tid),
            (A, "Dùng Python tính tổng bình phương các số từ 1 đến 50.", None),
            (A, "Nhờ research agent tóm tắt quy trình nâng hạn mức tín dụng.", None),
            (V, f"Cho tôi xem đơn hàng ERP của {acc}.", None)]
    for h, m, t in msgs:
        body = {"message": m, **({"thread_id": t} if t else {})}
        st, b = http("POST", url("agent-api", "/chat"), body=body, headers=h, timeout=240)
        note(f"chat ({'viewer' if h is V else 'analyst'}): HTTP {st} tool_calls={json.loads(b).get('tool_calls')}")
    http("POST", url("agent-api", "/tools/call"), body={"tool": "read_erp", "args": {}}, headers=V)
    return tid


def main() -> int:
    # ---------- Prometheus ----------
    targets = prom("/api/v1/targets").get("activeTargets", [])
    up = {t["labels"]["job"]: t["health"] for t in targets}
    check(set(up) == JOBS and all(v == "up" for v in up.values()), f"Prometheus {sum(v == 'up' for v in up.values())}"
          f"/{len(JOBS)} target up", ", ".join(f"{k}={v}" for k, v in sorted(up.items())))
    groups = prom("/api/v1/rules").get("groups", [])
    rules = {r["name"]: r for g in groups for r in g["rules"]}
    need = {"AgentAvailabilityLow", "AgentLatencyHigh", "PipelineStalled", "PipelineErrors", "ScrapeDown",
            "day28:agent_availability:ratio_1h", "day28:agent_latency_p95:5m", "day28:pipeline_heartbeat_age_seconds"}
    check(need <= set(rules) and all(r.get("health") == "ok" for r in rules.values()),
          "SLO rule nạp (recording + alert), health ok", f"{len(rules)} rule")
    age = query("day28:pipeline_heartbeat_age_seconds")
    fired = firing()
    check(not fired and age and float(age[0]["value"][1]) < 300,
          "nhàn rỗi: không alert nào firing, nhịp tim bronze còn tươi",
          f"firing={sorted(fired)}, tuổi nhịp tim={float(age[0]['value'][1]) if age else None:.0f}s")

    # ---------- lưu lượng + metrics bắt buộc ----------
    tid = traffic()
    time.sleep(25)  # chờ 2 lượt scrape
    missing = [m for m in REQUIRED_METRICS if not query(m)]
    check(not missing, "đủ metrics bắt buộc trong Prometheus", f"thiếu={missing}")

    # ---------- Grafana ----------
    st, b = http("GET", url("grafana", "/api/health"))
    st2, b2 = http("GET", url("grafana", "/api/dashboards/uid/vin-day28"), headers=GF)
    dash = json.loads(b2)["dashboard"] if st2 == 200 else {"panels": []}
    st3, b3 = http("GET", url("grafana", "/api/datasources/uid/prometheus/health"), headers=GF)
    check(st == 200 and st2 == 200 and st3 == 200 and json.loads(b3).get("status") == "OK",
          "Grafana chạy, datasource Prometheus OK, dashboard được provisioning", f"{len(dash['panels'])} panel")
    empty = []
    for p in dash["panels"]:
        if not any(query(t["expr"]) for t in p.get("targets", [])):
            empty.append(p["title"])
    check(len(dash["panels"]) >= 12 and not empty, f"Grafana >= 12 panel có dữ liệu ({len(dash['panels']) - len(empty)}"
          f"/{len(dash['panels'])})", f"trống={empty}")

    # ---------- Langfuse ----------
    session = f"analyst:{tid}"
    traces = []

    def got_traces():
        nonlocal traces
        st, b = http("GET", url("langfuse", f"/api/public/traces?limit=20&sessionId={urllib.parse.quote(session)}"),
                     headers=LF)
        traces = json.loads(b).get("data", []) if st == 200 else []
        names = {t["name"] for t in traces}
        return {"agent-chat", "litellm-acompletion"} <= names
    took = wait(got_traces, 120)
    agent_tr = next((t for t in traces if t["name"] == "agent-chat"), None)
    detail, obs, raw = {}, [], ""
    if agent_tr:
        st, raw = http("GET", url("langfuse", f"/api/public/traces/{agent_tr['id']}"), headers=LF)
        detail = json.loads(raw)
        obs = detail.get("observations", [])
    tools = sorted({o["name"] for o in obs if o["type"] == "TOOL"})
    check(agent_tr is not None and agent_tr.get("userId") == "analyst" and tools
          and any(o["type"] == "GENERATION" for o in obs),
          "Langfuse: trace agent-chat, session_id=<user>:<thread>, có span TOOL và GENERATION",
          f"sau {took or 0:.0f}s, session={session}, tool span={tools}")
    lit = [t for t in traces if t["name"] == "litellm-acompletion"]
    linked = [t for t in lit if (t.get("metadata") or {}).get("agent_trace_id") == (agent_tr or {}).get("id")]
    check(bool(lit) and bool(linked), "Langfuse: LiteLLM gửi trace riêng litellm-acompletion, nối với agent-chat "
          "(metadata agent_trace_id + traceparent)", f"{len(lit)} trace LiteLLM, {len(linked)} nối đúng trace agent")
    blob = raw + json.dumps(lit, ensure_ascii=False)
    # LANGFUSE_PUBLIC_KEY (pk-lf-...) là định danh công khai do chính SDK Langfuse gắn vào scope OTel, không phải bí mật
    leaked = [k for k, v in ENV.items() if len(v) >= 16 and v in blob and k != "LANGFUSE_PUBLIC_KEY"]
    check(not leaked, "trace không chứa mật khẩu/khóa", f"lộ={leaked}")

    # ---------- Alert khi tắt pipeline ----------
    note("tắt pipeline ...")
    compose("stop", "pipeline")
    t0 = time.time()
    try:
        took = wait(lambda: {("ScrapeDown", "pipeline"), ("PipelineStalled", "")} <= firing(), 300)
        check(took is not None, "tắt pipeline -> ScrapeDown{job=pipeline} + PipelineStalled firing",
              f"sau {time.time() - t0:.0f}s, firing={sorted(firing())}")
    finally:
        note("bật lại pipeline ...")
        compose("start", "pipeline")
    t1 = time.time()
    took = wait(lambda: not ({"ScrapeDown", "PipelineStalled"} & {a for a, _ in firing()}), 420)
    check(took is not None, "bật lại -> ScrapeDown và PipelineStalled hết",
          f"sau {time.time() - t1:.0f}s, firing={sorted(firing())}")

    fails = results.count(False)
    print(f"# tổng: {len(results)} mục, {fails} FAIL")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
