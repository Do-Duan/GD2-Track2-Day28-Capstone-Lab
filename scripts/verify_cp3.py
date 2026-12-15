#!/usr/bin/env python3
"""Tự kiểm CP3 (guides/PHASES.md) trên hệ đang chạy, đi qua Airflow thật (không gọi tắt pipeline trừ bài replay).

1. Sửa nguồn -> trong ~1-2 phút gold_version tăng và GET /facts/<id> đổi.
2. credit_vnd vượt trần -> contract_check đỏ, silver_to_gold upstream_failed, Gold không đổi, có quarantine;
   sửa lại -> xanh, Gold công bố.
3. Xóa một khách -> biến mất khỏi Gold.
4. Chạy lại bronze 2 lần -> số dòng không đổi (Silver/Gold cũng không đổi).
5. Tìm kiếm ngữ nghĩa "Ai được phê duyệt hạn mức tín dụng?" -> đúng tài liệu tín dụng; lọc vai trò trong truy vấn.
Không dùng ID cố định: chọn khách theo truy vấn trên dữ liệu hiện tại.
"""
from __future__ import annotations

import base64
import datetime as dt
import json
import sys
import time
import urllib.parse

from common import compose, http, load_env, url

ENV = load_env()
PIPE = {"Authorization": f"Bearer {ENV['PIPELINE_TOKEN']}"}
AF = {"Authorization": "Basic " + base64.b64encode(f"admin:{ENV['AIRFLOW_ADMIN_PASSWORD']}".encode()).decode()}
results: list[bool] = []


def check(ok: bool, name: str, detail: str = "") -> bool:
    results.append(ok)
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)
    return ok


def note(msg: str) -> None:
    print(f"    {msg}", flush=True)


def psql(sql: str) -> str:
    return compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc", sql).stdout.strip()


def pget(path: str):
    st, body = http("GET", url("pipeline", path), headers=PIPE)
    return st, (json.loads(body) if body.startswith(("{", "[")) else {})


def publication() -> dict:
    st, b = pget("/publication")
    return b if st == 200 else {}


def af(method: str, path: str, body=None):
    st, b = http(method, url("airflow", "/api/v1" + path), headers=AF, body=body)
    return st, (json.loads(b) if b.startswith("{") else {})


def dag_runs(dag: str, since: dt.datetime) -> list[dict]:
    st, b = af("GET", f"/dags/{dag}/dagRuns?order_by=-start_date&limit=20")
    runs = b.get("dag_runs", []) if st == 200 else []
    return [r for r in runs if r.get("start_date") and dt.datetime.fromisoformat(r["start_date"]) >= since]


def tasks(dag: str, run_id: str) -> dict[str, str]:
    st, b = af("GET", f"/dags/{dag}/dagRuns/{urllib.parse.quote(run_id, safe='')}/taskInstances")
    return {t["task_id"]: t["state"] for t in b.get("task_instances", [])} if st == 200 else {}


def wait_for(pred, timeout: float, every: float = 5):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = pred()
        if v:
            return v, time.time() - t0
        time.sleep(every)
    return None, time.time() - t0


def wait_run(dag: str, since: dt.datetime, want: str, timeout: float = 240):
    """Chờ một lượt DAG bắt đầu sau `since` kết thúc với trạng thái `want` và có chạy tới bước contract."""
    def pred():
        for r in dag_runs(dag, since):
            if r["state"] == want:
                ti = tasks(dag, r["dag_run_id"])
                if ti.get("contract_check") not in (None, "skipped"):
                    return r, ti
        return None
    return wait_for(pred, timeout)


def facts(acc: str):
    return pget(f"/facts/{acc}")


def main() -> int:
    print(f"# verify CP3 - {dt.datetime.now().astimezone().isoformat(timespec='seconds')}")

    # ---- 0. Điều kiện nền ----
    for dag in ("day28_cdc_pipeline", "day28_docs_pipeline"):
        st, b = af("GET", f"/dags/{dag}")
        check(st == 200 and b.get("is_paused") is False, f"Airflow DAG {dag} đã nạp, không pause",
              f"HTTP {st} paused={b.get('is_paused')}")
    pub, _ = wait_for(lambda: publication().get("gold_version") is not None and publication(), 240)
    check(bool(pub), "đã có Gold công bố (manifest)", f"gold_version={pub.get('gold_version') if pub else None}")
    if not pub:
        return 1
    st, tbls = pget("/tables")
    note("bảng Delta: " + ", ".join(f"{k}=v{v['version']}/{v['rows']} dòng" for k, v in tbls.items() if v))
    st, c = pget("/contracts/latest")
    n_checks = sum((c.get(s) or {}).get("checks", 0) for s in ("cdc", "docs"))
    check(n_checks >= 15, "data contract >= 15 kiểm tra SQL trên Silver",
          f"cdc={(c.get('cdc') or {}).get('checks')} docs={(c.get('docs') or {}).get('checks')}")
    n_serving = int(psql("select count(*) from serving.account_features"))
    gv_serving = psql("select string_agg(distinct gold_version::text, ',') from serving.account_features")
    check(n_serving == pub["rows"] and gv_serving == str(pub["gold_version"]),
          "serving.account_features khớp phiên bản đã công bố", f"{n_serving} dòng, gold_version={gv_serving}")

    # ---- 1. Sửa nguồn -> gold_version tăng, /facts đổi ----
    acc, seg, credit = psql("select id||'|'||segment||'|'||credit_vnd from crm.accounts where status='active' "
                            "and credit_vnd + 20000000 <= case segment when 'sme' then 400000000 when 'mid' "
                            "then 2000000000 else 10000000000 end order by id limit 1").split("|")
    credit = int(credit)
    v0 = publication()["gold_version"]
    new = credit + 20_000_000
    psql(f"update crm.accounts set credit_vnd={new}, updated_at=now() where id='{acc}'")
    got, sec = wait_for(lambda: (p := publication()).get("gold_version", -1) > v0 and p, 180)
    f_new = facts(acc)[1]
    check(bool(got) and f_new.get("credit_vnd") == new,
          "1. sửa nguồn -> gold_version tăng, /facts đổi",
          f"{acc} credit {credit:,} -> {new:,}; gold_version {v0} -> {got.get('gold_version') if got else '?'} "
          f"sau {sec:.0f}s; /facts={f_new.get('credit_vnd')}")
    if got:
        note(f"cdc_delay_seconds={got.get('cdc_delay_seconds')}")

    # ---- 2. Vượt trần -> contract đỏ, Gold giữ nguyên, quarantine; sửa lại -> xanh ----
    bad_acc, bad_orig = psql("select id||'|'||credit_vnd from crm.accounts where segment='sme' "
                             "order by id desc limit 1").split("|")
    bad_orig = int(bad_orig)
    pub_before = publication()
    since = dt.datetime.now(dt.timezone.utc)
    psql(f"update crm.accounts set credit_vnd=500000000, updated_at=now() where id='{bad_acc}'")
    res, sec = wait_run("day28_cdc_pipeline", since, "failed", 240)
    ti = res[1] if res else {}
    check(ti.get("contract_check") == "failed" and ti.get("silver_to_gold") == "upstream_failed"
          and ti.get("publish") == "upstream_failed",
          "2a. vượt trần -> contract_check failed, silver_to_gold upstream_failed",
          f"{bad_acc} sme credit=500.000.000 (trần 400 triệu); task: {ti} sau {sec:.0f}s")
    pub_mid = publication()
    f_bad = facts(bad_acc)[1]
    check(pub_mid.get("gold_version") == pub_before.get("gold_version") and f_bad.get("credit_vnd") == bad_orig,
          "2b. Gold KHÔNG đổi khi contract vi phạm",
          f"gold_version={pub_mid.get('gold_version')}, /facts/{bad_acc}.credit_vnd={f_bad.get('credit_vnd')}")
    latest = pget("/contracts/latest")[1]
    failed_checks = [r["check"] for r in (latest.get("cdc") or {}).get("results", []) if not r["ok"]]
    quarantine = latest.get("quarantine", [])
    check((latest.get("cdc") or {}).get("ok") is False and "accounts_credit_within_segment_cap" in failed_checks
          and any("quarantine/contract/" in q for q in quarantine),
          "2c. báo cáo contract + quarantine ghi lại vi phạm",
          f"failed={failed_checks}; quarantine mới nhất: {quarantine[:1]}")
    since = dt.datetime.now(dt.timezone.utc)
    psql(f"update crm.accounts set credit_vnd={bad_orig}, updated_at=now() where id='{bad_acc}'")
    res, sec = wait_run("day28_cdc_pipeline", since, "success", 240)
    ti = res[1] if res else {}
    pub_after = publication()
    check(ti.get("contract_check") == "success" and ti.get("publish") == "success"
          and (pget("/contracts/latest")[1].get("cdc") or {}).get("ok") is True
          and pub_after.get("checked_at", "") > pub_mid.get("checked_at", ""),
          "2d. sửa lại -> DAG xanh, Gold công bố lại",
          f"task: {ti}; gold_version={pub_after.get('gold_version')} sau {sec:.0f}s")

    # ---- 3. Xóa khách -> biến mất khỏi Gold ----
    new_id = "C-" + str(int(psql("select max(substr(id,3)::int) from crm.accounts")) + 1)
    psql(f"insert into crm.accounts (id, display_name, region, segment, status, credit_vnd) values "
         f"('{new_id}', 'Công ty TNHH Kiểm thử Xóa', 'Cần Thơ', 'sme', 'active', 50000000)")
    _, sec1 = wait_for(lambda: facts(new_id)[0] == 200, 180)
    present = facts(new_id)[0] == 200
    psql(f"delete from crm.accounts where id='{new_id}'")
    _, sec2 = wait_for(lambda: facts(new_id)[0] == 404, 180)
    gone = facts(new_id)[0] == 404
    check(present and gone, "3. xóa khách -> biến mất khỏi Gold",
          f"{new_id}: thêm -> có trong Gold sau {sec1:.0f}s; xóa -> 404 sau {sec2:.0f}s")

    # ---- 4. Replay bronze 2 lần -> không trùng ----
    rows0 = pget("/tables")[1]["bronze/cdc"]["rows"]
    gv0 = publication().get("gold_version")
    outs = []
    for i in range(2):
        st, b = http("POST", url("pipeline", "/steps/bronze"), headers=PIPE,
                     body={"airflow_run_id": f"verify-replay-{i}"})
        outs.append(json.loads(b) if st == 200 else {"error": st})
    st, b = http("POST", url("pipeline", "/steps/silver"), headers=PIPE, body={"airflow_run_id": "verify-replay"})
    s_changed = json.loads(b).get("changed") if st == 200 else "error"
    rows1 = pget("/tables")[1]["bronze/cdc"]["rows"]
    check(rows0 == rows1 and all(o.get("changed") is False for o in outs) and s_changed is False
          and publication().get("gold_version") == gv0,
          "4. chạy lại bronze 2 lần -> số dòng không đổi, Silver/Gold không đổi",
          f"bronze rows {rows0} -> {rows1}; bronze changed={[o.get('changed') for o in outs]}; "
          f"silver changed={s_changed}")

    # ---- 5. Tìm kiếm ngữ nghĩa + lọc vai trò trong truy vấn Qdrant ----
    key = {"Authorization": f"Bearer {ENV['LITELLM_KEY_MCP_KNOWLEDGE']}"}
    qk = {"api-key": ENV["QDRANT_API_KEY"]}

    def search(text: str, level: int, k: int = 5):
        st, b = http("POST", url("litellm", "/v1/embeddings"), headers=key, body={"model": "embed", "input": [text]})
        vec = json.loads(b)["data"][0]["embedding"]
        st, b = http("POST", url("qdrant", "/collections/docs/points/query"), headers=qk, body={
            "query": vec, "limit": k, "with_payload": ["doc_id", "category", "min_role"],
            "filter": {"must": [{"key": "role_level", "range": {"lte": level}}]}})
        return [p["payload"] for p in json.loads(b)["result"]["points"]] if st == 200 else []

    st, b = http("GET", url("qdrant", "/collections/docs"), headers=qk)
    pts = json.loads(b)["result"]["points_count"] if st == 200 else 0
    check(pts > 0, "Qdrant collection docs có dữ liệu", f"{pts} điểm (đoạn tài liệu)")
    hits = search("Ai được phê duyệt hạn mức tín dụng?", 1)
    top = [h["doc_id"] for h in hits]
    check(bool(hits) and hits[0]["category"] == "credit" and "DOC-CREDIT-04" in top[:3],
          "5a. 'Ai được phê duyệt hạn mức tín dụng?' -> tài liệu tín dụng", f"top: {top}")
    analyst_doc = "DOC-CREDIT-06"
    v_hits = [h["doc_id"] for h in search("mô hình chấm điểm tín dụng nội bộ", 1, 10)]
    a_hits = [h["doc_id"] for h in search("mô hình chấm điểm tín dụng nội bộ", 2, 10)]
    check(analyst_doc not in v_hits and analyst_doc in a_hits[:3],
          "5b. lọc min_role trong truy vấn: viewer không thấy tài liệu analyst",
          f"viewer top: {v_hits[:3]}; analyst top: {a_hits[:3]}")

    # ---- lineage ----
    ev = pget("/lineage/events?limit=40")[1].get("events", [])
    done = [e for e in ev if e["eventType"] == "COMPLETE" and any("outputFacets" in o for o in e.get("outputs", []))]
    fail_ev = [e for e in pget("/lineage/events?limit=200&job=contract")[1].get("events", [])
               if e["eventType"] == "FAIL"]
    check(bool(done) and bool(fail_ev), "lineage OpenLineage START/COMPLETE/FAIL có rowCount",
          f"jobs gần đây: {sorted({e['job']['name'] for e in ev})}")
    if done:
        o = next(o for o in done[0]["outputs"] if "outputFacets" in o)
        note(f"ví dụ: {done[0]['job']['name']} {done[0]['eventType']} {o['name']} "
             f"rowCount={o['outputFacets']['outputStatistics']['rowCount']}")

    # trả lại giá trị gốc cho bài 1
    psql(f"update crm.accounts set credit_vnd={credit}, updated_at=now() where id='{acc}'")
    fails = results.count(False)
    print(f"# tổng: {len(results)} mục, {fails} FAIL")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
