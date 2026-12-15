"""Engine data contract: chạy các câu SQL vi phạm trên view Silver bằng DuckDB."""
from __future__ import annotations

import datetime as dt

import duckdb
import pyarrow as pa
import yaml

from . import config, lake, metrics


class ContractViolation(Exception):
    def __init__(self, suite: str, failed: list[dict], report_key: str, quarantine_key: str):
        super().__init__(f"contract {suite}: {len(failed)} kiểm tra vi phạm")
        self.suite, self.failed, self.report_key, self.quarantine_key = suite, failed, report_key, quarantine_key


def load_checks(suite: str) -> list[dict]:
    with open(config.CONTRACT_FILE, encoding="utf-8") as f:
        doc = yaml.safe_load(f)
    out = []
    for obj in doc["schema"]:
        if obj.get("suite") != suite:
            continue
        for q in obj.get("quality", []):
            out.append({"dataset": obj["name"], "name": q["name"], "query": q["query"].strip(),
                        "description": q.get("description", "")})
    return out


def _plain(v):
    return v.isoformat() if isinstance(v, (dt.datetime, dt.date)) else v


def run_suite(suite: str, views: dict[str, pa.Table], versions: dict[str, int | None], run_id: str) -> dict:
    """Chạy toàn bộ kiểm tra của suite. Đạt -> trả báo cáo; vi phạm -> ghi quarantine rồi ném ContractViolation."""
    con = duckdb.connect()
    for name, tbl in views.items():
        con.register(name, tbl)
    results, failed = [], []
    for c in load_checks(suite):
        n = con.execute(f"SELECT COUNT(*) FROM ({c['query']}) AS v").fetchone()[0]
        item = {"dataset": c["dataset"], "check": c["name"], "violations": int(n), "ok": n == 0}
        if n:
            cur = con.execute(f"SELECT * FROM ({c['query']}) AS v LIMIT 20")
            cols = [d[0] for d in cur.description]
            item["sample"] = [{k: _plain(v) for k, v in zip(cols, row)} for row in cur.fetchall()]
            failed.append(item)
            metrics.CONTRACT_FAILURES.labels(suite, c["name"]).inc()
        results.append(item)
    con.close()

    day, hms = lake.stamp()
    report = {"suite": suite, "airflow_run_id": run_id, "checked_at": lake.now().isoformat(),
              "contract": config.CONTRACT_FILE.rsplit("/", 1)[-1], "dataset_versions": versions,
              "checks": len(results), "failed": len(failed), "ok": not failed, "results": results}
    report_key = f"contracts/reports/{day}/{hms}-{suite}.json"
    lake.put_json(report_key, report)
    lake.put_json(f"contracts/latest_{suite}.json", report)
    if failed:
        q_key = f"quarantine/contract/{day}/{hms}-{suite}.json"
        lake.put_json(q_key, {"suite": suite, "airflow_run_id": run_id, "dataset_versions": versions,
                              "failed": failed, "report": report_key})
        metrics.QUARANTINED.labels(f"contract_{suite}").inc(sum(f["violations"] for f in failed))
        raise ContractViolation(suite, failed, report_key, q_key)
    return report


def passed_for(suite: str, versions: dict[str, int | None]) -> bool:
    """Contract gần nhất của suite đã đạt cho đúng các phiên bản Silver hiện tại?"""
    rep = lake.get_json(f"contracts/latest_{suite}.json")
    return bool(rep and rep.get("ok") and rep.get("dataset_versions") == versions)
