"""Pipeline API (cổng 28116). Mỗi bước là một lời gọi HTTP idempotent do Airflow điều phối;
dữ liệu không đi qua Airflow. Bearer PIPELINE_TOKEN cho mọi đường dẫn trừ /health và /metrics."""
from __future__ import annotations

import logging
import secrets
import threading
import time

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from . import config, contract, lake, lineage, metrics, steps_cdc, steps_docs

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("pipeline")

app = FastAPI(title="vin-day28 pipeline", version="1.0.0")
LOCK = threading.Lock()  # một writer duy nhất cho lakehouse

STEPS = {
    "bronze": steps_cdc.step_bronze, "silver": steps_cdc.step_silver, "contract": steps_cdc.step_contract,
    "gold": steps_cdc.step_gold, "publish": steps_cdc.step_publish,
    "docs_bronze": steps_docs.step_docs_bronze, "docs_silver": steps_docs.step_docs_silver,
    "docs_contract": steps_docs.step_docs_contract, "docs_embed": steps_docs.step_docs_embed,
}
TABLES = ["bronze/cdc", "silver/accounts", "silver/orders", "silver/credit_requests", "gold/account_facts",
          "gold/region_summary", "bronze/documents", "silver/documents"]


def auth(authorization: str | None = Header(default=None)) -> None:
    expected = f"Bearer {config.PIPELINE_TOKEN}"
    if not authorization or not secrets.compare_digest(authorization, expected):
        raise HTTPException(status_code=401, detail="cần bearer PIPELINE_TOKEN")


class StepBody(BaseModel):
    airflow_run_id: str = Field(default="manual", min_length=1, max_length=250)


@app.on_event("startup")
def _startup() -> None:
    try:
        lake.ensure_bucket()
    except Exception:  # noqa: BLE001  (MinIO chưa sẵn sàng: bước đầu tiên sẽ thử lại)
        pass
    m = lake.get_json(steps_cdc.MANIFEST_KEY)
    if m:
        steps_cdc.apply_manifest_metrics(m)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def prom_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/steps/{step}", dependencies=[Depends(auth)])
def run_step(step: str, body: StepBody | None = None):
    fn = STEPS.get(step)
    if fn is None:
        raise HTTPException(404, f"bước không tồn tại: {step}")
    run_id = (body or StepBody()).airflow_run_id
    t0 = time.time()
    with LOCK:
        try:
            lake.ensure_bucket()
            res = fn(run_id)
        except contract.ContractViolation as e:
            metrics.STEPS.labels(step, "contract_failed").inc()
            log.warning("step=%s run=%s contract vi phạm: %s", step, run_id, [f["check"] for f in e.failed])
            return JSONResponse(status_code=422, content={
                "message": str(e), "failed": [{k: f[k] for k in ("dataset", "check", "violations", "sample")}
                                              for f in e.failed],
                "report": e.report_key, "quarantine": e.quarantine_key})
        except steps_cdc.NotReady as e:
            metrics.STEPS.labels(step, "not_ready").inc()
            raise HTTPException(409, str(e))
        except Exception as e:  # noqa: BLE001
            metrics.STEPS.labels(step, "error").inc()
            log.exception("step=%s run=%s lỗi", step, run_id)
            raise HTTPException(500, f"{type(e).__name__}: {e}")
        finally:
            metrics.STEP_SECONDS.labels(step).observe(time.time() - t0)
    outcome = "ok" if res.get("changed") else "noop"
    metrics.STEPS.labels(step, outcome).inc()
    metrics.LAST_SUCCESS.labels(step).set(time.time())
    log.info("step=%s run=%s outcome=%s %.2fs", step, run_id, outcome, time.time() - t0)
    return {"step": step, "airflow_run_id": run_id, "seconds": round(time.time() - t0, 3), **res}


# ------------------------------ đọc Gold đã CÔNG BỐ ------------------------------
_cache: dict[tuple[str, int], list[dict]] = {}


def _published() -> dict:
    m = lake.get_json(steps_cdc.MANIFEST_KEY)
    if not m:
        raise HTTPException(503, "chưa có phiên bản Gold nào được công bố")
    return m


def _rows(name: str, version: int) -> list[dict]:
    key = (name, version)
    if key not in _cache:
        _cache[key] = lake.read(name, version).to_pylist()
        if len(_cache) > 16:
            _cache.pop(next(iter(_cache)))
    return _cache[key]


@app.get("/publication", dependencies=[Depends(auth)])
def publication():
    return _published()


@app.get("/facts/{account_id}", dependencies=[Depends(auth)])
def facts(account_id: str):
    m = _published()
    for r in _rows(steps_cdc.GOLD_FACTS, m["gold_version"]):
        if r["account_id"] == account_id:
            return {**r, "gold_version": m["gold_version"], "published_at": m["published_at"]}
    raise HTTPException(404, f"không có khách {account_id} trong Gold phiên bản {m['gold_version']}")


@app.get("/gold/region_summary", dependencies=[Depends(auth)])
def region_summary():
    m = _published()
    v = m.get("region_summary_version")
    return {"gold_version": m["gold_version"], "region_summary_version": v, "published_at": m["published_at"],
            "rows": _rows(steps_cdc.GOLD_REGION, v)}


@app.get("/tables", dependencies=[Depends(auth)])
def tables():
    out = {}
    for name in TABLES:
        t = lake.table(name)
        if t is None:
            out[name] = None
            continue
        rows = t.to_pyarrow_dataset().count_rows()
        out[name] = {"version": t.version(), "rows": rows}
    return out


@app.get("/lineage/events", dependencies=[Depends(auth)])
def lineage_events(limit: int = Query(20, ge=1, le=200), job: str | None = None):
    return {"events": lineage.recent(limit, job)}


@app.get("/contracts/latest", dependencies=[Depends(auth)])
def contracts_latest():
    out = {s: lake.get_json(f"contracts/latest_{s}.json") for s in ("cdc", "docs")}
    out["quarantine"] = sorted(lake.list_keys("quarantine/"), reverse=True)[:10]
    return out
