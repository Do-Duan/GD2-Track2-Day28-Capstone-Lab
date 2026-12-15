"""Sự kiện OpenLineage RunEvent (START / COMPLETE / FAIL) cho mỗi bước, lưu ở lake/lineage/YYYYMMDD/."""
from __future__ import annotations

import contextlib
import uuid

from . import lake

PRODUCER = "https://github.com/vin-day28/pipeline"
SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent"
NAMESPACE = "vin-day28"
DS_NAMESPACE = "s3://lake"


def _dataset(name: str, rows: int | None = None) -> dict:
    d = {"namespace": DS_NAMESPACE, "name": name}
    if rows is not None:
        d["outputFacets"] = {"outputStatistics": {
            "_producer": PRODUCER,
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json",
            "rowCount": int(rows)}}
    return d


def emit(step: str, airflow_run_id: str, event_type: str, inputs: list[str], outputs: dict[str, int | None],
         extra: dict | None = None, error: str | None = None) -> dict:
    t = lake.now()
    run_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"vin-day28/{airflow_run_id}/{step}"))
    facets = {"day28": {"_producer": PRODUCER, "_schemaURL": PRODUCER + "/facets/day28.json",
                        "airflow_run_id": airflow_run_id, **(extra or {})}}
    if error:
        facets["errorMessage"] = {"_producer": PRODUCER,
                                  "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/ErrorMessageRunFacet.json",
                                  "message": error[:2000], "programmingLanguage": "python"}
    event = {
        "eventType": event_type,
        "eventTime": t.isoformat(),
        "producer": PRODUCER,
        "schemaURL": SCHEMA,
        "run": {"runId": run_id, "facets": facets},
        "job": {"namespace": NAMESPACE, "name": f"pipeline.{step}"},
        "inputs": [_dataset(n) for n in inputs],
        "outputs": [_dataset(n, r) for n, r in outputs.items()],
    }
    day, hms = lake.stamp(t)
    lake.put_json(f"lineage/{day}/{hms}-{step}-{event_type}.json", event)
    return event


class Run:
    def __init__(self, step: str, airflow_run_id: str, inputs: list[str], outputs: list[str]):
        self.step, self.airflow_run_id, self.inputs = step, airflow_run_id, inputs
        self.outputs: dict[str, int | None] = {o: None for o in outputs}
        self.extra: dict = {}


@contextlib.contextmanager
def run(step: str, airflow_run_id: str, inputs: list[str], outputs: list[str]):
    r = Run(step, airflow_run_id, inputs, outputs)
    emit(step, airflow_run_id, "START", inputs, {o: None for o in outputs})
    try:
        yield r
    except Exception as e:  # noqa: BLE001 - ghi FAIL rồi ném lại
        emit(step, airflow_run_id, "FAIL", inputs, {}, r.extra, error=f"{type(e).__name__}: {e}")
        raise
    emit(step, airflow_run_id, "COMPLETE", inputs, r.outputs, r.extra)


def recent(limit: int = 20, job: str | None = None) -> list[dict]:
    """Sự kiện gần nhất (mới trước), chỉ quét 2 ngày gần nhất để danh sách không phình."""
    import datetime as dt
    today = lake.now()
    keys: list[str] = []
    for d in (today, today - dt.timedelta(days=1)):
        keys += lake.list_keys(f"lineage/{d.strftime('%Y%m%d')}/")
    keys.sort(reverse=True)
    out = []
    for k in keys:
        if job and f"-{job}-" not in k:
            continue
        ev = lake.get_json(k)
        if ev:
            out.append(ev)
        if len(out) >= limit:
            break
    return out
