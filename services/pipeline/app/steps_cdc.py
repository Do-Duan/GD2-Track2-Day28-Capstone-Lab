"""Các bước CDC: bronze -> silver -> contract -> gold -> publish (pseudocode/01-pipeline.md).

Mọi bước idempotent; trạng thái chỉ nằm trong Delta/JSON trên MinIO.
"""
from __future__ import annotations

import datetime as dt
import json
import re

import duckdb
import psycopg
import pyarrow as pa
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from . import config, contract, lake, lineage, metrics

BRONZE = "bronze/cdc"
OFFSETS_KEY = "state/bronze_offsets.json"
MANIFEST_KEY = "manifests/latest.json"
SILVER_TABLES = ["accounts", "orders", "credit_requests"]
GOLD_FACTS, GOLD_REGION = "gold/account_facts", "gold/region_summary"

TS = pa.timestamp("us", tz="UTC")
BRONZE_SCHEMA = pa.schema([
    ("topic", pa.string()), ("partition", pa.int32()), ("offset_id", pa.int64()), ("key_id", pa.string()),
    ("op", pa.string()), ("after_json", pa.string()), ("source_ms", pa.int64()),
    ("ingested_at", TS), ("run_id", pa.string()),
])
SILVER_SCHEMAS = {
    "accounts": pa.schema([("id", pa.string()), ("display_name", pa.string()), ("region", pa.string()),
                           ("segment", pa.string()), ("status", pa.string()), ("credit_vnd", pa.int64()),
                           ("updated_at", TS)]),
    "orders": pa.schema([("id", pa.string()), ("account_id", pa.string()), ("amount_vnd", pa.int64()),
                         ("status", pa.string()), ("updated_at", TS)]),
    "credit_requests": pa.schema([("id", pa.string()), ("account_id", pa.string()), ("requested_vnd", pa.int64()),
                                  ("reason", pa.string()), ("status", pa.string()), ("idempotency_key", pa.string()),
                                  ("updated_at", TS)]),
}
VALID_OPS = {"c", "r", "u", "d"}


# =============================== bronze ===============================
def _next_offsets() -> dict[str, int]:
    """Offset kế tiếp cần đọc cho mỗi topic = max(trạng thái đã lưu, offset lớn nhất trong Bronze + 1)."""
    state = lake.get_json(OFFSETS_KEY) or {}
    nxt = {t: int(state.get(t, 0)) for t in config.TOPICS}
    bronze = lake.read(BRONZE)
    if bronze is not None and bronze.num_rows:
        con = duckdb.connect()
        con.register("b", bronze)
        for topic, mx in con.execute("SELECT topic, MAX(offset_id) FROM b GROUP BY topic").fetchall():
            if topic in nxt:
                nxt[topic] = max(nxt[topic], int(mx) + 1)
        con.close()
    return nxt


def _parse(topic: str, msg) -> tuple[dict | None, str | None]:
    """Kiểm envelope Debezium. Trả (dòng bronze, None) hoặc (None, lý do sai)."""
    prefix = config.TOPICS[topic][1]
    try:
        key = json.loads(msg.key()) if msg.key() else None
    except ValueError:
        return None, "key không phải JSON"
    key_id = key.get("id") if isinstance(key, dict) else None
    if not isinstance(key_id, str) or not re.fullmatch(rf"{prefix}-\d+", key_id):
        return None, f"khóa sai dạng {prefix}-<số>: {key_id!r}"
    if msg.value() is None:  # tombstone sau delete
        return {"key_id": key_id, "op": "t", "after_json": None, "source_ms": msg.timestamp()[1]}, None
    try:
        env = json.loads(msg.value())
    except ValueError:
        return None, "value không phải JSON"
    op = env.get("op")
    if op not in VALID_OPS:
        return None, f"op không hợp lệ: {op!r}"
    after = env.get("after")
    if op != "d" and (not isinstance(after, dict) or after.get("id") != key_id):
        return None, "after thiếu hoặc id không khớp khóa"
    src = env.get("source") or {}
    return {"key_id": key_id, "op": op, "after_json": json.dumps(after, ensure_ascii=False) if after else None,
            "source_ms": int(src.get("ts_ms") or env.get("ts_ms") or 0)}, None


def step_bronze(run_id: str) -> dict:
    with lineage.run("bronze", run_id, [f"kafka://{t}" for t in config.TOPICS], [BRONZE]) as lr:
        start = _next_offsets()
        consumer = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": "day28-pipeline",
                             "enable.auto.commit": False, "auto.offset.reset": "earliest",
                             "enable.partition.eof": True})
        rows, bad, nxt = [], [], dict(start)
        ingested = lake.now()
        try:
            for topic in config.TOPICS:
                try:
                    _, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
                except KafkaException:
                    continue  # topic chưa tồn tại
                if start[topic] >= high:
                    continue
                consumer.assign([TopicPartition(topic, 0, start[topic])])
                while True:
                    msg = consumer.poll(5.0)
                    if msg is None:
                        break
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            break
                        raise KafkaException(msg.error())
                    row, reason = _parse(topic, msg)
                    if row is None:
                        bad.append({"topic": topic, "offset": msg.offset(), "reason": reason,
                                    "raw": (msg.value() or b"")[:2000].decode("utf-8", "replace")})
                    else:
                        rows.append({"topic": topic, "partition": 0, "offset_id": msg.offset(), **row,
                                     "ingested_at": ingested, "run_id": run_id})
                    nxt[topic] = msg.offset() + 1
                    if msg.offset() >= high - 1:
                        break
                consumer.unassign()
        finally:
            consumer.close()

        if bad:
            day, hms = lake.stamp()
            lake.put_json(f"quarantine/bronze/{day}/{hms}.json", {"airflow_run_id": run_id, "records": bad})
            metrics.QUARANTINED.labels("bronze").inc(len(bad))
        if rows:
            lake.append(BRONZE, pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA))
            for r in rows:
                metrics.BRONZE_EVENTS.labels(r["topic"]).inc()
        if nxt != start:
            lake.put_json(OFFSETS_KEY, nxt)
        manifest = lake.get_json(MANIFEST_KEY) or {}
        pending = manifest.get("bronze_offsets") != nxt
        lr.outputs[BRONZE] = len(rows)
        lr.extra = {"quarantined": len(bad), "next_offsets": nxt}
    return {"changed": bool(rows), "rows": len(rows), "quarantined": len(bad), "pending": pending,
            "next_offsets": nxt}


# =============================== silver ===============================
def _to_ts(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return dt.datetime.fromtimestamp(v / 1000, tz=dt.timezone.utc)
    return dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))


def _to_int(v):
    try:
        return int(v) if v is not None else None
    except (TypeError, ValueError):
        return None


def build_silver(bronze: pa.Table) -> dict[str, pa.Table]:
    con = duckdb.connect()
    con.register("bronze", bronze)
    out = {}
    for topic, (name, _) in config.TOPICS.items():
        latest = con.execute("""
            SELECT after_json FROM (
              SELECT *, ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
              FROM bronze WHERE topic = ? AND op <> 't')
            WHERE rn = 1 AND op <> 'd' ORDER BY key_id""", [topic]).fetchall()
        schema = SILVER_SCHEMAS[name]
        rows = []
        for (after_json,) in latest:
            a = json.loads(after_json)
            row = {}
            for f in schema:
                v = a.get(f.name)
                if pa.types.is_timestamp(f.type):
                    v = _to_ts(v)
                elif pa.types.is_integer(f.type):
                    v = _to_int(v)
                row[f.name] = v
            rows.append(row)
        out[name] = pa.Table.from_pylist(rows, schema=schema)
    con.close()
    return out


def step_silver(run_id: str) -> dict:
    with lineage.run("silver", run_id, [BRONZE], [f"silver/{t}" for t in SILVER_TABLES]) as lr:
        bronze = lake.read(BRONZE)
        if bronze is None:
            bronze = BRONZE_SCHEMA.empty_table()
        tables = build_silver(bronze)
        changed, versions = False, {}
        for name, tbl in tables.items():
            c, v = lake.write_if_changed(f"silver/{name}", tbl)
            changed |= c
            versions[name] = v
            lr.outputs[f"silver/{name}"] = tbl.num_rows
        lr.extra = {"silver_versions": versions}
    return {"changed": changed, "versions": versions, "rows": {k: t.num_rows for k, t in tables.items()}}


# =============================== contract ===============================
def silver_versions() -> dict[str, int | None]:
    return {t: lake.version(f"silver/{t}") for t in SILVER_TABLES}


def step_contract(run_id: str) -> dict:
    with lineage.run("contract", run_id, [f"silver/{t}" for t in SILVER_TABLES], ["contracts/"]) as lr:
        versions = silver_versions()
        views = {t: (lake.read(f"silver/{t}") or SILVER_SCHEMAS[t].empty_table()) for t in SILVER_TABLES}
        lr.extra = {"silver_versions": versions}
        report = contract.run_suite("cdc", views, versions, run_id)
        lr.outputs["contracts/"] = report["checks"]
    return {"ok": True, "checks": report["checks"], "silver_versions": versions, "changed": True}


# =============================== gold ===============================
FACTS_SQL = """
SELECT a.id AS account_id, a.display_name, a.region, a.segment, a.status, a.credit_vnd,
       CAST(COALESCE(o.confirmed_orders, 0) AS INTEGER) AS confirmed_orders,
       CAST(COALESCE(o.confirmed_total_vnd, 0) AS BIGINT) AS confirmed_total_vnd,
       CAST(COALESCE(p.paid_orders, 0) AS INTEGER) AS paid_orders,
       CAST(COALESCE(r.open_requests, 0) AS INTEGER) AS open_requests
FROM accounts a
LEFT JOIN (SELECT account_id, COUNT(*) AS confirmed_orders, SUM(amount_vnd) AS confirmed_total_vnd
           FROM orders WHERE status IN ('confirmed', 'paid') GROUP BY account_id) o ON o.account_id = a.id
LEFT JOIN (SELECT account_id, COUNT(*) AS paid_orders FROM orders WHERE status = 'paid'
           GROUP BY account_id) p ON p.account_id = a.id
LEFT JOIN (SELECT account_id, COUNT(*) AS open_requests FROM credit_requests WHERE status = 'submitted'
           GROUP BY account_id) r ON r.account_id = a.id
ORDER BY a.id
"""
REGION_SQL = """
SELECT region, CAST(COUNT(*) AS INTEGER) AS accounts, CAST(SUM(credit_vnd) AS BIGINT) AS total_credit_vnd,
       CAST(SUM(confirmed_orders) AS INTEGER) AS confirmed_orders,
       CAST(SUM(confirmed_total_vnd) AS BIGINT) AS confirmed_total_vnd,
       CAST(SUM(open_requests) AS INTEGER) AS open_requests
FROM facts GROUP BY region ORDER BY region
"""


class NotReady(Exception):
    """Điều kiện tiên quyết chưa thỏa (vd contract chưa đạt cho Silver hiện tại) -> HTTP 409."""


def step_gold(run_id: str) -> dict:
    with lineage.run("gold", run_id, [f"silver/{t}" for t in SILVER_TABLES], [GOLD_FACTS, GOLD_REGION]) as lr:
        versions = silver_versions()
        if not contract.passed_for("cdc", versions):
            raise NotReady("contract cdc chưa đạt cho phiên bản Silver hiện tại -> không tính Gold")
        con = duckdb.connect()
        for t in SILVER_TABLES:
            con.register(t, lake.read(f"silver/{t}"))
        facts = con.execute(FACTS_SQL).to_arrow_table()
        con.register("facts", facts)
        region = con.execute(REGION_SQL).to_arrow_table()
        con.close()
        c1, v1 = lake.write_if_changed(GOLD_FACTS, facts)
        c2, v2 = lake.write_if_changed(GOLD_REGION, region)
        lr.outputs = {GOLD_FACTS: facts.num_rows, GOLD_REGION: region.num_rows}
        lr.extra = {"gold_version": v1, "region_summary_version": v2, "silver_versions": versions}
    return {"changed": c1 or c2, "gold_version": v1, "region_summary_version": v2,
            "rows": {"account_facts": facts.num_rows, "region_summary": region.num_rows}}


# =============================== publish ===============================
def step_publish(run_id: str) -> dict:
    with lineage.run("publish", run_id, [GOLD_FACTS, GOLD_REGION], ["postgres://capstone/serving.account_features",
                                                                     MANIFEST_KEY]) as lr:
        old = lake.get_json(MANIFEST_KEY) or {}
        offsets = lake.get_json(OFFSETS_KEY) or {}
        v, rv = lake.version(GOLD_FACTS), lake.version(GOLD_REGION)
        if v is None:
            raise NotReady("chưa có Gold để công bố")
        sv = silver_versions()
        if not contract.passed_for("cdc", sv):
            raise NotReady("contract cdc chưa đạt cho Silver hiện tại -> không công bố")
        facts = lake.read(GOLD_FACTS, v)
        published_at = lake.now()
        changed = old.get("gold_version") != v
        if changed or not old:
            cols = ["account_id", "display_name", "region", "segment", "status", "credit_vnd",
                    "confirmed_orders", "confirmed_total_vnd", "open_requests"]
            with psycopg.connect(config.PG_DSN) as conn:  # MỘT transaction
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM serving.account_features")
                    with cur.copy(f"COPY serving.account_features ({', '.join(cols)}, gold_version, published_at) "
                                  "FROM STDIN") as cp:
                        for r in facts.select(cols).to_pylist():
                            cp.write_row([r[c] for c in cols] + [v, published_at])
        # độ trễ CDC: từ commit nguồn mới nhất (source_ms) tới lúc công bố
        bronze = lake.read(BRONZE)
        max_src = 0
        if bronze is not None and bronze.num_rows:
            con = duckdb.connect()
            con.register("b", bronze)
            max_src = con.execute("SELECT COALESCE(MAX(source_ms), 0) FROM b").fetchone()[0]
            con.close()
        delay = max(0.0, published_at.timestamp() - max_src / 1000) if max_src else None
        if not changed and old:
            published_at_str, delay = old.get("published_at"), old.get("cdc_delay_seconds")
            published_ms = old.get("published_ms")
        else:
            published_at_str, published_ms = published_at.isoformat(), int(published_at.timestamp() * 1000)
        manifest = {
            "gold_version": v, "region_summary_version": rv, "published_at": published_at_str,
            "published_ms": published_ms, "cdc_delay_seconds": delay, "airflow_run_id": run_id,
            "bronze_offsets": offsets, "silver_versions": sv, "rows": facts.num_rows,
            "confirmed_total_definition": "SUM(amount_vnd) của đơn status IN ('confirmed','paid')",
            "checked_at": published_at.isoformat(),
        }
        lake.put_json(MANIFEST_KEY, manifest)
        if changed:
            lake.put_json(f"manifests/history/{v:08d}.json", manifest)
        apply_manifest_metrics(manifest)
        lr.outputs = {"postgres://capstone/serving.account_features": facts.num_rows, MANIFEST_KEY: 1}
        lr.extra = {"gold_version": v, "published": changed}
    return {"changed": changed, "gold_version": v, "region_summary_version": rv, "rows": facts.num_rows,
            "published_at": published_at_str, "cdc_delay_seconds": delay}


def apply_manifest_metrics(m: dict) -> None:
    if m.get("gold_version") is not None:
        metrics.GOLD_VERSION.set(m["gold_version"])
    if m.get("published_ms"):
        metrics.PUBLISHED_SECONDS.set(m["published_ms"] / 1000)
    if m.get("cdc_delay_seconds") is not None:
        metrics.CDC_DELAY.set(m["cdc_delay_seconds"])
