"""Tài liệu chính sách -> Bronze -> Silver -> contract -> embed (LiteLLM alias `embed`) -> Qdrant `docs`
(pseudocode/02-documents-qdrant.md)."""
from __future__ import annotations

import hashlib
import json
import re
import uuid
from pathlib import Path

import duckdb
import httpx
import pyarrow as pa

from . import config, contract, lake, lineage, metrics

BRONZE = "bronze/documents"
SILVER = "silver/documents"
STATE_KEY = "state/docs_published.json"
TS = pa.timestamp("us", tz="UTC")
BRONZE_SCHEMA = pa.schema([("doc_id", pa.string()), ("revision", pa.string()), ("op", pa.string()),
                           ("doc_json", pa.string()), ("source_file", pa.string()),
                           ("ingested_at", TS), ("run_id", pa.string())])
SILVER_SCHEMA = pa.schema([("id", pa.string()), ("title", pa.string()), ("category", pa.string()),
                           ("min_role", pa.string()), ("content", pa.string()), ("revision", pa.string())])
CHUNK_CHARS = 380   # mô hình embedding tốt nhất ở <= 128 token -> cắt đoạn ngắn


def _qdrant() -> httpx.Client:
    return httpx.Client(base_url=config.QDRANT_URL, headers={"api-key": config.QDRANT_API_KEY}, timeout=30)


# =============================== docs_bronze ===============================
def _read_source() -> tuple[dict[str, tuple[dict, str]], list[dict]]:
    """Đọc mọi *.json trong DOCS_DIR (mỗi file là 1 tài liệu hoặc danh sách). Trả ({doc_id: (doc, file)}, lỗi)."""
    docs, bad = {}, []
    for path in sorted(Path(config.DOCS_DIR).rglob("*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (ValueError, OSError) as e:
            bad.append({"file": path.name, "reason": f"JSON lỗi: {e}"})
            continue
        for d in data if isinstance(data, list) else [data]:
            if not isinstance(d, dict) or not isinstance(d.get("id"), str) or not d["id"].strip():
                bad.append({"file": path.name, "reason": "thiếu id", "raw": str(d)[:500]})
                continue
            docs[d["id"].strip()] = (d, path.name)
    return docs, bad


def _revision(doc: dict) -> str:
    return hashlib.sha256(json.dumps(doc, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:20]


def _latest_bronze() -> dict[str, dict]:
    b = lake.read(BRONZE)
    if b is None or not b.num_rows:
        return {}
    con = duckdb.connect()
    con.register("b", b)
    rows = con.execute("""SELECT doc_id, revision, op, doc_json FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at DESC) rn FROM b) WHERE rn = 1""").fetchall()
    con.close()
    return {r[0]: {"revision": r[1], "op": r[2], "doc_json": r[3]} for r in rows}


def _collection_points() -> int | None:
    with _qdrant() as q:
        r = q.get(f"/collections/{config.QDRANT_COLLECTION}")
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()["result"].get("points_count")


def step_docs_bronze(run_id: str) -> dict:
    with lineage.run("docs_bronze", run_id, [f"file://{config.DOCS_DIR}"], [BRONZE]) as lr:
        source, bad = _read_source()
        latest = _latest_bronze()
        now = lake.now()
        rows = []
        for doc_id, (doc, fname) in sorted(source.items()):
            rev = _revision(doc)
            cur = latest.get(doc_id)
            if cur is None or cur["op"] == "d" or cur["revision"] != rev:
                rows.append({"doc_id": doc_id, "revision": rev, "op": "u",
                             "doc_json": json.dumps(doc, ensure_ascii=False), "source_file": fname,
                             "ingested_at": now, "run_id": run_id})
        for doc_id, cur in sorted(latest.items()):  # tài liệu bị gỡ khỏi nguồn -> bản ghi xóa
            if cur["op"] != "d" and doc_id not in source:
                rows.append({"doc_id": doc_id, "revision": cur["revision"], "op": "d", "doc_json": None,
                             "source_file": None, "ingested_at": now, "run_id": run_id})
        if bad:
            day, hms = lake.stamp()
            lake.put_json(f"quarantine/docs_bronze/{day}/{hms}.json", {"airflow_run_id": run_id, "records": bad})
            metrics.QUARANTINED.labels("docs_bronze").inc(len(bad))
        if rows:
            lake.append(BRONZE, pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA))
        # còn việc dở: Qdrant chưa khớp với bản tài liệu mới nhất (vd collection bị xóa, lần embed trước lỗi)
        published = (lake.get_json(STATE_KEY) or {}).get("revisions", {})
        want = {d: _revision(doc) for d, (doc, _) in source.items()}
        pending = published != want or _collection_points() in (None, 0)
        lr.outputs[BRONZE] = len(rows)
        lr.extra = {"quarantined": len(bad), "source_docs": len(source)}
    return {"changed": bool(rows), "rows": len(rows), "quarantined": len(bad), "pending": pending,
            "source_docs": len(source)}


# =============================== docs_silver ===============================
def step_docs_silver(run_id: str) -> dict:
    with lineage.run("docs_silver", run_id, [BRONZE], [SILVER]) as lr:
        out = []
        for doc_id, cur in sorted(_latest_bronze().items()):
            if cur["op"] == "d":
                continue
            d = json.loads(cur["doc_json"])
            out.append({"id": doc_id, "title": d.get("title"), "category": d.get("category"),
                        "min_role": d.get("min_role"), "content": d.get("content"), "revision": cur["revision"]})
        tbl = pa.Table.from_pylist(out, schema=SILVER_SCHEMA)
        changed, v = lake.write_if_changed(SILVER, tbl)
        lr.outputs[SILVER] = tbl.num_rows
    return {"changed": changed, "version": v, "rows": tbl.num_rows}


# =============================== docs_contract ===============================
def step_docs_contract(run_id: str) -> dict:
    with lineage.run("docs_contract", run_id, [SILVER], ["contracts/"]) as lr:
        versions = {"documents": lake.version(SILVER)}
        tbl = lake.read(SILVER)
        report = contract.run_suite("docs", {"documents": tbl if tbl is not None else SILVER_SCHEMA.empty_table()},
                                    versions, run_id)
        lr.outputs["contracts/"] = report["checks"]
    return {"ok": True, "checks": report["checks"], "changed": True}


# =============================== docs_embed ===============================
def chunks(title: str, content: str) -> list[str]:
    sentences = re.split(r"(?<=[.!?;:])\s+", content.strip())
    parts, cur = [], ""
    for s in sentences:
        if cur and len(cur) + 1 + len(s) > CHUNK_CHARS:
            parts.append(cur)
            cur = s
        else:
            cur = f"{cur} {s}".strip()
    if cur:
        parts.append(cur)
    return [f"{title}. {p}" for p in parts] or [title]


def embed(texts: list[str]) -> list[list[float]]:
    out = []
    with httpx.Client(base_url=config.LITELLM_URL, timeout=120,
                      headers={"Authorization": f"Bearer {config.LITELLM_KEY}"}) as c:
        for i in range(0, len(texts), 16):
            r = c.post("/v1/embeddings", json={"model": config.EMBED_MODEL, "input": texts[i:i + 16]})
            r.raise_for_status()
            data = sorted(r.json()["data"], key=lambda d: d["index"])
            for d in data:
                if len(d["embedding"]) != config.EMBED_DIM:
                    raise ValueError(f"vector {len(d['embedding'])} chiều, cần {config.EMBED_DIM}")
                out.append(d["embedding"])
    return out


def ensure_collection(q: httpx.Client) -> None:
    c = config.QDRANT_COLLECTION
    r = q.get(f"/collections/{c}")
    if r.status_code == 404:
        q.put(f"/collections/{c}", json={"vectors": {"size": config.EMBED_DIM, "distance": "Cosine"}}).raise_for_status()
    for field, schema in [("doc_id", "keyword"), ("category", "keyword"), ("min_role", "keyword"),
                          ("role_level", "integer")]:
        q.put(f"/collections/{c}/index?wait=true", json={"field_name": field, "field_schema": schema})


def _existing(q: httpx.Client) -> dict[str, set[str]]:
    """doc_id -> tập revision đang có trong Qdrant."""
    out: dict[str, set[str]] = {}
    offset = None
    while True:
        body = {"limit": 1000, "with_payload": ["doc_id", "revision"], "with_vector": False}
        if offset is not None:
            body["offset"] = offset
        r = q.post(f"/collections/{config.QDRANT_COLLECTION}/points/scroll", json=body)
        r.raise_for_status()
        res = r.json()["result"]
        for p in res["points"]:
            out.setdefault(p["payload"].get("doc_id"), set()).add(p["payload"].get("revision"))
        offset = res.get("next_page_offset")
        if offset is None:
            return out


def step_docs_embed(run_id: str) -> dict:
    with lineage.run("docs_embed", run_id, [SILVER], [f"qdrant://{config.QDRANT_COLLECTION}"]) as lr:
        v = lake.version(SILVER)
        from .steps_cdc import NotReady
        if not contract.passed_for("docs", {"documents": v}):
            raise NotReady("contract docs chưa đạt cho silver/documents hiện tại -> không embed")
        docs = lake.read(SILVER).to_pylist()
        coll = config.QDRANT_COLLECTION
        with _qdrant() as q:
            ensure_collection(q)
            existing = _existing(q)
            want = {d["id"]: d for d in docs}
            stale = [doc_id for doc_id, revs in existing.items()
                     if doc_id not in want or revs != {want[doc_id]["revision"]}]
            todo = [d for d in docs if existing.get(d["id"]) != {d["revision"]}]
            if stale:
                q.post(f"/collections/{coll}/points/delete?wait=true",
                       json={"filter": {"must": [{"key": "doc_id", "match": {"any": stale}}]}}).raise_for_status()
            points = []
            for d in todo:
                parts = chunks(d["title"], d["content"])
                for i, (text, vec) in enumerate(zip(parts, embed(parts))):
                    points.append({"id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{d['id']}#{i}")), "vector": vec,
                                   "payload": {"doc_id": d["id"], "title": d["title"], "category": d["category"],
                                               "min_role": d["min_role"],
                                               "role_level": config.ROLE_LEVEL.get(d["min_role"], 99),
                                               "chunk_index": i, "chunk": text, "content": d["content"],
                                               "revision": d["revision"]}})
            for i in range(0, len(points), 64):
                q.put(f"/collections/{coll}/points?wait=true", json={"points": points[i:i + 64]}).raise_for_status()
            total = q.get(f"/collections/{coll}").json()["result"].get("points_count")
        metrics.DOCS_EMBEDDED.inc(len(points))
        lake.put_json(STATE_KEY, {"silver_version": v, "revisions": {d["id"]: d["revision"] for d in docs},
                                  "points": total, "embedded_at": lake.now().isoformat()})
        lr.outputs[f"qdrant://{coll}"] = total
        lr.extra = {"docs_embedded": len(todo), "docs_removed": len([s for s in stale if s not in want])}
    return {"changed": bool(todo or stale), "docs_embedded": len(todo), "points_upserted": len(points),
            "stale_docs": len(stale), "points_total": total}
