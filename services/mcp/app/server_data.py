"""mcp-data (28112): chỉ đọc. CRM/ERP đọc thẳng Postgres (vai trò agent_app); Gold/lineage qua API pipeline."""
from __future__ import annotations

import os

import httpx
import psycopg
from mcp.server.fastmcp import Context

from .base import make_server, rows_to_dicts
from .guard import guarded

SERVER = "mcp-data"
ALL = {"viewer", "analyst", "admin", "research"}
STAFF = {"viewer", "analyst", "admin"}
ERP = {"analyst", "admin"}

DSN = (f"host={os.environ.get('PG_HOST', 'postgres')} dbname=capstone user=agent_app "
       f"password={os.environ['APP_DB_PASSWORD']} connect_timeout=10")
PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000")
PIPE_HEADERS = {"Authorization": f"Bearer {os.environ['PIPELINE_TOKEN']}"}

mcp = make_server(SERVER, "Dữ liệu khách hàng (CRM), đơn hàng/yêu cầu hạn mức (ERP), số liệu Gold và lineage. "
                          "Chỉ đọc. Mọi số liệu Gold kèm gold_version.")

CATALOG = {
    "crm.accounts": {"source": "Postgres (nguồn)", "tool": "read_crm",
                     "description": "Khách hàng: mã C-xxxx, tên, vùng, phân khúc, trạng thái, hạn mức tín dụng (VND).",
                     "columns": ["id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at"]},
    "erp.orders": {"source": "Postgres (nguồn)", "tool": "read_erp(kind=orders)",
                   "description": "Đơn hàng: mã O-xxxx, khách, số tiền VND, trạng thái draft/confirmed/paid.",
                   "columns": ["id", "account_id", "amount_vnd", "status", "updated_at"]},
    "erp.credit_requests": {"source": "Postgres (nguồn)", "tool": "read_erp(kind=credit_requests)",
                            "description": "Yêu cầu nâng hạn mức: mã R-xxxx, số tiền đề nghị, lý do, trạng thái.",
                            "columns": ["id", "account_id", "requested_vnd", "reason", "status", "idempotency_key",
                                        "updated_at"]},
    "gold.account_facts": {"source": "Delta Gold đã công bố", "tool": "query_gold(view=account_facts)",
                           "description": "Mỗi khách: hạn mức, số đơn xác nhận, doanh thu xác nhận (đơn confirmed + "
                                          "paid), số đơn đã thanh toán, số yêu cầu hạn mức đang mở (submitted).",
                           "columns": ["account_id", "display_name", "region", "segment", "status", "credit_vnd",
                                       "confirmed_orders", "confirmed_total_vnd", "paid_orders", "open_requests"]},
    "gold.region_summary": {"source": "Delta Gold đã công bố", "tool": "query_gold(view=region_summary)",
                            "description": "Tổng hợp theo vùng: số khách, tổng hạn mức, số đơn và doanh thu xác nhận.",
                            "columns": ["region", "accounts", "total_credit_vnd", "confirmed_orders",
                                        "confirmed_total_vnd", "open_requests"]},
}


async def _pipeline(path: str) -> tuple[int, dict]:
    async with httpx.AsyncClient(base_url=PIPELINE_URL, headers=PIPE_HEADERS, timeout=30) as c:
        r = await c.get(path)
        return r.status_code, (r.json() if r.headers.get("content-type", "").startswith("application/json") else {})


def _limit(n: int | None, default: int, hi: int) -> int:
    return max(1, min(int(n or default), hi))


@mcp.tool()
@guarded(SERVER, ALL)
async def describe_dataset(ctx: Context, name: str | None = None) -> dict:
    """Mô tả các bộ dữ liệu có thể truy vấn (cột, nguồn, công cụ dùng để đọc) kèm phiên bản Gold đang công bố.
    Dùng khi cần biết dữ liệu nào có sẵn hoặc ý nghĩa một cột. name: tùy chọn, vd 'gold.account_facts'.
    Quyền: viewer, analyst, admin, research."""
    items = {k: v for k, v in CATALOG.items() if not name or name in k}
    if not items:
        raise ValueError(f"không có bộ dữ liệu '{name}'. Có: {', '.join(CATALOG)}")
    st, pub = await _pipeline("/publication")
    return {"datasets": items,
            "gold_published": {k: pub.get(k) for k in ("gold_version", "published_at", "cdc_delay_seconds")}
            if st == 200 else None}


@mcp.tool()
@guarded(SERVER, STAFF)
async def read_crm(ctx: Context, account_id: str | None = None, region: str | None = None,
                   segment: str | None = None, limit: int = 20) -> dict:
    """Đọc thông tin khách hàng từ CRM (nguồn trực tiếp): tên, vùng, phân khúc, trạng thái, hạn mức tín dụng (VND).
    Dùng khi hỏi về một khách cụ thể (account_id dạng C-1234) hoặc lọc theo region / segment (sme|mid|enterprise).
    limit 1-100. Quyền: viewer, analyst, admin."""
    where, params = [], []
    if account_id:
        where.append("id = %s"); params.append(account_id.strip())
    if region:
        where.append("region ILIKE %s"); params.append(f"%{region.strip()}%")
    if segment:
        where.append("segment = %s"); params.append(segment.strip().lower())
    sql = ("SELECT id, display_name, region, segment, status, credit_vnd, updated_at FROM crm.accounts"
           + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY id LIMIT %s")
    params.append(_limit(limit, 20, 100))
    async with await psycopg.AsyncConnection.connect(DSN) as conn:
        cur = await conn.execute(sql, params)
        rows = await rows_to_dicts(cur)
    if account_id and not rows:
        return {"rows": [], "count": 0, "message": f"không tìm thấy khách {account_id} trong CRM"}
    return {"rows": rows, "count": len(rows), "source": "crm.accounts (Postgres, dữ liệu nguồn hiện tại)"}


@mcp.tool()
@guarded(SERVER, ERP)
async def read_erp(ctx: Context, account_id: str | None = None, kind: str = "orders", status: str | None = None,
                   limit: int = 20) -> dict:
    """Đọc ERP: kind='orders' (đơn hàng O-xxxx: số tiền, trạng thái draft/confirmed/paid) hoặc
    kind='credit_requests' (yêu cầu nâng hạn mức R-xxxx: số tiền đề nghị, lý do, trạng thái
    submitted/approved/rejected). Lọc theo account_id, status. Trả kèm thống kê theo trạng thái.
    limit 1-200. Quyền: analyst, admin (viewer bị từ chối)."""
    if kind not in ("orders", "credit_requests"):
        raise ValueError("kind phải là 'orders' hoặc 'credit_requests'")
    cols = ("id, account_id, amount_vnd, status, updated_at" if kind == "orders"
            else "id, account_id, requested_vnd, reason, status, idempotency_key, updated_at")
    amount = "amount_vnd" if kind == "orders" else "requested_vnd"
    where, params = [], []
    if account_id:
        where.append("account_id = %s"); params.append(account_id.strip())
    if status:
        where.append("status = %s"); params.append(status.strip().lower())
    w = (" WHERE " + " AND ".join(where)) if where else ""
    async with await psycopg.AsyncConnection.connect(DSN) as conn:
        cur = await conn.execute(f"SELECT {cols} FROM erp.{kind}{w} ORDER BY updated_at DESC, id LIMIT %s",
                                 params + [_limit(limit, 20, 200)])
        rows = await rows_to_dicts(cur)
        cur = await conn.execute(f"SELECT status, COUNT(*) AS n, COALESCE(SUM({amount}),0) AS total_vnd "
                                 f"FROM erp.{kind}{w} GROUP BY status ORDER BY status", params)
        summary = await rows_to_dicts(cur)
    return {"kind": kind, "rows": rows, "returned": len(rows), "summary_by_status": summary,
            "source": f"erp.{kind} (Postgres, dữ liệu nguồn hiện tại)"}


@mcp.tool()
@guarded(SERVER, STAFF)
async def query_gold(ctx: Context, view: str = "account_facts", account_id: str | None = None) -> dict:
    """Số liệu tổng hợp từ lakehouse Gold ĐÃ CÔNG BỐ, luôn kèm gold_version và published_at.
    view='account_facts' (cần account_id): hạn mức, confirmed_orders, confirmed_total_vnd (doanh thu xác nhận =
    tổng đơn confirmed + paid), paid_orders, open_requests. view='region_summary': tổng hợp theo vùng.
    Dùng khi hỏi doanh thu/số liệu tổng hợp và phiên bản dữ liệu. Quyền: viewer, analyst, admin."""
    if view == "account_facts":
        if not account_id:
            raise ValueError("view=account_facts cần account_id (vd C-1001)")
        st, body = await _pipeline(f"/facts/{account_id.strip()}")
    elif view == "region_summary":
        st, body = await _pipeline("/gold/region_summary")
    else:
        raise ValueError("view phải là 'account_facts' hoặc 'region_summary'")
    if st == 404:
        return {"found": False, "message": body.get("detail", "không có trong Gold")}
    if st != 200:
        raise RuntimeError(f"pipeline trả HTTP {st}: {body}")
    return {"view": view, "found": True, **body}


@mcp.tool()
@guarded(SERVER, STAFF)
async def get_lineage(ctx: Context, limit: int = 10) -> dict:
    """Truy vết nguồn gốc dữ liệu: các lượt chạy pipeline gần nhất (OpenLineage: bước, trạng thái
    START/COMPLETE/FAIL, thời điểm, số dòng đầu ra, gold_version) và phiên bản Gold đang công bố.
    Dùng khi cần nói số liệu lấy từ phiên bản/lượt chạy nào. limit 1-50. Quyền: viewer, analyst, admin."""
    st, body = await _pipeline(f"/lineage/events?limit={_limit(limit, 10, 50)}")
    st2, pub = await _pipeline("/publication")
    events = []
    for e in body.get("events", []) if st == 200 else []:
        facet = e.get("run", {}).get("facets", {}).get("day28", {})
        events.append({
            "job": e["job"]["name"], "event": e["eventType"], "time": e["eventTime"],
            "airflow_run_id": facet.get("airflow_run_id"),
            "outputs": [{"dataset": o["name"],
                         "rows": o.get("outputFacets", {}).get("outputStatistics", {}).get("rowCount")}
                        for o in e.get("outputs", [])],
            **({"gold_version": facet["gold_version"]} if "gold_version" in facet else {}),
            **({"error": e["run"]["facets"]["errorMessage"]["message"][:300]}
               if "errorMessage" in e.get("run", {}).get("facets", {}) else {}),
        })
    return {"published": {k: pub.get(k) for k in ("gold_version", "published_at", "cdc_delay_seconds",
                                                    "airflow_run_id")} if st2 == 200 else None,
            "events": events}
