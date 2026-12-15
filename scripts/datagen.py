#!/usr/bin/env python3
"""Bộ sinh dữ liệu CRM/ERP CÓ TÍNH XÁC ĐỊNH (docs/DATA-SPEC.md).

Cùng seed -> cùng bytes. Chỉ dùng random.Random(seed) và mốc thời gian cố định, không đọc đồng hồ hệ thống.
Đầu ra: một file SQL (COPY ... FROM stdin) nạp vào db `capstone` bằng psql.

  python scripts/datagen.py [--seed 28] [--out data/generated/seed.sql]
            [--accounts 200] [--orders 2000] [--requests 300]
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASE_TIME = dt.datetime(2026, 1, 1, 8, 0, 0, tzinfo=dt.timezone(dt.timedelta(hours=7)))
SPAN_DAYS = 330  # dữ liệu trải từ 01/01/2026 đến khoảng cuối 11/2026

MILLION = 1_000_000
CAP_BY_SEGMENT = {"sme": 400 * MILLION, "mid": 2_000 * MILLION, "enterprise": 10_000 * MILLION}

REGIONS = ["Hà Nội", "TP. Hồ Chí Minh", "Đà Nẵng", "Hải Phòng", "Cần Thơ", "Bình Dương", "Đồng Nai", "Quảng Ninh"]
SEGMENTS = [("sme", 0.55), ("mid", 0.33), ("enterprise", 0.12)]
ACCOUNT_STATUS = [("active", 0.80), ("paused", 0.10), ("pending", 0.10)]
ORDER_STATUS = [("draft", 0.15), ("confirmed", 0.40), ("paid", 0.45)]
REQUEST_STATUS = [("submitted", 0.35), ("approved", 0.45), ("rejected", 0.20)]

LEGAL = ["Công ty TNHH", "Công ty Cổ phần", "Công ty TNHH MTV", "Doanh nghiệp tư nhân"]
NAME_A = ["An", "Bảo", "Bình", "Châu", "Đại", "Đông", "Gia", "Hải", "Hòa", "Hoàng", "Hưng", "Khang", "Kim", "Lạc",
          "Long", "Minh", "Nam", "Ngọc", "Nhật", "Phú", "Phúc", "Phương", "Quang", "Sao", "Sơn", "Tân", "Thành",
          "Thiên", "Thịnh", "Trường", "Tuấn", "Việt", "Vĩnh", "Xuân"]
NAME_B = ["Phát", "Thịnh", "Lộc", "Hưng", "Long", "Tín", "Đạt", "Thành", "Nguyên", "Phong", "Vượng", "Khánh", "Tiến",
          "Hà", "Anh", "Dương", "Lâm", "Hải", "Mỹ", "Sinh"]
INDUSTRY = ["Thương mại", "Dịch vụ Văn phòng", "Giải pháp Văn phòng", "Thiết bị Văn phòng", "Văn phòng phẩm",
            "Xây dựng", "Logistics", "Giáo dục", "Y tế", "Công nghệ", "In ấn", "Nội thất", "Bất động sản",
            "Kế toán", "Luật", "Du lịch"]
REASONS = [
    "Mở rộng chi nhánh mới, cần nhập thêm máy in và máy photocopy",
    "Dự án trang bị văn phòng cho tòa nhà mới",
    "Doanh số quý tăng, đơn hàng lặp lại đều đặn",
    "Chuẩn bị mùa cao điểm cuối năm",
    "Ký hợp đồng khung cung cấp văn phòng phẩm 12 tháng",
    "Thay thế toàn bộ máy chiếu và màn hình phòng họp",
    "Gom đơn hàng của các chi nhánh về một đầu mối",
    "Lịch sử thanh toán tốt, đề nghị nâng hạn mức để giảm số lần đặt hàng",
]


def pick(rng: random.Random, weighted: list[tuple[str, float]]) -> str:
    r, acc = rng.random(), 0.0
    for value, w in weighted:
        acc += w
        if r < acc:
            return value
    return weighted[-1][0]


def ts(rng: random.Random, lo_day: int = 0, hi_day: int = SPAN_DAYS) -> dt.datetime:
    day = rng.randint(lo_day, hi_day)
    sec = rng.randint(0, 10 * 3600)  # trong giờ hành chính 08:00-18:00
    return BASE_TIME + dt.timedelta(days=day, seconds=sec)


def fmt(t: dt.datetime) -> str:
    return t.isoformat()


def millions(rng: random.Random, lo: int, hi: int) -> int:
    """Số tiền VND là bội của 1.000.000, trong [lo, hi] triệu."""
    return rng.randint(lo, hi) * MILLION


def gen(seed: int, n_acc: int, n_ord: int, n_req: int):
    rng = random.Random(seed)
    used_names: set[str] = set()
    accounts = []
    for i in range(n_acc):
        while True:
            name = f"{rng.choice(LEGAL)} {rng.choice(INDUSTRY)} {rng.choice(NAME_A)} {rng.choice(NAME_B)}"
            if name not in used_names:
                used_names.add(name)
                break
        segment = pick(rng, SEGMENTS)
        cap_m = CAP_BY_SEGMENT[segment] // MILLION
        lo_m = {"sme": 20, "mid": 300, "enterprise": 1_500}[segment]
        credit = millions(rng, lo_m, cap_m)
        # làm tròn hạn mức tới 10 triệu cho giống thực tế, vẫn <= trần
        credit = min(CAP_BY_SEGMENT[segment], (credit // (10 * MILLION)) * 10 * MILLION or 10 * MILLION)
        accounts.append({
            "id": f"C-{1001 + i}",
            "display_name": name,
            "region": rng.choice(REGIONS),
            "segment": segment,
            "status": pick(rng, ACCOUNT_STATUS),
            "credit_vnd": credit,
            "updated_at": ts(rng, 0, 60),
        })

    orders = []
    for i in range(n_ord):
        acc = rng.choice(accounts)
        seg = acc["segment"]
        lo_m, hi_m = {"sme": (2, 120), "mid": (10, 600), "enterprise": (50, 3_000)}[seg]
        created = ts(rng, 30, SPAN_DAYS)
        orders.append({
            "id": f"O-{100001 + i}",
            "account_id": acc["id"],
            "amount_vnd": millions(rng, lo_m, hi_m),
            "status": pick(rng, ORDER_STATUS),
            "updated_at": max(created, acc["updated_at"]),
        })

    requests = []
    for i in range(n_req):
        acc = rng.choice(accounts)
        cap = CAP_BY_SEGMENT[acc["segment"]]
        # đề nghị nâng 5%-40% hạn mức hiện tại, tối thiểu 10 triệu, không vượt 5 tỷ (giới hạn công cụ)
        inc = max(10 * MILLION, (acc["credit_vnd"] * rng.randint(5, 40) // 100) // MILLION * MILLION)
        requested = min(inc, 5_000 * MILLION, max(cap - acc["credit_vnd"], 10 * MILLION))
        key_hash = hashlib.sha256(f"seed-{seed}-{i}".encode()).hexdigest()[:16]
        requests.append({
            "id": f"R-{1_000_001 + i}",
            "account_id": acc["id"],
            "requested_vnd": requested,
            "reason": rng.choice(REASONS),
            "status": pick(rng, REQUEST_STATUS),
            "idempotency_key": f"seed-{key_hash}",
            "updated_at": ts(rng, 60, SPAN_DAYS),
        })
    return accounts, orders, requests


def copy_escape(v) -> str:
    if isinstance(v, dt.datetime):
        return fmt(v)
    s = str(v)
    return s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")


def to_sql(seed: int, accounts, orders, requests) -> str:
    out = [f"-- Sinh bởi scripts/datagen.py seed={seed}. KHÔNG sửa tay.",
           "BEGIN;",
           "SET client_encoding = 'UTF8';"]
    for table, cols, rows in [
        ("crm.accounts", ["id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at"], accounts),
        ("erp.orders", ["id", "account_id", "amount_vnd", "status", "updated_at"], orders),
        ("erp.credit_requests", ["id", "account_id", "requested_vnd", "reason", "status", "idempotency_key",
                                 "updated_at"], requests),
    ]:
        out.append(f"COPY {table} ({', '.join(cols)}) FROM stdin;")
        for r in rows:
            out.append("\t".join(copy_escape(r[c]) for c in cols))
        out.append("\\.")
    out.append("COMMIT;")
    return "\n".join(out) + "\n"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=28)
    ap.add_argument("--accounts", type=int, default=200)
    ap.add_argument("--orders", type=int, default=2000)
    ap.add_argument("--requests", type=int, default=300)
    ap.add_argument("--out", default=str(ROOT / "data" / "generated" / "seed.sql"))
    a = ap.parse_args(argv)
    accounts, orders, requests = gen(a.seed, a.accounts, a.orders, a.requests)
    # tự kiểm ràng buộc trước khi ghi
    for acc in accounts:
        assert 0 <= acc["credit_vnd"] <= CAP_BY_SEGMENT[acc["segment"]] and acc["credit_vnd"] % MILLION == 0
    assert all(o["amount_vnd"] % MILLION == 0 and o["amount_vnd"] > 0 for o in orders)
    assert all(0 < r["requested_vnd"] <= 5_000 * MILLION for r in requests)
    sql = to_sql(a.seed, accounts, orders, requests)
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(sql.encode("utf-8"))
    digest = hashlib.sha256(sql.encode("utf-8")).hexdigest()
    print(f"seed={a.seed} accounts={len(accounts)} orders={len(orders)} requests={len(requests)} "
          f"sha256={digest} -> {out.relative_to(ROOT) if out.is_relative_to(ROOT) else out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
