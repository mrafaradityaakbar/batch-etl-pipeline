"""Simulated e-commerce source system.

Every batch date produces the same export (the RNG is seeded from the date),
so re-running a day yields byte-identical files. That is what lets the
pipeline prove idempotency: same input, same warehouse state.

Each daily export contains:
  - customers.csv / products.csv : full master snapshot (small, stable)
  - orders.csv      : new orders of the day + status updates for orders
                      placed in the previous 3 days (late-arriving changes)
  - order_items.csv : line items of the new orders
A small share of rows is deliberately dirty (nulls, negative quantities,
bad timestamps, unknown statuses, duplicates) so the transform step has
something real to reject.
"""

from __future__ import annotations

import csv
import os
import random
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path

CITIES = ["Jakarta", "Bandung", "Surabaya", "Medan", "Semarang", "Makassar",
          "Yogyakarta", "Denpasar", "Palembang", "Tangerang"]
CATEGORIES = {
    "Electronics": (150_000, 9_000_000),
    "Fashion": (40_000, 800_000),
    "Home & Living": (25_000, 2_500_000),
    "Beauty": (20_000, 600_000),
    "Sports": (50_000, 3_000_000),
    "Books": (30_000, 300_000),
}
PAYMENT_METHODS = ["bank_transfer", "e_wallet", "credit_card", "cod", "paylater"]
STATUS_FLOW = ["created", "paid", "shipped", "delivered"]

N_CUSTOMERS = 2_000
N_PRODUCTS = 300
DIRTY_RATE = 0.02

ORDER_COLS = ["order_id", "customer_id", "order_ts", "status", "payment_method",
              "city", "updated_at"]
ITEM_COLS = ["order_id", "line_no", "product_id", "quantity", "unit_price"]
CUSTOMER_COLS = ["customer_id", "full_name", "email", "city", "signup_date"]
PRODUCT_COLS = ["product_id", "product_name", "category", "list_price"]


@dataclass
class DailyExport:
    batch_date: date
    customers: list[dict]
    products: list[dict]
    orders: list[dict]
    order_items: list[dict]


def _rng(*parts) -> random.Random:
    return random.Random("|".join(str(p) for p in parts))


def _customers() -> list[dict]:
    rng = _rng("customers")
    first = ["Andi", "Budi", "Citra", "Dewi", "Eka", "Fajar", "Gita", "Hadi",
             "Indah", "Joko", "Kurnia", "Lestari", "Made", "Nur", "Putri", "Rizky"]
    last = ["Saputra", "Wijaya", "Pratama", "Santoso", "Hidayat", "Kusuma",
            "Siregar", "Nasution", "Gunawan", "Halim"]
    rows = []
    for i in range(1, N_CUSTOMERS + 1):
        given, family = rng.choice(first), rng.choice(last)
        rows.append({
            "customer_id": f"CUS-{i:05d}",
            "full_name": f"{given} {family}",
            "email": f"{given.lower()}.{family.lower()}{i}@example.com",
            "city": rng.choice(CITIES),
            "signup_date": (date(2023, 1, 1) + timedelta(days=rng.randint(0, 1300))).isoformat(),
        })
    return rows


def _products() -> list[dict]:
    rng = _rng("products")
    rows = []
    for i in range(1, N_PRODUCTS + 1):
        cat = rng.choice(list(CATEGORIES))
        lo, hi = CATEGORIES[cat]
        rows.append({
            "product_id": f"PRD-{i:04d}",
            "product_name": f"{cat} item {i}",
            "category": cat,
            "list_price": round(rng.uniform(lo, hi), -2),
        })
    return rows


def _base_orders(day: date, products: list[dict]) -> tuple[list[dict], list[dict]]:
    """Orders created on `day`, in their initial state. Deterministic per day."""
    rng = _rng("orders", day.isoformat())
    weekend_boost = 1.3 if day.weekday() >= 5 else 1.0
    n_orders = int(rng.randint(250, 400) * weekend_boost)
    orders, items = [], []
    for n in range(1, n_orders + 1):
        oid = f"ORD-{day:%Y%m%d}-{n:05d}"
        ts = datetime.combine(day, time()) + timedelta(seconds=rng.randint(0, 86_399))
        orders.append({
            "order_id": oid,
            "customer_id": f"CUS-{rng.randint(1, N_CUSTOMERS):05d}",
            "order_ts": ts.isoformat(sep=" "),
            "status": rng.choice(["created", "paid", "paid", "paid"]),
            "payment_method": rng.choice(PAYMENT_METHODS),
            "city": rng.choice(CITIES),
            "updated_at": ts.isoformat(sep=" "),
        })
        for line in range(1, rng.randint(1, 4) + 1):
            p = rng.choice(products)
            items.append({
                "order_id": oid,
                "line_no": line,
                "product_id": p["product_id"],
                "quantity": rng.randint(1, 3),
                "unit_price": round(float(p["list_price"]) * rng.uniform(0.85, 1.0), -2),
            })
    return orders, items


def _status_updates(day: date, products: list[dict]) -> list[dict]:
    """Orders from the previous 3 days that moved forward in the status flow today."""
    rng = _rng("updates", day.isoformat())
    updates = []
    for lag in (1, 2, 3):
        prev = day - timedelta(days=lag)
        prev_orders, _ = _base_orders(prev, products)
        for o in rng.sample(prev_orders, k=len(prev_orders) // 4):
            new_status = STATUS_FLOW[min(lag + 1, len(STATUS_FLOW) - 1)]
            ts = datetime.combine(day, time()) + timedelta(seconds=rng.randint(0, 86_399))
            updates.append({**o, "status": new_status, "updated_at": ts.isoformat(sep=" ")})
    return updates


def _make_dirty(day: date, orders: list[dict], items: list[dict]) -> None:
    rng = _rng("dirty", day.isoformat())
    for o in rng.sample(orders, k=max(1, int(len(orders) * DIRTY_RATE))):
        problem = rng.choice(["null_customer", "bad_ts", "bad_status"])
        if problem == "null_customer":
            o["customer_id"] = ""
        elif problem == "bad_ts":
            o["order_ts"] = "31/02/2026 25:61"
        else:
            o["status"] = "unknown"
    for it in rng.sample(items, k=max(1, int(len(items) * DIRTY_RATE))):
        it["quantity"] = -abs(int(it["quantity"]))
    # exact duplicates, as produced by a source that retries its export
    orders.extend(dict(o) for o in rng.sample(orders, k=3))


def build_export(day: date) -> DailyExport:
    products = _products()
    orders, items = _base_orders(day, products)
    orders += _status_updates(day, products)
    _make_dirty(day, orders, items)
    return DailyExport(day, _customers(), products, orders, items)


def _write_csv(path: Path, cols: list[str], rows: list[dict]) -> None:
    tmp = path.with_suffix(".csv.tmp")
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)
    os.replace(tmp, path)  # atomic: a half-written file is never visible


def write_export(day: date, landing_dir: str | Path) -> dict[str, int]:
    """Write the day's export to <landing_dir>/dt=YYYY-MM-DD/. Returns row counts."""
    exp = build_export(day)
    out = Path(landing_dir) / f"dt={day.isoformat()}"
    out.mkdir(parents=True, exist_ok=True)
    tables = {
        "customers": (CUSTOMER_COLS, exp.customers),
        "products": (PRODUCT_COLS, exp.products),
        "orders": (ORDER_COLS, exp.orders),
        "order_items": (ITEM_COLS, exp.order_items),
    }
    for name, (cols, rows) in tables.items():
        _write_csv(out / f"{name}.csv", cols, rows)
    return {name: len(rows) for name, (_, rows) in tables.items()}
