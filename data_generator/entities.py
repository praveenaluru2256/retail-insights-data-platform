# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Generate the historical (full-load) state for every retail entity.

All generators take a numpy Generator so output is reproducible for a given seed.
Referential integrity is guaranteed: every foreign key points to an existing row.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

import numpy as np
import pandas as pd

from . import reference_data as ref
from .settings import GeneratorSettings

ONLINE_STORE_TYPE = "Online"


# --------------------------------------------------------------------------- helpers
def make_id(prefix: str, n: int, width: int) -> str:
    return f"{prefix}{n:0{width}d}"


def random_ts(rng: np.random.Generator, day: date, start_hour: int = 8, end_hour: int = 22) -> datetime:
    seconds = int(rng.integers(start_hour * 3600, end_hour * 3600))
    return datetime.combine(day, time()) + timedelta(seconds=seconds)


def random_date(rng: np.random.Generator, start: date, end: date) -> date:
    return start + timedelta(days=int(rng.integers(0, (end - start).days + 1)))


def weighted_choice(rng: np.random.Generator, pairs: list[tuple[str, float]], size=None):
    values, weights = zip(*pairs)
    p = np.array(weights, dtype=float)
    return rng.choice(values, size=size, p=p / p.sum())


def phone(rng: np.random.Generator) -> str:
    return f"({rng.integers(201, 990)}) {rng.integers(200, 999)}-{rng.integers(1000, 9999)}"


def address(rng: np.random.Generator) -> tuple[str, str, str, str, str]:
    city, state, zip3, region = ref.CITIES[int(rng.integers(len(ref.CITIES)))]
    street = f"{rng.integers(10, 9999)} {ref.STREET_NAMES[int(rng.integers(len(ref.STREET_NAMES)))]}"
    return street, city, state, f"{zip3}{rng.integers(10, 99)}", region


# --------------------------------------------------------------------------- master data
def gen_suppliers(rng: np.random.Generator, s: GeneratorSettings) -> pd.DataFrame:
    rows = []
    used: set[str] = set()
    for i in range(1, s.n_suppliers + 1):
        while True:
            name = f"{rng.choice(ref.SUPPLIER_PREFIXES)} {rng.choice(ref.SUPPLIER_SUFFIXES)}"
            if name not in used:
                used.add(name)
                break
        country = weighted_choice(rng, ref.SUPPLIER_COUNTRIES)
        city = ref.CITIES[int(rng.integers(len(ref.CITIES)))][0] if country == "USA" else None
        created = datetime.combine(random_date(rng, date(2022, 1, 1), date(2024, 12, 31)), time(9))
        rows.append({
            "supplier_id": make_id("SUP", i, 3),
            "supplier_name": name,
            "contact_email": f"sales@{name.lower().replace(' ', '')}.com",
            "phone": phone(rng),
            "country": country,
            "city": city,
            "lead_time_days": int(rng.integers(3, 45) if country != "USA" else rng.integers(2, 10)),
            "rating": round(float(rng.uniform(2.8, 5.0)), 1),
            "is_active": True,
            "created_at": created,
            "updated_at": created,
        })
    return pd.DataFrame(rows)


def gen_products(rng: np.random.Generator, s: GeneratorSettings, suppliers: pd.DataFrame) -> pd.DataFrame:
    rows = []
    categories = list(ref.CATEGORIES)
    supplier_ids = suppliers["supplier_id"].tolist()
    for i in range(1, s.n_products + 1):
        cat = categories[int(rng.integers(len(categories)))]
        subcats, brands, (lo, hi) = ref.CATEGORIES[cat]
        sub = subcats[int(rng.integers(len(subcats)))]
        brand = brands[int(rng.integers(len(brands)))]
        price = round(float(np.exp(rng.uniform(np.log(lo), np.log(hi)))), 2)
        price = float(np.floor(price) + 0.99) if price > 5 else price
        cost = round(price * float(rng.uniform(0.45, 0.7)), 2)
        launch = random_date(rng, date(2023, 1, 1), s.history_end - timedelta(days=60))
        created = datetime.combine(launch, time(7))
        rows.append({
            "product_id": make_id("P", i, 5),
            "sku": f"{cat[:3].upper()}-{sub[:3].upper()}-{i:05d}",
            "product_name": f"{brand} {rng.choice(ref.PRODUCT_ADJECTIVES)} {sub.rstrip('s')}",
            "category": cat,
            "subcategory": sub,
            "brand": brand,
            "supplier_id": supplier_ids[int(rng.integers(len(supplier_ids)))],
            "unit_cost": cost,
            "list_price": price,
            "is_active": True,
            "launch_date": launch,
            "created_at": created,
            "updated_at": created,
        })
    return pd.DataFrame(rows)


def gen_stores(rng: np.random.Generator, s: GeneratorSettings) -> pd.DataFrame:
    rows = []
    cities = rng.permutation(len(ref.CITIES))
    for i in range(1, s.n_stores + 1):
        is_online = i == s.n_stores
        city, state, zip3, region = ref.CITIES[int(cities[(i - 1) % len(cities)])]
        opened = random_date(rng, date(2012, 1, 1), date(2024, 6, 30))
        created = datetime.combine(opened, time(6))
        rows.append({
            "store_id": make_id("S", i, 3),
            "store_name": "Retail Insights Online" if is_online else f"Retail Insights {city}",
            "store_type": ONLINE_STORE_TYPE if is_online else str(rng.choice(ref.STORE_TYPES)),
            "city": None if is_online else city,
            "state": None if is_online else state,
            "zip_code": None if is_online else f"{zip3}{rng.integers(10, 99)}",
            "region": "Online" if is_online else region,
            "manager_name": f"{rng.choice(ref.FIRST_NAMES)} {rng.choice(ref.LAST_NAMES)}",
            "opened_date": opened,
            "square_feet": None if is_online else int(rng.integers(18, 120)) * 1000,
            "is_active": True,
            "created_at": created,
            "updated_at": created,
        })
    return pd.DataFrame(rows)


def new_customer(rng: np.random.Generator, n: int, signup: date, created: datetime) -> dict:
    first = str(rng.choice(ref.FIRST_NAMES))
    last = str(rng.choice(ref.LAST_NAMES))
    street, city, state, zip_code, _ = address(rng)
    row = {
        "customer_id": make_id("C", n, 6),
        "first_name": first,
        "last_name": last,
        "email": f"{first.lower()}.{last.lower()}{rng.integers(1, 999)}@{rng.choice(ref.EMAIL_DOMAINS)}",
        "phone": phone(rng),
        "gender": str(rng.choice(["F", "M", "F", "M", "X"])),
        "date_of_birth": random_date(rng, date(1950, 1, 1), date(2006, 12, 31)),
        "address_line": street,
        "city": city,
        "state": state,
        "zip_code": zip_code,
        "signup_date": signup,
        "is_active": True,
        "created_at": created,
        "updated_at": created,
    }
    # loyalty_tier was removed from the model (ADR-021). Its random draw is kept, in its original place
    # in the sequence (the keys after it use no randomness), so a seeded run still produces exactly the
    # deliveries already landed in S3, minus that column.
    weighted_choice(rng, [("Bronze", .5), ("Silver", .3), ("Gold", .15), ("Platinum", .05)])
    return row


def gen_customers(rng: np.random.Generator, s: GeneratorSettings) -> pd.DataFrame:
    rows = []
    for i in range(1, s.n_customers + 1):
        signup = random_date(rng, date(2020, 1, 1), s.history_end - timedelta(days=5))
        rows.append(new_customer(rng, i, signup, random_ts(rng, signup)))
    return pd.DataFrame(rows)


def gen_promotions(rng: np.random.Generator, s: GeneratorSettings) -> pd.DataFrame:
    rows = []
    categories = ["ALL", *ref.CATEGORIES]
    span = (s.history_end - s.history_start).days
    for i in range(1, s.n_promotions + 1):
        start = s.history_start + timedelta(days=int(span * (i - 1) / s.n_promotions) + int(rng.integers(0, 7)))
        end = min(start + timedelta(days=int(rng.integers(4, 15))), s.history_end)
        theme = ref.PROMOTION_THEMES[(i - 1) % len(ref.PROMOTION_THEMES)]
        ptype = str(weighted_choice(rng, [("PERCENT_OFF", .7), ("FLAT_OFF", .2), ("BOGO", .1)]))
        created = datetime.combine(start - timedelta(days=7), time(10))
        rows.append({
            "promotion_id": make_id("PR", i, 3),
            "promotion_name": f"{theme} {start.year}",
            "promotion_type": ptype,
            "discount_pct": {"PERCENT_OFF": int(rng.choice([10, 15, 20, 25, 30])), "FLAT_OFF": 10, "BOGO": 50}[ptype],
            "applies_to_category": str(rng.choice(categories)),
            "start_date": start,
            "end_date": end,
            "is_active": True,
            "created_at": created,
            "updated_at": created,
        })
    return pd.DataFrame(rows)


# --------------------------------------------------------------------------- transactions
def _order_day_weights(s: GeneratorSettings) -> tuple[list[date], np.ndarray]:
    days = [s.history_start + timedelta(days=d) for d in range((s.history_end - s.history_start).days + 1)]
    month_factor = {11: 1.4, 12: 1.8}
    w = np.array([month_factor.get(d.month, 1.0) * (1.25 if d.weekday() >= 5 else 1.0) for d in days])
    return days, w / w.sum()


def active_promotions(promotions: pd.DataFrame, day: date) -> pd.DataFrame:
    mask = (promotions["start_date"] <= day) & (promotions["end_date"] >= day) & promotions["is_active"]
    return promotions[mask]


def build_order(
    rng: np.random.Generator,
    s: GeneratorSettings,
    order_no: int,
    item_no_start: int,
    order_ts: datetime,
    customer_id: str,
    store_id: str,
    channel: str,
    status: str,
    products: pd.DataFrame,
    product_p: np.ndarray,
    promotions: pd.DataFrame,
) -> tuple[dict, list[dict], dict]:
    """Build one order with its lines and payment. Returns (order, items, payment)."""
    order_id = make_id("O", order_no, 7)
    promos = active_promotions(promotions, order_ts.date())
    promo = promos.iloc[int(rng.integers(len(promos)))] if len(promos) and rng.random() < 0.35 else None

    n_lines = int(rng.choice([1, 2, 3, 4, 5], p=[.35, .28, .18, .12, .07]))
    picks = rng.choice(len(products), size=n_lines, replace=False, p=product_p)
    items, subtotal, discount = [], 0.0, 0.0
    for line, idx in enumerate(picks, start=1):
        p = products.iloc[int(idx)]
        qty = int(rng.integers(1, 7 if p["category"] == "Grocery" else 4))
        unit = float(p["list_price"])
        gross = round(unit * qty, 2)
        line_disc = 0.0
        if promo is not None and promo["applies_to_category"] in ("ALL", p["category"]):
            line_disc = round(gross * promo["discount_pct"] / 100, 2)
        items.append({
            "order_item_id": make_id("OI", item_no_start + line - 1, 8),
            "order_id": order_id,
            "line_number": line,
            "product_id": p["product_id"],
            "quantity": qty,
            "unit_price": unit,
            "discount_amount": line_disc,
            "line_total": round(gross - line_disc, 2),
            "created_at": order_ts,
            "updated_at": order_ts,
        })
        subtotal += gross
        discount += line_disc

    subtotal, discount = round(subtotal, 2), round(discount, 2)
    tax = round((subtotal - discount) * s.tax_rate, 2)
    total = round(subtotal - discount + tax, 2)
    order = {
        "order_id": order_id,
        "customer_id": customer_id,
        "store_id": store_id,
        "order_ts": order_ts,
        "channel": channel,
        "order_status": status,
        "promotion_id": None if promo is None else promo["promotion_id"],
        "subtotal_amount": subtotal,
        "discount_amount": discount,
        "tax_amount": tax,
        "total_amount": total,
        "currency": "USD",
        "created_at": order_ts,
        "updated_at": order_ts,
    }

    method = str(weighted_choice(rng, ref.PAYMENT_METHODS))
    if channel != "STORE" and method == "CASH":
        method = "CARD"
    pay_status = {"CANCELLED": "REFUNDED", "PLACED": "PENDING" if method == "PAYPAL" else "COMPLETED"}.get(status, "COMPLETED")
    pay_ts = order_ts + timedelta(seconds=int(rng.integers(5, 600)))
    payment = {
        "payment_id": make_id("PAY", order_no, 7),
        "order_id": order_id,
        "payment_ts": pay_ts,
        "payment_method": method,
        "payment_status": pay_status,
        "amount": total,
        "currency": "USD",
        "created_at": pay_ts,
        "updated_at": pay_ts,
    }
    return order, items, payment


def product_popularity(rng: np.random.Generator, n: int) -> np.ndarray:
    w = 1.0 / np.arange(1, n + 1) ** 0.8
    rng.shuffle(w)
    return w / w.sum()


def gen_history_transactions(
    rng: np.random.Generator,
    s: GeneratorSettings,
    customers: pd.DataFrame,
    stores: pd.DataFrame,
    products: pd.DataFrame,
    promotions: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, np.ndarray]:
    days, day_p = _order_day_weights(s)
    order_days = sorted(rng.choice(len(days), size=s.n_history_orders, p=day_p))
    product_p = product_popularity(rng, len(products))
    cust_p = rng.pareto(1.5, len(customers)) + 0.05
    cust_p = cust_p / cust_p.sum()

    physical = stores[stores["store_type"] != ONLINE_STORE_TYPE]["store_id"].tolist()
    online_store = stores[stores["store_type"] == ONLINE_STORE_TYPE]["store_id"].iloc[0]
    signup = pd.to_datetime(customers["signup_date"]).dt.date.to_numpy()

    orders, items, payments = [], [], []
    item_no = 1
    for n, day_idx in enumerate(order_days, start=1):
        day = days[int(day_idx)]
        ts = random_ts(rng, day)
        ci = int(rng.choice(len(customers), p=cust_p))
        if signup[ci] > day:  # customer must exist before ordering
            eligible = np.flatnonzero(signup <= day)
            ci = int(rng.choice(eligible))
        online = rng.random() < 0.30
        channel = str(rng.choice(ref.CHANNELS_ONLINE)) if online else ref.CHANNELS_STORE
        store_id = online_store if online else physical[int(rng.integers(len(physical)))]

        age = (s.history_end - day).days
        if rng.random() < 0.03:
            status = "CANCELLED"
        elif not online:
            status = "COMPLETED"
        elif age > 7:
            status = "DELIVERED"
        else:
            status = "PLACED" if age <= 1 else ("SHIPPED" if age <= 4 else "DELIVERED")

        o, its, p = build_order(rng, s, n, item_no, ts, customers.iloc[ci]["customer_id"], store_id,
                                channel, status, products, product_p, promotions)
        item_no += len(its)
        orders.append(o)
        items.extend(its)
        payments.append(p)

    return pd.DataFrame(orders), pd.DataFrame(items), pd.DataFrame(payments), product_p


def make_return(rng: np.random.Generator, return_no: int, order: pd.Series, item: pd.Series,
                return_ts: datetime, status: str) -> dict:
    qty = int(rng.integers(1, int(item["quantity"]) + 1))
    refund = round(float(item["line_total"]) / int(item["quantity"]) * qty, 2)
    return {
        "return_id": make_id("R", return_no, 6),
        "order_id": order["order_id"],
        "order_item_id": item["order_item_id"],
        "product_id": item["product_id"],
        "customer_id": order["customer_id"],
        "return_ts": return_ts,
        "return_reason": str(rng.choice(ref.RETURN_REASONS)),
        "return_quantity": qty,
        "refund_amount": refund if status in ("APPROVED", "REFUNDED") else 0.0,
        "return_status": status,
        "created_at": return_ts,
        "updated_at": return_ts,
    }


def gen_history_returns(rng: np.random.Generator, s: GeneratorSettings,
                        orders: pd.DataFrame, items: pd.DataFrame) -> pd.DataFrame:
    eligible = orders[orders["order_status"].isin(["DELIVERED", "COMPLETED"])].set_index("order_id")
    cand = items[items["order_id"].isin(eligible.index)]
    picked = cand[rng.random(len(cand)) < s.return_rate]
    rows, n = [], 1
    end_dt = datetime.combine(s.history_end, time(23, 59))
    for _, it in picked.iterrows():
        order = eligible.loc[it["order_id"]].copy()
        order["order_id"] = it["order_id"]
        rts = order["order_ts"] + timedelta(days=int(rng.integers(3, 30)), hours=int(rng.integers(0, 10)))
        if rts > end_dt:
            continue
        age = (s.history_end - rts.date()).days
        status = "REQUESTED" if age < 3 else str(weighted_choice(rng, [("REFUNDED", .85), ("REJECTED", .1), ("APPROVED", .05)]))
        rows.append(make_return(rng, n, order, it, rts, status))
        n += 1
    return pd.DataFrame(rows)


def gen_inventory(rng: np.random.Generator, s: GeneratorSettings,
                  stores: pd.DataFrame, products: pd.DataFrame) -> pd.DataFrame:
    rows = []
    snap_ts = datetime.combine(s.history_end, time(23, 0))
    for st in stores["store_id"]:
        for pid in products["product_id"]:
            reorder_point = int(rng.integers(10, 40))
            rows.append({
                "store_id": st,
                "product_id": pid,
                "quantity_on_hand": int(rng.integers(0, 220)),
                "reorder_point": reorder_point,
                "reorder_quantity": int(rng.integers(5, 16)) * 10,
                "last_restock_date": s.history_end - timedelta(days=int(rng.integers(0, 30))),
                "snapshot_date": s.history_end,
                "created_at": snap_ts,
                "updated_at": snap_ts,
            })
    return pd.DataFrame(rows)
