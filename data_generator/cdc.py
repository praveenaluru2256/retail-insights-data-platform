# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Simulate daily source-system changes (CDC) on top of the historical state.

Each simulated day returns, per entity, the rows that changed that day with:
  cdc_op = I (insert) | U (update, full after-image) | D (delete, last known image)
  cdc_ts = when the change happened in the source system

The simulator keeps its own current state so later days build on earlier ones
(an order placed on day 1 can ship on day 2 and be delivered on day 4).
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

import numpy as np
import pandas as pd

from . import entities as ent
from . import reference_data as ref
from .settings import CDC_OP_COLUMN, CDC_TS_COLUMN, ENTITY_KEYS, GeneratorSettings


def _max_num(series: pd.Series, prefix: str) -> int:
    return int(series.str[len(prefix):].astype(int).max())


class IncrementalSimulator:
    def __init__(self, rng: np.random.Generator, settings: GeneratorSettings,
                 state: dict[str, pd.DataFrame], product_p: np.ndarray):
        self.rng = rng
        self.s = settings
        self.state = {k: v.copy() for k, v in state.items()}
        self.popularity = dict(zip(self.state["products"]["product_id"], product_p))
        self.next_id = {
            "customers": _max_num(self.state["customers"]["customer_id"], "C") + 1,
            "products": _max_num(self.state["products"]["product_id"], "P") + 1,
            "stores": _max_num(self.state["stores"]["store_id"], "S") + 1,
            "suppliers": _max_num(self.state["suppliers"]["supplier_id"], "SUP") + 1,
            "promotions": _max_num(self.state["promotions"]["promotion_id"], "PR") + 1,
            "orders": _max_num(self.state["orders"]["order_id"], "O") + 1,
            "order_items": _max_num(self.state["order_items"]["order_item_id"], "OI") + 1,
            "returns": _max_num(self.state["returns"]["return_id"], "R") + 1,
        }
        self.yesterday_new_orders: list[str] = []

    # ------------------------------------------------------------------ plumbing
    def _ts(self, day: date) -> datetime:
        return ent.random_ts(self.rng, day, 6, 23)

    @staticmethod
    def _tag(rows: list[dict] | pd.DataFrame, op: str) -> pd.DataFrame:
        df = pd.DataFrame(rows).copy()
        if df.empty:
            return df
        df[CDC_OP_COLUMN] = op
        df[CDC_TS_COLUMN] = df["updated_at"]
        return df

    def _apply(self, entity: str, changes: pd.DataFrame) -> None:
        """Apply I/U/D changes to the simulator's current state."""
        if changes.empty:
            return
        keys = ENTITY_KEYS[entity]
        cur = self.state[entity]
        base_cols = [c for c in changes.columns if c not in (CDC_OP_COLUMN, CDC_TS_COLUMN)]
        changed_keys = changes[keys].apply(tuple, axis=1)
        cur_keys = cur[keys].apply(tuple, axis=1)
        cur = cur[~cur_keys.isin(set(changed_keys))]
        keep = changes[changes[CDC_OP_COLUMN] != "D"][base_cols]
        self.state[entity] = pd.concat([cur, keep], ignore_index=True)

    # ------------------------------------------------------------------ one day
    def simulate_day(self, day: date, day_index: int) -> dict[str, pd.DataFrame]:
        out: dict[str, list[pd.DataFrame]] = {e: [] for e in ENTITY_KEYS}

        out["suppliers"].append(self._suppliers(day, day_index))
        out["stores"].append(self._stores(day, day_index))
        out["promotions"].append(self._promotions(day, day_index))
        out["products"].append(self._products(day, day_index))
        out["customers"].append(self._customers(day, day_index))
        self._commit(out, ["suppliers", "stores", "promotions", "products", "customers"])

        order_changes = self._orders(day)
        for e, df in order_changes.items():
            out[e].append(df)
        self._commit(out, ["orders", "order_items", "payments"])

        out["returns"].append(self._returns(day))
        out["inventory"].append(self._inventory(day, order_changes["orders"], order_changes["order_items"]))
        self._commit(out, ["returns", "inventory"])

        return {e: pd.concat([d for d in dfs if not d.empty], ignore_index=True) if any(not d.empty for d in dfs)
                else pd.DataFrame() for e, dfs in out.items()}

    def _commit(self, out: dict[str, list[pd.DataFrame]], entities: list[str]) -> None:
        for e in entities:
            for df in out[e]:
                self._apply(e, df)

    # ------------------------------------------------------------------ master data
    def _suppliers(self, day: date, i: int) -> pd.DataFrame:
        cur = self.state["suppliers"]
        if i == 1:  # rating review: two suppliers re-rated
            rows = cur.sample(2, random_state=int(self.rng.integers(1e9))).to_dict("records")
            ts = self._ts(day)
            for r in rows:
                r["rating"] = round(float(self.rng.uniform(2.5, 5.0)), 1)
                r["updated_at"] = ts
            return self._tag(rows, "U")
        if i == 5:  # new supplier onboarded
            n = self.next_id["suppliers"]
            self.next_id["suppliers"] += 1
            ts = self._ts(day)
            row = {
                "supplier_id": ent.make_id("SUP", n, 3), "supplier_name": "Lakeshore Fresh Distributors",
                "contact_email": "sales@lakeshorefresh.com", "phone": ent.phone(self.rng), "country": "USA",
                "city": "Chicago", "lead_time_days": 3, "rating": 4.4, "is_active": True,
                "created_at": ts, "updated_at": ts,
            }
            return self._tag([row], "I")
        return pd.DataFrame()

    def _stores(self, day: date, i: int) -> pd.DataFrame:
        cur = self.state["stores"]
        if i == 2:  # store manager change (SCD Type 1 attribute)
            row = cur[cur["store_type"] != ent.ONLINE_STORE_TYPE].iloc[[0]].to_dict("records")[0]
            row["manager_name"] = f"{self.rng.choice(ref.FIRST_NAMES)} {self.rng.choice(ref.LAST_NAMES)}"
            row["updated_at"] = self._ts(day)
            return self._tag([row], "U")
        if i == 4:  # new store opens
            n = self.next_id["stores"]
            self.next_id["stores"] += 1
            ts = self._ts(day)
            row = {
                "store_id": ent.make_id("S", n, 3), "store_name": "Retail Insights Frisco", "store_type": "Flagship",
                "city": "Frisco", "state": "TX", "zip_code": "75034", "region": "South",
                "manager_name": f"{self.rng.choice(ref.FIRST_NAMES)} {self.rng.choice(ref.LAST_NAMES)}",
                "opened_date": day, "square_feet": 95000, "is_active": True, "created_at": ts, "updated_at": ts,
            }
            return self._tag([row], "I")
        return pd.DataFrame()

    def _promotions(self, day: date, i: int) -> pd.DataFrame:
        cur = self.state["promotions"]
        if i == 0:  # New Year sale launched
            n = self.next_id["promotions"]
            self.next_id["promotions"] += 1
            ts = datetime.combine(day, time(6))
            row = {
                "promotion_id": ent.make_id("PR", n, 3), "promotion_name": f"New Year Sale {day.year}",
                "promotion_type": "PERCENT_OFF", "discount_pct": 20, "applies_to_category": "ALL",
                "start_date": day, "end_date": day + timedelta(days=6), "is_active": True,
                "created_at": ts, "updated_at": ts,
            }
            return self._tag([row], "I")
        if i == 3:  # New Year sale extended
            row = cur.sort_values("promotion_id").iloc[[-1]].to_dict("records")[0]
            row["end_date"] = row["end_date"] + timedelta(days=3)
            row["updated_at"] = self._ts(day)
            return self._tag([row], "U")
        return pd.DataFrame()

    def _products(self, day: date, i: int) -> pd.DataFrame:
        cur = self.state["products"]
        frames = []
        # New products
        new_rows = []
        suppliers = self.state["suppliers"]["supplier_id"].tolist()
        for _ in range(int(self.rng.integers(1, 3))):
            n = self.next_id["products"]
            self.next_id["products"] += 1
            cat = str(self.rng.choice(list(ref.CATEGORIES)))
            subs, brands, (lo, hi) = ref.CATEGORIES[cat]
            sub, brand = str(self.rng.choice(subs)), str(self.rng.choice(brands))
            price = float(np.floor(self.rng.uniform(lo, hi))) + 0.99
            ts = self._ts(day)
            new_rows.append({
                "product_id": ent.make_id("P", n, 5), "sku": f"{cat[:3].upper()}-{sub[:3].upper()}-{n:05d}",
                "product_name": f"{brand} New {sub.rstrip('s')}", "category": cat, "subcategory": sub,
                "brand": brand, "supplier_id": str(self.rng.choice(suppliers)),
                "unit_cost": round(price * 0.55, 2), "list_price": price, "is_active": True,
                "launch_date": day, "created_at": ts, "updated_at": ts,
            })
            self.popularity[new_rows[-1]["product_id"]] = float(np.median(list(self.popularity.values())))
        frames.append(self._tag(new_rows, "I"))

        # Price changes (SCD Type 2 candidate)
        upd = cur.sample(int(self.rng.integers(3, 6)), random_state=int(self.rng.integers(1e9))).to_dict("records")
        for r in upd:
            factor = float(self.rng.uniform(0.85, 1.15))
            r["list_price"] = round(np.floor(r["list_price"] * factor) + 0.99, 2)
            r["unit_cost"] = round(r["unit_cost"] * factor, 2)
            r["updated_at"] = self._ts(day)
        frames.append(self._tag(upd, "U"))

        # Discontinued product (hard delete in source)
        if i % 3 == 2:
            row = cur.sample(1, random_state=int(self.rng.integers(1e9))).to_dict("records")[0]
            row["updated_at"] = self._ts(day)
            frames.append(self._tag([row], "D"))
        return pd.concat([f for f in frames if not f.empty], ignore_index=True)

    def _customers(self, day: date, i: int) -> pd.DataFrame:
        cur = self.state["customers"]
        frames = []
        new_rows = []
        for _ in range(int(self.rng.integers(*self.s.daily_new_customers))):
            n = self.next_id["customers"]
            self.next_id["customers"] += 1
            new_rows.append(ent.new_customer(self.rng, n, day, self._ts(day)))
        frames.append(self._tag(new_rows, "I"))

        upd = cur.sample(int(self.rng.integers(*self.s.daily_customer_updates)),
                         random_state=int(self.rng.integers(1e9))).to_dict("records")
        for r in upd:
            # "profile": a CRM change outside the extract (only updated_at moves). It replaced the old
            # loyalty-tier upgrade (ADR-021) with the same odds, so the random stream is unchanged.
            kind = self.rng.choice(["move", "profile", "email"], p=[.4, .35, .25])
            if kind == "move":  # address change -> SCD Type 2 history in Gold
                street, city, state, zip_code, _ = ent.address(self.rng)
                r.update(address_line=street, city=city, state=state, zip_code=zip_code)
            elif kind == "profile":
                pass
            else:
                r["email"] = f"{r['first_name'].lower()}.{r['last_name'].lower()}{self.rng.integers(1000, 9999)}@{self.rng.choice(ref.EMAIL_DOMAINS)}"
            r["updated_at"] = self._ts(day)
        frames.append(self._tag(upd, "U"))

        if i % 2 == 1:  # account closed (privacy request) -> hard delete in source
            row = cur.sample(1, random_state=int(self.rng.integers(1e9))).to_dict("records")[0]
            row["updated_at"] = self._ts(day)
            frames.append(self._tag([row], "D"))
        return pd.concat([f for f in frames if not f.empty], ignore_index=True)

    # ------------------------------------------------------------------ transactions
    def _orders(self, day: date) -> dict[str, pd.DataFrame]:
        s, rng = self.s, self.rng
        customers, products = self.state["customers"], self.state["products"]
        stores, promotions = self.state["stores"], self.state["promotions"]
        p = np.array([self.popularity.get(pid, 1e-4) for pid in products["product_id"]])
        p = p / p.sum()
        physical = stores[stores["store_type"] != ent.ONLINE_STORE_TYPE]["store_id"].tolist()
        online_store = stores[stores["store_type"] == ent.ONLINE_STORE_TYPE]["store_id"].iloc[0]

        new_o, new_i, new_p = [], [], []
        for _ in range(int(rng.integers(*s.daily_new_orders))):
            n = self.next_id["orders"]
            self.next_id["orders"] += 1
            online = rng.random() < 0.30
            channel = str(rng.choice(ref.CHANNELS_ONLINE)) if online else ref.CHANNELS_STORE
            store_id = online_store if online else physical[int(rng.integers(len(physical)))]
            cust = customers.iloc[int(rng.integers(len(customers)))]["customer_id"]
            o, its, pay = ent.build_order(rng, s, n, self.next_id["order_items"], ent.random_ts(rng, day),
                                          cust, store_id, channel, "PLACED" if online else "COMPLETED",
                                          products, p, promotions)
            self.next_id["order_items"] += len(its)
            new_o.append(o)
            new_i.extend(its)
            new_p.append(pay)

        # Status progression on open online orders created before today
        orders = self.state["orders"]
        payments = self.state["payments"].set_index("order_id")
        start_of_day = datetime.combine(day, time())
        open_orders = orders[orders["order_status"].isin(["PLACED", "SHIPPED"]) & (orders["order_ts"] < start_of_day)]
        upd_o, upd_p = [], []
        for _, o in open_orders.iterrows():
            r = o.to_dict()
            roll = rng.random()
            if r["order_status"] == "PLACED" and roll < 0.05:
                r["order_status"] = "CANCELLED"
                pay = payments.loc[r["order_id"]].to_dict()
                pay.update(order_id=r["order_id"], payment_status="REFUNDED", updated_at=self._ts(day))
                upd_p.append(pay)
            elif r["order_status"] == "PLACED" and roll < 0.85:
                r["order_status"] = "SHIPPED"
            elif r["order_status"] == "SHIPPED" and roll < 0.70:
                r["order_status"] = "DELIVERED"
            else:
                continue
            r["updated_at"] = self._ts(day)
            upd_o.append(r)

        # PayPal payments still pending -> completed
        pending = self.state["payments"]
        pending = pending[(pending["payment_status"] == "PENDING") & (pending["payment_ts"] < start_of_day)]
        for _, pay in pending.iterrows():
            if pay["order_id"] in {x["order_id"] for x in upd_p}:
                continue
            r = pay.to_dict()
            r.update(payment_status="COMPLETED", updated_at=self._ts(day))
            upd_p.append(r)

        # Test / fraudulent orders from yesterday removed in the source (hard deletes)
        del_o, del_i, del_p = [], [], []
        candidates = [x for x in self.yesterday_new_orders
                      if x not in {u["order_id"] for u in upd_o}]
        for oid in rng.choice(candidates, size=min(len(candidates), int(rng.integers(1, 3))), replace=False):
            ts = self._ts(day)
            o = orders[orders["order_id"] == oid].to_dict("records")[0]
            o["updated_at"] = ts
            del_o.append(o)
            for it in self.state["order_items"][self.state["order_items"]["order_id"] == oid].to_dict("records"):
                it["updated_at"] = ts
                del_i.append(it)
            pay = self.state["payments"][self.state["payments"]["order_id"] == oid].to_dict("records")[0]
            pay["updated_at"] = ts
            del_p.append(pay)

        self.yesterday_new_orders = [o["order_id"] for o in new_o]
        concat = lambda *fs: pd.concat([f for f in fs if not f.empty], ignore_index=True)  # noqa: E731
        return {
            "orders": concat(self._tag(new_o, "I"), self._tag(upd_o, "U"), self._tag(del_o, "D")),
            "order_items": concat(self._tag(new_i, "I"), self._tag(del_i, "D")),
            "payments": concat(self._tag(new_p, "I"), self._tag(upd_p, "U"), self._tag(del_p, "D")),
        }

    def _returns(self, day: date) -> pd.DataFrame:
        rng = self.rng
        orders = self.state["orders"]
        items = self.state["order_items"]
        returns = self.state["returns"]
        start = datetime.combine(day - timedelta(days=30), time())
        eligible = orders[orders["order_status"].isin(["DELIVERED", "COMPLETED"]) & (orders["order_ts"] >= start)
                          & (orders["order_ts"] < datetime.combine(day, time()))]
        already = set(returns["order_item_id"])
        cand = items[items["order_id"].isin(eligible["order_id"]) & ~items["order_item_id"].isin(already)]
        picks = cand.sample(min(len(cand), int(rng.integers(6, 13))), random_state=int(rng.integers(1e9)))
        eligible = eligible.set_index("order_id")
        new_rows = []
        for _, it in picks.iterrows():
            n = self.next_id["returns"]
            self.next_id["returns"] += 1
            order = eligible.loc[it["order_id"]].copy()
            order["order_id"] = it["order_id"]
            new_rows.append(ent.make_return(rng, n, order, it, self._ts(day), "REQUESTED"))

        upd = []
        two_days_ago = datetime.combine(day - timedelta(days=2), time(23, 59))
        open_req = returns[(returns["return_status"] == "REQUESTED") & (returns["return_ts"] <= two_days_ago)]
        item_lookup = items.set_index("order_item_id")
        for _, r in open_req.iterrows():
            row = r.to_dict()
            if rng.random() < 0.85:
                it = item_lookup.loc[row["order_item_id"]]
                row["return_status"] = "REFUNDED"
                row["refund_amount"] = round(float(it["line_total"]) / int(it["quantity"]) * row["return_quantity"], 2)
            else:
                row["return_status"] = "REJECTED"
            row["updated_at"] = self._ts(day)
            upd.append(row)
        return pd.concat([f for f in (self._tag(new_rows, "I"), self._tag(upd, "U")) if not f.empty],
                         ignore_index=True)

    def _inventory(self, day: date, order_changes: pd.DataFrame, item_changes: pd.DataFrame) -> pd.DataFrame:
        inv = self.state["inventory"].set_index(["store_id", "product_id"])
        snap_ts = datetime.combine(day, time(23, 0))
        changed: dict[tuple[str, str], dict] = {}

        # Stock decreases for today's new orders
        if not order_changes.empty:
            new_orders = order_changes[order_changes[CDC_OP_COLUMN] == "I"][["order_id", "store_id"]]
            sold = item_changes[item_changes[CDC_OP_COLUMN] == "I"].merge(new_orders, on="order_id")
            for (store_id, product_id), qty in sold.groupby(["store_id", "product_id"])["quantity"].sum().items():
                key = (store_id, product_id)
                if key not in inv.index:
                    continue
                row = changed.get(key) or {"store_id": store_id, "product_id": product_id, **inv.loc[key].to_dict()}
                row["quantity_on_hand"] = max(int(row["quantity_on_hand"]) - int(qty), 0)
                changed[key] = row

        # Restocks for items at or below reorder point
        low = inv[inv["quantity_on_hand"] <= inv["reorder_point"]]
        for key in low.sample(frac=0.4, random_state=int(self.rng.integers(1e9))).index:
            row = changed.get(key) or {"store_id": key[0], "product_id": key[1], **inv.loc[key].to_dict()}
            row["quantity_on_hand"] = int(row["quantity_on_hand"]) + int(row["reorder_quantity"])
            row["last_restock_date"] = day
            changed[key] = row

        upd = []
        for row in changed.values():
            row.update(snapshot_date=day, updated_at=snap_ts)
            upd.append(row)
        frames = [self._tag(upd, "U")]

        # New store receives opening stock for the 60 most popular products
        stores = self.state["stores"]
        new_stores = [sid for sid in stores["store_id"] if sid not in inv.index.get_level_values(0)]
        if new_stores:
            top = sorted(self.popularity, key=self.popularity.get, reverse=True)
            active = set(self.state["products"]["product_id"])
            top = [p for p in top if p in active][:60]
            ins = [{
                "store_id": sid, "product_id": pid, "quantity_on_hand": int(self.rng.integers(40, 160)),
                "reorder_point": 25, "reorder_quantity": 100, "last_restock_date": day,
                "snapshot_date": day, "created_at": snap_ts, "updated_at": snap_ts,
            } for sid in new_stores for pid in top]
            frames.append(self._tag(ins, "I"))
        return pd.concat([f for f in frames if not f.empty], ignore_index=True)
