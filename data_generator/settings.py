# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Generator settings: volumes, dates, formats and landing layout."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

SOURCE_SYSTEM = "retail_pos"   # dataset name (zip/manifest names only)

# System of record per entity = the landing folder raw/<system>/ (lower case of object_config.source_system).
ENTITY_SYSTEMS: dict[str, str] = {
    "customers": "salesforce",
    "promotions": "salesforce_mc",
    "products": "sap_s4hana",
    "suppliers": "sap_ariba",
    "stores": "workday",
    "orders": "oracle_xstore",
    "order_items": "oracle_xstore",
    "returns": "oracle_xstore",
    "payments": "adyen",
    "inventory": "manhattan_wms",
}

# File format per entity. Mixed on purpose so the ingestion framework handles all three.
ENTITY_FORMATS: dict[str, str] = {
    "customers": "csv",
    "products": "json",
    "stores": "csv",
    "suppliers": "csv",
    "promotions": "json",
    "orders": "parquet",
    "order_items": "parquet",
    "payments": "csv",
    "inventory": "csv",
    "returns": "json",
}

# Business key(s) per entity. Used by CDC simulation and documented for Bronze/Silver merges.
ENTITY_KEYS: dict[str, list[str]] = {
    "customers": ["customer_id"],
    "products": ["product_id"],
    "stores": ["store_id"],
    "suppliers": ["supplier_id"],
    "promotions": ["promotion_id"],
    "orders": ["order_id"],
    "order_items": ["order_item_id"],
    "payments": ["payment_id"],
    "inventory": ["store_id", "product_id"],
    "returns": ["return_id"],
}

# Columns added to every incremental (CDC) file.
CDC_OP_COLUMN = "cdc_op"          # I = insert, U = update, D = delete
CDC_TS_COLUMN = "cdc_ts"          # when the change happened in the source system


@dataclass(frozen=True)
class GeneratorSettings:
    seed: int = 42

    # Historical window -> one full-load file per entity dated history_end.
    history_start: date = date(2025, 1, 1)
    history_end: date = date(2025, 12, 31)

    # Daily CDC files starting the day after history_end.
    incremental_days: int = 7

    # Volumes
    n_customers: int = 2_000
    n_products: int = 300
    n_stores: int = 25            # last store is the ONLINE store
    n_suppliers: int = 40
    n_promotions: int = 24
    n_history_orders: int = 12_000

    # Daily incremental activity (min, max)
    daily_new_orders: tuple[int, int] = (40, 70)
    daily_new_customers: tuple[int, int] = (6, 14)
    daily_customer_updates: tuple[int, int] = (10, 20)

    # Rates
    return_rate: float = 0.05
    tax_rate: float = 0.0825

    # Data quality
    inject_row_issues: bool = True     # dirty rows inside valid files (handled in Silver)
    inject_bad_files: bool = True      # file-level failures (routed to error/)

    formats: dict[str, str] = field(default_factory=lambda: dict(ENTITY_FORMATS))
