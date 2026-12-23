"""One-time layout migration (ADR-020): retail_pos object folders -> system-of-record folders.

    archive/retail_pos/<object>/load_type=incremental/load_date=YYYY-MM-DD/<object>_YYYYMMDD.<ext>
        -> archive/<system>/YYYY/MM/DD/<object>.<ext>
    error/retail_pos/<object>/load_type=incremental/load_date=YYYY-MM-DD/<file>
        -> error/<system>/YYYY/MM/DD/<file>          (rejected files keep their delivered name)

The delivery date of the old layout becomes the processing-date folder, so history keeps its dates.
"""

from __future__ import annotations

import re

LEGACY = re.compile(r"^(?P<area>raw|archive|error)/retail_pos/(?P<object>[a-z_]+)/load_type=[a-z]+/"
                    r"load_date=(?P<y>\d{4})-(?P<m>\d{2})-(?P<d>\d{2})/(?P<file>[^/]+)$")


def system_layout_path(rel_path: str, systems: dict[str, str]) -> str | None:
    """New path for a legacy rel_path (None if it is not in the legacy layout).

    systems: object_name -> system folder (e.g. customers -> salesforce).
    """
    m = LEGACY.match(rel_path)
    if not m or m["object"] not in systems:
        return None
    system, obj, name = systems[m["object"]], m["object"], m["file"]
    if m["area"] in ("archive", "raw"):
        valid = re.match(rf"^{re.escape(obj)}_{m['y']}{m['m']}{m['d']}\.(?P<ext>[A-Za-z0-9]+)$", name)
        if valid:
            name = f"{obj}.{valid['ext']}"
    if m["area"] == "raw":
        return f"raw/{system}/{name}"
    return f"{m['area']}/{system}/{m['y']}/{m['m']}/{m['d']}/{name}"
