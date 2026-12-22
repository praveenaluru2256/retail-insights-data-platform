"""Landing files: discovery, the 9 file-level checks, and routing of bad files to error/.

Expected layout (under FrameworkConfig.landing_root):

    raw/<source>/<object>/load_type=<full|incremental>/load_date=<YYYY-MM-DD>/<object>_<YYYYMMDD>.<ext>

A file that fails any check is moved, with its full sub-path, to

    error/<source>/<object>/load_type=.../load_date=.../<file>

and every failed check is written to metadata.error_log (FILE_VALIDATION). Valid files stay in
raw/ for the Stage load (Phase 4.3).
"""

from __future__ import annotations

import os
import re
import shutil
from dataclasses import dataclass, field
from datetime import date, datetime

from typing import TYPE_CHECKING

from .config import FrameworkConfig, ObjectConfig
from .errors import ErrorType, Severity, log_error
from .run_context import RunContext

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

FILE_NAME_PATTERN = re.compile(r"^(?P<entity>[a-z][a-z_]*)_(?P<file_date>\d+)\.(?P<ext>[A-Za-z0-9]+)$")
LOAD_TYPES = ("full", "incremental")


@dataclass(frozen=True)
class CheckFailure:
    check: int
    code: str
    message: str


@dataclass
class LandingFile:
    path: str               # absolute path
    rel_path: str           # path relative to landing_root, e.g. raw/retail_pos/customers/...
    object_name: str        # folder the file sits in
    load_type: str | None   # from load_type=<..> folder (raw text)
    load_date_text: str | None
    file_name: str
    size: int
    modified_at: datetime
    failures: list[CheckFailure] = field(default_factory=list)

    @property
    def is_valid(self) -> bool:
        return not self.failures

    @property
    def load_date(self) -> date | None:
        try:
            return date.fromisoformat(self.load_date_text) if self.load_date_text else None
        except ValueError:
            return None


def _partition_value(parts: list[str], key: str) -> str | None:
    for p in parts:
        if p.startswith(f"{key}="):
            return p.split("=", 1)[1]
    return None


def discover_files(cfg: FrameworkConfig, obj: ObjectConfig) -> list[LandingFile]:
    """All files under the object's landing folder, oldest delivery first (full before incremental)."""
    root = cfg.landing_root.rstrip("/")
    base = obj.landing_path(cfg)
    found: list[LandingFile] = []
    if not os.path.isdir(base):
        return found
    for dirpath, _, files in os.walk(base):
        for name in files:
            full = os.path.join(dirpath, name)
            rel = os.path.relpath(full, root).replace(os.sep, "/")
            parts = rel.split("/")
            st = os.stat(full)
            found.append(LandingFile(
                path=full, rel_path=rel, object_name=obj.object_name,
                load_type=_partition_value(parts, "load_type"),
                load_date_text=_partition_value(parts, "load_date"),
                file_name=name, size=st.st_size, modified_at=datetime.fromtimestamp(st.st_mtime),
            ))
    order = {"full": 0, "incremental": 1}
    return sorted(found, key=lambda f: (f.load_date_text or "", order.get(f.load_type or "", 2), f.file_name))


def _real_date(yyyymmdd: str) -> date | None:
    if len(yyyymmdd) != 8:
        return None
    try:
        return datetime.strptime(yyyymmdd, "%Y%m%d").date()
    except ValueError:
        return None


def validate_file(obj: ObjectConfig, f: LandingFile, today: date | None = None) -> list[CheckFailure]:
    """Apply the 9 file-level checks. Returns every failed check (empty list = valid)."""
    today = today or date.today()
    fails: list[CheckFailure] = []

    def fail(n: int, msg: str) -> None:
        fails.append(CheckFailure(n, f"FILE_CHECK_{n}", msg))

    m = FILE_NAME_PATTERN.match(f.file_name)
    # 1. name follows <entity>_<YYYYMMDD>.<ext>
    if not m:
        fail(1, f"File name '{f.file_name}' does not match <entity>_<YYYYMMDD>.<ext>")
    else:
        # 2. entity in the name = object folder
        if m["entity"] != obj.object_name:
            fail(2, f"Entity '{m['entity']}' in file name does not match folder '{obj.object_name}'")
        # 3. date in the name is a real calendar date
        file_date = _real_date(m["file_date"])
        if file_date is None:
            fail(3, f"'{m['file_date']}' in file name is not a valid date")
        # 4. file date = load_date folder
        elif f.load_date is not None and file_date != f.load_date:
            fail(4, f"File date {m['file_date']} does not match load_date={f.load_date_text}")
        # 7. extension = configured format
        if m["ext"] != obj.source_format:
            fail(7, f"{obj.object_name} expected as {obj.source_format}, received {m['ext']}")
    # 5. load_date folder is a valid date and not in the future
    if f.load_date is None:
        fail(5, f"load_date folder '{f.load_date_text}' is missing or not YYYY-MM-DD")
    elif f.load_date > today:
        fail(5, f"load_date {f.load_date_text} is in the future")
    # 6. load_type folder is full or incremental
    if f.load_type not in LOAD_TYPES:
        fail(6, f"load_type '{f.load_type}' must be one of {LOAD_TYPES}")
    # 8. not empty
    if f.size == 0:
        fail(8, "File is empty (0 bytes)")
    # 9. load_type fits the table's single delivery mode (FULL_SNAPSHOT tables accept only full files)
    if f.load_type in LOAD_TYPES:
        from .stage import accepts_load_type, table_delivery_mode
        try:
            if not accepts_load_type(obj, f.load_type):
                fail(9, f"load_type={f.load_type} file cannot be loaded into a "
                        f"{table_delivery_mode(obj)} table")
        except ValueError as exc:  # unsupported delivery_mode in config
            fail(9, str(exc))
    return sorted(fails, key=lambda x: x.check)


def error_path(cfg: FrameworkConfig, f: LandingFile) -> str:
    """raw/<...> -> error/<...> keeping the full sub-path."""
    sub = f.rel_path.split("/", 1)[1] if f.rel_path.startswith("raw/") else f.rel_path
    return f"{cfg.landing_root.rstrip('/')}/{cfg.error_prefix}/{sub}"


def move_to_error(cfg: FrameworkConfig, f: LandingFile) -> str:
    """Move a rejected file to error/ (overwrites an earlier copy with the same path)."""
    dest = error_path(cfg, f)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    if os.path.exists(dest):
        os.remove(dest)
    shutil.move(f.path, dest)
    return dest


@dataclass
class ValidationResult:
    object_name: str
    valid: list[LandingFile]
    rejected: list[LandingFile]
    moved: dict[str, str]  # rel_path -> error path


def validate_object_files(cfg: FrameworkConfig, obj: ObjectConfig, *, move_rejected: bool = True,
                          today: date | None = None) -> ValidationResult:
    files = discover_files(cfg, obj)
    for f in files:
        f.failures = validate_file(obj, f, today)
    valid = [f for f in files if f.is_valid]
    rejected = [f for f in files if not f.is_valid]
    moved = {f.rel_path: move_to_error(cfg, f) for f in rejected} if move_rejected else {}
    return ValidationResult(obj.object_name, valid, rejected, moved)


def log_rejected_files(spark: "SparkSession", cfg: FrameworkConfig, ctx: RunContext, obj: ObjectConfig,
                       result: ValidationResult, layer: str = "STAGE") -> int:
    """One error_log row per failed check (FILE_VALIDATION). Returns the number of rows written."""
    rows = 0
    for f in result.rejected:
        moved_to = result.moved.get(f.rel_path)
        for fail in f.failures:
            msg = fail.message + (f" | moved to {os.path.relpath(moved_to, cfg.landing_root)}" if moved_to else "")
            log_error(spark, cfg, ctx, error_type=ErrorType.FILE_VALIDATION, error_code=fail.code,
                      error_message=msg, severity=Severity.ERROR, object_id=obj.object_id,
                      object_name=obj.object_name, layer=layer, source_file=f.rel_path)
            rows += 1
    return rows


def s3_mirror_commands(cfg: FrameworkConfig, bucket: str, result: ValidationResult) -> list[str]:
    """aws CLI commands that apply the same raw/ -> error/ moves in S3 (run in CloudShell)."""
    root = cfg.landing_root.rstrip("/") + "/"
    return [f"aws s3 mv s3://{bucket}/{src} s3://{bucket}/{dst.replace(root, '', 1)}"
            for src, dst in result.moved.items()]
