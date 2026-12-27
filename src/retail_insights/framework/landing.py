"""Landing files: discovery, file-level checks, and routing of files to archive/ and error/.

Layout (identical in the S3 bucket and the Unity Catalog volume, FrameworkConfig.landing_root):

    raw/<system>/<object>.<ext>                          incoming files, e.g. raw/salesforce/customers.csv
    archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext>     loaded files, dated by processing date
    error/<system>/<YYYY>/<MM>/<DD>/<file>               rejected files, dated by processing date

<system> = the system of record in lower case (object_config.landing_subpath = raw/<system>).
File names carry no date, so a second file with the same name on the same processing date gets a
time suffix in archive/ or error/ (customers_143005.csv) - nothing is ever overwritten.

File checks (FILE_VALIDATION in metadata.execution_error, file moved to error/):
    1. the name is <object>.<ext> for an object configured for that system folder
    2. the extension is the object's configured format
    3. the file is not empty
"""

from __future__ import annotations

import os
import re
import shutil
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import TYPE_CHECKING, Iterable

from .config import FrameworkConfig, ObjectConfig
from .errors import ErrorType, Severity, log_error
from .run_context import RunContext

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

LOAD_TYPE = "incremental"          # every delivery is incremental (the first one is the baseline)
DATED = re.compile(r"/(?P<y>\d{4})/(?P<m>\d{2})/(?P<d>\d{2})/[^/]+$")
UNRECOGNISED = "unrecognised"      # object_name used in execution_error for files that match no object


@dataclass(frozen=True)
class CheckFailure:
    check: int
    code: str
    message: str


@dataclass
class LandingFile:
    path: str               # absolute path
    rel_path: str           # path relative to landing_root, e.g. raw/salesforce/customers.csv
    object_name: str        # object the file belongs to (UNRECOGNISED if none)
    system_folder: str      # e.g. salesforce
    file_name: str
    size: int
    modified_at: datetime
    failures: list[CheckFailure] = field(default_factory=list)

    @property
    def is_valid(self) -> bool:
        return not self.failures

    @property
    def area(self) -> str:
        """raw | archive | error - the top folder the file currently sits in."""
        return self.rel_path.split("/", 1)[0]

    @property
    def load_type(self) -> str:
        return LOAD_TYPE

    @property
    def load_date_text(self) -> str | None:
        """Processing date from archive|error/<system>/YYYY/MM/DD/; None for a file still in raw/."""
        m = DATED.search("/" + self.rel_path)
        return f"{m['y']}-{m['m']}-{m['d']}" if m else None

    @property
    def load_date(self) -> date | None:
        try:
            return date.fromisoformat(self.load_date_text) if self.load_date_text else None
        except ValueError:
            return None


# ---------------------------------------------------------------------------- paths
def system_folder(obj: ObjectConfig) -> str:
    """raw/<system> -> <system> (object_config.landing_subpath)."""
    return obj.landing_subpath.rstrip("/").split("/")[-1]


def _root(cfg: FrameworkConfig) -> str:
    return cfg.landing_root.rstrip("/")


def _file(cfg: FrameworkConfig, full: str, object_name: str, system: str) -> LandingFile:
    st = os.stat(full)
    return LandingFile(path=full, rel_path=os.path.relpath(full, _root(cfg)).replace(os.sep, "/"),
                       object_name=object_name, system_folder=system, file_name=os.path.basename(full),
                       size=st.st_size, modified_at=datetime.fromtimestamp(st.st_mtime))


def _stem(name: str) -> str:
    return name.split(".", 1)[0]


def dated_rel_path(cfg: FrameworkConfig, prefix: str, system: str, file_name: str, run_date: date,
                   taken: Iterable[str] = (), now: datetime | None = None) -> str:
    """<prefix>/<system>/YYYY/MM/DD/<file_name>; a time suffix is added if that path is already used."""
    taken = set(taken)
    folder = f"{prefix}/{system}/{run_date:%Y/%m/%d}"
    candidate = f"{folder}/{file_name}"
    stem, dot, ext = file_name.partition(".")
    stamp = (now or datetime.now()).strftime("%H%M%S")
    n = 0
    while candidate in taken or os.path.exists(f"{_root(cfg)}/{candidate}"):
        n += 1
        suffix = stamp if n == 1 else f"{stamp}_{n}"
        candidate = f"{folder}/{stem}_{suffix}{dot}{ext}"
    return candidate


def _move_to(cfg: FrameworkConfig, f: LandingFile, rel_dest: str) -> str:
    dest = f"{_root(cfg)}/{rel_dest}"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    if os.path.exists(dest):
        raise FileExistsError(f"Not overwriting {rel_dest}")
    shutil.move(f.path, dest)
    return dest


def move_to_archive(cfg: FrameworkConfig, f: LandingFile, rel_dest: str) -> str:
    """Move a loaded file from raw/ to its archive path (archive/<system>/YYYY/MM/DD/...)."""
    return _move_to(cfg, f, rel_dest)


def move_to_error(cfg: FrameworkConfig, f: LandingFile, run_date: date | None = None,
                  taken: Iterable[str] = ()) -> str:
    """Move a rejected file to error/<system>/YYYY/MM/DD/<file> (never overwrites)."""
    rel = dated_rel_path(cfg, cfg.error_prefix, f.system_folder, f.file_name, run_date or date.today(), taken)
    return _move_to(cfg, f, rel)


# ---------------------------------------------------------------------------- discovery
def delivery_order(files: list[LandingFile]) -> list[LandingFile]:
    """Archived files by processing date (oldest first), then files waiting in raw/ (newest)."""
    return sorted(files, key=lambda f: (f.load_date_text or "9999-99-99", f.rel_path))


def discover_files(cfg: FrameworkConfig, obj: ObjectConfig) -> list[LandingFile]:
    """Files waiting in raw/<system>/ for this object: <object>.<anything> directly in the folder."""
    base = f"{_root(cfg)}/{obj.landing_subpath.strip('/')}"
    if not os.path.isdir(base):
        return []
    return sorted((_file(cfg, os.path.join(base, n), obj.object_name, system_folder(obj))
                   for n in os.listdir(base)
                   if os.path.isfile(os.path.join(base, n)) and _stem(n) == obj.object_name),
                  key=lambda f: f.file_name)


def discover_unrecognised_files(cfg: FrameworkConfig, objects: list[ObjectConfig]) -> list[LandingFile]:
    """Files in raw/ that belong to no configured object (unknown name, sub-folder or system folder)."""
    known: dict[str, set[str]] = {}
    for o in objects:
        known.setdefault(system_folder(o), set()).add(o.object_name)
    raw = f"{_root(cfg)}/raw"
    found: list[LandingFile] = []
    if not os.path.isdir(raw):
        return found
    for dirpath, _, names in os.walk(raw):
        for n in names:
            full = os.path.join(dirpath, n)
            parts = os.path.relpath(full, raw).replace(os.sep, "/").split("/")
            system = parts[0] if len(parts) > 1 else "_root"
            direct = len(parts) == 2
            if not (direct and _stem(n) in known.get(system, set())):
                found.append(_file(cfg, full, UNRECOGNISED, system))
    return sorted(found, key=lambda f: f.rel_path)


def discover_archived_files(cfg: FrameworkConfig, obj: ObjectConfig) -> list[LandingFile]:
    """Loaded files of this object in archive/<system>/YYYY/MM/DD/ (used to rebuild a stage table)."""
    base = f"{_root(cfg)}/{cfg.archive_prefix}/{system_folder(obj)}"
    pattern = re.compile(rf"^{re.escape(obj.object_name)}(_\d{{6}}(_\d+)?)?\.{re.escape(obj.source_format)}$")
    found: list[LandingFile] = []
    if os.path.isdir(base):
        for dirpath, _, names in os.walk(base):
            for n in names:
                f = _file(cfg, os.path.join(dirpath, n), obj.object_name, system_folder(obj))
                if pattern.match(n) and f.load_date_text:
                    found.append(f)
    return delivery_order(found)


# ---------------------------------------------------------------------------- checks
def validate_file(obj: ObjectConfig, f: LandingFile) -> list[CheckFailure]:
    """File checks for a file found under raw/<system>/ for this object. Empty list = valid."""
    fails: list[CheckFailure] = []

    def fail(n: int, msg: str) -> None:
        fails.append(CheckFailure(n, f"FILE_CHECK_{n}", msg))

    stem, _, ext = f.file_name.partition(".")
    expected = f"{obj.object_name}.{obj.source_format}"
    # 1. name is <object>.<ext> (no date, prefix or extra parts)
    if stem != obj.object_name or not ext or "." in ext:
        fail(1, f"File name '{f.file_name}' is not {expected}")
    # 2. extension = configured format
    if ext != obj.source_format:
        fail(2, f"{obj.object_name} expected as .{obj.source_format}, received '{f.file_name}'")
    # 3. not empty
    if f.size == 0:
        fail(3, "File is empty (0 bytes)")
    return fails


def unrecognised_failure(f: LandingFile, objects: list[ObjectConfig]) -> CheckFailure:
    names = sorted(f"{o.object_name}.{o.source_format}" for o in objects if system_folder(o) == f.system_folder)
    where = f"raw/{f.system_folder}/" if f.system_folder != "_root" else "raw/"
    hint = f" (expected one of: {', '.join(names)})" if names else " (no objects configured for this folder)"
    return CheckFailure(1, "FILE_CHECK_1", f"'{f.rel_path}' is not <object>.<ext> for an object configured "
                                          f"under {where}{hint}")


@dataclass
class ValidationResult:
    object_name: str
    valid: list[LandingFile]
    rejected: list[LandingFile]
    moved: dict[str, str]  # rel_path -> absolute error path


def validate_object_files(cfg: FrameworkConfig, obj: ObjectConfig, *, move_rejected: bool = True,
                          run_date: date | None = None) -> ValidationResult:
    files = discover_files(cfg, obj)
    for f in files:
        f.failures = validate_file(obj, f)
    valid = [f for f in files if f.is_valid]
    rejected = [f for f in files if not f.is_valid]
    moved: dict[str, str] = {}
    if move_rejected:
        for f in rejected:
            moved[f.rel_path] = move_to_error(cfg, f, run_date)
    return ValidationResult(obj.object_name, valid, rejected, moved)


def validate_unrecognised_files(cfg: FrameworkConfig, objects: list[ObjectConfig], *, move_rejected: bool = True,
                                run_date: date | None = None) -> ValidationResult:
    """Files in raw/ that match no configured object -> error/<system>/YYYY/MM/DD/."""
    files = discover_unrecognised_files(cfg, objects)
    for f in files:
        f.failures = [unrecognised_failure(f, objects)]
    moved = {f.rel_path: move_to_error(cfg, f, run_date) for f in files} if move_rejected else {}
    return ValidationResult(UNRECOGNISED, [], files, moved)


def log_rejected_files(spark: "SparkSession", cfg: FrameworkConfig, ctx: RunContext, obj: ObjectConfig | None,
                       result: ValidationResult, layer: str = "STAGE") -> int:
    """One execution_error row per failed check (FILE_VALIDATION). Returns the number of rows written."""
    rows = 0
    for f in result.rejected:
        moved_to = result.moved.get(f.rel_path)
        for fail in f.failures:
            msg = fail.message + (f" | moved to {os.path.relpath(moved_to, cfg.landing_root)}" if moved_to else "")
            log_error(spark, cfg, ctx, error_type=ErrorType.FILE_VALIDATION, error_code=fail.code,
                      error_message=msg, severity=Severity.ERROR,
                      object_id=obj.object_id if obj else None,
                      object_name=obj.object_name if obj else UNRECOGNISED, layer=layer, source_file=f.rel_path)
            rows += 1
    return rows


def s3_move_commands(cfg: FrameworkConfig, bucket: str, moved: dict[str, str]) -> list[str]:
    """aws CLI commands that apply the same moves in S3. moved: rel_path -> absolute or relative dest."""
    root = _root(cfg) + "/"
    return [f"aws s3 mv s3://{bucket}/{src} s3://{bucket}/{dst.replace(root, '', 1)}"
            for src, dst in moved.items()]


def s3_mirror_commands(cfg: FrameworkConfig, bucket: str, result: ValidationResult) -> list[str]:
    """aws CLI commands that apply the same raw/ -> error/ moves in S3."""
    return s3_move_commands(cfg, bucket, result.moved)
