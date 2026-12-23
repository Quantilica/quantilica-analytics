"""Writers, conformance checker and readers for the Hive-partitioned lake.

The layout contract lives in :mod:`quantilica.core.lake`; this module holds
the pieces that need heavy dependencies:

* :class:`LakeWriter` converts a raw file into ``<file_key>[-NNN].parquet``
  inside its Hive partition, with two engines: DuckDB (streaming CSV/TXT,
  ZIP and 7z, any encoding) and Polars (DataFrame/LazyFrame).
  With a typed column contract (:meth:`DataContract.from_toml`) both engines write
  the same typed Parquet (:mod:`quantilica.analytics.lake_tipos`), through the
  single set of Parquet options of :mod:`quantilica.analytics.lake_parquet`.
* :func:`check_dataset` verifies a dataset against the contract, including
  that DuckDB, Polars and PyArrow read the same rows and partition types.
* :func:`scan_dataset` and :func:`duckdb_view_sql` read a dataset back.
"""

from __future__ import annotations

import atexit
import codecs
import contextlib
import errno
import fnmatch
import gzip
import json
import logging
import math
import os
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import zipfile
from collections.abc import (
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import AbstractContextManager, ExitStack
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path, PurePosixPath
from typing import Any, Literal, cast

import polars as pl
import pyarrow as pa
import pyarrow.dataset as pa_ds
import pyarrow.parquet as pq
from quantilica.core.lake import (
    DESCRIPTOR_FILENAME,
    HIVE_DEFAULT_PARTITION,
    LAYOUT_VERSION,
    DatasetDescriptor,
    file_key,
    partition_dir,
    partition_types_for,
)
from quantilica.core.lake import dataset_lock as _core_dataset_lock
from quantilica.core.manifests import read_manifest_sidecar, trusted_sha256

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake_nomes import RESERVADOS
from quantilica.analytics.lake_parquet import (
    parquet_options,
    plain_schema,
    plain_table,
    write_polars_parquet,
)
from quantilica.analytics.schema import CODE_CLEANINGS, DataContract, Field
from quantilica.analytics.writer import manifest_to_metadata

try:
    __version__ = version("quantilica-analytics")
except PackageNotFoundError:  # pragma: no cover - source checkout without install
    __version__ = "0.0.0"

logger = logging.getLogger("quantilica.analytics.lake")


def sha256_file(path: str | os.PathLike[str]) -> str:
    """SHA-256 of a raw file, reusing the digest of its sidecar when it is trusted.

    Every write path of :class:`LakeWriter` hashes its raw input through this
    module-level name, which delegates to
    :func:`quantilica.core.manifests.trusted_sha256`: with a valid
    ``<file>.manifest.json`` whose size and mtime agree with the file, the bytes
    are not read (they may live on a network mount, where reading them on every
    build means downloading the source again). It stays a plain function of this
    module, looked up at call time, so that callers can still replace
    ``quantilica.analytics.lake.sha256_file`` to count or cache hashes; the
    audit (``lake_audit``) keeps its own, always-reading hash.
    """
    return trusted_sha256(path)


TMP_DIRNAME = ".tmp"
TMP_SUFFIX = ".tmp"
TEXT_SUFFIXES = frozenset({".csv", ".txt"})
# Suffixes of package members that are known not to be data (documentation,
# office files, images, web pages). Used only when no member has a text suffix.
NON_DATA_SUFFIXES = frozenset(
    {
        ".pdf", ".doc", ".docx", ".odt", ".rtf", ".xls", ".xlsx", ".xlsm",
        ".ods", ".ppt", ".pptx", ".odp", ".htm", ".html", ".xml", ".md",
        ".png", ".jpg", ".jpeg", ".gif", ".bmp", ".tif", ".tiff", ".svg",
        ".ico", ".db", ".ini", ".lnk", ".log", ".sas", ".sps", ".dta", ".sav",
        ".zip", ".7z", ".rar", ".gz", ".json", ".dbf", ".dbc", ".parquet", ".sql",
        ".md5", ".sha1", ".sha256", ".sig", ".do", ".r", ".py", ".yaml", ".yml",
        ".exe", ".dll", ".bat", ".sh",
    }
)  # fmt: skip
# Member names that are documentation, with or without a suffix (``LEIA-ME``,
# ``leiame.docx``, ``README``, ``Licença``, ``layout_campos``, ``Dicionario``).
_NON_DATA_NAME = re.compile(
    r"^(leia[-_ ]?me|read[-_ ]?me|licen[sc]|layout|dicion[aá]rio)"
)
# Diretório opcional para a extração de ZIP/7z e o temporário do DuckDB. Sem ele,
# ambos ficam no staging do dataset, no mesmo disco do lake.
LAKE_SCRATCH_ENV = "QUANTILICA_LAKE_SCRATCH"
_LATIN1 = frozenset({"latin-1", "latin1", "iso-8859-1", "iso8859-1", "l1"})

#: Above this column count, DuckDB 2.x hits a severe stall in
#: ``COPY (SELECT * FROM read_csv(...)) TO ... (FORMAT PARQUET)`` (measured cliff
#: between 1,000 and 2,000 columns on 50k rows; hours and gigabytes of temp spill
#: on ``censo-escolar`` 2004-2006 with 3,260-3,808 columns). Single-file CSVs
#: (untyped or with a typed TOML contract) at or above this threshold are read
#: and written through Polars instead.
_WIDE_CSV_COLUMNS = 1_000
_WIDE_CSV_BLOCK_BYTES = 16 << 20
_WIDE_ROW_GROUP_ROWS = 32_768


def _transcode_skip_header_latin1(src: Path, dst: Path, *, skip_lines: int) -> None:
    """Stream-transcode a Latin-1 CSV to UTF-8, dropping ``skip_lines`` lines."""
    with src.open("rb") as fin, dst.open("wb") as fout:
        for _ in range(skip_lines):
            if not fin.readline():
                break
        while chunk := fin.read(4 << 20):
            fout.write(chunk.decode("latin-1").encode("utf-8"))


def _rewrite_parquet_metadata(path: Path, meta: dict[str, str]) -> None:
    """Stream-rewrite Parquet file metadata without loading the table into RAM."""
    options = parquet_options()
    source = pq.ParquetFile(path)
    target = plain_schema(source.schema_arrow).with_metadata(
        {k.encode(): v.encode() for k, v in meta.items()}
    )
    tmp = path.with_name(path.name + ".meta")
    try:
        with pq.ParquetWriter(tmp, target, **options.pyarrow()) as writer:
            for batch in source.iter_batches(batch_size=options.row_group_size):
                writer.write_table(
                    pa.Table.from_batches([batch]).cast(target),
                    row_group_size=options.row_group_size,
                )
        source.close()
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _arrow_batch_resolve_partitions(
    table: pa.Table,
    partitions: Mapping[str, Any],
    types: Mapping[str, str],
    *,
    force_keep: set[str],
    label: str,
) -> tuple[pa.Table, list[_PartitionClash]]:
    """Resolve partition clashes on a PyArrow batch without going through Polars."""
    keys = list(types)
    names = table.column_names
    clashes = _partition_clashes(names, keys)
    if not clashes:
        return table, []
    differing: dict[str, int] = {}
    for column, key in clashes:
        if column != key:
            continue
        want = partitions.get(key)
        kind = _partition_kind(types[key])
        series = pl.from_arrow(table.column(column))
        assert isinstance(series, pl.Series)
        n_diff = int(
            pl.DataFrame({column: series})
            .select(_polars_mismatch(column, series.dtype, kind, want).sum())
            .item()
            or 0
        )
        differing[column] = n_diff
    plan_diff = {
        col: (max(n, 1) if col in force_keep else n) for col, n in differing.items()
    }
    plan = [
        _PartitionClash(p.column, p.key, p.rename, differing.get(p.column, p.differing))
        for p in _plan_clashes(clashes, plan_diff, [*names, *keys])
    ]
    keep_names = [
        c for c in names if not any(p.column == c and p.rename is None for p in plan)
    ]
    renames = {p.column: p.rename for p in plan if p.rename is not None}
    out = table.select(keep_names)
    if renames:
        out = out.rename_columns([renames.get(c, c) for c in out.column_names])
    _log_clashes(label, plan)
    return out, plan


def _polars_csv_encoding(encoding: str) -> str | None:
    """Polars ``read_csv`` encoding name for encodings with exact parity."""
    norm = encoding.lower()
    if norm in {"utf-8", "utf8"}:
        return "utf8"
    if norm in _LATIN1:
        return "latin1"
    return None


def _read_csv_header(
    path: Path,
    *,
    separator: str,
    encoding: str,
    skip: int,
    quote: str,
) -> list[str] | None:
    """Read raw header names at line ``skip`` without letting Polars rename dups."""
    import csv

    py_enc = "utf-8" if encoding == "utf8" else "latin-1"
    try:
        with path.open("r", encoding=py_enc, newline="") as fh:
            line = ""
            for _ in range(skip + 1):
                line = fh.readline()
                if not line:
                    return None
    except (OSError, UnicodeDecodeError):
        return None
    if encoding == "utf8" and line.startswith("\ufeff"):
        line = line[1:]
    parsed = next(csv.reader([line], delimiter=separator, quotechar=quote), None)
    return parsed if parsed else None


_C1_BYTES = re.compile(rb"[\x80-\x9f]")

META_ORIGIN_SHA = "quantilica.origin_sha256"
META_LAYOUT = "quantilica.lake.layout_version"
META_CONTRACT_ID = "quantilica.contract.id"
META_CONTRACT_VERSION = "quantilica.contract.version"
META_CAST_NULLS = "quantilica.cast_nulls"
# Same values as ``quantilica.core.lake.SCHEMA_VERSION`` / ``META_SCHEMA_VERSION``
# (declared here so as not to depend on a newer core): 2 marks a Parquet written
# from a typed contract (typed columns, conformed names).
SCHEMA_VERSION = 2
META_SCHEMA_VERSION = "quantilica.schema_version"
# JSON list of the columns a typed contract declares and the source lacked.
META_MISSING_COLUMNS = "quantilica.missing_columns"
# ``{column: {"falhas": n, "tentados": m, "limite": f}}``: what ``cast_nulls`` lacks
# for the audit (the values tried are the denominator, the limit is the contract's).
META_CAST_REPORT = "quantilica.cast_report"
# SHA-256 of the typed contract's TOML: a contract edited without a new
# ``contract_version`` still reconverts.
META_CONTRACT_SHA256 = "quantilica.contract.sha256"
META_FILE_KEY = "quantilica.file_key"
META_CONVERTED_AT = "quantilica.converted_at"
# Grouped files (one Parquet per partition holding several raw files): the
# footer maps each member's file key to its provenance, and every row carries
# the member's file key in ORIGIN_COLUMN.
META_MEMBERS = "quantilica.members"
META_MEMBER_COLUMNS = "quantilica.member_columns"
# The month of a member that has no ``mes`` column: the ``period`` field of its
# ``quantilica.members`` entry (``"YYYY-MM"``, see :class:`GroupMember`), read by
# ``quantilica.core.lake_profile`` for the monthly profile. The footer key holds
# the format version (declared here so as not to depend on a newer core; it is the
# core's ``META_MEMBER_PERIOD`` / ``MEMBER_PERIOD_VERSION``). Written only when some
# member has a period. Only a reader that knows the key (a ``quantilica-core`` that
# reads ``member_period``) refuses a higher version; an older core ignores the key
# and the ``period`` fields and reads a group of monthly members as an annual
# profile, without a word. Raise the core floor before writing periods.
META_MEMBER_PERIOD = "quantilica.member_period"
MEMBER_PERIOD_VERSION = 1
ENTRY_PERIOD = "period"
# Every output a raw file produces in the dataset (one Parquet per year, say),
# declared by the converter before it writes the first one: a JSON list of
# ``"<hive partition>/<file key>"`` (see :func:`output_id`). For a grouped file the
# list is the ``outputs`` field of the member's ``quantilica.members`` entry.
META_ORIGIN_OUTPUTS = "quantilica.origin_outputs"
# Comparable revision of the converter's output layout (an integer the converter
# raises when it changes what it writes), recorded only when the converter
# declares one (``LakeWriter(converter_revision=...)``). Absent means 0. Per
# member of a grouped file it is the ``converter_revision`` field of the entry.
META_CONVERTER_REVISION = "quantilica.converter_revision"
# Opt-in for the skip decision: when truthy, an output recorded with an older
# ``converter_revision`` than the writer's is reconverted. How ``lake build`` and
# a converter ``convert`` command hand the choice to a writer they do not create.
IF_CONVERTER_OLDER_ENV = "QUANTILICA_IF_CONVERTER_OLDER"
ORIGIN_COLUMN = "_origem"
# Metadata that every Parquet in the lake must carry.
REQUIRED_METADATA = (
    META_LAYOUT,
    "quantilica.source_id",
    "quantilica.dataset_id",
    META_FILE_KEY,
    META_CONVERTED_AT,
)

_DATE_IN_NAME = re.compile(r"@[0-9T]+")
_PART_NAME = re.compile(r"^(?P<key>.+?)(?:-(?P<part>\d{3}))?\.parquet$")
_PARTITION_DIR = re.compile(r"^(?P<key>[a-z][a-z0-9_]*)=(?P<value>[0-9A-Za-z._-]+)$")
_DUCKDB_PART_FILE = re.compile(r"(\d+)")


class LakeError(RuntimeError):
    """A raw file cannot be converted, or a dataset violates the contract."""


_LOCKS_HELD = threading.local()


@contextlib.contextmanager
def dataset_lock(
    dataset_dir: str | os.PathLike[str],
    *,
    blocking: bool = True,
    timeout: float | None = None,
) -> Iterator[None]:
    """:func:`quantilica.core.lake.dataset_lock`, reentrant within a thread.

    The core lock is a ``flock`` on a file the lock opens itself, so a thread that
    asks again for the lock it already holds would wait for itself forever. Here a
    second ``with dataset_lock(d)`` for the same folder in the thread that holds it
    just runs inside the first one (the outermost block releases). Other threads
    and other processes still wait, as ever.

    Only locks taken through *this* function are known: a caller that holds the
    core ``dataset_lock`` of the folder and then calls a method of
    :class:`LakeWriter` that takes the lock (every write, :meth:`~LakeWriter.
    prune_outputs`) blocks on its own lock. Take this one instead, or pass
    ``timeout``.

    ``timeout`` (seconds, ``None`` waits for ever, the default) bounds the wait of
    a blocking call: when it runs out a :class:`LakeError` says who is probably
    holding the lock. It has no effect with ``blocking=False`` (a held lock
    raises ``BlockingIOError`` at once).
    """
    key = os.path.realpath(dataset_dir)
    held: dict[str, int] | None = getattr(_LOCKS_HELD, "paths", None)
    if held is None:
        held = _LOCKS_HELD.paths = {}
    if key in held:
        held[key] += 1
        try:
            yield
        finally:
            held[key] -= 1
        return
    with ExitStack() as stack:
        if blocking and timeout is not None:
            deadline = time.monotonic() + timeout
            while True:
                try:
                    stack.enter_context(
                        _core_dataset_lock(Path(dataset_dir), blocking=False)
                    )
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise LakeError(
                            f"{dataset_dir}: the dataset lock was not released in "
                            f"{timeout:g} s; another process holds it, or this "
                            "thread does through quantilica.core.lake.dataset_lock "
                            "(not reentrant: use quantilica.analytics.lake."
                            "dataset_lock, or call this outside that block)"
                        ) from None
                    time.sleep(0.05)
        else:
            stack.enter_context(
                _core_dataset_lock(Path(dataset_dir), blocking=blocking)
            )
        held[key] = 1
        try:
            yield
        finally:
            del held[key]


def _first_value(cursor: Any) -> Any:
    """First column of the single row a DuckDB scalar query returns."""
    row = cursor.fetchone()
    if row is None:
        raise LakeError("DuckDB returned no row for a scalar query")
    return row[0]


def _duckdb_part_number(part: Path) -> int:
    """Numeric index in the name of a part file written by DuckDB."""
    match = _DUCKDB_PART_FILE.search(part.stem)
    if match is None:
        raise LakeError(f"{part.name}: no part number in the file name")
    return int(match.group(1))


@dataclass
class LakeWriteResult:
    """Outcome of a :class:`LakeWriter` call.

    ``status`` is ``"converted"`` or ``"skipped"`` (origin already in the
    lake). ``rows`` is 0 for skipped files, ``outputs`` lists the existing
    parts in that case. ``cast_nulls`` counts, per typed column, the values
    that ``TRY_CAST`` turned into null.
    """

    source_file: Path | None
    outputs: list[Path]
    status: str
    rows: int = 0
    cast_nulls: dict[str, int] = field(default_factory=dict)

    @property
    def output(self) -> Path:
        return self.outputs[0]


@dataclass(frozen=True)
class PrunedOutput:
    """One Parquet that :meth:`LakeWriter.prune_outputs` selected.

    ``origins`` are the names of the raw files the Parquet cites (a grouped file
    cites one per member); ``removed`` is ``False`` for a dry run.
    """

    path: Path
    origins: tuple[str, ...]
    removed: bool = False


@dataclass(frozen=True)
class DuckSource:
    """Rows of a DuckDB ``SELECT``, for :class:`GroupMember` (read in streaming).

    The query runs on the writer's DuckDB connection (its memory limit, thread
    count and temporary directory), so it can read the raw file itself:
    ``DuckSource("SELECT * FROM read_csv('/raw/a.csv', all_varchar=true)")``.
    """

    sql: str


MemberData = pl.DataFrame | pl.LazyFrame | Path | DuckSource


@dataclass(frozen=True)
class GroupMember:
    """One raw file (or one ZIP member) of a group for :meth:`LakeWriter.write_group`.

    Attributes:
        src: The raw file. Its ``sha256`` decides whether the member changed.
        data: The member's rows: a ``DataFrame``, a ``LazyFrame`` (streamed with
            ``sink_parquet``, never collected), a ``Path`` to a Parquet file, a
            :class:`DuckSource`, or a function of no arguments returning any of
            those. The function is called only for a member that has to be
            written, so an expensive decode (a DBC, a ZIP) is skipped for the
            members already in the group.
        key: The member's key in ``quantilica.members`` and in ``_origem``;
            default ``file_key(src)``. Use ``composite_file_key(src, member)``
            for a member of a ZIP.
        columns: The member columns (``{"uf": "sp", "parte": "03"}``), written
            as literal text columns. Every member of a group has the same column
            names, and none of them may be the name of a data column.
        sha256: The digest of ``src`` when the caller already has it.
        origin_outputs: Every output (group) this raw file feeds in the dataset,
            as :func:`output_id` names them, this group included; recorded in
            the member's entry as ``outputs`` (see
            :meth:`LakeWriter.origin_complete`). ``None`` records nothing; when
            given, a member whose entry lacks it or has a different list is
            rewritten. Members that come from one ZIP and go to the same
            dataset must all declare the **union** of the outputs of the ZIP
            (the answer is about the raw file, and members with different
            lists make it ``False``); a raw file that feeds two datasets needs
            ``origin_complete`` in the writer of each one.
        contract: The typed contract (:meth:`DataContract.from_toml`) the member's
            ``data`` was already conformed to (with
            :func:`quantilica.analytics.lake_tipos.conform_polars`, say). Its
            version is the member's ``contract_version`` unless ``write_group`` is
            given one, and the entry records ``schema_version``, ``contract_id``
            and ``contract_sha256``; a member counts as current only if its entry
            has them. The file is stamped (``quantilica.schema_version`` and the
            contract id and SHA-256) only when **every** member is typed by the same
            contract; a mix is a :class:`LakeError`.
        cast_nulls: ``Conformed.cast_nulls`` of the member (recorded in its entry).
        cast_report: ``Conformed.cast_report`` of the member (idem).
        missing_columns: ``Conformed.missing`` of the member (idem).
        period: The month the member holds, ``"YYYY-MM"`` (also ``"YYYYMM"``, or a
            ``date``/``datetime`` of that month), recorded as ``period`` in its
            ``quantilica.members`` entry, **without** adding a column to the
            Parquet. It is what makes the monthly profile of a group that has one
            member per month but no ``mes`` column (a ``competencia`` date column
            is data): ``quantilica.core.lake_profile.profile_from_lake`` sums
            the rows and the ``null_counts`` of the members of each month (so it
            needs ``member_stats=True``). Every member of the group (the ones of the
            call and the ones kept from the file) has a period or none has: the
            writer refuses the mix when it plans the write. With ``partitions``
            holding ``ano`` (and ``mes``), the period must be in that year
            (month). An entry whose period differs from the member's (including a
            member with no period against an entry that has one) is stale and is
            rewritten; ``None`` records nothing. The footer then carries
            ``quantilica.member_period`` (the format version, 1). A file without
            periods is exactly what it was. A ``quantilica-core`` that does not
            know ``member_period`` ignores the key and reads the group as an
            annual profile: raise its floor before writing periods.
    """

    src: Path
    data: MemberData | Callable[[], MemberData]
    key: str | None = None
    columns: Mapping[str, str] = field(default_factory=dict)
    sha256: str | None = None
    origin_outputs: Collection[str] | None = None
    contract: DataContract | None = None
    cast_nulls: Mapping[str, int] = field(default_factory=dict)
    cast_report: Mapping[str, Any] = field(default_factory=dict)
    missing_columns: Sequence[str] = ()
    period: str | date | None = None


@dataclass
class GroupWriteResult(LakeWriteResult):
    """Outcome of :meth:`LakeWriter.write_group`.

    ``outputs`` lists the file; ``rows`` is the rows written (0 when skipped).
    ``written`` are the keys of the members converted in this call, ``kept``
    those carried over from the existing file, ``removed`` the members that left
    it (the orphans), ``replaced`` the per-raw-file Parquets deleted by
    ``replaces``/``replace_partition`` and ``not_replaced`` the candidates that
    were kept because they failed the safety test (see :meth:`write_group`).
    """

    written: list[str] = field(default_factory=list)
    kept: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    replaced: list[Path] = field(default_factory=list)
    not_replaced: list[Path] = field(default_factory=list)


# Fields of a ``quantilica.members`` entry: a member column cannot take these names.
ENTRY_FIELDS = frozenset(
    {
        "partition_renamed",
        "origin_file",
        "origin_sha256",
        "rows",
        "converted_at",
        "contract_version",
        "converter_version",
        "converter_revision",
        "outputs",
        "null_counts",
        "contract_id",
        "contract_sha256",
        "schema_version",
        "cast_nulls",
        "cast_report",
        "missing_columns",
        "period",
    }
)


@dataclass
class _GroupState:
    """What the lake holds for a group.

    ``members`` is empty unless the file is ``usable``; ``known`` lists the keys
    its footer names anyway (for ``removed``).
    """

    members: dict[str, dict[str, Any]] = field(default_factory=dict)
    parts: list[Path] = field(default_factory=list)
    usable: bool = True
    known: list[str] = field(default_factory=list)


@dataclass
class _GroupPlan:
    target: Path
    group_key: str
    state: _GroupState
    members: list[tuple[GroupMember, str, str]]  # (member, key, sha256)
    columns: list[str]
    changed: list[tuple[GroupMember, str, str]]
    kept: list[str]  # in the list and current
    carried: list[str]  # not in the list, kept because prune=False
    orphans: list[str]  # not in the list, dropped because prune=True
    blocked: bool = False  # prune=False over a file that cannot be carried over

    @property
    def is_current(self) -> bool:
        return (
            not self.changed
            and not self.orphans
            and not self.blocked
            and bool(self.state.parts)
            and self.state.usable
        )


# --- partition type vocabulary -------------------------------------------------

# Descriptor type name -> (DuckDB type, Polars dtype, Arrow type).
_PARTITION_TYPES: dict[str, tuple[str, Any, pa.DataType]] = {
    "varchar": ("VARCHAR", pl.String, pa.string()),
    "string": ("VARCHAR", pl.String, pa.string()),
    "str": ("VARCHAR", pl.String, pa.string()),
    "int": ("BIGINT", pl.Int64, pa.int64()),
    "integer": ("BIGINT", pl.Int64, pa.int64()),
    "bigint": ("BIGINT", pl.Int64, pa.int64()),
    "int64": ("BIGINT", pl.Int64, pa.int64()),
    "smallint": ("SMALLINT", pl.Int16, pa.int16()),
    "int16": ("SMALLINT", pl.Int16, pa.int16()),
    "double": ("DOUBLE", pl.Float64, pa.float64()),
    "float": ("DOUBLE", pl.Float64, pa.float64()),
    "float64": ("DOUBLE", pl.Float64, pa.float64()),
    "date": ("DATE", pl.Date, pa.date32()),
    "boolean": ("BOOLEAN", pl.Boolean, pa.bool_()),
    "bool": ("BOOLEAN", pl.Boolean, pa.bool_()),
}


def _partition_type(name: str, declared: str) -> tuple[str, Any, pa.DataType]:
    try:
        return _PARTITION_TYPES[declared.strip().lower()]
    except KeyError:
        raise LakeError(
            f"Unknown type {declared!r} for partition key {name!r}; "
            f"expected one of {sorted(_PARTITION_TYPES)}."
        ) from None


def _declared_types(descriptor: DatasetDescriptor) -> dict[str, str]:
    """Declared type per partition key; undeclared keys are ``varchar``."""
    return {
        key: descriptor.partition_types.get(key, "varchar")
        for key in descriptor.partition_keys
    }


# --- DuckDB helpers ---------------------------------------------------------------


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


DUCKDB_MEMORY_ENV = "QUANTILICA_DUCKDB_MEMORY"
DUCKDB_THREADS_ENV = "QUANTILICA_DUCKDB_THREADS"
_MEMORY_RE = re.compile(
    r"^\d+(\.\d+)?\s*(B|KB|MB|GB|TB|KiB|MiB|GiB|TiB|%)$", re.IGNORECASE | re.ASCII
)


def duckdb_env_settings(
    environ: Mapping[str, str] | None = None,
) -> tuple[str | None, int | None]:
    """``(memory_limit, threads)`` from ``QUANTILICA_DUCKDB_MEMORY/THREADS``.

    A missing or blank variable gives ``None`` (DuckDB keeps its default). An
    invalid value raises :class:`LakeError` (memory such as ``64GB``,
    ``512MiB`` or ``80%``; threads an integer >= 1) instead of reaching DuckDB
    as free text or as a bare ``ValueError``.
    """
    env = os.environ if environ is None else environ
    memory = (env.get(DUCKDB_MEMORY_ENV) or "").strip() or None
    if memory is not None and not _MEMORY_RE.match(memory):
        raise LakeError(
            f"{DUCKDB_MEMORY_ENV}={memory!r} inválido: use tamanho com unidade "
            "(ex.: 64GB, 512MiB, 80%)"
        )
    raw_threads = (env.get(DUCKDB_THREADS_ENV) or "").strip()
    threads: int | None = None
    if raw_threads:
        if (
            not (raw_threads.isascii() and raw_threads.isdigit())
            or int(raw_threads) < 1
        ):
            raise LakeError(
                f"{DUCKDB_THREADS_ENV}={raw_threads!r} inválido: use inteiro >= 1"
            )
        threads = int(raw_threads)
    return memory, threads


def _connect(temp_dir: Path):
    import duckdb

    # Validate before opening the connection: a bad value must not leak one.
    memory, threads = duckdb_env_settings()
    conn = duckdb.connect()
    conn.execute(f"SET temp_directory = {_lit(str(temp_dir))}")
    if memory is not None:
        conn.execute(f"SET memory_limit = {_lit(memory)}")
    if threads is not None:
        conn.execute(f"SET threads = {threads}")
    return conn


class _DuckSession:
    """The DuckDB connection that the calls inside ``LakeWriter.session()`` share.

    Opening a connection costs 10 to 35 ms, about as much as converting a small
    group. A session opens it once and lends each call a *cursor* of it: the
    cursor is a connection of its own to the same in-memory database, so the
    tables, views and registered Arrow tables a call creates (``novo``, ``keep``,
    anything a :class:`DuckSource` makes) die with it and the next call starts
    clean. What a cursor cannot isolate is the settings, which DuckDB keeps per
    database: the ones the writer changes are set again on every use (the temp
    directory, which is per call, reopening the connection if DuckDB refuses to
    switch it after a spill) or put back after it
    (``preserve_insertion_order``), and the environment ones (``threads``,
    ``memory_limit``) are compared on every use and reopen the connection when
    they changed.

    A call that raises discards the connection and the next one opens another,
    so a failure (an interrupted query, a fatal DuckDB error) never reaches the
    following call. Uses are serialized by a lock (DuckDB runs one query per
    cursor, and the dataset lock already serializes the writers of one
    dataset). The session belongs to the process that opened it: in a child
    (``fork``) it is ignored and every call opens its own connection, and the
    child never closes the parent's handle.
    """

    def __init__(self) -> None:
        self.pid = os.getpid()
        self.lock = threading.Lock()
        self.conn: Any = None
        self.settings: tuple[str | None, int | None] | None = None
        self.temp_dir: Path | None = None
        self.opened = 0  # connections opened, for tests and diagnostics

    def usable(self) -> bool:
        return self.pid == os.getpid()

    @contextlib.contextmanager
    def use(self, temp_dir: Path) -> Iterator[Any]:
        """Lend a clean cursor whose temporary files go to ``temp_dir``."""
        with self.lock:
            cursor = None
            try:
                self._prepare(temp_dir)
                cursor = self.conn.cursor()
                yield cursor
                cursor.close()
                cursor = None
                # The only setting the writer changes (``_group_convert``).
                self.conn.execute("SET preserve_insertion_order = true")
            except BaseException:
                self.discard()
                raise

    def _prepare(self, temp_dir: Path) -> None:
        settings = duckdb_env_settings()  # validated before anything is opened
        if self.conn is not None and settings != self.settings:
            self.discard()
        if self.conn is not None and self.temp_dir != temp_dir:
            import duckdb

            try:
                self.conn.execute(f"SET temp_directory = {_lit(str(temp_dir))}")
                self.temp_dir = temp_dir
            except duckdb.NotImplementedException:
                # DuckDB refuses SET temp_directory once the connection has
                # spilled to the previous directory; reopen with the new one.
                self.discard()
        if self.conn is None:
            self.conn = _connect(temp_dir)
            self.settings = settings
            self.temp_dir = temp_dir
            self.opened += 1

    def discard(self) -> None:
        conn, self.conn = self.conn, None
        self.settings = self.temp_dir = None
        if conn is not None and self.usable():
            with contextlib.suppress(Exception):
                conn.close()

    def close(self) -> None:
        with self.lock:
            self.discard()


def _normalize_name(raw: str) -> str:
    """Lowercase snake_case ASCII name (``"Município (UF)"`` -> ``municipio_uf``)."""
    import unicodedata

    text = unicodedata.normalize("NFKD", raw).encode("ascii", "ignore").decode()
    text = re.sub(r"[^0-9a-zA-Z]+", "_", text).strip("_").lower()
    return text or "col"


def _unique_names(names: list[str]) -> list[str]:
    """Normalize and disambiguate duplicates (``col``, ``col_2``...)."""
    seen: dict[str, int] = {}
    out = []
    for raw in names:
        base = _normalize_name(raw)
        seen[base] = seen.get(base, 0) + 1
        out.append(base if seen[base] == 1 else f"{base}_{seen[base]}")
    return out


def _duckdb_type(dtype: Any) -> str:
    """DuckDB type for a Polars dtype used in a ``DataContract``."""
    simple = {
        pl.Int8: "TINYINT",
        pl.Int16: "SMALLINT",
        pl.Int32: "INTEGER",
        pl.Int64: "BIGINT",
        pl.UInt8: "UTINYINT",
        pl.UInt16: "USMALLINT",
        pl.UInt32: "UINTEGER",
        pl.UInt64: "UBIGINT",
        pl.Float32: "FLOAT",
        pl.Float64: "DOUBLE",
        pl.Boolean: "BOOLEAN",
        pl.Date: "DATE",
        pl.Datetime: "TIMESTAMP",
        pl.Time: "TIME",
        pl.String: "VARCHAR",
    }
    for polars_type, duck in simple.items():
        if dtype == polars_type:
            return duck
    if isinstance(dtype, pl.Decimal) or dtype == pl.Decimal:
        precision = getattr(dtype, "precision", None) or 38
        scale = getattr(dtype, "scale", None) or 0
        return f"DECIMAL({precision},{scale})"
    raise LakeError(f"Contract dtype {dtype} has no DuckDB cast.")


def _try_cast(column: str, duck: str, *, decimal_comma: bool = True) -> str:
    """``TRY_CAST`` of a text column that survives DuckDB's CSV cast pushdown.

    A bare ``TRY_CAST(col AS T)`` over ``read_csv`` is pushed into the reader,
    which then *raises* on the first bad value. ``NULLIF(col, '')`` (a no-op:
    empty fields are already null) keeps the cast in the query plan.
    """
    ident = _ident(column)
    if decimal_comma and duck in ("DOUBLE", "FLOAT", "DECIMAL"):
        return f"TRY_CAST(replace(NULLIF({ident}, ''), ',', '.') AS {duck})"
    return f"TRY_CAST(NULLIF({ident}, '') AS {duck})"


STAGE_PREFIX = "lake-stage-"  # one write's staging directory in the scratch
WORK_PREFIX = "lake-work-"  # extraction / DuckDB temporary directory in the scratch
OWNER_FILE = "owner.json"
STALE_SECONDS = 24 * 3600  # a directory of a dead process this old is removed
ORPHAN_SECONDS = 7 * 24 * 3600  # a directory with no owner file this old is removed
_scratch_configured = False


def _make_scratch_dir(base: Path, prefix: str) -> Path:
    """A fresh directory in the scratch, with an ``owner.json`` (pid and host)."""
    base.mkdir(parents=True, exist_ok=True)
    path = Path(tempfile.mkdtemp(dir=base, prefix=prefix))
    (path / OWNER_FILE).write_text(
        json.dumps({"pid": os.getpid(), "hostname": socket.gethostname()})
    )
    return path


def _pid_alive(pid: int) -> bool:
    """Whether ``pid`` is a running process on this host.

    Never uses ``os.kill(pid, 0)`` on Windows: there signal ``0`` is
    ``CTRL_C_EVENT`` and the call sends Ctrl+C to the process group, which
    interrupts the whole ``lake build`` sharing the console.
    """
    if pid <= 0:
        return False
    if os.name == "nt":
        return _pid_alive_windows(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:  # PermissionError: it exists, it is someone else's
        return True
    return True


def _pid_alive_windows(pid: int) -> bool:
    import ctypes
    from ctypes import wintypes

    query_limited_information = 0x1000
    still_active = 259
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)  # pyright: ignore[reportAttributeAccessIssue]  # ctypes.WinDLL só existe no Windows
    k32.OpenProcess.restype = wintypes.HANDLE
    k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = k32.OpenProcess(query_limited_information, False, pid)
    if not handle:
        # Access denied means the process exists (someone else's); anything else
        # (invalid parameter) means there is no such process.
        return ctypes.get_last_error() == 5  # pyright: ignore[reportAttributeAccessIssue]  # idem, só no Windows
    try:
        code = wintypes.DWORD()
        if not k32.GetExitCodeProcess(handle, ctypes.byref(code)):
            return True
        return code.value == still_active
    finally:
        k32.CloseHandle(handle)


def _is_stale(entry: Path, now: float) -> bool:
    """Whether a scratch directory is a dead process's leftover.

    Removed only when it is older than 24 h *and* its ``owner.json`` names a pid
    that no longer exists on this host; a directory of another host, or of a live
    process (a ``COPY`` can run for hours without touching the directory's
    mtime), stays. Without an ``owner.json`` it takes 7 days.
    """
    try:
        age = now - entry.stat().st_mtime
        if age < STALE_SECONDS:
            return False
        try:
            owner = json.loads((entry / OWNER_FILE).read_text())
            pid, host = int(owner["pid"]), str(owner["hostname"])
        except (OSError, ValueError, KeyError, TypeError):
            return age >= ORPHAN_SECONDS
        return host == socket.gethostname() and not _pid_alive(pid)
    except OSError:
        return False


def _remove_stale_scratch(scratch: Path) -> None:
    """Remove the leftovers of dead processes from the scratch directory."""
    if not scratch.is_dir():
        return
    now = time.time()
    for prefix in (STAGE_PREFIX, WORK_PREFIX):
        for entry in scratch.glob(f"{prefix}*"):
            if entry.is_dir() and _is_stale(entry, now):
                shutil.rmtree(entry, ignore_errors=True)
    for entry in scratch.glob("polars-*"):  # POLARS_TEMP_DIR of a dead process
        suffix = entry.name.removeprefix("polars-")
        if not (entry.is_dir() and suffix.isdigit()):
            continue
        # Age first: a fresh directory is never removed, whatever its pid.
        if now - entry.stat().st_mtime < STALE_SECONDS:
            continue
        if not _pid_alive(int(suffix)):
            shutil.rmtree(entry, ignore_errors=True)


def configure_scratch() -> None:
    """Prepare the process for ``QUANTILICA_LAKE_SCRATCH`` (once per process).

    Removes the leftovers of dead processes from the scratch and points Polars'
    spill directory (``POLARS_TEMP_DIR``) at ``<scratch>/polars-<pid>``, removed
    at exit, unless the variable is already set. ``LakeWriter`` calls it when it
    is created. Limitation: Polars reads ``POLARS_TEMP_DIR`` once per process, so
    the setting only takes effect if no spill happened before this call; create
    the first writer before running other Polars work that can spill. DuckDB's
    spill needs no such call: its temporary directory is set on each connection.
    """
    global _scratch_configured
    base = os.environ.get(LAKE_SCRATCH_ENV)
    if not base or _scratch_configured:
        return
    _scratch_configured = True
    scratch = Path(base)
    scratch.mkdir(parents=True, exist_ok=True)
    _remove_stale_scratch(scratch)
    if os.environ.get("POLARS_TEMP_DIR"):
        logger.debug("lake: POLARS_TEMP_DIR is already set; leaving it")
        return
    spill = scratch / f"polars-{os.getpid()}"
    spill.mkdir(parents=True, exist_ok=True)
    os.environ["POLARS_TEMP_DIR"] = str(spill)
    atexit.register(shutil.rmtree, spill, ignore_errors=True)
    logger.debug("lake: Polars spill directory set to %s", spill)


def _scratch_dir(staging: Path) -> Path:
    """Work directory for extraction: a fresh one under ``QUANTILICA_LAKE_SCRATCH``
    when set, else ``staging`` itself."""
    base = os.environ.get(LAKE_SCRATCH_ENV)
    if not base:
        return staging
    return _make_scratch_dir(Path(base), WORK_PREFIX)


def _materialize(src: Path, tmp: Path, members: str | None = None) -> list[Path]:
    """Text files to read: the file itself, or the members of a ZIP/7z.

    A 7z is extracted keeping the member paths (``7z x``): same-named members
    in different folders do not overwrite each other. A ``.gz`` is decompressed
    to ``tmp``. ``members`` is a case-insensitive glob (``fnmatch``) on the
    member's path inside the archive; only the matching members are read,
    whatever their suffix. It is an error for it to match none. Without
    ``members`` the data members are chosen by :func:`_data_member_names`.
    """
    suffix = src.suffix.lower()
    if suffix in TEXT_SUFFIXES:
        return [src]
    if suffix == ".gz":
        tmp.mkdir(parents=True, exist_ok=True)
        name = src.name[:-3]
        if Path(name).suffix.lower() not in TEXT_SUFFIXES:
            name += ".csv"
        out = tmp / name
        with gzip.open(src, "rb") as reader, open(out, "wb") as writer:
            shutil.copyfileobj(reader, writer, 1 << 24)
        return [out]
    if suffix == ".zip":
        with zipfile.ZipFile(src) as archive:
            entries = [m for m in archive.infolist() if not m.is_dir()]
            archive.extractall(tmp, members=entries)
    elif suffix == ".7z":
        tool = shutil.which("7z") or shutil.which("7zz") or shutil.which("7za")
        if tool is None:
            raise LakeError("7z not found in PATH (required for .7z files)")
        proc = subprocess.run(
            [tool, "x", "-y", "-bd", f"-o{tmp}", str(src)],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            raise LakeError(f"7z failed on {src.name}: {proc.stderr.strip()[-300:]}")
    else:
        raise LakeError(f"Unsupported format: {src.name}")
    resolved_tmp = tmp.resolve()
    extracted = {}
    for p in sorted(tmp.rglob("*")):
        if not p.resolve().is_relative_to(resolved_tmp):
            raise LakeError(f"{src.name} has a member outside the work dir: {p.name}")
        if p.is_file():
            extracted[p.relative_to(tmp).as_posix()] = p
    chosen = _select_member_names(extracted, members, src.name)
    return [extracted[name] for name in chosen]


def _select_member_names(
    names: Iterable[str], members: str | None, package: str | None = None
) -> list[str]:
    """The members of a package to read, in reading order (sorted by path).

    With ``members`` (a case-insensitive ``fnmatch`` glob on the member's path
    or on its base name) the matching members, whatever their suffix; it is an
    error for it to match none. Without it, :func:`_data_member_names`; it is an
    error for it to find none. ``package`` (the archive's name) is for the
    messages; when given, a fallback that picks several members is logged.
    """
    ordered = sorted(names, key=lambda n: PurePosixPath(n).parts)
    label = package or "package"
    if members:
        pattern = members.lower()
        chosen = [
            n
            for n in ordered
            if fnmatch.fnmatchcase(n.lower(), pattern)
            or fnmatch.fnmatchcase(PurePosixPath(n).name.lower(), pattern)
        ]
        if not chosen:
            raise LakeError(f"{label} has no member matching {members!r}")
        return chosen
    chosen = _data_member_names(ordered)
    if not chosen:
        raise LakeError(f"{label} contains no data files")
    if (
        package
        and len(chosen) > 1
        and not any(PurePosixPath(n).suffix.lower() in TEXT_SUFFIXES for n in chosen)
    ):
        logger.warning(
            "lake: %s has no .csv/.txt member; reading %d members by exclusion: %s",
            package,
            len(chosen),
            ", ".join(chosen),
        )
    return chosen


def _data_member_names(names: Iterable[str]) -> list[str]:
    """The names of ``names`` that hold data, for a package without ``members``.

    Members with a text suffix (``.csv``/``.txt``) win. If there is none, the
    data is in members with another (or no) suffix, as in the Receita Federal
    CNPJ files (``K3241.K03200Y0.D60711.EMPRECSV``) or the RAIS ``.COMT``; then
    everything is kept except hidden files, ``__MACOSX`` entries, members with
    a suffix that is known not to be data (see ``NON_DATA_SUFFIXES``) and
    documentation names (``LEIA-ME``, ``README``, ...).
    """
    candidates: list[str] = []
    for name in names:
        path = PurePosixPath(name)
        if path.name.startswith(".") or "__MACOSX" in path.parts:
            continue
        candidates.append(name)
    preferred = [
        n for n in candidates if PurePosixPath(n).suffix.lower() in TEXT_SUFFIXES
    ]
    if preferred:
        return preferred
    return [
        n
        for n in candidates
        if PurePosixPath(n).suffix.lower() not in NON_DATA_SUFFIXES
        and not _NON_DATA_NAME.match(PurePosixPath(n).name.lower())
    ]


def _has_c1_bytes(path: Path) -> bool:
    """Whether ``path`` holds a byte in 0x80-0x9F (a C1 control in Latin-1)."""
    with open(path, "rb") as fh:
        while chunk := fh.read(1 << 24):
            if _C1_BYTES.search(chunk):
                return True
    return False


def _latin1_to_utf8(files: list[Path], tmp: Path) -> list[Path]:
    """UTF-8 copies of Latin-1 ``files``.

    DuckDB's ``latin-1`` decoder rejects C1 bytes (0x80-0x9F) with "File is
    not latin-1 encoded", although Latin-1 maps every byte; Python's codec
    reads them as the control characters U+0080-U+009F.
    """
    tmp.mkdir(parents=True, exist_ok=True)
    out = []
    for i, src in enumerate(files):
        dst = tmp / f"{i:04d}-{src.name}"
        with (
            open(src, encoding="latin-1", newline="") as reader,
            open(dst, "w", encoding="utf-8", newline="") as writer,
        ):
            shutil.copyfileobj(reader, writer, 1 << 24)
        out.append(dst)
    return out


def _read_csv_sql(
    files: list[Path],
    *,
    separator: str,
    encoding: str,
    header: bool,
    names: tuple[str, ...],
    quote: str | None = None,
    escape: str | None = None,
    parallel: bool = True,
    skip: int = 0,
) -> str:
    args = [
        "[" + ", ".join(_lit(str(f)) for f in files) + "]",
        f"delim={_lit(separator)}",
        f"header={'true' if header else 'false'}",
        "all_varchar=true",
        f"encoding={_lit(encoding)}",
        "null_padding=true",
        "strict_mode=false",
        "comment=''",
    ]
    if skip > 0:
        args.append(f"skip={skip}")
    if quote is not None:
        args.append(f"quote={_lit(quote)}")
    if escape is not None:
        args.append(f"escape={_lit(escape)}")
    if not parallel:
        args.append("parallel=false")
    if not header:
        args.append("names=[" + ", ".join(_lit(n) for n in names) + "]")
    return f"read_csv({', '.join(args)})"


# --- parquet footer helpers --------------------------------------------------------


def _footer(path: Path) -> dict[str, str]:
    """File-level key/value metadata of a Parquet file (empty on any error).

    Read from the Parquet footer itself: Polars stores custom metadata only
    there, so ``pq.read_schema(...).metadata`` would miss it.
    """
    try:
        return footer_from_metadata(pq.ParquetFile(path).metadata)
    except (OSError, pa.ArrowException):
        return {}


def footer_from_metadata(metadata: pq.FileMetaData) -> dict[str, str]:
    """File-level key/value metadata of an already opened Parquet footer.

    For callers that open the file themselves (the lake audit reads the footer
    and the last row group in one open) and would otherwise parse it twice.
    """
    return {
        k.decode(): v.decode(errors="replace")
        for k, v in (metadata.metadata or {}).items()
    }


def output_id(partitions: Mapping[str, Any] | None, file_key_name: str) -> str:
    """Name of one output of a dataset, as ``origin_outputs`` lists it.

    ``"<hive partition folders>/<file key>"``, the folders built by the same
    function the writer uses for the path (so values are encoded alike), relative
    to the dataset: ``output_id({"ano": 2021, "mes": "01"}, "repetro__a")`` is
    ``"ano=2021/mes=01/repetro__a"``, and without partitions the id is just the
    file key. Part files (``-001``, ``-002``...) are one output. For a grouped
    file the id is the partition and the group key.

    Two raw files that give the same file key in the same partition are the same
    output: ids are as unambiguous as the file keys the converter picks.
    """
    relative = partition_dir(Path("."), dict(partitions or {})).as_posix()
    relative = "" if relative == "." else relative
    return f"{relative}/{file_key_name}" if relative else file_key_name


def _normalize_outputs(
    outputs: Collection[str], own: str | None = None, *, what: str = "origin_outputs"
) -> tuple[str, ...]:
    """Sorted, de-duplicated ``origin_outputs``; ``own`` must be one of them."""
    if isinstance(outputs, str) or not isinstance(outputs, Collection):
        raise TypeError(f"{what} must be a collection of output ids (str)")
    for item in outputs:
        if not isinstance(item, str) or not item:
            raise ValueError(
                f"{what} holds {item!r}; expected non-empty str ids (see output_id)"
            )
    normalized = tuple(sorted(set(outputs)))
    if own is not None and own not in normalized:
        raise ValueError(
            f"origin_outputs does not list the output being written, {own!r}; "
            f"got {list(normalized)}"
        )
    return normalized


def _outputs_field(outputs: Collection[str] | None) -> dict[str, list[str]]:
    """The ``outputs`` field of a ``quantilica.members`` entry (none: no field)."""
    return {} if outputs is None else {"outputs": list(_normalize_outputs(outputs))}


def _parse_outputs(value: Any) -> tuple[str, ...] | None:
    """The outputs declared by a footer value or entry field; ``None`` if absent
    or malformed (the conservative reading: no declaration)."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    if not isinstance(value, list) or not all(
        isinstance(item, str) and item for item in value
    ):
        return None
    return tuple(sorted(set(value)))


def _part_pattern(key: str) -> re.Pattern[str]:
    """File names a writer gives the output of ``key``: ``<key>.parquet`` or one
    of its ``<key>-NNN.parquet`` parts (what :meth:`LakeWriter._publish` writes)."""
    return re.compile(rf"^{re.escape(key)}(?:-(\d{{3}}))?\.parquet$")


def _part_files(directory: Path, key: str) -> list[Path]:
    """Parquet files in ``directory`` that belong to ``key`` (by footer)."""
    if not directory.is_dir():
        return []
    pattern = _part_pattern(key)
    found = []
    for path in sorted(directory.glob("*.parquet")):
        match = pattern.match(path.name)
        if match and _footer(path).get(META_FILE_KEY) == key:
            found.append(path)
    return found


def _revision_of(value: Any) -> int:
    """A recorded ``converter_revision`` as an integer (0 when absent or malformed)."""
    if isinstance(value, bool):
        return 0
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _has_member_without_origin(footer: Mapping[str, str]) -> bool:
    """Whether a grouped file has a member that cites no origin file.

    ``quantilica.members`` entries without a usable ``origin_file`` give no
    origin record, so they do not show in the origins of the file: one can say
    nothing about whether such a member is still wanted.
    """
    raw = footer.get(META_MEMBERS)
    if raw is None:
        return False
    try:
        members = json.loads(raw)
    except ValueError:
        return False
    if not isinstance(members, dict):
        return False
    return any(
        not isinstance(entry, dict)
        or not isinstance(entry.get("origin_file"), str)
        or not entry["origin_file"]
        for entry in members.values()
    )


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _typed_meta_ok(meta: Mapping[str, str], contract: DataContract) -> bool:
    """Whether a footer says it was written from this typed contract."""
    return (
        meta.get(META_SCHEMA_VERSION) == str(SCHEMA_VERSION)
        and meta.get(META_CONTRACT_ID) == contract.dataset_id
        and meta.get(META_CONTRACT_SHA256) == contract.sha256()
    )


def _replaced_shape_differs(
    entry: Mapping[str, Any] | None, contract: DataContract | None
) -> bool:
    """Whether the member being replaced, alone in its file, has another shape.

    ``entry`` is the footer entry of the member in the existing file when it is
    the file's only member (``None`` otherwise): replacing it leaves no row of the
    old shape, so its columns must not survive in the file. Its columns are those
    of an untyped member, or of another contract, when the new member is typed
    (or the other way round); the merge of the file would keep them as empty
    columns and the ordered write would then select columns the new member does
    not have.
    """
    if entry is None:
        return False
    typed = entry.get("schema_version") == SCHEMA_VERSION
    mine = contract is not None and contract.conformado
    if typed != mine:
        return True
    return mine and (
        contract is not None and entry.get("contract_id") != contract.dataset_id
    )


def _check_typed_mix(
    path: Path,
    others: Mapping[str, Mapping[str, Any]],
    contract: DataContract | None,
    force: bool = False,
) -> bool:
    """Decide what a member write does with the members that stay in the file.

    ``others`` are the members of the existing grouped file other than the one
    being written; ``contract`` types that one (``None``: untyped). A typed file
    carries ``schema_version``, and that stamp means every member is typed, so:

    * every member typed with the same contract id: fine, even with another
      ``contract_sha256`` (a contract edited; ``member_matches`` makes the
      out-of-date members be rewritten on their own calls, and the file is not
      stamped until the hashes agree again);
    * a mix of typed and untyped members, or typed members of another contract id:
      an error, unless ``force``, which returns ``True``: the caller drops the
      other members (they come back in their own calls) and rewrites the file with
      this member alone.

    Returns:
        Whether the other members must be dropped.

    Raises:
        LakeError: The mix is not acceptable and ``force`` is off; the message says
            what to do.
    """
    if not others:
        return False
    typed = [e.get("schema_version") == SCHEMA_VERSION for e in others.values()]
    mine = contract is not None and contract.conformado
    problem = None
    if mine != all(typed) or (any(typed) and not all(typed)):
        problem = "mistura membros tipados por contrato e membros sem tipo"
    elif mine:
        assert contract is not None
        if any(e.get("contract_id") != contract.dataset_id for e in others.values()):
            problem = (
                f"tem membros tipados por outro contrato (id diferente de "
                f"{contract.dataset_id!r})"
            )
    if problem is None:
        return False
    if force:
        logger.warning(
            "lake: %s %s: com force, os outros %d membro(s) saem do arquivo e "
            "voltam nas próprias chamadas",
            path.name,
            problem,
            len(others),
        )
        return True
    raise LakeError(
        f"{path.name} {problem}. Para reescrever o arquivo só com este membro, "
        "chame com LakeWriter(force=True): os outros membros saem do arquivo e "
        "devem ser gravados de novo, cada um na sua chamada, com o mesmo contrato. "
        "Ou grave todos os membros com o mesmo contrato (ou todos sem contrato)."
    )


def _member_contract_version(
    member: GroupMember, contract_version: int | None
) -> int | None:
    """The version a group member records: the call's, else its typed contract's."""
    if contract_version is None and member.contract is not None:
        if member.contract.conformado:
            return member.contract.version
    return contract_version


def _check_typed_entries(
    group_key: str, entries: Mapping[str, Mapping[str, Any]]
) -> None:
    """A grouped file holds either typed members only or untyped members only."""
    flags = {e.get("schema_version") == SCHEMA_VERSION for e in entries.values()}
    if len(flags) > 1:
        raise LakeError(
            f"grupo {group_key!r}: mistura membros tipados por contrato e membros "
            "sem tipo; reconstrua o grupo (force) com todos os membros no mesmo "
            "contrato"
        )


_PERIOD_TEXT = re.compile(r"([0-9]{4})-?([0-9]{2})")


def _normalize_period(value: str | date | None) -> str | None:
    """``"YYYY-MM"`` of a member period (``"YYYYMM"``, a ``date``); ``None`` as is."""
    if value is None:
        return None
    if isinstance(value, date):  # datetime included
        year, month = value.year, value.month
    else:
        found = _PERIOD_TEXT.fullmatch(value) if isinstance(value, str) else None
        if found is None:
            raise ValueError(
                f"member period {value!r}: expected 'YYYY-MM', 'YYYYMM' or a date"
            )
        year, month = int(found.group(1)), int(found.group(2))
    if not 1 <= month <= 12:
        raise ValueError(f"member period {value!r}: month out of 1-12")
    if not 1 <= year <= 9999:
        raise ValueError(f"member period {value!r}: year out of range")
    return f"{year:04d}-{month:02d}"


def _check_period_partitions(period: str, partitions: Mapping[str, Any]) -> None:
    """The member period must agree with the ``ano``/``mes`` of the partition."""
    ano = partitions.get("ano")
    if ano is not None and int(ano) != int(period[:4]):
        raise ValueError(
            f"member period {period!r} is not in the partition ano={ano!r}"
        )
    mes = partitions.get("mes")
    if mes is not None and int(mes) not in (0, int(period[5:])):
        raise ValueError(
            f"member period {period!r} is not in the partition mes={mes!r}"
        )


def _period_field(period: str | None) -> dict[str, str]:
    """The ``period`` field of a ``quantilica.members`` entry (none: no field)."""
    return {} if period is None else {ENTRY_PERIOD: period}


def _period_footer(members: Mapping[str, Mapping[str, Any]]) -> dict[str, str]:
    """Footer key with the format version, only when some entry has a period."""
    if any(ENTRY_PERIOD in e for e in members.values()):
        return {META_MEMBER_PERIOD: str(MEMBER_PERIOD_VERSION)}
    return {}


def _check_period_members(
    members: Mapping[str, Mapping[str, Any]], what: str, hint: str
) -> None:
    """Every entry of the final group has a ``period`` or none does.

    ``members`` are all the entries the file will hold (kept and new): a footer
    that mixes them would be written without a word and fail only when the
    monthly profile is read.
    """
    with_period = [k for k, e in members.items() if ENTRY_PERIOD in e]
    if with_period and len(with_period) != len(members):
        without = sorted(set(members) - set(with_period))
        raise LakeError(
            f"{what}: the group would mix members with a period "
            f"({len(with_period)}) and without one ({len(without)}, "
            f"e.g. {without[0]!r}); {hint}"
        )


def _typed_footer(members: Mapping[str, Mapping[str, Any]]) -> dict[str, str]:
    """Footer stamp of a grouped file: only when every member is typed."""
    entries = list(members.values())
    if not entries or any(e.get("schema_version") != SCHEMA_VERSION for e in entries):
        return {}
    first = entries[0]
    if any(e.get("contract_id") != first.get("contract_id") for e in entries):
        raise LakeError("os membros do arquivo foram escritos com contratos diferentes")
    if any(e.get("contract_sha256") != first.get("contract_sha256") for e in entries):
        return {}  # a contract edited: stamped again when every member is rewritten
    out = {META_SCHEMA_VERSION: str(SCHEMA_VERSION)}
    if first.get("contract_id"):
        out[META_CONTRACT_ID] = str(first["contract_id"])
    if first.get("contract_sha256"):
        out[META_CONTRACT_SHA256] = str(first["contract_sha256"])
    return out


def _typed_entry_fields(contract: DataContract | None) -> dict[str, Any]:
    """The fields that identify a typed contract in a ``quantilica.members`` entry."""
    if contract is None or not contract.conformado:
        return {}
    return {
        "schema_version": SCHEMA_VERSION,
        "contract_id": contract.dataset_id,
        "contract_sha256": contract.sha256(),
    }


def origin_matches(
    directory: Path,
    key: str,
    sha256: str,
    *,
    layout_version: int = LAYOUT_VERSION,
    contract_version: int | None = None,
    origin_outputs: Collection[str] | None = None,
    min_converter_revision: int | None = None,
    contract: DataContract | None = None,
) -> bool:
    """Whether ``key`` is already in ``directory`` for this origin.

    True when the existing parts form one complete set (a lone ``<key>.parquet``
    or ``-001..-N`` without gaps) written in a single run, and every part
    records the same ``sha256``, layout version and contract version. With
    ``origin_outputs`` every part must also record exactly that declaration
    (``quantilica.origin_outputs``); a file written before the declaration
    existed is then not current, so the next write adds it.

    With ``min_converter_revision`` every part must also record a
    ``quantilica.converter_revision`` at least that high (a part without one
    counts as 0); ``None`` does not compare it.

    With a typed ``contract`` (``contract.conformado``) every part must also
    record ``quantilica.schema_version`` = 2, the contract's id and the SHA-256
    of its TOML, besides the version: a contract edited without a new version
    reconverts. A Python contract is compared by version only.
    """
    declared = None if origin_outputs is None else _normalize_outputs(origin_outputs)
    parts = _part_files(directory, key)
    if not parts:
        return False
    pattern = _part_pattern(key)
    numbers = []
    for p in parts:
        m = pattern.match(p.name)
        numbers.append(m.group(1) if m else None)
    if numbers == [None]:
        pass
    elif None in numbers or [int(n) for n in numbers] != list(
        range(1, len(numbers) + 1)
    ):
        return False
    expected_contract = None if contract_version is None else str(contract_version)
    runs = set()
    for part in parts:
        meta = _footer(part)
        if (
            meta.get(META_ORIGIN_SHA) != sha256
            or meta.get(META_LAYOUT) != str(layout_version)
            or meta.get(META_CONTRACT_VERSION) != expected_contract
        ):
            return False
        if (
            contract is not None
            and contract.conformado
            and not _typed_meta_ok(meta, contract)
        ):
            return False
        if declared is not None and (
            _parse_outputs(meta.get(META_ORIGIN_OUTPUTS)) != declared
        ):
            return False
        if min_converter_revision is not None and (
            _revision_of(meta.get(META_CONVERTER_REVISION)) < min_converter_revision
        ):
            return False
        runs.add(meta.get(META_CONVERTED_AT))
    return len(runs) == 1


def _is_complete_set(key: str, parts: Sequence[_OriginRecord]) -> bool:
    """Whether footers of ``key`` form a complete set written in a single run.

    The same rule as :func:`origin_matches`, applied to already read footers: a
    lone ``<key>.parquet`` or ``-001..-N`` without gaps, one ``converted_at``.
    """
    pattern = _part_pattern(key)
    numbers = []
    for rec in sorted(parts, key=lambda r: r.path.name):
        m = pattern.match(rec.path.name)
        if m is None:
            return False
        numbers.append(m.group(1))
    if numbers != [None] and (
        None in numbers or [int(n) for n in numbers] != list(range(1, len(numbers) + 1))
    ):
        return False
    return len({rec.converted_at for rec in parts}) == 1


def _members(path: Path, group_key: str) -> dict[str, dict[str, Any]] | None:
    """Members of the grouped file ``path``; ``None`` if it is not ``group_key``."""
    meta = _footer(path)
    if meta.get(META_FILE_KEY) != group_key or META_MEMBERS not in meta:
        return None
    return json.loads(meta[META_MEMBERS])


def _entry_is_current(
    entry: Mapping[str, Any] | None,
    sha256: str,
    *,
    columns: Mapping[str, Any] | None = None,
    contract_version: int | None = None,
    converter_version: str | None = None,
    origin_outputs: Collection[str] | None = None,
    require_null_counts: bool = False,
    min_converter_revision: int | None = None,
    contract: DataContract | None = None,
    period: str | None = None,
    strict_period: bool = False,
) -> bool:
    """Whether a ``quantilica.members`` entry is up to date for the raw file.

    The digest must match. A version (contract, converter) is compared only
    when the caller passes one: an entry written before versions were recorded
    has none, so it is stale for a caller that passes a version and current for
    one that does not. ``columns`` (the member columns' values) are compared
    when given, and so is ``origin_outputs`` against the entry's ``outputs``
    (an entry without them is stale for a caller that declares them).
    ``require_null_counts`` makes an entry without ``null_counts`` stale (see
    ``member_stats`` in :meth:`LakeWriter.write_group`). With
    ``min_converter_revision`` an entry whose ``converter_revision`` is lower
    (absent counts as 0) is stale. With a typed ``contract`` the entry must also
    carry ``schema_version`` 2, the contract's id and the SHA-256 of its TOML.
    ``period`` (``"YYYY-MM"``) is compared when given; ``None`` compares nothing,
    unless ``strict_period`` (the writers): then the entry's period must be
    exactly ``period``, and ``None`` means the entry has none.
    """
    if not isinstance(entry, Mapping) or entry.get("origin_sha256") != sha256:
        return False
    if (period is not None or strict_period) and entry.get(ENTRY_PERIOD) != period:
        return False
    if contract is not None and contract.conformado:
        if any(entry.get(k) != v for k, v in _typed_entry_fields(contract).items()):
            return False
    if min_converter_revision is not None and (
        _revision_of(entry.get("converter_revision")) < min_converter_revision
    ):
        return False
    if require_null_counts and not isinstance(entry.get("null_counts"), Mapping):
        return False
    if contract_version is not None and entry.get("contract_version") != (
        contract_version
    ):
        return False
    if converter_version is not None and entry.get("converter_version") != (
        converter_version
    ):
        return False
    if origin_outputs is not None and _parse_outputs(entry.get("outputs")) != (
        _normalize_outputs(origin_outputs)
    ):
        return False
    return all(entry.get(k) == v for k, v in (columns or {}).items())


def member_matches(
    path: Path,
    group_key: str,
    key: str,
    sha256: str,
    *,
    layout_version: int = LAYOUT_VERSION,
    contract_version: int | None = None,
    converter_version: str | None = None,
    origin_outputs: Collection[str] | None = None,
    min_converter_revision: int | None = None,
    contract: DataContract | None = None,
    period: str | date | None = None,
    strict_period: bool = False,
) -> bool:
    """Whether member ``key`` is in the grouped file ``path`` with ``sha256``.

    ``key`` is the member's key in ``quantilica.members``: ``file_key(src)``, or
    a composite key (``composite_file_key``) for a member of a ZIP. With
    ``contract_version``/``converter_version`` the recorded versions must match
    too; see :func:`_entry_is_current` for the rule on entries without them, which
    also holds for ``origin_outputs``. ``min_converter_revision`` as in
    :func:`origin_matches`. ``period`` (see :class:`GroupMember`) must equal the
    entry's when given; with ``strict_period`` it is always compared (``None``
    then requires an entry without a period, as the writers do).
    """
    if not path.is_file():
        return False
    if _footer(path).get(META_LAYOUT) != str(layout_version):
        return False
    members = _members(path, group_key) or {}
    return _entry_is_current(
        members.get(key),
        sha256,
        contract_version=contract_version,
        converter_version=converter_version,
        origin_outputs=origin_outputs,
        min_converter_revision=min_converter_revision,
        contract=contract,
        period=_normalize_period(period),
        strict_period=strict_period,
    )


def _existing_ancestor(path: Path) -> Path:
    while not path.exists() and path != path.parent:
        path = path.parent
    return path


def _same_volume(a: Path, b: Path) -> bool:
    """Whether ``a`` and ``b`` (or their nearest existing ancestors) share a device."""
    try:
        return (
            os.stat(_existing_ancestor(a)).st_dev
            == os.stat(_existing_ancestor(b)).st_dev
        )
    except OSError:
        return False


def _copy_to(tmp: Path, hop_dir: Path) -> Path:
    """Copy ``tmp`` into ``hop_dir`` (flushed to disk); returns the copy's path."""
    hop_dir.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=hop_dir, prefix=".", suffix=TMP_SUFFIX)
    os.close(fd)
    hop = Path(name)
    try:
        shutil.copyfile(tmp, hop)
        with open(hop, "rb+") as fh:
            os.fsync(fh.fileno())
    except BaseException:
        hop.unlink(missing_ok=True)
        raise
    return hop


def _rmdir_if_empty_tmp(directory: Path) -> None:
    """Remove a ``.tmp`` directory that a cross-volume copy left empty."""
    if directory.name == TMP_DIRNAME:
        try:
            directory.rmdir()
        except OSError:
            pass


_CROSS_VOLUME_ERRNOS = frozenset(
    {errno.EXDEV, errno.EINVAL, errno.ENOTSUP, errno.EPERM}
)


def _durable_replace(tmp: Path, final: Path, hop_dir: Path | None = None) -> None:
    """``os.replace`` after flushing ``tmp`` to disk.

    Without the flush, a power loss right after the rename can leave ``final``
    with a truncated body (seen on Windows: "Parquet magic bytes not found"),
    and in a grouped file the old per-member files are already gone.

    When ``tmp`` is on another volume (the scratch directory), the rename is
    not possible: the file is copied next to ``final`` first (into ``hop_dir``,
    which must be on ``final``'s volume; default ``final``'s directory) and the
    rename is done there, so ``final`` is never seen half written. The volumes
    are compared by device before the rename is tried; a rename that fails with
    ``EXDEV``, ``EINVAL``, ``ENOTSUP`` or ``EPERM`` (what a virtual or network
    disk says for "not on the same volume") also falls back to the copy. Any
    other error (a ``PermissionError`` on an open file, ``ENOSPC``) is raised.
    An empty ``.tmp`` directory left by the copy is removed.
    """
    with open(tmp, "rb+") as fh:
        os.fsync(fh.fileno())
    if _same_volume(tmp, final):
        try:
            os.replace(tmp, final)
            return
        except OSError as exc:
            if exc.errno not in _CROSS_VOLUME_ERRNOS:
                raise
    hop_dir = hop_dir or final.parent
    hop = _copy_to(tmp, hop_dir)
    try:
        os.replace(hop, final)
    except BaseException:
        hop.unlink(missing_ok=True)
        raise
    finally:
        _rmdir_if_empty_tmp(hop_dir)
    tmp.unlink(missing_ok=True)


def _kv_options(meta: dict[str, str]) -> str:
    kv = ", ".join(f"{_lit(k)}: {_lit(v)}" for k, v in meta.items())
    return f"{parquet_options().duckdb()}, KV_METADATA {{{kv}}}"


def _ordered_members(
    sort_by: Sequence[str],
    columns: Iterable[str],
    entries: Mapping[str, Mapping[str, Any]],
) -> list[str] | None:
    """Member keys in the order of ``sort_by``, when it can be had without a sort.

    A member's rows have one value in each member column and in ``_origem`` (its
    key), so when every ``sort_by`` column is one of those the order of the
    members *is* the order of the rows, and the rows only have to be written
    member after member. Returns the keys sorted by the ``sort_by`` values (ties,
    which need ``sort_by`` without ``_origem``, broken by the key, so the result
    does not depend on the order of ``entries``), or ``None`` when the sort is
    needed: a ``sort_by`` column that is a data column, or a member whose entry
    has no text value for one of them.
    """
    if not sort_by:
        return None
    constant = {*columns, ORIGIN_COLUMN}
    if not all(c in constant for c in sort_by):
        return None
    ranked: list[tuple[tuple[str, ...], str]] = []
    for key, entry in entries.items():
        values = [key if c == ORIGIN_COLUMN else entry.get(c) for c in sort_by]
        if not all(isinstance(v, str) for v in values):
            return None
        ranked.append((tuple(values), key))  # type: ignore[arg-type]
    ranked.sort()
    return [key for _, key in ranked]


def _ordered_files(
    order: Sequence[str], staged: Mapping[str, Path], whole: Sequence[Path] | None
) -> list[Path] | None:
    """Files that, read in this order, hold the rows of ``order`` member by member.

    A staged member is its file. The kept members are read from the existing
    file(s) ``whole`` as they are, which only gives the right rows and order
    when all of its members are kept and they come together in ``order``, in
    the order the file already has (the caller proves the last on what it
    wrote); otherwise ``None``. A kept member cannot be read alone: a filter on
    ``_origem`` goes into the Parquet scan, and a filtered scan on several threads
    does not return the row groups in order (DuckDB 2.0). The files are read
    with one ``read_parquet`` of the list, in as much memory as one scan; the
    alternatives (a ``UNION ALL`` of the members) hold the rows of the later
    branches until the earlier are written, as much as the sort they replace.
    """
    kept = [i for i, key in enumerate(order) if key not in staged]
    if kept and (whole is None or kept != list(range(kept[0], kept[0] + len(kept)))):
        return None
    files: list[Path] = []
    for i, key in enumerate(order):
        if key in staged:
            files.append(staged[key])
        elif i == kept[0]:
            files.extend(whole or ())
    return files


def _ordered_select(conn, reference: str, files: Sequence[Path]) -> str:
    """``SELECT`` of ``files`` in order, with the columns of ``reference``.

    ``reference`` is the query the unordered write would run: its columns (names
    and order, from the plan; nothing is executed) are the ones the file has,
    whichever file comes first.
    """
    names = [
        r[0] for r in conn.execute(f"DESCRIBE SELECT * FROM ({reference})").fetchall()
    ]
    cols = ", ".join(_ident(c) for c in names)
    listed = "[" + ", ".join(_lit(str(f)) for f in files) + "]"
    return (
        f"SELECT {cols} FROM read_parquet({listed}, "
        "hive_partitioning=false, union_by_name=true)"
    )


def _origin_runs_match(path: Path, expected: Sequence[tuple[str, int]]) -> bool:
    """Whether the rows of ``path`` are the members ``expected``, one after another.

    ``expected`` is ``(key, rows)`` in order. Reads only ``_origem``. The ordered
    write relies on DuckDB keeping the order of the files it reads; this proves
    it on the file written, and the caller sorts instead when it does not hold.
    """
    import pyarrow.compute as pc

    want = iter(expected)
    open_run: list[Any] | None = None  # [key, rows] still growing

    def closes(key: str, rows: int) -> bool:
        return next(want, None) == (key, rows)

    for batch in pq.ParquetFile(path).iter_batches(
        batch_size=1 << 20, columns=[ORIGIN_COLUMN]
    ):
        arr = batch.column(0)
        n = len(arr)
        if n == 0:
            continue
        # funções de pyarrow.compute são geradas em tempo de execução (sem stubs)
        diff = pc.not_equal(arr.slice(1), arr.slice(0, n - 1))  # pyright: ignore[reportAttributeAccessIssue]
        cuts = pc.indices_nonzero(diff)  # pyright: ignore[reportAttributeAccessIssue]
        starts = [0, *(i + 1 for i in cuts.to_pylist())]
        ends = [*starts[1:], n]
        for key, start, end in zip(
            arr.take(starts).to_pylist(), starts, ends, strict=True
        ):
            if open_run is not None and open_run[0] == key and start == 0:
                open_run[1] += end - start
                continue
            if open_run is not None and not closes(*open_run):
                return False
            open_run = [key, end - start]
    if open_run is not None and not closes(*open_run):
        return False
    return next(want, None) is None


def _member_literal(name: str, value: str) -> pl.Expr:
    """Literal text column for a member column."""
    if not isinstance(value, str):
        raise TypeError(f"member column {name!r}: expected str, got {value!r}")
    return pl.lit(value, dtype=pl.String).alias(name)


def _version_fields(
    contract_version: int | None,
    converter_version: str | None,
    converter_revision: int | None = None,
) -> dict[str, Any]:
    """The versions to record in a ``quantilica.members`` entry (only those given)."""
    out: dict[str, Any] = {}
    if contract_version is not None:
        out["contract_version"] = contract_version
    if converter_version is not None:
        out["converter_version"] = converter_version
    if converter_revision is not None:
        out["converter_revision"] = converter_revision
    return out


def _null_counts(conn, path: Path, skip: Collection[str]) -> dict[str, int]:
    """Exact nulls of each column of the staged Parquet ``path`` except ``skip``.

    One DuckDB aggregation (``count(*) - count(col)``), streamed over the file,
    so a member never has to fit in memory. Only the columns the file has appear.
    """
    source = f"read_parquet({_lit(str(path))}, hive_partitioning=false)"
    names = [
        r[0]
        for r in conn.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()
        if r[0] not in skip
    ]
    if not names:
        return {}
    items = ", ".join(f"count(*) - count({_ident(n)})" for n in names)
    row = conn.execute(f"SELECT {items} FROM {source}").fetchall()[0]
    return {n: int(v or 0) for n, v in zip(names, row, strict=True)}


def _group_files(directory: Path, group_key: str) -> list[tuple[Path, dict, int]]:
    """``(path, footer, rows)`` of the files of ``group_key``, one open each."""
    if not directory.is_dir():
        return []
    pattern = re.compile(rf"^{re.escape(group_key)}(?:-(\d{{3}}))?\.parquet$")
    found = []
    for path in sorted(directory.glob("*.parquet")):
        if not pattern.match(path.name):
            continue
        try:
            meta = pq.ParquetFile(path).metadata
        except (OSError, pa.ArrowException):
            continue
        footer = footer_from_metadata(meta)
        if footer.get(META_FILE_KEY) == group_key:
            found.append((path, footer, meta.num_rows))
    return found


def _canonical_type(conn, dtype: str | pl.DataType) -> str:
    """DuckDB's canonical name of a type given as a DuckDB name or a Polars dtype."""
    name = dtype if isinstance(dtype, str) else _duckdb_type(dtype)
    try:
        return conn.execute(f"SELECT typeof(CAST(NULL AS {name}))").fetchall()[0][0]
    except Exception as exc:  # duckdb.Error
        raise LakeError(f"schema: unknown type {dtype!r}") from exc


def _describe(conn, source: str) -> dict[str, str]:
    """``{column: type}`` of ``read_parquet(source)``; ``source`` is a SQL literal."""
    rows = conn.execute(
        f"DESCRIBE SELECT * FROM read_parquet({source}, hive_partitioning=false, "
        "union_by_name=true)"
    ).fetchall()
    # DuckDB names the type of an all-null column ``"NULL"`` (with the quotes).
    return {r[0]: ("NULL" if r[1] == '"NULL"' else r[1]) for r in rows}


def _unify_types(
    sources: Sequence[tuple[str, Mapping[str, str]]], wanted: Mapping[str, str]
) -> dict[str, str]:
    """The column types to cast to: ``wanted``, plus the divergences that are safe.

    A column of type ``NULL`` (all null) takes the type the column has in the
    other sources, and ``TIMESTAMP_NS`` meeting ``TIMESTAMP`` becomes
    ``TIMESTAMP`` and ``TIME_NS`` meeting ``TIME`` becomes ``TIME`` (the cast is
    checked for loss). Any other divergence is left
    for :func:`_check_same_schema` to refuse.
    """
    seen: dict[str, list[str]] = {}
    for _label, desc in sources:
        for column, kind in desc.items():
            seen.setdefault(column, []).append(kind)
    targets = dict(wanted)
    for column, kinds in seen.items():
        if column in wanted:
            continue
        real = {k for k in kinds if k != "NULL"}
        if len(real) == 1 and "NULL" in kinds:
            targets[column] = next(iter(real))
        elif real == {"TIMESTAMP", "TIMESTAMP_NS"}:
            targets[column] = "TIMESTAMP"
        elif real == {"TIME", "TIME_NS"}:
            targets[column] = "TIME"
    return targets


_INTEGER_ORDER = ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT")


def _widest_type(kinds: Collection[str]) -> str:
    """One type for a column that members carry with different types.

    The widest signed integer, ``TIMESTAMP`` for ``TIMESTAMP_NS`` meeting it
    (``TIME`` for ``TIME_NS``), and ``VARCHAR`` for anything else (``2019`` next to
    ``2019/2020``): the cast back is checked by the group like every other cast.
    """
    real = set(kinds) - {"NULL"}
    if len(real) <= 1:
        return next(iter(real), "VARCHAR")
    if real == {"TIMESTAMP", "TIMESTAMP_NS"}:
        return "TIMESTAMP"
    if real == {"TIME", "TIME_NS"}:
        return "TIME"
    if real <= set(_INTEGER_ORDER):
        return max(real, key=_INTEGER_ORDER.index)
    return "VARCHAR"


def _needs_cast(
    present: Mapping[str, str], targets: Mapping[str, str], fill: Mapping[str, str]
) -> bool:
    return any(c in present and present[c] != t for c, t in targets.items()) or any(
        c not in present for c in fill
    )


def _apply_targets(
    present: Mapping[str, str], targets: Mapping[str, str], fill: Mapping[str, str]
) -> dict[str, str]:
    """The description of a source after :func:`_schema_select`."""
    out = dict(present)
    for column, kind in targets.items():
        if column in present or column in fill:
            out[column] = kind
    return out


def _schema_select(
    present: Mapping[str, str], targets: Mapping[str, str], fill: Mapping[str, str]
) -> str:
    """Select list casting the ``targets`` present (nulls for a missing ``fill``)."""
    items = []
    for column, kind in targets.items():
        if column in present:
            items.append(f"CAST({_ident(column)} AS {kind}) AS {_ident(column)}")
        elif column in fill:
            items.append(f"CAST(NULL AS {kind}) AS {_ident(column)}")
    items += [_ident(c) for c in present if c not in targets]
    return ", ".join(items)


def _check_roundtrip(
    conn,
    label: str,
    source: str,
    present: Mapping[str, str],
    targets: Mapping[str, str],
) -> None:
    """Refuse a cast that loses information.

    Counts the rows whose non-null value, cast to the target type and back to
    the original one, is not the original (a ``DOUBLE`` rounded to ``BIGINT``,
    ``'007'`` made ``7``, a ``DECIMAL`` losing scale, a ``TIMESTAMP`` cut to a
    ``DATE``, a value the target cannot hold). Widening casts pass.
    """
    checks = {
        c: (present[c], t)
        for c, t in targets.items()
        if c in present and present[c] not in ("NULL", t)
    }
    if not checks:
        return
    counts = ", ".join(
        f"count(*) FILTER (WHERE {_ident(c)} IS NOT NULL AND "
        f"TRY_CAST(TRY_CAST({_ident(c)} AS {t}) AS {s}) IS DISTINCT FROM {_ident(c)})"
        for c, (s, t) in checks.items()
    )
    row = conn.execute(f"SELECT {counts} FROM {source}").fetchall()[0]
    for (column, (was, now)), lost in zip(checks.items(), row, strict=True):
        if lost:
            raise LakeError(
                f"{label}: casting column {column!r} from {was} to {now} loses "
                f"information in {lost} row(s) (checked by casting back)"
            )


def _check_same_schema(
    who: str, desc: Mapping[str, str], reference: Mapping[str, str], label: str
) -> None:
    """Refuse a member (``who``) whose columns or types differ from the group's."""
    for column, kind in desc.items():
        if column not in reference:
            raise LakeError(
                f"{who} has column {column!r} ({kind}) that the group "
                f"({label}) does not have; declare it in `schema` to fill it with "
                "nulls in the others"
            )
        if reference[column] != kind:
            raise LakeError(
                f"{who}: column {column!r} is {kind} but the group "
                f"({label}) has {reference[column]}; declare the type in `schema` "
                "to cast every member to it"
            )
    for column, kind in reference.items():
        if column not in desc:
            raise LakeError(
                f"{who} has no column {column!r} ({kind} in the group, "
                f"{label}); declare it in `schema` to fill it with nulls"
            )


def _refuse_member_named(src: Path, names: Iterable[str], own: set[str]) -> None:
    """A data column with the name of a member column would be silently lost.

    The names are compared ignoring case: ``UF`` next to the member column ``uf``
    would reach DuckDB, which matches names that way and writes ``uf_1``. The
    writer refuses instead of renaming (as it does for a partition key): the
    member columns are the caller's own metadata, and a second column whose name
    comes from them would be a schema nobody declared.
    """
    folded = {_fold(o) for o in own}
    if clash := sorted(n for n in names if _fold(n) in folded):
        raise LakeError(
            f"{src.name}: data column(s) {clash} have the name of a member column "
            "(or of the provenance column), ignoring case; rename them in the "
            "member's data"
        )


# --- data columns that collide with a partition key --------------------------------
#
# DuckDB (and so every reader that creates the view of ``duckdb_view_sql``) matches
# column names without regard to case: with ``hive_partitioning`` the value of the
# folder ``ano=2021`` replaces a data column called ``Ano``, and the file's own
# values are lost on read. The rule is the same in every write path, and it does
# not depend on the values, so that every file of a dataset has the same schema:
#
# * a column whose name differs from the key only in case (``Ano``, ``ANO``; DuckDB
#   keeps blanks, so `` Ano`` is a different name) is always renamed
#   ``<name in lower case>_dado``;
# * a column named exactly like the key (``ano``) is dropped when it repeats the
#   partition on every row, and renamed the same way when some row differs (the
#   only case that reads the data: one aggregated query over that column).
#
# When several columns collide with one key the names are numbered in the order of
# the original names: ``ANO`` gives ``ano_dado`` and ``Ano`` gives ``ano_dado_2``.
# The numbering is per file, so ``ano_dado`` can be ``ANO`` in one file and ``Ano`` in
# another (the footer note says which).
# The exact-name column, whose fate depends on the data, is numbered after them, so
# the names of the others never depend on it.

META_PARTITION_RENAMED = "quantilica.partition_renamed"
_DADO_SUFFIX = "_dado"
# Entry field of ``quantilica.members``: the columns that member renamed.
ENTRY_PARTITION_RENAMED = "partition_renamed"


def _fold(name: str) -> str:
    """The name as DuckDB matches it: lower case, blanks kept (``" ano"`` differs)."""
    return name.lower()


def _partition_clashes(
    names: Iterable[str], keys: Iterable[str]
) -> list[tuple[str, str]]:
    """``(column, partition key)`` for each column whose name folds to a key's."""
    by_fold = {_fold(key): key for key in keys}
    return [(n, by_fold[_fold(n)]) for n in names if _fold(n) in by_fold]


def _dado_name(column: str, taken: set[str]) -> str:
    """``<column folded>_dado`` (``_2``, ``_3``... when taken), added to ``taken``."""
    base = f"{_fold(column)}{_DADO_SUFFIX}"
    name, n = base, 1
    while _fold(name) in taken:
        n += 1
        name = f"{base}_{n}"
    taken.add(_fold(name))
    return name


@dataclass(frozen=True)
class _PartitionClash:
    """What the writer does with one data column that collides with a partition.

    ``rename`` is ``None`` for an exact-name column that repeats the partition
    (dropped), else the new name. ``differing`` counts the rows that differ from
    the partition (only measured for an exact-name column).
    """

    column: str
    key: str
    rename: str | None
    differing: int = 0

    def record(self) -> dict[str, str]:
        return {"to": self.rename or "", "partition": self.key}


def _plan_clashes(
    clashes: Sequence[tuple[str, str]],
    differing: Mapping[str, int],
    taken: Iterable[str],
) -> list[_PartitionClash]:
    """Decide each colliding column; ``differing`` has the exact-name ones."""
    names = {_fold(n) for n in taken}
    ordered = sorted(clashes, key=lambda c: (c[0] == c[1], c[0]))  # exact last
    plan = []
    for column, key in ordered:
        if column == key:
            rows = differing.get(column, 1)
            rename = _dado_name(column, names) if rows else None
            plan.append(_PartitionClash(column, key, rename, rows))
        else:
            plan.append(_PartitionClash(column, key, _dado_name(column, names)))
    return plan


def _log_clashes(label: str, plan: Sequence[_PartitionClash]) -> None:
    for c in plan:
        if c.rename is None:
            continue
        why = (
            f"differs from it in {c.differing} row(s)"
            if c.column == c.key
            else "differs from it in case"
        )
        logger.warning(
            "lake: %s: column %r collides with partition %r and %s; written as %r",
            label,
            c.column,
            c.key,
            why,
            c.rename,
        )


def _renamed_record(plan: Sequence[_PartitionClash]) -> dict[str, dict[str, str]]:
    return {c.column: c.record() for c in plan if c.rename is not None}


def _duckdb_legacy_clashes(
    conn, parts: Sequence[Path], types: Mapping[str, str]
) -> set[str]:
    """DuckDB column names in ``parts`` that collide with a partition key.

    DuckDB deduplicates Parquet column names case-insensitively on read (e.g.
    renaming a second ``Ano`` alongside ``ano`` to ``Ano_1``), so matching by
    name after reading misses the renamed duplicate. Mapping each part's
    physical Parquet schema by position catches every colliding column.
    """
    folds = {_fold(k) for k in types}
    drop: set[str] = set()
    logged: list[str] = []
    for part in parts:
        physical = pq.read_schema(part).names
        if not any(_fold(c) in folds for c in physical):
            continue
        duck_cols = list(_describe(conn, _lit(str(part))))
        for idx, name in enumerate(physical):
            if _fold(name) in folds:
                logged.append(name)
                if idx < len(duck_cols):
                    drop.add(duck_cols[idx])
    if logged:
        logger.warning(
            "lake: dropping column(s) %s of the existing file, which collide with "
            "a partition key; their old values are not carried over",
            logged,
        )
    return drop


def _renamed_field(plan: Sequence[_PartitionClash]) -> dict[str, Any]:
    """The ``partition_renamed`` field of a member's entry (nothing if none)."""
    record = _renamed_record(plan)
    return {ENTRY_PARTITION_RENAMED: record} if record else {}


def _renamed_footer(
    records: Iterable[Mapping[str, Mapping[str, str]]],
) -> str | None:
    """JSON for ``quantilica.partition_renamed``: ``{column: {to, partition}}``.

    The union of the records of the members the file holds, so a member that was
    replaced or removed takes its renames with it.
    """
    merged: dict[str, Any] = {}
    for record in records:
        merged.update(record)
    return json.dumps(merged, sort_keys=True, ensure_ascii=False) if merged else None


def _renamed_targets(records: Iterable[Mapping[str, Mapping[str, str]]]) -> set[str]:
    return {v["to"] for record in records for v in record.values() if v.get("to")}


# How a partition value is compared with a data value, by the partition's type:
# numerically for the numeric types (``2016.0`` and ``02016`` are 2016), as text
# trimmed but otherwise exact for the rest (``"007"`` is not ``"7"``); a boolean
# data value compares in lower case. Empty text and NaN are null.
def _partition_kind(declared: str) -> str:
    try:
        duck = _partition_type("", declared)[0]
    except LakeError:
        return "text"
    if duck in {"BIGINT", "SMALLINT", "DOUBLE"}:
        return "numeric"
    return "bool" if duck == "BOOLEAN" else "text"


def _partition_text(value: Any) -> str | None:
    if value is None or value == "" or value == HIVE_DEFAULT_PARTITION:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    return str(value).strip()


def _as_float(text: str) -> float | None:
    try:
        return float(text)
    except ValueError:
        return None


def _polars_mismatch(column: str, dtype: Any, kind: str, value: Any) -> pl.Expr:
    """Boolean expression: the row has a value that is not the partition's."""
    col = pl.col(column)
    textual = dtype in (pl.String, pl.Categorical) or isinstance(dtype, pl.Enum)
    numeric = bool(dtype.is_numeric())
    if not (textual or numeric or dtype == pl.Boolean or dtype.is_temporal()):
        return col.is_not_null()  # Binary, Duration, nested...: never equal
    text = col.cast(pl.String, strict=False).str.strip_chars() if textual else None
    if text is not None:
        present = text.is_not_null() & (text != "") & (text.str.to_lowercase() != "nan")
    elif dtype.is_float():
        present = col.is_not_null() & ~col.is_nan()
    else:
        present = col.is_not_null()
    pv = _partition_text(value)
    if pv is None:
        return present
    if dtype == pl.Boolean:
        equal = (
            pl.lit(False)
            if kind == "numeric"
            else col.cast(pl.String).str.to_lowercase() == pv.lower()
        )
    elif kind == "numeric":
        number = _as_float(pv)
        if number is None or not (textual or numeric):
            equal = pl.lit(False)
        else:
            base = text if text is not None else col
            equal = base.cast(pl.Float64, strict=False) == number
    elif kind == "bool":
        equal = (
            text.str.to_lowercase() == pv.lower() if text is not None else pl.lit(False)
        )
    elif numeric and _as_float(pv) is not None:
        # a number against a varchar partition ("01") compares as a number too
        equal = col.cast(pl.Float64, strict=False) == _as_float(pv)
    else:
        base = text if text is not None else col.cast(pl.String, strict=False)
        equal = base == pv
    return present & ~equal.fill_null(False)


def _polars_resolve_partitions(
    data: pl.DataFrame | pl.LazyFrame,
    partitions: Mapping[str, Any],
    types: Mapping[str, str],
    *,
    reserved: Iterable[str] = (),
    label: str = "",
) -> tuple[pl.DataFrame | pl.LazyFrame, list[_PartitionClash]]:
    """Apply the rule above to a frame; ``types`` is the declared type per key.

    Nothing is read unless a column is named exactly like a key; then the check is
    one aggregated query over those columns (a LazyFrame is scanned for them once
    more, streaming; the frame itself is not collected).
    """
    keys = list(types)
    lazy = isinstance(data, pl.LazyFrame)
    schema = data.collect_schema() if lazy else data.schema
    clashes = _partition_clashes(schema.names(), keys)
    if not clashes:
        return data, []
    checks = [
        _polars_mismatch(
            column, schema[column], _partition_kind(types[key]), partitions.get(key)
        )
        .sum()
        .alias(column)
        for column, key in clashes
        if column == key
    ]
    differing: dict[str, int] = {}
    if checks:
        frame = data.lazy() if not lazy else data
        try:
            row = _collect_streaming(frame.select(checks)).row(0, named=True)
        except pl.exceptions.PolarsError:  # cannot compare: keep it as data
            row = {c.meta.output_name(): 1 for c in checks}
        differing = {c: int(n or 0) for c, n in row.items()}
    plan = _plan_clashes(clashes, differing, [*schema.names(), *keys, *reserved])
    drop = [c.column for c in plan if c.rename is None]
    rename = {c.column: c.rename for c in plan if c.rename is not None}
    if drop:
        data = data.drop(drop)
    if rename:
        data = data.rename(rename)
    _log_clashes(label, plan)
    return data, plan


def _collect_streaming(frame: pl.LazyFrame) -> pl.DataFrame:
    try:
        return frame.collect(engine="streaming")
    except TypeError:  # Polars before the ``engine`` argument
        return frame.collect()


def _sql_double(number: float) -> str:
    """A DOUBLE literal that is valid SQL for ``inf`` and ``nan`` too."""
    return f"CAST({_lit(str(number))} AS DOUBLE)"


def _duck_mismatch(column: str, duck_type: str, kind: str, value: Any) -> str:
    """SQL condition: the row has a value that is not the partition's."""
    c = _ident(column)
    t = duck_type.upper()
    if t == "VARCHAR":
        category = "text"
    elif t == "BOOLEAN":
        category = "bool"
    elif t in {"FLOAT", "DOUBLE", "REAL"}:
        category = "float"
    elif t.startswith("DECIMAL") or t in _DUCK_INTEGERS:
        category = "number"
    elif t in {"DATE", "TIME"} or t.startswith("TIMESTAMP"):
        category = "temporal"
    else:
        return f"{c} IS NOT NULL"  # BLOB, INTERVAL, nested...: never equal
    if category == "text":
        present = f"{c} IS NOT NULL AND trim({c}) <> '' AND lower(trim({c})) <> 'nan'"
    elif category == "float":
        present = f"{c} IS NOT NULL AND NOT isnan({c})"
    else:
        present = f"{c} IS NOT NULL"
    pv = _partition_text(value)
    if pv is None:
        return present
    if category == "bool":
        equal = (
            "FALSE"
            if kind == "numeric"
            else f"lower(CAST({c} AS VARCHAR)) = {_lit(pv.lower())}"
        )
    elif kind == "numeric" or (
        kind == "text" and category in {"number", "float"} and _as_float(pv) is not None
    ):
        # a number against a varchar partition ("01") compares as a number too
        number = _as_float(pv)
        if number is None or category in {"temporal", "bool"}:
            equal = "FALSE"
        elif category == "text":
            equal = f"TRY_CAST(trim({c}) AS DOUBLE) = {_sql_double(number)}"
        else:
            equal = f"CAST({c} AS DOUBLE) = {_sql_double(number)}"
    elif kind == "bool":
        equal = (
            f"lower(trim({c})) = {_lit(pv.lower())}" if category == "text" else "FALSE"
        )
    elif category == "text":
        equal = f"trim({c}) = {_lit(pv)}"
    else:
        equal = f"CAST({c} AS VARCHAR) = {_lit(pv)}"
    return f"({present}) AND NOT coalesce({equal}, FALSE)"


_DUCK_INTEGERS = frozenset(
    {
        "TINYINT",
        "SMALLINT",
        "INTEGER",
        "BIGINT",
        "HUGEINT",
        "UTINYINT",
        "USMALLINT",
        "UINTEGER",
        "UBIGINT",
        "UHUGEINT",
    }
)


def _duckdb_resolve_partitions(
    conn: Any,
    source: str,
    columns: Sequence[tuple[str, str]],
    partitions: Mapping[str, Any],
    types: Mapping[str, str],
    *,
    reserved: Iterable[str] = (),
    label: str = "",
) -> tuple[list[tuple[str, str]], list[_PartitionClash]]:
    """``columns`` (``(source, output)`` pairs) without the partition collisions.

    The same rule as :func:`_polars_resolve_partitions`; ``source`` is a ``FROM``
    item. Only a column named exactly like a key is read: one aggregated query.
    """
    keys = list(types)
    clashes = _partition_clashes((out for _, out in columns), keys)
    if not clashes:
        return list(columns), []
    source_of = {out: src for src, out in columns}
    exact = [(c, k) for c, k in clashes if c == k]
    differing: dict[str, int] = {}
    if exact:
        described = {
            r[0]: r[1]
            for r in conn.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()
        }
        exprs = []
        for c, k in exact:
            name = source_of[c]
            kind = _partition_kind(types[k])
            cond = _duck_mismatch(
                name, described.get(name, ""), kind, partitions.get(k)
            )
            exprs.append(f"count(*) FILTER (WHERE {cond})")
        row = conn.execute(f"SELECT {', '.join(exprs)} FROM {source}").fetchone()
        differing = {c: int(n or 0) for (c, _), n in zip(exact, row, strict=True)}
    plan = _plan_clashes(
        clashes, differing, [*(out for _, out in columns), *keys, *reserved]
    )
    new = {c.column: c for c in plan}
    result = []
    for src, out in columns:
        clash = new.get(out)
        if clash is None:
            result.append((src, out))
        elif clash.rename is not None:
            result.append((src, clash.rename))
    _log_clashes(label, plan)
    return result, plan


@dataclass(frozen=True)
class _OriginRecord:
    """What one Parquet footer says about one raw file (see ``origin_recorded``).

    ``entry`` is the ``quantilica.members`` entry for a grouped file and ``None``
    for a file written per raw file, where the same facts sit in the footer's own
    keys (``contract_version`` is then the footer's text, ``None`` when absent).
    """

    path: Path
    file_key: str | None
    sha256: str | None
    layout: str | None
    converted_at: str | None
    contract_version: str | None
    entry: Mapping[str, Any] | None
    # The Parquet's own output id (``output_id``) and what it declares about the
    # raw file's outputs (``None``: nothing, or something malformed).
    output_id: str | None = None
    outputs: tuple[str, ...] | None = None
    converter: str | None = None
    # ``converter_revision`` of the file (or of the member's entry); 0 if absent.
    converter_revision: int = 0


# A directory whose modification time is newer than this when it is listed may
# still change within the same clock tick (or the file system's coarser
# resolution: 1-2 s on some), so it is listed again until it ages past it.
_ORIGIN_RACY_NS = 3_000_000_000


@dataclass
class _DirListing:
    """One dataset directory as ``LakeWriter._sync_origins`` last listed it."""

    mtime_ns: int
    trusted: bool  # old enough that an unchanged mtime means unchanged content
    subdirs: tuple[str, ...]
    files: dict[str, tuple[int, int]]  # Parquet path -> (size, mtime_ns)


# --- writer ------------------------------------------------------------------------


class LakeWriter:
    """Write raw files into one dataset of the lake.

    Every write is idempotent per ``file_key`` (same ``sha256``, layout version
    and contract version is skipped unless ``force``), holds the dataset lock,
    publishes with ``os.replace`` and keeps ``_dataset.json`` up to date.

    Publishing a multi-part output replaces the parts one at a time, highest
    number first, and only then deletes the leftovers of a previous, larger
    split. A crash in between leaves a set that :func:`origin_matches` rejects,
    so the next run reconverts. The lake is not transactional across files:
    a concurrent reader may briefly see old and new parts together.

    Args:
        dataset_dir: ``<lake>/<source_id>/<dataset_id>``.
        descriptor: Descriptor to maintain in ``_dataset.json``. The writer
            works on a copy. Empty ``partition_keys`` are adopted from the
            first write.
        force: Reconvert even when the origin is already in the lake.
        max_part_bytes: Split the output into ``-NNN`` parts of about this
            size. ``None`` writes a single file.
        converter_revision: A comparable revision of what the converter writes
            (a non-negative integer the converter raises when its output
            changes: a layout, a column rule). Recorded in every Parquet it
            writes (``quantilica.converter_revision``, or ``converter_revision``
            in a grouped member's entry); a file written without it counts as
            revision 0. ``None`` records nothing. It changes no decision by
            itself.
        if_converter_older: Opt-in. When true, a raw file whose output was
            recorded with a revision lower than ``converter_revision`` is
            reconverted even though its digest, layout and contract match: the
            skip tests (:meth:`is_current` and the other ``is_current_*``,
            :meth:`origin_recorded`, :meth:`origin_complete`, the writes) treat
            it as stale. A higher or equal recorded revision is current. Without
            ``converter_revision`` (or with 0) nothing can be older, so it does
            nothing. ``None`` (the default) reads the environment variable
            ``QUANTILICA_IF_CONVERTER_OLDER`` (``1``/``true``/``yes``/``on``),
            which is how ``lake build`` and a converter's
            ``convert --if-converter-older`` reach a writer the fetcher creates;
            ``False`` ignores the variable.
            With neither set the behavior is the same as before the option
            existed. The tag passed as ``converter=`` is compared, as before,
            only where a caller asks (:meth:`origin_complete`).
    """

    def __init__(
        self,
        dataset_dir: Path,
        descriptor: DatasetDescriptor,
        *,
        force: bool = False,
        max_part_bytes: int | None = None,
        converter_revision: int | None = None,
        if_converter_older: bool | None = None,
    ) -> None:
        if descriptor.partition_source != "file":
            raise NotImplementedError(
                "partition_source='rows' is not supported by LakeWriter yet."
            )
        if max_part_bytes is not None and max_part_bytes <= 0:
            raise ValueError("max_part_bytes must be positive.")
        if converter_revision is not None and (
            isinstance(converter_revision, bool)
            or not isinstance(converter_revision, int)
            or converter_revision < 0
        ):
            raise ValueError("converter_revision must be a non-negative integer.")
        self.dataset_dir = Path(dataset_dir)
        self.descriptor = replace(
            descriptor,
            partition_keys=list(descriptor.partition_keys),
            partition_types=dict(descriptor.partition_types),
        )
        self.force = force
        self.max_part_bytes = max_part_bytes
        self.converter_revision = converter_revision
        self.if_converter_older = (
            _env_flag(IF_CONVERTER_OLDER_ENV)
            if if_converter_older is None
            else if_converter_older
        )
        # Footer index (see ``_sync_origins``): what each Parquet's footer says,
        # keyed by path with the (size, mtime_ns) it was read at; the directory
        # listings that tell when to look again; and ``{origin name: {path:
        # record}}`` kept in step with both.
        self._origin_files: dict[
            str, tuple[tuple[int, int], list[tuple[str, _OriginRecord]]]
        ] = {}
        self._origin_dirs: dict[str, _DirListing] = {}
        self._origin_dirty: set[str] = set()
        # Directories that exist but could not be listed at the last sync.
        self._origin_unlisted: set[str] = set()
        self._origin_by_name: dict[str, dict[str, _OriginRecord]] = {}
        # The shared DuckDB connection of ``session()``, and how many ``with``
        # blocks hold it (they nest).
        self._duck_session: _DuckSession | None = None
        self._duck_depth = 0
        self._duck_guard = threading.Lock()
        configure_scratch()

    # -- public API --

    @contextlib.contextmanager
    def session(self) -> Iterator[LakeWriter]:
        """Share one DuckDB connection among the writes made inside the block.

        Every call that uses DuckDB (:meth:`write_group`, :meth:`write_member`,
        :meth:`write_duckdb`) opens a connection of its own, which costs 10 to
        35 ms: about 40% of the time of a small group, and a conversion with a
        hundred groups pays it a hundred times. Inside ``with writer.session():``
        the connection is opened once, at the first call, and closed when the
        block ends::

            with writer.session():
                for key, members in groups:
                    writer.write_group(key, members, partitions=...)

        Nothing else changes: each call still stages its Parquet, publishes it
        with a flush and a rename under the dataset lock, and sees DuckDB as if
        it were new (its own tables and views, the temporary directory and the
        environment limits ``QUANTILICA_DUCKDB_MEMORY`` and
        ``QUANTILICA_DUCKDB_THREADS`` read again on every call). A call that
        raises discards the connection and the next one opens another. Calls
        outside a ``session()`` keep opening one connection each. Blocks nest
        (the inner one reuses the outer connection), calls from several
        threads take turns, and a forked child does not use the parent's
        connection.

        The connection keeps DuckDB's buffer pool between calls, up to the
        memory limit, so end the session when the conversion ends instead of
        keeping it open while idle. A :class:`DuckSource` must not change DuckDB
        settings (``SET``) while a session is open: they would outlive the call.
        """
        with self._duck_guard:
            if self._duck_session is None:
                self._duck_session = _DuckSession()
            self._duck_depth += 1
            session = self._duck_session
        try:
            yield self
        finally:
            with self._duck_guard:
                self._duck_depth -= 1
                last = self._duck_depth == 0
                if last:
                    self._duck_session = None
            if last:
                session.close()

    @property
    def _min_revision(self) -> int | None:
        """The lowest recorded ``converter_revision`` that is still current:
        ``None`` unless ``if_converter_older`` is on and a revision above 0 is
        declared (nothing can be older than revision 0)."""
        if self.if_converter_older and self.converter_revision:
            return self.converter_revision
        return None

    def _duck(self, temp_dir: Path) -> AbstractContextManager[Any]:
        """A DuckDB connection for one call: the session's, or a new one.

        With a session open (in this process) the call gets a cursor of the
        shared connection; otherwise it opens a connection and closes it at the
        end, as before ``session()`` existed.
        """
        session = self._duck_session
        if session is not None and session.usable():
            return session.use(temp_dir)
        return self._own_connection(temp_dir)

    @staticmethod
    @contextlib.contextmanager
    def _own_connection(temp_dir: Path) -> Iterator[Any]:
        conn = _connect(temp_dir)
        try:
            yield conn
        finally:
            conn.close()

    def write_duckdb(
        self,
        src: Path,
        *,
        partitions: dict[str, Any] | None = None,
        file_key_name: str | None = None,
        src_origin: Path | None = None,
        separator: str = ";",
        encoding: str = "utf-8",
        header: bool = True,
        names: tuple[str, ...] = (),
        rename: dict[str, str] | None = None,
        required: tuple[str, ...] = (),
        contract: DataContract | None = None,
        converter: str = "quantilica-analytics",
        quote: str | None = None,
        escape: str | None = None,
        parallel: bool = True,
        skip: int = 0,
        decimal_comma: bool = True,
        members: str | None = None,
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult:
        """Convert a CSV/TXT (or the members of a ZIP/7z) with DuckDB, streaming.

        ``origin_outputs`` declares every output the raw file produces in the
        dataset (see :meth:`origin_complete`); it must include this one.

        ``members`` (a case-insensitive glob) picks which text members of a
        ZIP/7z are read; a ``.gz`` is decompressed first.

        Columns are read as text, named from the header (normalized, then
        ``rename``) or from ``names`` when ``header`` is false. ``quote`` and
        ``escape`` fix DuckDB's CSV dialect; ``None`` keeps its auto-detection,
        which can pick ``'`` as the escape of a file quoted with ``"``.
        ``parallel=False`` reads with a single thread, which DuckDB requires for
        quoted fields spanning lines. Latin-1 input with C1 bytes (0x80-0x9F),
        which DuckDB's decoder rejects, is first transcoded to UTF-8.
        ``QUANTILICA_LAKE_SCRATCH`` moves the archive extraction, DuckDB's
        temporary files and the staged Parquet to another directory (a faster
        disk, say); only the finished file is moved into the lake. ``required``
        columns missing from the header raise :class:`LakeError` before
        anything is written, which rejects an HTML error page saved as CSV.
        Columns typed by ``contract`` go through ``TRY_CAST``; the failures
        are counted in ``quantilica.cast_nulls`` (one extra pass over the
        input).

        With a typed contract, a reserved column of the file (``geom_wkb``,
        ``bbox_*``, ``geom_status``, ``_origem``; any case) goes through under its
        reserved name: ``bbox_*`` is read as ``float64`` (failures count like any
        column), text stays text and a ``geom_wkb`` from a CSV is an error (a WKB
        cannot be text).

        A *typed* contract (:meth:`DataContract.from_toml`) does much more: the
        header is matched to ``nome_na_fonte`` (case, accents, spaces and
        punctuation ignored), every column is cleaned of its sentinels and parsed
        by the rules of :mod:`quantilica.analytics.lake_tipos`, a column missing
        from the source is omitted from the Parquet and listed in
        ``quantilica.missing_columns``, an undeclared one is an error unless
        ``colunas_extras`` keeps it, and a column whose failures exceed
        ``max_invalid_frac`` raises :class:`LakeError` before anything is written.
        The Parquet carries ``quantilica.schema_version`` and the contract's
        version. ``rename``, ``required`` and ``decimal_comma`` are not used then
        (the contract says it all).
        """
        src = Path(src)
        origin = Path(src_origin) if src_origin is not None else src
        rename = rename or {}
        partitions = dict(partitions or {})
        if not header and not names:
            raise ValueError("names is required when header is False.")
        digest = sha256_file(origin)
        key = file_key_name or file_key(origin)
        declared = self._declared(origin_outputs, partitions, key)
        with dataset_lock(self.dataset_dir):
            target = self._target(partitions)
            skipped = self._skip_if_current(
                target, key, origin, digest, contract, declared
            )
            if skipped:
                return skipped
            staging = self._staging_dir()
            try:
                result = self._duckdb_convert(
                    src,
                    target,
                    key,
                    digest,
                    staging,
                    origin=origin,
                    partitions=partitions,
                    separator=separator,
                    encoding=encoding,
                    header=header,
                    names=names,
                    rename=rename,
                    required=required,
                    contract=contract,
                    converter=converter,
                    quote=quote,
                    escape=escape,
                    parallel=parallel,
                    skip=skip,
                    decimal_comma=decimal_comma,
                    members=members,
                    origin_outputs=declared,
                )
            finally:
                self._cleanup_staging(staging)
            self._save_descriptor(partitions, contract, converter)
        logger.info("lake: %s -> %s (%d rows)", src.name, target, result.rows)
        return result

    def is_current(
        self,
        src: Path,
        *,
        partitions: dict[str, Any] | None = None,
        file_key_name: str | None = None,
        src_origin: Path | None = None,
        contract: DataContract | None = None,
        origin_outputs: Collection[str] | None = None,
    ) -> bool:
        """Whether ``src`` is already in the lake with its current ``sha256``.

        The same test the writers run before writing, exposed so a converter
        can skip an expensive read (a DBC decode, say) for a file that would be
        skipped anyway. Always ``False`` with ``force``. ``origin_outputs`` as
        in :meth:`write_polars`.
        """
        if self.force:
            return False
        src = Path(src)
        origin = Path(src_origin) if src_origin is not None else src
        target = self._target(dict(partitions or {}))
        key = file_key_name or file_key(origin)
        skipped = self._skip_if_current(
            target, key, origin, sha256_file(origin), contract, origin_outputs
        )
        return skipped is not None

    def origin_recorded(
        self,
        raw: Path,
        *,
        member: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        expected: Collection[str] | None = None,
        digest: str | None = None,
    ) -> bool:
        """Whether ``raw`` is already in the lake, whatever partition it went to.

        The partition-free counterpart of :meth:`is_current`, for a converter
        that only learns the partition after reading the data (an ``ano`` column,
        say) and so cannot call :meth:`is_current` before reading. It looks at
        the footers of every Parquet of the dataset, never at their columns: the
        footers are read once per writer (lazily, and again after this writer
        writes, replaces or removes something, or after the dataset's files
        change under it), so asking for many raw files costs one pass over the
        footers, not one per call.

        True only when:

        * at least one Parquet cites ``member or raw.name`` as its origin file
          (``quantilica.origin_file`` of a file written per raw file, or
          ``origin_file`` of a ``quantilica.members`` entry of a grouped file);
        * **every** Parquet that cites it records the digest of ``raw``
          (:func:`sha256_file`, the sidecar's when it is trusted, so the raw file
          is not read) and this writer's layout version. A raw file that produced
          one Parquet per year is therefore current only when all the years are
          in the lake with that digest; a changed raw file, even one that only
          adds a year, is not current;
        * for files written per raw file, the parts of each file key in a
          partition folder form one complete set (a lone ``<key>.parquet`` or
          ``-001..-N`` without gaps) written in a single run, and every part
          records the same contract version as ``contract_version`` (``None``
          when the file was written without a contract), as
          :func:`origin_matches` requires;
        * for grouped files, the entry's ``contract_version`` and
          ``converter_version`` equal the ones given, when given (an entry
          without a recorded version is stale for a caller that passes one), as
          :func:`member_matches` requires.

        ``member`` is the name the footers cite when it is not ``raw.name``.
        ``digest``, when the caller already has the digest of ``raw``, is used
        instead of computing it again, which on a slow mount would read the
        sidecar (or the file) once more per call. It must be
        ``sha256_file(raw)`` of this very raw file, not another file's or a
        stale value: it is compared as is with the one in the footers.
        ``expected``, when the converter knows from the path or name of the raw
        file which outputs it should have (:func:`output_id`), also requires a
        Parquet with each of those ids among the ones that cite it; see
        :meth:`origin_complete` for why that matters. Always ``False`` with
        ``force``, and for a dataset with no Parquet.

        .. warning::

           This only proves that the Parquets that exist are current, not that
           all the ones the raw file should produce exist: a conversion that
           stopped halfway (a kill, no space left, an error in one year) leaves
           a few of them, and the rest would never be tried again. For a raw
           file that produces several outputs (a ZIP of several members, one
           Parquet per year or per group) declare the outputs when writing
           (``origin_outputs``) and ask :meth:`origin_complete` instead.
        """
        records = self._current_records(
            Path(raw), member, contract_version, converter_version, None, digest
        )
        if records is None:
            return False
        if expected is not None:
            wanted = _normalize_outputs(expected, what="expected")
            present = {rec.output_id for rec in records}
            return all(output in present for output in wanted)
        return True

    def origin_complete(
        self,
        raw: Path,
        *,
        member: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        converter: str | None = None,
        expected: Collection[str] | None = None,
        digest: str | None = None,
    ) -> bool:
        """Whether ``raw`` is in the lake with **every** output it should have.

        :meth:`origin_recorded` plus the declaration of the outputs: a converter
        that knows the full list of outputs of a raw file before it writes the
        first one passes it as ``origin_outputs`` to every write of that file
        (:meth:`write_duckdb`, :meth:`write_polars`, :meth:`write_member`, or
        ``GroupMember.origin_outputs`` for :meth:`write_group`), and the list is
        recorded in each Parquet's footer (``quantilica.origin_outputs``, or
        ``outputs`` in the member's entry). A conversion interrupted midway
        leaves Parquets that name outputs which do not exist, and this method
        says ``False`` until they are all there.

        Only some of the Parquets that cite the raw file are looked at, the
        *candidates*; the others are leftovers and are ignored. A candidate

        * cites ``member or raw.name`` as its origin file;
        * records the current digest of ``raw`` (:func:`sha256_file`, the
          sidecar's when it is trusted, or ``digest`` when the caller passes it)
          and this writer's layout version;
        * passes the filters: for a file written per raw file, the contract
          version equals ``contract_version`` (``None`` for a file written
          without a contract) as :func:`origin_matches` requires; for a grouped
          file, the entry's ``contract_version`` and ``converter_version`` equal
          the ones given, when given, as :func:`member_matches` requires; and
          ``converter``, when given, equals the footer's ``quantilica.converter``
          (the exact tag the converter passes to the writer,
          ``"anp-fetcher 2.12.0"``, say). ``converter_version`` is compared only
          for grouped files; for a Parquet written per raw file it is not (use
          ``converter=`` to tell revisions apart), and for a grouped file the
          footer's ``quantilica.converter`` belongs to the last writer of the
          group, not of the member (use ``converter_version`` there);
        * carries a declaration of the outputs.

        True only when there is at least one candidate, all of them carry the
        same declaration, the parts of each file key in a partition folder form
        one complete set (a lone ``<key>.parquet`` or ``-001..-N`` without gaps,
        written in a single run), and every output in the declaration exists
        among the candidates (a Parquet with that :func:`output_id`). An output
        the declaration does not list is ignored.

        The completeness of a set is judged on the **folder**: once a key has a
        candidate, every file of that folder named like its output
        (``<key>.parquet``, ``<key>-NNN.parquet``) must be a candidate of the
        set. A part of the same key that is not (an old split a publish that
        died did not remove, with an old digest, another converter tag or no
        declaration; one whose footer cannot be read; one of another run) would
        duplicate rows, so the answer is ``False`` until a new write removes it.
        Only the file names are looked at, not their footers.

        Parquets that cite the raw file but are not candidates are leftovers of
        earlier runs and do not count, for or against, as long as they are not
        parts of a key that has candidates in the same folder: a key renamed
        after a layout revision, a file from before a collision fix, a year that
        disappeared from the raw file (they record an old digest, another
        converter tag, another version or no declaration). Without this the raw
        file would be reopened at every build for ever. What stays safe: a lake
        written before declarations existed has no candidate (``False``); a new
        conversion that stopped halfway leaves declared outputs missing
        (``False``, since the leftovers of the old digest do not stand in for
        them); a raw file whose digest changed and has nothing new written has
        no candidate (``False``).

        ``expected``, when given, is the outputs the converter knows from the
        path or name of this raw file that it should have (the year of
        ``raw/2021/dados.csv``, say), as :func:`output_id` names them. Only the
        candidates whose declaration includes all of them are considered (so
        every output in it exists too): those that cite the same file name for
        a raw file of another folder are not this raw file's.

        ``False`` with ``force``. The raw file is not read when its sidecar is
        trusted (:func:`sha256_file`) or when ``digest`` is given. If a
        directory of the dataset cannot be listed (an I/O error on a mount) the
        answer is ``False`` until it can: see :meth:`LakeWriter._sync_origins`.

        .. warning::

           Origins are looked up by file name (``quantilica.origin_file`` is
           the raw file's ``name``, not its path). Two raw files with the same
           name **and the same bytes** in different folders
           (``raw/2020/dados.csv`` and ``raw/2021/dados.csv``) are therefore the
           same origin here: with the outputs of only the first one in the lake,
           the answer for the second would be ``True`` and it would be skipped
           wrongly. When the converter has files like that, pass ``expected``
           with the outputs that file must have: the ones of the other folder
           are not among them, so the answer is ``False`` until its own are
           written. (Files with the same name and different bytes are told apart
           by the digest and are never wrongly ``True``; ``member`` only
           changes the name looked up, it does not tell the folders apart.)
           Without ``expected`` the converter has to keep names unique: once
           both folders are in the lake their declarations differ and the
           answer stays ``False`` for both (the file is reopened and its writes
           are skipped by :meth:`is_current`), which is safe but not fast.

        .. note::

           * A ZIP with several members that go to the same dataset (one
             :meth:`write_member` per member, say) must declare the **union**
             of the outputs of the whole ZIP in every write: ``origin_complete``
             asks about the raw file, and Parquets with different declarations
             make it ``False``.
           * A raw file that feeds two datasets needs its own
             ``origin_complete`` in the writer of each dataset: an answer
             about one says nothing about the other.

        Example (a ZIP that yields one Parquet per year)::

            years = years_in(zip_path)          # open it once, before writing
            outs = [output_id({"ano": y}, key) for y in years]
            if writer.origin_complete(zip_path, converter=tag):
                skipped += len(outs)
                continue
            for y in years:
                writer.write_polars(frame_of(y), zip_path,
                                    partitions={"ano": y}, file_key_name=key,
                                    converter=tag, origin_outputs=outs)
        """
        records = self._complete_candidates(
            Path(raw),
            member,
            contract_version,
            converter_version,
            converter,
            expected,
            digest,
        )
        if not records:
            return False
        declarations = {rec.outputs for rec in records}
        if len(declarations) != 1:
            return False
        declared = next(iter(declarations))
        if not declared:
            return False
        present = {rec.output_id for rec in records}
        return all(output in present for output in declared)

    def origin_outputs(
        self,
        raw: Path,
        *,
        member: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        converter: str | None = None,
        expected: Collection[str] | None = None,
        digest: str | None = None,
    ) -> list[str] | None:
        """The outputs declared for ``raw`` by the Parquets that cite it.

        The declaration (``origin_outputs`` of the writes, sorted) shared by
        the candidates of :meth:`origin_complete` (same filters, same
        ``digest``): the Parquets that cite ``member or raw.name`` with the
        current digest of ``raw`` and carry a declaration, and whose parts are
        complete; ``None`` when there are none or when they differ. Does not
        look at whether the declared outputs exist. It is how a converter counts
        what it skipped after :meth:`origin_complete` said ``True``, so pass it
        the arguments of that call.
        """
        records = self._complete_candidates(
            Path(raw),
            member,
            contract_version,
            converter_version,
            converter,
            expected,
            digest,
        )
        declarations = {rec.outputs for rec in records if rec.outputs}
        if len(declarations) != 1:
            return None
        return list(next(iter(declarations)))

    def prune_outputs(
        self,
        keep_origins: Collection[str],
        *,
        scope: Mapping[str, Any] | None = None,
        dry_run: bool = True,
        lock_timeout: float | None = None,
    ) -> list[PrunedOutput]:
        """Remove the Parquets of this dataset whose raw file is no longer wanted.

        The shared form of "an output that stopped existing": a fetcher that
        fully enumerated what a dataset should hold (the files of the current
        listing, the members of the current archive) passes that **full current
        set** as ``keep_origins`` (the names of the raw files, as
        ``quantilica.origin_file`` records them: ``raw.name``, or the ``member``
        given to :meth:`origin_complete`), and every Parquet of the dataset that
        cites only raw files outside it is removed. Whatever stays in the set,
        and every Parquet that cites no origin at all (one written without a
        raw file, one whose footer cannot be read), is kept.

        Contract:

        * **Never derive** ``keep_origins`` from which raw files exist on disk:
          the raw tree is an archive, and a raw file that is missing is not a
          reason to delete its output. The set comes from what the source
          currently publishes (or, for a layout change, from what the converter
          would write now). Pass it only for a dataset the caller enumerated
          completely; for a partial listing, narrow ``scope`` instead.
        * Only Parquets whose footer carries this writer's ``source_id`` and
          ``dataset_id`` are touched, and nothing outside the dataset folder
          (staging under ``.tmp`` is not looked at).
        * A grouped file (``quantilica.members``) goes only when **none** of
          its members is in the set and **every** member cites an origin; with
          some in the set, or with a member that cites no origin (nothing says
          it is unwanted), the file stays (a warning is logged for the first),
          since rewriting it is :meth:`write_group` with ``prune=True``.
        * A multi-part output (``-001..-N``) is selected whole: every part
          cites the same raw file.
        * The listing and the removals run under the dataset lock, so no write
          of another process falls in between. The lock is not reentrant across
          lock implementations: the one of :func:`dataset_lock` here is (a call
          inside ``with dataset_lock(dir):`` of this module is fine), but a
          caller that holds ``quantilica.core.lake.dataset_lock`` of the same
          folder would wait for itself for ever. Call this outside that block,
          or pass ``lock_timeout`` to get a :class:`LakeError` instead of the
          hang. Removing leaves the empty
          partition folders it created out too, never the dataset folder.
        * The footer index is read as for the other queries; a directory that
          cannot be listed raises :class:`LakeError` (an unknown dataset is not
          pruned).

        ``scope`` restricts the Parquets looked at to the partitions with
        these values (``{"ano": 2020}``; text comparison, so ``2020`` matches
        ``ano=2020``); ``None`` is the whole dataset. ``dry_run`` (the default)
        removes nothing and returns what would go. An empty ``keep_origins`` with
        ``dry_run=False`` raises ``ValueError``: it would empty the dataset,
        which is what a failed listing looks like. ``lock_timeout`` is the longest
        wait for the dataset lock, in seconds (``None``, the default, waits as long
        as another process holds it); past it, :class:`LakeError`.

        Returns one :class:`PrunedOutput` per selected Parquet, sorted by path.
        """
        keep = {str(name) for name in keep_origins}
        if not keep and not dry_run:
            raise ValueError(
                "keep_origins is empty: refusing to prune every output of the "
                "dataset (an empty listing is more likely a failure than a fact)."
            )
        wanted = None if scope is None else {str(k): str(v) for k, v in scope.items()}
        if not self.dataset_dir.is_dir():
            return []
        found: list[PrunedOutput] = []
        with dataset_lock(self.dataset_dir, timeout=lock_timeout):
            self._sync_origins()
            if self._origin_unlisted:
                raise LakeError(
                    f"{self.dataset_dir}: a directory cannot be listed "
                    f"({sorted(self._origin_unlisted)[0]}); nothing pruned"
                )
            for path_text in sorted(self._origin_files):
                path = Path(path_text)
                if wanted is not None and not self._in_scope(path, wanted):
                    continue
                names = sorted({name for name, _ in self._origin_files[path_text][1]})
                if not names:
                    continue
                outside = [n for n in names if n not in keep]
                if not outside:
                    continue
                if len(outside) != len(names):
                    logger.warning(
                        "lake: %s: only some of its members are still wanted "
                        "(%s); not pruned, rewrite the group instead",
                        path,
                        ", ".join(outside),
                    )
                    continue
                footer = _footer(path)
                if (
                    footer.get("quantilica.source_id") != self.descriptor.source_id
                    or footer.get("quantilica.dataset_id") != self.descriptor.dataset_id
                ):
                    continue
                if _has_member_without_origin(footer):
                    continue
                found.append(PrunedOutput(path, tuple(names)))
            if dry_run:
                return found
            done: list[PrunedOutput] = []
            for item in found:
                try:
                    item.path.unlink()
                except FileNotFoundError:
                    continue
                self._forget_origins(item.path.parent)
                self._rmdir_empty_partitions(item.path.parent)
                done.append(replace(item, removed=True))
            return done

    def _in_scope(self, path: Path, wanted: Mapping[str, str]) -> bool:
        """Whether ``path`` sits in partitions with every value of ``wanted``."""
        rel = path.parent.relative_to(self.dataset_dir)
        values = dict(part.split("=", 1) for part in rel.parts if "=" in part)
        return all(values.get(k) == v for k, v in wanted.items())

    def _rmdir_empty_partitions(self, directory: Path) -> None:
        """Remove ``directory`` and its parents while empty, up to the dataset."""
        while directory != self.dataset_dir and directory.is_relative_to(
            self.dataset_dir
        ):
            try:
                directory.rmdir()
            except OSError:
                break
            directory = directory.parent

    def _complete_candidates(
        self,
        raw: Path,
        member: str | None,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
        expected: Collection[str] | None,
        digest: str | None,
    ) -> list[_OriginRecord]:
        """:meth:`_declared_candidates` narrowed by ``expected``."""
        records = self._declared_candidates(
            raw, member, contract_version, converter_version, converter, digest
        )
        if expected is not None:
            wanted = set(_normalize_outputs(expected, what="expected"))
            records = [
                rec for rec in records if rec.outputs and wanted <= set(rec.outputs)
            ]
        return records

    def _declared_candidates(
        self,
        raw: Path,
        member: str | None,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
        digest: str | None,
    ) -> list[_OriginRecord]:
        """The candidates of :meth:`origin_complete`: the records that cite
        ``raw`` and are current and declared; the rest are ignored. Empty when
        the candidates do not form complete sets of parts."""
        if self.force:
            return []
        records = self._origin_records(member or raw.name)
        if not records:
            return []
        if digest is None:
            digest = sha256_file(raw)
        kept = [
            rec
            for rec in records
            if rec.outputs
            and self._record_is_current(
                rec, digest, contract_version, converter_version, converter
            )
        ]
        return kept if self._sets_are_complete(kept) else []

    def _record_is_current(
        self,
        rec: _OriginRecord,
        digest: str,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
    ) -> bool:
        """Whether one record has the digest, layout version and filters."""
        if rec.sha256 != digest or rec.layout != str(self.descriptor.layout_version):
            return False
        if converter is not None and rec.converter != converter:
            return False
        minimum = self._min_revision
        if minimum is not None and rec.converter_revision < minimum:
            return False
        if rec.entry is not None:
            return _entry_is_current(
                rec.entry,
                digest,
                contract_version=contract_version,
                converter_version=converter_version,
            )
        expected_contract = None if contract_version is None else str(contract_version)
        return rec.contract_version == expected_contract and rec.file_key is not None

    def _sets_are_complete(self, records: Sequence[_OriginRecord]) -> bool:
        """Whether the records of files written per raw file form, per file key
        and folder, one complete set of parts (grouped entries have none).

        The set is the folder's, not only the records': every file of the folder
        named like the key's output (``<key>.parquet``, ``<key>-NNN.parquet``)
        must be one of ``records``. A part of the same key that is not among
        them (an older split a publish that died did not remove, one that cites
        another digest, converter tag or no declaration, one whose footer cannot
        be read) is a duplicate of the rows in the folder, so the answer is
        ``False``. Leftovers of other keys, and of folders no record is in, do
        not matter. Only the listing already held is looked at, no footer.
        """
        sets: dict[tuple[Path, str], list[_OriginRecord]] = {}
        for rec in records:
            if rec.entry is None and rec.file_key is not None:
                sets.setdefault((rec.path.parent, rec.file_key), []).append(rec)
        for (directory, key), parts in sets.items():
            if not _is_complete_set(key, parts):
                return False
            listing = self._origin_dirs.get(os.fspath(directory))
            if listing is None:
                return False
            pattern = _part_pattern(key)
            mine = {os.fspath(rec.path) for rec in parts}
            for path in listing.files:
                if pattern.match(os.path.basename(path)) and path not in mine:
                    return False
        return True

    def _current_records(
        self,
        raw: Path,
        member: str | None,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
        digest: str | None = None,
    ) -> list[_OriginRecord] | None:
        """The records that cite ``raw`` when all of them are current, else ``None``."""
        if self.force:
            return None
        records = self._origin_records(member or raw.name)
        if not records:
            return None
        if digest is None:
            digest = sha256_file(raw)
        for rec in records:
            if not self._record_is_current(
                rec, digest, contract_version, converter_version, converter
            ):
                return None
        return records if self._sets_are_complete(records) else None

    def _origin_records(self, name: str) -> list[_OriginRecord]:
        """The records of the Parquets that cite ``name``, in path order.

        Empty (which every query reads as "not in the lake") while a directory
        of the dataset cannot be listed: see :meth:`_sync_origins`.
        """
        self._sync_origins()
        if self._origin_unlisted:
            return []
        found = self._origin_by_name.get(name)
        if not found:
            return []
        return [found[path] for path in sorted(found)]

    def _sync_origins(self) -> None:
        """Bring the footer index up to date with the dataset's directories.

        A Parquet's footer is read again only when its size or modification
        time changed. To know which files to look at, every call stats each
        *directory* of the dataset (the dataset folder and every partition
        folder, ``.tmp`` apart: a handful) and lists again only the ones whose
        modification time changed, since creating, renaming over or removing a
        child changes it. Files of an unchanged directory keep their stamp
        without being touched, so the cost of a query does not grow with the
        number of Parquets, and what another writer instance or process adds,
        replaces or removes is still seen. A listed directory is trusted only
        when its time is older than ``_ORIGIN_RACY_NS`` at the moment it was
        listed (a change in the same clock tick would not move it), and the
        directories this writer publishes into are always listed again.
        A Parquet replaced by one with the same size and the same modification
        time to the clock's resolution would go unnoticed: the lake publishes by
        renaming a file written a moment before, so its time is new.

        Limits: a file system that does not update a directory's modification
        time on rename (some network mounts) is not followed outside this
        writer's own writes; and a directory that holds many Parquets
        (a dataset without partitions) is listed, with one ``stat`` per file,
        each time it changes, which includes every write into it.

        A directory that exists but cannot be listed (``EIO``, ``ENOTCONN`` or
        a permission error on a mount) makes the whole dataset unknown, not
        only that folder: the Parquets in it could be the leftovers that make
        another answer wrong as much as the outputs that make it right. The
        queries (:meth:`origin_recorded`, :meth:`origin_complete`,
        :meth:`origin_outputs`) therefore answer ``False``/``None`` for every
        raw file until a later call lists the directory again (the conservative
        answer is to reopen the raw file; nothing is skipped on a guess). The
        error is not raised, because a query is a pure test and the converter
        can still write (a write into the unreadable folder fails on its own).
        A directory that vanished (``ENOENT``) is just gone.
        """
        started = time.time_ns()
        unlisted: set[str] = set()
        dirty, self._origin_dirty = self._origin_dirty, set()
        old = self._origin_dirs
        new: dict[str, _DirListing] = {}
        stack = [os.fspath(self.dataset_dir)]
        while stack:
            directory = stack.pop()
            try:
                mtime = os.stat(directory).st_mtime_ns
            except (FileNotFoundError, NotADirectoryError):
                continue
            except OSError:
                unlisted.add(directory)
                continue
            prev = old.get(directory)
            if (
                prev is not None
                and prev.trusted
                and prev.mtime_ns == mtime
                and directory not in dirty
            ):
                listing = prev
            else:
                try:
                    listed = _list_origin_dir(directory)
                except OSError:
                    unlisted.add(directory)
                    continue
                if listed is None:
                    continue
                subdirs, files = listed
                listing = _DirListing(
                    mtime, started - mtime > _ORIGIN_RACY_NS, subdirs, files
                )
                self._apply_listing(prev.files if prev is not None else {}, files)
            new[directory] = listing
            stack.extend(listing.subdirs)
        for directory, prev in old.items():
            if directory not in new:
                self._apply_listing(prev.files, {})
        self._origin_dirs = new
        self._origin_unlisted = unlisted

    def _apply_listing(
        self,
        before: Mapping[str, tuple[int, int]],
        after: Mapping[str, tuple[int, int]],
    ) -> None:
        """Update the footer index for one directory listed again."""
        for path in before.keys() - after.keys():
            self._drop_origin_file(path)
        for path, stamp in after.items():
            cached = self._origin_files.get(path)
            if cached is not None and cached[0] == stamp:
                continue
            self._drop_origin_file(path)
            pairs = self._read_origins(Path(path))
            self._origin_files[path] = (stamp, pairs)
            for name, record in pairs:
                self._origin_by_name.setdefault(name, {})[path] = record

    def _drop_origin_file(self, path: str) -> None:
        cached = self._origin_files.pop(path, None)
        if cached is None:
            return
        for name, _ in cached[1]:
            holders = self._origin_by_name.get(name)
            if holders is not None:
                holders.pop(path, None)
                if not holders:
                    del self._origin_by_name[name]

    def _read_origins(self, path: Path) -> list[tuple[str, _OriginRecord]]:
        """The ``(origin file name, record)`` pairs one Parquet footer holds."""
        try:
            meta = pq.read_metadata(path)
        except (OSError, pa.ArrowException):
            return []
        footer = footer_from_metadata(meta)
        directory = path.parent.relative_to(self.dataset_dir).as_posix()
        file_key_ = footer.get(META_FILE_KEY)
        output = None
        if file_key_:
            output = f"{directory}/{file_key_}" if directory != "." else file_key_
        common = {
            "path": path,
            "file_key": file_key_,
            "layout": footer.get(META_LAYOUT),
            "converted_at": footer.get(META_CONVERTED_AT),
            "output_id": output,
            "converter": footer.get("quantilica.converter"),
        }
        file_revision = _revision_of(footer.get(META_CONVERTER_REVISION))
        found: list[tuple[str, _OriginRecord]] = []
        if META_MEMBERS in footer:
            try:
                members = json.loads(footer[META_MEMBERS])
            except ValueError:
                return []
            if not isinstance(members, dict):
                return []
            for entry in members.values():
                if not isinstance(entry, dict):
                    continue
                name = entry.get("origin_file")
                if name and isinstance(name, str):
                    found.append(
                        (
                            name,
                            _OriginRecord(
                                sha256=entry.get("origin_sha256"),
                                contract_version=None,
                                entry=entry,
                                outputs=_parse_outputs(entry.get("outputs")),
                                converter_revision=_revision_of(
                                    entry.get("converter_revision")
                                ),
                                **common,
                            ),
                        )
                    )
        elif name := footer.get("quantilica.origin_file"):
            found.append(
                (
                    name,
                    _OriginRecord(
                        sha256=footer.get(META_ORIGIN_SHA),
                        contract_version=footer.get(META_CONTRACT_VERSION),
                        entry=None,
                        outputs=_parse_outputs(footer.get(META_ORIGIN_OUTPUTS)),
                        converter_revision=file_revision,
                        **common,
                    ),
                )
            )
        return found

    def _forget_origins(self, directory: Path) -> None:
        """The files of ``directory`` (and the folders above it, which may be
        new) are about to change: list them again at the next query. Footers
        already read are kept; ``_sync_origins`` compares their stamps."""
        current = Path(directory)
        while True:
            self._origin_dirty.add(os.fspath(current))
            if current == self.dataset_dir or current == current.parent:
                break
            current = current.parent

    def _declared(
        self,
        origin_outputs: Collection[str] | None,
        partitions: Mapping[str, Any],
        key: str,
    ) -> tuple[str, ...] | None:
        """``origin_outputs`` checked and normalized for the output ``key`` of
        ``partitions`` (``None`` stays ``None``)."""
        if origin_outputs is None:
            return None
        return _normalize_outputs(origin_outputs, output_id(partitions, key))

    def write_polars(
        self,
        data: pl.DataFrame | pl.LazyFrame,
        src: Path | None,
        *,
        partitions: dict[str, Any] | None = None,
        file_key_name: str | None = None,
        contract: DataContract | None = None,
        converter: str = "quantilica-analytics",
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult:
        """Write a DataFrame/LazyFrame that was read from ``src``.

        ``src`` is the raw file the data came from: it provides the
        ``sha256`` for idempotency (a skipped file never evaluates the plan),
        the default file key and the provenance sidecar. Without ``src``,
        ``file_key_name`` is required and the write is never skipped.

        A LazyFrame is streamed with ``sink_parquet`` (Polars falls back to
        the in-memory engine when the plan is not streamable). With
        ``max_part_bytes`` the frame is collected and split by rows, sized by
        its uncompressed estimate, so parts stay at or below the limit.

        A typed ``contract`` (:meth:`DataContract.from_toml`) renames and casts the
        frame as in :meth:`write_duckdb` (see :func:`lake_tipos.conform_polars`);
        for a LazyFrame the failure count is one more evaluation of the plan,
        before the sink. The types written are the contract's, with text as
        ``string`` (never ``large_string``).

        ``origin_outputs`` declares every output ``src`` produces in this dataset
        (one Parquet per year, say), as :func:`output_id` names them and this
        write's own included, and is recorded in the footer
        (``quantilica.origin_outputs``) so that :meth:`origin_complete` can tell
        a conversion that stopped halfway. Declare it before writing the first
        output and pass the same list to all of them. Without it nothing changes.
        A file already in the lake without that declaration (or with another) is
        not skipped, so the next write adds it.

        DuckDB matches column names without regard to case and would read the
        partition value in place of a data column that collides with a partition
        key, so the writer does not keep one under that name. A column that differs
        from the key only in case (``Ano``, ``ANO`` under ``ano=``; blanks count,
        as for DuckDB) is always renamed ``<name in lower case>_dado``, whatever its
        values, so that every file of a dataset has the same schema; with several,
        the names are numbered in the order of the original names (``ano_dado``,
        ``ano_dado_2``), per file: ``ano_dado`` can be ``ANO`` in one file and ``Ano``
        in another, and the footer note says which. A column
        named exactly like the key (``ano``) is dropped when every value equals the
        partition value, compared by the partition's type (numerically for numeric
        types, and for a numeric column against a varchar partition whose value is
        a number; as trimmed text otherwise; empty text and NaN are null), and renamed
        the same way, with a warning, when some value differs: that check is one
        extra aggregated pass over that column (for a LazyFrame, a second
        evaluation of the plan, streaming). Renames are recorded in the footer
        (``quantilica.partition_renamed``). The same holds for
        :meth:`write_duckdb`, :meth:`write_member` and :meth:`write_group`; the last
        two also drop, from the grouped file they rewrite, any column of the
        existing file that collides with a key (a file from before the rule).
        """
        partitions = dict(partitions or {})
        if src is None and not file_key_name:
            raise ValueError("file_key_name is required when src is None.")
        src = Path(src) if src is not None else None
        key = file_key_name or file_key(src)  # type: ignore[arg-type]
        digest = sha256_file(src) if src is not None else None
        declared = self._declared(origin_outputs, partitions, key)
        with dataset_lock(self.dataset_dir):
            target = self._target(partitions)
            if digest is not None:
                skipped = self._skip_if_current(
                    target, key, src, digest, contract, declared
                )
                if skipped:
                    return skipped
            if contract is not None and not contract.conformado:
                contract.validate(data)
            staging = self._staging_dir()
            try:
                result = self._polars_convert(
                    data,
                    src,
                    target,
                    key,
                    digest,
                    staging,
                    contract,
                    converter,
                    partitions=partitions,
                    origin_outputs=declared,
                )
            finally:
                self._cleanup_staging(staging)
            self._save_descriptor(partitions, contract, converter)
        logger.info("lake: %s -> %s (%d rows)", key, target, result.rows)
        return result

    def is_current_member(
        self,
        src: Path,
        *,
        group_key: str,
        partitions: dict[str, Any] | None = None,
        member_key: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        origin_outputs: Collection[str] | None = None,
        contract: DataContract | None = None,
    ) -> bool:
        """Whether ``src`` is already a member of the grouped file with its ``sha256``.

        The grouped counterpart of :meth:`is_current`. Always ``False`` with ``force``.

        ``member_key`` is the member's key when it is not ``file_key(src)`` (a
        ZIP member: ``composite_file_key(src, member)``). With
        ``contract_version``/``converter_version`` the member counts as current
        only if it was written with the same versions; a member written
        without versions (an older footer, or a caller that did not pass any)
        is then stale. Without them, versions are not compared. The same holds
        for ``origin_outputs`` (see :meth:`write_member`). A typed ``contract`` also
        requires the entry's ``schema_version``, contract id and contract SHA-256.
        """
        if self.force:
            return False
        src = Path(src)
        target = self._target(dict(partitions or {}))
        return member_matches(
            target / f"{group_key}.parquet",
            group_key,
            member_key or file_key(src),
            sha256_file(src),
            layout_version=self.descriptor.layout_version,
            contract_version=contract_version,
            converter_version=converter_version,
            origin_outputs=origin_outputs,
            min_converter_revision=self._min_revision,
            contract=contract,
        )

    def write_member(
        self,
        data: pl.DataFrame | pl.LazyFrame,
        src: Path,
        *,
        group_key: str,
        partitions: dict[str, Any] | None = None,
        member_columns: Mapping[str, str] | None = None,
        converter: str = "quantilica-analytics",
        member_key: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        origin_outputs: Collection[str] | None = None,
        contract: DataContract | None = None,
        period: str | date | None = None,
    ) -> LakeWriteResult:
        """Write ``src`` into the partition's grouped file ``<group_key>.parquet``.

        ``contract`` is a typed contract (:meth:`DataContract.from_toml`): the
        member's columns are renamed and cast to it before they are merged
        (``rename``/``colunas_extras`` as in :meth:`write_duckdb`); its version
        is the member's ``contract_version`` (unless given), the failures within
        the limit are listed in the member's ``cast_nulls`` and the file's
        footer carries ``quantilica.schema_version``. :meth:`write_group` does not
        take a contract: conform each member with
        :func:`quantilica.analytics.lake_tipos.conform_polars` and pass the typed
        frames.

        One Parquet per partition holds the rows of several raw files (the
        DATASUS publishes one file per state and month, most of them tiny).
        ``member_columns`` become literal columns (``{"uf": "sp"}``), every row
        gets the member's key in ``_origem`` (``member_key``, default
        ``file_key(src)``) and the rows are sorted by the member columns, so a
        filter on them skips row groups by their statistics. Writing a member
        replaces only its own rows; the footer's ``quantilica.members`` keeps
        the provenance of each one, and the versions when given. The merge runs
        in DuckDB, spilling to disk, under the dataset lock. The members are
        written in the order of their member columns and key; the sort of the
        merge is skipped when the new member goes before or after all the others
        (see :meth:`write_group`).

        This rewrites the whole group for each member. To write a group of many
        members, use :meth:`write_group`, which rewrites it once.

        ``origin_outputs`` lists every group (as :func:`output_id` names them:
        partition and group key) that ``src`` feeds, this one included; it is
        recorded as ``outputs`` in the member's entry, for
        :meth:`origin_complete`. A member whose entry lacks it, or has another
        list, is rewritten even if its digest is current.

        ``period`` (``"YYYY-MM"`` or a ``date``; see :class:`GroupMember`) is
        recorded in the member's entry, without a column, and the footer gets
        ``quantilica.member_period``. A member whose entry has another period (or
        none, when ``period`` is ``None``) is rewritten. With a ``period`` the
        entry also records the member's ``null_counts`` (the monthly profile needs
        them). Every member of the file has a period or none does: writing a
        member that would leave the file with a mix is a :class:`LakeError`.
        """
        src = Path(src)
        partitions = dict(partitions or {})
        member_columns = dict(member_columns or {})
        period_text = _normalize_period(period)
        if period_text is not None:
            _check_period_partitions(period_text, partitions)
            if ENTRY_PERIOD in member_columns:
                raise ValueError(
                    f"member column {ENTRY_PERIOD!r} clashes with the period field "
                    "of a quantilica.members entry"
                )
        key = member_key or file_key(src)
        digest = sha256_file(src)
        declared = self._declared(origin_outputs, partitions, group_key)
        if contract is not None:
            if not contract.conformado:
                raise ValueError(
                    "write_member takes a typed contract (DataContract.from_toml); "
                    "pass contract_version for a Python contract."
                )
            if contract_version is None:
                contract_version = contract.version
        with dataset_lock(self.dataset_dir):
            target = self._target(partitions)
            path = target / f"{group_key}.parquet"
            if not self.force and member_matches(
                path,
                group_key,
                key,
                digest,
                layout_version=self.descriptor.layout_version,
                contract_version=contract_version,
                converter_version=converter_version,
                origin_outputs=declared,
                min_converter_revision=self._min_revision,
                contract=contract,
                period=period_text,
                strict_period=True,
            ):
                return LakeWriteResult(src, [path], "skipped")
            staging = self._staging_dir()
            try:
                result = self._member_convert(
                    data,
                    src,
                    key,
                    digest,
                    path,
                    staging,
                    group_key=group_key,
                    partitions=partitions,
                    member_columns=member_columns,
                    converter=converter,
                    contract_version=contract_version,
                    converter_version=converter_version,
                    origin_outputs=declared,
                    contract=contract,
                    period=period_text,
                )
            finally:
                self._cleanup_staging(staging)
            self._save_descriptor(partitions, None, converter)
        logger.info("lake: %s -> %s (%d rows)", src.name, path, result.rows)
        return result

    def _member_convert(
        self,
        data: pl.DataFrame | pl.LazyFrame,
        src: Path,
        key: str,
        digest: str,
        path: Path,
        staging: Path,
        *,
        group_key: str,
        partitions: dict[str, Any],
        member_columns: dict[str, str],
        converter: str,
        contract_version: int | None = None,
        converter_version: str | None = None,
        origin_outputs: tuple[str, ...] | None = None,
        contract: DataContract | None = None,
        period: str | None = None,
    ) -> LakeWriteResult:
        frame = data.collect() if isinstance(data, pl.LazyFrame) else data
        # ``_origem`` is the engine's own column: one coming from the source (any
        # case) is refused, as :meth:`write_group` does, never dropped silently.
        _refuse_member_named(
            src,
            [c for c in frame.columns if _fold(c) == _fold(ORIGIN_COLUMN)],
            {ORIGIN_COLUMN},
        )
        typed: dict[str, Any] = {}
        if contract is not None:
            try:
                conformed = lake_tipos.conform_polars(
                    frame,
                    contract,
                    partition_keys={*self.descriptor.partition_keys, *partitions},
                )
            except lake_tipos.TiposError as exc:
                raise LakeError(str(exc)) from exc
            frame = cast(pl.DataFrame, conformed.data)
            typed.update(_typed_entry_fields(contract))
            if conformed.cast_nulls:
                typed["cast_nulls"] = conformed.cast_nulls
                typed["cast_report"] = conformed.cast_report
            if conformed.missing:
                typed["missing_columns"] = conformed.missing
        reserved = [*member_columns, ORIGIN_COLUMN]
        # A data column named exactly like a member column is dropped (the member
        # value wins); one that differs only in case is refused (see the function).
        _refuse_member_named(
            src, [c for c in frame.columns if c not in reserved], set(reserved)
        )
        resolved, clashes = _polars_resolve_partitions(
            frame,
            partitions,
            self._partition_types(partitions),
            reserved=reserved,
            label=key,
        )
        frame = cast(pl.DataFrame, resolved)
        frame = frame.drop([c for c in reserved if c in frame.columns])
        if not frame.columns:
            raise LakeError(f"{src.name}: no payload columns to write")
        frame = frame.with_columns(
            *(_member_literal(k, v) for k, v in member_columns.items()),
            pl.lit(key, dtype=pl.String).alias(ORIGIN_COLUMN),
        )
        members: dict[str, dict[str, Any]] = {}
        existing = None
        complete = True
        replaces = False  # the member is already in the file
        if path.exists():
            found = _members(path, group_key)
            if found is None:
                owner = _footer(path).get(META_FILE_KEY)
                raise LakeError(
                    f"{path.name} is not the grouped file {group_key!r} "
                    f"(file key {owner!r}); refusing to overwrite it"
                )
            members = found
            others = {k: e for k, e in found.items() if k != key}
            if _check_typed_mix(
                path, others, contract, self.force
            ) or _replaced_shape_differs(
                found.get(key) if not others else None, contract
            ):
                # forced, or the member replaces the only one of the file and has
                # another shape: this member alone, the file starts over
                members = {}
            else:
                existing = path
                # The members of the footer account for every row of the file:
                # only then can each be read back by its ``_origem`` (see below).
                complete = (
                    sum(int(e.get("rows", -1)) for e in members.values())
                    == pq.ParquetFile(path).metadata.num_rows
                )
                replaces = key in members
        members[key] = {
            "origin_file": src.name,
            "origin_sha256": digest,
            "rows": frame.height,
            "converted_at": datetime.now(UTC).isoformat(timespec="seconds"),
            **member_columns,
            **_version_fields(
                contract_version, converter_version, self.converter_revision
            ),
            **_outputs_field(origin_outputs),
            **_renamed_field(clashes),
            **_period_field(period),
            **typed,
            **(
                {
                    "null_counts": {
                        c: int(frame[c].null_count())
                        for c in frame.columns
                        if c not in reserved
                    }
                }
                if period is not None
                else {}
            ),
        }
        _check_period_members(
            members,
            f"{path.name}: write_member of {key!r}",
            "give every member a period (write_group does it in one call) or "
            "none, or start the file over with force",
        )
        meta = self._metadata(group_key, None, None, None, converter)
        meta.update(_typed_footer(members))
        meta.update(_period_footer(members))
        meta[META_MEMBERS] = json.dumps(members, sort_keys=True, ensure_ascii=False)
        meta[META_MEMBER_COLUMNS] = json.dumps(list(member_columns))
        if renamed := _renamed_footer(
            m.get(ENTRY_PARTITION_RENAMED, {}) for m in members.values()
        ):
            meta[META_PARTITION_RENAMED] = renamed
        order = ", ".join(_ident(c) for c in [*member_columns, ORIGIN_COLUMN])
        query = "SELECT * FROM novo"
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp_out = staging / f"{group_key}.parquet{TMP_SUFFIX}"
        scratch = _scratch_dir(staging)
        try:
            with self._duck(scratch) as conn:
                if existing is not None:
                    # A file written before the rule may hold ``Ano`` under
                    # ``ano=``: DuckDB would never show it, and
                    # ``UNION ALL BY NAME`` would keep it forever.
                    drop = _duckdb_legacy_clashes(
                        conn, [existing], self._partition_types(partitions)
                    )
                    if drop:
                        cols = [
                            c
                            for c in _describe(conn, _lit(str(existing)))
                            if c not in drop
                        ]
                        if not cols:
                            raise LakeError(
                                "No columns left in existing file after dropping "
                                f"colliding partition keys {sorted(drop)}"
                            )
                        keep = ", ".join(_ident(c) for c in cols)
                    else:
                        keep = "*"
                    query = (
                        f"SELECT {keep} FROM read_parquet({_lit(str(existing))}, "
                        "hive_partitioning=false) "
                        f"WHERE {_ident(ORIGIN_COLUMN)} <> {_lit(key)} "
                        f"UNION ALL BY NAME {query}"
                    )
                conn.register("novo", plain_table(frame.to_arrow()))
                copy_to = f"TO {_lit(str(tmp_out))} ({_kv_options(meta)})"
                sorted_query = f"{query} ORDER BY {order}"
                # The sort columns are constant in a member (its member columns and
                # ``_origem``): the members are written one after another, in
                # their order, and nothing is sorted (a sort of the whole file
                # needs memory in proportion to it).
                files = mine = None
                in_order = (
                    _ordered_members(
                        [*member_columns, ORIGIN_COLUMN], member_columns, members
                    )
                    if complete
                    else None
                )
                if in_order:
                    mine = scratch / f"member-{key}.parquet"
                    conn.execute(
                        f"COPY (SELECT * FROM novo) TO {_lit(str(mine))} "
                        "(FORMAT parquet, COMPRESSION snappy)"
                    )
                    # The file is read whole: a member that replaces one of its
                    # rows, or a legacy column to drop, takes the sort.
                    whole = None
                    if existing is not None and not replaces and keep == "*":
                        whole = [existing]
                    files = _ordered_files(in_order, {key: mine}, whole)
                try:
                    if files is None:
                        conn.execute(f"COPY ({sorted_query}) {copy_to}")
                    else:
                        conn.execute(
                            f"COPY ({_ordered_select(conn, query, files)}) {copy_to}"
                        )
                        if not _origin_runs_match(
                            tmp_out,
                            [
                                (k, int(members[k]["rows"]))
                                for k in in_order  # type: ignore[union-attr]
                                if int(members[k]["rows"])
                            ],
                        ):
                            # DuckDB did not keep the order of the files: sort.
                            logger.warning(
                                "lake: %s: the ordered write came out of order; "
                                "sorting it",
                                path.name,
                            )
                            conn.execute(f"COPY ({sorted_query}) {copy_to}")
                finally:
                    if mine is not None:
                        mine.unlink(missing_ok=True)
                rows = pq.ParquetFile(tmp_out).metadata.num_rows
                self._move(tmp_out, path)
        except BaseException:
            tmp_out.unlink(missing_ok=True)
            raise
        finally:
            if scratch != staging:
                shutil.rmtree(scratch, ignore_errors=True)
        return LakeWriteResult(src, [path], "converted", int(rows))

    def is_current_group(
        self,
        group_key: str,
        members: Sequence[GroupMember],
        *,
        partitions: dict[str, Any] | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        prune: bool = True,
        member_stats: bool = False,
    ) -> bool:
        """Whether :meth:`write_group` would skip this group.

        Hashes the raw files and reads the footer once, nothing else: a
        converter can ask before decoding anything. Always ``False`` with
        ``force``. Pass the same ``member_stats`` as to :meth:`write_group`: with
        it, a member whose entry has no ``null_counts`` makes the group stale.
        """
        if self.force:
            return False
        plan = self._plan_group(
            group_key,
            members,
            dict(partitions or {}),
            contract_version,
            converter_version,
            prune,
            member_stats,
        )
        return plan.is_current

    def write_group(
        self,
        group_key: str,
        members: Sequence[GroupMember],
        *,
        partitions: dict[str, Any] | None = None,
        converter: str = "quantilica-analytics",
        contract_version: int | None = None,
        converter_version: str | None = None,
        prune: bool = True,
        sort_by: Sequence[str] | None = None,
        schema: Mapping[str, str | pl.DataType] | None = None,
        replaces: Sequence[str] = (),
        replace_partition: bool = False,
        member_stats: bool = False,
    ) -> GroupWriteResult:
        """Write all the members of a group into ``<group_key>.parquet``, once.

        The group is the set of raw files of one partition that share a Parquet.
        ``members`` is the complete list: the group is skipped when every member
        is in the file with the same ``sha256`` (and versions, see below), and
        otherwise rewritten in a single pass, whatever the number of members
        that changed. :meth:`write_member` would rewrite it once per member.

        * Members already in the file and unchanged keep their rows, copied
          from the existing file; only the changed ones are read from their
          ``data`` (a function is called only then).
        * With ``prune`` (the default), a member of the existing file that is no
          longer in ``members`` is dropped from the rows and the footer, and
          listed in ``removed``. With ``prune=False`` the list may be partial:
          the members of the file that are not in it are carried over untouched.
          ``prune=False`` refuses (``LakeError``) to rewrite a file that is not
          in a usable state (see below), since it could not carry its members.
        * ``contract_version`` and ``converter_version`` are recorded in each
          written member's entry. When given, a member counts as current only
          if its entry has the same value; an entry from before the versions
          were recorded has none and is therefore rewritten. When ``None``, the
          versions are not compared.
        * A changed member's ``columns`` (``uf``, ``parte``...) also make it
          stale, and so does a different set of column names in the footer.
        * An existing file that is not usable (another layout version, other
          member columns, members that do not add up to its rows, or ``-NNN``
          parts) is rewritten whole, as if every member had changed; with
          ``prune`` the members it listed that are not in ``members`` are
          reported in ``removed``.

        Schema: a group holds one schema. The staged members are compared, by
        column name and type, with each other and with the existing file; a
        difference (a type, a missing or an extra column) is a ``LakeError``
        naming the member, the column and both types, instead of a silent
        upcast. Two differences are settled without being asked: a column of
        type ``NULL`` (all null) takes the type the other members have, and
        ``TIMESTAMP_NS`` meeting ``TIMESTAMP`` becomes ``TIMESTAMP``.
        ``schema`` (column -> DuckDB type name or Polars dtype; not partition
        keys, member columns or ``_origem``) lifts the comparison for the
        columns it lists: every member and the kept rows are cast to it, and a
        column a member lacks is filled with nulls. Every cast is checked by
        casting back: a column whose non-null values do not survive the round
        trip (a ``DOUBLE`` rounded to ``BIGINT``, ``'007'`` made ``7``, a
        narrower ``DECIMAL``, a ``TIMESTAMP`` cut to a ``DATE``) is a
        ``LakeError`` with the column, the types and the count. Widening casts
        pass. ``schema`` only acts when the group is rewritten.

        A data column that collides with a partition key is renamed
        ``<name>_dado`` (see :meth:`write_polars`). The group has the column if
        any of its members does: the others, and the rows kept from the existing
        file, are filled with nulls, and a column the file had only from members
        that are gone leaves with them. A ``schema`` entry that differs from a key
        only in case is declared under the renamed name (and logged); the exact key
        is refused. The renames of each member are in its ``quantilica.members``
        entry (``partition_renamed``), and the footer's
        ``quantilica.partition_renamed`` is rebuilt from the members the file
        holds. A data column that differs from a member column only in case is a
        ``LakeError``.

        Member statistics: with ``member_stats=True`` every member written in
        this call records ``null_counts`` in its ``quantilica.members`` entry, a
        ``{column: n}`` with the exact number of nulls of each data column **the
        member itself carried** (counted on the member's staged Parquet, before
        the group's union schema or ``schema`` fills the columns it lacks with
        nulls). A column the member did not have is absent from the dictionary,
        which tells "column missing" from "column present and all null". Only
        the data columns are counted: the member columns (``uf``, ``mes``...) and
        ``_origem`` are not, and neither are partition keys (they live in the
        folder). A member with 0 rows has every column it carried at ``0``. The
        count is a DuckDB aggregation over the staged Parquet (streamed, with
        no collect, so the cost is a read of the member's columns). A member
        kept from the existing file brings its entry as it was, ``null_counts``
        included; with ``member_stats`` a kept member whose entry has none is
        stale and is rewritten, so the entries of a file written with the
        option never mix with and without the statistic (members carried over by
        ``prune=False``, which are not in ``members``, are the exception: they
        cannot be rewritten). Off (the default) the footer is exactly the one
        written before the option existed; entries of kept members keep any
        ``null_counts`` they already have.

        Columns of the file with ``member_stats``: the group's data columns are
        the union of the ``null_counts`` keys of the kept members, the columns
        of the members written in this call and the ``schema`` columns (member
        columns and ``_origem`` always stay). The kept rows are projected to
        that set, with their types from the existing file, so a column only a
        removed member (an old version that left the raw files) carried leaves
        the file without rewriting the kept members: their ``data`` is not
        called. If a kept member has no ``null_counts`` (only possible for
        members carried over by ``prune=False``) no column is dropped. Without
        ``member_stats`` the columns are those of the existing file, as before.

        Memory: nothing is collected. A ``LazyFrame`` is streamed to a staged
        Parquet, a ``Path`` or :class:`DuckSource` goes through DuckDB, and the
        file is written by DuckDB from those staged files plus the kept rows
        of the existing file, spilling to disk. The staging and spill
        directories are under ``QUANTILICA_LAKE_SCRATCH`` when set (see
        :meth:`write_duckdb`), never in the lake.

        One file: a group is always a single ``<group_key>.parquet``.
        ``max_part_bytes`` does not apply to it (it is ignored, with a warning)
        and a set of ``-NNN`` parts left by an older run is replaced.

        Order: without ``sort_by`` the rows are written with
        ``preserve_insertion_order`` off, so the order of the rows, and of the
        members among themselves, is not guaranteed (a member's rows are not
        necessarily contiguous). ``sort_by`` (column names) orders the rows. When
        every ``sort_by`` column is a member column or ``_origem`` (constant in a
        member: the usual ``sort_by=[*columns, "_origem"]``), the rows are written
        without a sort whenever the members can be read one after another: all
        the members are new or rewritten, or the existing file keeps all its
        members and they come together in the order (new members before or after
        them, as when a late member joins a group). The members are then written
        in the order of those values (ties broken by the member key), in the memory
        of one scan instead of the group's. The order of the rows inside a member
        is not a guarantee (in practice it is the order of the source, but it is
        not checked); what is checked, reading one column, is that the members
        come one after another in the expected order, and if they do not the write
        is redone with the sort. Otherwise (kept members between the new ones, a
        member rewritten with kept ones around it, a ``sort_by`` column that is a
        data column) the rows are ordered with an ``ORDER BY``, which costs a sort
        with spill to disk, can exceed a tight memory limit on a large group, and
        does not keep the order of the rows that tie.

        Nullability follows the path: a column with no nulls in a file written
        without the sort is ``REQUIRED`` in the Parquet schema, while the sort
        path of :meth:`write_member` leaves every column ``OPTIONAL``.

        Migration: ``replaces`` (file keys of per-raw-file Parquets of the same
        partition) or ``replace_partition`` (every other Parquet directly in the
        partition folder) name *candidates* for deletion after the group is
        published, under the same lock. A candidate is deleted only if all of
        these hold: its footer has no ``quantilica.members`` (it is not a grouped
        file), it has an ``origin_sha256`` that is the digest of one of the
        group's members (so every row it holds is in the group), and it has this
        dataset's ``source_id`` and ``dataset_id``. Anything else stays, with a
        warning in the log, and is listed in ``not_replaced``; so another group of
        the same partition, or a Parquet written later by another path, is never
        deleted. Deleted files are listed in ``replaced``. A skipped group runs the
        same test (a rerun after a crash between the publish and the removal).

        The dataset lock is held while the members' ``data`` are evaluated.

        Connection: each call opens a DuckDB connection (10 to 35 ms) unless it
        runs inside :meth:`session`, which shares one among the calls of a block.
        """
        partitions = dict(partitions or {})
        if self.max_part_bytes is not None:
            logger.warning(
                "lake: max_part_bytes does not apply to a group; %s is one file",
                group_key,
            )
        with dataset_lock(self.dataset_dir):
            plan = self._plan_group(
                group_key,
                members,
                partitions,
                contract_version,
                converter_version,
                prune,
                member_stats,
            )
            if plan.blocked:
                raise LakeError(
                    f"group {group_key!r}: the existing file is not in a usable "
                    "state (another layout version, other member columns, rows that "
                    "do not add up, or numbered parts); with prune=False its "
                    "members cannot be carried over. Rewrite it with prune=True."
                )
            if reserved := {
                *partitions,
                *self.descriptor.partition_keys,
                *plan.columns,
                ORIGIN_COLUMN,
            }.intersection(schema or ()):
                raise ValueError(
                    f"schema cannot declare partition keys, member columns or "
                    f"{ORIGIN_COLUMN!r}: {sorted(reserved)}"
                )
            if plan.is_current and not self.force:
                logger.info("lake: group %s is current", group_key)
                result = GroupWriteResult(
                    None,
                    plan.state.parts,
                    "skipped",
                    kept=[*plan.kept, *plan.carried],
                )
            else:
                staging = self._staging_dir()
                try:
                    result = self._group_convert(
                        plan,
                        staging,
                        partitions=partitions,
                        converter=converter,
                        contract_version=contract_version,
                        converter_version=converter_version,
                        sort_by=list(sort_by or ()),
                        schema=schema,
                        member_stats=member_stats,
                    )
                finally:
                    self._cleanup_staging(staging)
                self._save_descriptor(partitions, None, converter)
            result.replaced, result.not_replaced = self._remove_replaced(
                plan.target, group_key, result.outputs, replaces, replace_partition
            )
        if result.status == "converted":
            logger.info(
                "lake: group %s -> %d rows (%d written, %d kept, %d removed)",
                group_key,
                result.rows,
                len(result.written),
                len(result.kept),
                len(result.removed),
            )
        return result

    def _remove_replaced(
        self,
        target: Path,
        group_key: str,
        outputs: list[Path],
        replaces: Sequence[str],
        replace_partition: bool,
    ) -> tuple[list[Path], list[Path]]:
        """Delete the per-raw-file Parquets the published group replaces.

        Returns ``(removed, kept)``; see :meth:`write_group` for the test.
        """
        self._forget_origins(target)
        if not replaces and not replace_partition:
            return [], []
        if replace_partition:
            candidates = sorted(target.glob("*.parquet"))
        else:
            candidates = [p for key in replaces for p in _part_files(target, key)]
            for key in replaces:
                if not (target / f"{key}.parquet").exists() and not _part_files(
                    target, key
                ):
                    logger.warning("lake: replaces: no Parquet with key %r", key)
        try:
            published = json.loads(_footer(outputs[0]).get(META_MEMBERS, "{}"))
        except ValueError:
            published = {}
        shas = {m.get("origin_sha256") for m in published.values()} - {None, ""}
        removed: list[Path] = []
        kept: list[Path] = []
        for path in candidates:
            if path in outputs or not path.is_file():
                continue
            meta = _footer(path)
            if (
                meta.get("quantilica.source_id") != self.descriptor.source_id
                or meta.get("quantilica.dataset_id") != self.descriptor.dataset_id
            ):
                reason = "another dataset"
            elif meta.get(META_FILE_KEY) == group_key:
                continue
            elif META_MEMBERS in meta:
                reason = "it is a grouped file (another group)"
            elif not meta.get(META_ORIGIN_SHA):
                reason = "it has no origin_sha256"
            elif meta[META_ORIGIN_SHA] not in shas:
                reason = "its origin is not a member of the group"
            else:
                path.unlink()
                removed.append(path)
                continue
            logger.warning("lake: %s kept, not replaced: %s", path, reason)
            kept.append(path)
        return removed, kept

    def _plan_group(
        self,
        group_key: str,
        members: Sequence[GroupMember],
        partitions: dict[str, Any],
        contract_version: int | None,
        converter_version: str | None,
        prune: bool,
        member_stats: bool = False,
    ) -> _GroupPlan:
        if not members:
            raise ValueError("write_group needs at least one member.")
        columns = list(members[0].columns)
        reserved = {*partitions, *self.descriptor.partition_keys, ORIGIN_COLUMN}
        if clash := reserved.intersection(columns):
            raise ValueError(
                f"member columns {sorted(clash)} clash with reserved names"
            )
        if clash := ENTRY_FIELDS.intersection(columns):
            raise ValueError(
                f"member columns {sorted(clash)} clash with the fields of a "
                "quantilica.members entry"
            )
        digests: dict[Path, str] = {}
        resolved: list[tuple[GroupMember, str, str]] = []
        declared: dict[str, tuple[str, ...]] = {}
        periods: dict[str, str | None] = {}
        own = output_id(partitions, group_key)
        seen: set[str] = set()
        for member in members:
            if list(member.columns) != columns:
                raise ValueError(
                    "every member of a group must have the same member columns; "
                    f"got {list(member.columns)} and {columns}"
                )
            for name, value in member.columns.items():
                if not isinstance(value, str):
                    raise TypeError(
                        f"member column {name!r}: expected str, got {value!r}"
                    )
            src = Path(member.src)
            key = member.key or file_key(src)
            if key in seen:
                raise ValueError(f"duplicate member key {key!r} in group {group_key!r}")
            seen.add(key)
            period = _normalize_period(member.period)
            if period is not None:
                _check_period_partitions(period, partitions)
            periods[key] = period
            if member.origin_outputs is not None:
                declared[key] = _normalize_outputs(member.origin_outputs, own)
            if member.sha256:
                digest = member.sha256
            else:
                if src not in digests:
                    digests[src] = sha256_file(src)
                digest = digests[src]
            resolved.append((member, key, digest))
        if len({p is None for p in periods.values()}) > 1:
            raise ValueError(
                f"group {group_key!r}: either every member has a period or none does"
            )
        target = self._target(partitions)
        state = self._group_state(target, group_key, columns)
        changed: list[tuple[GroupMember, str, str]] = []
        kept: list[str] = []
        for item in resolved:
            member, key, digest = item
            if not self.force and _entry_is_current(
                state.members.get(key),
                digest,
                columns=member.columns,
                contract=member.contract,
                contract_version=_member_contract_version(member, contract_version),
                converter_version=converter_version,
                origin_outputs=declared.get(key),
                require_null_counts=member_stats,
                min_converter_revision=self._min_revision,
                period=periods[key],
                strict_period=True,
            ):
                kept.append(key)
            else:
                changed.append(item)
        if prune:
            orphans = sorted(set(state.known) - seen)
            carried: list[str] = []
        else:
            orphans = []
            carried = sorted(set(state.members) - seen)
        # The group as it will be: the members of this call plus the entries
        # carried over from the file. A mix would only fail when the profile is read.
        _check_period_members(
            {
                **{k: state.members[k] for k in carried},
                **{k: _period_field(periods[k]) for k in periods},
            },
            f"group {group_key!r}",
            "pass a period for every member (or for none), or prune (the "
            "default) the members that are not in this call",
        )
        return _GroupPlan(
            target,
            group_key,
            state,
            resolved,
            columns,
            changed,
            kept,
            carried,
            orphans,
            blocked=not prune and bool(state.parts) and not state.usable,
        )

    def _group_state(
        self, target: Path, group_key: str, columns: list[str]
    ) -> _GroupState:
        """The group as the lake holds it, reading each footer once.

        An existing file that is not a grouped file is an error. A grouped file
        that is not usable (see :meth:`write_group`) is reported with its files
        and the keys its footer lists (``known``) but no ``members``, so every
        member is rewritten and the files are replaced.
        """
        files = _group_files(target, group_key)
        if not files:
            return _GroupState()
        for path, kv, _rows in files:
            if META_MEMBERS not in kv:
                raise LakeError(
                    f"{path.name} is not the grouped file {group_key!r} "
                    f"(file key {kv.get(META_FILE_KEY)!r}); refusing to overwrite it"
                )
        parts = [path for path, _, _ in files]
        known: set[str] = set()
        merged: dict[str, dict[str, Any]] = {}
        usable = [path.name for path in parts] == [f"{group_key}.parquet"]
        for _path, kv, rows in files:
            try:
                entries = json.loads(kv[META_MEMBERS])
                known.update(entries)
                if kv.get(META_LAYOUT) != str(self.descriptor.layout_version):
                    usable = False
                if json.loads(kv.get(META_MEMBER_COLUMNS, "[]")) != columns:
                    usable = False
                if sum(int(e.get("rows", 0)) for e in entries.values()) != rows:
                    usable = False
                if merged.keys() & entries.keys():
                    usable = False
                merged.update(entries)
            except (ValueError, AttributeError, TypeError):
                usable = False
        return _GroupState(
            merged if usable else {}, parts, usable=usable, known=sorted(known)
        )

    def _group_convert(
        self,
        plan: _GroupPlan,
        staging: Path,
        *,
        partitions: dict[str, Any],
        converter: str,
        contract_version: int | None,
        converter_version: str | None,
        sort_by: list[str],
        schema: Mapping[str, str | pl.DataType] | None,
        member_stats: bool = False,
    ) -> GroupWriteResult:
        group_key = plan.group_key
        types = self._partition_types(partitions)
        work = staging / "duck"
        work.mkdir()
        try:
            with self._duck(work) as conn:
                # Explicit either way: a session's connection outlives the call.
                conn.execute(
                    f"SET preserve_insertion_order = {'true' if sort_by else 'false'}"
                )
                wanted: dict[str, str] = {}
                for name, dtype in (schema or {}).items():
                    target = name
                    if _partition_clashes([name], types):
                        # Its data would be renamed, not written under this name.
                        target = _dado_name(name, set())
                        logger.warning(
                            "lake: group %s: schema column %r collides with a "
                            "partition key; declared as %r",
                            group_key,
                            name,
                            target,
                        )
                    wanted[target] = _canonical_type(conn, dtype)
                carried = [*plan.kept, *plan.carried]
                entries: dict[str, dict[str, Any]] = {
                    k: plan.state.members[k] for k in carried
                }
                staged: dict[str, Path] = {}
                for i, (member, key, digest) in enumerate(plan.changed):
                    data = member.data() if callable(member.data) else member.data
                    out = staging / f"member-{i:06d}.parquet{TMP_SUFFIX}"
                    rows, found = self._stage_member(
                        conn,
                        data,
                        Path(member.src),
                        key,
                        dict(member.columns),
                        types,
                        partitions,
                        out,
                        typed=member.contract is not None,
                    )
                    staged[key] = out
                    entries[key] = {
                        "origin_file": Path(member.src).name,
                        "origin_sha256": digest,
                        "rows": rows,
                        "converted_at": datetime.now(UTC).isoformat(timespec="seconds"),
                        **member.columns,
                        **_version_fields(
                            _member_contract_version(member, contract_version),
                            converter_version,
                            self.converter_revision,
                        ),
                        **_typed_entry_fields(member.contract),
                        **(
                            {"cast_nulls": dict(member.cast_nulls)}
                            if member.cast_nulls
                            else {}
                        ),
                        **(
                            {"cast_report": dict(member.cast_report)}
                            if member.cast_report
                            else {}
                        ),
                        **(
                            {"missing_columns": list(member.missing_columns)}
                            if member.missing_columns
                            else {}
                        ),
                        **_outputs_field(member.origin_outputs),
                        **_renamed_field(found),
                        **_period_field(_normalize_period(member.period)),
                        **(
                            {
                                "null_counts": _null_counts(
                                    conn, out, {*member.columns, ORIGIN_COLUMN}
                                )
                            }
                            if member_stats
                            else {}
                        ),
                    }
                existing = (
                    "[" + ", ".join(_lit(str(p)) for p in plan.state.parts) + "]"
                    if carried
                    else None
                )
                carried_select = "*"
                # (label, member key or None for the existing file, description)
                sources: list[tuple[str, str | None, dict[str, str]]] = []
                staged_desc = {
                    key: _describe(conn, _lit(str(staged[key])))
                    for key in sorted(staged)
                }
                project: dict[str, str] | None = None
                if existing is not None:
                    conn.register("keep", pa.table({"k": sorted(carried)}))
                    present = _describe(conn, existing)
                    if member_stats:
                        project = self._projected_columns(
                            plan, carried, staged_desc, wanted, present
                        )
                        if project is not None:
                            present = project
                            carried_select = ", ".join(_ident(c) for c in project)
                    # A column the file got only from members that are gone (or
                    # rewritten without it) leaves with them.
                    previous = json.loads(
                        _footer(plan.state.parts[0]).get(META_PARTITION_RENAMED, "{}")
                    )
                    stale = _renamed_targets([previous]) - _renamed_targets(
                        e.get(ENTRY_PARTITION_RENAMED, {}) for e in entries.values()
                    )
                    # A file from before the rule may hold ``Ano`` under ``ano=``.
                    stale |= _duckdb_legacy_clashes(conn, plan.state.parts, types)
                    if stale.intersection(present):
                        present = {c: t for c, t in present.items() if c not in stale}
                        carried_select = ", ".join(_ident(c) for c in present)
                    sources.append(("the existing file", None, present))
                for key, desc in staged_desc.items():
                    sources.append((f"member {key!r}", key, desc))
                # One member renamed a column that collides with the partition: the
                # group has it, and the members that do not are filled with nulls.
                for name in sorted(
                    _renamed_targets(
                        e.get(ENTRY_PARTITION_RENAMED, {}) for e in entries.values()
                    )
                ):
                    if name in wanted:
                        continue
                    kinds = {d[name] for _, _, d in sources if name in d}
                    wanted[name] = _widest_type(kinds)
                targets = _unify_types([(lb, d) for lb, _, d in sources], wanted)
                normalized: list[tuple[str, dict[str, str]]] = []
                for label, key, desc in sources:
                    if _needs_cast(desc, targets, wanted):
                        if key is None:
                            _check_roundtrip(
                                conn,
                                label,
                                f"(SELECT * FROM read_parquet({existing}, "
                                "hive_partitioning=false, union_by_name=true) WHERE "
                                f"{_ident(ORIGIN_COLUMN)} IN (SELECT k FROM keep))",
                                desc,
                                targets,
                            )
                            carried_select = _schema_select(desc, targets, wanted)
                        else:
                            staged[key] = self._cast_staged(
                                conn, label, staged[key], desc, targets, wanted
                            )
                        desc = _apply_targets(desc, targets, wanted)
                    normalized.append((label, desc))
                for label, desc in normalized[1:]:
                    _check_same_schema(label, desc, normalized[0][1], normalized[0][0])

                def order_of(k: str) -> tuple:
                    return tuple(entries[k].get(c) for c in plan.columns), k

                order_new = sorted(staged, key=order_of)
                _check_typed_entries(group_key, entries)
                meta = self._metadata(group_key, None, None, None, converter)
                meta.update(_typed_footer(entries))
                meta.update(_period_footer(entries))
                meta[META_MEMBER_COLUMNS] = json.dumps(plan.columns)
                meta[META_MEMBERS] = json.dumps(
                    entries, sort_keys=True, ensure_ascii=False
                )
                if renamed := _renamed_footer(
                    e.get(ENTRY_PARTITION_RENAMED, {}) for e in entries.values()
                ):
                    meta[META_PARTITION_RENAMED] = renamed
                tmp_out = staging / f"{group_key}.parquet{TMP_SUFFIX}"
                branches = []
                if carried:
                    conn.register("keep", pa.table({"k": sorted(carried)}))
                    branches.append(
                        f"SELECT {carried_select} FROM read_parquet({existing}, "
                        "hive_partitioning=false, union_by_name=true) "
                        f"WHERE {_ident(ORIGIN_COLUMN)} IN (SELECT k FROM keep)"
                    )
                if staged:
                    files = (
                        "[" + ", ".join(_lit(str(staged[k])) for k in order_new) + "]"
                    )
                    branches.append(
                        f"SELECT * FROM read_parquet({files}, "
                        "hive_partitioning=false, union_by_name=true)"
                    )
                query = " UNION ALL BY NAME ".join(branches)
                sorted_query = query
                if sort_by:
                    order_by = ", ".join(_ident(c) for c in sort_by)
                    sorted_query = f"SELECT * FROM ({query}) ORDER BY {order_by}"
                copy_to = f"TO {_lit(str(tmp_out))} ({_kv_options(meta)})"
                files = None
                in_order = _ordered_members(sort_by, plan.columns, entries)
                if in_order:
                    # Every sort_by column is constant in a member: no sort, the
                    # members are written one after another, in the order they
                    # take (the sort needs memory in proportion to the file).
                    whole = None
                    if carried and carried_select == "*":
                        # The kept members are the whole existing file.
                        if set(carried) == set(plan.state.members):
                            whole = list(plan.state.parts)
                    files = _ordered_files(in_order, staged, whole)
                if files is None:
                    conn.execute(f"COPY ({sorted_query}) {copy_to}")
                else:
                    conn.execute(
                        f"COPY ({_ordered_select(conn, query, files)}) {copy_to}"
                    )
                    if not _origin_runs_match(
                        tmp_out,
                        [
                            (k, int(entries[k]["rows"]))
                            for k in in_order  # type: ignore[union-attr]
                            if int(entries[k]["rows"])
                        ],
                    ):
                        # DuckDB did not keep the order of the files: sort.
                        logger.warning(
                            "lake: group %s: the ordered write came out of order; "
                            "sorting it",
                            group_key,
                        )
                        conn.execute(f"COPY ({sorted_query}) {copy_to}")
                total = pq.ParquetFile(tmp_out).metadata.num_rows
                expected = sum(int(e["rows"]) for e in entries.values())
                if total != expected:
                    tmp_out.unlink(missing_ok=True)
                    raise LakeError(
                        f"group {group_key!r}: the file has {total} rows but its "
                        f"members add up to {expected}"
                    )
                outputs = self._publish(plan.target, group_key, [tmp_out])
        finally:
            shutil.rmtree(work, ignore_errors=True)
        return GroupWriteResult(
            None,
            outputs,
            "converted",
            total,
            written=list(staged),
            kept=list(carried),
            removed=list(plan.orphans),
        )

    @staticmethod
    def _projected_columns(
        plan: _GroupPlan,
        carried: Sequence[str],
        staged_desc: Mapping[str, Mapping[str, str]],
        schema: Mapping[str, str | pl.DataType] | None,
        present: Mapping[str, str],
    ) -> dict[str, str] | None:
        """Columns of the existing file the group keeps, with ``member_stats``.

        The union of the ``null_counts`` keys of the kept members, the data
        columns of the members written now and the ``schema`` columns, plus the
        member columns and ``_origem`` (types from the existing file). ``None``
        (keep every column) when a kept entry has no ``null_counts``: it cannot
        say which columns it carried (only members carried over by ``prune=False``
        can be in that case).
        """
        entries = [plan.state.members[k] for k in carried]
        if not all(isinstance(e.get("null_counts"), Mapping) for e in entries):
            return None
        data: set[str] = set(schema or ())
        for e in entries:
            data.update(e["null_counts"])
        own = {*plan.columns, ORIGIN_COLUMN}
        for desc in staged_desc.values():
            data.update(c for c in desc if c not in own)
        return {c: t for c, t in present.items() if c in own or c in data}

    @staticmethod
    def _cast_staged(
        conn,
        label: str,
        path: Path,
        present: dict[str, str],
        targets: dict[str, str],
        fill: dict[str, str],
    ) -> Path:
        """Rewrite a staged member with the ``targets`` columns cast (checked)."""
        source = f"read_parquet({_lit(str(path))}, hive_partitioning=false)"
        _check_roundtrip(conn, label, source, present, targets)
        out = path.with_name(path.name + ".cast")
        conn.execute(
            f"COPY (SELECT {_schema_select(present, targets, fill)} FROM {source}) "
            f"TO {_lit(str(out))} ({parquet_options().duckdb()})"
        )
        path.unlink()
        return out

    def _stage_member(
        self,
        conn,
        data: MemberData,
        src: Path,
        key: str,
        columns: dict[str, str],
        types: Mapping[str, str],
        partitions: Mapping[str, Any],
        out: Path,
        *,
        typed: bool = False,
    ) -> tuple[int, list[_PartitionClash]]:
        """Write the member's rows, with its columns and ``_origem``, to ``out``.

        A member of a typed contract (``typed``) whose data is a Polars frame has its
        reserved columns checked (``geom_wkb`` binary, ``bbox_*`` numeric...): the
        caller conformed them already, so a wrong type is a bug to refuse.

        Data columns that collide with a partition key follow the rule above
        :func:`_polars_resolve_partitions` (``Ano`` becomes ``ano_dado``; ``ano`` is
        dropped when it repeats the folder's value and renamed when it does not); a
        data column named like a member column or ``_origem``, ignoring case, is an
        error. Returns the rows and what it did.
        """
        own = {*columns, ORIGIN_COLUMN}
        if isinstance(data, pl.LazyFrame | pl.DataFrame):
            names = (
                data.collect_schema().names()
                if isinstance(data, pl.LazyFrame)
                else data.columns
            )
            _refuse_member_named(src, names, own)
            if typed:
                schema = (
                    data.collect_schema()
                    if isinstance(data, pl.LazyFrame)
                    else data.schema
                )
                try:
                    for name in names:
                        if name in RESERVADOS and name != ORIGIN_COLUMN:
                            lake_tipos.check_reserved_dtype(name, name, schema[name])
                            if (
                                RESERVADOS[name] == "float64"
                                and schema[name] != pl.Float64
                            ):
                                raise lake_tipos.TiposError(
                                    f"{name} do membro deve ser float64 (é "
                                    f"{schema[name]}); conforme-o com conform_polars"
                                )
                except lake_tipos.TiposError as exc:
                    raise LakeError(f"{src.name}: {exc}") from exc
            frame, clashes = _polars_resolve_partitions(
                data, partitions, types, reserved=own, label=key
            )
            remaining = (
                frame.collect_schema().names()
                if isinstance(frame, pl.LazyFrame)
                else frame.columns
            )
            if not remaining:
                raise LakeError(f"{src.name}: no payload columns to write")
            frame = frame.with_columns(
                *(_member_literal(k, v) for k, v in columns.items()),
                pl.lit(key, dtype=pl.String).alias(ORIGIN_COLUMN),
            )
            write_polars_parquet(frame, out, {})  # a LazyFrame is streamed
        elif isinstance(data, Path | DuckSource):
            source = (
                f"read_parquet({_lit(str(data))}, hive_partitioning=false)"
                if isinstance(data, Path)
                else f"({data.sql})"
            )
            names = [
                r[0]
                for r in conn.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()
            ]
            _refuse_member_named(src, names, own)
            kept, clashes = _duckdb_resolve_partitions(
                conn,
                source,
                [(n, n) for n in names],
                partitions,
                types,
                reserved=own,
                label=key,
            )
            if not kept:
                raise LakeError(f"{src.name}: no payload columns to write")
            payload = ", ".join(f"{_ident(s)} AS {_ident(o)}" for s, o in kept)
            extra = [f"{_lit(v)}::VARCHAR AS {_ident(k)}" for k, v in columns.items()]
            extra.append(f"{_lit(key)}::VARCHAR AS {_ident(ORIGIN_COLUMN)}")
            conn.execute(
                f"COPY (SELECT {payload}, {', '.join(extra)} FROM {source}) "
                f"TO {_lit(str(out))} ({parquet_options().duckdb()})"
            )
        else:
            raise TypeError(
                f"{src.name}: member data must be a DataFrame, LazyFrame, Path or "
                f"DuckSource (or a function returning one), got {type(data).__name__}"
            )
        return int(pq.ParquetFile(out).metadata.num_rows), clashes

    # -- shared plumbing --

    def _partition_types(self, partitions: Mapping[str, Any] | None) -> dict[str, str]:
        """Declared type of every partition key of a write (``varchar`` if none)."""
        keys = [*self.descriptor.partition_keys]
        keys += [k for k in partitions or () if k not in keys]
        return {k: self.descriptor.partition_types.get(k, "varchar") for k in keys}

    def _target(self, partitions: dict[str, Any]) -> Path:
        """Partition directory for the write; validates keys against the descriptor."""
        keys = list(partitions)
        declared = self.descriptor.partition_keys
        if declared and keys != declared:
            raise LakeError(
                f"Partitions {keys} do not match the dataset's keys {declared}."
            )
        return partition_dir(self.dataset_dir, partitions)

    def _staging_dir(self) -> Path:
        """Work directory of one write: the Parquet is staged here, then moved.

        Under ``QUANTILICA_LAKE_SCRATCH`` when set (``lake build --scratch``
        passes it to the converter processes), so the temporary Parquet stays
        off the lake's volume and only the finished file is moved there (see
        :func:`_durable_replace`). Otherwise ``<dataset>/.tmp``.
        """
        scratch = os.environ.get(LAKE_SCRATCH_ENV)
        if scratch:
            return _make_scratch_dir(Path(scratch), STAGE_PREFIX)
        base = self.dataset_dir / TMP_DIRNAME
        base.mkdir(parents=True, exist_ok=True)
        return Path(tempfile.mkdtemp(dir=base))

    def _cleanup_staging(self, staging: Path) -> None:
        shutil.rmtree(staging, ignore_errors=True)
        if staging.parent == self.dataset_dir / TMP_DIRNAME:
            try:
                staging.parent.rmdir()  # only when no other writer left anything
            except OSError:
                pass

    def _move(self, tmp: Path, final: Path) -> None:
        """Publish a staged file (see :func:`_durable_replace`)."""
        self._forget_origins(final.parent)
        _durable_replace(tmp, final, self.dataset_dir / TMP_DIRNAME)

    def _skip_if_current(
        self,
        target: Path,
        key: str,
        src: Path | None,
        digest: str,
        contract: DataContract | None,
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult | None:
        if self.force:
            return None
        version = contract.version if contract is not None else None
        if origin_matches(
            target,
            key,
            digest,
            layout_version=self.descriptor.layout_version,
            contract_version=version,
            origin_outputs=origin_outputs,
            min_converter_revision=self._min_revision,
            contract=contract,
        ):
            return LakeWriteResult(src, _part_files(target, key), "skipped")
        return None

    def _metadata(
        self,
        key: str,
        src: Path | None,
        digest: str | None,
        contract: DataContract | None,
        converter: str,
        origin_outputs: Collection[str] | None = None,
    ) -> dict[str, str]:
        manifest = read_manifest_sidecar(src) if src is not None else None
        meta = manifest_to_metadata(manifest)
        meta.update(
            {
                "quantilica.source_id": self.descriptor.source_id,
                "quantilica.dataset_id": self.descriptor.dataset_id,
                META_LAYOUT: str(self.descriptor.layout_version),
                META_FILE_KEY: key,
                "quantilica.converter": converter,
                "quantilica.writer": f"quantilica-analytics/{__version__}",
                META_CONVERTED_AT: datetime.now(UTC).isoformat(timespec="seconds"),
            }
        )
        if self.converter_revision is not None:
            meta[META_CONVERTER_REVISION] = str(self.converter_revision)
        if src is not None:
            meta["quantilica.origin_file"] = src.name
        if digest is not None:
            meta[META_ORIGIN_SHA] = digest  # the file's own hash beats the manifest's
        if contract is not None:
            meta[META_CONTRACT_ID] = contract.dataset_id
            meta[META_CONTRACT_VERSION] = str(contract.version)
            if contract.conformado:
                meta[META_SCHEMA_VERSION] = str(SCHEMA_VERSION)
                meta[META_CONTRACT_SHA256] = contract.sha256()
        if origin_outputs is not None:
            meta[META_ORIGIN_OUTPUTS] = json.dumps(
                list(_normalize_outputs(origin_outputs)), ensure_ascii=False
            )
        return meta

    def _publish(self, target: Path, key: str, staged: list[Path]) -> list[Path]:
        """Move staged parts into ``target`` and drop leftovers of older splits."""
        self._forget_origins(target)
        target.mkdir(parents=True, exist_ok=True)
        names = (
            [f"{key}.parquet"]
            if len(staged) == 1
            else [f"{key}-{i:03d}.parquet" for i in range(1, len(staged) + 1)]
        )
        outputs = [target / name for name in names]
        for path in outputs:  # "a" split in parts collides with the key "a-001"
            owner = _footer(path).get(META_FILE_KEY) if path.exists() else key
            if owner not in (None, key):
                raise LakeError(
                    f"{path.name} already belongs to file key {owner!r}; "
                    f"refusing to overwrite it with {key!r}"
                )
        hop_dir = self.dataset_dir / TMP_DIRNAME
        if len(staged) > 1:
            # Parts staged on another volume (the scratch) are first copied next
            # to the destination, so the renames below run back to back and the
            # window in which old and new parts coexist stays short.
            moved: list[Path] = []
            copies: list[Path] = []
            try:
                for tmp in staged:
                    if _same_volume(tmp, target):
                        moved.append(tmp)
                    else:
                        copy = _copy_to(tmp, hop_dir)
                        copies.append(copy)
                        moved.append(copy)
            except BaseException:
                for copy in copies:  # no half-copied set left in the dataset
                    copy.unlink(missing_ok=True)
                _rmdir_if_empty_tmp(hop_dir)
                raise
            for tmp, new in zip(staged, moved, strict=True):
                if new is not tmp:
                    tmp.unlink(missing_ok=True)
            staged = moved
        # Highest part first: a partial publish never looks like a complete set.
        for tmp, final in reversed(list(zip(staged, outputs, strict=True))):
            self._move(tmp, final)
        keep = set(outputs)
        for orphan in _part_files(target, key):
            if orphan not in keep:
                orphan.unlink()
        _rmdir_if_empty_tmp(hop_dir)
        return outputs

    def _save_descriptor(
        self,
        partitions: dict[str, Any],
        contract: DataContract | None,
        converter: str,
    ) -> None:
        descriptor = self.descriptor
        if not descriptor.partition_keys and partitions:
            descriptor.partition_keys = list(partitions)
        descriptor.partition_types = _declared_types(descriptor)
        if contract is not None:
            descriptor.contract_id = contract.dataset_id
            descriptor.contract_version = contract.version
        descriptor.converter = converter
        # An unchanged descriptor is not written again: the file already holds
        # these bytes, flushed by the write that put them there, so another
        # temporary file, flush and rename would only repeat it (it ran once per
        # group, as long as the flush of the Parquet itself).
        path = self.dataset_dir / DESCRIPTOR_FILENAME
        try:
            if path.read_text(encoding="utf-8") == descriptor.to_json():
                return
        except (OSError, ValueError):
            pass
        descriptor.save(self.dataset_dir)

    # -- DuckDB engine --

    def _duckdb_convert(
        self,
        src: Path,
        target: Path,
        key: str,
        digest: str,
        staging: Path,
        *,
        origin: Path | None = None,
        partitions: dict[str, Any],
        separator: str,
        encoding: str,
        header: bool,
        names: tuple[str, ...],
        rename: dict[str, str],
        required: tuple[str, ...],
        contract: DataContract | None,
        converter: str,
        quote: str | None = None,
        escape: str | None = None,
        parallel: bool = True,
        skip: int = 0,
        decimal_comma: bool = True,
        members: str | None = None,
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult:
        scratch = _scratch_dir(staging)
        try:
            if members:
                files = _materialize(src, scratch / "raw", members)
            else:
                files = _materialize(src, scratch / "raw")
            if encoding.lower() in _LATIN1 and any(map(_has_c1_bytes, files)):
                files = _latin1_to_utf8(files, scratch / "utf8")
                encoding = "utf-8"
            wide = self._try_wide_csv_polars(
                files,
                origin or src,
                target,
                key,
                digest,
                staging,
                partitions=partitions,
                separator=separator,
                encoding=encoding,
                header=header,
                rename=rename,
                required=required,
                contract=contract,
                converter=converter,
                quote=quote,
                escape=escape,
                parallel=parallel,
                skip=skip,
                origin_outputs=origin_outputs,
            )
            if wide is not None:
                return wide
            with self._duck(scratch) as conn:
                read = _read_csv_sql(
                    files,
                    separator=separator,
                    encoding=encoding,
                    header=header,
                    names=names,
                    quote=quote,
                    escape=escape,
                    parallel=parallel,
                    skip=skip,
                )
                partition_keys = set(self.descriptor.partition_keys) | set(
                    partitions.keys()
                )
                cast_nulls: dict[str, int] = {}
                cast_report: dict[str, Any] = {}
                missing: list[str] = []
                clashes: list[_PartitionClash] = []
                if contract is not None and contract.conformado:
                    (
                        select,
                        cast_nulls,
                        cast_report,
                        missing,
                        clashes,
                    ) = self._typed_select(
                        conn,
                        read,
                        header,
                        names,
                        contract,
                        partitions,
                        partition_keys,
                        key,
                    )
                    query = select
                else:
                    columns = self._columns(conn, read, header, names, rename, required)
                    if partition_keys:
                        columns, clashes = _duckdb_resolve_partitions(
                            conn,
                            read,
                            columns,
                            partitions,
                            self._partition_types(partitions),
                            label=key,
                        )
                    if not columns:
                        raise LakeError(
                            "No payload columns left to write after dropping "
                            f"partition keys {partition_keys}"
                        )
                    select = self._select_list(
                        columns,
                        contract,
                        partition_keys=partition_keys,
                        decimal_comma=decimal_comma,
                    )
                    if contract is not None:
                        cast_nulls = self._count_cast_nulls(
                            conn,
                            read,
                            columns,
                            contract,
                            partition_keys=partition_keys,
                            decimal_comma=decimal_comma,
                        )
                    query = f"SELECT {select} FROM {read}"
                meta = self._metadata(
                    key, origin or src, digest, contract, converter, origin_outputs
                )
                if cast_nulls:
                    meta[META_CAST_NULLS] = json.dumps(cast_nulls, sort_keys=True)
                if cast_report:
                    meta[META_CAST_REPORT] = json.dumps(cast_report, sort_keys=True)
                if missing:
                    meta[META_MISSING_COLUMNS] = json.dumps(missing)
                if renamed := _renamed_footer([_renamed_record(clashes)]):
                    meta[META_PARTITION_RENAMED] = renamed
                kv = ", ".join(f"{_lit(k)}: {_lit(v)}" for k, v in meta.items())
                options = f"{parquet_options().duckdb()}, KV_METADATA {{{kv}}}"
                target.mkdir(parents=True, exist_ok=True)
                if self.max_part_bytes is None:
                    tmp_out = staging / f"{key}.parquet{TMP_SUFFIX}"
                    try:
                        rows = _first_value(
                            conn.execute(
                                f"COPY ({query}) TO {_lit(str(tmp_out))} ({options})"
                            )
                        )
                        outputs = self._publish(target, key, [tmp_out])
                    except BaseException:
                        tmp_out.unlink(missing_ok=True)
                        raise
                else:
                    with tempfile.TemporaryDirectory() as duck_tmp:
                        out_dir = Path(duck_tmp) / "parts"
                        rows = _first_value(
                            conn.execute(
                                f"COPY ({query}) TO {_lit(str(out_dir))} "
                                f"({options}, FILE_SIZE_BYTES {self.max_part_bytes})"
                            )
                        )
                        raw_parts = sorted(
                            out_dir.glob("*.parquet"), key=_duckdb_part_number
                        )
                        staged = []
                        for idx, raw_part in enumerate(raw_parts, 1):
                            part_tmp = staging / f"{key}-{idx:03d}.parquet{TMP_SUFFIX}"
                            shutil.move(str(raw_part), str(part_tmp))
                            staged.append(part_tmp)
                        if not staged:  # empty input: still publish one (empty) file
                            tmp_out = staging / f"{key}.parquet{TMP_SUFFIX}"
                            conn.execute(
                                f"COPY ({query}) TO {_lit(str(tmp_out))} ({options})"
                            )
                            staged = [tmp_out]
                        outputs = self._publish(target, key, staged)
        finally:
            if scratch != staging:
                shutil.rmtree(scratch, ignore_errors=True)
        return LakeWriteResult(
            origin or src, outputs, "converted", int(rows or 0), cast_nulls
        )

    def _try_wide_csv_polars(
        self,
        files: list[Path],
        src: Path,
        target: Path,
        key: str,
        digest: str,
        staging: Path,
        *,
        partitions: dict[str, Any],
        separator: str,
        encoding: str,
        header: bool,
        rename: dict[str, str],
        required: tuple[str, ...],
        contract: DataContract | None,
        converter: str,
        quote: str | None,
        escape: str | None,
        parallel: bool,
        skip: int,
        origin_outputs: Collection[str] | None,
    ) -> LakeWriteResult | None:
        """Convert an ultra-wide single CSV by streaming ``pyarrow.csv`` batches.

        Avoids both the DuckDB 2.x wide-CSV stall and Polars' multi-GB ``Utf8View``
        buffer allocation on wide files. Supports untyped CSVs and typed TOML
        contracts; returns ``None`` when the input should stay on DuckDB.
        """
        typed = contract is not None and contract.conformado
        if (
            (contract is not None and not typed)
            or self.max_part_bytes is not None
            or not header
            or len(files) != 1
            or len(separator) != 1
            or not parallel
            or quote == ""
        ):
            return None
        quote_char = '"' if quote is None else quote
        if len(quote_char) != 1 or (escape is not None and escape != quote_char):
            return None
        polars_enc = _polars_csv_encoding(encoding)
        if polars_enc is None:
            return None
        path = files[0]
        raw_header = _read_csv_header(
            path,
            separator=separator,
            encoding=polars_enc,
            skip=skip,
            quote=quote_char,
        )
        if raw_header is None or len(raw_header) < _WIDE_CSV_COLUMNS:
            return None
        if typed:
            # Preserve exact header spelling (case, accents, punctuation) so
            # ``match_columns`` tie-breaking matches DuckDB; let DuckDB handle
            # literal duplicate header strings.
            if len(set(raw_header)) != len(raw_header):
                return None
            out_cols = raw_header
        else:
            out_cols = [rename.get(n, n) for n in _unique_names(raw_header)]
            missing_req = [c for c in required if c not in out_cols]
            if missing_req:
                raise LakeError(
                    f"Unexpected header in {self.descriptor.source_id}/"
                    f"{self.descriptor.dataset_id}: missing {missing_req} "
                    f"(columns: {out_cols[:6]}...)"
                )
        partition_keys = set(self.descriptor.partition_keys) | set(partitions.keys())
        if typed:
            assert contract is not None
            try:
                lake_tipos.match_columns(
                    contract, out_cols, partition_keys=partition_keys
                )
            except lake_tipos.TiposError as exc:
                raise LakeError(str(exc)) from exc
        logger.info(
            "lake: %s has %d columns (>= %d); streaming %s CSV via PyArrow",
            key,
            len(out_cols),
            _WIDE_CSV_COLUMNS,
            "typed" if typed else "untyped",
        )
        import pyarrow.csv as pa_csv

        tmp_utf8: Path | None = None
        tmp_out = staging / f"{key}.parquet{TMP_SUFFIX}"
        try:
            if polars_enc == "latin1":
                tmp_utf8 = staging / f"{key}.wide.utf8.csv"
                _transcode_skip_header_latin1(path, tmp_utf8, skip_lines=skip + 1)
                csv_in = tmp_utf8
                reader_skip = 0
            else:
                csv_in = path
                reader_skip = skip + 1

            part_types = self._partition_types(partitions)
            options = parquet_options()
            base_meta = self._metadata(
                key,
                src,
                digest,
                contract if typed else None,
                converter,
                origin_outputs,
            )
            force_keep: set[str] = set()
            for _attempt in range(2):
                retry = False
                writer: pq.ParquetWriter | None = None
                target_schema: pa.Schema | None = None
                pending: list[pa.Table] = []
                pending_rows = 0
                rg_target = min(options.row_group_size, _WIDE_ROW_GROUP_ROWS)
                rows = 0
                total_stats: dict[str, tuple[int, int]] = {}
                total_examples: dict[str, list[str]] = {}
                missing_cols: list[str] = []
                extra_fields: dict[str, Field] = {}
                clash_totals: dict[tuple[str, str, str | None], int] = {}
                try:
                    reader = pa_csv.open_csv(
                        csv_in,
                        read_options=pa_csv.ReadOptions(
                            column_names=out_cols,
                            skip_rows=reader_skip,
                            block_size=_WIDE_CSV_BLOCK_BYTES,
                            use_threads=True,
                        ),
                        parse_options=pa_csv.ParseOptions(
                            delimiter=separator, quote_char=quote_char
                        ),
                        convert_options=pa_csv.ConvertOptions(
                            column_types={c: pa.string() for c in out_cols},
                            null_values=[""],
                            strings_can_be_null=True,
                            quoted_strings_can_be_null=True,
                        ),
                    )
                    for batch in reader:
                        if typed:
                            assert contract is not None
                            df_batch = cast(pl.DataFrame, pl.from_arrow(batch))
                            (
                                df_typed,
                                b_stats,
                                b_examples,
                                missing_cols,
                                extra_fields,
                            ) = lake_tipos._conform_polars_eager_stats(
                                df_batch, contract, partition_keys=partition_keys
                            )
                            del df_batch
                            for col_name, (f_n, t_n) in b_stats.items():
                                pf, pt = total_stats.get(col_name, (0, 0))
                                total_stats[col_name] = (pf + f_n, pt + t_n)
                            for col_name, exs in b_examples.items():
                                cur = total_examples.setdefault(col_name, [])
                                for ex in exs:
                                    if ex not in cur and len(cur) < lake_tipos.EXAMPLES:
                                        cur.append(ex)
                            tbl = plain_table(df_typed.to_arrow())
                            del df_typed
                        else:
                            tbl = plain_table(pa.Table.from_batches([batch]))
                        if partition_keys:
                            tbl, b_clashes = _arrow_batch_resolve_partitions(
                                tbl,
                                partitions,
                                part_types,
                                force_keep=force_keep,
                                label=key,
                            )
                            new_keep = {
                                cl.column
                                for cl in b_clashes
                                if cl.column == cl.key and cl.rename is not None
                            }
                            if target_schema is None:
                                force_keep |= new_keep
                            elif new_keep - force_keep and any(
                                c not in target_schema.names
                                for c in (cl.rename for cl in b_clashes if cl.rename)
                            ):
                                force_keep |= new_keep
                                retry = True
                                break
                            for cl in b_clashes:
                                ck = (cl.column, cl.key, cl.rename)
                                clash_totals[ck] = (
                                    clash_totals.get(ck, 0) + cl.differing
                                )
                        if tbl.num_columns == 0:
                            raise LakeError(
                                "No payload columns left to write after dropping "
                                f"partition keys {partition_keys}"
                            )
                        if target_schema is None:
                            init_meta = dict(base_meta)
                            if missing_cols:
                                init_meta[META_MISSING_COLUMNS] = json.dumps(
                                    missing_cols
                                )
                            target_schema = tbl.schema.with_metadata(
                                {k.encode(): v.encode() for k, v in init_meta.items()}
                            )
                        pending.append(tbl.cast(target_schema))
                        pending_rows += tbl.num_rows
                        rows += tbl.num_rows
                        del tbl
                        if pending_rows >= rg_target:
                            if writer is None:
                                writer = pq.ParquetWriter(
                                    tmp_out, target_schema, **options.pyarrow()
                                )
                            writer.write_table(
                                pa.concat_tables(pending),
                                row_group_size=options.row_group_size,
                            )
                            pending.clear()
                            pending_rows = 0
                    if not retry and pending:
                        assert target_schema is not None
                        if writer is None:
                            writer = pq.ParquetWriter(
                                tmp_out, target_schema, **options.pyarrow()
                            )
                        writer.write_table(
                            pa.concat_tables(pending),
                            row_group_size=options.row_group_size,
                        )
                        pending.clear()
                        pending_rows = 0
                except pa.ArrowInvalid as exc:
                    if "Empty CSV file" in str(exc) and rows == 0:
                        if writer is not None:
                            writer.close()
                            writer = None
                        tmp_out.unlink(missing_ok=True)
                        empty = pl.DataFrame(schema={c: pl.String for c in out_cols})
                        return self._polars_convert(
                            empty,
                            src,
                            target,
                            key,
                            digest,
                            staging,
                            contract if typed else None,
                            converter,
                            partitions=partitions,
                            origin_outputs=origin_outputs,
                        )
                    raise
                finally:
                    pending.clear()
                    if writer is not None:
                        writer.close()
                        writer = None
                if retry:
                    tmp_out.unlink(missing_ok=True)
                    continue
                if rows == 0:
                    tmp_out.unlink(missing_ok=True)
                    empty = pl.DataFrame(schema={c: pl.String for c in out_cols})
                    return self._polars_convert(
                        empty,
                        src,
                        target,
                        key,
                        digest,
                        staging,
                        contract if typed else None,
                        converter,
                        partitions=partitions,
                        origin_outputs=origin_outputs,
                    )
                cast_nulls: dict[str, int] = {}
                final_meta = dict(base_meta)
                if missing_cols:
                    final_meta[META_MISSING_COLUMNS] = json.dumps(missing_cols)
                if typed and total_stats:
                    assert contract is not None
                    try:
                        cast_nulls = lake_tipos.check_failures(
                            contract,
                            total_stats,
                            lambda name, ex=total_examples: ex.get(name, []),
                            extra_fields,
                        )
                    except lake_tipos.TiposError as exc:
                        tmp_out.unlink(missing_ok=True)
                        raise LakeError(str(exc)) from exc
                    rep = {
                        k: v
                        for k, v in lake_tipos.cast_report(
                            contract, total_stats, extra_fields
                        ).items()
                        if k in cast_nulls
                    }
                    if cast_nulls:
                        final_meta[META_CAST_NULLS] = json.dumps(
                            cast_nulls, sort_keys=True
                        )
                    if rep:
                        final_meta[META_CAST_REPORT] = json.dumps(rep, sort_keys=True)
                all_clashes = [
                    _PartitionClash(col, k, ren, n)
                    for (col, k, ren), n in clash_totals.items()
                ]
                renamed = _renamed_footer([_renamed_record(all_clashes)])
                if renamed:
                    final_meta[META_PARTITION_RENAMED] = renamed
                if (
                    META_CAST_NULLS in final_meta
                    or META_CAST_REPORT in final_meta
                    or META_PARTITION_RENAMED in final_meta
                ):
                    _rewrite_parquet_metadata(tmp_out, final_meta)
                target.mkdir(parents=True, exist_ok=True)
                outputs = self._publish(target, key, [tmp_out])
                return LakeWriteResult(src, outputs, "converted", int(rows), cast_nulls)
            raise LakeError(f"{key}: repeated partition clash retry")
        except BaseException:
            tmp_out.unlink(missing_ok=True)
            raise
        finally:
            if tmp_utf8 is not None:
                tmp_utf8.unlink(missing_ok=True)

    def _typed_select(
        self,
        conn,
        read: str,
        header: bool,
        names: tuple[str, ...],
        contract: DataContract,
        partitions: dict[str, Any],
        partition_keys: set[str],
        key: str,
    ) -> tuple[str, dict[str, int], dict[str, Any], list[str], list[_PartitionClash]]:
        """Query that conforms the CSV to a typed contract, and what it found.

        Returns ``(query, cast_nulls, cast_report, missing, partition clashes)``.
        The columns are matched to the contract by ``nome_na_fonte``; each is cleaned
        (sentinels), parsed and counted for failures (one extra pass over the
        input) before anything is written, and a column over its
        ``max_invalid_frac`` raises :class:`LakeError`.
        """
        raw = (
            list(names)
            if not header
            else [
                r[0] for r in conn.execute(f"DESCRIBE SELECT * FROM {read}").fetchall()
            ]
        )
        try:
            match = lake_tipos.match_columns(
                contract, raw, partition_keys=partition_keys
            )
        except lake_tipos.TiposError as exc:
            raise LakeError(str(exc)) from exc
        fields = {src: f for src, f in match.pairs if src is not None}
        pairs = [(src, f.name) for src, f in match.pairs if src is not None]
        pairs += match.extras
        clashes: list[_PartitionClash] = []
        if partition_keys:
            pairs, clashes = _duckdb_resolve_partitions(
                conn,
                read,
                pairs,
                partitions,
                self._partition_types(partitions),
                label=key,
            )
        out_of = dict(pairs)
        inner: list[str] = []
        outer: list[str] = []
        tried: list[tuple[str, Any, str]] = []  # (output name, field, inner alias)
        alias_of: dict[str, str] = {}
        for i, (src, _) in enumerate(pairs):
            alias = f"c{i}"
            alias_of[src] = alias
            f = fields.get(src)
            if f is None:  # an extra column kept as text
                inner.append(f"{_ident(src)} AS {_ident(alias)}")
            else:
                inner.append(
                    f"{lake_tipos.sql_clean(f, _ident(src))} AS {_ident(alias)}"
                )
        for src, f in match.pairs:
            if src is None:
                continue
            if src not in out_of:  # dropped: it repeats the partition value
                continue
            alias = alias_of[src]
            value = lake_tipos.sql_parse(f, _ident(alias))
            outer.append(f"{value} AS {_ident(out_of[src])}")
            if f.tipo != "string" or f.limpeza in CODE_CLEANINGS:
                tried.append((f.name, f, alias))
        for src, _ in match.extras:
            if src in out_of:
                outer.append(f"{_ident(alias_of[src])} AS {_ident(out_of[src])}")
        # Reserved columns (geometry, bbox, origin) go through under their reserved
        # name, last: ``bbox_*`` is read as float64 (failures counted like any
        # column), text stays text, and a WKB cannot come out of a CSV.
        extra_fields: dict[str, Field] = {}
        for i, (src, name) in enumerate(match.reserved):
            kind = RESERVADOS[name]
            if kind == "binary":
                raise LakeError(
                    f"{name} precisa ser binário; o conversor deve decodificar o "
                    f"WKB antes (a coluna {src!r} do arquivo é texto)"
                )
            alias = f"r{i}"
            if kind == "float64":
                rf = lake_tipos.reserved_field(name)
                assert rf is not None
                extra_fields[name] = rf
                inner.append(
                    f"{lake_tipos.sql_clean(rf, _ident(src))} AS {_ident(alias)}"
                )
                outer.append(
                    f"{lake_tipos.sql_parse(rf, _ident(alias))} AS {_ident(name)}"
                )
                tried.append((name, rf, alias))
            else:
                inner.append(f"{_ident(src)} AS {_ident(alias)}")
                outer.append(f"{_ident(alias)} AS {_ident(name)}")
        if not outer:
            raise LakeError(
                "No payload columns left to write after dropping partition "
                f"keys {partition_keys}"
            )
        base = f"(SELECT {', '.join(inner)} FROM {read})"
        cast_nulls: dict[str, int] = {}
        report: dict[str, Any] = {}
        if tried:
            counts = ", ".join(
                f"count(*) FILTER (WHERE {_ident(a)} IS NOT NULL AND "
                f"{lake_tipos.sql_parse(f, _ident(a))} IS NULL), count({_ident(a)})"
                for _, f, a in tried
            )
            row = conn.execute(f"SELECT {counts} FROM {base}").fetchone()
            stats = {
                name: (int(row[2 * j]), int(row[2 * j + 1]))
                for j, (name, _, _) in enumerate(tried)
            }
            by_name = {name: (f, a) for name, f, a in tried}

            src_of = {a: s for s, a in alias_of.items()}

            def examples(name: str) -> list[str]:
                f, a = by_name[name]
                if f.remover_prefixo or f.remover_sufixo:
                    # the value as the source wrote it, not without its literals
                    s = _ident(src_of[a])
                    clean = lake_tipos.sql_clean(f, s)
                    rows = conn.execute(
                        f"SELECT DISTINCT {s} FROM {read} WHERE {clean} IS NOT NULL "
                        f"AND {lake_tipos.sql_parse(f, clean)} IS NULL "
                        f"LIMIT {lake_tipos.EXAMPLES}"
                    ).fetchall()
                    return [r[0] for r in rows]
                rows = conn.execute(
                    f"SELECT DISTINCT {_ident(a)} FROM {base} "
                    f"WHERE {_ident(a)} IS NOT NULL AND "
                    f"{lake_tipos.sql_parse(f, _ident(a))} IS NULL "
                    f"LIMIT {lake_tipos.EXAMPLES}"
                ).fetchall()
                return [r[0] for r in rows]

            try:
                cast_nulls = lake_tipos.check_failures(
                    contract, stats, examples, extra_fields
                )
            except lake_tipos.TiposError as exc:
                raise LakeError(str(exc)) from exc
            report = {
                k: v
                for k, v in lake_tipos.cast_report(
                    contract, stats, extra_fields
                ).items()
                if k in cast_nulls
            }
        query = f"SELECT {', '.join(outer)} FROM {base}"
        return query, cast_nulls, report, list(match.missing), clashes

    def _columns(
        self,
        conn,
        read: str,
        header: bool,
        names: tuple[str, ...],
        rename: dict[str, str],
        required: tuple[str, ...],
    ) -> list[tuple[str, str]]:
        """``(source column, output column)`` pairs, validating ``required``."""
        if not header:
            return [(n, n) for n in names]
        raw = [r[0] for r in conn.execute(f"DESCRIBE SELECT * FROM {read}").fetchall()]
        out = [rename.get(n, n) for n in _unique_names(raw)]
        missing = [c for c in required if c not in out]
        if missing:
            raise LakeError(
                f"Unexpected header in {self.descriptor.source_id}/"
                f"{self.descriptor.dataset_id}: missing {missing} "
                f"(columns: {out[:6]}...)"
            )
        return list(zip(raw, out, strict=True))

    @staticmethod
    def _typed(
        columns: list[tuple[str, str]],
        contract: DataContract | None,
        partition_keys: set[str] | None = None,
    ) -> list[tuple[str, str, str | None]]:
        """``(source, output, duckdb type or None)`` for each column."""
        types: dict[str, str] = {}
        if contract is not None:
            present = {out for _, out in columns}
            ignored = {_fold(k) for k in partition_keys or ()}
            absent = [
                f.name
                for f in contract.fields
                if f.required and f.name not in present and _fold(f.name) not in ignored
            ]
            if absent:
                raise LakeError(f"Contract {contract.dataset_id}: missing {absent}")
            types = {
                f.name: _duckdb_type(f.dtype)
                for f in contract.fields
                if f.name in present
            }
        return [(src, out, types.get(out)) for src, out in columns]

    def _select_list(
        self,
        columns: list[tuple[str, str]],
        contract: DataContract | None,
        partition_keys: set[str] | None = None,
        decimal_comma: bool = True,
    ) -> str:
        parts = []
        for src, out, duck in self._typed(
            columns, contract, partition_keys=partition_keys
        ):
            expr = (
                _ident(src)
                if duck in (None, "VARCHAR")
                else _try_cast(src, duck, decimal_comma=decimal_comma)
            )
            parts.append(f"{expr} AS {_ident(out)}")
        return ", ".join(parts)

    def _count_cast_nulls(
        self,
        conn,
        read: str,
        columns: list[tuple[str, str]],
        contract: DataContract,
        partition_keys: set[str] | None = None,
        decimal_comma: bool = True,
    ) -> dict[str, int]:
        typed = [
            (src, out, duck)
            for src, out, duck in self._typed(
                columns, contract, partition_keys=partition_keys
            )
            if duck not in (None, "VARCHAR")
        ]
        if not typed:
            return {}
        counts = ", ".join(
            f"count(*) FILTER (WHERE {_ident(src)} IS NOT NULL "
            f"AND {_try_cast(src, duck, decimal_comma=decimal_comma)} IS NULL)"
            for src, _, duck in typed
        )
        row = conn.execute(f"SELECT {counts} FROM {read}").fetchone()
        return {out: int(n) for (_, out, _), n in zip(typed, row, strict=True)}

    # -- Polars engine --

    def _polars_convert(
        self,
        data: pl.DataFrame | pl.LazyFrame,
        src: Path | None,
        target: Path,
        key: str,
        digest: str | None,
        staging: Path,
        contract: DataContract | None,
        converter: str,
        partitions: dict[str, Any] | None = None,
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult:
        partition_keys = set(self.descriptor.partition_keys)
        if partitions:
            partition_keys.update(partitions.keys())
        cast_nulls: dict[str, int] = {}
        cast_report: dict[str, Any] = {}
        missing: list[str] = []
        if contract is not None and contract.conformado:
            try:
                conformed = lake_tipos.conform_polars(
                    data, contract, partition_keys=partition_keys
                )
            except lake_tipos.TiposError as exc:
                raise LakeError(str(exc)) from exc
            data, cast_nulls, cast_report, missing = (
                conformed.data,
                conformed.cast_nulls,
                conformed.cast_report,
                conformed.missing,
            )
        clashes: list[_PartitionClash] = []
        if partition_keys:
            data, clashes = _polars_resolve_partitions(
                data, partitions or {}, self._partition_types(partitions), label=key
            )
        remaining_cols = (
            data.collect_schema().names()
            if isinstance(data, pl.LazyFrame)
            else data.columns
        )
        if not remaining_cols:
            raise LakeError(
                "No payload columns left to write after dropping partition "
                f"keys {partition_keys}"
            )
        meta = self._metadata(key, src, digest, contract, converter, origin_outputs)
        if cast_nulls:
            meta[META_CAST_NULLS] = json.dumps(cast_nulls, sort_keys=True)
        if cast_report:
            meta[META_CAST_REPORT] = json.dumps(cast_report, sort_keys=True)
        if missing:
            meta[META_MISSING_COLUMNS] = json.dumps(missing)
        if renamed := _renamed_footer([_renamed_record(clashes)]):
            meta[META_PARTITION_RENAMED] = renamed
        target.mkdir(parents=True, exist_ok=True)
        if self.max_part_bytes is None:
            tmp_out = staging / f"{key}.parquet{TMP_SUFFIX}"
            try:
                rows = write_polars_parquet(data, tmp_out, meta)
                outputs = self._publish(target, key, [tmp_out])
            except BaseException:
                tmp_out.unlink(missing_ok=True)
                raise
        else:
            frame = data.collect() if isinstance(data, pl.LazyFrame) else data
            rows = frame.height
            chunks = max(1, math.ceil(frame.estimated_size() / self.max_part_bytes))
            size = max(1, math.ceil(rows / chunks))
            staged = []
            for i, offset in enumerate(range(0, max(rows, 1), size), 1):
                path = staging / f"{key}-{i:03d}.parquet{TMP_SUFFIX}"
                write_polars_parquet(frame.slice(offset, size), path, meta)
                staged.append(path)
            outputs = self._publish(target, key, staged)
        return LakeWriteResult(src, outputs, "converted", int(rows), cast_nulls)


# --- compaction --------------------------------------------------------------------


def compact_members(
    dataset_dir: Path,
    member_keys: tuple[str, ...] = ("uf",),
    *,
    group_key: Any = None,
    converter: str = "quantilica-analytics",
    workers: int = 1,
) -> dict[str, int]:
    """Rewrite a dataset partitioned by ``member_keys`` into grouped files.

    The migration path to :meth:`LakeWriter.write_member`: the member keys stop
    being partitions (``uf=sp/ano=2020/mes=01`` becomes ``ano=2020/mes=01``),
    each remaining partition gets one Parquet with the rows of all its files,
    sorted by the member keys and ``_origem``, and ``quantilica.members`` is
    built from the old footers, so nothing is converted again. Each group is
    written before its old files are deleted; a rerun after a crash rebuilds
    the groups that still have old files.

    Args:
        dataset_dir: ``<lake>/<source_id>/<dataset_id>``.
        member_keys: Partition keys that become columns.
        group_key: ``f(dataset_id, values) -> str`` naming each grouped file;
            defaults to ``<dataset_id>_<value1><value2>...``.
        converter: Recorded in the footer and the descriptor.
        workers: Groups written at the same time, each with its own DuckDB
            connection (writing one Parquet is single-threaded).

    Returns:
        Counts of ``groups`` written and old ``files`` removed.
    """
    dataset_dir = Path(dataset_dir)
    descriptor = DatasetDescriptor.load(dataset_dir)
    old_keys = list(descriptor.partition_keys)
    members_in = [k for k in member_keys if k in old_keys]
    if not members_in:
        return {"groups": 0, "files": 0}
    new_keys = [k for k in old_keys if k not in members_in]
    name_for = group_key or (
        lambda ds, values: "_".join([ds, "".join(values)]) if values else ds
    )
    groups: dict[tuple[str, ...], list[tuple[Path, dict[str, str]]]] = {}
    for path in sorted(dataset_dir.rglob("*.parquet")):
        rel = path.relative_to(dataset_dir)
        if TMP_DIRNAME in rel.parts:
            continue
        values = dict(part.split("=", 1) for part in rel.parts[:-1] if "=" in part)
        if not all(k in values for k in old_keys):
            continue  # already grouped
        groups.setdefault(tuple(values[k] for k in new_keys), []).append((path, values))

    def compact_group(group_values: tuple[str, ...], files: list) -> int:
        partitions = dict(zip(new_keys, group_values, strict=True))
        gkey = name_for(descriptor.dataset_id, list(group_values))
        target = partition_dir(dataset_dir, partitions)
        # Por chave do bruto, só a versão mais nova: antes de o file_key tirar
        # a data dos DBCs, cada republicação ficava ao lado da anterior.
        newest: dict[str, tuple[str, str]] = {}
        footers = {}
        for path, _values in files:
            meta = footers[path] = _footer(path)
            origin = meta.get("quantilica.origin_file") or path.stem
            key = file_key(origin)
            version = (_DATE_IN_NAME.search(origin) or [""])[0]
            rank = (version, meta.get(META_CONVERTED_AT) or "")
            if key not in newest or rank > newest[key]:
                newest[key] = rank
        members: dict[str, dict[str, Any]] = {}
        revisions: dict[str, list[int]] = {}
        origin_of: list[tuple[str, str]] = []
        for path, values in files:
            meta = footers[path]
            origin = meta.get("quantilica.origin_file") or path.stem
            key = file_key(origin)
            version = (_DATE_IN_NAME.search(origin) or [""])[0]
            if (version, meta.get(META_CONVERTED_AT) or "") != newest[key]:
                continue  # versão superada: só é apagada
            entry = members.setdefault(
                key,
                {
                    "origin_file": meta.get("quantilica.origin_file"),
                    "origin_sha256": meta.get(META_ORIGIN_SHA),
                    "rows": 0,
                    "converted_at": meta.get(META_CONVERTED_AT),
                    **{k: values[k] for k in members_in},
                },
            )
            entry["rows"] += pq.ParquetFile(path).metadata.num_rows
            revisions.setdefault(key, []).append(
                _revision_of(meta.get(META_CONVERTER_REVISION))
            )
            origin_of.append((path.as_posix(), key, *(values[k] for k in members_in)))
        # A revisão do conversor passa do rodapé de cada arquivo para a entrada do
        # membro (a menor entre os arquivos da chave; 0 é a ausência do campo).
        for key, found in revisions.items():
            if min(found) > 0:
                members[key]["converter_revision"] = min(found)
        # Os brutos já vêm separados por membro: lidos nessa ordem, com a ordem de
        # inserção preservada, o arquivo sai ordenado sem ORDER BY (que, num mês do
        # SIA-PA, despeja gigabytes em disco).
        origin_of.sort(key=lambda item: (*item[2:], item[1], item[0]))
        meta = {
            "quantilica.source_id": descriptor.source_id,
            "quantilica.dataset_id": descriptor.dataset_id,
            META_LAYOUT: str(descriptor.layout_version),
            META_FILE_KEY: gkey,
            "quantilica.converter": converter,
            "quantilica.writer": f"quantilica-analytics/{__version__}",
            META_CONVERTED_AT: datetime.now(UTC).isoformat(timespec="seconds"),
            META_MEMBERS: json.dumps(members, sort_keys=True, ensure_ascii=False),
            META_MEMBER_COLUMNS: json.dumps(members_in),
        }
        staging = dataset_dir / TMP_DIRNAME
        staging.mkdir(parents=True, exist_ok=True)
        tmp_out = staging / f"{gkey}.parquet{TMP_SUFFIX}"
        sources = "[" + ", ".join(_lit(item[0]) for item in origin_of) + "]"
        cases = " ".join(
            f"WHEN {_lit(item[0])} THEN {_lit(item[1])}" for item in origin_of
        )
        hive_types = ", ".join(f"{_lit(k)}: 'VARCHAR'" for k in old_keys)
        drop = ", ".join(_ident(k) for k in ["filename", *new_keys])
        query = (
            f"SELECT t.* EXCLUDE ({drop}), "
            f"CASE replace(t.filename, '\\', '/') {cases} END "
            f"AS {_ident(ORIGIN_COLUMN)} "
            f"FROM read_parquet({sources}, hive_partitioning=true, "
            f"hive_types={{{hive_types}}}, union_by_name=true, filename=true) t"
        )
        scratch = _scratch_dir(staging)
        if scratch == staging:  # um temporário por grupo: os grupos rodam juntos
            scratch = Path(tempfile.mkdtemp(dir=staging))
        conn = _connect(scratch)
        try:
            conn.execute("SET preserve_insertion_order = true")
            conn.execute(
                f"COPY ({query}) TO {_lit(str(tmp_out))} ({_kv_options(meta)})"
            )
            target.mkdir(parents=True, exist_ok=True)
            _durable_replace(tmp_out, target / f"{gkey}.parquet")
        except BaseException:
            tmp_out.unlink(missing_ok=True)
            raise
        finally:
            conn.close()
            shutil.rmtree(scratch, ignore_errors=True)
        for path, _ in files:
            path.unlink()
            parent = path.parent
            while parent != dataset_dir:
                try:
                    parent.rmdir()  # só vazio; outro mês pode ter acabado de apagar
                except OSError:
                    break
                parent = parent.parent
        return len(files)

    written = removed = 0
    with dataset_lock(dataset_dir):
        items = sorted(groups.items())
        if workers <= 1:
            for group_values, files in items:
                removed += compact_group(group_values, files)
                written += 1
        else:
            from concurrent.futures import ThreadPoolExecutor

            with ThreadPoolExecutor(workers) as pool:
                for count in pool.map(lambda item: compact_group(*item), items):
                    removed += count
                    written += 1
        shutil.rmtree(dataset_dir / TMP_DIRNAME, ignore_errors=True)
        descriptor.partition_keys = new_keys
        descriptor.partition_types = {
            k: v for k, v in descriptor.partition_types.items() if k in new_keys
        }
        descriptor.converter = converter
        descriptor.save(dataset_dir)
    return {"groups": written, "files": removed}


# --- readers ---------------------------------------------------------------------


def _dataset_files(dataset_dir: Path) -> list[Path]:
    return sorted(
        p
        for p in dataset_dir.rglob("*.parquet")
        if TMP_DIRNAME not in p.relative_to(dataset_dir).parts
    )


def _list_origin_dir(
    directory: str,
) -> tuple[tuple[str, ...], dict[str, tuple[int, int]]] | None:
    """One directory of a dataset: ``(subdirectories, {Parquet: (size, mtime_ns)})``.

    The same files as :func:`_dataset_files` (nothing under ``.tmp``), listed
    with ``scandir`` and keyed by plain strings; no footer is opened. ``None``
    when the directory (or an entry of it) vanished meanwhile; any other
    ``OSError`` (``EIO``, permission) propagates, so that the caller does not
    take a listing it could not complete for the whole truth.
    """
    subdirs: list[str] = []
    files: dict[str, tuple[int, int]] = {}
    try:
        with os.scandir(directory) as entries:
            for entry in entries:
                try:
                    name = entry.name
                    if name.endswith(".parquet"):
                        if entry.is_file():
                            info = entry.stat()
                            files[entry.path] = (info.st_size, info.st_mtime_ns)
                    elif name != TMP_DIRNAME and entry.is_dir(follow_symlinks=False):
                        subdirs.append(entry.path)
                except (FileNotFoundError, NotADirectoryError):
                    continue
    except (FileNotFoundError, NotADirectoryError):
        return None
    return tuple(subdirs), files


def scan_dataset(dataset_dir: Path) -> pl.LazyFrame:
    """Lazily read a dataset with Hive partitions as columns.

    Partition columns take the types declared in ``_dataset.json`` (so
    ``mes=09`` stays ``"09"`` when declared ``varchar``); without a readable
    descriptor Polars infers them.

    When the files do not share one schema (a column the source added in later
    years, a type that changed), the files are read one by one and combined by
    column name, with supertypes and nulls for the missing columns, as DuckDB's
    ``union_by_name`` does. ``pl.scan_parquet`` alone takes the first file's
    schema and rejects the others.
    """
    dataset_dir = Path(dataset_dir)
    try:
        descriptor = DatasetDescriptor.load(dataset_dir)
    except (OSError, ValueError):
        descriptor = None
    hive_schema: dict[str, Any] = {}
    if descriptor is not None and descriptor.partition_keys:
        hive_schema = {
            key: _partition_type(key, declared)[1]
            for key, declared in _declared_types(descriptor).items()
        }
    files = _dataset_files(dataset_dir)
    schemas = {
        pq.read_schema(p).remove_metadata() for p in files
    }  # set: pyarrow schemas hash by fields
    if len(schemas) <= 1:
        kwargs: dict[str, Any] = {"hive_schema": hive_schema} if hive_schema else {}
        return pl.scan_parquet(
            dataset_dir / "**/*.parquet", hive_partitioning=True, **kwargs
        )
    frames = []
    for path in files:
        values = dict(
            part.split("=", 1)
            for part in path.relative_to(dataset_dir).parts[:-1]
            if "=" in part
        )
        frame = pl.scan_parquet(path, hive_partitioning=False)
        frames.append(
            frame.with_columns(
                pl.lit(None if value == HIVE_DEFAULT_PARTITION else value)
                .cast(hive_schema.get(key, pl.String))
                .alias(key)
                for key, value in values.items()
            )
        )
    return pl.concat(frames, how="diagonal_relaxed")


def duckdb_view_sql(dataset_dir: Path, view_name: str | None = None) -> str:
    """``CREATE OR REPLACE VIEW`` over a dataset, typed by its descriptor.

    The view is named ``view_name`` or the descriptor's ``alias``, and reads
    ``read_parquet('<dataset>/**/*.parquet', hive_partitioning = true,
    union_by_name = true, hive_types = {...})`` with the declared partition types.

    ``union_by_name`` makes the view the union of the columns of every file: without
    it DuckDB takes the schema of the first file and hides the columns that only
    other files have (a column a source added in later years, one the writer
    renamed). It costs one read of each footer when the view is queried.
    """
    dataset_dir = Path(dataset_dir)
    descriptor = DatasetDescriptor.load(dataset_dir)
    name = view_name or descriptor.alias
    options = ["hive_partitioning = true", "union_by_name = true"]
    if descriptor.partition_keys:
        types = ", ".join(
            f"{_lit(key)}: {_lit(_partition_type(key, declared)[0])}"
            for key, declared in _declared_types(descriptor).items()
        )
        options.append(f"hive_types = {{{types}}}")
    glob = _lit(str(dataset_dir / "**/*.parquet"))
    return (
        f"CREATE OR REPLACE VIEW {_ident(name)} AS\n"
        f"SELECT * FROM read_parquet({glob}, {', '.join(options)});"
    )


# --- conformance checker ------------------------------------------------------------


def check_dataset(dataset_dir: Path) -> list[str]:
    """Verify a dataset against the lake contract; ``[]`` means conforming.

    Checks, in order: ``_dataset.json`` loads; directory names are Hive
    ``k=v`` following the descriptor's keys; Parquet names are
    ``<file_key>[-NNN].parquet`` with contiguous parts; required ``quantilica.*``
    footer metadata is present and consistent with the descriptor; partition
    columns are not stored inside the files; and DuckDB, Polars and PyArrow
    read the same number of rows with the declared partition types.
    """
    dataset_dir = Path(dataset_dir)
    try:
        descriptor = DatasetDescriptor.load(dataset_dir)
    except FileNotFoundError:
        return [f"{DESCRIPTOR_FILENAME} not found in {dataset_dir}"]
    except (OSError, ValueError, TypeError) as exc:
        return [f"{DESCRIPTOR_FILENAME} is invalid: {exc}"]

    errors = _check_descriptor(descriptor)
    files, layout_errors = _check_layout(dataset_dir, descriptor)
    errors += layout_errors
    errors += _check_footers(dataset_dir, descriptor, files)
    if errors or not files:
        return errors
    return _check_readers(dataset_dir, descriptor, files)


def _check_descriptor(descriptor: DatasetDescriptor) -> list[str]:
    errors = []
    if descriptor.layout_version != LAYOUT_VERSION:
        errors.append(
            f"layout_version {descriptor.layout_version} is not supported "
            f"(expected {LAYOUT_VERSION})"
        )
    stray = sorted(set(descriptor.partition_types) - set(descriptor.partition_keys))
    if stray:
        errors.append(f"partition_types declares keys that are not partitions: {stray}")
    for key, declared in _declared_types(descriptor).items():
        try:
            _partition_type(key, declared)
        except LakeError as exc:
            errors.append(str(exc))
    return errors


def _check_layout(
    dataset_dir: Path, descriptor: DatasetDescriptor
) -> tuple[list[Path], list[str]]:
    errors: list[str] = []
    files: list[Path] = []
    expected = descriptor.partition_keys

    def walk(directory: Path, depth: int) -> None:
        for entry in sorted(directory.iterdir()):
            rel = entry.relative_to(dataset_dir)
            if entry.name.startswith("."):  # .lock, .tmp
                continue
            if entry.is_dir():
                match = _PARTITION_DIR.match(entry.name)
                if match is None:
                    errors.append(f"{rel}: not a valid Hive 'key=value' directory")
                    continue
                if depth >= len(expected) or match["key"] != expected[depth]:
                    want = expected[depth] if depth < len(expected) else "a file"
                    errors.append(f"{rel}: expected {want} at level {depth + 1}")
                    continue
                walk(entry, depth + 1)
            elif directory == dataset_dir and entry.name == DESCRIPTOR_FILENAME:
                continue
            elif entry.suffix == ".parquet" and _PART_NAME.match(entry.name):
                if depth != len(expected):
                    errors.append(f"{rel}: expected {len(expected)} partition levels")
                else:
                    files.append(entry)
            else:
                errors.append(f"{rel}: unexpected file (want <file_key>[-NNN].parquet)")

    walk(dataset_dir, 0)

    by_key: dict[tuple[Path, str], list[str | None]] = {}
    for path in files:
        key = _footer(path).get(META_FILE_KEY)
        part = None
        if key:
            key_pattern = re.compile(rf"^{re.escape(key)}(?:-(\d{{3}}))?\.parquet$")
            m = key_pattern.match(path.name)
            if m:
                part = m.group(1)
            else:
                match = _PART_NAME.match(path.name)
                key = match["key"] if match else path.stem
                part = match["part"] if match else None
        else:
            match = _PART_NAME.match(path.name)
            key = match["key"] if match else path.stem
            part = match["part"] if match else None

        if file_key(key) != key:
            errors.append(
                f"{path.relative_to(dataset_dir)}: file key {key!r} keeps a raw "
                "extension or @date suffix"
            )
        by_key.setdefault((path.parent, key), []).append(part)
    for (directory, key), parts in by_key.items():
        where = directory.relative_to(dataset_dir) / key
        if None in parts and len(parts) > 1:
            errors.append(f"{where}: mixes an unsplit file with numbered parts")
        elif None not in parts and sorted(
            int(p) for p in parts if p is not None
        ) != list(range(1, len(parts) + 1)):
            errors.append(f"{where}: part numbers are not contiguous from 001")
    return files, errors


def _colliding_files(
    files: Sequence[Path], keys: Sequence[str]
) -> tuple[str, str, int] | None:
    """The first column that collides with a key, its file and how many others do.

    Reads only the schemas, and only on the error path of the readers' check.
    """
    first: tuple[str, str] | None = None
    more = 0
    for path in files:
        try:
            names = pq.read_schema(path).names
        except (OSError, pa.ArrowException):
            continue
        hits = _partition_clashes(names, keys)
        if not hits:
            continue
        if first is None:
            first = (hits[0][0], path.name)
        else:
            more += 1
    return (*first, more) if first else None


def _hidden_columns(
    files: Sequence[Path], described: Mapping[str, str], partition_keys: Iterable[str]
) -> list[str]:
    """Columns of the files that the DuckDB view does not show (first seen order).

    Compared ignoring case, as DuckDB does; the partition keys are not hidden
    columns (their collisions have their own message).
    """
    shown = {_fold(c) for c in described} | {_fold(k) for k in partition_keys}
    seen: dict[str, str] = {}
    for path in files:
        try:
            names = pq.read_schema(path).names
        except (OSError, pa.ArrowException):
            continue
        for name in names:
            if _fold(name) not in shown:
                seen.setdefault(_fold(name), name)
    return list(seen.values())


def _check_footers(
    dataset_dir: Path, descriptor: DatasetDescriptor, files: list[Path]
) -> list[str]:
    errors = []
    for path in files:
        rel = path.relative_to(dataset_dir)
        try:
            columns = pq.ParquetFile(path).schema_arrow.names
        except (OSError, pa.ArrowException) as exc:
            errors.append(f"{rel}: unreadable Parquet ({exc})")
            continue
        meta = _footer(path)
        missing = [k for k in REQUIRED_METADATA if k not in meta]
        if missing:
            errors.append(f"{rel}: missing metadata {missing}")
        file_key_val = meta.get(META_FILE_KEY)
        expectations = {
            META_LAYOUT: str(descriptor.layout_version),
            "quantilica.source_id": descriptor.source_id,
            "quantilica.dataset_id": descriptor.dataset_id,
        }
        if descriptor.contract_id is not None:
            expectations[META_CONTRACT_ID] = descriptor.contract_id
        for name, want in expectations.items():
            if name in meta and meta[name] != want:
                errors.append(f"{rel}: {name} is {meta[name]!r}, expected {want!r}")
        if file_key_val is not None:
            key_pattern = re.compile(
                rf"^{re.escape(file_key_val)}(?:-(\d{{3}}))?\.parquet$"
            )
            if not key_pattern.match(path.name):
                errors.append(
                    f"{rel}: {META_FILE_KEY} is {file_key_val!r}, "
                    "which does not match filename"
                )
        inside = sorted(set(descriptor.partition_keys) & set(columns))
        if inside:
            errors.append(f"{rel}: partition columns stored inside the file: {inside}")
        colliding = [
            f"{column!r} (partition {key!r})"
            for column, key in _partition_clashes(columns, descriptor.partition_keys)
            if column != key
        ]
        if colliding:
            errors.append(
                f"{rel}: data columns that collide with a partition key, ignoring "
                f"case: {', '.join(colliding)}; DuckDB reads the partition value "
                "in their place. Rewrite the file with the current writer, which "
                "renames them (<name>_dado)"
            )
    return errors


# Linhas acima das quais o Polars (índice u32) não conta o dataset de uma vez.
_POLARS_MAX_COUNT = 2**32


def _check_readers(
    dataset_dir: Path, descriptor: DatasetDescriptor, files: list[Path]
) -> list[str]:
    # DuckDB spills to ".tmp" in the working directory by default: with the
    # process inside a (read-only) lake that would write there. Each call gets
    # its own spill folder, outside the lake, removed at the end.
    base = Path(os.environ.get(LAKE_SCRATCH_ENV) or tempfile.gettempdir())
    base.mkdir(parents=True, exist_ok=True)
    spill = Path(tempfile.mkdtemp(prefix="duckdb-check-", dir=base))
    try:
        return _check_readers_in(dataset_dir, descriptor, files, spill)
    finally:
        shutil.rmtree(spill, ignore_errors=True)


def _check_readers_in(
    dataset_dir: Path,
    descriptor: DatasetDescriptor,
    files: list[Path],
    spill: Path,
) -> list[str]:
    import duckdb

    errors: list[str] = []
    expected_rows = sum(pq.ParquetFile(p).metadata.num_rows for p in files)
    declared = _declared_types(descriptor)
    counts: dict[str, int] = {}

    # DuckDB, through the same view the consumers create.
    try:
        conn = duckdb.connect()
        conn.execute(f"SET temp_directory = {_lit(str(spill))}")
        conn.execute(duckdb_view_sql(dataset_dir, "_lake_check"))
        counts["duckdb"] = _first_value(
            conn.execute("SELECT count(*) FROM _lake_check")
        )
        described = {
            r[0]: r[1].upper()
            for r in conn.execute("DESCRIBE SELECT * FROM _lake_check").fetchall()
        }
        hidden = _hidden_columns(files, described, declared)
        if hidden:
            shown = ", ".join(repr(c) for c in hidden[:10])
            more = f" and {len(hidden) - 10} more" if len(hidden) > 10 else ""
            errors.append(
                f"duckdb: the view hides {len(hidden)} column(s) that the files "
                f"have: {shown}{more}"
            )
        for key, declared_type in declared.items():
            want = _partition_type(key, declared_type)[0]
            if described.get(key) != want:
                got = described.get(key)
                cause = ""
                if got is None and (found := _colliding_files(files, [key])):
                    column, name, more = found
                    cause = (
                        f" (the data column {column!r} of {name}"
                        f"{f' and {more} more file(s)' if more else ''} collides with "
                        "it ignoring case, and DuckDB matches columns that way)"
                    )
                errors.append(
                    f"duckdb: partition {key!r} is {got}, expected {want}{cause}"
                )
    except Exception as exc:
        errors.append(f"duckdb cannot read the dataset: {exc}")

    # Polars, through scan_dataset.
    try:
        lazy = scan_dataset(dataset_dir)
        if declared and expected_rows >= _POLARS_MAX_COUNT:
            # Sem o build de 64 bits, o Polars conta em u32 e estoura acima de
            # 4,29 bilhões de linhas (o SIA-PA tem 7,6 bilhões): conta uma partição
            # por vez. Um group_by sobre o dataset inteiro materializa tudo.
            first = next(iter(declared))
            values = sorted(
                {
                    part.split("=", 1)[1]
                    for p in files
                    for part in p.relative_to(dataset_dir).parts[:-1]
                    if part.startswith(f"{first}=")
                }
            )
            want = _partition_type(first, declared[first])[1]
            counts["polars"] = sum(
                lazy.filter(pl.col(first) == pl.lit(v).cast(want))
                .select(pl.len())
                .collect()
                .item()
                for v in values
            )
        else:
            counts["polars"] = lazy.select(pl.len()).collect().item()
        schema = lazy.collect_schema()
        for key, declared_type in declared.items():
            want = _partition_type(key, declared_type)[1]
            if schema.get(key) != want:
                errors.append(
                    f"polars: partition {key!r} is {schema.get(key)}, expected {want}"
                )
    except Exception as exc:
        errors.append(f"polars cannot read the dataset: {exc}")

    # PyArrow, with the declared partition schema.
    try:
        partitioning = None
        if declared:
            partitioning = pa_ds.partitioning(
                pa.schema(
                    [(key, _partition_type(key, t)[2]) for key, t in declared.items()]
                ),
                flavor="hive",
            )
        dataset = pa_ds.dataset(
            dataset_dir, format="parquet", partitioning=partitioning
        )
        counts["pyarrow"] = dataset.count_rows()
        for key, declared_type in declared.items():
            want = _partition_type(key, declared_type)[2]
            got = dataset.schema.field(key).type
            if got != want:
                errors.append(f"pyarrow: partition {key!r} is {got}, expected {want}")
    except Exception as exc:
        errors.append(f"pyarrow cannot read the dataset: {exc}")

    for reader, count in counts.items():
        if count != expected_rows:
            errors.append(
                f"{reader} reads {count} rows, the Parquet footers add up to "
                f"{expected_rows}"
            )
    return errors


# --- Declarative DatasetSpec & SpecLakeConverter framework -----------------------


def detect_encoding(path_or_bytes: Path | bytes) -> str:
    """Detect encoding: BOM -> utf-8-sig; valid UTF-8 in 64KB -> utf-8; else cp1252.

    A ``.gz`` and the first data member of a ``.zip`` are sampled decompressed.
    A multibyte character cut by the 64 KB boundary does not count as invalid.
    """
    return _detect_encoding(path_or_bytes)


def _detect_encoding(path_or_bytes: Path | bytes, members: str | None = None) -> str:
    """:func:`detect_encoding`, sampling the ``members`` glob of a ZIP."""
    if isinstance(path_or_bytes, Path):
        try:
            chunk = _sample_bytes(path_or_bytes, members=members)
        except (OSError, zipfile.BadZipFile, EOFError):
            with open(path_or_bytes, "rb") as f:
                chunk = f.read(65536)
    else:
        chunk = path_or_bytes[:65536]
    if chunk.startswith(b"\xef\xbb\xbf"):
        return "utf-8-sig"
    try:
        codecs.getincrementaldecoder("utf-8")().decode(chunk, final=False)
        return "utf-8"
    except UnicodeDecodeError:
        return "cp1252"


def find_skip_until(file_path: Path, prefix: str, encoding: str) -> int:
    """Count how many preamble lines to skip until a line starts with ``prefix``.

    The file is decoded with ``encoding`` itself (Latin-1 is real Latin-1, not
    cp1252); a ``.gz`` and the first data member of a ``.zip`` are read decompressed.
    """
    return _find_skip_until(file_path, prefix, encoding)


def _find_skip_until(
    file_path: Path, prefix: str, encoding: str, members: str | None = None
) -> int:
    """:func:`find_skip_until`, reading the ``members`` glob of a ZIP."""
    enc = _py_codec(encoding)
    try:
        if file_path.suffix.lower() == ".gz":
            with gzip.open(file_path, "rt", encoding=enc, errors="replace") as gz:
                for idx, line in enumerate(gz):
                    if line.startswith(prefix):
                        return idx
        elif file_path.suffix.lower() == ".zip":
            with zipfile.ZipFile(file_path) as zf:
                names = [i.filename for i in zf.infolist() if not i.is_dir()]
                name = _select_member_names(names, members)[0]
                with zf.open(name) as member_file:
                    for idx, line in enumerate(member_file):
                        decoded = line.decode(enc, errors="replace")
                        if decoded.startswith(prefix):
                            return idx
        else:
            with open(file_path, encoding=enc, errors="replace") as f:
                for idx, line in enumerate(f):
                    if line.startswith(prefix):
                        return idx
    except Exception:
        pass
    return 0


@dataclass
class ConvertResult:
    """Summary of a conversion run across one or more datasets."""

    converted: int = 0
    skipped: int = 0
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    """Things worth reporting that did not fail the run (a pruned output, say)."""


@dataclass(frozen=True)
class DatasetSpec:
    """How one raw dataset is read and converted to the lake."""

    dataset_id: str
    partition_keys: tuple[str, ...]
    partitions_from: Callable[[Path], dict[str, str | int | None]]
    reader: Literal["duckdb", "polars", "fixed_width", "parquet", "dbf"] = "duckdb"
    encoding: str | Literal["detect"] = "detect"
    separator: str = ";"
    header: bool = True
    decimal_comma: bool = True
    skip_until: str | None = None
    rename: Mapping[str, str] = field(default_factory=dict)
    required: tuple[str, ...] = ()
    members: str | None = None
    contract: DataContract | Callable[[], DataContract] | None = None
    """Column contract of the dataset, or a function that builds it.

    A :class:`DataContract` (Python or, typed, from :meth:`DataContract.from_toml`)
    goes to ``write_duckdb``/``write_polars`` as ``contract=``, with its
    semantics (header matched by ``nome_na_fonte``, ``colunas_extras``,
    ``conformado``, cast failures, footer ``quantilica.contract.*``). A function
    without arguments is called once per conversion run, so a fetcher can load
    its TOML lazily (``lambda: DataContract.from_toml(path)``). ``None`` keeps
    the untyped conversion.
    """
    normalize: Callable[[Path], Iterable[bytes]] | None = None
    fallback: bool = True
    """Tolerate a wrong guess about the file.

    With ``True`` (the default), a header that lacks ``separator`` but uses
    another one of ``; , tab |`` is read with that one, and a failed UTF-8
    guess (``encoding="detect"``) is retried as Latin-1; both log a warning.
    With ``False`` the spec is applied exactly as written.

    ``members`` is a case-insensitive glob choosing which text members of a
    ZIP/7z archive are read (all of them when ``None``).
    """
    parallel: bool = True
    """Read the CSV with DuckDB's parallel scanner (``reader="duckdb"`` only).

    ``False`` reads with a single thread, which DuckDB requires for quoted fields
    that span lines (a description with a line break, say); it is the same switch
    as :meth:`LakeWriter.write_duckdb`'s ``parallel``. Slower on large files.
    """

    def resolved_contract(self) -> DataContract | None:
        """The contract as an object: calls ``contract`` when it is a function."""
        c = self.contract
        if c is None or isinstance(c, DataContract):
            return c
        if not callable(c):
            raise LakeError(
                f"{self.dataset_id}: contract deve ser DataContract, função ou None"
            )
        built = c()
        if not isinstance(built, DataContract):
            raise LakeError(
                f"{self.dataset_id}: a função de contract devolveu "
                f"{type(built).__name__}, esperava DataContract"
            )
        return built

    @property
    def alias(self) -> str:
        """Short view name: dataset_id as a SQL-friendly identifier."""
        return self.dataset_id.replace("-", "_")

    @property
    def partition_types(self) -> dict[str, str]:
        """Partition types, as ``quantilica.core.lake.partition_types_for`` defines.

        ``ano`` is an integer; ``mes``, ``trimestre`` and every other key are
        ``varchar`` (the layout writes ``mes=01``, which an integer would drop).
        """
        return partition_types_for(self.partition_keys)


_SEPARATOR_CANDIDATES = (";", ",", "\t", "|")
_ENCODING_ERROR_HINTS = ("unicode", "utf", "encod", "codec", "decode")


def _py_codec(encoding: str) -> str:
    """Python codec name for ``encoding``; Latin-1 stays real Latin-1.

    ``latin-1`` (and its aliases) is *not* ``cp1252``: the two differ in
    0x80-0x9F, and cp1252 leaves 0x81, 0x8D, 0x8F, 0x90 and 0x9D undefined.
    """
    norm = encoding.lower().replace("_", "-")
    if norm in _LATIN1:
        return "latin-1"
    if norm in ("utf8", "utf-8"):
        return "utf-8"
    if norm in ("utf8-sig", "utf-8-sig"):
        return "utf-8-sig"
    return encoding


def _sample_bytes(path: Path, limit: int = 65536, members: str | None = None) -> bytes:
    """The first ``limit`` bytes of the text in ``path`` (decompressed if needed).

    Looks inside ``.gz`` files and into the first member of a ``.zip`` that
    :func:`_materialize` would read (same choice and order, ``members``
    included).
    """
    suffix = path.suffix.lower()
    if suffix == ".gz":
        with gzip.open(path, "rb") as fh:
            return fh.read(limit)
    if suffix == ".zip":
        with zipfile.ZipFile(path) as zf:
            infos = {i.filename: i for i in zf.infolist() if not i.is_dir()}
            try:
                chosen = _select_member_names(infos, members)
            except LakeError:
                return b""
            with zf.open(infos[chosen[0]]) as fh:
                return fh.read(limit)
    with open(path, "rb") as fh:
        return fh.read(limit)


def _sniff_separator(
    path: Path, encoding: str, skip: int, current: str, members: str | None = None
) -> str:
    """The delimiter of the header line when ``current`` does not occur in it.

    Returns ``current`` when it is present in the line (the declared
    separator is trusted), when no other candidate is, or when the file cannot
    be sampled (7z, for one).
    """
    if path.suffix.lower() not in (*TEXT_SUFFIXES, ".gz", ".zip"):
        return current
    try:
        chunk = _sample_bytes(path, members=members)
        lines = chunk.decode(_py_codec(encoding), errors="replace").splitlines()
    except Exception:
        return current
    if len(lines) <= skip:
        return current
    line = lines[skip]
    if current in line:
        return current
    counts = {c: line.count(c) for c in _SEPARATOR_CANDIDATES if c != current}
    best = max(counts, key=lambda c: counts[c])
    if counts[best] == 0:
        return current
    logger.warning(
        "lake: %s: separator %r not found in the header, using %r",
        path.name,
        current,
        best,
    )
    return best


def _is_encoding_error(exc: Exception) -> bool:
    if isinstance(exc, UnicodeError):
        return True
    text = str(exc).lower()
    return any(hint in text for hint in _ENCODING_ERROR_HINTS)


def _is_typed(contract: object) -> bool:
    return isinstance(contract, DataContract) and contract.conformado


ERROR_MAX_CHARS = 600


def _one_line(exc: BaseException, limit: int = ERROR_MAX_CHARS) -> str:
    """Every line of the message on one line, cut at ``limit`` characters."""
    message = str(exc).strip()
    text = " ".join(p for p in (ln.strip() for ln in message.splitlines()) if p)
    text = text or repr(exc)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _convert_spec_file(
    writer: LakeWriter,
    spec: DatasetSpec,
    path: Path,
    partitions: dict[str, Any],
    converter: str,
) -> LakeWriteResult:
    """Convert one raw file according to ``spec``.

    With ``spec.encoding == "detect"`` and ``spec.fallback``, a UTF-8 guess
    that fails to decode (the sniff only sees the first 64 KB) is retried as
    Latin-1.
    """
    if spec.contract is not None and not isinstance(spec.contract, DataContract):
        spec = replace(spec, contract=spec.resolved_contract())
    detect = spec.encoding == "detect"
    enc = _detect_encoding(path, spec.members) if detect else spec.encoding
    candidates = [enc]
    if detect and spec.fallback and enc.lower().startswith("utf"):
        candidates.append("latin-1")
    for i, candidate in enumerate(candidates):
        try:
            return _convert_spec_file_with(
                writer, spec, path, partitions, converter, candidate
            )
        except Exception as exc:
            if i + 1 < len(candidates) and _is_encoding_error(exc):
                logger.warning(
                    "lake: %s: decoding as %s failed (%s), retrying as %s",
                    path.name,
                    candidate,
                    str(exc).splitlines()[0] if str(exc) else exc,
                    candidates[i + 1],
                )
                continue
            raise
    raise AssertionError("unreachable")  # pragma: no cover


def _convert_spec_file_with(
    writer: LakeWriter,
    spec: DatasetSpec,
    path: Path,
    partitions: dict[str, Any],
    converter: str,
    enc: str,
) -> LakeWriteResult:
    # ``_convert_spec_file`` resolves a contract given as a function before this call.
    contract = cast("DataContract | None", spec.contract)
    suffix = path.suffix.lower()

    def write_eager(read: Callable[[], pl.DataFrame]) -> LakeWriteResult:
        # An unchanged file is skipped before the plan runs, so do not decode it.
        current = writer.is_current(path, partitions=partitions, contract=contract)
        return writer.write_polars(
            pl.DataFrame() if current else read(),
            path,
            partitions=partitions,
            contract=contract,
            converter=converter,
        )

    if spec.reader == "parquet" or suffix == ".parquet":
        return writer.write_polars(
            pl.scan_parquet(path),
            path,
            partitions=partitions,
            contract=contract,
            converter=converter,
        )

    if spec.reader == "dbf" or suffix in (".dbf", ".dbc"):
        from quantilica.analytics.dbf import read_dbc, read_dbf

        codec = None if spec.encoding == "detect" else _py_codec(spec.encoding)
        reader_fn = read_dbc if suffix == ".dbc" else read_dbf
        return write_eager(lambda: reader_fn(path, encoding=codec))

    if spec.reader == "polars":
        if suffix in (".xlsx", ".xls"):
            return write_eager(lambda: pl.read_excel(path))
        codec = _py_codec(enc)
        separator = spec.separator
        if spec.fallback:
            separator = _sniff_separator(path, codec, 0, separator)
        # A typed contract parses text: type inference would lose leading zeros
        # (``007``) and the sentinels before the contract sees them.
        as_text: dict[str, Any] = (
            {"infer_schema": False} if _is_typed(spec.contract) else {}
        )
        if codec in ("utf-8", "utf-8-sig"):
            return writer.write_polars(
                pl.scan_csv(
                    path,
                    separator=separator,
                    encoding="utf8",
                    has_header=spec.header,
                    **as_text,
                ),
                path,
                partitions=partitions,
                contract=contract,
                converter=converter,
            )
        # Polars' lazy CSV scan only decodes UTF-8; other codecs are read eagerly.
        return write_eager(
            lambda: pl.read_csv(
                path,
                separator=separator,
                encoding=codec,
                has_header=spec.header,
                **as_text,
            )
        )

    if spec.reader == "duckdb":
        skip = 0
        if spec.skip_until:
            skip = _find_skip_until(path, spec.skip_until, enc, spec.members)
        separator = spec.separator
        if spec.fallback:
            separator = _sniff_separator(path, enc, skip, separator, spec.members)
        return writer.write_duckdb(
            path,
            partitions=partitions,
            separator=separator,
            encoding=enc,
            header=spec.header,
            rename=dict(spec.rename),
            required=spec.required,
            contract=contract,
            converter=converter,
            skip=skip,
            decimal_comma=spec.decimal_comma,
            members=spec.members,
            parallel=spec.parallel,
        )

    if spec.reader == "fixed_width":
        from quantilica.analytics.fixed_width import (
            fixed_width_sql,
            layout_from_datasus,
        )

        # Look for a layout file next to the data, named after its file key.
        layout_file = path.parent / f"{file_key(path)}_layout.txt"
        if not layout_file.is_file():
            layout_file = path.parent / "layout.txt"
        if not layout_file.is_file():
            raise LakeError(f"Layout file not found for {path.name}")
        layout = layout_from_datasus(layout_file.read_text(encoding="latin-1"))

        def read_fixed() -> pl.DataFrame:
            import duckdb

            conn = duckdb.connect()
            try:
                sql = fixed_width_sql(str(path), layout, encoding=enc)
                # A relation's .pl() exists in every DuckDB; the connection's
                # was removed in 2.0.
                return conn.sql(sql).pl()
            finally:
                conn.close()

        return write_eager(read_fixed)

    raise LakeError(f"Unsupported reader: {spec.reader}")


def convert_with_specs(
    source_id: str,
    specs: Mapping[str, DatasetSpec],
    input_dir: Path | str,
    lake_dir: Path | str,
    *,
    datasets: list[str] | None = None,
    force: bool = False,
    converter: str = "quantilica-analytics",
    converter_revision: int | None = None,
    if_converter_older: bool | None = None,
) -> ConvertResult:
    """Convert raw files for specified datasets into Lake using DatasetSpecs.

    ``converter_revision`` and ``if_converter_older`` go to :class:`LakeWriter`:
    the revision is recorded in every output, and with the opt-in an output
    recorded with an older one is reconverted.
    """
    from quantilica.core.lake import select_current

    input_dir = Path(input_dir)
    lake_dir = Path(lake_dir)
    result = ConvertResult()
    if not input_dir.is_dir():
        result.errors.append(f"diretório '{input_dir}' não existe")
        return result

    specs_to_run: list[DatasetSpec] = []
    if datasets is not None:
        for name in datasets:
            spec = specs.get(name)
            if spec is None:
                result.errors.append(f"dataset desconhecido: {name}")
            elif spec not in specs_to_run:
                specs_to_run.append(spec)
    else:
        specs_to_run = list(specs.values())

    supported_suffixes = frozenset(
        {
            ".csv",
            ".txt",
            ".zip",
            ".7z",
            ".gz",
            ".parquet",
            ".xlsx",
            ".xls",
            ".json",
            ".dbf",
            ".dbc",
        }
    )

    def is_layout_file(p: Path) -> bool:
        return p.stem.lower().endswith("_layout") or p.name.lower() == "layout.txt"

    for spec in specs_to_run:
        try:  # a function is called once per dataset, not once per file
            spec = replace(spec, contract=spec.resolved_contract())
        except Exception as exc:
            result.errors.append(f"{spec.dataset_id}: contrato: {_one_line(exc)}")
            continue
        # Locate files for this spec
        candidate_dirs = [input_dir / spec.dataset_id]
        if spec.alias != spec.dataset_id:
            candidate_dirs.append(input_dir / spec.alias)

        target_dir = None
        for d in candidate_dirs:
            if d.is_dir():
                target_dir = d
                break

        if target_dir is not None:
            raw_files = [
                p
                for p in target_dir.rglob("*")
                if p.is_file()
                and p.suffix.lower() in supported_suffixes
                and not p.name.endswith(".manifest.json")
                and not p.name.endswith(".tmp")
                and not p.name.startswith(".")
                and not (spec.reader == "fixed_width" and is_layout_file(p))
            ]
        else:
            # Compare lexically, never through ``resolve()``: the input may be a
            # view of links into a mount, and resolving a link leaves the view
            # (the file would then look like it belongs to no other dataset).
            other_dataset_dirs = {
                Path(os.path.abspath(input_dir / s.dataset_id))
                for s in specs.values()
                if s.dataset_id != spec.dataset_id
                and (input_dir / s.dataset_id).is_dir()
            }
            raw_files = [
                p
                for p in input_dir.rglob("*")
                if p.is_file()
                and p.suffix.lower() in supported_suffixes
                and not p.name.endswith(".manifest.json")
                and not p.name.endswith(".tmp")
                and not p.name.startswith(".")
                and not (spec.reader == "fixed_width" and is_layout_file(p))
                and not any(
                    Path(os.path.abspath(p)).is_relative_to(d)
                    for d in other_dataset_dirs
                )
            ]

        if not raw_files:
            continue

        # select_current has constrained TypeVar (str, PurePath): it returns PurePath.
        selected_files = cast("list[Path]", select_current(raw_files))

        descriptor = DatasetDescriptor(
            source_id=source_id,
            dataset_id=spec.dataset_id,
            alias=spec.alias,
            partition_keys=list(spec.partition_keys),
            partition_types=spec.partition_types,
            schema_version=SCHEMA_VERSION if _is_typed(spec.contract) else None,
        )
        writer = LakeWriter(
            lake_dir / source_id / spec.dataset_id,
            descriptor,
            force=force,
            converter_revision=converter_revision,
            if_converter_older=if_converter_older,
        )

        ok_files = 0
        # One DuckDB connection for every file of the dataset.
        with writer.session():
            for path in selected_files:
                try:
                    partitions = spec.partitions_from(path)
                except Exception as exc:
                    result.errors.append(f"{path.name}: {_one_line(exc)}")
                    continue

                try:
                    written = _convert_spec_file(
                        writer, spec, path, partitions, converter
                    )

                    if written.status == "skipped":
                        result.skipped += 1
                    else:
                        result.converted += 1
                    ok_files += 1
                except Exception as exc:
                    result.errors.append(f"{path.name}: {_one_line(exc)}")

        # A dataset typed by contract carries ``schema_version`` in ``_dataset.json``,
        # also when every file was skipped (an output written before the stamp).
        if ok_files and _is_typed(spec.contract):
            _stamp_schema_version(writer.dataset_dir)

    return result


def _stamp_schema_version(dataset_dir: Path) -> None:
    try:
        descriptor = DatasetDescriptor.load(dataset_dir)
    except (OSError, ValueError):
        return
    if descriptor.schema_version != SCHEMA_VERSION:
        descriptor.schema_version = SCHEMA_VERSION
        descriptor.save(dataset_dir)


class SpecLakeConverter:
    """Standard LakeConverter backed by declarative DatasetSpec table."""

    def __init__(
        self,
        source_id: str,
        specs: Mapping[str, DatasetSpec],
        *,
        version: str = "0.0.0",
        revision: int | None = None,
    ) -> None:
        self.source_id = source_id
        self.specs = dict(specs)
        self.version = version
        self.revision = revision

    def datasets(self) -> list[str]:
        """Dataset ids this converter writes to the lake."""
        return list(self.specs)

    def convert(
        self,
        input_dir: Path | str,
        lake_dir: Path | str,
        *,
        datasets: list[str] | None = None,
        force: bool = False,
        if_converter_older: bool | None = None,
    ) -> ConvertResult:
        """Convert raw files into the lake according to specs.

        With ``revision`` (the constructor's) and ``if_converter_older``, a file
        whose output was written by an older revision is reconverted.
        """
        return convert_with_specs(
            self.source_id,
            self.specs,
            Path(input_dir),
            Path(lake_dir),
            datasets=datasets,
            force=force,
            converter=f"{self.source_id}-fetcher {self.version}",
            converter_revision=self.revision,
            if_converter_older=if_converter_older,
        )
