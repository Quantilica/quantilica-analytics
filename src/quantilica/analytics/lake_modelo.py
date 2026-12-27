"""Constants, errors and plain result types of the lake writers.

The lowest layer of the ``quantilica.analytics.lake*`` modules: no other module
of the family is imported here. Everything is re-exported by
:mod:`quantilica.analytics.lake`."""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics.schema import DataContract

try:
    __version__ = version("quantilica-analytics")
except PackageNotFoundError:  # pragma: no cover - source checkout without install
    __version__ = "0.0.0"

TMP_DIRNAME = ".tmp"

TMP_SUFFIX = ".tmp"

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

# What a Parquet that comes from no raw file was generated from (``"contratos"``,
# say), declared by ``LakeWriter.write_polars(generated_from=...)``. The audit
# takes it in place of ``quantilica.origin_file`` and ``quantilica.origin_sha256``.
META_GENERATED_FROM = "quantilica.generated_from"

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


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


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
