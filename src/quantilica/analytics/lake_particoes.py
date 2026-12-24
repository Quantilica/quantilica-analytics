"""Columns that clash with a partition key: how each engine renames or
reconciles them."""

from __future__ import annotations

import json
import logging
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from quantilica.core.lake import HIVE_DEFAULT_PARTITION

from quantilica.analytics.lake_duckdb import _describe, _ident, _lit
from quantilica.analytics.lake_modelo import (
    _DADO_SUFFIX,
    ENTRY_PARTITION_RENAMED,
    LakeError,
    _partition_type,
)

logger = logging.getLogger("quantilica.analytics.lake")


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
