"""Helpers of the member and group writes: ordering, types and schema checks."""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from quantilica.analytics.lake_duckdb import _duckdb_type, _ident, _lit
from quantilica.analytics.lake_modelo import META_FILE_KEY, ORIGIN_COLUMN, LakeError
from quantilica.analytics.lake_particoes import _fold
from quantilica.analytics.lake_rodape import footer_from_metadata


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
