"""Readers and the conformance checker of a dataset (``scan_dataset``,
``duckdb_view_sql``, ``check_dataset``)."""

from __future__ import annotations

import os
import re
import shutil
import tempfile
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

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
)

from quantilica.analytics.lake_duckdb import _ident, _lit
from quantilica.analytics.lake_modelo import (
    _PART_NAME,
    _PARTITION_DIR,
    META_CONTRACT_ID,
    META_FILE_KEY,
    META_LAYOUT,
    REQUIRED_METADATA,
    TMP_DIRNAME,
    LakeError,
    _declared_types,
    _first_value,
    _partition_type,
)
from quantilica.analytics.lake_particoes import _fold, _partition_clashes
from quantilica.analytics.lake_rodape import _footer
from quantilica.analytics.lake_scratch import LAKE_SCRATCH_ENV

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
