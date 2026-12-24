"""DuckDB helpers of the lake writers: connection, session, SQL literals and
column names."""

from __future__ import annotations

import contextlib
import os
import re
import threading
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import polars as pl

from quantilica.analytics.lake_modelo import LakeError
from quantilica.analytics.lake_parquet import parquet_options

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


def _kv_options(meta: dict[str, str]) -> str:
    kv = ", ".join(f"{_lit(k)}: {_lit(v)}" for k, v in meta.items())
    return f"{parquet_options().duckdb()}, KV_METADATA {{{kv}}}"


def _describe(conn, source: str) -> dict[str, str]:
    """``{column: type}`` of ``read_parquet(source)``; ``source`` is a SQL literal."""
    rows = conn.execute(
        f"DESCRIBE SELECT * FROM read_parquet({source}, hive_partitioning=false, "
        "union_by_name=true)"
    ).fetchall()
    # DuckDB names the type of an all-null column ``"NULL"`` (with the quotes).
    return {r[0]: ("NULL" if r[1] == '"NULL"' else r[1]) for r in rows}
