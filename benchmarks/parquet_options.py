"""Benchmark of the Parquet options of the lake: row group size and zstd level.

Reads one Parquet (read-only) into DuckDB, rewrites it with each combination of
row group size and zstd level and reports the size, the write time and the median
time of a range filter and of a full aggregate. Not part of the test suite::

    uv run python benchmarks/parquet_options.py ARQUIVO.parquet --filter-col data_pas

``--filter-col`` is a column that is roughly clustered in the file (a date, say);
the filter takes the first 1% of its range. Files are written under ``--workdir``
(default: a temporary directory) and removed at the end.
"""

from __future__ import annotations

import argparse
import itertools
import os
import statistics
import tempfile
import time
from pathlib import Path

import duckdb

ROW_GROUPS = (122_880, 524_288, 1_048_576)
LEVELS = (3, 9)


def _median_ms(sql: str, repeat: int) -> float:
    times = []
    for _ in range(repeat):
        conn = duckdb.connect()
        start = time.perf_counter()
        conn.execute(sql).fetchall()
        times.append(time.perf_counter() - start)
        conn.close()
    return statistics.median(times) * 1000


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("parquet", type=Path)
    parser.add_argument("--filter-col", required=True)
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--workdir", type=Path, default=None)
    args = parser.parse_args()
    col = f'"{args.filter_col}"'
    src = str(args.parquet).replace("'", "''")
    with tempfile.TemporaryDirectory(dir=args.workdir) as tmp:
        out = Path(tmp) / "o.parquet"
        conn = duckdb.connect()
        conn.execute(f"CREATE TABLE t AS SELECT * FROM read_parquet('{src}')")
        low, high = conn.execute(f"SELECT min({col}), max({col}) FROM t").fetchone()
        cut = conn.execute(f"SELECT quantile_disc({col}, 0.01) FROM t").fetchone()[0]
        print(f"{args.parquet.name}: {low} .. {high}; filter < {cut}")
        for rg, level in itertools.product(ROW_GROUPS, LEVELS):
            out.unlink(missing_ok=True)
            start = time.perf_counter()
            conn.execute(
                f"COPY t TO '{out}' (FORMAT parquet, COMPRESSION zstd, "
                f"COMPRESSION_LEVEL {level}, ROW_GROUP_SIZE {rg})"
            )
            write = time.perf_counter() - start
            where = f"WHERE {col} < '{cut}'"
            filtered = _median_ms(
                f"SELECT count(*) FROM read_parquet('{out}') {where}", args.repeat
            )
            scan = _median_ms(
                f"SELECT count(DISTINCT {col}) FROM read_parquet('{out}')",
                args.repeat,
            )
            print(
                f"row_group={rg:>9} zstd={level} "
                f"size={os.path.getsize(out) / 1e6:7.1f} MB"
                f" write={write:5.1f}s filter={filtered:6.0f} ms scan={scan:6.0f} ms"
            )


if __name__ == "__main__":
    main()
