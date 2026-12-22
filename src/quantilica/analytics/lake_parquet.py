"""One set of Parquet options for every file the lake writes.

:func:`parquet_options` is the only place that says how a Parquet of the lake is
encoded: zstd with an explicit level, column statistics and dictionary encoding
on, and an explicit row group size. The DuckDB writers take it as a ``COPY``
clause (:meth:`ParquetOptions.duckdb`), the Polars and PyArrow writers as keyword
arguments (:meth:`ParquetOptions.polars`, :meth:`ParquetOptions.pyarrow`).

The defaults come from ``benchmarks/parquet_options.py`` on two real files (2.5
million rows of text, 4.6 million rows of numbers and text): row groups of 524 288
and 1 048 576 rows saved only 1% to 4% of the size, slowed the full scan (20 ms to
27 and 31 ms) and gained nothing on a narrow range filter on a clustered column
(3 ms to 4 to 12 ms, since fewer groups are skipped); zstd 9 saved 3% to 9%
against level 3 for 30% to 80% more write time, with the same read time. So:
zstd 3 and 122 880 rows.

The Arrow types of the file are also normalised here (:func:`plain_schema`):
text is ``string``, never ``large_string`` (Polars records ``large_string`` in the
``ARROW:schema`` entry of the footer, and PyArrow then reads it back that way),
a dictionary is stored as its value type and a time of day is ``time64[us]``
(Polars writes nanoseconds). Instants and ``null`` columns are left as they are: a
typed contract already yields ``timestamp[us]`` and no
``null`` column, and the grouped files merge the members' own types themselves
(nanoseconds are normalised there, with a check that nothing is lost).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

__all__ = [
    "ParquetOptions",
    "parquet_options",
    "plain_schema",
    "plain_table",
    "write_polars_parquet",
]


@dataclass(frozen=True)
class ParquetOptions:
    """How a Parquet of the lake is encoded.

    Attributes:
        compression: Codec (``"zstd"``).
        compression_level: Explicit codec level.
        row_group_size: Rows per row group (a filter on a sorted or clustered
            column skips whole groups through their statistics).
        statistics: Write min/max statistics per column chunk.
        dictionary: Dictionary-encode column chunks that benefit from it. DuckDB
            always does; this is the Polars and PyArrow setting.
    """

    compression: str = "zstd"
    compression_level: int = 3
    row_group_size: int = 122_880
    statistics: bool = True
    dictionary: bool = True

    def duckdb(self) -> str:
        """The ``COPY ... TO`` options (without ``KV_METADATA``).

        DuckDB writes statistics and dictionaries on its own; they cannot be
        switched off, so only the codec, level and row group size are spelled.
        """
        return (
            f"FORMAT parquet, COMPRESSION {self.compression}, "
            f"COMPRESSION_LEVEL {self.compression_level}, "
            f"ROW_GROUP_SIZE {self.row_group_size}"
        )

    def polars(self) -> dict[str, Any]:
        """Keyword arguments of ``write_parquet`` and ``sink_parquet``."""
        return {
            "compression": self.compression,
            "compression_level": self.compression_level,
            "statistics": self.statistics,
            "row_group_size": self.row_group_size,
        }

    def pyarrow(self) -> dict[str, Any]:
        """Keyword arguments of ``pyarrow.parquet.ParquetWriter``."""
        return {
            "compression": self.compression,
            "compression_level": self.compression_level,
            "write_statistics": self.statistics,
            "use_dictionary": self.dictionary,
        }


_OPTIONS = ParquetOptions()


def parquet_options() -> ParquetOptions:
    """The options every writer of the lake uses."""
    return _OPTIONS


# --- Arrow types -------------------------------------------------------------------


def _plain_type(dtype: pa.DataType) -> pa.DataType:
    if pa.types.is_large_string(dtype) or pa.types.is_string_view(dtype):
        return pa.string()
    if pa.types.is_large_binary(dtype) or pa.types.is_binary_view(dtype):
        return pa.binary()
    if pa.types.is_time(dtype):  # Polars writes time64[ns]; the lake stores time64[us]
        return pa.time64("us")
    if pa.types.is_dictionary(dtype):
        return _plain_type(dtype.value_type)
    if pa.types.is_large_list(dtype):
        return pa.list_(_plain_type(dtype.value_type))
    if pa.types.is_list(dtype):
        return pa.list_(_plain_type(dtype.value_type))
    if pa.types.is_struct(dtype):
        return pa.struct(
            [
                pa.field(f.name, _plain_type(f.type), f.nullable, f.metadata)
                for f in dtype
            ]
        )
    return dtype


def plain_schema(schema: pa.Schema) -> pa.Schema:
    """``schema`` with the types the lake stores (see the module docstring).

    Field and schema metadata are kept, except the Polars markers of a
    categorical column.
    """
    fields = []
    for f in schema:
        meta = {
            k: v for k, v in (f.metadata or {}).items() if not k.startswith(b"_PL_")
        }
        fields.append(pa.field(f.name, _plain_type(f.type), f.nullable, meta or None))
    return pa.schema(fields, metadata=schema.metadata)


def plain_table(table: pa.Table) -> pa.Table:
    """``table`` cast to :func:`plain_schema`."""
    target = plain_schema(table.schema)
    if target.equals(table.schema, check_metadata=False):
        return table
    return table.cast(target)


def _user_metadata(metadata: pq.FileMetaData) -> dict[bytes, bytes]:
    return {k: v for k, v in (metadata.metadata or {}).items() if k != b"ARROW:schema"}


def _rewrite_plain(path: Path) -> None:
    """Rewrite a Parquet whose Arrow types are not the stored ones (streaming)."""
    options = parquet_options()
    source = pq.ParquetFile(path)
    arrow = source.schema_arrow
    target = plain_schema(arrow)
    if target.equals(arrow, check_metadata=False):
        return
    target = target.with_metadata(_user_metadata(source.metadata))
    tmp = path.with_name(path.name + ".plain")
    try:
        with pq.ParquetWriter(tmp, target, **options.pyarrow()) as writer:
            for batch in source.iter_batches(batch_size=options.row_group_size):
                table = pa.Table.from_batches([batch]).cast(target)
                writer.write_table(table, row_group_size=options.row_group_size)
        source.close()
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def write_polars_parquet(
    data: pl.DataFrame | pl.LazyFrame,
    path: Path,
    metadata: dict[str, str],
) -> int:
    """Write a Polars frame with :func:`parquet_options`; returns the row count.

    A DataFrame goes through PyArrow with the types of :func:`plain_schema`. A
    LazyFrame is streamed with ``sink_parquet`` and, when its text or instants
    came out in other types, rewritten batch by batch.
    """
    options = parquet_options()
    if isinstance(data, pl.LazyFrame):
        data.sink_parquet(path, metadata=metadata, **options.polars())
        _rewrite_plain(path)
        return int(pq.ParquetFile(path).metadata.num_rows)
    if data.height > options.row_group_size:
        arrow_schema = plain_schema(data.head(0).to_arrow().schema)
        meta = {
            **(arrow_schema.metadata or {}),
            **{k: v for k, v in metadata.items()},
        }
        target = arrow_schema.with_metadata(meta)
        with pq.ParquetWriter(path, target, **options.pyarrow()) as writer:
            for offset in range(0, data.height, options.row_group_size):
                chunk = plain_table(
                    data.slice(offset, options.row_group_size).to_arrow()
                ).cast(target)
                writer.write_table(chunk, row_group_size=options.row_group_size)
        return data.height
    table = plain_table(data.to_arrow())
    table = table.replace_schema_metadata(
        {**(table.schema.metadata or {}), **{k: v for k, v in metadata.items()}}
    )
    pq.write_table(
        table,
        path,
        row_group_size=options.row_group_size,
        **{k: v for k, v in options.pyarrow().items()},
    )
    return table.num_rows
