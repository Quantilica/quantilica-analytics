"""Direct casts of a column already typed by the engine."""

from __future__ import annotations

import math
from typing import Any

import polars as pl

from quantilica.analytics.lake_tipos_polars import _pl_out_of_range
from quantilica.analytics.lake_tipos_regras import _DMS_LIMIT
from quantilica.analytics.schema import Field, formatos_de, parse_type


def _collect(frame: pl.LazyFrame) -> pl.DataFrame:
    try:
        return frame.collect(engine="streaming")
    except pl.exceptions.PolarsError:
        return frame.collect()


def _direct_cast(f: Field, src: Any, col: pl.Expr) -> tuple[pl.Expr, pl.Expr] | None:
    """:func:`_direct_cast_raw` plus the plausible range of a date/instant column."""
    done = _direct_cast_raw(f, src, col)
    if done is None or f.tipo not in ("date", "timestamp", "timestamp_utc"):
        return done
    value, lost = done
    out = _pl_out_of_range(f, value)
    if out is None:
        return done
    return pl.when(out).then(None).otherwise(value), lost | out


def _decimal_room(digits: int) -> float:
    """The smallest float ``>= 10**digits``: ``abs(x) < room`` means
    ``abs(x) < 10**digits`` exactly (``1e37`` as a float is below ``10**37``)."""
    room = float(10**digits)
    return math.nextafter(room, math.inf) if int(room) < 10**digits else room


def _direct_decimal(
    target: pl.Decimal, src: Any, col: pl.Expr
) -> tuple[pl.Expr, pl.Expr]:
    """``(typed value, failed flag)`` of a numeric column into ``decimal(p,s)``."""
    not_null = col.is_not_null()
    # Cast at the full precision and only then narrow: a decimal that does not
    # fit the narrower one is null, while the cast from a float raises when
    # rounding carries over the precision (99999999.999 in decimal(10,2)), even
    # with ``strict=False``.
    wide = pl.Decimal(38, target.scale)
    if not src.is_float():
        # integer or decimal: exact, never through a float
        exact = col
        if src == pl.Int128:  # Polars 1.37 lets the minimum through the narrowing
            exact = pl.when(col != pl.lit(-(2**127), pl.Int128)).then(col)
        value = exact.cast(wide, strict=False).cast(target, strict=False)
        back = value.cast(src, strict=False)  # null or different: rounded
        lost = not_null & (value.is_null() | back.is_null() | (back != col))
    else:
        as_float = col.cast(pl.Float64, strict=False)
        room = _decimal_room((target.precision or 38) - (target.scale or 0))
        fits = as_float.is_finite() & (as_float.abs() < room)
        # what is out of range is dropped before the cast
        value = (
            pl.when(fits).then(col).cast(wide, strict=False).cast(target, strict=False)
        )
        lost = not_null & (
            ~fits | value.is_null() | (value.cast(pl.Float64) != as_float)
        )
    return pl.when(lost).then(None).otherwise(value), lost


def _direct_cast_raw(
    f: Field, src: Any, col: pl.Expr
) -> tuple[pl.Expr, pl.Expr] | None:
    """``(typed value, failed flag)`` of a non-text column; ``None``: text path."""
    tipo = f.tipo or ""
    target = parse_type(tipo)
    if src == pl.String or src == pl.Null:
        return None
    not_null = col.is_not_null()
    numeric = src.is_numeric()
    is_float = src in (pl.Float32, pl.Float64)
    null = pl.lit(None, dtype=target)
    if tipo == "string":
        if is_float:  # a code that arrived as a float is not text ("1.0")
            # as long as the column (a bare literal would collapse the frame to one
            # row when this is the only column that matches the contract)
            return pl.when(not_null).then(null).otherwise(null), not_null
        if f.limpeza:  # cleaned as text, like a column that arrived as text
            return None
        return col.cast(pl.String), pl.lit(False)
    if tipo in ("int32", "int64"):
        if not numeric:
            return None
        value = col.cast(target, strict=False)
        if src.is_float():
            lost = not_null & (
                value.is_null() | (value.cast(pl.Float64) != col.cast(pl.Float64))
            )
        else:  # integer or decimal: exact, never through a float
            back = value.cast(src, strict=False)  # null or different: rounded
            lost = not_null & (value.is_null() | back.is_null() | (back != col))
        return pl.when(lost).then(None).otherwise(value), lost
    if tipo == "float64":
        if not numeric:
            return None
        value = col.cast(pl.Float64, strict=False)
        finite = value.is_finite()
        if f.formato is not None:
            # A coordinate column that is already a number (a spreadsheet) holds
            # decimal degrees and skips the text grammar, but not the limit: a
            # latitude beyond +-90 (a longitude beyond +-180) is a failure, as the
            # text path makes it (``233251.0`` is the compact ``23 32 51``).
            finite = finite & (value.abs() <= _DMS_LIMIT[formatos_de(f)[0]])
        return pl.when(finite).then(value).otherwise(None), not_null & ~finite
    if isinstance(target, pl.Decimal):
        if not numeric:
            return None
        return _direct_decimal(target, src, col)
    if tipo == "time" and src == pl.Time:
        # the Parquet keeps microseconds: a finer fraction is a failure, not a crash
        lost = not_null & (col.cast(pl.Int64) % 1000 != 0)
        return pl.when(lost).then(None).otherwise(col), lost
    if src == target:
        return col, pl.lit(False)
    zone = getattr(src, "time_zone", None)
    if tipo == "date":
        if src == pl.Datetime:
            lost = not_null & (
                pl.lit(zone is not None) | (col.dt.truncate("1d") != col)
            )
            return pl.when(lost).then(None).otherwise(col.dt.date()), lost
        return None
    if tipo in ("timestamp", "timestamp_utc"):
        if src == pl.Date:
            value = col.cast(pl.Datetime("us"))
            if tipo == "timestamp_utc":
                value = value.dt.replace_time_zone("UTC")
            return value, pl.lit(False)
        if src == pl.Datetime:
            sub_us = not_null & (col.dt.nanosecond() % 1000 != 0)
            if tipo == "timestamp":
                lost = sub_us | (not_null & pl.lit(zone is not None))
                value = col.cast(pl.Datetime("us"))
            else:
                lost = sub_us
                value = (
                    col.dt.convert_time_zone("UTC")
                    if zone
                    else col.dt.replace_time_zone("UTC")
                ).cast(pl.Datetime("us", "UTC"))
            return pl.when(lost).then(None).otherwise(value), lost
    return None
