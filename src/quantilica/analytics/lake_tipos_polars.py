"""Polars expressions of the typed conversion."""

from __future__ import annotations

from datetime import date, timedelta
from typing import TYPE_CHECKING, Any

import polars as pl

from quantilica.analytics import contrato_dominio
from quantilica.analytics.lake_tipos_base import TRIM_CHARS
from quantilica.analytics.lake_tipos_regras import (
    _COMMA_TO_DOT,
    _DATE_RX,
    _DMS_LIMIT,
    _DMS_NEGATIVE,
    _DROP_COMMA,
    _DROP_DOT,
    _DROP_SPACE,
    _EXP_MAX,
    _MONTHS,
    _RX_AMBIGUOUS,
    _SERIAL_MAX,
    _SERIAL_RX,
    _TIME_RX,
    _TS_DATE_X,
    _TS_OFF_X,
    _TS_OPTIONAL,
    _TS_RX,
    _TS_WORD_MONTH,
    _WORD_MONTH,
    _YEAR2_DATE,
    _YEAR2_TS,
    _YEAR_PIVOT,
    _date_formats,
    _decimal_shape,
    _dms_after_groups,
    _dms_rx,
    _exp_guard,
    _pivot,
    _rules_for,
    _time_formats,
    _ts_time_x,
)
from quantilica.analytics.lake_tipos_sql import _pl_strip_literals
from quantilica.analytics.schema import (
    CODE_CLEANINGS,
    SPACE_THOUSANDS,
    Field,
    formatos_de,
    parse_type,
)

if TYPE_CHECKING:
    from quantilica.analytics.lake_tipos_regras import _Op, _Rules


# --- Polars ------------------------------------------------------------------------

_NUMERIC = (pl.Int8, pl.Int16, pl.Int32, pl.Int64, pl.UInt8, pl.UInt16, pl.UInt32)
_NUMERIC += (pl.UInt64, pl.Float32, pl.Float64, pl.Decimal)


def polars_clean(f: Field, col: pl.Expr) -> pl.Expr:
    """Text expression with empty text and sentinels as null (see :func:`sql_clean`)."""
    null = pl.lit(None, dtype=pl.String)
    if f.tipo == "string" and not f.limpeza:
        return pl.when(col.is_in(["", *f.sentinelas])).then(null).otherwise(col)
    trimmed = col.str.strip_chars(TRIM_CHARS)
    return (
        pl.when(trimmed.is_in(["", *f.sentinelas]))
        .then(null)
        .otherwise(_pl_strip_literals(f, trimmed))
    )


def _pl_rules(c: pl.Expr, rules: _Rules) -> pl.Expr:
    chain: Any = None
    for rx, ops in rules:
        expr = pl.lit(None, dtype=pl.String) if ops is None else c
        for kind, old, new in ops or ():
            expr = expr.str.replace_all(old, new, literal=kind == "lit")
        chain = (
            pl.when(c.str.contains(rx)).then(expr)
            if chain is None
            else chain.when(c.str.contains(rx)).then(expr)
        )
    return chain.otherwise(None)


# With a declared separator every rule of a number normalises the same way, so the
# chain of rules is one validity regex (the rules joined) and one pass of literal
# replaces: the result is that of ``_pl_rules``, with a fraction of its passes.
_UNIFIED_OPS: dict[tuple[bool, str], tuple[_Op, ...]] = {
    (False, ","): (_DROP_DOT, _COMMA_TO_DOT),
    (False, "."): (_DROP_COMMA,),
    (False, "ambos"): (_COMMA_TO_DOT,),
    (True, ","): (_DROP_DOT, ("rx", ",0+$", "")),
    (True, "."): (_DROP_COMMA, ("rx", r"\.0+$", "")),
}


def _pl_norm(f: Field, c: pl.Expr) -> pl.Expr:
    """Normalised text of a number (the rules of :func:`_rules_for`, in Polars)."""
    rules = _rules_for(f)
    sep = f.separador_decimal
    key = (f.tipo in ("int32", "int64"), sep or "")
    ops = _UNIFIED_OPS.get(key)
    if ops is None or any(o is None for _, o in rules):
        return _pl_rules(c, rules)
    if f.separador_milhar == SPACE_THOUSANDS:
        ops = (*ops, _DROP_SPACE)
    out = c
    for kind, old, new in ops:
        out = out.str.replace_all(old, new, literal=kind == "lit")
    valid = c.str.contains("|".join(rx for rx, _ in rules))
    return pl.when(valid).then(out).otherwise(None)


def _pl_month_word(word: pl.Expr) -> pl.Expr:
    return (
        word.str.slice(0, 3)
        .str.to_lowercase()
        .replace_strict(_MONTHS, default=None, return_dtype=pl.String)
    )


def _pl_out_of_range(f: Field, value: pl.Expr) -> pl.Expr | None:
    """True where a non-null ``value`` is outside the plausible range, or None."""
    low, high = contrato_dominio.faixa(f)
    if low is None and high is None:
        return None
    day = value.cast(pl.Date)
    out: pl.Expr | None = None
    if low is not None:
        out = day < pl.lit(low)
    if high is not None:
        above = day > pl.lit(high)
        out = above if out is None else (out | above)
    assert out is not None
    return value.is_not_null() & out


def _pl_in_range(f: Field, value: pl.Expr) -> pl.Expr:
    """``value`` (a date/instant expression), null when outside the plausible range.

    Applied to each format on its own (before the ``coalesce`` of the list), so a
    date that one format reads outside the range lets the next format try the text.
    For a ``date`` the expression is referenced once, which keeps the cost of the
    parse (a ``when``/``then`` over ``value`` would evaluate it twice): the value is
    clipped to one day beyond each limit, and those two days, which no value inside
    the range can be, are turned into null. An instant keeps the ``when``/``then``.
    """
    low, high = contrato_dominio.faixa(f)
    if low is None and high is None:
        return value
    if f.tipo == "date":
        try:
            below = low - timedelta(days=1) if low is not None else None
            above = high + timedelta(days=1) if high is not None else None
        except OverflowError:
            below = above = None
        else:
            marks = [m for m in (below, above) if m is not None]
            return value.clip(below, above).replace(marks, [None] * len(marks))
    out = _pl_out_of_range(f, value)
    return value if out is None else pl.when(out).then(None).otherwise(value)


def _pl_date(f: Field, c: pl.Expr) -> pl.Expr:
    """First format of the list that recognises the text (``coalesce``)."""
    exprs = [_pl_in_range(f, _pl_date_one(fmt, c, _pivot(f))) for fmt in formatos_de(f)]
    return exprs[0] if len(exprs) == 1 else pl.coalesce(exprs)


def _pl_year2(y: pl.Expr, pivot: str) -> pl.Expr:
    """Century of a two-digit year: below the pivot is 20yy, from it 19yy."""
    return pl.when(y < pivot).then(pl.lit("20") + y).otherwise(pl.lit("19") + y)


def _pl_date_one(fmt: str, c: pl.Expr, pivot: str = _YEAR_PIVOT) -> pl.Expr:
    if fmt == "serial_excel":
        num = c.str.replace(",", ".", literal=True).cast(pl.Float64, strict=False)
        days = num.floor().cast(pl.Int64, strict=False)
        ok = (
            c.str.contains(_SERIAL_RX)
            & ~c.str.contains(_RX_AMBIGUOUS)
            & (num >= 1)
            & (num < _SERIAL_MAX + 1)
        )
        return (
            pl.when(ok)
            .then((pl.lit(date(1899, 12, 30)) + pl.duration(days=days)).cast(pl.Date))
            .otherwise(None)
        )
    chain: Any = None
    for name in _date_formats(fmt):
        rx, (gy, gm, gd) = _DATE_RX[name]
        if name in _YEAR2_DATE:
            year = _pl_year2(c.str.extract(rx, gy), pivot)
        else:
            year = c.str.extract(rx, gy).str.zfill(4)
        if name in _WORD_MONTH:
            month = _pl_month_word(c.str.extract(rx, gm))
        else:
            month = c.str.extract(rx, gm).str.zfill(2)
        day = c.str.extract(rx, gd).str.zfill(2) if gd else pl.lit("01")
        parsed = pl.concat_str([year, month, day], separator="-").str.to_date(
            "%Y-%m-%d", strict=False
        )
        chain = (
            pl.when(c.str.contains(rx)).then(parsed)
            if chain is None
            else chain.when(c.str.contains(rx)).then(parsed)
        )
    return chain.otherwise(None)


def _pl_timestamp(f: Field, c: pl.Expr) -> pl.Expr:
    """First format of the list that recognises the text (``coalesce``)."""
    exprs = [_pl_in_range(f, _pl_timestamp_one(f, fmt, c)) for fmt in formatos_de(f)]
    return exprs[0] if len(exprs) == 1 else pl.coalesce(exprs)


def _pl_timestamp_one(f: Field, fmt: str, c: pl.Expr) -> pl.Expr:
    rx, (gy, gm, gd) = _TS_RX[fmt]
    dx = _TS_DATE_X[fmt]

    def d(n: int) -> pl.Expr:
        return c.str.extract(dx, n).fill_null("")

    def t(n: int) -> pl.Expr:
        return c.str.extract(_ts_time_x(fmt), n).fill_null("")

    def o(n: int) -> pl.Expr:
        found = c.str.extract(_TS_OFF_X, n).fill_null("")
        if fmt in _TS_OPTIONAL:
            return pl.when(t(1) == "").then(pl.lit("")).otherwise(found)
        return found

    if fmt in _YEAR2_TS:  # two-digit year: the pivot of the column
        year = _pl_year2(d(gy), _pivot(f))
    else:
        year = d(gy).str.zfill(4)
    iso = pl.concat_str(
        [
            year,
            pl.lit("-"),
            _pl_month_word(d(gm)) if fmt in _TS_WORD_MONTH else d(gm).str.zfill(2),
            pl.lit("-"),
            d(gd).str.zfill(2),
            pl.lit(" "),
            t(1).str.zfill(2),
            pl.lit(":"),
            t(2).str.zfill(2),
            pl.lit(":"),
            pl.when(t(3) == "").then(pl.lit("00")).otherwise(t(3)),
            pl.lit("."),
            # right-pad the fraction to 6 digits (truncating longer ones)
            (t(4).str.slice(0, 6) + pl.lit("000000")).str.slice(0, 6),
        ]
    )
    sign = pl.when(o(2) == "-").then(-1).otherwise(1)
    minutes = (
        pl.when(o(2) == "")
        .then(0)
        .otherwise(
            sign
            * (
                o(3).cast(pl.Int64, strict=False).fill_null(0) * 60
                + o(4).cast(pl.Int64, strict=False).fill_null(0)
            )
        )
    )
    has_offset = (o(1) != "") | (o(2) != "")
    value = iso.str.to_datetime(
        "%Y-%m-%d %H:%M:%S%.f", time_unit="us", strict=False
    ) - pl.duration(minutes=minutes, time_unit="us")
    if f.tipo == "timestamp_utc":
        value = value.dt.replace_time_zone("UTC")
        guard = c.str.contains(rx)
    else:
        guard = c.str.contains(rx) & ~has_offset
    return pl.when(guard).then(value).otherwise(None)


def _pl_time(f: Field, c: pl.Expr) -> pl.Expr:
    """Twin of :func:`_sql_time`."""
    chain: Any = None
    for fmt in formatos_de(f):
        for name in _time_formats(fmt):
            rx = _TIME_RX[name]

            def g(n: int, rx: str = rx) -> pl.Expr:
                return c.str.extract(rx, n).fill_null("")

            if name == "hms":
                text = pl.concat_str(
                    [
                        g(1).str.zfill(2),
                        pl.lit(":"),
                        g(2),
                        pl.lit(":"),
                        g(3),
                        pl.lit("."),
                        (g(4).str.slice(0, 6) + pl.lit("000000")).str.slice(0, 6),
                    ]
                )
            elif name == "hh":
                text = pl.concat_str([g(1), pl.lit(":00:00.000000")])
            elif name == "hora_h":
                minutes = pl.when(g(2) == "").then(pl.lit("00")).otherwise(g(2))
                text = pl.concat_str(
                    [g(1).str.zfill(2), pl.lit(":"), minutes, pl.lit(":00.000000")]
                )
            else:  # hm, hhmm
                text = pl.concat_str(
                    [g(1).str.zfill(2), pl.lit(":"), g(2), pl.lit(":00.000000")]
                )
            parsed = text.str.to_time("%H:%M:%S%.f", strict=False)
            chain = (
                pl.when(c.str.contains(rx)).then(parsed)
                if chain is None
                else chain.when(c.str.contains(rx)).then(parsed)
            )
    return chain.otherwise(None)


def _pl_dms(f: Field, c: pl.Expr) -> pl.Expr:
    """Twin of :func:`_sql_dms`."""
    fmt = formatos_de(f)[0]
    rx = _dms_rx(fmt)

    # One pass of the regex for every field (it ran once per field, and once more
    # per use of a field: 13.7 s against 0.35 s of a plain float in 1 M rows). A
    # group that did not take part is null, as ``str.extract`` gave; no group that
    # takes part is empty, so "taken part" is "not null", and the match itself is
    # group 3 (the degrees are not optional): no second ``contains`` either.
    groups = c.str.extract_groups(rx)

    def g(n: int) -> pl.Expr:
        return groups.struct.field(str(n))

    # ``coalesce`` is the first letter that took part (before the degrees, or
    # after the seconds with or without the quote), as the SQL twin.
    after = [g(n) for n in _dms_after_groups(fmt)]
    letter = pl.coalesce(g(2), *after).str.to_uppercase()
    marks = (
        g(1).is_not_null().cast(pl.Int8)
        + g(2).is_not_null().cast(pl.Int8)
        + pl.any_horizontal(*(a.is_not_null() for a in after)).cast(pl.Int8)
    )
    mins = g(4).cast(pl.Float64, strict=False)
    secs = g(5).str.replace(",", ".", literal=True).cast(pl.Float64, strict=False)
    deg = g(3).cast(pl.Float64, strict=False)
    total = deg * 3600.0 + mins * 60.0 + secs
    # Polars divides by a scalar as a multiplication by its reciprocal (1 ulp off the
    # correctly rounded quotient that DuckDB gives); a divisor that is a column of
    # 3600.0 forces the true division, so both engines write the same double.
    value = total / (total * 0.0 + 3600.0)
    negative = ((g(1) == "-") | letter.is_in(list(_DMS_NEGATIVE))).fill_null(False)
    ok = g(3).is_not_null() & (marks == 1) & (mins < 60) & (secs < 60)
    ok = ok & (value <= _DMS_LIMIT[fmt])
    return (
        pl.when(ok)
        .then(pl.when(negative & (value > 0)).then(-value).otherwise(value))
        .otherwise(None)
    )


def _pl_digits(f: Field, c: pl.Expr) -> pl.Expr:
    """Polars twin of :func:`_sql_digits`."""
    alnum = f.limpeza == "alfanumerico"
    if alnum:
        body = c.str.replace_all("[^0-9A-Za-z]", "").str.to_uppercase()
        letter = c.str.replace_all("[A-Za-z]", "").str.contains(r"\p{L}")
    else:
        body = c.str.replace_all("[^0-9]", "")
        letter = c.str.contains(r"\p{L}")
    n = body.str.len_chars()
    ok = ~letter & (n > 0)
    if f.tamanho is not None:
        low = f.minimo or 1
        only_digits = body.str.contains("^[0-9]+$")
        ok = ok & (
            pl.when(only_digits)
            .then((n >= low) & (n <= f.tamanho))
            .otherwise(n == f.tamanho)
        )
        body = body.str.zfill(f.tamanho)
    return pl.when(ok).then(body).otherwise(None)


def polars_parse(f: Field, c: pl.Expr, *, exponent: bool = True) -> pl.Expr:
    """Polars expression: the typed value of the clean text ``c`` (null on failure).

    The twin of :func:`sql_parse`; ``c`` is a ``String`` expression already
    passed through :func:`polars_clean`. For a ``decimal(p,s)``, ``exponent=False``
    leaves out the scientific-notation branch (``2,99E-2``), which is the most
    expensive part of the expression and makes a value in that notation null:
    :func:`conform_polars` uses it only after checking that the column has none.
    """
    tipo = f.tipo or ""
    if tipo == "string":
        return _pl_digits(f, c) if f.limpeza in CODE_CLEANINGS else c
    if tipo == "bool":
        low = c.str.to_lowercase()
        return (
            pl.when(low.is_in([v.lower() for v in f.verdadeiro]))
            .then(pl.lit(True))
            .when(low.is_in([v.lower() for v in f.falso]))
            .then(pl.lit(False))
            .otherwise(None)
        )
    if tipo == "date":
        return _pl_date(f, c)
    if tipo == "time":
        return _pl_time(f, c)
    if tipo in ("timestamp", "timestamp_utc"):
        return _pl_timestamp(f, c)
    if tipo == "float64" and f.formato is not None:
        return _pl_dms(f, c)
    norm = _pl_norm(f, c)
    if tipo == "float64":
        value = norm.cast(pl.Float64, strict=False)
        return pl.when(value.is_finite()).then(value).otherwise(None)
    if tipo in ("int32", "int64"):
        return norm.cast(pl.Int32 if tipo == "int32" else pl.Int64, strict=False)
    return _pl_decimal(f, c, norm, exponent=exponent)


def _pl_decimal(
    f: Field,
    c: pl.Expr,
    norm: pl.Expr | None = None,
    *,
    exponent: bool,
    expanded: pl.Expr | None = None,
) -> pl.Expr:
    """``decimal(p,s)`` of the clean text ``c`` (``expanded``: its expansion)."""
    dtype = parse_type(f.tipo or "")
    shape = _decimal_shape(f)
    if norm is None:
        norm = _pl_norm(f, c)
    plain = (
        pl.when(norm.str.contains(shape or ""))
        .then(norm.cast(dtype, strict=False))
        .otherwise(None)
    )
    if not exponent:
        return plain
    x = _pl_expand_exponent(c) if expanded is None else expanded
    sci = (
        pl.when(x.str.contains(shape or ""))
        .then(x.cast(dtype, strict=False))
        .otherwise(None)
    )
    guard = c.str.contains(_exp_guard(f.separador_decimal))
    return pl.when(guard).then(sci).otherwise(plain)


_EXP_PARTS_NAMED = (
    r"^(?P<sg>[+-]?)(?P<ip>[0-9]*)(?:[.,](?P<fp>[0-9]*))?[eE](?P<ex>[+-]?[0-9]+)$"
)
_ZEROS = "0" * _EXP_MAX


def _pl_expand_exponent(c: pl.Expr) -> pl.Expr:
    """Twin of :func:`_sql_expand_exponent` (one regex pass, no list building)."""
    parts = c.str.extract_groups(_EXP_PARTS_NAMED)
    sign = parts.struct.field("sg").fill_null("")
    ip = parts.struct.field("ip").fill_null("")
    fp = parts.struct.field("fp").fill_null("")
    exp = parts.struct.field("ex").fill_null("").cast(pl.Int64, strict=False)
    digits = ip + fp
    ln = digits.str.len_chars().cast(pl.Int64)
    n_frac = fp.str.len_chars().cast(pl.Int64) - exp

    def zeros(k: pl.Expr) -> pl.Expr:
        return pl.lit(_ZEROS).str.slice(0, k.clip(0, _EXP_MAX))

    return (
        pl.when(exp.abs() > _EXP_MAX)
        .then(pl.lit(None, dtype=pl.String))
        .when(n_frac <= 0)
        .then(sign + digits + zeros(-n_frac))
        .when(n_frac >= ln)
        .then(sign + pl.lit("0.") + zeros(n_frac - ln) + digits)
        .otherwise(
            sign
            + digits.str.slice(0, (ln - n_frac).clip(0))
            + pl.lit(".")
            + digits.str.tail(n_frac.clip(0))
        )
    )
