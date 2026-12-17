"""Typed columns of the lake: parsers and casts, in DuckDB SQL and in Polars.

A typed contract (:meth:`quantilica.analytics.schema.DataContract.from_toml`)
says, per column, the name in the lake, the names the source used for it, the
type and how to read the text. This module turns that into code, twice, with the
same rules, so that ``LakeWriter.write_duckdb`` (SQL over a CSV read as text) and
``LakeWriter.write_polars`` (a DataFrame/LazyFrame) write the same Parquet:

* :func:`match_columns` pairs the source header with the contract (ignoring
  case, accents, spaces and punctuation); a column the contract does not
  declare is an error or is kept as text (``colunas_extras``); a declared
  column the source lacks becomes null of the contract type.
* the SQL builders (:func:`sql_clean`, :func:`sql_parse`) and the Polars
  builders (:func:`polars_clean`, :func:`polars_parse`) apply, for each column,
  the sentinels and the parser of its type.
* :func:`check_failures` applies ``max_invalid_frac``: above it the conversion
  fails with the column, the count and up to five examples; below it the value
  becomes null and is counted (``quantilica.cast_nulls`` in the footer).
* :func:`conform_polars` does it all for a Polars frame.

Parsers (every one accepts only what it recognises; anything else is a failure,
never a guess):

* ``date``: ``dmy`` (``31/12/2024``, also ``-`` and ``.``), ``ymd``
  (``2024-12-31``, ``2024/12/31``, ``20241231``), ``aaaamm`` (``202412``,
  ``2024-12``, day 1), ``mmm-aaaa`` (``Dez-2024``, ``dez/2024``, month names in
  Portuguese or English, only the first three letters count, so with or without
  accent) and ``serial_excel`` (days since 1899-12-30; the 1900 leap-year quirk
  of Excel for serials below 61 is not reproduced). An impossible date
  (``31/02/2024``) is a failure.
* ``timestamp`` / ``timestamp_utc``: ``iso`` (``2024-12-31T23:59:59.123Z``, a
  space may replace the ``T``) and ``dmy_hms`` (``31/12/2024 23:59``), with an
  optional offset (``Z``, ``-03:00``, ``-0300``, ``-03``). ``timestamp_utc``
  converts to UTC (no offset means UTC); ``timestamp`` is naive and refuses an
  offset. Microsecond precision.
* numbers: decimal comma or point and thousands separators are recognised by
  shape (``1.234,56``; ``1,234.56``; ``1.234.567``; ``1234.5``). A lone
  ``1.234`` is read as 1.234 and a lone ``1,234`` as 1.234: say
  ``separador_decimal`` in the contract when the column is ambiguous. Integer
  columns read ``1.234`` as 1234 and accept ``12,0``. ``decimal(p,s)`` refuses
  more fractional digits than ``s`` (nothing is rounded silently).
* ``bool``: the values of ``verdadeiro``/``falso`` (case-insensitive).
* sentinels: for every type but ``string`` the text is trimmed first; empty text
  and the declared ``sentinelas`` (exact match) become null. A ``string`` column
  is not trimmed: only empty text and the sentinels become null.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Any

import polars as pl

from quantilica.analytics.schema import (
    DataContract,
    Field,
    fold_name,
    parse_type,
)

__all__ = [
    "Conformed",
    "Match",
    "TiposError",
    "check_failures",
    "conform_polars",
    "match_columns",
    "polars_clean",
    "polars_parse",
    "sql_clean",
    "sql_parse",
]

TRIM_CHARS = " \t\r\n "
EXAMPLES = 5


class TiposError(RuntimeError):
    """A source cannot be conformed to its contract (``LakeError`` in the writers)."""


# --- matching the source header ----------------------------------------------------


@dataclass
class Match:
    """How a source header lines up with a typed contract.

    Attributes:
        pairs: ``(source name or None, field)`` in contract order; ``None`` marks
            a declared column the source does not have.
        extras: ``(source name, output name)`` of source columns the contract
            does not declare, kept as text (``colunas_extras="manter_normalizada"``).
        missing: names of the declared columns the source lacks (the ones a
            partition key supplies are not listed).
    """

    pairs: list[tuple[str | None, Field]]
    extras: list[tuple[str, str]] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)


def _snake(raw: str) -> str:
    import unicodedata

    text = unicodedata.normalize("NFKD", raw).encode("ascii", "ignore").decode()
    return re.sub(r"[^0-9a-zA-Z]+", "_", text).strip("_").lower() or "col"


def match_columns(
    contract: DataContract,
    source_names: Sequence[str],
    *,
    partition_keys: Collection[str] = (),
) -> Match:
    """Pair the source columns with the contract.

    Raises:
        TiposError: A source column is not declared (``colunas_extras="erro"``),
            two source columns match one contract column, or a column declared
            ``obrigatoria`` is absent.
    """
    index: dict[str, Field] = {}
    for f in contract.fields:
        for name in f.source_names:
            index.setdefault(fold_name(name), f)
    found: dict[str, str] = {}  # contract name -> source name
    extras: list[str] = []
    for source in source_names:
        f = index.get(fold_name(source))
        if f is None:
            extras.append(source)
        elif f.name in found:
            raise TiposError(
                f"as colunas {found[f.name]!r} e {source!r} da fonte casam com a "
                f"mesma coluna {f.name!r} do contrato {contract.dataset_id!r}"
            )
        else:
            found[f.name] = source
    if extras and contract.colunas_extras == "erro":
        raise TiposError(
            f"colunas da fonte que o contrato {contract.dataset_id!r} não declara: "
            f"{extras} (declare-as com nome_na_fonte ou use "
            'colunas_extras = "manter_normalizada")'
        )
    folded_keys = {fold_name(k) for k in partition_keys}
    pairs = [(found.get(f.name), f) for f in contract.fields]
    missing = [
        f.name
        for src, f in pairs
        if src is None and fold_name(f.name) not in folded_keys
    ]
    required = [f.name for src, f in pairs if src is None and f.required]
    required = [n for n in required if n in missing]
    if required:
        raise TiposError(
            f"o contrato {contract.dataset_id!r} exige as colunas {required}, "
            "ausentes na fonte"
        )
    taken = {f.name for f in contract.fields}
    out: list[tuple[str, str]] = []
    for source in extras:
        base = _snake(source)
        name, n = base, 1
        while name in taken:
            n += 1
            name = f"{base}_{n}"
        taken.add(name)
        out.append((source, name))
    return Match(pairs, out, missing)


# --- shared rules ------------------------------------------------------------------

_Op = tuple[str, str, str]  # ("lit" | "rx", old/pattern, new)
_Rules = list[tuple[str, tuple[_Op, ...]]]

_SIGN = "[+-]?"
_RX_A = rf"^{_SIGN}([0-9]{{1,3}}(\.[0-9]{{3}})+|[0-9]+),[0-9]+$"
_RX_B = rf"^{_SIGN}[0-9]{{1,3}}(,[0-9]{{3}})+\.[0-9]+$"
_RX_C1 = rf"^{_SIGN}[0-9]{{1,3}}(\.[0-9]{{3}}){{2,}}$"
_RX_C2 = rf"^{_SIGN}[0-9]{{1,3}}(,[0-9]{{3}}){{2,}}$"
_RX_D = rf"^{_SIGN}([0-9]+(\.[0-9]+)?|\.[0-9]+)$"
_RX_DE = rf"^{_SIGN}([0-9]+(\.[0-9]+)?|\.[0-9]+)([eE][+-]?[0-9]+)?$"
_DROP_DOT = ("lit", ".", "")
_DROP_COMMA = ("lit", ",", "")
_COMMA_TO_DOT = ("lit", ",", ".")


def _number_rules(sep: str | None, *, exponent: bool) -> _Rules:
    """Normalisation of a decimal number to ``[+-]digits[.digits]``."""
    plain = _RX_DE if exponent else _RX_D
    comma: _Rules = [(_RX_A, (_DROP_DOT, _COMMA_TO_DOT))]
    dot: _Rules = [(_RX_B, (_DROP_COMMA,))]
    if sep == ",":
        thousands = rf"^{_SIGN}[0-9]{{1,3}}(\.[0-9]{{3}})+$"
        return [*comma, (thousands, (_DROP_DOT,)), (rf"^{_SIGN}[0-9]+$", ())]
    if sep == ".":
        thousands = rf"^{_SIGN}[0-9]{{1,3}}(,[0-9]{{3}})+$"
        return [*dot, (thousands, (_DROP_COMMA,)), (plain, ())]
    return [
        *comma,
        *dot,
        (_RX_C1, (_DROP_DOT,)),
        (_RX_C2, (_DROP_COMMA,)),
        (plain, ()),
    ]


def _integer_rules(sep: str | None) -> _Rules:
    """Normalisation of an integer to ``[+-]digits``."""
    rules: _Rules = [(rf"^{_SIGN}[0-9]+$", ())]
    if sep in (None, ","):
        rules.append((rf"^{_SIGN}[0-9]{{1,3}}(\.[0-9]{{3}})+$", (_DROP_DOT,)))
        rules.append((rf"^{_SIGN}[0-9]+,0+$", (("rx", ",0+$", ""),)))
    if sep in (None, "."):
        rules.append((rf"^{_SIGN}[0-9]{{1,3}}(,[0-9]{{3}})+$", (_DROP_COMMA,)))
        rules.append((rf"^{_SIGN}[0-9]+\.0+$", (("rx", r"\.0+$", ""),)))
    return rules


def _rules_for(f: Field) -> _Rules:
    tipo = f.tipo or ""
    if tipo in ("int32", "int64"):
        return _integer_rules(f.separador_decimal)
    return _number_rules(f.separador_decimal, exponent=tipo == "float64")


def _decimal_shape(f: Field) -> str | None:
    """Regex a normalised decimal must match: no more than ``s`` fractional digits."""
    dtype = parse_type(f.tipo or "")
    if not isinstance(dtype, pl.Decimal):
        return None
    scale = dtype.scale or 0
    return rf"^{_SIGN}([0-9]+)?(\.[0-9]{{0,{scale}}}0*)?$"


_MONTHS = {
    "jan": "01", "fev": "02", "mar": "03", "abr": "04", "mai": "05", "jun": "06",
    "jul": "07", "ago": "08", "set": "09", "out": "10", "nov": "11", "dez": "12",
    "feb": "02", "apr": "04", "may": "05", "aug": "08", "sep": "09", "oct": "10",
    "dec": "12",
}  # fmt: skip

_LETTERS = "a-zà-ÿ"
# (regex, (year group, month group, day group)); None = fixed.
_DATE_RX: dict[str, tuple[str, tuple[int | None, int | None, int | None]]] = {
    "dmy": (r"^([0-9]{1,2})[/.-]([0-9]{1,2})[/.-]([0-9]{4})$", (3, 2, 1)),
    "ymd": (r"^([0-9]{4})[/.-]([0-9]{1,2})[/.-]([0-9]{1,2})$", (1, 2, 3)),
    "ymd8": (r"^([0-9]{4})([0-9]{2})([0-9]{2})$", (1, 2, 3)),
    "aaaamm": (r"^([0-9]{4})[/.-]?([0-9]{2})$", (1, 2, None)),
    "mmm-aaaa": (
        rf"(?i)^([{_LETTERS}]{{3}})[{_LETTERS}]*[/. -]+([0-9]{{4}})$",
        (2, 1, None),
    ),
}
_SERIAL_RX = r"^[0-9]+([.,][0-9]+)?$"
_SERIAL_MAX = 2958465  # 9999-12-31

_TS_TIME = (
    r"([0-9]{1,2}):([0-9]{2})(?::([0-9]{2})(?:[.,]([0-9]{1,9}))?)?"
    r"(?: *(Z)| *([+-])([0-9]{2}):?([0-9]{2})?)?$"
)
# DuckDB's regexp_extract takes at most 9 groups, so the pieces are read apart:
# the date at the start, the time after the separator, the offset at the end.
_TS_DATE_X = {
    "iso": r"^([0-9]{4})-([0-9]{1,2})-([0-9]{1,2})",
    "dmy_hms": r"^([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})",
}
_TS_TIME_X = r"[T ]([0-9]{1,2}):([0-9]{2})(?::([0-9]{2})(?:[.,]([0-9]{1,9}))?)?"
_TS_OFF_X = r"(?: *(Z)| *([+-])([0-9]{2}):?([0-9]{2})?)$"
_TS_RX = {
    "iso": (r"^([0-9]{4})-([0-9]{1,2})-([0-9]{1,2})[T ]" + _TS_TIME, (1, 2, 3)),
    "dmy_hms": (r"^([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})[T ]" + _TS_TIME, (3, 2, 1)),
}


def _date_formats(fmt: str) -> list[str]:
    return ["ymd", "ymd8"] if fmt == "ymd" else [fmt]


# --- DuckDB SQL --------------------------------------------------------------------


def _q(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _sql_in(values: Iterable[str]) -> str:
    return ", ".join(_q(v) for v in values)


def sql_clean(f: Field, ident: str) -> str:
    """SQL text of ``ident`` with empty text and sentinels as ``NULL``.

    A column of another type than ``string`` is trimmed first.
    """
    if f.tipo == "string":
        nulls = _sql_in(["", *f.sentinelas])
        return f"CASE WHEN {ident} IN ({nulls}) THEN NULL ELSE {ident} END"
    trimmed = f"trim({ident}, {_q(TRIM_CHARS)})"
    return (
        f"CASE WHEN {trimmed} IN ({_sql_in(['', *f.sentinelas])}) THEN NULL "
        f"ELSE {trimmed} END"
    )


def _sql_rules(c: str, rules: _Rules) -> str:
    whens = []
    for rx, ops in rules:
        expr = c
        for kind, old, new in ops:
            if kind == "lit":
                expr = f"replace({expr}, {_q(old)}, {_q(new)})"
            else:
                expr = f"regexp_replace({expr}, {_q(old)}, {_q(new)})"
        whens.append(f"WHEN regexp_matches({c}, {_q(rx)}) THEN {expr}")
    return "CASE " + " ".join(whens) + " END"


def _sql_date(f: Field, c: str) -> str:
    fmt = f.formato or ""
    if fmt == "serial_excel":
        num = f"TRY_CAST(replace({c}, ',', '.') AS DOUBLE)"
        return (
            f"CASE WHEN regexp_matches({c}, {_q(_SERIAL_RX)}) AND {num} >= 1 "
            f"AND {num} < {_SERIAL_MAX + 1} THEN "
            f"TRY_CAST(DATE '1899-12-30' + CAST(floor({num}) AS INTEGER) AS DATE) END"
        )
    whens = []
    for name in _date_formats(fmt):
        rx, (gy, gm, gd) = _DATE_RX[name]
        year = f"lpad(regexp_extract({c}, {_q(rx)}, {gy}), 4, '0')"
        if name == "mmm-aaaa":
            cases = " ".join(f"WHEN {_q(k)} THEN {_q(v)}" for k, v in _MONTHS.items())
            month = f"CASE lower(left(regexp_extract({c}, {_q(rx)}, 1), 3)) {cases} END"
        else:
            month = f"lpad(regexp_extract({c}, {_q(rx)}, {gm}), 2, '0')"
        day = f"lpad(regexp_extract({c}, {_q(rx)}, {gd}), 2, '0')" if gd else "'01'"
        whens.append(
            f"WHEN regexp_matches({c}, {_q(rx)}) THEN "
            f"TRY_CAST({year} || '-' || {month} || '-' || {day} AS DATE)"
        )
    return "CASE " + " ".join(whens) + " END"


def _sql_timestamp(f: Field, c: str) -> str:
    rx, (gy, gm, gd) = _TS_RX[f.formato or ""]
    dx = _TS_DATE_X[f.formato or ""]

    def d(n: int) -> str:
        return f"regexp_extract({c}, {_q(dx)}, {n})"

    def t(n: int) -> str:
        return f"regexp_extract({c}, {_q(_TS_TIME_X)}, {n})"

    def o(n: int) -> str:
        return f"regexp_extract({c}, {_q(_TS_OFF_X)}, {n})"

    iso = (
        f"lpad({d(gy)}, 4, '0') || '-' || lpad({d(gm)}, 2, '0') || '-' || "
        f"lpad({d(gd)}, 2, '0') || ' ' || lpad({t(1)}, 2, '0') || ':' || {t(2)} "
        f"|| ':' || COALESCE(NULLIF({t(3)}, ''), '00') || '.' || "
        f"rpad(left({t(4)}, 6), 6, '0')"
    )
    minutes = (
        f"CASE WHEN {o(2)} = '' THEN 0 ELSE (CASE WHEN {o(2)} = '-' THEN -1 ELSE 1 END)"
        f" * (CAST({o(3)} AS BIGINT) * 60 + COALESCE(TRY_CAST(NULLIF({o(4)}, '') "
        "AS BIGINT), 0)) END"
    )
    has_offset = f"({o(1)} <> '' OR {o(2)} <> '')"
    value = f"TRY_CAST({iso} AS TIMESTAMP) - to_minutes({minutes})"
    if f.tipo == "timestamp_utc":
        value = f"timezone('UTC', {value})"
        guard = f"regexp_matches({c}, {_q(rx)})"
    else:
        guard = f"regexp_matches({c}, {_q(rx)}) AND NOT {has_offset}"
    return f"CASE WHEN {guard} THEN {value} END"


def sql_parse(f: Field, c: str) -> str:
    """DuckDB expression: the typed value of the clean text ``c`` (``NULL`` on failure).

    ``c`` is an expression already passed through :func:`sql_clean`.
    """
    tipo = f.tipo or ""
    if tipo == "string":
        return c
    if tipo == "bool":
        true = _sql_in(v.lower() for v in f.verdadeiro)
        false = _sql_in(v.lower() for v in f.falso)
        return (
            f"CASE WHEN lower({c}) IN ({true}) THEN TRUE "
            f"WHEN lower({c}) IN ({false}) THEN FALSE END"
        )
    if tipo == "date":
        return _sql_date(f, c)
    if tipo in ("timestamp", "timestamp_utc"):
        return _sql_timestamp(f, c)
    norm = _sql_rules(c, _rules_for(f))
    if tipo == "float64":
        return f"TRY_CAST({norm} AS DOUBLE)"
    if tipo in ("int32", "int64"):
        duck = "INTEGER" if tipo == "int32" else "BIGINT"
        return f"TRY_CAST({norm} AS {duck})"
    dtype = parse_type(tipo)
    assert isinstance(dtype, pl.Decimal)
    shape = _decimal_shape(f)
    cast = f"TRY_CAST({norm} AS DECIMAL({dtype.precision},{dtype.scale}))"
    return f"CASE WHEN regexp_matches({norm}, {_q(shape or '')}) THEN {cast} END"


def sql_type(f: Field) -> str:
    """DuckDB type of the column (for a column the source does not have)."""
    tipo = f.tipo or ""
    simple = {
        "string": "VARCHAR",
        "int32": "INTEGER",
        "int64": "BIGINT",
        "float64": "DOUBLE",
        "date": "DATE",
        "timestamp": "TIMESTAMP",
        "timestamp_utc": "TIMESTAMPTZ",
        "bool": "BOOLEAN",
    }
    if tipo in simple:
        return simple[tipo]
    dtype = parse_type(tipo)
    assert isinstance(dtype, pl.Decimal)
    return f"DECIMAL({dtype.precision},{dtype.scale})"


# --- Polars ------------------------------------------------------------------------

_NUMERIC = (pl.Int8, pl.Int16, pl.Int32, pl.Int64, pl.UInt8, pl.UInt16, pl.UInt32)
_NUMERIC += (pl.UInt64, pl.Float32, pl.Float64, pl.Decimal)


def polars_clean(f: Field, col: pl.Expr) -> pl.Expr:
    """Text expression with empty text and sentinels as null (see :func:`sql_clean`)."""
    null = pl.lit(None, dtype=pl.String)
    if f.tipo == "string":
        return pl.when(col.is_in(["", *f.sentinelas])).then(null).otherwise(col)
    trimmed = col.str.strip_chars(TRIM_CHARS)
    return pl.when(trimmed.is_in(["", *f.sentinelas])).then(null).otherwise(trimmed)


def _pl_rules(c: pl.Expr, rules: _Rules) -> pl.Expr:
    chain: Any = None
    for rx, ops in rules:
        expr = c
        for kind, old, new in ops:
            expr = expr.str.replace_all(old, new, literal=kind == "lit")
        chain = (
            pl.when(c.str.contains(rx)).then(expr)
            if chain is None
            else chain.when(c.str.contains(rx)).then(expr)
        )
    return chain.otherwise(None)


def _pl_date(f: Field, c: pl.Expr) -> pl.Expr:
    fmt = f.formato or ""
    if fmt == "serial_excel":
        num = c.str.replace(",", ".", literal=True).cast(pl.Float64, strict=False)
        days = num.floor().cast(pl.Int64, strict=False)
        ok = c.str.contains(_SERIAL_RX) & (num >= 1) & (num < _SERIAL_MAX + 1)
        return (
            pl.when(ok)
            .then((pl.lit(date(1899, 12, 30)) + pl.duration(days=days)).cast(pl.Date))
            .otherwise(None)
        )
    chain: Any = None
    for name in _date_formats(fmt):
        rx, (gy, gm, gd) = _DATE_RX[name]
        year = c.str.extract(rx, gy).str.zfill(4)
        if name == "mmm-aaaa":
            month = (
                c.str.extract(rx, 1)
                .str.slice(0, 3)
                .str.to_lowercase()
                .replace_strict(_MONTHS, default=None, return_dtype=pl.String)
            )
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
    rx, (gy, gm, gd) = _TS_RX[f.formato or ""]
    dx = _TS_DATE_X[f.formato or ""]

    def d(n: int) -> pl.Expr:
        return c.str.extract(dx, n).fill_null("")

    def t(n: int) -> pl.Expr:
        return c.str.extract(_TS_TIME_X, n).fill_null("")

    def o(n: int) -> pl.Expr:
        return c.str.extract(_TS_OFF_X, n).fill_null("")

    iso = pl.concat_str(
        [
            d(gy).str.zfill(4),
            pl.lit("-"),
            d(gm).str.zfill(2),
            pl.lit("-"),
            d(gd).str.zfill(2),
            pl.lit(" "),
            t(1).str.zfill(2),
            pl.lit(":"),
            t(2),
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


def polars_parse(f: Field, c: pl.Expr) -> pl.Expr:
    """Polars expression: the typed value of the clean text ``c`` (null on failure).

    The twin of :func:`sql_parse`; ``c`` is a ``String`` expression already
    passed through :func:`polars_clean`.
    """
    tipo = f.tipo or ""
    if tipo == "string":
        return c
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
    if tipo in ("timestamp", "timestamp_utc"):
        return _pl_timestamp(f, c)
    norm = _pl_rules(c, _rules_for(f))
    if tipo == "float64":
        return norm.cast(pl.Float64, strict=False)
    if tipo in ("int32", "int64"):
        return norm.cast(pl.Int32 if tipo == "int32" else pl.Int64, strict=False)
    dtype = parse_type(tipo)
    shape = _decimal_shape(f)
    return (
        pl.when(norm.str.contains(shape or ""))
        .then(norm.cast(dtype, strict=False))
        .otherwise(None)
    )


# --- failure limit -----------------------------------------------------------------


def check_failures(
    contract: DataContract,
    stats: Mapping[str, tuple[int, int]],
    examples: Callable[[str], list[str]],
) -> dict[str, int]:
    """Apply ``max_invalid_frac``; the failures that remain are the ``cast_nulls``.

    Args:
        contract: The typed contract.
        stats: ``{column: (failures, values tried)}``; a value is *tried* when it
            is neither empty nor a sentinel.
        examples: ``examples(column)`` gives up to five failing values (only
            called for a column that goes over the limit).

    Returns:
        ``{column: failures}`` of the columns with failures within the limit.

    Raises:
        TiposError: One or more columns are over their limit; the message lists
            each with its count and examples.
    """
    by_name = {f.name: f for f in contract.fields}
    over: list[str] = []
    kept: dict[str, int] = {}
    for name, (failures, tried) in stats.items():
        if not failures:
            continue
        f = by_name[name]
        limit = (
            f.max_invalid_frac
            if f.max_invalid_frac is not None
            else contract.max_invalid_frac
        )
        if failures / max(tried, 1) > limit:
            sample = examples(name)[:EXAMPLES]
            over.append(
                f"{name} ({f.tipo}"
                + (f", {f.formato}" if f.formato else "")
                + f"): {failures} de {tried} valores não convertem "
                f"({failures / max(tried, 1):.4%} > {limit:.4%}); exemplos: {sample}"
            )
        else:
            kept[name] = failures
    if over:
        raise TiposError(
            f"o contrato {contract.dataset_id!r} (versão {contract.version}) "
            "derrubou a conversão por falha de cast acima do limite:\n- "
            + "\n- ".join(over)
        )
    return kept


# --- Polars frames -----------------------------------------------------------------


@dataclass
class Conformed:
    """Result of :func:`conform_polars`.

    Attributes:
        data: The typed frame (same kind, eager or lazy, as the input), columns in
            contract order, then the kept extras.
        cast_nulls: ``{column: values that failed and became null}`` (only
            columns with failures, all within their limit).
        missing: Declared columns the source lacked (null of the contract type).
    """

    data: pl.DataFrame | pl.LazyFrame
    cast_nulls: dict[str, int]
    missing: list[str]


def _to_text(dtype: Any, col: pl.Expr) -> pl.Expr:
    return col if dtype == pl.String else col.cast(pl.String, strict=False)


def conform_polars(
    data: pl.DataFrame | pl.LazyFrame,
    contract: DataContract,
    *,
    partition_keys: Collection[str] = (),
) -> Conformed:
    """Rename and cast a Polars frame to a typed contract.

    ``String`` columns go through the parsers of :mod:`quantilica.analytics.lake_tipos`
    (the same rules as the DuckDB path). A column that already has a
    non-``String`` dtype is cast directly when it is numeric, a date/datetime or a
    bool matching the target (a value that does not survive, such as ``1.5`` into an
    integer column, counts as a failure) and read through its text otherwise. The
    failures are checked against ``max_invalid_frac``: for a ``LazyFrame`` that is
    one more evaluation of the plan (streaming), before anything is written.

    Raises:
        TiposError: A column breaks its limit, or the header does not match the
            contract (see :func:`match_columns`).
    """
    lazy = isinstance(data, pl.LazyFrame)
    schema = data.collect_schema() if lazy else data.schema
    match = match_columns(contract, schema.names(), partition_keys=partition_keys)
    typed: list[pl.Expr] = []
    probes: list[pl.Expr] = []
    columns: list[str] = []
    for source, f in match.pairs:
        dtype = parse_type(f.tipo or "")
        if source is None:
            if f.name in match.missing:
                typed.append(pl.lit(None, dtype=dtype).alias(f.name))
            continue
        col = pl.col(source)
        src_type = schema[source]
        direct = _direct_cast(f, src_type, col)
        if direct is not None:
            value, failed = direct
            typed.append(value.alias(f.name))
            probes.append(failed.sum().alias(f"f:{f.name}"))
            probes.append(col.is_not_null().sum().alias(f"t:{f.name}"))
        else:
            clean = polars_clean(f, _to_text(src_type, col))
            value = polars_parse(f, clean)
            typed.append(value.alias(f.name))
            if f.tipo != "string":
                probes.append(
                    (clean.is_not_null() & value.is_null()).sum().alias(f"f:{f.name}")
                )
                probes.append(clean.is_not_null().sum().alias(f"t:{f.name}"))
        columns.append(f.name)
    for source, out in match.extras:
        typed.append(pl.col(source).cast(pl.String).alias(out))
    frame = data.lazy() if lazy else data
    cast_nulls: dict[str, int] = {}
    if probes:
        row = _collect(frame.select(probes)).row(0, named=True)
        stats = {
            n: (int(row[f"f:{n}"] or 0), int(row[f"t:{n}"] or 0))
            for n in columns
            if f"f:{n}" in row
        }

        def examples(name: str) -> list[str]:
            f = next(x for _, x in match.pairs if x.name == name)
            src = next(s for s, x in match.pairs if x.name == name and s)
            raw = pl.col(src).cast(pl.String)
            clean = polars_clean(f, raw)
            bad = frame.filter(clean.is_not_null() & polars_parse(f, clean).is_null())
            out = _collect(
                bad.select(raw.alias("v")).unique(maintain_order=True).head(EXAMPLES)
            )
            return out["v"].to_list()

        cast_nulls = check_failures(contract, stats, examples)
    result = data.select(typed)
    return Conformed(result, cast_nulls, match.missing)


def _collect(frame: pl.LazyFrame) -> pl.DataFrame:
    try:
        return frame.collect(engine="streaming")
    except Exception:  # noqa: BLE001 - the streaming engine may not support the plan
        return frame.collect()


def _direct_cast(f: Field, src: Any, col: pl.Expr) -> tuple[pl.Expr, pl.Expr] | None:
    """``(typed value, failed flag)`` of a non-text column; ``None``: text path."""
    tipo = f.tipo or ""
    target = parse_type(tipo)
    if src == pl.String or src == pl.Null:
        return None
    if src == target:
        return col, pl.lit(False)
    if tipo == "string":
        return col.cast(pl.String), pl.lit(False)
    numeric_src = src.is_numeric() if hasattr(src, "is_numeric") else False
    if numeric_src and tipo in ("int32", "int64"):
        value = col.cast(target, strict=False)
        lost = col.is_not_null() & (
            value.is_null() | (value.cast(pl.Float64) != col.cast(pl.Float64))
        )
        return pl.when(lost).then(None).otherwise(value), lost
    if numeric_src and (tipo == "float64" or tipo.startswith("decimal")):
        value = col.cast(target, strict=False)
        return value, col.is_not_null() & value.is_null()
    if tipo == "date" and src == pl.Datetime:
        return col.dt.date(), pl.lit(False)
    if tipo in ("timestamp", "timestamp_utc") and src == pl.Date:
        value = col.cast(pl.Datetime("us"))
        if tipo == "timestamp_utc":
            value = value.dt.replace_time_zone("UTC")
        return value, pl.lit(False)
    if tipo == "timestamp" and src == pl.Datetime:
        zone = getattr(src, "time_zone", None)
        value = col.dt.replace_time_zone(None) if zone else col
        return value.cast(pl.Datetime("us")), pl.lit(False)
    if tipo == "timestamp_utc" and src == pl.Datetime:
        zone = getattr(src, "time_zone", None)
        value = (
            col.dt.convert_time_zone("UTC") if zone else col.dt.replace_time_zone("UTC")
        )
        return value.cast(pl.Datetime("us", "UTC")), pl.lit(False)
    return None
