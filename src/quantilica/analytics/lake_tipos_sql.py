"""DuckDB SQL expressions of the typed conversion."""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

import polars as pl

from quantilica.analytics import contrato_dominio
from quantilica.analytics.lake_tipos_base import TRIM_CHARS
from quantilica.analytics.lake_tipos_regras import (
    _DATE_RX,
    _DMS_LIMIT,
    _DMS_NEGATIVE,
    _EXP_MAX,
    _EXP_PARTS,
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
from quantilica.analytics.schema import CODE_CLEANINGS, Field, formatos_de, parse_type

if TYPE_CHECKING:
    from quantilica.analytics.lake_tipos_regras import _Rules


# --- DuckDB SQL --------------------------------------------------------------------


def _q(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _sql_in(values: Iterable[str]) -> str:
    return ", ".join(_q(v) for v in values)


# --- literals around a number (``remover_prefixo`` / ``remover_sufixo``) --------------

_BLANKS = "[ \\t\\r\\n\u00a0]*"  # TRIM_CHARS as a regex class
_RX_META = "\\.+*?()|[]{}^$"


def _rx_literal(text: str) -> str:
    """The literal as a regex of RE2 (DuckDB) and of the Rust ``regex`` (Polars)."""
    return "".join("\\" + ch if ch in _RX_META else ch for ch in text)


def _decoration_rx(f: Field) -> tuple[str | None, str | None]:
    """``(prefix regex, suffix regex)`` that remove the declared literals.

    The prefix regex keeps a sign before the literal in its first group
    (``-R$ 5`` is ``-5``) and takes the blanks after it; the suffix regex takes the
    blanks before the literal. At most one literal is removed at each end, matched
    exactly (case included); the longest first, though the contract validation
    already rules out a literal that is the prefix/suffix of another.
    """

    def alt(lits: tuple[str, ...]) -> str:
        return "|".join(_rx_literal(x) for x in sorted(lits, key=len, reverse=True))

    pre = (
        f"^([+-]?)(?:{alt(f.remover_prefixo)}){_BLANKS}" if f.remover_prefixo else None
    )
    suf = f"{_BLANKS}(?:{alt(f.remover_sufixo)})$" if f.remover_sufixo else None
    return pre, suf


def _sql_strip_literals(f: Field, text: str) -> str:
    pre, suf = _decoration_rx(f)
    if pre:
        text = f"regexp_replace({text}, {_q(pre)}, '\\1')"
    if suf:
        text = f"regexp_replace({text}, {_q(suf)}, '')"
    return text


def _pl_strip_literals(f: Field, text: pl.Expr) -> pl.Expr:
    pre, suf = _decoration_rx(f)
    if pre:
        text = text.str.replace(pre, "${1}")
    if suf:
        text = text.str.replace(suf, "")
    return text


def sql_clean(f: Field, ident: str) -> str:
    """SQL text of ``ident`` with empty text and sentinels as ``NULL``.

    A column of another type than ``string`` is trimmed first, and so is a
    ``string`` column with ``limpeza`` (``aparar``, ``digitos`` or ``alfanumerico``).
    A numeric column with ``remover_prefixo``/``remover_sufixo`` then loses those
    literals (``R$ 1.234,56`` becomes ``1.234,56``); the sentinels are compared with
    the text before that, and a value that is only the literal is left empty (a
    value that fails to parse, not a null).
    """
    if f.tipo == "string" and not f.limpeza:
        nulls = _sql_in(["", *f.sentinelas])
        return f"CASE WHEN {ident} IN ({nulls}) THEN NULL ELSE {ident} END"
    trimmed = f"trim({ident}, {_q(TRIM_CHARS)})"
    return (
        f"CASE WHEN {trimmed} IN ({_sql_in(['', *f.sentinelas])}) THEN NULL "
        f"ELSE {_sql_strip_literals(f, trimmed)} END"
    )


def _sql_rules(c: str, rules: _Rules) -> str:
    whens = []
    for rx, ops in rules:
        if ops is None:  # ambiguous: stop here, the value is a failure
            whens.append(f"WHEN regexp_matches({c}, {_q(rx)}) THEN NULL")
            continue
        expr = c
        for kind, old, new in ops:
            if kind == "lit":
                expr = f"replace({expr}, {_q(old)}, {_q(new)})"
            elif kind == "rxg":  # every occurrence, not only the first
                expr = f"regexp_replace({expr}, {_q(old)}, {_q(new)}, 'g')"
            else:
                expr = f"regexp_replace({expr}, {_q(old)}, {_q(new)})"
        whens.append(f"WHEN regexp_matches({c}, {_q(rx)}) THEN {expr}")
    return "CASE " + " ".join(whens) + " END"


def _sql_month_word(word: str) -> str:
    """Month number text (``01``..``12``) of a month word (first three letters)."""
    cases = " ".join(f"WHEN {_q(k)} THEN {_q(v)}" for k, v in _MONTHS.items())
    return f"CASE lower(left({word}, 3)) {cases} END"


def _sql_in_range(f: Field, value: str) -> str:
    """``value`` (a date/instant expression), null when outside the plausible range.

    The range is ``data_minima``/``data_maxima`` (both ends inclusive, compared by
    the day); a column without one gets ``value`` back untouched. The expression is
    written twice (DuckDB has no portable ``let``; a lambda would need the syntax of
    a single DuckDB version), so only a column that declares a range pays for it.
    """
    low, high = contrato_dominio.faixa(f)
    if low is None and high is None:
        return value
    day = (
        f"CAST(timezone('UTC', {value}) AS DATE)"
        if f.tipo == "timestamp_utc"
        else f"CAST({value} AS DATE)"
    )
    tests = []
    if low is not None:
        tests.append(f"{day} >= DATE '{low.isoformat()}'")
    if high is not None:
        tests.append(f"{day} <= DATE '{high.isoformat()}'")
    return f"CASE WHEN {' AND '.join(tests)} THEN {value} END"


def _sql_date(f: Field, c: str) -> str:
    """First format of the list that recognises the text (``COALESCE``)."""
    exprs = [
        _sql_in_range(f, _sql_date_one(fmt, c, _pivot(f))) for fmt in formatos_de(f)
    ]
    return exprs[0] if len(exprs) == 1 else f"COALESCE({', '.join(exprs)})"


def _sql_year2(y: str, pivot: str) -> str:
    """Century of a two-digit year: below the pivot is 20yy, from it 19yy."""
    return f"CASE WHEN {y} < '{pivot}' THEN '20' || {y} ELSE '19' || {y} END"


def _sql_year(rx: str, c: str, gy: int, name: str, pivot: str) -> str:
    y = f"regexp_extract({c}, {_q(rx)}, {gy})"
    if name in _YEAR2_DATE:
        return _sql_year2(y, pivot)
    return f"lpad({y}, 4, '0')"


def _sql_date_one(fmt: str, c: str, pivot: str = _YEAR_PIVOT) -> str:
    if fmt == "serial_excel":
        num = f"TRY_CAST(replace({c}, ',', '.') AS DOUBLE)"
        return (
            f"CASE WHEN regexp_matches({c}, {_q(_SERIAL_RX)}) "
            f"AND NOT regexp_matches({c}, {_q(_RX_AMBIGUOUS)}) AND {num} >= 1 "
            f"AND {num} < {_SERIAL_MAX + 1} THEN "
            f"TRY_CAST(DATE '1899-12-30' + CAST(floor({num}) AS INTEGER) AS DATE) END"
        )
    whens = []
    for name in _date_formats(fmt):
        rx, (gy, gm, gd) = _DATE_RX[name]
        year = _sql_year(rx, c, gy, name, pivot)
        if name in _WORD_MONTH:
            month = _sql_month_word(f"regexp_extract({c}, {_q(rx)}, {gm})")
        else:
            month = f"lpad(regexp_extract({c}, {_q(rx)}, {gm}), 2, '0')"
        day = f"lpad(regexp_extract({c}, {_q(rx)}, {gd}), 2, '0')" if gd else "'01'"
        whens.append(
            f"WHEN regexp_matches({c}, {_q(rx)}) THEN "
            f"TRY_CAST({year} || '-' || {month} || '-' || {day} AS DATE)"
        )
    return "CASE " + " ".join(whens) + " END"


def _sql_timestamp(f: Field, c: str) -> str:
    """First format of the list that recognises the text (``COALESCE``)."""
    exprs = [_sql_in_range(f, _sql_timestamp_one(f, fmt, c)) for fmt in formatos_de(f)]
    return exprs[0] if len(exprs) == 1 else f"COALESCE({', '.join(exprs)})"


def _sql_timestamp_one(f: Field, fmt: str, c: str) -> str:
    rx, (gy, gm, gd) = _TS_RX[fmt]
    dx = _TS_DATE_X[fmt]

    def d(n: int) -> str:
        return f"regexp_extract({c}, {_q(dx)}, {n})"

    def t(n: int) -> str:
        return f"regexp_extract({c}, {_q(_ts_time_x(fmt))}, {n})"

    def o(n: int) -> str:
        found = f"regexp_extract({c}, {_q(_TS_OFF_X)}, {n})"
        if fmt in _TS_OPTIONAL:
            # a date with no time has no offset (``2024-01-02`` ends in ``-02``)
            return f"CASE WHEN {t(1)} = '' THEN '' ELSE {found} END"
        return found

    word = fmt in _TS_WORD_MONTH
    month = _sql_month_word(d(gm)) if word else f"lpad({d(gm)}, 2, '0')"
    if fmt in _YEAR2_TS:  # two-digit year: the pivot of the column
        year = _sql_year2(d(gy), _pivot(f))
    else:
        year = f"lpad({d(gy)}, 4, '0')"
    iso = (
        f"{year} || '-' || {month} || '-' || "
        f"lpad({d(gd)}, 2, '0') || ' ' || lpad({t(1)}, 2, '0') || ':' || "
        f"lpad({t(2)}, 2, '0') "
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


def _sql_time(f: Field, c: str) -> str:
    """Time of day (``TIME``): the first format of the list that recognises it."""
    whens = []
    for fmt in formatos_de(f):
        for name in _time_formats(fmt):
            rx = _TIME_RX[name]

            def g(n: int, rx: str = rx) -> str:
                return f"regexp_extract({c}, {_q(rx)}, {n})"

            if name == "hms":
                text = (
                    f"lpad({g(1)}, 2, '0') || ':' || {g(2)} || ':' || {g(3)} || "
                    f"'.' || rpad(left({g(4)}, 6), 6, '0')"
                )
            elif name == "hh":
                text = f"{g(1)} || ':00:00.000000'"
            elif name == "hora_h":
                text = (
                    f"lpad({g(1)}, 2, '0') || ':' || COALESCE(NULLIF({g(2)}, ''), "
                    "'00') || ':00.000000'"
                )
            else:  # hm, hhmm
                text = f"lpad({g(1)}, 2, '0') || ':' || {g(2)} || ':00.000000'"
            whens.append(
                f"WHEN regexp_matches({c}, {_q(rx)}) THEN TRY_CAST({text} AS TIME)"
            )
    return "CASE " + " ".join(whens) + " END"


def _sql_dms(f: Field, c: str) -> str:
    """Decimal degrees of a coordinate in degrees, minutes and seconds."""
    fmt = formatos_de(f)[0]
    rx = _dms_rx(fmt)

    def g(n: int) -> str:
        return f"regexp_extract({c}, {_q(rx)}, {n})"

    after = _dms_after_groups(fmt)
    letters = [f"NULLIF({g(n)}, '')" for n in (2, *after[:-1])] + [g(after[-1])]
    letter = f"upper(COALESCE({', '.join(letters)}))"
    after_text = " || ".join(g(n) for n in after)
    marks = (  # exactly one of: sign, letter before, letter after
        f"(CASE WHEN {g(1)} <> '' THEN 1 ELSE 0 END + CASE WHEN {g(2)} <> '' THEN 1 "
        f"ELSE 0 END + CASE WHEN {after_text} <> '' THEN 1 ELSE 0 END)"
    )
    mins = f"TRY_CAST({g(4)} AS DOUBLE)"
    secs = f"TRY_CAST(replace({g(5)}, ',', '.') AS DOUBLE)"
    deg = f"TRY_CAST({g(3)} AS DOUBLE)"
    value = f"(({deg} * 3600.0 + {mins} * 60.0 + {secs}) / 3600.0)"
    negative = f"({g(1)} = '-' OR {letter} IN ({_sql_in(_DMS_NEGATIVE)}))"
    return (
        f"CASE WHEN regexp_matches({c}, {_q(rx)}) AND {marks} = 1 AND {mins} < 60 "
        f"AND {secs} < 60 AND {value} <= {_DMS_LIMIT[fmt]} THEN "
        f"CASE WHEN {negative} AND {value} > 0 THEN -{value} ELSE {value} END END"
    )


def _sql_digits(f: Field, c: str) -> str:
    """``limpeza`` ``digitos`` or ``alfanumerico``: the code, padded to ``tamanho``.

    ``digitos`` keeps the digits and a letter in the value is a failure;
    ``alfanumerico`` keeps digits and letters (upper case) and a letter outside
    ``A-Z``/``a-z`` is a failure. Nothing left, more than ``tamanho`` characters,
    fewer than ``minimo`` (or, with letters, not exactly ``tamanho``) is a failure
    (``NULL``); an all-digit value is padded with zeros on the left.
    """
    alnum = f.limpeza == "alfanumerico"
    body = f"regexp_replace({c}, '[^{'0-9A-Za-z' if alnum else '0-9'}]', '', 'g')"
    if alnum:
        body = f"upper({body})"
        letter = f"regexp_matches(regexp_replace({c}, '[A-Za-z]', '', 'g'), '\\pL')"
    else:
        letter = f"regexp_matches({c}, '\\pL')"
    ok = f"NOT {letter} AND {body} <> ''"
    if f.tamanho is None:
        return f"CASE WHEN {ok} THEN {body} END"
    n, low = int(f.tamanho), int(f.minimo or 1)
    size = (
        f"CASE WHEN regexp_matches({body}, '^[0-9]+$') "
        f"THEN length({body}) BETWEEN {low} AND {n} ELSE length({body}) = {n} END"
    )
    return f"CASE WHEN {ok} AND {size} THEN lpad({body}, {n}, '0') END"


def sql_parse(f: Field, c: str) -> str:
    """DuckDB expression: the typed value of the clean text ``c`` (``NULL`` on failure).

    ``c`` is an expression already passed through :func:`sql_clean`.
    """
    tipo = f.tipo or ""
    if tipo == "string":
        return _sql_digits(f, c) if f.limpeza in CODE_CLEANINGS else c
    if tipo == "bool":
        true = _sql_in(v.lower() for v in f.verdadeiro)
        false = _sql_in(v.lower() for v in f.falso)
        return (
            f"CASE WHEN lower({c}) IN ({true}) THEN TRUE "
            f"WHEN lower({c}) IN ({false}) THEN FALSE END"
        )
    if tipo == "date":
        return _sql_date(f, c)
    if tipo == "time":
        return _sql_time(f, c)
    if tipo in ("timestamp", "timestamp_utc"):
        return _sql_timestamp(f, c)
    if tipo == "float64" and f.formato is not None:
        return _sql_dms(f, c)
    norm = _sql_rules(c, _rules_for(f))
    if tipo == "float64":
        value = f"TRY_CAST({norm} AS DOUBLE)"
        return f"CASE WHEN isfinite({value}) THEN {value} END"
    if tipo in ("int32", "int64"):
        duck = "INTEGER" if tipo == "int32" else "BIGINT"
        return f"TRY_CAST({norm} AS {duck})"
    dtype = parse_type(tipo)
    assert isinstance(dtype, pl.Decimal)
    shape = _decimal_shape(f)
    cast = f"TRY_CAST({norm} AS DECIMAL({dtype.precision},{dtype.scale}))"
    plain = f"CASE WHEN regexp_matches({norm}, {_q(shape or '')}) THEN {cast} END"
    # Scientific notation: the exact digits are shifted by the exponent as text, so
    # the value is kept only if it fits the ``s`` decimal places (nothing is rounded).
    x = _sql_expand_exponent(c)
    cast_x = f"TRY_CAST({x} AS DECIMAL({dtype.precision},{dtype.scale}))"
    sci = f"CASE WHEN regexp_matches({x}, {_q(shape or '')}) THEN {cast_x} END"
    return (
        f"CASE WHEN regexp_matches({c}, {_q(_exp_guard(f.separador_decimal))}) "
        f"THEN {sci} ELSE {plain} END"
    )


def _sql_expand_exponent(c: str) -> str:
    """Text ``[+-]ddd.ddd`` of a number in scientific notation (``NULL`` if too big)."""

    def g(n: int) -> str:
        return f"regexp_extract({c}, {_q(_EXP_PARTS)}, {n})"

    digits = f"({g(2)} || {g(3)})"
    n_frac = f"(length({g(3)}) - TRY_CAST({g(4)} AS BIGINT))"  # fractional digits
    ln = f"length({digits})"
    return (
        f"CASE WHEN abs(TRY_CAST({g(4)} AS BIGINT)) > {_EXP_MAX} THEN NULL "
        f"WHEN {n_frac} <= 0 THEN {g(1)} || {digits} || repeat('0', -{n_frac}) "
        f"WHEN {n_frac} >= {ln} THEN {g(1)} || '0.' || repeat('0', {n_frac} - {ln}) "
        f"|| {digits} "
        f"ELSE {g(1)} || left({digits}, {ln} - {n_frac}) || '.' || "
        f"right({digits}, {n_frac}) END"
    )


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
        "time": "TIME",
    }
    if tipo in simple:
        return simple[tipo]
    dtype = parse_type(tipo)
    assert isinstance(dtype, pl.Decimal)
    return f"DECIMAL({dtype.precision},{dtype.scale})"
