"""Typed columns of the lake: parsers and casts, in DuckDB SQL and in Polars.

A typed contract (:meth:`quantilica.analytics.schema.DataContract.from_toml`)
says, per column, the name in the lake, the names the source used for it, the
type and how to read the text. This module turns that into code, twice, with the
same rules, so that ``LakeWriter.write_duckdb`` (SQL over a CSV read as text) and
``LakeWriter.write_polars`` (a DataFrame/LazyFrame) write the same Parquet:

* :func:`match_columns` pairs the source header with the contract (ignoring
  case, accents, spaces and punctuation); a column the contract does not
  declare is an error or is kept as text (``colunas_extras``); a declared
  column the source lacks is omitted from the Parquet and listed in
  ``quantilica.missing_columns`` (so readers combining files by name and
  profiles tracking schema evolution distinguish absent columns from all-null
  ones, and wide contracts do not bloat footers).
* the SQL builders (:func:`sql_clean`, :func:`sql_parse`) and the Polars
  builders (:func:`polars_clean`, :func:`polars_parse`) apply, for each column,
  the sentinels and the parser of its type.
* :func:`check_failures` applies ``max_invalid_frac``: above it the conversion
  fails with the column, the count and up to five examples; below it the value
  becomes null and is counted (``quantilica.cast_nulls`` in the footer).
  ``max_invalid_frac = 1.0`` never refuses (the failures cannot exceed the values
  tried), not even for a column that is 100% invalid or ``obrigatoria``:
  ``obrigatoria`` only demands that the *column exists* in the source.
* A ``date``/``timestamp`` column may declare a plausible range
  (``data_minima``/``data_maxima``): a converted value outside it (both ends
  inclusive, compared by the day) becomes null and counts as a cast failure, exactly
  as a value that does not parse (``sql_parse`` and ``polars_parse`` apply it, and so
  does the direct cast of a source that already arrives typed). ``data_maxima =
  "geracao"`` has no limit until the converter gives the file's generation date
  (:meth:`~quantilica.analytics.schema.DataContract.com_geracao`). Two-digit years
  (``dmy2``, ``aammdd``, ``aamm``) need ``pivo_ano``: the year below it is 20yy, from
  it 19yy; there is no default for them, the century is a decision of the contract.
* :func:`conform_polars` does it all for a Polars frame. It is the fast path of
  ``LakeWriter.write_polars(contract=)``: about 0.5 s per million rows for a
  ``decimal(18,2)`` with a declared separator, and the whole contract of
  ``benchmarks/conform_polars.py`` (seven columns) on a par with or faster than the
  DuckDB writer; the notation ``2,99E-2`` and the automatic separator cost more
  (see :func:`polars_parse`).

Public API (stable, in ``__all__``; fetchers and ``infra/lake_paridade_tipos.py``
rely on it, so a change of signature or of the rules is a breaking change and
goes through the CHANGELOG): ``sql_clean(field, ident)``, ``sql_parse(field, c)``
and ``sql_type(field)`` build DuckDB expressions (``sql_parse`` takes the text
that ``sql_clean`` returns); ``polars_clean(field, col)`` and
``polars_parse(field, c)`` are their Polars twins; ``match_columns``,
``check_failures``, ``cast_report`` and ``conform_polars(data, contract,
partition_keys=())`` (returning :class:`Conformed`) apply a whole contract.
Everything with a leading underscore is internal. ``field`` is a
:class:`~quantilica.analytics.schema.Field` of a typed contract (``tipo`` as a
string, ``formato`` for dates and instants).

Parsers (every one accepts only what it recognises; anything else is a failure,
never a guess):

* ``date``: ``dmy`` (``31/12/2024``, also ``-`` and ``.``), ``ymd``
  (``2024-12-31``, ``2024/12/31``, ``20241231``), ``aaaamm`` (``202412``,
  ``2024-12``, ``2024/12``, ``2024.12``, day 1), ``mmaaaa`` (``12/2024``,
  ``12-2024``, ``12.2024``: two-digit month 01-12, four-digit year, day 1;
  ``7/2024`` and ``12/24`` are failures), ``ymd_zero`` (``2024-12-31``,
  ``2024-12-31T00:00:00``, ``2024-12-31 00:00:00.000``) and ``dmy_zero``
  (``31/12/2024``, ``31/12/2024 00:00:00``): a date that may carry a time only when
  hour, minute and second are all zero (a fraction of zeros is fine, and so is a bare
  final point: ``2020-01-01 00:00:00.``, ``01/02/2020 00:00:00.``) and, after the
  time, ``Z`` or an offset (``2019-01-31T00:00:00Z``, ``2024-05-01T00:00:00-03:00``):
  the date is the local part as written, never converted; any other time is a
  failure, never truncated, ``sas_zero`` (SAS ``DATE9`` and ``DATETIME`` with a zero
  time: ``15JAN2020``, ``15JAN2020:00:00:00``; three-letter month in Portuguese or
  English, any case: ``MAI``/``MAY``, ``SET``/``SEP``...; any other time is a
  failure), ``dmy_mmm2`` (``01/mar/12``, ``01-mar-12``: two-digit year with pivot
  50, so 00-49 is 2000-2049 and 50-99 is 1950-1999, unless the column declares
  another ``pivo_ano``; a four-digit year is a failure, use ``dmy_mmm4``, ``dmy`` or
  ``mmm-aaaa``), ``dmy_mmm4`` (``14-Dez-2007``, ``14/dez/2007``, ``5-jul-2010``: the
  same month words, any case, in Portuguese or English, but a four-digit year; a
  column that mixes both says ``formato = ["dmy_mmm4", "dmy_mmm2"]``),
  ``ddmmaaaa`` (``31122021``: exactly eight digits, day, month and four-digit year,
  no separator; the day and the month are validated, ``31022021`` is a failure)
  and ``dmmaaaa`` (``1122021``: exactly seven digits, the same date with the
  leading zero of the day lost, e.g. by a spreadsheet; only a day from 1 to 9 and
  only a year in 19xx or 20xx, so it never overlaps ``ddmmaaaa`` and a ``ddmmaaaa``
  cut short (``3112202``) is a failure, not 03/11/2202: a seven-digit value is a
  failure for ``ddmmaaaa`` alone, say ``formato = ["ddmmaaaa", "dmmaaaa"]`` to
  repair it), ``ddmmaa`` (``211226``: exactly six digits, day, month and a two-digit
  year; the column must declare ``pivo_ano``, below it the year is 20aa and from it
  19aa, so ``211226`` is 2026-12-21 with a pivot above 26; day and month are
  validated; the five-digit ``10405`` is a failure, never a guess: the zero that was
  lost may be the day's (01/04/05) or the month's (10/4/05)) and ``dmmaa``
  (``10405``: exactly five digits, a one-digit day, a two-digit month and a two-digit
  year, so it reads ``10405`` as 01/04/05; **opt-in**, with the same ``pivo_ano``: say
  ``formato = ["ddmmaa", "dmmaa"]`` only for a column in which the zero that was lost
  is known to be the day's, as a spreadsheet loses it; a month that cannot be read
  that way (``25705``) is a failure),
  ``dmy2`` (``31/12/21``, ``31-12-21``, ``31.12.21``: two-digit year, so the
  column must declare ``pivo_ano``: the year below it is 20aa and from it 19aa,
  with ``pivo_ano = 50`` ``49`` is 2049 and ``50`` is 1950; a four-digit year is a
  failure, use ``dmy``), ``mmm-aaaa`` (``Dez-2024``, ``dez/2024``, month names in
  Portuguese or English, only the first three letters count, so with or without
  accent) and
  ``serial_excel`` (days since 1899-12-30; the 1900 leap-year quirk
  of Excel for serials below 61 is not reproduced). An impossible date
  (``31/02/2024``) is a failure.
* ``timestamp`` / ``timestamp_utc``: ``iso`` (``2024-12-31T23:59:59.123Z``, a
  space may replace the ``T``) and ``dmy_hms`` (``31/12/2024 23:59``), with an
  optional offset (``Z``, ``-03:00``, ``-0300``, ``-03``). ``timestamp_utc``
  converts to UTC (no offset means UTC); ``timestamp`` is naive and refuses an
  offset. Microsecond precision. ``dmy_hms_hifen`` is ``dmy_hms`` with hyphens
  (``31-12-2024 23:59``). ``sas`` (``15JAN2020:13:45:30``, seconds
  required, no offset) reads the SAS datetime with the same hour, minute and second
  limits. ``dmy_opt_hms`` (``15/01/2020`` or ``15/01/2020 13:45:30``),
  ``dmy_opt_hms_hifen`` (``15-01-2020`` or ``15-01-2020 13:45:30``),
  ``sas2`` (``02JUN21:10:15:00``, SAS ``DATETIME`` with a two-digit year: day,
  three-letter month in Portuguese or English in any case, two-digit year, then
  ``:HH:MM:SS`` with the seconds required and a fraction of up to 6 digits;
  the column must declare ``pivo_ano``, below it the year is 20aa and from it 19aa,
  and no offset is allowed), ``ymd_opt_hms`` (``2024-01-15`` or
  ``2024-01-15 13:45:30``), ``dmy_mmm2_opt`` (``01/mar/12`` or
  ``01-mar-12 13:45:30``: the ``dmy_mmm2`` date, with its year pivot, and an
  optional `` HH:MM:SS``, no offset) and ``sas_opt``
  (``15JAN2020`` or ``15JAN2020:13:45:30``) make the time optional (a date alone is
  midnight) for columns that are instants because some rows carry a real time.
* a list of formats (``formato = ["dmy_zero", "sas_zero"]``) is tried in order and
  the first that recognises the text wins (``COALESCE`` of the parsers); a value is
  a failure only when none does. Formats should be mutually exclusive: the order
  decides only when two of them match the same text (``202412`` is both ``aaaamm``
  and ``serial_excel``).
* numbers: decimal comma or point and thousands separators are recognised by
  shape (``1.234,56``; ``1,234.56``; ``1.234.567``; ``1234.5``). A number with no
  integer part (``,64``, ``-,5``, ``.5``) is a decimal, never ambiguous. In
  ``float64`` and ``decimal(p,s)`` scientific notation takes the separator of the
  column (``2,99E-2``, ``1.5e3``); a ``decimal`` keeps it only when the exact value
  fits the ``s`` places (``2,99E-2`` fails in ``decimal(18,2)``). Integers take
  neither scientific notation nor a non-zero fraction.
  ``separador_decimal = "ambos"`` (``float64`` and ``decimal`` only) is the
  contract's explicit choice that the source uses a comma or a point and never a
  thousands separator: ``-12,5``, ``12.5``, ``,5``, ``.5``, ``1,5E-3`` and ``1.5e3``
  are numbers, ``1,000`` is 1.0 and ``1.234`` is 1.234, while ``1.234,56``,
  ``1,234.56``, ``1,2,3`` and ``1.2.3`` are failures. A lone
  ``1.234`` is read as 1.234 and a lone ``1,234`` as 1.234: say
  ``separador_decimal`` in the contract when the column is ambiguous. A point as the
  decimal separator and the comma as the thousands separator (``2,963.26``) is read
  in the automatic mode and with ``separador_decimal = "."``; ``1,175,70`` is a
  failure in both. ``separador_milhar = "espaco"`` adds a space, a no-break space
  (U+00A0) or a narrow no-break space (U+202F) between groups of exactly three digits
  as a thousands separator (``2 154,00`` is 2154.00, ``1 234 567`` is 1234567), for
  every numeric type; the decimals follow ``separador_decimal`` (``","``: a comma,
  ``"."``: a point, none or ``"ambos"``: either); it takes nothing from the other
  rules of the column (``1.008,00`` stays valid) and nothing else is thousands in the
  grouped number (``1 234.567,8``, ``2  154`` and ``2 15`` are failures). Integer
  columns read ``1.234`` as 1234 and accept ``12,0``. ``decimal(p,s)`` refuses
  more fractional digits than ``s`` (nothing is rounded silently).
* ``time`` (time of day, ``time64[us]`` in the Parquet, DuckDB ``TIME``): ``hms``
  (``13:45:30``, ``9:05:00.5``: fraction up to 6 digits), ``hm`` (``13:45``) and
  ``hms_ou_hm`` (either), ``hhmm`` (``0730``, ``1945``: exactly four digits, no
  separator; ``730`` with the zero lost and ``2400`` are failures) and ``hh``
  (``13``: exactly two digits, the hour on the dot, ``13:00:00``) and ``hora_h``
  (``15h00``, ``7h30``, ``13h``: one or two digits of hour, an ``h`` in any case and
  exactly two digits of minute, or no minute at all for the hour on the dot; ``15h5``,
  ``15h00min`` and ``15 h 00`` are failures); hour up to 23
  (``24:00:00`` is a failure), minute and second up to 59. A list of formats works as
  for dates.
* ``float64`` with ``formato = "dms_lat"`` or ``"dms_lon"``: a coordinate written in
  degrees, minutes and seconds, read as decimal degrees (WGS84, south and west
  negative): ``23°32'51"S`` is -23.5475, ``053°45'17,1"W`` is -53.754750 and
  ``-23 32 51.2`` is -23.54755...; see :func:`_dms_rx` for the grammar. Degrees,
  minutes and seconds are all required (``23°32'S`` and the compact ``233251`` are
  failures), minutes and seconds are below 60, the seconds take a point or a comma
  as decimal separator, the marks may be ``° ' "`` (also ``º ′ ’ ″ ”`` and two
  apostrophes for the seconds) or just blanks, and the hemisphere is a letter (``N``
  ``S`` for ``dms_lat``; ``E`` ``W`` ``L`` ``O`` for ``dms_lon``, any case, before
  the degrees or after the seconds, also between the seconds and their quote:
  ``10°27'53S"``) **or** a sign, exactly one of the two: a value with neither
  (``23°32'51"``), with both or with the wrong kind of letter is a failure, so a
  swapped latitude/longitude column is found. The result must be within +-90
  (``dms_lat``) or +-180 (``dms_lon``) degrees (a column that arrives as a number,
  from a spreadsheet, holds decimal degrees and skips the text grammar, but not this
  limit: ``233251.0`` or ``500.0`` is a failure). ``separador_decimal`` and
  ``remover_prefixo``/``remover_sufixo`` do not combine with it. ``dms_lat_dp`` and
  ``dms_lon_dp`` read the same coordinate written with colons and no marks
  (``-12:29:43,653``, ``+00:21:46,990``, ``12:29:43S``): colons between the three
  parts, the seconds with a point or a comma, the hemisphere a sign **or** a letter
  (exactly one of the two; ``12:29:43`` alone is a failure), minutes and seconds
  below 60, within +-90 or +-180 degrees; a coordinate with marks or blanks is a
  failure for the ``_dp`` formats and one with colons is a failure for ``dms_lat`` and
  ``dms_lon``. The value is not
  rounded: ``(deg * 3600 + min * 60 + sec) / 3600``, one division of an exact sum of
  seconds (``23°32'51"S`` is exactly -23.5475), in this order, in both engines.
* ``bool``: the values of ``verdadeiro``/``falso`` (case-insensitive).
* sentinels: for every type but ``string`` the text is trimmed first; empty text
  and the declared ``sentinelas`` (exact match) become null. A ``string`` column
  is not trimmed: only empty text and the sentinels become null.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, cast

import polars as pl

from quantilica.analytics import contrato_dominio
from quantilica.analytics.lake_nomes import RESERVADOS, normalizar_nome
from quantilica.analytics.schema import (
    CODE_CLEANINGS,
    SPACE_THOUSANDS,
    DataContract,
    Field,
    fold_name,
    formatos_de,
    parse_type,
)

__all__ = [
    "Conformed",
    "Match",
    "TiposError",
    "cast_report",
    "check_failures",
    "check_reserved_dtype",
    "conform_polars",
    "match_columns",
    "polars_clean",
    "polars_parse",
    "reserved_field",
    "reserved_key",
    "sql_clean",
    "sql_parse",
    "sql_type",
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
        reserved: ``(source name, reserved name)`` of the source columns that are
            the engine's own (:data:`quantilica.analytics.lake_nomes.RESERVADOS`:
            ``geom_wkb``, ``bbox_*``, ``_origem``...), recognised ignoring case and
            punctuation (``GEOM_WKB``, ``Geom WKB``). They are neither declared nor
            extras: they pass through after the contract's columns, in the source
            order, under the reserved name, and their type is checked
            (:func:`reserved_field`, :func:`check_reserved_dtype`).
        contract: The contract of ``match_columns`` with its annual series
            resolved (:meth:`DataContract.resolve`): look the fields up in it.
    """

    pairs: list[tuple[str | None, Field]]
    extras: list[tuple[str, str]] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    reserved: list[tuple[str, str]] = field(default_factory=list)
    contract: DataContract = field(kw_only=True)


def reserved_key(source: str) -> str | None:
    """The reserved name a source column stands for, ignoring case and punctuation.

    ``GEOM_WKB``, ``Geom WKB`` and ``Bbox_MinX`` are ``geom_wkb`` and ``bbox_minx``;
    ``_ORIGEM`` is ``_origem``. ``None``: an ordinary column.
    """
    low = source.lower()
    if low in RESERVADOS:
        return low
    named = normalizar_nome(source)
    return named if named in RESERVADOS else None


_BINARY_RESERVED = ("geom_wkb", "geom_wkb_original")


def reserved_field(name: str) -> Field | None:
    """The field that reads a reserved column: ``float64`` for ``bbox_*``, or ``None``.

    The other reserved columns need no parser: ``geom_wkb`` and ``geom_wkb_original``
    are binary, ``geom_status`` and ``_origem`` are text. A ``bbox_*`` from text is
    read as ``float64`` with the point as decimal separator and the contract's
    ``max_invalid_frac``.
    """
    if RESERVADOS.get(name) != "float64":
        return None
    return Field(name, pl.Float64, tipo="float64", separador_decimal=".")


def check_reserved_dtype(name: str, source: str, dtype: Any) -> None:
    """Refuse a reserved column whose Polars type cannot be what the lake stores.

    ``geom_wkb``/``geom_wkb_original`` must be binary (a text column is a WKB nobody
    decoded); ``bbox_*`` numeric or text (it becomes ``float64``); ``geom_status``
    and ``_origem`` anything that has a text form (not binary, list or struct).

    Raises:
        TiposError: The type is impossible for that column.
    """
    kind = RESERVADOS[name]
    if kind == "binary":
        if dtype not in (pl.Binary, pl.Null):
            raise TiposError(
                f"{name} precisa ser binário; o conversor deve decodificar o WKB "
                f"antes (a coluna {source!r} da fonte é {dtype})"
            )
    elif kind == "float64":
        if not (dtype.is_numeric() or dtype in (pl.String, pl.Null)):
            raise TiposError(
                f"{name} precisa ser numérico ou texto com ponto decimal "
                f"(float64); a coluna {source!r} da fonte é {dtype}"
            )
    elif dtype in (pl.Binary, pl.Object) or dtype.is_nested():
        raise TiposError(
            f"{name} precisa ser texto; a coluna {source!r} da fonte é {dtype}"
        )


def _pick_candidate(
    contract: DataContract,
    source: str,
    candidates: list[tuple[Field, list[str]]],
) -> Field:
    """Choose among columns whose synonyms fold to the same key as ``source``.

    The exact name (punctuation and case kept) wins, then the name that differs
    only in case. A header that matches none exactly (``Q-6-7`` for ``Q67`` and
    ``Q6_7``) is ambiguous: an error that lists the candidates.
    """
    for same in (
        lambda s: s == source,
        lambda s: s.casefold() == source.casefold(),
    ):
        hits = [f for f, names in candidates if any(same(n) for n in names)]
        if len(hits) == 1:
            return hits[0]
    listed = "; ".join(
        f"{f.name!r} (declara {', '.join(repr(n) for n in names)})"
        for f, names in candidates
    )
    raise TiposError(
        f"o cabeçalho {source!r} da fonte casa, ignorando a pontuação, com mais de "
        f"uma coluna do contrato {contract.dataset_id!r}: {listed}; escreva o nome "
        "exato de uma delas"
    )


def match_columns(
    contract: DataContract,
    source_names: Sequence[str],
    *,
    partition_keys: Collection[str] = (),
) -> Match:
    """Pair the source columns with the contract.

    Raises:
        TiposError: A source column is not declared (``colunas_extras="erro"``),
            two source columns match one contract column, a source column matches,
            ignoring punctuation, the synonyms of more than one contract column
            without being the exact name of one of them, or a column declared
            ``obrigatoria`` is absent. A reserved column (``Match.reserved``) is
            never an error.

    The match ignores case, accents, spaces and punctuation, except when two
    columns declare synonyms that differ only in punctuation or accents (``Q67`` and
    ``Q6_7``): then the exact name wins, then the name that differs only in case.
    """
    contract = contract.resolve(source_names, error=TiposError)
    # A synonym declared in ``nome_na_fonte`` outranks the own name of another column
    # (``CNPJ`` is the declared name of ``cnpj_basico`` even if ``cnpj`` exists);
    # ``check_definition`` rules out two columns claiming the same own name or two
    # synonyms that differ only in case. Synonyms that differ only in punctuation
    # (``Q67``, ``Q6_7``) are told apart by :func:`_pick_candidate`.
    declared: dict[str, dict[str, tuple[Field, list[str]]]] = {}
    own: dict[str, dict[str, tuple[Field, list[str]]]] = {}
    for f in contract.fields:
        for name in f.nome_na_fonte:
            claim = declared.setdefault(fold_name(name), {})
            claim.setdefault(f.name, (f, []))[1].append(name)
    for f in contract.fields:
        claim = own.setdefault(fold_name(f.name), {})
        claim.setdefault(f.name, (f, []))[1].append(f.name)

    def lookup(source: str) -> Field | None:
        key = fold_name(source)
        found_by = declared.get(key) or own.get(key)
        if not found_by:
            return None
        if len(found_by) == 1:
            return next(iter(found_by.values()))[0]
        return _pick_candidate(contract, source, list(found_by.values()))

    found: dict[str, str] = {}  # contract name -> source name
    extras: list[str] = []
    reserved: list[tuple[str, str]] = []
    for source in source_names:
        f = lookup(source)
        if f is None:
            # A reserved column is the engine's own (geometry, bbox, origin): the
            # contract does not declare it and it is never converted to text.
            key = reserved_key(source)
            if key is None:
                extras.append(source)
                continue
            if clash := next((s for s, k in reserved if k == key), None):
                raise TiposError(
                    f"as colunas {clash!r} e {source!r} da fonte são a mesma coluna "
                    f"reservada {key!r}"
                )
            reserved.append((source, key))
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
    taken = {f.name for f in contract.fields} | set(RESERVADOS)
    out: list[tuple[str, str]] = []
    for source in extras:
        base = normalizar_nome(source)
        name, n = base, 1
        while name in taken:
            n += 1
            suffix = f"_{n}"
            name = base[: 63 - len(suffix)] + suffix
        taken.add(name)
        out.append((source, name))
    return Match(pairs, out, missing, reserved, contract=contract)


# --- shared rules ------------------------------------------------------------------

_Op = tuple[str, str, str]  # ("lit" | "rx" | "rxg", old/pattern, new)
# (regex, operations applied to the text); ``None`` operations mean "fail".
_Rules = list[tuple[str, tuple[_Op, ...] | None]]

_SIGN = "[+-]?"
_LEAD = "[1-9][0-9]{0,2}"  # first group of a number with thousands separators
_RX_A = rf"^{_SIGN}({_LEAD}(\.[0-9]{{3}})+|[0-9]+),[0-9]+$"
_RX_B = rf"^{_SIGN}{_LEAD}(,[0-9]{{3}})+\.[0-9]+$"
_RX_C1 = rf"^{_SIGN}{_LEAD}(\.[0-9]{{3}}){{2,}}$"
_RX_C2 = rf"^{_SIGN}{_LEAD}(,[0-9]{{3}}){{2,}}$"
_RX_D = rf"^{_SIGN}([0-9]+(\.[0-9]+)?|\.[0-9]+)$"
_RX_DE = rf"^{_SIGN}([0-9]+(\.[0-9]+)?|\.[0-9]+)([eE][+-]?[0-9]+)?$"
# One separator and exactly three digits after it (``1,000``, ``15.000``, ``1.234``):
# thousands or decimals? Without ``separador_decimal`` the answer is "unknown", which
# is a failure, never a guess. ``0.123`` is not ambiguous (a thousand cannot start
# with 0).
_RX_AMBIGUOUS = rf"^{_SIGN}{_LEAD}[.,][0-9]{{3}}$"
MICRO_HINT = (
    "o instante tem precisão de microssegundos: uma fração com mais de 6 dígitos só "
    "vale quando os dígitos além do 6º são zeros"
)
AMBIGUOUS_HINT = (
    "valores como 1,000 ou 15.000 são ambíguos (milhar ou decimal): declare "
    "separador_decimal na coluna"
)
# ``separador_milhar = "espaco"``: a space, a no-break space or a narrow no-break space
# between groups of three digits (``2 154,00``), dropped wherever it stands (the
# validity regexes only let it stand between such groups).
_SP = "[ \u00a0\u202f]"
_DROP_SPACE = ("rxg", _SP, "")
_DROP_DOT = ("lit", ".", "")
_DROP_COMMA = ("lit", ",", "")
_COMMA_TO_DOT = ("lit", ",", ".")
# A decimal with no integer part (``,64``, ``-,5``): a thousands group cannot start
# with a separator, so it is never ambiguous.
_RX_LEAD_COMMA = rf"^{_SIGN},[0-9]+$"
# Scientific notation with a comma as decimal separator (``2,99E-2``, ``1,5e3``).
_RX_COMMA_EXP = rf"^{_SIGN}([0-9]+(,[0-9]+)?|,[0-9]+)[eE][+-]?[0-9]+$"


def _space_rules(sep: str | None) -> _Rules:
    """``2 154``, ``2 154,00``: groups of three digits apart by a space.

    The decimals follow the separator of the column (either, if it declares none or
    ``"ambos"``); nothing else is thousands here, so ``1 234.567,8`` is a failure.
    """
    frac = {",": ",[0-9]+", ".": r"\.[0-9]+"}.get(sep or "", r"[.,][0-9]+")
    rx = rf"^{_SIGN}{_LEAD}({_SP}[0-9]{{3}})+({frac})?$"
    return [(rx, (_DROP_SPACE, _COMMA_TO_DOT))]


def _number_rules(sep: str | None, *, exponent: bool, milhar: bool = False) -> _Rules:
    """Normalisation of a decimal number to ``[+-]digits[.digits]``."""
    plain = _RX_DE if exponent else _RX_D
    spaced = _space_rules(sep) if milhar else []
    comma: _Rules = [
        (_RX_A, (_DROP_DOT, _COMMA_TO_DOT)),
        (_RX_LEAD_COMMA, (_COMMA_TO_DOT,)),
    ]
    if exponent:
        comma.append((_RX_COMMA_EXP, (_COMMA_TO_DOT,)))
    dot: _Rules = [(_RX_B, (_DROP_COMMA,))]
    if sep == "ambos":
        # Explicit choice of the contract: one separator, comma or point, and never a
        # thousands separator (``1,000`` is 1.0, ``1.234`` is 1.234).
        return [
            *spaced,
            (rf"^{_SIGN}([0-9]+)?,[0-9]+$", (_COMMA_TO_DOT,)),
            *([(_RX_COMMA_EXP, (_COMMA_TO_DOT,))] if exponent else []),
            (plain, ()),
        ]
    if sep == ",":
        thousands = rf"^{_SIGN}{_LEAD}(\.[0-9]{{3}})+$"
        return [
            *spaced,
            *comma,
            (thousands, (_DROP_DOT,)),
            (rf"^{_SIGN}[0-9]+$", ()),
        ]
    if sep == ".":
        thousands = rf"^{_SIGN}{_LEAD}(,[0-9]{{3}})+$"
        return [*spaced, *dot, (thousands, (_DROP_COMMA,)), (plain, ())]
    return [
        (_RX_AMBIGUOUS, None),
        *spaced,
        *comma,
        *dot,
        (_RX_C1, (_DROP_DOT,)),
        (_RX_C2, (_DROP_COMMA,)),
        (plain, ()),
    ]


def _integer_rules(sep: str | None, *, milhar: bool = False) -> _Rules:
    """Normalisation of an integer to ``[+-]digits``."""
    rules: _Rules = []
    if sep is None:
        rules.append((_RX_AMBIGUOUS, None))
    # With a declared separator the fraction is not ambiguous (``1,000`` with "," is
    # 1): any run of zeros is dropped. Automatic mode takes one or two zeros only.
    zeros = "{1,2}" if sep is None else "+"
    rules.append((rf"^{_SIGN}[0-9]+$", ()))
    if sep in (None, ","):
        rules.append((rf"^{_SIGN}{_LEAD}(\.[0-9]{{3}})+$", (_DROP_DOT,)))
        rules.append((rf"^{_SIGN}[0-9]+,0{zeros}$", (("rx", ",0+$", ""),)))
    if sep in (None, "."):
        rules.append((rf"^{_SIGN}{_LEAD}(,[0-9]{{3}})+$", (_DROP_COMMA,)))
        rules.append((rf"^{_SIGN}[0-9]+\.0{zeros}$", (("rx", r"\.0+$", ""),)))
    if milhar:
        grouped = rf"^{_SIGN}{_LEAD}({_SP}[0-9]{{3}})+"
        rules.append((grouped + "$", (_DROP_SPACE,)))
        if sep in (None, ","):
            zero = (("rx", ",0+$", ""),)
            rules.append((grouped + f",0{zeros}$", (_DROP_SPACE, *zero)))
        if sep in (None, "."):
            zero = (("rx", r"\.0+$", ""),)
            rules.append((grouped + rf"\.0{zeros}$", (_DROP_SPACE, *zero)))
    return rules


def _rules_for(f: Field) -> _Rules:
    tipo = f.tipo or ""
    milhar = f.separador_milhar == SPACE_THOUSANDS
    if tipo in ("int32", "int64"):
        return _integer_rules(f.separador_decimal, milhar=milhar)
    return _number_rules(f.separador_decimal, exponent=tipo == "float64", milhar=milhar)


_EXP_MAX = 60  # larger exponents never fit a decimal(p<=38,s): failure


def _exp_guard(sep: str | None) -> str:
    """Regex of a decimal in scientific notation, with the separator of the column."""
    sc = {",": ",", ".": r"\."}.get(sep or "", r"[.,]")
    return rf"^{_SIGN}([0-9]+({sc}[0-9]+)?|{sc}[0-9]+)[eE][+-]?[0-9]+$"


# sign, integer digits, fractional digits, exponent (guarded by ``_exp_guard``).
_EXP_PARTS = r"^([+-]?)([0-9]*)(?:[.,]([0-9]*))?[eE]([+-]?[0-9]+)$"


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
# The whole word must be a month: full name (Portuguese or English) or a 3-letter
# abbreviation (``sept`` also). ``Outros``, ``Marketing`` and ``Junh`` are not months.
_MONTH_WORDS = (
    "janeiro|fevereiro|mar[cç]o|abril|maio|junho|julho|agosto|setembro|outubro"
    "|novembro|dezembro|january|february|march|april|june|july|august|september"
    "|october|november|december|sept|" + "|".join(_MONTHS)
)
_YEAR = "[1-9][0-9]{3}"  # 1000 to 9999
# midnight, an optional zero fraction (a bare final point too: ``00:00:00.``) and an
# optional ``Z`` or ``+-HH[:MM]`` offset
_ZERO_TIME = r"00:00:00(?:\.0*)? *(?:Z|[+-](?:0[0-9]|1[0-4]):?(?:[0-5][0-9])?)?"
# (regex, (year group, month group, day group)); None = fixed.
_DATE_RX: dict[str, tuple[str, tuple[int, int, int | None]]] = {
    "dmy": (rf"^([0-9]{{1,2}})[/.-]([0-9]{{1,2}})[/.-]({_YEAR})$", (3, 2, 1)),
    "ymd": (rf"^({_YEAR})[/.-]([0-9]{{1,2}})[/.-]([0-9]{{1,2}})$", (1, 2, 3)),
    "ymd8": (rf"^({_YEAR})([0-9]{{2}})([0-9]{{2}})$", (1, 2, 3)),
    "aaaamm": (rf"^({_YEAR})[/.-]?([0-9]{{2}})$", (1, 2, None)),
    "mmaaaa": (rf"^([0-9]{{2}})[/.-]({_YEAR})$", (2, 1, None)),
    # A date whose time is zero (and only then): a non-zero time is a failure.
    # The time may carry ``Z`` or an offset (``-03:00``): the date is the local part
    # as written, and the offset is accepted only after a time.
    "ymd_zero": (
        rf"^({_YEAR})-([0-9]{{1,2}})-([0-9]{{1,2}})(?:[T ]{_ZERO_TIME})?$",
        (1, 2, 3),
    ),
    "dmy_zero": (
        rf"^([0-9]{{1,2}})/([0-9]{{1,2}})/({_YEAR})(?:[T ]{_ZERO_TIME})?$",
        (3, 2, 1),
    ),
    "mmm-aaaa": (rf"(?i)^({_MONTH_WORDS})[/. -]+({_YEAR})$", (2, 1, None)),
    # Eight digits with no separator, day first (``31122021``). Day and month are
    # checked by the date cast (``31022021`` and ``00012021`` are failures).
    "ddmmaaaa": (rf"^([0-9]{{2}})([0-9]{{2}})({_YEAR})$", (3, 2, 1)),
    # The same with the leading zero of the day lost (``1122021``, seven digits):
    # only a one-digit day, and only a year in 19xx or 20xx. Seven digits can also be
    # a ``ddmmaaaa`` that lost its last digit (``3112202``, read as 03/11/2202): a
    # year outside the two centuries is what tells them apart, so that value is a
    # failure. A truncated one that still ends in 19xx or 20xx (``3112019``) cannot
    # be told from a real date; the format is for a column known to have lost the
    # zero of the day.
    "dmmaaaa": (r"^([0-9])([0-9]{2})((?:19|20)[0-9]{2})$", (3, 2, 1)),
}
# SAS ``DATE9``/``DATETIME``: day, three-letter month (Portuguese or English, any
# case) and four-digit year, with no separator (``15JAN2020``).
_SAS_MONTHS = "|".join(_MONTHS)
_SAS_DATE = rf"(?i)^([0-9]{{1,2}})({_SAS_MONTHS})({_YEAR})"
# ``02JUN21``: the same with a two-digit year (the pivot is the column's).
_SAS_DATE2 = rf"(?i)^([0-9]{{1,2}})({_SAS_MONTHS})([0-9]{{2}})"
_DATE_RX["sas_zero"] = (_SAS_DATE + r"(?::00:00:00(?:\.0+)?)?$", (3, 2, 1))
# ``01/mar/12``: two-digit year, pivot 50 (00-49 -> 2000-2049, 50-99 -> 1950-1999).
_DATE_RX["dmy_mmm2"] = (
    rf"(?i)^([0-9]{{1,2}})[/-]({_SAS_MONTHS})[/-]([0-9]{{2}})$",
    (3, 2, 1),
)
# ``01/03/12``: two-digit year too, but the pivot is the column's (``pivo_ano``).
_DATE_RX["dmy2"] = (
    r"^([0-9]{1,2})[/.-]([0-9]{1,2})[/.-]([0-9]{2})$",
    (3, 2, 1),
)
# ``14-Dez-2007``, ``14/dez/2007``: the same month words, the year has four digits.
_DATE_RX["dmy_mmm4"] = (
    rf"(?i)^([0-9]{{1,2}})[/-]({_SAS_MONTHS})[/-]({_YEAR})$",
    (3, 2, 1),
)
# ``211226``: exactly six digits, day, month and a two-digit year (the pivot is the
# column's). The five-digit ``10405`` is not this format: the zero that was lost could
# be the day's (01/04/05) or the month's (10/4/05), so it is a failure.
_DATE_RX["ddmmaa"] = (r"^([0-9]{2})([0-9]{2})([0-9]{2})$", (3, 2, 1))
# ``10405``: the ``ddmmaa`` that lost the zero of a one-digit day (01/04/05). Opt-in
# (``formato = ["ddmmaa", "dmmaa"]``), for a column known to have lost that zero.
_DATE_RX["dmmaa"] = (r"^([0-9])([0-9]{2})([0-9]{2})$", (3, 2, 1))
# ``240131``: AAMMDD, six digits, two-digit year (the pivot is the column's).
_DATE_RX["aammdd"] = (
    r"^([0-9]{2})([0-9]{2})([0-9]{2})$",
    (1, 2, 3),
)
# ``2401``: AAMM (competence), four digits, two-digit year, day 1.
_DATE_RX["aamm"] = (r"^([0-9]{2})([0-9]{2})$", (1, 2, None))
# Seven digits, two-digit day and the month that lost its zero (``1092014`` is
# 10/9/2014); the counterpart of ``dmmaaaa``. The same seven digits can be day 1 and
# month 09 (``dmmaaaa``): the format says which loss the column has, never both.
_DATE_RX["ddmaaaa"] = (r"^([0-9]{2})([0-9])((?:19|20)[0-9]{2})$", (3, 2, 1))
# ``9/21/2014``: month first, then day, then the four-digit year.
_DATE_RX["mdy"] = (rf"^([0-9]{{1,2}})[/.-]([0-9]{{1,2}})[/.-]({_YEAR})$", (3, 1, 2))
_YEAR_PIVOT = "50"  # default pivot of the formats that never asked for one
# Formats whose year has two digits (the pivot decides the century), for dates and
# for instants.
_YEAR2_DATE = ("dmy_mmm2", "dmy2", "ddmmaa", "dmmaa", "aammdd", "aamm")
_YEAR2_TS = ("dmy_mmm2_opt", "sas2")


def _pivot(f: Field) -> str:
    """``pivo_ano`` of the column as two digits (``"50"`` by default)."""
    return f"{f.pivo_ano:02d}" if f.pivo_ano is not None else _YEAR_PIVOT


_DMY_MMM2_DATE = rf"(?i)^([0-9]{{1,2}})[/-]({_SAS_MONTHS})[/-]([0-9]{{2}})"
_SERIAL_RX = r"^[0-9]+([.,][0-9]+)?$"
_SERIAL_MAX = 2958465  # 9999-12-31

_HOUR = "([01]?[0-9]|2[0-3])"
_TS_TIME_BODY = (
    rf"{_HOUR}:([0-5][0-9])(?::([0-5][0-9])(?:[.,]([0-9]{{1,6}})0{{0,3}})?)?"
    r"(?: *(Z)| *([+-])(0[0-9]|1[0-4]):?([0-5][0-9])?)?"
)
_TS_TIME = _TS_TIME_BODY + "$"
# DuckDB's regexp_extract takes at most 9 groups, so the pieces are read apart:
# the date at the start, the time after the separator, the offset at the end.
_TS_DATE_X = {
    "dmy_hms_hifen": rf"^([0-9]{{1,2}})-([0-9]{{1,2}})-({_YEAR})",
    "dmy_opt_hms_hifen": rf"^([0-9]{{1,2}})-([0-9]{{1,2}})-({_YEAR})",
    "dmy_mmm2_opt": _DMY_MMM2_DATE,
    "sas": _SAS_DATE,
    "sas2": _SAS_DATE2,
    "sas_opt": _SAS_DATE,
    "ymd_opt_hms": rf"^({_YEAR})-([0-9]{{1,2}})-([0-9]{{1,2}})",
    "dmy_opt_hms": rf"^([0-9]{{1,2}})/([0-9]{{1,2}})/({_YEAR})",
    "iso": rf"^({_YEAR})-([0-9]{{1,2}})-([0-9]{{1,2}})",
    "dmy_hms": rf"^([0-9]{{1,2}})/([0-9]{{1,2}})/({_YEAR})",
}
_TS_TIME_X = (
    rf"[T ]{_HOUR}:([0-5][0-9])(?::([0-5][0-9])(?:[.,]([0-9]{{1,6}})0{{0,3}})?)?"
)
_TS_TIME_X_SAS = rf":{_HOUR}:([0-5][0-9]):([0-5][0-9])(?:[.,]([0-9]{{1,6}})0{{0,3}})?"
_TS_OFF_X = r"(?: *(Z)| *([+-])(0[0-9]|1[0-4]):?([0-5][0-9])?)$"
_SAS_TIME = rf":{_HOUR}:([0-5][0-9]):([0-5][0-9])(?:[.,]([0-9]{{1,6}})0{{0,3}})?"
_TS_TIME_X_DMM2 = rf" {_HOUR}:([0-5][0-9]):([0-5][0-9])(?:[.,]([0-9]{{1,6}})0{{0,3}})?"
_TS_RX = {
    "dmy_hms_hifen": (
        rf"^([0-9]{{1,2}})-([0-9]{{1,2}})-({_YEAR})[T ]" + _TS_TIME,
        (3, 2, 1),
    ),
    "dmy_opt_hms_hifen": (
        rf"^([0-9]{{1,2}})-([0-9]{{1,2}})-({_YEAR})(?:[T ]{_TS_TIME_BODY})?$",
        (3, 2, 1),
    ),
    "dmy_mmm2_opt": (
        _DMY_MMM2_DATE
        + rf"(?: {_HOUR}:([0-5][0-9]):([0-5][0-9])(?:[.,]([0-9]{{1,6}})0{{0,3}})?)?$",
        (3, 2, 1),
    ),
    "sas_opt": (_SAS_DATE + rf"(?:{_SAS_TIME})?$", (3, 2, 1)),
    "sas2": (_SAS_DATE2 + rf"{_SAS_TIME}$", (3, 2, 1)),
    "ymd_opt_hms": (
        rf"^({_YEAR})-([0-9]{{1,2}})-([0-9]{{1,2}})(?:[T ]{_TS_TIME_BODY})?$",
        (1, 2, 3),
    ),
    "dmy_opt_hms": (
        rf"^([0-9]{{1,2}})/([0-9]{{1,2}})/({_YEAR})(?:[T ]{_TS_TIME_BODY})?$",
        (3, 2, 1),
    ),
    "sas": (
        _SAS_DATE
        + rf":{_HOUR}:([0-5][0-9]):([0-5][0-9])(?:[.,]([0-9]{{1,6}})0{{0,3}})?$",
        (3, 2, 1),
    ),
    "iso": (rf"^({_YEAR})-([0-9]{{1,2}})-([0-9]{{1,2}})[T ]" + _TS_TIME, (1, 2, 3)),
    "dmy_hms": (
        rf"^([0-9]{{1,2}})/([0-9]{{1,2}})/({_YEAR})[T ]" + _TS_TIME,
        (3, 2, 1),
    ),
}


# Instant formats whose time is optional (a date alone is midnight).
_TS_OPTIONAL = (
    "sas_opt",
    "dmy_opt_hms",
    "ymd_opt_hms",
    "dmy_opt_hms_hifen",
    "dmy_mmm2_opt",
)
# Instant formats whose month is a word, and the one whose year has two digits.
_TS_WORD_MONTH = ("sas", "sas2", "sas_opt", "dmy_mmm2_opt")


# time of day (``time`` columns): groups hour, minute, second, fraction
_TIME_RX = {
    "hms": rf"^{_HOUR}:([0-5][0-9]):([0-5][0-9])(?:[.,]([0-9]{{1,6}})0{{0,3}})?$",
    "hm": rf"^{_HOUR}:([0-5][0-9])$",
    # no separator: exactly four digits ``HHMM`` (``0730``, ``1945``) or two ``HH``
    # (``13``, the hour on the dot); a lost leading zero (``730``) is a failure
    "hhmm": r"^([01][0-9]|2[0-3])([0-5][0-9])$",
    "hh": r"^([01][0-9]|2[0-3])$",
    # ``15h00``, ``7h30`` (one or two digits of hour, ``h`` in any case, exactly two
    # of minute) and ``13h`` (the hour on the dot); ``7h5`` and ``15h`` + ``60`` fail
    "hora_h": r"(?i)^([01]?[0-9]|2[0-3])h(?:([0-5][0-9]))?$",
}


# --- coordinates in degrees, minutes and seconds (``float64``, ``dms_lat``/``dms_lon``)

_BL = "[ \t\u00a0]"  # a blank inside a coordinate
_DEG_MARK = "[°º˚]"
_MIN_MARK = "['′’]"
_SEC_MARK = "(?:\"|″|”|''|′′|’’)"
_DMS_NEGATIVE = ("S", "W", "O")  # south, west (``O``: oeste)
_DMS_LETTERS = {"dms_lat": "NS", "dms_lon": "EWLO"}
_DMS_LIMIT = {"dms_lat": 90.0, "dms_lon": 180.0}
# ``dms_lat_dp`` / ``dms_lon_dp``: the same coordinate with colons (``-12:29:43,653``)
_DMS_COLONS = "_dp"
for _fmt in ("dms_lat", "dms_lon"):
    _DMS_LETTERS[_fmt + _DMS_COLONS] = _DMS_LETTERS[_fmt]
    _DMS_LIMIT[_fmt + _DMS_COLONS] = _DMS_LIMIT[_fmt]


def _dms_rx(fmt: str) -> str:
    """Regex of a coordinate in degrees, minutes and seconds.

    Groups: 1 sign, 2 hemisphere letter before the degrees, 3 degrees (1 to 3
    digits), 4 minutes (1 or 2 digits), 5 seconds (1 or 2 digits and an optional
    fraction with a point or a comma), 6 and 7 hemisphere letter after the seconds
    (6: ``51"S``, 7: ``51S"``). Degrees and minutes need their mark or a blank, so
    the compact ``233251`` is never read; the quote of the seconds is optional and
    comes before or after the letter, never both. The ``_dp`` formats have colons
    instead (see :func:`_dms_after_groups`).
    """
    letter = f"([{_DMS_LETTERS[fmt]}])"
    if fmt.endswith(_DMS_COLONS):
        # ``-12:29:43,653``: colons between the three parts, no marks, so the letter of
        # the hemisphere can only come before the degrees or after the seconds
        # (group 6); there is no group 7. Sign or letter, exactly one of the two.
        return (
            rf"(?i)^([+-])?{_BL}*{letter}?{_BL}*([0-9]{{1,3}}):([0-9]{{1,2}}):"
            rf"([0-9]{{1,2}}(?:[.,][0-9]{{1,9}})?){_BL}*{letter}?{_BL}*$"
        )
    return (
        rf"(?i)^([+-])?{_BL}*{letter}?{_BL}*([0-9]{{1,3}})(?:{_DEG_MARK}{_BL}*|{_BL}+)"
        rf"([0-9]{{1,2}})(?:{_MIN_MARK}{_BL}*|{_BL}+)([0-9]{{1,2}}(?:[.,][0-9]{{1,9}})?)"
        rf"(?:{_BL}*{_SEC_MARK}{_BL}*{letter}?|{_BL}*{letter}{_BL}*(?:{_SEC_MARK})?)?"
        rf"{_BL}*$"
    )


def _dms_after_groups(fmt: str) -> tuple[int, ...]:
    """The groups of :func:`_dms_rx` that hold the letter after the seconds."""
    return (6,) if fmt.endswith(_DMS_COLONS) else (6, 7)


def _time_formats(fmt: str) -> list[str]:
    return ["hms", "hm"] if fmt == "hms_ou_hm" else [fmt]


def _ts_time_x(fmt: str) -> str:
    if fmt == "dmy_mmm2_opt":
        return _TS_TIME_X_DMM2
    return _TS_TIME_X_SAS if fmt in ("sas", "sas2", "sas_opt") else _TS_TIME_X


# formats whose month is a word
_WORD_MONTH = ("mmm-aaaa", "sas_zero", "dmy_mmm2", "dmy_mmm4")


def _date_formats(fmt: str) -> list[str]:
    return ["ymd", "ymd8"] if fmt == "ymd" else [fmt]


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
    exprs = [
        _sql_in_range(f, _sql_timestamp_one(f, fmt, c)) for fmt in formatos_de(f)
    ]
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
    exprs = [
        _pl_in_range(f, _pl_date_one(fmt, c, _pivot(f))) for fmt in formatos_de(f)
    ]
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
    exprs = [
        _pl_in_range(f, _pl_timestamp_one(f, fmt, c)) for fmt in formatos_de(f)
    ]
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


# --- failure limit -----------------------------------------------------------------


def _limit(contract: DataContract, f: Field) -> float:
    return (
        f.max_invalid_frac
        if f.max_invalid_frac is not None
        else contract.max_invalid_frac
    )


def check_failures(
    contract: DataContract,
    stats: Mapping[str, tuple[int, int]],
    examples: Callable[[str], list[str]],
    extra_fields: Mapping[str, Field] | None = None,
) -> dict[str, int]:
    """Apply ``max_invalid_frac``; the failures that remain are the ``cast_nulls``.

    Args:
        contract: The typed contract.
        stats: ``{column: (failures, values tried)}``; a value is *tried* when it
            is neither empty nor a sentinel.
        examples: ``examples(column)`` gives up to five failing values (only
            called for a column that goes over the limit).
        extra_fields: Fields of columns the contract does not declare (the
            reserved ``bbox_*``), held to the contract's ``max_invalid_frac``.

    Returns:
        ``{column: failures}`` of the columns with failures within the limit.

    Raises:
        TiposError: One or more columns are over their limit; the message lists
            each with its count and examples.
    """
    by_name = {**(extra_fields or {}), **{f.name: f for f in contract.fields}}
    over: list[str] = []
    kept: dict[str, int] = {}
    for name, (failures, tried) in stats.items():
        if not failures:
            continue
        f = by_name[name]
        limit = _limit(contract, f)
        if failures / max(tried, 1) > limit:
            sample = examples(name)[:EXAMPLES]
            micro = (
                f"; {MICRO_HINT}" if f.tipo in ("timestamp", "timestamp_utc") else ""
            )
            hint = micro or (
                f"; {AMBIGUOUS_HINT}"
                if f.separador_decimal is None
                and f.formato is None
                and (
                    f.tipo in ("int32", "int64", "float64")
                    or cast(str, f.tipo).startswith("decimal")
                )
                else ""
            )
            faixa = (
                f" ou ficam fora da faixa [{f.data_minima or '-'}, "
                f"{f.data_maxima or '-'}]"
                if f.data_minima is not None or f.data_maxima is not None
                else ""
            )
            over.append(
                f"{name} ({f.tipo}"
                + (f", {', '.join(formatos_de(f))}" if f.formato else "")
                + f"): {failures} de {tried} valores não convertem{faixa} "
                f"({failures / max(tried, 1):.4%} > {limit:.4%}); "
                f"exemplos: {sample}{hint}"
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


def cast_report(
    contract: DataContract,
    stats: Mapping[str, tuple[int, int]],
    extra_fields: Mapping[str, Field] | None = None,
) -> dict[str, dict[str, Any]]:
    """``{column: {"falhas", "tentados", "limite"}}`` of the columns with failures.

    The footer entry ``quantilica.cast_report``: the audit needs the denominator
    (the values tried, not the rows) and the limit the column was held to.
    """
    by_name = {**(extra_fields or {}), **{f.name: f for f in contract.fields}}
    return {
        name: {
            "falhas": int(failures),
            "tentados": int(tried),
            "limite": _limit(contract, by_name[name]),
        }
        for name, (failures, tried) in stats.items()
        if failures
    }


# --- Polars frames -----------------------------------------------------------------


@dataclass
class Conformed:
    """Result of :func:`conform_polars`.

    Attributes:
        data: The typed frame (same kind, eager or lazy, as the input), columns in
            contract order, then the kept extras, then the reserved columns
            (``geom_wkb``, ``bbox_*``, ``_origem``...) untouched, in source order.
        cast_nulls: ``{column: values that failed and became null}`` (only
            columns with failures, all within their limit).
        missing: Declared columns the source lacked (null of the contract type).
        cast_report: ``{column: {"falhas", "tentados", "limite"}}`` for the same
            columns (see :func:`cast_report`).
    """

    data: pl.DataFrame | pl.LazyFrame
    cast_nulls: dict[str, int]
    missing: list[str]
    cast_report: dict[str, dict[str, Any]] = field(default_factory=dict)


def _to_text(dtype: Any, col: pl.Expr) -> pl.Expr:
    return col if dtype == pl.String else col.cast(pl.String, strict=False)


@dataclass
class _Col:
    """One declared column of the contract found in the frame."""

    f: Field
    source: str
    direct: tuple[pl.Expr, pl.Expr] | None = None  # (value, failed) of a direct cast
    q: str = ""  # staged column with the clean text (text path)
    x: str = ""  # staged exponent expansion of a decimal that has one
    v: str = ""  # materialised typed column (eager text path)

    @property
    def name(self) -> str:
        return self.f.name

    @property
    def counted(self) -> bool:
        """Whether its failures are checked (a text column is not: it never fails)."""
        return (
            self.f.tipo != "string"
            or self.f.limpeza in CODE_CLEANINGS
            or self.direct is not None
        )

    @property
    def decimal(self) -> bool:
        return self.direct is None and isinstance(
            parse_type(self.f.tipo or ""), pl.Decimal
        )


def _patch_exponent(frame: pl.DataFrame, c: _Col) -> pl.DataFrame:
    """Parse the scientific-notation rows of a decimal column of an eager frame.

    ``frame`` already has the column parsed without that branch (null on those
    rows); only the rows that match are parsed with it, so the cost follows their
    number, and the result is put back in place.
    """
    guard = _exp_guard(c.f.separador_decimal)
    idx = frame.get_column(c.q).str.contains(guard).arg_true()
    if idx.len() == 0:
        return frame
    sub = pl.DataFrame({c.q: frame.get_column(c.q).gather(idx)})
    values = sub.select(polars_parse(c.f, pl.col(c.q)).alias(c.v)).to_series()
    return frame.with_columns(frame.get_column(c.v).scatter(idx, values))


_WIDE_EAGER_COLS = 256
_WIDE_BATCH = 128


def _prepare_eager_cols(
    schema: Mapping[str, Any],
    match: Match,
) -> tuple[list[_Col], dict[str, Field]]:
    cols: list[_Col] = []
    for source, f in match.pairs:
        if source is None:
            continue
        col = pl.col(source)
        src_type = schema[source]
        c = _Col(f, source, _direct_cast(f, src_type, col))
        if c.direct is None:
            c.q = f"__quantilica_q{len(cols)}"
            c.v = f"__quantilica_v{len(cols)}"
            c.x = f"__quantilica_x{len(cols)}"
        cols.append(c)
    extra_fields: dict[str, Field] = {}
    for source, name in match.reserved:
        check_reserved_dtype(name, source, schema[source])
        rf = reserved_field(name)
        if rf is None:
            continue
        extra_fields[name] = rf
        col = pl.col(source)
        c = _Col(rf, source, _direct_cast(rf, schema[source], col))
        if c.direct is None:
            c.q = f"__quantilica_q{len(cols)}"
            c.v = f"__quantilica_v{len(cols)}"
            c.x = f"__quantilica_x{len(cols)}"
        cols.append(c)
    return cols, extra_fields


def _conform_polars_eager_stats(
    data: pl.DataFrame,
    contract: DataContract,
    *,
    partition_keys: Collection[str] = (),
) -> tuple[
    pl.DataFrame,
    dict[str, tuple[int, int]],
    dict[str, list[str]],
    list[str],
    dict[str, Field],
]:
    """Conform an eager ``DataFrame`` in column batches without checking limits yet.

    Returns ``(conformed_df, stats, saved_examples, missing, extra_fields)`` so
    streaming batch callers can aggregate failures globally before calling
    :func:`check_failures`.
    """
    schema = data.schema
    match = match_columns(contract, schema.names(), partition_keys=partition_keys)
    cols, extra_fields = _prepare_eager_cols(schema, match)
    return _conform_cols_batched(data, contract, match, cols, extra_fields)


def _conform_cols_batched(
    data: pl.DataFrame,
    contract: DataContract,
    match: Match,
    cols: list[_Col],
    extra_fields: dict[str, Field],
) -> tuple[
    pl.DataFrame,
    dict[str, tuple[int, int]],
    dict[str, list[str]],
    list[str],
    dict[str, Field],
]:
    """Run batched eager conformation and collect raw stats/examples per column."""
    import gc

    schema = data.schema
    stats: dict[str, tuple[int, int]] = {}
    saved_examples: dict[str, list[str]] = {}
    out_series: dict[str, pl.Series] = {}

    for start in range(0, len(cols), _WIDE_BATCH):
        batch = cols[start : start + _WIDE_BATCH]
        sub: pl.DataFrame | pl.LazyFrame = data.select([c.source for c in batch])
        stage: list[pl.Expr] = []
        for c in batch:
            if c.direct is None:
                text = _to_text(schema[c.source], pl.col(c.source))
                stage.append(polars_clean(c.f, text).alias(c.q))
        staged = sub.with_columns(stage) if stage else sub
        exp_on: set[str] = set()
        counted = [c for c in batch if c.counted]
        mat = False
        frame: pl.DataFrame = cast(pl.DataFrame, staged)
        try:
            for _ in range(2):
                if not mat and any(c.direct is None for c in counted):
                    parsed = [
                        polars_parse(c.f, pl.col(c.q), exponent=False).alias(c.v)
                        for c in batch
                        if c.direct is None
                        and (c.f.tipo != "string" or c.f.limpeza in CODE_CLEANINGS)
                    ]
                    if parsed:
                        frame = cast(pl.DataFrame, staged).with_columns(parsed)
                    mat = True
                probes: list[pl.Expr] = []
                for c in counted:
                    val_expr = (
                        c.direct[0]
                        if c.direct is not None
                        else pl.col(c.q)
                        if (c.f.tipo == "string" and c.f.limpeza not in CODE_CLEANINGS)
                        else pl.col(c.v)
                    )
                    fail_expr = (
                        c.direct[1]
                        if c.direct is not None
                        else pl.col(c.q).is_not_null() & val_expr.is_null()
                    )
                    tried_expr = (
                        pl.col(c.source) if c.direct is not None else pl.col(c.q)
                    ).is_not_null()
                    probes.append(fail_expr.sum().alias(f"f:{c.name}"))
                    probes.append(tried_expr.sum().alias(f"t:{c.name}"))
                for c in counted:
                    if c.decimal and c.name not in exp_on:
                        guard = _exp_guard(c.f.separador_decimal)
                        probes.append(
                            pl.col(c.q).str.contains(guard).sum().alias(f"e:{c.name}")
                        )
                if not probes:
                    break
                row = frame.select(probes).row(0, named=True)
                found = {c.name for c in counted if row.get(f"e:{c.name}")}
                if not found:
                    for c in counted:
                        stats[c.name] = (
                            int(row[f"f:{c.name}"] or 0),
                            int(row[f"t:{c.name}"] or 0),
                        )
                    break
                exp_on |= found
                for c in counted:
                    if c.name in found:
                        frame = _patch_exponent(frame, c)
            for c in counted:
                if stats.get(c.name, (0, 0))[0] > 0:
                    val_expr = (
                        c.direct[0]
                        if c.direct is not None
                        else pl.col(c.q)
                        if (c.f.tipo == "string" and c.f.limpeza not in CODE_CLEANINGS)
                        else pl.col(c.v)
                    )
                    fail_expr = (
                        c.direct[1]
                        if c.direct is not None
                        else pl.col(c.q).is_not_null() & val_expr.is_null()
                    )
                    bad = frame.filter(fail_expr).select(
                        pl.col(c.source).cast(pl.String, strict=False).alias("v")
                    )
                    saved_examples[c.name] = (
                        bad.unique(maintain_order=True).head(EXAMPLES)["v"].to_list()
                    )
            select_exprs: list[pl.Expr] = []
            for c in batch:
                val_expr = (
                    c.direct[0]
                    if c.direct is not None
                    else pl.col(c.q)
                    if (c.f.tipo == "string" and c.f.limpeza not in CODE_CLEANINGS)
                    else pl.col(c.v)
                    if mat
                    else polars_parse(c.f, pl.col(c.q), exponent=False)
                )
                select_exprs.append(val_expr.alias(c.name))
            batch_out = frame.select(select_exprs)
            for s in batch_out.get_columns():
                out_series[s.name] = s
        except pl.exceptions.PolarsError as exc:
            raise TiposError(
                f"o contrato {contract.dataset_id!r}: a conversão das colunas falhou "
                f"({exc})"
            ) from exc
        finally:
            del sub, staged, frame

    gc.collect()
    ordered: list[pl.Series] = []
    for source, f in match.pairs:
        if source is None:
            continue
        ordered.append(out_series[f.name])
    for source, out in match.extras:
        ordered.append(data.get_column(source).cast(pl.String).alias(out))
    for source, name in match.reserved:
        if name in extra_fields:
            ordered.append(out_series[name])
        elif RESERVADOS[name] == "string" and schema[source] not in (
            pl.String,
            pl.Null,
        ):
            ordered.append(data.get_column(source).cast(pl.String).alias(name))
        else:
            ordered.append(data.get_column(source).alias(name))
    if not ordered:
        raise TiposError(
            f"o contrato {contract.dataset_id!r}: nenhuma coluna da fonte restou "
            "para gravar"
        )
    return pl.DataFrame(ordered), stats, saved_examples, match.missing, extra_fields


def _conform_polars_wide_eager(
    data: pl.DataFrame,
    contract: DataContract,
    match: Match,
    cols: list[_Col],
    extra_fields: dict[str, Field],
) -> Conformed:
    """Conform a wide eager ``DataFrame`` in column batches to bound peak RAM."""
    result, stats, saved_examples, missing, extra_fields = _conform_cols_batched(
        data, contract, match, cols, extra_fields
    )
    cast_nulls = (
        check_failures(
            match.contract,
            stats,
            lambda name: saved_examples.get(name, []),
            extra_fields,
        )
        if stats
        else {}
    )
    report = (
        {
            k: v
            for k, v in cast_report(match.contract, stats, extra_fields).items()
            if k in cast_nulls
        }
        if stats
        else {}
    )
    return Conformed(result, cast_nulls, missing, report)


def conform_polars(
    data: pl.DataFrame | pl.LazyFrame,
    contract: DataContract,
    *,
    partition_keys: Collection[str] = (),
) -> Conformed:
    """Rename and cast a Polars frame to a typed contract.

    ``String`` columns go through the parsers of this module (the same rules as the
    DuckDB path). A column that already has a non-``String`` dtype is cast directly
    when it is numeric, a date/datetime or a bool matching the target, and read
    through its text otherwise. A value that does not survive the direct cast
    counts as a failure: ``1.5`` into an integer column, a float that does not
    round-trip through ``decimal(p,s)`` or does not fit it, ``inf``/``nan``, a
    datetime with a time of day into a ``date``, sub-microsecond digits, a datetime
    with a zone into a ``timestamp`` (declare ``timestamp_utc``) and a float into a
    ``string`` (a code that arrived as ``1.0`` is not text). The failures are checked
    against ``max_invalid_frac``: for a ``LazyFrame`` that is one more evaluation of
    the plan (streaming), before anything is written.

    Cost: the clean text of each column is computed once and kept (a staged
    column), so no parser repeats it. A ``DataFrame`` is parsed once and the
    failures are counted on the result. A ``decimal(p,s)`` column is parsed without
    the scientific-notation branch (the costliest one) unless the same pass that
    counts the failures finds a value in that notation, which is then parsed again
    with it.

    Raises:
        TiposError: A column breaks its limit, or the header does not match the
            contract (see :func:`match_columns`).
    """
    lazy = isinstance(data, pl.LazyFrame)
    schema = data.collect_schema() if lazy else data.schema
    match = match_columns(contract, schema.names(), partition_keys=partition_keys)
    cols: list[_Col] = []
    stage: list[pl.Expr] = []
    for source, f in match.pairs:
        if source is None:
            continue
        col = pl.col(source)
        src_type = schema[source]
        c = _Col(f, source, _direct_cast(f, src_type, col))
        if c.direct is None:
            c.q = f"__quantilica_q{len(cols)}"
            c.v = f"__quantilica_v{len(cols)}"
            c.x = f"__quantilica_x{len(cols)}"
            stage.append(polars_clean(f, _to_text(src_type, col)).alias(c.q))
        cols.append(c)
    extra_fields: dict[str, Field] = {}
    for source, name in match.reserved:
        check_reserved_dtype(name, source, schema[source])
        rf = reserved_field(name)
        if rf is None:
            continue
        extra_fields[name] = rf
        col = pl.col(source)
        c = _Col(rf, source, _direct_cast(rf, schema[source], col))
        if c.direct is None:
            c.q = f"__quantilica_q{len(cols)}"
            c.v = f"__quantilica_v{len(cols)}"
            c.x = f"__quantilica_x{len(cols)}"
            stage.append(polars_clean(rf, _to_text(schema[source], col)).alias(c.q))
        cols.append(c)
    if not lazy and len(cols) >= _WIDE_EAGER_COLS:
        return _conform_polars_wide_eager(
            cast(pl.DataFrame, data), contract, match, cols, extra_fields
        )
    staged = data.with_columns(stage) if stage else data
    exp_on: set[str] = set()  # decimal columns parsed with the exponent branch

    def value_of(c: _Col, mat: bool) -> pl.Expr:
        if c.direct is not None:
            return c.direct[0]
        if c.f.tipo == "string" and c.f.limpeza not in CODE_CLEANINGS:
            return pl.col(c.q)
        if mat:
            return pl.col(c.v)
        return parse_text(c)

    def parse_text(c: _Col) -> pl.Expr:
        if c.name not in exp_on:
            return polars_parse(c.f, pl.col(c.q), exponent=False)
        if c.decimal:
            return _pl_decimal(c.f, pl.col(c.q), exponent=True, expanded=pl.col(c.x))
        return polars_parse(c.f, pl.col(c.q))

    def failed_of(c: _Col, mat: bool) -> pl.Expr:
        if c.direct is not None:
            return c.direct[1]
        return pl.col(c.q).is_not_null() & value_of(c, mat).is_null()

    def tried_of(c: _Col) -> pl.Expr:
        return (pl.col(c.source) if c.direct is not None else pl.col(c.q)).is_not_null()

    counted = [c for c in cols if c.counted]
    frame: pl.DataFrame | pl.LazyFrame = staged
    mat = False
    cast_nulls: dict[str, int] = {}
    report: dict[str, dict[str, Any]] = {}
    stats: dict[str, tuple[int, int]] = {}
    try:
        for _ in range(2):
            if (
                not lazy
                and not mat
                and any(c.counted for c in cols if c.direct is None)
            ):
                # eager: parse each column once; the counts and the result read it
                parsed = [
                    polars_parse(c.f, pl.col(c.q), exponent=False).alias(c.v)
                    for c in cols
                    if c.direct is None
                    and (c.f.tipo != "string" or c.f.limpeza in CODE_CLEANINGS)
                ]
                frame, mat = staged.with_columns(parsed), True
            probes: list[pl.Expr] = []
            for c in counted:
                probes.append(failed_of(c, mat).sum().alias(f"f:{c.name}"))
                probes.append(tried_of(c).sum().alias(f"t:{c.name}"))
            for c in counted:
                if c.decimal and c.name not in exp_on:
                    guard = _exp_guard(c.f.separador_decimal)
                    probes.append(
                        pl.col(c.q).str.contains(guard).sum().alias(f"e:{c.name}")
                    )
            if not probes:
                break
            row = _collect(frame.lazy().select(probes)).row(0, named=True)
            found = {c.name for c in counted if row.get(f"e:{c.name}")}
            if not found:
                stats = {
                    c.name: (int(row[f"f:{c.name}"] or 0), int(row[f"t:{c.name}"] or 0))
                    for c in counted
                }
                break
            exp_on |= found
            if mat:  # the exponent branch only on the rows that need it
                for c in counted:
                    if c.name in found:
                        frame = _patch_exponent(cast(pl.DataFrame, frame), c)
            if lazy:
                staged = staged.with_columns(
                    [
                        _pl_expand_exponent(pl.col(c.q)).alias(c.x)
                        for c in counted
                        if c.name in found
                    ]
                )
                frame = staged
    except pl.exceptions.PolarsError as exc:
        raise TiposError(
            f"o contrato {contract.dataset_id!r}: a conversão de colunas já "
            f"tipadas falhou ({exc})"
        ) from exc
    if stats:
        by_name = {c.name: c for c in counted}

        def examples(name: str) -> list[str]:
            c = by_name[name]
            raw = pl.col(c.source).cast(pl.String, strict=False)
            bad = frame.lazy().filter(failed_of(c, mat))
            out = _collect(
                bad.select(raw.alias("v")).unique(maintain_order=True).head(EXAMPLES)
            )
            return out["v"].to_list()

        cast_nulls = check_failures(match.contract, stats, examples, extra_fields)
        report = {
            k: v
            for k, v in cast_report(match.contract, stats, extra_fields).items()
            if k in cast_nulls
        }
    typed: list[pl.Expr] = []
    by_source = {c.f.name: c for c in cols}
    for source, f in match.pairs:
        if source is None:
            continue
        typed.append(value_of(by_source[f.name], mat).alias(f.name))
    for source, out in match.extras:
        typed.append(pl.col(source).cast(pl.String).alias(out))
    for source, name in match.reserved:
        if name in extra_fields:  # bbox_*: float64
            typed.append(value_of(by_source[name], mat).alias(name))
        elif RESERVADOS[name] == "string" and schema[source] not in (
            pl.String,
            pl.Null,
        ):
            typed.append(pl.col(source).cast(pl.String).alias(name))
        else:  # geometry (binary) and text pass through under the reserved name
            typed.append(pl.col(source).alias(name))
    if not typed:
        raise TiposError(
            f"o contrato {contract.dataset_id!r}: nenhuma coluna da fonte restou "
            "para gravar"
        )
    try:
        result = frame.select(typed)
    except pl.exceptions.PolarsError as exc:
        raise TiposError(
            f"o contrato {contract.dataset_id!r}: a conversão das colunas falhou "
            f"({exc})"
        ) from exc
    return Conformed(result, cast_nulls, match.missing, report)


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
        lost = not_null & (
            value.is_null() | (value.cast(pl.Float64) != col.cast(pl.Float64))
        )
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
        as_float = col.cast(pl.Float64, strict=False)
        room = 10.0 ** ((target.precision or 38) - (target.scale or 0))
        fits = as_float.is_finite() & (as_float.abs() < room)
        value = pl.when(fits).then(col.cast(target, strict=False)).otherwise(None)
        lost = not_null & (
            ~fits | value.is_null() | (value.cast(pl.Float64) != as_float)
        )
        return pl.when(lost).then(None).otherwise(value), lost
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
