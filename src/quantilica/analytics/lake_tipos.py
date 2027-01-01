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

# ruff: noqa: F401
from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, cast

import polars as pl

from quantilica.analytics import contrato_dominio
from quantilica.analytics.lake_nomes import RESERVADOS, normalizar_nome
from quantilica.analytics.lake_ponte import instalar as _instalar
from quantilica.analytics.lake_tipos_base import EXAMPLES as EXAMPLES
from quantilica.analytics.lake_tipos_base import TRIM_CHARS as TRIM_CHARS
from quantilica.analytics.lake_tipos_base import TiposError as TiposError
from quantilica.analytics.lake_tipos_colunas import _BINARY_RESERVED as _BINARY_RESERVED
from quantilica.analytics.lake_tipos_colunas import Match as Match
from quantilica.analytics.lake_tipos_colunas import _pick_candidate as _pick_candidate
from quantilica.analytics.lake_tipos_colunas import (
    check_reserved_dtype as check_reserved_dtype,
)
from quantilica.analytics.lake_tipos_colunas import match_columns as match_columns
from quantilica.analytics.lake_tipos_colunas import reserved_field as reserved_field
from quantilica.analytics.lake_tipos_colunas import reserved_key as reserved_key
from quantilica.analytics.lake_tipos_direto import _collect as _collect
from quantilica.analytics.lake_tipos_direto import _direct_cast as _direct_cast
from quantilica.analytics.lake_tipos_direto import _direct_cast_raw as _direct_cast_raw
from quantilica.analytics.lake_tipos_falhas import Conformed as Conformed
from quantilica.analytics.lake_tipos_falhas import _limit as _limit
from quantilica.analytics.lake_tipos_falhas import cast_report as cast_report
from quantilica.analytics.lake_tipos_falhas import check_failures as check_failures
from quantilica.analytics.lake_tipos_polars import _EXP_PARTS_NAMED as _EXP_PARTS_NAMED
from quantilica.analytics.lake_tipos_polars import _NUMERIC as _NUMERIC
from quantilica.analytics.lake_tipos_polars import _UNIFIED_OPS as _UNIFIED_OPS
from quantilica.analytics.lake_tipos_polars import _ZEROS as _ZEROS
from quantilica.analytics.lake_tipos_polars import _pl_date as _pl_date
from quantilica.analytics.lake_tipos_polars import _pl_date_one as _pl_date_one
from quantilica.analytics.lake_tipos_polars import _pl_decimal as _pl_decimal
from quantilica.analytics.lake_tipos_polars import _pl_digits as _pl_digits
from quantilica.analytics.lake_tipos_polars import _pl_dms as _pl_dms
from quantilica.analytics.lake_tipos_polars import (
    _pl_expand_exponent as _pl_expand_exponent,
)
from quantilica.analytics.lake_tipos_polars import _pl_in_range as _pl_in_range
from quantilica.analytics.lake_tipos_polars import _pl_month_word as _pl_month_word
from quantilica.analytics.lake_tipos_polars import _pl_norm as _pl_norm
from quantilica.analytics.lake_tipos_polars import _pl_out_of_range as _pl_out_of_range
from quantilica.analytics.lake_tipos_polars import _pl_rules as _pl_rules
from quantilica.analytics.lake_tipos_polars import _pl_time as _pl_time
from quantilica.analytics.lake_tipos_polars import _pl_timestamp as _pl_timestamp
from quantilica.analytics.lake_tipos_polars import (
    _pl_timestamp_one as _pl_timestamp_one,
)
from quantilica.analytics.lake_tipos_polars import _pl_year2 as _pl_year2
from quantilica.analytics.lake_tipos_polars import polars_clean as polars_clean
from quantilica.analytics.lake_tipos_polars import polars_parse as polars_parse
from quantilica.analytics.lake_tipos_regras import _BL as _BL
from quantilica.analytics.lake_tipos_regras import _COMMA_TO_DOT as _COMMA_TO_DOT
from quantilica.analytics.lake_tipos_regras import _DATE_RX as _DATE_RX
from quantilica.analytics.lake_tipos_regras import _DEG_MARK as _DEG_MARK
from quantilica.analytics.lake_tipos_regras import _DMS_COLONS as _DMS_COLONS
from quantilica.analytics.lake_tipos_regras import _DMS_LETTERS as _DMS_LETTERS
from quantilica.analytics.lake_tipos_regras import _DMS_LIMIT as _DMS_LIMIT
from quantilica.analytics.lake_tipos_regras import _DMS_NEGATIVE as _DMS_NEGATIVE
from quantilica.analytics.lake_tipos_regras import _DMY_MMM2_DATE as _DMY_MMM2_DATE
from quantilica.analytics.lake_tipos_regras import _DROP_COMMA as _DROP_COMMA
from quantilica.analytics.lake_tipos_regras import _DROP_DOT as _DROP_DOT
from quantilica.analytics.lake_tipos_regras import _DROP_SPACE as _DROP_SPACE
from quantilica.analytics.lake_tipos_regras import _EXP_MAX as _EXP_MAX
from quantilica.analytics.lake_tipos_regras import _EXP_PARTS as _EXP_PARTS
from quantilica.analytics.lake_tipos_regras import _HOUR as _HOUR
from quantilica.analytics.lake_tipos_regras import _LEAD as _LEAD
from quantilica.analytics.lake_tipos_regras import _MIN_MARK as _MIN_MARK
from quantilica.analytics.lake_tipos_regras import _MONTH_WORDS as _MONTH_WORDS
from quantilica.analytics.lake_tipos_regras import _MONTHS as _MONTHS
from quantilica.analytics.lake_tipos_regras import _RX_A as _RX_A
from quantilica.analytics.lake_tipos_regras import _RX_AMBIGUOUS as _RX_AMBIGUOUS
from quantilica.analytics.lake_tipos_regras import _RX_B as _RX_B
from quantilica.analytics.lake_tipos_regras import _RX_C1 as _RX_C1
from quantilica.analytics.lake_tipos_regras import _RX_C2 as _RX_C2
from quantilica.analytics.lake_tipos_regras import _RX_COMMA_EXP as _RX_COMMA_EXP
from quantilica.analytics.lake_tipos_regras import _RX_D as _RX_D
from quantilica.analytics.lake_tipos_regras import _RX_DE as _RX_DE
from quantilica.analytics.lake_tipos_regras import _RX_LEAD_COMMA as _RX_LEAD_COMMA
from quantilica.analytics.lake_tipos_regras import _SAS_DATE as _SAS_DATE
from quantilica.analytics.lake_tipos_regras import _SAS_DATE2 as _SAS_DATE2
from quantilica.analytics.lake_tipos_regras import _SAS_MONTHS as _SAS_MONTHS
from quantilica.analytics.lake_tipos_regras import _SAS_TIME as _SAS_TIME
from quantilica.analytics.lake_tipos_regras import _SEC_MARK as _SEC_MARK
from quantilica.analytics.lake_tipos_regras import _SERIAL_MAX as _SERIAL_MAX
from quantilica.analytics.lake_tipos_regras import _SERIAL_RX as _SERIAL_RX
from quantilica.analytics.lake_tipos_regras import _SIGN as _SIGN
from quantilica.analytics.lake_tipos_regras import _SP as _SP
from quantilica.analytics.lake_tipos_regras import _TIME_RX as _TIME_RX
from quantilica.analytics.lake_tipos_regras import _TS_DATE_X as _TS_DATE_X
from quantilica.analytics.lake_tipos_regras import _TS_OFF_X as _TS_OFF_X
from quantilica.analytics.lake_tipos_regras import _TS_OPTIONAL as _TS_OPTIONAL
from quantilica.analytics.lake_tipos_regras import _TS_RX as _TS_RX
from quantilica.analytics.lake_tipos_regras import _TS_TIME as _TS_TIME
from quantilica.analytics.lake_tipos_regras import _TS_TIME_BODY as _TS_TIME_BODY
from quantilica.analytics.lake_tipos_regras import _TS_TIME_X as _TS_TIME_X
from quantilica.analytics.lake_tipos_regras import _TS_TIME_X_DMM2 as _TS_TIME_X_DMM2
from quantilica.analytics.lake_tipos_regras import _TS_TIME_X_SAS as _TS_TIME_X_SAS
from quantilica.analytics.lake_tipos_regras import _TS_WORD_MONTH as _TS_WORD_MONTH
from quantilica.analytics.lake_tipos_regras import _WORD_MONTH as _WORD_MONTH
from quantilica.analytics.lake_tipos_regras import _YEAR as _YEAR
from quantilica.analytics.lake_tipos_regras import _YEAR2_DATE as _YEAR2_DATE
from quantilica.analytics.lake_tipos_regras import _YEAR2_TS as _YEAR2_TS
from quantilica.analytics.lake_tipos_regras import _YEAR_PIVOT as _YEAR_PIVOT
from quantilica.analytics.lake_tipos_regras import _ZERO_TIME as _ZERO_TIME
from quantilica.analytics.lake_tipos_regras import AMBIGUOUS_HINT as AMBIGUOUS_HINT
from quantilica.analytics.lake_tipos_regras import MICRO_HINT as MICRO_HINT
from quantilica.analytics.lake_tipos_regras import _date_formats as _date_formats
from quantilica.analytics.lake_tipos_regras import _decimal_shape as _decimal_shape
from quantilica.analytics.lake_tipos_regras import (
    _dms_after_groups as _dms_after_groups,
)
from quantilica.analytics.lake_tipos_regras import _dms_rx as _dms_rx
from quantilica.analytics.lake_tipos_regras import _exp_guard as _exp_guard
from quantilica.analytics.lake_tipos_regras import (
    _fmt as _fmt,  # variável do laço que já era visível
)
from quantilica.analytics.lake_tipos_regras import _integer_rules as _integer_rules
from quantilica.analytics.lake_tipos_regras import _number_rules as _number_rules
from quantilica.analytics.lake_tipos_regras import _Op as _Op
from quantilica.analytics.lake_tipos_regras import _pivot as _pivot
from quantilica.analytics.lake_tipos_regras import _Rules as _Rules
from quantilica.analytics.lake_tipos_regras import _rules_for as _rules_for
from quantilica.analytics.lake_tipos_regras import _space_rules as _space_rules
from quantilica.analytics.lake_tipos_regras import _time_formats as _time_formats
from quantilica.analytics.lake_tipos_regras import _ts_time_x as _ts_time_x
from quantilica.analytics.lake_tipos_sql import _BLANKS as _BLANKS
from quantilica.analytics.lake_tipos_sql import _RX_META as _RX_META
from quantilica.analytics.lake_tipos_sql import _decoration_rx as _decoration_rx
from quantilica.analytics.lake_tipos_sql import _pl_strip_literals as _pl_strip_literals
from quantilica.analytics.lake_tipos_sql import _q as _q
from quantilica.analytics.lake_tipos_sql import _rx_literal as _rx_literal
from quantilica.analytics.lake_tipos_sql import _sql_date as _sql_date
from quantilica.analytics.lake_tipos_sql import _sql_date_one as _sql_date_one
from quantilica.analytics.lake_tipos_sql import _sql_digits as _sql_digits
from quantilica.analytics.lake_tipos_sql import _sql_dms as _sql_dms
from quantilica.analytics.lake_tipos_sql import (
    _sql_expand_exponent as _sql_expand_exponent,
)
from quantilica.analytics.lake_tipos_sql import _sql_in as _sql_in
from quantilica.analytics.lake_tipos_sql import _sql_in_range as _sql_in_range
from quantilica.analytics.lake_tipos_sql import _sql_month_word as _sql_month_word
from quantilica.analytics.lake_tipos_sql import _sql_rules as _sql_rules
from quantilica.analytics.lake_tipos_sql import (
    _sql_strip_literals as _sql_strip_literals,
)
from quantilica.analytics.lake_tipos_sql import _sql_time as _sql_time
from quantilica.analytics.lake_tipos_sql import _sql_timestamp as _sql_timestamp
from quantilica.analytics.lake_tipos_sql import _sql_timestamp_one as _sql_timestamp_one
from quantilica.analytics.lake_tipos_sql import _sql_year as _sql_year
from quantilica.analytics.lake_tipos_sql import _sql_year2 as _sql_year2
from quantilica.analytics.lake_tipos_sql import sql_clean as sql_clean
from quantilica.analytics.lake_tipos_sql import sql_parse as sql_parse
from quantilica.analytics.lake_tipos_sql import sql_type as sql_type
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


_instalar(
    __name__,
    (
        "quantilica.analytics.lake_tipos_base",
        "quantilica.analytics.lake_tipos_colunas",
        "quantilica.analytics.lake_tipos_regras",
        "quantilica.analytics.lake_tipos_sql",
        "quantilica.analytics.lake_tipos_polars",
        "quantilica.analytics.lake_tipos_falhas",
        "quantilica.analytics.lake_tipos_direto",
    ),
)
del _instalar
