"""Number, integer, date and time rules shared by the two engines."""

from __future__ import annotations

import polars as pl

from quantilica.analytics.schema import SPACE_THOUSANDS, Field, parse_type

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
