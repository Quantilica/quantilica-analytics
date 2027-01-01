"""Vocabulary and type names of the typed column contract."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import polars as pl
import pyarrow as pa

from quantilica.analytics.lake_nomes import chave_de_casamento

if TYPE_CHECKING:
    from quantilica.analytics.schema_campo import Field


DEFAULT_NULL_SENTINELS = ["-9999", "N/D", "NA", "n.a.", "n.d.", "-", "não disp", ""]
"""Canonical sentinel strings treated as null in Brazilian public data.

Tokens such as ``-9999`` (numeric hole), ``N/D`` (não disponível), ``n.a.``
(não aplicável), ``n.d.`` (não disponível) and ``não disp`` appear across
IBGE, Banco Central and ministry CSV/Excel extracts. Reader and writer
modules import this constant so every entry point shares one definition.
"""


def _arrow_types_compatible(actual: pa.DataType, expected: pa.DataType) -> bool:
    """Check Arrow type compatibility across Polars' large/non-large variants.

    Polars maps ``pl.String`` to ``large_string`` while PyArrow inference uses
    plain ``string`` (and likewise for binary); both are semantically valid
    representations of the same logical type.
    """
    if actual.equals(expected):
        return True
    large_pair = {
        (pa.string(), pa.large_string()),
        (pa.large_string(), pa.string()),
        (pa.binary(), pa.large_binary()),
        (pa.large_binary(), pa.binary()),
    }
    return (actual, expected) in large_pair


_DType = pl.DataType | type[pl.DataType]
"""A Polars dtype given as an instance (``pl.Int64()``) or a class (``pl.Int64``)."""

COLUMN_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
COLUMN_NAME_MAX = 63
DEFAULT_MAX_INVALID_FRAC = 0.001
EXTRA_COLUMN_POLICIES = ("erro", "manter_normalizada")
BASIC_TYPES = (
    "string",
    "int32",
    "int64",
    "float64",
    "date",
    "timestamp",
    "timestamp_utc",
    "bool",
    "time",
)
DATE_FORMATS = (
    "dmy",
    "ymd",
    "aaaamm",
    "mmaaaa",
    "mmm-aaaa",
    "serial_excel",
    "ymd_zero",
    "dmy_zero",
    "sas_zero",
    "dmy_mmm2",
    "dmy_mmm4",
    "ddmmaaaa",
    "dmmaaaa",
    "dmy2",
    "ddmmaa",
    "dmmaa",
    "ddmaaaa",
    "mdy",
    "aammdd",
    "aamm",
)
TIME_FORMATS = ("hms", "hm", "hms_ou_hm", "hhmm", "hh", "hora_h")
TEXT_CLEANINGS = ("aparar", "digitos", "alfanumerico")
CODE_CLEANINGS = ("digitos", "alfanumerico")
MAX_DIGITS_SIZE = 64
# float64: degrees, minutes and seconds (``_dp``: colons instead of the marks)
COORD_FORMATS = ("dms_lat", "dms_lon", "dms_lat_dp", "dms_lon_dp")
SPACE_THOUSANDS = "espaco"  # the one value of ``separador_milhar``
THOUSANDS_SEPARATORS = (SPACE_THOUSANDS,)
# two-digit year
PIVOT_FORMATS = (
    "dmy2",
    "ddmmaa",
    "dmmaa",
    "aammdd",
    "aamm",
    "dmy_mmm2",
    "dmy_mmm2_opt",
    "sas2",
)
# the others have a default pivot (50)
PIVOT_REQUIRED = ("dmy2", "ddmmaa", "dmmaa", "aammdd", "aamm", "sas2")
# Formats that read the same bare digits: in one list, an impossible date of the first
# (``290223``) would come out of the second as another date, uncounted. Older pairs that
# overlap (``aaaamm`` with ``serial_excel``) are left alone: refusing them would break
# contracts in use.
EXCLUSIVE_FORMATS = {
    "ddmmaa": ("serial_excel", "aaaamm", "aammdd"),
    "dmmaa": ("serial_excel",),
}
TIMESTAMP_FORMATS = (
    "iso",
    "dmy_hms",
    "sas",
    "dmy_opt_hms",
    "ymd_opt_hms",
    "sas_opt",
    "dmy_mmm2_opt",
    "dmy_hms_hifen",
    "dmy_opt_hms_hifen",
    "sas2",
)
_DECIMAL_TYPE = re.compile(r"^decimal\(\s*(\d{1,2})\s*,\s*(\d{1,2})\s*\)$")


def formatos_de(f: Field) -> tuple[str, ...]:
    """The formats of a date/timestamp column, in the order they are tried.

    ``formato = "ymd"`` and ``formato = ["ymd"]`` are the same column. With
    several, the first that recognises the text decides and a value is a failure
    only when none does. Formats should be mutually exclusive: the order matters
    only when two of them match the same text.
    """
    if f.formato is None:
        return ()
    if isinstance(f.formato, (tuple, list)):
        return tuple(f.formato)
    return (f.formato,)  # type: ignore[return-value]


class ContratoInvalido(ValueError):
    """The column contract is malformed (every problem found is listed)."""


def fold_name(text: str) -> str:
    """Name without case, accents, spaces or punctuation (``"Dt. X"`` -> ``dtx``).

    Source headers are matched to contract columns through this key. ``%``, ``$``
    and the ordinal signs are spelled out first (``"Valor (%)"`` -> ``valorpct``,
    ``"R$"`` -> ``rcifrao``), so a ``Valor (%)`` column does not match ``Valor``.
    The same function as :func:`quantilica.analytics.lake_nomes.chave_de_casamento`.
    """
    return chave_de_casamento(text)


def parse_type(tipo: str) -> pl.DataType:
    """Polars dtype of a contract ``tipo`` (``"decimal(18,2)"``, ``"date"``...)."""
    if (m := _DECIMAL_TYPE.match(tipo)) is not None:
        precision, scale = int(m.group(1)), int(m.group(2))
        if not (1 <= precision <= 38 and 0 <= scale <= precision):
            raise ContratoInvalido(
                f"tipo {tipo!r}: precisão deve ficar entre 1 e 38 e a escala "
                "entre 0 e a precisão"
            )
        return pl.Decimal(precision, scale)
    simple: dict[str, pl.DataType] = {
        "string": pl.String(),
        "int32": pl.Int32(),
        "int64": pl.Int64(),
        "float64": pl.Float64(),
        "date": pl.Date(),
        "timestamp": pl.Datetime("us"),
        "timestamp_utc": pl.Datetime("us", "UTC"),
        "bool": pl.Boolean(),
        "time": pl.Time(),
    }
    if tipo not in simple:
        raise ContratoInvalido(
            f"tipo {tipo!r} não permitido (use {', '.join(BASIC_TYPES)} ou "
            "decimal(p,s))"
        )
    return simple[tipo]


def type_name(dtype: _DType) -> str:
    """Contract ``tipo`` of a Polars dtype (the inverse of :func:`parse_type`)."""
    if isinstance(dtype, pl.Decimal):
        return f"decimal({dtype.precision or 38},{dtype.scale or 0})"
    if dtype == pl.Datetime:
        zone = getattr(dtype, "time_zone", None)
        return "timestamp_utc" if zone else "timestamp"
    for name, simple in (
        ("string", pl.String),
        ("int32", pl.Int32),
        ("int64", pl.Int64),
        ("float64", pl.Float64),
        ("date", pl.Date),
        ("bool", pl.Boolean),
        ("time", pl.Time),
    ):
        if dtype == simple:
            return name
    raise ContratoInvalido(f"o tipo {dtype} não tem equivalente no contrato TOML")
