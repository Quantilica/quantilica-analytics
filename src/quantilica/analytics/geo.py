"""Canonical geographic dimension and geospatial WKB helpers.

Provides the module-level contracts for the ``dim_geo`` and ``dim_uf``
datasets, IBGE municipality code converters between 6 and 7 digit forms
(checked digit per IBGE Módulo 10), accessors for the bundled
municipality dimension, and helpers for converting GeoJSON geometry to WKB
(optionally repairing invalid geometry, like ``ST_MakeValid``) and extracting
bounding boxes for the Lake.
"""

from __future__ import annotations

import json
import logging
import numbers
import re
import struct
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Any, cast

import polars as pl

from .schema import DataContract, Field

__all__ = [
    "BBOX_COLUMNS",
    "DIM_GEO_CONTRACT",
    "DIM_UF_CONTRACT",
    "GEOMETRY_ORIGINAL_WKB_COLUMN",
    "GEOMETRY_STATUSES",
    "GEOMETRY_STATUS_COLUMN",
    "GEOMETRY_STATUS_EMPTY",
    "GEOMETRY_STATUS_MISSING",
    "GEOMETRY_STATUS_REPAIRED",
    "GEOMETRY_STATUS_UNREPAIRABLE",
    "GEOMETRY_STATUS_VALID",
    "GEOMETRY_WKB_COLUMN",
    "IBGE_DV_EXCEPTIONS",
    "SanitizedGeometry",
    "calc_ibge_dv",
    "extract_wkb_and_bbox",
    "geometry_to_wkb",
    "get_dim_geo",
    "get_dim_uf",
    "mun_6_to_7",
    "mun_7_to_6",
    "sanitize_geometry",
]

logger = logging.getLogger(__name__)

IBGE_DV_EXCEPTIONS: frozenset[int] = frozenset(
    {2201919, 2201988, 2202251, 2611533, 3117836, 3152131, 4305871, 5203939, 5203962}
)
"""Official IBGE municipalities whose 7th check digit violates Módulo 10.

These 9 codes are documented historical quirks in the IBGE territorial
registry. :func:`calc_ibge_dv` keeps computing Módulo 10 and so differs from
the registry for them; :func:`mun_6_to_7` looks them up here first and returns
the official code, and :func:`mun_7_to_6` simply truncates.
"""

_DV_EXCEPTIONS_BY_6: dict[int, int] = {code // 10: code for code in IBGE_DV_EXCEPTIONS}
"""6-digit code -> official 7-digit code, for :data:`IBGE_DV_EXCEPTIONS`."""

_IntStr = int | str

DIM_GEO_CONTRACT = DataContract(
    dataset_id="dim_geo",
    version=1,
    fields=[
        Field("ibge_mun_id", pl.Int64, nullable=False),
        Field("ibge_mun_id_6", pl.Int64, nullable=False),
        Field("mun_nome", pl.String, nullable=False),
        Field("uf_sigla", pl.String, nullable=False),
        Field("uf_nome", pl.String, nullable=False),
        Field("ibge_uf_id", pl.Int64, nullable=False),
        Field("regiao", pl.String, nullable=False),
    ],
)

DIM_UF_CONTRACT = DataContract(
    dataset_id="dim_uf",
    version=1,
    fields=[
        Field("uf_sigla", pl.String, nullable=False),
        Field("uf_nome", pl.String, nullable=False),
        Field("ibge_uf_id", pl.Int64, nullable=False),
        Field("regiao", pl.String, nullable=False),
    ],
)

_DATA_DIR = Path(__file__).parent / "data"
_DIM_GEO_PATH = _DATA_DIR / "dim_geo.parquet"

_UF_COLUMNS = ["uf_sigla", "uf_nome", "ibge_uf_id", "regiao"]


def _validate_digits(value: _IntStr, expected: int, label: str) -> str:
    """Validate that *value* has exactly *expected* numeric digits.

    Args:
        value (int | str): The code to validate. Integers must have exactly
            ``expected`` digits in their natural decimal representation;
            strings must contain only ASCII digits.
        expected (int): The exact number of digits required.
        label (str): Human-readable parameter name used in error messages.

    Returns:
        str: The canonical digit string.

    Raises:
        ValueError: If the value is out of range or contains non-digit
            characters, or does not have exactly ``expected`` digits.
    """
    if isinstance(value, int):
        if not 10 ** (expected - 1) <= value < 10**expected:
            raise ValueError(
                f"{label} must have exactly {expected} digits, got {value!r}"
            )
        return str(value)

    text = str(value)
    if not text.isascii() or not text.isdigit():
        raise ValueError(f"{label} must contain only digits, got {value!r}")
    if len(text) != expected:
        raise ValueError(f"{label} must have exactly {expected} digits, got {text!r}")
    return text


def calc_ibge_dv(code_6: _IntStr) -> int:
    """Compute the IBGE Módulo 10 check digit for a 6-digit municipality code.

    Weights ``[1, 2, 1, 2, 1, 2]`` are applied left to right; products
    greater than or equal to 10 are reduced by summing their digits
    (equivalent to subtracting 9). If the sum's remainder over 10 is 0 the
    digit is 0, otherwise it is ``10 - remainder``.

    Args:
        code_6 (int | str): Municipality code without the check digit.

    Returns:
        int: The check digit (0-9).

    Raises:
        ValueError: If ``code_6`` does not have exactly 6 numeric digits.
    """
    digits = _validate_digits(code_6, 6, "code_6")
    total = 0
    for index, char in enumerate(digits):
        product = int(char) * (1 if index % 2 == 0 else 2)
        total += product - 9 if product >= 10 else product
    remainder = total % 10
    return 0 if remainder == 0 else 10 - remainder


def mun_6_to_7(code_6: _IntStr) -> int:
    """Convert a 6-digit municipality code to the full 7-digit IBGE code.

    The 6-digit form (used by DATASUS, without the check digit) gains the
    Módulo 10 check digit as the seventh digit. The 9 municipalities of
    :data:`IBGE_DV_EXCEPTIONS`, whose official code does not follow Módulo 10,
    get the official 7-digit code instead, so the result always matches
    ``get_dim_geo()``.

    Args:
        code_6 (int | str): Municipality code without the check digit.

    Returns:
        int: The complete 7-digit IBGE code.

    Raises:
        ValueError: If ``code_6`` does not have exactly 6 numeric digits.
    """
    digits = _validate_digits(code_6, 6, "code_6")
    official = _DV_EXCEPTIONS_BY_6.get(int(digits))
    if official is not None:
        return official
    return int(digits) * 10 + calc_ibge_dv(digits)


def mun_7_to_6(code_7: _IntStr) -> int:
    """Convert a 7-digit municipality code to the 6-digit form.

    Args:
        code_7 (int | str): Complete IBGE code with check digit.

    Returns:
        int: The 6-digit code without the check digit.

    Raises:
        ValueError: If ``code_7`` does not have exactly 7 numeric digits.
    """
    return int(_validate_digits(code_7, 7, "code_7")) // 10


def get_dim_geo() -> pl.DataFrame:
    """Load the canonical municipality dimension.

    Returns:
        pl.DataFrame: One row per official Brazilian municipality (>= 5570)
            with columns ``ibge_mun_id`` (7-digit code with DV),
            ``ibge_mun_id_6``, ``mun_nome``, ``uf_sigla``, ``uf_nome``,
            ``ibge_uf_id`` and ``regiao``.

    Raises:
        ValueError: If the bundled parquet violates :data:`DIM_GEO_CONTRACT`.
        FileNotFoundError: If the bundled parquet is missing.
    """
    if not _DIM_GEO_PATH.is_file():
        raise FileNotFoundError(f"dim_geo.parquet not found at {_DIM_GEO_PATH}")
    df = pl.read_parquet(_DIM_GEO_PATH)
    DIM_GEO_CONTRACT.validate(df)
    return df


def get_dim_uf() -> pl.DataFrame:
    """Derive the federative unit dimension from the municipality dimension.

    Returns:
        pl.DataFrame: 27 rows (UF + DF) with columns ``uf_sigla``,
            ``uf_nome``, ``ibge_uf_id`` and ``regiao``, deduplicated and
            ordered by ``ibge_uf_id``.

    Raises:
        ValueError: If the derived table violates :data:`DIM_UF_CONTRACT`.
    """
    df = get_dim_geo().select(_UF_COLUMNS).unique().sort("ibge_uf_id")
    DIM_UF_CONTRACT.validate(df)
    return df


# --- Geospatial WKB and Bounding Box Lake Helpers (Dimensão L5) ---

GEOMETRY_WKB_COLUMN = "geom_wkb"
"""Nome canônico da coluna binária WKB para geometrias no Lake."""

BBOX_COLUMNS = ("bbox_minx", "bbox_miny", "bbox_maxx", "bbox_maxy")
"""Nomes canônicos das colunas escalares de bounding box no Lake."""

GEOMETRY_STATUS_COLUMN = "geom_status"
"""Coluna de texto com o resultado do saneamento (``make_valid=True``)."""

GEOMETRY_ORIGINAL_WKB_COLUMN = "geom_wkb_original"
"""Coluna binária com o WKB da geometria como veio da fonte.

Só é preenchida nas feições que o saneamento alterou (``reparada``) ou não
conseguiu reparar (``irreparavel``); é nula nas demais.
"""

GEOMETRY_STATUS_VALID = "valida"
"""A geometria já era válida e saiu sem alteração."""

GEOMETRY_STATUS_REPAIRED = "reparada"
"""A geometria era inválida (ou tinha anel aberto) e foi reparada."""

GEOMETRY_STATUS_EMPTY = "vazia"
"""A fonte trouxe a geometria sem nenhuma coordenada."""

GEOMETRY_STATUS_MISSING = "ausente"
"""A feição não tem geometria (``null``, sem ``coordinates``)."""

GEOMETRY_STATUS_UNREPAIRABLE = "irreparavel"
"""Não saiu geometria utilizável: tipo não suportado, coordenadas malformadas
ou não finitas, ou uma geometria que colapsa (um polígono de área zero)."""

_SANITIZE_COLUMNS = frozenset({GEOMETRY_STATUS_COLUMN, GEOMETRY_ORIGINAL_WKB_COLUMN})

GEOMETRY_STATUSES = frozenset(
    {
        GEOMETRY_STATUS_VALID,
        GEOMETRY_STATUS_REPAIRED,
        GEOMETRY_STATUS_EMPTY,
        GEOMETRY_STATUS_MISSING,
        GEOMETRY_STATUS_UNREPAIRABLE,
    }
)
"""Os valores possíveis de :data:`GEOMETRY_STATUS_COLUMN`."""


def _coord_to_wkb_point(coords: list[Any] | tuple[Any, ...]) -> bytes:
    return struct.pack("<BIdd", 1, 1, float(coords[0]), float(coords[1]))


def _coords_to_wkb_linestring(coords: list[Any]) -> bytes:
    header = struct.pack("<BII", 1, 2, len(coords))
    pts = b"".join(struct.pack("<dd", float(c[0]), float(c[1])) for c in coords)
    return header + pts


def _coords_to_wkb_polygon(rings: list[Any]) -> bytes:
    parts = [struct.pack("<BII", 1, 3, len(rings))]
    for ring in rings:
        parts.append(struct.pack("<I", len(ring)))
        parts.append(
            b"".join(struct.pack("<dd", float(c[0]), float(c[1])) for c in ring)
        )
    return b"".join(parts)


def _coords_to_wkb_multipoint(coords: list[Any]) -> bytes:
    parts = [struct.pack("<BII", 1, 4, len(coords))]
    for c in coords:
        parts.append(_coord_to_wkb_point(c))
    return b"".join(parts)


def _coords_to_wkb_multilinestring(lines: list[Any]) -> bytes:
    parts = [struct.pack("<BII", 1, 5, len(lines))]
    for line in lines:
        parts.append(_coords_to_wkb_linestring(line))
    return b"".join(parts)


def _coords_to_wkb_multipolygon(polys: list[Any]) -> bytes:
    parts = [struct.pack("<BII", 1, 6, len(polys))]
    for poly in polys:
        parts.append(_coords_to_wkb_polygon(poly))
    return b"".join(parts)


def geometry_to_wkb(
    geom: Mapping[str, Any] | None, *, make_valid: bool = False
) -> bytes | None:
    """Converte um dicionário de geometria GeoJSON para bytes WKB (little-endian).

    Suporta Point, LineString, Polygon, MultiPoint, MultiLineString, MultiPolygon.
    Retorna None se a geometria for nula, inválida ou de tipo não suportado.

    Por padrão as coordenadas são gravadas como vieram: um polígono com
    auto-interseção ou com anel aberto sai como está. Com ``make_valid=True`` a
    geometria é saneada antes (ver :func:`sanitize_geometry`) e o resultado é o
    WKB da geometria reparada, ou ``None`` se não há geometria utilizável
    (feição sem geometria, vazia ou irreparável). Exige ``shapely``, do extra
    ``quantilica-analytics[geo]``.
    """
    if make_valid:
        return sanitize_geometry(geom).wkb
    if not geom or not isinstance(geom, Mapping):
        return None
    gtype = str(geom.get("type", "")).strip()
    coords = geom.get("coordinates")
    if coords is None:
        return None

    if gtype == "Point":
        return _coord_to_wkb_point(coords)
    if gtype == "LineString":
        return _coords_to_wkb_linestring(coords)
    if gtype == "Polygon":
        return _coords_to_wkb_polygon(coords)
    if gtype == "MultiPoint":
        return _coords_to_wkb_multipoint(coords)
    if gtype == "MultiLineString":
        return _coords_to_wkb_multilinestring(coords)
    if gtype == "MultiPolygon":
        return _coords_to_wkb_multipolygon(coords)
    return None


def _calc_bbox(
    geom: Mapping[str, Any] | None,
) -> tuple[float | None, float | None, float | None, float | None]:
    """Calcula (minx, miny, maxx, maxy) para uma geometria GeoJSON."""
    if not geom or not isinstance(geom, Mapping):
        return (None, None, None, None)

    coords = geom.get("coordinates")
    if not coords:
        return (None, None, None, None)

    def _extract_all_points(data: Any) -> list[tuple[float, float]]:
        if not isinstance(data, (list, tuple)) or not data:
            return []
        if isinstance(data[0], (int, float)) and len(data) >= 2:
            return [(float(data[0]), float(data[1]))]
        pts = []
        for item in data:
            pts.extend(_extract_all_points(item))
        return pts

    pts = _extract_all_points(coords)
    if not pts:
        return (None, None, None, None)

    xs = [p[0] for p in pts]
    ys = [p[1] for p in pts]
    return (min(xs), min(ys), max(xs), max(ys))


# --- Saneamento de geometria (equivalente ao ST_MakeValid) ---

_NO_BBOX: tuple[None, None, None, None] = (None, None, None, None)

_GEOJSON_TYPES = frozenset(
    {
        "Point",
        "MultiPoint",
        "LineString",
        "MultiLineString",
        "Polygon",
        "MultiPolygon",
    }
)


@dataclass(frozen=True, slots=True)
class SanitizedGeometry:
    """Resultado de :func:`sanitize_geometry` para uma geometria.

    Attributes:
        status (str): Um de :data:`GEOMETRY_STATUSES`.
        wkb (bytes | None): WKB (little-endian, 2D, sem SRID) da geometria final.
            Nulo quando não há geometria utilizável (``ausente``, ``vazia`` e
            ``irreparavel``).
        original_wkb (bytes | None): WKB da geometria como veio da fonte; só
            preenchido em ``reparada`` e ``irreparavel``, para que o dado
            original continue recuperável. Um anel aberto sai aberto aqui.
        bbox (tuple): ``(minx, miny, maxx, maxy)`` da geometria final, ou
            quatro ``None`` quando ``wkb`` é nulo.
    """

    status: str
    wkb: bytes | None = None
    original_wkb: bytes | None = None
    bbox: tuple[float | None, float | None, float | None, float | None] = _NO_BBOX


_MIN_SHAPELY: tuple[int, int] = (2, 1)  # make_valid(method="structure")
_MIN_GEOS: tuple[int, int] = (3, 10)


@lru_cache(maxsize=8)
def _check_shapely_version(shapely_version: str, geos_version: tuple[int, ...]) -> None:
    match = re.match(r"(\d+)\.(\d+)", shapely_version)
    major, minor = (int(match[1]), int(match[2])) if match else (0, 0)
    if (major, minor) < _MIN_SHAPELY:
        raise ImportError(
            f"repairing geometries (make_valid=True) needs shapely >= 2.1, found "
            f"{shapely_version}; upgrade it (`uv lock --upgrade-package shapely`, or "
            "`uv add 'quantilica-analytics[geo]'` in a new project)"
        )
    if (geos_version[0], geos_version[1]) < _MIN_GEOS:
        geos = ".".join(str(n) for n in geos_version)
        raise ImportError(
            f"repairing geometries (make_valid=True) needs shapely built with "
            f"GEOS >= 3.10, found GEOS {geos}"
        )


def _import_shapely() -> Any:
    try:
        # extra opcional "geo" (vem com o geopandas)
        import shapely  # pyright: ignore[reportMissingModuleSource]
        import shapely.errors  # noqa: F401  # pyright: ignore[reportMissingModuleSource]
        import shapely.geometry  # noqa: F401  # pyright: ignore[reportMissingModuleSource]
    except ImportError:
        raise ImportError(
            "repairing geometries (make_valid=True) needs shapely; install it "
            "with `uv add 'quantilica-analytics[geo]'`"
        ) from None
    _check_shapely_version(shapely.__version__, tuple(shapely.geos_version))
    return shapely


def _normalize_positions(seq: Any) -> list[list[float]]:
    """A sequence of GeoJSON positions as ``[[x, y], ...]`` of finite floats.

    Z and M are dropped, as :func:`geometry_to_wkb` does, so that a ring that is
    closed in XY but not in XYZ is closed. Accepts ints, floats, ``Decimal`` and
    numpy numbers; anything else (strings, booleans, ``None``) and any NaN or
    infinity raise ``ValueError``.

    The items are looked at as Python objects before any conversion: numpy
    promotes a ``True`` that sits next to numbers to ``1``, and the geometry
    would be invented from it.
    """
    import numpy as np  # shapely requires it

    if not isinstance(seq, (list, tuple, np.ndarray)):
        raise ValueError("coordinates must be a sequence of positions")
    if len(seq) == 0:
        return []
    check_types = True
    if isinstance(seq, np.ndarray) and seq.dtype.kind in "iuf":
        arr: Any = seq
        check_types = False
    else:
        arr = np.asarray(seq, dtype=object)
        if arr.ndim != 2:  # positions of different sizes (XY next to XYZ)
            arr = np.asarray([pos[:2] for pos in seq], dtype=object)
    if arr.ndim != 2 or arr.shape[1] < 2:
        raise ValueError("each position needs at least x and y")
    xy = arr[:, :2]  # Z and M are not looked at: they are dropped
    if check_types:
        for kind in set(map(type, xy.ravel().tolist())):
            if issubclass(kind, (bool, np.bool_)) or not issubclass(
                kind, (numbers.Real, Decimal)
            ):
                raise ValueError(f"coordinates must be numbers, got {kind.__name__}")
    try:
        xy = xy.astype(np.float64)
    except OverflowError:
        raise ValueError("coordinate out of range") from None
    if not np.isfinite(xy).all():
        raise ValueError("coordinates must be finite")
    return xy.tolist()


_COORDINATE_DEPTH = {
    "Point": 0,
    "MultiPoint": 1,
    "LineString": 1,
    "MultiLineString": 2,
    "Polygon": 2,
    "MultiPolygon": 3,
}


def _normalize_coords(gtype: str, coords: Any) -> Any:
    """The ``coordinates`` of a geometry with every position as ``[x, y]`` floats.

    Raises:
        ValueError: If the tree is not made of positions of finite numbers.
    """
    depth = _COORDINATE_DEPTH[gtype]
    try:
        if depth == 0:
            return _normalize_positions([coords])[0]
        if depth == 1:
            return _normalize_positions(coords)
        if depth == 2:
            return [_normalize_positions(ring) for ring in coords]
        return [[_normalize_positions(ring) for ring in rings] for rings in coords]
    except (TypeError, IndexError, KeyError) as exc:  # not the shape of its type
        raise ValueError(f"malformed {gtype} coordinates") from exc


def _has_positions(coords: Any) -> bool:
    """True when the normalized coordinates tree holds at least one position."""
    if not isinstance(coords, list):
        return False
    if coords and isinstance(coords[0], float):
        return True
    return any(_has_positions(c) for c in coords)


def _close_polygon(rings: Any) -> tuple[list[Any] | None, bool]:
    """Polygon rings without empty holes and with every ring closed.

    Returns the rings (``None`` if no ring is left) and whether anything was
    changed. Raises ``ValueError`` for an empty shell with non-empty holes. GEOS
    closes an open ring silently on read, so the repair is done here, where it
    can be told apart from a geometry that was already valid.
    """
    if rings and not rings[0] and any(rings[1:]):
        # an empty hole is nothing, but holes without a shell would be taken
        # for the polygon: the area they exclude must not become the feature
        raise ValueError("polygon with an empty shell and non-empty holes")
    changed = False
    out: list[Any] = []
    for ring in rings:
        if not ring:
            changed = True
            continue
        if list(ring[0][:2]) != list(ring[-1][:2]):
            ring = [*ring, ring[0]]
            changed = True
        out.append(ring)
    return (out or None), changed


def _close_rings(gtype: str, coords: Any) -> tuple[Any, bool]:
    if gtype == "Polygon":
        return _close_polygon(coords)
    if gtype == "MultiPolygon":
        polygons: list[Any] = []
        changed = False
        for rings in coords:
            fixed, ring_changed = _close_polygon(rings)
            changed = changed or ring_changed
            if fixed is None:
                changed = True
            else:
                polygons.append(fixed)
        return (polygons or None), changed
    return coords, False


def _make_valid(shapely: Any, geom: Any) -> Any:
    """GEOS ``MakeValid`` as PostGIS's ``method=structure keepcollapsed=false``.

    ``structure`` repairs a polygon from the structure of its rings (holes are
    subtracted from shells, overlapping parts are merged); the older
    ``linework`` method nodes the rings and keeps every resulting face, so the
    overlap of two parts is lost and a hole sticking out of its shell turns into
    a polygon of its own. ``keep_collapsed=False`` drops what collapses (a
    spike, a flat ring) instead of returning a collection with a line or a
    point, so the result keeps the dimension of the input.
    """
    return shapely.make_valid(geom, method="structure", keep_collapsed=False)


def _to_wkb(shapely: Any, geom: Any) -> bytes:
    return shapely.to_wkb(geom, output_dimension=2, byte_order=1, include_srid=False)


def _original_wkb(shapely: Any, geom: Mapping[str, Any]) -> bytes | None:
    """WKB of the geometry exactly as given; ``None`` if it cannot be built.

    The plain writer covers the six types it supports, whatever their state
    (open rings, NaN). Anything else it does not write (a ``GeometryCollection``)
    goes through shapely, so the source geometry stays recoverable.
    """
    try:
        wkb = geometry_to_wkb(geom)
    except Exception:  # malformed coordinates of any kind
        wkb = None
    if wkb is not None:
        return wkb
    try:
        return _to_wkb(shapely, shapely.geometry.shape(geom))
    except Exception:  # not a geometry shapely can read either
        return None


def sanitize_geometry(geom: Mapping[str, Any] | None) -> SanitizedGeometry:
    """Sanea uma geometria GeoJSON no estilo do ``ST_MakeValid`` do PostGIS.

    Bases cadastrais e de limites trazem polígonos que bancos espaciais e
    funções de área ou interseção rejeitam: auto-interseção ("gravata
    borboleta"), anel aberto, buraco que sai do contorno, multipolígono com
    partes sobrepostas. O saneamento usa o ``make_valid`` do ``shapely`` (GEOS),
    método ``structure`` sem manter o que colapsa, o equivalente de
    ``ST_MakeValid(geom, 'method=structure keepcollapsed=false')`` do PostGIS
    (3.2 ou mais novo). Devolve o WKB da geometria reparada, o WKB original
    (para o dado de origem continuar recuperável) e a bounding box da geometria
    final.

    O método ``structure`` e não o ``linework`` (o padrão do ``ST_MakeValid``)
    porque, em cadastros de imóveis, o ``linework`` perde a sobreposição de duas
    partes de um multipolígono (dois quadrados de área 4 que se sobrepõem numa
    área 1 dão área 6, não 7) e vira polígono avulso o buraco que sai do
    contorno; o ``structure`` junta as partes e recorta o buraco no contorno.

    Regras:

    - Geometria nula ou sem ``coordinates`` é ``ausente``; sem nenhuma
      coordenada (``[]``) é ``vazia``. As duas saem sem WKB e sem bbox.
    - Geometria que já é válida sai igual, ``valida`` (o WKB é o mesmo de
      :func:`geometry_to_wkb`) e sem WKB original.
    - Um anel aberto é fechado repetindo o primeiro ponto, e buracos vazios são
      descartados: ``reparada``. Um contorno vazio com buracos não vazios é
      ``irreparavel`` (a área que os buracos excluem não pode virar a feição).
    - Uma geometria inválida passa pelo ``make_valid``: ``reparada``. Um
      polígono pode virar multipolígono (a gravata borboleta vira dois
      triângulos). O resultado mantém a dimensão da entrada: o que colapsa (um
      espinho do anel, uma parte sem área) é descartado, não vira linha ou
      ponto.
    - Tipo não suportado (incluindo ``GeometryCollection``), coordenadas que
      não são números (texto, booleano, nulo) ou não são finitas (NaN, infinito),
      anel com menos de 4 pontos e geometria que colapsa por inteiro são
      ``irreparavel``: sem WKB nem bbox, com o WKB original quando ele pode ser
      montado (para uma ``GeometryCollection``, pelo ``shapely``). Nenhum desses
      casos levanta erro; uma geometria com coordenadas ``Decimal`` ou numpy é
      lida normalmente.

    A geometria é lida no CRS em que está (a reprojeção é anterior, em
    :func:`extract_wkb_and_bbox`). Só X e Y valem: Z e M são descartados antes
    de qualquer verificação, como em :func:`geometry_to_wkb`, de modo que um
    anel fechado em XY mas não em XYZ conta como fechado. O WKB não carrega
    SRID. Coordenadas em escala extrema (da ordem de 1e300) podem sair
    ``irreparavel`` por limitação do GEOS.

    Args:
        geom (Mapping | None): Geometria GeoJSON (``type`` e ``coordinates``).

    Returns:
        SanitizedGeometry: Status, WKB final, WKB original e bbox.

    Raises:
        ImportError: Se o ``shapely`` não estiver instalado (extra ``geo``) ou
            for mais velho que o 2.1 (o método ``structure`` do ``make_valid``).
    """
    shapely = _import_shapely()  # always, so the error does not depend on the data
    if not geom or not isinstance(geom, Mapping):
        return SanitizedGeometry(GEOMETRY_STATUS_MISSING)
    gtype = str(geom.get("type", "")).strip()
    if gtype not in _GEOJSON_TYPES:
        return SanitizedGeometry(
            GEOMETRY_STATUS_UNREPAIRABLE, original_wkb=_original_wkb(shapely, geom)
        )
    coords = geom.get("coordinates")
    if coords is None:
        return SanitizedGeometry(GEOMETRY_STATUS_MISSING)
    if gtype == "Point" and (
        (isinstance(coords, (list, tuple)) and not coords)
        or getattr(coords, "size", 1) == 0  # an empty numpy array
    ):
        return SanitizedGeometry(GEOMETRY_STATUS_EMPTY)

    try:
        coords = _normalize_coords(gtype, coords)
        if not _has_positions(coords):
            return SanitizedGeometry(GEOMETRY_STATUS_EMPTY)
        fixed, closed = _close_rings(gtype, coords)
        if fixed is None:
            return SanitizedGeometry(GEOMETRY_STATUS_EMPTY)
        shp = shapely.geometry.shape({"type": gtype, "coordinates": fixed})
        if shp.is_valid and not closed:
            return SanitizedGeometry(
                GEOMETRY_STATUS_VALID, _to_wkb(shapely, shp), None, shp.bounds
            )
        final = shp if shp.is_valid else _make_valid(shapely, shp)
        if final.is_empty or not final.is_valid:
            raise ValueError("geometry collapses when repaired")
        return SanitizedGeometry(
            GEOMETRY_STATUS_REPAIRED,
            _to_wkb(shapely, final),
            _original_wkb(shapely, geom),
            final.bounds,
        )
    except (ValueError, shapely.errors.ShapelyError):
        # Malformed coordinates, a ring too short, or a geometry GEOS cannot
        # repair must not abort a whole conversion. Anything else (an old
        # shapely refusing `method=`, say) is a bug or a setup problem and
        # propagates.
        return SanitizedGeometry(
            GEOMETRY_STATUS_UNREPAIRABLE, original_wkb=_original_wkb(shapely, geom)
        )


_VECTOR_SUFFIXES = frozenset(
    {".shp", ".gpkg", ".fgb", ".kml", ".gml", ".gdb", ".zip", ".sqlite"}
)
# WGS 84 and SIRGAS 2000 differ by centimetres; treating them as the same CRS
# keeps the default (target 4674) usable on GeoJSON (always WGS 84) with no
# reprojection library. Any other pair of CRSs goes through pyproj.
_EQUIVALENT_CRS = frozenset({4326, 4674})
_GEOJSON_DEFAULT_EPSG = 4326
_EPSG_IN_NAME = re.compile(r"EPSG:+(\d+)", re.IGNORECASE)


def _same_crs(a: int, b: int) -> bool:
    return a == b or (a in _EQUIVALENT_CRS and b in _EQUIVALENT_CRS)


def _geojson_epsg(data: Mapping[str, Any]) -> int | None:
    """EPSG code of a GeoJSON's legacy ``crs`` member, when it has one."""
    crs = data.get("crs")
    if isinstance(crs, Mapping):
        name = (crs.get("properties") or {}).get("name")
        if isinstance(name, str):
            match = _EPSG_IN_NAME.search(name)
            if match:
                return int(match.group(1))
    return None


def _make_transformer(source_epsg: int, target_epsg: int) -> Any:
    try:
        # extra opcional "geo", fora do ambiente de dev
        from pyproj import Transformer  # pyright: ignore[reportMissingImports]
    except ImportError:
        raise ImportError(
            f"reprojecting from EPSG:{source_epsg} to EPSG:{target_epsg} needs "
            "pyproj; install it with `uv add 'quantilica-analytics[geo]'`"
        ) from None
    return Transformer.from_crs(source_epsg, target_epsg, always_xy=True)


def _transform_coords(coords: Any, transformer: Any) -> Any:
    """Apply ``transformer`` to every position in a GeoJSON coordinates tree."""
    if (
        isinstance(coords, (list, tuple))
        and len(coords) >= 2
        and isinstance(coords[0], (int, float))
    ):
        x, y = transformer.transform(coords[0], coords[1])
        return [x, y, *coords[2:]]
    if isinstance(coords, (list, tuple)):
        return [_transform_coords(c, transformer) for c in coords]
    return coords


def _reproject_geometry(geom: Any, transformer: Any) -> Any:
    if not isinstance(geom, Mapping):
        return geom
    out = dict(geom)
    if "coordinates" in out:
        out["coordinates"] = _transform_coords(out["coordinates"], transformer)
    if "geometries" in out:
        out["geometries"] = [
            _reproject_geometry(g, transformer) for g in out["geometries"]
        ]
    return out


def _read_vector_features(
    path: Path, target_epsg: int, source_epsg: int | None
) -> list[dict[str, Any]]:
    """Features of a shapefile/GeoPackage/... as GeoJSON-like dicts (target CRS)."""
    try:
        import geopandas as gpd  # pyright: ignore[reportMissingModuleSource]  # extra opcional "geo", só stubs no dev
    except ImportError:
        raise ImportError(
            f"reading {path.name} needs geopandas (with pyogrio); install it "
            "with `uv add 'quantilica-analytics[geo]'`"
        ) from None
    gdf = gpd.read_file(path)
    if source_epsg is not None:
        gdf = gdf.set_crs(epsg=source_epsg, allow_override=True)
    file_epsg = gdf.crs.to_epsg() if gdf.crs is not None else None
    if file_epsg is None:
        raise ValueError(
            f"{path.name} has no CRS; pass source_epsg to say which one it uses"
        )
    if not _same_crs(file_epsg, target_epsg):
        gdf = gdf.to_crs(epsg=target_epsg)
    geom_col = gdf.geometry.name
    features: list[dict[str, Any]] = []
    for record in gdf.drop(columns=[geom_col]).to_dict("records"):
        features.append({"properties": record})
    for feat, geom in zip(features, gdf.geometry, strict=True):
        feat["geometry"] = None if geom is None else geom.__geo_interface__
    return features


def extract_wkb_and_bbox(
    features_or_path: str | Path | Mapping[str, Any] | Iterable[dict[str, Any]],
    *,
    target_epsg: int = 4674,
    source_epsg: int | None = None,
    make_valid: bool = False,
) -> pl.DataFrame:
    """Extrai feições para DataFrame com geom_wkb e colunas escalares de BBox.

    Permite indexar e consultar dados espaciais no Parquet Lake sem depender de PostGIS.

    Entradas: GeoJSON (caminho, ``FeatureCollection`` ou lista de feições) e,
    com o extra ``quantilica-analytics[geo]`` (geopandas + pyogrio), arquivos
    vetoriais como shapefile (``.shp``), GeoPackage (``.gpkg``), FlatGeobuf,
    KML e GML. Sem o extra, esses arquivos levantam ``ImportError`` dizendo o que
    instalar.

    ``target_epsg`` é o CRS das saídas (WKB e bbox). O CRS de origem é
    ``source_epsg`` quando informado; senão o do membro ``crs`` do GeoJSON ou o
    do arquivo vetorial; senão WGS 84 (4326, o padrão do GeoJSON). Quando os dois
    coincidem (4326 e 4674, WGS 84 e SIRGAS 2000, contam como o mesmo), nada é
    reprojetado; nos demais casos a reprojeção usa ``pyproj`` e, se ele não
    estiver instalado, levanta ``ImportError`` explicando como instalar. O WKB
    não carrega SRID: o CRS da coluna é ``target_epsg`` e quem grava o Lake o
    registra nos metadados.

    Por padrão a geometria é gravada como veio (``geom_wkb`` e as quatro colunas
    de bbox). Com ``make_valid=True`` cada geometria é saneada depois da
    reprojeção, pelo equivalente do ``ST_MakeValid`` (:func:`sanitize_geometry`,
    que exige ``shapely``, do extra ``geo``), e o resultado ganha duas colunas:

    - ``geom_status``: ``valida``, ``reparada``, ``vazia``, ``ausente`` ou
      ``irreparavel`` (ver :data:`GEOMETRY_STATUSES`);
    - ``geom_wkb_original``: o WKB da fonte, só nas feições ``reparada`` e
      ``irreparavel`` (nulo nas outras), para o dado original continuar
      recuperável.

    Uma propriedade da fonte com um desses dois nomes levanta ``ValueError`` (em
    vez de ser sobrescrita em silêncio): renomeie-a antes.

    ``geom_wkb`` e o bbox descrevem a geometria final; ficam nulos quando não
    há geometria utilizável (``ausente``, ``vazia`` e ``irreparavel``). O resumo
    do saneamento sai no log (``warning`` se houver feição irreparável).
    """
    if make_valid:
        _import_shapely()  # fail before reading anything if it is not installed
    feature_list: list[dict[str, Any]] = []
    file_source_epsg: int | None = None
    vector = False

    if isinstance(features_or_path, (str, Path)):
        p = Path(features_or_path)
        if p.suffix.lower() in _VECTOR_SUFFIXES:
            vector = True
            feature_list = _read_vector_features(p, target_epsg, source_epsg)
        else:
            with open(p, "rb") as f:
                data = json.load(f)
            if isinstance(data, dict):
                feature_list = data.get("features", [])
                file_source_epsg = _geojson_epsg(data)
    elif isinstance(features_or_path, Mapping):
        collection = cast("Mapping[str, Any]", features_or_path)
        feature_list = collection.get("features", [])
        file_source_epsg = _geojson_epsg(collection)
    elif isinstance(features_or_path, Iterable):
        feature_list = list(features_or_path)

    transformer = None
    if not vector:
        src_epsg = source_epsg or file_source_epsg or _GEOJSON_DEFAULT_EPSG
        if not _same_crs(src_epsg, target_epsg):
            transformer = _make_transformer(src_epsg, target_epsg)

    rows: list[dict[str, Any]] = []
    status_counts: dict[str, int] = {}
    for feat in feature_list:
        if not isinstance(feat, dict):
            continue
        props = dict(feat.get("properties") or {})
        geom = feat.get("geometry")
        if transformer is not None:
            geom = _reproject_geometry(geom, transformer)
        if make_valid:
            clash = props.keys() & _SANITIZE_COLUMNS
            if clash:
                raise ValueError(
                    f"feature property {sorted(clash)[0]!r} has the name of a "
                    "column that make_valid=True adds; rename it in the source "
                    "or drop it before extracting"
                )
            clean = sanitize_geometry(geom)
            status_counts[clean.status] = status_counts.get(clean.status, 0) + 1
            wkb = clean.wkb
            minx, miny, maxx, maxy = clean.bbox
        else:
            wkb = geometry_to_wkb(geom)
            minx, miny, maxx, maxy = _calc_bbox(geom)

        props[GEOMETRY_WKB_COLUMN] = wkb
        props[BBOX_COLUMNS[0]] = minx
        props[BBOX_COLUMNS[1]] = miny
        props[BBOX_COLUMNS[2]] = maxx
        props[BBOX_COLUMNS[3]] = maxy
        if make_valid:
            props[GEOMETRY_STATUS_COLUMN] = clean.status
            props[GEOMETRY_ORIGINAL_WKB_COLUMN] = clean.original_wkb
        rows.append(props)

    if make_valid:
        _log_sanitize_summary(status_counts)

    # The geometry columns are typed up front: inferring them from the first rows
    # fails (or gives a null dtype) when those rows have no geometry.
    schema: dict[str, Any] = {
        GEOMETRY_WKB_COLUMN: pl.Binary,
        BBOX_COLUMNS[0]: pl.Float64,
        BBOX_COLUMNS[1]: pl.Float64,
        BBOX_COLUMNS[2]: pl.Float64,
        BBOX_COLUMNS[3]: pl.Float64,
    }
    if make_valid:
        schema[GEOMETRY_STATUS_COLUMN] = pl.String
        schema[GEOMETRY_ORIGINAL_WKB_COLUMN] = pl.Binary

    if not rows:
        return pl.DataFrame(schema=schema)

    return pl.DataFrame(rows, schema_overrides=schema)


def _log_sanitize_summary(counts: Mapping[str, int]) -> None:
    changed = {
        status: n
        for status, n in counts.items()
        if n and status != GEOMETRY_STATUS_VALID
    }
    if not changed:
        return
    total = sum(counts.values())
    detail = ", ".join(f"{n} {status}" for status, n in sorted(changed.items()))
    unrepairable = counts.get(GEOMETRY_STATUS_UNREPAIRABLE, 0)
    level = logging.WARNING if unrepairable else logging.INFO
    logger.log(level, "make_valid: %d feições, das quais %s", total, detail)
