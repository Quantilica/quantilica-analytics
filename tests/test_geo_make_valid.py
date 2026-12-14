"""Tests for geometry sanitizing (``make_valid``) in the WKB/bbox Lake helpers.

All geometries are synthetic; nothing is read from the network. The tests that
need ``shapely`` (extra ``geo``) skip when it is not installed.
"""

from __future__ import annotations

import logging
import math
import struct
import sys
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from quantilica.analytics import (
    BBOX_COLUMNS,
    GEOMETRY_ORIGINAL_WKB_COLUMN,
    GEOMETRY_STATUS_COLUMN,
    GEOMETRY_STATUSES,
    GEOMETRY_WKB_COLUMN,
    SanitizedGeometry,
    extract_wkb_and_bbox,
    geometry_to_wkb,
    sanitize_geometry,
)
from quantilica.analytics.geo import (
    GEOMETRY_STATUS_EMPTY,
    GEOMETRY_STATUS_MISSING,
    GEOMETRY_STATUS_REPAIRED,
    GEOMETRY_STATUS_UNREPAIRABLE,
    GEOMETRY_STATUS_VALID,
)


@pytest.fixture
def shapely():
    return pytest.importorskip("shapely")


# --- synthetic geometries ----------------------------------------------------

SQUARE = [[0, 0], [2, 0], [2, 2], [0, 2], [0, 0]]

POINT = {"type": "Point", "coordinates": [-46.6, -23.5]}
LINE = {"type": "LineString", "coordinates": [[0, 0], [1, 1], [2, 0]]}
POLYGON = {"type": "Polygon", "coordinates": [SQUARE]}
POLYGON_WITH_HOLE = {
    "type": "Polygon",
    "coordinates": [
        [[0, 0], [4, 0], [4, 4], [0, 4], [0, 0]],
        [[1, 1], [2, 1], [2, 2], [1, 2], [1, 1]],
    ],
}
MULTIPOINT = {"type": "MultiPoint", "coordinates": [[0, 0], [1, 1]]}
MULTILINE = {
    "type": "MultiLineString",
    "coordinates": [[[0, 0], [1, 1]], [[2, 2], [3, 1]]],
}
MULTIPOLYGON = {
    "type": "MultiPolygon",
    "coordinates": [
        [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]],
        [[[5, 5], [6, 5], [6, 6], [5, 6], [5, 5]]],
    ],
}

# Self-intersecting ring ("bowtie"): two triangles of area 1 touching at (1, 1).
BOWTIE = {
    "type": "Polygon",
    "coordinates": [[[0, 0], [2, 2], [2, 0], [0, 2], [0, 0]]],
}
# The ring never comes back to its first point.
OPEN_RING = {"type": "Polygon", "coordinates": [[[0, 0], [2, 0], [2, 2], [0, 2]]]}
# Two squares of side 2 that overlap in a unit square: union area 4 + 4 - 1 = 7.
OVERLAPPING_MULTIPOLYGON = {
    "type": "MultiPolygon",
    "coordinates": [
        [[[0, 0], [2, 0], [2, 2], [0, 2], [0, 0]]],
        [[[1, 1], [3, 1], [3, 3], [1, 3], [1, 1]]],
    ],
}
# Ring with only two distinct points, and a flat (zero-area) ring.
TWO_POINT_RING = {"type": "Polygon", "coordinates": [[[0, 0], [1, 0]]]}
FLAT_POLYGON = {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [2, 0], [0, 0]]]}


def _wkb_geom(shapely: Any, wkb: bytes) -> Any:
    return shapely.from_wkb(wkb)


def _n_ring_points(wkb: bytes) -> int:
    """Points of the first ring of a little-endian 2D polygon WKB."""
    byte_order, wkb_type, n_rings = struct.unpack_from("<BII", wkb, 0)
    assert (byte_order, wkb_type) == (1, 3) and n_rings >= 1
    return struct.unpack_from("<I", wkb, 9)[0]


# --- sanitize_geometry: one geometry ----------------------------------------


@pytest.mark.parametrize(
    "geom",
    [
        POINT,
        LINE,
        POLYGON,
        POLYGON_WITH_HOLE,
        MULTIPOINT,
        MULTILINE,
        MULTIPOLYGON,
    ],
)
def test_valid_geometry_is_untouched_and_matches_the_plain_writer(shapely, geom):
    result = sanitize_geometry(geom)

    assert result.status == GEOMETRY_STATUS_VALID
    # same bytes as geometry_to_wkb: turning make_valid on never changes a good row
    assert result.wkb == geometry_to_wkb(geom)
    assert result.original_wkb is None
    assert shapely.from_wkb(result.wkb).is_valid


def test_valid_geometry_bbox(shapely):
    result = sanitize_geometry(POLYGON_WITH_HOLE)
    assert result.bbox == (0.0, 0.0, 4.0, 4.0)
    assert all(isinstance(v, float) for v in result.bbox)


def test_bowtie_polygon_is_repaired_to_two_triangles(shapely):
    assert not shapely.geometry.shape(BOWTIE).is_valid  # the fixture is really bad

    result = sanitize_geometry(BOWTIE)

    assert result.status == GEOMETRY_STATUS_REPAIRED
    fixed = _wkb_geom(shapely, result.wkb)
    assert fixed.is_valid
    assert fixed.geom_type == "MultiPolygon"
    assert len(fixed.geoms) == 2
    assert fixed.area == pytest.approx(2.0)  # two triangles of area 1
    assert result.bbox == (0.0, 0.0, 2.0, 2.0)


def test_repaired_geometry_keeps_the_original_recoverable(shapely):
    result = sanitize_geometry(BOWTIE)

    # the source geometry, byte for byte, as the plain writer would have stored it
    assert result.original_wkb == geometry_to_wkb(BOWTIE)
    original = _wkb_geom(shapely, result.original_wkb)
    assert not original.is_valid
    assert original.wkt == "POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))"


def test_open_ring_is_closed(shapely):
    result = sanitize_geometry(OPEN_RING)

    assert result.status == GEOMETRY_STATUS_REPAIRED
    fixed = _wkb_geom(shapely, result.wkb)
    assert fixed.is_valid
    assert fixed.geom_type == "Polygon"
    assert fixed.area == pytest.approx(4.0)
    assert _n_ring_points(result.wkb) == 5
    # the original keeps the ring exactly as the source had it (open)
    assert _n_ring_points(result.original_wkb) == 4


def test_open_ring_of_a_multipolygon_member_is_closed(shapely):
    geom = {
        "type": "MultiPolygon",
        "coordinates": [
            [[[0, 0], [1, 0], [1, 1], [0, 1]]],  # open
            [[[5, 5], [6, 5], [6, 6], [5, 6], [5, 5]]],
        ],
    }
    result = sanitize_geometry(geom)

    assert result.status == GEOMETRY_STATUS_REPAIRED
    fixed = _wkb_geom(shapely, result.wkb)
    assert fixed.is_valid
    assert fixed.area == pytest.approx(2.0)


def test_overlapping_multipolygon_becomes_their_union(shapely):
    assert not shapely.geometry.shape(OVERLAPPING_MULTIPOLYGON).is_valid

    result = sanitize_geometry(OVERLAPPING_MULTIPOLYGON)

    assert result.status == GEOMETRY_STATUS_REPAIRED
    fixed = _wkb_geom(shapely, result.wkb)
    assert fixed.is_valid
    assert fixed.area == pytest.approx(7.0)
    assert result.bbox == (0.0, 0.0, 3.0, 3.0)


def test_hole_sticking_out_of_the_shell_is_cut_at_the_shell(shapely):
    geom = {
        "type": "Polygon",
        "coordinates": [
            [[0, 0], [4, 0], [4, 4], [0, 4], [0, 0]],
            [[1, 1], [5, 1], [5, 2], [1, 2], [1, 1]],  # leaves the shell
        ],
    }
    result = sanitize_geometry(geom)

    assert result.status == GEOMETRY_STATUS_REPAIRED
    fixed = _wkb_geom(shapely, result.wkb)
    assert fixed.is_valid
    # shell of 16 minus the 3 of the hole inside it; the part of the hole outside
    # the shell does not become a polygon of its own
    assert fixed.geom_type == "Polygon"
    assert fixed.area == pytest.approx(13.0)
    assert result.bbox == (0.0, 0.0, 4.0, 4.0)


def test_duplicated_part_of_a_multipolygon_is_merged(shapely):
    part = [[[0, 0], [2, 0], [2, 2], [0, 2], [0, 0]]]
    result = sanitize_geometry({"type": "MultiPolygon", "coordinates": [part, part]})

    assert result.status == GEOMETRY_STATUS_REPAIRED
    assert _wkb_geom(shapely, result.wkb).area == pytest.approx(4.0)


def test_collapsed_part_of_a_multipolygon_is_dropped(shapely):
    geom = {
        "type": "MultiPolygon",
        "coordinates": [
            [SQUARE],
            [[[5, 0], [6, 0], [7, 0], [5, 0]]],  # flat: no area
        ],
    }
    result = sanitize_geometry(geom)

    assert result.status == GEOMETRY_STATUS_REPAIRED
    fixed = _wkb_geom(shapely, result.wkb)
    assert fixed.is_valid
    assert fixed.area == pytest.approx(4.0)
    assert result.bbox == (0.0, 0.0, 2.0, 2.0)  # the flat part left no trace


def test_repair_keeps_the_dimension_of_the_input(shapely):
    # a spike: the ring goes out to (3, 3) and comes back along the same segment;
    # the zero-area line is dropped instead of leaving a collection behind
    geom = {
        "type": "Polygon",
        "coordinates": [[[0, 0], [2, 0], [2, 2], [3, 3], [2, 2], [0, 2], [0, 0]]],
    }
    assert not shapely.geometry.shape(geom).is_valid

    result = sanitize_geometry(geom)

    assert result.status == GEOMETRY_STATUS_REPAIRED
    fixed = _wkb_geom(shapely, result.wkb)
    assert fixed.geom_type == "Polygon"
    assert fixed.is_valid
    assert fixed.area == pytest.approx(4.0)
    assert result.bbox == (0.0, 0.0, 2.0, 2.0)


def test_empty_polygon_ring_inside_a_polygon_is_dropped(shapely):
    geom = {"type": "Polygon", "coordinates": [SQUARE, []]}

    result = sanitize_geometry(geom)

    assert result.status == GEOMETRY_STATUS_REPAIRED
    assert _wkb_geom(shapely, result.wkb).area == pytest.approx(4.0)


def test_z_coordinates_are_dropped(shapely):
    geom = {"type": "Point", "coordinates": [1.0, 2.0, 99.0]}

    result = sanitize_geometry(geom)

    assert result.status == GEOMETRY_STATUS_VALID
    assert result.wkb == geometry_to_wkb({"type": "Point", "coordinates": [1.0, 2.0]})


@pytest.mark.parametrize(
    "geom, status",
    [
        (None, GEOMETRY_STATUS_MISSING),
        ({}, GEOMETRY_STATUS_MISSING),
        ({"type": "Polygon"}, GEOMETRY_STATUS_MISSING),
        ({"type": "Polygon", "coordinates": None}, GEOMETRY_STATUS_MISSING),
        ({"type": "Polygon", "coordinates": []}, GEOMETRY_STATUS_EMPTY),
        ({"type": "Polygon", "coordinates": [[]]}, GEOMETRY_STATUS_EMPTY),
        ({"type": "Polygon", "coordinates": ()}, GEOMETRY_STATUS_EMPTY),
        ({"type": "MultiPolygon", "coordinates": [[[]]]}, GEOMETRY_STATUS_EMPTY),
        ({"type": "Point", "coordinates": []}, GEOMETRY_STATUS_EMPTY),
        ({"type": "LineString", "coordinates": []}, GEOMETRY_STATUS_EMPTY),
    ],
)
def test_missing_and_empty_geometries_have_no_wkb_and_no_bbox(shapely, geom, status):
    result = sanitize_geometry(geom)

    assert result == SanitizedGeometry(status)
    assert result.wkb is None
    assert result.original_wkb is None
    assert result.bbox == (None, None, None, None)


@pytest.mark.parametrize(
    "geom",
    [
        TWO_POINT_RING,
        FLAT_POLYGON,
        {"type": "LineString", "coordinates": [[0, 0], [0, 0]]},  # collapses to a point
        {"type": "LineString", "coordinates": [[0, 0]]},
        {"type": "Point", "coordinates": [float("nan"), 1.0]},
        {"type": "Point", "coordinates": [float("inf"), 1.0]},
        {"type": "Polygon", "coordinates": [[["a", "b"], [1, 1], [2, 2], ["a", "b"]]]},
        {"type": "Polygon", "coordinates": [[[0], [1], [2], [0]]]},
        {"type": "Point", "coordinates": {"x": 1, "y": 2}},
        {"type": "Polygon", "coordinates": "POLYGON ((0 0, 1 0, 1 1, 0 0))"},
        {"type": "Point", "coordinates": [10**400, 1]},
        {"type": "GeometryCollection", "geometries": [POINT]},
        {"type": "GeometryCollection", "coordinates": [[0, 0]]},
        {"type": "Circle", "coordinates": [0, 0]},
        {"type": None, "coordinates": [0, 0]},
    ],
)
def test_unrepairable_geometry_does_not_raise(shapely, geom):
    result = sanitize_geometry(geom)

    assert result.status == GEOMETRY_STATUS_UNREPAIRABLE
    assert result.wkb is None
    assert result.bbox == (None, None, None, None)


def test_unrepairable_geometry_keeps_the_original_when_it_can_be_built(shapely):
    result = sanitize_geometry(FLAT_POLYGON)

    assert result.status == GEOMETRY_STATUS_UNREPAIRABLE
    assert result.original_wkb == geometry_to_wkb(FLAT_POLYGON)

    # coordinates that are not numbers cannot be written at all
    garbage = {"type": "Polygon", "coordinates": [[["a", "b"], [1, 1], [2, 2]]]}
    assert sanitize_geometry(garbage).original_wkb is None


def test_statuses_are_the_documented_set(shapely):
    seen = {
        sanitize_geometry(g).status
        for g in (
            POLYGON,
            BOWTIE,
            {"type": "Polygon", "coordinates": []},
            None,
            FLAT_POLYGON,
        )
    }
    assert seen == GEOMETRY_STATUSES


def test_geometry_to_wkb_make_valid(shapely):
    fixed = geometry_to_wkb(BOWTIE, make_valid=True)

    assert fixed is not None
    assert fixed != geometry_to_wkb(BOWTIE)
    assert shapely.from_wkb(fixed).is_valid
    assert geometry_to_wkb(FLAT_POLYGON, make_valid=True) is None
    assert geometry_to_wkb(None, make_valid=True) is None
    # without the flag nothing changes: the bowtie is stored as it came
    assert geometry_to_wkb(BOWTIE) == sanitize_geometry(BOWTIE).original_wkb


def test_sanitizing_without_shapely_is_an_actionable_error(monkeypatch):
    monkeypatch.setitem(sys.modules, "shapely", None)

    for geom in (BOWTIE, None):  # the error does not depend on the data
        with pytest.raises(ImportError, match=r"shapely.*quantilica-analytics\[geo\]"):
            sanitize_geometry(geom)
    with pytest.raises(ImportError, match="shapely"):
        geometry_to_wkb(POLYGON, make_valid=True)
    with pytest.raises(ImportError, match="shapely"):
        extract_wkb_and_bbox([], make_valid=True)


def test_default_path_does_not_need_shapely(monkeypatch):
    monkeypatch.setitem(sys.modules, "shapely", None)

    df = extract_wkb_and_bbox([{"properties": {"id": 1}, "geometry": POLYGON}])

    assert df[GEOMETRY_WKB_COLUMN].to_list() == [geometry_to_wkb(POLYGON)]


# --- extract_wkb_and_bbox(make_valid=True) -----------------------------------


def _feature(fid: int, geometry: Any) -> dict[str, Any]:
    return {
        "type": "Feature",
        "properties": {"id": fid, "nome": f"f{fid}"},
        "geometry": geometry,
    }


def _collection(*geometries: Any, crs_epsg: int | None = None) -> dict[str, Any]:
    fc: dict[str, Any] = {
        "type": "FeatureCollection",
        "features": [_feature(i, g) for i, g in enumerate(geometries, start=1)],
    }
    if crs_epsg:
        fc["crs"] = {
            "type": "name",
            "properties": {"name": f"urn:ogc:def:crs:EPSG::{crs_epsg}"},
        }
    return fc


def test_extract_without_make_valid_has_the_same_columns_as_before():
    df = extract_wkb_and_bbox(_collection(POLYGON, BOWTIE))

    assert df.columns == ["id", "nome", GEOMETRY_WKB_COLUMN, *BBOX_COLUMNS]
    # the bowtie is stored as it came
    assert df[GEOMETRY_WKB_COLUMN].to_list()[1] == geometry_to_wkb(BOWTIE)


def test_extract_with_make_valid_adds_status_and_original(shapely):
    df = extract_wkb_and_bbox(
        _collection(POLYGON, BOWTIE, OPEN_RING, None), make_valid=True
    )

    assert df.columns == [
        "id",
        "nome",
        GEOMETRY_WKB_COLUMN,
        *BBOX_COLUMNS,
        GEOMETRY_STATUS_COLUMN,
        GEOMETRY_ORIGINAL_WKB_COLUMN,
    ]
    assert df.schema[GEOMETRY_WKB_COLUMN] == pl.Binary
    assert df.schema[GEOMETRY_ORIGINAL_WKB_COLUMN] == pl.Binary
    assert df.schema[GEOMETRY_STATUS_COLUMN] == pl.String
    assert all(df.schema[c] == pl.Float64 for c in BBOX_COLUMNS)
    assert df[GEOMETRY_STATUS_COLUMN].to_list() == [
        GEOMETRY_STATUS_VALID,
        GEOMETRY_STATUS_REPAIRED,
        GEOMETRY_STATUS_REPAIRED,
        GEOMETRY_STATUS_MISSING,
    ]
    # the source columns are preserved
    assert df["id"].to_list() == [1, 2, 3, 4]
    assert df["nome"].to_list() == ["f1", "f2", "f3", "f4"]
    # the original only on the rows that changed
    originals = df[GEOMETRY_ORIGINAL_WKB_COLUMN].to_list()
    assert originals == [
        None,
        geometry_to_wkb(BOWTIE),
        geometry_to_wkb(OPEN_RING),
        None,
    ]
    # bbox follows the final geometry; null where there is none
    assert df["bbox_minx"].to_list() == [0.0, 0.0, 0.0, None]
    assert df["bbox_maxy"].to_list() == [2.0, 2.0, 2.0, None]
    assert df[GEOMETRY_WKB_COLUMN].to_list()[3] is None


def test_every_stored_wkb_is_valid_after_make_valid(shapely):
    geoms = [
        POINT,
        LINE,
        POLYGON,
        POLYGON_WITH_HOLE,
        MULTIPOINT,
        MULTILINE,
        MULTIPOLYGON,
        BOWTIE,
        OPEN_RING,
        OVERLAPPING_MULTIPOLYGON,
        FLAT_POLYGON,
        TWO_POINT_RING,
        {"type": "Polygon", "coordinates": []},
        None,
    ]
    df = extract_wkb_and_bbox(_collection(*geoms), make_valid=True)

    stored = [w for w in df[GEOMETRY_WKB_COLUMN].to_list() if w is not None]
    assert len(stored) == 10  # all but flat, two-point, empty and null
    for wkb in stored:
        assert shapely.from_wkb(wkb).is_valid
    # bbox matches the stored geometry
    for row in df.iter_rows(named=True):
        if row[GEOMETRY_WKB_COLUMN] is None:
            assert [row[c] for c in BBOX_COLUMNS] == [None] * 4
        else:
            bounds = shapely.from_wkb(row[GEOMETRY_WKB_COLUMN]).bounds
            assert tuple(row[c] for c in BBOX_COLUMNS) == bounds


def test_extract_make_valid_with_no_features_still_has_the_columns(shapely):
    df = extract_wkb_and_bbox([], make_valid=True)

    assert df.height == 0
    assert GEOMETRY_STATUS_COLUMN in df.columns
    assert df.schema[GEOMETRY_ORIGINAL_WKB_COLUMN] == pl.Binary


@pytest.mark.parametrize("make_valid", [False, True])
def test_leading_features_without_geometry_do_not_break_the_dtypes(shapely, make_valid):
    # polars infers a column from the first rows; 150 rows with no geometry used
    # to leave geom_wkb untyped and fail on the first real one
    features = [_feature(i, None) for i in range(150)]
    features.append(_feature(999, POLYGON))

    df = extract_wkb_and_bbox(features, make_valid=make_valid)

    assert df.height == 151
    assert df.schema[GEOMETRY_WKB_COLUMN] == pl.Binary
    assert df[GEOMETRY_WKB_COLUMN][150] == geometry_to_wkb(POLYGON)
    assert df["bbox_maxx"][150] == 2.0


def test_extract_make_valid_logs_a_summary(shapely, caplog):
    with caplog.at_level(logging.INFO, logger="quantilica.analytics.geo"):
        extract_wkb_and_bbox(_collection(POLYGON, BOWTIE, OPEN_RING), make_valid=True)
    assert "2 reparada" in caplog.text
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

    caplog.clear()
    with caplog.at_level(logging.INFO, logger="quantilica.analytics.geo"):
        extract_wkb_and_bbox(_collection(POLYGON, FLAT_POLYGON), make_valid=True)
    assert "1 irreparavel" in caplog.text
    assert [r for r in caplog.records if r.levelno == logging.WARNING]

    caplog.clear()
    with caplog.at_level(logging.INFO, logger="quantilica.analytics.geo"):
        extract_wkb_and_bbox(_collection(POLYGON, MULTIPOLYGON), make_valid=True)
    assert caplog.text == ""  # nothing to report when every geometry was fine


# --- other CRS and vector files ----------------------------------------------


def _utm_bowtie() -> dict[str, Any]:
    """The bowtie in SIRGAS 2000 / UTM zone 23S (EPSG:31983), around São Paulo."""
    x0, y0 = 333_000.0, 7_394_000.0
    ring = [
        [x0, y0],
        [x0 + 1000, y0 + 1000],
        [x0 + 1000, y0],
        [x0, y0 + 1000],
        [x0, y0],
    ]
    return {"type": "Polygon", "coordinates": [ring]}


def test_repair_happens_in_the_target_crs_after_reprojecting(shapely):
    pytest.importorskip("pyproj")

    df = extract_wkb_and_bbox(
        _collection(_utm_bowtie(), crs_epsg=31983), target_epsg=4674, make_valid=True
    )

    assert df[GEOMETRY_STATUS_COLUMN].to_list() == [GEOMETRY_STATUS_REPAIRED]
    fixed = shapely.from_wkb(df[GEOMETRY_WKB_COLUMN][0])
    assert fixed.is_valid
    assert fixed.geom_type == "MultiPolygon"
    # degrees around São Paulo, not metres
    minx, miny, maxx, maxy = (df[c][0] for c in BBOX_COLUMNS)
    assert -47.0 < minx < maxx < -46.0
    assert -24.0 < miny < maxy < -23.0
    # the original is kept in the target CRS too (reprojected, not repaired)
    original = shapely.from_wkb(df[GEOMETRY_ORIGINAL_WKB_COLUMN][0])
    assert not original.is_valid
    assert original.bounds == (minx, miny, maxx, maxy)


def test_source_epsg_argument_with_make_valid(shapely):
    pytest.importorskip("pyproj")

    df = extract_wkb_and_bbox(
        [_feature(1, _utm_bowtie())],
        source_epsg=31983,
        target_epsg=4326,
        make_valid=True,
    )

    assert df[GEOMETRY_STATUS_COLUMN].to_list() == [GEOMETRY_STATUS_REPAIRED]
    assert -47.0 < df["bbox_minx"][0] < -46.0


def test_same_crs_needs_no_pyproj_with_make_valid(shapely, monkeypatch):
    monkeypatch.setitem(sys.modules, "pyproj", None)

    # WGS 84 -> SIRGAS 2000 is the same CRS for the helper: no transform at all
    df = extract_wkb_and_bbox(
        _collection(BOWTIE, crs_epsg=4326), target_epsg=4674, make_valid=True
    )

    assert df[GEOMETRY_STATUS_COLUMN].to_list() == [GEOMETRY_STATUS_REPAIRED]


def _write_vector(tmp_path: Path, name: str, driver: str, crs: str, geoms: list[Any]):
    gpd = pytest.importorskip("geopandas")
    pytest.importorskip("pyogrio")
    gdf = gpd.GeoDataFrame(
        {"nome": [f"f{i}" for i in range(len(geoms))]}, geometry=geoms, crs=crs
    )
    path = tmp_path / name
    gdf.to_file(path, driver=driver)
    return path


@pytest.mark.filterwarnings("ignore:GeoSeries.notna:UserWarning")  # from pyogrio
def test_geopackage_with_invalid_geometries(shapely, tmp_path):
    geoms = [
        shapely.geometry.shape(POLYGON),
        shapely.geometry.shape(BOWTIE),
        None,
        shapely.geometry.Polygon(),  # empty
    ]
    path = _write_vector(tmp_path, "limites.gpkg", "GPKG", "EPSG:4674", geoms)

    df = extract_wkb_and_bbox(path, make_valid=True)

    assert df["nome"].to_list() == ["f0", "f1", "f2", "f3"]
    assert df[GEOMETRY_STATUS_COLUMN].to_list() == [
        GEOMETRY_STATUS_VALID,
        GEOMETRY_STATUS_REPAIRED,
        GEOMETRY_STATUS_MISSING,
        GEOMETRY_STATUS_EMPTY,
    ]
    assert shapely.from_wkb(df[GEOMETRY_WKB_COLUMN][1]).is_valid
    assert df[GEOMETRY_ORIGINAL_WKB_COLUMN].to_list()[0] is None
    assert df[GEOMETRY_ORIGINAL_WKB_COLUMN][1] is not None
    assert df["bbox_maxx"].to_list() == [2.0, 2.0, None, None]


def test_shapefile_in_another_crs_is_reprojected_then_repaired(shapely, tmp_path):
    pytest.importorskip("pyproj")
    bowtie = shapely.geometry.shape(_utm_bowtie())
    path = _write_vector(tmp_path, "uf.shp", "ESRI Shapefile", "EPSG:31983", [bowtie])

    df = extract_wkb_and_bbox(path, target_epsg=4674, make_valid=True)

    assert df[GEOMETRY_STATUS_COLUMN].to_list() == [GEOMETRY_STATUS_REPAIRED]
    assert shapely.from_wkb(df[GEOMETRY_WKB_COLUMN][0]).is_valid
    assert -47.0 < df["bbox_minx"][0] < -46.0
    assert math.isfinite(df["bbox_maxy"][0])
