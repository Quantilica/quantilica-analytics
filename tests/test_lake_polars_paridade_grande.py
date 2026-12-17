"""Paridade em dados sujos sintéticos: Polars eager, Polars lazy e DuckDB."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import LakeWriter
from quantilica.analytics.lake_parquet import plain_schema

_BENCH = Path(__file__).resolve().parents[1] / "benchmarks" / "conform_polars.py"
_spec = importlib.util.spec_from_file_location("bench_conform_polars", _BENCH)
bench = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bench)

ROWS = 20_000


@pytest.fixture(scope="module")
def dirty() -> pl.DataFrame:
    return bench.make_dirty(ROWS)


def test_lazy_e_eager_dao_o_mesmo_resultado(dirty: pl.DataFrame) -> None:
    contract = bench.dirty_contract()
    eager = lake_tipos.conform_polars(dirty, contract)
    lazy = lake_tipos.conform_polars(dirty.lazy(), contract)
    assert isinstance(lazy.data, pl.LazyFrame)
    assert lazy.data.collect().equals(eager.data)
    assert lazy.cast_nulls == eager.cast_nulls and lazy.cast_report == eager.cast_report
    assert eager.cast_nulls  # a amostra tem falhas de verdade


def test_polars_e_duckdb_dao_o_mesmo_parquet(
    tmp_path: Path, dirty: pl.DataFrame
) -> None:
    contract = bench.dirty_contract()
    csv = tmp_path / "sujo.csv"
    dirty.write_csv(csv, separator=";")

    def writer(name: str) -> LakeWriter:
        return LakeWriter(
            tmp_path / name / "f" / "ds",
            DatasetDescriptor("f", "ds", "ds", ["ano"], {"ano": "varchar"}),
        )

    parts = {"ano": "2024"}
    writer("duck").write_duckdb(csv, partitions=parts, contract=contract)
    writer("pol").write_polars(dirty, csv, partitions=parts, contract=contract)
    (a,) = (tmp_path / "duck").rglob("*.parquet")
    (b,) = (tmp_path / "pol").rglob("*.parquet")
    duck, pol = pq.ParquetFile(a), pq.ParquetFile(b)
    assert plain_schema(duck.schema_arrow).equals(
        plain_schema(pol.schema_arrow), check_metadata=False
    )
    left, right = duck.read(), pol.read()
    for name in left.column_names:
        assert left[name].to_pylist() == right[name].to_pylist(), name
    meta = [
        {k.decode(): v.decode() for k, v in f.schema_arrow.metadata.items()}
        for f in (duck, pol)
    ]
    for key in ("quantilica.cast_nulls", "quantilica.contract.sha256"):
        assert meta[0][key] == meta[1][key], key


def test_decimal_com_expoente_em_qualquer_posicao_da_coluna() -> None:
    # o ramo do expoente só entra quando a coluna tem um valor assim
    contract = bench.contract_for(["decimal"], max_invalid_frac=1.0)
    plain = ["1,50"] * 1000
    out = lake_tipos.conform_polars(pl.DataFrame({"decimal": plain}), contract)
    assert out.cast_nulls == {}
    com = [*plain, "2,5e1", "1e30", "x"]
    got = lake_tipos.conform_polars(pl.DataFrame({"decimal": com}), contract)
    values = got.data["decimal"].to_list()
    assert (
        str(values[1000]) == "25.00" and values[1001] is None and values[1002] is None
    )
    assert got.cast_nulls == {"decimal": 2}
