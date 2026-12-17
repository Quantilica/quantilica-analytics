"""Colunas reservadas do motor (``geom_wkb``, ``bbox_*``...) com contrato tipado."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_audit, lake_tipos
from quantilica.analytics.lake import (
    META_CONTRACT_SHA256,
    META_SCHEMA_VERSION,
    GroupMember,
    LakeWriter,
)
from quantilica.analytics.lake_nomes import RESERVADOS
from quantilica.analytics.schema import ContratoInvalido, DataContract

PARTS = {"ano": "2024"}

TOML = """
[dataset]
id = "malhas"
contract_version = 1
{extras}
[[coluna]]
nome = "codigo_municipio_ibge"
nome_na_fonte = ["CD_MUN"]
tipo = "string"

[[coluna]]
nome = "area_km2"
nome_na_fonte = ["AREA"]
tipo = "float64"
separador_decimal = ","
"""


def _contract(extras: str = "") -> DataContract:
    return DataContract.from_toml(TOML.format(extras=extras))


WKB = [b"\x01\x01\x00\x00\x00" + bytes([i]) * 16 for i in range(3)]


def _frame() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "geom_wkb": WKB,
            "CD_MUN": ["0100015", "3550308", "1100023"],
            "bbox_minx": [-1.5, 2.25, 3.0],
            "AREA": ["1,5", "2.000,25", "x"],
            "bbox_maxx": [1.5, 4.25, 5.0],
            "_origem": ["a", "b", "c"],
        }
    )


def _dataset(tmp_path: Path, name: str = "lake") -> LakeWriter:
    return LakeWriter(
        tmp_path / name / "fonte" / "malhas",
        DatasetDescriptor("fonte", "malhas", "malhas", ["ano"], {"ano": "varchar"}),
    )


def _read(tmp_path: Path, name: str = "lake"):
    (path,) = (tmp_path / name).rglob("*.parquet")
    file = pq.ParquetFile(path)
    return file, file.read()


# --- match_columns --------------------------------------------------------------------


def test_reservadas_sao_passagem_nem_extra_nem_erro() -> None:
    contract = _contract()  # colunas_extras = "erro"
    names = ["geom_wkb", "CD_MUN", "bbox_minx", "AREA", "bbox_maxy", "geom_status"]
    m = lake_tipos.match_columns(contract, names)
    assert m.reserved == [
        (n, n) for n in ("geom_wkb", "bbox_minx", "bbox_maxy", "geom_status")
    ]
    assert m.extras == [] and m.missing == []
    assert [s for s, _ in m.pairs] == ["CD_MUN", "AREA"]
    with pytest.raises(lake_tipos.TiposError, match="Outra"):
        lake_tipos.match_columns(contract, [*names, "Outra"])


def test_todas_as_reservadas_passam() -> None:
    m = lake_tipos.match_columns(_contract(), ["CD_MUN", "AREA", *RESERVADOS])
    assert m.reserved == [(n, n) for n in RESERVADOS]


def test_reservada_com_outra_grafia_e_reservada_e_nao_extra() -> None:
    contract = _contract('colunas_extras = "manter_normalizada"')
    m = lake_tipos.match_columns(contract, ["CD_MUN", "AREA", "Geom WKB"])
    assert m.reserved == [("Geom WKB", "geom_wkb")] and m.extras == []
    with pytest.raises(lake_tipos.TiposError, match="mesma coluna reservada"):
        lake_tipos.match_columns(contract, ["CD_MUN", "Geom WKB", "geom_wkb"])


@pytest.mark.parametrize("nome", list(RESERVADOS))
def test_declarar_reservada_no_contrato_e_erro(nome: str) -> None:
    toml = f'[dataset]\nid = "t"\n[[coluna]]\nnome = "{nome}"\ntipo = "string"\n'
    with pytest.raises(ContratoInvalido, match="reservado"):
        DataContract.from_toml(toml)


# --- Polars ---------------------------------------------------------------------------


@pytest.mark.parametrize("extras", ["", 'colunas_extras = "manter_normalizada"'])
def test_conform_polars_devolve_reservadas_intactas_no_fim(extras: str) -> None:
    out = lake_tipos.conform_polars(
        _frame(), _contract(f"max_invalid_frac = 0.5\n{extras}")
    )
    frame = out.data
    assert frame.columns == [
        "codigo_municipio_ibge",
        "area_km2",
        "geom_wkb",
        "bbox_minx",
        "bbox_maxx",
        "_origem",
    ]
    assert frame.schema["geom_wkb"] == pl.Binary
    assert frame.schema["bbox_minx"] == pl.Float64
    assert frame["geom_wkb"].to_list() == WKB
    assert frame["bbox_maxx"].to_list() == [1.5, 4.25, 5.0]
    assert frame["_origem"].to_list() == ["a", "b", "c"]
    assert frame["area_km2"].to_list() == [1.5, 2000.25, None]
    assert out.cast_nulls == {"area_km2": 1}


def test_conform_polars_extras_mantidas_ficam_antes_das_reservadas() -> None:
    frame = _frame().with_columns(pl.lit("z").alias("Obs Livre"))
    out = lake_tipos.conform_polars(
        frame,
        _contract('max_invalid_frac = 0.5\ncolunas_extras = "manter_normalizada"'),
    )
    assert out.data.columns[2:] == [
        "obs_livre",
        "geom_wkb",
        "bbox_minx",
        "bbox_maxx",
        "_origem",
    ]


def test_conform_polars_lazy() -> None:
    out = lake_tipos.conform_polars(
        _frame().lazy(), _contract("max_invalid_frac = 0.5")
    )
    assert isinstance(out.data, pl.LazyFrame)
    assert out.data.collect()["geom_wkb"].to_list() == WKB


def test_write_polars_de_ponta_a_ponta(tmp_path: Path) -> None:
    contract = _contract("max_invalid_frac = 0.5")
    raw = tmp_path / "malha.csv"
    raw.write_text("x")
    _dataset(tmp_path).write_polars(_frame(), raw, partitions=PARTS, contract=contract)
    file, table = _read(tmp_path)
    assert table.column_names == [
        "codigo_municipio_ibge",
        "area_km2",
        "geom_wkb",
        "bbox_minx",
        "bbox_maxx",
        "_origem",
    ]
    types = {f.name: str(f.type) for f in table.schema}
    assert types["geom_wkb"] == "binary" and types["bbox_minx"] == "double"
    assert types["codigo_municipio_ibge"] == "string"
    assert table["geom_wkb"].to_pylist() == WKB
    assert table["codigo_municipio_ibge"].to_pylist() == [
        "0100015",
        "3550308",
        "1100023",
    ]
    meta = {k.decode(): v.decode() for k, v in file.schema_arrow.metadata.items()}
    assert meta[META_SCHEMA_VERSION] == "2"
    assert meta["quantilica.contract.id"] == "malhas"
    assert meta["quantilica.contract.version"] == "1"
    assert meta[META_CONTRACT_SHA256] == contract.sha256()
    assert json.loads(meta["quantilica.cast_nulls"]) == {"area_km2": 1}


# --- DuckDB ---------------------------------------------------------------------------


def test_write_duckdb_reservadas_intactas(tmp_path: Path) -> None:
    csv = tmp_path / "malha.csv"
    csv.write_text(
        "CD_MUN;bbox_minx;AREA;geom_status;_origem\n"
        "0100015;-1.5;1,5;ok;a\n"
        "3550308;2.25;2.000,25;corrigida;b\n",
        encoding="utf-8",
    )
    contract = _contract()  # colunas_extras = "erro": as reservadas não são erro
    _dataset(tmp_path).write_duckdb(csv, partitions=PARTS, contract=contract)
    file, table = _read(tmp_path)
    assert table.column_names == [
        "codigo_municipio_ibge",
        "area_km2",
        "bbox_minx",
        "geom_status",
        "_origem",
    ]
    # o CSV é texto: o bbox vira float64, o resto da reservada fica texto
    assert str(table.schema.field("bbox_minx").type) == "double"
    assert table["bbox_minx"].to_pylist() == [-1.5, 2.25]
    assert table["geom_status"].to_pylist() == ["ok", "corrigida"]
    assert table["codigo_municipio_ibge"].to_pylist() == ["0100015", "3550308"]
    assert table["area_km2"].to_pylist() == [1.5, 2000.25]
    meta = {k.decode(): v.decode() for k, v in file.schema_arrow.metadata.items()}
    assert meta[META_SCHEMA_VERSION] == "2"
    assert meta[META_CONTRACT_SHA256] == contract.sha256()


def test_write_duckdb_manter_normalizada_nao_converte_reservadas(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "malha.csv"
    csv.write_text("geom_status;CD_MUN;AREA;Obs Livre\nok;1;1,5;z\n", encoding="utf-8")
    contract = _contract('colunas_extras = "manter_normalizada"')
    _dataset(tmp_path).write_duckdb(csv, partitions=PARTS, contract=contract)
    _, table = _read(tmp_path)
    assert table.column_names == [
        "codigo_municipio_ibge",
        "area_km2",
        "obs_livre",
        "geom_status",
    ]


# --- write_group / write_member -------------------------------------------------------


def _members(tmp_path: Path, contract: DataContract, n: int = 2) -> list[GroupMember]:
    members = []
    for i in range(n):
        raw = tmp_path / "raw" / f"m{i}.csv"
        raw.parent.mkdir(exist_ok=True)
        raw.write_text(f"m{i}")
        frame = _frame().drop("_origem")
        conformed = lake_tipos.conform_polars(frame, contract)
        members.append(
            GroupMember(
                raw,
                conformed.data,
                columns={"uf": f"u{i}"},
                contract=contract,
                cast_nulls=conformed.cast_nulls,
            )
        )
    return members


def test_write_group_mantem_reservadas_e_origem(tmp_path: Path) -> None:
    contract = _contract("max_invalid_frac = 0.5")
    _dataset(tmp_path).write_group("g", _members(tmp_path, contract), partitions=PARTS)
    file, table = _read(tmp_path)
    assert table.column_names == [
        "codigo_municipio_ibge",
        "area_km2",
        "geom_wkb",
        "bbox_minx",
        "bbox_maxx",
        "uf",
        "_origem",
    ]
    assert sorted(set(table["_origem"].to_pylist())) == ["m0", "m1"]
    assert table["geom_wkb"].to_pylist() == WKB * 2
    assert str(table.schema.field("geom_wkb").type) == "binary"
    meta = {k.decode(): v.decode() for k, v in file.schema_arrow.metadata.items()}
    assert meta[META_SCHEMA_VERSION] == "2"
    assert meta[META_CONTRACT_SHA256] == contract.sha256()


# --- auditoria ------------------------------------------------------------------------


def test_auditoria_de_colunas_nao_acusa_reservadas(tmp_path: Path) -> None:
    contract = _contract("max_invalid_frac = 0.5")
    raw = tmp_path / "malha.csv"
    raw.write_text("x")
    frame = _frame().drop("_origem")
    _dataset(tmp_path).write_polars(frame, raw, partitions=PARTS, contract=contract)
    report = lake_audit(
        tmp_path / "lake",
        converters={},
        readers=False,
        checks_de_colunas=True,
        cast_nulls_max_frac=0.5,
    )
    assert report.findings == [], report.to_text()
    assert report.checks["colunas"] == "ok"
