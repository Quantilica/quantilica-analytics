"""Regressões da revisão final: tipo e nome das colunas reservadas, pl.Time."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_audit, lake_tipos
from quantilica.analytics.lake import LakeError, LakeWriter
from quantilica.analytics.schema import DataContract

PARTS = {"ano": "2024"}

MALHAS = """
[dataset]
id = "malhas"
contract_version = 1
max_invalid_frac = {frac}
{extras}
[[coluna]]
nome = "codigo_municipio_ibge"
nome_na_fonte = ["CD_MUN"]
tipo = "string"
"""

HORA = """
[dataset]
id = "hora"
contract_version = 1
max_invalid_frac = 0.9

[[coluna]]
nome = "hora_inicio"
nome_na_fonte = ["HoraInicio"]
tipo = "time"
formato = "hms_ou_hm"
"""


def malhas(frac: float = 0.001, extras: str = "") -> DataContract:
    return DataContract.from_toml(MALHAS.format(frac=frac, extras=extras))


def writer(root: Path, name: str = "lk") -> LakeWriter:
    return LakeWriter(
        root / name / "fonte" / "ds",
        DatasetDescriptor("fonte", "ds", "ds", ["ano"], {"ano": "varchar"}),
    )


def raw(root: Path, name: str) -> Path:
    path = root / "raw" / name
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_text(name)
    return path


def read(root: Path, name: str = "lk"):
    (path,) = (root / name).rglob("*.parquet")
    file = pq.ParquetFile(path)
    return file, file.read()


WKB = b"\x01\x01\x00\x00\x00" + b"\x01" * 16


# --- MÉDIO 3: tipo das colunas reservadas -------------------------------------------


def test_geom_wkb_texto_no_polars_e_erro_claro() -> None:
    frame = pl.DataFrame({"CD_MUN": ["1"], "geom_wkb": ["0101"]})
    with pytest.raises(lake_tipos.TiposError, match="geom_wkb precisa ser binário"):
        lake_tipos.conform_polars(frame, malhas())


def test_geom_wkb_binario_passa_e_original_tambem() -> None:
    frame = pl.DataFrame(
        {"CD_MUN": ["1"], "geom_wkb": [WKB], "geom_wkb_original": [WKB]}
    )
    out = lake_tipos.conform_polars(frame, malhas()).data
    assert out.schema["geom_wkb"] == pl.Binary
    assert out["geom_wkb_original"].to_list() == [WKB]


def test_bbox_numerico_vira_float64() -> None:
    frame = pl.DataFrame(
        {
            "CD_MUN": ["1", "2"],
            "bbox_minx": pl.Series([1, 2], dtype=pl.Int32),
            "bbox_miny": pl.Series([1.5, 2.5], dtype=pl.Float32),
            "bbox_maxx": pl.Series([1, 2], dtype=pl.Int64),
            "bbox_maxy": [1.25, 2.25],
        }
    )
    out = lake_tipos.conform_polars(frame, malhas()).data
    assert [out.schema[c] for c in out.columns[1:]] == [pl.Float64] * 4
    assert out["bbox_minx"].to_list() == [1.0, 2.0]
    assert out["bbox_miny"].to_list() == [1.5, 2.5]


def test_bbox_texto_vira_float64_e_conta_falhas() -> None:
    frame = pl.DataFrame({"CD_MUN": ["1", "2", "3"], "bbox_minx": ["1.5", "-2", "x"]})
    out = lake_tipos.conform_polars(frame, malhas(frac=0.5))
    assert out.data.schema["bbox_minx"] == pl.Float64
    assert out.data["bbox_minx"].to_list() == [1.5, -2.0, None]
    assert out.cast_nulls == {"bbox_minx": 1}
    with pytest.raises(lake_tipos.TiposError, match="bbox_minx"):
        lake_tipos.conform_polars(frame, malhas(frac=0.001))


@pytest.mark.parametrize("col", ["bbox_minx", "geom_wkb"])
def test_tipo_impossivel_de_reservada_e_erro(col: str) -> None:
    ruim = pl.Series(col, [True]) if col == "geom_wkb" else pl.Series(col, [WKB])
    frame = pl.DataFrame({"CD_MUN": ["1"]}).with_columns(ruim)
    with pytest.raises(lake_tipos.TiposError, match=col):
        lake_tipos.conform_polars(frame, malhas())


def test_geom_status_e_origem_ficam_string() -> None:
    frame = pl.DataFrame({"CD_MUN": ["1"], "geom_status": ["ok"], "_origem": ["a.csv"]})
    out = lake_tipos.conform_polars(frame, malhas()).data
    assert out.schema["geom_status"] == pl.String
    assert out.schema["_origem"] == pl.String


def test_duckdb_csv_geom_wkb_e_erro_e_bbox_vira_double(tmp_path: Path) -> None:
    csv = tmp_path / "a.csv"
    csv.write_text("CD_MUN;geom_wkb\n1;0101\n", encoding="utf-8")
    with pytest.raises(LakeError, match="geom_wkb precisa ser binário"):
        writer(tmp_path).write_duckdb(csv, partitions=PARTS, contract=malhas())
    ok = tmp_path / "b.csv"
    ok.write_text(
        "CD_MUN;bbox_minx;bbox_maxy;geom_status\n1;1.5;2;ok\n2;x;3,5;ruim\n",
        encoding="utf-8",
    )
    w = writer(tmp_path, "lk2")
    w.write_duckdb(ok, partitions=PARTS, contract=malhas(frac=0.9))
    file, table = read(tmp_path, "lk2")
    types = {f.name: str(f.type) for f in table.schema}
    assert types["bbox_minx"] == types["bbox_maxy"] == "double"
    assert types["geom_status"] == "string"
    assert table["bbox_minx"].to_pylist() == [1.5, None]
    meta = {k.decode(): v.decode() for k, v in file.schema_arrow.metadata.items()}
    assert json.loads(meta["quantilica.cast_nulls"]).get("bbox_minx") == 1
    over = tmp_path / "c.csv"
    over.write_text("CD_MUN;bbox_minx\n1;x\n", encoding="utf-8")
    with pytest.raises(LakeError, match="bbox_minx"):
        writer(tmp_path, "lk3").write_duckdb(over, partitions=PARTS, contract=malhas())


def test_auditoria_nao_acusa_o_que_o_motor_grava(tmp_path: Path) -> None:
    ok = tmp_path / "b.csv"
    ok.write_text("CD_MUN;bbox_minx\n1;1.5\n", encoding="utf-8")
    writer(tmp_path).write_duckdb(ok, partitions=PARTS, contract=malhas())
    report = lake_audit(
        tmp_path / "lk", converters={}, readers=False, checks_de_colunas=True
    )
    assert report.findings == [], report.to_text()


# --- MÉDIO 4: nome reservado com outra caixa ----------------------------------------


@pytest.mark.parametrize("extras", ["", 'colunas_extras = "manter_normalizada"'])
def test_reservada_com_outra_caixa_passa_com_o_nome_canonico(extras: str) -> None:
    frame = pl.DataFrame(
        {
            "CD_MUN": ["1"],
            "GEOM_WKB": [WKB],
            "Bbox_MinX": [1.5],
            "Geom Status": ["ok"],
        }
    )
    out = lake_tipos.conform_polars(frame, malhas(extras=extras)).data
    assert out.columns == [
        "codigo_municipio_ibge",
        "geom_wkb",
        "bbox_minx",
        "geom_status",
    ]
    assert out.schema["geom_wkb"] == pl.Binary


def test_duas_fontes_para_a_mesma_reservada_e_erro() -> None:
    frame = pl.DataFrame({"CD_MUN": ["1"], "geom_wkb": [WKB], "GEOM_WKB": [WKB]})
    with pytest.raises(lake_tipos.TiposError, match="geom_wkb"):
        lake_tipos.conform_polars(frame, malhas())


def test_extra_binaria_nao_utf8_vira_tipos_error_e_nao_compute_error() -> None:
    frame = pl.DataFrame({"CD_MUN": ["1"], "Blob": [b"\xff\xfe\x00"]})
    contract = malhas(extras='colunas_extras = "manter_normalizada"')
    with pytest.raises(lake_tipos.TiposError):
        lake_tipos.conform_polars(frame, contract)


def test_write_group_tipado_recusa_reservada_com_tipo_errado(tmp_path: Path) -> None:
    from quantilica.analytics.lake import GroupMember

    contract = malhas()
    member = GroupMember(
        raw(tmp_path, "m0.csv"),
        pl.DataFrame({"codigo_municipio_ibge": ["1"], "geom_wkb": ["0101"]}),
        columns={"uf": "u0"},
        contract=contract,
    )
    with pytest.raises(LakeError, match="geom_wkb precisa ser binário"):
        writer(tmp_path).write_group("g", [member], partitions=PARTS)
    ok = GroupMember(
        raw(tmp_path, "m1.csv"),
        pl.DataFrame(
            {"codigo_municipio_ibge": ["1"], "bbox_minx": [1.5], "geom_wkb": [WKB]}
        ),
        columns={"uf": "u1"},
        contract=contract,
    )
    writer(tmp_path, "lk2").write_group("g", [ok], partitions=PARTS)
    _, table = read(tmp_path, "lk2")
    assert str(table.schema.field("bbox_minx").type) == "double"
    assert str(table.schema.field("geom_wkb").type) == "binary"
