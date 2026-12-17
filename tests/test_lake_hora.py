"""Tipo ``time`` (hora do dia) do contrato tipado: contrato, motores, auditoria."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_audit, lake_tipos
from quantilica.analytics.lake import GroupMember, LakeWriter
from quantilica.analytics.lake_nomes import (
    tipo_logico_de_arrow,
    tipos_logicos_esperados,
    verificar_nome,
)
from quantilica.analytics.lake_parquet import plain_schema
from quantilica.analytics.schema import (
    ContratoInvalido,
    DataContract,
    Field,
    parse_type,
    type_name,
)

PARTS = {"ano": "2024"}

TOML = """
[dataset]
id = "monitoramento"
contract_version = 1
max_invalid_frac = 0.9

[[coluna]]
nome = "hora_inicio"
nome_na_fonte = ["HoraInicio"]
tipo = "time"
formato = "hms_ou_hm"
sentinelas = ["--:--"]

[[coluna]]
nome = "hora_fim"
nome_na_fonte = ["HoraFim"]
tipo = "time"
formato = "hm"

[[coluna]]
nome = "hora_ausente"
tipo = "time"
formato = ["hm", "hms"]
"""


def _contract() -> DataContract:
    return DataContract.from_toml(TOML)


def _toml_time(extra: str) -> str:
    return '[dataset]\nid = "t"\n[[coluna]]\nnome = "hora_x"\ntipo = "time"\n' + extra


# --- contrato -------------------------------------------------------------------------


def test_tipo_time_no_contrato_ida_e_volta_e_sha() -> None:
    c = _contract()
    assert parse_type("time") == pl.Time
    assert type_name(pl.Time) == "time"
    assert [f.tipo for f in c.fields] == ["time"] * 3
    assert c.fields[2].formato == ("hm", "hms")
    texto = c.to_toml()
    c2 = DataContract.from_toml(texto)
    assert c2.to_toml() == texto and c2.sha256() == c.sha256()
    muda = DataContract.from_toml(TOML.replace('formato = "hm"', 'formato = "hms"'))
    assert muda.sha256() != c.sha256()


@pytest.mark.parametrize(
    "extra,mensagem",
    [
        ("", "exige formato"),
        ('formato = "iso"', "iso"),
        ('formato = "dmy"', "dmy"),
        ('formato = ["hm", "hm"]', "repetido"),
        ("formato = []", "exige formato"),
    ],
)
def test_time_exige_formato_valido(extra: str, mensagem: str) -> None:
    with pytest.raises(ContratoInvalido, match=mensagem):
        DataContract.from_toml(_toml_time(extra))


def test_time_formatos_validos_e_formato_de_data_em_time_e_recusado() -> None:
    for fmt in ("hms", "hm", "hms_ou_hm"):
        c = DataContract.from_toml(_toml_time(f'formato = "{fmt}"'))
        assert c.fields[0].formato == fmt
    # os formatos de hora não valem para date nem timestamp
    for tipo in ("date", "timestamp"):
        toml = _toml_time('formato = "hm"').replace('"time"', f'"{tipo}"')
        with pytest.raises(ContratoInvalido, match="hm"):
            DataContract.from_toml(toml)


def test_time_field_python_e_arrow() -> None:
    f = Field("hora_x", pl.Time, tipo="time", formato="hm")
    assert str(f.to_arrow().type).startswith("time64")


# --- motores --------------------------------------------------------------------------


def _writer(tmp_path: Path, motor: str) -> LakeWriter:
    return LakeWriter(
        tmp_path / motor / "fonte" / "monitoramento",
        DatasetDescriptor(
            "fonte", "monitoramento", "monitoramento", ["ano"], {"ano": "varchar"}
        ),
    )


def _read(tmp_path: Path, motor: str):
    (path,) = (tmp_path / motor).rglob("*.parquet")
    file = pq.ParquetFile(path)
    return file, file.read()


CSV = "HoraInicio;HoraFim\n13:45:30;08:00\n9:05;x\n--:--;23:59\n24:00:00;00:00\n"


def test_write_duckdb_e_polars_gravam_time64_us(tmp_path: Path) -> None:
    csv = tmp_path / "x.csv"
    csv.write_text(CSV, encoding="utf-8")
    contract = _contract()
    _writer(tmp_path, "duckdb").write_duckdb(csv, partitions=PARTS, contract=contract)
    frame = pl.read_csv(csv, separator=";", infer_schema=False)
    _writer(tmp_path, "polars").write_polars(
        frame, csv, partitions=PARTS, contract=contract
    )
    T = dt.time
    for motor in ("duckdb", "polars"):
        file, table = _read(tmp_path, motor)
        assert [str(t) for t in table.schema.types] == ["time64[us]"] * 3, motor
        assert table["hora_inicio"].to_pylist() == [T(13, 45, 30), T(9, 5), None, None]
        assert table["hora_fim"].to_pylist() == [T(8, 0), None, T(23, 59), T(0, 0)]
        assert table["hora_ausente"].to_pylist() == [None] * 4
        meta = {k.decode(): v.decode() for k, v in file.schema_arrow.metadata.items()}
        assert json.loads(meta["quantilica.cast_nulls"]) == {
            "hora_inicio": 1,
            "hora_fim": 1,
        }
        assert json.loads(meta["quantilica.missing_columns"]) == ["hora_ausente"]
        assert meta["quantilica.schema_version"] == "2"


def test_time_acima_do_limite_derruba_com_exemplos() -> None:
    c = DataContract.from_toml(
        TOML.replace("max_invalid_frac = 0.9", "max_invalid_frac = 0.1")
    )
    frame = pl.DataFrame(
        {"HoraInicio": ["10:00", "24:00:00", "xx"], "HoraFim": ["1:1"] * 3}
    )
    with pytest.raises(lake_tipos.TiposError, match="hora_inicio") as err:
        lake_tipos.conform_polars(frame, c)
    assert "24:00:00" in str(err.value) and "hms_ou_hm" in str(err.value)


def test_conform_polars_coluna_ja_time() -> None:
    frame = pl.DataFrame(
        {"hora_inicio": [dt.time(1, 2, 3)], "hora_fim": [dt.time(4, 5)]},
        schema={"hora_inicio": pl.Time, "hora_fim": pl.Time},
    )
    out = lake_tipos.conform_polars(frame, _contract())
    assert out.data["hora_inicio"].to_list() == [dt.time(1, 2, 3)]
    assert out.cast_nulls == {} and out.missing == ["hora_ausente"]


def test_plain_schema_normaliza_time_para_us() -> None:
    schema = pa.schema(
        [("a", pa.time64("ns")), ("b", pa.time32("s")), ("c", pa.time64("us"))]
    )
    assert [str(f.type) for f in plain_schema(schema)] == ["time64[us]"] * 3


def test_write_group_com_time(tmp_path: Path) -> None:
    contract = _contract()
    members = []
    for i in range(2):
        raw = tmp_path / "raw" / f"m{i}.csv"
        raw.parent.mkdir(exist_ok=True)
        raw.write_text(f"m{i}")
        frame = pl.DataFrame({"HoraInicio": [f"1{i}:00"], "HoraFim": ["08:00"]})
        out = lake_tipos.conform_polars(frame, contract)
        members.append(
            GroupMember(
                raw,
                out.data,
                columns={"uf": f"u{i}"},
                contract=contract,
                cast_nulls=out.cast_nulls,
                missing_columns=out.missing,
            )
        )
    _writer(tmp_path, "g").write_group("g", members, partitions=PARTS)
    _, table = _read(tmp_path, "g")
    assert str(table.schema.field("hora_inicio").type) == "time64[us]"
    assert sorted(table["hora_inicio"].to_pylist()) == [dt.time(10), dt.time(11)]


# --- nomes e auditoria ----------------------------------------------------------


def test_nomes_hora_esperam_time() -> None:
    assert tipos_logicos_esperados("hora_inicio") == frozenset({"time"})
    assert tipos_logicos_esperados("data_hora_situacao") == frozenset({"timestamp"})
    assert tipos_logicos_esperados("data_hora") == frozenset({"timestamp"})
    assert tipo_logico_de_arrow("time64[us]") == "time"
    assert tipo_logico_de_arrow("time32[s]") == "time"
    assert tipo_logico_de_arrow("timestamp[us]") == "timestamp"
    assert verificar_nome("hora_inicio") == []


def _write(lake: Path, name: str, table: pa.Table) -> None:
    meta = {
        "quantilica.origin_file": f"{name}.csv",
        "quantilica.origin_sha256": "a" * 64,
        "quantilica.schema_version": "2",
    }
    path = lake / "fonte" / "dados" / f"{name}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table.replace_schema_metadata(meta), path)


def _audit(lake: Path):
    return lake_audit(lake, converters={}, readers=False, checks_de_colunas=True)


def test_auditoria_aceita_time_e_acusa_hora_como_texto(tmp_path: Path) -> None:
    ok = tmp_path / "ok"
    _write(ok, "a", pa.table({"hora_inicio": pa.array([36000000000], pa.time64("us"))}))
    report = _audit(ok)
    assert report.findings == [], report.to_text()
    ruim = tmp_path / "ruim"
    _write(ruim, "a", pa.table({"hora_inicio": pa.array(["10:00"], pa.string())}))
    report = _audit(ruim)
    assert [f.category for f in report.findings] == ["tipo_proibido"]
    assert "time" in report.findings[0].message
