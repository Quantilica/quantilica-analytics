"""Regressões da revisão final: write_member, time, colunas reservadas tipadas."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import GroupMember, LakeError, LakeWriter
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


# --- ALTO 1: write_member não apaga `_origem` da fonte ------------------------------


@pytest.mark.parametrize("nome", ["_origem", "_ORIGEM", "_Origem"])
@pytest.mark.parametrize("tipado", [True, False])
def test_write_member_recusa_origem_vinda_da_fonte(
    tmp_path: Path, nome: str, tipado: bool
) -> None:
    frame = pl.DataFrame({"CD_MUN": ["1"], nome: ["x"]})
    with pytest.raises(LakeError, match="provenance column"):
        writer(tmp_path).write_member(
            frame,
            raw(tmp_path, "m0.csv"),
            group_key="g",
            partitions=PARTS,
            member_columns={"uf": "u0"},
            contract=malhas() if tipado else None,
        )


# --- MÉDIO 2: write_member mantém time64[us] ----------------------------------------


def test_write_member_depois_do_grupo_mantem_time64_us(tmp_path: Path) -> None:
    contract = DataContract.from_toml(HORA)
    w = writer(tmp_path)
    members = []
    for i in range(2):
        out = lake_tipos.conform_polars(
            pl.DataFrame({"HoraInicio": [f"1{i}:00"]}), contract
        )
        members.append(
            GroupMember(
                raw(tmp_path, f"m{i}.csv"),
                out.data,
                columns={"uf": f"u{i}"},
                contract=contract,
            )
        )
    w.write_group("g", members, partitions=PARTS)
    w.write_member(
        pl.DataFrame({"HoraInicio": ["23:30:15"]}),
        raw(tmp_path, "m2.csv"),
        group_key="g",
        partitions=PARTS,
        member_columns={"uf": "u2"},
        contract=contract,
    )
    _, table = read(tmp_path)
    assert str(table.schema.field("hora_inicio").type) == "time64[us]"
    assert sorted(table["hora_inicio"].to_pylist()) == [
        dt.time(10),
        dt.time(11),
        dt.time(23, 30, 15),
    ]


def test_write_member_sozinho_grava_time64_us(tmp_path: Path) -> None:
    contract = DataContract.from_toml(HORA)
    writer(tmp_path).write_member(
        pl.DataFrame({"HoraInicio": ["10:00"]}),
        raw(tmp_path, "m0.csv"),
        group_key="g",
        partitions=PARTS,
        member_columns={"uf": "u0"},
        contract=contract,
    )
    _, table = read(tmp_path)
    assert str(table.schema.field("hora_inicio").type) == "time64[us]"


# --- BAIXO 5: pl.Time com fração abaixo de 1 µs -------------------------------------


def test_time_polars_com_nanossegundos_conta_falha() -> None:
    contract = DataContract.from_toml(HORA)
    ns = pl.Series("hora_inicio", [3_723_000_000_001, 3_723_000_000_000]).cast(pl.Time)
    out = lake_tipos.conform_polars(pl.DataFrame({"hora_inicio": ns}), contract)
    assert out.data["hora_inicio"].to_list() == [None, dt.time(1, 2, 3)]
    assert out.cast_nulls == {"hora_inicio": 1}
    estrito = DataContract.from_toml(
        HORA.replace("max_invalid_frac = 0.9", "max_invalid_frac = 0.1")
    )
    with pytest.raises(lake_tipos.TiposError, match="hora_inicio"):
        lake_tipos.conform_polars(pl.DataFrame({"hora_inicio": ns}), estrito)
