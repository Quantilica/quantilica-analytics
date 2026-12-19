"""``write_member`` sobre um arquivo agrupado em formato legado (sem contrato).

O membro novo, de mesma chave, chega conformado pelo contrato (colunas renomeadas):
as colunas legadas do membro substituído não podem sobreviver no arquivo nem
quebrar a gravação.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics.lake import META_SCHEMA_VERSION, LakeError, LakeWriter
from quantilica.analytics.schema import DataContract

PARTS = {"ano": "2024"}
KW = {"group_key": "g", "partitions": PARTS}
TOML = """
[dataset]
id = "leg"
contract_version = 1
[[coluna]]
nome = "nome_x"
nome_na_fonte = ["x"]
tipo = "string"
"""
OUTRO = TOML.replace('id = "leg"', 'id = "outro"')


def _writer(lake: Path, force: bool = False) -> LakeWriter:
    return LakeWriter(
        lake / "src" / "ds",
        DatasetDescriptor(
            source_id="src",
            dataset_id="ds",
            alias="ds",
            partition_keys=["ano"],
            partition_types={"ano": "varchar"},
        ),
        force=force,
    )


def _raw(tmp_path: Path, name: str) -> Path:
    path = tmp_path / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(name, encoding="utf-8")
    return path


def _frame(*values: str) -> pl.DataFrame:
    return pl.DataFrame({"x": list(values)})


def _members(path: Path) -> dict:
    raw = pq.ParquetFile(path).metadata.metadata
    return json.loads(raw[b"quantilica.members"])


def _legado(tmp_path: Path, lake: Path, *chaves: str) -> None:
    """Grava os membros ``chaves`` sem contrato (formato antigo)."""
    for chave in chaves:
        _writer(lake).write_member(
            _frame(f"antigo-{chave}"),
            _raw(tmp_path, f"{chave}.json"),
            member_key=chave,
            **KW,
        )


def test_mesma_chave_legada_e_regravada_so_com_o_membro_tipado(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _legado(tmp_path, lake, "m")
    res = _writer(lake).write_member(
        _frame("novo"),
        _raw(tmp_path, "m.json"),
        member_key="m",
        contract=DataContract.from_toml(TOML),
        **KW,
    )
    assert res.status == "converted"
    out = res.outputs[0]
    assert pq.read_schema(out).names == ["nome_x", "_origem"]
    assert pl.read_parquet(out).to_dicts() == [{"nome_x": "novo", "_origem": "m"}]
    assert list(_members(out)) == ["m"]
    assert META_SCHEMA_VERSION in {
        k.decode() for k in pq.ParquetFile(out).metadata.metadata
    }


def test_mesma_chave_legada_com_force(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _legado(tmp_path, lake, "m")
    res = _writer(lake, force=True).write_member(
        _frame("novo"),
        _raw(tmp_path, "m.json"),
        member_key="m",
        contract=DataContract.from_toml(TOML),
        **KW,
    )
    out = res.outputs[0]
    assert pq.read_schema(out).names == ["nome_x", "_origem"]
    assert pl.read_parquet(out)["nome_x"].to_list() == ["novo"]


def test_mesma_chave_tipada_regravada_sem_contrato(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    contract = DataContract.from_toml(TOML)
    _writer(lake).write_member(
        _frame("novo"),
        _raw(tmp_path, "m.json"),
        member_key="m",
        contract=contract,
        **KW,
    )
    res = _writer(lake).write_member(
        _frame("velho"), _raw(tmp_path, "m2.json"), member_key="m", **KW
    )
    out = res.outputs[0]
    assert pq.read_schema(out).names == ["x", "_origem"]
    assert META_SCHEMA_VERSION not in {
        k.decode() for k in pq.ParquetFile(out).metadata.metadata
    }


def test_mesma_chave_com_outro_contrato(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _writer(lake).write_member(
        _frame("a"),
        _raw(tmp_path, "m.json"),
        member_key="m",
        contract=DataContract.from_toml(TOML),
        **KW,
    )
    res = _writer(lake).write_member(
        _frame("b"),
        _raw(tmp_path, "m2.json"),
        member_key="m",
        contract=DataContract.from_toml(OUTRO),
        **KW,
    )
    assert pl.read_parquet(res.outputs[0])["nome_x"].to_list() == ["b"]
    assert list(_members(res.outputs[0])) == ["m"]


def test_outros_membros_legados_recusam_o_tipado(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _legado(tmp_path, lake, "m", "n")
    kw = {
        "member_key": "m",
        "contract": DataContract.from_toml(TOML),
        **KW,
    }
    with pytest.raises(LakeError, match=r"mistura membros tipados.*force=True"):
        _writer(lake).write_member(_frame("novo"), _raw(tmp_path, "m.json"), **kw)
    # nada foi alterado
    assert sorted(_members(lake / "src" / "ds" / "ano=2024" / "g.parquet")) == [
        "m",
        "n",
    ]


def test_outros_membros_legados_com_force_ficam_so_com_o_novo(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _legado(tmp_path, lake, "m", "n")
    res = _writer(lake, force=True).write_member(
        _frame("novo"),
        _raw(tmp_path, "m.json"),
        member_key="m",
        contract=DataContract.from_toml(TOML),
        **KW,
    )
    out = res.outputs[0]
    assert pq.read_schema(out).names == ["nome_x", "_origem"]
    assert list(_members(out)) == ["m"]
