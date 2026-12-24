"""A fachada ``quantilica.analytics.lake`` repassa remendos aos módulos do código."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from quantilica.core.lake import DatasetDescriptor

import quantilica.analytics.lake as lake
from quantilica.analytics import lake_ponte


def _donos(nome: str) -> list[str]:
    return [
        modulo
        for modulo in lake_ponte.FAMILIA
        if modulo in sys.modules and nome in vars(sys.modules[modulo])
    ]


def test_remendo_em_nome_privado_vale_em_todos_os_modulos_que_o_usam(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    donos = _donos("_connect")
    assert len(donos) >= 2  # lake_duckdb (casa) e quem o importa
    original = lake._connect

    def falso(temp_dir):
        raise RuntimeError("remendado")

    monkeypatch.setattr(lake, "_connect", falso)
    assert all(vars(sys.modules[m])["_connect"] is falso for m in donos)
    monkeypatch.undo()
    assert all(vars(sys.modules[m])["_connect"] is original for m in donos)
    assert lake._connect is original


def test_remendo_de_constante_vale_para_quem_a_le(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lake, "_WIDE_CSV_COLUMNS", 7)
    for modulo in _donos("_WIDE_CSV_COLUMNS"):
        assert vars(sys.modules[modulo])["_WIDE_CSV_COLUMNS"] == 7


def test_atribuicao_direta_tambem_e_repassada() -> None:
    original = lake.sha256_file
    try:
        lake.sha256_file = lambda path: "0" * 64  # como o anp-fetcher faz
        for modulo in _donos("sha256_file"):
            assert vars(sys.modules[modulo])["sha256_file"]("x") == "0" * 64
    finally:
        lake.sha256_file = original
    assert all(
        vars(sys.modules[m])["sha256_file"] is original for m in _donos("sha256_file")
    )


def test_remendo_de_sha256_file_chega_na_escrita(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    csv = tmp_path / "a.csv"
    csv.write_text("x;y\n1;2\n", encoding="utf-8")
    vistos: list[str] = []

    def espia(path):
        vistos.append(Path(path).name)
        return "ab" * 32

    monkeypatch.setattr(lake, "sha256_file", espia)
    descriptor = DatasetDescriptor(
        source_id="s",
        dataset_id="d",
        alias="d",
        partition_keys=[],
        partition_types={},
    )
    writer = lake.LakeWriter(tmp_path / "lake" / "s" / "d", descriptor)
    writer.write_duckdb(csv, separator=";", converter="t")
    assert "a.csv" in vistos


def test_estado_do_scratch_fica_so_com_o_dono(monkeypatch: pytest.MonkeyPatch) -> None:
    from quantilica.analytics import lake_scratch

    assert "_scratch_configured" not in vars(lake)
    monkeypatch.setattr(lake, "_scratch_configured", False)
    assert lake_scratch._scratch_configured is False
    assert lake._scratch_configured is False
    lake_scratch._scratch_configured = True
    assert lake._scratch_configured is True
    assert "_scratch_configured" in dir(lake)


def test_classes_reexportadas_mantem_o_modulo_antigo() -> None:
    for nome in ("LakeWriter", "LakeError", "LakeWriteResult", "DatasetSpec"):
        classe = getattr(lake, nome)
        assert classe.__module__ == "quantilica.analytics.lake"
        assert repr(classe).startswith("<class 'quantilica.analytics.lake.")
