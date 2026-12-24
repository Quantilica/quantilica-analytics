"""A fachada ``quantilica.analytics.lake`` repassa remendos aos módulos do código."""

from __future__ import annotations

import importlib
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


def test_estado_e_restaurado_por_quem_desfaz_apagando() -> None:
    """Undoing a patch of a state name must give the owner its value back.

    ``lake`` holds no copy of the names of ``ESTADO``. A patcher that finds no
    entry in ``vars(lake)`` and no data descriptor on its type undoes the patch
    with ``delattr`` (pytest >= 9.2 does), which would delete the name from its
    owner; the data descriptor makes it restore the old value with ``setattr``.
    """
    from quantilica.analytics import lake_ponte, lake_scratch

    for nome in lake_ponte.ESTADO:
        descritor = vars(type(lake)).get(nome)
        assert hasattr(type(descritor), "__set__"), nome
        assert hasattr(type(descritor), "__delete__"), nome

    antes = lake_scratch._scratch_configured
    remendo = pytest.MonkeyPatch()
    remendo.setattr(lake, "_scratch_configured", not antes)
    assert lake_scratch._scratch_configured is (not antes)
    remendo.undo()
    assert lake_scratch._scratch_configured is antes
    assert lake._scratch_configured is antes
    assert "_scratch_configured" not in vars(lake)


def test_classes_reexportadas_mantem_o_modulo_antigo() -> None:
    for nome in ("LakeWriter", "LakeError", "LakeWriteResult", "DatasetSpec"):
        classe = getattr(lake, nome)
        assert classe.__module__ == "quantilica.analytics.lake"
        assert repr(classe).startswith("<class 'quantilica.analytics.lake.")


def test_delattr_e_desfazer_devolvem_o_nome_a_todos_os_donos(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    donos = _donos("_connect")
    assert len(donos) >= 2
    original = lake._connect
    monkeypatch.delattr(lake, "_connect")
    assert not hasattr(lake, "_connect")
    assert all("_connect" not in vars(sys.modules[m]) for m in donos)
    monkeypatch.undo()
    assert lake._connect is original
    assert _donos("_connect") == donos
    assert all(vars(sys.modules[m])["_connect"] is original for m in donos)


def test_setattr_depois_de_delattr_alcanca_todos_os_donos(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    donos = _donos("_connect")
    original = lake._connect
    monkeypatch.delattr(lake, "_connect")
    monkeypatch.setattr(lake, "_connect", 42, raising=False)
    assert all(vars(sys.modules[m])["_connect"] == 42 for m in donos)
    monkeypatch.undo()
    assert all(vars(sys.modules[m])["_connect"] is original for m in donos)
    assert lake._connect is original


def test_nome_que_so_existe_na_fachada_nao_vai_para_os_modulos(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    nome = "_nome_so_da_fachada_do_teste"
    assert not hasattr(lake, nome)
    monkeypatch.setattr(lake, nome, 1, raising=False)
    assert lake._nome_so_da_fachada_do_teste == 1
    assert _donos(nome) == []
    monkeypatch.undo()
    assert not hasattr(lake, nome)
    assert _donos(nome) == []


def test_nome_importado_com_outro_objeto_nao_e_repassado() -> None:
    # ``lake_audit`` e ``lake_build`` não fazem parte da família: não recebem
    # remendos da fachada, mesmo com nome igual a um da família.
    from quantilica.analytics import lake_audit

    assert "quantilica.analytics.lake_audit" not in lake_ponte.FAMILIA
    original = vars(lake_audit).get("_check_readers")
    assert original is not lake._check_readers
    lake._check_readers, anterior = original, lake._check_readers
    try:
        assert vars(lake_audit).get("_check_readers") is original
    finally:
        lake._check_readers = anterior


def test_reload_da_fachada_nao_repassa_atributos_de_modulo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    antes = {
        nome: (
            vars(sys.modules[nome])["__name__"],
            vars(sys.modules[nome]).get("__file__"),
            sys.modules[nome].__spec__.name,
        )
        for nome in lake_ponte.FAMILIA
    }
    donos = _donos("_connect")
    original = lake._connect
    importlib.reload(lake)
    try:
        for nome in lake_ponte.FAMILIA:
            modulo = sys.modules[nome]
            assert (
                modulo.__name__,
                getattr(modulo, "__file__", None),
                modulo.__spec__.name,
            ) == antes[nome]
        assert lake.__name__ == "quantilica.analytics.lake"
        assert lake.__spec__.name == "quantilica.analytics.lake"
        assert type(lake).__name__ == "_Fachada"
        # um remendo feito depois do reload ainda chega aos donos
        assert _donos("_connect") == donos
        monkeypatch.setattr(lake, "_connect", 42)
        assert all(vars(sys.modules[m])["_connect"] == 42 for m in donos)
        monkeypatch.undo()
        assert all(vars(sys.modules[m])["_connect"] is original for m in donos)
    finally:
        monkeypatch.undo()
