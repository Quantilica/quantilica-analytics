"""Os módulos divididos reexportam tudo e repassam remendos a quem tem o código."""

from __future__ import annotations

import ast
import importlib
import pickle
import sys
from pathlib import Path

import pytest

FACHADAS = {
    "lake_audit": ("modelo", "varredura", "parquet", "origens"),
    "lake_build": ("base", "ambiente", "estado", "processos"),
    "lake_escrita_polars": ("largo",),
    "lake_tipos": (
        "base",
        "colunas",
        "regras",
        "sql",
        "polars",
        "falhas",
        "direto",
    ),
    "schema": ("tipos", "campo", "validacao"),
}


def _carregar(fachada: str):
    pacote = "quantilica.analytics"
    modulo = importlib.import_module(f"{pacote}.{fachada}")
    partes = [f"{pacote}.{fachada}_{parte}" for parte in FACHADAS[fachada]]
    return modulo, partes


@pytest.mark.parametrize("fachada", FACHADAS)
def test_nomes_vindos_das_partes_sao_reexportados_explicitamente(fachada: str) -> None:
    # ``from x import nome as nome``: sem isso o pyright de quem usa o pacote
    # (``py.typed``) trata o nome como privado do módulo.
    modulo, partes = _carregar(fachada)
    arvore = ast.parse(Path(modulo.__file__).read_text(encoding="utf-8"))
    vindos = [
        alias
        for no in arvore.body
        if isinstance(no, ast.ImportFrom) and no.module in partes
        for alias in no.names
    ]
    assert vindos
    assert [a.name for a in vindos if a.asname != a.name] == []


@pytest.mark.parametrize("fachada", FACHADAS)
def test_remendo_na_fachada_alcanca_as_partes(
    fachada: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    modulo, partes = _carregar(fachada)
    donos = {
        nome: [p for p in partes if vars(sys.modules[p]).get(nome) is valor]
        for nome, valor in vars(modulo).items()
        if not nome.startswith("__")
    }
    donos = {nome: quem for nome, quem in donos.items() if quem}
    assert donos
    for nome, quem in donos.items():
        original = getattr(modulo, nome)
        novo = object()
        monkeypatch.setattr(modulo, nome, novo)
        assert all(vars(sys.modules[p])[nome] is novo for p in quem), nome
        monkeypatch.undo()
        assert all(vars(sys.modules[p])[nome] is original for p in quem), nome


@pytest.mark.parametrize("fachada", FACHADAS)
def test_classes_e_funcoes_mantem_o_modulo_antigo(fachada: str) -> None:
    modulo, partes = _carregar(fachada)
    for nome, objeto in vars(modulo).items():
        if getattr(objeto, "__module__", None) in partes:
            pytest.fail(f"{nome} saiu com o __module__ da parte")
        if getattr(objeto, "__module__", None) == modulo.__name__:
            assert pickle.loads(pickle.dumps(objeto)) is objeto, nome


def test_remendo_em_lake_chega_ao_caminho_largo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from quantilica.analytics import lake, lake_escrita_polars_largo

    monkeypatch.setattr(lake, "_WIDE_CSV_COLUMNS", 7)
    assert lake_escrita_polars_largo._WIDE_CSV_COLUMNS == 7


@pytest.mark.parametrize("fachada", ["lake", *FACHADAS])
def test_fachada_vai_por_pickle_como_referencia(fachada: str) -> None:
    # A ponte troca a classe do módulo: sem ``__reduce__``, o ``cloudpickle``
    # (e o ``pickle``) não conseguem levar a fachada a outro processo.
    modulo = importlib.import_module(f"quantilica.analytics.{fachada}")
    assert pickle.loads(pickle.dumps(modulo)) is modulo
