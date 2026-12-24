"""Fixa a superfície de ``quantilica.analytics.lake``.

Os conversores dos fetchers e o ``quantilica-ops`` importam (e às vezes
remendam) nomes deste módulo, públicos e privados. Os dados vêm de
``lake_superficie_dados`` e foram gerados antes de o módulo ser dividido: a
divisão não pode tirar, renomear nem mudar a assinatura de nada.
"""

from __future__ import annotations

import inspect
import re
import types

import lake_superficie_dados as dados
import pytest

import quantilica.analytics.lake as lake
from quantilica.analytics import lake_ponte


def _dunder(nome: str) -> bool:
    return nome.startswith("__") and nome.endswith("__")


def test_nomes_do_modulo_sao_os_mesmos() -> None:
    atuais = sorted(n for n in dir(lake) if not _dunder(n))
    assert atuais == dados.NOMES


def test_modulo_nao_declara_all() -> None:
    assert not hasattr(lake, "__all__")


#: Type names the interpreter itself renamed between versions (the recorded data
#: were taken on 3.14): ``typing.Literal`` up to 3.12, and ``X | Y`` up to 3.13.
_TIPOS_DO_INTERPRETADOR = {
    "_LiteralSpecialForm": "_TypedCacheSpecialForm",
    "UnionType": "Union",
}

#: Members written in C that classes inherit from builtins (``with_traceback``,
#: ``add_note``): whether they have a text signature, and which, depends on the
#: interpreter, not on this package.
_SEM_ASSINATURA = frozenset({"method_descriptor"})


def _tipo(objeto: object) -> str:
    nome = type(objeto).__name__
    return _TIPOS_DO_INTERPRETADOR.get(nome, nome)


def _membro(tipo: str, assinatura: str | None) -> tuple[str, str | None]:
    return (tipo, None if tipo in _SEM_ASSINATURA else assinatura)


@pytest.mark.parametrize("nome", dados.NOMES)
def test_tipo_de_cada_nome(nome: str) -> None:
    assert _tipo(getattr(lake, nome)) == dados.TIPOS[nome]


@pytest.mark.parametrize("nome", sorted(dados.ASSINATURAS))
def test_assinatura_de_funcoes_e_classes(nome: str) -> None:
    objeto = getattr(lake, nome)
    if isinstance(objeto, type):
        assert objeto.__module__ == lake.__name__
    else:
        assert (
            objeto.__module__ == lake.__name__
            or objeto.__module__ in lake_ponte.FAMILIA
        )
    esperado = dados.ASSINATURAS[nome]
    if esperado is None:
        with pytest.raises((TypeError, ValueError)):
            inspect.signature(objeto)
    else:
        assert str(inspect.signature(objeto)) == esperado


def _valor(objeto: object) -> tuple:
    if isinstance(objeto, re.Pattern):
        return ("pattern", objeto.pattern, objeto.flags)
    if isinstance(objeto, frozenset):
        return ("frozenset", sorted(map(repr, objeto)))
    if isinstance(objeto, dict):
        return ("dict", sorted(map(repr, objeto.items())))
    return (type(objeto).__name__, repr(objeto))


@pytest.mark.parametrize("nome", sorted(dados.CONSTANTES))
def test_valor_das_constantes(nome: str) -> None:
    assert _valor(getattr(lake, nome)) == tuple(dados.CONSTANTES[nome])


@pytest.mark.parametrize("classe", sorted(dados.METODOS))
def test_membros_e_assinaturas_das_classes(classe: str) -> None:
    cls = getattr(lake, classe)
    atuais = {}
    for nome in sorted(x for x in dir(cls) if not _dunder(x) or x == "__init__"):
        atributo = inspect.getattr_static(cls, nome)
        if isinstance(atributo, (staticmethod, classmethod)):
            funcao = atributo.__func__
        elif isinstance(atributo, property):
            funcao = atributo.fget
        else:
            funcao = atributo
        assinatura = None
        if callable(funcao):
            try:
                assinatura = str(inspect.signature(funcao))
            except (TypeError, ValueError):
                pass
        atuais[nome] = _membro(type(atributo).__name__, assinatura)
    esperado = {n: _membro(*v) for n, v in dados.METODOS[classe].items()}
    assert atuais == esperado


def test_reexportacao_e_a_mesma_funcao_em_todos_os_caminhos() -> None:
    from quantilica.analytics import (
        LakeWriter,
        check_dataset,
        convert_with_specs,
        scan_dataset,
    )

    assert LakeWriter is lake.LakeWriter
    assert check_dataset is lake.check_dataset
    assert scan_dataset is lake.scan_dataset
    assert convert_with_specs is lake.convert_with_specs
    assert isinstance(lake, types.ModuleType)


def test_estado_do_scratch_e_um_booleano_remendavel(monkeypatch) -> None:
    # O conftest já remenda este nome em todo teste; o que importa é que ele
    # exista e que o valor remendado valha para o código que o lê.
    assert isinstance(lake._scratch_configured, bool)
    monkeypatch.setattr(lake, "_scratch_configured", False)
    assert lake._scratch_configured is False
