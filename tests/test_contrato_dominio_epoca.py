"""``dominios_por_epoca``: a tabela de domínio que muda com o ano (ou mês) da linha."""

from __future__ import annotations

import pytest

from quantilica.analytics.contrato_dominio import Epoca
from quantilica.analytics.schema import ContratoInvalido, DataContract

BASE = """[dataset]
id = "g"
contract_version = 1
[[coluna]]
nome = "c"
tipo = "string"
{extra}
"""

DUAS = (
    'dominios_por_epoca = [{dominio = "d-x/a", ate = "1999-10"}, '
    '{dominio = "d-x/b", desde = "1999-11", ate = "2007"}]'
)


def _c(extra: str = "") -> DataContract:
    return DataContract.from_toml(BASE.format(extra=extra))


def test_le_as_epocas() -> None:
    assert _c(DUAS).fields[0].dominios_por_epoca == (
        Epoca("d-x/a", ate="1999-10"),
        Epoca("d-x/b", desde="1999-11", ate="2007"),
    )


def test_nao_entra_no_sha256_e_volta_pelo_to_toml() -> None:
    com = _c(DUAS)
    assert com.sha256() == _c().sha256()
    lido = DataContract.from_toml(com.to_toml())
    assert lido.fields[0].dominios_por_epoca == com.fields[0].dominios_por_epoca


def test_posicao_e_tamanho_valem_com_epocas() -> None:
    campo = _c(DUAS + "\ndominio_posicao = 1\ndominio_tamanho = 2").fields[0]
    assert (campo.dominio_posicao, campo.dominio_tamanho) == (1, 2)


@pytest.mark.parametrize(
    ("itens", "erro"),
    [
        ('{dominio = "d-x/a"}', "desde ou ate"),
        ('{dominio = "semBarra", desde = "2000"}', "<dataset>/<tabela>"),
        ('{dominio = "d-x/a", desde = "00"}', "AAAA"),
        ('{dominio = "d-x/a", desde = "2000-13"}', "AAAA"),
        ('{dominio = "d-x/a", desde = 2000}', "AAAA"),
        ('{dominio = "d-x/a", desde = "2001", ate = "2000"}', "posterior"),
        (
            '{dominio = "d-x/a", ate = "2000"}, {dominio = "d-x/b", desde = "2000"}',
            "sobrepõ",
        ),
        (
            '{dominio = "d-x/a", desde = "2000"}, {dominio = "d-x/b", ate = "1999"}',
            "ordem",
        ),
        (
            '{dominio = "d-x/a", ate = "1999"}, {dominio = "d-x/b", desde = "1999-12"}',
            "sobrepõ",
        ),
        ('{dominio = "d-x/a", desde = "2000", vigencia = "x"}', "desconhecid"),
        ('"d-x/a"', "tabela"),
    ],
)
def test_recusa(itens: str, erro: str) -> None:
    with pytest.raises(ContratoInvalido, match=erro):
        _c(f"dominios_por_epoca = [{itens}]")


@pytest.mark.parametrize(
    "outra", ['dominio = "d-x/a"', 'dominios_agrupamento = ["d-x/g"]']
)
def test_nao_convive_com_dominio_fixo_nem_agrupamento(outra: str) -> None:
    with pytest.raises(ContratoInvalido, match="dominios_por_epoca"):
        _c(f"{DUAS}\n{outra}")
