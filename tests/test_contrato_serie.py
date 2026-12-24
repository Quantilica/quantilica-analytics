"""Série anual no contrato de colunas: definição, resolução, hash e TOML."""

from __future__ import annotations

import builtins
import time
from dataclasses import replace

import pyarrow as pa
import pytest

from quantilica.analytics import contrato_serie, lake_tipos
from quantilica.analytics.schema import ContratoInvalido, DataContract

SERIE = """
[[coluna]]
nome = "valor_ano_{ano}"
nome_na_fonte = ["ANO {ano}"]
anos = [2000, 2099]
tipo = "float64"
separador_decimal = ","
descricao = "Valor em {ano}."
"""


def _toml(*blocos: str, extras: str = "erro") -> str:
    cabeca = f'[dataset]\nid = "teste"\ncolunas_extras = "{extras}"\n'
    return cabeca + "".join(blocos)


def _col(nome: str, fonte: str | None = None, tipo: str = "string") -> str:
    linhas = ["", "[[coluna]]", f'nome = "{nome}"']
    if fonte is not None:
        linhas.append(f'nome_na_fonte = ["{fonte}"]')
    linhas.append(f'tipo = "{tipo}"')
    return "\n".join(linhas) + "\n"


def _serie(**campos: str) -> str:
    """Um bloco de série; ``campos`` troca linhas inteiras (``anos = [...]``)."""
    base = {
        "nome": 'nome = "valor_ano_{ano}"',
        "fonte": 'nome_na_fonte = ["ANO {ano}"]',
        "anos": "anos = [2000, 2099]",
        "tipo": 'tipo = "float64"',
    }
    base.update(campos)
    return "\n[[coluna]]\n" + "\n".join(base.values()) + "\n"


def _contrato(extras: str = "erro") -> DataContract:
    return DataContract.from_toml(
        _toml(_col("codigo"), SERIE, _col("observacao"), extras=extras)
    )


def _nomes(contract: DataContract) -> list[str]:
    return [f.name for f in contract.fields]


# --- leitura e definição ------------------------------------------------------------


def test_serie_e_um_field_com_anos_e_fields_continua_o_declarado() -> None:
    contrato = _contrato()
    assert _nomes(contrato) == ["codigo", "valor_ano_{ano}", "observacao"]
    serie = contrato.fields[1]
    assert serie.anos == (2000, 2099)
    assert serie.description == "Valor em {ano}."


@pytest.mark.parametrize(
    "anos",
    ["[2000]", "[2000, 2001, 2002]", '"2000"', "[2000, 2099.5]", "[true, 2099]"],
)
def test_anos_tem_de_ser_dois_inteiros(anos: str) -> None:
    with pytest.raises(ContratoInvalido, match=r"anos deve ser \[primeiro, ultimo\]"):
        DataContract.from_toml(_toml(_serie(anos=f"anos = {anos}")))


@pytest.mark.parametrize("anos", ["[999, 2000]", "[2000, 10000]", "[2010, 2000]"])
def test_anos_tem_de_ficar_em_quatro_digitos_e_em_ordem(anos: str) -> None:
    with pytest.raises(ContratoInvalido, match="1000 <= primeiro <= ultimo <= 9999"):
        DataContract.from_toml(_toml(_serie(anos=f"anos = {anos}")))


@pytest.mark.parametrize("nome", ["valor_ano", "valor_{ano}_{ano}"])
def test_marcador_exatamente_uma_vez_no_nome(nome: str) -> None:
    with pytest.raises(ContratoInvalido, match=r"\{ano\} deve aparecer exatamente"):
        DataContract.from_toml(_toml(_serie(nome=f'nome = "{nome}"')))


@pytest.mark.parametrize("fonte", ["ANO", "{ano} a {ano}"])
def test_marcador_exatamente_uma_vez_em_cada_nome_na_fonte(fonte: str) -> None:
    linha = f'nome_na_fonte = ["ANO {{ano}}", "{fonte}"]'
    with pytest.raises(ContratoInvalido, match=r"exatamente uma vez no nome na fonte"):
        DataContract.from_toml(_toml(_serie(fonte=linha)))


def test_nome_com_ano_obedece_a_regra_de_nomes() -> None:
    with pytest.raises(ContratoInvalido, match="nome fora do padrão"):
        DataContract.from_toml(_toml(_serie(nome='nome = "Valor_{ano}"')))
    longo = "a" * 60 + "_{ano}"
    with pytest.raises(ContratoInvalido, match="no máximo 63"):
        DataContract.from_toml(_toml(_serie(nome=f'nome = "{longo}"')))


def test_marcador_fora_de_serie_e_erro() -> None:
    with pytest.raises(ContratoInvalido, match=r"\{ano\} só vale numa coluna com anos"):
        DataContract.from_toml(_toml(_col("valor_{ano}")))
    with pytest.raises(ContratoInvalido, match=r"\{ano\} só vale numa coluna com anos"):
        DataContract.from_toml(_toml(_col("valor", fonte="ANO {ano}")))


def test_coluna_comum_nao_pode_ter_nome_que_a_serie_produz() -> None:
    with pytest.raises(ContratoInvalido, match="tem nome que a série também produz"):
        DataContract.from_toml(_toml(SERIE, _col("valor_ano_2010")))
    # fora da faixa da série não há conflito
    DataContract.from_toml(_toml(SERIE, _col("valor_ano_1999")))


def test_coluna_comum_nao_pode_ter_nome_na_fonte_que_a_serie_produz() -> None:
    with pytest.raises(ContratoInvalido, match="também seria produzido pela série"):
        DataContract.from_toml(_toml(SERIE, _col("outra", fonte="Ano 2010")))
    # a pontuação não muda a chave de casamento
    with pytest.raises(ContratoInvalido, match="também seria produzido pela série"):
        DataContract.from_toml(_toml(SERIE, _col("ano_2010")))
    DataContract.from_toml(_toml(SERIE, _col("outra", fonte="ANO 2100")))


def test_duas_series_nao_produzem_o_mesmo_nome() -> None:
    outra = _serie(nome='nome = "valor_ano_{ano}"', anos="anos = [2050, 2060]")
    with pytest.raises(ContratoInvalido, match="produz o mesmo nome no lake"):
        DataContract.from_toml(_toml(SERIE, outra))
    outra_fonte = _serie(nome='nome = "outro_{ano}"', anos="anos = [2050, 2060]")
    with pytest.raises(ContratoInvalido, match="produz o mesmo nome na fonte"):
        DataContract.from_toml(_toml(SERIE, outra_fonte))


@pytest.mark.parametrize("faixa", ["[2000, 2049]", "[2050, 2099]", "[2060, 2070]"])
def test_series_com_o_mesmo_modelo_sao_erro_qualquer_que_seja_a_faixa(
    faixa: str,
) -> None:
    primeira = _serie(anos="anos = [2000, 2049]")
    # mesmo modelo de nome (e de nome na fonte), faixa disjunta ou não
    mesmo = _serie(anos=f"anos = {faixa}")
    with pytest.raises(ContratoInvalido, match="produz o mesmo nome no lake"):
        DataContract.from_toml(_toml(primeira, mesmo))
    # nome diferente, mas o mesmo modelo dobrado na fonte
    fonte = _serie(nome='nome = "outro_{ano}"', anos=f"anos = {faixa}")
    with pytest.raises(ContratoInvalido, match="produz o mesmo nome na fonte"):
        DataContract.from_toml(_toml(primeira, fonte))
    pontuado = _serie(
        nome='nome = "outro_{ano}"',
        fonte='nome_na_fonte = ["Ano-{ano}"]',
        anos=f"anos = {faixa}",
    )
    with pytest.raises(ContratoInvalido, match="produz o mesmo nome na fonte"):
        DataContract.from_toml(_toml(primeira, pontuado))


def test_series_de_modelos_diferentes_convivem_em_faixas_iguais() -> None:
    a = _serie()
    b = _serie(nome='nome = "outro_{ano}"', fonte='nome_na_fonte = ["PCT {ano}"]')
    contrato = DataContract.from_toml(_toml(a, b))
    resolvido = contrato.resolve(["ANO 2001", "PCT 2001"])
    assert _nomes(resolvido) == [
        "valor_ano_2000",
        "valor_ano_2001",
        "outro_2000",
        "outro_2001",
    ]


def test_contrato_sem_serie_nao_muda() -> None:
    contrato = DataContract.from_toml(_toml(_col("a"), _col("b")))
    assert contrato.resolve(["A", "Z"]) is contrato
    assert contrato.definicao is None


# --- resolução ------------------------------------------------------------------------


def test_resolve_expande_na_posicao_do_modelo_e_em_ordem_crescente() -> None:
    resolvido = _contrato().resolve(
        ["codigo", "ANO 2012", "ANO 2010", "ANO 2011", "observacao"]
    )
    assert _nomes(resolvido) == [
        "codigo",
        "valor_ano_2000",
        "valor_ano_2001",
        "valor_ano_2002",
        "valor_ano_2003",
        "valor_ano_2004",
        "valor_ano_2005",
        "valor_ano_2006",
        "valor_ano_2007",
        "valor_ano_2008",
        "valor_ano_2009",
        "valor_ano_2010",
        "valor_ano_2011",
        "valor_ano_2012",
        "observacao",
    ]
    f = resolvido.fields[3]
    assert f.nome_na_fonte == ("ANO 2002",)
    assert f.description == "Valor em 2002."
    assert f.anos is None and f.tipo == "float64" and f.separador_decimal == ","
    assert not f.required
    assert resolvido.colunas_extras == "erro"


def test_resolve_mantem_o_hash_da_definicao() -> None:
    contrato = _contrato()
    assert contrato.resolve(["ANO 2005"]).sha256() == contrato.sha256()
    assert contrato.resolve(["ANO 2027"]).sha256() == contrato.sha256()
    assert contrato.resolve([]).sha256() == contrato.sha256()


def test_resolve_sem_ano_na_fonte_nao_cria_colunas_e_obrigatoria_exige() -> None:
    assert _nomes(_contrato().resolve(["codigo"])) == ["codigo", "observacao"]
    obrigatoria = DataContract.from_toml(
        _toml(_serie(tipo='tipo = "float64"\nobrigatoria = true'))
    )
    with pytest.raises(
        ContratoInvalido, match=r"exige as colunas \['valor_ano_\{ano\}'\]"
    ):
        obrigatoria.resolve(["x"])
    with pytest.raises(lake_tipos.TiposError, match="exige as colunas"):
        lake_tipos.match_columns(obrigatoria, ["x"])
    assert len(obrigatoria.resolve(["ANO 2003"]).fields) == 4  # 2000..2003
    assert all(not f.required for f in obrigatoria.resolve(["ANO 2003"]).fields)


@pytest.mark.parametrize("extras", ["erro", "manter_normalizada"])
@pytest.mark.parametrize("cabecalho", ["ANO 2100", "ANO 1999", "Ano  2100"])
def test_ano_fora_da_faixa_e_erro_em_qualquer_politica(
    extras: str, cabecalho: str
) -> None:
    contrato = _contrato(extras)
    with pytest.raises(lake_tipos.TiposError) as exc:
        lake_tipos.match_columns(contrato, ["codigo", cabecalho])
    texto = str(exc.value)
    assert repr(cabecalho) in texto and "2000 a 2099" in texto
    assert "valor_ano_{ano}" in texto
    with pytest.raises(ContratoInvalido, match="2000 a 2099"):
        contrato.resolve([cabecalho])


def test_ano_de_cinco_digitos_nao_casa_e_segue_a_politica_de_extras() -> None:
    with pytest.raises(lake_tipos.TiposError, match="ANO 20266"):
        lake_tipos.match_columns(_contrato("erro"), ["codigo", "ANO 20266"])
    casado = lake_tipos.match_columns(
        _contrato("manter_normalizada"), ["codigo", "ANO 2010", "ANO 20266"]
    )
    assert casado.extras == [("ANO 20266", "ano_20266")]
    assert casado.missing[-2:] == ["valor_ano_2009", "observacao"]


def test_cabecalho_declarado_por_coluna_comum_nao_e_da_serie() -> None:
    texto = _toml(SERIE, _col("especial", fonte="ANO 2100"))
    contrato = DataContract.from_toml(texto)
    casado = lake_tipos.match_columns(contrato, ["ANO 2100", "ANO 2001"])
    assert [(s, f.name) for s, f in casado.pairs if s] == [
        ("ANO 2001", "valor_ano_2001"),
        ("ANO 2100", "especial"),
    ]


def test_cabecalho_em_faixa_de_uma_serie_nao_e_ambiguo_com_outra_fora_da_faixa() -> (
    None
):
    # montado em Python: a leitura do TOML recusa dois modelos iguais
    a = DataContract.from_toml(_toml(_serie(anos="anos = [2000, 2009]"))).fields[0]
    b = DataContract.from_toml(_toml(_serie(anos="anos = [2010, 2019]"))).fields[0]
    contrato = DataContract(dataset_id="teste", fields=[a, b], conformado=True)
    resolvido = contrato.resolve(["ANO 2015"])
    assert _nomes(resolvido)[0] == "valor_ano_2010"
    with pytest.raises(ContratoInvalido, match="2000 a 2009"):
        contrato.resolve(["ANO 2025"])


def test_segunda_forma_de_fonte_so_o_ano() -> None:
    contrato = DataContract.from_toml(
        _toml(
            _col("codigo"),
            _serie(
                nome='nome = "valor_aporte_{ano}"',
                fonte='nome_na_fonte = ["{ano}"]',
                anos="anos = [2019, 2099]",
                tipo='tipo = "decimal(20,2)"',
            ),
        )
    )
    casado = lake_tipos.match_columns(contrato, ["codigo", "2019", "2020", "2021"])
    assert [(s, f.name) for s, f in casado.pairs if s] == [
        ("codigo", "codigo"),
        ("2019", "valor_aporte_2019"),
        ("2020", "valor_aporte_2020"),
        ("2021", "valor_aporte_2021"),
    ]
    assert casado.contract.fields[1].to_arrow().type == pa.decimal128(20, 2)
    with pytest.raises(lake_tipos.TiposError, match="2018"):
        lake_tipos.match_columns(contrato, ["codigo", "2018"])


def test_varias_grafias_de_fonte() -> None:
    contrato = DataContract.from_toml(
        _toml(_serie(fonte='nome_na_fonte = ["ANO {ano}", "Ano de {ano}"]'))
    )
    casado = lake_tipos.match_columns(contrato, ["Ano de 2001", "ANO 2002"])
    assert [(s, f.name) for s, f in casado.pairs if s] == [
        ("Ano de 2001", "valor_ano_2001"),
        ("ANO 2002", "valor_ano_2002"),
    ]
    with pytest.raises(lake_tipos.TiposError, match="mesma coluna 'valor_ano_2001'"):
        lake_tipos.match_columns(contrato, ["Ano de 2001", "ANO 2001"])


def test_nome_do_lake_tambem_casa_como_nome_na_fonte() -> None:
    casado = lake_tipos.match_columns(_contrato(), ["codigo", "valor_ano_2004"])
    assert [(s, f.name) for s, f in casado.pairs if s] == [
        ("codigo", "codigo"),
        ("valor_ano_2004", "valor_ano_2004"),
    ]


def test_ausentes_sao_os_anos_antes_do_ultimo_presente() -> None:
    casado = lake_tipos.match_columns(
        _contrato(), ["codigo", "ANO 2002", "ANO 2004", "observacao"]
    )
    assert casado.missing == ["valor_ano_2000", "valor_ano_2001", "valor_ano_2003"]


def test_nome_derivado_igual_a_outro_e_erro_na_resolucao() -> None:
    # contrato montado em Python (sem check_definition): a resolução se defende
    base = _contrato()
    outra = replace(base.fields[1], nome_na_fonte=("Outro {ano}",))
    repetido = DataContract(
        dataset_id="teste", fields=[base.fields[1], outra], conformado=True
    )
    with pytest.raises(ContratoInvalido, match="sai de mais de uma entrada"):
        repetido.resolve(["ANO 2001", "Outro 2002"])


# --- operações que pedem colunas concretas --------------------------------------------


@pytest.mark.parametrize(
    "operacao",
    [
        lambda c: c.to_arrow_schema(),
        lambda c: c.to_polars_schema(),
        lambda c: c.validate(None),
        lambda c: c.cast(None),
    ],
    ids=["to_arrow_schema", "to_polars_schema", "validate", "cast"],
)
def test_contrato_com_serie_nao_resolvida_e_recusado(operacao) -> None:
    with pytest.raises(ContratoInvalido, match=r"resolva .* DataContract\.resolve"):
        operacao(_contrato())


def test_contrato_resolvido_serve_a_esquemas() -> None:
    resolvido = _contrato().resolve(["ANO 2001"])
    assert resolvido.to_arrow_schema().names == [
        "codigo",
        "valor_ano_2000",
        "valor_ano_2001",
        "observacao",
    ]
    assert list(resolvido.to_polars_schema()) == resolvido.to_arrow_schema().names


# --- hash e TOML -------------------------------------------------------------------

# Contrato sem série: o hash tem de ser o de antes do recurso (calculado no ``main``).
_TOML_SEM_SERIE = """
[dataset]
id = "fixo"
contract_version = 3
colunas_extras = "manter_normalizada"
max_invalid_frac = 0.01

[[coluna]]
nome = "data_competencia"
nome_na_fonte = ["DT_COMPTC", "dt_comptc"]
tipo = "date"
formato = ["dmy", "ymd"]
sentinelas = ["-"]

[[coluna]]
nome = "valor"
nome_na_fonte = ["Valor (R$)"]
tipo = "decimal(18, 2)"
separador_decimal = ","
remover_prefixo = ["R$"]
obrigatoria = true
descricao = "fora do hash"

[[coluna]]
nome = "codigo"
tipo = "string"
limpeza = "digitos"
tamanho = 7
"""
_SHA_SEM_SERIE = "h1:dc7ce70fa28eeaaf5656f43b5c3f1263957712f5552ae2b83384e3074e794e1a"


def test_hash_de_contrato_sem_serie_e_o_de_antes() -> None:
    assert DataContract.from_toml(_TOML_SEM_SERIE).sha256() == _SHA_SEM_SERIE


def test_hash_da_serie_depende_do_modelo_e_de_anos() -> None:
    base = _contrato().sha256()
    outro_teto = DataContract.from_toml(
        _toml(_col("codigo"), _serie(anos="anos = [2000, 2098]"), _col("observacao"))
    )
    outra_descricao = DataContract.from_toml(
        _toml(
            _col("codigo"),
            SERIE.replace("Valor em {ano}.", "Outro texto {ano}."),
            _col("observacao"),
        )
    )
    assert outro_teto.sha256() != base
    assert outra_descricao.sha256() == base  # a descrição não entra no hash


def test_hash_da_serie_difere_da_declaracao_a_mao() -> None:
    a_mao = "".join(
        f'\n[[coluna]]\nnome = "valor_ano_{a}"\nnome_na_fonte = ["ANO {a}"]\n'
        'tipo = "float64"\nseparador_decimal = ","\n'
        for a in range(2000, 2003)
    )
    assert (
        DataContract.from_toml(_toml(a_mao)).sha256()
        != DataContract.from_toml(_toml(SERIE)).sha256()
    )


def test_to_toml_grava_a_serie_como_serie_e_ida_e_volta_mantem_o_hash() -> None:
    contrato = _contrato()
    texto = contrato.to_toml()
    assert 'nome = "valor_ano_{ano}"' in texto
    assert "anos = [2000, 2099]" in texto
    assert texto.count("[[coluna]]") == 3
    volta = DataContract.from_toml(texto)
    assert volta.sha256() == contrato.sha256()
    assert volta.fields == contrato.fields
    # o resolvido grava a definição, não a expansão
    assert contrato.resolve(["ANO 2003"]).to_toml() == texto


# --- contrato resolvido: hash, TOML e igualdade seguem o próprio contrato -----------


def test_replace_sobre_contrato_resolvido_muda_hash_e_toml() -> None:
    definicao = _contrato()
    resolvido = definicao.resolve(["ANO 2001"])
    outro = replace(
        resolvido, colunas_extras="manter_normalizada", max_invalid_frac=0.5
    )
    esperado = replace(
        definicao, colunas_extras="manter_normalizada", max_invalid_frac=0.5
    )
    assert outro.sha256() != definicao.sha256()
    assert outro.sha256() == esperado.sha256()
    assert outro.to_toml() == esperado.to_toml()
    assert 'colunas_extras = "manter_normalizada"' in outro.to_toml()
    renomeado = replace(resolvido, dataset_id="outro", version=7)
    assert renomeado.sha256() == replace(definicao, dataset_id="outro").sha256()
    assert "contract_version = 7" in renomeado.to_toml()


def test_resolvido_sem_mexer_em_nada_tem_o_hash_e_o_toml_da_definicao() -> None:
    definicao = _contrato()
    resolvido = definicao.resolve(["ANO 2001"])
    assert resolvido.sha256() == definicao.sha256()
    assert resolvido.to_toml() == definicao.to_toml()


def test_resolvidos_de_definicoes_diferentes_nao_sao_iguais() -> None:
    longo = _contrato()
    curto = DataContract.from_toml(
        _toml(_col("codigo"), SERIE.replace("2099", "2050"), _col("observacao"))
    )
    a, b = longo.resolve(["ANO 2001"]), curto.resolve(["ANO 2001"])
    assert a.fields == b.fields
    assert a.sha256() != b.sha256()
    assert a != b
    assert a == longo.resolve(["ANO 2001"])


# --- o custo da leitura não depende do tamanho da faixa -------------------------


def test_ler_contrato_com_faixa_enorme_nao_enumera_anos(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def sem_enumerar(*args: int) -> range:
        if len(args) >= 2 and args[1] - args[0] > 100:
            raise AssertionError(f"enumerou uma faixa de {args[1] - args[0]} anos")
        return builtins.range(*args)

    # ``range`` do módulo (que ele chama pelo nome) passa a vigiar o tamanho
    monkeypatch.setattr(contrato_serie, "range", sem_enumerar, raising=False)
    series = "".join(
        _serie(
            nome=f'nome = "grupo{i}_{{ano}}"',
            fonte=(
                f'nome_na_fonte = ["G{i} {{ano}}", "Grupo {i} {{ano}}", '
                f'"{i}{i}{{ano}}"]'
            ),
            anos="anos = [1000, 9999]",
        )
        for i in range(6)
    )
    comuns = "".join(_col(f"comum_{i}", fonte=f"Comum {i}") for i in range(50))
    inicio = time.perf_counter()
    contrato = DataContract.from_toml(_toml(comuns, series))
    assert len(contrato.fields) == 56
    assert time.perf_counter() - inicio < 10  # folga enorme: o que vale é não enumerar
    # a vigilância funciona: expandir uma faixa grande enumera, e o guarda acusa
    with pytest.raises(AssertionError, match="enumerou"):
        contrato.resolve(["G0 5000"])
