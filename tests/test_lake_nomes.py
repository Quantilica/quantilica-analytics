"""lake_nomes: normalização, glossário e verificação de nomes de coluna."""

from __future__ import annotations

import pytest

from quantilica.analytics import lake as lake_engine
from quantilica.analytics.lake_nomes import (
    GLOSSARIO,
    MAX_NOME,
    PADRAO_NOME,
    RESERVADOS,
    chave_de_casamento,
    nome_conforma,
    normalizar_nome,
    normalizar_nomes_unicos,
    sugerir_nome_glossario,
    tipo_esperado_pelo_glossario,
    tipo_logico_de_arrow,
    tipos_logicos_esperados,
    verificar_nome,
)

CABECALHOS = [
    "Município (UF)",
    "CNPJ_FUNDO_CLASSE",
    "Código do Município",
    "  espaços   demais ",
    "dt_comptc",
    "Valor de Venda",
    "CNPJ/CPF",
    "açúcar_ñandú",
    "a--b..c",
    "Mês",
    "UF",
    "",
    "***",
    "ano",
    "co_pac_sex",
    "Ａｎｏ",  # largura total: NFKD leva a ASCII
]


def codigos(problemas) -> set[str]:
    return {p.codigo for p in problemas}


# --- normalização -----------------------------------------------------------


@pytest.mark.parametrize("cabecalho", CABECALHOS)
def test_normalizar_nome_equivale_ao_do_motor(cabecalho: str) -> None:
    assert normalizar_nome(cabecalho) == lake_engine._normalize_name(cabecalho)


def test_normalizar_nomes_unicos_equivale_ao_do_motor() -> None:
    nomes = ["Valor", "VALOR", "valor ", "Município", "municipio", "x", "UF", "uf"]
    assert normalizar_nomes_unicos(nomes) == lake_engine._unique_names(nomes)
    assert normalizar_nomes_unicos(nomes)[:3] == ["valor", "valor_2", "valor_3"]


def test_normalizar_exemplos() -> None:
    assert normalizar_nome("Município (UF)") == "municipio_uf"
    assert normalizar_nome("") == "col"
    assert normalizar_nome("---") == "col"
    assert normalizar_nome("2020") == "col_2020"
    assert normalizar_nome("1º trimestre") == "col_1o_trimestre"


def test_normalizar_trunca_entre_palavras() -> None:
    longo = "quantidade_de_internacoes_hospitalares_por_municipio_de_residencia_mensal"
    saida = normalizar_nome(longo)
    assert len(saida) <= MAX_NOME
    assert longo.startswith(saida)
    assert longo[len(saida)] == "_"  # cortou numa fronteira de palavra
    assert PADRAO_NOME.match(saida)


def test_normalizar_trunca_palavra_sem_fronteira() -> None:
    saida = normalizar_nome("a" * 100)
    assert saida == "a" * MAX_NOME


def test_truncagem_sem_deixar_underscore_na_ponta() -> None:
    nome = "a" * 62 + "_" + "b" * 10
    saida = normalizar_nome(nome)
    assert saida == "a" * 62


def test_normalizar_nomes_unicos_respeita_o_limite() -> None:
    base = "x" * 80
    saida = normalizar_nomes_unicos([base, base, base])
    assert len(set(saida)) == 3
    assert all(len(n) <= MAX_NOME for n in saida)
    assert saida[1].endswith("_2")
    assert saida[2].endswith("_3")


def test_normalizar_nomes_unicos_nao_colide_com_nome_existente() -> None:
    saida = normalizar_nomes_unicos(["col", "col", "col_2"])
    assert len(set(saida)) == 3


def test_chave_de_casamento_ignora_caixa_acento_e_pontuacao() -> None:
    chaves = {
        chave_de_casamento(t)
        for t in (
            "Código do Município",
            "CODIGO_DO_MUNICIPIO",
            "codigoDoMunicipio",
            "codigo-do municipio.",
        )
    }
    assert chaves == {"codigodomunicipio"}
    assert chave_de_casamento("CNPJ/CPF") == chave_de_casamento("cnpj_cpf")
    assert chave_de_casamento("***") == ""


# --- glossário --------------------------------------------------------------


def test_glossario_do_adr_esta_completo() -> None:
    adotados = {n for n, e in GLOSSARIO.items() if not e.proposto}
    assert adotados == {
        "ano",
        "mes",
        "competencia",
        "sigla_uf",
        "codigo_uf",
        "codigo_municipio_ibge",
        "nome_municipio",
        "cnpj",
        "cnpj_cpf",
        "cnpj_basico",
        "cpf",
        "cep",
        "latitude",
        "longitude",
        "valor",
    }


def test_nomes_do_glossario_conformam_ao_padrao() -> None:
    for nome in GLOSSARIO:
        assert PADRAO_NOME.match(nome) and len(nome) <= MAX_NOME


def test_glossario_tipos_e_comprimentos() -> None:
    assert tipo_esperado_pelo_glossario("ano") == "int32"
    assert tipo_esperado_pelo_glossario("mes") == "int32"
    assert tipo_esperado_pelo_glossario("competencia") == "date"
    assert tipo_esperado_pelo_glossario("cnpj") == "string"
    assert tipo_esperado_pelo_glossario("latitude") == "float64"
    assert tipo_esperado_pelo_glossario("valor") == "decimal"
    assert tipo_esperado_pelo_glossario("uf") is None  # sinônimo, não nome
    assert tipo_esperado_pelo_glossario("qualquer_coisa") is None
    assert GLOSSARIO["cnpj"].comprimento == 14
    assert GLOSSARIO["cnpj_basico"].comprimento == 8
    assert GLOSSARIO["codigo_municipio_ibge"].comprimento == 7
    assert GLOSSARIO["sigla_uf"].comprimento == 2
    assert GLOSSARIO["cep"].comprimento == 8
    assert set(GLOSSARIO["valor"].tipos_aceitos) == {"decimal", "float64"}


@pytest.mark.parametrize(
    ("fonte", "esperado"),
    [
        ("uf", "sigla_uf"),
        ("sg_uf", "sigla_uf"),
        ("SG_UF_NOT", "sigla_uf"),
        ("co_uf", "codigo_uf"),
        ("Código do Município", "codigo_municipio_ibge"),
        ("co_municip", "codigo_municipio_ibge"),
        ("codmunres", "codigo_municipio_ibge"),
        ("cod_ibge", "codigo_municipio_ibge"),
        ("Município", "nome_municipio"),
        ("Nome do Município", "nome_municipio"),
        ("year", "ano"),
        ("nu_ano", "ano"),
        ("month", "mes"),
        ("MÊS", "mes"),
        ("competen", "competencia"),
        ("dt_competencia", "competencia"),
        ("Data_Referencia", "competencia"),
        ("CNPJ_Fundo_Classe", "cnpj"),
        ("CNPJ_FUNDO_CLASSE", "cnpj"),
        ("cpf_cnpj", "cnpj_cpf"),
        ("CNPJ/CPF", "cnpj_cpf"),
        ("CNPJ_CPF", "cnpj_cpf"),
        ("CNPJ da Revenda", "cnpj"),
        ("cnpj_basico", "cnpj_basico"),
        ("nu_cep_ies", "cep"),
        ("Cep", "cep"),
        ("val_latitude", "latitude"),
        ("lon", "longitude"),
        ("value", "valor"),
        ("Valor de Venda", "valor"),
    ],
)
def test_sugerir_casa_sinonimos_reais(fonte: str, esperado: str) -> None:
    candidatos = sugerir_nome_glossario(fonte)
    assert candidatos, fonte
    assert candidatos[0].nome == esperado
    assert candidatos[0].exata


def test_cnpj_cpf_e_cnpj_nao_dividem_sinonimo() -> None:
    """O documento que mistura CNPJ e CPF tem nome próprio; ``cnpj`` é só CNPJ."""
    assert GLOSSARIO["cnpj"].chaves.isdisjoint(GLOSSARIO["cnpj_cpf"].chaves)
    assert chave_de_casamento("cnpj_cpf") not in GLOSSARIO["cnpj"].chaves
    assert GLOSSARIO["cnpj_cpf"].tipo == "string"
    assert GLOSSARIO["cnpj_cpf"].comprimento is None
    assert not GLOSSARIO["cnpj_cpf"].proposto


def test_sugerir_devolve_todos_os_conceitos_de_um_sinonimo_ambiguo() -> None:
    nomes = [c.nome for c in sugerir_nome_glossario("Estado")]
    assert nomes == ["sigla_uf", "nome_uf"]  # adotado antes do proposto
    assert {c.nome for c in sugerir_nome_glossario("pais")} == {
        "codigo_pais",
        "nome_pais",
    }


def test_sugerir_aproximado_tira_prefixo_e_qualificador() -> None:
    uf = sugerir_nome_glossario("uf_emp")
    assert [(c.nome, c.exata) for c in uf] == [("sigla_uf", False)]
    pais = sugerir_nome_glossario("pais_origem")
    assert pais and not pais[0].exata


def test_sugerir_sem_candidato() -> None:
    assert sugerir_nome_glossario("quantidade_de_leitos") == []
    assert sugerir_nome_glossario("***") == []


# --- verificação ------------------------------------------------------------


@pytest.mark.parametrize(
    "nome",
    ["ano", "sigla_uf", "data_competencia", "valor_total", "a1", "x" * MAX_NOME]
    + list(RESERVADOS),
)
def test_nomes_conformes(nome: str) -> None:
    assert [p for p in verificar_nome(nome) if p.erro] == []
    assert nome_conforma(nome)


@pytest.mark.parametrize(
    ("nome", "codigo"),
    [
        ("", "vazio"),
        ("Ano", "maiuscula"),
        ("município", "acento"),
        ("nome do municipio", "caractere_invalido"),
        ("a-b", "caractere_invalido"),
        ("2020_total", "digito_inicial"),
        ("x" * (MAX_NOME + 1), "tamanho"),
        ("_interno", "reservado"),
        ("bbox_foo", "reservado"),
        ("uf", "sinonimo_glossario"),
        ("year", "sinonimo_glossario"),
        ("municipio", "sinonimo_glossario"),
    ],
)
def test_nomes_com_erro(nome: str, codigo: str) -> None:
    problemas = verificar_nome(nome)
    assert codigo in codigos(p for p in problemas if p.erro), problemas
    assert not nome_conforma(nome)


def test_cnpj_cpf_conforma_e_cnpj_continua_conformando() -> None:
    assert verificar_nome("cnpj_cpf") == []
    assert verificar_nome("cnpj") == []
    assert verificar_nome("cpf") == []


@pytest.mark.parametrize("nome", ["cpf_cnpj", "cnpjcpf"])
def test_variante_de_cnpj_cpf_e_nome_de_fonte(nome: str) -> None:
    (p,) = verificar_nome(nome)
    assert (p.gravidade, p.codigo) == ("erro", "sinonimo_glossario")
    assert "'cnpj_cpf'" in p.mensagem
    assert "'cnpj'" not in p.mensagem.replace("'cnpj_cpf'", "")


def test_erro_tem_mensagem_e_gravidade() -> None:
    (p,) = verificar_nome("uf")
    assert p.gravidade == "erro"
    assert "sigla_uf" in p.mensagem


def test_sinonimo_ambiguo_e_so_aviso() -> None:
    problemas = verificar_nome("estado")
    assert [(p.gravidade, p.codigo) for p in problemas] == [
        ("aviso", "sinonimo_glossario")
    ]
    assert nome_conforma("estado")


def test_sinonimo_de_nome_proposto_nao_e_cobrado() -> None:
    assert verificar_nome("sexo") == []
    assert verificar_nome("pais") == []


@pytest.mark.parametrize(
    "nome", ["co_municipio_x", "nu_idade", "tp_leito", "sg_foo", "no_foo", "ds_foo"]
)
def test_prefixo_criptico_e_so_aviso(nome: str) -> None:
    problemas = verificar_nome(nome)
    assert {(p.gravidade, p.codigo) for p in problemas} >= {
        ("aviso", "prefixo_criptico")
    }
    assert nome_conforma(nome)


def test_prefixo_sozinho_nao_e_criptico() -> None:
    assert verificar_nome("co_") == []


# --- tipos ------------------------------------------------------------------


def test_tipos_logicos_esperados() -> None:
    assert tipos_logicos_esperados("cnpj") == {"string"}
    assert tipos_logicos_esperados("cnpj_cpf") == {"string"}
    assert tipos_logicos_esperados("valor") == {"decimal", "float64"}
    assert tipos_logicos_esperados("ano") == {"int32"}
    assert tipos_logicos_esperados("geom_wkb") == {"binary"}
    assert tipos_logicos_esperados("bbox_minx") == {"float64"}
    assert tipos_logicos_esperados("_origem") == {"string"}
    assert tipos_logicos_esperados("codigo_cnae") == {"string"}
    assert tipos_logicos_esperados("municipio_codigo") == {"string"}
    assert tipos_logicos_esperados("nome_fantasia") == {"string"}
    assert tipos_logicos_esperados("data_nascimento") == {"date"}
    assert tipos_logicos_esperados("data_hora_registro") == {"timestamp"}
    assert tipos_logicos_esperados("cnpj_matriz") == {"string"}
    assert tipos_logicos_esperados("idade") is None
    # nome só proposto não impõe o tipo do glossário
    assert tipos_logicos_esperados("sexo") == {"string"}


@pytest.mark.parametrize(
    ("arrow", "logico"),
    [
        ("string", "string"),
        ("large_string", "string"),
        ("int32", "int32"),
        ("int16", "int32"),
        ("int64", "int64"),
        ("double", "float64"),
        ("decimal128(18, 2)", "decimal"),
        ("date32[day]", "date"),
        ("timestamp[us]", "timestamp"),
        ("timestamp[us, tz=UTC]", "timestamp"),
        ("bool", "bool"),
        ("binary", "binary"),
        ("null", "null"),
    ],
)
def test_tipo_logico_de_arrow(arrow: str, logico: str) -> None:
    assert tipo_logico_de_arrow(arrow) == logico
