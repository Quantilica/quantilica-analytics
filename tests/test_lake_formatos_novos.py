# ruff: noqa: E501
"""Formatos novos do contrato tipado, nos dois motores (DuckDB e Polars).

``dmy_mmm4`` (`14-Dez-2007`), ``ddmmaa`` (`211226`) e ``dmmaa`` (`10405`, opt-in),
``separador_milhar = "espaco"`` (`2 154,00`), ``dms_lat_dp``/``dms_lon_dp``
(`-12:29:43,653`) e ``hora_h`` (`15h00`, `13h`). Para cada um: tabela de casos
(válidos, limites, inválidos, vazios, espaços nas pontas), equivalência entre os
motores num corpus aleatório, ida e volta de 1900 a 2100, validação da definição, ida
e volta do TOML e a falha de cast de ponta a ponta. Que os contratos que não usam
estes formatos leem o mesmo de antes está em ``test_lake_formatos_anteriores.py``.
"""

from __future__ import annotations

import datetime as dt
import random
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_lake_formatos_data_hora import (
    PARTS,
    _confere,
    _falha_de_cast,
    _field,
    _id,
    _invalido,
    _toml,
    _writer,
)

from quantilica.analytics import lake_tipos
from quantilica.analytics.schema import ContratoInvalido, DataContract

D = dt.date
T = dt.time


def _em_massa(f: Any, entrada: list[str]) -> tuple[list[Any], list[Any]]:
    """O que cada motor lê de uma lista grande (a tabela vai ao DuckDB como Arrow)."""
    conn = duckdb.connect()
    tabela = pa.table({"i": list(range(len(entrada))), "v": entrada})
    conn.register("t", tabela)
    expr = lake_tipos.sql_parse(f, lake_tipos.sql_clean(f, "v"))
    sql = [r[0] for r in conn.execute(f"select {expr} from t order by i").fetchall()]
    pol = (
        pl.DataFrame({"v": entrada})
        .select(
            lake_tipos.polars_parse(f, lake_tipos.polars_clean(f, pl.col("v"))).alias(
                "p"
            )
        )["p"]
        .to_list()
    )
    return sql, pol


# --- 1) dmy_mmm4: 14-Dez-2007 --------------------------------------------------------------

CASOS_DMY_MMM4 = [
    (
        {"tipo": "date", "formato": "dmy_mmm4"},
        [
            ("14-Dez-2007", D(2007, 12, 14)),
            ("14-dez-2007", D(2007, 12, 14)),
            ("14-DEZ-2007", D(2007, 12, 14)),
            ("14/dez/2007", D(2007, 12, 14)),
            ("5-jul-2010", D(2010, 7, 5)),  # dia sem zero
            ("05-jul-2010", D(2010, 7, 5)),
            ("14-Dec-2007", D(2007, 12, 14)),  # inglês
            ("14-DEC-2007", D(2007, 12, 14)),
            ("01-Jan-2000", D(2000, 1, 1)),
            ("01-fev-2000", D(2000, 2, 1)),
            ("01-feb-2000", D(2000, 2, 1)),
            ("01-abr-2000", D(2000, 4, 1)),
            ("01-apr-2000", D(2000, 4, 1)),
            ("01-mai-2000", D(2000, 5, 1)),
            ("01-may-2000", D(2000, 5, 1)),
            ("01-ago-2000", D(2000, 8, 1)),
            ("01-aug-2000", D(2000, 8, 1)),
            ("01-set-2000", D(2000, 9, 1)),
            ("01-sep-2000", D(2000, 9, 1)),
            ("01-out-2000", D(2000, 10, 1)),
            ("01-oct-2000", D(2000, 10, 1)),
            ("  14-dez-2007  ", D(2007, 12, 14)),  # espaços nas pontas
            (" 14-dez-2007 ", D(2007, 12, 14)),
            # limites
            ("29-fev-2024", D(2024, 2, 29)),  # bissexto
            ("29-fev-2000", D(2000, 2, 29)),
            ("31-dez-1000", D(1000, 12, 31)),
            ("01-jan-9999", D(9999, 1, 1)),
            ("01-jan-1900", D(1900, 1, 1)),
            # inválidos: nunca um valor errado
            ("29-fev-2023", None),
            ("29-fev-1900", None),  # 1900 não foi bissexto
            ("31-abr-2020", None),
            ("32-jan-2020", None),
            ("00-jan-2020", None),
            ("14-dez-07", None),  # ano de dois dígitos é do dmy_mmm2
            ("14-dez-207", None),
            ("14-dez-20070", None),
            ("14-dez-0999", None),
            ("14-xyz-2007", None),
            ("14-dezembro-2007", None),  # só a abreviação de três letras
            ("14-sept-2007", None),
            ("14 dez 2007", None),  # só - e /
            ("14.dez.2007", None),
            ("14-dez/2007", D(2007, 12, 14)),  # separadores misturados: como o dmy_mmm2
            ("14-12-2007", None),
            ("dez-2007", None),
            ("14-dez-", None),
            ("-dez-2007", None),
            ("14-dez-2007 10:00", None),
            ("", None),
            ("-", None),
        ],
    ),
    (
        # a coluna que mistura ano de quatro e de dois dígitos declara os dois
        {"tipo": "date", "formato": ["dmy_mmm4", "dmy_mmm2"], "pivo_ano": 50},
        [
            ("14-Dez-2007", D(2007, 12, 14)),
            ("14-dez-07", D(2007, 12, 14)),
            ("14-dez-49", D(2049, 12, 14)),
            ("14-dez-50", D(1950, 12, 14)),
            ("14-dez-207", None),
        ],
    ),
    (
        {
            "tipo": "date",
            "formato": ["dmy", "dmy2", "dmy_mmm4", "dmy_mmm2"],
            "pivo_ano": 50,
        },
        [
            ("31/12/2007", D(2007, 12, 31)),
            ("31/12/07", D(2007, 12, 31)),
            ("14-Dez-2007", D(2007, 12, 14)),
            ("5-jul-10", D(2010, 7, 5)),
        ],
    ),
]


@pytest.mark.parametrize(
    "kw,pares", CASOS_DMY_MMM4, ids=[_id(c) for c in CASOS_DMY_MMM4]
)
def test_dmy_mmm4_duckdb_e_polars(kw: dict[str, Any], pares: list) -> None:
    _confere(_field(**kw), pares)


def test_dmy_mmm2_continua_recusando_o_ano_de_quatro_digitos() -> None:
    _confere(
        _field("date", formato="dmy_mmm2"),
        [("14-dez-07", D(2007, 12, 14)), ("14-Dez-2007", None)],
    )


def test_dmy_mmm4_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "date",
        'formato = "dmy_mmm4"',
        "14-Dez-2007",
        "31-fev-2007",
        D(2007, 12, 14),
    )


# --- 2) ddmmaa e dmmaa ----------------------------------------------------------------------

CASOS_DDMMAA = [
    (
        {"tipo": "date", "formato": "ddmmaa", "pivo_ano": 50},
        [
            ("211226", D(2026, 12, 21)),
            ("010405", D(2005, 4, 1)),
            ("311249", D(2049, 12, 31)),  # abaixo do pivô: 20aa
            ("311250", D(1950, 12, 31)),  # a partir do pivô: 19aa
            ("010199", D(1999, 1, 1)),
            ("010100", D(2000, 1, 1)),
            ("290224", D(2024, 2, 29)),  # bissexto
            ("  211226  ", D(2026, 12, 21)),
            (" 211226", D(2026, 12, 21)),
            ("290223", None),  # 2023 não é bissexto
            ("310424", None),  # abril tem 30 dias
            ("320124", None),
            ("000124", None),  # dia 0
            ("011324", None),  # mês 13
            ("010024", None),  # mês 0
            # o zero perdido não é adivinhado: 10405 é 01/04/05 ou 10/4/05
            ("10405", None),
            ("91299", None),
            ("1012", None),
            ("2112266", None),  # sete dígitos
            ("21122026", None),  # oito dígitos são do ddmmaaaa
            ("21/12/26", None),
            ("21-12-26", None),
            ("21122a", None),
            ("", None),
            ("-", None),
        ],
    ),
    (
        {"tipo": "date", "formato": "ddmmaa", "pivo_ano": 27},
        [("211226", D(2026, 12, 21)), ("211227", D(1927, 12, 21))],
    ),
    (
        {"tipo": "date", "formato": "ddmmaa", "pivo_ano": 1},
        [("010100", D(2000, 1, 1)), ("010101", D(1901, 1, 1))],
    ),
    (
        {"tipo": "date", "formato": "ddmmaa", "pivo_ano": 99},
        [("010198", D(2098, 1, 1)), ("010199", D(1999, 1, 1))],
    ),
    (
        # opt-in: só para a coluna que se sabe ter perdido o zero do dia
        {"tipo": "date", "formato": "dmmaa", "pivo_ano": 50},
        [
            ("10405", D(2005, 4, 1)),
            ("91299", D(1999, 12, 9)),
            ("10150", D(1950, 1, 1)),
            ("10149", D(2049, 1, 1)),
            ("  10405 ", D(2005, 4, 1)),
            ("00105", None),  # dia 0
            ("91399", None),  # mês 13
            ("10005", None),  # mês 0
            ("20230", D(2030, 2, 2)),  # dia 2, mês 02, ano 30
            ("29223", None),  # mês 92
            ("23002", None),  # mês 30
            ("10229", D(2029, 2, 1)),  # o dia de um dígito existe em todo mês
            ("211226", None),  # seis dígitos são do ddmmaa
            ("1012", None),
            ("", None),
        ],
    ),
    (
        {"tipo": "date", "formato": ["ddmmaa", "dmmaa"], "pivo_ano": 50},
        [
            ("211226", D(2026, 12, 21)),
            ("010405", D(2005, 4, 1)),
            ("10405", D(2005, 4, 1)),
            ("1012", None),
            ("290223", None),
        ],
    ),
    (
        # com o ddmmaaaa e o dmmaaaa: nenhum texto casa em dois formatos da lista
        {
            "tipo": "date",
            "formato": ["ddmmaaaa", "dmmaaaa", "ddmmaa", "dmmaa"],
            "pivo_ano": 50,
        },
        [
            ("31122021", D(2021, 12, 31)),
            ("1122021", D(2021, 12, 1)),
            ("311221", D(2021, 12, 31)),
            ("11221", D(2021, 12, 1)),
            ("3112202", None),
        ],
    ),
]


@pytest.mark.parametrize("kw,pares", CASOS_DDMMAA, ids=[_id(c) for c in CASOS_DDMMAA])
def test_ddmmaa_e_dmmaa_duckdb_e_polars(kw: dict[str, Any], pares: list) -> None:
    _confere(_field(**kw), pares)


def test_ddmmaa_e_dmmaa_exigem_pivo_ano() -> None:
    for fmt in ("ddmmaa", "dmmaa", '["ddmmaa", "dmmaa"]', '["dmy", "ddmmaa"]'):
        arg = fmt if fmt.startswith("[") else f'"{fmt}"'
        _invalido(_toml("date", f"formato = {arg}"), "pivo_ano")
    for fmt in ("ddmmaa", "dmmaa"):
        c = DataContract.from_toml(_toml("date", f'formato = "{fmt}"\npivo_ano = 50'))
        assert c.fields[0].pivo_ano == 50


def test_ddmmaa_e_dmmaa_so_valem_para_date() -> None:
    for tipo in ("timestamp", "timestamp_utc"):
        _invalido(_toml(tipo, 'formato = "ddmmaa"\npivo_ano = 50'), "ddmmaa")
    _invalido(_toml("time", 'formato = "dmmaa"\npivo_ano = 50'), "dmmaa")


def test_ddmmaa_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "date",
        'formato = "ddmmaa"\npivo_ano = 50',
        "211226",
        "10405",  # o zero perdido: recusado, conta como falha
        D(2026, 12, 21),
    )


def test_dmmaa_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "date",
        'formato = "dmmaa"\npivo_ano = 50',
        "10405",
        "91399",
        D(2005, 4, 1),
    )


# --- 3) separador_milhar = "espaco" ---------------------------------------------------------

NBSP = " "
NNBSP = " "
D2 = Decimal

CASOS_MILHAR = [
    (
        {
            "tipo": "decimal(18,2)",
            "separador_decimal": ",",
            "separador_milhar": "espaco",
        },
        [
            ("2 154,00", D2("2154.00")),
            (f"2{NBSP}154,00", D2("2154.00")),  # espaço não separável
            (f"2{NNBSP}154,00", D2("2154.00")),  # e o estreito
            ("1 234 567,5", D2("1234567.50")),
            ("-2 154,5", D2("-2154.50")),
            ("+2 154", D2("2154.00")),
            ("12 345", D2("12345.00")),
            ("  2 154,00  ", D2("2154.00")),  # espaços nas pontas
            (f"{NBSP}2 154,00{NBSP}", D2("2154.00")),
            (
                f"1 234{NBSP}567,89",
                D2("1234567.89"),
            ),  # os três tipos de espaço misturados
            # o que o contrato já lia segue lendo
            ("1.234,56", D2("1234.56")),
            ("1234,56", D2("1234.56")),
            ("12", D2("12.00")),
            (",5", D2("0.50")),
            # grupos que não são de três dígitos
            ("2  154,00", None),  # dois espaços
            ("2 15,00", None),
            ("2 1540,00", None),
            ("21 54", None),
            ("1234 567", None),  # o primeiro grupo tem até três dígitos
            ("0 154", None),
            ("2 154,", None),
            (
                "2 154,000",
                D2("2154.00"),
            ),  # zeros além da escala: como os outros decimais
            ("2 154,005", None),  # nada se arredonda em silêncio
            # ponto e vírgula não se misturam com o espaço
            ("1 234.56", None),
            ("1.234 567,00", None),
            ("1 234,567,8", None),
            ("2 154 m", None),  # a unidade é de remover_sufixo
            ("", None),
            ("-", None),
        ],
    ),
    (
        {"tipo": "float64", "separador_decimal": ".", "separador_milhar": "espaco"},
        [
            ("2 154.5", 2154.5),
            ("1 234 567", 1234567.0),
            ("2,963.26", 2963.26),  # a vírgula como milhar segue lida
            ("2 154,5", None),
            ("1 234,567.5", None),
        ],
    ),
    (
        {"tipo": "float64", "separador_decimal": "ambos", "separador_milhar": "espaco"},
        [
            ("2 154.5", 2154.5),
            ("2 154,5", 2154.5),
            ("1 234 567", 1234567.0),
            ("1 2345", None),
            ("1 234.567,8", None),
        ],
    ),
    (
        # sem separador_decimal: a vírgula ou o ponto, pela forma do número, como antes
        {"tipo": "decimal(18,2)", "separador_milhar": "espaco"},
        [
            ("2 154,00", D2("2154.00")),
            ("2 154.00", D2("2154.00")),
            ("2 154", D2("2154.00")),
            ("2,963.26", D2("2963.26")),
            ("1.008,00", D2("1008.00")),
            ("3409.4", D2("3409.40")),
            ("1 234.567,8", None),
            ("1,175,70", None),  # lixo: nunca vira valor
            ("1.234", None),  # ambíguo, como sempre
        ],
    ),
    (
        {"tipo": "int64", "separador_decimal": ",", "separador_milhar": "espaco"},
        [
            ("2 154", 2154),
            ("1 234 567", 1234567),
            ("2 154,00", 2154),
            ("2 154,5", None),
            ("2 15", None),
            ("1.234", 1234),  # o ponto como milhar, como antes
        ],
    ),
    (
        {"tipo": "int32", "separador_milhar": "espaco"},
        [("2 154", 2154), ("2 154,00", 2154), ("2 154.00", 2154), ("2 154,5", None)],
    ),
    (
        # com o sufixo de unidade do mesmo contrato (anp/amostras-rochas-fluidos)
        {
            "tipo": "decimal(18,2)",
            "remover_sufixo": ("m",),
            "separador_milhar": "espaco",
        },
        [
            ("2 154,00 m", D2("2154.00")),
            ("1.008,00 m", D2("1008.00")),
            ("2 154,00m", D2("2154.00")),
            ("2 154,00", D2("2154.00")),
            ("2 154,00 km", None),
        ],
    ),
]


@pytest.mark.parametrize("kw,pares", CASOS_MILHAR, ids=[_id(c) for c in CASOS_MILHAR])
def test_milhar_com_espaco_duckdb_e_polars(kw: dict[str, Any], pares: list) -> None:
    _confere(_field(**kw), pares)


def test_sem_separador_milhar_o_espaco_no_numero_segue_falha() -> None:
    _confere(
        _field("decimal(18,2)", separador_decimal=","),
        [("2 154,00", None), (f"2{NBSP}154,00", None), ("2154,00", D2("2154.00"))],
    )


def test_milhar_com_virgula_e_decimal_com_ponto_ja_era_lido_e_o_lixo_falha() -> None:
    """`2,963.26` (plugues): vale em modo automático e com `separador_decimal = "."`."""
    for kw in ({}, {"separador_decimal": "."}):
        _confere(
            _field("decimal(18,2)", **kw),
            [
                ("2,963.26", D2("2963.26")),
                ("12,345,678.9", D2("12345678.90")),
                ("1,175.70", D2("1175.70")),
                ("1,175,70", None),  # lixo
                ("1,17,570", None),
                ("2,96.326", None),
                ("1,2345.67", None),
            ],
        )


def test_milhar_ponto_e_virgula_juntos_seguem_valendo_na_coluna_mista() -> None:
    """A coluna de `anp/amostras-rochas-fluidos-plugues` mistura as três grafias."""
    f = _field("decimal(18,2)", remover_sufixo=("m",), separador_milhar="espaco")
    _confere(
        f,
        [
            ("2.706,10", D2("2706.10")),
            ("2.706,10 m", D2("2706.10")),
            ("2,963.26", D2("2963.26")),
            ("2 154,00", D2("2154.00")),
            ("4813.300", D2("4813.30")),
            ("3409.4", D2("3409.40")),
        ],
    )


def test_milhar_definicao_invalida() -> None:
    _invalido(
        _toml("string", 'separador_milhar = "espaco"'), "separador_milhar só vale"
    )
    _invalido(
        _toml("date", 'formato = "dmy"\nseparador_milhar = "espaco"'),
        "separador_milhar",
    )
    _invalido(
        _toml("bool", 'verdadeiro = ["S"]\nfalso = ["N"]\nseparador_milhar = "espaco"'),
        "separador_milhar",
    )
    _invalido(
        _toml("decimal(18,2)", 'separador_milhar = "ponto"'),
        "separador_milhar deve ser 'espaco'",
    )
    _invalido(
        _toml("decimal(18,2)", 'separador_milhar = " "'),
        "separador_milhar deve ser 'espaco'",
    )
    _invalido(_toml("decimal(18,2)", "separador_milhar = true"), "separador_milhar")
    _invalido(
        _toml("float64", 'formato = "dms_lat"\nseparador_milhar = "espaco"'),
        "não combina com separador_milhar",
    )
    _invalido(
        _toml("float64", 'formato = "dms_lat_dp"\nseparador_milhar = "espaco"'),
        "não combina com separador_milhar",
    )
    for tipo in ("int32", "int64", "float64", "decimal(18,2)"):
        DataContract.from_toml(_toml(tipo, 'separador_milhar = "espaco"'))


def test_milhar_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "decimal(18,2)",
        'separador_decimal = ","\nseparador_milhar = "espaco"',
        "2 154,00",
        "2 15,00",
        D2("2154.00"),
    )


# --- 4) coordenadas com dois-pontos (dms_lat_dp, dms_lon_dp) -------------------------------


def _dms(d: float, m: float, s: float, negativo: bool = False) -> float:
    v = (d * 3600.0 + m * 60.0 + s) / 3600.0
    return -v if negativo and v > 0 else v


LAT_DP = [
    # as formas reais do campos-producao, do situacao-pocos e do acervo (ANP)
    ("-12:29:43,653", _dms(12, 29, 43.653, True)),
    ("-21:20:01,787", _dms(21, 20, 1.787, True)),
    ("-18:22:40,186", _dms(18, 22, 40.186, True)),
    ("+00:21:46,990", _dms(0, 21, 46.990)),
    ("-02:27:40,671", _dms(2, 27, 40.671, True)),
    # outras grafias do mesmo formato
    ("-12:29:43.653", _dms(12, 29, 43.653, True)),  # ponto nos segundos
    ("-12:29:43", _dms(12, 29, 43, True)),
    ("+12:29:43", _dms(12, 29, 43)),
    ("12:29:43S", _dms(12, 29, 43, True)),  # a letra no lugar do sinal
    ("12:29:43N", _dms(12, 29, 43)),
    ("S12:29:43", _dms(12, 29, 43, True)),
    ("n 12:29:43", _dms(12, 29, 43)),
    ("12:29:43,5 s", _dms(12, 29, 43.5, True)),
    ("  -12:29:43,653  ", _dms(12, 29, 43.653, True)),  # espaços nas pontas
    ("-0:0:0", 0.0),
    ("-00:00:00,000", 0.0),
    ("+00:00:00", 0.0),
    ("-90:00:00,000", -90.0),  # limites
    ("+90:00:00", 90.0),
    ("-89:59:59,999999", _dms(89, 59, 59.999999, True)),
    ("-012:29:43", _dms(12, 29, 43, True)),
    # inválidos
    ("-90:00:00,001", None),  # além de 90 graus
    ("+90:00:01", None),
    ("-91:00:00", None),
    ("-12:60:00", None),  # minutos 60
    ("-12:29:60", None),  # segundos 60
    ("-12:29:60,0", None),
    ("12:29:43", None),  # sem sinal nem letra: nunca se adivinha o hemisfério
    ("-12:29:43S", None),  # sinal e letra juntos
    ("-S12:29:43", None),
    ("S12:29:43N", None),
    ("12:29:43E", None),  # letra de longitude em latitude
    ("12:29:43W", None),
    ("+-12:29:43", None),
    ("-12:29", None),  # sem os segundos
    ("-12", None),
    ("-12:29:43:10", None),
    ("-12::43", None),
    ("-:29:43", None),
    ("-1234:29:43", None),  # quatro dígitos nos graus
    ("-12:299:43", None),
    ("-12:29:431", None),
    ("-12:29:43,", None),
    ("-12:29:43,1234567890", None),  # fração além de 9 dígitos
    ("-12.5:29:43", None),
    ("-12 29 43", None),  # espaços e marcas são do dms_lat
    ("-12°29'43\"", None),
    ("-12:29:43 :10", None),
    ("-12 : 29 : 43", None),
    ("-12:29:43,653,1", None),
    ("-122943", None),
    ("-12:29:43abc", None),
    ("abc", None),
    ("", None),
    ("-", None),
]
LON_DP = [
    ("-39:37:22,012", _dms(39, 37, 22.012, True)),  # as formas reais
    ("-39:31:29,808", _dms(39, 31, 29.808, True)),
    ("-35:34:32,946", _dms(35, 34, 32.946, True)),
    ("-66:31:07,805", _dms(66, 31, 7.805, True)),
    ("+002:04:42,0", _dms(2, 4, 42.0)),
    ("47:53:15L", _dms(47, 53, 15)),  # leste e oeste em português
    ("47:53:15O", _dms(47, 53, 15, True)),
    ("47:53:15W", _dms(47, 53, 15, True)),
    ("E47:53:15", _dms(47, 53, 15)),
    ("-180:00:00", -180.0),
    ("+180:00:00", 180.0),
    ("+179:59:59,999", _dms(179, 59, 59.999)),
    ("-180:00:00,001", None),
    ("+180:00:01", None),
    ("-181:00:00", None),
    ("-39:60:22", None),
    ("-39:37:60", None),
    ("39:37:22", None),  # sem sinal nem letra
    ("-39:37:22W", None),
    ("39:37:22N", None),  # letra de latitude em longitude
    ("39:37:22S", None),
    ("-39:37", None),
    ("-39 37 22", None),
    ("", None),
]


def _confere_dp(f: Any, pares: list[tuple[str, float | None]]) -> None:
    sql, pol = _em_massa(f, [p[0] for p in pares])
    assert sql == pol, "os motores divergem"  # bit a bit
    for (texto, esperado), got in zip(pares, sql, strict=True):
        if esperado is None:
            assert got is None, texto
        else:
            assert got == pytest.approx(esperado, abs=1e-12), texto


@pytest.mark.parametrize("fmt,pares", [("dms_lat_dp", LAT_DP), ("dms_lon_dp", LON_DP)])
def test_dms_dois_pontos_duckdb_e_polars(fmt: str, pares: list) -> None:
    _confere_dp(_field("float64", formato=fmt), pares)


def test_dms_antigo_segue_recusando_os_dois_pontos_e_o_novo_recusa_as_marcas() -> None:
    _confere_dp(_field("float64", formato="dms_lat"), [("-12:29:43,653", None)])
    _confere_dp(_field("float64", formato="dms_lat_dp"), [("-12°29'43\"", None)])


def test_dms_dois_pontos_valor_numerico_respeita_o_limite() -> None:
    """Um número vindo de planilha (`-12.5`) pula a gramática e não a faixa."""
    contract = DataContract.from_toml(
        _toml("float64", 'formato = "dms_lat_dp"\nmax_invalid_frac = 1.0')
    )
    frame = pl.DataFrame({"Valor": [-12.5, 90.0, 91.0, -90.5]})
    out = lake_tipos.conform_polars(frame, contract)
    assert out.data["valor"].to_list() == [-12.5, 90.0, None, None]
    assert out.cast_nulls == {"valor": 2}


def test_dms_dois_pontos_no_contrato() -> None:
    for fmt in ("dms_lat_dp", "dms_lon_dp"):
        c = DataContract.from_toml(_toml("float64", f'formato = "{fmt}"'))
        assert c.fields[0].formato == fmt
        assert DataContract.from_toml(c.to_toml()).sha256() == c.sha256()
    a = DataContract.from_toml(_toml("float64", 'formato = "dms_lat"'))
    b = DataContract.from_toml(_toml("float64", 'formato = "dms_lat_dp"'))
    assert a.sha256() != b.sha256()


@pytest.mark.parametrize(
    "tipo,extra,msg",
    [
        ("float64", 'formato = ["dms_lat_dp", "dms_lat"]', "único formato"),
        (
            "float64",
            'formato = "dms_lat_dp"\nseparador_decimal = ","',
            "separador_decimal",
        ),
        (
            "float64",
            'formato = "dms_lon_dp"\nremover_sufixo = ["m"]',
            "remover_prefixo",
        ),
        ("float64", 'formato = "dms_lat_dd"', "float64 só aceita formato dms_lat"),
        ("decimal(10,4)", 'formato = "dms_lat_dp"', "formato só vale"),
        ("string", 'formato = "dms_lon_dp"', "formato só vale"),
        ("date", 'formato = "dms_lat_dp"', "date exige formato"),
    ],
)
def test_dms_dois_pontos_definicao_invalida(tipo: str, extra: str, msg: str) -> None:
    _invalido(_toml(tipo, extra), msg)


def test_dms_dois_pontos_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "float64",
        'formato = "dms_lat_dp"',
        "-12:29:43,653",
        "-12:60:43,653",
        -_dms(12, 29, 43.653),
    )


# --- 5) hora_h: 15h00 e 13h -----------------------------------------------------------------

CASOS_HORA_H = [
    (
        {"tipo": "time", "formato": "hora_h"},
        [
            ("15h00", T(15, 0)),
            ("13h", T(13, 0)),
            ("7h30", T(7, 30)),  # hora de um dígito
            ("07h30", T(7, 30)),
            ("0h", T(0, 0)),
            ("00h00", T(0, 0)),
            ("00h", T(0, 0)),
            ("23h59", T(23, 59)),
            ("23h", T(23, 0)),
            ("9h05", T(9, 5)),
            ("15H00", T(15, 0)),  # qualquer caixa
            ("13H", T(13, 0)),
            ("  15h00  ", T(15, 0)),  # espaços nas pontas
            (" 13h ", T(13, 0)),
            ("1h", T(1, 0)),
            ("19h", T(19, 0)),
            # inválidos
            ("24h", None),
            ("24h00", None),
            ("25h", None),
            ("23h60", None),
            ("15h5", None),  # 05 ou 50? não se adivinha
            ("15h000", None),
            ("15h0", None),
            ("115h", None),
            ("15 h 00", None),
            ("15 h", None),
            ("15h 00", None),
            ("15h00min", None),
            ("15h00m", None),
            ("15:00", None),  # os outros formatos são de outro formato
            ("1500", None),
            ("15", None),
            ("h15", None),
            ("h", None),
            ("-1h", None),
            ("15hh", None),
            ("", None),
            ("-", None),
        ],
    ),
    (
        # uma coluna que mistura as grafias
        {"tipo": "time", "formato": ["hora_h", "hm", "hhmm"]},
        [
            ("15h00", T(15, 0)),
            ("13h", T(13, 0)),
            ("13:45", T(13, 45)),
            ("0730", T(7, 30)),
            ("730", None),
        ],
    ),
]


@pytest.mark.parametrize("kw,pares", CASOS_HORA_H, ids=[_id(c) for c in CASOS_HORA_H])
def test_hora_h_duckdb_e_polars(kw: dict[str, Any], pares: list) -> None:
    _confere(_field(**kw), pares)


def test_hora_h_no_contrato() -> None:
    c = DataContract.from_toml(_toml("time", 'formato = "hora_h"'))
    assert DataContract.from_toml(c.to_toml()).sha256() == c.sha256()
    for tipo in ("date", "timestamp"):
        _invalido(_toml(tipo, 'formato = "hora_h"'), "hora_h")
    _invalido(_toml("time", 'formato = ["hora_h", "hora_h"]'), "repetido")


def test_hora_h_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(tmp_path, "time", 'formato = "hora_h"', "15h00", "25h00", T(15, 0))


# --- 6) mmaaaa lê MM/AAAA (tesouro-direto/estoque-do-tesouro-direto.mes_estoque) -----------

CASOS_MMAAAA = [
    ("07/2021", D(2021, 7, 1)),
    ("12/2024", D(2024, 12, 1)),
    ("01/1900", D(1900, 1, 1)),
    ("  07/2021 ", D(2021, 7, 1)),
    ("07-2021", D(2021, 7, 1)),
    ("07.2021", D(2021, 7, 1)),
    ("7/2021", None),  # mês de dois dígitos
    ("13/2021", None),
    ("00/2021", None),
    ("07/21", None),  # ano de quatro dígitos
    ("07/0021", None),
    ("2021/07", None),
    ("", None),
]


def test_mmaaaa_le_mes_barra_ano() -> None:
    _confere(_field("date", formato="mmaaaa"), CASOS_MMAAAA)


# --- equivalência entre os motores: corpus aleatório ----------------------------------------

FRAGMENTOS = {
    "dmy_mmm4": [
        "1",
        "14",
        "31",
        "0",
        "29",
        "jan",
        "Dez",
        "DEC",
        "fev",
        "feb",
        "xyz",
        "-",
        "/",
        " ",
        "2007",
        "07",
        "1900",
        "20070",
        ".",
    ],
    "ddmmaa": [
        "0",
        "1",
        "2",
        "3",
        "9",
        "29",
        "31",
        "12",
        "99",
        "00",
        "26",
        "-",
        "/",
        " ",
        "x",
    ],
    "dmmaa": ["0", "1", "2", "9", "12", "99", "05", "-", " "],
    "hora_h": [
        "0",
        "1",
        "7",
        "15",
        "23",
        "24",
        "00",
        "59",
        "60",
        "h",
        "H",
        ":",
        " ",
        "min",
        "5",
    ],
    "dms_lat_dp": [
        "-",
        "+",
        "S",
        "n",
        " ",
        ":",
        "0",
        "12",
        "29",
        "43",
        ",",
        ".",
        "653",
        "90",
        "60",
        "999",
        "°",
        "'",
        '"',
    ],
    "dms_lon_dp": [
        "-",
        "+",
        "W",
        "e",
        "O",
        ":",
        "0",
        "39",
        "37",
        "180",
        "181",
        "22",
        ",",
        ".",
        "012",
        " ",
    ],
    "milhar": [
        "1",
        "2",
        "154",
        "000",
        "12",
        "34",
        " ",
        NBSP,
        NNBSP,
        "  ",
        ",",
        ".",
        "-",
        "+",
        "m",
        "5",
        "99",
    ],
}
CAMPOS = {
    "dmy_mmm4": {"tipo": "date", "formato": "dmy_mmm4"},
    "ddmmaa": {"tipo": "date", "formato": ["ddmmaa", "dmmaa"], "pivo_ano": 50},
    "dmmaa": {"tipo": "date", "formato": "dmmaa", "pivo_ano": 30},
    "hora_h": {"tipo": "time", "formato": "hora_h"},
    "dms_lat_dp": {"tipo": "float64", "formato": "dms_lat_dp"},
    "dms_lon_dp": {"tipo": "float64", "formato": "dms_lon_dp"},
    "milhar": {
        "tipo": "decimal(18,2)",
        "separador_milhar": "espaco",
        "separador_decimal": ",",
    },
}


VALIDOS = {
    "dmy_mmm4": [
        "14-Dez-2007",
        "5/jul/2010",
        "29-fev-2024",
        "01-JAN-1900",
        "31-dec-2099",
    ],
    "ddmmaa": ["211226", "010405", "311299", "10405", "91299", "290224"],
    "dmmaa": ["10405", "91299", "20230"],
    "hora_h": ["15h00", "13h", "7h30", "00h", "23h59", "9H05"],
    "dms_lat_dp": [
        "-12:29:43,653",
        "+00:21:46,990",
        "12:29:43S",
        "N 03:09:39",
        "-90:00:00",
    ],
    "dms_lon_dp": [
        "-39:37:22,012",
        "+002:04:42,0",
        "47:53:15W",
        "E 179:59:59",
        "-180:00:00",
    ],
    "milhar": ["2 154,00", "1 234 567,89", "12 345", "-2 154,5", "999,00"],
}


def _mutado(rng: random.Random, texto: str, alfabeto: str) -> str:
    """O texto válido com 0 a 3 trocas, inserções ou remoções de um caractere."""
    chars = list(texto)
    for _ in range(rng.choice([0, 1, 1, 2, 3])):
        pos = rng.randrange(len(chars) + 1)
        op = rng.choice("ttid")
        if op == "i" or not chars:
            chars.insert(pos, rng.choice(alfabeto))
        elif op == "d":
            del chars[min(pos, len(chars) - 1)]
        else:
            chars[min(pos, len(chars) - 1)] = rng.choice(alfabeto)
    return "".join(chars)


def _corpus(nome: str) -> list[str]:
    """Metade de montagens livres de fragmentos, metade de válidos com defeitos."""
    rng = random.Random(f"formatos-novos-{nome}")
    pecas = FRAGMENTOS[nome]
    alfabeto = "".join(pecas)
    livres = ["".join(rng.choices(pecas, k=rng.randint(1, 7))) for _ in range(3000)]
    mutados = [_mutado(rng, rng.choice(VALIDOS[nome]), alfabeto) for _ in range(3000)]
    return livres + mutados


@pytest.mark.parametrize("nome", list(FRAGMENTOS))
def test_motores_dao_o_mesmo_num_corpus_aleatorio(nome: str) -> None:
    entrada = _corpus(nome)
    sql, pol = _em_massa(_field(**CAMPOS[nome]), entrada)
    assert sql == pol, [
        (e, a, b) for e, a, b in zip(entrada, sql, pol, strict=True) if a != b
    ][:5]
    acertos = sum(v is not None for v in sql)
    assert 300 < acertos < len(sql) - 300, "o corpus precisa ter acertos e erros"


def test_motores_dao_o_mesmo_no_modo_automatico_com_milhar() -> None:
    rng = random.Random("formatos-novos-milhar-auto")
    entrada = [
        "".join(rng.choices(FRAGMENTOS["milhar"], k=rng.randint(1, 7)))
        for _ in range(6000)
    ]
    for tipo in ("decimal(18,2)", "float64", "int64"):
        for sep in (None, ".", "ambos", ","):
            if tipo == "int64" and sep == "ambos":
                continue
            kw: dict[str, Any] = {"separador_milhar": "espaco"}
            if sep:
                kw["separador_decimal"] = sep
            sql, pol = _em_massa(_field(tipo, **kw), entrada)
            assert sql == pol, (tipo, sep)


# --- ida e volta de 1900 a 2100 -----------------------------------------------------------------

DIAS = [
    D(1900, 1, 1) + dt.timedelta(days=i)
    for i in range((D(2100, 12, 31) - D(1900, 1, 1)).days + 1)
]
MES_PT = [
    "jan",
    "fev",
    "mar",
    "abr",
    "mai",
    "jun",
    "jul",
    "ago",
    "set",
    "out",
    "nov",
    "dez",
]
MES_EN = [
    "jan",
    "feb",
    "mar",
    "apr",
    "may",
    "jun",
    "jul",
    "aug",
    "sep",
    "oct",
    "nov",
    "dec",
]


def test_ida_e_volta_dmy_mmm4_de_1900_a_2100() -> None:
    f = _field("date", formato="dmy_mmm4")
    desenhos = [
        lambda d: f"{d.day:02d}-{MES_PT[d.month - 1].capitalize()}-{d.year}",
        lambda d: f"{d.day}/{MES_EN[d.month - 1].upper()}/{d.year}",
        lambda d: f" {d.day:02d}-{MES_PT[d.month - 1]}-{d.year} ",
    ]
    for desenho in desenhos:
        sql, pol = _em_massa(f, [desenho(d) for d in DIAS])
        assert sql == DIAS
        assert pol == DIAS


@pytest.mark.parametrize("pivo", [1, 27, 50, 99])
def test_ida_e_volta_ddmmaa_dentro_da_janela_do_pivo(pivo: int) -> None:
    """Com o pivô p, o ano entre 1900+p e 1999+p volta igual; fora dela, nunca igual."""
    f = _field("date", formato="ddmmaa", pivo_ano=pivo)
    sql, pol = _em_massa(
        f, [f"{d.day:02d}{d.month:02d}{d.year % 100:02d}" for d in DIAS]
    )
    assert sql == pol
    for d, got in zip(DIAS, sql, strict=True):
        if 1900 + pivo <= d.year < 2000 + pivo:
            assert got == d, d
        else:
            assert got != d, d  # outro século (ou, se o dia não existe lá, falha)


@pytest.mark.parametrize("pivo", [1, 50, 99])
def test_ida_e_volta_dmmaa_so_dos_dias_1_a_9(pivo: int) -> None:
    f = _field("date", formato="dmmaa", pivo_ano=pivo)
    dias = [d for d in DIAS if d.day < 10]
    sql, pol = _em_massa(f, [f"{d.day}{d.month:02d}{d.year % 100:02d}" for d in dias])
    assert sql == pol
    for d, got in zip(dias, sql, strict=True):
        if 1900 + pivo <= d.year < 2000 + pivo:
            assert got == d, d
        else:
            assert got != d, d


def test_ida_e_volta_ddmmaa_nunca_le_cinco_digitos() -> None:
    f = _field("date", formato="ddmmaa", pivo_ano=50)
    cinco = [f"{n:05d}" for n in range(100000)]
    sql, pol = _em_massa(f, cinco)
    assert sql == pol
    assert set(sql) == {None}


def test_ida_e_volta_hora_h_todos_os_minutos() -> None:
    f = _field("time", formato="hora_h")
    horas = [T(h, m) for h in range(24) for m in range(60)]
    desenhos = [
        lambda t: f"{t.hour}h{t.minute:02d}",
        lambda t: f"{t.hour:02d}H{t.minute:02d}",
    ]
    for desenho in desenhos:
        sql, pol = _em_massa(f, [desenho(t) for t in horas])
        assert sql == horas
        assert pol == horas
    cheias = [T(h) for h in range(24)]
    sql, pol = _em_massa(f, [f"{h}h" for h in range(24)])
    assert sql == cheias and pol == cheias
    sql, pol = _em_massa(f, [f"{h:02d}h" for h in range(24)])
    assert sql == cheias and pol == cheias


@pytest.mark.parametrize("fmt,limite", [("dms_lat_dp", 90), ("dms_lon_dp", 180)])
def test_ida_e_volta_dms_dois_pontos(fmt: str, limite: int) -> None:
    f = _field("float64", formato=fmt)
    casos: list[tuple[str, float | None]] = []
    for g in range(0, limite + 2):
        for m in range(60):
            for s in ("0", "17,5", "59,999"):
                valor = _dms(g, m, float(s.replace(",", ".")))
                dentro = valor <= limite
                for sinal in ("-", "+"):
                    esperado = (
                        (-valor if sinal == "-" and valor > 0 else valor)
                        if dentro
                        else None
                    )
                    casos.append((f"{sinal}{g:02d}:{m:02d}:{s}", esperado))
    sql, pol = _em_massa(f, [c[0] for c in casos])
    assert sql == pol
    for (texto, esperado), got in zip(casos, sql, strict=True):
        assert got == esperado, texto  # exatamente a conta dos motores, sem tolerância


def test_ida_e_volta_milhar_com_espaco() -> None:
    rng = random.Random("milhar-ida-e-volta")
    inteiros = [0, 1, 999, 1000, 1001, 12345, 999999, 1000000, 10**12 + 7]
    inteiros += [rng.randrange(10 ** rng.randint(1, 14)) for _ in range(3000)]
    entrada, esperado = [], []
    for n in inteiros:
        cents = rng.randrange(100)
        grupos = f"{n:,}".replace(",", rng.choice([" ", NBSP, NNBSP]))
        for sinal in ("", "-"):
            entrada.append(f"{sinal}{grupos},{cents:02d}")
            esperado.append(Decimal(f"{sinal}{n}.{cents:02d}"))
    sql, pol = _em_massa(
        _field("decimal(18,2)", separador_decimal=",", separador_milhar="espaco"),
        entrada,
    )
    assert sql == esperado
    assert pol == esperado


# --- definição do contrato ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "tipo,extra,msg",
    [
        ("date", 'formato = "dmy_mmm3"', "date exige formato entre"),
        ("date", 'formato = "ddmmaa4"', "date exige formato entre"),
        ("date", 'formato = ["dmy", "dd-mmm-aaaa"]', "dd-mmm-aaaa"),
        ("time", 'formato = "hhhmm"', "time exige formato entre"),
        ("time", 'formato = "hora"', "hora"),
        ("float64", 'formato = "dms"', "float64 só aceita formato"),
        ("timestamp", 'formato = "dmy_mmm4"', "timestamp exige formato entre"),
        (
            "timestamp_utc",
            'formato = "ddmmaa"\npivo_ano = 50',
            "timestamp_utc exige formato entre",
        ),
        ("time", 'formato = "ddmmaa"\npivo_ano = 50', "time exige formato entre"),
        ("date", 'formato = "hora_h"', "date exige formato entre"),
        ("date", 'formato = ["ddmmaa", "ddmmaa"]\npivo_ano = 50', "repetido"),
        (
            "date",
            'formato = "dmy_mmm4"\npivo_ano = 50',
            "pivo_ano só vale com formato de ano de dois dígitos",
        ),
        ("date", 'formato = ["dmy_mmm4", "dmy_mmm2"]\npivo_ano = 50', None),
        # os mesmos dígitos em dois formatos: 290223 sairia como 2694-08-07
        (
            "date",
            'formato = ["ddmmaa", "serial_excel"]\npivo_ano = 50',
            "ddmmaa e serial_excel não podem ficar na mesma lista",
        ),
        (
            "date",
            'formato = ["aaaamm", "dmy", "ddmmaa"]\npivo_ano = 50',
            "ddmmaa e aaaamm não podem ficar na mesma lista",
        ),
        (
            "date",
            'formato = ["serial_excel", "dmmaa"]\npivo_ano = 50',
            "dmmaa e serial_excel não podem ficar na mesma lista",
        ),
        ("date", 'formato = ["ddmmaaaa", "ddmmaa", "dmmaa"]\npivo_ano = 50', None),
        ("date", 'formato = ["aaaamm", "serial_excel"]', None),
        (
            "date",
            'formato = "ddmmaa"\npivo_ano = 0',
            "pivo_ano deve ser um inteiro de 1 a 99",
        ),
        (
            "date",
            'formato = "dmmaa"\npivo_ano = 100',
            "pivo_ano deve ser um inteiro de 1 a 99",
        ),
        (
            "date",
            'formato = "ddmmaa"\npivo_ano = 50.5',
            "pivo_ano deve ser um inteiro de 1 a 99",
        ),
    ],
)
def test_definicao_invalida_falha_na_carga_com_mensagem(
    tipo: str, extra: str, msg: str | None
) -> None:
    if msg is None:
        DataContract.from_toml(_toml(tipo, extra))
        return
    _invalido(_toml(tipo, extra), msg)


def test_nome_de_formato_desconhecido_diz_quais_existem() -> None:
    with pytest.raises(ContratoInvalido) as err:
        DataContract.from_toml(_toml("date", 'formato = "dd-mmm-aaaa"'))
    texto = str(err.value)
    assert "'dd-mmm-aaaa'" in texto
    for nome in ("dmy_mmm4", "ddmmaa", "dmmaa", "dmy_mmm2", "mmaaaa"):
        assert nome in texto
    with pytest.raises(ContratoInvalido) as err:
        DataContract.from_toml(_toml("time", 'formato = "HHhMM"'))
    assert "hora_h" in str(err.value)
    with pytest.raises(ContratoInvalido) as err:
        DataContract.from_toml(_toml("float64", 'formato = "dms_lat_colon"'))
    assert "dms_lat_dp" in str(err.value) and "dms_lon_dp" in str(err.value)


def test_separador_milhar_ida_e_volta_do_toml_e_sha_so_onde_declarado() -> None:
    sem = DataContract.from_toml(_toml("decimal(18,2)", 'separador_decimal = ","'))
    com = DataContract.from_toml(
        _toml("decimal(18,2)", 'separador_decimal = ","\nseparador_milhar = "espaco"')
    )
    assert "separador_milhar" not in sem.to_toml()
    assert 'separador_milhar = "espaco"' in com.to_toml()
    assert com.fields[0].separador_milhar == "espaco"
    assert DataContract.from_toml(com.to_toml()).sha256() == com.sha256()
    assert DataContract.from_toml(sem.to_toml()).sha256() == sem.sha256()
    assert sem.sha256() != com.sha256()


def test_formatos_novos_entram_no_sha256_e_no_toml() -> None:
    novos = [
        ("date", 'formato = "dmy_mmm4"'),
        ("date", 'formato = "ddmmaa"\npivo_ano = 50'),
        ("date", 'formato = ["ddmmaa", "dmmaa"]\npivo_ano = 50'),
        ("time", 'formato = "hora_h"'),
        ("float64", 'formato = "dms_lat_dp"'),
        ("float64", 'formato = "dms_lon_dp"'),
    ]
    hashes = set()
    for tipo, extra in novos:
        c = DataContract.from_toml(_toml(tipo, extra))
        assert DataContract.from_toml(c.to_toml()).sha256() == c.sha256()
        hashes.add(c.sha256())
    assert len(hashes) == len(novos)  # nenhum formato novo se confunde com outro
    # o pivô muda o dado, então muda o hash
    a = DataContract.from_toml(_toml("date", 'formato = "ddmmaa"\npivo_ano = 50'))
    b = DataContract.from_toml(_toml("date", 'formato = "ddmmaa"\npivo_ano = 30'))
    assert a.sha256() != b.sha256()


def test_serie_anual_herda_separador_milhar() -> None:
    toml = (
        '[dataset]\nid = "s"\ncontract_version = 1\n[[coluna]]\n'
        'nome = "v_{ano}"\nnome_na_fonte = ["V {ano}"]\nanos = [2020, 2022]\n'
        'tipo = "decimal(18,2)"\nseparador_decimal = ","\nseparador_milhar = "espaco"\n'
    )
    c = DataContract.from_toml(toml)
    resolvido = c.resolve(["V 2020", "V 2021"])
    assert [f.separador_milhar for f in resolvido.fields] == ["espaco", "espaco"]
    assert DataContract.from_toml(c.to_toml()).sha256() == c.sha256()


# --- de ponta a ponta: um contrato com todos os formatos novos --------------------------------

CONTRATO_TODOS = """[dataset]
id = "novos"
contract_version = 1
max_invalid_frac = 0.5

[[coluna]]
nome = "data_conclusao"
nome_na_fonte = ["Data"]
tipo = "date"
formato = ["dmy", "dmy_mmm4", "dmy_mmm2"]
pivo_ano = 50

[[coluna]]
nome = "validade"
nome_na_fonte = ["Validade"]
tipo = "date"
formato = ["ddmmaaaa", "ddmmaa", "dmmaa"]
pivo_ano = 60

[[coluna]]
nome = "horario"
nome_na_fonte = ["Horario"]
tipo = "time"
formato = ["hora_h", "hm"]

[[coluna]]
nome = "latitude"
nome_na_fonte = ["Latitude"]
tipo = "float64"
formato = "dms_lat_dp"

[[coluna]]
nome = "longitude"
nome_na_fonte = ["Longitude"]
tipo = "float64"
formato = "dms_lon_dp"

[[coluna]]
nome = "profundidade"
nome_na_fonte = ["Profundidade"]
tipo = "decimal(18,2)"
remover_sufixo = ["m"]
separador_milhar = "espaco"

[[coluna]]
nome = "competencia"
nome_na_fonte = ["Mes"]
tipo = "date"
formato = "mmaaaa"
"""

LINHAS_TODOS = [
    "14-Dez-2007;211226;15h00;-12:29:43,653;-39:37:22,012;2 154,00;07/2021",
    "31/12/2020;31122099;13h;+00:21:46,990;-66:31:07,805;1.008,00 m;12/2024",
    "5-jul-10;10405;09:30;-90:00:00;-180:00:00;2,963.26;01/1999",
    "14-xyz-2007;1012;25h00;12:29:43;-39:37:60;1,175,70;7/2021",
    ";;;;;;",
]


def test_contrato_com_todos_os_formatos_novos_igual_nos_dois_motores(
    tmp_path: Path,
) -> None:
    contract = DataContract.from_toml(CONTRATO_TODOS)
    raw = tmp_path / "raw" / "a.csv"
    raw.parent.mkdir()
    cab = "Data;Validade;Horario;Latitude;Longitude;Profundidade;Mes\n"
    raw.write_text(cab + "\n".join(LINHAS_TODOS) + "\n", encoding="utf-8")
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    tabela = pq.read_table(d.outputs[0])
    esperado = {
        "data_conclusao": [D(2007, 12, 14), D(2020, 12, 31), D(2010, 7, 5), None, None],
        "validade": [D(2026, 12, 21), D(2099, 12, 31), D(2005, 4, 1), None, None],
        "horario": [T(15, 0), T(13, 0), T(9, 30), None, None],
        "latitude": [_dms(12, 29, 43.653, True), _dms(0, 21, 46.99), -90.0, None, None],
        "longitude": [
            _dms(39, 37, 22.012, True),
            _dms(66, 31, 7.805, True),
            -180.0,
            None,
            None,
        ],
        "profundidade": [D2("2154.00"), D2("1008.00"), D2("2963.26"), None, None],
        "competencia": [D(2021, 7, 1), D(2024, 12, 1), D(1999, 1, 1), None, None],
    }
    got = tabela.to_pydict()
    for nome, valores in esperado.items():
        assert [v is None for v in got[nome]] == [v is None for v in valores], nome
        for lido, certo in zip(got[nome], valores, strict=True):
            if isinstance(certo, float):
                assert lido == pytest.approx(certo, abs=1e-12), nome
            else:
                assert lido == certo, nome
    # a linha 4 tem um valor ruim em cada coluna; a vazia não conta (não é tentada)
    assert d.cast_nulls == {
        "data_conclusao": 1,
        "validade": 1,
        "horario": 1,
        "latitude": 1,
        "longitude": 1,
        "profundidade": 1,
        "competencia": 1,
    }
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    for i, dado in enumerate((frame, frame.lazy())):
        p = _writer(tmp_path / f"l2{i}").write_polars(
            dado, raw, partitions=PARTS, contract=contract
        )
        assert p.cast_nulls == d.cast_nulls
        assert pq.read_table(p.outputs[0]).to_pylist() == tabela.to_pylist()
    assert lake_tipos.conform_polars(frame, contract).cast_nulls == d.cast_nulls
