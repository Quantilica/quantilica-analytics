# ruff: noqa: E501
"""Contrato de colunas tipado (TOML): parsers, motor DuckDB e Polars, Parquet."""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import (
    META_CAST_NULLS,
    META_CONTRACT_VERSION,
    META_MISSING_COLUMNS,
    META_SCHEMA_VERSION,
    REQUIRED_METADATA,
    SCHEMA_VERSION,
    LakeError,
    LakeWriter,
    check_dataset,
    duckdb_view_sql,
    scan_dataset,
)
from quantilica.analytics.lake_parquet import parquet_options, plain_schema
from quantilica.analytics.schema import (
    ContratoInvalido,
    DataContract,
    Field,
    fold_name,
    parse_type,
)

PARTS = {"ano": "2024"}

TOML = """
[dataset]
id = "teste"
contract_version = 2

[[coluna]]
nome = "data_competencia"
nome_na_fonte = ["DT_COMPTC", "dt_comptc"]
tipo = "date"
formato = "dmy"
sentinelas = ["-"]

[[coluna]]
nome = "valor"
nome_na_fonte = ["Valor (R$)", "VL"]
tipo = "decimal(18,2)"

[[coluna]]
nome = "quantidade"
nome_na_fonte = ["Qtd"]
tipo = "int32"

[[coluna]]
nome = "ativo"
nome_na_fonte = ["Situação"]
tipo = "bool"
verdadeiro = ["S", "Sim"]
falso = ["N", "Não"]

[[coluna]]
nome = "codigo_municipio_ibge"
nome_na_fonte = ["Município"]
tipo = "string"
"""


def _contract(**changes: object) -> DataContract:
    c = DataContract.from_toml(TOML)
    data = {**c.__dict__, **changes}
    return DataContract(**data)


def _writer(lake: Path, **kwargs) -> LakeWriter:
    return LakeWriter(
        lake / "src" / "ds",
        DatasetDescriptor(
            source_id="src",
            dataset_id="ds",
            alias="ds",
            partition_keys=["ano"],
            partition_types={"ano": "varchar"},
        ),
        **kwargs,
    )


def _csv(tmp_path: Path, name: str, text: str) -> Path:
    path = tmp_path / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _footer(path: Path) -> dict[str, str]:
    raw = pq.ParquetFile(path).metadata.metadata
    return {k.decode(): v.decode() for k, v in raw.items()}


GOOD = (
    "DT_COMPTC;Valor (R$);Qtd;Situação;Município\n"
    "31/12/2024;1.234,56;10;S;0001234\n"
    "01/01/2025;0,5;2;Não;3550308\n"
    "-;;;;\n"
)


# --- contrato TOML -----------------------------------------------------------------


def test_toml_ida_e_volta() -> None:
    contract = DataContract.from_toml(TOML)
    assert contract.conformado and contract.version == 2
    assert [f.name for f in contract.fields][:2] == ["data_competencia", "valor"]
    assert contract.fields[1].dtype == pl.Decimal(18, 2)
    again = DataContract.from_toml(contract.to_toml())
    assert again.fields == contract.fields
    assert again.version == 2 and again.colunas_extras == "erro"


def test_toml_de_arquivo(tmp_path: Path) -> None:
    path = tmp_path / "x.columns.toml"
    path.write_text(TOML, encoding="utf-8")
    assert DataContract.from_toml(path).dataset_id == "teste"
    assert DataContract.from_toml(str(path)).dataset_id == "teste"


def test_contrato_python_continua_valendo() -> None:
    contract = DataContract("x", [Field("A", pl.Int64)])
    assert not contract.conformado
    assert contract.fields[0].nome_na_fonte == ()
    assert 'tipo = "int64"' in contract.to_toml()


@pytest.mark.parametrize(
    ("trecho", "mensagem"),
    [
        ('nome = "Data"\ntipo = "string"', "fora do padrão"),
        (f'nome = "a{"b" * 63}"\ntipo = "string"', "fora do padrão"),
        ('nome = "x"\ntipo = "inteiro"', "não permitido"),
        ('nome = "x"\ntipo = "decimal(40,2)"', "precisão"),
        ('nome = "x"\ntipo = "date"', "exige formato"),
        ('nome = "x"\ntipo = "date"\nformato = "mdy_inexistente"', "exige formato"),
        ('nome = "x"\ntipo = "timestamp"', "exige formato"),
        ('nome = "x"\ntipo = "int32"\nformato = "dmy"', "formato só vale"),
        ('nome = "x"\ntipo = "bool"', "exige verdadeiro e falso"),
        (
            'nome = "x"\ntipo = "bool"\nverdadeiro = ["S"]\nfalso = ["s"]',
            "em comum",
        ),
        ('nome = "x"\ntipo = "string"\nverdadeiro = ["S"]', "só valem para bool"),
        ('nome = "x"\ntipo = "float64"\nmax_invalid_frac = 2', "entre 0 e 1"),
        ('nome = "x"\ntipo = "string"\nseparador_decimal = ","', "numéricos"),
        ('nome = "x"\ntipo = "string"\nnada = 1', "chaves desconhecidas"),
    ],
)
def test_contrato_invalido(trecho: str, mensagem: str) -> None:
    text = f'[dataset]\nid = "t"\ncontract_version = 1\n[[coluna]]\n{trecho}\n'
    with pytest.raises(ContratoInvalido, match=mensagem):
        DataContract.from_toml(text)


def test_contrato_duplicados_e_sinonimos_em_conflito() -> None:
    base = '[dataset]\nid = "t"\n'
    dup = (
        base
        + '[[coluna]]\nnome="a"\ntipo="string"\n[[coluna]]\nnome="a"\ntipo="string"\n'
    )
    with pytest.raises(ContratoInvalido, match="duplicado"):
        DataContract.from_toml(dup)
    conflito = (
        base
        + '[[coluna]]\nnome="a"\nnome_na_fonte=["UF"]\ntipo="string"\n'
        + '[[coluna]]\nnome="b"\nnome_na_fonte=["uf"]\ntipo="string"\n'
    )
    with pytest.raises(ContratoInvalido, match="também casa"):
        DataContract.from_toml(conflito)
    with pytest.raises(ContratoInvalido, match="TOML inválido"):
        DataContract.from_toml("[dataset\n")
    with pytest.raises(ContratoInvalido, match="nenhuma"):
        DataContract.from_toml(base)


def test_fold_name() -> None:
    assert fold_name("  Situação (UF)_") == fold_name("situacao uf") == "situacaouf"


# --- parsers: a mesma tabela nos dois motores ----------------------------------------

D = dt.date
T = dt.datetime
Tm = dt.time


def _pares(tipo, kw, pares):
    """Caso de paridade a partir de pares (entrada, esperado), sem desalinhar listas."""
    return (tipo, kw, [e for e, _ in pares], [v for _, v in pares])


_N = None
_D = Decimal
DATAS_SAS = [
    _pares(
        "date",
        {"formato": "sas_zero"},
        [
            ("15JAN2020", D(2020, 1, 15)),
            ("15JAN2020:00:00:00", D(2020, 1, 15)),
            ("15jan2020:00:00:00", D(2020, 1, 15)),
            ("15Jan2020:00:00:00.000", D(2020, 1, 15)),
            ("05MAI2021", D(2021, 5, 5)),
            ("05MAY2021", D(2021, 5, 5)),
            ("01FEV2022", D(2022, 2, 1)),
            ("01FEB2022", D(2022, 2, 1)),
            ("10ABR2022", D(2022, 4, 10)),
            ("10APR2022", D(2022, 4, 10)),
            ("31AGO2022", D(2022, 8, 31)),
            ("31AUG2022", D(2022, 8, 31)),
            ("30SET2022", D(2022, 9, 30)),
            ("30SEP2022", D(2022, 9, 30)),
            ("01OUT2022", D(2022, 10, 1)),
            ("01OCT2022", D(2022, 10, 1)),
            ("25DEZ2022", D(2022, 12, 25)),
            ("25DEC2022", D(2022, 12, 25)),
            ("5mar1000", D(1000, 3, 5)),
            ("31DEZ9999", D(9999, 12, 31)),
            (" 15JAN2020:00:00:00 ", D(2020, 1, 15)),
            ("15JAN2020:00:00:01", _N),
            ("15JAN2020:12:00:00", _N),
            ("15JAN2020:01:00:00", _N),
            ("15JAN2020:00:01:00", _N),
            ("15JAN2020:00:00", _N),
            ("31FEB2020", _N),
            ("29FEB2020", D(2020, 2, 29)),
            ("29FEB2021", _N),
            ("32JAN2020", _N),
            ("00JAN2020", _N),
            ("15JAN0999", _N),
            ("15JAN20", _N),
            ("15JANEIRO2020", _N),
            ("15XYZ2020", _N),
            ("15 JAN 2020", _N),
            ("15-JAN-2020", _N),
            ("2020-01-15", _N),
            ("", _N),
        ],
    ),
    _pares(
        "date",
        {"formato": "dmy_zero"},
        [
            ("15/01/2020 00:00:00", D(2020, 1, 15)),
            ("15/01/2020 12:30:00", _N),
            ("15/01/2020 00:00:59", _N),
            ("15/01/2020 23:59:59", _N),
            ("15/01/2020 00:00:00.000", D(2020, 1, 15)),
        ],
    ),
    _pares(
        "timestamp",
        {"formato": "sas"},
        [
            ("15JAN2020:13:45:30", T(2020, 1, 15, 13, 45, 30)),
            ("15jan2020:00:00:00", T(2020, 1, 15)),
            ("05MAI2021:23:59:59", T(2021, 5, 5, 23, 59, 59)),
            ("05MAY2021:08:05:09.5", T(2021, 5, 5, 8, 5, 9, 500000)),
            ("30SET2022:00:00:00", T(2022, 9, 30)),
            ("30SEP2022:12:00:00", T(2022, 9, 30, 12)),
            ("31DEZ2022:23:59:59.123456", T(2022, 12, 31, 23, 59, 59, 123456)),
            ("15JAN2020:24:00:00", _N),
            ("15JAN2020:25:00:00", _N),
            ("15JAN2020:12:60:00", _N),
            ("15JAN2020:12:00:60", _N),
            ("15JAN2020", _N),
            ("15JAN2020:12:00", _N),
            ("15JAN2020:12:00:00Z", _N),
            ("15JAN2020:12:00:00-03:00", _N),
            ("31FEB2020:12:00:00", _N),
            ("15XYZ2020:12:00:00", _N),
            ("15JAN20:12:00:00", _N),
            ("15JAN0999:12:00:00", _N),
            ("2020-01-15 12:00:00", _N),
            ("", _N),
        ],
    ),
    _pares(
        "timestamp_utc",
        {"formato": "sas"},
        [
            ("15JAN2020:13:45:30", T(2020, 1, 15, 13, 45, 30)),
            ("31DEZ2022:00:00:00", T(2022, 12, 31)),
        ],
    ),
]
DATAS_LISTA = [
    _pares(
        "date",
        {"formato": "dmy_mmm2"},
        [
            ("01/mar/12", D(2012, 3, 1)),
            ("01-mar-12", D(2012, 3, 1)),
            ("01/MAR/12", D(2012, 3, 1)),
            ("1/Mar/49", D(2049, 3, 1)),
            ("15/mai/50", D(1950, 5, 15)),
            ("15/MAY/99", D(1999, 5, 15)),
            ("31/dez/00", D(2000, 12, 31)),
            ("10/fev/24", D(2024, 2, 10)),
            ("10/feb/24", D(2024, 2, 10)),
            ("10/ago/24", D(2024, 8, 10)),
            ("10/set/24", D(2024, 9, 10)),
            ("10/oct/24", D(2024, 10, 10)),
            (" 01/mar/12 ", D(2012, 3, 1)),
            ("30/fev/12", _N),
            ("29/fev/12", D(2012, 2, 29)),
            ("29/fev/13", _N),
            ("32/mar/12", _N),
            ("00/mar/12", _N),
            ("01/xyz/12", _N),
            ("01/março/12", _N),
            ("01/mar/2012", _N),
            ("01/mar/012", _N),
            ("01/03/12", _N),
            ("01mar12", _N),
            ("01/mar/1", _N),
            ("", _N),
        ],
    ),
    _pares(
        "date",
        {"formato": ["dmy_zero", "sas_zero", "dmy_mmm2"]},
        [
            ("15/01/2020", D(2020, 1, 15)),
            ("15/01/2020 00:00:00", D(2020, 1, 15)),
            ("01FEB2012", D(2012, 2, 1)),
            ("01/mar/12", D(2012, 3, 1)),
            ("27MAR2024:00:00:00", D(2024, 3, 27)),
            ("27mar2024", D(2024, 3, 27)),
            ("15/01/2020 10:00:00", _N),
            ("27MAR2024:10:00:00", _N),
            ("2020-01-15", _N),
            ("01/mar/2012", _N),
            ("31/02/2020", _N),
            ("x", _N),
            ("", _N),
            ("-", _N),
        ],
    ),
    # a ordem só decide quando dois formatos casam: "202412" é aaaamm e serial_excel
    _pares(
        "date",
        {"formato": ["aaaamm", "serial_excel"]},
        [
            ("202412", D(2024, 12, 1)),
            ("45000", D(2023, 3, 15)),
        ],
    ),
    _pares(
        "date",
        {"formato": ["serial_excel", "aaaamm"]},
        [
            ("202412", D(1899, 12, 30) + dt.timedelta(days=202412)),
            ("45000", D(2023, 3, 15)),
            ("2024-12", D(2024, 12, 1)),
        ],
    ),
    _pares("date", {"formato": ["dmy"]}, [("31/12/2024", D(2024, 12, 31)), ("x", _N)]),
    _pares(
        "timestamp",
        {"formato": "dmy_opt_hms"},
        [
            ("15/01/2020", T(2020, 1, 15)),
            ("15/01/2020 13:45:30", T(2020, 1, 15, 13, 45, 30)),
            ("15/01/2020 13:45", T(2020, 1, 15, 13, 45)),
            ("1/2/2024 08:05", T(2024, 2, 1, 8, 5)),
            ("15/01/2020 00:00:00.123", T(2020, 1, 15, 0, 0, 0, 123000)),
            ("15/01/2020T10:00:00", T(2020, 1, 15, 10)),
            ("15/01/2020 24:00:00", _N),
            ("15/01/2020 12:60:00", _N),
            ("15/01/2020 12:00:60", _N),
            ("15/01/2020 12:00:00.1234567", _N),
            ("15/01/2020 12:00:00-03:00", _N),
            ("31/02/2020", _N),
            ("31/02/2020 10:00", _N),
            ("15/01/2020 ", T(2020, 1, 15)),
            ("2020-01-15", _N),
            ("15-01-2020", _N),
            ("", _N),
        ],
    ),
    _pares(
        "timestamp",
        {"formato": "ymd_opt_hms"},
        [
            ("2024-01-02", T(2024, 1, 2)),
            ("2024-12-31", T(2024, 12, 31)),
            ("2024-01-02 10:11:12", T(2024, 1, 2, 10, 11, 12)),
            ("2024-01-02T10:11:12.5", T(2024, 1, 2, 10, 11, 12, 500000)),
            ("2024-01-02T23:59", T(2024, 1, 2, 23, 59)),
            ("2024-01-02 25:00:00", _N),
            ("2024-01-02T10:11:12Z", _N),
            ("2024-01-02 10:11:12-03:00", _N),
            ("2024-02-30", _N),
            ("2024-13-01", _N),
            ("0999-01-01", _N),
            ("20240102", _N),
            ("02/01/2024", _N),
        ],
    ),
    _pares(
        "timestamp",
        {"formato": "sas_opt"},
        [
            ("15JAN2020", T(2020, 1, 15)),
            ("15jan2020", T(2020, 1, 15)),
            ("15JAN2020:13:45:30", T(2020, 1, 15, 13, 45, 30)),
            ("27MAR2024:00:00:00", T(2024, 3, 27)),
            ("05MAI2021:08:05:09.5", T(2021, 5, 5, 8, 5, 9, 500000)),
            ("15JAN2020:24:00:00", _N),
            ("15JAN2020:12:60:00", _N),
            ("15JAN2020:12:00:60", _N),
            ("15JAN2020:12:00", _N),
            ("15JAN2020:12:00:00Z", _N),
            ("31FEB2020", _N),
            ("15XYZ2020", _N),
            ("15JAN20", _N),
            ("15/01/2020", _N),
            ("", _N),
        ],
    ),
    _pares(
        "timestamp",
        {"formato": ["dmy_opt_hms", "sas_opt", "ymd_opt_hms"]},
        [
            ("15/01/2020", T(2020, 1, 15)),
            ("15/01/2020 10:00:00", T(2020, 1, 15, 10)),
            ("27MAR2024", T(2024, 3, 27)),
            ("27MAR2024:11:12:13", T(2024, 3, 27, 11, 12, 13)),
            ("2020-01-15", T(2020, 1, 15)),
            ("2020-01-15 10:00:00", T(2020, 1, 15, 10)),
            ("2020-01-15 25:00:00", _N),
            ("15.01.2020", _N),
            ("x", _N),
        ],
    ),
    _pares(
        "timestamp",
        {"formato": "dmy_hms_hifen"},
        [
            ("31-12-2024 23:59:59", T(2024, 12, 31, 23, 59, 59)),
            ("31-12-2024 23:59", T(2024, 12, 31, 23, 59)),
            ("1-2-2024 08:05", T(2024, 2, 1, 8, 5)),
            ("31-12-2024T10:00:00.5", T(2024, 12, 31, 10, 0, 0, 500000)),
            ("31-12-2024 10:00:00.1234567", _N),
            ("31-12-2024 24:00:00", _N),
            ("31-12-2024 10:60", _N),
            ("31-12-2024 10:00:60", _N),
            ("31-12-2024 10:00:00-03:00", _N),
            ("31-12-2024", _N),
            ("31-02-2024 10:00", _N),
            ("31/12/2024 10:00", _N),
            ("2024-12-31 10:00", _N),
            ("", _N),
        ],
    ),
    _pares(
        "timestamp_utc",
        {"formato": "dmy_hms_hifen"},
        [
            ("31-12-2024 10:00:00-03:00", T(2024, 12, 31, 13)),
            ("31-12-2024 10:00:00Z", T(2024, 12, 31, 10)),
            ("31-12-2024 10:00", T(2024, 12, 31, 10)),
        ],
    ),
    _pares(
        "timestamp",
        {"formato": "dmy_opt_hms_hifen"},
        [
            ("15-01-2020", T(2020, 1, 15)),
            ("15-01-2020 13:45:30", T(2020, 1, 15, 13, 45, 30)),
            ("1-2-2024 08:05", T(2024, 2, 1, 8, 5)),
            ("15-01-2020 00:00:00.123", T(2020, 1, 15, 0, 0, 0, 123000)),
            ("15-01-2020 24:00:00", _N),
            ("15-01-2020 12:60:00", _N),
            ("15-01-2020 12:00:60", _N),
            ("15-01-2020 12:00:00.1234567", _N),
            ("15-01-2020 12:00:00-03:00", _N),
            ("31-02-2020", _N),
            ("15/01/2020", _N),
            ("2020-01-15", _N),
            ("", _N),
        ],
    ),
    _pares(
        "timestamp_utc",
        {"formato": "dmy_opt_hms_hifen"},
        [
            ("15-01-2020", T(2020, 1, 15)),
            ("15-01-2020 10:00:00-03:00", T(2020, 1, 15, 13)),
        ],
    ),
    _pares(
        "timestamp",
        {"formato": ["dmy_opt_hms", "dmy_opt_hms_hifen"]},
        [
            ("15/01/2020", T(2020, 1, 15)),
            ("15-01-2020 10:00:00", T(2020, 1, 15, 10)),
            ("15.01.2020", _N),
        ],
    ),
    _pares(
        "timestamp",
        {"formato": "dmy_mmm2_opt"},
        [
            ("01/mar/12", T(2012, 3, 1)),
            ("01-mar-12", T(2012, 3, 1)),
            ("01/MAR/12", T(2012, 3, 1)),
            ("1/Mar/49", T(2049, 3, 1)),
            ("15/mai/50", T(1950, 5, 15)),
            ("15/MAY/99", T(1999, 5, 15)),
            ("31/dez/00", T(2000, 12, 31)),
            ("01/mar/12 01:00:00", T(2012, 3, 1, 1)),
            ("01-mar-12 23:59:59", T(2012, 3, 1, 23, 59, 59)),
            ("15/set/24 08:05:09.5", T(2024, 9, 15, 8, 5, 9, 500000)),
            ("15/set/24 00:00:00.123456", T(2024, 9, 15, 0, 0, 0, 123456)),
            (" 01/mar/12 13:45:30 ", T(2012, 3, 1, 13, 45, 30)),
            ("01/mar/12 24:00:00", _N),
            ("01/mar/12 25:00:00", _N),
            ("01/mar/12 12:60:00", _N),
            ("01/mar/12 12:00:60", _N),
            ("01/mar/12 12:00", _N),
            ("01/mar/12 12:00:00.1234567", _N),
            ("01/mar/12 12:00:00Z", _N),
            ("01/mar/12 12:00:00-03:00", _N),
            ("01/mar/12T12:00:00", _N),
            ("30/fev/12", _N),
            ("30/fev/12 10:00:00", _N),
            ("29/fev/12", T(2012, 2, 29)),
            ("29/fev/13", _N),
            ("32/mar/12", _N),
            ("01/xyz/12", _N),
            ("01/março/12", _N),
            ("01/mar/2012", _N),
            ("01/mar/2012 10:00:00", _N),
            ("01/03/12", _N),
            ("27MAR2024", _N),
            ("", _N),
        ],
    ),
    _pares(
        "timestamp_utc",
        {"formato": "dmy_mmm2_opt"},
        [
            ("01/mar/12", T(2012, 3, 1)),
            ("01-mar-12 01:00:00", T(2012, 3, 1, 1)),
            ("15/mai/50 10:11:12", T(1950, 5, 15, 10, 11, 12)),
        ],
    ),
    # a coluna de defesa do capes: formatos misturados, 7 linhas com hora real
    _pares(
        "timestamp",
        {"formato": ["dmy_opt_hms", "dmy_mmm2_opt", "sas_opt"]},
        [
            ("15/01/2020", T(2020, 1, 15)),
            ("15/01/2020 00:00:00", T(2020, 1, 15)),
            ("15/01/2020 01:00:00", T(2020, 1, 15, 1)),
            ("01FEB2012", T(2012, 2, 1)),
            ("01/mar/12", T(2012, 3, 1)),
            ("01/mar/12 01:00:00", T(2012, 3, 1, 1)),
            ("27MAR2024:00:00:00", T(2024, 3, 27)),
            ("27MAR2024:01:00:00", T(2024, 3, 27, 1)),
            ("01/mar/2012", _N),
            ("x", _N),
        ],
    ),
    _pares(
        "timestamp_utc",
        {"formato": "dmy_opt_hms"},
        [
            ("15/01/2020", T(2020, 1, 15)),
            ("15/01/2020 10:00:00-03:00", T(2020, 1, 15, 13)),
            ("15/01/2020 10:00:00Z", T(2020, 1, 15, 10)),
        ],
    ),
    _pares(
        "timestamp_utc",
        {"formato": "ymd_opt_hms"},
        [
            ("2024-01-02", T(2024, 1, 2)),
            ("2024-01-02 10:00:00+05:30", T(2024, 1, 2, 4, 30)),
        ],
    ),
    _pares(
        "timestamp_utc",
        {"formato": ["sas_opt", "dmy_opt_hms"]},
        [
            ("27MAR2024", T(2024, 3, 27)),
            ("15/01/2020", T(2020, 1, 15)),
        ],
    ),
]
DATAS_ZERO = [
    _pares(
        "date",
        {"formato": "ymd_zero"},
        [
            ("2024-12-31", D(2024, 12, 31)),
            ("2024-12-31T00:00:00", D(2024, 12, 31)),
            ("2024-12-31 00:00:00", D(2024, 12, 31)),
            ("2024-12-31T00:00:00.000", D(2024, 12, 31)),
            ("2024-12-31 00:00:00.0", D(2024, 12, 31)),
            ("2024-1-5", D(2024, 1, 5)),
            (" 2024-12-31 00:00:00 ", D(2024, 12, 31)),
            ("2024-12-31T00:00:01", _N),
            ("2024-12-31 12:00:00", _N),
            ("2024-12-31T00:01:00", _N),
            ("2024-12-31T01:00:00", _N),
            ("2024-12-31T00:00:00.001", _N),
            ("2024-12-31T00:00", _N),
            ("2024-12-31T00:00:00Z", D(2024, 12, 31)),
            ("2019-01-31T00:00:00Z", D(2019, 1, 31)),
            ("2024-05-01T00:00:00-03:00", D(2024, 5, 1)),
            ("2024-05-01 00:00:00+05:30", D(2024, 5, 1)),
            ("2024-05-01T00:00:00.000-0300", D(2024, 5, 1)),
            ("2024-05-01T00:00:00-03", D(2024, 5, 1)),
            ("2024-05-01T00:00:00 Z", D(2024, 5, 1)),
            ("2024-05-01T03:00:00Z", _N),
            ("2024-05-01T00:00:01-03:00", _N),
            ("2024-05-01T00:00:00-15:00", _N),
            ("2024-05-01T00:00:00-03:60", _N),
            ("2024-05-01T00:00:00+", _N),
            ("2024-05-01Z", _N),
            ("2024-05-01-03:00", _N),
            ("2024-02-30", _N),
            ("2024-13-01", _N),
            ("0999-01-01", _N),
            ("31/12/2024", _N),
            ("20241231", _N),
            ("", _N),
        ],
    ),
    _pares(
        "date",
        {"formato": "dmy_zero"},
        [
            ("31/12/2024", D(2024, 12, 31)),
            ("31/12/2024 00:00:00", D(2024, 12, 31)),
            ("31/12/2024T00:00:00.000", D(2024, 12, 31)),
            ("1/2/2024", D(2024, 2, 1)),
            ("31/12/2024 00:00:00Z", D(2024, 12, 31)),
            ("31/12/2024T00:00:00-03:00", D(2024, 12, 31)),
            ("31/12/2024 00:00:00.000+0530", D(2024, 12, 31)),
            ("31/12/2024 00:00:00 Z", D(2024, 12, 31)),
            ("31/12/2024 03:00:00Z", _N),
            ("31/12/2024 00:00:01-03:00", _N),
            ("31/12/2024Z", _N),
            ("31/12/2024 00:00:01", _N),
            ("31/12/2024 10:30:00", _N),
            ("31/12/2024 00:00", _N),
            ("31/02/2024", _N),
            ("31-12-2024", _N),
            ("2024-12-31", _N),
            ("31/12/24", _N),
        ],
    ),
]
NUMEROS = [
    _pares(
        "float64",
        {},
        [
            (",64", 0.64),
            ("-,5", -0.5),
            ("+,25", 0.25),
            (".5", 0.5),
            (",00", 0.0),
            (",500", 0.5),
            ("2,99E-2", 0.0299),
            ("4,28E-02", 0.0428),
            ("1,5e3", 1500.0),
            ("1.5e3", 1500.0),
            ("-2,5E+1", -25.0),
            (",5e1", 5.0),
            ("1e3", 1000.0),
            ("1,5E", _N),
            ("1,5e", _N),
            ("e5", _N),
            (",e5", _N),
            ("1,2,3", _N),
            ("1.2.3,4", _N),
            ("2,9,9E-2", _N),
            ("1,5e3,2", _N),
            ("1.234,5e3", _N),
            ("1,000", _N),
            ("1.234", _N),
            ("1,5E2.5", _N),
            ("--,5", _N),
            (",", _N),
            (".", _N),
            ("1e400", _N),
        ],
    ),
    _pares(
        "float64",
        {"separador_decimal": ","},
        [
            (",64", 0.64),
            ("-,5", -0.5),
            ("2,99E-2", 0.0299),
            ("1,5e3", 1500.0),
            ("1e3", 1000.0),
            ("1.5e3", _N),
            (".5", _N),
            ("1.234,5", 1234.5),
            ("1.234", 1234.0),
        ],
    ),
    _pares(
        "float64",
        {"separador_decimal": "."},
        [
            (".5", 0.5),
            ("-.5", -0.5),
            ("2.99E-2", 0.0299),
            ("1.5e3", 1500.0),
            (",64", _N),
            ("2,99E-2", _N),
            ("1,234.5", 1234.5),
        ],
    ),
    _pares(
        "time",
        {"formato": "hms"},
        [
            ("13:45:30", Tm(13, 45, 30)),
            ("9:05:00", Tm(9, 5)),
            ("00:00:00", Tm(0, 0)),
            ("23:59:59", Tm(23, 59, 59)),
            ("12:00:00.5", Tm(12, 0, 0, 500000)),
            ("12:00:00,25", Tm(12, 0, 0, 250000)),
            ("12:00:00.123456", Tm(12, 0, 0, 123456)),
            ("12:00:00.1234560", Tm(12, 0, 0, 123456)),
            (" 08:30:00 ", Tm(8, 30)),
            ("24:00:00", _N),
            ("25:00:00", _N),
            ("12:60:00", _N),
            ("12:00:60", _N),
            ("12:00", _N),
            ("12:00:00.1234567", _N),
            ("1200", _N),
            ("12h30", _N),
            ("12:00:00Z", _N),
            ("2024-01-01 12:00:00", _N),
            ("x", _N),
            ("", _N),
            ("-", _N),
        ],
    ),
    _pares(
        "time",
        {"formato": "hm"},
        [
            ("13:45", Tm(13, 45)),
            ("9:05", Tm(9, 5)),
            ("00:00", Tm(0, 0)),
            ("23:59", Tm(23, 59)),
            ("24:00", _N),
            ("12:60", _N),
            ("13:45:30", _N),
            ("1345", _N),
            ("", _N),
        ],
    ),
    _pares(
        "time",
        {"formato": "hms_ou_hm"},
        [
            ("13:45:30", Tm(13, 45, 30)),
            ("13:45", Tm(13, 45)),
            ("9:05", Tm(9, 5)),
            ("24:00", _N),
            ("24:00:00", _N),
            ("12:00:60", _N),
            ("12:60", _N),
            ("x", _N),
        ],
    ),
    _pares(
        "time",
        {"formato": ["hm", "hms"], "sentinelas": ("--:--",)},
        [
            ("13:45", Tm(13, 45)),
            ("13:45:30", Tm(13, 45, 30)),
            ("--:--", _N),
            ("--", _N),
        ],
    ),
    _pares(
        "float64",
        {"separador_decimal": "ambos"},
        [
            ("-12,5", -12.5),
            ("12.5", 12.5),
            (",5", 0.5),
            (".5", 0.5),
            ("-,5", -0.5),
            ("1,5E-3", 0.0015),
            ("1.5e3", 1500.0),
            ("1,5e3", 1500.0),
            ("12", 12.0),
            ("1,000", 1.0),
            ("1.234", 1.234),
            ("1,234", 1.234),
            ("+3,5", 3.5),
            ("0,50", 0.5),
            ("1.234,56", _N),
            ("1,234.56", _N),
            ("1,2,3", _N),
            ("1.2.3", _N),
            ("1.234.567", _N),
            ("1,234,567", _N),
            ("1,5E", _N),
            ("e5", _N),
            (",", _N),
            ("--1", _N),
            ("1,5e3,2", _N),
            ("abc", _N),
            ("", _N),
        ],
    ),
    _pares(
        "decimal(18,2)",
        {"separador_decimal": "ambos"},
        [
            ("-12,5", _D("-12.50")),
            ("12.5", _D("12.50")),
            (",5", _D("0.50")),
            (".5", _D("0.50")),
            ("1,5E-1", _D("0.15")),
            ("1.5e1", _D("15.00")),
            ("1,50", _D("1.50")),
            ("1,000", _D("1.00")),
            ("1.234", _N),
            ("1,234", _N),
            ("1.234,56", _N),
            ("1,234.56", _N),
            ("1,2,3", _N),
            ("1.2.3", _N),
            ("x", _N),
        ],
    ),
    _pares(
        "decimal(18,3)",
        {"separador_decimal": "ambos"},
        [
            ("1.234", _D("1.234")),
            ("1,234", _D("1.234")),
            ("1,000", _D("1.000")),
        ],
    ),
    _pares(
        "decimal(18,4)",
        {},
        [
            (",64", _D("0.6400")),
            ("-,5", _D("-0.5000")),
            ("+,25", _D("0.2500")),
            (".5", _D("0.5000")),
            (",00", _D("0.0000")),
            ("2,99E-2", _D("0.0299")),
            ("4,28E-02", _D("0.0428")),
            ("1,5e3", _D("1500.0000")),
            ("1.5e3", _D("1500.0000")),
            ("1,2345e-1", _N),
            ("1,2340e-1", _D("0.1234")),
            ("12345e-2", _D("123.4500")),
            ("1e-5", _N),
            ("1e30", _N),
            ("1e-61", _N),
            ("1,5E", _N),
            ("e5", _N),
            ("1,2,3", _N),
            ("1,000", _N),
            ("1.234", _N),
            ("0e5", _D("0.0000")),
            ("0,0e-9", _D("0.0000")),
        ],
    ),
    _pares(
        "decimal(18,2)",
        {"separador_decimal": ","},
        [
            (",64", _D("0.64")),
            ("2,99E-2", _N),
            ("2,50E-1", _D("0.25")),
            ("4,28E+1", _D("42.80")),
            ("1,5e3", _D("1500.00")),
            ("1e2", _D("100.00")),
            ("0,5e-1", _D("0.05")),
            ("5e-3", _N),
            ("1.5e3", _N),
            ("1e-2", _D("0.01")),
            ("100e-4", _D("0.01")),
            ("1e-2,5", _N),
        ],
    ),
    _pares(
        "decimal(18,2)",
        {"separador_decimal": "."},
        [
            (".5", _D("0.50")),
            ("2.50E-1", _D("0.25")),
            ("2.99E-2", _N),
            ("1.5e3", _D("1500.00")),
            ("2,5e-1", _N),
            (",64", _N),
        ],
    ),
    # inteiro: sem notação científica nem fração não nula, nem sem parte inteira
    _pares(
        "int32",
        {},
        [
            (",5", _N),
            ("1,5e3", _N),
            ("1e3", _N),
            ("2,99E-2", _N),
            (",0", _N),
            ("12,00", 12),
        ],
    ),
    _pares("int64", {"separador_decimal": ","}, [(",00", _N), ("1e3", _N), ("3,0", 3)]),
]

CASES = [
    ("date", {"formato": "dmy"}, ["31/12/2024", "1/2/2024", "31/02/2024", "x", " 5-3-2020 ", "", "-"],
     [D(2024, 12, 31), D(2024, 2, 1), None, None, D(2020, 3, 5), None, None]),
    ("date", {"formato": "ymd"}, ["2024-12-31", "2024/1/2", "20241231", "2024-02-30", "31/12/2024"],
     [D(2024, 12, 31), D(2024, 1, 2), D(2024, 12, 31), None, None]),
    ("date", {"formato": "aaaamm"}, ["202412", "2024-12", "2024/13", "12/2024"],
     [D(2024, 12, 1), D(2024, 12, 1), None, None]),
    ("date", {"formato": "aaaamm"}, ["2024/12", "2024.01", "2024-00", "202400", "2024-1", "24-12", "0999-12"],
     [D(2024, 12, 1), D(2024, 1, 1), None, None, None, None, None]),
    ("date", {"formato": "mmaaaa"}, ["12/2024", "01-2024", "03.2025", "00/2024", "13/2024", "12/24", "1/2024", "12/0999", "12/10000", "2024/12", "12 2024", "x", " 06/2020 "],
     [D(2024, 12, 1), D(2024, 1, 1), D(2025, 3, 1), None, None, None, None, None, None, None, None, None, D(2020, 6, 1)]),
    ("date", {"formato": "mmm-aaaa"}, ["Jan-2024", "dez/2024", "MAR 2024", "Março-2024", "fev.2024", "xyz-2024", "may-2024"],
     [D(2024, 1, 1), D(2024, 12, 1), D(2024, 3, 1), D(2024, 3, 1), D(2024, 2, 1), None, D(2024, 5, 1)]),
    ("date", {"formato": "serial_excel"}, ["45000", "45000,5", "44927.9", "0", "abc", "3000000"],
     [D(2023, 3, 15), D(2023, 3, 15), D(2023, 1, 1), None, None, None]),
    ("timestamp", {"formato": "iso"}, ["2024-12-31T23:59:59.123456", "2024-12-31 23:59", "2024-12-31T23:59:59Z", "2024-13-31 10:00", "2024-12-31 25:00:00"],
     [T(2024, 12, 31, 23, 59, 59, 123456), T(2024, 12, 31, 23, 59), None, None, None]),
    ("timestamp", {"formato": "dmy_hms"}, ["31/12/2024 23:59:59", "1/2/2024 08:05", "31/12/2024"],
     [T(2024, 12, 31, 23, 59, 59), T(2024, 2, 1, 8, 5), None]),
    ("timestamp_utc", {"formato": "iso"}, ["2024-12-31T23:59:59.5Z", "2024-12-31 10:00:00-03:00", "2024-12-31 10:00:00 +0530", "2024-12-31 10:00"],
     [T(2024, 12, 31, 23, 59, 59, 500000), T(2024, 12, 31, 13), T(2024, 12, 31, 4, 30), T(2024, 12, 31, 10)]),
    ("float64", {}, ["1.234,56", "1,234.56", "1.234.567", "1234.5", "1,5", "-3", "+5", "1e3", "abc", "", "1 2"],
     [1234.56, 1234.56, 1234567.0, 1234.5, 1.5, -3.0, 5.0, 1000.0, None, None, None]),
    ("float64", {"separador_decimal": ","}, ["1.234", "1,234", "1.5"], [1234.0, 1.234, None]),
    ("float64", {"separador_decimal": "."}, ["1.234", "1,234", "1,5"], [1.234, 1234.0, None]),
    ("int32", {}, ["12", "1.234", "12,0", "12.0", "12.5", "3000000000", "-4", "x"],
     [12, None, 12, 12, None, None, -4, None]),
    ("int64", {}, ["3000000000", "1.234.567"], [3000000000, 1234567]),
    ("decimal(18,2)", {}, ["1.234,56", "1,5", "0.50", "1.505", "1,500", "abc", "-0,5", ".5", "12345678901234567890"],
     [Decimal("1234.56"), Decimal("1.50"), Decimal("0.50"), None, None, None, Decimal("-0.50"), Decimal("0.50"), None]),
    ("bool", {"verdadeiro": ("S", "Sim"), "falso": ("N", "Não")}, ["S", "sim", "n", "NÃO", "x", ""],
     [True, True, False, False, None, None]),
    ("string", {"sentinelas": ("-",)}, ["a", "-", " b ", ""], ["a", None, " b ", None]),
]  # fmt: skip
CASES += NUMEROS + DATAS_ZERO + DATAS_SAS + DATAS_LISTA


def _field(tipo: str, **kw) -> Field:
    return Field("c", parse_type(tipo), tipo=tipo, **kw)


def _ids(case) -> str:
    return (
        f"{case[0]}-{case[1].get('formato') or case[1].get('separador_decimal') or ''}"
    )


@pytest.mark.parametrize(
    "tipo,kw,entrada,esperado", CASES, ids=[_ids(c) for c in CASES]
)
def test_parsers_duckdb_e_polars(tipo, kw, entrada, esperado) -> None:
    f = _field(tipo, **kw)
    conn = duckdb.connect()
    conn.execute("create table t(i integer, v varchar)")
    conn.executemany("insert into t values (?, ?)", list(enumerate(entrada)))
    expr = lake_tipos.sql_parse(f, lake_tipos.sql_clean(f, "v"))
    if tipo == "timestamp_utc":  # the Python driver would need pytz for TIMESTAMPTZ
        expr = f"epoch_us({expr})"
    got_sql = [
        r[0] for r in conn.execute(f"select {expr} from t order by i").fetchall()
    ]
    frame = pl.DataFrame({"v": entrada}).select(
        lake_tipos.polars_parse(f, lake_tipos.polars_clean(f, pl.col("v"))).alias("p")
    )
    got_pl = frame["p"].to_list()
    want = esperado
    if tipo == "timestamp_utc":
        got_pl = frame["p"].dt.epoch("us").to_list()
        want = [int(v.replace(tzinfo=dt.UTC).timestamp() * 1_000_000) for v in esperado]
        want = [round(v) for v in want]
    assert got_sql == want
    assert got_pl == want


def test_timestamp_naive_recusa_fuso() -> None:
    f = _field("timestamp", formato="iso")
    out = pl.DataFrame({"v": ["2024-12-31 10:00:00-03:00"]}).select(
        lake_tipos.polars_parse(f, lake_tipos.polars_clean(f, pl.col("v")))
    )
    assert out.item() is None


# --- casamento de colunas ------------------------------------------------------------


def test_casamento_sem_diferenciar_caixa_acento_pontuacao() -> None:
    c = DataContract.from_toml(TOML)
    m = lake_tipos.match_columns(c, ["dt_comptc", "VL", "QTD", "SITUACAO", "municipio"])
    assert [s for s, _ in m.pairs] == [
        "dt_comptc",
        "VL",
        "QTD",
        "SITUACAO",
        "municipio",
    ]
    assert m.missing == [] and m.extras == []


def test_casamento_extra_e_ausente() -> None:
    c = DataContract.from_toml(TOML)
    with pytest.raises(lake_tipos.TiposError, match="Outra Coisa"):
        lake_tipos.match_columns(c, ["DT_COMPTC", "Outra Coisa"])
    manter = DataContract.from_toml(
        TOML.replace(
            "contract_version = 2",
            'contract_version = 2\ncolunas_extras = "manter_normalizada"',
        )
    )
    m = lake_tipos.match_columns(manter, ["DT_COMPTC", "Outra Coisa", "Valor"])
    assert m.extras == [("Outra Coisa", "outra_coisa")]
    assert "quantidade" in m.missing
    with pytest.raises(lake_tipos.TiposError, match="mesma coluna"):
        lake_tipos.match_columns(c, ["DT_COMPTC", "dt_comptc"])


def test_casamento_coluna_obrigatoria() -> None:
    c = DataContract.from_toml(
        TOML.replace('nome = "quantidade"', 'nome = "quantidade"\nobrigatoria = true')
    )
    with pytest.raises(lake_tipos.TiposError, match="quantidade"):
        lake_tipos.match_columns(c, ["DT_COMPTC"])


# --- motor DuckDB --------------------------------------------------------------------


def _types(path: Path) -> dict[str, pa.DataType]:
    schema = pq.read_schema(path)
    return {f.name: f.type for f in schema}


def test_write_duckdb_tipado(tmp_path: Path) -> None:
    raw = _csv(tmp_path, "a.csv", GOOD)
    res = _writer(tmp_path / "lake").write_duckdb(
        raw, partitions=PARTS, contract=_contract()
    )
    out = res.outputs[0]
    types = _types(out)
    assert types == {
        "data_competencia": pa.date32(),
        "valor": pa.decimal128(18, 2),
        "quantidade": pa.int32(),
        "ativo": pa.bool_(),
        "codigo_municipio_ibge": pa.string(),
    }
    table = pq.read_table(out)
    assert table["data_competencia"].to_pylist() == [
        D(2024, 12, 31),
        D(2025, 1, 1),
        None,
    ]
    assert table["valor"].to_pylist() == [Decimal("1234.56"), Decimal("0.50"), None]
    assert table["ativo"].to_pylist() == [True, False, None]
    assert table["codigo_municipio_ibge"].to_pylist() == ["0001234", "3550308", None]
    footer = _footer(out)
    assert footer[META_SCHEMA_VERSION] == str(SCHEMA_VERSION) == "2"
    assert footer[META_CONTRACT_VERSION] == "2"
    assert all(k in footer for k in REQUIRED_METADATA)
    assert META_CAST_NULLS not in footer and META_MISSING_COLUMNS not in footer
    assert res.cast_nulls == {}


def test_write_duckdb_sinonimos_por_era_coluna_ausente_e_extra(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    contract = _contract()
    writer = _writer(lake)
    era1 = _csv(tmp_path, "e1.csv", GOOD)
    era2 = _csv(
        tmp_path,
        "e2.csv",
        "dt_comptc;VL;SITUACAO\n05/06/2023;10,5;sim\n",
    )
    writer.write_duckdb(era1, partitions={"ano": "2024"}, contract=contract)
    res = writer.write_duckdb(era2, partitions={"ano": "2023"}, contract=contract)
    out = res.outputs[0]
    # Colunas ausentes na era não são gravadas como colunas de nulos: ficam só em
    # quantilica.missing_columns e aparecem na união por nome dos leitores.
    assert "quantidade" not in _types(out)
    assert "codigo_municipio_ibge" not in _types(out)
    assert json.loads(_footer(out)[META_MISSING_COLUMNS]) == [
        "quantidade",
        "codigo_municipio_ibge",
    ]
    assert check_dataset(lake / "src/ds") == []
    import duckdb

    conn = duckdb.connect()
    conn.execute(duckdb_view_sql(lake / "src/ds", "v"))
    rows = conn.execute(
        "SELECT ano, quantidade, codigo_municipio_ibge FROM v ORDER BY ano"
    ).fetchall()
    assert rows[0] == ("2023", None, None)
    assert rows[1][0] == "2024" and rows[1][1] is not None
    scanned = scan_dataset(lake / "src/ds").sort("ano").collect()
    assert scanned.schema["quantidade"] == pl.Int32
    assert scanned.schema["codigo_municipio_ibge"] == pl.String
    assert scanned["quantidade"][0] is None
    # coluna extra: erro por padrão, texto normalizado quando pedido
    extra = _csv(tmp_path, "x.csv", "DT_COMPTC;Novidade Estranha\n01/01/2024;abc\n")
    with pytest.raises(LakeError, match="Novidade Estranha"):
        writer.write_duckdb(extra, partitions={"ano": "2022"}, contract=contract)
    manter = _contract(colunas_extras="manter_normalizada")
    res = writer.write_duckdb(extra, partitions={"ano": "2022"}, contract=manter)
    table = pq.read_table(res.outputs[0])
    assert table["novidade_estranha"].to_pylist() == ["abc"]
    assert table.schema.field("novidade_estranha").type == pa.string()


def test_write_duckdb_limite_de_falha(tmp_path: Path) -> None:
    writer = _writer(tmp_path / "lake")
    linhas = "".join(f"01/01/2024;1;{i};S;1\n" for i in range(2000))
    cab = "DT_COMPTC;Valor (R$);Qtd;Situação;Município\n"
    # 1 falha em 2000 (0,05%): abaixo de 0,1% -> nulo e contado
    ok = _csv(tmp_path, "ok.csv", cab + linhas + "01/01/2024;1;abc;S;1\n")
    res = writer.write_duckdb(ok, partitions=PARTS, contract=_contract())
    assert res.cast_nulls == {"quantidade": 1}
    assert json.loads(_footer(res.outputs[0])[META_CAST_NULLS]) == {"quantidade": 1}
    assert pq.read_table(res.outputs[0])["quantidade"].null_count == 1
    # 10 falhas: acima do limite -> derruba, lista coluna, contagem e <= 5 exemplos
    ruim = _csv(
        tmp_path,
        "ruim.csv",
        cab + linhas + "".join(f"01/01/2024;1;x{i};S;1\n" for i in range(10)),
    )
    with pytest.raises(LakeError) as err:
        writer.write_duckdb(ruim, partitions={"ano": "2023"}, contract=_contract())
    msg = str(err.value)
    assert "quantidade" in msg and "10 de 2010" in msg
    assert msg.count("'x") == 5
    assert not list((tmp_path / "lake/src/ds/ano=2023").glob("*.parquet"))
    # limite por coluna
    frouxo = DataContract.from_toml(
        TOML.replace(
            'nome = "quantidade"', 'nome = "quantidade"\nmax_invalid_frac = 0.5'
        )
    )
    res = writer.write_duckdb(ruim, partitions={"ano": "2023"}, contract=frouxo)
    assert res.cast_nulls == {"quantidade": 10}


def test_versao_do_contrato_reconverte(tmp_path: Path) -> None:
    writer = _writer(tmp_path / "lake")
    raw = _csv(tmp_path, "a.csv", GOOD)
    assert (
        writer.write_duckdb(raw, partitions=PARTS, contract=_contract()).status
        == "converted"
    )
    assert (
        writer.write_duckdb(raw, partitions=PARTS, contract=_contract()).status
        == "skipped"
    )
    novo = writer.write_duckdb(raw, partitions=PARTS, contract=_contract(version=3))
    assert novo.status == "converted"
    assert _footer(novo.outputs[0])[META_CONTRACT_VERSION] == "3"


def test_decimal_serial_excel_e_timestamp_de_ponta_a_ponta(tmp_path: Path) -> None:
    contract = DataContract.from_toml(
        """
[dataset]
id = "t"
[[coluna]]
nome = "competencia"
tipo = "date"
formato = "serial_excel"
[[coluna]]
nome = "data_hora_evento"
tipo = "timestamp_utc"
formato = "iso"
[[coluna]]
nome = "preco"
tipo = "decimal(10,3)"
[[coluna]]
nome = "latitude"
tipo = "float64"
separador_decimal = ","
"""
    )
    raw = _csv(
        tmp_path,
        "a.csv",
        "competencia,data_hora_evento,preco,latitude\n"
        '45000,2024-01-01T10:00:00-03:00,"1.234,567","-23,55"\n',
    )
    res = _writer(tmp_path / "lake").write_duckdb(
        raw, partitions=PARTS, contract=contract, separator=","
    )
    schema = pq.read_schema(res.outputs[0])
    assert schema.field("data_hora_evento").type == pa.timestamp("us", tz="UTC")
    assert schema.field("preco").type == pa.decimal128(10, 3)
    row = pq.read_table(res.outputs[0]).to_pylist()[0]
    assert row["competencia"] == D(2023, 3, 15)
    assert row["data_hora_evento"] == T(2024, 1, 1, 13, tzinfo=dt.UTC)
    assert row["preco"] == Decimal("1234.567") and row["latitude"] == -23.55


# --- motor Polars e paridade ---------------------------------------------------------


def _read_text(path: Path) -> pl.DataFrame:
    return pl.read_csv(path, separator=";", infer_schema=False)


@pytest.mark.parametrize("lazy", [False, True])
def test_write_polars_tipado_igual_ao_duckdb(tmp_path: Path, lazy: bool) -> None:
    raw = _csv(tmp_path, "a.csv", GOOD)
    contract = _contract()
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    frame = _read_text(raw)
    p = _writer(tmp_path / "l2").write_polars(
        frame.lazy() if lazy else frame, raw, partitions=PARTS, contract=contract
    )
    td, tp = pq.read_table(d.outputs[0]), pq.read_table(p.outputs[0])
    assert td.schema.equals(tp.schema, check_metadata=False)
    assert td.to_pylist() == tp.to_pylist()
    for out in (d.outputs[0], p.outputs[0]):
        assert not any(
            pa.types.is_large_string(f.type) or pa.types.is_null(f.type)
            for f in pq.read_schema(out)
        )
    fp = _footer(p.outputs[0])
    assert fp[META_SCHEMA_VERSION] == "2" and fp[META_CONTRACT_VERSION] == "2"


def test_write_polars_limite_e_ausentes(tmp_path: Path) -> None:
    contract = _contract()
    writer = _writer(tmp_path / "lake")
    n = 2000
    frame = pl.DataFrame(
        {
            "DT_COMPTC": ["01/01/2024"] * n + ["99/99/9999"],
            "Qtd": [str(i) for i in range(n)] + ["1"],
        }
    )
    res = writer.write_polars(
        frame, None, file_key_name="k1", partitions=PARTS, contract=contract
    )
    assert res.cast_nulls == {"data_competencia": 1}
    footer = _footer(res.outputs[0])
    assert json.loads(footer[META_CAST_NULLS]) == {"data_competencia": 1}
    assert json.loads(footer[META_MISSING_COLUMNS]) == [
        "valor",
        "ativo",
        "codigo_municipio_ibge",
    ]
    bad = pl.DataFrame({"DT_COMPTC": ["01/01/2024"] * 5 + [f"q{i}" for i in range(8)]})
    with pytest.raises(LakeError) as err:
        writer.write_polars(
            bad.lazy(), None, file_key_name="k2", partitions=PARTS, contract=contract
        )
    assert "data_competencia" in str(err.value) and "8 de 13" in str(err.value)
    assert str(err.value).count("'q") == 5


def test_write_polars_colunas_ja_tipadas(tmp_path: Path) -> None:
    contract = _contract()
    frame = pl.DataFrame(
        {
            "DT_COMPTC": [dt.date(2024, 1, 1), None],
            "Valor (R$)": [1.5, 2.25],
            "Qtd": [1.0, 2.0],
            "Situação": [True, False],
            "Município": [1234, 3550308],
        }
    )
    res = _writer(tmp_path / "lake").write_polars(
        frame, None, file_key_name="k", partitions=PARTS, contract=contract
    )
    table = pq.read_table(res.outputs[0])
    assert table["valor"].to_pylist() == [Decimal("1.50"), Decimal("2.25")]
    assert table["quantidade"].to_pylist() == [1, 2]
    assert table["codigo_municipio_ibge"].to_pylist() == ["1234", "3550308"]
    fractional = frame.with_columns(pl.Series("Qtd", [1.5, 2.0]))
    with pytest.raises(lake_tipos.TiposError, match="quantidade.*1.5"):
        lake_tipos.conform_polars(fractional, contract)


def test_write_polars_sem_contrato_sai_string_e_nao_large_string(
    tmp_path: Path,
) -> None:
    frame = pl.DataFrame(
        {"a": ["x", "y"], "c": pl.Series(["u", "v"], dtype=pl.Categorical), "n": [1, 2]}
    )
    writer = _writer(tmp_path / "lake")
    res = writer.write_polars(frame, None, file_key_name="e", partitions=PARTS)
    assert _types(res.outputs[0]) == {
        "a": pa.string(),
        "c": pa.string(),
        "n": pa.int64(),
    }
    lazy = writer.write_polars(frame.lazy(), None, file_key_name="l", partitions=PARTS)
    assert _types(lazy.outputs[0]) == {
        "a": pa.string(),
        "c": pa.string(),
        "n": pa.int64(),
    }
    assert (
        pq.ParquetFile(lazy.outputs[0]).metadata.metadata[b"quantilica.file_key"]
        == b"l"
    )
    # partes de max_part_bytes também
    parts = _writer(tmp_path / "lake2", max_part_bytes=1).write_polars(
        frame, None, file_key_name="p", partitions=PARTS
    )
    assert len(parts.outputs) > 1
    assert all(_types(o)["a"] == pa.string() for o in parts.outputs)


# --- opções do Parquet ---------------------------------------------------------------


def test_opcoes_unicas_do_parquet(tmp_path: Path) -> None:
    opts = parquet_options()
    assert opts is parquet_options()
    assert (opts.compression, opts.compression_level, opts.row_group_size) == (
        "zstd",
        3,
        122_880,
    )
    assert (
        "COMPRESSION_LEVEL 3" in opts.duckdb()
        and "ROW_GROUP_SIZE 122880" in opts.duckdb()
    )
    n = 300_000
    raw = _csv(
        tmp_path, "g.csv", "a;b\n" + "".join(f"{i};x{i % 7}\n" for i in range(n))
    )
    contract = DataContract.from_toml(
        '[dataset]\nid="g"\n[[coluna]]\nnome="a"\ntipo="int64"\n'
        '[[coluna]]\nnome="b"\ntipo="string"\n'
    )
    duck = _writer(tmp_path / "l1").write_duckdb(
        raw, partitions=PARTS, contract=contract
    )
    pol = _writer(tmp_path / "l2").write_polars(
        _read_text(raw), raw, partitions=PARTS, contract=contract
    )
    for out in (duck.outputs[0], pol.outputs[0]):
        meta = pq.ParquetFile(out).metadata
        assert meta.num_rows == n
        assert (
            max(meta.row_group(i).num_rows for i in range(meta.num_row_groups))
            <= 122_880
        )
        col = meta.row_group(0).column(0)
        assert col.compression == "ZSTD" and col.statistics is not None


def test_plain_schema() -> None:
    schema = pa.schema(
        [
            pa.field("a", pa.large_string()),
            pa.field("b", pa.dictionary(pa.uint32(), pa.large_string())),
            pa.field("c", pa.large_binary()),
            pa.field("d", pa.int32()),
        ]
    )
    plain = plain_schema(schema)
    assert plain.types == [pa.string(), pa.string(), pa.binary(), pa.int32()]


# --- membro de arquivo agrupado ------------------------------------------------------


def test_write_member_com_contrato(tmp_path: Path) -> None:
    raw = _csv(tmp_path, "m.csv", GOOD)
    writer = _writer(tmp_path / "lake")
    res = writer.write_member(
        _read_text(raw), raw, group_key="g", partitions=PARTS, contract=_contract()
    )
    out = res.outputs[0]
    schema = pq.read_schema(out)
    assert schema.field("valor").type == pa.decimal128(18, 2)
    assert schema.field("data_competencia").type == pa.date32()
    footer = _footer(out)
    assert footer[META_SCHEMA_VERSION] == "2"
    members = json.loads(footer["quantilica.members"])
    assert members["m"]["contract_version"] == 2
    again = writer.write_member(
        _read_text(raw), raw, group_key="g", partitions=PARTS, contract=_contract()
    )
    assert again.status == "skipped"
    with pytest.raises(ValueError, match="typed contract"):
        writer.write_member(
            _read_text(raw), raw, group_key="g2", partitions=PARTS,
            contract=DataContract("x", [Field("a", pl.String)]),
        )  # fmt: skip


def test_chave_de_particao_no_arquivo_e_check_dataset(tmp_path: Path) -> None:
    contract = DataContract.from_toml(
        """
[dataset]
id = "p"
[[coluna]]
nome = "ano"
nome_na_fonte = ["ANO"]
tipo = "int32"
[[coluna]]
nome = "quantidade"
tipo = "int64"
"""
    )
    raw = _csv(tmp_path, "p.csv", "ANO,Quantidade\n2024,5\n2024,6\n")
    writer = _writer(tmp_path / "lake")
    res = writer.write_duckdb(raw, partitions=PARTS, contract=contract, separator=",")
    assert pq.read_schema(res.outputs[0]).names == ["quantidade"]
    from quantilica.analytics.lake import check_dataset

    assert check_dataset(tmp_path / "lake" / "src" / "ds") == []
    # o mesmo contrato no Polars
    frame = pl.read_csv(raw, infer_schema=False)
    other = _writer(tmp_path / "lake2").write_polars(
        frame, raw, partitions=PARTS, contract=contract
    )
    assert pq.read_schema(other.outputs[0]).names == ["quantidade"]


def test_formato_mmaaaa_no_contrato_e_na_mensagem() -> None:
    ok = (
        '[dataset]\nid = "t"\n[[coluna]]\nnome = "competencia"\n'
        'tipo = "date"\nformato = "mmaaaa"\n'
    )
    assert DataContract.from_toml(ok).fields[0].formato == "mmaaaa"
    with pytest.raises(ContratoInvalido, match="mmaaaa"):
        DataContract.from_toml(ok.replace("mmaaaa", "mmaa"))


def test_api_publica_do_modulo_de_tipos() -> None:
    publico = {
        "Conformed", "Match", "TiposError", "cast_report", "check_failures",
        "conform_polars", "match_columns", "polars_clean", "polars_parse",
        "sql_clean", "sql_parse", "sql_type", "check_reserved_dtype",
        "reserved_field", "reserved_key",
    }  # fmt: skip
    assert set(lake_tipos.__all__) == publico
    assert all(callable(getattr(lake_tipos, n)) for n in publico)
    f = _field("date", formato="mmaaaa")
    assert lake_tipos.sql_type(f) == "DATE"
    assert "regexp_matches" in lake_tipos.sql_parse(f, lake_tipos.sql_clean(f, "v"))


def test_formatos_zero_no_contrato() -> None:
    for fmt in ("ymd_zero", "dmy_zero", "sas_zero"):
        ok = (
            '[dataset]\nid = "t"\n[[coluna]]\nnome = "data_x"\n'
            f'tipo = "date"\nformato = "{fmt}"\n'
        )
        assert DataContract.from_toml(ok).fields[0].formato == fmt


def test_formato_sas_de_instante_no_contrato() -> None:
    ok = (
        '[dataset]\nid = "t"\n[[coluna]]\nnome = "data_hora_x"\n'
        'tipo = "timestamp"\nformato = "sas"\n'
    )
    assert DataContract.from_toml(ok).fields[0].formato == "sas"
    with pytest.raises(ContratoInvalido, match="sas"):
        DataContract.from_toml(ok.replace('"sas"', '"sas9"'))


# --- lista de formatos por coluna ------------------------------------------------------


def _toml_col(tipo: str, formato: str) -> str:
    return (
        '[dataset]\nid = "t"\ncontract_version = 1\n[[coluna]]\n'
        f'nome = "data_x"\ntipo = "{tipo}"\nformato = {formato}\n'
    )


def test_formato_lista_valida_e_canonica() -> None:
    um = DataContract.from_toml(_toml_col("date", '"dmy"'))
    lista1 = DataContract.from_toml(_toml_col("date", '["dmy"]'))
    varios = DataContract.from_toml(_toml_col("date", '["dmy_zero", "sas_zero"]'))
    assert lista1.fields[0].formato == "dmy" == um.fields[0].formato
    assert varios.fields[0].formato == ("dmy_zero", "sas_zero")
    assert um.sha256() == lista1.sha256() != varios.sha256()
    outra_ordem = DataContract.from_toml(_toml_col("date", '["sas_zero", "dmy_zero"]'))
    assert outra_ordem.sha256() != varios.sha256()  # a ordem pode mudar o resultado


def test_formato_lista_sha_nao_muda_para_formato_simples() -> None:
    # o sha de um contrato com formato simples não pode mudar com a chegada das listas
    um = DataContract.from_toml(_toml_col("date", '"dmy"'))
    assert um.sha256() == "h1:" + (
        __import__("hashlib")
        .sha256(
            json.dumps(
                {
                    "id": "t",
                    "colunas_extras": "erro",
                    "max_invalid_frac": 0.001,
                    "colunas": [
                        {
                            "nome": "data_x", "nome_na_fonte": [], "tipo": "date",
                            "formato": "dmy", "sentinelas": [], "verdadeiro": [],
                            "falso": [], "separador_decimal": None,
                            "max_invalid_frac": None, "obrigatoria": False,
                        }
                    ],
                },
                sort_keys=True, separators=(",", ":"), ensure_ascii=False,
            ).encode()
        )
        .hexdigest()
    )  # fmt: skip


def test_formato_lista_toml_ida_e_volta() -> None:
    for tipo, fmt in (
        ("date", '["dmy_zero", "sas_zero", "dmy_mmm2"]'),
        ("date", '"ymd"'),
        ("timestamp", '["dmy_opt_hms", "sas_opt"]'),
    ):
        c = DataContract.from_toml(_toml_col(tipo, fmt))
        texto = c.to_toml()
        c2 = DataContract.from_toml(texto)
        assert c2.fields[0].formato == c.fields[0].formato
        assert c2.sha256() == c.sha256() and c2.to_toml() == texto
    assert (
        'formato = ["dmy_zero", "sas_zero", "dmy_mmm2"]'
        in DataContract.from_toml(
            _toml_col("date", '["dmy_zero", "sas_zero", "dmy_mmm2"]')
        ).to_toml()
    )


@pytest.mark.parametrize(
    "tipo,fmt,mensagem",
    [
        ("date", "[]", "exige formato"),
        ("date", '["dmy", "dmy"]', "repetido"),
        ("date", '["dmy", "xyz"]', "xyz"),
        ("date", '["dmy", "iso"]', "iso"),  # iso é de instante
        ("timestamp", '["iso", "dmy"]', "dmy"),  # dmy é de data
        ("timestamp", '["iso", "iso"]', "repetido"),
        ("date", '["dmy", 3]', "texto"),
        ("date", "3", "texto"),
    ],
)
def test_formato_lista_invalida(tipo: str, fmt: str, mensagem: str) -> None:
    with pytest.raises(ContratoInvalido, match=mensagem):
        DataContract.from_toml(_toml_col(tipo, fmt))


def test_formato_lista_em_coluna_que_nao_e_data() -> None:
    with pytest.raises(ContratoInvalido, match="formato só vale"):
        DataContract.from_toml(_toml_col("int32", '["dmy"]'))


def test_formato_lista_python_field_equivale_ao_toml() -> None:
    f = Field("d", pl.Date, tipo="date", formato=["dmy", "ymd"])
    assert f.formato == ("dmy", "ymd")
    assert hash(f) == hash(Field("d", pl.Date, tipo="date", formato=("dmy", "ymd")))
    assert Field("d", pl.Date, tipo="date", formato=["dmy"]).formato == "dmy"


def test_formato_lista_falha_com_contagem_e_exemplos() -> None:
    toml = (
        '[dataset]\nid = "t"\n[[coluna]]\nnome = "data_defesa"\ntipo = "date"\n'
        'formato = ["dmy_zero", "sas_zero"]\nmax_invalid_frac = 0.01\n'
    )
    c = DataContract.from_toml(toml)
    ok = ["15/01/2020", "27MAR2024:00:00:00"] * 20
    ruim = pl.DataFrame(
        {"data_defesa": [*ok, "15/01/2020 10:00:00", "xx", "01/mar/12"]}
    )
    with pytest.raises(lake_tipos.TiposError) as err:
        lake_tipos.conform_polars(ruim, c)
    msg = str(err.value)
    assert "data_defesa" in msg and "3 de 43" in msg and "01/mar/12" in msg
    assert "dmy_zero, sas_zero" in msg
    # abaixo do limite: vira nulo e é contado
    tolerante = DataContract.from_toml(toml.replace("0.01", "0.5"))
    out = lake_tipos.conform_polars(ruim, tolerante)
    assert out.cast_nulls == {"data_defesa": 3}
    assert out.data["data_defesa"].null_count() == 3


def test_formato_lista_nos_dois_motores_no_parquet(tmp_path: Path) -> None:
    toml = (
        '[dataset]\nid = "capes"\ncontract_version = 1\n[[coluna]]\n'
        'nome = "data_defesa"\ntipo = "date"\n'
        'formato = ["dmy_zero", "sas_zero", "dmy_mmm2"]\n'
        '[[coluna]]\nnome = "data_hora_situacao"\ntipo = "timestamp"\n'
        'formato = ["dmy_opt_hms", "sas_opt"]\n'
    )
    contract = DataContract.from_toml(toml)
    csv = tmp_path / "x.csv"
    csv.write_text(
        "data_defesa;data_hora_situacao\n"
        "15/01/2020;15/01/2020\n"
        "01FEB2012;27MAR2024:10:11:12\n"
        "01/mar/12;01/02/2013 00:00:00\n"
        "27MAR2024:00:00:00;\n",
        encoding="utf-8",
    )
    esperado_d = [D(2020, 1, 15), D(2012, 2, 1), D(2012, 3, 1), D(2024, 3, 27)]
    esperado_t = [T(2020, 1, 15), T(2024, 3, 27, 10, 11, 12), T(2013, 2, 1), None]
    for motor in ("duckdb", "polars"):
        w = LakeWriter(
            tmp_path / motor,
            DatasetDescriptor("s", "capes", "capes", ["ano"], {"ano": "int"}),
        )
        if motor == "duckdb":
            w.write_duckdb(csv, partitions=PARTS, contract=contract)
        else:
            frame = pl.read_csv(csv, separator=";", infer_schema=False)
            w.write_polars(frame, csv, partitions=PARTS, contract=contract)
        got = pq.read_table(next((tmp_path / motor).rglob("*.parquet")))
        assert got["data_defesa"].to_pylist() == esperado_d
        assert got["data_hora_situacao"].to_pylist() == esperado_t


def test_formato_dmy_mmm2_opt_no_contrato() -> None:
    for tipo in ("timestamp", "timestamp_utc"):
        c = DataContract.from_toml(_toml_col(tipo, '"dmy_mmm2_opt"'))
        assert c.fields[0].formato == "dmy_mmm2_opt"
    with pytest.raises(ContratoInvalido, match="dmy_mmm2_opt"):
        DataContract.from_toml(_toml_col("date", '"dmy_mmm2_opt"'))
    with pytest.raises(ContratoInvalido, match="dmy_mmm2"):
        DataContract.from_toml(_toml_col("timestamp", '"dmy_mmm2"'))


def test_separador_ambos_so_para_float_e_decimal() -> None:
    def toml(tipo: str) -> str:
        return (
            '[dataset]\nid = "t"\n[[coluna]]\nnome = "x"\n'
            f'tipo = "{tipo}"\nseparador_decimal = "ambos"\n'
        )

    for tipo in ("float64", "decimal(18,2)"):
        c = DataContract.from_toml(toml(tipo))
        assert c.fields[0].separador_decimal == "ambos"
        c2 = DataContract.from_toml(c.to_toml())
        assert c2.sha256() == c.sha256() and c2.fields[0].separador_decimal == "ambos"
    for tipo in ("int32", "int64"):
        with pytest.raises(ContratoInvalido, match="ambos"):
            DataContract.from_toml(toml(tipo))
    with pytest.raises(ContratoInvalido, match="separador_decimal"):
        DataContract.from_toml(toml("float64").replace("ambos", "tudo"))
    ponto = DataContract.from_toml(toml("float64").replace("ambos", "."))
    assert ponto.sha256() != DataContract.from_toml(toml("float64")).sha256()
