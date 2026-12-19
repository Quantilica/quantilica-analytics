# ruff: noqa: E501
"""Formatos de data, instante, hora e coordenada do contrato tipado, nos dois motores.

Cada formato tem: tabela de casos com paridade DuckDB x Polars, validação da
definição do contrato, ida e volta do TOML (`sha256` só muda onde o campo é
declarado) e, de ponta a ponta, o valor que não converte contando em
``cast_nulls`` e derrubando a conversão acima de ``max_invalid_frac``.
"""

from __future__ import annotations

import datetime as dt
import json
import random
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import LakeError, LakeWriter
from quantilica.analytics.schema import (
    ContratoInvalido,
    DataContract,
    Field,
    parse_type,
)

PARTS = {"ano": "2024"}


def _field(tipo: str, **kw: Any) -> Field:
    return Field("c", parse_type(tipo), tipo=tipo, **kw)


def _por_motor(f: Field, entrada: list[str]) -> tuple[list[Any], list[Any]]:
    """O valor que cada motor lê (``sql_parse``/``polars_parse``), na ordem da entrada."""
    conn = duckdb.connect()
    conn.execute("create table t(i integer, v varchar)")
    conn.executemany("insert into t values (?, ?)", list(enumerate(entrada)))
    expr = lake_tipos.sql_parse(f, lake_tipos.sql_clean(f, "v"))
    utc = f.tipo == "timestamp_utc"  # sem o pytz: lê o instante em UTC sem fuso
    if utc:
        expr = f"timezone('UTC', {expr})"
    sql = [r[0] for r in conn.execute(f"select {expr} from t order by i").fetchall()]
    if utc:
        sql = [v.replace(tzinfo=dt.UTC) if v else None for v in sql]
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


def _confere(f: Field, pares: list[tuple[str, Any]]) -> None:
    sql, pol = _por_motor(f, [p[0] for p in pares])
    esperado = [p[1] for p in pares]
    assert sql == esperado, "DuckDB"
    assert pol == esperado, "Polars"


def _id(c: Any) -> str:
    return json.dumps(c[0], default=list, sort_keys=True)


# --- ponta a ponta: falha de cast ---------------------------------------------------------


def _writer(lake: Path) -> LakeWriter:
    return LakeWriter(
        lake / "src" / "ds",
        DatasetDescriptor(
            source_id="src",
            dataset_id="ds",
            alias="ds",
            partition_keys=["ano"],
            partition_types={"ano": "varchar"},
        ),
    )


def _toml(tipo: str, extra: str = "") -> str:
    return (
        '[dataset]\nid = "t"\ncontract_version = 1\n[[coluna]]\n'
        f'nome = "valor"\nnome_na_fonte = ["Valor"]\ntipo = "{tipo}"\n{extra}\n'
    )


def _csv(tmp_path: Path, bons: str, ruins: str, n_bons: int, n_ruins: int) -> Path:
    path = tmp_path / "raw" / "a.csv"
    path.parent.mkdir(parents=True, exist_ok=True)

    def cel(v: str) -> str:  # CSV de verdade: aspas dentro do valor dobram
        return '"' + v.replace('"', '""') + '"' if '"' in v else v

    path.write_text(
        "Valor\n" + (cel(bons) + "\n") * n_bons + (cel(ruins) + "\n") * n_ruins,
        encoding="utf-8",
    )
    return path


def _falha_de_cast(
    tmp_path: Path,
    tipo: str,
    extra: str,
    bom: str,
    ruim: str,
    valor_bom: Any,
    quote: str | None = None,
) -> None:
    """1 ruim em 2001 conta em ``cast_nulls``; 10 derrubam; os motores concordam."""
    contract = DataContract.from_toml(_toml(tipo, extra))
    raw = _csv(tmp_path, bom, ruim, 2000, 1)
    d = _writer(tmp_path / "l1").write_duckdb(
        raw, partitions=PARTS, contract=contract, quote=quote
    )
    assert d.cast_nulls == {"valor": 1}
    tabela = pq.read_table(d.outputs[0])
    assert tabela["valor"].null_count == 1
    assert tabela["valor"][0].as_py() == valor_bom
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    for i, dado in enumerate((frame, frame.lazy())):
        p = _writer(tmp_path / f"l2{i}").write_polars(
            dado, raw, partitions=PARTS, contract=contract
        )
        assert p.cast_nulls == {"valor": 1}
        assert pq.read_table(p.outputs[0]).to_pylist() == tabela.to_pylist()
    assert lake_tipos.conform_polars(frame, contract).cast_nulls == {"valor": 1}
    # acima do limite: derruba nos dois motores, com o valor original no exemplo
    muitas = _csv(tmp_path / "m", bom, ruim, 2000, 10)
    with pytest.raises(LakeError) as err:
        _writer(tmp_path / "l3").write_duckdb(
            muitas, partitions=PARTS, contract=contract, quote=quote
        )
    assert "10 de 2010" in str(err.value) and ruim in str(err.value)
    quadro = pl.read_csv(muitas, separator=";", infer_schema=False)
    with pytest.raises(LakeError, match="10 de 2010"):
        _writer(tmp_path / "l4").write_polars(
            quadro.lazy(), muitas, partitions=PARTS, contract=contract
        )
    with pytest.raises(lake_tipos.TiposError, match="valor"):
        lake_tipos.conform_polars(quadro, contract)


def _invalido(toml: str, msg: str) -> None:
    with pytest.raises(ContratoInvalido, match=msg):
        DataContract.from_toml(toml)


# --- 1) ddmmaaaa e dmmaaaa ---------------------------------------------------------------

D = dt.date

CASOS_DDMMAAAA = [
    (
        {"tipo": "date", "formato": "ddmmaaaa"},
        [
            ("31122021", D(2021, 12, 31)),
            ("01012000", D(2000, 1, 1)),
            ("29022020", D(2020, 2, 29)),  # bissexto
            ("  05062019  ", D(2019, 6, 5)),  # aparado como todo tipo não texto
            ("29022021", None),  # 2021 não é bissexto
            ("31042021", None),  # abril tem 30 dias
            ("32012021", None),
            ("00012021", None),
            ("01132021", None),  # mês 13
            ("01002021", None),  # mês 00
            ("1122021", None),  # sete dígitos: o zero perdido não é reparado
            ("311220211", None),  # nove dígitos
            ("31/12/2021", None),
            ("3112202a", None),
            ("20211231", None),  # aaaammdd não é ddmmaaaa (mês 21)
            ("", None),
            ("-", None),
        ],
    ),
    (
        {"tipo": "date", "formato": "dmmaaaa"},
        [
            ("1122021", D(2021, 12, 1)),
            ("9012000", D(2000, 1, 9)),
            ("0122021", None),  # dia 0
            ("31122021", None),  # oito dígitos é do ddmmaaaa
            ("112202", None),
            ("1132021", None),
            ("3112202", None),  # ddmmaaaa cortado: não é 03/11/2202
            ("1011999", D(1999, 1, 1)),
            ("1011900", D(1900, 1, 1)),
            ("1011800", None),  # ano fora de 19xx e 20xx
            ("1012100", None),
        ],
    ),
    (
        {"tipo": "date", "formato": ["ddmmaaaa", "dmmaaaa"]},
        [
            ("31122021", D(2021, 12, 31)),
            ("1122021", D(2021, 12, 1)),
            ("01122021", D(2021, 12, 1)),
            ("29022021", None),
            ("122021", None),
            ("3112202", None),  # ddmmaaaa cortado, nem o outro formato o lê
        ],
    ),
]


@pytest.mark.parametrize(
    "kw,pares", CASOS_DDMMAAAA, ids=[_id(c) for c in CASOS_DDMMAAAA]
)
def test_ddmmaaaa_duckdb_e_polars(kw: dict[str, Any], pares: list) -> None:
    _confere(_field(**kw), pares)


def test_ddmmaaaa_e_dmmaaaa_so_valem_para_date() -> None:
    for tipo in ("timestamp", "timestamp_utc"):
        _invalido(_toml(tipo, 'formato = "ddmmaaaa"'), "ddmmaaaa")
    _invalido(_toml("time", 'formato = "dmmaaaa"'), "dmmaaaa")
    c = DataContract.from_toml(_toml("date", 'formato = ["ddmmaaaa", "dmmaaaa"]'))
    assert c.fields[0].formato == ("ddmmaaaa", "dmmaaaa")
    assert DataContract.from_toml(c.to_toml()).sha256() == c.sha256()
    outro = DataContract.from_toml(_toml("date", 'formato = "ddmmaaaa"'))
    assert outro.sha256() != c.sha256()


def test_ddmmaaaa_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "date",
        'formato = "ddmmaaaa"',
        "31122021",
        "31022021",
        D(2021, 12, 31),
    )


# --- 2) dmy2 e pivo_ano ---------------------------------------------------------------------

CASOS_DMY2 = [
    (
        {"tipo": "date", "formato": "dmy2", "pivo_ano": 50},
        [
            ("31/12/21", D(2021, 12, 31)),
            ("31-12-21", D(2021, 12, 31)),
            ("31.12.21", D(2021, 12, 31)),
            ("1/2/03", D(2003, 2, 1)),
            ("01/01/49", D(2049, 1, 1)),  # abaixo do pivô: 20aa
            ("01/01/50", D(1950, 1, 1)),  # a partir do pivô: 19aa
            ("01/01/99", D(1999, 1, 1)),
            ("01/01/00", D(2000, 1, 1)),
            ("29/02/20", D(2020, 2, 29)),
            ("29/02/21", None),
            ("31/04/21", None),
            ("32/01/21", None),
            ("01/13/21", None),
            ("31/12/2021", None),  # ano de quatro dígitos é do dmy
            ("31/12/1", None),
            ("311221", None),
            ("", None),
        ],
    ),
    (
        {"tipo": "date", "formato": "dmy2", "pivo_ano": 30},
        [
            ("01/01/29", D(2029, 1, 1)),
            ("01/01/30", D(1930, 1, 1)),
            ("01/01/21", D(2021, 1, 1)),
        ],
    ),
    (
        {"tipo": "date", "formato": "dmy2", "pivo_ano": 99},
        [("01/01/98", D(2098, 1, 1)), ("01/01/99", D(1999, 1, 1))],
    ),
    (
        {"tipo": "date", "formato": "dmy2", "pivo_ano": 1},
        [("01/01/00", D(2000, 1, 1)), ("01/01/01", D(1901, 1, 1))],
    ),
    (
        # o mesmo pivô serve a todos os formatos de ano de dois dígitos da lista
        {"tipo": "date", "formato": ["dmy2", "dmy_mmm2"], "pivo_ano": 30},
        [
            ("01/01/40", D(1940, 1, 1)),
            ("01/mar/40", D(1940, 3, 1)),
            ("01/mar/12", D(2012, 3, 1)),
        ],
    ),
    (
        # dmy_mmm2 sem pivo_ano segue com 50, como antes
        {"tipo": "date", "formato": "dmy_mmm2"},
        [("01/mar/49", D(2049, 3, 1)), ("01/mar/50", D(1950, 3, 1))],
    ),
    (
        {"tipo": "date", "formato": "dmy_mmm2", "pivo_ano": 20},
        [("01/mar/19", D(2019, 3, 1)), ("01/mar/20", D(1920, 3, 1))],
    ),
    (
        {"tipo": "timestamp", "formato": "dmy_mmm2_opt", "pivo_ano": 20},
        [
            ("01/mar/19 10:00:00", dt.datetime(2019, 3, 1, 10)),
            ("01/mar/20", dt.datetime(1920, 3, 1)),
        ],
    ),
    (
        {"tipo": "timestamp", "formato": "dmy_mmm2_opt"},
        [
            ("01/mar/49", dt.datetime(2049, 3, 1)),
            ("01/mar/50", dt.datetime(1950, 3, 1)),
        ],
    ),
]


@pytest.mark.parametrize("kw,pares", CASOS_DMY2, ids=[_id(c) for c in CASOS_DMY2])
def test_dmy2_e_pivo_duckdb_e_polars(kw: dict[str, Any], pares: list) -> None:
    _confere(_field(**kw), pares)


def test_dmy2_exige_pivo_ano() -> None:
    _invalido(_toml("date", 'formato = "dmy2"'), "pivo_ano")
    _invalido(_toml("date", 'formato = ["dmy", "dmy2"]'), "pivo_ano")
    # dmy_mmm2 tem pivô padrão: declarar é opcional
    DataContract.from_toml(_toml("date", 'formato = "dmy_mmm2"'))
    DataContract.from_toml(_toml("date", 'formato = "dmy_mmm2"\npivo_ano = 40'))


@pytest.mark.parametrize("valor", ["0", "100", "-1", "50.5", '"50"', "true"])
def test_pivo_ano_fora_de_1_a_99_ou_nao_inteiro(valor: str) -> None:
    _invalido(
        _toml("date", f'formato = "dmy2"\npivo_ano = {valor}'),
        "pivo_ano deve ser um inteiro de 1 a 99",
    )


@pytest.mark.parametrize(
    "tipo,extra",
    [
        ("date", 'formato = "dmy"\npivo_ano = 50'),
        ("date", 'formato = "ddmmaaaa"\npivo_ano = 50'),
        ("timestamp", 'formato = "iso"\npivo_ano = 50'),
        ("string", "pivo_ano = 50"),
        ("int32", "pivo_ano = 50"),
    ],
)
def test_pivo_ano_so_com_formato_de_ano_de_dois_digitos(tipo: str, extra: str) -> None:
    _invalido(_toml(tipo, extra), "pivo_ano só vale com formato de ano de dois dígitos")


def test_pivo_ano_ida_e_volta_e_sha_so_onde_declarado() -> None:
    sem = DataContract.from_toml(_toml("date", 'formato = "dmy_mmm2"'))
    com = DataContract.from_toml(_toml("date", 'formato = "dmy_mmm2"\npivo_ano = 50'))
    outro = DataContract.from_toml(_toml("date", 'formato = "dmy_mmm2"\npivo_ano = 40'))
    assert com.fields[0].pivo_ano == 50 and sem.fields[0].pivo_ano is None
    assert len({sem.sha256(), com.sha256(), outro.sha256()}) == 3
    for c in (sem, com, outro):
        again = DataContract.from_toml(c.to_toml())
        assert again.sha256() == c.sha256() and again.to_toml() == c.to_toml()
    assert "pivo_ano" not in sem.to_toml()


def test_dmy2_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "date",
        'formato = "dmy2"\npivo_ano = 50',
        "31/12/21",
        "31/02/21",
        D(2021, 12, 31),
    )


# --- 3) ymd_zero e dmy_zero com ponto ou fração zero no fim --------------------------------

CASOS_ZERO_PONTO = [
    (
        {"tipo": "date", "formato": "ymd_zero"},
        [
            ("2020-01-01 00:00:00.", D(2020, 1, 1)),
            ("2020-01-01T00:00:00.", D(2020, 1, 1)),
            ("2020-01-01 00:00:00.0", D(2020, 1, 1)),
            ("2020-01-01 00:00:00.000000", D(2020, 1, 1)),
            ("2020-01-01 00:00:00", D(2020, 1, 1)),
            ("2020-01-01", D(2020, 1, 1)),
            ("2020-01-01 00:00:00.Z", D(2020, 1, 1)),  # com Z depois do ponto
            ("2020-01-01 00:00:00. -03:00", D(2020, 1, 1)),
            ("2020-01-01 00:00:00.5", None),  # fração não zero
            ("2020-01-01 00:00:00.0001", None),
            ("2020-01-01 00:00:01.", None),  # hora não zero
            ("2020-01-01 03:00:00.", None),
            ("2020-01-01 00:00:00..", None),
            ("2020-01-01 00:00:00.,0", None),
            ("2020-01-01.", None),  # ponto sem hora
            ("2020-02-30 00:00:00.", None),  # a data continua validada
            ("2020-01-01 00:00.", None),
        ],
    ),
    (
        {"tipo": "date", "formato": "dmy_zero"},
        [
            ("01/02/2020 00:00:00.", D(2020, 2, 1)),
            ("01/02/2020T00:00:00.", D(2020, 2, 1)),
            ("01/02/2020 00:00:00.00", D(2020, 2, 1)),
            ("01/02/2020 00:00:00", D(2020, 2, 1)),
            ("01/02/2020", D(2020, 2, 1)),
            ("01/02/2020 00:00:00.7", None),
            ("01/02/2020 00:00:30.", None),
            ("01/02/2020.", None),
            ("31/02/2020 00:00:00.", None),
        ],
    ),
]


@pytest.mark.parametrize(
    "kw,pares", CASOS_ZERO_PONTO, ids=[_id(c) for c in CASOS_ZERO_PONTO]
)
def test_zero_com_ponto_final_duckdb_e_polars(kw: dict[str, Any], pares: list) -> None:
    _confere(_field(**kw), pares)


def test_zero_com_ponto_final_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "date",
        'formato = "ymd_zero"',
        "2020-01-01 00:00:00.",
        "2020-01-01 10:30:00.",
        D(2020, 1, 1),
    )


# --- 4) sas2: DDMMMAA:HH:MM:SS (saeb 2021) ---------------------------------------------------

DT = dt.datetime
UTC = dt.UTC

CASOS_SAS2 = [
    (
        {"tipo": "timestamp", "formato": "sas2", "pivo_ano": 50},
        [
            (
                "16NOV21:09:17:16",
                DT(2021, 11, 16, 9, 17, 16),
            ),  # amostra real do saeb 2021
            ("10NOV21:08:22:51", DT(2021, 11, 10, 8, 22, 51)),
            ("09DEC21:10:44:41", DT(2021, 12, 9, 10, 44, 41)),
            ("02JUN21:10:15:00", DT(2021, 6, 2, 10, 15, 0)),
            ("2JUN21:10:15:00", DT(2021, 6, 2, 10, 15, 0)),  # um dígito no dia
            ("02jun21:10:15:00", DT(2021, 6, 2, 10, 15, 0)),  # qualquer caixa
            ("21Dez21:23:59:59", DT(2021, 12, 21, 23, 59, 59)),  # mês em português
            ("05MAI21:00:00:00", DT(2021, 5, 5)),
            ("05MAY21:00:00:00", DT(2021, 5, 5)),  # ... e em inglês
            ("02JUN21:10:15:00.5", DT(2021, 6, 2, 10, 15, 0, 500000)),
            ("29FEB20:12:00:00", DT(2020, 2, 29, 12)),
            ("01JAN04:00:00:00", DT(2004, 1, 1)),  # abaixo do pivô: 20aa
            ("01JAN49:00:00:00", DT(2049, 1, 1)),
            ("01JAN50:00:00:00", DT(1950, 1, 1)),  # a partir do pivô: 19aa
            ("  02JUN21:10:15:00  ", DT(2021, 6, 2, 10, 15, 0)),
            ("02JUN2021:10:15:00", None),  # ano de quatro dígitos é do `sas`
            ("02JUN21", None),  # sem a hora
            ("02JUN21:10:15", None),  # sem os segundos
            ("02JUN21:24:00:00", None),
            ("02JUN21:10:60:00", None),
            ("02JUN21:10:15:60", None),
            ("31FEB21:10:15:00", None),
            ("31APR21:10:15:00", None),
            ("32JUN21:10:15:00", None),
            ("02XXX21:10:15:00", None),
            ("02JUNHO21:10:15:00", None),
            ("02JUN21:10:15:00Z", None),  # sem deslocamento de fuso
            ("02/06/21 10:15:00", None),
            ("", None),
        ],
    ),
    (
        {"tipo": "timestamp", "formato": "sas2", "pivo_ano": 20},
        [
            ("01JAN19:00:00:00", DT(2019, 1, 1)),
            ("01JAN20:00:00:00", DT(1920, 1, 1)),
        ],
    ),
    (
        {"tipo": "timestamp_utc", "formato": "sas2", "pivo_ano": 50},
        [
            ("16NOV21:09:17:16", DT(2021, 11, 16, 9, 17, 16, tzinfo=UTC)),
            ("16NOV21:09:17:16-03:00", None),
            ("16NOV21:25:17:16", None),
        ],
    ),
    (
        # lista: o formato de quatro dígitos e o de dois convivem sem se sobrepor
        {"tipo": "timestamp", "formato": ["sas", "sas2"], "pivo_ano": 50},
        [
            ("15JAN2020:13:45:30", DT(2020, 1, 15, 13, 45, 30)),
            ("15JAN20:13:45:31", DT(2020, 1, 15, 13, 45, 31)),
            ("15JAN202:13:45:30", None),
        ],
    ),
]


@pytest.mark.parametrize("kw,pares", CASOS_SAS2, ids=[_id(c) for c in CASOS_SAS2])
def test_sas2_duckdb_e_polars(kw: dict[str, Any], pares: list) -> None:
    _confere(_field(**kw), pares)


def test_sas2_exige_pivo_ano_e_so_vale_para_instante() -> None:
    _invalido(_toml("timestamp", 'formato = "sas2"'), "pivo_ano")
    _invalido(_toml("timestamp_utc", 'formato = ["sas", "sas2"]'), "pivo_ano")
    _invalido(_toml("date", 'formato = "sas2"\npivo_ano = 50'), "sas2")
    c = DataContract.from_toml(_toml("timestamp", 'formato = "sas2"\npivo_ano = 50'))
    assert DataContract.from_toml(c.to_toml()).sha256() == c.sha256()


def test_sas2_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "timestamp",
        'formato = "sas2"\npivo_ano = 50',
        "16NOV21:09:17:16",
        "31FEB21:09:17:16",
        DT(2021, 11, 16, 9, 17, 16),
    )


# --- 5) time: hhmm e hh (saeb 1999 a 2003) --------------------------------------------------

T = dt.time

CASOS_HHMM = [
    (
        {"tipo": "time", "formato": "hhmm"},
        [
            ("0730", T(7, 30)),  # amostras reais da turma do saeb 2001
            ("1300", T(13, 0)),
            ("2230", T(22, 30)),
            ("0000", T(0, 0)),
            ("2359", T(23, 59)),
            ("  0715 ", T(7, 15)),
            ("730", None),  # zero à esquerda perdido: falha, não palpite
            ("73", None),
            ("13  x", None),
            ("2400", None),
            ("2460", None),
            ("1260", None),
            ("1960", None),
            ("07:30", None),
            ("07300", None),
            ("07h30", None),
            ("**", None),
            ("", None),
        ],
    ),
    (
        {"tipo": "time", "formato": "hh"},
        [
            ("13", T(13, 0)),  # no saeb 2001 vem "13  " (aparado)
            ("13  ", T(13, 0)),
            ("07", T(7, 0)),
            ("00", T(0, 0)),
            ("23", T(23, 0)),
            ("7", None),  # um dígito: zero perdido
            ("24", None),
            ("99", None),
            ("1300", None),
            ("13:00", None),
        ],
    ),
    (
        {"tipo": "time", "formato": ["hhmm", "hh"]},
        [("0730", T(7, 30)), ("13", T(13, 0)), ("1330", T(13, 30)), ("730", None)],
    ),
    (
        {"tipo": "time", "formato": ["hhmm", "hms_ou_hm"], "sentinelas": ["**"]},
        [
            ("0730", T(7, 30)),
            ("07:30", T(7, 30)),
            ("07:30:15", T(7, 30, 15)),
            ("**", None),
        ],
    ),
]


@pytest.mark.parametrize("kw,pares", CASOS_HHMM, ids=[_id(c) for c in CASOS_HHMM])
def test_hhmm_e_hh_duckdb_e_polars(kw: dict[str, Any], pares: list) -> None:
    _confere(_field(**kw), pares)


def test_hhmm_e_hh_no_contrato() -> None:
    for fmt in ("hhmm", "hh", '["hhmm", "hh"]'):
        arg = fmt if fmt.startswith("[") else f'"{fmt}"'
        c = DataContract.from_toml(_toml("time", f"formato = {arg}"))
        assert DataContract.from_toml(c.to_toml()).sha256() == c.sha256()
    _invalido(_toml("time", 'formato = ["hhmm", "hhmm"]'), "repetido")
    for tipo in ("date", "timestamp"):
        _invalido(_toml(tipo, 'formato = "hhmm"'), "hhmm")


def test_hhmm_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(tmp_path, "time", 'formato = "hhmm"', "0730", "2460", T(7, 30))


# --- 6) coordenadas em graus, minutos e segundos (dms_lat, dms_lon) --------------------------


def _dms(d: float, m: float, s: float, negativo: bool = False) -> float:
    """O valor esperado: a mesma conta dos motores, ``(d*3600 + m*60 + s) / 3600``."""
    v = (d * 3600.0 + m * 60.0 + s) / 3600.0
    return -v if negativo and v > 0 else v


def _confere_dms(f: Field, pares: list[tuple[str, float | None]]) -> None:
    sql, pol = _por_motor(f, [p[0] for p in pares])
    assert sql == pol, "os motores divergem"  # exatamente iguais, bit a bit
    for (texto, esperado), got in zip(pares, sql, strict=True):
        if esperado is None:
            assert got is None, texto
        else:
            assert got == pytest.approx(esperado, abs=1e-12), texto


LAT = [
    # formas reais do aeródromo e do heliponto da ANAC
    ("24°52'53,8\"S", _dms(24, 52, 53.8, True)),
    ("23°10'32\"S", _dms(23, 10, 32, True)),
    ("03°09'39,0\"N", _dms(3, 9, 39.0)),
    ("02°47'40,94\"N", _dms(2, 47, 40.94)),
    ("10°27'53S\"", _dms(10, 27, 53, True)),  # a letra antes das aspas
    ("02°04'22N\"", _dms(2, 4, 22)),
    # outras grafias
    ("23°32'51\"S", -23.5475),
    ("23°32'51\"s", -23.5475),  # qualquer caixa
    ("23°32'51S", -23.5475),  # sem as aspas dos segundos
    ("23°32'51 S", -23.5475),
    ("23° 32' 51\" S", -23.5475),
    ("23º32′51″S", -23.5475),  # ordinal, primos e aspas tipográficas
    ("23˚32’51”S", -23.5475),
    ("23°32'51''S", -23.5475),  # duas apóstrofes
    ("23°32'51.2\"S", _dms(23, 32, 51.2, True)),
    ("23°32'51,25\"S", _dms(23, 32, 51.25, True)),
    ("S 23°32'51\"", -23.5475),  # letra antes dos graus
    ("S23 32 51", -23.5475),
    ("23 32 51 S", -23.5475),  # só espaços
    ("23   32\t51S", -23.5475),
    ("-23 32 51.2", _dms(23, 32, 51.2, True)),  # sinal em vez de letra
    ("-23°32'51\"", -23.5475),
    ("+23 32 51", 23.5475),
    ("N 3 9 39", _dms(3, 9, 39)),
    ("0°0'0\"S", 0.0),
    ("00 00 00 N", 0.0),
    ("-0 0 0", 0.0),
    ("90°00'00\"S", -90.0),
    ("90°00'00\"N", 90.0),
    ("89°59'59,999999\"N", _dms(89, 59, 59.999999)),
    # falhas
    ("90°00'01\"S", None),  # além de 90 graus
    ("90 0 0.5 N", None),
    ("91°00'00\"N", None),
    ("23°60'00\"S", None),  # minutos 60
    ("23°32'60\"S", None),  # segundos 60
    ("23°32'59,99\"S", _dms(23, 32, 59.99, True)),
    ("23°32'51\"", None),  # sem hemisfério nem sinal: não se adivinha
    ("23 32 51", None),
    ("-23°32'51\"S", None),  # sinal e letra juntos
    ("-S 23 32 51", None),
    ("S23°32'51\"N", None),  # duas letras
    ("S 23 32 51 S", None),
    ("23°32'51\"E", None),  # letra de longitude em latitude
    ("23°32'51\"W", None),
    ("23°32'51\"X", None),
    ("23°32'S", None),  # sem os segundos
    ("23°S", None),
    ("233251S", None),  # compacto
    ("23.5°S", None),  # graus decimais
    ("-23.5475", None),
    ("-23,5475", None),
    ("23°32.85'S", None),  # minutos decimais
    ("23°32'51.\"S", None),
    ('23°32\'51""S', None),  # aspas repetidas
    ("2332'51\"S", None),
    ("1234°32'51\"S", None),  # quatro dígitos nos graus
    ("23°321'51\"S", None),
    ("23°32'511\"S", None),
    ("23°32'51,\"S", None),
    ("23°32'51,1234567890\"S", None),  # fração além de 9 dígitos
    ("abc", None),
    ("", None),
    ("-", None),
]
LON = [
    ("053°45'17,1\"W", _dms(53, 45, 17.1, True)),  # formas reais
    ("002°04'42,0\"E", _dms(2, 4, 42.0)),
    ("050°31'07W\"", _dms(50, 31, 7, True)),
    ("047°53'15\"L", _dms(47, 53, 15)),  # leste, em português
    ("047°53'15\"O", _dms(47, 53, 15, True)),  # oeste, em português
    ("047°53'15\"o", _dms(47, 53, 15, True)),
    ("O 47 53 15", _dms(47, 53, 15, True)),
    ("W47 53 15", _dms(47, 53, 15, True)),
    ("-47 53 15.5", _dms(47, 53, 15.5, True)),
    ("+47 53 15", _dms(47, 53, 15)),
    ("47 53 15 E", _dms(47, 53, 15)),
    ("179°59'59\"E", _dms(179, 59, 59)),
    ("180°00'00\"W", -180.0),
    ("180°00'00\"E", 180.0),
    ("180°00'01\"W", None),
    ("181°00'00\"E", None),
    ("047°53'15\"N", None),  # letra de latitude em longitude
    ("047°53'15\"S", None),
    ("047°53'15\"", None),
    ("047°60'15\"W", None),
    ("-047°53'15\"W", None),
    ("047°53'15\"WW", None),
]


@pytest.mark.parametrize("fmt,pares", [("dms_lat", LAT), ("dms_lon", LON)])
def test_dms_duckdb_e_polars(fmt: str, pares: list) -> None:
    _confere_dms(_field("float64", formato=fmt), pares)


def test_dms_aparo_e_sentinelas_antes_da_conversao() -> None:
    f = _field("float64", formato="dms_lat", sentinelas=("S/I",))
    _confere_dms(f, [("  23°32'51\"S  ", -23.5475), ("S/I", None), ("", None)])


def test_dms_valores_que_ja_sao_numericos_nao_passam_pela_coordenada() -> None:
    # um float64 que chega pronto no quadro Polars é só convertido
    contract = DataContract.from_toml(_toml("float64", 'formato = "dms_lat"'))
    out = lake_tipos.conform_polars(pl.DataFrame({"Valor": [1.5, -2.0]}), contract)
    assert out.data["valor"].to_list() == [1.5, -2.0] and out.cast_nulls == {}


@pytest.mark.parametrize(
    "fmt,entrada,esperado,falhas",
    [
        ("dms_lat", [-23.5475, 233251.0, 500.0, 90.0, -90.0, 90.5], None, 3),
        ("dms_lon", [-46.6, 233251.0, 180.0, -180.0, 181.0], None, 2),
    ],
)
def test_dms_numerico_fora_do_limite_e_falha_de_cast(
    fmt: str, entrada: list[float], esperado: None, falhas: int
) -> None:
    """Coluna que já chega numérica (planilha): graus decimais, mas com o limite.

    ``233251.0`` é o ``23 32 51`` compacto: antes passava como latitude.
    """
    limite = 90.0 if fmt == "dms_lat" else 180.0
    contract = DataContract.from_toml(
        _toml("float64", f'formato = "{fmt}"\nmax_invalid_frac = 1.0')
    )
    for dtype in (pl.Float64, pl.Float32):
        frame = pl.DataFrame({"Valor": entrada}, schema={"Valor": dtype})
        out = lake_tipos.conform_polars(frame, contract)
        got = out.data["valor"].to_list()
        assert out.cast_nulls == {"valor": falhas}
        for original, lido in zip(entrada, got, strict=True):
            if abs(original) <= limite:
                assert lido == pytest.approx(original, abs=1e-4)
            else:
                assert lido is None
    # o mesmo valor, como texto, também é falha nos dois motores (sem hemisfério)
    sql, pol = _por_motor(
        _field("float64", formato=fmt),
        [str(int(v)) for v in entrada if abs(v) > limite],
    )
    assert sql == pol == [None] * len([v for v in entrada if abs(v) > limite])


def test_dms_inteiro_numerico_fora_do_limite_e_falha() -> None:
    contract = DataContract.from_toml(
        _toml("float64", 'formato = "dms_lat"\nmax_invalid_frac = 1.0')
    )
    frame = pl.DataFrame({"Valor": [-23, 7, 91, 233251]}, schema={"Valor": pl.Int64})
    out = lake_tipos.conform_polars(frame, contract)
    assert out.data["valor"].to_list() == [-23.0, 7.0, None, None]
    assert out.cast_nulls == {"valor": 2}


def _pl_dms_anterior(f: Field, c: pl.Expr) -> pl.Expr:
    """A leitura Polars das coordenadas antes de ler os campos de uma vez só.

    Cópia da versão que rodava a regex uma vez por campo (``str.extract`` por
    grupo, ``contains`` para o casamento); serve de referência ao fuzz.
    """
    fmt = lake_tipos.formatos_de(f)[0]
    rx = lake_tipos._dms_rx(fmt)

    def g(n: int) -> pl.Expr:
        return c.str.extract(rx, n).fill_null("")

    letter = (
        pl.when(g(2) != "").then(g(2)).when(g(6) != "").then(g(6)).otherwise(g(7))
    ).str.to_uppercase()
    marks = (
        (g(1) != "").cast(pl.Int8)
        + (g(2) != "").cast(pl.Int8)
        + ((g(6) + g(7)) != "").cast(pl.Int8)
    )
    mins = g(4).cast(pl.Float64, strict=False)
    secs = g(5).str.replace(",", ".", literal=True).cast(pl.Float64, strict=False)
    deg = g(3).cast(pl.Float64, strict=False)
    total = deg * 3600.0 + mins * 60.0 + secs
    value = total / (total * 0.0 + 3600.0)
    negative = (g(1) == "-") | letter.is_in(list(lake_tipos._DMS_NEGATIVE))
    ok = c.str.contains(rx) & (marks == 1) & (mins < 60) & (secs < 60)
    ok = ok & (value <= lake_tipos._DMS_LIMIT[fmt])
    return (
        pl.when(ok)
        .then(pl.when(negative & (value > 0)).then(-value).otherwise(value))
        .otherwise(None)
    )


def _texto_de_coordenada(rng: random.Random, fmt: str) -> str:
    """Uma coordenada, certa ou estragada de um jeito que o fuzz sabe."""
    letras = "NSns" if fmt == "dms_lat" else "EWLOewlo"
    limite = 90 if fmt == "dms_lat" else 180
    graus = rng.choice([rng.randint(0, limite), rng.randint(0, limite + 20)])
    minutos = rng.choice([rng.randint(0, 59), rng.randint(0, 99)])
    segundos = rng.choice(
        [str(rng.randint(0, 59)), f"{rng.uniform(0, 59.99):.{rng.randint(1, 4)}f}"]
    )
    if rng.random() < 0.3:
        segundos = segundos.replace(".", ",")
    letra = rng.choice(letras)
    sinal = rng.choice(["", "", "-", "+"])
    grau_m = rng.choice(["°", "º", " ", "  "])
    min_m = rng.choice(["'", "′", "’", " "])
    seg_m = rng.choice(['"', "″", "''", "", " "])
    forma = rng.randrange(6)
    corpo = f"{graus:0{rng.choice([1, 2, 3])}d}{grau_m}{minutos}{min_m}{segundos}"
    if forma == 0:
        texto = f"{sinal}{corpo}{seg_m}{letra}"
    elif forma == 1:
        texto = f"{letra}{sinal}{corpo}{seg_m}"
    elif forma == 2:
        texto = f"{sinal}{corpo}{letra}{seg_m.strip()}"
    elif forma == 3:
        texto = f"{sinal}{corpo}{seg_m}"
    elif forma == 4:
        texto = f"{letra} {corpo}"
    else:
        texto = f"{sinal}{corpo}{seg_m} {letra}"
    if rng.random() < 0.15:  # estraga: tira, troca ou repete um caractere
        i = rng.randrange(len(texto))
        texto = rng.choice(
            [
                texto[:i] + texto[i + 1 :],
                texto[:i] + "x" + texto[i + 1 :],
                texto + texto[i],
            ]
        )
    return rng.choice(["", " ", "\u00a0"]) + texto


@pytest.mark.parametrize("fmt", ["dms_lat", "dms_lon"])
def test_dms_polars_igual_a_versao_que_lia_campo_por_campo(fmt: str) -> None:
    """Fuzz de ~20 mil valores: a leitura nova dá o mesmo valor, bit a bit."""
    rng = random.Random(20261219)
    textos = [_texto_de_coordenada(rng, fmt) for _ in range(10_000)]
    textos += [None, "", "S/I", "233251S", "23°32'S", "-23 32 51.2"]  # type: ignore[list-item]
    f = _field("float64", formato=fmt)
    frame = pl.DataFrame({"v": textos}, schema={"v": pl.String})
    novo = frame.select(
        lake_tipos.polars_parse(f, lake_tipos.polars_clean(f, pl.col("v"))).alias("p")
    )["p"].to_list()
    antigo = frame.select(
        _pl_dms_anterior(f, lake_tipos.polars_clean(f, pl.col("v"))).alias("p")
    )["p"].to_list()
    assert [repr(v) for v in novo] == [repr(v) for v in antigo]
    # o fuzz acerta de verdade: boa parte lê, boa parte falha
    lidos = sum(v is not None for v in novo)
    assert 0.2 * len(textos) < lidos < 0.9 * len(textos)
    # e o DuckDB concorda com os dois nos mesmos textos
    sql, pol = _por_motor(f, [t or "" for t in textos[:5000]])
    assert sql == pol


def test_dms_no_contrato() -> None:
    for fmt in ("dms_lat", "dms_lon"):
        c = DataContract.from_toml(_toml("float64", f'formato = "{fmt}"'))
        assert c.fields[0].formato == fmt
        assert DataContract.from_toml(c.to_toml()).sha256() == c.sha256()
    lat = DataContract.from_toml(_toml("float64", 'formato = "dms_lat"'))
    lon = DataContract.from_toml(_toml("float64", 'formato = "dms_lon"'))
    sem = DataContract.from_toml(_toml("float64", ""))
    assert len({lat.sha256(), lon.sha256(), sem.sha256()}) == 3
    # uma lista de um formato é o formato
    um = DataContract.from_toml(_toml("float64", 'formato = ["dms_lat"]'))
    assert um.sha256() == lat.sha256()


@pytest.mark.parametrize(
    "tipo,extra,msg",
    [
        ("float64", 'formato = "iso"', "float64 só aceita formato dms_lat ou dms_lon"),
        ("float64", 'formato = "dms"', "float64 só aceita formato dms_lat ou dms_lon"),
        ("float64", 'formato = ["dms_lat", "dms_lon"]', "um único formato"),
        (
            "float64",
            'formato = "dms_lat"\nseparador_decimal = ","',
            "separador_decimal",
        ),
        ("float64", 'formato = "dms_lat"\nremover_sufixo = ["%"]', "remover_prefixo"),
        ("decimal(18,6)", 'formato = "dms_lat"', "formato só vale para"),
        ("int32", 'formato = "dms_lat"', "formato só vale para"),
        ("string", 'formato = "dms_lon"', "formato só vale para"),
        ("date", 'formato = "dms_lat"', "dms_lat"),
        ("timestamp", 'formato = "dms_lat"', "dms_lat"),
        ("time", 'formato = "dms_lat"', "dms_lat"),
    ],
)
def test_dms_definicao_invalida(tipo: str, extra: str, msg: str) -> None:
    _invalido(_toml(tipo, extra), msg)


def test_dms_falha_de_cast(tmp_path: Path) -> None:
    _falha_de_cast(
        tmp_path,
        "float64",
        'formato = "dms_lat"',
        "23°32'51S",  # sem as aspas: um CSV com aspas no valor depende do dialeto
        "93°32'51S",
        -23.5475,
    )


# --- 7) coluna do contrato com o nome de uma chave de partição -----------------------------
#
# Já tratado pelo motor, igual nos dois caminhos e no contrato tipado: a coluna de dados
# que repete a partição é descartada (a chave a fornece); a que difere vai para
# ``<nome>_dado`` com aviso e nota no rodapé. Estes testes fixam o comportamento.

CONTRATO_ANO = (
    '[dataset]\nid = "ds"\ncontract_version = 1\n[[coluna]]\nnome = "ano"\n'
    'nome_na_fonte = ["NU_ANO"]\ntipo = "int32"\n[[coluna]]\nnome = "valor"\n'
    'tipo = "float64"\n'
)


def _grava_ano(tmp_path: Path, motor: str, csv: str, toml: str = CONTRATO_ANO):
    raw = tmp_path / f"{motor}.csv"
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_text(csv, encoding="utf-8")
    contract = DataContract.from_toml(toml)
    dataset = LakeWriter(
        tmp_path / motor / "src" / "ds",
        DatasetDescriptor("src", "ds", "ds", ["ano"], {"ano": "int"}),
    )
    if motor == "duckdb":
        res = dataset.write_duckdb(raw, partitions={"ano": 2024}, contract=contract)
    else:
        frame = pl.read_csv(raw, separator=";", infer_schema=False)
        res = dataset.write_polars(
            frame, raw, partitions={"ano": 2024}, contract=contract
        )
    file = pq.ParquetFile(res.outputs[0])
    return file.schema_arrow.names, file.read().to_pylist(), file.metadata.metadata


@pytest.mark.parametrize("motor", ["duckdb", "polars"])
def test_coluna_do_contrato_igual_a_particao_e_descartada(
    tmp_path: Path, motor: str
) -> None:
    nomes, linhas, rodape = _grava_ano(
        tmp_path, motor, "NU_ANO;valor\n2024;1\n2024;2\n"
    )
    assert nomes == ["valor"]  # a chave ``ano`` fica no caminho do arquivo (hive)
    assert linhas == [{"valor": 1.0}, {"valor": 2.0}]
    assert b"quantilica.partition_renamed" not in rodape


@pytest.mark.parametrize("motor", ["duckdb", "polars"])
def test_coluna_do_contrato_que_difere_da_particao_vira_ano_dado(
    tmp_path: Path, motor: str, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level("WARNING"):
        nomes, linhas, rodape = _grava_ano(
            tmp_path, motor, "NU_ANO;valor\n2019;1\n2020;2\n"
        )
    assert nomes == ["ano_dado", "valor"]
    assert linhas == [
        {"ano_dado": 2019, "valor": 1.0},
        {"ano_dado": 2020, "valor": 2.0},
    ]
    assert "ano_dado" in caplog.text and "collides with partition" in caplog.text
    nota = json.loads(rodape[b"quantilica.partition_renamed"])
    assert nota == {"ano": {"partition": "ano", "to": "ano_dado"}}


@pytest.mark.parametrize("motor", ["duckdb", "polars"])
def test_ano_dado_ja_declarado_no_contrato_empurra_o_renomeio(
    tmp_path: Path, motor: str
) -> None:
    toml = (
        '[dataset]\nid = "ds"\ncontract_version = 1\n[[coluna]]\nnome = "ano"\n'
        'tipo = "int32"\n[[coluna]]\nnome = "ano_dado"\ntipo = "int32"\n'
    )
    nomes, linhas, _ = _grava_ano(
        tmp_path, motor, "ano;ano_dado\n2019;5\n2020;6\n", toml
    )
    # a coluna declarada ano_dado guarda o nome; a que colidia com a partição é ano_dado_2
    assert nomes == ["ano_dado_2", "ano_dado"]
    assert linhas[0] == {"ano_dado_2": 2019, "ano_dado": 5}


def test_colisao_com_a_particao_nos_dois_motores_dao_o_mesmo(tmp_path: Path) -> None:
    for csv in ("NU_ANO;valor\n2024;1\n2024;2\n", "NU_ANO;valor\n2019;1\n2020;2\n"):
        a = _grava_ano(tmp_path / "a", "duckdb", csv)
        b = _grava_ano(tmp_path / "b", "polars", csv)
        assert a[0] == b[0] and a[1] == b[1]
