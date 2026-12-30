# ruff: noqa: E501
"""Os contratos que não usam os formatos novos leem exatamente o que liam antes.

Cada coluna do corpus (um tipo, um formato, um separador, um prefixo ou sufixo...) lê
as mesmas ~170 entradas nos dois motores. As entradas misturam o que cada formato
antigo aceita com os textos dos formatos novos (`14-Dez-2007`, `211226`, `15h00`,
`-12:29:43,653`, `2 154,00`...), porque é aí que um formato antigo poderia passar a
reinterpretar o que antes falhava. O resultado de cada coluna está em
``lake_dourado_formatos/anteriores.json``, gerado com o código de antes dos formatos
novos; hoje os dois motores têm de dar o mesmo dado, valor a valor. Também fica
guardado o ``sha256`` de contratos antigos (a coluna que não declara o que é novo não
muda o hash, então não reconverte um dataset já convertido).

Para regerar (só se um formato antigo mudar de propósito):
``QUANTILICA_REGERAR_DOURADO=1 pytest tests/test_lake_formatos_anteriores.py``.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pytest

from quantilica.analytics import lake_tipos
from quantilica.analytics.schema import DataContract, Field, parse_type

DOURADO = Path(__file__).parent / "lake_dourado_formatos" / "anteriores.json"

# --- entradas ------------------------------------------------------------------------

DATAS = [
    "31/12/2024",
    "31-12-2024",
    "31.12.2024",
    "1/2/2003",
    "2024-12-31",
    "2024/12/31",
    "20241231",
    "202412",
    "2024-12",
    "12/2024",
    "12-2024",
    "12.2024",
    "7/2021",
    "07/21",
    "31/12/24",
    "31-12-24",
    "01/mar/12",
    "01-MAR-12",
    "14-dez-07",
    "14-Dez-2007",
    "14/dez/2007",
    "14-DEC-2007",
    "14 dez 2007",
    "1-jan-1900",
    "29-fev-2024",
    "Dez-2024",
    "dez/2024",
    "mar-2026",
    "15JAN2020",
    "15JAN2020:00:00:00",
    "15MAI20",
    "02JUN21",
    "02JUN21:10:15:00",
    "31122021",
    "29022021",
    "1122021",
    "3112202",
    "211226",
    "010405",
    "10405",
    "91299",
    "1012",
    "290224",
    "311399",
    "46096",
    "44927",
    "44927,5",
    "0",
    "-",
    "",
    " ",
    " 31/12/2024 ",
    "31/02/2024",
    "2024-12-31T00:00:00",
    "2024-12-31 00:00:00.000",
    "2024-12-31T00:00:00Z",
    "31/12/2024 00:00:00",
    "31/12/2024 23:59",
    "2024-12-31 23:59:59",
    "2024-12-31T23:59:59.123456Z",
    "2024-12-31 23:59:59-03:00",
    "31-12-2024 23:59",
    "31-12-2024",
    "15JAN2020:13:45:30",
    "15JAN2020",
    "01/mar/12 13:45:30",
    "15/01/2020",
    "15/01/2020 13:45:30",
    "1900-01-01",
    "9999-12-31",
    "99999999",
    "ABORDO",
    "null",
    "******",
]
HORAS = [
    "13:45:30",
    "9:05:00.5",
    "13:45",
    "9:05",
    "0730",
    "1945",
    "730",
    "2400",
    "13",
    "07",
    "24",
    "15h00",
    "13h",
    "7h30",
    "15H00",
    "15h5",
    "24h",
    "23:59:59",
    "00:00",
    "1330",
    "2359",
    "0000",
    "12:60",
    "12:30:60",
    "",
    "-",
    " 13:45 ",
    "13h00min",
    "13.30",
    "15 h 00",
]
COORDENADAS = [
    "23°32'51\"S",
    "053°45'17,1\"W",
    "-23 32 51.2",
    "24°52'53,8\"S",
    "03°09'39,0\"N",
    "10°27'53S\"",
    "23°32'S",
    "233251",
    "S 23 32 51",
    "23 32 51 S",
    "+23 32 51",
    "23 32 51",
    "-12:29:43,653",
    "+00:21:46,990",
    "12:29:43,653",
    "-12:29:43",
    "S12:29:43",
    "-12:29:43S",
    "-90:00:00",
    "-12:60:00",
    "-12:29:60",
    "-12:29",
    "-39:37:22,012",
    "-180:00:00",
    "-181:00:00",
    "233251.0",
    "-23.5475",
    "23,5",
    "",
    "-",
    "abc",
]
NUMEROS = [
    "0",
    "1",
    "-1",
    "+1",
    "12",
    "1234",
    "-1234",
    "12,5",
    "12.5",
    ",5",
    ".5",
    "-,5",
    "1,5",
    "1.5",
    "1.234,56",
    "1,234.56",
    "1.234.567",
    "1,234,567",
    "1.234",
    "1,234",
    "1,000",
    "15.000",
    "0.123",
    "1234.5",
    "1234,5",
    "2 154,00",
    "2 154,00",
    "2 154,00",
    "2 154",
    "2 154.00",
    "1 234 567,8",
    "2  154,00",
    "2 15,00",
    "2,963.26",
    "1,175,70",
    "1,175.70",
    "4813.300",
    "1.008,00",
    "3409.4",
    "2,99E-2",
    "1.5e3",
    "1,5E-3",
    "1e400",
    "R$ 1.234,56",
    "-R$ 5",
    "80,0%",
    "80%",
    "318 KG",
    "1.008,00 m",
    "12,0",
    "12,00",
    "12,000",
    "12.0",
    "12.00",
    "1.234,5678",
    "NaN",
    "inf",
    "x",
    "",
    "-",
    " 12 ",
    "000123",
    "1,2,3",
    "1.2.3",
    "1 234,5 m",
]

ENTRADAS = {
    "data": DATAS,
    "hora": HORAS,
    "coordenada": COORDENADAS,
    "numero": NUMEROS,
}


def _col(grupo: str, tipo: str, **kw: Any) -> tuple[str, str, dict[str, Any]]:
    chave = tipo + "".join(f" {k}={v}" for k, v in kw.items())
    return chave, grupo, {"tipo": tipo, **kw}


def _colunas() -> list[tuple[str, str, dict[str, Any]]]:
    cols: list[tuple[str, str, dict[str, Any]]] = []
    for fmt in (
        "dmy", "ymd", "aaaamm", "mmaaaa", "mmm-aaaa", "serial_excel", "ymd_zero",
        "dmy_zero", "sas_zero", "dmy_mmm2", "ddmmaaaa", "dmmaaaa",
    ):  # fmt: skip
        cols.append(_col("data", "date", formato=fmt))
    cols.append(_col("data", "date", formato="dmy2", pivo_ano=50))
    cols.append(_col("data", "date", formato="dmy2", pivo_ano=30))
    cols.append(_col("data", "date", formato="dmy_mmm2", pivo_ano=20))
    cols.append(_col("data", "date", formato=("dmy_zero", "sas_zero", "dmy_mmm2")))
    cols.append(_col("data", "date", formato=("ddmmaaaa", "dmmaaaa")))
    cols.append(_col("data", "date", formato=("dmy", "dmy2"), pivo_ano=50))
    cols.append(_col("data", "date", formato=("mmaaaa", "aaaamm", "serial_excel")))
    for fmt in (
        "iso", "dmy_hms", "sas", "dmy_opt_hms", "ymd_opt_hms", "sas_opt",
        "dmy_mmm2_opt", "dmy_hms_hifen", "dmy_opt_hms_hifen",
    ):  # fmt: skip
        cols.append(_col("data", "timestamp", formato=fmt))
    cols.append(_col("data", "timestamp", formato="sas2", pivo_ano=50))
    cols.append(_col("data", "timestamp_utc", formato="iso"))
    cols.append(_col("data", "timestamp_utc", formato="dmy_hms"))
    for fmt in ("hms", "hm", "hms_ou_hm", "hhmm", "hh"):
        cols.append(_col("hora", "time", formato=fmt))
    cols.append(_col("hora", "time", formato=("hhmm", "hh", "hm")))
    for fmt in ("dms_lat", "dms_lon"):
        cols.append(_col("coordenada", "float64", formato=fmt))
    for tipo in ("int32", "int64", "float64", "decimal(18,2)", "decimal(18,4)"):
        for sep in (None, ",", ".", "ambos"):
            if sep == "ambos" and tipo.startswith("int"):
                continue
            kw = {} if sep is None else {"separador_decimal": sep}
            cols.append(_col("numero", tipo, **kw))
    cols.append(
        _col("numero", "decimal(18,2)", separador_decimal=",", remover_prefixo=("R$",))
    )
    cols.append(_col("numero", "float64", remover_sufixo=("%",)))
    cols.append(_col("numero", "float64", remover_sufixo=("m", "KG")))
    cols.append(
        _col("numero", "decimal(18,2)", remover_prefixo=("R$",), remover_sufixo=("m",))
    )
    cols.append(_col("numero", "int64", remover_sufixo=("%",)))
    return cols


def _campo(kw: dict[str, Any]) -> Field:
    kw = dict(kw)
    tipo = kw["tipo"]
    return Field("c", parse_type(tipo), **kw)


def _lido(f: Field, entrada: list[str]) -> tuple[list[Any], list[Any]]:
    conn = duckdb.connect()
    conn.execute("create table t(i integer, v varchar)")
    conn.executemany("insert into t values (?, ?)", list(enumerate(entrada)))
    expr = lake_tipos.sql_parse(f, lake_tipos.sql_clean(f, "v"))
    utc = f.tipo == "timestamp_utc"
    if utc:
        expr = f"timezone('UTC', {expr})"
    sql = [r[0] for r in conn.execute(f"select {expr} from t order by i").fetchall()]
    if utc:
        sql = [v.replace(tzinfo=None) if v is not None else None for v in sql]
    pol = (
        pl.DataFrame({"v": entrada})
        .select(
            lake_tipos.polars_parse(f, lake_tipos.polars_clean(f, pl.col("v"))).alias(
                "p"
            )
        )["p"]
        .to_list()
    )
    if utc:
        pol = [v.replace(tzinfo=None) if v is not None else None for v in pol]
    return sql, pol


def _texto(valor: Any) -> str:
    return repr(valor)


CONTRATOS_ANTIGOS = {
    "tipado": (
        '[dataset]\nid = "t"\ncontract_version = 1\ncolunas_extras = "erro"\n'
        "max_invalid_frac = 0.001\n"
        '[[coluna]]\nnome = "a"\nnome_na_fonte = ["A", "AA"]\ntipo = "date"\n'
        'formato = ["dmy2", "dmy_mmm2"]\npivo_ano = 40\nsentinelas = ["-"]\n'
        '[[coluna]]\nnome = "b"\ntipo = "decimal(18,2)"\nseparador_decimal = ","\n'
        'remover_prefixo = ["R$"]\nremover_sufixo = ["m"]\nobrigatoria = true\n'
        '[[coluna]]\nnome = "c"\ntipo = "float64"\nformato = "dms_lat"\n'
        '[[coluna]]\nnome = "d"\ntipo = "time"\nformato = ["hhmm", "hh"]\n'
        '[[coluna]]\nnome = "e"\ntipo = "string"\nlimpeza = "digitos"\ntamanho = 11\n'
        'minimo = 10\ndescricao = "texto"\n'
        '[[coluna]]\nnome = "ano_{ano}"\nnome_na_fonte = ["ANO {ano}"]\n'
        'anos = [2000, 2099]\ntipo = "int64"\n'
    ),
    "simples": (
        '[dataset]\nid = "s"\ncontract_version = 3\n'
        '[[coluna]]\nnome = "x"\ntipo = "int32"\nseparador_decimal = "."\n'
        '[[coluna]]\nnome = "y"\ntipo = "bool"\nverdadeiro = ["S"]\nfalso = ["N"]\n'
        '[[coluna]]\nnome = "z"\ntipo = "date"\nformato = "mmaaaa"\n'
    ),
}


def _gerado() -> dict[str, Any]:
    leituras: dict[str, Any] = {}
    for chave, grupo, kw in _colunas():
        entrada = ENTRADAS[grupo]
        sql, pol = _lido(_campo(kw), entrada)
        assert sql == pol, chave
        leituras[chave] = {
            str(i): _texto(v) for i, v in enumerate(sql) if v is not None
        }
    hashes = {
        nome: DataContract.from_toml(toml).sha256()
        for nome, toml in CONTRATOS_ANTIGOS.items()
    }
    tomls = {
        nome: DataContract.from_toml(toml).to_toml()
        for nome, toml in CONTRATOS_ANTIGOS.items()
    }
    return {
        "entradas": {g: list(v) for g, v in ENTRADAS.items()},
        "leituras": leituras,
        "sha256": hashes,
        "to_toml": tomls,
    }


def test_formatos_anteriores_leem_o_mesmo_dado() -> None:
    atual = _gerado()
    if os.environ.get("QUANTILICA_REGERAR_DOURADO"):
        DOURADO.parent.mkdir(exist_ok=True)
        DOURADO.write_text(
            json.dumps(atual, ensure_ascii=False, indent=0, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        pytest.skip("dourado regerado")
    dourado = json.loads(DOURADO.read_text(encoding="utf-8"))
    assert atual["entradas"] == dourado["entradas"], "o corpus de entradas mudou"
    assert atual["leituras"].keys() == dourado["leituras"].keys()
    for chave, esperado in dourado["leituras"].items():
        assert atual["leituras"][chave] == esperado, chave


def test_contrato_antigo_mantem_sha256_e_toml() -> None:
    atual = _gerado()
    dourado = json.loads(DOURADO.read_text(encoding="utf-8"))
    assert atual["sha256"] == dourado["sha256"]
    assert atual["to_toml"] == dourado["to_toml"]


def test_corpus_tem_a_cobertura_que_o_dourado_promete() -> None:
    """Sem isto o corpus podia encolher e o dourado continuar verde."""
    cols = _colunas()
    assert len(cols) >= 60
    com_valor = json.loads(DOURADO.read_text(encoding="utf-8"))["leituras"]
    assert all(com_valor[chave] for chave, _g, _kw in cols), (
        "coluna sem nenhum valor lido"
    )
