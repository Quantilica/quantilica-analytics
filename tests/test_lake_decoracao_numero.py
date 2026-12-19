# ruff: noqa: E501
"""Literais antes e depois do número (``remover_prefixo``, ``remover_sufixo``)."""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path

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


def _field(tipo: str, **kw) -> Field:
    return Field("c", parse_type(tipo), tipo=tipo, **kw)


# (campo, [(texto, esperado)]); None = nulo (vazio, sentinela ou falha)
CASOS = [
    (
        {
            "tipo": "decimal(18,2)",
            "separador_decimal": ",",
            "remover_prefixo": ("R$",),
        },
        [
            ("R$ 1.234,56", D("1234.56")),
            ("R$1.234,56", D("1234.56")),
            ("  R$   1.234,56  ", D("1234.56")),
            ("1.234,56", D("1234.56")),  # o literal é opcional
            ("-R$ 5,00", D("-5.00")),  # sinal antes do literal
            ("R$ -5,00", D("-5.00")),
            ("+R$ 5,00", D("5.00")),
            ("R$ ,5", D("0.50")),
            ("R$", None),  # só o literal: falha, não nulo
            ("R$ ", None),
            ("R$ R$ 3", None),  # um literal só
            ("r$ 3", None),  # caixa exata
            ("US$ 3", None),
            ("R$ 3 R$", None),  # sufixo não declarado
            ("R$ 1,234", None),  # casas demais para decimal(18,2)
            ("", None),
            ("-", None),
        ],
    ),
    (
        {
            "tipo": "float64",
            "separador_decimal": ",",
            "remover_sufixo": ("%",),
        },
        [
            ("80,0%", 80.0),
            ("80,0 %", 80.0),
            ("80,0", 80.0),
            ("-0,5%", -0.5),
            ("1,5E3%", 1500.0),
            ("%", None),
            ("80,0%%", None),
            ("%80,0", None),
            ("abc%", None),
        ],
    ),
    (
        {
            "tipo": "int64",
            "remover_sufixo": ("KG", "kg", "Kg"),
        },
        [
            ("318 KG", 318),
            ("318kg", 318),
            ("318 Kg", 318),
            ("318 kG", None),  # só os literais declarados, com a caixa exata
            ("318", 318),
            ("1.318.000 KG", 1318000),
            ("KG", None),
            ("3,5 KG", None),  # fração não nula em inteiro
        ],
    ),
    (
        {
            "tipo": "float64",
            "separador_decimal": ".",
            "remover_prefixo": ("R$", "US$", "$"),
            "remover_sufixo": ("m", "m²", "(kg)"),
        },
        [
            ("US$ 1,234.50", 1234.5),
            ("$ 2.5", 2.5),
            ("R$ 2.5 m²", 2.5),
            ("2.5(kg)", 2.5),
            ("2.5 m", 2.5),
            ("18 m", 18.0),
            ("2.5 mm", None),
            ("$$ 2.5", None),
        ],
    ),
    (
        {
            "tipo": "int32",
            "remover_prefixo": ("N.º", "Nº"),
            "sentinelas": ("S/N", "-"),
        },
        [
            ("Nº 12", 12),
            ("N.º12", 12),
            ("12", 12),
            ("S/N", None),
            ("-", None),
            ("Nº", None),
        ],
    ),
    (
        {
            "tipo": "decimal(18,4)",
            "separador_decimal": ",",
            "remover_sufixo": ("%",),
        },
        [("2,99E-2%", D("0.0299")), ("2,99E-2 %", D("0.0299")), ("1,5%", D("1.5000"))],
    ),
    (
        # sem literal declarado, a coluna é a de antes
        {"tipo": "float64", "separador_decimal": ","},
        [("80,0", 80.0), ("80,0%", None), ("R$ 1", None)],
    ),
]


def _id(c) -> str:
    return json.dumps(c[0], default=list, sort_keys=True)


@pytest.mark.parametrize("kw,pares", CASOS, ids=[_id(c) for c in CASOS])
def test_decoracao_duckdb_e_polars(kw, pares) -> None:
    f = _field(**kw)
    entrada = [p[0] for p in pares]
    esperado = [p[1] for p in pares]
    conn = duckdb.connect()
    conn.execute("create table t(i integer, v varchar)")
    conn.executemany("insert into t values (?, ?)", list(enumerate(entrada)))
    expr = lake_tipos.sql_parse(f, lake_tipos.sql_clean(f, "v"))
    got_sql = [
        r[0] for r in conn.execute(f"select {expr} from t order by i").fetchall()
    ]
    got_pl = (
        pl.DataFrame({"v": entrada})
        .select(
            lake_tipos.polars_parse(f, lake_tipos.polars_clean(f, pl.col("v"))).alias(
                "p"
            )
        )["p"]
        .to_list()
    )
    assert got_sql == esperado
    assert got_pl == esperado


# --- definição do contrato --------------------------------------------------------------


def _toml(extra: str, tipo: str = "float64") -> str:
    return (
        '[dataset]\nid = "t"\ncontract_version = 1\n[[coluna]]\n'
        f'nome = "valor"\ntipo = "{tipo}"\n{extra}\n'
    )


def test_decoracao_no_contrato_ida_e_volta() -> None:
    c = DataContract.from_toml(
        _toml('remover_prefixo = ["R$"]\nremover_sufixo = ["%", "KG"]')
    )
    f = c.fields[0]
    assert f.remover_prefixo == ("R$",) and f.remover_sufixo == ("%", "KG")
    again = DataContract.from_toml(c.to_toml())
    assert again.fields[0].remover_prefixo == ("R$",)
    assert again.fields[0].remover_sufixo == ("%", "KG")
    assert again.sha256() == c.sha256()
    # um texto só é uma lista de um literal
    um = DataContract.from_toml(_toml('remover_sufixo = "%"')).fields[0]
    assert um.remover_sufixo == ("%",) and um.remover_prefixo == ()
    for tipo in ("int32", "int64", "decimal(18,2)"):
        DataContract.from_toml(_toml('remover_sufixo = ["%"]', tipo=tipo))


@pytest.mark.parametrize(
    "extra,tipo,msg",
    [
        ('remover_sufixo = ["%"]', "string", "só vale para tipos numéricos"),
        ('remover_prefixo = ["R$"]', "date", "só vale para tipos numéricos"),
        ('remover_prefixo = ["R$"]', "bool", "só vale para tipos numéricos"),
        ('remover_sufixo = [""]', "float64", "literal vazio"),
        ('remover_sufixo = [" %"]', "float64", "espaço nas pontas"),
        ('remover_prefixo = ["R$ "]', "float64", "espaço nas pontas"),
        ('remover_prefixo = ["R$1"]', "float64", "termina em dígito"),
        ('remover_prefixo = ["R$-"]', "float64", "termina em dígito, sinal"),
        ('remover_prefixo = ["R$,"]', "float64", "termina em dígito, sinal"),
        ('remover_sufixo = ["1kg"]', "float64", "começa em dígito"),
        ('remover_sufixo = [".5"]', "float64", "começa em dígito, sinal"),
        ('remover_sufixo = ["-%"]', "float64", "começa em dígito, sinal"),
        ('remover_sufixo = ["%", "%"]', "float64", "repetido"),
        ('remover_sufixo = ["m", "cm"]', "float64", "'m' é sufixo de 'cm'"),
        ('remover_prefixo = ["R", "R$"]', "float64", r"'R' é prefixo de 'R\$'"),
        ('remover_sufixo = ["x\\ty"]', "float64", "caractere de controle"),
        ("remover_sufixo = [1]", "float64", "lista de textos"),
        ("remover_sufixo = 5", "float64", "lista de textos"),
        (
            "remover_sufixo = [" + ", ".join(f'"u{i}"' for i in range(17)) + "]",
            "float64",
            "no máximo 16",
        ),
        (f'remover_sufixo = ["{"x" * 33}"]', "float64", "passa de 32"),
    ],
)
def test_decoracao_invalida(extra: str, tipo: str, msg: str) -> None:
    with pytest.raises(ContratoInvalido, match=msg):
        DataContract.from_toml(_toml(extra, tipo=tipo))


def test_prefixo_que_e_sufixo_de_outro_e_permitido_e_vice_versa() -> None:
    # 'm' é sufixo de 'cm' (erro em remover_sufixo), mas em remover_prefixo não colide
    DataContract.from_toml(_toml('remover_prefixo = ["m", "cm"]'))
    DataContract.from_toml(_toml('remover_sufixo = ["m", "m2"]'))


def test_decoracao_entra_no_sha_so_onde_declarada() -> None:
    base = DataContract.from_toml(_toml(""))
    pre = DataContract.from_toml(_toml('remover_prefixo = ["R$"]'))
    suf = DataContract.from_toml(_toml('remover_sufixo = ["R$"]'))
    suf2 = DataContract.from_toml(_toml('remover_sufixo = ["R$", "%"]'))
    assert len({base.sha256(), pre.sha256(), suf.sha256(), suf2.sha256()}) == 4
    # o hash de um contrato que não declara a decoração é o de antes de ela existir
    esperado = (
        "h1:"
        + hashlib.sha256(
            json.dumps(
                {
                    "id": "t",
                    "colunas_extras": "erro",
                    "max_invalid_frac": 0.001,
                    "colunas": [
                        {
                            "nome": "valor",
                            "nome_na_fonte": [],
                            "tipo": "float64",
                            "formato": None,
                            "sentinelas": [],
                            "verdadeiro": [],
                            "falso": [],
                            "separador_decimal": None,
                            "max_invalid_frac": None,
                            "obrigatoria": False,
                        }
                    ],
                },
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            ).encode()
        ).hexdigest()
    )
    assert base.sha256() == esperado


def test_field_aceita_lista_python() -> None:
    f = Field(
        "c",
        parse_type("float64"),
        tipo="float64",
        remover_sufixo=["%"],  # type: ignore[arg-type]
    )
    assert f.remover_sufixo == ("%",)


# --- escrita nos dois motores -------------------------------------------------------------

CONTRATO = """
[dataset]
id = "teste"
contract_version = 1

[[coluna]]
nome = "valor"
nome_na_fonte = ["Valor"]
tipo = "decimal(18,2)"
separador_decimal = ","
remover_prefixo = ["R$"]
sentinelas = ["-"]

[[coluna]]
nome = "taxa"
nome_na_fonte = ["Taxa"]
tipo = "float64"
separador_decimal = ","
remover_sufixo = ["%"]

[[coluna]]
nome = "peso"
nome_na_fonte = ["Peso"]
tipo = "int64"
remover_sufixo = ["KG", "kg"]
"""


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


def _csv(tmp_path: Path, name: str, text: str) -> Path:
    path = tmp_path / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _footer(path: Path) -> dict[str, str]:
    raw = pq.ParquetFile(path).metadata.metadata
    return {k.decode(): v.decode() for k, v in raw.items()}


BOM = "Valor;Taxa;Peso\nR$ 1.234,56;80,0%;318 KG\nR$ 2,00;12,5 %;7kg\n3,10;0,5;9\n-;;\n"


def test_write_duckdb_e_polars_com_decoracao(tmp_path: Path) -> None:
    contract = DataContract.from_toml(CONTRATO)
    raw = _csv(tmp_path, "a.csv", BOM)
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    outs = [
        _writer(tmp_path / f"l2{i}").write_polars(
            dado, raw, partitions=PARTS, contract=contract
        )
        for i, dado in enumerate((frame, frame.lazy()))
    ]
    td = pq.read_table(d.outputs[0])
    for p in outs:
        tp = pq.read_table(p.outputs[0])
        assert td.to_pylist() == tp.to_pylist()
        assert td.schema == tp.schema
        assert p.cast_nulls == d.cast_nulls == {}
    assert td["valor"].to_pylist() == [D("1234.56"), D("2.00"), D("3.10"), None]
    assert td["taxa"].to_pylist() == [80.0, 12.5, 0.5, None]
    assert td["peso"].to_pylist() == [318, 7, 9, None]
    assert _footer(d.outputs[0])["quantilica.contract.sha256"] == contract.sha256()
    # sem a declaração a mesma fonte não converte (e o contrato tem outro sha256)
    sem = DataContract.from_toml(
        CONTRATO.replace('remover_prefixo = ["R$"]\n', "")
        .replace('remover_sufixo = ["%"]\n', "")
        .replace('remover_sufixo = ["KG", "kg"]\n', "")
    )
    assert sem.sha256() != contract.sha256()
    with pytest.raises(LakeError, match="valor"):
        _writer(tmp_path / "l3").write_duckdb(raw, partitions=PARTS, contract=sem)


def _muitas(ruins: int) -> str:
    bons = "".join("R$ 1,00;80,0%;318 KG\n" for _ in range(2000))
    return (
        "Valor;Taxa;Peso\n"
        + bons
        + "".join("R$ x;80,0%;318 KG\n" for _ in range(ruins))
    )


def test_valor_que_nao_converte_conta_em_cast_nulls(tmp_path: Path) -> None:
    contract = DataContract.from_toml(CONTRATO)
    raw = _csv(tmp_path, "a.csv", _muitas(1))  # 1 em 2001: abaixo de 0,1%
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    assert d.cast_nulls == {"valor": 1}
    assert pq.read_table(d.outputs[0])["valor"].null_count == 1
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    for i, dado in enumerate((frame, frame.lazy())):
        p = _writer(tmp_path / f"l2{i}").write_polars(
            dado, raw, partitions=PARTS, contract=contract
        )
        assert p.cast_nulls == {"valor": 1}
    out = lake_tipos.conform_polars(frame, contract)
    assert out.cast_nulls == {"valor": 1}


def test_so_o_literal_e_falha_e_nao_nulo(tmp_path: Path) -> None:
    contract = DataContract.from_toml(CONTRATO)
    bons = "".join("R$ 1,00;80,0%;318 KG\n" for _ in range(2000))
    raw = _csv(tmp_path, "a.csv", "Valor;Taxa;Peso\n" + bons + "R$;%;KG\n")
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    assert d.cast_nulls == {"valor": 1, "taxa": 1, "peso": 1}
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    out = lake_tipos.conform_polars(frame, contract)
    assert out.cast_nulls == d.cast_nulls


def test_falha_acima_do_limite_derruba_nos_dois_motores(tmp_path: Path) -> None:
    contract = DataContract.from_toml(CONTRATO)
    raw = _csv(tmp_path, "a.csv", _muitas(10))
    with pytest.raises(LakeError) as err:
        _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    assert "valor" in str(err.value) and "10 de 2010" in str(err.value)
    assert "R$ x" in str(err.value)
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    with pytest.raises(LakeError, match="10 de 2010"):
        _writer(tmp_path / "l2").write_polars(
            frame.lazy(), raw, partitions=PARTS, contract=contract
        )
    with pytest.raises(lake_tipos.TiposError, match="valor"):
        lake_tipos.conform_polars(frame, contract)
    frouxo = DataContract.from_toml(
        CONTRATO.replace(
            'remover_prefixo = ["R$"]',
            'remover_prefixo = ["R$"]\nmax_invalid_frac = 0.5',
        )
    )
    res = _writer(tmp_path / "l3").write_duckdb(raw, partitions=PARTS, contract=frouxo)
    assert res.cast_nulls == {"valor": 10}


def test_coluna_ja_numerica_nao_passa_pela_decoracao() -> None:
    contract = DataContract.from_toml(CONTRATO)
    frame = pl.DataFrame(
        {"Valor": [1.5, None], "Taxa": [80.0, 1.0], "Peso": [318, 7]},
    )
    out = lake_tipos.conform_polars(frame, contract)
    assert out.data["valor"].to_list() == [D("1.50"), None]
    assert out.data["taxa"].to_list() == [80.0, 1.0]
    assert out.data["peso"].to_list() == [318, 7]
    assert out.cast_nulls == {}


def test_decimal_com_expoente_e_decoracao_no_conform_polars() -> None:
    f = _field("decimal(18,4)", separador_decimal=",", remover_sufixo=("%",))
    contract = DataContract("t", [replace(f, name="v")], conformado=True)
    frame = pl.DataFrame({"v": ["2,99E-2%", "1,5 %", "7"]})
    for dado in (frame, frame.lazy()):
        out = lake_tipos.conform_polars(dado, contract)
        data = out.data.collect() if isinstance(out.data, pl.LazyFrame) else out.data
        assert data["v"].to_list() == [D("0.0299"), D("1.5"), D("7")]


def test_sentinela_vale_antes_de_tirar_o_literal() -> None:
    f = _field(
        "float64", separador_decimal=",", remover_sufixo=("%",), sentinelas=("0%",)
    )
    clean = pl.DataFrame({"v": ["0%", "1%", " 0% "]}).select(
        lake_tipos.polars_parse(f, lake_tipos.polars_clean(f, pl.col("v"))).alias("p")
    )["p"]
    assert clean.to_list() == [None, 1.0, None]
