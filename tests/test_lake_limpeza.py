# ruff: noqa: E501
"""Limpeza declarativa de texto por coluna (``limpeza``, ``tamanho``)."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import polars as pl
import pyarrow as pa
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


def _field(limpeza: str | None = None, tamanho: int | None = None, **kw) -> Field:
    return Field(
        "c", parse_type("string"), tipo="string", limpeza=limpeza, tamanho=tamanho, **kw
    )


# (texto, esperado) por configuração; None = nulo (vazio, sentinela ou falha)
CASOS = [
    (
        {"limpeza": "aparar"},
        [
            ("NORDESTE       ", "NORDESTE"),
            ("  Sul", "Sul"),
            ("\tX\r\n", "X"),
            ("A  B", "A  B"),
            ("   ", None),
            ("", None),
            ("-", "-"),
        ],
    ),
    (
        {"limpeza": "aparar", "sentinelas": ("-",)},
        [(" - ", None), ("-", None), ("a-", "a-")],
    ),
    (
        {"limpeza": "digitos"},
        [
            ("33.000.167/0001-01", "33000167000101"),
            ("123.456.789-09", "12345678909"),
            (" 12 345-678 ", "12345678"),
            ("0012", "0012"),
            ("abc", None),
            ("-", None),
            ("***.456.789-**", "456789"),
            ("", None),
            ("   ", None),
            ("12.ABC.345/01DE-35", None),  # letra: falha, nunca descartada
            ("12a34", None),
            ("é123", None),
            ("123é", None),
            ("١٢٣", None),  # algarismos não ASCII não são dígitos 0-9
        ],
    ),
    (
        {"limpeza": "digitos", "sentinelas": ("NA",)},
        [("NA", None), ("na", None), ("12", "12")],
    ),
    (
        {"limpeza": "alfanumerico"},
        [
            ("12.ABC.345/01DE-35", "12ABC34501DE35"),
            ("12.abc.345/01de-35", "12ABC34501DE35"),
            ("33.000.167/0001-01", "33000167000101"),
            (" 33 000 167 ", "33000167"),
            ("ab", "AB"),
            ("", None),
            ("   ", None),
            ("-/.", None),
            ("é12", None),
            ("12é", None),
            ("ÁB12", None),
            ("1-2", "12"),
        ],
    ),
    (
        {"limpeza": "alfanumerico", "tamanho": 14},
        [
            ("12.ABC.345/01DE-35", "12ABC34501DE35"),
            ("12.abc.345/01de-35", "12ABC34501DE35"),
            ("33.000.167/0001-01", "33000167000101"),
            ("167000101", "00000167000101"),
            ("12ABC34501DE3", None),  # com letra o comprimento é exato
            ("12ABC34501DE355", None),
            ("NA", None),
            ("123456789012345", None),
            ("", None),
            ("---", None),
        ],
    ),
    (
        {"limpeza": "alfanumerico", "tamanho": 14, "minimo": 11, "sentinelas": ("NA",)},
        [
            ("NA", None),
            ("33000167000101", "33000167000101"),
            ("3000167000101", "03000167000101"),  # 13 dígitos: zero inicial perdido
            ("00167000101", "00000167000101"),  # 11 dígitos
            ("0167000101", None),  # 10 dígitos: menos que o mínimo
            ("12.ABC.345/01DE-35", "12ABC34501DE35"),
            ("12ABC34501DE3", None),
        ],
    ),
    (
        {"limpeza": "digitos", "tamanho": 8, "minimo": 7},
        [
            ("01.001-000", "01001000"),
            ("1001000", "01001000"),  # 7 dígitos
            ("28020", None),  # 5 dígitos não viram CEP
            ("280200", None),
            ("123456789", None),
            ("1.001-000", "01001000"),
        ],
    ),
    (
        {"limpeza": "digitos", "tamanho": 14},
        [
            ("33.000.167/0001-01", "33000167000101"),
            ("167000101", "00000167000101"),
            ("00.000.167/0001-01", "00000167000101"),
            ("33000167000101", "33000167000101"),
            ("133.000.167/0001-01", None),
            ("sem digitos", None),
            ("12.ABC.345/01DE-35", None),
            ("", None),
        ],
    ),
    (
        {"limpeza": "digitos", "tamanho": 8, "sentinelas": ("0",)},
        [("0", None), ("01.001-000", "01001000"), ("1001000", "01001000")],
    ),
    ({}, [("  x  ", "  x  "), ("", None), ("-", "-")]),
]


def _id(c) -> str:
    return json.dumps(c[0], default=list, sort_keys=True)


@pytest.mark.parametrize("kw,pares", CASOS, ids=[_id(c) for c in CASOS])
def test_limpeza_duckdb_e_polars(kw, pares) -> None:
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


def _toml(extra: str, tipo: str = "string") -> str:
    return (
        '[dataset]\nid = "t"\ncontract_version = 1\n[[coluna]]\n'
        f'nome = "cnpj"\ntipo = "{tipo}"\n{extra}\n'
    )


def test_limpeza_no_contrato_ida_e_volta() -> None:
    c = DataContract.from_toml(_toml('limpeza = "digitos"\ntamanho = 14'))
    f = c.fields[0]
    assert f.limpeza == "digitos" and f.tamanho == 14
    again = DataContract.from_toml(c.to_toml())
    assert again.fields[0].limpeza == "digitos" and again.fields[0].tamanho == 14
    assert again.sha256() == c.sha256()
    assert DataContract.from_toml(_toml('limpeza = "aparar"')).fields[0].tamanho is None


@pytest.mark.parametrize(
    "extra,msg",
    [
        ('limpeza = "maiuscula"', "limpeza deve ser"),
        ('limpeza = "aparar"\ntamanho = 3', "tamanho só vale com limpeza"),
        ("tamanho = 3", "tamanho só vale com limpeza"),
        ('limpeza = "digitos"\ntamanho = 0', "tamanho deve ser"),
        ('limpeza = "digitos"\ntamanho = 65', "tamanho deve ser"),
        ('limpeza = "digitos"\ntamanho = 2.5', "tamanho deve ser"),
        ('limpeza = "digitos"\ntamanho = true', "tamanho deve ser"),
        ('limpeza = "alfanumerico"\ntamanho = 0', "tamanho deve ser"),
        ('limpeza = "alfanumerico"\ntamanho = 65', "tamanho deve ser"),
        ('limpeza = "digitos"\nminimo = 3', "minimo só vale com tamanho"),
        ('limpeza = "aparar"\ntamanho = 3\nminimo = 2', "tamanho só vale com limpeza"),
        ("minimo = 2", "minimo só vale com tamanho"),
        ('limpeza = "digitos"\ntamanho = 8\nminimo = 0', "minimo deve ser"),
        ('limpeza = "digitos"\ntamanho = 8\nminimo = 9', "minimo deve ser"),
        ('limpeza = "digitos"\ntamanho = 8\nminimo = 2.5', "minimo deve ser"),
        ('limpeza = "digitos"\ntamanho = 8\nminimo = true', "minimo deve ser"),
    ],
)
def test_limpeza_invalida(extra: str, msg: str) -> None:
    with pytest.raises(ContratoInvalido, match=msg):
        DataContract.from_toml(_toml(extra))


def test_alfanumerico_e_minimo_no_contrato_ida_e_volta() -> None:
    c = DataContract.from_toml(
        _toml('limpeza = "alfanumerico"\ntamanho = 14\nminimo = 11')
    )
    f = c.fields[0]
    assert (f.limpeza, f.tamanho, f.minimo) == ("alfanumerico", 14, 11)
    again = DataContract.from_toml(c.to_toml())
    assert again.fields[0].minimo == 11 and again.sha256() == c.sha256()
    assert DataContract.from_toml(_toml('limpeza = "digitos"')).fields[0].minimo is None


def test_limpeza_so_vale_para_string() -> None:
    with pytest.raises(ContratoInvalido, match="limpeza só vale para colunas string"):
        DataContract.from_toml(_toml('limpeza = "aparar"', tipo="int32"))


def test_limpeza_entra_no_sha_e_contrato_sem_limpeza_nao_muda() -> None:
    base = DataContract.from_toml(_toml(""))
    aparar = DataContract.from_toml(_toml('limpeza = "aparar"'))
    dig = DataContract.from_toml(_toml('limpeza = "digitos"'))
    dig14 = DataContract.from_toml(_toml('limpeza = "digitos"\ntamanho = 14'))
    dig8 = DataContract.from_toml(_toml('limpeza = "digitos"\ntamanho = 8'))
    alnum = DataContract.from_toml(_toml('limpeza = "alfanumerico"'))
    alnum14 = DataContract.from_toml(_toml('limpeza = "alfanumerico"\ntamanho = 14'))
    alnum14m = DataContract.from_toml(
        _toml('limpeza = "alfanumerico"\ntamanho = 14\nminimo = 11')
    )
    dig8m = DataContract.from_toml(
        _toml('limpeza = "digitos"\ntamanho = 8\nminimo = 7')
    )
    assert (
        len(
            {
                base.sha256(),
                aparar.sha256(),
                dig.sha256(),
                dig14.sha256(),
                dig8.sha256(),
                alnum.sha256(),
                alnum14.sha256(),
                alnum14m.sha256(),
                dig8m.sha256(),
            }
        )
        == 9
    )
    # o hash de um contrato que não declara limpeza é o de antes da chave existir
    assert (
        base.sha256()
        == "h1:"
        + __import__("hashlib")
        .sha256(
            json.dumps(
                {
                    "id": "t",
                    "colunas_extras": "erro",
                    "max_invalid_frac": 0.001,
                    "colunas": [
                        {
                            "nome": "cnpj",
                            "nome_na_fonte": [],
                            "tipo": "string",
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
        )
        .hexdigest()
    )


# --- escrita ------------------------------------------------------------------------


CONTRATO = """
[dataset]
id = "teste"
contract_version = 1

[[coluna]]
nome = "cnpj"
nome_na_fonte = ["CNPJ_Fundo"]
tipo = "string"
limpeza = "digitos"
tamanho = 14

[[coluna]]
nome = "nome_regiao"
nome_na_fonte = ["REGIAO"]
tipo = "string"
limpeza = "aparar"

[[coluna]]
nome = "quantidade"
nome_na_fonte = ["Qtd"]
tipo = "int32"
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


CAB = "CNPJ_Fundo;REGIAO;Qtd\n"
BOM = CAB + "33.000.167/0001-01;NORDESTE       ;1\n" + "167000101;  SUL;2\n" + ";;3\n"


def test_write_duckdb_e_polars_aplicam_a_limpeza(tmp_path: Path) -> None:
    contract = DataContract.from_toml(CONTRATO)
    raw = _csv(tmp_path, "a.csv", BOM)
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    p = _writer(tmp_path / "l2").write_polars(
        frame, raw, partitions=PARTS, contract=contract
    )
    td, tp = pq.read_table(d.outputs[0]), pq.read_table(p.outputs[0])
    assert td.to_pylist() == tp.to_pylist()
    assert td["cnpj"].to_pylist() == ["33000167000101", "00000167000101", None]
    assert td["nome_regiao"].to_pylist() == ["NORDESTE", "SUL", None]
    assert td.schema.field("cnpj").type == pa.string()
    assert d.cast_nulls == {} and p.cast_nulls == {}
    assert _footer(d.outputs[0])["quantilica.contract.sha256"] == contract.sha256()
    # um contrato sem limpeza grava o texto como veio (e tem outro sha256)
    sem = DataContract.from_toml(
        CONTRATO.replace('limpeza = "digitos"\ntamanho = 14', "").replace(
            'limpeza = "aparar"', ""
        )
    )
    s = _writer(tmp_path / "l3").write_duckdb(raw, partitions=PARTS, contract=sem)
    t = pq.read_table(s.outputs[0])
    assert t["cnpj"].to_pylist()[0] == "33.000.167/0001-01"
    assert t["nome_regiao"].to_pylist()[0] == "NORDESTE       "
    assert _footer(s.outputs[0])["quantilica.contract.sha256"] != contract.sha256()


def _muitas(ruins: int) -> str:
    bons = "".join("33.000.167/0001-01;X;1\n" for _ in range(2000))
    return CAB + bons + "".join("1233.000.167/0001-01;X;1\n" for _ in range(ruins))


def test_falha_de_tamanho_conta_como_cast_nulls(tmp_path: Path) -> None:
    contract = DataContract.from_toml(CONTRATO)
    raw = _csv(tmp_path, "a.csv", _muitas(1))  # 1 em 2001: abaixo de 0,1%
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    assert d.cast_nulls == {"cnpj": 1}
    assert json.loads(_footer(d.outputs[0])["quantilica.cast_nulls"]) == {"cnpj": 1}
    assert pq.read_table(d.outputs[0])["cnpj"].null_count == 1
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    for dado in (frame, frame.lazy()):
        p = _writer(tmp_path / f"l2{type(dado).__name__}").write_polars(
            dado, raw, partitions=PARTS, contract=contract
        )
        assert p.cast_nulls == {"cnpj": 1}


def test_falha_de_tamanho_acima_do_limite_derruba(tmp_path: Path) -> None:
    contract = DataContract.from_toml(CONTRATO)
    raw = _csv(tmp_path, "a.csv", _muitas(10))
    with pytest.raises(LakeError) as err:
        _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    assert "cnpj" in str(err.value) and "10 de 2010" in str(err.value)
    assert "1233.000.167/0001-01" in str(err.value)
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    with pytest.raises(LakeError, match="10 de 2010"):
        _writer(tmp_path / "l2").write_polars(
            frame.lazy(), raw, partitions=PARTS, contract=contract
        )
    with pytest.raises(lake_tipos.TiposError, match="cnpj"):
        lake_tipos.conform_polars(frame, contract)
    # limite por coluna
    frouxo = DataContract.from_toml(
        CONTRATO.replace("tamanho = 14", "tamanho = 14\nmax_invalid_frac = 0.5")
    )
    res = _writer(tmp_path / "l3").write_duckdb(raw, partitions=PARTS, contract=frouxo)
    assert res.cast_nulls == {"cnpj": 10}


def test_coluna_ja_tipada_passa_pela_limpeza_como_texto() -> None:
    contract = DataContract.from_toml(CONTRATO)
    frame = pl.DataFrame(
        {"CNPJ_Fundo": [167000101, None], "REGIAO": ["a ", " b"], "Qtd": [1, 2]}
    )
    out = lake_tipos.conform_polars(frame, contract)
    assert out.data["cnpj"].to_list() == ["00000167000101", None]
    assert out.data["nome_regiao"].to_list() == ["a", "b"]
    # um float não é texto de código: continua sendo falha
    flt = pl.DataFrame({"CNPJ_Fundo": [1.0] * 5, "REGIAO": ["a"] * 5, "Qtd": [1] * 5})
    with pytest.raises(lake_tipos.TiposError, match="cnpj"):
        lake_tipos.conform_polars(flt, contract)


# --- casamento: o nome da coluna é sinônimo só dela; o sinônimo declarado de outra vence ---


def _contrato_cnpj(ordem: str = "cnpj_primeiro") -> DataContract:
    cnpj = (
        '[[coluna]]\nnome = "cnpj"\nnome_na_fonte = ["CNPJ_FUNDO"]\ntipo = "string"\n'
    )
    basico = (
        '[[coluna]]\nnome = "cnpj_basico"\nnome_na_fonte = ["CNPJ", "CNPJ_BASICO"]\n'
        'tipo = "string"\n'
    )
    cols = cnpj + basico if ordem == "cnpj_primeiro" else basico + cnpj
    return DataContract.from_toml('[dataset]\nid = "t"\ncontract_version = 1\n' + cols)


@pytest.mark.parametrize("ordem", ["cnpj_primeiro", "cnpj_depois"])
def test_sinonimo_declarado_de_outra_coluna_vence_o_nome_da_coluna(ordem: str) -> None:
    c = _contrato_cnpj(ordem)  # o nome 'cnpj' também é o sinônimo 'CNPJ' de cnpj_basico
    m = lake_tipos.match_columns(c, ["CNPJ", "CNPJ_FUNDO"])
    por_coluna = {f.name: s for s, f in m.pairs}
    assert por_coluna == {"cnpj": "CNPJ_FUNDO", "cnpj_basico": "CNPJ"}
    assert m.missing == [] and m.extras == []
    # o nome da coluna, sozinho, ainda casa com ela quando ninguém o declara
    so_nome = lake_tipos.match_columns(c, ["cnpj_basico"])
    assert {f.name: s for s, f in so_nome.pairs}["cnpj_basico"] == "cnpj_basico"


def test_nome_da_coluna_casa_com_ela_quando_nao_ha_sinonimo_de_outra() -> None:
    c = DataContract.from_toml(
        '[dataset]\nid = "t"\n[[coluna]]\nnome = "cnpj"\ntipo = "string"\n'
        '[[coluna]]\nnome = "cnpj_basico"\nnome_na_fonte = ["BASICO"]\ntipo = "string"\n'
    )
    m = lake_tipos.match_columns(c, ["CNPJ", "basico"])
    assert {f.name: s for s, f in m.pairs} == {"cnpj": "CNPJ", "cnpj_basico": "basico"}


def test_dois_nomes_na_fonte_iguais_ou_dois_nomes_iguais_seguem_em_conflito() -> None:
    base = '[dataset]\nid = "t"\n'
    declarados = (
        base
        + '[[coluna]]\nnome = "a"\nnome_na_fonte = ["CNPJ"]\ntipo = "string"\n'
        + '[[coluna]]\nnome = "b"\nnome_na_fonte = ["cnpj"]\ntipo = "string"\n'
    )
    with pytest.raises(ContratoInvalido, match="também casa"):
        DataContract.from_toml(declarados)
    proprios = (
        base
        + '[[coluna]]\nnome = "a_b"\ntipo = "string"\n'
        + '[[coluna]]\nnome = "ab"\ntipo = "string"\n'
    )
    with pytest.raises(ContratoInvalido, match="também casa"):
        DataContract.from_toml(proprios)


def test_casamento_com_sinonimo_declarado_na_escrita(tmp_path: Path) -> None:
    contract = _contrato_cnpj()
    raw = _csv(tmp_path, "a.csv", "CNPJ;CNPJ_FUNDO\n33000167;33000167000101\n")
    res = _writer(tmp_path / "l").write_duckdb(raw, partitions=PARTS, contract=contract)
    row = pq.read_table(res.outputs[0]).select(["cnpj", "cnpj_basico"]).to_pylist()[0]
    assert row == {"cnpj": "33000167000101", "cnpj_basico": "33000167"}
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    out = lake_tipos.conform_polars(frame, contract)
    assert out.data.row(0, named=True) == row


# --- a máscara de um CNPJ com letras e o mínimo de um código ------------------------------


CONTRATO_ALFA = """
[dataset]
id = "teste"
contract_version = 1
max_invalid_frac = 1

[[coluna]]
nome = "cnpj"
nome_na_fonte = ["CNPJ"]
tipo = "string"
limpeza = "alfanumerico"
tamanho = 14
minimo = 11

[[coluna]]
nome = "cpf"
nome_na_fonte = ["CPF"]
tipo = "string"
limpeza = "digitos"
tamanho = 11
"""

LINHAS_ALFA = [
    ("33.000.167/0001-01", "123.456.789-09"),
    ("12.ABC.345/01DE-35", "123.456.789-0A"),
    ("12.abc.345/01de-35", "12345678909"),
    ("0167000101", "12345"),
    ("", ""),
]
ESPERADO_CNPJ = ["33000167000101", "12ABC34501DE35", "12ABC34501DE35", None, None]
ESPERADO_CPF = ["12345678909", None, "12345678909", "00000012345", None]


def test_cnpj_alfanumerico_nos_tres_caminhos(tmp_path: Path) -> None:
    contract = DataContract.from_toml(CONTRATO_ALFA)
    texto = "CNPJ;CPF\n" + "".join(f"{a};{b}\n" for a, b in LINHAS_ALFA)
    raw = _csv(tmp_path, "a.csv", texto)
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contract)
    td = pq.read_table(d.outputs[0])
    assert td["cnpj"].to_pylist() == ESPERADO_CNPJ
    assert td["cpf"].to_pylist() == ESPERADO_CPF
    assert d.cast_nulls == {"cnpj": 1, "cpf": 1}  # o vazio não é falha
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    for dado in (frame, frame.lazy()):
        out = lake_tipos.conform_polars(dado, contract)
        got = out.data.lazy().collect()
        assert got["cnpj"].to_list() == ESPERADO_CNPJ
        assert got["cpf"].to_list() == ESPERADO_CPF
        assert out.cast_nulls == {"cnpj": 1, "cpf": 1}
    p = _writer(tmp_path / "l2").write_polars(
        frame.lazy(), raw, partitions=PARTS, contract=contract
    )
    assert pq.read_table(p.outputs[0]).to_pylist() == td.to_pylist()
    assert p.cast_nulls == {"cnpj": 1, "cpf": 1}


def test_float_continua_falhando_com_alfanumerico() -> None:
    contract = DataContract.from_toml(
        CONTRATO_ALFA.replace("= 1\n\n[[", "= 0.001\n\n[[", 1)
    )
    flt = pl.DataFrame({"CNPJ": [1.0] * 5, "CPF": ["1"] * 5})
    with pytest.raises(lake_tipos.TiposError, match="cnpj"):
        lake_tipos.conform_polars(flt, contract)
    inteiro = pl.DataFrame({"CNPJ": [33000167000101, None], "CPF": ["1", "2"]})
    out = lake_tipos.conform_polars(inteiro, contract)
    assert out.data["cnpj"].to_list() == ["33000167000101", None]


def test_conform_polars_mantem_as_linhas_com_so_um_float_para_string() -> None:
    # a única coluna da fonte que casa é um float indo para ``string``: o resultado
    # não encolhe para uma linha (o valor era um literal sem o comprimento do quadro)
    c = DataContract.from_toml(
        '[dataset]\nid = "t"\nmax_invalid_frac = 1\n'
        '[[coluna]]\nnome = "codigo"\nnome_na_fonte = ["X"]\ntipo = "string"\n'
        '[[coluna]]\nnome = "outra"\ntipo = "int32"\n'
    )
    frame = pl.DataFrame({"X": [1.0, None, 2.0]})
    for dado in (frame, frame.lazy()):
        out = lake_tipos.conform_polars(dado, c)
        got = out.data.lazy().collect()
        assert got.height == 3
        assert got["codigo"].to_list() == [None, None, None]
        assert "outra" not in got.columns
        assert out.missing == ["outra"]
        assert out.cast_nulls == {"codigo": 2}
    so_float = DataContract.from_toml(
        '[dataset]\nid = "t"\nmax_invalid_frac = 1\n'
        '[[coluna]]\nnome = "codigo"\nnome_na_fonte = ["X"]\ntipo = "string"\n'
    )
    got = lake_tipos.conform_polars(frame, so_float).data
    assert got.height == 3
