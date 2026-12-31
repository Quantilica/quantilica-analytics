"""Domínios, derivadas, faixa plausível de data e formatos novos de data.

* ``dominio*``, ``derivada*`` são documentação: não entram no ``sha256``;
  ``data_minima``/``data_maxima`` entram.
* A faixa plausível anula o valor fora dela e o conta como falha de conversão, nos
  dois motores (DuckDB e Polars) e no caminho do dado já tipado.
* ``max_invalid_frac = 1.0`` nunca recusa arquivo.
* Formatos de data: ``aammdd``, ``aamm``, ``ddmaaaa``, ``mdy`` (e os que já existiam).
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import LakeWriter
from quantilica.analytics.schema import (
    ContratoInvalido,
    DataContract,
    Field,
    parse_type,
)

D = dt.date

BASE = """[dataset]
id = "g"
contract_version = 1
[[coluna]]
nome = "d"
nome_na_fonte = ["D"]
tipo = "date"
formato = "dmy"
descricao = "x"
{extra}
[[coluna]]
nome = "n"
tipo = "int64"
"""


def _c(extra: str = "") -> DataContract:
    return DataContract.from_toml(BASE.format(extra=extra))


def _invalido(extra: str, msg: str, base: str = BASE) -> None:
    with pytest.raises(ContratoInvalido, match=msg):
        DataContract.from_toml(base.format(extra=extra))


# --- assinatura ---


def test_sha_de_contrato_sem_chaves_novas_e_o_de_antes() -> None:
    # valor calculado pela versão anterior (0.26.0) deste mesmo contrato
    assert _c().sha256() == (
        "h1:806409a55c2e0a7f3b18b42d63ef1e37a8aa9b7383ab9b772a1348c45c50b348"
    )


def test_dominio_e_derivada_nao_mudam_o_sha() -> None:
    base = _c().sha256()
    doc = _c(
        'dominio = "sim/causas"\ndominio_posicao = 2\ndominio_tamanho = 3\n'
        'dominios_agrupamento = ["sim/capitulos", "sim/grupos"]\n'
        'derivada = true\nderivada_de = ["DTOBITO", "HORAOBITO"]'
    )
    assert doc.sha256() == base
    assert _c('dominio = "sim/outra"').sha256() == base


def test_data_minima_e_maxima_mudam_o_sha() -> None:
    base = _c().sha256()
    minima = _c('data_minima = "1900-01-01"').sha256()
    assert minima != base
    assert _c('data_minima = "1950-01-01"').sha256() != minima
    maxima = _c('data_maxima = "2100-12-31"').sha256()
    assert maxima not in (base, minima)
    assert _c('data_maxima = "geracao"').sha256() not in (base, maxima)


def test_com_geracao_mantem_o_sha_e_fixa_o_limite() -> None:
    c = _c('data_maxima = "geracao"')
    r = c.com_geracao(D(2024, 5, 17))
    assert r.sha256() == c.sha256()
    assert r.fields[0].data_maxima == "2024-05-17"
    assert r.to_toml() == c.to_toml()
    assert c.com_geracao(None) is c
    assert _c().com_geracao(D(2024, 5, 17)).fields[0].data_maxima is None


def test_ida_e_volta_do_toml_com_as_chaves_novas() -> None:
    c = _c(
        'dominio = "sim/causas"\ndominio_posicao = 1\ndominio_tamanho = 2\n'
        'dominios_agrupamento = ["sim/capitulos"]\n'
        'derivada = true\nderivada_de = ["A", "B"]\n'
        'data_minima = 1900-01-01\ndata_maxima = "geracao"'  # data nativa do TOML
    )
    f = c.fields[0]
    assert f.data_minima == "1900-01-01" and f.data_maxima == "geracao"
    assert f.dominio == "sim/causas" and (f.dominio_posicao, f.dominio_tamanho) == (
        1,
        2,
    )
    assert f.dominios_agrupamento == ("sim/capitulos",)
    assert f.derivada and f.derivada_de == ("A", "B")
    c2 = DataContract.from_toml(c.to_toml())
    assert c2 == c and c2.to_toml() == c.to_toml() and c2.sha256() == c.sha256()


# --- validação ---


@pytest.mark.parametrize(
    ("extra", "msg"),
    [
        ('dominio = "sem-barra"', "dominio deve ser"),
        ('dominio = "a/b/c"', "dominio deve ser"),
        ('dominio = "Sim/Causas"', "dominio deve ser"),
        ("dominio = 3", "dominio deve ser"),
        ("dominio_posicao = 1", "só vale com dominio"),
        ('dominio = "a/b"\ndominio_posicao = 0', "inteiro >= 1"),
        ('dominio = "a/b"\ndominio_tamanho = -2', "inteiro >= 1"),
        ('dominio = "a/b"\ndominio_posicao = true', "inteiro >= 1"),
        ('dominios_agrupamento = ["x"]', "dominios_agrupamento deve ser"),
        ("derivada = true", "derivada = true exige derivada_de"),
        ("derivada = true\nderivada_de = []", "exige derivada_de"),
        ('data_minima = "01/01/1900"', "data ISO"),
        ('data_minima = "1900-02-30"', "data ISO"),
        ('data_minima = "geracao"', "data ISO"),
        ('data_maxima = "hoje"', "data ISO"),
        ('data_minima = "2000-01-02"\ndata_maxima = "2000-01-01"', "posterior"),
    ],
)
def test_validacao_em_portugues(extra: str, msg: str) -> None:
    _invalido(extra, msg)


def test_chaves_de_data_so_em_coluna_temporal() -> None:
    base = BASE.replace('tipo = "date"\nformato = "dmy"', 'tipo = "int64"')
    _invalido('data_minima = "1900-01-01"', "só valem em coluna date", base)
    _invalido('data_maxima = "geracao"', "só valem em coluna date", base)
    ok = BASE.replace(
        'tipo = "date"\nformato = "dmy"', 'tipo = "timestamp"\nformato = "iso"'
    )
    DataContract.from_toml(ok.format(extra='data_minima = "1900-01-01"'))


def test_data_minima_igual_a_maxima_vale() -> None:
    _c('data_minima = "2000-01-01"\ndata_maxima = "2000-01-01"')


# --- formatos de data ---


def _field(tipo: str, **kw: Any) -> Field:
    return Field("c", parse_type(tipo), tipo=tipo, **kw)


def _por_motor(f: Field, entrada: list[str]) -> tuple[list[Any], list[Any]]:
    conn = duckdb.connect()
    conn.execute("create table t(i integer, v varchar)")
    conn.executemany("insert into t values (?, ?)", list(enumerate(entrada)))
    expr = lake_tipos.sql_parse(f, lake_tipos.sql_clean(f, "v"))
    if f.tipo == "timestamp_utc":
        expr = f"timezone('UTC', {expr})"
    sql = [r[0] for r in conn.execute(f"select {expr} from t order by i").fetchall()]
    if f.tipo == "timestamp_utc":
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


FORMATOS = [
    pytest.param(
        {"formato": "aammdd", "pivo_ano": 50},
        [
            ("240131", D(2024, 1, 31)),
            ("490101", D(2049, 1, 1)),  # abaixo do pivô: 20aa
            ("500101", D(1950, 1, 1)),  # a partir do pivô: 19aa
            ("991231", D(1999, 12, 31)),
            ("000229", D(2000, 2, 29)),  # bissexto
            ("230229", None),  # 2023 não é bissexto
            ("241301", None),  # mês 13
            ("240132", None),
            ("24013", None),  # cinco dígitos
            ("2401311", None),  # sete dígitos
            ("24-01-31", None),
        ],
        id="aammdd",
    ),
    pytest.param(
        {"formato": "aammdd", "pivo_ano": 30},
        [("290101", D(2029, 1, 1)), ("300101", D(1930, 1, 1))],
        id="aammdd-pivo-30",
    ),
    pytest.param(
        {"formato": "aamm", "pivo_ano": 50},
        [
            ("2401", D(2024, 1, 1)),
            ("9912", D(1999, 12, 1)),
            ("4912", D(2049, 12, 1)),
            ("5001", D(1950, 1, 1)),
            ("2413", None),
            ("2400", None),
            ("240", None),
            ("202401", None),  # seis dígitos é AAAAMM, outro formato
        ],
        id="aamm",
    ),
    pytest.param(
        {"formato": "dmy2", "pivo_ano": 50},
        [
            ("31/01/24", D(2024, 1, 31)),
            ("1/9/14", D(2014, 9, 1)),
            ("31/01/99", D(1999, 1, 31)),
            ("31/02/24", None),
        ],
        id="dd/mm/aa",
    ),
    pytest.param(
        {"formato": "dmy"},
        [
            ("1/9/2014", D(2014, 9, 1)),  # dia e mês sem zero
            ("01/9/2014", D(2014, 9, 1)),
            ("1/09/2014", D(2014, 9, 1)),
            ("10/9/2014", D(2014, 9, 10)),
            ("31/2/2014", None),
        ],
        id="d/m/aaaa",
    ),
    pytest.param(
        {"formato": "dmmaaaa"},
        [("1092014", D(2014, 9, 1)), ("9112020", D(2020, 11, 9)), ("1092114", None)],
        id="dmaaaa-7-digitos",
    ),
    pytest.param(
        {"formato": "ddmaaaa"},
        [
            ("1092014", D(2014, 9, 10)),  # a outra leitura dos mesmos sete dígitos
            ("3112019", D(2019, 1, 31)),
            ("0592020", D(2020, 9, 5)),
            ("3122020", None),  # 31/2
            ("1092114", None),  # ano fora de 19xx/20xx
            ("10092014", None),
        ],
        id="ddmaaaa",
    ),
    pytest.param(
        {"formato": "mdy"},
        [
            ("9/21/2014", D(2014, 9, 21)),
            ("12/31/2014", D(2014, 12, 31)),
            ("09-01-2014", D(2014, 9, 1)),
            ("1/9/2014", D(2014, 1, 9)),  # mês primeiro
            ("31/12/2014", None),  # mês 31
            ("13/1/2014", None),
            ("9/21/14", None),  # ano de dois dígitos: outro formato
        ],
        id="mes-dia-ano",
    ),
]


@pytest.mark.parametrize(("kw", "pares"), FORMATOS)
def test_formatos_de_data_nos_dois_motores(kw: dict[str, Any], pares: list) -> None:
    _confere(_field("date", **kw), pares)


def test_formatos_novos_na_validacao() -> None:
    for fmt in ("aammdd", "aamm"):
        _invalido("", "pivo_ano", BASE.replace('formato = "dmy"', f'formato = "{fmt}"'))
        DataContract.from_toml(
            BASE.format(extra="pivo_ano = 50").replace(
                'formato = "dmy"', f'formato = "{fmt}"'
            )
        )
    for fmt in ("ddmaaaa", "mdy"):
        DataContract.from_toml(
            BASE.format(extra="").replace('formato = "dmy"', f'formato = "{fmt}"')
        )
        _invalido(
            "pivo_ano = 50", "pivo_ano só vale", BASE.replace('"dmy"', f'"{fmt}"')
        )


# --- faixa plausível ---


def test_faixa_nos_dois_motores_inclusiva_nos_extremos() -> None:
    f = _field(
        "date", formato="ymd", data_minima="2000-01-01", data_maxima="2020-12-31"
    )
    _confere(
        f,
        [
            ("2000-01-01", D(2000, 1, 1)),
            ("2020-12-31", D(2020, 12, 31)),
            ("1999-12-31", None),
            ("2021-01-01", None),
            ("9000-01-01", None),
            ("1899-12-30", None),
            ("2010-06-15", D(2010, 6, 15)),
            ("lixo", None),
        ],
    )


def test_faixa_so_com_um_limite_e_geracao_sem_data() -> None:
    so_min = _field("date", formato="ymd", data_minima="1900-01-01")
    _confere(so_min, [("1899-12-30", None), ("9000-01-01", D(9000, 1, 1))])
    so_max = _field("date", formato="ymd", data_maxima="2020-12-31")
    _confere(so_max, [("1000-01-01", D(1000, 1, 1)), ("2021-01-01", None)])
    ger = _field("date", formato="ymd", data_maxima="geracao")  # sem data: sem limite
    _confere(ger, [("9000-01-01", D(9000, 1, 1))])
    ger_c = _field("date", formato="ymd", data_maxima="2024-05-17")
    _confere(ger_c, [("2024-05-17", D(2024, 5, 17)), ("2024-05-18", None)])


@pytest.mark.parametrize("tipo", ["timestamp", "timestamp_utc"])
def test_faixa_em_instante(tipo: str) -> None:
    utc = dt.UTC if tipo == "timestamp_utc" else None
    f = _field(tipo, formato="iso", data_minima="2000-01-01", data_maxima="2020-12-31")
    _confere(
        f,
        [
            ("2020-12-31T23:59:59", dt.datetime(2020, 12, 31, 23, 59, 59, tzinfo=utc)),
            ("2021-01-01T00:00:00", None),
            ("1999-12-31T23:59:59", None),
            ("2000-01-01T00:00:00", dt.datetime(2000, 1, 1, tzinfo=utc)),
        ],
    )


def test_faixa_por_formato_antes_do_coalesce_lista_ambigua() -> None:
    # 13/02/2020 e 02/13/2020: o primeiro formato que reconhece o texto e o lê fora da
    # faixa não encerra a lista; o seguinte ainda é tentado.
    f = _field(
        "date",
        formato=["dmy", "mdy"],
        data_minima="2000-01-01",
        data_maxima="2020-12-31",
    )
    _confere(
        f,
        [
            ("02/13/2020", D(2020, 2, 13)),  # dmy: mês 13, inválido; mdy lê
            ("01/02/2025", None),  # dmy fora da faixa e mdy também
            ("01/02/1999", None),
            ("05/06/2010", D(2010, 6, 5)),  # o primeiro que vale decide
        ],
    )
    # o primeiro formato lê uma data válida fora da faixa; só o segundo cai nela
    g = _field("date", formato=["dmy", "mdy"], data_maxima="2020-12-31")
    _confere(g, [("1/2/2020", D(2020, 2, 1))])
    h = _field("date", formato=["ymd", "ddmmaaaa"], data_minima="1950-01-01")
    _confere(
        h,
        [
            ("2020-01-02", D(2020, 1, 2)),
            ("1940-01-02", None),
            ("02012020", D(2020, 1, 2)),
        ],
    )
    # ymd8 lê 19401231 como 1940 (fora); ddmmaaaa: dia 19, mês 40, inválido
    _confere(h, [("19401231", None)])
    # o primeiro lê fora da faixa e o segundo, o mesmo texto, dentro
    i = _field(
        "date",
        formato=["ymd", "ddmmaaaa"],
        data_minima="1000-01-01",
        data_maxima="2100-12-31",
    )
    _confere(i, [("20121999", D(1999, 12, 20))])  # ymd8: 2012-19-99 inválido
    j = _field("date", formato=["ymd", "ddmmaaaa"], data_maxima="2012-12-31")
    _confere(j, [("20121999", D(1999, 12, 20)), ("10122012", D(2012, 12, 10))])
    k = _field("date", formato=["ymd", "ddmmaaaa"], data_minima="2000-01-01")
    # 20101999: ymd8 = 2010-19-99 inválido; ddmmaaaa = dia 20, mês 10, 1999: fora
    _confere(k, [("20101999", None), ("20102001", D(2001, 10, 20))])


def test_faixa_por_formato_em_instante() -> None:
    f = _field(
        "timestamp",
        formato=["iso", "dmy_hms"],
        data_minima="2000-01-01",
        data_maxima="2020-12-31",
    )
    _confere(
        f,
        [
            ("2021-01-01 10:00:00", None),
            ("31/12/2020 10:00:00", dt.datetime(2020, 12, 31, 10)),
            ("2020-06-01 10:00:00", dt.datetime(2020, 6, 1, 10)),
        ],
    )


def test_faixa_na_conversao_direta_de_coluna_ja_tipada() -> None:
    c = DataContract.from_toml(
        TOML_FAIXA.format(
            frac=1.0, extra='data_minima = "2000-01-01"\ndata_maxima = "2020-12-31"'
        )
    )
    quadro = pl.DataFrame(
        {"d": [D(2010, 1, 1), D(1999, 1, 1), D(9000, 1, 1), None], "n": [1, 2, 3, 4]}
    )
    r = lake_tipos.conform_polars(quadro, c)
    assert r.data["d"].to_list() == [D(2010, 1, 1), None, None, None]
    assert r.cast_nulls == {"d": 2}


# --- ponta a ponta nos dois escritores ---

PARTS = {"ano": "2024"}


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


def _csv(tmp_path: Path, valores: list[str]) -> Path:
    raw = tmp_path / "raw" / "a.csv"
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_text("D;N\n" + "".join(f"{v};1\n" for v in valores), encoding="utf-8")
    return raw


def _escreve(tmp_path: Path, motor: str, contract: DataContract, raw: Path) -> Any:
    w = _writer(tmp_path / motor)
    if motor == "duckdb":
        return w.write_duckdb(raw, partitions=PARTS, contract=contract)
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    return w.write_polars(frame, raw, partitions=PARTS, contract=contract)


TOML_FAIXA = """[dataset]
id = "g"
contract_version = 1
max_invalid_frac = {frac}
[[coluna]]
nome = "d"
nome_na_fonte = ["D"]
tipo = "date"
formato = "dmy"
{extra}
[[coluna]]
nome = "n"
tipo = "int64"
"""


@pytest.mark.parametrize("motor", ["duckdb", "polars"])
def test_faixa_vira_nulo_e_conta_em_cast_nulls(tmp_path: Path, motor: str) -> None:
    contract = DataContract.from_toml(
        TOML_FAIXA.format(
            frac=0.5, extra='data_minima = "1900-01-01"\ndata_maxima = "2030-12-31"'
        )
    )
    raw = _csv(tmp_path, ["01/02/2020", "31/12/1899", "01/01/9000", "15/03/2021"])
    res = _escreve(tmp_path, motor, contract, raw)
    assert res.cast_nulls == {"d": 2}
    tabela = pq.read_table(res.outputs[0])
    assert tabela["d"].to_pylist() == [D(2020, 2, 1), None, None, D(2021, 3, 15)]


@pytest.mark.parametrize("motor", ["duckdb", "polars"])
def test_faixa_acima_do_limite_recusa_e_diz_fora_da_faixa(
    tmp_path: Path, motor: str
) -> None:
    contract = DataContract.from_toml(
        TOML_FAIXA.format(frac=0.1, extra='data_maxima = "2030-12-31"')
    )
    raw = _csv(tmp_path, ["01/02/2020", "01/01/9000", "01/01/9001", "01/01/9002"])
    with pytest.raises(Exception, match="fora da faixa"):
        _escreve(tmp_path, motor, contract, raw)


@pytest.mark.parametrize("motor", ["duckdb", "polars"])
def test_geracao_informada_pelo_conversor(tmp_path: Path, motor: str) -> None:
    c = DataContract.from_toml(
        TOML_FAIXA.format(frac=1.0, extra='data_maxima = "geracao"')
    )
    raw = _csv(tmp_path, ["01/02/2020", "18/05/2024", "17/05/2024"])
    sem = _escreve(tmp_path, motor, c, raw)  # sem data de geração: sem limite
    assert sem.cast_nulls == {}
    com = _escreve(tmp_path / "g", motor, c.com_geracao(D(2024, 5, 17)), raw)
    assert com.cast_nulls == {"d": 1}
    assert pq.read_table(com.outputs[0])["d"].to_pylist() == [
        D(2020, 2, 1),
        None,
        D(2024, 5, 17),
    ]


# --- max_invalid_frac = 1.0 nunca recusa ---


@pytest.mark.parametrize("motor", ["duckdb", "polars"])
@pytest.mark.parametrize("obrigatoria", [False, True])
def test_max_invalid_frac_um_nunca_recusa_coluna_toda_invalida(
    tmp_path: Path, motor: str, obrigatoria: bool
) -> None:
    extra = "obrigatoria = true" if obrigatoria else ""
    contract = DataContract.from_toml(TOML_FAIXA.format(frac=1.0, extra=extra))
    raw = _csv(tmp_path, ["xx", "99/99/9999", "lixo", "31/02/2020"] * 50)
    res = _escreve(tmp_path, motor, contract, raw)
    assert res.cast_nulls == {"d": 200}
    tabela = pq.read_table(res.outputs[0])
    assert tabela.num_rows == 200 and tabela["d"].null_count == 200
    assert tabela["n"].to_pylist() == [1] * 200


def test_max_invalid_frac_um_na_coluna_e_na_conversao_direta() -> None:
    c = DataContract.from_toml(TOML_FAIXA.format(frac=1.0, extra="obrigatoria = true"))
    quadro = pl.DataFrame({"D": ["lixo"] * 10, "N": ["1"] * 10})
    r = lake_tipos.conform_polars(quadro, c)
    assert r.cast_nulls == {"d": 10} and r.data["d"].null_count() == 10
    # um contrato com o padrão (0,1%) recusa a mesma coluna
    c0 = DataContract.from_toml(
        TOML_FAIXA.format(frac=0.001, extra="obrigatoria = true")
    )
    with pytest.raises(lake_tipos.TiposError):
        lake_tipos.conform_polars(quadro, c0)


def test_obrigatoria_recusa_so_coluna_ausente_mesmo_com_frac_um() -> None:
    c = DataContract.from_toml(TOML_FAIXA.format(frac=1.0, extra="obrigatoria = true"))
    with pytest.raises(lake_tipos.TiposError, match="exige as colunas"):
        lake_tipos.conform_polars(pl.DataFrame({"N": ["1"]}), c)


# --- retrocompatibilidade com os contratos reais ---


def test_contratos_do_datasus_continuam_validos_e_com_ida_e_volta_estavel() -> None:
    # ao lado deste repositório, também quando ele é um worktree
    relativo = Path("datasus-fetcher", "src", "datasus_fetcher", "contratos")
    pastas = (pai / relativo for pai in Path(__file__).resolve().parents)
    pasta = next((p for p in pastas if p.is_dir()), None)
    arquivos = sorted(pasta.glob("*.toml")) if pasta else []
    if not arquivos:
        pytest.skip("datasus-fetcher não está ao lado deste repositório")
    for arq in arquivos:
        c = DataContract.from_toml(arq)
        c2 = DataContract.from_toml(c.to_toml())
        assert c2.sha256() == c.sha256(), arq.name
