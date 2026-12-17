# ruff: noqa: E501
"""Regressões da revisão adversarial do contrato tipado (um teste por achado)."""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import (
    META_CAST_REPORT,
    META_CONTRACT_SHA256,
    META_SCHEMA_VERSION,
    GroupMember,
    LakeError,
    LakeWriter,
    origin_matches,
)
from quantilica.analytics.lake_audit import lake_audit
from quantilica.analytics.lake_nomes import (
    chave_de_casamento,
    tipos_logicos_esperados,
)
from quantilica.analytics.schema import DataContract, Field, fold_name, parse_type

PARTS = {"ano": "2024"}
D = dt.date
T = dt.datetime


def _field(tipo: str, **kw) -> Field:
    return Field("c", parse_type(tipo), tipo=tipo, **kw)


def _both(tipo: str, entrada: list[str], **kw) -> tuple[list, list]:
    """The same inputs through the DuckDB and the Polars parser."""
    f = _field(tipo, **kw)
    conn = duckdb.connect()
    conn.execute("create table t(i integer, v varchar)")
    conn.executemany("insert into t values (?, ?)", list(enumerate(entrada)))
    expr = lake_tipos.sql_parse(f, lake_tipos.sql_clean(f, "v"))
    if tipo == "timestamp_utc":
        expr = f"epoch_us({expr})"
    sql = [r[0] for r in conn.execute(f"select {expr} from t order by i").fetchall()]
    out = pl.DataFrame({"v": entrada}).select(
        lake_tipos.polars_parse(f, lake_tipos.polars_clean(f, pl.col("v"))).alias("p")
    )["p"]
    if tipo == "timestamp_utc":
        out = out.dt.epoch("us")
    return sql, out.to_list()


def _check(tipo: str, entrada: list[str], esperado: list, **kw) -> None:
    sql, pol = _both(tipo, entrada, **kw)
    assert sql == esperado, f"duckdb {sql}"
    assert pol == esperado, f"polars {pol}"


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


TOML = """
[dataset]
id = "rev"
contract_version = 1
[[coluna]]
nome = "quantidade"
nome_na_fonte = ["Qtd"]
tipo = "int32"
[[coluna]]
nome = "valor"
nome_na_fonte = ["Valor"]
tipo = "decimal(18,2)"
"""


def _contract(text: str = TOML) -> DataContract:
    return DataContract.from_toml(text)


# --- C1 / A2: milhar × decimal é ambíguo sem separador_decimal ------------------------

AMBIGUOS = ["1,000", "15.000", "1.234", "15,500", "100.000", "-1,234"]


def test_ambiguidade_em_inteiro() -> None:
    _check("int32", AMBIGUOS, [None] * len(AMBIGUOS))
    _check(
        "int64",
        ["1.234.567", "15,0", "15.00", "15,000", "15,0000", "0.123"],
        [1234567, 15, 15, None, None, None],
    )


def test_ambiguidade_em_float_e_decimal() -> None:
    _check("float64", AMBIGUOS, [None] * len(AMBIGUOS))
    _check("decimal(18,3)", AMBIGUOS, [None] * len(AMBIGUOS))
    # não ambíguos: parte inteira 0, mais de um grupo, vírgula decimal com outro número de casas
    _check(
        "float64",
        ["0.123", "0,123", "1.234.567", "1.234,56", "1,5", "12,3456"],
        [0.123, 0.123, 1234567.0, 1234.56, 1.5, 12.3456],
    )
    _check("decimal(18,3)", ["0.123", "0,123"], [Decimal("0.123")] * 2)


def test_separador_declarado_resolve_a_ambiguidade() -> None:
    _check("float64", ["1,000", "1.000"], [1.0, 1000.0], separador_decimal=",")
    _check("float64", ["1,000", "1.000"], [1000.0, 1.0], separador_decimal=".")
    _check("int32", ["1.234", "15,0"], [1234, 15], separador_decimal=",")


def test_mensagem_de_falha_manda_declarar_o_separador(tmp_path: Path) -> None:
    raw = _csv(tmp_path, "a.csv", "Qtd;Valor\n1,000;1\n" + "2;1\n" * 5)
    with pytest.raises(LakeError, match="separador_decimal"):
        _writer(tmp_path / "lake").write_duckdb(
            raw, partitions=PARTS, contract=_contract()
        )
    with pytest.raises(LakeError, match="separador_decimal"):
        _writer(tmp_path / "lake2").write_polars(
            pl.read_csv(raw, separator=";", infer_schema=False),
            raw,
            partitions=PARTS,
            contract=_contract(),
        )


# --- C2: skip exige schema_version, id e sha256 do contrato ---------------------------

GOOD = "Qtd;Valor\n1;1,5\n2;2,5\n"


def test_contrato_editado_sem_nova_versao_reconverte(tmp_path: Path) -> None:
    writer = _writer(tmp_path / "lake")
    raw = _csv(tmp_path, "a.csv", GOOD)
    first = writer.write_duckdb(raw, partitions=PARTS, contract=_contract())
    footer = _footer(first.outputs[0])
    assert footer[META_SCHEMA_VERSION] == "2" and footer[
        META_CONTRACT_SHA256
    ].startswith("h1:")
    assert (
        writer.write_duckdb(raw, partitions=PARTS, contract=_contract()).status
        == "skipped"
    )
    editado = _contract(
        TOML.replace('nome_na_fonte = ["Qtd"]', 'nome_na_fonte = ["Qtd", "Quantidade"]')
    )
    assert editado.version == 1  # a versão não mudou
    assert (
        writer.write_duckdb(raw, partitions=PARTS, contract=editado).status
        == "converted"
    )
    # o mesmo vale para o Polars e para is_current
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    assert writer.is_current(raw, partitions=PARTS, contract=editado)
    assert not writer.is_current(raw, partitions=PARTS, contract=_contract())
    assert (
        writer.write_polars(frame, raw, partitions=PARTS, contract=editado).status
        == "skipped"
    )


def test_arquivo_sem_schema_version_ou_de_outro_id_nao_e_atual(tmp_path: Path) -> None:
    writer = _writer(tmp_path / "lake")
    raw = _csv(tmp_path, "a.csv", GOOD)
    out = writer.write_duckdb(raw, partitions=PARTS, contract=_contract()).outputs[0]
    directory = out.parent
    from quantilica.analytics.lake import sha256_file

    digest = sha256_file(raw)
    assert (
        origin_matches(directory, "a", digest, contract_version=1) is True
    )  # legado: só a versão
    assert origin_matches(
        directory, "a", digest, contract_version=1, contract=_contract()
    )
    outro = _contract(TOML.replace('id = "rev"', 'id = "outro"'))
    assert not origin_matches(
        directory, "a", digest, contract_version=1, contract=outro
    )
    # arquivo de antes da norma: mesma versão, sem schema_version nem sha
    table = pq.read_table(out)
    meta = {
        k.decode(): v.decode()
        for k, v in table.schema.metadata.items()
        if k.decode() not in (META_SCHEMA_VERSION, META_CONTRACT_SHA256)
    }
    pq.write_table(table.replace_schema_metadata(meta), out)
    assert not origin_matches(
        directory, "a", digest, contract_version=1, contract=_contract()
    )
    assert (
        writer.write_duckdb(raw, partitions=PARTS, contract=_contract()).status
        == "converted"
    )


def test_skip_do_write_member_exige_o_mesmo_contrato(tmp_path: Path) -> None:
    writer = _writer(tmp_path / "lake")
    raw = _csv(tmp_path, "m.csv", GOOD)
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    writer.write_member(
        frame, raw, group_key="g", partitions=PARTS, contract=_contract()
    )
    assert writer.is_current_member(
        raw, group_key="g", partitions=PARTS, contract=_contract()
    )
    editado = _contract(
        TOML.replace('nome = "valor"', 'nome = "valor"\nsentinelas = ["-"]')
    )
    assert not writer.is_current_member(
        raw, group_key="g", partitions=PARTS, contract=editado
    )
    res = writer.write_member(
        frame, raw, group_key="g", partitions=PARTS, contract=editado
    )
    assert res.status == "converted"
    entry = json.loads(_footer(res.outputs[0])["quantilica.members"])["m"]
    assert entry["schema_version"] == 2 and entry["contract_id"] == "rev"
    assert entry["contract_sha256"] == editado.sha256()


# --- A1: cast direto numérico → decimal --------------------------------------------


def test_cast_direto_para_decimal_confere_ida_e_volta() -> None:
    c = _contract()
    frame = pl.DataFrame({"Qtd": [1], "Valor": [1.005]})
    with pytest.raises(lake_tipos.TiposError, match="valor.*1.005"):
        lake_tipos.conform_polars(frame, c)  # 1.005 não cabe em decimal(18,2)
    ok = lake_tipos.conform_polars(pl.DataFrame({"Qtd": [1], "Valor": [1.25]}), c)
    assert ok.data["valor"].to_list() == [Decimal("1.25")] and ok.cast_nulls == {}


def test_cast_direto_com_estouro_do_decimal_e_falha_clara() -> None:
    c = _contract()
    for value in (1e30, float("inf"), float("nan")):
        frame = pl.DataFrame({"Qtd": [1], "Valor": [value]})
        with pytest.raises(lake_tipos.TiposError, match="valor"):
            lake_tipos.conform_polars(frame, c)
    inteiro = pl.DataFrame({"Qtd": [1], "Valor": [10**17]})
    with pytest.raises(lake_tipos.TiposError, match="valor"):
        lake_tipos.conform_polars(inteiro, c)
    # abaixo do limite vira nulo e é contado
    tolerante = _contract(
        TOML.replace(
            'tipo = "decimal(18,2)"', 'tipo = "decimal(18,2)"\nmax_invalid_frac = 1'
        )
    )
    out = lake_tipos.conform_polars(
        pl.DataFrame({"Qtd": [1, 2], "Valor": [1e30, 1.5]}), tolerante
    )
    assert out.data["valor"].to_list() == [None, Decimal("1.50")]
    assert out.cast_nulls == {"valor": 1}
    assert out.cast_report == {"valor": {"falhas": 1, "tentados": 2, "limite": 1.0}}


# --- M1: hora e segundo de borda ---------------------------------------------------


def test_hora_e_segundo_de_borda() -> None:
    entradas = [
        "2024-12-31 24:00:00",
        "2024-12-31 23:59:60",
        "2024-12-31 23:59:59",
        "2024-12-31 00:00",
    ]
    esperado = [None, None, T(2024, 12, 31, 23, 59, 59), T(2024, 12, 31)]
    _check("timestamp", entradas, esperado, formato="iso")
    _check(
        "timestamp",
        ["31/12/2024 24:00", "31/12/2024 23:60", "31/12/2024 23:59:60"],
        [None] * 3,
        formato="dmy_hms",
    )


# --- M2 / B5: chave de casamento e nomes extras -------------------------------------


def test_simbolos_nao_somem_na_chave() -> None:
    assert fold_name("Valor (%)") != fold_name("Valor")
    assert fold_name("Valor (%)") == "valorpct"
    assert fold_name("Preço ($)") == "precocifrao"
    assert fold_name("Ângulo °") == "anguloo"
    for texto in (
        "Valor (%)",
        "Valor",
        "Código do Município",
        "Nº",
        "1ª vez",
        "R$ total",
    ):
        assert fold_name(texto) == chave_de_casamento(texto)
    c = DataContract.from_toml(
        '[dataset]\nid="t"\n[[coluna]]\nnome="valor"\ntipo="float64"\n'
    )
    with pytest.raises(lake_tipos.TiposError, match=r"Valor \(%\)"):
        lake_tipos.match_columns(c, ["Valor", "Valor (%)"])


def test_extras_usam_o_normalizador_do_lake_nomes() -> None:
    c = DataContract.from_toml(
        '[dataset]\nid="t"\ncolunas_extras="manter_normalizada"\n[[coluna]]\nnome="a"\ntipo="string"\n'
    )
    longo = "Coluna Muito Longa " * 6
    m = lake_tipos.match_columns(c, ["a", "1 Primeira", longo, longo + "x"])
    nomes = [out for _, out in m.extras]
    assert nomes[0] == "col_1_primeira"
    assert all(len(n) <= 63 for n in nomes) and len(set(nomes)) == 3


# --- M3 / A3: tipado e sem tipo não se misturam no arquivo agrupado --------------------


def test_write_member_recusa_mistura(tmp_path: Path) -> None:
    writer = _writer(tmp_path / "lake")
    a = _csv(tmp_path, "a.csv", GOOD)
    b = _csv(tmp_path, "b.csv", GOOD)
    frame = pl.read_csv(a, separator=";", infer_schema=False)
    writer.write_member(
        frame,
        a,
        group_key="g",
        partitions=PARTS,
        contract=_contract(),
        member_columns={"uf": "sp"},
    )
    with pytest.raises(LakeError, match="mistura"):
        writer.write_member(
            pl.DataFrame({"Qtd": [1], "Valor": ["1"]}),
            b,
            group_key="g",
            partitions=PARTS,
            member_columns={"uf": "rj"},
        )
    # e o contrário: arquivo sem tipo recebendo um membro tipado
    c = _csv(tmp_path, "c.csv", GOOD)
    d = _csv(tmp_path, "d.csv", GOOD)
    writer.write_member(
        pl.DataFrame({"x": [1]}),
        c,
        group_key="h",
        partitions=PARTS,
        member_columns={"uf": "sp"},
    )
    with pytest.raises(LakeError, match="mistura"):
        writer.write_member(
            frame,
            d,
            group_key="h",
            partitions=PARTS,
            contract=_contract(),
            member_columns={"uf": "rj"},
        )
    # o arquivo sem tipo não ganha schema_version
    path = next((tmp_path / "lake").rglob("h.parquet"))
    assert META_SCHEMA_VERSION not in _footer(path)
    # outro contrato (id diferente) no mesmo arquivo também é recusado
    outro = _contract(TOML.replace('id = "rev"', 'id = "outro"'))
    with pytest.raises(LakeError, match="outro contrato"):
        writer.write_member(
            frame,
            b,
            group_key="g",
            partitions=PARTS,
            contract=outro,
            member_columns={"uf": "rj"},
        )


def _typed_members(tmp_path: Path, contract: DataContract | None, n: int = 2, **extra):
    members = []
    for i in range(n):
        raw = _csv(tmp_path, f"m{i}.csv", f"m{i}")
        frame = pl.DataFrame({"quantidade": [i], "valor": [Decimal("1.50")]})
        frame = frame.cast({"quantidade": pl.Int32, "valor": pl.Decimal(18, 2)})
        members.append(
            GroupMember(raw, frame, columns={"uf": f"u{i}"}, contract=contract, **extra)
        )
    return members


def test_write_group_grava_relatorio_e_carimba_so_se_todos_tipados(
    tmp_path: Path,
) -> None:
    contract = _contract()
    writer = _writer(tmp_path / "lake")
    report = {"quantidade": {"falhas": 1, "tentados": 4000, "limite": 0.001}}
    members = _typed_members(
        tmp_path,
        contract,
        cast_nulls={"quantidade": 1},
        cast_report=report,
        missing_columns=["x"],
    )
    res = writer.write_group("g", members, partitions=PARTS)
    footer = _footer(res.outputs[0])
    assert (
        footer[META_SCHEMA_VERSION] == "2"
        and footer[META_CONTRACT_SHA256] == contract.sha256()
    )
    entries = json.loads(footer["quantilica.members"])
    for e in entries.values():
        assert e["cast_nulls"] == {"quantidade": 1} and e["cast_report"] == report
        assert e["missing_columns"] == ["x"] and e["contract_version"] == 1
        assert e["schema_version"] == 2 and e["contract_sha256"] == contract.sha256()
    assert writer.write_group("g", members, partitions=PARTS).status == "skipped"
    # contrato editado sem nova versão: o grupo é reescrito
    editado = _contract(
        TOML.replace('nome = "valor"', 'nome = "valor"\nsentinelas = ["-"]')
    )
    again = writer.write_group("g", _typed_members(tmp_path, editado), partitions=PARTS)
    assert again.status == "converted"
    # sem contrato nenhum: nada de carimbo
    plain = _typed_members(tmp_path, None)
    res2 = _writer(tmp_path / "lake2").write_group("g", plain, partitions=PARTS)
    assert META_SCHEMA_VERSION not in _footer(res2.outputs[0])


def test_write_group_recusa_mistura(tmp_path: Path) -> None:
    contract = _contract()
    typed = _typed_members(tmp_path, contract, n=1)
    untyped = _typed_members(tmp_path, None, n=2)[1:]
    with pytest.raises(LakeError, match="mistura"):
        _writer(tmp_path / "lake").write_group(
            "g", [*typed, *untyped], partitions=PARTS
        )


# --- A4 / M4: a auditoria lê cast_report (arquivo e membros) ----------------------------


def _audit(lake: Path, **kw):
    return lake_audit(lake, converters={}, readers=False, checks_de_colunas=True, **kw)


def _findings(report, category):
    return [f for f in report.findings if f.category == category]


def test_auditoria_usa_tentados_e_limite_do_relatorio(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    writer = LakeWriter(
        lake / "fonte" / "dados",
        DatasetDescriptor(
            source_id="fonte",
            dataset_id="dados",
            alias="d",
            partition_keys=["ano"],
            partition_types={"ano": "varchar"},
        ),
    )
    contract = _contract()
    # 5 falhas em 100 valores tentados (5%): acima do limite 0,1% do relatório, num arquivo de 1 000 linhas
    raw = _csv(tmp_path, "f.csv", "x")
    frame = pl.DataFrame({"quantidade": [1] * 1000}).cast({"quantidade": pl.Int32})
    frame = frame.with_columns(valor=pl.lit(None, dtype=pl.Decimal(18, 2)))
    from quantilica.analytics import lake_tipos as lt

    conformed = lt.Conformed(
        frame,
        {"quantidade": 5},
        [],
        {"quantidade": {"falhas": 5, "tentados": 100, "limite": 0.001}},
    )
    # grava o arquivo com o relatório no rodapé (o motor recusaria 5% por conta própria)
    pq_path = lake / "fonte" / "dados" / "ano=2024" / "f.parquet"
    pq_path.parent.mkdir(parents=True)
    table = conformed.data.to_arrow()
    meta = {
        "quantilica.origin_file": "f.csv",
        "quantilica.origin_sha256": "a" * 64,
        "quantilica.schema_version": "2",
        "quantilica.cast_nulls": json.dumps(conformed.cast_nulls),
        META_CAST_REPORT: json.dumps(conformed.cast_report),
    }
    pq.write_table(table.replace_schema_metadata(meta), pq_path)
    del writer, raw, contract
    (finding,) = _findings(_audit(lake), "cast_nulls_alto")
    assert (
        "5 de 100 valores tentados" in finding.message and "0.100%" in finding.message
    )
    # sem cast_report, cai no cast_nulls / linhas com o limite global (5/1000 = 0,5% > 0,1%)
    meta.pop(META_CAST_REPORT)
    pq.write_table(table.replace_schema_metadata(meta), pq_path)
    (finding,) = _findings(_audit(lake), "cast_nulls_alto")
    assert "5 de 1000 valores" in finding.message
    # com um limite do relatório mais folgado que 5%, não há achado
    meta[META_CAST_REPORT] = json.dumps(
        {"quantidade": {"falhas": 5, "tentados": 100, "limite": 0.1}}
    )
    pq.write_table(table.replace_schema_metadata(meta), pq_path)
    assert _findings(_audit(lake), "cast_nulls_alto") == []


def test_auditoria_olha_os_membros_e_noticia_colunas_ausentes(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    descriptor = DatasetDescriptor(
        source_id="fonte",
        dataset_id="dados",
        alias="d",
        partition_keys=["ano"],
        partition_types={"ano": "varchar"},
    )
    writer = LakeWriter(lake / "fonte" / "dados", descriptor)
    ruim = {"quantidade": {"falhas": 9, "tentados": 100, "limite": 0.001}}
    members = _typed_members(tmp_path, _contract(), n=2)
    members[1] = GroupMember(
        members[1].src, members[1].data, columns=members[1].columns, contract=_contract(),
        cast_nulls={"quantidade": 9}, cast_report=ruim, missing_columns=["valor"],
    )  # fmt: skip
    writer.write_group("g", members, partitions=PARTS)
    report = _audit(lake)
    (finding,) = _findings(report, "cast_nulls_alto")
    assert (
        "membro 'm1'" in finding.message
        and "9 de 100 valores tentados" in finding.message
    )
    assert any("missing_columns" in n for n in report.notes)


# --- M5 / B1 / B7: cast direto estrito -----------------------------------------------


def _direct(tipo: str, series: pl.Series, **kw):
    f = _field(tipo, **kw)
    value, failed = lake_tipos._direct_cast(f, series.dtype, pl.col(series.name))
    df = series.to_frame().select(value.alias("v"), failed.alias("f"))
    return df["v"].to_list(), df["f"].to_list()


def test_datetime_para_date_com_hora_e_falha() -> None:
    s = pl.Series("c", [T(2024, 1, 1), T(2024, 1, 1, 10, 30)])
    assert _direct("date", s) == ([D(2024, 1, 1), None], [False, True])


def test_datetime_ns_e_fuso() -> None:
    s = pl.Series("c", [1_000, 1_001], dtype=pl.Datetime("ns"))
    value, failed = _direct("timestamp", s)
    assert failed == [False, True] and value[1] is None
    aware = pl.Series("c", [T(2024, 1, 1)]).dt.replace_time_zone("America/Sao_Paulo")
    assert _direct("timestamp", aware)[1] == [True]  # exige timestamp_utc
    value, failed = _direct("timestamp_utc", aware)
    assert failed == [False] and value == [T(2024, 1, 1, 3, tzinfo=dt.UTC)]
    assert _direct("date", aware)[1] == [True]


def test_nao_finito_e_falha() -> None:
    s = pl.Series("c", [1.5, float("inf"), float("nan")])
    value, failed = _direct("float64", s)
    assert (
        value[0] == 1.5 and value[1:] == [None, None] and failed == [False, True, True]
    )
    _check("float64", ["1e400", "-1e400", "1e5"], [None, None, 100000.0])


def test_float_para_string_e_falha() -> None:
    s = pl.Series("c", [1.0, None, 2.5])
    assert _direct("string", s) == ([None, None, None], [True, False, True])
    ints = pl.Series("c", [1, 2])
    assert _direct("string", ints) == (["1", "2"], [False, False])
    c = DataContract.from_toml(
        '[dataset]\nid="t"\n[[coluna]]\nnome="codigo"\ntipo="string"\n'
    )
    with pytest.raises(lake_tipos.TiposError, match="codigo.*1.0"):
        lake_tipos.conform_polars(pl.DataFrame({"codigo": [1.0, 2.0]}), c)


# --- B2 / B3 / B4: meses, anos, serial, fuso e fração -------------------------------------


def test_mes_exige_a_palavra_inteira() -> None:
    entradas = [
        "Outros 2024",
        "Marketing-2024",
        "Junh-2024",
        "Setembro/2024",
        "sept 2024",
        "Mar.-2024",
        "March-2024",
        "Março-2024",
        "JAN-2024",
        "abril.2024",
    ]
    esperado = [
        None,
        None,
        None,
        D(2024, 9, 1),
        D(2024, 9, 1),
        D(2024, 3, 1),
        D(2024, 3, 1),
        D(2024, 3, 1),
        D(2024, 1, 1),
        D(2024, 4, 1),
    ]
    _check("date", entradas, esperado, formato="mmm-aaaa")


def test_faixa_de_ano_e_serial() -> None:
    _check(
        "date",
        ["01/01/0999", "01/01/1000", "31/12/9999", "01/01/10000"],
        [None, D(1000, 1, 1), D(9999, 12, 31), None],
        formato="dmy",
    )
    _check(
        "date",
        ["0999-01-01", "1000-01-01", "09990101"],
        [None, D(1000, 1, 1), None],
        formato="ymd",
    )
    _check("date", ["099901", "100001"], [None, D(1000, 1, 1)], formato="aaaamm")
    _check(
        "date",
        ["45.000", "45000", "45000.5", "2958465", "2958466", "1"],
        [None, D(2023, 3, 15), D(2023, 3, 15), D(9999, 12, 31), None, D(1899, 12, 31)],
        formato="serial_excel",
    )


def test_fuso_e_fracao() -> None:
    entradas = [
        "2024-12-31 10:00:00+14:00",
        "2024-12-31 10:00:00+15:00",
        "2024-12-31 10:00:00+05:60",
        "2024-12-31 10:00:00.1234567Z",
        "2024-12-31 10:00:00.123456Z",
    ]
    base = 1735639200000000
    esperado = [base - 14 * 3600 * 10**6, None, None, None, base + 123456]
    _check("timestamp_utc", entradas, esperado, formato="iso")


# --- B6: nomes de medida não são identificadores -----------------------------------------


def test_nomes_de_medida_nao_viram_texto() -> None:
    for nome in (
        "quantidade_cnpj",
        "total_cpf",
        "numero_de_cep",
        "percentual_cid",
        "valor_ncm",
    ):
        tipos = tipos_logicos_esperados(nome)
        assert tipos is None or "string" not in tipos, nome
    assert tipos_logicos_esperados("cnpj_matriz") == frozenset({"string"})
    assert tipos_logicos_esperados("data_hora") == frozenset({"timestamp"})
    assert tipos_logicos_esperados("data_hora_evento") == frozenset({"timestamp"})


# === segunda rodada ===============================================================


def _writer_f(lake: Path, force: bool = False) -> LakeWriter:
    return LakeWriter(
        lake / "src" / "ds",
        DatasetDescriptor(
            source_id="src",
            dataset_id="ds",
            alias="ds",
            partition_keys=["ano"],
            partition_types={"ano": "varchar"},
        ),
        force=force,
    )


def _two_members(tmp_path: Path, writer: LakeWriter, contract: DataContract):
    a = _csv(tmp_path, "a.csv", GOOD)
    b = _csv(tmp_path, "b.csv", GOOD)
    frame = pl.read_csv(a, separator=";", infer_schema=False)
    kw = {"group_key": "g", "partitions": PARTS, "contract": contract}
    writer.write_member(frame, a, member_columns={"uf": "sp"}, **kw)
    writer.write_member(frame, b, member_columns={"uf": "rj"}, **kw)
    return a, b, frame


def test_contrato_editado_nao_trava_o_grupo(tmp_path: Path) -> None:
    writer = _writer_f(tmp_path / "lake")
    a, b, frame = _two_members(tmp_path, writer, _contract())
    editado = _contract(
        TOML.replace('nome_na_fonte = ["Qtd"]', 'nome_na_fonte = ["Qtd", "Quantidade"]')
    )
    # sem force: o mesmo id com outro sha é aceito; o arquivo perde o carimbo até todos voltarem
    res = writer.write_member(
        frame,
        a,
        group_key="g",
        partitions=PARTS,
        contract=editado,
        member_columns={"uf": "sp"},
    )
    assert res.status == "converted"
    assert META_SCHEMA_VERSION not in _footer(res.outputs[0])
    assert (
        writer.write_member(
            frame,
            b,
            group_key="g",
            partitions=PARTS,
            contract=editado,
            member_columns={"uf": "rj"},
        ).status
        == "converted"
    )
    footer = _footer(res.outputs[0])
    assert (
        footer[META_SCHEMA_VERSION] == "2"
        and footer[META_CONTRACT_SHA256] == editado.sha256()
    )


def test_force_destrava_outro_id_e_a_mensagem_diz_o_que_fazer(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    a, b, frame = _two_members(tmp_path, _writer_f(lake), _contract())
    outro = _contract(TOML.replace('id = "rev"', 'id = "novo"'))
    kw = {
        "group_key": "g",
        "partitions": PARTS,
        "contract": outro,
        "member_columns": {"uf": "sp"},
    }
    with pytest.raises(LakeError, match=r"force=True.*cada um na sua chamada"):
        _writer_f(lake).write_member(frame, a, **kw)
    res = _writer_f(lake, force=True).write_member(frame, a, **kw)
    entries = json.loads(_footer(res.outputs[0])["quantilica.members"])
    assert list(entries) == ["a"]  # os outros voltam nas próprias chamadas
    assert pq.ParquetFile(res.outputs[0]).metadata.num_rows == 2
    footer = _footer(res.outputs[0])
    assert (
        footer[META_SCHEMA_VERSION] == "2"
        and footer["quantilica.contract.id"] == "novo"
    )
    again = _writer_f(lake).write_member(
        frame, b, **{**kw, "member_columns": {"uf": "rj"}}
    )
    assert again.status == "converted"
    assert sorted(json.loads(_footer(again.outputs[0])["quantilica.members"])) == [
        "a",
        "b",
    ]


def test_adocao_de_grupo_antigo_sem_tipo(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    a = _csv(tmp_path, "a.csv", GOOD)
    b = _csv(tmp_path, "b.csv", GOOD)
    frame = pl.read_csv(a, separator=";", infer_schema=False)
    old = _writer_f(lake)
    old.write_member(
        frame, a, group_key="g", partitions=PARTS, member_columns={"uf": "sp"}
    )
    old.write_member(
        frame, b, group_key="g", partitions=PARTS, member_columns={"uf": "rj"}
    )
    kw = {"group_key": "g", "partitions": PARTS, "contract": _contract()}
    with pytest.raises(LakeError, match="force=True"):
        old.write_member(frame, a, member_columns={"uf": "sp"}, **kw)
    res = _writer_f(lake, force=True).write_member(
        frame, a, member_columns={"uf": "sp"}, **kw
    )
    assert list(json.loads(_footer(res.outputs[0])["quantilica.members"])) == ["a"]
    assert _footer(res.outputs[0])[META_SCHEMA_VERSION] == "2"
    assert pq.read_schema(res.outputs[0]).field("valor").type.precision == 18


def test_sha256_so_olha_o_que_muda_os_dados() -> None:
    base = _contract()
    assert base.sha256().startswith("h1:") and len(base.sha256()) == 67
    doc = _contract(
        TOML.replace(
            'nome = "valor"',
            'nome = "valor"\ndescricao = "x"\nunidade = "R$"\nchave_cruzamento = true',
        )
    )
    assert doc.sha256() == base.sha256()  # documentação não reconverte
    assert (
        _contract(TOML.replace("decimal(18,2)", "decimal(18, 2)")).sha256()
        == base.sha256()
    )
    assert _contract(TOML.replace('"int32"', '"int64"')).sha256() != base.sha256()
    assert (
        _contract(
            TOML.replace('nome = "valor"', 'nome = "valor"\nsentinelas = ["-"]')
        ).sha256()
        != base.sha256()
    )
    assert (
        _contract(
            TOML.replace(
                "contract_version = 1",
                'contract_version = 1\ncolunas_extras = "manter_normalizada"',
            )
        ).sha256()
        != base.sha256()
    )
    # a ordem das chaves do TOML não conta
    reordered = """
[dataset]
contract_version = 1
id = "rev"
[[coluna]]
tipo = "int32"
nome_na_fonte = ["Qtd"]
nome = "quantidade"
[[coluna]]
tipo = "decimal(18,2)"
nome_na_fonte = ["Valor"]
nome = "valor"
"""
    assert _contract(reordered).sha256() == base.sha256()
    assert _contract(base.to_toml()).sha256() == base.sha256()


def test_inteiro_com_separador_declarado_aceita_qualquer_zeros() -> None:
    _check(
        "int32",
        ["1,000", "15,0", "1.000", "12,5"],
        [1, 15, 1000, None],
        separador_decimal=",",
    )
    _check(
        "int32",
        ["1.000", "15.00", "1,000", "12.5"],
        [1, 15, 1000, None],
        separador_decimal=".",
    )
    _check(
        "int32", ["1,000", "15,000", "15,0", "15.00"], [None, None, 15, 15]
    )  # modo automático


def test_fracao_de_segundo_com_zeros_alem_do_sexto_digito() -> None:
    entradas = [
        "2024-12-31 10:00:00.1234560",
        "2024-12-31 10:00:00.123456000",
        "2024-12-31 10:00:00.1234567",
        "2024-12-31 10:00:00.123456789",
        "2024-12-31 10:00:00.1234560000",
    ]
    base = 1735639200000000 + 123456
    _check("timestamp_utc", entradas, [base, base, None, None, None], formato="iso")
    _check(
        "timestamp",
        ["31/12/2024 10:00:00,1234560", "31/12/2024 10:00:00.1234561"],
        [T(2024, 12, 31, 10, 0, 0, 123456), None],
        formato="dmy_hms",
    )
    c = DataContract.from_toml(
        '[dataset]\nid="t"\n[[coluna]]\nnome="data_hora_x"\ntipo="timestamp"\nformato="iso"\n'
    )
    with pytest.raises(lake_tipos.TiposError, match="microssegundos"):
        lake_tipos.conform_polars(
            pl.DataFrame({"data_hora_x": ["2024-12-31 10:00:00.1234567"]}), c
        )


def test_auditoria_nao_aborta_com_rodape_adulterado(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    writer = LakeWriter(
        lake / "fonte" / "dados",
        DatasetDescriptor(
            source_id="fonte",
            dataset_id="dados",
            alias="d",
            partition_keys=["ano"],
            partition_types={"ano": "varchar"},
        ),
    )
    out = writer.write_group(
        "g", _typed_members(tmp_path, _contract(), n=1), partitions=PARTS
    ).outputs[0]
    table = pq.read_table(out)
    meta = {k.decode(): v.decode() for k, v in table.schema.metadata.items()}
    for rows in ('"abc"', "Infinity", "null", '{"a": 1}'):
        members = json.loads(meta["quantilica.members"])
        members["m0"]["rows"] = json.loads(rows)
        members["m0"]["cast_report"] = {
            "quantidade": {"falhas": "x", "tentados": 1e999, "limite": "y"}
        }
        tampered = {**meta, "quantilica.members": json.dumps(members)}
        pq.write_table(table.replace_schema_metadata(tampered), out)
        _audit(lake)  # não levanta


def test_normalizar_nome_escreve_os_simbolos_como_a_chave() -> None:
    from quantilica.analytics.lake_nomes import normalizar_nome

    assert normalizar_nome("Taxa (%)") == "taxa_pct"
    assert normalizar_nome("Preço (R$)") == "preco_rcifrao"
    assert normalizar_nome("Nº") == "no"
    assert normalizar_nome("1ª vez") == "col_1a_vez"
    assert fold_name("R$") == "rcifrao" != fold_name("RS")
    for cabecalho in (
        "Taxa (%)",
        "Preço (R$)",
        "Valor %",
        "Nº",
        "Ângulo °",
        "Código do Município",
        "R$ total",
    ):
        # a chave do nome proposto bate com a do cabeçalho original
        assert chave_de_casamento(normalizar_nome(cabecalho)) == chave_de_casamento(
            cabecalho
        ), cabecalho
