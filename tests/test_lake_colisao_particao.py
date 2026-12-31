"""Data columns that collide with a Hive partition key.

DuckDB matches column names without regard to case, so with
``hive_partitioning`` the value of ``ano=2021`` replaces a data column ``Ano``.
The rule, the same in every write path and independent of the values for the
names that differ in case: ``Ano`` is always renamed ``ano_dado``; ``ano`` is
dropped when it repeats the partition and renamed when it does not.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

import quantilica.analytics.lake as lake_mod
from quantilica.analytics import (
    DataContract,
    Field,
    LakeWriter,
    check_dataset,
    duckdb_view_sql,
    scan_dataset,
)
from quantilica.analytics.lake import (
    META_MEMBERS,
    META_PARTITION_RENAMED,
    DuckSource,
    GroupMember,
    LakeError,
)

TYPES = {"ano": "int", "mes": "varchar", "ativo": "boolean", "cod": "varchar"}


def _writer(
    tmp_path: Path, keys: list[str] | None = None, **kwargs
) -> tuple[LakeWriter, Path]:
    keys = ["ano"] if keys is None else keys
    dataset = tmp_path / "lake" / "inep" / "ds"
    descriptor = DatasetDescriptor(
        source_id="inep",
        dataset_id="ds",
        alias="ds",
        partition_keys=keys,
        partition_types={k: TYPES[k] for k in keys},
    )
    return LakeWriter(dataset, descriptor, **kwargs), dataset


def _footer(path: Path) -> dict[str, str]:
    raw = pq.ParquetFile(path).metadata.metadata
    return {k.decode(): v.decode() for k, v in raw.items()}


def _only(dataset: Path) -> Path:
    (path,) = dataset.rglob("*.parquet")
    return path


def _columns(dataset: Path) -> list[str]:
    return pq.ParquetFile(_only(dataset)).schema_arrow.names


def _view(dataset: Path, select: str = "*") -> list[tuple]:
    conn = duckdb.connect()
    conn.execute(duckdb_view_sql(dataset, "v"))
    return conn.execute(f"SELECT {select} FROM v ORDER BY ALL").fetchall()


def _write(tmp_path, frame, partitions=None, *, lazy=False, keys=None, **kwargs):
    writer, dataset = _writer(tmp_path, keys)
    writer.write_polars(
        frame.lazy() if lazy else frame,
        None,
        partitions=partitions or {"ano": 2021},
        file_key_name="k",
        **kwargs,
    )
    return writer, dataset


@pytest.fixture(params=[False, True], ids=["DataFrame", "LazyFrame"])
def lazy(request) -> bool:
    return request.param


# --- a name that differs only in case: always renamed ---------------------------------


@pytest.mark.parametrize("name", ["Ano", "ANO", "aNo"])
@pytest.mark.parametrize(
    "values",
    [[2021, 2021], [2019, 2020], [None, None]],
    ids=["same_as_partition", "differs", "all_null"],
)
def test_nome_que_difere_so_na_caixa_e_sempre_renomeado(
    tmp_path, lazy, name, values
) -> None:
    frame = pl.DataFrame({name: pl.Series(values, dtype=pl.Int64), "valor": [1, 2]})
    _, dataset = _write(tmp_path, frame, lazy=lazy)
    assert _columns(dataset) == ["ano_dado", "valor"]
    assert _view(dataset, "ano, ano_dado, valor") == [
        (2021, values[0], 1),
        (2021, values[1], 2),
    ]
    note = json.loads(_footer(_only(dataset))[META_PARTITION_RENAMED])
    assert note == {name: {"to": "ano_dado", "partition": "ano"}}
    assert check_dataset(dataset) == []


def test_faixa_de_anos_sobrevive(tmp_path, lazy, caplog) -> None:
    frame = pl.DataFrame({"Ano": ["2007/2008", "2007/2008"], "taxa": [1.5, 2.5]})
    with caplog.at_level(logging.WARNING, logger="quantilica.analytics.lake"):
        _, dataset = _write(tmp_path, frame, {"ano": 2007}, lazy=lazy)
    assert _view(dataset, "ano, ano_dado, taxa") == [
        (2007, "2007/2008", 1.5),
        (2007, "2007/2008", 2.5),
    ]
    (record,) = [r for r in caplog.records if "collides with partition" in r.message]
    assert "'Ano'" in record.message and "'ano_dado'" in record.message


def test_ano_e_ANO_sao_numerados_pela_ordem_dos_nomes(tmp_path, lazy) -> None:
    frame = pl.DataFrame({"Ano": [1], "ANO": [2], "v": [0]})
    _, dataset = _write(tmp_path, frame, lazy=lazy)
    # "ANO" sorts before "Ano": the names never depend on the column order
    assert _view(dataset, "ano_dado, ano_dado_2") == [(2, 1)]
    assert set(_columns(dataset)) == {"ano_dado", "ano_dado_2", "v"}
    inverted = pl.DataFrame({"v": [0], "ANO": [2], "Ano": [1]})
    _, other = _write(tmp_path / "x", inverted, lazy=lazy)
    assert _view(other, "ano_dado, ano_dado_2") == [(2, 1)]


def test_nome_ocupado_acrescenta_sufixo(tmp_path, lazy) -> None:
    frame = pl.DataFrame({"Ano": [1], "ano_dado": [2], "v": [0]})
    _, dataset = _write(tmp_path, frame, lazy=lazy)
    assert _view(dataset, "ano_dado, ano_dado_2") == [(2, 1)]


def test_varias_chaves(tmp_path, lazy) -> None:
    frame = pl.DataFrame({"ANO": [2021, 2021], "Mes": [1, 2], "valor": [10, 20]})
    _, dataset = _write(
        tmp_path, frame, {"ano": 2021, "mes": "01"}, lazy=lazy, keys=["ano", "mes"]
    )
    assert _view(dataset, "ano, mes, ano_dado, mes_dado, valor") == [
        (2021, "01", 2021, 1, 10),
        (2021, "01", 2021, 2, 20),
    ]


# --- a name equal to the key: dropped only when it repeats the partition --------------


@pytest.mark.parametrize(
    "values",
    [
        pl.Series([2021, 2021]),
        pl.Series(["2021", " 2021 "]),
        pl.Series([2021.0, 2021.0]),
        pl.Series(["2021.0", "02021"]),
        pl.Series([2021, None]),
        pl.Series([None, None], dtype=pl.Int64),
        pl.Series([2021.0, float("nan")]),
        pl.Series(["2021", ""]),
        pl.Series(["2021", "NaN"]),
    ],
    ids=[
        "int",
        "str",
        "float",
        "str_.0_and_zeros",
        "null",
        "all_null",
        "nan_is_null",
        "blank_is_null",
        "nan_text_is_null",
    ],
)
def test_ano_exato_que_repete_a_particao_sai(tmp_path, lazy, values) -> None:
    frame = pl.DataFrame({"ano": values, "valor": [1, 2]})
    _, dataset = _write(tmp_path, frame, lazy=lazy)
    assert _columns(dataset) == ["valor"]
    assert META_PARTITION_RENAMED not in _footer(_only(dataset))
    assert _view(dataset, "ano, valor") == [(2021, 1), (2021, 2)]


@pytest.mark.parametrize(
    "values",
    [
        pl.Series([2019, 2020]),
        pl.Series([2014, 2021, 2021, None]),
        pl.Series(["2007/2008", "2021"]),
        pl.Series(["2021a", "2021"]),
        pl.Series([2021.5, 2021.0]),
    ],
    ids=["ints", "one_row", "range", "unparseable", "fraction"],
)
def test_ano_exato_que_difere_vira_ano_dado(tmp_path, lazy, caplog, values) -> None:
    frame = pl.DataFrame({"ano": values, "valor": list(range(values.len()))})
    with caplog.at_level(logging.WARNING, logger="quantilica.analytics.lake"):
        _, dataset = _write(tmp_path, frame, lazy=lazy)
    assert _columns(dataset) == ["ano_dado", "valor"]
    assert [r[0] for r in _view(dataset, "ano_dado")] == sorted(
        values.to_list(), key=lambda v: (v is None, str(v))
    ) or len(values) == 4
    assert any("differs from it in" in r.message for r in caplog.records)
    assert check_dataset(dataset) == []


def test_ano_exato_e_ano_de_outra_caixa_ficam_estaveis(tmp_path, lazy) -> None:
    """The name of ``Ano`` does not depend on what happens to ``ano``."""
    for values, expected in [([2021, 2021], ["ano_dado"]), ([2019, 2020], None)]:
        frame = pl.DataFrame({"Ano": [7, 8], "ano": values, "v": [1, 2]})
        _, dataset = _write(tmp_path / str(values[0]), frame, lazy=lazy)
        names = _columns(dataset)
        assert "ano_dado" in names and "v" in names
        assert _view(dataset, "ano_dado")[0][0] == 7
        if expected is None:
            assert "ano_dado_2" in names
        else:
            assert "ano_dado_2" not in names


def test_so_a_coluna_exata_igual_a_particao_e_vazia(tmp_path) -> None:
    writer, _ = _writer(tmp_path)
    with pytest.raises(LakeError, match="No payload columns"):
        writer.write_polars(
            pl.DataFrame({"ano": [2021]}),
            None,
            partitions={"ano": 2021},
            file_key_name="k",
        )


# --- the comparison follows the partition type ----------------------------------------


@pytest.mark.parametrize(
    ("data", "partition", "dropped"),
    [
        ("7", "7", True),
        (" 7 ", "7", True),
        ("007", "7", False),
        ("7", "07", False),
        ("07", "07", True),
        (7, "7", True),
        (7.0, "7", True),  # a number against a varchar partition: numeric
        (1, "01", True),
        (2, "01", False),
    ],
)
def test_particao_varchar_compara_o_texto_aparado(
    tmp_path, data, partition, dropped
) -> None:
    frame = pl.DataFrame({"cod": [data], "v": [1]})
    _, dataset = _write(tmp_path, frame, {"cod": partition}, keys=["cod"], lazy=False)
    assert (_columns(dataset) == ["v"]) is dropped


@pytest.mark.parametrize(
    ("data", "dropped"),
    [
        ("true", True),
        ("TRUE", True),
        (" True ", True),
        ("false", False),
        ("sim", False),
    ],
)
def test_particao_booleana_compara_sem_caixa_no_texto(tmp_path, data, dropped) -> None:
    frame = pl.DataFrame({"ativo": [data], "v": [1]})
    _, dataset = _write(tmp_path, frame, {"ativo": "true"}, keys=["ativo"])
    assert (_columns(dataset) == ["v"]) is dropped


@pytest.mark.parametrize(("value", "dropped"), [(True, True), (False, False)])
def test_coluna_booleana_contra_particao_booleana(tmp_path, value, dropped) -> None:
    frame = pl.DataFrame({"ativo": [value], "v": [1]})
    _, dataset = _write(tmp_path, frame, {"ativo": "True"}, keys=["ativo"])
    assert (_columns(dataset) == ["v"]) is dropped


@pytest.mark.parametrize(
    "values",
    [
        pl.Series([b"2021"], dtype=pl.Binary),
        pl.Series([1], dtype=pl.Duration("ms")),
        pl.Series([[2021]]),
        pl.Series([{"a": 2021}]),
    ],
    ids=["binary", "duration", "list", "struct"],
)
def test_tipos_que_nao_se_comparam_diferem_sem_quebrar(tmp_path, lazy, values) -> None:
    frame = pl.DataFrame({"ano": values, "v": [1]})
    _, dataset = _write(tmp_path, frame, lazy=lazy)
    assert _columns(dataset) == ["ano_dado", "v"]


def test_data_contra_particao_numerica_difere(tmp_path) -> None:
    import datetime

    frame = pl.DataFrame({"ano": [datetime.date(2021, 1, 1)], "v": [1]})
    _, dataset = _write(tmp_path, frame)
    assert _columns(dataset) == ["ano_dado", "v"]


# --- the LazyFrame is read again only when a value has to be compared -----------------


def test_lazyframe_so_e_lido_de_novo_para_o_nome_exato(tmp_path) -> None:
    calls: list[int] = []

    def probe(frame: pl.DataFrame) -> pl.DataFrame:
        if frame.height:  # map_batches also probes the schema on an empty frame
            calls.append(frame.height)
        return frame

    def plan(name: str) -> pl.LazyFrame:
        calls.clear()
        return pl.LazyFrame({name: [2021, 2021], "v": [1, 2]}).map_batches(
            probe, streamable=True
        )

    writer, _ = _writer(tmp_path)
    for name, passes in [("x", 1), ("Ano", 1), ("ano", 2)]:
        writer.write_polars(
            plan(name), None, partitions={"ano": 2021}, file_key_name=f"{name}_{passes}"
        )
        assert sum(calls) == 2 * passes, name  # the sink, plus the check for "ano"


# --- other write options --------------------------------------------------------------


def test_max_part_bytes_tem_o_mesmo_comportamento(tmp_path) -> None:
    writer, dataset = _writer(tmp_path, max_part_bytes=2_000)
    n = 2_000
    frame = pl.DataFrame(
        {"Ano": ["2007/2008"] * n, "t": [f"{i:08d}" * 4 for i in range(n)]}
    )
    writer.write_polars(frame, None, partitions={"ano": 2007}, file_key_name="k")
    parts = sorted(dataset.rglob("*.parquet"))
    assert len(parts) > 1
    for part in parts:
        assert pq.ParquetFile(part).schema_arrow.names == ["ano_dado", "t"]
        assert META_PARTITION_RENAMED in _footer(part)
    assert _view(dataset, "count(*), count(DISTINCT ano_dado)") == [(n, 1)]
    assert check_dataset(dataset) == []


def test_contrato_com_campo_em_outra_caixa(tmp_path) -> None:
    contract = DataContract(
        dataset_id="ds",
        version=1,
        fields=[Field("Ano", pl.Int64), Field("v", pl.Int64)],
    )
    frame = pl.DataFrame({"Ano": [2021], "v": [1]})
    _, dataset = _write(tmp_path, frame, contract=contract)
    assert _columns(dataset) == ["ano_dado", "v"]


# --- DuckDB engine (CSV) --------------------------------------------------------------


def _csv(tmp_path: Path, text: str, name: str = "raw.csv") -> Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_csv_coluna_que_repete_a_particao_sai(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    src = _csv(tmp_path, "Ano;valor\n2021;1\n2021.0;2\n;3\n")
    writer.write_duckdb(src, partitions={"ano": 2021})
    assert _columns(dataset) == ["valor"]
    assert _view(dataset, "ano, valor") == [(2021, "1"), (2021, "2"), (2021, "3")]
    assert check_dataset(dataset) == []


def test_csv_coluna_que_difere_vira_ano_dado(tmp_path, caplog) -> None:
    writer, dataset = _writer(tmp_path)
    src = _csv(tmp_path, "Ano;valor\n2007/2008;1\n2007/2008;2\n")
    with caplog.at_level(logging.WARNING, logger="quantilica.analytics.lake"):
        writer.write_duckdb(src, partitions={"ano": 2007})
    assert _columns(dataset) == ["ano_dado", "valor"]
    assert _view(dataset, "ano, ano_dado") == [(2007, "2007/2008")] * 2
    # The header is normalized to lower case before the writer sees it.
    assert json.loads(_footer(_only(dataset))[META_PARTITION_RENAMED]) == {
        "ano": {"to": "ano_dado", "partition": "ano"}
    }
    assert any("collides with partition" in r.message for r in caplog.records)
    assert check_dataset(dataset) == []


def test_csv_comparacao_segue_o_tipo_da_particao(tmp_path) -> None:
    writer, dataset = _writer(tmp_path, ["mes"])
    src = _csv(tmp_path, "mes;v\n007;1\n")
    writer.write_duckdb(src, partitions={"mes": "7"})
    assert _columns(dataset) == ["mes_dado", "v"]
    writer, dataset = _writer(tmp_path / "b", ["mes"])
    writer.write_duckdb(
        _csv(tmp_path, "mes;v\n 07 ;1\n", "b.csv"), partitions={"mes": "07"}
    )
    assert _columns(dataset) == ["v"]


def test_csv_contrato_com_campo_em_outra_caixa(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    contract = DataContract(
        dataset_id="ds",
        version=1,
        fields=[Field("Ano", pl.Int64), Field("valor", pl.Int64)],
    )
    src = _csv(tmp_path, "Ano;valor\n2021;1\n")
    writer.write_duckdb(src, partitions={"ano": 2021}, contract=contract)
    assert _columns(dataset) == ["valor"]


def test_csv_max_part_bytes(tmp_path) -> None:
    writer, dataset = _writer(tmp_path, max_part_bytes=50_000)
    lines = ["Ano;texto"] + [f"2007/2008;{'x' * 40}{i}" for i in range(300_000)]
    src = _csv(tmp_path, "\n".join(lines) + "\n")
    writer.write_duckdb(src, partitions={"ano": 2007})
    parts = sorted(dataset.rglob("*.parquet"))
    assert len(parts) > 1
    assert all(
        pq.ParquetFile(p).schema_arrow.names == ["ano_dado", "texto"] for p in parts
    )
    assert check_dataset(dataset) == []


# --- the dataset as a whole: the shape of regularidade-corpo-docente ------------------


def test_dataset_com_43_arquivos_iguais_e_4_diferentes(tmp_path) -> None:
    """``Ano`` repeats the partition in 43 files and has a stray 2014 in 4."""
    writer, dataset = _writer(tmp_path)
    stray = {2015, 2016, 2017, 2018}
    for i, year in enumerate(range(1980, 2027)):
        values = [year, year, 2014] if year in stray else [year, year, year]
        writer.write_polars(
            pl.DataFrame({"Ano": values, "valor": [1, 2, 3]}),
            None,
            partitions={"ano": year},
            file_key_name=f"f{i}",
        )
    files = list(dataset.rglob("*.parquet"))
    assert len(files) == 47
    assert {tuple(pq.ParquetFile(f).schema_arrow.names) for f in files} == {
        ("ano_dado", "valor")
    }
    rows = _view(dataset, "ano, ano_dado")
    assert len(rows) == 47 * 3
    assert sum(1 for ano, dado in rows if ano != dado) == 4
    assert {(a, d) for a, d in rows if a != d} == {(y, 2014) for y in stray}
    assert check_dataset(dataset) == []
    assert (
        scan_dataset(dataset)
        .filter(pl.col("ano") != pl.col("ano_dado"))
        .collect()
        .height
        == 4
    )


def test_dataset_com_ano_exato_em_poucos_arquivos_tem_a_visao_completa(
    tmp_path,
) -> None:
    writer, dataset = _writer(tmp_path)
    for i, (year, values) in enumerate(
        [(2020, [2020]), (2021, [2021]), (2022, ["2022/2023"]), (2023, [2023])]
    ):
        writer.write_polars(
            pl.DataFrame({"ano": values, "valor": [i]}),
            None,
            partitions={"ano": year},
            file_key_name=f"f{i}",
        )
    assert _view(dataset, "ano, ano_dado") == [
        (2020, None),
        (2021, None),
        (2022, "2022/2023"),
        (2023, None),
    ]
    assert check_dataset(dataset) == []


def test_visao_une_as_colunas_dos_arquivos(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    writer.write_polars(
        pl.DataFrame({"a": [1]}), None, partitions={"ano": 2020}, file_key_name="x"
    )
    writer.write_polars(
        pl.DataFrame({"a": [2], "nova": ["z"]}),
        None,
        partitions={"ano": 2021},
        file_key_name="y",
    )
    assert "union_by_name = true" in duckdb_view_sql(dataset, "v")
    assert _view(dataset, "ano, a, nova") == [(2020, 1, None), (2021, 2, "z")]


def test_check_dataset_acusa_coluna_escondida_pela_visao(tmp_path, monkeypatch) -> None:
    writer, dataset = _writer(tmp_path)
    writer.write_polars(
        pl.DataFrame({"a": [1]}), None, partitions={"ano": 2020}, file_key_name="x"
    )
    writer.write_polars(
        pl.DataFrame({"a": [2], "nova": ["z"]}),
        None,
        partitions={"ano": 2021},
        file_key_name="y",
    )
    assert check_dataset(dataset) == []
    original = lake_mod.duckdb_view_sql
    monkeypatch.setattr(
        lake_mod,
        "duckdb_view_sql",
        lambda *a, **k: original(*a, **k).replace(", union_by_name = true", ""),
    )
    errors = check_dataset(dataset)
    assert any("the view hides 1 column(s)" in e and "'nova'" in e for e in errors), (
        errors
    )


# --- grouped files --------------------------------------------------------------------


def _members(tmp_path: Path, data, prefix: str = "m") -> list[GroupMember]:
    raw = tmp_path / "raw"
    raw.mkdir(exist_ok=True)
    out = []
    for i, frame in enumerate(data):
        src = raw / f"{prefix}{i}.csv"
        src.write_text(f"{prefix}{i}")
        out.append(GroupMember(src, frame, columns={"uf": f"u{i}"}))
    return out


def _grouped(dataset: Path, select: str) -> list[tuple]:
    return _view(dataset, select)


@pytest.mark.parametrize("kind", ["polars", "lazy", "path", "duck"])
def test_write_group_membros_que_decidem_diferente(tmp_path, kind) -> None:
    """One member renames ``ano``; the other drops it. The group still writes."""
    writer, dataset = _writer(tmp_path)
    differing = pl.DataFrame({"ano": ["2007/2008", "2007/2008"], "v": [1, 2]})
    same = pl.DataFrame({"ano": [2007], "v": [3]})
    pq_path = tmp_path / "in.parquet"
    differing.write_parquet(pq_path)
    pq_same = tmp_path / "same.parquet"
    same.write_parquet(pq_same)
    data = {
        "polars": [differing, same],
        "lazy": [differing.lazy(), same.lazy()],
        "path": [pq_path, pq_same],
        "duck": [
            DuckSource(f"SELECT * FROM read_parquet('{pq_path}')"),
            DuckSource(f"SELECT * FROM read_parquet('{pq_same}')"),
        ],
    }[kind]
    writer.write_group("g", _members(tmp_path, data), partitions={"ano": 2007})
    assert "ano" not in _columns(dataset)
    assert _view(dataset, "ano, uf, ano_dado, v") == [
        (2007, "u0", "2007/2008", 1),
        (2007, "u0", "2007/2008", 2),
        (2007, "u1", None, 3),
    ]
    note = json.loads(_footer(_only(dataset))[META_PARTITION_RENAMED])
    assert note == {"ano": {"to": "ano_dado", "partition": "ano"}}
    assert check_dataset(dataset) == []


def test_write_group_membro_novo_sem_a_coluna_e_existente_com_ela(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    parts = {"ano": 2007}
    writer.write_group(
        "g",
        _members(
            tmp_path,
            [
                pl.DataFrame({"ano": ["a/b"], "v": [1]}),
                pl.DataFrame({"ano": [2007], "v": [2]}),
            ],
        ),
        partitions=parts,
    )
    # a third member, without the column, joins the carried file that has it
    members = _members(
        tmp_path,
        [
            pl.DataFrame({"ano": ["a/b"], "v": [1]}),
            pl.DataFrame({"ano": [2007], "v": [2]}),
            pl.DataFrame({"ano": [2007], "v": [3]}),
        ],
    )
    writer.write_group("g", members, partitions=parts)
    assert _view(dataset, "uf, ano_dado, v") == [
        ("u0", "a/b", 1),
        ("u1", None, 2),
        ("u2", None, 3),
    ]
    # and a new member with it joins a carried file that lacks the column
    writer2, dataset2 = _writer(tmp_path / "other")
    writer2.write_group(
        "g",
        _members(tmp_path, [pl.DataFrame({"ano": [2007], "v": [1]})], "n"),
        partitions=parts,
    )
    assert "ano_dado" not in _columns(dataset2)
    writer2.write_group(
        "g",
        _members(
            tmp_path,
            [
                pl.DataFrame({"ano": [2007], "v": [1]}),
                pl.DataFrame({"ano": ["x/y"], "v": [2]}),
            ],
            "n",
        ),
        partitions=parts,
    )
    assert _view(dataset2, "uf, ano_dado, v") == [("u0", None, 1), ("u1", "x/y", 2)]


def test_write_group_a_nota_sai_com_o_membro_que_renomeava(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    parts = {"ano": 2007}
    writer.write_group(
        "g",
        _members(
            tmp_path,
            [pl.DataFrame({"ano": ["a/b"], "v": [1]}), pl.DataFrame({"v": [2]})],
        ),
        partitions=parts,
    )
    entries = json.loads(_footer(_only(dataset))[META_MEMBERS])
    assert {k: "partition_renamed" in e for k, e in entries.items()} == {
        "m0": True,
        "m1": False,
    }
    assert META_PARTITION_RENAMED in _footer(_only(dataset))
    members = _members(
        tmp_path, [pl.DataFrame({"ano": [2007], "v": [1]}), pl.DataFrame({"v": [2]})]
    )
    members[0].src.write_text("changed")  # a new version of the raw file
    writer.write_group("g", members, partitions=parts)
    assert META_PARTITION_RENAMED not in _footer(_only(dataset))
    assert "ano_dado" not in _columns(dataset)


def test_write_group_schema_com_nome_que_colide_vai_para_o_nome_renomeado(
    tmp_path, caplog
) -> None:
    writer, dataset = _writer(tmp_path)
    members = _members(
        tmp_path,
        [pl.DataFrame({"Ano": [2007], "v": [1]}), pl.DataFrame({"v": [2]})],
    )
    with caplog.at_level(logging.WARNING, logger="quantilica.analytics.lake"):
        writer.write_group(
            "g", members, partitions={"ano": 2007}, schema={"Ano": "BIGINT"}
        )
    assert "Ano" not in _columns(dataset)
    assert _view(dataset, "uf, ano_dado") == [("u0", 2007), ("u1", None)]
    assert any("schema column 'Ano' collides" in r.message for r in caplog.records)
    with pytest.raises(ValueError, match="schema cannot declare"):
        writer.write_group(
            "h",
            _members(tmp_path, [pl.DataFrame({"v": [1]})], "z"),
            partitions={"ano": 2007},
            schema={"ano": "BIGINT"},
        )


def test_write_group_coluna_que_repete_a_particao_sai(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    writer.write_group(
        "g",
        _members(tmp_path, [pl.DataFrame({"ano": [2007, 2007], "v": [1, 2]})]),
        partitions={"ano": 2007},
    )
    assert _columns(dataset)[:1] == ["v"]
    assert META_PARTITION_RENAMED not in _footer(_only(dataset))


def test_write_member_nota_e_refeita_pelos_membros_que_ficam(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    raw = tmp_path / "raw"
    raw.mkdir()
    srcs = []
    for i in range(2):
        srcs.append(raw / f"m{i}.csv")
        srcs[-1].write_text(str(i))

    def put(i: int, frame: pl.DataFrame) -> None:
        writer.write_member(
            frame,
            srcs[i],
            group_key="g",
            partitions={"ano": 2007},
            member_columns={"uf": f"u{i}"},
        )

    put(0, pl.DataFrame({"ano": ["2007/2008"], "v": [0]}))
    put(1, pl.DataFrame({"v": [1]}))
    assert json.loads(_footer(_only(dataset))[META_PARTITION_RENAMED]) == {
        "ano": {"to": "ano_dado", "partition": "ano"}
    }
    assert _view(dataset, "uf, ano_dado") == [("u0", "2007/2008"), ("u1", None)]
    srcs[0].write_text("changed")  # a new version of the raw file
    put(0, pl.DataFrame({"ano": [2007], "v": [0]}))  # replaced: no rename now
    assert META_PARTITION_RENAMED not in _footer(_only(dataset))


# --- member columns that differ from a data column only in case -----------------------


def test_write_member_recusa_UF_ao_lado_de_uf(tmp_path) -> None:
    writer, _ = _writer(tmp_path)
    src = tmp_path / "m.csv"
    src.write_text("x")
    with pytest.raises(LakeError, match="ignoring case"):
        writer.write_member(
            pl.DataFrame({"UF": ["SP"], "v": [1]}),
            src,
            group_key="g",
            partitions={"ano": 2007},
            member_columns={"uf": "sp"},
        )
    # the exact name keeps its behaviour: the member's value wins
    writer.write_member(
        pl.DataFrame({"uf": ["XX"], "v": [1]}),
        src,
        group_key="g",
        partitions={"ano": 2007},
        member_columns={"uf": "sp"},
    )


@pytest.mark.parametrize("kind", ["polars", "duck"])
def test_write_group_recusa_UF_ao_lado_de_uf(tmp_path, kind) -> None:
    writer, _ = _writer(tmp_path)
    frame = pl.DataFrame({"UF": ["SP"], "v": [1]})
    pq_path = tmp_path / "in.parquet"
    frame.write_parquet(pq_path)
    data = frame if kind == "polars" else DuckSource(f"SELECT * FROM '{pq_path}'")
    with pytest.raises(LakeError, match="ignoring case"):
        writer.write_group("g", _members(tmp_path, [data]), partitions={"ano": 2007})


# --- check_dataset on files written before the fix ------------------------------------


def _legacy(tmp_path: Path, column: str) -> Path:
    writer, dataset = _writer(tmp_path)
    writer.write_polars(
        pl.DataFrame({"v": [1, 2]}), None, partitions={"ano": 2021}, file_key_name="k"
    )
    path = _only(dataset)
    # ParquetFile reads only physical columns without injecting Hive partitions.
    table = (
        pq.ParquetFile(path)
        .read()
        .append_column(column, pl.Series([2019, 2020]).to_arrow())
    )
    pq.write_table(table.replace_schema_metadata(pq.read_schema(path).metadata), path)
    return dataset


def test_check_dataset_aponta_a_colisao_por_caixa(tmp_path) -> None:
    joined = "\n".join(check_dataset(_legacy(tmp_path, "Ano")))
    assert "collide with a partition key, ignoring case" in joined
    assert "'Ano' (partition 'ano')" in joined


def test_check_dataset_explica_a_particao_none_do_duckdb(tmp_path) -> None:
    dataset = _legacy(tmp_path, "Ano")
    descriptor = DatasetDescriptor.load(dataset)
    files = sorted(dataset.rglob("*.parquet"))
    errors = lake_mod._check_readers(dataset, descriptor, files)
    assert any(
        "partition 'ano' is None" in e and "collides with it ignoring case" in e
        for e in errors
    ), errors


def test_check_dataset_continua_acusando_a_coluna_exata(tmp_path) -> None:
    dataset = _legacy(tmp_path, "ano")
    assert any("stored inside the file" in e for e in check_dataset(dataset))


def test_leitura_ponta_a_ponta_com_polars_e_duckdb(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    for ano, dado in [(2007, "2007/2008"), (2008, "2008/2009")]:
        writer.write_polars(
            pl.DataFrame({"Ano": [dado], "v": [ano]}),
            None,
            partitions={"ano": ano},
            file_key_name=f"k{ano}",
        )
    assert _view(dataset, "ano, ano_dado, v") == [
        (2007, "2007/2008", 2007),
        (2008, "2008/2009", 2008),
    ]
    frame = scan_dataset(dataset).sort("ano").collect()
    assert frame["ano"].to_list() == [2007, 2008]
    assert frame["ano_dado"].to_list() == ["2007/2008", "2008/2009"]
    assert check_dataset(dataset) == []


# --- widening, legacy grouped files, blanks, numbers, SQL literals --------------


@pytest.mark.parametrize(
    ("first", "second", "expected"),
    [
        (pl.Series("ano", ["2019/2020"]), pl.Series("ano", [2018]), "VARCHAR"),
        (
            pl.Series("ano", [1], dtype=pl.Int32),
            pl.Series("ano", [2], dtype=pl.Int64),
            "BIGINT",
        ),
        (
            pl.Series("Ano", [1], dtype=pl.Int32),
            pl.Series("Ano", [2], dtype=pl.Int64),
            "BIGINT",
        ),
    ],
    ids=["varchar_and_bigint", "int32_and_int64", "case_only_int32_and_int64"],
)
def test_write_group_coluna_renomeada_com_tipos_diferentes(
    tmp_path, first, second, expected
) -> None:
    writer, dataset = _writer(tmp_path)
    members = _members(
        tmp_path,
        [
            pl.DataFrame([first, pl.Series("v", [1])]),
            pl.DataFrame([second, pl.Series("v", [2])]),
        ],
    )
    writer.write_group("g", members, partitions={"ano": 2019})
    conn = duckdb.connect()
    conn.execute(duckdb_view_sql(dataset, "v"))
    kind = conn.execute("SELECT typeof(ano_dado) FROM v LIMIT 1").fetchone()[0]
    assert kind == expected
    assert [
        r[0]
        for r in conn.execute("SELECT ano_dado::VARCHAR FROM v ORDER BY uf").fetchall()
    ] == [
        str(first[0]),
        str(second[0]),
    ]
    assert check_dataset(dataset) == []


def _add_column(dataset: Path, name: str, values: list) -> None:
    """A file from before the rule: the same footer, plus a column."""
    path = _only(dataset)
    # ParquetFile reads only physical columns without injecting Hive partitions.
    table = (
        pq.ParquetFile(path).read().append_column(name, pl.Series(values).to_arrow())
    )
    pq.write_table(table.replace_schema_metadata(pq.read_schema(path).metadata), path)


@pytest.mark.parametrize("name", ["Ano", "ano"])
def test_write_member_cura_arquivo_agrupado_antigo(tmp_path, name, caplog) -> None:
    writer, dataset = _writer(tmp_path)
    raw = tmp_path / "raw"
    raw.mkdir()
    srcs = [raw / "m0.csv", raw / "m1.csv"]
    for i, src in enumerate(srcs):
        src.write_text(str(i))

    def put(i: int) -> None:
        writer.write_member(
            pl.DataFrame({"v": [i]}),
            srcs[i],
            group_key="g",
            partitions={"ano": 2007},
            member_columns={"uf": f"u{i}"},
        )

    put(0)
    _add_column(dataset, name, [2007])
    assert name in _columns(dataset)
    with caplog.at_level(logging.WARNING, logger="quantilica.analytics.lake"):
        put(1)
    assert name not in _columns(dataset)
    assert [r[0] for r in _view(dataset, "uf")] == ["u0", "u1"]
    assert any("dropping column" in r.message for r in caplog.records)
    assert check_dataset(dataset) == []


@pytest.mark.parametrize("name", ["Ano", "ano"])
def test_write_group_cura_arquivo_agrupado_antigo(tmp_path, name) -> None:
    writer, dataset = _writer(tmp_path)
    parts = {"ano": 2007}
    members = _members(tmp_path, [pl.DataFrame({"v": [1]}), pl.DataFrame({"v": [2]})])
    writer.write_group("g", members, partitions=parts)
    _add_column(dataset, name, [2007, 2007])
    members[1].src.write_text("changed")  # m0 stays, carried from the old file
    members = [
        members[0],
        GroupMember(members[1].src, pl.DataFrame({"v": [3]}), columns={"uf": "u1"}),
    ]
    writer.write_group("g", members, partitions=parts)
    assert name not in _columns(dataset)
    assert _view(dataset, "uf, v") == [("u0", 1), ("u1", 3)]
    assert check_dataset(dataset) == []


def test_nome_com_espaco_nao_colide_para_o_duckdb(tmp_path) -> None:
    frame = pl.DataFrame({" Ano": [1], "ano ": [2], "v": [3]})
    _, dataset = _write(tmp_path, frame)
    assert _columns(dataset) == [" Ano", "ano ", "v"]
    assert META_PARTITION_RENAMED not in _footer(_only(dataset))
    assert _view(dataset, "ano, v") == [(2021, 3)]
    assert check_dataset(dataset) == []


def test_particao_varchar_contra_coluna_numerica_no_duckdb(tmp_path) -> None:
    """The same comparison in SQL (a Parquet member), not only in Polars."""
    writer, dataset = _writer(tmp_path, ["cod"])
    ok, other = tmp_path / "ok.parquet", tmp_path / "other.parquet"
    pl.DataFrame({"cod": [1, 1], "v": [1, 2]}).write_parquet(ok)
    pl.DataFrame({"cod": [1, 2], "v": [3, 4]}).write_parquet(other)
    writer.write_group("a", _members(tmp_path, [ok]), partitions={"cod": "01"})
    writer.write_group("b", _members(tmp_path, [other], "o"), partitions={"cod": "01"})
    names = {
        p.stem: pq.ParquetFile(p).schema_arrow.names for p in dataset.rglob("*.parquet")
    }
    assert "cod_dado" not in names["a"] and "cod_dado" in names["b"]


@pytest.mark.parametrize("value", ["inf", "nan", "1e400"])
def test_particao_que_nao_e_numero_finito_nao_quebra_o_sql(tmp_path, value) -> None:
    writer, dataset = _writer(tmp_path)
    src = _csv(tmp_path, "ano;v\n2021;1\n")
    writer.write_duckdb(src, partitions={"ano": value})
    assert _columns(dataset) == ["ano_dado", "v"]
    pq_path = tmp_path / "in.parquet"
    pl.DataFrame({"ano": [2021.0], "v": [1]}).write_parquet(pq_path)
    writer.write_group("g", _members(tmp_path, [pq_path]), partitions={"ano": value})


def test_numeracao_pode_apontar_originais_diferentes_em_arquivos_diferentes(
    tmp_path,
) -> None:
    writer, dataset = _writer(tmp_path)
    for year, frame in [
        (2020, pl.DataFrame({"ANO": [1], "Ano": [2]})),
        (2021, pl.DataFrame({"Ano": [3]})),
    ]:
        writer.write_polars(
            frame, None, partitions={"ano": year}, file_key_name=f"k{year}"
        )
    notes = {
        p.parent.name: json.loads(_footer(p)[META_PARTITION_RENAMED])
        for p in dataset.rglob("*.parquet")
    }
    assert notes["ano=2020"]["ANO"]["to"] == "ano_dado"
    assert notes["ano=2021"]["Ano"]["to"] == "ano_dado"  # another original, same name


def test_write_member_cura_arquivo_com_colisao_dupla(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    raw = tmp_path / "raw"
    raw.mkdir()
    srcs = [raw / "m0.csv", raw / "m1.csv"]
    for i, src in enumerate(srcs):
        src.write_text(str(i))
    writer.write_member(
        pl.DataFrame({"v": [0]}),
        srcs[0],
        group_key="g",
        partitions={"ano": 2007},
        member_columns={"uf": "u0"},
    )
    _add_column(dataset, "ano", [2007])
    _add_column(dataset, "Ano", [2008])
    writer.write_member(
        pl.DataFrame({"v": [1]}),
        srcs[1],
        group_key="g",
        partitions={"ano": 2007},
        member_columns={"uf": "u1"},
    )
    cols = _columns(dataset)
    assert "ano" not in cols and "Ano" not in cols and "Ano_1" not in cols
    assert _view(dataset, "uf, v") == [("u0", 0), ("u1", 1)]
    assert check_dataset(dataset) == []


def test_write_group_cura_arquivo_com_colisao_dupla(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    parts = {"ano": 2007}
    members = _members(tmp_path, [pl.DataFrame({"v": [1]}), pl.DataFrame({"v": [2]})])
    writer.write_group("g", members, partitions=parts)
    _add_column(dataset, "ano", [2007, 2007])
    _add_column(dataset, "Ano", [2008, 2008])
    members[1].src.write_text("changed")
    members = [
        members[0],
        GroupMember(members[1].src, pl.DataFrame({"v": [3]}), columns={"uf": "u1"}),
    ]
    writer.write_group("g", members, partitions=parts)
    cols = _columns(dataset)
    assert "ano" not in cols and "Ano" not in cols and "Ano_1" not in cols
    assert _view(dataset, "uf, v") == [("u0", 1), ("u1", 3)]
    assert check_dataset(dataset) == []
