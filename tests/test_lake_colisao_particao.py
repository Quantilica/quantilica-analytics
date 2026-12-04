"""Data columns that collide, ignoring case, with a Hive partition key.

DuckDB matches column names without regard to case, so with
``hive_partitioning`` the value of ``ano=2021`` replaces a data column ``Ano``.
The writer drops the column when it repeats the partition and renames it
(``ano_dado``) when it carries something else.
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

from quantilica.analytics import (
    DataContract,
    Field,
    LakeWriter,
    check_dataset,
    duckdb_view_sql,
    scan_dataset,
)
from quantilica.analytics.lake import (
    META_PARTITION_RENAMED,
    GroupMember,
    LakeError,
)


def _writer(
    tmp_path: Path, keys: list[str] | None = None, **kwargs
) -> tuple[LakeWriter, Path]:
    keys = ["ano"] if keys is None else keys
    dataset = tmp_path / "lake" / "inep" / "ds"
    types = {k: "int" if k == "ano" else "varchar" for k in keys}
    descriptor = DatasetDescriptor(
        source_id="inep",
        dataset_id="ds",
        alias="ds",
        partition_keys=keys,
        partition_types=types,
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


def _lazy(frame: pl.DataFrame, lazy: bool):
    return frame.lazy() if lazy else frame


@pytest.fixture(params=[False, True], ids=["DataFrame", "LazyFrame"])
def lazy(request) -> bool:
    return request.param


# --- redundant: the column repeats the partition ------------------------------------


@pytest.mark.parametrize(
    "name", ["Ano", "ANO", "ano", " Ano", "aNo"], ids=lambda n: repr(n)
)
@pytest.mark.parametrize(
    "values",
    [
        pl.Series([2021, 2021]),
        pl.Series(["2021", " 2021 "]),
        pl.Series([2021.0, 2021.0]),
        pl.Series(["2021.0", "2021"]),
        pl.Series([2021, None]),
        pl.Series([None, None], dtype=pl.Int64),
    ],
    ids=["int", "str", "float", "str_.0", "with_null", "all_null"],
)
def test_coluna_que_repete_a_particao_sai(tmp_path, lazy, name, values) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame({name: values, "valor": [1, 2]})
    writer.write_polars(
        _lazy(frame, lazy), None, partitions={"ano": 2021}, file_key_name="k"
    )
    assert _columns(dataset) == ["valor"]
    assert META_PARTITION_RENAMED not in _footer(_only(dataset))
    assert _view(dataset, "ano, valor") == [(2021, 1), (2021, 2)]
    assert check_dataset(dataset) == []


# --- differing: the column is data and must survive ----------------------------------


def test_ano_com_faixa_vira_ano_dado(tmp_path, lazy, caplog) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame({"Ano": ["2007/2008", "2007/2008"], "taxa": [1.5, 2.5]})
    with caplog.at_level(logging.WARNING, logger="quantilica.analytics.lake"):
        writer.write_polars(
            _lazy(frame, lazy), None, partitions={"ano": 2007}, file_key_name="k"
        )
    assert _columns(dataset) == ["ano_dado", "taxa"]
    assert _view(dataset, "ano, ano_dado, taxa") == [
        (2007, "2007/2008", 1.5),
        (2007, "2007/2008", 2.5),
    ]
    note = json.loads(_footer(_only(dataset))[META_PARTITION_RENAMED])
    assert note == {"Ano": {"to": "ano_dado", "partition": "ano", "differing_rows": 2}}
    (record,) = [r for r in caplog.records if "collides with partition" in r.message]
    assert "'Ano'" in record.message and "'ano'" in record.message
    assert "2 row(s)" in record.message and "'ano_dado'" in record.message
    assert check_dataset(dataset) == []


def test_ano_diferente_da_particao_so_em_algumas_linhas(tmp_path, lazy) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame({"Ano": [2014, 2016, 2016, None], "v": [1, 2, 3, 4]})
    writer.write_polars(
        _lazy(frame, lazy), None, partitions={"ano": 2016}, file_key_name="k"
    )
    assert _view(dataset, "ano, ano_dado, v") == [
        (2016, 2014, 1),
        (2016, 2016, 2),
        (2016, 2016, 3),
        (2016, None, 4),
    ]
    note = json.loads(_footer(_only(dataset))[META_PARTITION_RENAMED])
    assert note["Ano"]["differing_rows"] == 1


def test_ano_exato_que_difere_nao_e_mais_descartado(tmp_path, lazy) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame({"ano": [2019, 2020], "v": [1, 2]})
    writer.write_polars(
        _lazy(frame, lazy), None, partitions={"ano": 2021}, file_key_name="k"
    )
    assert _columns(dataset) == ["ano_dado", "v"]
    assert _view(dataset, "ano, ano_dado") == [(2021, 2019), (2021, 2020)]
    assert check_dataset(dataset) == []


def test_ano_exato_igual_a_particao_sai(tmp_path, lazy) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame({"ano": [2021, 2021], "v": [1, 2]})
    writer.write_polars(
        _lazy(frame, lazy), None, partitions={"ano": 2021}, file_key_name="k"
    )
    assert _columns(dataset) == ["v"]


def test_nome_ocupado_acrescenta_sufixo(tmp_path, lazy) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame(
        {"Ano": ["2007/2008"], "ANO_DADO": ["x"], "ano_dado_2": ["y"], "v": [1]}
    )
    writer.write_polars(
        _lazy(frame, lazy), None, partitions={"ano": 2007}, file_key_name="k"
    )
    assert _columns(dataset) == ["ano_dado_3", "ANO_DADO", "ano_dado_2", "v"]


def test_varias_colunas_e_varias_chaves(tmp_path, lazy) -> None:
    writer, dataset = _writer(tmp_path, ["ano", "mes"])
    frame = pl.DataFrame(
        {
            "ANO": [2021, 2021],
            "Mes": [1, 2],  # differs from "01" in one row
            "valor": [10, 20],
        }
    )
    writer.write_polars(
        _lazy(frame, lazy),
        None,
        partitions={"ano": 2021, "mes": "01"},
        file_key_name="k",
    )
    assert _columns(dataset) == ["mes_dado", "valor"]
    assert _view(dataset, "ano, mes, mes_dado, valor") == [
        (2021, "01", 1, 10),
        (2021, "01", 2, 20),
    ]
    note = json.loads(_footer(_only(dataset))[META_PARTITION_RENAMED])
    assert list(note) == ["Mes"] and note["Mes"]["partition"] == "mes"


@pytest.mark.parametrize("data_value", ["1", "01", 1, "1.0"])
def test_mes_com_zero_a_esquerda_e_o_mesmo_valor(tmp_path, data_value) -> None:
    writer, dataset = _writer(tmp_path, ["ano", "mes"])
    frame = pl.DataFrame({"Mes": [data_value], "v": [1]})
    writer.write_polars(
        frame, None, partitions={"ano": 2021, "mes": "01"}, file_key_name="k"
    )
    assert _columns(dataset) == ["v"]


def test_sem_colisao_nada_muda(tmp_path, lazy) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame({"ano_ref": [2020], "v": [1]})
    writer.write_polars(
        _lazy(frame, lazy), None, partitions={"ano": 2021}, file_key_name="k"
    )
    assert _columns(dataset) == ["ano_ref", "v"]
    assert META_PARTITION_RENAMED not in _footer(_only(dataset))


def test_lazyframe_so_e_lido_de_novo_quando_ha_colisao(tmp_path) -> None:
    """The check is one extra pass over the plan, only for a colliding column."""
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

    writer, dataset = _writer(tmp_path)
    writer.write_polars(plan("x"), None, partitions={"ano": 2021}, file_key_name="a")
    assert sum(calls) == 2  # the sink alone
    writer.write_polars(plan("Ano"), None, partitions={"ano": 2021}, file_key_name="b")
    assert sum(calls) == 4  # the check, then the sink


def test_coluna_aninhada_nao_prova_igualdade(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame({"Ano": [[2021]], "v": [1]})
    writer.write_polars(frame, None, partitions={"ano": 2021}, file_key_name="k")
    assert _columns(dataset) == ["ano_dado", "v"]


def test_so_a_coluna_que_colide_e_vazia(tmp_path) -> None:
    writer, _ = _writer(tmp_path)
    frame = pl.DataFrame({"Ano": [2021]})
    with pytest.raises(LakeError, match="No payload columns"):
        writer.write_polars(frame, None, partitions={"ano": 2021}, file_key_name="k")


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
    writer, dataset = _writer(tmp_path)
    contract = DataContract(
        dataset_id="ds",
        version=1,
        fields=[Field("Ano", pl.Int64), Field("v", pl.Int64)],
    )
    frame = pl.DataFrame({"Ano": [2021], "v": [1]})
    writer.write_polars(
        frame,
        None,
        partitions={"ano": 2021},
        file_key_name="k",
        contract=contract,
    )
    assert _columns(dataset) == ["v"]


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
        "ano": {"to": "ano_dado", "partition": "ano", "differing_rows": 2}
    }
    assert any("collides with partition" in r.message for r in caplog.records)
    assert check_dataset(dataset) == []


def test_csv_ano_exato_que_difere(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    src = _csv(tmp_path, "ano;valor\n2014;1\n2016;2\n")
    writer.write_duckdb(src, partitions={"ano": 2016})
    assert _view(dataset, "ano, ano_dado") == [(2016, "2014"), (2016, "2016")]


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


# --- grouped files -----------------------------------------------------------------


def _group_members(tmp_path: Path, data) -> list[GroupMember]:
    raw = tmp_path / "raw"
    raw.mkdir(exist_ok=True)
    members = []
    for i, frame in enumerate(data):
        src = raw / f"m{i}.csv"
        src.write_text(str(i))
        members.append(GroupMember(src, frame, columns={"uf": f"u{i}"}))
    return members


@pytest.mark.parametrize("kind", ["polars", "lazy", "path", "duck"])
def test_write_group_trata_a_colisao(tmp_path, kind) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame({"Ano": ["2007/2008", "2007/2008"], "v": [1, 2]})
    parquet = tmp_path / "in.parquet"
    frame.write_parquet(parquet)
    from quantilica.analytics.lake import DuckSource

    data = {
        "polars": frame,
        "lazy": frame.lazy(),
        "path": parquet,
        "duck": DuckSource(f"SELECT * FROM read_parquet('{parquet}')"),
    }[kind]
    writer.write_group("g", _group_members(tmp_path, [data]), partitions={"ano": 2007})
    cols = _columns(dataset)
    assert "Ano" not in cols and "ano_dado" in cols
    assert json.loads(_footer(_only(dataset))[META_PARTITION_RENAMED]) == {
        "Ano": {"to": "ano_dado", "partition": "ano", "differing_rows": 2}
    }
    assert _view(dataset, "ano, ano_dado, v")[0][:2] == (2007, "2007/2008")


def test_write_group_coluna_que_repete_a_particao_sai(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    frame = pl.DataFrame({"ANO": [2007, 2007], "v": [1, 2]})
    writer.write_group("g", _group_members(tmp_path, [frame]), partitions={"ano": 2007})
    assert "ANO" not in _columns(dataset) and "ano_dado" not in _columns(dataset)
    assert META_PARTITION_RENAMED not in _footer(_only(dataset))


def test_write_member_trata_a_colisao_e_acumula_a_nota(tmp_path) -> None:
    writer, dataset = _writer(tmp_path)
    raw = tmp_path / "raw"
    raw.mkdir()
    for i, ano in enumerate(["2007/2008", "2007/2009"]):
        src = raw / f"m{i}.csv"
        src.write_text(str(i))
        writer.write_member(
            pl.DataFrame({"Ano": [ano], "v": [i]}),
            src,
            group_key="g",
            partitions={"ano": 2007},
            member_columns={"uf": f"u{i}"},
        )
    assert _view(dataset, "ano_dado, v") == [("2007/2008", 0), ("2007/2009", 1)]
    note = json.loads(_footer(_only(dataset))[META_PARTITION_RENAMED])
    assert note["Ano"]["to"] == "ano_dado"


# --- check_dataset on files written before the fix ------------------------------------


def _legacy(tmp_path: Path, column: str) -> Path:
    writer, dataset = _writer(tmp_path)
    writer.write_polars(
        pl.DataFrame({"v": [1, 2]}), None, partitions={"ano": 2021}, file_key_name="k"
    )
    path = _only(dataset)
    table = pq.read_table(path).append_column(
        column, pl.Series([2019, 2020]).to_arrow()
    )
    pq.write_table(table.replace_schema_metadata(pq.read_schema(path).metadata), path)
    return dataset


def test_check_dataset_aponta_a_colisao_por_caixa(tmp_path) -> None:
    dataset = _legacy(tmp_path, "Ano")
    errors = check_dataset(dataset)
    joined = "\n".join(errors)
    assert "collide with a partition key, ignoring case" in joined
    assert "'Ano' (partition 'ano')" in joined


def test_check_dataset_explica_a_particao_none_do_duckdb(tmp_path) -> None:
    dataset = _legacy(tmp_path, "Ano")
    # The footer check reports first and stops the run; drop only that check to
    # see the reader's message, as a dataset without the footer error would.
    import quantilica.analytics.lake as lake

    descriptor = DatasetDescriptor.load(dataset)
    files = sorted(dataset.rglob("*.parquet"))
    errors = lake._check_readers(dataset, descriptor, files)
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
