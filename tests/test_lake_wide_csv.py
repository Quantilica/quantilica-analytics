"""Fallback automático para Polars em CSVs ultra-largos sem contrato em write_duckdb."""

from __future__ import annotations

import zipfile
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake as lake_mod
from quantilica.analytics.lake import (
    DataContract,
    Field,
    LakeError,
    LakeWriter,
)


def _descriptor(dataset: str = "wide") -> DatasetDescriptor:
    return DatasetDescriptor(
        source_id="src",
        dataset_id=dataset,
        alias=dataset,
        partition_keys=("ano",),
        partition_types={"ano": "int"},
    )


def _write_csv(path: Path, lines: list[str], *, encoding: str = "utf-8") -> Path:
    path.write_text("\n".join(lines) + "\n", encoding=encoding)
    return path


def _fail_duck(*args, **kwargs):
    raise AssertionError("DuckDB não deveria ser aberto para CSV ultra-largo elegível")


def test_wide_csv_routes_to_polars_without_opening_duckdb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 10)
    monkeypatch.setattr(LakeWriter, "_duck", _fail_duck)

    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    cols = ["ANO", "Código", "Codigo", "Município"] + [f"C{i}" for i in range(8)]
    csv_path = _write_csv(
        raw_dir / "dados.csv",
        [
            "|".join(cols),
            "|".join(["2004", "1", "a", "São Paulo"] + ["s"] * 8),
            "|".join(["2004", "", "b", "Rondônia"] + ["n"] * 8),
        ],
        encoding="latin-1",
    )
    zp = raw_dir / "dados.zip"
    with zipfile.ZipFile(zp, "w") as zf:
        zf.write(csv_path, arcname="DADOS/CENSOESC_2004.CSV")

    writer = LakeWriter(tmp_path / "lake", _descriptor())
    res = writer.write_duckdb(
        zp,
        partitions={"ano": 2004},
        separator="|",
        encoding="latin-1",
        file_key_name="censo_2004",
        converter="test 1.0",
    )

    assert res.status == "converted"
    assert res.rows == 2
    assert len(res.outputs) == 1
    out = res.outputs[0]
    pf = pq.ParquetFile(out)
    # ANO -> ano -> descartado por colisão exata com a partição ano=2004;
    # duplicata Código / Codigo desambiguada por _unique_names (nunca _duplicated_0).
    assert pf.schema_arrow.names == [
        "codigo",
        "codigo_2",
        "municipio",
        *[f"c{i}" for i in range(8)],
    ]
    assert all(str(f.type) == "string" for f in pf.schema_arrow)
    meta = pf.schema_arrow.metadata or {}
    assert meta[b"quantilica.origin_file"] == b"dados.zip"
    assert meta[b"quantilica.converter"] == b"test 1.0"
    df = pl.read_parquet(out)
    assert df["codigo"].to_list() == ["1", None]
    assert df["municipio"].to_list() == ["São Paulo", "Rondônia"]


def test_wide_csv_matches_duckdb_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cols = ["ANO", "Código", "Codigo", "UF", "V1", "V2", "V3", "V4", "V5", "V6"]
    lines = [
        "|".join(cols),
        "|".join(["2004", "10", "10", "RO", "s", "", "n", "x", "1", "a"]),
        "|".join(["2004", "20", "", "SP", "", "n", "s", "y", "2", "b"]),
    ]
    csv_path = _write_csv(tmp_path / "amostra.csv", lines, encoding="latin-1")

    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 10_000)
    w_duck = LakeWriter(tmp_path / "lake_duck", _descriptor())
    r_duck = w_duck.write_duckdb(
        csv_path,
        partitions={"ano": 2004},
        separator="|",
        encoding="latin-1",
        rename={"uf": "sigla_uf"},
    )

    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 10)
    monkeypatch.setattr(LakeWriter, "_duck", _fail_duck)
    w_polars = LakeWriter(tmp_path / "lake_polars", _descriptor())
    r_polars = w_polars.write_duckdb(
        csv_path,
        partitions={"ano": 2004},
        separator="|",
        encoding="latin-1",
        rename={"uf": "sigla_uf"},
    )

    assert r_duck.rows == r_polars.rows == 2
    d_pf = pq.ParquetFile(r_duck.outputs[0])
    p_pf = pq.ParquetFile(r_polars.outputs[0])
    assert d_pf.schema_arrow.names == p_pf.schema_arrow.names
    assert [str(f.type) for f in d_pf.schema_arrow] == [
        str(f.type) for f in p_pf.schema_arrow
    ]
    assert pl.read_parquet(r_duck.outputs[0]).equals(
        pl.read_parquet(r_polars.outputs[0]), null_equal=True
    )


def test_wide_csv_missing_required_raises_before_duckdb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 5)
    monkeypatch.setattr(LakeWriter, "_duck", _fail_duck)

    csv_path = _write_csv(
        tmp_path / "ruins.csv",
        ["A|B|C|D|E", "1|2|3|4|5"],
    )
    writer = LakeWriter(tmp_path / "lake", _descriptor())
    with pytest.raises(LakeError, match="missing \\['obrigatoria'\\]"):
        writer.write_duckdb(
            csv_path,
            partitions={"ano": 2004},
            separator="|",
            required=("obrigatoria",),
        )


def test_wide_csv_header_only_and_skip_and_bom(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 5)
    monkeypatch.setattr(LakeWriter, "_duck", _fail_duck)

    csv_path = tmp_path / "vazio.csv"
    csv_path.write_text("titulo lixo\n\ufeffA;B;C;D;E\n", encoding="utf-8")

    writer = LakeWriter(tmp_path / "lake", _descriptor())
    res = writer.write_duckdb(
        csv_path,
        partitions={"ano": 2024},
        separator=";",
        encoding="utf-8",
        skip=1,
    )
    assert res.rows == 0
    assert pq.ParquetFile(res.outputs[0]).schema_arrow.names == [
        "a",
        "b",
        "c",
        "d",
        "e",
    ]


def test_non_eligible_csv_stays_on_duckdb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 5)
    calls = 0
    orig_duck = LakeWriter._duck

    def spy_duck(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        return orig_duck(self, *args, **kwargs)

    monkeypatch.setattr(LakeWriter, "_duck", spy_duck)
    csv_path = _write_csv(tmp_path / "dados.csv", ["A|B|C|D|E", "1|2|3|4|5"])
    writer = LakeWriter(tmp_path / "lake", _descriptor())

    # 1) contrato Python legado -> DuckDB
    calls = 0
    writer.write_duckdb(
        csv_path,
        partitions={"ano": 2024},
        separator="|",
        contract=DataContract("wide", [Field("a", pl.String)]),
        file_key_name="k1",
    )
    assert calls == 1

    # 2) quote="" -> DuckDB
    calls = 0
    writer.write_duckdb(
        csv_path,
        partitions={"ano": 2024},
        separator="|",
        quote="",
        file_key_name="k1b",
    )
    assert calls == 1

    # 2) sem cabeçalho -> DuckDB
    calls = 0
    writer.write_duckdb(
        csv_path,
        partitions={"ano": 2024},
        separator="|",
        header=False,
        names=("a", "b", "c", "d", "e"),
        file_key_name="k2",
    )
    assert calls == 1

    # 3) parallel=False -> DuckDB
    calls = 0
    writer.write_duckdb(
        csv_path,
        partitions={"ano": 2024},
        separator="|",
        parallel=False,
        file_key_name="k3",
    )
    assert calls == 1

    # 4) escape diferente de quote -> DuckDB
    calls = 0
    writer.write_duckdb(
        csv_path,
        partitions={"ano": 2024},
        separator="|",
        quote='"',
        escape="\\",
        file_key_name="k4",
    )
    assert calls == 1


def test_real_threshold_routes_1000_columns_to_polars(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(LakeWriter, "_duck", _fail_duck)
    cols = [f"C{i}" for i in range(1000)]
    csv_path = _write_csv(
        tmp_path / "mil.csv",
        ["|".join(cols), "|".join(["x"] * 1000)],
    )
    writer = LakeWriter(tmp_path / "lake", _descriptor())
    res = writer.write_duckdb(csv_path, partitions={"ano": 2024}, separator="|")
    assert res.rows == 1
    assert len(pq.ParquetFile(res.outputs[0]).schema_arrow.names) == 1000


def test_wide_csv_with_typed_contract_routes_to_polars_and_omits_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json

    cols = ["Q6_7", "Q67", "V_DEC"] + [f"C{i}" for i in range(7)]
    lines = [
        "|".join(cols),
        "|".join(["01", "02", "12,50"] + ["s"] * 7),
        "|".join(["03", "", "1,25"] + ["n"] * 7),
    ]
    csv_path = _write_csv(tmp_path / "tipado.csv", lines, encoding="latin-1")
    toml = "\n".join(
        [
            "[dataset]",
            'id = "wide"',
            "contract_version = 2",
            'colunas_extras = "erro"',
            "",
            "[[coluna]]",
            'nome = "item_a"',
            'nome_na_fonte = ["Q6_7"]',
            'tipo = "string"',
            'descricao = "Primeira."',
            "",
            "[[coluna]]",
            'nome = "item_b"',
            'nome_na_fonte = ["Q67"]',
            'tipo = "string"',
            'descricao = "Segunda."',
            "",
            "[[coluna]]",
            'nome = "v_dec"',
            'nome_na_fonte = ["V_DEC"]',
            'tipo = "decimal(10,2)"',
            'separador_decimal = ","',
            'descricao = "Valor."',
            "",
            "[[coluna]]",
            'nome = "ausente_da_era"',
            'nome_na_fonte = ["AUSENTE"]',
            'tipo = "int32"',
            'descricao = "Ausente."',
            *[
                (
                    f'\n[[coluna]]\nnome = "c{i}"\nnome_na_fonte = ["C{i}"]\n'
                    f'tipo = "string"\ndescricao = "Col {i}."'
                )
                for i in range(7)
            ],
        ]
    )
    contract = DataContract.from_toml(toml)

    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 10_000)
    r_duck = LakeWriter(tmp_path / "lake_duck", _descriptor()).write_duckdb(
        csv_path,
        partitions={"ano": 2004},
        separator="|",
        encoding="latin-1",
        contract=contract,
    )

    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 10)
    monkeypatch.setattr(LakeWriter, "_duck", _fail_duck)
    r_polars = LakeWriter(tmp_path / "lake_polars", _descriptor()).write_duckdb(
        csv_path,
        partitions={"ano": 2004},
        separator="|",
        encoding="latin-1",
        contract=contract,
    )

    assert r_duck.rows == r_polars.rows == 2
    p_pf = pq.ParquetFile(r_polars.outputs[0])
    d_pf = pq.ParquetFile(r_duck.outputs[0])
    assert p_pf.schema_arrow.names == d_pf.schema_arrow.names
    assert "ausente_da_era" not in p_pf.schema_arrow.names
    assert [str(f.type) for f in p_pf.schema_arrow] == [
        str(f.type) for f in d_pf.schema_arrow
    ]
    meta = {k.decode(): v.decode() for k, v in p_pf.schema_arrow.metadata.items()}
    assert meta["quantilica.schema_version"] == "2"
    assert json.loads(meta["quantilica.missing_columns"]) == ["ausente_da_era"]
    assert pl.read_parquet(r_polars.outputs[0]).equals(
        pl.read_parquet(r_duck.outputs[0]), null_equal=True
    )


def test_wide_csv_typed_exact_dup_header_stays_on_duckdb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 4)
    calls = 0
    orig_duck = LakeWriter._duck

    def spy_duck(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        return orig_duck(self, *args, **kwargs)

    monkeypatch.setattr(LakeWriter, "_duck", spy_duck)
    csv_path = _write_csv(tmp_path / "dup.csv", ["A|A|B|C", "1|2|3|4"])
    toml = (
        '[dataset]\nid = "wide"\ncontract_version = 2\n'
        '[[coluna]]\nnome = "a"\nnome_na_fonte = ["A"]\n'
        'tipo = "string"\ndescricao = "A."\n'
        '[[coluna]]\nnome = "b"\nnome_na_fonte = ["B"]\n'
        'tipo = "string"\ndescricao = "B."\n'
        '[[coluna]]\nnome = "c"\nnome_na_fonte = ["C"]\n'
        'tipo = "string"\ndescricao = "C."\n'
    )
    with pytest.raises(LakeError):
        LakeWriter(tmp_path / "lake", _descriptor()).write_duckdb(
            csv_path,
            partitions={"ano": 2024},
            separator="|",
            contract=DataContract.from_toml(toml),
        )
    assert calls == 1


def test_conform_polars_wide_eager_matches_narrow_and_streams_row_groups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from quantilica.analytics import lake_parquet, lake_tipos

    toml = "\n".join(
        [
            "[dataset]",
            'id = "wide"',
            "contract_version = 2",
            'colunas_extras = "manter_normalizada"',
            "max_invalid_frac = 0.5",
            "[[coluna]]",
            'nome = "dt"',
            'nome_na_fonte = ["DT"]',
            'tipo = "date"',
            'formato = "dmy"',
            'descricao = "Data."',
            "[[coluna]]",
            'nome = "val"',
            'nome_na_fonte = ["VAL"]',
            'tipo = "decimal(12,4)"',
            'separador_decimal = ","',
            'descricao = "Valor."',
            "[[coluna]]",
            'nome = "cod"',
            'nome_na_fonte = ["COD"]',
            'tipo = "string"',
            'limpeza = "digitos"',
            "tamanho = 5",
            'descricao = "Codigo."',
            "[[coluna]]",
            'nome = "ausente"',
            'nome_na_fonte = ["AUSENTE"]',
            'tipo = "int32"',
            'descricao = "Ausente."',
        ]
    )
    contract = DataContract.from_toml(toml)
    df = pl.DataFrame(
        {
            "DT": ["01/02/2024", "99/99/2024", "03/04/2024", "05/06/2024"],
            "VAL": ["10,5", "2,99E-2", "ruido", "1.234,5000"],
            "COD": ["001", "12-3", "abc", "45"],
            "EXTRA COL": ["x", "y", "z", "w"],
            "bbox_minx": ["-46.6", "-47.0", "bad", "0.0"],
            "geom_status": ["ok", "ok", "ok", "ok"],
        }
    )

    monkeypatch.setattr(lake_tipos, "_WIDE_EAGER_COLS", 10_000)
    narrow = lake_tipos.conform_polars(df, contract)

    monkeypatch.setattr(lake_tipos, "_WIDE_EAGER_COLS", 2)
    monkeypatch.setattr(lake_tipos, "_WIDE_BATCH", 2)
    wide = lake_tipos.conform_polars(df, contract)

    assert wide.data.columns == narrow.data.columns
    assert wide.data.schema == narrow.data.schema
    assert wide.data.equals(narrow.data, null_equal=True)
    assert wide.cast_nulls == narrow.cast_nulls
    assert wide.missing == narrow.missing == ["ausente"]
    assert wide.cast_report == narrow.cast_report

    # Verifica limite de falha + exemplos preservados no modo em lotes
    strict_c = DataContract.from_toml(toml.replace("0.5", "0.0"))
    with pytest.raises(lake_tipos.TiposError, match="val.*ruido"):
        lake_tipos.conform_polars(df, strict_c)

    # Verifica escrita em múltiplos row groups (stream por fatia em DataFrame)
    opts = lake_parquet.ParquetOptions(row_group_size=2)
    monkeypatch.setattr(lake_parquet, "_OPTIONS", opts)
    out = tmp_path / "rg.parquet"
    rows = lake_parquet.write_polars_parquet(
        wide.data, out, {"quantilica.schema_version": "2"}
    )
    assert rows == 4
    pf = pq.ParquetFile(out)
    assert pf.num_row_groups == 2
    assert pf.metadata.metadata[b"quantilica.schema_version"] == b"2"
    assert pl.read_parquet(out).equals(wide.data, null_equal=True)


def test_wide_csv_multibatch_streaming_global_cast_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json

    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 4)
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_BLOCK_BYTES", 256)
    monkeypatch.setattr(LakeWriter, "_duck", _fail_duck)

    rows = ["|".join(["ANO", "COD", "VAL", "TXT"])]
    for i in range(40):
        val = "ruim" if i == 39 else f"{i},50"
        rows.append(f"2024|{i:03d}|{val}|linha_{i:04d}")
    csv_path = _write_csv(tmp_path / "lotes.csv", rows, encoding="latin-1")

    def make_contract(limit: float) -> DataContract:
        return DataContract.from_toml(
            f"[dataset]\nid = 'wide'\ncontract_version = 2\n"
            f"max_invalid_frac = {limit}\n"
            "[[coluna]]\nnome = 'ano'\nnome_na_fonte = ['ANO']\n"
            "tipo = 'int32'\ndescricao = 'A.'\n"
            "[[coluna]]\nnome = 'cod'\nnome_na_fonte = ['COD']\n"
            "tipo = 'string'\ndescricao = 'C.'\n"
            "[[coluna]]\nnome = 'val'\nnome_na_fonte = ['VAL']\n"
            "tipo = 'decimal(10,2)'\nseparador_decimal = ','\ndescricao = 'V.'\n"
            "[[coluna]]\nnome = 'txt'\nnome_na_fonte = ['TXT']\n"
            "tipo = 'string'\ndescricao = 'T.'\n"
        )

    # 1 de 40 = 2.5%: falha com limite 1%, mesmo com a falha só no último lote
    with pytest.raises(LakeError, match="val.*1 de 40.*ruim"):
        LakeWriter(tmp_path / "lake_fail", _descriptor()).write_duckdb(
            csv_path,
            partitions={"ano": 2024},
            separator="|",
            encoding="latin-1",
            contract=make_contract(0.01),
        )
    assert not list((tmp_path / "lake_fail").rglob("*.parquet"))

    # Passa com limite 5%, preservando quantilica.cast_nulls e cast_report
    res = LakeWriter(tmp_path / "lake_ok", _descriptor()).write_duckdb(
        csv_path,
        partitions={"ano": 2024},
        separator="|",
        encoding="latin-1",
        contract=make_contract(0.05),
    )
    assert res.rows == 40
    assert res.cast_nulls == {"val": 1}
    pf = pq.ParquetFile(res.outputs[0])
    meta = {k.decode(): v.decode() for k, v in pf.metadata.metadata.items()}
    assert json.loads(meta["quantilica.cast_nulls"]) == {"val": 1}
    assert json.loads(meta["quantilica.cast_report"])["val"]["tentados"] == 40
    assert pl.read_parquet(res.outputs[0])["val"].null_count() == 1

    # Caminho sem contrato também faz streaming por lotes
    res_raw = LakeWriter(tmp_path / "lake_raw", _descriptor()).write_duckdb(
        csv_path,
        partitions={"ano": 2024},
        separator="|",
        encoding="latin-1",
    )
    assert res_raw.rows == 40
    assert pq.ParquetFile(res_raw.outputs[0]).schema_arrow.names == [
        "cod",
        "val",
        "txt",
    ]


def test_wide_csv_multibatch_partition_clash_both_orders(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import json
    import logging

    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 4)
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_BLOCK_BYTES", 256)
    monkeypatch.setattr(LakeWriter, "_duck", _fail_duck)

    # (a) Lote 1 diverge da partição (ano=2023), lote 2 coincide (ano=2024):
    #     ano_dado precisa permanecer nos dois lotes com contagem real (20).
    rows_a = ["|".join(["ANO", "COD", "VAL", "TXT"])]
    for i in range(40):
        ano = "2023" if i < 20 else "2024"
        rows_a.append(f"{ano}|{i:03d}|{i},50|linha_{i:04d}")
    csv_a = _write_csv(tmp_path / "clash_a.csv", rows_a)
    with caplog.at_level(logging.WARNING, logger="quantilica.analytics.lake"):
        res_a = LakeWriter(tmp_path / "lake_a", _descriptor()).write_duckdb(
            csv_a, partitions={"ano": 2024}, separator="|"
        )
    assert res_a.rows == 40
    pf_a = pq.ParquetFile(res_a.outputs[0])
    assert pf_a.schema_arrow.names == ["ano_dado", "cod", "val", "txt"]
    assert pl.read_parquet(res_a.outputs[0])["ano_dado"].to_list()[:20] == ["2023"] * 20
    assert pl.read_parquet(res_a.outputs[0])["ano_dado"].to_list()[20:] == ["2024"] * 20
    ren_a = json.loads(pf_a.metadata.metadata[b"quantilica.partition_renamed"])
    assert ren_a == {"ano": {"to": "ano_dado", "partition": "ano"}}
    import re

    diffs_a = sum(
        int(m.group(1))
        for rec in caplog.records
        if (m := re.search(r"clash_a:.*differs from it in (\d+) row", rec.message))
    )
    assert diffs_a == 20

    # (b) Lote 1 coincide (ano=2024), lote 2 diverge (ano=2025):
    #     precisa recomeçar com force_keep e gravar ano_dado nos dois lotes (10).
    caplog.clear()
    rows_b = ["|".join(["ANO", "COD", "VAL", "TXT"])]
    for i in range(40):
        ano = "2024" if i < 30 else "2025"
        rows_b.append(f"{ano}|{i:03d}|{i},50|linha_{i:04d}")
    csv_b = _write_csv(tmp_path / "clash_b.csv", rows_b)
    with caplog.at_level(logging.WARNING, logger="quantilica.analytics.lake"):
        res_b = LakeWriter(tmp_path / "lake_b", _descriptor()).write_duckdb(
            csv_b, partitions={"ano": 2024}, separator="|"
        )
    assert res_b.rows == 40
    pf_b = pq.ParquetFile(res_b.outputs[0])
    assert pf_b.schema_arrow.names == ["ano_dado", "cod", "val", "txt"]
    assert pl.read_parquet(res_b.outputs[0])["ano_dado"].to_list()[:30] == ["2024"] * 30
    assert pl.read_parquet(res_b.outputs[0])["ano_dado"].to_list()[30:] == ["2025"] * 10
    ren_b = json.loads(pf_b.metadata.metadata[b"quantilica.partition_renamed"])
    assert ren_b == {"ano": {"to": "ano_dado", "partition": "ano"}}
