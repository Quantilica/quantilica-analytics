"""lake_audit com checks_de_colunas: nome, tipo, estabilidade e cast_nulls."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from lake_corpus import build_corpus

from quantilica.analytics import lake_audit
from quantilica.analytics.lake_audit import (
    CATEGORIES,
    INFORMATIVE_CATEGORIES,
    AuditReport,
)

COLUMN_CATEGORIES = {
    "nome_coluna",
    "tipo_proibido",
    "tipo_instavel",
    "cast_nulls_alto",
    "schema_version_ausente",
}


def write(
    lake: Path,
    name: str,
    table: pa.Table,
    *,
    dataset: str = "dados",
    source: str = "fonte",
    schema_version: str | None = "1",
    cast_nulls: dict[str, int] | None = None,
) -> Path:
    """One Parquet with provenance in the footer (the audit asks for nothing more)."""
    meta = {
        "quantilica.origin_file": f"{name}.csv",
        "quantilica.origin_sha256": "a" * 64,
    }
    if schema_version is not None:
        meta["quantilica.schema_version"] = schema_version
    if cast_nulls is not None:
        meta["quantilica.cast_nulls"] = json.dumps(cast_nulls)
    path = lake / source / dataset / f"{name}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table.replace_schema_metadata(meta), path)
    return path


def good_table(n: int = 3) -> pa.Table:
    return pa.table(
        {
            "ano": pa.array(range(2020, 2020 + n), pa.int32()),
            "sigla_uf": pa.array(["SP"] * n, pa.string()),
            "cnpj": pa.array(["00000000000191"] * n, pa.string()),
            "competencia": pa.array([18262] * n, pa.date32()),
            "valor": pa.array([1.5] * n, pa.float64()),
            "quantidade_leitos": pa.array(range(n), pa.int64()),
        }
    )


def audit(lake: Path, **kwargs) -> AuditReport:
    kwargs.setdefault("readers", False)
    kwargs.setdefault("checks_de_colunas", True)
    return lake_audit(lake, converters={}, **kwargs)


def of(report: AuditReport, category: str) -> list:
    return [f for f in report.findings if f.category == category]


@pytest.fixture
def lake(tmp_path: Path) -> Path:
    root = tmp_path / "lake"
    root.mkdir()
    return root


def test_categories_are_documented() -> None:
    assert COLUMN_CATEGORIES <= CATEGORIES.keys()
    assert INFORMATIVE_CATEGORIES == {"schema_version_ausente"}


def test_clean_typed_lake_is_ok(lake: Path) -> None:
    write(lake, "a", good_table())
    write(lake, "b", good_table())
    report = audit(lake)
    assert report.ok and report.findings == [], report.to_text()
    assert report.checks["colunas"] == "ok"


def test_off_by_default(lake: Path) -> None:
    write(lake, "a", pa.table({"Município": ["x"], "cnpj": [1]}), schema_version=None)
    report = lake_audit(lake, converters={}, readers=False)
    assert report.ok, report.to_text()
    assert report.checks["colunas"] == "desligada"
    on = audit(lake)
    assert not on.ok
    assert {f.category for f in on.findings} >= {"nome_coluna", "tipo_proibido"}


# --- nome_coluna --------------------------------------------------------------------


def test_nome_coluna_flags_names_outside_the_standard(lake: Path) -> None:
    table = pa.table(
        {
            "Município": ["x"],
            "nome do campo": ["x"],
            "uf": ["SP"],  # sinônimo do glossário
            "ok_coluna": ["x"],
            "x" * 64: ["x"],
            "_origem": ["a.csv"],  # reservado: conforma
        }
    )
    write(lake, "a", table)
    report = audit(lake)
    messages = [f.message for f in of(report, "nome_coluna")]
    assert len(messages) == 4
    for column in ("Município", "nome do campo", "uf", "x" * 64):
        assert sum(m.startswith(f"'{column}'") for m in messages) == 1
    (uf,) = [f for f in of(report, "nome_coluna") if f.message.startswith("'uf'")]
    assert "sigla_uf" in uf.message
    assert (uf.source, uf.dataset) == ("fonte", "dados")
    assert uf.path == "fonte/dados/a.parquet"


def test_nome_coluna_is_one_finding_per_dataset_and_column(lake: Path) -> None:
    for name in "abc":
        write(lake, name, pa.table({"Valor Total": [1.0]}))
    report = audit(lake)
    assert len(of(report, "nome_coluna")) == 1


def test_name_warnings_are_a_note_not_a_finding(lake: Path) -> None:
    write(lake, "a", pa.table({"co_cid": ["A00"], "nu_leitos": [1]}))
    report = audit(lake)
    assert of(report, "nome_coluna") == []
    assert any("aviso(s) de nome" in n and "co_cid" in n for n in report.notes)


# --- tipo_proibido ------------------------------------------------------------------


def test_tipo_proibido_null_large_string_and_dictionary(lake: Path) -> None:
    table = pa.table(
        {
            "vazia": pa.nulls(3),
            "texto": pa.array(["a", "b", "c"], pa.large_string()),
            "categoria": pa.array(["a", "b", "a"]).dictionary_encode(),
            "normal": pa.array(["a", "b", "c"], pa.string()),
        }
    )
    write(lake, "a", table)
    messages = {f.message for f in of(audit(lake), "tipo_proibido")}
    assert len(messages) == 3
    assert any("'vazia'" in m and "null" in m for m in messages)
    assert any("'texto'" in m and "large_string" in m for m in messages)
    assert any("'categoria'" in m and "dictionary" in m for m in messages)


def test_tipo_proibido_counts_files(lake: Path) -> None:
    for name in "abc":
        write(lake, name, pa.table({"texto": pa.array(["a"], pa.large_string())}))
    (finding,) = of(audit(lake), "tipo_proibido")
    assert "em 3 de 3 arquivos" in finding.message


@pytest.mark.parametrize(
    ("column", "values"),
    [
        ("cnpj", pa.array([191], pa.int64())),
        ("cep", pa.array([1310100], pa.int32())),
        ("cnpj_basico", pa.array([191.0], pa.float64())),
        ("ano", pa.array([2020], pa.int64())),
        ("ano", pa.array(["2020"], pa.string())),
        ("mes", pa.array([1], pa.int64())),
        ("competencia", pa.array(["2020-01"], pa.string())),
        ("latitude", pa.array(["-23.5"], pa.string())),
        ("valor", pa.array(["1,5"], pa.string())),
        ("codigo_cnae", pa.array([4711], pa.int64())),
        ("municipio_codigo", pa.array([3550308], pa.int64())),
        ("data_nascimento", pa.array(["2020-01-01"], pa.string())),
        ("data_hora_registro", pa.array(["2020-01-01"], pa.string())),
        ("sigla_estado", pa.array([1], pa.int32())),
        ("geom_wkb", pa.array(["x"], pa.string())),
        ("bbox_minx", pa.array(["1"], pa.string())),
    ],
)
def test_tipo_proibido_when_the_type_contradicts_the_name(
    lake: Path, column: str, values: pa.Array
) -> None:
    write(lake, "a", pa.table({column: values}))
    report = audit(lake)
    (finding,) = of(report, "tipo_proibido")
    assert f"'{column}'" in finding.message and "o nome pede" in finding.message


@pytest.mark.parametrize(
    ("column", "values"),
    [
        ("cnpj", pa.array(["00000000000191"], pa.string())),
        ("ano", pa.array([2020], pa.int32())),
        ("competencia", pa.array([18262], pa.date32())),
        ("valor", pa.array([1.5], pa.float64())),
        ("valor", pa.array([150], pa.decimal128(18, 2))),
        ("data_nascimento", pa.array([18262], pa.date32())),
        ("data_hora_registro", pa.array([1], pa.timestamp("us"))),
        ("geom_wkb", pa.array([b"x"], pa.binary())),
        ("bbox_maxy", pa.array([1.0], pa.float64())),
        ("quantidade_leitos", pa.array([1], pa.int64())),
        ("idade", pa.array([1], pa.int32())),
    ],
)
def test_types_that_agree_with_the_name_pass(
    lake: Path, column: str, values: pa.Array
) -> None:
    write(lake, "a", pa.table({column: values}))
    assert audit(lake).ok


# --- tipo_instavel ------------------------------------------------------------------


def test_tipo_instavel_between_files(lake: Path) -> None:
    write(lake, "a", pa.table({"quantidade_leitos": pa.array([1], pa.int64())}))
    write(lake, "b", pa.table({"quantidade_leitos": pa.array([1], pa.int64())}))
    odd = write(lake, "c", pa.table({"quantidade_leitos": pa.array(["1"])}))
    report = audit(lake)
    (finding,) = of(report, "tipo_instavel")
    assert "'quantidade_leitos'" in finding.message
    assert "int64 (2)" in finding.message and "string (1)" in finding.message
    assert finding.path == "fonte/dados/" + odd.name  # the file of the rarest type
    assert of(report, "tipo_proibido") == []


def test_string_and_large_string_are_not_unstable(lake: Path) -> None:
    write(lake, "a", pa.table({"texto": pa.array(["a"], pa.string())}))
    write(lake, "b", pa.table({"texto": pa.array(["a"], pa.large_string())}))
    report = audit(lake)
    assert of(report, "tipo_instavel") == []
    (finding,) = of(report, "tipo_proibido")  # but large_string is banned
    assert finding.path == "fonte/dados/b.parquet"
    assert "em 1 de 2 arquivos" in finding.message


def test_stability_is_judged_per_dataset(lake: Path) -> None:
    write(lake, "a", pa.table({"x": pa.array([1], pa.int64())}), dataset="d1")
    write(lake, "b", pa.table({"x": pa.array(["1"])}), dataset="d2")
    assert of(audit(lake), "tipo_instavel") == []


def test_null_column_in_one_file_is_unstable(lake: Path) -> None:
    write(lake, "a", pa.table({"x": pa.array(["a"])}))
    write(lake, "b", pa.table({"x": pa.nulls(1)}))
    report = audit(lake)
    assert len(of(report, "tipo_instavel")) == 1
    assert len(of(report, "tipo_proibido")) == 1


# --- cast_nulls_alto ----------------------------------------------------------------


def test_cast_nulls_above_the_limit(lake: Path) -> None:
    rows = 1000
    table = pa.table({"valor": pa.array([1.0] * rows)})
    write(lake, "a", table, cast_nulls={"valor": 1})  # 0,1%: no limite, não passa
    bad = write(lake, "b", table, cast_nulls={"valor": 5})
    write(lake, "c", table, cast_nulls={"valor": 3})
    report = audit(lake)
    (finding,) = of(report, "cast_nulls_alto")
    assert finding.path == f"fonte/dados/{bad.name}"
    assert "5 de 1000" in finding.message and "2 arquivo(s)" in finding.message


def test_cast_nulls_limit_is_configurable(lake: Path) -> None:
    table = pa.table({"valor": pa.array([1.0] * 100)})
    write(lake, "a", table, cast_nulls={"valor": 5})
    assert len(of(audit(lake), "cast_nulls_alto")) == 1
    assert audit(lake, cast_nulls_max_frac=0.1).ok
    assert len(of(audit(lake, cast_nulls_max_frac=0.0), "cast_nulls_alto")) == 1


def test_cast_nulls_garbage_footer_is_ignored(lake: Path) -> None:
    path = write(lake, "a", good_table())
    table = pq.read_table(path)
    meta = {k.decode(): v.decode() for k, v in table.schema.metadata.items()}
    meta["quantilica.cast_nulls"] = "not json"
    pq.write_table(table.replace_schema_metadata(meta), path)
    assert audit(lake).ok


def test_cast_nulls_validates_the_limit(lake: Path) -> None:
    with pytest.raises(ValueError, match="cast_nulls_max_frac"):
        audit(lake, cast_nulls_max_frac=2)


# --- schema_version_ausente (informativo) -------------------------------------------


def test_schema_version_missing_is_informative(lake: Path) -> None:
    write(lake, "a", good_table(), schema_version=None)
    write(lake, "b", good_table())
    report = audit(lake)
    (finding,) = of(report, "schema_version_ausente")
    assert "1 de 2" in finding.message and finding.path == "fonte/dados/a.parquet"
    assert report.ok
    assert report.by_category() == {"schema_version_ausente": 1}
    assert report.publicacao["fonte"]["resultado"] == "publicado"  # informative
    assert "APROVADO" in report.to_text()


def test_informative_finding_does_not_fail_a_source_with_a_manifest(
    tmp_path: Path,
) -> None:
    corpus = build_corpus(tmp_path)
    report = lake_audit(
        corpus.lake,
        input_dir=corpus.view,
        converters={},
        checks_de_colunas=True,
    )
    # the corpus Parquets have no schema_version and a ``valor`` that is an integer
    assert {f.category for f in report.findings} <= COLUMN_CATEGORIES
    assert of(report, "schema_version_ausente")
    only_informative = AuditReport(
        lake_dir="x", findings=of(report, "schema_version_ausente")
    )
    assert only_informative.ok


def test_report_with_a_real_finding_still_fails(lake: Path) -> None:
    write(lake, "a", pa.table({"cnpj": pa.array([1], pa.int64())}), schema_version=None)
    report = audit(lake)
    assert not report.ok
    assert "REPROVADO" in report.to_text()
    assert report.to_dict()["findings_by_category"] == {
        "tipo_proibido": 1,
        "schema_version_ausente": 1,
    }


# --- footers only -------------------------------------------------------------------


def test_only_footers_are_read(lake: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write(lake, "a", good_table())

    def forbidden(*args, **kwargs):
        raise AssertionError("o corpo do arquivo foi lido")

    monkeypatch.setattr(pq.ParquetFile, "read_row_group", forbidden)
    monkeypatch.setattr(pq.ParquetFile, "read", forbidden)
    monkeypatch.setattr(pq, "read_table", forbidden)
    report = audit(lake, integrity=False)
    assert report.ok, report.to_text()


def test_corrupt_file_is_not_judged_for_columns(lake: Path) -> None:
    write(lake, "a", good_table())
    bad = lake / "fonte" / "dados" / "b.parquet"
    bad.write_bytes(b"not a parquet")
    report = audit(lake)
    assert [f.category for f in report.findings] == ["parquet_corrompido"]


def test_restricting_to_sources(lake: Path) -> None:
    write(lake, "a", pa.table({"Mês": [1]}), source="velha")
    write(lake, "a", good_table(), source="nova")
    assert audit(lake, sources=["nova"]).ok
    assert not audit(lake, sources=["velha"]).ok
