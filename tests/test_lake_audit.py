"""lake_audit: a clean corpus passes, and each planted defect is found."""

from __future__ import annotations

import importlib
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from lake_corpus import (
    FakeConverter,
    add_raw,
    build_corpus,
    convert,
    plant_directory_link,
    plant_duplicate_member,
    plant_duplicate_version,
    plant_missing_parquet,
    plant_mixed_depth,
    plant_sha_mismatch,
    plant_stale_origin,
    plant_tmp_leftover,
    plant_truncated_parquet,
)
from quantilica.core.manifests import DownloadManifest, write_manifest_sidecar

from quantilica.analytics import AuditReport, lake_audit
from quantilica.analytics.lake_audit import read_ledger

NO_CONVERTERS: dict = {}


@pytest.fixture
def corpus(tmp_path: Path):
    return build_corpus(tmp_path)


def audit(corpus, **kwargs) -> AuditReport:
    kwargs.setdefault("input_dir", corpus.view)
    kwargs.setdefault("converters", NO_CONVERTERS)
    return lake_audit(corpus.lake, **kwargs)


def categories(report: AuditReport) -> dict[str, int]:
    return report.by_category()


def paths(report: AuditReport, category: str) -> list[str]:
    return [f.path for f in report.findings if f.category == category]


# --- clean lake --------------------------------------------------------------------


def test_clean_lake_is_ok(corpus) -> None:
    report = audit(corpus)
    assert report.ok, report.to_text()
    assert report.counts["parquets"] == 8
    assert report.counts["datasets"] == 5
    assert report.counts["members"] == 4  # the four uf files of gama
    assert report.counts["expected_files"] == 13
    assert report.ignored == {"gemeo": 1, "nao_tabular": 2}
    assert report.datasets["gama/grupos"]["members"] == 4
    assert report.checks["leitores"] == "ok"


def test_without_input_skips_provenance_and_coverage(corpus) -> None:
    report = lake_audit(corpus.lake)
    assert report.ok
    assert "não executada" in report.checks["proveniencia"]
    assert "não executada" in report.checks["cobertura"]


def _plant_aux_folders(corpus) -> None:
    """What the lake root may hold besides the sources."""
    import gzip

    ledger = corpus.lake / "ledger"
    ledger.mkdir()
    with gzip.open(ledger / "ledger-vigente-latest.jsonl.gz", "wt") as fh:
        fh.write(json.dumps({"path": "alfa/x.csv", "sha256": "a" * 64}) + "\n")
    (corpus.lake / ".build").mkdir()
    (corpus.lake / ".build" / "20261116T000000Z.jsonl").write_text("{}\n")
    aux = corpus.lake / "_auxiliar"
    aux.mkdir()
    (aux / "lixo.parquet").write_bytes(b"not a parquet")


def test_folders_at_the_root_that_are_not_sources_are_ignored(corpus) -> None:
    before = audit(corpus)
    _plant_aux_folders(corpus)
    (corpus.lake / "vazia").mkdir()
    (corpus.lake / "arquivos").mkdir()
    (corpus.lake / "arquivos" / "sub").mkdir()
    (corpus.lake / "arquivos" / "sub" / "dados.csv").write_text("a\n1\n")

    report = audit(corpus)

    assert report.ok, report.to_text()
    assert report.counts == before.counts
    assert report.datasets.keys() == before.datasets.keys()
    assert report.links == []


def test_folder_without_descriptor_but_with_parquets_is_still_reported(corpus) -> None:
    # Uma fonte que perdeu todos os descritores é defeito, não pasta auxiliar.
    (corpus.lake / "orfa" / "dados").mkdir(parents=True)
    (corpus.lake / "orfa" / "dados" / "p.parquet").write_bytes(b"not a parquet")

    report = audit(corpus, readers=False)

    assert paths(report, "parquet_corrompido") == ["orfa/dados/p.parquet"]


def test_naming_an_auxiliary_folder_in_sources_scans_it(corpus) -> None:
    _plant_aux_folders(corpus)
    assert audit(corpus, sources=["alfa"], readers=False).ok
    report = audit(corpus, sources=["_auxiliar"], readers=False)
    assert paths(report, "fora_do_layout") == ["_auxiliar/lixo.parquet"]


def test_ledger_folder_in_the_lake_does_not_disturb_ledger_option(corpus) -> None:
    _plant_aux_folders(corpus)
    snapshot = corpus.lake / "ledger" / "ledger-vigente-latest.jsonl.gz"
    assert snapshot.exists()
    # O ledger da opção `ledger=` é outro arquivo; a pasta `ledger/` não vira fonte.
    report = audit(corpus, sources=None)
    assert report.ok, report.to_text()
    assert "ledger" not in {s for s, _ in (k.split("/") for k in report.datasets)}


def test_missing_dirs_raise(tmp_path: Path) -> None:
    with pytest.raises(NotADirectoryError):
        lake_audit(tmp_path / "nada")
    (tmp_path / "lake").mkdir()
    with pytest.raises(NotADirectoryError):
        lake_audit(tmp_path / "lake", input_dir=tmp_path / "nada")


def test_sources_filter(corpus) -> None:
    plant_truncated_parquet(corpus)  # in alfa
    assert audit(corpus, sources=["beta", "gama"], readers=False).ok
    assert not audit(corpus, sources=["alfa"], readers=False).ok


# --- footers and integrity ----------------------------------------------------------


def test_truncated_parquet(corpus) -> None:
    path = plant_truncated_parquet(corpus)
    report = audit(corpus, readers=False)
    assert not report.ok
    assert paths(report, "parquet_corrompido") == ["alfa/vendas/ano=2026/" + path.name]
    # Its origin is lost with the footer, so the file (and its twin) is uncovered.
    assert paths(report, "sem_parquet") == [
        "alfa/vendas/vendas_2026@20261021.csv",
        "alfa/vendas/vendas_2026@20261021.zip",
    ]


def test_unreadable_row_group_is_corrupt(corpus) -> None:
    path = corpus.parquet_for("precos_202501@20261021.csv")
    data = bytearray(path.read_bytes())
    for i in range(8, 40):  # smash the start of the first (only) row group
        data[i] ^= 0xFF
    path.write_bytes(bytes(data))
    assert "parquet_corrompido" in categories(audit(corpus, readers=False))
    # With integrity off only the footer is read, and the footer is fine.
    assert audit(corpus, integrity=False, readers=False).ok


def test_empty_parquet_is_legitimate(tmp_path: Path) -> None:
    import polars as pl
    from quantilica.core.lake import DatasetDescriptor

    from quantilica.analytics import LakeWriter

    raw = tmp_path / "raw" / "s" / "d" / "vazio@20261021.csv"
    raw.parent.mkdir(parents=True)
    raw.write_text("valor\n")
    writer = LakeWriter(
        tmp_path / "lake" / "s" / "d",
        DatasetDescriptor(source_id="s", dataset_id="d", alias="d"),
    )
    writer.write_polars(pl.DataFrame({"valor": []}, schema={"valor": pl.Int64}), raw)
    report = lake_audit(tmp_path / "lake", input_dir=tmp_path / "raw", converters={})
    assert report.ok, report.to_text()
    assert report.counts["rows"] == 0


def test_members_must_add_up(corpus) -> None:
    import pyarrow.parquet as pq

    path = corpus.parquet_for("g_202001-sp@20260301.csv")
    table = pq.read_table(path)
    meta = dict(table.schema.metadata)
    members = json.loads(meta[b"quantilica.members"])
    members["g_202001-sp"]["rows"] = 99
    meta[b"quantilica.members"] = json.dumps(members).encode()
    pq.write_table(table.replace_schema_metadata(meta), path)
    report = audit(corpus, readers=False)
    assert paths(report, "membros_divergentes") == [
        "gama/grupos/ano=2020/mes=01/g_202001.parquet"
    ]


# --- provenance ---------------------------------------------------------------------


def test_sha_mismatch_against_manifest(corpus) -> None:
    plant_sha_mismatch(corpus)
    report = audit(corpus, readers=False)
    assert categories(report) == {"sha256_divergente": 1}
    assert paths(report, "sha256_divergente") == [
        "alfa/vendas/ano=2026/vendas_2026.parquet"
    ]


def test_sha_mismatch_against_file_hash(corpus) -> None:
    plant_sha_mismatch(corpus, how="file")
    assert categories(audit(corpus, readers=False)) == {"sha256_divergente": 1}


def test_manifest_digest_is_trusted_unless_rehash(corpus) -> None:
    # Change the file but keep its sidecar: only a rehash notices.
    corpus.view_file("vendas_2026@20261021.csv").write_text("outra coisa\n")
    assert audit(corpus, readers=False).ok
    report = audit(corpus, readers=False, rehash=True)
    assert categories(report) == {"sha256_divergente": 1}


def test_origin_without_raw_file(corpus) -> None:
    corpus.view_file("precos_202501@20261021.csv").unlink()
    report = audit(corpus, readers=False)
    assert paths(report, "origem_sem_bruto") == [
        "beta/precos/ano=2025/mes=01/precos_202501.parquet"
    ]


def test_origin_superseded(corpus) -> None:
    plant_stale_origin(corpus)
    report = audit(corpus, readers=False)
    assert paths(report, "origem_superada") == [
        "beta/precos/ano=2025/mes=02/precos_202502.parquet"
    ]
    # The current version has no Parquet of its own either.
    assert paths(report, "sem_parquet") == ["beta/precos/precos_202502@20261021.csv"]


def test_origin_without_provenance(tmp_path: Path) -> None:
    import polars as pl
    from quantilica.core.lake import DatasetDescriptor

    from quantilica.analytics import LakeWriter

    writer = LakeWriter(
        tmp_path / "lake" / "s" / "d",
        DatasetDescriptor(source_id="s", dataset_id="d", alias="d"),
    )
    writer.write_polars(pl.DataFrame({"a": [1]}), None, file_key_name="derivado")
    report = lake_audit(tmp_path / "lake", converters={})
    assert categories(report) == {"sem_proveniencia": 1}


def test_generated_parquet_needs_no_raw_origin(tmp_path: Path) -> None:
    import polars as pl
    from quantilica.core.lake import DatasetDescriptor

    from quantilica.analytics import LakeWriter

    writer = LakeWriter(
        tmp_path / "lake" / "s" / "d",
        DatasetDescriptor(source_id="s", dataset_id="d", alias="d"),
    )
    data = pl.DataFrame({"a": [1]})
    result = writer.write_polars(
        data, None, file_key_name="derivado", generated_from="contratos"
    )
    footer = pq.ParquetFile(result.outputs[0]).schema_arrow.metadata
    assert footer[b"quantilica.generated_from"] == b"contratos"
    report = lake_audit(tmp_path / "lake", converters={})
    assert report.ok and categories(report) == {}

    raw = tmp_path / "bruto.csv"
    raw.write_text("a\n1\n")
    with pytest.raises(ValueError, match="generated_from"):
        writer.write_polars(data, raw, generated_from="contratos")
    with pytest.raises(ValueError, match="generated_from"):
        writer.write_polars(data, None, file_key_name="x", generated_from="")

    # beside a converted Parquet the declaration does not excuse the missing origin
    writer.write_polars(data, raw)
    report = lake_audit(tmp_path / "lake", converters={})
    assert categories(report)["sem_proveniencia"] == 1


# --- ledger -------------------------------------------------------------------------


def write_ledger(corpus, path: Path, *, fmt: str = "jsonl", tamper=()) -> Path:
    from quantilica.core.files import sha256_file

    rows = []
    for f in sorted(corpus.view.rglob("*")):
        if f.is_file() and not f.name.endswith(".manifest.json"):
            sha = "f" * 64 if f.name in tamper else sha256_file(f)
            rows.append((f.relative_to(corpus.view).as_posix(), sha))
    if fmt == "jsonl":
        path.write_text(
            "\n".join(json.dumps({"path": p, "sha256": s}) for p, s in rows) + "\n"
        )
    else:
        path.write_text("path,sha256\n" + "\n".join(f"{p},{s}" for p, s in rows) + "\n")
    return path


@pytest.mark.parametrize("fmt", ["jsonl", "csv"])
def test_ledger_ok_and_mismatch(corpus, tmp_path: Path, fmt: str) -> None:
    ledger = write_ledger(corpus, tmp_path / f"ledger.{fmt}", fmt=fmt)
    assert audit(corpus, ledger=ledger, readers=False).ok
    bad = write_ledger(
        corpus, tmp_path / f"bad.{fmt}", fmt=fmt, tamper={"vendas_2026@20261021.csv"}
    )
    report = audit(corpus, ledger=bad, readers=False)
    assert categories(report) == {"sha256_divergente": 1}


def test_stale_raw_copy_is_a_note_when_the_ledger_agrees(corpus, tmp_path) -> None:
    ledger = write_ledger(corpus, tmp_path / "ledger.jsonl")  # what the lake holds
    plant_sha_mismatch(corpus, how="file")  # the local copy changed afterwards
    assert categories(audit(corpus, readers=False)) == {"sha256_divergente": 1}
    report = audit(corpus, ledger=ledger, readers=False)
    assert report.ok, report.to_text()
    assert report.counts["stale_raw_files"] == 1
    assert any("bruto local desatualizado" in n for n in report.notes)


def test_ledger_missing_origin(corpus, tmp_path: Path) -> None:
    ledger = write_ledger(corpus, tmp_path / "ledger.jsonl")
    lines = [
        line for line in ledger.read_text().splitlines() if "precos_202501" not in line
    ]
    ledger.write_text("\n".join(lines) + "\n")
    report = audit(corpus, ledger=ledger, readers=False)
    assert categories(report) == {"origem_fora_do_ledger": 1}


def test_ledger_alone_covers_provenance_and_coverage(corpus, tmp_path: Path) -> None:
    ledger = write_ledger(corpus, tmp_path / "ledger.jsonl")
    report = lake_audit(corpus.lake, ledger=ledger, readers=False, converters={})
    assert report.ok, report.to_text()
    assert report.counts["expected_files"] == 13
    plant_missing_parquet(corpus)
    report = lake_audit(corpus.lake, ledger=ledger, readers=False, converters={})
    assert paths(report, "sem_parquet") == ["beta/precos/precos_202501@20261021.csv"]


def test_ledger_rejects_bad_records(tmp_path: Path) -> None:
    bad = tmp_path / "l.jsonl"
    bad.write_text('{"path": "a/b"}\n')
    with pytest.raises(ValueError, match="sha256"):
        read_ledger(bad)
    bad.write_text("not json\n")
    with pytest.raises(ValueError, match="invalid JSON"):
        read_ledger(bad)


# --- duplicates ---------------------------------------------------------------------


def test_duplicate_version(corpus) -> None:
    plant_duplicate_version(corpus)
    report = audit(corpus, readers=False)
    # The old version is a duplicate, and also not the current one.
    assert categories(report) == {"origem_superada": 1, "versao_duplicada": 1}
    (finding,) = [f for f in report.findings if f.category == "versao_duplicada"]
    assert finding.dataset == "vendas"
    assert "vendas_2025" in finding.message


def test_duplicate_member(corpus) -> None:
    plant_duplicate_member(corpus)
    assert "versao_duplicada" in categories(audit(corpus, readers=False))


# --- coverage -----------------------------------------------------------------------


def test_file_without_parquet(corpus) -> None:
    plant_missing_parquet(corpus)
    report = audit(corpus, readers=False)
    assert categories(report) == {"sem_parquet": 1}
    assert paths(report, "sem_parquet") == ["beta/precos/precos_202501@20261021.csv"]


def test_twin_and_non_tabular_are_not_accused(corpus) -> None:
    # The corpus has a .zip twin without Parquet and two non-tabular files.
    report = audit(corpus, readers=False)
    assert report.ok
    assert report.ignored["gemeo"] == 1
    assert report.ignored["nao_tabular"] == 2


def test_twin_is_accused_when_neither_has_parquet(corpus) -> None:
    corpus.parquet_for("vendas_2026@20261021.csv").unlink()
    report = audit(corpus, readers=False)
    assert paths(report, "sem_parquet") == [
        "alfa/vendas/vendas_2026@20261021.csv",
        "alfa/vendas/vendas_2026@20261021.zip",
    ]


def test_known_exception_is_not_accused(corpus) -> None:
    plant_missing_parquet(corpus)
    for exceptions in (
        ["beta/precos/precos_202501@20261021.csv"],
        ["beta/precos/precos_202501*"],
    ):
        report = audit(corpus, readers=False, known_exceptions=exceptions)
        assert report.ok
        assert report.ignored["excecao_conhecida"] == 1


def test_superseded_versions_in_raw_are_not_expected(corpus) -> None:
    # Pointing at the full raw tree: only the current versions count.
    report = audit(corpus, input_dir=corpus.raw, readers=False)
    assert report.ok, report.to_text()
    assert report.counts["expected_files"] == 13


def test_inventory_prevails_over_heuristic(corpus) -> None:
    # The heuristic ignores the pdf and would accuse the missing csv; the
    # converter's inventory says the opposite on both counts.
    corpus.parquet_for("precos_202501@20261021.csv").unlink()
    converter = FakeConverter(
        "beta",
        {
            "precos_202501@20261021.csv": "nao_tabular",
            "precos_202502@20261021.csv": "precos",
            "leia-me@20261021.txt": "precos",
        },
    )
    report = audit(corpus, readers=False, converters={"beta": converter})
    assert paths(report, "sem_parquet") == ["beta/leia-me@20261021.txt"]
    # alfa's pdf (heuristic) and beta's csv (inventory); the txt is now expected
    assert report.ignored["nao_tabular"] == 2


def test_inventory_skip_reasons_are_counted(corpus) -> None:
    converter = FakeConverter(
        "alfa",
        {
            "vendas_2026@20261021.zip": "gemeo",
            "manual@20261021.pdf": "nao_tabular",
            "vendas_2025@20261021.csv": "vendas",
            "vendas_2026@20261021.csv": "vendas",
        },
    )
    report = audit(corpus, readers=False, converters={"alfa": converter})
    assert report.ok
    assert report.ignored["gemeo"] == 1


def test_converter_without_inventory_uses_heuristic(corpus) -> None:
    class Plain:
        source_id = "beta"

    report = audit(corpus, readers=False, converters={"beta": Plain()})
    assert report.ok


def test_failing_inventory_falls_back_with_a_note(corpus) -> None:
    class Broken:
        source_id = "beta"

        def inventory(self, input_dir):
            raise RuntimeError("boom")

    report = audit(corpus, readers=False, converters={"beta": Broken()})
    assert report.ok
    assert any("boom" in n for n in report.notes)


# --- structure ----------------------------------------------------------------------


def test_mixed_partition_depth(corpus) -> None:
    moved = plant_mixed_depth(corpus)
    report = audit(corpus, readers=False)
    assert paths(report, "particao_mista") == ["beta/precos/ano=2025/" + moved.name]
    (finding,) = [f for f in report.findings if f.category == "particao_mista"]
    assert (finding.source, finding.dataset) == ("beta", "precos")
    assert "ano=/mes=: 1" in finding.message


def test_tmp_leftovers(corpus) -> None:
    plant_tmp_leftover(corpus)
    (corpus.lake / "alfa" / "vendas" / "ano=2025" / "x.parquet.tmp").write_bytes(b"")
    report = audit(corpus, readers=False)
    assert paths(report, "tmp_sobrando") == [
        "alfa/vendas/ano=2025/x.parquet.tmp",
        "beta/precos/.tmp",
    ]
    # The leftover Parquet inside .tmp is not counted as data.
    assert report.counts["parquets"] == 8


def test_empty_tmp_dir_is_not_a_leftover(corpus) -> None:
    (corpus.lake / "beta" / "precos" / ".tmp").mkdir()
    assert audit(corpus, readers=False).ok


def test_parquet_outside_layout(corpus) -> None:
    (corpus.lake / "alfa" / "solto.parquet").write_bytes(b"PAR1")
    report = audit(corpus, readers=False)
    assert paths(report, "fora_do_layout") == ["alfa/solto.parquet"]


# --- directory links ----------------------------------------------------------------


def test_link_into_the_lake_is_counted_once(corpus) -> None:
    link = plant_directory_link(corpus)
    report = audit(corpus)
    assert report.ok, report.to_text()
    assert report.counts["parquets"] == 8
    assert report.counts["datasets"] == 5
    assert [(x["path"], x["action"]) for x in report.links] == [
        (link.name, "ignorado (aponta para dentro do lake)")
    ]


def test_link_outside_is_followed_once(corpus) -> None:
    link = plant_directory_link(corpus, outside=True)
    # A second link to the same destination, and one to a part of it.
    (corpus.lake / "delta2").symlink_to(link.resolve(), target_is_directory=True)
    (corpus.lake / "delta3").symlink_to(
        link.resolve() / "cad-a", target_is_directory=True
    )
    report = audit(corpus)
    assert report.counts["parquets"] == 8
    actions = {x["path"]: x["action"] for x in report.links}
    assert actions["delta"] == "seguido"
    assert actions["delta2"].startswith("ignorado")
    assert actions["delta3"].startswith("ignorado")
    assert report.ok, report.to_text()


def test_link_cycle_is_not_followed(corpus) -> None:
    (corpus.lake / "alfa" / "volta").symlink_to(corpus.lake, target_is_directory=True)
    report = audit(corpus, readers=False)
    assert report.counts["parquets"] == 8


# --- readers ------------------------------------------------------------------------


def test_readers_report_check_dataset_errors(corpus) -> None:
    (corpus.dataset_dir("alfa", "vendas") / "_dataset.json").unlink()
    report = audit(corpus)
    assert [f.dataset for f in report.findings if f.category == "leitores"] == [
        "vendas"
    ]
    assert audit(corpus, readers=False).ok


# --- report -------------------------------------------------------------------------


def test_json_and_text(corpus) -> None:
    plant_missing_parquet(corpus)
    plant_sha_mismatch(corpus)
    report = audit(corpus, readers=False)
    data = json.loads(report.to_json())
    assert data == report.to_dict()
    assert data["ok"] is False
    assert data["findings_by_category"] == {"sha256_divergente": 1, "sem_parquet": 1}
    assert set(data) == {
        "ok",
        "lake_dir",
        "input_dir",
        "ledger",
        "started_at",
        "seconds",
        "checks",
        "counts",
        "ignored",
        "findings_by_category",
        "datasets",
        "findings",
        "links",
        "notes",
        "timings",
        "publicacao",
        "marcadores_removidos",
    }
    # sha256_divergente carries both digests in full; the others have no details
    assert set(data["findings"][0]) == {
        "category",
        "source",
        "dataset",
        "path",
        "message",
        "details",
    }
    assert set(data["findings"][1]) == {
        "category",
        "source",
        "dataset",
        "path",
        "message",
    }
    assert {"rodapes", "listagem", "sha256", "cobertura"} <= set(data["timings"])
    text = report.to_text()
    assert "REPROVADO (2 achados)" in text
    assert "sha256_divergente: 1" in text
    assert "beta/precos/precos_202501@20261021.csv" in text
    assert "leitores" in text  # the skipped check is mentioned


def test_clean_json_and_text(tmp_path: Path) -> None:
    corpus = build_corpus(tmp_path)
    report = audit(corpus)
    data = json.loads(report.to_json())
    assert data["ok"] is True and data["findings"] == []
    assert "APROVADO" in report.to_text()


def test_text_truncates_long_lists(corpus) -> None:
    for i in range(15):
        (corpus.lake / "alfa" / "vendas" / f"r{i}.parquet.tmp").write_bytes(b"")
    text = audit(corpus, readers=False).to_text(max_per_category=3)
    assert "... e mais 12" in text


def test_progress_callback(corpus) -> None:
    seen = []
    audit(corpus, progress=lambda stage, done, total: seen.append(stage))
    assert {"rodapés", "sha256", "leitores"} <= set(seen)


# --- same name in many folders ---------------------------------------------------


def two_folders(corpus, *, convert_both: bool = True) -> tuple[Path, Path]:
    """``eps/2025-01/Dados@20260101.zip`` and ``eps/2025-02/...``, other content."""
    one = add_raw(corpus, "eps", "2025-01", "Dados@20260101.zip")
    two = add_raw(corpus, "eps", "2025-02", "Dados@20260101.zip")
    convert(corpus, one, "eps", "dados", {"mes": "01"})
    if convert_both:
        convert(corpus, two, "eps", "dados", {"mes": "02"})
    return one, two


def test_same_name_in_two_folders_is_clean(corpus) -> None:
    two_folders(corpus)
    report = audit(corpus, readers=False)
    assert report.ok, report.to_text()
    assert report.counts["expected_files"] == 15


def test_same_name_other_folder_without_parquet_is_not_covered(corpus) -> None:
    _, two = two_folders(corpus, convert_both=False)
    report = audit(corpus, readers=False)
    # the name alone does not cover the other folder: the digest has to match
    assert categories(report) == {"sem_parquet": 1}
    assert paths(report, "sem_parquet") == ["eps/2025-02/Dados@20260101.zip"]


def test_same_name_sha_divergence_needs_no_file_to_match(corpus) -> None:
    one, two = two_folders(corpus)
    # Neither folder holds what the second Parquet was converted from any more.
    two.write_text("mudou\n")
    one_manifest = two.parent / (two.name + ".manifest.json")
    changed = DownloadManifest.from_file(
        source_id="eps", dataset_id="2025-02", url="x", file_path=two
    )
    write_manifest_sidecar(two, changed)
    assert one_manifest.exists()
    report = audit(corpus, readers=False)
    (finding,) = [f for f in report.findings if f.category == "sha256_divergente"]
    assert finding.path == "eps/dados/mes=02/Dados.parquet"
    details = finding.details
    assert details is not None
    assert len(details["footer_sha256"]) == 64
    assert len(details["raw_sha256"]) == 2  # both folders' digests, in full
    assert details["footer_sha256"] not in details["raw_sha256"]
    assert set(details["raw_files"]) == {
        "eps/2025-01/Dados@20260101.zip",
        "eps/2025-02/Dados@20260101.zip",
    }
    assert "versao_duplicada" not in categories(report)
    assert json.loads(report.to_json())["findings"][0]["details"] == details


def test_same_file_converted_twice_is_a_duplicate(corpus) -> None:
    one, _ = two_folders(corpus)
    convert(corpus, one, "eps", "dados", {"mes": "03"})
    report = audit(corpus, readers=False)
    assert categories(report) == {"versao_duplicada": 1}
    (finding,) = report.findings
    assert "Dados@20260101.zip" in finding.message
    assert "2 lugares" in finding.message


def test_same_file_published_in_two_folders_is_not_a_duplicate(corpus) -> None:
    # The source publishes the very same bytes in two competences.
    content = "valor\n7\n"
    one = add_raw(corpus, "eps", "2025-01", "Dados@20260101.zip", content)
    two = add_raw(corpus, "eps", "2025-02", "Dados@20260101.zip", content)
    convert(corpus, one, "eps", "dados", {"mes": "01"})
    convert(corpus, two, "eps", "dados", {"mes": "02"})
    assert audit(corpus, readers=False).ok
    convert(corpus, one, "eps", "dados", {"mes": "03"})
    assert categories(audit(corpus, readers=False)) == {"versao_duplicada": 1}


def test_two_versions_in_the_same_folder_are_a_duplicate(corpus) -> None:
    old = add_raw(corpus, "eps", "2025-01", "Dados@20250101.zip", view=False)
    new = add_raw(corpus, "eps", "2025-01", "Dados@20260101.zip")
    convert(corpus, new, "eps", "dados", {"mes": "01"})
    convert(corpus, old, "eps", "dados", {"mes": "00"})
    report = audit(corpus, readers=False)
    assert "versao_duplicada" in categories(report)
    (finding,) = [f for f in report.findings if f.category == "versao_duplicada"]
    assert "Dados@20250101.zip" in finding.message
    assert "Dados@20260101.zip" in finding.message


def test_versions_in_different_folders_are_not_duplicates(corpus) -> None:
    # Dados@20260101 in one folder and Dados@20260201 in another: two periods.
    one = add_raw(corpus, "eps", "2025-01", "Dados@20260101.zip")
    two = add_raw(corpus, "eps", "2025-02", "Dados@20260201.zip")
    convert(corpus, one, "eps", "dados", {"mes": "01"})
    convert(corpus, two, "eps", "dados", {"mes": "02"})
    assert audit(corpus, readers=False).ok


# --- same content under another stamp ------------------------------------------------


def test_origin_with_the_current_digest_is_an_alias(corpus) -> None:
    content = "valor\n9\n"
    old = add_raw(corpus, "eps", "td", "inv@20260503T000000.csv", content, view=False)
    add_raw(corpus, "eps", "td", "inv@20260503T124826.csv", content)
    convert(corpus, old, "eps", "inv", {"periodo": "2021"})
    report = audit(corpus, readers=False)
    assert report.ok, report.to_text()
    assert report.counts["expected_files"] == 14


def test_origin_with_another_digest_is_superseded(corpus) -> None:
    old = add_raw(corpus, "eps", "td", "inv@20260503T000000.csv", "a\n", view=False)
    add_raw(corpus, "eps", "td", "inv@20260503T124826.csv", "b\n")
    convert(corpus, old, "eps", "inv", {"periodo": "2021"})
    report = audit(corpus, readers=False)
    assert categories(report) == {"origem_superada": 1, "sem_parquet": 1}


def test_alias_also_holds_against_the_ledger(corpus, tmp_path: Path) -> None:
    content = "valor\n9\n"
    old = add_raw(corpus, "eps", "td", "inv@20260503T000000.csv", content, view=False)
    add_raw(corpus, "eps", "td", "inv@20260503T124826.csv", content)
    convert(corpus, old, "eps", "inv", {"periodo": "2021"})
    ledger = write_ledger(corpus, tmp_path / "ledger.jsonl")
    report = lake_audit(corpus.lake, ledger=ledger, readers=False, converters={})
    assert report.ok, report.to_text()


# --- sources without a converter ----------------------------------------------------


def test_source_without_converter_is_not_coverage(corpus) -> None:
    add_raw(corpus, "zeta", "dados", "a@20261021.csv")
    add_raw(corpus, "zeta", "dados", "b@20261021.csv")
    report = audit(corpus, readers=False)
    assert report.ok, report.to_text()
    assert report.counts["expected_files"] == 13
    assert report.counts["files_without_converter"] == 2
    assert report.counts["sources_without_converter"] == 1
    assert any(n.startswith("fontes sem conversor: 2 arquivos") for n in report.notes)
    assert "zeta=2" in report.to_text()


def test_explicit_converter_puts_the_source_under_coverage(corpus) -> None:
    add_raw(corpus, "zeta", "dados", "a@20261021.csv")
    report = audit(corpus, readers=False, converters={"zeta": object()})
    assert paths(report, "sem_parquet") == ["zeta/dados/a@20261021.csv"]
    assert "files_without_converter" not in report.counts


def test_entry_point_converter_puts_the_source_under_coverage(
    corpus, monkeypatch
) -> None:
    module = importlib.import_module("quantilica.analytics.lake_audit")

    add_raw(corpus, "zeta", "dados", "a@20261021.csv")
    add_raw(corpus, "omega", "dados", "a@20261021.csv")
    monkeypatch.setattr(
        module, "load_lake_converter", lambda s: object() if s == "zeta" else None
    )
    report = audit(corpus, readers=False, converters=None)
    assert paths(report, "sem_parquet") == ["zeta/dados/a@20261021.csv"]
    assert report.counts["files_without_converter"] == 1  # omega


def test_source_with_a_lake_directory_is_covered(corpus) -> None:
    # No converter at all (converters={}), but the lake has the source.
    plant_missing_parquet(corpus)
    assert categories(audit(corpus, readers=False)) == {"sem_parquet": 1}


def test_ledger_only_also_skips_sources_without_converter(corpus, tmp_path) -> None:
    add_raw(corpus, "zeta", "dados", "a@20261021.csv")
    ledger = write_ledger(corpus, tmp_path / "ledger.jsonl")
    report = lake_audit(corpus.lake, ledger=ledger, readers=False, converters={})
    assert report.ok, report.to_text()
    assert report.counts["files_without_converter"] == 1


# --- helper folders -----------------------------------------------------------------


def test_underscore_folders_are_auxiliary(corpus) -> None:
    add_raw(corpus, "alfa", "_documentacao/layouts", "layout@20261021.csv")
    add_raw(corpus, "alfa", "_auxiliar", "tabela@20261021.xlsx")
    report = audit(corpus, readers=False)
    assert report.ok, report.to_text()
    assert report.ignored["auxiliar"] == 2
    assert "auxiliar=2" in report.to_text()


def test_inventory_prevails_over_underscore_folders(corpus) -> None:
    add_raw(corpus, "alfa", "_documentacao", "layout@20261021.csv")
    converter = FakeConverter("alfa", {"layout@20261021.csv": "documentacao"})
    report = audit(corpus, readers=False, converters={"alfa": converter})
    assert paths(report, "sem_parquet") == ["alfa/_documentacao/layout@20261021.csv"]


# --- cost ---------------------------------------------------------------------------


def test_manifest_files_are_not_hashed(corpus, monkeypatch) -> None:
    module = importlib.import_module("quantilica.analytics.lake_audit")
    hashed = []
    real = module.sha256_file
    monkeypatch.setattr(module, "sha256_file", lambda p: hashed.append(p) or real(p))
    assert audit(corpus, readers=False).ok
    assert hashed == []  # every digest came from a manifest
    # a file with no manifest is hashed, once (the DBC case)
    add_raw(corpus, "eps", "2025-01", "Dados@20260101.zip")
    manifest = corpus.view / "eps" / "2025-01" / "Dados@20260101.zip.manifest.json"
    manifest.unlink()
    convert(corpus, corpus.view / "eps" / "2025-01" / "Dados@20260101.zip", "eps", "d")
    assert audit(corpus, readers=False).ok
    assert len(hashed) == 1


# --- multi-member ZIP: one raw file, N Parquets -----------------------------------


def convert_member(corpus, raw_file: Path, member: str, mes: str) -> Path:
    """Write one Parquet of a multi-member raw file (key = file key + member)."""
    import polars as pl
    from quantilica.core.lake import DatasetDescriptor, composite_file_key

    from quantilica.analytics import LakeWriter

    writer = LakeWriter(
        corpus.dataset_dir("eps", "dados"),
        DatasetDescriptor(
            source_id="eps",
            dataset_id="dados",
            alias="dados",
            partition_keys=["mes"],
            partition_types={"mes": "varchar"},
        ),
    )
    result = writer.write_polars(
        pl.DataFrame({"valor": [1, 2, 3]}),
        raw_file,
        partitions={"mes": mes},
        file_key_name=composite_file_key(raw_file, member),
    )
    return result.output


def test_multi_member_zip_in_many_parquets_is_not_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "2013", "scrdata_2013@20260416.zip")
    for mes in ("01", "02", "03"):
        convert_member(corpus, raw, f"scrdata_2013_{mes}.csv", mes)
    report = audit(corpus, readers=False)
    assert "versao_duplicada" not in categories(report), report.to_text()


def test_same_member_converted_twice_is_still_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "2013", "scrdata_2013@20260416.zip")
    convert_member(corpus, raw, "scrdata_2013_01.csv", "01")
    convert_member(corpus, raw, "scrdata_2013_02.csv", "02")
    convert_member(corpus, raw, "scrdata_2013_01.csv", "03")  # member repeated
    report = audit(corpus, readers=False)
    assert categories(report)["versao_duplicada"] == 1


# --- row-year split: one raw file, one Parquet per ano= partition ------------------


def convert_year(corpus, raw_file: Path, ano: str, dataset: str = "dados") -> Path:
    """Write the Parquet of one row-year of a raw file (same file name each time)."""
    import polars as pl
    from quantilica.core.lake import DatasetDescriptor

    from quantilica.analytics import LakeWriter

    writer = LakeWriter(
        corpus.dataset_dir("eps", dataset),
        DatasetDescriptor(
            source_id="eps",
            dataset_id=dataset,
            alias=dataset,
            partition_keys=["ano"],
            partition_types={"ano": "int"},
        ),
    )
    return writer.write_polars(
        pl.DataFrame({"valor": [1, 2, 3]}), raw_file, partitions={"ano": ano}
    ).output


def test_row_year_split_is_not_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "acidentes", "acidentes@20251128.csv")
    for ano in ("2013", "2014", "2015"):
        convert_year(corpus, raw, ano)
    report = audit(corpus, readers=False)
    assert "versao_duplicada" not in categories(report), report.to_text()


def test_same_origin_twice_in_one_partition_is_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "acidentes", "acidentes@20251128.csv")
    convert_year(corpus, raw, "2013")
    first = convert_year(corpus, raw, "2014")
    first.with_name("outro.parquet").write_bytes(first.read_bytes())
    report = audit(corpus, readers=False)
    assert categories(report)["versao_duplicada"] == 1


def test_datasets_are_audited_independently(corpus) -> None:
    # The check has always been per dataset: one origin feeding two datasets is
    # not reported, and the row-year relaxation does not change that.
    raw = add_raw(corpus, "eps", "acidentes", "acidentes@20251128.csv")
    convert_year(corpus, raw, "2013", "dados")
    convert_year(corpus, raw, "2013", "outro")
    assert "versao_duplicada" not in categories(audit(corpus, readers=False))


# --- one raw file, one Parquet per value found in the rows (declared outputs) ------


def convert_outputs(
    corpus, raw_file: Path, values: list[str], *, declare: bool = True
) -> list[Path]:
    """Write one Parquet per ``contrato=`` value of a raw file, declaring the lot."""
    import polars as pl
    from quantilica.core.lake import DatasetDescriptor, file_key

    from quantilica.analytics import LakeWriter
    from quantilica.analytics.lake import output_id

    writer = LakeWriter(
        corpus.dataset_dir("eps", "dados"),
        DatasetDescriptor(
            source_id="eps",
            dataset_id="dados",
            alias="dados",
            partition_keys=["mes", "contrato"],
            partition_types={"mes": "varchar", "contrato": "varchar"},
        ),
    )
    parts = [{"mes": "01", "contrato": v} for v in values]
    outputs = sorted(output_id(p, file_key(raw_file)) for p in parts)
    return [
        writer.write_polars(
            pl.DataFrame({"valor": [1, 2, 3]}),
            raw_file,
            partitions=p,
            origin_outputs=outputs if declare else None,
        ).output
        for p in parts
    ]


def test_declared_outputs_of_one_raw_file_are_not_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "2026", "agro-2026-11-03.csv")
    convert_outputs(corpus, raw, ["BGI", "CCM", "ICF"])
    report = audit(corpus, readers=False)
    assert "versao_duplicada" not in categories(report), report.to_text()


def test_undeclared_outputs_in_many_partitions_are_still_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "2026", "agro-2026-11-03.csv")
    convert_outputs(corpus, raw, ["BGI", "CCM", "ICF"], declare=False)
    assert categories(audit(corpus, readers=False))["versao_duplicada"] == 1


def test_one_more_place_than_declared_is_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "2026", "agro-2026-11-03.csv")
    first, *_ = convert_outputs(corpus, raw, ["BGI", "CCM", "ICF"])
    stray = first.parent.parent / "contrato=SJC"
    stray.mkdir()
    (stray / first.name).write_bytes(first.read_bytes())
    report = audit(corpus, readers=False)
    assert categories(report)["versao_duplicada"] == 1
    (finding,) = [f for f in report.findings if f.category == "versao_duplicada"]
    assert "contrato=SJC" in finding.message  # not one of the declared outputs


def convert_years_declared(corpus, raw_file: Path, anos: list[str]) -> list[Path]:
    """One Parquet per row-year, declaring every ``ano=`` output (the capes case)."""
    import polars as pl
    from quantilica.core.lake import DatasetDescriptor, file_key

    from quantilica.analytics import LakeWriter
    from quantilica.analytics.lake import output_id

    writer = LakeWriter(
        corpus.dataset_dir("eps", "dados"),
        DatasetDescriptor(
            source_id="eps",
            dataset_id="dados",
            alias="dados",
            partition_keys=["ano"],
            partition_types={"ano": "int"},
        ),
    )
    outputs = sorted(output_id({"ano": a}, file_key(raw_file)) for a in anos)
    return [
        writer.write_polars(
            pl.DataFrame({"valor": [1, 2, 3]}),
            raw_file,
            partitions={"ano": a},
            origin_outputs=outputs,
        ).output
        for a in anos
    ]


def test_declared_row_year_split_is_not_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "acidentes", "acidentes@20251128.csv")
    convert_years_declared(corpus, raw, ["2013", "2014", "2015"])
    report = audit(corpus, readers=False)
    assert "versao_duplicada" not in categories(report), report.to_text()


def test_declared_row_year_copy_in_an_undeclared_year_is_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "acidentes", "acidentes@20251128.csv")
    first, *_ = convert_years_declared(corpus, raw, ["2013", "2014"])
    stray = first.parent.parent / "ano=2099"
    stray.mkdir()
    (stray / first.name).write_bytes(first.read_bytes())
    report = audit(corpus, readers=False)
    assert categories(report)["versao_duplicada"] == 1
    (finding,) = [f for f in report.findings if f.category == "versao_duplicada"]
    assert "ano=2099" in finding.message


def test_a_declared_output_in_two_places_is_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "2026", "agro-2026-11-03.csv")
    first, *_ = convert_outputs(corpus, raw, ["BGI", "CCM"])
    first.with_name("outro.parquet").write_bytes(first.read_bytes())
    report = audit(corpus, readers=False)
    assert categories(report)["versao_duplicada"] == 1


def convert_grouped_outputs(corpus, raw_file: Path, niveis: list[str]) -> list[Path]:
    """One raw file as a member of one grouped Parquet per ``nivel=``, all declared."""
    import polars as pl
    from quantilica.core.lake import DatasetDescriptor, file_key

    from quantilica.analytics import LakeWriter
    from quantilica.analytics.lake import output_id

    writer = LakeWriter(
        corpus.dataset_dir("eps", "dados"),
        DatasetDescriptor(
            source_id="eps",
            dataset_id="dados",
            alias="dados",
            partition_keys=["nivel"],
            partition_types={"nivel": "varchar"},
        ),
    )
    outputs = sorted(output_id({"nivel": n}, "valores") for n in niveis)
    return [
        writer.write_member(
            pl.DataFrame({"valor": [1, 2, 3]}),
            raw_file,
            group_key="valores",
            partitions={"nivel": n},
            member_key=file_key(raw_file),
            origin_outputs=outputs,
        ).output
        for n in niveis
    ]


def test_declared_member_outputs_in_many_groups_are_not_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "series", "area.csv")
    convert_grouped_outputs(corpus, raw, ["AMC_1872", "Estados", "Municipios"])
    report = audit(corpus, readers=False)
    assert "versao_duplicada" not in categories(report), report.to_text()


def test_member_in_a_group_it_does_not_declare_is_a_duplicate(corpus) -> None:
    raw = add_raw(corpus, "eps", "series", "area.csv")
    first, *_ = convert_grouped_outputs(corpus, raw, ["AMC_1872", "Estados"])
    stray = first.parent.parent / "nivel=Brasil"
    stray.mkdir()
    (stray / first.name).write_bytes(first.read_bytes())
    report = audit(corpus, readers=False)
    assert categories(report)["versao_duplicada"] == 1
    (finding,) = [f for f in report.findings if f.category == "versao_duplicada"]
    assert "nivel=Brasil/valores" in finding.message  # not a declared output


def test_undeclared_member_in_many_groups_is_still_a_duplicate(corpus) -> None:
    import polars as pl
    from quantilica.core.lake import DatasetDescriptor, file_key

    from quantilica.analytics import LakeWriter

    raw = add_raw(corpus, "eps", "series", "area.csv")
    writer = LakeWriter(
        corpus.dataset_dir("eps", "dados"),
        DatasetDescriptor(
            source_id="eps",
            dataset_id="dados",
            alias="dados",
            partition_keys=["nivel"],
            partition_types={"nivel": "varchar"},
        ),
    )
    for nivel in ("AMC_1872", "Estados"):
        writer.write_member(
            pl.DataFrame({"valor": [1, 2, 3]}),
            raw,
            group_key="valores",
            partitions={"nivel": nivel},
            member_key=file_key(raw),
        )
    assert categories(audit(corpus, readers=False))["versao_duplicada"] == 1
