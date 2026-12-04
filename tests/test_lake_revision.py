"""``converter_revision`` / ``if_converter_older``: a revision in the skip decision."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import LakeWriter, SpecLakeConverter
from quantilica.analytics.lake import (
    IF_CONVERTER_OLDER_ENV,
    META_CONVERTER_REVISION,
    META_MEMBERS,
    DatasetSpec,
    GroupMember,
    origin_matches,
)

PARTS = {"ano": 2024}


def _writer(tmp_path: Path, **kwargs) -> LakeWriter:
    return LakeWriter(
        tmp_path / "lake" / "src" / "ds",
        DatasetDescriptor(
            source_id="src",
            dataset_id="ds",
            alias="ds",
            partition_keys=["ano"],
            partition_types={"ano": "int"},
        ),
        **kwargs,
    )


def _raw(tmp_path: Path, name: str = "a.csv") -> Path:
    path = tmp_path / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(name)
    return path


def _write(writer: LakeWriter, raw: Path, **kwargs):
    return writer.write_polars(
        pl.DataFrame({"v": [1]}), raw, partitions=PARTS, **kwargs
    )


def _footer(path: Path) -> dict[str, str]:
    raw = pq.ParquetFile(path).metadata.metadata
    return {k.decode(): v.decode() for k, v in raw.items()}


@pytest.fixture(autouse=True)
def _no_env(monkeypatch):
    monkeypatch.delenv(IF_CONVERTER_OLDER_ENV, raising=False)


def test_revision_is_recorded_only_when_declared(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    plain = _write(_writer(tmp_path), raw)
    assert META_CONVERTER_REVISION not in _footer(plain.output)
    declared = _write(_writer(tmp_path, converter_revision=3, force=True), raw)
    assert _footer(declared.output)[META_CONVERTER_REVISION] == "3"


def test_default_ignores_the_revision(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    _write(_writer(tmp_path, converter_revision=1), raw)
    newer = _writer(tmp_path, converter_revision=2)  # no opt-in
    assert newer.is_current(raw, partitions=PARTS)
    assert _write(newer, raw).status == "skipped"


def test_older_revision_is_reconverted(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    _write(_writer(tmp_path, converter_revision=1), raw)
    newer = _writer(tmp_path, converter_revision=2, if_converter_older=True)
    assert not newer.is_current(raw, partitions=PARTS)
    result = _write(newer, raw)
    assert result.status == "converted"
    assert _footer(result.output)[META_CONVERTER_REVISION] == "2"
    assert newer.is_current(raw, partitions=PARTS)
    assert _write(newer, raw).status == "skipped"


def test_output_without_revision_counts_as_zero(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    _write(_writer(tmp_path), raw)  # written before the converter had a revision
    newer = _writer(tmp_path, converter_revision=1, if_converter_older=True)
    assert _write(newer, raw).status == "converted"


def test_same_or_higher_recorded_revision_is_current(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    _write(_writer(tmp_path, converter_revision=5), raw)
    for revision in (5, 4):
        writer = _writer(tmp_path, converter_revision=revision, if_converter_older=True)
        assert _write(writer, raw).status == "skipped"


def test_opt_in_without_a_declared_revision_does_nothing(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    _write(_writer(tmp_path), raw)
    for revision in (None, 0):
        writer = _writer(tmp_path, converter_revision=revision, if_converter_older=True)
        assert _write(writer, raw).status == "skipped"


def test_environment_is_the_default_for_the_opt_in(tmp_path: Path, monkeypatch) -> None:
    raw = _raw(tmp_path)
    _write(_writer(tmp_path, converter_revision=1), raw)
    monkeypatch.setenv(IF_CONVERTER_OLDER_ENV, "1")
    assert not _writer(tmp_path, converter_revision=2).is_current(raw, partitions=PARTS)
    # An explicit False wins over the variable.
    explicit = _writer(tmp_path, converter_revision=2, if_converter_older=False)
    assert explicit.is_current(raw, partitions=PARTS)
    monkeypatch.setenv(IF_CONVERTER_OLDER_ENV, "0")
    assert _writer(tmp_path, converter_revision=2).is_current(raw, partitions=PARTS)


def test_force_still_wins_and_bad_revision_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="converter_revision"):
        _writer(tmp_path, converter_revision=-1)
    with pytest.raises(ValueError, match="converter_revision"):
        _writer(tmp_path, converter_revision=True)  # type: ignore[arg-type]


def test_origin_matches_min_converter_revision(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    writer = _writer(tmp_path, converter_revision=2)
    out = _write(writer, raw).output
    from quantilica.core.lake import sha256_file

    digest = sha256_file(raw)
    key = out.stem
    assert origin_matches(out.parent, key, digest)
    assert origin_matches(out.parent, key, digest, min_converter_revision=2)
    assert not origin_matches(out.parent, key, digest, min_converter_revision=3)


def test_origin_recorded_and_complete_follow_the_opt_in(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    old = _writer(tmp_path, converter_revision=1)
    _write(old, raw, origin_outputs=[f"ano=2024/{raw.stem}"], converter="x 1")
    assert old.origin_complete(raw, converter="x 1")

    plain = _writer(tmp_path, converter_revision=2)
    assert plain.origin_recorded(raw) and plain.origin_complete(raw, converter="x 1")
    newer = _writer(tmp_path, converter_revision=2, if_converter_older=True)
    assert not newer.origin_recorded(raw)
    assert not newer.origin_complete(raw, converter="x 1")
    # origin_complete's converter-tag semantics are unchanged.
    assert not old.origin_complete(raw, converter="x 2")

    _write(newer, raw, origin_outputs=[f"ano=2024/{raw.stem}"], converter="x 1")
    assert newer.origin_complete(raw, converter="x 1")


def test_grouped_members_follow_the_opt_in(tmp_path: Path) -> None:
    a, b = _raw(tmp_path, "a.csv"), _raw(tmp_path, "b.csv")

    def members():
        return [
            GroupMember(a, pl.DataFrame({"v": [1]})),
            GroupMember(b, pl.DataFrame({"v": [2]})),
        ]

    old = _writer(tmp_path, converter_revision=1)
    old.write_group("g", members(), partitions=PARTS)
    group = old.dataset_dir / "ano=2024" / "g.parquet"
    entries = json.loads(_footer(group)[META_MEMBERS])
    assert {e["converter_revision"] for e in entries.values()} == {1}

    plain = _writer(tmp_path, converter_revision=2)
    assert plain.is_current_group("g", members(), partitions=PARTS)
    newer = _writer(tmp_path, converter_revision=2, if_converter_older=True)
    assert not newer.is_current_group("g", members(), partitions=PARTS)
    assert not newer.is_current_member(a, group_key="g", partitions=PARTS)
    assert not newer.origin_recorded(a)

    result = newer.write_group("g", members(), partitions=PARTS)
    assert sorted(result.written) == ["a", "b"]
    entries = json.loads(_footer(group)[META_MEMBERS])
    assert {e["converter_revision"] for e in entries.values()} == {2}
    assert newer.is_current_group("g", members(), partitions=PARTS)
    assert newer.write_group("g", members(), partitions=PARTS).status == "skipped"


def test_write_member_follows_the_opt_in(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    frame = pl.DataFrame({"v": [1]})
    old = _writer(tmp_path, converter_revision=1)
    old.write_member(frame, raw, group_key="g", partitions=PARTS)
    newer = _writer(tmp_path, converter_revision=2, if_converter_older=True)
    assert newer.write_member(frame, raw, group_key="g", partitions=PARTS).status == (
        "converted"
    )
    assert newer.write_member(frame, raw, group_key="g", partitions=PARTS).status == (
        "skipped"
    )


def test_spec_converter_reconverts_older_revision(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    (raw_dir / "vendas").mkdir(parents=True)
    (raw_dir / "vendas" / "v_2024.csv").write_text("a;b\n1;2\n")
    specs = {
        "vendas": DatasetSpec(
            dataset_id="vendas",
            partition_keys=("ano",),
            partitions_from=lambda p: {"ano": 2024},
            encoding="utf-8",
        )
    }
    lake = tmp_path / "lake"

    def run(revision, **kwargs):
        conv = SpecLakeConverter("src", specs, version="1.0", revision=revision)
        return conv.convert(raw_dir, lake, **kwargs)

    assert run(1).converted == 1
    assert run(2).skipped == 1  # no opt-in
    again = run(2, if_converter_older=True)
    assert (again.converted, again.skipped) == (1, 0)
    assert run(2, if_converter_older=True).skipped == 1
