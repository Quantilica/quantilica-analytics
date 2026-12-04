"""``LakeWriter.prune_outputs``: remove the outputs of raw files no longer wanted."""

from __future__ import annotations

import json
import multiprocessing
import os
import threading
from pathlib import Path

import polars as pl
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import ConvertResult, LakeError, LakeWriter
from quantilica.analytics.lake import GroupMember


def _writer(tmp_path: Path, dataset: str = "ds", source: str = "src", **kw):
    return LakeWriter(
        tmp_path / "lake" / source / dataset,
        DatasetDescriptor(
            source_id=source,
            dataset_id=dataset,
            alias=dataset,
            partition_keys=["ano"],
            partition_types={"ano": "int"},
        ),
        **kw,
    )


def _raw(tmp_path: Path, name: str) -> Path:
    path = tmp_path / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(name)
    return path


def _put(writer: LakeWriter, raw: Path, year: int, **kw) -> Path:
    return writer.write_polars(
        pl.DataFrame({"v": [year]}), raw, partitions={"ano": year}, **kw
    ).output


def _parquets(writer: LakeWriter) -> set[str]:
    return {
        p.relative_to(writer.dataset_dir).as_posix()
        for p in writer.dataset_dir.rglob("*.parquet")
    }


def test_removes_only_what_is_not_kept(tmp_path: Path) -> None:
    w = _writer(tmp_path)
    for year, name in ((2020, "a.csv"), (2021, "b.csv"), (2022, "c.csv")):
        _put(w, _raw(tmp_path, name), year)
    gone = w.prune_outputs({"a.csv", "c.csv"}, dry_run=False)
    assert [p.path.name for p in gone] == ["b.parquet"]
    assert gone[0].removed and gone[0].origins == ("b.csv",)
    assert _parquets(w) == {"ano=2020/a.parquet", "ano=2022/c.parquet"}
    assert not (w.dataset_dir / "ano=2021").exists()  # empty folder goes too
    assert w.dataset_dir.is_dir()


def test_dry_run_is_the_default_and_removes_nothing(tmp_path: Path) -> None:
    w = _writer(tmp_path)
    _put(w, _raw(tmp_path, "a.csv"), 2020)
    _put(w, _raw(tmp_path, "b.csv"), 2021)
    before = _parquets(w)
    would = w.prune_outputs({"a.csv"})
    assert [p.path.name for p in would] == ["b.parquet"]
    assert not would[0].removed
    assert _parquets(w) == before
    assert _parquets(w) == before and w.prune_outputs({"a.csv"}) == would


def test_every_part_of_a_split_output_goes(tmp_path: Path) -> None:
    w = _writer(tmp_path, max_part_bytes=1)
    out = w.write_polars(
        pl.DataFrame({"v": list(range(50))}),
        _raw(tmp_path, "big.csv"),
        partitions={"ano": 2020},
    ).outputs
    assert len(out) > 1
    keep = _put(_writer(tmp_path), _raw(tmp_path, "k.csv"), 2021)
    gone = w.prune_outputs({"k.csv"}, dry_run=False)
    assert {p.path for p in gone} == set(out)
    assert keep.exists()


def test_other_dataset_and_source_are_untouched(tmp_path: Path) -> None:
    w = _writer(tmp_path)
    other_ds = _writer(tmp_path, "other")
    other_src = _writer(tmp_path, source="elsewhere")
    raw = _raw(tmp_path, "x.csv")
    for writer in (w, other_ds, other_src):
        _put(writer, raw, 2020)
    w.prune_outputs({"keep.csv"}, dry_run=False)
    assert _parquets(w) == set()
    assert _parquets(other_ds) == {"ano=2020/x.parquet"}
    assert _parquets(other_src) == {"ano=2020/x.parquet"}


def test_foreign_parquet_inside_the_dataset_folder_is_kept(tmp_path: Path) -> None:
    """A Parquet that says it belongs to another dataset is not this writer's."""
    w = _writer(tmp_path)
    stray = _put(_writer(tmp_path, "other"), _raw(tmp_path, "x.csv"), 2020)
    target = w.dataset_dir / "ano=2020"
    target.mkdir(parents=True)
    moved = target / "x.parquet"
    moved.write_bytes(stray.read_bytes())
    assert w.prune_outputs({"nothing.csv"}, dry_run=False) == []
    assert moved.exists()


def test_a_missing_raw_file_is_no_reason(tmp_path: Path) -> None:
    """The keep set decides, not the raw tree: an archived-away raw stays wanted."""
    w = _writer(tmp_path)
    raw = _raw(tmp_path, "a.csv")
    out = _put(w, raw, 2020)
    raw.unlink()
    assert w.prune_outputs({"a.csv"}, dry_run=False) == []
    assert out.exists()


def test_scope_limits_the_partitions_examined(tmp_path: Path) -> None:
    w = _writer(tmp_path)
    _put(w, _raw(tmp_path, "a.csv"), 2020)
    _put(w, _raw(tmp_path, "b.csv"), 2021)
    gone = w.prune_outputs({"zzz.csv"}, scope={"ano": 2021}, dry_run=False)
    assert [p.path.name for p in gone] == ["b.parquet"]
    assert _parquets(w) == {"ano=2020/a.parquet"}


def test_empty_keep_set_refuses_to_delete_but_can_preview(tmp_path: Path) -> None:
    w = _writer(tmp_path)
    out = _put(w, _raw(tmp_path, "a.csv"), 2020)
    with pytest.raises(ValueError, match="keep_origins"):
        w.prune_outputs([], dry_run=False)
    assert out.exists()
    assert len(w.prune_outputs([])) == 1


def test_missing_dataset_is_empty_and_creates_nothing(tmp_path: Path) -> None:
    w = _writer(tmp_path)
    assert w.prune_outputs({"a.csv"}, dry_run=False) == []
    assert not w.dataset_dir.exists()


def test_grouped_file_goes_only_when_no_member_is_kept(tmp_path: Path, caplog) -> None:
    w = _writer(tmp_path)
    a, b = _raw(tmp_path, "a.csv"), _raw(tmp_path, "b.csv")
    w.write_group(
        "g",
        [
            GroupMember(a, pl.DataFrame({"v": [1]})),
            GroupMember(b, pl.DataFrame({"v": [2]})),
        ],
        partitions={"ano": 2020},
    )
    with caplog.at_level("WARNING"):
        assert w.prune_outputs({"a.csv"}, dry_run=False) == []
    assert "not pruned" in caplog.text
    assert _parquets(w) == {"ano=2020/g.parquet"}
    gone = w.prune_outputs({"other.csv"}, dry_run=False)
    assert gone[0].origins == ("a.csv", "b.csv")
    assert _parquets(w) == set()


def test_grouped_file_with_a_member_without_origin_is_kept(tmp_path: Path) -> None:
    """A member that cites no origin says nothing about being unwanted."""
    import pyarrow.parquet as pq

    w = _writer(tmp_path)
    a, b = _raw(tmp_path, "a.csv"), _raw(tmp_path, "b.csv")
    w.write_group(
        "g",
        [
            GroupMember(a, pl.DataFrame({"v": [1]})),
            GroupMember(b, pl.DataFrame({"v": [2]})),
        ],
        partitions={"ano": 2020},
    )
    path = w.dataset_dir / "ano=2020" / "g.parquet"
    table = pq.read_table(path)
    meta = dict(table.schema.metadata)
    members = json.loads(meta[b"quantilica.members"])
    members["b"]["origin_file"] = None  # one member with no origin
    meta[b"quantilica.members"] = json.dumps(members).encode()
    pq.write_table(table.replace_schema_metadata(meta), path)

    assert w.prune_outputs({"zzz.csv"}, dry_run=False) == []
    assert path.exists()


def test_queries_see_the_removal(tmp_path: Path) -> None:
    w = _writer(tmp_path)
    raw = _raw(tmp_path, "a.csv")
    _put(w, raw, 2020)
    assert w.origin_recorded(raw)
    w.prune_outputs({"b.csv"}, dry_run=False)
    assert not w.origin_recorded(raw)
    assert _writer(tmp_path).prune_outputs({"b.csv"}) == []


def _hold_lock(dataset_dir: str, ready, release) -> None:
    from quantilica.core.lake import dataset_lock

    with dataset_lock(Path(dataset_dir)):
        ready.set()
        release.wait(30)


def test_takes_the_dataset_lock(tmp_path: Path, monkeypatch) -> None:
    import quantilica.analytics.lake as lake

    w = _writer(tmp_path)
    _put(w, _raw(tmp_path, "a.csv"), 2020)
    taken: list[Path] = []
    real = lake.dataset_lock

    def spy(directory, **kw):
        taken.append(Path(directory))
        return real(directory, **kw)

    monkeypatch.setattr(lake, "dataset_lock", spy)
    w.prune_outputs({"a.csv"})  # even a dry run
    w.prune_outputs({"a.csv"}, dry_run=False)
    assert taken == [w.dataset_dir, w.dataset_dir]


@pytest.mark.skipif(os.name == "nt", reason="flock semantics")
def test_waits_for_a_lock_held_by_another_process(tmp_path: Path) -> None:
    w = _writer(tmp_path)
    out = _put(w, _raw(tmp_path, "a.csv"), 2020)
    ctx = multiprocessing.get_context("spawn")
    ready, release = ctx.Event(), ctx.Event()
    proc = ctx.Process(target=_hold_lock, args=(str(w.dataset_dir), ready, release))
    proc.start()
    done = threading.Event()
    removed: list = []

    def prune() -> None:
        removed.extend(w.prune_outputs({"zzz.csv"}, dry_run=False))
        done.set()

    try:
        assert ready.wait(30)
        thread = threading.Thread(target=prune)
        thread.start()
        assert not done.wait(1.0)  # blocked on the lock
        assert out.exists()
        release.set()
        assert done.wait(30)
        thread.join()
    finally:
        release.set()
        proc.join(30)
    assert len(removed) == 1 and not out.exists()


def test_prune_inside_this_modules_lock_does_not_deadlock(tmp_path: Path) -> None:
    from quantilica.analytics.lake import dataset_lock

    w = _writer(tmp_path)
    out = _put(w, _raw(tmp_path, "a.csv"), 2020)
    done = threading.Event()
    removed: list = []

    def run() -> None:
        with dataset_lock(w.dataset_dir):
            removed.extend(w.prune_outputs({"zzz.csv"}, dry_run=False))
            with dataset_lock(w.dataset_dir):  # nested, same thread
                pass
        done.set()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert done.wait(30), "prune_outputs waited for a lock its own thread holds"
    assert len(removed) == 1 and not out.exists()


@pytest.mark.skipif(os.name == "nt", reason="flock semantics")
def test_lock_timeout_turns_a_self_held_core_lock_into_an_error(tmp_path: Path) -> None:
    from quantilica.core.lake import dataset_lock as core_lock

    w = _writer(tmp_path)
    out = _put(w, _raw(tmp_path, "a.csv"), 2020)
    with core_lock(w.dataset_dir):  # not reentrant, not known to this module
        with pytest.raises(LakeError, match="not released in 0.2 s"):
            w.prune_outputs({"zzz.csv"}, dry_run=False, lock_timeout=0.2)
    assert out.exists()
    # the lock is free again afterwards
    assert len(w.prune_outputs({"zzz.csv"}, dry_run=False, lock_timeout=5)) == 1


def test_other_threads_still_wait_for_the_lock(tmp_path: Path) -> None:
    from quantilica.analytics.lake import dataset_lock

    w = _writer(tmp_path)
    got = threading.Event()
    with dataset_lock(w.dataset_dir):

        def other() -> None:
            with dataset_lock(w.dataset_dir):
                got.set()

        thread = threading.Thread(target=other, daemon=True)
        thread.start()
        assert not got.wait(0.5)  # reentrancy is per thread
    assert got.wait(30)
    thread.join()


def test_unlistable_directory_aborts(tmp_path: Path, monkeypatch) -> None:
    import quantilica.analytics.lake as lake

    w = _writer(tmp_path)
    out = _put(w, _raw(tmp_path, "a.csv"), 2020)

    def broken(directory):
        raise OSError(5, "EIO")

    monkeypatch.setattr(lake, "_list_origin_dir", broken)
    with pytest.raises(LakeError, match="nothing pruned"):
        w.prune_outputs({"x.csv"}, dry_run=False)
    assert out.exists()


def test_convert_result_has_warnings() -> None:
    result = ConvertResult()
    assert result.warnings == []
    result.warnings.append("1 saída removida")
    assert ConvertResult().warnings == []  # not shared between instances
