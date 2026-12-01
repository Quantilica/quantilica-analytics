"""Microbenchmark of the fixed cost of ``LakeWriter.write_group``.

Writes ``N`` tiny groups (one member each, a few rows, one partition per group,
the shape of a conversion with many small groups) and reports the time per
group. Not part of the test suite::

    uv run python benchmarks/write_group.py --groups 100 --rows 20
    uv run python benchmarks/write_group.py --mode session   # one connection
    uv run python benchmarks/write_group.py --profile        # where the time goes

``--mode`` is ``call`` (the default API: one DuckDB connection per call) or
``session`` (``with writer.session():`` around the loop). ``--profile`` also
prints the time spent opening connections, in fsync and in ``_stage_member``.
The lake is created under ``--workdir`` (default
``~/.cache/quantilica-analytics-conexao``) and removed at the end.
"""

from __future__ import annotations

import argparse
import contextlib
import shutil
import statistics
import time
from pathlib import Path

import polars as pl
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake
from quantilica.analytics.lake import GroupMember, LakeWriter


class _Timers:
    """Accumulates wall time of the functions it wraps (``name -> seconds``)."""

    def __init__(self) -> None:
        self.total: dict[str, float] = {}
        self.calls: dict[str, int] = {}
        self._undo: list = []

    def wrap(self, owner, attr: str, label: str) -> None:
        original = getattr(owner, attr)

        def timed(*args, **kwargs):
            start = time.perf_counter()
            try:
                return original(*args, **kwargs)
            finally:
                self.total[label] = self.total.get(label, 0.0) + (
                    time.perf_counter() - start
                )
                self.calls[label] = self.calls.get(label, 0) + 1

        setattr(owner, attr, timed)
        self._undo.append((owner, attr, original))

    def restore(self) -> None:
        for owner, attr, original in reversed(self._undo):
            setattr(owner, attr, original)
        self._undo.clear()


def _writer(root: Path) -> LakeWriter:
    return LakeWriter(
        root / "src" / "ds",
        DatasetDescriptor(
            source_id="src",
            dataset_id="ds",
            alias="ds",
            partition_keys=["ano"],
            partition_types={"ano": "varchar"},
        ),
    )


def _members(root: Path, groups: int, rows: int) -> list[tuple[str, dict, list]]:
    raw = root / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    out = []
    for i in range(groups):
        src = raw / f"serie{i:04d}@20260101.csv"
        src.write_text(src.name)
        frame = pl.DataFrame(
            {"sercodigo": [f"S{i}"] * rows, "valor": [float(r) for r in range(rows)]}
        )
        out.append((f"g{i:04d}", {"ano": str(2000 + i)}, [GroupMember(src, frame)]))
    return out


def run(root: Path, groups: int, rows: int, mode: str, profile: bool) -> dict:
    writer = _writer(root / "lake")
    plan = _members(root, groups, rows)
    timers = _Timers()
    if profile:
        timers.wrap(lake, "_connect", "connect")
        timers.wrap(lake, "_durable_replace", "fsync+replace")
        timers.wrap(LakeWriter, "_stage_member", "stage_member")
        timers.wrap(LakeWriter, "_plan_group", "plan_group")
    per_group: list[float] = []
    session = (
        writer.session() if mode == "session" else contextlib.nullcontext()  # type: ignore[attr-defined]
    )
    started = time.perf_counter()
    try:
        with session:
            for key, partitions, members in plan:
                t0 = time.perf_counter()
                result = writer.write_group(key, members, partitions=partitions)
                per_group.append(time.perf_counter() - t0)
                assert result.status == "converted"
    finally:
        timers.restore()
    elapsed = time.perf_counter() - started
    return {
        "elapsed": elapsed,
        "per_group": per_group,
        "timers": timers.total,
        "calls": timers.calls,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--groups", type=int, default=100)
    parser.add_argument("--rows", type=int, default=20)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--mode", choices=["call", "session"], default="call")
    parser.add_argument("--profile", action="store_true")
    parser.add_argument(
        "--workdir",
        type=Path,
        default=Path.home() / ".cache" / "quantilica-analytics-conexao",
    )
    args = parser.parse_args()
    runs = []
    for n in range(args.repeat):
        root = args.workdir / f"bench-{args.mode}-{n}"
        shutil.rmtree(root, ignore_errors=True)
        try:
            runs.append(run(root, args.groups, args.rows, args.mode, args.profile))
        finally:
            shutil.rmtree(root, ignore_errors=True)
    totals = [r["elapsed"] for r in runs]
    best = min(runs, key=lambda r: r["elapsed"])
    per = best["per_group"]
    print(
        f"mode={args.mode} groups={args.groups} rows={args.rows} repeat={args.repeat}"
    )
    print(
        f"total: best {min(totals):.3f}s  median {statistics.median(totals):.3f}s  "
        f"| per group (best run): median {statistics.median(per) * 1000:.1f} ms, "
        f"mean {statistics.fmean(per) * 1000:.1f} ms"
    )
    if args.profile:
        for label, secs in sorted(best["timers"].items(), key=lambda kv: -kv[1]):
            calls = best["calls"][label]
            print(
                f"  {label:14s} {secs:7.3f}s  {secs / best['elapsed'] * 100:5.1f}% "
                f"of total  {secs / calls * 1000:6.2f} ms/call  ({calls} calls)"
            )


if __name__ == "__main__":
    main()
