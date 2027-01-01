"""The run state files under ``.build``."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from quantilica.analytics.lake_build_base import EVENT_RUN_COMPLETE, EVENT_RUN_START

if TYPE_CHECKING:
    from quantilica.analytics.lake_build_base import TaskRecord


@dataclass
class _RunState:
    """What one ``.build/<run-id>.jsonl`` says: last status per task, and
    whether the closing line is there."""

    run_id: str
    path: Path
    status: dict[tuple[str, str], str] = field(default_factory=dict)
    complete: bool = False
    last_time: str = ""
    force: bool = False  # the header says the run was started with ``force``


def _read_run(path: Path) -> _RunState:
    run = _RunState(run_id=path.stem, path=path)
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            try:
                rec = json.loads(line)
                if rec.get("event") == EVENT_RUN_COMPLETE:
                    run.complete = True
                    run.last_time = max(run.last_time, str(rec.get("finished_at", "")))
                    continue
                if rec.get("event") == EVENT_RUN_START:
                    run.force = rec.get("force") is True
                    run.last_time = max(run.last_time, str(rec.get("started_at", "")))
                    continue
                key = (rec["source"], rec["dataset"])
                run.status[key] = rec["status"]  # a later line overrides
                run.last_time = max(run.last_time, str(rec.get("finished_at", "")))
            except (ValueError, KeyError, TypeError, AttributeError):
                continue  # linha truncada por queda de energia
    return run


def _run_order(run: _RunState) -> tuple[str, str, int]:
    # Instante da última linha; empate (execuções no mesmo segundo): "<id>-2"
    # vem depois de "<id>".
    base, _, n = run.run_id.rpartition("-")
    if base and n.isdigit():
        return run.last_time, base, int(n)
    return run.last_time, run.run_id, 1


def _load_runs(build_dir: Path) -> list[_RunState]:
    """Every run in ``.build/``, oldest first."""
    runs = [_read_run(p) for p in build_dir.glob("*.jsonl")]
    return sorted(runs, key=_run_order)


def _new_run_id(build_dir: Path) -> str:
    base = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    run_id, n = base, 1
    while (build_dir / f"{run_id}.jsonl").exists():
        n += 1
        run_id = f"{base}-{n}"
    return run_id


def _append_line(path: Path, data: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(data, ensure_ascii=False) + "\n")
        fh.flush()
        os.fsync(fh.fileno())


def _append_record(path: Path, record: TaskRecord) -> None:
    _append_line(path, asdict(record))


def _open_run(path: Path, run_id: str, force: bool) -> None:
    """Header (first line) of a new run started with ``force``."""
    _append_line(
        path,
        {
            "run_id": run_id,
            "event": EVENT_RUN_START,
            "force": force,
            "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
        },
    )


def _close_run(path: Path, run_id: str, tasks: int, failed: int) -> None:
    _append_line(
        path,
        {
            "run_id": run_id,
            "event": EVENT_RUN_COMPLETE,
            "finished_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "tasks": tasks,
            "failed": failed,
        },
    )


def _end_with_newline(path: Path) -> None:
    """A run cut by a power failure may end in a half line; keep the next one apart."""
    with path.open("rb+") as fh:
        fh.seek(0, os.SEEK_END)
        if fh.tell() == 0:
            return
        fh.seek(-1, os.SEEK_END)
        if fh.read(1) != b"\n":
            fh.write(b"\n")
