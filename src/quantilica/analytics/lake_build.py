"""Resumable, process-isolated builder of the Hive lake.

:func:`lake_build` converts a tree of raw files (``<input_dir>/<source>/...``)
into the lake, one task per ``(source, dataset)``:

* **Tasks come from the converter.** The tasks of a source are the ids of
  ``converter.build_units()`` when the converter has it, else every id in
  ``converter.datasets()``, never the name of a raw folder (the ids do not
  always match the folders). Each task calls
  ``converter.convert(input_dir/<source>, lake_dir, datasets=[unit], force=...)``.
  A converter whose ``datasets()`` lists fine-grained outputs that one
  ``convert`` call writes together (a group and its variants) declares
  ``build_units()`` (the ids to convert) and, optionally,
  ``build_unit_of(dataset_id)`` (the unit that writes a given dataset), so the
  build plans one task per unit and ``datasets=["<fine id>"]`` still finds it.
* **One process per task.** A task runs in its own ``spawn`` process, so a
  ``MemoryError``, a crash or ``os._exit`` in one task never takes the others
  down. On interruption (Ctrl+C, SIGTERM, SIGHUP, Ctrl+Break) the parent ends
  every child *and its descendants* before re-raising.
* **Runs and resuming.** ``<lake_dir>/.build/<run-id>.jsonl`` holds one line per
  finished task and, when the run ends without interruption (with or without
  failed tasks), a closing line
  ``{"run_id": ..., "event": "run_complete", "finished_at": ..., "tasks": n,
  "failed": k}``. On start, if the most recent run has no closing line (it was
  interrupted) the build *resumes* it: same ``run_id`` and file, skipping its
  ``ok`` tasks. If the most recent run is complete, a *new* run starts and runs
  every task; the converters themselves skip files already in the lake with the
  same ``sha256``, so a repeated task is cheap and only what changed is
  reconverted. ``retry_errors`` redoes only the failed tasks of the most recent
  run (plus the unrecorded ones, if it was interrupted); ``force`` starts a new
  run and redoes everything. A ``.jsonl`` written before the closing line
  existed has none, so the newest legacy file is treated as an interrupted run.
  There are no global phase markers.
* **A run started with ``force`` stays a ``force`` run.** Its first line is a
  header ``{"run_id": ..., "event": "run_start", "force": true, "started_at":
  ...}`` (a run without ``force`` has no header; a file without the field counts
  as not forced). If such a run is interrupted, a later call *resumes* it, with
  ``force`` still on: the ``ok`` tasks are skipped and the others are redone
  reconverting over what the lake already holds. The call that resumes it passes
  that run's ``run_id`` (with or without ``force=True``) or passes neither
  ``run_id`` nor ``force`` (a run never changes mode halfway: resuming it without
  ``force`` would skip files the lake still has from an older build as if they
  were converted). A call with ``force=True`` and no ``run_id`` never resumes: it
  always starts a new run. A library can tell that this version resumes ``force``
  runs by :data:`RESUMES_FORCED_RUN`.
* **Resources and safety nets.** DuckDB memory, threads and the scratch
  directory are parameters (they become the ``QUANTILICA_DUCKDB_MEMORY``,
  ``QUANTILICA_DUCKDB_THREADS`` and ``QUANTILICA_LAKE_SCRATCH`` variables in
  each child), free disk space is checked up front, and the machine is kept
  from sleeping meanwhile (:func:`keep_awake`).

Import it as ``quantilica.analytics.lake_build`` (the package ``__init__`` does
not re-export the function, so the name does not shadow the module).
"""

from __future__ import annotations

import contextlib
import importlib
import json
import logging
import multiprocessing
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
import warnings
from collections.abc import Collection, Iterator, Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from multiprocessing.connection import wait as wait_ready
from pathlib import Path
from typing import Any

from quantilica.core.lake import load_lake_converter

from quantilica.analytics.lake import IF_CONVERTER_OLDER_ENV, LAKE_SCRATCH_ENV
from quantilica.analytics.lake_publish import (
    LakePublishError,
    clear_marker,
    marker_path,
    read_build_manifest,
    read_marker,
    write_build_manifest,
    write_marker,
)

logger = logging.getLogger("quantilica.analytics.lake_build")

BUILD_DIRNAME = ".build"
DUCKDB_MEMORY_ENV = "QUANTILICA_DUCKDB_MEMORY"
DUCKDB_THREADS_ENV = "QUANTILICA_DUCKDB_THREADS"
EVENT_RUN_COMPLETE = "run_complete"
EVENT_RUN_START = "run_start"
# Marca de capacidade: esta versão retoma a execução interrompida iniciada com
# ``force`` (as anteriores recomeçam do zero quando recebem ``force``).
RESUMES_FORCED_RUN = True
STATUS_OK = "ok"
STATUS_ERROR = "erro"
# Estimativas conservadoras da pré-checagem de disco, como fração do bruto
# pendente: o Parquet do lake fica em ~35% do bruto (380 GB de 1,1 TB); a
# extração de ZIP/7z e o temporário do DuckDB são transitórios, por arquivo.
DEFAULT_DISK_FACTOR = 0.6
DEFAULT_SCRATCH_FACTOR = 0.25
# Tempo para os filhos saírem após SIGTERM antes do SIGKILL na árvore inteira.
TERMINATE_GRACE_SECONDS = 5.0
_MESSAGE_LIMIT = 2000

PROFILES: dict[str, dict[str, Any]] = {
    "batch": {"workers": 6, "memory": "14GB"},
    "monolithic": {"workers": 1, "memory": "64GB"},
}
# Nomes antigos, aceitos com aviso de depreciação.
PROFILE_ALIASES: dict[str, str] = {
    "96gb-batch": "batch",
    "96gb-monolithic": "monolithic",
}


class LakeBuildError(RuntimeError):
    """The build cannot start (bad arguments, unknown source, no space)."""


class InsufficientDiskError(LakeBuildError):
    """Free space on a volume is below the estimate for the pending raw data."""


@dataclass
class TaskRecord:
    """One line of the ``.build/*.jsonl`` state: a finished task.

    ``status`` is ``"ok"`` or ``"erro"``; ``errors`` counts the converter's
    error messages (``message`` carries the first ones, or the traceback of an
    exception, or how the process died). Times are ISO 8601 in UTC.
    """

    run_id: str
    source: str
    dataset: str
    started_at: str
    finished_at: str
    seconds: float
    status: str
    converted: int = 0
    skipped: int = 0
    errors: int = 0
    message: str | None = None

    @property
    def ok(self) -> bool:
        return self.status == STATUS_OK


@dataclass
class SourceSummary:
    """Totals of one source in a run (files counted by the converters)."""

    source: str
    converted: int = 0
    skipped: int = 0
    errors: int = 0
    tasks_ok: int = 0
    tasks_failed: int = 0
    tasks_already_done: int = 0
    failed_datasets: list[str] = field(default_factory=list)


@dataclass
class BuildSummary:
    """What :func:`lake_build` did.

    * ``sources``: per-source totals (only sources that had tasks);
    * ``failed_tasks``: the tasks that failed in this run;
    * ``previous_failures``: ``(source, dataset)`` that failed in an earlier run
      in the run being resumed and were left alone because ``retry_errors`` was
      off;
    * ``ignored_sources``: folders skipped because they have no converter;
    * ``failed_sources``: sources whose dataset list could not be read;
    * ``resumed_run``: this run continued an interrupted one (same ``run_id``
      and state file) instead of starting a new run;
    * ``force``: the run reconverts with ``force`` (it was started with it, or it
      is the resumption of a run that was).

    :attr:`has_errors` is what a command should turn into its exit code.
    """

    run_id: str
    state_file: Path
    sources: dict[str, SourceSummary] = field(default_factory=dict)
    failed_tasks: list[TaskRecord] = field(default_factory=list)
    previous_failures: list[tuple[str, str]] = field(default_factory=list)
    ignored_sources: dict[str, str] = field(default_factory=dict)
    failed_sources: dict[str, str] = field(default_factory=dict)
    seconds: float = 0.0
    resumed_run: bool = False
    force: bool = False

    @property
    def has_errors(self) -> bool:
        return bool(self.failed_tasks or self.previous_failures or self.failed_sources)

    @property
    def converted(self) -> int:
        return sum(s.converted for s in self.sources.values())

    @property
    def skipped(self) -> int:
        return sum(s.skipped for s in self.sources.values())

    @property
    def errors(self) -> int:
        return sum(s.errors for s in self.sources.values())

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["state_file"] = str(self.state_file)
        data["has_errors"] = self.has_errors
        return data

    def format(self) -> str:
        """Plain-text report, one line per source."""
        lines = [f"lake build {self.run_id} ({self.seconds:.0f}s)"]
        if self.resumed_run:
            lines.append(
                "  resumed: continued an interrupted run"
                + (" (force)" if self.force else "")
            )
        for s in self.sources.values():
            lines.append(
                f"  {s.source}: converted={s.converted} skipped={s.skipped} "
                f"errors={s.errors} | tasks ok={s.tasks_ok} failed={s.tasks_failed} "
                f"already_done={s.tasks_already_done}"
            )
            lines.extend(f"    failed: {s.source}/{d}" for d in s.failed_datasets)
        lines.extend(
            f"  failed earlier (not retried): {src}/{ds}"
            for src, ds in self.previous_failures
        )
        lines.extend(
            f"  source failed: {s}: {r}" for s, r in self.failed_sources.items()
        )
        lines.extend(f"  ignored: {s}: {r}" for s, r in self.ignored_sources.items())
        lines.append("  result: " + ("ERRORS" if self.has_errors else "ok"))
        return "\n".join(lines)


@dataclass(frozen=True)
class _Task:
    source: str
    dataset: str
    input_dir: Path
    size: int  # raw bytes of this dataset (its folder; see ``_dataset_sizes``)
    converter: Any  # None: entry point; str "pkg.mod:attr"; or a picklable object
    source_size: int = 0  # raw bytes of the whole source folder


# --- keep awake -----------------------------------------------------------


@contextlib.contextmanager
def keep_awake(reason: str = "building the Quantilica lake") -> Iterator[None]:
    """Keep the machine from suspending while the block runs.

    Windows: ``SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)``,
    restored on exit. macOS: ``caffeinate -i -w <pid>``. Linux:
    ``systemd-inhibit`` when it is in ``PATH``. The helper process is ended on
    exit and also stops by itself if this process dies. Without any of them it
    only logs a warning, and the block runs anyway.
    """
    release = _acquire_wake_lock(reason)
    try:
        yield
    finally:
        release()


def _acquire_wake_lock(reason: str):
    def nothing() -> None:
        pass

    try:
        if sys.platform.startswith("win"):
            import ctypes

            es_continuous, es_system_required = 0x80000000, 0x00000001
            kernel32 = ctypes.windll.kernel32  # pyright: ignore[reportAttributeAccessIssue]  # ctypes.windll só existe no Windows
            kernel32.SetThreadExecutionState(es_continuous | es_system_required)
            return lambda: kernel32.SetThreadExecutionState(es_continuous)
        if sys.platform == "darwin":
            cmd = ["caffeinate", "-i", "-w", str(os.getpid())]
        elif shutil.which("systemd-inhibit"):
            # O auxiliar morre sozinho quando este processo some (kill -0).
            cmd = [
                "systemd-inhibit",
                "--what=idle:sleep",
                "--who=quantilica",
                f"--why={reason}",
                "--mode=block",
                "sh",
                "-c",
                'while kill -0 "$0" 2>/dev/null; do sleep 5; done',
                str(os.getpid()),
            ]
        else:
            logger.warning("no way to block suspension on this system; continuing")
            return nothing
        helper = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(0.2)  # falha imediata (sem sessão logind, binário ausente)
        if helper.poll() is not None:
            logger.warning("%s exited at once; the system may suspend", cmd[0])
            return nothing

        def stop() -> None:
            helper.terminate()
            try:
                helper.wait(5)
            except subprocess.TimeoutExpired:
                helper.kill()

        return stop
    except Exception as exc:  # noqa: BLE001 - nunca impede o build
        logger.warning("could not block suspension (%s); continuing", exc)
        return nothing


# --- planning -------------------------------------------------------------


def _dir_size(path: Path) -> int:
    total = 0
    stack = [str(path)]
    while stack:
        try:
            with os.scandir(stack.pop()) as entries:
                for entry in entries:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(entry.path)
                        elif entry.is_file():
                            total += entry.stat().st_size
                    except OSError:
                        pass
        except OSError:
            pass
    return total


def _dataset_sizes(
    folder: Path, datasets: list[str], source_size: int
) -> dict[str, int]:
    """Raw bytes of each dataset of a source, to dispatch the largest first.

    A dataset that has a folder of its own under the source (``<source>/<dataset>``,
    the layout of the raw tree) weighs that folder. What is left of the source
    (``source_size`` minus those folders) is shared equally by the datasets with
    no folder (several datasets that come from one folder); with no folder at all
    the source is shared equally and the datasets keep the order of the converter.
    """
    own = {ds: _dir_size(folder / ds) for ds in datasets if (folder / ds).is_dir()}
    rest = [ds for ds in datasets if ds not in own]
    share = max(source_size - sum(own.values()), 0) // len(rest) if rest else 0
    return {ds: own[ds] if ds in own else share for ds in datasets}


def _resolve_converter(source: str, ref: Any) -> Any | None:
    """The converter for ``source``: ``ref`` (object or ``"pkg.mod:attr"``) or
    the ``quantilica.lake`` entry point."""
    if ref is None:
        return load_lake_converter(source)
    if isinstance(ref, str):
        module_name, _, attr = ref.partition(":")
        return getattr(importlib.import_module(module_name), attr)
    return ref


def _existing_ancestor(path: Path) -> Path:
    probe = path.resolve()
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    return probe


def _volume_of(path: Path) -> object:
    """Identity of the volume that holds ``path`` (an existing path)."""
    return os.stat(path).st_dev


@dataclass
class _VolumeNeed:
    """What one run asks of one volume."""

    probe: Path
    required: int = 0
    names: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)

    def add(self, amount: int, name: str, source: str | None = None) -> None:
        self.required += amount
        if name not in self.names:
            self.names.append(name)
        if source is not None and source not in self.sources:
            self.sources.append(source)


def _check_disk(
    lake_dir: Path,
    scratch: Path | None,
    source_bytes: Mapping[str, int],
    disk_factor: float,
    scratch_factor: float,
) -> None:
    """Raise :class:`InsufficientDiskError` if the volumes cannot hold the run.

    ``source_bytes`` is the pending raw data of each source. Each source needs
    ``bytes * disk_factor`` on the volume where its folder really is: a source
    folder that is a link (a symbolic link, a Windows junction) counts on the
    volume it points to, not on the one of the lake root. Scratch work needs
    ``bytes * scratch_factor``, on the scratch volume, or on the volume of the
    source it works for when there is no scratch directory; a volume is counted
    once, whoever uses it.
    """
    needs: dict[object, _VolumeNeed] = {}

    def need_for(path: Path) -> _VolumeNeed:
        probe = _existing_ancestor(path)  # resolves links
        return needs.setdefault(_volume_of(probe), _VolumeNeed(probe))

    scratch_total = 0
    for source, size in source_bytes.items():
        here = need_for(lake_dir / source)
        here.add(int(size * disk_factor), "lake", source)
        scratch_need = int(size * scratch_factor)
        if scratch is None:
            here.add(scratch_need, "scratch")
        else:
            scratch_total += scratch_need
    if scratch is not None:
        need_for(scratch).add(scratch_total, "scratch")
    pending_bytes = sum(source_bytes.values())
    for need in needs.values():
        free = shutil.disk_usage(need.probe).free
        if free < need.required:
            where = f" (sources: {', '.join(need.sources)})" if need.sources else ""
            raise InsufficientDiskError(
                f"not enough free space for {' + '.join(need.names)} on "
                f"{need.probe}{where}: {free / 1e9:.1f} GB free, about "
                f"{need.required / 1e9:.1f} GB needed there for "
                f"{pending_bytes / 1e9:.1f} GB of pending raw data in all "
                f"(disk_factor={disk_factor}, scratch_factor={scratch_factor}); "
                "free space or pass check_disk=False to ignore"
            )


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


# --- child process --------------------------------------------------------


def _task_main(conn: Any, spec: dict[str, Any]) -> None:
    """Entry point of a task process: convert one dataset, report on ``conn``."""
    if sys.platform != "win32":
        # Grupo próprio: o pai encerra o filho e os netos com um killpg, e o
        # Ctrl+C do terminal não chega aqui (quem decide é o pai).
        with contextlib.suppress(OSError):
            os.setsid()
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    # Definido ou removido a partir do spec: um valor exportado no ambiente do pai
    # não pode ligar a opção quando o build pediu ``if_converter_older=False``.
    if spec.get("if_converter_older"):
        os.environ[IF_CONVERTER_OLDER_ENV] = "1"
    else:
        os.environ.pop(IF_CONVERTER_OLDER_ENV, None)
    for env, value in (
        (DUCKDB_MEMORY_ENV, spec["memory"]),
        (DUCKDB_THREADS_ENV, spec["threads"]),
        (LAKE_SCRATCH_ENV, spec["scratch"]),
    ):
        if value is not None:
            os.environ[env] = str(value)
    payload: dict[str, Any]
    try:
        converter = _resolve_converter(spec["source"], spec["converter"])
        if converter is None:
            raise LakeBuildError(f"no converter for source {spec['source']!r}")
        outcome = converter.convert(
            Path(spec["input_dir"]),
            Path(spec["lake_dir"]),
            datasets=[spec["dataset"]],
            force=spec["force"],
        )
        payload = {
            "converted": int(outcome.converted),
            "skipped": int(outcome.skipped),
            "errors": [str(e) for e in outcome.errors],
        }
    except Exception:  # noqa: BLE001 - inclui MemoryError; o pai registra e segue
        payload = {
            "converted": 0,
            "skipped": 0,
            "errors": [],
            "exception": traceback.format_exc()[-_MESSAGE_LIMIT:],
        }
    conn.send(payload)
    conn.close()


@dataclass
class _Running:
    task: _Task
    process: Any
    conn: Any
    started_at: str
    t0: float
    group_killed: bool = False


def _describe_exit(exitcode: int | None) -> str:
    if exitcode is None:
        return "process vanished without a result"
    if exitcode < 0:
        try:
            name = signal.Signals(-exitcode).name
        except ValueError:
            name = f"signal {-exitcode}"
        hint = " (possibly out of memory)" if name == "SIGKILL" else ""
        return f"process killed by {name}{hint}"
    return f"process exited with code {exitcode} without a result"


def _join_messages(errors: list[str]) -> str | None:
    if not errors:
        return None
    text = "; ".join(errors[:5])
    if len(errors) > 5:
        text += f" (+{len(errors) - 5} more)"
    return text[:_MESSAGE_LIMIT]


class _Pool:
    """Runs task processes, at most ``workers`` at a time, and ends them all.

    Not a ``concurrent.futures`` pool on purpose: stopping one of those leaves
    its children alive (the cause of the lock-holding orphans), and a worker
    that dies breaks the whole pool.
    """

    def __init__(self, workers: int) -> None:
        self.workers = workers
        self.ctx = multiprocessing.get_context("spawn")
        self.running: list[_Running] = []
        self._job = _WindowsJob.create() if sys.platform.startswith("win") else None

    def start(self, task: _Task, spec: dict[str, Any]) -> None:
        parent_conn, child_conn = self.ctx.Pipe(duplex=False)
        process = self.ctx.Process(
            target=_task_main,
            args=(child_conn, spec),
            name=f"lake-build:{task.source}/{task.dataset}",
        )
        started_at = datetime.now(UTC).isoformat(timespec="seconds")
        process.start()
        child_conn.close()  # sem a ponta do filho aqui, a morte dele vira EOF
        if self._job is not None and process.pid is not None:
            self._job.assign(process.pid)
        self.running.append(
            _Running(task, process, parent_conn, started_at, time.monotonic())
        )

    def collect(self, timeout: float = 1.0) -> list[tuple[_Running, dict[str, Any]]]:
        """Wait for finished tasks; return ``(running, payload)`` for each."""
        waitables = [r.conn for r in self.running] + [
            r.process.sentinel for r in self.running
        ]
        wait_ready(waitables, timeout)
        done = []
        for r in list(self.running):
            payload = self._payload(r)
            if payload is None:
                continue
            self.running.remove(r)
            self._reap(r)
            done.append((r, payload))
        return done

    def _payload(self, r: _Running) -> dict[str, Any] | None:
        try:
            if r.conn.poll():
                return r.conn.recv()
        except (EOFError, OSError):
            pass  # o filho morreu sem enviar o resultado
        else:
            if not wait_ready([r.process.sentinel], 0):  # is_alive() colheria
                return None
        # Morreu sem resultado (crash, OOM kill): limpa os netos, depois colhe.
        _kill_tree(r.process, hard=True)
        r.group_killed = True
        r.process.join(5)
        return {
            "converted": 0,
            "skipped": 0,
            "errors": [],
            "exception": _describe_exit(r.process.exitcode),
        }

    def _reap(self, r: _Running) -> None:
        # Espera sem colher o filho: o pid só é liberado no join, depois do kill
        # do grupo (senão o killpg poderia atingir um pid reaproveitado).
        if not r.group_killed:
            wait_ready([r.process.sentinel], TERMINATE_GRACE_SECONDS)
            # Filho que não sai depois de entregar o resultado, ou netos que ficaram.
            _kill_tree(r.process, hard=True)
        r.process.join(TERMINATE_GRACE_SECONDS)
        r.conn.close()
        r.process.close()

    def terminate_all(self) -> None:
        """End every running child and all of its descendants."""
        running, self.running = self.running, []
        for r in running:
            _kill_tree(r.process, hard=False)
        deadline = time.monotonic() + TERMINATE_GRACE_SECONDS
        for r in running:
            wait_ready([r.process.sentinel], max(0.0, deadline - time.monotonic()))
        for r in running:
            _kill_tree(r.process, hard=True)
            r.process.join(TERMINATE_GRACE_SECONDS)
            with contextlib.suppress(Exception):
                r.conn.close()
            with contextlib.suppress(Exception):
                r.process.close()
        if self._job is not None:
            self._job.close()
            self._job = None


def _running(process: Any) -> bool:
    """Whether ``process`` has not exited (without reaping it, unlike is_alive)."""
    return not wait_ready([process.sentinel], 0)


def _kill_tree(process: Any, *, hard: bool) -> None:
    """Terminate ``process`` and its descendants (SIGTERM, or SIGKILL if ``hard``).

    POSIX: the child leads its own process group (``setsid``), so ``killpg``
    reaches the grandchildren even when the child itself has exited (call it
    before reaping the child, so its pid is not reused). Windows:
    ``taskkill /T /F`` walks the process tree (the job object, when available,
    is the safety net for the detached ones).
    """
    pid = process.pid
    if pid is None:
        return
    if sys.platform == "win32":
        if hard or _running(process):
            subprocess.run(
                ["taskkill", "/PID", str(pid), "/T", "/F"],
                capture_output=True,
                check=False,
            )
        return
    sig = signal.SIGKILL if hard else signal.SIGTERM
    try:
        os.killpg(pid, sig)
    except (ProcessLookupError, PermissionError):
        # Ainda sem grupo próprio (corrida com o setsid) ou já sem membros.
        if _running(process):
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, sig)


class _WindowsJob:
    """Job object that kills its processes when the handle closes (parent death
    included). Best effort: ``create`` returns ``None`` if anything fails."""

    def __init__(self, kernel32: Any, handle: Any) -> None:
        self._k32 = kernel32
        self._handle = handle

    @classmethod
    def create(cls) -> _WindowsJob | None:
        try:
            import ctypes
            from ctypes import wintypes

            k32 = ctypes.WinDLL("kernel32", use_last_error=True)  # pyright: ignore[reportAttributeAccessIssue]  # ctypes.WinDLL só existe no Windows
            k32.CreateJobObjectW.restype = wintypes.HANDLE
            k32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
            k32.SetInformationJobObject.argtypes = [
                wintypes.HANDLE,
                ctypes.c_int,
                wintypes.LPVOID,
                wintypes.DWORD,
            ]
            k32.OpenProcess.restype = wintypes.HANDLE
            k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            k32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
            k32.CloseHandle.argtypes = [wintypes.HANDLE]

            class BasicLimits(ctypes.Structure):
                _fields_ = [
                    ("PerProcessUserTimeLimit", ctypes.c_int64),
                    ("PerJobUserTimeLimit", ctypes.c_int64),
                    ("LimitFlags", wintypes.DWORD),
                    ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t),
                    ("ActiveProcessLimit", wintypes.DWORD),
                    ("Affinity", ctypes.c_size_t),
                    ("PriorityClass", wintypes.DWORD),
                    ("SchedulingClass", wintypes.DWORD),
                ]

            class IoCounters(ctypes.Structure):
                _fields_ = [(n, ctypes.c_uint64) for n in "abcdef"]

            class ExtendedLimits(ctypes.Structure):
                _fields_ = [
                    ("BasicLimitInformation", BasicLimits),
                    ("IoInfo", IoCounters),
                    ("ProcessMemoryLimit", ctypes.c_size_t),
                    ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t),
                    ("PeakJobMemoryUsed", ctypes.c_size_t),
                ]

            handle = k32.CreateJobObjectW(None, None)
            if not handle:
                return None
            info = ExtendedLimits()
            info.BasicLimitInformation.LimitFlags = 0x2000  # KILL_ON_JOB_CLOSE
            ok = k32.SetInformationJobObject(
                handle, 9, ctypes.byref(info), ctypes.sizeof(info)
            )
            if not ok:
                k32.CloseHandle(handle)
                return None
            return cls(k32, handle)
        except Exception as exc:  # noqa: BLE001
            logger.debug("job object unavailable: %s", exc)
            return None

    def assign(self, pid: int) -> None:
        # PROCESS_SET_QUOTA | PROCESS_TERMINATE
        proc = self._k32.OpenProcess(0x0100 | 0x0001, False, pid)
        if proc:
            self._k32.AssignProcessToJobObject(self._handle, proc)
            self._k32.CloseHandle(proc)

    def close(self) -> None:
        self._k32.CloseHandle(self._handle)


@contextlib.contextmanager
def _interrupts_as_keyboard_interrupt() -> Iterator[None]:
    """Turn SIGTERM/SIGHUP/Ctrl+Break into ``KeyboardInterrupt`` in the main
    thread, so one ``except`` path ends the children for every kind of stop."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    def handler(signum: int, frame: Any) -> None:
        raise KeyboardInterrupt(f"interrupted by signal {signum}")

    previous: dict[int, Any] = {}
    for name in ("SIGTERM", "SIGHUP", "SIGBREAK"):
        signum = getattr(signal, name, None)
        if signum is not None:
            previous[signum] = signal.signal(signum, handler)
    try:
        yield
    finally:
        for signum, old in previous.items():
            signal.signal(signum, old)


# --- public API -----------------------------------------------------------


def lake_build(
    input_dir: str | os.PathLike[str],
    lake_dir: str | os.PathLike[str],
    *,
    sources: list[str] | None = None,
    datasets: list[str] | None = None,
    profile: str | None = None,
    workers: int | None = None,
    memory: str | None = None,
    threads: int | None = None,
    scratch: str | os.PathLike[str] | None = None,
    force: bool = False,
    if_converter_older: bool = False,
    retry_errors: bool = False,
    check_disk: bool = True,
    disk_factor: float = DEFAULT_DISK_FACTOR,
    scratch_factor: float = DEFAULT_SCRATCH_FACTOR,
    prevent_sleep: bool = True,
    converters: Mapping[str, Any] | None = None,
    run_id: str | None = None,
) -> BuildSummary:
    """Convert the raw tree under ``input_dir`` into ``lake_dir``.

    Args:
        input_dir: Raw tree with one folder per source (``<input_dir>/<source>``);
            usually a "current versions" view.
        lake_dir: Root of the lake. The state goes to ``<lake_dir>/.build/``.
        sources: Sources to build. ``None`` takes every sub-folder of
            ``input_dir`` that has a converter (the others are reported in
            ``ignored_sources``). A name without folder or converter raises
            :class:`LakeBuildError`.
        datasets: Datasets to build (e.g. ``["sia-pa"]``). Filters tasks to
            the units that write them: a converter with ``build_units()``
            and ``build_unit_of()`` maps a fine-grained id to its unit (one
            task however many of its datasets are asked for); otherwise an id
            is its own task. An id that matches no task is logged as a
            warning.
        profile: Resource allocation profile (``"batch"``: 6 workers x 14GB;
            ``"monolithic"``: 1 worker x 64GB). The old names ``"96gb-batch"``
            and ``"96gb-monolithic"`` still work but are deprecated. Explicit
            ``workers`` or ``memory`` take precedence.
        workers: Parallel task processes (default: half the CPUs, at most 4).
        memory: DuckDB ``memory_limit`` of each task, such as ``"12GB"``.
        threads: DuckDB threads of each task.
        scratch: Directory for archive extraction and DuckDB's temporary files
            (put it on a fast disk).
        force: Start a new run and redo every task with ``force``, reconverting
            even what the lake has current. The run records ``force`` in its
            header. Without ``run_id`` it always starts a new run, never
            resuming one. To resume an interrupted ``force`` run (its ``ok``
            tasks skipped, the others redone with ``force``), pass its
            ``run_id`` or call without ``force``; see below.
        if_converter_older: Reconvert only what a converter marks as outdated: a
            converter that declares a revision (``LakeWriter(converter_revision=
            ...)``) redoes the raw files whose output was written with a lower
            one; the rest is skipped as usual. It reaches the writers through
            ``QUANTILICA_IF_CONVERTER_OLDER`` in each task process, so a converter
            without a revision is not affected. It only affects the tasks this
            call runs: a resumed run keeps its finished tasks.
        retry_errors: Redo only the tasks that failed in the most recent run,
            finished or not (plus its unrecorded tasks, if it was interrupted).
            Without it, a resumed run leaves its failed tasks alone and reports
            them in ``previous_failures``.
        check_disk: Compare free space with the estimate before converting;
            ``False`` skips the check.
        disk_factor: Lake size as a fraction of the pending raw data.
        scratch_factor: Transient scratch use as a fraction of the pending raw data.
        prevent_sleep: Hold off system suspension meanwhile (:func:`keep_awake`).
        converters: ``{source: converter}`` overriding the ``quantilica.lake``
            entry points. A value is an object (must be picklable, since the
            task processes are spawned) or a ``"package.module:attribute"``
            string imported in the task process.
        run_id: Name of a new run's state file (defaults to a UTC timestamp), or
            of an interrupted run to resume; an already finished run raises
            :class:`LakeBuildError`. With ``force``, it resumes only an
            interrupted run that was itself started with ``force`` (an
            interrupted run without it raises :class:`LakeBuildError`: a run
            does not change mode).

    Publication markers (see :mod:`quantilica.analytics.lake_publish`): before
    converting anything of a source, the build writes
    ``<lake>/<source>/_em-atualizacao.json`` with the run id as ``build_id``.
    When every task of the source finished ``ok`` (none failed in this run or
    in the one being resumed), it writes, atomically,
    ``<lake>/<source>/_build.json`` with the size of **every** Parquet of the
    source (not only the rewritten ones). A source with a failed task, or a run
    that is interrupted, writes no manifest and keeps the marker; the marker is
    removed only by ``lake_audit(clear_marker=True)`` once the audit passes. A
    resumed run publishes every source it marked, also one whose tasks had all
    finished before. A source the run did not change (same Parquets, same sizes
    as its current manifest) keeps that manifest, with its ``build_id``, and
    loses the marker of this run, unless the marker was already there from an
    earlier run (which may have failed).

    A run that ends without interruption (with or without failed tasks) writes
    a final ``run_complete`` line. If the most recent run lacks it, it is
    resumed (same ``run_id``/file, its ``ok`` tasks skipped, ``resumed_run``
    true in the summary); otherwise a new run starts and runs every task, which
    is cheap because the converters skip files already in the lake with the
    same ``sha256``. A state file from before the closing line existed is
    treated as an interrupted run.

    A run started with ``force`` records it in its header and is resumed *as a
    ``force`` run* (``summary.force`` true): the ``ok`` tasks are skipped, the
    unrecorded ones are redone with ``force``. This holds when the next call
    passes that run's ``run_id`` (with or without ``force=True``) or passes
    neither ``run_id`` nor ``force``, since a run that changed mode halfway
    would skip, as converted, files the lake still holds from an older build.
    ``force=True`` without ``run_id`` is not a resumption: it starts a new run,
    as it always did. A run without the field in its header (every file written
    by earlier versions) counts as not forced. Failed tasks follow the usual
    rule: left alone unless ``retry_errors``.

    Returns:
        BuildSummary: per-source totals; check ``has_errors`` for the exit code.

    Raises:
        LakeBuildError: bad arguments or unknown source.
        InsufficientDiskError: not enough free space (see ``check_disk``).
        KeyboardInterrupt: after ending every child process, when interrupted
            by Ctrl+C, SIGTERM, SIGHUP or Ctrl+Break. What finished stays in
            the state file (no closing line), so running again resumes.
    """
    started = time.monotonic()
    input_path, lake_path = Path(input_dir), Path(lake_dir)
    scratch_path = Path(scratch) if scratch is not None else None
    if not input_path.is_dir():
        raise LakeBuildError(f"input directory not found: {input_path}")
    if profile is not None:
        if profile in PROFILE_ALIASES:
            new_name = PROFILE_ALIASES[profile]
            warnings.warn(
                f"profile {profile!r} is deprecated; use {new_name!r}",
                DeprecationWarning,
                stacklevel=2,
            )
            profile = new_name
        if profile not in PROFILES:
            raise LakeBuildError(
                f"unknown profile {profile!r}: expected one of {list(PROFILES)}"
            )
        prof = PROFILES[profile]
        if workers is None:
            workers = prof.get("workers")
        if memory is None:
            memory = prof.get("memory")
    if workers is not None and workers < 1:
        raise LakeBuildError("workers must be at least 1")
    workers = workers or max(1, min(4, (os.cpu_count() or 2) // 2))
    converters = dict(converters or {})

    build_dir = lake_path / BUILD_DIRNAME
    runs = _load_runs(build_dir) if build_dir.is_dir() else []
    resume, reference = _choose_run(runs, run_id, force, retry_errors)
    if resume is not None:
        run_id = resume.run_id
        force = resume.force  # a run keeps the mode it was started with
    else:
        run_id = run_id or _new_run_id(build_dir)
    path = resume.path if resume is not None else build_dir / f"{run_id}.jsonl"
    summary = BuildSummary(
        run_id=run_id, state_file=path, resumed_run=resume is not None, force=force
    )

    tasks = _plan(input_path, sources, datasets, converters, summary)
    pending: list[_Task] = []
    scope = 0  # tasks this run answers for (the closing line's "tasks")
    for task in tasks:
        sums = summary.sources.setdefault(task.source, SourceSummary(task.source))
        status = (
            reference.status.get((task.source, task.dataset)) if reference else None
        )
        if reference is None:
            pending.append(task)
        elif status == STATUS_OK:
            sums.tasks_already_done += 1
        elif status is None:
            if resume is not None:
                pending.append(task)
            else:
                continue  # retry_errors on a complete run: not its business
        elif retry_errors:
            pending.append(task)
        else:
            summary.previous_failures.append((task.source, task.dataset))
        scope += 1
    if resume is None and reference is not None:
        scope = len(pending)  # retry_errors on a complete run: a run of the failed

    if not pending:
        logger.info("lake build: nothing to do (%d tasks already done)", len(tasks))
        if resume is not None:
            _end_with_newline(path)
            # A resumed run whose last task finished but whose closing line is
            # missing: its sources still hold the marker of this run.
            _publish(summary, lake_path, _marked_sources(lake_path, tasks, run_id), ())
            _close_run(path, run_id, scope, len(summary.previous_failures))
        summary.seconds = time.monotonic() - started
        return summary

    # Maiores tarefas primeiro (LPT: a maior não pode começar por último e
    # esticar o fim do build); empatadas, vale a ordem do conversor.
    pending.sort(key=lambda t: -t.size)
    source_bytes = {t.source: t.source_size for t in pending}
    pending_bytes = sum(source_bytes.values())
    logger.info(
        "lake build %s%s: %d tasks (%d already done), %.1f GB raw, %d processes",
        summary.run_id,
        " (resumed)" if resume is not None else "",
        len(pending),
        len(tasks) - len(pending),
        pending_bytes / 1e9,
        workers,
    )
    if check_disk:
        _check_disk(lake_path, scratch_path, source_bytes, disk_factor, scratch_factor)
    build_dir.mkdir(parents=True, exist_ok=True)
    if resume is not None:
        _end_with_newline(path)
    elif force:
        _open_run(path, run_id, force)
    fresh: set[str] = set()  # sources with no marker before this run's
    for source in source_bytes:  # before anything of the source is written
        try:
            if not marker_path(lake_path / source).exists():
                fresh.add(source)
            write_marker(lake_path / source, run_id)
        except OSError as exc:
            raise LakeBuildError(
                f"cannot write the update marker of {source!r} in {lake_path}: {exc}"
            ) from exc

    wake = keep_awake() if prevent_sleep else contextlib.nullcontext()
    with wake, _interrupts_as_keyboard_interrupt():
        _run(
            pending,
            summary,
            workers,
            lake_path,
            force,
            memory,
            threads,
            scratch_path,
            if_converter_older,
        )
    # Every source this run marked, also those whose tasks were all done already
    # (a resumed run): each gets its manifest once its tasks are all ok.
    _publish(summary, lake_path, _marked_sources(lake_path, tasks, run_id), fresh)
    # Só chega aqui sem interrupção: com tarefas com erro também se fecha a execução.
    _close_run(
        path, run_id, scope, len(summary.failed_tasks) + len(summary.previous_failures)
    )
    summary.seconds = time.monotonic() - started
    logger.info("lake build %s finished:\n%s", summary.run_id, summary.format())
    return summary


def _marked_sources(lake_dir: Path, tasks: list[_Task], build_id: str) -> list[str]:
    """The sources of ``tasks`` whose update marker is that of ``build_id``."""
    out = []
    for source in dict.fromkeys(t.source for t in tasks):
        marker = read_marker(lake_dir / source)
        if marker is not None and marker.get("build_id") == build_id:
            out.append(source)
    return out


def _publish(
    summary: BuildSummary,
    lake_dir: Path,
    sources: list[str],
    fresh: Collection[str],
) -> None:
    """``_build.json`` of each source of ``sources`` whose tasks all finished ok.

    A source with a task that failed in this run, or that failed in the run being
    resumed and was left alone, gets no manifest and keeps its marker.

    A source in ``fresh`` (no marker before this run) that converted nothing and
    whose Parquets, with their sizes, are exactly those of its current
    ``_build.json`` was not changed (a file converted again may keep its size, so
    the sizes alone do not tell): the
    manifest stays (same ``build_id``, so a reader's state is still valid and no
    new file version is made) and this run's marker is removed. A marker left by
    an earlier run that failed is never removed here.
    """
    from quantilica.analytics.lake_audit import list_source_parquets

    broken = {s for s, _ in summary.previous_failures}
    broken |= {t.source for t in summary.failed_tasks}
    for source in dict.fromkeys(sources):
        if source in broken:
            logger.warning(
                "lake build: %s has failed tasks; no _build.json, the update marker "
                "stays",
                source,
            )
            continue
        try:
            sizes = list_source_parquets(lake_dir, source)
            totals = summary.sources.get(source)
            if source in fresh and not (totals and totals.converted):
                try:
                    previous = read_build_manifest(lake_dir / source)
                except LakePublishError:
                    previous = None
                if previous is not None and previous["parquets"] == sizes:
                    clear_marker(lake_dir / source)
                    logger.info("lake build: %s unchanged; manifest kept", source)
                    continue
            write_build_manifest(lake_dir / source, summary.run_id, sizes)
        except (OSError, LakePublishError) as exc:
            summary.failed_sources[source] = f"build manifest not written: {exc}"
            logger.error("lake build: %s: build manifest not written: %s", source, exc)


def _choose_run(
    runs: list[_RunState], run_id: str | None, force: bool, retry_errors: bool
) -> tuple[_RunState | None, _RunState | None]:
    """``(run to resume, run whose statuses decide what to skip)``.

    * Without ``run_id``, ``force`` never resumes: it always starts a new run.
    * Without ``run_id`` and without ``force``, the most recent run is resumed if
      it has no closing line; if it was started with ``force`` it is resumed with
      its recorded ``force`` (the caller runs it in the run's own mode). A
      complete most recent run is only consulted, for ``retry_errors``; the build
      then starts a new run with its failed tasks.
    * With ``run_id``, an unfinished run of that name is resumed (with its own
      mode, whether or not the call passes ``force``), except that ``force`` for
      a run not started with it raises, as does a finished run; a new name
      starts a new run.
    """
    if run_id is not None:
        same = next((r for r in runs if r.run_id == run_id), None)
        if same is not None and (same.complete or (force and not same.force)):
            raise LakeBuildError(f"run {run_id!r} already exists in the lake state")
        return (same, same) if same is not None else (None, None)
    if force or not runs:
        return None, None
    latest = runs[-1]
    if not latest.complete:
        return latest, latest
    return None, latest if retry_errors else None


def _plan(
    input_dir: Path,
    sources: list[str] | None,
    datasets: list[str] | None,
    converters: dict[str, Any],
    summary: BuildSummary,
) -> list[_Task]:
    """One task per ``(source, unit)``: the ``converter.build_units()`` ids, or
    ``converter.datasets()`` when the converter has no such hook.

    ``datasets`` (the ids the caller asked for) may name any dataset the
    converter writes: ``converter.build_unit_of(id)`` says which unit builds it.
    """
    if sources is None:
        names = sorted(
            p.name
            for p in input_dir.iterdir()
            if p.is_dir() and not p.name.startswith((".", "_"))
        )
        explicit = False
    else:
        names, explicit = list(dict.fromkeys(sources)), True
    tasks: list[_Task] = []
    matched: set[str] = set()  # requested ids that reached a unit of some source
    for name in names:
        folder = input_dir / name
        ref = converters.get(name)
        try:
            converter = _resolve_converter(name, ref)
        except Exception as exc:  # noqa: BLE001
            summary.failed_sources[name] = f"converter failed to load: {exc}"
            continue
        if explicit and not folder.is_dir():
            raise LakeBuildError(f"source folder not found: {folder}")
        if converter is None:
            if explicit:
                raise LakeBuildError(f"no converter for source {name!r}")
            summary.ignored_sources[name] = "no converter"
            continue
        try:
            available = list(dict.fromkeys(_build_units(converter)))
        except Exception as exc:  # noqa: BLE001
            summary.failed_sources[name] = f"datasets() failed: {exc}"
            continue
        if not available:
            summary.ignored_sources[name] = "converter lists no datasets"
            continue
        if datasets is not None:
            try:
                unit_of = {ds: _unit_of(converter, ds, available) for ds in datasets}
            except Exception as exc:  # noqa: BLE001
                summary.failed_sources[name] = f"build_unit_of() failed: {exc}"
                continue
            wanted_set = set(unit_of.values())
            matched.update(ds for ds, unit in unit_of.items() if unit in available)
            available = [ds for ds in available if ds in wanted_set]
            if not available:
                continue
        source_size = _dir_size(folder)
        sizes = _dataset_sizes(folder, available, source_size)
        tasks.extend(
            _Task(name, ds, folder, sizes[ds], ref, source_size) for ds in available
        )
    unmatched = [d for d in datasets or [] if d not in matched]
    if unmatched:
        logger.warning(
            "lake build: no task for dataset(s) %s (not a build unit and not "
            "mapped to one by the converters of the sources considered)",
            ", ".join(sorted(set(unmatched))),
        )
    return tasks


def _build_units(converter: Any) -> list[str]:
    """The ids the build converts, one task each.

    ``converter.build_units()`` when the converter has it (a hook added after
    ``datasets()``; older converters do not), else ``converter.datasets()``.
    """
    hook: Any = getattr(converter, "build_units", None)
    return list(converter.datasets() if hook is None else hook())


def _unit_of(converter: Any, dataset_id: str, units: list[str]) -> str:
    """The build unit that writes ``dataset_id``.

    An id that already is a unit stays itself without asking the converter;
    otherwise ``converter.build_unit_of(dataset_id)`` when it has it, else the
    id itself (a converter without the hook builds each dataset on its own).
    """
    if dataset_id in units:
        return dataset_id
    hook: Any = getattr(converter, "build_unit_of", None)
    return dataset_id if hook is None else str(hook(dataset_id))


def _run(
    pending: list[_Task],
    summary: BuildSummary,
    workers: int,
    lake_dir: Path,
    force: bool,
    memory: str | None,
    threads: int | None,
    scratch: Path | None,
    if_converter_older: bool = False,
) -> None:
    queue = list(pending)
    total = len(queue)
    finished = 0
    pool = _Pool(workers)
    try:
        while queue or pool.running:
            while queue and len(pool.running) < workers:
                task = queue.pop(0)
                spec = {
                    "source": task.source,
                    "dataset": task.dataset,
                    "input_dir": str(task.input_dir),
                    "lake_dir": str(lake_dir),
                    "converter": task.converter,
                    "force": force,
                    "if_converter_older": if_converter_older,
                    "memory": memory,
                    "threads": threads,
                    "scratch": str(scratch) if scratch is not None else None,
                }
                logger.info("lake build: start %s/%s", task.source, task.dataset)
                pool.start(task, spec)
            for running, payload in pool.collect():
                finished += 1
                record = _record(summary.run_id, running, payload)
                _append_record(summary.state_file, record)
                _account(summary, record)
                logger.log(
                    logging.INFO if record.ok else logging.ERROR,
                    "lake build: %s/%s %s converted=%d skipped=%d errors=%d "
                    "%.0fs | %d/%d tasks%s",
                    record.source,
                    record.dataset,
                    record.status,
                    record.converted,
                    record.skipped,
                    record.errors,
                    record.seconds,
                    finished,
                    total,
                    f" | {record.message.splitlines()[-1][:200]}"
                    if record.message
                    else "",
                )
    except BaseException:
        logger.warning("lake build interrupted; ending %d task(s)", len(pool.running))
        pool.terminate_all()
        raise
    finally:
        pool.terminate_all()


def _record(run_id: str, running: _Running, payload: dict[str, Any]) -> TaskRecord:
    errors: list[str] = payload["errors"]
    exception: str | None = payload.get("exception")
    ok = not errors and exception is None
    message = exception if exception is not None else _join_messages(errors)
    return TaskRecord(
        run_id=run_id,
        source=running.task.source,
        dataset=running.task.dataset,
        started_at=running.started_at,
        finished_at=datetime.now(UTC).isoformat(timespec="seconds"),
        seconds=round(time.monotonic() - running.t0, 1),
        status=STATUS_OK if ok else STATUS_ERROR,
        converted=payload["converted"],
        skipped=payload["skipped"],
        errors=len(errors) + (0 if exception is None else 1),
        message=message,
    )


def _account(summary: BuildSummary, record: TaskRecord) -> None:
    sums = summary.sources.setdefault(record.source, SourceSummary(record.source))
    sums.converted += record.converted
    sums.skipped += record.skipped
    sums.errors += record.errors
    if record.ok:
        sums.tasks_ok += 1
    else:
        sums.tasks_failed += 1
        sums.failed_datasets.append(record.dataset)
        summary.failed_tasks.append(record)
