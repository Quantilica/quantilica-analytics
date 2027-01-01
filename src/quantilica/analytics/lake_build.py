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

# ruff: noqa: F401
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
from quantilica.analytics.lake_build_ambiente import (
    _acquire_wake_lock as _acquire_wake_lock,
)
from quantilica.analytics.lake_build_ambiente import _check_disk as _check_disk
from quantilica.analytics.lake_build_ambiente import _dataset_sizes as _dataset_sizes
from quantilica.analytics.lake_build_ambiente import _dir_size as _dir_size
from quantilica.analytics.lake_build_ambiente import (
    _existing_ancestor as _existing_ancestor,
)
from quantilica.analytics.lake_build_ambiente import (
    _resolve_converter as _resolve_converter,
)
from quantilica.analytics.lake_build_ambiente import _volume_of as _volume_of
from quantilica.analytics.lake_build_ambiente import _VolumeNeed as _VolumeNeed
from quantilica.analytics.lake_build_ambiente import keep_awake as keep_awake
from quantilica.analytics.lake_build_base import _MESSAGE_LIMIT as _MESSAGE_LIMIT
from quantilica.analytics.lake_build_base import BUILD_DIRNAME as BUILD_DIRNAME
from quantilica.analytics.lake_build_base import (
    DEFAULT_DISK_FACTOR as DEFAULT_DISK_FACTOR,
)
from quantilica.analytics.lake_build_base import (
    DEFAULT_SCRATCH_FACTOR as DEFAULT_SCRATCH_FACTOR,
)
from quantilica.analytics.lake_build_base import DUCKDB_MEMORY_ENV as DUCKDB_MEMORY_ENV
from quantilica.analytics.lake_build_base import (
    DUCKDB_THREADS_ENV as DUCKDB_THREADS_ENV,
)
from quantilica.analytics.lake_build_base import (
    EVENT_RUN_COMPLETE as EVENT_RUN_COMPLETE,
)
from quantilica.analytics.lake_build_base import EVENT_RUN_START as EVENT_RUN_START
from quantilica.analytics.lake_build_base import PROFILE_ALIASES as PROFILE_ALIASES
from quantilica.analytics.lake_build_base import PROFILES as PROFILES
from quantilica.analytics.lake_build_base import (
    RESUMES_FORCED_RUN as RESUMES_FORCED_RUN,
)
from quantilica.analytics.lake_build_base import STATUS_ERROR as STATUS_ERROR
from quantilica.analytics.lake_build_base import STATUS_OK as STATUS_OK
from quantilica.analytics.lake_build_base import (
    TERMINATE_GRACE_SECONDS as TERMINATE_GRACE_SECONDS,
)
from quantilica.analytics.lake_build_base import BuildSummary as BuildSummary
from quantilica.analytics.lake_build_base import (
    InsufficientDiskError as InsufficientDiskError,
)
from quantilica.analytics.lake_build_base import LakeBuildError as LakeBuildError
from quantilica.analytics.lake_build_base import SourceSummary as SourceSummary
from quantilica.analytics.lake_build_base import TaskRecord as TaskRecord
from quantilica.analytics.lake_build_base import _Task as _Task
from quantilica.analytics.lake_build_base import logger as logger
from quantilica.analytics.lake_build_estado import _append_line as _append_line
from quantilica.analytics.lake_build_estado import _append_record as _append_record
from quantilica.analytics.lake_build_estado import _close_run as _close_run
from quantilica.analytics.lake_build_estado import (
    _end_with_newline as _end_with_newline,
)
from quantilica.analytics.lake_build_estado import _load_runs as _load_runs
from quantilica.analytics.lake_build_estado import _new_run_id as _new_run_id
from quantilica.analytics.lake_build_estado import _open_run as _open_run
from quantilica.analytics.lake_build_estado import _read_run as _read_run
from quantilica.analytics.lake_build_estado import _run_order as _run_order
from quantilica.analytics.lake_build_estado import _RunState as _RunState
from quantilica.analytics.lake_build_processos import _describe_exit as _describe_exit
from quantilica.analytics.lake_build_processos import (
    _interrupts_as_keyboard_interrupt as _interrupts_as_keyboard_interrupt,
)
from quantilica.analytics.lake_build_processos import _join_messages as _join_messages
from quantilica.analytics.lake_build_processos import _kill_tree as _kill_tree
from quantilica.analytics.lake_build_processos import _Pool as _Pool
from quantilica.analytics.lake_build_processos import _Running as _Running
from quantilica.analytics.lake_build_processos import _running as _running
from quantilica.analytics.lake_build_processos import _task_main as _task_main
from quantilica.analytics.lake_build_processos import _WindowsJob as _WindowsJob
from quantilica.analytics.lake_ponte import instalar as _instalar
from quantilica.analytics.lake_publish import (
    LakePublishError,
    clear_marker,
    marker_path,
    read_build_manifest,
    read_marker,
    write_build_manifest,
    write_marker,
)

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


_instalar(
    __name__,
    (
        "quantilica.analytics.lake_build_base",
        "quantilica.analytics.lake_build_ambiente",
        "quantilica.analytics.lake_build_estado",
        "quantilica.analytics.lake_build_processos",
    ),
)
del _instalar
