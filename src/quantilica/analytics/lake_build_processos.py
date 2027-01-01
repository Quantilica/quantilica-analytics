"""Task processes of the build: child entry point, pool and process trees."""

from __future__ import annotations

import contextlib
import multiprocessing
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from multiprocessing.connection import wait as wait_ready
from pathlib import Path
from typing import TYPE_CHECKING, Any

from quantilica.analytics.lake import IF_CONVERTER_OLDER_ENV, LAKE_SCRATCH_ENV
from quantilica.analytics.lake_build_ambiente import _resolve_converter
from quantilica.analytics.lake_build_base import (
    _MESSAGE_LIMIT,
    DUCKDB_MEMORY_ENV,
    DUCKDB_THREADS_ENV,
    TERMINATE_GRACE_SECONDS,
    LakeBuildError,
    logger,
)

if TYPE_CHECKING:
    from quantilica.analytics.lake_build_base import _Task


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
