"""Dataset lock and scratch directories of the lake writers."""

from __future__ import annotations

import atexit
import contextlib
import json
import logging
import os
import shutil
import socket
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path

from quantilica.core.lake import dataset_lock as _core_dataset_lock

from quantilica.analytics.lake_modelo import LakeError

logger = logging.getLogger("quantilica.analytics.lake")

# Diretório opcional para a extração de ZIP/7z e o temporário do DuckDB. Sem ele,
# ambos ficam no staging do dataset, no mesmo disco do lake.
LAKE_SCRATCH_ENV = "QUANTILICA_LAKE_SCRATCH"

_LOCKS_HELD = threading.local()


@contextlib.contextmanager
def dataset_lock(
    dataset_dir: str | os.PathLike[str],
    *,
    blocking: bool = True,
    timeout: float | None = None,
) -> Iterator[None]:
    """:func:`quantilica.core.lake.dataset_lock`, reentrant within a thread.

    The core lock is a ``flock`` on a file the lock opens itself, so a thread that
    asks again for the lock it already holds would wait for itself forever. Here a
    second ``with dataset_lock(d)`` for the same folder in the thread that holds it
    just runs inside the first one (the outermost block releases). Other threads
    and other processes still wait, as ever.

    Only locks taken through *this* function are known: a caller that holds the
    core ``dataset_lock`` of the folder and then calls a method of
    :class:`LakeWriter` that takes the lock (every write, :meth:`~LakeWriter.
    prune_outputs`) blocks on its own lock. Take this one instead, or pass
    ``timeout``.

    ``timeout`` (seconds, ``None`` waits for ever, the default) bounds the wait of
    a blocking call: when it runs out a :class:`LakeError` says who is probably
    holding the lock. It has no effect with ``blocking=False`` (a held lock
    raises ``BlockingIOError`` at once).
    """
    key = os.path.realpath(dataset_dir)
    held: dict[str, int] | None = getattr(_LOCKS_HELD, "paths", None)
    if held is None:
        held = _LOCKS_HELD.paths = {}
    if key in held:
        held[key] += 1
        try:
            yield
        finally:
            held[key] -= 1
        return
    with ExitStack() as stack:
        if blocking and timeout is not None:
            deadline = time.monotonic() + timeout
            while True:
                try:
                    stack.enter_context(
                        _core_dataset_lock(Path(dataset_dir), blocking=False)
                    )
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise LakeError(
                            f"{dataset_dir}: the dataset lock was not released in "
                            f"{timeout:g} s; another process holds it, or this "
                            "thread does through quantilica.core.lake.dataset_lock "
                            "(not reentrant: use quantilica.analytics.lake."
                            "dataset_lock, or call this outside that block)"
                        ) from None
                    time.sleep(0.05)
        else:
            stack.enter_context(
                _core_dataset_lock(Path(dataset_dir), blocking=blocking)
            )
        held[key] = 1
        try:
            yield
        finally:
            del held[key]


STAGE_PREFIX = "lake-stage-"  # one write's staging directory in the scratch

WORK_PREFIX = "lake-work-"  # extraction / DuckDB temporary directory in the scratch

OWNER_FILE = "owner.json"

STALE_SECONDS = 24 * 3600  # a directory of a dead process this old is removed

ORPHAN_SECONDS = 7 * 24 * 3600  # a directory with no owner file this old is removed

_scratch_configured = False


def _make_scratch_dir(base: Path, prefix: str) -> Path:
    """A fresh directory in the scratch, with an ``owner.json`` (pid and host)."""
    base.mkdir(parents=True, exist_ok=True)
    path = Path(tempfile.mkdtemp(dir=base, prefix=prefix))
    (path / OWNER_FILE).write_text(
        json.dumps({"pid": os.getpid(), "hostname": socket.gethostname()})
    )
    return path


def _pid_alive(pid: int) -> bool:
    """Whether ``pid`` is a running process on this host.

    Never uses ``os.kill(pid, 0)`` on Windows: there signal ``0`` is
    ``CTRL_C_EVENT`` and the call sends Ctrl+C to the process group, which
    interrupts the whole ``lake build`` sharing the console.
    """
    if pid <= 0:
        return False
    if os.name == "nt":
        return _pid_alive_windows(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:  # PermissionError: it exists, it is someone else's
        return True
    return True


def _pid_alive_windows(pid: int) -> bool:
    import ctypes
    from ctypes import wintypes

    query_limited_information = 0x1000
    still_active = 259
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)  # pyright: ignore[reportAttributeAccessIssue]  # ctypes.WinDLL só existe no Windows
    k32.OpenProcess.restype = wintypes.HANDLE
    k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = k32.OpenProcess(query_limited_information, False, pid)
    if not handle:
        # Access denied means the process exists (someone else's); anything else
        # (invalid parameter) means there is no such process.
        return ctypes.get_last_error() == 5  # pyright: ignore[reportAttributeAccessIssue]  # idem, só no Windows
    try:
        code = wintypes.DWORD()
        if not k32.GetExitCodeProcess(handle, ctypes.byref(code)):
            return True
        return code.value == still_active
    finally:
        k32.CloseHandle(handle)


def _is_stale(entry: Path, now: float) -> bool:
    """Whether a scratch directory is a dead process's leftover.

    Removed only when it is older than 24 h *and* its ``owner.json`` names a pid
    that no longer exists on this host; a directory of another host, or of a live
    process (a ``COPY`` can run for hours without touching the directory's
    mtime), stays. Without an ``owner.json`` it takes 7 days.
    """
    try:
        age = now - entry.stat().st_mtime
        if age < STALE_SECONDS:
            return False
        try:
            owner = json.loads((entry / OWNER_FILE).read_text())
            pid, host = int(owner["pid"]), str(owner["hostname"])
        except (OSError, ValueError, KeyError, TypeError):
            return age >= ORPHAN_SECONDS
        return host == socket.gethostname() and not _pid_alive(pid)
    except OSError:
        return False


def _remove_stale_scratch(scratch: Path) -> None:
    """Remove the leftovers of dead processes from the scratch directory."""
    if not scratch.is_dir():
        return
    now = time.time()
    for prefix in (STAGE_PREFIX, WORK_PREFIX):
        for entry in scratch.glob(f"{prefix}*"):
            if entry.is_dir() and _is_stale(entry, now):
                shutil.rmtree(entry, ignore_errors=True)
    for entry in scratch.glob("polars-*"):  # POLARS_TEMP_DIR of a dead process
        suffix = entry.name.removeprefix("polars-")
        if not (entry.is_dir() and suffix.isdigit()):
            continue
        # Age first: a fresh directory is never removed, whatever its pid.
        if now - entry.stat().st_mtime < STALE_SECONDS:
            continue
        if not _pid_alive(int(suffix)):
            shutil.rmtree(entry, ignore_errors=True)


def configure_scratch() -> None:
    """Prepare the process for ``QUANTILICA_LAKE_SCRATCH`` (once per process).

    Removes the leftovers of dead processes from the scratch and points Polars'
    spill directory (``POLARS_TEMP_DIR``) at ``<scratch>/polars-<pid>``, removed
    at exit, unless the variable is already set. ``LakeWriter`` calls it when it
    is created. Limitation: Polars reads ``POLARS_TEMP_DIR`` once per process, so
    the setting only takes effect if no spill happened before this call; create
    the first writer before running other Polars work that can spill. DuckDB's
    spill needs no such call: its temporary directory is set on each connection.
    """
    global _scratch_configured
    base = os.environ.get(LAKE_SCRATCH_ENV)
    if not base or _scratch_configured:
        return
    _scratch_configured = True
    scratch = Path(base)
    scratch.mkdir(parents=True, exist_ok=True)
    _remove_stale_scratch(scratch)
    if os.environ.get("POLARS_TEMP_DIR"):
        logger.debug("lake: POLARS_TEMP_DIR is already set; leaving it")
        return
    spill = scratch / f"polars-{os.getpid()}"
    spill.mkdir(parents=True, exist_ok=True)
    os.environ["POLARS_TEMP_DIR"] = str(spill)
    atexit.register(shutil.rmtree, spill, ignore_errors=True)
    logger.debug("lake: Polars spill directory set to %s", spill)


def _scratch_dir(staging: Path) -> Path:
    """Work directory for extraction: a fresh one under ``QUANTILICA_LAKE_SCRATCH``
    when set, else ``staging`` itself."""
    base = os.environ.get(LAKE_SCRATCH_ENV)
    if not base:
        return staging
    return _make_scratch_dir(Path(base), WORK_PREFIX)
