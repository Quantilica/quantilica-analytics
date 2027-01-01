"""Machine side of the build: wake lock, sizes, converters and disk check."""

from __future__ import annotations

import contextlib
import importlib
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from quantilica.core.lake import load_lake_converter

from quantilica.analytics.lake_build_base import InsufficientDiskError, logger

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
