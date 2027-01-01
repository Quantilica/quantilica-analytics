"""Constants, errors and result types of the lake build."""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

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
