"""Categories, findings and report of the lake audit."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Any

from quantilica.analytics.lake_publish import RESULT_PUBLISHED

# Finding categories, with what each one means.
CATEGORIES: dict[str, str] = {
    "parquet_corrompido": "Parquet que não abre ou com row group ilegível",
    "membros_divergentes": "arquivo agrupado cujos membros não somam as suas linhas",
    "sem_proveniencia": "Parquet sem origin_file e origin_sha256 no rodapé",
    "sha256_divergente": "sha256 da origem difere do bruto ou do ledger",
    "origem_sem_bruto": "origem que não está no bruto",
    "origem_superada": "origem é uma versão anterior à vigente, com outro conteúdo",
    "origem_fora_do_ledger": "origem que não está no ledger",
    "versao_duplicada": "o mesmo arquivo bruto, ou duas versões dele, no lake",
    "sem_parquet": "arquivo bruto vigente de fonte com conversor, sem Parquet",
    "particao_mista": "dataset com Parquets em profundidades de partição diferentes",
    "tmp_sobrando": "restos de escrita (.tmp) no lake",
    "fora_do_layout": "Parquet fora de <fonte>/<dataset>/",
    "leitores": "erro do check_dataset (descritor, layout, rodapé ou leitores)",
    "manifesto_divergente": "arquivo do _build.json ausente, com outro tamanho, "
    "ou manifesto ilegível/ausente em modo somente leitura",
    "parquet_fora_do_manifesto": "Parquet na fonte que o _build.json não lista",
    "nome_coluna": "coluna com nome fora do padrão do lake (checks_de_colunas)",
    "tipo_proibido": "coluna com tipo proibido ou que contradiz o nome "
    "(checks_de_colunas)",
    "tipo_instavel": "mesma coluna com tipos Arrow diferentes entre arquivos "
    "do dataset (checks_de_colunas)",
    "cast_nulls_alto": "falhas de cast no rodapé acima do limite (checks_de_colunas)",
    "schema_version_ausente": "Parquet sem quantilica.schema_version no rodapé "
    "(informativo)",
}
# Findings that only mean "the sync has not finished": the source is incomplete.
MANIFEST_CATEGORIES = frozenset({"manifesto_divergente", "parquet_fora_do_manifesto"})
# Findings that are listed but never fail the audit or a source's publication.
INFORMATIVE_CATEGORIES = frozenset({"schema_version_ausente"})
# Footer key of the schema version (written by the lake writer).
META_SCHEMA_VERSION = "quantilica.schema_version"
# Default for ``cast_nulls_max_frac``: the ``max_invalid_frac`` of the contracts.
CAST_NULLS_MAX_FRAC = 0.001

# Raw files that carry no table, so having no Parquet is expected (heuristic used
# when the converter has no ``inventory()``): documents, images and office files.
NON_TABULAR_SUFFIXES = frozenset(
    {
        ".pdf",
        ".doc",
        ".docx",
        ".odt",
        ".rtf",
        ".ppt",
        ".pptx",
        ".odp",
        ".gif",
        ".png",
        ".jpg",
        ".jpeg",
        ".bmp",
        ".tif",
        ".tiff",
        ".svg",
        ".html",
        ".htm",
        ".md",
        ".rst",
    }
)
# Text files that are documentation, not data (".txt" is tabular for many sources,
# so it is the name that decides): "leia-me", "readme", "licenca"/"license".
NON_TABULAR_NAME = re.compile(r"^(leia[-_ ]?me|readme|licen[cs]a|licen[cs]e)", re.I)

_PART_NAME = re.compile(r"^(?P<key>.+?)(?:-(?P<part>\d{3}))?\.parquet$")

Progress = Callable[[str, int, int], None]


@dataclass(frozen=True)
class AuditFinding:
    """One defect found by the audit.

    ``path`` is relative to the lake for everything found in it, and relative to
    the raw input for ``sem_parquet``. ``source`` and ``dataset`` are empty when
    the finding does not belong to a dataset. ``details`` carries what the
    message abbreviates (for ``sha256_divergente``: the full digests of both
    sides) and is left out of the JSON when empty.
    """

    category: str
    message: str
    path: str | None = None
    source: str | None = None
    dataset: str | None = None
    details: Mapping[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "category": self.category,
            "source": self.source,
            "dataset": self.dataset,
            "path": self.path,
            "message": self.message,
        }
        if self.details:  # only where there is more to say (sha256_divergente)
            out["details"] = dict(self.details)
        return out


@dataclass
class AuditReport:
    """Result of :func:`lake_audit`.

    ``ok`` is true when there are no findings other than the informative ones
    (:data:`INFORMATIVE_CATEGORIES`); checks that did not run (no raw
    input, no ledger, readers off) are listed in ``checks`` and do not fail the
    audit. ``datasets`` maps ``"<source>/<dataset>"`` to its counts.
    """

    lake_dir: str
    input_dir: str | None = None
    ledger: str | None = None
    started_at: str = ""
    seconds: float = 0.0
    checks: dict[str, str] = field(default_factory=dict)
    counts: dict[str, int] = field(default_factory=dict)
    ignored: dict[str, int] = field(default_factory=dict)
    datasets: dict[str, dict[str, int]] = field(default_factory=dict)
    findings: list[AuditFinding] = field(default_factory=list)
    links: list[dict[str, str]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    timings: dict[str, float] = field(default_factory=dict)
    publicacao: dict[str, dict[str, Any]] = field(default_factory=dict)
    markers_cleared: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(f.category in INFORMATIVE_CATEGORIES for f in self.findings)

    def by_category(self) -> dict[str, int]:
        """Number of findings per category (only the categories with findings)."""
        counter = Counter(f.category for f in self.findings)
        return {c: counter[c] for c in CATEGORIES if c in counter}

    def to_dict(self) -> dict[str, Any]:
        """JSON-serializable form of the report (the schema is stable)."""
        return {
            "ok": self.ok,
            "lake_dir": self.lake_dir,
            "input_dir": self.input_dir,
            "ledger": self.ledger,
            "started_at": self.started_at,
            "seconds": round(self.seconds, 2),
            "checks": dict(self.checks),
            "counts": dict(self.counts),
            "ignored": dict(self.ignored),
            "findings_by_category": self.by_category(),
            "datasets": {k: dict(v) for k, v in sorted(self.datasets.items())},
            "findings": [f.to_dict() for f in self.findings],
            "links": [dict(link) for link in self.links],
            "notes": list(self.notes),
            "timings": dict(self.timings),
            "publicacao": {k: dict(v) for k, v in sorted(self.publicacao.items())},
            "marcadores_removidos": list(self.markers_cleared),
        }

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=False)

    def to_text(self, *, max_per_category: int = 10) -> str:
        """Human-readable summary: totals, checks and findings by category."""
        c = self.counts
        status = "APROVADO" if self.ok else f"REPROVADO ({len(self.findings)} achados)"
        lines = [
            f"Auditoria do lake {self.lake_dir}: {status}",
            f"  {c.get('parquets', 0)} Parquets em {c.get('datasets', 0)} datasets, "
            f"{c.get('rows', 0):,} linhas, {c.get('members', 0)} membros "
            f"de arquivos agrupados; {self.seconds:.1f}s",
        ]
        if "expected_files" in c:
            lines.append(
                f"  cobertura: {c['expected_files']} arquivos vigentes de fontes com "
                f"conversor, "
                f"{c.get('with_parquet', 0)} com Parquet, "
                f"{sum(self.ignored.values())} ignorados"
                + (
                    " ("
                    + ", ".join(f"{k}={v}" for k, v in sorted(self.ignored.items()))
                    + ")"
                    if self.ignored
                    else ""
                )
            )
        for name, state in self.checks.items():
            if not state.startswith("ok"):
                lines.append(f"  verificação {name}: {state}")
        for link in self.links:
            lines.append(f"  link {link['path']} -> {link['target']}: {link['action']}")
        for note in self.notes:
            lines.append(f"  aviso: {note}")
        for source, entry in sorted(self.publicacao.items()):
            if entry["resultado"] != RESULT_PUBLISHED:
                lines.append(f"  publicação de {source}: {entry['resultado']}")
        by_category = self.by_category()
        if by_category:
            lines.append("Achados:")
        for category, n in by_category.items():
            lines.append(f"  {category}: {n}  ({CATEGORIES[category]})")
            shown = [f for f in self.findings if f.category == category]
            for f in shown[:max_per_category]:
                where = f"{f.source}/{f.dataset}" if f.dataset else (f.source or "")
                lines.append(f"    - [{where}] {f.path or ''}: {f.message}")
            if len(shown) > max_per_category:
                lines.append(f"    ... e mais {len(shown) - max_per_category}")
        return "\n".join(lines)


# --- ledger ------------------------------------------------------------------


def _norm_rel(path: str) -> str:
    text = path.strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    return PurePosixPath(text).as_posix()


def _where(parts: tuple[str, ...]) -> tuple[str | None, str | None]:
    return (
        parts[0] if len(parts) > 1 else None,
        parts[1] if len(parts) > 2 else None,
    )
