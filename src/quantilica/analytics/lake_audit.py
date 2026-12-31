"""Audit of a Hive-partitioned lake: is it complete, intact and traceable?

:func:`lake_audit` reads the footer of every Parquet in the lake (members of
grouped files included) and checks, in this order:

1. **Footers and integrity** (``parquet_corrompido``, ``membros_divergentes``,
   ``sem_proveniencia``): each file opens, its last row group is readable (a
   file with rows but no row groups is a defect; an empty file is not), and a
   grouped file's member rows add up to the file's rows. A Parquet that comes
   from no raw file declares it in the footer (``quantilica.generated_from``) and
   has no provenance to check, as long as the whole dataset is generated: next to
   converted Parquets the declaration does not excuse the missing origin.
2. **Provenance** (``sha256_divergente``, ``origem_sem_bruto``,
   ``origem_superada``, ``origem_fora_do_ledger``): the ``sha256`` each footer
   records for its raw origin must match the raw file in ``input_dir`` (the
   manifest sidecar's digest, else the file's hash) and/or the ``ledger`` export.
   A footer keeps the origin's *name* only, not its folder, and a source may
   repeat a name in many folders with different content (``rfb-cnpj``), so an
   origin is matched on ``(name, sha256)``: it is fine when *any* raw file of
   that name has that digest, and ``sha256_divergente`` is raised only when
   none has (the finding's ``details`` hold both sides' digests in full). An
   origin whose name is not in the raw but whose digest is that of the current
   version of the same file key is the same content under an older stamp (an
   *alias*): it is neither superseded nor missing.
3. **Duplicates** (``versao_duplicada``): the same ``(origin name, sha256, member)`` in
   more than one Parquet or member of a dataset, or two versions (different
   names) of one raw file, that is, of the same ``(folder, file_key)``, in the
   lake. The same file key in different folders is never a duplicate.
4. **Coverage** (``sem_parquet``): every current raw file of a source *under
   coverage* has a Parquet, unless it is *ignored*. A file is covered when some
   Parquet or member has an origin with its name and its digest. A source is
   under coverage when it has a converter (``converters``, or the
   ``quantilica.lake`` entry points) or a directory in the lake; files of the
   other sources are only counted (``counts["files_without_converter"]`` and a
   note), and do not fail the audit. A file is ignored when the converter's
   ``inventory()`` says so (:class:`quantilica.core.lake.Planned`); without one,
   when the heuristic does (format twins, non-tabular files, see
   :data:`NON_TABULAR_SUFFIXES`, and files under a folder whose name starts
   with ``_``, such as ``_documentacao`` or ``_auxiliar``, reason ``auxiliar``);
   or when the caller listed it in ``known_exceptions``.
5. **Structure** (``particao_mista``, ``tmp_sobrando``, ``fora_do_layout``): one
   partition depth per dataset, no staging leftovers.
6. **Readers** (``leitores``): :func:`~quantilica.analytics.lake.check_dataset`
   on every dataset (DuckDB, Polars and PyArrow agree). Expensive;
   ``readers=False`` skips it.
7. **Build manifest** (``manifesto_divergente``, ``parquet_fora_do_manifesto``):
   every Parquet that the source's ``_build.json`` lists exists with the same
   size, and the source has no Parquet that the manifest does not list (see
   :mod:`quantilica.analytics.lake_publish`).

8. **Columns** (opt-in, ``checks_de_colunas=True``; ``nome_coluna``,
   ``tipo_proibido``, ``tipo_instavel``, ``cast_nulls_alto``,
   ``schema_version_ausente``): names and types of the columns against the
   standard of the lake (:mod:`quantilica.analytics.lake_nomes`), read from the
   Parquet footers only (the Arrow schema and ``quantilica.*`` metadata, never the
   data). They are off by default so that the audit of a lake that has not been
   rebuilt keeps its verdict; each source turns them on as it migrates.

   * ``nome_coluna``: a name that does not match ``^[a-z][a-z0-9_]*$`` or is
     longer than 63 characters, a reserved-namespace name that is not reserved, or
     a source name where the glossary has a conformed one (``uf`` for
     ``sigla_uf``). One finding per ``(dataset, column)``. Warnings (cryptic
     source prefixes such as ``co_``/``nu_``, a synonym that serves two glossary
     entries) do not fail: they are summed up in a note.
   * ``tipo_proibido``: a column of type ``null``, ``large_string`` (use
     ``string``) or Arrow ``dictionary``, or whose type contradicts what its name
     says (``cnpj`` as an integer, ``codigo_*`` as a number, ``ano`` as
     ``int64``, ``data_*`` as text). One finding per ``(dataset, column, type)``.
   * ``tipo_instavel``: the same column with different Arrow types in files of
     one dataset (``string`` and ``large_string`` do not count here: the latter is
     a ``tipo_proibido`` already).
   * ``cast_nulls_alto``: the ``quantilica.cast_nulls`` footer entry of a column
     is more than ``cast_nulls_max_frac`` of the file's rows (default 0.001, the
     ``max_invalid_frac`` of the contracts). One finding per ``(dataset,
     column)``, for the worst file.
   * ``schema_version_ausente``: files with no ``quantilica.schema_version`` in
     the footer. Informative: it is listed but never fails the audit, nor the
     publication result of the source.

Publication state
-----------------
Besides the findings, the report says, per source, whether it is *published*
(``report.publicacao``): ``publicado`` (no findings), ``incompleto`` (only
manifest findings), ``falhou`` (any other finding) or ``em_atualizacao`` (the
source has ``_em-atualizacao.json``; or, outside ``read_only``, a marker whose
``build_id`` is not that of ``_build.json``, which is a build that did not
finish). With ``read_only=True`` the audit writes nothing in the lake and a
source with a marker is neither read nor judged: its findings are dropped and it
is ``em_atualizacao``; a source without ``_build.json`` is ``incompleto``.
``state`` is the state file (outside the lake) that receives these results, and
``clear_marker=True`` removes the marker of each source that is ``publicado``
(and whose marker is that of its manifest's build): the only write the audit can
do in the lake; a marker that cannot be removed is a note, and the audit goes on.

The manifest findings fail the audit only when it is about publication, that is,
with ``read_only`` or ``state``. The plain audit shows
them as notes and keeps its verdict; they still count for the source's result.
Under ``read_only``, a ``tmp_sobrando`` finding also makes the source
``incompleto`` (a leftover that is still to be removed), not ``falhou``.
Parquets written outside ``lake build`` (the ``convert`` commands of the fetchers)
leave no manifest: a read-only audit calls such a source ``incompleto``.
The manifest compares names and sizes only: a file rewritten with the same size
goes unnoticed.

Only footers are read (plus the cheapest column of the last row group of each
file), never whole files, and the footers are read by a thread pool. Raw files
with a manifest are never hashed (``rehash=True`` forces it); those without one
are hashed in threads, once, and only when an origin names them. The seconds
each stage took are in ``report.timings``. Directory symlinks and
junctions are never counted twice: one that points inside the lake is skipped
(its target is reached in place), and one that points outside is followed once
per real destination.

Folders at the lake root that are not sources (a name starting with ``.`` or
``_``, such as ``.build``; or no ``_dataset.json`` and no Parquet at any level,
such as a ``ledger`` folder with a ledger snapshot) are ignored: no finding, and
not counted. Naming one in ``sources`` scans it anyway.

Ledger export
-------------
``ledger`` is a UTF-8 file with one raw file per record, a path relative to
the raw root (``<source>/.../<name>``, as in the view) and its ``sha256``:

* JSON Lines (``.jsonl``/``.ndjson``/``.json``)::

      {"path": "inmet/dados/2026@20261021.zip", "sha256": "ab12..."}

* CSV with a header (``.csv``)::

      path,sha256
      inmet/dados/2026@20261021.zip,ab12...

Extra fields are ignored; a path may appear with several digests. Without an
``input_dir``, the ledger also stands for the expected raw files in the
coverage check (the heuristic only: there are no files to give a converter).
"""

from __future__ import annotations

import csv
import fnmatch
import json
import os
import re
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from pathlib import Path, PurePosixPath
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from quantilica.core.files import sha256_file
from quantilica.core.lake import (
    DatasetDescriptor,
    converter_inventory,
    file_key,
    load_lake_converter,
    select_current,
)
from quantilica.core.manifests import MANIFEST_SIDECAR_SUFFIX, read_manifest_sidecar

from quantilica.analytics.lake import (
    DESCRIPTOR_FILENAME,
    META_CAST_NULLS,
    META_CAST_REPORT,
    META_FILE_KEY,
    META_GENERATED_FROM,
    META_MEMBERS,
    META_MISSING_COLUMNS,
    META_ORIGIN_OUTPUTS,
    META_ORIGIN_SHA,
    TMP_DIRNAME,
    TMP_SUFFIX,
    check_dataset,
    footer_from_metadata,
)
from quantilica.analytics.lake_nomes import (
    tipo_logico_de_arrow,
    tipos_logicos_esperados,
    verificar_nome,
)
from quantilica.analytics.lake_publish import (
    BUILD_MANIFEST_NAME,
    MARKER_NAME,
    RESULT_FAILED,
    RESULT_INCOMPLETE,
    RESULT_PUBLISHED,
    RESULT_UPDATING,
    LakePublishError,
    now_iso,
    read_build_manifest,
    read_marker,
    state_entry,
    update_state,
)
from quantilica.analytics.lake_publish import (
    clear_marker as remove_marker,
)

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


def read_ledger(path: Path | str) -> dict[str, set[str]]:
    """Read a ledger export: relative path -> set of ``sha256`` digests.

    The format is described in the module docstring. Raises ``ValueError`` on
    a record without ``path`` or ``sha256``.
    """
    path = Path(path)
    out: dict[str, set[str]] = defaultdict(set)

    def add(record: Any, where: str) -> None:
        if not isinstance(record, Mapping):
            raise ValueError(f"{path}:{where}: record is not an object")
        rel, digest = record.get("path"), record.get("sha256")
        if not rel or not digest:
            raise ValueError(f"{path}:{where}: needs 'path' and 'sha256'")
        out[_norm_rel(str(rel))].add(str(digest).strip().lower())

    if path.suffix.lower() == ".csv":
        with path.open(encoding="utf-8", newline="") as fh:
            for n, row in enumerate(csv.DictReader(fh), start=2):
                add(row, str(n))
    else:
        with path.open(encoding="utf-8") as fh:
            for n, line in enumerate(fh, start=1):
                if line.strip():
                    try:
                        add(json.loads(line), str(n))
                    except json.JSONDecodeError as exc:
                        raise ValueError(f"{path}:{n}: invalid JSON ({exc})") from exc
    return dict(out)


# --- scanning the lake ----------------------------------------------------------


@dataclass
class _LakeScan:
    parquets: list[tuple[tuple[str, ...], Path]] = field(default_factory=list)
    tmp: list[str] = field(default_factory=list)
    datasets: dict[tuple[str, str], Path] = field(default_factory=dict)
    links: list[dict[str, str]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def _is_link(entry: os.DirEntry[str]) -> bool:
    return entry.is_symlink() or entry.is_junction()


def _has_files(directory: Path) -> bool:
    for _root, _dirs, names in os.walk(directory):
        if names:
            return True
    return False


def _has_descriptor_or_parquet(directory: Path) -> bool:
    """Whether ``directory`` holds a ``_dataset.json`` or a Parquet at any level.

    Stops at the first one, so a real source costs a couple of listings; links
    are followed, once per real destination.
    """
    seen: set[str] = set()
    stack = [str(directory)]
    while stack:
        current = stack.pop()
        real = os.path.realpath(current)
        if real in seen:
            continue
        seen.add(real)
        try:
            with os.scandir(current) as it:
                for entry in it:
                    if entry.name == DESCRIPTOR_FILENAME or entry.name.endswith(
                        ".parquet"
                    ):
                        return True
                    if entry.is_dir():
                        stack.append(entry.path)
        except OSError:
            continue
    return False


def _is_lake_source(entry: os.DirEntry[str]) -> bool:
    """Whether a folder at the lake root is a source and not an auxiliary one.

    The root may hold other things next to the sources: ``ledger/`` (the ledger
    snapshot), ``.build/`` (the build state), anything prefixed with ``_``. A
    folder is auxiliary when its name starts with ``.`` or ``_``, or when it has
    no ``_dataset.json`` and no Parquet at any level. A folder with Parquets but
    no descriptor is still scanned: it is a source that lost its descriptors, a
    defect to report.
    """
    if entry.name.startswith((".", "_")):
        return False
    return _has_descriptor_or_parquet(Path(entry.path))


def _scan_lake(
    lake_dir: Path,
    sources: Collection[str] | None,
    exclude: Collection[str] = (),
) -> _LakeScan:
    """Walk the lake once: Parquets, leftovers and datasets, links counted once.

    Without ``sources``, the folders at the root that are not sources (see
    :func:`_is_lake_source`) are skipped; naming a folder in ``sources`` scans
    it whatever it holds. The folders in ``exclude`` are never entered.
    """
    scan = _LakeScan()
    root_real = Path(os.path.realpath(lake_dir))
    visited: set[Path] = {root_real}
    followed: list[Path] = []  # real destinations of the links already followed
    seen_files: set[Path] = set()
    stack: list[tuple[Path, Path, tuple[str, ...]]] = [(lake_dir, root_real, ())]
    while stack:
        directory, real, rel = stack.pop()
        try:
            with os.scandir(directory) as it:
                entries = sorted(it, key=lambda e: e.name)
        except OSError as exc:
            scan.errors.append(f"{'/'.join(rel) or '.'}: cannot list ({exc})")
            continue
        for entry in entries:
            name, parts = entry.name, (*rel, entry.name)
            posix = "/".join(parts)
            if entry.is_dir():
                if name == TMP_DIRNAME:
                    if _has_files(Path(entry.path)):
                        scan.tmp.append(posix)
                    continue
                if name.startswith("."):  # .build, .lock...
                    continue
                if not rel and name in exclude:
                    continue
                if not rel and sources is not None and name not in sources:
                    continue
                if not rel and sources is None and not _is_lake_source(entry):
                    continue
                if _is_link(entry):
                    target = Path(os.path.realpath(entry.path))
                    inside = (
                        target == root_real
                        or target.is_relative_to(root_real)
                        or root_real.is_relative_to(target)
                    )
                    if inside:
                        scan.links.append(
                            {
                                "path": posix,
                                "target": str(target),
                                "action": "ignorado (aponta para dentro do lake)",
                            }
                        )
                        continue
                    if target in visited or any(
                        target.is_relative_to(f) for f in followed
                    ):
                        scan.links.append(
                            {
                                "path": posix,
                                "target": str(target),
                                "action": "ignorado (destino já lido)",
                            }
                        )
                        continue
                    followed.append(target)
                    visited.add(target)
                    scan.links.append(
                        {"path": posix, "target": str(target), "action": "seguido"}
                    )
                    child_path, child_real = Path(entry.path), target
                else:
                    child_real = real / name
                    if child_real in visited:
                        continue
                    visited.add(child_real)
                    child_path = Path(entry.path)
                if len(parts) == 2:
                    scan.datasets[(parts[0], parts[1])] = child_path
                stack.append((child_path, child_real, parts))
            elif entry.is_file():
                if not rel and sources is not None:
                    continue
                if name.endswith(TMP_SUFFIX):
                    scan.tmp.append(posix)
                elif name.endswith(".parquet"):
                    if entry.is_symlink():
                        target = Path(os.path.realpath(entry.path))
                        if target.is_relative_to(root_real) or target in seen_files:
                            continue
                        seen_files.add(target)
                    scan.parquets.append((parts, Path(entry.path)))
    return scan


def _parquet_sizes(scan: _LakeScan, source: str) -> dict[str, int]:
    """``{path relative to the source folder: size}`` of the scan's Parquets."""
    out: dict[str, int] = {}
    for parts, path in scan.parquets:
        if parts[0] == source and len(parts) > 1:
            out["/".join(parts[1:])] = path.stat().st_size
    return out


def list_source_parquets(lake_dir: Path | str, source: str) -> dict[str, int]:
    """Every Parquet of ``source`` as the audit sees it, with its size in bytes.

    Paths are relative to the source folder and use ``/``. It is the set that the
    build manifest records and that the audit compares with it: the same walk
    (links followed once, ``.tmp`` folders and leftovers left out).

    Raises:
        LakePublishError: A folder of the source (or the lake root) could not be
            listed, so the set would be incomplete. Returning it anyway would
            make a folder that fails to list (``EIO`` or ``ENOTCONN`` on a network
            mount, no permission) vanish from the build manifest, and a publisher
            comparing the manifest with the remote would delete its Parquets.
    """
    scan = _scan_lake(Path(lake_dir), [source])
    if scan.errors:
        shown = "; ".join(scan.errors[:3])
        more = f" (+{len(scan.errors) - 3} more)" if len(scan.errors) > 3 else ""
        raise LakePublishError(
            f"{source}: Parquet listing is incomplete, {shown}{more}"
        )
    return _parquet_sizes(scan, source)


def _publication_sources(lake_dir: Path, wanted: Collection[str] | None) -> set[str]:
    """Source folders at the root that hold a marker or a build manifest."""
    found: set[str] = set()
    try:
        with os.scandir(lake_dir) as it:
            for entry in it:
                if entry.name.startswith((".", "_")) or not entry.is_dir():
                    continue
                if wanted is not None and entry.name not in wanted:
                    continue
                folder = Path(entry.path)
                if (folder / BUILD_MANIFEST_NAME).exists() or read_marker(
                    folder
                ) is not None:
                    found.add(entry.name)
    except OSError:
        pass
    return found


@dataclass(frozen=True)
class _Manifest:
    """What one read of ``<source>/_build.json`` found (read once per audit, so
    the ``build_id`` recorded in the state is the one that was checked)."""

    data: dict[str, Any] | None = None
    error: str | None = None

    @property
    def build_id(self) -> str | None:
        value = self.data.get("build_id") if self.data else None
        return value if isinstance(value, str) else None


def _load_manifest(lake_dir: Path, source: str) -> _Manifest:
    try:
        return _Manifest(read_build_manifest(lake_dir / source))
    except LakePublishError as exc:
        return _Manifest(error=str(exc))


def _check_manifest(
    scan: _LakeScan, source: str, loaded: _Manifest, *, required: bool
) -> list[AuditFinding]:
    """Compare ``<source>/_build.json`` with the Parquets in the lake.

    Without a manifest it is a finding only when ``required`` (read-only audit:
    a lake from before the manifest cannot be told complete).
    """
    manifest = loaded.data
    if loaded.error is not None:
        return [
            AuditFinding(
                "manifesto_divergente",
                f"manifesto ilegível: {loaded.error}",
                f"{source}/{BUILD_MANIFEST_NAME}",
                source,
            )
        ]
    if manifest is None:
        if not required:
            return []
        return [
            AuditFinding(
                "manifesto_divergente",
                "a fonte não tem _build.json (ainda não chegou, ou lake anterior "
                "ao manifesto)",
                f"{source}/{BUILD_MANIFEST_NAME}",
                source,
            )
        ]
    listed: dict[str, int] = manifest["parquets"]
    try:
        actual = _parquet_sizes(scan, source)
    except OSError as exc:
        return [
            AuditFinding(
                "manifesto_divergente",
                f"não consegui medir os Parquets da fonte: {exc}",
                None,
                source,
            )
        ]
    out: list[AuditFinding] = []

    def where(rel: str) -> tuple[str, str | None]:
        return f"{source}/{rel}", rel.split("/")[0] if "/" in rel else None

    for rel, size in sorted(listed.items()):
        path, dataset = where(rel)
        if rel not in actual:
            out.append(
                AuditFinding(
                    "manifesto_divergente",
                    "listado no _build.json e ausente do lake",
                    path,
                    source,
                    dataset,
                )
            )
        elif actual[rel] != size:
            out.append(
                AuditFinding(
                    "manifesto_divergente",
                    f"tamanho {actual[rel]} bytes, o _build.json diz {size}",
                    path,
                    source,
                    dataset,
                )
            )
    for rel in sorted(set(actual) - set(listed)):
        path, dataset = where(rel)
        out.append(
            AuditFinding(
                "parquet_fora_do_manifesto",
                "Parquet que o _build.json não lista",
                path,
                source,
                dataset,
            )
        )
    return out


def _source_result(
    source: str,
    findings: Collection[AuditFinding],
    marker: Mapping[str, Any] | None,
    manifest_build: str | None,
    incomplete: Collection[str] = MANIFEST_CATEGORIES,
) -> str:
    """The publication result of one source (see the module docstring)."""
    # A finding that belongs to no source (a folder that could not be listed)
    # counts against every source: it cannot be told where it happened.
    mine = [
        f
        for f in findings
        if f.source in (source, None) and f.category not in INFORMATIVE_CATEGORIES
    ]
    if marker is not None and (
        not manifest_build or marker.get("build_id") != manifest_build
    ):
        return RESULT_UPDATING  # the build that set the marker did not finish
    if any(f.category not in incomplete for f in mine):
        return RESULT_FAILED
    if mine:
        return RESULT_INCOMPLETE
    return RESULT_PUBLISHED


@dataclass
class _FileInfo:
    parts: tuple[str, ...]
    size: int = 0
    num_rows: int = 0
    footer: dict[str, str] = field(default_factory=dict)
    error: str | None = None
    # ``(column name, Arrow type as text)`` in file order; only with column checks
    columns: tuple[tuple[str, str], ...] = ()


def _inspect(
    item: tuple[tuple[str, ...], Path], integrity: bool, columns: bool = False
) -> _FileInfo:
    """Open one Parquet: footer, schema (``columns``) and (optionally) one column
    of its last row group."""
    parts, path = item
    info = _FileInfo(parts)
    try:
        info.size = path.stat().st_size
        with pq.ParquetFile(path) as pf:
            md = pf.metadata
            info.num_rows = md.num_rows
            info.footer = footer_from_metadata(md)
            if columns:
                info.columns = tuple((f.name, str(f.type)) for f in pf.schema_arrow)
            if integrity:
                if pf.num_row_groups == 0:
                    if md.num_rows:
                        info.error = "sem row groups, mas o rodapé declara linhas"
                elif pf.schema_arrow.names:
                    last = pf.num_row_groups - 1
                    pf.read_row_group(
                        last,
                        columns=[_cheapest_column(pf, last)],
                        use_threads=False,
                    )
    except (OSError, ValueError, pa.ArrowException) as exc:
        info.error = f"{type(exc).__name__}: {str(exc)[:150]}"
    return info


def _cheapest_column(pf: pq.ParquetFile, row_group: int) -> str:
    """The column of ``row_group`` with the fewest compressed bytes.

    Reading (and decoding) one column of the last row group is the integrity
    check; the smallest one proves the same thing for a fraction of the I/O. With
    nested columns (leaf columns and fields do not line up) it falls back to the
    first field.
    """
    names, md = pf.schema_arrow.names, pf.metadata
    if len(names) == md.num_columns > 1:
        group = md.row_group(row_group)
        return names[
            min(range(len(names)), key=lambda i: group.column(i).total_compressed_size)
        ]
    return names[0]


# --- raw input ---------------------------------------------------------------------


def _list_files(root: Path, sources: Collection[str] | None) -> list[str]:
    out = []
    for dirpath, dirs, names in os.walk(root):
        dirs[:] = sorted(d for d in dirs if not d.startswith("."))
        here = Path(dirpath).relative_to(root)
        if sources is not None and here == Path("."):
            dirs[:] = [d for d in dirs if d in sources]
            continue  # loose files at the root belong to no source
        out.extend((here / n).as_posix() for n in sorted(names))
    return out


def _current(paths: Iterable[str]) -> list[str]:
    """Current version of each raw file (no sidecars, no leftovers)."""
    return [
        p
        for p in select_current(paths)
        if not p.endswith(MANIFEST_SIDECAR_SUFFIX) and not p.endswith(TMP_SUFFIX)
    ]


def _source_of(rel: str) -> str:
    head, sep, _ = rel.partition("/")
    return head if sep else ""


def _is_non_tabular(name: str) -> bool:
    return Path(name).suffix.lower() in NON_TABULAR_SUFFIXES or bool(
        NON_TABULAR_NAME.match(name)
    )


@dataclass(frozen=True)
class _Origin:
    """The raw origin a Parquet (or a member of one) declares in its footer."""

    source: str
    dataset: str
    name: str
    sha256: str
    key: str
    unit: str  # where it lives: the partition directory, or the grouped file
    lake_rel: str
    # The raw file's member (a ZIP member, a sheet): the footer's file key when
    # it is a composite of the file key and the member. Empty for a plain file.
    member: str = ""
    # The outputs the footer says the origin feeds in the dataset
    # (``quantilica.origin_outputs``, as ``output_id`` names them); empty when it
    # declares none. ``output`` is this Parquet's own id (``<partitions>/<key>``).
    declared: frozenset[str] = frozenset()
    output: str = ""


class _Raw:
    """Raw files (paths relative to the raw root) with their digests.

    ``shas`` maps a path to every digest known for it (one for a file of the
    view, several where a ledger lists a path more than once). Files are
    indexed by ``(source, name)`` and by ``(source, file_key)``: a name alone
    is not an identity, since one source may keep the same file name in many
    folders (``rfb-cnpj`` repeats ``Cnaes@20250520.zip`` in every competence).
    """

    def __init__(self, paths: Iterable[str], shas: Mapping[str, Collection[str]]):
        self.shas: dict[str, frozenset[str]] = {
            p: frozenset(shas.get(p, ())) for p in paths
        }
        self.by_name: dict[tuple[str, str], list[str]] = defaultdict(list)
        self.by_key: dict[tuple[str, str], list[str]] = defaultdict(list)
        for rel in self.shas:
            name = rel.rpartition("/")[2]
            self.by_name[(_source_of(rel), name)].append(rel)
            self.by_key[(_source_of(rel), file_key(name))].append(rel)


@dataclass(frozen=True)
class _Match:
    """How one declared origin relates to the raw files.

    * ``ok``: a file of that name has the origin's digest (``files``: those);
    * ``alias``: no file has that name, but a file of the same key has the
      origin's digest, i.e. the same content under another version stamp;
    * ``divergente``: files have that name, none has the digest (``files``: all);
    * ``superada``: only other versions of the key exist (``files``: them);
    * ``sem_bruto``: nothing with that name or key.
    """

    status: str
    files: tuple[str, ...] = ()

    @property
    def covered(self) -> tuple[str, ...]:
        """The raw files this origin accounts for in the coverage check.

        A single file of that name with another digest is also accounted for:
        the ``sha256_divergente`` it raised already points at it. With the
        same name in several folders, only the files with the digest count.
        """
        if self.status in ("ok", "alias"):
            return self.files
        if self.status == "divergente" and len(self.files) == 1:
            return self.files
        return ()


def _match(origin: _Origin, raw: _Raw) -> _Match:
    named = raw.by_name.get((origin.source, origin.name))
    if named:
        same = tuple(f for f in named if origin.sha256 in raw.shas[f])
        return _Match("ok", same) if same else _Match("divergente", tuple(named))
    keyed = raw.by_key.get((origin.source, file_key(origin.name)), [])
    same = tuple(f for f in keyed if origin.sha256 in raw.shas[f])
    if same:
        return _Match("alias", same)
    return _Match("superada", tuple(keyed)) if keyed else _Match("sem_bruto")


def _short(digests: Iterable[str]) -> str:
    return ", ".join(sorted(d[:12] for d in digests))


_Flagged = tuple[_Origin, str, str, Mapping[str, Any] | None]


def _group(findings: list[_Flagged]) -> list[AuditFinding]:
    """One finding per (category, dataset, origin, detail), counting the files."""
    grouped: dict[tuple[str, str, str, str, str], list[_Origin]] = {}
    extras: dict[tuple[str, str, str, str, str], Mapping[str, Any] | None] = {}
    for origin, category, message, details in findings:
        k = (category, origin.source, origin.dataset, origin.name, message)
        grouped.setdefault(k, []).append(origin)
        extras[k] = details
    out = []
    for k, origins in grouped.items():
        message = k[4]
        if len(origins) > 1:
            message += f" ({len(origins)} arquivos)"
        out.append(
            AuditFinding(k[0], message, origins[0].lake_rel, k[1], k[2], extras[k])
        )
    return out


def _matches(rel: str, patterns: Collection[str]) -> bool:
    return any(rel == p or fnmatch.fnmatchcase(rel, p) for p in patterns)


# --- the audit ---------------------------------------------------------------


def lake_audit(
    lake_dir: Path | str,
    *,
    input_dir: Path | str | None = None,
    ledger: Path | str | None = None,
    sources: Collection[str] | None = None,
    readers: bool = True,
    integrity: bool = True,
    known_exceptions: Collection[str] = (),
    converters: Mapping[str, Any] | None = None,
    rehash: bool = False,
    workers: int | None = None,
    progress: Progress | None = None,
    read_only: bool = False,
    clear_marker: bool = False,
    state: Path | str | None = None,
    checks_de_colunas: bool = False,
    cast_nulls_max_frac: float = CAST_NULLS_MAX_FRAC,
) -> AuditReport:
    """Audit ``lake_dir``; see the module docstring for the checks.

    Args:
        lake_dir: Root of the lake (``<source>/<dataset>/...``).
        input_dir: The raw input the lake was built from (a view with the
            current version of each file, or a raw tree: the current version is
            chosen with :func:`quantilica.core.lake.select_current`). Without
            it, provenance against the raw files and coverage are skipped.
        ledger: Path of a ledger export (see the module docstring) to check
            provenance against. Optional and independent of ``input_dir``.
        sources: Audit only these source ids (top-level directories).
        readers: Run :func:`~quantilica.analytics.lake.check_dataset` on every
            dataset. Costly on a large lake.
        integrity: Read the last row group of every Parquet. Off, only the
            footer is read.
        known_exceptions: Raw paths (relative to ``input_dir``; ``fnmatch``
            patterns allowed) that are known to have no Parquet, such as files
            corrupt at the source. They are not reported by the coverage check.
        converters: ``source_id -> converter`` whose ``inventory()`` decides what
            is ignored; the keys are also the sources that have a converter (the
            others, if they have no directory in the lake, are not held to
            coverage). ``None`` looks each source up in the ``quantilica.lake``
            entry points; pass ``{}`` to use the heuristic on the sources that
            are in the lake. A source whose converter has no ``inventory()``
            uses the heuristic.
        rehash: Always hash the raw files instead of trusting the digest in
            their manifest sidecar.
        workers: Threads reading footers (default: twice the CPUs, up to 32).
        progress: Called as ``progress(stage, done, total)``.
        read_only: The audit of a lake opened for reading only: it writes
            nothing in the lake, a source with ``_em-atualizacao.json`` is
            ``em_atualizacao`` (not read, findings dropped) and a source without
            ``_build.json`` is ``incompleto``. Incompatible with ``clear_marker``.
        clear_marker: Remove ``_em-atualizacao.json`` from each source whose
            result is ``publicado`` (and whose marker is that of its
            ``_build.json``). The only thing the audit writes in the lake.
        state: State file (outside the lake) that receives, per source, the
            ``build_id`` audited, the result and when (merged with what the file
            already holds). See :mod:`quantilica.analytics.lake_publish`.
        checks_de_colunas: Also check the names and types of the columns (module
            docstring, item 8): ``nome_coluna``, ``tipo_proibido``,
            ``tipo_instavel``, ``cast_nulls_alto`` and ``schema_version_ausente``.
            Off by default: a lake that has not been rebuilt under the typed
            standard would fail them wholesale; turn it on source by source
            (``sources=[...]``) as each one migrates. Reads the Arrow schema of
            each footer, nothing else.
        cast_nulls_max_frac: Largest fraction of a file's rows that may have
            failed a cast (``quantilica.cast_nulls`` of the footer) before
            ``cast_nulls_alto`` is raised. Only with ``checks_de_colunas``.

    Returns:
        The :class:`AuditReport`; ``report.ok`` is the verdict;
        ``report.publicacao`` has the result per source.

    Raises:
        ValueError: ``read_only`` with ``clear_marker``, ``state`` inside the
            lake, or ``cast_nulls_max_frac`` outside ``[0, 1]``.
    """
    started = time.monotonic()
    lake_path = Path(lake_dir)
    if not lake_path.is_dir():
        raise NotADirectoryError(f"lake directory not found: {lake_path}")
    input_path = Path(input_dir) if input_dir is not None else None
    if input_path is not None and not input_path.is_dir():
        raise NotADirectoryError(f"input directory not found: {input_path}")
    if read_only and clear_marker:
        raise ValueError("clear_marker writes in the lake: not allowed with read_only")
    if not 0 <= cast_nulls_max_frac <= 1:
        raise ValueError(
            f"cast_nulls_max_frac must be in [0, 1]: {cast_nulls_max_frac}"
        )
    state_path = Path(state) if state is not None else None
    if state_path is not None and _inside(state_path, lake_path):
        raise ValueError(f"the state file must be outside the lake: {state_path}")
    wanted = set(sources) if sources is not None else None
    published = _publication_sources(lake_path, wanted)
    marked = {s: m for s in published if (m := read_marker(lake_path / s)) is not None}
    skipped = set(marked) if read_only else set()
    report = AuditReport(
        lake_dir=str(lake_path),
        input_dir=str(input_path) if input_path else None,
        ledger=str(ledger) if ledger else None,
        started_at=datetime.now(UTC).isoformat(timespec="seconds"),
    )
    ledger_shas = read_ledger(ledger) if ledger is not None else None
    if ledger_shas is not None and wanted is not None:
        ledger_shas = {p: s for p, s in ledger_shas.items() if _source_of(p) in wanted}

    def step(stage: str, done: int, total: int) -> None:
        if progress is not None:
            progress(stage, done, total)

    n_workers = workers or min(32, (os.cpu_count() or 4) * 2)
    mark = time.monotonic()

    def lap(stage: str) -> None:
        nonlocal mark
        now = time.monotonic()
        report.timings[stage] = round(report.timings.get(stage, 0.0) + now - mark, 2)
        mark = now

    # footers, integrity and structure
    scan = _scan_lake(lake_path, wanted, exclude=skipped)
    lap("varredura")
    report.links = scan.links
    foot = _read_footprint(scan, integrity, n_workers, step, checks_de_colunas)
    findings = foot.findings
    for message in scan.errors:
        findings.append(AuditFinding("parquet_corrompido", message))
    for rel in scan.tmp:
        findings.append(
            AuditFinding(
                "tmp_sobrando",
                "restos de escrita interrompida",
                rel,
                *_where(tuple(rel.split("/"))),
            )
        )
    findings += _check_depth(foot, scan)
    if checks_de_colunas:
        column_findings, column_notes = _check_columns(foot, cast_nulls_max_frac)
        findings += column_findings
        report.notes += column_notes
        report.checks["colunas"] = "ok"
    else:
        report.checks["colunas"] = "desligada"
    report.checks["rodapes"] = "ok"
    report.checks["integridade"] = "ok" if integrity else "desligada (só o rodapé)"
    report.checks["estrutura"] = "ok"

    # provenance, duplicates and coverage
    lap("rodapes")
    traced = [o for o in foot.origins if o.name and o.sha256]
    converted = {(o.source, o.dataset) for o in foot.origins}
    findings += [
        AuditFinding(
            "sem_proveniencia",
            "declara-se gerado (generated_from) num dataset convertido do bruto",
            rel,
            source,
            dataset,
        )
        for source, dataset, rel in foot.generated
        if (source, dataset) in converted
    ]
    findings += [
        AuditFinding(
            "sem_proveniencia",
            "o rodapé não registra origin_file e origin_sha256",
            o.lake_rel,
            o.source,
            o.dataset,
        )
        for o in foot.origins
        if not (o.name and o.sha256)
    ]
    current: list[str] | None = None
    raw: _Raw | None = None  # the raw side that decides dirs, digests and coverage
    matches: dict[_Origin, _Match] = {}
    gone: set[_Origin] = set()
    flagged: list[_Flagged] = []
    if input_path is not None:
        current = _current(_list_files(input_path, wanted))
        lap("listagem")
        raw, matches, flagged = _check_input(
            traced, current, input_path, rehash, n_workers, step
        )
        gone = {o for o, m in matches.items() if m.status in ("superada", "sem_bruto")}
        lap("sha256")
    if ledger_shas is not None:
        ledger_raw = _Raw(ledger_shas, ledger_shas)
        ledger_matches = {o: _match(o, ledger_raw) for o in traced}
        if input_path is not None:
            # The ledger is the reference: where the lake matches it, a raw file
            # with other bytes is a stale local copy, not a defect of the lake.
            stale = [
                f
                for f in flagged
                if f[1] == "sha256_divergente"
                and ledger_matches[f[0]].status in ("ok", "alias")
            ]
            if stale:
                flagged = [f for f in flagged if f not in stale]
                report.counts["stale_raw_files"] = len(stale)
                report.notes.append(
                    f"bruto local desatualizado: {len(stale)} origens batem com o "
                    "ledger, mas não com o arquivo do bruto"
                )
        findings += _group(_check_ledger(traced, ledger_matches, ledger_shas, gone))
        if raw is None:
            raw, matches = ledger_raw, ledger_matches
    findings += _group(flagged)
    findings += _check_duplicates(traced, raw)
    sides = [
        n for n, v in (("bruto", current), ("ledger", ledger_shas)) if v is not None
    ]
    report.checks["proveniencia"] = (
        f"ok ({' e '.join(sides)})"
        if sides
        else "não executada (sem input_dir nem ledger)"
    )
    lap("proveniencia")

    expected = current
    if expected is None and ledger_shas is not None:
        expected = _current(ledger_shas)
    if expected is None:
        report.checks["cobertura"] = "não executada (sem input_dir nem ledger)"
    else:
        accounted = {f for m in matches.values() for f in m.covered}
        findings += _coverage(
            report,
            expected,
            accounted,
            input_path if current is not None else None,
            known_exceptions,
            converters,
            {s for s, _ in scan.datasets} | {o.source for o in foot.origins},
        )
        report.checks["cobertura"] = "ok"
    lap("cobertura")

    # readers
    if readers:
        findings += _check_readers(scan, step)
        report.checks["leitores"] = "ok"
        lap("leitores")
    else:
        report.checks["leitores"] = "desligada"

    # build manifest and publication state
    judged = (
        {parts[0] for parts, _ in scan.parquets}
        | {s for s, _ in scan.datasets}
        | published
    ) - skipped
    # Manifest divergences fail the audit only where the verdict is about
    # publication (read-only, or a state file): the plain audit keeps its
    # exit code and gets notes instead.
    strict = read_only or state_path is not None
    manifests = {s: _load_manifest(lake_path, s) for s in sorted(judged)}
    divergences: list[AuditFinding] = []
    for source in sorted(judged):
        divergences += _check_manifest(
            scan, source, manifests[source], required=read_only
        )
    if strict:
        findings += divergences
        divergences = []
    else:
        report.notes += _divergence_notes(divergences)
    report.checks["manifesto"] = "ok" if strict else "ok (avisos, não reprova)"
    if skipped:
        findings = [f for f in findings if f.source not in skipped]
        report.notes.append(
            "em atualização (marcador "
            f"{MARKER_NAME}), não auditadas: " + ", ".join(sorted(skipped))
        )
    lap("manifesto")

    order = {c: i for i, c in enumerate(CATEGORIES)}
    report.findings = sorted(
        findings,
        key=lambda f: (
            order[f.category],
            f.source or "",
            f.dataset or "",
            f.path or "",
            f.message,
        ),
    )
    datasets = foot.datasets
    for f in report.findings:
        if f.dataset and f"{f.source}/{f.dataset}" in datasets:
            stats = datasets[f"{f.source}/{f.dataset}"]
            stats["findings"] = stats.get("findings", 0) + 1
    report.datasets = datasets
    _publication(
        report,
        lake_path,
        manifests,
        marked,
        skipped,
        clear_marker,
        divergences,
        incomplete=(
            MANIFEST_CATEGORIES | {"tmp_sobrando"} if read_only else MANIFEST_CATEGORIES
        ),
    )
    if state_path is not None:
        update_state(state_path, report.publicacao)
    report.counts.update(
        parquets=len(foot.infos),
        datasets=len(datasets),
        rows=foot.rows,
        members=foot.members,
        findings=len(report.findings),
    )
    lap("relatorio")
    report.seconds = time.monotonic() - started
    return report


def _inside(path: Path, folder: Path) -> bool:
    return Path(os.path.realpath(path)).is_relative_to(os.path.realpath(folder))


def _divergence_notes(divergences: list[AuditFinding]) -> list[str]:
    """One note per source for manifest findings that do not fail the audit."""
    by_source: dict[str, list[AuditFinding]] = defaultdict(list)
    for f in divergences:
        by_source[f.source or ""].append(f)
    return [
        f"{source}: {len(items)} divergência(s) com o _build.json, por exemplo "
        f"{items[0].path}: {items[0].message}"
        for source, items in sorted(by_source.items())
    ]


def _publication(
    report: AuditReport,
    lake_dir: Path,
    manifests: Mapping[str, _Manifest],
    marked: Mapping[str, Mapping[str, Any]],
    skipped: Collection[str],
    clear: bool,
    divergences: Collection[AuditFinding] = (),
    incomplete: Collection[str] = MANIFEST_CATEGORIES,
) -> None:
    """Fill ``report.publicacao`` and, if asked, remove the markers of the
    sources that are published.

    ``divergences`` are manifest findings kept out of the report (plain audit):
    they still count for the result of their source. A marker that cannot be
    removed becomes a note; the audit goes on.
    """
    now = now_iso()
    for source in sorted(skipped):
        report.publicacao[source] = state_entry(
            marked[source].get("build_id"), RESULT_UPDATING, now
        )
    considered = [*report.findings, *divergences]
    for source in sorted(manifests):
        manifest_build = manifests[source].build_id
        result = _source_result(
            source, considered, marked.get(source), manifest_build, incomplete
        )
        build_id = (
            marked[source].get("build_id")
            if result == RESULT_UPDATING
            else manifest_build
        )
        report.publicacao[source] = state_entry(build_id, result, now)
        if result == RESULT_UPDATING:
            report.notes.append(
                f"{source}: o build {build_id or '?'} não terminou (o marcador não "
                "bate com o _build.json); o marcador fica"
            )
        elif clear and source in marked and result == RESULT_PUBLISHED:
            try:
                if remove_marker(lake_dir / source):
                    report.markers_cleared.append(source)
            except OSError as exc:
                report.notes.append(
                    f"{source}: não consegui remover o marcador ({exc}); tente de novo"
                )


@dataclass
class _Footprint:
    """What the footers say: per-dataset counts, origins and partition layouts."""

    infos: list[_FileInfo] = field(default_factory=list)
    datasets: dict[str, dict[str, int]] = field(default_factory=dict)
    origins: list[_Origin] = field(default_factory=list)
    generated: list[tuple[str, str, str]] = field(default_factory=list)
    depths: dict[tuple[str, str], Counter[tuple[str, ...]]] = field(
        default_factory=lambda: defaultdict(Counter)
    )
    examples: dict[tuple[str, str, tuple[str, ...]], str] = field(default_factory=dict)
    findings: list[AuditFinding] = field(default_factory=list)
    rows: int = 0
    members: int = 0


def _read_footprint(
    scan: _LakeScan,
    integrity: bool,
    n_workers: int,
    step: Progress,
    columns: bool = False,
) -> _Footprint:
    """Read every footer (in threads) and digest them into a :class:`_Footprint`."""
    foot = _Footprint()
    foot.datasets = {
        f"{s}/{d}": {"parquets": 0, "rows": 0, "members": 0} for s, d in scan.datasets
    }
    total = len(scan.parquets)
    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        for i, info in enumerate(
            pool.map(lambda item: _inspect(item, integrity, columns), scan.parquets),
            start=1,
        ):
            foot.infos.append(info)
            _digest(foot, info)
            if i % 100 == 0 or i == total:
                step("rodapés", i, total)
    return foot


def _digest(foot: _Footprint, info: _FileInfo) -> None:
    parts = info.parts
    rel = "/".join(parts)
    source, dataset = _where(parts)
    if source is None or dataset is None:  # len(parts) < 3
        foot.findings.append(
            AuditFinding(
                "fora_do_layout", "Parquet fora de <fonte>/<dataset>/", rel, source
            )
        )
        return
    stats = foot.datasets.setdefault(
        f"{source}/{dataset}", {"parquets": 0, "rows": 0, "members": 0}
    )
    stats["parquets"] += 1
    layout = tuple(p.split("=")[0] for p in parts[2:-1])
    foot.depths[(source, dataset)][layout] += 1
    foot.examples.setdefault((source, dataset, layout), rel)
    if info.error:
        foot.findings.append(
            AuditFinding("parquet_corrompido", info.error, rel, source, dataset)
        )
        if not info.footer:
            return
    stats["rows"] += info.num_rows
    foot.rows += info.num_rows
    kv = info.footer
    match = _PART_NAME.match(parts[-1])
    key = kv.get(META_FILE_KEY) or (match["key"] if match else parts[-1])
    if META_MEMBERS not in kv:
        name = kv.get("quantilica.origin_file", "")
        if kv.get(META_GENERATED_FROM) and not name and not kv.get(META_ORIGIN_SHA):
            foot.generated.append((source, dataset, rel))
            return  # generated, not converted: there is no raw origin to trace
        foot.origins.append(
            _Origin(
                source,
                dataset,
                name,
                kv.get(META_ORIGIN_SHA, "").lower(),
                file_key(name) if name else key,
                "/".join(parts[:-1]),
                rel,
                key if name and key != file_key(name) else "",
                _declared_outputs(kv.get(META_ORIGIN_OUTPUTS)),
                "/".join([*parts[2:-1], key.removesuffix(".parquet")]),
            )
        )
        return
    try:
        members = json.loads(kv[META_MEMBERS])
        member_rows = sum(int(m.get("rows", 0)) for m in members.values())
    except (ValueError, AttributeError, TypeError, OverflowError) as exc:
        foot.findings.append(
            AuditFinding(
                "parquet_corrompido",
                f"quantilica.members ilegível ({exc})",
                rel,
                source,
                dataset,
            )
        )
        return
    if member_rows != info.num_rows:
        foot.findings.append(
            AuditFinding(
                "membros_divergentes",
                f"membros somam {member_rows} linhas, o arquivo tem {info.num_rows}",
                rel,
                source,
                dataset,
            )
        )
    stats["members"] += len(members)
    foot.members += len(members)
    for member_key, m in members.items():
        name = m.get("origin_file") or ""
        foot.origins.append(
            _Origin(
                source,
                dataset,
                name,
                (m.get("origin_sha256") or "").lower(),
                file_key(name) if name else member_key,
                rel,
                rel,
                member_key if name and member_key != file_key(name) else "",
                _declared_outputs(m.get("outputs")),
                # a member's output is its group: the partitions and the group key
                "/".join([*parts[2:-1], key.removesuffix(".parquet")]),
            )
        )


def _declared_outputs(value: str | list[Any] | None) -> frozenset[str]:
    """The ids a footer's ``quantilica.origin_outputs`` lists (empty: none).

    A grouped file's member carries the list itself (``outputs`` of its entry in
    ``quantilica.members``); a plain Parquet's footer carries it as JSON text.
    """
    try:
        outputs = json.loads(value) if isinstance(value, str) and value else value
    except ValueError:
        return frozenset()
    if not isinstance(outputs, list) or not all(isinstance(o, str) for o in outputs):
        return frozenset()
    return frozenset(outputs)


def _check_depth(foot: _Footprint, scan: _LakeScan) -> list[AuditFinding]:
    """``particao_mista``: more than one partition layout in a dataset."""
    out = []
    for (source, dataset), layouts in sorted(foot.depths.items()):
        if len(layouts) < 2:
            continue
        expected = _declared_layout(scan.datasets.get((source, dataset)))
        desc = "; ".join(
            f"{_show_layout(layout)}: {n}" for layout, n in layouts.most_common()
        )
        # The odd one out: whatever the descriptor does not declare, else the
        # rarest layout (the shallower one on a tie).
        odd = [layout for layout in layouts if layout != expected]
        if expected is None or len(odd) == len(layouts):
            odd = sorted(layouts, key=lambda lay: (layouts[lay], len(lay)))[:1]
        out.append(
            AuditFinding(
                "particao_mista",
                f"profundidades diferentes ({desc})",
                foot.examples[(source, dataset, odd[0])],
                source,
                dataset,
            )
        )
    return out


# --- column names and types (checks_de_colunas) -------------------------------------


def _canonical_type(arrow_type: str) -> str:
    """Arrow type for the stability check: ``large_*`` is the same as the plain one."""
    return {"large_string": "string", "large_binary": "binary"}.get(
        arrow_type, arrow_type
    )


def _banned_reason(arrow_type: str) -> str | None:
    if arrow_type == "null":
        return "tipo null (coluna sem tipo)"
    if arrow_type == "large_string":
        return "large_string (o padrão é string)"
    if arrow_type.startswith("dictionary"):
        return f"tipo dictionary ({arrow_type})"
    return None


def _emit(
    findings: list[AuditFinding],
    source: str,
    dataset: str,
    category: str,
    message: str,
    path: str,
) -> None:
    findings.append(AuditFinding(category, message, path, source, dataset))


def _check_columns(
    foot: _Footprint, max_cast_frac: float
) -> tuple[list[AuditFinding], list[str]]:
    """Names and types of the columns, from the schemas read with the footers.

    Returns the findings (``nome_coluna``, ``tipo_proibido``, ``tipo_instavel``,
    ``cast_nulls_alto``, ``schema_version_ausente``) and the notes (name warnings
    are only counted). A file that did not open has no schema and is not judged
    here: ``parquet_corrompido`` already says so.
    """
    by_dataset: dict[tuple[str, str], list[_FileInfo]] = defaultdict(list)
    for info in foot.infos:
        source, dataset = _where(info.parts)
        if source is not None and dataset is not None and info.footer is not None:
            by_dataset[(source, dataset)].append(info)
    findings: list[AuditFinding] = []
    warned: dict[str, list[str]] = {}
    absent: dict[str, int] = {}
    for (source, dataset), infos in sorted(by_dataset.items()):
        with_schema = [i for i in infos if i.columns]
        total = len(with_schema)
        types: dict[str, dict[str, list[str]]] = {}
        for info in with_schema:
            rel = "/".join(info.parts)
            for name, arrow_type in info.columns:
                types.setdefault(name, {}).setdefault(arrow_type, []).append(rel)

        add = partial(_emit, findings, source, dataset)

        for name, by_type in types.items():
            example = next(iter(by_type.values()))[0]
            problems = verificar_nome(name)
            errors = [p for p in problems if p.erro]
            if errors:
                add("nome_coluna", "; ".join(p.mensagem for p in errors), example)
            for p in problems:
                if not p.erro:
                    warned.setdefault(f"{source}/{dataset}", []).append(p.mensagem)
            expected = tipos_logicos_esperados(name)
            for arrow_type, rels in by_type.items():
                where = f"em {len(rels)} de {total} arquivos"
                reason = _banned_reason(arrow_type)
                if reason is None and expected is not None:
                    logical = tipo_logico_de_arrow(arrow_type)
                    if logical not in expected:
                        reason = (
                            f"o nome pede {' ou '.join(sorted(expected))} "
                            f"e o tipo é {arrow_type}"
                        )
                if reason is not None:
                    add(
                        "tipo_proibido",
                        f"coluna {name!r}: {reason} ({where})",
                        rels[0],
                    )
            canonical: dict[str, list[tuple[str, str]]] = {}
            for arrow_type, rels in by_type.items():
                canonical.setdefault(_canonical_type(arrow_type), []).extend(
                    (arrow_type, r) for r in rels
                )
            if len(canonical) > 1:
                ranked = sorted(canonical.items(), key=lambda kv: (-len(kv[1]), kv[0]))
                listing = ", ".join(f"{t} ({len(v)})" for t, v in ranked)
                add(
                    "tipo_instavel",
                    f"coluna {name!r} com tipos diferentes entre arquivos: {listing}",
                    ranked[-1][1][0][1],  # a file of the rarest type
                )
        findings += _cast_null_findings(source, dataset, with_schema, max_cast_frac)
        absent[f"{source}/{dataset}"] = _missing_column_units(with_schema)
        missing = [
            "/".join(i.parts)
            for i in infos
            if i.footer and META_SCHEMA_VERSION not in i.footer
        ]
        if missing:
            add(
                "schema_version_ausente",
                f"{len(missing)} de {len(infos)} Parquets sem {META_SCHEMA_VERSION}",
                missing[0],
            )
    notes = []
    if warned:
        n = sum(len(v) for v in warned.values())
        first_dataset, first = next(iter(sorted(warned.items())))
        notes.append(
            f"colunas: {n} aviso(s) de nome em {len(warned)} dataset(s), por exemplo "
            f"{first_dataset}: {first[0]}"
        )
    if total_absent := sum(absent.values()):
        where = sorted(d for d, n in absent.items() if n)
        notes.append(
            f"colunas declaradas no contrato e ausentes na fonte "
            f"(quantilica.missing_columns): {total_absent} arquivo(s) ou membro(s) "
            f"em {len(where)} dataset(s), por exemplo {where[0]}"
        )
    return findings, notes


def _json_or_none(raw: Any) -> Any:
    """A footer or entry value, JSON text or already parsed (``None`` if neither)."""
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return None
    return raw


def _as_int(value: Any) -> int:
    """``int(value)``, or 0 for a footer value that is not a number."""
    try:
        return int(value or 0)
    except (ValueError, TypeError, OverflowError):
        return 0


def _cast_units(info: _FileInfo) -> list[tuple[str, int, Any, Any, Any]]:
    """``(label, rows, cast_nulls, cast_report, missing_columns)`` per member.

    A grouped file is judged member by member (each entry carries its own
    ``cast_nulls``, ``cast_report`` and ``missing_columns``); any other file as
    one unit, from its footer. ``label`` is ``""`` for a file and ``membro 'k'``
    for a member.
    """
    footer = info.footer
    if META_MEMBERS in footer:
        members = _json_or_none(footer[META_MEMBERS])
        if not isinstance(members, dict):
            return []
        return [
            (
                f"membro {key!r}",
                _as_int(m.get("rows")) if isinstance(m, dict) else 0,
                _json_or_none(m.get("cast_nulls")) if isinstance(m, dict) else None,
                _json_or_none(m.get("cast_report")) if isinstance(m, dict) else None,
                _json_or_none(m.get("missing_columns"))
                if isinstance(m, dict)
                else None,
            )
            for key, m in members.items()
        ]
    return [
        (
            "",
            info.num_rows,
            _json_or_none(footer.get(META_CAST_NULLS)),
            _json_or_none(footer.get(META_CAST_REPORT)),
            _json_or_none(footer.get(META_MISSING_COLUMNS)),
        )
    ]


def _failure_rates(
    rows: int, nulls: Any, report: Any, max_frac: float
) -> list[tuple[str, float, int, int, float, bool]]:
    """``(column, fraction, failures, denominator, limit, from_report)`` of a unit.

    ``quantilica.cast_report`` wins when it has the column (the denominator is the
    values tried and the limit the contract's); otherwise ``cast_nulls`` is divided
    by the rows and held to ``max_frac``. A malformed value is skipped.
    """
    out: list[tuple[str, float, int, int, float, bool]] = []
    reported: set[str] = set()
    if isinstance(report, dict):
        for name, item in report.items():
            try:
                failures, tried = int(item["falhas"]), int(item["tentados"])
                limit = float(item["limite"])
            except (KeyError, ValueError, TypeError, OverflowError):
                continue
            if tried <= 0:
                continue
            reported.add(str(name))
            out.append((str(name), failures / tried, failures, tried, limit, True))
    if isinstance(nulls, dict) and rows:
        for name, n in nulls.items():
            if str(name) in reported:
                continue
            try:
                failures = int(n)
            except (ValueError, TypeError, OverflowError):
                continue
            out.append((str(name), failures / rows, failures, rows, max_frac, False))
    return out


def _cast_null_findings(
    source: str,
    dataset: str,
    infos: Iterable[_FileInfo],
    max_frac: float,
) -> list[AuditFinding]:
    """``cast_nulls_alto``: per column, the worst file or member of the dataset.

    The failure rate of a unit (a file, or a member of a grouped file) is
    ``falhas / tentados`` against the column's own ``limite`` when the unit has a
    ``quantilica.cast_report``, and ``cast_nulls / rows`` against ``max_frac``
    when it only has ``quantilica.cast_nulls``.
    """
    worst: dict[str, tuple[float, int, int, float, bool, str, str]] = {}
    files: Counter[str] = Counter()
    for info in infos:
        rel = "/".join(info.parts)
        for label, rows, nulls, report, _missing in _cast_units(info):
            for name, frac, failures, denom, limit, reported in _failure_rates(
                rows, nulls, report, max_frac
            ):
                if frac > limit:
                    files[name] += 1
                    if name not in worst or frac > worst[name][0]:
                        worst[name] = (
                            frac,
                            failures,
                            denom,
                            limit,
                            reported,
                            rel,
                            label,
                        )
    findings = []
    for name, (frac, failures, denom, limit, reported, rel, label) in sorted(
        worst.items()
    ):
        what = "valores tentados" if reported else "valores"
        where = f" ({label})" if label else ""
        findings.append(
            AuditFinding(
                "cast_nulls_alto",
                f"coluna {name!r}: {failures} de {denom} {what} ({frac:.3%}) viraram "
                f"nulo no cast, acima de {limit:.3%}{where} (pior de "
                f"{files[name]} arquivo(s) ou membro(s))"
                if reported
                else f"coluna {name!r}: {failures} de {denom} valores ({frac:.3%}) "
                f"viraram nulo no cast, acima de {limit:.3%}{where} (pior de "
                f"{files[name]} arquivo(s))",
                rel,
                source,
                dataset,
            )
        )
    return findings


def _missing_column_units(infos: Iterable[_FileInfo]) -> int:
    """How many files or members declare ``missing_columns`` (informative only)."""
    return sum(
        1
        for info in infos
        for *_, missing in _cast_units(info)
        if isinstance(missing, list) and missing
    )


def _places(group: list[_Origin]) -> int:
    """How many places hold one ``(origin, member)``, row-year splits aside.

    The converter partitions by the year of each row, so one raw file legitimately
    leaves one Parquet in each ``ano=`` partition (same file name, same footer
    origin). Units that differ only in the ``ano=`` segment therefore count as
    one place; a second Parquet inside the *same* partition directory counts as
    another. Trade-off: the footer does not say which years a Parquet holds, so a
    Parquet copied by hand into another ``ano=`` partition is indistinguishable
    from a row-year split and goes unreported; copies across any other partition
    key (``mes=``, ...), other datasets or versions are still caught.
    """
    shapes = {_YEAR_PART.sub("ano=*", o.unit) for o in group}
    per_unit: dict[str, set[str]] = defaultdict(set)
    for o in group:
        per_unit[o.unit].add(o.lake_rel)
    return len(shapes) + sum(len(rels) - 1 for rels in per_unit.values())


_YEAR_PART = re.compile(r"(?<![^/])ano=[^/]*")


def _check_duplicates(traced: list[_Origin], raw: _Raw | None) -> list[AuditFinding]:
    """``versao_duplicada``: one raw file, or two versions of it, in the lake.

    Two cases, both inside one dataset:

    * the same ``(origin name, sha256, member)`` in more Parquets or members than
      the raw side has files of that name and digest (a source may publish the very same
      file in two folders, e.g. two competences). When the footers declare the
      outputs of the origin (``quantilica.origin_outputs``: one raw file that
      feeds one Parquet per partition value found in its rows), the check is per
      output instead: each Parquet must be a declared output, and each output sits
      in at most one place per raw copy;
    * two versions (different names) of the same raw file, a *raw file* being
      ``(folder, file_key)`` of the raw side. The folder is found through the
      raw side (the file of that name and digest; failing that, the only folder
      holding the key), so an origin it cannot place is left out. Without a raw
      side, only the first case is checked.

    The same file key in different folders is never a duplicate: it is how
    sources repeat file names from one period to the next. Nor is one origin in
    several ``ano=`` partitions of a dataset (see :func:`_places`).
    """
    out = []
    # The member is part of the identity: one multi-member ZIP legitimately feeds
    # many Parquets (one per member, e.g. per month), all with the same origin.
    same: dict[tuple[str, str, str, str, str], list[_Origin]] = defaultdict(list)
    for origin in traced:
        same[
            (origin.source, origin.dataset, origin.name, origin.sha256, origin.member)
        ].append(origin)
    for (source, dataset, name, sha, _member), group in sorted(same.items()):
        copies = 1
        if raw is not None:
            files = raw.by_name.get((source, name), [])
            copies = max(1, sum(sha in raw.shas[f] for f in files))
        problem = ""
        if all(o.declared for o in group):
            # Every footer declares the outputs of its origin: each Parquet must be
            # one of them (``output_id``: partitions and file key), and each output
            # sits in at most one place per raw copy.
            declared = frozenset().union(*(o.declared for o in group))
            where_by_id: dict[str, set[str]] = defaultdict(set)
            for o in group:
                where_by_id[o.output].add(o.lake_rel)
            places = len({o.lake_rel for o in group})
            undeclared = sorted(i for i in where_by_id if i not in declared)
            repeated = sorted(i for i, w in where_by_id.items() if len(w) > copies)
            if undeclared:
                problem = f"; fora das saídas declaradas: {', '.join(undeclared[:3])}"
            elif repeated:
                problem = f"; saída repetida: {', '.join(repeated[:3])}"
            flagged = bool(undeclared or repeated)
        else:
            places = _places(group)
            flagged = places > copies
        if flagged:
            where = sorted({o.lake_rel for o in group})
            out.append(
                AuditFinding(
                    "versao_duplicada",
                    f"{name} (sha256 {sha[:12]}) está em {places} lugares: "
                    f"{', '.join(where[:4])}{problem}",
                    where[0],
                    source,
                    dataset,
                )
            )
    if raw is None:
        return out
    versions: dict[tuple[str, str, str, str], list[_Origin]] = defaultdict(list)
    for origin in traced:
        folder = _folder_of(origin, raw)
        if folder is not None:
            versions[
                (origin.source, origin.dataset, folder, file_key(origin.name))
            ].append(origin)
    for (source, dataset, folder, key), group in sorted(versions.items()):
        names = sorted({o.name for o in group})
        if len(names) > 1:
            where = sorted({o.lake_rel for o in group})
            out.append(
                AuditFinding(
                    "versao_duplicada",
                    f"{key!r} de {folder or '.'} tem {len(names)} versões no "
                    f"lake ({', '.join(names)}): {', '.join(where[:4])}",
                    where[0],
                    source,
                    dataset,
                )
            )
    return out


def _folder_of(origin: _Origin, raw: _Raw) -> str | None:
    """The raw folder an origin comes from, or ``None`` when it is ambiguous."""
    files = raw.by_name.get((origin.source, origin.name)) or raw.by_key.get(
        (origin.source, file_key(origin.name)), []
    )
    exact = [f for f in files if origin.sha256 in raw.shas[f]]
    folders = {f.rpartition("/")[0] for f in exact or files}
    return next(iter(folders)) if len(folders) == 1 else None


def _check_input(
    traced: list[_Origin],
    current: list[str],
    input_path: Path,
    rehash: bool,
    n_workers: int,
    step: Progress,
) -> tuple[_Raw, dict[_Origin, _Match], list[_Flagged]]:
    """Origins against the raw input: the index, each match and the findings."""
    names = _Raw(current, {})
    need: set[str] = set()
    for o in traced:
        need.update(
            names.by_name.get((o.source, o.name))
            or names.by_key.get((o.source, file_key(o.name)), ())
        )

    def digest_of(rel: str) -> tuple[str, str]:
        if not rehash:  # the manifest's digest stands for the file
            manifest = read_manifest_sidecar(input_path / rel)
            if manifest is not None and manifest.sha256:
                return rel, manifest.sha256.lower()
        return rel, sha256_file(input_path / rel).lower()

    digests: dict[str, set[str]] = {}
    todo = sorted(need)
    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        for i, (rel, digest) in enumerate(pool.map(digest_of, todo), start=1):
            digests[rel] = {digest}
            if i % 100 == 0 or i == len(todo):
                step("sha256", i, len(todo))
    raw = _Raw(current, digests)
    matches = {o: _match(o, raw) for o in traced}
    flagged: list[_Flagged] = []
    for o, m in matches.items():
        if m.status == "divergente":
            theirs = {s for f in m.files for s in raw.shas[f]}
            flagged.append(
                (
                    o,
                    "sha256_divergente",
                    f"{o.name}: o rodapé tem {o.sha256[:12]}, o bruto {_short(theirs)}",
                    {
                        "origin_file": o.name,
                        "footer_sha256": o.sha256,
                        "raw_sha256": sorted(theirs),
                        "raw_files": {f: sorted(raw.shas[f]) for f in m.files},
                    },
                )
            )
        elif m.status == "superada":
            message = f"{o.name} não é a versão vigente ({m.files[0]})"
            flagged.append((o, "origem_superada", message, None))
        elif m.status == "sem_bruto":
            message = f"{o.name} não existe no bruto"
            flagged.append((o, "origem_sem_bruto", message, None))
    return raw, matches, flagged


def _check_ledger(
    traced: list[_Origin],
    matches: dict[_Origin, _Match],
    ledger: dict[str, set[str]],
    gone: set[_Origin],
) -> list[_Flagged]:
    """Origins against the ledger (skipping those already flagged as gone)."""
    flagged: list[_Flagged] = []
    for o in traced:
        m = matches[o]
        if o in gone or m.status in ("ok", "alias"):
            continue
        if m.status == "divergente":
            theirs = {s for f in m.files for s in ledger[f]}
            flagged.append(
                (
                    o,
                    "sha256_divergente",
                    f"{o.name}: o rodapé tem {o.sha256[:12]}, o ledger "
                    f"{_short(theirs)}",
                    {
                        "origin_file": o.name,
                        "footer_sha256": o.sha256,
                        "ledger_sha256": sorted(theirs),
                        "ledger_files": {f: sorted(ledger[f]) for f in m.files},
                    },
                )
            )
        else:
            flagged.append(
                (o, "origem_fora_do_ledger", f"{o.name} não está no ledger", None)
            )
    return flagged


def _check_readers(scan: _LakeScan, step: Progress) -> list[AuditFinding]:
    """``leitores``: ``check_dataset`` on each dataset."""
    out = []
    todo = sorted(scan.datasets.items())
    for i, ((source, dataset), path) in enumerate(todo, start=1):
        step("leitores", i, len(todo))
        try:
            errors = check_dataset(path)
        except Exception as exc:  # noqa: BLE001 - a reader crash is a finding
            errors = [f"check_dataset failed: {type(exc).__name__}: {exc}"]
        out += [
            AuditFinding("leitores", e, f"{source}/{dataset}", source, dataset)
            for e in errors
        ]
    return out


def _show_layout(layout: tuple[str, ...]) -> str:
    return "/".join(f"{k}=" for k in layout) or "(sem partição)"


def _declared_layout(dataset_dir: Path | None) -> tuple[str, ...] | None:
    """Partition keys the dataset's descriptor declares, if it loads."""
    if dataset_dir is None:
        return None
    try:
        return tuple(DatasetDescriptor.load(dataset_dir).partition_keys)
    except (OSError, ValueError, TypeError):
        return None


def _where(parts: tuple[str, ...]) -> tuple[str | None, str | None]:
    return (
        parts[0] if len(parts) > 1 else None,
        parts[1] if len(parts) > 2 else None,
    )


def _coverage(
    report: AuditReport,
    expected: list[str],
    accounted: set[str],
    input_path: Path | None,
    known_exceptions: Collection[str],
    converters: Mapping[str, Any] | None,
    lake_sources: Collection[str],
) -> list[AuditFinding]:
    """``sem_parquet`` for current raw files with no Parquet that are not ignored.

    ``accounted`` holds the raw files some origin accounts for (same name and
    digest, see :class:`_Match`). Only the sources that have a converter, or a
    directory in the lake, are held to coverage; the others are summed up in
    ``report.notes`` and ``counts["files_without_converter"]``.
    """
    exceptions = [_norm_rel(p) for p in known_exceptions]
    planned: dict[str, str | None] = {}  # rel -> skip reason (None: expects Parquet)
    sources = sorted({_source_of(r) for r in expected})
    in_scope: set[str] = set()
    for source in sources:
        if not source:  # loose files at the root belong to no source
            continue
        if converters is not None:
            found, converter = source in converters, converters.get(source)
        else:
            found, converter = _discover(source, report.notes)
        if not (found or source in lake_sources):
            continue
        in_scope.add(source)
        if input_path is None or converter is None:
            continue
        try:
            inventory = converter_inventory(converter, input_path / source)
        except Exception as exc:  # noqa: BLE001 - fall back to the heuristic
            report.notes.append(
                f"inventory() de {source} falhou ({type(exc).__name__}: {exc}); "
                "usando a heurística"
            )
            continue
        if inventory is None:
            continue
        for item in inventory:
            path = Path(item.path)
            if not path.is_absolute():
                path = input_path / source / path
            try:
                rel = path.relative_to(input_path).as_posix()
            except ValueError:
                continue
            planned[rel] = item.skip_reason

    unscoped: Counter[str] = Counter()
    ignored: Counter[str] = Counter()
    missing: list[AuditFinding] = []
    covered = 0
    scoped = 0
    groups: dict[tuple[str, str], list[str]] = defaultdict(list)
    for rel in expected:
        source = _source_of(rel)
        if source not in in_scope:
            unscoped[source or "(raiz)"] += 1
            continue
        scoped += 1
        name = rel.rpartition("/")[2]
        if _matches(rel, exceptions):
            ignored["excecao_conhecida"] += 1
        elif rel in planned:
            reason = planned[rel]
            if reason is not None:
                ignored[reason] += 1
            elif rel in accounted:
                covered += 1
            else:
                missing.append(_missing(rel, "o conversor espera um Parquet"))
        elif _is_auxiliary(rel):
            ignored["auxiliar"] += 1
        elif _is_non_tabular(name):
            ignored["nao_tabular"] += 1
        else:
            groups[(rel.rpartition("/")[0], file_key(name))].append(rel)
    for files in (groups[k] for k in sorted(groups)):
        have = [f for f in files if f in accounted]
        if have:
            covered += len(have)
            if len(files) > len(have):
                ignored["gemeo"] += len(files) - len(have)
        else:
            for rel in files:
                twins = f" (gêmeos: {len(files)})" if len(files) > 1 else ""
                missing.append(_missing(rel, f"sem Parquet{twins}"))
    if unscoped:
        total = sum(unscoped.values())
        detail = ", ".join(f"{s}={n}" for s, n in unscoped.most_common())
        report.notes.append(
            f"fontes sem conversor: {total} arquivos em {len(unscoped)} fontes "
            f"({detail}); não entram na cobertura"
        )
        report.counts["files_without_converter"] = total
        report.counts["sources_without_converter"] = len(unscoped)
    report.ignored = dict(ignored)
    report.counts["expected_files"] = scoped
    report.counts["with_parquet"] = covered
    return missing


def _is_auxiliary(rel: str) -> bool:
    """A file under a folder whose name starts with ``_`` (inside its source)."""
    return any(part.startswith("_") for part in rel.split("/")[1:-1])


def _missing(rel: str, message: str) -> AuditFinding:
    return AuditFinding("sem_parquet", message, rel, _source_of(rel) or None)


def _discover(source: str, notes: list[str]) -> tuple[bool, Any | None]:
    """``(has a converter, converter)``; a plugin that fails to load still counts."""
    try:
        converter = load_lake_converter(source)
    except Exception as exc:  # noqa: BLE001 - a broken plugin must not stop the audit
        notes.append(
            f"conversor de {source} não carregou ({type(exc).__name__}: {exc})"
        )
        return True, None
    return converter is not None, converter
