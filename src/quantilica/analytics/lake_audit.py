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

# ruff: noqa: F401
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
from quantilica.analytics.lake_audit_modelo import _PART_NAME as _PART_NAME
from quantilica.analytics.lake_audit_modelo import (
    CAST_NULLS_MAX_FRAC as CAST_NULLS_MAX_FRAC,
)
from quantilica.analytics.lake_audit_modelo import CATEGORIES as CATEGORIES
from quantilica.analytics.lake_audit_modelo import (
    INFORMATIVE_CATEGORIES as INFORMATIVE_CATEGORIES,
)
from quantilica.analytics.lake_audit_modelo import (
    MANIFEST_CATEGORIES as MANIFEST_CATEGORIES,
)
from quantilica.analytics.lake_audit_modelo import (
    META_SCHEMA_VERSION as META_SCHEMA_VERSION,
)
from quantilica.analytics.lake_audit_modelo import NON_TABULAR_NAME as NON_TABULAR_NAME
from quantilica.analytics.lake_audit_modelo import (
    NON_TABULAR_SUFFIXES as NON_TABULAR_SUFFIXES,
)
from quantilica.analytics.lake_audit_modelo import AuditFinding as AuditFinding
from quantilica.analytics.lake_audit_modelo import AuditReport as AuditReport
from quantilica.analytics.lake_audit_modelo import Progress as Progress
from quantilica.analytics.lake_audit_modelo import _norm_rel as _norm_rel
from quantilica.analytics.lake_audit_modelo import _where as _where
from quantilica.analytics.lake_audit_origens import _YEAR_PART as _YEAR_PART
from quantilica.analytics.lake_audit_origens import (
    _check_duplicates as _check_duplicates,
)
from quantilica.analytics.lake_audit_origens import _check_input as _check_input
from quantilica.analytics.lake_audit_origens import _check_ledger as _check_ledger
from quantilica.analytics.lake_audit_origens import _coverage as _coverage
from quantilica.analytics.lake_audit_origens import _current as _current
from quantilica.analytics.lake_audit_origens import _discover as _discover
from quantilica.analytics.lake_audit_origens import _Flagged as _Flagged
from quantilica.analytics.lake_audit_origens import _folder_of as _folder_of
from quantilica.analytics.lake_audit_origens import _group as _group
from quantilica.analytics.lake_audit_origens import _is_auxiliary as _is_auxiliary
from quantilica.analytics.lake_audit_origens import _is_non_tabular as _is_non_tabular
from quantilica.analytics.lake_audit_origens import _list_files as _list_files
from quantilica.analytics.lake_audit_origens import _Match as _Match
from quantilica.analytics.lake_audit_origens import _match as _match
from quantilica.analytics.lake_audit_origens import _matches as _matches
from quantilica.analytics.lake_audit_origens import _missing as _missing
from quantilica.analytics.lake_audit_origens import _Origin as _Origin
from quantilica.analytics.lake_audit_origens import _places as _places
from quantilica.analytics.lake_audit_origens import _Raw as _Raw
from quantilica.analytics.lake_audit_origens import _short as _short
from quantilica.analytics.lake_audit_origens import _source_of as _source_of
from quantilica.analytics.lake_audit_origens import read_ledger as read_ledger
from quantilica.analytics.lake_audit_parquet import _as_int as _as_int
from quantilica.analytics.lake_audit_parquet import _banned_reason as _banned_reason
from quantilica.analytics.lake_audit_parquet import _canonical_type as _canonical_type
from quantilica.analytics.lake_audit_parquet import (
    _cast_null_findings as _cast_null_findings,
)
from quantilica.analytics.lake_audit_parquet import _cast_units as _cast_units
from quantilica.analytics.lake_audit_parquet import _cheapest_column as _cheapest_column
from quantilica.analytics.lake_audit_parquet import _check_columns as _check_columns
from quantilica.analytics.lake_audit_parquet import _check_depth as _check_depth
from quantilica.analytics.lake_audit_parquet import _declared_layout as _declared_layout
from quantilica.analytics.lake_audit_parquet import (
    _declared_outputs as _declared_outputs,
)
from quantilica.analytics.lake_audit_parquet import _digest as _digest
from quantilica.analytics.lake_audit_parquet import _emit as _emit
from quantilica.analytics.lake_audit_parquet import _failure_rates as _failure_rates
from quantilica.analytics.lake_audit_parquet import _FileInfo as _FileInfo
from quantilica.analytics.lake_audit_parquet import _Footprint as _Footprint
from quantilica.analytics.lake_audit_parquet import _inspect as _inspect
from quantilica.analytics.lake_audit_parquet import _json_or_none as _json_or_none
from quantilica.analytics.lake_audit_parquet import (
    _missing_column_units as _missing_column_units,
)
from quantilica.analytics.lake_audit_parquet import _read_footprint as _read_footprint
from quantilica.analytics.lake_audit_parquet import _show_layout as _show_layout
from quantilica.analytics.lake_audit_varredura import _check_manifest as _check_manifest
from quantilica.analytics.lake_audit_varredura import (
    _has_descriptor_or_parquet as _has_descriptor_or_parquet,
)
from quantilica.analytics.lake_audit_varredura import _has_files as _has_files
from quantilica.analytics.lake_audit_varredura import _is_lake_source as _is_lake_source
from quantilica.analytics.lake_audit_varredura import _is_link as _is_link
from quantilica.analytics.lake_audit_varredura import _LakeScan as _LakeScan
from quantilica.analytics.lake_audit_varredura import _load_manifest as _load_manifest
from quantilica.analytics.lake_audit_varredura import _Manifest as _Manifest
from quantilica.analytics.lake_audit_varredura import _parquet_sizes as _parquet_sizes
from quantilica.analytics.lake_audit_varredura import _publication as _publication
from quantilica.analytics.lake_audit_varredura import (
    _publication_sources as _publication_sources,
)
from quantilica.analytics.lake_audit_varredura import _scan_lake as _scan_lake
from quantilica.analytics.lake_audit_varredura import _source_result as _source_result
from quantilica.analytics.lake_audit_varredura import (
    list_source_parquets as list_source_parquets,
)
from quantilica.analytics.lake_nomes import (
    tipo_logico_de_arrow,
    tipos_logicos_esperados,
    verificar_nome,
)
from quantilica.analytics.lake_ponte import instalar as _instalar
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


_instalar(
    __name__,
    (
        "quantilica.analytics.lake_audit_modelo",
        "quantilica.analytics.lake_audit_varredura",
        "quantilica.analytics.lake_audit_parquet",
        "quantilica.analytics.lake_audit_origens",
    ),
)
del _instalar
