"""The raw side of the audit: coverage, ledger and duplicates."""

from __future__ import annotations

import csv
import fnmatch
import json
import os
import re
from collections import Counter, defaultdict
from collections.abc import Collection, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from quantilica.core.files import sha256_file
from quantilica.core.lake import (
    converter_inventory,
    file_key,
    load_lake_converter,
    select_current,
)
from quantilica.core.manifests import MANIFEST_SIDECAR_SUFFIX, read_manifest_sidecar

from quantilica.analytics.lake import TMP_SUFFIX
from quantilica.analytics.lake_audit_modelo import (
    NON_TABULAR_NAME,
    NON_TABULAR_SUFFIXES,
    AuditFinding,
    _norm_rel,
)

if TYPE_CHECKING:
    from quantilica.analytics.lake_audit_modelo import AuditReport, Progress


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
