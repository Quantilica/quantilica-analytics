"""The lake side of the audit: folders, Parquet sizes and build manifests."""

from __future__ import annotations

import os
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from quantilica.analytics.lake import DESCRIPTOR_FILENAME, TMP_DIRNAME, TMP_SUFFIX
from quantilica.analytics.lake_audit_modelo import (
    INFORMATIVE_CATEGORIES,
    MANIFEST_CATEGORIES,
    AuditFinding,
)
from quantilica.analytics.lake_publish import (
    BUILD_MANIFEST_NAME,
    RESULT_FAILED,
    RESULT_INCOMPLETE,
    RESULT_PUBLISHED,
    RESULT_UPDATING,
    LakePublishError,
    now_iso,
    read_build_manifest,
    read_marker,
    state_entry,
)
from quantilica.analytics.lake_publish import clear_marker as remove_marker

if TYPE_CHECKING:
    from quantilica.analytics.lake_audit_modelo import AuditReport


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
