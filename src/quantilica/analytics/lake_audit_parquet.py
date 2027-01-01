"""Reading of the Parquet footers: provenance, partitions and columns."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
from quantilica.core.lake import DatasetDescriptor, file_key

from quantilica.analytics.lake import (
    META_CAST_NULLS,
    META_CAST_REPORT,
    META_FILE_KEY,
    META_GENERATED_FROM,
    META_MEMBERS,
    META_MISSING_COLUMNS,
    META_ORIGIN_OUTPUTS,
    META_ORIGIN_SHA,
    footer_from_metadata,
)
from quantilica.analytics.lake_audit_modelo import (
    _PART_NAME,
    META_SCHEMA_VERSION,
    AuditFinding,
    _where,
)
from quantilica.analytics.lake_audit_origens import _Origin
from quantilica.analytics.lake_nomes import (
    tipo_logico_de_arrow,
    tipos_logicos_esperados,
    verificar_nome,
)

if TYPE_CHECKING:
    from quantilica.analytics.lake_audit_modelo import Progress
    from quantilica.analytics.lake_audit_varredura import _LakeScan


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
