"""Maintenance of an existing dataset: compaction of grouped members."""

from __future__ import annotations

import json
import shutil
import tempfile
import warnings
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from quantilica.core.lake import DatasetDescriptor, file_key, partition_dir

from quantilica.analytics.lake_duckdb import _connect, _ident, _kv_options, _lit
from quantilica.analytics.lake_fs import _durable_replace
from quantilica.analytics.lake_modelo import (
    _DATE_IN_NAME,
    META_CONVERTED_AT,
    META_CONVERTER_REVISION,
    META_FILE_KEY,
    META_LAYOUT,
    META_MEMBER_COLUMNS,
    META_MEMBERS,
    META_ORIGIN_SHA,
    ORIGIN_COLUMN,
    TMP_DIRNAME,
    TMP_SUFFIX,
    __version__,
)
from quantilica.analytics.lake_rodape import _footer, _revision_of
from quantilica.analytics.lake_scratch import _scratch_dir, dataset_lock

# --- compaction --------------------------------------------------------------------


def compact_members(
    dataset_dir: Path,
    member_keys: tuple[str, ...] = ("uf",),
    *,
    group_key: Any = None,
    converter: str = "quantilica-analytics",
    workers: int = 1,
) -> dict[str, int]:
    """Rewrite a dataset partitioned by ``member_keys`` into grouped files.

    The migration path to :meth:`LakeWriter.write_member`: the member keys stop
    being partitions (``uf=sp/ano=2020/mes=01`` becomes ``ano=2020/mes=01``),
    each remaining partition gets one Parquet with the rows of all its files,
    sorted by the member keys and ``_origem``, and ``quantilica.members`` is
    built from the old footers, so nothing is converted again. Each group is
    written before its old files are deleted; a rerun after a crash rebuilds
    the groups that still have old files.

    Args:
        dataset_dir: ``<lake>/<source_id>/<dataset_id>``.
        member_keys: Partition keys that become columns.
        group_key: ``f(dataset_id, values) -> str`` naming each grouped file;
            defaults to ``<dataset_id>_<value1><value2>...``.
        converter: Recorded in the footer and the descriptor.
        workers: Groups written at the same time, each with its own DuckDB
            connection (writing one Parquet is single-threaded).

    Returns:
        Counts of ``groups`` written and old ``files`` removed.

    .. deprecated::
        Migration tool for datasets that were partitioned by member and have
        no caller in the ecosystem; no substitute. It will be removed in a
        future version.
    """
    warnings.warn(
        "compact_members is deprecated and will be removed in a future "
        "version; there is no substitute",
        DeprecationWarning,
        stacklevel=2,
    )
    dataset_dir = Path(dataset_dir)
    descriptor = DatasetDescriptor.load(dataset_dir)
    old_keys = list(descriptor.partition_keys)
    members_in = [k for k in member_keys if k in old_keys]
    if not members_in:
        return {"groups": 0, "files": 0}
    new_keys = [k for k in old_keys if k not in members_in]
    name_for = group_key or (
        lambda ds, values: "_".join([ds, "".join(values)]) if values else ds
    )
    groups: dict[tuple[str, ...], list[tuple[Path, dict[str, str]]]] = {}
    for path in sorted(dataset_dir.rglob("*.parquet")):
        rel = path.relative_to(dataset_dir)
        if TMP_DIRNAME in rel.parts:
            continue
        values = dict(part.split("=", 1) for part in rel.parts[:-1] if "=" in part)
        if not all(k in values for k in old_keys):
            continue  # already grouped
        groups.setdefault(tuple(values[k] for k in new_keys), []).append((path, values))

    def compact_group(group_values: tuple[str, ...], files: list) -> int:
        partitions = dict(zip(new_keys, group_values, strict=True))
        gkey = name_for(descriptor.dataset_id, list(group_values))
        target = partition_dir(dataset_dir, partitions)
        # Por chave do bruto, só a versão mais nova: antes de o file_key tirar
        # a data dos DBCs, cada republicação ficava ao lado da anterior.
        newest: dict[str, tuple[str, str]] = {}
        footers = {}
        for path, _values in files:
            meta = footers[path] = _footer(path)
            origin = meta.get("quantilica.origin_file") or path.stem
            key = file_key(origin)
            version = (_DATE_IN_NAME.search(origin) or [""])[0]
            rank = (version, meta.get(META_CONVERTED_AT) or "")
            if key not in newest or rank > newest[key]:
                newest[key] = rank
        members: dict[str, dict[str, Any]] = {}
        revisions: dict[str, list[int]] = {}
        origin_of: list[tuple[str, str]] = []
        for path, values in files:
            meta = footers[path]
            origin = meta.get("quantilica.origin_file") or path.stem
            key = file_key(origin)
            version = (_DATE_IN_NAME.search(origin) or [""])[0]
            if (version, meta.get(META_CONVERTED_AT) or "") != newest[key]:
                continue  # versão superada: só é apagada
            entry = members.setdefault(
                key,
                {
                    "origin_file": meta.get("quantilica.origin_file"),
                    "origin_sha256": meta.get(META_ORIGIN_SHA),
                    "rows": 0,
                    "converted_at": meta.get(META_CONVERTED_AT),
                    **{k: values[k] for k in members_in},
                },
            )
            entry["rows"] += pq.ParquetFile(path).metadata.num_rows
            revisions.setdefault(key, []).append(
                _revision_of(meta.get(META_CONVERTER_REVISION))
            )
            origin_of.append((path.as_posix(), key, *(values[k] for k in members_in)))
        # A revisão do conversor passa do rodapé de cada arquivo para a entrada do
        # membro (a menor entre os arquivos da chave; 0 é a ausência do campo).
        for key, found in revisions.items():
            if min(found) > 0:
                members[key]["converter_revision"] = min(found)
        # Os brutos já vêm separados por membro: lidos nessa ordem, com a ordem de
        # inserção preservada, o arquivo sai ordenado sem ORDER BY (que, num mês do
        # SIA-PA, despeja gigabytes em disco).
        origin_of.sort(key=lambda item: (*item[2:], item[1], item[0]))
        meta = {
            "quantilica.source_id": descriptor.source_id,
            "quantilica.dataset_id": descriptor.dataset_id,
            META_LAYOUT: str(descriptor.layout_version),
            META_FILE_KEY: gkey,
            "quantilica.converter": converter,
            "quantilica.writer": f"quantilica-analytics/{__version__}",
            META_CONVERTED_AT: datetime.now(UTC).isoformat(timespec="seconds"),
            META_MEMBERS: json.dumps(members, sort_keys=True, ensure_ascii=False),
            META_MEMBER_COLUMNS: json.dumps(members_in),
        }
        staging = dataset_dir / TMP_DIRNAME
        staging.mkdir(parents=True, exist_ok=True)
        tmp_out = staging / f"{gkey}.parquet{TMP_SUFFIX}"
        sources = "[" + ", ".join(_lit(item[0]) for item in origin_of) + "]"
        cases = " ".join(
            f"WHEN {_lit(item[0])} THEN {_lit(item[1])}" for item in origin_of
        )
        hive_types = ", ".join(f"{_lit(k)}: 'VARCHAR'" for k in old_keys)
        drop = ", ".join(_ident(k) for k in ["filename", *new_keys])
        query = (
            f"SELECT t.* EXCLUDE ({drop}), "
            f"CASE replace(t.filename, '\\', '/') {cases} END "
            f"AS {_ident(ORIGIN_COLUMN)} "
            f"FROM read_parquet({sources}, hive_partitioning=true, "
            f"hive_types={{{hive_types}}}, union_by_name=true, filename=true) t"
        )
        scratch = _scratch_dir(staging)
        if scratch == staging:  # um temporário por grupo: os grupos rodam juntos
            scratch = Path(tempfile.mkdtemp(dir=staging))
        conn = _connect(scratch)
        try:
            conn.execute("SET preserve_insertion_order = true")
            conn.execute(
                f"COPY ({query}) TO {_lit(str(tmp_out))} ({_kv_options(meta)})"
            )
            target.mkdir(parents=True, exist_ok=True)
            _durable_replace(tmp_out, target / f"{gkey}.parquet")
        except BaseException:
            tmp_out.unlink(missing_ok=True)
            raise
        finally:
            conn.close()
            shutil.rmtree(scratch, ignore_errors=True)
        for path, _ in files:
            path.unlink()
            parent = path.parent
            while parent != dataset_dir:
                try:
                    parent.rmdir()  # só vazio; outro mês pode ter acabado de apagar
                except OSError:
                    break
                parent = parent.parent
        return len(files)

    written = removed = 0
    with dataset_lock(dataset_dir):
        items = sorted(groups.items())
        if workers <= 1:
            for group_values, files in items:
                removed += compact_group(group_values, files)
                written += 1
        else:
            from concurrent.futures import ThreadPoolExecutor

            with ThreadPoolExecutor(workers) as pool:
                for count in pool.map(lambda item: compact_group(*item), items):
                    removed += count
                    written += 1
        shutil.rmtree(dataset_dir / TMP_DIRNAME, ignore_errors=True)
        descriptor.partition_keys = new_keys
        descriptor.partition_types = {
            k: v for k, v in descriptor.partition_types.items() if k in new_keys
        }
        descriptor.converter = converter
        descriptor.save(dataset_dir)
    return {"groups": written, "files": removed}
