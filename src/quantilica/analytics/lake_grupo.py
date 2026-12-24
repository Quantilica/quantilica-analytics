"""Group write path of :class:`~quantilica.analytics.lake.LakeWriter`."""

# The methods use state and methods that LakeWriter and the other mixins define.

from __future__ import annotations

import json
import logging
import shutil
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from quantilica.core.lake import file_key

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake_duckdb import _describe, _ident, _kv_options, _lit
from quantilica.analytics.lake_estado import _EstadoDoEscritor
from quantilica.analytics.lake_fs import sha256_file
from quantilica.analytics.lake_grupo_apoio import (
    _apply_targets,
    _canonical_type,
    _check_roundtrip,
    _check_same_schema,
    _group_files,
    _member_literal,
    _needs_cast,
    _null_counts,
    _ordered_files,
    _ordered_members,
    _ordered_select,
    _origin_runs_match,
    _refuse_member_named,
    _schema_select,
    _unify_types,
    _version_fields,
    _widest_type,
)
from quantilica.analytics.lake_modelo import (
    ENTRY_FIELDS,
    ENTRY_PARTITION_RENAMED,
    META_FILE_KEY,
    META_LAYOUT,
    META_MEMBER_COLUMNS,
    META_MEMBERS,
    META_ORIGIN_SHA,
    META_PARTITION_RENAMED,
    ORIGIN_COLUMN,
    TMP_SUFFIX,
    DuckSource,
    GroupMember,
    GroupWriteResult,
    LakeError,
    MemberData,
    _GroupPlan,
    _GroupState,
)
from quantilica.analytics.lake_nomes import RESERVADOS
from quantilica.analytics.lake_parquet import parquet_options, write_polars_parquet
from quantilica.analytics.lake_particoes import (
    _dado_name,
    _duckdb_legacy_clashes,
    _duckdb_resolve_partitions,
    _partition_clashes,
    _PartitionClash,
    _polars_resolve_partitions,
    _renamed_field,
    _renamed_footer,
    _renamed_targets,
)
from quantilica.analytics.lake_rodape import (
    _check_period_members,
    _check_period_partitions,
    _check_typed_entries,
    _entry_is_current,
    _footer,
    _member_contract_version,
    _normalize_outputs,
    _normalize_period,
    _outputs_field,
    _part_files,
    _period_field,
    _period_footer,
    _typed_entry_fields,
    _typed_footer,
    output_id,
)
from quantilica.analytics.lake_scratch import dataset_lock

logger = logging.getLogger("quantilica.analytics.lake")


class _GrupoMixin(_EstadoDoEscritor):
    """``write_group`` and its planning, staging and conversion."""

    def is_current_group(
        self,
        group_key: str,
        members: Sequence[GroupMember],
        *,
        partitions: dict[str, Any] | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        prune: bool = True,
        member_stats: bool = False,
    ) -> bool:
        """Whether :meth:`write_group` would skip this group.

        Hashes the raw files and reads the footer once, nothing else: a
        converter can ask before decoding anything. Always ``False`` with
        ``force``. Pass the same ``member_stats`` as to :meth:`write_group`: with
        it, a member whose entry has no ``null_counts`` makes the group stale.
        """
        if self.force:
            return False
        plan = self._plan_group(
            group_key,
            members,
            dict(partitions or {}),
            contract_version,
            converter_version,
            prune,
            member_stats,
        )
        return plan.is_current

    def write_group(
        self,
        group_key: str,
        members: Sequence[GroupMember],
        *,
        partitions: dict[str, Any] | None = None,
        converter: str = "quantilica-analytics",
        contract_version: int | None = None,
        converter_version: str | None = None,
        prune: bool = True,
        sort_by: Sequence[str] | None = None,
        schema: Mapping[str, str | pl.DataType] | None = None,
        replaces: Sequence[str] = (),
        replace_partition: bool = False,
        member_stats: bool = False,
    ) -> GroupWriteResult:
        """Write all the members of a group into ``<group_key>.parquet``, once.

        The group is the set of raw files of one partition that share a Parquet.
        ``members`` is the complete list: the group is skipped when every member
        is in the file with the same ``sha256`` (and versions, see below), and
        otherwise rewritten in a single pass, whatever the number of members
        that changed. :meth:`write_member` would rewrite it once per member.

        * Members already in the file and unchanged keep their rows, copied
          from the existing file; only the changed ones are read from their
          ``data`` (a function is called only then).
        * With ``prune`` (the default), a member of the existing file that is no
          longer in ``members`` is dropped from the rows and the footer, and
          listed in ``removed``. With ``prune=False`` the list may be partial:
          the members of the file that are not in it are carried over untouched.
          ``prune=False`` refuses (``LakeError``) to rewrite a file that is not
          in a usable state (see below), since it could not carry its members.
        * ``contract_version`` and ``converter_version`` are recorded in each
          written member's entry. When given, a member counts as current only
          if its entry has the same value; an entry from before the versions
          were recorded has none and is therefore rewritten. When ``None``, the
          versions are not compared.
        * A changed member's ``columns`` (``uf``, ``parte``...) also make it
          stale, and so does a different set of column names in the footer.
        * An existing file that is not usable (another layout version, other
          member columns, members that do not add up to its rows, or ``-NNN``
          parts) is rewritten whole, as if every member had changed; with
          ``prune`` the members it listed that are not in ``members`` are
          reported in ``removed``.

        Schema: a group holds one schema. The staged members are compared, by
        column name and type, with each other and with the existing file; a
        difference (a type, a missing or an extra column) is a ``LakeError``
        naming the member, the column and both types, instead of a silent
        upcast. Two differences are settled without being asked: a column of
        type ``NULL`` (all null) takes the type the other members have, and
        ``TIMESTAMP_NS`` meeting ``TIMESTAMP`` becomes ``TIMESTAMP``.
        ``schema`` (column -> DuckDB type name or Polars dtype; not partition
        keys, member columns or ``_origem``) lifts the comparison for the
        columns it lists: every member and the kept rows are cast to it, and a
        column a member lacks is filled with nulls. Every cast is checked by
        casting back: a column whose non-null values do not survive the round
        trip (a ``DOUBLE`` rounded to ``BIGINT``, ``'007'`` made ``7``, a
        narrower ``DECIMAL``, a ``TIMESTAMP`` cut to a ``DATE``) is a
        ``LakeError`` with the column, the types and the count. Widening casts
        pass. ``schema`` only acts when the group is rewritten.

        A data column that collides with a partition key is renamed
        ``<name>_dado`` (see :meth:`write_polars`). The group has the column if
        any of its members does: the others, and the rows kept from the existing
        file, are filled with nulls, and a column the file had only from members
        that are gone leaves with them. A ``schema`` entry that differs from a key
        only in case is declared under the renamed name (and logged); the exact key
        is refused. The renames of each member are in its ``quantilica.members``
        entry (``partition_renamed``), and the footer's
        ``quantilica.partition_renamed`` is rebuilt from the members the file
        holds. A data column that differs from a member column only in case is a
        ``LakeError``.

        Member statistics: with ``member_stats=True`` every member written in
        this call records ``null_counts`` in its ``quantilica.members`` entry, a
        ``{column: n}`` with the exact number of nulls of each data column **the
        member itself carried** (counted on the member's staged Parquet, before
        the group's union schema or ``schema`` fills the columns it lacks with
        nulls). A column the member did not have is absent from the dictionary,
        which tells "column missing" from "column present and all null". Only
        the data columns are counted: the member columns (``uf``, ``mes``...) and
        ``_origem`` are not, and neither are partition keys (they live in the
        folder). A member with 0 rows has every column it carried at ``0``. The
        count is a DuckDB aggregation over the staged Parquet (streamed, with
        no collect, so the cost is a read of the member's columns). A member
        kept from the existing file brings its entry as it was, ``null_counts``
        included; with ``member_stats`` a kept member whose entry has none is
        stale and is rewritten, so the entries of a file written with the
        option never mix with and without the statistic (members carried over by
        ``prune=False``, which are not in ``members``, are the exception: they
        cannot be rewritten). Off (the default) the footer is exactly the one
        written before the option existed; entries of kept members keep any
        ``null_counts`` they already have.

        Columns of the file with ``member_stats``: the group's data columns are
        the union of the ``null_counts`` keys of the kept members, the columns
        of the members written in this call and the ``schema`` columns (member
        columns and ``_origem`` always stay). The kept rows are projected to
        that set, with their types from the existing file, so a column only a
        removed member (an old version that left the raw files) carried leaves
        the file without rewriting the kept members: their ``data`` is not
        called. If a kept member has no ``null_counts`` (only possible for
        members carried over by ``prune=False``) no column is dropped. Without
        ``member_stats`` the columns are those of the existing file, as before.

        Memory: nothing is collected. A ``LazyFrame`` is streamed to a staged
        Parquet, a ``Path`` or :class:`DuckSource` goes through DuckDB, and the
        file is written by DuckDB from those staged files plus the kept rows
        of the existing file, spilling to disk. The staging and spill
        directories are under ``QUANTILICA_LAKE_SCRATCH`` when set (see
        :meth:`write_duckdb`), never in the lake.

        One file: a group is always a single ``<group_key>.parquet``.
        ``max_part_bytes`` does not apply to it (it is ignored, with a warning)
        and a set of ``-NNN`` parts left by an older run is replaced.

        Order: without ``sort_by`` the rows are written with
        ``preserve_insertion_order`` off, so the order of the rows, and of the
        members among themselves, is not guaranteed (a member's rows are not
        necessarily contiguous). ``sort_by`` (column names) orders the rows. When
        every ``sort_by`` column is a member column or ``_origem`` (constant in a
        member: the usual ``sort_by=[*columns, "_origem"]``), the rows are written
        without a sort whenever the members can be read one after another: all
        the members are new or rewritten, or the existing file keeps all its
        members and they come together in the order (new members before or after
        them, as when a late member joins a group). The members are then written
        in the order of those values (ties broken by the member key), in the memory
        of one scan instead of the group's. The order of the rows inside a member
        is not a guarantee (in practice it is the order of the source, but it is
        not checked); what is checked, reading one column, is that the members
        come one after another in the expected order, and if they do not the write
        is redone with the sort. Otherwise (kept members between the new ones, a
        member rewritten with kept ones around it, a ``sort_by`` column that is a
        data column) the rows are ordered with an ``ORDER BY``, which costs a sort
        with spill to disk, can exceed a tight memory limit on a large group, and
        does not keep the order of the rows that tie.

        Nullability follows the path: a column with no nulls in a file written
        without the sort is ``REQUIRED`` in the Parquet schema, while the sort
        path of :meth:`write_member` leaves every column ``OPTIONAL``.

        Migration: ``replaces`` (file keys of per-raw-file Parquets of the same
        partition) or ``replace_partition`` (every other Parquet directly in the
        partition folder) name *candidates* for deletion after the group is
        published, under the same lock. A candidate is deleted only if all of
        these hold: its footer has no ``quantilica.members`` (it is not a grouped
        file), it has an ``origin_sha256`` that is the digest of one of the
        group's members (so every row it holds is in the group), and it has this
        dataset's ``source_id`` and ``dataset_id``. Anything else stays, with a
        warning in the log, and is listed in ``not_replaced``; so another group of
        the same partition, or a Parquet written later by another path, is never
        deleted. Deleted files are listed in ``replaced``. A skipped group runs the
        same test (a rerun after a crash between the publish and the removal).

        The dataset lock is held while the members' ``data`` are evaluated.

        Connection: each call opens a DuckDB connection (10 to 35 ms) unless it
        runs inside :meth:`session`, which shares one among the calls of a block.
        """
        partitions = dict(partitions or {})
        if self.max_part_bytes is not None:
            logger.warning(
                "lake: max_part_bytes does not apply to a group; %s is one file",
                group_key,
            )
        with dataset_lock(self.dataset_dir):
            plan = self._plan_group(
                group_key,
                members,
                partitions,
                contract_version,
                converter_version,
                prune,
                member_stats,
            )
            if plan.blocked:
                raise LakeError(
                    f"group {group_key!r}: the existing file is not in a usable "
                    "state (another layout version, other member columns, rows that "
                    "do not add up, or numbered parts); with prune=False its "
                    "members cannot be carried over. Rewrite it with prune=True."
                )
            if reserved := {
                *partitions,
                *self.descriptor.partition_keys,
                *plan.columns,
                ORIGIN_COLUMN,
            }.intersection(schema or ()):
                raise ValueError(
                    f"schema cannot declare partition keys, member columns or "
                    f"{ORIGIN_COLUMN!r}: {sorted(reserved)}"
                )
            if plan.is_current and not self.force:
                logger.info("lake: group %s is current", group_key)
                result = GroupWriteResult(
                    None,
                    plan.state.parts,
                    "skipped",
                    kept=[*plan.kept, *plan.carried],
                )
            else:
                staging = self._staging_dir()
                try:
                    result = self._group_convert(
                        plan,
                        staging,
                        partitions=partitions,
                        converter=converter,
                        contract_version=contract_version,
                        converter_version=converter_version,
                        sort_by=list(sort_by or ()),
                        schema=schema,
                        member_stats=member_stats,
                    )
                finally:
                    self._cleanup_staging(staging)
                self._save_descriptor(partitions, None, converter)
            result.replaced, result.not_replaced = self._remove_replaced(
                plan.target, group_key, result.outputs, replaces, replace_partition
            )
        if result.status == "converted":
            logger.info(
                "lake: group %s -> %d rows (%d written, %d kept, %d removed)",
                group_key,
                result.rows,
                len(result.written),
                len(result.kept),
                len(result.removed),
            )
        return result

    def _remove_replaced(
        self,
        target: Path,
        group_key: str,
        outputs: list[Path],
        replaces: Sequence[str],
        replace_partition: bool,
    ) -> tuple[list[Path], list[Path]]:
        """Delete the per-raw-file Parquets the published group replaces.

        Returns ``(removed, kept)``; see :meth:`write_group` for the test.
        """
        self._forget_origins(target)
        if not replaces and not replace_partition:
            return [], []
        if replace_partition:
            candidates = sorted(target.glob("*.parquet"))
        else:
            candidates = [p for key in replaces for p in _part_files(target, key)]
            for key in replaces:
                if not (target / f"{key}.parquet").exists() and not _part_files(
                    target, key
                ):
                    logger.warning("lake: replaces: no Parquet with key %r", key)
        try:
            published = json.loads(_footer(outputs[0]).get(META_MEMBERS, "{}"))
        except ValueError:
            published = {}
        shas = {m.get("origin_sha256") for m in published.values()} - {None, ""}
        removed: list[Path] = []
        kept: list[Path] = []
        for path in candidates:
            if path in outputs or not path.is_file():
                continue
            meta = _footer(path)
            if (
                meta.get("quantilica.source_id") != self.descriptor.source_id
                or meta.get("quantilica.dataset_id") != self.descriptor.dataset_id
            ):
                reason = "another dataset"
            elif meta.get(META_FILE_KEY) == group_key:
                continue
            elif META_MEMBERS in meta:
                reason = "it is a grouped file (another group)"
            elif not meta.get(META_ORIGIN_SHA):
                reason = "it has no origin_sha256"
            elif meta[META_ORIGIN_SHA] not in shas:
                reason = "its origin is not a member of the group"
            else:
                path.unlink()
                removed.append(path)
                continue
            logger.warning("lake: %s kept, not replaced: %s", path, reason)
            kept.append(path)
        return removed, kept

    def _plan_group(
        self,
        group_key: str,
        members: Sequence[GroupMember],
        partitions: dict[str, Any],
        contract_version: int | None,
        converter_version: str | None,
        prune: bool,
        member_stats: bool = False,
    ) -> _GroupPlan:
        if not members:
            raise ValueError("write_group needs at least one member.")
        columns = list(members[0].columns)
        reserved = {*partitions, *self.descriptor.partition_keys, ORIGIN_COLUMN}
        if clash := reserved.intersection(columns):
            raise ValueError(
                f"member columns {sorted(clash)} clash with reserved names"
            )
        if clash := ENTRY_FIELDS.intersection(columns):
            raise ValueError(
                f"member columns {sorted(clash)} clash with the fields of a "
                "quantilica.members entry"
            )
        digests: dict[Path, str] = {}
        resolved: list[tuple[GroupMember, str, str]] = []
        declared: dict[str, tuple[str, ...]] = {}
        periods: dict[str, str | None] = {}
        own = output_id(partitions, group_key)
        seen: set[str] = set()
        for member in members:
            if list(member.columns) != columns:
                raise ValueError(
                    "every member of a group must have the same member columns; "
                    f"got {list(member.columns)} and {columns}"
                )
            for name, value in member.columns.items():
                if not isinstance(value, str):
                    raise TypeError(
                        f"member column {name!r}: expected str, got {value!r}"
                    )
            src = Path(member.src)
            key = member.key or file_key(src)
            if key in seen:
                raise ValueError(f"duplicate member key {key!r} in group {group_key!r}")
            seen.add(key)
            period = _normalize_period(member.period)
            if period is not None:
                _check_period_partitions(period, partitions)
            periods[key] = period
            if member.origin_outputs is not None:
                declared[key] = _normalize_outputs(member.origin_outputs, own)
            if member.sha256:
                digest = member.sha256
            else:
                if src not in digests:
                    digests[src] = sha256_file(src)
                digest = digests[src]
            resolved.append((member, key, digest))
        if len({p is None for p in periods.values()}) > 1:
            raise ValueError(
                f"group {group_key!r}: either every member has a period or none does"
            )
        target = self._target(partitions)
        state = self._group_state(target, group_key, columns)
        changed: list[tuple[GroupMember, str, str]] = []
        kept: list[str] = []
        for item in resolved:
            member, key, digest = item
            if not self.force and _entry_is_current(
                state.members.get(key),
                digest,
                columns=member.columns,
                contract=member.contract,
                contract_version=_member_contract_version(member, contract_version),
                converter_version=converter_version,
                origin_outputs=declared.get(key),
                require_null_counts=member_stats,
                min_converter_revision=self._min_revision,
                period=periods[key],
                strict_period=True,
            ):
                kept.append(key)
            else:
                changed.append(item)
        if prune:
            orphans = sorted(set(state.known) - seen)
            carried: list[str] = []
        else:
            orphans = []
            carried = sorted(set(state.members) - seen)
        # The group as it will be: the members of this call plus the entries
        # carried over from the file. A mix would only fail when the profile is read.
        _check_period_members(
            {
                **{k: state.members[k] for k in carried},
                **{k: _period_field(periods[k]) for k in periods},
            },
            f"group {group_key!r}",
            "pass a period for every member (or for none), or prune (the "
            "default) the members that are not in this call",
        )
        return _GroupPlan(
            target,
            group_key,
            state,
            resolved,
            columns,
            changed,
            kept,
            carried,
            orphans,
            blocked=not prune and bool(state.parts) and not state.usable,
        )

    def _group_state(
        self, target: Path, group_key: str, columns: list[str]
    ) -> _GroupState:
        """The group as the lake holds it, reading each footer once.

        An existing file that is not a grouped file is an error. A grouped file
        that is not usable (see :meth:`write_group`) is reported with its files
        and the keys its footer lists (``known``) but no ``members``, so every
        member is rewritten and the files are replaced.
        """
        files = _group_files(target, group_key)
        if not files:
            return _GroupState()
        for path, kv, _rows in files:
            if META_MEMBERS not in kv:
                raise LakeError(
                    f"{path.name} is not the grouped file {group_key!r} "
                    f"(file key {kv.get(META_FILE_KEY)!r}); refusing to overwrite it"
                )
        parts = [path for path, _, _ in files]
        known: set[str] = set()
        merged: dict[str, dict[str, Any]] = {}
        usable = [path.name for path in parts] == [f"{group_key}.parquet"]
        for _path, kv, rows in files:
            try:
                entries = json.loads(kv[META_MEMBERS])
                known.update(entries)
                if kv.get(META_LAYOUT) != str(self.descriptor.layout_version):
                    usable = False
                if json.loads(kv.get(META_MEMBER_COLUMNS, "[]")) != columns:
                    usable = False
                if sum(int(e.get("rows", 0)) for e in entries.values()) != rows:
                    usable = False
                if merged.keys() & entries.keys():
                    usable = False
                merged.update(entries)
            except (ValueError, AttributeError, TypeError):
                usable = False
        return _GroupState(
            merged if usable else {}, parts, usable=usable, known=sorted(known)
        )

    def _group_convert(
        self,
        plan: _GroupPlan,
        staging: Path,
        *,
        partitions: dict[str, Any],
        converter: str,
        contract_version: int | None,
        converter_version: str | None,
        sort_by: list[str],
        schema: Mapping[str, str | pl.DataType] | None,
        member_stats: bool = False,
    ) -> GroupWriteResult:
        group_key = plan.group_key
        types = self._partition_types(partitions)
        work = staging / "duck"
        work.mkdir()
        try:
            with self._duck(work) as conn:
                # Explicit either way: a session's connection outlives the call.
                conn.execute(
                    f"SET preserve_insertion_order = {'true' if sort_by else 'false'}"
                )
                wanted: dict[str, str] = {}
                for name, dtype in (schema or {}).items():
                    target = name
                    if _partition_clashes([name], types):
                        # Its data would be renamed, not written under this name.
                        target = _dado_name(name, set())
                        logger.warning(
                            "lake: group %s: schema column %r collides with a "
                            "partition key; declared as %r",
                            group_key,
                            name,
                            target,
                        )
                    wanted[target] = _canonical_type(conn, dtype)
                carried = [*plan.kept, *plan.carried]
                entries: dict[str, dict[str, Any]] = {
                    k: plan.state.members[k] for k in carried
                }
                staged: dict[str, Path] = {}
                for i, (member, key, digest) in enumerate(plan.changed):
                    data = member.data() if callable(member.data) else member.data
                    out = staging / f"member-{i:06d}.parquet{TMP_SUFFIX}"
                    rows, found = self._stage_member(
                        conn,
                        data,
                        Path(member.src),
                        key,
                        dict(member.columns),
                        types,
                        partitions,
                        out,
                        typed=member.contract is not None,
                    )
                    staged[key] = out
                    entries[key] = {
                        "origin_file": Path(member.src).name,
                        "origin_sha256": digest,
                        "rows": rows,
                        "converted_at": datetime.now(UTC).isoformat(timespec="seconds"),
                        **member.columns,
                        **_version_fields(
                            _member_contract_version(member, contract_version),
                            converter_version,
                            self.converter_revision,
                        ),
                        **_typed_entry_fields(member.contract),
                        **(
                            {"cast_nulls": dict(member.cast_nulls)}
                            if member.cast_nulls
                            else {}
                        ),
                        **(
                            {"cast_report": dict(member.cast_report)}
                            if member.cast_report
                            else {}
                        ),
                        **(
                            {"missing_columns": list(member.missing_columns)}
                            if member.missing_columns
                            else {}
                        ),
                        **_outputs_field(member.origin_outputs),
                        **_renamed_field(found),
                        **_period_field(_normalize_period(member.period)),
                        **(
                            {
                                "null_counts": _null_counts(
                                    conn, out, {*member.columns, ORIGIN_COLUMN}
                                )
                            }
                            if member_stats
                            else {}
                        ),
                    }
                existing = (
                    "[" + ", ".join(_lit(str(p)) for p in plan.state.parts) + "]"
                    if carried
                    else None
                )
                carried_select = "*"
                # (label, member key or None for the existing file, description)
                sources: list[tuple[str, str | None, dict[str, str]]] = []
                staged_desc = {
                    key: _describe(conn, _lit(str(staged[key])))
                    for key in sorted(staged)
                }
                project: dict[str, str] | None = None
                if existing is not None:
                    conn.register("keep", pa.table({"k": sorted(carried)}))
                    present = _describe(conn, existing)
                    if member_stats:
                        project = self._projected_columns(
                            plan, carried, staged_desc, wanted, present
                        )
                        if project is not None:
                            present = project
                            carried_select = ", ".join(_ident(c) for c in project)
                    # A column the file got only from members that are gone (or
                    # rewritten without it) leaves with them.
                    previous = json.loads(
                        _footer(plan.state.parts[0]).get(META_PARTITION_RENAMED, "{}")
                    )
                    stale = _renamed_targets([previous]) - _renamed_targets(
                        e.get(ENTRY_PARTITION_RENAMED, {}) for e in entries.values()
                    )
                    # A file from before the rule may hold ``Ano`` under ``ano=``.
                    stale |= _duckdb_legacy_clashes(conn, plan.state.parts, types)
                    if stale.intersection(present):
                        present = {c: t for c, t in present.items() if c not in stale}
                        carried_select = ", ".join(_ident(c) for c in present)
                    sources.append(("the existing file", None, present))
                for key, desc in staged_desc.items():
                    sources.append((f"member {key!r}", key, desc))
                # One member renamed a column that collides with the partition: the
                # group has it, and the members that do not are filled with nulls.
                for name in sorted(
                    _renamed_targets(
                        e.get(ENTRY_PARTITION_RENAMED, {}) for e in entries.values()
                    )
                ):
                    if name in wanted:
                        continue
                    kinds = {d[name] for _, _, d in sources if name in d}
                    wanted[name] = _widest_type(kinds)
                targets = _unify_types([(lb, d) for lb, _, d in sources], wanted)
                normalized: list[tuple[str, dict[str, str]]] = []
                for label, key, desc in sources:
                    if _needs_cast(desc, targets, wanted):
                        if key is None:
                            _check_roundtrip(
                                conn,
                                label,
                                f"(SELECT * FROM read_parquet({existing}, "
                                "hive_partitioning=false, union_by_name=true) WHERE "
                                f"{_ident(ORIGIN_COLUMN)} IN (SELECT k FROM keep))",
                                desc,
                                targets,
                            )
                            carried_select = _schema_select(desc, targets, wanted)
                        else:
                            staged[key] = self._cast_staged(
                                conn, label, staged[key], desc, targets, wanted
                            )
                        desc = _apply_targets(desc, targets, wanted)
                    normalized.append((label, desc))
                for label, desc in normalized[1:]:
                    _check_same_schema(label, desc, normalized[0][1], normalized[0][0])

                def order_of(k: str) -> tuple:
                    return tuple(entries[k].get(c) for c in plan.columns), k

                order_new = sorted(staged, key=order_of)
                _check_typed_entries(group_key, entries)
                meta = self._metadata(group_key, None, None, None, converter)
                meta.update(_typed_footer(entries))
                meta.update(_period_footer(entries))
                meta[META_MEMBER_COLUMNS] = json.dumps(plan.columns)
                meta[META_MEMBERS] = json.dumps(
                    entries, sort_keys=True, ensure_ascii=False
                )
                if renamed := _renamed_footer(
                    e.get(ENTRY_PARTITION_RENAMED, {}) for e in entries.values()
                ):
                    meta[META_PARTITION_RENAMED] = renamed
                tmp_out = staging / f"{group_key}.parquet{TMP_SUFFIX}"
                branches = []
                if carried:
                    conn.register("keep", pa.table({"k": sorted(carried)}))
                    branches.append(
                        f"SELECT {carried_select} FROM read_parquet({existing}, "
                        "hive_partitioning=false, union_by_name=true) "
                        f"WHERE {_ident(ORIGIN_COLUMN)} IN (SELECT k FROM keep)"
                    )
                if staged:
                    files = (
                        "[" + ", ".join(_lit(str(staged[k])) for k in order_new) + "]"
                    )
                    branches.append(
                        f"SELECT * FROM read_parquet({files}, "
                        "hive_partitioning=false, union_by_name=true)"
                    )
                query = " UNION ALL BY NAME ".join(branches)
                sorted_query = query
                if sort_by:
                    order_by = ", ".join(_ident(c) for c in sort_by)
                    sorted_query = f"SELECT * FROM ({query}) ORDER BY {order_by}"
                copy_to = f"TO {_lit(str(tmp_out))} ({_kv_options(meta)})"
                files = None
                in_order = _ordered_members(sort_by, plan.columns, entries)
                if in_order:
                    # Every sort_by column is constant in a member: no sort, the
                    # members are written one after another, in the order they
                    # take (the sort needs memory in proportion to the file).
                    whole = None
                    if carried and carried_select == "*":
                        # The kept members are the whole existing file.
                        if set(carried) == set(plan.state.members):
                            whole = list(plan.state.parts)
                    files = _ordered_files(in_order, staged, whole)
                if files is None:
                    conn.execute(f"COPY ({sorted_query}) {copy_to}")
                else:
                    conn.execute(
                        f"COPY ({_ordered_select(conn, query, files)}) {copy_to}"
                    )
                    if not _origin_runs_match(
                        tmp_out,
                        [
                            (k, int(entries[k]["rows"]))
                            for k in in_order  # type: ignore[union-attr]
                            if int(entries[k]["rows"])
                        ],
                    ):
                        # DuckDB did not keep the order of the files: sort.
                        logger.warning(
                            "lake: group %s: the ordered write came out of order; "
                            "sorting it",
                            group_key,
                        )
                        conn.execute(f"COPY ({sorted_query}) {copy_to}")
                total = pq.ParquetFile(tmp_out).metadata.num_rows
                expected = sum(int(e["rows"]) for e in entries.values())
                if total != expected:
                    tmp_out.unlink(missing_ok=True)
                    raise LakeError(
                        f"group {group_key!r}: the file has {total} rows but its "
                        f"members add up to {expected}"
                    )
                outputs = self._publish(plan.target, group_key, [tmp_out])
        finally:
            shutil.rmtree(work, ignore_errors=True)
        return GroupWriteResult(
            None,
            outputs,
            "converted",
            total,
            written=list(staged),
            kept=list(carried),
            removed=list(plan.orphans),
        )

    @staticmethod
    def _projected_columns(
        plan: _GroupPlan,
        carried: Sequence[str],
        staged_desc: Mapping[str, Mapping[str, str]],
        schema: Mapping[str, str | pl.DataType] | None,
        present: Mapping[str, str],
    ) -> dict[str, str] | None:
        """Columns of the existing file the group keeps, with ``member_stats``.

        The union of the ``null_counts`` keys of the kept members, the data
        columns of the members written now and the ``schema`` columns, plus the
        member columns and ``_origem`` (types from the existing file). ``None``
        (keep every column) when a kept entry has no ``null_counts``: it cannot
        say which columns it carried (only members carried over by ``prune=False``
        can be in that case).
        """
        entries = [plan.state.members[k] for k in carried]
        if not all(isinstance(e.get("null_counts"), Mapping) for e in entries):
            return None
        data: set[str] = set(schema or ())
        for e in entries:
            data.update(e["null_counts"])
        own = {*plan.columns, ORIGIN_COLUMN}
        for desc in staged_desc.values():
            data.update(c for c in desc if c not in own)
        return {c: t for c, t in present.items() if c in own or c in data}

    @staticmethod
    def _cast_staged(
        conn,
        label: str,
        path: Path,
        present: dict[str, str],
        targets: dict[str, str],
        fill: dict[str, str],
    ) -> Path:
        """Rewrite a staged member with the ``targets`` columns cast (checked)."""
        source = f"read_parquet({_lit(str(path))}, hive_partitioning=false)"
        _check_roundtrip(conn, label, source, present, targets)
        out = path.with_name(path.name + ".cast")
        conn.execute(
            f"COPY (SELECT {_schema_select(present, targets, fill)} FROM {source}) "
            f"TO {_lit(str(out))} ({parquet_options().duckdb()})"
        )
        path.unlink()
        return out

    def _stage_member(
        self,
        conn,
        data: MemberData,
        src: Path,
        key: str,
        columns: dict[str, str],
        types: Mapping[str, str],
        partitions: Mapping[str, Any],
        out: Path,
        *,
        typed: bool = False,
    ) -> tuple[int, list[_PartitionClash]]:
        """Write the member's rows, with its columns and ``_origem``, to ``out``.

        A member of a typed contract (``typed``) whose data is a Polars frame has its
        reserved columns checked (``geom_wkb`` binary, ``bbox_*`` numeric...): the
        caller conformed them already, so a wrong type is a bug to refuse.

        Data columns that collide with a partition key follow the rule above
        :func:`_polars_resolve_partitions` (``Ano`` becomes ``ano_dado``; ``ano`` is
        dropped when it repeats the folder's value and renamed when it does not); a
        data column named like a member column or ``_origem``, ignoring case, is an
        error. Returns the rows and what it did.
        """
        own = {*columns, ORIGIN_COLUMN}
        if isinstance(data, pl.LazyFrame | pl.DataFrame):
            names = (
                data.collect_schema().names()
                if isinstance(data, pl.LazyFrame)
                else data.columns
            )
            _refuse_member_named(src, names, own)
            if typed:
                schema = (
                    data.collect_schema()
                    if isinstance(data, pl.LazyFrame)
                    else data.schema
                )
                try:
                    for name in names:
                        if name in RESERVADOS and name != ORIGIN_COLUMN:
                            lake_tipos.check_reserved_dtype(name, name, schema[name])
                            if (
                                RESERVADOS[name] == "float64"
                                and schema[name] != pl.Float64
                            ):
                                raise lake_tipos.TiposError(
                                    f"{name} do membro deve ser float64 (é "
                                    f"{schema[name]}); conforme-o com conform_polars"
                                )
                except lake_tipos.TiposError as exc:
                    raise LakeError(f"{src.name}: {exc}") from exc
            frame, clashes = _polars_resolve_partitions(
                data, partitions, types, reserved=own, label=key
            )
            remaining = (
                frame.collect_schema().names()
                if isinstance(frame, pl.LazyFrame)
                else frame.columns
            )
            if not remaining:
                raise LakeError(f"{src.name}: no payload columns to write")
            frame = frame.with_columns(
                *(_member_literal(k, v) for k, v in columns.items()),
                pl.lit(key, dtype=pl.String).alias(ORIGIN_COLUMN),
            )
            write_polars_parquet(frame, out, {})  # a LazyFrame is streamed
        elif isinstance(data, Path | DuckSource):
            source = (
                f"read_parquet({_lit(str(data))}, hive_partitioning=false)"
                if isinstance(data, Path)
                else f"({data.sql})"
            )
            names = [
                r[0]
                for r in conn.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()
            ]
            _refuse_member_named(src, names, own)
            kept, clashes = _duckdb_resolve_partitions(
                conn,
                source,
                [(n, n) for n in names],
                partitions,
                types,
                reserved=own,
                label=key,
            )
            if not kept:
                raise LakeError(f"{src.name}: no payload columns to write")
            payload = ", ".join(f"{_ident(s)} AS {_ident(o)}" for s, o in kept)
            extra = [f"{_lit(v)}::VARCHAR AS {_ident(k)}" for k, v in columns.items()]
            extra.append(f"{_lit(key)}::VARCHAR AS {_ident(ORIGIN_COLUMN)}")
            conn.execute(
                f"COPY (SELECT {payload}, {', '.join(extra)} FROM {source}) "
                f"TO {_lit(str(out))} ({parquet_options().duckdb()})"
            )
        else:
            raise TypeError(
                f"{src.name}: member data must be a DataFrame, LazyFrame, Path or "
                f"DuckSource (or a function returning one), got {type(data).__name__}"
            )
        return int(pq.ParquetFile(out).metadata.num_rows), clashes
