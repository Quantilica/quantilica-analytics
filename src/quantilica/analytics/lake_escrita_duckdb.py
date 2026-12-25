"""DuckDB write paths of :class:`~quantilica.analytics.lake.LakeWriter` (one file
and one member)."""

# The methods use state and methods that LakeWriter and the other mixins define.

from __future__ import annotations

import json
import logging
import shutil
import tempfile
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, cast

import polars as pl
import pyarrow.parquet as pq
from quantilica.core.lake import file_key

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake_arquivos import (
    _LATIN1,
    _conferir_dialeto_csv,
    _has_c1_bytes,
    _latin1_to_utf8,
    _materialize,
    _read_csv_sql,
)
from quantilica.analytics.lake_duckdb import _describe, _ident, _kv_options, _lit
from quantilica.analytics.lake_estado import _EstadoDoEscritor
from quantilica.analytics.lake_fs import sha256_file
from quantilica.analytics.lake_grupo_apoio import (
    _member_literal,
    _ordered_files,
    _ordered_members,
    _ordered_select,
    _origin_runs_match,
    _refuse_member_named,
    _version_fields,
)
from quantilica.analytics.lake_modelo import (
    ENTRY_PARTITION_RENAMED,
    ENTRY_PERIOD,
    META_CAST_NULLS,
    META_CAST_REPORT,
    META_FILE_KEY,
    META_MEMBER_COLUMNS,
    META_MEMBERS,
    META_MISSING_COLUMNS,
    META_PARTITION_RENAMED,
    ORIGIN_COLUMN,
    TMP_SUFFIX,
    LakeError,
    LakeWriteResult,
    _duckdb_part_number,
    _first_value,
)
from quantilica.analytics.lake_parquet import parquet_options, plain_table
from quantilica.analytics.lake_particoes import (
    _duckdb_legacy_clashes,
    _duckdb_resolve_partitions,
    _fold,
    _PartitionClash,
    _polars_resolve_partitions,
    _renamed_field,
    _renamed_footer,
    _renamed_record,
)
from quantilica.analytics.lake_rodape import (
    _check_period_members,
    _check_period_partitions,
    _check_typed_mix,
    _footer,
    _members,
    _normalize_period,
    _outputs_field,
    _period_field,
    _period_footer,
    _replaced_shape_differs,
    _typed_entry_fields,
    _typed_footer,
    member_matches,
)
from quantilica.analytics.lake_scratch import _scratch_dir, dataset_lock
from quantilica.analytics.schema import DataContract

logger = logging.getLogger("quantilica.analytics.lake")


@dataclass(frozen=True, slots=True)
class _ParamsDuck:
    """What ``write_duckdb`` asked of one conversion, fixed before the query."""

    origin: Path
    target: Path
    key: str
    digest: str
    staging: Path
    partitions: dict[str, Any]
    partition_keys: set[str]
    header: bool
    names: tuple[str, ...]
    rename: dict[str, str]
    required: tuple[str, ...]
    contract: DataContract | None
    converter: str
    decimal_comma: bool
    origin_outputs: Collection[str] | None


@dataclass(frozen=True, slots=True)
class _ConsultaDuck:
    """The query that reads the CSV, and what building it found out."""

    query: str
    cast_nulls: dict[str, int]
    cast_report: dict[str, Any]
    missing: list[str]
    clashes: list[_PartitionClash]


def _entrada_duck(
    src: Path, scratch: Path, members: str | None, encoding: str
) -> tuple[list[Path], str]:
    """Text files to read, and the encoding to read them with."""
    if members:
        files = _materialize(src, scratch / "raw", members)
    else:
        files = _materialize(src, scratch / "raw")
    if encoding.lower() in _LATIN1 and any(map(_has_c1_bytes, files)):
        files = _latin1_to_utf8(files, scratch / "utf8")
        encoding = "utf-8"
    return files, encoding


def _consulta_duck(
    escritor: _EstadoDoEscritor, conn: Any, read: str, p: _ParamsDuck
) -> _ConsultaDuck:
    if p.contract is not None and p.contract.conformado:
        (
            select,
            cast_nulls,
            cast_report,
            missing,
            clashes,
        ) = escritor._typed_select(
            conn,
            read,
            p.header,
            p.names,
            p.contract,
            p.partitions,
            p.partition_keys,
            p.key,
        )
        return _ConsultaDuck(select, cast_nulls, cast_report, missing, clashes)
    return _consulta_duck_livre(escritor, conn, read, p)


def _consulta_duck_livre(
    escritor: _EstadoDoEscritor, conn: Any, read: str, p: _ParamsDuck
) -> _ConsultaDuck:
    """The query of an untyped CSV (or one with a Python contract)."""
    clashes: list[_PartitionClash] = []
    columns = escritor._columns(conn, read, p.header, p.names, p.rename, p.required)
    if p.partition_keys:
        columns, clashes = _duckdb_resolve_partitions(
            conn,
            read,
            columns,
            p.partitions,
            escritor._partition_types(p.partitions),
            label=p.key,
        )
    if not columns:
        raise LakeError(
            "No payload columns left to write after dropping "
            f"partition keys {p.partition_keys}"
        )
    select = escritor._select_list(
        columns,
        p.contract,
        partition_keys=p.partition_keys,
        decimal_comma=p.decimal_comma,
    )
    cast_nulls: dict[str, int] = {}
    if p.contract is not None:
        cast_nulls = escritor._count_cast_nulls(
            conn,
            read,
            columns,
            p.contract,
            partition_keys=p.partition_keys,
            decimal_comma=p.decimal_comma,
        )
    return _ConsultaDuck(f"SELECT {select} FROM {read}", cast_nulls, {}, [], clashes)


def _opcoes_duck(
    escritor: _EstadoDoEscritor, p: _ParamsDuck, consulta: _ConsultaDuck
) -> str:
    """Options of the ``COPY``: Parquet encoding and the footer's ``KV_METADATA``."""
    meta = escritor._metadata(
        p.key, p.origin, p.digest, p.contract, p.converter, p.origin_outputs
    )
    if consulta.cast_nulls:
        meta[META_CAST_NULLS] = json.dumps(consulta.cast_nulls, sort_keys=True)
    if consulta.cast_report:
        meta[META_CAST_REPORT] = json.dumps(consulta.cast_report, sort_keys=True)
    if consulta.missing:
        meta[META_MISSING_COLUMNS] = json.dumps(consulta.missing)
    if renamed := _renamed_footer([_renamed_record(consulta.clashes)]):
        meta[META_PARTITION_RENAMED] = renamed
    kv = ", ".join(f"{_lit(k)}: {_lit(v)}" for k, v in meta.items())
    return f"{parquet_options().duckdb()}, KV_METADATA {{{kv}}}"


def _copiar_arquivo_unico(
    escritor: _EstadoDoEscritor, conn: Any, p: _ParamsDuck, query: str, options: str
) -> tuple[Any, list[Path]]:
    """``COPY`` the query into one Parquet and publish it."""
    tmp_out = p.staging / f"{p.key}.parquet{TMP_SUFFIX}"
    try:
        rows = _first_value(
            conn.execute(f"COPY ({query}) TO {_lit(str(tmp_out))} ({options})")
        )
        outputs = escritor._publish(p.target, p.key, [tmp_out])
    except BaseException:
        tmp_out.unlink(missing_ok=True)
        raise
    return rows, outputs


def _copiar_em_partes(
    escritor: _EstadoDoEscritor, conn: Any, p: _ParamsDuck, query: str, options: str
) -> tuple[Any, list[Path]]:
    """``COPY`` the query into parts of ``max_part_bytes`` and publish them."""
    with tempfile.TemporaryDirectory() as duck_tmp:
        out_dir = Path(duck_tmp) / "parts"
        rows = _first_value(
            conn.execute(
                f"COPY ({query}) TO {_lit(str(out_dir))} "
                f"({options}, FILE_SIZE_BYTES {escritor.max_part_bytes})"
            )
        )
        raw_parts = sorted(out_dir.glob("*.parquet"), key=_duckdb_part_number)
        staged = []
        for idx, raw_part in enumerate(raw_parts, 1):
            part_tmp = p.staging / f"{p.key}-{idx:03d}.parquet{TMP_SUFFIX}"
            shutil.move(str(raw_part), str(part_tmp))
            staged.append(part_tmp)
        if not staged:  # empty input: still publish one (empty) file
            tmp_out = p.staging / f"{p.key}.parquet{TMP_SUFFIX}"
            conn.execute(f"COPY ({query}) TO {_lit(str(tmp_out))} ({options})")
            staged = [tmp_out]
        outputs = escritor._publish(p.target, p.key, staged)
    return rows, outputs


class _EscritaDuckdbMixin(_EstadoDoEscritor):
    """``write_duckdb``, ``write_member`` and their conversion."""

    def write_duckdb(
        self,
        src: Path,
        *,
        partitions: dict[str, Any] | None = None,
        file_key_name: str | None = None,
        src_origin: Path | None = None,
        separator: str = ";",
        encoding: str = "utf-8",
        header: bool = True,
        names: tuple[str, ...] = (),
        rename: dict[str, str] | None = None,
        required: tuple[str, ...] = (),
        contract: DataContract | None = None,
        converter: str = "quantilica-analytics",
        quote: str | None = None,
        escape: str | None = None,
        parallel: bool = True,
        skip: int = 0,
        decimal_comma: bool = True,
        members: str | None = None,
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult:
        """Convert a CSV/TXT (or the members of a ZIP/7z) with DuckDB, streaming.

        ``origin_outputs`` declares every output the raw file produces in the
        dataset (see :meth:`origin_complete`); it must include this one.

        ``members`` (a case-insensitive glob) picks which text members of a
        ZIP/7z are read; a ``.gz`` is decompressed first.

        Columns are read as text, named from the header (normalized, then
        ``rename``) or from ``names`` when ``header`` is false. ``quote`` and
        ``escape`` fix DuckDB's CSV dialect; ``None`` keeps its auto-detection.
        Unless both are given, ``sniff_csv`` is asked first, with the options of
        the read, and a detected ``'`` as quote or escape (a file quoted with
        ``"`` whose only quoted fields hold an apostrophe, over 2,046 rows)
        raises :class:`LakeError` before anything is written, because the read
        would drop the apostrophe silently: declare ``quote='"', escape='"'``.
        Not guarded: a first quoted field only after the sniffer's sample (about
        20-25 thousand rows) is read as unquoted and a ``"A;B"`` splits in two
        columns; declare ``quote`` for such a file.
        ``parallel=False`` reads with a single thread, which DuckDB requires for
        quoted fields spanning lines. Latin-1 input with C1 bytes (0x80-0x9F),
        which DuckDB's decoder rejects, is first transcoded to UTF-8.
        ``QUANTILICA_LAKE_SCRATCH`` moves the archive extraction, DuckDB's
        temporary files and the staged Parquet to another directory (a faster
        disk, say); only the finished file is moved into the lake. ``required``
        columns missing from the header raise :class:`LakeError` before
        anything is written, which rejects an HTML error page saved as CSV.
        Columns typed by ``contract`` go through ``TRY_CAST``; the failures
        are counted in ``quantilica.cast_nulls`` (one extra pass over the
        input).

        With a typed contract, a reserved column of the file (``geom_wkb``,
        ``bbox_*``, ``geom_status``, ``_origem``; any case) goes through under its
        reserved name: ``bbox_*`` is read as ``float64`` (failures count like any
        column), text stays text and a ``geom_wkb`` from a CSV is an error (a WKB
        cannot be text).

        A *typed* contract (:meth:`DataContract.from_toml`) does much more: the
        header is matched to ``nome_na_fonte`` (case, accents, spaces and
        punctuation ignored), every column is cleaned of its sentinels and parsed
        by the rules of :mod:`quantilica.analytics.lake_tipos`, a column missing
        from the source is omitted from the Parquet and listed in
        ``quantilica.missing_columns``, an undeclared one is an error unless
        ``colunas_extras`` keeps it, and a column whose failures exceed
        ``max_invalid_frac`` raises :class:`LakeError` before anything is written.
        The Parquet carries ``quantilica.schema_version`` and the contract's
        version. ``rename``, ``required`` and ``decimal_comma`` are not used then
        (the contract says it all).
        """
        src = Path(src)
        origin = Path(src_origin) if src_origin is not None else src
        rename = rename or {}
        partitions = dict(partitions or {})
        if not header and not names:
            raise ValueError("names is required when header is False.")
        digest = sha256_file(origin)
        key = file_key_name or file_key(origin)
        declared = self._declared(origin_outputs, partitions, key)
        with dataset_lock(self.dataset_dir):
            target = self._target(partitions)
            skipped = self._skip_if_current(
                target, key, origin, digest, contract, declared
            )
            if skipped:
                return skipped
            staging = self._staging_dir()
            try:
                result = self._duckdb_convert(
                    src,
                    target,
                    key,
                    digest,
                    staging,
                    origin=origin,
                    partitions=partitions,
                    separator=separator,
                    encoding=encoding,
                    header=header,
                    names=names,
                    rename=rename,
                    required=required,
                    contract=contract,
                    converter=converter,
                    quote=quote,
                    escape=escape,
                    parallel=parallel,
                    skip=skip,
                    decimal_comma=decimal_comma,
                    members=members,
                    origin_outputs=declared,
                )
            finally:
                self._cleanup_staging(staging)
            self._save_descriptor(partitions, contract, converter)
        logger.info("lake: %s -> %s (%d rows)", src.name, target, result.rows)
        return result

    def is_current_member(
        self,
        src: Path,
        *,
        group_key: str,
        partitions: dict[str, Any] | None = None,
        member_key: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        origin_outputs: Collection[str] | None = None,
        contract: DataContract | None = None,
    ) -> bool:
        """Whether ``src`` is already a member of the grouped file with its ``sha256``.

        The grouped counterpart of :meth:`is_current`. Always ``False`` with ``force``.

        ``member_key`` is the member's key when it is not ``file_key(src)`` (a
        ZIP member: ``composite_file_key(src, member)``). With
        ``contract_version``/``converter_version`` the member counts as current
        only if it was written with the same versions; a member written
        without versions (an older footer, or a caller that did not pass any)
        is then stale. Without them, versions are not compared. The same holds
        for ``origin_outputs`` (see :meth:`write_member`). A typed ``contract`` also
        requires the entry's ``schema_version``, contract id and contract SHA-256.
        """
        if self.force:
            return False
        src = Path(src)
        target = self._target(dict(partitions or {}))
        return member_matches(
            target / f"{group_key}.parquet",
            group_key,
            member_key or file_key(src),
            sha256_file(src),
            layout_version=self.descriptor.layout_version,
            contract_version=contract_version,
            converter_version=converter_version,
            origin_outputs=origin_outputs,
            min_converter_revision=self._min_revision,
            contract=contract,
        )

    def write_member(
        self,
        data: pl.DataFrame | pl.LazyFrame,
        src: Path,
        *,
        group_key: str,
        partitions: dict[str, Any] | None = None,
        member_columns: Mapping[str, str] | None = None,
        converter: str = "quantilica-analytics",
        member_key: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        origin_outputs: Collection[str] | None = None,
        contract: DataContract | None = None,
        period: str | date | None = None,
    ) -> LakeWriteResult:
        """Write ``src`` into the partition's grouped file ``<group_key>.parquet``.

        ``contract`` is a typed contract (:meth:`DataContract.from_toml`): the
        member's columns are renamed and cast to it before they are merged
        (``rename``/``colunas_extras`` as in :meth:`write_duckdb`); its version
        is the member's ``contract_version`` (unless given), the failures within
        the limit are listed in the member's ``cast_nulls`` and the file's
        footer carries ``quantilica.schema_version``. :meth:`write_group` does not
        take a contract: conform each member with
        :func:`quantilica.analytics.lake_tipos.conform_polars` and pass the typed
        frames.

        One Parquet per partition holds the rows of several raw files (the
        DATASUS publishes one file per state and month, most of them tiny).
        ``member_columns`` become literal columns (``{"uf": "sp"}``), every row
        gets the member's key in ``_origem`` (``member_key``, default
        ``file_key(src)``) and the rows are sorted by the member columns, so a
        filter on them skips row groups by their statistics. Writing a member
        replaces only its own rows; the footer's ``quantilica.members`` keeps
        the provenance of each one, and the versions when given. The merge runs
        in DuckDB, spilling to disk, under the dataset lock. The members are
        written in the order of their member columns and key; the sort of the
        merge is skipped when the new member goes before or after all the others
        (see :meth:`write_group`).

        This rewrites the whole group for each member. To write a group of many
        members, use :meth:`write_group`, which rewrites it once.

        ``origin_outputs`` lists every group (as :func:`output_id` names them:
        partition and group key) that ``src`` feeds, this one included; it is
        recorded as ``outputs`` in the member's entry, for
        :meth:`origin_complete`. A member whose entry lacks it, or has another
        list, is rewritten even if its digest is current.

        ``period`` (``"YYYY-MM"`` or a ``date``; see :class:`GroupMember`) is
        recorded in the member's entry, without a column, and the footer gets
        ``quantilica.member_period``. A member whose entry has another period (or
        none, when ``period`` is ``None``) is rewritten. With a ``period`` the
        entry also records the member's ``null_counts`` (the monthly profile needs
        them). Every member of the file has a period or none does: writing a
        member that would leave the file with a mix is a :class:`LakeError`.
        """
        src = Path(src)
        partitions = dict(partitions or {})
        member_columns = dict(member_columns or {})
        period_text = _normalize_period(period)
        if period_text is not None:
            _check_period_partitions(period_text, partitions)
            if ENTRY_PERIOD in member_columns:
                raise ValueError(
                    f"member column {ENTRY_PERIOD!r} clashes with the period field "
                    "of a quantilica.members entry"
                )
        key = member_key or file_key(src)
        digest = sha256_file(src)
        declared = self._declared(origin_outputs, partitions, group_key)
        if contract is not None:
            if not contract.conformado:
                raise ValueError(
                    "write_member takes a typed contract (DataContract.from_toml); "
                    "pass contract_version for a Python contract."
                )
            if contract_version is None:
                contract_version = contract.version
        with dataset_lock(self.dataset_dir):
            target = self._target(partitions)
            path = target / f"{group_key}.parquet"
            if not self.force and member_matches(
                path,
                group_key,
                key,
                digest,
                layout_version=self.descriptor.layout_version,
                contract_version=contract_version,
                converter_version=converter_version,
                origin_outputs=declared,
                min_converter_revision=self._min_revision,
                contract=contract,
                period=period_text,
                strict_period=True,
            ):
                return LakeWriteResult(src, [path], "skipped")
            staging = self._staging_dir()
            try:
                result = self._member_convert(
                    data,
                    src,
                    key,
                    digest,
                    path,
                    staging,
                    group_key=group_key,
                    partitions=partitions,
                    member_columns=member_columns,
                    converter=converter,
                    contract_version=contract_version,
                    converter_version=converter_version,
                    origin_outputs=declared,
                    contract=contract,
                    period=period_text,
                )
            finally:
                self._cleanup_staging(staging)
            self._save_descriptor(partitions, None, converter)
        logger.info("lake: %s -> %s (%d rows)", src.name, path, result.rows)
        return result

    def _member_convert(
        self,
        data: pl.DataFrame | pl.LazyFrame,
        src: Path,
        key: str,
        digest: str,
        path: Path,
        staging: Path,
        *,
        group_key: str,
        partitions: dict[str, Any],
        member_columns: dict[str, str],
        converter: str,
        contract_version: int | None = None,
        converter_version: str | None = None,
        origin_outputs: tuple[str, ...] | None = None,
        contract: DataContract | None = None,
        period: str | None = None,
    ) -> LakeWriteResult:
        frame = data.collect() if isinstance(data, pl.LazyFrame) else data
        # ``_origem`` is the engine's own column: one coming from the source (any
        # case) is refused, as :meth:`write_group` does, never dropped silently.
        _refuse_member_named(
            src,
            [c for c in frame.columns if _fold(c) == _fold(ORIGIN_COLUMN)],
            {ORIGIN_COLUMN},
        )
        typed: dict[str, Any] = {}
        if contract is not None:
            try:
                conformed = lake_tipos.conform_polars(
                    frame,
                    contract,
                    partition_keys={*self.descriptor.partition_keys, *partitions},
                )
            except lake_tipos.TiposError as exc:
                raise LakeError(str(exc)) from exc
            frame = cast(pl.DataFrame, conformed.data)
            typed.update(_typed_entry_fields(contract))
            if conformed.cast_nulls:
                typed["cast_nulls"] = conformed.cast_nulls
                typed["cast_report"] = conformed.cast_report
            if conformed.missing:
                typed["missing_columns"] = conformed.missing
        reserved = [*member_columns, ORIGIN_COLUMN]
        # A data column named exactly like a member column is dropped (the member
        # value wins); one that differs only in case is refused (see the function).
        _refuse_member_named(
            src, [c for c in frame.columns if c not in reserved], set(reserved)
        )
        resolved, clashes = _polars_resolve_partitions(
            frame,
            partitions,
            self._partition_types(partitions),
            reserved=reserved,
            label=key,
        )
        frame = cast(pl.DataFrame, resolved)
        frame = frame.drop([c for c in reserved if c in frame.columns])
        if not frame.columns:
            raise LakeError(f"{src.name}: no payload columns to write")
        frame = frame.with_columns(
            *(_member_literal(k, v) for k, v in member_columns.items()),
            pl.lit(key, dtype=pl.String).alias(ORIGIN_COLUMN),
        )
        members: dict[str, dict[str, Any]] = {}
        existing = None
        complete = True
        replaces = False  # the member is already in the file
        if path.exists():
            found = _members(path, group_key)
            if found is None:
                owner = _footer(path).get(META_FILE_KEY)
                raise LakeError(
                    f"{path.name} is not the grouped file {group_key!r} "
                    f"(file key {owner!r}); refusing to overwrite it"
                )
            members = found
            others = {k: e for k, e in found.items() if k != key}
            if _check_typed_mix(
                path, others, contract, self.force
            ) or _replaced_shape_differs(
                found.get(key) if not others else None, contract
            ):
                # forced, or the member replaces the only one of the file and has
                # another shape: this member alone, the file starts over
                members = {}
            else:
                existing = path
                # The members of the footer account for every row of the file:
                # only then can each be read back by its ``_origem`` (see below).
                complete = (
                    sum(int(e.get("rows", -1)) for e in members.values())
                    == pq.ParquetFile(path).metadata.num_rows
                )
                replaces = key in members
        members[key] = {
            "origin_file": src.name,
            "origin_sha256": digest,
            "rows": frame.height,
            "converted_at": datetime.now(UTC).isoformat(timespec="seconds"),
            **member_columns,
            **_version_fields(
                contract_version, converter_version, self.converter_revision
            ),
            **_outputs_field(origin_outputs),
            **_renamed_field(clashes),
            **_period_field(period),
            **typed,
            **(
                {
                    "null_counts": {
                        c: int(frame[c].null_count())
                        for c in frame.columns
                        if c not in reserved
                    }
                }
                if period is not None
                else {}
            ),
        }
        _check_period_members(
            members,
            f"{path.name}: write_member of {key!r}",
            "give every member a period (write_group does it in one call) or "
            "none, or start the file over with force",
        )
        meta = self._metadata(group_key, None, None, None, converter)
        meta.update(_typed_footer(members))
        meta.update(_period_footer(members))
        meta[META_MEMBERS] = json.dumps(members, sort_keys=True, ensure_ascii=False)
        meta[META_MEMBER_COLUMNS] = json.dumps(list(member_columns))
        if renamed := _renamed_footer(
            m.get(ENTRY_PARTITION_RENAMED, {}) for m in members.values()
        ):
            meta[META_PARTITION_RENAMED] = renamed
        order = ", ".join(_ident(c) for c in [*member_columns, ORIGIN_COLUMN])
        query = "SELECT * FROM novo"
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp_out = staging / f"{group_key}.parquet{TMP_SUFFIX}"
        scratch = _scratch_dir(staging)
        try:
            with self._duck(scratch) as conn:
                if existing is not None:
                    # A file written before the rule may hold ``Ano`` under
                    # ``ano=``: DuckDB would never show it, and
                    # ``UNION ALL BY NAME`` would keep it forever.
                    drop = _duckdb_legacy_clashes(
                        conn, [existing], self._partition_types(partitions)
                    )
                    if drop:
                        cols = [
                            c
                            for c in _describe(conn, _lit(str(existing)))
                            if c not in drop
                        ]
                        if not cols:
                            raise LakeError(
                                "No columns left in existing file after dropping "
                                f"colliding partition keys {sorted(drop)}"
                            )
                        keep = ", ".join(_ident(c) for c in cols)
                    else:
                        keep = "*"
                    query = (
                        f"SELECT {keep} FROM read_parquet({_lit(str(existing))}, "
                        "hive_partitioning=false) "
                        f"WHERE {_ident(ORIGIN_COLUMN)} <> {_lit(key)} "
                        f"UNION ALL BY NAME {query}"
                    )
                conn.register("novo", plain_table(frame.to_arrow()))
                copy_to = f"TO {_lit(str(tmp_out))} ({_kv_options(meta)})"
                sorted_query = f"{query} ORDER BY {order}"
                # The sort columns are constant in a member (its member columns and
                # ``_origem``): the members are written one after another, in
                # their order, and nothing is sorted (a sort of the whole file
                # needs memory in proportion to it).
                files = mine = None
                in_order = (
                    _ordered_members(
                        [*member_columns, ORIGIN_COLUMN], member_columns, members
                    )
                    if complete
                    else None
                )
                if in_order:
                    mine = scratch / f"member-{key}.parquet"
                    conn.execute(
                        f"COPY (SELECT * FROM novo) TO {_lit(str(mine))} "
                        "(FORMAT parquet, COMPRESSION snappy)"
                    )
                    # The file is read whole: a member that replaces one of its
                    # rows, or a legacy column to drop, takes the sort.
                    whole = None
                    if existing is not None and not replaces and keep == "*":
                        whole = [existing]
                    files = _ordered_files(in_order, {key: mine}, whole)
                try:
                    if files is None:
                        conn.execute(f"COPY ({sorted_query}) {copy_to}")
                    else:
                        conn.execute(
                            f"COPY ({_ordered_select(conn, query, files)}) {copy_to}"
                        )
                        if not _origin_runs_match(
                            tmp_out,
                            [
                                (k, int(members[k]["rows"]))
                                for k in in_order  # type: ignore[union-attr]
                                if int(members[k]["rows"])
                            ],
                        ):
                            # DuckDB did not keep the order of the files: sort.
                            logger.warning(
                                "lake: %s: the ordered write came out of order; "
                                "sorting it",
                                path.name,
                            )
                            conn.execute(f"COPY ({sorted_query}) {copy_to}")
                finally:
                    if mine is not None:
                        mine.unlink(missing_ok=True)
                rows = pq.ParquetFile(tmp_out).metadata.num_rows
                self._move(tmp_out, path)
        except BaseException:
            tmp_out.unlink(missing_ok=True)
            raise
        finally:
            if scratch != staging:
                shutil.rmtree(scratch, ignore_errors=True)
        return LakeWriteResult(src, [path], "converted", int(rows))

    # -- DuckDB engine --

    def _duckdb_convert(  # noqa: PLR0913
        self,
        src: Path,
        target: Path,
        key: str,
        digest: str,
        staging: Path,
        *,
        origin: Path | None = None,
        partitions: dict[str, Any],
        separator: str,
        encoding: str,
        header: bool,
        names: tuple[str, ...],
        rename: dict[str, str],
        required: tuple[str, ...],
        contract: DataContract | None,
        converter: str,
        quote: str | None = None,
        escape: str | None = None,
        parallel: bool = True,
        skip: int = 0,
        decimal_comma: bool = True,
        members: str | None = None,
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult:
        scratch = _scratch_dir(staging)
        try:
            files, encoding = _entrada_duck(src, scratch, members, encoding)
            wide = self._try_wide_csv_polars(
                files,
                origin or src,
                target,
                key,
                digest,
                staging,
                partitions=partitions,
                separator=separator,
                encoding=encoding,
                header=header,
                rename=rename,
                required=required,
                contract=contract,
                converter=converter,
                quote=quote,
                escape=escape,
                parallel=parallel,
                skip=skip,
                origin_outputs=origin_outputs,
            )
            if wide is not None:
                return wide
            with self._duck(scratch) as conn:
                _conferir_dialeto_csv(
                    conn,
                    files,
                    origem=origin or src,
                    separator=separator,
                    encoding=encoding,
                    header=header,
                    names=names,
                    quote=quote,
                    escape=escape,
                    parallel=parallel,
                    skip=skip,
                )
                read = _read_csv_sql(
                    files,
                    separator=separator,
                    encoding=encoding,
                    header=header,
                    names=names,
                    quote=quote,
                    escape=escape,
                    parallel=parallel,
                    skip=skip,
                )
                p = _ParamsDuck(
                    origin=origin or src,
                    target=target,
                    key=key,
                    digest=digest,
                    staging=staging,
                    partitions=partitions,
                    partition_keys=set(self.descriptor.partition_keys)
                    | set(partitions.keys()),
                    header=header,
                    names=names,
                    rename=rename,
                    required=required,
                    contract=contract,
                    converter=converter,
                    decimal_comma=decimal_comma,
                    origin_outputs=origin_outputs,
                )
                consulta = _consulta_duck(self, conn, read, p)
                options = _opcoes_duck(self, p, consulta)
                target.mkdir(parents=True, exist_ok=True)
                if self.max_part_bytes is None:
                    rows, outputs = _copiar_arquivo_unico(
                        self, conn, p, consulta.query, options
                    )
                else:
                    rows, outputs = _copiar_em_partes(
                        self, conn, p, consulta.query, options
                    )
        finally:
            if scratch != staging:
                shutil.rmtree(scratch, ignore_errors=True)
        return LakeWriteResult(
            origin or src, outputs, "converted", int(rows or 0), consulta.cast_nulls
        )
