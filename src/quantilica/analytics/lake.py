"""Writers, conformance checker and readers for the Hive-partitioned lake.

The layout contract lives in :mod:`quantilica.core.lake`; this module holds
the pieces that need heavy dependencies:

* :class:`LakeWriter` converts a raw file into ``<file_key>[-NNN].parquet``
  inside its Hive partition, with two engines: DuckDB (streaming CSV/TXT,
  ZIP and 7z, any encoding) and Polars (DataFrame/LazyFrame).
  With a typed column contract (:meth:`DataContract.from_toml`) both engines write
  the same typed Parquet (:mod:`quantilica.analytics.lake_tipos`), through the
  single set of Parquet options of :mod:`quantilica.analytics.lake_parquet`.
* :func:`check_dataset` verifies a dataset against the contract, including
  that DuckDB, Polars and PyArrow read the same rows and partition types.
* :func:`scan_dataset` and :func:`duckdb_view_sql` read a dataset back.
"""

# ruff: noqa: F401
from __future__ import annotations

import atexit
import codecs
import contextlib
import errno
import fnmatch
import gzip
import json
import logging
import math
import os
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import zipfile
from collections.abc import (
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import AbstractContextManager, ExitStack
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path, PurePosixPath
from typing import Any, Literal, cast

import polars as pl
import pyarrow as pa
import pyarrow.dataset as pa_ds
import pyarrow.parquet as pq
from quantilica.core.lake import (
    DESCRIPTOR_FILENAME,
    HIVE_DEFAULT_PARTITION,
    LAYOUT_VERSION,
    DatasetDescriptor,
    file_key,
    partition_dir,
    partition_types_for,
)
from quantilica.core.lake import dataset_lock as _core_dataset_lock
from quantilica.core.manifests import read_manifest_sidecar, trusted_sha256

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake_arquivos import (
    _C1_BYTES,
    _ENCODING_ERROR_HINTS,
    _LATIN1,
    _NON_DATA_NAME,
    _SEPARATOR_CANDIDATES,
    NON_DATA_SUFFIXES,
    TEXT_SUFFIXES,
    _data_member_names,
    _detect_encoding,
    _find_skip_until,
    _has_c1_bytes,
    _is_encoding_error,
    _latin1_to_utf8,
    _materialize,
    _polars_csv_encoding,
    _py_codec,
    _read_csv_header,
    _read_csv_sql,
    _sample_bytes,
    _select_member_names,
    _sniff_separator,
    _transcode_skip_header_latin1,
    detect_encoding,
    find_skip_until,
)
from quantilica.analytics.lake_duckdb import (
    _MEMORY_RE,
    DUCKDB_MEMORY_ENV,
    DUCKDB_THREADS_ENV,
    _connect,
    _describe,
    _duckdb_type,
    _DuckSession,
    _ident,
    _kv_options,
    _lit,
    _normalize_name,
    _try_cast,
    _unique_names,
    duckdb_env_settings,
)
from quantilica.analytics.lake_escrita_duckdb import (
    _EscritaDuckdbMixin,
)
from quantilica.analytics.lake_escrita_polars import (
    _WIDE_CSV_BLOCK_BYTES,
    _WIDE_CSV_COLUMNS,
    _WIDE_ROW_GROUP_ROWS,
    _EscritaPolarsMixin,
)
from quantilica.analytics.lake_fs import (
    _CROSS_VOLUME_ERRNOS,
    _copy_to,
    _durable_replace,
    _existing_ancestor,
    _rewrite_parquet_metadata,
    _rmdir_if_empty_tmp,
    _same_volume,
    sha256_file,
)
from quantilica.analytics.lake_grupo import (
    _GrupoMixin,
)
from quantilica.analytics.lake_grupo_apoio import (
    _INTEGER_ORDER,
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
from quantilica.analytics.lake_leitura import (
    _POLARS_MAX_COUNT,
    _check_descriptor,
    _check_footers,
    _check_layout,
    _check_readers,
    _check_readers_in,
    _colliding_files,
    _dataset_files,
    _hidden_columns,
    _list_origin_dir,
    check_dataset,
    duckdb_view_sql,
    scan_dataset,
)
from quantilica.analytics.lake_manutencao import (
    compact_members,
)
from quantilica.analytics.lake_modelo import (
    _DADO_SUFFIX,
    _DATE_IN_NAME,
    _DUCKDB_PART_FILE,
    _PART_NAME,
    _PARTITION_DIR,
    _PARTITION_TYPES,
    ENTRY_FIELDS,
    ENTRY_PARTITION_RENAMED,
    ENTRY_PERIOD,
    IF_CONVERTER_OLDER_ENV,
    MEMBER_PERIOD_VERSION,
    META_CAST_NULLS,
    META_CAST_REPORT,
    META_CONTRACT_ID,
    META_CONTRACT_SHA256,
    META_CONTRACT_VERSION,
    META_CONVERTED_AT,
    META_CONVERTER_REVISION,
    META_FILE_KEY,
    META_LAYOUT,
    META_MEMBER_COLUMNS,
    META_MEMBER_PERIOD,
    META_MEMBERS,
    META_MISSING_COLUMNS,
    META_ORIGIN_OUTPUTS,
    META_ORIGIN_SHA,
    META_PARTITION_RENAMED,
    META_SCHEMA_VERSION,
    ORIGIN_COLUMN,
    REQUIRED_METADATA,
    SCHEMA_VERSION,
    TMP_DIRNAME,
    TMP_SUFFIX,
    DuckSource,
    GroupMember,
    GroupWriteResult,
    LakeError,
    LakeWriteResult,
    MemberData,
    PrunedOutput,
    __version__,
    _declared_types,
    _duckdb_part_number,
    _env_flag,
    _first_value,
    _GroupPlan,
    _GroupState,
    _partition_type,
)
from quantilica.analytics.lake_nomes import RESERVADOS
from quantilica.analytics.lake_origens import (
    _ORIGIN_RACY_NS,
    _DirListing,
    _OrigensMixin,
)
from quantilica.analytics.lake_parquet import (
    parquet_options,
    plain_schema,
    plain_table,
    write_polars_parquet,
)
from quantilica.analytics.lake_particoes import (
    _DUCK_INTEGERS,
    _arrow_batch_resolve_partitions,
    _as_float,
    _collect_streaming,
    _dado_name,
    _duck_mismatch,
    _duckdb_legacy_clashes,
    _duckdb_resolve_partitions,
    _fold,
    _log_clashes,
    _partition_clashes,
    _partition_kind,
    _partition_text,
    _PartitionClash,
    _plan_clashes,
    _polars_mismatch,
    _polars_resolve_partitions,
    _renamed_field,
    _renamed_footer,
    _renamed_record,
    _renamed_targets,
    _sql_double,
)
from quantilica.analytics.lake_ponte import instalar as _instalar
from quantilica.analytics.lake_publicacao import (
    _PublicacaoMixin,
)
from quantilica.analytics.lake_rodape import (
    _PERIOD_TEXT,
    _check_period_members,
    _check_period_partitions,
    _check_typed_entries,
    _check_typed_mix,
    _entry_is_current,
    _footer,
    _has_member_without_origin,
    _is_complete_set,
    _member_contract_version,
    _members,
    _normalize_outputs,
    _normalize_period,
    _OriginRecord,
    _outputs_field,
    _parse_outputs,
    _part_files,
    _part_pattern,
    _period_field,
    _period_footer,
    _replaced_shape_differs,
    _revision_of,
    _typed_entry_fields,
    _typed_footer,
    _typed_meta_ok,
    footer_from_metadata,
    member_matches,
    origin_matches,
    output_id,
)
from quantilica.analytics.lake_scratch import (
    _LOCKS_HELD,
    LAKE_SCRATCH_ENV,
    ORPHAN_SECONDS,
    OWNER_FILE,
    STAGE_PREFIX,
    STALE_SECONDS,
    WORK_PREFIX,
    _is_stale,
    _make_scratch_dir,
    _pid_alive,
    _pid_alive_windows,
    _remove_stale_scratch,
    _scratch_dir,
    configure_scratch,
    dataset_lock,
)
from quantilica.analytics.schema import CODE_CLEANINGS, DataContract, Field
from quantilica.analytics.writer import manifest_to_metadata

logger = logging.getLogger("quantilica.analytics.lake")


# --- writer ------------------------------------------------------------------------


class LakeWriter(
    _PublicacaoMixin,
    _EscritaPolarsMixin,
    _EscritaDuckdbMixin,
    _GrupoMixin,
    _OrigensMixin,
):
    """Write raw files into one dataset of the lake.

    Every write is idempotent per ``file_key`` (same ``sha256``, layout version
    and contract version is skipped unless ``force``), holds the dataset lock,
    publishes with ``os.replace`` and keeps ``_dataset.json`` up to date.

    Publishing a multi-part output replaces the parts one at a time, highest
    number first, and only then deletes the leftovers of a previous, larger
    split. A crash in between leaves a set that :func:`origin_matches` rejects,
    so the next run reconverts. The lake is not transactional across files:
    a concurrent reader may briefly see old and new parts together.

    Args:
        dataset_dir: ``<lake>/<source_id>/<dataset_id>``.
        descriptor: Descriptor to maintain in ``_dataset.json``. The writer
            works on a copy. Empty ``partition_keys`` are adopted from the
            first write.
        force: Reconvert even when the origin is already in the lake.
        max_part_bytes: Split the output into ``-NNN`` parts of about this
            size. ``None`` writes a single file.
        converter_revision: A comparable revision of what the converter writes
            (a non-negative integer the converter raises when its output
            changes: a layout, a column rule). Recorded in every Parquet it
            writes (``quantilica.converter_revision``, or ``converter_revision``
            in a grouped member's entry); a file written without it counts as
            revision 0. ``None`` records nothing. It changes no decision by
            itself.
        if_converter_older: Opt-in. When true, a raw file whose output was
            recorded with a revision lower than ``converter_revision`` is
            reconverted even though its digest, layout and contract match: the
            skip tests (:meth:`is_current` and the other ``is_current_*``,
            :meth:`origin_recorded`, :meth:`origin_complete`, the writes) treat
            it as stale. A higher or equal recorded revision is current. Without
            ``converter_revision`` (or with 0) nothing can be older, so it does
            nothing. ``None`` (the default) reads the environment variable
            ``QUANTILICA_IF_CONVERTER_OLDER`` (``1``/``true``/``yes``/``on``),
            which is how ``lake build`` and a converter's
            ``convert --if-converter-older`` reach a writer the fetcher creates;
            ``False`` ignores the variable.
            With neither set the behavior is the same as before the option
            existed. The tag passed as ``converter=`` is compared, as before,
            only where a caller asks (:meth:`origin_complete`).
    """

    def __init__(
        self,
        dataset_dir: Path,
        descriptor: DatasetDescriptor,
        *,
        force: bool = False,
        max_part_bytes: int | None = None,
        converter_revision: int | None = None,
        if_converter_older: bool | None = None,
    ) -> None:
        if descriptor.partition_source != "file":
            raise NotImplementedError(
                "partition_source='rows' is not supported by LakeWriter yet."
            )
        if max_part_bytes is not None and max_part_bytes <= 0:
            raise ValueError("max_part_bytes must be positive.")
        if converter_revision is not None and (
            isinstance(converter_revision, bool)
            or not isinstance(converter_revision, int)
            or converter_revision < 0
        ):
            raise ValueError("converter_revision must be a non-negative integer.")
        self.dataset_dir = Path(dataset_dir)
        self.descriptor = replace(
            descriptor,
            partition_keys=list(descriptor.partition_keys),
            partition_types=dict(descriptor.partition_types),
        )
        self.force = force
        self.max_part_bytes = max_part_bytes
        self.converter_revision = converter_revision
        self.if_converter_older = (
            _env_flag(IF_CONVERTER_OLDER_ENV)
            if if_converter_older is None
            else if_converter_older
        )
        # Footer index (see ``_sync_origins``): what each Parquet's footer says,
        # keyed by path with the (size, mtime_ns) it was read at; the directory
        # listings that tell when to look again; and ``{origin name: {path:
        # record}}`` kept in step with both.
        self._origin_files: dict[
            str, tuple[tuple[int, int], list[tuple[str, _OriginRecord]]]
        ] = {}
        self._origin_dirs: dict[str, _DirListing] = {}
        self._origin_dirty: set[str] = set()
        # Directories that exist but could not be listed at the last sync.
        self._origin_unlisted: set[str] = set()
        self._origin_by_name: dict[str, dict[str, _OriginRecord]] = {}
        # The shared DuckDB connection of ``session()``, and how many ``with``
        # blocks hold it (they nest).
        self._duck_session: _DuckSession | None = None
        self._duck_depth = 0
        self._duck_guard = threading.Lock()
        configure_scratch()

    # -- public API --

    @contextlib.contextmanager
    def session(self) -> Iterator[LakeWriter]:
        """Share one DuckDB connection among the writes made inside the block.

        Every call that uses DuckDB (:meth:`write_group`, :meth:`write_member`,
        :meth:`write_duckdb`) opens a connection of its own, which costs 10 to
        35 ms: about 40% of the time of a small group, and a conversion with a
        hundred groups pays it a hundred times. Inside ``with writer.session():``
        the connection is opened once, at the first call, and closed when the
        block ends::

            with writer.session():
                for key, members in groups:
                    writer.write_group(key, members, partitions=...)

        Nothing else changes: each call still stages its Parquet, publishes it
        with a flush and a rename under the dataset lock, and sees DuckDB as if
        it were new (its own tables and views, the temporary directory and the
        environment limits ``QUANTILICA_DUCKDB_MEMORY`` and
        ``QUANTILICA_DUCKDB_THREADS`` read again on every call). A call that
        raises discards the connection and the next one opens another. Calls
        outside a ``session()`` keep opening one connection each. Blocks nest
        (the inner one reuses the outer connection), calls from several
        threads take turns, and a forked child does not use the parent's
        connection.

        The connection keeps DuckDB's buffer pool between calls, up to the
        memory limit, so end the session when the conversion ends instead of
        keeping it open while idle. A :class:`DuckSource` must not change DuckDB
        settings (``SET``) while a session is open: they would outlive the call.
        """
        with self._duck_guard:
            if self._duck_session is None:
                self._duck_session = _DuckSession()
            self._duck_depth += 1
            session = self._duck_session
        try:
            yield self
        finally:
            with self._duck_guard:
                self._duck_depth -= 1
                last = self._duck_depth == 0
                if last:
                    self._duck_session = None
            if last:
                session.close()

    @property
    def _min_revision(self) -> int | None:
        """The lowest recorded ``converter_revision`` that is still current:
        ``None`` unless ``if_converter_older`` is on and a revision above 0 is
        declared (nothing can be older than revision 0)."""
        if self.if_converter_older and self.converter_revision:
            return self.converter_revision
        return None

    def _duck(self, temp_dir: Path) -> AbstractContextManager[Any]:
        """A DuckDB connection for one call: the session's, or a new one.

        With a session open (in this process) the call gets a cursor of the
        shared connection; otherwise it opens a connection and closes it at the
        end, as before ``session()`` existed.
        """
        session = self._duck_session
        if session is not None and session.usable():
            return session.use(temp_dir)
        return self._own_connection(temp_dir)

    @staticmethod
    @contextlib.contextmanager
    def _own_connection(temp_dir: Path) -> Iterator[Any]:
        conn = _connect(temp_dir)
        try:
            yield conn
        finally:
            conn.close()


@dataclass
class ConvertResult:
    """Summary of a conversion run across one or more datasets."""

    converted: int = 0
    skipped: int = 0
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    """Things worth reporting that did not fail the run (a pruned output, say)."""


@dataclass(frozen=True)
class DatasetSpec:
    """How one raw dataset is read and converted to the lake."""

    dataset_id: str
    partition_keys: tuple[str, ...]
    partitions_from: Callable[[Path], dict[str, str | int | None]]
    reader: Literal["duckdb", "polars", "fixed_width", "parquet", "dbf"] = "duckdb"
    encoding: str | Literal["detect"] = "detect"
    separator: str = ";"
    header: bool = True
    decimal_comma: bool = True
    skip_until: str | None = None
    rename: Mapping[str, str] = field(default_factory=dict)
    required: tuple[str, ...] = ()
    members: str | None = None
    contract: DataContract | Callable[[], DataContract] | None = None
    """Column contract of the dataset, or a function that builds it.

    A :class:`DataContract` (Python or, typed, from :meth:`DataContract.from_toml`)
    goes to ``write_duckdb``/``write_polars`` as ``contract=``, with its
    semantics (header matched by ``nome_na_fonte``, ``colunas_extras``,
    ``conformado``, cast failures, footer ``quantilica.contract.*``). A function
    without arguments is called once per conversion run, so a fetcher can load
    its TOML lazily (``lambda: DataContract.from_toml(path)``). ``None`` keeps
    the untyped conversion.
    """
    normalize: Callable[[Path], Iterable[bytes]] | None = None
    fallback: bool = True
    """Tolerate a wrong guess about the file.

    With ``True`` (the default), a header that lacks ``separator`` but uses
    another one of ``; , tab |`` is read with that one, and a failed UTF-8
    guess (``encoding="detect"``) is retried as Latin-1; both log a warning.
    With ``False`` the spec is applied exactly as written.

    ``members`` is a case-insensitive glob choosing which text members of a
    ZIP/7z archive are read (all of them when ``None``).
    """
    parallel: bool = True
    """Read the CSV with DuckDB's parallel scanner (``reader="duckdb"`` only).

    ``False`` reads with a single thread, which DuckDB requires for quoted fields
    that span lines (a description with a line break, say); it is the same switch
    as :meth:`LakeWriter.write_duckdb`'s ``parallel``. Slower on large files.
    """

    def resolved_contract(self) -> DataContract | None:
        """The contract as an object: calls ``contract`` when it is a function."""
        c = self.contract
        if c is None or isinstance(c, DataContract):
            return c
        if not callable(c):
            raise LakeError(
                f"{self.dataset_id}: contract deve ser DataContract, função ou None"
            )
        built = c()
        if not isinstance(built, DataContract):
            raise LakeError(
                f"{self.dataset_id}: a função de contract devolveu "
                f"{type(built).__name__}, esperava DataContract"
            )
        return built

    @property
    def alias(self) -> str:
        """Short view name: dataset_id as a SQL-friendly identifier."""
        return self.dataset_id.replace("-", "_")

    @property
    def partition_types(self) -> dict[str, str]:
        """Partition types, as ``quantilica.core.lake.partition_types_for`` defines.

        ``ano`` is an integer; ``mes``, ``trimestre`` and every other key are
        ``varchar`` (the layout writes ``mes=01``, which an integer would drop).
        """
        return partition_types_for(self.partition_keys)


def _is_typed(contract: object) -> bool:
    return isinstance(contract, DataContract) and contract.conformado


ERROR_MAX_CHARS = 600


def _one_line(exc: BaseException, limit: int = ERROR_MAX_CHARS) -> str:
    """Every line of the message on one line, cut at ``limit`` characters."""
    message = str(exc).strip()
    text = " ".join(p for p in (ln.strip() for ln in message.splitlines()) if p)
    text = text or repr(exc)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _convert_spec_file(
    writer: LakeWriter,
    spec: DatasetSpec,
    path: Path,
    partitions: dict[str, Any],
    converter: str,
) -> LakeWriteResult:
    """Convert one raw file according to ``spec``.

    With ``spec.encoding == "detect"`` and ``spec.fallback``, a UTF-8 guess
    that fails to decode (the sniff only sees the first 64 KB) is retried as
    Latin-1.
    """
    if spec.contract is not None and not isinstance(spec.contract, DataContract):
        spec = replace(spec, contract=spec.resolved_contract())
    detect = spec.encoding == "detect"
    enc = _detect_encoding(path, spec.members) if detect else spec.encoding
    candidates = [enc]
    if detect and spec.fallback and enc.lower().startswith("utf"):
        candidates.append("latin-1")
    for i, candidate in enumerate(candidates):
        try:
            return _convert_spec_file_with(
                writer, spec, path, partitions, converter, candidate
            )
        except Exception as exc:
            if i + 1 < len(candidates) and _is_encoding_error(exc):
                logger.warning(
                    "lake: %s: decoding as %s failed (%s), retrying as %s",
                    path.name,
                    candidate,
                    str(exc).splitlines()[0] if str(exc) else exc,
                    candidates[i + 1],
                )
                continue
            raise
    raise AssertionError("unreachable")  # pragma: no cover


def _convert_spec_file_with(
    writer: LakeWriter,
    spec: DatasetSpec,
    path: Path,
    partitions: dict[str, Any],
    converter: str,
    enc: str,
) -> LakeWriteResult:
    # ``_convert_spec_file`` resolves a contract given as a function before this call.
    contract = cast("DataContract | None", spec.contract)
    suffix = path.suffix.lower()

    def write_eager(read: Callable[[], pl.DataFrame]) -> LakeWriteResult:
        # An unchanged file is skipped before the plan runs, so do not decode it.
        current = writer.is_current(path, partitions=partitions, contract=contract)
        return writer.write_polars(
            pl.DataFrame() if current else read(),
            path,
            partitions=partitions,
            contract=contract,
            converter=converter,
        )

    if spec.reader == "parquet" or suffix == ".parquet":
        return writer.write_polars(
            pl.scan_parquet(path),
            path,
            partitions=partitions,
            contract=contract,
            converter=converter,
        )

    if spec.reader == "dbf" or suffix in (".dbf", ".dbc"):
        from quantilica.analytics.dbf import read_dbc, read_dbf

        codec = None if spec.encoding == "detect" else _py_codec(spec.encoding)
        reader_fn = read_dbc if suffix == ".dbc" else read_dbf
        return write_eager(lambda: reader_fn(path, encoding=codec))

    if spec.reader == "polars":
        if suffix in (".xlsx", ".xls"):
            return write_eager(lambda: pl.read_excel(path))
        codec = _py_codec(enc)
        separator = spec.separator
        if spec.fallback:
            separator = _sniff_separator(path, codec, 0, separator)
        # A typed contract parses text: type inference would lose leading zeros
        # (``007``) and the sentinels before the contract sees them.
        as_text: dict[str, Any] = (
            {"infer_schema": False} if _is_typed(spec.contract) else {}
        )
        if codec in ("utf-8", "utf-8-sig"):
            return writer.write_polars(
                pl.scan_csv(
                    path,
                    separator=separator,
                    encoding="utf8",
                    has_header=spec.header,
                    **as_text,
                ),
                path,
                partitions=partitions,
                contract=contract,
                converter=converter,
            )
        # Polars' lazy CSV scan only decodes UTF-8; other codecs are read eagerly.
        return write_eager(
            lambda: pl.read_csv(
                path,
                separator=separator,
                encoding=codec,
                has_header=spec.header,
                **as_text,
            )
        )

    if spec.reader == "duckdb":
        skip = 0
        if spec.skip_until:
            skip = _find_skip_until(path, spec.skip_until, enc, spec.members)
        separator = spec.separator
        if spec.fallback:
            separator = _sniff_separator(path, enc, skip, separator, spec.members)
        return writer.write_duckdb(
            path,
            partitions=partitions,
            separator=separator,
            encoding=enc,
            header=spec.header,
            rename=dict(spec.rename),
            required=spec.required,
            contract=contract,
            converter=converter,
            skip=skip,
            decimal_comma=spec.decimal_comma,
            members=spec.members,
            parallel=spec.parallel,
        )

    if spec.reader == "fixed_width":
        from quantilica.analytics.fixed_width import (
            fixed_width_sql,
            layout_from_datasus,
        )

        # Look for a layout file next to the data, named after its file key.
        layout_file = path.parent / f"{file_key(path)}_layout.txt"
        if not layout_file.is_file():
            layout_file = path.parent / "layout.txt"
        if not layout_file.is_file():
            raise LakeError(f"Layout file not found for {path.name}")
        layout = layout_from_datasus(layout_file.read_text(encoding="latin-1"))

        def read_fixed() -> pl.DataFrame:
            import duckdb

            conn = duckdb.connect()
            try:
                sql = fixed_width_sql(str(path), layout, encoding=enc)
                # A relation's .pl() exists in every DuckDB; the connection's
                # was removed in 2.0.
                return conn.sql(sql).pl()
            finally:
                conn.close()

        return write_eager(read_fixed)

    raise LakeError(f"Unsupported reader: {spec.reader}")


def convert_with_specs(
    source_id: str,
    specs: Mapping[str, DatasetSpec],
    input_dir: Path | str,
    lake_dir: Path | str,
    *,
    datasets: list[str] | None = None,
    force: bool = False,
    converter: str = "quantilica-analytics",
    converter_revision: int | None = None,
    if_converter_older: bool | None = None,
) -> ConvertResult:
    """Convert raw files for specified datasets into Lake using DatasetSpecs.

    ``converter_revision`` and ``if_converter_older`` go to :class:`LakeWriter`:
    the revision is recorded in every output, and with the opt-in an output
    recorded with an older one is reconverted.
    """
    from quantilica.core.lake import select_current

    input_dir = Path(input_dir)
    lake_dir = Path(lake_dir)
    result = ConvertResult()
    if not input_dir.is_dir():
        result.errors.append(f"diretório '{input_dir}' não existe")
        return result

    specs_to_run: list[DatasetSpec] = []
    if datasets is not None:
        for name in datasets:
            spec = specs.get(name)
            if spec is None:
                result.errors.append(f"dataset desconhecido: {name}")
            elif spec not in specs_to_run:
                specs_to_run.append(spec)
    else:
        specs_to_run = list(specs.values())

    supported_suffixes = frozenset(
        {
            ".csv",
            ".txt",
            ".zip",
            ".7z",
            ".gz",
            ".parquet",
            ".xlsx",
            ".xls",
            ".json",
            ".dbf",
            ".dbc",
        }
    )

    def is_layout_file(p: Path) -> bool:
        return p.stem.lower().endswith("_layout") or p.name.lower() == "layout.txt"

    for spec in specs_to_run:
        try:  # a function is called once per dataset, not once per file
            spec = replace(spec, contract=spec.resolved_contract())
        except Exception as exc:
            result.errors.append(f"{spec.dataset_id}: contrato: {_one_line(exc)}")
            continue
        # Locate files for this spec
        candidate_dirs = [input_dir / spec.dataset_id]
        if spec.alias != spec.dataset_id:
            candidate_dirs.append(input_dir / spec.alias)

        target_dir = None
        for d in candidate_dirs:
            if d.is_dir():
                target_dir = d
                break

        if target_dir is not None:
            raw_files = [
                p
                for p in target_dir.rglob("*")
                if p.is_file()
                and p.suffix.lower() in supported_suffixes
                and not p.name.endswith(".manifest.json")
                and not p.name.endswith(".tmp")
                and not p.name.startswith(".")
                and not (spec.reader == "fixed_width" and is_layout_file(p))
            ]
        else:
            # Compare lexically, never through ``resolve()``: the input may be a
            # view of links into a mount, and resolving a link leaves the view
            # (the file would then look like it belongs to no other dataset).
            other_dataset_dirs = {
                Path(os.path.abspath(input_dir / s.dataset_id))
                for s in specs.values()
                if s.dataset_id != spec.dataset_id
                and (input_dir / s.dataset_id).is_dir()
            }
            raw_files = [
                p
                for p in input_dir.rglob("*")
                if p.is_file()
                and p.suffix.lower() in supported_suffixes
                and not p.name.endswith(".manifest.json")
                and not p.name.endswith(".tmp")
                and not p.name.startswith(".")
                and not (spec.reader == "fixed_width" and is_layout_file(p))
                and not any(
                    Path(os.path.abspath(p)).is_relative_to(d)
                    for d in other_dataset_dirs
                )
            ]

        if not raw_files:
            continue

        # select_current has constrained TypeVar (str, PurePath): it returns PurePath.
        selected_files = cast("list[Path]", select_current(raw_files))

        descriptor = DatasetDescriptor(
            source_id=source_id,
            dataset_id=spec.dataset_id,
            alias=spec.alias,
            partition_keys=list(spec.partition_keys),
            partition_types=spec.partition_types,
            schema_version=SCHEMA_VERSION if _is_typed(spec.contract) else None,
        )
        writer = LakeWriter(
            lake_dir / source_id / spec.dataset_id,
            descriptor,
            force=force,
            converter_revision=converter_revision,
            if_converter_older=if_converter_older,
        )

        ok_files = 0
        # One DuckDB connection for every file of the dataset.
        with writer.session():
            for path in selected_files:
                try:
                    partitions = spec.partitions_from(path)
                except Exception as exc:
                    result.errors.append(f"{path.name}: {_one_line(exc)}")
                    continue

                try:
                    written = _convert_spec_file(
                        writer, spec, path, partitions, converter
                    )

                    if written.status == "skipped":
                        result.skipped += 1
                    else:
                        result.converted += 1
                    ok_files += 1
                except Exception as exc:
                    result.errors.append(f"{path.name}: {_one_line(exc)}")

        # A dataset typed by contract carries ``schema_version`` in ``_dataset.json``,
        # also when every file was skipped (an output written before the stamp).
        if ok_files and _is_typed(spec.contract):
            _stamp_schema_version(writer.dataset_dir)

    return result


def _stamp_schema_version(dataset_dir: Path) -> None:
    try:
        descriptor = DatasetDescriptor.load(dataset_dir)
    except (OSError, ValueError):
        return
    if descriptor.schema_version != SCHEMA_VERSION:
        descriptor.schema_version = SCHEMA_VERSION
        descriptor.save(dataset_dir)


class SpecLakeConverter:
    """Standard LakeConverter backed by declarative DatasetSpec table."""

    def __init__(
        self,
        source_id: str,
        specs: Mapping[str, DatasetSpec],
        *,
        version: str = "0.0.0",
        revision: int | None = None,
    ) -> None:
        self.source_id = source_id
        self.specs = dict(specs)
        self.version = version
        self.revision = revision

    def datasets(self) -> list[str]:
        """Dataset ids this converter writes to the lake."""
        return list(self.specs)

    def convert(
        self,
        input_dir: Path | str,
        lake_dir: Path | str,
        *,
        datasets: list[str] | None = None,
        force: bool = False,
        if_converter_older: bool | None = None,
    ) -> ConvertResult:
        """Convert raw files into the lake according to specs.

        With ``revision`` (the constructor's) and ``if_converter_older``, a file
        whose output was written by an older revision is reconverted.
        """
        return convert_with_specs(
            self.source_id,
            self.specs,
            Path(input_dir),
            Path(lake_dir),
            datasets=datasets,
            force=force,
            converter=f"{self.source_id}-fetcher {self.version}",
            converter_revision=self.revision,
            if_converter_older=if_converter_older,
        )


del (
    _PublicacaoMixin,
    _EscritaPolarsMixin,
    _EscritaDuckdbMixin,
    _GrupoMixin,
    _OrigensMixin,
)
_instalar(__name__)
del _instalar
