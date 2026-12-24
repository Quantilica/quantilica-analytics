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


# A directory whose modification time is newer than this when it is listed may
# still change within the same clock tick (or the file system's coarser
# resolution: 1-2 s on some), so it is listed again until it ages past it.
_ORIGIN_RACY_NS = 3_000_000_000


@dataclass
class _DirListing:
    """One dataset directory as ``LakeWriter._sync_origins`` last listed it."""

    mtime_ns: int
    trusted: bool  # old enough that an unchanged mtime means unchanged content
    subdirs: tuple[str, ...]
    files: dict[str, tuple[int, int]]  # Parquet path -> (size, mtime_ns)


# --- writer ------------------------------------------------------------------------


class LakeWriter(
    _PublicacaoMixin, _EscritaPolarsMixin, _EscritaDuckdbMixin, _GrupoMixin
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

    def is_current(
        self,
        src: Path,
        *,
        partitions: dict[str, Any] | None = None,
        file_key_name: str | None = None,
        src_origin: Path | None = None,
        contract: DataContract | None = None,
        origin_outputs: Collection[str] | None = None,
    ) -> bool:
        """Whether ``src`` is already in the lake with its current ``sha256``.

        The same test the writers run before writing, exposed so a converter
        can skip an expensive read (a DBC decode, say) for a file that would be
        skipped anyway. Always ``False`` with ``force``. ``origin_outputs`` as
        in :meth:`write_polars`.
        """
        if self.force:
            return False
        src = Path(src)
        origin = Path(src_origin) if src_origin is not None else src
        target = self._target(dict(partitions or {}))
        key = file_key_name or file_key(origin)
        skipped = self._skip_if_current(
            target, key, origin, sha256_file(origin), contract, origin_outputs
        )
        return skipped is not None

    def origin_recorded(
        self,
        raw: Path,
        *,
        member: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        expected: Collection[str] | None = None,
        digest: str | None = None,
    ) -> bool:
        """Whether ``raw`` is already in the lake, whatever partition it went to.

        The partition-free counterpart of :meth:`is_current`, for a converter
        that only learns the partition after reading the data (an ``ano`` column,
        say) and so cannot call :meth:`is_current` before reading. It looks at
        the footers of every Parquet of the dataset, never at their columns: the
        footers are read once per writer (lazily, and again after this writer
        writes, replaces or removes something, or after the dataset's files
        change under it), so asking for many raw files costs one pass over the
        footers, not one per call.

        True only when:

        * at least one Parquet cites ``member or raw.name`` as its origin file
          (``quantilica.origin_file`` of a file written per raw file, or
          ``origin_file`` of a ``quantilica.members`` entry of a grouped file);
        * **every** Parquet that cites it records the digest of ``raw``
          (:func:`sha256_file`, the sidecar's when it is trusted, so the raw file
          is not read) and this writer's layout version. A raw file that produced
          one Parquet per year is therefore current only when all the years are
          in the lake with that digest; a changed raw file, even one that only
          adds a year, is not current;
        * for files written per raw file, the parts of each file key in a
          partition folder form one complete set (a lone ``<key>.parquet`` or
          ``-001..-N`` without gaps) written in a single run, and every part
          records the same contract version as ``contract_version`` (``None``
          when the file was written without a contract), as
          :func:`origin_matches` requires;
        * for grouped files, the entry's ``contract_version`` and
          ``converter_version`` equal the ones given, when given (an entry
          without a recorded version is stale for a caller that passes one), as
          :func:`member_matches` requires.

        ``member`` is the name the footers cite when it is not ``raw.name``.
        ``digest``, when the caller already has the digest of ``raw``, is used
        instead of computing it again, which on a slow mount would read the
        sidecar (or the file) once more per call. It must be
        ``sha256_file(raw)`` of this very raw file, not another file's or a
        stale value: it is compared as is with the one in the footers.
        ``expected``, when the converter knows from the path or name of the raw
        file which outputs it should have (:func:`output_id`), also requires a
        Parquet with each of those ids among the ones that cite it; see
        :meth:`origin_complete` for why that matters. Always ``False`` with
        ``force``, and for a dataset with no Parquet.

        .. warning::

           This only proves that the Parquets that exist are current, not that
           all the ones the raw file should produce exist: a conversion that
           stopped halfway (a kill, no space left, an error in one year) leaves
           a few of them, and the rest would never be tried again. For a raw
           file that produces several outputs (a ZIP of several members, one
           Parquet per year or per group) declare the outputs when writing
           (``origin_outputs``) and ask :meth:`origin_complete` instead.
        """
        records = self._current_records(
            Path(raw), member, contract_version, converter_version, None, digest
        )
        if records is None:
            return False
        if expected is not None:
            wanted = _normalize_outputs(expected, what="expected")
            present = {rec.output_id for rec in records}
            return all(output in present for output in wanted)
        return True

    def origin_complete(
        self,
        raw: Path,
        *,
        member: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        converter: str | None = None,
        expected: Collection[str] | None = None,
        digest: str | None = None,
    ) -> bool:
        """Whether ``raw`` is in the lake with **every** output it should have.

        :meth:`origin_recorded` plus the declaration of the outputs: a converter
        that knows the full list of outputs of a raw file before it writes the
        first one passes it as ``origin_outputs`` to every write of that file
        (:meth:`write_duckdb`, :meth:`write_polars`, :meth:`write_member`, or
        ``GroupMember.origin_outputs`` for :meth:`write_group`), and the list is
        recorded in each Parquet's footer (``quantilica.origin_outputs``, or
        ``outputs`` in the member's entry). A conversion interrupted midway
        leaves Parquets that name outputs which do not exist, and this method
        says ``False`` until they are all there.

        Only some of the Parquets that cite the raw file are looked at, the
        *candidates*; the others are leftovers and are ignored. A candidate

        * cites ``member or raw.name`` as its origin file;
        * records the current digest of ``raw`` (:func:`sha256_file`, the
          sidecar's when it is trusted, or ``digest`` when the caller passes it)
          and this writer's layout version;
        * passes the filters: for a file written per raw file, the contract
          version equals ``contract_version`` (``None`` for a file written
          without a contract) as :func:`origin_matches` requires; for a grouped
          file, the entry's ``contract_version`` and ``converter_version`` equal
          the ones given, when given, as :func:`member_matches` requires; and
          ``converter``, when given, equals the footer's ``quantilica.converter``
          (the exact tag the converter passes to the writer,
          ``"anp-fetcher 2.12.0"``, say). ``converter_version`` is compared only
          for grouped files; for a Parquet written per raw file it is not (use
          ``converter=`` to tell revisions apart), and for a grouped file the
          footer's ``quantilica.converter`` belongs to the last writer of the
          group, not of the member (use ``converter_version`` there);
        * carries a declaration of the outputs.

        True only when there is at least one candidate, all of them carry the
        same declaration, the parts of each file key in a partition folder form
        one complete set (a lone ``<key>.parquet`` or ``-001..-N`` without gaps,
        written in a single run), and every output in the declaration exists
        among the candidates (a Parquet with that :func:`output_id`). An output
        the declaration does not list is ignored.

        The completeness of a set is judged on the **folder**: once a key has a
        candidate, every file of that folder named like its output
        (``<key>.parquet``, ``<key>-NNN.parquet``) must be a candidate of the
        set. A part of the same key that is not (an old split a publish that
        died did not remove, with an old digest, another converter tag or no
        declaration; one whose footer cannot be read; one of another run) would
        duplicate rows, so the answer is ``False`` until a new write removes it.
        Only the file names are looked at, not their footers.

        Parquets that cite the raw file but are not candidates are leftovers of
        earlier runs and do not count, for or against, as long as they are not
        parts of a key that has candidates in the same folder: a key renamed
        after a layout revision, a file from before a collision fix, a year that
        disappeared from the raw file (they record an old digest, another
        converter tag, another version or no declaration). Without this the raw
        file would be reopened at every build for ever. What stays safe: a lake
        written before declarations existed has no candidate (``False``); a new
        conversion that stopped halfway leaves declared outputs missing
        (``False``, since the leftovers of the old digest do not stand in for
        them); a raw file whose digest changed and has nothing new written has
        no candidate (``False``).

        ``expected``, when given, is the outputs the converter knows from the
        path or name of this raw file that it should have (the year of
        ``raw/2021/dados.csv``, say), as :func:`output_id` names them. Only the
        candidates whose declaration includes all of them are considered (so
        every output in it exists too): those that cite the same file name for
        a raw file of another folder are not this raw file's.

        ``False`` with ``force``. The raw file is not read when its sidecar is
        trusted (:func:`sha256_file`) or when ``digest`` is given. If a
        directory of the dataset cannot be listed (an I/O error on a mount) the
        answer is ``False`` until it can: see :meth:`LakeWriter._sync_origins`.

        .. warning::

           Origins are looked up by file name (``quantilica.origin_file`` is
           the raw file's ``name``, not its path). Two raw files with the same
           name **and the same bytes** in different folders
           (``raw/2020/dados.csv`` and ``raw/2021/dados.csv``) are therefore the
           same origin here: with the outputs of only the first one in the lake,
           the answer for the second would be ``True`` and it would be skipped
           wrongly. When the converter has files like that, pass ``expected``
           with the outputs that file must have: the ones of the other folder
           are not among them, so the answer is ``False`` until its own are
           written. (Files with the same name and different bytes are told apart
           by the digest and are never wrongly ``True``; ``member`` only
           changes the name looked up, it does not tell the folders apart.)
           Without ``expected`` the converter has to keep names unique: once
           both folders are in the lake their declarations differ and the
           answer stays ``False`` for both (the file is reopened and its writes
           are skipped by :meth:`is_current`), which is safe but not fast.

        .. note::

           * A ZIP with several members that go to the same dataset (one
             :meth:`write_member` per member, say) must declare the **union**
             of the outputs of the whole ZIP in every write: ``origin_complete``
             asks about the raw file, and Parquets with different declarations
             make it ``False``.
           * A raw file that feeds two datasets needs its own
             ``origin_complete`` in the writer of each dataset: an answer
             about one says nothing about the other.

        Example (a ZIP that yields one Parquet per year)::

            years = years_in(zip_path)          # open it once, before writing
            outs = [output_id({"ano": y}, key) for y in years]
            if writer.origin_complete(zip_path, converter=tag):
                skipped += len(outs)
                continue
            for y in years:
                writer.write_polars(frame_of(y), zip_path,
                                    partitions={"ano": y}, file_key_name=key,
                                    converter=tag, origin_outputs=outs)
        """
        records = self._complete_candidates(
            Path(raw),
            member,
            contract_version,
            converter_version,
            converter,
            expected,
            digest,
        )
        if not records:
            return False
        declarations = {rec.outputs for rec in records}
        if len(declarations) != 1:
            return False
        declared = next(iter(declarations))
        if not declared:
            return False
        present = {rec.output_id for rec in records}
        return all(output in present for output in declared)

    def origin_outputs(
        self,
        raw: Path,
        *,
        member: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        converter: str | None = None,
        expected: Collection[str] | None = None,
        digest: str | None = None,
    ) -> list[str] | None:
        """The outputs declared for ``raw`` by the Parquets that cite it.

        The declaration (``origin_outputs`` of the writes, sorted) shared by
        the candidates of :meth:`origin_complete` (same filters, same
        ``digest``): the Parquets that cite ``member or raw.name`` with the
        current digest of ``raw`` and carry a declaration, and whose parts are
        complete; ``None`` when there are none or when they differ. Does not
        look at whether the declared outputs exist. It is how a converter counts
        what it skipped after :meth:`origin_complete` said ``True``, so pass it
        the arguments of that call.
        """
        records = self._complete_candidates(
            Path(raw),
            member,
            contract_version,
            converter_version,
            converter,
            expected,
            digest,
        )
        declarations = {rec.outputs for rec in records if rec.outputs}
        if len(declarations) != 1:
            return None
        return list(next(iter(declarations)))

    def prune_outputs(
        self,
        keep_origins: Collection[str],
        *,
        scope: Mapping[str, Any] | None = None,
        dry_run: bool = True,
        lock_timeout: float | None = None,
    ) -> list[PrunedOutput]:
        """Remove the Parquets of this dataset whose raw file is no longer wanted.

        The shared form of "an output that stopped existing": a fetcher that
        fully enumerated what a dataset should hold (the files of the current
        listing, the members of the current archive) passes that **full current
        set** as ``keep_origins`` (the names of the raw files, as
        ``quantilica.origin_file`` records them: ``raw.name``, or the ``member``
        given to :meth:`origin_complete`), and every Parquet of the dataset that
        cites only raw files outside it is removed. Whatever stays in the set,
        and every Parquet that cites no origin at all (one written without a
        raw file, one whose footer cannot be read), is kept.

        Contract:

        * **Never derive** ``keep_origins`` from which raw files exist on disk:
          the raw tree is an archive, and a raw file that is missing is not a
          reason to delete its output. The set comes from what the source
          currently publishes (or, for a layout change, from what the converter
          would write now). Pass it only for a dataset the caller enumerated
          completely; for a partial listing, narrow ``scope`` instead.
        * Only Parquets whose footer carries this writer's ``source_id`` and
          ``dataset_id`` are touched, and nothing outside the dataset folder
          (staging under ``.tmp`` is not looked at).
        * A grouped file (``quantilica.members``) goes only when **none** of
          its members is in the set and **every** member cites an origin; with
          some in the set, or with a member that cites no origin (nothing says
          it is unwanted), the file stays (a warning is logged for the first),
          since rewriting it is :meth:`write_group` with ``prune=True``.
        * A multi-part output (``-001..-N``) is selected whole: every part
          cites the same raw file.
        * The listing and the removals run under the dataset lock, so no write
          of another process falls in between. The lock is not reentrant across
          lock implementations: the one of :func:`dataset_lock` here is (a call
          inside ``with dataset_lock(dir):`` of this module is fine), but a
          caller that holds ``quantilica.core.lake.dataset_lock`` of the same
          folder would wait for itself for ever. Call this outside that block,
          or pass ``lock_timeout`` to get a :class:`LakeError` instead of the
          hang. Removing leaves the empty
          partition folders it created out too, never the dataset folder.
        * The footer index is read as for the other queries; a directory that
          cannot be listed raises :class:`LakeError` (an unknown dataset is not
          pruned).

        ``scope`` restricts the Parquets looked at to the partitions with
        these values (``{"ano": 2020}``; text comparison, so ``2020`` matches
        ``ano=2020``); ``None`` is the whole dataset. ``dry_run`` (the default)
        removes nothing and returns what would go. An empty ``keep_origins`` with
        ``dry_run=False`` raises ``ValueError``: it would empty the dataset,
        which is what a failed listing looks like. ``lock_timeout`` is the longest
        wait for the dataset lock, in seconds (``None``, the default, waits as long
        as another process holds it); past it, :class:`LakeError`.

        Returns one :class:`PrunedOutput` per selected Parquet, sorted by path.
        """
        keep = {str(name) for name in keep_origins}
        if not keep and not dry_run:
            raise ValueError(
                "keep_origins is empty: refusing to prune every output of the "
                "dataset (an empty listing is more likely a failure than a fact)."
            )
        wanted = None if scope is None else {str(k): str(v) for k, v in scope.items()}
        if not self.dataset_dir.is_dir():
            return []
        found: list[PrunedOutput] = []
        with dataset_lock(self.dataset_dir, timeout=lock_timeout):
            self._sync_origins()
            if self._origin_unlisted:
                raise LakeError(
                    f"{self.dataset_dir}: a directory cannot be listed "
                    f"({sorted(self._origin_unlisted)[0]}); nothing pruned"
                )
            for path_text in sorted(self._origin_files):
                path = Path(path_text)
                if wanted is not None and not self._in_scope(path, wanted):
                    continue
                names = sorted({name for name, _ in self._origin_files[path_text][1]})
                if not names:
                    continue
                outside = [n for n in names if n not in keep]
                if not outside:
                    continue
                if len(outside) != len(names):
                    logger.warning(
                        "lake: %s: only some of its members are still wanted "
                        "(%s); not pruned, rewrite the group instead",
                        path,
                        ", ".join(outside),
                    )
                    continue
                footer = _footer(path)
                if (
                    footer.get("quantilica.source_id") != self.descriptor.source_id
                    or footer.get("quantilica.dataset_id") != self.descriptor.dataset_id
                ):
                    continue
                if _has_member_without_origin(footer):
                    continue
                found.append(PrunedOutput(path, tuple(names)))
            if dry_run:
                return found
            done: list[PrunedOutput] = []
            for item in found:
                try:
                    item.path.unlink()
                except FileNotFoundError:
                    continue
                self._forget_origins(item.path.parent)
                self._rmdir_empty_partitions(item.path.parent)
                done.append(replace(item, removed=True))
            return done

    def _in_scope(self, path: Path, wanted: Mapping[str, str]) -> bool:
        """Whether ``path`` sits in partitions with every value of ``wanted``."""
        rel = path.parent.relative_to(self.dataset_dir)
        values = dict(part.split("=", 1) for part in rel.parts if "=" in part)
        return all(values.get(k) == v for k, v in wanted.items())

    def _rmdir_empty_partitions(self, directory: Path) -> None:
        """Remove ``directory`` and its parents while empty, up to the dataset."""
        while directory != self.dataset_dir and directory.is_relative_to(
            self.dataset_dir
        ):
            try:
                directory.rmdir()
            except OSError:
                break
            directory = directory.parent

    def _complete_candidates(
        self,
        raw: Path,
        member: str | None,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
        expected: Collection[str] | None,
        digest: str | None,
    ) -> list[_OriginRecord]:
        """:meth:`_declared_candidates` narrowed by ``expected``."""
        records = self._declared_candidates(
            raw, member, contract_version, converter_version, converter, digest
        )
        if expected is not None:
            wanted = set(_normalize_outputs(expected, what="expected"))
            records = [
                rec for rec in records if rec.outputs and wanted <= set(rec.outputs)
            ]
        return records

    def _declared_candidates(
        self,
        raw: Path,
        member: str | None,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
        digest: str | None,
    ) -> list[_OriginRecord]:
        """The candidates of :meth:`origin_complete`: the records that cite
        ``raw`` and are current and declared; the rest are ignored. Empty when
        the candidates do not form complete sets of parts."""
        if self.force:
            return []
        records = self._origin_records(member or raw.name)
        if not records:
            return []
        if digest is None:
            digest = sha256_file(raw)
        kept = [
            rec
            for rec in records
            if rec.outputs
            and self._record_is_current(
                rec, digest, contract_version, converter_version, converter
            )
        ]
        return kept if self._sets_are_complete(kept) else []

    def _record_is_current(
        self,
        rec: _OriginRecord,
        digest: str,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
    ) -> bool:
        """Whether one record has the digest, layout version and filters."""
        if rec.sha256 != digest or rec.layout != str(self.descriptor.layout_version):
            return False
        if converter is not None and rec.converter != converter:
            return False
        minimum = self._min_revision
        if minimum is not None and rec.converter_revision < minimum:
            return False
        if rec.entry is not None:
            return _entry_is_current(
                rec.entry,
                digest,
                contract_version=contract_version,
                converter_version=converter_version,
            )
        expected_contract = None if contract_version is None else str(contract_version)
        return rec.contract_version == expected_contract and rec.file_key is not None

    def _sets_are_complete(self, records: Sequence[_OriginRecord]) -> bool:
        """Whether the records of files written per raw file form, per file key
        and folder, one complete set of parts (grouped entries have none).

        The set is the folder's, not only the records': every file of the folder
        named like the key's output (``<key>.parquet``, ``<key>-NNN.parquet``)
        must be one of ``records``. A part of the same key that is not among
        them (an older split a publish that died did not remove, one that cites
        another digest, converter tag or no declaration, one whose footer cannot
        be read) is a duplicate of the rows in the folder, so the answer is
        ``False``. Leftovers of other keys, and of folders no record is in, do
        not matter. Only the listing already held is looked at, no footer.
        """
        sets: dict[tuple[Path, str], list[_OriginRecord]] = {}
        for rec in records:
            if rec.entry is None and rec.file_key is not None:
                sets.setdefault((rec.path.parent, rec.file_key), []).append(rec)
        for (directory, key), parts in sets.items():
            if not _is_complete_set(key, parts):
                return False
            listing = self._origin_dirs.get(os.fspath(directory))
            if listing is None:
                return False
            pattern = _part_pattern(key)
            mine = {os.fspath(rec.path) for rec in parts}
            for path in listing.files:
                if pattern.match(os.path.basename(path)) and path not in mine:
                    return False
        return True

    def _current_records(
        self,
        raw: Path,
        member: str | None,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
        digest: str | None = None,
    ) -> list[_OriginRecord] | None:
        """The records that cite ``raw`` when all of them are current, else ``None``."""
        if self.force:
            return None
        records = self._origin_records(member or raw.name)
        if not records:
            return None
        if digest is None:
            digest = sha256_file(raw)
        for rec in records:
            if not self._record_is_current(
                rec, digest, contract_version, converter_version, converter
            ):
                return None
        return records if self._sets_are_complete(records) else None

    def _origin_records(self, name: str) -> list[_OriginRecord]:
        """The records of the Parquets that cite ``name``, in path order.

        Empty (which every query reads as "not in the lake") while a directory
        of the dataset cannot be listed: see :meth:`_sync_origins`.
        """
        self._sync_origins()
        if self._origin_unlisted:
            return []
        found = self._origin_by_name.get(name)
        if not found:
            return []
        return [found[path] for path in sorted(found)]

    def _sync_origins(self) -> None:
        """Bring the footer index up to date with the dataset's directories.

        A Parquet's footer is read again only when its size or modification
        time changed. To know which files to look at, every call stats each
        *directory* of the dataset (the dataset folder and every partition
        folder, ``.tmp`` apart: a handful) and lists again only the ones whose
        modification time changed, since creating, renaming over or removing a
        child changes it. Files of an unchanged directory keep their stamp
        without being touched, so the cost of a query does not grow with the
        number of Parquets, and what another writer instance or process adds,
        replaces or removes is still seen. A listed directory is trusted only
        when its time is older than ``_ORIGIN_RACY_NS`` at the moment it was
        listed (a change in the same clock tick would not move it), and the
        directories this writer publishes into are always listed again.
        A Parquet replaced by one with the same size and the same modification
        time to the clock's resolution would go unnoticed: the lake publishes by
        renaming a file written a moment before, so its time is new.

        Limits: a file system that does not update a directory's modification
        time on rename (some network mounts) is not followed outside this
        writer's own writes; and a directory that holds many Parquets
        (a dataset without partitions) is listed, with one ``stat`` per file,
        each time it changes, which includes every write into it.

        A directory that exists but cannot be listed (``EIO``, ``ENOTCONN`` or
        a permission error on a mount) makes the whole dataset unknown, not
        only that folder: the Parquets in it could be the leftovers that make
        another answer wrong as much as the outputs that make it right. The
        queries (:meth:`origin_recorded`, :meth:`origin_complete`,
        :meth:`origin_outputs`) therefore answer ``False``/``None`` for every
        raw file until a later call lists the directory again (the conservative
        answer is to reopen the raw file; nothing is skipped on a guess). The
        error is not raised, because a query is a pure test and the converter
        can still write (a write into the unreadable folder fails on its own).
        A directory that vanished (``ENOENT``) is just gone.
        """
        started = time.time_ns()
        unlisted: set[str] = set()
        dirty, self._origin_dirty = self._origin_dirty, set()
        old = self._origin_dirs
        new: dict[str, _DirListing] = {}
        stack = [os.fspath(self.dataset_dir)]
        while stack:
            directory = stack.pop()
            try:
                mtime = os.stat(directory).st_mtime_ns
            except (FileNotFoundError, NotADirectoryError):
                continue
            except OSError:
                unlisted.add(directory)
                continue
            prev = old.get(directory)
            if (
                prev is not None
                and prev.trusted
                and prev.mtime_ns == mtime
                and directory not in dirty
            ):
                listing = prev
            else:
                try:
                    listed = _list_origin_dir(directory)
                except OSError:
                    unlisted.add(directory)
                    continue
                if listed is None:
                    continue
                subdirs, files = listed
                listing = _DirListing(
                    mtime, started - mtime > _ORIGIN_RACY_NS, subdirs, files
                )
                self._apply_listing(prev.files if prev is not None else {}, files)
            new[directory] = listing
            stack.extend(listing.subdirs)
        for directory, prev in old.items():
            if directory not in new:
                self._apply_listing(prev.files, {})
        self._origin_dirs = new
        self._origin_unlisted = unlisted

    def _apply_listing(
        self,
        before: Mapping[str, tuple[int, int]],
        after: Mapping[str, tuple[int, int]],
    ) -> None:
        """Update the footer index for one directory listed again."""
        for path in before.keys() - after.keys():
            self._drop_origin_file(path)
        for path, stamp in after.items():
            cached = self._origin_files.get(path)
            if cached is not None and cached[0] == stamp:
                continue
            self._drop_origin_file(path)
            pairs = self._read_origins(Path(path))
            self._origin_files[path] = (stamp, pairs)
            for name, record in pairs:
                self._origin_by_name.setdefault(name, {})[path] = record

    def _drop_origin_file(self, path: str) -> None:
        cached = self._origin_files.pop(path, None)
        if cached is None:
            return
        for name, _ in cached[1]:
            holders = self._origin_by_name.get(name)
            if holders is not None:
                holders.pop(path, None)
                if not holders:
                    del self._origin_by_name[name]

    def _read_origins(self, path: Path) -> list[tuple[str, _OriginRecord]]:
        """The ``(origin file name, record)`` pairs one Parquet footer holds."""
        try:
            meta = pq.read_metadata(path)
        except (OSError, pa.ArrowException):
            return []
        footer = footer_from_metadata(meta)
        directory = path.parent.relative_to(self.dataset_dir).as_posix()
        file_key_ = footer.get(META_FILE_KEY)
        output = None
        if file_key_:
            output = f"{directory}/{file_key_}" if directory != "." else file_key_
        common = {
            "path": path,
            "file_key": file_key_,
            "layout": footer.get(META_LAYOUT),
            "converted_at": footer.get(META_CONVERTED_AT),
            "output_id": output,
            "converter": footer.get("quantilica.converter"),
        }
        file_revision = _revision_of(footer.get(META_CONVERTER_REVISION))
        found: list[tuple[str, _OriginRecord]] = []
        if META_MEMBERS in footer:
            try:
                members = json.loads(footer[META_MEMBERS])
            except ValueError:
                return []
            if not isinstance(members, dict):
                return []
            for entry in members.values():
                if not isinstance(entry, dict):
                    continue
                name = entry.get("origin_file")
                if name and isinstance(name, str):
                    found.append(
                        (
                            name,
                            _OriginRecord(
                                sha256=entry.get("origin_sha256"),
                                contract_version=None,
                                entry=entry,
                                outputs=_parse_outputs(entry.get("outputs")),
                                converter_revision=_revision_of(
                                    entry.get("converter_revision")
                                ),
                                **common,
                            ),
                        )
                    )
        elif name := footer.get("quantilica.origin_file"):
            found.append(
                (
                    name,
                    _OriginRecord(
                        sha256=footer.get(META_ORIGIN_SHA),
                        contract_version=footer.get(META_CONTRACT_VERSION),
                        entry=None,
                        outputs=_parse_outputs(footer.get(META_ORIGIN_OUTPUTS)),
                        converter_revision=file_revision,
                        **common,
                    ),
                )
            )
        return found

    def _forget_origins(self, directory: Path) -> None:
        """The files of ``directory`` (and the folders above it, which may be
        new) are about to change: list them again at the next query. Footers
        already read are kept; ``_sync_origins`` compares their stamps."""
        current = Path(directory)
        while True:
            self._origin_dirty.add(os.fspath(current))
            if current == self.dataset_dir or current == current.parent:
                break
            current = current.parent

    def _declared(
        self,
        origin_outputs: Collection[str] | None,
        partitions: Mapping[str, Any],
        key: str,
    ) -> tuple[str, ...] | None:
        """``origin_outputs`` checked and normalized for the output ``key`` of
        ``partitions`` (``None`` stays ``None``)."""
        if origin_outputs is None:
            return None
        return _normalize_outputs(origin_outputs, output_id(partitions, key))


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


del _PublicacaoMixin, _EscritaPolarsMixin, _EscritaDuckdbMixin, _GrupoMixin
_instalar(__name__)
del _instalar
