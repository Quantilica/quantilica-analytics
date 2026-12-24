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
from quantilica.analytics.lake_escrita_polars import (
    _WIDE_CSV_BLOCK_BYTES,
    _WIDE_CSV_COLUMNS,
    _WIDE_ROW_GROUP_ROWS,
)
from quantilica.analytics.lake_escritor import (
    LakeWriter,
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
from quantilica.analytics.lake_spec import (
    ERROR_MAX_CHARS,
    ConvertResult,
    DatasetSpec,
    SpecLakeConverter,
    _convert_spec_file,
    _convert_spec_file_with,
    _is_typed,
    _one_line,
    _stamp_schema_version,
    convert_with_specs,
)
from quantilica.analytics.schema import CODE_CLEANINGS, DataContract, Field
from quantilica.analytics.writer import manifest_to_metadata

logger = logging.getLogger("quantilica.analytics.lake")

_instalar(__name__)
del _instalar
