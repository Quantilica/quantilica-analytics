# gerado a partir de quantilica.analytics.lake antes da divisão
import errno

NOMES = [
    "AbstractContextManager",
    "Any",
    "CODE_CLEANINGS",
    "Callable",
    "Collection",
    "ConvertResult",
    "DESCRIPTOR_FILENAME",
    "DUCKDB_MEMORY_ENV",
    "DUCKDB_THREADS_ENV",
    "DataContract",
    "DatasetDescriptor",
    "DatasetSpec",
    "DuckSource",
    "ENTRY_FIELDS",
    "ENTRY_PARTITION_RENAMED",
    "ENTRY_PERIOD",
    "ERROR_MAX_CHARS",
    "ExitStack",
    "Field",
    "GroupMember",
    "GroupWriteResult",
    "HIVE_DEFAULT_PARTITION",
    "IF_CONVERTER_OLDER_ENV",
    "Iterable",
    "Iterator",
    "LAKE_SCRATCH_ENV",
    "LAYOUT_VERSION",
    "LakeError",
    "LakeWriteResult",
    "LakeWriter",
    "Literal",
    "MEMBER_PERIOD_VERSION",
    "META_CAST_NULLS",
    "META_CAST_REPORT",
    "META_CONTRACT_ID",
    "META_CONTRACT_SHA256",
    "META_CONTRACT_VERSION",
    "META_CONVERTED_AT",
    "META_CONVERTER_REVISION",
    "META_FILE_KEY",
    "META_GENERATED_FROM",
    "META_LAYOUT",
    "META_MEMBERS",
    "META_MEMBER_COLUMNS",
    "META_MEMBER_PERIOD",
    "META_MISSING_COLUMNS",
    "META_ORIGIN_OUTPUTS",
    "META_ORIGIN_SHA",
    "META_PARTITION_RENAMED",
    "META_SCHEMA_VERSION",
    "Mapping",
    "MemberData",
    "NON_DATA_SUFFIXES",
    "ORIGIN_COLUMN",
    "ORPHAN_SECONDS",
    "OWNER_FILE",
    "PackageNotFoundError",
    "Path",
    "PrunedOutput",
    "PurePosixPath",
    "REQUIRED_METADATA",
    "RESERVADOS",
    "SCHEMA_VERSION",
    "STAGE_PREFIX",
    "STALE_SECONDS",
    "Sequence",
    "SpecLakeConverter",
    "TEXT_SUFFIXES",
    "TMP_DIRNAME",
    "TMP_SUFFIX",
    "UTC",
    "WORK_PREFIX",
    "_C1_BYTES",
    "_CROSS_VOLUME_ERRNOS",
    "_DADO_SUFFIX",
    "_DATE_IN_NAME",
    "_DUCKDB_PART_FILE",
    "_DUCK_INTEGERS",
    "_DirListing",
    "_DuckSession",
    "_ENCODING_ERROR_HINTS",
    "_GroupPlan",
    "_GroupState",
    "_INTEGER_ORDER",
    "_LATIN1",
    "_LOCKS_HELD",
    "_MEMORY_RE",
    "_NON_DATA_NAME",
    "_ORIGIN_RACY_NS",
    "_OriginRecord",
    "_PARTITION_DIR",
    "_PARTITION_TYPES",
    "_PART_NAME",
    "_PERIOD_TEXT",
    "_POLARS_MAX_COUNT",
    "_PartitionClash",
    "_SEPARATOR_CANDIDATES",
    "_WIDE_CSV_BLOCK_BYTES",
    "_WIDE_CSV_COLUMNS",
    "_WIDE_ROW_GROUP_ROWS",
    "_apply_targets",
    "_arrow_batch_resolve_partitions",
    "_as_float",
    "_canonical_type",
    "_check_descriptor",
    "_check_footers",
    "_check_layout",
    "_check_period_members",
    "_check_period_partitions",
    "_check_readers",
    "_check_readers_in",
    "_check_roundtrip",
    "_check_same_schema",
    "_check_typed_entries",
    "_check_typed_mix",
    "_collect_streaming",
    "_colliding_files",
    "_connect",
    "_convert_spec_file",
    "_convert_spec_file_with",
    "_copy_to",
    "_core_dataset_lock",
    "_dado_name",
    "_data_member_names",
    "_dataset_files",
    "_declared_types",
    "_describe",
    "_detect_encoding",
    "_duck_mismatch",
    "_duckdb_legacy_clashes",
    "_duckdb_part_number",
    "_duckdb_resolve_partitions",
    "_duckdb_type",
    "_durable_replace",
    "_entry_is_current",
    "_env_flag",
    "_existing_ancestor",
    "_find_skip_until",
    "_first_value",
    "_fold",
    "_footer",
    "_group_files",
    "_has_c1_bytes",
    "_has_member_without_origin",
    "_hidden_columns",
    "_ident",
    "_is_complete_set",
    "_is_encoding_error",
    "_is_stale",
    "_is_typed",
    "_kv_options",
    "_latin1_to_utf8",
    "_list_origin_dir",
    "_lit",
    "_log_clashes",
    "_make_scratch_dir",
    "_materialize",
    "_member_contract_version",
    "_member_literal",
    "_members",
    "_needs_cast",
    "_normalize_name",
    "_normalize_outputs",
    "_normalize_period",
    "_null_counts",
    "_one_line",
    "_ordered_files",
    "_ordered_members",
    "_ordered_select",
    "_origin_runs_match",
    "_outputs_field",
    "_parse_outputs",
    "_part_files",
    "_part_pattern",
    "_partition_clashes",
    "_partition_kind",
    "_partition_text",
    "_partition_type",
    "_period_field",
    "_period_footer",
    "_pid_alive",
    "_pid_alive_windows",
    "_plan_clashes",
    "_polars_csv_encoding",
    "_polars_mismatch",
    "_polars_resolve_partitions",
    "_py_codec",
    "_read_csv_header",
    "_read_csv_sql",
    "_refuse_member_named",
    "_remove_stale_scratch",
    "_renamed_field",
    "_renamed_footer",
    "_renamed_record",
    "_renamed_targets",
    "_replaced_shape_differs",
    "_revision_of",
    "_rewrite_parquet_metadata",
    "_rmdir_if_empty_tmp",
    "_same_volume",
    "_sample_bytes",
    "_schema_select",
    "_scratch_configured",
    "_scratch_dir",
    "_select_member_names",
    "_sniff_separator",
    "_sql_double",
    "_stamp_schema_version",
    "_transcode_skip_header_latin1",
    "_try_cast",
    "_typed_entry_fields",
    "_typed_footer",
    "_typed_meta_ok",
    "_unify_types",
    "_unique_names",
    "_version_fields",
    "_widest_type",
    "annotations",
    "atexit",
    "cast",
    "check_dataset",
    "codecs",
    "compact_members",
    "configure_scratch",
    "contextlib",
    "convert_with_specs",
    "dataclass",
    "dataset_lock",
    "date",
    "datetime",
    "detect_encoding",
    "duckdb_env_settings",
    "duckdb_view_sql",
    "errno",
    "field",
    "file_key",
    "find_skip_until",
    "fnmatch",
    "footer_from_metadata",
    "gzip",
    "json",
    "lake_tipos",
    "logger",
    "logging",
    "manifest_to_metadata",
    "math",
    "member_matches",
    "origin_matches",
    "os",
    "output_id",
    "pa",
    "pa_ds",
    "parquet_options",
    "partition_dir",
    "partition_types_for",
    "pl",
    "plain_schema",
    "plain_table",
    "pq",
    "re",
    "read_manifest_sidecar",
    "replace",
    "scan_dataset",
    "sha256_file",
    "shutil",
    "socket",
    "subprocess",
    "tempfile",
    "threading",
    "time",
    "trusted_sha256",
    "version",
    "write_polars_parquet",
    "zipfile",
]

TIPOS = {
    "AbstractContextManager": "ABCMeta",
    "Any": "_AnyMeta",
    "CODE_CLEANINGS": "tuple",
    "Callable": "ABCMeta",
    "Collection": "ABCMeta",
    "ConvertResult": "type",
    "DESCRIPTOR_FILENAME": "str",
    "DUCKDB_MEMORY_ENV": "str",
    "DUCKDB_THREADS_ENV": "str",
    "DataContract": "type",
    "DatasetDescriptor": "type",
    "DatasetSpec": "type",
    "DuckSource": "type",
    "ENTRY_FIELDS": "frozenset",
    "ENTRY_PARTITION_RENAMED": "str",
    "ENTRY_PERIOD": "str",
    "ERROR_MAX_CHARS": "int",
    "ExitStack": "ABCMeta",
    "Field": "type",
    "GroupMember": "type",
    "GroupWriteResult": "type",
    "HIVE_DEFAULT_PARTITION": "str",
    "IF_CONVERTER_OLDER_ENV": "str",
    "Iterable": "ABCMeta",
    "Iterator": "ABCMeta",
    "LAKE_SCRATCH_ENV": "str",
    "LAYOUT_VERSION": "int",
    "LakeError": "type",
    "LakeWriteResult": "type",
    "LakeWriter": "type",
    "Literal": "_TypedCacheSpecialForm",
    "MEMBER_PERIOD_VERSION": "int",
    "META_CAST_NULLS": "str",
    "META_CAST_REPORT": "str",
    "META_CONTRACT_ID": "str",
    "META_CONTRACT_SHA256": "str",
    "META_CONTRACT_VERSION": "str",
    "META_CONVERTED_AT": "str",
    "META_CONVERTER_REVISION": "str",
    "META_FILE_KEY": "str",
    "META_GENERATED_FROM": "str",
    "META_LAYOUT": "str",
    "META_MEMBERS": "str",
    "META_MEMBER_COLUMNS": "str",
    "META_MEMBER_PERIOD": "str",
    "META_MISSING_COLUMNS": "str",
    "META_ORIGIN_OUTPUTS": "str",
    "META_ORIGIN_SHA": "str",
    "META_PARTITION_RENAMED": "str",
    "META_SCHEMA_VERSION": "str",
    "Mapping": "ABCMeta",
    "MemberData": "Union",
    "NON_DATA_SUFFIXES": "frozenset",
    "ORIGIN_COLUMN": "str",
    "ORPHAN_SECONDS": "int",
    "OWNER_FILE": "str",
    "PackageNotFoundError": "type",
    "Path": "type",
    "PrunedOutput": "type",
    "PurePosixPath": "type",
    "REQUIRED_METADATA": "tuple",
    "RESERVADOS": "dict",
    "SCHEMA_VERSION": "int",
    "STAGE_PREFIX": "str",
    "STALE_SECONDS": "int",
    "Sequence": "ABCMeta",
    "SpecLakeConverter": "type",
    "TEXT_SUFFIXES": "frozenset",
    "TMP_DIRNAME": "str",
    "TMP_SUFFIX": "str",
    "UTC": "timezone",
    "WORK_PREFIX": "str",
    "_C1_BYTES": "Pattern",
    "_CROSS_VOLUME_ERRNOS": "frozenset",
    "_DADO_SUFFIX": "str",
    "_DATE_IN_NAME": "Pattern",
    "_DUCKDB_PART_FILE": "Pattern",
    "_DUCK_INTEGERS": "frozenset",
    "_DirListing": "type",
    "_DuckSession": "type",
    "_ENCODING_ERROR_HINTS": "tuple",
    "_GroupPlan": "type",
    "_GroupState": "type",
    "_INTEGER_ORDER": "tuple",
    "_LATIN1": "frozenset",
    "_LOCKS_HELD": "_local",
    "_MEMORY_RE": "Pattern",
    "_NON_DATA_NAME": "Pattern",
    "_ORIGIN_RACY_NS": "int",
    "_OriginRecord": "type",
    "_PARTITION_DIR": "Pattern",
    "_PARTITION_TYPES": "dict",
    "_PART_NAME": "Pattern",
    "_PERIOD_TEXT": "Pattern",
    "_POLARS_MAX_COUNT": "int",
    "_PartitionClash": "type",
    "_SEPARATOR_CANDIDATES": "tuple",
    "_WIDE_CSV_BLOCK_BYTES": "int",
    "_WIDE_CSV_COLUMNS": "int",
    "_WIDE_ROW_GROUP_ROWS": "int",
    "_apply_targets": "function",
    "_arrow_batch_resolve_partitions": "function",
    "_as_float": "function",
    "_canonical_type": "function",
    "_check_descriptor": "function",
    "_check_footers": "function",
    "_check_layout": "function",
    "_check_period_members": "function",
    "_check_period_partitions": "function",
    "_check_readers": "function",
    "_check_readers_in": "function",
    "_check_roundtrip": "function",
    "_check_same_schema": "function",
    "_check_typed_entries": "function",
    "_check_typed_mix": "function",
    "_collect_streaming": "function",
    "_colliding_files": "function",
    "_connect": "function",
    "_convert_spec_file": "function",
    "_convert_spec_file_with": "function",
    "_copy_to": "function",
    "_core_dataset_lock": "function",
    "_dado_name": "function",
    "_data_member_names": "function",
    "_dataset_files": "function",
    "_declared_types": "function",
    "_describe": "function",
    "_detect_encoding": "function",
    "_duck_mismatch": "function",
    "_duckdb_legacy_clashes": "function",
    "_duckdb_part_number": "function",
    "_duckdb_resolve_partitions": "function",
    "_duckdb_type": "function",
    "_durable_replace": "function",
    "_entry_is_current": "function",
    "_env_flag": "function",
    "_existing_ancestor": "function",
    "_find_skip_until": "function",
    "_first_value": "function",
    "_fold": "function",
    "_footer": "function",
    "_group_files": "function",
    "_has_c1_bytes": "function",
    "_has_member_without_origin": "function",
    "_hidden_columns": "function",
    "_ident": "function",
    "_is_complete_set": "function",
    "_is_encoding_error": "function",
    "_is_stale": "function",
    "_is_typed": "function",
    "_kv_options": "function",
    "_latin1_to_utf8": "function",
    "_list_origin_dir": "function",
    "_lit": "function",
    "_log_clashes": "function",
    "_make_scratch_dir": "function",
    "_materialize": "function",
    "_member_contract_version": "function",
    "_member_literal": "function",
    "_members": "function",
    "_needs_cast": "function",
    "_normalize_name": "function",
    "_normalize_outputs": "function",
    "_normalize_period": "function",
    "_null_counts": "function",
    "_one_line": "function",
    "_ordered_files": "function",
    "_ordered_members": "function",
    "_ordered_select": "function",
    "_origin_runs_match": "function",
    "_outputs_field": "function",
    "_parse_outputs": "function",
    "_part_files": "function",
    "_part_pattern": "function",
    "_partition_clashes": "function",
    "_partition_kind": "function",
    "_partition_text": "function",
    "_partition_type": "function",
    "_period_field": "function",
    "_period_footer": "function",
    "_pid_alive": "function",
    "_pid_alive_windows": "function",
    "_plan_clashes": "function",
    "_polars_csv_encoding": "function",
    "_polars_mismatch": "function",
    "_polars_resolve_partitions": "function",
    "_py_codec": "function",
    "_read_csv_header": "function",
    "_read_csv_sql": "function",
    "_refuse_member_named": "function",
    "_remove_stale_scratch": "function",
    "_renamed_field": "function",
    "_renamed_footer": "function",
    "_renamed_record": "function",
    "_renamed_targets": "function",
    "_replaced_shape_differs": "function",
    "_revision_of": "function",
    "_rewrite_parquet_metadata": "function",
    "_rmdir_if_empty_tmp": "function",
    "_same_volume": "function",
    "_sample_bytes": "function",
    "_schema_select": "function",
    "_scratch_configured": "bool",
    "_scratch_dir": "function",
    "_select_member_names": "function",
    "_sniff_separator": "function",
    "_sql_double": "function",
    "_stamp_schema_version": "function",
    "_transcode_skip_header_latin1": "function",
    "_try_cast": "function",
    "_typed_entry_fields": "function",
    "_typed_footer": "function",
    "_typed_meta_ok": "function",
    "_unify_types": "function",
    "_unique_names": "function",
    "_version_fields": "function",
    "_widest_type": "function",
    "annotations": "_Feature",
    "atexit": "module",
    "cast": "function",
    "check_dataset": "function",
    "codecs": "module",
    "compact_members": "function",
    "configure_scratch": "function",
    "contextlib": "module",
    "convert_with_specs": "function",
    "dataclass": "function",
    "dataset_lock": "function",
    "date": "type",
    "datetime": "type",
    "detect_encoding": "function",
    "duckdb_env_settings": "function",
    "duckdb_view_sql": "function",
    "errno": "module",
    "field": "function",
    "file_key": "function",
    "find_skip_until": "function",
    "fnmatch": "module",
    "footer_from_metadata": "function",
    "gzip": "module",
    "json": "module",
    "lake_tipos": "module",
    "logger": "Logger",
    "logging": "module",
    "manifest_to_metadata": "function",
    "math": "module",
    "member_matches": "function",
    "origin_matches": "function",
    "os": "module",
    "output_id": "function",
    "pa": "module",
    "pa_ds": "module",
    "parquet_options": "function",
    "partition_dir": "function",
    "partition_types_for": "function",
    "pl": "module",
    "plain_schema": "function",
    "plain_table": "function",
    "pq": "module",
    "re": "module",
    "read_manifest_sidecar": "function",
    "replace": "function",
    "scan_dataset": "function",
    "sha256_file": "function",
    "shutil": "module",
    "socket": "module",
    "subprocess": "module",
    "tempfile": "module",
    "threading": "module",
    "time": "module",
    "trusted_sha256": "function",
    "version": "function",
    "write_polars_parquet": "function",
    "zipfile": "module",
}

ASSINATURAS = {
    "ConvertResult": "(converted: 'int' = 0, skipped: 'int' = 0, errors: "
    "'list[str]' = <factory>, warnings: 'list[str]' = <factory>) "
    "-> None",
    "DatasetSpec": "(dataset_id: 'str', partition_keys: 'tuple[str, ...]', "
    "partitions_from: 'Callable[[Path], dict[str, str | int | "
    "None]]', reader: \"Literal['duckdb', 'polars', "
    "'fixed_width', 'parquet', 'dbf']\" = 'duckdb', "
    "encoding: \"str | Literal['detect']\" = 'detect', "
    "separator: 'str' = ';', header: 'bool' = True, decimal_comma: "
    "'bool' = True, skip_until: 'str | None' = None, rename: "
    "'Mapping[str, str]' = <factory>, required: 'tuple[str, ...]' "
    "= (), members: 'str | None' = None, contract: 'DataContract | "
    "Callable[[], DataContract] | None' = None, normalize: "
    "'Callable[[Path], Iterable[bytes]] | None' = None, fallback: "
    "'bool' = True, parallel: 'bool' = True, quote: 'str | None' = "
    "None, escape: 'str | None' = None) -> None",
    "DuckSource": "(sql: 'str') -> None",
    "GroupMember": "(src: 'Path', data: 'MemberData | Callable[[], MemberData]', "
    "key: 'str | None' = None, columns: 'Mapping[str, str]' = "
    "<factory>, sha256: 'str | None' = None, origin_outputs: "
    "'Collection[str] | None' = None, contract: 'DataContract | "
    "None' = None, cast_nulls: 'Mapping[str, int]' = <factory>, "
    "cast_report: 'Mapping[str, Any]' = <factory>, "
    "missing_columns: 'Sequence[str]' = (), period: 'str | date | "
    "None' = None) -> None",
    "GroupWriteResult": "(source_file: 'Path | None', outputs: 'list[Path]', "
    "status: 'str', rows: 'int' = 0, cast_nulls: 'dict[str, "
    "int]' = <factory>, written: 'list[str]' = <factory>, "
    "kept: 'list[str]' = <factory>, removed: 'list[str]' = "
    "<factory>, replaced: 'list[Path]' = <factory>, "
    "not_replaced: 'list[Path]' = <factory>) -> None",
    "LakeError": None,
    "LakeWriteResult": "(source_file: 'Path | None', outputs: 'list[Path]', "
    "status: 'str', rows: 'int' = 0, cast_nulls: 'dict[str, "
    "int]' = <factory>) -> None",
    "LakeWriter": "(dataset_dir: 'Path', descriptor: 'DatasetDescriptor', *, "
    "force: 'bool' = False, max_part_bytes: 'int | None' = None, "
    "converter_revision: 'int | None' = None, if_converter_older: "
    "'bool | None' = None) -> 'None'",
    "PrunedOutput": "(path: 'Path', origins: 'tuple[str, ...]', removed: 'bool' = "
    "False) -> None",
    "SpecLakeConverter": "(source_id: 'str', specs: 'Mapping[str, DatasetSpec]', "
    "*, version: 'str' = '0.0.0', revision: 'int | None' = "
    "None) -> 'None'",
    "_DirListing": "(mtime_ns: 'int', trusted: 'bool', subdirs: 'tuple[str, "
    "...]', files: 'dict[str, tuple[int, int]]') -> None",
    "_DuckSession": "() -> 'None'",
    "_GroupPlan": "(target: 'Path', group_key: 'str', state: '_GroupState', "
    "members: 'list[tuple[GroupMember, str, str]]', columns: "
    "'list[str]', changed: 'list[tuple[GroupMember, str, str]]', "
    "kept: 'list[str]', carried: 'list[str]', orphans: 'list[str]', "
    "blocked: 'bool' = False) -> None",
    "_GroupState": "(members: 'dict[str, dict[str, Any]]' = <factory>, parts: "
    "'list[Path]' = <factory>, usable: 'bool' = True, known: "
    "'list[str]' = <factory>) -> None",
    "_OriginRecord": "(path: 'Path', file_key: 'str | None', sha256: 'str | "
    "None', layout: 'str | None', converted_at: 'str | None', "
    "contract_version: 'str | None', entry: 'Mapping[str, Any] | "
    "None', output_id: 'str | None' = None, outputs: 'tuple[str, "
    "...] | None' = None, converter: 'str | None' = None, "
    "converter_revision: 'int' = 0) -> None",
    "_PartitionClash": "(column: 'str', key: 'str', rename: 'str | None', "
    "differing: 'int' = 0) -> None",
    "_apply_targets": "(present: 'Mapping[str, str]', targets: 'Mapping[str, "
    "str]', fill: 'Mapping[str, str]') -> 'dict[str, str]'",
    "_arrow_batch_resolve_partitions": "(table: 'pa.Table', partitions: "
    "'Mapping[str, Any]', types: 'Mapping[str, "
    "str]', *, force_keep: 'set[str]', label: "
    "'str') -> 'tuple[pa.Table, "
    "list[_PartitionClash]]'",
    "_as_float": "(text: 'str') -> 'float | None'",
    "_canonical_type": "(conn, dtype: 'str | pl.DataType') -> 'str'",
    "_check_descriptor": "(descriptor: 'DatasetDescriptor') -> 'list[str]'",
    "_check_footers": "(dataset_dir: 'Path', descriptor: 'DatasetDescriptor', "
    "files: 'list[Path]') -> 'list[str]'",
    "_check_layout": "(dataset_dir: 'Path', descriptor: 'DatasetDescriptor') -> "
    "'tuple[list[Path], list[str]]'",
    "_check_period_members": "(members: 'Mapping[str, Mapping[str, Any]]', what: "
    "'str', hint: 'str') -> 'None'",
    "_check_period_partitions": "(period: 'str', partitions: 'Mapping[str, Any]') "
    "-> 'None'",
    "_check_readers": "(dataset_dir: 'Path', descriptor: 'DatasetDescriptor', "
    "files: 'list[Path]') -> 'list[str]'",
    "_check_readers_in": "(dataset_dir: 'Path', descriptor: 'DatasetDescriptor', "
    "files: 'list[Path]', spill: 'Path') -> 'list[str]'",
    "_check_roundtrip": "(conn, label: 'str', source: 'str', present: "
    "'Mapping[str, str]', targets: 'Mapping[str, str]') -> "
    "'None'",
    "_check_same_schema": "(who: 'str', desc: 'Mapping[str, str]', reference: "
    "'Mapping[str, str]', label: 'str') -> 'None'",
    "_check_typed_entries": "(group_key: 'str', entries: 'Mapping[str, "
    "Mapping[str, Any]]') -> 'None'",
    "_check_typed_mix": "(path: 'Path', others: 'Mapping[str, Mapping[str, "
    "Any]]', contract: 'DataContract | None', force: 'bool' = "
    "False) -> 'bool'",
    "_collect_streaming": "(frame: 'pl.LazyFrame') -> 'pl.DataFrame'",
    "_colliding_files": "(files: 'Sequence[Path]', keys: 'Sequence[str]') -> "
    "'tuple[str, str, int] | None'",
    "_connect": "(temp_dir: 'Path')",
    "_convert_spec_file": "(writer: 'LakeWriter', spec: 'DatasetSpec', path: "
    "'Path', partitions: 'dict[str, Any]', converter: "
    "'str') -> 'LakeWriteResult'",
    "_convert_spec_file_with": "(writer: 'LakeWriter', spec: 'DatasetSpec', path: "
    "'Path', partitions: 'dict[str, Any]', converter: "
    "'str', enc: 'str') -> 'LakeWriteResult'",
    "_copy_to": "(tmp: 'Path', hop_dir: 'Path') -> 'Path'",
    "_dado_name": "(column: 'str', taken: 'set[str]') -> 'str'",
    "_data_member_names": "(names: 'Iterable[str]') -> 'list[str]'",
    "_dataset_files": "(dataset_dir: 'Path') -> 'list[Path]'",
    "_declared_types": "(descriptor: 'DatasetDescriptor') -> 'dict[str, str]'",
    "_describe": "(conn, source: 'str') -> 'dict[str, str]'",
    "_detect_encoding": "(path_or_bytes: 'Path | bytes', members: 'str | None' = "
    "None) -> 'str'",
    "_duck_mismatch": "(column: 'str', duck_type: 'str', kind: 'str', value: "
    "'Any') -> 'str'",
    "_duckdb_legacy_clashes": "(conn, parts: 'Sequence[Path]', types: "
    "'Mapping[str, str]') -> 'set[str]'",
    "_duckdb_part_number": "(part: 'Path') -> 'int'",
    "_duckdb_resolve_partitions": "(conn: 'Any', source: 'str', columns: "
    "'Sequence[tuple[str, str]]', partitions: "
    "'Mapping[str, Any]', types: 'Mapping[str, "
    "str]', *, reserved: 'Iterable[str]' = (), "
    "label: 'str' = '') -> 'tuple[list[tuple[str, "
    "str]], list[_PartitionClash]]'",
    "_duckdb_type": "(dtype: 'Any') -> 'str'",
    "_durable_replace": "(tmp: 'Path', final: 'Path', hop_dir: 'Path | None' = "
    "None) -> 'None'",
    "_entry_is_current": "(entry: 'Mapping[str, Any] | None', sha256: 'str', *, "
    "columns: 'Mapping[str, Any] | None' = None, "
    "contract_version: 'int | None' = None, "
    "converter_version: 'str | None' = None, origin_outputs: "
    "'Collection[str] | None' = None, require_null_counts: "
    "'bool' = False, min_converter_revision: 'int | None' = "
    "None, contract: 'DataContract | None' = None, period: "
    "'str | None' = None, strict_period: 'bool' = False) -> "
    "'bool'",
    "_env_flag": "(name: 'str') -> 'bool'",
    "_existing_ancestor": "(path: 'Path') -> 'Path'",
    "_find_skip_until": "(file_path: 'Path', prefix: 'str', encoding: 'str', "
    "members: 'str | None' = None) -> 'int'",
    "_first_value": "(cursor: 'Any') -> 'Any'",
    "_fold": "(name: 'str') -> 'str'",
    "_footer": "(path: 'Path') -> 'dict[str, str]'",
    "_group_files": "(directory: 'Path', group_key: 'str') -> 'list[tuple[Path, "
    "dict, int]]'",
    "_has_c1_bytes": "(path: 'Path') -> 'bool'",
    "_has_member_without_origin": "(footer: 'Mapping[str, str]') -> 'bool'",
    "_hidden_columns": "(files: 'Sequence[Path]', described: 'Mapping[str, str]', "
    "partition_keys: 'Iterable[str]') -> 'list[str]'",
    "_ident": "(name: 'str') -> 'str'",
    "_is_complete_set": "(key: 'str', parts: 'Sequence[_OriginRecord]') -> 'bool'",
    "_is_encoding_error": "(exc: 'Exception') -> 'bool'",
    "_is_stale": "(entry: 'Path', now: 'float') -> 'bool'",
    "_is_typed": "(contract: 'object') -> 'bool'",
    "_kv_options": "(meta: 'dict[str, str]') -> 'str'",
    "_latin1_to_utf8": "(files: 'list[Path]', tmp: 'Path') -> 'list[Path]'",
    "_list_origin_dir": "(directory: 'str') -> 'tuple[tuple[str, ...], dict[str, "
    "tuple[int, int]]] | None'",
    "_lit": "(value: 'str') -> 'str'",
    "_log_clashes": "(label: 'str', plan: 'Sequence[_PartitionClash]') -> 'None'",
    "_make_scratch_dir": "(base: 'Path', prefix: 'str') -> 'Path'",
    "_materialize": "(src: 'Path', tmp: 'Path', members: 'str | None' = None) -> "
    "'list[Path]'",
    "_member_contract_version": "(member: 'GroupMember', contract_version: 'int | "
    "None') -> 'int | None'",
    "_member_literal": "(name: 'str', value: 'str') -> 'pl.Expr'",
    "_members": "(path: 'Path', group_key: 'str') -> 'dict[str, dict[str, Any]] | "
    "None'",
    "_needs_cast": "(present: 'Mapping[str, str]', targets: 'Mapping[str, str]', "
    "fill: 'Mapping[str, str]') -> 'bool'",
    "_normalize_name": "(raw: 'str') -> 'str'",
    "_normalize_outputs": "(outputs: 'Collection[str]', own: 'str | None' = None, "
    "*, what: 'str' = 'origin_outputs') -> 'tuple[str, "
    "...]'",
    "_normalize_period": "(value: 'str | date | None') -> 'str | None'",
    "_null_counts": "(conn, path: 'Path', skip: 'Collection[str]') -> 'dict[str, int]'",
    "_one_line": "(exc: 'BaseException', limit: 'int' = 600) -> 'str'",
    "_ordered_files": "(order: 'Sequence[str]', staged: 'Mapping[str, Path]', "
    "whole: 'Sequence[Path] | None') -> 'list[Path] | None'",
    "_ordered_members": "(sort_by: 'Sequence[str]', columns: 'Iterable[str]', "
    "entries: 'Mapping[str, Mapping[str, Any]]') -> "
    "'list[str] | None'",
    "_ordered_select": "(conn, reference: 'str', files: 'Sequence[Path]') -> 'str'",
    "_origin_runs_match": "(path: 'Path', expected: 'Sequence[tuple[str, int]]') "
    "-> 'bool'",
    "_outputs_field": "(outputs: 'Collection[str] | None') -> 'dict[str, list[str]]'",
    "_parse_outputs": "(value: 'Any') -> 'tuple[str, ...] | None'",
    "_part_files": "(directory: 'Path', key: 'str') -> 'list[Path]'",
    "_part_pattern": "(key: 'str') -> 're.Pattern[str]'",
    "_partition_clashes": "(names: 'Iterable[str]', keys: 'Iterable[str]') -> "
    "'list[tuple[str, str]]'",
    "_partition_kind": "(declared: 'str') -> 'str'",
    "_partition_text": "(value: 'Any') -> 'str | None'",
    "_partition_type": "(name: 'str', declared: 'str') -> 'tuple[str, Any, "
    "pa.DataType]'",
    "_period_field": "(period: 'str | None') -> 'dict[str, str]'",
    "_period_footer": "(members: 'Mapping[str, Mapping[str, Any]]') -> 'dict[str, "
    "str]'",
    "_pid_alive": "(pid: 'int') -> 'bool'",
    "_pid_alive_windows": "(pid: 'int') -> 'bool'",
    "_plan_clashes": "(clashes: 'Sequence[tuple[str, str]]', differing: "
    "'Mapping[str, int]', taken: 'Iterable[str]') -> "
    "'list[_PartitionClash]'",
    "_polars_csv_encoding": "(encoding: 'str') -> 'str | None'",
    "_polars_mismatch": "(column: 'str', dtype: 'Any', kind: 'str', value: 'Any') "
    "-> 'pl.Expr'",
    "_polars_resolve_partitions": "(data: 'pl.DataFrame | pl.LazyFrame', "
    "partitions: 'Mapping[str, Any]', types: "
    "'Mapping[str, str]', *, reserved: "
    "'Iterable[str]' = (), label: 'str' = '') -> "
    "'tuple[pl.DataFrame | pl.LazyFrame, "
    "list[_PartitionClash]]'",
    "_py_codec": "(encoding: 'str') -> 'str'",
    "_read_csv_header": "(path: 'Path', *, separator: 'str', encoding: 'str', "
    "skip: 'int', quote: 'str') -> 'list[str] | None'",
    "_read_csv_sql": "(files: 'list[Path]', *, separator: 'str', encoding: 'str', "
    "header: 'bool', names: 'tuple[str, ...]', quote: 'str | "
    "None' = None, escape: 'str | None' = None, parallel: 'bool' "
    "= True, skip: 'int' = 0) -> 'str'",
    "_refuse_member_named": "(src: 'Path', names: 'Iterable[str]', own: "
    "'set[str]') -> 'None'",
    "_remove_stale_scratch": "(scratch: 'Path') -> 'None'",
    "_renamed_field": "(plan: 'Sequence[_PartitionClash]') -> 'dict[str, Any]'",
    "_renamed_footer": "(records: 'Iterable[Mapping[str, Mapping[str, str]]]') -> "
    "'str | None'",
    "_renamed_record": "(plan: 'Sequence[_PartitionClash]') -> 'dict[str, "
    "dict[str, str]]'",
    "_renamed_targets": "(records: 'Iterable[Mapping[str, Mapping[str, str]]]') "
    "-> 'set[str]'",
    "_replaced_shape_differs": "(entry: 'Mapping[str, Any] | None', contract: "
    "'DataContract | None') -> 'bool'",
    "_revision_of": "(value: 'Any') -> 'int'",
    "_rewrite_parquet_metadata": "(path: 'Path', meta: 'dict[str, str]') -> 'None'",
    "_rmdir_if_empty_tmp": "(directory: 'Path') -> 'None'",
    "_same_volume": "(a: 'Path', b: 'Path') -> 'bool'",
    "_sample_bytes": "(path: 'Path', limit: 'int' = 65536, members: 'str | None' "
    "= None) -> 'bytes'",
    "_schema_select": "(present: 'Mapping[str, str]', targets: 'Mapping[str, "
    "str]', fill: 'Mapping[str, str]') -> 'str'",
    "_scratch_dir": "(staging: 'Path') -> 'Path'",
    "_select_member_names": "(names: 'Iterable[str]', members: 'str | None', "
    "package: 'str | None' = None) -> 'list[str]'",
    "_sniff_separator": "(path: 'Path', encoding: 'str', skip: 'int', current: "
    "'str', members: 'str | None' = None) -> 'str'",
    "_sql_double": "(number: 'float') -> 'str'",
    "_stamp_schema_version": "(dataset_dir: 'Path') -> 'None'",
    "_transcode_skip_header_latin1": "(src: 'Path', dst: 'Path', *, skip_lines: "
    "'int') -> 'None'",
    "_try_cast": "(column: 'str', duck: 'str', *, decimal_comma: 'bool' = True) "
    "-> 'str'",
    "_typed_entry_fields": "(contract: 'DataContract | None') -> 'dict[str, Any]'",
    "_typed_footer": "(members: 'Mapping[str, Mapping[str, Any]]') -> 'dict[str, str]'",
    "_typed_meta_ok": "(meta: 'Mapping[str, str]', contract: 'DataContract') -> 'bool'",
    "_unify_types": "(sources: 'Sequence[tuple[str, Mapping[str, str]]]', wanted: "
    "'Mapping[str, str]') -> 'dict[str, str]'",
    "_unique_names": "(names: 'list[str]') -> 'list[str]'",
    "_version_fields": "(contract_version: 'int | None', converter_version: 'str "
    "| None', converter_revision: 'int | None' = None) -> "
    "'dict[str, Any]'",
    "_widest_type": "(kinds: 'Collection[str]') -> 'str'",
    "check_dataset": "(dataset_dir: 'Path') -> 'list[str]'",
    "compact_members": "(dataset_dir: 'Path', member_keys: 'tuple[str, ...]' = "
    "('uf',), *, group_key: 'Any' = None, converter: 'str' = "
    "'quantilica-analytics', workers: 'int' = 1) -> 'dict[str, "
    "int]'",
    "configure_scratch": "() -> 'None'",
    "convert_with_specs": "(source_id: 'str', specs: 'Mapping[str, DatasetSpec]', "
    "input_dir: 'Path | str', lake_dir: 'Path | str', *, "
    "datasets: 'list[str] | None' = None, force: 'bool' = "
    "False, converter: 'str' = 'quantilica-analytics', "
    "converter_revision: 'int | None' = None, "
    "if_converter_older: 'bool | None' = None) -> "
    "'ConvertResult'",
    "dataset_lock": "(dataset_dir: 'str | os.PathLike[str]', *, blocking: 'bool' "
    "= True, timeout: 'float | None' = None) -> 'Iterator[None]'",
    "detect_encoding": "(path_or_bytes: 'Path | bytes') -> 'str'",
    "duckdb_env_settings": "(environ: 'Mapping[str, str] | None' = None) -> "
    "'tuple[str | None, int | None]'",
    "duckdb_view_sql": "(dataset_dir: 'Path', view_name: 'str | None' = None) -> 'str'",
    "find_skip_until": "(file_path: 'Path', prefix: 'str', encoding: 'str') -> 'int'",
    "footer_from_metadata": "(metadata: 'pq.FileMetaData') -> 'dict[str, str]'",
    "member_matches": "(path: 'Path', group_key: 'str', key: 'str', sha256: "
    "'str', *, layout_version: 'int' = 1, contract_version: "
    "'int | None' = None, converter_version: 'str | None' = "
    "None, origin_outputs: 'Collection[str] | None' = None, "
    "min_converter_revision: 'int | None' = None, contract: "
    "'DataContract | None' = None, period: 'str | date | None' "
    "= None, strict_period: 'bool' = False) -> 'bool'",
    "origin_matches": "(directory: 'Path', key: 'str', sha256: 'str', *, "
    "layout_version: 'int' = 1, contract_version: 'int | None' "
    "= None, origin_outputs: 'Collection[str] | None' = None, "
    "min_converter_revision: 'int | None' = None, contract: "
    "'DataContract | None' = None) -> 'bool'",
    "output_id": "(partitions: 'Mapping[str, Any] | None', file_key_name: 'str') "
    "-> 'str'",
    "scan_dataset": "(dataset_dir: 'Path') -> 'pl.LazyFrame'",
    "sha256_file": "(path: 'str | os.PathLike[str]') -> 'str'",
}

CONSTANTES = {
    "CODE_CLEANINGS": ("tuple", "('digitos', 'alfanumerico')"),
    "DESCRIPTOR_FILENAME": ("str", "'_dataset.json'"),
    "DUCKDB_MEMORY_ENV": ("str", "'QUANTILICA_DUCKDB_MEMORY'"),
    "DUCKDB_THREADS_ENV": ("str", "'QUANTILICA_DUCKDB_THREADS'"),
    "ENTRY_FIELDS": (
        "frozenset",
        [
            "'cast_nulls'",
            "'cast_report'",
            "'contract_id'",
            "'contract_sha256'",
            "'contract_version'",
            "'converted_at'",
            "'converter_revision'",
            "'converter_version'",
            "'missing_columns'",
            "'null_counts'",
            "'origin_file'",
            "'origin_sha256'",
            "'outputs'",
            "'partition_renamed'",
            "'period'",
            "'rows'",
            "'schema_version'",
        ],
    ),
    "ENTRY_PARTITION_RENAMED": ("str", "'partition_renamed'"),
    "ENTRY_PERIOD": ("str", "'period'"),
    "ERROR_MAX_CHARS": ("int", "600"),
    "HIVE_DEFAULT_PARTITION": ("str", "'__HIVE_DEFAULT_PARTITION__'"),
    "IF_CONVERTER_OLDER_ENV": ("str", "'QUANTILICA_IF_CONVERTER_OLDER'"),
    "LAKE_SCRATCH_ENV": ("str", "'QUANTILICA_LAKE_SCRATCH'"),
    "LAYOUT_VERSION": ("int", "1"),
    "MEMBER_PERIOD_VERSION": ("int", "1"),
    "META_CAST_NULLS": ("str", "'quantilica.cast_nulls'"),
    "META_CAST_REPORT": ("str", "'quantilica.cast_report'"),
    "META_CONTRACT_ID": ("str", "'quantilica.contract.id'"),
    "META_CONTRACT_SHA256": ("str", "'quantilica.contract.sha256'"),
    "META_CONTRACT_VERSION": ("str", "'quantilica.contract.version'"),
    "META_CONVERTED_AT": ("str", "'quantilica.converted_at'"),
    "META_CONVERTER_REVISION": ("str", "'quantilica.converter_revision'"),
    "META_FILE_KEY": ("str", "'quantilica.file_key'"),
    "META_GENERATED_FROM": ("str", "'quantilica.generated_from'"),
    "META_LAYOUT": ("str", "'quantilica.lake.layout_version'"),
    "META_MEMBERS": ("str", "'quantilica.members'"),
    "META_MEMBER_COLUMNS": ("str", "'quantilica.member_columns'"),
    "META_MEMBER_PERIOD": ("str", "'quantilica.member_period'"),
    "META_MISSING_COLUMNS": ("str", "'quantilica.missing_columns'"),
    "META_ORIGIN_OUTPUTS": ("str", "'quantilica.origin_outputs'"),
    "META_ORIGIN_SHA": ("str", "'quantilica.origin_sha256'"),
    "META_PARTITION_RENAMED": ("str", "'quantilica.partition_renamed'"),
    "META_SCHEMA_VERSION": ("str", "'quantilica.schema_version'"),
    "NON_DATA_SUFFIXES": (
        "frozenset",
        [
            "'.7z'",
            "'.bat'",
            "'.bmp'",
            "'.db'",
            "'.dbc'",
            "'.dbf'",
            "'.dll'",
            "'.do'",
            "'.doc'",
            "'.docx'",
            "'.dta'",
            "'.exe'",
            "'.gif'",
            "'.gz'",
            "'.htm'",
            "'.html'",
            "'.ico'",
            "'.ini'",
            "'.jpeg'",
            "'.jpg'",
            "'.json'",
            "'.lnk'",
            "'.log'",
            "'.md'",
            "'.md5'",
            "'.odp'",
            "'.ods'",
            "'.odt'",
            "'.parquet'",
            "'.pdf'",
            "'.png'",
            "'.ppt'",
            "'.pptx'",
            "'.py'",
            "'.r'",
            "'.rar'",
            "'.rtf'",
            "'.sas'",
            "'.sav'",
            "'.sh'",
            "'.sha1'",
            "'.sha256'",
            "'.sig'",
            "'.sps'",
            "'.sql'",
            "'.svg'",
            "'.tif'",
            "'.tiff'",
            "'.xls'",
            "'.xlsm'",
            "'.xlsx'",
            "'.xml'",
            "'.yaml'",
            "'.yml'",
            "'.zip'",
        ],
    ),
    "ORIGIN_COLUMN": ("str", "'_origem'"),
    "ORPHAN_SECONDS": ("int", "604800"),
    "OWNER_FILE": ("str", "'owner.json'"),
    "REQUIRED_METADATA": (
        "tuple",
        "('quantilica.lake.layout_version', "
        "'quantilica.source_id', 'quantilica.dataset_id', "
        "'quantilica.file_key', 'quantilica.converted_at')",
    ),
    "RESERVADOS": (
        "dict",
        [
            "('_origem', 'string')",
            "('bbox_maxx', 'float64')",
            "('bbox_maxy', 'float64')",
            "('bbox_minx', 'float64')",
            "('bbox_miny', 'float64')",
            "('geom_status', 'string')",
            "('geom_wkb', 'binary')",
            "('geom_wkb_original', 'binary')",
        ],
    ),
    "SCHEMA_VERSION": ("int", "2"),
    "STAGE_PREFIX": ("str", "'lake-stage-'"),
    "STALE_SECONDS": ("int", "86400"),
    "TEXT_SUFFIXES": ("frozenset", ["'.csv'", "'.txt'"]),
    "TMP_DIRNAME": ("str", "'.tmp'"),
    "TMP_SUFFIX": ("str", "'.tmp'"),
    "WORK_PREFIX": ("str", "'lake-work-'"),
    "_C1_BYTES": ("pattern", b"[\\x80-\\x9f]", 0),
    "_CROSS_VOLUME_ERRNOS": (
        "frozenset",
        # O número de cada errno muda com a plataforma (no Linux: 1, 18, 22 e 95).
        sorted(map(repr, {errno.EPERM, errno.EXDEV, errno.EINVAL, errno.ENOTSUP})),
    ),
    "_DADO_SUFFIX": ("str", "'_dado'"),
    "_DATE_IN_NAME": ("pattern", "@[0-9T]+", 32),
    "_DUCKDB_PART_FILE": ("pattern", "(\\d+)", 32),
    "_DUCK_INTEGERS": (
        "frozenset",
        [
            "'BIGINT'",
            "'HUGEINT'",
            "'INTEGER'",
            "'SMALLINT'",
            "'TINYINT'",
            "'UBIGINT'",
            "'UHUGEINT'",
            "'UINTEGER'",
            "'USMALLINT'",
            "'UTINYINT'",
        ],
    ),
    "_ENCODING_ERROR_HINTS": (
        "tuple",
        "('unicode', 'utf', 'encod', 'codec', 'decode')",
    ),
    "_INTEGER_ORDER": (
        "tuple",
        "('TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT')",
    ),
    "_LATIN1": (
        "frozenset",
        ["'iso-8859-1'", "'iso8859-1'", "'l1'", "'latin-1'", "'latin1'"],
    ),
    "_MEMORY_RE": (
        "pattern",
        "^\\d+(\\.\\d+)?\\s*(B|KB|MB|GB|TB|KiB|MiB|GiB|TiB|%)$",
        258,
    ),
    "_NON_DATA_NAME": (
        "pattern",
        "^(leia[-_ ]?me|read[-_ ]?me|licen[sc]|layout|dicion[aá]rio)",
        32,
    ),
    "_ORIGIN_RACY_NS": ("int", "3000000000"),
    "_PARTITION_DIR": (
        "pattern",
        "^(?P<key>[a-z][a-z0-9_]*)=(?P<value>[0-9A-Za-z._-]+)$",
        32,
    ),
    "_PARTITION_TYPES": (
        "dict",
        [
            "('bigint', ('BIGINT', Int64, DataType(int64)))",
            "('bool', ('BOOLEAN', Boolean, DataType(bool)))",
            "('boolean', ('BOOLEAN', Boolean, DataType(bool)))",
            "('date', ('DATE', Date, DataType(date32[day])))",
            "('double', ('DOUBLE', Float64, DataType(double)))",
            "('float', ('DOUBLE', Float64, DataType(double)))",
            "('float64', ('DOUBLE', Float64, DataType(double)))",
            "('int', ('BIGINT', Int64, DataType(int64)))",
            "('int16', ('SMALLINT', Int16, DataType(int16)))",
            "('int64', ('BIGINT', Int64, DataType(int64)))",
            "('integer', ('BIGINT', Int64, DataType(int64)))",
            "('smallint', ('SMALLINT', Int16, DataType(int16)))",
            "('str', ('VARCHAR', String, DataType(string)))",
            "('string', ('VARCHAR', String, DataType(string)))",
            "('varchar', ('VARCHAR', String, DataType(string)))",
        ],
    ),
    "_PART_NAME": ("pattern", "^(?P<key>.+?)(?:-(?P<part>\\d{3}))?\\.parquet$", 32),
    "_PERIOD_TEXT": ("pattern", "([0-9]{4})-?([0-9]{2})", 32),
    "_POLARS_MAX_COUNT": ("int", "4294967296"),
    "_SEPARATOR_CANDIDATES": ("tuple", "(';', ',', '\\t', '|')"),
    "_WIDE_CSV_BLOCK_BYTES": ("int", "16777216"),
    "_WIDE_CSV_COLUMNS": ("int", "1000"),
    "_WIDE_ROW_GROUP_ROWS": ("int", "32768"),
}

METODOS = {
    "LakeWriter": {
        "__init__": (
            "function",
            "(self, dataset_dir: 'Path', descriptor: "
            "'DatasetDescriptor', *, force: 'bool' = False, "
            "max_part_bytes: 'int | None' = None, "
            "converter_revision: 'int | None' = None, "
            "if_converter_older: 'bool | None' = None) -> "
            "'None'",
        ),
        "_apply_listing": (
            "function",
            "(self, before: 'Mapping[str, tuple[int, "
            "int]]', after: 'Mapping[str, tuple[int, "
            "int]]') -> 'None'",
        ),
        "_cast_staged": (
            "staticmethod",
            "(conn, label: 'str', path: 'Path', present: "
            "'dict[str, str]', targets: 'dict[str, str]', "
            "fill: 'dict[str, str]') -> 'Path'",
        ),
        "_cleanup_staging": ("function", "(self, staging: 'Path') -> 'None'"),
        "_columns": (
            "function",
            "(self, conn, read: 'str', header: 'bool', names: "
            "'tuple[str, ...]', rename: 'dict[str, str]', "
            "required: 'tuple[str, ...]') -> 'list[tuple[str, "
            "str]]'",
        ),
        "_complete_candidates": (
            "function",
            "(self, raw: 'Path', member: 'str | "
            "None', contract_version: 'int | "
            "None', converter_version: 'str | "
            "None', converter: 'str | None', "
            "expected: 'Collection[str] | None', "
            "digest: 'str | None') -> "
            "'list[_OriginRecord]'",
        ),
        "_count_cast_nulls": (
            "function",
            "(self, conn, read: 'str', columns: "
            "'list[tuple[str, str]]', contract: "
            "'DataContract', partition_keys: "
            "'set[str] | None' = None, "
            "decimal_comma: 'bool' = True) -> "
            "'dict[str, int]'",
        ),
        "_current_records": (
            "function",
            "(self, raw: 'Path', member: 'str | "
            "None', contract_version: 'int | None', "
            "converter_version: 'str | None', "
            "converter: 'str | None', digest: 'str | "
            "None' = None) -> 'list[_OriginRecord] | "
            "None'",
        ),
        "_declared": (
            "function",
            "(self, origin_outputs: 'Collection[str] | "
            "None', partitions: 'Mapping[str, Any]', key: "
            "'str') -> 'tuple[str, ...] | None'",
        ),
        "_declared_candidates": (
            "function",
            "(self, raw: 'Path', member: 'str | "
            "None', contract_version: 'int | "
            "None', converter_version: 'str | "
            "None', converter: 'str | None', "
            "digest: 'str | None') -> "
            "'list[_OriginRecord]'",
        ),
        "_drop_origin_file": ("function", "(self, path: 'str') -> 'None'"),
        "_duck": (
            "function",
            "(self, temp_dir: 'Path') -> 'AbstractContextManager[Any]'",
        ),
        "_duckdb_convert": (
            "function",
            "(self, src: 'Path', target: 'Path', key: "
            "'str', digest: 'str', staging: 'Path', *, "
            "origin: 'Path | None' = None, partitions: "
            "'dict[str, Any]', separator: 'str', "
            "encoding: 'str', header: 'bool', names: "
            "'tuple[str, ...]', rename: 'dict[str, "
            "str]', required: 'tuple[str, ...]', "
            "contract: 'DataContract | None', "
            "converter: 'str', quote: 'str | None' = "
            "None, escape: 'str | None' = None, "
            "parallel: 'bool' = True, skip: 'int' = 0, "
            "decimal_comma: 'bool' = True, members: "
            "'str | None' = None, origin_outputs: "
            "'Collection[str] | None' = None) -> "
            "'LakeWriteResult'",
        ),
        "_forget_origins": ("function", "(self, directory: 'Path') -> 'None'"),
        "_group_convert": (
            "function",
            "(self, plan: '_GroupPlan', staging: "
            "'Path', *, partitions: 'dict[str, Any]', "
            "converter: 'str', contract_version: 'int | "
            "None', converter_version: 'str | None', "
            "sort_by: 'list[str]', schema: "
            "'Mapping[str, str | pl.DataType] | None', "
            "member_stats: 'bool' = False) -> "
            "'GroupWriteResult'",
        ),
        "_group_state": (
            "function",
            "(self, target: 'Path', group_key: 'str', "
            "columns: 'list[str]') -> '_GroupState'",
        ),
        "_in_scope": (
            "function",
            "(self, path: 'Path', wanted: 'Mapping[str, str]') -> 'bool'",
        ),
        "_member_convert": (
            "function",
            "(self, data: 'pl.DataFrame | "
            "pl.LazyFrame', src: 'Path', key: 'str', "
            "digest: 'str', path: 'Path', staging: "
            "'Path', *, group_key: 'str', partitions: "
            "'dict[str, Any]', member_columns: "
            "'dict[str, str]', converter: 'str', "
            "contract_version: 'int | None' = None, "
            "converter_version: 'str | None' = None, "
            "origin_outputs: 'tuple[str, ...] | None' "
            "= None, contract: 'DataContract | None' = "
            "None, period: 'str | None' = None) -> "
            "'LakeWriteResult'",
        ),
        "_metadata": (
            "function",
            "(self, key: 'str', src: 'Path | None', digest: "
            "'str | None', contract: 'DataContract | None', "
            "converter: 'str', origin_outputs: "
            "'Collection[str] | None' = None) -> 'dict[str, "
            "str]'",
        ),
        "_min_revision": ("property", "(self) -> 'int | None'"),
        "_move": ("function", "(self, tmp: 'Path', final: 'Path') -> 'None'"),
        "_origin_records": ("function", "(self, name: 'str') -> 'list[_OriginRecord]'"),
        "_own_connection": ("staticmethod", "(temp_dir: 'Path') -> 'Iterator[Any]'"),
        "_partition_types": (
            "function",
            "(self, partitions: 'Mapping[str, Any] | None') -> 'dict[str, str]'",
        ),
        "_plan_group": (
            "function",
            "(self, group_key: 'str', members: "
            "'Sequence[GroupMember]', partitions: "
            "'dict[str, Any]', contract_version: 'int | "
            "None', converter_version: 'str | None', "
            "prune: 'bool', member_stats: 'bool' = False) "
            "-> '_GroupPlan'",
        ),
        "_polars_convert": (
            "function",
            "(self, data: 'pl.DataFrame | "
            "pl.LazyFrame', src: 'Path | None', "
            "target: 'Path', key: 'str', digest: 'str "
            "| None', staging: 'Path', contract: "
            "'DataContract | None', converter: 'str', "
            "partitions: 'dict[str, Any] | None' = "
            "None, origin_outputs: 'Collection[str] | "
            "None' = None, generated_from: 'str | None' = None) -> 'LakeWriteResult'",
        ),
        "_projected_columns": (
            "staticmethod",
            "(plan: '_GroupPlan', carried: "
            "'Sequence[str]', staged_desc: "
            "'Mapping[str, Mapping[str, str]]', "
            "schema: 'Mapping[str, str | "
            "pl.DataType] | None', present: "
            "'Mapping[str, str]') -> 'dict[str, "
            "str] | None'",
        ),
        "_publish": (
            "function",
            "(self, target: 'Path', key: 'str', staged: 'list[Path]') -> 'list[Path]'",
        ),
        "_read_origins": (
            "function",
            "(self, path: 'Path') -> 'list[tuple[str, _OriginRecord]]'",
        ),
        "_record_is_current": (
            "function",
            "(self, rec: '_OriginRecord', digest: "
            "'str', contract_version: 'int | None', "
            "converter_version: 'str | None', "
            "converter: 'str | None') -> 'bool'",
        ),
        "_remove_replaced": (
            "function",
            "(self, target: 'Path', group_key: 'str', "
            "outputs: 'list[Path]', replaces: "
            "'Sequence[str]', replace_partition: "
            "'bool') -> 'tuple[list[Path], "
            "list[Path]]'",
        ),
        "_rmdir_empty_partitions": ("function", "(self, directory: 'Path') -> 'None'"),
        "_save_descriptor": (
            "function",
            "(self, partitions: 'dict[str, Any]', "
            "contract: 'DataContract | None', "
            "converter: 'str') -> 'None'",
        ),
        "_select_list": (
            "function",
            "(self, columns: 'list[tuple[str, str]]', "
            "contract: 'DataContract | None', "
            "partition_keys: 'set[str] | None' = None, "
            "decimal_comma: 'bool' = True) -> 'str'",
        ),
        "_sets_are_complete": (
            "function",
            "(self, records: 'Sequence[_OriginRecord]') -> 'bool'",
        ),
        "_skip_if_current": (
            "function",
            "(self, target: 'Path', key: 'str', src: "
            "'Path | None', digest: 'str', contract: "
            "'DataContract | None', origin_outputs: "
            "'Collection[str] | None' = None) -> "
            "'LakeWriteResult | None'",
        ),
        "_stage_member": (
            "function",
            "(self, conn, data: 'MemberData', src: "
            "'Path', key: 'str', columns: 'dict[str, "
            "str]', types: 'Mapping[str, str]', "
            "partitions: 'Mapping[str, Any]', out: "
            "'Path', *, typed: 'bool' = False) -> "
            "'tuple[int, list[_PartitionClash]]'",
        ),
        "_staging_dir": ("function", "(self) -> 'Path'"),
        "_sync_origins": ("function", "(self) -> 'None'"),
        "_target": ("function", "(self, partitions: 'dict[str, Any]') -> 'Path'"),
        "_try_wide_csv_polars": (
            "function",
            "(self, files: 'list[Path]', src: "
            "'Path', target: 'Path', key: 'str', "
            "digest: 'str', staging: 'Path', *, "
            "partitions: 'dict[str, Any]', "
            "separator: 'str', encoding: 'str', "
            "header: 'bool', rename: 'dict[str, "
            "str]', required: 'tuple[str, ...]', "
            "contract: 'DataContract | None', "
            "converter: 'str', quote: 'str | "
            "None', escape: 'str | None', "
            "parallel: 'bool', skip: 'int', "
            "origin_outputs: 'Collection[str] | "
            "None') -> 'LakeWriteResult | None'",
        ),
        "_typed": (
            "staticmethod",
            "(columns: 'list[tuple[str, str]]', contract: "
            "'DataContract | None', partition_keys: 'set[str] | "
            "None' = None) -> 'list[tuple[str, str, str | "
            "None]]'",
        ),
        "_typed_select": (
            "function",
            "(self, conn, read: 'str', header: 'bool', "
            "names: 'tuple[str, ...]', contract: "
            "'DataContract', partitions: 'dict[str, "
            "Any]', partition_keys: 'set[str]', key: "
            "'str') -> 'tuple[str, dict[str, int], "
            "dict[str, Any], list[str], "
            "list[_PartitionClash]]'",
        ),
        "is_current": (
            "function",
            "(self, src: 'Path', *, partitions: 'dict[str, "
            "Any] | None' = None, file_key_name: 'str | "
            "None' = None, src_origin: 'Path | None' = "
            "None, contract: 'DataContract | None' = None, "
            "origin_outputs: 'Collection[str] | None' = "
            "None) -> 'bool'",
        ),
        "is_current_group": (
            "function",
            "(self, group_key: 'str', members: "
            "'Sequence[GroupMember]', *, partitions: "
            "'dict[str, Any] | None' = None, "
            "contract_version: 'int | None' = None, "
            "converter_version: 'str | None' = None, "
            "prune: 'bool' = True, member_stats: "
            "'bool' = False) -> 'bool'",
        ),
        "is_current_member": (
            "function",
            "(self, src: 'Path', *, group_key: "
            "'str', partitions: 'dict[str, Any] | "
            "None' = None, member_key: 'str | None' "
            "= None, contract_version: 'int | None' "
            "= None, converter_version: 'str | None' "
            "= None, origin_outputs: "
            "'Collection[str] | None' = None, "
            "contract: 'DataContract | None' = None) "
            "-> 'bool'",
        ),
        "origin_complete": (
            "function",
            "(self, raw: 'Path', *, member: 'str | "
            "None' = None, contract_version: 'int | "
            "None' = None, converter_version: 'str | "
            "None' = None, converter: 'str | None' = "
            "None, expected: 'Collection[str] | None' "
            "= None, digest: 'str | None' = None) -> "
            "'bool'",
        ),
        "origin_outputs": (
            "function",
            "(self, raw: 'Path', *, member: 'str | "
            "None' = None, contract_version: 'int | "
            "None' = None, converter_version: 'str | "
            "None' = None, converter: 'str | None' = "
            "None, expected: 'Collection[str] | None' = "
            "None, digest: 'str | None' = None) -> "
            "'list[str] | None'",
        ),
        "origin_recorded": (
            "function",
            "(self, raw: 'Path', *, member: 'str | "
            "None' = None, contract_version: 'int | "
            "None' = None, converter_version: 'str | "
            "None' = None, expected: 'Collection[str] "
            "| None' = None, digest: 'str | None' = "
            "None) -> 'bool'",
        ),
        "prune_outputs": (
            "function",
            "(self, keep_origins: 'Collection[str]', *, "
            "scope: 'Mapping[str, Any] | None' = None, "
            "dry_run: 'bool' = True, lock_timeout: "
            "'float | None' = None) -> "
            "'list[PrunedOutput]'",
        ),
        "session": ("function", "(self) -> 'Iterator[LakeWriter]'"),
        "write_duckdb": (
            "function",
            "(self, src: 'Path', *, partitions: "
            "'dict[str, Any] | None' = None, "
            "file_key_name: 'str | None' = None, "
            "src_origin: 'Path | None' = None, separator: "
            "'str' = ';', encoding: 'str' = 'utf-8', "
            "header: 'bool' = True, names: 'tuple[str, "
            "...]' = (), rename: 'dict[str, str] | None' "
            "= None, required: 'tuple[str, ...]' = (), "
            "contract: 'DataContract | None' = None, "
            "converter: 'str' = 'quantilica-analytics', "
            "quote: 'str | None' = None, escape: 'str | "
            "None' = None, parallel: 'bool' = True, skip: "
            "'int' = 0, decimal_comma: 'bool' = True, "
            "members: 'str | None' = None, "
            "origin_outputs: 'Collection[str] | None' = "
            "None) -> 'LakeWriteResult'",
        ),
        "write_group": (
            "function",
            "(self, group_key: 'str', members: "
            "'Sequence[GroupMember]', *, partitions: "
            "'dict[str, Any] | None' = None, converter: "
            "'str' = 'quantilica-analytics', "
            "contract_version: 'int | None' = None, "
            "converter_version: 'str | None' = None, "
            "prune: 'bool' = True, sort_by: 'Sequence[str] "
            "| None' = None, schema: 'Mapping[str, str | "
            "pl.DataType] | None' = None, replaces: "
            "'Sequence[str]' = (), replace_partition: "
            "'bool' = False, member_stats: 'bool' = False) "
            "-> 'GroupWriteResult'",
        ),
        "write_member": (
            "function",
            "(self, data: 'pl.DataFrame | pl.LazyFrame', "
            "src: 'Path', *, group_key: 'str', "
            "partitions: 'dict[str, Any] | None' = None, "
            "member_columns: 'Mapping[str, str] | None' = "
            "None, converter: 'str' = "
            "'quantilica-analytics', member_key: 'str | "
            "None' = None, contract_version: 'int | None' "
            "= None, converter_version: 'str | None' = "
            "None, origin_outputs: 'Collection[str] | "
            "None' = None, contract: 'DataContract | "
            "None' = None, period: 'str | date | None' = "
            "None) -> 'LakeWriteResult'",
        ),
        "write_polars": (
            "function",
            "(self, data: 'pl.DataFrame | pl.LazyFrame', "
            "src: 'Path | None', *, partitions: "
            "'dict[str, Any] | None' = None, "
            "file_key_name: 'str | None' = None, "
            "contract: 'DataContract | None' = None, "
            "converter: 'str' = 'quantilica-analytics', "
            "origin_outputs: 'Collection[str] | None' = "
            "None, generated_from: 'str | None' = None) -> 'LakeWriteResult'",
        ),
    },
    "SpecLakeConverter": {
        "__init__": (
            "function",
            "(self, source_id: 'str', specs: "
            "'Mapping[str, DatasetSpec]', *, version: "
            "'str' = '0.0.0', revision: 'int | None' = "
            "None) -> 'None'",
        ),
        "convert": (
            "function",
            "(self, input_dir: 'Path | str', lake_dir: "
            "'Path | str', *, datasets: 'list[str] | "
            "None' = None, force: 'bool' = False, "
            "if_converter_older: 'bool | None' = None) "
            "-> 'ConvertResult'",
        ),
        "datasets": ("function", "(self) -> 'list[str]'"),
    },
    "DatasetSpec": {
        "__init__": (
            "function",
            "(self, dataset_id: 'str', partition_keys: "
            "'tuple[str, ...]', partitions_from: "
            "'Callable[[Path], dict[str, str | int | "
            "None]]', reader: \"Literal['duckdb', "
            "'polars', 'fixed_width', 'parquet', "
            "'dbf']\" = 'duckdb', encoding: \"str | "
            "Literal['detect']\" = 'detect', separator: "
            "'str' = ';', header: 'bool' = True, "
            "decimal_comma: 'bool' = True, skip_until: 'str "
            "| None' = None, rename: 'Mapping[str, str]' = "
            "<factory>, required: 'tuple[str, ...]' = (), "
            "members: 'str | None' = None, contract: "
            "'DataContract | Callable[[], DataContract] | "
            "None' = None, normalize: 'Callable[[Path], "
            "Iterable[bytes]] | None' = None, fallback: "
            "'bool' = True, parallel: 'bool' = True, quote: "
            "'str | None' = None, escape: 'str | None' = None) "
            "-> None",
        ),
        "alias": ("property", "(self) -> 'str'"),
        "contract": ("NoneType", None),
        "decimal_comma": ("bool", None),
        "encoding": ("str", None),
        "escape": ("NoneType", None),
        "fallback": ("bool", None),
        "header": ("bool", None),
        "members": ("NoneType", None),
        "normalize": ("NoneType", None),
        "parallel": ("bool", None),
        "partition_types": ("property", "(self) -> 'dict[str, str]'"),
        "quote": ("NoneType", None),
        "reader": ("str", None),
        "required": ("tuple", None),
        "resolved_contract": ("function", "(self) -> 'DataContract | None'"),
        "separator": ("str", None),
        "skip_until": ("NoneType", None),
    },
    "GroupMember": {
        "__init__": (
            "function",
            "(self, src: 'Path', data: 'MemberData | "
            "Callable[[], MemberData]', key: 'str | None' = "
            "None, columns: 'Mapping[str, str]' = <factory>, "
            "sha256: 'str | None' = None, origin_outputs: "
            "'Collection[str] | None' = None, contract: "
            "'DataContract | None' = None, cast_nulls: "
            "'Mapping[str, int]' = <factory>, cast_report: "
            "'Mapping[str, Any]' = <factory>, "
            "missing_columns: 'Sequence[str]' = (), period: "
            "'str | date | None' = None) -> None",
        ),
        "contract": ("NoneType", None),
        "key": ("NoneType", None),
        "missing_columns": ("tuple", None),
        "origin_outputs": ("NoneType", None),
        "period": ("NoneType", None),
        "sha256": ("NoneType", None),
    },
    "ConvertResult": {
        "__init__": (
            "function",
            "(self, converted: 'int' = 0, skipped: 'int' = "
            "0, errors: 'list[str]' = <factory>, warnings: "
            "'list[str]' = <factory>) -> None",
        ),
        "converted": ("int", None),
        "skipped": ("int", None),
    },
    "LakeWriteResult": {
        "__init__": (
            "function",
            "(self, source_file: 'Path | None', outputs: "
            "'list[Path]', status: 'str', rows: 'int' = "
            "0, cast_nulls: 'dict[str, int]' = "
            "<factory>) -> None",
        ),
        "output": ("property", "(self) -> 'Path'"),
        "rows": ("int", None),
    },
    "GroupWriteResult": {
        "__init__": (
            "function",
            "(self, source_file: 'Path | None', "
            "outputs: 'list[Path]', status: 'str', "
            "rows: 'int' = 0, cast_nulls: 'dict[str, "
            "int]' = <factory>, written: 'list[str]' = "
            "<factory>, kept: 'list[str]' = <factory>, "
            "removed: 'list[str]' = <factory>, "
            "replaced: 'list[Path]' = <factory>, "
            "not_replaced: 'list[Path]' = <factory>) -> "
            "None",
        ),
        "output": ("property", "(self) -> 'Path'"),
        "rows": ("int", None),
    },
    "PrunedOutput": {
        "__init__": (
            "function",
            "(self, path: 'Path', origins: 'tuple[str, "
            "...]', removed: 'bool' = False) -> None",
        ),
        "removed": ("bool", None),
    },
    "DuckSource": {"__init__": ("function", "(self, sql: 'str') -> None")},
    "LakeError": {
        "__init__": ("wrapper_descriptor", "(self, /, *args, **kwargs)"),
        "add_note": ("method_descriptor", "(self, note, /)"),
        "args": ("getset_descriptor", None),
        "with_traceback": ("method_descriptor", "(self, tb, /)"),
    },
    "_DuckSession": {
        "__init__": ("function", "(self) -> 'None'"),
        "_prepare": ("function", "(self, temp_dir: 'Path') -> 'None'"),
        "close": ("function", "(self) -> 'None'"),
        "discard": ("function", "(self) -> 'None'"),
        "usable": ("function", "(self) -> 'bool'"),
        "use": ("function", "(self, temp_dir: 'Path') -> 'Iterator[Any]'"),
    },
    "_OriginRecord": {
        "__init__": (
            "function",
            "(self, path: 'Path', file_key: 'str | None', "
            "sha256: 'str | None', layout: 'str | None', "
            "converted_at: 'str | None', contract_version: "
            "'str | None', entry: 'Mapping[str, Any] | "
            "None', output_id: 'str | None' = None, "
            "outputs: 'tuple[str, ...] | None' = None, "
            "converter: 'str | None' = None, "
            "converter_revision: 'int' = 0) -> None",
        ),
        "converter": ("NoneType", None),
        "converter_revision": ("int", None),
        "output_id": ("NoneType", None),
        "outputs": ("NoneType", None),
    },
    "_GroupPlan": {
        "__init__": (
            "function",
            "(self, target: 'Path', group_key: 'str', state: "
            "'_GroupState', members: 'list[tuple[GroupMember, "
            "str, str]]', columns: 'list[str]', changed: "
            "'list[tuple[GroupMember, str, str]]', kept: "
            "'list[str]', carried: 'list[str]', orphans: "
            "'list[str]', blocked: 'bool' = False) -> None",
        ),
        "blocked": ("bool", None),
        "is_current": ("property", "(self) -> 'bool'"),
    },
    "_GroupState": {
        "__init__": (
            "function",
            "(self, members: 'dict[str, dict[str, Any]]' = "
            "<factory>, parts: 'list[Path]' = <factory>, "
            "usable: 'bool' = True, known: 'list[str]' = "
            "<factory>) -> None",
        ),
        "usable": ("bool", None),
    },
    "_PartitionClash": {
        "__init__": (
            "function",
            "(self, column: 'str', key: 'str', rename: "
            "'str | None', differing: 'int' = 0) -> "
            "None",
        ),
        "differing": ("int", None),
        "record": ("function", "(self) -> 'dict[str, str]'"),
    },
    "_DirListing": {
        "__init__": (
            "function",
            "(self, mtime_ns: 'int', trusted: 'bool', "
            "subdirs: 'tuple[str, ...]', files: 'dict[str, "
            "tuple[int, int]]') -> None",
        )
    },
}
