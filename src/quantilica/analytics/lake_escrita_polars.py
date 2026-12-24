"""Polars write path of :class:`~quantilica.analytics.lake.LakeWriter`."""

# The methods use state and methods that LakeWriter and the other mixins define.

from __future__ import annotations

import json
import logging
import math
from collections.abc import Collection
from pathlib import Path
from typing import Any, cast

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from quantilica.core.lake import file_key

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake_arquivos import (
    _polars_csv_encoding,
    _read_csv_header,
    _transcode_skip_header_latin1,
)
from quantilica.analytics.lake_duckdb import (
    _duckdb_type,
    _ident,
    _try_cast,
    _unique_names,
)
from quantilica.analytics.lake_estado import _EstadoDoEscritor
from quantilica.analytics.lake_fs import _rewrite_parquet_metadata, sha256_file
from quantilica.analytics.lake_modelo import (
    META_CAST_NULLS,
    META_CAST_REPORT,
    META_MISSING_COLUMNS,
    META_PARTITION_RENAMED,
    TMP_SUFFIX,
    LakeError,
    LakeWriteResult,
)
from quantilica.analytics.lake_nomes import RESERVADOS
from quantilica.analytics.lake_parquet import (
    parquet_options,
    plain_table,
    write_polars_parquet,
)
from quantilica.analytics.lake_particoes import (
    _arrow_batch_resolve_partitions,
    _duckdb_resolve_partitions,
    _fold,
    _PartitionClash,
    _polars_resolve_partitions,
    _renamed_footer,
    _renamed_record,
)
from quantilica.analytics.lake_scratch import dataset_lock
from quantilica.analytics.schema import CODE_CLEANINGS, DataContract, Field

logger = logging.getLogger("quantilica.analytics.lake")

#: Above this column count, DuckDB 2.x hits a severe stall in
#: ``COPY (SELECT * FROM read_csv(...)) TO ... (FORMAT PARQUET)`` (measured cliff
#: between 1,000 and 2,000 columns on 50k rows; hours and gigabytes of temp spill
#: on ``censo-escolar`` 2004-2006 with 3,260-3,808 columns). Single-file CSVs
#: (untyped or with a typed TOML contract) at or above this threshold are read
#: and written through Polars instead.
_WIDE_CSV_COLUMNS = 1_000

_WIDE_CSV_BLOCK_BYTES = 16 << 20

_WIDE_ROW_GROUP_ROWS = 32_768


class _EscritaPolarsMixin(_EstadoDoEscritor):
    """``write_polars`` and the Polars conversion (wide CSV included)."""

    def write_polars(
        self,
        data: pl.DataFrame | pl.LazyFrame,
        src: Path | None,
        *,
        partitions: dict[str, Any] | None = None,
        file_key_name: str | None = None,
        contract: DataContract | None = None,
        converter: str = "quantilica-analytics",
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult:
        """Write a DataFrame/LazyFrame that was read from ``src``.

        ``src`` is the raw file the data came from: it provides the
        ``sha256`` for idempotency (a skipped file never evaluates the plan),
        the default file key and the provenance sidecar. Without ``src``,
        ``file_key_name`` is required and the write is never skipped.

        A LazyFrame is streamed with ``sink_parquet`` (Polars falls back to
        the in-memory engine when the plan is not streamable). With
        ``max_part_bytes`` the frame is collected and split by rows, sized by
        its uncompressed estimate, so parts stay at or below the limit.

        A typed ``contract`` (:meth:`DataContract.from_toml`) renames and casts the
        frame as in :meth:`write_duckdb` (see :func:`lake_tipos.conform_polars`);
        for a LazyFrame the failure count is one more evaluation of the plan,
        before the sink. The types written are the contract's, with text as
        ``string`` (never ``large_string``).

        ``origin_outputs`` declares every output ``src`` produces in this dataset
        (one Parquet per year, say), as :func:`output_id` names them and this
        write's own included, and is recorded in the footer
        (``quantilica.origin_outputs``) so that :meth:`origin_complete` can tell
        a conversion that stopped halfway. Declare it before writing the first
        output and pass the same list to all of them. Without it nothing changes.
        A file already in the lake without that declaration (or with another) is
        not skipped, so the next write adds it.

        DuckDB matches column names without regard to case and would read the
        partition value in place of a data column that collides with a partition
        key, so the writer does not keep one under that name. A column that differs
        from the key only in case (``Ano``, ``ANO`` under ``ano=``; blanks count,
        as for DuckDB) is always renamed ``<name in lower case>_dado``, whatever its
        values, so that every file of a dataset has the same schema; with several,
        the names are numbered in the order of the original names (``ano_dado``,
        ``ano_dado_2``), per file: ``ano_dado`` can be ``ANO`` in one file and ``Ano``
        in another, and the footer note says which. A column
        named exactly like the key (``ano``) is dropped when every value equals the
        partition value, compared by the partition's type (numerically for numeric
        types, and for a numeric column against a varchar partition whose value is
        a number; as trimmed text otherwise; empty text and NaN are null), and renamed
        the same way, with a warning, when some value differs: that check is one
        extra aggregated pass over that column (for a LazyFrame, a second
        evaluation of the plan, streaming). Renames are recorded in the footer
        (``quantilica.partition_renamed``). The same holds for
        :meth:`write_duckdb`, :meth:`write_member` and :meth:`write_group`; the last
        two also drop, from the grouped file they rewrite, any column of the
        existing file that collides with a key (a file from before the rule).
        """
        partitions = dict(partitions or {})
        if src is None and not file_key_name:
            raise ValueError("file_key_name is required when src is None.")
        src = Path(src) if src is not None else None
        key = file_key_name or file_key(src)  # type: ignore[arg-type]
        digest = sha256_file(src) if src is not None else None
        declared = self._declared(origin_outputs, partitions, key)
        with dataset_lock(self.dataset_dir):
            target = self._target(partitions)
            if digest is not None:
                skipped = self._skip_if_current(
                    target, key, src, digest, contract, declared
                )
                if skipped:
                    return skipped
            if contract is not None and not contract.conformado:
                contract.validate(data)
            staging = self._staging_dir()
            try:
                result = self._polars_convert(
                    data,
                    src,
                    target,
                    key,
                    digest,
                    staging,
                    contract,
                    converter,
                    partitions=partitions,
                    origin_outputs=declared,
                )
            finally:
                self._cleanup_staging(staging)
            self._save_descriptor(partitions, contract, converter)
        logger.info("lake: %s -> %s (%d rows)", key, target, result.rows)
        return result

    def _try_wide_csv_polars(
        self,
        files: list[Path],
        src: Path,
        target: Path,
        key: str,
        digest: str,
        staging: Path,
        *,
        partitions: dict[str, Any],
        separator: str,
        encoding: str,
        header: bool,
        rename: dict[str, str],
        required: tuple[str, ...],
        contract: DataContract | None,
        converter: str,
        quote: str | None,
        escape: str | None,
        parallel: bool,
        skip: int,
        origin_outputs: Collection[str] | None,
    ) -> LakeWriteResult | None:
        """Convert an ultra-wide single CSV by streaming ``pyarrow.csv`` batches.

        Avoids both the DuckDB 2.x wide-CSV stall and Polars' multi-GB ``Utf8View``
        buffer allocation on wide files. Supports untyped CSVs and typed TOML
        contracts; returns ``None`` when the input should stay on DuckDB.
        """
        typed = contract is not None and contract.conformado
        if (
            (contract is not None and not typed)
            or self.max_part_bytes is not None
            or not header
            or len(files) != 1
            or len(separator) != 1
            or not parallel
            or quote == ""
        ):
            return None
        quote_char = '"' if quote is None else quote
        if len(quote_char) != 1 or (escape is not None and escape != quote_char):
            return None
        polars_enc = _polars_csv_encoding(encoding)
        if polars_enc is None:
            return None
        path = files[0]
        raw_header = _read_csv_header(
            path,
            separator=separator,
            encoding=polars_enc,
            skip=skip,
            quote=quote_char,
        )
        if raw_header is None or len(raw_header) < _WIDE_CSV_COLUMNS:
            return None
        if typed:
            # Preserve exact header spelling (case, accents, punctuation) so
            # ``match_columns`` tie-breaking matches DuckDB; let DuckDB handle
            # literal duplicate header strings.
            if len(set(raw_header)) != len(raw_header):
                return None
            out_cols = raw_header
        else:
            out_cols = [rename.get(n, n) for n in _unique_names(raw_header)]
            missing_req = [c for c in required if c not in out_cols]
            if missing_req:
                raise LakeError(
                    f"Unexpected header in {self.descriptor.source_id}/"
                    f"{self.descriptor.dataset_id}: missing {missing_req} "
                    f"(columns: {out_cols[:6]}...)"
                )
        partition_keys = set(self.descriptor.partition_keys) | set(partitions.keys())
        if typed:
            assert contract is not None
            try:
                lake_tipos.match_columns(
                    contract, out_cols, partition_keys=partition_keys
                )
            except lake_tipos.TiposError as exc:
                raise LakeError(str(exc)) from exc
        logger.info(
            "lake: %s has %d columns (>= %d); streaming %s CSV via PyArrow",
            key,
            len(out_cols),
            _WIDE_CSV_COLUMNS,
            "typed" if typed else "untyped",
        )
        import pyarrow.csv as pa_csv

        tmp_utf8: Path | None = None
        tmp_out = staging / f"{key}.parquet{TMP_SUFFIX}"
        try:
            if polars_enc == "latin1":
                tmp_utf8 = staging / f"{key}.wide.utf8.csv"
                _transcode_skip_header_latin1(path, tmp_utf8, skip_lines=skip + 1)
                csv_in = tmp_utf8
                reader_skip = 0
            else:
                csv_in = path
                reader_skip = skip + 1

            part_types = self._partition_types(partitions)
            options = parquet_options()
            base_meta = self._metadata(
                key,
                src,
                digest,
                contract if typed else None,
                converter,
                origin_outputs,
            )
            force_keep: set[str] = set()
            for _attempt in range(2):
                retry = False
                writer: pq.ParquetWriter | None = None
                target_schema: pa.Schema | None = None
                pending: list[pa.Table] = []
                pending_rows = 0
                rg_target = min(options.row_group_size, _WIDE_ROW_GROUP_ROWS)
                rows = 0
                total_stats: dict[str, tuple[int, int]] = {}
                total_examples: dict[str, list[str]] = {}
                missing_cols: list[str] = []
                extra_fields: dict[str, Field] = {}
                clash_totals: dict[tuple[str, str, str | None], int] = {}
                try:
                    reader = pa_csv.open_csv(
                        csv_in,
                        read_options=pa_csv.ReadOptions(
                            column_names=out_cols,
                            skip_rows=reader_skip,
                            block_size=_WIDE_CSV_BLOCK_BYTES,
                            use_threads=True,
                        ),
                        parse_options=pa_csv.ParseOptions(
                            delimiter=separator, quote_char=quote_char
                        ),
                        convert_options=pa_csv.ConvertOptions(
                            column_types={c: pa.string() for c in out_cols},
                            null_values=[""],
                            strings_can_be_null=True,
                            quoted_strings_can_be_null=True,
                        ),
                    )
                    for batch in reader:
                        if typed:
                            assert contract is not None
                            df_batch = cast(pl.DataFrame, pl.from_arrow(batch))
                            (
                                df_typed,
                                b_stats,
                                b_examples,
                                missing_cols,
                                extra_fields,
                            ) = lake_tipos._conform_polars_eager_stats(
                                df_batch, contract, partition_keys=partition_keys
                            )
                            del df_batch
                            for col_name, (f_n, t_n) in b_stats.items():
                                pf, pt = total_stats.get(col_name, (0, 0))
                                total_stats[col_name] = (pf + f_n, pt + t_n)
                            for col_name, exs in b_examples.items():
                                cur = total_examples.setdefault(col_name, [])
                                for ex in exs:
                                    if ex not in cur and len(cur) < lake_tipos.EXAMPLES:
                                        cur.append(ex)
                            tbl = plain_table(df_typed.to_arrow())
                            del df_typed
                        else:
                            tbl = plain_table(pa.Table.from_batches([batch]))
                        if partition_keys:
                            tbl, b_clashes = _arrow_batch_resolve_partitions(
                                tbl,
                                partitions,
                                part_types,
                                force_keep=force_keep,
                                label=key,
                            )
                            new_keep = {
                                cl.column
                                for cl in b_clashes
                                if cl.column == cl.key and cl.rename is not None
                            }
                            if target_schema is None:
                                force_keep |= new_keep
                            elif new_keep - force_keep and any(
                                c not in target_schema.names
                                for c in (cl.rename for cl in b_clashes if cl.rename)
                            ):
                                force_keep |= new_keep
                                retry = True
                                break
                            for cl in b_clashes:
                                ck = (cl.column, cl.key, cl.rename)
                                clash_totals[ck] = (
                                    clash_totals.get(ck, 0) + cl.differing
                                )
                        if tbl.num_columns == 0:
                            raise LakeError(
                                "No payload columns left to write after dropping "
                                f"partition keys {partition_keys}"
                            )
                        if target_schema is None:
                            init_meta = dict(base_meta)
                            if missing_cols:
                                init_meta[META_MISSING_COLUMNS] = json.dumps(
                                    missing_cols
                                )
                            target_schema = tbl.schema.with_metadata(
                                {k.encode(): v.encode() for k, v in init_meta.items()}
                            )
                        pending.append(tbl.cast(target_schema))
                        pending_rows += tbl.num_rows
                        rows += tbl.num_rows
                        del tbl
                        if pending_rows >= rg_target:
                            if writer is None:
                                writer = pq.ParquetWriter(
                                    tmp_out, target_schema, **options.pyarrow()
                                )
                            writer.write_table(
                                pa.concat_tables(pending),
                                row_group_size=options.row_group_size,
                            )
                            pending.clear()
                            pending_rows = 0
                    if not retry and pending:
                        assert target_schema is not None
                        if writer is None:
                            writer = pq.ParquetWriter(
                                tmp_out, target_schema, **options.pyarrow()
                            )
                        writer.write_table(
                            pa.concat_tables(pending),
                            row_group_size=options.row_group_size,
                        )
                        pending.clear()
                        pending_rows = 0
                except pa.ArrowInvalid as exc:
                    if "Empty CSV file" in str(exc) and rows == 0:
                        if writer is not None:
                            writer.close()
                            writer = None
                        tmp_out.unlink(missing_ok=True)
                        empty = pl.DataFrame(schema={c: pl.String for c in out_cols})
                        return self._polars_convert(
                            empty,
                            src,
                            target,
                            key,
                            digest,
                            staging,
                            contract if typed else None,
                            converter,
                            partitions=partitions,
                            origin_outputs=origin_outputs,
                        )
                    raise
                finally:
                    pending.clear()
                    if writer is not None:
                        writer.close()
                        writer = None
                if retry:
                    tmp_out.unlink(missing_ok=True)
                    continue
                if rows == 0:
                    tmp_out.unlink(missing_ok=True)
                    empty = pl.DataFrame(schema={c: pl.String for c in out_cols})
                    return self._polars_convert(
                        empty,
                        src,
                        target,
                        key,
                        digest,
                        staging,
                        contract if typed else None,
                        converter,
                        partitions=partitions,
                        origin_outputs=origin_outputs,
                    )
                cast_nulls: dict[str, int] = {}
                final_meta = dict(base_meta)
                if missing_cols:
                    final_meta[META_MISSING_COLUMNS] = json.dumps(missing_cols)
                if typed and total_stats:
                    assert contract is not None
                    try:
                        cast_nulls = lake_tipos.check_failures(
                            contract,
                            total_stats,
                            lambda name, ex=total_examples: ex.get(name, []),
                            extra_fields,
                        )
                    except lake_tipos.TiposError as exc:
                        tmp_out.unlink(missing_ok=True)
                        raise LakeError(str(exc)) from exc
                    rep = {
                        k: v
                        for k, v in lake_tipos.cast_report(
                            contract, total_stats, extra_fields
                        ).items()
                        if k in cast_nulls
                    }
                    if cast_nulls:
                        final_meta[META_CAST_NULLS] = json.dumps(
                            cast_nulls, sort_keys=True
                        )
                    if rep:
                        final_meta[META_CAST_REPORT] = json.dumps(rep, sort_keys=True)
                all_clashes = [
                    _PartitionClash(col, k, ren, n)
                    for (col, k, ren), n in clash_totals.items()
                ]
                renamed = _renamed_footer([_renamed_record(all_clashes)])
                if renamed:
                    final_meta[META_PARTITION_RENAMED] = renamed
                if (
                    META_CAST_NULLS in final_meta
                    or META_CAST_REPORT in final_meta
                    or META_PARTITION_RENAMED in final_meta
                ):
                    _rewrite_parquet_metadata(tmp_out, final_meta)
                target.mkdir(parents=True, exist_ok=True)
                outputs = self._publish(target, key, [tmp_out])
                return LakeWriteResult(src, outputs, "converted", int(rows), cast_nulls)
            raise LakeError(f"{key}: repeated partition clash retry")
        except BaseException:
            tmp_out.unlink(missing_ok=True)
            raise
        finally:
            if tmp_utf8 is not None:
                tmp_utf8.unlink(missing_ok=True)

    def _typed_select(
        self,
        conn,
        read: str,
        header: bool,
        names: tuple[str, ...],
        contract: DataContract,
        partitions: dict[str, Any],
        partition_keys: set[str],
        key: str,
    ) -> tuple[str, dict[str, int], dict[str, Any], list[str], list[_PartitionClash]]:
        """Query that conforms the CSV to a typed contract, and what it found.

        Returns ``(query, cast_nulls, cast_report, missing, partition clashes)``.
        The columns are matched to the contract by ``nome_na_fonte``; each is cleaned
        (sentinels), parsed and counted for failures (one extra pass over the
        input) before anything is written, and a column over its
        ``max_invalid_frac`` raises :class:`LakeError`.
        """
        raw = (
            list(names)
            if not header
            else [
                r[0] for r in conn.execute(f"DESCRIBE SELECT * FROM {read}").fetchall()
            ]
        )
        try:
            match = lake_tipos.match_columns(
                contract, raw, partition_keys=partition_keys
            )
        except lake_tipos.TiposError as exc:
            raise LakeError(str(exc)) from exc
        fields = {src: f for src, f in match.pairs if src is not None}
        pairs = [(src, f.name) for src, f in match.pairs if src is not None]
        pairs += match.extras
        clashes: list[_PartitionClash] = []
        if partition_keys:
            pairs, clashes = _duckdb_resolve_partitions(
                conn,
                read,
                pairs,
                partitions,
                self._partition_types(partitions),
                label=key,
            )
        out_of = dict(pairs)
        inner: list[str] = []
        outer: list[str] = []
        tried: list[tuple[str, Any, str]] = []  # (output name, field, inner alias)
        alias_of: dict[str, str] = {}
        for i, (src, _) in enumerate(pairs):
            alias = f"c{i}"
            alias_of[src] = alias
            f = fields.get(src)
            if f is None:  # an extra column kept as text
                inner.append(f"{_ident(src)} AS {_ident(alias)}")
            else:
                inner.append(
                    f"{lake_tipos.sql_clean(f, _ident(src))} AS {_ident(alias)}"
                )
        for src, f in match.pairs:
            if src is None:
                continue
            if src not in out_of:  # dropped: it repeats the partition value
                continue
            alias = alias_of[src]
            value = lake_tipos.sql_parse(f, _ident(alias))
            outer.append(f"{value} AS {_ident(out_of[src])}")
            if f.tipo != "string" or f.limpeza in CODE_CLEANINGS:
                tried.append((f.name, f, alias))
        for src, _ in match.extras:
            if src in out_of:
                outer.append(f"{_ident(alias_of[src])} AS {_ident(out_of[src])}")
        # Reserved columns (geometry, bbox, origin) go through under their reserved
        # name, last: ``bbox_*`` is read as float64 (failures counted like any
        # column), text stays text, and a WKB cannot come out of a CSV.
        extra_fields: dict[str, Field] = {}
        for i, (src, name) in enumerate(match.reserved):
            kind = RESERVADOS[name]
            if kind == "binary":
                raise LakeError(
                    f"{name} precisa ser binário; o conversor deve decodificar o "
                    f"WKB antes (a coluna {src!r} do arquivo é texto)"
                )
            alias = f"r{i}"
            if kind == "float64":
                rf = lake_tipos.reserved_field(name)
                assert rf is not None
                extra_fields[name] = rf
                inner.append(
                    f"{lake_tipos.sql_clean(rf, _ident(src))} AS {_ident(alias)}"
                )
                outer.append(
                    f"{lake_tipos.sql_parse(rf, _ident(alias))} AS {_ident(name)}"
                )
                tried.append((name, rf, alias))
            else:
                inner.append(f"{_ident(src)} AS {_ident(alias)}")
                outer.append(f"{_ident(alias)} AS {_ident(name)}")
        if not outer:
            raise LakeError(
                "No payload columns left to write after dropping partition "
                f"keys {partition_keys}"
            )
        base = f"(SELECT {', '.join(inner)} FROM {read})"
        cast_nulls: dict[str, int] = {}
        report: dict[str, Any] = {}
        if tried:
            counts = ", ".join(
                f"count(*) FILTER (WHERE {_ident(a)} IS NOT NULL AND "
                f"{lake_tipos.sql_parse(f, _ident(a))} IS NULL), count({_ident(a)})"
                for _, f, a in tried
            )
            row = conn.execute(f"SELECT {counts} FROM {base}").fetchone()
            stats = {
                name: (int(row[2 * j]), int(row[2 * j + 1]))
                for j, (name, _, _) in enumerate(tried)
            }
            by_name = {name: (f, a) for name, f, a in tried}

            src_of = {a: s for s, a in alias_of.items()}

            def examples(name: str) -> list[str]:
                f, a = by_name[name]
                if f.remover_prefixo or f.remover_sufixo:
                    # the value as the source wrote it, not without its literals
                    s = _ident(src_of[a])
                    clean = lake_tipos.sql_clean(f, s)
                    rows = conn.execute(
                        f"SELECT DISTINCT {s} FROM {read} WHERE {clean} IS NOT NULL "
                        f"AND {lake_tipos.sql_parse(f, clean)} IS NULL "
                        f"LIMIT {lake_tipos.EXAMPLES}"
                    ).fetchall()
                    return [r[0] for r in rows]
                rows = conn.execute(
                    f"SELECT DISTINCT {_ident(a)} FROM {base} "
                    f"WHERE {_ident(a)} IS NOT NULL AND "
                    f"{lake_tipos.sql_parse(f, _ident(a))} IS NULL "
                    f"LIMIT {lake_tipos.EXAMPLES}"
                ).fetchall()
                return [r[0] for r in rows]

            try:
                cast_nulls = lake_tipos.check_failures(
                    contract, stats, examples, extra_fields
                )
            except lake_tipos.TiposError as exc:
                raise LakeError(str(exc)) from exc
            report = {
                k: v
                for k, v in lake_tipos.cast_report(
                    contract, stats, extra_fields
                ).items()
                if k in cast_nulls
            }
        query = f"SELECT {', '.join(outer)} FROM {base}"
        return query, cast_nulls, report, list(match.missing), clashes

    def _columns(
        self,
        conn,
        read: str,
        header: bool,
        names: tuple[str, ...],
        rename: dict[str, str],
        required: tuple[str, ...],
    ) -> list[tuple[str, str]]:
        """``(source column, output column)`` pairs, validating ``required``."""
        if not header:
            return [(n, n) for n in names]
        raw = [r[0] for r in conn.execute(f"DESCRIBE SELECT * FROM {read}").fetchall()]
        out = [rename.get(n, n) for n in _unique_names(raw)]
        missing = [c for c in required if c not in out]
        if missing:
            raise LakeError(
                f"Unexpected header in {self.descriptor.source_id}/"
                f"{self.descriptor.dataset_id}: missing {missing} "
                f"(columns: {out[:6]}...)"
            )
        return list(zip(raw, out, strict=True))

    @staticmethod
    def _typed(
        columns: list[tuple[str, str]],
        contract: DataContract | None,
        partition_keys: set[str] | None = None,
    ) -> list[tuple[str, str, str | None]]:
        """``(source, output, duckdb type or None)`` for each column."""
        types: dict[str, str] = {}
        if contract is not None:
            present = {out for _, out in columns}
            ignored = {_fold(k) for k in partition_keys or ()}
            absent = [
                f.name
                for f in contract.fields
                if f.required and f.name not in present and _fold(f.name) not in ignored
            ]
            if absent:
                raise LakeError(f"Contract {contract.dataset_id}: missing {absent}")
            types = {
                f.name: _duckdb_type(f.dtype)
                for f in contract.fields
                if f.name in present
            }
        return [(src, out, types.get(out)) for src, out in columns]

    def _select_list(
        self,
        columns: list[tuple[str, str]],
        contract: DataContract | None,
        partition_keys: set[str] | None = None,
        decimal_comma: bool = True,
    ) -> str:
        parts = []
        for src, out, duck in self._typed(
            columns, contract, partition_keys=partition_keys
        ):
            expr = (
                _ident(src)
                if duck in (None, "VARCHAR")
                else _try_cast(src, duck, decimal_comma=decimal_comma)
            )
            parts.append(f"{expr} AS {_ident(out)}")
        return ", ".join(parts)

    def _count_cast_nulls(
        self,
        conn,
        read: str,
        columns: list[tuple[str, str]],
        contract: DataContract,
        partition_keys: set[str] | None = None,
        decimal_comma: bool = True,
    ) -> dict[str, int]:
        typed = [
            (src, out, duck)
            for src, out, duck in self._typed(
                columns, contract, partition_keys=partition_keys
            )
            if duck not in (None, "VARCHAR")
        ]
        if not typed:
            return {}
        counts = ", ".join(
            f"count(*) FILTER (WHERE {_ident(src)} IS NOT NULL "
            f"AND {_try_cast(src, duck, decimal_comma=decimal_comma)} IS NULL)"
            for src, _, duck in typed
        )
        row = conn.execute(f"SELECT {counts} FROM {read}").fetchone()
        return {out: int(n) for (_, out, _), n in zip(typed, row, strict=True)}

    # -- Polars engine --

    def _polars_convert(
        self,
        data: pl.DataFrame | pl.LazyFrame,
        src: Path | None,
        target: Path,
        key: str,
        digest: str | None,
        staging: Path,
        contract: DataContract | None,
        converter: str,
        partitions: dict[str, Any] | None = None,
        origin_outputs: Collection[str] | None = None,
    ) -> LakeWriteResult:
        partition_keys = set(self.descriptor.partition_keys)
        if partitions:
            partition_keys.update(partitions.keys())
        cast_nulls: dict[str, int] = {}
        cast_report: dict[str, Any] = {}
        missing: list[str] = []
        if contract is not None and contract.conformado:
            try:
                conformed = lake_tipos.conform_polars(
                    data, contract, partition_keys=partition_keys
                )
            except lake_tipos.TiposError as exc:
                raise LakeError(str(exc)) from exc
            data, cast_nulls, cast_report, missing = (
                conformed.data,
                conformed.cast_nulls,
                conformed.cast_report,
                conformed.missing,
            )
        clashes: list[_PartitionClash] = []
        if partition_keys:
            data, clashes = _polars_resolve_partitions(
                data, partitions or {}, self._partition_types(partitions), label=key
            )
        remaining_cols = (
            data.collect_schema().names()
            if isinstance(data, pl.LazyFrame)
            else data.columns
        )
        if not remaining_cols:
            raise LakeError(
                "No payload columns left to write after dropping partition "
                f"keys {partition_keys}"
            )
        meta = self._metadata(key, src, digest, contract, converter, origin_outputs)
        if cast_nulls:
            meta[META_CAST_NULLS] = json.dumps(cast_nulls, sort_keys=True)
        if cast_report:
            meta[META_CAST_REPORT] = json.dumps(cast_report, sort_keys=True)
        if missing:
            meta[META_MISSING_COLUMNS] = json.dumps(missing)
        if renamed := _renamed_footer([_renamed_record(clashes)]):
            meta[META_PARTITION_RENAMED] = renamed
        target.mkdir(parents=True, exist_ok=True)
        if self.max_part_bytes is None:
            tmp_out = staging / f"{key}.parquet{TMP_SUFFIX}"
            try:
                rows = write_polars_parquet(data, tmp_out, meta)
                outputs = self._publish(target, key, [tmp_out])
            except BaseException:
                tmp_out.unlink(missing_ok=True)
                raise
        else:
            frame = data.collect() if isinstance(data, pl.LazyFrame) else data
            rows = frame.height
            chunks = max(1, math.ceil(frame.estimated_size() / self.max_part_bytes))
            size = max(1, math.ceil(rows / chunks))
            staged = []
            for i, offset in enumerate(range(0, max(rows, 1), size), 1):
                path = staging / f"{key}-{i:03d}.parquet{TMP_SUFFIX}"
                write_polars_parquet(frame.slice(offset, size), path, meta)
                staged.append(path)
            outputs = self._publish(target, key, staged)
        return LakeWriteResult(src, outputs, "converted", int(rows), cast_nulls)
