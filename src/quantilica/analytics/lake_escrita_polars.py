"""Polars write path of :class:`~quantilica.analytics.lake.LakeWriter`."""

# The methods use state and methods that LakeWriter and the other mixins define.

from __future__ import annotations

import json
import logging
import math
from collections.abc import Collection
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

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
    META_GENERATED_FROM,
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

if TYPE_CHECKING:
    from quantilica.core.lake import DatasetDescriptor

    from quantilica.analytics.lake_parquet import ParquetOptions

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


@dataclass(frozen=True, slots=True)
class _OpcoesCsv:
    """How ``write_duckdb`` was told to read the CSV."""

    separator: str
    encoding: str
    header: bool
    quote: str | None
    escape: str | None
    parallel: bool
    skip: int


@dataclass(frozen=True, slots=True)
class _EntradaLarga:
    """The one CSV the wide path takes: its file, Polars encoding, quote and header."""

    path: Path
    polars_enc: str
    quote_char: str
    raw_header: list[str]
    typed: bool


@dataclass(frozen=True, slots=True)
class _ParamsLargo:
    """Everything the streaming of a wide CSV takes, fixed before it starts."""

    entrada: _EntradaLarga
    opcoes: _OpcoesCsv
    out_cols: list[str]
    src: Path
    target: Path
    key: str
    digest: str
    staging: Path
    partitions: dict[str, Any]
    partition_keys: set[str]
    contract: DataContract | None
    converter: str
    origin_outputs: Collection[str] | None


@dataclass(slots=True)
class _TentativaLarga:
    """What one pass over the wide CSV accumulates."""

    rg_target: int
    writer: pq.ParquetWriter | None = None
    target_schema: pa.Schema | None = None
    pending: list[pa.Table] = field(default_factory=list)
    pending_rows: int = 0
    rows: int = 0
    total_stats: dict[str, tuple[int, int]] = field(default_factory=dict)
    total_examples: dict[str, list[str]] = field(default_factory=dict)
    missing_cols: list[str] = field(default_factory=list)
    extra_fields: dict[str, Field] = field(default_factory=dict)
    clash_totals: dict[tuple[str, str, str | None], int] = field(default_factory=dict)
    retry: bool = False

    def fechar(self) -> None:
        if self.writer is not None:
            self.writer.close()
            self.writer = None

    def somar_falhas(
        self,
        b_stats: dict[str, tuple[int, int]],
        b_examples: dict[str, list[str]],
    ) -> None:
        """Add one batch's cast failures and examples to the totals."""
        for col_name, (f_n, t_n) in b_stats.items():
            pf, pt = self.total_stats.get(col_name, (0, 0))
            self.total_stats[col_name] = (pf + f_n, pt + t_n)
        for col_name, exs in b_examples.items():
            cur = self.total_examples.setdefault(col_name, [])
            for ex in exs:
                if ex not in cur and len(cur) < lake_tipos.EXAMPLES:
                    cur.append(ex)


def _entrada_larga(
    files: list[Path],
    opcoes: _OpcoesCsv,
    contract: DataContract | None,
    max_part_bytes: int | None,
) -> _EntradaLarga | None:
    """The wide CSV to stream, or ``None`` when the input should stay on DuckDB."""
    typed = contract is not None and contract.conformado
    if (
        (contract is not None and not typed)
        or max_part_bytes is not None
        or not opcoes.header
        or len(files) != 1
        or len(opcoes.separator) != 1
        or not opcoes.parallel
        or opcoes.quote == ""
    ):
        return None
    quote_char = '"' if opcoes.quote is None else opcoes.quote
    if len(quote_char) != 1 or (
        opcoes.escape is not None and opcoes.escape != quote_char
    ):
        return None
    polars_enc = _polars_csv_encoding(opcoes.encoding)
    if polars_enc is None:
        return None
    path = files[0]
    raw_header = _read_csv_header(
        path,
        separator=opcoes.separator,
        encoding=polars_enc,
        skip=opcoes.skip,
        quote=quote_char,
    )
    if raw_header is None or len(raw_header) < _WIDE_CSV_COLUMNS:
        return None
    return _EntradaLarga(path, polars_enc, quote_char, raw_header, typed)


def _colunas_largas(
    entrada: _EntradaLarga,
    rename: dict[str, str],
    required: tuple[str, ...],
    descriptor: DatasetDescriptor,
) -> list[str] | None:
    """Output column names; ``None`` leaves a typed repeated header to DuckDB."""
    if entrada.typed:
        # Preserve exact header spelling (case, accents, punctuation) so
        # ``match_columns`` tie-breaking matches DuckDB; let DuckDB handle
        # literal duplicate header strings.
        if len(set(entrada.raw_header)) != len(entrada.raw_header):
            return None
        return entrada.raw_header
    out_cols = [rename.get(n, n) for n in _unique_names(entrada.raw_header)]
    missing_req = [c for c in required if c not in out_cols]
    if missing_req:
        raise LakeError(
            f"Unexpected header in {descriptor.source_id}/"
            f"{descriptor.dataset_id}: missing {missing_req} "
            f"(columns: {out_cols[:6]}...)"
        )
    return out_cols


def _casar_contrato(
    contract: DataContract, out_cols: list[str], partition_keys: set[str]
) -> DataContract:
    """Check the header against the contract; the contract with its series resolved."""
    try:
        match = lake_tipos.match_columns(
            contract, out_cols, partition_keys=partition_keys
        )
        return match.contract
    except lake_tipos.TiposError as exc:
        raise LakeError(str(exc)) from exc


class _CsvLargo:
    """Streams one ultra-wide CSV into one Parquet through ``pyarrow.csv``."""

    def __init__(self, escritor: _EscritaPolarsMixin, params: _ParamsLargo) -> None:
        self.escritor = escritor
        self.p = params
        self.contract = params.contract if params.entrada.typed else None
        self.tmp_out = params.staging / f"{params.key}.parquet{TMP_SUFFIX}"
        self.tmp_utf8: Path | None = None
        self.csv_in: Path
        self.reader_skip: int
        self.part_types: dict[str, str]
        self.options: ParquetOptions
        self.base_meta: dict[str, str]

    def converter(self) -> LakeWriteResult:
        try:
            self._preparar()
            force_keep: set[str] = set()
            # Each restart adds a partition key to ``force_keep``: one per key, at most.
            for _passada in range(len(self.part_types) + 1):
                saida = self._tentar(force_keep)
                if isinstance(saida, LakeWriteResult):
                    return saida
                if saida.retry:
                    self.tmp_out.unlink(missing_ok=True)
                    continue
                if saida.rows == 0:
                    self.tmp_out.unlink(missing_ok=True)
                    return self._vazio()
                return self._finalizar(saida)
            raise LakeError(f"{self.p.key}: partition clash restarts did not converge")
        except BaseException:
            self.tmp_out.unlink(missing_ok=True)
            raise
        finally:
            if self.tmp_utf8 is not None:
                self.tmp_utf8.unlink(missing_ok=True)

    def _preparar(self) -> None:
        p = self.p
        if p.entrada.polars_enc == "latin1":
            self.tmp_utf8 = p.staging / f"{p.key}.wide.utf8.csv"
            _transcode_skip_header_latin1(
                p.entrada.path, self.tmp_utf8, skip_lines=p.opcoes.skip + 1
            )
            self.csv_in = self.tmp_utf8
            self.reader_skip = 0
        else:
            self.csv_in = p.entrada.path
            self.reader_skip = p.opcoes.skip + 1
        self.part_types = self.escritor._partition_types(p.partitions)
        self.options = parquet_options()
        self.base_meta = self.escritor._metadata(
            p.key, p.src, p.digest, self.contract, p.converter, p.origin_outputs
        )

    def _leitor(self) -> Any:
        import pyarrow.csv as pa_csv

        p = self.p
        return pa_csv.open_csv(
            self.csv_in,
            read_options=pa_csv.ReadOptions(
                column_names=p.out_cols,
                skip_rows=self.reader_skip,
                block_size=_WIDE_CSV_BLOCK_BYTES,
                use_threads=True,
            ),
            parse_options=pa_csv.ParseOptions(
                delimiter=p.opcoes.separator, quote_char=p.entrada.quote_char
            ),
            convert_options=pa_csv.ConvertOptions(
                column_types={c: pa.string() for c in p.out_cols},
                null_values=[""],
                strings_can_be_null=True,
                quoted_strings_can_be_null=True,
            ),
        )

    def _tentar(self, force_keep: set[str]) -> LakeWriteResult | _TentativaLarga:
        """One pass over the CSV: the pass itself, or the result of an empty file."""
        st = _TentativaLarga(
            rg_target=min(self.options.row_group_size, _WIDE_ROW_GROUP_ROWS)
        )
        try:
            for batch in self._leitor():
                if self._lote(st, batch, force_keep):
                    st.retry = True
                    break
            if not st.retry and st.pending:
                self._descarregar(st)
        except pa.ArrowInvalid as exc:
            if "Empty CSV file" in str(exc) and st.rows == 0:
                st.fechar()
                self.tmp_out.unlink(missing_ok=True)
                return self._vazio()
            raise
        finally:
            st.pending.clear()
            st.fechar()
        return st

    def _lote(self, st: _TentativaLarga, batch: Any, force_keep: set[str]) -> bool:
        """Add one batch to the pass; ``True`` when the pass must start over."""
        if self.contract is not None:
            tbl = self._lote_tipado(st, batch)
        else:
            tbl = plain_table(pa.Table.from_batches([batch]))
        if self.p.partition_keys:
            tbl, retry = self._particoes(st, tbl, force_keep)
            if retry:
                return True
        if tbl.num_columns == 0:
            raise LakeError(
                "No payload columns left to write after dropping "
                f"partition keys {self.p.partition_keys}"
            )
        if st.target_schema is None:
            st.target_schema = self._esquema(st, tbl)
        st.pending.append(tbl.cast(st.target_schema))
        st.pending_rows += tbl.num_rows
        st.rows += tbl.num_rows
        del tbl
        if st.pending_rows >= st.rg_target:
            self._descarregar(st)
        return False

    def _lote_tipado(self, st: _TentativaLarga, batch: Any) -> pa.Table:
        contract = self.contract
        assert contract is not None
        df_batch = cast(pl.DataFrame, pl.from_arrow(batch))
        (
            df_typed,
            b_stats,
            b_examples,
            st.missing_cols,
            st.extra_fields,
        ) = lake_tipos._conform_polars_eager_stats(
            df_batch, contract, partition_keys=self.p.partition_keys
        )
        del df_batch
        st.somar_falhas(b_stats, b_examples)
        tbl = plain_table(df_typed.to_arrow())
        del df_typed
        return tbl

    def _particoes(
        self, st: _TentativaLarga, tbl: pa.Table, force_keep: set[str]
    ) -> tuple[pa.Table, bool]:
        """Resolve the batch's partition clashes; ``True`` asks for a new pass."""
        tbl, b_clashes = _arrow_batch_resolve_partitions(
            tbl,
            self.p.partitions,
            self.part_types,
            force_keep=force_keep,
            label=self.p.key,
        )
        new_keep = {
            cl.column
            for cl in b_clashes
            if cl.column == cl.key and cl.rename is not None
        }
        if st.target_schema is None:
            force_keep |= new_keep
        elif new_keep - force_keep and any(
            c not in st.target_schema.names
            for c in (cl.rename for cl in b_clashes if cl.rename)
        ):
            force_keep |= new_keep
            return tbl, True
        for cl in b_clashes:
            ck = (cl.column, cl.key, cl.rename)
            st.clash_totals[ck] = st.clash_totals.get(ck, 0) + cl.differing
        return tbl, False

    def _esquema(self, st: _TentativaLarga, tbl: pa.Table) -> pa.Schema:
        init_meta = dict(self.base_meta)
        if st.missing_cols:
            init_meta[META_MISSING_COLUMNS] = json.dumps(st.missing_cols)
        return tbl.schema.with_metadata(
            {k.encode(): v.encode() for k, v in init_meta.items()}
        )

    def _descarregar(self, st: _TentativaLarga) -> None:
        """Write the pending batches as one row group."""
        assert st.target_schema is not None
        if st.writer is None:
            st.writer = pq.ParquetWriter(
                self.tmp_out, st.target_schema, **self.options.pyarrow()
            )
        st.writer.write_table(
            pa.concat_tables(st.pending),
            row_group_size=self.options.row_group_size,
        )
        st.pending.clear()
        st.pending_rows = 0

    def _vazio(self) -> LakeWriteResult:
        """A CSV without rows: the Polars path writes it, with the header's names."""
        p = self.p
        empty = pl.DataFrame(schema={c: pl.String for c in p.out_cols})
        return self.escritor._polars_convert(
            empty,
            p.src,
            p.target,
            p.key,
            p.digest,
            p.staging,
            self.contract,
            p.converter,
            partitions=p.partitions,
            origin_outputs=p.origin_outputs,
        )

    def _falhas_de_cast(
        self, st: _TentativaLarga, final_meta: dict[str, str]
    ) -> dict[str, int]:
        """Check the totals against the contract; the failures go to the footer."""
        contract = self.contract
        if contract is None or not st.total_stats:
            return {}
        try:
            cast_nulls = lake_tipos.check_failures(
                contract,
                st.total_stats,
                lambda name, ex=st.total_examples: ex.get(name, []),
                st.extra_fields,
            )
        except lake_tipos.TiposError as exc:
            self.tmp_out.unlink(missing_ok=True)
            raise LakeError(str(exc)) from exc
        rep = {
            k: v
            for k, v in lake_tipos.cast_report(
                contract, st.total_stats, st.extra_fields
            ).items()
            if k in cast_nulls
        }
        if cast_nulls:
            final_meta[META_CAST_NULLS] = json.dumps(cast_nulls, sort_keys=True)
        if rep:
            final_meta[META_CAST_REPORT] = json.dumps(rep, sort_keys=True)
        return cast_nulls

    def _finalizar(self, st: _TentativaLarga) -> LakeWriteResult:
        p = self.p
        final_meta = dict(self.base_meta)
        if st.missing_cols:
            final_meta[META_MISSING_COLUMNS] = json.dumps(st.missing_cols)
        cast_nulls = self._falhas_de_cast(st, final_meta)
        all_clashes = [
            _PartitionClash(col, k, ren, n)
            for (col, k, ren), n in st.clash_totals.items()
        ]
        renamed = _renamed_footer([_renamed_record(all_clashes)])
        if renamed:
            final_meta[META_PARTITION_RENAMED] = renamed
        if (
            META_CAST_NULLS in final_meta
            or META_CAST_REPORT in final_meta
            or META_PARTITION_RENAMED in final_meta
        ):
            _rewrite_parquet_metadata(self.tmp_out, final_meta)
        p.target.mkdir(parents=True, exist_ok=True)
        outputs = self.escritor._publish(p.target, p.key, [self.tmp_out])
        return LakeWriteResult(p.src, outputs, "converted", int(st.rows), cast_nulls)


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
        generated_from: str | None = None,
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

        ``generated_from`` says what the data was generated from when it comes from
        no raw file (``"contratos"``, say). It is recorded in the footer
        (``quantilica.generated_from``) and is what lets the audit accept a Parquet
        without a raw origin; it cannot be combined with ``src``.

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
        if generated_from is not None and (src is not None or not generated_from):
            raise ValueError("generated_from must be non-empty and needs src=None.")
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
                    generated_from=generated_from,
                )
            finally:
                self._cleanup_staging(staging)
            self._save_descriptor(partitions, contract, converter)
        logger.info("lake: %s -> %s (%d rows)", key, target, result.rows)
        return result

    def _try_wide_csv_polars(  # noqa: PLR0913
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
        opcoes = _OpcoesCsv(separator, encoding, header, quote, escape, parallel, skip)
        entrada = _entrada_larga(files, opcoes, contract, self.max_part_bytes)
        if entrada is None:
            return None
        out_cols = _colunas_largas(entrada, rename, required, self.descriptor)
        if out_cols is None:
            return None
        partition_keys = set(self.descriptor.partition_keys) | set(partitions.keys())
        if entrada.typed:
            assert contract is not None
            contract = _casar_contrato(contract, out_cols, partition_keys)
        logger.info(
            "lake: %s has %d columns (>= %d); streaming %s CSV via PyArrow",
            key,
            len(out_cols),
            _WIDE_CSV_COLUMNS,
            "typed" if entrada.typed else "untyped",
        )
        params = _ParamsLargo(
            entrada=entrada,
            opcoes=opcoes,
            out_cols=out_cols,
            src=src,
            target=target,
            key=key,
            digest=digest,
            staging=staging,
            partitions=partitions,
            partition_keys=partition_keys,
            contract=contract,
            converter=converter,
            origin_outputs=origin_outputs,
        )
        return _CsvLargo(self, params).converter()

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
                    match.contract, stats, examples, extra_fields
                )
            except lake_tipos.TiposError as exc:
                raise LakeError(str(exc)) from exc
            report = {
                k: v
                for k, v in lake_tipos.cast_report(
                    match.contract, stats, extra_fields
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
        generated_from: str | None = None,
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
        if generated_from is not None:
            meta[META_GENERATED_FROM] = generated_from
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
