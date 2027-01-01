"""The path of a very wide CSV, read and written in batches with Polars."""

from __future__ import annotations

import json
import logging
from collections.abc import Collection
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake_arquivos import (
    _polars_csv_encoding,
    _read_csv_header,
    _transcode_skip_header_latin1,
)
from quantilica.analytics.lake_duckdb import _unique_names
from quantilica.analytics.lake_fs import _rewrite_parquet_metadata
from quantilica.analytics.lake_modelo import (
    META_CAST_NULLS,
    META_CAST_REPORT,
    META_MISSING_COLUMNS,
    META_PARTITION_RENAMED,
    TMP_SUFFIX,
    LakeError,
    LakeWriteResult,
)
from quantilica.analytics.lake_parquet import parquet_options, plain_table
from quantilica.analytics.lake_particoes import (
    _arrow_batch_resolve_partitions,
    _PartitionClash,
    _renamed_footer,
    _renamed_record,
)
from quantilica.analytics.schema import DataContract, Field

if TYPE_CHECKING:
    from quantilica.core.lake import DatasetDescriptor

    from quantilica.analytics.lake_escrita_polars import _EscritaPolarsMixin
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
