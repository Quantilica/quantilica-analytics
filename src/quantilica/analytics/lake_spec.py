"""Spec-driven conversion: ``DatasetSpec``, ``convert_with_specs`` and
``SpecLakeConverter``."""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal, cast

import polars as pl
from quantilica.core.lake import DatasetDescriptor, file_key, partition_types_for

from quantilica.analytics.lake_arquivos import (
    _detect_encoding,
    _find_skip_until,
    _is_encoding_error,
    _py_codec,
    _sniff_separator,
)
from quantilica.analytics.lake_escritor import LakeWriter
from quantilica.analytics.lake_modelo import SCHEMA_VERSION, LakeError, LakeWriteResult
from quantilica.analytics.schema import DataContract

logger = logging.getLogger("quantilica.analytics.lake")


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
    quote: str | None = None
    """Quote character of the CSV (``reader="duckdb"`` and ``reader="polars"``).

    ``None`` (the default) leaves the choice to the reader: DuckDB's sniffer reads a
    sample of the file and can pick ``'`` as the *escape* of a file quoted with
    ``"``, which would silently drop the apostrophe of ``"Santa Bárbara d'Oeste"``;
    with ``reader="duckdb"`` such a conversion fails with :class:`LakeError` (see
    :meth:`LakeWriter.write_duckdb`). Declare ``quote='"'`` and ``escape='"'`` for a
    file quoted with double quotes; both readers then give the same text. ``""``
    means no quoting.
    """
    escape: str | None = None
    """Escape character of the CSV (``reader="duckdb"`` and ``reader="polars"``).

    ``None`` leaves it to the reader. Polars has no escape character (a quote is
    escaped by doubling it), so with ``reader="polars"`` it must be ``None`` or
    equal to ``quote`` (``'"'`` by default); anything else is a :class:`LakeError`.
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


def _polars_dialect(spec: DatasetSpec) -> dict[str, Any]:
    """``quote_char`` for Polars' CSV reader, only when ``spec`` declares a dialect."""
    if spec.quote is None and spec.escape is None:
        return {}
    quote = '"' if spec.quote is None else spec.quote
    if spec.escape is not None and spec.escape != quote:
        raise LakeError(
            f"{spec.dataset_id}: o leitor polars não tem caractere de escape "
            f"(a aspa se escapa dobrada): escape={spec.escape!r} deve ser None "
            f"ou igual a quote={quote!r}"
        )
    if len(quote) > 1:
        raise LakeError(
            f"{spec.dataset_id}: quote deve ter um caractere ou ser vazio: {quote!r}"
        )
    return {"quote_char": quote or None}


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
        opcoes_csv: dict[str, Any] = (
            {"infer_schema": False} if _is_typed(spec.contract) else {}
        )
        opcoes_csv.update(_polars_dialect(spec))
        if codec in ("utf-8", "utf-8-sig"):
            return writer.write_polars(
                pl.scan_csv(
                    path,
                    separator=separator,
                    encoding="utf8",
                    has_header=spec.header,
                    **opcoes_csv,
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
                **opcoes_csv,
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
            quote=spec.quote,
            escape=spec.escape,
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
