"""Data contracts and schema validation.

Two kinds of contract share :class:`DataContract`:

* the *Python* contract (``Field(name, pl.Int64)``): the engine only checks
  and casts columns that already carry the contract names;
* the *typed* contract, read from a per-dataset TOML file with
  :meth:`DataContract.from_toml`, which also says how each column is named in
  the source (``nome_na_fonte``, one synonym per era), how its text is parsed
  (``formato``, ``sentinelas``, ``verdadeiro``/``falso``) and how many failures
  it tolerates (``max_invalid_frac``). The lake writers use it to produce a
  typed Parquet (see :mod:`quantilica.analytics.lake_tipos`).

TOML layout (keys in Portuguese, as the contracts are written by hand)::

    [dataset]
    id = "fi-extrato"
    contract_version = 2
    colunas_extras = "erro"          # or "manter_normalizada"
    max_invalid_frac = 0.001         # default for every column

    [[coluna]]
    nome = "data_competencia"        # name in the lake: ^[a-z][a-z0-9_]*$, <= 63
    nome_na_fonte = ["DT_COMPTC"]    # synonyms; matching ignores case, accents,
                                     # spaces and punctuation
    tipo = "date"        # string|int32|int64|float64|decimal(p,s)|date|
                         # timestamp|timestamp_utc|bool|time
    formato = "ymd"      # date: dmy|ymd|aaaamm|mmaaaa|mmm-aaaa|serial_excel|
                         # ymd_zero|dmy_zero|sas_zero|dmy_mmm2|dmy_mmm4|ddmmaaaa|
                         # dmmaaaa; two-digit year, need pivo_ano: dmy2 (dd/mm/aa),
                         # ddmmaa, dmmaa, aammdd (six digits) and aamm (four digits);
                         # ddmaaaa (7 digits, month without its zero) and mdy
                         # (month/day/year, 1-2 digits each);
                         # timestamp: iso|dmy_hms|sas|dmy_opt_hms|ymd_opt_hms|
                         # sas_opt|dmy_mmm2_opt|dmy_hms_hifen|dmy_opt_hms_hifen|
                         # sas2 (15JAN20:13:45:30, two-digit year: needs pivo_ano).
                         # A list ("formato = [...]") is tried in order: the
                         # first that recognises the text wins; formats
                         # should be mutually exclusive;
                         # time: hms|hm|hms_ou_hm|hhmm (0730)|hh (13)|
                         # hora_h (15h00, 13h);
                         # float64: dms_lat|dms_lon (23°32'51"S, degrees,
                         # minutes and seconds -> decimal degrees) or
                         # dms_lat_dp|dms_lon_dp (-12:29:43,653: colons)
    sentinelas = ["-"]   # become null (empty text always does)
    verdadeiro = ["S"]   # bool only
    falso = ["N"]
    separador_decimal = ","   # optional: ",", "." or "ambos" (float64/decimal:
                              # either one, no thousands); absent = automatic
    limpeza = "aparar"   # string only: "aparar" (strip the ends), "digitos"
                         # (keep only the digits; a letter in the value is a
                         # failure) or "alfanumerico" (strip the mask, keep
                         # digits and letters, upper case). Optional
                         # tamanho = 14 pads an all-digit value on the left
                         # with zeros and fails a longer one; minimo = 13
                         # fails a value with fewer characters (no padding)
    remover_prefixo = ["R$"]   # numeric only: literal(s) removed from the start of
    remover_sufixo = ["%"]     # / the end of the text before the number is read
                               # ("R$ 1.234,56", "-R$ 5", "80,0%"); optional in
                               # each value, case-sensitive, blanks between the
                               # literal and the number ignored
    separador_milhar = "espaco"  # numeric only: a space (or a no-break space)
                               # between groups of three digits is a thousands
                               # separator too ("2 154,00"); the rest holds
    pivo_ano = 50        # two-digit year formats (dmy2, aammdd...): yy below it is
                         # 20yy, from it 19yy (50: 49 is 2049, 50 is 1950). Required by
                         # dmy2/ddmmaa/dmmaa/aammdd/aamm/sas2 (no silent default: the
                         # century of a two-digit year is a decision of the contract);
                         # optional (default 50) for dmy_mmm2/dmy_mmm2_opt
    max_invalid_frac = 0.001
    obrigatoria = false  # true: a source without the column is an error
    descricao = "..."
    unidade = "..."
    chave_cruzamento = false
    data_minima = "1900-01-01"   # date/timestamp: plausible range (ISO date; goes
    data_maxima = "geracao"      # into the hash). Outside it the value becomes null and
                                 # counts as a cast failure. data_maxima = "geracao":
                                 # the file's generation date, when the converter gives
                                 # it (DataContract.com_geracao); otherwise no limit
    dominio = "sih-rd/procedimentos"   # documentation only (outside the hash):
    dominio_posicao = 1          # lookup table "<dataset>/<tabela>" of the codes and,
    dominio_tamanho = 2          # for a composite code, the part (1-based) and its size
    dominios_agrupamento = ["sih-rd/capitulos"]   # tables that group the codes
    # when the meaning of the code changes over time, instead of dominio
    # (documentation only; see contrato_dominio):
    dominios_por_epoca = [{dominio = "d/a", ate = "2007"},    # one line in TOML
                          {dominio = "d/b", desde = "2008"}]
    derivada = true              # computed from other source columns/fields ...
    derivada_de = ["DT_MOTCOB"]  # ... which derivada_de lists (required by derivada)

A column may be an annual series: ``anos = [2000, 2099]`` (first year, ceiling; four
digits) makes the entry a template, ``{ano}`` once in ``nome`` and in each
``nome_na_fonte`` (also in ``descricao``)::

    [[coluna]]
    nome = "valor_ano_{ano}"         # valor_ano_2000 ... valor_ano_2026
    nome_na_fonte = ["ANO {ano}"]    # a header that is only the year: "{ano}"
    anos = [2000, 2099]
    tipo = "float64"                 # the other keys apply to every year

The source header says which years exist (:meth:`DataContract.resolve`, called by
the writers): each becomes a column in the template's position, years ascending; a
year outside ``anos`` is an error under any ``colunas_extras``; the years before the
last one present that the source lacks go to ``quantilica.missing_columns``;
``obrigatoria`` asks for at least one year; ``sha256`` is that of the definition.

A column named like a Hive partition key (``ano``, ``mes``...) is allowed and
handled the same way by ``write_duckdb`` and ``write_polars``: when its values equal
the partition's it is dropped (the key supplies it, in the file path); when they
differ it is written as ``<name>_dado`` (``ano_dado``; ``ano_dado_2`` if that name is
taken), with a warning and a note in the footer (``quantilica.partition_renamed``).
Nothing is lost and nothing is silent; declare the column under another name
(``nome = "ano_indicador"``, ``nome_na_fonte = ["ano"]``) to choose the name.
"""

# ruff: noqa: F401
from __future__ import annotations

import hashlib
import json
import logging
import re
import tomllib
import warnings
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa

from quantilica.analytics import contrato_dominio, contrato_serie
from quantilica.analytics.contrato_decoracao import decoration_problems
from quantilica.analytics.lake_nomes import RESERVADOS, chave_de_casamento
from quantilica.analytics.lake_ponte import instalar as _instalar
from quantilica.analytics.schema_campo import Field as Field
from quantilica.analytics.schema_tipos import _DECIMAL_TYPE as _DECIMAL_TYPE
from quantilica.analytics.schema_tipos import BASIC_TYPES as BASIC_TYPES
from quantilica.analytics.schema_tipos import CODE_CLEANINGS as CODE_CLEANINGS
from quantilica.analytics.schema_tipos import COLUMN_NAME_MAX as COLUMN_NAME_MAX
from quantilica.analytics.schema_tipos import COLUMN_NAME_RE as COLUMN_NAME_RE
from quantilica.analytics.schema_tipos import COORD_FORMATS as COORD_FORMATS
from quantilica.analytics.schema_tipos import DATE_FORMATS as DATE_FORMATS
from quantilica.analytics.schema_tipos import (
    DEFAULT_MAX_INVALID_FRAC as DEFAULT_MAX_INVALID_FRAC,
)
from quantilica.analytics.schema_tipos import (
    DEFAULT_NULL_SENTINELS as DEFAULT_NULL_SENTINELS,
)
from quantilica.analytics.schema_tipos import EXCLUSIVE_FORMATS as EXCLUSIVE_FORMATS
from quantilica.analytics.schema_tipos import (
    EXTRA_COLUMN_POLICIES as EXTRA_COLUMN_POLICIES,
)
from quantilica.analytics.schema_tipos import MAX_DIGITS_SIZE as MAX_DIGITS_SIZE
from quantilica.analytics.schema_tipos import PIVOT_FORMATS as PIVOT_FORMATS
from quantilica.analytics.schema_tipos import PIVOT_REQUIRED as PIVOT_REQUIRED
from quantilica.analytics.schema_tipos import SPACE_THOUSANDS as SPACE_THOUSANDS
from quantilica.analytics.schema_tipos import TEXT_CLEANINGS as TEXT_CLEANINGS
from quantilica.analytics.schema_tipos import (
    THOUSANDS_SEPARATORS as THOUSANDS_SEPARATORS,
)
from quantilica.analytics.schema_tipos import TIME_FORMATS as TIME_FORMATS
from quantilica.analytics.schema_tipos import TIMESTAMP_FORMATS as TIMESTAMP_FORMATS
from quantilica.analytics.schema_tipos import ContratoInvalido as ContratoInvalido
from quantilica.analytics.schema_tipos import (
    _arrow_types_compatible as _arrow_types_compatible,
)
from quantilica.analytics.schema_tipos import _DType as _DType
from quantilica.analytics.schema_tipos import fold_name as fold_name
from quantilica.analytics.schema_tipos import formatos_de as formatos_de
from quantilica.analytics.schema_tipos import parse_type as parse_type
from quantilica.analytics.schema_tipos import type_name as type_name
from quantilica.analytics.schema_validacao import _COLUMN_KEYS as _COLUMN_KEYS
from quantilica.analytics.schema_validacao import _DATASET_KEYS as _DATASET_KEYS
from quantilica.analytics.schema_validacao import _field_problems as _field_problems
from quantilica.analytics.schema_validacao import _pivot_problems as _pivot_problems
from quantilica.analytics.schema_validacao import _text_list as _text_list
from quantilica.analytics.schema_validacao import _toml as _toml

logger = logging.getLogger("quantilica.analytics.schema")


@dataclass(frozen=True)
class DataContract:
    """A contract defining the expected structure and types of a dataset.

    Attributes:
        dataset_id (str): A unique identifier for the dataset.
        fields (list[Field]): A list of field specifications.
        metadata (dict[str, Any], optional): Additional metadata for the contract.
            Defaults to an empty dict.
        version (int, optional): Contract schema version. Defaults to 1. For a
            typed contract it is the TOML ``contract_version``; the writers record
            it in the footer, and changing it reconverts the dataset.
        conformado (bool, optional): True for a typed contract (read with
            :meth:`from_toml`): the writers then rename, parse and cast the
            source columns. Defaults to False.
        colunas_extras (str, optional): What a typed contract does with a source
            column it does not declare: ``"erro"`` (default) or
            ``"manter_normalizada"`` (kept as text under a snake_case name).
        max_invalid_frac (float, optional): Default tolerated share of values
            that fail the cast, per column (typed contract). Defaults to 0.001.
        definicao (DataContract | None, optional): Set by :meth:`resolve`: the
            contract the concrete columns were expanded from; :meth:`sha256` and
            :meth:`to_toml` use its columns. Compared too. Defaults to None.
    """

    dataset_id: str
    fields: list[Field]
    metadata: dict[str, Any] = field(default_factory=dict)
    version: int = 1
    conformado: bool = False
    colunas_extras: str = "erro"
    max_invalid_frac: float = DEFAULT_MAX_INVALID_FRAC
    definicao: DataContract | None = field(default=None, repr=False)

    # -- typed contract (TOML) --

    def check_definition(self) -> None:
        """Check the rules of a typed contract.

        Names (``^[a-z][a-z0-9_]*$``, at most 63), allowed types, mandatory
        ``formato`` for ``date``/``timestamp``, ``verdadeiro``/``falso`` for
        ``bool``, duplicated names and synonyms that two columns share (the same
        text, or texts that differ only in case; synonyms that differ in punctuation
        or accents, such as ``Q67`` and ``Q6_7``, are allowed) and the rules of an
        annual series (:mod:`quantilica.analytics.contrato_serie`; its name rules run
        on the column of its first year).

        Raises:
            ContratoInvalido: With every problem found, one per line.
        """
        problems: list[str] = []
        if not self.dataset_id:
            problems.append("[dataset] id vazio")
        if not isinstance(self.version, int) or self.version < 1:
            problems.append("[dataset] contract_version deve ser um inteiro >= 1")
        if self.colunas_extras not in EXTRA_COLUMN_POLICIES:
            problems.append(
                f"[dataset] colunas_extras={self.colunas_extras!r}: use "
                f"{' ou '.join(EXTRA_COLUMN_POLICIES)}"
            )
        if not 0 <= self.max_invalid_frac <= 1:
            problems.append("[dataset] max_invalid_frac deve ficar entre 0 e 1")
        # Two columns may not claim the same own name (folded), and a column's own name
        # is a synonym of that column only: a synonym declared (``nome_na_fonte``) by
        # another column takes precedence over it. Two columns may declare synonyms
        # that fold to the same key only when the strings differ beyond case
        # (``Q67`` and ``Q6_7``); the match then prefers the exact name
        # (:func:`~quantilica.analytics.lake_tipos.match_columns`).
        declared: dict[str, list[tuple[str, str]]] = {}
        own: dict[str, str] = {}
        names: set[str] = set()
        problems.extend(contrato_serie.problemas(self.fields))
        for f in contrato_serie.amostras(self.fields):
            where = f"coluna {f.name!r}"
            if not COLUMN_NAME_RE.match(f.name) or len(f.name) > COLUMN_NAME_MAX:
                problems.append(
                    f"{where}: nome fora do padrão ^[a-z][a-z0-9_]*$ com no "
                    f"máximo {COLUMN_NAME_MAX} caracteres"
                )
            if f.name in RESERVADOS:
                problems.append(
                    f"{where}: nome reservado do motor ({', '.join(RESERVADOS)}); a "
                    "coluna passa direto, não se declara no contrato"
                )
            if f.name in names:
                problems.append(f"{where}: nome duplicado")
            names.add(f.name)
            problems.extend(f"{where}: {p}" for p in _field_problems(f))
            for source, is_own in [(f.name, True)] + [
                (n, False) for n in f.nome_na_fonte
            ]:
                key = fold_name(source)
                if not key:
                    problems.append(f"{where}: nome na fonte {source!r} vazio")
                    continue
                if is_own:
                    owner = own.setdefault(key, f.name)
                    clash = owner if owner != f.name else None
                else:
                    claims = declared.setdefault(key, [])
                    clash = next(
                        (
                            o
                            for o, text in claims
                            if o != f.name and text.casefold() == source.casefold()
                        ),
                        None,
                    )
                    claims.append((f.name, source))
                if clash is not None:
                    problems.append(
                        f"{where}: o nome na fonte {source!r} também casa com "
                        f"a coluna {clash!r}"
                    )
        if problems:
            raise ContratoInvalido(
                f"contrato {self.dataset_id!r} inválido:\n- " + "\n- ".join(problems)
            )

    @classmethod
    def from_toml(cls, source: str | Path) -> DataContract:
        """Read a typed contract from a TOML file (a ``Path``) or its text.

        A ``str`` is taken as text when it has a line break or is not an
        existing file, and as a file path otherwise.

        Raises:
            ContratoInvalido: The TOML is malformed, has unknown keys or breaks
                the rules of :meth:`check_definition`.
        """
        text: str
        if isinstance(source, Path):
            text = source.read_text(encoding="utf-8")
        else:
            try:
                is_file = "\n" not in source and Path(source).is_file()
            except OSError:
                is_file = False
            text = Path(source).read_text(encoding="utf-8") if is_file else source
        try:
            data = tomllib.loads(text)
        except tomllib.TOMLDecodeError as exc:
            raise ContratoInvalido(f"TOML inválido: {exc}") from exc
        return _contract_from_mapping(data)

    def resolve(
        self, source_names: Iterable[str], *, error: type[Exception] = ContratoInvalido
    ) -> DataContract:
        """The contract with each annual series expanded against the source header.

        Each year the source brings becomes the column a hand declaration would give
        (``valor_ano_2026``, source ``ANO 2026``), from the first year up to the last
        one present; the result has no series and the :meth:`sha256` of this
        definition. Without series, ``self`` comes back.

        Raises:
            error: A series column has a year outside ``anos`` or matches two
                series, or a required series has no year.
        """
        if all(f.anos is None for f in self.fields):
            return self
        fields = contrato_serie.resolver(self, source_names, error)
        return replace(self, fields=fields, definicao=self.definicao or self)

    def com_geracao(self, geracao: date | None) -> DataContract:
        """The contract with ``data_maxima = "geracao"`` set to a date.

        ``geracao`` is the generation date of the file being converted, when the
        converter knows it: every column that declares ``data_maxima = "geracao"``
        then has it as its upper limit (the day itself is valid). Without a date
        (``None``) those columns have no upper limit. The result keeps the
        :meth:`sha256` of this contract (the word ``"geracao"`` is what is hashed),
        like :meth:`resolve`. Without such a column, ``self`` comes back.
        """
        if geracao is None or not any(
            f.data_maxima == contrato_dominio.GERACAO for f in self.fields
        ):
            return self
        fields = [
            replace(f, data_maxima=geracao.isoformat())
            if f.data_maxima == contrato_dominio.GERACAO
            else f
            for f in self.fields
        ]
        return replace(self, fields=fields, definicao=self.definicao or self)

    def _definition_fields(self) -> list[Field]:
        """The columns as declared: those of the definition for a resolved contract."""
        return self.fields if self.definicao is None else self.definicao.fields

    def sha256(self) -> str:
        """``"h1:"`` and the SHA-256 of what in the contract changes the data.

        The hash is over canonical JSON (sorted keys, no blanks) of the dataset's
        ``id``, ``colunas_extras`` and ``max_invalid_frac`` and, for each column in
        order, ``nome``, ``nome_na_fonte``, ``tipo`` (normalised: ``decimal(18, 2)``
        is ``decimal(18,2)``), ``formato``, ``sentinelas``, ``verdadeiro``,
        ``falso``, ``separador_decimal``, ``max_invalid_frac`` and ``obrigatoria``,
        plus ``limpeza``, ``tamanho``, ``minimo``, ``remover_prefixo``,
        ``remover_sufixo``, ``separador_milhar``, ``pivo_ano``, ``data_minima`` and
        ``data_maxima`` only on the columns that declare them (the hash of a
        contract without them does not change). ``descricao``, ``unidade``,
        ``chave_cruzamento`` and the domain keys (``dominio``, ``dominio_posicao``,
        ``dominio_tamanho``, ``dominios_agrupamento``, ``dominios_por_epoca``,
        ``derivada``, ``derivada_de``) are documentation: they do not enter, so
        editing them does not reconvert. The TOML key order does not matter.
        Recorded in the footer (``quantilica.contract.sha256``) so that a contract
        edited without a new ``contract_version`` still reconverts the dataset. A
        series enters as its template and ``anos`` (``anos`` only on the series); a
        resolved contract (:meth:`resolve`) hashes its own top-level keys with the
        columns of its definition, so a new year does not change the hash.
        """
        payload = {
            "id": self.dataset_id,
            "colunas_extras": self.colunas_extras,
            "max_invalid_frac": self.max_invalid_frac,
            "colunas": [
                {
                    "nome": f.name,
                    "nome_na_fonte": list(f.nome_na_fonte),
                    "tipo": type_name(parse_type(f.tipo or type_name(f.dtype))),
                    # one format stays a string (the hash of contracts that
                    # predate lists does not change); several are a list
                    "formato": f.formato
                    if f.formato is None or isinstance(f.formato, str)
                    else list(f.formato),
                    "sentinelas": list(f.sentinelas),
                    "verdadeiro": list(f.verdadeiro),
                    "falso": list(f.falso),
                    "separador_decimal": f.separador_decimal,
                    "max_invalid_frac": f.max_invalid_frac,
                    "obrigatoria": f.required,
                    **(
                        {"limpeza": f.limpeza, "tamanho": f.tamanho}
                        if f.limpeza is not None
                        else {}
                    ),
                    **({"minimo": f.minimo} if f.minimo is not None else {}),
                    **(
                        {"remover_prefixo": list(f.remover_prefixo)}
                        if f.remover_prefixo
                        else {}
                    ),
                    **(
                        {"remover_sufixo": list(f.remover_sufixo)}
                        if f.remover_sufixo
                        else {}
                    ),
                    **(
                        {"separador_milhar": f.separador_milhar}
                        if f.separador_milhar is not None
                        else {}
                    ),
                    **({"pivo_ano": f.pivo_ano} if f.pivo_ano is not None else {}),
                    **({"anos": list(f.anos)} if f.anos is not None else {}),
                    **(
                        {"data_minima": f.data_minima}
                        if f.data_minima is not None
                        else {}
                    ),
                    **(
                        {"data_maxima": f.data_maxima}
                        if f.data_maxima is not None
                        else {}
                    ),
                }
                for f in self._definition_fields()
            ],
        }
        text = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
        return "h1:" + hashlib.sha256(text.encode("utf-8")).hexdigest()

    def to_toml(self) -> str:
        """The contract as TOML text (:meth:`from_toml` reads it back)."""
        out = ["[dataset]", f"id = {_toml(self.dataset_id)}"]
        out.append(f"contract_version = {self.version}")
        out.append(f"colunas_extras = {_toml(self.colunas_extras)}")
        out.append(f"max_invalid_frac = {_toml(self.max_invalid_frac)}")
        for f in self._definition_fields():
            tipo = f.tipo or type_name(f.dtype)
            out += ["", "[[coluna]]", f"nome = {_toml(f.name)}"]
            if f.nome_na_fonte:
                out.append(f"nome_na_fonte = {_toml(list(f.nome_na_fonte))}")
            out.append(f"tipo = {_toml(tipo)}")
            pairs: list[tuple[str, Any]] = [
                (
                    "formato",
                    list(f.formato) if isinstance(f.formato, tuple) else f.formato,
                ),
                ("sentinelas", list(f.sentinelas) or None),
                ("verdadeiro", list(f.verdadeiro) or None),
                ("falso", list(f.falso) or None),
                ("separador_decimal", f.separador_decimal),
                ("limpeza", f.limpeza),
                ("tamanho", f.tamanho),
                ("minimo", f.minimo),
                ("remover_prefixo", list(f.remover_prefixo) or None),
                ("remover_sufixo", list(f.remover_sufixo) or None),
                ("separador_milhar", f.separador_milhar),
                ("pivo_ano", f.pivo_ano),
                ("anos", list(f.anos) if f.anos is not None else None),
                ("data_minima", f.data_minima),
                ("data_maxima", f.data_maxima),
                ("max_invalid_frac", f.max_invalid_frac),
                ("obrigatoria", True if f.required else None),
                ("descricao", f.description),
                ("unidade", f.unidade),
                ("chave_cruzamento", True if f.chave_cruzamento else None),
                ("dominio", f.dominio),
                ("dominio_posicao", f.dominio_posicao),
                ("dominio_tamanho", f.dominio_tamanho),
                ("dominios_agrupamento", list(f.dominios_agrupamento) or None),
                ("derivada", True if f.derivada else None),
                ("derivada_de", list(f.derivada_de) or None),
                (
                    "dominios_por_epoca",
                    [asdict(e) for e in f.dominios_por_epoca] or None,
                ),
            ]
            out += [f"{k} = {_toml(v)}" for k, v in pairs if v is not None]
        return "\n".join(out) + "\n"

    def to_arrow_schema(self) -> pa.Schema:
        """Build an equivalent PyArrow schema from the contract.

        Returns:
            pa.Schema: A schema with one :class:`pa.Field` per contract field.
        """
        contrato_serie.exigir_concreta(self, "to_arrow_schema", ContratoInvalido)
        return pa.schema([field_spec.to_arrow() for field_spec in self.fields])

    def to_polars_schema(self) -> pl.Schema:
        """Build an equivalent Polars schema from the contract.

        Returns:
            pl.Schema: A schema mapping each field name to its expected dtype.
        """
        contrato_serie.exigir_concreta(self, "to_polars_schema", ContratoInvalido)
        return pl.Schema(
            {field_spec.name: field_spec.dtype for field_spec in self.fields}
        )

    def validate(self, df: pl.DataFrame | pl.LazyFrame | pa.Table) -> None:
        """Validate a table against this contract.

        Args:
            df (pl.DataFrame | pl.LazyFrame | pa.Table): The table to validate.

        Raises:
            ValueError: If a required field is missing from the table schema, or
                if a non-nullable field contains null values.
            TypeError: If a field's type does not match the expected type in the
                contract.
        """
        contrato_serie.exigir_concreta(self, "validate", ContratoInvalido)
        if isinstance(df, pa.Table):
            self._validate_arrow(df)
            return

        schema = df.collect_schema() if isinstance(df, pl.LazyFrame) else df.schema

        for field_spec in self.fields:
            if field_spec.required and field_spec.name not in schema:
                raise ValueError(f"Missing required field: {field_spec.name}")

            if field_spec.name in schema:
                actual_type = schema[field_spec.name]
                if actual_type != field_spec.dtype:
                    raise TypeError(
                        f"Field '{field_spec.name}' has type "
                        f"{actual_type}, expected {field_spec.dtype}"
                    )
                self._validate_nullability(df, field_spec)

    def _validate_arrow(self, table: pa.Table) -> None:
        """Validate a PyArrow table against this contract."""
        schema = table.schema
        for field_spec in self.fields:
            if field_spec.required and field_spec.name not in schema.names:
                raise ValueError(f"Missing required field: {field_spec.name}")

            if field_spec.name in schema.names:
                index = schema.get_field_index(field_spec.name)
                column = table.column(index)
                if not _arrow_types_compatible(column.type, field_spec.to_arrow().type):
                    raise TypeError(
                        f"Field '{field_spec.name}' has type "
                        f"{column.type}, expected {field_spec.dtype}"
                    )
                if field_spec.nullable is False and column.null_count > 0:
                    raise ValueError(
                        f"Field '{field_spec.name}' contains null values but "
                        "contract specifies nullable=False"
                    )

    def _validate_nullability(self, df, field_spec) -> None:
        """Check a column for null values when the contract is not nullable."""
        if field_spec.nullable is not False:
            return

        if isinstance(df, pl.LazyFrame):
            null_count = df.select(
                pl.col(field_spec.name).is_null().sum().alias("_null_count")
            ).collect()["_null_count"][0]
        else:
            null_count = df[field_spec.name].null_count()

        if null_count > 0:
            raise ValueError(
                f"Field '{field_spec.name}' contains null values but contract "
                "specifies nullable=False"
            )

    def cast(self, df: pl.DataFrame) -> pl.DataFrame:
        """Cast a DataFrame to match the contract types.

        Args:
            df (pl.DataFrame): The DataFrame to cast.

        Returns:
            pl.DataFrame: A new DataFrame with columns cast to the expected types.
        """
        contrato_serie.exigir_concreta(self, "cast", ContratoInvalido)
        expressions = []
        for field_spec in self.fields:
            if field_spec.name in df.columns:
                expressions.append(pl.col(field_spec.name).cast(field_spec.dtype))
        return df.with_columns(expressions)


def _contract_from_mapping(data: dict[str, Any]) -> DataContract:
    unknown = set(data) - {"dataset", "coluna"}
    if unknown:
        raise ContratoInvalido(f"seções desconhecidas: {sorted(unknown)}")
    dataset = data.get("dataset")
    if not isinstance(dataset, dict) or "id" not in dataset:
        raise ContratoInvalido("falta a seção [dataset] com id")
    if bad := set(dataset) - _DATASET_KEYS:
        raise ContratoInvalido(f"[dataset]: chaves desconhecidas {sorted(bad)}")
    columns = data.get("coluna") or []
    if not isinstance(columns, list) or not columns:
        raise ContratoInvalido("o contrato não declara nenhuma [[coluna]]")
    fields: list[Field] = []
    for i, col in enumerate(columns, 1):
        where = f"coluna {col.get('nome', f'#{i}')!r}"
        if bad := set(col) - _COLUMN_KEYS:
            raise ContratoInvalido(f"{where}: chaves desconhecidas {sorted(bad)}")
        for key in ("nome", "tipo"):
            if not isinstance(col.get(key), str):
                raise ContratoInvalido(f"{where}: falta {key}")
        tipo = col["tipo"].strip()
        try:
            epocas = contrato_dominio.ler_epocas(col.get("dominios_por_epoca", []))
        except ValueError as exc:
            raise ContratoInvalido(f"{where}: {exc}") from exc
        fields.append(
            Field(
                name=col["nome"],
                dtype=parse_type(tipo),
                required=bool(col.get("obrigatoria", False)),
                description=col.get("descricao"),
                nome_na_fonte=_text_list(
                    col.get("nome_na_fonte", []), where, "nome_na_fonte"
                ),
                tipo=tipo,
                formato=col.get("formato"),
                sentinelas=_text_list(col.get("sentinelas", []), where, "sentinelas"),
                verdadeiro=_text_list(col.get("verdadeiro", []), where, "verdadeiro"),
                falso=_text_list(col.get("falso", []), where, "falso"),
                separador_decimal=col.get("separador_decimal"),
                max_invalid_frac=col.get("max_invalid_frac"),
                limpeza=col.get("limpeza"),
                tamanho=col.get("tamanho"),
                minimo=col.get("minimo"),
                remover_prefixo=_text_list(
                    col.get("remover_prefixo", []), where, "remover_prefixo"
                ),
                remover_sufixo=_text_list(
                    col.get("remover_sufixo", []), where, "remover_sufixo"
                ),
                separador_milhar=col.get("separador_milhar"),
                pivo_ano=col.get("pivo_ano"),
                anos=col.get("anos"),
                data_minima=contrato_dominio.data_texto(col.get("data_minima")),
                data_maxima=contrato_dominio.data_texto(col.get("data_maxima")),
                dominio=col.get("dominio"),
                dominio_posicao=col.get("dominio_posicao"),
                dominio_tamanho=col.get("dominio_tamanho"),
                dominios_agrupamento=_text_list(
                    col.get("dominios_agrupamento", []), where, "dominios_agrupamento"
                ),
                derivada=col.get("derivada", False),
                derivada_de=_text_list(
                    col.get("derivada_de", []), where, "derivada_de"
                ),
                dominios_por_epoca=epocas,
                unidade=col.get("unidade"),
                chave_cruzamento=bool(col.get("chave_cruzamento", False)),
            )
        )
    contract = DataContract(
        dataset_id=str(dataset["id"]),
        fields=fields,
        version=dataset.get("contract_version", 1),
        conformado=True,
        colunas_extras=dataset.get("colunas_extras", "erro"),
        max_invalid_frac=dataset.get("max_invalid_frac", DEFAULT_MAX_INVALID_FRAC),
    )
    contract.check_definition()
    return contract


class EraSchemaResolver:
    """Mapeia esquemas de múltiplas eras históricas para contrato canônico (L3).

    Renomeia colunas de eras históricas para o nome canônico, assegura casting para
    os dtypes esperados e preenche colunas ausentes em eras antigas com nulos tipados.

    .. deprecated::
        Sem uso no ecossistema. Use o contrato tipado
        (:meth:`DataContract.from_toml`), com os nomes de cada era em
        ``nome_na_fonte``, e :func:`quantilica.analytics.lake_tipos.conform_polars`,
        que renomeia e converte (a coluna que a era não traz vem em ``missing``,
        não como coluna nula). Sai na próxima versão MAJOR.
    """

    def __init__(
        self,
        canonical_schema: DataContract | dict[str, _DType],
        eras: dict[str, dict[str, str]] | None = None,
        *,
        era_mappings: dict[str, dict[str, str]] | None = None,
        default_values: dict[str, Any] | None = None,
    ) -> None:
        warnings.warn(
            "EraSchemaResolver está obsoleto e sai na próxima versão MAJOR; "
            "use DataContract.from_toml com nome_na_fonte e lake_tipos.conform_polars",
            DeprecationWarning,
            stacklevel=2,
        )
        if isinstance(canonical_schema, DataContract):
            self.schema: dict[str, _DType] = {
                f.name: f.dtype for f in canonical_schema.fields
            }
        else:
            self.schema = dict(canonical_schema)
        self.eras: dict[str, dict[str, str]] = dict(eras or era_mappings or {})
        self.default_values: dict[str, Any] = dict(default_values or {})
        self.cast_failures: dict[str, int] = {}

    @staticmethod
    def _count_cast_losses(series: pl.Series, dtype: _DType) -> int:
        """Non-null values of ``series`` that a lenient cast to ``dtype`` nulls."""
        casted = series.cast(dtype, strict=False)
        return int((casted.is_null() & series.is_not_null()).sum())

    def register_era(self, era: str, mapping: dict[str, str]) -> None:
        """Registra mapeamento {coluna_antiga: coluna_canonica} para uma era."""
        self.eras[era] = mapping

    def resolve(
        self,
        df: pl.DataFrame,
        era: str | None = None,
        *,
        fill_missing: bool = True,
        strict_columns: bool = False,
        strict_cast: bool = False,
    ) -> pl.DataFrame:
        """Normaliza um DataFrame da era histórica para o schema canônico.

        Contrato do cast para o dtype canônico: um valor não nulo que não
        converte **vira nulo, mas nunca em silêncio**. Com ``strict_cast=False``
        (o padrão, que preserva o comportamento anterior de não interromper a
        carga de uma série histórica) cada coluna com perdas gera um aviso no
        logger ``quantilica.analytics.schema`` e a contagem fica em
        :attr:`cast_failures` (``{coluna: valores perdidos}``, refeito a cada
        chamada). Com ``strict_cast=True`` a primeira coluna com perdas levanta
        ``ValueError``, sem devolver dados alterados.
        """
        res = df
        self.cast_failures = {}
        if era and era in self.eras:
            mapping = {k: v for k, v in self.eras[era].items() if k in res.columns}
            if mapping:
                res = res.rename(mapping)

        exprs: list[pl.Expr] = []
        for col_name, dtype in self.schema.items():
            if col_name in res.columns:
                if res[col_name].dtype != dtype:
                    lost = self._count_cast_losses(res[col_name], dtype)
                    if lost:
                        if strict_cast:
                            raise ValueError(
                                f"{lost} value(s) of column {col_name!r} cannot "
                                f"be cast to {dtype}"
                            )
                        self.cast_failures[col_name] = lost
                        logger.warning(
                            "EraSchemaResolver: %d value(s) of column %r cannot be "
                            "cast to %s and became null",
                            lost,
                            col_name,
                            dtype,
                        )
                    exprs.append(pl.col(col_name).cast(dtype, strict=False))
            elif fill_missing:
                val = self.default_values.get(col_name)
                if val is not None:
                    exprs.append(pl.lit(val).cast(dtype, strict=False).alias(col_name))
                else:
                    exprs.append(pl.lit(None, dtype=dtype).alias(col_name))

        if exprs:
            res = res.with_columns(exprs)

        if strict_columns:
            res = res.select(list(self.schema.keys()))

        return res


_instalar(
    __name__,
    (
        "quantilica.analytics.schema_tipos",
        "quantilica.analytics.schema_campo",
        "quantilica.analytics.schema_validacao",
    ),
)
del _instalar
