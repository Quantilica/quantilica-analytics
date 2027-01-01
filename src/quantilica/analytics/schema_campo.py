"""One column of a typed contract."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl
import pyarrow as pa

from quantilica.analytics import contrato_dominio

if TYPE_CHECKING:
    from quantilica.analytics.schema_tipos import _DType


@dataclass(frozen=True)
class Field:
    """A field in a data contract.

    Attributes:
        name (str): The name of the field.
        dtype (pl.DataType | type[pl.DataType]): The expected Polars data type
            (instance or class, e.g. ``pl.Int64``).
        required (bool, optional): Whether the field must be present. Defaults to
            True.
        description (str | None, optional): An optional description of the field.
            Defaults to None.
        nullable (bool, optional): Whether the field may contain null values.
            Defaults to True.

    The attributes below belong to the *typed* contract (see the module
    docstring) and are ignored by a Python contract:

    Attributes:
        nome_na_fonte (tuple[str, ...]): Synonyms of the column in the source,
            one per era; matched ignoring case, accents, spaces and punctuation.
            Two columns may declare synonyms that differ only in punctuation or
            accents (``Q67`` and ``Q6_7``): a header that is exactly one of them
            (then, differing only in case) goes to its column; one that matches
            only ignoring punctuation (``Q-6-7``) is an error.
        tipo (str | None): The TOML type (``"date"``, ``"decimal(18,2)"``...).
        formato (str | tuple[str, ...] | None): Parser of a ``date``/``timestamp``/
            ``time`` column: one name or several, tried in order (the first that
            recognises the text wins; see :func:`formatos_de`). A ``float64``
            column may declare ``"dms_lat"`` or ``"dms_lon"`` (one only): degrees,
            minutes and seconds read as decimal degrees; ``"dms_lat_dp"`` and
            ``"dms_lon_dp"`` read them written with colons (``-12:29:43,653``).
        sentinelas (tuple[str, ...]): Texts that mean null (besides empty).
        verdadeiro (tuple[str, ...]): Texts that mean true (``bool``).
        falso (tuple[str, ...]): Texts that mean false (``bool``).
        separador_decimal (str | None): ``","``, ``"."``, ``"ambos"`` (a
            ``float64``/``decimal`` column that uses either, never thousands) or
            ``None`` (automatic).
        max_invalid_frac (float | None): Tolerated share of values that fail
            the cast; ``None`` uses the contract's value.
        limpeza (str | None): Cleaning of a ``string`` column: ``"aparar"``
            strips spaces at both ends (before the sentinels are looked up);
            ``"digitos"`` removes every character that is not a digit (a letter
            in the value is a cast failure, never dropped); ``"alfanumerico"``
            removes the mask (everything that is not ``0-9A-Za-z``) and turns the
            letters to upper case (a CNPJ with letters). A value with nothing
            left, or longer than ``tamanho``, is a cast failure.
        tamanho (int | None): With ``digitos`` or ``alfanumerico``, the length of
            the result: an all-digit value is padded with zeros on the left to
            it, and one with letters must have exactly ``tamanho`` characters.
        minimo (int | None): With ``tamanho``, the shortest value accepted
            (1 to ``tamanho``): a value with fewer characters is a cast failure
            instead of being padded (``minimo = 7`` on a CEP of 8: only a lost
            leading zero is repaired).
        remover_prefixo (tuple[str, ...]): Numeric columns only: literals that may
            precede the number (``("R$",)``). At most one is removed from the start
            of the text (after the sentinels are looked up and the ends trimmed,
            before the number is read), together with the blanks after it; a sign
            before the literal is kept (``-R$ 5`` is ``-5``). The literal is
            optional in each value (``1.234,56`` stays valid), compared exactly (a
            ``kg`` does not remove ``KG``; declare both). A value that is only the
            literal, or whose rest is not a number, is a cast failure.
        remover_sufixo (tuple[str, ...]): The same for literals that follow the
            number (``("%", "KG")``), with the blanks before it.
        separador_milhar (str | None): ``"espaco"`` (numeric columns only): a
            space, a no-break space (U+00A0) or a narrow no-break space (U+202F)
            between groups of exactly three digits is a thousands separator too:
            ``2 154,00`` is 2154.00. It adds to the other rules of the column and
            takes nothing from them (``1.234,56`` stays valid with ``","``);
            the separator before the decimals follows ``separador_decimal``
            (``","``, ``"."``; automatic and ``"ambos"`` take either). A group that
            is not three digits (``2 15``, ``2  154``) is a failure. ``None``
            (the default): a space inside a number is a failure.
        pivo_ano (int | None): Pivot of a two-digit year, 1 to 99: ``yy`` below it is
            ``20yy`` and from it ``19yy`` (``50``: ``49`` is 2049 and ``50`` is
            1950). A two-digit year is ambiguous, so ``dmy2`` (and the other
            formats of that kind that have no default) cannot be declared without
            it; ``dmy_mmm2`` and ``dmy_mmm2_opt`` use 50 when it is absent. One
            pivot serves every two-digit-year format of the column's list.
        unidade (str | None): Unit of the measure.
        chave_cruzamento (bool): Whether the column is a join key.
        anos (tuple[int, int] | None): ``(first, last)`` year of an annual series
            (a *template* with ``{ano}`` in its names; see the module docstring).
        data_minima (str | None): ``date``/``timestamp`` columns: earliest plausible
            date, ISO (``"1900-01-01"``). A converted value before it becomes null
            and counts as a cast failure. Enters the contract hash.
        data_maxima (str | None): The latest plausible date, ISO, or ``"geracao"``
            (the file's generation date, when the converter reports it through
            :meth:`DataContract.com_geracao`; without it there is no upper limit).
            Enters the contract hash.
        dominio (str | None): Documentation only (outside the hash): the lookup
            table that gives the meaning of the codes, ``"<dataset>/<tabela>"``.
        dominio_posicao (int | None): Documentation only: 1-based position of the
            column's code inside a composite code of ``dominio`` (needs ``dominio``).
        dominio_tamanho (int | None): Documentation only: length of that part.
        dominios_agrupamento (tuple[str, ...]): Documentation only: tables
            (``"<dataset>/<tabela>"``) that group the codes of this column.
        dominios_por_epoca (tuple[Epoca, ...]): Documentation only: the lookup
            table by period of the row, instead of ``dominio``.
        derivada (bool): Documentation only: the column is computed from others
            of the source, not read as is (needs ``derivada_de``).
        derivada_de (tuple[str, ...]): Documentation only: the source columns or
            fields it is computed from.
    """

    name: str
    dtype: _DType
    required: bool = True
    description: str | None = None
    nullable: bool = True
    nome_na_fonte: tuple[str, ...] = ()
    tipo: str | None = None
    formato: str | tuple[str, ...] | None = None
    sentinelas: tuple[str, ...] = ()
    verdadeiro: tuple[str, ...] = ()
    falso: tuple[str, ...] = ()
    separador_decimal: str | None = None
    max_invalid_frac: float | None = None
    unidade: str | None = None
    chave_cruzamento: bool = False
    limpeza: str | None = None
    tamanho: int | None = None
    minimo: int | None = None
    remover_prefixo: tuple[str, ...] = ()
    remover_sufixo: tuple[str, ...] = ()
    pivo_ano: int | None = None
    anos: tuple[int, int] | None = None
    separador_milhar: str | None = None
    data_minima: str | None = None
    data_maxima: str | None = None
    dominio: str | None = None
    dominio_posicao: int | None = None
    dominio_tamanho: int | None = None
    dominios_agrupamento: tuple[str, ...] = ()
    derivada: bool = False
    derivada_de: tuple[str, ...] = ()
    dominios_por_epoca: tuple[contrato_dominio.Epoca, ...] = ()

    def __post_init__(self) -> None:
        for key in (
            "remover_prefixo",
            "remover_sufixo",
            "anos",
            "dominios_agrupamento",
            "derivada_de",
            "dominios_por_epoca",
        ):
            if isinstance(getattr(self, key), list):
                object.__setattr__(self, key, tuple(getattr(self, key)))
        # A list of one name is that name; a list is a tuple (hashable, canonical).
        fmt = self.formato
        if isinstance(fmt, (list, tuple)):
            fmt = tuple(fmt)
            object.__setattr__(self, "formato", fmt[0] if len(fmt) == 1 else fmt)

    @property
    def source_names(self) -> tuple[str, ...]:
        """Every name the source may use for this column (its own included).

        The own name is a synonym of this column only: when another column
        declares the same name in ``nome_na_fonte``, that column gets it (see
        :func:`~quantilica.analytics.lake_tipos.match_columns`).
        """
        return (self.name, *self.nome_na_fonte)

    def to_arrow(self) -> pa.Field:
        """Convert the field to a PyArrow field.

        Returns:
            pa.Field: The equivalent PyArrow field, with nullability derived
            from :attr:`nullable`.
        """
        arrow_type = (
            pl.DataFrame(schema={self.name: self.dtype})
            .to_arrow()
            .schema.field(self.name)
            .type
        )
        return pa.field(self.name, arrow_type, nullable=self.nullable)
