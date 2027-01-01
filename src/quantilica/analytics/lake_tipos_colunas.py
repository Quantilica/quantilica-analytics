"""Matching of the raw columns to the fields of a contract."""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from quantilica.analytics.lake_nomes import RESERVADOS, normalizar_nome
from quantilica.analytics.lake_tipos_base import TiposError
from quantilica.analytics.schema import DataContract, Field, fold_name

# --- matching the source header ----------------------------------------------------


@dataclass
class Match:
    """How a source header lines up with a typed contract.

    Attributes:
        pairs: ``(source name or None, field)`` in contract order; ``None`` marks
            a declared column the source does not have.
        extras: ``(source name, output name)`` of source columns the contract
            does not declare, kept as text (``colunas_extras="manter_normalizada"``).
        missing: names of the declared columns the source lacks (the ones a
            partition key supplies are not listed).
        reserved: ``(source name, reserved name)`` of the source columns that are
            the engine's own (:data:`quantilica.analytics.lake_nomes.RESERVADOS`:
            ``geom_wkb``, ``bbox_*``, ``_origem``...), recognised ignoring case and
            punctuation (``GEOM_WKB``, ``Geom WKB``). They are neither declared nor
            extras: they pass through after the contract's columns, in the source
            order, under the reserved name, and their type is checked
            (:func:`reserved_field`, :func:`check_reserved_dtype`).
        contract: The contract of ``match_columns`` with its annual series
            resolved (:meth:`DataContract.resolve`): look the fields up in it.
    """

    pairs: list[tuple[str | None, Field]]
    extras: list[tuple[str, str]] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    reserved: list[tuple[str, str]] = field(default_factory=list)
    contract: DataContract = field(kw_only=True)


def reserved_key(source: str) -> str | None:
    """The reserved name a source column stands for, ignoring case and punctuation.

    ``GEOM_WKB``, ``Geom WKB`` and ``Bbox_MinX`` are ``geom_wkb`` and ``bbox_minx``;
    ``_ORIGEM`` is ``_origem``. ``None``: an ordinary column.
    """
    low = source.lower()
    if low in RESERVADOS:
        return low
    named = normalizar_nome(source)
    return named if named in RESERVADOS else None


_BINARY_RESERVED = ("geom_wkb", "geom_wkb_original")


def reserved_field(name: str) -> Field | None:
    """The field that reads a reserved column: ``float64`` for ``bbox_*``, or ``None``.

    The other reserved columns need no parser: ``geom_wkb`` and ``geom_wkb_original``
    are binary, ``geom_status`` and ``_origem`` are text. A ``bbox_*`` from text is
    read as ``float64`` with the point as decimal separator and the contract's
    ``max_invalid_frac``.
    """
    if RESERVADOS.get(name) != "float64":
        return None
    return Field(name, pl.Float64, tipo="float64", separador_decimal=".")


def check_reserved_dtype(name: str, source: str, dtype: Any) -> None:
    """Refuse a reserved column whose Polars type cannot be what the lake stores.

    ``geom_wkb``/``geom_wkb_original`` must be binary (a text column is a WKB nobody
    decoded); ``bbox_*`` numeric or text (it becomes ``float64``); ``geom_status``
    and ``_origem`` anything that has a text form (not binary, list or struct).

    Raises:
        TiposError: The type is impossible for that column.
    """
    kind = RESERVADOS[name]
    if kind == "binary":
        if dtype not in (pl.Binary, pl.Null):
            raise TiposError(
                f"{name} precisa ser binário; o conversor deve decodificar o WKB "
                f"antes (a coluna {source!r} da fonte é {dtype})"
            )
    elif kind == "float64":
        if not (dtype.is_numeric() or dtype in (pl.String, pl.Null)):
            raise TiposError(
                f"{name} precisa ser numérico ou texto com ponto decimal "
                f"(float64); a coluna {source!r} da fonte é {dtype}"
            )
    elif dtype in (pl.Binary, pl.Object) or dtype.is_nested():
        raise TiposError(
            f"{name} precisa ser texto; a coluna {source!r} da fonte é {dtype}"
        )


def _pick_candidate(
    contract: DataContract,
    source: str,
    candidates: list[tuple[Field, list[str]]],
) -> Field:
    """Choose among columns whose synonyms fold to the same key as ``source``.

    The exact name (punctuation and case kept) wins, then the name that differs
    only in case. A header that matches none exactly (``Q-6-7`` for ``Q67`` and
    ``Q6_7``) is ambiguous: an error that lists the candidates.
    """
    for same in (
        lambda s: s == source,
        lambda s: s.casefold() == source.casefold(),
    ):
        hits = [f for f, names in candidates if any(same(n) for n in names)]
        if len(hits) == 1:
            return hits[0]
    listed = "; ".join(
        f"{f.name!r} (declara {', '.join(repr(n) for n in names)})"
        for f, names in candidates
    )
    raise TiposError(
        f"o cabeçalho {source!r} da fonte casa, ignorando a pontuação, com mais de "
        f"uma coluna do contrato {contract.dataset_id!r}: {listed}; escreva o nome "
        "exato de uma delas"
    )


def match_columns(
    contract: DataContract,
    source_names: Sequence[str],
    *,
    partition_keys: Collection[str] = (),
) -> Match:
    """Pair the source columns with the contract.

    Raises:
        TiposError: A source column is not declared (``colunas_extras="erro"``),
            two source columns match one contract column, a source column matches,
            ignoring punctuation, the synonyms of more than one contract column
            without being the exact name of one of them, or a column declared
            ``obrigatoria`` is absent. A reserved column (``Match.reserved``) is
            never an error.

    The match ignores case, accents, spaces and punctuation, except when two
    columns declare synonyms that differ only in punctuation or accents (``Q67`` and
    ``Q6_7``): then the exact name wins, then the name that differs only in case.
    """
    contract = contract.resolve(source_names, error=TiposError)
    # A synonym declared in ``nome_na_fonte`` outranks the own name of another column
    # (``CNPJ`` is the declared name of ``cnpj_basico`` even if ``cnpj`` exists);
    # ``check_definition`` rules out two columns claiming the same own name or two
    # synonyms that differ only in case. Synonyms that differ only in punctuation
    # (``Q67``, ``Q6_7``) are told apart by :func:`_pick_candidate`.
    declared: dict[str, dict[str, tuple[Field, list[str]]]] = {}
    own: dict[str, dict[str, tuple[Field, list[str]]]] = {}
    for f in contract.fields:
        for name in f.nome_na_fonte:
            claim = declared.setdefault(fold_name(name), {})
            claim.setdefault(f.name, (f, []))[1].append(name)
    for f in contract.fields:
        claim = own.setdefault(fold_name(f.name), {})
        claim.setdefault(f.name, (f, []))[1].append(f.name)

    def lookup(source: str) -> Field | None:
        key = fold_name(source)
        found_by = declared.get(key) or own.get(key)
        if not found_by:
            return None
        if len(found_by) == 1:
            return next(iter(found_by.values()))[0]
        return _pick_candidate(contract, source, list(found_by.values()))

    found: dict[str, str] = {}  # contract name -> source name
    extras: list[str] = []
    reserved: list[tuple[str, str]] = []
    for source in source_names:
        f = lookup(source)
        if f is None:
            # A reserved column is the engine's own (geometry, bbox, origin): the
            # contract does not declare it and it is never converted to text.
            key = reserved_key(source)
            if key is None:
                extras.append(source)
                continue
            if clash := next((s for s, k in reserved if k == key), None):
                raise TiposError(
                    f"as colunas {clash!r} e {source!r} da fonte são a mesma coluna "
                    f"reservada {key!r}"
                )
            reserved.append((source, key))
        elif f.name in found:
            raise TiposError(
                f"as colunas {found[f.name]!r} e {source!r} da fonte casam com a "
                f"mesma coluna {f.name!r} do contrato {contract.dataset_id!r}"
            )
        else:
            found[f.name] = source
    if extras and contract.colunas_extras == "erro":
        raise TiposError(
            f"colunas da fonte que o contrato {contract.dataset_id!r} não declara: "
            f"{extras} (declare-as com nome_na_fonte ou use "
            'colunas_extras = "manter_normalizada")'
        )
    folded_keys = {fold_name(k) for k in partition_keys}
    pairs = [(found.get(f.name), f) for f in contract.fields]
    missing = [
        f.name
        for src, f in pairs
        if src is None and fold_name(f.name) not in folded_keys
    ]
    required = [f.name for src, f in pairs if src is None and f.required]
    required = [n for n in required if n in missing]
    if required:
        raise TiposError(
            f"o contrato {contract.dataset_id!r} exige as colunas {required}, "
            "ausentes na fonte"
        )
    taken = {f.name for f in contract.fields} | set(RESERVADOS)
    out: list[tuple[str, str]] = []
    for source in extras:
        base = normalizar_nome(source)
        name, n = base, 1
        while name in taken:
            n += 1
            suffix = f"_{n}"
            name = base[: 63 - len(suffix)] + suffix
        taken.add(name)
        out.append((source, name))
    return Match(pairs, out, missing, reserved, contract=contract)
