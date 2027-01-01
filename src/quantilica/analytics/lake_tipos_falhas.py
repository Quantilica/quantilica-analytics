"""Cast failures: limit check, report and result of a conformed frame."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, cast

import polars as pl

from quantilica.analytics.lake_tipos_base import EXAMPLES, TiposError
from quantilica.analytics.lake_tipos_regras import AMBIGUOUS_HINT, MICRO_HINT
from quantilica.analytics.schema import DataContract, Field, formatos_de

# --- failure limit -----------------------------------------------------------------


def _limit(contract: DataContract, f: Field) -> float:
    return (
        f.max_invalid_frac
        if f.max_invalid_frac is not None
        else contract.max_invalid_frac
    )


def check_failures(
    contract: DataContract,
    stats: Mapping[str, tuple[int, int]],
    examples: Callable[[str], list[str]],
    extra_fields: Mapping[str, Field] | None = None,
) -> dict[str, int]:
    """Apply ``max_invalid_frac``; the failures that remain are the ``cast_nulls``.

    Args:
        contract: The typed contract.
        stats: ``{column: (failures, values tried)}``; a value is *tried* when it
            is neither empty nor a sentinel.
        examples: ``examples(column)`` gives up to five failing values (only
            called for a column that goes over the limit).
        extra_fields: Fields of columns the contract does not declare (the
            reserved ``bbox_*``), held to the contract's ``max_invalid_frac``.

    Returns:
        ``{column: failures}`` of the columns with failures within the limit.

    Raises:
        TiposError: One or more columns are over their limit; the message lists
            each with its count and examples.
    """
    by_name = {**(extra_fields or {}), **{f.name: f for f in contract.fields}}
    over: list[str] = []
    kept: dict[str, int] = {}
    for name, (failures, tried) in stats.items():
        if not failures:
            continue
        f = by_name[name]
        limit = _limit(contract, f)
        if failures / max(tried, 1) > limit:
            sample = examples(name)[:EXAMPLES]
            micro = (
                f"; {MICRO_HINT}" if f.tipo in ("timestamp", "timestamp_utc") else ""
            )
            hint = micro or (
                f"; {AMBIGUOUS_HINT}"
                if f.separador_decimal is None
                and f.formato is None
                and (
                    f.tipo in ("int32", "int64", "float64")
                    or cast(str, f.tipo).startswith("decimal")
                )
                else ""
            )
            faixa = (
                f" ou ficam fora da faixa [{f.data_minima or '-'}, "
                f"{f.data_maxima or '-'}]"
                if f.data_minima is not None or f.data_maxima is not None
                else ""
            )
            over.append(
                f"{name} ({f.tipo}"
                + (f", {', '.join(formatos_de(f))}" if f.formato else "")
                + f"): {failures} de {tried} valores não convertem{faixa} "
                f"({failures / max(tried, 1):.4%} > {limit:.4%}); "
                f"exemplos: {sample}{hint}"
            )
        else:
            kept[name] = failures
    if over:
        raise TiposError(
            f"o contrato {contract.dataset_id!r} (versão {contract.version}) "
            "derrubou a conversão por falha de cast acima do limite:\n- "
            + "\n- ".join(over)
        )
    return kept


def cast_report(
    contract: DataContract,
    stats: Mapping[str, tuple[int, int]],
    extra_fields: Mapping[str, Field] | None = None,
) -> dict[str, dict[str, Any]]:
    """``{column: {"falhas", "tentados", "limite"}}`` of the columns with failures.

    The footer entry ``quantilica.cast_report``: the audit needs the denominator
    (the values tried, not the rows) and the limit the column was held to.
    """
    by_name = {**(extra_fields or {}), **{f.name: f for f in contract.fields}}
    return {
        name: {
            "falhas": int(failures),
            "tentados": int(tried),
            "limite": _limit(contract, by_name[name]),
        }
        for name, (failures, tried) in stats.items()
        if failures
    }


# --- Polars frames -----------------------------------------------------------------


@dataclass
class Conformed:
    """Result of :func:`conform_polars`.

    Attributes:
        data: The typed frame (same kind, eager or lazy, as the input), columns in
            contract order, then the kept extras, then the reserved columns
            (``geom_wkb``, ``bbox_*``, ``_origem``...) untouched, in source order.
        cast_nulls: ``{column: values that failed and became null}`` (only
            columns with failures, all within their limit).
        missing: Declared columns the source lacked (null of the contract type).
        cast_report: ``{column: {"falhas", "tentados", "limite"}}`` for the same
            columns (see :func:`cast_report`).
    """

    data: pl.DataFrame | pl.LazyFrame
    cast_nulls: dict[str, int]
    missing: list[str]
    cast_report: dict[str, dict[str, Any]] = field(default_factory=dict)
