"""Validation of the declaration of a column read from TOML."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from quantilica.analytics import contrato_dominio
from quantilica.analytics.contrato_decoracao import decoration_problems
from quantilica.analytics.schema_tipos import (
    CODE_CLEANINGS,
    COORD_FORMATS,
    DATE_FORMATS,
    EXCLUSIVE_FORMATS,
    MAX_DIGITS_SIZE,
    PIVOT_FORMATS,
    PIVOT_REQUIRED,
    TEXT_CLEANINGS,
    THOUSANDS_SEPARATORS,
    TIME_FORMATS,
    TIMESTAMP_FORMATS,
    ContratoInvalido,
    formatos_de,
    parse_type,
    type_name,
)

if TYPE_CHECKING:
    from quantilica.analytics.schema_campo import Field


def _toml(value: Any) -> str:
    """A TOML literal for a string, number, bool or list of those."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, list):
        return "[" + ", ".join(_toml(v) for v in value) + "]"
    if isinstance(value, dict):
        pares = ", ".join(
            f"{k} = {_toml(v)}" for k, v in value.items() if v is not None
        )
        return "{" + pares + "}"
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    return repr(value)


_COLUMN_KEYS = {
    "nome",
    "nome_na_fonte",
    "tipo",
    "formato",
    "sentinelas",
    "verdadeiro",
    "falso",
    "separador_decimal",
    "limpeza",
    "tamanho",
    "minimo",
    "remover_prefixo",
    "remover_sufixo",
    "separador_milhar",
    "pivo_ano",
    "anos",
    "max_invalid_frac",
    "obrigatoria",
    "descricao",
    "unidade",
    "chave_cruzamento",
    "data_minima",
    "data_maxima",
    "dominio",
    "dominio_posicao",
    "dominio_tamanho",
    "dominios_agrupamento",
    "derivada",
    "derivada_de",
    "dominios_por_epoca",
}
_DATASET_KEYS = {"id", "contract_version", "colunas_extras", "max_invalid_frac"}


def _text_list(value: Any, where: str, key: str) -> tuple[str, ...]:
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ContratoInvalido(f"{where}: {key} deve ser uma lista de textos")
    return tuple(value)


def _field_problems(f: Field) -> list[str]:
    """Rules of a column that depend only on the column."""
    problems: list[str] = []
    tipo = f.tipo or type_name(f.dtype)
    try:
        parse_type(tipo)
    except ContratoInvalido as exc:
        return [str(exc)]
    if tipo in ("date", "timestamp", "timestamp_utc", "time"):
        known = {"date": DATE_FORMATS, "time": TIME_FORMATS}.get(
            tipo, TIMESTAMP_FORMATS
        )
        fmts = formatos_de(f)
        if f.formato is None or (isinstance(f.formato, tuple) and not fmts):
            problems.append(f"{tipo} exige formato entre {', '.join(known)}")
        elif not all(isinstance(x, str) for x in fmts):
            problems.append("formato deve ser um texto ou uma lista de textos")
        else:
            bad = [x for x in fmts if x not in known]
            if bad:
                problems.append(
                    f"{tipo} exige formato entre {', '.join(known)} (veio {bad[0]!r})"
                )
            dup = sorted({x for x in fmts if fmts.count(x) > 1})
            if dup:
                problems.append(f"formato repetido na lista: {', '.join(dup)}")
            problems.extend(
                f"formatos {a} e {b} não podem ficar na mesma lista: leem os mesmos "
                "dígitos, e uma data impossível num sairia como outra data no outro"
                for a in fmts
                for b in EXCLUSIVE_FORMATS.get(a, ())
                if b in fmts
            )
    elif tipo == "float64" and f.formato is not None:
        fmts = formatos_de(f)
        if len(fmts) != 1 or fmts[0] not in COORD_FORMATS:
            problems.append(
                f"float64 só aceita formato {' ou '.join(COORD_FORMATS)} (coordenada "
                f"em graus, minutos e segundos), com um único formato (veio {fmts!r})"
            )
        elif f.separador_decimal is not None:
            problems.append(
                f"formato {fmts[0]} não combina com separador_decimal: os segundos "
                "aceitam ponto ou vírgula"
            )
        elif f.remover_prefixo or f.remover_sufixo:
            problems.append(
                f"formato {fmts[0]} não combina com remover_prefixo/remover_sufixo: "
                "o hemisfério e as marcas já fazem parte da coordenada"
            )
        elif f.separador_milhar is not None:
            problems.append(
                f"formato {fmts[0]} não combina com separador_milhar: a coordenada "
                "não tem separador de milhar"
            )
    elif f.formato is not None:
        problems.append(
            "formato só vale para date, timestamp, time e float64 "
            f"({', '.join(COORD_FORMATS)})"
        )
    problems.extend(_pivot_problems(f, tipo))
    if tipo == "bool":
        if not f.verdadeiro or not f.falso:
            problems.append("bool exige verdadeiro e falso")
        elif {v.lower() for v in f.verdadeiro} & {v.lower() for v in f.falso}:
            problems.append("verdadeiro e falso têm valores em comum")
    elif f.verdadeiro or f.falso:
        problems.append("verdadeiro/falso só valem para bool")
    numeric = tipo in ("int32", "int64", "float64") or tipo.startswith("decimal")
    if f.separador_decimal is not None and (
        not numeric or f.separador_decimal not in (",", ".", "ambos")
    ):
        problems.append(
            'separador_decimal só vale para tipos numéricos: "," , "." ou "ambos"'
        )
    elif f.separador_decimal == "ambos" and tipo in ("int32", "int64"):
        problems.append(
            'separador_decimal = "ambos" só vale para float64 e decimal(p,s), '
            "não para inteiros"
        )
    if f.separador_milhar is not None:
        if f.separador_milhar not in THOUSANDS_SEPARATORS:
            problems.append(
                "separador_milhar deve ser "
                f"{' ou '.join(map(repr, THOUSANDS_SEPARATORS))} "
                f"(veio {f.separador_milhar!r})"
            )
        elif not numeric:
            problems.append(
                "separador_milhar só vale para tipos numéricos "
                "(int32, int64, float64, decimal)"
            )
    if f.limpeza is not None and f.limpeza not in TEXT_CLEANINGS:
        problems.append(f"limpeza deve ser {' ou '.join(map(repr, TEXT_CLEANINGS))}")
    elif f.limpeza is not None and tipo != "string":
        problems.append("limpeza só vale para colunas string")
    if f.tamanho is not None:
        if f.limpeza not in CODE_CLEANINGS:
            problems.append('tamanho só vale com limpeza = "digitos" ou "alfanumerico"')
        elif (
            isinstance(f.tamanho, bool)
            or not isinstance(f.tamanho, int)
            or not 1 <= f.tamanho <= MAX_DIGITS_SIZE
        ):
            problems.append(f"tamanho deve ser um inteiro de 1 a {MAX_DIGITS_SIZE}")
    if f.minimo is not None:
        if f.limpeza not in CODE_CLEANINGS or f.tamanho is None:
            problems.append(
                'minimo só vale com tamanho e limpeza = "digitos" ou "alfanumerico"'
            )
        elif (
            isinstance(f.minimo, bool)
            or not isinstance(f.minimo, int)
            or not isinstance(f.tamanho, int)
            or not 1 <= f.minimo <= f.tamanho
        ):
            problems.append("minimo deve ser um inteiro de 1 até o tamanho")
    problems.extend(decoration_problems(f, numeric))
    problems.extend(contrato_dominio.problemas(f, tipo))
    if f.max_invalid_frac is not None and not 0 <= f.max_invalid_frac <= 1:
        problems.append("max_invalid_frac deve ficar entre 0 e 1")
    return problems


def _pivot_problems(f: Field, tipo: str) -> list[str]:
    """Rules of ``pivo_ano``: needed (or allowed) only by two-digit-year formats."""
    fmts = formatos_de(f) if tipo in ("date", "timestamp", "timestamp_utc") else ()
    uses = [x for x in fmts if x in PIVOT_FORMATS]
    needs = [x for x in fmts if x in PIVOT_REQUIRED]
    if f.pivo_ano is None:
        if needs:
            return [
                f"o formato {needs[0]!r} tem ano de dois dígitos: declare pivo_ano "
                "(1 a 99: o ano abaixo dele é 20aa, a partir dele 19aa)"
            ]
        return []
    if (
        isinstance(f.pivo_ano, bool)
        or not isinstance(f.pivo_ano, int)
        or not 1 <= f.pivo_ano <= 99
    ):
        return ["pivo_ano deve ser um inteiro de 1 a 99"]
    if not uses:
        return [
            "pivo_ano só vale com formato de ano de dois dígitos "
            f"({', '.join(PIVOT_FORMATS)})"
        ]
    return []
