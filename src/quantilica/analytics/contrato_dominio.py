"""Chaves de domínio, derivação e faixa de data do contrato de colunas.

Moradia própria para não engordar :mod:`quantilica.analytics.schema`.

* **Só documentação (fora do ``sha256``):** ``dominio`` (``"<dataset>/<tabela>"``),
  ``dominio_posicao`` e ``dominio_tamanho`` (parte do código composto que o domínio
  descreve), ``dominios_agrupamento`` (lista de ``"<dataset>/<tabela>"``),
  ``derivada`` e ``derivada_de``.
* **Entram no ``sha256``:** ``data_minima`` e ``data_maxima``, só em coluna
  ``date``/``timestamp``/``timestamp_utc``: data ISO fixa (``"1900-01-01"``); a
  ``data_maxima`` aceita também ``"geracao"`` (a data de geração do arquivo, quando o
  conversor a informa por :meth:`~quantilica.analytics.schema.DataContract.com_geracao`;
  sem ela não há limite superior). Um valor convertido fora de ``[data_minima,
  data_maxima]`` vira nulo e conta como falha de conversão.
"""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from quantilica.analytics.schema import Field

GERACAO = "geracao"
TIPOS_TEMPORAIS = ("date", "timestamp", "timestamp_utc")
DOMINIO_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]*/[a-z0-9][a-z0-9_.-]*$")
_DATA_ISO = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def data_texto(valor: Any) -> Any:
    """O valor lido do TOML de ``data_minima``/``data_maxima`` como texto ISO.

    Uma data nativa do TOML (``data_minima = 1900-01-01``) vira ``"1900-01-01"``;
    qualquer outra coisa passa como veio (a validação recusa o que não for texto).
    """
    if isinstance(valor, datetime):
        return valor  # data e hora: a validação recusa
    if isinstance(valor, date):
        return valor.isoformat()
    return valor


def data_iso(texto: Any) -> date | None:
    """A data de um texto ``AAAA-MM-DD`` válido; ``None`` se não for."""
    if not isinstance(texto, str) or not _DATA_ISO.match(texto):
        return None
    try:
        return date.fromisoformat(texto)
    except ValueError:
        return None


def faixa(f: Field) -> tuple[date | None, date | None]:
    """Limites efetivos da faixa de uma coluna; ``"geracao"`` sem data é sem limite."""
    return data_iso(f.data_minima), data_iso(f.data_maxima)


def _lista_dominios(valores: tuple[str, ...]) -> list[str]:
    return [v for v in valores if not isinstance(v, str) or not DOMINIO_RE.match(v)]


def _inteiro_positivo(valor: Any) -> bool:
    return isinstance(valor, int) and not isinstance(valor, bool) and valor >= 1


def problemas(f: Field, tipo: str) -> list[str]:
    """Regras das chaves de domínio, derivação e faixa de data de uma coluna."""
    out: list[str] = []
    if f.dominio is not None and (
        not isinstance(f.dominio, str) or not DOMINIO_RE.match(f.dominio)
    ):
        out.append(
            f"dominio deve ser '<dataset>/<tabela>' em minúsculas (veio {f.dominio!r})"
        )
    for chave in ("dominio_posicao", "dominio_tamanho"):
        valor = getattr(f, chave)
        if valor is None:
            continue
        if not _inteiro_positivo(valor):
            out.append(f"{chave} deve ser um inteiro >= 1")
        elif f.dominio is None:
            out.append(f"{chave} só vale com dominio")
    ruins = _lista_dominios(f.dominios_agrupamento)
    if ruins:
        out.append(
            "dominios_agrupamento deve ser uma lista de '<dataset>/<tabela>' "
            f"(veio {ruins[0]!r})"
        )
    if not isinstance(f.derivada, bool):
        out.append("derivada deve ser true ou false")
    elif f.derivada and not f.derivada_de:
        out.append(
            "derivada = true exige derivada_de (as colunas ou campos de onde sai)"
        )
    if any(not isinstance(v, str) or not v.strip() for v in f.derivada_de):
        out.append("derivada_de deve listar nomes não vazios")
    out.extend(_problemas_faixa(f, tipo))
    return out


def _problemas_faixa(f: Field, tipo: str) -> list[str]:
    if f.data_minima is None and f.data_maxima is None:
        return []
    declaradas = [
        (k, getattr(f, k))
        for k in ("data_minima", "data_maxima")
        if getattr(f, k) is not None
    ]
    if tipo not in TIPOS_TEMPORAIS:
        return [
            "data_minima e data_maxima só valem em coluna date, timestamp ou "
            f"timestamp_utc (a coluna é {tipo})"
        ]
    out: list[str] = []
    for chave, valor in declaradas:
        if chave == "data_maxima" and valor == GERACAO:
            continue
        if data_iso(valor) is None:
            extra = ' ou "geracao"' if chave == "data_maxima" else ""
            out.append(
                f"{chave} deve ser uma data ISO AAAA-MM-DD{extra} (veio {valor!r})"
            )
    minima, maxima = faixa(f)
    if minima is not None and maxima is not None and minima > maxima:
        out.append(
            f"data_minima ({f.data_minima}) é posterior a data_maxima ({f.data_maxima})"
        )
    return out
