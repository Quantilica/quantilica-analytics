"""Regras de ``remover_prefixo`` e ``remover_sufixo`` do contrato de colunas.

Moradia própria para não engordar :mod:`quantilica.analytics.schema`; o texto das
regras e das mensagens é o mesmo de sempre.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from quantilica.analytics.schema import Field

MAX_DECORATIONS = 16  # literals per remover_prefixo / remover_sufixo
MAX_DECORATION_LEN = 32  # characters per literal


def _literal_problem(key: str, lit: str, edge: int) -> str | None:
    """The first rule a literal of ``remover_prefixo``/``remover_sufixo`` breaks."""
    if not lit:
        return f"{key}: literal vazio"
    if len(lit) > MAX_DECORATION_LEN:
        return f"{key}: o literal {lit!r} passa de {MAX_DECORATION_LEN} caracteres"
    if lit[0].isspace() or lit[-1].isspace():
        return (
            f"{key}: o literal {lit!r} tem espaço nas pontas (o espaço entre "
            "o literal e o número já é ignorado)"
        )
    if any(ord(ch) < 32 for ch in lit):
        return f"{key}: o literal {lit!r} tem caractere de controle"
    if lit[edge].isdigit() or lit[edge] in "+-.,":
        return (
            f"{key}: o literal {lit!r} "
            f"{'termina' if edge else 'começa'} em dígito, sinal ou separador "
            "decimal, que se confunde com o número"
        )
    return None


def decoration_problems(f: Field, numeric: bool) -> list[str]:
    """Rules of ``remover_prefixo`` and ``remover_sufixo`` (literals around a number).

    Numeric columns only; each literal is a non-empty text without blanks or control
    characters at the ends (the blanks between the literal and the number are
    ignored anyway), does not touch the number with a digit, sign or decimal
    separator (``R$1`` would swallow the number), and no literal of a list is a
    prefix (``remover_prefixo``) or a suffix (``remover_sufixo``) of another of the
    same list, which would make the one removed depend on the order.
    """
    problems: list[str] = []
    for key, lits, edge in (
        ("remover_prefixo", f.remover_prefixo, -1),
        ("remover_sufixo", f.remover_sufixo, 0),
    ):
        if not lits:
            continue
        if not numeric:
            problems.append(
                f"{key} só vale para tipos numéricos (int32, int64, float64, decimal)"
            )
            continue
        if not isinstance(lits, tuple) or not all(isinstance(x, str) for x in lits):
            problems.append(f"{key} deve ser uma lista de textos")
            continue
        if len(lits) > MAX_DECORATIONS:
            problems.append(f"{key} aceita no máximo {MAX_DECORATIONS} literais")
        problems.extend(
            p for lit in lits if (p := _literal_problem(key, lit, edge)) is not None
        )
        dup = sorted({x for x in lits if lits.count(x) > 1})
        if dup:
            problems.append(f"{key} repetido: {', '.join(map(repr, dup))}")
        for a in lits:
            for b in lits:
                if a != b and a and (b.startswith(a) if edge else b.endswith(a)):
                    problems.append(
                        f"{key}: {a!r} é {'prefixo' if edge else 'sufixo'} de {b!r}; "
                        "o literal removido dependeria da ordem"
                    )
    return problems
