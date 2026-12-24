"""A fachada ``quantilica.analytics.lake`` reexporta de forma explícita (``X as X``).

Sem isso o pyright dos fetchers trata o nome como privado do módulo.
"""

from __future__ import annotations

import ast
from pathlib import Path

from quantilica.analytics import lake

# têm API própria: a fachada os importa para uso interno
MODULOS_COM_API_PROPRIA = {
    "quantilica.analytics.lake_parquet",
    "quantilica.analytics.lake_tipos",
}


def test_todo_nome_publico_dos_submodulos_e_reexportado_explicitamente() -> None:
    arvore = ast.parse(Path(lake.__file__).read_text(encoding="utf-8"))
    implicitos = [
        alias.name
        for no in arvore.body
        if isinstance(no, ast.ImportFrom)
        and (no.module or "").startswith("quantilica.analytics.lake_")
        and no.module not in MODULOS_COM_API_PROPRIA
        for alias in no.names
        if not (alias.asname or alias.name).startswith("_")
        and alias.asname != alias.name
    ]
    assert implicitos == []
