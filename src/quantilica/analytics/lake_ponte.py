"""Bridge between :mod:`quantilica.analytics.lake` and the modules behind it.

``quantilica.analytics.lake`` used to hold all the code of the lake writers, so
that replacing one of its names (``lake.sha256_file = cached``, a test's
``monkeypatch.setattr(lake, "_connect", spy)``) changed what every function of
the module saw. The code now lives in the ``lake_*`` modules listed in
:data:`FAMILIA` and ``lake`` only re-exports it; without this bridge such a
replacement would only change the name in ``lake`` and the writers would keep
calling the original.

:func:`instalar` turns the module object of ``lake`` into one that passes every
assignment on to each module of the family that holds the same name, and that
reads :data:`ESTADO` (a name rebound with ``global``, whose copy in ``lake``
would go stale) from where it lives.
"""

from __future__ import annotations

import sys
import types
from typing import Any

PACOTE = "quantilica.analytics"

#: Modules that hold the code that used to be in ``quantilica.analytics.lake``.
FAMILIA = tuple(
    f"{PACOTE}.{nome}"
    for nome in (
        "lake_modelo",
        "lake_fs",
        "lake_scratch",
        "lake_duckdb",
        "lake_rodape",
        "lake_arquivos",
        "lake_particoes",
        "lake_manutencao",
        "lake_publicacao",
        "lake_escrita_polars",
        "lake_grupo_apoio",
        "lake_leitura",
        "lake_escrita_duckdb",
        "lake_grupo",
        "lake_origens",
        "lake_escritor",
        "lake_spec",
    )
)

#: Names rebound by the code that owns them (``global``): ``lake`` does not keep
#: a copy, it reads and writes the one of the owner.
ESTADO = frozenset({"_scratch_configured"})


def _modulos() -> list[types.ModuleType]:
    return [sys.modules[nome] for nome in FAMILIA if nome in sys.modules]


class _Fachada(types.ModuleType):
    """Module type of ``quantilica.analytics.lake``."""

    def __getattr__(self, nome: str) -> Any:
        if nome in ESTADO:  # only reached when ``lake`` holds no copy
            for modulo in _modulos():
                if nome in vars(modulo):
                    return vars(modulo)[nome]
        raise AttributeError(f"module {self.__name__!r} has no attribute {nome!r}")

    def __setattr__(self, nome: str, valor: Any) -> None:
        if nome not in ESTADO or nome in vars(self):
            super().__setattr__(nome, valor)
        for modulo in _modulos():
            if nome in vars(modulo):
                setattr(modulo, nome, valor)

    def __delattr__(self, nome: str) -> None:
        if nome not in ESTADO or nome in vars(self):
            super().__delattr__(nome)
        for modulo in _modulos():
            if nome in vars(modulo):
                delattr(modulo, nome)

    def __dir__(self) -> list[str]:
        return sorted(set(super().__dir__()) | ESTADO)


def instalar(nome_da_fachada: str) -> None:
    """Install the bridge on the module ``nome_da_fachada`` (call it at its end).

    Also gives the classes the facade re-exports back their old ``__module__``
    (``quantilica.analytics.lake``), so that ``repr``, tracebacks and pickles
    of ``LakeError``, ``LakeWriter`` and the result types read as before.
    """
    fachada = sys.modules[nome_da_fachada]
    for objeto in list(vars(fachada).values()):
        if isinstance(objeto, type) and objeto.__module__ in FAMILIA:
            objeto.__module__ = nome_da_fachada
    fachada.__class__ = _Fachada
