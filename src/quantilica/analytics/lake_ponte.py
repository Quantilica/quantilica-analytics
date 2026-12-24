"""Bridge between :mod:`quantilica.analytics.lake` and the modules behind it.

``quantilica.analytics.lake`` used to hold all the code of the lake writers, so
that replacing one of its names (``lake.sha256_file = cached``, a test's
``monkeypatch.setattr(lake, "_connect", spy)``) changed what every function of
the module saw. The code now lives in the ``lake_*`` modules listed in
:data:`FAMILIA` and ``lake`` only re-exports it; without this bridge such a
replacement would only change the name in ``lake`` and the writers would keep
calling the original.

:func:`instalar` turns the module object of ``lake`` into one that passes every
assignment (and deletion) on to each module of the family that holds the same
object under the same name (the map is fixed when it is installed), and that
reads and writes :data:`ESTADO` (a name rebound with ``global``, whose copy in
``lake`` would go stale) where it lives, through a data descriptor on the type
of the module.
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


#: ``name -> modules of the family that own it``, fixed by :func:`instalar`.
_DONOS: dict[str, tuple[types.ModuleType, ...]] = {}


def _modulos() -> list[types.ModuleType]:
    return [sys.modules[nome] for nome in FAMILIA if nome in sys.modules]


def _dunder(nome: str) -> bool:
    return nome.startswith("__") and nome.endswith("__")


def _mapear(fachada: types.ModuleType) -> dict[str, tuple[types.ModuleType, ...]]:
    """Owners of each name: the modules that hold the very object ``lake`` holds.

    Names of :data:`ESTADO` belong to every module that has them. Dunder names
    (``__name__``, ``__spec__``, ``__file__``...) have no owner: ``importlib.reload``
    rewrites them on ``lake`` and they must never reach the other modules.
    """
    donos: dict[str, list[types.ModuleType]] = {}
    for modulo in _modulos():
        for nome, objeto in vars(modulo).items():
            if _dunder(nome):
                continue
            if nome in ESTADO or (
                nome in vars(fachada) and vars(fachada)[nome] is objeto
            ):
                donos.setdefault(nome, []).append(modulo)
    return {nome: tuple(modulos) for nome, modulos in donos.items()}


def _estado(nome: str) -> property:
    """Data descriptor that serves a name of :data:`ESTADO` from its owners.

    It has to be a data descriptor on the type, not a ``__getattr__`` fallback:
    a patcher that finds neither an entry in ``vars(lake)`` nor a data
    descriptor undoes its patch with ``delattr`` (pytest >= 9.2 does), which
    would delete the name from the owner instead of restoring its value.
    """

    def ler(fachada: types.ModuleType) -> Any:
        for modulo in _DONOS.get(nome, ()):
            if nome in vars(modulo):
                return vars(modulo)[nome]
        raise AttributeError(f"module {fachada.__name__!r} has no attribute {nome!r}")

    def gravar(_fachada: types.ModuleType, valor: Any) -> None:
        for modulo in _DONOS.get(nome, ()):
            setattr(modulo, nome, valor)

    def apagar(_fachada: types.ModuleType) -> None:
        for modulo in _DONOS.get(nome, ()):
            if nome in vars(modulo):
                delattr(modulo, nome)

    return property(ler, gravar, apagar)


class _Fachada(types.ModuleType):
    """Module type of ``quantilica.analytics.lake``."""

    def __setattr__(self, nome: str, valor: Any) -> None:
        super().__setattr__(nome, valor)  # a name of ESTADO goes to its descriptor
        if nome not in ESTADO:
            for modulo in _DONOS.get(nome, ()):
                setattr(modulo, nome, valor)

    def __delattr__(self, nome: str) -> None:
        """Delete ``nome`` from ``lake`` and from each of its owners.

        Deleting from the owners keeps what it meant before the split: the code
        that read the name now fails (``NameError``) or takes its "without it"
        branch, and ``getattr(lake, nome, None)`` is ``None``. The owners come
        from the fixed map of :func:`instalar`, not from what the modules hold
        now, so the ``setattr`` that undoes the deletion (``monkeypatch.undo``)
        puts the name back in every owner, not only in ``lake``.
        """
        super().__delattr__(nome)  # a name of ESTADO goes to its descriptor
        if nome not in ESTADO:
            for modulo in _DONOS.get(nome, ()):
                if nome in vars(modulo):
                    delattr(modulo, nome)

    def __dir__(self) -> list[str]:
        return sorted(set(super().__dir__()) | ESTADO)


for _nome in ESTADO:
    setattr(_Fachada, _nome, _estado(_nome))
del _nome


def instalar(nome_da_fachada: str) -> None:
    """Install the bridge on the module ``nome_da_fachada`` (call it at its end).

    Also gives the classes the facade re-exports back their old ``__module__``
    (``quantilica.analytics.lake``), so that ``repr``, tracebacks and pickles
    of ``LakeError``, ``LakeWriter`` and the result types read as before.
    """
    fachada = sys.modules[nome_da_fachada]
    _DONOS.clear()
    _DONOS.update(_mapear(fachada))
    for objeto in list(vars(fachada).values()):
        if isinstance(objeto, type) and objeto.__module__ in FAMILIA:
            objeto.__module__ = nome_da_fachada
    fachada.__class__ = _Fachada
