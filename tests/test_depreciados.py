"""API sem uso no ecossistema: avisa quando usada, não quando importada."""

from __future__ import annotations

import subprocess
import sys
import warnings

from quantilica.analytics.reader import SmartReader
from quantilica.analytics.schema import EraSchemaResolver


def _avisa_aqui(nome, uso):
    with warnings.catch_warnings(record=True) as avisos:
        warnings.simplefilter("always")
        uso()
    (aviso,) = [a for a in avisos if a.category is DeprecationWarning]
    assert nome in str(aviso.message)
    assert "MAJOR" in str(aviso.message)
    # stacklevel certo: o aviso aponta para quem usou o nome.
    assert aviso.filename == __file__


def test_smart_reader_avisa():
    _avisa_aqui("SmartReader", SmartReader)


def test_era_schema_resolver_avisa():
    _avisa_aqui("EraSchemaResolver", lambda: EraSchemaResolver({}))


def test_importar_o_pacote_nao_avisa():
    codigo = (
        "import warnings, quantilica.core, polars, duckdb;"
        "warnings.simplefilter('error', DeprecationWarning);"
        "from quantilica.analytics import EraSchemaResolver, SmartReader"
    )
    subprocess.run([sys.executable, "-c", codigo], check=True)
