"""``quantilica.analytics.lake_comum``: contrato empacotado e ``one_line``."""

from __future__ import annotations

import sys
import textwrap
from collections.abc import Iterator
from pathlib import Path

import pytest

from quantilica.analytics.lake_comum import (
    CONTRACT_SUFFIX,
    CONTRACTS_DIR,
    ONE_LINE_LIMIT,
    load_packaged_contract,
    one_line,
)
from quantilica.analytics.schema import DataContract

CONTRATO = textwrap.dedent(
    """\
    [dataset]
    id = "tabela"
    contract_version = 1

    [[coluna]]
    nome = "valor"
    tipo = "int64"
    descricao = "Um valor."
    """
)


@pytest.fixture
def pacote(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Cria o pacote ``pacote_com_contrato`` com um contrato em ``contratos/``."""
    raiz = tmp_path / "pacote_com_contrato"
    (raiz / "contratos").mkdir(parents=True)
    (raiz / "__init__.py").write_text("")
    (raiz / "contratos" / "tabela.columns.toml").write_text(CONTRATO, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    load_packaged_contract.cache_clear()
    yield "pacote_com_contrato"
    sys.modules.pop("pacote_com_contrato", None)
    load_packaged_contract.cache_clear()


def test_carrega_o_contrato_do_pacote(pacote: str) -> None:
    contrato = load_packaged_contract(pacote, "tabela")
    assert isinstance(contrato, DataContract)
    assert [f.name for f in contrato.fields] == ["valor"]


def test_duas_chamadas_devolvem_o_mesmo_objeto(pacote: str) -> None:
    assert load_packaged_contract(pacote, "tabela") is load_packaged_contract(
        pacote, "tabela"
    )


def test_contrato_ausente_levanta_filenotfounderror(pacote: str) -> None:
    with pytest.raises(FileNotFoundError, match="'nao-existe'"):
        load_packaged_contract(pacote, "nao-existe")


def test_pasta_e_sufixo_sao_parametros(pacote: str, tmp_path: Path) -> None:
    outra = tmp_path / "pacote_com_contrato" / "outros"
    outra.mkdir()
    (outra / "tabela.toml").write_text(CONTRATO, encoding="utf-8")
    contrato = load_packaged_contract(
        pacote, "tabela", directory="outros", suffix=".toml"
    )
    assert [f.name for f in contrato.fields] == ["valor"]


def test_padroes_sao_os_dos_fetchers() -> None:
    assert (CONTRACTS_DIR, CONTRACT_SUFFIX) == ("contratos", ".columns.toml")
    assert ONE_LINE_LIMIT == 1500


def test_one_line_junta_as_linhas_aparadas() -> None:
    erro = ValueError("falha ao converter\n  coluna 'a': 3 valores\n\n  coluna 'b': 1")
    assert one_line(erro) == "falha ao converter coluna 'a': 3 valores coluna 'b': 1"


def test_one_line_sem_mensagem_usa_o_repr() -> None:
    assert one_line(ValueError()) == "ValueError()"


def test_one_line_corta_no_limite_com_reticencias() -> None:
    texto = one_line(ValueError("x" * 50), limit=10)
    assert texto == "x" * 9 + "…"
    assert len(texto) == 10


def test_one_line_no_limite_exato_nao_corta() -> None:
    assert one_line(ValueError("x" * 10), limit=10) == "x" * 10


def test_one_line_padrao_corta_em_1500() -> None:
    assert len(one_line(ValueError("y" * 5000))) == 1500
