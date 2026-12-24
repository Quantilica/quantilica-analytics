"""Auxiliares do ``lake.py`` de fetcher que todo conversor repetia.

Dois trechos eram copiados em 24 a 28 conversores, sempre com o mesmo corpo:

* :func:`load_packaged_contract`: o contrato de colunas tipado que o pacote do
  fetcher empacota em ``contratos/<dataset_id>.columns.toml``;
* :func:`one_line`: a mensagem de uma exceção em uma linha, para o relatório de
  erros da conversão.

No ``lake.py`` do fetcher::

    @cache
    def contrato(dataset_id: str) -> DataContract:
        return load_packaged_contract("exemplo_fetcher", dataset_id)

Este módulo não depende do motor (``lake.py``).
"""

from __future__ import annotations

from functools import cache
from importlib import resources

from .schema import DataContract

#: Pasta, dentro do pacote do fetcher, dos contratos de colunas.
CONTRACTS_DIR = "contratos"
#: Sufixo do arquivo de contrato (``<dataset_id>`` + sufixo).
CONTRACT_SUFFIX = ".columns.toml"
#: Tamanho máximo, em caracteres, de :func:`one_line`.
ONE_LINE_LIMIT = 1500


@cache
def load_packaged_contract(
    package: str,
    dataset_id: str,
    *,
    directory: str = CONTRACTS_DIR,
    suffix: str = CONTRACT_SUFFIX,
) -> DataContract:
    """Carrega o contrato de colunas ``<directory>/<dataset_id><suffix>`` do pacote.

    A leitura usa :mod:`importlib.resources`, então funciona também a partir de uma
    wheel. O resultado é guardado em cache por ``(package, dataset_id, directory,
    suffix)``: duas chamadas devolvem o mesmo objeto.

    Args:
        package: Pacote que empacota os contratos (``"exemplo_fetcher"``).
        dataset_id: Id do dataset; o arquivo é ``<dataset_id><suffix>``.
        directory: Pasta dos contratos dentro do pacote.
        suffix: Sufixo do arquivo.

    Raises:
        FileNotFoundError: O dataset não tem contrato empacotado.
        ContratoInvalido: O contrato quebra as regras de um contrato tipado.
    """
    resource = resources.files(package) / directory / f"{dataset_id}{suffix}"
    if not resource.is_file():
        raise FileNotFoundError(
            f"sem contrato de colunas empacotado para {dataset_id!r}"
        )
    return DataContract.from_toml(resource.read_text(encoding="utf-8"))


def one_line(exc: BaseException, limit: int = ONE_LINE_LIMIT) -> str:
    """A mensagem da exceção em uma linha, com o corte em ``limit`` caracteres.

    A mensagem de uma falha de conversão de tipo lista as colunas nas linhas depois
    da primeira; guardar só a primeira esconderia qual coluna quebrou. As linhas
    são aparadas e juntadas por um espaço; sem mensagem, vale o ``repr`` da
    exceção; passando de ``limit``, o texto é cortado e termina em ``…``.
    """
    parts = [line.strip() for line in str(exc).splitlines() if line.strip()]
    text = " ".join(parts) if parts else repr(exc)
    return text if len(text) <= limit else text[: limit - 1] + "…"
