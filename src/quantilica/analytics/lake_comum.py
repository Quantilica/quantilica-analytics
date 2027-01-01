"""Auxiliares do ``lake.py`` e da leitura do bruto que os fetchers repetiam.

* :func:`load_packaged_contract`: o contrato de colunas tipado que o pacote do
  fetcher empacota em ``contratos/<dataset_id>.columns.toml``;
* :func:`one_line`: a mensagem de uma exceção em uma linha, para o relatório de
  erros da conversão;
* :func:`membros_csv`, :func:`membro_em_utf8` e :func:`transcodificar_para_utf8`:
  o CSV de um ZIP (ou o próprio arquivo) regravado em UTF-8, em blocos;
* :func:`nome_simples`: um cabeçalho sem acento, em minúsculas e com ``_``;
* :func:`sanear_nomes_de_colunas`: nomes de coluna sem controle, únicos e curtos.

No ``lake.py`` do fetcher::

    @cache
    def contrato(dataset_id: str) -> DataContract:
        return load_packaged_contract("exemplo_fetcher", dataset_id)

    nomes = membros_csv(arquivo)
    # ``None``: não é um ZIP; lista vazia: um ZIP sem CSV, e não há o que ler
    for nome in [None] if nomes is None else nomes:
        with membro_em_utf8(arquivo, nome, ("utf-8-sig", "cp1252")) as csv:
            ...

Este módulo não depende do motor (``lake.py``).
"""

from __future__ import annotations

import codecs
import os
import re
import tempfile
import unicodedata
import zipfile
from collections.abc import Callable, Collection, Iterator, Sequence
from contextlib import contextmanager
from functools import cache
from importlib import resources
from pathlib import Path
from typing import IO

import polars as pl

from .lake_scratch import LAKE_SCRATCH_ENV
from .schema import DataContract

#: Pasta, dentro do pacote do fetcher, dos contratos de colunas.
CONTRACTS_DIR = "contratos"
#: Sufixo do arquivo de contrato (``<dataset_id>`` + sufixo).
CONTRACT_SUFFIX = ".columns.toml"
#: Tamanho máximo, em caracteres, de :func:`one_line`.
ONE_LINE_LIMIT = 1500
#: Tamanho máximo, em caracteres, de um nome de coluna no lake.
MAX_COLUMN_NAME = 128
#: Tratador de erro de decodificação registrado por este módulo: os bytes que o
#: cp1252 deixa indefinidos (0x81, 0x8D, 0x8F, 0x90, 0x9D) viram o controle C1 de
#: mesmo código (o mapeamento do latin-1), sem perda e sem U+FFFD.
C1_ERRORS = "quantilica_c1"

_BLOCO = 1 << 20
_CONTROLES = re.compile(r"[\x00-\x1f\x7f-\x9f]+")
_SEM_NOME = re.compile(r"(_duplicated_\d+)?")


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


def _c1(erro: UnicodeError) -> tuple[str, int]:
    # O decodificador cp1252 do Python informa o erro com encoding "charmap".
    if not isinstance(erro, UnicodeDecodeError) or erro.encoding.lower().replace(
        "-", ""
    ).replace("_", "") not in ("cp1252", "charmap"):
        raise erro
    return "".join(map(chr, erro.object[erro.start : erro.end])), erro.end


codecs.register_error(C1_ERRORS, _c1)


def transcodificar_para_utf8(origem: IO[bytes], destino: Path, encoding: str) -> None:
    """Regrava ``origem`` (binário) em ``destino`` em UTF-8 sem BOM, em blocos.

    A decodificação é estrita (nunca ``errors="replace"``), com duas regras: em
    UTF-8 o BOM sai, e em cp1252 os bytes que ele deixa indefinidos viram o
    controle C1 de mesmo código. As quebras de linha passam intactas.

    Raises:
        UnicodeDecodeError: Byte inválido em ``encoding``; ``destino`` fica pela
            metade.
    """
    codec = codecs.lookup(encoding).name
    decoder = codecs.getincrementaldecoder("utf-8-sig" if codec == "utf-8" else codec)(
        errors=C1_ERRORS if codec == "cp1252" else "strict"
    )
    with open(destino, "w", encoding="utf-8", newline="") as saida:
        while bloco := origem.read(_BLOCO):
            saida.write(decoder.decode(bloco))
        saida.write(decoder.decode(b"", final=True))


def _termina_em_csv(nome: str) -> bool:
    return nome.lower().endswith(".csv")


def membros_csv(
    path: Path, aceitar: Callable[[str], bool] = _termina_em_csv
) -> list[str] | None:
    """Membros CSV do ZIP, na ordem do arquivo; ``None`` quando não é um ZIP.

    Um ZIP é reconhecido pelos dois primeiros bytes (``PK``), não pela extensão.

    Args:
        path: O arquivo bruto.
        aceitar: Diz, pelo nome do membro, se ele é um CSV de dados; o padrão é
            terminar em ``.csv``, em qualquer caixa. Pastas nunca entram.
    """
    with open(path, "rb") as fh:
        if not fh.read(4).startswith(b"PK"):
            return None
    with zipfile.ZipFile(path) as zf:
        return [
            i.filename for i in zf.infolist() if not i.is_dir() and aceitar(i.filename)
        ]


@contextmanager
def _abrir(path: Path, membro: str | None) -> Iterator[IO[bytes]]:
    if membro is None:
        with open(path, "rb") as fh:
            yield fh
    else:
        with zipfile.ZipFile(path) as zf, zf.open(membro) as fh:
            yield fh


@contextmanager
def membro_em_utf8(
    path: Path, membro: str | None, encoding: str | Sequence[str]
) -> Iterator[Path]:
    """CSV de um membro do ZIP (ou do próprio arquivo) em UTF-8, num temporário.

    O temporário é apagado ao sair do ``with``; ``QUANTILICA_LAKE_SCRATCH`` o
    move para outro disco.

    Args:
        path: O arquivo bruto.
        membro: Nome do membro no ZIP; ``None`` lê ``path`` como está.
        encoding: A codificação da fonte, ou várias, tentadas na ordem: a
            seguinte vale quando a anterior encontra um byte inválido. Segue as
            regras de :func:`transcodificar_para_utf8`.

    Raises:
        UnicodeDecodeError: Nenhuma codificação lê o arquivo.
        ValueError: ``encoding`` é uma sequência vazia.
    """
    tentativas = [encoding] if isinstance(encoding, str) else list(encoding)
    if not tentativas:
        raise ValueError("membro_em_utf8: nenhuma codificação para tentar")
    with tempfile.TemporaryDirectory(
        dir=os.environ.get(LAKE_SCRATCH_ENV) or None
    ) as tmp:
        destino = Path(tmp) / "membro.csv"
        for posicao, codec in enumerate(tentativas, start=1):
            try:
                with _abrir(path, membro) as origem:
                    transcodificar_para_utf8(origem, destino, codec)
                break
            except UnicodeDecodeError:
                if posicao == len(tentativas):
                    raise
        yield destino


def nome_simples(texto: str, *, manter: str = "") -> str:
    """Cabeçalho sem acento, em minúsculas, com ``_`` no lugar do resto.

    ``"Razão Social (UF)"`` -> ``razao_social_uf``; o que não é ASCII depois da
    decomposição NFKD é descartado. Serve para **reconhecer** uma coluna da fonte
    no código do fetcher. O nome conformado do lake é
    :func:`~quantilica.analytics.lake_nomes.normalizar_nome`, que difere em
    símbolos (``%``), nomes que começam por dígito e nomes longos.

    Args:
        texto: O cabeçalho cru.
        manter: Sinais que também ficam no nome (``"+"`` em ``461+467``).
    """
    ascii_ = (
        unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode("ascii")
    )
    fora = rf"[^a-z0-9{re.escape(manter)}]+"
    return re.sub(fora, "_", ascii_.lower()).strip("_")


def corrigir_nome_invalido(nome: str) -> str:
    """O nome como está, se o lake o aceita; senão, corrigido.

    Inválido é o nome vazio, com caractere de controle ou com mais de
    :data:`MAX_COLUMN_NAME` caracteres: cada sequência de controles vira um
    espaço, as pontas são aparadas e o nome é cortado.

    A correção não inventa nome: o que só tem caracteres de controle que não são
    espaço (``"\\x01"``) sai vazio.
    """
    if (
        nome.strip()
        and len(nome) <= MAX_COLUMN_NAME
        and _CONTROLES.search(nome) is None
    ):
        return nome
    return _CONTROLES.sub(" ", nome).strip()[:MAX_COLUMN_NAME].rstrip()


def _sem_nome(nome: str) -> bool:
    return _SEM_NOME.fullmatch(nome.strip()) is not None


def sanear_nomes_de_colunas(
    df: pl.DataFrame,
    padronizar: Callable[[str], str] = corrigir_nome_invalido,
    *,
    sem_nome: Callable[[str], bool] = _sem_nome,
    ausentes: Collection[str] = (),
) -> pl.DataFrame:
    """Nomes de coluna saneados e únicos, sem perder coluna que tenha dado.

    Coluna a coluna, na ordem do arquivo:

    - sem nome (vazio ou o ``_duplicated_N`` do Polars): é descartada quando não
      tem nenhum valor; com valores, chama-se ``coluna_<posição>`` (a partir de 1);
    - o nome passa por ``padronizar``;
    - repetido ganha ``_2``, ``_3``, dentro de :data:`MAX_COLUMN_NAME`.

    Args:
        df: A tabela lida.
        padronizar: A regra de nome da fonte; o padrão é
            :func:`corrigir_nome_invalido`, que não mexe em nome válido. Quem
            passa a sua responde pelo tamanho do resultado.
        sem_nome: Diz se o nome cru é um nome vazio, para a fonte cujo leitor
            inventa outro marcador.
        ausentes: Textos que, numa coluna sem nome, não contam como valor (além
            do nulo e do texto só com espaços).
    """
    manter: list[str] = []
    nomes: list[str] = []
    usados: set[str] = set()
    for posicao, coluna in enumerate(df.columns, start=1):
        nome = coluna
        if sem_nome(nome):
            serie = df[coluna]
            if serie.dtype == pl.String:
                if ausentes:
                    serie = serie.filter(~serie.is_in(sorted(ausentes)))
                serie = serie.str.strip_chars().replace("", None)
            if serie.null_count() == serie.len():
                continue
            nome = f"coluna_{posicao}"
        nome = padronizar(nome)
        candidato, n = nome, 1
        while candidato in usados:
            n += 1
            sufixo = f"_{n}"
            candidato = nome[: MAX_COLUMN_NAME - len(sufixo)].rstrip() + sufixo
        usados.add(candidato)
        manter.append(coluna)
        nomes.append(candidato)
    saida = df.select(manter)
    saida.columns = nomes
    return saida
