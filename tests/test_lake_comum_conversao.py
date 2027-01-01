"""CSV em UTF-8 e nomes de coluna de ``lake_comum``, contra as cópias que substituem.

As funções ``_ref_*`` são as dos conversores, como estavam antes de subirem para a
biblioteca; o corpus é de nomes e bytes que as fontes publicam, mais sorteios.
"""

from __future__ import annotations

import codecs
import io
import random
import re
import unicodedata
import zipfile
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from quantilica.analytics import lake_comum
from quantilica.analytics.lake_comum import (
    C1_ERRORS,
    MAX_COLUMN_NAME,
    corrigir_nome_invalido,
    membro_em_utf8,
    membros_csv,
    nome_simples,
    sanear_nomes_de_colunas,
    transcodificar_para_utf8,
)

_CONTROLES = re.compile(r"[\x00-\x1f\x7f-\x9f]+")

NOMES = [
    "",
    " ",
    "  ",
    "_duplicated_0",
    "_duplicated_1",
    " _duplicated_2 ",
    "__blank_1",
    "__UNNAMED__2",
    "Ano",
    " Ano",
    "Ano ",
    "Ano_2",
    "coluna_1",
    "coluna_3",
    "Valor  da Multa",
    "Valor da Multa",
    "PCS GP\n(kJ/m³)",
    "Preço\t\r\n(R$/l)",
    "[SIGLA DA INSTALAÇÃO]",
    "Vazão [m³]",
    "[ ]",
    "Nome da IES*",
    "Sigla da IES ¹",
    "* Total",
    "\x01",
    "a\x00b",
    "a\x85b\x9f",
    "x" * 128,
    "x" * 129,
    "x" * 200,
    "x" * 127 + " y",
    "y" * 126 + "  z",
    "Município​ (UF)",
    "﻿Ano",
]
VALORES = [None, "", "  ", "NI", "-", "1", "abc"]


def _sorteios(quantos: int = 400) -> list[pl.DataFrame]:
    sorte = random.Random(20270101)
    saida = []
    for _ in range(quantos):
        nomes = sorte.sample(NOMES, sorte.randint(1, 9))
        linhas = sorte.randint(0, 3)
        colunas = []
        for nome in nomes:
            if sorte.random() < 0.15:
                colunas.append(
                    pl.Series(nome, [sorte.choice([None, 1])] * linhas, dtype=pl.Int64)
                )
            else:
                colunas.append(
                    pl.Series(
                        nome,
                        [sorte.choice(VALORES[:4]) for _ in range(linhas)]
                        if sorte.random() < 0.5
                        else [sorte.choice(VALORES) for _ in range(linhas)],
                        dtype=pl.String,
                    )
                )
        saida.append(pl.DataFrame(colunas))
    return saida


def _ref_sanear(df, *, preparar, sem_nome, ajustar, ausentes=()):
    keep: list[str] = []
    final: list[str] = []
    seen: set[str] = set()
    for pos, col in enumerate(df.columns, start=1):
        name = preparar(col)
        if sem_nome(name):
            series = df[col]
            if series.dtype == pl.String:
                if ausentes:
                    series = series.filter(~series.is_in(sorted(ausentes)))
                series = series.str.strip_chars().replace("", None)
            if series.null_count() == series.len():
                continue
            name = f"coluna_{pos}"
        name = ajustar(name)
        candidate, n = name, 1
        while candidate in seen:
            n += 1
            suffix = f"_{n}"
            candidate = name[: 128 - len(suffix)].rstrip() + suffix
        seen.add(candidate)
        keep.append(col)
        final.append(candidate)
    out = df.select(keep)
    out.columns = final
    return out


def _ref_valido(name: str) -> bool:
    return bool(name.strip()) and len(name) <= 128 and _CONTROLES.search(name) is None


# --- anac -----------------------------------------------------------------------------


def _ref_anac_ajustar(name: str) -> str:
    # a cópia da anac só corrigia o nome inválido que não fosse ``coluna_<n>``
    if not _ref_valido(name):
        name = _CONTROLES.sub(" ", name).strip()[:128].rstrip()
    return name


def _ref_anac(df):
    branco = re.compile(r"(_duplicated_\d+)?")
    return _ref_sanear(
        df,
        preparar=str,
        sem_nome=lambda n: branco.fullmatch(n.strip()) is not None,
        ajustar=_ref_anac_ajustar,
    )


def test_padrao_e_o_saneamento_da_anac() -> None:
    for df in _sorteios():
        assert_frame_equal(sanear_nomes_de_colunas(df), _ref_anac(df))


# --- anp ------------------------------------------------------------------------------

_ANP_BRANCO = re.compile(r"(_duplicated_\d+|__blank_\d+)?")
_COLCHETES = re.compile(r"\[([^\[\]]*[^\[\]\s][^\[\]]*)\]")
_ESPACOS = re.compile(r"\s{2,}")


def _anp_sem_nome(name: str) -> bool:
    return _ANP_BRANCO.fullmatch(name.strip()) is not None


def _anp_espacos(name: str) -> str:
    name = name.strip()
    wrapped = _COLCHETES.fullmatch(name)
    if wrapped:
        name = wrapped.group(1).strip()
    return _ESPACOS.sub(" ", name)


@pytest.mark.parametrize("ausentes", [frozenset(), frozenset({"NI", "-"})])
def test_regra_da_anp(ausentes: frozenset[str]) -> None:
    for df in _sorteios():
        novo = sanear_nomes_de_colunas(
            df,
            lambda n: _anp_espacos(corrigir_nome_invalido(n)),
            sem_nome=_anp_sem_nome,
            ausentes=ausentes,
        )
        ref = _ref_sanear(
            df,
            preparar=str,
            sem_nome=_anp_sem_nome,
            ajustar=lambda n: _anp_espacos(_ref_anac_ajustar(n)),
            ausentes=ausentes,
        )
        assert_frame_equal(novo, ref)


# --- inep: limpa o nome antes de decidir se é vazio -----------------------------------


def test_regra_do_inep_cabe_nos_mesmos_parametros() -> None:
    controles = re.compile(
        "[\\x00-\\x20\\x7f-\\xa0\\u200b-\\u200f\\u2028\\u2029\\ufeff]+"
    )
    marcas = re.compile(r"[\s*¹²³]+$")
    branco = re.compile(r"(_duplicated_\d+|__UNNAMED__\d+)?")

    def limpar(name: str) -> str:
        return marcas.sub("", controles.sub(" ", name).strip())

    def sem_nome(name: str) -> bool:
        return branco.fullmatch(limpar(name)) is not None

    def cortar(name: str) -> str:
        return name[:128].rstrip()

    for df in _sorteios():
        novo = sanear_nomes_de_colunas(
            df, lambda n: cortar(limpar(n)), sem_nome=sem_nome
        )
        ref = _ref_sanear(
            df,
            preparar=limpar,
            sem_nome=lambda n: branco.fullmatch(n) is not None,
            ajustar=cortar,
        )
        assert_frame_equal(novo, ref)


def test_nomes_do_resultado_cabem_no_lake() -> None:
    for df in _sorteios():
        for nome in sanear_nomes_de_colunas(df).columns:
            assert len(nome) <= MAX_COLUMN_NAME
            assert _CONTROLES.search(nome) is None


@pytest.mark.parametrize("controle", ["\x7f", "\x80", "\x85", "\x9f"])
def test_controles_c1_saem_do_nome(controle: str) -> None:
    df = pl.DataFrame({f"a{controle}b": ["1"]})
    assert sanear_nomes_de_colunas(df).columns == ["a b"]


def test_nome_so_de_controle_sai_vazio() -> None:
    """Comportamento herdado das cópias, documentado: não há nome a inventar."""
    assert corrigir_nome_invalido("\x01") == ""


# --- nome_simples ---------------------------------------------------------------------


def _ref_norm_col(col_name: str, extra: str = "") -> str:
    s = unicodedata.normalize("NFKD", col_name)
    s = s.encode("ascii", "ignore").decode("ascii")
    return re.sub(rf"[^a-z0-9{extra}]+", "_", s.lower()).strip("_")


def test_nome_simples_e_o_norm_col() -> None:
    sorte = random.Random(7)
    alfabeto = " \tabcXYZ019_+-%$º°ª.()[]/ÇÃÉíõü²½﻿ "
    sorteados = ["".join(sorte.choices(alfabeto, k=12)) for _ in range(3000)]
    cabecalhos = ["CPF_CNPJ", " Razão Social (UF) ", "461+467+468", "Nº Processo"]
    for texto in NOMES + cabecalhos + sorteados:
        assert nome_simples(texto) == _ref_norm_col(texto)
        # a cópia da antt aparava antes: não muda nada
        assert nome_simples(texto) == _ref_norm_col(texto.strip())
        # a do bcb-microdados preserva o ``+`` dos verbetes compostos
        assert nome_simples(texto, manter="+") == _ref_norm_col(texto, "+")


# --- CSV em UTF-8 ---------------------------------------------------------------------

#: cp1252 com os cinco bytes indefinidos, CRLF, CR solto e byte NUL
CP1252 = b"Munic\xedpio;Obs\r\nS\xe3o Paulo;\x81\x8d\x8f\x90\x9d \x92\x80\rx\x00\n"
UTF8 = "Município;Obs\r\nSão Paulo;€ d’Oeste\n".encode()


def _ref_passagem(data: bytes, encoding: str, errors: str) -> bytes:
    decoder = codecs.getincrementaldecoder(encoding)(errors=errors)
    return (decoder.decode(data) + decoder.decode(b"", final=True)).encode()


def _transcrito(tmp_path: Path, data: bytes, encoding: str) -> bytes:
    destino = tmp_path / "destino.csv"
    transcodificar_para_utf8(io.BytesIO(data), destino, encoding)
    return destino.read_bytes()


@pytest.mark.parametrize("encoding", ["cp1252", "windows-1252", "CP1252"])
def test_cp1252_leva_os_bytes_indefinidos_para_c1(tmp_path: Path, encoding) -> None:
    saida = _transcrito(tmp_path, CP1252, encoding)
    assert saida == _ref_passagem(CP1252, "cp1252", C1_ERRORS)
    assert "\x81\x8d\x8f\x90\x9d ’€" in saida.decode()


@pytest.mark.parametrize("encoding", ["utf-8", "utf8", "UTF-8", "utf-8-sig"])
def test_utf8_tira_o_bom_e_e_estrito(tmp_path: Path, encoding: str) -> None:
    assert _transcrito(tmp_path, codecs.BOM_UTF8 + UTF8, encoding) == UTF8
    with pytest.raises(UnicodeDecodeError):
        _transcrito(tmp_path, CP1252, encoding)


def test_outras_codificacoes_sao_estritas(tmp_path: Path) -> None:
    assert _transcrito(tmp_path, b"\x81\xe7", "latin-1") == "\x81ç".encode()
    with pytest.raises(UnicodeDecodeError):
        _transcrito(tmp_path, b"a\xe7", "ascii")


def test_caractere_partido_entre_blocos(tmp_path: Path) -> None:
    data = b"a" * ((1 << 20) - 1) + "ç;fim\n".encode()
    assert _transcrito(tmp_path, data, "utf-8") == data


def test_caractere_cortado_no_fim_do_arquivo_e_erro(tmp_path: Path) -> None:
    cortado = b"a;b\n" + "ç".encode()[:-1]
    with pytest.raises(UnicodeDecodeError):
        _transcrito(tmp_path, cortado, "utf-8")
    arquivo = tmp_path / "solto.csv"
    arquivo.write_bytes(cortado)
    with membro_em_utf8(arquivo, None, ("utf-8-sig", "cp1252")) as csv:
        assert csv.read_bytes() == "a;b\nÃ".encode()


class _Espiao(io.BytesIO):
    def __init__(self, data: bytes) -> None:
        super().__init__(data)
        self.pedidos: list[int | None] = []

    def read(self, size: int | None = -1) -> bytes:
        self.pedidos.append(size)
        return super().read(size)


def test_a_origem_e_lida_em_blocos(tmp_path: Path) -> None:
    origem = _Espiao(b"a" * (3 << 20))
    transcodificar_para_utf8(origem, tmp_path / "destino.csv", "utf-8")
    assert origem.pedidos == [1 << 20] * 4


def test_tratador_c1_nao_vale_para_outro_codec() -> None:
    with pytest.raises(UnicodeDecodeError):
        b"\xff".decode("utf-8", errors=C1_ERRORS)


# --- membros do ZIP -------------------------------------------------------------------


def _zip(path: Path, membros: dict[str, bytes]) -> Path:
    with zipfile.ZipFile(path, "w") as zf:
        for nome, data in membros.items():
            zf.writestr(nome, data)
    return path


def test_membros_csv(tmp_path: Path) -> None:
    nomes = ["b.CSV", "pasta/", "pasta/a.csv", "leia.txt", "a.csv.bak"]
    # a extensão do arquivo não decide: só os bytes
    arquivo = _zip(tmp_path / "dados.bin", dict.fromkeys(nomes, b"x"))
    assert membros_csv(arquivo) == ["b.CSV", "pasta/a.csv"]
    assert membros_csv(arquivo, lambda n: ".csv" in n) == ["pasta/a.csv", "a.csv.bak"]
    solto = tmp_path / "solto.zip"
    solto.write_bytes(b"a;b\n1;2\n")
    assert membros_csv(solto) is None


def test_membro_em_utf8_tenta_as_codificacoes_na_ordem(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rascunho = tmp_path / "rascunho"
    rascunho.mkdir()
    monkeypatch.setenv("QUANTILICA_LAKE_SCRATCH", str(rascunho))
    arquivo = _zip(tmp_path / "a.zip", {"utf.csv": UTF8, "win.csv": CP1252})
    for nome, esperado in [
        ("utf.csv", UTF8),
        ("win.csv", _ref_passagem(CP1252, "cp1252", C1_ERRORS)),
    ]:
        with membro_em_utf8(arquivo, nome, ("utf-8-sig", "cp1252")) as csv:
            assert csv.parent.parent == rascunho
            assert csv.read_bytes() == esperado
    assert list(rascunho.iterdir()) == []


def test_membro_em_utf8_do_proprio_arquivo(tmp_path: Path) -> None:
    arquivo = tmp_path / "solto.csv"
    arquivo.write_bytes(CP1252)
    with membro_em_utf8(arquivo, None, "cp1252") as csv:
        assert csv.read_bytes() == _ref_passagem(CP1252, "cp1252", C1_ERRORS)


def test_membro_em_utf8_sem_codificacao_que_leia(tmp_path: Path) -> None:
    arquivo = tmp_path / "solto.csv"
    arquivo.write_bytes(CP1252)
    with pytest.raises(UnicodeDecodeError), membro_em_utf8(arquivo, None, "utf-8"):
        pass
    with pytest.raises(ValueError, match="nenhuma"), membro_em_utf8(arquivo, None, []):
        pass


def test_so_erro_de_decodificacao_troca_de_codificacao(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tentadas: list[str] = []

    def falhar(origem: object, destino: Path, encoding: str) -> None:
        tentadas.append(encoding)
        raise OSError("disco cheio")

    monkeypatch.setattr(lake_comum, "transcodificar_para_utf8", falhar)
    arquivo = tmp_path / "solto.csv"
    arquivo.write_bytes(UTF8)
    with pytest.raises(OSError, match="disco cheio"):
        with membro_em_utf8(arquivo, None, ("utf-8", "cp1252")):
            pass
    assert tentadas == ["utf-8"]


def test_zip_sem_csv_da_lista_vazia_e_nao_none(tmp_path: Path) -> None:
    arquivo = _zip(tmp_path / "a.zip", {"leia-me.txt": b"x"})
    assert membros_csv(arquivo) == []


def test_erro_de_quem_usa_o_membro_nao_troca_de_codificacao(tmp_path: Path) -> None:
    arquivo = tmp_path / "solto.csv"
    arquivo.write_bytes(UTF8)
    with pytest.raises(UnicodeDecodeError):
        with membro_em_utf8(arquivo, None, ("utf-8", "cp1252")):
            b"\xff".decode()
