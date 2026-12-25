"""A conversão pelo DuckDB falha quando o sniffer escolhe ``'`` como aspas ou escape.

Num CSV com 2.047 linhas de dados ou mais em que os únicos campos entre aspas duplas
têm apóstrofo (e não há ``""``), o sniffer do DuckDB devolve ``Quote='"'`` e
``Escape="'"`` e a leitura descarta o apóstrofo sem erro (``Santa d'Oeste`` vira
``Santa dOeste``). Sem ``quote``/``escape`` declarados, a escrita confere o dialeto
com ``sniff_csv`` (as mesmas opções da leitura) e levanta ``LakeError``; declarando
os dois, nada é conferido.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import LakeWriter
from quantilica.analytics.lake import DatasetSpec, LakeError, convert_with_specs
from quantilica.analytics.lake_arquivos import _conferir_dialeto_csv, _read_csv_sql

#: Um vetor do DuckDB (2.048 linhas) inteiro de dados mais a linha com apóstrofo.
LINHAS = 2047
NOME = "Santa d'Oeste"


def _escreve(
    path: Path, linhas: list[str], *, header: str = "ano;cidade;uf;valor"
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([header, *linhas]) + "\n", encoding="utf-8")
    return path


def _minimo(path: Path, n: int = LINHAS) -> Path:
    """Reprodução mínima: o único campo entre aspas tem apóstrofo."""
    linhas = [f"2026;Cidade{i};SP;{i},5" for i in range(n)]
    return _escreve(path, [*linhas, f'2026;"{NOME}";SP;1,5'])


def _solto(path: Path) -> Path:
    """Apóstrofo sem aspas nenhuma no arquivo."""
    linhas = [f"2026;Cidade{i};SP;{i},5" for i in range(LINHAS)]
    return _escreve(path, [*linhas, f"2026;{NOME};SP;1,5"])


def _tudo_entre_aspas(path: Path, *, com_apostrofo: bool, n: int = LINHAS) -> Path:
    linhas = [f'"2026";"Cidade{i}";"SP";"{i},5"' for i in range(n)]
    if com_apostrofo:
        linhas.append(f'"2026";"{NOME}";"SP";"1,5"')
    return _escreve(path, linhas)


def _escritor(tmp_path: Path) -> LakeWriter:
    descriptor = DatasetDescriptor(
        source_id="demo",
        dataset_id="cidades",
        alias="cidades",
        partition_keys=[],
        partition_types={},
    )
    return LakeWriter(tmp_path / "lake" / "demo" / "cidades", descriptor)


def _cidades(tmp_path: Path) -> list[str]:
    (parquet,) = (tmp_path / "lake").rglob("*.parquet")
    return pq.read_table(parquet).column("cidade").to_pylist()


def _parquets(tmp_path: Path) -> list[Path]:
    return list((tmp_path / "lake").rglob("*.parquet"))


# --- o caso mínimo --------------------------------------------------------------


def test_caso_minimo_falha_sem_declarar_e_nao_grava_nada(tmp_path: Path) -> None:
    csv = _minimo(tmp_path / "cidades@20261225.csv")
    with pytest.raises(LakeError) as exc:
        _escritor(tmp_path).write_duckdb(csv)
    msg = str(exc.value)
    assert "cidades@20261225.csv" in msg  # o arquivo
    assert "Quote='\"'" in msg and 'Escape="\'"' in msg  # o dialeto detectado
    assert "quote=" in msg and "escape=" in msg  # a correção
    assert "DatasetSpec" in msg and "write_duckdb" in msg
    assert _parquets(tmp_path) == []


def test_caso_minimo_converte_certo_declarando_aspas_duplas(tmp_path: Path) -> None:
    csv = _minimo(tmp_path / "cidades@20261225.csv")
    _escritor(tmp_path).write_duckdb(csv, quote='"', escape='"')
    cidades = _cidades(tmp_path)
    assert len(cidades) == LINHAS + 1
    assert cidades[-1] == NOME


def test_dataset_spec_sem_declarar_falha_e_declarando_converte(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    _minimo(raw / "cidades" / "cidades@20261225.csv")

    def spec(**kw: object) -> dict[str, DatasetSpec]:
        return {
            "cidades": DatasetSpec(
                "cidades",
                (),
                lambda _p: {},
                reader="duckdb",
                encoding="utf-8",
                fallback=False,
                **kw,  # type: ignore[arg-type]
            )
        }

    falhou = convert_with_specs("demo", spec(), raw, tmp_path / "lake-a")
    assert falhou.converted == 0
    assert len(falhou.errors) == 1
    assert 'Escape="\'"' in falhou.errors[0]
    ok = convert_with_specs(
        "demo", spec(quote='"', escape='"'), raw, tmp_path / "lake-b"
    )
    assert not ok.errors
    assert ok.converted == 1


# --- só um dos dois declarado ---------------------------------------------------


def test_so_quote_declarado_nao_resolve_e_falha(tmp_path: Path) -> None:
    """Declarar só ``quote='"'`` mantém o ``Escape="'"`` do sniffer: continua falha."""
    csv = _minimo(tmp_path / "cidades.csv")
    with pytest.raises(LakeError) as exc:
        _escritor(tmp_path).write_duckdb(csv, quote='"')
    assert 'Escape="\'"' in str(exc.value)
    assert _parquets(tmp_path) == []


def test_so_escape_declarado_resolve(tmp_path: Path) -> None:
    csv = _minimo(tmp_path / "cidades.csv")
    _escritor(tmp_path).write_duckdb(csv, escape='"')
    assert _cidades(tmp_path)[-1] == NOME


def test_aspas_simples_de_verdade_declarando_so_quote_nao_alarma(
    tmp_path: Path,
) -> None:
    linhas = [f"'2026';'Cidade{i}';'SP';'{i},5'" for i in range(LINHAS)]
    linhas.append("'2026';'Santa d''Oeste';'SP';'1,5'")
    csv = _escreve(tmp_path / "simples.csv", linhas)
    with pytest.raises(LakeError, match="quote="):  # sem declarar: o sniffer escolhe '
        _escritor(tmp_path).write_duckdb(csv)
    _escritor(tmp_path).write_duckdb(csv, quote="'")
    assert _cidades(tmp_path)[-1] == NOME


# --- o que continua convertendo -------------------------------------------------


def test_apostrofo_solto_sem_aspas_converte_e_preserva(tmp_path: Path) -> None:
    csv = _solto(tmp_path / "solto.csv")
    _escritor(tmp_path).write_duckdb(csv)
    cidades = _cidades(tmp_path)
    assert len(cidades) == LINHAS + 1
    assert cidades[-1] == NOME


def test_arquivo_todo_entre_aspas_duplas_sem_apostrofo_converte(
    tmp_path: Path,
) -> None:
    csv = _tudo_entre_aspas(tmp_path / "todo.csv", com_apostrofo=False, n=3000)
    _escritor(tmp_path).write_duckdb(csv)
    assert _cidades(tmp_path)[5] == "Cidade5"


def test_arquivo_pequeno_todo_entre_aspas_com_apostrofo_converte(
    tmp_path: Path,
) -> None:
    """Abaixo de um vetor o sniffer acerta: nenhum alarme e o apóstrofo fica."""
    csv = _tudo_entre_aspas(tmp_path / "todo.csv", com_apostrofo=True, n=200)
    _escritor(tmp_path).write_duckdb(csv)
    assert _cidades(tmp_path)[-1] == NOME


def test_aspas_duplas_dobradas_no_campo_com_apostrofo_convertem(
    tmp_path: Path,
) -> None:
    """Com ``""`` no arquivo o sniffer escolhe ``"`` como escape: sem alarme."""
    linhas = [f"2026;Cidade{i};SP;{i},5" for i in range(LINHAS)]
    linhas.append('2026;"Santa d\'Oeste ""x""";SP;1,5')
    csv = _escreve(tmp_path / "dobradas.csv", linhas)
    _escritor(tmp_path).write_duckdb(csv)
    assert _cidades(tmp_path)[-1] == 'Santa d\'Oeste "x"'


def test_sem_cabecalho_com_names_tambem_e_conferido(tmp_path: Path) -> None:
    linhas = [f"2026;Cidade{i};SP;{i},5" for i in range(LINHAS)]
    linhas.append(f'2026;"{NOME}";SP;1,5')
    csv = tmp_path / "semcab.csv"
    csv.write_text("\n".join(linhas) + "\n", encoding="utf-8")
    nomes = ("ano", "cidade", "uf", "valor")
    with pytest.raises(LakeError):
        _escritor(tmp_path).write_duckdb(csv, header=False, names=nomes)
    _escritor(tmp_path).write_duckdb(
        csv, header=False, names=nomes, quote='"', escape='"'
    )
    assert _cidades(tmp_path)[-1] == NOME


# --- o Polars não é afetado -----------------------------------------------------


def test_leitor_polars_nao_e_afetado(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    _minimo(raw / "cidades" / "cidades@20261225.csv")
    spec = {
        "cidades": DatasetSpec(
            "cidades",
            (),
            lambda _p: {},
            reader="polars",
            encoding="utf-8",
            fallback=False,
        )
    }
    res = convert_with_specs("demo", spec, raw, tmp_path / "lake")
    assert not res.errors, res.errors
    assert res.converted == 1
    (parquet,) = (tmp_path / "lake").rglob("*.parquet")
    assert pl.read_parquet(parquet)["cidade"][-1] == NOME


# --- o dialeto conferido é o da leitura real ------------------------------------


def _le(arquivos: list[Path], **kw: object) -> list[str]:
    sql = _read_csv_sql(
        arquivos,
        separator=";",
        encoding="utf-8",
        header=True,
        names=(),
        **kw,  # type: ignore[arg-type]
    )
    return [
        r[0] for r in duckdb.connect().execute(f"SELECT cidade FROM {sql}").fetchall()
    ]


def _confere(arquivos: list[Path], **kw: object) -> bool:
    """``True`` quando a conferência deixa passar."""
    try:
        _conferir_dialeto_csv(
            duckdb.connect(),
            arquivos,
            origem=arquivos[0],
            separator=";",
            encoding="utf-8",
            header=True,
            names=(),
            **kw,  # type: ignore[arg-type]
        )
    except LakeError:
        return False
    return True


@pytest.mark.parametrize(
    "criar",
    [
        lambda p: _minimo(p),
        lambda p: _minimo(p, n=500),
        lambda p: _solto(p),
        lambda p: _tudo_entre_aspas(p, com_apostrofo=True, n=3000),
        lambda p: _tudo_entre_aspas(p, com_apostrofo=True, n=100),
        lambda p: _tudo_entre_aspas(p, com_apostrofo=False, n=3000),
    ],
    ids=[
        "minimo",
        "minimo-curto",
        "solto",
        "aspas-grande",
        "aspas-curto",
        "aspas-limpo",
    ],
)
@pytest.mark.parametrize("declarado", [{}, {"quote": '"'}, {"escape": '"'}])
def test_a_conferencia_acerta_quando_a_leitura_perde_o_apostrofo(
    tmp_path: Path,
    criar,
    declarado: dict[str, str],  # noqa: ANN001
) -> None:
    csv = criar(tmp_path / "a.csv")
    perde = "Santa dOeste" in _le([csv], **declarado)
    assert _confere([csv], **declarado) is (not perde)


def test_varios_arquivos_o_dialeto_e_o_do_primeiro(tmp_path: Path) -> None:
    ruim = _minimo(tmp_path / "ruim.csv")
    limpo = _escreve(
        tmp_path / "limpo.csv", [f"2026;Cidade{i};SP;1,5" for i in range(5)]
    )
    # o leitor sniffa o primeiro e aplica o dialeto aos demais
    assert "Santa dOeste" in _le([ruim, limpo])
    assert not _confere([ruim, limpo])
    # com o dialeto do primeiro (sem aspas) o apóstrofo fica no texto
    assert any("d'Oeste" in c for c in _le([limpo, ruim]))
    assert _confere([limpo, ruim])


def test_arquivo_que_o_sniff_nao_analisa_fica_para_a_leitura(tmp_path: Path) -> None:
    vazio = tmp_path / "vazio.csv"
    vazio.write_text("")
    assert _confere([vazio])
    assert _confere([tmp_path / "nao-existe.csv"])
