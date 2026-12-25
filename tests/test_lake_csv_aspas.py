"""``DatasetSpec.quote``/``escape``: o dialeto do CSV declarado, nos dois leitores.

Sem declarar, o sniffer do DuckDB lê uma amostra e, num arquivo com mais de 2.046
linhas de dados em que os únicos campos entre aspas têm apóstrofo, escolhe ``'`` como
caractere de *escape* das aspas duplas: ``"Santa Bárbara d'Oeste"`` sai como
``Santa Bárbara dOeste``, sem erro. Declarando ``quote='"'`` e ``escape='"'`` o texto
sai igual nos dois caminhos (DuckDB e Polars).
"""

from pathlib import Path

import pyarrow.parquet as pq
import pytest

from quantilica.analytics.lake import DatasetSpec, convert_with_specs
from quantilica.analytics.lake_arquivos import _read_csv_sql

#: Mais que um vetor do DuckDB (2.048 linhas): abaixo disso o sniffer acerta.
LINHAS = 3000

NOMES_COM_APOSTROFO = {
    7: "Santa Bárbara d'Oeste",
    1500: "Pau D'Arco",
    2900: "Sant'Ana do Livramento",
}


def _csv(path: Path, extra: dict[int, str] | None = None) -> Path:
    """UTF-8 com BOM, ``;``, CRLF; só os nomes com apóstrofo vão entre aspas."""
    nomes = {**NOMES_COM_APOSTROFO, **(extra or {})}
    linhas = ["Ano;Município;UF;Valor"]
    for i in range(LINHAS):
        nome = nomes.get(i, f"Cidade {i}")
        entre_aspas = any(c in nome for c in "';\"\r\n")
        campo = '"' + nome.replace('"', '""') + '"' if entre_aspas else nome
        linhas.append(f"2026;{campo};SP;{i},5")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"\xef\xbb\xbf" + "\r\n".join(linhas).encode("utf-8") + b"\r\n")
    return path


def _spec(reader: str, **kw: object) -> dict[str, DatasetSpec]:
    return {
        "cidades": DatasetSpec(
            "cidades",
            (),
            lambda _p: {},
            reader=reader,  # type: ignore[arg-type]
            encoding="utf-8",
            fallback=False,
            **kw,  # type: ignore[arg-type]
        )
    }


def _converte(tmp_path: Path, reader: str, **kw: object) -> list[tuple[str, ...]]:
    """As linhas do Parquet como texto, na ordem das colunas.

    O leitor ``polars`` não normaliza nomes nem tipos (``Município``, ``Ano`` inteiro)
    e o ``duckdb`` sim (``municipio``, texto): compara-se o texto, por posição.
    """
    raw = tmp_path / reader / "raw"
    _csv(raw / "cidades" / "cidades@20261225.csv", kw.pop("extra", None))  # type: ignore[arg-type]
    lake = tmp_path / reader / "lake"
    res = convert_with_specs("demo", _spec(reader, **kw), raw, lake)
    assert not res.errors, res.errors
    assert res.converted == 1
    tabela = pq.read_table(next((lake / "demo" / "cidades").rglob("*.parquet")))
    return [tuple(str(v) for v in r.values()) for r in tabela.to_pylist()]


@pytest.mark.parametrize("reader", ["duckdb", "polars"])
def test_apostrofo_preservado_com_quote_declarado(tmp_path: Path, reader: str) -> None:
    linhas = _converte(tmp_path, reader, quote='"', escape='"')
    assert len(linhas) == LINHAS
    coluna = [r[1] for r in linhas]
    for i, nome in NOMES_COM_APOSTROFO.items():
        assert coluna[i] == nome
    assert not [n for n in coluna if "dOeste" in n or "SantAna" in n or "PauD" in n]


def test_os_dois_leitores_dao_o_mesmo_resultado(tmp_path: Path) -> None:
    duck = _converte(tmp_path, "duckdb", quote='"', escape='"')
    polars = _converte(tmp_path, "polars", quote='"', escape='"')
    assert duck == polars


def test_campo_com_ponto_e_virgula_e_quebra_de_linha_entre_aspas(
    tmp_path: Path,
) -> None:
    extra = {
        10: "Barra; do Garças",
        20: "linha 1\r\nlinha 2",
        30: 'Rio d\'Oeste; e "aspas"',
    }
    # o DuckDB exige leitura sem paralelismo para quebra de linha entre aspas
    duck = _converte(
        tmp_path, "duckdb", quote='"', escape='"', parallel=False, extra=extra
    )
    polars = _converte(tmp_path, "polars", quote='"', escape='"', extra=extra)
    assert duck == polars
    assert len(duck) == LINHAS
    assert duck[10] == ("2026", "Barra; do Garças", "SP", "10,5")
    assert duck[20][1] == "linha 1\r\nlinha 2"
    assert duck[30][1] == 'Rio d\'Oeste; e "aspas"'


def test_polars_recusa_escape_diferente_da_aspa(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    _csv(raw / "cidades" / "cidades@20261225.csv")
    res = convert_with_specs(
        "demo", _spec("polars", quote='"', escape="\\"), raw, tmp_path / "lake"
    )
    assert res.converted == 0
    assert len(res.errors) == 1
    assert "escape" in res.errors[0]


def test_sem_declarar_o_dialeto_segue_com_o_leitor() -> None:
    spec = DatasetSpec("x", (), lambda _p: {})
    assert spec.quote is None
    assert spec.escape is None
    sql = _read_csv_sql(
        [Path("/a.csv")],
        separator=";",
        encoding="utf-8",
        header=True,
        names=(),
    )
    assert "quote=" not in sql
    assert "escape=" not in sql
    declarado = _read_csv_sql(
        [Path("/a.csv")],
        separator=";",
        encoding="utf-8",
        header=True,
        names=(),
        quote='"',
        escape='"',
    )
    assert "quote='\"'" in declarado
    assert "escape='\"'" in declarado
