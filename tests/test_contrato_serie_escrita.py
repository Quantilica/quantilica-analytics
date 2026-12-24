"""Série anual no contrato: a escrita é a da declaração à mão, nos dois motores."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake as lake_mod
from quantilica.analytics.lake import (
    META_CONTRACT_SHA256,
    META_MISSING_COLUMNS,
    LakeError,
    LakeWriter,
)
from quantilica.analytics.schema import DataContract

PARTS = {"ano": "2026"}
ANOS = range(2000, 2027)
#: Chaves do rodapé que mudam de propósito entre as duas escritas.
DIFERENTES = {META_CONTRACT_SHA256, "quantilica.converted_at", "ARROW:schema"}

ANTES = '[[coluna]]\nnome = "codigo"\nnome_na_fonte = ["CODIGO"]\ntipo = "string"\n'
DEPOIS = '[[coluna]]\nnome = "observacao"\nnome_na_fonte = ["OBS"]\ntipo = "string"\n'
SERIE = """
[[coluna]]
nome = "valor_ano_{ano}"
nome_na_fonte = ["ANO {ano}"]
anos = [2000, 2099]
tipo = "float64"
separador_decimal = ","
sentinelas = ["-"]
descricao = "Valor em {ano}."
"""


def _toml(meio: str, extras: str = "erro") -> str:
    cabeca = f'[dataset]\nid = "teste"\ncolunas_extras = "{extras}"\n\n'
    return cabeca + ANTES + "\n" + meio + "\n" + DEPOIS


def _a_mao(extras: str = "erro") -> DataContract:
    blocos = "".join(
        f'\n[[coluna]]\nnome = "valor_ano_{a}"\nnome_na_fonte = ["ANO {a}"]\n'
        f'tipo = "float64"\nseparador_decimal = ","\nsentinelas = ["-"]\n'
        f'descricao = "Valor em {a}."\n'
        for a in ANOS
    )
    return DataContract.from_toml(_toml(blocos, extras))


def _serie(extras: str = "erro") -> DataContract:
    return DataContract.from_toml(_toml(SERIE, extras))


def _writer(lake: Path) -> LakeWriter:
    return LakeWriter(
        lake / "src" / "ds",
        DatasetDescriptor(
            source_id="src",
            dataset_id="ds",
            alias="ds",
            partition_keys=["ano"],
            partition_types={"ano": "varchar"},
        ),
    )


def _csv(tmp_path: Path, cabecalho: list[str], linhas: list[list[str]]) -> Path:
    path = tmp_path / "raw" / "dados.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    texto = "\n".join(";".join(linha) for linha in [cabecalho, *linhas]) + "\n"
    path.write_text(texto, encoding="utf-8")
    return path


def _fonte(primeiro: int, ultimo: int = 2026) -> tuple[list[str], list[list[str]]]:
    anos = range(primeiro, ultimo + 1)
    cabecalho = ["CODIGO", *(f"ANO {a}" for a in anos), "OBS"]
    linhas = [
        ["A1", *(f"{a - 1999},{a % 10}5" for a in anos), "x"],
        ["B2", *("" if a % 3 else "1.234,5" for a in anos), "y"],
        ["C3", *("-" if a % 2 else "0,25" for a in anos), ""],
    ]
    return cabecalho, linhas


def _tabela(path: Path) -> pa.Table:
    return pq.ParquetFile(path).read()


def _rodape(path: Path) -> dict[str, str]:
    bruto = pq.ParquetFile(path).metadata.metadata
    return {k.decode(): v.decode() for k, v in bruto.items()}


def _duck(
    contract: DataContract, tmp: Path, csv: Path, **kwargs: Any
) -> tuple[Path, Any]:
    res = _writer(tmp).write_duckdb(csv, partitions=PARTS, contract=contract, **kwargs)
    return res.outputs[0], res


def _polars(
    contract: DataContract, tmp: Path, csv: Path, *, lazy: bool = False
) -> tuple[Path, Any]:
    frame = pl.read_csv(csv, separator=";", infer_schema=False)
    data = frame.lazy() if lazy else frame
    res = _writer(tmp).write_polars(data, csv, partitions=PARTS, contract=contract)
    return res.outputs[0], res


def _wide(
    contract: DataContract, tmp: Path, csv: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, Any]:
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 2)

    def sem_duckdb(*args: object, **kwargs: object) -> None:
        raise AssertionError("o CSV largo não devia abrir o DuckDB")

    monkeypatch.setattr(LakeWriter, "_duck", sem_duckdb)
    return _duck(contract, tmp, csv)


def _iguais(a: Path, b: Path) -> None:
    ta, tb = _tabela(a), _tabela(b)
    assert ta.schema.remove_metadata() == tb.schema.remove_metadata()
    assert ta.to_pylist() == tb.to_pylist()
    ra, rb = _rodape(a), _rodape(b)
    assert ra[META_CONTRACT_SHA256] != rb[META_CONTRACT_SHA256]
    assert {k: v for k, v in ra.items() if k not in DIFERENTES} == {
        k: v for k, v in rb.items() if k not in DIFERENTES
    }


Rota = Callable[..., tuple[Path, Any]]


@pytest.fixture(params=["duckdb", "polars", "polars_lazy", "csv_largo"])
def rota(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Rota:
    if request.param == "duckdb":
        return _duck
    if request.param == "polars":
        return _polars
    if request.param == "polars_lazy":
        return lambda c, t, p: _polars(c, t, p, lazy=True)
    return lambda c, t, p: _wide(c, t, p, monkeypatch)


@pytest.mark.parametrize("primeiro", [2000, 2012, 2026])
def test_serie_escreve_o_mesmo_que_a_declaracao_a_mao(
    tmp_path: Path, rota: Rota, primeiro: int
) -> None:
    csv = _csv(tmp_path, *_fonte(primeiro))
    mao, _ = rota(_a_mao(), tmp_path / "mao", csv)
    serie, res = rota(_serie(), tmp_path / "serie", csv)
    _iguais(mao, serie)
    nomes = pq.read_schema(serie).names
    assert nomes[0] == "codigo" and nomes[-1] == "observacao"
    esperado = [f"valor_ano_{a}" for a in range(primeiro, 2027)]
    assert nomes[1:-1] == esperado
    ausentes = [f"valor_ano_{a}" for a in range(2000, primeiro)]
    rodape = _rodape(serie)
    if ausentes:
        assert json.loads(rodape[META_MISSING_COLUMNS]) == ausentes
    else:
        assert META_MISSING_COLUMNS not in rodape
    assert res.rows == 3


def test_serie_com_buracos_e_ausentes_no_meio(tmp_path: Path, rota: Rota) -> None:
    cabecalho = ["CODIGO", "ANO 2003", "ANO 2005", "OBS"]
    csv = _csv(tmp_path, cabecalho, [["A", "1,5", "2,5", "z"]])
    out, _ = rota(_serie(), tmp_path / "serie", csv)
    assert pq.read_schema(out).names == [
        "codigo",
        *(f"valor_ano_{a}" for a in (2003, 2005)),
        "observacao",
    ]
    assert json.loads(_rodape(out)[META_MISSING_COLUMNS]) == [
        "valor_ano_2000",
        "valor_ano_2001",
        "valor_ano_2002",
        "valor_ano_2004",
    ]


def test_hash_e_o_mesmo_com_ano_novo_e_a_conversao_nao_reconverte(
    tmp_path: Path,
) -> None:
    contrato = _serie()
    antes = _csv(tmp_path, *_fonte(2020))
    out, _ = _duck(contrato, tmp_path / "lake", antes)
    sha = _rodape(out)[META_CONTRACT_SHA256]
    assert sha == contrato.sha256()
    cabecalho, linhas = _fonte(2020, 2027)
    depois = tmp_path / "raw2" / "dados.csv"
    depois.parent.mkdir()
    depois.write_text(
        "\n".join(";".join(r) for r in [cabecalho, *linhas]) + "\n", encoding="utf-8"
    )
    out2, _ = _duck(contrato, tmp_path / "lake2", depois)
    assert _rodape(out2)[META_CONTRACT_SHA256] == sha


# --- futuro --------------------------------------------------------------------


def test_ano_novo_entra_na_posicao_certa(tmp_path: Path, rota: Rota) -> None:
    cabecalho, linhas = _fonte(2024, 2027)
    csv = _csv(tmp_path, cabecalho, linhas)
    out, _ = rota(_serie(), tmp_path / "serie", csv)
    tabela = _tabela(out)
    assert tabela.schema.names == [
        "codigo",
        *(f"valor_ano_{a}" for a in range(2024, 2028)),
        "observacao",
    ]
    assert tabela.schema.field("valor_ano_2027").type == pa.float64()
    assert tabela["valor_ano_2027"].to_pylist()[0] == pytest.approx(28.75)
    ausentes = json.loads(_rodape(out)[META_MISSING_COLUMNS])
    assert ausentes == [f"valor_ano_{a}" for a in range(2000, 2024)]
    assert _rodape(out)[META_CONTRACT_SHA256] == _serie().sha256()


@pytest.mark.parametrize("extras", ["erro", "manter_normalizada"])
@pytest.mark.parametrize("ano", [1999, 2100])
@pytest.mark.parametrize("motor", ["duckdb", "polars"])
def test_ano_fora_da_faixa_falha_citando_coluna_e_faixa(
    tmp_path: Path, extras: str, ano: int, motor: str
) -> None:
    cabecalho, linhas = _fonte(2025, 2026)
    cabecalho.insert(1, f"ANO {ano}")
    for linha in linhas:
        linha.insert(1, "1,5")
    csv = _csv(tmp_path, cabecalho, linhas)
    escrever = _duck if motor == "duckdb" else _polars
    with pytest.raises(LakeError, match=rf"ANO {ano}.*2000 a 2099"):
        escrever(_serie(extras), tmp_path / "lake", csv)


def test_ano_de_cinco_digitos_e_extra(tmp_path: Path, rota: Rota) -> None:
    cabecalho, linhas = _fonte(2025, 2026)
    cabecalho.insert(1, "ANO 20266")
    for linha in linhas:
        linha.insert(1, "texto livre")
    csv = _csv(tmp_path, cabecalho, linhas)
    try:
        rota(_serie("erro"), tmp_path / "erro", csv)
    except (LakeError, RuntimeError) as exc:
        assert "ANO 20266" in str(exc)
    else:  # pragma: no cover
        pytest.fail("a coluna de cinco dígitos devia ser recusada")
    out, _ = rota(_serie("manter_normalizada"), tmp_path / "manter", csv)
    tabela = _tabela(out)
    assert tabela.schema.field("ano_20266").type == pa.string()
    assert tabela["ano_20266"].to_pylist() == ["texto livre"] * 3
    assert "valor_ano_20266" not in tabela.schema.names


# --- segunda forma de fonte ----------------------------------------------------


def test_cabecalho_que_e_so_o_ano_e_varias_grafias(tmp_path: Path, rota: Rota) -> None:
    contrato = DataContract.from_toml(
        '[dataset]\nid = "aportes"\n'
        + ANTES
        + """
[[coluna]]
nome = "valor_aporte_{ano}"
nome_na_fonte = ["{ano}", "Ano de {ano}"]
anos = [2019, 2099]
tipo = "decimal(20,2)"
separador_decimal = ","
"""
    )
    csv = _csv(
        tmp_path,
        ["CODIGO", "2019", "Ano de 2020", "2021"],
        [["A", "1.000,50", "2,25", ""]],
    )
    out, _ = rota(contrato, tmp_path / "lake", csv)
    tabela = _tabela(out)
    assert tabela.schema.names == [
        "codigo",
        "valor_aporte_2019",
        "valor_aporte_2020",
        "valor_aporte_2021",
    ]
    assert tabela.schema.field("valor_aporte_2019").type == pa.decimal128(20, 2)
    assert str(tabela["valor_aporte_2019"][0]) == "1000.50"
    assert tabela["valor_aporte_2021"].to_pylist() == [None]
