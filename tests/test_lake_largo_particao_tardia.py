"""CSV largo: colunas de partição que só divergem em lotes tardios.

Uma coluna com o nome exato de uma chave de partição é descartada quando repete o
valor da partição e renomeada ``<chave>_dado`` quando diverge em alguma linha. O
caminho largo (PyArrow, em lotes) só sabe disso quando o lote que diverge chega; se
a coluna já foi descartada, recomeça a leitura mantendo-a. Cada chave pode forçar um
recomeço, então o número de passadas depende do dado (no máximo uma por chave, mais a
última). O resultado tem de ser o do DuckDB, que decide olhando o arquivo inteiro.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake as lake_mod
from quantilica.analytics import lake_escrita_polars
from quantilica.analytics.lake import LakeError, LakeWriter, LakeWriteResult

#: Linhas por faixa: a chave ``j`` diverge nas linhas ``[LOTE * (j + 1), + DIVERGE)``.
LOTE = 12
DIVERGE = 3


def _chaves(n: int) -> tuple[str, ...]:
    return tuple(f"k{j}" for j in range(n)) if n > 1 else ("ano",)


def _linhas(
    chaves: tuple[str, ...],
    diverge: Callable[[int, int], bool],
    n_linhas: int | None = None,
) -> list[str]:
    """CSV com uma coluna por chave: ``a``, e ``b`` onde ``diverge(chave, linha)``."""
    n_linhas = LOTE * (len(chaves) + 1) if n_linhas is None else n_linhas
    linhas = ["|".join([*chaves, "COD", "VAL", "TXT"])]
    for i in range(n_linhas):
        valores = ["b" if diverge(j, i) else "a" for j in range(len(chaves))]
        linhas.append("|".join([*valores, f"{i:04d}", f"{i},50", f"linha_{i:04d}"]))
    return linhas


def _tardia(j: int, i: int) -> bool:
    return LOTE * (j + 1) <= i < LOTE * (j + 1) + DIVERGE


def _escritor(raiz: Path, chaves: tuple[str, ...]) -> LakeWriter:
    descriptor = DatasetDescriptor(
        source_id="src",
        dataset_id="tardia",
        alias="tardia",
        partition_keys=chaves,
        partition_types={k: "varchar" for k in chaves},
    )
    return LakeWriter(raiz, descriptor)


def _converter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    linhas: list[str],
    chaves: tuple[str, ...],
    *,
    largo: bool,
) -> tuple[LakeWriteResult, Path]:
    """Converte o mesmo CSV pelo caminho largo ou pelo DuckDB, em um lake próprio."""
    pasta = tmp_path / ("largo" if largo else "duckdb")
    pasta.mkdir()
    csv = pasta / "tardia.csv"
    csv.write_text("\n".join(linhas) + "\n", encoding="utf-8")
    monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "1")
    monkeypatch.delenv("QUANTILICA_LAKE_SCRATCH", raising=False)
    # Blocos de 128 bytes: poucas linhas por lote, para o recomeço acontecer.
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 3 if largo else 10_000)
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_BLOCK_BYTES", 128)
    lake = pasta / "lake"
    resultado = _escritor(lake, chaves).write_duckdb(
        csv, partitions={k: "a" for k in chaves}, separator="|"
    )
    return resultado, lake


def _rodape(caminho: Path) -> dict[str, str]:
    bruto = pq.ParquetFile(caminho).schema_arrow.metadata or {}
    ignorados = {"quantilica.converted_at", "quantilica.writer"}
    return {
        k.decode(): v.decode()
        for k, v in sorted(bruto.items())
        if k.decode() not in ignorados
    }


def _foto(resultado: LakeWriteResult, lake: Path) -> dict[str, Any]:
    saidas = []
    for caminho in resultado.outputs:
        arquivo = pq.ParquetFile(caminho)
        saidas.append(
            {
                "arquivo": caminho.relative_to(lake).as_posix(),
                "esquema": [
                    (c.name, str(c.type), c.nullable) for c in arquivo.schema_arrow
                ],
                "dados": arquivo.read().to_pylist(),
                "rodape": _rodape(caminho),
            }
        )
    arvore = sorted(
        p.relative_to(lake).as_posix() for p in lake.rglob("*") if p.is_file()
    )
    return {
        "status": resultado.status,
        "linhas": resultado.rows,
        "cast_nulls": resultado.cast_nulls,
        "saidas": saidas,
        "arvore": arvore,
    }


def _contar_passadas(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    """Espia cada passada do caminho largo: o temporário já existia ao começar?"""
    classe = lake_escrita_polars._CsvLargo
    original = classe._tentar
    existia: list[bool] = []

    def espia(self, force_keep):
        existia.append(self.tmp_out.exists())
        return original(self, force_keep)

    monkeypatch.setattr(classe, "_tentar", espia)
    return existia


@pytest.mark.parametrize("n_chaves", [2, 3, 4, 7])
def test_n_divergencias_tardias_convergem_e_igualam_o_duckdb(
    n_chaves: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    chaves = _chaves(n_chaves)
    linhas = _linhas(chaves, _tardia)
    duck, lake_duck = _converter(tmp_path, monkeypatch, linhas, chaves, largo=False)
    passadas = _contar_passadas(monkeypatch)
    largo, lake_largo = _converter(tmp_path, monkeypatch, linhas, chaves, largo=True)

    assert _foto(largo, lake_largo) == _foto(duck, lake_duck)
    saida = _foto(largo, lake_largo)["saidas"][0]
    assert [c[0] for c in saida["esquema"][:n_chaves]] == [f"{k}_dado" for k in chaves]
    assert saida["rodape"]["quantilica.partition_renamed"]
    # Uma passada por chave que diverge tarde, mais a última; nada sobra de temporário.
    assert len(passadas) == n_chaves + 1
    assert passadas[0] is False
    assert not any(passadas[1:]), "um recomeço deixou Parquet parcial para trás"


def test_tres_divergencias_tardias_com_tipos_mistos(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Chaves ``int`` e ``varchar``, e uma que nunca diverge (descartada nos dois)."""
    chaves = ("ano", "uf", "mes", "fonte")
    tipos = {"ano": "int", "uf": "varchar", "mes": "int", "fonte": "varchar"}
    particoes = {"ano": 2024, "uf": "sp", "mes": 5, "fonte": "x"}
    valores = {"ano": ("2024", "2025"), "uf": ("sp", "mg"), "mes": ("5", "6")}
    diverge = {"ano": 14, "uf": 26, "mes": 38}
    cabecalho = "|".join([*chaves, "COD", "VAL"])
    linhas = [cabecalho]
    for i in range(48):
        celulas = []
        for k in chaves:
            if k == "fonte":
                celulas.append("x")
            else:
                ok, ruim = valores[k]
                celulas.append(ruim if diverge[k] <= i < diverge[k] + 2 else ok)
        linhas.append("|".join([*celulas, f"{i:03d}", f"{i},5"]))

    def rodar(largo: bool) -> tuple[LakeWriteResult, Path]:
        pasta = tmp_path / ("largo" if largo else "duckdb")
        pasta.mkdir()
        csv = pasta / "t.csv"
        csv.write_text("\n".join(linhas) + "\n", encoding="utf-8")
        monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "1")
        monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 3 if largo else 10_000)
        monkeypatch.setattr(lake_mod, "_WIDE_CSV_BLOCK_BYTES", 128)
        descriptor = DatasetDescriptor(
            source_id="src",
            dataset_id="tardia",
            alias="tardia",
            partition_keys=chaves,
            partition_types=tipos,
        )
        lake = pasta / "lake"
        return LakeWriter(lake, descriptor).write_duckdb(
            csv, partitions=particoes, separator="|"
        ), lake

    duck, lake_duck = rodar(False)
    largo, lake_largo = rodar(True)
    assert _foto(largo, lake_largo) == _foto(duck, lake_duck)
    nomes = [c[0] for c in _foto(largo, lake_largo)["saidas"][0]["esquema"]]
    assert nomes == ["ano_dado", "uf_dado", "mes_dado", "cod", "val"]  # sem fonte


def test_divergencia_no_ultimo_lote_igual_ao_duckdb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    chaves = _chaves(3)
    linhas = _linhas(
        chaves, lambda j, i: i == 3 * LOTE + 2
    )  # última linha, todas as chaves
    duck, lake_duck = _converter(tmp_path, monkeypatch, linhas, chaves, largo=False)
    largo, lake_largo = _converter(tmp_path, monkeypatch, linhas, chaves, largo=True)
    assert _foto(largo, lake_largo) == _foto(duck, lake_duck)


def test_sem_divergencia_uma_so_passada_e_colunas_descartadas(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    chaves = _chaves(3)
    linhas = _linhas(chaves, lambda j, i: False)
    duck, lake_duck = _converter(tmp_path, monkeypatch, linhas, chaves, largo=False)
    passadas = _contar_passadas(monkeypatch)
    largo, lake_largo = _converter(tmp_path, monkeypatch, linhas, chaves, largo=True)
    assert _foto(largo, lake_largo) == _foto(duck, lake_duck)
    assert passadas == [False]
    nomes = [c[0] for c in _foto(largo, lake_largo)["saidas"][0]["esquema"]]
    assert nomes == ["cod", "val", "txt"]


def test_cenario_dourado_de_duas_chaves_igual_ao_duckdb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """O cenário ``largo_multilote_recomeco_repetido`` do dourado, contra o DuckDB."""
    chaves = ("ano", "uf")
    linhas = ["ANO|UF|COD|VAL|TXT"]
    for i in range(80):
        ano = "2025" if 20 <= i < 40 else "2024"
        uf = "mg" if i >= 60 else "sp"
        linhas.append(f"{ano}|{uf}|{i:03d}|{i},50|linha_{i:04d}")
    tipos = {"ano": "int", "uf": "varchar"}

    def rodar(largo: bool) -> tuple[LakeWriteResult, Path]:
        pasta = tmp_path / ("largo" if largo else "duckdb")
        pasta.mkdir()
        csv = pasta / "repetido.csv"
        csv.write_text("\n".join(linhas) + "\n", encoding="utf-8")
        monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "1")
        monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 5 if largo else 10_000)
        monkeypatch.setattr(lake_mod, "_WIDE_CSV_BLOCK_BYTES", 256)
        descriptor = DatasetDescriptor(
            source_id="src",
            dataset_id="tardia",
            alias="tardia",
            partition_keys=chaves,
            partition_types=tipos,
        )
        lake = pasta / "lake"
        return LakeWriter(lake, descriptor).write_duckdb(
            csv, partitions={"ano": 2024, "uf": "sp"}, separator="|"
        ), lake

    duck, lake_duck = rodar(False)
    largo, lake_largo = rodar(True)
    assert _foto(largo, lake_largo) == _foto(duck, lake_duck)


def test_erro_depois_de_recomecos_nao_deixa_parquet_parcial(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    chaves = _chaves(3)
    linhas = _linhas(chaves, _tardia)
    linhas.insert(
        len(linhas) - 2, "a|a|a|999|1,50|linha|sobra|demais"
    )  # linha malformada
    passadas = _contar_passadas(monkeypatch)
    with pytest.raises(Exception, match=r"(?i)expected|columns"):
        _converter(tmp_path, monkeypatch, linhas, chaves, largo=True)
    assert len(passadas) >= 2  # houve recomeço antes de o erro aparecer
    resto = [p.name for p in (tmp_path / "largo" / "lake").rglob("*") if p.is_file()]
    assert resto == [".lock"]


def test_limite_de_passadas_depende_do_numero_de_chaves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Se os recomeços nunca convergissem (não acontece), o erro é claro e limpo."""
    chaves = _chaves(3)
    classe = lake_escrita_polars._CsvLargo
    chamadas: list[int] = []

    def sempre_recomeca(self, force_keep):
        chamadas.append(1)
        self.tmp_out.write_bytes(b"parcial")
        return lake_escrita_polars._TentativaLarga(rg_target=1, retry=True)

    monkeypatch.setattr(classe, "_tentar", sempre_recomeca)
    with pytest.raises(LakeError, match="did not converge"):
        _converter(tmp_path, monkeypatch, _linhas(chaves, _tardia), chaves, largo=True)
    assert len(chamadas) == len(chaves) + 1
    sobra = [p.name for p in (tmp_path / "largo" / "lake").rglob("*") if p.is_file()]
    assert sobra == [".lock"]
