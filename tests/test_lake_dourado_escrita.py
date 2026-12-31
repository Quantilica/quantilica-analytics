"""Saída dourada de ``write_duckdb`` (``_duckdb_convert`` e ``_try_wide_csv_polars``).

Cada cenário escreve arquivos de entrada pequenos, converte pela API pública do
escritor e compara tudo o que dá para observar com o arquivo
``lake_dourado_escrita/<cenario>.json``: o resultado devolvido, o esquema Arrow, as
linhas, os metadados ``quantilica.*`` do rodapé (sem o instante e a versão do
escritor), a exceção e a mensagem quando falha, os registros de log do pacote, a
árvore de arquivos deixada para trás e a rota tomada (o DuckDB foi aberto? o
caminho de CSV largo devolveu ``None``?).

Os arquivos dourados foram gerados com o código de antes de ``_try_wide_csv_polars``
e ``_duckdb_convert`` serem divididos em funções menores; uma divisão correta não
muda nenhum. Para regerá-los (só quando o comportamento mudar de propósito):
``QUANTILICA_REGERAR_DOURADO=1 pytest tests/test_lake_dourado_escrita.py``.
Os cenários fixam um só fio no DuckDB (``QUANTILICA_DUCKDB_THREADS=1``).
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
import re
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake as lake_mod
from quantilica.analytics import lake_parquet
from quantilica.analytics.lake import (
    DataContract,
    Field,
    LakeWriter,
    LakeWriteResult,
    output_id,
)

DOURADO = Path(__file__).with_name("lake_dourado_escrita")
REGERAR = os.environ.get("QUANTILICA_REGERAR_DOURADO") == "1"
LOGGER = "quantilica.analytics.lake"


def _descriptor(
    keys: tuple[str, ...] = ("ano",), types: dict[str, str] | None = None
) -> DatasetDescriptor:
    return DatasetDescriptor(
        source_id="src",
        dataset_id="dourado",
        alias="dourado",
        partition_keys=keys,
        partition_types=types if types is not None else {"ano": "int"},
    )


class _Ambiente:
    """O que um cenário usa: pastas, remendos e atalhos de escrita."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp_path = tmp_path
        self.monkeypatch = monkeypatch
        self.raw = tmp_path / "raw"
        self.raw.mkdir()
        self.lake = tmp_path / "lake"
        self.scratch: Path | None = None
        self.rotas: dict[str, Any] = {"duck": 0, "polars_convert": 0, "largo": []}
        monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "1")
        monkeypatch.delenv("QUANTILICA_LAKE_SCRATCH", raising=False)
        monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 10_000)
        self._espiar()

    def _espiar(self) -> None:
        rotas = self.rotas
        duck = LakeWriter._duck
        polars_convert = LakeWriter._polars_convert  # type: ignore[attr-defined]
        largo = LakeWriter._try_wide_csv_polars

        def espia_duck(writer, *args, **kwargs):
            rotas["duck"] += 1
            return duck(writer, *args, **kwargs)

        def espia_polars(writer, *args, **kwargs):
            rotas["polars_convert"] += 1
            return polars_convert(writer, *args, **kwargs)

        def espia_largo(writer, *args, **kwargs):
            try:
                saida = largo(writer, *args, **kwargs)
            except BaseException as exc:
                rotas["largo"].append(f"erro {type(exc).__name__}")
                raise
            rotas["largo"].append("None" if saida is None else "resultado")
            return saida

        self.monkeypatch.setattr(LakeWriter, "_duck", espia_duck)
        self.monkeypatch.setattr(LakeWriter, "_polars_convert", espia_polars)
        self.monkeypatch.setattr(LakeWriter, "_try_wide_csv_polars", espia_largo)

    def largo(
        self, colunas: int, *, bloco: int | None = None, grupo: int | None = None
    ) -> None:
        """Liga o caminho de CSV largo a partir de ``colunas`` colunas."""
        self.monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", colunas)
        if bloco is not None:
            self.monkeypatch.setattr(lake_mod, "_WIDE_CSV_BLOCK_BYTES", bloco)
        if grupo is not None:
            self.monkeypatch.setattr(lake_mod, "_WIDE_ROW_GROUP_ROWS", grupo)

    def csv(self, nome: str, linhas: list[str], *, encoding: str = "utf-8") -> Path:
        caminho = self.raw / nome
        caminho.write_text("\n".join(linhas) + "\n", encoding=encoding, newline="\n")
        return caminho

    def zip(self, nome: str, membros: dict[str, bytes]) -> Path:
        caminho = self.raw / nome
        with zipfile.ZipFile(caminho, "w") as zf:
            for arc, conteudo in membros.items():
                # Data e sistema fixos: o sha256 entra no rodapé e no dourado.
                info = zipfile.ZipInfo(arc, (2020, 1, 1, 0, 0, 0))
                info.create_system = 3  # o do Unix, também no Windows
                zf.writestr(info, conteudo)
        return caminho

    def escritor(
        self,
        descriptor: DatasetDescriptor | None = None,
        **kwargs: Any,
    ) -> LakeWriter:
        return LakeWriter(self.lake, descriptor or _descriptor(), **kwargs)

    def usar_scratch(self) -> Path:
        self.scratch = self.tmp_path / "scratch"
        self.scratch.mkdir()
        self.monkeypatch.setenv("QUANTILICA_LAKE_SCRATCH", str(self.scratch))
        return self.scratch

    def escrever(self, src: Path, **kwargs: Any) -> LakeWriteResult:
        kwargs.setdefault("partitions", {"ano": 2004})
        kwargs.setdefault("separator", "|")
        return self.escritor().write_duckdb(src, **kwargs)


def _toml(*colunas: str, extras: str = "erro", frac: float | None = None) -> str:
    """Contrato tipado; cada coluna é ``nome|fonte|tipo|linha extra;linha extra``."""
    partes = ["[dataset]", 'id = "dourado"', "contract_version = 3"]
    partes.append(f'colunas_extras = "{extras}"')
    if frac is not None:
        partes.append(f"max_invalid_frac = {frac}")
    for coluna in colunas:
        nome, fonte, tipo, *extra = coluna.split("|")
        partes += ["", "[[coluna]]", f'nome = "{nome}"', f'nome_na_fonte = ["{fonte}"]']
        partes += [f'tipo = "{tipo}"', 'descricao = "Coluna."']
        if extra and extra[0]:
            partes += extra[0].split(";")
    return "\n".join(partes) + "\n"


def _contrato(*colunas: str, **kwargs: Any) -> DataContract:
    return DataContract.from_toml(_toml(*colunas, **kwargs))


def _linhas_largas(n: int, ano: Callable[[int], str], extra: str = "") -> list[str]:
    linhas = ["ANO|COD|VAL|TXT"]
    for i in range(n):
        linhas.append(f"{ano(i)}|{i:03d}|{i},50|linha_{i:04d}{extra}")
    return linhas


# --- CSV largo (``_try_wide_csv_polars``) --------------------------------------------


def _largo_sem_contrato_zip_latin1(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(10)
    cols = ["ANO", "Código", "Codigo", "Município", "UF"] + [f"C{i}" for i in range(7)]
    csv = amb.csv(
        "dados.csv",
        [
            "|".join(cols),
            "|".join(["2004", "1", "a", "São Paulo", "SP"] + ["s"] * 7),
            "|".join(["2004", "", "b", "Rondônia", "RO"] + ["n"] * 7),
        ],
        encoding="latin-1",
    )
    zip_ = amb.zip("dados.zip", {"DADOS/CENSO_2004.CSV": csv.read_bytes()})
    return amb.escrever(
        zip_,
        encoding="latin-1",
        file_key_name="censo_2004",
        converter="teste 1.0",
        rename={"uf": "sigla_uf"},
        required=("municipio", "sigla_uf"),
    )


def _largo_sem_contrato_utf8_bom_skip_e_aspas(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5)
    caminho = amb.raw / "aspas.csv"
    caminho.write_text(
        'lixo do topo\n﻿A;B;C;D;E\n"x;1";"";3;;"a ""b"""\n1;2;;4;5\n',
        encoding="utf-8",
        newline="\n",
    )
    return amb.escrever(caminho, separator=";", skip=1, partitions={"ano": 2024})


def _largo_aspas_simples_e_escape_igual(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5)
    caminho = amb.csv("simples.csv", ["A|B|C|D|E", "'x|1'|2|3|4|5", "'it''s'|1|2|3|4"])
    return amb.escrever(
        caminho, quote="'", escape="'", partitions={"ano": 2024}, file_key_name="s"
    )


def _largo_obrigatoria_ausente(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5)
    caminho = amb.csv("ruim.csv", ["A|B|C|D|E", "1|2|3|4|5"])
    return amb.escrever(caminho, required=("obrigatoria",))


def _largo_so_cabecalho_utf8(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5)
    caminho = amb.csv("vazio.csv", ["A|B|C|D|E"])
    return amb.escrever(caminho)


def _largo_so_cabecalho_latin1(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5)
    caminho = amb.csv("vazio.csv", ["Ação|B|C|D|E"], encoding="latin-1")
    return amb.escrever(caminho, encoding="latin-1")


def _largo_cabecalho_sem_linhas_com_contrato(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4)
    caminho = amb.csv("vazio.csv", ["A|B|C|D"])
    contrato = _contrato("a|A|string", "b|B|string", "c|C|string", "d|D|int32")
    return amb.escrever(caminho, contract=contrato)


def _largo_so_a_coluna_da_particao(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(1)
    caminho = amb.csv("so_ano.csv", ["ANO", "2004", "2004"])
    return amb.escrever(caminho)


def _largo_particao_exata_igual_descartada(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4)
    caminho = amb.csv("igual.csv", _linhas_largas(5, lambda i: "2004"))
    return amb.escrever(caminho)


def _largo_particao_caixa_diferente_renomeada(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4)
    caminho = amb.csv(
        "caixa.csv", ["Ano|COD|VAL|TXT", "2004|1|2|a", "1999|3|4|b", "|5|6|c"]
    )
    return amb.escrever(caminho)


def _largo_multilote_particao_diverge_no_primeiro(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4, bloco=256)
    linhas = _linhas_largas(40, lambda i: "2023" if i < 20 else "2024")
    return amb.escrever(amb.csv("a.csv", linhas), partitions={"ano": 2024})


def _largo_multilote_particao_diverge_depois(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4, bloco=256)
    linhas = _linhas_largas(40, lambda i: "2024" if i < 30 else "2025")
    return amb.escrever(amb.csv("b.csv", linhas), partitions={"ano": 2024})


def _largo_multilote_recomeco_repetido(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5, bloco=256)
    linhas = ["ANO|UF|COD|VAL|TXT"]
    for i in range(80):
        ano = "2025" if 20 <= i < 40 else "2024"
        uf = "mg" if i >= 60 else "sp"
        linhas.append(f"{ano}|{uf}|{i:03d}|{i},50|linha_{i:04d}")
    descriptor = _descriptor(("ano", "uf"), {"ano": "int", "uf": "varchar"})
    return amb.escritor(descriptor).write_duckdb(
        amb.csv("repetido.csv", linhas),
        partitions={"ano": 2024, "uf": "sp"},
        separator="|",
    )


def _largo_varios_grupos_de_linhas(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4, bloco=256, grupo=7)
    linhas = _linhas_largas(45, lambda i: "2004")
    return amb.escrever(amb.csv("grupos.csv", linhas))


def _largo_csv_malformado_apaga_temporario(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4, bloco=256, grupo=2)
    linhas = _linhas_largas(30, lambda i: "2004")
    linhas.insert(25, "2004|999|1,50|linha|sobra|demais")
    return amb.escrever(amb.csv("malformado.csv", linhas))


def _largo_publicacao_falha_apaga_temporario(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4)

    def falha(self, target, key, staged):
        raise RuntimeError("publicação recusada")

    amb.monkeypatch.setattr(LakeWriter, "_publish", falha)
    return amb.escrever(amb.csv("pub.csv", _linhas_largas(3, lambda i: "2004")))


def _largo_latin1_publicacao_falha_apaga_transcodificado(
    amb: _Ambiente,
) -> LakeWriteResult:
    amb.largo(4)

    def falha(self, target, key, staged):
        raise RuntimeError("publicação recusada")

    amb.monkeypatch.setattr(LakeWriter, "_publish", falha)
    linhas = _linhas_largas(3, lambda i: "2004")
    caminho = amb.csv("pub.csv", linhas, encoding="latin-1")
    return amb.escrever(caminho, encoding="latin-1")


def _largo_origem_e_saidas_declaradas(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4)
    csv = amb.csv("extraido.csv", _linhas_largas(4, lambda i: "2004"))
    zip_ = amb.zip("original.zip", {"extraido.csv": csv.read_bytes()})
    return amb.escrever(
        csv,
        src_origin=zip_,
        file_key_name="original",
        origin_outputs=[output_id({"ano": 2004}, "original")],
    )


def _largo_tipado_latin1_com_coluna_ausente(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(10)
    cols = ["Q6_7", "Q67", "V_DEC"] + [f"C{i}" for i in range(7)]
    csv = amb.csv(
        "tipado.csv",
        [
            "|".join(cols),
            "|".join(["01", "02", "12,50"] + ["s"] * 7),
            "|".join(["03", "", "1,25"] + ["n"] * 7),
        ],
        encoding="latin-1",
    )
    contrato = _contrato(
        "item_a|Q6_7|string",
        "item_b|Q67|string",
        "v_dec|V_DEC|decimal(10,2)|separador_decimal = ','",
        "ausente_da_era|AUSENTE|int32",
        *[f"c{i}|C{i}|string" for i in range(7)],
    )
    return amb.escrever(csv, encoding="latin-1", contract=contrato)


def _largo_tipado_multilote_dentro_do_limite(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4, bloco=256)
    linhas = _linhas_largas(40, lambda i: "2024")
    linhas[-1] = "2024|039|ruim|linha_0039"
    contrato = _contrato(
        "ano|ANO|int32",
        "cod|COD|string",
        "val|VAL|decimal(10,2)|separador_decimal = ','",
        "txt|TXT|string",
        frac=0.05,
    )
    return amb.escrever(amb.csv("tipado.csv", linhas), contract=contrato)


def _largo_tipado_multilote_acima_do_limite(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4, bloco=256)
    linhas = _linhas_largas(40, lambda i: "2024")
    for i in (5, 6, 38, 39):
        linhas[i + 1] = f"2024|{i:03d}|ruim{i}|linha_{i:04d}"
    contrato = _contrato(
        "ano|ANO|int32",
        "cod|COD|string",
        "val|VAL|decimal(10,2)|separador_decimal = ','",
        "txt|TXT|string",
        frac=0.01,
    )
    return amb.escrever(amb.csv("tipado.csv", linhas), contract=contrato)


def _largo_tipado_exemplos_repetidos_e_limitados(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4, bloco=256)
    linhas = _linhas_largas(60, lambda i: "2024")
    for i in range(1, 61):
        if i % 3 == 0:
            linhas[i] = f"2024|{i:03d}|ruim{i % 21},|linha_{i:04d}"
    contrato = _contrato(
        "ano|ANO|int32",
        "cod|COD|string",
        "val|VAL|decimal(10,2)|separador_decimal = ','",
        "txt|TXT|string",
        frac=0.9,
    )
    return amb.escrever(amb.csv("exemplos.csv", linhas), contract=contrato)


def _largo_tipado_exemplos_repetidos_e_limitados_acima_do_limite(
    amb: _Ambiente,
) -> LakeWriteResult:
    amb.largo(4, bloco=256)
    linhas = _linhas_largas(60, lambda i: "2024")
    for i in range(1, 61):
        if i % 3 == 0:
            linhas[i] = f"2024|{i:03d}|ruim{i % 21},|linha_{i:04d}"
    contrato = _contrato(
        "ano|ANO|int32",
        "cod|COD|string",
        "val|VAL|decimal(10,2)|separador_decimal = ','",
        "txt|TXT|string",
        frac=0.1,
    )
    return amb.escrever(amb.csv("exemplos.csv", linhas), contract=contrato)


def _largo_sem_chaves_de_particao(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4)
    caminho = amb.csv("sem.csv", _linhas_largas(3, lambda i: "2004"))
    return amb.escritor(_descriptor((), {})).write_duckdb(
        caminho, partitions={}, separator="|"
    )


def _largo_tipado_coluna_extra_proibida(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4)
    caminho = amb.csv("extra.csv", ["A|B|C|SURPRESA", "1|2|3|4"])
    contrato = _contrato("a|A|string", "b|B|string", "c|C|string")
    return amb.escrever(caminho, contract=contrato)


def _largo_tipado_coluna_obrigatoria_ausente(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4)
    caminho = amb.csv("falta.csv", ["A|B|C|D", "1|2|3|4"])
    contrato = _contrato(
        "a|A|string",
        "b|B|string",
        "c|C|string",
        "d|D|string",
        "e|E|int32|obrigatoria = true",
    )
    return amb.escrever(caminho, contract=contrato)


def _largo_tipado_extra_mantida_e_particao_no_contrato(
    amb: _Ambiente,
) -> LakeWriteResult:
    amb.largo(4, bloco=256)
    linhas = ["ANO|COD|VAL|EXTRA COL"]
    for i in range(30):
        linhas.append(f"{'2004' if i < 25 else '2005'}|{i:03d}|{i},5|x{i}")
    contrato = _contrato(
        "ano|ANO|int32",
        "cod|COD|string",
        "val|VAL|decimal(10,2)|separador_decimal = ','",
        extras="manter_normalizada",
    )
    return amb.escrever(amb.csv("extra.csv", linhas), contract=contrato)


def _largo_tipado_cabecalho_repetido_vai_ao_duckdb(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(4)
    caminho = amb.csv("dup.csv", ["A|A|B|C", "1|2|3|4"])
    contrato = _contrato(
        "a|A|string", "b|B|string", "c|C|string", extras="manter_normalizada"
    )
    return amb.escrever(caminho, contract=contrato)


# Entradas que o caminho de CSV largo recusa (devolve ``None``) e o DuckDB converte.


def _recusa_contrato_python(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5)
    caminho = amb.csv("a.csv", ["A|B|C|D|E", "1|2|3|4|5", "x|2|3|4|5"])
    contrato = DataContract("dourado", [Field("a", pl.Int64), Field("b", pl.String)])
    return amb.escrever(caminho, contract=contrato)


def _recusa_max_part_bytes(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5)
    caminho = amb.csv("a.csv", ["A|B|C|D|E", "1|2|3|4|5"])
    return amb.escritor(max_part_bytes=10_000).write_duckdb(
        caminho, partitions={"ano": 2004}, separator="|"
    )


def _recusa_sem_cabecalho(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5)
    caminho = amb.csv("a.csv", ["1|2|3|4|5", "6|7|8|9|0"])
    return amb.escrever(caminho, header=False, names=("a", "b", "c", "d", "e"))


def _recusa_varios_arquivos(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(3)
    zip_ = amb.zip(
        "dois.zip",
        {"um.csv": b"A|B|C\n1|2|3\n", "dois.csv": b"A|B|C\n4|5|6\n"},
    )
    return amb.escrever(zip_)


def _recusa_separador_longo(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(3)
    caminho = amb.csv("a.csv", ["A||B||C", "1||2||3"])
    return amb.escrever(caminho, separator="||")


def _recusa_sem_paralelismo(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(3)
    caminho = amb.csv("a.csv", ["A|B|C", '1|"x\ny"|3'])
    return amb.escrever(caminho, parallel=False, quote='"')


def _recusa_aspas_vazias(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(3)
    caminho = amb.csv("a.csv", ["A|B|C", '1|"x"|3'])
    return amb.escrever(caminho, quote="")


def _recusa_aspas_de_dois_caracteres(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(3)
    caminho = amb.csv("a.csv", ["A|B|C", "1|2|3"])
    return amb.escrever(caminho, quote="ab")


def _recusa_escape_diferente_da_aspa(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(3)
    caminho = amb.csv("a.csv", ["A|B|C", '1|"x"|3'])
    return amb.escrever(caminho, quote='"', escape="\\")


def _recusa_codificacao_sem_paridade(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(3)
    caminho = amb.raw / "u16.csv"
    caminho.write_text("A|B|C\n1|2|3\n", encoding="utf-16", newline="\n")
    return amb.escrever(caminho, encoding="utf-16")


def _recusa_cabecalho_curto(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(5)
    caminho = amb.csv("a.csv", ["A|B|C", "1|2|3"])
    return amb.escrever(caminho)


def _recusa_arquivo_vazio(amb: _Ambiente) -> LakeWriteResult:
    amb.largo(3)
    caminho = amb.raw / "vazio.csv"
    caminho.write_bytes(b"")
    return amb.escrever(caminho)


# --- DuckDB (``_duckdb_convert``) ----------------------------------------------------


def _duckdb_basico_com_renomeio_e_obrigatorias(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv(
        "basico.csv",
        ["ANO|Código|Codigo|UF|VAL", "2004|1|a|SP|1,5", "2004||b|RO|2,5"],
    )
    return amb.escrever(caminho, rename={"uf": "sigla_uf"}, required=("sigla_uf",))


def _duckdb_obrigatoria_ausente(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv("ruim.csv", ["A|B", "1|2"])
    return amb.escrever(caminho, required=("obrigatoria",))


def _duckdb_particao_exata_diverge_e_caixa_diferente(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv("clash.csv", ["ano|Ano|V", "2004|2004|a", "1999|2004|b"])
    return amb.escrever(caminho)


def _duckdb_so_a_coluna_da_particao(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv("so_ano.csv", ["ANO", "2004", "2004"])
    return amb.escrever(caminho)


def _duckdb_sem_chaves_de_particao(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv("sem.csv", ["A|B", "1|2", "3|4"])
    return amb.escritor(_descriptor((), {})).write_duckdb(
        caminho, partitions={}, separator="|"
    )


def _duckdb_so_cabecalho(amb: _Ambiente) -> LakeWriteResult:
    return amb.escrever(amb.csv("vazio.csv", ["A|B|C"]))


def _duckdb_sem_cabecalho_com_nomes_skip_e_aspas(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.raw / "sem_cab.csv"
    caminho.write_text('lixo\n"a|1"|2\n3|"4"\n', encoding="utf-8", newline="\n")
    return amb.escrever(
        caminho,
        header=False,
        names=("x", "y"),
        skip=1,
        quote='"',
        escape='"',
        parallel=False,
    )


def _duckdb_contrato_python_conta_nulos(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv(
        "py.csv", ["A|B|C", "1|2,5|2024-01-02", "x|3,5|2024-13-45", "3|y|2024-03-04"]
    )
    contrato = DataContract(
        "dourado",
        [Field("a", pl.Int64), Field("b", pl.Float64), Field("c", pl.Date)],
    )
    return amb.escrever(caminho, contract=contrato)


def _duckdb_contrato_python_sem_virgula_decimal(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv("py.csv", ["A|B", "1.5|2,5", "2|3"])
    contrato = DataContract("dourado", [Field("a", pl.Float64), Field("b", pl.Float64)])
    return amb.escrever(caminho, contract=contrato, decimal_comma=False)


def _duckdb_tipado_com_coluna_ausente_e_nulos(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv(
        "tipado.csv",
        [
            "ANO|COD|VAL|DT",
            "2004|001|10,5|01/02/2024",
            "2004|12-3|2,99E-2|99/99/2024",
            "2004|abc|ruido|03/04/2024",
            "2004|45|1.234,5000|05/06/2024",
        ],
    )
    contrato = _contrato(
        "cod|COD|string|limpeza = 'digitos';tamanho = 5",
        "val|VAL|decimal(12,4)|separador_decimal = ','",
        "dt|DT|date|formato = 'dmy'",
        "ausente|AUSENTE|int32",
        extras="manter_normalizada",
        frac=0.5,
    )
    return amb.escrever(caminho, contract=contrato)


def _duckdb_tipado_acima_do_limite(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv("tipado.csv", ["V", "1", "x", "y"])
    contrato = _contrato("v|V|int32", frac=0.1)
    return amb.escrever(caminho, contract=contrato)


def _duckdb_tipado_coluna_extra_e_particao_no_contrato(
    amb: _Ambiente,
) -> LakeWriteResult:
    caminho = amb.csv("extra.csv", ["ANO|V|Coluna Extra", "2004|1|a", "2005|2|b"])
    contrato = _contrato("ano|ANO|int32", "v|V|int32", extras="manter_normalizada")
    return amb.escrever(caminho, contract=contrato)


def _duckdb_zip_com_membros_escolhidos(amb: _Ambiente) -> LakeWriteResult:
    zip_ = amb.zip(
        "membros.zip",
        {
            "A.csv": b"A|B\n1|2\n",
            "B.csv": b"A|B\n3|4\n",
            "leia.txt": b"x|y\nlixo|lixo\n",
        },
    )
    return amb.escrever(zip_, members="*.csv", file_key_name="membros")


def _duckdb_zip_membro_inexistente(amb: _Ambiente) -> LakeWriteResult:
    zip_ = amb.zip("membros.zip", {"A.csv": b"A|B\n1|2\n"})
    return amb.escrever(zip_, members="nenhum*")


def _duckdb_gz(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.raw / "dados.csv.gz"
    with (
        caminho.open("wb") as bruto,
        gzip.GzipFile("", "wb", fileobj=bruto, mtime=0) as fh,
    ):
        fh.write(b"A|B\n1|2\n3|4\n")
    return amb.escrever(caminho)


def _duckdb_latin1_com_bytes_c1(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.raw / "c1.csv"
    caminho.write_bytes(b"A|B\n1|\x93aspas\x94\n2|S\xe3o Paulo\n")
    return amb.escrever(caminho, encoding="latin-1")


def _duckdb_latin1_sem_bytes_c1(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv("l1.csv", ["A|B", "1|São Paulo"], encoding="latin-1")
    return amb.escrever(caminho, encoding="latin-1")


def _duckdb_partes_por_tamanho(amb: _Ambiente) -> LakeWriteResult:
    amb.monkeypatch.setattr(
        lake_parquet, "_OPTIONS", lake_parquet.ParquetOptions(row_group_size=2048)
    )
    linhas = ["ID|TEXTO"] + [f"{i}|texto numero {i}" for i in range(9000)]
    caminho = amb.csv("grande.csv", linhas)
    return amb.escritor(max_part_bytes=2_000).write_duckdb(
        caminho, partitions={"ano": 2004}, separator="|", file_key_name="grande"
    )


def _duckdb_partes_com_contrato_tipado(amb: _Ambiente) -> LakeWriteResult:
    amb.monkeypatch.setattr(
        lake_parquet, "_OPTIONS", lake_parquet.ParquetOptions(row_group_size=2048)
    )
    linhas = ["ID|VAL"] + [f"{i}|{i},5" for i in range(9000)]
    caminho = amb.csv("grande.csv", linhas)
    contrato = _contrato("id|ID|int32", "val|VAL|decimal(10,2)|separador_decimal = ','")
    return amb.escritor(max_part_bytes=2_000).write_duckdb(
        caminho,
        partitions={"ano": 2004},
        separator="|",
        file_key_name="grande",
        contract=contrato,
    )


def _duckdb_partes_entrada_vazia(amb: _Ambiente) -> LakeWriteResult:
    caminho = amb.csv("vazio.csv", ["A|B"])
    return amb.escritor(max_part_bytes=2_000).write_duckdb(
        caminho, partitions={"ano": 2004}, separator="|"
    )


def _duckdb_scratch_externo(amb: _Ambiente) -> LakeWriteResult:
    amb.usar_scratch()
    zip_ = amb.zip("s.zip", {"s.csv": b"A|B\n1|2\n"})
    return amb.escrever(zip_)


def _duckdb_scratch_externo_com_erro(amb: _Ambiente) -> LakeWriteResult:
    amb.usar_scratch()
    caminho = amb.csv("s.csv", ["A|B", "1|2"])
    return amb.escrever(caminho, required=("faltando",))


def _duckdb_publicacao_falha_apaga_temporario(amb: _Ambiente) -> LakeWriteResult:
    def falha(self, target, key, staged):
        raise RuntimeError("publicação recusada")

    amb.monkeypatch.setattr(LakeWriter, "_publish", falha)
    return amb.escrever(amb.csv("pub.csv", ["A|B", "1|2"]))


def _duckdb_partes_publicacao_falha(amb: _Ambiente) -> LakeWriteResult:
    def falha(self, target, key, staged):
        raise RuntimeError("publicação recusada")

    amb.monkeypatch.setattr(LakeWriter, "_publish", falha)
    caminho = amb.csv("pub.csv", ["A|B", "1|2"])
    return amb.escritor(max_part_bytes=2_000).write_duckdb(
        caminho, partitions={"ano": 2004}, separator="|"
    )


def _duckdb_origem_e_saidas_declaradas(amb: _Ambiente) -> LakeWriteResult:
    csv = amb.csv("extraido.csv", ["A|B", "1|2"])
    zip_ = amb.zip("original.zip", {"extraido.csv": csv.read_bytes()})
    return amb.escrever(
        csv,
        src_origin=zip_,
        file_key_name="original",
        origin_outputs=[output_id({"ano": 2004}, "original")],
    )


def _duckdb_segunda_escrita_e_pulada(amb: _Ambiente) -> list[LakeWriteResult]:
    caminho = amb.csv("a.csv", ["A|B", "1|2"])
    return [amb.escrever(caminho), amb.escrever(caminho)]


CENARIOS: dict[str, Callable[[_Ambiente], Any]] = {
    nome.removeprefix("_"): funcao
    for nome, funcao in sorted(globals().items())
    if nome.startswith(("_largo_", "_recusa_", "_duckdb_"))
    and callable(funcao)
    and nome not in {"_descriptor"}
}


# --- captura -------------------------------------------------------------------------


def _normalizar(texto: str, amb: _Ambiente) -> str:
    for base in (amb.tmp_path, amb.tmp_path.resolve()):
        for forma in {str(base), base.as_posix()}:
            texto = texto.replace(forma, "<tmp>")
    if os.sep == "\\":  # Windows: o dourado guarda os caminhos com "/"
        texto = re.sub(r"<tmp>[^\s\"']*", lambda m: m.group().replace("\\", "/"), texto)
    texto = re.sub(r"/tmp/pytest-of-[^/]+/pytest-\d+/\S*", "<tmp>", texto)
    return re.sub(r"\n\nLINE 1:.*", "", texto, flags=re.DOTALL)


def _rodape(caminho: Path, amb: _Ambiente) -> dict[str, str]:
    bruto = pq.ParquetFile(caminho).schema_arrow.metadata or {}
    saida: dict[str, str] = {}
    for chave, valor in sorted(bruto.items()):
        nome, texto = chave.decode(), valor.decode()
        if nome == "quantilica.converted_at":
            texto = "<converted_at>"
        elif nome == "quantilica.writer":
            texto = "<writer>"
        saida[nome] = _normalizar(texto, amb)
    return saida


def _dados(tabela: Any, amb: _Ambiente) -> str:
    """As linhas em texto; de uma tabela grande, o ``sha256`` do texto."""
    texto = _normalizar(
        json.dumps(tabela.to_pylist(), default=str, ensure_ascii=False), amb
    )
    if tabela.num_rows <= 100:
        return texto
    return "sha256:" + hashlib.sha256(texto.encode()).hexdigest()


def _saida(caminho: Path, amb: _Ambiente) -> dict[str, Any]:
    arquivo = pq.ParquetFile(caminho)
    tabela = arquivo.read()
    return {
        "arquivo": caminho.relative_to(amb.tmp_path).as_posix(),
        "esquema": [
            [campo.name, str(campo.type), campo.nullable]
            for campo in arquivo.schema_arrow
        ],
        "grupos_de_linhas": arquivo.metadata.num_row_groups,
        "linhas": tabela.num_rows,
        "dados": _dados(tabela, amb),
        "rodape": _rodape(caminho, amb),
    }


def _resultado(resultado: LakeWriteResult, amb: _Ambiente) -> dict[str, Any]:
    return {
        "origem": _normalizar(str(resultado.source_file), amb),
        "status": resultado.status,
        "linhas": resultado.rows,
        "cast_nulls": resultado.cast_nulls,
        "saidas": [_saida(p, amb) for p in resultado.outputs],
    }


def _arvore(base: Path, amb: _Ambiente) -> list[str]:
    if not base.exists():
        return []
    return sorted(
        _normalizar(p.relative_to(amb.tmp_path).as_posix(), amb)
        for p in base.rglob("*")
        if not p.is_dir()
    )


def _capturar(
    nome: str,
    amb: _Ambiente,
    caplog: pytest.LogCaptureFixture,
) -> dict[str, Any]:
    cenario = CENARIOS[nome]
    foto: dict[str, Any] = {}
    with caplog.at_level(logging.INFO, logger=LOGGER):
        try:
            devolvido = cenario(amb)
        except Exception as exc:
            foto["erro"] = {
                "tipo": type(exc).__name__,
                "causa": type(exc.__cause__).__name__ if exc.__cause__ else None,
                "mensagem": _normalizar(str(exc), amb),
            }
        else:
            lista = devolvido if isinstance(devolvido, list) else [devolvido]
            foto["resultados"] = [_resultado(r, amb) for r in lista]
    foto["rotas"] = amb.rotas
    foto["logs"] = [
        [r.levelname, _normalizar(r.getMessage(), amb)]
        for r in caplog.records
        if r.name.startswith(LOGGER)
    ]
    foto["arvore_do_lake"] = _arvore(amb.lake, amb)
    foto["arvore_da_origem"] = _arvore(amb.raw, amb)
    if amb.scratch is not None:
        foto["arvore_do_scratch"] = _arvore(amb.scratch, amb)
    return json.loads(json.dumps(foto, default=str, allow_nan=True))


@pytest.mark.parametrize("nome", sorted(CENARIOS))
def test_saida_dourada_de_write_duckdb(
    nome: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    foto = _capturar(nome, _Ambiente(tmp_path, monkeypatch), caplog)
    arquivo = DOURADO / f"{nome}.json"
    texto = json.dumps(foto, indent=1, ensure_ascii=False, sort_keys=True) + "\n"
    if REGERAR:
        DOURADO.mkdir(exist_ok=True)
        arquivo.write_text(texto, encoding="utf-8", newline="\n")
        return
    assert arquivo.read_text(encoding="utf-8") == texto


def test_todo_dourado_tem_cenario() -> None:
    if REGERAR:
        return
    assert sorted(p.stem for p in DOURADO.glob("*.json")) == sorted(CENARIOS)
