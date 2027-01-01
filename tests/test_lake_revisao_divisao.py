"""Comportamentos que a revisão da divisão dos módulos grandes achou sem teste."""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import AuditReport, lake_audit, lake_build, lake_tipos
from quantilica.analytics import lake as lake_mod
from quantilica.analytics.lake import DataContract, LakeWriter
from quantilica.analytics.lake_audit import list_source_parquets

# --- CSV largo e conversão tipada --------------------------------------------------


def _descritor() -> DatasetDescriptor:
    return DatasetDescriptor(source_id="src", dataset_id="d", alias="d")


def _sem_duckdb(*_args: Any, **_kwargs: Any) -> None:
    raise AssertionError("o CSV largo não abre o DuckDB")


def test_csv_largo_recusa_linha_irregular_no_primeiro_lote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lake_mod, "_WIDE_CSV_COLUMNS", 4)
    monkeypatch.setattr(LakeWriter, "_duck", _sem_duckdb)
    csv = tmp_path / "irregular.csv"
    csv.write_text("a;b;c;d;e\n1;2;3;4;5\n1;2;3;4;5;6\n", encoding="utf-8")

    with pytest.raises(pa.ArrowInvalid, match="Expected 5 columns, got 6"):
        LakeWriter(tmp_path / "lake", _descritor()).write_duckdb(
            csv, separator=";", encoding="utf-8"
        )
    assert list((tmp_path / "lake").rglob("*.parquet*")) == []


def _contrato(colunas: list[str], tipo_v: str) -> DataContract:
    blocos = "".join(
        f"[[coluna]]\nnome = '{n}'\nnome_na_fonte = ['{n}']\n"
        f"tipo = '{tipo_v if n == 'v' else 'string'}'\ndescricao = 'x.'\n"
        + ("separador_decimal = ','\n" if n == "v" else "")
        for n in colunas
    )
    return DataContract.from_toml(
        "[dataset]\nid = 'd'\ncontract_version = 1\nmax_invalid_frac = 1.0\n" + blocos
    )


@pytest.mark.parametrize("motor", ["duckdb", "largo"])
def test_decimal_sem_casas_nao_arredonda_a_fracao(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, motor: str
) -> None:
    colunas = ["v", "b", "c", "d"]
    monkeypatch.setattr(
        lake_mod, "_WIDE_CSV_COLUMNS", 4 if motor == "largo" else 10_000
    )
    if motor == "largo":
        monkeypatch.setattr(LakeWriter, "_duck", _sem_duckdb)
    csv = tmp_path / "d.csv"
    csv.write_text("v;b;c;d\n12,5;x;y;z\n12,0;x;y;z\n", encoding="utf-8")

    res = LakeWriter(tmp_path / "lake", _descritor()).write_duckdb(
        csv,
        separator=";",
        encoding="utf-8",
        contract=_contrato(colunas, "decimal(10,0)"),
    )

    assert res.cast_nulls == {"v": 1}
    valores = pl.read_parquet(res.outputs[0])["v"].to_list()
    assert [None if v is None else int(v) for v in valores] == [None, 12]


def test_decimal_direto_conta_o_que_nao_cabe_em_vez_de_levantar() -> None:
    # coluna já numérica: o cast direto não pode ser estrito (quem acusa é a versão
    # mínima do Polars; o 2.x não levanta no valor mascarado)
    frame = pl.DataFrame({"v": [1.5, 1e20]})
    feito = lake_tipos.conform_polars(frame, _contrato(["v"], "decimal(10,2)"))
    assert feito.cast_nulls == {"v": 1}
    assert feito.data["v"].null_count() == 1


def test_limite_de_falhas_com_um_unico_valor_tentado() -> None:
    contrato = DataContract.from_toml(
        "[dataset]\nid = 'd'\ncontract_version = 1\nmax_invalid_frac = 0.6\n"
        "[[coluna]]\nnome = 'v'\nnome_na_fonte = ['v']\ntipo = 'int32'\n"
        "descricao = 'x.'\n"
    )
    with pytest.raises(lake_tipos.TiposError, match=r"1 de 1 .*100\.0000% > 60"):
        lake_tipos.check_failures(contrato, {"v": (1, 1)}, lambda _n: ["a"])


# --- laudo da auditoria ------------------------------------------------------------


def _parquet(caminho: Path, **rodape: Any) -> Path:
    meta = {
        "quantilica.origin_file": f"{caminho.stem}.csv",
        "quantilica.origin_sha256": "a" * 64,
        **{f"quantilica.{k}": json.dumps(v) for k, v in rodape.items()},
    }
    caminho.parent.mkdir(parents=True, exist_ok=True)
    tabela = pa.table({"v": pa.array([None, None, None], pa.int32())})
    pq.write_table(tabela.replace_schema_metadata(meta), caminho)
    return caminho


def test_particao_mista_aponta_quem_foge_do_descritor(tmp_path: Path) -> None:
    pasta = tmp_path / "src" / "d"
    _parquet(pasta / "ano=2025" / "a.parquet")
    _parquet(pasta / "b.parquet")
    _parquet(pasta / "c.parquet")
    # o layout declarado é o mais raro: sem o descritor, o exemplo seria ele
    DatasetDescriptor(
        source_id="src",
        dataset_id="d",
        alias="d",
        partition_keys=("ano",),
        partition_types={"ano": "int"},
    ).save(pasta)

    laudo = lake_audit(tmp_path, converters={}, readers=False)

    achados = [f for f in laudo.findings if f.category == "particao_mista"]
    assert [f.path for f in achados] == ["src/d/b.parquet"]


def test_texto_do_laudo_lista_so_a_publicacao_que_nao_saiu() -> None:
    laudo = AuditReport(
        lake_dir="lake",
        publicacao={
            "feita": {"resultado": "publicado"},
            "falta": {"resultado": "incompleto"},
        },
    )
    linhas = [x for x in laudo.to_text().splitlines() if "publicação de" in x]
    assert linhas == ["  publicação de falta: incompleto"]


def test_parquet_alcancado_por_dois_links_conta_uma_vez(tmp_path: Path) -> None:
    alvo = _parquet(tmp_path / "fora" / "x.parquet")
    pasta = tmp_path / "lake" / "src" / "d"
    pasta.mkdir(parents=True)
    try:
        (pasta / "a.parquet").symlink_to(alvo)
        (pasta / "b.parquet").symlink_to(alvo)
    except OSError:
        pytest.skip("sem permissão para criar link simbólico")

    assert list(list_source_parquets(tmp_path / "lake", "src")) == ["d/a.parquet"]


def test_cast_report_sem_valores_tentados_cai_no_cast_nulls(tmp_path: Path) -> None:
    _parquet(
        tmp_path / "src" / "d" / "a.parquet",
        cast_nulls={"v": 3},
        cast_report={"v": {"falhas": 0, "tentados": 0, "limite": 0.0}},
    )

    laudo = lake_audit(tmp_path, converters={}, readers=False, checks_de_colunas=True)

    mensagens = [f.message for f in laudo.findings if f.category == "cast_nulls_alto"]
    assert len(mensagens) == 1
    assert "3 de 3 valores (100.000%)" in mensagens[0]


# --- encerramento dos processos do lake_build --------------------------------------

so_posix = pytest.mark.skipif(sys.platform == "win32", reason="sinais do POSIX")


def _filho(pronto: Any, marca: str, obedece: bool) -> None:
    os.setsid()

    def encerrar(_sinal: int, _quadro: Any) -> None:
        time.sleep(0.3)  # o tempo de fechar o que estava fazendo
        Path(marca).write_text("saiu")
        os._exit(0)

    signal.signal(signal.SIGTERM, encerrar if obedece else signal.SIG_IGN)
    pronto.send(os.getpid())
    time.sleep(60)


def _encerrar_filho(tmp_path: Path, *, obedece: bool) -> Path:
    marca = tmp_path / "marca"
    piscina = lake_build._Pool(1)
    recebe, envia = piscina.ctx.Pipe(duplex=False)
    processo = piscina.ctx.Process(target=_filho, args=(envia, str(marca), obedece))
    processo.start()
    assert recebe.poll(30)
    pid = recebe.recv()
    piscina.running.append(lake_build._Running(None, processo, recebe, "", 0.0))  # type: ignore[arg-type]
    piscina.terminate_all()
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return marca
    os.kill(pid, signal.SIGKILL)  # não deixa o filho solto quando o teste falha
    pytest.fail("o filho sobreviveu ao terminate_all")


@so_posix
def test_terminate_all_mata_quem_ignora_o_sigterm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lake_build, "TERMINATE_GRACE_SECONDS", 0.5)
    _encerrar_filho(tmp_path, obedece=False)


@so_posix
def test_terminate_all_espera_o_filho_sair_antes_do_sigkill(tmp_path: Path) -> None:
    marca = _encerrar_filho(tmp_path, obedece=True)
    assert marca.read_text() == "saiu"
