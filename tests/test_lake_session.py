"""``LakeWriter.session()``: one DuckDB connection shared by the calls of a block."""

from __future__ import annotations

import threading
from pathlib import Path

import polars as pl
import pytest
from quantilica.core.lake import DatasetDescriptor

import quantilica.analytics.lake as lake_mod
from quantilica.analytics.lake import (
    DuckSource,
    GroupMember,
    LakeError,
    LakeWriter,
    _DuckSession,
    check_dataset,
    scan_dataset,
)


def _writer(lake: Path, **kwargs) -> LakeWriter:
    return LakeWriter(
        lake / "src" / "ds",
        DatasetDescriptor(
            source_id="src",
            dataset_id="ds",
            alias="ds",
            partition_keys=["ano"],
            partition_types={"ano": "varchar"},
        ),
        **kwargs,
    )


def _dataset(lake: Path) -> Path:
    return lake / "src" / "ds"


def _member(tmp_path: Path, i: int, data=None) -> GroupMember:
    src = tmp_path / "raw" / f"serie{i:03d}@20260101.csv"
    src.parent.mkdir(parents=True, exist_ok=True)
    src.write_text(src.name)
    frame = pl.DataFrame({"sercodigo": [f"S{i}"] * 3, "valor": [1.0, 2.0, 3.0]})
    return GroupMember(src, frame if data is None else data)


def _write(writer: LakeWriter, tmp_path: Path, i: int, data=None):
    return writer.write_group(
        f"g{i:03d}",
        [_member(tmp_path, i, data)],
        partitions={"ano": str(2000 + i)},
        sort_by=["sercodigo"],
    )


@pytest.fixture
def connects(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    """Every connection opened by ``_connect`` (its temp directory), in order."""
    opened: list[Path] = []
    real = lake_mod._connect

    def spy(temp_dir: Path):
        opened.append(temp_dir)
        return real(temp_dir)

    monkeypatch.setattr(lake_mod, "_connect", spy)
    return opened


def _rows(lake: Path) -> pl.DataFrame:
    return scan_dataset(_dataset(lake)).collect().sort("sercodigo")


def test_a_sessao_abre_uma_conexao_para_varios_grupos(
    tmp_path: Path, connects: list[Path]
) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake)
    with writer.session():
        for i in range(5):
            assert _write(writer, tmp_path, i).status == "converted"
    assert len(connects) == 1
    df = _rows(lake)
    assert df.height == 15 and df["sercodigo"].n_unique() == 5
    assert check_dataset(_dataset(lake)) == []
    assert writer._duck_session is None  # the block closed it


def test_sem_sessao_cada_chamada_abre_a_sua_como_antes(
    tmp_path: Path, connects: list[Path]
) -> None:
    writer = _writer(tmp_path / "lake")
    for i in range(3):
        _write(writer, tmp_path, i)
    assert len(connects) == 3
    assert writer._duck_session is None


def test_a_sessao_grava_o_mesmo_que_a_chamada_avulsa(tmp_path: Path) -> None:
    avulso = tmp_path / "a"
    sessao = tmp_path / "b"
    one = _writer(avulso)
    for i in range(4):
        _write(one, tmp_path / "ra", i)
    two = _writer(sessao)
    with two.session():
        for i in range(4):
            _write(two, tmp_path / "rb", i)
    assert _rows(avulso).drop("_origem").equals(_rows(sessao).drop("_origem"))
    names = lambda d: sorted(  # noqa: E731
        p.relative_to(d).as_posix() for p in _dataset(d).rglob("*.parquet")
    )
    assert names(avulso) == names(sessao)


def test_cada_grupo_continua_gravado_e_publicado_com_flush(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The session saves a connection, not the flush that makes a group durable."""
    flushed: list[Path] = []
    real = lake_mod._durable_replace

    def spy(tmp: Path, final: Path, *args, **kwargs):
        flushed.append(final)
        return real(tmp, final, *args, **kwargs)

    monkeypatch.setattr(lake_mod, "_durable_replace", spy)
    writer = _writer(tmp_path / "lake")
    with writer.session():
        for i in range(3):
            _write(writer, tmp_path, i)
    assert [p.name for p in flushed] == ["g000.parquet", "g001.parquet", "g002.parquet"]


def test_grupo_que_falha_no_meio_nao_estraga_o_seguinte(
    tmp_path: Path, connects: list[Path]
) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake)
    with writer.session():
        _write(writer, tmp_path, 0)
        # An error inside DuckDB, after the connection is lent...
        with pytest.raises(Exception, match="nao_existe"):
            _write(writer, tmp_path, 1, DuckSource("SELECT * FROM nao_existe"))

        # ...and one raised by the member's own data function.
        def explode():
            raise RuntimeError("leitura falhou")

        with pytest.raises(RuntimeError, match="leitura falhou"):
            _write(writer, tmp_path, 2, explode)
        assert _write(writer, tmp_path, 3).status == "converted"
        assert _write(writer, tmp_path, 4).status == "converted"
    # The failures discarded the connection: one more was opened after each.
    assert len(connects) == 3
    names = sorted(p.name for p in _dataset(lake).rglob("*.parquet"))
    assert names == ["g000.parquet", "g003.parquet", "g004.parquet"]
    assert check_dataset(_dataset(lake)) == []
    assert not (_dataset(lake) / ".tmp").exists()  # no staging left behind


def test_erro_de_esquema_do_grupo_nao_deixa_residuo_nem_afeta_o_proximo(
    tmp_path: Path, connects: list[Path]
) -> None:
    writer = _writer(tmp_path / "lake")
    a = _member(tmp_path, 0)
    b = _member(tmp_path, 1, pl.DataFrame({"sercodigo": [1], "valor": ["x"]}))
    with writer.session():
        with pytest.raises(LakeError):
            writer.write_group("g", [a, b], partitions={"ano": "2000"})
        assert _write(writer, tmp_path, 5).status == "converted"
    assert not (_dataset(tmp_path / "lake") / ".tmp").exists()


def test_o_que_uma_chamada_cria_no_duckdb_nao_aparece_na_seguinte(
    tmp_path: Path,
) -> None:
    import duckdb

    writer = _writer(tmp_path / "lake")
    with writer.session():
        with writer._duck(tmp_path / "t1") as conn:
            conn.register("novo", pl.DataFrame({"a": [1]}).to_arrow())
            conn.execute("CREATE TEMP TABLE sobra AS SELECT 1 AS a")
            conn.execute("CREATE TEMP VIEW visao AS SELECT 2 AS a")
        with writer._duck(tmp_path / "t2") as conn:
            for name in ("novo", "sobra", "visao"):
                with pytest.raises(duckdb.CatalogException):
                    conn.execute(f"SELECT * FROM {name}")


def test_ordem_das_linhas_volta_ao_padrao_depois_de_cada_chamada(
    tmp_path: Path,
) -> None:
    writer = _writer(tmp_path / "lake")

    def insertion_order() -> str:
        with writer._duck(tmp_path / "t") as conn:
            return str(
                conn.execute(
                    "SELECT current_setting('preserve_insertion_order')"
                ).fetchone()[0]
            )

    with writer.session():
        # Without ``sort_by`` the group sets it to false for its own query.
        writer.write_group(
            "g", [_member(tmp_path, 0)], partitions={"ano": "2000"}, prune=True
        )
        assert insertion_order() == "True"


def test_limites_do_ambiente_sao_relidos_a_cada_chamada(
    tmp_path: Path, connects: list[Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("QUANTILICA_DUCKDB_MEMORY", raising=False)
    monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "2")
    writer = _writer(tmp_path / "lake")

    def threads() -> str:
        with writer._duck(tmp_path / "t") as conn:
            return str(conn.execute("SELECT current_setting('threads')").fetchone()[0])

    with writer.session():
        assert threads() == "2"
        assert threads() == "2"
        assert len(connects) == 1
        monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "1")
        assert threads() == "1"
        assert len(connects) == 2
        monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "zero")
        with pytest.raises(LakeError, match="QUANTILICA_DUCKDB_THREADS"):
            threads()
        monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "3")
        assert threads() == "3"


def test_diretorio_temporario_e_o_de_cada_chamada(tmp_path: Path) -> None:
    writer = _writer(tmp_path / "lake")
    with writer.session():
        for name in ("um", "dois", "tres"):
            where = tmp_path / name
            where.mkdir()
            with writer._duck(where) as conn:
                got = conn.execute("SELECT current_setting('temp_directory')")
                assert Path(got.fetchone()[0]) == where


def test_sessoes_aninhadas_usam_a_mesma_conexao_e_so_a_externa_fecha(
    tmp_path: Path, connects: list[Path]
) -> None:
    writer = _writer(tmp_path / "lake")
    with writer.session():
        _write(writer, tmp_path, 0)
        with writer.session():
            _write(writer, tmp_path, 1)
        assert writer._duck_session is not None  # the outer one is still open
        _write(writer, tmp_path, 2)
    assert writer._duck_session is None
    assert len(connects) == 1


def test_a_sessao_fecha_mesmo_quando_o_bloco_levanta(
    tmp_path: Path, connects: list[Path]
) -> None:
    writer = _writer(tmp_path / "lake")
    with pytest.raises(KeyError):
        with writer.session():
            _write(writer, tmp_path, 0)
            raise KeyError("do chamador")
    assert writer._duck_session is None
    _write(writer, tmp_path, 1)  # works again, with a connection of its own
    assert len(connects) == 2


def test_threads_da_mesma_sessao_se_revezam(
    tmp_path: Path, connects: list[Path]
) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake)
    errors: list[BaseException] = []
    members = [_member(tmp_path, i) for i in range(8)]

    def work(i: int) -> None:
        try:
            writer.write_group(
                f"g{i:03d}", [members[i]], partitions={"ano": str(2000 + i)}
            )
        except BaseException as exc:  # pragma: no cover - the assert shows it
            errors.append(exc)

    with writer.session():
        threads = [threading.Thread(target=work, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    assert errors == []
    assert len(connects) == 1
    assert _rows(lake).height == 24


def test_processo_filho_nao_usa_a_conexao_do_pai(
    tmp_path: Path, connects: list[Path]
) -> None:
    writer = _writer(tmp_path / "lake")
    with writer.session():
        _write(writer, tmp_path, 0)
        session = writer._duck_session
        assert session is not None
        parent_pid = session.pid
        session.pid = -1  # as seen from a forked child: not the opener
        _write(writer, tmp_path, 1)
        assert len(connects) == 2  # the child's call opened its own
        assert session.conn is not None  # and left the parent's handle alone
        session.pid = parent_pid


def test_write_member_e_write_duckdb_tambem_usam_a_sessao(
    tmp_path: Path, connects: list[Path]
) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake)
    csv = tmp_path / "raw" / "a@20260101.csv"
    csv.parent.mkdir(parents=True, exist_ok=True)
    csv.write_text("sercodigo;valor\nA;1\nB;2\n", encoding="utf-8")
    other = tmp_path / "raw" / "m@20260101.dbc"
    other.write_text("m")
    with writer.session():
        writer.write_duckdb(csv, partitions={"ano": "2001"})
        writer.write_member(
            pl.DataFrame({"sercodigo": ["M"], "valor": [9.0]}),
            other,
            group_key="m",
            partitions={"ano": "2002"},
            member_columns={"uf": "sp"},
        )
        _write(writer, tmp_path, 3)
    assert len(connects) == 1
    assert check_dataset(_dataset(lake)) == []


def test_descriptor_igual_ao_do_disco_nao_e_regravado(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake)
    _write(writer, tmp_path, 0)
    path = _dataset(lake) / "_dataset.json"
    before = (path.stat().st_ino, path.read_text())
    _write(writer, tmp_path, 1)
    assert (path.stat().st_ino, path.read_text()) == before  # no new file
    # A different converter changes the descriptor: it is written.
    writer.write_group(
        "g002",
        [_member(tmp_path, 2)],
        partitions={"ano": "2002"},
        converter="outro-conversor",
    )
    assert '"converter": "outro-conversor"' in path.read_text()
    # A damaged file is replaced, not trusted.
    path.write_text("{")
    _write(writer, tmp_path, 3)
    assert '"source_id": "src"' in path.read_text()


def test_sessao_reabre_apos_spill_quando_muda_diretorio_temporario(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QUANTILICA_DUCKDB_MEMORY", "20MB")
    monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "1")
    spill = "SELECT count(*) FROM (SELECT * FROM range(2000000) t(i) ORDER BY hash(i))"
    session = _DuckSession()
    results = []
    try:
        for i in range(3):
            temp_dir = tmp_path / f"tmp{i}"
            temp_dir.mkdir()
            with session.use(temp_dir) as cur:
                results.append(cur.execute(spill).fetchone()[0])
    finally:
        session.close()
    assert results == [2_000_000, 2_000_000, 2_000_000]
    assert session.opened == 3


def test_grupos_seguidos_com_spill_gravam_todos_na_sessao(
    tmp_path: Path, connects: list[Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QUANTILICA_DUCKDB_MEMORY", "50MB")
    monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "1")
    lake = tmp_path / "lake"
    writer = _writer(lake)
    statuses = []
    with writer.session():
        for i in range(3):
            src = DuckSource(
                "SELECT i AS sercodigo, hash(i) AS valor FROM range(4000000) t(i)"
            )
            res = writer.write_group(
                f"g{i:03d}",
                [_member(tmp_path, i, src)],
                partitions={"ano": str(2000 + i)},
                sort_by=["valor"],
            )
            statuses.append(res.status)
    assert statuses == ["converted", "converted", "converted"]
    assert len(connects) == 3
    names = sorted(p.name for p in _dataset(lake).rglob("*.parquet"))
    assert names == ["g000.parquet", "g001.parquet", "g002.parquet"]
    assert check_dataset(_dataset(lake)) == []
