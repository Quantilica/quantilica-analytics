"""Order of the rows of ``write_group`` and ``write_member``, and the sort-free path.

When every ``sort_by`` column is constant in a member (a member column or
``_origem``) the members are written one after another, in the order of those
values, with no global ``ORDER BY``; any other ``sort_by`` still sorts.
"""

from __future__ import annotations

import random
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake as lake_mod
from quantilica.analytics.lake import (
    ORIGIN_COLUMN,
    GroupMember,
    LakeWriter,
    check_dataset,
)

PARTS = {"ano": "2024"}
ROWS = {0: 1, 1: 130_000, 2: 7, 3: 300, 4: 0, 5: 50_000, 6: 3, 7: 1_000}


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


def _raw(tmp_path: Path, name: str, content: str) -> Path:
    path = tmp_path / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def _member(
    tmp_path: Path, i: int, uf: str, *, rows: int | None = None, version: str = "v1"
) -> GroupMember:
    """Member ``m<i>``: ``seq`` is the order of the rows in the source."""
    n = ROWS[i % len(ROWS)] if rows is None else rows
    frame = pl.DataFrame(
        {"seq": list(range(n)), "valor": [f"{version}-{i}-{r}" for r in range(n)]},
        schema={"seq": pl.Int64, "valor": pl.String},
    )
    return GroupMember(
        _raw(tmp_path, f"m{i:02d}@20260101.csv", f"{i}-{version}"),
        frame,
        columns={"uf": uf},
    )


UFS = ["sp", "ac", "mg", "ba", "sp", "rj", "ac", "al"]


def _members(tmp_path: Path, n: int = 8, **kwargs) -> list[GroupMember]:
    return [_member(tmp_path, i, UFS[i % len(UFS)], **kwargs) for i in range(n)]


def _assert_ordered(
    df: pl.DataFrame, sort_by: list[str], *, stable: bool = True
) -> None:
    """Rows in the order of ``sort_by`` and, inside a member, of the source."""
    key = df.select(sort_by).rows()
    assert key == sorted(key)
    if not stable:  # the ORDER BY does not keep the source order of the ties
        return
    for _, part in df.group_by(ORIGIN_COLUMN, maintain_order=True):
        assert part["seq"].to_list() == sorted(part["seq"].to_list())
    # A member is contiguous.
    origins = df[ORIGIN_COLUMN].to_list()
    runs = [o for i, o in enumerate(origins) if i == 0 or origins[i - 1] != o]
    assert len(runs) == len(set(runs))


@pytest.fixture
def ordered_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> list[list[Path] | None]:
    """What ``_ordered_files`` answered each time it ran (``None``: ORDER BY)."""
    calls: list[list[Path] | None] = []
    real = lake_mod._ordered_files

    def spy(*args, **kwargs):
        out = real(*args, **kwargs)
        calls.append(out)
        return out

    monkeypatch.setattr(lake_mod, "_ordered_files", spy)
    return calls


def _read(path: Path) -> pl.DataFrame:
    return pl.read_parquet(path, hive_partitioning=False)


def test_sort_by_constante_por_membro_ordena_sem_sort(
    tmp_path: Path, ordered_calls: list
) -> None:
    writer = _writer(tmp_path / "lake")
    res = writer.write_group(
        "g", _members(tmp_path), partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN]
    )
    df = _read(res.output)
    assert df.height == sum(ROWS.values())
    _assert_ordered(df, ["uf", ORIGIN_COLUMN])
    assert df.schema["uf"] == pl.String and df.schema["seq"] == pl.Int64
    assert len(ordered_calls) == 1 and ordered_calls[0] is not None
    assert len(ordered_calls[0]) == 8  # one file per member, nothing else
    assert check_dataset(tmp_path / "lake" / "src" / "ds") == []


def test_ordem_nao_depende_da_ordem_dos_membros_na_lista(tmp_path: Path) -> None:
    members = _members(tmp_path)
    shuffled = members[:]
    random.Random(7).shuffle(shuffled)
    a = _read(
        _writer(tmp_path / "a")
        .write_group("g", members, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN])
        .output
    )
    b = _read(
        _writer(tmp_path / "b")
        .write_group("g", shuffled, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN])
        .output
    )
    assert a.equals(b)


def test_empates_seguem_a_chave_do_membro_e_a_ordem_da_fonte(
    tmp_path: Path, ordered_calls: list
) -> None:
    # ``sort_by=["uf"]`` empata os membros da mesma UF: a chave desempata e,
    # dentro do membro, a ordem é a da fonte.
    members = _members(tmp_path)
    df = _read(
        _writer(tmp_path / "lake")
        .write_group("g", members, partitions=PARTS, sort_by=["uf"])
        .output
    )
    assert ordered_calls[0] is not None
    assert df["uf"].to_list() == sorted(df["uf"].to_list())
    _assert_ordered(df, ["uf", ORIGIN_COLUMN])
    # Same bytes of rows when the call is repeated with the list reversed.
    again = _read(
        _writer(tmp_path / "lake2")
        .write_group("g", members[::-1], partitions=PARTS, sort_by=["uf"])
        .output
    )
    assert df.equals(again)


def test_sort_by_com_origem_antes_da_coluna_do_membro(tmp_path: Path) -> None:
    df = _read(
        _writer(tmp_path / "lake")
        .write_group(
            "g", _members(tmp_path), partitions=PARTS, sort_by=[ORIGIN_COLUMN, "uf"]
        )
        .output
    )
    _assert_ordered(df, [ORIGIN_COLUMN, "uf"])


def test_sort_by_de_coluna_de_dado_continua_com_order_by(
    tmp_path: Path, ordered_calls: list
) -> None:
    res = _writer(tmp_path / "lake").write_group(
        "g", _members(tmp_path, 4), partitions=PARTS, sort_by=["valor"]
    )
    assert ordered_calls == []
    values = _read(res.output)["valor"].to_list()
    assert values == sorted(values)


def test_sort_by_misto_continua_com_order_by(
    tmp_path: Path, ordered_calls: list
) -> None:
    res = _writer(tmp_path / "lake").write_group(
        "g", _members(tmp_path, 4), partitions=PARTS, sort_by=["uf", "valor"]
    )
    assert ordered_calls == []
    df = _read(res.output)
    assert df.select("uf", "valor").rows() == sorted(df.select("uf", "valor").rows())


def _same_rows(a: pl.DataFrame, b: pl.DataFrame) -> bool:
    cols = a.columns
    return (
        a.columns == b.columns
        and a.schema == b.schema
        and (a.sort(cols).equals(b.sort(cols)))
    )


def test_membro_novo_depois_dos_mantidos_le_o_arquivo_inteiro(
    tmp_path: Path, ordered_calls: list
) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake)
    members = _members(tmp_path)
    writer.write_group("g", members, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN])
    existing = list((lake / "src" / "ds").rglob("g.parquet"))
    ordered_calls.clear()
    # A member that sorts after all the others: the file is read as it is.
    res = writer.write_group(
        "g",
        [*members, _member(tmp_path, 8, "to", rows=9)],
        partitions=PARTS,
        sort_by=["uf", ORIGIN_COLUMN],
    )
    assert res.written == ["m08"] and len(res.kept) == 8
    assert ordered_calls == [[*existing, ordered_calls[0][-1]]]
    df = _read(res.output)
    _assert_ordered(df, ["uf", ORIGIN_COLUMN])
    assert df.filter(pl.col(ORIGIN_COLUMN) == "m08").height == 9
    # And one that sorts before all of them.
    res = writer.write_group(
        "g",
        [*members, _member(tmp_path, 8, "to", rows=9), _member(tmp_path, 9, "aa")],
        partitions=PARTS,
        sort_by=["uf", ORIGIN_COLUMN],
    )
    assert res.written == ["m09"]
    assert ordered_calls[-1] is not None and ordered_calls[-1][1:] == existing
    _assert_ordered(_read(res.output), ["uf", ORIGIN_COLUMN])
    assert check_dataset(lake / "src" / "ds") == []


def test_membros_mantidos_no_meio_ou_trocados_usam_o_order_by(
    tmp_path: Path, ordered_calls: list
) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake)
    writer.write_group(
        "g", _members(tmp_path), partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN]
    )
    # Dois membros mudam (conteúdo novo) e um membro novo entra no meio: o
    # arquivo existente não se lê inteiro, e o resultado é o mesmo de uma escrita
    # completa.
    members = _members(tmp_path)
    members[1] = _member(tmp_path, 1, "ac", version="v2", rows=40)
    members[6] = _member(tmp_path, 6, "ac", version="v2", rows=11)
    members.append(_member(tmp_path, 8, "df", rows=9))
    ordered_calls.clear()
    res = writer.write_group(
        "g", members, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN]
    )
    assert sorted(res.written) == ["m01", "m06", "m08"] and len(res.kept) == 6
    assert ordered_calls == [None]
    df = _read(res.output)
    _assert_ordered(df, ["uf", ORIGIN_COLUMN], stable=False)
    assert df.filter(pl.col(ORIGIN_COLUMN) == "m01").height == 40
    full = _read(
        _writer(tmp_path / "full")
        .write_group("g", members, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN])
        .output
    )
    assert _same_rows(df, full)
    assert check_dataset(lake / "src" / "ds") == []


def test_so_membros_mantidos_e_um_removido_pelo_prune(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake)
    members = _members(tmp_path)
    writer.write_group("g", members, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN])
    res = writer.write_group(
        "g", members[:-1], partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN]
    )
    assert res.status == "converted" and res.written == []
    _assert_ordered(_read(res.output), ["uf", ORIGIN_COLUMN], stable=False)


def test_mesmo_esquema_e_linhas_do_caminho_com_order_by(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ordered_calls: list
) -> None:
    """The new path writes the same rows and the same columns as the ORDER BY."""
    members = _members(tmp_path)
    # Members with different columns: ``schema`` declares them, the rest is null.
    members[2] = GroupMember(
        members[2].src,
        pl.DataFrame({"seq": [0, 1], "valor": ["a", "b"], "extra": [1.5, None]}),
        columns={"uf": "mg"},
    )
    schema = {"extra": "DOUBLE"}

    def run(name: str, *, first: list[GroupMember]):
        lake = tmp_path / name
        writer = _writer(lake)
        if first:
            writer.write_group(
                "g",
                first,
                partitions=PARTS,
                sort_by=["uf", ORIGIN_COLUMN],
                schema=schema,
            )
        return writer.write_group(
            "g",
            members,
            partitions=PARTS,
            sort_by=["uf", ORIGIN_COLUMN],
            schema=schema,
        ).output

    # All written at once, and the ones that sort last (``sp``) added later.
    late = [m for m in members if m.columns["uf"] == "sp"]
    early = [m for m in members if m.columns["uf"] != "sp"]
    new = [run("new-a", first=[]), run("new-b", first=early)]
    assert len(ordered_calls) == 3 and all(c is not None for c in ordered_calls)
    assert len(late) == 2
    monkeypatch.setattr(lake_mod, "_ordered_members", lambda *a, **k: None)
    old = run("old", first=[])
    b = _read(old)
    for path in new:
        a = _read(path)
        assert a.columns == b.columns and a.schema == b.schema
        assert _same_rows(a, b)
        # The order by the sort_by values is the same; inside a member, the source's.
        assert a.select("uf", ORIGIN_COLUMN).equals(b.select("uf", ORIGIN_COLUMN))
        _assert_ordered(a, ["uf", ORIGIN_COLUMN])


def test_write_member_ordena_sem_sort_e_vira_o_mesmo_arquivo(
    tmp_path: Path, ordered_calls: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    def run(name: str) -> Path:
        writer = _writer(tmp_path / name)
        order = [3, 0, 5, 1, 4, 2]
        for i in order:
            m = _member(tmp_path, i, UFS[i % len(UFS)])
            writer.write_member(
                m.data,
                m.src,
                group_key="g",
                partitions=PARTS,
                member_columns=m.columns,
            ).outputs[0]
        # Rewrite one member with new content: it takes its place again.
        m = _member(tmp_path, 1, "ba", version="v2", rows=25)
        return writer.write_member(
            m.data, m.src, group_key="g", partitions=PARTS, member_columns=m.columns
        ).outputs[0]

    new = run("new")
    assert any(c is not None for c in ordered_calls)  # at the ends
    assert any(c is None for c in ordered_calls)  # in the middle: the sort
    monkeypatch.setattr(lake_mod, "_ordered_members", lambda *a, **k: None)
    old = run("old")
    a, b = _read(new), _read(old)
    _assert_ordered(a, ["uf", ORIGIN_COLUMN], stable=False)
    assert a.columns == b.columns and a.schema == b.schema and _same_rows(a, b)
    assert a.select("uf", ORIGIN_COLUMN).equals(b.select("uf", ORIGIN_COLUMN))


def test_write_member_em_ordem_cresce_sem_sort(
    tmp_path: Path, ordered_calls: list
) -> None:
    """Members that arrive in order (as the converter's fallback writes them)."""
    writer = _writer(tmp_path / "lake")
    for i in (1, 3, 2, 5, 0):  # ac, ba, mg, rj, sp
        m = _member(tmp_path, i, UFS[i])
        out = writer.write_member(
            m.data, m.src, group_key="g", partitions=PARTS, member_columns=m.columns
        ).outputs[0]
    assert len(ordered_calls) == 5 and all(c is not None for c in ordered_calls)
    assert len(ordered_calls[-1]) == 2  # the file as it was, and the new member
    df = _read(out)
    _assert_ordered(df, ["uf", ORIGIN_COLUMN])
    assert df.height == sum(ROWS[i] for i in (1, 3, 2, 5, 0))
    # Rewriting one of them (it replaces its rows) sorts, and keeps the others.
    m = _member(tmp_path, 3, "ba", version="v2", rows=17)
    out = writer.write_member(
        m.data, m.src, group_key="g", partitions=PARTS, member_columns=m.columns
    ).outputs[0]
    assert ordered_calls[-1] is None
    df = _read(out)
    _assert_ordered(df, ["uf", ORIGIN_COLUMN], stable=False)
    assert df.filter(pl.col(ORIGIN_COLUMN) == "m03").height == 17


def test_write_member_com_arquivo_que_nao_fecha_as_linhas_usa_order_by(
    tmp_path: Path, ordered_calls: list
) -> None:
    writer = _writer(tmp_path / "lake")
    for i in (0, 1, 2):
        m = _member(tmp_path, i, UFS[i])
        out = writer.write_member(
            m.data, m.src, group_key="g", partitions=PARTS, member_columns=m.columns
        ).outputs[0]
    ordered_calls.clear()
    # A row the footer does not account for: the sort path keeps it.
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pq.read_table(out)
    extra = table.slice(0, 1)
    meta = table.schema.metadata
    pq.write_table(pa.concat_tables([table, extra]).replace_schema_metadata(meta), out)
    m = _member(tmp_path, 3, "ba")
    done = writer.write_member(
        m.data, m.src, group_key="g", partitions=PARTS, member_columns=m.columns
    ).outputs[0]
    assert ordered_calls == []
    assert (
        _read(done).height
        == table.num_rows
        + 1
        + _read(done).filter(pl.col(ORIGIN_COLUMN) == "m03").height
    )


def test_memoria_limitada_com_periodo_grande(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A period far larger than the DuckDB limit is written in order, in the limit."""
    monkeypatch.setenv("QUANTILICA_DUCKDB_MEMORY", "128MB")
    monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "2")
    monkeypatch.setenv("QUANTILICA_LAKE_SCRATCH", str(tmp_path / "scratch"))
    rng = random.Random(1)
    n, width, rows = 8, 12, 60_000

    def frame(i: int, version: str) -> pl.DataFrame:
        base = {
            f"c{c:02d}": [f"{version}{i}-{c}-{rng.getrandbits(48):012x}" * 2] * 1000
            for c in range(width)
        }
        # 1,000 distinct rows repeated: incompressible enough, cheap to build.
        return (
            pl.DataFrame(base)
            .select([pl.col(c).repeat_by(rows // 1000).explode() for c in base])
            .with_columns(seq=pl.int_range(rows))
        )

    def members(version: str, changed: set[int]) -> list[GroupMember]:
        out = []
        for i in range(n):
            v = version if i in changed else "a"
            out.append(
                GroupMember(
                    _raw(tmp_path, f"m{i:02d}@20260101.csv", f"{i}-{v}"),
                    (lambda i=i, v=v: frame(i, v)),
                    columns={"uf": UFS[i % len(UFS)]},
                )
            )
        return out

    writer = _writer(tmp_path / "lake")
    res = writer.write_group(
        "g", members("a", set(range(n))), partitions=PARTS, sort_by=["uf", "_origem"]
    )
    assert res.rows == n * rows
    _assert_ordered(_read(res.output).select("uf", "_origem", "seq"), ["uf", "_origem"])
    # One more member, after the others: the file is read as it is, and the
    # written one is still in the limit and in order.
    extra = GroupMember(
        _raw(tmp_path, "m99@20260101.csv", "99"),
        frame(99, "a"),
        columns={"uf": "to"},
    )
    res = writer.write_group(
        "g", [*members("a", set()), extra], partitions=PARTS, sort_by=["uf", "_origem"]
    )
    assert res.written == ["m99"] and len(res.kept) == n
    out = _read(res.output).select("uf", "_origem", "seq")
    _assert_ordered(out, ["uf", "_origem"])
    assert out.height == (n + 1) * rows


def test_ordem_que_o_duckdb_nao_manteve_e_refeita_com_order_by(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    monkeypatch.setattr(lake_mod, "_origin_runs_match", lambda *a, **k: False)
    writer = _writer(tmp_path / "lake")
    with caplog.at_level("WARNING", logger="quantilica.analytics.lake"):
        res = writer.write_group(
            "g", _members(tmp_path), partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN]
        )
    assert "came out of order" in caplog.text
    _assert_ordered(_read(res.output), ["uf", ORIGIN_COLUMN], stable=False)
    assert check_dataset(tmp_path / "lake" / "src" / "ds") == []


def test_origin_runs_match_confere_a_ordem_e_as_linhas(tmp_path: Path) -> None:
    path = tmp_path / "f.parquet"
    keys = ["a"] * 1_100_000 + ["b"] * 3 + ["c"] * 1_050_000
    pl.DataFrame({ORIGIN_COLUMN: keys}).write_parquet(path, row_group_size=300_000)
    good = [("a", 1_100_000), ("b", 3), ("c", 1_050_000)]
    assert lake_mod._origin_runs_match(path, good)
    assert not lake_mod._origin_runs_match(path, [good[1], good[0], good[2]])
    assert not lake_mod._origin_runs_match(path, good[:2])
    assert not lake_mod._origin_runs_match(path, [*good, ("d", 1)])
    assert not lake_mod._origin_runs_match(path, [("a", 1_100_001), *good[1:]])
    # A member split in two runs is not in order.
    split = tmp_path / "s.parquet"
    pl.DataFrame({ORIGIN_COLUMN: ["a", "b", "a"]}).write_parquet(split)
    assert not lake_mod._origin_runs_match(split, [("a", 2), ("b", 1)])
    assert lake_mod._origin_runs_match(split, [("a", 1), ("b", 1), ("a", 1)])


def _nullable(path: Path) -> dict[str, bool]:
    return {f.name: f.nullable for f in pq.read_schema(path)}


def test_write_member_volta_ao_order_by_se_a_ordem_nao_vier(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    writer = _writer(tmp_path / "lake")
    for i in (1, 3):
        m = _member(tmp_path, i, UFS[i])
        writer.write_member(
            m.data, m.src, group_key="g", partitions=PARTS, member_columns=m.columns
        )
    monkeypatch.setattr(lake_mod, "_origin_runs_match", lambda *a, **k: False)
    m = _member(tmp_path, 2, UFS[2])
    with caplog.at_level("WARNING", logger="quantilica.analytics.lake"):
        out = writer.write_member(
            m.data, m.src, group_key="g", partitions=PARTS, member_columns=m.columns
        ).outputs[0]
    assert "came out of order" in caplog.text
    df = _read(out)
    _assert_ordered(df, ["uf", ORIGIN_COLUMN], stable=False)
    assert df.height == sum(ROWS[i] for i in (1, 2, 3))


@pytest.mark.parametrize("threads", ["1", "4"])
def test_ordem_com_varias_threads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, threads: str
) -> None:
    monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", threads)
    writer = _writer(tmp_path / "lake")
    members = _members(tmp_path)
    early = [m for m in members if m.columns["uf"] != "sp"]
    writer.write_group("g", early, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN])
    res = writer.write_group(
        "g", members, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN]
    )
    _assert_ordered(_read(res.output), ["uf", ORIGIN_COLUMN])
    other = _writer(tmp_path / "member")
    for i in (1, 3, 2, 5, 0):
        m = _member(tmp_path, i, UFS[i])
        out = other.write_member(
            m.data, m.src, group_key="g", partitions=PARTS, member_columns=m.columns
        ).outputs[0]
    _assert_ordered(_read(out), ["uf", ORIGIN_COLUMN])


def test_chaves_com_acento_e_maiuscula_ordenam_como_o_order_by(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ufs = ["São Paulo", "sao paulo", "Ácre", "acre", "AC", "ac", "Zé", "zé", "é", "e"]

    def members() -> list[GroupMember]:
        return [
            _member(tmp_path, i, uf, rows=5 + i, version=f"k{uf}")
            for i, uf in enumerate(ufs)
        ]

    def run(name: str) -> pl.DataFrame:
        writer = _writer(tmp_path / name)
        res = writer.write_group(
            "g", members(), partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN]
        )
        return _read(res.output)

    new = run("new")
    monkeypatch.setattr(lake_mod, "_ordered_members", lambda *a, **k: None)
    old = run("old")
    assert new.select("uf", ORIGIN_COLUMN).equals(old.select("uf", ORIGIN_COLUMN))
    assert _same_rows(new, old)
    assert new["uf"].unique(maintain_order=True).to_list() == sorted(ufs)


def test_colunas_sem_nulos_saem_required_e_com_nulos_optional(
    tmp_path: Path,
) -> None:
    def frame(i: int, with_null: bool) -> pl.DataFrame:
        return pl.DataFrame(
            {
                "a": [1, 2, 3],
                "b": ["x", None, "z"] if with_null else ["x", "y", "z"],
                "c": [1.5, 2.5, 3.5],
            }
        )

    def grouped(name: str, null_in: int | None) -> Path:
        members = [
            GroupMember(
                _raw(tmp_path, f"n{i}@20260101.csv", f"{name}{i}"),
                frame(i, i == null_in),
                columns={"uf": UFS[i]},
            )
            for i in range(3)
        ]
        return (
            _writer(tmp_path / name)
            .write_group("g", members, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN])
            .output
        )

    clean = _nullable(grouped("clean", None))
    assert not any(clean.values())  # REQUIRED
    dirty = _nullable(grouped("dirty", 1))
    assert dirty["b"] and not dirty["a"] and not dirty["c"]  # only ``b`` has nulls

    writer = _writer(tmp_path / "member")
    for i in range(3):
        src = _raw(tmp_path, f"w{i}@20260101.csv", f"w{i}")
        out = writer.write_member(
            frame(i, i == 1),
            src,
            group_key="g",
            partitions=PARTS,
            member_columns={"uf": ("ac", "ba", "mg")[i]},
        ).outputs[0]
    got = _nullable(out)
    assert got["b"] and not got["a"] and not got["c"]


def test_troca_de_membro_sob_limite_de_memoria_usa_order_by(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ordered_calls: list
) -> None:
    """A member that replaces another (with others in the file) is sorted.

    This is the case the ordered write does not cover: it stays as it was, in
    the memory a sort takes, and can exceed a tight limit on a large file.
    """
    monkeypatch.setenv("QUANTILICA_DUCKDB_MEMORY", "256MB")
    monkeypatch.setenv("QUANTILICA_DUCKDB_THREADS", "2")
    monkeypatch.setenv("QUANTILICA_LAKE_SCRATCH", str(tmp_path / "scratch"))
    writer = _writer(tmp_path / "lake")
    members = _members(tmp_path)
    writer.write_group("g", members, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN])
    ordered_calls.clear()
    members[1] = _member(tmp_path, 1, "ac", version="v2", rows=40)
    res = writer.write_group(
        "g", members, partitions=PARTS, sort_by=["uf", ORIGIN_COLUMN]
    )
    assert res.written == ["m01"] and ordered_calls == [None]
    _assert_ordered(_read(res.output), ["uf", ORIGIN_COLUMN], stable=False)
    ordered_calls.clear()
    m = _member(tmp_path, 3, "ba", version="v2", rows=17)
    out = writer.write_member(
        m.data, m.src, group_key="g", partitions=PARTS, member_columns=m.columns
    ).outputs[0]
    assert ordered_calls == [None]
    assert _read(out).filter(pl.col(ORIGIN_COLUMN) == "m03").height == 17
