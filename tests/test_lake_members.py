"""Grouped files: one Parquet per partition with the rows of several raw files."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics.lake import (
    META_MEMBERS,
    ORIGIN_COLUMN,
    LakeError,
    LakeWriter,
    _materialize,
    check_dataset,
    compact_members,
    scan_dataset,
)


def _raw(tmp_path: Path, name: str, content: str) -> Path:
    path = tmp_path / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def _writer(lake: Path, keys: list[str]) -> LakeWriter:
    return LakeWriter(
        lake / "datasus" / "sih-rd",
        DatasetDescriptor(
            source_id="datasus",
            dataset_id="sih-rd",
            alias="sih-rd",
            partition_keys=keys,
            partition_types={k: "varchar" for k in keys},
        ),
    )


def _members(path: Path) -> dict:
    raw = pq.ParquetFile(path).metadata.metadata
    return json.loads(raw[META_MEMBERS.encode()])


def test_write_member_junta_as_ufs_num_arquivo(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake, ["ano", "mes"])
    parts = {"ano": "2020", "mes": "01"}
    sp = _raw(tmp_path, "sih-rd_202001-sp@20200301.dbc", "sp")
    ac = _raw(tmp_path, "sih-rd_202001-ac@20200301.dbc", "ac")
    for src, uf, rows in ((sp, "sp", 3), (ac, "ac", 2)):
        res = writer.write_member(
            pl.DataFrame({"valor": list(range(rows))}),
            src,
            group_key="sih-rd_202001",
            partitions=parts,
            member_columns={"uf": uf},
        )
        assert res.status == "converted"

    dataset = lake / "datasus" / "sih-rd"
    files = list(dataset.rglob("*.parquet"))
    assert [f.relative_to(dataset).as_posix() for f in files] == [
        "ano=2020/mes=01/sih-rd_202001.parquet"
    ]
    df = scan_dataset(dataset).collect()
    assert df["uf"].to_list() == ["ac"] * 2 + ["sp"] * 3  # ordenado por uf
    assert set(df[ORIGIN_COLUMN]) == {
        "sih-rd_202001-sp",
        "sih-rd_202001-ac",
    }  # sem a data
    members = _members(files[0])
    assert members["sih-rd_202001-sp"]["rows"] == 3
    assert members["sih-rd_202001-ac"]["uf"] == "ac"
    assert check_dataset(dataset) == []

    # Mesmo sha256: pula sem ler.
    assert writer.is_current_member(sp, group_key="sih-rd_202001", partitions=parts)
    again = writer.write_member(
        pl.DataFrame({"valor": [9]}),
        sp,
        group_key="sih-rd_202001",
        partitions=parts,
        member_columns={"uf": "sp"},
    )
    assert again.status == "skipped"

    # Nova versão de SP troca só as linhas de SP.
    sp2 = _raw(tmp_path, "sih-rd_202001-sp@20200401.dbc", "sp v2")
    assert not writer.is_current_member(
        sp2, group_key="sih-rd_202001", partitions=parts
    )
    writer.write_member(
        pl.DataFrame({"valor": [7]}),
        sp2,
        group_key="sih-rd_202001",
        partitions=parts,
        member_columns={"uf": "sp"},
    )
    df = scan_dataset(dataset).collect()
    assert df.filter(pl.col("uf") == "sp")["valor"].to_list() == [7]
    assert df.filter(pl.col("uf") == "ac").height == 2
    members = _members(files[0])
    assert members["sih-rd_202001-sp"]["origin_file"] == sp2.name


def test_write_member_recusa_arquivo_que_nao_e_do_grupo(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    plain = _writer(lake, ["ano"])
    src = _raw(tmp_path, "sih-rd_2020@20200301.dbc", "x")
    plain.write_polars(
        pl.DataFrame({"valor": [1]}),
        src,
        partitions={"ano": "2020"},
        file_key_name="sih-rd_2020",
    )
    other = _raw(tmp_path, "sih-rd_2020-sp@20200301.dbc", "y")
    with pytest.raises(LakeError, match="not the grouped file"):
        plain.write_member(
            pl.DataFrame({"valor": [2]}),
            other,
            group_key="sih-rd_2020",
            partitions={"ano": "2020"},
            member_columns={"uf": "sp"},
        )


def test_compact_members_migra_o_layout_por_uf(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    writer = _writer(lake, ["uf", "ano", "mes"])
    expected = 0
    for uf, mes, rows in (("sp", "01", 3), ("ac", "01", 2), ("sp", "02", 4)):
        src = _raw(tmp_path, f"sih-rd_2020{mes}-{uf}@20200301.dbc", uf + mes)
        writer.write_polars(
            pl.DataFrame({"valor": list(range(rows))}),
            src,
            partitions={"uf": uf, "ano": "2020", "mes": mes},
            file_key_name=src.name,  # como as chaves antigas, com a data
        )
        expected += rows
    dataset = lake / "datasus" / "sih-rd"
    before = scan_dataset(dataset).collect()
    # Versão anterior do AC que ficou no lake ao lado da atual: é descartada.
    old = _raw(tmp_path, "sih-rd_202001-ac@20200201.dbc", "ac antigo")
    writer.write_polars(
        pl.DataFrame({"valor": [100, 101, 102, 103]}),
        old,
        partitions={"uf": "ac", "ano": "2020", "mes": "01"},
        file_key_name=old.name,
    )

    with pytest.warns(DeprecationWarning, match="compact_members"):
        counts = compact_members(dataset, workers=2)
    assert counts == {"groups": 2, "files": 4}
    assert sorted(
        f.relative_to(dataset).as_posix() for f in dataset.rglob("*.parquet")
    ) == [
        "ano=2020/mes=01/sih-rd_202001.parquet",
        "ano=2020/mes=02/sih-rd_202002.parquet",
    ]
    assert not list(dataset.glob("uf=*"))
    assert DatasetDescriptor.load(dataset).partition_keys == ["ano", "mes"]
    assert check_dataset(dataset) == []

    after = scan_dataset(dataset).collect()
    assert after.height == expected
    jan = after.filter(pl.col("mes") == "01")
    assert jan["uf"].to_list() == sorted(jan["uf"].to_list())  # ordenado sem ORDER BY
    cols = ["uf", "ano", "mes", "valor"]
    assert after.select(cols).sort(cols).equals(before.select(cols).sort(cols))
    members = _members(dataset / "ano=2020" / "mes=01" / "sih-rd_202001.parquet")
    assert members["sih-rd_202001-ac"]["rows"] == 2
    assert members["sih-rd_202001-sp"]["origin_sha256"]

    # Depois da migração, o mesmo bruto é reconhecido como membro atual.
    grouped = _writer(lake, ["ano", "mes"])
    src = tmp_path / "raw" / "sih-rd_202001-sp@20200301.dbc"
    assert grouped.is_current_member(
        src, group_key="sih-rd_202001", partitions={"ano": "2020", "mes": "01"}
    )
    with pytest.warns(DeprecationWarning, match="compact_members"):
        assert compact_members(dataset) == {"groups": 0, "files": 0}


def test_compact_members_preserva_a_revisao_do_conversor(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    old_layout = LakeWriter(
        lake / "datasus" / "sih-rd",
        DatasetDescriptor(
            source_id="datasus",
            dataset_id="sih-rd",
            alias="sih-rd",
            partition_keys=["uf", "ano", "mes"],
            partition_types={"uf": "varchar", "ano": "varchar", "mes": "varchar"},
        ),
        converter_revision=3,
    )
    for uf in ("sp", "ac"):
        src = _raw(tmp_path, f"sih-rd_202001-{uf}@20200301.dbc", uf)
        old_layout.write_polars(
            pl.DataFrame({"valor": [1, 2]}),
            src,
            partitions={"uf": uf, "ano": "2020", "mes": "01"},
        )
    dataset = lake / "datasus" / "sih-rd"
    with pytest.warns(DeprecationWarning, match="compact_members"):
        compact_members(dataset)

    path = dataset / "ano=2020" / "mes=01" / "sih-rd_202001.parquet"
    members = _members(path)
    assert {m["converter_revision"] for m in members.values()} == {3}

    # a revisão sobrevive: o membro segue atual para quem exige a revisão 3
    grouped = LakeWriter(
        dataset,
        DatasetDescriptor.load(dataset),
        converter_revision=3,
        if_converter_older=True,
    )
    src = tmp_path / "raw" / "sih-rd_202001-sp@20200301.dbc"
    assert grouped.is_current_member(
        src, group_key="sih-rd_202001", partitions={"ano": "2020", "mes": "01"}
    )
    newer = LakeWriter(
        dataset,
        DatasetDescriptor.load(dataset),
        converter_revision=4,
        if_converter_older=True,
    )
    assert not newer.is_current_member(
        src, group_key="sih-rd_202001", partitions={"ano": "2020", "mes": "01"}
    )


def test_esquema_que_muda_entre_periodos(tmp_path: Path) -> None:
    # Coluna nova a partir de 2021 e tipo que muda: Polars lê como o DuckDB.
    lake = tmp_path / "lake"
    writer = _writer(lake, ["ano"])
    old = _raw(tmp_path, "sih-rd_2020-sp@20210101.dbc", "a")
    new = _raw(tmp_path, "sih-rd_2021-sp@20220101.dbc", "b")
    writer.write_member(
        pl.DataFrame({"valor": [1, 2], "codigo": [10, 11]}),
        old,
        group_key="sih-rd_2020",
        partitions={"ano": "2020"},
        member_columns={"uf": "sp"},
    )
    writer.write_member(
        pl.DataFrame({"valor": [3], "codigo": ["A1"], "nat_jur": ["2062"]}),
        new,
        group_key="sih-rd_2021",
        partitions={"ano": "2021"},
        member_columns={"uf": "sp"},
    )
    dataset = lake / "datasus" / "sih-rd"
    assert check_dataset(dataset) == []
    df = scan_dataset(dataset).collect().sort("valor")
    assert df["valor"].to_list() == [1, 2, 3]
    assert df["nat_jur"].to_list() == [None, None, "2062"]
    assert df["codigo"].to_list() == ["10", "11", "A1"]
    assert df["ano"].to_list() == ["2020", "2020", "2021"]


def test_check_dataset_conta_por_particao_acima_do_limite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import quantilica.analytics.lake as lake_mod

    lake = tmp_path / "lake"
    writer = _writer(lake, ["ano"])
    for ano, rows in (("2020", 3), ("2021", 2)):
        src = _raw(tmp_path, f"sih-rd_{ano}-sp@20220101.dbc", ano)
        writer.write_member(
            pl.DataFrame({"valor": list(range(rows))}),
            src,
            group_key=f"sih-rd_{ano}",
            partitions={"ano": ano},
            member_columns={"uf": "sp"},
        )
    monkeypatch.setattr(
        lake_mod, "_POLARS_MAX_COUNT", 4
    )  # força o caminho por partição
    assert check_dataset(lake / "datasus" / "sih-rd") == []


def _seven_zip_two_folders(tmp_path: Path) -> Path:
    fonte = tmp_path / "fonte"
    for pasta in ("a", "b"):
        (fonte / pasta).mkdir(parents=True)
        (fonte / pasta / "dados.csv").write_text(f"x\nfrom_{pasta}\n")
    archive = tmp_path / "pacote.7z"
    subprocess.run(
        ["7z", "a", "-bd", str(archive), "a", "b"],
        cwd=fonte,
        check=True,
        capture_output=True,
    )
    return archive


@pytest.mark.skipif(shutil.which("7z") is None, reason="7z not installed")
def test_materialize_7z_nome_repetido_em_pastas_nao_se_sobrescreve(
    tmp_path: Path,
) -> None:
    files = _materialize(_seven_zip_two_folders(tmp_path), tmp_path / "tmp")

    assert {p.parent.name: p.read_text() for p in files} == {
        "a": "x\nfrom_a\n",
        "b": "x\nfrom_b\n",
    }


@pytest.mark.skipif(shutil.which("7z") is None, reason="7z not installed")
def test_materialize_7z_members_casa_o_caminho_e_o_nome_base(tmp_path: Path) -> None:
    archive = _seven_zip_two_folders(tmp_path)

    [by_path] = _materialize(archive, tmp_path / "t1", "b/dados.csv")
    assert by_path.read_text() == "x\nfrom_b\n"
    both = _materialize(archive, tmp_path / "t2", "dados.csv")
    assert [p.read_text() for p in both] == ["x\nfrom_a\n", "x\nfrom_b\n"]


@pytest.mark.skipif(shutil.which("7z") is None, reason="7z not installed")
def test_materialize_7z_arquivo_unico_na_raiz(tmp_path: Path) -> None:
    fonte = tmp_path / "fonte"
    fonte.mkdir()
    (fonte / "dados.csv").write_text("x\n1\n")
    archive = tmp_path / "pacote.7z"
    subprocess.run(
        ["7z", "a", "-bd", str(archive), "dados.csv"],
        cwd=fonte,
        check=True,
        capture_output=True,
    )

    [path] = _materialize(archive, tmp_path / "tmp")

    assert path == tmp_path / "tmp" / "dados.csv"
    assert path.read_text() == "x\n1\n"
