"""Cabeçalhos da fonte que só diferem na pontuação (``Q67`` e ``Q6_7``)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import LakeWriter
from quantilica.analytics.schema import ContratoInvalido, DataContract

CONTRATO = """
[dataset]
id = "t"
contract_version = 1

[[coluna]]
nome = "item_a"
nome_na_fonte = ["Q67"]
tipo = "string"

[[coluna]]
nome = "item_b"
nome_na_fonte = ["Q6_7"]
tipo = "string"

[[coluna]]
nome = "item_c"
nome_na_fonte = ["Q11"]
tipo = "string"

[[coluna]]
nome = "item_d"
nome_na_fonte = ["Q1_1"]
tipo = "int32"
"""


def _contrato() -> DataContract:
    return DataContract.from_toml(CONTRATO)


def _por_coluna(m: lake_tipos.Match) -> dict[str, str | None]:
    return {f.name: src for src, f in m.pairs}


# --- casamento ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "cab",
    [["Q67", "Q6_7", "Q11", "Q1_1"], ["Q1_1", "Q11", "Q6_7", "Q67"]],
)
def test_os_dois_cabecalhos_no_mesmo_arquivo_casam_cada_um_com_o_seu(cab) -> None:
    m = lake_tipos.match_columns(_contrato(), cab)
    assert _por_coluna(m) == {
        "item_a": "Q67",
        "item_b": "Q6_7",
        "item_c": "Q11",
        "item_d": "Q1_1",
    }
    assert m.missing == [] and m.extras == []


def test_so_um_dos_dois_presente_casa_com_a_coluna_certa() -> None:
    m = lake_tipos.match_columns(_contrato(), ["Q6_7", "Q11"])
    assert _por_coluna(m)["item_b"] == "Q6_7" and _por_coluna(m)["item_a"] is None
    assert set(m.missing) == {"item_a", "item_d"}
    m = lake_tipos.match_columns(_contrato(), ["Q67", "Q1_1"])
    assert _por_coluna(m)["item_a"] == "Q67" and _por_coluna(m)["item_b"] is None


def test_o_nome_exato_vence_o_dobrado_e_depois_so_a_caixa() -> None:
    m = lake_tipos.match_columns(_contrato(), ["q6_7", "q67"])
    assert _por_coluna(m)["item_b"] == "q6_7" and _por_coluna(m)["item_a"] == "q67"
    m = lake_tipos.match_columns(_contrato(), ["Q6_7"])
    assert _por_coluna(m)["item_b"] == "Q6_7"


def test_cabecalho_que_so_casa_pelo_dobrado_com_duas_candidatas_e_erro() -> None:
    with pytest.raises(lake_tipos.TiposError) as err:
        lake_tipos.match_columns(_contrato(), ["Q-6-7"])
    msg = str(err.value)
    assert "'Q-6-7'" in msg and "'item_a'" in msg and "'item_b'" in msg
    assert "'Q67'" in msg and "'Q6_7'" in msg and "nome exato" in msg


def test_dobrado_com_uma_unica_candidata_continua_casando() -> None:
    uma = DataContract.from_toml(
        '[dataset]\nid = "t"\n[[coluna]]\nnome = "item_a"\n'
        'nome_na_fonte = ["Q67"]\ntipo = "string"\n'
    )
    m = lake_tipos.match_columns(uma, ["Q_6_7"])
    assert _por_coluna(m) == {"item_a": "Q_6_7"}
    # a coluna que declara os dois nomes continua sendo uma só: os dois cabeçalhos
    # no mesmo arquivo seguem sendo erro
    ambos = DataContract.from_toml(
        '[dataset]\nid = "t"\n[[coluna]]\nnome = "item_a"\n'
        'nome_na_fonte = ["Q67", "Q6_7"]\ntipo = "string"\n'
    )
    assert _por_coluna(lake_tipos.match_columns(ambos, ["Q6_7"])) == {"item_a": "Q6_7"}
    with pytest.raises(lake_tipos.TiposError, match="mesma coluna 'item_a'"):
        lake_tipos.match_columns(ambos, ["Q67", "Q6_7"])


def test_sinonimo_declarado_ainda_vence_o_nome_de_outra_coluna() -> None:
    c = DataContract.from_toml(
        '[dataset]\nid = "t"\n[[coluna]]\nnome = "q67"\ntipo = "string"\n'
        '[[coluna]]\nnome = "item_a"\nnome_na_fonte = ["Q6_7"]\ntipo = "string"\n'
    )
    assert _por_coluna(lake_tipos.match_columns(c, ["q67"])) == {
        "q67": None,
        "item_a": "q67",
    }


# --- definição ----------------------------------------------------------------------


def test_contrato_com_sinonimos_so_de_pontuacao_diferente_vale() -> None:
    c = _contrato()
    again = DataContract.from_toml(c.to_toml())
    assert again.sha256() == c.sha256()


@pytest.mark.parametrize(
    "outro",
    ['"Q67"', '"q67"'],
    ids=["identico", "so_caixa"],
)
def test_mesmo_nome_ou_so_a_caixa_continua_em_conflito(outro: str) -> None:
    with pytest.raises(ContratoInvalido, match="também casa com a coluna 'a'"):
        DataContract.from_toml(
            '[dataset]\nid = "t"\n[[coluna]]\nnome = "a"\n'
            'nome_na_fonte = ["Q67"]\ntipo = "string"\n'
            f'[[coluna]]\nnome = "b"\nnome_na_fonte = [{outro}]\ntipo = "string"\n'
        )


def test_nomes_proprios_que_so_diferem_na_pontuacao_continuam_em_conflito() -> None:
    with pytest.raises(ContratoInvalido, match="também casa"):
        DataContract.from_toml(
            '[dataset]\nid = "t"\n[[coluna]]\nnome = "q67"\ntipo = "string"\n'
            '[[coluna]]\nnome = "q6_7"\ntipo = "string"\n'
        )


# --- escrita nos dois motores ---------------------------------------------------------

PARTS = {"ano": "2024"}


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


def _csv(tmp_path: Path, name: str, text: str) -> Path:
    path = tmp_path / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


CSV_DOIS = "Q67;Q6_7;Q11;Q1_1\nA;B;C;1\nD;E;F;2\n"
ESPERADO_DOIS = [
    {"item_a": "A", "item_b": "B", "item_c": "C", "item_d": 1},
    {"item_a": "D", "item_b": "E", "item_c": "F", "item_d": 2},
]


def test_conform_polars_com_os_dois_cabecalhos() -> None:
    frame = pl.DataFrame(
        {"Q67": ["A", "D"], "Q6_7": ["B", "E"], "Q11": ["C", "F"], "Q1_1": ["1", "2"]}
    )
    out = lake_tipos.conform_polars(frame, _contrato())
    assert out.data.to_dicts() == ESPERADO_DOIS
    assert out.missing == []


def test_conform_polars_so_um_dos_dois() -> None:
    frame = pl.DataFrame({"Q6_7": ["B"], "Q11": ["C"], "Q1_1": ["1"]})
    out = lake_tipos.conform_polars(frame, _contrato())
    assert out.data.to_dicts() == [{"item_b": "B", "item_c": "C", "item_d": 1}]
    assert out.missing == ["item_a"]


def test_conform_polars_ambiguo_e_erro() -> None:
    frame = pl.DataFrame({"Q-67": ["A"]})
    with pytest.raises(lake_tipos.TiposError, match="mais de uma coluna"):
        lake_tipos.conform_polars(frame, _contrato())


def test_write_duckdb_e_polars_com_os_dois_cabecalhos(tmp_path: Path) -> None:
    contrato = _contrato()
    raw = _csv(tmp_path, "a.csv", CSV_DOIS)
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contrato)
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    p = _writer(tmp_path / "l2").write_polars(
        frame, raw, partitions=PARTS, contract=contrato
    )
    td = pq.read_table(d.outputs[0])
    tp = pq.read_table(p.outputs[0])
    if "ano" in td.column_names:
        td = td.drop_columns(["ano"])
    if "ano" in tp.column_names:
        tp = tp.drop_columns(["ano"])
    assert td.to_pylist() == tp.to_pylist() == ESPERADO_DOIS
    assert td.schema == tp.schema


def test_write_duckdb_e_polars_com_so_um_dos_dois(tmp_path: Path) -> None:
    contrato = _contrato()
    raw = _csv(tmp_path, "b.csv", "Q6_7;Q11;Q1_1\nB;C;1\n")
    d = _writer(tmp_path / "l1").write_duckdb(raw, partitions=PARTS, contract=contrato)
    frame = pl.read_csv(raw, separator=";", infer_schema=False)
    p = _writer(tmp_path / "l2").write_polars(
        frame, raw, partitions=PARTS, contract=contrato
    )
    td = pq.read_table(d.outputs[0])
    tp = pq.read_table(p.outputs[0])
    if "ano" in td.column_names:
        td = td.drop_columns(["ano"])
    if "ano" in tp.column_names:
        tp = tp.drop_columns(["ano"])
    esperado = [{"item_b": "B", "item_c": "C", "item_d": 1}]
    assert td.to_pylist() == tp.to_pylist() == esperado
