"""Unit tests for DatasetSpec, SpecLakeConverter, and convert_with_specs."""

from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from quantilica.analytics.lake import (
    DatasetSpec,
    SpecLakeConverter,
    check_dataset,
    convert_with_specs,
    detect_encoding,
)


def test_detect_encoding(tmp_path: Path):
    utf8_file = tmp_path / "utf8.txt"
    utf8_file.write_text("olá mundo", encoding="utf-8")
    assert detect_encoding(utf8_file) == "utf-8"

    utf8_bom = tmp_path / "utf8_bom.txt"
    utf8_bom.write_bytes(b"\xef\xbb\xbfhello world")
    assert detect_encoding(utf8_bom) == "utf-8-sig"

    cp1252_file = tmp_path / "cp1252.txt"
    cp1252_file.write_bytes(b"\xe7\xe3\xf5\xe9")  # çãõé in cp1252 (invalid utf-8)
    assert detect_encoding(cp1252_file) == "cp1252"


def test_convert_with_specs_duckdb_and_parquet(tmp_path: Path):
    raw_dir = tmp_path / "raw"
    lake_dir = tmp_path / "lake"
    raw_dir.mkdir(parents=True)

    # Dataset 1: vendas (CSV with preamble and decimal comma)
    vendas_dir = raw_dir / "vendas"
    vendas_dir.mkdir()
    vendas_file = vendas_dir / "vendas_2024@20261025.csv"
    vendas_file.write_text(
        "#PREAMBULO linha 1\n"
        "#PREAMBULO linha 2\n"
        "#DATA;PRODUTO;VALOR\n"
        "2024-01-01;ItemA;10,50\n"
        "2024-01-02;ItemB;20,00\n",
        encoding="utf-8",
    )

    specs = {
        "vendas": DatasetSpec(
            dataset_id="vendas",
            partition_keys=("ano",),
            partitions_from=lambda p: {"ano": 2024},
            reader="duckdb",
            separator=";",
            skip_until="#DATA",
            decimal_comma=True,
            rename={"#data": "data"},
            required=("data", "produto", "valor"),
        )
    }

    converter = SpecLakeConverter("demo", specs, version="1.0.0")
    assert converter.datasets() == ["vendas"]

    res = converter.convert(raw_dir, lake_dir)
    assert res.converted == 1
    assert res.skipped == 0
    assert not res.errors

    # Verify output in lake
    ds_dir = lake_dir / "demo" / "vendas"
    assert ds_dir.is_dir()
    parquet_path = ds_dir / "ano=2024" / "vendas_2024.parquet"
    assert parquet_path.is_file()

    table = pq.read_table(parquet_path)
    assert table.num_rows == 2
    assert "data" in table.column_names
    assert "produto" in table.column_names
    assert "valor" in table.column_names

    # Check lake conformance
    errors = check_dataset(ds_dir)
    assert not errors

    # Run again without force -> should be skipped
    res_second = converter.convert(raw_dir, lake_dir)
    assert res_second.converted == 0
    assert res_second.skipped == 1
    assert not res_second.errors

    # Run with force -> should reconvert
    res_force = converter.convert(raw_dir, lake_dir, force=True)
    assert res_force.converted == 1
    assert res_force.skipped == 0
    assert not res_force.errors


def test_convert_with_specs_polars_and_filter(tmp_path: Path):
    raw_dir = tmp_path / "raw"
    lake_dir = tmp_path / "lake"
    raw_dir.mkdir(parents=True)

    csv_file = raw_dir / "clientes" / "clientes_2023@20261020.csv"
    csv_file.parent.mkdir()
    csv_file.write_text("codigo;nome\n101;Empresa X\n102;Empresa Y\n", encoding="utf-8")

    specs = {
        "clientes": DatasetSpec(
            dataset_id="clientes",
            partition_keys=("ano",),
            partitions_from=lambda p: {"ano": 2023},
            reader="polars",
            separator=";",
            required=("codigo", "nome"),
        ),
        "outros": DatasetSpec(
            dataset_id="outros",
            partition_keys=("ano",),
            partitions_from=lambda p: {"ano": 2023},
        ),
    }

    # Unknown dataset requested
    res_unknown = convert_with_specs(
        "demo", specs, raw_dir, lake_dir, datasets=["inexistente"]
    )
    assert "dataset desconhecido: inexistente" in res_unknown.errors

    # Filter to "clientes"
    res = convert_with_specs("demo", specs, raw_dir, lake_dir, datasets=["clientes"])
    assert res.converted == 1
    assert not res.errors

    ds_dir = lake_dir / "demo" / "clientes"
    assert (ds_dir / "ano=2023" / "clientes_2023.parquet").is_file()


def test_dataset_sem_pasta_nao_le_arquivos_de_fora_dela(tmp_path: Path):
    """Nem os da raiz, nem os de outro dataset, nem os de pasta desconhecida."""
    raw = tmp_path / "raw"
    for pasta, nome in [
        ("", "solto_2024@20261025.csv"),
        ("vendas", "vendas_2024@20261025.csv"),
        ("desconhecida", "outro_2024@20261025.csv"),
    ]:
        (raw / pasta).mkdir(parents=True, exist_ok=True)
        (raw / pasta / nome).write_text("produto;valor\nA;1\n", encoding="utf-8")
    specs = {
        name: DatasetSpec(
            dataset_id=name,
            partition_keys=("ano",),
            partitions_from=lambda p: {"ano": 2024},
            reader="duckdb",
            separator=";",
        )
        for name in ("vendas", "resto")
    }

    lake = tmp_path / "lake"
    result = convert_with_specs("demo", specs, raw, lake)

    assert (result.converted, result.errors) == (1, [])
    assert not (lake / "demo" / "resto").exists()
    parquets = sorted(p.name for p in lake.rglob("*.parquet"))
    assert parquets == ["vendas_2024.parquet"]


@pytest.mark.parametrize(("nome", "avisa"), [("vendas_2024.csv", True), ("", False)])
def test_arquivos_soltos_na_raiz_avisam(tmp_path: Path, caplog, nome, avisa):
    raw = tmp_path / "raw"
    (raw / "estranha").mkdir(parents=True)
    if nome:
        (raw / nome).write_text("produto;valor\nA;1\n", encoding="utf-8")
    spec = DatasetSpec(
        dataset_id="vendas",
        partition_keys=("ano",),
        partitions_from=lambda p: {"ano": 2024},
        reader="duckdb",
        separator=";",
    )
    with caplog.at_level("WARNING", logger="quantilica.analytics.lake"):
        result = convert_with_specs("demo", {"vendas": spec}, raw, tmp_path / "lake")
    assert result.converted == 0
    assert ("não são lidos" in caplog.text) is avisa


def test_convert_with_specs_abre_uma_conexao_por_dataset(
    tmp_path: Path, monkeypatch
) -> None:
    import quantilica.analytics.lake as lake_mod

    opened: list[Path] = []
    real = lake_mod._connect

    def spy(temp_dir: Path):
        opened.append(temp_dir)
        return real(temp_dir)

    monkeypatch.setattr(lake_mod, "_connect", spy)
    raw_dir = tmp_path / "raw" / "vendas"
    raw_dir.mkdir(parents=True)
    for ano in (2022, 2023, 2024):
        (raw_dir / f"vendas_{ano}@20261025.csv").write_text(
            "produto;valor\nA;1\nB;2\n", encoding="utf-8"
        )
    specs = {
        "vendas": DatasetSpec(
            dataset_id="vendas",
            partition_keys=("ano",),
            partitions_from=lambda p: {"ano": int(p.stem[7:11])},
            reader="duckdb",
            separator=";",
        )
    }
    res = convert_with_specs("demo", specs, tmp_path / "raw", tmp_path / "lake")
    assert (res.converted, res.skipped, res.errors) == (3, 0, [])
    assert len(opened) == 1


def _spec_multilinha(*, parallel: bool | None) -> DatasetSpec:
    extra = {} if parallel is None else {"parallel": parallel}
    return DatasetSpec(
        dataset_id="ementas",
        partition_keys=("ano",),
        partitions_from=lambda p: {"ano": 2024},
        reader="duckdb",
        encoding="utf-8",
        separator=";",
        fallback=False,
        **extra,
    )


def _bruto_multilinha(tmp_path: Path) -> Path:
    raw = tmp_path / "raw" / "ementas"
    raw.mkdir(parents=True)
    (raw / "ementas_2024@20261025.csv").write_text(
        'id;texto\n1;"primeira linha\nsegunda linha"\n2;simples\n',
        encoding="utf-8",
        newline="\n",
    )
    return tmp_path / "raw"


def test_dataset_spec_parallel_vai_para_a_leitura_do_duckdb(
    tmp_path: Path, monkeypatch
) -> None:
    import quantilica.analytics.lake as lake_mod

    flags: list[bool] = []
    real = lake_mod._read_csv_sql

    def spy(files, **kwargs):
        flags.append(kwargs["parallel"])
        return real(files, **kwargs)

    monkeypatch.setattr(lake_mod, "_read_csv_sql", spy)
    raw = _bruto_multilinha(tmp_path)
    for parallel in (False, True, None):
        flags.clear()
        spec = _spec_multilinha(parallel=parallel)
        # With the parallel scanner DuckDB may refuse this file; only the flag counts.
        convert_with_specs(
            "demo", {"ementas": spec}, raw, tmp_path / f"lake-{parallel}"
        )
        assert flags
        assert set(flags) == {True if parallel is None else parallel}
        assert spec.parallel is (True if parallel is None else parallel)


def test_dataset_spec_parallel_false_le_campo_entre_aspas_com_quebra_de_linha(
    tmp_path: Path,
) -> None:
    raw = _bruto_multilinha(tmp_path)
    lake = tmp_path / "lake"
    res = convert_with_specs(
        "demo", {"ementas": _spec_multilinha(parallel=False)}, raw, lake
    )
    assert not res.errors and res.converted == 1
    table = pq.read_table(
        lake / "demo" / "ementas" / "ano=2024" / "ementas_2024.parquet"
    )
    assert table.column("texto").to_pylist() == [
        "primeira linha\nsegunda linha",
        "simples",
    ]


# --- spec com contrato tipado (TOML) ----------------------------------------------

_TOML_TIPADO = """
[dataset]
id = "titulos"
contract_version = 3

[[coluna]]
nome = "data_vencimento"
nome_na_fonte = ["Data Vencimento", "DT_VENC"]
tipo = "date"
formato = "dmy"
sentinelas = ["-"]

[[coluna]]
nome = "competencia"
nome_na_fonte = ["Mes"]
tipo = "date"
formato = "mmaaaa"

[[coluna]]
nome = "valor_unitario"
nome_na_fonte = ["PU"]
tipo = "decimal(18,2)"
separador_decimal = ","

[[coluna]]
nome = "ativo"
nome_na_fonte = ["Ativo"]
tipo = "bool"
verdadeiro = ["S"]
falso = ["N"]

[[coluna]]
nome = "codigo_titulo"
nome_na_fonte = ["Codigo"]
tipo = "string"
"""


def _raw_tipado(tmp_path: Path) -> tuple[Path, Path]:
    raw_dir = tmp_path / "raw"
    (raw_dir / "titulos").mkdir(parents=True)
    (raw_dir / "titulos" / "titulos_2024@20261025.csv").write_text(
        "Data Vencimento;Mes;PU;Ativo;Codigo;Extra\n"
        "31/12/2030;01/2024;1.234,56;S;007;x\n"
        "-;12-2024;10,5;N;010;y\n",
        encoding="utf-8",
    )
    return raw_dir, tmp_path / "lake"


def _spec_tipado(contract) -> DatasetSpec:
    return DatasetSpec(
        dataset_id="titulos",
        partition_keys=("ano",),
        partitions_from=lambda p: {"ano": 2024},
        contract=contract,
    )


def test_spec_com_contrato_tipado_toml(tmp_path: Path):
    from quantilica.analytics.lake import META_SCHEMA_VERSION
    from quantilica.analytics.schema import DataContract

    raw_dir, lake_dir = _raw_tipado(tmp_path)
    contract = DataContract.from_toml(_TOML_TIPADO)
    # a coluna "Extra" não é declarada: erro por padrão
    res = convert_with_specs(
        "demo", {"titulos": _spec_tipado(contract)}, raw_dir, lake_dir
    )
    assert res.converted == 0 and "Extra" in res.errors[0]

    toml_manter = _TOML_TIPADO.replace(
        "contract_version = 3",
        'contract_version = 3\ncolunas_extras = "manter_normalizada"',
    )
    contract = DataContract.from_toml(toml_manter)
    res = convert_with_specs(
        "demo", {"titulos": _spec_tipado(contract)}, raw_dir, lake_dir
    )
    assert res.converted == 1 and not res.errors, res.errors

    path = lake_dir / "demo" / "titulos" / "ano=2024" / "titulos_2024.parquet"
    file = pq.ParquetFile(path)
    schema = file.schema_arrow
    assert str(schema.field("data_vencimento").type) == "date32[day]"
    assert str(schema.field("competencia").type) == "date32[day]"
    assert str(schema.field("valor_unitario").type) == "decimal128(18, 2)"
    assert str(schema.field("ativo").type) == "bool"
    assert str(schema.field("codigo_titulo").type) == "string"
    assert str(schema.field("extra").type) == "string"
    rows = file.read().to_pylist()
    import datetime as dt
    from decimal import Decimal

    assert rows[0]["data_vencimento"] == dt.date(2030, 12, 31)
    assert rows[1]["data_vencimento"] is None
    assert [r["competencia"] for r in rows] == [
        dt.date(2024, 1, 1),
        dt.date(2024, 12, 1),
    ]
    assert [r["valor_unitario"] for r in rows] == [Decimal("1234.56"), Decimal("10.50")]
    assert [r["ativo"] for r in rows] == [True, False]
    assert [r["codigo_titulo"] for r in rows] == ["007", "010"]
    meta = {k.decode(): v.decode() for k, v in file.schema_arrow.metadata.items()}
    assert meta[META_SCHEMA_VERSION] == "2"
    assert meta["quantilica.contract.version"] == "3"
    assert meta["quantilica.contract.sha256"] == contract.sha256()

    # nova rodada: pulada; a mesma coisa vale com o contrato dado por função
    res = convert_with_specs(
        "demo", {"titulos": _spec_tipado(lambda: contract)}, raw_dir, lake_dir
    )
    assert res.skipped == 1 and res.converted == 0


def test_spec_com_contrato_por_funcao_e_chamada_uma_vez(tmp_path: Path):
    from quantilica.analytics.schema import DataContract

    raw_dir, lake_dir = _raw_tipado(tmp_path)
    (raw_dir / "titulos" / "titulos_2025@20261025.csv").write_text(
        "Data Vencimento;Mes;PU;Ativo;Codigo;Extra\n01/01/2031;02/2025;1,0;S;1;z\n",
        encoding="utf-8",
    )
    chamadas = []

    def carregar() -> DataContract:
        chamadas.append(1)
        return DataContract.from_toml(
            _TOML_TIPADO.replace(
                "contract_version = 3",
                'contract_version = 3\ncolunas_extras = "manter_normalizada"',
            )
        )

    spec = DatasetSpec(
        dataset_id="titulos",
        partition_keys=("ano",),
        partitions_from=lambda p: {"ano": 2025 if "2025" in p.name else 2024},
        contract=carregar,
    )
    res = convert_with_specs("demo", {"titulos": spec}, raw_dir, lake_dir)
    assert res.converted == 2 and not res.errors, res.errors
    assert len(chamadas) == 1


def test_spec_com_funcao_de_contrato_que_falha(tmp_path: Path):
    raw_dir, lake_dir = _raw_tipado(tmp_path)

    def quebrada():
        raise ValueError("TOML ausente")

    res = convert_with_specs(
        "demo", {"titulos": _spec_tipado(quebrada)}, raw_dir, lake_dir
    )
    assert res.converted == 0
    assert res.errors == ["titulos: contrato: TOML ausente"]
    res = convert_with_specs(
        "demo", {"titulos": _spec_tipado(lambda: "x")}, raw_dir, lake_dir
    )
    assert "esperava DataContract" in res.errors[0]


def test_spec_com_contrato_tipado_reader_polars(tmp_path: Path):
    from quantilica.analytics.schema import DataContract

    raw_dir, lake_dir = _raw_tipado(tmp_path)
    contract = DataContract.from_toml(
        _TOML_TIPADO.replace(
            "contract_version = 3",
            'contract_version = 3\ncolunas_extras = "manter_normalizada"',
        )
    )
    spec = DatasetSpec(
        dataset_id="titulos",
        partition_keys=("ano",),
        partitions_from=lambda p: {"ano": 2024},
        reader="polars",
        contract=contract,
    )
    res = convert_with_specs("demo", {"titulos": spec}, raw_dir, lake_dir)
    assert res.converted == 1 and not res.errors, res.errors
    path = lake_dir / "demo" / "titulos" / "ano=2024" / "titulos_2024.parquet"
    table = pq.read_table(path)
    assert table.column("codigo_titulo").to_pylist() == ["007", "010"]
    assert str(table.schema.field("competencia").type) == "date32[day]"
    # codificação não UTF-8: leitura eager, mesmo resultado
    csv = raw_dir / "titulos" / "titulos_2024@20261025.csv"
    csv.write_bytes(csv.read_text("utf-8").replace(";x", ";é").encode("cp1252"))
    spec = replace(spec, encoding="cp1252")
    res = convert_with_specs("demo", {"titulos": spec}, raw_dir, lake_dir, force=True)
    assert res.converted == 1 and not res.errors, res.errors
    table = pq.read_table(path)
    assert table.column("codigo_titulo").to_pylist() == ["007", "010"]


def test_spec_tipado_grava_schema_version_no_descritor(tmp_path: Path):
    import json

    from quantilica.analytics.schema import DataContract

    raw_dir, lake_dir = _raw_tipado(tmp_path)
    contract = DataContract.from_toml(
        _TOML_TIPADO.replace(
            "contract_version = 3",
            'contract_version = 3\ncolunas_extras = "manter_normalizada"',
        )
    )
    desc = lake_dir / "demo" / "titulos" / "_dataset.json"
    res = convert_with_specs(
        "demo", {"titulos": _spec_tipado(contract)}, raw_dir, lake_dir
    )
    assert res.converted == 1, res.errors
    assert json.loads(desc.read_text())["schema_version"] == 2

    # descritor antigo (sem o carimbo) + arquivo já convertido: a rodada que pula marca
    dados = json.loads(desc.read_text())
    del dados["schema_version"]
    desc.write_text(json.dumps(dados))
    res = convert_with_specs(
        "demo", {"titulos": _spec_tipado(contract)}, raw_dir, lake_dir
    )
    assert res.skipped == 1
    assert json.loads(desc.read_text())["schema_version"] == 2


def test_spec_sem_contrato_tipado_nao_grava_schema_version(tmp_path: Path):
    import json

    raw_dir, lake_dir = _raw_tipado(tmp_path)
    spec = DatasetSpec(
        dataset_id="titulos",
        partition_keys=("ano",),
        partitions_from=lambda p: {"ano": 2024},
    )
    res = convert_with_specs("demo", {"titulos": spec}, raw_dir, lake_dir)
    assert res.converted == 1, res.errors
    desc = lake_dir / "demo" / "titulos" / "_dataset.json"
    assert "schema_version" not in json.loads(desc.read_text())


def test_erro_por_arquivo_traz_todas_as_linhas_e_a_coluna(tmp_path: Path):
    from quantilica.analytics.schema import DataContract

    raw_dir, lake_dir = _raw_tipado(tmp_path)
    csv = raw_dir / "titulos" / "titulos_2024@20261025.csv"
    csv.write_text(
        "Data Vencimento;Mes;PU;Ativo;Codigo\n31/12/2030;99/2024;1,5;S;1\n" * 3,
        encoding="utf-8",
    )
    contract = DataContract.from_toml(_TOML_TIPADO)
    res = convert_with_specs(
        "demo", {"titulos": _spec_tipado(contract)}, raw_dir, lake_dir
    )
    assert res.converted == 0 and len(res.errors) == 1
    erro = res.errors[0]
    assert "\n" not in erro and len(erro) <= 600 + len("titulos_2024@20261025.csv: ")
    assert "competencia" in erro, erro


def test_erro_longo_e_cortado_em_600_caracteres():
    from quantilica.analytics.lake import _one_line

    texto = _one_line(ValueError("a\n  b  \n\n" + "x" * 1000))
    assert texto.startswith("a b x") and len(texto) == 600 and texto.endswith("…")
    assert _one_line(ValueError("")) == "ValueError('')"
