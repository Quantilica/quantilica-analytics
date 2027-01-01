"""Coluna já numérica para ``decimal(p,s)``: o que estoura ao arredondar é falha."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import DataContract, LakeWriter


def _contrato(tipo: str = "decimal(10,2)", limite: float = 1.0) -> DataContract:
    return DataContract.from_toml(
        f"[dataset]\nid = 'd'\ncontract_version = 1\nmax_invalid_frac = {limite}\n"
        f"[[coluna]]\nnome = 'v'\nnome_na_fonte = ['v']\ntipo = '{tipo}'\n"
        "descricao = 'x.'\n"
    )


def _converter(
    valores: list[float | None], dtype: pl.DataType, lazy: bool, **contrato
) -> tuple[list[Decimal | None], dict[str, int]]:
    quadro = pl.DataFrame({"v": valores}, schema={"v": dtype})
    feito = lake_tipos.conform_polars(
        quadro.lazy() if lazy else quadro, _contrato(**contrato)
    )
    dados = feito.data.collect() if lazy else feito.data
    return dados["v"].to_list(), feito.cast_nulls


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("valor", [99999999.999, 99999999.995, -99999999.999])
def test_valor_que_estoura_ao_arredondar_e_uma_falha(valor: float, lazy: bool) -> None:
    valores, falhas = _converter([valor, 99999999.99, None, -1.5], pl.Float64, lazy)
    assert valores == [None, Decimal("99999999.99"), None, Decimal("-1.50")]
    assert falhas == {"v": 1}


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize(
    ("tipo", "dtype", "valor"),
    [
        ("decimal(8,0)", pl.Float64, 99999999.6),
        ("decimal(6,2)", pl.Float32, 9999.999999),
        # fora da faixa e maior que o que cabe em 38 dígitos
        ("decimal(10,2)", pl.Float32, 1e38),
        ("decimal(38,38)", pl.Float64, 1e20),
    ],
)
def test_outras_bordas_viram_nulo(
    tipo: str, dtype: pl.DataType, valor: float, lazy: bool
) -> None:
    valores, falhas = _converter(
        [valor, 0.5 if "38,38" in tipo else 2.0], dtype, lazy, tipo=tipo
    )
    assert valores[0] is None
    assert valores[1] is not None
    assert falhas == {"v": 1}


def test_falha_por_arredondamento_respeita_o_limite() -> None:
    with pytest.raises(lake_tipos.TiposError, match="1 de 2 valores não convertem"):
        _converter([99999999.999, 1.0], pl.Float64, False, limite=0.0)


def test_write_polars_grava_nulo_e_conta_a_falha(tmp_path: Path) -> None:
    fonte = tmp_path / "a.csv"
    fonte.write_text("v\n", encoding="utf-8")
    escritor = LakeWriter(
        tmp_path / "lake",
        DatasetDescriptor(source_id="src", dataset_id="d", alias="d"),
    )
    feito = escritor.write_polars(
        pl.DataFrame({"v": [99999999.999, 1.5]}), fonte, contract=_contrato()
    )
    assert feito.cast_nulls == {"v": 1}
    assert pl.read_parquet(feito.output)["v"].to_list() == [None, Decimal("1.50")]
