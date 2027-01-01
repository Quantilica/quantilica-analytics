"""Os limites de ``decimal(p,s)`` são exatos, qualquer que seja o tipo de origem."""

from __future__ import annotations

from decimal import Decimal, localcontext

import polars as pl
import pytest

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import DataContract

FORMAS = [(1, 0), (5, 2), (15, 0), (18, 0), (18, 2), (19, 0), (23, 0), (28, 8),
          (38, 0), (38, 2), (38, 37), (38, 38)]  # fmt: skip
INTEIROS = {
    "Int64": (pl.Int64, -(2**63), 2**63 - 1),
    "UInt64": (pl.UInt64, 0, 2**64 - 1),
    "Int128": (pl.Int128, -(2**127), 2**127 - 1),
}


def _converter(valores: pl.Series, p: int, s: int) -> list[Decimal | None]:
    contrato = DataContract.from_toml(
        "[dataset]\nid = 'd'\ncontract_version = 1\nmax_invalid_frac = 1.0\n"
        f"[[coluna]]\nnome = 'v'\nnome_na_fonte = ['v']\ntipo = 'decimal({p},{s})'\n"
        "descricao = 'x.'\n"
    )
    feito = lake_tipos.conform_polars(valores.to_frame(), contrato)
    saida = feito.data["v"].to_list()
    falhas = sum(
        r is None and v is not None
        for r, v in zip(saida, valores.to_list(), strict=True)
    )
    assert feito.cast_nulls.get("v", 0) == falhas
    return saida


def _esperado(valor: int | Decimal | None, p: int, s: int) -> int | Decimal | None:
    """O próprio valor se ele cabe em ``decimal(p,s)`` sem arredondar."""
    if valor is None:
        return None
    with localcontext() as ctx:
        ctx.prec = 100
        exato = Decimal(valor)
        cabe = abs(exato) < Decimal(10) ** (p - s)
        return (
            valor if cabe and exato == exato.quantize(Decimal(1).scaleb(-s)) else None
        )


@pytest.mark.parametrize("tipo", INTEIROS)
@pytest.mark.parametrize(("p", "s"), FORMAS)
def test_limites_de_origem_inteira(p: int, s: int, tipo: str) -> None:
    dtype, minimo, maximo = INTEIROS[tipo]
    topo = 10 ** (p - s)
    candidatos = [0, 1, -1, minimo, maximo, None]
    for sinal in (1, -1):
        candidatos += [sinal * (topo - 1), sinal * topo, sinal * (topo + 1)]
    valores = [v for v in candidatos if v is None or minimo <= v <= maximo]
    saida = _converter(pl.Series("v", valores, dtype=dtype), p, s)
    assert saida == [_esperado(v, p, s) for v in valores]


@pytest.mark.parametrize(("p", "s"), FORMAS)
def test_limites_de_origem_texto(p: int, s: int) -> None:
    with localcontext() as ctx:
        ctx.prec = 100
        passo = Decimal(1).scaleb(-s)
        topo = Decimal(10) ** (p - s)
        valores = [
            sinal * v
            for v in (topo - passo, topo, passo, passo / 10)
            for sinal in (1, -1)
        ]
    textos = [f"{v:f}" for v in valores]
    saida = _converter(pl.Series("v", textos), p, s)
    assert saida == [_esperado(v, p, s) for v in valores]


@pytest.mark.parametrize("escala_da_origem", [0, 1, 3])
@pytest.mark.parametrize(("p", "s"), FORMAS)
def test_limites_de_origem_decimal(p: int, s: int, escala_da_origem: int) -> None:
    casas = min(s + escala_da_origem, 38)
    with localcontext() as ctx:
        ctx.prec = 100
        passo = Decimal(1).scaleb(-casas)
        topo = Decimal(10) ** (p - s)
        teto = Decimal(10) ** (38 - casas) - passo  # o que a origem comporta
        valores = [
            sinal * v
            for v in (topo - Decimal(1).scaleb(-s), topo - passo, topo, passo, teto)
            for sinal in (1, -1)
            if v <= teto
        ]
        # dígitos demais para o float: a fração a mais tem de ser vista
        grande = Decimal("12345678901234567") + passo
        if grande <= teto:
            valores.append(grande)
    saida = _converter(pl.Series("v", valores, dtype=pl.Decimal(38, casas)), p, s)
    assert saida == [_esperado(v, p, s) for v in valores]


# k=38 fica de fora: ``float(10**38)`` cabe em ``decimal(38,0)``, mas o cast do
# Polars devolve nulo, e ele é contado como falha.
@pytest.mark.parametrize("k", [1, 15, 16, 18, 22, 23, 30, 37])
def test_limite_exato_de_origem_float(k: int) -> None:
    # 10**k como float pode ficar abaixo de 10**k (k=23): aí ele cabe
    perto = float(10**k)
    valores = [perto, -perto, float(10**k // 2), perto * 10]
    saida = _converter(pl.Series("v", valores, dtype=pl.Float64), k, 0)
    cabem = [abs(int(v)) < 10**k for v in valores]
    assert [None if r is None else float(r) for r in saida] == [
        v if cabe else None for v, cabe in zip(valores, cabem, strict=True)
    ]


def test_decimal_de_origem_com_digitos_demais_para_o_float_e_uma_falha() -> None:
    serie = pl.Series("v", [Decimal("12345678901234567.891")], dtype=pl.Decimal(38, 3))
    assert _converter(serie, 18, 0) == [None]


def _converter_inteiro(valores: pl.Series, tipo: str) -> list[int | None]:
    contrato = DataContract.from_toml(
        "[dataset]\nid = 'd'\ncontract_version = 1\nmax_invalid_frac = 1.0\n"
        f"[[coluna]]\nnome = 'v'\nnome_na_fonte = ['v']\ntipo = '{tipo}'\n"
        "descricao = 'x.'\n"
    )
    feito = lake_tipos.conform_polars(valores.to_frame(), contrato)
    saida = feito.data["v"].to_list()
    falhas = sum(
        r is None and v is not None
        for r, v in zip(saida, valores.to_list(), strict=True)
    )
    assert feito.cast_nulls.get("v", 0) == falhas
    return saida


def _inteiro_esperado(valor: int | Decimal | None, tipo: str) -> int | None:
    """O valor como inteiro, se é inteiro e cabe no tipo."""
    if valor is None or valor != int(valor):
        return None
    limite = 2 ** (int(tipo[3:]) - 1)
    return int(valor) if -limite <= valor < limite else None


@pytest.mark.parametrize("tipo", ["int32", "int64"])
@pytest.mark.parametrize(
    ("casas", "valores"),
    [
        (20, ["2.00000000000000000001", "2", "-2.00000000000000000001", None]),
        (1, ["1152921504606846977.5", "1152921504606846977", "-2147483648", "0.5"]),
        (0, ["9223372036854775807", "9223372036854775808", "2147483648"]),
    ],
)
def test_inteiro_de_origem_decimal_nao_muda_o_valor(
    tipo: str, casas: int, valores: list[str | None]
) -> None:
    exatos = [None if v is None else Decimal(v) for v in valores]
    serie = pl.Series("v", exatos, dtype=pl.Decimal(38, casas))
    saida = _converter_inteiro(serie, tipo)
    assert saida == [_inteiro_esperado(v, tipo) for v in exatos]


@pytest.mark.parametrize("tipo", ["int32", "int64"])
@pytest.mark.parametrize("origem", INTEIROS)
def test_inteiro_de_origem_inteira(tipo: str, origem: str) -> None:
    dtype, minimo, maximo = INTEIROS[origem]
    limite = 2 ** (int(tipo[3:]) - 1)
    candidatos = [0, 1, -1, minimo, maximo, None]
    candidatos += [limite - 1, limite, -limite, -limite - 1]
    valores = [v for v in candidatos if v is None or minimo <= v <= maximo]
    saida = _converter_inteiro(pl.Series("v", valores, dtype=dtype), tipo)
    assert saida == [_inteiro_esperado(v, tipo) for v in valores]


@pytest.mark.parametrize("s", [2, 8, 18, 20, 30, 37, 38])
def test_float_no_limite_exato_e_falha_e_nao_derruba(s: int) -> None:
    # o float 10**(38-s) é >= 10**(38-s): não cabe em decimal(38,s)
    limite = float(10 ** (38 - s))
    assert int(limite) >= 10 ** (38 - s)
    serie = pl.Series("v", [limite, -limite, 0.0], dtype=pl.Float64)
    assert _converter(serie, 38, s) == [None, None, Decimal(0)]
