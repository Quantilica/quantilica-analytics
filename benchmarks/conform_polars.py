"""Benchmark do contrato tipado: conform_polars, write_polars e write_duckdb.

Gera um frame sintético de texto (como sai de um CSV) com uma coluna de cada parser
e mede, para o mesmo contrato:

* ``conform_polars`` coluna a coluna (qual parser domina);
* ``conform_polars`` do contrato inteiro;
* ``LakeWriter.write_polars(contract=)`` (frame eager) e ``write_duckdb`` (CSV).

Uso (nada vai para ``/tmp``; informe um diretório de trabalho no disco)::

    PYTHONPATH=src python benchmarks/conform_polars.py --rows 1000000 \\
        --workdir ~/.cache/orq-tmp/an/bench

``--check`` compara a saída do Polars com a do DuckDB linha a linha (pequena).
"""

from __future__ import annotations

import argparse
import shutil
import time
from pathlib import Path

import numpy as np
import polars as pl
from quantilica.core.lake import DatasetDescriptor

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import LakeWriter
from quantilica.analytics.schema import DataContract

COLUMNS = {
    "decimal": 'tipo = "decimal(18,2)"\nseparador_decimal = ","',
    "decimal_auto": 'tipo = "decimal(18,2)"',
    "int32": 'tipo = "int32"',
    "date_dmy": 'tipo = "date"\nformato = "dmy"',
    "bool": 'tipo = "bool"\nverdadeiro = ["S"]\nfalso = ["N"]',
    "float64": 'tipo = "float64"\nseparador_decimal = ","',
    "string": 'tipo = "string"\nsentinelas = ["-"]',
}


def make_frame(rows: int, seed: int = 7) -> pl.DataFrame:
    rng = np.random.default_rng(seed)
    cents = rng.integers(0, 10_000_000_000, rows)
    whole, frac = np.divmod(cents, 100)
    decimal = [
        f"{w:,}".replace(",", ".") + f",{f:02d}"
        for w, f in zip(whole, frac, strict=True)
    ]
    day = rng.integers(1, 29, rows)
    month = rng.integers(1, 13, rows)
    year = rng.integers(1990, 2030, rows)
    return pl.DataFrame(
        {
            "decimal": decimal,
            "decimal_auto": decimal,
            "int32": rng.integers(0, 1_000_000, rows).astype(str),
            "date_dmy": [
                f"{d:02d}/{m:02d}/{y}" for d, m, y in zip(day, month, year, strict=True)
            ],
            "bool": np.where(rng.random(rows) < 0.5, "S", "N"),
            "float64": [f"{v:.3f}".replace(".", ",") for v in rng.random(rows) * 1e4],
            "string": [f"cod{v:07d}" for v in rng.integers(0, 10**7, rows)],
        }
    )


DIRTY_TOML = """
[dataset]
id = "sujo"
max_invalid_frac = 1.0

[[coluna]]
nome = "dec_virgula"
tipo = "decimal(18,2)"
separador_decimal = ","

[[coluna]]
nome = "dec_auto"
tipo = "decimal(18,2)"

[[coluna]]
nome = "dec_ponto"
tipo = "decimal(18,3)"
separador_decimal = "."

[[coluna]]
nome = "dec_ambos"
tipo = "decimal(18,2)"
separador_decimal = "ambos"

[[coluna]]
nome = "int_auto"
tipo = "int32"

[[coluna]]
nome = "int_virgula"
tipo = "int64"
separador_decimal = ","

[[coluna]]
nome = "int_ponto"
tipo = "int32"
separador_decimal = "."

[[coluna]]
nome = "fl_virgula"
tipo = "float64"
separador_decimal = ","

[[coluna]]
nome = "fl_auto"
tipo = "float64"

[[coluna]]
nome = "fl_ponto"
tipo = "float64"
separador_decimal = "."

[[coluna]]
nome = "data_dmy"
tipo = "date"
formato = "dmy"

[[coluna]]
nome = "data_lista"
tipo = "date"
formato = ["dmy_zero", "sas_zero", "dmy_mmm2"]

[[coluna]]
nome = "data_hora"
tipo = "timestamp"
formato = ["dmy_opt_hms", "iso"]

[[coluna]]
nome = "data_hora_utc"
tipo = "timestamp_utc"
formato = "iso"

[[coluna]]
nome = "hora_dia"
tipo = "time"
formato = "hms_ou_hm"

[[coluna]]
nome = "ativo"
tipo = "bool"
verdadeiro = ["S", "Sim"]
falso = ["N", "Nao"]

[[coluna]]
nome = "texto"
tipo = "string"
sentinelas = ["-", "NA"]
"""

_POOLS = {
    "dec_virgula": [
        "1.234,56",
        "12,5",
        ",64",
        "-,5",
        "0,00",
        "1234",
        "1,5e3",
        "2,99E-2",
        "1e30",
        "abc",
        "",
        "-",
        " 12,50 ",
        "1.234",
        "1,000",
        "12,345",
        "1.234.567,8",
        "+3,10",
        "1,2,3",
        "1,5E",
        "12.5",
        "9999999999999999,99",
    ],
    "dec_auto": [
        "1.234,56",
        "1,234.56",
        "12,5",
        "12.5",
        ",64",
        ".64",
        "1.234.567",
        "1,234,567",
        "1,000",
        "1.234",
        "0.123",
        "1,5e3",
        "1.5e3",
        "2,99E-2",
        "1e-5",
        "-7",
        "abc",
        "",
        "1.2.3",
        "-.5",
        "+,25",
    ],
    "dec_ponto": [
        "1,234.567",
        "12.5",
        ".64",
        "-.5",
        "1234",
        "1.5e3",
        "2.99E-2",
        "1,234",
        "x",
        "",
        "1.2345",
        "12,5",
        "1,2,3.4",
    ],
    "dec_ambos": [
        "-12,5",
        "12.5",
        ",5",
        ".5",
        "1,5E-3",
        "1.5e3",
        "1,000",
        "1.234",
        "1.234,56",
        "1,234.56",
        "1,2,3",
        "1.2.3",
        "x",
        "",
    ],
    "int_auto": [
        "12",
        "1.234",
        "12,0",
        "12.0",
        "12.5",
        "3000000000",
        "-4",
        "x",
        "",
        "1,000",
        "15.000",
        "007",
        "+5",
        "1e3",
    ],
    "int_virgula": [
        "12",
        "1.234",
        "12,0",
        "12,000",
        "3000000000",
        "-4",
        "x",
        "",
        "9223372036854775807",
        "9223372036854775808",
    ],
    "int_ponto": [
        "12",
        "1,234",
        "12.0",
        "12.000",
        "12,5",
        "3000000000",
        "-4",
        "x",
        "",
        "1,234,567",
    ],
    "fl_virgula": [
        "1.234,56",
        "12,5",
        ",64",
        "1e3",
        "1,5e3",
        "inf",
        "nan",
        "x",
        "",
        "1.234",
        "-0,5",
        "1e400",
    ],
    "fl_auto": [
        "1.234,56",
        "1,234.56",
        "12,5",
        "12.5",
        ",64",
        ".5",
        "1e3",
        "1,5E-3",
        "1.234",
        "1,000",
        "abc",
        "",
        "-",
        "1e400",
        "1.2.3",
    ],
    "fl_ponto": ["1,234.56", "12.5", ".5", "1e3", "1.5E-3", "12,5", "x", ""],
    "data_dmy": [
        "31/12/2024",
        "1/2/2024",
        "31/02/2024",
        "x",
        " 5-3-2020 ",
        "",
        "-",
        "31.12.1999",
        "01/01/0999",
        "29/02/2020",
        "29/02/2021",
    ],
    "data_lista": [
        "15/01/2020",
        "15/01/2020 00:00:00",
        "01FEB2012",
        "01/mar/12",
        "27MAR2024:00:00:00",
        "15/01/2020 10:00:00",
        "2020-01-15",
        "x",
        "",
        "31/02/2020",
        "01/mar/2012",
    ],
    "data_hora": [
        "15/01/2020",
        "15/01/2020 13:45:30",
        "2024-12-31T23:59:59.123456",
        "2024-12-31 10:00",
        "2024-13-31 10:00",
        "x",
        "",
        "15/01/2020 24:00:00",
        "31/12/2024 25:00",
    ],
    "data_hora_utc": [
        "2024-12-31T23:59:59.5Z",
        "2024-12-31 10:00:00-03:00",
        "2024-12-31 10:00:00 +0530",
        "2024-12-31 10:00",
        "x",
        "",
        "2024-12-31T25:00:00Z",
    ],
    "hora_dia": [
        "13:45:30",
        "9:05",
        "24:00:00",
        "12:60",
        "12:00:00.5",
        "x",
        "",
        "23:59:59.1234567",
    ],
    "ativo": ["S", "N", "sim", "NAO", "Nao", "x", "", " S ", "s"],
    "texto": ["abc", "-", "NA", "", " x ", "000123", "Ação"],
}


def make_dirty(rows: int, seed: int = 11) -> pl.DataFrame:
    """Frame de texto sujo: cada coluna sorteia de um repertório de formas (válidas
    e inválidas) e, nas numéricas, de números aleatórios nas formas mais comuns."""
    rng = np.random.default_rng(seed)
    out: dict[str, list[str]] = {}
    for name, pool in _POOLS.items():
        pick = rng.integers(0, len(pool), rows)
        values = [pool[i] for i in pick]
        if name.startswith(("dec_", "int_", "fl_")):
            cents = rng.integers(0, 10**9, rows)
            whole, frac = np.divmod(cents, 100)
            comma = name.endswith(("virgula", "auto", "ambos"))
            if name.startswith("int_"):
                plain = [str(w) for w in whole]
            else:
                plain = [
                    f"{w}{',' if comma else '.'}{f:02d}"
                    for w, f in zip(whole, frac, strict=True)
                ]
            use = rng.random(rows) < 0.6
            values = [p if u else v for p, u, v in zip(plain, use, values, strict=True)]
        out[name] = values
    return pl.DataFrame(out)


def dirty_contract() -> DataContract:
    return DataContract.from_toml(DIRTY_TOML)


def contract_for(names: list[str], max_invalid_frac: float = 0.001) -> DataContract:
    parts = [f'[dataset]\nid = "bench"\nmax_invalid_frac = {max_invalid_frac}\n'] + [
        f'\n[[coluna]]\nnome = "{n}"\n{COLUMNS[n]}\n' for n in names
    ]
    return DataContract.from_toml("".join(parts))


def timed(fn, repeat: int = 1) -> float:
    best = float("inf")
    for _ in range(repeat):
        t0 = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - t0)
    return best


def writer(root: Path, name: str) -> LakeWriter:
    return LakeWriter(
        root / name / "bench" / "ds",
        DatasetDescriptor("bench", "ds", "ds", ["ano"], {"ano": "varchar"}),
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=1_000_000)
    ap.add_argument("--workdir", type=Path, required=True)
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--skip-duckdb", action="store_true")
    ap.add_argument("--columns", nargs="*", default=list(COLUMNS))
    ap.add_argument(
        "--golden",
        type=Path,
        help="grava a saída de conform_polars sobre make_dirty() neste Parquet",
    )
    ap.add_argument(
        "--compare",
        type=Path,
        help="compara a saída de conform_polars sobre make_dirty() com este Parquet",
    )
    args = ap.parse_args()
    root = args.workdir
    if args.golden or args.compare:
        out = lake_tipos.conform_polars(make_dirty(args.rows), dirty_contract())
        if args.golden:
            args.golden.parent.mkdir(parents=True, exist_ok=True)
            out.data.write_parquet(args.golden)
            print(f"golden: {args.golden} cast_nulls={out.cast_nulls}")
        else:
            old = pl.read_parquet(args.compare)
            same = out.data.equals(old) and old.schema == out.data.schema
            print(f"igual ao golden: {same}; cast_nulls={out.cast_nulls}")
            raise SystemExit(0 if same else 1)
        return
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    frame = make_frame(args.rows)
    rows = args.rows
    print(f"linhas: {rows:,}; polars {pl.__version__}\n")
    print(f"{'coluna':14s} {'conform_polars':>15s} {'s/Mlinhas':>10s}")
    for name in args.columns:
        one = frame.select(name)
        c = contract_for([name])
        s = timed(lambda one=one, c=c: lake_tipos.conform_polars(one, c), args.repeat)
        print(f"{name:14s} {s:15.2f} {s / rows * 1e6:10.2f}")
    allc = contract_for(args.columns)
    sub = frame.select(args.columns)
    s = timed(lambda: lake_tipos.conform_polars(sub, allc), args.repeat)
    print(f"{'(todas)':14s} {s:15.2f} {s / rows * 1e6:10.2f}")
    raw = root / "src.csv"
    sub.write_csv(raw, separator=";")
    parts = {"ano": "2024"}
    s = timed(
        lambda: (
            writer(root, "pl").write_polars(
                sub, raw, partitions=parts, contract=allc, force=True
            )
            if False
            else writer(root, "pl").write_polars(
                sub, raw, partitions=parts, contract=allc
            )
        ),
    )
    print(f"\nwrite_polars (todas): {s:.2f} s")
    if not args.skip_duckdb:
        s = timed(
            lambda: writer(root, "dk").write_duckdb(
                raw, partitions=parts, contract=allc
            )
        )
        print(f"write_duckdb (todas): {s:.2f} s")
        for name in args.columns:
            c = contract_for([name])
            one = root / f"{name}.csv"
            frame.select(name).write_csv(one, separator=";")
            s = timed(
                lambda name=name, one=one, c=c: writer(root, f"dk_{name}").write_duckdb(
                    one, partitions=parts, contract=c
                )
            )
            print(f"  write_duckdb {name:14s} {s:6.2f} s")
    shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
