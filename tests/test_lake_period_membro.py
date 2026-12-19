"""``GroupMember.period``: o mês do membro no rodapé, sem coluna ``mes``.

Ida e volta: o grupo anual do SIGTAP (``competencia`` é dado, um membro por mês) é
gravado e o perfil do core sai mensal. Esses testes usam o perfil do core: sem a
versão dele que lê ``period`` (``quantilica.core.lake_profile.META_MEMBER_PERIOD``),
a parte da volta é pulada.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from quantilica.core import lake_profile
from quantilica.core.lake import DatasetDescriptor, file_key

from quantilica.analytics import lake_tipos
from quantilica.analytics.lake import (
    ENTRY_FIELDS,
    META_MEMBER_PERIOD,
    META_MEMBERS,
    ORIGIN_COLUMN,
    GroupMember,
    LakeError,
    LakeWriter,
    member_matches,
    scan_dataset,
    sha256_file,
)
from quantilica.analytics.schema import DataContract

PARTS = {"ano": "2024"}

# Contrato do caso SIGTAP: a competência (1º dia do mês) é coluna de dado.
SIGTAP = """
[dataset]
id = "rl_teste"
contract_version = 1

[[coluna]]
nome = "competencia"
nome_na_fonte = ["competencia"]
tipo = "date"
formato = "aaaamm"
obrigatoria = true

[[coluna]]
nome = "v"
nome_na_fonte = ["v"]
tipo = "int32"
"""

com_perfil_de_periodo = pytest.mark.skipif(
    not hasattr(lake_profile, "META_MEMBER_PERIOD"),
    reason="quantilica-core sem o período de membro no perfil",
)


def _raw(tmp_path: Path, name: str, content: str | None = None) -> Path:
    path = tmp_path / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content if content is not None else name)
    return path


def _writer(lake: Path, keys: list[str] | None = None) -> LakeWriter:
    keys = ["ano"] if keys is None else keys
    return LakeWriter(
        lake / "src" / "ds",
        DatasetDescriptor(
            source_id="src",
            dataset_id="ds",
            alias="ds",
            partition_keys=keys,
            partition_types={k: "varchar" for k in keys},
        ),
    )


def _path(lake: Path) -> Path:
    return lake / "src" / "ds" / "ano=2024" / "ds_2024.parquet"


def _footer(path: Path) -> dict[str, str]:
    raw = pq.ParquetFile(path).metadata.metadata
    return {k.decode(): v.decode() for k, v in raw.items()}


def _entries(path: Path) -> dict:
    return json.loads(_footer(path)[META_MEMBERS])


def _sigtap_members(
    tmp_path: Path, meses: dict[str, list[int | None]], *, period: bool = True
) -> list[GroupMember]:
    """Um membro por mês (``{"01": [valores de v]}``), tipado pelo contrato."""
    contract = DataContract.from_toml(SIGTAP)
    out = []
    for mes, valores in meses.items():
        frame = pl.DataFrame(
            {
                "competencia": [f"2024{mes}"] * len(valores),
                "v": [None if v is None else str(v) for v in valores],
            },
            schema={"competencia": pl.String, "v": pl.String},
        )
        conformed = lake_tipos.conform_polars(frame, contract)
        out.append(
            GroupMember(
                _raw(tmp_path, f"rl_teste_2024{mes}.zip"),
                conformed.data,
                contract=contract,
                period=f"2024-{mes}" if period else None,
            )
        )
    return out


MESES = {"01": [1, None, None], "02": [4, 5], "03": [None, 7]}


# --- o caso SIGTAP: grupo anual com ``competencia`` date, perfil mensal -------------


@com_perfil_de_periodo
def test_sigtap_grupo_anual_sem_coluna_mes_tem_perfil_mensal(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    res = _writer(lake).write_group(
        "ds_2024",
        _sigtap_members(tmp_path, MESES),
        partitions=PARTS,
        member_stats=True,
    )
    assert res.status == "converted"
    path = _path(lake)
    # nenhuma coluna mes: a competência é dado
    cols = pq.ParquetFile(path).schema_arrow.names
    assert "mes" not in cols and "competencia" in cols and ORIGIN_COLUMN in cols
    assert _footer(path)[META_MEMBER_PERIOD] == "1"
    assert sorted(e["period"] for e in _entries(path).values()) == [
        "2024-01",
        "2024-02",
        "2024-03",
    ]

    perfil = lake_profile.profile_from_lake(lake, "src", "ds").perfil
    assert perfil["granularidade"] == "mensal"
    assert perfil["periodos"] == ["2024-01", "2024-02", "2024-03"]
    assert perfil["linhas"] == [3, 2, 2]
    assert perfil["colunas"]["v"] == {"nulos": [2, 0, 1]}
    assert perfil["colunas"]["competencia"] == {"nulos": [0, 0, 0]}
    assert "mes" not in perfil["colunas"]


@com_perfil_de_periodo
def test_perfil_igual_com_period_ou_com_coluna_de_membro_mes(tmp_path: Path) -> None:
    """O mesmo grupo gravado com ``columns={"mes"}`` e com ``period``: perfil igual."""

    def membros(coluna: bool) -> list[GroupMember]:
        out = []
        for mes, valores in MESES.items():
            frame = pl.DataFrame({"v": valores}, schema={"v": pl.Int64})
            out.append(
                GroupMember(
                    _raw(tmp_path, f"m_{mes}_{coluna}.csv"),
                    frame,
                    columns={"mes": mes} if coluna else {},
                    period=None if coluna else f"2024-{mes}",
                )
            )
        return out

    perfis = {}
    for coluna in (True, False):
        lake = tmp_path / f"lake_{coluna}"
        _writer(lake).write_group(
            "ds_2024", membros(coluna), partitions=PARTS, member_stats=True
        )
        perfis[coluna] = lake_profile.profile_from_lake(lake, "src", "ds")
    assert perfis[True].perfil == perfis[False].perfil
    assert perfis[True].perfil_sha256 == perfis[False].perfil_sha256


@com_perfil_de_periodo
def test_membro_novo_entra_no_perfil_e_os_mantidos_levam_o_period(
    tmp_path: Path,
) -> None:
    lake = tmp_path / "lake"
    w = _writer(lake)
    w.write_group(
        "ds_2024",
        _sigtap_members(tmp_path, {"01": [1], "02": [2]}),
        partitions=PARTS,
        member_stats=True,
    )
    before = _entries(_path(lake))
    res = w.write_group(
        "ds_2024",
        _sigtap_members(tmp_path, {"01": [1], "02": [2], "03": [3, None]}),
        partitions=PARTS,
        member_stats=True,
    )
    assert len(res.written) == 1 and len(res.kept) == 2
    after = _entries(_path(lake))
    assert all(after[k] == before[k] for k in res.kept)
    perfil = lake_profile.profile_from_lake(lake, "src", "ds").perfil
    assert perfil["periodos"] == ["2024-01", "2024-02", "2024-03"]
    assert perfil["linhas"] == [1, 1, 2]


# --- o core que conhece a chave recusa uma versão do rodapé maior que a dele --------


@com_perfil_de_periodo
def test_rodape_com_versao_futura_o_core_recusa(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _writer(lake).write_group(
        "ds_2024", _sigtap_members(tmp_path, MESES), partitions=PARTS, member_stats=True
    )
    path = _path(lake)
    table = pq.read_table(path)
    meta = {**(table.schema.metadata or {}), META_MEMBER_PERIOD.encode(): b"2"}
    pq.write_table(table.replace_schema_metadata(meta), path)
    with pytest.raises(ValueError, match="atualize o pacote"):
        lake_profile.profile_from_lake(lake, "src", "ds")


# --- retrocompatibilidade: sem period, o arquivo é o de antes -----------------------


def test_sem_period_o_rodape_e_a_entrada_ficam_como_antes(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    _writer(lake).write_group(
        "ds_2024",
        _sigtap_members(tmp_path, MESES, period=False),
        partitions=PARTS,
        member_stats=True,
    )
    path = _path(lake)
    assert META_MEMBER_PERIOD not in _footer(path)
    assert all("period" not in e for e in _entries(path).values())


def test_period_e_campo_reservado_da_entrada() -> None:
    assert "period" in ENTRY_FIELDS


def test_coluna_de_membro_period_e_recusada(tmp_path: Path) -> None:
    member = GroupMember(
        _raw(tmp_path, "a.csv"),
        pl.DataFrame({"v": [1]}),
        columns={"period": "x"},
    )
    with pytest.raises(ValueError, match="quantilica.members entry"):
        _writer(tmp_path / "lake").write_group("ds_2024", [member], partitions=PARTS)


# --- validação ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("valor", "esperado"),
    [
        ("2024-05", "2024-05"),
        ("202405", "2024-05"),
        (date(2024, 5, 1), "2024-05"),
        (datetime(2024, 5, 17, 3, 0), "2024-05"),
    ],
)
def test_formas_aceitas_do_period_gravam_aaaa_mm(
    tmp_path: Path, valor: object, esperado: str
) -> None:
    lake = tmp_path / "lake"
    member = GroupMember(
        _raw(tmp_path, "a.csv"),
        pl.DataFrame({"v": [1]}),
        period=valor,  # type: ignore[arg-type]
    )
    _writer(lake).write_group("ds_2024", [member], partitions=PARTS)
    (entry,) = _entries(_path(lake)).values()
    assert entry["period"] == esperado


@pytest.mark.parametrize(
    "valor", ["2024-13", "2024-00", "2024-5", "24-05", "2024/05", "abc", 202405, ""]
)
def test_period_invalido_e_recusado(tmp_path: Path, valor: object) -> None:
    member = GroupMember(
        _raw(tmp_path, "a.csv"),
        pl.DataFrame({"v": [1]}),
        period=valor,  # type: ignore[arg-type]
    )
    with pytest.raises(ValueError, match="member period"):
        _writer(tmp_path / "lake").write_group("ds_2024", [member], partitions=PARTS)


def test_period_de_outro_ano_da_particao_e_recusado(tmp_path: Path) -> None:
    member = GroupMember(
        _raw(tmp_path, "a.csv"), pl.DataFrame({"v": [1]}), period="2023-12"
    )
    with pytest.raises(ValueError, match="not in the partition ano"):
        _writer(tmp_path / "lake").write_group("ds_2024", [member], partitions=PARTS)


def test_period_de_outro_mes_da_particao_e_recusado(tmp_path: Path) -> None:
    member = GroupMember(
        _raw(tmp_path, "a.csv"), pl.DataFrame({"v": [1]}), period="2024-06"
    )
    with pytest.raises(ValueError, match="not in the partition mes"):
        _writer(tmp_path / "lake", ["ano", "mes"]).write_group(
            "ds_2024", [member], partitions={"ano": "2024", "mes": "05"}
        )


def test_period_em_parte_dos_membros_e_recusado(tmp_path: Path) -> None:
    membros = [
        GroupMember(_raw(tmp_path, f"{n}.csv"), pl.DataFrame({"v": [1]}), period=p)
        for n, p in (("a", "2024-01"), ("b", None))
    ]
    with pytest.raises(ValueError, match="either every member has a period"):
        _writer(tmp_path / "lake").write_group("ds_2024", membros, partitions=PARTS)


# --- o período entra na decisão de pular --------------------------------------------


def test_period_diferente_ou_novo_reescreve_o_membro(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    w = _writer(lake)
    # arquivo gravado antes do campo: sem period
    w.write_group(
        "ds_2024",
        _sigtap_members(tmp_path, MESES, period=False),
        partitions=PARTS,
        member_stats=True,
    )
    com = _sigtap_members(tmp_path, MESES)
    sem = _sigtap_members(tmp_path, MESES, period=False)
    # sem declarar period, nada muda (não se compara)
    assert w.is_current_group("ds_2024", sem, partitions=PARTS, member_stats=True)
    # declarar o period de um arquivo antigo: desatualizado, reescreve uma vez
    assert not w.is_current_group("ds_2024", com, partitions=PARTS, member_stats=True)
    res = w.write_group("ds_2024", com, partitions=PARTS, member_stats=True)
    assert res.status == "converted" and len(res.written) == 3
    assert w.is_current_group("ds_2024", com, partitions=PARTS, member_stats=True)
    assert (
        w.write_group("ds_2024", com, partitions=PARTS, member_stats=True).status
        == "skipped"
    )
    # outro mês no mesmo arquivo de origem: o membro é reescrito
    trocado = [
        GroupMember(m.src, m.data, contract=m.contract, period="2024-12")
        if i == 0
        else m
        for i, m in enumerate(com)
    ]
    assert not w.is_current_group(
        "ds_2024", trocado, partitions=PARTS, member_stats=True
    )
    res = w.write_group("ds_2024", trocado, partitions=PARTS, member_stats=True)
    assert len(res.written) == 1 and len(res.kept) == 2


def test_dados_nao_mudam_com_o_period(tmp_path: Path) -> None:
    """O period só vai para o rodapé: as linhas e as colunas são as mesmas."""
    frames = {}
    for com in (True, False):
        lake = tmp_path / f"lake_{com}"
        _writer(lake).write_group(
            "ds_2024",
            _sigtap_members(tmp_path, MESES, period=com),
            partitions=PARTS,
            member_stats=True,
        )
        frames[com] = (
            scan_dataset(lake / "src" / "ds")
            .collect()
            .sort("competencia", "v", nulls_last=True)
        )
    assert frames[True].equals(frames[False])


# --- write_member -------------------------------------------------------------------


def test_write_member_grava_o_period_e_o_member_matches_o_compara(
    tmp_path: Path,
) -> None:
    lake = tmp_path / "lake"
    w = _writer(lake)
    src = _raw(tmp_path, "a.csv")
    kw = {"group_key": "ds_2024", "partitions": PARTS}
    w.write_member(pl.DataFrame({"v": [1, 2]}), src, period="2024-03", **kw)
    path = _path(lake)
    assert _footer(path)[META_MEMBER_PERIOD] == "1"
    (entry,) = _entries(path).values()
    assert entry["period"] == "2024-03"
    key = file_key(src)
    digest = sha256_file(src)
    assert member_matches(path, "ds_2024", key, digest, period="2024-03")
    assert member_matches(path, "ds_2024", key, digest, period="202403")
    assert not member_matches(path, "ds_2024", key, digest, period="2024-04")
    assert member_matches(path, "ds_2024", key, digest)
    # outro período: o membro é regravado
    res = w.write_member(pl.DataFrame({"v": [1, 2]}), src, period="2024-04", **kw)
    assert res.status == "converted"
    assert next(iter(_entries(path).values()))["period"] == "2024-04"
    # o mesmo: pulado
    res = w.write_member(pl.DataFrame({"v": [1, 2]}), src, period="2024-04", **kw)
    assert res.status == "skipped"


# --- o grupo final tem period em todos os membros ou em nenhum ----------------------


def _frame_v(n: int = 2) -> pl.DataFrame:
    return pl.DataFrame({"v": list(range(n))})


def _membros_simples(
    tmp_path: Path, meses: list[str], period: bool, **mudou: str
) -> list[GroupMember]:
    return [
        GroupMember(
            _raw(tmp_path, f"m{m}.csv", mudou.get(f"m{m}", f"m{m}")),
            _frame_v(),
            period=f"2024-{m}" if period else None,
        )
        for m in meses
    ]


def test_write_member_com_period_em_arquivo_sem_period_e_recusado(
    tmp_path: Path,
) -> None:
    """(a) Membros mantidos sem period + write_member com period: rodapé misto."""
    lake = tmp_path / "lake"
    w = _writer(lake)
    w.write_group(
        "ds_2024", _membros_simples(tmp_path, ["01", "02"], False), partitions=PARTS
    )
    antes = _path(lake).read_bytes()
    with pytest.raises(LakeError, match="mix members with a period"):
        w.write_member(
            _frame_v(),
            _raw(tmp_path, "m03.csv"),
            group_key="ds_2024",
            partitions=PARTS,
            period="2024-03",
        )
    assert _path(lake).read_bytes() == antes


def test_write_member_sem_period_em_arquivo_com_period_e_recusado(
    tmp_path: Path,
) -> None:
    lake = tmp_path / "lake"
    w = _writer(lake)
    w.write_group(
        "ds_2024",
        _membros_simples(tmp_path, ["01", "02"], True),
        partitions=PARTS,
        member_stats=True,
    )
    with pytest.raises(LakeError, match="mix members with a period"):
        w.write_member(
            _frame_v(),
            _raw(tmp_path, "m03.csv"),
            group_key="ds_2024",
            partitions=PARTS,
        )


def test_write_group_mantendo_membros_sem_period_e_recusado(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    w = _writer(lake)
    w.write_group(
        "ds_2024", _membros_simples(tmp_path, ["01", "02"], False), partitions=PARTS
    )
    # só o m03 vem agora, com period; m01 e m02 ficam (sem period): grupo misto
    with pytest.raises(LakeError, match="mix members with a period"):
        w.write_group(
            "ds_2024",
            _membros_simples(tmp_path, ["03"], True),
            partitions=PARTS,
            prune=False,
        )
    # com prune (o padrão) os ausentes saem: o grupo final é só o m03
    res = w.write_group(
        "ds_2024",
        _membros_simples(tmp_path, ["03"], True),
        partitions=PARTS,
    )
    assert res.status == "converted"
    assert [e["period"] for e in _entries(_path(lake)).values()] == ["2024-03"]


def test_period_none_contra_entrada_com_period_reescreve_todos(
    tmp_path: Path,
) -> None:
    """(b) Passar period=None a membros que o têm no rodapé os deixa desatualizados."""
    lake = tmp_path / "lake"
    w = _writer(lake)
    w.write_group(
        "ds_2024", _membros_simples(tmp_path, ["01", "02"], True), partitions=PARTS
    )
    sem = _membros_simples(tmp_path, ["01", "02"], False, m02="outro")
    assert not w.is_current_group("ds_2024", sem, partitions=PARTS)
    res = w.write_group("ds_2024", sem, partitions=PARTS)
    assert len(res.written) == 2 and not res.kept
    entries = _entries(_path(lake))
    assert all("period" not in e for e in entries.values())
    assert META_MEMBER_PERIOD not in _footer(_path(lake))


def test_write_member_period_grava_null_counts(tmp_path: Path) -> None:
    """(c) O perfil mensal precisa dos null_counts que o write_member não gravava."""
    lake = tmp_path / "lake"
    w = _writer(lake)
    for m, valores in (("01", [1, None, None]), ("02", [4, 5])):
        w.write_member(
            pl.DataFrame({"v": valores}, schema={"v": pl.Int64}),
            _raw(tmp_path, f"m{m}.csv"),
            group_key="ds_2024",
            partitions=PARTS,
            period=f"2024-{m}",
        )
    entries = _entries(_path(lake))
    assert sorted((e["period"], e["null_counts"]["v"]) for e in entries.values()) == [
        ("2024-01", 2),
        ("2024-02", 0),
    ]
    if hasattr(lake_profile, "META_MEMBER_PERIOD"):
        perfil = lake_profile.profile_from_lake(lake, "src", "ds").perfil
        assert perfil["periodos"] == ["2024-01", "2024-02"]
