"""``lake_build``: tasks per converter dataset, isolation, resume, interruption."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from collections import namedtuple
from pathlib import Path

import pytest
from lake_build_fakes import FakeConverter, GroupedConverter, count_calls

from quantilica.analytics import lake_build as lb
from quantilica.analytics.lake_build import (
    InsufficientDiskError,
    LakeBuildError,
    lake_build,
)


def _unico(achados) -> Path:
    """O único caminho de `achados`; falha se houver zero ou mais de um."""
    lista = sorted(achados)
    assert len(lista) == 1, lista
    return lista[0]


WINDOWS = sys.platform.startswith("win")
HERE = Path(__file__).parent


def _raw(tmp_path: Path, *folders: str) -> Path:
    root = tmp_path / "input"
    for folder in folders:
        (root / folder).mkdir(parents=True, exist_ok=True)
        (root / folder / "file.csv").write_text("a,b\n1,2\n")
    return root


def _all_lines(lake: Path) -> list[dict]:
    """Every line of the state files, closing lines included."""
    rows = []
    for run in lb._load_runs(lake / ".build"):  # oldest first
        rows += [json.loads(line) for line in run.path.read_text().splitlines()]
    return rows


def _task_lines(lake: Path) -> list[dict]:
    return [r for r in _all_lines(lake) if "event" not in r]


def _build(tmp_path: Path, converters: dict, **kwargs):
    kwargs.setdefault("workers", 2)
    kwargs.setdefault("prevent_sleep", False)
    return lake_build(
        tmp_path / "input", tmp_path / "lake", converters=converters, **kwargs
    )


def test_tasks_follow_converter_dataset_ids_not_folder_names(tmp_path):
    # Regressão: o id do dataset difere do nome da pasta da fonte.
    control = tmp_path / "control"
    _raw(tmp_path, "alpha", "docs")
    conv = FakeConverter("alpha", ["aero-helideck", "resgates", "alpha"], control)

    summary = _build(tmp_path, {"alpha": conv})

    assert not summary.has_errors
    assert summary.sources["alpha"].converted == 3
    for ds in ("aero-helideck", "resgates", "alpha"):
        assert (tmp_path / "lake" / "alpha" / ds / "part.txt").exists()
        assert count_calls(control, "alpha", ds) == 1
    # Pasta sem conversor: ignorada, não é erro.
    assert summary.ignored_sources == {"docs": "no converter"}
    assert "docs" not in summary.sources


def test_build_leaves_other_folders_of_the_lake_root_alone(tmp_path):
    # O lake pode guardar o retrato do ledger ao lado das fontes.
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    lake = tmp_path / "lake"
    (lake / "ledger").mkdir(parents=True)
    snapshot = lake / "ledger" / "ledger-vigente-latest.jsonl.gz"
    snapshot.write_bytes(b"retrato")
    conv = FakeConverter("src", ["a"], control)

    summary = _build(tmp_path, {"src": conv})
    again = _build(tmp_path, {"src": conv})

    assert not summary.has_errors and not again.has_errors
    assert list(summary.sources) == ["src"]
    assert snapshot.read_bytes() == b"retrato"
    assert sorted(p.name for p in lake.iterdir()) == [".build", "ledger", "src"]


def test_failures_are_isolated_recorded_and_retried(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    behaviors = {
        "raises": "raise",
        "crash": "exit",
        "memory": "memory",
        "partial": "errors",
    }
    conv = FakeConverter(
        "src",
        ["good-1", "raises", "crash", "memory", "partial", "good-2"],
        control,
        behaviors,
    )

    summary = _build(tmp_path, {"src": conv})

    assert summary.has_errors
    sums = summary.sources["src"]
    assert sums.tasks_ok == 2 and sums.tasks_failed == 4
    assert sorted(sums.failed_datasets) == ["crash", "memory", "partial", "raises"]
    by_ds = {r["dataset"]: r for r in _task_lines(tmp_path / "lake")}
    assert {d: r["status"] for d, r in by_ds.items()} == {
        "good-1": "ok",
        "good-2": "ok",
        "raises": "erro",
        "crash": "erro",
        "memory": "erro",
        "partial": "erro",
    }
    assert "ValueError: boom in raises" in by_ds["raises"]["message"]
    assert "MemoryError" in by_ds["memory"]["message"]
    assert "code 1" in by_ds["crash"]["message"]
    assert by_ds["partial"]["errors"] == 2 and by_ds["partial"]["converted"] == 1
    assert "bad file a.csv" in by_ds["partial"]["message"]
    assert set(by_ds["good-1"]) >= {
        "run_id", "source", "dataset", "started_at", "finished_at", "seconds",
        "status", "converted", "skipped", "errors", "message",
    }  # fmt: skip
    assert by_ds["good-1"]["converted"] == 1 and by_ds["good-1"]["errors"] == 0

    # As quatro falhas ficaram registradas numa execução fechada, com erros.
    (closing,) = [r for r in _all_lines(tmp_path / "lake") if "event" in r]
    assert closing["event"] == "run_complete"
    assert closing["tasks"] == 6 and closing["failed"] == 4

    # retry_errors refaz só as que falharam (agora corrigidas), numa execução nova.
    fixed = FakeConverter("src", conv.datasets(), control)
    retried = _build(tmp_path, {"src": fixed}, retry_errors=True)
    assert not retried.has_errors
    assert not retried.resumed_run and retried.run_id != summary.run_id
    assert retried.sources["src"].tasks_ok == 4
    assert retried.sources["src"].tasks_already_done == 2
    assert count_calls(control, "src", "good-1") == 1
    assert count_calls(control, "src", "raises") == 2
    # Sem erros na execução mais recente, retry_errors não tem o que refazer.
    nothing = _build(tmp_path, {"src": fixed}, retry_errors=True)
    assert not nothing.has_errors and nothing.sources["src"].tasks_ok == 0
    assert count_calls(control, "src", "raises") == 2


def test_force_redoes_everything(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b"], control)
    _build(tmp_path, {"src": conv})
    _build(tmp_path, {"src": conv}, force=True)
    assert count_calls(control, "src", "a") == 2
    forced = [
        json.loads(p.read_text())["force"] for p in (control / "calls").glob("*.json")
    ]
    assert sorted(forced) == [False, False, True, True]


def test_sources_selection(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "one", "two", "bare")
    convs = {
        "one": FakeConverter("one", ["one"], control),
        "two": FakeConverter("two", ["two"], control),
    }
    summary = _build(tmp_path, convs, sources=["two"])
    assert list(summary.sources) == ["two"]
    assert count_calls(control, "one", "one") == 0
    with pytest.raises(LakeBuildError, match="no converter"):
        _build(tmp_path, convs, sources=["bare"])
    with pytest.raises(LakeBuildError, match="not found"):
        _build(tmp_path, convs, sources=["nope"])
    with pytest.raises(LakeBuildError, match="not found"):
        lake_build(tmp_path / "missing", tmp_path / "lake", converters=convs)


def test_if_converter_older_reaches_the_task_through_the_environment(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("QUANTILICA_IF_CONVERTER_OLDER", raising=False)
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["d"], control, {"d": "env"})

    _build(tmp_path, {"src": conv}, if_converter_older=True)

    seen = json.loads((control / "env-d.json").read_text())
    assert seen["QUANTILICA_IF_CONVERTER_OLDER"] == "1"
    assert "QUANTILICA_IF_CONVERTER_OLDER" not in os.environ  # the parent's is intact


def test_if_converter_older_false_overrides_the_parents_environment(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("QUANTILICA_IF_CONVERTER_OLDER", "1")
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["d"], control, {"d": "env"})

    _build(tmp_path, {"src": conv}, if_converter_older=False)

    seen = json.loads((control / "env-d.json").read_text())
    assert seen["QUANTILICA_IF_CONVERTER_OLDER"] is None
    assert os.environ["QUANTILICA_IF_CONVERTER_OLDER"] == "1"  # the parent's is intact


def test_converter_by_import_path_and_resources_reach_the_task(tmp_path, monkeypatch):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["d"], control, {"d": "env"})
    scratch = tmp_path / "scratch"

    _build(tmp_path, {"src": conv}, memory="3GB", threads=2, scratch=scratch)

    seen = json.loads((control / "env-d.json").read_text())
    assert seen == {
        "QUANTILICA_DUCKDB_MEMORY": "3GB",
        "QUANTILICA_DUCKDB_THREADS": "2",
        "QUANTILICA_LAKE_SCRATCH": str(scratch),
        "QUANTILICA_IF_CONVERTER_OLDER": None,
    }
    # O ambiente do pai fica intacto.
    assert os.environ.get("QUANTILICA_DUCKDB_MEMORY") != "3GB"

    # Referência "pacote.módulo:atributo", resolvida no processo da tarefa.
    monkeypatch.setenv("LAKE_BUILD_FAKE_CONTROL", str(control))
    summary = _build(tmp_path, {"src": "lake_build_fakes:IMPORTABLE"}, force=True)
    assert not summary.has_errors
    assert count_calls(control, "src", "d") == 2


# --- pré-checagem de disco ---------------------------------------------------

_Usage = namedtuple("_Usage", "total used free")


def _fake_disk(monkeypatch, free: int) -> None:
    monkeypatch.setattr(
        lb.shutil, "disk_usage", lambda path: _Usage(10**13, 10**13 - free, free)
    )


def test_disk_precheck_blocks_before_converting(tmp_path, monkeypatch):
    control = tmp_path / "control"
    raw = _raw(tmp_path, "src")
    (raw / "src" / "big.bin").write_bytes(b"x" * 10_000)
    conv = FakeConverter("src", ["a"], control)
    _fake_disk(monkeypatch, free=1_000)

    with pytest.raises(InsufficientDiskError, match="not enough free space"):
        _build(tmp_path, {"src": conv}, disk_factor=1.0, scratch_factor=0.0)
    assert count_calls(control, "src", "a") == 0
    assert not (tmp_path / "lake" / ".build").exists()

    # A margem do fator: 10 KB * 0,05 = ~500 B cabem em 1000 B.
    summary = _build(tmp_path, {"src": conv}, disk_factor=0.05, scratch_factor=0.0)
    assert not summary.has_errors


def test_disk_precheck_can_be_ignored_and_counts_scratch(tmp_path, monkeypatch):
    control = tmp_path / "control"
    raw = _raw(tmp_path, "src")
    (raw / "src" / "big.bin").write_bytes(b"x" * 10_000)
    conv = FakeConverter("src", ["a"], control)
    _fake_disk(monkeypatch, free=1_000)

    # Lake e scratch no mesmo volume: as duas estimativas se somam (500 + 500 > 900).
    _fake_disk(monkeypatch, free=900)
    with pytest.raises(InsufficientDiskError, match="lake \\+ scratch"):
        _build(
            tmp_path,
            {"src": conv},
            disk_factor=0.05,
            scratch_factor=0.05,
            scratch=tmp_path / "scratch",
        )
    summary = _build(
        tmp_path,
        {"src": conv},
        disk_factor=0.05,
        scratch_factor=0.05,
        check_disk=False,
    )
    assert not summary.has_errors


def _two_volumes(monkeypatch, other: Path, *, free_here: int, free_other: int):
    """Dois volumes: tudo sob ``other`` está num volume à parte."""

    def volume(path):
        return (
            "other" if Path(path).resolve().is_relative_to(other.resolve()) else "main"
        )

    def usage(path):
        free = free_other if volume(path) == "other" else free_here
        return _Usage(10**13, 10**13 - free, free)

    monkeypatch.setattr(lb, "_volume_of", volume)
    monkeypatch.setattr(lb.shutil, "disk_usage", usage)


def _linked_source(tmp_path: Path, name: str, size: int) -> tuple[Path, Path]:
    """Raw de ``name`` com ``size`` bytes e a pasta da fonte no lake como link."""
    raw = _raw(tmp_path, name)
    (raw / name / "big.bin").write_bytes(b"x" * size)
    target = tmp_path / "volume-b" / name
    target.mkdir(parents=True)
    lake = tmp_path / "lake"
    lake.mkdir(exist_ok=True)
    (lake / name).symlink_to(target, target_is_directory=True)
    return raw, target


@pytest.mark.skipif(WINDOWS, reason="link simbólico exige privilégio no Windows")
def test_disk_precheck_follows_source_links_to_their_volume(tmp_path, monkeypatch):
    control = tmp_path / "control"
    _linked_source(tmp_path, "linked", 10_000)
    _raw(tmp_path, "plain")
    (tmp_path / "input" / "plain" / "big.bin").write_bytes(b"x" * 1_000)
    convs = {
        "linked": FakeConverter("linked", ["a"], control),
        "plain": FakeConverter("plain", ["a"], control),
    }
    # O volume do lake só comporta a fonte pequena; o link vai para um volume
    # folgado. A estimativa total (11 KB) nunca caberia no volume do lake.
    _two_volumes(monkeypatch, tmp_path / "volume-b", free_here=2_000, free_other=20_000)

    summary = _build(tmp_path, convs, disk_factor=1.0, scratch_factor=0.0)

    assert not summary.has_errors
    assert (tmp_path / "volume-b" / "linked" / "a" / "part.txt").exists()


@pytest.mark.skipif(WINDOWS, reason="link simbólico exige privilégio no Windows")
def test_disk_precheck_names_the_volume_that_does_not_fit(tmp_path, monkeypatch):
    control = tmp_path / "control"
    _linked_source(tmp_path, "linked", 10_000)
    conv = FakeConverter("linked", ["a"], control)
    other = tmp_path / "volume-b"
    # O volume do lake está vazio de problemas; o do link não comporta a fonte.
    _two_volumes(monkeypatch, other, free_here=10**12, free_other=5_000)

    with pytest.raises(InsufficientDiskError) as caught:
        _build(tmp_path, {"linked": conv}, disk_factor=1.0, scratch_factor=0.0)

    message = str(caught.value)
    assert str(other / "linked") in message
    assert "sources: linked" in message
    assert count_calls(control, "linked", "a") == 0


@pytest.mark.skipif(WINDOWS, reason="link simbólico exige privilégio no Windows")
def test_disk_precheck_counts_scratch_on_its_own_volume(tmp_path, monkeypatch):
    raw = _raw(tmp_path, "src")
    (raw / "src" / "big.bin").write_bytes(b"x" * 10_000)
    scratch = tmp_path / "volume-b" / "scratch"
    scratch.mkdir(parents=True)
    # O lake cabe (10 KB em 10 KB); o scratch (5 KB) não cabe no seu volume.
    _two_volumes(monkeypatch, tmp_path / "volume-b", free_here=10_000, free_other=4_000)

    with pytest.raises(InsufficientDiskError, match="for scratch on .*volume-b"):
        lb._check_disk(tmp_path / "lake", scratch, {"src": 10_000}, 1.0, 0.5)
    # Sem scratch próprio, o scratch soma ao volume da fonte (10 KB + 5 KB > 10 KB).
    with pytest.raises(InsufficientDiskError, match="lake \\+ scratch"):
        lb._check_disk(tmp_path / "lake", None, {"src": 10_000}, 1.0, 0.5)


@pytest.mark.skipif(WINDOWS, reason="link simbólico exige privilégio no Windows")
def test_disk_precheck_sums_sources_that_share_a_linked_volume(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    lake.mkdir()
    shared = tmp_path / "volume-b"
    for name in ("one", "two"):
        (shared / name).mkdir(parents=True)
        (lake / name).symlink_to(shared / name, target_is_directory=True)
    _two_volumes(monkeypatch, shared, free_here=10**12, free_other=15_000)

    lb._check_disk(lake, None, {"one": 7_000}, 1.0, 0.0)
    with pytest.raises(InsufficientDiskError, match="sources: one, two"):
        lb._check_disk(lake, None, {"one": 7_000, "two": 9_000}, 1.0, 0.0)


def test_disk_precheck_skipped_when_nothing_is_pending(tmp_path, monkeypatch):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a"], control)
    _build(tmp_path, {"src": conv})
    _fake_disk(monkeypatch, free=0)
    # Nada com erro na execução mais recente: nada pendente, sem checar o disco.
    assert not _build(tmp_path, {"src": conv}, retry_errors=True).has_errors


# --- interrupção -------------------------------------------------------------


def _pid_alive(pid: int) -> bool:
    if WINDOWS:
        out = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
            capture_output=True,
            text=True,
            check=False,
        ).stdout
        return str(pid) in out
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    try:  # zumbi sem init que o colha conta como morto
        stat = Path(f"/proc/{pid}/stat").read_text()
        return stat.rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return True


def _wait_for(condition, timeout: float = 60.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.1)
    return False


_INTERRUPTS = (
    [("ctrl-break", None)]
    if WINDOWS
    else [("sigint", signal.SIGINT), ("sigterm", signal.SIGTERM)]
)


@pytest.mark.parametrize(("label", "sig"), _INTERRUPTS, ids=[i[0] for i in _INTERRUPTS])
def test_interrupt_ends_whole_process_tree_and_resume_skips_done(tmp_path, label, sig):
    control = tmp_path / "control"
    lake = tmp_path / "lake"
    _raw(tmp_path, "slow")
    kwargs = (
        {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
        if WINDOWS
        else {"start_new_session": True}
    )
    # Arquivo, não pipe: um neto órfão seguraria o pipe e travaria o teste.
    log = (tmp_path / "driver.log").open("w")
    driver = subprocess.Popen(
        [
            sys.executable,
            str(HERE / "lake_build_driver.py"),
            str(tmp_path / "input"),
            str(lake),
            str(control),
        ],
        cwd=tmp_path,
        stderr=log,
        **kwargs,
    )
    pids = control / "pids"
    try:
        # "a" terminou (linha no JSONL) e "b" está pendurada com um neto.
        assert _wait_for(
            lambda: (
                (pids / "b.grandchild").exists()
                and (pids / "b.task").exists()
                and any(r["dataset"] == "a" for r in _task_lines(lake))
            )
        ), "the build did not reach the hanging task"
        task_pid = int((pids / "b.task").read_text())
        grandchild_pid = int((pids / "b.grandchild").read_text())
        assert _pid_alive(task_pid) and _pid_alive(grandchild_pid)

        driver.send_signal(signal.CTRL_BREAK_EVENT if WINDOWS else sig)
        driver.wait(timeout=60)
    finally:
        if driver.poll() is None:
            driver.kill()
        driver.wait()
        log.close()

    assert driver.returncode != 0
    assert _wait_for(
        lambda: not _pid_alive(task_pid) and not _pid_alive(grandchild_pid), 15
    ), "orphan process left behind"
    assert not _pid_alive(driver.pid)

    # Só "a" está registrada; "b" ficou sem linha e a execução sem fechamento.
    assert [(r["dataset"], r["status"]) for r in _all_lines(lake)] == [("a", "ok")]

    # Retomada: "a" não é refeita, "b" (agora sem travar) é convertida.
    conv = FakeConverter("slow", ["a", "b"], control)
    summary = lake_build(
        tmp_path / "input",
        lake,
        workers=2,
        converters={"slow": conv},
        check_disk=False,
        prevent_sleep=False,
    )
    assert not summary.has_errors
    assert summary.resumed_run and "resumed" in summary.format()
    assert summary.sources["slow"].tasks_already_done == 1
    assert summary.sources["slow"].tasks_ok == 1
    assert count_calls(control, "slow", "a") == 1
    assert count_calls(control, "slow", "b") == 2
    # Mesmo arquivo; só agora ganha a linha de fechamento.
    assert len(list((lake / ".build").glob("*.jsonl"))) == 1
    assert _all_lines(lake)[-1]["event"] == "run_complete"


def test_truncated_state_line_is_ignored(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b"], control)
    _build(tmp_path, {"src": conv})
    lake = tmp_path / "lake"
    state = _unico((lake / ".build").glob("*.jsonl"))
    # Queda de energia no meio do fechamento: a linha fica pela metade.
    lines = state.read_text().splitlines()
    state.write_text("\n".join(lines[:-1]) + '\n{"run_id": "x", "event": "run_co')
    summary = _build(tmp_path, {"src": conv})
    assert summary.resumed_run and summary.sources["src"].tasks_already_done == 2
    assert count_calls(control, "src", "a") == 1
    # O fechamento novo não colou na linha pela metade.
    last = state.read_text().splitlines()[-1]
    assert json.loads(last)["event"] == "run_complete"


# --- execuções: fechamento, retomada, nova execução --------------------------


def test_complete_run_writes_closing_line_and_next_run_redoes_all_tasks(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b"], control)

    first = _build(tmp_path, {"src": conv})

    assert not first.resumed_run
    lines = _all_lines(tmp_path / "lake")
    assert [r.get("event") for r in lines] == [None, None, "run_complete"]
    closing = lines[-1]
    assert closing["run_id"] == first.run_id
    assert closing["tasks"] == 2 and closing["failed"] == 0
    assert closing["finished_at"] >= lines[0]["finished_at"]
    assert set(closing) == {"run_id", "event", "finished_at", "tasks", "failed"}

    # Chegam versões novas do bruto: nova execução roda tudo (o conversor decide).
    second = _build(tmp_path, {"src": conv})
    assert not second.resumed_run
    assert second.run_id != first.run_id
    assert "resumed" not in second.format()
    assert second.sources["src"].tasks_ok == 2
    assert second.sources["src"].tasks_already_done == 0
    assert count_calls(control, "src", "a") == 2
    assert count_calls(control, "src", "b") == 2
    assert len(list((tmp_path / "lake" / ".build").glob("*.jsonl"))) == 2


def _interrupt_last_run(lake: Path) -> Path:
    """Simulate an interruption: drop the closing line of the newest run."""
    state = lb._load_runs(lake / ".build")[-1].path
    lines = state.read_text().splitlines()
    assert json.loads(lines[-1])["event"] == "run_complete"
    state.write_text("\n".join(lines[:-1]) + "\n")
    return state


def test_interrupted_run_resumes_same_run_and_skips_ok_tasks(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b", "c"], control)
    first = _build(tmp_path, {"src": conv})
    state = _interrupt_last_run(tmp_path / "lake")
    # "c" não chegou a ser registrada.
    kept = [ln for ln in state.read_text().splitlines() if '"dataset": "c"' not in ln]
    state.write_text("\n".join(kept) + "\n")

    resumed = _build(tmp_path, {"src": conv})

    assert resumed.resumed_run
    assert resumed.run_id == first.run_id and resumed.state_file == state
    assert "resumed" in resumed.format()
    assert resumed.sources["src"].tasks_already_done == 2
    assert resumed.sources["src"].tasks_ok == 1
    assert count_calls(control, "src", "a") == 1
    assert count_calls(control, "src", "c") == 2
    lines = _all_lines(tmp_path / "lake")
    assert lines[-1]["event"] == "run_complete" and lines[-1]["tasks"] == 3
    assert len(list((tmp_path / "lake" / ".build").glob("*.jsonl"))) == 1
    # Fechada, a seguinte volta a ser uma execução nova.
    assert not _build(tmp_path, {"src": conv}).resumed_run


def test_retry_errors_redoes_only_failures_of_latest_run(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    bad = FakeConverter("src", ["a", "b", "c"], control, {"b": "raise"})
    _build(tmp_path, {"src": bad})
    good = FakeConverter("src", ["a", "b", "c"], control)
    # Uma execução anterior com erro não conta: só a mais recente.
    _build(tmp_path, {"src": good})
    assert count_calls(control, "src", "a") == 2

    retried = _build(tmp_path, {"src": bad}, retry_errors=True)
    assert not retried.has_errors  # a mais recente não tinha erros
    assert count_calls(control, "src", "b") == 2

    _build(tmp_path, {"src": bad})  # nova execução: "b" falha de novo
    calls_b = count_calls(control, "src", "b")
    calls_a = count_calls(control, "src", "a")
    retried = _build(tmp_path, {"src": good}, retry_errors=True)
    assert retried.sources["src"].tasks_ok == 1
    assert retried.sources["src"].tasks_already_done == 2
    assert count_calls(control, "src", "b") == calls_b + 1
    assert count_calls(control, "src", "a") == calls_a
    closing = _all_lines(tmp_path / "lake")[-1]
    assert closing["tasks"] == 1 and closing["failed"] == 0


def test_retry_errors_on_interrupted_run_adds_unrecorded_tasks(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    bad = FakeConverter("src", ["a", "b", "c"], control, {"b": "raise"})
    first = _build(tmp_path, {"src": bad})
    state = _interrupt_last_run(tmp_path / "lake")
    kept = [ln for ln in state.read_text().splitlines() if '"dataset": "c"' not in ln]
    state.write_text("\n".join(kept) + "\n")
    good = FakeConverter("src", ["a", "b", "c"], control)

    # Sem retry_errors a retomada deixa a falha quieta (e a reporta).
    plain = _build(tmp_path, {"src": bad})
    assert plain.resumed_run and plain.has_errors
    assert plain.previous_failures == [("src", "b")]
    assert count_calls(control, "src", "b") == 1
    assert _all_lines(tmp_path / "lake")[-1]["failed"] == 1

    _interrupt_last_run(tmp_path / "lake")
    retried = _build(tmp_path, {"src": good}, retry_errors=True)
    assert retried.resumed_run and retried.run_id == first.run_id
    assert not retried.has_errors
    assert count_calls(control, "src", "b") == 2
    assert count_calls(control, "src", "a") == 1


def test_force_starts_a_new_run_even_after_interruption(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b"], control)
    first = _build(tmp_path, {"src": conv})
    _interrupt_last_run(tmp_path / "lake")

    forced = _build(tmp_path, {"src": conv}, force=True)

    assert not forced.resumed_run and forced.run_id != first.run_id
    assert count_calls(control, "src", "a") == 2
    assert _all_lines(tmp_path / "lake")[-1]["run_id"] == forced.run_id


def _forced_flags(control: Path, dataset: str) -> list[bool]:
    return sorted(
        json.loads(p.read_text())["force"]
        for p in (control / "calls").glob(f"src__{dataset}__*.json")
    )


def _interrupted_forced_run(tmp_path: Path, conv, **kwargs):
    """A ``force`` run of a, b, c cut after a and b (c has no line, no closing)."""
    first = _build(tmp_path, {"src": conv}, force=True, **kwargs)
    state = _interrupt_last_run(tmp_path / "lake")
    kept = [ln for ln in state.read_text().splitlines() if '"dataset": "c"' not in ln]
    state.write_text("\n".join(kept) + "\n")
    return first, state


def test_force_run_records_force_in_its_header(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a"], control)

    forced = _build(tmp_path, {"src": conv}, force=True)
    plain = _build(tmp_path, {"src": conv})

    assert forced.force and not plain.force
    first_line = forced.state_file.read_text().splitlines()[0]
    header = json.loads(first_line)
    assert header["event"] == "run_start" and header["force"] is True
    assert header["run_id"] == forced.run_id
    assert "run_start" not in plain.state_file.read_text()
    assert lb.RESUMES_FORCED_RUN is True


def test_force_without_run_id_never_resumes_and_starts_a_new_run(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b", "c"], control)
    first, state = _interrupted_forced_run(tmp_path, conv)

    forced = _build(tmp_path, {"src": conv}, force=True)

    assert not forced.resumed_run and forced.force
    assert forced.run_id != first.run_id and forced.state_file != state
    assert forced.sources["src"].tasks_ok == 3
    assert forced.sources["src"].tasks_already_done == 0
    assert _forced_flags(control, "a") == [True, True]  # redone from scratch
    # The interrupted run is left as it was: still without a closing line.
    old = next(
        r
        for r in lb._load_runs(tmp_path / "lake" / ".build")
        if r.run_id == first.run_id
    )
    assert not old.complete and set(old.status) == {("src", "a"), ("src", "b")}


def test_force_without_run_id_after_unforced_interruption_starts_a_new_run(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b"], control)
    first = _build(tmp_path, {"src": conv})
    _interrupt_last_run(tmp_path / "lake")

    forced = _build(tmp_path, {"src": conv}, force=True)

    assert not forced.resumed_run and forced.run_id != first.run_id


def test_interrupted_force_run_resumes_by_run_id_with_force(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b", "c"], control)
    _interrupted_forced_run(tmp_path, conv, run_id="mine")

    resumed = _build(tmp_path, {"src": conv}, force=True, run_id="mine")

    assert resumed.resumed_run and resumed.run_id == "mine" and resumed.force
    assert _forced_flags(control, "a") == [True]
    assert _forced_flags(control, "c") == [True, True]


@pytest.mark.parametrize("by_run_id", [False, True])
def test_interrupted_force_run_resumed_without_force_keeps_force(tmp_path, by_run_id):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b", "c"], control)
    first, _ = _interrupted_forced_run(tmp_path, conv)

    kwargs = {"run_id": first.run_id} if by_run_id else {}
    resumed = _build(tmp_path, {"src": conv}, **kwargs)

    assert resumed.resumed_run and resumed.force
    assert resumed.run_id == first.run_id
    assert _forced_flags(control, "a") == [True]
    assert _forced_flags(control, "c") == [True, True]


def test_complete_force_run_with_same_run_id_is_still_rejected(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a"], control)
    _build(tmp_path, {"src": conv}, force=True, run_id="mine")

    with pytest.raises(LakeBuildError, match="already exists"):
        _build(tmp_path, {"src": conv}, force=True, run_id="mine")
    with pytest.raises(LakeBuildError, match="already exists"):
        _build(tmp_path, {"src": conv}, run_id="mine")


def test_force_with_run_id_of_unforced_interrupted_run_is_rejected(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a"], control)
    _build(tmp_path, {"src": conv}, run_id="mine")
    _interrupt_last_run(tmp_path / "lake")

    with pytest.raises(LakeBuildError, match="already exists"):
        _build(tmp_path, {"src": conv}, force=True, run_id="mine")
    # Without force it is still resumed, as before.
    assert _build(tmp_path, {"src": conv}, run_id="mine").resumed_run


def test_run_without_the_header_field_counts_as_not_forced(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b"], control)
    first = _build(tmp_path, {"src": conv})
    state = _interrupt_last_run(tmp_path / "lake")
    # A header from an older or hand-made file, with no ``force`` field.
    header = {"run_id": first.run_id, "event": "run_start", "started_at": "2026-01-01"}
    state.write_text(json.dumps(header) + "\n" + state.read_text())
    assert not lb._load_runs(tmp_path / "lake" / ".build")[-1].force

    forced = _build(tmp_path, {"src": conv}, force=True)  # not resumed: new run

    assert not forced.resumed_run and forced.force and forced.run_id != first.run_id
    assert _forced_flags(control, "a") == [False, True]


def test_interrupted_run_without_force_keeps_resuming_without_force(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b", "c"], control)
    first = _build(tmp_path, {"src": conv})
    state = _interrupt_last_run(tmp_path / "lake")
    state.write_text(
        "\n".join(ln for ln in state.read_text().splitlines() if '"c"' not in ln) + "\n"
    )

    resumed = _build(tmp_path, {"src": conv})

    assert resumed.resumed_run and not resumed.force
    assert resumed.run_id == first.run_id
    assert "(force)" not in resumed.format()
    assert _forced_flags(control, "c") == [False, False]


def test_new_run_id_starts_a_new_force_run_despite_interrupted_force_run(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b", "c"], control)
    first, _ = _interrupted_forced_run(tmp_path, conv)

    fresh = _build(tmp_path, {"src": conv}, force=True, run_id="recomeco")

    assert not fresh.resumed_run and fresh.force and fresh.run_id == "recomeco"
    assert fresh.sources["src"].tasks_ok == 3
    assert _forced_flags(control, "a") == [True, True]
    assert json.loads(fresh.state_file.read_text().splitlines()[0])["force"] is True
    # The earlier run was left as it was: still unfinished.
    old = next(
        r
        for r in lb._load_runs(tmp_path / "lake" / ".build")
        if r.run_id == first.run_id
    )
    assert not old.complete


def test_header_only_force_run_is_the_latest_and_is_resumed(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a"], control)
    _build(tmp_path, {"src": conv})  # an older, complete run
    lake = tmp_path / "lake"
    stub = lake / ".build" / "zz-forced.jsonl"
    stub.write_text(
        json.dumps(
            {
                "run_id": "zz-forced",
                "event": "run_start",
                "force": True,
                "started_at": "2999-01-01T00:00:00+00:00",
            }
        )
        + "\n"
    )

    resumed = _build(tmp_path, {"src": conv})

    assert resumed.resumed_run and resumed.run_id == "zz-forced" and resumed.force
    assert _forced_flags(control, "a") == [False, True]


def test_legacy_state_without_closing_line_is_resumed(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b"], control)
    lake = tmp_path / "lake"
    legacy = lake / ".build" / "20260101T000000Z.jsonl"
    legacy.parent.mkdir(parents=True)
    legacy.write_text(
        json.dumps(
            {
                "run_id": "20260101T000000Z",
                "source": "src",
                "dataset": "a",
                "started_at": "2026-01-01T00:00:00+00:00",
                "finished_at": "2026-01-01T00:00:05+00:00",
                "seconds": 5.0,
                "status": "ok",
                "converted": 1,
                "skipped": 0,
                "errors": 0,
                "message": None,
            }
        )  # fmt: skip
        + "\n"
    )

    summary = _build(tmp_path, {"src": conv})

    assert summary.resumed_run and summary.run_id == "20260101T000000Z"
    assert summary.sources["src"].tasks_already_done == 1
    assert count_calls(control, "src", "a") == 0
    assert count_calls(control, "src", "b") == 1
    assert _all_lines(lake)[-1]["event"] == "run_complete"


def test_interruption_writes_no_closing_line(tmp_path, monkeypatch):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a", "b"], control)

    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(lb, "_run", interrupted)
    with pytest.raises(KeyboardInterrupt):
        _build(tmp_path, {"src": conv})
    assert not any("event" in r for r in _all_lines(tmp_path / "lake"))


def test_explicit_run_id_resumes_unfinished_and_rejects_finished(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["a"], control)
    _build(tmp_path, {"src": conv}, run_id="mine")
    with pytest.raises(LakeBuildError, match="already exists"):
        _build(tmp_path, {"src": conv}, run_id="mine")
    _interrupt_last_run(tmp_path / "lake")
    assert _build(tmp_path, {"src": conv}, run_id="mine").resumed_run


def test_quick_successive_runs_keep_chronological_order(tmp_path):
    # Execuções no mesmo segundo ganham sufixo "-2", "-3"...; a mais recente
    # tem de ser a de maior sufixo (e "-10" depois de "-9").
    runs = [
        lb._RunState(run_id=rid, path=Path(rid), last_time="2026-01-01T00:00:00+00:00")
        for rid in ("20260101T000000Z-10", "20260101T000000Z-2", "20260101T000000Z")
    ]
    ordered = [r.run_id for r in sorted(runs, key=lb._run_order)]
    assert ordered == ["20260101T000000Z", "20260101T000000Z-2", "20260101T000000Z-10"]


# --- keep_awake --------------------------------------------------------------


class _FakePopen:
    instances: list[_FakePopen] = []

    def __init__(self, cmd, **kwargs):
        self.cmd = cmd
        self.terminated = False
        self._exit = None
        _FakePopen.instances.append(self)

    def poll(self):
        return self._exit

    def terminate(self):
        self.terminated = True
        self._exit = 0

    def wait(self, timeout=None):
        return 0

    def kill(self):
        self._exit = -9


@pytest.fixture
def fake_popen(monkeypatch):
    _FakePopen.instances = []
    monkeypatch.setattr(subprocess, "Popen", _FakePopen)
    monkeypatch.setattr(lb.time, "sleep", lambda s: None)
    return _FakePopen.instances


def test_keep_awake_linux_uses_systemd_inhibit(monkeypatch, fake_popen):
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(lb.shutil, "which", lambda name: "/usr/bin/" + name)
    with lb.keep_awake():
        assert len(fake_popen) == 1
        assert fake_popen[0].cmd[0] == "systemd-inhibit"
        assert str(os.getpid()) in fake_popen[0].cmd
        assert not fake_popen[0].terminated
    assert fake_popen[0].terminated


def test_keep_awake_macos_uses_caffeinate(monkeypatch, fake_popen):
    monkeypatch.setattr(sys, "platform", "darwin")
    with lb.keep_awake():
        assert fake_popen[0].cmd == ["caffeinate", "-i", "-w", str(os.getpid())]
    assert fake_popen[0].terminated


def test_keep_awake_without_tool_only_warns(monkeypatch, fake_popen, caplog):
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(lb.shutil, "which", lambda name: None)
    with caplog.at_level("WARNING", logger="quantilica.analytics.lake_build"):
        with lb.keep_awake():
            pass
    assert not fake_popen
    assert "no way to block suspension" in caplog.text


def test_keep_awake_helper_failing_at_once_only_warns(monkeypatch, fake_popen, caplog):
    monkeypatch.setattr(sys, "platform", "darwin")

    class Dead(_FakePopen):
        def __init__(self, cmd, **kwargs):
            super().__init__(cmd, **kwargs)
            self._exit = 1

    monkeypatch.setattr(subprocess, "Popen", Dead)
    with caplog.at_level("WARNING", logger="quantilica.analytics.lake_build"):
        with lb.keep_awake():
            pass
    assert "exited at once" in caplog.text


def test_keep_awake_windows_sets_and_restores_execution_state(monkeypatch):
    calls: list[int] = []

    class Kernel32:
        @staticmethod
        def SetThreadExecutionState(flags):
            calls.append(flags)

    class Windll:
        kernel32 = Kernel32()

    import ctypes

    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr(ctypes, "windll", Windll(), raising=False)
    with lb.keep_awake():
        assert calls == [0x80000000 | 0x00000001]
    assert calls == [0x80000000 | 0x00000001, 0x80000000]


# --- datasets and profiles ----------------------------------------------------


def test_lake_build_datasets_filter(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["ds_a", "ds_b", "ds_c"], control)

    summary = _build(tmp_path, {"src": conv}, datasets=["ds_b"])
    assert not summary.has_errors
    assert count_calls(control, "src", "ds_a") == 0
    assert count_calls(control, "src", "ds_b") == 1
    assert count_calls(control, "src", "ds_c") == 0


# --- build units: a group and its variants are one task -----------------------

UNITS = {
    "grp": ["grp", "grp-a", "grp-b"],
    "solo": ["solo"],
}


def test_build_units_plan_one_task_per_unit_not_per_dataset(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = GroupedConverter("src", UNITS, control)

    summary = _build(tmp_path, {"src": conv}, force=True)

    assert not summary.has_errors
    assert sorted(r["dataset"] for r in _task_lines(tmp_path / "lake")) == [
        "grp",
        "solo",
    ]
    assert summary.sources["src"].converted == 2
    assert count_calls(control, "src", "grp") == 1
    assert count_calls(control, "src", "grp-a") == 0
    # Every fine dataset still reached the lake, once.
    for member in ("grp", "grp-a", "grp-b", "solo"):
        assert (tmp_path / "lake" / "src" / member / "part.txt").exists()


def test_build_units_second_run_keeps_one_task_per_unit(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = GroupedConverter("src", UNITS, control)

    _build(tmp_path, {"src": conv})
    second = _build(tmp_path, {"src": conv})

    assert not second.has_errors
    assert second.sources["src"].converted == 2  # not 4: units, not datasets


@pytest.mark.parametrize("asked", ["grp", "grp-a", "grp-b"])
def test_build_units_datasets_filter_maps_fine_id_to_its_unit(tmp_path, asked):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = GroupedConverter("src", UNITS, control)

    summary = _build(tmp_path, {"src": conv}, datasets=[asked])

    assert not summary.has_errors
    assert count_calls(control, "src", "grp") == 1
    assert count_calls(control, "src", "solo") == 0
    assert [r["dataset"] for r in _task_lines(tmp_path / "lake")] == ["grp"]


def test_build_units_datasets_filter_dedups_ids_of_one_unit(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = GroupedConverter("src", UNITS, control)

    summary = _build(tmp_path, {"src": conv}, datasets=["grp-a", "grp-b", "grp"])

    assert not summary.has_errors
    assert count_calls(control, "src", "grp") == 1
    assert summary.sources["src"].converted == 1


def test_build_units_unit_without_build_unit_of_is_its_own_id(tmp_path):
    # ``build_units`` alone: an id the converter does not map stays itself.
    control = tmp_path / "control"
    _raw(tmp_path, "src")

    conv = GroupedConverter("src", UNITS, control, hide=("build_unit_of",))
    summary = _build(tmp_path, {"src": conv}, datasets=["solo", "grp-a"])

    assert not summary.has_errors
    assert count_calls(control, "src", "solo") == 1
    assert count_calls(control, "src", "grp") == 0  # grp-a is not a unit


def test_converter_without_the_hook_plans_every_dataset(tmp_path):
    # A converter from before the hook: one task per ``datasets()`` id, as ever.
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = GroupedConverter(
        "src", UNITS, control, hide=("build_units", "build_unit_of")
    )

    summary = _build(tmp_path, {"src": conv})

    assert not summary.has_errors
    assert sorted(r["dataset"] for r in _task_lines(tmp_path / "lake")) == [
        "grp",
        "grp-a",
        "grp-b",
        "solo",
    ]
    only = _build(tmp_path, {"src": conv}, datasets=["grp-a"])
    assert only.sources["src"].converted == 1


def test_datasets_filter_that_matches_nothing_logs_a_warning(tmp_path, caplog):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = GroupedConverter("src", UNITS, control)

    with caplog.at_level("WARNING", logger=lb.logger.name):
        summary = _build(tmp_path, {"src": conv}, datasets=["nao-existe", "solo"])

    assert not summary.has_errors
    assert count_calls(control, "src", "solo") == 1
    assert "nao-existe" in caplog.text
    assert "solo" not in caplog.text.replace("nao-existe", "")


def test_build_unit_of_failure_is_a_failed_source(tmp_path):
    control = tmp_path / "control"
    _raw(tmp_path, "src")

    conv = GroupedConverter("src", UNITS, control)

    def boom(dataset_id):
        raise RuntimeError("boom")

    conv.build_unit_of = boom  # type: ignore[method-assign]
    summary = _build(tmp_path, {"src": conv}, datasets=["grp-a"])

    assert summary.has_errors
    assert "build_unit_of() failed" in summary.failed_sources["src"]


def test_lake_build_profiles(tmp_path, monkeypatch):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["ds_a"], control)
    calls = []

    def fake_run(
        pending, summary, workers, lake_dir, force, memory, threads, scratch, *args
    ):
        calls.append({"workers": workers, "memory": memory})

    monkeypatch.setattr(lb, "_run", fake_run)

    # batch
    lb.lake_build(
        tmp_path / "input",
        tmp_path / "lake",
        converters={"src": conv},
        profile="batch",
        run_id="r1",
        prevent_sleep=False,
    )
    assert calls[-1] == {"workers": 6, "memory": "14GB"}

    # monolithic
    lb.lake_build(
        tmp_path / "input",
        tmp_path / "lake",
        converters={"src": conv},
        profile="monolithic",
        run_id="r2",
        prevent_sleep=False,
    )
    assert calls[-1] == {"workers": 1, "memory": "64GB"}

    # Override explícito tem precedência
    lb.lake_build(
        tmp_path / "input",
        tmp_path / "lake",
        converters={"src": conv},
        profile="batch",
        workers=2,
        memory="8GB",
        run_id="r3",
        prevent_sleep=False,
    )
    assert calls[-1] == {"workers": 2, "memory": "8GB"}

    # Perfil inválido levanta LakeBuildError
    with pytest.raises(LakeBuildError, match="unknown profile"):
        lb.lake_build(
            tmp_path / "input",
            tmp_path / "lake",
            converters={"src": conv},
            profile="invalid-profile",
            run_id="r4",
            prevent_sleep=False,
        )


def test_lake_build_profile_alias_depreciado(tmp_path, monkeypatch):
    control = tmp_path / "control"
    _raw(tmp_path, "src")
    conv = FakeConverter("src", ["ds_a"], control)
    calls = []

    def fake_run(
        pending, summary, workers, lake_dir, force, memory, threads, scratch, *args
    ):
        calls.append({"workers": workers, "memory": memory})

    monkeypatch.setattr(lb, "_run", fake_run)

    with pytest.warns(DeprecationWarning, match="monolithic"):
        lb.lake_build(
            tmp_path / "input",
            tmp_path / "lake",
            converters={"src": conv},
            profile="96gb-monolithic",
            run_id="r1",
            prevent_sleep=False,
        )
    assert calls[-1] == {"workers": 1, "memory": "64GB"}


# --- sha256 pelo sidecar ----------------------------------------------------

FAKE_SHA = "cd" * 32  # not the file's real digest: proves the sidecar was believed


def _vendas(tmp_path: Path, *, sidecar: bool) -> Path:
    raw = tmp_path / "input" / "demo" / "vendas" / "vendas_2024@20261025.csv"
    raw.parent.mkdir(parents=True)
    raw.write_text("produto;valor\nA;1\nB;2\n", encoding="utf-8")
    if sidecar:
        side = raw.parent / (raw.name + ".manifest.json")
        side.write_text(
            json.dumps({"sha256": FAKE_SHA, "size_bytes": raw.stat().st_size}),
            encoding="utf-8",
        )
        later = raw.stat().st_mtime + 10
        os.utime(side, (later, later))
    return raw


def _origin_sha(lake: Path) -> str:
    import pyarrow.parquet as pq

    (parquet,) = (lake / "demo" / "vendas").rglob("*.parquet")
    raw = pq.ParquetFile(parquet).metadata.metadata
    return raw[b"quantilica.origin_sha256"].decode()


def test_build_does_not_read_raw_files_with_trusted_sidecars(tmp_path, monkeypatch):
    from lake_build_fakes import ReadSpyConverter

    monkeypatch.delenv("QUANTILICA_LAKE_REHASH", raising=False)
    _vendas(tmp_path, sidecar=True)
    control = tmp_path / "control"
    control.mkdir()
    _build(tmp_path, {"demo": ReadSpyConverter(control)})
    assert not (control / "hashed.log").exists()
    assert _origin_sha(tmp_path / "lake") == FAKE_SHA


def test_build_reads_raw_files_without_sidecar(tmp_path, monkeypatch):
    from lake_build_fakes import ReadSpyConverter

    monkeypatch.delenv("QUANTILICA_LAKE_REHASH", raising=False)
    raw = _vendas(tmp_path, sidecar=False)
    control = tmp_path / "control"
    control.mkdir()
    _build(tmp_path, {"demo": ReadSpyConverter(control)})
    assert str(raw) in (control / "hashed.log").read_text().splitlines()
    assert _origin_sha(tmp_path / "lake") != FAKE_SHA


def test_build_rehash_env_reads_raw_files_despite_sidecar(tmp_path, monkeypatch):
    from lake_build_fakes import ReadSpyConverter

    monkeypatch.setenv("QUANTILICA_LAKE_REHASH", "1")  # inherited by the task process
    raw = _vendas(tmp_path, sidecar=True)
    control = tmp_path / "control"
    control.mkdir()
    _build(tmp_path, {"demo": ReadSpyConverter(control)})
    assert str(raw) in (control / "hashed.log").read_text().splitlines()
    assert _origin_sha(tmp_path / "lake") != FAKE_SHA


def _sized(root: Path, source: str, folder: str, nbytes: int) -> None:
    path = root / source / folder
    path.mkdir(parents=True, exist_ok=True)
    (path / "file.dbc").write_bytes(b"x" * nbytes)


def test_dataset_sizes_use_their_own_folder_and_share_the_rest(tmp_path):
    root = tmp_path / "input"
    _sized(root, "src", "big", 5000)
    _sized(root, "src", "small", 10)
    _sized(root, "src", "shared", 3000)  # the folder of two datasets with none
    folder = root / "src"
    total = lb._dir_size(folder)
    sizes = lb._dataset_sizes(folder, ["small", "a", "big", "b"], total)
    assert sizes["big"] == 5000 and sizes["small"] == 10
    assert sizes["a"] == sizes["b"] == 1500
    # No folder of its own at all: the source is shared, and the ties keep the
    # order of the converter (the sort is stable).
    assert lb._dataset_sizes(folder, ["x", "y"], 100) == {"x": 50, "y": 50}


def test_plan_dispatches_the_largest_task_first(tmp_path):
    # The converter lists the datasets alphabetically, as the DATASUS one does:
    # the largest (``sia-pa``) must not be the last to start.
    root = tmp_path / "input"
    sizes = {"cih-cr": 100, "ciha": 200, "cnes-pf": 3000, "sia-pa": 90_000, "po": 50}
    for ds, n in sizes.items():
        _sized(root, "datasus", ds, n)
    conv = FakeConverter("datasus", sorted(sizes), tmp_path / "control")
    summary = lb.BuildSummary(run_id="r", state_file=tmp_path / "state.jsonl")
    tasks = lb._plan(root, None, None, {"datasus": conv}, summary)
    assert {t.dataset: t.size for t in tasks} == sizes
    assert all(t.source_size == sum(sizes.values()) for t in tasks)
    tasks.sort(key=lambda t: -t.size)
    assert [t.dataset for t in tasks][:3] == ["sia-pa", "cnes-pf", "ciha"]


def test_build_starts_the_largest_dataset_first_across_sources(tmp_path):
    root = tmp_path / "input"
    _sized(root, "alpha", "a1", 100)
    _sized(root, "alpha", "a2", 900)
    _sized(root, "beta", "b1", 300)
    control = tmp_path / "control"
    convs = {
        "alpha": FakeConverter("alpha", ["a1", "a2"], control),
        "beta": FakeConverter("beta", ["b1"], control),
    }
    summary = _build(tmp_path, convs, workers=1)
    assert not summary.has_errors
    order = [(r["source"], r["dataset"]) for r in _task_lines(tmp_path / "lake")]
    assert order == [("alpha", "a2"), ("beta", "b1"), ("alpha", "a1")]
