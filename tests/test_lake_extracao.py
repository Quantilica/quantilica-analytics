"""Extração seletiva dos pacotes (.zip, .7z, .rar): só os membros lidos vão ao disco."""

from __future__ import annotations

import shutil
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Any

import pytest

from quantilica.analytics import lake_arquivos
from quantilica.analytics.lake import LakeError, _materialize

COM_7Z = pytest.mark.skipif(shutil.which("7z") is None, reason="7z not installed")


def _arquivos(pasta: Path) -> list[str]:
    if not pasta.exists():
        return []
    return sorted(
        p.relative_to(pasta).as_posix() for p in pasta.rglob("*") if p.is_file()
    )


def _zip(destino: Path, membros: dict[str, bytes]) -> Path:
    with zipfile.ZipFile(destino, "w", zipfile.ZIP_DEFLATED) as zf:
        for nome, conteudo in membros.items():
            zf.writestr(nome, conteudo)
    return destino


# ---------------------------------------------------------------- .zip


def test_zip_extrai_so_o_membro_pedido(tmp_path: Path) -> None:
    pacote = _zip(
        tmp_path / "p.zip",
        {
            "dados.csv": b"x\n1\n",
            "auxiliar/enorme.bin": b"\0" * 1_000_000,
            "auxiliar/outro.csv": b"y\n2\n",
        },
    )

    files = _materialize(pacote, tmp_path / "tmp", "dados.csv")

    assert [f.read_text() for f in files] == ["x\n1\n"]
    assert _arquivos(tmp_path / "tmp") == ["dados.csv"]


def test_zip_sem_members_extrai_so_os_membros_de_dados(tmp_path: Path) -> None:
    pacote = _zip(
        tmp_path / "p.zip",
        {
            "pasta/b.csv": b"x\n2\n",
            "pasta/a.csv": b"x\n1\n",
            "LEIA-ME.txt.pdf": b"%PDF",
            "anexo/dicionario.xlsx": b"PK",
            "__MACOSX/pasta/._a.csv": b"junk",
        },
    )

    files = _materialize(pacote, tmp_path / "tmp")

    assert [f.relative_to(tmp_path / "tmp").as_posix() for f in files] == [
        "pasta/a.csv",
        "pasta/b.csv",
    ]
    assert _arquivos(tmp_path / "tmp") == ["pasta/a.csv", "pasta/b.csv"]


def test_zip_sem_membro_de_dados_falha_sem_extrair_nada(tmp_path: Path) -> None:
    pacote = _zip(tmp_path / "p.zip", {"doc.pdf": b"%PDF", "fig.png": b"png"})

    with pytest.raises(LakeError, match="no data files"):
        _materialize(pacote, tmp_path / "tmp")

    assert _arquivos(tmp_path / "tmp") == []


def test_zip_members_sem_correspondencia_falha_sem_extrair_nada(
    tmp_path: Path,
) -> None:
    pacote = _zip(tmp_path / "p.zip", {"a.csv": b"x\n1\n"})

    with pytest.raises(LakeError, match="no member matching"):
        _materialize(pacote, tmp_path / "tmp", "z*.csv")

    assert _arquivos(tmp_path / "tmp") == []


def test_zip_nome_repetido_fica_com_o_ultimo(tmp_path: Path) -> None:
    pacote = tmp_path / "p.zip"
    with zipfile.ZipFile(pacote, "w") as zf:
        zf.writestr("a.csv", b"x\nprimeiro\n")
        with pytest.warns(UserWarning, match="Duplicate name"):
            zf.writestr("a.csv", b"x\nultimo\n")

    [arquivo] = _materialize(pacote, tmp_path / "tmp")

    assert arquivo.read_text() == "x\nultimo\n"


def test_zip_caminho_fora_do_destino_fica_dentro(tmp_path: Path) -> None:
    pacote = _zip(
        tmp_path / "p.zip", {"../fora.csv": b"x\n1\n", "/abs/dentro.csv": b"x\n2\n"}
    )
    tmp = tmp_path / "area" / "tmp"

    files = _materialize(pacote, tmp)

    assert sorted(f.relative_to(tmp).as_posix() for f in files) == [
        "abs/dentro.csv",
        "fora.csv",
    ]
    assert not (tmp_path / "area" / "fora.csv").exists()
    assert _arquivos(tmp_path) == sorted(
        [
            "p.zip",
            "area/tmp/fora.csv",
            "area/tmp/abs/dentro.csv",
        ]
    )


def test_zip_nome_com_acento_cp437_e_utf8(tmp_path: Path) -> None:
    pacote = tmp_path / "p.zip"
    with zipfile.ZipFile(pacote, "w") as zf:
        zf.writestr("educação/dados.csv", b"x\n1\n")  # marca UTF-8
        zf.writestr(zipfile.ZipInfo("S\x82rie.csv"), b"x\n2\n")  # cp437

    files = _materialize(pacote, tmp_path / "tmp")

    assert sorted(f.name for f in files) == ["S\x82rie.csv", "dados.csv"]
    assert all(f.is_file() for f in files)


@COM_7Z
def test_zip_deflate64_sai_pelo_7z_so_com_os_membros_pedidos(tmp_path: Path) -> None:
    fonte = tmp_path / "fonte"
    fonte.mkdir()
    (fonte / "dados.csv").write_text("x\n1\n")
    (fonte / "auxiliar.bin").write_bytes(b"\0" * 100_000)
    pacote = tmp_path / "p.zip"
    subprocess.run(
        [
            "7z",
            "a",
            "-tzip",
            "-mm=Deflate64",
            "-bd",
            str(pacote),
            "dados.csv",
            "auxiliar.bin",
        ],
        cwd=fonte,
        check=True,
        capture_output=True,
        stdin=subprocess.DEVNULL,
    )
    with zipfile.ZipFile(pacote) as zf:
        if all(
            i.compress_type in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)
            for i in zf.infolist()
        ):
            pytest.skip("este 7-Zip não gravou Deflate64")

    [arquivo] = _materialize(pacote, tmp_path / "tmp")

    assert arquivo.read_text() == "x\n1\n"
    assert _arquivos(tmp_path / "tmp") == ["dados.csv"]


# ---------------------------------------------------------------- .7z


def _sete_z(tmp_path: Path, membros: dict[str, bytes], *extra: str) -> Path:
    fonte = tmp_path / "fonte"
    for nome, conteudo in membros.items():
        alvo = fonte / nome
        alvo.parent.mkdir(parents=True, exist_ok=True)
        alvo.write_bytes(conteudo)
    pacote = tmp_path / "p.7z"
    subprocess.run(
        ["7z", "a", "-bd", *extra, str(pacote), *membros],
        cwd=fonte,
        check=True,
        capture_output=True,
        stdin=subprocess.DEVNULL,
    )
    return pacote


@COM_7Z
def test_7z_extrai_so_os_membros_escolhidos(tmp_path: Path) -> None:
    pacote = _sete_z(
        tmp_path,
        {
            "a/dados.csv": b"x\n1\n",
            "b/dados.csv": b"x\n2\n",
            "anexo/enorme.bin": b"\0" * 500_000,
            "LEIA-ME": b"texto",
        },
    )

    files = _materialize(pacote, tmp_path / "t1")
    assert _arquivos(tmp_path / "t1") == ["a/dados.csv", "b/dados.csv"]
    assert [f.read_text() for f in files] == ["x\n1\n", "x\n2\n"]

    [so_b] = _materialize(pacote, tmp_path / "t2", "b/dados.csv")
    assert so_b.read_text() == "x\n2\n"
    assert _arquivos(tmp_path / "t2") == ["b/dados.csv"]


@COM_7Z
def test_7z_membro_com_acento_no_nome(tmp_path: Path) -> None:
    pacote = _sete_z(tmp_path, {"São Paulo/município.csv": b"x\n1\n", "b.csv": b"x\n"})

    [arquivo] = _materialize(pacote, tmp_path / "tmp", "município.csv")

    assert arquivo.read_text() == "x\n1\n"
    assert _arquivos(tmp_path / "tmp") == ["São Paulo/município.csv"]


@pytest.mark.skipif(
    sys.platform == "win32", reason="o Windows não aceita * em nome de arquivo"
)
@COM_7Z
def test_7z_membro_com_curinga_no_nome_nao_casa_outros(tmp_path: Path) -> None:
    pacote = _sete_z(
        tmp_path, {"d*.csv": b"x\n1\n", "dois.csv": b"x\n2\n", "d1.csv": b"x\n3\n"}
    )

    files = _materialize(pacote, tmp_path / "tmp", "d[*].csv")

    assert [f.read_text() for f in files] == ["x\n1\n"]
    assert _arquivos(tmp_path / "tmp") == ["d*.csv"]


@COM_7Z
def test_7z_com_senha_falha_sem_esperar_entrada(tmp_path: Path) -> None:
    pacote = _sete_z(tmp_path, {"dados.csv": b"x\n1\n"}, "-psegredo", "-mhe=on")

    with pytest.raises(LakeError, match="7z"):
        _materialize(pacote, tmp_path / "tmp")


@COM_7Z
def test_7z_corrompido_falha_com_mensagem(tmp_path: Path) -> None:
    pacote = tmp_path / "p.7z"
    pacote.write_bytes(b"7z\xbc\xaf\x27\x1c" + b"\x00" * 64)

    with pytest.raises(LakeError, match="p.7z"):
        _materialize(pacote, tmp_path / "tmp")


class _Registro:
    """Substitui ``subprocess.run`` do módulo e registra as chamadas."""

    def __init__(self, saidas: dict[str, tuple[int, bytes, bytes]]) -> None:
        self.saidas = saidas
        self.chamadas: list[tuple[list[str], dict[str, Any]]] = []

    def __call__(
        self, cmd: list[str], **kwargs: Any
    ) -> subprocess.CompletedProcess[bytes]:
        self.chamadas.append((cmd, kwargs))
        codigo, out, err = self.saidas[cmd[1]]
        if cmd[1] == "x":
            destino = next(a for a in cmd if a.startswith("-o"))[2:]
            for nome in (a for a in cmd[cmd.index("--") + 2 :]):
                alvo = Path(destino) / nome
                alvo.parent.mkdir(parents=True, exist_ok=True)
                alvo.write_bytes(b"x\n1\n")
        return subprocess.CompletedProcess(cmd, codigo, out, err)


def _listagem(*membros: str) -> bytes:
    blocos = "".join(
        f"Path = {m}\nFolder = {'+' if m.endswith('/') else '-'}\nSize = 10\n\n"
        for m in membros
    )
    return (
        "7-Zip 26.06\n\nListing archive: x\n\n--\nPath = x\nType = Rar5\n\n----------\n"
        + blocos
    ).encode()


def _fake_7z(
    monkeypatch: pytest.MonkeyPatch, nome: str, saidas: dict[str, Any]
) -> _Registro:
    registro = _Registro(saidas)
    monkeypatch.setattr(
        lake_arquivos.shutil, "which", lambda n: f"/x/{n}" if n == nome else None
    )
    monkeypatch.setattr(lake_arquivos.subprocess, "run", registro)
    return registro


@pytest.mark.parametrize("binario", ["7z", "7zz", "7za"])
def test_rar_usa_qualquer_binario_do_7zip_e_fecha_o_stdin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, binario: str
) -> None:
    pacote = tmp_path / "p.rar"
    pacote.write_bytes(b"Rar!\x1a\x07\x01\x00")
    registro = _fake_7z(
        monkeypatch,
        binario,
        {
            "l": (
                0,
                _listagem("pasta/", "pasta/dados.csv", "pasta/doc.pdf", "leia.csv"),
                b"",
            ),
            "x": (0, b"", b""),
        },
    )

    files = _materialize(pacote, tmp_path / "tmp", "pasta/*.csv")

    assert [f.relative_to(tmp_path / "tmp").as_posix() for f in files] == [
        "pasta/dados.csv"
    ]
    assert [c[0][1] for c in registro.chamadas] == ["l", "x"]
    assert all(c[0][0] == f"/x/{binario}" for c in registro.chamadas)
    assert all(c[1]["stdin"] is subprocess.DEVNULL for c in registro.chamadas)
    assert registro.chamadas[1][0][-1] == "pasta/dados.csv"


def test_rar_sem_codec_diz_o_que_fazer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pacote = tmp_path / "p.rar"
    pacote.write_bytes(b"Rar!\x1a\x07\x01\x00")
    _fake_7z(
        monkeypatch,
        "7z",
        {"l": (2, b"", b"ERROR: p.rar : Cannot open the file as archive\n")},
    )

    with pytest.raises(LakeError, match="RAR codec") as erro:
        _materialize(pacote, tmp_path / "tmp")

    assert "p.rar" in str(erro.value)
    assert _arquivos(tmp_path / "tmp") == []


def test_rar_sem_7zip_instalado(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pacote = tmp_path / "p.rar"
    pacote.write_bytes(b"Rar!\x1a\x07\x01\x00")
    monkeypatch.setattr(lake_arquivos.shutil, "which", lambda n: None)

    with pytest.raises(LakeError, match="7z not found"):
        _materialize(pacote, tmp_path / "tmp")


def test_7z_membro_com_caminho_fora_do_destino_e_recusado(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pacote = tmp_path / "p.7z"
    pacote.write_bytes(b"7z\xbc\xaf\x27\x1c")
    registro = _fake_7z(
        monkeypatch, "7z", {"l": (0, _listagem("../fora.csv"), b""), "x": (0, b"", b"")}
    )

    with pytest.raises(LakeError, match="outside the work dir"):
        _materialize(pacote, tmp_path / "tmp")

    assert [c[0][1] for c in registro.chamadas] == ["l"]


def test_formato_desconhecido_continua_recusado(tmp_path: Path) -> None:
    arquivo = tmp_path / "p.tar"
    arquivo.write_bytes(b"x")

    with pytest.raises(LakeError, match="Unsupported format"):
        _materialize(arquivo, tmp_path / "tmp")
