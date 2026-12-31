"""Raw input handling of the lake writers: archive members, CSV reading,
encodings and separators."""

from __future__ import annotations

import codecs
import fnmatch
import gzip
import logging
import os
import re
import shutil
import subprocess
import zipfile
from collections.abc import Iterable
from pathlib import Path, PurePosixPath
from typing import Any

import duckdb

from quantilica.analytics.lake_duckdb import _lit
from quantilica.analytics.lake_modelo import LakeError

logger = logging.getLogger("quantilica.analytics.lake")

TEXT_SUFFIXES = frozenset({".csv", ".txt"})

# Suffixes of package members that are known not to be data (documentation,
# office files, images, web pages). Used only when no member has a text suffix.
NON_DATA_SUFFIXES = frozenset(
    {
        ".pdf", ".doc", ".docx", ".odt", ".rtf", ".xls", ".xlsx", ".xlsm",
        ".ods", ".ppt", ".pptx", ".odp", ".htm", ".html", ".xml", ".md",
        ".png", ".jpg", ".jpeg", ".gif", ".bmp", ".tif", ".tiff", ".svg",
        ".ico", ".db", ".ini", ".lnk", ".log", ".sas", ".sps", ".dta", ".sav",
        ".zip", ".7z", ".rar", ".gz", ".json", ".dbf", ".dbc", ".parquet", ".sql",
        ".md5", ".sha1", ".sha256", ".sig", ".do", ".r", ".py", ".yaml", ".yml",
        ".exe", ".dll", ".bat", ".sh",
    }
)  # fmt: skip

# Member names that are documentation, with or without a suffix (``LEIA-ME``,
# ``leiame.docx``, ``README``, ``Licença``, ``layout_campos``, ``Dicionario``).
_NON_DATA_NAME = re.compile(
    r"^(leia[-_ ]?me|read[-_ ]?me|licen[sc]|layout|dicion[aá]rio)"
)

_LATIN1 = frozenset({"latin-1", "latin1", "iso-8859-1", "iso8859-1", "l1"})


def _transcode_skip_header_latin1(src: Path, dst: Path, *, skip_lines: int) -> None:
    """Stream-transcode a Latin-1 CSV to UTF-8, dropping ``skip_lines`` lines."""
    with src.open("rb") as fin, dst.open("wb") as fout:
        for _ in range(skip_lines):
            if not fin.readline():
                break
        while chunk := fin.read(4 << 20):
            fout.write(chunk.decode("latin-1").encode("utf-8"))


def _polars_csv_encoding(encoding: str) -> str | None:
    """Polars ``read_csv`` encoding name for encodings with exact parity."""
    norm = encoding.lower()
    if norm in {"utf-8", "utf8"}:
        return "utf8"
    if norm in _LATIN1:
        return "latin1"
    return None


def _read_csv_header(
    path: Path,
    *,
    separator: str,
    encoding: str,
    skip: int,
    quote: str,
) -> list[str] | None:
    """Read raw header names at line ``skip`` without letting Polars rename dups."""
    import csv

    py_enc = "utf-8" if encoding == "utf8" else "latin-1"
    try:
        with path.open("r", encoding=py_enc, newline="") as fh:
            line = ""
            for _ in range(skip + 1):
                line = fh.readline()
                if not line:
                    return None
    except (OSError, UnicodeDecodeError):
        return None
    if encoding == "utf8" and line.startswith("\ufeff"):
        line = line[1:]
    parsed = next(csv.reader([line], delimiter=separator, quotechar=quote), None)
    return parsed if parsed else None


_C1_BYTES = re.compile(rb"[\x80-\x9f]")


# Compression methods the stdlib ``zipfile`` extracts: stored, deflate, bzip2, lzma.
_ZIP_NATIVE_METHODS = frozenset({0, 8, 12, 14})

# What 7-Zip prints when it does not recognise the file as an archive; for a
# ``.rar`` it usually means the installed build has no RAR codec.
_NOT_AN_ARCHIVE = re.compile(
    r"can ?not open the file as|can't open as archive|is not archive|unsupported",
    re.IGNORECASE,
)

# Beyond this many characters of member names the command line is not used to
# pick the members: the whole archive is extracted and the choice applies after.
_MAX_7Z_NAMES_ARGS = 100_000


def _find_7z() -> str | None:
    """The first 7-Zip binary on the PATH (``7z``, ``7zz`` or ``7za``)."""
    return shutil.which("7z") or shutil.which("7zz") or shutil.which("7za")


def _run_7z(cmd: list[str], src: Path) -> str:
    """Run 7-Zip on ``src`` and return its stdout.

    The standard input is closed: a password prompt (encrypted archive) fails
    at once instead of waiting for a keyboard that never answers. No time limit
    is set: unpacking a large archive on a slow disk can take hours.
    """
    proc = subprocess.run(
        cmd, capture_output=True, stdin=subprocess.DEVNULL, check=False
    )
    out = os.fsdecode(proc.stdout or b"")
    if proc.returncode != 0:
        err = os.fsdecode(proc.stderr or b"").strip()
        detail = (err or out.strip())[-300:]
        if src.suffix.lower() == ".rar" and _NOT_AN_ARCHIVE.search(f"{out}\n{err}"):
            detail += (
                " (the installed 7-Zip may have no RAR codec: some distribution "
                "builds lack it and the official 7-Zip has it)"
            )
        raise LakeError(f"7z failed on {src.name}: {detail}")
    return out


def _list_7z_members(tool: str, src: Path) -> list[str]:
    """Paths of the files (no folders) inside ``src``, always with ``/``.

    On Windows 7-Zip prints ``\\r\\n`` lines, ``\\`` in the paths and the console
    code page; there the listing is asked for in UTF-8 and brought to the same
    form as on the other systems.
    """
    windows = os.name == "nt"
    charset = ["-sccUTF-8"] if windows else []
    out = _run_7z([tool, "l", "-slt", "-bd", *charset, "--", str(src)], src)
    if windows:
        out = out.replace("\r\n", "\n")
    _, _, body = out.partition("\n----------\n")
    names: list[str] = []
    for block in body.split("\n\n"):
        fields = dict(
            line.split(" = ", 1) for line in block.splitlines() if " = " in line
        )
        path = fields.get("Path")
        if not path or fields.get("Folder") == "+":
            continue
        if fields.get("Attributes", "").startswith("D"):
            continue
        names.append(path.replace("\\", "/") if windows else path)
    return names


def _zip_member_path(filename: str) -> str:
    """The path ``zipfile`` writes a member to: no empty, ``.`` or ``..`` parts."""
    return "/".join(p for p in filename.split("/") if p not in ("", ".", ".."))


def _extract_zip(src: Path, tmp: Path, members: str | None) -> list[str] | None:
    """Extract only the members of a ZIP that are read; their paths under ``tmp``.

    Returns ``None`` when a chosen member uses a compression method that
    ``zipfile`` cannot read (Deflate64, for one): 7-Zip does that archive.
    """
    with zipfile.ZipFile(src) as archive:
        infos = {}
        for info in archive.infolist():
            name = _zip_member_path(info.filename)
            if name and not info.is_dir():
                infos[name] = info  # a repeated name keeps the last one
        chosen = _select_member_names(infos, members, src.name)
        if any(infos[n].compress_type not in _ZIP_NATIVE_METHODS for n in chosen):
            return None
        tmp.mkdir(parents=True, exist_ok=True)
        for name in chosen:
            archive.extract(infos[name], tmp)
    return chosen


def _extract_7z(src: Path, tmp: Path, members: str | None) -> list[str]:
    """Extract only the members of a 7z/RAR (or ZIP) that are read, with 7-Zip.

    The members are listed first (``7z l -slt``) and only the chosen ones are
    extracted, keeping their paths (``7z x``): same-named members in different
    folders do not overwrite each other. A RAR needs a 7-Zip build with the RAR
    codec.
    """
    tool = _find_7z()
    if tool is None:
        raise LakeError("7z not found in PATH (required for .7z and .rar files)")
    names = _list_7z_members(tool, src)
    chosen = _select_member_names(names, members, src.name)
    for name in chosen:
        parts = PurePosixPath(name).parts
        if PurePosixPath(name).is_absolute() or ".." in parts:
            raise LakeError(f"{src.name} has a member outside the work dir: {name}")
    tmp.mkdir(parents=True, exist_ok=True)
    cmd = [tool, "x", "-y", "-bd", f"-o{tmp}"]
    only = chosen if len(chosen) < len(set(names)) else []
    if sum(len(n) + 1 for n in only) > _MAX_7Z_NAMES_ARGS:
        only = []
    if any(c in n for n in only for c in "*?"):
        cmd.append("-spd")  # names are not wildcards
    _run_7z([*cmd, "--", str(src), *only], src)
    return chosen


def _materialize(src: Path, tmp: Path, members: str | None = None) -> list[Path]:
    """Text files to read: the file itself, or the members of a ZIP/7z/RAR.

    Only the members that are read are extracted to ``tmp``: the archive is
    listed first and the choice is made on the names, so auxiliary members
    (documentation, other tables) never reach the disk. A 7z or RAR keeps the
    member paths (``7z x``), so same-named members in different folders do not
    overwrite each other. A ``.gz`` is decompressed to ``tmp``. ``members`` is a
    case-insensitive glob (``fnmatch``) on the member's path inside the
    archive; only the matching members are read, whatever their suffix. It is
    an error for it to match none. Without ``members`` the data members are
    chosen by :func:`_data_member_names`.
    """
    suffix = src.suffix.lower()
    if suffix in TEXT_SUFFIXES:
        return [src]
    if suffix == ".gz":
        tmp.mkdir(parents=True, exist_ok=True)
        name = src.name[:-3]
        if Path(name).suffix.lower() not in TEXT_SUFFIXES:
            name += ".csv"
        out = tmp / name
        with gzip.open(src, "rb") as reader, open(out, "wb") as writer:
            shutil.copyfileobj(reader, writer, 1 << 24)
        return [out]
    chosen: list[str] | None
    if suffix == ".zip":
        chosen = _extract_zip(src, tmp, members)
        if chosen is None:
            chosen = _extract_7z(src, tmp, members)
    elif suffix in (".7z", ".rar"):
        chosen = _extract_7z(src, tmp, members)
    else:
        raise LakeError(f"Unsupported format: {src.name}")
    resolved_tmp = tmp.resolve()
    for p in sorted(tmp.rglob("*")):
        if not p.resolve().is_relative_to(resolved_tmp):
            raise LakeError(f"{src.name} has a member outside the work dir: {p.name}")
    files = [tmp / name for name in chosen]
    for name, path in zip(chosen, files, strict=True):
        if not path.is_file():
            raise LakeError(f"{src.name}: member {name!r} was not extracted")
    return files


def _select_member_names(
    names: Iterable[str], members: str | None, package: str | None = None
) -> list[str]:
    """The members of a package to read, in reading order (sorted by path).

    With ``members`` (a case-insensitive ``fnmatch`` glob on the member's path
    or on its base name) the matching members, whatever their suffix; it is an
    error for it to match none. Without it, :func:`_data_member_names`; it is an
    error for it to find none. ``package`` (the archive's name) is for the
    messages; when given, a fallback that picks several members is logged.
    """
    ordered = sorted(names, key=lambda n: PurePosixPath(n).parts)
    label = package or "package"
    if members:
        pattern = members.lower()
        chosen = [
            n
            for n in ordered
            if fnmatch.fnmatchcase(n.lower(), pattern)
            or fnmatch.fnmatchcase(PurePosixPath(n).name.lower(), pattern)
        ]
        if not chosen:
            raise LakeError(f"{label} has no member matching {members!r}")
        return chosen
    chosen = _data_member_names(ordered)
    if not chosen:
        raise LakeError(f"{label} contains no data files")
    if (
        package
        and len(chosen) > 1
        and not any(PurePosixPath(n).suffix.lower() in TEXT_SUFFIXES for n in chosen)
    ):
        logger.warning(
            "lake: %s has no .csv/.txt member; reading %d members by exclusion: %s",
            package,
            len(chosen),
            ", ".join(chosen),
        )
    return chosen


def _data_member_names(names: Iterable[str]) -> list[str]:
    """The names of ``names`` that hold data, for a package without ``members``.

    Members with a text suffix (``.csv``/``.txt``) win. If there is none, the
    data is in members with another (or no) suffix, as in the Receita Federal
    CNPJ files (``K3241.K03200Y0.D60711.EMPRECSV``) or the RAIS ``.COMT``; then
    everything is kept except hidden files, ``__MACOSX`` entries, members with
    a suffix that is known not to be data (see ``NON_DATA_SUFFIXES``) and
    documentation names (``LEIA-ME``, ``README``, ...).
    """
    candidates: list[str] = []
    for name in names:
        path = PurePosixPath(name)
        if path.name.startswith(".") or "__MACOSX" in path.parts:
            continue
        candidates.append(name)
    preferred = [
        n for n in candidates if PurePosixPath(n).suffix.lower() in TEXT_SUFFIXES
    ]
    if preferred:
        return preferred
    return [
        n
        for n in candidates
        if PurePosixPath(n).suffix.lower() not in NON_DATA_SUFFIXES
        and not _NON_DATA_NAME.match(PurePosixPath(n).name.lower())
    ]


def _has_c1_bytes(path: Path) -> bool:
    """Whether ``path`` holds a byte in 0x80-0x9F (a C1 control in Latin-1)."""
    with open(path, "rb") as fh:
        while chunk := fh.read(1 << 24):
            if _C1_BYTES.search(chunk):
                return True
    return False


def _latin1_to_utf8(files: list[Path], tmp: Path) -> list[Path]:
    """UTF-8 copies of Latin-1 ``files``.

    DuckDB's ``latin-1`` decoder rejects C1 bytes (0x80-0x9F) with "File is
    not latin-1 encoded", although Latin-1 maps every byte; Python's codec
    reads them as the control characters U+0080-U+009F.
    """
    tmp.mkdir(parents=True, exist_ok=True)
    out = []
    for i, src in enumerate(files):
        dst = tmp / f"{i:04d}-{src.name}"
        with (
            open(src, encoding="latin-1", newline="") as reader,
            open(dst, "w", encoding="utf-8", newline="") as writer,
        ):
            shutil.copyfileobj(reader, writer, 1 << 24)
        out.append(dst)
    return out


def _opcoes_csv_sql(
    *,
    separator: str,
    encoding: str,
    header: bool,
    names: tuple[str, ...],
    quote: str | None,
    escape: str | None,
    parallel: bool,
    skip: int,
) -> list[str]:
    """The options of ``read_csv``, shared by the read and by the dialect check.

    One list feeds both :func:`_read_csv_sql` and :func:`_conferir_dialeto_csv`,
    so the sniffer is asked about the file with exactly the options it will see
    in the real read.
    """
    args = [
        f"delim={_lit(separator)}",
        f"header={'true' if header else 'false'}",
        "all_varchar=true",
        f"encoding={_lit(encoding)}",
        "null_padding=true",
        "strict_mode=false",
        "comment=''",
    ]
    if skip > 0:
        args.append(f"skip={skip}")
    if quote is not None:
        args.append(f"quote={_lit(quote)}")
    if escape is not None:
        args.append(f"escape={_lit(escape)}")
    if not parallel:
        args.append("parallel=false")
    if not header:
        args.append("names=[" + ", ".join(_lit(n) for n in names) + "]")
    return args


def _read_csv_sql(
    files: list[Path],
    *,
    separator: str,
    encoding: str,
    header: bool,
    names: tuple[str, ...],
    quote: str | None = None,
    escape: str | None = None,
    parallel: bool = True,
    skip: int = 0,
) -> str:
    args = [
        "[" + ", ".join(_lit(str(f)) for f in files) + "]",
        *_opcoes_csv_sql(
            separator=separator,
            encoding=encoding,
            header=header,
            names=names,
            quote=quote,
            escape=escape,
            parallel=parallel,
            skip=skip,
        ),
    ]
    return f"read_csv({', '.join(args)})"


def _conferir_dialeto_csv(
    conn: Any,
    files: list[Path],
    *,
    origem: Path,
    separator: str,
    encoding: str,
    header: bool,
    names: tuple[str, ...],
    quote: str | None = None,
    escape: str | None = None,
    parallel: bool = True,
    skip: int = 0,
) -> None:
    """Fail when DuckDB's sniffer would read the CSV with ``'`` as quote or escape.

    On a file with 2,047 or more data rows whose only double-quoted fields hold
    an apostrophe, the sniffer picks ``Quote='"'`` and ``Escape="'"`` and the
    reader then drops every apostrophe of those fields without an error
    (``Santa Bárbara d'Oeste`` becomes ``dOeste``). Nobody writes ``'`` as the
    escape of a Brazilian open-data CSV, so the sniffer choosing it means it got
    the dialect wrong: the conversion stops and says how to fix the dialect.

    ``sniff_csv`` gets the very options of the real read (:func:`_opcoes_csv_sql`)
    and runs the same sniffer on the same default sample, so it reports the
    dialect the read will use. Only the first file is asked: with several files
    the reader sniffs the first and applies its dialect to all of them. A
    dialect the caller declares is not checked, and with both ``quote`` and
    ``escape`` declared nothing is sniffed. A file ``sniff_csv`` itself cannot
    analyze is left to the real read, which raises its own error.

    Known limit, not guarded: a first quoted field only after the sniffer's
    sample (about 20-25 thousand rows) leaves ``Quote`` empty and a quoted
    ``"A;B"`` splits in two columns, silently. Declare ``quote`` for such files.
    """
    if quote is not None and escape is not None:
        return
    opcoes = _opcoes_csv_sql(
        separator=separator,
        encoding=encoding,
        header=header,
        names=names,
        quote=quote,
        escape=escape,
        parallel=parallel,
        skip=skip,
    )
    sql = (
        "SELECT Quote, Escape FROM sniff_csv("
        + ", ".join([_lit(str(files[0])), *opcoes])
        + ")"
    )
    try:
        row = conn.execute(sql).fetchone()
    except duckdb.Error:
        return
    if row is None:
        return
    quote_det, escape_det = row
    quote_final = quote if quote is not None else quote_det
    escape_final = escape if escape is not None else escape_det
    errado = (quote is None and quote_det == "'") or (
        escape is None and escape_final == "'" and quote_final not in ("'", "")
    )
    if not errado:
        return
    raise LakeError(
        f"{origem.name}: o detector de dialeto do DuckDB escolheu "
        f"Quote={quote_final!r} e Escape={escape_final!r}, "
        "e o apóstrofo seria tratado como aspas ou escape e descartado do texto "
        'sem erro ("Santa Bárbara d\'Oeste" viraria "Santa Bárbara dOeste"). '
        "Declare o dialeto do arquivo: DatasetSpec(quote='\"', escape='\"') ou "
        "LakeWriter.write_duckdb(quote='\"', escape='\"'); um CSV que usa "
        'apóstrofo como aspas de verdade declara quote="\'".'
    )


# --- Declarative DatasetSpec & SpecLakeConverter framework -----------------------


def detect_encoding(path_or_bytes: Path | bytes) -> str:
    """Detect encoding: BOM -> utf-8-sig; valid UTF-8 in 64KB -> utf-8; else cp1252.

    A ``.gz`` and the first data member of a ``.zip`` are sampled decompressed.
    A multibyte character cut by the 64 KB boundary does not count as invalid.
    """
    return _detect_encoding(path_or_bytes)


def _detect_encoding(path_or_bytes: Path | bytes, members: str | None = None) -> str:
    """:func:`detect_encoding`, sampling the ``members`` glob of a ZIP."""
    if isinstance(path_or_bytes, Path):
        try:
            chunk = _sample_bytes(path_or_bytes, members=members)
        except (OSError, zipfile.BadZipFile, EOFError):
            with open(path_or_bytes, "rb") as f:
                chunk = f.read(65536)
    else:
        chunk = path_or_bytes[:65536]
    if chunk.startswith(b"\xef\xbb\xbf"):
        return "utf-8-sig"
    try:
        codecs.getincrementaldecoder("utf-8")().decode(chunk, final=False)
        return "utf-8"
    except UnicodeDecodeError:
        return "cp1252"


def find_skip_until(file_path: Path, prefix: str, encoding: str) -> int:
    """Count how many preamble lines to skip until a line starts with ``prefix``.

    The file is decoded with ``encoding`` itself (Latin-1 is real Latin-1, not
    cp1252); a ``.gz`` and the first data member of a ``.zip`` are read decompressed.
    """
    return _find_skip_until(file_path, prefix, encoding)


def _find_skip_until(
    file_path: Path, prefix: str, encoding: str, members: str | None = None
) -> int:
    """:func:`find_skip_until`, reading the ``members`` glob of a ZIP."""
    enc = _py_codec(encoding)
    try:
        if file_path.suffix.lower() == ".gz":
            with gzip.open(file_path, "rt", encoding=enc, errors="replace") as gz:
                for idx, line in enumerate(gz):
                    if line.startswith(prefix):
                        return idx
        elif file_path.suffix.lower() == ".zip":
            with zipfile.ZipFile(file_path) as zf:
                names = [i.filename for i in zf.infolist() if not i.is_dir()]
                name = _select_member_names(names, members)[0]
                with zf.open(name) as member_file:
                    for idx, line in enumerate(member_file):
                        decoded = line.decode(enc, errors="replace")
                        if decoded.startswith(prefix):
                            return idx
        else:
            with open(file_path, encoding=enc, errors="replace") as f:
                for idx, line in enumerate(f):
                    if line.startswith(prefix):
                        return idx
    except Exception:
        pass
    return 0


_SEPARATOR_CANDIDATES = (";", ",", "\t", "|")

_ENCODING_ERROR_HINTS = ("unicode", "utf", "encod", "codec", "decode")


def _py_codec(encoding: str) -> str:
    """Python codec name for ``encoding``; Latin-1 stays real Latin-1.

    ``latin-1`` (and its aliases) is *not* ``cp1252``: the two differ in
    0x80-0x9F, and cp1252 leaves 0x81, 0x8D, 0x8F, 0x90 and 0x9D undefined.
    """
    norm = encoding.lower().replace("_", "-")
    if norm in _LATIN1:
        return "latin-1"
    if norm in ("utf8", "utf-8"):
        return "utf-8"
    if norm in ("utf8-sig", "utf-8-sig"):
        return "utf-8-sig"
    return encoding


def _sample_bytes(path: Path, limit: int = 65536, members: str | None = None) -> bytes:
    """The first ``limit`` bytes of the text in ``path`` (decompressed if needed).

    Looks inside ``.gz`` files and into the first member of a ``.zip`` that
    :func:`_materialize` would read (same choice and order, ``members``
    included).
    """
    suffix = path.suffix.lower()
    if suffix == ".gz":
        with gzip.open(path, "rb") as fh:
            return fh.read(limit)
    if suffix == ".zip":
        with zipfile.ZipFile(path) as zf:
            infos = {i.filename: i for i in zf.infolist() if not i.is_dir()}
            try:
                chosen = _select_member_names(infos, members)
            except LakeError:
                return b""
            with zf.open(infos[chosen[0]]) as fh:
                return fh.read(limit)
    with open(path, "rb") as fh:
        return fh.read(limit)


def _sniff_separator(
    path: Path, encoding: str, skip: int, current: str, members: str | None = None
) -> str:
    """The delimiter of the header line when ``current`` does not occur in it.

    Returns ``current`` when it is present in the line (the declared
    separator is trusted), when no other candidate is, or when the file cannot
    be sampled (7z, for one).
    """
    if path.suffix.lower() not in (*TEXT_SUFFIXES, ".gz", ".zip"):
        return current
    try:
        chunk = _sample_bytes(path, members=members)
        lines = chunk.decode(_py_codec(encoding), errors="replace").splitlines()
    except Exception:
        return current
    if len(lines) <= skip:
        return current
    line = lines[skip]
    if current in line:
        return current
    counts = {c: line.count(c) for c in _SEPARATOR_CANDIDATES if c != current}
    best = max(counts, key=lambda c: counts[c])
    if counts[best] == 0:
        return current
    logger.warning(
        "lake: %s: separator %r not found in the header, using %r",
        path.name,
        current,
        best,
    )
    return best


def _is_encoding_error(exc: Exception) -> bool:
    if isinstance(exc, UnicodeError):
        return True
    text = str(exc).lower()
    return any(hint in text for hint in _ENCODING_ERROR_HINTS)
