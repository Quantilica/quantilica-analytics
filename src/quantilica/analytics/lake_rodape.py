"""Parquet footers (``quantilica.*`` metadata): what a written file says about
its origin, and the checks that decide whether a raw file is already converted."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from quantilica.core.lake import LAYOUT_VERSION, partition_dir

from quantilica.analytics.lake_modelo import (
    ENTRY_PERIOD,
    MEMBER_PERIOD_VERSION,
    META_CONTRACT_ID,
    META_CONTRACT_SHA256,
    META_CONTRACT_VERSION,
    META_CONVERTED_AT,
    META_CONVERTER_REVISION,
    META_FILE_KEY,
    META_LAYOUT,
    META_MEMBER_PERIOD,
    META_MEMBERS,
    META_ORIGIN_OUTPUTS,
    META_ORIGIN_SHA,
    META_SCHEMA_VERSION,
    SCHEMA_VERSION,
    GroupMember,
    LakeError,
)
from quantilica.analytics.schema import DataContract

logger = logging.getLogger("quantilica.analytics.lake")

# --- parquet footer helpers --------------------------------------------------------


def _footer(path: Path) -> dict[str, str]:
    """File-level key/value metadata of a Parquet file (empty on any error).

    Read from the Parquet footer itself: Polars stores custom metadata only
    there, so ``pq.read_schema(...).metadata`` would miss it.
    """
    try:
        return footer_from_metadata(pq.ParquetFile(path).metadata)
    except (OSError, pa.ArrowException):
        return {}


def footer_from_metadata(metadata: pq.FileMetaData) -> dict[str, str]:
    """File-level key/value metadata of an already opened Parquet footer.

    For callers that open the file themselves (the lake audit reads the footer
    and the last row group in one open) and would otherwise parse it twice.
    """
    return {
        k.decode(): v.decode(errors="replace")
        for k, v in (metadata.metadata or {}).items()
    }


def output_id(partitions: Mapping[str, Any] | None, file_key_name: str) -> str:
    """Name of one output of a dataset, as ``origin_outputs`` lists it.

    ``"<hive partition folders>/<file key>"``, the folders built by the same
    function the writer uses for the path (so values are encoded alike), relative
    to the dataset: ``output_id({"ano": 2021, "mes": "01"}, "repetro__a")`` is
    ``"ano=2021/mes=01/repetro__a"``, and without partitions the id is just the
    file key. Part files (``-001``, ``-002``...) are one output. For a grouped
    file the id is the partition and the group key.

    Two raw files that give the same file key in the same partition are the same
    output: ids are as unambiguous as the file keys the converter picks.
    """
    relative = partition_dir(Path("."), dict(partitions or {})).as_posix()
    relative = "" if relative == "." else relative
    return f"{relative}/{file_key_name}" if relative else file_key_name


def _normalize_outputs(
    outputs: Collection[str], own: str | None = None, *, what: str = "origin_outputs"
) -> tuple[str, ...]:
    """Sorted, de-duplicated ``origin_outputs``; ``own`` must be one of them."""
    if isinstance(outputs, str) or not isinstance(outputs, Collection):
        raise TypeError(f"{what} must be a collection of output ids (str)")
    for item in outputs:
        if not isinstance(item, str) or not item:
            raise ValueError(
                f"{what} holds {item!r}; expected non-empty str ids (see output_id)"
            )
    normalized = tuple(sorted(set(outputs)))
    if own is not None and own not in normalized:
        raise ValueError(
            f"origin_outputs does not list the output being written, {own!r}; "
            f"got {list(normalized)}"
        )
    return normalized


def _outputs_field(outputs: Collection[str] | None) -> dict[str, list[str]]:
    """The ``outputs`` field of a ``quantilica.members`` entry (none: no field)."""
    return {} if outputs is None else {"outputs": list(_normalize_outputs(outputs))}


def _parse_outputs(value: Any) -> tuple[str, ...] | None:
    """The outputs declared by a footer value or entry field; ``None`` if absent
    or malformed (the conservative reading: no declaration)."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    if not isinstance(value, list) or not all(
        isinstance(item, str) and item for item in value
    ):
        return None
    return tuple(sorted(set(value)))


def _part_pattern(key: str) -> re.Pattern[str]:
    """File names a writer gives the output of ``key``: ``<key>.parquet`` or one
    of its ``<key>-NNN.parquet`` parts (what :meth:`LakeWriter._publish` writes)."""
    return re.compile(rf"^{re.escape(key)}(?:-(\d{{3}}))?\.parquet$")


def _part_files(directory: Path, key: str) -> list[Path]:
    """Parquet files in ``directory`` that belong to ``key`` (by footer)."""
    if not directory.is_dir():
        return []
    pattern = _part_pattern(key)
    found = []
    for path in sorted(directory.glob("*.parquet")):
        match = pattern.match(path.name)
        if match and _footer(path).get(META_FILE_KEY) == key:
            found.append(path)
    return found


def _revision_of(value: Any) -> int:
    """A recorded ``converter_revision`` as an integer (0 when absent or malformed)."""
    if isinstance(value, bool):
        return 0
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _has_member_without_origin(footer: Mapping[str, str]) -> bool:
    """Whether a grouped file has a member that cites no origin file.

    ``quantilica.members`` entries without a usable ``origin_file`` give no
    origin record, so they do not show in the origins of the file: one can say
    nothing about whether such a member is still wanted.
    """
    raw = footer.get(META_MEMBERS)
    if raw is None:
        return False
    try:
        members = json.loads(raw)
    except ValueError:
        return False
    if not isinstance(members, dict):
        return False
    return any(
        not isinstance(entry, dict)
        or not isinstance(entry.get("origin_file"), str)
        or not entry["origin_file"]
        for entry in members.values()
    )


def _typed_meta_ok(meta: Mapping[str, str], contract: DataContract) -> bool:
    """Whether a footer says it was written from this typed contract."""
    return (
        meta.get(META_SCHEMA_VERSION) == str(SCHEMA_VERSION)
        and meta.get(META_CONTRACT_ID) == contract.dataset_id
        and meta.get(META_CONTRACT_SHA256) == contract.sha256()
    )


def _replaced_shape_differs(
    entry: Mapping[str, Any] | None, contract: DataContract | None
) -> bool:
    """Whether the member being replaced, alone in its file, has another shape.

    ``entry`` is the footer entry of the member in the existing file when it is
    the file's only member (``None`` otherwise): replacing it leaves no row of the
    old shape, so its columns must not survive in the file. Its columns are those
    of an untyped member, or of another contract, when the new member is typed
    (or the other way round); the merge of the file would keep them as empty
    columns and the ordered write would then select columns the new member does
    not have.
    """
    if entry is None:
        return False
    typed = entry.get("schema_version") == SCHEMA_VERSION
    mine = contract is not None and contract.conformado
    if typed != mine:
        return True
    return mine and (
        contract is not None and entry.get("contract_id") != contract.dataset_id
    )


def _check_typed_mix(
    path: Path,
    others: Mapping[str, Mapping[str, Any]],
    contract: DataContract | None,
    force: bool = False,
) -> bool:
    """Decide what a member write does with the members that stay in the file.

    ``others`` are the members of the existing grouped file other than the one
    being written; ``contract`` types that one (``None``: untyped). A typed file
    carries ``schema_version``, and that stamp means every member is typed, so:

    * every member typed with the same contract id: fine, even with another
      ``contract_sha256`` (a contract edited; ``member_matches`` makes the
      out-of-date members be rewritten on their own calls, and the file is not
      stamped until the hashes agree again);
    * a mix of typed and untyped members, or typed members of another contract id:
      an error, unless ``force``, which returns ``True``: the caller drops the
      other members (they come back in their own calls) and rewrites the file with
      this member alone.

    Returns:
        Whether the other members must be dropped.

    Raises:
        LakeError: The mix is not acceptable and ``force`` is off; the message says
            what to do.
    """
    if not others:
        return False
    typed = [e.get("schema_version") == SCHEMA_VERSION for e in others.values()]
    mine = contract is not None and contract.conformado
    problem = None
    if mine != all(typed) or (any(typed) and not all(typed)):
        problem = "mistura membros tipados por contrato e membros sem tipo"
    elif mine:
        assert contract is not None
        if any(e.get("contract_id") != contract.dataset_id for e in others.values()):
            problem = (
                f"tem membros tipados por outro contrato (id diferente de "
                f"{contract.dataset_id!r})"
            )
    if problem is None:
        return False
    if force:
        logger.warning(
            "lake: %s %s: com force, os outros %d membro(s) saem do arquivo e "
            "voltam nas próprias chamadas",
            path.name,
            problem,
            len(others),
        )
        return True
    raise LakeError(
        f"{path.name} {problem}. Para reescrever o arquivo só com este membro, "
        "chame com LakeWriter(force=True): os outros membros saem do arquivo e "
        "devem ser gravados de novo, cada um na sua chamada, com o mesmo contrato. "
        "Ou grave todos os membros com o mesmo contrato (ou todos sem contrato)."
    )


def _member_contract_version(
    member: GroupMember, contract_version: int | None
) -> int | None:
    """The version a group member records: the call's, else its typed contract's."""
    if contract_version is None and member.contract is not None:
        if member.contract.conformado:
            return member.contract.version
    return contract_version


def _check_typed_entries(
    group_key: str, entries: Mapping[str, Mapping[str, Any]]
) -> None:
    """A grouped file holds either typed members only or untyped members only."""
    flags = {e.get("schema_version") == SCHEMA_VERSION for e in entries.values()}
    if len(flags) > 1:
        raise LakeError(
            f"grupo {group_key!r}: mistura membros tipados por contrato e membros "
            "sem tipo; reconstrua o grupo (force) com todos os membros no mesmo "
            "contrato"
        )


_PERIOD_TEXT = re.compile(r"([0-9]{4})-?([0-9]{2})")


def _normalize_period(value: str | date | None) -> str | None:
    """``"YYYY-MM"`` of a member period (``"YYYYMM"``, a ``date``); ``None`` as is."""
    if value is None:
        return None
    if isinstance(value, date):  # datetime included
        year, month = value.year, value.month
    else:
        found = _PERIOD_TEXT.fullmatch(value) if isinstance(value, str) else None
        if found is None:
            raise ValueError(
                f"member period {value!r}: expected 'YYYY-MM', 'YYYYMM' or a date"
            )
        year, month = int(found.group(1)), int(found.group(2))
    if not 1 <= month <= 12:
        raise ValueError(f"member period {value!r}: month out of 1-12")
    if not 1 <= year <= 9999:
        raise ValueError(f"member period {value!r}: year out of range")
    return f"{year:04d}-{month:02d}"


def _check_period_partitions(period: str, partitions: Mapping[str, Any]) -> None:
    """The member period must agree with the ``ano``/``mes`` of the partition."""
    ano = partitions.get("ano")
    if ano is not None and int(ano) != int(period[:4]):
        raise ValueError(
            f"member period {period!r} is not in the partition ano={ano!r}"
        )
    mes = partitions.get("mes")
    if mes is not None and int(mes) not in (0, int(period[5:])):
        raise ValueError(
            f"member period {period!r} is not in the partition mes={mes!r}"
        )


def _period_field(period: str | None) -> dict[str, str]:
    """The ``period`` field of a ``quantilica.members`` entry (none: no field)."""
    return {} if period is None else {ENTRY_PERIOD: period}


def _period_footer(members: Mapping[str, Mapping[str, Any]]) -> dict[str, str]:
    """Footer key with the format version, only when some entry has a period."""
    if any(ENTRY_PERIOD in e for e in members.values()):
        return {META_MEMBER_PERIOD: str(MEMBER_PERIOD_VERSION)}
    return {}


def _check_period_members(
    members: Mapping[str, Mapping[str, Any]], what: str, hint: str
) -> None:
    """Every entry of the final group has a ``period`` or none does.

    ``members`` are all the entries the file will hold (kept and new): a footer
    that mixes them would be written without a word and fail only when the
    monthly profile is read.
    """
    with_period = [k for k, e in members.items() if ENTRY_PERIOD in e]
    if with_period and len(with_period) != len(members):
        without = sorted(set(members) - set(with_period))
        raise LakeError(
            f"{what}: the group would mix members with a period "
            f"({len(with_period)}) and without one ({len(without)}, "
            f"e.g. {without[0]!r}); {hint}"
        )


def _typed_footer(members: Mapping[str, Mapping[str, Any]]) -> dict[str, str]:
    """Footer stamp of a grouped file: only when every member is typed."""
    entries = list(members.values())
    if not entries or any(e.get("schema_version") != SCHEMA_VERSION for e in entries):
        return {}
    first = entries[0]
    if any(e.get("contract_id") != first.get("contract_id") for e in entries):
        raise LakeError("os membros do arquivo foram escritos com contratos diferentes")
    if any(e.get("contract_sha256") != first.get("contract_sha256") for e in entries):
        return {}  # a contract edited: stamped again when every member is rewritten
    out = {META_SCHEMA_VERSION: str(SCHEMA_VERSION)}
    if first.get("contract_id"):
        out[META_CONTRACT_ID] = str(first["contract_id"])
    if first.get("contract_sha256"):
        out[META_CONTRACT_SHA256] = str(first["contract_sha256"])
    return out


def _typed_entry_fields(contract: DataContract | None) -> dict[str, Any]:
    """The fields that identify a typed contract in a ``quantilica.members`` entry."""
    if contract is None or not contract.conformado:
        return {}
    return {
        "schema_version": SCHEMA_VERSION,
        "contract_id": contract.dataset_id,
        "contract_sha256": contract.sha256(),
    }


def origin_matches(
    directory: Path,
    key: str,
    sha256: str,
    *,
    layout_version: int = LAYOUT_VERSION,
    contract_version: int | None = None,
    origin_outputs: Collection[str] | None = None,
    min_converter_revision: int | None = None,
    contract: DataContract | None = None,
) -> bool:
    """Whether ``key`` is already in ``directory`` for this origin.

    True when the existing parts form one complete set (a lone ``<key>.parquet``
    or ``-001..-N`` without gaps) written in a single run, and every part
    records the same ``sha256``, layout version and contract version. With
    ``origin_outputs`` every part must also record exactly that declaration
    (``quantilica.origin_outputs``); a file written before the declaration
    existed is then not current, so the next write adds it.

    With ``min_converter_revision`` every part must also record a
    ``quantilica.converter_revision`` at least that high (a part without one
    counts as 0); ``None`` does not compare it.

    With a typed ``contract`` (``contract.conformado``) every part must also
    record ``quantilica.schema_version`` = 2, the contract's id and the SHA-256
    of its TOML, besides the version: a contract edited without a new version
    reconverts. A Python contract is compared by version only.
    """
    declared = None if origin_outputs is None else _normalize_outputs(origin_outputs)
    parts = _part_files(directory, key)
    if not parts:
        return False
    pattern = _part_pattern(key)
    numbers = []
    for p in parts:
        m = pattern.match(p.name)
        numbers.append(m.group(1) if m else None)
    if numbers == [None]:
        pass
    elif None in numbers or [int(n) for n in numbers] != list(
        range(1, len(numbers) + 1)
    ):
        return False
    expected_contract = None if contract_version is None else str(contract_version)
    runs = set()
    for part in parts:
        meta = _footer(part)
        if (
            meta.get(META_ORIGIN_SHA) != sha256
            or meta.get(META_LAYOUT) != str(layout_version)
            or meta.get(META_CONTRACT_VERSION) != expected_contract
        ):
            return False
        if (
            contract is not None
            and contract.conformado
            and not _typed_meta_ok(meta, contract)
        ):
            return False
        if declared is not None and (
            _parse_outputs(meta.get(META_ORIGIN_OUTPUTS)) != declared
        ):
            return False
        if min_converter_revision is not None and (
            _revision_of(meta.get(META_CONVERTER_REVISION)) < min_converter_revision
        ):
            return False
        runs.add(meta.get(META_CONVERTED_AT))
    return len(runs) == 1


def _is_complete_set(key: str, parts: Sequence[_OriginRecord]) -> bool:
    """Whether footers of ``key`` form a complete set written in a single run.

    The same rule as :func:`origin_matches`, applied to already read footers: a
    lone ``<key>.parquet`` or ``-001..-N`` without gaps, one ``converted_at``.
    """
    pattern = _part_pattern(key)
    numbers = []
    for rec in sorted(parts, key=lambda r: r.path.name):
        m = pattern.match(rec.path.name)
        if m is None:
            return False
        numbers.append(m.group(1))
    if numbers != [None] and (
        None in numbers or [int(n) for n in numbers] != list(range(1, len(numbers) + 1))
    ):
        return False
    return len({rec.converted_at for rec in parts}) == 1


def _members(path: Path, group_key: str) -> dict[str, dict[str, Any]] | None:
    """Members of the grouped file ``path``; ``None`` if it is not ``group_key``."""
    meta = _footer(path)
    if meta.get(META_FILE_KEY) != group_key or META_MEMBERS not in meta:
        return None
    return json.loads(meta[META_MEMBERS])


def _entry_is_current(
    entry: Mapping[str, Any] | None,
    sha256: str,
    *,
    columns: Mapping[str, Any] | None = None,
    contract_version: int | None = None,
    converter_version: str | None = None,
    origin_outputs: Collection[str] | None = None,
    require_null_counts: bool = False,
    min_converter_revision: int | None = None,
    contract: DataContract | None = None,
    period: str | None = None,
    strict_period: bool = False,
) -> bool:
    """Whether a ``quantilica.members`` entry is up to date for the raw file.

    The digest must match. A version (contract, converter) is compared only
    when the caller passes one: an entry written before versions were recorded
    has none, so it is stale for a caller that passes a version and current for
    one that does not. ``columns`` (the member columns' values) are compared
    when given, and so is ``origin_outputs`` against the entry's ``outputs``
    (an entry without them is stale for a caller that declares them).
    ``require_null_counts`` makes an entry without ``null_counts`` stale (see
    ``member_stats`` in :meth:`LakeWriter.write_group`). With
    ``min_converter_revision`` an entry whose ``converter_revision`` is lower
    (absent counts as 0) is stale. With a typed ``contract`` the entry must also
    carry ``schema_version`` 2, the contract's id and the SHA-256 of its TOML.
    ``period`` (``"YYYY-MM"``) is compared when given; ``None`` compares nothing,
    unless ``strict_period`` (the writers): then the entry's period must be
    exactly ``period``, and ``None`` means the entry has none.
    """
    if not isinstance(entry, Mapping) or entry.get("origin_sha256") != sha256:
        return False
    if (period is not None or strict_period) and entry.get(ENTRY_PERIOD) != period:
        return False
    if contract is not None and contract.conformado:
        if any(entry.get(k) != v for k, v in _typed_entry_fields(contract).items()):
            return False
    if min_converter_revision is not None and (
        _revision_of(entry.get("converter_revision")) < min_converter_revision
    ):
        return False
    if require_null_counts and not isinstance(entry.get("null_counts"), Mapping):
        return False
    if contract_version is not None and entry.get("contract_version") != (
        contract_version
    ):
        return False
    if converter_version is not None and entry.get("converter_version") != (
        converter_version
    ):
        return False
    if origin_outputs is not None and _parse_outputs(entry.get("outputs")) != (
        _normalize_outputs(origin_outputs)
    ):
        return False
    return all(entry.get(k) == v for k, v in (columns or {}).items())


def member_matches(
    path: Path,
    group_key: str,
    key: str,
    sha256: str,
    *,
    layout_version: int = LAYOUT_VERSION,
    contract_version: int | None = None,
    converter_version: str | None = None,
    origin_outputs: Collection[str] | None = None,
    min_converter_revision: int | None = None,
    contract: DataContract | None = None,
    period: str | date | None = None,
    strict_period: bool = False,
) -> bool:
    """Whether member ``key`` is in the grouped file ``path`` with ``sha256``.

    ``key`` is the member's key in ``quantilica.members``: ``file_key(src)``, or
    a composite key (``composite_file_key``) for a member of a ZIP. With
    ``contract_version``/``converter_version`` the recorded versions must match
    too; see :func:`_entry_is_current` for the rule on entries without them, which
    also holds for ``origin_outputs``. ``min_converter_revision`` as in
    :func:`origin_matches`. ``period`` (see :class:`GroupMember`) must equal the
    entry's when given; with ``strict_period`` it is always compared (``None``
    then requires an entry without a period, as the writers do).
    """
    if not path.is_file():
        return False
    if _footer(path).get(META_LAYOUT) != str(layout_version):
        return False
    members = _members(path, group_key) or {}
    return _entry_is_current(
        members.get(key),
        sha256,
        contract_version=contract_version,
        converter_version=converter_version,
        origin_outputs=origin_outputs,
        min_converter_revision=min_converter_revision,
        contract=contract,
        period=_normalize_period(period),
        strict_period=strict_period,
    )


@dataclass(frozen=True)
class _OriginRecord:
    """What one Parquet footer says about one raw file (see ``origin_recorded``).

    ``entry`` is the ``quantilica.members`` entry for a grouped file and ``None``
    for a file written per raw file, where the same facts sit in the footer's own
    keys (``contract_version`` is then the footer's text, ``None`` when absent).
    """

    path: Path
    file_key: str | None
    sha256: str | None
    layout: str | None
    converted_at: str | None
    contract_version: str | None
    entry: Mapping[str, Any] | None
    # The Parquet's own output id (``output_id``) and what it declares about the
    # raw file's outputs (``None``: nothing, or something malformed).
    output_id: str | None = None
    outputs: tuple[str, ...] | None = None
    converter: str | None = None
    # ``converter_revision`` of the file (or of the member's entry); 0 if absent.
    converter_revision: int = 0
