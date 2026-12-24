"""Footer index and origin queries of :class:`~quantilica.analytics.lake.LakeWriter`
(``is_current``, ``origin_*``, ``prune_outputs``)."""

# The methods use state and methods that LakeWriter and the other mixins define.

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from quantilica.core.lake import file_key

from quantilica.analytics.lake_estado import _EstadoDoEscritor
from quantilica.analytics.lake_fs import sha256_file
from quantilica.analytics.lake_leitura import _list_origin_dir
from quantilica.analytics.lake_modelo import (
    META_CONTRACT_VERSION,
    META_CONVERTED_AT,
    META_CONVERTER_REVISION,
    META_FILE_KEY,
    META_LAYOUT,
    META_MEMBERS,
    META_ORIGIN_OUTPUTS,
    META_ORIGIN_SHA,
    LakeError,
    PrunedOutput,
)
from quantilica.analytics.lake_rodape import (
    _entry_is_current,
    _footer,
    _has_member_without_origin,
    _is_complete_set,
    _normalize_outputs,
    _OriginRecord,
    _parse_outputs,
    _part_pattern,
    _revision_of,
    footer_from_metadata,
    output_id,
)
from quantilica.analytics.lake_scratch import dataset_lock
from quantilica.analytics.schema import DataContract

logger = logging.getLogger("quantilica.analytics.lake")

# A directory whose modification time is newer than this when it is listed may
# still change within the same clock tick (or the file system's coarser
# resolution: 1-2 s on some), so it is listed again until it ages past it.
_ORIGIN_RACY_NS = 3_000_000_000


@dataclass
class _DirListing:
    """One dataset directory as ``LakeWriter._sync_origins`` last listed it."""

    mtime_ns: int
    trusted: bool  # old enough that an unchanged mtime means unchanged content
    subdirs: tuple[str, ...]
    files: dict[str, tuple[int, int]]  # Parquet path -> (size, mtime_ns)


class _OrigensMixin(_EstadoDoEscritor):
    """Footer index, origin queries and pruning."""

    def is_current(
        self,
        src: Path,
        *,
        partitions: dict[str, Any] | None = None,
        file_key_name: str | None = None,
        src_origin: Path | None = None,
        contract: DataContract | None = None,
        origin_outputs: Collection[str] | None = None,
    ) -> bool:
        """Whether ``src`` is already in the lake with its current ``sha256``.

        The same test the writers run before writing, exposed so a converter
        can skip an expensive read (a DBC decode, say) for a file that would be
        skipped anyway. Always ``False`` with ``force``. ``origin_outputs`` as
        in :meth:`write_polars`.
        """
        if self.force:
            return False
        src = Path(src)
        origin = Path(src_origin) if src_origin is not None else src
        target = self._target(dict(partitions or {}))
        key = file_key_name or file_key(origin)
        skipped = self._skip_if_current(
            target, key, origin, sha256_file(origin), contract, origin_outputs
        )
        return skipped is not None

    def origin_recorded(
        self,
        raw: Path,
        *,
        member: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        expected: Collection[str] | None = None,
        digest: str | None = None,
    ) -> bool:
        """Whether ``raw`` is already in the lake, whatever partition it went to.

        The partition-free counterpart of :meth:`is_current`, for a converter
        that only learns the partition after reading the data (an ``ano`` column,
        say) and so cannot call :meth:`is_current` before reading. It looks at
        the footers of every Parquet of the dataset, never at their columns: the
        footers are read once per writer (lazily, and again after this writer
        writes, replaces or removes something, or after the dataset's files
        change under it), so asking for many raw files costs one pass over the
        footers, not one per call.

        True only when:

        * at least one Parquet cites ``member or raw.name`` as its origin file
          (``quantilica.origin_file`` of a file written per raw file, or
          ``origin_file`` of a ``quantilica.members`` entry of a grouped file);
        * **every** Parquet that cites it records the digest of ``raw``
          (:func:`sha256_file`, the sidecar's when it is trusted, so the raw file
          is not read) and this writer's layout version. A raw file that produced
          one Parquet per year is therefore current only when all the years are
          in the lake with that digest; a changed raw file, even one that only
          adds a year, is not current;
        * for files written per raw file, the parts of each file key in a
          partition folder form one complete set (a lone ``<key>.parquet`` or
          ``-001..-N`` without gaps) written in a single run, and every part
          records the same contract version as ``contract_version`` (``None``
          when the file was written without a contract), as
          :func:`origin_matches` requires;
        * for grouped files, the entry's ``contract_version`` and
          ``converter_version`` equal the ones given, when given (an entry
          without a recorded version is stale for a caller that passes one), as
          :func:`member_matches` requires.

        ``member`` is the name the footers cite when it is not ``raw.name``.
        ``digest``, when the caller already has the digest of ``raw``, is used
        instead of computing it again, which on a slow mount would read the
        sidecar (or the file) once more per call. It must be
        ``sha256_file(raw)`` of this very raw file, not another file's or a
        stale value: it is compared as is with the one in the footers.
        ``expected``, when the converter knows from the path or name of the raw
        file which outputs it should have (:func:`output_id`), also requires a
        Parquet with each of those ids among the ones that cite it; see
        :meth:`origin_complete` for why that matters. Always ``False`` with
        ``force``, and for a dataset with no Parquet.

        .. warning::

           This only proves that the Parquets that exist are current, not that
           all the ones the raw file should produce exist: a conversion that
           stopped halfway (a kill, no space left, an error in one year) leaves
           a few of them, and the rest would never be tried again. For a raw
           file that produces several outputs (a ZIP of several members, one
           Parquet per year or per group) declare the outputs when writing
           (``origin_outputs``) and ask :meth:`origin_complete` instead.
        """
        records = self._current_records(
            Path(raw), member, contract_version, converter_version, None, digest
        )
        if records is None:
            return False
        if expected is not None:
            wanted = _normalize_outputs(expected, what="expected")
            present = {rec.output_id for rec in records}
            return all(output in present for output in wanted)
        return True

    def origin_complete(
        self,
        raw: Path,
        *,
        member: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        converter: str | None = None,
        expected: Collection[str] | None = None,
        digest: str | None = None,
    ) -> bool:
        """Whether ``raw`` is in the lake with **every** output it should have.

        :meth:`origin_recorded` plus the declaration of the outputs: a converter
        that knows the full list of outputs of a raw file before it writes the
        first one passes it as ``origin_outputs`` to every write of that file
        (:meth:`write_duckdb`, :meth:`write_polars`, :meth:`write_member`, or
        ``GroupMember.origin_outputs`` for :meth:`write_group`), and the list is
        recorded in each Parquet's footer (``quantilica.origin_outputs``, or
        ``outputs`` in the member's entry). A conversion interrupted midway
        leaves Parquets that name outputs which do not exist, and this method
        says ``False`` until they are all there.

        Only some of the Parquets that cite the raw file are looked at, the
        *candidates*; the others are leftovers and are ignored. A candidate

        * cites ``member or raw.name`` as its origin file;
        * records the current digest of ``raw`` (:func:`sha256_file`, the
          sidecar's when it is trusted, or ``digest`` when the caller passes it)
          and this writer's layout version;
        * passes the filters: for a file written per raw file, the contract
          version equals ``contract_version`` (``None`` for a file written
          without a contract) as :func:`origin_matches` requires; for a grouped
          file, the entry's ``contract_version`` and ``converter_version`` equal
          the ones given, when given, as :func:`member_matches` requires; and
          ``converter``, when given, equals the footer's ``quantilica.converter``
          (the exact tag the converter passes to the writer,
          ``"anp-fetcher 2.12.0"``, say). ``converter_version`` is compared only
          for grouped files; for a Parquet written per raw file it is not (use
          ``converter=`` to tell revisions apart), and for a grouped file the
          footer's ``quantilica.converter`` belongs to the last writer of the
          group, not of the member (use ``converter_version`` there);
        * carries a declaration of the outputs.

        True only when there is at least one candidate, all of them carry the
        same declaration, the parts of each file key in a partition folder form
        one complete set (a lone ``<key>.parquet`` or ``-001..-N`` without gaps,
        written in a single run), and every output in the declaration exists
        among the candidates (a Parquet with that :func:`output_id`). An output
        the declaration does not list is ignored.

        The completeness of a set is judged on the **folder**: once a key has a
        candidate, every file of that folder named like its output
        (``<key>.parquet``, ``<key>-NNN.parquet``) must be a candidate of the
        set. A part of the same key that is not (an old split a publish that
        died did not remove, with an old digest, another converter tag or no
        declaration; one whose footer cannot be read; one of another run) would
        duplicate rows, so the answer is ``False`` until a new write removes it.
        Only the file names are looked at, not their footers.

        Parquets that cite the raw file but are not candidates are leftovers of
        earlier runs and do not count, for or against, as long as they are not
        parts of a key that has candidates in the same folder: a key renamed
        after a layout revision, a file from before a collision fix, a year that
        disappeared from the raw file (they record an old digest, another
        converter tag, another version or no declaration). Without this the raw
        file would be reopened at every build for ever. What stays safe: a lake
        written before declarations existed has no candidate (``False``); a new
        conversion that stopped halfway leaves declared outputs missing
        (``False``, since the leftovers of the old digest do not stand in for
        them); a raw file whose digest changed and has nothing new written has
        no candidate (``False``).

        ``expected``, when given, is the outputs the converter knows from the
        path or name of this raw file that it should have (the year of
        ``raw/2021/dados.csv``, say), as :func:`output_id` names them. Only the
        candidates whose declaration includes all of them are considered (so
        every output in it exists too): those that cite the same file name for
        a raw file of another folder are not this raw file's.

        ``False`` with ``force``. The raw file is not read when its sidecar is
        trusted (:func:`sha256_file`) or when ``digest`` is given. If a
        directory of the dataset cannot be listed (an I/O error on a mount) the
        answer is ``False`` until it can: see :meth:`LakeWriter._sync_origins`.

        .. warning::

           Origins are looked up by file name (``quantilica.origin_file`` is
           the raw file's ``name``, not its path). Two raw files with the same
           name **and the same bytes** in different folders
           (``raw/2020/dados.csv`` and ``raw/2021/dados.csv``) are therefore the
           same origin here: with the outputs of only the first one in the lake,
           the answer for the second would be ``True`` and it would be skipped
           wrongly. When the converter has files like that, pass ``expected``
           with the outputs that file must have: the ones of the other folder
           are not among them, so the answer is ``False`` until its own are
           written. (Files with the same name and different bytes are told apart
           by the digest and are never wrongly ``True``; ``member`` only
           changes the name looked up, it does not tell the folders apart.)
           Without ``expected`` the converter has to keep names unique: once
           both folders are in the lake their declarations differ and the
           answer stays ``False`` for both (the file is reopened and its writes
           are skipped by :meth:`is_current`), which is safe but not fast.

        .. note::

           * A ZIP with several members that go to the same dataset (one
             :meth:`write_member` per member, say) must declare the **union**
             of the outputs of the whole ZIP in every write: ``origin_complete``
             asks about the raw file, and Parquets with different declarations
             make it ``False``.
           * A raw file that feeds two datasets needs its own
             ``origin_complete`` in the writer of each dataset: an answer
             about one says nothing about the other.

        Example (a ZIP that yields one Parquet per year)::

            years = years_in(zip_path)          # open it once, before writing
            outs = [output_id({"ano": y}, key) for y in years]
            if writer.origin_complete(zip_path, converter=tag):
                skipped += len(outs)
                continue
            for y in years:
                writer.write_polars(frame_of(y), zip_path,
                                    partitions={"ano": y}, file_key_name=key,
                                    converter=tag, origin_outputs=outs)
        """
        records = self._complete_candidates(
            Path(raw),
            member,
            contract_version,
            converter_version,
            converter,
            expected,
            digest,
        )
        if not records:
            return False
        declarations = {rec.outputs for rec in records}
        if len(declarations) != 1:
            return False
        declared = next(iter(declarations))
        if not declared:
            return False
        present = {rec.output_id for rec in records}
        return all(output in present for output in declared)

    def origin_outputs(
        self,
        raw: Path,
        *,
        member: str | None = None,
        contract_version: int | None = None,
        converter_version: str | None = None,
        converter: str | None = None,
        expected: Collection[str] | None = None,
        digest: str | None = None,
    ) -> list[str] | None:
        """The outputs declared for ``raw`` by the Parquets that cite it.

        The declaration (``origin_outputs`` of the writes, sorted) shared by
        the candidates of :meth:`origin_complete` (same filters, same
        ``digest``): the Parquets that cite ``member or raw.name`` with the
        current digest of ``raw`` and carry a declaration, and whose parts are
        complete; ``None`` when there are none or when they differ. Does not
        look at whether the declared outputs exist. It is how a converter counts
        what it skipped after :meth:`origin_complete` said ``True``, so pass it
        the arguments of that call.
        """
        records = self._complete_candidates(
            Path(raw),
            member,
            contract_version,
            converter_version,
            converter,
            expected,
            digest,
        )
        declarations = {rec.outputs for rec in records if rec.outputs}
        if len(declarations) != 1:
            return None
        return list(next(iter(declarations)))

    def prune_outputs(
        self,
        keep_origins: Collection[str],
        *,
        scope: Mapping[str, Any] | None = None,
        dry_run: bool = True,
        lock_timeout: float | None = None,
    ) -> list[PrunedOutput]:
        """Remove the Parquets of this dataset whose raw file is no longer wanted.

        The shared form of "an output that stopped existing": a fetcher that
        fully enumerated what a dataset should hold (the files of the current
        listing, the members of the current archive) passes that **full current
        set** as ``keep_origins`` (the names of the raw files, as
        ``quantilica.origin_file`` records them: ``raw.name``, or the ``member``
        given to :meth:`origin_complete`), and every Parquet of the dataset that
        cites only raw files outside it is removed. Whatever stays in the set,
        and every Parquet that cites no origin at all (one written without a
        raw file, one whose footer cannot be read), is kept.

        Contract:

        * **Never derive** ``keep_origins`` from which raw files exist on disk:
          the raw tree is an archive, and a raw file that is missing is not a
          reason to delete its output. The set comes from what the source
          currently publishes (or, for a layout change, from what the converter
          would write now). Pass it only for a dataset the caller enumerated
          completely; for a partial listing, narrow ``scope`` instead.
        * Only Parquets whose footer carries this writer's ``source_id`` and
          ``dataset_id`` are touched, and nothing outside the dataset folder
          (staging under ``.tmp`` is not looked at).
        * A grouped file (``quantilica.members``) goes only when **none** of
          its members is in the set and **every** member cites an origin; with
          some in the set, or with a member that cites no origin (nothing says
          it is unwanted), the file stays (a warning is logged for the first),
          since rewriting it is :meth:`write_group` with ``prune=True``.
        * A multi-part output (``-001..-N``) is selected whole: every part
          cites the same raw file.
        * The listing and the removals run under the dataset lock, so no write
          of another process falls in between. The lock is not reentrant across
          lock implementations: the one of :func:`dataset_lock` here is (a call
          inside ``with dataset_lock(dir):`` of this module is fine), but a
          caller that holds ``quantilica.core.lake.dataset_lock`` of the same
          folder would wait for itself for ever. Call this outside that block,
          or pass ``lock_timeout`` to get a :class:`LakeError` instead of the
          hang. Removing leaves the empty
          partition folders it created out too, never the dataset folder.
        * The footer index is read as for the other queries; a directory that
          cannot be listed raises :class:`LakeError` (an unknown dataset is not
          pruned).

        ``scope`` restricts the Parquets looked at to the partitions with
        these values (``{"ano": 2020}``; text comparison, so ``2020`` matches
        ``ano=2020``); ``None`` is the whole dataset. ``dry_run`` (the default)
        removes nothing and returns what would go. An empty ``keep_origins`` with
        ``dry_run=False`` raises ``ValueError``: it would empty the dataset,
        which is what a failed listing looks like. ``lock_timeout`` is the longest
        wait for the dataset lock, in seconds (``None``, the default, waits as long
        as another process holds it); past it, :class:`LakeError`.

        Returns one :class:`PrunedOutput` per selected Parquet, sorted by path.
        """
        keep = {str(name) for name in keep_origins}
        if not keep and not dry_run:
            raise ValueError(
                "keep_origins is empty: refusing to prune every output of the "
                "dataset (an empty listing is more likely a failure than a fact)."
            )
        wanted = None if scope is None else {str(k): str(v) for k, v in scope.items()}
        if not self.dataset_dir.is_dir():
            return []
        found: list[PrunedOutput] = []
        with dataset_lock(self.dataset_dir, timeout=lock_timeout):
            self._sync_origins()
            if self._origin_unlisted:
                raise LakeError(
                    f"{self.dataset_dir}: a directory cannot be listed "
                    f"({sorted(self._origin_unlisted)[0]}); nothing pruned"
                )
            for path_text in sorted(self._origin_files):
                path = Path(path_text)
                if wanted is not None and not self._in_scope(path, wanted):
                    continue
                names = sorted({name for name, _ in self._origin_files[path_text][1]})
                if not names:
                    continue
                outside = [n for n in names if n not in keep]
                if not outside:
                    continue
                if len(outside) != len(names):
                    logger.warning(
                        "lake: %s: only some of its members are still wanted "
                        "(%s); not pruned, rewrite the group instead",
                        path,
                        ", ".join(outside),
                    )
                    continue
                footer = _footer(path)
                if (
                    footer.get("quantilica.source_id") != self.descriptor.source_id
                    or footer.get("quantilica.dataset_id") != self.descriptor.dataset_id
                ):
                    continue
                if _has_member_without_origin(footer):
                    continue
                found.append(PrunedOutput(path, tuple(names)))
            if dry_run:
                return found
            done: list[PrunedOutput] = []
            for item in found:
                try:
                    item.path.unlink()
                except FileNotFoundError:
                    continue
                self._forget_origins(item.path.parent)
                self._rmdir_empty_partitions(item.path.parent)
                done.append(replace(item, removed=True))
            return done

    def _in_scope(self, path: Path, wanted: Mapping[str, str]) -> bool:
        """Whether ``path`` sits in partitions with every value of ``wanted``."""
        rel = path.parent.relative_to(self.dataset_dir)
        values = dict(part.split("=", 1) for part in rel.parts if "=" in part)
        return all(values.get(k) == v for k, v in wanted.items())

    def _rmdir_empty_partitions(self, directory: Path) -> None:
        """Remove ``directory`` and its parents while empty, up to the dataset."""
        while directory != self.dataset_dir and directory.is_relative_to(
            self.dataset_dir
        ):
            try:
                directory.rmdir()
            except OSError:
                break
            directory = directory.parent

    def _complete_candidates(
        self,
        raw: Path,
        member: str | None,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
        expected: Collection[str] | None,
        digest: str | None,
    ) -> list[_OriginRecord]:
        """:meth:`_declared_candidates` narrowed by ``expected``."""
        records = self._declared_candidates(
            raw, member, contract_version, converter_version, converter, digest
        )
        if expected is not None:
            wanted = set(_normalize_outputs(expected, what="expected"))
            records = [
                rec for rec in records if rec.outputs and wanted <= set(rec.outputs)
            ]
        return records

    def _declared_candidates(
        self,
        raw: Path,
        member: str | None,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
        digest: str | None,
    ) -> list[_OriginRecord]:
        """The candidates of :meth:`origin_complete`: the records that cite
        ``raw`` and are current and declared; the rest are ignored. Empty when
        the candidates do not form complete sets of parts."""
        if self.force:
            return []
        records = self._origin_records(member or raw.name)
        if not records:
            return []
        if digest is None:
            digest = sha256_file(raw)
        kept = [
            rec
            for rec in records
            if rec.outputs
            and self._record_is_current(
                rec, digest, contract_version, converter_version, converter
            )
        ]
        return kept if self._sets_are_complete(kept) else []

    def _record_is_current(
        self,
        rec: _OriginRecord,
        digest: str,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
    ) -> bool:
        """Whether one record has the digest, layout version and filters."""
        if rec.sha256 != digest or rec.layout != str(self.descriptor.layout_version):
            return False
        if converter is not None and rec.converter != converter:
            return False
        minimum = self._min_revision
        if minimum is not None and rec.converter_revision < minimum:
            return False
        if rec.entry is not None:
            return _entry_is_current(
                rec.entry,
                digest,
                contract_version=contract_version,
                converter_version=converter_version,
            )
        expected_contract = None if contract_version is None else str(contract_version)
        return rec.contract_version == expected_contract and rec.file_key is not None

    def _sets_are_complete(self, records: Sequence[_OriginRecord]) -> bool:
        """Whether the records of files written per raw file form, per file key
        and folder, one complete set of parts (grouped entries have none).

        The set is the folder's, not only the records': every file of the folder
        named like the key's output (``<key>.parquet``, ``<key>-NNN.parquet``)
        must be one of ``records``. A part of the same key that is not among
        them (an older split a publish that died did not remove, one that cites
        another digest, converter tag or no declaration, one whose footer cannot
        be read) is a duplicate of the rows in the folder, so the answer is
        ``False``. Leftovers of other keys, and of folders no record is in, do
        not matter. Only the listing already held is looked at, no footer.
        """
        sets: dict[tuple[Path, str], list[_OriginRecord]] = {}
        for rec in records:
            if rec.entry is None and rec.file_key is not None:
                sets.setdefault((rec.path.parent, rec.file_key), []).append(rec)
        for (directory, key), parts in sets.items():
            if not _is_complete_set(key, parts):
                return False
            listing = self._origin_dirs.get(os.fspath(directory))
            if listing is None:
                return False
            pattern = _part_pattern(key)
            mine = {os.fspath(rec.path) for rec in parts}
            for path in listing.files:
                if pattern.match(os.path.basename(path)) and path not in mine:
                    return False
        return True

    def _current_records(
        self,
        raw: Path,
        member: str | None,
        contract_version: int | None,
        converter_version: str | None,
        converter: str | None,
        digest: str | None = None,
    ) -> list[_OriginRecord] | None:
        """The records that cite ``raw`` when all of them are current, else ``None``."""
        if self.force:
            return None
        records = self._origin_records(member or raw.name)
        if not records:
            return None
        if digest is None:
            digest = sha256_file(raw)
        for rec in records:
            if not self._record_is_current(
                rec, digest, contract_version, converter_version, converter
            ):
                return None
        return records if self._sets_are_complete(records) else None

    def _origin_records(self, name: str) -> list[_OriginRecord]:
        """The records of the Parquets that cite ``name``, in path order.

        Empty (which every query reads as "not in the lake") while a directory
        of the dataset cannot be listed: see :meth:`_sync_origins`.
        """
        self._sync_origins()
        if self._origin_unlisted:
            return []
        found = self._origin_by_name.get(name)
        if not found:
            return []
        return [found[path] for path in sorted(found)]

    def _sync_origins(self) -> None:
        """Bring the footer index up to date with the dataset's directories.

        A Parquet's footer is read again only when its size or modification
        time changed. To know which files to look at, every call stats each
        *directory* of the dataset (the dataset folder and every partition
        folder, ``.tmp`` apart: a handful) and lists again only the ones whose
        modification time changed, since creating, renaming over or removing a
        child changes it. Files of an unchanged directory keep their stamp
        without being touched, so the cost of a query does not grow with the
        number of Parquets, and what another writer instance or process adds,
        replaces or removes is still seen. A listed directory is trusted only
        when its time is older than ``_ORIGIN_RACY_NS`` at the moment it was
        listed (a change in the same clock tick would not move it), and the
        directories this writer publishes into are always listed again.
        A Parquet replaced by one with the same size and the same modification
        time to the clock's resolution would go unnoticed: the lake publishes by
        renaming a file written a moment before, so its time is new.

        Limits: a file system that does not update a directory's modification
        time on rename (some network mounts) is not followed outside this
        writer's own writes; and a directory that holds many Parquets
        (a dataset without partitions) is listed, with one ``stat`` per file,
        each time it changes, which includes every write into it.

        A directory that exists but cannot be listed (``EIO``, ``ENOTCONN`` or
        a permission error on a mount) makes the whole dataset unknown, not
        only that folder: the Parquets in it could be the leftovers that make
        another answer wrong as much as the outputs that make it right. The
        queries (:meth:`origin_recorded`, :meth:`origin_complete`,
        :meth:`origin_outputs`) therefore answer ``False``/``None`` for every
        raw file until a later call lists the directory again (the conservative
        answer is to reopen the raw file; nothing is skipped on a guess). The
        error is not raised, because a query is a pure test and the converter
        can still write (a write into the unreadable folder fails on its own).
        A directory that vanished (``ENOENT``) is just gone.
        """
        started = time.time_ns()
        unlisted: set[str] = set()
        dirty, self._origin_dirty = self._origin_dirty, set()
        old = self._origin_dirs
        new: dict[str, _DirListing] = {}
        stack = [os.fspath(self.dataset_dir)]
        while stack:
            directory = stack.pop()
            try:
                mtime = os.stat(directory).st_mtime_ns
            except (FileNotFoundError, NotADirectoryError):
                continue
            except OSError:
                unlisted.add(directory)
                continue
            prev = old.get(directory)
            if (
                prev is not None
                and prev.trusted
                and prev.mtime_ns == mtime
                and directory not in dirty
            ):
                listing = prev
            else:
                try:
                    listed = _list_origin_dir(directory)
                except OSError:
                    unlisted.add(directory)
                    continue
                if listed is None:
                    continue
                subdirs, files = listed
                listing = _DirListing(
                    mtime, started - mtime > _ORIGIN_RACY_NS, subdirs, files
                )
                self._apply_listing(prev.files if prev is not None else {}, files)
            new[directory] = listing
            stack.extend(listing.subdirs)
        for directory, prev in old.items():
            if directory not in new:
                self._apply_listing(prev.files, {})
        self._origin_dirs = new
        self._origin_unlisted = unlisted

    def _apply_listing(
        self,
        before: Mapping[str, tuple[int, int]],
        after: Mapping[str, tuple[int, int]],
    ) -> None:
        """Update the footer index for one directory listed again."""
        for path in before.keys() - after.keys():
            self._drop_origin_file(path)
        for path, stamp in after.items():
            cached = self._origin_files.get(path)
            if cached is not None and cached[0] == stamp:
                continue
            self._drop_origin_file(path)
            pairs = self._read_origins(Path(path))
            self._origin_files[path] = (stamp, pairs)
            for name, record in pairs:
                self._origin_by_name.setdefault(name, {})[path] = record

    def _drop_origin_file(self, path: str) -> None:
        cached = self._origin_files.pop(path, None)
        if cached is None:
            return
        for name, _ in cached[1]:
            holders = self._origin_by_name.get(name)
            if holders is not None:
                holders.pop(path, None)
                if not holders:
                    del self._origin_by_name[name]

    def _read_origins(self, path: Path) -> list[tuple[str, _OriginRecord]]:
        """The ``(origin file name, record)`` pairs one Parquet footer holds."""
        try:
            meta = pq.read_metadata(path)
        except (OSError, pa.ArrowException):
            return []
        footer = footer_from_metadata(meta)
        directory = path.parent.relative_to(self.dataset_dir).as_posix()
        file_key_ = footer.get(META_FILE_KEY)
        output = None
        if file_key_:
            output = f"{directory}/{file_key_}" if directory != "." else file_key_
        common = {
            "path": path,
            "file_key": file_key_,
            "layout": footer.get(META_LAYOUT),
            "converted_at": footer.get(META_CONVERTED_AT),
            "output_id": output,
            "converter": footer.get("quantilica.converter"),
        }
        file_revision = _revision_of(footer.get(META_CONVERTER_REVISION))
        found: list[tuple[str, _OriginRecord]] = []
        if META_MEMBERS in footer:
            try:
                members = json.loads(footer[META_MEMBERS])
            except ValueError:
                return []
            if not isinstance(members, dict):
                return []
            for entry in members.values():
                if not isinstance(entry, dict):
                    continue
                name = entry.get("origin_file")
                if name and isinstance(name, str):
                    found.append(
                        (
                            name,
                            _OriginRecord(
                                sha256=entry.get("origin_sha256"),
                                contract_version=None,
                                entry=entry,
                                outputs=_parse_outputs(entry.get("outputs")),
                                converter_revision=_revision_of(
                                    entry.get("converter_revision")
                                ),
                                **common,
                            ),
                        )
                    )
        elif name := footer.get("quantilica.origin_file"):
            found.append(
                (
                    name,
                    _OriginRecord(
                        sha256=footer.get(META_ORIGIN_SHA),
                        contract_version=footer.get(META_CONTRACT_VERSION),
                        entry=None,
                        outputs=_parse_outputs(footer.get(META_ORIGIN_OUTPUTS)),
                        converter_revision=file_revision,
                        **common,
                    ),
                )
            )
        return found

    def _forget_origins(self, directory: Path) -> None:
        """The files of ``directory`` (and the folders above it, which may be
        new) are about to change: list them again at the next query. Footers
        already read are kept; ``_sync_origins`` compares their stamps."""
        current = Path(directory)
        while True:
            self._origin_dirty.add(os.fspath(current))
            if current == self.dataset_dir or current == current.parent:
                break
            current = current.parent

    def _declared(
        self,
        origin_outputs: Collection[str] | None,
        partitions: Mapping[str, Any],
        key: str,
    ) -> tuple[str, ...] | None:
        """``origin_outputs`` checked and normalized for the output ``key`` of
        ``partitions`` (``None`` stays ``None``)."""
        if origin_outputs is None:
            return None
        return _normalize_outputs(origin_outputs, output_id(partitions, key))
